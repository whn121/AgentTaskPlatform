import asyncio
from tempfile import TemporaryDirectory
import unittest

from agent_task_platform.models.scripted import FakeStep, Fault
from agent_task_platform.domain.types import BudgetLimits
from loop_support import LoopControl, response, PLAN, REPORT, BAD
from test_runtime_loop import wait_for


class ContinuationTests(unittest.IsolatedAsyncioTestCase):
    async def drive(self, c):
        op = asyncio.create_task(c.run())
        try:
            for _ in range(6000):
                if op.done():
                    return await op
                # Only advance a persisted retry clock, never adapter execution.
                cp = c.repo.snapshot(c.task, 'p')['checkpoint']
                if cp and cp['runtime_phase'] == 'wait_retry':
                    remaining = cp['retry']['next_eligible_at_us'] - c.clock.now().utc_us
                    if remaining > 0:
                        c.clock.advance(remaining)
                await asyncio.sleep(.002)
            self.fail('loop did not finish')
        finally:
            if not op.done():
                await c.engine.shutdown()
                await op

    async def test_one_syntax_correction_same_round_and_second_invalid_fails(self):
        for texts, status, calls in (((BAD, PLAN, REPORT), 'completed', 3), ((BAD, BAD), 'failed', 2)):
            with self.subTest(status=status), TemporaryDirectory() as root:
                c = LoopControl(root, [response(t) for t in texts])
                try:
                    self.assertEqual((await self.drive(c)).execution_status, status)
                    self.assertEqual(len(c.fake.receipts), calls)
                    self.assertEqual(c.scalar("SELECT COUNT(*) FROM runtime_continuations WHERE kind='correction'"), 1)
                    self.assertEqual(c.scalar('SELECT COUNT(*) FROM attempts WHERE attempt_no=2'), 1)
                    self.assertEqual(c.scalar('SELECT SUM(format_correction_used) FROM steps'), 1)
                    self.assertEqual(c.scalar("SELECT COUNT(*) FROM runtime_decisions WHERE disposition='syntax_rejected'"), 1)
                    self.assertEqual(c.scalar('SELECT rounds_used FROM tasks'), 2 if status == 'completed' else 1)
                    if status == 'failed':
                        self.assertEqual(c.scalar('SELECT error_code FROM tasks'), 'INVALID_DECISION')
                    self.assertEqual(c.repo.tasks.check_invariants(), [])
                finally:
                    await c.close()

    async def test_continuation_prepare_receipt_replays_after_task_completion(self):
        c, replay = None, None
        async def hook(name, task):
            nonlocal replay
            if name == 'after_prepare':
                cp = c.repo.snapshot(task, 'p')['checkpoint']
                if cp['call']['attempt_no'] == 2:
                    invocation = cp['call']['invocation_id']
                    replay = dict(command_id=c.engine.command(task, 'prepare', invocation), task_id=task,
                        project_id='p', invocation_id=invocation, expected_version=cp['task_version_at_commit'] - 1,
                        profile=c.profile, counter=c.counter)
        with TemporaryDirectory() as root:
            c = LoopControl(root, [response(BAD), response(PLAN), response(REPORT)], hook=hook)
            try:
                self.assertEqual((await self.drive(c)).execution_status, 'completed')
                before = c.repo.snapshot(c.task, 'p')['checkpoint']
                await c.engine.shutdown()  # Standalone receipt replay phase.
                self.assertTrue(c.repo.prepare_continuation(**replay).replayed)
                self.assertEqual(c.repo.snapshot(c.task, 'p')['checkpoint'], before)
                self.assertEqual(c.scalar('SELECT COUNT(*) FROM attempts'), 3)
                self.assertEqual(c.repo.tasks.check_invariants(), [])
            finally:
                await c.close()

    async def test_known_error_backoff_and_exhaustion(self):
        cases = [('429-twice', [FakeStep(Fault.RATE_LIMIT)] * 2 + [response(PLAN), response(REPORT)], 'completed', None, 4),
                 ('503-once', [FakeStep(Fault.UNAVAILABLE), response(PLAN), response(REPORT)], 'completed', None, 3),
                 ('429-exhausted', [FakeStep(Fault.RATE_LIMIT)] * 3, 'failed', 'MODEL_ATTEMPTS_EXHAUSTED', 3),
                 ('long-wait', [FakeStep(Fault.RATE_LIMIT, retry_after_us=2_000_001)], 'failed', 'RATE_LIMITED_DEFERRED', 1),
                 ('auth', [FakeStep(Fault.AUTHENTICATION)], 'failed', 'MODEL_AUTHENTICATION', 1)]
        for label, script, status, error, calls in cases:
            with self.subTest(case=label), TemporaryDirectory() as root:
                c = LoopControl(root, script)
                try:
                    self.assertEqual((await self.drive(c)).execution_status, status)
                    self.assertEqual(c.scalar('SELECT error_code FROM tasks'), error)
                    self.assertEqual(len(c.fake.receipts), calls)
                    # Every retry shares the original step, input hash, and revision.
                    self.assertEqual(c.scalar("SELECT COUNT(DISTINCT request_hash) FROM runtime_invocations WHERE round_seq=1"), 1)
                    self.assertEqual(c.repo.tasks.check_invariants(), [])
                finally:
                    await c.close()

    async def test_correction_and_retry_share_three_attempt_ceiling(self):
        for script, success in (([response(BAD), FakeStep(Fault.RATE_LIMIT), response(PLAN), response(REPORT)], True),
                                ([FakeStep(Fault.RATE_LIMIT), response(BAD), response(PLAN), response(REPORT)], True),
                                ([FakeStep(Fault.RATE_LIMIT), response(BAD), FakeStep(Fault.RATE_LIMIT)], False)):
            with self.subTest(success=success), TemporaryDirectory() as root:
                c = LoopControl(root, script)
                try:
                    self.assertEqual((await self.drive(c)).execution_status, 'completed' if success else 'failed')
                    self.assertEqual(c.scalar('SELECT COUNT(*) FROM runtime_invocations WHERE round_seq=1'), 3)
                    self.assertEqual(c.scalar("SELECT COUNT(*) FROM runtime_continuations WHERE kind='correction'"), 1)
                    self.assertEqual(c.scalar('SELECT COUNT(DISTINCT step_id) FROM attempts WHERE attempt_no>1'), 1)
                    self.assertEqual(c.repo.tasks.check_invariants(), [])
                finally:
                    await c.close()

    async def test_backoff_no_early_dispatch_and_restart_preserves_time(self):
        with TemporaryDirectory() as root:
            c = LoopControl(root, [FakeStep(Fault.RATE_LIMIT)])
            async def stop_after_intent(name, task):
                if name == 'after_continuation':
                    c.engine._stop.set()
            c.engine._boundary_hook = stop_after_intent
            try:
                self.assertEqual((await c.run()).execution_status, 'running')
                cp = c.repo.snapshot(c.task, 'p')['checkpoint']
                eligible = cp['retry']['next_eligible_at_us']
                self.assertEqual(len(c.fake.receipts), 1)
            finally:
                await c.close()
            c = LoopControl(root, [response(PLAN), response(REPORT)], reopen=True)
            try:
                await c.engine.start()
                op = asyncio.create_task(c.engine.run(c.task, 'p'))
                await asyncio.sleep(.4)
                self.assertEqual(len(c.fake.receipts), 0)
                self.assertEqual(c.repo.snapshot(c.task, 'p')['checkpoint']['retry']['next_eligible_at_us'], eligible)
                c.clock.advance(200_000)
                self.assertEqual((await asyncio.wait_for(op, 5)).execution_status, 'completed')
                self.assertEqual(c.scalar('SELECT COUNT(*) FROM attempts'), 3)
                self.assertEqual(c.repo.tasks.check_invariants(), [])
            finally:
                await c.close()

    async def test_retry_respects_budget_and_request_deadline(self):
        for budget, error, calls in ((BudgetLimits(model_attempts=1), 'BUDGET_EXCEEDED', 1),
                                     (BudgetLimits(duration_us=200_000), 'RATE_LIMITED_DEFERRED', 1)):
            with self.subTest(code=error), TemporaryDirectory() as root:
                c = LoopControl(root, [FakeStep(Fault.RATE_LIMIT)], budget=budget)
                try:
                    self.assertEqual((await self.drive(c)).execution_status, 'failed')
                    self.assertEqual(c.scalar('SELECT error_code FROM tasks'), error)
                    self.assertEqual(len(c.fake.receipts), calls)
                finally:
                    await c.close()

    async def test_twelve_task_attempts_survive_mixed_rounds(self):
        script = ([FakeStep(Fault.RATE_LIMIT), FakeStep(Fault.RATE_LIMIT), response(PLAN)] * 2 +
                  [response(PLAN)] * 5 + [FakeStep(Fault.RATE_LIMIT)])
        with TemporaryDirectory() as root:
            c = LoopControl(root, script)
            try:
                self.assertEqual((await self.drive(c)).execution_status, 'failed')
                self.assertEqual(c.scalar('SELECT error_code FROM tasks'), 'BUDGET_EXCEEDED')
                self.assertEqual(len(c.fake.receipts), 12)
                self.assertEqual(c.scalar('SELECT COUNT(*) FROM attempts'), 12)
                self.assertEqual(c.scalar('SELECT rounds_used FROM tasks'), 8)
                self.assertEqual(c.repo.tasks.check_invariants(), [])
            finally:
                await c.close()
