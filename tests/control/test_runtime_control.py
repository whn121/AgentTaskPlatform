import asyncio
import json
from tempfile import TemporaryDirectory
import unittest

from agent_task_platform.models.scripted import FakeStep, Fault
from agent_task_platform.models.contracts import ModelResponse, Usage
from agent_task_platform.domain.types import BudgetLimits
from agent_task_platform.runtime.engine import Lifecycle
from runtime_bootstrap import prepared_engine as RuntimeEngine
from agent_task_platform.runtime.checkpoints import CheckpointVersionError
from loop_support import LoopControl, response, PLAN, REPORT
from test_runtime_loop import wait_for


class RuntimeControlTests(unittest.IsolatedAsyncioTestCase):
    async def test_invalid_envelope_and_unknown_output_count_fail_without_correction(self):
        for script in ([FakeStep(Fault.INVALID_RESPONSE)], [response('unregistered synthetic output')]):
            with self.subTest(script=script), TemporaryDirectory() as root:
                c = LoopControl(root, script)
                try:
                    self.assertEqual((await c.run()).execution_status, 'failed')
                    self.assertEqual(c.scalar('SELECT error_code FROM tasks'), 'MODEL_INVALID_RESPONSE')
                    self.assertEqual(c.scalar('SELECT COUNT(*) FROM runtime_continuations'), 0)
                    self.assertEqual(len(c.fake.receipts), 1)
                    self.assertEqual(c.repo.tasks.check_invariants(), [])
                finally:
                    await c.close()

    async def test_unknown_faults_never_redispatch_and_retain_unresolved_cost(self):
        for fault in (Fault.TRANSPORT, Fault.UNKNOWN_RESULT, Fault.EXCEPTION, Fault.TIMEOUT):
            with self.subTest(fault=fault), TemporaryDirectory() as root:
                c = LoopControl(root, [FakeStep(fault), response(PLAN), response(REPORT)])
                try:
                    op = asyncio.create_task(c.run())
                    await wait_for(lambda: bool(c.fake.receipts))
                    if fault == Fault.TIMEOUT:
                        c.clock.advance(30_000_000)
                    self.assertEqual((await asyncio.wait_for(op, 5)).execution_status, 'failed')
                    self.assertEqual(c.scalar('SELECT error_code FROM tasks'), 'MODEL_RESULT_UNKNOWN')
                    self.assertEqual(len(c.fake.receipts), 1)
                    self.assertIsNone(c.repo.budget.cost_summary(c.task, 'p')['total_amount'])
                    self.assertGreater(c.scalar("SELECT outstanding_reserved FROM budget_balances WHERE resource='output_tokens'"), 0)
                    self.assertFalse(c.fake.active_attempts)
                    self.assertEqual(c.repo.tasks.check_invariants(), [])
                finally:
                    await c.close()

    async def test_cancel_during_model_joins_before_cleanup(self):
        cleanup_entered, release_cleanup = asyncio.Event(), asyncio.Event()
        async def hook(name, task):
            if name == 'before_cleanup':
                cleanup_entered.set()
                await release_cleanup.wait()
        with TemporaryDirectory() as root:
            c = LoopControl(root, [FakeStep(Fault.TIMEOUT)], hook=hook)
            try:
                op = asyncio.create_task(c.run())
                await wait_for(lambda: bool(c.fake.receipts))
                c.repo.tasks.request_cancel('cancel', c.task, 'p')
                c.clock.advance(250_000)
                await asyncio.wait_for(cleanup_entered.wait(), 5)
                self.assertEqual(c.scalar('SELECT execution_status FROM tasks'), 'cancelled')
                self.assertEqual(c.repo.tasks.slots()[0]['state'], 'draining')
                self.assertFalse(c.fake.active_attempts)
                self.assertEqual(c.scalar('SELECT COUNT(*) FROM reports'), 0)
                release_cleanup.set()
                self.assertEqual((await asyncio.wait_for(op, 5)).execution_status, 'cancelled')
                self.assertEqual(c.repo.tasks.slots()[0]['state'], 'free')
            finally:
                release_cleanup.set()
                await c.close()

    async def test_cancel_and_final_completion_two_transaction_orders(self):
        for winner in ('cancel', 'complete'):
            for repeat in range(10):
                with self.subTest(winner=winner, repeat=repeat), TemporaryDirectory() as root:
                    count = 0
                    c = None
                    async def hook(name, task):
                        nonlocal count
                        if name == 'after_result':
                            count += 1
                            if count == 2 and winner == 'cancel':
                                c.repo.tasks.request_cancel('cancel', task, 'p')
                        if name == 'before_reply' and winner == 'complete':
                            c.repo.tasks.request_cancel('late-cancel', task, 'p')
                    c = LoopControl(root, hook=hook)
                    try:
                        result = await c.run()
                        self.assertEqual(result.execution_status, 'cancelled' if winner == 'cancel' else 'completed')
                        self.assertEqual(c.scalar('SELECT COUNT(*) FROM reports'), 0 if winner == 'cancel' else 1)
                        self.assertEqual(c.repo.tasks.check_invariants(), [])
                    finally:
                        await c.close()

    async def test_total_absolute_deadline_and_reserved_cancellation(self):
        for stage in ('before_prepare', 'after_prepare', 'model'):
            with self.subTest(stage=stage), TemporaryDirectory() as root:
                c = None
                async def hook(name, task):
                    if name == stage:
                        c.clock.advance(180_000_000)
                c = LoopControl(root, [FakeStep(Fault.TIMEOUT)], hook=hook)
                try:
                    op = asyncio.create_task(c.run())
                    if stage == 'model':
                        await wait_for(lambda: bool(c.fake.receipts))
                        c.clock.advance(180_000_000)
                    self.assertEqual((await asyncio.wait_for(op, 5)).execution_status, 'timed_out')
                    self.assertEqual(len(c.fake.receipts), 1 if stage == 'model' else 0)
                    self.assertEqual(c.repo.tasks.check_invariants(), [])
                    if stage == 'after_prepare':
                        self.assertEqual(c.scalar("SELECT outstanding_reserved FROM budget_balances WHERE resource='output_tokens'"), 0)
                        self.assertEqual(c.scalar("SELECT settled_amount FROM budget_balances WHERE resource='model_attempts'"), 1)
                finally:
                    await c.close()

    async def test_shutdown_preserves_safe_state_and_unknown_is_failed(self):
        for stage in ('after_prepare', 'after_result', 'model'):
            with self.subTest(stage=stage), TemporaryDirectory() as root:
                c = None
                async def hook(name, task):
                    if name == stage:
                        c.engine._stop.set()
                c = LoopControl(root, [FakeStep(Fault.TIMEOUT)] if stage == 'model' else None, hook=hook)
                try:
                    op = asyncio.create_task(c.run())
                    if stage == 'model':
                        await wait_for(lambda: bool(c.fake.receipts))
                        await c.engine.shutdown()
                    result = await asyncio.wait_for(op, 5)
                    self.assertEqual(result.execution_status, 'failed' if stage == 'model' else 'running')
                    self.assertIsNone(result.cancel_requested_at_us)
                    self.assertFalse(c.fake.active_attempts)
                finally:
                    await c.close()

    async def test_reserved_restart_does_not_refresh_thirty_second_deadline(self):
        from agent_task_platform.clock import ManualClock
        with TemporaryDirectory() as root:
            c = LoopControl(root)
            c.engine._boundary_hook = lambda name, task: c.engine._stop.set() if name == 'after_prepare' else None
            try:
                self.assertEqual((await c.run()).execution_status, 'running')
                old_deadline = c.repo.snapshot(c.task, 'p')['checkpoint']['call']['deadline_at_us']
            finally:
                await c.close()
            clock = ManualClock(utc_us=old_deadline, monotonic_us=100_000)
            c = LoopControl(root, reopen=True, clock=clock)
            try:
                self.assertEqual((await c.run()).execution_status, 'failed')
                self.assertEqual(c.scalar('SELECT error_code FROM tasks'), 'MODEL_ATTEMPT_DEADLINE_EXCEEDED')
                self.assertEqual(c.repo.snapshot(c.task, 'p')['checkpoint']['call']['deadline_at_us'], old_deadline)
                self.assertEqual(c.scalar('SELECT COUNT(*) FROM attempts'), 1)
                self.assertEqual(len(c.fake.receipts), 0)
                self.assertEqual(c.scalar("SELECT outstanding_reserved FROM budget_balances WHERE resource='output_tokens'"), 0)
                self.assertEqual(c.repo.tasks.check_invariants(), [])
            finally:
                await c.close()

    async def test_reboot_clock_rollback_is_explicit_failure_without_dispatch(self):
        from agent_task_platform.clock import ManualClock
        with TemporaryDirectory() as root:
            c = LoopControl(root)
            c.engine._boundary_hook = lambda name, task: c.engine._stop.set() if name == 'after_prepare' else None
            original_utc = c.clock.now().utc_us
            try:
                self.assertEqual((await c.run()).execution_status, 'running')
            finally:
                await c.close()
            c = LoopControl(root, reopen=True, clock=ManualClock(original_utc - 3_000_000))
            try:
                self.assertEqual((await c.run()).execution_status, 'failed')
                self.assertEqual(c.scalar('SELECT error_code FROM tasks'), 'CLOCK_UNTRUSTED')
                self.assertEqual(len(c.fake.receipts), 0)
                self.assertEqual(c.scalar('SELECT COUNT(*) FROM attempts'), 1)
                self.assertEqual(c.repo.tasks.check_invariants(), [])
            finally:
                await c.close()

    async def test_late_result_cannot_overwrite_cancel_or_report(self):
        for completed in (False, True):
            with self.subTest(completed=completed), TemporaryDirectory() as root:
                c = LoopControl(root)
                try:
                    if completed:
                        await c.run()
                    else:
                        c.engine._boundary_hook = lambda name, task: c.repo.tasks.request_cancel('cancel', task, 'p') if name == 'after_prepare' else None
                        await c.run()
                    before = c.repo.snapshot(c.task, 'p')['checkpoint']
                    attempt = c.scalar('SELECT attempt_id FROM attempts ORDER BY started_at LIMIT 1')
                    if completed:
                        # Same durable result: replay cannot settle twice or change CP.
                        await c.engine.shutdown()
                        c.repo.store_result('late-result', attempt, 'p', counter=c.counter,
                            response=ModelResponse(PLAN, Usage(10, 100, 0)))
                        self.assertEqual(c.repo.snapshot(c.task, 'p')['checkpoint'], before)
                    self.assertEqual(c.repo.tasks.check_invariants(), [])
                finally:
                    await c.close()

    async def test_invalid_checkpoint_halts_without_model(self):
        with TemporaryDirectory() as root:
            c = LoopControl(root)
            try:
                # Construct corrupt persisted state without a live Engine owner,
                # then let a fresh Engine exercise the recovery refusal.
                await c.engine.shutdown()
                c.repo.attach('attach-test', c.task, 'p', expected_version=c.repo.tasks.get(c.task, 'p').version,
                              profile=c.profile, counter=c.counter)
                def corrupt(conn):
                    # Explicit corruption fixture bypasses immutability trigger.
                    conn.execute('DROP TRIGGER runtime_checkpoint_frozen')
                    conn.execute("UPDATE checkpoints SET payload_json=json_set(payload_json,'$.schema_version',99) WHERE task_id=? AND revision=(SELECT checkpoint_revision FROM tasks WHERE task_id=?)", (c.task, c.task))
                    return {}
                c.db.command('corrupt', 'test_corruption', {}, corrupt)
                c.engine = RuntimeEngine(c.repo, c.gateway)
                with self.assertRaises(CheckpointVersionError):
                    await c.run()
                self.assertEqual(len(c.fake.receipts), 0)
                self.assertEqual(c.engine.state, Lifecycle.UNHEALTHY)
                self.assertEqual(c.repo.tasks.slots()[0]['state'], 'active')
            finally:
                await c.close()
