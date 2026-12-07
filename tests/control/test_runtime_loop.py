import asyncio
import json
from tempfile import TemporaryDirectory
import unittest

from agent_task_platform.domain.errors import InvalidState
from agent_task_platform.domain.types import BudgetLimits
from agent_task_platform.models.scripted import FakeStep, Fault
from agent_task_platform.models.contracts import ModelProfile, Usage
from agent_task_platform.runtime.engine import Lifecycle
from loop_support import LoopControl, response, PLAN, REPORT, BAD, SCHEMA_BAD


async def wait_for(predicate):
    for _ in range(2000):
        if predicate():
            return
        await asyncio.sleep(.001)
    raise AssertionError('condition did not arrive')


class LoopTests(unittest.IsolatedAsyncioTestCase):
    async def test_plan_report_atomic_completion(self):
        with TemporaryDirectory() as root:
            c = LoopControl(root)
            try:
                task = await c.run()
                self.assertEqual((task.execution_status, task.investigation_outcome), ('completed', 'insufficient_evidence'))
                self.assertEqual(len(c.fake.receipts), 2)
                for table, count in (('attempts', 2), ('plans', 1), ('reports', 1), ('runtime_decisions', 2)):
                    self.assertEqual(c.scalar('SELECT COUNT(*) FROM ' + table), count)
                cp = c.repo.snapshot(c.task, 'p')['checkpoint']
                self.assertEqual(cp['runtime_phase'], 'terminal')
                self.assertEqual(cp['round']['allocated_slots'], 2)
                self.assertEqual(cp['round']['completed_decisions'], 2)
                self.assertEqual(c.repo.tasks.check_invariants(), [])
                self.assertTrue(all(s['state'] == 'free' for s in c.repo.tasks.slots()))
                # Repeated wakes after a completed operation cannot duplicate effects.
                for _ in range(10):
                    self.assertEqual((await c.engine.run(c.task, 'p')).execution_status, 'completed')
                self.assertEqual(len(c.fake.receipts), 2)
            finally:
                await c.close()

    async def test_concurrent_wakes_and_caller_cancellation(self):
        gate, arrived = asyncio.Event(), asyncio.Event()
        async def hook(name, task):
            if name == 'after_prepare' and not arrived.is_set():
                arrived.set()
                await gate.wait()
        with TemporaryDirectory() as root:
            c = LoopControl(root, hook=hook)
            try:
                await c.engine.start()
                abandoned = asyncio.create_task(c.engine.run(c.task, 'p'))
                await arrived.wait()
                wakes = [asyncio.create_task(c.engine.run(c.task, 'p')) for _ in range(100)]
                abandoned.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await abandoned
                gate.set()
                self.assertTrue(all(t.execution_status == 'completed' for t in await asyncio.gather(*wakes)))
                self.assertEqual(len(c.fake.receipts), 2)
                self.assertEqual(c.scalar('SELECT COUNT(*) FROM runtime_rounds'), 2)
            finally:
                gate.set()
                await c.close()

    async def test_invalid_schema_and_untrusted_root_claim_fail(self):
        claim = json.loads(REPORT)
        claim['body']['outcome'] = 'root_cause_supported'
        claim = json.dumps(claim)
        for text, plan_first, code in ((SCHEMA_BAD, False, 'INVALID_DECISION'), (claim, True, 'EVIDENCE_CAPABILITY_UNAVAILABLE')):
            with self.subTest(code=code), TemporaryDirectory() as root:
                c = LoopControl(root, ([response(PLAN)] if plan_first else []) + [response(text)], extra_outputs=((claim, 100),))
                try:
                    self.assertEqual((await c.run()).execution_status, 'failed')
                    self.assertEqual(c.scalar('SELECT error_code FROM tasks'), code)
                    self.assertEqual(c.scalar('SELECT COUNT(*) FROM reports'), 0)
                    self.assertEqual(c.scalar('SELECT COUNT(*) FROM runtime_continuations'), 0)
                    self.assertEqual(c.repo.tasks.check_invariants(), [])
                finally:
                    await c.close()

    async def test_missing_usage_stays_unknown_and_terminal_replay_no_charge(self):
        with TemporaryDirectory() as root:
            c = LoopControl(root, [response(PLAN, Usage()), response(REPORT, Usage())])
            try:
                self.assertEqual((await c.run()).execution_status, 'completed')
                self.assertIsNone(c.repo.budget.cost_summary(c.task, 'p')['total_amount'])
                before = c.scalar('SELECT COUNT(*) FROM budget_ledger')
                await c.engine.run(c.task, 'p')
                self.assertEqual(c.scalar('SELECT COUNT(*) FROM budget_ledger'), before)
            finally:
                await c.close()

    async def test_round_attempt_token_byte_and_fee_limits_are_durable(self):
        # Each case denies the next reservation; no unbudgeted dispatch.
        cases = [('rounds', BudgetLimits(max_rounds=1), 1),
                 ('attempts', BudgetLimits(model_attempts=1), 1),
                 ('input_tokens', BudgetLimits(input_tokens=19), 1),
                 ('output_tokens', BudgetLimits(output_tokens=511), 0),
                 ('input_bytes', BudgetLimits(input_bytes=1), 0),
                 ('output_bytes', BudgetLimits(output_bytes=4095), 0),
                 ('fee', BudgetLimits(cost_nano_usd=1), 0)]
        for label, budget, calls in cases:
            with self.subTest(case=label), TemporaryDirectory() as root:
                c = LoopControl(root, budget=budget)
                try:
                    self.assertEqual((await c.run()).execution_status, 'failed')
                    self.assertEqual(c.scalar('SELECT error_code FROM tasks'), 'BUDGET_EXCEEDED')
                    self.assertEqual(len(c.fake.receipts), calls)
                    self.assertEqual(c.repo.tasks.check_invariants(), [])
                finally:
                    await c.close()

    async def test_maximum_eight_rounds_and_actual_breach(self):
        for steps, usage, expected in (([response(PLAN)] * 9, None, 8),
                                      ([response(PLAN, Usage(10, 100_000, 0))], None, 1)):
            with self.subTest(calls=expected), TemporaryDirectory() as root:
                c = LoopControl(root, steps)
                try:
                    self.assertEqual((await c.run()).execution_status, 'failed')
                    self.assertEqual(len(c.fake.receipts), expected)
                    self.assertEqual(c.scalar('SELECT error_code FROM tasks'), 'BUDGET_EXCEEDED')
                    self.assertEqual(c.repo.tasks.check_invariants(), [])
                finally:
                    await c.close()

    async def test_context_window_unknown_counter_and_unpriced_hard_mode(self):
        for profile, count, code in ((ModelProfile(window_tokens=1000), 10, 'CONTEXT_BUDGET_EXCEEDED'),
                                     (ModelProfile(), 10, 'MODEL_PROFILE_UNAVAILABLE')):
            with self.subTest(code=code), TemporaryDirectory() as root:
                c = LoopControl(root, profile=profile, input_count=count)
                try:
                    self.assertEqual((await c.run()).execution_status, 'failed')
                    self.assertEqual(c.scalar('SELECT error_code FROM tasks'), code)
                    self.assertEqual(len(c.fake.receipts), 0)
                finally:
                    await c.close()

    async def test_unknown_input_counter_never_fabricates_tokens(self):
        from agent_task_platform.models.contracts import FakeTokenCounter
        with TemporaryDirectory() as root:
            c = LoopControl(root)
            c.counter = c.gateway.counter = FakeTokenCounter((), ((PLAN, 100), (REPORT, 100)))
            try:
                self.assertEqual((await c.run()).execution_status, 'failed')
                self.assertEqual(c.scalar('SELECT error_code FROM tasks'), 'MODEL_PROFILE_UNAVAILABLE')
                self.assertEqual(c.scalar('SELECT COUNT(*) FROM attempts'), 0)
                self.assertEqual(len(c.fake.receipts), 0)
                self.assertEqual(c.repo.tasks.check_invariants(), [])
            finally:
                await c.close()

    async def test_lifecycle_and_single_database_owner(self):
        from agent_task_platform.runtime.engine import RuntimeEngine
        with TemporaryDirectory() as root:
            c = LoopControl(root)
            try:
                with self.assertRaises(InvalidState):
                    await c.engine.run(c.task, 'p')
                with self.assertRaises(InvalidState):
                    RuntimeEngine(c.repo, c.gateway)
                await c.engine.start()
                await c.engine.shutdown()
                self.assertEqual(c.engine.state, Lifecycle.CLOSED)
                with self.assertRaises(InvalidState):
                    await c.engine.start()
            finally:
                await c.close()
