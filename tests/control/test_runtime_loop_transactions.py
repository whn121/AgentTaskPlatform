import asyncio
from tempfile import TemporaryDirectory
import unittest

from agent_task_platform.domain.errors import CommitUnknown
from agent_task_platform.runtime.engine import Lifecycle
from runtime_bootstrap import prepared_engine as RuntimeEngine
from loop_support import LoopControl


class LoopTransactionTests(unittest.IsolatedAsyncioTestCase):
    async def test_result_plan_and_final_rollback_and_lost_receipt(self):
        for target in ('result', 'plan', 'final'):
            for fault_phase in ('before_commit', 'after_commit_before_receipt'):
                with self.subTest(target=target, fault=fault_phase), TemporaryDirectory() as root:
                    c, selected = None, None
                    async def hook(name, task):
                        nonlocal selected
                        cp = c.repo.snapshot(task, 'p')['checkpoint']
                        if selected is not None:
                            return
                        if target == 'result' and name == 'after_adapter':
                            selected = c.gateway.command_id(cp['call']['invocation_id'], 'result')
                        elif name == 'after_result' and ((target == 'plan' and cp['round']['seq'] == 1) or
                                                         (target == 'final' and cp['round']['seq'] == 2)):
                            selected = c.engine.command(task, 'accept', cp['call']['attempt_id'])
                        if selected:
                            def fault(phase, command):
                                if phase == fault_phase and command == selected:
                                    raise RuntimeError('synthetic transaction interruption')
                            c.db.fault_hook = fault
                    c = LoopControl(root, hook=hook)
                    try:
                        with self.assertRaises((RuntimeError, CommitUnknown)):
                            await c.run()
                        self.assertEqual(c.engine.state, Lifecycle.UNHEALTHY)
                        self.assertIsNotNone(selected)
                        self.assertEqual(c.scalar('SELECT COUNT(*) FROM reports'),
                            1 if target == 'final' and fault_phase == 'after_commit_before_receipt' else 0)
                        c.db.fault_hook = None
                        receipt = c.db.reconcile(selected)
                        self.assertEqual(receipt is not None, fault_phase == 'after_commit_before_receipt')
                        await c.engine.shutdown()
                        c.engine = RuntimeEngine(c.repo, c.gateway)
                        await c.engine.start()
                        result = await c.engine.run(c.task, 'p')
                        unknown = target == 'result' and fault_phase == 'before_commit'
                        self.assertEqual(result.execution_status, 'failed' if unknown else 'completed')
                        self.assertEqual(len(c.fake.receipts), 1 if unknown else 2)
                        self.assertEqual(c.scalar('SELECT COUNT(*) FROM reports'), 0 if unknown else 1)
                        self.assertEqual(c.repo.tasks.check_invariants(), [])
                    finally:
                        c.db.fault_hook = None
                        await c.close()

    async def test_dispatch_lost_receipt_grants_no_model_permission(self):
        with TemporaryDirectory() as root:
            c, selected = None, None
            async def hook(name, task):
                nonlocal selected
                if name == 'after_prepare':
                    cp = c.repo.snapshot(task, 'p')['checkpoint']
                    selected = c.gateway.command_id(cp['call']['invocation_id'], 'dispatch')
                    def fault(phase, command):
                        if phase == 'after_commit_before_receipt' and command == selected:
                            raise RuntimeError('lost dispatch receipt')
                    c.db.fault_hook = fault
            c = LoopControl(root, hook=hook)
            try:
                with self.assertRaises(CommitUnknown):
                    await c.run()
                self.assertEqual(len(c.fake.receipts), 0)
                c.db.fault_hook = None
                self.assertIsNotNone(c.db.reconcile(selected))
                await c.engine.shutdown()
                c.engine = RuntimeEngine(c.repo, c.gateway)
                await c.engine.start()
                self.assertEqual((await c.engine.run(c.task, 'p')).execution_status, 'failed')
                self.assertEqual(c.scalar('SELECT error_code FROM tasks'), 'MODEL_RESULT_UNKNOWN')
                self.assertEqual(len(c.fake.receipts), 0)
                self.assertEqual(c.repo.tasks.check_invariants(), [])
            finally:
                c.db.fault_hook = None
                await c.close()
