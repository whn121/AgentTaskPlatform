"""Runtime integration using an explicitly labelled lifecycle test double.

Does not establish real UID/cgroup isolation; verify_isolation_host.py does that.
"""
import asyncio
import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import AsyncMock, Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'control'))
from final_report_support import ReportControl
from agent_task_platform.isolation.adapter import IsolatedFakeModel, IsolatedFakeModelAdapter
from agent_task_platform.isolation.client import BrokerClient
from agent_task_platform.isolation.protocol import MODE, IsolationError
from agent_task_platform.isolation.session import IsolationSession
from agent_task_platform.runtime.repository import RuntimeRepository
from agent_task_platform.runtime.engine import RuntimeEngine
from agent_task_platform.models.gateway import ModelGateway
from agent_task_platform.persistence.database import Database
from agent_task_platform.domain.errors import InvalidInput
from session_support import BrokerDouble

POLICY = dict(mode=MODE, deployment_digest='a' * 64)


class RuntimeIsolationTests(unittest.IsolatedAsyncioTestCase):
    def control(self, *, opted=True):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        original = RuntimeRepository.attach
        def attach(repo, *args, **kwargs):
            if opted:
                kwargs['isolation_policy'] = POLICY
            return original(repo, *args, **kwargs)
        with patch.object(RuntimeRepository, 'attach', attach):
            control = ReportControl(tmp.name, manual=False)
        self.addAsyncCleanup(control.close_loop)
        return control

    def double(self, control, *, begin_failure=False, cleanup_failure=False):
        adapter = IsolatedFakeModel(())
        broker = BrokerDouble()
        self.addCleanup(broker.close_handles)
        patcher = patch('agent_task_platform.isolation.session.BrokerClient', return_value=broker)
        patcher.start()
        self.addCleanup(patcher.stop)
        if begin_failure:
            broker.check.side_effect = IsolationError('ACCESS_PROBE_FAILED')
        if cleanup_failure:
            broker.drain.side_effect = IsolationError('CGROUP_DRAINING')
        # Teardown can retry cleanup after the test has asserted fail-closed.
        self.addCleanup(setattr, broker.drain, 'side_effect', broker.proof)
        self.addCleanup(setattr, broker.check, 'side_effect', None)
        async def complete(request, cancel):
            self.assertIsNotNone(adapter.binding)
            self.assertFalse(adapter.drained)
            return await control.fake.complete(request, cancel)
        adapter.complete = complete
        adapter.test_broker = broker
        control.gateway.adapter = adapter
        control.engine.session = adapter.session
        return adapter

    async def test_opted_task_refuses_local_fake(self):
        c = self.control()
        with self.assertRaisesRegex(IsolationError, 'ISOLATED_ADAPTER_REQUIRED'):
            await c.run()
        self.assertEqual(len(c.fake.receipts), 0)

    async def test_inprocess_fake_runs_without_session(self):
        c = self.control(opted=False)
        self.assertIsNone(c.engine.session)
        self.assertEqual((await c.run()).execution_status, 'completed')
        self.assertEqual(len(c.fake.receipts), 3)
        self.assertEqual(c.repo.tasks.check_invariants(), [])

    async def test_control_change_during_snapshot_needs_no_extra_clock_tick(self):
        c = self.control(opted=False)
        read_started, release_read = asyncio.Event(), asyncio.Event()
        cancel, done = asyncio.Event(), asyncio.Event()
        snapshot = c.engine._snapshot
        first = True
        async def delayed_snapshot(*args, **kwargs):
            nonlocal first
            value = await snapshot(*args, **kwargs)
            if first:
                first = False
                read_started.set()
                await release_read.wait()
            return value
        with patch.object(c.engine, '_snapshot', side_effect=delayed_snapshot):
            operation = asyncio.create_task(c.engine._supervise(c.task, 'p', cancel, done))
            try:
                await asyncio.wait_for(read_started.wait(), 2)
                c.repo.tasks.request_cancel('cancel-during-snapshot', c.task, 'p')
                c.clock.advance(250_000)
                release_read.set()
                await asyncio.wait_for(asyncio.shield(operation), 2)
            finally:
                done.set()
                release_read.set()
                if not operation.done():
                    await operation
        self.assertTrue(cancel.is_set())
        self.assertEqual(c.repo.tasks.get(c.task, 'p').execution_status, 'cancelled')

    async def test_bound_adapter_without_engine_session_is_rejected_before_call(self):
        c = self.control()
        c.gateway.adapter = IsolatedFakeModelAdapter((), IsolationSession())
        with self.assertRaisesRegex(IsolationError, 'ISOLATED_ADAPTER_REQUIRED'):
            await c.run()
        self.assertEqual(len(c.fake.receipts), 0)
        self.assertEqual(c.scalar('SELECT COUNT(*) FROM attempts'), 0)

    async def test_cross_session_adapter_is_rejected_before_begin(self):
        c = self.control()
        adapter = self.double(c)
        c.engine.session = IsolationSession()
        with self.assertRaisesRegex(IsolationError, 'ISOLATED_ADAPTER_REQUIRED'):
            await c.run()
        adapter.test_broker.open.assert_not_called()
        self.assertEqual(len(c.fake.receipts), 0)

    async def test_constructor_rejects_duck_typed_session(self):
        c = self.control(opted=False)
        await c.engine.shutdown()
        with self.assertRaisesRegex(InvalidInput, 'explicitly bound'):
            RuntimeEngine(c.repo, c.gateway, session=Mock())

    async def test_legacy_wrapper_and_explicit_session_assembly(self):
        c = self.control()
        await c.engine.shutdown()
        legacy = IsolatedFakeModel(())
        c.gateway.adapter = legacy
        c.engine = RuntimeEngine(c.repo, c.gateway)
        self.assertIs(c.engine.session, legacy.session)
        await c.engine.shutdown()
        session = IsolationSession()
        c.gateway.adapter = IsolatedFakeModelAdapter((), session)
        c.engine = RuntimeEngine(c.repo, c.gateway, session=session)
        self.assertIs(c.engine.session, session)

    async def test_control_adapter_async_resource_hook_without_session(self):
        c = self.control(opted=False)
        closed = []
        class ManagedFake:
            async def complete(self, request, cancel):
                return await c.fake.complete(request, cancel)
            async def aclose(self):
                closed.append('adapter')
        c.gateway.adapter = ManagedFake()
        self.assertEqual((await c.run()).execution_status, 'completed')
        await c.engine.shutdown()
        self.assertEqual(closed, ['adapter'])
        self.assertIsNone(c.engine.session)

    async def test_adapter_close_failure_still_closes_session(self):
        c = self.control()
        adapter = self.double(c)
        adapter.aclose = AsyncMock(side_effect=RuntimeError('adapter close failed'))
        self.addCleanup(setattr, adapter.aclose, 'side_effect', None)
        with patch.object(adapter.session, 'aclose', wraps=adapter.session.aclose) as close_session:
            with self.assertRaisesRegex(RuntimeError, 'adapter close failed'):
                await c.engine.shutdown()
            close_session.assert_awaited_once()
            self.assertIs(c.repo.db._runtime_engine, c.engine)

    async def test_session_close_failure_does_not_skip_adapter_resource_hook(self):
        c = self.control()
        adapter = self.double(c)
        adapter.aclose = AsyncMock()
        with patch.object(adapter.session, 'aclose', side_effect=IsolationError('CLEANUP_FAILED')):
            with self.assertRaisesRegex(IsolationError, 'CLEANUP_FAILED'):
                await c.engine.shutdown()
        adapter.aclose.assert_awaited_once()
        self.assertIs(c.repo.db._runtime_engine, c.engine)

    async def test_frozen_legacy_isolated_intent_recovers_without_model_replay(self):
        c = self.control()
        self.double(c)
        with c.db.read() as conn:
            frozen = tuple(conn.execute('SELECT config_hash,body_json FROM runtime_configs WHERE task_id=?',
                                        (c.task,)).fetchone())
        self.assertNotIn('execution_mode', json.loads(frozen[1]))
        async def crash_after_intent(name, task):
            if name == 'after_intent':
                raise RuntimeError('simulated old owner exit')
        c.engine._boundary_hook = crash_after_intent
        with self.assertRaisesRegex(RuntimeError, 'old owner exit'):
            await c.run()
        self.assertEqual(len(c.fake.receipts), 0)
        await c.engine.shutdown()
        c.db.close()
        c.db = Database(c.db.path, clock=c.clock)
        c.repo = RuntimeRepository(c.db)
        c.gateway = ModelGateway(c.repo.budget, c.fake, c.profile, c.counter, c.clock)
        c.engine = RuntimeEngine(c.repo, c.gateway)
        adapter = self.double(c)
        def recovered(run, *_):
            adapter.test_broker.run = run
            return None
        adapter.test_broker.open.side_effect = recovered
        result = await c.run()
        self.assertEqual(result.execution_status, 'failed')
        self.assertEqual(c.scalar('SELECT error_code FROM tasks'), 'MODEL_RESULT_UNKNOWN')
        self.assertEqual(c.scalar('SELECT COUNT(*) FROM attempts'), 1)
        self.assertEqual(len(c.fake.receipts), 0)
        self.assertTrue(adapter.session.drained)
        self.assertEqual(c.repo.tasks.slots()[0]['state'], 'free')
        self.assertEqual(c.repo.tasks.check_invariants(), [])
        with c.db.read() as conn:
            self.assertEqual(tuple(conn.execute('SELECT config_hash,body_json FROM runtime_configs WHERE task_id=?',
                                                (c.task,)).fetchone()), frozen)

    async def test_isolated_adapter_requires_explicit_mode(self):
        c = self.control(opted=False)
        self.double(c)
        with self.assertRaisesRegex(IsolationError, 'EXPLICIT_ISOLATION'):
            await c.run()
        self.assertEqual(len(c.fake.receipts), 0)

    async def test_selftest_failure_prevents_any_dispatch(self):
        c = self.control()
        self.double(c, begin_failure=True)
        with self.assertRaisesRegex(IsolationError, 'PROBE_FAILED'):
            await c.run()
        self.assertEqual(len(c.fake.receipts), 0)
        self.assertEqual(c.scalar('SELECT COUNT(*) FROM reports'), 0)

    async def test_report_gate_runs_after_agent_drain(self):
        c = self.control()
        adapter = self.double(c)
        original = c.engine.boundary
        observed = []
        async def boundary(name, task):
            if name == 'before_report_generation':
                observed.append(adapter.drained)
            await original(name, task)
        c.engine.boundary = boundary
        await c.run()
        self.assertEqual(observed, [True])
        self.assertEqual(c.scalar('SELECT execution_status FROM tasks'), 'completed')
        self.assertEqual(c.repo.tasks.slots()[0]['state'], 'free')
        self.assertEqual(len(c.fake.receipts), 3)
        self.assertEqual(c.scalar('SELECT COUNT(*) FROM tool_attempts'), 2)

    async def test_cleanup_failure_blocks_report_and_keeps_draining_slot(self):
        c = self.control()
        self.double(c, cleanup_failure=True)
        with self.assertRaisesRegex(IsolationError, 'DRAINING'):
            await c.run()
        self.assertEqual(c.scalar('SELECT COUNT(*) FROM reports'), 0)
        self.assertEqual(c.repo.tasks.slots()[0]['state'], 'draining')
        self.assertEqual(c.scalar('SELECT execution_status FROM tasks'), 'failed')

    async def test_evaluator_refuses_uncommitted_report(self):
        c = self.control()
        adapter = self.double(c)
        await adapter.begin(c.task, 'p', c.repo.tasks.get(c.task, 'p').deadline_at_us, POLICY)
        with self.assertRaisesRegex(IsolationError, 'ACCEPTED_REPORT_REQUIRED'):
            await c.engine.evaluate_isolated(c.task, 'p')

    async def test_evaluator_handoff_after_report_has_original_budgets(self):
        c = self.control()
        adapter = self.double(c)
        await c.run()
        before = c.scalar('SELECT COUNT(*) FROM budget_ledger')
        def evaluate(report):
            self.assertTrue(adapter.drained)
            self.assertEqual(report['conclusion']['kind'], 'insufficient_evidence')
            return dict(status='not_scored')
        adapter.test_broker.evaluate.side_effect = evaluate
        result = await c.engine.evaluate_isolated(c.task, 'p')
        self.assertEqual(result['status'], 'not_scored')
        self.assertEqual(c.scalar('SELECT COUNT(*) FROM budget_ledger'), before)

    async def test_adapter_refuses_evaluator_before_drain(self):
        with self.assertRaisesRegex(IsolationError, 'BEFORE_DRAIN'):
            await IsolatedFakeModel(()).evaluate({})

    def test_development_uid_cannot_construct_control_client(self):
        import os
        if os.getuid() == 997:
            self.skipTest('this negative test is for the development UID')
        with self.assertRaisesRegex(IsolationError, 'CONTROL_IDENTITY'):
            BrokerClient()

    async def test_frozen_isolation_policy_cannot_be_rebound(self):
        c = self.control()
        from agent_task_platform.domain.errors import Conflict
        with c.db.read() as conn:
            cfg = __import__('json').loads(conn.execute('SELECT body_json FROM runtime_configs').fetchone()[0])
        self.assertEqual(cfg['isolation_policy'], POLICY)
        # Replaying the original attachment with a different policy must fail.
        with self.assertRaises(Conflict):
            c.repo.attach('changed-isolation', c.task, 'p', expected_version=c.repo.tasks.get(c.task, 'p').version,
                profile=c.profile, counter=c.counter, investigation_case=c.bundle, investigation_execution=True,
                final_report_gate=True, isolation_policy=dict(POLICY, deployment_digest='b' * 64))

    async def test_other_isolated_run_is_rejected_without_draining_owner(self):
        c = self.control()
        adapter = self.double(c)
        await c.engine.start()
        pending = asyncio.create_task(asyncio.Event().wait())
        c.engine._runs[('other', 'other')] = pending
        from agent_task_platform.domain.errors import InvalidState
        try:
            with self.assertRaisesRegex(InvalidState, 'one isolated'):
                await c.engine.run(c.task, 'p')
            self.assertFalse(adapter.drained)
            self.assertEqual(c.engine.state, 'ready')
        finally:
            pending.cancel()
            await asyncio.gather(pending, return_exceptions=True)
            c.engine._runs.clear()
