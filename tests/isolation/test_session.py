"""Session/IPC regression tests; no root or real isolation claims."""
import asyncio
import json
from dataclasses import asdict, FrozenInstanceError
import threading
import unittest
from unittest.mock import AsyncMock, Mock, patch

from agent_task_platform.domain.types import content_hash
from agent_task_platform.isolation.adapter import IsolatedFakeModelAdapter
from agent_task_platform.isolation.protocol import IsolationError, receive, send
from agent_task_platform.isolation.session import IsolationSession
from agent_task_platform.models.contracts import Message, ModelInput, ModelRequest, ModelResponse, Usage
from agent_task_platform.models.scripted import FakeStep
from session_support import BrokerDouble, POLICY


class SessionTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        # IsolatedAsyncioTestCase has not entered its loop yet.
        self.session = IsolationSession()
        self.session.prepare()
        self.addAsyncCleanup(self.session._io.aclose)

    def assembly(self):
        broker = BrokerDouble()
        session = self.session
        adapter = IsolatedFakeModelAdapter((FakeStep(),), session)
        self.enterContext(patch('agent_task_platform.isolation.session.BrokerClient', return_value=broker))
        self.addCleanup(broker.close_handles)
        async def close():
            # Fault hooks model a broker, not production ownership state.
            # Restore a valid response only AFTER each test's refusal assertions.
            broker.drain.side_effect = broker.proof
            await session.aclose()
        self.addAsyncCleanup(close)
        return session, adapter, broker

    async def begin(self, session, adapter):
        await session.begin('t', 'p', 123456, POLICY, initialize=adapter.initialize)

    async def test_ipc_initialization_request_and_response_remain_bounded_fake_protocol(self):
        session, adapter, broker = self.assembly()
        await self.begin(session, adapter)
        self.assertEqual(receive(broker.agent), dict(op='init', steps=[asdict(FakeStep())]))
        request = ModelRequest('t', 'p', 'action', 'attempt', 'step', 1, 1, 'scripted-v1',
                               'request', ModelInput((Message('user', 'public'),)), 10, 123456)
        response = ModelResponse('{}', Usage(10, 1, 0))
        send(broker.agent, dict(kind='response', attempt='attempt', response=asdict(response)))
        self.assertEqual(await adapter.complete(request, asyncio.Event()), response)
        self.assertEqual(receive(broker.agent), json.loads(json.dumps(dict(op='complete', request=asdict(request)))))
        await session.drain()

    async def test_partial_startup_handshake_failure_drains_before_close(self):
        session, adapter, broker = self.assembly()
        initialize = AsyncMock(side_effect=IsolationError('HANDSHAKE_FAILED'))
        with self.assertRaisesRegex(IsolationError, 'HANDSHAKE_FAILED'):
            await session.begin('t', 'p', 123456, POLICY, initialize=initialize)
        self.assertTrue(session.drained)
        self.assertEqual(session.cleanup_proof.binding.run, content_hash(dict(project='p', task='t')))
        broker.drain.assert_called_once()
        broker.close.assert_called_once()
        self.assertEqual(await session.drain(), session.cleanup_proof)

    async def test_partial_open_failure_attempts_cleanup_without_forging_proof(self):
        session, adapter, broker = self.assembly()
        def partial(run, *_):
            broker.run = run
            raise IsolationError('OPEN_RECEIPT_LOST')
        broker.open.side_effect = partial
        with self.assertRaisesRegex(IsolationError, 'OPEN_RECEIPT_LOST'):
            await self.begin(session, adapter)
        self.assertTrue(session.drained)
        broker.drain.assert_called_once()
        broker.close.assert_called_once()

    async def test_check_failure_has_no_launch_or_cleanup_proof(self):
        session, adapter, broker = self.assembly()
        broker.check.side_effect = IsolationError('ACCESS_PROBE_FAILED')
        with self.assertRaisesRegex(IsolationError, 'ACCESS_PROBE_FAILED'):
            await self.begin(session, adapter)
        broker.open.assert_not_called()
        broker.drain.assert_not_called()
        self.assertIsNone(session.cleanup_proof)
        self.assertFalse(session.drained)

    async def test_partial_startup_cleanup_failure_keeps_unknown_and_retry_handles(self):
        session, adapter, broker = self.assembly()
        broker.drain.side_effect = IsolationError('CGROUP_DRAINING')
        initialize = AsyncMock(side_effect=IsolationError('HANDSHAKE_FAILED'))
        with self.assertRaisesRegex(IsolationError, 'CGROUP_DRAINING'):
            await session.begin('t', 'p', 123456, POLICY, initialize=initialize)
        self.assertFalse(session.drained)
        self.assertIsNone(session.cleanup_proof)
        broker.close.assert_not_called()
        broker.drain.side_effect = broker.proof
        await session.aclose()
        self.assertTrue(session.drained)
        broker.close.assert_called_once()

    async def test_session_drain_stops_pending_exchange_before_proving_cleanup(self):
        session, adapter, broker = self.assembly()
        await self.begin(session, adapter)
        receive(broker.agent)
        operation = asyncio.create_task(session.exchange(dict(op='pending')))
        await asyncio.sleep(0)
        await session.drain()
        with self.assertRaises(asyncio.CancelledError):
            await operation
        self.assertTrue(session.drained)

    async def test_cancel_during_open_joins_thread_and_drains_owned_run(self):
        session, adapter, broker = self.assembly()
        entered, release = asyncio.Event(), threading.Event()
        loop = asyncio.get_running_loop()
        def open_run(run, *_):
            broker.run = run
            loop.call_soon_threadsafe(entered.set)
            if not release.wait(3):
                raise RuntimeError('test open barrier timed out')
            return broker.channel
        broker.open.side_effect = open_run
        operation = asyncio.create_task(self.begin(session, adapter))
        try:
            await asyncio.wait_for(entered.wait(), 2)
            operation.cancel()
            await asyncio.sleep(0)
            self.assertFalse(operation.done())
        finally:
            release.set()
        with self.assertRaises(asyncio.CancelledError):
            await asyncio.wait_for(operation, 3)
        self.assertTrue(session.drained)
        self.assertIsNotNone(session.cleanup_proof)
        self.assertEqual(broker.channel.fileno(), -1)

    async def test_drain_repeats_fresh_kernel_check_and_preserves_immutable_proof(self):
        session, adapter, broker = self.assembly()
        await self.begin(session, adapter)
        first = await session.drain()
        second = await session.drain()
        self.assertEqual(first, second)
        self.assertEqual(broker.drain.call_count, 2)
        self.assertTrue(session.drained)
        with self.assertRaises(FrozenInstanceError):
            first.populated = 1
        with self.assertRaises(AttributeError):
            session.drained = True

    async def test_close_without_drain_is_not_cleanup(self):
        session, adapter, broker = self.assembly()
        await self.begin(session, adapter)
        with self.assertRaisesRegex(IsolationError, 'REQUIRES_ACLOSE'):
            session.close()
        self.assertFalse(session.drained)
        self.assertIsNone(session.cleanup_proof)
        broker.drain.assert_not_called()
        broker.close.assert_not_called()
        with self.assertRaisesRegex(IsolationError, 'BEFORE_DRAIN'):
            await session.evaluate({})
        await session.aclose()
        self.assertTrue(session.drained)

    async def test_wrong_run_and_malformed_cleanup_receipts_are_rejected(self):
        session, adapter, broker = self.assembly()
        await self.begin(session, adapter)
        good = broker.proof()
        for value in (dict(good, cgroup='/sys/fs/cgroup/atp-isolated/' + 'f' * 64),
                      dict(good, procs=[12]), dict(good, populated=True),
                      dict(procs=[], populated=0)):
            with self.subTest(proof=value):
                broker.drain.side_effect = None
                broker.drain.return_value = value
                with self.assertRaises(IsolationError):
                    await session.drain()
                self.assertFalse(session.drained)
                with self.assertRaisesRegex(IsolationError, 'BEFORE_DRAIN'):
                    await session.evaluate({})
        broker.evaluate.assert_not_called()

    async def test_failed_refresh_revokes_previous_drained_state(self):
        session, adapter, broker = self.assembly()
        await self.begin(session, adapter)
        await session.drain()
        broker.drain.side_effect = IsolationError('CGROUP_DRAINING')
        with self.assertRaisesRegex(IsolationError, 'CGROUP_DRAINING'):
            await session.drain()
        self.assertFalse(session.drained)
        self.assertIsNone(session.cleanup_proof)

    async def test_recovered_open_without_channel_requires_actual_proof(self):
        session, adapter, broker = self.assembly()
        def recovered(run, *_):
            broker.run = run
            return None
        broker.open.side_effect = recovered
        initialize = AsyncMock()
        await session.begin('t', 'p', 123456, POLICY, initialize=initialize)
        initialize.assert_not_awaited()
        self.assertTrue(session.drained)
        broker.drain.assert_called_once()

    async def test_cross_task_and_changed_policy_do_not_drain_owner(self):
        session, adapter, broker = self.assembly()
        await self.begin(session, adapter)
        for task, project, deadline, policy in (
                ('other', 'p', 123456, POLICY), ('t', 'other', 123456, POLICY),
                ('t', 'p', 123457, POLICY),
                ('t', 'p', 123456, dict(POLICY, deployment_digest='b' * 64))):
            with self.subTest(task=task, project=project, deadline=deadline):
                with self.assertRaisesRegex(IsolationError, 'BINDING_REJECTED'):
                    await session.begin(task, project, deadline, policy, initialize=adapter.initialize)
        broker.drain.assert_not_called()
        self.assertFalse(session.drained)
        await session.drain()
        with self.assertRaisesRegex(IsolationError, 'CLEANUP_UNCONFIRMED'):
            session.require_drained('other', 'p')

    async def test_evaluator_requires_proof_and_refreshes_before_rpc(self):
        session, adapter, broker = self.assembly()
        await self.begin(session, adapter)
        with self.assertRaisesRegex(IsolationError, 'BEFORE_DRAIN'):
            await session.evaluate({})
        await session.drain()
        self.assertEqual(await session.evaluate({'report': 'public'}), dict(status='not_scored'))
        self.assertEqual(broker.drain.call_count, 2)
        broker.evaluate.assert_called_once_with({'report': 'public'})
        broker.drain.side_effect = IsolationError('CGROUP_DRAINING')
        with self.assertRaisesRegex(IsolationError, 'CGROUP_DRAINING'):
            await session.evaluate({})
        self.assertEqual(broker.evaluate.call_count, 1)

    async def test_session_rejects_duck_typed_assembly(self):
        with self.assertRaisesRegex(IsolationError, 'SESSION_REQUIRED'):
            IsolatedFakeModelAdapter((), Mock())
