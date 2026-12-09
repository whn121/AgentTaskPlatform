"""A--E acceptance: real task/thread barriers, simulated process/broker edges."""
import asyncio
from pathlib import Path
import threading
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, Mock, patch

from agent_task_platform.domain.types import TaskInput
from agent_task_platform.domain.errors import InvalidState
from agent_task_platform.isolation.session import IsolationSession
from agent_task_platform.isolation.protocol import IsolationError
from agent_task_platform.models.contracts import ModelResponse, ModelFailure, ErrorCode, ResultState
from agent_task_platform.persistence.commands import CommandReceipt
from agent_task_platform.runtime.io import RepositoryIO, AdmissionStopped
from agent_task_platform.runtime.engine import Lifecycle
from loop_support import LoopControl
from test_runtime import host_initialize
import test_runtime as runtime_fixture
from test_runtime_m_fixes import until


class OwnershipTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.tmp = TemporaryDirectory()
        self.c = LoopControl(self.tmp.name)

    async def asyncTearDown(self):
        await self.c.close()
        self.tmp.cleanup()

    def scope(self, **kwargs):
        return self.c.engine.io.scope(self.c.task, 'p', issuer=self.c.engine._io_issuer, **kwargs)

    async def attach(self):
        c = self.c
        if c.engine.state == Lifecycle.NEW:
            await c.engine.start()
        async with self.scope():
            return await c.engine.io.call(c.repo.attach, 'attach-test', c.task, 'p',
                expected_version=c.repo.tasks.get(c.task, 'p').version, profile=c.profile, counter=c.counter)

    async def test_ready_unregistered_child_cannot_submit_or_start_transaction(self):
        io = self.c.engine.io
        transactions = []
        self.c.db.fault_hook = lambda phase, cmd: transactions.append((phase, cmd))
        async with self.scope():
            with patch.object(io._pool, 'submit', wraps=io._pool.submit) as submit:
                child = asyncio.create_task(io.call(self.c.repo.attach, 'bad', self.c.task, 'p',
                    expected_version=1, profile=self.c.profile, counter=self.c.counter))
                with self.assertRaises(AdmissionStopped):
                    await child
                submit.assert_not_called()
        self.assertEqual(transactions, [])
        self.assertEqual(self.c.scalar('SELECT COUNT(*) FROM runtime_configs'), 0)

    async def test_ready_rejects_foreign_repository_task_and_project_before_submit(self):
        other_tmp = TemporaryDirectory()
        other = LoopControl(other_tmp.name)
        transactions = []
        self.c.db.fault_hook = lambda *args: transactions.append(args)
        other.db.fault_hook = lambda *args: transactions.append(args)
        try:
            async with self.scope():
                io = self.c.engine.io
                with patch.object(io._pool, 'submit', wraps=io._pool.submit) as submit:
                    for fn, args in ((other.repo.snapshot, (other.task, 'p')),
                                     (self.c.repo.snapshot, (other.task, 'p')),
                                     (self.c.repo.snapshot, (self.c.task, 'foreign-project')),
                                     (other.repo.prepare, ('bad', other.task, 'p'))):
                        with self.assertRaises(AdmissionStopped):
                            await io.call(fn, *args)
                    submit.assert_not_called()
            self.assertEqual(transactions, [])
            self.assertEqual(other.scalar('SELECT COUNT(*) FROM attempts'), 0)
        finally:
            await other.close()
            other_tmp.cleanup()

    async def test_forged_scope_identity_checked_against_persistence(self):
        io = self.c.engine.io
        async with io.scope('missing-task', 'p', issuer=self.c.engine._io_issuer):
            with self.assertRaisesRegex(AdmissionStopped, 'persistence ownership'):
                await io.call(self.c.repo.snapshot, 'missing-task', 'p')
        self.assertEqual(self.c.scalar('SELECT COUNT(*) FROM attempts'), 0)

    async def test_foreign_receipt_does_not_pollute_attempts_or_stopping_authority(self):
        c, io = self.c, self.c.engine.io
        await self.attach()
        async def foreign():
            task = c.repo.tasks.submit('foreign-submit', TaskInput('p', 'foreign', 'other')).result['task_id']
            async with io.scope(task, 'p', issuer=c.engine._io_issuer):
                await io.call(c.repo.attach, 'foreign-attach', task, 'p', expected_version=c.repo.tasks.get(task, 'p').version,
                              profile=c.profile, counter=c.counter)
                return await io.call(c.repo.prepare, 'foreign-prepare', task, 'p',
                    expected_version=c.repo.tasks.get(task, 'p').version, invocation_id='foreign-invocation',
                    model_input=c.inputs[0], profile=c.profile, counter=c.counter)
        receipt = await foreign()
        async with self.scope():
            access = io._owner()
            with patch.object(c.db, 'command', return_value=receipt):
                with self.assertRaisesRegex(AdmissionStopped, 'attempt persistence ownership'):
                    await io.call(c.repo.prepare, receipt.command_id, c.task, 'p',
                        expected_version=c.repo.tasks.get(c.task, 'p').version, invocation_id='local',
                        model_input=c.inputs[0], profile=c.profile, counter=c.counter)
            self.assertNotIn(receipt.result['attempt_id'], access.attempts)
            io.stop_accepting()
            with self.assertRaises(AdmissionStopped):
                await io.call(c.repo.store_result, 'bad-result', receipt.result['attempt_id'], 'p',
                              counter=c.counter, failure=ModelFailure(ErrorCode.CANCELLED, False, ResultState.UNKNOWN))
        self.assertEqual(c.scalar('SELECT COUNT(*) FROM runtime_results'), 0)

    async def test_receipt_without_persistent_command_is_not_learned(self):
        c, io = self.c, self.c.engine.io
        await self.attach()
        async with self.scope():
            with patch.object(c.db, 'command', return_value=CommandReceipt('local', {'attempt_id': 'fake'})):
                with self.assertRaisesRegex(AdmissionStopped, 'receipt persistence mismatch'):
                    await io.call(c.repo.prepare, 'local', c.task, 'p', expected_version=1,
                        invocation_id='local', model_input=c.inputs[0], profile=c.profile, counter=c.counter)
            self.assertEqual(io._owner().attempts, set())

    async def test_independent_io_remains_general_and_engine_scope_is_finite(self):
        independent = RepositoryIO()
        host_initialize(self, independent.prepare)
        try:
            self.assertEqual(await independent.call(lambda x: x + 1, 8), 9)
            async with self.scope():
                io = self.c.engine.io
                self.assertEqual((await io.call(self.c.repo.snapshot, self.c.task, 'p'))['task']['task_id'], self.c.task)
                io.stop_accepting()
                self.assertEqual((await io.call(self.c.repo.snapshot, self.c.task, 'p'))['task']['task_id'], self.c.task)
                with self.assertRaises(AdmissionStopped):
                    await io.call(self.c.repo.attach, 'bad', self.c.task, 'p', expected_version=1,
                                  profile=self.c.profile, counter=self.c.counter)
        finally:
            await independent.aclose()

    async def test_parent_exit_retains_only_child_settlement_until_completion(self):
        io = self.c.engine.io
        entered, release = asyncio.Event(), asyncio.Event()
        seen = []
        async def child():
            entered.set()
            await release.wait()
            seen.append((await io.call(self.c.repo.snapshot, self.c.task, 'p'))['task']['task_id'])
            with self.assertRaises(AdmissionStopped):
                await io.call(self.c.repo.prepare, 'bad', self.c.task, 'p')
        with io.operation(self.c.task, 'p', issuer=self.c.engine._io_issuer):
            task = io.owned_task(child())
            await entered.wait()
        self.assertTrue(io._operations)
        self.assertIn(io, RepositoryIO._unconfirmed_owners)
        io.stop_accepting()
        release.set()
        await task
        await until(lambda: not io._operations)
        self.assertEqual(seen, [self.c.task])
        self.assertNotIn(io, RepositoryIO._unconfirmed_owners)

    async def test_async_scope_joins_child_after_parent_cancel(self):
        io = self.c.engine.io
        started, release, cancelling = asyncio.Event(), asyncio.Event(), asyncio.Event()
        records = []
        async def child():
            started.set()  # Models already-started irreversible work.
            await release.wait()
            records.append((await io.call(self.c.repo.snapshot, self.c.task, 'p'))['task']['task_id'])
        async def parent():
            async with self.scope():
                io.owned_task(child())
                try:
                    await asyncio.Event().wait()
                finally:
                    cancelling.set()
        parent_task = asyncio.create_task(parent())
        await started.wait()
        parent_task.cancel()
        await cancelling.wait()
        await asyncio.sleep(0)
        self.assertFalse(parent_task.done())
        io.stop_accepting()
        parent_task.cancel()
        release.set()
        with self.assertRaises(asyncio.CancelledError):
            await parent_task
        await until(lambda: not io._operations)

        self.assertNotIn(io, RepositoryIO._unconfirmed_owners)
        self.assertEqual(records, [self.c.task])

    async def test_default_child_cannot_create_attempt_or_dispatch_in_ready(self):
        io = self.c.engine.io
        async def child():
            with self.assertRaises(AdmissionStopped):
                await io.call(self.c.repo.prepare, 'bad', self.c.task, 'p')
            with self.assertRaises(AdmissionStopped):
                io.begin_dispatch(attempt_id='bad')
        async with self.scope():
            await io.owned_task(child())
        self.assertEqual(self.c.scalar('SELECT COUNT(*) FROM attempts'), 0)

    async def test_first_cancellation_during_scope_join_is_not_swallowed(self):
        io = self.c.engine.io
        entered, release = asyncio.Event(), asyncio.Event()
        async def child():
            entered.set()
            await release.wait()
            return await io.call(self.c.repo.snapshot, self.c.task, 'p')
        async def parent():
            async with self.scope():
                io.owned_task(child())
        parent_task = asyncio.create_task(parent())
        await entered.wait()  # Parent has entered scope's join, no earlier cancel.
        parent_task.cancel()
        await asyncio.sleep(0)
        self.assertFalse(parent_task.done())
        release.set()
        with self.assertRaises(asyncio.CancelledError):
            await parent_task
        await until(lambda: not io._operations)

    async def test_parent_cannot_issue_business_children_after_stop_or_scope_exit(self):
        io = self.c.engine.io
        async def noop():
            return None
        with io.operation(self.c.task, 'p', issuer=self.c.engine._io_issuer):
            io.stop_accepting()
            with self.assertRaises(AdmissionStopped):
                io.owned_task(noop(), role='business', issuer=self.c.engine._io_issuer)
        with self.assertRaises(AdmissionStopped):
            io.owned_task(noop())

    async def test_callback_is_bound_once_to_exact_task_and_expires(self):
        io = self.c.engine.io
        release = asyncio.Event()
        calls = []
        async def callback():
            calls.append('called')
        async with self.scope():
            grant = io.owned_callback(callback)
            async def recipient():
                await release.wait()
                await grant()
                with self.assertRaises(AdmissionStopped):
                    await grant()
            target = asyncio.create_task(recipient())
            grant.bind(target)
            with self.assertRaises(AdmissionStopped):
                await grant()
            with self.assertRaises(AdmissionStopped):
                grant.bind(target)
            release.set()
            await target
        self.assertEqual(calls, ['called'])
        with self.assertRaises(AdmissionStopped):
            await grant()
        self.assertFalse(io._operations)

    async def test_scope_wait_has_deadline_and_retains_unconfirmed_child(self):
        io = self.c.engine.io
        release = asyncio.Event()
        async def child():
            await release.wait()
        with self.assertRaisesRegex(RuntimeError, 'child cleanup unconfirmed'):
            async with self.scope(timeout=.02):
                task = io.owned_task(child())
        with self.assertRaisesRegex(RuntimeError, 'operation ownership unconfirmed'):
            await io.aclose(timeout=.01)
        release.set()
        await task
        await until(lambda: not io._operations)

    async def test_expired_child_cannot_keep_settlement_permission_alive(self):
        io = self.c.engine.io
        release = asyncio.Event()
        async def child():
            await release.wait()
            with self.assertRaises(AdmissionStopped):
                await io.call(self.c.repo.snapshot, self.c.task, 'p')
        with self.assertRaisesRegex(RuntimeError, 'child cleanup unconfirmed'):
            async with self.scope(timeout=.02):
                task = io.owned_task(child())
        release.set()
        await task
        await until(lambda: not io._operations)

    async def test_callback_from_another_engine_context_cannot_execute(self):
        io = self.c.engine.io
        tmp = TemporaryDirectory()
        other = LoopControl(tmp.name)
        calls = []
        release = asyncio.Event()
        async def callback():
            calls.append('cross-engine side effect')
        try:
            async with self.scope():
                grant = io.owned_callback(callback)
                async def recipient():
                    await release.wait()
                    with self.assertRaises(AdmissionStopped):
                        await grant()
                with other.engine.io.operation(other.task, 'p', issuer=other.engine._io_issuer):
                    task = asyncio.create_task(recipient())
                grant.bind(task)
                release.set()
                await task
            self.assertEqual(calls, [])
        finally:
            await other.close()
            tmp.cleanup()

    async def test_completed_child_before_scope_exit_leaves_no_owner(self):
        io = self.c.engine.io
        async with self.scope():
            value = await io.owned_task(io.call(self.c.repo.snapshot, self.c.task, 'p'))
            self.assertEqual(value['task']['task_id'], self.c.task)
        await until(lambda: not io._operations)


class SessionAffinityTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.session = IsolationSession()
        self.session.prepare()
        self.session._client, self.session._channel = Mock(), Mock()

    async def asyncTearDown(self):
        await self.session.aclose()

    async def test_bound_sync_close_rejects_before_state_change_then_aclose_works(self):
        self.session._io._bind_loop()
        before = self.session.close_status
        with self.assertRaisesRegex(IsolationError, 'REQUIRES_ACLOSE'):
            self.session.close()
        self.assertEqual(before, self.session.close_status)
        self.session._channel.close.assert_not_called()
        await self.session.aclose()
        self.assertEqual(self.session.close_status['state'], 'CLOSED')
        self.session.close()  # Idempotent on the owner thread after full close.

    async def test_foreign_thread_close_and_aclose_io_reject_without_touching_resources(self):
        self.session._io._bind_loop()
        before = self.session.close_status
        failures = []
        barrier = threading.Barrier(2)
        def foreign():
            barrier.wait(3)
            for fn in (self.session.close, lambda: asyncio.run(self.session.aclose_io())):
                try:
                    fn()
                except BaseException as error:
                    failures.append(error)
        thread = threading.Thread(target=foreign)
        thread.start(); barrier.wait(3); thread.join(3)
        self.assertFalse(thread.is_alive())
        self.assertEqual(len(failures), 2)
        self.assertEqual(before, self.session.close_status)
        self.session._client.close.assert_not_called()
        self.session._channel.close.assert_not_called()
        await self.session.aclose()

    async def test_foreign_close_races_active_exchange_without_closing_channel(self):
        entered, release = asyncio.Event(), asyncio.Event()
        async def exchange(packet):
            entered.set()
            await release.wait()
        with patch.object(self.session, '_exchange', side_effect=exchange):
            task = asyncio.create_task(self.session.exchange('packet'))
            await entered.wait()
            failures = []
            def close():
                try:
                    self.session.close()
                except IsolationError as error:
                    failures.append(error)
            thread = threading.Thread(target=close)
            thread.start(); thread.join(3)
            self.assertEqual(len(failures), 1)
            self.session._channel.close.assert_not_called()
            release.set()
            await task
        await self.session.aclose()

    async def test_unbound_sync_compatibility_stops_admission(self):
        self.session.close()
        self.assertFalse(self.session._accepting)
        self.assertIsNone(self.session._client)
        self.assertIsNone(self.session._channel)
        with self.assertRaisesRegex(IsolationError, 'STOPPING'):
            await self.session.exchange('late')


class AdapterEntryTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.tmp = TemporaryDirectory()
        self.c = LoopControl(self.tmp.name)

    async def asyncTearDown(self):
        await self.c.close()
        self.tmp.cleanup()

    async def test_cancel_between_child_creation_and_dispatch_never_calls_adapter(self):
        cancel = asyncio.Event()
        adapter = AsyncMock(return_value=ModelResponse('{}'))
        self.c.gateway.adapter = SimpleNamespace(complete=adapter)
        request = SimpleNamespace(attempt_id='a', deadline_monotonic_us=self.c.clock.now().monotonic_us + 1000)
        asyncio.get_running_loop().call_soon(cancel.set)
        _, failure = await self.c.gateway._guarded_complete(request, cancel)
        adapter.assert_not_called()
        self.assertEqual(failure.code, ErrorCode.CANCELLED)

    async def test_deadline_between_child_creation_and_dispatch_never_calls_adapter(self):
        now = self.c.clock.now().monotonic_us
        adapter = AsyncMock(return_value=ModelResponse('{}'))
        self.c.gateway.adapter = SimpleNamespace(complete=adapter)
        # Clock mock changes only when dispatch is scheduled, after outer check.
        clock = self.c.gateway.clock
        original = clock.now
        expired = False
        def advance():
            nonlocal expired
            expired = True
        def now_value():
            value = original()
            return SimpleNamespace(monotonic_us=now + 2000 if expired else value.monotonic_us)
        asyncio.get_running_loop().call_soon(advance)
        with patch.object(clock, 'now', side_effect=now_value):
            _, failure = await self.c.gateway._guarded_complete(
                SimpleNamespace(attempt_id='a', deadline_monotonic_us=now + 1000), asyncio.Event())
        adapter.assert_not_called()
        self.assertEqual(failure.code, ErrorCode.TIMEOUT)


class EvaluationTests(unittest.IsolatedAsyncioTestCase):
    # Reuse only the simulated OS/broker fixtures, NOT the inherited test set.
    asyncSetUp = runtime_fixture.RuntimeIsolationTests.asyncSetUp
    double = runtime_fixture.RuntimeIsolationTests.double

    def control(self):
        c = runtime_fixture.RuntimeIsolationTests.control(self, cleanup=False)
        async def close():
            try:
                await c.close_loop()
            except RuntimeError:
                # Synthetic submit failure tests must assert production refusal
                # separately. Dispose physical fixture resources only; preserve
                # UNKNOWN records and Database Engine authority.
                self.assertIs(getattr(self, 'expected_unknown', None), c.engine)
                self.assertTrue(c.engine.io._submission_unknown)
                self.assertNotEqual(c.engine.state, Lifecycle.CLOSED)
                self.assertIs(c.db._runtime_engine, c.engine)
                await c.engine.tools.runner.aclose()
                if c.engine.session is not None:
                    await c.engine.session.aclose()
                c.engine.io._pool.shutdown(wait=False)
                await until(lambda: all(not t.is_alive() for t in c.engine.io._pool._threads))
                c.db.close()
        self.addAsyncCleanup(close)
        return c

    async def prepared(self):
        c = self.control()
        adapter = self.double(c)
        await c.run()
        return c, adapter

    async def test_normal_evaluate_is_shared_and_not_replayed(self):
        c, adapter = await self.prepared()
        first, second = await asyncio.gather(c.engine.evaluate_isolated(c.task, 'p'),
                                            c.engine.evaluate_isolated(c.task, 'p'))
        self.assertEqual(first, second)
        self.assertEqual(first, await c.engine.evaluate_isolated(c.task, 'p'))
        adapter.test_broker.evaluate.assert_called_once()

    async def test_stopping_first_refuses_evaluate_without_rpc(self):
        c, adapter = await self.prepared()
        await c.engine.shutdown()
        with self.assertRaises(InvalidState):
            await c.engine.evaluate_isolated(c.task, 'p')
        adapter.test_broker.evaluate.assert_not_called()

    async def test_stop_after_cleanup_before_evaluator_refuses_business_rpc(self):
        c, adapter = await self.prepared()
        entered, release = asyncio.Event(), asyncio.Event()
        cleanup = c.engine.tools.cleanup_task
        async def blocked(*args, **kwargs):
            await cleanup(*args, **kwargs)
            entered.set()
            await release.wait()
        with patch.object(c.engine.tools, 'cleanup_task', side_effect=blocked):
            evaluation = asyncio.create_task(c.engine.evaluate_isolated(c.task, 'p'))
            await entered.wait()
            shutdown = asyncio.create_task(c.engine.shutdown())
            await until(lambda: c.engine.state == Lifecycle.STOPPING)
            self.assertFalse(shutdown.done())
            release.set()
            with self.assertRaises(AdmissionStopped):
                await evaluation
            await shutdown
        adapter.test_broker.evaluate.assert_not_called()

    async def test_started_evaluation_cancelled_waiter_is_joined_before_shutdown(self):
        c, adapter = await self.prepared()
        entered, release = threading.Event(), threading.Event()
        def evaluate(report):
            entered.set()
            self.assertTrue(release.wait(4))
            return dict(status='not_scored')
        adapter.test_broker.evaluate.side_effect = evaluate
        waiter = asyncio.create_task(c.engine.evaluate_isolated(c.task, 'p'))
        await until(entered.is_set)
        owner = c.engine._evaluations[('p', c.task)]
        waiter.cancel(); waiter.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await waiter
        shutdown = asyncio.create_task(c.engine.shutdown())
        await until(lambda: c.engine.state == Lifecycle.STOPPING)
        self.assertFalse(shutdown.done())
        self.assertFalse(owner.cancelled())
        release.set()
        await shutdown
        self.assertEqual(owner.result(), dict(status='not_scored'))
        adapter.test_broker.evaluate.assert_called_once()

    async def test_evaluate_unknown_after_cleanup_blocks_session_rpc_and_closed(self):
        c, adapter = await self.prepared()
        io = c.engine.io
        entered, release = asyncio.Event(), asyncio.Event()
        cleanup = c.engine.tools.cleanup_task
        async def blocked(*args, **kwargs):
            await cleanup(*args, **kwargs)
            entered.set()
            await release.wait()
        with patch.object(c.engine.tools, 'cleanup_task', side_effect=blocked):
            evaluation = asyncio.create_task(c.engine.evaluate_isolated(c.task, 'p'))
            await entered.wait()
            async with io.scope(c.task, 'p', issuer=c.engine._io_issuer):
                snapshot = await io.call(c.repo.snapshot, c.task, 'p')
                verified_attempt = snapshot['checkpoint']['call']['attempt_id']
                self.assertIn(verified_attempt, io._owner().attempts)
                with patch.object(io._pool, 'submit', side_effect=RuntimeError('submit result UNKNOWN')):
                    with self.assertRaisesRegex(RuntimeError, 'submit result UNKNOWN'):
                        await io.call(c.repo.snapshot, c.task, 'p')
                never_called = AsyncMock()
                with patch.object(adapter, 'complete', new=never_called):
                    _, failure = await c.gateway._guarded_complete(SimpleNamespace(
                        attempt_id=verified_attempt, deadline_monotonic_us=c.clock.now().monotonic_us + 1000000),
                        asyncio.Event(), io=io)
                never_called.assert_not_called()
                self.assertEqual(failure.result_state, ResultState.UNKNOWN)
            self.expected_unknown = c.engine
            release.set()
            with self.assertRaises(AdmissionStopped):
                await evaluation
        adapter.test_broker.evaluate.assert_not_called()
        for _ in range(2):
            with self.assertRaisesRegex(RuntimeError, 'submission ownership unconfirmed'):
                await c.engine.shutdown()
            self.assertNotEqual(c.engine.state, Lifecycle.CLOSED)
            self.assertIs(c.db._runtime_engine, c.engine)

    async def test_unknown_evaluation_error_is_not_replayed(self):
        c, adapter = await self.prepared()
        error = OSError('evaluation outcome unknown')
        adapter.test_broker.evaluate.side_effect = error
        for _ in range(2):
            with self.assertRaisesRegex(OSError, 'evaluation outcome unknown'):
                await c.engine.evaluate_isolated(c.task, 'p')
        adapter.test_broker.evaluate.assert_called_once()

    async def test_started_evaluator_return_during_engine_unknown_is_observation_only(self):
        c, adapter = await self.prepared()
        entered, release = threading.Event(), threading.Event()
        def evaluate(report):
            entered.set()
            self.assertTrue(release.wait(4))
            return dict(status='observed')
        adapter.test_broker.evaluate.side_effect = evaluate
        evaluation = asyncio.create_task(c.engine.evaluate_isolated(c.task, 'p'))
        await until(entered.is_set)
        io = c.engine.io
        async with io.scope(c.task, 'p', issuer=c.engine._io_issuer):
            with patch.object(io._pool, 'submit', side_effect=RuntimeError('partial submit UNKNOWN')):
                with self.assertRaisesRegex(RuntimeError, 'partial submit UNKNOWN'):
                    await io.call(c.repo.snapshot, c.task, 'p')
        self.expected_unknown = c.engine
        release.set()
        with self.assertRaisesRegex(AdmissionStopped, 'ownership unknown'):
            await evaluation
        self.assertEqual(c.engine._evaluation_observations[('p', c.task)], dict(status='observed'))
        with self.assertRaisesRegex(RuntimeError, 'submission ownership unconfirmed'):
            await c.engine.shutdown()
        self.assertIs(c.db._runtime_engine, c.engine)
        adapter.test_broker.evaluate.assert_called_once()
