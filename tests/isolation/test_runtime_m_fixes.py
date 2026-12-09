"""M1--M4 deterministic races; no supervisor, tool process, or signal."""
import asyncio
from concurrent.futures import Future
from pathlib import Path
import threading
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import AsyncMock, Mock, patch

from agent_task_platform.runtime.io import RepositoryIO, AdmissionStopped, _Submission
from agent_task_platform.runtime.engine import Lifecycle
from agent_task_platform.isolation.session import IsolationSession, RunBinding
from agent_task_platform.isolation.protocol import IsolationError
from agent_task_platform.persistence.database import Database
from agent_task_platform.persistence.writer import Writer
from agent_task_platform.models.scripted import FakeStep, Fault
from test_runtime import host_initialize
from loop_support import LoopControl


async def until(predicate):
    async with asyncio.timeout(4):
        while not predicate():
            await asyncio.sleep(.001)


class SubmissionGateTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.io = RepositoryIO()
        self.io.prepare()
        self.gates = []

    async def asyncTearDown(self):
        for gate in self.gates:
            gate.set()
        try:
            await self.io.aclose()
        except RuntimeError:
            # Fault fixture only: stop physical idle workers, KEEP UNKNOWN and
            # its production root/receipt. This is NOT successful recovery.
            self.io._pool.shutdown(wait=False)
            await until(lambda: all(not t.is_alive() for t in self.io._pool._threads))

    async def test_unknown_wins_after_queued_call_admission_no_fourth_submit_or_write(self):
        entered = [threading.Event(), threading.Event()]
        releases = [threading.Event(), threading.Event()]
        self.gates += releases
        def blocked(i):
            entered[i].set()
            self.assertTrue(releases[i].wait(4))
        writes, submits = [], []
        original = self.io._pool.submit
        def submit(fn):
            submits.append(fn)
            if len(submits) == 3:
                raise RuntimeError('partial submit UNKNOWN')
            return original(fn)
        with patch.object(self.io._pool, 'submit', side_effect=submit):
            a = asyncio.create_task(self.io.call(blocked, 0))
            b = asyncio.create_task(self.io.call(blocked, 1))
            await until(lambda: all(e.is_set() for e in entered))
            c = asyncio.create_task(self.io.call(writes.append, 'C'))
            d = asyncio.create_task(self.io.call(writes.append, 'D'))
            await until(lambda: len(self.io._submissions) == 4)
            # Real thread releases the slot only after C and D are registered.
            host = threading.Thread(target=releases[0].set)
            host.start(); host.join(2)
            await until(lambda: c.done() and d.done())
            releases[1].set()
            results = await asyncio.gather(a, b, c, d, return_exceptions=True)
        self.assertIsInstance(results[2], RuntimeError)
        self.assertIsInstance(results[3], AdmissionStopped)
        self.assertEqual(len(submits), 3)
        self.assertEqual(writes, [])
        for _ in range(2):
            with self.assertRaisesRegex(RuntimeError, 'submission ownership unconfirmed'):
                await self.io.aclose()
        self.assertTrue(self.io._submission_unknown)
        self.assertIn(self.io, RepositoryIO._unconfirmed_owners)
        self.assertEqual(len(self.io._submissions), 1)

    async def test_actual_work_start_before_unknown_keeps_completion_responsibility(self):
        entered, release = threading.Event(), threading.Event()
        self.gates.append(release)
        writes = []
        def work():
            entered.set()
            self.assertTrue(release.wait(4))
            writes.append('already-started')
        operation = asyncio.create_task(self.io.call(work))
        await until(entered.is_set)
        receipt = _Submission()
        self.io._submissions.add(receipt)
        host = threading.Thread(target=lambda: self.io._unknown(receipt, RuntimeError('unknown')))
        host.start(); host.join(2)
        with patch.object(self.io._pool, 'submit', wraps=self.io._pool.submit) as submit:
            with self.assertRaises(AdmissionStopped):
                await self.io.call(writes.append, 'late')
            submit.assert_not_called()
        release.set()
        await operation
        self.assertEqual(writes, ['already-started'])
        with self.assertRaises(RuntimeError):
            await self.io.aclose()

    async def test_enqueue_wins_and_unknown_waits_until_submit_returns(self):
        entered, attempting, unknown_set = threading.Event(), threading.Event(), threading.Event()
        receipt, raw_futures, writes = _Submission(), [], []
        self.io._submissions.add(receipt)
        def unknown():
            self.assertTrue(entered.wait(4))
            attempting.set()
            self.io._unknown(receipt, RuntimeError('another submit unknown'))
            unknown_set.set()
        host = threading.Thread(target=unknown)
        host.start()
        original = self.io._pool.submit
        work = self.io._work
        def worker(*args):
            self.assertTrue(unknown_set.wait(4))
            return work(*args)
        def submit(fn):
            entered.set()  # _begin_submission has already committed SUBMITTING.
            self.assertTrue(attempting.wait(4))
            self.assertFalse(unknown_set.is_set(), 'UNKNOWN must wait for actual enqueue')
            raw = original(fn)
            raw_futures.append(raw)
            return raw
        with patch.object(self.io._pool, 'submit', side_effect=submit) as submission, \
             patch.object(self.io, '_work', side_effect=worker):
            with self.assertRaises(AdmissionStopped):
                await self.io.call(writes.append, 'never-started')
            submission.assert_called_once()
        host.join(3)
        self.assertFalse(host.is_alive())
        self.assertEqual(writes, [])
        self.assertTrue(raw_futures[0].done())
        self.assertFalse(raw_futures[0].cancelled())
        with self.assertRaisesRegex(RuntimeError, 'submission ownership unconfirmed'):
            await self.io.aclose()
        self.assertIn(receipt, self.io._submissions)


class RuntimePermissionTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.tmp = TemporaryDirectory()
        self.c = LoopControl(self.tmp.name)

    async def asyncTearDown(self):
        if self.c is not None:
            await self.c.close()
        self.tmp.cleanup()

    async def stop_at(self, name):
        entered, release = asyncio.Event(), asyncio.Event()
        async def boundary(phase, task):
            if phase == name:
                entered.set()
                await release.wait()
        self.c.engine._boundary_hook = boundary
        await self.c.engine.start()
        run = asyncio.create_task(self.c.engine.run(self.c.task, 'p'))
        await asyncio.wait_for(entered.wait(), 4)
        close = asyncio.create_task(self.c.engine.shutdown())
        await until(lambda: self.c.engine.state == Lifecycle.STOPPING)
        release.set()
        await run
        await close

    async def test_stopping_before_prepare_creates_no_attempt(self):
        await self.stop_at('before_prepare')
        self.assertEqual(self.c.scalar('SELECT COUNT(*) FROM attempts'), 0)
        self.assertEqual(len(self.c.fake.receipts), 0)

    async def test_reserved_before_stop_never_creates_dispatch_permit(self):
        await self.stop_at('after_prepare')
        self.assertEqual(self.c.scalar('SELECT COUNT(*) FROM attempts'), 1)
        self.assertEqual(self.c.scalar("SELECT COUNT(*) FROM attempts WHERE dispatch_state='reserved'"), 1)
        self.assertEqual(len(self.c.fake.receipts), 0)
        self.assertEqual(self.c.repo.budget._permits, {})

    async def test_intent_before_stop_does_not_consume_permit_or_call_adapter(self):
        await self.stop_at('after_intent')
        self.assertEqual(len(self.c.fake.receipts), 0)
        self.assertEqual(self.c.scalar("SELECT COUNT(*) FROM attempts WHERE dispatch_state='intent'"), 1)

    async def test_consumed_permit_before_stop_does_not_start_adapter(self):
        entered, release = threading.Event(), threading.Event()
        consume = self.c.repo.budget.consume_dispatch_permit
        work = self.c.engine.io._work
        consumed = []
        def blocked(owner, fn, args, kwargs):
            result = work(owner, fn, args, kwargs)
            if fn != consume:
                return result
            consumed.append(result)
            entered.set()
            self.assertTrue(release.wait(4))
            return result
        with patch.object(self.c.engine.io, '_work', side_effect=blocked):
            await self.c.engine.start()
            run = asyncio.create_task(self.c.engine.run(self.c.task, 'p'))
            await until(entered.is_set)
            close = asyncio.create_task(self.c.engine.shutdown())
            await until(lambda: self.c.engine.state == Lifecycle.STOPPING)
            release.set()
            await run
            await close
        self.assertEqual(consumed, [True])
        self.assertEqual(len(self.c.fake.receipts), 0)
        self.assertEqual(self.c.scalar('SELECT COUNT(*) FROM runtime_results'), 1)

    async def test_started_adapter_retains_observation_and_settlement_after_stop(self):
        self.c.fake.steps = (FakeStep(fault=Fault.TIMEOUT),)
        await self.c.engine.start()
        run = asyncio.create_task(self.c.engine.run(self.c.task, 'p'))
        await asyncio.wait_for(self.c.fake.received.wait(), 4)
        self.assertEqual(len(self.c.fake.active_attempts), 1)
        close = asyncio.create_task(self.c.engine.shutdown())
        await run
        await close
        self.assertEqual(len(self.c.fake.receipts), 1)
        self.assertTrue(self.c.fake.receipts[0].execution_started)
        self.assertEqual(self.c.fake.active_attempts, set())
        self.assertEqual(self.c.scalar('SELECT COUNT(*) FROM runtime_results'), 1)
        self.assertEqual(self.c.scalar("SELECT COUNT(*) FROM attempts WHERE completion_state='pending'"), 0)

    async def test_returned_result_persists_after_stop_without_advancing_decision(self):
        await self.stop_at('after_adapter')
        self.assertEqual(len(self.c.fake.receipts), 1)
        self.assertEqual(self.c.scalar('SELECT COUNT(*) FROM runtime_results'), 1)
        self.assertEqual(self.c.scalar('SELECT COUNT(*) FROM runtime_decisions'), 0)

    async def test_unrelated_task_cannot_mint_or_borrow_engine_scope(self):
        io = self.c.engine.io
        await self.c.engine.start()
        with self.assertRaisesRegex(AdmissionStopped, 'issuer'):
            with io.operation(self.c.task, 'p'):
                self.fail('forged owner')
        other = RepositoryIO()
        host_initialize(self, other.prepare)
        try:
            with io.operation(self.c.task, 'p', issuer=self.c.engine._io_issuer):
                other.stop_accepting()
                with self.assertRaises(AdmissionStopped):
                    await other.call(self.c.repo.snapshot, self.c.task, 'p')
        finally:
            await other.aclose()

    async def test_stopping_during_session_check_prevents_open_without_inventing_proof(self):
        session = IsolationSession()
        host_initialize(self, session.prepare)
        entered, release = threading.Event(), threading.Event()
        client = Mock()
        policy = dict(mode='linux-uid-cgroup-v1', deployment_digest='b' * 64)
        def check():
            entered.set()
            self.assertTrue(release.wait(4))
            return dict(digest=policy['deployment_digest'])
        client.check.side_effect = check
        initialize = AsyncMock()
        io = self.c.engine.io
        await self.c.engine.start()
        try:
            with io.operation(self.c.task, 'p', issuer=self.c.engine._io_issuer), \
                 patch('agent_task_platform.isolation.session.BrokerClient', return_value=client):
                begin = asyncio.create_task(session.begin(self.c.task, 'p', 123, policy,
                    initialize=initialize, admission=io.business_guard()))
                await until(entered.is_set)
                self.c.engine.state = Lifecycle.STOPPING
                release.set()
                with self.assertRaises(AdmissionStopped):
                    await begin
            client.open.assert_not_called()
            client.drain.assert_not_called()
            client.close.assert_called_once()
            initialize.assert_not_called()
            self.assertIsNone(session.cleanup_proof)
        finally:
            release.set()
            await session.aclose()

    async def test_session_open_started_before_stop_is_adopted_and_drained(self):
        session = IsolationSession()
        host_initialize(self, session.prepare)
        entered, release = threading.Event(), threading.Event()
        client, channel = Mock(), Mock()
        policy = dict(mode='linux-uid-cgroup-v1', deployment_digest='b' * 64)
        client.check.return_value = dict(digest=policy['deployment_digest'])
        def opening(run, *args):
            entered.set()
            self.assertTrue(release.wait(4))
            return channel
        client.open.side_effect = opening
        client.drain.side_effect = lambda: dict(cgroup='/sys/fs/cgroup/atp-isolated/' +
                                               session.run_binding.run, procs=[], populated=0)
        initialize = AsyncMock()
        io = self.c.engine.io
        await self.c.engine.start()
        try:
            with io.operation(self.c.task, 'p', issuer=self.c.engine._io_issuer), \
                 patch('agent_task_platform.isolation.session.BrokerClient', return_value=client):
                begin = asyncio.create_task(session.begin(self.c.task, 'p', 123, policy,
                    initialize=initialize, admission=io.business_guard()))
                await until(entered.is_set)
                self.c.engine.state = Lifecycle.STOPPING
                channel.close.assert_not_called()
                release.set()
                with self.assertRaises(AdmissionStopped):
                    await begin
            client.open.assert_called_once()
            client.drain.assert_called_once()
            channel.close.assert_called_once()
            client.close.assert_called_once()
            initialize.assert_not_called()
            self.assertTrue(session.drained)
        finally:
            release.set()
            await session.aclose()

    async def test_unknown_revokes_business_permits_dispatch_and_settlement(self):
        io = self.c.engine.io
        await self.c.engine.start()
        with io.operation(self.c.task, 'p', issuer=self.c.engine._io_issuer):
            receipt = _Submission()
            io._submissions.add(receipt)
            barrier = threading.Barrier(2)
            def unknown():
                barrier.wait(3)
                io._unknown(receipt, RuntimeError('synthetic partial submission'))
            host = threading.Thread(target=unknown)
            host.start(); barrier.wait(3); host.join(3)
            with patch.object(io._pool, 'submit', wraps=io._pool.submit) as submit:
                calls = ((self.c.repo.prepare, ('cmd', self.c.task, 'p')),
                         (self.c.repo.budget.authorize_dispatch, ('cmd', 'attempt', 'p')),
                         (self.c.repo.budget.consume_dispatch_permit, ('attempt', 'p')),
                         (self.c.repo.snapshot, (self.c.task, 'p')))
                for fn, args in calls:
                    with self.assertRaises(AdmissionStopped):
                        await io.call(fn, *args)
                with self.assertRaises(AdmissionStopped):
                    io.begin_dispatch()
                submit.assert_not_called()
        for _ in range(2):
            with self.assertRaisesRegex(RuntimeError, 'submission ownership unconfirmed'):
                await self.c.engine.shutdown()
            self.assertEqual(self.c.engine.state, Lifecycle.UNHEALTHY)
            self.assertIs(self.c.db._runtime_engine, self.c.engine)
        # Deliberate UNKNOWN fixture: no hidden work exists. Dispose physical
        # threads/database only; preserve every production UNKNOWN receipt.
        io._pool.shutdown(wait=False)
        await until(lambda: all(not t.is_alive() for t in io._pool._threads))
        self.c.db.close()
        self.c = None

    async def test_stopping_during_recovery_read_blocks_new_attempt(self):
        entered, release = threading.Event(), threading.Event()
        original = self.c.repo.recovery_view
        work = self.c.engine.io._work
        def blocked(owner, fn, args, kwargs):
            result = work(owner, fn, args, kwargs)
            if fn != original:
                return result
            entered.set()
            self.assertTrue(release.wait(4))
            return result
        with patch.object(self.c.engine.io, '_work', side_effect=blocked):
            await self.c.engine.start()
            run = asyncio.create_task(self.c.engine.run(self.c.task, 'p'))
            await until(entered.is_set)
            close = asyncio.create_task(self.c.engine.shutdown())
            await until(lambda: self.c.engine.state == Lifecycle.STOPPING)
            release.set()
            await run
            await close
        self.assertEqual(self.c.scalar('SELECT COUNT(*) FROM attempts'), 0)
        self.assertEqual(len(self.c.fake.receipts), 0)

    async def test_transaction_waiting_before_begin_is_revoked(self):
        entered, release = threading.Event(), threading.Event()
        def hook(phase, command):
            if phase == 'before_begin' and 'prepare' == kinds.get(command):
                entered.set()
                self.assertTrue(release.wait(4))
        kinds = {}
        original = self.c.db.command
        def command(key, kind, *args, **kwargs):
            if kind == 'reserve_budget':
                kinds[key] = 'prepare'
            return original(key, kind, *args, **kwargs)
        self.c.db.fault_hook = hook
        with patch.object(self.c.db, 'command', side_effect=command):
            await self.c.engine.start()
            run = asyncio.create_task(self.c.engine.run(self.c.task, 'p'))
            await until(entered.is_set)
            close = asyncio.create_task(self.c.engine.shutdown())
            await until(lambda: self.c.engine.state == Lifecycle.STOPPING)
            release.set()
            await run
            await close
        self.assertEqual(self.c.scalar('SELECT COUNT(*) FROM attempts'), 0)

    async def test_settlement_is_finite_task_bound_and_not_inherited(self):
        io = self.c.engine.io
        await self.c.engine.start()
        with io.operation(self.c.task, 'p', issuer=self.c.engine._io_issuer):
            io.stop_accepting()
            snapshot = await io.call(self.c.repo.snapshot, self.c.task, 'p')
            self.assertEqual(snapshot['task']['task_id'], self.c.task)
            with self.assertRaises(AdmissionStopped):
                await io.call(lambda: self.fail('arbitrary cleanup callback'))
            with self.assertRaises(AdmissionStopped):
                await io.call(self.c.repo.snapshot, 'other-task', 'p')
            with self.assertRaises(AdmissionStopped):
                await io.call(self.c.repo.snapshot, self.c.task, 'other-project')
            inherited = asyncio.create_task(io.call(self.c.repo.snapshot, self.c.task, 'p'))
            with self.assertRaises(AdmissionStopped):
                await inherited
            delegated = io.owned_task(io.call(self.c.repo.snapshot, self.c.task, 'p'))
            self.assertEqual((await delegated)['task']['task_id'], self.c.task)
            with self.assertRaises(AdmissionStopped):
                await io.call(self.c.repo.prepare, 'no', self.c.task, 'p')


class SessionExchangeTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.session = IsolationSession()
        self.session.prepare()
        self.channel, self.client = Mock(), Mock()
        self.session._channel, self.session._client = self.channel, self.client
        self.session._binding = RunBinding('p', 't', 'a' * 64, 1, 'b' * 64)
        self.session._open_attempted = True
        self.client.drain.return_value = dict(cgroup='/sys/fs/cgroup/atp-isolated/' + 'a' * 64,
                                             procs=[], populated=0)

    async def asyncTearDown(self):
        try:
            await self.session.aclose()
        except IsolationError:
            # Keep reader UNKNOWN and handle roots; no forged production close.
            await self.session.aclose_io()

    async def test_active_and_queued_exchange_are_joined_before_channel_close(self):
        entered, cleanup, release = asyncio.Event(), asyncio.Event(), asyncio.Event()
        sent, ordering = [], []
        async def exchange(packet):
            sent.append(packet)
            entered.set()
            try:
                await asyncio.Event().wait()
            finally:
                cleanup.set()
                await release.wait()
                ordering.append('reader-removed')
        def close_channel():
            self.assertEqual(self.session._exchanges, set())
            self.assertEqual(ordering, ['reader-removed'])
            ordering.append('channel-closed')
        self.channel.close.side_effect = close_channel
        with patch.object(self.session, '_exchange', side_effect=exchange):
            a = asyncio.create_task(self.session.exchange('A'))
            await entered.wait()
            b = asyncio.create_task(self.session.exchange('B'))
            await until(lambda: len(self.session._exchanges) == 2)
            close = asyncio.create_task(self.session.aclose())
            await cleanup.wait()
            self.channel.close.assert_not_called()
            self.assertFalse(close.done())
            with self.assertRaisesRegex(IsolationError, 'STOPPING'):
                await self.session.exchange('C')
            close.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await close
            self.assertFalse(self.session._close_task.cancelled())
            release.set()
            await asyncio.gather(a, b, return_exceptions=True)
            await self.session.aclose()
        self.assertEqual(sent, ['A'])
        self.assertEqual(ordering, ['reader-removed', 'channel-closed'])
        self.assertEqual(self.session._exchanges, set())
        self.assertEqual(self.session.close_status['state'], 'CLOSED')

    async def test_reader_cleanup_failure_keeps_channel_and_refuses_drain_retry(self):
        loop = asyncio.get_running_loop()
        registered = asyncio.Event()
        self.channel.fileno.return_value = 123456
        def register(fd, wake):
            registered.set()
        with patch('agent_task_platform.isolation.session.send'), \
             patch('agent_task_platform.isolation.session.receive', side_effect=BlockingIOError), \
             patch.object(loop, 'add_reader', side_effect=register), \
             patch.object(loop, 'remove_reader', side_effect=OSError('reader cleanup unknown')):
            operation = asyncio.create_task(self.session.exchange('A'))
            await registered.wait()
            operation.cancel()
            with self.assertRaisesRegex(OSError, 'reader cleanup unknown'):
                await operation
        for _ in range(2):
            with self.assertRaisesRegex(IsolationError, 'EXCHANGE_OWNERSHIP_UNCONFIRMED'):
                await self.session.aclose()
        self.channel.close.assert_not_called()
        self.client.close.assert_not_called()
        self.assertNotEqual(self.session.close_status['state'], 'CLOSED')

    async def test_queued_waiter_cancel_and_failed_drain_retry_never_replay_send(self):
        entered = asyncio.Event()
        sent = []
        async def exchange(packet):
            sent.append(packet)
            entered.set()
            await asyncio.Event().wait()
        proof = self.client.drain.return_value
        self.client.drain.side_effect = [IsolationError('CGROUP_DRAINING'), proof]
        with patch.object(self.session, '_exchange', side_effect=exchange):
            a = asyncio.create_task(self.session.exchange('A'))
            await entered.wait()
            b = asyncio.create_task(self.session.exchange('B'))
            await until(lambda: len(self.session._exchanges) == 2)
            b.cancel()
            b.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await b
            with self.assertRaisesRegex(IsolationError, 'CGROUP_DRAINING'):
                await self.session.aclose()
            await asyncio.gather(a, return_exceptions=True)
            self.channel.close.assert_not_called()
            self.assertEqual(self.session._exchanges, set())
            await self.session.aclose()
        self.assertEqual(sent, ['A'])
        self.client.open.assert_not_called()
        self.channel.close.assert_called_once()
        self.assertEqual(self.session.close_status['state'], 'CLOSED')


class CloseWaiterCancellationTests(unittest.IsolatedAsyncioTestCase):
    async def test_cancelled_async_waiter_cannot_cancel_published_database_receipt(self):
        with TemporaryDirectory() as root:
            db = host_initialize(self, lambda: Database(Path(root) / 'close.db'))
            io = RepositoryIO()
            host_initialize(self, io.prepare)
            entered, release = threading.Event(), threading.Event()
            error = RuntimeError('owner root registration failed')
            class Registry(set):
                def add(self, value):
                    entered.set()
                    if not release.wait(4):
                        raise AssertionError('test barrier timed out')
                    raise error
            try:
                with patch.object(Database, '_close_owners', Registry()), \
                     patch.object(db._writer, 'close', wraps=db._writer.close) as writer_close:
                    first = asyncio.create_task(io.call(db.close))
                    await until(entered.is_set)
                    second = asyncio.create_task(io.call(db.close))
                    await until(lambda: len(io._submissions) == 2)
                    first.cancel(); first.cancel()
                    self.assertFalse(db._close_future.cancelled())
                    release.set()
                    results = await asyncio.gather(first, second, return_exceptions=True)
                    self.assertEqual(results, [error, error])
                    writer_close.assert_not_called()
                self.assertEqual(db.close_status['state'], 'UNKNOWN')
                self.assertTrue(db._close_future.done())
                self.assertFalse(db._close_future.cancelled())
                with self.assertRaisesRegex(RuntimeError, 'registration failed'):
                    db.close()
            finally:
                release.set()
                await io.aclose()
                # Registry-failure fixture disposal only, UNKNOWN is unchanged.
                db._writer.close()
                import os
                os.close(db._fd)


class ClosePublicationTests(unittest.TestCase):
    def test_database_registry_failure_resolves_all_waiters_without_fd_claim(self):
        with TemporaryDirectory() as root:
            db = Database(Path(root) / 'test.db')
            entered, release = threading.Event(), threading.Event()
            error = RuntimeError('owner registration failed')
            class Registry(set):
                def add(self, value):
                    entered.set()
                    if not release.wait(4):
                        raise AssertionError('test barrier timeout')
                    raise error
            errors = []
            def close():
                try:
                    db.close()
                except BaseException as exc:
                    errors.append(exc)
            fd = db._fd
            with patch.object(Database, '_close_owners', Registry()), \
                 patch.object(db._writer, 'close', wraps=db._writer.close) as writer_close, \
                 patch('agent_task_platform.persistence.database.os.close') as fd_close:
                first = threading.Thread(target=close)
                first.start()
                self.assertTrue(entered.wait(3))
                second = threading.Thread(target=close)
                second.start()
                release.set()
                first.join(3); second.join(3)
                self.assertFalse(first.is_alive() or second.is_alive())
                close()
                writer_close.assert_not_called()
                fd_close.assert_not_called()
            self.assertEqual(errors, [error] * 3)
            self.assertTrue(db._close_future.done())
            self.assertEqual(db.close_status['state'], 'UNKNOWN')
            self.assertEqual(db._fd, fd)
            self.assertIn(db, Database._close_receipts)
            # Synthetic registry failure physical disposal, not db.close success.
            db._writer.close()
            import os
            os.close(fd)

    def test_writer_registry_failure_resolves_all_waiters_and_does_not_retry_join(self):
        connection = Mock()
        writer = Writer(lambda: connection, lambda c, f, d: f(c))
        entered, release = threading.Event(), threading.Event()
        error = RuntimeError('writer registration failed')
        class Registry(set):
            def add(self, value):
                entered.set()
                if not release.wait(4):
                    raise AssertionError('test barrier timeout')
                raise error
        errors = []
        def close():
            try:
                writer.close()
            except BaseException as exc:
                errors.append(exc)
        join = writer._thread.join
        with patch.object(Writer, '_close_owners', Registry()), \
             patch.object(writer._thread, 'join', wraps=join) as joining:
            first = threading.Thread(target=close)
            first.start()
            self.assertTrue(entered.wait(3))
            second = threading.Thread(target=close)
            second.start()
            release.set()
            first.join(3); second.join(3)
            self.assertFalse(first.is_alive() or second.is_alive())
            close()
            joining.assert_not_called()
        self.assertEqual(errors, [error] * 3)
        self.assertTrue(writer._close_future.done())
        self.assertEqual(writer.startup, 'UNKNOWN')
        self.assertIn(writer, Writer._close_receipts)
        join(3)  # Physical test thread only; production UNKNOWN remains intact.
        self.assertFalse(writer._thread.is_alive())
