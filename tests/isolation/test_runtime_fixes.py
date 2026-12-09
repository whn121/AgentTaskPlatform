"""Deterministic F1--F4 races. Real threads, temporary DBs, NO child processes."""
import asyncio
from concurrent.futures import CancelledError
from pathlib import Path
import os
import threading
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from agent_task_platform.runtime.io import RepositoryIO
from agent_task_platform.persistence.database import Database
from agent_task_platform.persistence.writer import Writer
from agent_task_platform.isolation.session import IsolationSession, RunBinding
from agent_task_platform.isolation.protocol import IsolationError
from agent_task_platform.domain.errors import StorageUnavailable
from test_runtime import host_initialize, _TEST_THREAD_START


class FixedExecutorCloseTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.io = RepositoryIO(workers=2)
        self.release = threading.Event()
        self.threads = []

    async def asyncTearDown(self):
        self.release.set()
        for thread in self.threads:
            thread.join(3)
            self.assertFalse(thread.is_alive())
        try:
            await self.io.aclose()
        except RuntimeError:
            # Fault fixtures keep UNKNOWN intact; physical idle workers only.
            try:
                self.io._pool.shutdown(wait=False)
            except RuntimeError:
                pass
            for thread in self.io._pool._threads:
                if thread.ident is not None:
                    thread.join(3)
                    self.assertFalse(thread.is_alive())

    async def event(self, event):
        deadline = asyncio.get_running_loop().time() + 3
        while not event.is_set():
            self.assertLess(asyncio.get_running_loop().time(), deadline)
            await asyncio.sleep(.001)

    async def test_starting_partial_collection_refuses_close_and_stops_further_starts(self):
        entered = threading.Event()
        starts, errors = [], []
        original = threading.Thread.start
        def blocked(thread):
            if thread.name.startswith('runtime-io-'):
                starts.append(thread)
                entered.set()
                self.release.wait(3)
            original(thread)
        def prepare():
            try:
                self.io.prepare()
            except RuntimeError as error:
                errors.append(error)
        with patch.object(threading.Thread, 'start', new=blocked):
            host = threading.Thread(target=prepare)
            self.threads.append(host)
            _TEST_THREAD_START(host)
            await self.event(entered)
            self.assertEqual(len(self.io._pool._threads), 1)
            with self.assertRaisesRegex(RuntimeError, 'ownership unconfirmed'):
                await self.io.aclose()
            self.assertFalse(self.io._closed)
            self.release.set()
            host.join(3)
        self.assertEqual(len(starts), 1)
        self.assertEqual(len(errors), 1)
        with self.assertRaises(RuntimeError):
            await self.io.aclose()

    async def test_close_first_prevents_any_start(self):
        await self.io.aclose()
        with patch.object(threading.Thread, 'start', side_effect=AssertionError('late startup')):
            with self.assertRaises(RuntimeError):
                host_initialize(self, self.io.prepare)
        self.assertTrue(self.io._closed)
        self.assertEqual(self.io._pool._threads, set())

    async def test_completed_prepare_receipt_waits_for_every_actual_exit(self):
        entered = threading.Event()
        original = self.io._pool._worker
        def slow_exit():
            try:
                original()
            finally:
                entered.set()
                self.release.wait(3)
        with patch.object(self.io._pool, '_worker', new=slow_exit):
            host_initialize(self, self.io.prepare)
        closing = asyncio.create_task(self.io.aclose())
        await self.event(entered)
        self.assertEqual(len(self.io._threads), 2)
        self.assertFalse(closing.done())
        self.assertFalse(self.io._closed)
        closing.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await closing
        receipt = self.io._threads
        self.release.set()
        await self.io.aclose()
        self.assertIs(receipt, self.io._pool._close_receipt)
        self.assertTrue(all(not thread.is_alive() for thread in receipt))
        self.assertTrue(self.io._closed)

    async def test_start_unknown_cannot_issue_close_receipt(self):
        with patch.object(threading.Thread, 'start', side_effect=RuntimeError('unknown start')):
            with self.assertRaises(RuntimeError):
                host_initialize(self, self.io.prepare)
        for _ in range(2):
            with self.assertRaisesRegex(RuntimeError, 'ownership unconfirmed'):
                await self.io.aclose()
        self.assertIsNone(self.io._pool._close_receipt)
        self.assertFalse(self.io._closed)

    async def test_late_prepare_completion_before_shutdown_freezes_complete_receipt(self):
        entered = threading.Event()
        errors = []
        start = threading.Thread.start
        def delayed(thread):
            if thread.name == 'runtime-io-0':
                entered.set()
                self.release.wait(3)
            start(thread)
        def prepare():
            try: self.io.prepare()
            except BaseException as error: errors.append(error)
        with patch.object(threading.Thread, 'start', new=delayed):
            host = threading.Thread(target=prepare)
            self.threads.append(host)
            _TEST_THREAD_START(host)
            await self.event(entered)
            self.assertEqual(len(self.io._pool._threads), 1)
            shutdown = self.io._pool.shutdown
            def finish_then_shutdown(*, wait):
                self.release.set()
                host.join(3)
                self.assertFalse(host.is_alive())
                return shutdown(wait=wait)
            with patch.object(self.io._pool, 'shutdown', side_effect=finish_then_shutdown):
                await self.io.aclose()
        self.assertEqual(errors, [])
        self.assertEqual(len(self.io._threads), 2)
        self.assertTrue(all(not thread.is_alive() for thread in self.io._threads))

    async def test_stopping_allows_only_existing_operation_and_unknown_revokes_it(self):
        def cleanup():
            return 'owned-cleanup'
        issuer = self.io.configure_settlement(
            lambda owner, fn, args, kwargs: owner.identity == ('task', 'project') and fn is cleanup,
            lambda owner, fn, result: None)
        host_initialize(self, self.io.prepare)
        with self.io.operation('task', 'project', issuer=issuer):
            self.io.stop_accepting()
            self.assertEqual(await self.io.call(cleanup), 'owned-cleanup')
            with self.assertRaisesRegex(RuntimeError, 'stopping'):
                await self.io.call(lambda: self.fail('arbitrary cleanup authority'))
            with self.assertRaises(RuntimeError):
                with self.io.operation():
                    self.fail('new ownership after stopping')
            with patch.object(self.io._pool, 'submit', side_effect=RuntimeError('submit unknown')):
                with self.assertRaisesRegex(RuntimeError, 'submit unknown'):
                    await self.io.call(cleanup)
            with self.assertRaisesRegex(RuntimeError, 'stopping'):
                await self.io.call(lambda: self.fail('UNKNOWN bypass'))
        with self.assertRaisesRegex(RuntimeError, 'submission ownership unconfirmed'):
            await self.io.aclose()


class DatabaseCloseTests(unittest.TestCase):
    def setUp(self):
        self.tmp = TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.db = Database(Path(self.tmp.name) / 'close.db')
        self.real_close = os.close

    def test_two_threads_share_writer_join_and_single_fd_claim_despite_reuse(self):
        entered, release = threading.Event(), threading.Event()
        target = self.db._fd
        original = self.db._writer.close
        calls, errors, reused = [], [], threading.Event()
        def writer_close():
            entered.set()
            release.wait(3)
            original()
        def close(fd):
            if fd == target:
                self.assertFalse(reused.is_set(), 'second close would hit reused FD')
                calls.append(fd)
                self.real_close(fd)
                reused.set()  # Simulate another owner taking this numeric ID.
            else:
                self.real_close(fd)
        def invoke():
            try:
                self.db.close()
            except BaseException as error:
                errors.append(error)
        with patch.object(self.db._writer, 'close', side_effect=writer_close) as stop:
            with patch('agent_task_platform.persistence.database.os.close', side_effect=close):
                first = threading.Thread(target=invoke)
                first.start()
                self.assertTrue(entered.wait(2))
                second = threading.Thread(target=invoke)
                second.start()
                release.set()
                first.join(3); second.join(3)
                self.assertFalse(first.is_alive() or second.is_alive())
                self.db.close()
            stop.assert_called_once()
        self.assertEqual(errors, [])
        self.assertEqual(calls, [target])
        self.assertEqual(self.db.close_status, dict(state='CLOSED', writer='STOPPED',
            writer_stopped=True, writer_joined=True, fd='CLOSED'))

    def test_fd_close_error_is_permanent_unknown_and_never_retries_number(self):
        target = self.db._fd
        calls = []
        def uncertain(fd):
            calls.append(fd)
            self.real_close(fd)
            raise OSError('close result unknown')
        with patch('agent_task_platform.persistence.database.os.close', side_effect=uncertain):
            for _ in range(2):
                with self.assertRaisesRegex(OSError, 'unknown'):
                    self.db.close()
        self.assertEqual(calls, [target])
        self.assertFalse(self.db._closed)
        self.assertEqual(self.db.close_status['fd'], 'UNKNOWN')
        self.assertEqual(self.db.close_status['state'], 'UNKNOWN')

    def test_writer_failure_retains_fd_and_close_error(self):
        target = self.db._fd
        with patch.object(self.db._writer, 'close', side_effect=RuntimeError('writer failed')) as stop:
            for _ in range(2):
                with self.assertRaisesRegex(RuntimeError, 'writer failed'):
                    self.db.close()
            stop.assert_called_once()
        self.assertFalse(self.db._closed)
        self.assertEqual(self.db._fd, target)
        self.assertEqual(self.db.close_status['writer'], 'UNKNOWN')
        # Harness disposal after refusal; do not mutate the failed DB receipt.
        self.db._writer.close()
        self.real_close(target)

    def test_interrupted_waiter_does_not_cancel_close_owner(self):
        entered, release = threading.Event(), threading.Event()
        original = self.db._writer.close
        def blocked():
            entered.set()
            release.wait(3)
            original()
        with patch.object(self.db._writer, 'close', side_effect=blocked):
            owner = threading.Thread(target=self.db.close)
            owner.start()
            self.assertTrue(entered.wait(2))
            completion = self.db._close_future
            with patch.object(completion, 'result', side_effect=CancelledError):
                with self.assertRaises(CancelledError):
                    self.db.close()
            self.assertFalse(completion.cancelled())
            release.set()
            owner.join(3)
            self.assertFalse(owner.is_alive())
        self.db.close()
        self.assertTrue(self.db._closed)


class WriterStartupTests(unittest.TestCase):
    def writer(self):
        return Writer(lambda: Mock(), lambda conn, fn, deadline: fn(), start=False)

    def test_barrier_prepare_race_starts_once(self):
        writer = self.writer()
        barrier = threading.Barrier(3)
        errors = []
        original = threading.Thread.start
        starts = []
        def start(thread):
            if thread is writer._thread:
                starts.append(thread)
            original(thread)
        def prepare():
            barrier.wait()
            try:
                writer.prepare()
            except StorageUnavailable as error:
                errors.append(error)
        with patch.object(threading.Thread, 'start', new=start):
            hosts = [threading.Thread(target=prepare) for _ in range(2)]
            for host in hosts: host.start()
            barrier.wait()
            for host in hosts: host.join(3)
        self.assertEqual(len(starts), 1)
        self.assertEqual(len(errors), 1)
        self.assertEqual(writer.submit(lambda: 7).result(2), 7)
        writer.close()
        self.assertTrue(writer.stop_confirmed and writer.join_confirmed)
        self.assertEqual(writer.startup, 'STOPPED')

    def test_start_returned_without_entry_refuses_submit_and_stop(self):
        entered, release = threading.Event(), threading.Event()
        original = Writer._run
        def delayed(writer):
            entered.set()
            release.wait(3)
            original(writer)
        errors = []
        with patch.object(Writer, '_run', new=delayed):
            writer = self.writer()
        with self.assertRaises(StorageUnavailable): writer.submit(lambda: None)
        def prepare():
            try: writer.prepare()
            except StorageUnavailable as error: errors.append(error)
        host = threading.Thread(target=prepare)
        host.start()
        self.assertTrue(entered.wait(2))
        with self.assertRaises(StorageUnavailable): writer.submit(lambda: None)
        with self.assertRaisesRegex(StorageUnavailable, 'ownership unconfirmed'): writer.close()
        self.assertFalse(writer.join_confirmed)
        release.set()
        host.join(3); writer._thread.join(3)
        self.assertEqual(len(errors), 1)
        self.assertEqual(writer.startup, 'UNKNOWN')
        with self.assertRaises(StorageUnavailable): writer.submit(lambda: None)

    def test_close_before_prepare_never_starts(self):
        writer = self.writer()
        writer.close()
        with patch.object(writer._thread, 'start', side_effect=AssertionError('late start')):
            with self.assertRaises(StorageUnavailable): writer.prepare()
        self.assertEqual(writer.startup, 'STOPPED')
        with self.assertRaises(StorageUnavailable): writer.submit(lambda: None)


class SessionCloseTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.session = IsolationSession()
        self.session.prepare()
        self.client, self.channel = Mock(), Mock()
        self.session._client, self.session._channel = self.client, self.channel
        self.session._binding = RunBinding('p', 't', 'a' * 64, 123, 'b' * 64)
        self.session._open_attempted = True
        self.proof = dict(cgroup='/sys/fs/cgroup/atp-isolated/' + 'a' * 64, procs=[], populated=0)
        self.client.drain.return_value = self.proof
        self.gates = []

    async def asyncTearDown(self):
        for gate in self.gates: gate.set()
        # Physical fixture teardown, not a drain proof or successful aclose.
        self.assertFalse(self.session._accepting)
        await self.session.aclose_io()

    async def test_drain_failure_retries_same_client_without_open_replay(self):
        self.client.drain.side_effect = [IsolationError('CGROUP_DRAINING'), self.proof]
        with self.assertRaisesRegex(IsolationError, 'CGROUP_DRAINING'):
            await self.session.aclose()
        self.assertEqual(self.session.close_status['drain'], 'UNKNOWN')
        self.client.close.assert_not_called()
        self.channel.close.assert_not_called()
        await self.session.aclose()
        await self.session.aclose()
        self.client.open.assert_not_called()
        self.assertEqual(self.client.drain.call_count, 2)
        self.client.close.assert_called_once()
        self.channel.close.assert_called_once()
        self.assertEqual(self.session.close_status['state'], 'CLOSED')

    async def test_idle_io_can_exit_while_isolation_drain_remains_unknown(self):
        self.client.drain.side_effect = IsolationError('CGROUP_DRAINING')
        with self.assertRaises(IsolationError): await self.session.aclose()
        await self.session.aclose_io()
        self.assertEqual(self.session.close_status['io'], 'CLOSED')
        self.assertEqual(self.session.close_status['drain'], 'UNKNOWN')
        with self.assertRaises(IsolationError): await self.session.aclose()
        self.assertNotEqual(self.session.close_status['state'], 'CLOSED')
        self.assertEqual(self.client.drain.call_count, 1)
        self.client.open.assert_not_called()
        self.assertIn(self.session, IsolationSession._close_owners)

    async def test_io_close_cancelled_waiter_shares_one_exit_owner(self):
        self.client.drain.side_effect = IsolationError('CGROUP_DRAINING')
        with self.assertRaises(IsolationError): await self.session.aclose()
        entered, release = asyncio.Event(), asyncio.Event()
        aclose = self.session._io.aclose
        calls = []
        async def blocked():
            calls.append('io-close')
            entered.set()
            await release.wait()
            await aclose()
        with patch.object(self.session._io, 'aclose', side_effect=blocked):
            first = asyncio.create_task(self.session.aclose_io())
            await entered.wait()
            second = asyncio.create_task(self.session.aclose_io())
            first.cancel()
            with self.assertRaises(asyncio.CancelledError): await first
            self.assertFalse(self.session._io_close_task.cancelled())
            release.set()
            await second
        self.assertEqual(calls, ['io-close'])
        self.assertEqual(self.session.close_status['io'], 'CLOSED')
        self.assertEqual(self.session.close_status['drain'], 'UNKNOWN')
        self.assertNotEqual(self.session.close_status['state'], 'CLOSED')

    async def test_unknown_drain_cannot_close_channel_still_used_by_io(self):
        entered = asyncio.Event()
        release = threading.Event()
        self.gates.append(release)
        loop = asyncio.get_running_loop()
        def working():
            loop.call_soon_threadsafe(entered.set)
            release.wait(3)
        operation = asyncio.create_task(self.session._io.call(working))
        await asyncio.wait_for(entered.wait(), 2)
        with self.assertRaisesRegex(IsolationError, 'IO_OWNERSHIP_UNCONFIRMED'):
            await self.session.aclose()
        self.client.close.assert_not_called()
        self.channel.close.assert_not_called()
        self.assertEqual(self.session.close_status['drain'], 'UNKNOWN')
        release.set()
        await operation
        await self.session.aclose()
        self.assertEqual(self.session.close_status['state'], 'CLOSED')

    async def test_cancelled_waiter_preserves_work_and_handles_until_drain_finishes(self):
        entered = asyncio.Event()
        release = threading.Event()
        self.gates.append(release)
        loop = asyncio.get_running_loop()
        def drain():
            loop.call_soon_threadsafe(entered.set)
            release.wait(3)
            return self.proof
        self.client.drain.side_effect = drain
        first = asyncio.create_task(self.session.aclose())
        await asyncio.wait_for(entered.wait(), 2)
        owner = self.session._close_task
        first.cancel()
        with self.assertRaises(asyncio.CancelledError): await first
        self.assertFalse(owner.cancelled())
        self.channel.close.assert_not_called()
        self.client.close.assert_not_called()
        release.set()
        await self.session.aclose()
        self.assertIs(owner, self.session._close_task)
        self.client.drain.assert_called_once()
        self.assertEqual(self.session.close_status['state'], 'CLOSED')

    async def test_partial_client_close_does_not_repeat_channel_or_client(self):
        self.client.close.side_effect = OSError('client close uncertain')
        with self.assertRaises(OSError): await self.session.aclose()
        self.channel.close.assert_called_once()
        self.assertEqual(self.session.close_status['drain'], 'CONFIRMED')
        self.assertEqual(self.session.close_status['client'], 'UNKNOWN')
        with self.assertRaisesRegex(IsolationError, 'CLIENT_CLOSE_UNCONFIRMED'):
            await self.session.aclose()
        self.client.close.assert_called_once()
        self.channel.close.assert_called_once()
        self.client.drain.assert_called_once()

    async def test_io_shutdown_failure_retries_without_repeating_drain_or_handles(self):
        shutdown = self.session._io._pool.shutdown
        with patch.object(self.session._io._pool, 'shutdown', side_effect=RuntimeError('exit uncertain')):
            with self.assertRaisesRegex(RuntimeError, 'exit uncertain'):
                await self.session.aclose()
        self.assertEqual(self.session.close_status['drain'], 'CONFIRMED')
        self.assertEqual(self.session.close_status['client'], 'CLOSED')
        self.assertEqual(self.session.close_status['io'], 'UNKNOWN')
        with patch.object(self.session._io._pool, 'shutdown', wraps=shutdown):
            await self.session.aclose()
        self.client.drain.assert_called_once()
        self.client.close.assert_called_once()
        self.channel.close.assert_called_once()
        self.assertEqual(self.session.close_status['state'], 'CLOSED')
