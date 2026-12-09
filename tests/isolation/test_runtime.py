"""Runtime integration using an explicitly labelled lifecycle test double.

Does not establish real UID/cgroup isolation; verify_isolation_host.py does that.
"""
import asyncio
from collections import deque
from concurrent.futures import Future
from contextlib import ExitStack, nullcontext
import json
import gc
from pathlib import Path
import signal
import sys
import threading
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
import weakref
from unittest.mock import AsyncMock, Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'control'))
from final_report_support import ReportControl
from agent_task_platform.isolation.adapter import IsolatedFakeModel, IsolatedFakeModelAdapter
from agent_task_platform.isolation.client import BrokerClient
from agent_task_platform.isolation.protocol import MODE, IsolationError
from agent_task_platform.isolation.session import IsolationSession
from agent_task_platform.runtime.repository import RuntimeRepository
from agent_task_platform.runtime.engine import RuntimeEngine
from agent_task_platform.runtime.io import RepositoryIO
from agent_task_platform.models.gateway import ModelGateway
from agent_task_platform.persistence.database import Database
from agent_task_platform.persistence.writer import Writer
from agent_task_platform.domain.errors import InvalidInput, InvalidState
from agent_task_platform.domain.types import TaskInput
from agent_task_platform.tools import runner, supervisor
from agent_task_platform.tools.service import ToolService
from session_support import BrokerDouble

POLICY = dict(mode=MODE, deployment_digest='a' * 64)


def published_process_fixture(owned):
    """Publish the synthetic process used by focused wait/resource tests."""
    token = owned.record.submit()
    owned.record.begin(token)
    owned.record.created(token, owned.process)
    owned.record.publish(token, pidfd=owned.pidfd)
    owned.record.claim_loop(owned._loop_claim)
    owned.record.acknowledge(owned._loop_claim)


def database_lifecycle_double(engine):
    """Focused Runner fixtures share the production Database binding methods."""
    class LifecycleDatabase:
        bind_engine = Database.bind_engine
        release_engine = Database.release_engine
        def __init__(self):
            self._runtime_engine = engine
            self._engine_binding = engine._db_binding = object()
            self._state_lock = threading.Lock()
            self._command_leases = {}
            self._engine_generation = object()
            self._close_state = 'OPEN'
    return LifecycleDatabase()


async def dispose_simulated_creator(port):
    """Test-only disposal AFTER assertions, with Popen replaced throughout.

    No kernel child exists in these fixtures. Unknown/fault-injected ownership
    must stay refused by production APIs; only the harness can discard these
    synthetic records to let the real non-daemon test thread finish.
    """
    creator = port.creator
    creator.stop_accepting()
    with creator.condition:
        creator.registry.clear()
        creator.queue.clear()
        creator.publishing.clear()
        creator.current = None
        creator.exit_requested = True
        creator.condition.notify_all()
    await creator.stop_thread(runner.time.monotonic() + 3)


def prepare_simulated_creator(test, creator):
    """Harness-only host initialization thread, never a production bootstrap.

    Test methods already run a loop, so emulate the external pre-loop caller.
    Its own Thread.start is test infrastructure and has external timeout cover.
    """
    errors = []
    def initialize():
        try:
            creator.prepare(timeout=2)
        except BaseException as exc:
            errors.append(exc)
    thread = threading.Thread(target=initialize, name='test-host-initializer')
    # Start mocks apply to the creator only, not to this harness thread.
    _TEST_THREAD_START(thread)
    thread.join(3)
    test.assertFalse(thread.is_alive(), 'test host initializer blocked')
    if errors:
        raise errors[0]


_TEST_THREAD_START = threading.Thread.start


def host_initialize(test, operation):
    """Test-only external host boundary; production uses synchronous bootstrap.

    No process is started. This helper is not a bounded-start implementation;
    the test command's external timeout supervises its infrastructure threads.
    """
    values, errors = [], []
    def invoke():
        try:
            values.append(operation())
        except BaseException as error:
            errors.append(error)
    thread = threading.Thread(target=invoke, name='test-runtime-bootstrap')
    _TEST_THREAD_START(thread)
    thread.join(5)
    test.assertFalse(thread.is_alive(), 'host initialization did not finish')
    if errors:
        raise errors[0]
    return values[0]


def thread_interleaving(test, *operations):
    """Bounded real threads exercise only record transitions, never Popen."""
    barrier = threading.Barrier(len(operations) + 1, timeout=3)
    errors = []
    lock = threading.Lock()
    def invoke(operation):
        try:
            barrier.wait()
            operation()
        except BaseException as exc:
            with lock:
                errors.append(exc)
    threads = [threading.Thread(target=invoke, args=(operation,)) for operation in operations]
    for thread in threads:
        thread.start()
    barrier.wait()
    for thread in threads:
        thread.join(3)
        test.assertFalse(thread.is_alive(), 'record operation failed to finish')
    if errors:
        raise errors[0]


class CreationRecordConcurrencyTests(unittest.TestCase):
    def setUp(self):
        self.record = runner._CreationRecord()
        self.fd = runner._OwnedFD(91)
        self.record.register_fd('root', self.fd)
        self.close = self.enterContext(patch.object(runner.os, 'close'))
        self.enterContext(patch.object(runner.subprocess, 'Popen',
            side_effect=AssertionError('record tests must not create a child')))
        self.enterContext(patch.object(runner.os, 'kill',
            side_effect=AssertionError('record tests must not signal')))
        self.enterContext(patch.object(runner.os, 'killpg',
            side_effect=AssertionError('record tests must not signal')))

    def creating(self, future=None):
        token = self.record.submit(future)
        self.assertTrue(self.record.begin(token))
        result = object()
        self.record.created(token, result)
        return token, result

    def refuses(self, operation):
        with self.assertRaisesRegex(runner.ToolError, 'CLEANUP_UNCONFIRMED'):
            operation()

    def test_abandon_and_publish_concurrently_preserve_result_and_lease_evidence(self):
        token, result = self.creating()
        thread_interleaving(self, self.record.abandon, lambda: self.record.publish(token))
        state = self.record.snapshot()
        self.assertTrue(state['abandoned'])
        self.assertIs(state['result'], result)
        self.assertEqual(state['stage'], runner._CreationStage.PUBLISHED)
        self.assertEqual(state['ownership'], runner._Ownership.HANDOFF_PENDING)
        self.assertEqual(state['lease_releases'], 1)
        self.assertFalse(state['acknowledged'])
        self.close.assert_not_called()

    def test_concurrent_submission_assigns_only_one_identity_and_future(self):
        accepted = []
        rejected = []
        def submit():
            try:
                accepted.append(self.record.submit())
            except runner.ToolError:
                rejected.append(True)
        thread_interleaving(self, submit, submit)
        self.assertEqual(len(accepted), 1)
        self.assertEqual(len(rejected), 1)
        state = self.record.snapshot()
        self.assertEqual(state['submission_id'], accepted[0])
        self.assertIsInstance(state['future'], Future)
        self.assertTrue(state['lease_active'])
        self.refuses(self.fd.close)

    def test_cancel_and_close_cannot_release_an_active_creation_lease(self):
        token, _ = self.creating()
        thread_interleaving(self, self.record.abandon, lambda: self.refuses(self.fd.close),
                            lambda: self.refuses(lambda: self.record.start_cleanup(object())))
        state = self.record.snapshot()
        self.assertTrue(state['lease_active'])
        self.assertFalse(state['finished'])
        self.assertFalse(state['future'].done())
        self.assertEqual(self.fd.state, 'open')
        self.close.assert_not_called()
        self.record.publish(token)
        self.fd.close()
        self.assertEqual(self.fd.state, 'closed')
        self.close.assert_called_once_with(91)

    def test_concurrent_publication_releases_lease_exactly_once(self):
        token, _ = self.creating()
        events = []
        def publish():
            try:
                self.record.publish(token)
                events.append('published')
            except runner.ToolError:
                events.append('refused')
        thread_interleaving(self, publish, publish)
        self.assertCountEqual(events, ['published', 'refused'])
        self.assertEqual(self.record.snapshot()['lease_releases'], 1)
        self.fd.close()
        self.fd.close()
        self.close.assert_called_once_with(91)

    def test_future_and_sent_notification_cannot_replace_handoff_ack(self):
        token, result = self.creating()
        self.record.publish(token)
        claimant = object()
        thread_interleaving(self, lambda: self.record.notify('sent'),
                            lambda: self.record.claim_loop(claimant))
        state = self.record.snapshot()
        self.assertTrue(state['future'].done())
        self.assertIs(state['result'], result)
        self.assertEqual(state['notification'], 'sent')
        self.assertFalse(state['acknowledged'])
        self.refuses(lambda: self.record.start_cleanup(object()))
        self.refuses(self.record.unregister)
        self.record.notify('received')
        self.refuses(self.record.unregister)
        self.record.acknowledge(claimant)
        self.fd.close()
        cleaner = object()
        self.record.start_cleanup(cleaner)
        self.record.end_cleanup(cleaner, complete=True)
        self.record.unregister()
        self.assertTrue(self.record.snapshot()['unregistered'])

    def test_notification_failure_or_closed_loop_preserves_recoverable_result(self):
        for status in ('failed', 'loop-closed'):
            with self.subTest(notification=status):
                record = runner._CreationRecord()
                token = record.submit()
                record.begin(token)
                result = object()
                record.created(token, result)
                record.publish(token)
                error = RuntimeError(status)
                thread_interleaving(self, lambda: record.notify(status, error), record.abandon)
                state = record.snapshot()
                self.assertIs(state['result'], result)
                self.assertIs(state['notification_error'], error)
                self.assertEqual(state['ownership'], runner._Ownership.RETAINED)
                self.refuses(record.unregister)
                claimant = object()
                record.claim_loop(claimant)
                record.acknowledge(claimant)
                self.assertTrue(record.snapshot()['acknowledged'])

    def test_concurrent_claims_never_create_a_second_owner(self):
        token, _ = self.creating()
        self.record.publish(token)
        accepted, rejected = [], []
        self.refuses(lambda: self.record.claim_loop(None))
        def claim(claimant):
            try:
                self.assertTrue(self.record.claim_loop(claimant))
                accepted.append(claimant)
            except runner.ToolError:
                rejected.append(claimant)
        first, second = object(), object()
        thread_interleaving(self, lambda: claim(first), lambda: claim(second))
        self.assertEqual(len(accepted), 1)
        self.assertEqual(len(rejected), 1)
        self.assertFalse(self.record.claim_loop(accepted[0]))
        self.refuses(lambda: self.record.acknowledge(rejected[0]))
        self.record.acknowledge(accepted[0])
        self.assertTrue(self.record.snapshot()['acknowledged'])

    def test_raw_future_strong_reference_survives_cancelled_asyncio_wrapper(self):
        raw = Future()
        reference = weakref.ref(raw)
        token, result = self.creating(raw)
        loop = asyncio.new_event_loop()
        try:
            wrapper = asyncio.wrap_future(raw, loop=loop)
            wrapper.cancel()
            loop.run_until_complete(asyncio.sleep(0))
            self.assertTrue(raw.cancelled())  # Deliberately hostile external cancellation chain.
            del wrapper, raw
            self.assertIs(reference(), self.record.snapshot()['future'])
            self.assertTrue(self.record.snapshot()['lease_active'])
            thread_interleaving(self, lambda: self.record.publish(token), self.record.abandon)
            self.assertIs(self.record.snapshot()['result'], result)
            self.assertTrue(self.record.snapshot()['published'])
            self.assertFalse(self.record.snapshot()['acknowledged'])
        finally:
            loop.close()

    def test_future_callback_observes_publication_outside_record_lock(self):
        raw = Future()
        token, result = self.creating(raw)
        observed = []
        raw.add_done_callback(lambda future: observed.append(self.record.snapshot()))
        thread_interleaving(self, lambda: self.record.publish(token), self.record.abandon)
        self.assertEqual(len(observed), 1)
        self.assertTrue(observed[0]['published'])
        self.assertFalse(observed[0]['lease_active'])
        self.assertIs(observed[0]['result'], result)

    def test_queued_abandon_is_confirmed_by_creator_before_no_child(self):
        token = self.record.submit()
        abandoned = threading.Event()
        outcomes = []
        def abandon():
            self.record.abandon()
            self.refuses(self.fd.close)
            abandoned.set()
        def begin():
            self.assertTrue(abandoned.wait(3))
            outcomes.append(self.record.begin(token))
        thread_interleaving(self, abandon, begin)
        state = self.record.snapshot()
        self.assertEqual(outcomes, [False])
        self.assertEqual(state['stage'], runner._CreationStage.NO_CHILD)
        self.assertEqual(state['lease_releases'], 1)
        self.assertFalse(state['returned'])
        self.assertTrue(state['finished'])
        self.close.assert_not_called()

    def test_unknown_publication_keeps_exception_and_refuses_handoff(self):
        token = self.record.submit()
        self.record.begin(token)
        error = OSError('constructor ownership unknown')
        thread_interleaving(self, lambda: self.record.publish(token, exception=error),
                            self.record.abandon)
        state = self.record.snapshot()
        self.assertEqual(state['stage'], runner._CreationStage.UNKNOWN)
        self.assertEqual(state['ownership'], runner._Ownership.RETAINED)
        self.assertIs(state['exception'], error)
        self.assertFalse(state['lease_active'])
        self.refuses(lambda: self.record.claim_loop(object()))
        self.refuses(self.record.unregister)

    def test_cleanup_claims_and_unregister_remain_exclusive(self):
        token, _ = self.creating()
        self.record.publish(token)
        claimant = object()
        self.record.claim_loop(claimant)
        self.record.acknowledge(claimant)
        accepted, rejected = [], []
        def cleanup(cleaner):
            try:
                self.record.start_cleanup(cleaner)
                accepted.append(cleaner)
            except runner.ToolError:
                rejected.append(cleaner)
        thread_interleaving(self, lambda: cleanup(object()), lambda: cleanup(object()))
        self.assertEqual((len(accepted), len(rejected)), (1, 1))
        self.refuses(lambda: self.record.end_cleanup(accepted[0], complete=True))
        self.fd.close()
        self.record.end_cleanup(accepted[0], complete=True)
        self.refuses(lambda: self.record.start_cleanup(object()))
        self.record.unregister()
        self.assertEqual(self.record.snapshot()['cleanup'], 'complete')


class CreatorThreadTests(unittest.IsolatedAsyncioTestCase):
    """Real creator threads; every Popen, pidfd and signal is synthetic."""
    async def asyncSetUp(self):
        self.enterContext(patch.object(runner.Path, 'mkdir'))
        self.port = runner.ToolRunner(Mock(), '/unused-fixture')
        self.creator = self.port.creator
        self.creator._bind_loop()
        self.processes = []
        self.events = []
        self.gates = []
        self.spawn = self.enterContext(patch.object(runner.subprocess, 'Popen', side_effect=self.process))
        self.pidfd = self.enterContext(patch.object(runner.os, 'pidfd_open', return_value=95))
        self.enterContext(patch.object(runner.os, 'close', side_effect=lambda fd: self.events.append(('close', fd))))
        for name in ('kill', 'killpg'):
            self.enterContext(patch.object(runner.os, name, side_effect=AssertionError('system signal')))
        self.enterContext(patch.object(runner.signal, 'getsignal', return_value=signal.SIG_DFL))
        async def verified(key, **kwargs):
            self.events.append('verified')
        self.enterContext(patch.object(self.port, 'verify_lifecycle', side_effect=verified))
        self.addAsyncCleanup(self.dispose)

    async def dispose(self):
        for gate in self.gates:
            gate.set()
        # Let a gated synthetic Popen/tail finish before test-only disposal.
        deadline = runner.time.monotonic() + 3
        while self.creator.current is not None and runner.time.monotonic() < deadline:
            await asyncio.sleep(.001)
            if self.creator.state == runner._CoordinatorState.FAILED:
                break
        await dispose_simulated_creator(self.port)

    def process(self, *args, **kwargs):
        proc = Mock(pid=12345 + len(self.processes), returncode=None,
                    stdin=None, stdout=None, stderr=None)
        proc.kill.side_effect = proc.terminate.side_effect = AssertionError('numeric PID signal')
        self.processes.append(proc)
        return proc

    def owner(self):
        owned = runner._SupervisorProcess()
        owned.own_fd('root', 91)
        owned.own_fd('lifeline-write', 94)
        owned.cleanup_allowed = True
        return owned

    def submit(self, owned):
        if self.creator.thread is None:
            prepare_simulated_creator(self, self.creator)
        return self.creator.submit(owned.record, ('synthetic-supervisor',), (91,), {'LANG': 'C.UTF-8'})

    def gate_popen(self):
        entered, release = threading.Event(), threading.Event()
        self.gates.append(release)
        def create(*args, **kwargs):
            entered.set()
            if not release.wait(3):
                raise AssertionError('synthetic Popen gate not released')
            return self.process(*args, **kwargs)
        self.spawn.side_effect = create
        return entered, release

    async def published(self, owned, *, tail=True):
        await self.creator.wait_record(owned.record, runner.time.monotonic() + 3, publication=tail)

    def reaper(self):
        loop = asyncio.get_running_loop()
        self.enterContext(patch.object(loop, 'add_reader', side_effect=lambda fd, cb: cb()))
        self.enterContext(patch.object(loop, 'remove_reader'))
        return self.enterContext(patch.object(runner.os, 'waitid', side_effect=lambda kind, fd, flags:
            SimpleNamespace(si_pid=12345, si_code=runner.os.CLD_EXITED, si_status=0)))

    async def test_lazy_single_non_daemon_thread_and_immediate_process_registration(self):
        self.assertIsNone(self.creator.thread)
        owned = self.owner()
        def pidfd(pid, flags):
            state = owned.record.snapshot()
            self.assertIs(state['result'], self.processes[0])
            self.assertEqual(state['stage'], runner._CreationStage.CREATING)
            self.assertFalse(state['published'])
            self.assertTrue(state['lease_active'])
            self.assertIsNot(threading.current_thread(), threading.main_thread())
            return 95
        self.pidfd.side_effect = pidfd
        self.submit(owned)
        await self.published(owned)
        thread = self.creator.thread
        self.assertFalse(thread.daemon)
        self.assertTrue(thread.is_alive())
        self.assertIsNone(owned.process)  # Creator did not touch loop-owned fields.
        self.assertEqual(owned.pipes, {})
        self.assertFalse(owned.record.snapshot()['acknowledged'])
        self.assertTrue(owned.record.snapshot()['publication_finished'])
        owned.adopt_creation()
        self.port.active['attempt'] = owned
        self.reaper()
        await self.port.recover('attempt')
        self.assertIs(self.creator.thread, thread)
        self.assertTrue(thread.is_alive())  # Idle is not permission to exit.
        await self.port.aclose()
        self.assertFalse(thread.is_alive())
        self.assertEqual(self.creator.state, runner._CoordinatorState.STOPPED)

    async def test_capacity_competition_is_bounded_and_registry_precedes_dequeue(self):
        entered, release = self.gate_popen()
        first = self.owner()
        self.submit(first)
        self.assertTrue(entered.wait(2))
        candidates = [self.owner(), self.owner()]
        accepted, refused = [], []
        def submit(owned):
            try:
                token = self.submit(owned)
                accepted.append((owned, token))
            except runner.ToolError:
                refused.append(owned)
        thread_interleaving(self, lambda: submit(candidates[0]), lambda: submit(candidates[1]))
        with self.creator.condition:
            self.assertEqual(len(self.creator.registry), 2)
            self.assertEqual(len(self.creator.queue), 1)
            for job in self.creator.queue:
                self.assertIs(self.creator.registry[job.token], job)
                self.assertIs(job.future, job.record.snapshot()['future'])
        self.assertEqual((len(accepted), len(refused)), (1, 1))
        self.assertEqual(refused[0].record.snapshot()['stage'], runner._CreationStage.NOT_STARTED)
        self.assertFalse(refused[0].record.snapshot()['lease_active'])
        self.creator.abandon(accepted[0][0].record)
        await self.published(accepted[0][0])
        self.assertEqual(accepted[0][0].record.snapshot()['stage'], runner._CreationStage.NO_CHILD)
        release.set()
        await self.published(first)
        self.spawn.assert_called_once()

    async def test_enqueue_exception_keeps_leases_and_stops_accepting(self):
        class BrokenQueue(deque):
            def append(self, job):
                raise RuntimeError('enqueue outcome uncertain')
        self.creator.queue = BrokenQueue()
        owned = self.owner()
        with self.assertRaisesRegex(runner.ToolError, 'CLEANUP_UNCONFIRMED'):
            self.submit(owned)
        state = owned.record.snapshot()
        self.assertEqual(self.creator.state, runner._CoordinatorState.FAILED)
        self.assertIs(self.creator.registry[state['submission_id']].record, owned.record)
        self.assertTrue(state['lease_active'])
        self.assertEqual(state['stage'], runner._CreationStage.QUEUED)
        with self.assertRaisesRegex(runner.ToolError, 'CLEANUP_UNCONFIRMED'):
            owned.close_fds()
        self.spawn.assert_not_called()
        self.assertEqual(self.events, [])

    async def test_thread_start_failure_has_no_submitted_job(self):
        owned = self.owner()
        # Simulate the platform wrapper's positive proof of native refusal.
        with patch.object(runner.threading.Thread, 'start',
                side_effect=runner._ThreadStartRefused('native launch refused')):
            with self.assertRaisesRegex(runner.ToolError, 'CLEANUP_UNCONFIRMED'):
                self.submit(owned)
        self.assertEqual(owned.record.snapshot()['stage'], runner._CreationStage.NOT_STARTED)
        self.assertFalse(owned.record.snapshot()['lease_active'])
        self.assertEqual(self.creator.registry, {})
        self.assertFalse(self.creator.accepting())
        self.spawn.assert_not_called()
        self.assertEqual(self.creator.startup, runner._ThreadStartup.NOT_STARTED)
        await self.port.aclose()
        self.assertEqual(self.creator.state, runner._CoordinatorState.STOPPED)
        self.assertIsNotNone(self.creator.thread)

    async def test_queued_cancel_and_thread_take_compete_under_same_lock(self):
        entered, release = self.gate_popen()
        first, second = self.owner(), self.owner()
        self.submit(first)
        self.assertTrue(entered.wait(2))
        self.submit(second)
        thread_interleaving(self, lambda: self.creator.abandon(second.record), release.set)
        await self.published(first)
        await self.published(second)
        state = second.record.snapshot()
        self.assertTrue(state['abandoned'])
        self.assertIn(state['stage'], (runner._CreationStage.NO_CHILD, runner._CreationStage.PUBLISHED))
        self.assertEqual(state['lease_releases'], 1)
        self.assertEqual(self.spawn.call_count, 1 if state['stage'] == runner._CreationStage.NO_CHILD else 2)

    async def test_constructor_unknown_stops_gate_before_next_queued_job(self):
        entered, release = threading.Event(), threading.Event()
        self.gates.append(release)
        def failed(*args, **kwargs):
            entered.set()
            if not release.wait(3):
                raise AssertionError('failure gate timed out')
            raise OSError('synthetic constructor failed')
        self.spawn.side_effect = failed
        first, second = self.owner(), self.owner()
        self.submit(first)
        self.assertTrue(entered.wait(2))
        self.submit(second)
        release.set()
        await self.published(first)
        await self.published(second)
        self.assertEqual(first.record.snapshot()['stage'], runner._CreationStage.UNKNOWN)
        self.assertEqual(second.record.snapshot()['stage'], runner._CreationStage.NO_CHILD)
        self.assertFalse(self.creator.accepting())
        self.assertTrue(self.creator.thread.is_alive())
        self.spawn.assert_called_once()
        self.assertEqual(len(self.creator.registry), 2)

    async def test_pidfd_failure_keeps_registered_process_and_no_signal_fallback(self):
        owned = self.owner()
        self.pidfd.side_effect = PermissionError('pidfd refused')
        self.submit(owned)
        await self.published(owned)
        owned.adopt_creation()
        self.assertIs(owned.process, self.processes[0])
        self.assertEqual(owned.creation, runner._Creation.OWNED)
        self.port.active['attempt'] = owned
        with self.assertRaisesRegex(runner.ToolError, 'CLEANUP_UNCONFIRMED'):
            await self.port.recover('attempt')
        self.assertIs(self.port.active['attempt'], owned)
        self.assertEqual(len(self.creator.registry), 1)
        self.assertFalse(owned.record.snapshot()['unregistered'])

    async def test_future_callback_adopts_before_tail_and_unregister_waits(self):
        entered, release_popen = self.gate_popen()
        release_tail = threading.Event()
        self.gates.append(release_tail)
        owned = self.owner()
        self.port.active['attempt'] = owned
        self.submit(owned)
        self.assertTrue(entered.wait(2))
        adopted, cleaned = asyncio.Event(), asyncio.Event()
        loop = asyncio.get_running_loop()
        def adopt():
            owned.adopt_creation()
            adopted.set()
        def callback(future):
            loop.call_soon_threadsafe(adopt)
            if not release_tail.wait(3):
                raise AssertionError('tail gate timed out')
        owned.record.snapshot()['future'].add_done_callback(callback)
        async def verified(*args, **kwargs):
            self.events.append('verified')
            cleaned.set()
        self.port.verify_lifecycle.side_effect = verified
        self.reaper()
        release_popen.set()
        await asyncio.wait_for(adopted.wait(), 2)
        operation = asyncio.create_task(self.port.recover('attempt'))
        await asyncio.wait_for(cleaned.wait(), 2)
        state = owned.record.snapshot()
        self.assertTrue(state['acknowledged'])
        self.assertFalse(state['publication_finished'])
        self.assertFalse(state['unregistered'])
        self.assertIn(state['submission_id'], self.creator.registry)
        self.assertIn('attempt', self.port.active)
        release_tail.set()
        await operation
        self.assertEqual(self.creator.registry, {})
        self.assertEqual(self.port.active, {})
        self.assertTrue(owned.record.snapshot()['unregistered'])

    async def test_publication_tail_exception_keeps_record_and_creator_alive(self):
        owned = self.owner()
        error = RuntimeError('tail failed')
        with patch.object(owned.record, '_complete_future', side_effect=error):
            self.submit(owned)
            with self.assertRaisesRegex(runner.ToolError, 'CLEANUP_UNCONFIRMED'):
                await self.published(owned)
        state = owned.record.snapshot()
        self.assertIs(state['publication_error'], error)
        self.assertIs(state['result'], self.processes[0])
        self.assertFalse(state['publication_finished'])
        self.assertFalse(self.creator.accepting())
        self.assertTrue(self.creator.thread.is_alive())
        with self.assertRaisesRegex(runner.ToolError, 'CLEANUP_UNCONFIRMED'):
            self.submit(self.owner())

    async def test_notification_failure_retains_result_for_explicit_recovery(self):
        owned = self.owner()
        with patch.object(self.creator.loop, 'call_soon_threadsafe', side_effect=RuntimeError('notice lost')):
            self.submit(owned)
            # Only test thread waits here: creator needs no loop callback.
            self.assertIs(owned.record.snapshot()['future'].result(timeout=2), self.processes[0])
            deadline = runner.time.monotonic() + 2
            while not owned.record.snapshot()['publication_finished']:
                self.assertLess(runner.time.monotonic(), deadline)
                await asyncio.sleep(.001)
        self.assertEqual(owned.record.snapshot()['ownership'], runner._Ownership.RETAINED)
        self.port.active['attempt'] = owned
        self.reaper()
        await self.port.recover('attempt')
        self.assertEqual(self.creator.registry, {})
        self.assertEqual(self.port.active, {})

    async def test_discarded_and_duplicate_notices_do_not_replace_acknowledgement(self):
        owned = self.owner()
        discarded = []
        with patch.object(self.creator.loop, 'call_soon_threadsafe', side_effect=lambda fn: discarded.append(fn)):
            self.submit(owned)
            owned.record.snapshot()['future'].result(timeout=2)
            deadline = runner.time.monotonic() + 2
            while not owned.record.snapshot()['publication_finished']:
                self.assertLess(runner.time.monotonic(), deadline)
                await asyncio.sleep(.001)
        self.assertFalse(owned.record.snapshot()['acknowledged'])
        self.assertFalse(owned.record.snapshot()['unregistered'])
        self.assertEqual(len(self.creator.registry), 1)
        self.port.active['attempt'] = owned
        self.reaper()
        await self.port.recover('attempt')
        for notice in discarded:
            notice()
            notice()  # Stale immutable coordinator wake, no record access.
        self.assertEqual(self.creator.registry, {})

    async def test_blocked_creation_close_timeout_keeps_all_leases_and_owner(self):
        entered, release = self.gate_popen()
        owned = self.owner()
        self.port.active['attempt'] = owned
        self.submit(owned)
        self.assertTrue(entered.wait(2))
        with self.assertRaisesRegex(runner.ToolError, 'CLEANUP_UNCONFIRMED'):
            await self.port.aclose(timeout=.03)
        self.assertFalse(self.creator.accepting())
        self.assertTrue(owned.record.snapshot()['lease_active'])
        self.assertFalse(owned.record.snapshot()['future'].cancelled())
        self.assertEqual(self.events, [])
        self.assertTrue(self.creator.thread.is_alive())
        self.reaper()
        release.set()
        await self.published(owned)
        # The original cleanup remains retained even after close's timeout.
        if self.port._close_task is not None:
            await self.port._close_task
        await self.port.aclose()
        self.assertFalse(self.creator.thread.is_alive())

    async def test_repeated_cancellation_and_late_creation_share_one_cleanup(self):
        entered, release = self.gate_popen()
        owned = self.owner()
        self.port.active['attempt'] = owned
        self.submit(owned)
        self.assertTrue(entered.wait(2))
        self.reaper()
        first = asyncio.create_task(self.port.recover('attempt'))
        second = asyncio.create_task(self.port.recover('attempt'))
        await asyncio.sleep(0)
        cleanup = owned.cleanup_task
        first.cancel()
        first.cancel()
        self.assertFalse(owned.record.snapshot()['future'].cancelled())
        release.set()
        with self.assertRaises(asyncio.CancelledError):
            await first
        await second
        self.assertIs(owned.cleanup_task, cleanup)
        self.assertEqual(self.events.count('verified'), 1)
        self.assertEqual(self.events.count(('close', 95)), 1)
        self.assertEqual(self.creator.registry, {})
        self.assertEqual(self.port.active, {})

    async def test_stop_thread_refuses_registered_owner_and_idle_thread_stays_alive(self):
        owned = self.owner()
        self.submit(owned)
        await self.published(owned)
        self.port.stop_accepting()
        with self.assertRaisesRegex(runner.ToolError, 'CLEANUP_UNCONFIRMED'):
            await self.creator.stop_thread(runner.time.monotonic()+.1)
        self.assertTrue(self.creator.thread.is_alive())
        self.port.active['attempt'] = owned
        self.reaper()
        await self.port.recover('attempt')
        await asyncio.gather(self.port.aclose(), self.port.aclose())
        self.assertFalse(self.creator.thread.is_alive())

    def engine(self):
        engine = object.__new__(RuntimeEngine)
        engine._require_prepared = Mock()  # Focused shutdown fixture has no startup resources.
        engine.state = 'ready'
        engine._stop = asyncio.Event()
        engine._runs, engine._pending_report_controls = {}, {}
        engine.tools = SimpleNamespace(runner=self.port)
        engine.repo = SimpleNamespace(db=database_lifecycle_double(engine))
        engine.gateway = SimpleNamespace(adapter=SimpleNamespace(aclose=AsyncMock(
            side_effect=lambda: self.events.append('adapter-closed'))))
        engine.session = SimpleNamespace(aclose=AsyncMock(
            side_effect=lambda: self.events.append('session-closed')))
        engine._io_issuer = object()  # Focused facade double has no IO authority.
        engine.io = SimpleNamespace(scope=lambda *a, **kw: nullcontext(), stop_accepting=Mock(),
            aclose=AsyncMock(side_effect=lambda: self.events.append('io-closed')))
        return engine

    async def test_engine_stops_admission_before_drain_and_thread_before_other_resources(self):
        owned = self.owner()
        self.submit(owned)
        await self.published(owned)
        self.port.active['attempt'] = owned
        self.reaper()
        engine = self.engine()
        async def run_finished():
            await engine._stop.wait()
            # STOPPING is now published before the shared task is scheduled;
            # wait for its explicit Runner stop-admission barrier as well.
            while self.creator.accepting():
                await asyncio.sleep(0)
            self.assertFalse(self.creator.accepting())
            self.events.append('run-drained')
        engine._runs['test'] = asyncio.create_task(run_finished())
        async def close_adapter():
            self.assertFalse(self.creator.thread.is_alive())
            self.assertEqual(self.creator.registry, {})
            self.assertEqual(self.port.active, {})
            self.events.append('adapter-closed')
        engine.gateway.adapter.aclose.side_effect = close_adapter
        await engine.shutdown()
        self.assertEqual(engine.state, 'closed')
        self.assertIsNone(engine.repo.db._runtime_engine)
        self.assertLess(self.events.index('run-drained'), self.events.index('verified'))
        self.assertLess(self.events.index(('close', 95)), self.events.index('adapter-closed'))

    async def test_engine_cannot_close_when_thread_exit_unconfirmed(self):
        engine = self.engine()
        with patch.object(self.creator, 'stop_thread', new=AsyncMock(
                side_effect=runner.ToolError(runner.ToolCode.CLEANUP_UNCONFIRMED))):
            with self.assertRaisesRegex(runner.ToolError, 'CLEANUP_UNCONFIRMED'):
                await engine.shutdown()
        self.assertEqual(engine.state, 'unhealthy')
        self.assertIs(engine.repo.db._runtime_engine, engine)
        self.assertEqual(self.events, [])
        engine.gateway.adapter.aclose.assert_not_awaited()
        engine.session.aclose.assert_not_awaited()

    async def test_actual_run_cancelled_during_creation_never_connects_or_sends_g(self):
        entered, release = self.gate_popen()
        prepare_simulated_creator(self, self.creator)
        self.port.clock.now.return_value = SimpleNamespace(monotonic_us=0, utc_us=0)
        self.enterContext(patch.object(runner, 'open_root', return_value=91))
        self.enterContext(patch.object(self.port, '_lock_fd', return_value=92))
        self.enterContext(patch.object(runner.fcntl, 'flock'))
        self.enterContext(patch.object(runner.os, 'pipe2', return_value=(93, 94)))
        connect = self.enterContext(patch.object(runner._SupervisorProcess, 'connect',
            new=AsyncMock(side_effect=AssertionError('abandoned child must not connect/send G'))))
        self.reaper()
        operation = asyncio.create_task(self.port.run(
            dict(attempt_id='attempt', task_id='task', deadline_at=5_000_000,
                 origin_epoch='epoch', end_monotonic=5_000_000), dict(epoch='epoch'),
            '/unused-fixture', cancel=asyncio.Event(), on_ready=AsyncMock(), boundary=AsyncMock()))
        await asyncio.sleep(0)
        self.assertTrue(entered.wait(2))
        owned = self.port.active['attempt']
        operation.cancel()
        release.set()  # Creation completion and caller cancellation in the same turn.
        with self.assertRaises(asyncio.CancelledError):
            await operation
        connect.assert_not_awaited()
        self.assertTrue(owned.record.snapshot()['abandoned'])
        self.assertTrue(owned.record.snapshot()['unregistered'])
        self.assertEqual(self.port.active, {})
        self.assertEqual(self.creator.registry, {})

    async def test_thread_top_level_failure_skips_next_job_without_popen(self):
        entered, release = self.gate_popen()
        first, second = self.owner(), self.owner()
        tail = self.creator._publish_tail
        def failed(job):
            if job.record is first.record:
                raise RuntimeError('creator top-level failure')
            return tail(job)
        with patch.object(self.creator, '_publish_tail', side_effect=failed):
            self.submit(first)
            self.assertTrue(entered.wait(2))
            self.submit(second)
            release.set()
            with self.assertRaisesRegex(runner.ToolError, 'CLEANUP_UNCONFIRMED'):
                await self.published(first)
            await self.published(second)
        self.spawn.assert_called_once()
        self.assertEqual(second.record.snapshot()['stage'], runner._CreationStage.NO_CHILD)
        self.assertFalse(self.creator.accepting())
        self.assertTrue(self.creator.thread.is_alive())
        self.assertIs(first.record.snapshot()['result'], self.processes[0])
        original_failure = self.creator.failure
        self.creator._failed(RuntimeError('secondary failure'))
        self.assertIs(self.creator.failure, original_failure)

    async def test_actual_run_tail_failure_never_connects_or_sends_g(self):
        prepare_simulated_creator(self, self.creator)
        self.port.clock.now.return_value = SimpleNamespace(monotonic_us=0, utc_us=0)
        self.enterContext(patch.object(runner, 'open_root', return_value=91))
        self.enterContext(patch.object(self.port, '_lock_fd', return_value=92))
        self.enterContext(patch.object(runner.fcntl, 'flock'))
        self.enterContext(patch.object(runner.os, 'pipe2', return_value=(93, 94)))
        connect = self.enterContext(patch.object(runner._SupervisorProcess, 'connect',
            new=AsyncMock(side_effect=AssertionError('failed publisher must not dispatch'))))
        self.reaper()
        with patch.object(self.creator, '_publish_tail', side_effect=RuntimeError('tail failure')):
            with self.assertRaisesRegex(runner.ToolError, 'CLEANUP_UNCONFIRMED'):
                await self.port.run(dict(attempt_id='attempt', task_id='task', deadline_at=5_000_000,
                    origin_epoch='epoch', end_monotonic=5_000_000), dict(epoch='epoch'),
                    '/unused-fixture', cancel=asyncio.Event(), on_ready=AsyncMock(), boundary=AsyncMock())
        connect.assert_not_awaited()
        owned = self.port.active['attempt']
        self.assertEqual(owned.creation, runner._Creation.REAPED)
        self.assertFalse(owned.record.snapshot()['publication_finished'])
        self.assertFalse(owned.record.snapshot()['unregistered'])
        self.assertEqual(len(self.creator.registry), 1)

    async def test_engine_blocked_creator_stays_unhealthy_then_recovers_without_new_spawn(self):
        entered, release = self.gate_popen()
        owned = self.owner()
        self.port.active['attempt'] = owned
        self.submit(owned)
        self.assertTrue(entered.wait(2))
        engine = self.engine()
        original_close = self.port.aclose
        async def bounded_close():
            await original_close(timeout=.03)
        with patch.object(self.port, 'aclose', side_effect=bounded_close):
            with self.assertRaisesRegex(runner.ToolError, 'CLEANUP_UNCONFIRMED'):
                await engine.shutdown()
        self.assertEqual(engine.state, 'unhealthy')
        self.assertIs(engine.repo.db._runtime_engine, engine)
        self.assertEqual(self.events, [])
        self.assertTrue(owned.record.snapshot()['lease_active'])
        self.assertTrue(self.creator.thread.is_alive())
        self.reaper()
        release.set()
        await self.published(owned)
        await engine.shutdown()
        self.assertEqual(engine.state, 'closed')
        self.assertFalse(self.creator.thread.is_alive())
        self.spawn.assert_called_once()

    async def repair_dispatch_pair(self):
        first = self.owner()
        self.submit(first)
        await self.published(first)
        first.adopt_creation()
        writes = []
        first.stdin = Mock()
        def written(data):
            # snapshot takes the record lock: IO must run outside that lock.
            writes.append((data, first.record.snapshot()['dispatch']))
        first.stdin.write.side_effect = written
        entered, release, failed = threading.Event(), threading.Event(), threading.Event()
        self.gates.append(release)
        original_failed = self.creator._failed
        def report(error):
            original_failed(error)
            failed.set()
        self.enterContext(patch.object(self.creator, '_failed', side_effect=report))
        def refused(*args, **kwargs):
            entered.set()
            if not release.wait(3):
                raise AssertionError('second creation not released')
            raise OSError('second Popen failed')
        self.spawn.side_effect = refused
        second = self.owner()
        self.submit(second)
        self.assertTrue(entered.wait(2))
        return first, second, writes, release, failed

    async def test_r1_abandon_wins_before_authorization_and_no_g_is_written(self):
        first, second, writes, release, failed = await self.repair_dispatch_pair()
        authorize = first.record.authorize_dispatch
        at_authorization = threading.Event()
        def paused():
            at_authorization.set()
            release.set()
            self.assertTrue(failed.wait(2))  # Creator completed abandon before A proceeds.
            return authorize()
        with patch.object(first.record, 'authorize_dispatch', side_effect=paused):
            self.assertFalse(first.send_start(asyncio.Event()))
        self.assertTrue(at_authorization.is_set())
        self.assertEqual(writes, [])
        self.assertEqual(first.record.snapshot()['dispatch'], runner._Dispatch.ABANDONED)
        self.assertTrue(first.record.snapshot()['abandoned'])
        await self.published(second)
        self.assertEqual(second.record.snapshot()['stage'], runner._CreationStage.UNKNOWN)

    async def test_r1_authorization_wins_and_later_failure_preserves_committed_g(self):
        first, second, writes, release, failed = await self.repair_dispatch_pair()
        authorize = first.record.authorize_dispatch
        committed = threading.Event()
        def paused():
            granted = authorize()  # Linearization point wins before B fails.
            committed.set()
            release.set()
            self.assertTrue(failed.wait(2))
            return granted
        with patch.object(first.record, 'authorize_dispatch', side_effect=paused):
            self.assertTrue(first.send_start(asyncio.Event()))
        self.assertTrue(committed.is_set())
        self.assertEqual(writes, [(b'G', runner._Dispatch.AUTHORIZED)])
        state = first.record.snapshot()
        self.assertTrue(state['stop_requested'])
        self.assertFalse(state['abandoned'])
        self.assertEqual(state['dispatch'], runner._Dispatch.AUTHORIZED)
        with self.assertRaisesRegex(runner.ToolError, 'CLEANUP_UNCONFIRMED'):
            first.send_start(asyncio.Event())
        self.assertEqual(len(writes), 1)
        await self.published(second)
        self.assertFalse(self.creator.accepting())

    def repair_run(self, cancel, boundary=None):
        if self.creator.thread is None:
            prepare_simulated_creator(self, self.creator)
        self.port.clock.now.return_value = SimpleNamespace(monotonic_us=0, utc_us=0)
        self.enterContext(patch.object(runner, 'open_root', return_value=91))
        self.enterContext(patch.object(self.port, '_lock_fd', return_value=92))
        self.enterContext(patch.object(runner.fcntl, 'flock'))
        self.enterContext(patch.object(runner.os, 'pipe2', return_value=(93, 94)))
        return asyncio.create_task(self.port.run(
            dict(attempt_id='attempt', task_id='task', deadline_at=5_000_000,
                 origin_epoch='epoch', end_monotonic=5_000_000), dict(epoch='epoch'),
            '/unused-fixture', cancel=cancel, on_ready=AsyncMock(), boundary=boundary or AsyncMock()))

    async def test_r2_cancel_event_during_publication_tail_never_connects_or_writes(self):
        entered, release_popen = self.gate_popen()
        release_tail = threading.Event()
        self.gates.append(release_tail)
        tail_waiting = asyncio.Event()
        wait_record = self.creator.wait_record
        async def waiting(record, deadline, *, publication=False):
            if publication:
                tail_waiting.set()
            return await wait_record(record, deadline, publication=publication)
        self.enterContext(patch.object(self.creator, 'wait_record', side_effect=waiting))
        writes = []
        connect = AsyncMock()
        async def connected(owned):
            await connect()
            owned.stdin = Mock(write=Mock(side_effect=writes.append), drain=AsyncMock())
        self.enterContext(patch.object(runner._SupervisorProcess, 'connect', new=connected))
        self.reaper()
        cancel = asyncio.Event()
        operation = self.repair_run(cancel)
        await asyncio.sleep(0)
        self.assertTrue(entered.wait(2))
        owned = self.port.active['attempt']
        def callback(future):
            self.creator.loop.call_soon_threadsafe(self.creator._pulse)
            if not release_tail.wait(3):
                raise AssertionError('publication tail not released')
        owned.record.snapshot()['future'].add_done_callback(callback)
        release_popen.set()
        try:
            await asyncio.wait_for(tail_waiting.wait(), 2)
            self.assertTrue(owned.record.snapshot()['acknowledged'])
            self.assertFalse(owned.record.snapshot()['publication_finished'])
            cancel.set()  # Never cancel the caller task or original Future.
        finally:
            release_tail.set()
        with self.assertRaisesRegex(runner.ToolError, 'TOOL_CANCELLED'):
            await operation
        connect.assert_not_awaited()
        self.assertEqual(writes, [])
        self.assertTrue(owned.record.snapshot()['abandoned'])
        self.assertFalse(owned.record.snapshot()['future'].cancelled())
        self.assertEqual(owned.creation, runner._Creation.REAPED)
        self.assertTrue(owned.record.snapshot()['unregistered'])
        self.assertEqual(self.port.active, {})
        self.assertEqual(self.creator.registry, {})

    async def test_r2_cancel_event_before_initial_request_prevents_all_writes(self):
        cancel, writes = asyncio.Event(), []
        connect = AsyncMock()
        async def connected(owned):
            await connect()
            owned.stdin = Mock(write=Mock(side_effect=writes.append), drain=AsyncMock())
        self.enterContext(patch.object(runner._SupervisorProcess, 'connect', new=connected))
        self.reaper()
        async def boundary(name, task):
            if name == 'tool_after_exec':
                cancel.set()
        operation = self.repair_run(cancel, boundary)
        with self.assertRaisesRegex(runner.ToolError, 'TOOL_CANCELLED'):
            await operation
        connect.assert_awaited_once()
        self.assertEqual(writes, [])
        self.assertEqual(self.port.active, {})

    async def test_r3_concurrent_shutdown_has_one_executor_and_consistent_result(self):
        engine = self.engine()
        entered, finish = asyncio.Event(), asyncio.Event()
        async def adapter_closed():
            self.events.append('adapter-entered')
            entered.set()
            await finish.wait()
            self.events.append('adapter-closed')
        engine.gateway.adapter.aclose.side_effect = adapter_closed
        first = asyncio.create_task(engine.shutdown())
        second = asyncio.create_task(engine.shutdown())
        await entered.wait()
        task = engine._shutdown_task
        self.assertFalse(first.done())
        self.assertFalse(second.done())
        engine.gateway.adapter.aclose.assert_awaited_once()
        finish.set()
        self.assertEqual(await asyncio.gather(first, second), [None, None])
        await engine.shutdown()
        self.assertIs(engine._shutdown_task, task)
        self.assertEqual(self.events, ['adapter-entered', 'adapter-closed', 'session-closed', 'io-closed'])
        self.assertEqual(engine.state, 'closed')
        self.assertIsNone(engine.repo.db._runtime_engine)

    async def test_r3_late_old_shutdown_waiter_cannot_clear_new_engine(self):
        engine = self.engine()
        entered, finish, old_returned, resume_old = (asyncio.Event() for _ in range(4))
        async def adapter_closed():
            entered.set()
            await finish.wait()
        engine.gateway.adapter.aclose.side_effect = adapter_closed
        async def delayed_waiter():
            await engine.shutdown()
            old_returned.set()
            await resume_old.wait()
            await engine.shutdown()  # A late old call must be inert.
        first = asyncio.create_task(engine.shutdown())
        late = asyncio.create_task(delayed_waiter())
        await entered.wait()
        self.assertIs(engine.repo.db._runtime_engine, engine)
        finish.set()
        await first
        await old_returned.wait()
        db = engine.repo.db
        db.clock, db.path = Mock(), Path('/unused-fixture/db.sqlite')
        repo = RuntimeRepository(db)
        gateway = SimpleNamespace(db=db, budget=repo.budget, adapter=object())
        new = RuntimeEngine(repo, gateway)
        try:
            self.assertIs(db._runtime_engine, new)
            resume_old.set()
            await late
            self.assertIs(db._runtime_engine, new)
            engine.gateway.adapter.aclose.assert_awaited_once()
        finally:
            await new.shutdown()

    async def test_r3_shutdown_checks_database_owner_before_release(self):
        engine = self.engine()
        replacement = object()
        async def adapter_closed():
            # Simulate a changed authority while the async hook was suspended.
            engine.repo.db._runtime_engine = replacement
        engine.gateway.adapter.aclose.side_effect = adapter_closed
        await engine.shutdown()
        self.assertIs(engine.repo.db._runtime_engine, replacement)
        self.assertEqual(engine.state, 'closed')

    async def test_r3_failed_shared_shutdown_retries_only_unfinished_hooks(self):
        engine = self.engine()
        entered, finish = asyncio.Event(), asyncio.Event()
        error = RuntimeError('adapter close refused')
        async def adapter_closed():
            entered.set()
            await finish.wait()
            raise error
        engine.gateway.adapter.aclose.side_effect = adapter_closed
        first = asyncio.create_task(engine.shutdown())
        second = asyncio.create_task(engine.shutdown())
        await entered.wait()
        finish.set()
        results = await asyncio.gather(first, second, return_exceptions=True)
        self.assertTrue(all(result is error for result in results))
        self.assertEqual(engine.state, 'unhealthy')
        self.assertIs(engine.repo.db._runtime_engine, engine)
        self.assertNotIn('io-closed', self.events)
        engine.gateway.adapter.aclose.assert_awaited_once()
        engine.session.aclose.assert_awaited_once()
        engine.gateway.adapter.aclose.side_effect = lambda: self.events.append('adapter-retried')
        await engine.shutdown()
        self.assertEqual(engine.state, 'closed')
        self.assertIsNone(engine.repo.db._runtime_engine)
        self.assertEqual(engine.gateway.adapter.aclose.await_count, 2)
        engine.session.aclose.assert_awaited_once()
        self.assertEqual(self.events.count('io-closed'), 1)

    async def test_r3_cancelled_shutdown_waiter_does_not_cancel_shared_cleanup(self):
        engine = self.engine()
        entered, finish = asyncio.Event(), asyncio.Event()
        async def adapter_closed():
            entered.set()
            await finish.wait()
        engine.gateway.adapter.aclose.side_effect = adapter_closed
        first = asyncio.create_task(engine.shutdown())
        second = asyncio.create_task(engine.shutdown())
        await entered.wait()
        task = engine._shutdown_task
        first.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await first
        self.assertFalse(task.cancelled())
        self.assertEqual(engine.state, 'stopping')
        self.assertIs(engine.repo.db._runtime_engine, engine)
        finish.set()
        await second
        self.assertEqual(engine.state, 'closed')
        engine.gateway.adapter.aclose.assert_awaited_once()
        engine.session.aclose.assert_awaited_once()
        self.assertEqual(self.events.count('io-closed'), 1)

    async def test_r3_finished_failure_is_shared_until_existing_waiters_observe_it(self):
        engine = self.engine()
        entered, finish = asyncio.Event(), asyncio.Event()
        error = RuntimeError('shared close failure')
        async def adapter_closed():
            entered.set()
            await finish.wait()
            raise error
        engine.gateway.adapter.aclose.side_effect = adapter_closed
        delayed = asyncio.get_running_loop().create_future()
        shield = asyncio.shield
        delayed_once = []
        def delay_first(operation):
            if operation is engine._shutdown_task and not delayed_once:
                delayed_once.append(True)
                return delayed
            return shield(operation)
        with patch.object(asyncio, 'shield', side_effect=delay_first):
            first = asyncio.create_task(engine.shutdown())
            await entered.wait()
            finish.set()
            with self.assertRaisesRegex(RuntimeError, 'shared close failure'):
                await engine._shutdown_task
            self.assertFalse(first.done())
            self.assertEqual(engine._shutdown_waiters, 1)
            result = await asyncio.gather(engine.shutdown(), return_exceptions=True)
            self.assertIs(result[0], error)
            engine.gateway.adapter.aclose.assert_awaited_once()
            delayed.set_exception(error)
            result = await asyncio.gather(first, return_exceptions=True)
            self.assertIs(result[0], error)
        self.assertEqual(engine._shutdown_waiters, 0)
        engine.gateway.adapter.aclose.side_effect = None
        await engine.shutdown()
        self.assertEqual(engine.state, 'closed')
        self.assertEqual(engine.gateway.adapter.aclose.await_count, 2)
        engine.session.aclose.assert_awaited_once()

    async def test_r4_proven_start_refusal_closes_through_production_api(self):
        owned = self.owner()
        with patch.object(runner.threading.Thread, 'start',
                side_effect=runner._ThreadStartRefused('native start rejected')):
            with self.assertRaisesRegex(runner.ToolError, 'CLEANUP_UNCONFIRMED'):
                self.submit(owned)
        self.assertEqual(self.creator.startup, runner._ThreadStartup.NOT_STARTED)
        self.assertIsNotNone(self.creator.thread)
        self.assertEqual(self.creator.registry, {})
        self.assertFalse(owned.record.snapshot()['lease_active'])
        self.spawn.assert_not_called()
        await self.port.aclose()
        await self.port.aclose()
        self.assertEqual(self.creator.state, runner._CoordinatorState.STOPPED)
        self.assertIsNotNone(self.creator.thread)  # No field-reset workaround.

    async def test_r4_unverified_start_failure_refuses_until_worker_entry_proves_start(self):
        owned = self.owner()
        with patch.object(runner.threading.Thread, 'start', side_effect=RuntimeError('start interrupted')):
            with self.assertRaisesRegex(runner.ToolError, 'CLEANUP_UNCONFIRMED'):
                self.submit(owned)
        self.assertEqual(self.creator.startup, runner._ThreadStartup.UNKNOWN)
        thread = self.creator.thread
        self.assertFalse(thread.is_alive())
        with self.assertRaisesRegex(runner.ToolError, 'CLEANUP_UNCONFIRMED'):
            await self.port.aclose()
        self.assertIs(self.creator.thread, thread)
        self.assertEqual(self.creator.startup, runner._ThreadStartup.UNKNOWN)
        self.assertEqual(owned.record.snapshot()['stage'], runner._CreationStage.NOT_STARTED)
        self.spawn.assert_not_called()
        # Simulate a genuinely late native startup: the worker-entry handshake
        # provides new evidence. No production field is reset by the test.
        entered = threading.Event()
        take = self.creator._take
        def entered_take():
            entered.set()
            return take()
        with patch.object(self.creator, '_take', side_effect=entered_take):
            thread.start()
            self.assertTrue(entered.wait(2))
            await self.port.aclose()
        self.assertFalse(thread.is_alive())
        self.assertEqual(self.creator.startup, runner._ThreadStartup.EXITED)
        self.assertEqual(self.creator.state, runner._CoordinatorState.STOPPED)

    async def test_r4_native_error_text_without_native_traceback_is_not_proof(self):
        owned = self.owner()
        with patch.object(runner.threading.Thread, 'start',
                side_effect=RuntimeError("can't start new thread")):
            with self.assertRaisesRegex(runner.ToolError, 'CLEANUP_UNCONFIRMED'):
                self.submit(owned)
        self.assertEqual(self.creator.startup, runner._ThreadStartup.UNKNOWN)
        with self.assertRaisesRegex(runner.ToolError, 'CLEANUP_UNCONFIRMED'):
            await self.port.aclose()
        self.assertIsNotNone(self.creator.thread)
        self.assertEqual(self.creator.registry, {})
        self.spawn.assert_not_called()
        # Supply a real, late worker-entry handshake to finish this synthetic
        # startup uncertainty; do not clear/reset the failed production object.
        entered = threading.Event()
        take = self.creator._take
        def entered_take():
            entered.set()
            return take()
        with patch.object(self.creator, '_take', side_effect=entered_take):
            self.creator.thread.start()
            self.assertTrue(entered.wait(2))
            await self.port.aclose()
        self.assertEqual(self.creator.startup, runner._ThreadStartup.EXITED)


class RuntimeFoundationTests(unittest.IsolatedAsyncioTestCase):
    """Pre-loop startup, DB ownership and IO; no tool processes or signals."""
    def setUp(self):
        self.enterContext(patch.object(runner.subprocess, 'Popen',
            side_effect=AssertionError('foundation tests must not spawn tools')))
        for name in ('kill', 'killpg'):
            self.enterContext(patch.object(runner.os, name, side_effect=AssertionError('system signal')))
        self.tmp = TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.db = Database(Path(self.tmp.name) / 'foundation.db')
        self.addCleanup(self.db.close)
        self.repo = RuntimeRepository(self.db)
        self.budget = self.repo.budget
        self.repo.tasks.register_project('fixture-project', 'project')
        self.task = self.repo.tasks.submit('fixture-task', TaskInput('project', 'fixture', 'fixture')).result['task_id']
        self.gateway = SimpleNamespace(db=self.db, budget=self.budget, adapter=object())
        self.engines = []
        self.ios = []
        self.gates = []
        self.addAsyncCleanup(self.dispose)

    async def dispose(self):
        for gate in self.gates:
            gate.set()
        for engine in self.engines:
            await engine.shutdown()
        for io in self.ios:
            await io.aclose()

    def engine(self):
        engine = RuntimeEngine(self.repo, self.gateway)
        self.engines.append(engine)
        return engine

    def io(self):
        io = RepositoryIO()
        self.ios.append(io)
        host_initialize(self, io.prepare)
        return io

    async def test_n1_prepare_rejects_running_loop_and_submit_never_starts_thread(self):
        engine = self.engine()
        creator = engine.tools.runner.creator
        with patch.object(runner.threading.Thread, 'start', side_effect=AssertionError('loop start')):
            with self.assertRaisesRegex(runner.ToolError, 'CLEANUP_UNCONFIRMED'):
                engine.tools.runner.prepare_creator()
            owned = runner._SupervisorProcess()
            with self.assertRaisesRegex(runner.ToolError, 'CLEANUP_UNCONFIRMED'):
                creator.submit(owned.record, ('synthetic',), (), {})
        self.assertIsNone(creator.thread)
        self.assertEqual(owned.record.snapshot()['stage'], runner._CreationStage.NOT_STARTED)
        self.assertEqual(creator.registry, {})

    async def test_n1_blocked_external_initializer_keeps_loop_responsive_and_shutdown_unconfirmed(self):
        engine = self.engine()
        creator = engine.tools.runner.creator
        entered, release = threading.Event(), threading.Event()
        self.gates.append(release)
        started, errors = [], []
        original = runner._start_creator_thread
        def blocked(thread):
            entered.set()
            if not release.wait(3):
                raise AssertionError('external initialization gate timed out')
            started.append(thread)
            original(thread)
        def host():
            try:
                engine.tools.runner.prepare_creator()
            except BaseException as exc:
                errors.append(exc)
        with patch.object(runner, '_start_creator_thread', side_effect=blocked):
            launcher = threading.Thread(target=host, name='test-external-initializer')
            launcher.start()
            self.assertTrue(entered.wait(2))
            try:
                marker = []
                async def responsive():
                    marker.append('loop-ran')
                await asyncio.wait_for(responsive(), .1)
                with self.assertRaises(asyncio.TimeoutError):
                    await asyncio.wait_for(asyncio.Event().wait(), .01)
                self.assertEqual(marker, ['loop-ran'])
                owned = runner._SupervisorProcess()
                with self.assertRaisesRegex(runner.ToolError, 'CLEANUP_UNCONFIRMED'):
                    creator.submit(owned.record, ('synthetic',), (), {})
                with self.assertRaisesRegex(runner.ToolError, 'CLEANUP_UNCONFIRMED'):
                    await engine.shutdown()
                self.assertEqual(engine.state, 'unhealthy')
                self.assertIs(self.db._runtime_engine, engine)
                self.assertFalse(creator.start_call_finished)
                self.assertEqual(creator.startup, runner._ThreadStartup.STARTING)
                self.assertEqual(creator.registry, {})
            finally:
                release.set()
                launcher.join(3)
            self.assertFalse(launcher.is_alive())
        self.assertEqual(len(started), 1)
        self.assertTrue(all(isinstance(exc, runner.ToolError) for exc in errors))
        await engine.shutdown()
        self.assertEqual(engine.state, 'closed')
        self.assertFalse(creator.thread.is_alive())
        self.assertEqual(creator.startup, runner._ThreadStartup.EXITED)

    async def test_n1_late_start_confirmation_is_single_and_never_implicitly_submits(self):
        engine = self.engine()
        creator = engine.tools.runner.creator
        entered, release = threading.Event(), threading.Event()
        self.gates.append(release)
        errors = []
        original = runner._start_creator_thread
        def blocked(thread):
            entered.set()
            if not release.wait(3):
                raise AssertionError('start gate timed out')
            original(thread)
        def host():
            try:
                creator.prepare()
            except BaseException as exc:
                errors.append(exc)
        with patch.object(runner, '_start_creator_thread', side_effect=blocked) as start:
            launcher = threading.Thread(target=host)
            launcher.start()
            self.assertTrue(entered.wait(2))
            rejected = runner._CreationRecord()
            with self.assertRaisesRegex(runner.ToolError, 'CLEANUP_UNCONFIRMED'):
                creator.submit(rejected, ('synthetic',), (), {})
            release.set()
            launcher.join(3)
            self.assertFalse(launcher.is_alive())
            self.assertEqual(errors, [])
            thread = creator.thread
            prepare_simulated_creator(self, creator)
            self.assertIs(creator.thread, thread)
            start.assert_called_once()
        self.assertEqual(creator.startup, runner._ThreadStartup.STARTED)
        self.assertTrue(creator.start_call_finished)
        self.assertEqual(creator.registry, {})
        self.assertEqual(rejected.snapshot()['stage'], runner._CreationStage.NOT_STARTED)

    async def test_n1_ordinary_start_exception_retains_unknown_handle(self):
        engine = self.engine()
        creator = engine.tools.runner.creator
        with patch.object(runner.threading.Thread, 'start', side_effect=RuntimeError('start outcome unknown')):
            with self.assertRaisesRegex(runner.ToolError, 'CLEANUP_UNCONFIRMED'):
                prepare_simulated_creator(self, creator)
        self.assertEqual(creator.startup, runner._ThreadStartup.UNKNOWN)
        handle = creator.thread
        with self.assertRaisesRegex(runner.ToolError, 'CLEANUP_UNCONFIRMED'):
            await engine.shutdown()
        self.assertIs(creator.thread, handle)
        self.assertIs(self.db._runtime_engine, engine)
        # Model actual delayed entry to resolve this purely synthetic failure.
        entry = threading.Event()
        take = creator._take
        def entered():
            entry.set()
            return take()
        with patch.object(creator, '_take', side_effect=entered):
            handle.start()
            self.assertTrue(entry.wait(2))
            await engine.shutdown()

    def race_engines(self):
        accepted, refused = [], []
        def construct():
            try:
                accepted.append(RuntimeEngine(self.repo, self.gateway))
            except InvalidState as exc:
                refused.append(exc)
        thread_interleaving(self, construct, construct)
        self.assertEqual(len(accepted), 1)
        self.assertEqual(len(refused), 1)
        self.engines.extend(accepted)
        self.assertIs(self.db._runtime_engine, accepted[0])
        return accepted[0]

    async def test_n2_shared_database_lock_serializes_construction_and_reconstruction(self):
        first = self.race_engines()
        await first.shutdown()
        self.assertIsNone(self.db._runtime_engine)
        second = self.race_engines()
        await first.shutdown()
        self.assertIs(self.db._runtime_engine, second)
        await second.shutdown()
        self.assertIsNone(self.db._runtime_engine)

    async def test_n2_failed_constructor_rolls_back_reservation_before_retry(self):
        entered, release = threading.Event(), threading.Event()
        self.gates.append(release)
        failures = []
        def fail(*args):
            entered.set()
            if not release.wait(3):
                raise AssertionError('constructor failure gate')
            raise RuntimeError('synthetic construction failure')
        def construct():
            try:
                RuntimeEngine(self.repo, self.gateway)
            except BaseException as exc:
                failures.append(exc)
        with patch.object(RuntimeEngine, '_initialize', new=fail):
            thread = threading.Thread(target=construct)
            thread.start()
            self.assertTrue(entered.wait(2))
            with self.assertRaisesRegex(InvalidState, 'one Runtime Engine'):
                RuntimeEngine(self.repo, self.gateway)
            release.set()
            thread.join(3)
        self.assertFalse(thread.is_alive())
        self.assertEqual(len(failures), 1)
        self.assertIsInstance(failures[0], RuntimeError)
        self.assertIsNone(self.db._runtime_engine)
        self.race_engines()

    async def test_n2_failed_constructor_cannot_clear_replaced_database_authority(self):
        replacement = object()
        entered, finish = threading.Event(), threading.Event()
        def fail(engine, *args):
            entered.set()
            if not finish.wait(3):
                raise AssertionError('replacement gate')
            raise RuntimeError('init failed')
        errors = []
        def construct():
            try:
                RuntimeEngine(self.repo, self.gateway)
            except BaseException as exc:
                errors.append(exc)
        with patch.object(RuntimeEngine, '_initialize', new=fail):
            thread = threading.Thread(target=construct)
            thread.start()
            self.assertTrue(entered.wait(2))
            with self.db._state_lock:
                self.db._runtime_engine = replacement
            finish.set()
            thread.join(3)
        self.assertFalse(thread.is_alive())
        self.assertEqual(len(errors), 1)
        self.assertIs(self.db._runtime_engine, replacement)
        with self.db._state_lock:
            self.db._runtime_engine = None  # Test-only replacement was never an Engine.

    async def test_n2_late_constructor_failure_closes_unstarted_io_and_rolls_back_own_reservation(self):
        initialize = RuntimeEngine._initialize
        resources = []
        def failed(engine, *args):
            initialize(engine, *args)
            resources.append(engine.io)
            raise RuntimeError('failure after IO allocated')
        errors = []
        def construct():
            try:
                RuntimeEngine(self.repo, self.gateway)
            except BaseException as exc:
                errors.append(exc)
        with patch.object(RuntimeEngine, '_initialize', new=failed):
            thread_interleaving(self, construct)
        self.assertEqual(len(errors), 1)
        self.assertIsInstance(errors[0], RuntimeError)
        self.assertTrue(resources[0]._closed)
        self.assertEqual(resources[0]._pool._threads, set())
        self.assertIsNone(self.db._runtime_engine)
        self.race_engines()

    def blocked_snapshot(self, engine):
        entered, release = threading.Event(), threading.Event()
        self.gates.append(release)
        work = engine.io._work
        def snapshot(owner, fn, args, kwargs):
            value = work(owner, fn, args, kwargs)
            if fn != self.repo.snapshot:
                return value
            entered.set()
            if not release.wait(3):
                raise AssertionError('snapshot gate not released')
            return value
        self.enterContext(patch.object(engine.io, '_work', side_effect=snapshot))
        host_initialize(self, engine.prepare)
        engine.state = 'ready'
        return entered, release

    async def wait_thread_event(self, event):
        deadline = runner.time.monotonic() + 2
        while not event.is_set():
            self.assertLess(runner.time.monotonic(), deadline)
            await asyncio.sleep(.001)

    async def test_n3_snapshot_is_owned_before_io_and_shutdown_stays_responsive(self):
        engine = self.engine()
        entered, release = self.blocked_snapshot(engine)
        operation = asyncio.create_task(engine.run(self.task, 'project'))
        await self.wait_thread_event(entered)
        self.assertEqual(len(engine._admissions), 1)
        self.assertEqual(engine._runs, {})
        close = asyncio.create_task(engine.shutdown())
        await asyncio.sleep(0)
        await asyncio.wait_for(asyncio.sleep(.01), .1)
        self.assertEqual(engine.state, 'stopping')
        self.assertFalse(close.done())
        self.assertTrue(engine.io._raw)
        with self.assertRaisesRegex(InvalidState, 'Runtime is not ready'):
            await engine.run('new', 'project')
        with self.assertRaisesRegex(RuntimeError, 'stopping'):
            await engine.io.call(lambda: None)
        release.set()
        with self.assertRaisesRegex(InvalidState, 'Runtime is not ready'):
            await operation
        await close
        self.assertTrue(engine.io._closed)
        self.assertFalse(engine.io._raw)
        self.assertEqual(engine.state, 'closed')

    async def test_n3_cancelled_shutdown_waiter_does_not_discard_snapshot_work(self):
        engine = self.engine()
        entered, release = self.blocked_snapshot(engine)
        operation = asyncio.create_task(engine.run(self.task, 'project'))
        await self.wait_thread_event(entered)
        close = asyncio.create_task(engine.shutdown())
        await asyncio.sleep(0)
        close.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await close
        self.assertTrue(engine.io._raw)
        self.assertIs(self.db._runtime_engine, engine)
        self.assertEqual(engine.state, 'stopping')
        release.set()
        with self.assertRaisesRegex(InvalidState, 'Runtime is not ready'):
            await operation
        await engine.shutdown()
        self.assertEqual(engine.state, 'closed')

    async def test_n3_io_close_timeout_preserves_raw_work_and_can_be_retried(self):
        io = self.io()
        entered, release = threading.Event(), threading.Event()
        self.gates.append(release)
        def work():
            entered.set()
            if not release.wait(3):
                raise AssertionError('IO gate')
            return 17
        operation = asyncio.create_task(io.call(work))
        await self.wait_thread_event(entered)
        raw = next(iter(io._raw))
        operation.cancel()
        operation.cancel()
        with self.assertRaisesRegex(RuntimeError, 'cleanup unconfirmed'):
            await io.aclose(timeout=.01)
        self.assertFalse(raw.cancelled())
        self.assertIn(raw, io._raw)
        self.assertFalse(io._shutdown_sent)
        self.assertFalse(io._closed)
        release.set()
        with self.assertRaises(asyncio.CancelledError):
            await operation
        await io.aclose()
        self.assertEqual(raw.result(), 17)
        self.assertTrue(io._closed)

    async def test_n3_executor_shutdown_failure_prevents_closed_and_retry_is_idempotent(self):
        engine = self.engine()
        host_initialize(self, engine.prepare)
        async with engine.io.scope(self.task, 'project', issuer=engine._io_issuer):
            self.assertEqual((await engine.io.call(self.repo.snapshot, self.task, 'project'))['task']['task_id'], self.task)
        shutdown = engine.io._pool.shutdown
        calls = []
        def failed(*, wait):
            calls.append(wait)
            raise RuntimeError('executor close failed')
        with patch.object(engine.io._pool, 'shutdown', side_effect=failed):
            with self.assertRaisesRegex(RuntimeError, 'executor close failed'):
                await engine.shutdown()
        self.assertEqual(calls, [False])
        self.assertEqual(engine.state, 'unhealthy')
        self.assertIs(self.db._runtime_engine, engine)
        self.assertFalse(engine.io._closed)
        with patch.object(engine.io._pool, 'shutdown', wraps=shutdown) as stop:
            await engine.shutdown()
            await engine.shutdown()
            stop.assert_called_once_with(wait=False)
        self.assertEqual(engine.state, 'closed')
        self.assertTrue(all(not thread.is_alive() for thread in engine.io._threads))

    async def test_n3_sync_close_refuses_in_event_loop(self):
        io = self.io()
        self.assertEqual(await io.call(lambda: 5), 5)
        with patch.object(io._pool, 'shutdown', wraps=io._pool.shutdown) as stop:
            with self.assertRaisesRegex(RuntimeError, 'aclose'):
                io.close()
            stop.assert_not_called()
        await io.aclose()


class RuntimeAdmissionTests(unittest.IsolatedAsyncioTestCase):
    """Real fixed worker threads; simulated submit failures, no OS children."""
    def setUp(self):
        self.tmp = TemporaryDirectory()
        self.db = Database(Path(self.tmp.name) / 'admission.db')
        self.repo = RuntimeRepository(self.db)
        self.repo.tasks.register_project('fixture-project', 'project')
        self.task = self.repo.tasks.submit('fixture-task', TaskInput('project', 'fixture', 'fixture')).result['task_id']
        self.gateway = SimpleNamespace(db=self.db, budget=self.repo.budget, adapter=object())
        self.engine = RuntimeEngine(self.repo, self.gateway)
        self.gates = []
        self.launched = []
        self.started = self.enterContext(patch.object(runner.subprocess, 'Popen',
            side_effect=AssertionError('must not create a child')))
        for name in ('kill', 'killpg'):
            self.enterContext(patch.object(runner.os, name, side_effect=AssertionError('signal')))

    async def asyncTearDown(self):
        for gate in self.gates:
            gate.set()
        for thread in self.launched:
            thread.join(3)  # Harness only, all synthetic blocking gates released.
            self.assertFalse(thread.is_alive())
        try:
            await self.engine.shutdown()
        except (RuntimeError, InvalidState):
            # UNKNOWN is intentionally not recoverable through production IO.
            # Dispose *physical test workers* after asserting refusal, without
            # clearing records, setting CLOSED, or releasing Engine DB authority.
            await self.engine.tools.runner.aclose()
            ios = [self.engine.io]
            if isinstance(self.engine.session, IsolationSession):
                ios.append(self.engine.session._io)
            for io in ios:
                pool = io._pool
                try:
                    pool.shutdown(wait=False)
                except RuntimeError:
                    pass
                deadline = runner.time.monotonic() + 3
                while any(thread.is_alive() for thread in pool._threads):
                    self.assertLess(runner.time.monotonic(), deadline)
                    await asyncio.sleep(.001)
        self.db.close()  # Harness-owned temporary DB, after physical work exit.
        self.tmp.cleanup()

    def prepare(self):
        host_initialize(self, self.engine.prepare)

    async def authorized_call(self):
        async with self.engine.io.scope(self.task, 'project', issuer=self.engine._io_issuer):
            return await self.engine.io.call(self.repo.snapshot, self.task, 'project')

    async def wait_gate(self, gate):
        deadline = runner.time.monotonic() + 2
        while not gate.is_set():
            self.assertLess(runner.time.monotonic(), deadline)
            await asyncio.sleep(.001)

    def partial_submit(self, pool, entered, release, *, delayed_error=None):
        original = pool.submit
        def work():
            entered.set()
            if not release.wait(3):
                raise AssertionError('work gate not released')
            return 'physical-work-finished'
        def submit(fn):
            future = original(work)
            submit.future = future  # Harness evidence unavailable to RepositoryIO.
            self.assertTrue(entered.wait(2))
            if delayed_error:
                # Deliver caller cancellation while _invoke still owns submit.
                delayed_error()
            raise RuntimeError('submit failed AFTER work started')
        return submit

    async def assert_unknown_close(self):
        for _ in range(2):
            with self.assertRaisesRegex(RuntimeError, 'submission ownership unconfirmed'):
                await self.engine.io.aclose()
            with self.assertRaisesRegex(RuntimeError, 'submission ownership unconfirmed'):
                await self.engine.shutdown()
            self.assertFalse(self.engine.io._closed)
            self.assertEqual(self.engine.state, 'unhealthy')
            self.assertIs(self.db._runtime_engine, self.engine)

    async def test_n3_partial_submit_retains_ownership_after_work_completes(self):
        self.prepare()
        await self.engine.start()
        entered, release = threading.Event(), threading.Event()
        self.gates.append(release)
        submission = self.partial_submit(self.engine.io._pool, entered, release)
        with patch.object(self.engine.io._pool, 'submit', side_effect=submission):
            with self.assertRaisesRegex(RuntimeError, 'AFTER work started'):
                await self.engine.run(self.task, 'project')
        # The original Future was never returned, even though work is running.
        release.set()
        finished = threading.Event()
        submission.future.add_done_callback(lambda future: finished.set())
        await self.wait_gate(finished)
        self.assertEqual(submission.future.result(), 'physical-work-finished')
        await self.assert_unknown_close()
        with self.assertRaisesRegex(RuntimeError, 'stopping'):
            await self.engine.io.call(lambda: self.fail('unknown accepted work'))

    async def test_n3_partial_submit_cancelled_caller_cannot_clear_unknown(self):
        self.prepare()
        entered, release = threading.Event(), threading.Event()
        self.gates.append(release)
        caller = None
        def cancel():
            caller.cancel()
            caller.cancel()
        submission = self.partial_submit(self.engine.io._pool, entered, release, delayed_error=cancel)
        with patch.object(self.engine.io._pool, 'submit', side_effect=submission):
            caller = asyncio.create_task(self.authorized_call())
            # Owned submission failure takes precedence over caller cancellation.
            with self.assertRaisesRegex(RuntimeError, 'AFTER work started'):
                await caller
        release.set()
        self.assertFalse(submission.future.cancelled())
        await self.assert_unknown_close()

    async def test_n3_session_unknown_io_preserves_broker_and_channel_handles(self):
        session = IsolationSession()
        self.engine.session = session
        self.prepare()
        session._client, session._channel = Mock(), Mock()
        with patch.object(session._io._pool, 'submit', side_effect=RuntimeError('submit unknown')):
            with self.assertRaisesRegex(RuntimeError, 'submit unknown'):
                await session._io.call(lambda: None)
        for _ in range(2):
            with self.assertRaisesRegex(IsolationError, 'IO_OWNERSHIP_UNCONFIRMED'):
                await self.engine.shutdown()
            session._client.close.assert_not_called()
            session._channel.close.assert_not_called()
            self.assertIs(self.db._runtime_engine, self.engine)
            self.assertEqual(self.engine.state, 'unhealthy')

    async def test_n3_concurrent_closes_preserve_unknown_and_database_owner(self):
        self.prepare()
        with patch.object(self.engine.io._pool, 'submit', side_effect=RuntimeError('outcome unknown')):
            with self.assertRaisesRegex(RuntimeError, 'outcome unknown'):
                await self.authorized_call()
        results = await asyncio.gather(self.engine.shutdown(), self.engine.shutdown(),
                                       return_exceptions=True)
        self.assertTrue(all(isinstance(result, RuntimeError) for result in results))
        self.assertIs(results[0], results[1])
        self.assertIs(self.db._runtime_engine, self.engine)
        await self.assert_unknown_close()

    async def test_n3_unknown_owner_survives_failed_task_and_dropped_caller_reference(self):
        io = RepositoryIO()
        host_initialize(self, io.prepare)
        with patch.object(io._pool, 'submit', side_effect=RuntimeError('submit ownership unknown')):
            with self.assertRaisesRegex(RuntimeError, 'submit ownership unknown'):
                await io.call(lambda: None)
        retained = weakref.ref(io)
        del io
        gc.collect()
        self.assertIsNotNone(retained())
        self.assertIn(retained(), RepositoryIO._unconfirmed_owners)
        with self.assertRaisesRegex(RuntimeError, 'submission ownership unconfirmed'):
            await retained().aclose()
        # Physical test workers can exit; the production UNKNOWN receipt stays.
        pool = retained()._pool
        pool.shutdown(wait=False)
        deadline = runner.time.monotonic() + 3
        while any(thread.is_alive() for thread in pool._threads):
            self.assertLess(runner.time.monotonic(), deadline)
            await asyncio.sleep(.001)
        with self.assertRaisesRegex(RuntimeError, 'submission ownership unconfirmed'):
            await retained().aclose()

    async def test_n3_normal_future_task_exception_and_cancel_still_drain(self):
        self.prepare()
        io = self.engine.io
        self.assertEqual((await self.authorized_call())['task']['task_id'], self.task)
        def refused(*args):
            raise ValueError('work exception, not submit exception')
        with patch.object(io, '_work', side_effect=refused):
            with self.assertRaisesRegex(ValueError, 'work exception'):
                await self.authorized_call()
        entered, release = threading.Event(), threading.Event()
        self.gates.append(release)
        original = io._work
        def work(*args):
            value = original(*args)
            entered.set()
            release.wait(3)
            return value
        with patch.object(io, '_work', side_effect=work):
            caller = asyncio.create_task(self.authorized_call())
            await self.wait_gate(entered)
            caller.cancel()
            caller.cancel()
            release.set()
            with self.assertRaises(asyncio.CancelledError):
                await caller
        await self.engine.shutdown()
        self.assertEqual(self.engine.state, 'closed')
        self.assertIsNone(self.db._runtime_engine)

    async def test_n1_unprepared_engine_runner_and_io_reject_without_thread_start(self):
        owned = runner._SupervisorProcess()
        with patch.object(threading.Thread, 'start', side_effect=AssertionError('loop startup')):
            with self.assertRaisesRegex(InvalidState, 'initialization unconfirmed'):
                await self.engine.start()
            with self.assertRaisesRegex(RuntimeError, 'not initialized'):
                await self.engine.io.call(lambda: self.fail('unprepared work'))
            with self.assertRaisesRegex(runner.ToolError, 'CLEANUP_UNCONFIRMED'):
                self.engine.tools.runner.creator.submit(owned.record, (), (), {})
        self.assertEqual(self.engine.state, 'new')
        self.started.assert_not_called()

    async def test_n1_database_cannot_start_writer_from_running_loop(self):
        path = Path(self.tmp.name) / 'must-not-exist.db'
        with patch.object(threading.Thread, 'start', side_effect=AssertionError('loop startup')):
            with self.assertRaisesRegex(Exception, 'pre-loop host'):
                Database(path)
        self.assertFalse(path.exists())

    async def test_n1_writer_failure_retains_startup_owner_without_negative_inference(self):
        writer = Writer(Mock(), Mock(), start=False)  # No FD or child in this fixture.
        with patch.object(threading.Thread, 'start', side_effect=RuntimeError('start unknown')):
            with self.assertRaisesRegex(RuntimeError, 'start unknown'):
                host_initialize(self, writer.prepare)
        self.assertIn(writer, Writer._startup_owners)
        self.assertEqual(writer.startup, 'UNKNOWN')
        with self.assertRaisesRegex(Exception, 'ownership unconfirmed'):
            writer.close()
        self.assertIsNotNone(writer._thread)
        # Keep the synthetic UNKNOWN receipt; no native worker or FD exists.

    async def test_n1_prepared_engine_and_session_never_start_threads_on_loop(self):
        session = IsolationSession()
        self.engine.session = session
        self.prepare()
        with patch.object(threading.Thread, 'start', side_effect=AssertionError('loop startup')):
            await self.engine.start()
            # Saturate all prestarted IO workers; no lazy growth is permitted.
            values = await asyncio.gather(*(self.authorized_call() for _ in range(12)))
            self.assertEqual([v['task']['task_id'] for v in values], [self.task] * 12)
            self.assertEqual(await session._io.call(lambda: 'broker-double'), 'broker-double')
            await self.engine.shutdown()
        self.assertEqual(self.engine.state, 'closed')

    async def test_n1_blocked_pool_start_prevents_ready_and_false_closed(self):
        entered, release = threading.Event(), threading.Event()
        self.gates.append(release)
        errors = []
        original = threading.Thread.start
        def blocked(thread):
            if thread.name.startswith('runtime-io-'):
                entered.set()
                release.wait(3)
            original(thread)
        def host():
            try:
                self.engine.prepare()
            except BaseException as error:
                errors.append(error)
        with patch.object(threading.Thread, 'start', new=blocked):
            thread = threading.Thread(target=host, name='test-bootstrap-block')
            self.launched.append(thread)
            _TEST_THREAD_START(thread)
            await self.wait_gate(entered)
            with self.assertRaisesRegex(InvalidState, 'initialization unconfirmed'):
                await self.engine.start()
            await asyncio.wait_for(asyncio.sleep(.01), .1)
            self.started.assert_not_called()
            with self.assertRaisesRegex(InvalidState, 'initialization unconfirmed'):
                await self.engine.shutdown()
            self.assertIs(self.db._runtime_engine, self.engine)
            release.set()
            thread.join(3)
            self.assertFalse(thread.is_alive())
        self.assertEqual(len(errors), 1)
        self.assertEqual(self.engine._preparation, 'UNKNOWN')
        with self.assertRaises(InvalidState):
            await self.engine.start()

    async def test_n1_pool_start_exception_keeps_unknown_and_disallows_retry(self):
        with patch.object(threading.Thread, 'start', side_effect=RuntimeError('startup uncertain')):
            with self.assertRaisesRegex(RuntimeError, 'startup uncertain'):
                host_initialize(self, self.engine.prepare)
        with self.assertRaisesRegex(InvalidState, 'initialization unconfirmed'):
            await self.engine.start()
        with self.assertRaisesRegex(RuntimeError, 'ownership unconfirmed'):
            await self.engine.shutdown()
        self.assertIs(self.db._runtime_engine, self.engine)
        with self.assertRaisesRegex(InvalidState, 'initialization unconfirmed'):
            host_initialize(self, self.engine.prepare)
        self.started.assert_not_called()


class WorkerCleanupSafetyTests(unittest.TestCase):
    """Simulated kernel ownership/reuse; never spawn or signal real processes."""
    def worker(self, *, exited=True, descendants=False):
        process = Mock(pid=12345, returncode=None)
        process.poll.side_effect = AssertionError('early Popen.poll reaps the leader')
        process.wait.side_effect = AssertionError('early Popen.wait reaps the leader')
        state = SimpleNamespace(exited=exited, descendants=descendants, retained=True,
                                reused=False, events=[], now=0)

        def observe(kind, pid, flags):
            self.assertEqual((kind, pid), (supervisor.os.P_PID, process.pid))
            self.assertEqual(flags, supervisor.os.WEXITED | supervisor.os.WNOHANG | supervisor.os.WNOWAIT)
            state.events.append('observe')
            if not state.retained:
                raise ChildProcessError('leader was reaped and its number reused')
            return SimpleNamespace(si_pid=pid, si_code=supervisor.os.CLD_EXITED, si_status=0) if state.exited else None

        def signal_group(pgid, sig):
            self.assertTrue(state.retained, 'signal after releasing leader identity')
            self.assertFalse(state.reused, 'signal to a reused PGID')
            self.assertEqual(pgid, process.pid)
            state.events.append(sig)

        def reap(pid, flags):
            state.events.append(('reap', pid))
            if pid == process.pid:
                self.assertTrue(state.exited)
                self.assertFalse(state.descendants, 'reaped before live descendants were drained')
                self.assertEqual(flags, 0)
                self.assertTrue(state.retained)
                state.retained = False
                state.reused = True  # Model immediate reuse, without any real PID.
                return pid, 0
            self.assertEqual((pid, flags), (-1, supervisor.os.WNOHANG))
            self.assertFalse(state.retained, 'waitpid(-1) could prematurely reap leader')
            raise ChildProcessError('no adopted zombies')

        def monotonic():
            state.now += .05
            return state.now

        self.enterContext(patch.object(supervisor.os, 'waitid', side_effect=observe))
        self.enterContext(patch.object(supervisor.os, 'waitpid', side_effect=reap))
        self.enterContext(patch.object(supervisor.os, 'killpg', side_effect=signal_group))
        self.enterContext(patch.object(supervisor.os, 'kill', side_effect=AssertionError('numeric PID signal')))
        self.enterContext(patch.object(supervisor, 'group_members', side_effect=lambda pgid:
                                     [process.pid + 1] if state.descendants else []))
        self.enterContext(patch.object(supervisor.time, 'monotonic', side_effect=monotonic))
        self.enterContext(patch.object(supervisor.time, 'sleep'))
        return supervisor.WorkerLifecycle(process), state

    def test_exited_worker_is_retained_through_signal_and_reaped_last(self):
        worker, state = self.worker()
        self.assertEqual(worker.observe_exit(), 0)
        self.assertTrue(state.retained)
        self.assertIsNone(worker.process.returncode)
        self.assertTrue(supervisor.cleanup(worker))
        self.assertLess(state.events.index(signal.SIGTERM), state.events.index(('reap', worker.pid)))
        self.assertTrue(worker.reaped)
        self.assertEqual(worker.process.returncode, 0)
        worker.process.poll.assert_not_called()
        worker.process.wait.assert_not_called()

    def test_final_reap_requires_finished_signalling(self):
        worker, state = self.worker()
        with self.assertRaisesRegex(RuntimeError, 'before final group signal'):
            worker.reap()
        self.assertTrue(state.retained)
        self.assertFalse(worker.reaped)

    def test_term_exit_is_observed_without_early_reaping(self):
        worker, state = self.worker(exited=False)
        self.assertIsNone(worker.observe_exit())
        def term(pgid, sig):
            self.assertTrue(state.retained)
            self.assertEqual(sig, signal.SIGTERM)
            state.events.append(sig)
            state.exited = True
        with patch.object(supervisor.os, 'killpg', side_effect=term):
            self.assertTrue(supervisor.cleanup(worker))
        self.assertLess(state.events.index(signal.SIGTERM), state.events.index(('reap', worker.pid)))

    def test_zombie_leader_does_not_hide_live_descendants_before_kill(self):
        worker, state = self.worker(descendants=True)
        def signal_group(pgid, sig):
            self.assertTrue(state.retained)
            state.events.append(sig)
            if sig == signal.SIGKILL:
                state.descendants = False
        with patch.object(supervisor.os, 'killpg', side_effect=signal_group):
            self.assertTrue(supervisor.cleanup(worker))
        self.assertLess(state.events.index(signal.SIGKILL), state.events.index(('reap', worker.pid)))

    def test_repeat_cleanup_never_signals_reused_pgid(self):
        worker, state = self.worker()
        self.assertTrue(supervisor.cleanup(worker))
        self.assertTrue(state.reused)
        before = list(state.events)
        with patch.object(supervisor.os, 'killpg', side_effect=AssertionError('reused PGID signalled')):
            self.assertTrue(supervisor.cleanup(worker))
        self.assertEqual(state.events, before)

    def test_lost_leader_refuses_signals_and_retry(self):
        worker, state = self.worker()
        state.retained, state.reused = False, True
        with patch.object(supervisor.os, 'killpg', side_effect=AssertionError('unknown PGID signalled')):
            self.assertFalse(supervisor.cleanup(worker))
            self.assertFalse(supervisor.cleanup(worker))
        self.assertFalse(worker.reaped)

    def test_loss_after_term_refuses_escalation_to_reused_group(self):
        worker, state = self.worker()
        original_signal = supervisor.os.killpg.side_effect
        def term_then_external_reap(pgid, sig):
            original_signal(pgid, sig)
            state.retained, state.reused = False, True
        with patch.object(supervisor.os, 'killpg', side_effect=term_then_external_reap) as signal_group:
            self.assertFalse(supervisor.cleanup(worker))
            self.assertFalse(supervisor.cleanup(worker))
        signal_group.assert_called_once_with(worker.pid, signal.SIGTERM)
        self.assertFalse(worker.reaped)

    def test_failed_cleanup_keeps_leader_and_never_signals_on_retry(self):
        worker, state = self.worker(exited=False)
        self.assertFalse(supervisor.cleanup(worker))
        self.assertTrue(state.retained)
        self.assertFalse(worker.reaped)
        self.assertNotIn(('reap', worker.pid), state.events)
        with patch.object(supervisor.os, 'killpg', side_effect=AssertionError('retry PGID signal')):
            self.assertFalse(supervisor.cleanup(worker))

    def test_group_scan_ignores_zombies_but_keeps_live_members(self):
        paths = [Path('/fixture-proc') / str(pid) for pid in (101, 102, 103)]
        with patch.object(supervisor.Path, 'iterdir', return_value=paths), \
                patch.object(supervisor.os, 'getpgid', side_effect=[101, 101, 999]), \
                patch.object(supervisor.Path, 'read_text', side_effect=['101 (leader) Z', '102 (child) S']):
            self.assertEqual(supervisor.group_members(101), [102])

    def test_unreadable_group_does_not_authorize_reaping_or_retry(self):
        worker, state = self.worker()
        with patch.object(supervisor, 'group_members', side_effect=PermissionError('unreadable member')):
            self.assertFalse(supervisor.cleanup(worker))
        self.assertTrue(state.retained)
        self.assertFalse(worker.reaped)
        with patch.object(supervisor.os, 'killpg', side_effect=AssertionError('retry after incomplete scan')):
            self.assertFalse(supervisor.cleanup(worker))

    def test_auto_reaping_sigchld_disposition_refuses_worker_spawn(self):
        with patch.object(supervisor.sys, 'argv', ['supervisor', '91', '93', '999', 'nonce', '92']), \
                patch.object(supervisor.sys, 'stdin', SimpleNamespace(buffer=Mock(readline=Mock(return_value=b'{}\n')))), \
                patch.object(supervisor.signal, 'signal'), \
                patch.object(supervisor.signal, 'getsignal', return_value=signal.SIG_IGN), \
                patch.object(supervisor, 'parent_death'), \
                patch.object(supervisor, 'subreaper'), \
                patch.object(supervisor.resource, 'setrlimit'), \
                patch.object(supervisor.subprocess, 'Popen', side_effect=AssertionError('unsafe child spawn')):
            with self.assertRaisesRegex(RuntimeError, 'default SIGCHLD'):
                supervisor.main()

    def test_main_exit_timeout_cancel_eof_and_setup_failure_all_use_retained_cleanup(self):
        for reason in ('normal', 'timeout', 'cancel', 'lifeline-eof', 'stopping', 'setup-failure', 'loop-failure'):
            with self.subTest(reason=reason), ExitStack() as stack:
                process = Mock(pid=12345, returncode=None)
                process.stdout.read.return_value = b''
                process.stderr.read.return_value = b''
                process.poll.side_effect = AssertionError('main reaped leader')
                process.wait.side_effect = AssertionError('main waited leader')
                selector = Mock()
                selector.select.return_value = ([] if reason == 'normal' else
                    [(SimpleNamespace(fd=93 if reason == 'lifeline-eof' else 0,
                                      data='lifeline' if reason == 'lifeline-eof' else 'control'), None)])
                if reason == 'setup-failure':
                    selector.register.side_effect = OSError('selector setup failed')
                if reason == 'loop-failure':
                    selector.select.side_effect = OSError('selector loop failed')
                events, lifecycle = [], []
                original_lifecycle = supervisor.WorkerLifecycle
                def created(proc):
                    value = original_lifecycle(proc)
                    lifecycle.append(value)
                    return value
                def cleaned(value):
                    self.assertIs(value, lifecycle[0])
                    self.assertFalse(value.reaped)
                    self.assertIsNone(process.returncode)
                    events.append('cleanup')
                    return True
                for name, replacement in (
                        ('parent_death', Mock()), ('subreaper', Mock()), ('identity', Mock(return_value={'pid': 12345})),
                        ('send', Mock()), ('WorkerLifecycle', Mock(side_effect=created)), ('cleanup', Mock(side_effect=cleaned))):
                    stack.enter_context(patch.object(supervisor, name, replacement))
                stack.enter_context(patch.object(supervisor.sys, 'argv', ['supervisor', '91', '93', '999', 'nonce', '92']))
                stack.enter_context(patch.object(supervisor.sys, 'stdin', SimpleNamespace(buffer=Mock(readline=Mock(return_value=b'{}\n')))))
                stack.enter_context(patch.object(supervisor.signal, 'signal'))
                stack.enter_context(patch.object(supervisor.signal, 'getsignal', return_value=signal.SIG_DFL))
                stack.enter_context(patch.object(supervisor.resource, 'setrlimit'))
                spawn = stack.enter_context(patch.object(supervisor.subprocess, 'Popen', return_value=process))
                stack.enter_context(patch.object(supervisor.selectors, 'DefaultSelector', return_value=selector))
                stack.enter_context(patch.object(supervisor.os, 'close'))
                stack.enter_context(patch.object(supervisor.os, 'read', return_value=b''))
                stack.enter_context(patch.object(supervisor.os, 'set_blocking'))
                stack.enter_context(patch.object(supervisor.os, 'killpg', side_effect=AssertionError('real signal path')))
                stack.enter_context(patch.object(supervisor.os, 'waitpid', side_effect=AssertionError('early reap')))
                stack.enter_context(patch.object(supervisor.os, 'waitid', return_value=SimpleNamespace(
                    si_pid=process.pid, si_code=supervisor.os.CLD_EXITED, si_status=0)))
                stack.enter_context(patch.object(supervisor.time, 'monotonic', side_effect=[0, 6] if reason == 'timeout' else lambda: 0))
                stack.enter_context(patch.object(supervisor, 'stopping', reason == 'stopping'))
                if reason in ('setup-failure', 'loop-failure'):
                    with self.assertRaisesRegex(OSError, 'selector .* failed'):
                        supervisor.main()
                else:
                    supervisor.main()
                    result = supervisor.send.call_args.args[0]
                    self.assertTrue(result['clean'])
                    self.assertEqual(result['error_code'], {
                        'normal': None, 'timeout': 'TOOL_TIMEOUT', 'cancel': 'TOOL_CANCELLED',
                        'lifeline-eof': 'TOOL_INTERRUPTED', 'stopping': 'TOOL_INTERRUPTED'}[reason])
                self.assertTrue(spawn.call_args.kwargs['start_new_session'])
                self.assertEqual(events, ['cleanup'])
                process.poll.assert_not_called()
                process.wait.assert_not_called()


class RunnerSignalSafetyTests(unittest.IsolatedAsyncioTestCase):
    async def test_generic_pipe_setup_and_close_have_no_process_signal_transport(self):
        owned = runner._SupervisorProcess()
        owned.process = Mock(pid=12345, returncode=None)
        for name in ('stdin', 'stdout', 'stderr'):
            stream = getattr(owned.process, name)
            stream.closed = False
            stream.close.side_effect = lambda stream=stream: setattr(stream, 'closed', True)
            owned.pipes[name] = runner._OwnedPipe(name, stream)
        loop = asyncio.get_running_loop()
        transports = []
        async def connected(factory, pipe):
            protocol = factory()
            self.assertIsInstance(protocol, asyncio.StreamReaderProtocol)
            transport = Mock()
            transport.get_extra_info.return_value = None
            transport.is_closing.return_value = False
            def close():
                transport.is_closing.return_value = True
                pipe.close()
            transport.close.side_effect = close
            transport.abort.side_effect = close
            protocol.connection_made(transport)
            transports.append(transport)
            return transport, protocol
        with patch.object(loop, 'connect_write_pipe', side_effect=connected) as write, \
                patch.object(loop, 'connect_read_pipe', side_effect=connected) as read, \
                patch.object(runner.asyncio, 'create_subprocess_exec', side_effect=AssertionError('process transport')), \
                patch.object(runner.os, 'kill', side_effect=AssertionError('numeric signal')):
            await owned.connect()
            self.assertIsInstance(owned.stdin, asyncio.StreamWriter)
            self.assertIsInstance(owned.stdout, asyncio.StreamReader)
            self.assertIsInstance(owned.stderr, asyncio.StreamReader)
            owned.stdin.write(b'bounded request\n')
            await owned.stdin.drain()
            owned.close_pipes()
            await owned.wait_pipes_closed()
        write.assert_awaited_once()
        self.assertEqual(read.await_count, 2)
        self.assertEqual(set(owned.pipes), {'stdin', 'stdout', 'stderr'})
        self.assertTrue(all(pipe.state == 'closed' for pipe in owned.pipes.values()))
        transports[0].abort.assert_called_once()
        for transport in transports[1:]:
            transport.close.assert_called_once()
        owned.process.kill.assert_not_called()
        owned.process.terminate.assert_not_called()

    async def test_pidfd_wait_reaps_only_on_readiness_and_survives_waiter_cancel(self):
        owned = runner._SupervisorProcess()
        owned.process = Mock(pid=12345, returncode=None)
        owned.creation = runner._Creation.OWNED
        owned.pidfd = 95
        owned.pidfd_state = 'open'
        published_process_fixture(owned)
        loop = asyncio.get_running_loop()
        registered = asyncio.Event()
        callbacks = []
        def add_reader(fd, callback):
            self.assertEqual(fd, 95)
            callbacks.append(callback)
            registered.set()
        owned.process.wait.side_effect = AssertionError('Popen.wait hides ECHILD')
        with patch.object(loop, 'add_reader', side_effect=add_reader), \
                patch.object(loop, 'remove_reader') as remove, \
                patch.object(runner.os, 'waitid', return_value=SimpleNamespace(
                    si_pid=owned.pid, si_code=runner.os.CLD_EXITED, si_status=0)) as reap, \
                patch.object(runner.os, 'close') as close, \
                patch.object(runner.os, 'kill', side_effect=AssertionError('numeric signal')):
            waiting = asyncio.create_task(owned.wait())
            await registered.wait()
            waiting.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await waiting
            self.assertFalse(owned.exit_future.cancelled())
            reap.assert_not_called()
            callbacks[0]()  # Simulated pidfd readability, not a real process.
            self.assertEqual(await owned.wait(), 0)
            owned.release()
            remove.assert_called_once_with(95)
            close.assert_called_once_with(95)
            reap.assert_called_once_with(runner.os.P_PIDFD, 95, runner.os.WEXITED)
        owned.process.wait.assert_not_called()
        owned.process.kill.assert_not_called()

    async def test_pidfd_reap_failure_does_not_invent_success_status(self):
        owned = runner._SupervisorProcess()
        owned.process = Mock(pid=12345, returncode=None)
        owned.creation = runner._Creation.OWNED
        owned.pidfd = 95
        owned.pidfd_state = 'open'
        published_process_fixture(owned)
        loop = asyncio.get_running_loop()
        with patch.object(loop, 'add_reader', side_effect=lambda fd, callback: callback()), \
                patch.object(loop, 'remove_reader'), \
                patch.object(runner.os, 'waitid', side_effect=ChildProcessError('child already reaped')), \
                patch.object(runner.os, 'kill', side_effect=AssertionError('numeric signal')):
            with self.assertRaisesRegex(ChildProcessError, 'child already reaped'):
                await owned.wait()
        self.assertIsNone(owned.returncode)
        with self.assertRaisesRegex(runner.ToolError, 'CLEANUP_UNCONFIRMED'):
            owned.release()
        owned.process.kill.assert_not_called()

    def creation_fixture(self, connect, *, wait=None):
        """Real ownership/cleanup code, simulated Popen/pidfd/pipes only."""
        clock = Mock()
        clock.now.return_value = SimpleNamespace(monotonic_us=0, utc_us=0)
        process = Mock(pid=12345, returncode=None)
        for name in ('stdin', 'stdout', 'stderr'):
            stream = getattr(process, name)
            stream.closed = False
            stream.close.side_effect = lambda stream=stream: setattr(stream, 'closed', True)
        process.kill.side_effect = AssertionError('implicit numeric Popen.kill')
        process.terminate.side_effect = AssertionError('implicit numeric Popen.terminate')
        async def exited(owned):
            if owned.creation in (runner._Creation.NOT_STARTED, runner._Creation.NO_CHILD):
                owned.creation = runner._Creation.NO_CHILD
                return None
            if owned.creation != runner._Creation.OWNED:
                raise runner.ToolError(runner.ToolCode.CLEANUP_UNCONFIRMED)
            owned.process.returncode = 0
            owned.creation = runner._Creation.REAPED
            return 0
        self.enterContext(patch.object(runner.Path, 'mkdir'))
        self.enterContext(patch.object(runner, 'open_root', return_value=91))
        self.enterContext(patch.object(runner.ToolRunner, '_lock_fd', return_value=92))
        self.enterContext(patch.object(runner.ToolRunner, 'verify_lifecycle', new=AsyncMock()))
        self.enterContext(patch.object(runner.fcntl, 'flock'))
        self.enterContext(patch.object(runner.os, 'pipe2', return_value=(93, 94)))
        self.closed = self.enterContext(patch.object(runner.os, 'close'))
        self.enterContext(patch.object(runner.os, 'pidfd_open', return_value=95))
        self.enterContext(patch.object(runner.signal, 'getsignal', return_value=signal.SIG_DFL))
        self.spawn = self.enterContext(patch.object(runner.subprocess, 'Popen', return_value=process))
        self.enterContext(patch.object(runner.os, 'kill', side_effect=AssertionError('numeric PID signal')))
        self.enterContext(patch.object(runner.os, 'killpg', side_effect=AssertionError('numeric PGID signal')))
        self.enterContext(patch.object(runner.asyncio, 'create_subprocess_exec',
                                     side_effect=AssertionError('asyncio subprocess transport used')))
        self.enterContext(patch.object(runner._SupervisorProcess, 'connect', new=connect))
        self.enterContext(patch.object(runner._SupervisorProcess, 'wait', new=wait or exited))
        port = runner.ToolRunner(clock, '/unused-fixture')
        prepare_simulated_creator(self, port.creator)
        self.addAsyncCleanup(dispose_simulated_creator, port)
        return port, process

    def operation(self, port, boundary=None):
        return asyncio.create_task(port.run(
            dict(attempt_id='attempt', task_id='task', deadline_at=5_000_000,
                 origin_epoch='epoch', end_monotonic=5_000_000),
            dict(epoch='epoch'), '/unused-snapshot', cancel=asyncio.Event(),
            on_ready=AsyncMock(), boundary=boundary or AsyncMock()))

    async def test_cancel_during_pipe_creation_takes_owned_child_through_cleanup(self):
        entered, cancelled = asyncio.Event(), asyncio.Event()
        async def connect(owned):
            entered.set()
            try:
                await asyncio.Event().wait()
            finally:
                cancelled.set()
        port, process = self.creation_fixture(connect)
        operation = self.operation(port)
        await entered.wait()
        owned = port.active['attempt']
        self.assertIs(owned.process, process)
        operation.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await operation
        self.assertTrue(cancelled.is_set())
        self.assertTrue(owned.pipe_setup.cancelled())
        self.assertEqual(port.active, {})
        self.assertEqual(process.returncode, 0)
        self.assertIn(unittest.mock.call(94), self.closed.call_args_list)
        self.assertIn(unittest.mock.call(95), self.closed.call_args_list)
        process.kill.assert_not_called()

    async def test_creation_completion_and_cancel_same_turn_preserves_ownership(self):
        entered, finish = asyncio.Event(), asyncio.Event()
        async def connect(owned):
            entered.set()
            await finish.wait()
        port, process = self.creation_fixture(connect)
        boundary = AsyncMock()
        operation = self.operation(port, boundary)
        await entered.wait()
        owned = port.active['attempt']
        finish.set()  # Complete setup, then cancel its waiter in the same turn.
        operation.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await operation
        self.assertTrue(owned.pipe_setup.done())
        self.assertEqual(port.active, {})
        boundary.assert_not_awaited()
        process.kill.assert_not_called()

    async def test_repeated_cancel_cannot_abandon_owned_cleanup(self):
        entered, cleaning, release = asyncio.Event(), asyncio.Event(), asyncio.Event()
        async def connect(owned):
            entered.set()
            await asyncio.Event().wait()
        async def wait(owned):
            cleaning.set()
            await release.wait()
            owned.process.returncode = 0
            owned.creation = runner._Creation.REAPED
            return 0
        port, process = self.creation_fixture(connect, wait=wait)
        operation = self.operation(port)
        await entered.wait()
        operation.cancel()
        await cleaning.wait()
        for _ in range(3):
            operation.cancel()
            await asyncio.sleep(0)
            self.assertFalse(operation.done())
            self.assertIn('attempt', port.active)
        release.set()
        with self.assertRaises(asyncio.CancelledError):
            await operation
        self.assertEqual(port.active, {})
        process.kill.assert_not_called()

    async def test_popen_failure_retains_uncertain_creation(self):
        connect = AsyncMock()
        port, process = self.creation_fixture(connect)
        self.spawn.side_effect = OSError('synthetic exec failure')
        with self.assertRaisesRegex(runner.ToolError, 'CLEANUP_UNCONFIRMED'):
            await self.operation(port)
        connect.assert_not_awaited()
        owned = port.active['attempt']
        self.assertEqual(owned.creation, runner._Creation.UNKNOWN)
        self.assertIsNone(owned.process)
        with self.assertRaisesRegex(runner.ToolError, 'CLEANUP_UNCONFIRMED'):
            await port.recover('attempt')
        self.assertIs(port.active['attempt'], owned)
        process.kill.assert_not_called()

    async def test_pipe_setup_failure_cleans_child_without_process_transport(self):
        async def connect(owned):
            raise OSError('synthetic pipe connection failure')
        port, process = self.creation_fixture(connect)
        with self.assertRaisesRegex(OSError, 'pipe connection failure'):
            await self.operation(port)
        self.assertEqual(port.active, {})
        self.assertEqual(process.returncode, 0)
        process.kill.assert_not_called()

    async def test_unsafe_sigchld_disposition_refuses_before_popen(self):
        connect = AsyncMock()
        port, process = self.creation_fixture(connect)
        with patch.object(runner.signal, 'getsignal', return_value=signal.SIG_IGN):
            with self.assertRaisesRegex(runner.ToolError, 'CLEANUP_UNCONFIRMED'):
                await self.operation(port)
        self.spawn.assert_not_called()
        connect.assert_not_awaited()
        self.assertEqual(port.active, {})
        process.kill.assert_not_called()

    async def test_pidfd_acquisition_failure_retains_child_without_signal_fallback(self):
        connect = AsyncMock()
        port, process = self.creation_fixture(connect)
        # Exercise the real wait() refusal when no pidfd could be acquired.
        with patch.object(runner.os, 'pidfd_open', side_effect=PermissionError('pidfd refused')), \
                patch.object(runner._SupervisorProcess, 'wait', new=self.real_wait):
            with self.assertRaisesRegex(runner.ToolError, 'CLEANUP_UNCONFIRMED'):
                await self.operation(port)
        self.assertIs(port.active['attempt'].process, process)
        self.assertIsNone(process.returncode)
        connect.assert_not_awaited()
        process.kill.assert_not_called()

    real_wait = staticmethod(runner._SupervisorProcess.wait)

    async def test_cancelled_creation_with_unconfirmed_exit_retains_owner(self):
        entered = asyncio.Event()
        async def connect(owned):
            entered.set()
            await asyncio.Event().wait()
        async def wait(owned):
            raise asyncio.TimeoutError
        port, process = self.creation_fixture(connect, wait=wait)
        operation = self.operation(port)
        await entered.wait()
        operation.cancel()
        with self.assertRaisesRegex(runner.ToolError, 'CLEANUP_UNCONFIRMED'):
            await operation
        self.assertIs(port.active['attempt'].process, process)
        process.kill.assert_not_called()

    async def test_supervisor_wait_timeout_refuses_numeric_signal_fallback(self):
        # The exact run() finally path is exercised without any real descriptors
        # or subprocess. Lack of exit proof must preserve active ownership.
        for interruption in (asyncio.TimeoutError, asyncio.CancelledError):
            with self.subTest(interruption=interruption.__name__):
                async def connect(owned):
                    return None
                async def wait(owned):
                    raise asyncio.TimeoutError
                port, process = self.creation_fixture(connect, wait=wait)
                async def boundary(*args):
                    raise interruption
                with self.assertRaisesRegex(runner.ToolError, 'CLEANUP_UNCONFIRMED'):
                    await self.operation(port, boundary)
                self.assertIs(port.active['attempt'].process, process)
                self.assertIn(unittest.mock.call(94), self.closed.call_args_list)
                process.kill.assert_not_called()
                process.terminate.assert_not_called()


class RunnerOwnershipTests(unittest.IsolatedAsyncioTestCase):
    """Local ownership recovery; synthetic processes, never any system signal."""
    async def asyncSetUp(self):
        self.events = []
        self.enterContext(patch.object(runner.Path, 'mkdir'))
        self.port = runner.ToolRunner(Mock(), '/unused-fixture')
        self.close = self.enterContext(patch.object(runner.os, 'close',
            side_effect=lambda fd: self.events.append(('fd-closed', fd))))
        for name in ('kill', 'killpg', 'pidfd_open'):
            self.enterContext(patch.object(runner.os, name,
                side_effect=AssertionError('recovery must not signal or acquire a PID')))
        self.enterContext(patch.object(runner.subprocess, 'Popen',
            side_effect=AssertionError('recovery must not create a child')))
        async def verified(key, *, owner=None):
            owned = self.port.active.get(key)
            if owned is not None:
                self.assertTrue(all(p.state == 'closed' for p in owned.pipes.values()))
                self.assertIn(owned.creation, (runner._Creation.NO_CHILD, runner._Creation.REAPED))
            self.events.append('verified')
        self.verify = self.enterContext(patch.object(self.port, 'verify_lifecycle', side_effect=verified))

    def owner(self, creation=runner._Creation.REAPED, *, root_fd=None):
        owned = runner._SupervisorProcess()
        if root_fd is not None:
            owned.own_fd('root', root_fd)
        owned.creation = creation
        owned.cleanup_allowed = True
        if creation == runner._Creation.REAPED:
            owned.process = Mock(pid=12345, returncode=0)
            owned.pidfd, owned.pidfd_state = 95, 'open'
            published_process_fixture(owned)
        elif creation == runner._Creation.UNKNOWN:
            token = owned.record.submit()
            owned.record.begin(token)
            owned.record.publish(token, exception=OSError('unknown creation'))
        self.port.active['attempt'] = owned
        return owned

    def pipe(self, owned, name='stdout'):
        stream = Mock(closed=False)
        def closed():
            self.events.append(('pipe-closed', name))
            stream.closed = True
        stream.close.side_effect = closed
        pipe = runner._OwnedPipe(name, stream)
        owned.pipes[name] = pipe
        return pipe

    def transport(self, factory, pipe, *, delayed=False):
        protocol = factory()
        transport = Mock()
        transport.get_extra_info.return_value = None
        transport.is_closing.return_value = False
        def close():
            transport.is_closing.return_value = True
            self.events.append(('close-request', pipe.name))
            if not delayed:
                pipe.close()
        transport.close.side_effect = close
        transport.abort.side_effect = close
        protocol.connection_made(transport)
        return transport, protocol

    async def test_unknown_creation_recovery_never_claims_no_child(self):
        owned = self.owner(runner._Creation.UNKNOWN, root_fd=91)
        for _ in range(2):
            with self.assertRaisesRegex(runner.ToolError, 'CLEANUP_UNCONFIRMED'):
                await self.port.recover('attempt')
            self.assertIs(self.port.active['attempt'], owned)
            self.assertEqual(owned.creation, runner._Creation.UNKNOWN)
        self.assertEqual(owned.fds['root'].state, 'closed')
        self.assertEqual(self.events, [('fd-closed', 91)])
        self.verify.assert_not_awaited()

    async def test_no_child_requires_creation_not_started(self):
        owned = self.owner(runner._Creation.NOT_STARTED)
        self.assertIsNone(await owned.wait())
        self.assertEqual(owned.creation, runner._Creation.NO_CHILD)
        await self.port.recover('attempt')
        self.assertEqual(self.events, ['verified'])
        self.assertEqual(self.port.active, {})

    async def test_reaped_process_waits_for_actual_pipe_close(self):
        owned = self.owner()
        pipe = self.pipe(owned)
        requested = asyncio.Event()
        transport = Mock()
        transport.close.side_effect = lambda: (self.events.append('close-request'), requested.set())
        pipe.attach(transport)
        operation = asyncio.create_task(self.port.recover('attempt'))
        await requested.wait()
        self.assertEqual(owned.creation, runner._Creation.REAPED)
        self.assertEqual(pipe.state, 'closing')
        self.assertFalse(pipe.closed.done())
        self.assertIs(self.port.active['attempt'], owned)
        self.assertEqual(owned.pidfd_state, 'open')
        self.verify.assert_not_awaited()
        pipe.close()  # Transport's delayed physical file close, after connection_lost.
        await operation
        self.assertEqual(self.events, ['close-request', ('pipe-closed', 'stdout'),
                                       'verified', ('fd-closed', 95)])
        self.assertEqual(owned.pidfd_state, 'closed')
        self.assertEqual(self.port.active, {})

    async def test_late_close_after_timeout_can_be_recovered(self):
        owned = self.owner()
        pipe = self.pipe(owned)
        pipe.attach(Mock())  # close() does not deliver the physical close yet.
        with self.assertRaisesRegex(runner.ToolError, 'CLEANUP_UNCONFIRMED'):
            await self.port.recover('attempt')
        self.assertFalse(pipe.closed.cancelled())
        self.assertEqual(owned.pidfd_state, 'open')
        self.assertIs(self.port.active['attempt'], owned)
        pipe.close()
        await self.port.recover('attempt')
        self.assertEqual(self.port.active, {})
        self.assertEqual(self.events, [('pipe-closed', 'stdout'), 'verified', ('fd-closed', 95)])

    async def test_partial_connection_failure_retains_transport_before_return(self):
        owned = self.owner()
        for name in ('stdin', 'stdout', 'stderr'):
            self.pipe(owned, name)
        loop = asyncio.get_running_loop()
        async def write(factory, pipe):
            return self.transport(factory, pipe)
        async def read(factory, pipe):
            self.transport(factory, pipe, delayed=True)
            raise OSError('connection failed after transport ownership transfer')
        with patch.object(loop, 'connect_write_pipe', side_effect=write), \
                patch.object(loop, 'connect_read_pipe', side_effect=read):
            with self.assertRaisesRegex(OSError, 'ownership transfer'):
                await owned.connect()
        self.assertIsNotNone(owned.pipes['stdout'].transport)
        self.assertEqual(owned.pipes['stdout'].state, 'transport')
        self.assertEqual(owned.pipes['stderr'].state, 'raw')
        requested = asyncio.Event()
        owned.pipes['stdout'].transport.close.side_effect = requested.set
        operation = asyncio.create_task(self.port.recover('attempt'))
        await requested.wait()
        self.assertIs(self.port.active['attempt'], owned)
        self.assertEqual(owned.pipes['stdin'].state, 'closed')
        self.assertEqual(owned.pipes['stderr'].state, 'closed')
        owned.pipes['stdout'].close()
        await operation
        self.assertEqual(self.port.active, {})
        self.assertLess(self.events.index(('pipe-closed', 'stdout')), self.events.index('verified'))

    async def test_connection_failure_before_notification_keeps_owner_until_late_attach(self):
        owned = self.owner()
        for name in ('stdin', 'stdout', 'stderr'):
            self.pipe(owned, name)
        loop = asyncio.get_running_loop()
        pending = []
        async def read(factory, pipe):
            pending.append((factory, pipe))
            raise OSError('connection ownership not yet reported')
        async def write(factory, pipe):
            return self.transport(factory, pipe)
        with patch.object(loop, 'connect_write_pipe', side_effect=write), \
                patch.object(loop, 'connect_read_pipe', side_effect=read):
            with self.assertRaisesRegex(OSError, 'not yet reported'):
                await owned.connect()
        with self.assertRaisesRegex(runner.ToolError, 'CLEANUP_UNCONFIRMED'):
            await self.port.recover('attempt')
        self.assertIs(self.port.active['attempt'], owned)
        self.assertEqual(owned.pipes['stdout'].state, 'connecting')
        self.assertTrue(owned.pipes['stdout'].close_requested)
        self.transport(*pending[0])  # Late connection_made must honor pending close.
        await self.port.recover('attempt')
        self.assertEqual(self.port.active, {})
        self.assertEqual(owned.pipes['stdout'].state, 'closed')

    async def test_recovery_failure_then_success_and_repeat_do_not_release_twice(self):
        owned = self.owner()
        self.pipe(owned)
        self.verify.side_effect = [runner.ToolError(runner.ToolCode.CLEANUP_UNCONFIRMED), None]
        with self.assertRaisesRegex(runner.ToolError, 'CLEANUP_UNCONFIRMED'):
            await self.port.recover('attempt')
        self.assertIs(self.port.active['attempt'], owned)
        self.assertEqual(owned.pipes['stdout'].state, 'closed')
        self.assertEqual(owned.pidfd_state, 'open')
        await self.port.recover('attempt')
        events = list(self.events)
        await self.port.recover('attempt')
        self.assertEqual(self.events, events)
        self.assertEqual(events, [('pipe-closed', 'stdout'), ('fd-closed', 95)])

    async def test_concurrent_recovery_and_cancel_share_owned_cleanup(self):
        owned = self.owner()
        self.pipe(owned)
        entered, finish = asyncio.Event(), asyncio.Event()
        async def verified(key, *, owner=None):
            self.events.append('verify-enter')
            entered.set()
            await finish.wait()
            self.events.append('verify-finished')
        self.verify.side_effect = verified
        first = asyncio.create_task(self.port.recover('attempt'))
        second = asyncio.create_task(self.port.recover('attempt'))
        await entered.wait()
        cleanup = owned.cleanup_task
        first.cancel()
        self.assertFalse(cleanup.cancelled())
        self.assertIs(self.port.active['attempt'], owned)
        finish.set()
        with self.assertRaises(asyncio.CancelledError):
            await first
        await second
        self.assertIs(owned.cleanup_task, cleanup)
        self.assertEqual(self.events, [('pipe-closed', 'stdout'), 'verify-enter',
                                       'verify-finished', ('fd-closed', 95)])
        self.assertEqual(self.port.active, {})

    async def test_failed_fd_close_never_retries_reused_number(self):
        owned = self.owner(runner._Creation.NO_CHILD)
        owned.own_fd('root', 91)
        self.close.side_effect = OSError('ambiguous close')
        for _ in range(2):
            with self.assertRaisesRegex(runner.ToolError, 'CLEANUP_UNCONFIRMED'):
                await self.port.recover('attempt')
        self.assertEqual(owned.fds['root'].state, 'unknown')
        self.assertIs(self.port.active['attempt'], owned)
        self.close.assert_called_once_with(91)

    async def test_pidfd_reap_failure_recovery_never_invents_success(self):
        owned = self.owner(runner._Creation.OWNED)
        owned.process = Mock(pid=12345, returncode=None)
        owned.pidfd, owned.pidfd_state = 95, 'open'
        published_process_fixture(owned)
        self.pipe(owned)
        loop = asyncio.get_running_loop()
        with patch.object(loop, 'add_reader', side_effect=lambda fd, callback: callback()), \
                patch.object(loop, 'remove_reader'), \
                patch.object(runner.os, 'waitid', side_effect=ChildProcessError('lost child')) as reap:
            for _ in range(2):
                with self.assertRaisesRegex(runner.ToolError, 'CLEANUP_UNCONFIRMED'):
                    await self.port.recover('attempt')
                self.assertIs(self.port.active['attempt'], owned)
                self.assertIsNone(owned.returncode)
                self.assertEqual(owned.pidfd_state, 'open')
            reap.assert_called_once_with(runner.os.P_PIDFD, 95, runner.os.WEXITED)
        self.assertEqual(self.events, [('pipe-closed', 'stdout')])

    async def test_late_pidfd_reap_after_timeout_is_recovered_once(self):
        owned = self.owner(runner._Creation.OWNED)
        owned.process = Mock(pid=12345, returncode=None)
        owned.pidfd, owned.pidfd_state = 95, 'open'
        published_process_fixture(owned)
        self.pipe(owned)
        callbacks = []
        loop = asyncio.get_running_loop()
        with patch.object(loop, 'add_reader', side_effect=lambda fd, cb: callbacks.append(cb)), \
                patch.object(loop, 'remove_reader'), \
                patch.object(runner.os, 'waitid', return_value=SimpleNamespace(
                    si_pid=12345, si_code=runner.os.CLD_EXITED, si_status=0)) as reap:
            with self.assertRaisesRegex(runner.ToolError, 'CLEANUP_UNCONFIRMED'):
                await self.port.recover('attempt')
            self.assertIs(self.port.active['attempt'], owned)
            self.assertEqual(owned.creation, runner._Creation.OWNED)
            self.assertFalse(owned.exit_future.cancelled())
            self.assertTrue(owned.pidfd_reader)
            reap.assert_not_called()
            callbacks[0]()
            self.assertEqual(owned.creation, runner._Creation.REAPED)
            self.assertFalse(owned.pidfd_reader)
            self.assertEqual(owned.pidfd_state, 'open')
            await self.port.recover('attempt')
            reap.assert_called_once_with(runner.os.P_PIDFD, 95, runner.os.WEXITED)
        self.assertEqual(self.events, [('pipe-closed', 'stdout'), 'verified', ('fd-closed', 95)])
        self.assertEqual(self.port.active, {})

    async def test_pidfd_close_failure_does_not_release_or_retry_number(self):
        owned = self.owner()
        self.close.side_effect = OSError('pidfd close uncertain')
        for _ in range(2):
            with self.assertRaises((OSError, runner.ToolError)):
                await self.port.recover('attempt')
            self.assertIs(self.port.active['attempt'], owned)
            self.assertEqual(owned.creation, runner._Creation.REAPED)
            self.assertEqual(owned.pidfd_state, 'unknown')
        self.close.assert_called_once_with(95)

    async def test_lifecycle_proof_fd_close_failure_remains_owned(self):
        owned = self.owner()
        def close(fd):
            self.events.append(('close-attempt', fd))
            if fd == 96:
                raise OSError('proof descriptor close uncertain')
        self.close.side_effect = close
        with patch.object(self.port, 'verify_lifecycle',
                new=runner.ToolRunner.verify_lifecycle.__get__(self.port)), \
                patch.object(self.port, '_lock_fd', return_value=96), \
                patch.object(runner.fcntl, 'flock'):
            for _ in range(2):
                with self.assertRaisesRegex(runner.ToolError, 'CLEANUP_UNCONFIRMED'):
                    await self.port.recover('attempt')
                self.assertIs(self.port.active['attempt'], owned)
                self.assertEqual(owned.fds['verification'].state, 'unknown')
                self.assertEqual(owned.pidfd_state, 'open')
        self.assertEqual(self.events, [('close-attempt', 96)])

    async def test_real_generic_pipe_confirms_file_close_after_connection_lost(self):
        # Only anonymous pipes created here; no subprocess or external path.
        for name, closing in (('stdout', False), ('stdin', False), ('stdin', True)):
            with self.subTest(pipe=name, already_closing=closing):
                read_fd, write_fd = runner.os.pipe2(runner.os.O_CLOEXEC)
                with runner.os.fdopen(read_fd, 'rb', buffering=0) as read, \
                        runner.os.fdopen(write_fd, 'wb', buffering=0) as write:
                    source = read if name == 'stdout' else write
                    pipe = runner._OwnedPipe(name, source)
                    reader = asyncio.StreamReader() if name == 'stdout' else None
                    events = []
                    class Protocol(runner._PipeProtocol):
                        def connection_lost(self, exc):
                            events.append(('connection-lost', source.closed, pipe.closed.done()))
                            super().connection_lost(exc)
                    loop = asyncio.get_running_loop()
                    protocol = Protocol(reader, pipe, loop)
                    pipe.state = 'connecting'
                    connect = loop.connect_read_pipe if name == 'stdout' else loop.connect_write_pipe
                    await connect(lambda: protocol, pipe)
                    errors = []
                    handler = loop.get_exception_handler()
                    loop.set_exception_handler(lambda loop, context: errors.append(context))
                    try:
                        if closing:
                            pipe.transport.close()  # connection_lost queued, physical FD still open.
                        pipe.request_close()
                        self.assertFalse(pipe.closed.done())
                        await asyncio.wait_for(asyncio.shield(pipe.closed), 1)
                    finally:
                        loop.set_exception_handler(handler)
                    self.assertEqual(errors, [])
                    self.assertEqual(events, [('connection-lost', False, False)])
                    self.assertTrue(source.closed)
                    self.assertEqual(pipe.state, 'closed')

    async def test_recovery_refuses_owner_still_in_use(self):
        owned = self.owner()
        owned.cleanup_allowed = False
        with self.assertRaisesRegex(runner.ToolError, 'CLEANUP_UNCONFIRMED'):
            await self.port.recover('attempt')
        self.assertEqual(owned.pidfd_state, 'open')
        self.assertEqual(self.events, [])

    async def test_creation_lease_blocks_recovery_until_thread_publication(self):
        owned = runner._SupervisorProcess()
        owned.own_fd('root', 91)
        owned.own_fd('lifeline-write', 94)
        owned.own_fd('lifeline-read', 93)
        owned.own_fd('lifecycle', 92)
        token = owned.record.submit()
        owned.record.begin(token)
        owned.creation = runner._Creation.CREATING
        owned.cleanup_allowed = True
        self.port.active['attempt'] = owned
        thread_interleaving(self, owned.record.abandon,
            lambda: self.assertRaises(runner.ToolError, owned.close_fds))
        with self.assertRaisesRegex(runner.ToolError, 'CLEANUP_UNCONFIRMED'):
            await self.port.recover('attempt')
        self.assertEqual(self.events, [])
        self.assertTrue(owned.record.snapshot()['lease_active'])
        self.assertTrue(all(fd.state == 'open' for fd in owned.fds.values()))
        process = Mock(pid=12345, returncode=None, stdin=None, stdout=None, stderr=None)
        def publish():
            owned.record.created(token, process)
            owned.record.publish(token, pidfd=95)
        thread_interleaving(self, publish, owned.record.abandon)
        self.assertFalse(owned.record.snapshot()['acknowledged'])
        self.assertIsNone(owned.process)
        loop = asyncio.get_running_loop()
        with patch.object(loop, 'add_reader', side_effect=lambda fd, cb: cb()), \
                patch.object(loop, 'remove_reader'), \
                patch.object(runner.os, 'waitid', return_value=SimpleNamespace(
                    si_pid=12345, si_code=runner.os.CLD_EXITED, si_status=0)) as reap:
            await self.port.recover('attempt')
        reap.assert_called_once_with(runner.os.P_PIDFD, 95, runner.os.WEXITED)
        self.assertEqual(self.port.active, {})
        self.assertTrue(owned.record.snapshot()['unregistered'])
        self.assertEqual(self.events, [('fd-closed', 91), ('fd-closed', 94),
            ('fd-closed', 93), ('fd-closed', 92), 'verified', ('fd-closed', 95)])

    async def test_concurrent_recovery_then_late_thread_publication_has_one_cleaner(self):
        owned = runner._SupervisorProcess()
        token = owned.record.submit()
        owned.record.begin(token)
        owned.cleanup_allowed = True
        self.port.active['attempt'] = owned
        go = threading.Event()
        published = threading.Event()
        errors = []
        process = Mock(pid=12345, returncode=None, stdin=None, stdout=None, stderr=None)
        def publisher():
            try:
                if not go.wait(3):
                    raise AssertionError('publication was not released')
                owned.record.created(token, process)
                owned.record.publish(token, pidfd=95)
                published.set()
            except BaseException as exc:
                errors.append(exc)
        thread = threading.Thread(target=publisher)
        thread.start()
        try:
            failures = await asyncio.gather(self.port.recover('attempt'), self.port.recover('attempt'),
                                            return_exceptions=True)
            self.assertTrue(all(isinstance(error, runner.ToolError) for error in failures))
            self.assertIs(self.port.active['attempt'], owned)
            self.assertFalse(owned.record.snapshot()['acknowledged'])
        finally:
            go.set()
            thread.join(3)
        self.assertFalse(thread.is_alive())
        self.assertEqual(errors, [])
        self.assertTrue(published.is_set())
        loop = asyncio.get_running_loop()
        with patch.object(loop, 'add_reader', side_effect=lambda fd, cb: cb()), \
                patch.object(loop, 'remove_reader'), \
                patch.object(runner.os, 'waitid', return_value=SimpleNamespace(
                    si_pid=12345, si_code=runner.os.CLD_EXITED, si_status=0)) as reap:
            await asyncio.gather(self.port.recover('attempt'), self.port.recover('attempt'))
        self.assertEqual(self.events, ['verified', ('fd-closed', 95)])
        reap.assert_called_once_with(runner.os.P_PIDFD, 95, runner.os.WEXITED)
        self.assertTrue(owned.record.snapshot()['unregistered'])

    async def test_notification_failure_or_closed_loop_allows_explicit_local_recovery(self):
        for status in ('failed', 'loop-closed'):
            with self.subTest(notification=status):
                owned = runner._SupervisorProcess()
                token = owned.record.submit()
                owned.record.begin(token)
                owned.cleanup_allowed = True
                self.port.active['attempt'] = owned
                process = Mock(pid=12345, returncode=None, stdin=None, stdout=None, stderr=None)
                def publish():
                    owned.record.created(token, process)
                    owned.record.publish(token, pidfd=95)
                    owned.record.notify(status, RuntimeError(status))
                thread_interleaving(self, publish, owned.record.abandon)
                self.assertIsNone(owned.process)
                self.assertEqual(owned.record.snapshot()['ownership'], runner._Ownership.RETAINED)
                loop = asyncio.get_running_loop()
                with patch.object(loop, 'add_reader', side_effect=lambda fd, cb: cb()), \
                        patch.object(loop, 'remove_reader'), \
                        patch.object(runner.os, 'waitid', return_value=SimpleNamespace(
                            si_pid=12345, si_code=runner.os.CLD_EXITED, si_status=0)):
                    await self.port.recover('attempt')
                self.assertEqual(self.port.active, {})
                self.assertTrue(owned.record.snapshot()['acknowledged'])
                self.assertTrue(owned.record.snapshot()['unregistered'])

    async def test_unknown_creation_blocks_new_attempt_before_any_resource_acquisition(self):
        owned = self.owner(runner._Creation.UNKNOWN)
        with self.assertRaisesRegex(runner.ToolError, 'CLEANUP_UNCONFIRMED'):
            await self.port.run(dict(attempt_id='different-attempt'), {}, '/unused-fixture',
                cancel=asyncio.Event(), on_ready=AsyncMock(), boundary=AsyncMock())
        self.assertIs(self.port.active['attempt'], owned)
        self.assertEqual(self.events, [])

    async def test_service_cleanup_recovers_owner_before_marking_durable_cleanup(self):
        owned = self.owner()
        self.pipe(owned)
        service = object.__new__(ToolService)
        service.runner = self.port
        row = dict(attempt_id='attempt', cleanup_state='pending', identity_json=None)
        def marked(*args, **kwargs):
            self.assertEqual(self.port.active, {})
            self.assertEqual(owned.pidfd_state, 'closed')
            self.events.append('marked-recovered')
        service.repo = SimpleNamespace(processes=lambda *args: [row], mark_recovered=marked)
        io = SimpleNamespace(call=AsyncMock(side_effect=lambda fn, *args, **kw: fn(*args, **kw)))
        self.enterContext(patch.object(self.port, 'old_cleanup', new=AsyncMock()))
        await service.cleanup_task('task', 'project', io=io)
        self.assertEqual(self.events[-1], 'marked-recovered')
        self.assertLess(self.events.index(('fd-closed', 95)), self.events.index('marked-recovered'))

    async def test_service_cleanup_failure_does_not_mark_recovered(self):
        self.owner(runner._Creation.UNKNOWN)
        service = object.__new__(ToolService)
        service.runner = self.port
        row = dict(attempt_id='attempt', cleanup_state='pending', identity_json=None)
        marked = Mock()
        service.repo = SimpleNamespace(processes=lambda *args: [row], mark_recovered=marked)
        io = SimpleNamespace(call=AsyncMock(side_effect=lambda fn, *args, **kw: fn(*args, **kw)))
        with self.assertRaisesRegex(runner.ToolError, 'CLEANUP_UNCONFIRMED'):
            await service.cleanup_task('task', 'project', io=io)
        marked.assert_not_called()
        self.assertIn('attempt', self.port.active)

    def engine(self):
        engine = object.__new__(RuntimeEngine)
        engine._require_prepared = Mock()  # Focused shutdown fixture has no startup resources.
        engine.state = 'ready'
        engine._stop = asyncio.Event()
        engine._runs, engine._pending_report_controls = {}, {}
        engine.tools = SimpleNamespace(runner=self.port)
        engine.repo = SimpleNamespace(db=database_lifecycle_double(engine))
        engine.gateway = SimpleNamespace(adapter=SimpleNamespace(aclose=AsyncMock(
            side_effect=lambda: self.events.append('adapter-closed'))))
        engine.session = SimpleNamespace(aclose=AsyncMock(
            side_effect=lambda: self.events.append('session-closed')))
        engine._io_issuer = object()  # Focused facade double has no IO authority.
        engine.io = SimpleNamespace(scope=lambda *a, **kw: nullcontext(), stop_accepting=Mock(),
            aclose=AsyncMock(side_effect=lambda: self.events.append('io-closed')))
        return engine

    async def test_engine_shutdown_with_unknown_owner_stays_unhealthy(self):
        owned = self.owner(runner._Creation.UNKNOWN)
        engine = self.engine()
        with self.assertRaisesRegex(runner.ToolError, 'CLEANUP_UNCONFIRMED'):
            await engine.shutdown()
        self.assertEqual(engine.state, 'unhealthy')
        self.assertIs(engine.repo.db._runtime_engine, engine)
        self.assertIs(self.port.active['attempt'], owned)
        self.assertEqual(self.events, [])

    async def test_engine_shutdown_recovers_owner_before_closed(self):
        self.owner()
        engine = self.engine()
        await engine.shutdown()
        self.assertEqual(engine.state, 'closed')
        self.assertIsNone(engine.repo.db._runtime_engine)
        self.assertEqual(self.port.active, {})
        self.assertEqual(self.events, ['verified', ('fd-closed', 95),
                                       'adapter-closed', 'session-closed', 'io-closed'])

    async def test_engine_shutdown_rejects_owner_appearing_during_resource_hooks(self):
        engine = self.engine()
        engine.gateway.adapter.aclose.side_effect = lambda: self.owner(runner._Creation.UNKNOWN)
        with self.assertRaisesRegex(runner.ToolError, 'CLEANUP_UNCONFIRMED'):
            await engine.shutdown()
        self.assertEqual(engine.state, 'unhealthy')
        self.assertIs(engine.repo.db._runtime_engine, engine)
        self.assertIn('attempt', self.port.active)

    async def test_engine_shutdown_prevents_run_admission_after_snapshot(self):
        engine = self.engine()
        entered, finish = asyncio.Event(), asyncio.Event()
        async def snapshot(*args):
            entered.set()
            await finish.wait()
            return {'checkpoint': None}
        engine._snapshot = snapshot
        operation = asyncio.create_task(engine.run('task', 'project'))
        await entered.wait()
        closing = asyncio.create_task(engine.shutdown())
        await asyncio.sleep(0)
        self.assertFalse(closing.done())
        finish.set()
        with self.assertRaisesRegex(InvalidState, 'Runtime is not ready'):
            await operation
        await closing
        self.assertEqual(engine.state, 'closed')
        self.assertEqual(engine._runs, {})
        self.assertEqual(self.port.active, {})


class RuntimeIsolationTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        """Keep Runtime/service validation real; simulate OS tool creation.

        This class formerly reached real supervisor startup. The present
        acceptance authorizes only simulated children: preserve runner JSON,
        dispatch, source validation, ownership/reap and Engine paths with a
        labelled fake process/pipe boundary. No worker code or limits run here.
        """
        from agent_task_platform.tools.observations import read_observation
        from agent_task_platform.tools.snapshots import read_raw
        processes, handles = {}, {}
        self.tool_simulations = processes
        original_close = runner.os.close
        original_run = runner.ToolRunner.run
        loop = asyncio.get_running_loop()
        add_reader, remove_reader = loop.add_reader, loop.remove_reader
        def create(argv, **kwargs):
            pid = 900000 + len(processes)
            proc = SimpleNamespace(pid=pid, returncode=None)
            root = runner.os.dup(int(argv[4]))
            state = dict(root=root, nonce=argv[7], proc=proc, request=None, result=None)
            processes[pid] = state
            def close_root():
                if state['root'] is not None:
                    original_close(state['root'])
                    state['root'] = None
            for name in ('stdin', 'stdout', 'stderr'):
                stream = Mock(closed=False)
                def close(stream=stream):
                    stream.closed = True
                    close_root()
                stream.close.side_effect = close
                setattr(proc, name, stream)
            self.addCleanup(close_root)
            return proc
        def pidfd(pid, flags):
            handle = 990000 + len(handles)
            handles[handle] = pid
            return handle
        def close(fd):
            if fd not in handles:
                original_close(fd)
        def add(fd, cb, *args):
            if fd in handles:
                loop.call_soon(cb, *args)
            else:
                add_reader(fd, cb, *args)
        def remove(fd):
            return True if fd in handles else remove_reader(fd)
        def waitid(kind, fd, flags):
            self.assertEqual((kind, flags), (runner.os.P_PIDFD, runner.os.WEXITED))
            return SimpleNamespace(si_pid=handles[fd], si_code=runner.os.CLD_EXITED, si_status=0)
        def identity(pid):
            return dict(pid=pid, start='synthetic', boot='synthetic')
        def alive(expected):
            state = processes.get(expected['pid'])
            return state is not None and state['proc'].returncode is None
        async def connect(owned):
            state = processes[owned.pid]
            def write(data):
                if data == b'G':
                    request = state['request']
                    raw = read_raw(state['root'], request['path'], expected=request['entry'])
                    state['result'] = read_observation(request['tool_name'], request['args'], raw, request['entry'])
                else:
                    state['request'] = json.loads(data.decode())
            owned.stdin = SimpleNamespace(write=write, drain=AsyncMock())
            received = []
            async def readline():
                if not received:
                    received.append('ready')
                    value = dict(kind='ready', nonce=state['nonce'], supervisor=identity(owned.pid),
                                 worker=identity(owned.pid), pgid=owned.pid)
                else:
                    self.assertIsNotNone(state['result'])
                    value = dict(kind='result', nonce=state['nonce'], clean=True,
                                 error_code=None, body=json.dumps(state['result']))
                return json.dumps(value).encode() + b'\n'
            owned.stdout = SimpleNamespace(readline=readline)
        async def run(port, *args, **kwargs):
            if port.creator.thread is None:
                prepare_simulated_creator(self, port.creator)
            return await original_run(port, *args, **kwargs)
        for target, name, replacement in (
                (runner.subprocess, 'Popen', create), (runner.os, 'pidfd_open', pidfd),
                (runner.os, 'close', close), (runner.os, 'waitid', waitid),
                (loop, 'add_reader', add), (loop, 'remove_reader', remove),
                (runner, 'identity', identity), (runner, 'alive', alive),
                (runner, 'active_group', lambda pgid: False),
                (runner._SupervisorProcess, 'connect', connect), (runner.ToolRunner, 'run', run)):
            self.enterContext(patch.object(target, name, new=replacement))
        for name in ('kill', 'killpg'):
            self.enterContext(patch.object(runner.os, name, side_effect=AssertionError('real signal')))

    def control(self, *, opted=True, cleanup=True):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        def initialize():
            control = ReportControl(tmp.name, manual=False, isolation_policy=POLICY if opted else None)
            control.engine.prepare()
            return control
        control = host_initialize(self, initialize)
        if cleanup:
            self.addAsyncCleanup(control.close_loop)
        return control

    def double(self, control, *, begin_failure=False, cleanup_failure=False):
        adapter = IsolatedFakeModel(())
        host_initialize(self, adapter.session.prepare)
        self.addAsyncCleanup(adapter.session.aclose)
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
        control.engine.bind_session(adapter.session)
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
        await c.engine.start()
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
            async def supervise():
                async with c.engine.io.scope(c.task, 'p', issuer=c.engine._io_issuer, role='control'):
                    await c.engine._supervise(c.task, 'p', cancel, done)
            operation = asyncio.create_task(supervise())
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
        host_initialize(self, c.engine.session.prepare)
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
        c.db = host_initialize(self, lambda: Database(c.db.path, clock=c.clock))
        c.repo = RuntimeRepository(c.db)
        c.gateway = ModelGateway(c.repo.budget, c.fake, c.profile, c.counter, c.clock)
        c.engine = RuntimeEngine(c.repo, c.gateway)
        adapter = self.double(c)
        host_initialize(self, c.engine.prepare)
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
        entered, release = asyncio.Event(), asyncio.Event()
        async def boundary(name, task):
            if name == 'before_prepare':
                entered.set()
                await release.wait()
        c.engine._boundary_hook = boundary
        operation = asyncio.create_task(c.run())
        try:
            await asyncio.wait_for(entered.wait(), 3)
            with self.assertRaisesRegex(IsolationError, 'ACCEPTED_REPORT_REQUIRED'):
                await c.engine.evaluate_isolated(c.task, 'p')
        finally:
            release.set()
            await operation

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
        await c.engine.start()
        async with c.engine.io.scope(c.task, 'p', issuer=c.engine._io_issuer):
            with self.assertRaises(Conflict):
                await c.engine.io.call(c.repo.attach, 'changed-isolation', c.task, 'p', expected_version=c.repo.tasks.get(c.task, 'p').version,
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
