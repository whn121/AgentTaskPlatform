"""Async parent port for the fixed supervisor. Bounded IPC, explicit cleanup."""
import asyncio
from collections import deque
from concurrent.futures import Future, InvalidStateError
from dataclasses import dataclass
from enum import Enum
import fcntl
import os
from pathlib import Path
import signal
import subprocess
import sys
import threading
import time
from uuid import uuid4

from .contracts import ToolCode, ToolError
from .observations import failure
from .process_identity import identity, alive
from .snapshots import open_root
from ..domain.types import canonical_json
from ..runtime.decisions import strict_json, DecisionError


async def _join_owned(operation):
    """Finish owned cleanup despite repeated caller cancellation.

    Cleanup failure takes precedence over cancellation: never imply a released
    execution slot when the child exit is unconfirmed.
    """
    cancelled = False
    while not operation.done():
        try:
            await asyncio.shield(operation)
        except asyncio.CancelledError:
            cancelled = True
    result = operation.result()
    if cancelled:
        raise asyncio.CancelledError
    return result


class _Creation(Enum):
    NOT_STARTED = 'not-started'
    CREATING = 'creating'
    OWNED = 'owned'
    NO_CHILD = 'no-child'
    REAPED = 'reaped'
    UNKNOWN = 'unknown'


class _CreationStage(Enum):
    NOT_STARTED = 'not-started'
    QUEUED = 'queued'
    CREATING = 'creating'
    PUBLISHED = 'published'
    NO_CHILD = 'no-child'
    UNKNOWN = 'unknown'


class _Ownership(Enum):
    CREATOR = 'creator'
    HANDOFF_PENDING = 'handoff-pending'
    LOOP = 'loop'
    RETAINED = 'retained'


class _Dispatch(Enum):
    PENDING = 'pending'
    ABANDONED = 'abandoned-before-authorization'
    AUTHORIZED = 'authorized'


class _CreationRecord:
    """Thread-safe creation evidence, independent of asyncio and notifications.

    The record always owns the result. A unique claim transfers permission to
    operate it, not its lifetime. Only explicit acknowledgement admits cleanup.
    Future callbacks, Popen, FD close and asyncio operations run outside _lock.
    This protocol does not start a thread or make asyncio objects thread-safe.
    """
    def __init__(self):
        self._lock = threading.Lock()
        self._stage = _CreationStage.NOT_STARTED
        self._ownership = _Ownership.CREATOR
        self._submission_id = None
        self._future = None
        self._abandoned = False
        self._dispatch = _Dispatch.PENDING
        self._stop_requested = False
        self._result = None
        self._exception = None
        self._pidfd = None
        self._returned = False
        self._finished = False
        self._published = False
        self._lease_active = False
        self._lease_releases = 0
        self._fds = {}
        self._notification = 'none'
        self._notice_received = False
        self._notification_error = None
        self._claim = None
        self._acknowledged = False
        self._cleanup = 'idle'
        self._cleaner = None
        self._unregistered = False
        self._publication_finished = True  # No publisher until a managed submission.
        self._publication_error = None

    def snapshot(self):
        with self._lock:
            return dict(stage=self._stage, ownership=self._ownership,
                submission_id=self._submission_id, future=self._future,
                abandoned=self._abandoned, result=self._result, exception=self._exception,
                dispatch=self._dispatch, stop_requested=self._stop_requested,
                pidfd=self._pidfd, returned=self._returned, finished=self._finished,
                published=self._published,
                lease_active=self._lease_active, lease_releases=self._lease_releases,
                fds=dict(self._fds), notification=self._notification,
                notice_received=self._notice_received,
                notification_error=self._notification_error, acknowledged=self._acknowledged,
                cleanup=self._cleanup, unregistered=self._unregistered,
                publication_finished=self._publication_finished,
                publication_error=self._publication_error)

    def register_fd(self, name, fd):
        with self._lock:
            if (self._stage != _CreationStage.NOT_STARTED or self._cleanup != 'idle' or
                    name in self._fds):
                raise ToolError(ToolCode.CLEANUP_UNCONFIRMED)
            self._fds[name] = fd

    def submit(self, future=None, *, managed=False):
        submission_id = uuid4().hex
        if future is None:
            future = Future()
        if not isinstance(future, Future):
            raise TypeError('creation requires an independent concurrent Future')
        with self._lock:
            if self._stage != _CreationStage.NOT_STARTED or self._cleanup != 'idle':
                raise ToolError(ToolCode.CLEANUP_UNCONFIRMED)
            acquired = []
            try:
                for fd in self._fds.values():
                    fd.lease(submission_id)
                    acquired.append(fd)
            except BaseException:
                for fd in acquired:
                    fd.end_lease(submission_id)
                raise
            self._submission_id, self._future = submission_id, future
            self._lease_active = True
            self._stage = _CreationStage.QUEUED
            self._publication_finished = not managed
        return submission_id

    def abandon(self):
        with self._lock:
            self._stop_requested = True
            if self._dispatch != _Dispatch.AUTHORIZED:
                self._abandoned = True
                self._dispatch = _Dispatch.ABANDONED

    def authorize_dispatch(self):
        """Commit execution permission, atomically ordered against abandon().

        No IO/callback occurs under the lock. A later stop request does not
        rewrite committed permission into an abandonment before permission.
        This grants one attempt to write G, not proof that the peer received it.
        """
        with self._lock:
            if self._abandoned:
                return False
            if (self._dispatch != _Dispatch.PENDING or not self._acknowledged or
                    self._stage != _CreationStage.PUBLISHED or self._lease_active or
                    not self._publication_finished or self._publication_error is not None or
                    self._exception is not None or self._cleanup != 'idle' or self._unregistered):
                raise ToolError(ToolCode.CLEANUP_UNCONFIRMED)
            self._dispatch = _Dispatch.AUTHORIZED
            return True

    def _check_submission(self, submission_id):
        if submission_id != self._submission_id or submission_id is None:
            raise ToolError(ToolCode.CLEANUP_UNCONFIRMED)

    def begin(self, submission_id, *, complete_future=True):
        with self._lock:
            self._check_submission(submission_id)
            if self._stage != _CreationStage.QUEUED:
                raise ToolError(ToolCode.CLEANUP_UNCONFIRMED)
            if not self._abandoned:
                self._stage = _CreationStage.CREATING
                return True
            self._finish_locked(_CreationStage.NO_CHILD)
        if complete_future:
            self._complete_future()
        return False

    def created(self, submission_id, process):
        with self._lock:
            self._check_submission(submission_id)
            if self._stage != _CreationStage.CREATING or self._result is not None or process is None:
                raise ToolError(ToolCode.CLEANUP_UNCONFIRMED)
            # Register the Popen result before any pidfd/pipe setup can fail.
            self._result = process
            self._returned = True

    def _finish_locked(self, stage):
        if self._lease_active:
            for fd in self._fds.values():
                fd.end_lease(self._submission_id)
            self._lease_active = False
            self._lease_releases += 1
        self._stage = stage
        self._finished = True
        self._published = True
        self._ownership = (_Ownership.RETAINED if stage == _CreationStage.UNKNOWN
                           else _Ownership.HANDOFF_PENDING)

    def publish(self, submission_id, *, exception=None, pidfd=None, complete_future=True):
        with self._lock:
            self._check_submission(submission_id)
            if self._stage != _CreationStage.CREATING:
                raise ToolError(ToolCode.CLEANUP_UNCONFIRMED)
            if self._result is None and exception is None:
                raise ToolError(ToolCode.CLEANUP_UNCONFIRMED)
            self._exception, self._pidfd = exception, pidfd
            self._finish_locked(_CreationStage.PUBLISHED if self._result is not None
                                else _CreationStage.UNKNOWN)
        if complete_future:
            self._complete_future()

    def finish_publication(self):
        with self._lock:
            if not self._published or self._publication_error is not None:
                raise ToolError(ToolCode.CLEANUP_UNCONFIRMED)
            self._publication_finished = True

    def publication_failed(self, error):
        with self._lock:
            self._publication_error = error
            self._publication_finished = False
            if not self._acknowledged:
                self._ownership = _Ownership.RETAINED

    def _complete_future(self):
        with self._lock:
            future, result, error = self._future, self._result, self._exception
        # Completion is a convenience notification, never ownership evidence.
        # No cancellation chain to an asyncio Future is installed here.
        try:
            if error is None:
                future.set_result(result)
            else:
                future.set_exception(error)
        except InvalidStateError:
            # Even a cancelled/already completed wrapper source cannot erase
            # the authoritative result stored in this record.
            pass

    def confirm_not_started(self):
        with self._lock:
            if self._stage == _CreationStage.NOT_STARTED:
                self._finish_locked(_CreationStage.NO_CHILD)
            elif self._stage != _CreationStage.NO_CHILD:
                raise ToolError(ToolCode.CLEANUP_UNCONFIRMED)

    def notify(self, status, error=None):
        if status not in ('sent', 'received', 'failed', 'loop-closed'):
            raise ValueError('invalid creation notification status')
        with self._lock:
            if not self._published or self._unregistered:
                raise ToolError(ToolCode.CLEANUP_UNCONFIRMED)
            self._notification, self._notification_error = status, error
            if status == 'received':
                self._notice_received = True
            if status in ('failed', 'loop-closed') and self._claim is None:
                self._ownership = _Ownership.RETAINED

    def claim_loop(self, claimant):
        with self._lock:
            if claimant is not None and self._claim is claimant and not self._unregistered:
                return False
            if (claimant is None or self._claim is not None or self._unregistered or
                    self._stage not in (_CreationStage.PUBLISHED, _CreationStage.NO_CHILD)):
                raise ToolError(ToolCode.CLEANUP_UNCONFIRMED)
            self._claim = claimant
            self._notice_received = True  # Direct synchronous receipt also counts.
            self._ownership = _Ownership.LOOP
            return True

    def acknowledge(self, claimant):
        with self._lock:
            if self._claim is not claimant or claimant is None or self._unregistered:
                raise ToolError(ToolCode.CLEANUP_UNCONFIRMED)
            self._acknowledged = True

    def start_cleanup(self, cleaner):
        with self._lock:
            if (cleaner is None or self._unregistered or self._cleanup == 'complete' or
                    self._lease_active or self._cleaner is not None or
                    self._stage in (_CreationStage.NOT_STARTED, _CreationStage.QUEUED,
                                    _CreationStage.CREATING) or
                    (self._stage != _CreationStage.UNKNOWN and not self._acknowledged)):
                raise ToolError(ToolCode.CLEANUP_UNCONFIRMED)
            self._cleaner, self._cleanup = cleaner, 'running'

    def end_cleanup(self, cleaner, *, complete=False):
        with self._lock:
            if self._cleaner is not cleaner or cleaner is None:
                raise ToolError(ToolCode.CLEANUP_UNCONFIRMED)
            if complete and (not self._acknowledged or self._lease_active or
                             self._stage not in (_CreationStage.NO_CHILD, _CreationStage.PUBLISHED) or
                             any(fd.state != 'closed' for fd in self._fds.values())):
                raise ToolError(ToolCode.CLEANUP_UNCONFIRMED)
            self._cleaner = None
            self._cleanup = 'complete' if complete else 'unconfirmed'

    def unregister(self):
        with self._lock:
            if (self._cleanup != 'complete' or not self._acknowledged or self._lease_active or
                    not self._publication_finished):
                raise ToolError(ToolCode.CLEANUP_UNCONFIRMED)
            self._unregistered = True


class _CoordinatorState(Enum):
    ACCEPTING = 'accepting'
    STOPPING = 'stopping'
    FAILED = 'failed'
    STOPPED = 'stopped'


class _ThreadStartup(Enum):
    NOT_ATTEMPTED = 'not-attempted'
    STARTING = 'starting'
    STARTED = 'started'
    NOT_STARTED = 'proven-not-started'
    UNKNOWN = 'unknown'
    EXITED = 'exited'


class _ThreadStartRefused(RuntimeError):
    """Explicit negative receipt supplied by a trusted startup boundary.

    The stdlib wrapper below never manufactures this receipt from an exception.
    With the current Python public API this branch is test/integration supplied;
    ordinary production start failures remain UNKNOWN.
    """


def _start_creator_thread(thread):
    """Called only by explicit pre-loop initialization; may block forever.

    Python's public API provides no bounded start or negative-start receipt.
    Ordinary exceptions therefore remain UNKNOWN; no traceback/text heuristic.
    """
    thread.start()


@dataclass(frozen=True)
class _CreationJob:
    record: _CreationRecord
    token: str
    future: Future
    argv: tuple
    pass_fds: tuple
    env: tuple


class _CreationCoordinator:
    """One retained parent thread, bounded submissions, no asyncio resources.

    Lock order: condition -> record -> FD. No Future callbacks, process/FD
    operations or loop notification under these locks. A failed thread parks rather than
    exiting while any supervisor might still depend on its PDEATHSIG lifetime.
    """
    def __init__(self):
        self.condition = threading.Condition()
        self.state = _CoordinatorState.ACCEPTING
        self.queue = deque()
        self.registry = {}
        self.publishing = set()
        self.current = None
        self.thread = None
        self.startup = _ThreadStartup.NOT_ATTEMPTED
        self.failure = None
        self.exit_requested = False
        self.loop = None
        self.changed = None  # Only the event loop accesses this Future.
        self.start_call_finished = True

    def prepare(self, timeout=5):
        """Explicit initialization outside ANY running loop on this thread.

        The caller must run this before serving tasks, with an external startup
        watchdog. timeout bounds the project handshake AFTER start() returns;
        Python cannot bound start() itself. No helper thread is created here.
        """
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            pass
        else:
            raise ToolError(ToolCode.CLEANUP_UNCONFIRMED)
        with self.condition:
            if self.state != _CoordinatorState.ACCEPTING:
                raise ToolError(ToolCode.CLEANUP_UNCONFIRMED)
            if self.thread is not None:
                if self.startup == _ThreadStartup.STARTED and self.start_call_finished:
                    return
                raise ToolError(ToolCode.CLEANUP_UNCONFIRMED)
            self.thread = threading.Thread(target=self._worker, name='atp-tool-creator', daemon=False)
            self.startup = _ThreadStartup.STARTING
            self.start_call_finished = False
            thread = self.thread
        # In particular do not hold the condition across the unbounded stdlib
        # handshake: the event loop can still stop admission/retain uncertainty.
        try:
            _start_creator_thread(thread)
        except BaseException as exc:
            with self.condition:
                self.start_call_finished = True
                if self.startup not in (_ThreadStartup.STARTED, _ThreadStartup.EXITED):
                    self.startup = (_ThreadStartup.NOT_STARTED if isinstance(exc, _ThreadStartRefused)
                                    else _ThreadStartup.UNKNOWN)
                self.state = _CoordinatorState.FAILED
                if self.failure is None:
                    self.failure = exc
                self.condition.notify_all()
            raise ToolError(ToolCode.CLEANUP_UNCONFIRMED) from exc
        with self.condition:
            self.start_call_finished = True
            deadline = time.monotonic() + timeout
            while self.startup == _ThreadStartup.STARTING:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    self.startup = _ThreadStartup.UNKNOWN
                    self.state = _CoordinatorState.FAILED
                    raise ToolError(ToolCode.CLEANUP_UNCONFIRMED)
                self.condition.wait(remaining)
            if self.startup != _ThreadStartup.STARTED or self.state != _CoordinatorState.ACCEPTING:
                raise ToolError(ToolCode.CLEANUP_UNCONFIRMED)

    def _bind_loop(self):
        loop = asyncio.get_running_loop()
        if self.loop is None:
            self.loop = loop
            self.changed = loop.create_future()
        elif self.loop is not loop:
            raise ToolError(ToolCode.CLEANUP_UNCONFIRMED)

    def _pulse(self):
        # Event-loop callback; late/duplicate notices do not access a job.
        if self.changed is not None and not self.changed.done():
            self.changed.set_result(None)
        self.changed = self.loop.create_future()

    def _wake(self):
        # Scheduling may succeed while loop closure subsequently discards it.
        # Registry retention and explicit acknowledgement remain authoritative.
        if self.loop is not None:
            self.loop.call_soon_threadsafe(self._pulse)

    def submit(self, record, argv, pass_fds, env):
        if self.loop is None:
            self._bind_loop()
        # Immutable startup arguments, prepared before the coordination lock.
        argv, pass_fds, env = tuple(argv), tuple(pass_fds), tuple(env.items())
        with self.condition:
            if (self.state != _CoordinatorState.ACCEPTING or len(self.registry) >= 2 or
                    len(self.queue) >= 2 or self.startup != _ThreadStartup.STARTED or
                    not self.start_call_finished):
                raise ToolError(ToolCode.CLEANUP_UNCONFIRMED)
            token = record.submit(managed=True)
            job = _CreationJob(record, token, record.snapshot()['future'], argv, pass_fds, env)
            try:
                self.registry[token] = job
                self.queue.append(job)
            except BaseException as exc:
                # Worker cannot take this job while the condition is held.
                # Preserve registration even if an enqueue outcome is unclear;
                # stop rather than freeing any potentially leased descriptor.
                self.state, self.failure = _CoordinatorState.FAILED, exc
                record.abandon()
                self.condition.notify_all()
                raise ToolError(ToolCode.CLEANUP_UNCONFIRMED) from exc
            self.condition.notify_all()
        return token

    def _take(self):
        with self.condition:
            while not self.queue:
                if self.exit_requested:
                    if self.registry or self.current is not None or self.publishing:
                        raise RuntimeError('creator exit with retained owners')
                    return None, False
                self.condition.wait()
            job = self.queue.popleft()
            self.current = job.token
            self.publishing.add(job.token)
            if self.state != _CoordinatorState.ACCEPTING:
                job.record.abandon()
            # Same lock as queued cancellation. No Future callbacks here.
            create = job.record.begin(job.token, complete_future=False)
            return job, create

    def _failed(self, error):
        with self.condition:
            self.state = _CoordinatorState.FAILED
            # The first traceback can be the only retained reference to a
            # process returned just before a record-registration failure.
            if self.failure is None:
                self.failure = error
            for job in self.registry.values():
                job.record.abandon()
            self.condition.notify_all()

    def accepting(self):
        with self.condition:
            return self.state == _CoordinatorState.ACCEPTING

    def _publish_tail(self, job):
        job.record._complete_future()  # May synchronously invoke callbacks.
        try:
            self._wake()
        except Exception as exc:
            job.record.notify('loop-closed' if self.loop.is_closed() else 'failed', exc)
        else:
            job.record.notify('sent')
        with self.condition:
            job.record.finish_publication()
            self.publishing.discard(job.token)
            if self.current == job.token:
                self.current = None
            self.condition.notify_all()
        # Tail is now finished. This final immutable wake touches no record;
        # even an already unregistered job cannot make it unsafe.
        try:
            self._wake()
        except Exception:
            pass

    def _worker(self):
        with self.condition:
            # An explicit worker-entry handshake can resolve a start() that
            # was interrupted after launching. It never authorizes a job.
            self.startup = _ThreadStartup.STARTED
            self.condition.notify_all()
        while True:
            job = None
            try:
                job, create = self._take()
                if job is None:
                    with self.condition:
                        self.state = _CoordinatorState.STOPPED
                        self.startup = _ThreadStartup.EXITED
                    try:
                        self._wake()
                    except Exception:
                        pass
                    return
                if create:
                    pidfd = None
                    try:
                        process = subprocess.Popen(job.argv, stdin=subprocess.PIPE,
                            stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                            pass_fds=job.pass_fds, close_fds=True, env=dict(job.env),
                            cwd='/', bufsize=0)
                        job.record.created(job.token, process)
                        pidfd = os.pidfd_open(process.pid, 0)
                    except BaseException as exc:
                        job.record.publish(job.token, exception=exc, pidfd=pidfd,
                                           complete_future=False)
                    else:
                        job.record.publish(job.token, pidfd=pidfd, complete_future=False)
                    if job.record.snapshot()['stage'] == _CreationStage.UNKNOWN:
                        self._failed(job.record.snapshot()['exception'])
                self._publish_tail(job)
            except BaseException as exc:
                # Retain traceback/locals (including a Popen if registration
                # failed), disable creation, and keep this parent thread alive.
                if job is not None:
                    job.record.publication_failed(exc)
                self._failed(exc)
                try:
                    self._wake()
                except Exception:
                    pass
                # Do not clear current/publishing: their outcome is unproven.
                with self.condition:
                    while not self.queue and not self.exit_requested:
                        self.condition.wait()

    def abandon(self, record):
        cancelled = None
        with self.condition:
            record.abandon()
            for job in self.queue:
                if job.record is record:
                    self.queue.remove(job)
                    self.publishing.add(job.token)
                    if job.record.begin(job.token, complete_future=False):
                        raise RuntimeError('abandoned queued creation began')
                    cancelled = job
                    break
        if cancelled is not None:
            try:
                self._publish_tail(cancelled)
            except BaseException as exc:
                cancelled.record.publication_failed(exc)
                self._failed(exc)

    def stop_accepting(self):
        with self.condition:
            if self.state == _CoordinatorState.ACCEPTING:
                self.state = _CoordinatorState.STOPPING
            records = [job.record for job in self.queue]
            for job in self.registry.values():
                job.record.abandon()
        for record in records:
            self.abandon(record)

    async def wait_record(self, record, deadline, *, publication=False):
        self._bind_loop()
        while True:
            state = record.snapshot()
            if state['published'] and (not publication or state['publication_finished']):
                return
            if state['publication_error'] is not None:
                raise ToolError(ToolCode.CLEANUP_UNCONFIRMED)
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise ToolError(ToolCode.CLEANUP_UNCONFIRMED)
            wake = self.changed
            try:
                await asyncio.wait_for(asyncio.shield(wake), remaining)
            except asyncio.TimeoutError:
                # Notification loss cannot erase an already published result.
                state = record.snapshot()
                if state['published'] and (not publication or state['publication_finished']):
                    return
                raise ToolError(ToolCode.CLEANUP_UNCONFIRMED) from None

    def unregister(self, record):
        with self.condition:
            token = record.snapshot()['submission_id']
            job = self.registry.get(token)
            if job is None:
                record.unregister()  # Pre-submission refusal / local fixtures.
                return
            if (job.record is not record or token in self.publishing or self.current == token or
                    any(queued is job for queued in self.queue)):
                raise ToolError(ToolCode.CLEANUP_UNCONFIRMED)
            record.unregister()
            del self.registry[token]
            self.condition.notify_all()

    async def stop_thread(self, deadline):
        with self.condition:
            if (self.state == _CoordinatorState.ACCEPTING or self.registry or self.queue or
                    self.current is not None or self.publishing or not self.start_call_finished):
                raise ToolError(ToolCode.CLEANUP_UNCONFIRMED)
            self.exit_requested = True
            self.condition.notify_all()
            thread = self.thread
            if thread is None or self.startup == _ThreadStartup.NOT_STARTED:
                self.state = _CoordinatorState.STOPPED
                return
            if self.startup not in (_ThreadStartup.STARTED, _ThreadStartup.EXITED):
                raise ToolError(ToolCode.CLEANUP_UNCONFIRMED)
        # Thread's final callback precedes actual native-thread termination.
        # Observe is_alive too; never perform a blocking join on the loop.
        while thread.is_alive():
            if time.monotonic() >= deadline:
                raise ToolError(ToolCode.CLEANUP_UNCONFIRMED)
            await asyncio.sleep(.01)
        with self.condition:
            if self.state != _CoordinatorState.STOPPED:
                raise ToolError(ToolCode.CLEANUP_UNCONFIRMED)


class _OwnedFD:
    def __init__(self, fd):
        self.fd = fd
        self._state = 'open'
        self._lease = None
        self._lock = threading.Lock()

    @property
    def state(self):
        with self._lock:
            return self._state

    def lease(self, submission_id):
        with self._lock:
            if self._state != 'open' or self._lease is not None:
                raise ToolError(ToolCode.CLEANUP_UNCONFIRMED)
            self._lease = submission_id

    def end_lease(self, submission_id):
        with self._lock:
            if self._lease != submission_id or submission_id is None:
                raise ToolError(ToolCode.CLEANUP_UNCONFIRMED)
            self._lease = None

    def close(self):
        with self._lock:
            if self._lease is not None:
                raise ToolError(ToolCode.CLEANUP_UNCONFIRMED)
            if self._state == 'closed':
                return
            if self._state != 'open':
                raise ToolError(ToolCode.CLEANUP_UNCONFIRMED)
            self._state = 'unknown'
        # A failed close may already have released the numeric descriptor.
        # Never retry that number, which could now belong to someone else.
        os.close(self.fd)
        with self._lock:
            self._state = 'closed'


class _OwnedPipe:
    """File-like pipe passed to a generic transport, with actual-close proof.

    connection_lost precedes the transport's file.close() in CPython. The
    notification here follows the underlying file.close(), not that callback.
    A connection failing before connection_made remains retained if the loop
    cannot establish who owns its transport.
    """
    def __init__(self, name, stream):
        self.name, self.stream = name, stream
        self.state = 'raw'
        self.transport = None
        self.close_requested = False
        self.close_dispatched = False
        self.close_error = None
        self.closed = asyncio.get_running_loop().create_future()

    def fileno(self):
        return self.stream.fileno()

    def close(self):
        if self.state == 'closed':
            return
        if self.close_error is not None:
            raise ToolError(ToolCode.CLEANUP_UNCONFIRMED)
        self.close_requested = True
        try:
            self.stream.close()
            if not self.stream.closed:
                raise OSError('pipe close did not close the file')
        except BaseException as exc:
            self.close_error = exc
            self.state = 'unknown'
            raise
        self.state = 'closed'
        self.closed.set_result(None)

    def attach(self, transport):
        if self.transport is not None and self.transport is not transport:
            raise ToolError(ToolCode.CLEANUP_UNCONFIRMED)
        self.transport = transport
        if self.state != 'closed':
            self.state = 'transport'
            if self.close_requested:
                self.request_close()

    def request_close(self):
        self.close_requested = True
        if self.close_error is not None:
            raise ToolError(ToolCode.CLEANUP_UNCONFIRMED)
        if self.state == 'raw':
            self.close()
        elif self.transport is not None and self.state != 'closed' and not self.close_dispatched:
            self.close_dispatched = True
            self.state = 'closing'
            # No more control data is needed during cleanup. Abort only this
            # generic write pipe, rather than waiting for its buffered flush.
            if self.name == 'stdin':
                # EOF/fatal-error may already have scheduled connection_lost.
                # A second abort would schedule it twice in CPython's pipe
                # transport. This owner never starts a graceful buffered close.
                if not self.transport.is_closing():
                    self.transport.abort()
            else:
                self.transport.close()


class _PipeProtocol(asyncio.StreamReaderProtocol):
    def __init__(self, reader, pipe, loop):
        super().__init__(reader, loop=loop)
        self.pipe = pipe

    def connection_made(self, transport):
        # Register before super() or the connection waiter can fail/cancel.
        self.pipe.attach(transport)
        super().connection_made(transport)


class _SupervisorProcess:
    """Owned Popen + pipe transports; no asyncio subprocess transport/watcher.

    The creator publishes Popen before the event loop adopts it. No method
    sends signals. The unreaped direct child protects pidfd acquisition; an
    unavailable pidfd leaves ownership retained and cleanup unconfirmed.
    """
    def __init__(self):
        self.record = _CreationRecord()
        self._loop_claim = object()
        self.process = None
        self.creation = _Creation.NOT_STARTED
        self.pidfd = None
        self.pidfd_state = 'unopened'
        self.pidfd_reader = False
        self.stdin = self.stdout = self.stderr = None
        self.pipes = {}
        self.fds = {}
        self.exit_future = None
        self.pipe_setup = None
        self.handshake = None
        self.cleanup_allowed = False
        self.cleanup_task = None
        self.lifecycle_verified = False
        self.cancel_event = None

    def own_fd(self, name, fd):
        owned = _OwnedFD(fd)
        self.record.register_fd(name, owned)
        self.fds[name] = owned
        return fd

    def close_fd(self, name):
        if name in self.fds:
            self.fds[name].close()

    def close_fds(self):
        failed = False
        for fd in self.fds.values():
            try:
                fd.close()
            except (OSError, ToolError):
                failed = True
        if failed:
            raise ToolError(ToolCode.CLEANUP_UNCONFIRMED)

    async def spawn(self, coordinator, argv, pass_fds, env, deadline, cancel):
        if self.creation != _Creation.NOT_STARTED:
            raise ToolError(ToolCode.CLEANUP_UNCONFIRMED)
        if (not hasattr(os, 'pidfd_open') or not hasattr(os, 'P_PIDFD') or
                signal.getsignal(signal.SIGCHLD) != signal.SIG_DFL):
            self.creation = _Creation.NO_CHILD
            self.record.confirm_not_started()
            self.adopt_creation()
            raise ToolError(ToolCode.CLEANUP_UNCONFIRMED)
        coordinator.submit(self.record, argv, pass_fds, env)
        self.cancel_event = cancel
        self.creation = _Creation.CREATING
        ready = asyncio.create_task(coordinator.wait_record(self.record, deadline))
        cancelled = asyncio.create_task(cancel.wait())
        try:
            done, _ = await asyncio.wait((ready, cancelled), return_when=asyncio.FIRST_COMPLETED)
            if cancel.is_set():
                coordinator.abandon(self.record)
                raise ToolError(ToolCode.CANCELLED)
            ready.result()
        finally:
            for operation in (ready, cancelled):
                if not operation.done():
                    operation.cancel()
            await asyncio.gather(ready, cancelled, return_exceptions=True)
        self.adopt_creation()
        # Adoption may happen promptly, but dispatch must not outrun a failed
        # publication tail. Recovery can still reap a retained known process.
        await coordinator.wait_record(self.record, deadline, publication=True)
        self.check_cancelled(cancel)
        error = self.record.snapshot()['exception']
        if error is not None:
            raise ToolError(ToolCode.CLEANUP_UNCONFIRMED) from error

    def check_cancelled(self, cancel=None):
        # Event-loop-only event read. Cross-thread abandon is synchronized by
        # the record; the irreversible dispatch decision uses its same lock.
        if cancel is not None and cancel.is_set():
            self.record.abandon()
        if self.record.snapshot()['abandoned']:
            raise ToolError(ToolCode.CANCELLED)

    def send_start(self, cancel, dispatch_gate=None):
        """One linearized execution grant, followed by an unlocked G write."""
        if cancel.is_set():
            self.record.abandon()
        authorize = self.record.authorize_dispatch
        if not (authorize() if dispatch_gate is None else dispatch_gate(authorize)):
            return False
        self.stdin.write(b'G')
        return True

    def adopt_creation(self):
        """Event-loop-only adoption; publication never touches asyncio objects."""
        state = self.record.snapshot()
        if state['stage'] == _CreationStage.UNKNOWN:
            self.creation = _Creation.UNKNOWN
            return
        if state['acknowledged']:
            return
        self.record.claim_loop(self._loop_claim)
        if state['stage'] == _CreationStage.NO_CHILD:
            self.creation = _Creation.NO_CHILD
        else:
            self.process = state['result']
            self.creation = _Creation.OWNED
            self.pidfd = state['pidfd']
            self.pidfd_state = 'open' if self.pidfd is not None else 'unopened'
            for name in ('stdin', 'stdout', 'stderr'):
                stream = getattr(self.process, name)
                if stream is not None and name not in self.pipes:
                    self.pipes[name] = _OwnedPipe(name, stream)
        self.record.acknowledge(self._loop_claim)

    @property
    def pid(self):
        return self.process.pid

    @property
    def returncode(self):
        return self.process.returncode if self.process is not None else None

    async def connect(self):
        self.check_cancelled(self.cancel_event)
        loop = asyncio.get_running_loop()
        # Generic pipe transports have no Popen reference and cannot kill a
        # child when setup fails or is cancelled.
        pipe = self.pipes['stdin']
        protocol = _PipeProtocol(None, pipe, loop)
        pipe.state = 'connecting'
        transport, _ = await loop.connect_write_pipe(lambda: protocol, pipe)
        if pipe.transport is not transport:
            raise ToolError(ToolCode.CLEANUP_UNCONFIRMED)
        self.stdin = asyncio.StreamWriter(transport, protocol, None, loop)
        for name in ('stdout', 'stderr'):
            self.check_cancelled(self.cancel_event)
            reader = asyncio.StreamReader(limit=32768)
            pipe = self.pipes[name]
            protocol = _PipeProtocol(reader, pipe, loop)
            pipe.state = 'connecting'
            transport, _ = await loop.connect_read_pipe(lambda: protocol, pipe)
            if pipe.transport is not transport:
                raise ToolError(ToolCode.CLEANUP_UNCONFIRMED)
            setattr(self, name, reader)
        self.check_cancelled(self.cancel_event)

    async def wait(self):
        if self.creation == _Creation.NOT_STARTED:
            self.record.confirm_not_started()
            self.adopt_creation()
            self.creation = _Creation.NO_CHILD
        if self.creation == _Creation.NO_CHILD:
            return None
        if self.creation == _Creation.REAPED:
            return self.returncode
        if (self.creation != _Creation.OWNED or self.process is None or
                self.returncode is not None or self.pidfd_state != 'open'):
            raise ToolError(ToolCode.CLEANUP_UNCONFIRMED)
        loop = asyncio.get_running_loop()
        if self.exit_future is None:
            self.exit_future = loop.create_future()
            def exited():
                if self.exit_future.done():
                    return
                try:
                    loop.remove_reader(self.pidfd)
                    self.pidfd_reader = False
                    # Reap through the same stable handle. Popen.wait() would
                    # hide ECHILD by reporting a synthetic success status.
                    status = os.waitid(os.P_PIDFD, self.pidfd, os.WEXITED)
                    if status is None or status.si_pid != self.pid:
                        raise ChildProcessError('unconfirmed supervisor exit identity')
                    if status.si_code == os.CLD_EXITED:
                        self.process.returncode = status.si_status
                    elif status.si_code in (os.CLD_KILLED, os.CLD_DUMPED):
                        self.process.returncode = -status.si_status
                    else:
                        raise ChildProcessError('unconfirmed supervisor exit status')
                    self.creation = _Creation.REAPED
                except BaseException as exc:
                    self.exit_future.set_exception(exc)
                else:
                    self.exit_future.set_result(self.returncode)
            try:
                self.pidfd_reader = True
                loop.add_reader(self.pidfd, exited)
            except BaseException as exc:
                # Registration may have partially succeeded. Keep the handle
                # and refuse release; never install a second reaper blindly.
                self.exit_future.set_exception(exc)
        return await asyncio.shield(self.exit_future)

    def close_pipes(self):
        failed = False
        for pipe in self.pipes.values():
            try:
                pipe.request_close()
            except (OSError, ToolError):
                failed = True
        if failed:
            raise ToolError(ToolCode.CLEANUP_UNCONFIRMED)

    async def wait_pipes_closed(self):
        for pipe in self.pipes.values():
            if pipe.close_error is not None:
                raise ToolError(ToolCode.CLEANUP_UNCONFIRMED)
            await asyncio.shield(pipe.closed)

    def release(self):
        state = self.record.snapshot()
        if (not state['acknowledged'] or state['lease_active'] or
                self.creation not in (_Creation.NO_CHILD, _Creation.REAPED) or
                self.pidfd_reader or any(p.state != 'closed' for p in self.pipes.values()) or
                any(fd.state != 'closed' for fd in self.fds.values())):
            raise ToolError(ToolCode.CLEANUP_UNCONFIRMED)
        if self.pidfd_state == 'open':
            self.pidfd_state = 'unknown'
            os.close(self.pidfd)
            self.pidfd = None
            self.pidfd_state = 'closed'
        if self.pidfd_state not in ('unopened', 'closed'):
            raise ToolError(ToolCode.CLEANUP_UNCONFIRMED)


def active_group(pgid):
    for entry in Path('/proc').iterdir():
        if entry.name.isdigit():
            try:
                if os.getpgid(int(entry.name)) == pgid and identity(int(entry.name)):
                    return True
            except ProcessLookupError:
                pass
    return False


class ToolRunner:
    def __init__(self, clock, lifecycle_root):
        self.clock = clock
        self.active = {}
        self.creator = _CreationCoordinator()
        self._close_task = None
        self.lifecycle_root = Path(lifecycle_root)
        self.lifecycle_root.mkdir(mode=0o700, parents=True, exist_ok=True)

    def prepare_creator(self, timeout=5):
        """Pre-loop host initialization, never called implicitly by run/start."""
        self.creator.prepare(timeout)

    @property
    def prepared(self):
        with self.creator.condition:
            return (self.creator.state == _CoordinatorState.ACCEPTING and
                    self.creator.startup == _ThreadStartup.STARTED and
                    self.creator.start_call_finished)

    def _lock_fd(self, attempt):
        # Local lifecycle metadata only. The inherited inode lock closes the
        # spawn-before-handshake crash gap without guessing a process PID.
        return os.open(self.lifecycle_root / attempt, os.O_CREAT | os.O_RDWR | os.O_CLOEXEC | os.O_NOFOLLOW, 0o600)

    async def verify_lifecycle(self, attempt, *, owner=None):
        fd = self._lock_fd(attempt)
        held = _OwnedFD(fd)
        if owner is not None:
            owner.fds['verification'] = held
        try:
            end = time.monotonic() + 2
            while True:
                try:
                    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    return
                except BlockingIOError:
                    if time.monotonic() >= end:
                        raise ToolError(ToolCode.CLEANUP_UNCONFIRMED)
                    await asyncio.sleep(.02)
        finally:
            held.close()

    async def old_cleanup(self, process):
        """Observe exact saved identities, never signal an old PID/PGID.

        Lifeline/pdeath owns termination. Reused IDs are not kill authority.
        Unable to prove empty -> maintenance, no retry and no slot release.
        """
        if not process:
            return
        end = time.monotonic() + 2
        while alive(process['supervisor']) or alive(process['worker']):
            if time.monotonic() >= end:
                raise ToolError(ToolCode.CLEANUP_UNCONFIRMED)
            await asyncio.sleep(.02)
        if active_group(process['pgid']):
            raise ToolError(ToolCode.CLEANUP_UNCONFIRMED)

    async def _finish_process(self, key, proc):
        state = proc.record.snapshot()
        if state['stage'] == _CreationStage.NOT_STARTED:
            proc.record.confirm_not_started()
        elif not state['published']:
            await self.creator.wait_record(proc.record, time.monotonic() + 2)
        if not state['acknowledged']:
            proc.adopt_creation()
        cleaner = object()
        proc.record.start_cleanup(cleaner)
        complete = False
        try:
            await self._release_process(key, proc)
            await self.creator.wait_record(proc.record, time.monotonic() + 2, publication=True)
            complete = True
        finally:
            proc.record.end_cleanup(cleaner, complete=complete)
        self.creator.unregister(proc.record)
        if self.active.get(key) is proc:
            self.active.pop(key)

    async def _release_process(self, key, proc):
        if proc.pipe_setup is not None and not proc.pipe_setup.done():
            # Cancelling generic pipe setup is safe: no subprocess transport.
            proc.pipe_setup.cancel()
        if proc.pipe_setup is not None:
            await asyncio.gather(proc.pipe_setup, return_exceptions=True)
        failed = False
        # Close the sole lifeline writer and all parent copies. Keep each
        # descriptor's outcome, including an ambiguous close, across recovery.
        for close in (proc.close_fds, proc.close_pipes):
            try:
                close()
            except (OSError, ToolError):
                failed = True
        for operation in (proc.wait, proc.wait_pipes_closed):
            try:
                await asyncio.wait_for(operation(), 2)
            except (asyncio.TimeoutError, OSError, ToolError):
                failed = True
        if failed:
            raise ToolError(ToolCode.CLEANUP_UNCONFIRMED)
        try:
            if proc.handshake:
                await self.old_cleanup(proc.handshake)
            await self.verify_lifecycle(key, owner=proc)
            proc.lifecycle_verified = True
            proc.release()
        except OSError:
            raise ToolError(ToolCode.CLEANUP_UNCONFIRMED) from None

    async def recover(self, key):
        """Resume local cleanup only; never dispatch, signal or create a child.

        All mutation is confined to this event loop. Before the first await,
        concurrent callers join one owned task; a failed completed task can be
        retried using the same resource objects, never saved numeric identities.
        """
        proc = self.active.get(key)
        if proc is None:
            return
        if not proc.cleanup_allowed:
            raise ToolError(ToolCode.CLEANUP_UNCONFIRMED)
        self.creator.abandon(proc.record)
        if proc.cleanup_task is None or proc.cleanup_task.done():
            proc.cleanup_task = asyncio.create_task(self._finish_process(key, proc))
        await _join_owned(proc.cleanup_task)

    async def recover_all(self):
        results = await asyncio.gather(*(self.recover(key) for key in tuple(self.active)),
                                       return_exceptions=True)
        if any(isinstance(result, BaseException) for result in results) or self.active:
            raise ToolError(ToolCode.CLEANUP_UNCONFIRMED)

    def stop_accepting(self):
        self.creator.stop_accepting()

    async def aclose(self, timeout=8):
        self.stop_accepting()
        deadline = time.monotonic() + timeout
        if self._close_task is None or self._close_task.done():
            self._close_task = asyncio.create_task(self.recover_all())
        # wait(), unlike wait_for(), never cancels the owned cleanup on expiry.
        done, _ = await asyncio.wait((self._close_task,), timeout=max(0, deadline-time.monotonic()))
        if not done:
            raise ToolError(ToolCode.CLEANUP_UNCONFIRMED)
        self._close_task.result()
        await self.creator.stop_thread(deadline)
        self.assert_clean(tuple(self.active))

    async def run(self, attempt, request, root, *, cancel, on_ready, boundary, dispatch_gate=None):
        key = attempt['attempt_id']
        if not self.prepared or key in self.active or any(
                proc.creation == _Creation.UNKNOWN or
                proc.record.snapshot()['stage'] == _CreationStage.UNKNOWN
                for proc in self.active.values()):
            raise ToolError(ToolCode.CLEANUP_UNCONFIRMED)
        now = self.clock.now()
        end_mono = now.monotonic_us + attempt['deadline_at'] - now.utc_us
        if attempt['origin_epoch'] == request['epoch']:
            end_mono = min(end_mono, attempt['end_monotonic'])
        remaining = max(0, min(5_000_000, end_mono - now.monotonic_us))
        if cancel.is_set() or not remaining:
            return failure(ToolCode.CANCELLED if cancel.is_set() else ToolCode.TIMEOUT), None
        nonce = uuid4().hex
        proc = _SupervisorProcess()
        handshake = None
        packet = None
        started = time.monotonic()
        self.active[key] = proc  # Own even a partially initialized creation.
        try:
            root_fd = proc.own_fd('root', open_root(root))
            lifecycle_fd = proc.own_fd('lifecycle', self._lock_fd(key))
            try:
                fcntl.flock(lifecycle_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                raise ToolError(ToolCode.CLEANUP_UNCONFIRMED) from None
            life_read, life_write = os.pipe2(os.O_CLOEXEC)
            proc.own_fd('lifeline-write', life_write)
            proc.own_fd('lifeline-read', life_read)
            await proc.spawn(self.creator, [sys.executable, '-I', '-B',
                str(Path(__file__).with_name('supervisor.py')), str(root_fd), str(life_read),
                str(os.getpid()), nonce, str(lifecycle_fd)],
                (root_fd, life_read, lifecycle_fd), {'LANG': 'C.UTF-8'},
                started + remaining / 1_000_000, cancel)
            proc.check_cancelled(cancel)
            proc.pipe_setup = asyncio.create_task(proc.connect())
            async with asyncio.timeout(max(0, remaining / 1_000_000 - (time.monotonic() - started))):
                await asyncio.shield(proc.pipe_setup)
            proc.close_fd('lifecycle')
            await boundary('tool_after_exec', attempt['task_id'])
            proc.close_fd('root')
            proc.close_fd('lifeline-read')
            wire = {k: v for k, v in request.items() if k != 'epoch'}
            proc.check_cancelled(cancel)
            proc.stdin.write(canonical_json(wire).encode() + b'\n')
            await proc.stdin.drain()
            authority_ready = asyncio.Event()
            async def exchange():
                nonlocal handshake, packet
                await authority_ready.wait()
                line = await proc.stdout.readline()
                handshake = strict_json(line.decode(), max_bytes=2048)
                if (set(handshake) != {'kind','nonce','supervisor','worker','pgid'} or
                    handshake['kind'] != 'ready' or handshake['nonce'] != nonce or
                    handshake['supervisor'] != identity(proc.pid) or
                    not alive(handshake['worker']) or handshake['pgid'] != handshake['worker']['pid']):
                    raise ToolError(ToolCode.OUTPUT_INVALID)
                proc.handshake = handshake
                await boundary('tool_before_identity', attempt['task_id'])
                # This writes process identity AND dispatch intent before G.
                await on_ready(handshake)
                await boundary('tool_after_intent', attempt['task_id'])
                if self.clock.now().monotonic_us >= end_mono or time.monotonic() - started >= remaining / 1_000_000:
                    proc.record.abandon()
                    return {'error_code': 'TOOL_TIMEOUT'}
                if not proc.send_start(cancel, dispatch_gate):
                    return {'error_code': 'TOOL_CANCELLED'}
                await proc.stdin.drain()
                await boundary('tool_after_start', attempt['task_id'])
                line = await proc.stdout.readline()
                if not line:
                    return {'error_code': 'TOOL_PROCESS_EXIT'}
                packet = strict_json(line.decode(), max_bytes=32768, max_nodes=1024)
                if (set(packet) != {'kind','nonce','clean','error_code','body'} or packet['kind'] != 'result' or
                    packet['nonce'] != nonce or packet['clean'] is not True):
                    raise ToolError(ToolCode.CLEANUP_UNCONFIRMED)
                # stderr is bounded by trusted supervisor; no raw error is stored.
                await proc.wait()
                return packet
            work = asyncio.create_task(exchange())
            # Tickets are bound by the issuing parent, before exchange can run.
            # Standalone legacy callbacks need no authority binding.
            try:
                for callback in (on_ready, dispatch_gate):
                    bind = getattr(callback, 'bind', None)
                    if bind is not None:
                        bind(work)
            except BaseException:
                work.cancel()
                await asyncio.gather(work, return_exceptions=True)
                raise
            authority_ready.set()
            timer = asyncio.create_task(self.clock.sleep_until(end_mono))
            cancelled = asyncio.create_task(cancel.wait())
            wall_timer = asyncio.create_task(asyncio.sleep(max(0, remaining / 1_000_000 - (time.monotonic() - started))))
            try:
                await asyncio.wait((work, timer, cancelled, wall_timer), return_when=asyncio.FIRST_COMPLETED)
                if cancel.is_set():
                    result = failure(ToolCode.CANCELLED)
                elif timer.done() or wall_timer.done() or self.clock.now().monotonic_us >= end_mono:
                    result = failure(ToolCode.TIMEOUT)
                else:
                    returned = work.result()
                    if returned['error_code']:
                        if returned['error_code'] not in {c.value for c in ToolCode}:
                            raise ToolError(ToolCode.OUTPUT_INVALID)
                        result = failure(returned['error_code'])
                    else:
                        result = strict_json(returned['body'], max_bytes=8192, max_nodes=1024)
                return result, handshake
            finally:
                for pending in (work, timer, cancelled, wall_timer):
                    if not pending.done():
                        pending.cancel()
                await asyncio.gather(work, timer, cancelled, wall_timer, return_exceptions=True)
        except asyncio.TimeoutError:
            return failure(ToolCode.TIMEOUT), handshake
        except (DecisionError, UnicodeError, ValueError, BrokenPipeError):
            return failure(ToolCode.OUTPUT_INVALID), handshake
        finally:
            # Closing the sole lifeline writer makes API cancellation/death a
            # supervisor-owned cleanup event, even when the API cannot run code.
            proc.cleanup_allowed = True
            await self.recover(key)

    def assert_clean(self, task_attempts):
        if any(a in self.active for a in task_attempts):
            raise ToolError(ToolCode.CLEANUP_UNCONFIRMED)
