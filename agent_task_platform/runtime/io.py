"""Owned repository work and asynchronous, retryable executor shutdown."""
import asyncio
from contextlib import contextmanager, asynccontextmanager
from contextvars import ContextVar
from collections import deque
from concurrent.futures import Future
from enum import Enum
from functools import partial
import threading
import time

_authority_io = ContextVar('active-engine-io-authority', default=None)


class _BusinessGuard:
    def __init__(self, io, access, resource=None, purpose=None, attempt_id=None):
        self.io, self.access, self.resource, self.purpose = io, access, resource, purpose
        self.attempt_id, self.exchange_used = attempt_id, False

    def __call__(self):
        owner = self.access
        with self.io._gate:
            if (self.io._closed or self.io._submission_unknown or not self.io._accepting or
                    (owner is not None and (not self.io._live(owner) or owner.root.phase != 'OPEN' or
                     (owner.role not in ('business', 'evaluation') and not (
                     self.purpose == 'exchange' and owner.role == 'model' and
                     self.attempt_id in owner.dispatches))))):
                raise AdmissionStopped('business entry stopped')

    def check_session(self, session, purpose):
        manager = session._manager
        if (self.resource is not session or self.purpose != purpose or self.io._manager is not manager or
                self.access is None or self.io._owner() is not self.access):
            raise AdmissionStopped('Session requires its Engine admission')
        task = asyncio.current_task()
        target, project = self.access.identity
        if purpose == 'begin':
            registered = (self.access.role == 'business' and
                          manager._runs.get((project, target)) is task)
        elif purpose == 'evaluate':
            registered = (self.access.role == 'evaluation' and
                          manager._evaluations.get((project, target)) is task and task in manager._admissions)
        else:
            registered = (purpose == 'exchange' and self.access.role == 'model' and
                          manager._runs.get((project, target)) in self.access.root.tasks)
        if not registered:
            raise AdmissionStopped('Session work is not registered with Engine')
        self()


class _ExchangeTicket:
    """One loop-affine recipient; ContextVar copies never delegate this right."""
    def __init__(self, io, access, session, target, kind, attempt=None):
        self.io, self.access, self.session, self.target = io, access, session, target
        self.kind, self.attempt = kind, attempt
        self.active, self.used = True, False

    def expire(self):
        with self.io._gate:
            self.active = False

    def claim(self, session, packet):
        self.io._bind_loop()
        task = asyncio.current_task()
        with self.io._gate:
            access, manager = self.access, self.io._manager
            if (not self.active or self.used or task is not self.target or
                    self.io._owner() is not access or access.root.tasks.get(task) is not access or
                    not self.io._live(access) or access.root.phase != 'OPEN' or
                    self.io._closed or not self.io._accepting or self.io._submission_unknown or
                    session is not self.session or session._manager is not manager):
                raise AdmissionStopped('exchange ticket recipient or lifetime mismatch')
            target, project = access.identity
            if (manager._runs.get((project, target)) not in access.root.tasks or
                    session.binding != (project, target)):
                raise AdmissionStopped('exchange run identity mismatch')
            if self.kind == 'initialize':
                valid = access.role == 'session-init' and packet.get('op') == 'init'
            elif self.kind == 'model':
                request = packet.get('request', {})
                valid = (access.role == 'model' and packet.get('op') == 'complete' and
                    self.attempt in access.dispatches and request.get('attempt_id') == self.attempt and
                    request.get('task_id') == target and request.get('project_id') == project)
            else:
                valid = False
            if not valid:
                raise AdmissionStopped('exchange ticket purpose or request mismatch')
            self.used = True


def _outside_loop():
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return
    raise RuntimeError('thread initialization requires a pre-loop host')


class _FixedExecutor:
    """Owned fixed workers: submit never creates a thread or uses CPython internals.

    Thread.start itself is unbounded. Every handle is retained BEFORE attempting
    startup; an ordinary startup exception leaves UNKNOWN, even with no live
    handles visible. No asyncio object or callback is touched under the lock.
    """
    _startup_owners = set()
    _startup_lock = threading.Lock()

    def __init__(self, workers):
        if type(workers) is not int or workers < 1:
            raise ValueError('fixed executor requires a positive worker count')
        self._workers = workers
        self._cv = threading.Condition()
        self._threads = set()
        self._entered = set()
        self._queue = deque()
        self.state = 'NOT_STARTED'
        self.error = None
        self._shutdown = False
        self._start_finished = True
        self._close_receipt = None

    @property
    def prepared(self):
        with self._cv:
            return self.state == 'READY' and self._start_finished and not self._shutdown

    def prepare(self):
        _outside_loop()
        with self._cv:
            if self.state == 'READY' and not self._shutdown:
                return
            if self.state != 'NOT_STARTED' or self._shutdown:
                raise RuntimeError('executor initialization unconfirmed')
            self.state = 'STARTING'
            self._start_finished = False
        with self._startup_lock:
            self._startup_owners.add(self)
        try:
            for index in range(self._workers):
                with self._cv:
                    if self._shutdown or self.state != 'STARTING':
                        raise RuntimeError('executor stopped during initialization')
                    thread = threading.Thread(target=self._worker,
                        name=f'runtime-io-{index}', daemon=False)
                    self._threads.add(thread)
                    # This reservation precedes start. Shutdown must retain it
                    # as possibly started until the startup call is settled.
                thread.start()  # Only the explicit pre-loop host can reach here.
            with self._cv:
                while len(self._entered) != self._workers:
                    if self._shutdown or self.state != 'STARTING':
                        raise RuntimeError('executor stopped during initialization')
                    self._cv.wait()
                if self._shutdown or self.state != 'STARTING':
                    raise RuntimeError('executor stopped during initialization')
                self.state = 'READY'
                self._cv.notify_all()
                with self._startup_lock:
                    self._startup_owners.remove(self)
        except BaseException as error:
            with self._cv:
                self.state, self.error = 'UNKNOWN', error
                self._cv.notify_all()
            with self._startup_lock:
                self._startup_owners.add(self)
            raise
        finally:
            with self._cv:
                self._start_finished = True
                self._cv.notify_all()

    def _worker(self):
        thread = threading.current_thread()
        try:
            with self._cv:
                self._entered.add(thread)
                self._cv.notify_all()
            while True:
                with self._cv:
                    while not self._shutdown and (self.state != 'READY' or not self._queue):
                        self._cv.wait()
                    if self._shutdown and not self._queue:
                        return
                    future, fn = self._queue.popleft()
                if future.set_running_or_notify_cancel():
                    try:
                        result = fn()
                    except BaseException as error:
                        future.set_exception(error)
                    else:
                        future.set_result(result)
        except BaseException as error:
            with self._cv:
                self.state, self.error = 'UNKNOWN', error
                self._cv.notify_all()
            with self._startup_lock:
                self._startup_owners.add(self)

    def submit(self, fn):
        with self._cv:
            if self.state != 'READY' or not self._start_finished or self._shutdown:
                raise RuntimeError('executor not initialized or stopping')
            future = Future()
            self._queue.append((future, fn))
            self._cv.notify()
            return future

    def shutdown(self, wait=False):
        if wait:
            _outside_loop()
        with self._cv:
            self._shutdown = True
            self._cv.notify_all()
            if self.state in ('STARTING', 'UNKNOWN') or not self._start_finished:
                raise RuntimeError('executor startup or worker ownership unconfirmed')
            if self._close_receipt is None:
                self._close_receipt = tuple(self._threads)
            if self.state != 'STOPPED':
                self.state = 'STOPPING'
            threads = self._close_receipt
        if wait:
            for thread in threads:
                thread.join()
            self.confirm_stopped(threads)
        return threads

    def confirm_stopped(self, receipt):
        with self._cv:
            if (receipt is not self._close_receipt or not self._start_finished or
                    self.state not in ('STOPPING', 'STOPPED') or self._queue or
                    any(thread.is_alive() for thread in receipt)):
                raise RuntimeError('executor exit unconfirmed')
            self.state = 'STOPPED'


class _SubmissionPhase(Enum):
    NOT_SUBMITTED = 'not-submitted'
    REJECTED = 'never-submitted'
    SUBMITTING = 'submitting'
    ADOPTED = 'future-adopted'
    UNKNOWN = 'submission-unknown'
    COMPLETED = 'work-completed'


class _Submission:
    def __init__(self):
        self.lock = threading.Lock()
        self.phase = _SubmissionPhase.NOT_SUBMITTED
        self.future = None
        self.error = None

    def submitting(self):
        with self.lock:
            self.phase = _SubmissionPhase.SUBMITTING

    def adopt(self, future):
        with self.lock:
            self.future = future
            self.phase = _SubmissionPhase.ADOPTED
        future.add_done_callback(self.completed)

    def completed(self, future):
        with self.lock:
            if self.phase == _SubmissionPhase.ADOPTED and self.future is future:
                self.phase = _SubmissionPhase.COMPLETED

    def unknown(self, error):
        with self.lock:
            self.error, self.phase = error, _SubmissionPhase.UNKNOWN

    def snapshot(self):
        with self.lock:
            return self.phase, self.future


class _Operation:
    def __init__(self, identity, task):
        self.identity = identity
        self.tasks = {}
        self.phase = 'OPEN'
        self.deadline = None
        self.attempts = set()
        self.dispatches = set()


class _Access:
    def __init__(self, root, role):
        self.root, self.role = root, role

    @property
    def identity(self):
        return self.root.identity

    @property
    def attempts(self):
        return self.root.attempts

    @property
    def dispatches(self):
        return self.root.dispatches


class _CallbackGrant:
    """A one-use ticket bound by its issuing task to one joined Runner task."""
    def __init__(self, io, access, callback, *, synchronous=False):
        self.io, self.access, self.callback = io, access, callback
        self.issuer_task = asyncio.current_task()
        self.target = None
        self.used = False
        self.synchronous = synchronous

    def bind(self, target):
        self.io._bind_loop()
        if self.target is not None or asyncio.current_task() is not self.issuer_task:
            raise AdmissionStopped('callback binding denied')
        if self.access is not None:
            if self.io._owner() is not self.access:
                raise AdmissionStopped('callback issuer context changed')
            self.io._delegate(self.access, target, 'tool')
        self.target = target

    def _claim(self):
        self.io._bind_loop()
        if self.used or self.target is not asyncio.current_task():
            raise AdmissionStopped('callback requires its single bound task')
        self.used = True
        if self.access is not None:
            with self.io._gate:
                current = self.io._owner()
                if (not self.io._usable(self.access) or self.access.root.phase != 'OPEN' or
                        not self.io._accepting or self.io._submission_unknown or current is None or
                        current.root is not self.access.root or current.role != 'tool'):
                    raise AdmissionStopped('callback ownership expired')

    def __call__(self, *args, **kwargs):
        if self.synchronous:
            self._claim()
            return self.callback(*args, **kwargs)
        async def invoke():
            self._claim()
            return await self.callback(*args, **kwargs)
        return invoke()


class AdmissionStopped(RuntimeError):
    """An operation rejected BEFORE acquiring execution responsibility."""


class _CallAuthority:
    """A single callback's transaction/local-permit boundary, never public IO."""
    def __init__(self, io, owner, fn, args, kwargs):
        self.io, self.owner, self.fn, self.args, self.kwargs = io, owner, fn, args, kwargs
        self.origin_thread = threading.get_ident()

    def database_command(self, manager, db, conn, kind, payload, origin):
        if (self.io._manager is not manager or manager.repo.db is not db or
                self.origin_thread != origin or self.owner is None or
                self.io._command_validator is None):
            raise AdmissionStopped('Database authority belongs to another execution')
        self.io._command_validator(self.owner, self.fn, self.args, self.kwargs, conn, kind, payload)
        self()  # Final gate AFTER identity queries, immediately before BEGIN.

    def __call__(self):
        self.io._begin_work(self.owner, self.fn, self.args, self.kwargs)

    def commit_local(self, effect):
        # Trusted permit set/pop only. No database, Future, loop or pipe calls.
        with self.io._gate:
            if not self.io._allowed(self.owner, self.fn, self.args, self.kwargs):
                raise AdmissionStopped('local execution permit stopped')
            return effect()


class RepositoryIO:
    # An UNKNOWN receipt must outlive its caller, failed asyncio task, and even
    # an accidentally dropped facade. There is no safe automatic deregistration
    # with an executor submit outcome that the API cannot prove.
    _unconfirmed_owners = set()
    _owner_lock = threading.Lock()

    def __init__(self, *, workers=4):
        self._pool = _FixedExecutor(workers)
        self._ordinary = asyncio.Semaphore(2)
        self._control = asyncio.Semaphore(2)
        self._closed = False
        self._accepting = True
        self._calls = set()
        self._raw = set()
        self._shutdown_sent = False
        self._threads = None
        self._submissions = set()
        self._loop = None
        self._binding_lock = threading.Lock()
        self._operation = ContextVar('repository-owned-operation', default=None)
        self._operations = set()
        self._retained_scopes = set()
        self._submission_unknown = False
        # Lock order: admission -> submission/record/permit. Never held across
        # Future/user callbacks, database work, or asyncio operations. The
        # owned fixed executor's submit only creates a Future and enqueues it;
        # that non-callback operation is inside the final submission boundary.
        self._gate = threading.Lock()
        self._settlement_policy = None
        self._learn_result = None
        self._issuer = None
        self._ready_policy = None
        self._validate_call = None
        self._manager = self._command_validator = None
        self._resource_guard = None

    def configure_settlement(self, policy, learn, *, ready=None, validate=None,
                             manager=None, command_validator=None):
        """Trusted assembly only, before admission; finite methods/identities."""
        if self._loop is not None or self._settlement_policy is not None:
            raise RuntimeError('settlement policy already bound')
        self._settlement_policy, self._learn_result = policy, learn
        self._ready_policy, self._validate_call = ready, validate
        self._manager, self._command_validator = manager, command_validator
        self._issuer = object()
        return self._issuer

    @property
    def prepared(self):
        return self._pool.prepared and not self._closed and self._accepting

    def prepare(self):
        if not self._accepting or self._closed:
            raise RuntimeError('repository facade stopping or closed')
        self._pool.prepare()

    def _bind_loop(self):
        loop = asyncio.get_running_loop()
        with self._binding_lock:
            if self._loop is None:
                self._loop = loop
                self._loop_thread = threading.get_ident()
            elif self._loop is not loop or self._loop_thread != threading.get_ident():
                raise RuntimeError('repository IO belongs to one event loop thread')

    def stop_accepting(self):
        with self._gate:
            self._accepting = False

    @contextmanager
    def operation(self, task=None, project=None, *, issuer=None, role='business'):
        """Task-bound ownership; ContextVar inheritance alone grants nothing."""
        self._bind_loop()
        if self._settlement_policy is not None and issuer is not self._issuer:
            raise AdmissionStopped('run ownership requires its Engine issuer')
        if not self._pool.prepared:
            raise RuntimeError('repository facade stopping or closed')
        owner = _Operation((task, project), asyncio.current_task())
        owner.tasks[asyncio.current_task()] = _Access(owner, role)
        with self._gate:
            if self._closed or self._submission_unknown or not self._accepting:
                raise RuntimeError('repository facade stopping or closed')
            self._operations.add(owner)
        token = self._operation.set(owner)
        authority_token = _authority_io.set(self)
        try:
            yield
        finally:
            with self._gate:
                if owner.phase == 'OPEN':
                    owner.phase = 'DRAINING'
                if owner.deadline is None:
                    owner.deadline = time.monotonic() + 10
                owner.tasks.pop(asyncio.current_task(), None)
                self._release_owner(owner)
            self._operation.reset(token)
            _authority_io.reset(authority_token)

    def _release_owner(self, owner):
        # Caller holds _gate. Registered children and calls must finish first.
        if owner.phase in ('DRAINING', 'RETAINED'):
            if owner.tasks:
                self._retained_scopes.add(owner)
                with self._owner_lock:
                    self._unconfirmed_owners.add(self)
            else:
                owner.phase = 'RELEASED'
                self._operations.discard(owner)
                self._retained_scopes.discard(owner)
                if not self._retained_scopes and not self._submission_unknown:
                    with self._owner_lock:
                        self._unconfirmed_owners.discard(self)

    @asynccontextmanager
    async def scope(self, task, project, *, issuer, role='business', timeout=10):
        with self.operation(task, project, issuer=issuer, role=role):
            root = self._operation.get()
            try:
                yield
            finally:
                with self._gate:
                    root.phase = 'DRAINING'
                    root.deadline = time.monotonic() + timeout
                children = tuple(t for t in root.tasks if t is not asyncio.current_task())
                if children:
                    # Cancellation of this parent does not cancel child cleanup.
                    deadline = root.deadline
                    cancelled = False
                    while any(not t.done() for t in children):
                        remaining = deadline - time.monotonic()
                        if remaining <= 0:
                            with self._gate:
                                root.phase = 'RETAINED'
                                self._release_owner(root)
                            raise RuntimeError('owned child cleanup unconfirmed')
                        try:
                            await asyncio.wait(children, timeout=remaining)
                        except asyncio.CancelledError:
                            cancelled = True
                    if cancelled:
                        raise asyncio.CancelledError

    def _live(self, access):
        return access is not None and access.root in self._operations

    def _usable(self, access):
        if not self._live(access) or access.root.phase == 'RETAINED':
            return False
        if access.root.phase == 'DRAINING' and time.monotonic() >= access.root.deadline:
            access.root.phase = 'RETAINED'
            return False
        return True

    def _owner(self):
        if _authority_io.get() is not self:
            return None
        owner = self._operation.get()
        return owner.tasks.get(asyncio.current_task()) if owner in self._operations else None

    def owned_task(self, coroutine, *, role='settlement', issuer=None):
        """Explicit delegation to a joined child; no automatic child authority."""
        owner = self._owner()
        if self._settlement_policy is not None:
            if (not self._live(owner) or (role != 'settlement' and issuer is not self._issuer)):
                coroutine.close()
                raise AdmissionStopped('child role requires its Engine issuer')
            with self._gate:
                if owner.root.phase != 'OPEN' or (role != 'settlement' and not self._accepting):
                    coroutine.close()
                    raise AdmissionStopped('child authority issuance stopped')
        ready = asyncio.Event()
        phase = 'NOT_TRANSFERRED'
        def close_untransferred():
            nonlocal phase
            if phase == 'NOT_TRANSFERRED':
                phase = 'CLOSED'
                coroutine.close()
        async def delegated():
            nonlocal phase
            try:
                await ready.wait()
            except BaseException:
                close_untransferred()
                raise
            phase = 'RUNNING'
            try:
                return await coroutine
            finally:
                phase = 'COMPLETED'
        wrapper = delegated()
        try:
            task = asyncio.create_task(wrapper)
        except BaseException:
            wrapper.close()
            close_untransferred()
            raise
        task.add_done_callback(lambda done: close_untransferred())
        try:
            if owner is not None:
                self._delegate(owner, task, role)
        except BaseException:
            task.cancel()
            close_untransferred()
            raise
        ready.set()
        return task

    def _delegate(self, access, task, role):
        with self._gate:
            if (not self._live(access) or access.root.phase != 'OPEN' or
                    (role != 'settlement' and (not self._accepting or self._submission_unknown))):
                raise AdmissionStopped('child authority issuance stopped')
            existing = access.root.tasks.get(task)
            if existing is not None:
                if existing.role != role:
                    raise AdmissionStopped('child already has another role')
                return
            access.root.tasks[task] = _Access(access.root, role)
        def completed(done):
            if not done.cancelled():
                done.exception()
            with self._gate:
                access.root.tasks.pop(done, None)
                self._release_owner(access.root)
        task.add_done_callback(completed)

    def model_task(self, coroutine, attempt_id):
        owner = self._owner()
        if self._settlement_policy is not None:
            if (not self._live(owner) or owner.role != 'business' or
                    attempt_id not in owner.attempts):
                coroutine.close()
                raise AdmissionStopped('model task requires verified business attempt')
        return self.owned_task(coroutine, role='model', issuer=self._issuer)

    def owned_callback(self, callback):
        owner = self._owner()
        self._check_issuer(owner)
        return _CallbackGrant(self, owner, callback)

    def _check_issuer(self, owner):
        if self._settlement_policy is not None and (
                not self._live(owner) or owner.role != 'business' or owner.root.phase != 'OPEN'):
            raise AdmissionStopped('callback requires live business owner')

    def dispatch_callback(self, attempt_id=None):
        """Explicit delegation to Runner's single G authorization callback."""
        owner = self._owner()
        self._check_issuer(owner)
        def grant(authorize):
            return self.begin_dispatch(authorize, attempt_id=attempt_id)
        return _CallbackGrant(self, owner, grant, synchronous=True)

    def business_guard(self, *, resource=None, purpose=None, attempt_id=None):
        """Transfer ONLY a revocable start check to trusted Session/Runner IO.

        This grants no settlement methods and carries no arbitrary callback.
        It may run in a Session worker; no asyncio objects are inspected there.
        """
        owner = self._owner()
        if self._settlement_policy is not None and owner is None:
            raise AdmissionStopped('business entry requires its Engine owner')
        return _BusinessGuard(self, owner, resource, purpose, attempt_id)

    def exchange_ticket(self, session, *, kind, attempt=None):
        self._bind_loop()
        owner = self._owner()
        expected = 'session-init' if kind == 'initialize' else 'model'
        if owner is None or owner.role != expected or session._manager is not self._manager:
            raise AdmissionStopped('exchange ticket requires its registered recipient')
        return _ExchangeTicket(self, owner, session, asyncio.current_task(), kind, attempt)

    def _allowed(self, owner, fn, args, kwargs):
        if self._closed or self._submission_unknown:
            return False
        if self._settlement_policy is None:
            return self._accepting
        if not self._usable(owner):
            return False
        business = self._accepting and owner.root.phase == 'OPEN'
        if business and self._ready_policy is not None:
            return self._ready_policy(owner, fn, args, kwargs)
        return self._settlement_policy(owner, fn, args, kwargs)

    def begin_dispatch(self, authorize=None, *, attempt_id=None):
        """One actual dispatch entry, serialized with STOPPING and UNKNOWN.

        Call immediately at adapter/G entry, with no intervening await. It
        grants that single already-starting operation, never future business IO.
        """
        with self._gate:
            if self._closed or self._submission_unknown or not self._accepting:
                raise AdmissionStopped('dispatch stopped before start')
            owner = self._owner()
            if self._settlement_policy is not None:
                if (not self._live(owner) or owner.root.phase != 'OPEN' or
                        owner.role not in ('model', 'tool') or attempt_id not in owner.attempts):
                    raise AdmissionStopped('dispatch requires its run and attempt ownership')
                if attempt_id in owner.dispatches:
                    raise AdmissionStopped('dispatch already started')
            # Only the internal CreationRecord decision may run here: it takes
            # its record lock, performs no IO and invokes no callbacks.
            granted = True if authorize is None else authorize()
            if granted and owner is not None:
                owner.dispatches.add(attempt_id)
            return granted

    def _begin_submission(self, submission, owner, fn, args, kwargs):
        # Caller holds _gate through the fixed executor's actual enqueue.
        if not self._allowed(owner, fn, args, kwargs):
            with submission.lock:
                submission.phase = _SubmissionPhase.REJECTED
            raise AdmissionStopped('repository facade stopping or closed')
        submission.submitting()

    def _unknown_locked(self, submission, error):
        submission.unknown(error)
        self._submission_unknown = True
        self._accepting = False

    def _unknown(self, submission, error):
        with self._gate:
            self._unknown_locked(submission, error)
        with self._owner_lock:
            self._unconfirmed_owners.add(self)

    def _begin_work(self, owner, fn, args, kwargs):
        with self._gate:
            if not self._allowed(owner, fn, args, kwargs):
                raise AdmissionStopped('business IO stopped before execution')
            # Irrevocable start of THIS callback/transaction. STOPPING may not
            # retract it; queued callbacks which have not reached here reject.

    def _work(self, owner, fn, args, kwargs):
        self._begin_work(owner, fn, args, kwargs)
        if self._resource_guard is not None:
            self._resource_guard(fn)
        from ..persistence.database import command_admission
        if self._validate_call is not None:
            self._validate_call(owner, fn, args, kwargs)
            self._begin_work(owner, fn, args, kwargs)
        token = command_admission.set(_CallAuthority(self, owner, fn, args, kwargs))
        try:
            result = fn(*args, **kwargs)
        finally:
            command_admission.reset(token)
        if owner is not None and self._learn_result is not None:
            learned = self._learn_result(owner, fn, args, kwargs, result) if self._validate_call else None
            with self._gate:
                if self._validate_call:
                    owner.attempts.update(learned)
                else:
                    self._learn_result(owner, fn, result)
        return result

    def close_unstarted(self):
        """Constructor rollback only, before any work or worker was created."""
        if self._calls or self._raw or self._submissions or self._operations or self._pool.state != 'NOT_STARTED':
            raise RuntimeError('repository IO construction ownership unconfirmed')
        self.stop_accepting()
        receipt = self._pool.shutdown(wait=False)
        self._pool.confirm_stopped(receipt)
        self._shutdown_sent = self._closed = True
        self._threads = ()

    async def call(self, fn, *args, control=False, **kwargs):
        self._bind_loop()
        if self._resource_guard is not None:
            self._resource_guard(fn)
        if not self._pool.prepared:
            raise RuntimeError('repository IO not initialized')
        owner = self._owner()
        with self._gate:
            if not self._allowed(owner, fn, args, kwargs):
                raise AdmissionStopped('repository facade stopping or closed')
        self._prune()
        # Register admission before any await, including semaphore waiting.
        submission = _Submission()
        self._submissions.add(submission)
        operation = asyncio.create_task(self._invoke(submission, fn, args, kwargs, control, owner))
        self._calls.add(operation)
        def completed(done):
            if not done.cancelled():
                done.exception()
            self._calls.discard(done)
        operation.add_done_callback(completed)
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

    async def _invoke(self, submission, fn, args, kwargs, control, owner=None):
        async with (self._control if control else self._ordinary):
            submit_error = None
            with self._gate:
                self._begin_submission(submission, owner, fn, args, kwargs)
                try:
                    raw = self._pool.submit(partial(self._work, owner, fn, args, kwargs))
                except BaseException as error:
                    # A possibly queued worker cannot enter _work until this
                    # lock is released, AFTER UNKNOWN has become irrevocable.
                    self._unknown_locked(submission, error)
                    submit_error = error
            if submit_error is not None:
                with self._owner_lock:
                    self._unconfirmed_owners.add(self)
                raise submit_error
            try:
                # Never remove the independent record during Future handoff.
                # add_done_callback may execute immediately; NO gate held.
                submission.adopt(raw)
            except BaseException as error:
                self._unknown(submission, error)
                raise
            self._raw.add(raw)
            future = asyncio.wrap_future(raw)
            try:
                return await asyncio.shield(future)
            finally:
                # If loop teardown cancels this task, retain unfinished raw work.
                if raw.done():
                    self._raw.discard(raw)

    def _prune(self):
        self._submissions = {record for record in self._submissions
            if record.snapshot()[0] not in (_SubmissionPhase.COMPLETED, _SubmissionPhase.REJECTED)}

    @property
    def settled(self):
        """Loop-thread observation, also protects caller-owned IO handles."""
        self._prune()
        return (not self._operations and not self._submissions and not any(not raw.done() for raw in self._raw)
                and not any(not operation.done() for operation in self._calls))

    async def aclose(self, timeout=10):
        self._bind_loop()
        if self._closed:
            return
        self.stop_accepting()
        if self._operations:
            raise RuntimeError('repository operation ownership unconfirmed')
        deadline = time.monotonic() + timeout
        pending = tuple(self._calls)
        if pending:
            _, unfinished = await asyncio.wait(pending, timeout=max(0, deadline-time.monotonic()))
            if unfinished:
                raise RuntimeError('repository IO cleanup unconfirmed')
        self._raw = {raw for raw in self._raw if not raw.done()}
        if self._raw:
            raise RuntimeError('repository executor work unconfirmed')
        self._prune()
        if self._submissions:
            raise RuntimeError('repository submission ownership unconfirmed')
        if not self._shutdown_sent:
            # Shutdown atomically validates startup and freezes ALL handles.
            self._threads = self._pool.shutdown(wait=False)
            self._shutdown_sent = True
        while any(thread.is_alive() for thread in self._threads):
            if time.monotonic() >= deadline:
                raise RuntimeError('repository executor exit unconfirmed')
            await asyncio.sleep(.01)
        self._pool.confirm_stopped(self._threads)
        self._closed = True

    def close(self):
        """Compatibility close outside a loop; async owners must use aclose."""
        if self._closed:
            return
        self.stop_accepting()
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            self._prune()
            if self._operations or self._calls or self._submissions or any(not raw.done() for raw in self._raw):
                raise RuntimeError('repository IO must be asynchronously drained')
            self._pool.shutdown(wait=True)
            self._closed = True
            return
        raise RuntimeError('use await RepositoryIO.aclose() inside the event loop')
