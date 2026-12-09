"""Trusted Linux run lifecycle, independent of model execution and accounting.

Only the fixed BrokerClient grants a channel or cleanup proof. This is not a
duck-typed sandbox interface; adapters and Runtime share this explicit session.
"""
import asyncio
from abc import ABC, abstractmethod
from dataclasses import dataclass
from contextvars import ContextVar
from contextlib import contextmanager
from threading import Lock, Event, get_ident

from .client import BrokerClient
from .protocol import MODE, IsolationError, exact, receive, send
from ..domain.types import content_hash
from ..runtime.io import RepositoryIO, _BusinessGuard, _ExchangeTicket, AdmissionStopped


@dataclass(frozen=True)
class RunBinding:
    project: str
    task: str
    run: str
    deadline: int
    digest: str


@dataclass(frozen=True)
class IsolationCleanupProof:
    binding: RunBinding
    cgroup: str
    procs: tuple
    populated: int


async def _joined(operation):
    """Join owned I/O even if cancellation is delivered more than once."""
    while not operation.done():
        try:
            await asyncio.shield(operation)
        except asyncio.CancelledError:
            continue
    return operation.result()


class _SessionCall:
    def __init__(self, session, fn, args):
        self.session, self.fn, self.args = session, fn, args

    def __call__(self):
        return self.fn(*self.args)


class IsolationSession:
    _close_owners = set()
    _close_owners_lock = Lock()

    def __init__(self):
        self._client = self._channel = None
        self._binding = self._proof = None
        self._open_attempted = False
        self._lifecycle_lock = asyncio.Lock()
        self._exchange_lock = asyncio.Lock()
        self._exchange_task = None
        self._exchanges = set()  # Queued and active owners, before first await.
        self._exchange_admission = True
        self._exchange_epoch = 0
        self._readers = {}
        self._reader_unknown = False
        # No implicit default-executor startup from inside the event loop.
        self._io = RepositoryIO(workers=2)
        self._manager_lock = Lock()
        self._manager = None
        self._exchange_access = ContextVar('session-exchange-authority', default=None)
        self._io._resource_guard = self._check_io
        self._accepting = True
        self._close_task = None
        self._io_close_task = None
        self._close_waiters = 0
        self._close_phases = dict(admission='OPEN', drain='PENDING',
                                 channel='OPEN', client='OPEN', io='OPEN', state='OPEN')
        self._drain_retryable = True

    def bind_engine(self, engine):
        with self._manager_lock, self._io._binding_lock:
            if self._manager is engine:
                return
            if (self._manager is not None or self._io._loop is not None or
                    self._open_attempted or self._client is not None or not self._accepting):
                raise IsolationError('SESSION_MANAGEMENT_CANNOT_REBIND')
            self._manager = engine  # Permanent, including after Engine closes.

    def _check_admission(self, admission, purpose):
        with self._manager_lock:
            manager = self._manager
            if manager is not None:
                if not isinstance(admission, _BusinessGuard):
                    raise IsolationError('MANAGED_SESSION_REQUIRES_ENGINE_ADMISSION')
                admission.check_session(self, purpose)
            elif admission is not None:
                admission()
            # First standalone admission and Engine binding are exclusive.
            # Once loop-bound, this instance can never become managed later.
            self._io._bind_loop()

    def _check_io(self, fn):
        if self._manager is not None and (not isinstance(fn, _SessionCall) or fn.session is not self):
            raise IsolationError('MANAGED_SESSION_IO_REQUIRES_INTERNAL_ENTRY')

    async def _call_io(self, fn, *args):
        return await self._io.call(_SessionCall(self, fn, args))

    @contextmanager
    def dispatch_context(self, io, attempt):
        grant = io.business_guard(resource=self, purpose='exchange', attempt_id=attempt)
        self._check_admission(grant, 'exchange')
        ticket = io.exchange_ticket(self, kind='model', attempt=attempt)
        token = self._exchange_access.set(ticket)
        try:
            yield
        finally:
            ticket.expire()
            self._exchange_access.reset(token)

    def prepare(self):
        if not self._accepting:
            raise IsolationError('SESSION_STOPPING')
        self._io.prepare()

    @property
    def prepared(self):
        return self._accepting and self._io.prepared

    @property
    def close_status(self):
        return dict(self._close_phases)

    @property
    def binding(self):
        return (self._binding.project, self._binding.task) if self._binding else None

    @property
    def run_binding(self):
        return self._binding

    @property
    def cleanup_proof(self):
        return self._proof

    @property
    def drained(self):
        return (isinstance(self._proof, IsolationCleanupProof) and self._binding is not None and
                self._proof.binding == self._binding and
                self._proof.cgroup == '/sys/fs/cgroup/atp-isolated/' + self._binding.run and
                self._proof.procs == () and type(self._proof.populated) is int and self._proof.populated == 0)

    def validate_begin(self, task, project, deadline, policy):
        exact(policy, ('mode', 'deployment_digest'))
        if policy['mode'] != MODE:
            raise IsolationError('ISOLATION_MODE_REQUIRED')
        from .protocol import run_key
        run_key(policy['deployment_digest'])
        expected = RunBinding(project, task, content_hash(dict(project=project, task=task)),
                              deadline, policy['deployment_digest'])
        if self._binding and self._binding != expected:
            if self.binding == (project, task) or not self.drained:
                raise IsolationError('RUN_BINDING_REJECTED')
        return expected

    async def begin(self, task, project, deadline, policy, *, initialize, admission=None):
        """Verify/open the run, then perform the trusted adapter handshake.

        Cancellation joins connect/open before draining, so a thread cannot
        deliver an unowned channel after cleanup. initialize is never task data.
        """
        self._check_admission(admission, 'begin')
        if self._manager is not None and admission.access.identity != (task, project):
            raise IsolationError('MANAGED_SESSION_TASK_MISMATCH')
        if not self.prepared:
            raise IsolationError('SESSION_NOT_INITIALIZED')
        async with self._lifecycle_lock:
            if not self._accepting:
                raise IsolationError('SESSION_STOPPING')
            if admission is not None:
                admission()
            expected = self.validate_begin(task, project, deadline, policy)
            operation = asyncio.create_task(self._begin(expected, initialize, admission))
            if self._manager is not None:
                try:
                    admission.io._delegate(admission.access, operation, 'session-init')
                except BaseException:
                    operation.cancel()
                    await _joined(operation)
                    raise
            try:
                return await asyncio.shield(operation)
            except asyncio.CancelledError:
                try:
                    await _joined(operation)
                finally:
                    await _joined(asyncio.create_task(self._drain()))
                raise

    async def _begin(self, expected, initialize, admission=None):
        async def call(fn, *args, entered=None):
            def guarded():
                if admission is not None:
                    admission()  # Actual client/check/open entry in IO worker.
                if entered is not None:
                    entered.set()
                return fn(*args)
            return await self._call_io(guarded)
        if self._binding and self._binding != expected:
            self._close_handles()
            self._binding = self._proof = None
            self._open_attempted = False
        try:
            if self._client is not None:
                checked = await call(self._client.check)
                if checked['digest'] != expected.digest:
                    raise IsolationError('DEPLOYMENT_DIGEST_CHANGED')
                return
            self._client = await call(BrokerClient)
            self._close_phases['client'] = 'OPEN'
            checked = await call(self._client.check)
            if checked['digest'] != expected.digest:
                raise IsolationError('DEPLOYMENT_DIGEST_CHANGED')
            self._binding = expected
            self._proof = None
            prior_attempt = self._open_attempted
            self._open_attempted = True
            open_entered = Event()
            try:
                self._channel = await call(self._client.open, expected.run, expected.deadline,
                                           expected.digest, entered=open_entered)
            except BaseException:
                # Positive project evidence, NOT an exception-type inference:
                # a settled call whose entry marker is absent never called open.
                # Partial submit UNKNOWN can never satisfy settled.
                if self._io.settled and not open_entered.is_set():
                    self._open_attempted = prior_attempt
                raise
            self._close_phases['channel'] = 'OPEN'
            if self._channel is None:
                # A recovered run is not proof: request fresh kernel evidence.
                await self._drain()
            else:
                self._channel.settimeout(None)
                self._exchange_admission = True
                if admission is not None:
                    admission()
                ticket = (admission.io.exchange_ticket(self, kind='initialize')
                          if self._manager is not None else None)
                token = self._exchange_access.set(ticket)
                try:
                    await initialize()
                finally:
                    if ticket is not None:
                        ticket.expire()
                    self._exchange_access.reset(token)
        except BaseException:
            try:
                await self._drain()
            finally:
                # A failed drain still needs this exact client for a safe,
                # idempotent drain retry. Never reopen/replay the run.
                if not self._open_attempted or self.drained:
                    self._close_handles()
            raise

    async def exchange(self, packet):
        with self._manager_lock:
            if self._manager is not None:
                grant = self._exchange_access.get()
                if not isinstance(grant, _ExchangeTicket):
                    raise IsolationError('MANAGED_EXCHANGE_REQUIRES_ENGINE_ADMISSION')
                grant.claim(self, packet)
            self._io._bind_loop()
        if not self._accepting or not self._exchange_admission:
            raise IsolationError('SESSION_STOPPING')
        # Loop-affine admission and registration have no await between them.
        operation = asyncio.create_task(self._serialized_exchange(packet, self._exchange_epoch))
        self._exchanges.add(operation)
        operation.add_done_callback(self._exchanges.discard)
        try:
            return await asyncio.shield(operation)
        except asyncio.CancelledError:
            operation.cancel()
            await _joined(operation)
            raise

    async def _serialized_exchange(self, packet, epoch):
        async with self._exchange_lock:
            if (not self._accepting or not self._exchange_admission or
                    epoch != self._exchange_epoch):
                raise IsolationError('SESSION_STOPPING')
            if self._channel is None or self.drained:
                raise IsolationError('ISOLATED_RUN_NOT_ACTIVE')
            self._exchange_task = asyncio.current_task()
            try:
                return await self._exchange(packet)
            finally:
                self._exchange_task = None

    async def _exchange(self, packet):
        channel = self._channel
        send(channel, packet)
        channel.setblocking(False)
        loop = asyncio.get_running_loop()
        while True:
            try:
                return receive(channel)
            except BlockingIOError:
                future = loop.create_future()
                fd = channel.fileno()
                def wake():
                    if not future.done():
                        future.set_result(None)
                # Retain the handle before potentially partial registration.
                self._readers[fd] = (channel, future)
                try:
                    loop.add_reader(fd, wake)
                    await future
                finally:
                    try:
                        loop.remove_reader(fd)
                    except BaseException:
                        self._reader_unknown = True
                        raise
                    else:
                        del self._readers[fd]

    async def drain(self):
        self._io._bind_loop()
        async with self._lifecycle_lock:
            operation = asyncio.create_task(self._drain())
            try:
                return await asyncio.shield(operation)
            except asyncio.CancelledError:
                await _joined(operation)
                raise

    async def _drain(self, *, close_channel=True):
        # Freeze registration before the snapshot; queued owners cannot start.
        self._exchange_admission = False
        self._exchange_epoch += 1
        if not self._io.settled:
            raise IsolationError('SESSION_IO_OWNERSHIP_UNCONFIRMED')
        pending = tuple(self._exchanges)
        for operation in pending:
            operation.cancel()
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)
            self._exchanges.difference_update(pending)
        if self._exchanges or self._readers or self._reader_unknown:
            raise IsolationError('SESSION_EXCHANGE_OWNERSHIP_UNCONFIRMED')
        if close_channel:
            self._close_channel()
        if not self._open_attempted:
            return None  # No launch attempted; never invent a proof.
        if self._client is None and self.drained:
            return self._proof  # Closed only after a verified cleanup; no channel remains.
        self._proof = None
        if self._client is None:
            raise IsolationError('BROKER_CLEANUP_UNCONFIRMED')
        raw = await self._call_io(self._client.drain)
        exact(raw, ('cgroup', 'procs', 'populated'))
        if (self._binding is None or raw['cgroup'] != '/sys/fs/cgroup/atp-isolated/' + self._binding.run or
            type(raw['procs']) is not list or raw['procs'] != [] or
            type(raw['populated']) is not int or raw['populated'] != 0):
            raise IsolationError('CGROUP_CLEANUP_UNCONFIRMED')
        self._proof = IsolationCleanupProof(self._binding, raw['cgroup'], (), 0)
        return self._proof

    def require_drained(self, task, project):
        if self.binding != (project, task) or not self.drained:
            raise IsolationError('CGROUP_CLEANUP_UNCONFIRMED')
        return self._proof

    async def evaluate(self, report, *, admission=None):
        self._check_admission(admission, 'evaluate')
        if not self._accepting:
            raise IsolationError('SESSION_STOPPING')
        async with self._lifecycle_lock:
            if not self._accepting:
                raise IsolationError('SESSION_STOPPING')
            if not self.drained:
                raise IsolationError('EVALUATOR_BEFORE_DRAIN_REJECTED')
            if admission is not None:
                admission()
            operation = asyncio.create_task(self._evaluate(report, admission))
            try:
                return await asyncio.shield(operation)
            except asyncio.CancelledError:
                await _joined(operation)
                raise

    async def _evaluate(self, report, admission=None):
        await self._drain()  # Refresh kernel evidence on every evaluation.
        if self._client is None:
            raise IsolationError('BROKER_CLEANUP_UNCONFIRMED')
        def evaluate():
            if admission is not None:
                admission()  # Actual evaluator entry in Session's IO worker.
            return self._client.evaluate(report)
        return await self._call_io(evaluate)

    def _close_channel(self):
        if self._exchanges or self._readers or self._reader_unknown:
            raise IsolationError('SESSION_EXCHANGE_OWNERSHIP_UNCONFIRMED')
        if self._close_phases['channel'] == 'UNKNOWN':
            raise IsolationError('CHANNEL_CLOSE_UNCONFIRMED')
        if self._channel is not None:
            self._close_phases['channel'] = 'UNKNOWN'
            self._channel.close()  # A failed close must never retry its FD.
            self._channel = None
        self._close_phases['channel'] = 'CLOSED'

    def _close_handles(self):
        if not self._io.settled:
            raise IsolationError('SESSION_IO_OWNERSHIP_UNCONFIRMED')
        self._close_channel()
        if self._close_phases['client'] == 'UNKNOWN':
            raise IsolationError('CLIENT_CLOSE_UNCONFIRMED')
        if self._client is not None:
            self._close_phases['client'] = 'UNKNOWN'
            self._client.close()
            self._client = None
        self._close_phases['client'] = 'CLOSED'

    def close(self):
        """Release handles; broker EOF is not a cleanup proof."""
        # _binding_lock serializes the unbound compatibility path with first
        # loop binding. Bound Sessions always require their asynchronous close.
        with self._io._binding_lock:
            if self._io._loop is not None:
                if self._close_phases['state'] == 'CLOSED' and get_ident() == self._io._loop_thread:
                    return  # Idempotent legacy cleanup AFTER actual aclose.
                raise IsolationError('BOUND_SESSION_REQUIRES_ACLOSE')
            self._accepting = self._exchange_admission = False
            self._close_phases['admission'] = 'STOPPED'
            self._close_unbound()

    def _close_unbound(self):
        if self._lifecycle_lock.locked() or self._exchanges or self._exchange_task is not None:
            raise IsolationError('SESSION_OPERATION_PENDING')
        if not self._io.settled:
            raise IsolationError('SESSION_IO_OWNERSHIP_UNCONFIRMED')
        self._close_handles()

    async def aclose(self):
        self._io._bind_loop()
        self._accepting = False
        self._close_phases['admission'] = 'STOPPED'
        if self._close_phases['state'] == 'CLOSED':
            return
        with self._close_owners_lock:
            self._close_owners.add(self)
        operation = self._close_task
        if operation is None or (operation.done() and not self._close_waiters):
            operation = self._close_task = asyncio.create_task(self._finish_close())
            operation.add_done_callback(lambda done: None if done.cancelled() else done.exception())
        self._close_waiters += 1
        try:
            return await asyncio.shield(operation)
        finally:
            self._close_waiters -= 1

    async def _finish_close(self):
        self._close_phases['state'] = 'STOPPING'
        try:
            async with self._lifecycle_lock:
                if self._close_phases['drain'] != 'CONFIRMED':
                    if not self._io.settled:
                        self._close_phases['drain'] = 'UNKNOWN'
                        raise IsolationError('SESSION_IO_OWNERSHIP_UNCONFIRMED')
                    if not self._drain_retryable or self._close_phases['io'] != 'OPEN':
                        raise IsolationError('SESSION_DRAIN_UNCONFIRMED')
                    self._close_phases['drain'] = 'RUNNING'
                    try:
                        await self._drain(close_channel=False)
                    except BaseException as error:
                        self._close_phases['drain'] = 'UNKNOWN'
                        # Broker drain is idempotent for this exact connection
                        # and binding. Transport errors and submit uncertainty
                        # provide no reliable retry authority.
                        self._drain_retryable = (isinstance(error, IsolationError) and
                                                 self._io.settled and self._client is not None)
                        raise
                    self._close_phases['drain'] = 'CONFIRMED'
                self._close_handles()
                await self.aclose_io()
                self._close_phases['state'] = 'CLOSED'
                with self._close_owners_lock:
                    self._close_owners.discard(self)
        except BaseException:
            self._close_phases['state'] = 'UNKNOWN'
            raise

    async def aclose_io(self):
        """Stop idle workers independently; this NEVER confirms isolation drain.

        Explicitly choosing this after drain failure retains that UNKNOWN and
        its handles. No subsequent open or broker operation is authorized.
        """
        self._io._bind_loop()
        if self._accepting or self._close_phases['drain'] == 'RUNNING' or not self._io.settled:
            raise IsolationError('SESSION_IO_OWNERSHIP_UNCONFIRMED')
        if self._close_phases['io'] == 'CLOSED':
            return
        operation = self._io_close_task
        if operation is None or operation.done():
            self._close_phases['io'] = 'STOPPING'
            operation = self._io_close_task = asyncio.create_task(self._finish_io_close())
            operation.add_done_callback(lambda done: None if done.cancelled() else done.exception())
        return await asyncio.shield(operation)

    async def _finish_io_close(self):
        self._close_phases['io'] = 'STOPPING'
        try:
            await self._io.aclose()
        except BaseException:
            self._close_phases['io'] = 'UNKNOWN'
            raise
        self._close_phases['io'] = 'CLOSED'


class SessionModelAdapter(ABC):
    """Nominal, trusted assembly of an IPC adapter with its exact session."""
    def __init__(self, session):
        if not isinstance(session, IsolationSession):
            raise IsolationError('ISOLATION_SESSION_REQUIRED')
        self._session = session

    @property
    def session(self):
        return self._session

    @abstractmethod
    async def initialize(self): ...

    @abstractmethod
    async def complete(self, request, cancel): ...
