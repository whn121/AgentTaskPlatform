"""Trusted Linux run lifecycle, independent of model execution and accounting.

Only the fixed BrokerClient grants a channel or cleanup proof. This is not a
duck-typed sandbox interface; adapters and Runtime share this explicit session.
"""
import asyncio
from abc import ABC, abstractmethod
from dataclasses import dataclass

from .client import BrokerClient
from .protocol import MODE, IsolationError, exact, receive, send
from ..domain.types import content_hash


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


class IsolationSession:
    def __init__(self):
        self._client = self._channel = None
        self._binding = self._proof = None
        self._open_attempted = False
        self._lifecycle_lock = asyncio.Lock()
        self._exchange_lock = asyncio.Lock()
        self._exchange_task = None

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

    async def begin(self, task, project, deadline, policy, *, initialize):
        """Verify/open the run, then perform the trusted adapter handshake.

        Cancellation joins connect/open before draining, so a thread cannot
        deliver an unowned channel after cleanup. initialize is never task data.
        """
        async with self._lifecycle_lock:
            expected = self.validate_begin(task, project, deadline, policy)
            operation = asyncio.create_task(self._begin(expected, initialize))
            try:
                return await asyncio.shield(operation)
            except asyncio.CancelledError:
                try:
                    await _joined(operation)
                finally:
                    await _joined(asyncio.create_task(self._drain()))
                raise

    async def _begin(self, expected, initialize):
        if self._binding and self._binding != expected:
            self._close_handles()
            self._binding = self._proof = None
            self._open_attempted = False
        try:
            if self._client is not None:
                checked = await asyncio.to_thread(self._client.check)
                if checked['digest'] != expected.digest:
                    raise IsolationError('DEPLOYMENT_DIGEST_CHANGED')
                return
            self._client = await asyncio.to_thread(BrokerClient)
            checked = await asyncio.to_thread(self._client.check)
            if checked['digest'] != expected.digest:
                raise IsolationError('DEPLOYMENT_DIGEST_CHANGED')
            self._binding = expected
            self._proof = None
            self._open_attempted = True
            self._channel = await asyncio.to_thread(self._client.open, expected.run, expected.deadline, expected.digest)
            if self._channel is None:
                # A recovered run is not proof: request fresh kernel evidence.
                await self._drain()
            else:
                self._channel.settimeout(None)
                await initialize()
        except BaseException:
            try:
                await self._drain()
            finally:
                self._close_handles()
            raise

    async def exchange(self, packet):
        async with self._exchange_lock:
            if self._channel is None or self.drained:
                raise IsolationError('ISOLATED_RUN_NOT_ACTIVE')
            operation = asyncio.create_task(self._exchange(packet))
            self._exchange_task = operation
            try:
                return await operation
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
                loop.add_reader(fd, wake)
                try:
                    await future
                finally:
                    loop.remove_reader(fd)

    async def drain(self):
        async with self._lifecycle_lock:
            operation = asyncio.create_task(self._drain())
            try:
                return await asyncio.shield(operation)
            except asyncio.CancelledError:
                await _joined(operation)
                raise

    async def _drain(self):
        if self._exchange_task is not None:
            self._exchange_task.cancel()
            await asyncio.gather(self._exchange_task, return_exceptions=True)
        self._close_channel()
        if not self._open_attempted:
            return None  # No launch attempted; never invent a proof.
        if self._client is None and self.drained:
            return self._proof  # Closed only after a verified cleanup; no channel remains.
        self._proof = None
        if self._client is None:
            raise IsolationError('BROKER_CLEANUP_UNCONFIRMED')
        raw = await asyncio.to_thread(self._client.drain)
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

    async def evaluate(self, report):
        async with self._lifecycle_lock:
            if not self.drained:
                raise IsolationError('EVALUATOR_BEFORE_DRAIN_REJECTED')
            operation = asyncio.create_task(self._evaluate(report))
            try:
                return await asyncio.shield(operation)
            except asyncio.CancelledError:
                await _joined(operation)
                raise

    async def _evaluate(self, report):
        await self._drain()  # Refresh kernel evidence on every evaluation.
        if self._client is None:
            raise IsolationError('BROKER_CLEANUP_UNCONFIRMED')
        return await asyncio.to_thread(self._client.evaluate, report)

    def _close_channel(self):
        if self._channel is not None:
            self._channel.close()
            self._channel = None

    def _close_handles(self):
        self._close_channel()
        if self._client is not None:
            self._client.close()
            self._client = None

    def close(self):
        """Release handles; broker EOF is not a cleanup proof."""
        if self._lifecycle_lock.locked() or self._exchange_task is not None:
            raise IsolationError('SESSION_OPERATION_PENDING')
        self._close_handles()

    async def aclose(self):
        try:
            await self.drain()
        finally:
            self.close()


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
