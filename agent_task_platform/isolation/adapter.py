"""Fake model IPC only; the separate session owns the Linux run lifecycle."""
import asyncio
from dataclasses import asdict

from .protocol import IsolationError, exact
from .session import IsolationSession, SessionModelAdapter
from ..models.contracts import AdapterFailure, ErrorCode, ModelFailure, ModelResponse, ResultState, Usage
from ..models.scripted import FakeStep


class IsolatedFakeModelAdapter(SessionModelAdapter):
    def __init__(self, steps, session):
        super().__init__(session)
        if not isinstance(steps, tuple) or not all(isinstance(s, FakeStep) for s in steps):
            raise IsolationError('IMMUTABLE_FAKE_SCRIPT_REQUIRED')
        self.steps = steps
        self.lock = asyncio.Lock()

    async def initialize(self):
        # Trusted offline script only. Agent still constructs/executes FakeModel.
        async with asyncio.timeout(3):
            result = await self.session.exchange(dict(op='init', steps=[asdict(s) for s in self.steps]))
        if result != dict(kind='ready', uid=995, gid=988, groups=[]):
            raise IsolationError('AGENT_IDENTITY_REJECTED')

    async def complete(self, request, cancel):
        async with self.lock:
            if self.session.binding != (request.project_id, request.task_id) or self.session.drained:
                raise IsolationError('ISOLATED_RUN_NOT_ACTIVE')
            if cancel.is_set():
                raise AdapterFailure(ModelFailure(ErrorCode.CANCELLED, False, ResultState.UNKNOWN))
            try:
                result = await self.session.exchange(dict(op='complete', request=asdict(request)))
                if type(result) is not dict or result.get('attempt') != request.attempt_id:
                    raise IsolationError('IPC_ATTEMPT_REJECTED')
                if result.get('kind') == 'failure':
                    exact(result, ('kind', 'attempt', 'failure'))
                    value = dict(result['failure'])
                    value['code'] = ErrorCode(value['code'])
                    value['result_state'] = ResultState(value['result_state'])
                    raise AdapterFailure(ModelFailure(**value))
                exact(result, ('kind', 'attempt', 'response'))
                if result['kind'] != 'response':
                    raise IsolationError('IPC_OPERATION_REJECTED')
                value = dict(result['response'])
                value['usage'] = Usage(**value['usage'])
                return ModelResponse(**value)
            except AdapterFailure:
                raise
            except BaseException:
                await self.session.drain()
                raise


class IsolatedFakeModel(IsolatedFakeModelAdapter):
    """Compatibility assembly. Runtime uses session, not this concrete type."""
    def __init__(self, steps):
        super().__init__(steps, IsolationSession())

    @property
    def binding(self):
        return self.session.binding

    @property
    def drained(self):
        return self.session.drained

    async def begin(self, task, project, deadline, policy):
        await self.session.begin(task, project, deadline, policy, initialize=self.initialize)

    async def drain(self):
        proof = await self.session.drain()
        return (dict(cgroup=proof.cgroup, procs=list(proof.procs), populated=proof.populated)
                if proof is not None else None)

    async def evaluate(self, report):
        return await self.session.evaluate(report)

    def close(self):
        self.session.close()
