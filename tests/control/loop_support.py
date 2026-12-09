"""Private offline loop fixtures. Expected answers never enter production imports."""
import json
from pathlib import Path

from agent_task_platform.clock import ManualClock
from agent_task_platform.domain.types import TaskInput
from agent_task_platform.models.contracts import FakeTokenCounter, ModelResponse, Usage, ModelProfile
from agent_task_platform.models.gateway import ModelGateway
from agent_task_platform.models.scripted import FakeModel, FakeStep
from agent_task_platform.persistence.database import Database
from agent_task_platform.runtime.context import build_input, correction_input
from runtime_bootstrap import preloop, prepared_engine as RuntimeEngine
from agent_task_platform.runtime.repository import RuntimeRepository
from runtime_support import SCOPE, PLAN, REPORT, BAD, SCHEMA_BAD


def response(text, usage=None):
    return FakeStep(response=ModelResponse(text, usage if usage is not None else Usage(10, 100, 0)))


class LoopControl:
    @preloop
    def __init__(self, root, steps=None, *, reopen=False, budget=None, clock=None, profile=None,
                 input_count=10, hook=None, extra_outputs=()):
        self.clock = clock or ManualClock()
        self.db = Database(Path(root) / 'loop.db', clock=self.clock)
        self.repo = RuntimeRepository(self.db)
        self.profile = profile or ModelProfile()
        from agent_task_platform.budget.pricing import SyntheticPrice
        if profile is None:
            self.profile = ModelProfile(price=SyntheticPrice('loop-price-v1', 1_000_000, 200_000, 1_000_000))
        self.inputs = (build_input(SCOPE), build_input(SCOPE, json.loads(PLAN)))
        self.counter = FakeTokenCounter(tuple((r, input_count) for base in self.inputs for r in
            (base, correction_input(base, BAD))), ((PLAN, 100), (REPORT, 100), (BAD, 20), (SCHEMA_BAD, 20)) + extra_outputs)
        if not reopen:
            self.repo.tasks.register_project('register', 'p')
            self.task = self.repo.tasks.submit('submit', TaskInput('p', 'key', SCOPE,
                **({'budget': budget} if budget is not None else {}))).result['task_id']
        else:
            with self.db.read() as conn:
                self.task = conn.execute("SELECT task_id FROM tasks WHERE idempotency_key='key'").fetchone()[0]
        self.fake = FakeModel(self.clock, tuple(steps if steps is not None else (response(PLAN), response(REPORT))))
        self.gateway = ModelGateway(self.repo.budget, self.fake, self.profile, self.counter, self.clock)
        self.engine = RuntimeEngine(self.repo, self.gateway, boundary_hook=hook)

    def scalar(self, query, args=()):
        with self.db.read() as conn:
            return conn.execute(query, args).fetchone()[0]

    async def run(self):
        await self.engine.start()
        return await self.engine.run(self.task, 'p')

    async def close(self):
        await self.engine.shutdown()
        self.db.close()
