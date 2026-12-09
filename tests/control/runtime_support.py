"""Private synthetic control fixtures; never imported by business code."""
import json
from pathlib import Path
import asyncio

from agent_task_platform.budget.pricing import SyntheticPrice
from agent_task_platform.clock import ManualClock
from agent_task_platform.domain.types import TaskInput
from agent_task_platform.models.contracts import FakeTokenCounter, Message, ModelInput, ModelProfile, ModelRequest, ModelResponse, Usage
from agent_task_platform.models.scripted import FakeModel, FakeStep
from agent_task_platform.persistence.database import Database
from agent_task_platform.persistence.repositories import TaskRepository
from agent_task_platform.runtime.repository import RuntimeRepository


SCOPE = "Investigate synthetic authorized input"
PLAN = json.dumps({"schema_version": 1, "type": "plan", "body": {"goal": "Inspect available evidence",
    "steps": [{"label": "inspect", "objective": "Identify missing observations", "depends_on": [],
               "proposed_tools": ["read_file"], "done_when": "Evidence or gaps recorded"}]}}, separators=(",", ":"))
REPORT = json.dumps({"schema_version": 1, "type": "report", "body": {"scope": SCOPE,
    "outcome": "insufficient_evidence", "observed_facts": [], "hypotheses": [],
    "supported_root_causes": [], "missing_evidence": ["No authorized observations acquired"],
    "recommendations": [], "limitations": ["Evidence collection capability is disabled"]}}, separators=(",", ":"))
BAD = '{"schema_version":'
SCHEMA_BAD = '{"schema_version":1,"type":"plan","body":{}}'
INPUT = ModelInput((Message("user", "synthetic control input"),), max_output_tokens=512, max_output_bytes=8192)


from runtime_bootstrap import preloop


class Control:
    @preloop
    def __init__(self, root, *, reopen=False, budget=None, fault=None):
        self.clock = ManualClock()
        self.db = Database(Path(root) / "runtime.db", clock=self.clock, fault_hook=fault)
        self.tasks = TaskRepository(self.db)
        self.runtime = RuntimeRepository(self.db)
        self.profile = ModelProfile(price=SyntheticPrice("control-price-v1", 1_000_000, 200_000, 1_000_000))
        self.counter = FakeTokenCounter(((INPUT, 10),), ((PLAN, 100), (REPORT, 100), (BAD, 20), (SCHEMA_BAD, 20)))
        if not reopen:
            self.tasks.register_project("register", "p")
            request = TaskInput("p", "key", SCOPE, **({"budget": budget} if budget else {}))
            self.task = self.tasks.submit("submit", request).result["task_id"]
            self.runtime.attach("attach", self.task, "p", expected_version=self.version,
                                profile=self.profile, counter=self.counter)
        else:
            with self.db.read() as conn:
                self.task = conn.execute("SELECT task_id FROM tasks WHERE idempotency_key='key'").fetchone()[0]

    @property
    def version(self):
        return self.tasks.get(self.task, "p").version

    def prepare(self, command="prepare-plan", invocation="plan-call"):
        return self.runtime.prepare(command, self.task, "p", expected_version=self.version,
                                    invocation_id=invocation, model_input=INPUT, profile=self.profile, counter=self.counter)

    def grant(self, attempt):
        self.runtime.budget.authorize_dispatch("dispatch:" + attempt, attempt, "p")
        assert self.runtime.budget.consume_dispatch_permit(attempt, "p")

    def store(self, attempt, text=PLAN, command=None, usage=None):
        return self.runtime.store_result(command or "result:" + attempt, attempt, "p", counter=self.counter,
                                         response=ModelResponse(text, usage or Usage(10, 100, 0)))

    def accept(self, attempt, command=None):
        return self.runtime.accept(command or "accept:" + attempt, attempt, "p", expected_version=self.version)

    def plan(self):
        attempt = self.prepare().result["attempt_id"]
        self.grant(attempt)
        self.store(attempt)
        self.accept(attempt)
        return attempt

    def report(self):
        attempt = self.prepare("prepare-report", "report-call").result["attempt_id"]
        self.grant(attempt)
        self.store(attempt, REPORT)
        self.accept(attempt)
        return attempt

    def deliver_fake(self, attempt, text, capture_path):
        """One explicit adapter invocation by test harness, with durable observation.

        Capture file is private to the test and is never consulted by Runtime.
        """
        with self.db.read() as conn:
            inv = conn.execute("SELECT * FROM runtime_invocations WHERE attempt_id=?", (attempt,)).fetchone()
            att = conn.execute("SELECT * FROM attempts WHERE attempt_id=?", (attempt,)).fetchone()
            action = conn.execute("SELECT logical_action_id FROM steps WHERE step_id=?", (att["step_id"],)).fetchone()[0]
        fake = FakeModel(self.clock, (FakeStep(response=ModelResponse(text, Usage(10, 100, 0))),))
        request = ModelRequest(self.task, "p", action, attempt, att["step_id"], inv["context_version"],
            att["attempt_no"], self.profile.version, inv["request_hash"], INPUT, 10, inv["deadline_monotonic_us"])
        response = asyncio.run(fake.complete(request, asyncio.Event()))
        with Path(capture_path).open("a") as sink:
            sink.write(json.dumps({"attempt": attempt, "hash": request.request_hash}) + "\n")
            sink.flush()
        return response
