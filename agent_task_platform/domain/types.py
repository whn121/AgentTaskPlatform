"""Immutable domain values. Money is integer nano-USD, never float."""
from dataclasses import asdict, dataclass, field
from enum import StrEnum
import hashlib
import json

from .errors import InvalidInput


MAX_INTEGER = 2**63 - 1
MAX_RUNTIME_SCOPE_BYTES = 512
MAX_REQUEST_INPUT_TOKENS = 6144


def runtime_scope(value):
    """One event/report identity, measured in UTF-8 bytes before persistence."""
    if not isinstance(value, str) or not value.strip():
        raise InvalidInput('incident must be nonempty')
    if '\x00' in value:
        raise InvalidInput('invalid incident encoding')
    try:
        size = len(value.encode('utf-8'))
    except UnicodeError:
        raise InvalidInput('invalid incident encoding') from None
    if size > MAX_RUNTIME_SCOPE_BYTES:
        raise InvalidInput('INCIDENT_SCOPE_TOO_LARGE')
    return value.strip()



def integer(value: int, name: str, *, minimum: int = 0) -> int:
    if type(value) is not int or not minimum <= value <= MAX_INTEGER:
        raise InvalidInput(f"invalid integer: {name}")
    return value


def identifier(value: str, name: str) -> str:
    if not isinstance(value, str) or not value or len(value) > 256 or "\x00" in value:
        raise InvalidInput(f"invalid identifier: {name}")
    return value


def canonical_json(value: object) -> str:
    try:
        encoded = json.dumps(value, ensure_ascii=False, sort_keys=True,
                             separators=(",", ":"), allow_nan=False)
        if len(encoded.encode("utf-8")) > 65536:
            raise InvalidInput("structured value exceeds 64 KiB")
        return encoded
    except (TypeError, ValueError, UnicodeError) as exc:
        raise InvalidInput("invalid structured value") from exc


def content_hash(value: object) -> str:
    return hashlib.sha256(canonical_json(value).encode("utf-8")).hexdigest()


class ExecutionStatus(StrEnum):
    QUEUED = "queued"
    RUNNING = "running"
    COMPLETED = "completed"
    FAILED = "failed"
    CANCELLED = "cancelled"
    TIMED_OUT = "timed_out"

    @property
    def terminal(self) -> bool:
        return self not in (self.QUEUED, self.RUNNING)


class TaskLifecycle(StrEnum):
    """Derived task lifecycle; not a second, independently mutable DB status."""
    PENDING = "pending"
    EXECUTING = "executing"
    TERMINAL = "terminal"


class InvestigationOutcome(StrEnum):
    NOT_CONCLUDED = "not_concluded"
    ROOT_CAUSE_SUPPORTED = "root_cause_supported"
    INSUFFICIENT_EVIDENCE = "insufficient_evidence"


class SlotState(StrEnum):
    FREE = "free"
    ACTIVE = "active"
    DRAINING = "draining"


class Resource(StrEnum):
    MODEL_ATTEMPTS = "model_attempts"
    INPUT_TOKENS = "input_tokens"
    OUTPUT_TOKENS = "output_tokens"
    INPUT_BYTES = "input_bytes"
    OUTPUT_BYTES = "output_bytes"
    COST = "cost_nano_usd"


@dataclass(frozen=True)
class BudgetLimits:
    model_attempts: int = 12
    input_tokens: int = 24576
    output_tokens: int = 8192
    input_bytes: int = 122880
    output_bytes: int = 24576
    cost_nano_usd: int | None = 50_000_000
    max_rounds: int = 8
    duration_us: int = 180_000_000
    tool_attempts: int = 12

    def __post_init__(self) -> None:
        for key, value in asdict(self).items():
            if key == "cost_nano_usd" and value is None:
                continue
            integer(value, key, minimum=1 if key in ("duration_us", "max_rounds") else 0)
        if self.model_attempts > 12 or self.max_rounds > 8 or self.tool_attempts > 12:
            raise InvalidInput("M1 attempt/round ceilings cannot be increased")

    def resources(self) -> dict[str, int | None]:
        return {r.value: getattr(self, r.value) for r in Resource}


@dataclass(frozen=True)
class TaskInput:
    project_id: str
    idempotency_key: str
    prompt: str
    profile_version: str = "scripted-v1"
    prompt_version: str = "control-v1"
    time_window: tuple[int, int] | None = None
    budget: BudgetLimits = field(default_factory=BudgetLimits)
    snapshot_refs: tuple[str, ...] = ()
    incident_scope: dict | None = None
    _incident_scope_encoded: str | None = field(default=None, init=False, repr=False)

    def __post_init__(self) -> None:
        for key in ("project_id", "idempotency_key", "profile_version", "prompt_version"):
            identifier(getattr(self, key), key)
        if not isinstance(self.prompt, str) or not self.prompt.strip():
            raise InvalidInput("prompt must be nonempty")
        if not isinstance(self.budget, BudgetLimits):
            raise InvalidInput("budget must be BudgetLimits")
        if not isinstance(self.snapshot_refs, tuple) or len(self.snapshot_refs) > 1:
            raise InvalidInput('this slice accepts one immutable snapshot reference')
        for ref in self.snapshot_refs:
            identifier(ref, 'snapshot reference')
        if self.time_window is not None:
            if not isinstance(self.time_window, tuple) or len(self.time_window) != 2:
                raise InvalidInput("time_window must be an immutable pair")
            a, b = self.time_window
            integer(a, "time_window.start"); integer(b, "time_window.end")
            if a > b:
                raise InvalidInput("time_window is reversed")
        if self.incident_scope is not None:
            from ..diagnostics.scope import validate_incident
            validate_incident(self.incident_scope)
            if (self.incident_scope['project_id'] != self.project_id or
                    list(self.snapshot_refs) != [self.incident_scope['snapshot_id']] or
                    list(self.time_window or ()) != list(self.incident_scope['time_window'] or ())):
                raise InvalidInput('incident input mismatch')
            object.__setattr__(self, '_incident_scope_encoded', canonical_json(self.incident_scope))
        canonical_json(self.payload())

    def payload(self) -> dict:
        budget = asdict(self.budget)
        if not self.snapshot_refs:
            # Preserve the canonical identity of the already-delivered
            # model-only task contract; new limits belong to enabled tools.
            budget.pop('tool_attempts')
        payload = {"project_id": self.project_id, "prompt": self.prompt.strip(),
                "profile_version": self.profile_version, "prompt_version": self.prompt_version,
                "time_window": self.time_window, "budget": budget,
                "snapshot_refs": list(self.snapshot_refs), "knowledge": "disabled", "memory": "disabled"}
        if self._incident_scope_encoded is not None:
            payload['incident_scope'] = json.loads(self._incident_scope_encoded)
        return payload


@dataclass(frozen=True)
class Reservation:
    input_tokens: int
    input_bytes: int
    max_output_tokens: int = 1024
    max_output_bytes: int = 8192
    cost_upper_nano_usd: int | None = None
    price_version: str | None = None

    def __post_init__(self) -> None:
        for key in ("input_tokens", "input_bytes", "max_output_tokens", "max_output_bytes"):
            integer(getattr(self, key), key)
        if self.input_tokens > MAX_REQUEST_INPUT_TOKENS or self.max_output_tokens > 1024 or self.max_output_bytes > 8192:
            raise InvalidInput("single request limit exceeded")
        if self.cost_upper_nano_usd is not None:
            integer(self.cost_upper_nano_usd, "cost_upper_nano_usd")
            identifier(self.price_version, "price_version")

    def resources(self) -> dict[str, int | None]:
        return {"model_attempts": 1, "input_tokens": self.input_tokens,
                "input_bytes": self.input_bytes, "output_tokens": self.max_output_tokens,
                "output_bytes": self.max_output_bytes, "cost_nano_usd": self.cost_upper_nano_usd}


@dataclass(frozen=True)
class TaskRecord:
    task_id: str
    project_id: str
    execution_status: ExecutionStatus
    investigation_outcome: InvestigationOutcome
    version: int
    accepted_at_us: int
    deadline_at_us: int
    cancel_requested_at_us: int | None

    @property
    def lifecycle(self) -> TaskLifecycle:
        if self.execution_status.terminal:
            return TaskLifecycle.TERMINAL
        return (TaskLifecycle.PENDING if self.execution_status == ExecutionStatus.QUEUED
                else TaskLifecycle.EXECUTING)


@dataclass(frozen=True)
class CleanupProof:
    """Trusted executor attestation, NOT OS verification of arbitrary processes."""
    task_id: str
    slot_version: int
    executor_epoch: str
    active_handles: int
    confirmed: bool

    def __post_init__(self) -> None:
        identifier(self.task_id, "task_id"); identifier(self.executor_epoch, "executor_epoch")
        integer(self.slot_version, "slot_version"); integer(self.active_handles, "active_handles")
        if type(self.confirmed) is not bool:
            raise InvalidInput("confirmed must be bool")
