"""Deterministic offline FakeModel with visible receipt and execution facts."""
import asyncio
from dataclasses import dataclass
from enum import StrEnum

from ..clock import WaitingClock
from ..domain.errors import InvalidInput
from ..domain.types import integer
from .contracts import (AdapterFailure, ErrorCode, ModelFailure, ModelRequest,
                        ModelResponse, ResultState)


class Fault(StrEnum):
    RESPONSE = "response"
    TIMEOUT = "timeout"
    RATE_LIMIT = "rate_limit"
    UNAVAILABLE = "unavailable"
    AUTHENTICATION = "authentication"
    TRANSPORT = "transport"
    EXCEPTION = "exception"
    INVALID_RESPONSE = "invalid_response"
    UNKNOWN_RESULT = "unknown_result"


@dataclass(frozen=True)
class FakeStep:
    fault: Fault = Fault.RESPONSE
    response: ModelResponse = ModelResponse("{}")
    delay_us: int = 0
    retry_after_us: int | None = None

    def __post_init__(self):
        if not isinstance(self.fault, Fault) or not isinstance(self.response, ModelResponse):
            raise InvalidInput("invalid fake script step")
        integer(self.delay_us, "delay_us")
        if self.retry_after_us is not None:
            integer(self.retry_after_us, "retry_after_us")


@dataclass(frozen=True)
class Receipt:
    attempt_id: str
    request_hash: str
    received_at_us: int
    execution_started: bool


class FakeModel:
    """One script entry per received attempt. It never retries or opens sockets.

    Receipt is a test-observer fact, not information the Gateway may use to
    pretend usage is known after a timeout. No detached execution tasks remain.
    """
    def __init__(self, clock: WaitingClock, steps: tuple[FakeStep, ...]):
        if not isinstance(steps, tuple) or not all(isinstance(s, FakeStep) for s in steps):
            raise InvalidInput("steps must be an immutable FakeStep tuple")
        self.clock = clock
        self.steps = steps
        self.receipts: list[Receipt] = []
        self.active_attempts: set[str] = set()
        self.received = asyncio.Event()
        self._seen: set[str] = set()

    async def complete(self, request: ModelRequest, cancel: asyncio.Event) -> ModelResponse:
        if request.attempt_id in self._seen:
            raise AdapterFailure(ModelFailure(ErrorCode.INVALID_RESPONSE, False, ResultState.UNKNOWN))
        index = len(self.receipts)
        if index >= len(self.steps):
            raise AdapterFailure(ModelFailure(ErrorCode.SCRIPT_EXHAUSTED, False, ResultState.UNKNOWN))
        self._seen.add(request.attempt_id)
        step = self.steps[index]
        execution_started = step.fault not in (Fault.RATE_LIMIT, Fault.AUTHENTICATION, Fault.UNAVAILABLE)
        self.receipts.append(Receipt(request.attempt_id, request.request_hash, self.clock.now().monotonic_us,
                                     execution_started))
        self.active_attempts.add(request.attempt_id)
        self.received.set()
        try:
            if cancel.is_set():
                raise AdapterFailure(ModelFailure(ErrorCode.CANCELLED, False, ResultState.UNKNOWN))
            if step.delay_us:
                await self.clock.sleep_until(self.clock.now().monotonic_us + step.delay_us)
            if step.fault == Fault.TIMEOUT:
                await asyncio.Future()  # Cancellable by the absolute deadline guard.
            if step.fault == Fault.RATE_LIMIT:
                raise AdapterFailure(ModelFailure(ErrorCode.RATE_LIMITED, True, ResultState.RETURNED,
                                                   429, step.retry_after_us))
            if step.fault == Fault.UNAVAILABLE:
                raise AdapterFailure(ModelFailure(ErrorCode.UNAVAILABLE, True, ResultState.RETURNED, 503))
            if step.fault == Fault.AUTHENTICATION:
                raise AdapterFailure(ModelFailure(ErrorCode.AUTHENTICATION, False, ResultState.RETURNED, 401))
            if step.fault == Fault.TRANSPORT:
                raise AdapterFailure(ModelFailure(ErrorCode.TRANSPORT, True, ResultState.UNKNOWN))
            if step.fault == Fault.UNKNOWN_RESULT:
                raise AdapterFailure(ModelFailure(ErrorCode.RESULT_UNKNOWN, True, ResultState.UNKNOWN))
            if step.fault == Fault.EXCEPTION:
                raise RuntimeError("synthetic sensitive provider exception: do not persist")
            if step.fault == Fault.INVALID_RESPONSE:
                return object()  # type: ignore[return-value] -- intentional protocol fault.
            return step.response
        finally:
            self.active_attempts.discard(request.attempt_id)
