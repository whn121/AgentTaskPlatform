"""Immutable, bounded model adapter contracts. Missing usage is None, never 0."""
from dataclasses import asdict, dataclass
from enum import StrEnum
from typing import Protocol
import asyncio

from ..budget.pricing import SyntheticPrice
from ..domain.errors import InvalidInput
from ..domain.types import canonical_json, content_hash, identifier, integer, MAX_REQUEST_INPUT_TOKENS


class ErrorCode(StrEnum):
    TIMEOUT = "MODEL_TIMEOUT"
    CANCELLED = "MODEL_CANCELLED"
    RATE_LIMITED = "MODEL_RATE_LIMITED"
    DEFERRED = "RATE_LIMITED_DEFERRED"
    UNAVAILABLE = "MODEL_UNAVAILABLE"
    AUTHENTICATION = "MODEL_AUTHENTICATION"
    TRANSPORT = "MODEL_TRANSPORT_ERROR"
    INVALID_RESPONSE = "MODEL_INVALID_RESPONSE"
    OUTPUT_LIMIT = "MODEL_OUTPUT_LIMIT"
    INPUT_LIMIT = "MODEL_INPUT_LIMIT"
    RESULT_UNKNOWN = "MODEL_RESULT_UNKNOWN"
    ADAPTER_EXCEPTION = "MODEL_ADAPTER_EXCEPTION"
    SCRIPT_EXHAUSTED = "FAKE_SCRIPT_EXHAUSTED"


class ResultState(StrEnum):
    RETURNED = "returned"
    UNKNOWN = "unknown"


@dataclass(frozen=True)
class Usage:
    input_tokens: int | None = None
    output_tokens: int | None = None
    cached_input_tokens: int | None = None
    source: str = "fake_reported"

    def __post_init__(self):
        for field in ("input_tokens", "output_tokens", "cached_input_tokens"):
            value = getattr(self, field)
            if value is not None:
                integer(value, field)
        if self.cached_input_tokens is not None:
            if self.input_tokens is None or self.cached_input_tokens > self.input_tokens:
                raise InvalidInput("cached usage requires a covering total input count")
        if self.source not in ("fake_reported", "provider_reported", "unknown"):
            raise InvalidInput("unsupported usage provenance")


@dataclass(frozen=True)
class Message:
    role: str
    content: str

    def __post_init__(self):
        if self.role not in ("system", "user", "assistant") or not isinstance(self.content, str):
            raise InvalidInput("invalid model message")


@dataclass(frozen=True)
class ModelInput:
    messages: tuple[Message, ...]
    max_output_tokens: int = 1024
    max_output_bytes: int = 8192
    # Optional stricter absolute UTC deadline. It is included in invocation identity.
    deadline_at_us: int | None = None
    decision_schema: str | None = None

    def __post_init__(self):
        if not isinstance(self.messages, tuple) or not self.messages or not all(isinstance(m, Message) for m in self.messages):
            raise InvalidInput("messages must be a nonempty immutable Message tuple")
        integer(self.max_output_tokens, "max_output_tokens", minimum=1)
        integer(self.max_output_bytes, "max_output_bytes", minimum=1)
        if self.max_output_tokens > 1024 or self.max_output_bytes > 8192:
            raise InvalidInput("M1 single output ceiling exceeded")
        if self.deadline_at_us is not None:
            integer(self.deadline_at_us, "deadline_at_us")
        if self.decision_schema not in (None, 'diagnostic-plan', 'diagnostic-act-or-report', 'diagnostic-report'):
            raise InvalidInput('unsupported decision schema')
        canonical_json(self.payload())

    def payload(self) -> dict:
        payload = {"messages": [asdict(m) for m in self.messages],
                "max_output_tokens": self.max_output_tokens, "max_output_bytes": self.max_output_bytes,
                "deadline_at_us": self.deadline_at_us}
        if self.decision_schema is not None:
            payload["decision_schema"] = self.decision_schema
        return payload


@dataclass(frozen=True)
class ModelProfile:
    version: str = "scripted-v1"
    timeout_us: int = 30_000_000
    window_tokens: int = 8192
    input_soft_limit: int = 6144
    safety_tokens: int = 512
    price: SyntheticPrice | None = None

    def __post_init__(self):
        identifier(self.version, "profile_version")
        if not self.version.startswith(("scripted-", "openai-")):
            raise InvalidInput("unsupported model profile")
        for field in ("timeout_us", "window_tokens", "input_soft_limit", "safety_tokens"):
            integer(getattr(self, field), field, minimum=1)
        ceiling = 24576 if self.version.startswith('openai-') else 6144
        if self.timeout_us > 30_000_000 or self.input_soft_limit > ceiling:
            raise InvalidInput("profile exceeds M1 request limits")
        if self.price is not None and not isinstance(self.price, SyntheticPrice):
            raise InvalidInput("versioned integer token rates required")


def request_input_tokens(model_input, profile, counter):
    """Apply the hard reservation cap before any reserve/dispatch responsibility.

    Real provider input must also satisfy the supported byte-tokenizer bound,
    even if an internal caller supplies a smaller counter.
    """
    tokens = counter.count_input(model_input)
    integer(tokens, 'input_tokens')
    if profile.version.startswith('openai-'):
        from .openai import UTF8UpperCounter
        tokens = max(tokens, UTF8UpperCounter().count_input(model_input))
    if tokens > min(MAX_REQUEST_INPUT_TOKENS, profile.input_soft_limit,
                    profile.window_tokens - model_input.max_output_tokens - profile.safety_tokens):
        raise InvalidInput('CONTEXT_BUDGET_EXCEEDED')
    return tokens


@dataclass(frozen=True)
class ModelRequest:
    task_id: str
    project_id: str
    logical_action_id: str
    attempt_id: str
    step_id: str
    context_version: int
    attempt_no: int
    profile_version: str
    request_hash: str
    input: ModelInput
    input_tokens: int
    deadline_monotonic_us: int


@dataclass(frozen=True)
class ModelResponse:
    text: str
    usage: Usage = Usage()
    finish_reason: str = "stop"
    provider_request_id: str = "fake-response"

    def __post_init__(self):
        if not isinstance(self.text, str) or not isinstance(self.usage, Usage):
            raise InvalidInput("invalid model response")
        if self.finish_reason not in ("stop", "length"):
            raise InvalidInput("invalid finish_reason")
        identifier(self.provider_request_id, "provider_request_id")


@dataclass(frozen=True)
class ModelFailure:
    code: ErrorCode
    retryable: bool
    result_state: ResultState
    status_code: int | None = None
    retry_after_us: int | None = None

    def __post_init__(self):
        if not isinstance(self.code, ErrorCode) or type(self.retryable) is not bool or not isinstance(self.result_state, ResultState):
            raise InvalidInput("invalid failure contract")
        if self.retry_after_us is not None:
            integer(self.retry_after_us, "retry_after_us")
        if self.status_code is not None:
            integer(self.status_code, "status_code", minimum=100)
            if self.status_code > 599:
                raise InvalidInput("invalid HTTP status")


class AdapterFailure(Exception):
    """Safe structured exception: no raw provider body or exception text persisted."""
    def __init__(self, failure: ModelFailure):
        self.failure = failure
        super().__init__(failure.code.value)


class ModelAdapter(Protocol):
    """One authorized attempt. Resource-owning adapters may also expose async
    aclose(); Runtime joins calls before invoking that optional resource hook.
    Isolation lifecycle is a separate, explicitly bound IsolationSession.
    """
    async def complete(self, request: ModelRequest, cancel: asyncio.Event) -> ModelResponse: ...


class TokenCounter(Protocol):
    @property
    def fingerprint(self) -> str: ...
    def count_input(self, request: ModelInput) -> int: ...
    def count_output(self, text: str) -> int: ...


class FakeTokenCounter:
    """Exact counts for registered control fixtures, NOT a real LLM tokenizer."""
    def __init__(self, inputs: tuple[tuple[ModelInput, int], ...], outputs: tuple[tuple[str, int], ...]):
        self._inputs = {}
        self._outputs = {}
        for request, count in inputs:
            integer(count, "fixture input tokens")
            key = content_hash(request.payload())
            if key in self._inputs and self._inputs[key] != count:
                raise InvalidInput("conflicting fixture input count")
            self._inputs[key] = count
        for text, count in outputs:
            if not isinstance(text, str):
                raise InvalidInput("fixture output must be text")
            integer(count, "fixture output tokens")
            if text in self._outputs and self._outputs[text] != count:
                raise InvalidInput("conflicting fixture output count")
            self._outputs[text] = count
        self._fingerprint = content_hash({"inputs": self._inputs, "outputs": self._outputs})

    @property
    def fingerprint(self) -> str:
        return self._fingerprint

    def count_input(self, request: ModelInput) -> int:
        try:
            return self._inputs[content_hash(request.payload())]
        except KeyError as exc:
            raise InvalidInput("STUB_INPUT_UNRECOGNIZED") from exc

    def count_output(self, text: str) -> int:
        try:
            return self._outputs[text]
        except KeyError as exc:
            raise InvalidInput("STUB_OUTPUT_UNRECOGNIZED") from exc


@dataclass(frozen=True)
class CallResult:
    attempt_id: str
    attempt_no: int
    response: ModelResponse | None
    failure: ModelFailure | None
    local_input_tokens: int
    local_output_tokens: int | None
    retry_at_us: int | None
    replayed: bool = False
    reported_usage: Usage | None = None

    def payload(self) -> dict:
        return {"attempt_id": self.attempt_id, "attempt_no": self.attempt_no,
                "response": asdict(self.response) if self.response else None,
                "failure": asdict(self.failure) if self.failure else None,
                "usage": asdict(self.reported_usage or (self.response.usage if self.response else Usage(source="unknown"))),
                "result_state": self.failure.result_state if self.failure else ResultState.RETURNED,
                "local_token_source": "stub_counter",
                "local_input_tokens": self.local_input_tokens, "local_output_tokens": self.local_output_tokens,
                "retry_at_us": self.retry_at_us}

    @classmethod
    def from_payload(cls, payload: dict, *, replayed: bool = False):
        response = payload["response"]
        failure = payload["failure"]
        return cls(payload["attempt_id"], payload["attempt_no"],
                   ModelResponse(response["text"], Usage(**response["usage"]), response["finish_reason"], response["provider_request_id"]) if response else None,
                   ModelFailure(ErrorCode(failure["code"]), failure["retryable"], ResultState(failure["result_state"]),
                                failure["status_code"], failure["retry_after_us"]) if failure else None,
                   payload["local_input_tokens"], payload["local_output_tokens"], payload["retry_at_us"], replayed,
                   Usage(**payload["usage"]))
