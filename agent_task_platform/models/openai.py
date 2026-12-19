"""One-attempt OpenAI-compatible provider. Retries belong to ModelGateway."""
import asyncio
from dataclasses import dataclass, field
import hashlib
import json
import os
import time
import math
from email.utils import parsedate_to_datetime

from .contracts import AdapterFailure, ErrorCode, ModelFailure, ModelResponse, ResultState, Usage
from .http import PreparedHTTP, HTTPFailure
from ..domain.errors import InvalidInput
from ..domain.types import MAX_REQUEST_INPUT_TOKENS


@dataclass(frozen=True)
class ProviderConfig:
    base_url: str
    model: str
    api_key: str = field(default='', repr=False)
    timeout: float = 30
    structured_diagnostic: bool = False

    def __post_init__(self):
        if (not isinstance(self.model, str) or not self.model or len(self.model) > 256 or
                type(self.timeout) not in (int, float) or not 0 < self.timeout <= 30 or
                type(self.structured_diagnostic) is not bool or
                not isinstance(self.api_key, str) or
                any(c in self.api_key for c in ('\r', '\n'))):
            raise InvalidInput('invalid provider configuration')

    @classmethod
    def from_env(cls):
        # Called by the user's explicit host bootstrap, never import-time.
        return cls(os.environ.get('ATP_MODEL_BASE_URL', ''), os.environ.get('ATP_MODEL_NAME', ''),
                   os.environ.get('ATP_MODEL_API_KEY', ''), float(os.environ.get('ATP_MODEL_TIMEOUT', '30')))


class UTF8UpperCounter:
    """Conservative byte bound for byte-level providers, NOT exact token usage.

    Operators must select a provider whose tokenizer respects this bound;
    provider-reported usage remains the authoritative settlement observation.
    """
    fingerprint = 'utf8-byte-upper-bound-v1'

    def count_input(self, request):
        return sum(len(m.content.encode()) + len(m.role.encode()) + 32 for m in request.messages) + 64

    def count_output(self, text):
        return len(text.encode())


class OpenAIAdapter:
    def __init__(self, config, *, transport=None):
        self.config = config
        self.http = transport or PreparedHTTP(config.base_url)
        self._closed = False

    def prepare(self):
        self.http.prepare()

    async def aclose(self):
        self._closed = True

    async def complete(self, request, cancel):
        def failure(code, retryable=False, status=None, retry_after=None, state=ResultState.UNKNOWN):
            return AdapterFailure(ModelFailure(code, retryable, state, status, retry_after))
        if self._closed or cancel.is_set():
            raise failure(ErrorCode.CANCELLED)
        remaining = (request.deadline_monotonic_us - time.monotonic_ns() // 1000) / 1_000_000
        if remaining <= 0:
            raise failure(ErrorCode.TIMEOUT)
        if UTF8UpperCounter().count_input(request.input) > MAX_REQUEST_INPUT_TOKENS:
            raise InvalidInput('CONTEXT_BUDGET_EXCEEDED')
        payload = dict(model=self.config.model, messages=[dict(role=m.role, content=m.content) for m in request.input.messages],
            max_tokens=request.input.max_output_tokens, temperature=0, stream=False,
            response_format={'type': 'json_object'})
        if request.input.decision_schema is not None:
            from .decision_schema import response_format
            from ..diagnostics.report_numbers import EVIDENCE_FORMAT
            data = json.loads(request.input.messages[1].content)
            numbers, verified, failed = None, [], []
            if request.input.decision_schema == 'diagnostic-report' and data.get('evidence_format') == EVIDENCE_FORMAT:
                numbers = [item['evidence_number'] for item in data['evidence']]
                verified = [item['evidence_number'] for item in data['evidence'] if item.get('replay_check') == 'passed']
                failed = [item['evidence_number'] for item in data['evidence'] if item.get('replay_check') == 'failed']
            payload['response_format'] = response_format(request.input.decision_schema, data['authorized_sources'],
                                                        numbers=numbers, scope=data['scope'], verified=verified, failed=failed)
        headers = {'Authorization': 'Bearer ' + self.config.api_key} if self.config.api_key else {}
        try:
            response = await self.http.request('POST', '/chat/completions',
                body=json.dumps(payload, ensure_ascii=False, allow_nan=False).encode(), headers=headers,
                timeout=min(remaining, self.config.timeout))
        except TimeoutError:
            raise failure(ErrorCode.TIMEOUT) from None
        except HTTPFailure:
            raise failure(ErrorCode.TRANSPORT) from None
        status = response.status
        if status != 200:
            retry = response.headers.get('retry-after', '')
            delay = None
            valid_retry = True
            if retry:
                if retry.isascii() and retry.isdigit():
                    delay = (min(int(retry), 60) if len(retry) <= 10 else 60) * 1_000_000
                else:
                    try:
                        date = parsedate_to_datetime(retry)
                        if date.tzinfo is None:
                            raise ValueError()
                        delay = min(60, max(0, math.ceil(date.timestamp() - time.time()))) * 1_000_000
                    except (ValueError, TypeError, OverflowError):
                        valid_retry = False
            if status == 429:
                raise failure(ErrorCode.RATE_LIMITED, valid_retry, status, delay, ResultState.RETURNED)
            if status in (401, 403):
                raise failure(ErrorCode.AUTHENTICATION, False, status, state=ResultState.RETURNED)
            # A complete 5xx response does not prove the inference was never
            # processed. Only a complete rate-limit rejection is auto-retried.
            raise failure(ErrorCode.UNAVAILABLE, False, status)
        try:
            data = json.loads(response.body)
            choice = data['choices'][0]
            text = choice['message']['content']
            if not isinstance(text, str):
                raise ValueError()
            if len(text.encode()) > request.input.max_output_bytes:
                raise failure(ErrorCode.OUTPUT_LIMIT)
            reported = data.get('usage')
            if reported is None:
                usage = Usage(source='unknown')
            else:
                usage = Usage(reported.get('prompt_tokens'), reported.get('completion_tokens'),
                    (reported.get('prompt_tokens_details') or {}).get('cached_tokens'), 'provider_reported')
            # Provider identifiers are data, never exception/log content.
            identity = 'provider:' + hashlib.sha256(str(data.get('id', '')).encode()).hexdigest()
            return ModelResponse(text, usage, choice.get('finish_reason', 'stop'), identity)
        except (ValueError, KeyError, TypeError, IndexError, InvalidInput):
            raise failure(ErrorCode.INVALID_RESPONSE) from None
