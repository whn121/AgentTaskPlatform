"""One budgeted model attempt per call. No planning, scheduling or Agent loop.

    call(..., invocation_id=new_id, logical_action_id=same_id) is an EXPLICIT
    caller retry. Persistent backoff, per-action attempts, budgets and absolute
    deadlines must all permit it. There is deliberately no auto retry/fallback.
"""
import asyncio
from dataclasses import asdict, replace
import json

from ..budget.service import BudgetRepository
from ..clock import WaitingClock
from ..domain.errors import Conflict, InvalidInput, InvalidState
from ..domain.types import Reservation, canonical_json, content_hash, identifier
from ..persistence.repositories import TaskRepository, get_task, live_task
from .contracts import (AdapterFailure, CallResult, ErrorCode, ModelAdapter, ModelFailure,
                        ModelInput, ModelProfile, ModelRequest, ModelResponse, ResultState,
                        TokenCounter)


class ModelGateway:
    def __init__(self, budget: BudgetRepository, adapter: ModelAdapter, profile: ModelProfile,
                 counter: TokenCounter, clock: WaitingClock):
        if budget.db.clock is not clock:
            raise InvalidInput("gateway and persistence must share the injected Clock")
        self.budget = budget
        self.db = budget.db
        self.tasks = TaskRepository(self.db)
        self.adapter = adapter
        self.profile = profile
        self.counter = counter
        self.clock = clock

    @staticmethod
    def command_id(invocation_id: str, phase: str) -> str:
        return "model:" + content_hash({"invocation_id": invocation_id, "phase": phase})

    def _identity(self, task_id, project_id, action_id, model_input):
        return content_hash({"task": task_id, "project": project_id, "action": action_id,
                             "input": model_input.payload(), "profile": asdict(self.profile),
                             "counter": self.counter.fingerprint})

    def _lookup(self, invocation_id, project_id, identity) -> CallResult | None:
        with self.db.read() as conn:
            row = conn.execute("SELECT result_json FROM command_results WHERE command_id=?",
                               (self.command_id(invocation_id, "reserve"),)).fetchone()
            if not row:
                return None
            attempt_id = json.loads(row[0])["attempt_id"]
            attempt = self.budget._attempt(conn, attempt_id, project_id)
            if attempt["request_hash"] != identity:
                raise Conflict("model invocation_id reused for a different request/profile")
            if attempt["result_json"] is None:
                # Never turn a recovered reserve or dispatch receipt into an I/O retry.
                raise InvalidState("INCOMPLETE_MODEL_ATTEMPT: reconcile before explicit retry")
            return CallResult.from_payload(json.loads(attempt["result_json"]), replayed=True)

    def _preflight(self, task_id, project_id, action_id, model_input, identity):
        now = self.clock.now()
        with self.db.read() as conn:
            task = get_task(conn, task_id, project_id)
            live_task(self.db, task)
            inputs = conn.execute("SELECT profile_version FROM task_inputs WHERE task_id=?", (task_id,)).fetchone()
            if inputs[0] != self.profile.version:
                raise Conflict("task model profile is frozen")
            # The task deadline includes time spent in the queue or stopped.
            if task["accepted_epoch"] == self.db.epoch:
                task_end = task["accepted_monotonic"] + task["deadline_at"] - task["accepted_at"]
            else:
                task_end = now.monotonic_us + task["deadline_at"] - now.utc_us
            if model_input.deadline_at_us is not None:
                task_end = min(task_end, now.monotonic_us + model_input.deadline_at_us - now.utc_us)
            if now.monotonic_us >= task_end:
                raise InvalidState("absolute model call deadline expired")
            step = conn.execute("SELECT * FROM steps WHERE task_id=? AND logical_action_id=?", (task_id, action_id)).fetchone()
            if step:
                previous = conn.execute("SELECT request_hash FROM attempts WHERE step_id=? ORDER BY attempt_no DESC LIMIT 1",
                                        (step["step_id"],)).fetchone()
                if previous and previous[0] != identity:
                    raise Conflict("retry must retain the same input/profile/absolute deadline")
                if step["status"] != "pending":
                    raise InvalidState("logical model call already completed or permanently failed")
                if step["next_eligible_at"] is not None and now.utc_us < step["next_eligible_at"]:
                    raise InvalidState("RETRY_NOT_READY")
            return task["task_version"], task_end

    async def call(self, invocation_id: str, task_id: str, project_id: str, logical_action_id: str,
                   model_input: ModelInput, *, cancel: asyncio.Event | None = None) -> CallResult:
        """Return a durable adapter outcome, or raise before dispatch/on storage failure.

        An invocation id has one effect. New explicit retries use a new invocation
        id but retain the logical action/input/profile and all original limits.
        """
        for key, value in (("invocation_id", invocation_id), ("task_id", task_id),
                           ("project_id", project_id), ("logical_action_id", logical_action_id)):
            identifier(value, key)
        if not isinstance(model_input, ModelInput):
            raise InvalidInput("ModelInput required")
        identity = self._identity(task_id, project_id, logical_action_id, model_input)
        cached = self._lookup(invocation_id, project_id, identity)
        if cached is not None:
            return cached
        cancel = cancel if cancel is not None else asyncio.Event()
        if cancel.is_set():
            raise InvalidState("model call cancelled before reservation")
        version, task_end = self._preflight(task_id, project_id, logical_action_id, model_input, identity)
        deadline = min(self.clock.now().monotonic_us + self.profile.timeout_us, task_end)
        from .contracts import request_input_tokens
        input_tokens = request_input_tokens(model_input, self.profile, self.counter)
        input_bytes = len(canonical_json(model_input.payload()).encode("utf-8"))
        price = self.profile.price
        reservation = Reservation(input_tokens, input_bytes, model_input.max_output_tokens,
                                  model_input.max_output_bytes,
                                  price.upper_bound(input_tokens, model_input.max_output_tokens) if price else None,
                                  price.version if price else None)
        # All database calls below are short bounded commands. No transaction
        # crosses an await or contains an adapter call.
        receipt = self.budget.reserve(self.command_id(invocation_id, "reserve"), task_id, project_id,
                                      expected_version=version, logical_action_id=logical_action_id,
                                      request_hash=identity, reservation=reservation)
        attempt_id = receipt.result["attempt_id"]
        if receipt.replayed:
            raise InvalidState("reserve replay does not grant model dispatch")
        # It is safe to release only BEFORE dispatch permission is committed.
        if cancel.is_set() or self.clock.now().monotonic_us >= deadline:
            self.budget.release_unsent(self.command_id(invocation_id, "unsent"), attempt_id, project_id)
            raise InvalidState("model call ended before dispatch")
        self.budget.authorize_dispatch(self.command_id(invocation_id, "dispatch"), attempt_id, project_id)
        if not self.budget.consume_dispatch_permit(attempt_id, project_id):
            raise InvalidState("no consumable model dispatch permit")
        stored_attempt = self.budget.attempt(attempt_id, project_id)
        request = ModelRequest(task_id, project_id, logical_action_id, attempt_id,
                               stored_attempt["step_id"], stored_attempt["context_version"],
                               receipt.result["attempt_no"], self.profile.version, identity,
                               model_input, input_tokens, deadline)
        task_cancelled = False
        try:
            response, failure = await self._guarded_complete(request, cancel)
        except asyncio.CancelledError:
            # Caller coroutine cancellation is not proof of unexecuted inference.
            response = None
            failure = ModelFailure(ErrorCode.CANCELLED, False, ResultState.UNKNOWN)
            task_cancelled = True
        result, actual, retry_delay = self._outcome(request, response, failure, task_end)
        self.budget.commit_model_result(self.command_id(invocation_id, "result"), attempt_id, project_id,
                                        result=result.payload(), actual=actual,
                                        error_code=result.failure.code if result.failure else None,
                                        retryable=result.failure.retryable if result.failure else False,
                                        retry_delay_us=retry_delay)
        if task_cancelled:
            raise asyncio.CancelledError()
        return result

    async def _guarded_complete(self, request: ModelRequest, cancel: asyncio.Event, *, io=None):
        # Authorization may consume the last available time. Never start local
        # adapter I/O after the deadline, even though the durable intent must
        # conservatively remain unknown until reconciliation.
        if cancel.is_set():
            return None, ModelFailure(ErrorCode.CANCELLED, False, ResultState.UNKNOWN)
        if self.clock.now().monotonic_us >= request.deadline_monotonic_us:
            return None, ModelFailure(ErrorCode.TIMEOUT, True, ResultState.UNKNOWN)
        async def dispatch():
            if cancel.is_set():
                raise AdapterFailure(ModelFailure(ErrorCode.CANCELLED, False, ResultState.UNKNOWN))
            if self.clock.now().monotonic_us >= request.deadline_monotonic_us:
                raise AdapterFailure(ModelFailure(ErrorCode.TIMEOUT, True, ResultState.UNKNOWN))
            if io is not None:
                # Actual adapter entry, not permit creation or task scheduling.
                # STOPPING wins if this child has not reached this boundary.
                io.begin_dispatch(attempt_id=request.attempt_id)
                from ..isolation.session import SessionModelAdapter
                if isinstance(self.adapter, SessionModelAdapter):
                    with self.adapter.session.dispatch_context(io, request.attempt_id):
                        return await self.adapter.complete(request, cancel)
            return await self.adapter.complete(request, cancel)
        from ..runtime.io import AdmissionStopped
        try:
            operation = asyncio.create_task(dispatch()) if io is None else io.model_task(dispatch(), request.attempt_id)
        except AdmissionStopped:
            # Durable intent/consumed permit already exists; refusing a new
            # local child must still produce an outcome for finite settlement.
            return None, ModelFailure(ErrorCode.CANCELLED, False, ResultState.UNKNOWN)
        timer = asyncio.create_task(self.clock.sleep_until(request.deadline_monotonic_us))
        cancellation = asyncio.create_task(cancel.wait())
        try:
            await asyncio.wait((operation, timer, cancellation), return_when=asyncio.FIRST_COMPLETED)
            # Deadline/cancel wins a simultaneous completion, even if the adapter
            # just returned a response in that same event-loop turn.
            if cancel.is_set():
                return None, ModelFailure(ErrorCode.CANCELLED, False, ResultState.UNKNOWN)
            if self.clock.now().monotonic_us >= request.deadline_monotonic_us:
                return None, ModelFailure(ErrorCode.TIMEOUT, True, ResultState.UNKNOWN)
            try:
                response = operation.result()
            except AdapterFailure as exc:
                return None, exc.failure
            except Exception:
                return None, ModelFailure(ErrorCode.ADAPTER_EXCEPTION, False, ResultState.UNKNOWN)
            if not isinstance(response, ModelResponse):
                return None, ModelFailure(ErrorCode.INVALID_RESPONSE, False, ResultState.RETURNED)
            return response, None
        finally:
            for pending in (operation, timer, cancellation):
                if not pending.done():
                    pending.cancel()
            # FakeModel must be cancellation-cooperative; this guarantees that
            # its local coroutine has ended, not that remote inference stopped.
            await asyncio.gather(operation, timer, cancellation, return_exceptions=True)

    def _outcome(self, request, response, failure, task_end):
        output_tokens = None
        output_bytes = None
        if response is not None:
            output_bytes = len(response.text.encode("utf-8"))
            try:
                output_tokens = (response.usage.output_tokens if self.profile.version.startswith('openai-')
                                 else self.counter.count_output(response.text))
            except InvalidInput:
                failure = ModelFailure(ErrorCode.INVALID_RESPONSE, False, ResultState.RETURNED)
            if (output_bytes > request.input.max_output_bytes or
                (output_tokens is not None and output_tokens > request.input.max_output_tokens) or
                response.finish_reason == "length"):
                failure = ModelFailure(ErrorCode.OUTPUT_LIMIT, False, ResultState.RETURNED)
            if (self.profile.version.startswith('openai-') and response.usage.input_tokens is not None and
                    response.usage.input_tokens > request.input_tokens):
                failure = ModelFailure(ErrorCode.INPUT_LIMIT, False, ResultState.RETURNED)
        retry_delay = 0
        retry_at = None
        if failure and failure.retryable:
            retry_delay = max(200_000 * (2 ** (request.attempt_no - 1)), failure.retry_after_us or 0)
            now = self.clock.now()
            if failure.retry_after_us is not None and (
                    failure.retry_after_us > 2_000_000 or
                    now.monotonic_us + failure.retry_after_us >= task_end):
                failure = replace(failure, code=ErrorCode.DEFERRED, retryable=False)
            elif request.attempt_no >= 3 or now.monotonic_us + retry_delay >= task_end:
                failure = replace(failure, retryable=False)
            else:
                retry_at = now.utc_us + retry_delay
        usage = response.usage if response else None
        actual_cost = None
        if (usage and usage.input_tokens is not None and usage.output_tokens is not None
                and usage.cached_input_tokens is not None and self.profile.price is not None):
            actual_cost = self.profile.price.charge(usage.input_tokens, usage.cached_input_tokens, usage.output_tokens)
        actual_input = ((usage.input_tokens if usage else None)
                        if self.profile.version.startswith('openai-') else request.input_tokens)
        actual = {"input_tokens": actual_input, "input_bytes": len(canonical_json(request.input.payload()).encode("utf-8")),
                  "output_tokens": output_tokens, "output_bytes": output_bytes, "cost_nano_usd": actual_cost}
        # Failure body is never accepted/persisted as valid model content. usage
        # remains in the outcome only for successful transport envelopes.
        result = CallResult(request.attempt_id, request.attempt_no, response if failure is None else None,
                            failure, request.input_tokens, output_tokens, retry_at,
                            reported_usage=usage)
        return result, actual, retry_delay if retry_at is not None else 0

    async def dispatch_reserved(self, runtime, attempt_id, project_id, *, io, cancel, boundary):
        """Runtime-only single handoff of an already durable reserved attempt.

        A replayed intent is never a permit. This port does not create attempts,
        retry, validate decisions, or infer remote execution from observer data.
        """
        from ..runtime.context import restore_input
        if runtime.db is not self.db or runtime.budget is not self.budget:
            raise InvalidInput('Runtime and Gateway must share the budget authority')
        saved = await io.call(runtime.invocation, attempt_id, project_id)
        att, inv = saved['attempt'], saved['invocation']
        if att['result_json'] is not None:
            return CallResult.from_payload(json.loads(att['result_json']), replayed=True)
        if att['dispatch_state'] != 'reserved':
            raise InvalidState('unknown intent cannot be dispatched again')
        from .contracts import request_input_tokens
        restored = restore_input(json.loads(inv['request_json']))
        if request_input_tokens(restored, self.profile, self.counter) > saved['input_tokens']:
            raise InvalidInput('CONTEXT_BUDGET_EXCEEDED')
        await io.call(self.budget.authorize_dispatch, self.command_id(inv['invocation_id'], 'dispatch'),
                      attempt_id, project_id)
        await boundary('after_intent', att['task_id'])
        if not await io.call(self.budget.consume_dispatch_permit, attempt_id, project_id):
            raise InvalidState('no consumable Runtime permit')
        now = self.clock.now()
        deadline = now.monotonic_us + inv['deadline_at_us'] - now.utc_us
        if inv['origin_epoch'] == self.db.epoch:
            deadline = min(deadline, inv['deadline_monotonic_us'])
        request = ModelRequest(att['task_id'], project_id, saved['action'], attempt_id, att['step_id'],
            att['context_version'], att['attempt_no'], self.profile.version, inv['request_hash'],
            restore_input(json.loads(inv['request_json'])), saved['input_tokens'], deadline)
        interrupted = False
        try:
            response, failure = await self._guarded_complete(request, cancel, io=io)
        except asyncio.CancelledError:
            response, failure = None, ModelFailure(ErrorCode.CANCELLED, False, ResultState.UNKNOWN)
            interrupted = True
        await boundary('after_adapter', att['task_id'])
        await io.call(runtime.store_result, self.command_id(inv['invocation_id'], 'result'), attempt_id,
                      project_id, counter=self.counter, response=response, failure=failure)
        await boundary('after_result', att['task_id'])
        saved = await io.call(runtime.invocation, attempt_id, project_id)
        if interrupted:
            raise asyncio.CancelledError()
        return CallResult.from_payload(json.loads(saved['attempt']['result_json']))
