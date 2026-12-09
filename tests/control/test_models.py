"""Batch-two adapter tests. No real inference, Agent Runtime or network."""
import asyncio
from dataclasses import replace
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from agent_task_platform.budget.pricing import SyntheticPrice
from agent_task_platform.budget.service import BudgetRepository
from agent_task_platform.clock import ManualClock, SystemClock
from agent_task_platform.domain.errors import BudgetExceeded, CommitUnknown, Conflict, InvalidInput, InvalidState
from agent_task_platform.domain.types import BudgetLimits, ExecutionStatus as S, TaskInput
from agent_task_platform.models.contracts import (ErrorCode, FakeTokenCounter, Message, ModelInput,
    ModelProfile, ModelResponse, ResultState, Usage)
from agent_task_platform.models.gateway import ModelGateway
from agent_task_platform.models.scripted import FakeModel, FakeStep, Fault
from agent_task_platform.persistence.database import Database
from runtime_bootstrap import preloop
from agent_task_platform.persistence.repositories import TaskRepository


class ModelCase(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.tmp = TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.clock = ManualClock()
        self.db = preloop(lambda: Database(Path(self.tmp.name) / "models.db", clock=self.clock))()
        self.addCleanup(lambda: self.db.close())
        self.tasks = TaskRepository(self.db)
        self.budget = BudgetRepository(self.db)
        self.tasks.register_project("project", "p")
        self.task = self.tasks.submit("submit", TaskInput("p", "key", "synthetic investigation")).result["task_id"]
        self.input = ModelInput((Message("user", "synthetic request"),), max_output_tokens=10, max_output_bytes=100)
        self.response = ModelResponse("{}", Usage(10, 2, 0))
        self.counter = FakeTokenCounter(((self.input, 10),), (("{}", 2), ("not JSON", 4), ("x" * 101, 3)))
        self.profile = ModelProfile(price=SyntheticPrice("synthetic-v1", 1_000_000, 200_000, 1_000_000))
        self.fake = None
        self.gateway = None

    def setup_gateway(self, steps, *, profile=None, counter=None, task_budget=None, model_input=None):
        if task_budget is not None:
            # Existing first task still occupies one slot; this is the second.
            self.task = self.tasks.submit("other-submit", TaskInput("p", "other-key", "synthetic investigation",
                                                                   budget=task_budget)).result["task_id"]
        self.input = model_input or self.input
        self.fake = FakeModel(self.clock, tuple(steps))
        self.gateway = ModelGateway(self.budget, self.fake, profile or self.profile,
                                    counter or self.counter, self.clock)
        return self.gateway

    async def call(self, invocation="call-1", action="plan", *, cancel=None, model_input=None):
        return await self.gateway.call(invocation, self.task, "p", action, model_input or self.input, cancel=cancel)

    async def start(self, invocation="call-1", action="plan", *, cancel=None):
        self.fake.received.clear()
        work = asyncio.create_task(self.call(invocation, action, cancel=cancel))
        await asyncio.wait_for(self.fake.received.wait(), 2)
        return work

    async def finish(self, work):
        return await asyncio.wait_for(work, 2)

    def assert_consistent(self):
        self.assertEqual(self.tasks.check_invariants(), [])
        self.assertFalse(self.fake.active_attempts)


class ContractTests(unittest.TestCase):
    def test_usage_missing_and_explicit_zero_are_distinct(self):
        self.assertIsNone(Usage().input_tokens)
        self.assertEqual(Usage(0, 0, 0).input_tokens, 0)
        for usage in ((-1, 0, 0), (True, 0, 0), (1, 1, 2), (None, 1, 0)):
            with self.subTest(usage=usage), self.assertRaises(InvalidInput):
                Usage(*usage)

    def test_inputs_and_profiles_are_validated(self):
        with self.assertRaises(InvalidInput):
            Message("tool", "no tool execution here")
        with self.assertRaises(InvalidInput):
            ModelInput([Message("user", "x")])
        with self.assertRaises(InvalidInput):
            ModelProfile(version="cloud-v1")
        with self.assertRaises(InvalidInput):
            ModelProfile(timeout_us=30_000_001)
        with self.assertRaises(InvalidInput):
            FakeStep(fault="untyped")

    def test_counter_never_estimates_unknown_text(self):
        model_input = ModelInput((Message("user", "test"),))
        counter = FakeTokenCounter(((model_input, 17),), (("result", 4),))
        self.assertEqual(counter.count_input(model_input), 17)
        self.assertEqual(counter.count_output("result"), 4)
        with self.assertRaises(InvalidInput):
            counter.count_output("unknown")
        with self.assertRaises(InvalidInput):
            FakeTokenCounter(((model_input, 1), (model_input, 2)), ())


class ModelTests(ModelCase):
    async def test_success_records_response_usage_and_one_accounting_effect(self):
        self.setup_gateway([FakeStep(response=self.response)])
        result = await self.call()
        self.assertIsNone(result.failure)
        self.assertEqual(result.response.text, "{}")
        self.assertEqual(result.local_input_tokens, 10)
        self.assertEqual(result.local_output_tokens, 2)
        attempt = self.budget.attempt(result.attempt_id, "p")
        self.assertEqual(attempt["completion_state"], "returned")
        self.assertEqual(json.loads(attempt["provider_usage_json"])["input_tokens"], 10)
        self.assertEqual(json.loads(attempt["result_json"])["response"]["text"], "{}")
        self.assertEqual(self.budget.cost_summary(self.task, "p")["total_amount"], 12)
        for _ in range(5):
            replay = await self.call()
            self.assertTrue(replay.replayed)
            self.assertEqual(replay.attempt_id, result.attempt_id)
        self.assertEqual(len(self.fake.receipts), 1)
        self.assertEqual(self.budget.cost_summary(self.task, "p")["total_amount"], 12)
        self.assert_consistent()

    async def test_predefined_response_sequence_has_no_auto_retry(self):
        self.setup_gateway([FakeStep(response=self.response), FakeStep(response=ModelResponse("not JSON", Usage(10, 4, 0)))])
        one = await self.call("one", "plan")
        two = await self.call("two", "report")
        self.assertEqual([one.response.text, two.response.text], ["{}", "not JSON"])
        self.assertEqual(len(self.fake.receipts), 2)
        # Text JSON validity belongs to future Runtime, not transport adapter.
        self.assertIsNone(two.failure)
        self.assert_consistent()

    async def test_missing_usage_is_not_zero_and_fee_stays_unknown(self):
        self.setup_gateway([FakeStep(response=ModelResponse("{}"))])
        result = await self.call()
        self.assertIsNone(result.response.usage.input_tokens)
        self.assertIsNone(result.response.usage.output_tokens)
        self.assertEqual(result.local_output_tokens, 2)
        self.assertEqual(result.local_input_tokens, 10)
        summary = self.budget.cost_summary(self.task, "p")
        self.assertIsNone(summary["total_amount"])
        self.assertEqual(summary["outstanding_upper_bound"], 20)
        stored = json.loads(self.budget.attempt(result.attempt_id, "p")["provider_usage_json"])
        self.assertIsNone(stored["input_tokens"])
        self.assert_consistent()

    async def test_partial_usage_cached_count_unknown_does_not_invent_cost(self):
        self.setup_gateway([FakeStep(response=ModelResponse("{}", Usage(10, 2, None)))])
        await self.call()
        self.assertIsNone(self.budget.cost_summary(self.task, "p")["total_amount"])
        self.assert_consistent()

    async def test_timeout_after_model_started_preserves_unknown_reservation(self):
        self.setup_gateway([FakeStep(fault=Fault.TIMEOUT)])
        work = await self.start()
        self.assertTrue(self.fake.receipts[0].execution_started)
        self.clock.advance(30_000_000)
        result = await self.finish(work)
        self.assertEqual(result.failure.code, ErrorCode.TIMEOUT)
        self.assertEqual(result.failure.result_state, ResultState.UNKNOWN)
        self.assertTrue(result.failure.retryable)
        self.assertEqual(len(self.fake.receipts), 1)
        with self.assertRaises(InvalidState):
            self.budget.release_unsent("bad-release", result.attempt_id, "p")
        self.assertEqual(self.budget.cost_summary(self.task, "p")["outstanding_upper_bound"], 20)
        rows = {r["resource"]: r for r in self.budget.attempt(result.attempt_id, "p")["resources"]}
        self.assertIsNone(rows["output_tokens"]["actual_amount"])
        self.assertEqual(rows["output_tokens"]["state"], "unknown")
        self.assert_consistent()

    async def test_response_exactly_at_deadline_is_unknown_timeout(self):
        self.setup_gateway([FakeStep(response=self.response, delay_us=30_000_000)])
        work = await self.start()
        self.clock.advance(30_000_000)
        result = await self.finish(work)
        self.assertEqual(result.failure.code, ErrorCode.TIMEOUT)
        self.assertIsNone(self.budget.cost_summary(self.task, "p")["total_amount"])
        self.assert_consistent()

    async def test_response_before_deadline_returns_normally(self):
        self.setup_gateway([FakeStep(response=self.response, delay_us=100)])
        work = await self.start()
        self.clock.advance(100)
        self.assertIsNone((await self.finish(work)).failure)
        self.assert_consistent()

    async def test_each_injected_failure_has_safe_persisted_classification(self):
        expected = {Fault.RATE_LIMIT: ErrorCode.RATE_LIMITED, Fault.UNAVAILABLE: ErrorCode.UNAVAILABLE,
                    Fault.AUTHENTICATION: ErrorCode.AUTHENTICATION, Fault.TRANSPORT: ErrorCode.TRANSPORT,
                    Fault.EXCEPTION: ErrorCode.ADAPTER_EXCEPTION, Fault.INVALID_RESPONSE: ErrorCode.INVALID_RESPONSE,
                    Fault.UNKNOWN_RESULT: ErrorCode.RESULT_UNKNOWN}
        self.setup_gateway([FakeStep(fault=f) for f in expected])
        for index, (fault, code) in enumerate(expected.items()):
            with self.subTest(fault=fault):
                result = await self.call(f"fault-{index}", f"action-{index}")
                self.assertEqual(result.failure.code, code)
                attempt = self.budget.attempt(result.attempt_id, "p")
                self.assertEqual(attempt["error_code"], code)
                self.assertNotIn("synthetic sensitive", attempt["result_json"])
                self.assertIsNone(json.loads(attempt["provider_usage_json"])["input_tokens"])
        self.assertEqual(len(self.fake.receipts), len(expected))
        self.assert_consistent()

    async def test_rate_limit_retry_backoff_is_persistent_and_bounded(self):
        self.setup_gateway([FakeStep(fault=Fault.RATE_LIMIT, retry_after_us=500_000), FakeStep(response=self.response)])
        result = await self.call("initial")
        self.assertTrue(result.failure.retryable)
        self.assertEqual(result.retry_at_us, self.clock.now().utc_us + 500_000)
        with self.assertRaises(InvalidState):
            await self.call("too-early")
        self.assertEqual(len(self.fake.receipts), 1)
        # Build a new Gateway to prove backoff is not just an in-memory flag.
        self.gateway = ModelGateway(self.budget, self.fake, self.profile, self.counter, self.clock)
        self.clock.advance(500_000)
        result2 = await self.call("explicit-retry")
        self.assertEqual(result2.attempt_no, 2)
        self.assertIsNone(result2.failure)
        summary = self.budget.cost_summary(self.task, "p")
        self.assertIsNone(summary["total_amount"])  # 429 did not prove zero billing.
        self.assertEqual(summary["known_subtotal"], 12)
        self.assertEqual(summary["outstanding_upper_bound"], 20)
        self.assert_consistent()

    async def test_long_retry_after_defers_without_early_retry(self):
        self.setup_gateway([FakeStep(fault=Fault.RATE_LIMIT, retry_after_us=120_000_000)])
        result = await self.call()
        self.assertEqual(result.failure.code, ErrorCode.DEFERRED)
        self.assertFalse(result.failure.retryable)
        self.clock.advance(2_000_000)
        with self.assertRaises(InvalidState):
            await self.call("no-early-retry")
        self.assertEqual(len(self.fake.receipts), 1)
        self.assert_consistent()

    async def test_retry_after_beyond_remaining_deadline_is_deferred(self):
        self.setup_gateway([FakeStep(fault=Fault.RATE_LIMIT, retry_after_us=1_000_000)],
                           task_budget=BudgetLimits(duration_us=500_000))
        result = await self.call()
        self.assertEqual(result.failure.code, ErrorCode.DEFERRED)
        self.assertFalse(result.failure.retryable)
        self.assertEqual(result.failure.retry_after_us, 1_000_000)
        self.assertIsNone(result.retry_at_us)
        self.assert_consistent()

    async def test_three_attempt_limit_even_with_extra_script_entries(self):
        self.setup_gateway([FakeStep(fault=Fault.UNAVAILABLE) for _ in range(4)])
        for n in range(3):
            if n:
                self.clock.advance(200_000 * (2 ** (n - 1)))
            result = await self.call(f"retry-{n}")
            self.assertEqual(result.attempt_no, n + 1)
        self.assertFalse(result.failure.retryable)
        with self.assertRaises(InvalidState):
            await self.call("fourth")
        self.assertEqual(len(self.fake.receipts), 3)
        self.assert_consistent()

    async def test_retry_rechecks_remaining_fee_budget(self):
        self.setup_gateway([FakeStep(fault=Fault.UNKNOWN_RESULT), FakeStep(response=self.response)],
                           task_budget=BudgetLimits(cost_nano_usd=20))
        first = await self.call("first")
        self.clock.advance(200_000)
        with self.assertRaises(BudgetExceeded):
            await self.call("retry")
        self.assertEqual(len(self.fake.receipts), 1)
        self.assertEqual(self.budget.cost_summary(self.task, "p")["outstanding_upper_bound"], 20)
        self.assert_consistent()

    async def test_retry_rechecks_remaining_attempt_budget(self):
        self.setup_gateway([FakeStep(fault=Fault.UNAVAILABLE), FakeStep(response=self.response)],
                           task_budget=BudgetLimits(model_attempts=1))
        await self.call("first")
        self.clock.advance(200_000)
        with self.assertRaises(BudgetExceeded):
            await self.call("retry")
        self.assertEqual(len(self.fake.receipts), 1)

    async def test_retry_cannot_change_original_request_or_deadline(self):
        self.setup_gateway([FakeStep(fault=Fault.UNAVAILABLE), FakeStep(response=self.response)])
        await self.call("first")
        self.clock.advance(200_000)
        with self.assertRaises(Conflict):
            await self.call("retry", model_input=replace(self.input, deadline_at_us=self.clock.now().utc_us + 100_000_000))
        self.assertEqual(len(self.fake.receipts), 1)

    async def test_absolute_task_deadline_wins_over_new_attempt_timeout(self):
        self.setup_gateway([FakeStep(fault=Fault.TIMEOUT)], task_budget=BudgetLimits(duration_us=500_000))
        work = await self.start()
        self.clock.advance(500_000)
        result = await self.finish(work)
        self.assertEqual(result.failure.code, ErrorCode.TIMEOUT)
        self.assertFalse(result.failure.retryable)
        with self.assertRaises(InvalidState):
            await self.call("after-task-deadline")
        self.assertEqual(len(self.fake.receipts), 1)

    async def test_explicit_request_deadline_and_no_extension_by_retry(self):
        model_input = replace(self.input, deadline_at_us=self.clock.now().utc_us + 1_000_000)
        counter = FakeTokenCounter(((model_input, 10),), (("{}", 2),))
        self.setup_gateway([FakeStep(fault=Fault.UNAVAILABLE), FakeStep(fault=Fault.TIMEOUT)],
                           model_input=model_input, counter=counter)
        await self.call("first")
        self.clock.advance(200_000)
        work = await self.start("second")
        self.clock.advance(800_000)
        result = await self.finish(work)
        self.assertEqual(result.failure.code, ErrorCode.TIMEOUT)
        self.assertFalse(result.failure.retryable)
        self.assertEqual(len(self.fake.receipts), 2)

    async def test_expired_request_never_reserves_or_reaches_adapter(self):
        model_input = replace(self.input, deadline_at_us=self.clock.now().utc_us)
        self.setup_gateway([FakeStep(response=self.response)], model_input=model_input)
        with self.assertRaises(InvalidState):
            await self.call()
        with self.db.read() as conn:
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM attempts").fetchone()[0], 0)
        self.assertFalse(self.fake.receipts)

    async def test_expiry_during_dispatch_does_not_start_adapter_or_release_intent(self):
        self.setup_gateway([FakeStep(response=self.response)])
        consume = self.budget.consume_dispatch_permit
        def consume_and_expire(*args):
            permitted = consume(*args)
            self.clock.advance(self.profile.timeout_us)
            return permitted
        with patch.object(self.budget, "consume_dispatch_permit", side_effect=consume_and_expire):
            result = await self.call()
        self.assertEqual(result.failure.code, ErrorCode.TIMEOUT)
        self.assertEqual(result.failure.result_state, ResultState.UNKNOWN)
        self.assertFalse(self.fake.receipts)
        with self.assertRaises(InvalidState):
            self.budget.release_unsent("cannot-release-intent", result.attempt_id, "p")
        self.assertEqual(self.budget.cost_summary(self.task, "p")["outstanding_upper_bound"], 20)
        self.assert_consistent()

    async def test_output_byte_limit_rejects_content_and_records_breach(self):
        self.setup_gateway([FakeStep(response=ModelResponse("x" * 101, Usage(10, 3, 0)))])
        result = await self.call()
        self.assertEqual(result.failure.code, ErrorCode.OUTPUT_LIMIT)
        self.assertIsNone(result.response)
        self.assertTrue(any(b["breached"] for b in self.budget.balances(self.task, "p")))
        self.assert_consistent()

    async def test_finish_reason_length_is_not_accepted_as_complete_response(self):
        self.setup_gateway([FakeStep(response=ModelResponse("{}", Usage(10, 2, 0), finish_reason="length"))])
        result = await self.call()
        self.assertEqual(result.failure.code, ErrorCode.OUTPUT_LIMIT)
        self.assertIsNone(result.response)
        self.assert_consistent()

    async def test_unregistered_output_has_unknown_local_count_not_zero(self):
        self.setup_gateway([FakeStep(response=ModelResponse("unregistered content"))])
        result = await self.call()
        self.assertEqual(result.failure.code, ErrorCode.INVALID_RESPONSE)
        self.assertIsNone(result.local_output_tokens)
        self.assertIsNone(result.response)
        self.assert_consistent()

    async def test_output_token_limit_records_breach_and_refuses_new_attempt(self):
        counter = FakeTokenCounter(((self.input, 10),), (("{}", 11),))
        self.setup_gateway([FakeStep(response=ModelResponse("{}", Usage(10, 11, 0)))], counter=counter)
        result = await self.call()
        self.assertEqual(result.failure.code, ErrorCode.OUTPUT_LIMIT)
        self.assertTrue(any(b["breached"] for b in self.budget.balances(self.task, "p")))
        with self.assertRaises(BudgetExceeded):
            await self.call("new", "new-action")
        self.assertEqual(len(self.fake.receipts), 1)

    async def test_context_limit_unknown_input_and_profile_mismatch_are_predispatch(self):
        self.setup_gateway([FakeStep(response=self.response)], counter=FakeTokenCounter(((self.input, 6145),), ()))
        with self.assertRaises(InvalidInput):
            await self.call()
        self.gateway = ModelGateway(self.budget, self.fake, replace(self.profile, version="scripted-other"), self.counter, self.clock)
        with self.assertRaises(Conflict):
            await self.call()
        self.gateway = ModelGateway(self.budget, self.fake, self.profile, FakeTokenCounter((), ()), self.clock)
        with self.assertRaises(InvalidInput):
            await self.call()
        self.assertFalse(self.fake.receipts)

    async def test_missing_price_only_allowed_without_fee_hard_limit(self):
        self.setup_gateway([FakeStep(response=self.response)], profile=replace(self.profile, price=None))
        with self.assertRaises(InvalidInput):
            await self.call()
        self.assertFalse(self.fake.receipts)
        self.setup_gateway([FakeStep(response=self.response)], profile=replace(self.profile, price=None),
                           task_budget=BudgetLimits(cost_nano_usd=None))
        await self.call()
        summary = self.budget.cost_summary(self.task, "p")
        self.assertIsNone(summary["total_amount"])
        self.assertIsNone(summary["outstanding_upper_bound"])

    async def test_event_cancellation_keeps_unknown_fee_and_cleans_local_wait(self):
        self.setup_gateway([FakeStep(fault=Fault.TIMEOUT)])
        cancel = asyncio.Event()
        work = await self.start(cancel=cancel)
        cancel.set()
        result = await self.finish(work)
        self.assertEqual(result.failure.code, ErrorCode.CANCELLED)
        self.assertIsNone(self.budget.cost_summary(self.task, "p")["total_amount"])
        self.assert_consistent()

    async def test_coroutine_cancellation_persists_unknown_before_propagating(self):
        self.setup_gateway([FakeStep(fault=Fault.TIMEOUT)])
        work = await self.start()
        work.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await work
        attempt_id = self.fake.receipts[0].attempt_id
        attempt = self.budget.attempt(attempt_id, "p")
        self.assertEqual(attempt["completion_state"], "interrupted")
        self.assertEqual(attempt["error_code"], ErrorCode.CANCELLED)
        self.assertIsNone(self.budget.cost_summary(self.task, "p")["total_amount"])
        self.assert_consistent()

    async def test_pre_cancelled_call_does_not_reserve(self):
        self.setup_gateway([FakeStep(response=self.response)])
        cancel = asyncio.Event(); cancel.set()
        with self.assertRaises(InvalidState):
            await self.call(cancel=cancel)
        self.assertFalse(self.fake.receipts)
        with self.db.read() as conn:
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM attempts").fetchone()[0], 0)

    async def test_concurrent_same_invocation_reaches_fake_once(self):
        self.setup_gateway([FakeStep(fault=Fault.TIMEOUT)])
        first = await self.start()
        with self.assertRaises(InvalidState):
            await self.call()
        self.clock.advance(30_000_000)
        await self.finish(first)
        self.assertEqual(len(self.fake.receipts), 1)
        replay = await self.call()
        self.assertTrue(replay.replayed)

    async def test_invocation_replay_after_reopen_does_not_call_adapter(self):
        self.setup_gateway([FakeStep(response=self.response)])
        first = await self.call()
        self.db.close()
        self.db = preloop(lambda: Database(Path(self.tmp.name) / "models.db", clock=self.clock))()
        self.tasks = TaskRepository(self.db); self.budget = BudgetRepository(self.db)
        self.gateway = ModelGateway(self.budget, self.fake, self.profile, self.counter, self.clock)
        replay = await self.call()
        self.assertTrue(replay.replayed)
        self.assertEqual(replay.attempt_id, first.attempt_id)
        self.assertEqual(len(self.fake.receipts), 1)
        self.assertEqual(self.budget.cost_summary(self.task, "p")["total_amount"], 12)

    async def test_conflicting_invocation_reuse_cannot_change_input(self):
        self.setup_gateway([FakeStep(response=self.response)])
        await self.call()
        with self.assertRaises(Conflict):
            await self.call(model_input=replace(self.input, messages=(Message("user", "different"),)))
        self.assertEqual(len(self.fake.receipts), 1)

    async def test_atomic_result_commit_rollback_and_retry_receipt_reconciliation(self):
        self.setup_gateway([FakeStep(response=self.response)])
        result_command = self.gateway.command_id("call-1", "result")
        def fail(phase, command):
            if phase == "after_commit_before_receipt" and command == result_command:
                raise OSError("synthetic lost outcome receipt")
        self.db.fault_hook = fail
        with self.assertRaises(CommitUnknown):
            await self.call()
        self.db.fault_hook = None
        self.db.reconcile(result_command)
        replay = await self.call()
        self.assertTrue(replay.replayed)
        self.assertEqual(len(self.fake.receipts), 1)
        self.assertEqual(self.budget.cost_summary(self.task, "p")["total_amount"], 12)
        self.assert_consistent()

    async def test_failed_outcome_transaction_leaves_all_usage_reserved(self):
        self.setup_gateway([FakeStep(response=self.response)])
        command = self.gateway.command_id("call-1", "result")
        def fail(phase, cmd):
            if phase == "before_commit" and cmd == command:
                raise RuntimeError("synthetic before outcome commit")
        self.db.fault_hook = fail
        with self.assertRaises(RuntimeError):
            await self.call()
        self.db.fault_hook = None
        attempt_id = self.fake.receipts[0].attempt_id
        self.assertIsNone(self.budget.attempt(attempt_id, "p")["result_json"])
        self.assertIsNone(self.budget.cost_summary(self.task, "p")["total_amount"])
        with self.assertRaises(InvalidState):
            await self.call()
        with self.assertRaises(InvalidState):
            self.budget.release_unsent("bad", attempt_id, "p")
        self.assert_consistent()

    async def test_late_result_records_usage_without_overwriting_terminal_checkpoint(self):
        self.setup_gateway([FakeStep(response=self.response, delay_us=100)])
        work = await self.start()
        self.tasks.finish("finish", self.task, "p", expected_version=self.tasks.get(self.task, "p").version,
                          status=S.FAILED, error_code="CONTROL_FAILURE")
        before = self.tasks.get(self.task, "p").version
        with self.db.read() as conn:
            before_step = tuple(conn.execute("SELECT status,next_eligible_at,output_ref FROM steps WHERE task_id=?",
                                             (self.task,)).fetchone())
        self.clock.advance(100)
        await self.finish(work)
        self.assertEqual(self.tasks.get(self.task, "p").execution_status, S.FAILED)
        self.assertEqual(self.tasks.get(self.task, "p").version, before)
        with self.db.read() as conn:
            phase = conn.execute("SELECT c.phase FROM checkpoints c JOIN tasks t ON c.task_id=t.task_id "
                                 "AND c.revision=t.checkpoint_revision WHERE t.task_id=?", (self.task,)).fetchone()[0]
            self.assertEqual(phase, "terminal")
            self.assertEqual(tuple(conn.execute("SELECT status,next_eligible_at,output_ref FROM steps WHERE task_id=?",
                                                (self.task,)).fetchone()), before_step)
        self.assertEqual(self.budget.cost_summary(self.task, "p")["total_amount"], 12)
        self.assert_consistent()

    async def test_script_exhaustion_is_explicit_and_nonretryable(self):
        self.setup_gateway([])
        result = await self.call()
        self.assertEqual(result.failure.code, ErrorCode.SCRIPT_EXHAUSTED)
        self.assertFalse(result.failure.retryable)
        self.assertIsNone(self.budget.cost_summary(self.task, "p")["total_amount"])
        self.assert_consistent()

    async def test_manual_clock_wait_cancellation_leaves_no_waiters(self):
        wait = asyncio.create_task(self.clock.sleep_until(100))
        await asyncio.sleep(0)
        wait.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await wait
        self.clock.advance(100)
        self.assertEqual(len(self.clock._waiters), 0)
        now = SystemClock().now().monotonic_us
        await SystemClock().sleep_until(now)

    async def test_no_network_used_for_a_complete_call(self):
        self.setup_gateway([FakeStep(response=self.response)])
        with patch("socket.create_connection", side_effect=AssertionError("network forbidden")):
            result = await self.call()
        self.assertIsNone(result.failure)
        self.assert_consistent()

    async def test_actual_system_clock_deadline_cleans_fake_without_time_advance(self):
        self.db.close()
        self.clock = SystemClock()
        self.db = preloop(lambda: Database(Path(self.tmp.name) / "system-clock.db", clock=self.clock))()
        self.tasks = TaskRepository(self.db); self.budget = BudgetRepository(self.db)
        self.tasks.register_project("project", "p")
        self.task = self.tasks.submit("submit", TaskInput("p", "key", "synthetic investigation")).result["task_id"]
        self.setup_gateway([FakeStep(fault=Fault.TIMEOUT)], profile=replace(self.profile, timeout_us=20_000))
        start = self.clock.now().monotonic_us
        result = await self.call()
        elapsed = self.clock.now().monotonic_us - start
        self.assertEqual(result.failure.code, ErrorCode.TIMEOUT)
        self.assertGreaterEqual(elapsed, 20_000)
        self.assertLess(elapsed, 2_000_000)
        self.assert_consistent()

    async def test_same_outcome_with_different_usage_cannot_silently_settle_again(self):
        self.setup_gateway([FakeStep(response=self.response)])
        result = await self.call()
        attempt = self.budget.attempt(result.attempt_id, "p")
        with self.assertRaises(Conflict):
            self.budget.commit_model_result("tampered-usage", result.attempt_id, "p",
                result=json.loads(attempt["result_json"]),
                actual={"input_tokens": 10, "input_bytes": 1, "output_tokens": 2,
                        "output_bytes": 2, "cost_nano_usd": 100},
                error_code=None, retryable=False)
        self.assertEqual(self.budget.cost_summary(self.task, "p")["total_amount"], 12)
        self.assert_consistent()


if __name__ == "__main__":
    unittest.main()
