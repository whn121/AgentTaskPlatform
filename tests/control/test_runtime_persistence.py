from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import unittest

from agent_task_platform.domain.errors import BudgetExceeded, CommitUnknown, Conflict, InvalidInput, InvalidState, SchemaError
from agent_task_platform.domain.types import BudgetLimits, Reservation, ExecutionStatus as S
from agent_task_platform.models.contracts import ModelFailure, ModelResponse, ErrorCode, ResultState, Usage
from agent_task_platform.persistence.database import Database
from agent_task_platform.runtime.checkpoints import Checkpoint, CheckpointError, CheckpointVersionError
from agent_task_platform.runtime.decisions import DecisionError
from agent_task_platform.runtime.storage import load_checkpoint
from runtime_support import Control, INPUT, PLAN, REPORT, BAD, SCHEMA_BAD


class RuntimeCase(unittest.TestCase):
    def setUp(self):
        self.tmp = TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.c = Control(self.tmp.name)
        self.addCleanup(lambda: self.c.db.close())

    def checkpoint(self):
        with self.c.db.read() as conn:
            return load_checkpoint(conn, self.c.task)

    def prepared(self):
        return self.c.prepare().result["attempt_id"]

    def result(self, text=PLAN):
        attempt = self.prepared()
        self.c.grant(attempt)
        self.c.store(attempt, text)
        return attempt

    def counts(self):
        with self.c.db.read() as conn:
            return {name: conn.execute("SELECT COUNT(*) FROM " + name).fetchone()[0] for name in
                    ("runtime_rounds", "runtime_results", "runtime_decisions", "plans", "reports", "budget_ledger")}


class CheckpointTests(RuntimeCase):
    def test_roundtrip_and_no_mutable_alias(self):
        cp = self.checkpoint()
        self.assertEqual(Checkpoint.loads(cp.dumps()), cp)
        data = cp.payload
        data["schema_version"] = 99
        self.assertEqual(cp.payload["schema_version"], 1)

    def test_version_and_field_matrix(self):
        for key, value in (("schema_version", 2), ("runtime_protocol_version", True),
                           ("next_operation", "shell"), ("revision", True), ("config_hash", "x")):
            data = self.checkpoint().payload
            data[key] = value
            with self.subTest(key=key), self.assertRaises(CheckpointError):
                Checkpoint(data)
        data = self.checkpoint().payload
        del data["retry"]
        with self.assertRaises(CheckpointError):
            Checkpoint(data)
        with self.assertRaises(CheckpointError):
            Checkpoint.loads('{"schema_version":1,"schema_version":2}')

    def test_partial_refs_and_phase_matrix(self):
        mutations = [lambda p: p["owner"].update(slot_id=None),
                     lambda p: p["round"].update(completed_decisions=1),
                     lambda p: p["input"].update(revision=1),
                     lambda p: p["actions"].update(pending_ids=["tool"]),
                     lambda p: p.update(runtime_phase="validate_result", next_operation="validate_result"),
                     lambda p: p["time"].update(task_end_monotonic_us=1)]
        for mutation in mutations:
            data = self.checkpoint().payload
            mutation(data)
            with self.subTest(data=data), self.assertRaises(CheckpointError):
                Checkpoint(data)

    def test_every_transaction_retains_full_checkpoint(self):
        attempt = self.prepared()
        self.assertEqual(self.checkpoint().payload["runtime_phase"], "await_model")
        self.c.grant(attempt)
        self.assertEqual(self.checkpoint().payload["call"]["dispatch_state"], "intent")
        self.c.store(attempt)
        self.assertEqual(self.checkpoint().payload["runtime_phase"], "validate_result")
        self.c.accept(attempt)
        cp = self.checkpoint().payload
        self.assertEqual(cp["runtime_phase"], "need_decision")
        self.assertEqual(cp["plan"]["version"], 1)
        self.c.report()
        cp = self.checkpoint().payload
        self.assertEqual(cp["runtime_phase"], "terminal")
        self.assertEqual(cp["plan"]["version"], 1)
        self.assertIsNotNone(cp["report"]["accepted_ref"])
        self.assertEqual(self.c.tasks.check_invariants(), [])

    def test_unknown_version_blocks_recovery_without_fallback(self):
        # Trusted fault injection simulates corrupt/foreign persisted protocol.
        with sqlite3.connect(self.c.db.path) as conn:
            conn.execute("DROP TRIGGER runtime_checkpoint_frozen")
            row = conn.execute("SELECT payload_json FROM checkpoints WHERE task_id=? ORDER BY revision DESC LIMIT 1", (self.c.task,)).fetchone()
            obj = json.loads(row[0]); obj["schema_version"] = 99
            conn.execute("UPDATE checkpoints SET payload_json=? WHERE task_id=? AND revision=(SELECT checkpoint_revision FROM tasks WHERE task_id=?)",
                         (json.dumps(obj), self.c.task, self.c.task))
        before = self.counts()
        with self.assertRaises(CheckpointVersionError):
            self.c.runtime.recovery_view(self.c.task, "p")
        with self.assertRaises(CheckpointVersionError):
            self.c.prepare()
        self.assertEqual(before, self.counts())


class PersistenceTests(RuntimeCase):
    def test_prepare_replay_and_legacy_budget_cannot_bypass(self):
        version = self.c.version
        receipt = self.c.prepare()
        again = self.c.runtime.prepare("prepare-plan", self.c.task, "p", expected_version=version,
            invocation_id="plan-call", model_input=INPUT, profile=self.c.profile, counter=self.c.counter)
        self.assertTrue(again.replayed)
        self.assertEqual(receipt.result, again.result)
        with self.assertRaises(InvalidState):
            self.c.runtime.budget.reserve("bypass", self.c.task, "p", expected_version=self.c.version,
                logical_action_id="bypass", request_hash="h", reservation=Reservation(1, 1))
        self.assertEqual(self.counts()["runtime_rounds"], 1)

    def test_no_acceptance_without_persisted_model_result(self):
        attempt = self.prepared()
        self.c.grant(attempt)
        with self.assertRaises(InvalidState):
            self.c.accept(attempt)
        self.assertEqual(self.c.runtime.recovery_view(self.c.task, "p")["action"], "fail_unknown")
        self.c.runtime.fail_unknown("unknown", self.c.task, "p", expected_version=self.c.version)
        self.assertEqual(self.c.tasks.get(self.c.task, "p").execution_status, S.FAILED)
        self.assertIsNone(self.c.runtime.budget.cost_summary(self.c.task, "p")["total_amount"])
        with self.assertRaises(InvalidState):
            self.c.prepare("no-retry", "another")

    def test_result_and_accounting_replay_once(self):
        attempt = self.result()
        before = self.counts()
        self.c.store(attempt, command="different-result-command")
        self.assertEqual(before, self.counts())
        self.assertEqual(self.counts()["runtime_results"], 1)

    def test_parallel_decision_acceptance_only_advances_once(self):
        attempt = self.result()
        version = self.c.version
        with ThreadPoolExecutor(max_workers=12) as pool:
            receipts = list(pool.map(lambda i: self.c.runtime.accept(f"accept-{i}", attempt, "p", expected_version=version), range(100)))
        self.assertEqual(self.counts()["plans"], 1)
        self.assertEqual(self.counts()["runtime_decisions"], 1)
        self.assertEqual(len({r.result["decision_id"] for r in receipts}), 1)
        self.assertEqual(self.checkpoint().payload["round"]["completed_decisions"], 1)

    def test_cancel_commits_before_acceptance(self):
        attempt = self.result()
        self.c.tasks.request_cancel("cancel", self.c.task, "p")
        with self.assertRaises(InvalidState):
            self.c.accept(attempt)
        self.assertEqual(self.counts()["runtime_decisions"], 0)
        self.c.tasks.finish("finish-cancel", self.c.task, "p", expected_version=self.c.version, status=S.CANCELLED)
        self.assertEqual(self.checkpoint().payload["terminal"]["execution_status"], "cancelled")

    def test_accept_commits_before_cancel_does_not_revert_plan(self):
        self.c.plan()
        self.c.tasks.request_cancel("cancel", self.c.task, "p")
        with self.assertRaises(InvalidState):
            self.c.prepare("next", "next-call")
        self.assertEqual(self.counts()["plans"], 1)

    def test_completed_before_cancel_and_late_result(self):
        self.c.plan(); attempt = self.c.report()
        cp = self.checkpoint().dumps()
        self.c.tasks.request_cancel("late-cancel", self.c.task, "p")
        self.c.store(attempt, REPORT, command="late-result")
        self.assertEqual(cp, self.checkpoint().dumps())
        self.assertEqual(self.c.tasks.get(self.c.task, "p").execution_status, S.COMPLETED)

    def test_result_after_terminal_only_accounts(self):
        attempt = self.prepared(); self.c.grant(attempt)
        self.c.tasks.finish("fail", self.c.task, "p", expected_version=self.c.version, status=S.FAILED, error_code="CONTROL_FAILURE")
        cp = self.checkpoint().dumps()
        receipt = self.c.store(attempt)
        self.assertTrue(receipt.result["accounted_only"])
        self.assertEqual(cp, self.checkpoint().dumps())
        self.assertEqual(self.counts()["runtime_decisions"], 0)

    def test_invalid_schema_is_not_free_or_accepted(self):
        attempt = self.result(SCHEMA_BAD)
        before = self.c.runtime.budget.cost_summary(self.c.task, "p")["known_subtotal"]
        self.c.accept(attempt)
        self.assertEqual(self.c.tasks.get(self.c.task, "p").execution_status, S.FAILED)
        self.assertGreater(before, 0)
        self.assertEqual(self.counts()["plans"], 0)
        self.assertEqual(self.checkpoint().payload["round"]["state"], "rejected")

    def test_syntax_error_does_not_allocate_another_attempt_or_round(self):
        attempt = self.result(BAD)
        before = self.counts()
        with self.assertRaises(DecisionError) as caught:
            self.c.accept(attempt)
        self.assertTrue(caught.exception.syntax)
        with self.assertRaises(InvalidState):
            self.c.prepare("cannot-bypass", "next")
        self.assertEqual(before, self.counts())
        self.assertEqual(self.checkpoint().payload["round"]["allocated_slots"], 1)

    def test_unknown_and_usage_missing_are_different(self):
        attempt = self.prepared(); self.c.grant(attempt)
        self.c.runtime.store_result("missing", attempt, "p", counter=self.c.counter,
            response=ModelResponse(PLAN))
        self.c.accept(attempt)
        self.assertEqual(self.counts()["plans"], 1)
        self.assertIsNone(self.c.runtime.budget.cost_summary(self.c.task, "p")["total_amount"])

    def test_unknown_stored_result_cannot_be_accepted_or_retried(self):
        attempt = self.prepared(); self.c.grant(attempt)
        self.c.runtime.store_result("unknown-result", attempt, "p", counter=self.c.counter,
            failure=ModelFailure(ErrorCode.TIMEOUT, True, ResultState.UNKNOWN))
        self.c.accept(attempt)
        self.assertEqual(self.counts()["runtime_decisions"], 0)
        self.assertEqual(self.c.tasks.get(self.c.task, "p").execution_status, S.FAILED)
        self.assertIsNone(self.c.runtime.budget.cost_summary(self.c.task, "p")["total_amount"])

    def test_result_transaction_rollback_keeps_budget_reserved(self):
        attempt = self.prepared(); self.c.grant(attempt)
        def fault(phase, command):
            if phase == "before_commit" and command == "result-fault":
                raise RuntimeError("injected")
        self.c.db.fault_hook = fault
        with self.assertRaises(RuntimeError):
            self.c.store(attempt, command="result-fault")
        self.c.db.fault_hook = None
        self.assertEqual(self.counts()["runtime_results"], 0)
        self.assertIsNone(self.c.runtime.budget.cost_summary(self.c.task, "p")["total_amount"])
        self.assertEqual(self.checkpoint().payload["runtime_phase"], "await_model")
        self.c.store(attempt, command="result-fault")
        self.assertEqual(self.counts()["runtime_results"], 1)

    def test_decision_transaction_rollback_keeps_candidate_reusable(self):
        attempt = self.result()
        def fault(phase, command):
            if phase == "before_commit" and command == "decision-fault":
                raise RuntimeError("injected")
        self.c.db.fault_hook = fault
        with self.assertRaises(RuntimeError):
            self.c.accept(attempt, "decision-fault")
        self.c.db.fault_hook = None
        self.assertEqual(self.counts()["runtime_decisions"], 0)
        self.assertEqual(self.counts()["plans"], 0)
        self.assertEqual(self.checkpoint().payload["runtime_phase"], "validate_result")
        self.c.accept(attempt, "decision-fault")

    def test_final_report_transaction_is_atomic(self):
        self.c.plan()
        attempt = self.c.prepare("prepare-report", "report-call").result["attempt_id"]
        self.c.grant(attempt); self.c.store(attempt, REPORT)
        def fault(phase, command):
            if phase == "before_commit" and command == "final-fault":
                raise RuntimeError("injected")
        self.c.db.fault_hook = fault
        with self.assertRaises(RuntimeError):
            self.c.accept(attempt, "final-fault")
        self.c.db.fault_hook = None
        self.assertEqual(self.counts()["reports"], 0)
        self.assertEqual(self.c.tasks.get(self.c.task, "p").execution_status, S.RUNNING)
        self.c.accept(attempt, "final-fault")
        self.assertEqual(self.counts()["reports"], 1)
        self.assertEqual(self.c.tasks.slots()[0]["state"], "draining")

    def test_commit_lost_receipt_reconciles_without_duplicate_decision(self):
        attempt = self.result()
        def fault(phase, command):
            if phase == "after_commit_before_receipt" and command == "lost":
                raise OSError("injected receipt loss")
        self.c.db.fault_hook = fault
        with self.assertRaises(CommitUnknown):
            self.c.accept(attempt, "lost")
        self.c.db.fault_hook = None
        self.c.db.reconcile("lost")
        self.c.accept(attempt, "again")
        self.assertEqual(self.counts()["runtime_decisions"], 1)
        self.assertEqual(self.counts()["plans"], 1)

    def test_late_response_at_attempt_deadline_is_not_accepted(self):
        attempt = self.prepared(); self.c.grant(attempt)
        self.c.clock.advance(30_000_000)
        self.c.store(attempt)
        self.assertEqual(self.c.runtime.recovery_view(self.c.task, "p")["action"], "fail_unknown")
        self.c.accept(attempt)
        self.assertEqual(self.c.tasks.get(self.c.task, "p").execution_status, S.FAILED)
        self.assertEqual(self.counts()["plans"], 0)

    def test_stale_version_does_not_accept_candidate(self):
        attempt = self.result()
        before = self.counts()
        with self.assertRaises(Conflict):
            self.c.runtime.accept("stale", attempt, "p", expected_version=self.c.version - 1)
        self.assertEqual(before, self.counts())

    def test_result_identity_mismatch_rolls_back_accounting(self):
        attempt = self.prepared(); self.c.grant(attempt)
        from agent_task_platform.models.contracts import CallResult
        forged = CallResult("another-attempt", 1, ModelResponse(PLAN), None, 10, 100, None)
        before = self.counts()
        with self.assertRaises(Conflict):
            self.c.runtime.budget.commit_model_result("forged", attempt, "p", result=forged.payload(),
                actual={"input_tokens": 10, "input_bytes": 1, "output_tokens": 100,
                        "output_bytes": len(PLAN), "cost_nano_usd": None}, error_code=None, retryable=False)
        self.assertEqual(before, self.counts())

    def test_foreign_project_cannot_read_or_accept(self):
        attempt = self.result()
        from agent_task_platform.domain.errors import NotFound
        with self.assertRaises(NotFound):
            self.c.runtime.accept("other", attempt, "other", expected_version=self.c.version)
        with self.assertRaises(NotFound):
            self.c.runtime.recovery_view(self.c.task, "other")

    def test_reserved_recovery_preserves_single_attempt_deadline(self):
        attempt = self.prepared()
        before = self.checkpoint().payload["call"]["deadline_at_us"]
        self.c.db.close()
        self.c = Control(self.tmp.name, reopen=True)
        self.c.clock.advance(30_000_000)
        self.c.runtime.recover_owner("owner", self.c.task, "p", expected_version=self.c.version)
        self.assertEqual(self.checkpoint().payload["call"]["deadline_at_us"], before)
        self.assertEqual(self.c.runtime.recovery_view(self.c.task, "p")["action"], "fail_unsent_deadline")
        with self.assertRaises(InvalidState):
            self.c.runtime.budget.authorize_dispatch("late-grant", attempt, "p")

    def test_same_epoch_recovery_does_not_reset_time_anchor(self):
        self.c.clock.advance(10)
        before = self.checkpoint().payload["time"]
        self.c.runtime.recover_owner("same-owner", self.c.task, "p", expected_version=self.c.version)
        self.assertEqual(before, self.checkpoint().payload["time"])
        self.c.clock.set_utc(self.c.clock.now().utc_us - 3_000_000)
        with self.assertRaises(InvalidState):
            self.c.runtime.recover_owner("bad-clock", self.c.task, "p", expected_version=self.c.version)

    def test_new_round_cannot_bypass_task_attempt_budget(self):
        self.c.db.close()
        with TemporaryDirectory() as root:
            c = Control(root, budget=BudgetLimits(model_attempts=1))
            try:
                c.plan()
                with self.assertRaises(BudgetExceeded):
                    c.prepare("report-prepare", "report")
                with c.db.read() as conn:
                    self.assertEqual(conn.execute("SELECT COUNT(*) FROM attempts").fetchone()[0], 1)
                    self.assertEqual(conn.execute("SELECT rounds_used FROM tasks").fetchone()[0], 1)
            finally:
                c.db.close()

    def test_sql_rejects_cross_round_decision_association(self):
        first = self.c.plan()
        second = self.c.prepare("second", "second-call").result["attempt_id"]
        self.c.grant(second); self.c.store(second, REPORT)
        with sqlite3.connect(self.c.db.path) as conn:
            conn.execute("PRAGMA foreign_keys=ON")
            row = conn.execute("SELECT * FROM runtime_decisions WHERE attempt_id=?", (first,)).fetchone()
            result = conn.execute("SELECT result_id FROM runtime_results WHERE attempt_id=?", (second,)).fetchone()[0]
            values = list(row)
            values[0] = "forged-decision"; values[3] = second; values[5] = result
            # round/context still point to the first attempt: composite FK must reject.
            with self.assertRaises(sqlite3.IntegrityError):
                conn.execute("INSERT INTO runtime_decisions VALUES(?,?,?,?,?,?,?,?,?,?,?,?)", values)

    def test_result_and_decision_are_append_only(self):
        attempt = self.c.plan()
        with sqlite3.connect(self.c.db.path) as conn:
            for table in ("runtime_results", "runtime_decisions", "runtime_invocations"):
                with self.subTest(table=table), self.assertRaises(sqlite3.IntegrityError):
                    conn.execute("DELETE FROM " + table + " WHERE attempt_id=?", (attempt,))

    def test_checkpoint_reference_tamper_blocks_recovery(self):
        self.result()
        with sqlite3.connect(self.c.db.path) as conn:
            conn.execute("DROP TRIGGER runtime_checkpoint_frozen")
            row = conn.execute("SELECT payload_json FROM checkpoints WHERE task_id=? ORDER BY revision DESC LIMIT 1", (self.c.task,)).fetchone()
            data = json.loads(row[0]); data["round"]["id"] = "another-round"
            conn.execute("UPDATE checkpoints SET payload_json=? WHERE task_id=? AND revision=?",
                         (json.dumps(data), self.c.task, data["revision"]))
        with self.assertRaises(CheckpointError):
            self.c.runtime.recovery_view(self.c.task, "p")

    def test_response_after_cancel_is_permanently_audit_only(self):
        attempt = self.prepared(); self.c.grant(attempt)
        self.c.tasks.request_cancel("cancel-before-result", self.c.task, "p")
        cp = self.checkpoint().dumps()
        self.c.store(attempt)
        self.assertEqual(cp, self.checkpoint().dumps())
        self.assertEqual(self.c.runtime.recovery_view(self.c.task, "p")["action"], "cancel")
        with self.assertRaises(InvalidState):
            self.c.accept(attempt)
        self.c.tasks.finish("finish", self.c.task, "p", expected_version=self.c.version, status=S.CANCELLED)
        self.assertEqual(self.counts()["plans"], 0)

    def test_old_epoch_response_cannot_become_candidate_after_recovery(self):
        attempt = self.prepared(); self.c.grant(attempt)
        self.c.db.close()
        self.c = Control(self.tmp.name, reopen=True)
        self.c.store(attempt)  # Arrived before this instance acquired task ownership.
        self.c.runtime.recover_owner("owner", self.c.task, "p", expected_version=self.c.version)
        self.assertEqual(self.c.runtime.recovery_view(self.c.task, "p")["action"], "fail_unknown")
        with self.assertRaises(InvalidState):
            self.c.accept(attempt)
        self.c.runtime.fail_unknown("unknown", self.c.task, "p", expected_version=self.c.version)
        self.assertEqual(self.c.tasks.get(self.c.task, "p").execution_status, S.FAILED)

    def test_prepare_rolls_back_round_and_budget_on_invocation_conflict(self):
        self.c.plan()
        before = self.counts()
        with self.assertRaises(Conflict):
            self.c.prepare("different-command-same-invocation", "plan-call")
        self.assertEqual(before, self.counts())

    def test_new_round_budget_rollback_leaves_no_half_checkpoint(self):
        self.c.db.close()
        with TemporaryDirectory() as root:
            c = Control(root, budget=BudgetLimits(input_tokens=9))
            try:
                version = c.version
                with self.assertRaises(BudgetExceeded):
                    c.prepare()
                self.assertEqual(c.version, version)
                with c.db.read() as conn:
                    self.assertEqual(conn.execute("SELECT COUNT(*) FROM runtime_rounds").fetchone()[0], 0)
                    self.assertEqual(conn.execute("SELECT COUNT(*) FROM attempts").fetchone()[0], 0)
                    self.assertEqual(load_checkpoint(conn, c.task).payload["runtime_phase"], "need_plan")
            finally:
                c.db.close()

    def test_rejects_same_result_with_changed_financial_facts(self):
        attempt = self.result()
        original = self.c.runtime.budget.attempt(attempt, "p")["result_json"]
        before = self.counts()
        with self.assertRaises(Conflict):
            self.c.runtime.budget.commit_model_result("different-usage", attempt, "p", result=json.loads(original),
                actual={"input_tokens": 10, "input_bytes": 1, "output_tokens": 100,
                        "output_bytes": len(PLAN), "cost_nano_usd": 1}, error_code=None, retryable=False)
        self.assertEqual(before, self.counts())

    def test_known_retryable_error_is_not_a_decision_or_free_retry(self):
        attempt = self.prepared(); self.c.grant(attempt)
        self.c.runtime.store_result("rate-limited", attempt, "p", counter=self.c.counter,
            failure=ModelFailure(ErrorCode.RATE_LIMITED, True, ResultState.RETURNED, 429))
        with self.assertRaises(InvalidState):
            self.c.accept(attempt)
        with self.assertRaises(InvalidState):
            self.c.prepare("cannot-refresh-round", "next")
        self.assertEqual(self.c.tasks.get(self.c.task, "p").execution_status, S.RUNNING)
        self.assertIsNone(self.c.runtime.budget.cost_summary(self.c.task, "p")["total_amount"])
        self.assertEqual(self.counts()["runtime_decisions"], 0)

    def test_real_cancel_report_race_has_one_transaction_winner(self):
        from threading import Barrier
        for _ in range(10):
            with TemporaryDirectory() as root:
                c = Control(root)
                try:
                    c.plan()
                    attempt = c.prepare("report-prepare", "report").result["attempt_id"]
                    c.grant(attempt); c.store(attempt, REPORT)
                    version = c.version
                    barrier = Barrier(2)
                    def accept():
                        barrier.wait(timeout=3)
                        try:
                            return c.runtime.accept("race-final", attempt, "p", expected_version=version)
                        except (Conflict, InvalidState):
                            return None
                    def cancel():
                        barrier.wait(timeout=3)
                        return c.tasks.request_cancel("race-cancel", c.task, "p")
                    with ThreadPoolExecutor(max_workers=2) as pool:
                        one, two = pool.submit(accept), pool.submit(cancel)
                        one.result(timeout=5); two.result(timeout=5)
                    record = c.tasks.get(c.task, "p")
                    with c.db.read() as conn:
                        reports = conn.execute("SELECT COUNT(*) FROM reports").fetchone()[0]
                    if record.execution_status == S.COMPLETED:
                        self.assertEqual(reports, 1)
                        self.assertIsNone(record.cancel_requested_at_us)
                    else:
                        self.assertIsNotNone(record.cancel_requested_at_us)
                        self.assertEqual(reports, 0)
                        c.tasks.finish("cancel-finish", c.task, "p", expected_version=c.version, status=S.CANCELLED)
                    self.assertEqual(c.tasks.check_invariants(), [])
                finally:
                    c.db.close()


class RuntimeMigrationTests(unittest.TestCase):
    def version_one(self, path):
        script = Path('agent_task_platform/persistence/migrations/001_control.sql').read_text()
        conn = sqlite3.connect(path)
        conn.executescript(script)
        conn.execute("INSERT INTO schema_version VALUES(?,?,?)", (1, hashlib.sha256(script.encode()).hexdigest(), 0))
        conn.commit(); conn.close()

    def test_upgrade_version_one_preserves_checksum_and_slots(self):
        with TemporaryDirectory() as root:
            path = Path(root) / "upgrade.db"
            self.version_one(path)
            db = Database(path)
            with db.read() as conn:
                self.assertEqual([r[0] for r in conn.execute("SELECT version FROM schema_version ORDER BY version")], [1, 2, 3, 4, 5, 6, 7, 8])
                self.assertEqual(conn.execute("SELECT COUNT(*) FROM execution_slots").fetchone()[0], 2)
                self.assertEqual(conn.execute("PRAGMA foreign_key_check").fetchall(), [])
            db.close()

    def test_interrupted_upgrade_rolls_back_all_new_tables(self):
        with TemporaryDirectory() as root:
            path = Path(root) / "upgrade.db"
            self.version_one(path)
            def fault(phase, version):
                if phase == "before_migration_commit" and version == "2":
                    raise RuntimeError("injected migration interruption")
            with self.assertRaises(RuntimeError):
                Database(path, fault_hook=fault)
            with sqlite3.connect(path) as conn:
                self.assertEqual(conn.execute("SELECT COUNT(*) FROM schema_version").fetchone()[0], 1)
                self.assertIsNone(conn.execute("SELECT name FROM sqlite_master WHERE name='runtime_rounds'").fetchone())
            Database(path).close()
