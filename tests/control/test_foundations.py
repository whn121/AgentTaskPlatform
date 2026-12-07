"""Batch-one tests only. Not a complete M1 acceptance suite."""
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
from tempfile import TemporaryDirectory
from threading import Event
import unittest

from agent_task_platform.budget.pricing import SyntheticPrice
from agent_task_platform.budget.service import BudgetRepository
from agent_task_platform.clock import ManualClock, SystemClock
from agent_task_platform.domain.errors import (BudgetExceeded, CapacityExceeded, CommitUnknown,
    Conflict, InstanceLocked, InvalidInput, InvalidState, NotFound, SchemaError, StorageUnavailable)
from agent_task_platform.domain.state import validate_transition
from agent_task_platform.domain.types import (BudgetLimits, CleanupProof, ExecutionStatus as S,
    InvestigationOutcome as O, Reservation, TaskInput, TaskLifecycle)
from agent_task_platform.persistence.database import Database
from agent_task_platform.persistence.repositories import TaskRepository


class FoundationCase(unittest.TestCase):
    def setUp(self):
        self.tmp = TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name) / "batch.db"
        self.clock = ManualClock()
        self.db = Database(self.path, clock=self.clock)
        self.addCleanup(lambda: self.db.close())
        self.tasks = TaskRepository(self.db)
        self.budgets = BudgetRepository(self.db)
        self.tasks.register_project("project-1", "project")
        self.n = 0

    def command(self):
        self.n += 1
        return f"command-{self.n}"

    def submit(self, key=None, budget=None):
        key = key or self.command()
        req = TaskInput("project", key, "Investigate authorized synthetic task", budget=budget or BudgetLimits())
        return self.tasks.submit(self.command(), req).result["task_id"]

    def reserve(self, task, *, logical="plan", cost=1000, input_tokens=100,
                max_output_tokens=100, input_bytes=300, max_output_bytes=1000):
        r = Reservation(input_tokens, input_bytes, max_output_tokens, max_output_bytes,
                        cost, "synthetic-v1" if cost is not None else None)
        return self.budgets.reserve(self.command(), task, "project",
            expected_version=self.tasks.get(task, "project").version,
            logical_action_id=logical, request_hash=f"request-{logical}", reservation=r).result["attempt_id"]

    def authorize(self, attempt):
        return self.budgets.authorize_dispatch(self.command(), attempt, "project")

    def terminate(self, task):
        return self.tasks.finish(self.command(), task, "project",
            expected_version=self.tasks.get(task, "project").version, status=S.FAILED, error_code="CONTROL_FAILURE")

    def assert_consistent(self):
        self.assertEqual(self.tasks.check_invariants(), [])
        with self.db.read() as conn:
            for row in conn.execute("SELECT task_id,event_seq FROM tasks"):
                seqs = [x[0] for x in conn.execute("SELECT seq FROM events WHERE task_id=? ORDER BY seq", (row[0],))]
                self.assertEqual(seqs, list(range(1, row[1] + 1)))
            self.assertEqual(conn.execute("PRAGMA integrity_check").fetchone()[0], "ok")

    def reopen(self):
        self.db.close()
        self.db = Database(self.path, clock=self.clock)
        self.tasks = TaskRepository(self.db)
        self.budgets = BudgetRepository(self.db)


class DomainAndClockTests(unittest.TestCase):
    def test_domain_values_and_state_axes(self):
        for invalid in (-1, 1.2, True, 2**63):
            with self.subTest(invalid=invalid), self.assertRaises(InvalidInput):
                BudgetLimits(input_tokens=invalid)
        with self.assertRaises(InvalidInput):
            BudgetLimits(model_attempts=13)
        with self.assertRaises(InvalidInput):
            TaskInput("p", "key", " ")
        with self.assertRaises(InvalidInput):
            TaskInput("p", "key", "x", time_window=[1, 2])
        validate_transition(S.RUNNING, S.COMPLETED, O.INSUFFICIENT_EVIDENCE)
        with self.assertRaises(InvalidState):
            validate_transition(S.RUNNING, S.COMPLETED)
        with self.assertRaises(InvalidState):
            validate_transition(S.COMPLETED, S.RUNNING)

    def test_manual_clock_and_system_clock(self):
        clock = ManualClock(1_000_000, 10)
        clock.advance(500)
        self.assertEqual(clock.now().utc_us, 1_000_500)
        clock.set_utc(100)
        self.assertEqual(clock.now().monotonic_us, 510)
        with ThreadPoolExecutor(max_workers=8) as pool:
            list(pool.map(lambda _: clock.advance(1), range(1000)))
        self.assertEqual(clock.now().monotonic_us, 1510)
        with self.assertRaises(InvalidInput):
            clock.advance(-1)
        self.assertGreater(SystemClock().now().utc_us, 0)

    def test_synthetic_price_cached_input_is_a_subset(self):
        price = SyntheticPrice("synthetic-1", 1_000_000, 200_000, 2_000_000)
        self.assertEqual(price.charge(100, 25, 10), 100)
        self.assertEqual(price.upper_bound(100, 10), 120)
        with self.assertRaises(InvalidInput):
            price.charge(10, 11, 0)
        self.assertEqual(SyntheticPrice("round", 1, 1, 1).charge(1, 0, 0), 1)


class MigrationTests(FoundationCase):
    def test_interrupted_schema_transaction_leaves_no_partial_schema(self):
        path = self.path.parent / "interrupted.db"
        code = '''
import os,sqlite3,sys
c=sqlite3.connect(sys.argv[1],isolation_level=None)
c.execute('BEGIN IMMEDIATE')
c.execute('CREATE TABLE partial_schema(id INTEGER)')
os._exit(38)
'''
        child = subprocess.run([sys.executable, "-B", "-c", code, str(path)], timeout=5)
        self.assertEqual(child.returncode, 38)
        with sqlite3.connect(path) as conn:
            self.assertEqual(conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall(), [])
        Database(path).close()

    def test_schema_version_wal_foreign_keys_and_atomic_slot_seed(self):
        with self.db.read() as conn:
            self.assertEqual(conn.execute("PRAGMA journal_mode").fetchone()[0], "wal")
            self.assertEqual(conn.execute("PRAGMA foreign_keys").fetchone()[0], 1)
            self.assertEqual([r[0] for r in conn.execute("SELECT version FROM schema_version ORDER BY version")], [1, 2, 3, 4, 5, 6, 7, 8])
        self.assertEqual([s["slot_id"] for s in self.tasks.slots()], [0, 1])
        self.reopen()
        self.assertEqual(len(self.tasks.slots()), 2)
        self.assert_consistent()

    def test_single_instance_hardlink_and_reopen(self):
        alias = self.path.parent / "alias.db"
        os.link(self.path, alias)
        with self.assertRaises(InstanceLocked):
            Database(self.path)
        with self.assertRaises(InstanceLocked):
            Database(alias)
        code = "from agent_task_platform.persistence.database import Database; Database(__import__('sys').argv[1])"
        child = subprocess.run([sys.executable, "-B", "-c", code, str(self.path)],
                               capture_output=True, text=True, timeout=5)
        self.assertNotEqual(child.returncode, 0)
        self.assertIn("InstanceLocked", child.stderr)
        self.reopen()
        self.assert_consistent()

    def test_unknown_and_tampered_versions_are_rejected(self):
        for change in ("UPDATE schema_version SET version=99 WHERE version=2", "UPDATE schema_version SET migration_hash='tampered' WHERE version=1"):
            with self.subTest(change=change), TemporaryDirectory() as d:
                p = Path(d) / "version.db"
                Database(p).close()
                with sqlite3.connect(p) as conn:
                    conn.execute(change)
                with self.assertRaises(SchemaError):
                    Database(p)

    def test_unversioned_database_not_adopted(self):
        p = self.path.parent / "foreign.db"
        with sqlite3.connect(p) as conn:
            conn.execute("CREATE TABLE unrelated(id)")
        with self.assertRaises(SchemaError):
            Database(p)
        with sqlite3.connect(p) as conn:
            self.assertEqual(conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall(), [("unrelated",)])

    def test_schema_rejects_foreign_keys_and_terminal_rewrite(self):
        task = self.submit()
        self.terminate(task)
        with sqlite3.connect(self.path) as conn:
            conn.execute("PRAGMA foreign_keys=ON")
            with self.assertRaises(sqlite3.IntegrityError):
                conn.execute("UPDATE tasks SET execution_status='running',finished_at=NULL WHERE task_id=?", (task,))
            with self.assertRaises(sqlite3.IntegrityError):
                conn.execute("UPDATE execution_slots SET state='free' WHERE owner_task_id=?", (task,))
            with self.assertRaises(sqlite3.IntegrityError):
                conn.execute("INSERT INTO task_inputs VALUES('missing','{}','v','h')")


class TaskAndSlotTests(FoundationCase):
    def test_capacity_fifo_draining_and_cleanup_proof(self):
        ids = [self.submit(str(i)) for i in range(22)]
        self.assertEqual(self.tasks.get(ids[0], "project").lifecycle, TaskLifecycle.EXECUTING)
        self.assertEqual(self.tasks.get(ids[-1], "project").lifecycle, TaskLifecycle.PENDING)
        with self.assertRaises(CapacityExceeded):
            self.submit("overflow")
        duplicate = self.tasks.submit(self.command(), TaskInput("project", "0", "Investigate authorized synthetic task"))
        self.assertEqual(duplicate.result["task_id"], ids[0])
        self.terminate(ids[0])
        self.assertEqual(self.tasks.get(ids[0], "project").lifecycle, TaskLifecycle.TERMINAL)
        self.assertEqual(self.tasks.slots()[0]["state"], "draining")
        with self.assertRaises(CapacityExceeded):
            self.submit("still-overflow")
        slot = self.tasks.slots()[0]
        proof = CleanupProof(ids[0], slot["slot_version"], slot["executor_epoch"], 1, True)
        with self.assertRaises(InvalidState):
            self.tasks.confirm_cleanup(self.command(), "project", proof)
        with self.assertRaises(Conflict):
            self.tasks.confirm_cleanup(self.command(), "project", replace(proof, active_handles=0, slot_version=0))
        self.tasks.confirm_cleanup(self.command(), "project", replace(proof, active_handles=0))
        self.tasks.claim_waiting(self.command())
        self.assertEqual(self.tasks.slots()[0]["owner_task_id"], ids[2])
        self.assert_consistent()

    def test_cleanup_replay_cannot_release_a_reassigned_slot(self):
        task = self.submit()
        self.terminate(task)
        slot = self.tasks.slots()[0]
        proof = CleanupProof(task, slot["slot_version"], slot["executor_epoch"], 0, True)
        cmd = self.command()
        self.tasks.confirm_cleanup(cmd, "project", proof)
        new = self.submit()
        self.assertTrue(self.tasks.confirm_cleanup(cmd, "project", proof).replayed)
        self.assertEqual(self.tasks.slots()[0]["owner_task_id"], new)
        with self.assertRaises(InvalidState):
            self.tasks.confirm_cleanup(self.command(), "project", proof)

    def test_parallel_duplicate_submission_and_conflict(self):
        request = TaskInput("project", "same", "same task")
        with ThreadPoolExecutor(max_workers=16) as pool:
            receipts = list(pool.map(lambda i: self.tasks.submit(f"parallel-{i}", request), range(100)))
        self.assertEqual(len({r.result["task_id"] for r in receipts}), 1)
        with self.assertRaises(Conflict):
            self.tasks.submit(self.command(), replace(request, prompt="different"))
        task = receipts[0].result["task_id"]
        self.reopen()
        self.assertEqual(self.tasks.submit(self.command(), request).result["task_id"], task)
        self.assert_consistent()

    def test_command_id_replay_and_conflicting_reuse(self):
        r = TaskInput("project", "k", "text")
        first = self.tasks.submit("once", r)
        second = self.tasks.submit("once", r)
        self.assertTrue(second.replayed)
        self.assertEqual(first.result, second.result)
        with self.assertRaises(Conflict):
            self.tasks.submit("once", replace(r, prompt="new"))

    def test_concurrent_distinct_submissions_do_not_over_admit(self):
        def submit(i):
            try:
                return self.tasks.submit(f"submit-{i}", TaskInput("project", f"key-{i}", "test")).result
            except CapacityExceeded:
                return None
        with ThreadPoolExecutor(max_workers=24) as pool:
            results = list(pool.map(submit, range(60)))
        self.assertEqual(sum(r is not None for r in results), 22)
        self.assert_consistent()

    def test_cancellation_precedence_and_no_terminal_rewrite(self):
        task = self.submit()
        self.tasks.request_cancel(self.command(), task, "project")
        self.clock.advance(200_000_000)
        self.tasks.request_cancel(self.command(), task, "project")
        receipt = self.tasks.finish(self.command(), task, "project",
            expected_version=self.tasks.get(task, "project").version, status=S.TIMED_OUT)
        self.assertEqual(receipt.result["status"], "cancelled")
        with self.assertRaises(InvalidState):
            self.tasks.finish(self.command(), task, "project",
                expected_version=self.tasks.get(task, "project").version, status=S.FAILED)

    def test_expired_task_cannot_be_cancelled_instead(self):
        task = self.submit()
        self.clock.advance(180_000_000)
        self.assertEqual(self.tasks.request_cancel(self.command(), task, "project").result["status"], "timed_out")
        self.assertIsNone(self.tasks.get(task, "project").cancel_requested_at_us)

    def test_project_scope_and_event_pagination(self):
        task = self.submit()
        self.tasks.register_project(self.command(), "other")
        with self.assertRaises(NotFound):
            self.tasks.get(task, "other")
        page = self.tasks.events(task, "project", limit=1)
        self.assertEqual(len(page), 1)
        self.assertEqual(self.tasks.events(task, "project", after_seq=page[0]["seq"])[0]["seq"], 2)


class BudgetTests(FoundationCase):
    def test_decision_round_limit_is_independent_of_attempt_limit(self):
        task = self.submit()
        for i in range(8):
            attempt = self.reserve(task, logical=f"decision-{i}")
            self.budgets.release_unsent(self.command(), attempt, "project")
        with self.assertRaises(BudgetExceeded):
            self.reserve(task, logical="decision-9")
        self.assert_consistent()

    def test_total_attempt_limit_across_logical_actions(self):
        task = self.submit()
        for action in range(4):
            for retry in range(3):
                attempt = self.reserve(task, logical=f"action-{action}")
                self.budgets.release_unsent(self.command(), attempt, "project")
        with self.assertRaises(BudgetExceeded):
            self.reserve(task, logical="extra-action")
        self.assert_consistent()

    def test_multiresource_failure_rolls_back_earlier_settlement(self):
        task = self.submit(); a = self.reserve(task)
        self.authorize(a)
        self.budgets.settle(self.command(), a, "project", event_key="initial", actual={"output_tokens": 30})
        with self.assertRaises(Conflict):
            self.budgets.settle(self.command(), a, "project", event_key="atomic",
                actual={"cost_nano_usd": 200, "output_tokens": 40})
        self.assertIsNone(self.budgets.cost_summary(task, "project")["total_amount"])
        self.assertEqual(self.budgets.cost_summary(task, "project")["outstanding_upper_bound"], 1000)
        self.assert_consistent()

    def test_concurrent_duplicate_usage_has_one_financial_effect(self):
        task = self.submit(); a = self.reserve(task)
        self.authorize(a)
        with ThreadPoolExecutor(max_workers=16) as pool:
            list(pool.map(lambda i: self.budgets.settle(f"usage-{i}", a, "project", event_key="provider-result",
                actual={"cost_nano_usd": 250}), range(100)))
        self.assertEqual(self.budgets.cost_summary(task, "project")["total_amount"], 250)
        self.assert_consistent()

    def test_reserve_is_durable_before_dispatch(self):
        task = self.submit()
        attempt = self.reserve(task)
        self.assertEqual(self.budgets.attempt(attempt, "project")["dispatch_state"], "reserved")
        self.assertFalse(self.budgets.consume_dispatch_permit(attempt, "project"))
        self.reopen()
        self.assertEqual(self.budgets.attempt(attempt, "project")["dispatch_state"], "reserved")
        self.authorize(attempt)
        self.assertTrue(self.budgets.consume_dispatch_permit(attempt, "project"))
        self.assertFalse(self.budgets.consume_dispatch_permit(attempt, "project"))
        self.assert_consistent()

    def test_dispatch_receipt_replay_and_restart_dont_reissue_permit(self):
        task = self.submit(); a = self.reserve(task)
        self.budgets.authorize_dispatch("grant", a, "project")
        self.assertTrue(self.budgets.consume_dispatch_permit(a, "project"))
        self.assertTrue(self.budgets.authorize_dispatch("grant", a, "project").replayed)
        self.assertFalse(self.budgets.consume_dispatch_permit(a, "project"))
        self.reopen()
        self.budgets.authorize_dispatch("grant", a, "project")
        self.assertFalse(self.budgets.consume_dispatch_permit(a, "project"))

    def test_unknown_cost_preserved_across_failure_cleanup_and_restart(self):
        task = self.submit(); a = self.reserve(task, cost=500)
        self.authorize(a)
        self.budgets.record_unknown(self.command(), a, "project")
        with self.assertRaises(InvalidState):
            self.budgets.release_unsent(self.command(), a, "project")
        self.terminate(task)
        slot = self.tasks.slots()[0]
        self.tasks.confirm_cleanup(self.command(), "project", CleanupProof(task, slot["slot_version"], slot["executor_epoch"], 0, True))
        self.reopen()
        cost = self.budgets.cost_summary(task, "project")
        self.assertIsNone(cost["total_amount"])
        self.assertEqual(cost["outstanding_upper_bound"], 500)
        self.assertEqual(cost["unknown_attempt_count"], 1)
        self.budgets.settle(self.command(), a, "project", event_key="late", actual={"cost_nano_usd": 200})
        self.assertEqual(self.budgets.cost_summary(task, "project")["total_amount"], 200)
        self.assertEqual(self.tasks.get(task, "project").execution_status, S.FAILED)
        self.assert_consistent()

    def test_release_requires_proven_unsent_and_retains_attempt_count(self):
        task = self.submit(); a = self.reserve(task)
        self.budgets.release_unsent(self.command(), a, "project")
        self.budgets.release_unsent(self.command(), a, "project")
        balance = {r["resource"]: r for r in self.budgets.balances(task, "project")}
        self.assertEqual(balance["model_attempts"]["settled_amount"], 1)
        self.assertEqual(balance["cost_nano_usd"]["outstanding_reserved"], 0)
        self.assertEqual(self.budgets.cost_summary(task, "project")["total_amount"], 0)
        with self.assertRaises(InvalidState):
            self.authorize(a)
        self.assert_consistent()

    def test_duplicate_settlement_and_revision_checked_correction(self):
        task = self.submit(); a = self.reserve(task)
        self.authorize(a)
        self.budgets.settle("settle", a, "project", event_key="usage-1", actual={"cost_nano_usd": 200})
        self.budgets.settle("settle", a, "project", event_key="usage-1", actual={"cost_nano_usd": 200})
        self.budgets.settle(self.command(), a, "project", event_key="usage-1", actual={"cost_nano_usd": 200})
        self.budgets.settle(self.command(), a, "project", event_key="same-usage-new-delivery", actual={"cost_nano_usd": 200})
        self.assertEqual(self.budgets.cost_summary(task, "project")["total_amount"], 200)
        with self.assertRaises(Conflict):
            self.budgets.settle(self.command(), a, "project", event_key="usage-1", actual={"cost_nano_usd": 300})
        with self.assertRaises(Conflict):
            self.budgets.settle(self.command(), a, "project", event_key="stale", actual={"cost_nano_usd": 100})
        self.budgets.settle(self.command(), a, "project", event_key="correction", actual={"cost_nano_usd": 100}, expected_revisions={"cost_nano_usd": 1})
        self.assertEqual(self.budgets.cost_summary(task, "project")["total_amount"], 100)
        with self.assertRaises(Conflict):
            self.budgets.settle(self.command(), a, "project", event_key="old", actual={"cost_nano_usd": 50}, expected_revisions={"cost_nano_usd": 1})
        self.assert_consistent()

    def test_unknown_usage_not_replaced_by_zero(self):
        task = self.submit(); a = self.reserve(task)
        self.authorize(a)
        self.budgets.settle(self.command(), a, "project", event_key="text-without-usage", actual={"output_bytes": 20, "cost_nano_usd": None})
        summary = self.budgets.cost_summary(task, "project")
        self.assertIsNone(summary["total_amount"])
        self.assertEqual(summary["outstanding_upper_bound"], 1000)
        self.assertEqual(summary["known_subtotal"], 0)
        self.assertEqual(summary["total_cost_state"], "simulated_unknown")
        self.assert_consistent()

    def test_uncapped_cost_rejected_in_hard_mode_and_explicit_in_soft_mode(self):
        task = self.submit()
        with self.assertRaises(InvalidInput):
            self.reserve(task, cost=None)
        soft = self.submit(budget=BudgetLimits(cost_nano_usd=None))
        a = self.reserve(soft, cost=None)
        summary = self.budgets.cost_summary(soft, "project")
        self.assertIsNone(summary["total_amount"])
        self.assertIsNone(summary["outstanding_upper_bound"])
        self.authorize(a)
        self.assert_consistent()

    def test_over_reservation_actual_is_recorded_and_blocks_future_work(self):
        task = self.submit(budget=BudgetLimits(cost_nano_usd=1000))
        a = self.reserve(task, cost=1000)
        self.authorize(a)
        self.budgets.settle(self.command(), a, "project", event_key="over", actual={"cost_nano_usd": 1500})
        self.budgets.record_returned(self.command(), a, "project")
        summary = self.budgets.cost_summary(task, "project")
        self.assertEqual(summary["total_amount"], 1500)
        self.assertTrue(summary["breached"])
        with self.assertRaises(BudgetExceeded):
            self.reserve(task, logical="another", cost=0)
        self.assert_consistent()

    def test_stale_task_version_and_cancelled_dispatch(self):
        task = self.submit(); old = self.tasks.get(task, "project").version
        a = self.reserve(task)
        with self.assertRaises(Conflict):
            self.budgets.reserve(self.command(), task, "project", expected_version=old,
                logical_action_id="other", request_hash="other", reservation=Reservation(1, 1, cost_upper_nano_usd=0, price_version="v"))
        self.tasks.request_cancel(self.command(), task, "project")
        with self.assertRaises(InvalidState):
            self.authorize(a)

    def test_clock_rollback_and_deadline_prevent_reservation(self):
        task = self.submit()
        self.clock.set_utc(self.clock.now().utc_us - 3_000_000)
        with self.assertRaises(InvalidState):
            self.reserve(task)
        self.clock.set_utc(self.tasks.get(task, "project").deadline_at_us)
        with self.assertRaises(InvalidState):
            self.reserve(task)

    def test_parallel_reservations_cannot_bypass_pending_guard(self):
        task = self.submit(); version = self.tasks.get(task, "project").version
        def reserve(i):
            try:
                self.budgets.reserve(f"race-{i}", task, "project", expected_version=version,
                    logical_action_id=f"a-{i}", request_hash="h", reservation=Reservation(1, 1, cost_upper_nano_usd=1000, price_version="v"))
                return True
            except Conflict:
                return False
        with ThreadPoolExecutor(max_workers=16) as pool:
            results = list(pool.map(reserve, range(30)))
        self.assertEqual(sum(results), 1)
        self.assert_consistent()

    def test_attempt_round_and_retry_limits_survive_restart(self):
        task = self.submit(budget=BudgetLimits(model_attempts=3))
        for i in range(3):
            a = self.reserve(task)
            self.budgets.release_unsent(self.command(), a, "project")
        self.reopen()
        with self.assertRaises(BudgetExceeded):
            self.reserve(task)
        self.assert_consistent()

    def test_budget_boundary_rolls_back_whole_reservation(self):
        task = self.submit(budget=BudgetLimits(input_tokens=100, cost_nano_usd=1000))
        with self.assertRaises(BudgetExceeded):
            self.reserve(task, input_tokens=101)
        self.assertEqual(self.tasks.get(task, "project").version, 1)
        a = self.reserve(task, input_tokens=100, cost=1000)
        self.assertTrue(a)
        self.assert_consistent()


class TransactionFaultTests(FoundationCase):
    def test_constraint_failure_rolls_back_without_poisoning_connection(self):
        task = self.submit()
        def bad(conn):
            conn.execute("UPDATE execution_slots SET state='free' WHERE owner_task_id=?", (task,))
            return {}
        with self.assertRaises(Conflict):
            self.db.command("invalid-slot", "constraint-test", {}, bad)
        self.assertTrue(self.db.healthy)
        self.assertEqual(self.tasks.slots()[0]["state"], "active")
        self.assert_consistent()

    def test_bounded_writer_queue_retains_control_capacity(self):
        from agent_task_platform.persistence.writer import Writer
        entered, release = Event(), Event()
        writer = Writer(lambda: sqlite3.connect(":memory:"), lambda conn, fn, end: fn())
        try:
            def block():
                entered.set()
                if not release.wait(5):
                    raise RuntimeError("test release not signalled")
            first = writer.submit(block)
            self.assertTrue(entered.wait(2))
            normal = [writer.submit(lambda: 1) for _ in range(48)]
            with self.assertRaises(StorageUnavailable):
                writer.submit(lambda: 2)
            controls = [writer.submit(lambda: 3, control=True) for _ in range(16)]
            with self.assertRaises(StorageUnavailable):
                writer.submit(lambda: 4, control=True)
            release.set()
            first.result(timeout=3)
            self.assertTrue(all(f.result(timeout=3) == 1 for f in normal))
            self.assertTrue(all(f.result(timeout=3) == 3 for f in controls))
        finally:
            release.set()
            writer.close()

    def test_expired_queued_command_does_not_run(self):
        from agent_task_platform.persistence.writer import Writer
        entered, release = Event(), Event()
        executed = []
        writer = Writer(lambda: sqlite3.connect(":memory:"), lambda conn, fn, end: fn())
        try:
            first = writer.submit(lambda: (entered.set(), release.wait(5)))
            self.assertTrue(entered.wait(2))
            expired = writer.submit(lambda: executed.append("must-not-run"), timeout=0.01)
            # Bounded event wait, not an ordering assumption about worker speed:
            # the explicit blocker prevents the queued command from starting.
            Event().wait(0.03)
            release.set()
            first.result(timeout=3)
            with self.assertRaises(StorageUnavailable):
                expired.result(timeout=3)
            self.assertEqual(executed, [])
        finally:
            release.set()
            writer.close()

    def test_before_commit_fault_rolls_back_all_business_data(self):
        def fault(phase, cmd):
            if phase == "before_commit" and cmd == "rollback":
                raise RuntimeError("synthetic failure")
        self.db.fault_hook = fault
        with self.assertRaises(RuntimeError):
            self.tasks.submit("rollback", TaskInput("project", "key", "text"))
        self.db.fault_hook = None
        with self.db.read() as conn:
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM tasks").fetchone()[0], 0)
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM events").fetchone()[0], 0)
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM command_results WHERE command_id='rollback'").fetchone()[0], 0)
        self.tasks.submit("rollback", TaskInput("project", "key", "text"))
        self.assert_consistent()

    def test_committed_lost_receipt_is_reconciled_without_repeating_mutation(self):
        task = self.submit()
        def fault(phase, cmd):
            if phase == "after_commit_before_receipt" and cmd == "lost-reserve":
                raise OSError("synthetic lost receipt")
        self.db.fault_hook = fault
        kwargs = dict(expected_version=self.tasks.get(task, "project").version,
            logical_action_id="plan", request_hash="request", reservation=Reservation(10, 20, cost_upper_nano_usd=500, price_version="v"))
        with self.assertRaises(CommitUnknown):
            self.budgets.reserve("lost-reserve", task, "project", **kwargs)
        self.assertFalse(self.db.healthy)
        with self.assertRaises(StorageUnavailable):
            self.tasks.claim_waiting("blocked")
        self.db.fault_hook = None
        receipt = self.db.reconcile("lost-reserve")
        self.assertIsNotNone(receipt)
        again = self.budgets.reserve("lost-reserve", task, "project", **kwargs)
        self.assertTrue(again.replayed)
        self.assertEqual(receipt.result["attempt_id"], again.result["attempt_id"])
        with self.db.read() as conn:
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM attempts").fetchone()[0], 1)
        self.assert_consistent()

    def test_dispatch_commit_receipt_lost_grants_no_permit(self):
        task = self.submit(); a = self.reserve(task)
        def fault(phase, cmd):
            if phase == "after_commit_before_receipt" and cmd == "lost-dispatch":
                raise OSError("synthetic lost dispatch receipt")
        self.db.fault_hook = fault
        with self.assertRaises(CommitUnknown):
            self.budgets.authorize_dispatch("lost-dispatch", a, "project")
        self.db.fault_hook = None
        self.db.reconcile("lost-dispatch")
        self.budgets.authorize_dispatch("lost-dispatch", a, "project")
        self.assertFalse(self.budgets.consume_dispatch_permit(a, "project"))
        with self.assertRaises(InvalidState):
            self.budgets.release_unsent(self.command(), a, "project")

    def test_real_second_connection_busy_does_not_commit_partial_work(self):
        with sqlite3.connect(self.path, isolation_level=None, timeout=0.1) as other:
            other.execute("BEGIN IMMEDIATE")
            with self.assertRaises(StorageUnavailable):
                self.tasks.submit("busy", TaskInput("project", "busy-key", "text"))
            other.execute("ROLLBACK")
        self.assertTrue(self.db.healthy)
        self.tasks.submit("busy", TaskInput("project", "busy-key", "text"))
        self.assert_consistent()

    def test_actual_process_exit_after_commit_reopens_with_one_command_effect(self):
        self.db.close()
        code = '''
import os,sys
from agent_task_platform.persistence.database import Database
from agent_task_platform.persistence.repositories import TaskRepository
from agent_task_platform.domain.types import TaskInput
def fault(phase,cmd):
    if phase == 'after_commit_before_receipt' and cmd == 'crash': os._exit(37)
db=Database(sys.argv[1],fault_hook=fault)
TaskRepository(db).submit('crash',TaskInput('project','crash-key','synthetic'))
'''
        child = subprocess.run([sys.executable, "-B", "-c", code, str(self.path)], capture_output=True, timeout=5)
        self.assertEqual(child.returncode, 37)
        self.reopen()
        receipt = self.tasks.submit("crash", TaskInput("project", "crash-key", "synthetic"))
        self.assertTrue(receipt.replayed)
        self.assertEqual(self.tasks.get(receipt.result["task_id"], "project").execution_status, S.RUNNING)
        self.assert_consistent()


if __name__ == "__main__":
    unittest.main()
