"""Atomic budget/attempt repository. No model adapter or runtime is implemented.

Cleanup attestations and measured usage come from a trusted future executor.
This module stores their provenance; it cannot establish external truth itself.
"""
from dataclasses import asdict
import json
from threading import Lock
from uuid import uuid4

from ..domain.errors import BudgetExceeded, Conflict, InvalidInput, InvalidState, NotFound
from ..domain.types import Reservation, Resource, canonical_json, content_hash, identifier, integer
from ..persistence.database import Database
from ..persistence.repositories import checkpoint, event, expect_version, get_task, live_task


class BudgetRepository:
    def __init__(self, database: Database):
        self.db = database
        self._permits: dict[str, str] = {}
        self._permit_lock = Lock()

    def reserve(self, command_id: str, task_id: str, project_id: str, *, expected_version: int,
                logical_action_id: str, request_hash: str, reservation: Reservation, runtime_request: dict | None = None):
        identifier(logical_action_id, "logical_action_id"); identifier(request_hash, "request_hash")
        payload = {"task": task_id, "project": project_id, "version": expected_version,
                   "action": logical_action_id, "request_hash": request_hash, "reservation": asdict(reservation),
                   "runtime_request": runtime_request}

        def operation(conn):
            task = get_task(conn, task_id, project_id)
            expect_version(task, expected_version); live_task(self.db, task)
            if conn.execute("SELECT 1 FROM runtime_configs WHERE task_id=?", (task_id,)).fetchone():
                from ..runtime.storage import guard_prepare
                guard_prepare(self.db, conn, task, logical_action_id, runtime_request)
            if conn.execute("SELECT 1 FROM budget_balances WHERE task_id=? AND breached=1", (task_id,)).fetchone():
                raise BudgetExceeded("task has a breached budget")
            if conn.execute("SELECT 1 FROM attempts WHERE task_id=? AND completion_state='pending'", (task_id,)).fetchone():
                raise InvalidState("another attempt is still pending")
            inputs = json.loads(conn.execute("SELECT input_json FROM task_inputs WHERE task_id=?", (task_id,)).fetchone()[0])
            step = conn.execute("SELECT * FROM steps WHERE task_id=? AND logical_action_id=?", (task_id, logical_action_id)).fetchone()
            if step:
                if step["status"] != "pending":
                    raise InvalidState("committed/failed logical action cannot be replayed")
                if step["next_eligible_at"] is not None and self.db.clock.now().utc_us < step["next_eligible_at"]:
                    raise InvalidState("retry backoff has not elapsed")
                attempt_no = conn.execute("SELECT COUNT(*)+1 FROM attempts WHERE step_id=?", (step["step_id"],)).fetchone()[0]
                if attempt_no > 3:
                    raise BudgetExceeded("logical action attempt ceiling")
                step_id = step["step_id"]
            else:
                if task["rounds_used"] >= inputs["budget"]["max_rounds"]:
                    raise BudgetExceeded("decision round ceiling")
                step_id = str(uuid4()); attempt_no = 1
                conn.execute("INSERT INTO steps(step_id,task_id,logical_action_id,phase,status) VALUES(?,?,?,'model','pending')",
                             (step_id, task_id, logical_action_id))
                conn.execute("UPDATE tasks SET rounds_used=rounds_used+1 WHERE task_id=?", (task_id,))
            resources = reservation.resources()
            balances = {r["resource"]: r for r in conn.execute("SELECT * FROM budget_balances WHERE task_id=?", (task_id,))}
            for resource, amount in resources.items():
                balance = balances[resource]
                if amount is None and balance["limit_amount"] is not None:
                    raise InvalidInput("hard cost limit requires a finite priced upper bound")
                if amount is not None:
                    occupied = integer(balance["settled_amount"] + balance["outstanding_reserved"] + amount, "occupancy")
                    if balance["limit_amount"] is not None and occupied > balance["limit_amount"]:
                        raise BudgetExceeded(f"resource exhausted: {resource}")
            attempt_id = str(uuid4())
            context_version = conn.execute("SELECT COALESCE(MAX(context_version),0)+1 FROM contexts WHERE task_id=?", (task_id,)).fetchone()[0]
            conn.execute("INSERT INTO contexts(task_id,context_version,request_hash,context_hash,counter_version,input_tokens,input_bytes) "
                         "VALUES(?,?,?,?,?,?,?)", (task_id, context_version, request_hash, request_hash,
                                                   "caller-declared-control-v1", reservation.input_tokens, reservation.input_bytes))
            conn.execute("INSERT INTO attempts(attempt_id,task_id,step_id,attempt_no,profile_version,request_hash,context_version,"
                         "dispatch_state,started_at) VALUES(?,?,?,?,?,?,?,'reserved',?)",
                         (attempt_id, task_id, step_id, attempt_no, inputs["profile_version"], request_hash,
                          context_version, self.db.clock.now().utc_us))
            for resource, amount in resources.items():
                # Count the attempt immediately and permanently. Unsent input/
                # output/fee reservations can be released with proof later.
                is_count = resource == Resource.MODEL_ATTEMPTS
                conn.execute("INSERT INTO attempt_resources(attempt_id,resource,reserved_amount,actual_amount,state,price_version) "
                             "VALUES(?,?,?,?,?,?)", (attempt_id, resource, amount, 1 if is_count else None,
                                                     "settled" if is_count else "reserved", reservation.price_version))
                self._entry(conn, command_id, task_id, attempt_id, resource, "reserve", "reserve",
                            0 if is_count else (amount or 0), 1 if is_count else 0,
                            "known" if is_count else "pending", reservation.price_version,
                            {"amount": amount})
            if runtime_request is not None:
                from ..runtime.storage import bind_attempt
                bind_attempt(self.db, conn, task_id, step_id, attempt_id, context_version,
                             request_hash, runtime_request)
            checkpoint(conn, task_id, "reserved", db=self.db, command_id=command_id, attempt_id=attempt_id,
                       context_version=context_version, logical_action=logical_action_id)
            event(self.db, conn, task_id, "attempt_reserved", {"attempt_no": attempt_no}, attempt_id)
            version = conn.execute("SELECT task_version FROM tasks WHERE task_id=?", (task_id,)).fetchone()[0]
            return {"attempt_id": attempt_id, "attempt_no": attempt_no, "task_version": version,
                    "dispatch_authorized": False}

        return self.db.command(command_id, "reserve_budget", payload, operation)

    def authorize_dispatch(self, command_id: str, attempt_id: str, project_id: str):
        """Persist intent after reserve. No I/O. A replay grants no consumable permit."""
        def operation(conn):
            attempt = self._attempt(conn, attempt_id, project_id)
            task = get_task(conn, attempt["task_id"], project_id)
            live_task(self.db, task)
            if conn.execute("SELECT 1 FROM runtime_configs WHERE task_id=?", (task["task_id"],)).fetchone():
                from ..runtime.storage import guard_attempt
                guard_attempt(self.db, conn, task, attempt)
            if attempt["dispatch_state"] != "reserved" or attempt["completion_state"] != "pending":
                raise InvalidState("attempt has already reached the dispatch gate")
            if conn.execute("SELECT 1 FROM budget_balances WHERE task_id=? AND breached=1", (task["task_id"],)).fetchone():
                raise BudgetExceeded("task budget breached")
            nonce = str(uuid4())
            conn.execute("UPDATE attempts SET dispatch_state='intent',dispatch_epoch=?,dispatch_nonce=? WHERE attempt_id=?",
                         (self.db.epoch, nonce, attempt_id))
            checkpoint(conn, task["task_id"], "dispatch_intent", db=self.db, command_id=command_id, attempt_id=attempt_id,
                       context_version=attempt["context_version"])
            event(self.db, conn, task["task_id"], "attempt_dispatched", {"intent_only": True}, attempt_id)
            return {"attempt_id": attempt_id, "nonce": nonce, "epoch": self.db.epoch}

        receipt = self.db.command(command_id, "authorize_dispatch", {"attempt": attempt_id, "project": project_id}, operation)
        if not receipt.replayed:
            def grant():
                with self._permit_lock:
                    self._permits[attempt_id] = receipt.result["nonce"]
            self.db.local_effect(grant)
        return receipt

    def consume_dispatch_permit(self, attempt_id: str, project_id: str) -> bool:
        """One local handoff only; future adapters must not infer authority from a receipt."""
        if not self.db.healthy:
            raise InvalidState("storage is not healthy")
        def consume():
            with self._permit_lock:
                return self._permits.pop(attempt_id, None)
        nonce = self.db.local_effect(consume)
        if nonce is None:
            return False
        with self.db.read() as conn:
            attempt = self._attempt(conn, attempt_id, project_id)
            task = get_task(conn, attempt["task_id"], project_id)
            live_task(self.db, task)
            if conn.execute("SELECT 1 FROM runtime_configs WHERE task_id=?", (task["task_id"],)).fetchone():
                from ..runtime.storage import guard_attempt
                guard_attempt(self.db, conn, task, attempt)
            return (attempt["dispatch_epoch"] == self.db.epoch and attempt["dispatch_nonce"] == nonce
                    and attempt["dispatch_state"] == "intent" and attempt["completion_state"] == "pending")

    @staticmethod
    def _attempt(conn, attempt_id, project_id):
        attempt = conn.execute("SELECT a.* FROM attempts a JOIN tasks t ON t.task_id=a.task_id "
                               "WHERE a.attempt_id=? AND t.project_id=?", (attempt_id, project_id)).fetchone()
        if not attempt:
            raise NotFound("attempt not found in project")
        return attempt

    def record_unknown(self, command_id: str, attempt_id: str, project_id: str):
        """Keep all unresolved upper bounds after a possibly sent attempt."""
        def operation(conn):
            attempt = self._attempt(conn, attempt_id, project_id)
            if attempt["completion_state"] == "not_sent":
                raise InvalidState("proved unsent attempt cannot become sent-unknown")
            if attempt["dispatch_state"] not in ("intent", "unknown"):
                raise InvalidState("only dispatched attempts can have unknown external usage")
            conn.execute("UPDATE attempts SET dispatch_state='unknown',completion_state='interrupted' WHERE attempt_id=? AND completion_state!='returned'",
                         (attempt_id,))
            conn.execute("UPDATE attempt_resources SET state='unknown' WHERE attempt_id=? AND state='reserved'", (attempt_id,))
            event(self.db, conn, attempt["task_id"], "attempt_interrupted", {"usage": "unknown"}, attempt_id)
            return {"attempt_id": attempt_id, "usage": "unknown"}

        receipt = self.db.command(command_id, "record_unknown", {"attempt": attempt_id, "project": project_id}, operation, control=True)
        with self._permit_lock:
            self._permits.pop(attempt_id, None)
        return receipt

    def release_unsent(self, command_id: str, attempt_id: str, project_id: str):
        """Release only when persistent state proves dispatch was never authorized."""
        def operation(conn):
            attempt = self._attempt(conn, attempt_id, project_id)
            if attempt["dispatch_state"] not in ("reserved", "not_sent"):
                raise InvalidState("cannot release a sent or dispatch-unknown attempt")
            for row in conn.execute("SELECT * FROM attempt_resources WHERE attempt_id=?", (attempt_id,)).fetchall():
                if row["resource"] == Resource.MODEL_ATTEMPTS or row["state"] == "released":
                    continue
                if row["state"] == "settled":
                    raise InvalidState("settled usage cannot be released")
                self._entry(conn, command_id, attempt["task_id"], attempt_id, row["resource"], "release", "release",
                            -(row["reserved_amount"] or 0), 0, "proved_not_sent", row["price_version"], {"not_sent": True})
                conn.execute("UPDATE attempt_resources SET actual_amount=0,state='released',revision=revision+1 "
                             "WHERE attempt_id=? AND resource=?", (attempt_id, row["resource"]))
            conn.execute("UPDATE attempts SET dispatch_state='not_sent',completion_state='not_sent',finished_at=? WHERE attempt_id=?",
                         (self.db.clock.now().utc_us, attempt_id))
            event(self.db, conn, attempt["task_id"], "attempt_not_sent", {}, attempt_id)
            return {"attempt_id": attempt_id, "released": True, "attempt_count_retained": True}

        receipt = self.db.command(command_id, "release_unsent", {"attempt": attempt_id, "project": project_id}, operation, control=True)
        with self._permit_lock:
            self._permits.pop(attempt_id, None)
        return receipt

    def settle(self, command_id: str, attempt_id: str, project_id: str, *, event_key: str,
               actual: dict[str, int | None], expected_revisions: dict[str, int] | None = None):
        """Known values settle; None retains uncertainty. Existing known values
        require a revision-checked explicit correction instead of a new event key.
        """
        identifier(event_key, "event_key")
        actual = dict(actual)
        if not actual or not set(actual).issubset({r.value for r in Resource} - {Resource.MODEL_ATTEMPTS.value}):
            raise InvalidInput("invalid actual resource set")
        for key, value in actual.items():
            if value is not None:
                integer(value, key)
        expected_revisions = dict(expected_revisions or {})
        for key, value in expected_revisions.items():
            if key not in actual:
                raise InvalidInput("unexpected revision key")
            integer(value, "resource_revision")
        payload = {"attempt": attempt_id, "project": project_id, "event_key": event_key,
                   "actual": actual, "expected_revisions": expected_revisions}

        def operation(conn):
            return self._settle_in_transaction(conn, command_id, attempt_id, project_id,
                                               event_key, actual, expected_revisions)

        return self.db.command(command_id, "settle_usage", payload, operation, control=True)

    def _settle_in_transaction(self, conn, command_id, attempt_id, project_id, event_key, actual, expected_revisions):
        attempt = self._attempt(conn, attempt_id, project_id)
        if attempt["dispatch_state"] not in ("intent", "unknown"):
            raise InvalidState("actual usage requires a dispatched attempt")
        for resource, amount in sorted(actual.items()):
            resource_event = "usage:" + event_key
            fingerprint = content_hash({"amount": amount, "revision": expected_revisions.get(resource)})
            existing = conn.execute("SELECT input_hash FROM budget_ledger WHERE attempt_id=? AND resource=? AND settlement_key=?",
                                    (attempt_id, resource, resource_event)).fetchone()
            if existing:
                if existing[0] != fingerprint:
                    raise Conflict("usage event reused with different values")
                continue
            row = conn.execute("SELECT * FROM attempt_resources WHERE attempt_id=? AND resource=?", (attempt_id, resource)).fetchone()
            if row["state"] == "released":
                raise InvalidState("released reservation cannot accept usage")
            if row["state"] == "settled":
                if amount is None:
                    raise Conflict("known usage cannot be downgraded to unknown")
                if amount == row["actual_amount"]:
                    # Equivalent delivery under a different event id is a
                    # no-op, persisted so conflicting reuse still rejects.
                    reserve_delta = settled_delta = 0
                    op = "settle"
                else:
                    if expected_revisions.get(resource) != row["revision"]:
                        raise Conflict("correction requires current resource revision")
                    reserve_delta = 0
                    settled_delta = amount - row["actual_amount"]
                    op = "correction"
            else:
                if expected_revisions.get(resource, row["revision"]) != row["revision"]:
                    raise Conflict("resource revision changed")
                reserve_delta = 0 if amount is None else -(row["reserved_amount"] or 0)
                settled_delta = amount or 0
                op = "unknown" if amount is None else "settle"
            previous = conn.execute("SELECT entry_id FROM budget_ledger WHERE attempt_id=? AND resource=? "
                                    "AND op IN('settle','correction') ORDER BY entry_id DESC LIMIT 1",
                                    (attempt_id, resource)).fetchone()
            self._entry(conn, command_id, attempt["task_id"], attempt_id, resource,
                        resource_event, op, reserve_delta, settled_delta,
                        "unknown" if amount is None else "estimated", row["price_version"],
                        {"amount": amount, "revision": expected_revisions.get(resource)},
                        previous[0] if op == "correction" and previous else None)
            changed = row["actual_amount"] != amount or (amount is None and row["state"] != "unknown")
            conn.execute("UPDATE attempt_resources SET actual_amount=?,state=?,revision=revision+? WHERE attempt_id=? AND resource=?",
                         (amount, "unknown" if amount is None else "settled", int(changed), attempt_id, resource))
            if amount is not None and row["reserved_amount"] is not None and amount > row["reserved_amount"]:
                conn.execute("UPDATE budget_balances SET breached=1 WHERE task_id=? AND resource=?", (attempt["task_id"], resource))
        # This is ledger-only. It deliberately does not mark a logical step
        # committed or advance a checkpoint (future Runtime owns that).
        event(self.db, conn, attempt["task_id"], "usage_reconciled", {"event_key": event_key}, attempt_id)
        return {"attempt_id": attempt_id, "usage_recorded": True}


    def record_returned(self, command_id: str, attempt_id: str, project_id: str):
        """Storage fact only; no model response parsing or Runtime advancement."""
        def operation(conn):
            attempt = self._attempt(conn, attempt_id, project_id)
            if attempt["dispatch_state"] not in ("intent", "unknown"):
                raise InvalidState("attempt was not dispatched")
            conn.execute("UPDATE attempts SET completion_state='returned',finished_at=? WHERE attempt_id=?",
                         (self.db.clock.now().utc_us, attempt_id))
            event(self.db, conn, attempt["task_id"], "attempt_finished", {}, attempt_id)
            return {"attempt_id": attempt_id, "returned": True}
        receipt = self.db.command(command_id, "record_returned", {"attempt": attempt_id, "project": project_id}, operation, control=True)
        with self._permit_lock:
            self._permits.pop(attempt_id, None)
        return receipt

    def commit_model_result(self, command_id: str, attempt_id: str, project_id: str, *,
                            result: dict, actual: dict[str, int | None],
                            error_code: str | None, retryable: bool, retry_delay_us: int = 0):
        """Atomically store one bounded adapter outcome, accounting and retry gate.

        Does not parse Agent decisions, advance a plan, or change task terminal state.
        Unknown outcomes keep unresolved upper bounds; late usage uses settle().
        """
        result_json = canonical_json(result)
        if error_code is not None:
            identifier(error_code, "error_code")
        if type(retryable) is not bool:
            raise InvalidInput("retryable must be bool")
        integer(retry_delay_us, "retry_delay_us")
        retry_at = result.get("retry_at_us")
        if retryable:
            integer(retry_at, "retry_at_us")
        elif retry_at is not None:
            raise InvalidInput("nonretryable result cannot have a retry time")
        actual = dict(actual)
        if set(actual) != {r.value for r in Resource} - {Resource.MODEL_ATTEMPTS.value}:
            raise InvalidInput("all usage dimensions must be explicitly known or unknown")
        for key, value in actual.items():
            if value is not None:
                integer(value, key)
        payload = {"attempt": attempt_id, "project": project_id, "result": result,
                   "actual": actual, "error_code": error_code, "retryable": retryable,
                   "retry_delay_us": retry_delay_us}

        def operation(conn):
            attempt = self._attempt(conn, attempt_id, project_id)
            if attempt["result_json"] is not None:
                if attempt["result_json"] != result_json:
                    raise Conflict("attempt already has a different adapter outcome")
                # Validate usage identity too; a new command id cannot attach
                # different financial facts to an identical text response.
                self._settle_in_transaction(conn, command_id, attempt_id, project_id,
                                            "adapter-outcome-v1", actual, {})
                return {"attempt_id": attempt_id, "recorded": True}
            self._settle_in_transaction(conn, command_id, attempt_id, project_id,
                                        "adapter-outcome-v1", actual, {})
            unknown = result.get("result_state") == "unknown"
            conn.execute("UPDATE attempts SET result_json=?,provider_usage_json=?,error_code=?,"
                         "completion_state=?,dispatch_state=?,finished_at=? WHERE attempt_id=?",
                         (result_json, canonical_json(result.get("usage")), error_code,
                          "interrupted" if unknown else "returned",
                          "unknown" if unknown else attempt["dispatch_state"],
                          self.db.clock.now().utc_us, attempt_id))
            task = get_task(conn, attempt["task_id"], project_id)
            attached = conn.execute("SELECT 1 FROM runtime_configs WHERE task_id=?", (task["task_id"],)).fetchone()
            can_advance = True
            if attached:
                from ..runtime.storage import record_result
                can_advance = record_result(self.db, conn, task, attempt, result)
            try:
                live_task(self.db, task)
                if not can_advance:
                    raise InvalidState("stale Runtime result")
            except InvalidState:
                pass  # Late accounting must not advance a step or checkpoint.
            else:
                # One adapter outcome, not a Runtime decision checkpoint.
                # Pending permits a caller-controlled retry only after backoff.
                conn.execute("UPDATE steps SET status=?,next_eligible_at=?,output_ref=? WHERE step_id=?",
                             ("pending" if retryable else ("failed" if error_code else "committed"),
                              retry_at,
                              attempt_id, attempt["step_id"]))
                checkpoint(conn, attempt["task_id"], "model_outcome", db=self.db, command_id=command_id, attempt_id=attempt_id,
                           context_version=attempt["context_version"])
            event(self.db, conn, attempt["task_id"], "attempt_interrupted" if unknown else "attempt_finished",
                  {"error_code": error_code, "retryable": retryable}, attempt_id)
            return {"attempt_id": attempt_id, "recorded": True, "accounted_only": not can_advance}

        receipt = self.db.command(command_id, "commit_model_result", payload, operation, control=True)
        with self._permit_lock:
            self._permits.pop(attempt_id, None)
        return receipt

    def _entry(self, conn, command_id, task_id, attempt_id, resource, key, op,
               reserve_delta, settled_delta, known_state, price_version, payload, correction_of=None):
        fingerprint = content_hash(payload)
        conn.execute("""INSERT INTO budget_ledger(command_id,task_id,attempt_id,resource,settlement_key,input_hash,
                     op,reserve_delta,settled_delta,known_state,price_version,correction_of,created_at)
                     VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                     (command_id, task_id, attempt_id, resource, key, fingerprint, op, reserve_delta,
                      settled_delta, known_state, price_version, correction_of, self.db.clock.now().utc_us))
        balance = conn.execute("SELECT * FROM budget_balances WHERE task_id=? AND resource=?", (task_id, resource)).fetchone()
        reserved = integer(balance["outstanding_reserved"] + reserve_delta, "reserved balance")
        settled = integer(balance["settled_amount"] + settled_delta, "settled balance")
        occupied = integer(reserved + settled, "occupied balance")
        breached = balance["breached"] or (balance["limit_amount"] is not None and occupied > balance["limit_amount"])
        conn.execute("UPDATE budget_balances SET outstanding_reserved=?,settled_amount=?,breached=?,balance_version=balance_version+1 "
                     "WHERE task_id=? AND resource=?", (reserved, settled, int(breached), task_id, resource))

    def balances(self, task_id: str, project_id: str) -> list[dict]:
        with self.db.read() as conn:
            get_task(conn, task_id, project_id)
            return [dict(row) for row in conn.execute("SELECT * FROM budget_balances WHERE task_id=? ORDER BY resource", (task_id,))]

    def attempt(self, attempt_id: str, project_id: str) -> dict:
        with self.db.read() as conn:
            row = dict(self._attempt(conn, attempt_id, project_id))
            row["resources"] = [dict(r) for r in conn.execute("SELECT * FROM attempt_resources WHERE attempt_id=? ORDER BY resource", (attempt_id,))]
            return row

    def cost_summary(self, task_id: str, project_id: str) -> dict:
        with self.db.read() as conn:
            get_task(conn, task_id, project_id)
            balance = conn.execute("SELECT * FROM budget_balances WHERE task_id=? AND resource='cost_nano_usd'", (task_id,)).fetchone()
            unknown = conn.execute("""SELECT COUNT(*),SUM(CASE WHEN r.reserved_amount IS NULL THEN 1 ELSE 0 END)
                FROM attempt_resources r JOIN attempts a ON a.attempt_id=r.attempt_id
                WHERE a.task_id=? AND r.resource='cost_nano_usd' AND r.state IN('reserved','unknown')""", (task_id,)).fetchone()
            return {"currency": "USD", "unit": "nano_usd", "cost_mode": "synthetic_control",
                    "known_subtotal": balance["settled_amount"], "unknown_attempt_count": unknown[0],
                    "outstanding_upper_bound": None if unknown[1] else balance["outstanding_reserved"],
                    "total_amount": None if unknown[0] else balance["settled_amount"],
                    "total_cost_state": "simulated_unknown" if unknown[0] else "simulated_known",
                    "breached": bool(balance["breached"])}
