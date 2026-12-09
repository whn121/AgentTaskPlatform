"""Atomic task/slot repository primitives, not a scheduler or Agent Runtime."""
from dataclasses import asdict
import sqlite3
from uuid import uuid4

from ..domain.errors import CapacityExceeded, Conflict, InvalidInput, InvalidState, NotFound
from ..domain.state import validate_transition
from ..domain.types import (CleanupProof, ExecutionStatus as S, InvestigationOutcome as O,
                            TaskInput, TaskRecord, canonical_json, content_hash, identifier,
                            integer, runtime_scope)
from .database import Database, task_control


def get_task(conn: sqlite3.Connection, task_id: str, project_id: str) -> sqlite3.Row:
    row = conn.execute("SELECT * FROM tasks WHERE task_id=? AND project_id=?", (task_id, project_id)).fetchone()
    if not row:
        raise NotFound("task not found in project")
    return row


def expect_version(task: sqlite3.Row, version: int) -> None:
    integer(version, "expected_version")
    if task["task_version"] != version:
        raise Conflict("task version changed")


def live_task(db: Database, task: sqlite3.Row) -> None:
    if task["execution_status"] != S.RUNNING or task["cancel_requested_at"] is not None:
        raise InvalidState("task is not eligible for execution")
    now = db.clock.now()
    if now.utc_us < task["last_seen_utc"] - 2_000_000:
        raise InvalidState("CLOCK_UNTRUSTED")
    if task["accepted_epoch"] == db.epoch:
        elapsed = now.monotonic_us - task["accepted_monotonic"]
        if abs(now.utc_us - task["accepted_at"] - elapsed) > 2_000_000 or elapsed < 0:
            raise InvalidState("CLOCK_UNTRUSTED")
        expired = elapsed >= task["deadline_at"] - task["accepted_at"]
    else:
        expired = now.utc_us >= task["deadline_at"]
    if expired:
        raise InvalidState("task deadline expired")


def event(db: Database, conn: sqlite3.Connection, task_id: str, kind: str,
          payload: dict | None = None, attempt_id: str | None = None) -> None:
    now = db.clock.now()
    row = conn.execute("UPDATE tasks SET event_seq=event_seq+1,last_seen_utc=MAX(last_seen_utc,?) "
                       "WHERE task_id=? RETURNING event_seq", (now.utc_us, task_id)).fetchone()
    conn.execute("INSERT INTO events VALUES(?,?,?,?,?,?,?,?)",
                 (task_id, row[0], attempt_id, kind, now.utc_us, now.monotonic_us,
                  db.epoch, canonical_json(payload or {})))


def checkpoint(conn: sqlite3.Connection, task_id: str, phase: str, *, attempt_id: str | None = None,
               context_version: int | None = None, logical_action: str | None = None, db: Database | None = None,
               command_id: str | None = None) -> None:
    if conn.execute("SELECT 1 FROM runtime_configs WHERE task_id=?", (task_id,)).fetchone():
        if db is None or command_id is None:
            raise InvalidState("Runtime checkpoint requires transaction provenance")
        from ..runtime.storage import write_checkpoint
        write_checkpoint(db, conn, task_id, command_id, phase)
        return
    row = conn.execute("UPDATE tasks SET checkpoint_revision=checkpoint_revision+1,"
                       "task_version=task_version+1 WHERE task_id=? RETURNING checkpoint_revision,rounds_used",
                       (task_id,)).fetchone()
    conn.execute("INSERT INTO checkpoints(task_id,revision,phase,next_logical_action,rounds_used,"
                 "active_attempt_id,context_version) VALUES(?,?,?,?,?,?,?)",
                 (task_id, row[0], phase, logical_action, row[1], attempt_id, context_version))


def task_record(row: sqlite3.Row) -> TaskRecord:
    return TaskRecord(row["task_id"], row["project_id"], S(row["execution_status"]),
                      O(row["investigation_outcome"]), row["task_version"], row["accepted_at"],
                      row["deadline_at"], row["cancel_requested_at"])


class TaskRepository:
    def __init__(self, database: Database):
        self.db = database

    @task_control('register_project')
    def register_project(self, command_id: str, project_id: str, *, enabled: bool = True):
        identifier(project_id, "project_id")
        if type(enabled) is not bool:
            raise InvalidInput("enabled must be bool")

        def operation(conn):
            conn.execute("INSERT INTO projects VALUES(?,?,?) ON CONFLICT(project_id) DO UPDATE SET enabled=excluded.enabled",
                         (project_id, "local-v1", int(enabled)))
            return {"project_id": project_id, "enabled": enabled}

        return self.db.command(command_id, "register_project", {"project_id": project_id, "enabled": enabled}, operation)

    @task_control('submit_task')
    def submit(self, command_id: str, request: TaskInput):
        runtime_scope(request.prompt)  # Before command/lease/transaction, including direct callers.
        payload = request.payload()
        fingerprint = content_hash(payload)

        def operation(conn):
            project = conn.execute("SELECT enabled FROM projects WHERE project_id=?", (request.project_id,)).fetchone()
            if not project or not project[0]:
                raise NotFound("project not enabled")
            old = conn.execute("SELECT task_id,request_hash FROM tasks WHERE project_id=? AND idempotency_key=?",
                               (request.project_id, request.idempotency_key)).fetchone()
            if old:
                if old["request_hash"] != fingerprint:
                    raise Conflict("IDEMPOTENCY_CONFLICT")
                return {"task_id": old["task_id"], "duplicate": True}
            if not request.profile_version.startswith(("scripted-", "openai-")):
                raise InvalidInput("unsupported model profile")
            for ref in request.snapshot_refs:
                if not conn.execute('SELECT 1 FROM snapshots WHERE snapshot_id=? AND project_id=?',
                                    (ref, request.project_id)).fetchone():
                    raise NotFound('authorized snapshot unavailable')
            if request.snapshot_refs:
                from ..tools.contracts import safe_content
                safe_content(payload['prompt'])
            # Fill any existing waiting tasks first, without bypassing FIFO.
            self._claim(conn, command_id)
            free = conn.execute("SELECT slot_id FROM execution_slots WHERE state='free' ORDER BY slot_id LIMIT 1").fetchone()
            queued = conn.execute("SELECT COUNT(*) FROM tasks WHERE execution_status='queued'").fetchone()[0]
            if not free and queued >= 20:
                raise CapacityExceeded("waiting capacity exhausted")
            task_id = str(uuid4())
            now = self.db.clock.now()
            deadline = integer(now.utc_us + request.budget.duration_us, "deadline")
            conn.execute("""INSERT INTO tasks(task_id,project_id,idempotency_key,request_hash,execution_status,
                         accepted_at,deadline_at,accepted_monotonic,accepted_epoch,last_seen_utc)
                         VALUES(?,?,?,?,'queued',?,?,?,?,?)""",
                         (task_id, request.project_id, request.idempotency_key, fingerprint,
                          now.utc_us, deadline, now.monotonic_us, self.db.epoch, now.utc_us))
            conn.execute("INSERT INTO task_inputs VALUES(?,?,?,?)",
                         (task_id, canonical_json(payload), request.profile_version, fingerprint))
            conn.execute("INSERT INTO checkpoints(task_id,revision,phase,rounds_used) VALUES(?,0,'accepted',0)", (task_id,))
            for resource, limit in request.budget.resources().items():
                conn.execute("INSERT INTO budget_balances(task_id,resource,currency,limit_amount) VALUES(?,?,?,?)",
                             (task_id, resource, "USD" if resource == "cost_nano_usd" else "N/A", limit))
            event(self.db, conn, task_id, "task_accepted")
            self._claim(conn, command_id)
            return {"task_id": task_id, "duplicate": False}

        return self.db.command(command_id, "submit_task", {"input": payload, "key": request.idempotency_key}, operation)

    def _claim(self, conn, command_id) -> list[str]:
        claimed = []
        for slot in conn.execute("SELECT * FROM execution_slots WHERE state='free' ORDER BY slot_id").fetchall():
            while True:
                task = conn.execute("SELECT * FROM tasks WHERE execution_status='queued' ORDER BY created_seq LIMIT 1").fetchone()
                if not task:
                    break
                if task["deadline_at"] <= self.db.clock.now().utc_us:
                    self._terminal(conn, task, S.TIMED_OUT, O.NOT_CONCLUDED, "DEADLINE_EXCEEDED", command_id)
                    continue
                conn.execute("UPDATE tasks SET execution_status='running' WHERE task_id=?", (task["task_id"],))
                conn.execute("UPDATE execution_slots SET state='active',owner_task_id=?,executor_epoch=?,"
                             "slot_version=slot_version+1,cleanup_proof_json=NULL WHERE slot_id=?",
                             (task["task_id"], self.db.epoch, slot["slot_id"]))
                checkpoint(conn, task["task_id"], "claimed", db=self.db, command_id=command_id)
                event(self.db, conn, task["task_id"], "task_started")
                claimed.append(task["task_id"])
                break
        return claimed

    @task_control('claim_waiting')
    def claim_waiting(self, command_id: str):
        return self.db.command(command_id, "claim_waiting", {}, lambda conn: {"claimed": self._claim(conn, command_id)}, control=True)

    @task_control('expire_queued')
    def expire_queued(self, command_id):
        """Control-only timeout; cannot dispatch or select a caller's status."""
        def operation(conn):
            rows = conn.execute("SELECT * FROM tasks WHERE execution_status='queued' AND deadline_at<=?",
                                (self.db.clock.now().utc_us,)).fetchall()
            for task in rows:
                self._terminal(conn, task, S.TIMED_OUT, O.NOT_CONCLUDED, 'DEADLINE_EXCEEDED', command_id)
            return {'expired': [task['task_id'] for task in rows]}
        return self.db.command(command_id, 'expire_queued', {}, operation, control=True)

    def get(self, task_id: str, project_id: str) -> TaskRecord:
        with self.db.read() as conn:
            return task_record(get_task(conn, task_id, project_id))

    def slots(self) -> list[dict]:
        with self.db.read() as conn:
            return [dict(r) for r in conn.execute("SELECT * FROM execution_slots ORDER BY slot_id")]

    @task_control('request_cancel')
    def request_cancel(self, command_id: str, task_id: str, project_id: str):
        def operation(conn):
            task = get_task(conn, task_id, project_id)
            if S(task["execution_status"]).terminal or task["cancel_requested_at"] is not None:
                return {"status": task["execution_status"], "cancel_requested": task["cancel_requested_at"] is not None}
            if self.db.clock.now().utc_us >= task["deadline_at"]:
                self._terminal(conn, task, S.TIMED_OUT, O.NOT_CONCLUDED, "DEADLINE_EXCEEDED", command_id)
                return {"status": S.TIMED_OUT, "cancel_requested": False}
            event(self.db, conn, task_id, "cancel_requested")
            conn.execute("UPDATE tasks SET cancel_requested_at=?,cancel_seq=event_seq,task_version=task_version+1 "
                         "WHERE task_id=?", (self.db.clock.now().utc_us, task_id))
            if task["execution_status"] == S.QUEUED:
                self._terminal(conn, get_task(conn, task_id, project_id), S.CANCELLED, O.NOT_CONCLUDED, None, command_id)
                return {"status": S.CANCELLED, "cancel_requested": True}
            return {"status": S.RUNNING, "cancel_requested": True}

        return self.db.command(command_id, "request_cancel", {"task": task_id, "project": project_id}, operation, control=True)

    def finish(self, command_id: str, task_id: str, project_id: str, *, expected_version: int,
               status: S, error_code: str | None = None):
        status = S(status)
        if status not in (S.FAILED, S.CANCELLED, S.TIMED_OUT):
            raise InvalidInput("this batch exposes only failure/cancellation/timeout finalization")
        if error_code is not None:
            identifier(error_code, "error_code")

        def operation(conn):
            task = get_task(conn, task_id, project_id)
            expect_version(task, expected_version)
            # Deterministic precedence: terminal > prior cancellation > deadline > failure.
            if task["cancel_requested_at"] is not None:
                target = S.CANCELLED
            elif self.db.clock.now().utc_us >= task["deadline_at"]:
                target = S.TIMED_OUT
            else:
                target = status
                if target != S.FAILED:
                    raise InvalidState("cancellation/timeout prerequisite not satisfied")
            self._terminal(conn, task, target, O.NOT_CONCLUDED, error_code, command_id)
            return {"status": target}

        return self.db.command(command_id, "finish_task", {"task": task_id, "project": project_id,
                               "version": expected_version, "status": status, "error_code": error_code}, operation, control=True)

    def _terminal(self, conn, task, status: S, outcome: O, error_code, command_id):
        validate_transition(S(task["execution_status"]), status, outcome)
        conn.execute("UPDATE tasks SET execution_status=?,investigation_outcome=?,finished_at=?,error_code=? WHERE task_id=?",
                     (status, outcome, self.db.clock.now().utc_us, error_code, task["task_id"]))
        conn.execute("UPDATE execution_slots SET state='draining',slot_version=slot_version+1 WHERE owner_task_id=?",
                     (task["task_id"],))
        if conn.execute("SELECT 1 FROM runtime_configs WHERE task_id=?", (task["task_id"],)).fetchone():
            conn.execute("UPDATE runtime_rounds SET state='aborted' WHERE task_id=? AND state='open'", (task["task_id"],))
        checkpoint(conn, task["task_id"], "terminal", db=self.db, command_id=command_id)
        event(self.db, conn, task["task_id"], "task_terminal", {"status": status, "outcome": outcome})

    def confirm_cleanup(self, command_id: str, project_id: str, proof: CleanupProof):
        if not proof.confirmed or proof.active_handles != 0:
            raise InvalidState("cleanup has not been confirmed")

        def operation(conn):
            task = get_task(conn, proof.task_id, project_id)
            slot = conn.execute("SELECT * FROM execution_slots WHERE owner_task_id=?", (proof.task_id,)).fetchone()
            if not S(task["execution_status"]).terminal or not slot or slot["state"] != "draining":
                raise InvalidState("only a terminal draining owner may release a slot")
            if slot["slot_version"] != proof.slot_version or slot["executor_epoch"] != proof.executor_epoch:
                raise Conflict("stale cleanup proof")
            conn.execute("UPDATE execution_slots SET state='free',owner_task_id=NULL,executor_epoch=NULL,"
                         "slot_version=slot_version+1,cleanup_proof_json=? WHERE slot_id=?",
                         (canonical_json(asdict(proof)), slot["slot_id"]))
            event(self.db, conn, proof.task_id, "cleanup_confirmed", {"slot_id": slot["slot_id"]})
            return {"slot_id": slot["slot_id"], "state": "free"}

        return self.db.command(command_id, "confirm_cleanup", {"project": project_id, "proof": asdict(proof)}, operation, control=True)

    def events(self, task_id: str, project_id: str, *, after_seq: int = 0, limit: int = 100) -> list[dict]:
        integer(after_seq, "after_seq"); integer(limit, "limit", minimum=1)
        if limit > 500:
            raise InvalidInput("event page exceeds 500")
        with self.db.read() as conn:
            get_task(conn, task_id, project_id)
            return [dict(row) for row in conn.execute("SELECT * FROM events WHERE task_id=? AND seq>? ORDER BY seq LIMIT ?",
                                                    (task_id, after_seq, limit))]

    def check_invariants(self) -> list[str]:
        """Diagnostic assertions over one read snapshot; no destructive repair."""
        with self.db.read() as conn:
            errors = []
            slots = conn.execute("SELECT slot_id FROM execution_slots ORDER BY slot_id").fetchall()
            if [r[0] for r in slots] != [0, 1]:
                errors.append("slot cardinality")
            if conn.execute("SELECT COUNT(*) FROM tasks WHERE execution_status='queued'").fetchone()[0] > 20:
                errors.append("queue capacity")
            if conn.execute("""SELECT 1 FROM tasks t LEFT JOIN execution_slots s ON t.task_id=s.owner_task_id
                WHERE (t.execution_status='running' AND (s.state IS NULL OR s.state!='active'))
                OR (s.state='active' AND t.execution_status!='running')
                OR (s.state='draining' AND t.execution_status IN('queued','running')) LIMIT 1""").fetchone():
                errors.append("task-slot ownership")
            if conn.execute("""SELECT 1 FROM budget_balances b LEFT JOIN
                (SELECT task_id,resource,SUM(reserve_delta) r,SUM(settled_delta) s
                 FROM budget_ledger GROUP BY task_id,resource) l
                ON b.task_id=l.task_id AND b.resource=l.resource
                WHERE b.outstanding_reserved!=COALESCE(l.r,0) OR b.settled_amount!=COALESCE(l.s,0) LIMIT 1""").fetchone():
                errors.append("ledger reconstruction")
            if conn.execute("PRAGMA foreign_key_check").fetchone():
                errors.append("foreign keys")
            if conn.execute("""SELECT 1 FROM tasks t LEFT JOIN checkpoints c
                ON t.task_id=c.task_id AND t.checkpoint_revision=c.revision
                WHERE c.task_id IS NULL LIMIT 1""").fetchone():
                errors.append("checkpoint pointer")
            if conn.execute("""SELECT 1 FROM tasks t LEFT JOIN
                (SELECT task_id,COUNT(*) n,MAX(seq) m FROM events GROUP BY task_id) e
                ON e.task_id=t.task_id WHERE COALESCE(e.n,0)!=t.event_seq
                OR COALESCE(e.m,0)!=t.event_seq LIMIT 1""").fetchone():
                errors.append("event sequence")
            if conn.execute("""SELECT 1 FROM budget_balances b LEFT JOIN
                (SELECT a.task_id,r.resource,SUM(COALESCE(r.reserved_amount,0)) n
                 FROM attempt_resources r JOIN attempts a ON a.attempt_id=r.attempt_id
                 WHERE r.state IN('reserved','unknown') GROUP BY a.task_id,r.resource) x
                ON x.task_id=b.task_id AND x.resource=b.resource
                WHERE b.outstanding_reserved!=COALESCE(x.n,0) LIMIT 1""").fetchone():
                errors.append("reservation reconstruction")
            if conn.execute('SELECT 1 FROM task_tool_policy p LEFT JOIN (SELECT task_id,SUM(amount) n FROM tool_budget_ledger GROUP BY task_id) l '
                            'ON p.task_id=l.task_id WHERE COALESCE(l.n,0)>p.tool_limit LIMIT 1').fetchone():
                errors.append('tool budget ceiling')
            if conn.execute('SELECT 1 FROM tool_attempts a LEFT JOIN tool_budget_ledger l ON a.attempt_id=l.attempt_id '
                            'WHERE l.attempt_id IS NULL OR a.task_id!=l.task_id LIMIT 1').fetchone():
                errors.append('tool count reconstruction')
            if conn.execute("SELECT 1 FROM tool_attempts WHERE execution_state='succeeded' AND cleanup_state!='confirmed' LIMIT 1").fetchone():
                errors.append('tool result without cleanup')
            if conn.execute('SELECT 1 FROM task_evidence t JOIN evidence e USING(evidence_id) JOIN tasks k ON k.task_id=t.task_id '
                            'JOIN tool_attempts a ON a.attempt_id=t.tool_attempt_id '
                            "WHERE e.project_id!=k.project_id OR a.task_id!=t.task_id OR a.execution_state!='succeeded' LIMIT 1").fetchone():
                errors.append('evidence acquisition provenance')
            return errors
