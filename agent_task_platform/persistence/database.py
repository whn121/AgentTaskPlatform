"""SQLite ownership, verified migrations and atomic idempotent commands.

This is a local-filesystem, one-instance store. It does not own model I/O.
"""
from contextlib import contextmanager
import fcntl
import hashlib
import json
import os
from pathlib import Path
import sqlite3
from threading import BoundedSemaphore, Lock
import time
from typing import Callable
from uuid import uuid4

from ..clock import Clock, SystemClock
from ..domain.errors import (CommitUnknown, Conflict, InstanceLocked, InvalidInput,
                             SchemaError, StorageUnavailable)
from ..domain.types import canonical_json, content_hash, identifier
from .commands import CommandReceipt
from .writer import Writer


class Database:
    def __init__(self, path: str | Path, *, clock: Clock | None = None,
                 fault_hook: Callable[[str, str], None] | None = None):
        self.path = Path(path).resolve()
        self.clock = clock or SystemClock()
        self.epoch = str(uuid4())
        self.fault_hook = fault_hook  # Trusted test hook; never loaded from task data.
        self._state_lock = Lock()
        # Report projection validation is CPU/read intensive and idempotent;
        # one gate admission avoids duplicate submissions exhausting read slots.
        self._report_validation_lock = Lock()
        self._healthy = True
        self._closed = False
        self._read_slots = BoundedSemaphore(4)
        self._fd: int | None = None
        legacy = Path(__file__).resolve().parents[2] / "data/platform.db"
        if self.path == legacy.resolve() or (self.path.exists() and legacy.exists()
                                            and os.path.samefile(self.path, legacy)):
            raise InvalidInput("reference database must not be used")
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._fd = os.open(self.path, os.O_CREAT | os.O_RDWR, 0o600)
        os.set_inheritable(self._fd, False)
        try:
            # Lock the DB inode itself, so hard-link aliases cannot bypass it.
            try:
                fcntl.flock(self._fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError as exc:
                raise InstanceLocked("database already owned") from exc
            self._writer = Writer(self._open_writer, self._execute)
        except BaseException:
            os.close(self._fd)
            self._fd = None
            raise

    @property
    def healthy(self) -> bool:
        with self._state_lock:
            return self._healthy and not self._closed

    def _set_health(self, value: bool) -> None:
        with self._state_lock:
            self._healthy = value

    def _open_writer(self) -> sqlite3.Connection:
        if os.stat(self.path).st_ino != os.fstat(self._fd).st_ino:
            raise StorageUnavailable("database identity changed")
        conn = sqlite3.connect(self.path, isolation_level=None, timeout=0.1)
        conn.row_factory = sqlite3.Row
        try:
            conn.execute("PRAGMA foreign_keys=ON")
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("PRAGMA synchronous=FULL")
            conn.execute("PRAGMA busy_timeout=100")
            self._migrate(conn)
            return conn
        except BaseException:
            conn.close()
            raise

    def _migrate(self, conn: sqlite3.Connection) -> None:
        sources = [Path(__file__).parent / "migrations" / name for name in
                   ("001_control.sql", "002_runtime.sql", "003_runtime_loop.sql", "004_tools_evidence.sql",
                    "005_investigation.sql", "006_evidence_context.sql", "007_investigation_execution.sql",
                    "008_final_report_gate.sql")]
        scripts = [source.read_text(encoding="utf-8") for source in sources]
        expected = [(i + 1, hashlib.sha256(script.encode("utf-8")).hexdigest())
                    for i, script in enumerate(scripts)]
        names = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        versions = []
        if names:
            if "schema_version" not in names:
                raise SchemaError("unversioned database; automatic adoption is forbidden")
            versions = [tuple(row) for row in conn.execute(
                "SELECT version,migration_hash FROM schema_version ORDER BY version")]
            if not versions or versions != expected[:len(versions)]:
                raise SchemaError("unsupported version or migration checksum mismatch")
            if conn.execute("PRAGMA foreign_key_check").fetchone():
                raise SchemaError("foreign key validation failed before migration")
        # All pending versions share one transaction. Never rewrite a previous checksum.
        if len(versions) < len(expected):
            conn.execute("BEGIN IMMEDIATE")
            try:
                for index in range(len(versions), len(expected)):
                    statement = ""
                    for line in scripts[index].splitlines(keepends=True):
                        statement += line
                        if sqlite3.complete_statement(statement):
                            conn.execute(statement)
                            statement = ""
                    if statement.strip():
                        raise SchemaError("incomplete migration")
                    version, digest = expected[index]
                    conn.execute("INSERT INTO schema_version VALUES(?,?,?)",
                                 (version, digest, self.clock.now().utc_us))
                    self._fault("before_migration_commit", str(version))
                if conn.execute("PRAGMA foreign_key_check").fetchone():
                    raise SchemaError("foreign key validation failed during migration")
                conn.execute("COMMIT")
            except BaseException:
                if conn.in_transaction:
                    conn.execute("ROLLBACK")
                raise
        if conn.execute("PRAGMA foreign_key_check").fetchone():
            raise SchemaError("foreign key validation failed")

    @staticmethod
    def _execute(conn: sqlite3.Connection, function: Callable, deadline: float):
        return function(conn, deadline)

    def command(self, command_id: str, kind: str, payload: dict, operation: Callable,
                *, control: bool = False, timeout: float = 5) -> CommandReceipt:
        identifier(command_id, "command_id")
        identifier(kind, "command_type")
        fingerprint = content_hash({"kind": kind, "payload": payload})

        def execute(conn: sqlite3.Connection, deadline: float):
            if not self.healthy:
                raise StorageUnavailable("storage requires reconciliation")
            commit_started = False
            committed = False
            try:
                self._fault("before_begin", command_id)
                conn.execute("BEGIN IMMEDIATE")
                old = conn.execute("SELECT * FROM command_results WHERE command_id=?", (command_id,)).fetchone()
                if old:
                    if old["input_hash"] != fingerprint:
                        raise Conflict("command_id reused with different input")
                    conn.execute("ROLLBACK")
                    return CommandReceipt(command_id, json.loads(old["result_json"]), True)
                result = operation(conn)
                result_json = canonical_json(result)
                conn.execute("INSERT INTO command_results(command_id,input_hash,command_type,result_json,committed_at) "
                             "VALUES(?,?,?,?,?)", (command_id, fingerprint, kind, result_json, self.clock.now().utc_us))
                self._fault("before_commit", command_id)
                commit_started = True
                while True:
                    try:
                        conn.execute("COMMIT")
                        committed = True
                        break
                    except sqlite3.OperationalError as exc:
                        if getattr(exc, "sqlite_errorcode", 0) not in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED):
                            raise
                        if time.monotonic() >= deadline:
                            conn.execute("ROLLBACK")
                            commit_started = False
                            raise StorageUnavailable("commit busy; rollback confirmed") from exc
                self._fault("after_commit_before_receipt", command_id)
                return CommandReceipt(command_id, json.loads(result_json))
            except BaseException as exc:
                if committed or commit_started:
                    self._set_health(False)
                    if conn.in_transaction:
                        try:
                            conn.execute("ROLLBACK")
                        except sqlite3.Error:
                            pass
                    raise CommitUnknown("commit outcome must be reconciled by command_id") from exc
                if conn.in_transaction:
                    try:
                        conn.execute("ROLLBACK")
                    except sqlite3.Error as rollback_error:
                        self._set_health(False)
                        raise CommitUnknown("rollback outcome unknown") from rollback_error
                if isinstance(exc, sqlite3.IntegrityError):
                    raise Conflict("database invariant or unique constraint rejected command") from exc
                if isinstance(exc, sqlite3.Error):
                    if getattr(exc, "sqlite_errorcode", 0) not in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED):
                        self._set_health(False)
                    raise StorageUnavailable("database command failed") from exc
                raise

        return self._writer.submit(execute, control=control, timeout=timeout).result()

    def _fault(self, phase: str, command_id: str) -> None:
        if self.fault_hook:
            self.fault_hook(phase, command_id)

    def reconcile(self, command_id: str) -> CommandReceipt | None:
        """Lookup a possibly committed command; never returns dispatch authority.

        Storage integrity/ledger consistency are checked before allowing writes.
        Application recovery of outstanding attempts is intentionally separate.
        """
        identifier(command_id, "command_id")

        def reconcile(conn: sqlite3.Connection, deadline: float):
            if conn.in_transaction:
                raise StorageUnavailable("unresolved transaction")
            if conn.execute("PRAGMA quick_check").fetchone()[0] != "ok" or conn.execute("PRAGMA foreign_key_check").fetchone():
                raise StorageUnavailable("integrity check failed")
            mismatch = conn.execute("""
                SELECT 1 FROM budget_balances b LEFT JOIN
                 (SELECT task_id,resource,SUM(reserve_delta) r,SUM(settled_delta) s
                  FROM budget_ledger GROUP BY task_id,resource) l
                ON b.task_id=l.task_id AND b.resource=l.resource
                WHERE b.outstanding_reserved!=COALESCE(l.r,0) OR b.settled_amount!=COALESCE(l.s,0)
                LIMIT 1""").fetchone()
            if mismatch:
                raise StorageUnavailable("ledger reconstruction mismatch")
            row = conn.execute("SELECT result_json FROM command_results WHERE command_id=?", (command_id,)).fetchone()
            self._set_health(True)
            return CommandReceipt(command_id, json.loads(row[0]), True) if row else None

        return self._writer.submit(reconcile, control=True).result()

    @contextmanager
    def read(self):
        if self._closed:
            raise StorageUnavailable("database closed")
        if not self._read_slots.acquire(timeout=0.1):
            raise StorageUnavailable("reader capacity exhausted")
        conn = None
        try:
            conn = sqlite3.connect(self.path.as_uri() + "?mode=ro", uri=True, isolation_level=None, timeout=0.1)
            conn.row_factory = sqlite3.Row
            end = time.monotonic() + 2
            conn.set_progress_handler(lambda: int(time.monotonic() > end), 1000)
            conn.execute("PRAGMA foreign_keys=ON")
            conn.execute("PRAGMA query_only=ON")
            conn.execute("BEGIN")
            yield conn
        finally:
            if conn is not None:
                conn.close()
            self._read_slots.release()

    def close(self) -> None:
        if self._closed:
            return
        self._writer.close()
        with self._state_lock:
            self._closed = True
        if self._fd is not None:
            os.close(self._fd)
            self._fd = None

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()
