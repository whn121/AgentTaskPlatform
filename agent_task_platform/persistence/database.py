"""SQLite ownership, verified migrations and atomic idempotent commands.

This is a local-filesystem, one-instance store. It does not own model I/O.
"""
from contextlib import contextmanager
from contextvars import ContextVar
from concurrent.futures import Future
import asyncio
import fcntl
import hashlib
import json
import math
import os
from pathlib import Path
import sqlite3
from threading import BoundedSemaphore, Lock
import time
from typing import Callable
from functools import wraps
from threading import get_ident
from uuid import uuid4

from ..clock import Clock, SystemClock
from ..domain.errors import (CommitUnknown, Conflict, InstanceLocked, InvalidInput,
                             InvalidState, SchemaError, StorageUnavailable)
from ..domain.types import canonical_json, content_hash, identifier
from .commands import CommandReceipt
from .writer import Writer

# Trusted RepositoryIO context, captured before crossing the writer queue.
# No inheritance from asyncio Tasks into worker threads is assumed.
command_admission = ContextVar('repository-command-admission', default=None)
_external_command = ContextVar('trusted-task-control-command', default=None)


def task_control(kind):
    """Fixed trusted TaskRepository entry, never a caller-supplied kind grant."""
    def decorate(fn):
        @wraps(fn)
        def invoke(repository, *args, **kwargs):
            grant = (repository.db, kind, fn)
            token = _external_command.set(grant)
            try:
                return fn(repository, *args, **kwargs)
            finally:
                _external_command.reset(token)
        return invoke
    return decorate


class Database:
    _close_owners = set()
    _close_owners_lock = Lock()
    _close_receipts = {}  # Independent root established before publication.

    def __init__(self, path: str | Path, *, clock: Clock | None = None,
                 fault_hook: Callable[[str, str], None] | None = None):
        # Reject before opening any FD: construction starts the SQLite writer.
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            pass
        else:
            raise StorageUnavailable('Database initialization requires a pre-loop host')
        self._initialization = 'NOT_STARTED'
        self._writer = None
        self.path = Path(path).resolve()
        self.clock = clock or SystemClock()
        self.epoch = str(uuid4())
        self.fault_hook = fault_hook  # Trusted test hook; never loaded from task data.
        self._state_lock = Lock()
        self._command_leases = {}
        self._engine_generation = object()
        # Never hold _state_lock while stopping/joining the writer. It calls
        # back into Database health checks under that lock.
        self._close_lock = Lock()
        self._close_future = None
        self._close_state = 'OPEN'
        self._writer_close_state = 'NOT_STARTED'
        self._fd_close_state = 'OPEN'
        self._closing_fd = None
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
            self._writer = Writer(self._open_writer, self._execute, start=False)
            self._initialization = 'STARTING'
            self._writer.prepare()
            self._initialization = 'READY'
        except BaseException:
            if (self._writer is not None and self._writer.startup != 'NOT_STARTED' and
                    not (self._writer.stop_confirmed and self._writer.join_confirmed)):
                # Writer's startup registry retains its bound Database and FD.
                # Do not unlock an inode that a late writer may still use.
                self._initialization = 'UNKNOWN'
                raise
            os.close(self._fd)
            self._fd = None
            raise

    @property
    def prepared(self) -> bool:
        with self._state_lock:
            return (self._initialization == 'READY' and self._close_state == 'OPEN' and not self._closed and
                    self._writer.startup == 'READY')

    @property
    def healthy(self) -> bool:
        with self._state_lock:
            return self._healthy and not self._closed and self._close_state == 'OPEN'

    def _set_health(self, value: bool) -> None:
        with self._state_lock:
            self._healthy = value

    def bind_engine(self, engine):
        with self._state_lock:
            if getattr(self, '_runtime_engine', None) is not None:
                raise InvalidState('one Runtime Engine per Database')
            if (self._command_leases or
                    self._close_state != 'OPEN'):
                raise InvalidState('Database ownership or command activity unconfirmed')
            self._runtime_engine = engine
            self._engine_generation = object()
            self._engine_binding = object()
            return self._engine_binding

    def release_engine(self, engine, *, binding=None):
        with self._state_lock:
            if getattr(self, '_runtime_engine', None) is not engine:
                return
            if self._command_leases:
                raise InvalidState('Database commands still owned')
            if binding is None or binding is not self._engine_binding:
                raise InvalidState('Database release requires its Engine binding')
            self._runtime_engine = None
            self._engine_binding = None
            self._engine_generation = object()

    def local_effect(self, effect):
        """Permit mutation has the same owner boundary as writer commands."""
        admission = command_admission.get()
        lease = object()
        with self._state_lock:
            if self._close_state != 'OPEN':
                raise StorageUnavailable('Database stopping')
            manager = getattr(self, '_runtime_engine', None)
            self._command_leases[lease] = (manager, self._engine_generation)
        try:
            if manager is not None:
                from ..runtime.io import _CallAuthority, AdmissionStopped
                if (not isinstance(admission, _CallAuthority) or admission.io._manager is not manager or
                        getattr(getattr(admission.fn, '__self__', None), 'db', None) is not self):
                    raise AdmissionStopped('managed permit requires Engine authority')
            return effect() if admission is None else admission.commit_local(effect)
        finally:
            with self._state_lock:
                self._command_leases.pop(lease, None)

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
        if type(timeout) not in (int, float) or not math.isfinite(timeout) or timeout <= 0:
            raise StorageUnavailable('command deadline expired')  # No lease or work exists yet.
        fingerprint = content_hash({"kind": kind, "payload": payload})
        admission = command_admission.get()
        external = _external_command.get()
        origin = get_ident()
        lease = object()
        submission = self._writer.submission(command_id, lease)
        with self._state_lock:
            if self._close_state != 'OPEN':
                raise StorageUnavailable('Database stopping')
            manager = getattr(self, '_runtime_engine', None)
            generation = self._engine_generation
            self._command_leases[lease] = (manager, generation, submission)

        def transaction(conn: sqlite3.Connection, deadline: float):
            if not self.healthy:
                raise StorageUnavailable("storage requires reconciliation")
            commit_started = False
            committed = False
            try:
                self._fault("before_begin", command_id)
                with self._state_lock:
                    if (self._close_state != 'OPEN' or
                            getattr(self, '_runtime_engine', None) is not manager or
                            self._engine_generation is not generation):
                        raise InvalidState('Database command ownership changed')
                if manager is not None:
                    from .repositories import TaskRepository
                    names = {'register_project': 'register_project', 'submit_task': 'submit',
                             'claim_waiting': 'claim_waiting', 'request_cancel': 'request_cancel',
                             'expire_queued': 'expire_queued'}
                    trusted_source = (getattr(TaskRepository, names[kind]).__wrapped__
                                      if kind in names else None)
                    if (external is not None and external[0] is self and external[1] == kind and
                            external[2] is trusted_source):
                        manager._authorize_control(kind)
                    else:
                        from ..runtime.io import _CallAuthority, AdmissionStopped
                        if not isinstance(admission, _CallAuthority):
                            raise AdmissionStopped('managed Database requires Engine authority')
                        admission.database_command(manager, self, conn, kind, payload, origin)
                elif admission is not None:
                    admission()  # Linearize THIS transaction before BEGIN.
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

        def execute(conn, deadline):
            try:
                return transaction(conn, deadline)
            finally:
                with self._state_lock:
                    self._command_leases.pop(lease, None)
        # A partial submit exception cannot prove that the writer did not take
        # this responsibility. Keep the lease unless actual execute finishes.
        try:
            future = self._writer.submit(execute, control=control, timeout=timeout, submission=submission)
        except BaseException:
            phase, _ = submission.snapshot()
            if (phase == 'NOT_ACCEPTED' and submission.writer is self._writer and
                    submission.command_id == command_id and submission.lease is lease):
                with self._state_lock:
                    self._command_leases.pop(lease, None)
            raise
        def completed(done):
            # A returned Writer Future also proves termination when a queued
            # command expired/cancelled before execute was entered. No such
            # evidence exists when submit itself failed before handoff.
            with self._state_lock:
                self._command_leases.pop(lease, None)
        future.add_done_callback(completed)
        try:
            return future.result()
        finally:
            if future.done():
                completed(future)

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
        if self._closed or self._close_state != 'OPEN':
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
        owner, completion = False, None
        try:
            with self._close_lock:
                if self._close_future is None:
                    with self._state_lock:
                        if self._command_leases:
                            raise StorageUnavailable('Database commands still owned')
                        self._close_state = 'STOPPING'
                    completion = Future()
                    with self._close_owners_lock:
                        self._close_receipts[self] = completion
                    owner = True
                    self._close_future = completion
                    self._close_state = 'STOPPING'
                else:
                    completion = self._close_future
            if not owner:
                return completion.result()  # No lock across writer/waiter join.
            with self._close_owners_lock:
                self._close_owners.add(self)
            with self._close_lock:
                self._writer_close_state = 'STOPPING'
            self._writer.close()
            with self._close_lock:
                self._writer_close_state = 'STOPPED'
                self._closing_fd, self._fd = self._fd, None
                self._fd_close_state = 'CLOSING'
                fd = self._closing_fd
            try:
                if fd is not None:
                    os.close(fd)  # This numeric FD is claimed exactly once.
            except BaseException:
                with self._close_lock:
                    self._fd_close_state = 'UNKNOWN'
                raise
            with self._close_lock:
                self._fd_close_state = 'CLOSED'
                self._closing_fd = None
            with self._state_lock:
                self._closed = True
            with self._close_lock:
                self._close_state = 'CLOSED'
        except BaseException as error:
            if not owner:
                raise
            with self._close_lock:
                self._close_state = 'UNKNOWN'
                if self._writer_close_state != 'STOPPED':
                    self._writer_close_state = 'UNKNOWN'
            completion.set_exception(error)
            raise
        completion.set_result(None)
        with self._close_owners_lock:
            self._close_owners.discard(self)
            self._close_receipts.pop(self, None)

    @property
    def close_status(self):
        with self._close_lock:
            return dict(state=self._close_state, writer=self._writer_close_state,
                        writer_stopped=self._writer.stop_confirmed,
                        writer_joined=self._writer.join_confirmed,
                        fd=self._fd_close_state)

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()
