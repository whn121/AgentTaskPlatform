"""Explicitly driven, recoverable, single-Agent control Runtime (offline only).

No task scanner, tool executor or API. run() owns only the named task. Duplicate
wakes share one shielded operation. The Database object admits only one Engine.
"""
import asyncio
import inspect
import json
import threading
from enum import StrEnum

from ..domain.errors import BudgetExceeded, Conflict, InvalidInput, InvalidState, StorageUnavailable
from ..domain.types import CleanupProof, ExecutionStatus, content_hash
from ..models.contracts import CallResult, ErrorCode, ResultState
from ..isolation.session import IsolationSession, SessionModelAdapter
from ..isolation.protocol import IsolationError
from .checkpoints import CheckpointError
from .context import build_input
from .decisions import DecisionError
from .io import RepositoryIO, AdmissionStopped


class Lifecycle(StrEnum):
    NEW = 'new'
    READY = 'ready'
    STOPPING = 'stopping'
    CLOSED = 'closed'
    UNHEALTHY = 'unhealthy'


class RuntimeEngine:
    @property
    def state(self):
        return self._state

    @state.setter
    def state(self, value):
        if value in (Lifecycle.STOPPING, Lifecycle.UNHEALTHY, Lifecycle.CLOSED):
            io = getattr(self, 'io', None)
            if io is not None:
                io.stop_accepting()
        self._state = value

    def __init__(self, repository, gateway, *, session=None, boundary_hook=None, diagnostic=False, structured_diagnostic=False):
        if type(diagnostic) is not bool:
            raise InvalidInput('diagnostic opt-in must be boolean')
        self._diagnostic = diagnostic
        self._structured_diagnostic = structured_diagnostic
        if repository.db is not gateway.db or repository.budget is not gateway.budget:
            raise InvalidInput('Engine requires one shared persistence and budget authority')
        # Legacy IsolatedFakeModel assembly already carries its real session.
        # A nominal IPC adapter is required; arbitrary .session attributes are
        # not an isolation capability or a substitute for deployment checks.
        if session is None and isinstance(gateway.adapter, SessionModelAdapter):
            session = gateway.adapter.session
        if session is not None and (not isinstance(session, IsolationSession) or
            not isinstance(gateway.adapter, SessionModelAdapter) or gateway.adapter.session is not session):
            raise InvalidInput('adapter and IsolationSession must be explicitly bound')
        # Database already uses this shared lock for thread-safe state. Reserve
        # atomically before initializing; never hold it across IO/callbacks.
        db = repository.db
        self._db_binding = db.bind_engine(self)
        self.io = None
        try:
            self._initialize(repository, gateway, session, boundary_hook)
        except BaseException:
            # No asynchronous work has been admitted during construction.
            if self.io is not None:
                self.io.close_unstarted()
            db.release_engine(self, binding=self._db_binding)
            raise

    def _initialize(self, repository, gateway, session, boundary_hook):
        self.repo, self.gateway = repository, gateway
        self.session = session
        self.clock = repository.db.clock
        self.io = RepositoryIO()
        self.state = Lifecycle.NEW
        self._runs = {}
        self._admissions = set()
        self._evaluations = {}
        self._evaluation_observations = {}
        self._pending_report_controls = {}
        self._stop = asyncio.Event()
        self._shutdown_task = None
        self._shutdown_waiters = 0
        self._adapter_closed = False
        self._session_closed = False
        self._io_closed = False
        self._preparation_lock = threading.Lock()
        self._preparation = 'NOT_STARTED'
        self._loop = None
        self._boundary_hook = boundary_hook
        from ..tools.service import ToolService
        self.tools = ToolService(repository.db)
        self._configure_settlement()
        if session is not None:
            self.bind_session(session)

    def bind_session(self, session):
        if (self.state != Lifecycle.NEW or self._admissions or
                not isinstance(self.gateway.adapter, SessionModelAdapter) or
                self.gateway.adapter.session is not session):
            raise InvalidState('Session binding requires unused Engine and its adapter')
        session.bind_engine(self)
        self.session = session

    def _authorize_control(self, kind):
        # Source is a fixed TaskRepository wrapper verified by Database.
        # Cancellation records existing intent and remains available on faults.
        if kind in ('request_cancel', 'expire_queued'):
            return
        with self.io._gate:
            if (self.state not in (Lifecycle.NEW, Lifecycle.READY) or
                    not self.io._accepting or self.io._submission_unknown):
                raise AdmissionStopped('external task admission stopped')

    def _configure_settlement(self):
        """Closed list: persistence/cleanup of THIS run, never new execution.

        This policy is pure, runs under IO's admission lock, and cannot issue IO.
        Attempt identities come only from this run's trusted repository results.
        """
        import inspect
        from ..tools.service import verify_result
        from ..investigation.report_repository import FinalReportRepository
        self._report_gate = FinalReportRepository(self.repo.db)
        settlement = (self.repo.snapshot, self.repo.isolation_policy, self.repo.tasks.get,
                   self.repo.stop, self.repo.fail_unknown, self._cleanup,
                   self.repo.invocation, self.repo.store_result,
                   self.tools.tasks.get, self.tools.repo.current, self.tools.repo.processes,
                   self.tools.repo.mark_recovered, self.tools.repo.commit, verify_result)
        business = (self.repo.attach, self.repo.verify_investigation_execution,
                    self.repo.recover_owner, self.repo.recovery_view,
                    self.repo.prepare, self.repo.prepare_continuation,
                    self.repo.investigation_input, self.repo.accept, self.repo.continue_result,
                    self.gateway.budget.authorize_dispatch, self.gateway.budget.consume_dispatch_permit,
                    self.tools.repo.prepare, self.tools.repo.dispatch, self.tools.repo.consume,
                    self.tools.repo_task_version, self._report_gate.generate, self._report_gate.submit)
        methods = settlement + business + (self._evaluation_report,)
        signatures = {fn: inspect.signature(fn) for fn in methods}
        learners = {self.repo.snapshot, self.repo.recovery_view, self.repo.prepare,
                    self.repo.prepare_continuation, self.repo.invocation,
                    self.tools.repo.current, self.tools.repo.prepare, self.tools.repo.processes}
        def bound(owner, fn, args, kwargs):
            signature = signatures.get(fn)
            if signature is None:
                return None
            try:
                values = signature.bind(*args, **kwargs).arguments
            except TypeError:
                return None
            task, project = owner.identity
            if fn is verify_result:
                return values if (values['project'] == project and
                        values['action'].get('task_id') == task) else None
            if fn != self.tools.repo.consume and values.get('project_id', values.get('project')) != project:
                return None
            target = values.get('task_id', values.get('task'))
            if target is not None and target != task:
                return None
            attempt = values.get('attempt_id')
            return values if (target == task or attempt in owner.attempts) and (
                attempt is None or attempt in owner.attempts) else None
        def policy(owner, fn, args, kwargs):
            return fn in settlement and bound(owner, fn, args, kwargs) is not None
        def ready(owner, fn, args, kwargs):
            if bound(owner, fn, args, kwargs) is None:
                return False
            if fn in settlement:
                return True
            if owner.role == 'business':
                return fn in business
            if owner.role == 'tool':
                return fn in (self.tools.repo.dispatch, self.tools.repo.consume)
            return owner.role == 'evaluation' and fn == self._evaluation_report
        def verify_attempt(conn, owner, attempt):
            task, project = owner.identity
            row = conn.execute('SELECT a.task_id,t.project_id FROM attempts a JOIN tasks t USING(task_id) '
                'WHERE a.attempt_id=? UNION ALL SELECT a.task_id,t.project_id FROM tool_attempts a '
                'JOIN tasks t USING(task_id) WHERE a.attempt_id=?', (attempt, attempt)).fetchall()
            if len(row) != 1 or tuple(row[0]) != (task, project):
                raise AdmissionStopped('attempt persistence ownership mismatch')
        def validate(owner, fn, args, kwargs):
            with self.repo.db._state_lock:
                if self.repo.db._runtime_engine is not self:
                    raise AdmissionStopped('Engine database ownership mismatch')
            values = bound(owner, fn, args, kwargs)
            if values is None:
                raise AdmissionStopped('repository method ownership mismatch')
            task, project = owner.identity
            with self.repo.db.read() as conn:
                if not conn.execute('SELECT 1 FROM tasks WHERE task_id=? AND project_id=?',
                                    (task, project)).fetchone():
                    raise AdmissionStopped('task persistence ownership mismatch')
                if values.get('attempt_id') is not None:
                    verify_attempt(conn, owner, values['attempt_id'])
                action = values.get('action_id')
                if fn is verify_result:
                    action = values['action']['action_id']
                if action is not None and not conn.execute(
                        'SELECT 1 FROM tool_actions WHERE action_id=? AND task_id=?', (action, task)).fetchone():
                    raise AdmissionStopped('action persistence ownership mismatch')
        def learn(owner, fn, args, kwargs, result):
            if fn not in learners:
                return set()
            validate(owner, fn, args, kwargs)
            task, _ = owner.identity
            attempts = set()
            if hasattr(result, 'result'):
                if result.command_id != signatures[fn].bind(*args, **kwargs).arguments.get('command_id'):
                    raise AdmissionStopped('receipt command mismatch')
                attempt = result.result.get('attempt_id')
                if attempt:
                    attempts.add(attempt)
            elif isinstance(result, list):
                for row in result:
                    if row.get('task_id') == task:
                        attempts.add(row['attempt_id'])
            elif isinstance(result, dict):
                att = result.get('attempt')
                if att and att.get('task_id') == task:
                    attempts.add(att['attempt_id'])
                cp = result.get('checkpoint')
                if cp and result.get('task', {}).get('task_id', task) == task:
                    for key in ('call', 'result'):
                        attempt = cp.get(key, {}).get('attempt_id')
                        if attempt:
                            attempts.add(attempt)
            with self.repo.db.read() as conn:
                if hasattr(result, 'result'):
                    receipt = conn.execute('SELECT result_json FROM command_results WHERE command_id=?',
                                           (result.command_id,)).fetchone()
                    if receipt is None or json.loads(receipt[0]) != result.result:
                        raise AdmissionStopped('receipt persistence mismatch')
                for attempt in attempts:
                    verify_attempt(conn, owner, attempt)
            return attempts
        command_kinds = {
            self.repo.attach: {'attach_runtime'}, self.repo.prepare: {'reserve_budget'},
            self.repo.prepare_continuation: {'reserve_budget'}, self.repo.stop: {'stop_runtime'},
            self.gateway.budget.authorize_dispatch: {'authorize_dispatch'},
            self.repo.fail_unknown: {'fail_unknown_runtime'}, self.repo.recover_owner: {'recover_runtime_owner'},
            self.repo.store_result: {'commit_model_result'}, self.repo.accept: {'accept_runtime_decision', 'accept_investigation_decision'},
            self.repo.continue_result: {'continue_runtime_result'}, self._cleanup: {'confirm_cleanup'},
            self.tools.repo.prepare: {'prepare_tool'}, self.tools.repo.dispatch: {'dispatch_tool'},
            self.tools.repo.commit: {'commit_tool_observation'}, self.tools.repo.mark_recovered: {'recover_tool_attempt'},
            self.repo.investigation_input: {'query_task_evidence', 'page_task_evidence', 'create_evidence_context', 'refetch_task_evidence'},
            self._report_gate.generate: {'stage_final_report'}, self._report_gate.submit: {'submit_final_report'},
        }
        def command_validate(owner, fn, args, kwargs, conn, kind, payload):
            if self.state not in (Lifecycle.READY, Lifecycle.STOPPING, Lifecycle.UNHEALTHY):
                raise AdmissionStopped('Engine lifecycle cannot authorize a command')
            values = bound(owner, fn, args, kwargs)
            if values is None or kind not in command_kinds.get(fn, ()):
                raise AdmissionStopped('command category has no Engine authority')
            task, project = owner.identity
            if not conn.execute('SELECT 1 FROM tasks WHERE task_id=? AND project_id=?', (task, project)).fetchone():
                raise AdmissionStopped('command task ownership mismatch')
            if values.get('attempt_id'):
                verify_attempt(conn, owner, values['attempt_id'])
            if payload.get('task', task) != task or payload.get('project', project) != project:
                raise AdmissionStopped('command payload ownership mismatch')
            if payload.get('attempt') is not None:
                if payload['attempt'] != values.get('attempt_id'):
                    raise AdmissionStopped('command attempt authority mismatch')
                verify_attempt(conn, owner, payload['attempt'])
            if kind == 'confirm_cleanup' and payload['proof']['task_id'] != task:
                raise AdmissionStopped('cleanup proof ownership mismatch')
        self._io_issuer = self.io.configure_settlement(policy, learn, ready=ready, validate=validate,
            manager=self, command_validator=command_validate)

    def prepare(self):
        """Host bootstrap BEFORE asyncio.run/serving; may block in Thread.start.

        No timeout here can interrupt Python's native startup handshake. A host
        process watchdog supervises initialization, not the blocked Python call.
        """
        from .io import _outside_loop
        _outside_loop()
        with self._preparation_lock:
            if self._preparation == 'READY' and self.state == Lifecycle.NEW:
                return
            if self._preparation != 'NOT_STARTED' or self.state != Lifecycle.NEW:
                raise InvalidState('Runtime initialization unconfirmed')
            self._preparation = 'STARTING'
        try:
            if not self.repo.db.prepared:
                raise InvalidState('Database initialization unconfirmed')
            self.io.prepare()
            self.tools.runner.prepare_creator()
            if self.session is not None:
                self.session.prepare()
            with self._preparation_lock:
                if self.state != Lifecycle.NEW:
                    raise InvalidState('Runtime stopped during initialization')
                self._preparation = 'READY'
        except BaseException:
            with self._preparation_lock:
                self._preparation = 'UNKNOWN'
            raise

    def _bind_loop(self):
        loop = asyncio.get_running_loop()
        lock = getattr(self, '_preparation_lock', None)
        if lock is not None:
            with lock:
                self._check_loop(loop)
        else:
            self._check_loop(loop)  # Focused lifecycle fixtures without __init__.

    def _check_loop(self, loop):
        if getattr(self, '_loop', None) is None:
            self._loop = loop
            self._loop_thread = threading.get_ident()
        elif self._loop is not loop or self._loop_thread != threading.get_ident():
            raise InvalidState('Runtime belongs to one event loop thread')

    def _require_prepared(self):
        with self._preparation_lock:
            if (self._preparation != 'READY' or not self.repo.db.prepared or
                    not self.io.prepared or not self.tools.runner.prepared or
                    (self.session is not None and not self.session.prepared)):
                raise InvalidState('Runtime initialization unconfirmed')

    async def start(self):
        self._bind_loop()
        if self.state != Lifecycle.NEW:
            raise InvalidState('Runtime lifecycle cannot restart')
        if not self.repo.db.healthy:
            raise StorageUnavailable('storage is not healthy')
        self._require_prepared()
        self.state = Lifecycle.READY

    async def boundary(self, name, task_id):
        # Trusted test harness barriers only, outside SQLite transactions.
        if self._boundary_hook:
            result = self._boundary_hook(name, task_id)
            if inspect.isawaitable(result):
                await result

    @staticmethod
    def command(task, phase, identity):
        return 'runtime:' + content_hash({'task': task, 'phase': phase, 'identity': identity})

    async def run(self, task_id, project_id):
        self._bind_loop()
        if self.state != Lifecycle.READY:
            raise InvalidState('Runtime is not ready')
        self._require_prepared()
        # Own the initial snapshot and all subsequent work before first await.
        operation = asyncio.create_task(self._run_admitted(task_id, project_id))
        admissions = getattr(self, '_admissions', None)
        if admissions is None:
            admissions = self._admissions = set()
        admissions.add(operation)
        def admitted_done(done):
            if not done.cancelled():
                done.exception()
            admissions.discard(done)
        operation.add_done_callback(admitted_done)
        return await asyncio.shield(operation)

    async def _run_admitted(self, task_id, project_id):
        if self.state != Lifecycle.READY:
            raise InvalidState('Runtime is not ready')
        async with self.io.scope(task_id, project_id, issuer=self._io_issuer):
            return await self._run_owned(task_id, project_id)

    async def _run_owned(self, task_id, project_id):
        if self.state != Lifecycle.READY:
            raise InvalidState('Runtime is not ready')
        try:
            snapshot = await self._snapshot(task_id, project_id)
        except CheckpointError:
            self.state = Lifecycle.UNHEALTHY
            raise
        # shutdown may have started while the snapshot awaited repository IO.
        if self.state != Lifecycle.READY:
            raise InvalidState('Runtime is not ready')
        if snapshot['checkpoint'] and snapshot['checkpoint']['schema_version'] == 3 and 'execution' not in snapshot['checkpoint']:
            raise InvalidState('INVESTIGATION_EXECUTION_NOT_ENABLED')
        key = (project_id, task_id)
        operation = self._runs.get(key)
        if operation is None:
            if self.session is not None and (any(not op.done() for op in self._runs.values()) or
                any(other != key and not op.done() for other, op in self._pending_report_controls.items())):
                raise InvalidState('one isolated Agent run at a time')
            # The durable slot limit is two; do not build an unbounded local queue.
            if sum(not op.done() for op in self._runs.values()) >= 2:
                raise InvalidState('Runtime local capacity full')
            operation = self.io.owned_task(self._execute(task_id, project_id),
                                           role='business', issuer=self._io_issuer)
            self._runs[key] = operation
            def completed(done):
                if not done.cancelled():
                    done.exception()
                if self._runs.get(key) is done:
                    self._runs.pop(key)
            operation.add_done_callback(completed)
        return await asyncio.shield(operation)

    async def shutdown(self):
        self._bind_loop()
        if self.state == Lifecycle.CLOSED:
            return
        operation = getattr(self, '_shutdown_task', None)
        waiters = getattr(self, '_shutdown_waiters', 0)
        if operation is None or (operation.done() and not waiters):
            # Stop admission now, before scheduling the shared task: already
            # queued run() calls cannot admit fresh snapshots in that gap.
            self.state = Lifecycle.STOPPING
            self._stop.set()
            self.io.stop_accepting()
            # Failed attempts retain the Engine's DB ownership. A later call
            # retries only unfinished steps; concurrent callers capture this
            # same task and cannot write lifecycle state independently.
            operation = asyncio.create_task(self._shutdown())
            self._shutdown_task = operation
            operation.add_done_callback(lambda done: None if done.cancelled() else done.exception())
        # A failed task can finish before its waiters resume. Until all those
        # callers have observed that result, new concurrent callers join it
        # rather than silently starting a retry with a different result.
        self._shutdown_waiters = waiters + 1
        try:
            # Cancelling a waiter does not cancel cleanup or change state.
            return await asyncio.shield(operation)
        finally:
            self._shutdown_waiters -= 1

    async def _shutdown(self):
        self.state = Lifecycle.STOPPING
        self._stop.set()
        try:
            preparation_lock = getattr(self, '_preparation_lock', None)
            if preparation_lock is not None:
                with preparation_lock:
                    if self._preparation == 'STARTING':
                        raise InvalidState('Runtime initialization unconfirmed')
            self.io.stop_accepting()
            self.tools.runner.stop_accepting()
            # A stuck creator must not make Engine shutdown wait forever, nor
            # may expiry cancel/drop the underlying owned Runtime operations.
            drain = getattr(self, '_shutdown_drain', None)
            if drain is None or drain.done():
                drain = asyncio.gather(*getattr(self, '_admissions', ()),
                                       *self._runs.values(), *self._pending_report_controls.values(),
                                       return_exceptions=True)
                self._shutdown_drain = drain
            try:
                await asyncio.wait_for(asyncio.shield(drain), 10)
            except asyncio.TimeoutError:
                from ..tools.contracts import ToolCode, ToolError
                raise ToolError(ToolCode.CLEANUP_UNCONFIRMED) from None
            await self.tools.runner.aclose()
            try:
                # Other resources close only after the creator actually exits.
                close_adapter = getattr(self.gateway.adapter, 'aclose', None)
                if not getattr(self, '_adapter_closed', False):
                    if close_adapter is not None:
                        await close_adapter()
                    self._adapter_closed = True
            finally:
                if not getattr(self, '_session_closed', False):
                    if self.session is not None:
                        await self.session.aclose()
                    self._session_closed = True
            self.tools.runner.assert_clean(tuple(self.tools.runner.active))
            if not getattr(self, '_io_closed', False):
                await self.io.aclose()
                self._io_closed = True
        except BaseException:
            self.state = Lifecycle.UNHEALTHY
            raise
        try:
            self.repo.db.release_engine(self, binding=self._db_binding)
        except BaseException:
            self.state = Lifecycle.UNHEALTHY
            raise
        self.state = Lifecycle.CLOSED

    async def _snapshot(self, task, project, *, control=False):
        return await self.io.call(self.repo.snapshot, task, project, control=control)

    async def _stop_task(self, task, project, error):
        return await self.io.call(self.repo.stop, self.command(task, 'stop', error), task, project,
                                  error_code=error, control=True)

    def _expired(self, row, cp):
        now = self.clock.now()
        return now.utc_us >= row['deadline_at'] or bool(cp and
            cp['time']['anchor_epoch'] == self.repo.db.epoch and
            now.monotonic_us >= cp['time']['task_end_monotonic_us'])

    async def _supervise(self, task, project, cancel, done):
        while not done.is_set():
            # A control change/clock tick may occur while the snapshot is in
            # flight. Do not start a fresh polling interval from a stale read.
            next_poll = self.clock.now().monotonic_us + 250_000
            snapshot = await self._snapshot(task, project, control=True)
            row, cp = snapshot['task'], snapshot['checkpoint']
            if row['execution_status'] not in ('queued', 'running'):
                cancel.set()
                return
            if row['cancel_requested_at'] is not None or self._expired(row, cp):
                cancel.set()
                await self._stop_task(task, project, 'DEADLINE_EXCEEDED')
                return
            if cp and cp['time']['anchor_epoch'] == self.repo.db.epoch:
                anchor = cp['time']
                now = self.clock.now()
                elapsed = now.monotonic_us - anchor['anchor_monotonic_us']
                if (elapsed < 0 or abs(now.utc_us - anchor['anchor_utc_us'] - elapsed) > 2_000_000):
                    cancel.set()
                    await self._stop_task(task, project, 'CLOCK_UNTRUSTED')
                    return
            if self._stop.is_set():
                cancel.set()  # Local shutdown is NOT a user cancellation intent.
                return
            await self._wait_until(next_poll, done)

    async def _wait_until(self, deadline, interrupt):
        waits = [asyncio.create_task(self.clock.sleep_until(deadline)),
                 asyncio.create_task(interrupt.wait()), asyncio.create_task(self._stop.wait())]
        try:
            await asyncio.wait(waits, return_when=asyncio.FIRST_COMPLETED)
        finally:
            for wait in waits:
                wait.cancel()
            await asyncio.gather(*waits, return_exceptions=True)

    async def _watch_pending_report(self,task,project):
        async with self.io.scope(task, project, issuer=self._io_issuer, role='control'):
            return await self._watch_owned_report(task, project)

    async def _watch_owned_report(self,task,project):
        """Keep the existing control supervision alive after a snapshot handoff.

        No planning, dispatch or report finalization. Cancellation/deadline still
        terminalize on the original clock while the service is alive.
        """
        cancel,done=asyncio.Event(),asyncio.Event()
        try:
            await self._supervise(task,project,cancel,done)
            snapshot=await self._snapshot(task,project,control=True)
            if ExecutionStatus(snapshot['task']['execution_status']).terminal:
                await self.tools.cleanup_task(task,project,io=self.io)
                await self.io.call(self._cleanup,task,project,control=True)
        except BaseException:
            self.state=Lifecycle.UNHEALTHY
            raise

    async def _execute(self, task, project):
        cancel, done = asyncio.Event(), asyncio.Event()
        supervisor = None
        isolated = None
        try:
            snapshot = await self._snapshot(task, project)
            row = snapshot['task']
            if row['execution_status'] == 'queued':
                raise InvalidState('explicit run requires a claimed task')
            policy = await self.io.call(self.repo.isolation_policy, task, project)
            adapter = self.gateway.adapter
            if policy is not None:
                if (self.session is None or not isinstance(adapter, SessionModelAdapter) or
                    adapter.session is not self.session):
                    raise IsolationError('ISOLATED_ADAPTER_REQUIRED')
                # Validate before taking cleanup ownership: a mismatched live
                # session must never drain another task as a side effect.
                self.session.validate_begin(task, project, row['deadline_at'], policy)
                isolated = self.session
                await isolated.begin(task, project, row['deadline_at'], policy,
                    initialize=adapter.initialize,
                    admission=self.io.business_guard(resource=isolated, purpose='begin'))
            elif self.session is not None or isinstance(adapter, SessionModelAdapter):
                raise IsolationError('EXPLICIT_ISOLATION_POLICY_REQUIRED')
            if not snapshot['checkpoint'] and ExecutionStatus(row['execution_status']).terminal:
                await self.io.call(self._cleanup, task, project, control=True)
                return await self.io.call(self.repo.tasks.get, task, project)
            if not snapshot['checkpoint'] and (row['cancel_requested_at'] is not None or self._expired(row, None)):
                await self._stop_task(task, project, 'DEADLINE_EXCEEDED')
                await self.io.call(self._cleanup, task, project, control=True)
                return await self.io.call(self.repo.tasks.get, task, project)
            if not snapshot['checkpoint']:
                try:
                    await self.io.call(self.repo.attach, self.command(task, 'attach', 'v1'), task, project,
                        expected_version=row['task_version'], profile=self.gateway.profile, counter=self.gateway.counter,
                        diagnostic=self._diagnostic)
                except (Conflict, InvalidState):
                    fresh = await self._snapshot(task, project)
                    if fresh['task']['cancel_requested_at'] is None and not self._expired(fresh['task'], fresh['checkpoint']):
                        raise
                    await self._stop_task(task, project, 'DEADLINE_EXCEEDED')
                    await self.io.call(self._cleanup, task, project, control=True)
                    return await self.io.call(self.repo.tasks.get, task, project)
            else:
                # Verify frozen config even when recovering a persisted result.
                if 'execution' in snapshot['checkpoint']:
                    await self.io.call(self.repo.verify_investigation_execution,task,project,profile=self.gateway.profile,counter=self.gateway.counter)
                else:
                    await self.io.call(self.repo.attach, self.command(task, 'verify', (self.repo.db.epoch, row['task_version'])), task, project,
                        expected_version=row['task_version'], profile=self.gateway.profile, counter=self.gateway.counter,
                        diagnostic=self._diagnostic)
            supervisor = self.io.owned_task(self._supervise(task, project, cancel, done))
            supervisor.add_done_callback(lambda op: cancel.set() if not op.cancelled() and op.exception() else None)
            while True:
                if supervisor.done():
                    supervisor.result()  # Storage failure must stop further model dispatch.
                snapshot = await self._snapshot(task, project)
                row, cp = snapshot['task'], snapshot['checkpoint']
                if ExecutionStatus(row['execution_status']).terminal:
                    break
                if row['cancel_requested_at'] is not None or self._expired(row, cp):
                    cancel.set()
                    await self._stop_task(task, project, 'DEADLINE_EXCEEDED')
                    continue
                if self.clock.now().utc_us < row['last_seen_utc'] - 2_000_000:
                    cancel.set()
                    await self._stop_task(task, project, 'CLOCK_UNTRUSTED')
                    continue
                if self._stop.is_set():
                    # Reserved/returned/accepted states remain safely recoverable.
                    if cp['result']['state'] == 'unknown' or (
                        cp['runtime_phase'] == 'await_model' and cp['call']['dispatch_state'] in ('intent', 'unknown')):
                        await self.io.call(self.repo.fail_unknown, self.command(task, 'unknown', cp['call']['attempt_id']),
                            task, project, expected_version=row['task_version'], control=True)
                        continue
                    break
                if cp['owner']['epoch'] != self.repo.db.epoch:
                    try:
                        await self.io.call(self.repo.recover_owner, self.command(task, 'recover', self.repo.db.epoch),
                            task, project, expected_version=row['task_version'], control=True)
                    except (Conflict, InvalidState):
                        fresh = await self._snapshot(task, project)
                        if fresh['task']['cancel_requested_at'] is None and not self._expired(fresh['task'], fresh['checkpoint']):
                            raise
                    continue
                try:
                    view = await self.io.call(self.repo.recovery_view, task, project)
                    action, cp = view['action'], view['checkpoint']
                    if cp['runtime_phase']=='awaiting_report':
                        if isolated:
                            await isolated.drain()
                        await self.boundary('investigation_awaiting_report',task)
                        if self._stop.is_set():break
                        if 'report_gate' in cp and cp['report_gate']['state']!='rejected':
                            from ..investigation.report_repository import FinalReportRepository
                            gate=self._report_gate
                            revision=cp['investigation']['revision']
                            candidate=cp['report_gate']['candidate_id']
                            if candidate is None:
                                await self.boundary('before_report_generation',task)
                                saved=await self.io.call(gate.generate,self.command(task,'report-generate',revision),task,project,
                                    expected_revision=revision)
                                candidate=saved.result['candidate_id']
                                await self.boundary('after_report_candidate',task)
                            await self.boundary('before_report_submit',task)
                            submitted=await self.io.call(gate.submit,self.command(task,'report-submit',candidate),task,project,candidate,
                                expected_revision=revision,control=True)
                            await self.boundary('after_report_submit',task)
                            if submitted.result['status']=='accepted':continue
                        break
                    if action == 'execute_actions':
                        delay = await self.tools.advance(task, project, io=self.io, cancel=cancel, boundary=self.boundary)
                        if delay:
                            await self._wait_until(self.clock.now().monotonic_us + delay, cancel)
                    elif action == 'fail_unknown':
                        await self.io.call(self.repo.fail_unknown, self.command(task, 'unknown', cp['call']['attempt_id']),
                            task, project, expected_version=row['task_version'], control=True)
                    elif action in ('fail_unsent', 'fail_unsent_deadline'):
                        await self._stop_task(task, project, 'MODEL_ATTEMPT_DEADLINE_EXCEEDED')
                    elif action in ('prepare_attempt', 'consume_decision', 'prepare_correction', 'wait_retry'):
                        if action == 'wait_retry' and self.clock.now().utc_us < cp['retry']['next_eligible_at_us']:
                            await self._wait_until(self.clock.now().monotonic_us +
                                cp['retry']['next_eligible_at_us'] - self.clock.now().utc_us, cancel)
                            continue
                        invocation = self.command(task, 'invocation', cp['revision'])
                        await self.boundary('before_prepare', task)
                        if action in ('prepare_correction', 'wait_retry'):
                            await self.io.call(self.repo.prepare_continuation, self.command(task, 'prepare', invocation),
                                task, project, expected_version=row['task_version'], invocation_id=invocation,
                                profile=self.gateway.profile, counter=self.gateway.counter)
                        else:
                            if 'execution' in cp:
                                model_input=await self.io.call(self.repo.investigation_input,task,project,
                                    checkpoint_revision=cp['revision'],profile=self.gateway.profile,counter=self.gateway.counter)
                                await self.boundary('investigation_context_saved',task)
                            else:model_input=self._model_input(snapshot)
                            await self.io.call(self.repo.prepare, self.command(task, 'prepare', invocation), task, project,
                                expected_version=row['task_version'], invocation_id=invocation,
                                model_input=model_input,
                                profile=self.gateway.profile, counter=self.gateway.counter)
                        await self.boundary('after_prepare', task)
                    elif action == 'resume_reserved':
                        await self.gateway.dispatch_reserved(self.repo, cp['call']['attempt_id'], project,
                            io=self.io, cancel=cancel, boundary=self.boundary)
                    elif action == 'validate_result':
                        attempt = cp['result']['attempt_id']
                        saved = await self.io.call(self.repo.invocation, attempt, project)
                        result = CallResult.from_payload(json.loads(saved['attempt']['result_json']))
                        known = result.failure and result.failure.result_state == ResultState.RETURNED and (
                            result.failure.code in (ErrorCode.RATE_LIMITED, ErrorCode.UNAVAILABLE)) and result.failure.retryable
                        if known:
                            await self.io.call(self.repo.continue_result, self.command(task, 'continuation', attempt),
                                attempt, project, expected_version=row['task_version'], control=True)
                            await self.boundary('after_continuation', task)
                        else:
                            try:
                                await self.io.call(self.repo.accept, self.command(task, 'accept', attempt), attempt,
                                    project, expected_version=row['task_version'],
                                    reject_syntax=cp['round']['format_correction_used'] == 1, control=True)
                            except DecisionError as exc:
                                if not exc.syntax:
                                    raise
                                await self.io.call(self.repo.continue_result, self.command(task, 'continuation', attempt),
                                    attempt, project, expected_version=row['task_version'], control=True)
                                await self.boundary('after_continuation', task)
                            else:
                                await self.boundary('after_decision', task)
                    else:
                        raise CheckpointError('unsupported recovery operation')
                except Conflict:
                    # The durable CAS loser rereads; no model invocation is repeated.
                    fresh = await self._snapshot(task, project)
                    if fresh['task']['task_version'] == row['task_version']:
                        raise
                except BudgetExceeded:
                    await self._stop_task(task, project, 'BUDGET_EXCEEDED')
                except InvalidInput as exc:
                    if isinstance(exc, CheckpointError):
                        raise
                    from ..tools.contracts import ToolError, ToolCode
                    if isinstance(exc, ToolError) and exc.code == ToolCode.CLEANUP_UNCONFIRMED:
                        raise
                    error = exc.code if isinstance(exc, (ToolError,DecisionError)) else (str(exc) if str(exc) in ('CONTEXT_BUDGET_EXCEEDED', 'INCIDENT_SCOPE_TOO_LARGE') else 'MODEL_PROFILE_UNAVAILABLE')
                    await self._stop_task(task, project, error)
                except InvalidState as exc:
                    if str(exc) == 'CLOCK_UNTRUSTED':
                        await self._stop_task(task, project, 'CLOCK_UNTRUSTED')
                    elif str(exc) == 'MODEL_ATTEMPT_DEADLINE_EXCEEDED':
                        await self._stop_task(task, project, 'MODEL_ATTEMPT_DEADLINE_EXCEEDED')
                    else:
                        fresh = await self._snapshot(task, project)
                        if (fresh['task']['execution_status'] == 'running' and
                                fresh['task']['cancel_requested_at'] is None and
                                not self._expired(fresh['task'], fresh['checkpoint'])):
                            raise
            await self.boundary('before_reply', task)
        except AdmissionStopped:
            # The denied operation has not begun. Existing intent/results and
            # Runner ownership remain durable/recoverable, never replayed here.
            cancel.set()
            if self.io._submission_unknown:
                self.state = Lifecycle.UNHEALTHY
                raise
        except BaseException:
            cancel.set()
            self.state = Lifecycle.UNHEALTHY
            raise
        finally:
            done.set()
            if supervisor:
                await asyncio.gather(supervisor, return_exceptions=True)
            if isolated is not None:
                try:
                    await isolated.drain()
                except BaseException:
                    self.state = Lifecycle.UNHEALTHY
                    # Terminalize into draining; never release a slot on an
                    # absent/unconfirmed cgroup proof.
                    await self._stop_task(task, project, 'ISOLATION_CLEANUP_UNCONFIRMED')
                    raise
        # All local adapter tasks, timers, supervisors and SQL futures have joined.
        snapshot = await self._snapshot(task, project)
        if ExecutionStatus(snapshot['task']['execution_status']).terminal:
            await self.boundary('before_cleanup', task)
            try:
                await self.tools.cleanup_task(task, project, io=self.io)
                await self.io.call(self._cleanup, task, project, control=True)
            except BaseException:
                self.state = Lifecycle.UNHEALTHY
                raise
        elif snapshot['checkpoint'].get('execution',{}).get('status')=='awaiting_report' and not self._stop.is_set():
            key=(project,task)
            old=self._pending_report_controls.get(key)
            if old is None or old.done():
                monitor=asyncio.create_task(self._watch_pending_report(task,project))
                self._pending_report_controls[key]=monitor
                def monitored(op):
                    if not op.cancelled():op.exception()
                    if self._pending_report_controls.get(key) is op:self._pending_report_controls.pop(key,None)
                monitor.add_done_callback(monitored)
        return await self.io.call(self.repo.tasks.get, task, project)

    def _model_input(self, snapshot):
        if not snapshot['input']['snapshot_refs']:
            return build_input(snapshot['input']['prompt'], snapshot['plan'])
        from ..tools.context import build_tool_input
        try:
            return build_tool_input(snapshot['input']['prompt'], snapshot['plan'], snapshot['input']['snapshot_refs'][0],
                                    snapshot['evidence'], snapshot['completed_steps'], snapshot['input']['time_window'],
                                    diagnostic=self._diagnostic, sources=snapshot.get('authorized_sources'),
                                    incident_scope=snapshot['input'].get('incident_scope'),
                                    plan_version=snapshot.get('plan_version'), structured=self._structured_diagnostic,
                                    task_id=snapshot['task']['task_id'])
        except InvalidInput as exc:
            raise InvalidInput('CONTEXT_BUDGET_EXCEEDED') from exc

    def _cleanup(self, task, project):
        policy = self.repo.isolation_policy(task, project)
        if policy is not None:
            if (self.session is None or not isinstance(self.gateway.adapter, SessionModelAdapter) or
                self.gateway.adapter.session is not self.session):
                raise IsolationError('CGROUP_CLEANUP_UNCONFIRMED')
            self.session.require_drained(task, project)
        with self.repo.db.read() as conn:
            slot = conn.execute('SELECT * FROM execution_slots WHERE owner_task_id=?', (task,)).fetchone()
            if not slot:
                return
            proof = CleanupProof(task, slot['slot_version'], slot['executor_epoch'], 0, True)
        self.repo.tasks.confirm_cleanup(self.command(task, 'cleanup', proof.slot_version), project, proof)

    async def evaluate_isolated(self, task, project):
        """Explicit post-report handoff; no quality experiments are auto-run."""
        self._bind_loop()
        if self.state != Lifecycle.READY:
            raise InvalidState('Runtime is not ready')
        self._require_prepared()
        key = (project, task)
        operation = self._evaluations.get(key)
        if operation is None:
            # Same loop turn as STOPPING: own before the first await. Successful
            # evaluation is cached; partial/unknown evaluation is never replayed.
            operation = asyncio.create_task(self._evaluate_admitted(task, project))
            self._evaluations[key] = operation
            self._admissions.add(operation)
            def completed(done):
                if not done.cancelled():
                    done.exception()
                self._admissions.discard(done)
            operation.add_done_callback(completed)
        return await asyncio.shield(operation)

    def _evaluation_report(self, task, project):
        adapter = self.gateway.adapter
        if (not self.repo.isolation_policy(task, project) or self.session is None or
            not isinstance(adapter, SessionModelAdapter) or adapter.session is not self.session or
            self.session.binding != (project, task)):
            raise IsolationError('ISOLATED_TASK_REQUIRED')
        with self.repo.db.read() as conn:
            row = conn.execute('SELECT execution_status FROM tasks WHERE task_id=? AND project_id=?', (task, project)).fetchone()
            commit = conn.execute('SELECT report_version FROM final_report_commits WHERE task_id=?', (task,)).fetchone()
            if not row or row[0] != 'completed' or not commit:
                raise IsolationError('ACCEPTED_REPORT_REQUIRED')
            report = json.loads(conn.execute('SELECT body_json FROM reports WHERE task_id=? AND report_version=?', (task, commit[0])).fetchone()[0])
        return report

    async def _evaluate_admitted(self, task, project):
        async with self.io.scope(task, project, issuer=self._io_issuer, role='evaluation'):
            report = await self.io.call(self._evaluation_report, task, project)
            await self.tools.cleanup_task(task, project, io=self.io)
            await self.session.drain()
            self.session.require_drained(task, project)
            result = await self.session.evaluate(report,
                admission=self.io.business_guard(resource=self.session, purpose='evaluate'))
            # A returned evaluator result is an observation, not proof that
            # Engine-wide UNKNOWN work was reconciled. Preserve without replay.
            self._evaluation_observations[(project, task)] = result
            if self.io._submission_unknown:
                raise AdmissionStopped('evaluation returned with Engine ownership unknown')
            return result
