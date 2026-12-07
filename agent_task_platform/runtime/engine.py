"""Explicitly driven, recoverable, single-Agent control Runtime (offline only).

No task scanner, tool executor or API. run() owns only the named task. Duplicate
wakes share one shielded operation. The Database object admits only one Engine.
"""
import asyncio
import inspect
import json
from enum import StrEnum

from ..domain.errors import BudgetExceeded, Conflict, InvalidInput, InvalidState, StorageUnavailable
from ..domain.types import CleanupProof, ExecutionStatus, content_hash
from ..models.contracts import CallResult, ErrorCode, ResultState
from ..isolation.session import IsolationSession, SessionModelAdapter
from ..isolation.protocol import IsolationError
from .checkpoints import CheckpointError
from .context import build_input
from .decisions import DecisionError
from .io import RepositoryIO


class Lifecycle(StrEnum):
    NEW = 'new'
    READY = 'ready'
    STOPPING = 'stopping'
    CLOSED = 'closed'
    UNHEALTHY = 'unhealthy'


class RuntimeEngine:
    def __init__(self, repository, gateway, *, session=None, boundary_hook=None):
        if repository.db is not gateway.db or repository.budget is not gateway.budget:
            raise InvalidInput('Engine requires one shared persistence and budget authority')
        if getattr(repository.db, '_runtime_engine', None) is not None:
            raise InvalidState('one Runtime Engine per Database')
        # Legacy IsolatedFakeModel assembly already carries its real session.
        # A nominal IPC adapter is required; arbitrary .session attributes are
        # not an isolation capability or a substitute for deployment checks.
        if session is None and isinstance(gateway.adapter, SessionModelAdapter):
            session = gateway.adapter.session
        if session is not None and (not isinstance(session, IsolationSession) or
            not isinstance(gateway.adapter, SessionModelAdapter) or gateway.adapter.session is not session):
            raise InvalidInput('adapter and IsolationSession must be explicitly bound')
        repository.db._runtime_engine = self
        self.repo, self.gateway = repository, gateway
        self.session = session
        self.clock = repository.db.clock
        self.io = RepositoryIO()
        self.state = Lifecycle.NEW
        self._runs = {}
        self._pending_report_controls = {}
        self._stop = asyncio.Event()
        self._boundary_hook = boundary_hook
        from ..tools.service import ToolService
        self.tools = ToolService(repository.db)

    async def start(self):
        if self.state != Lifecycle.NEW:
            raise InvalidState('Runtime lifecycle cannot restart')
        if not self.repo.db.healthy:
            raise StorageUnavailable('storage is not healthy')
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
        if self.state != Lifecycle.READY:
            raise InvalidState('Runtime is not ready')
        try:
            snapshot = await self._snapshot(task_id, project_id)
        except CheckpointError:
            self.state = Lifecycle.UNHEALTHY
            raise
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
            operation = asyncio.create_task(self._execute(task_id, project_id))
            self._runs[key] = operation
            def completed(done):
                if not done.cancelled():
                    done.exception()
                if self._runs.get(key) is done:
                    self._runs.pop(key)
            operation.add_done_callback(completed)
        return await asyncio.shield(operation)

    async def shutdown(self):
        if self.state == Lifecycle.CLOSED:
            return
        self.state = Lifecycle.STOPPING
        self._stop.set()
        await asyncio.gather(*self._runs.values(), return_exceptions=True)
        await asyncio.gather(*self._pending_report_controls.values(), return_exceptions=True)
        try:
            try:
                # Optional async resource hook for Control adapters. Legacy
                # complete-only adapters (including FakeModel) own no client.
                close_adapter = getattr(self.gateway.adapter, 'aclose', None)
                if close_adapter is not None:
                    await close_adapter()
            finally:
                if self.session is not None:
                    await self.session.aclose()
        except BaseException:
            self.state = Lifecycle.UNHEALTHY
            raise
        finally:
            self.io.close()
        self.state = Lifecycle.CLOSED
        self.repo.db._runtime_engine = None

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
                await isolated.begin(task, project, row['deadline_at'], policy, initialize=adapter.initialize)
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
                        expected_version=row['task_version'], profile=self.gateway.profile, counter=self.gateway.counter)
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
                        expected_version=row['task_version'], profile=self.gateway.profile, counter=self.gateway.counter)
            supervisor = asyncio.create_task(self._supervise(task, project, cancel, done))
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
                            gate=FinalReportRepository(self.repo.db)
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
                    error = exc.code if isinstance(exc, (ToolError,DecisionError)) else ('CONTEXT_BUDGET_EXCEEDED' if str(exc) == 'CONTEXT_BUDGET_EXCEEDED' else 'MODEL_PROFILE_UNAVAILABLE')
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
                                    snapshot['evidence'], snapshot['completed_steps'], snapshot['input']['time_window'])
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
        await self.tools.cleanup_task(task, project, io=self.io)
        await self.session.drain()
        self.session.require_drained(task, project)
        return await self.session.evaluate(report)
