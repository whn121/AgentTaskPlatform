"""Pre-loop host, durable admission and joined shutdown for the local product."""
import asyncio
from dataclasses import asdict
import json
import time
import os
import stat
from uuid import uuid4
from threading import Lock

from ..budget.pricing import SyntheticPrice
from ..domain.errors import InvalidInput, InvalidState, NotFound
from ..domain.types import BudgetLimits, TaskInput, content_hash, runtime_scope
from ..models.contracts import ModelProfile
from ..models.gateway import ModelGateway
from ..models.openai import OpenAIAdapter, UTF8UpperCounter
from ..persistence.database import Database
from ..runtime.engine import RuntimeEngine, Lifecycle
from ..runtime.io import RepositoryIO, _outside_loop
from ..runtime.repository import RuntimeRepository
from ..tools.snapshots import SnapshotRepository


class ProductHost:
    """Prepare synchronously before asyncio.run. One Database, one Engine.

    Adapter/counter injection is for labelled offline evaluation. The CLI only
    constructs the configured real provider; it never fabricates model results.
    """
    _bootstrap_owners, _close_owners = set(), set()
    _owners_lock = Lock()

    def __init__(self, config, *, adapter=None, counter=None, offline=False):
        _outside_loop()
        self.initialization = 'STARTING'
        with self._owners_lock:
            self._bootstrap_owners.add(self)
        try:
            self._initialize(config, adapter=adapter, counter=counter, offline=offline)
        except BaseException:
            self.initialization = 'UNKNOWN'
            # A failure before Engine reservation can have a complete negative
            # receipt: no pool was prepared and Database is absent/closed.
            # Uncertain Engine/Writer startup keeps all existing strong roots.
            db = getattr(self, 'db', None)
            if (getattr(self, 'engine', None) is None and
                    ((db is None and not getattr(self, '_database_attempted', False)) or
                     (db is not None and db.close_status['state'] == 'CLOSED'))):
                self.io.close_unstarted()
                self._maintenance_io.close_unstarted()
                self.initialization = 'FAILED'
                with self._owners_lock:
                    self._bootstrap_owners.discard(self)
            raise
        self.initialization = 'READY'
        with self._owners_lock:
            self._bootstrap_owners.discard(self)

    def _initialize(self, config, *, adapter=None, counter=None, offline=False):
        _outside_loop()
        self.config = config
        self.mode = 'offline_simulated_model' if offline else 'configured_real_provider_unverified'
        self.accepting = False
        self._front_phase = 'OPEN'
        self._front_requests = set()
        self._front_drain_timeout = 10
        self._dispatcher = self._closing = None
        self._schedule_signal = asyncio.Event()
        # The signal is only a hint; SQLite remains authoritative and periodic
        # reconciliation covers missed notifications and queued deadlines.
        self._reconcile_interval = .5
        self._starting = False
        self._close_waiters = 0
        self._database_closed = self._front_closed = False
        self._jobs, self._error = {}, None
        self._recovered_terminals = set()
        self.io = RepositoryIO()
        self._maintenance_io = RepositoryIO(workers=1)
        self._task_budget = config.budget()
        self.adapter = adapter or OpenAIAdapter(config.provider)
        self.counter = counter or UTF8UpperCounter()
        if hasattr(self.adapter, 'prepare'):
            self.adapter.prepare()
        rates = SyntheticPrice(**config.prices) if config.prices else None
        # Model identity excludes credentials. Endpoint/model/rate changes
        # change the profile and cannot silently alter an in-flight task.
        profile_config = dict(model=config.provider.model if config.provider else 'offline-reference',
            endpoint=config.provider.base_url if config.provider else 'offline', prices=config.prices,
            counter=self.counter.fingerprint)
        structured = bool(config.provider and config.provider.structured_diagnostic and not offline)
        if structured:
            profile_config['structured_diagnostic'] = 'decision-schema-v2'
        identity = content_hash(profile_config)[:24]
        self.profile = ModelProfile(version=('scripted-' if offline else 'openai-') + identity, price=rates,
            **({} if offline else dict(window_tokens=32768, input_soft_limit=24576)))
        config.data_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
        directory = config.data_dir.stat()
        if directory.st_uid != os.getuid() or stat.S_IMODE(directory.st_mode) & 0o077:
            raise InvalidInput('product data directory must be private to the operator (0700)')
        self._database_attempted = True
        self.db = Database(config.data_dir / 'runtime.db')
        self._maintenance_io._resource_guard = self._maintenance_guard
        self.repo = RuntimeRepository(self.db)
        self.catalog = {}
        self._snapshot_scopes = {}
        try:
            snapshots = SnapshotRepository(self.db)
            for source in config.snapshots:
                self.repo.tasks.register_project('project:' + source.project_id, source.project_id)
                receipt = snapshots.import_snapshot('snapshot:' + str(uuid4()), source.project_id, source.source_root,
                    config.data_dir / 'snapshots', source.files, reviewed=source.reviewed)
                self.catalog[source.alias] = (source.project_id, receipt.result['snapshot_id'])
                self._snapshot_scopes[source.alias] = self._source_inventory(receipt.result['snapshot_id'])
            self.gateway = ModelGateway(self.repo.budget, self.adapter, self.profile, self.counter, self.db.clock)
            self.engine = RuntimeEngine(self.repo, self.gateway, diagnostic=True, structured_diagnostic=structured)
            self.io.prepare()
            self._maintenance_io.prepare()
            self.engine.prepare()
        except BaseException:
            # An uncertain prepared Engine/Executor retains its native owners.
            # Do not fabricate cleanup or release its Database reservation.
            if getattr(self.db, '_runtime_engine', None) is None:
                self.db.close()
            raise

    async def start(self):
        if (self.initialization != 'READY' or self._front_phase != 'OPEN' or
                self._starting or self.accepting):
            raise InvalidState('product initialization or lifecycle unconfirmed')
        # Claim startup before its first await. close() freezes admission and
        # joins this duty before closing front IO or the Engine.
        self._starting = True
        operation = asyncio.create_task(self._start())
        self._front_requests.add(operation)
        try:
            await asyncio.shield(operation)
        finally:
            if operation.done():
                self._front_requests.discard(operation)
            else:
                operation.add_done_callback(self._startup_done)

    def _startup_done(self, operation):
        if not operation.cancelled():
            operation.exception()
        self._front_requests.discard(operation)

    async def _start(self):
        try:
            if self._front_phase != 'OPEN':
                raise InvalidState('product admission stopped during startup')
            await self.engine.start()
            # Recovery owns already durable work before accepting fresh events.
            await self._schedule()
            if self._front_phase != 'OPEN':
                raise InvalidState('product admission stopped during startup')
            self.accepting = True
            self._dispatcher = asyncio.create_task(self._dispatch())
        finally:
            self._starting = False

    def health(self):
        ready = (self.accepting and self.engine.state == Lifecycle.READY and self.io.prepared and
                 not self.engine.io._submission_unknown and not self.io._submission_unknown and
                 self._front_phase == 'OPEN' and self._error is None)
        return dict(ready=ready, mode=self.mode, runtime=str(self.engine.state),
                    error=self._error, read_only=True, automatic_remediation=False,
                    provider_verified=False, cost='operator_configured_rates' if self.config.prices else 'unknown')

    def _maintenance_guard(self, fn):
        if (fn != self.db.close or self._front_phase != 'STOPPING' or
                not self._front_closed or self.engine.state != Lifecycle.CLOSED):
            raise InvalidState('maintenance channel permits only ordered Database close')

    def _source_inventory(self, snapshot):
        from ..tools.snapshots import open_root, read_raw
        with self.db.read() as conn:
            row = conn.execute('SELECT root_ref,manifest_json FROM snapshots WHERE snapshot_id=?', (snapshot,)).fetchone()
        manifest = json.loads(row['manifest_json'])
        services, sources = set(), set()
        fd = open_root(row['root_ref'])
        try:
            for path, entry in manifest['files'].items():
                if entry['kind'] not in ('experiment', 'log'):
                    continue
                for line in read_raw(fd, path, expected=entry).decode('utf-8').splitlines():
                    try:
                        record = json.loads(line)
                    except ValueError:
                        continue
                    if type(record) is dict:
                        from ..diagnostics.scope import source_scope
                        actual = source_scope(record).get('service')
                        if isinstance(actual, str) and actual:
                            services.add(actual)
                        if isinstance(record.get('source'), str) and record['source']:
                            sources.add(record['source'])
        finally:
            os.close(fd)
        return dict(services=sorted(services), sources=sorted(sources))

    async def _front_call(self, fn, *args, business=False, wake_scheduler=False, **kwargs):
        # Loop-affine check + registration, before the first await. Only this
        # registered operation can enter front IO; caller cancellation joins it.
        self.engine._bind_loop()
        if self._front_phase != 'OPEN' or (business and not self.health()['ready']):
            raise InvalidState('platform admission stopped')
        operation = asyncio.create_task(self.io.call(fn, *args, **kwargs))
        self._front_requests.add(operation)
        def completed(done):
            if not done.cancelled() and done.exception() is None and wake_scheduler:
                # Wake on durable acknowledgment even if the caller cancelled
                # its HTTP request before getting the response.
                self._schedule_signal.set()
            self._front_requests.discard(done)
        operation.add_done_callback(completed)
        cancelled = False
        while not operation.done():
            try:
                await asyncio.shield(operation)
            except asyncio.CancelledError:
                cancelled = True
        result = operation.result()
        if cancelled:
            raise asyncio.CancelledError
        return result

    async def submit(self, *, project_id, snapshot, incident, idempotency_key, time_window=None, incident_scope=None):
        if not self.health()['ready']:
            raise InvalidState('platform not ready')
        if snapshot not in self.catalog or self.catalog[snapshot][0] != project_id:
            raise NotFound('authorized snapshot unavailable')
        incident = runtime_scope(incident)
        from ..diagnostics.scope import IDENTITIES
        if incident_scope is not None and (type(incident_scope) is not dict or set(incident_scope) - set(IDENTITIES)):
            raise InvalidInput('invalid incident identity declaration')
        inventory = self._snapshot_scopes[snapshot]
        identity = dict.fromkeys(IDENTITIES)
        # Compatibility: infer only a single service from the reviewed source
        # inventory. Multiple/unknown services never imply a causal identity.
        if len(inventory['services']) == 1:
            identity['service'] = inventory['services'][0]
        identity.update(incident_scope or {})
        scope = dict(version='incident-scope-v1', project_id=project_id,
            snapshot_id=self.catalog[snapshot][1], time_window=list(time_window) if time_window else None,
            sources=inventory['sources'], **identity)
        budget = self._task_budget
        request = TaskInput(project_id, idempotency_key, incident, profile_version=self.profile.version,
            prompt_version='diagnostic-replay-v1', time_window=tuple(time_window) if time_window else None,
            budget=budget, snapshot_refs=(self.catalog[snapshot][1],), incident_scope=scope)
        receipt = await self._front_call(self.repo.tasks.submit, 'event:' + content_hash(dict(
            project=project_id, key=idempotency_key, input=request.payload())), request,
            business=True, wake_scheduler=True)
        return dict(receipt.result, duplicate=receipt.replayed or receipt.result['duplicate'])

    def _scan(self):
        with self.db.read() as conn:
            rows = [dict(row) for row in conn.execute("SELECT t.task_id,t.project_id,t.execution_status,t.deadline_at FROM tasks t "
                "WHERE execution_status IN('queued','running') OR EXISTS(SELECT 1 FROM execution_slots s WHERE s.owner_task_id=t.task_id AND s.state='draining') ORDER BY created_seq")]
            free = conn.execute("SELECT 1 FROM execution_slots WHERE state='free' LIMIT 1").fetchone() is not None
            queued = [row for row in rows if row['execution_status'] == 'queued']
            return (rows, bool(queued) and free, any(row['deadline_at'] <= self.db.clock.now().utc_us for row in queued))

    async def _schedule(self):
        rows, claim, expired = await self.io.call(self._scan)
        if expired:
            await self.io.call(self.repo.tasks.expire_queued, 'expire:' + str(time.monotonic_ns()), control=True)
        if claim:
            await self.io.call(self.repo.tasks.claim_waiting, 'claim:' + str(time.monotonic_ns()), control=True)
            rows, _, _ = await self.io.call(self._scan)
        for row in rows:
            key = row['task_id']
            terminal = row['execution_status'] not in ('running', 'queued')
            if row['execution_status'] == 'queued' or key in self._jobs or key in self._recovered_terminals:
                continue
            operation = asyncio.create_task(self.engine.run(key, row['project_id']))
            self._jobs[key] = operation
            def done(task, key=key, terminal=terminal):
                if not task.cancelled() and task.exception() is not None:
                    self._error = type(task.exception()).__name__
                elif not task.cancelled():
                    if terminal:
                        self._recovered_terminals.add(key)
                    if task.result().execution_status not in ('running', 'queued'):
                        self._schedule_signal.set()
                self._jobs.pop(key, None)
            operation.add_done_callback(done)

    async def _dispatch(self):
        try:
            while self.accepting:
                if self.engine.state != Lifecycle.READY:
                    self.accepting = False
                    break
                # Clear before the scan, not after: a commit racing with a scan
                # must either appear in it or force another scan.
                self._schedule_signal.clear()
                await self._schedule()
                if not self.accepting:
                    break
                try:
                    await asyncio.wait_for(self._schedule_signal.wait(), self._reconcile_interval)
                except TimeoutError:
                    pass
        except BaseException as error:
            self.accepting = False
            if not isinstance(error, asyncio.CancelledError):
                self._error = type(error).__name__
            raise

    async def cancel(self, task, project):
        return (await self._front_call(self.repo.tasks.request_cancel,
            'cancel:' + content_hash(dict(task=task, project=project)), task, project,
            control=True, wake_scheduler=True)).result

    def _view(self, task, project):
        self.repo.tasks.get(task, project)
        with self.db.read() as conn:
            record = dict(conn.execute('SELECT * FROM tasks WHERE task_id=? AND project_id=?', (task, project)).fetchone())
            def rows(sql):
                return [dict(row) for row in conn.execute(sql, (task,))]
            record['incident_scope'] = json.loads(conn.execute('SELECT input_json FROM task_inputs WHERE task_id=?', (task,)).fetchone()[0]).get('incident_scope')
            record['events'] = rows('SELECT seq,event_type,utc_us,payload_json FROM events WHERE task_id=? ORDER BY seq')
            record['tools'] = rows('SELECT attempt_id,action_id,attempt_no,dispatch_state,execution_state,error_code,started_at,finished_at,cleanup_state FROM tool_attempts WHERE task_id=? ORDER BY started_at,attempt_id')
            record['evidence'] = rows('SELECT e.*,t.tool_attempt_id,t.acquired_at FROM task_evidence t JOIN evidence e USING(evidence_id) WHERE t.task_id=? ORDER BY e.evidence_id')
            from ..diagnostics.scope import applicable, source_scope
            for item in record['evidence']:
                try:
                    source = json.loads(item['content'])
                except ValueError:
                    source = None
                item['evidence_scope'] = source_scope(source)
                item['applicability'] = 'incident' if applicable(record['incident_scope'], source, replay=True) else 'background_or_unknown'
            record['models'] = rows('SELECT attempt_id,attempt_no,dispatch_state,completion_state,error_code,started_at,finished_at,provider_usage_json FROM attempts WHERE task_id=? ORDER BY started_at,attempt_id')
            record['budget'] = rows('SELECT resource,limit_amount,settled_amount,outstanding_reserved,breached FROM budget_balances WHERE task_id=?')
            reports = rows('SELECT report_version,body_json,validation_json,render_hash FROM reports WHERE task_id=? ORDER BY report_version DESC LIMIT 1')
            record['report'] = (dict(version=reports[0]['report_version'], body=json.loads(reports[0]['body_json']),
                validation=json.loads(reports[0]['validation_json']), hash=reports[0]['render_hash']) if reports else None)
            return record

    async def view(self, task, project):
        return await self._front_call(self._view, task, project)

    async def history(self, project, *, limit=50):
        if type(limit) is not int or not 1 <= limit <= 100:
            raise InvalidInput('history limit must be 1 to 100')
        def read():
            with self.db.read() as conn:
                return [dict(row) for row in conn.execute('SELECT task_id,execution_status,investigation_outcome,error_code,accepted_at FROM tasks WHERE project_id=? ORDER BY created_seq DESC LIMIT ?', (project, limit))]
        return await self._front_call(read)

    async def close(self):
        self.engine._bind_loop()
        if self._front_phase == 'CLOSED':
            return
        self.accepting = False
        self._front_phase = 'STOPPING'
        self._schedule_signal.set()
        with self._owners_lock:
            self._close_owners.add(self)
        if self._closing is None or (self._closing.done() and not self._close_waiters):
            self._closing = asyncio.create_task(self._finish_close())
            self._closing.add_done_callback(lambda done: None if done.cancelled() else done.exception())
        self._close_waiters += 1
        try:
            return await asyncio.shield(self._closing)
        finally:
            self._close_waiters -= 1

    async def _finish_close(self):
        # Closing publishes a frozen set: no new front owner can register.
        # A deadline ends only this observation, never the underlying duties.
        drain = getattr(self, '_front_drain', None)
        if drain is None:
            drain = asyncio.gather(*self._front_requests,
                *((self._dispatcher,) if self._dispatcher is not None else ()), return_exceptions=True)
            self._front_drain = drain
        try:
            await asyncio.wait_for(asyncio.shield(drain), self._front_drain_timeout)
        except asyncio.TimeoutError:
            raise InvalidState('FRONTEND_CLEANUP_UNCONFIRMED') from None
        # This also proves all raw submissions settled. UNKNOWN must fail here,
        # before Engine is allowed to release its Database binding.
        if not self._front_closed:
            await self.io.aclose()
            self._front_closed = True
        await self.engine.shutdown()
        await asyncio.gather(*self._jobs.values(), return_exceptions=True)
        # writer.join is synchronous. Only the prepared management executor
        # may close Database; the ordinary front executor is already closed.
        if not self._database_closed:
            await self._maintenance_io.call(self.db.close, control=True)
            self._database_closed = True
        await self._maintenance_io.aclose()
        self._front_phase = 'CLOSED'
        with self._owners_lock:
            self._close_owners.discard(self)
