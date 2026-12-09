"""Transactional tool invocation, durable attempt count and evidence acquisition."""
import json
from threading import Lock
from uuid import uuid4

from ..domain.errors import Conflict, BudgetExceeded, InvalidState, NotFound
from ..domain.types import canonical_json, content_hash
from ..persistence.repositories import get_task, live_task, expect_version, event
from ..runtime.storage import load_checkpoint, write_checkpoint, guard_owner
from .contracts import ToolCode, ToolError
from .observations import evidence_payload, evidence_id, failure
from .state import enabled


def tool_event(db, conn, task, name, attempt, **data):
    event(db, conn, task, name, dict(kind='tool', tool_attempt_id=attempt, token='N/A', cost='N/A', **data))


class ToolRepository:
    def __init__(self, db):
        self.db = db
        self._permits = set()
        self._permit_lock = Lock()

    def current(self, task_id, project_id):
        with self.db.read() as conn:
            get_task(conn, task_id, project_id)
            cp = load_checkpoint(conn, task_id).payload
            if not cp['actions']['pending_ids']:
                return None
            action = conn.execute('SELECT * FROM tool_actions WHERE task_id=? AND action_id=?', (task_id, cp['actions']['pending_ids'][0])).fetchone()
            attempt = conn.execute('SELECT * FROM tool_attempts WHERE action_id=? ORDER BY attempt_no DESC LIMIT 1', (action['action_id'],)).fetchone()
            policy = enabled(conn, task_id)
            snap = conn.execute('SELECT * FROM snapshots WHERE snapshot_id=?', (policy['snapshot_id'],)).fetchone()
            manifest = json.loads(snap['manifest_json'])
            if content_hash(manifest) != snap['manifest_hash']:
                raise ToolError(ToolCode.SOURCE_CHANGED)
            process = conn.execute('SELECT * FROM tool_processes WHERE attempt_id=?', (attempt['attempt_id'],)).fetchone() if attempt else None
            return dict(action=dict(action), attempt=dict(attempt) if attempt else None,
                snapshot=dict(snap), manifest=manifest, process=dict(process) if process else None)

    def prepare(self, command_id, task_id, project_id, action_id, *, expected_version, invocation_id):
        def operation(conn):
            task = get_task(conn, task_id, project_id)
            expect_version(task, expected_version)
            live_task(self.db, task)
            guard_owner(self.db, conn, task)
            cp = load_checkpoint(conn, task_id).payload
            if cp['runtime_phase'] != 'execute_actions' or cp['actions']['pending_ids'][0] != action_id:
                raise Conflict('tool action is not current')
            action = conn.execute('SELECT * FROM tool_actions WHERE action_id=? AND task_id=?', (action_id, task_id)).fetchone()
            if action['next_eligible_at'] and self.db.clock.now().utc_us < action['next_eligible_at']:
                raise InvalidState('RETRY_NOT_READY')
            previous = conn.execute('SELECT * FROM tool_attempts WHERE action_id=? ORDER BY attempt_no DESC LIMIT 1', (action_id,)).fetchone()
            if previous and (previous['execution_state'] == 'pending' or previous['cleanup_state'] != 'confirmed'):
                raise ToolError(ToolCode.CLEANUP_UNCONFIRMED)
            if action['state'] != 'pending':
                raise InvalidState('completed/failed tool action cannot be reopened')
            number = previous['attempt_no'] + 1 if previous else 1
            if number > 3:
                raise ToolError('TOOL_ATTEMPTS_EXHAUSTED')
            policy = enabled(conn, task_id)
            used = conn.execute('SELECT COALESCE(SUM(amount),0) FROM tool_budget_ledger WHERE task_id=?', (task_id,)).fetchone()[0]
            if used >= policy['tool_limit']:
                raise BudgetExceeded('tool attempt ceiling')
            attempt_id = str(uuid4())
            now = self.db.clock.now()
            deadline = min(now.utc_us + 5_000_000, task['deadline_at'])
            conn.execute("INSERT INTO tool_attempts(attempt_id,invocation_id,task_id,action_id,attempt_no,origin_epoch,started_at,deadline_at,end_monotonic,dispatch_state,execution_state,cleanup_state) "
                         "VALUES(?,?,?,?,?,?,?,?,?,'reserved','pending','unstarted')", (attempt_id, invocation_id, task_id, action_id,
                            number, self.db.epoch, now.utc_us, deadline, now.monotonic_us + deadline - now.utc_us))
            conn.execute('INSERT INTO tool_budget_ledger VALUES(?,?,?,1)', (attempt_id, task_id, command_id))
            tool_event(self.db, conn, task_id, 'attempt_reserved', attempt_id, action_id=action_id, attempt_no=number)
            write_checkpoint(self.db, conn, task_id, command_id, 'tool_reserved')
            return {'attempt_id': attempt_id}
        return self.db.command(command_id, 'prepare_tool', dict(task=task_id, project=project_id, action=action_id,
            version=expected_version, invocation=invocation_id), operation)

    def dispatch(self, command_id, task_id, project_id, attempt_id, process):
        def operation(conn):
            task = get_task(conn, task_id, project_id)
            live_task(self.db, task)
            guard_owner(self.db, conn, task)
            cp = load_checkpoint(conn, task_id).payload
            att = conn.execute('SELECT * FROM tool_attempts WHERE attempt_id=? AND task_id=?', (attempt_id, task_id)).fetchone()
            if att and (self.db.clock.now().utc_us >= att['deadline_at'] or
                (att['origin_epoch'] == self.db.epoch and self.db.clock.now().monotonic_us >= att['end_monotonic'])):
                raise ToolError(ToolCode.TIMEOUT)
            if (not att or att['action_id'] != cp['actions']['pending_ids'][0] or att['dispatch_state'] != 'reserved' or
                att['execution_state'] != 'pending'):
                raise InvalidState('tool dispatch gate closed')
            conn.execute('INSERT INTO tool_processes VALUES(?,?,?,NULL)', (attempt_id, canonical_json(process), process['nonce']))
            conn.execute("UPDATE tool_attempts SET dispatch_state='intent',dispatch_epoch=?,cleanup_state='pending' WHERE attempt_id=?", (self.db.epoch, attempt_id))
            tool_event(self.db, conn, task_id, 'attempt_dispatched', attempt_id, intent_only=True, action_id=att['action_id'])
            write_checkpoint(self.db, conn, task_id, command_id, 'tool_intent')
            return {'attempt_id': attempt_id}
        receipt = self.db.command(command_id, 'dispatch_tool', dict(task=task_id, project=project_id,
            attempt=attempt_id, process=process), operation)
        if not receipt.replayed:
            def grant():
                with self._permit_lock:
                    self._permits.add(attempt_id)
            self.db.local_effect(grant)
        return receipt

    def consume(self, attempt_id):
        def consume():
            with self._permit_lock:
                if attempt_id not in self._permits:
                    return False
                self._permits.remove(attempt_id)
                return True
        if not self.db.healthy:
            return False
        return self.db.local_effect(consume)

    def commit(self, command_id, task_id, project_id, attempt_id, result, *, cleanup_proof):
        """Only trusted ToolService may supply a source-validated result/proof.

        Same transaction stores outcome, evidence+acquisition, action completion,
        persistent retry time, CP, events and receipt. Late outcomes are audit-only.
        """
        from .service import VerifiedObservation
        if not isinstance(result, VerifiedObservation):
            raise ToolError(ToolCode.OUTPUT_INVALID)
        result = result.result
        encoded = canonical_json(result)
        if len(encoded.encode()) > 8192:
            raise ToolError(ToolCode.OUTPUT_LIMIT)
        if not cleanup_proof:
            raise ToolError(ToolCode.CLEANUP_UNCONFIRMED)
        def operation(conn):
            task = get_task(conn, task_id, project_id)
            att = conn.execute('SELECT * FROM tool_attempts WHERE attempt_id=? AND task_id=?', (attempt_id, task_id)).fetchone()
            if not att:
                raise NotFound('tool attempt unavailable')
            if att['result_json'] is not None:
                if att['result_json'] != encoded:
                    raise Conflict('immutable tool outcome changed')
                return {'recorded': True, 'replayed_result': True}
            cp = load_checkpoint(conn, task_id).payload
            eligible = (task['execution_status'] == 'running' and task['cancel_requested_at'] is None and
                self.db.clock.now().utc_us < task['deadline_at'] and cp['owner']['epoch'] == self.db.epoch and
                (att['dispatch_epoch'] == self.db.epoch or (not result['ok'] and att['dispatch_state'] == 'reserved')) and cp['runtime_phase'] == 'execute_actions' and
                cp['actions']['pending_ids'][0] == att['action_id'])
            if eligible:
                guard_owner(self.db, conn, task)
            late = (self.db.clock.now().utc_us >= att['deadline_at'] or
                (att['origin_epoch'] == self.db.epoch and self.db.clock.now().monotonic_us >= att['end_monotonic']))
            applied = failure(ToolCode.TIMEOUT, elapsed_ms=result['elapsed_ms']) if result['ok'] and late else result
            if result['ok'] and att['dispatch_state'] != 'intent':
                raise ToolError(ToolCode.OUTPUT_INVALID)
            # Keep the validated original packet for idempotent audit; only the
            # deadline-qualified outcome may acquire evidence or complete work.
            conn.execute('UPDATE tool_attempts SET execution_state=?,result_json=?,result_hash=?,error_code=?,cleanup_state=\'confirmed\',finished_at=? WHERE attempt_id=?',
                ('succeeded' if applied['ok'] else 'interrupted' if applied['error_code'] == 'TOOL_INTERRUPTED' else 'failed',
                 encoded, content_hash(result), applied['error_code'], self.db.clock.now().utc_us, attempt_id))
            conn.execute('UPDATE tool_processes SET cleanup_proof_json=? WHERE attempt_id=?', (canonical_json(cleanup_proof), attempt_id))
            if eligible:
                if applied['ok']:
                    policy = enabled(conn, task_id)
                    for excerpt in result['data']['excerpts']:
                        payload = evidence_payload(project_id, policy['snapshot_id'], excerpt)
                        eid = evidence_id(payload)
                        conn.execute('INSERT OR IGNORE INTO evidence VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)',
                            (eid, project_id, policy['snapshot_id'], excerpt['path'], excerpt['source_kind'], excerpt['source_hash'],
                             excerpt['view_hash'], excerpt['start_line'], excerpt['end_line'], excerpt['start_byte'], excerpt['end_byte'],
                             excerpt['content'], payload['policy_version'], canonical_json(payload)))
                        conn.execute('INSERT OR IGNORE INTO task_evidence VALUES(?,?,?,?)',
                                     (task_id, eid, attempt_id, self.db.clock.now().utc_us))
                    conn.execute("UPDATE tool_actions SET state='completed',output_attempt_id=? WHERE action_id=?", (attempt_id, att['action_id']))
                elif applied['retryable'] and att['attempt_no'] < 3:
                    conn.execute('UPDATE tool_actions SET next_eligible_at=? WHERE action_id=?',
                                 (self.db.clock.now().utc_us + 200_000 * 2 ** (att['attempt_no'] - 1), att['action_id']))
                else:
                    conn.execute("UPDATE tool_actions SET state='failed',output_attempt_id=? WHERE action_id=?", (attempt_id, att['action_id']))
                write_checkpoint(self.db, conn, task_id, command_id, 'tool_observation')
            tool_event(self.db, conn, task_id, 'attempt_finished' if applied['ok'] else 'attempt_interrupted', attempt_id,
                       error_code=applied['error_code'], audit_only=not eligible, action_id=att['action_id'])
            return {'recorded': True, 'audit_only': not eligible}
        return self.db.command(command_id, 'commit_tool_observation', dict(task=task_id, project=project_id,
            attempt=attempt_id, result_hash=content_hash(result), cleanup=cleanup_proof), operation, control=True)

    def mark_recovered(self, command_id, task_id, project_id, attempt_id):
        # Old execution is independently proved gone by ToolRunner first. The
        # old result remains unknown: a retry gets a NEW attempt and count.
        def operation(conn):
            task = get_task(conn, task_id, project_id)
            att = conn.execute('SELECT * FROM tool_attempts WHERE attempt_id=? AND task_id=?', (attempt_id, task_id)).fetchone()
            if not att:
                raise NotFound('tool attempt unavailable')
            if att['execution_state'] != 'pending':
                return {'recorded': True}
            conn.execute("UPDATE tool_attempts SET execution_state=?,dispatch_state=?,cleanup_state='confirmed',finished_at=?,error_code='TOOL_INTERRUPTED' WHERE attempt_id=?",
                         ('not_sent' if att['dispatch_state'] == 'reserved' else 'interrupted',
                          'reserved' if att['dispatch_state'] == 'reserved' else 'unknown', self.db.clock.now().utc_us, attempt_id))
            conn.execute('UPDATE tool_processes SET cleanup_proof_json=? WHERE attempt_id=?',
                         (canonical_json({'old_epoch_gone': True}), attempt_id))
            tool_event(self.db, conn, task_id, 'attempt_interrupted', attempt_id, cause='recovered_unknown', action_id=att['action_id'])
            if task['execution_status'] == 'running' and task['cancel_requested_at'] is None:
                conn.execute('UPDATE tool_actions SET next_eligible_at=? WHERE action_id=?',
                             (self.db.clock.now().utc_us + 200_000 * 2 ** (att['attempt_no'] - 1), att['action_id']))
                write_checkpoint(self.db, conn, task_id, command_id, 'tool_recovered')
            return {'recorded': True}
        return self.db.command(command_id, 'recover_tool_attempt', dict(task=task_id, project=project_id, attempt=attempt_id), operation, control=True)

    def processes(self, task_id, project_id):
        with self.db.read() as conn:
            get_task(conn, task_id, project_id)
            return [dict(r) for r in conn.execute('SELECT a.*,p.identity_json,p.cleanup_proof_json FROM tool_attempts a '
                'LEFT JOIN tool_processes p USING(attempt_id) WHERE a.task_id=? ORDER BY a.started_at,a.attempt_no', (task_id,))]
