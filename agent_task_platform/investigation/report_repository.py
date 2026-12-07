"""Durable report generation and gate. No model, semantic review or tool dispatch."""
import json

from ..domain.errors import Conflict,InvalidInput,InvalidState,NotFound
from ..domain.types import canonical_json,content_hash,integer,ExecutionStatus,InvestigationOutcome
from ..persistence.repositories import get_task,live_task,event,TaskRepository
from ..runtime.storage import guard_owner,write_checkpoint
from ..runtime.checkpoints import CheckpointError
from ..tools.contracts import safe_content
from .report_contracts import GATE,ReportInvalid
from .report_sources import sources
from .report_builder import build
from .report_validator import validate


def gate_enabled(conn,task_id):
    return conn.execute('SELECT 1 FROM final_report_policies WHERE task_id=?',(task_id,)).fetchone() is not None


def gate_view(conn,task_id):
    row=conn.execute('SELECT * FROM final_report_commits WHERE task_id=?',(task_id,)).fetchone()
    if row:return dict(version=GATE,state='accepted',candidate_id=row['candidate_id'],validation_id=row['validation_id'],accepted_ref=f"{task_id}:{row['report_version']}")
    candidate=conn.execute('SELECT * FROM final_report_candidates WHERE task_id=? ORDER BY candidate_no DESC LIMIT 1',(task_id,)).fetchone()
    if candidate:
        checked=conn.execute('SELECT * FROM final_report_validations WHERE task_id=? AND candidate_id=?',(task_id,candidate['candidate_id'])).fetchone()
        return dict(version=GATE,state='rejected' if checked else 'candidate',candidate_id=candidate['candidate_id'],
                    validation_id=checked['validation_id'] if checked else None,accepted_ref=None)
    snapshot=conn.execute('SELECT 1 FROM investigation_report_snapshots WHERE task_id=?',(task_id,)).fetchone()
    return dict(version=GATE,state='ready' if snapshot else 'waiting_snapshot',candidate_id=None,validation_id=None,accepted_ref=None)


class FinalReportRepository:
    def __init__(self,db):self.db=db

    def generate(self,command_id,task_id,project_id,*,expected_revision):
        return self._stage(command_id,task_id,project_id,expected_revision=expected_revision,payload=None)

    def stage(self,command_id,task_id,project_id,payload,*,expected_revision):
        """Untrusted candidate port. Has no completion or root-confirmation authority.

        Payload may be schema-invalid; bounded safe JSON is retained for audit.
        The next system projection is the single allowed local correction.
        """
        raw=canonical_json(payload);safe_content(raw)
        return self._stage(command_id,task_id,project_id,expected_revision=expected_revision,payload=json.loads(raw))

    def _stage(self,command_id,task_id,project_id,*,expected_revision,payload):
        integer(expected_revision,'expected investigation revision',minimum=1)
        args=dict(task=task_id,project=project_id,revision=expected_revision,payload=payload)
        def operation(conn):
            task=get_task(conn,task_id,project_id)
            if not gate_enabled(conn,task_id):raise InvalidState('final report gate is not enabled')
            existing=conn.execute('SELECT * FROM final_report_commits WHERE task_id=?',(task_id,)).fetchone()
            if existing:
                if existing['investigation_revision']!=expected_revision:raise Conflict('stale report revision')
                # No regeneration after commit. Verify the committed identity.
                validate_gate(conn,task_id)
                if payload is not None:
                    accepted=conn.execute('SELECT payload_json FROM final_report_candidates WHERE candidate_id=?',(existing['candidate_id'],)).fetchone()
                    if canonical_json(payload)!=accepted[0]:raise Conflict('accepted report cannot be replaced')
                return dict(candidate_id=existing['candidate_id'],already_committed=True)
            live_task(self.db,task);guard_owner(self.db,conn,task)
            source=sources(conn,task_id,project_id)
            if source['revision']!=expected_revision:raise Conflict('stale report revision')
            candidate=build(source).payload if payload is None else payload
            encoded=canonical_json(candidate);safe_content(encoded)
            report_hash=content_hash(candidate)
            identity=content_hash(dict(task=task_id,revision=source['revision'],snapshot=source['snapshot']['payload_hash'],report=report_hash))
            old=conn.execute('SELECT * FROM final_report_candidates WHERE task_id=? AND candidate_id=?',(task_id,identity)).fetchone()
            if old:return dict(candidate_id=identity,already_staged=True)
            number=conn.execute('SELECT COUNT(*)+1 FROM final_report_candidates WHERE task_id=?',(task_id,)).fetchone()[0]
            if number>2:raise InvalidState('REPORT_CORRECTION_EXHAUSTED')
            if number==2:
                previous=conn.execute('SELECT 1 FROM final_report_validations WHERE task_id=? AND valid=0',(task_id,)).fetchone()
                if not previous:raise InvalidState('validate the first candidate before correcting it')
            generator='system-projection-v1' if payload is None else 'untrusted-candidate-v1'
            live_task(self.db,task);guard_owner(self.db,conn,task)
            conn.execute('INSERT INTO final_report_candidates VALUES(?,?,?,?,?,?,?,?,?)',
                (identity,task_id,number,source['revision'],source['snapshot']['payload_hash'],encoded,report_hash,generator,command_id))
            write_checkpoint(self.db,conn,task_id,command_id,'report_candidate_saved')
            event(self.db,conn,task_id,'report_candidate_saved',dict(candidate_id=identity,revision=source['revision'],generator=generator))
            return dict(candidate_id=identity,candidate_no=number)
        return self.db.command(command_id,'stage_final_report',args,operation)

    def submit(self,command_id,task_id,project_id,candidate_id,*,expected_revision):
        with self.db._report_validation_lock:
            return self._submit(command_id,task_id,project_id,candidate_id,expected_revision=expected_revision)

    def _submit(self,command_id,task_id,project_id,candidate_id,*,expected_revision):
        integer(expected_revision,'expected investigation revision',minimum=1)
        from .contracts import digest
        digest(candidate_id)
        # Validation uses a bounded read snapshot, separate from mutation. At
        # commit we rerun it against the immutable graph under the writer lock.
        with self.db.read() as conn:
            get_task(conn,task_id,project_id)
            row=conn.execute('SELECT * FROM final_report_candidates WHERE task_id=? AND candidate_id=?',(task_id,candidate_id)).fetchone()
            if not row:raise NotFound('report candidate not owned by task')
            candidate=json.loads(row['payload_json'])
            if content_hash(candidate)!=row['payload_hash']:raise CheckpointError('candidate hash mismatch')
            try:validation,_=validate(conn,task_id,project_id,candidate);failure=None
            except ReportInvalid as exc:validation=None;failure=exc.code
            except (CheckpointError,InvalidInput):validation=None;failure='REPORT_SOURCE_INTEGRITY_INVALID'

        def operation(conn):
            task=get_task(conn,task_id,project_id)
            if not gate_enabled(conn,task_id):raise InvalidState('final report gate not enabled')
            commit=conn.execute('SELECT * FROM final_report_commits WHERE task_id=?',(task_id,)).fetchone()
            if commit:
                if commit['candidate_id']!=candidate_id or commit['investigation_revision']!=expected_revision:raise Conflict('a different report already committed')
                validate_gate(conn,task_id)
                return dict(candidate_id=candidate_id,status='accepted',report_version=commit['report_version'],already_committed=True)
            current=conn.execute('SELECT * FROM investigation_tasks WHERE task_id=?',(task_id,)).fetchone()
            if not current or current['head_revision']!=expected_revision or row['investigation_revision']!=expected_revision:
                raise Conflict('stale report revision')
            live_task(self.db,task);guard_owner(self.db,conn,task)
            old=conn.execute('SELECT * FROM final_report_validations WHERE task_id=? AND candidate_id=?',(task_id,candidate_id)).fetchone()
            if old:return dict(candidate_id=candidate_id,status='rejected',reason=old['reason'],validation_id=old['validation_id'])
            fresh=conn.execute('SELECT * FROM final_report_candidates WHERE task_id=? AND candidate_id=?',(task_id,candidate_id)).fetchone()
            if fresh['payload_json']!=row['payload_json'] or fresh['payload_hash']!=row['payload_hash']:raise Conflict('candidate changed during validation')
            try:
                checked,source=validate(conn,task_id,project_id,candidate)
                if validation is None or validation!=checked:raise ReportInvalid(failure or 'REPORT_VALIDATION_STATE_CHANGED')
                if conn.execute('SELECT 1 FROM budget_balances WHERE task_id=? AND breached=1',(task_id,)).fetchone():raise ReportInvalid('REPORT_BUDGET_BREACHED')
                if conn.execute("SELECT 1 FROM attempts WHERE task_id=? AND completion_state='pending'",(task_id,)).fetchone():raise ReportInvalid('REPORT_MODEL_CALL_PENDING')
                if conn.execute("SELECT 1 FROM tool_attempts WHERE task_id=? AND (execution_state='pending' OR cleanup_state!='confirmed')",(task_id,)).fetchone():raise ReportInvalid('REPORT_TOOL_CLEANUP_PENDING')
                reason=None
            except ReportInvalid as exc:checked=None;source=None;reason=exc.code
            except (CheckpointError,InvalidInput):checked=None;source=None;reason='REPORT_SOURCE_INTEGRITY_INVALID'
            result=dict(checked or dict(validator=GATE,valid=False,reason=reason,semantic_review='not_performed',causal_confirmation=False,
                                       report_hash=row['payload_hash'],investigation_revision=expected_revision),candidate_id=candidate_id)
            # Validation may consume time; it cannot extend the original deadline.
            live_task(self.db,task);guard_owner(self.db,conn,task)
            validation_id=content_hash(dict(candidate_id=candidate_id,validation=result))
            conn.execute('INSERT INTO final_report_validations VALUES(?,?,?,?,?,?,?,?)',
                (validation_id,task_id,candidate_id,int(reason is None),reason,canonical_json(result),content_hash(result),command_id))
            if reason:
                write_checkpoint(self.db,conn,task_id,command_id,'report_validation_rejected')
                event(self.db,conn,task_id,'report_validation_rejected',dict(candidate_id=candidate_id,validation_id=validation_id,reason=reason))
                return dict(candidate_id=candidate_id,status='rejected',reason=reason,validation_id=validation_id)
            version=conn.execute('SELECT COALESCE(MAX(report_version),0)+1 FROM reports WHERE task_id=?',(task_id,)).fetchone()[0]
            conn.execute('INSERT INTO reports VALUES(?,?,?,\'accepted\',?,?,?,?)',
                (task_id,version,source['context_version'],'insufficient_evidence',row['payload_json'],canonical_json(result),row['payload_hash']))
            conn.execute('INSERT INTO final_report_commits VALUES(?,?,?,?,?,?,?,?)',
                (task_id,candidate_id,validation_id,version,expected_revision,source['snapshot']['payload_hash'],task['checkpoint_revision']+1,command_id))
            conn.execute("UPDATE tasks SET outcome_reason='INSUFFICIENT_EVIDENCE' WHERE task_id=?",(task_id,))
            event(self.db,conn,task_id,'report_validation_passed',dict(candidate_id=candidate_id,validation_id=validation_id,semantic_review='not_performed'))
            TaskRepository(self.db)._terminal(conn,task,ExecutionStatus.COMPLETED,InvestigationOutcome.INSUFFICIENT_EVIDENCE,None,command_id)
            event(self.db,conn,task_id,'final_report_committed',dict(candidate_id=candidate_id,validation_id=validation_id,report_version=version,revision=expected_revision))
            return dict(candidate_id=candidate_id,status='accepted',validation_id=validation_id,report_version=version)
        return self.db.command(command_id,'submit_final_report',dict(task=task_id,project=project_id,candidate_id=candidate_id,revision=expected_revision),operation,control=True)

    def get(self,task_id,project_id,candidate_id):
        with self.db.read() as conn:
            get_task(conn,task_id,project_id)
            row=conn.execute('SELECT * FROM final_report_candidates WHERE task_id=? AND candidate_id=?',(task_id,candidate_id)).fetchone()
            if not row:raise NotFound('candidate not owned by task')
            if content_hash(json.loads(row['payload_json']))!=row['payload_hash']:raise CheckpointError('candidate hash mismatch')
            validation=conn.execute('SELECT payload_json FROM final_report_validations WHERE task_id=? AND candidate_id=?',(task_id,candidate_id)).fetchone()
            return dict(candidate=json.loads(row['payload_json']),validation=json.loads(validation[0]) if validation else None)


def validate_gate(conn,task_id):
    """Recovery verifies immutable records and committed graph; never generates."""
    try:return _validate_gate(conn,task_id)
    except CheckpointError:raise
    except (InvalidInput,ValueError,KeyError,TypeError) as exc:raise CheckpointError('invalid persisted report gate') from exc


def _validate_gate(conn,task_id):
    task=conn.execute('SELECT * FROM tasks WHERE task_id=?',(task_id,)).fetchone()
    cfg=json.loads(conn.execute('SELECT body_json FROM runtime_configs WHERE task_id=?',(task_id,)).fetchone()[0])
    if cfg.get('final_report_gate')!=GATE or not gate_enabled(conn,task_id):raise CheckpointError('report gate capability mismatch')
    candidates=conn.execute('SELECT * FROM final_report_candidates WHERE task_id=? ORDER BY candidate_no',(task_id,)).fetchall()
    if [v['candidate_no'] for v in candidates]!=list(range(1,len(candidates)+1)) or len(candidates)>2:raise CheckpointError('invalid report candidate sequence')
    for c in candidates:
        payload=json.loads(c['payload_json'])
        identity=content_hash(dict(task=task_id,revision=c['investigation_revision'],snapshot=c['snapshot_hash'],report=c['payload_hash']))
        snapshot=conn.execute('SELECT * FROM investigation_report_snapshots WHERE task_id=?',(task_id,)).fetchone()
        if (identity!=c['candidate_id'] or content_hash(payload)!=c['payload_hash'] or not snapshot or snapshot['revision']!=c['investigation_revision'] or
            snapshot['payload_hash']!=c['snapshot_hash']):raise CheckpointError('report candidate changed')
    validations=conn.execute('SELECT * FROM final_report_validations WHERE task_id=?',(task_id,)).fetchall()
    for v in validations:
        payload=json.loads(v['payload_json'])
        if (content_hash(payload)!=v['payload_hash'] or payload['candidate_id']!=v['candidate_id'] or payload['valid']!=bool(v['valid']) or
            payload['validator']!=GATE or payload.get('reason')!=v['reason'] or payload.get('causal_confirmation') is not False or
            content_hash(dict(candidate_id=v['candidate_id'],validation=payload))!=v['validation_id']):raise CheckpointError('report validation changed')
    commit=conn.execute('SELECT * FROM final_report_commits WHERE task_id=?',(task_id,)).fetchone()
    if commit:
        c=next((v for v in candidates if v['candidate_id']==commit['candidate_id']),None)
        v=next((v for v in validations if v['validation_id']==commit['validation_id']),None)
        if not c or not v or not v['valid']:raise CheckpointError('accepted report has no valid candidate')
        checked,source=validate(conn,task_id,task['project_id'],json.loads(c['payload_json']))
        checked['candidate_id']=c['candidate_id']
        report=conn.execute('SELECT * FROM reports WHERE task_id=? AND report_version=?',(task_id,commit['report_version'])).fetchone()
        if (not report or report['body_json']!=c['payload_json'] or report['validation_json']!=canonical_json(checked) or
            report['validation_json']!=v['payload_json'] or report['render_hash']!=c['payload_hash'] or report['disposition']!='accepted' or
            report['context_version']!=source['context_version'] or commit['snapshot_hash']!=source['snapshot']['payload_hash'] or
            commit['investigation_revision']!=source['revision'] or task['execution_status']!='completed' or task['investigation_outcome']!='insufficient_evidence'):
            raise CheckpointError('final report commit/terminal mismatch')
        cp=conn.execute('SELECT payload_json FROM checkpoints WHERE task_id=? AND revision=?',(task_id,commit['checkpoint_revision'])).fetchone()
        if not cp or json.loads(cp[0])['report_gate']['accepted_ref']!=f"{task_id}:{report['report_version']}":raise CheckpointError('final report checkpoint mismatch')
    elif task['execution_status']=='completed' or any(v['valid'] for v in validations):
        raise CheckpointError('successful gate validation missing atomic report commit')
    return gate_view(conn,task_id)
