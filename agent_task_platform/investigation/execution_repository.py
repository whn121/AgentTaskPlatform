"""Accept a durable investigation decision; no separate runtime or model I/O."""
import json

from ..domain.errors import Conflict,InvalidInput,InvalidState
from ..domain.types import canonical_json,content_hash,ExecutionStatus,InvestigationOutcome,integer
from ..models.contracts import CallResult,ResultState
from ..persistence.repositories import get_task,expect_version,live_task,event
from ..runtime.storage import load_checkpoint,guard_owner,write_checkpoint
from ..runtime.decisions import DecisionError
from ..runtime.checkpoints import CheckpointError
from .case_bundle import CaseBundle
from .execution_contracts import EXECUTION,InvestigationDecision
from .execution_state import enabled,validate_plan,insert_plan,validate_execution
from .state import evidence,field_check,validate_claim_scope,preserve,persist_proposal


class InvestigationExecutionRepository:
    def __init__(self,db):self.db=db

    def accept(self,command_id,attempt_id,project_id,*,expected_version,reject_syntax=False,expected_revision=None):
        if expected_revision is not None:integer(expected_revision,'expected investigation revision')
        # Deterministic candidate validation is separate from accepting state.
        # No model-supplied check status is ever consumed.
        decision=None;checks={};failure_code=None
        with self.db.read() as conn:
            result=conn.execute('SELECT r.* FROM runtime_results r JOIN tasks t USING(task_id) WHERE r.attempt_id=? AND t.project_id=?',(attempt_id,project_id)).fetchone()
            if not result or not result['decision_eligible']:raise InvalidState('persisted eligible model result required')
            task_id=result['task_id']
            if not enabled(conn,task_id):raise InvalidState('investigation execution not enabled')
            saved_hash=result['payload_hash']
            if content_hash(json.loads(result['result_json']))!=saved_hash:raise Conflict('model result hash mismatch')
            call=CallResult.from_payload(json.loads(result['result_json']))
            h=conn.execute('SELECT * FROM investigation_tasks WHERE task_id=?',(task_id,)).fetchone()
            bundle=CaseBundle(json.loads(conn.execute('SELECT manifest_json FROM investigation_cases WHERE case_id=?',(h['case_id'],)).fetchone()[0]))
            inv=conn.execute('SELECT * FROM runtime_invocations WHERE task_id=? AND attempt_id=?',(task_id,attempt_id)).fetchone()
            if call.failure:
                if call.failure.result_state==ResultState.RETURNED and call.failure.retryable:
                    raise InvalidState('KNOWN_ERROR_RETRY_REQUIRED')
                failure_code='MODEL_RESULT_UNKNOWN' if call.failure.result_state==ResultState.UNKNOWN else call.failure.code.value
            else:
                try:
                    decision=InvestigationDecision.loads(call.response.text)
                    body=decision.payload
                    if body['base_revision']!=h['head_revision']:raise DecisionError('STALE_INVESTIGATION_REVISION')
                    previous=json.loads(conn.execute('SELECT payload_json FROM investigation_revisions WHERE task_id=? AND revision=?',(task_id,h['head_revision'])).fetchone()[0])
                    try:preserve(previous,body['proposals'])
                    except Conflict as exc:raise DecisionError('INVESTIGATION_HISTORY_CONFLICT') from exc
                    validate_plan(conn,task_id,body['plan'])
                    for claim in body['proposals']['claims']:
                        row,artifact=evidence(conn,task_id,inv['context_version'],claim['evidence_id'],bundle)
                        validate_claim_scope(bundle.payload,claim,artifact)
                        checks[claim['claim_id']]=field_check(claim,row)
                    for hypothesis in body['proposals']['hypotheses']:
                        for ref in hypothesis['support_refs']+hypothesis['counter_refs']:
                            evidence(conn,task_id,inv['context_version'],ref,bundle)
                except DecisionError as exc:
                    if exc.syntax and not reject_syntax:raise DecisionError('FORMAT_CORRECTION_REQUIRED',syntax=True) from exc
                    failure_code=exc.code
                except CheckpointError:
                    raise
                except InvalidInput:
                    failure_code='INVESTIGATION_EVIDENCE_INVALID'

        def operation(conn):
            task=get_task(conn,task_id,project_id)
            old=conn.execute('SELECT * FROM runtime_decisions WHERE attempt_id=?',(attempt_id,)).fetchone()
            if old:
                if old['response_hash']!=saved_hash:raise Conflict('decision source changed')
                return dict(decision_id=old['decision_id'],already_applied=True)
            expect_version(task,expected_version);live_task(self.db,task);guard_owner(self.db,conn,task)
            cp=load_checkpoint(conn,task_id).payload
            if cp['runtime_phase']!='validate_result' or cp['result']['attempt_id']!=attempt_id or cp['result']['payload_hash']!=saved_hash or cp['round']['state']!='open':
                raise Conflict('stale investigation candidate')
            head=conn.execute('SELECT * FROM investigation_tasks WHERE task_id=?',(task_id,)).fetchone()
            if expected_revision is not None and expected_revision!=head['head_revision']:raise Conflict('investigation revision CAS failed')
            if head['head_revision']!=h['head_revision'] or head['head_hash']!=h['head_hash']:raise Conflict('investigation changed during validation')
            code='BUDGET_EXCEEDED' if conn.execute('SELECT 1 FROM budget_balances WHERE task_id=? AND breached=1',(task_id,)).fetchone() else failure_code
            selected=aliases=[]
            if not code:
                try:selected,aliases=validate_plan(conn,task_id,decision.payload['plan'])
                except DecisionError as exc:code=exc.code
            decision_id=content_hash(dict(task=task_id,round=cp['round']['seq'],attempt=attempt_id))
            if call.failure:
                conn.execute("UPDATE runtime_rounds SET state='aborted' WHERE task_id=? AND round_seq=?",(task_id,cp['round']['seq']))
                from ..persistence.repositories import TaskRepository
                TaskRepository(self.db)._terminal(conn,task,ExecutionStatus.FAILED,InvestigationOutcome.NOT_CONCLUDED,code,command_id)
                return dict(status='failed',error_code=code)
            conn.execute('INSERT INTO runtime_decisions VALUES(?,?,?,?,?,?,?,?,?,?,?,?)',
                (decision_id,task_id,cp['round']['seq'],attempt_id,inv['context_version'],result['result_id'],saved_hash,
                 EXECUTION,'rejected' if code else 'accepted','investigate',code,decision.dumps() if decision else '{}'))
            conn.execute('UPDATE runtime_rounds SET state=? WHERE task_id=? AND round_seq=?',('rejected' if code else 'accepted',task_id,cp['round']['seq']))
            event(self.db,conn,task_id,'decision_rejected' if code else 'decision_accepted',dict(decision_id=decision_id,error_code=code),attempt_id)
            if code:
                from ..persistence.repositories import TaskRepository
                TaskRepository(self.db)._terminal(conn,task,ExecutionStatus.FAILED,InvestigationOutcome.NOT_CONCLUDED,code,command_id)
                return dict(status='failed',error_code=code)
            body=decision.payload;proposal=body['proposals'];revision=head['head_revision']+1;payload_hash=content_hash(proposal)
            conn.execute('INSERT INTO investigation_revisions VALUES(?,?,?,?,?,?,?,?,?,?)',
                (task_id,revision,head['head_revision'],result['result_id'],attempt_id,canonical_json(proposal),payload_hash,
                 task['checkpoint_revision']+1,command_id,self.db.clock.now().utc_us))
            persist_proposal(conn,task_id,revision,proposal,bundle,inv['context_version'],checks=checks)
            conn.execute('INSERT INTO investigation_execution_revisions VALUES(?,?,?,?,?)',(task_id,revision,decision_id,decision.dumps(),content_hash(body)))
            insert_plan(conn,task_id,decision_id,body['plan'],selected,aliases)
            changed=conn.execute('UPDATE investigation_tasks SET head_revision=?,head_hash=? WHERE task_id=? AND head_revision=?',
                (revision,payload_hash,task_id,head['head_revision'])).rowcount
            if changed!=1:raise Conflict('investigation CAS failed')
            if body['plan']['stop_reason']:
                snapshot=dict(version='pending-investigation-report-v1',task_id=task_id,revision=revision,reason=body['plan']['stop_reason'],
                    proposals=proposal,plan=body['plan'],checks=[dict(claim_id=k,result=v.result,rule=v.rule,semantic_status=v.semantic_status) for k,v in sorted(checks.items())],
                    investigation_outcome='not_concluded',report_validated=False)
                conn.execute('INSERT INTO investigation_report_snapshots VALUES(?,?,?,?,?,?)',
                    (task_id,revision,decision_id,body['plan']['stop_reason'],canonical_json(snapshot),content_hash(snapshot)))
                event(self.db,conn,task_id,'investigation_awaiting_report',dict(revision=revision,reason=body['plan']['stop_reason']))
            write_checkpoint(self.db,conn,task_id,command_id,'accept_investigation')
            event(self.db,conn,task_id,'investigation_revision_accepted',dict(revision=revision,decision_id=decision_id,tool_actions=len(selected),deduplicated=len(aliases)),attempt_id)
            return dict(decision_id=decision_id,revision=revision,status='awaiting_report' if body['plan']['stop_reason'] else 'investigating')
        return self.db.command(command_id,'accept_investigation_decision',dict(attempt=attempt_id,project=project_id,version=expected_version,
            expected_revision=expected_revision,reject_syntax=reject_syntax),operation,control=True)

    def pending_snapshot(self,task_id,project_id):
        with self.db.read() as conn:
            get_task(conn,task_id,project_id);load_checkpoint(conn,task_id);validate_execution(conn,task_id)
            row=conn.execute('SELECT payload_json FROM investigation_report_snapshots WHERE task_id=?',(task_id,)).fetchone()
            return json.loads(row[0]) if row else None
