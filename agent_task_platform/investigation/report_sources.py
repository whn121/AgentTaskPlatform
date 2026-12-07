"""Read a report's authoritative source graph. Hash checks do not prove semantics."""
import json

from ..domain.errors import InvalidState
from ..domain.types import content_hash
from ..models.contracts import CallResult
from ..runtime.checkpoints import CheckpointError
from ..runtime.storage import config
from ..persistence.repositories import get_task
from .case_bundle import CaseBundle
from .contracts import InvestigationProposal
from .execution_contracts import InvestigationDecision
from .query import original
from .state import evidence,field_check,validate_claim_scope


def sources(conn,task_id,project_id):
    try:return _sources(conn,task_id,project_id)
    except CheckpointError:raise
    except (KeyError,TypeError,ValueError,IndexError,AttributeError) as exc:
        raise CheckpointError('invalid report source graph') from exc


def _sources(conn,task_id,project_id):
    task=get_task(conn,task_id,project_id)
    cfg=json.loads(config(conn,task_id)['body_json'])
    if cfg.get('final_report_gate')!='final-report-gate-v1' or not conn.execute('SELECT 1 FROM final_report_policies WHERE task_id=?',(task_id,)).fetchone():
        raise InvalidState('final report gate requires explicit opt-in')
    from .state import validate_state
    from .execution_state import validate_execution
    validate_state(conn,task_id)
    validate_execution(conn,task_id)
    snap=conn.execute('SELECT * FROM investigation_report_snapshots WHERE task_id=?',(task_id,)).fetchone()
    if not snap:raise InvalidState('pending investigation snapshot required')
    policy=conn.execute('SELECT * FROM investigation_tasks WHERE task_id=?',(task_id,)).fetchone()
    if snap['revision']!=policy['head_revision']:raise CheckpointError('pending snapshot revision mismatch')
    pending=json.loads(snap['payload_json'])
    if content_hash(pending)!=snap['payload_hash']:raise CheckpointError('pending snapshot hash mismatch')
    rev=conn.execute('SELECT * FROM investigation_revisions WHERE task_id=? AND revision=?',(task_id,snap['revision'])).fetchone()
    proposal=InvestigationProposal.loads(rev['payload_json']).payload
    if content_hash(proposal)!=rev['payload_hash'] or rev['payload_hash']!=policy['head_hash'] or pending['proposals']!=proposal:
        raise CheckpointError('report investigation source changed')
    execution=conn.execute('SELECT * FROM investigation_execution_revisions WHERE task_id=? AND revision=?',(task_id,snap['revision'])).fetchone()
    decision=InvestigationDecision.loads(execution['payload_json']).payload
    if (content_hash(decision)!=execution['payload_hash'] or decision['proposals']!=proposal or decision['plan']!=pending['plan'] or
        pending['reason']!=decision['plan']['stop_reason'] or execution['decision_id']!=snap['decision_id']):
        raise CheckpointError('pending snapshot plan mismatch')
    accepted=conn.execute('SELECT * FROM runtime_decisions WHERE task_id=? AND decision_id=?',(task_id,execution['decision_id'])).fetchone()
    if (not accepted or accepted['disposition']!='accepted' or accepted['kind']!='investigate' or accepted['attempt_id']!=rev['source_attempt_id'] or
        accepted['payload_json']!=execution['payload_json']):raise CheckpointError('report source is not an accepted investigation decision')
    result=conn.execute('SELECT * FROM runtime_results WHERE task_id=? AND result_id=? AND attempt_id=?',(task_id,rev['source_result_id'],rev['source_attempt_id'])).fetchone()
    if not result or content_hash(json.loads(result['result_json']))!=result['payload_hash']:raise CheckpointError('report model source missing or changed')
    call=CallResult.from_payload(json.loads(result['result_json']))
    if call.failure or InvestigationDecision.loads(call.response.text).payload!=decision:raise CheckpointError('report source decision mismatch')
    inv=conn.execute('SELECT context_version FROM runtime_invocations WHERE task_id=? AND attempt_id=?',(task_id,rev['source_attempt_id'])).fetchone()
    case=conn.execute('SELECT manifest_json FROM investigation_cases WHERE case_id=?',(policy['case_id'],)).fetchone()
    bundle=CaseBundle(json.loads(case[0]))
    if bundle.case_id!=policy['case_id']:raise CheckpointError('report case hash mismatch')
    tool=conn.execute('SELECT * FROM task_tool_policy WHERE task_id=?',(task_id,)).fetchone()
    checks={};refs=set()
    for claim in proposal['claims']:
        row,artifact=evidence(conn,task_id,inv[0],claim['evidence_id'],bundle)
        original(conn,task_id,project_id,claim['evidence_id'],bundle)
        validate_claim_scope(bundle.payload,claim,artifact)
        check=field_check(claim,row)
        stored=conn.execute('SELECT * FROM investigation_checks WHERE task_id=? AND revision=? AND claim_id=?',(task_id,snap['revision'],claim['claim_id'])).fetchone()
        if not stored or any(stored[k]!=getattr(check,k) for k in ('evidence_id','rule','result','semantic_status')):
            raise CheckpointError('report deterministic check mismatch')
        checks[claim['claim_id']]=check
        refs.add(claim['evidence_id'])
    for hypothesis in proposal['hypotheses']:
        for ref in hypothesis['support_refs']+hypothesis['counter_refs']:
            refs.add(ref);evidence(conn,task_id,inv[0],ref,bundle);original(conn,task_id,project_id,ref,bundle)
    expected_snapshot=dict(version='pending-investigation-report-v1',task_id=task_id,revision=policy['head_revision'],reason=decision['plan']['stop_reason'],
        proposals=proposal,plan=decision['plan'],checks=[dict(claim_id=k,result=v.result,rule=v.rule,semantic_status=v.semantic_status) for k,v in sorted(checks.items())],
        investigation_outcome='not_concluded',report_validated=False)
    if pending!=expected_snapshot:raise CheckpointError('pending snapshot is not an unreviewed source projection')
    citations={}
    for ref in sorted(refs):
        row,artifact=original(conn,task_id,project_id,ref,bundle)
        citations[ref]=dict(evidence_id=ref,project_id=project_id,snapshot_id=tool['snapshot_id'],source_path=row['source_path'],
            source_hash=row['source_hash'],view_hash=row['view_hash'],start_line=row['start_line'],end_line=row['end_line'],
            start_byte=row['start_byte'],end_byte=row['end_byte'],content=row['content'],origin=artifact['origin'])
    inp=json.loads(conn.execute('SELECT input_json FROM task_inputs WHERE task_id=?',(task_id,)).fetchone()[0])
    scope=dict(prompt=inp['prompt'],case_id=policy['case_id'],snapshot_id=tool['snapshot_id'],time_window=inp['time_window'])
    return dict(task=task,snapshot=dict(snap),pending=pending,proposal=proposal,scope=scope,checks=checks,citations=citations,
                context_version=inv[0],revision=policy['head_revision'])


def unresolved(source):
    result=list(source['pending']['plan']['missing_evidence'])
    for h in source['proposal']['hypotheses']:
        result.extend(h['unverified_premises']);result.append(h['next_validation'])
    for c in source['proposal']['conflicts']:result.append(c['reason'])
    if any(v.result!='pass' for v in source['checks'].values()):result.append('Some proposed fields failed extraction or remain unknown')
    result.append('Independent semantic and causal review has not been performed')
    return list(dict.fromkeys(result))


def conclusion_kind(source):
    if (source['pending']['reason']=='evidence_exhausted' or source['pending']['plan']['missing_evidence'] or
        any(h['unverified_premises'] for h in source['proposal']['hypotheses'])):return 'insufficient_evidence'
    return 'undetermined'
