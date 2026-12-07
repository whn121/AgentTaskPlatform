"""Transaction-local plan associations and recovery checks; no I/O or scheduling."""
import json

from ..domain.types import canonical_json,content_hash
from ..runtime.checkpoints import CheckpointError
from ..runtime.decisions import DecisionError
from ..tools.contracts import REGISTRY,ToolError
from .execution_contracts import EXECUTION,InvestigationDecision


def enabled(conn,task):
    return bool(conn.execute('SELECT 1 FROM investigation_execution WHERE task_id=?',(task,)).fetchone())


def action_identity(task,snapshot,action):
    return content_hash(dict(task=task,snapshot=snapshot,tool=action['tool_name'],version='readonly-v1',args=normalized_args(action)))


def normalized_args(action):
    args=dict(action['args'])
    args.setdefault('start_byte',0)
    if action['tool_name']=='query_logs':args.setdefault('start_line',1)
    return args


def validate_plan(conn,task_id,plan):
    policy=conn.execute('SELECT * FROM task_tool_policy WHERE task_id=?',(task_id,)).fetchone()
    snap=conn.execute('SELECT * FROM snapshots WHERE snapshot_id=?',(policy['snapshot_id'],)).fetchone()
    manifest=json.loads(snap['manifest_json'])
    if content_hash(manifest)!=snap['manifest_hash']:raise CheckpointError('snapshot changed')
    inp=json.loads(conn.execute('SELECT input_json FROM task_inputs WHERE task_id=?',(task_id,)).fetchone()[0])
    registry={r['action_key']:r for r in conn.execute('SELECT * FROM investigation_action_keys WHERE task_id=?',(task_id,))}
    actions={a['key']:a for a in plan['actions']}
    # Once an action has a durable dispatchable record, its complete definition
    # is locked, even before process launch. Only never-selected work may change.
    for key,row in registry.items():
        if key not in actions or canonical_json(actions[key])!=row['definition_json']:
            raise DecisionError('PLAN_EXECUTED_ACTION_CONFLICT')
    selected=[];aliases=[]
    for a in plan['actions']:
        try:REGISTRY.validate(a['tool_name'],a['args'],manifest['files'])
        except ToolError as exc:raise DecisionError(exc.code) from exc
        window=inp['time_window']
        if window is not None and a['tool_name']=='query_logs' and (a['args']['time_start']<window[0] or a['args']['time_end']>window[1]):
            raise DecisionError('TOOL_FORBIDDEN')
    seen=set()
    for key in plan['execute_keys']:
        a=actions[key]
        aid=action_identity(task_id,policy['snapshot_id'],a)
        for dep in a['depends_on']:
            dep_id=action_identity(task_id,policy['snapshot_id'],actions[dep])
            state=conn.execute('SELECT state FROM tool_actions WHERE task_id=? AND action_id=?',(task_id,dep_id)).fetchone()
            if not state or state[0]!='completed':raise DecisionError('PLAN_DEPENDENCY_NOT_COMPLETED')
        old=conn.execute('SELECT * FROM tool_actions WHERE task_id=? AND action_id=?',(task_id,aid)).fetchone()
        if old:
            if old['state']!='completed':raise DecisionError('PLAN_ACTION_ALREADY_PENDING_OR_FAILED')
            aliases.append((key,aid,a))
        elif aid not in seen:
            selected.append((key,aid,a))
        else:aliases.append((key,aid,a))
        seen.add(aid)
    if plan['stop_reason']=='verification_ready':
        for a in plan['actions']:
            aid=action_identity(task_id,policy['snapshot_id'],a)
            status=conn.execute('SELECT state FROM tool_actions WHERE task_id=? AND action_id=?',(task_id,aid)).fetchone()
            if not status or status[0]!='completed':raise DecisionError('PLAN_VERIFICATION_HAS_PENDING_WORK')
    return selected,aliases


def insert_plan(conn,task_id,decision_id,plan,selected,aliases):
    version=conn.execute('SELECT COALESCE(MAX(plan_version),0)+1 FROM plans WHERE task_id=?',(task_id,)).fetchone()[0]
    conn.execute('INSERT INTO plans VALUES(?,?,?,?,1)',(task_id,version,decision_id,canonical_json(plan)))
    if selected:
        conn.execute('INSERT INTO tool_batches VALUES(?,?,?,?)',(decision_id,task_id,version,'investigation'))
        for index,(key,aid,a) in enumerate(selected):
            frozen=dict(name=a['tool_name'],version='readonly-v1',args=normalized_args(a))
            conn.execute("INSERT INTO tool_actions(action_id,task_id,decision_id,action_index,tool_name,tool_version,args_json,request_hash,state) VALUES(?,?,?,?,?,?,?,?,'pending')",
                (aid,task_id,decision_id,index,a['tool_name'],'readonly-v1',canonical_json(frozen['args']),content_hash(frozen)))
    for key,aid,a in selected+aliases:
        old=conn.execute('SELECT * FROM investigation_action_keys WHERE task_id=? AND action_key=?',(task_id,key)).fetchone()
        if old and (old['action_id']!=aid or old['definition_json']!=canonical_json(a)):
            raise DecisionError('PLAN_EXECUTED_ACTION_CONFLICT')
        if not old:conn.execute('INSERT INTO investigation_action_keys VALUES(?,?,?,?)',(task_id,key,aid,canonical_json(a)))
    return version


def view(conn,task_id):
    rows=conn.execute('SELECT * FROM investigation_execution_revisions WHERE task_id=? ORDER BY revision DESC LIMIT 1',(task_id,)).fetchone()
    if not rows:return dict(version=EXECUTION,status='investigating',revision=0,decision_id=None,snapshot_hash=None)
    snapshot=conn.execute('SELECT * FROM investigation_report_snapshots WHERE task_id=?',(task_id,)).fetchone()
    return dict(version=EXECUTION,status='awaiting_report' if snapshot else 'investigating',revision=rows['revision'],
                decision_id=rows['decision_id'],snapshot_hash=snapshot['payload_hash'] if snapshot else None)


def feedback(conn,task_id):
    current=view(conn,task_id)
    # Opaque attempt-derived decision identity belongs to CP/Trace, not the
    # semantic prompt. Stable action IDs and investigation revisions suffice.
    current.pop('decision_id')
    current['actions']=[dict(action_key=r['action_key'],action_id=r['action_id'],state=r['state']) for r in conn.execute(
        'SELECT k.*,a.state,a.output_attempt_id FROM investigation_action_keys k JOIN tool_actions a ON a.task_id=k.task_id AND a.action_id=k.action_id '
        'WHERE k.task_id=? ORDER BY k.action_key',(task_id,))]
    current['field_checks']=[dict(r) for r in conn.execute('SELECT claim_id,evidence_id,rule,result,semantic_status FROM investigation_checks WHERE task_id=? AND revision=? ORDER BY claim_id',(task_id,current['revision']))]
    current['catalog']=[dict(path=p,kind=a['kind'],hash=a['hash']) for p,a in sorted(json.loads(conn.execute(
        'SELECT c.manifest_json FROM investigation_tasks t JOIN investigation_cases c USING(case_id) WHERE t.task_id=?',(task_id,)).fetchone()[0])['artifacts'].items())]
    return current


def validate_execution(conn,task_id):
    try:return _validate_execution(conn,task_id)
    except CheckpointError:raise
    except (ValueError,KeyError,TypeError,DecisionError) as exc:
        raise CheckpointError('invalid persisted investigation execution') from exc


def _validate_execution(conn,task_id):
    cfg=json.loads(conn.execute('SELECT body_json FROM runtime_configs WHERE task_id=?',(task_id,)).fetchone()[0])
    if cfg.get('investigation_execution')!=EXECUTION or not enabled(conn,task_id):raise CheckpointError('execution capability mismatch')
    rows=conn.execute('SELECT * FROM investigation_execution_revisions WHERE task_id=? ORDER BY revision',(task_id,)).fetchall()
    head=conn.execute('SELECT head_revision FROM investigation_tasks WHERE task_id=?',(task_id,)).fetchone()[0]
    if [r['revision'] for r in rows]!=list(range(1,head+1)):raise CheckpointError('broken execution revision chain')
    registry=conn.execute('SELECT * FROM investigation_action_keys WHERE task_id=?',(task_id,)).fetchall()
    locked={};first_selected={}
    policy=conn.execute('SELECT snapshot_id FROM task_tool_policy WHERE task_id=?',(task_id,)).fetchone()
    for r in rows:
        body=InvestigationDecision.loads(r['payload_json']).payload
        if content_hash(body)!=r['payload_hash'] or body['base_revision']!=r['revision']-1:raise CheckpointError('execution proposal identity mismatch')
        decision=conn.execute('SELECT * FROM runtime_decisions WHERE task_id=? AND decision_id=?',(task_id,r['decision_id'])).fetchone()
        rev=conn.execute('SELECT * FROM investigation_revisions WHERE task_id=? AND revision=?',(task_id,r['revision'])).fetchone()
        plan=conn.execute('SELECT * FROM plans WHERE task_id=? AND decision_id=?',(task_id,r['decision_id'])).fetchone()
        if (not decision or decision['disposition']!='accepted' or decision['kind']!='investigate' or decision['payload_json']!=r['payload_json'] or
            not rev or rev['source_attempt_id']!=decision['attempt_id'] or json.loads(rev['payload_json'])!=body['proposals'] or
            not plan or json.loads(plan['body_json'])!=body['plan']):raise CheckpointError('execution decision/revision/plan mismatch')
        definitions={a['key']:a for a in body['plan']['actions']}
        if any(k not in definitions or definitions[k]!=v for k,v in locked.items()):
            raise CheckpointError('executed plan history was rewritten')
        for identity in body['plan']['execute_keys']:
            locked[identity]=definitions[identity]
            aid=action_identity(task_id,policy['snapshot_id'],definitions[identity])
            first_selected.setdefault(aid,r['decision_id'])
    if {r['action_key'] for r in registry}!=set(locked):raise CheckpointError('missing executed action keys')
    for r in registry:
        a=json.loads(r['definition_json']);aid=action_identity(task_id,policy['snapshot_id'],a)
        tool=conn.execute('SELECT * FROM tool_actions WHERE task_id=? AND action_id=?',(task_id,aid)).fetchone()
        if r['action_id']!=aid or a['key']!=r['action_key'] or not tool or tool['tool_name']!=a['tool_name'] or json.loads(tool['args_json'])!=normalized_args(a):
            raise CheckpointError('stable action registry mismatch')
        if not any(a in json.loads(v['payload_json'])['plan']['actions'] for v in rows):raise CheckpointError('unbound action key')
        if a!=locked[r['action_key']] or tool['decision_id']!=first_selected[aid]:
            raise CheckpointError('action dispatched from the wrong accepted plan')
    actual_actions={r[0] for r in conn.execute('SELECT action_id FROM tool_actions WHERE task_id=?',(task_id,))}
    if actual_actions!=set(first_selected):raise CheckpointError('unbound tool actions in investigation')
    snapshot=conn.execute('SELECT * FROM investigation_report_snapshots WHERE task_id=?',(task_id,)).fetchone()
    if snapshot:
        payload=json.loads(snapshot['payload_json'])
        final=json.loads(rows[-1]['payload_json']) if rows else None
        checks=[dict(claim_id=r['claim_id'],result=r['result'],rule=r['rule'],semantic_status=r['semantic_status']) for r in conn.execute(
            'SELECT * FROM investigation_checks WHERE task_id=? AND revision=? ORDER BY claim_id',(task_id,head))]
        expected=dict(version='pending-investigation-report-v1',task_id=task_id,revision=head,reason=final['plan']['stop_reason'],
                      proposals=final['proposals'],plan=final['plan'],checks=checks,investigation_outcome='not_concluded',report_validated=False) if final else None
        if (not rows or snapshot['revision']!=head or snapshot['decision_id']!=rows[-1]['decision_id'] or
            content_hash(payload)!=snapshot['payload_hash'] or payload['revision']!=head or payload['reason']!=snapshot['reason'] or
            payload!=expected):raise CheckpointError('awaiting-report snapshot mismatch')
    elif rows and json.loads(rows[-1]['payload_json'])['plan']['stop_reason'] is not None:
        raise CheckpointError('stopping decision is missing its pending snapshot')
    return view(conn,task_id)
