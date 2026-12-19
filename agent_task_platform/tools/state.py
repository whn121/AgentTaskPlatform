"""Transaction-local action/visibility invariants. No file or process I/O."""
import json
from ..domain.types import canonical_json, content_hash
from ..runtime.checkpoints import CheckpointError
from .contracts import REGISTRY, ToolError


def enabled(conn, task):
    return conn.execute('SELECT * FROM task_tool_policy WHERE task_id=?', (task,)).fetchone()


def action_cursor(conn, task, decision_id):
    rows = conn.execute('SELECT * FROM tool_actions WHERE task_id=? AND decision_id=? ORDER BY action_index',
                        (task, decision_id)).fetchall()
    if not rows:
        return dict(decision_id=None, next_index=None, pending_ids=[])
    pending = [r['action_id'] for r in rows if r['state'] != 'completed']
    index = next((r['action_index'] for r in rows if r['state'] != 'completed'), len(rows))
    return dict(decision_id=decision_id, next_index=index, pending_ids=pending)


def validate_batch(conn, task, body):
    from ..runtime.decisions import DecisionError
    policy = enabled(conn, task)
    snap = conn.execute('SELECT * FROM snapshots WHERE snapshot_id=?', (policy['snapshot_id'],)).fetchone()
    manifest = json.loads(snap['manifest_json'])
    if content_hash(manifest) != snap['manifest_hash']:
        raise DecisionError('SOURCE_CHANGED')
    latest = conn.execute('SELECT * FROM plans WHERE task_id=? ORDER BY plan_version DESC LIMIT 1', (task,)).fetchone()
    if not latest or body['plan_version'] != latest['plan_version']:
        raise DecisionError('INVALID_DECISION')
    steps = {s['label']: s for s in json.loads(latest['body_json'])['body']['steps']}
    step = steps.get(body['step_label'])
    if not step:
        raise DecisionError('INVALID_DECISION')
    completed = {r[0] for r in conn.execute("SELECT b.step_label FROM tool_batches b WHERE b.task_id=? AND b.plan_version=? "
        "AND NOT EXISTS(SELECT 1 FROM tool_actions a WHERE a.decision_id=b.decision_id AND a.state!='completed')", (task, latest['plan_version']))}
    if body['step_label'] in completed or not set(step['depends_on']) <= completed:
        raise DecisionError('INVALID_DECISION')
    task_input = json.loads(conn.execute('SELECT input_json FROM task_inputs WHERE task_id=?', (task,)).fetchone()[0])
    window = task_input['time_window']
    try:
        for action in body['actions']:
            if action['tool_name'] not in step['proposed_tools']:
                raise DecisionError('TOOL_FORBIDDEN')
            REGISTRY.validate(action['tool_name'], action['args'], manifest['files'])
            if window is not None and action['tool_name'] == 'query_logs':
                args = action['args']
                if args['time_start'] < window[0] or args['time_end'] > window[1]:
                    raise DecisionError('TOOL_FORBIDDEN')
    except ToolError as exc:
        raise DecisionError(exc.code) from exc


def insert_actions(conn, task, decision_id, body):
    conn.execute('INSERT INTO tool_batches VALUES(?,?,?,?)', (decision_id, task, body['plan_version'], body['step_label']))
    for index, action in enumerate(body['actions']):
        action_id = content_hash({'decision': decision_id, 'index': index})
        frozen = {'name': action['tool_name'], 'version': 'readonly-v1', 'args': action['args']}
        conn.execute("INSERT INTO tool_actions(action_id,task_id,decision_id,action_index,tool_name,tool_version,args_json,request_hash,state) "
                     "VALUES(?,?,?,?,?,?,?,?,'pending')", (action_id, task, decision_id, index, action['tool_name'],
                         'readonly-v1', canonical_json(action['args']), content_hash(frozen)))


def visibility(conn, task):
    rows = conn.execute('SELECT e.payload_json FROM task_evidence t JOIN evidence e USING(evidence_id) WHERE t.task_id=? ORDER BY t.evidence_id', (task,)).fetchall()
    return [dict(evidence_id=content_hash(json.loads(r[0])), **json.loads(r[0])) for r in rows]


def bind_visibility(conn, task, version, request):
    # Opt-in CP-v3 packets bind immutable orchestrated projections; legacy inputs
    # retain the exact-all-excerpts invariant, including old CP-v3 fixtures.
    from ..investigation.context_repository import packet, bind
    if packet(request) is not None:
        if not bind(conn, task, version, request):
            raise CheckpointError('evidence context binding failed')
        return
    # Exactly the immutable excerpts included in THIS serialized request. Merely
    # knowing an evidence ID never establishes acquisition or model visibility.
    from .context import parse_views, diagnostic_views, numbered_views
    from ..diagnostics.report_numbers import EVIDENCE_FORMAT
    supplied = parse_views(request)
    if supplied is None:
        raise CheckpointError('tool context did not include exact acquired excerpts')
    expected = visibility(conn, task)
    data = json.loads(request['messages'][1]['content'])
    comparison = expected
    if data.get('evidence_format') in ('diagnostic-excerpt-v1', EVIDENCE_FORMAT):
        from ..diagnostics.scope import load_incident
        cfg = conn.execute('SELECT body_json FROM runtime_configs WHERE task_id=?', (task,)).fetchone()
        if not cfg or json.loads(cfg[0]).get('diagnostic_protocol') != 'diagnostic-replay-v1':
            raise CheckpointError('diagnostic projection requires frozen capability')
        incident = load_incident(conn, task)
        if data.get('incident_scope') != incident:
            raise CheckpointError('diagnostic incident context changed')
        comparison = diagnostic_views(expected, incident)
        if data.get('evidence_format') == EVIDENCE_FORMAT:
            if request.get('decision_schema') != 'diagnostic-report':
                raise CheckpointError('numbered evidence requires the report stage')
            comparison = numbered_views(task, comparison)
    if supplied != comparison:
        raise CheckpointError('tool context did not include exact acquired excerpts')
    for item in expected:
        conn.execute('INSERT INTO context_evidence VALUES(?,?,?,?,?)',
            (task, version, item['evidence_id'], 'full_excerpt', item['view_hash']))


def validate_report_refs(conn, task, version, body):
    from ..runtime.decisions import DecisionError
    refs = []
    for fact in body['observed_facts']:
        refs.extend(fact['evidence_refs'])
    for hypothesis in body['hypotheses']:
        refs.extend(hypothesis['support_refs'] + hypothesis['counter_refs'])
    for ref in refs:
        row = conn.execute('SELECT e.* FROM context_evidence c JOIN evidence e USING(evidence_id) '
            'JOIN task_evidence t ON t.task_id=c.task_id AND t.evidence_id=c.evidence_id '
            'JOIN task_tool_policy p ON p.task_id=c.task_id AND p.project_id=e.project_id AND p.snapshot_id=e.snapshot_id '
            'WHERE c.task_id=? AND c.context_version=? AND c.evidence_id=? AND c.view_hash=e.view_hash', (task, version, ref)).fetchone()
        if not row or content_hash(json.loads(row['payload_json'])) != ref:
            raise DecisionError('REPORT_VALIDATION_FAILED')
    return refs
