"""Transaction-local foundation helpers. No filesystem, model, or tool execution."""
import json

from ..domain.errors import Conflict, InvalidInput
from ..domain.types import canonical_json, content_hash
from ..runtime.checkpoints import CheckpointError
from ..runtime.decisions import strict_json, DecisionError
from .case_bundle import CaseBundle, validate_scope
from .contracts import CheckResult, InvestigationProposal, PROTOCOL


def initialize(db, conn, task_id, bundle, command_id):
    if not bundle._source_verified:
        raise InvalidInput('case artifacts must be verified by explicit public manifest loading')
    manifest = bundle.payload
    snapshot = conn.execute('SELECT s.* FROM snapshots s JOIN task_tool_policy p USING(snapshot_id) WHERE p.task_id=?', (task_id,)).fetchone()
    if not snapshot or json.loads(snapshot['manifest_json'])['files'] != bundle.snapshot_entries:
        raise Conflict('case must match the entire authorized snapshot')
    old = conn.execute('SELECT manifest_json FROM investigation_cases WHERE case_id=?', (bundle.case_id,)).fetchone()
    encoded = canonical_json(manifest)
    if old and old[0] != encoded:
        raise Conflict('case identity changed')
    if not old:
        conn.execute('INSERT INTO investigation_cases VALUES(?,?,?)', (bundle.case_id, encoded, manifest['freeze_state']))
        for b in manifest['builds']:
            conn.execute('INSERT INTO case_builds VALUES(?,?,?,?)', (bundle.case_id, b['build_id'], b['source_hash'], b['availability']))
        for c in manifest['configs']:
            conn.execute('INSERT INTO case_configs VALUES(?,?,?,?)', (bundle.case_id, c['config_id'], c['path'], c['content_hash']))
        for r in manifest['runs']:
            conn.execute('INSERT INTO case_runs VALUES(?,?,?,?,?,?,?)', (bundle.case_id, r['run_id'], r['build_id'], r['config_id'], r['mode'], r['status'], canonical_json(r['parameters'])))
        for q in manifest['requests']:
            conn.execute('INSERT INTO case_requests VALUES(?,?,?,?,?)', (bundle.case_id, q['run_id'], q['request_id'], q['logical_request_key'], q['body_hash']))
        for t in manifest['time_observations']:
            conn.execute('INSERT INTO case_time_observations VALUES(?,?,?,?,?,?,?,?,?,?)',
                         (bundle.case_id, t['observation_id'], t['run_id'], t['request_id'], t['component'], t['event'], t['clock_domain'], t['value_us'], t['origin'], t['source_path']))
    empty = InvestigationProposal(dict(protocol=PROTOCOL, claims=[], hypotheses=[], conflicts=[]))
    payload_hash = content_hash(empty.payload)
    cp_revision = conn.execute('SELECT checkpoint_revision+1 FROM tasks WHERE task_id=?', (task_id,)).fetchone()[0]
    conn.execute('INSERT INTO investigation_tasks VALUES(?,?,?,?,?,?)', (task_id, bundle.case_id, PROTOCOL, 3, 0, payload_hash))
    conn.execute('INSERT INTO investigation_revisions VALUES(?,0,NULL,NULL,NULL,?,?,?,?,?)',
                 (task_id, empty.dumps(), payload_hash, cp_revision, command_id, db.clock.now().utc_us))


def head(conn, task_id):
    policy = conn.execute('SELECT * FROM investigation_tasks WHERE task_id=?', (task_id,)).fetchone()
    if not policy:
        raise CheckpointError('investigation policy missing')
    return dict(protocol=policy['protocol'], case_id=policy['case_id'],
                revision=policy['head_revision'], payload_hash=policy['head_hash'])


def evidence(conn, task_id, context_version, ref, bundle):
    row = conn.execute('SELECT e.* FROM evidence e JOIN task_evidence a USING(evidence_id) '
        'JOIN context_evidence c ON c.task_id=a.task_id AND c.evidence_id=e.evidence_id '
        'JOIN task_tool_policy p ON p.task_id=a.task_id AND p.project_id=e.project_id AND p.snapshot_id=e.snapshot_id '
        'WHERE a.task_id=? AND c.context_version=? AND e.evidence_id=? AND c.view_hash=e.view_hash',
        (task_id, context_version, ref)).fetchone()
    if not row or content_hash(json.loads(row['payload_json'])) != ref:
        raise InvalidInput('evidence is not acquired and visible to the source model result')
    payload = json.loads(row['payload_json'])
    for field in ('project_id', 'snapshot_id', 'policy_version', 'source_hash', 'view_hash', 'content', 'start_line', 'end_line', 'start_byte', 'end_byte', 'source_kind'):
        if row[field] != payload[field]:
            raise CheckpointError('evidence columns disagree with immutable payload')
    if row['source_path'] != payload['path']:
        raise CheckpointError('evidence path mismatch')
    import hashlib
    if hashlib.sha256(row['content'].encode()).hexdigest() != row['view_hash']:
        raise CheckpointError('evidence content hash mismatch')
    artifact = bundle.payload['artifacts'].get(row['source_path'])
    if not artifact or artifact['hash'] != row['source_hash'] or artifact['kind'] != row['source_kind']:
        raise InvalidInput('evidence not part of frozen case artifacts')
    return row, artifact


def field_check(proposal, row):
    """Exact scalar extraction only. The prose claim is NOT semantically reviewed."""
    try:
        value = strict_json(row['content'], max_bytes=8192, max_depth=8, max_nodes=2048)
        for part in proposal['pointer'].split('/')[1:]:
            part = part.replace('~1', '/').replace('~0', '~')
            if type(value) is dict:
                value = value[part]
            elif type(value) is list and part.isascii() and part.isdigit() and (part == '0' or not part.startswith('0')):
                value = value[int(part)]
            else:
                raise KeyError()
        result = 'pass' if type(value) is type(proposal['value']) and value == proposal['value'] else 'fail'
    except (DecisionError, KeyError, IndexError, ValueError):
        result = 'unknown'
    return CheckResult(proposal['claim_id'], proposal['evidence_id'], result)


def validate_claim_scope(manifest, claim, artifact):
    validate_scope(manifest, claim['scope'])
    for key, value in artifact['scope'].items():
        if value is not None and claim['scope'][key] != value:
            raise InvalidInput('claim scope conflicts with source association')


def preserve(previous, candidate):
    # Full revisions must not hide previously recorded counterevidence or claims.
    for name, identity in (('claims', 'claim_id'), ('hypotheses', 'hypothesis_id'), ('conflicts', 'conflict_id')):
        new = {v[identity]: v for v in candidate[name]}
        for old in previous[name]:
            current = new.get(old[identity])
            if current is None:
                raise Conflict('investigation history cannot be silently dropped')
            if name != 'hypotheses' and current != old:
                raise Conflict('proposal identity is immutable')
            if name == 'hypotheses':
                for field in ('support_refs', 'counter_refs', 'unverified_premises'):
                    if not set(old[field]) <= set(current[field]):
                        raise Conflict('premise or counterevidence cannot be silently removed')
                if current['text'] != old['text']:
                    raise Conflict('hypothesis identity is immutable')


def persist_proposal(conn, task_id, revision, proposal, bundle, context_version, *, checks=None):
    manifest = bundle.payload
    for claim in proposal['claims']:
        row, artifact = evidence(conn, task_id, context_version, claim['evidence_id'], bundle)
        validate_claim_scope(manifest, claim, artifact)
        check = checks[claim['claim_id']] if checks is not None else field_check(claim, row)
        s = claim['scope']
        conn.execute("INSERT INTO investigation_claims VALUES(?,?,?,'proposed','not_reviewed',?,?,?,?,?,?,?,?)",
                     (task_id, revision, claim['claim_id'], claim['evidence_id'], artifact['origin'], bundle.case_id,
                      s['build_id'], s['config_id'], s['run_id'], s['request_id'], canonical_json(claim)))
        conn.execute('INSERT INTO investigation_checks VALUES(?,?,?,?,?,?,?)',
                     (task_id, revision, check.claim_id, check.evidence_id, check.rule, check.result, check.semantic_status))
    for hypothesis in proposal['hypotheses']:
        # Support/refutation assessment is deliberately not implemented in this stage.
        conn.execute("INSERT INTO investigation_hypotheses VALUES(?,?,?,'proposed','not_reviewed',?,?,?)",
                     (task_id, revision, hypothesis['hypothesis_id'], canonical_json(hypothesis['unverified_premises']),
                      hypothesis['next_validation'], canonical_json(hypothesis)))
        for field, role in (('support_refs', 'support'), ('counter_refs', 'counter')):
            for ref in hypothesis[field]:
                evidence(conn, task_id, context_version, ref, bundle)
                conn.execute('INSERT INTO investigation_hypothesis_evidence VALUES(?,?,?,?,?)',
                             (task_id, revision, hypothesis['hypothesis_id'], role, ref))
    for conflict in proposal['conflicts']:
        conn.execute("INSERT INTO investigation_conflicts VALUES(?,?,?,'candidate','not_reviewed',?)",
                     (task_id, revision, conflict['conflict_id'], canonical_json(conflict)))
        for claim_id in conflict['claim_ids']:
            conn.execute('INSERT INTO investigation_conflict_claims VALUES(?,?,?,?)', (task_id, revision, conflict['conflict_id'], claim_id))


def validate_state(conn, task_id):
    """Fail closed on version/hash/normalized-record disagreement during recovery."""
    h = head(conn, task_id)
    case = conn.execute('SELECT * FROM investigation_cases WHERE case_id=?', (h['case_id'],)).fetchone()
    if not case:
        raise CheckpointError('missing case')
    try:
        bundle = CaseBundle(json.loads(case['manifest_json']))
        if bundle.case_id != h['case_id'] or bundle.payload['freeze_state'] != case['freeze_state']:
            raise CheckpointError('case hash mismatch')
        manifest = bundle.payload
        associations = (
            ('case_builds', ('build_id','source_hash','availability'), manifest['builds']),
            ('case_configs', ('config_id','source_path','content_hash'),
             [dict(config_id=c['config_id'],source_path=c['path'],content_hash=c['content_hash']) for c in manifest['configs']]),
            ('case_runs', ('run_id','build_id','config_id','mode','status','parameters_json'),
             [dict(**{k:v for k,v in r.items() if k!='parameters'},parameters_json=canonical_json(r['parameters'])) for r in manifest['runs']]),
            ('case_requests', ('run_id','request_id','logical_request_key','body_hash'), manifest['requests']),
            ('case_time_observations', ('observation_id','run_id','request_id','component','event','clock_domain','value_us','origin','source_path'), manifest['time_observations']),
        )
        for table, columns, expected in associations:
            actual = [tuple(r) for r in conn.execute(f"SELECT {','.join(columns)} FROM {table} WHERE case_id=?", (h['case_id'],))]
            desired = [tuple(item[c] for c in columns) for item in expected]
            if sorted(actual, key=canonical_json) != sorted(desired, key=canonical_json):
                raise CheckpointError('case association records disagree with manifest')
        rows = conn.execute('SELECT * FROM investigation_revisions WHERE task_id=? ORDER BY revision', (task_id,)).fetchall()
        if [r['revision'] for r in rows] != list(range(h['revision'] + 1)):
            raise CheckpointError('broken investigation revision chain')
        previous = None
        for r in rows:
            proposal = InvestigationProposal.loads(r['payload_json']).payload
            if content_hash(proposal) != r['payload_hash']:
                raise CheckpointError('investigation revision hash mismatch')
            if r['parent_revision'] != (r['revision'] - 1 if r['revision'] else None):
                raise CheckpointError('investigation parent mismatch')
            cp = conn.execute('SELECT payload_json FROM checkpoints WHERE task_id=? AND revision=?', (task_id, r['checkpoint_revision'])).fetchone()
            if not cp:
                raise CheckpointError('investigation checkpoint missing')
            bound = json.loads(cp[0])
            if bound.get('schema_version') != 3 or bound.get('investigation') != dict(h,revision=r['revision'],payload_hash=r['payload_hash']):
                raise CheckpointError('investigation revision checkpoint mismatch')
            if not r['revision'] and any(proposal[name] for name in ('claims','hypotheses','conflicts')):
                raise CheckpointError('initial investigation state must be empty')
            if previous is not None:
                preserve(previous, proposal)
            previous = proposal
            for name, table, identity in (('claims', 'investigation_claims', 'claim_id'),
                                         ('hypotheses', 'investigation_hypotheses', 'hypothesis_id'),
                                         ('conflicts', 'investigation_conflicts', 'conflict_id')):
                records = conn.execute(f'SELECT * FROM {table} WHERE task_id=? AND revision=? ORDER BY {identity}', (task_id, r['revision'])).fetchall()
                if [json.loads(v['payload_json']) for v in records] != sorted(proposal[name], key=lambda v: v[identity]):
                    raise CheckpointError('investigation normalized records mismatch')
                if any(v['semantic_status'] != 'not_reviewed' or v['state'] != ('candidate' if name == 'conflicts' else 'proposed') for v in records):
                    raise CheckpointError('unsupported assessment state')
            if r['revision']:
                result = conn.execute('SELECT * FROM runtime_results WHERE task_id=? AND result_id=? AND attempt_id=?',
                                      (task_id, r['source_result_id'], r['source_attempt_id'])).fetchone()
                from ..models.contracts import CallResult
                if not result or content_hash(json.loads(result['result_json'])) != result['payload_hash']:
                    raise CheckpointError('investigation source result missing or corrupt')
                call = CallResult.from_payload(json.loads(result['result_json']))
                from .execution_contracts import source_proposal
                execution=conn.execute('SELECT 1 FROM investigation_execution WHERE task_id=?',(task_id,)).fetchone() is not None
                if call.failure or source_proposal(call.response.text,execution=execution) != proposal:
                    raise CheckpointError('investigation source proposal mismatch')
                inv = conn.execute('SELECT context_version FROM runtime_invocations WHERE task_id=? AND attempt_id=?', (task_id,r['source_attempt_id'])).fetchone()
                expected_checks = []
                for claim in proposal['claims']:
                    source, artifact = evidence(conn,task_id,inv[0],claim['evidence_id'],bundle)
                    validate_claim_scope(manifest,claim,artifact)
                    check = field_check(claim,source)
                    expected_checks.append((check.claim_id,check.evidence_id,check.rule,check.result,check.semantic_status))
                    stored = conn.execute('SELECT * FROM investigation_claims WHERE task_id=? AND revision=? AND claim_id=?', (task_id,r['revision'],claim['claim_id'])).fetchone()
                    if stored['source_origin'] != artifact['origin'] or stored['case_id'] != bundle.case_id or any(stored[k]!=v for k,v in claim['scope'].items()):
                        raise CheckpointError('claim scope/origin columns disagree')
                actual_checks = [tuple(v) for v in conn.execute('SELECT claim_id,evidence_id,rule,result,semantic_status FROM investigation_checks WHERE task_id=? AND revision=? ORDER BY claim_id', (task_id,r['revision']))]
                if actual_checks != sorted(expected_checks):
                    raise CheckpointError('deterministic checks missing or changed')
                expected_links = []
                for hyp in proposal['hypotheses']:
                    stored = conn.execute('SELECT * FROM investigation_hypotheses WHERE task_id=? AND revision=? AND hypothesis_id=?', (task_id,r['revision'],hyp['hypothesis_id'])).fetchone()
                    if json.loads(stored['unverified_premises_json'])!=hyp['unverified_premises'] or stored['next_validation']!=hyp['next_validation']:
                        raise CheckpointError('hypothesis premise/check fields disagree')
                    for field,role in (('support_refs','support'),('counter_refs','counter')):
                        for ref in hyp[field]:
                            evidence(conn,task_id,inv[0],ref,bundle)
                            expected_links.append((hyp['hypothesis_id'],role,ref))
                actual_links = [tuple(v) for v in conn.execute('SELECT hypothesis_id,role,evidence_id FROM investigation_hypothesis_evidence WHERE task_id=? AND revision=? ORDER BY hypothesis_id,role,evidence_id', (task_id,r['revision']))]
                if actual_links != sorted(expected_links):
                    raise CheckpointError('hypothesis evidence links disagree')
                actual_links = [tuple(v) for v in conn.execute('SELECT conflict_id,claim_id FROM investigation_conflict_claims WHERE task_id=? AND revision=? ORDER BY conflict_id,claim_id', (task_id,r['revision']))]
                expected_links = sorted((c['conflict_id'],i) for c in proposal['conflicts'] for i in c['claim_ids'])
                if actual_links != expected_links:
                    raise CheckpointError('conflict claim links disagree')
        if not rows or rows[-1]['payload_hash'] != h['payload_hash']:
            raise CheckpointError('investigation head hash mismatch')
        return h
    except (InvalidInput, Conflict, ValueError, TypeError, KeyError, IndexError) as exc:
        raise CheckpointError('invalid persisted investigation state') from exc
