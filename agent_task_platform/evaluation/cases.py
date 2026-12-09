"""Ten executable deterministic fault mechanisms, each with a missing-proof variant.

No service or tool subprocess is started. These are local discrete simulations,
not measurements of a production system and not ground truth for real events.
"""
from dataclasses import dataclass
import json
from pathlib import Path

from ..domain.types import canonical_json


@dataclass(frozen=True)
class Case:
    name: str
    cause: str
    variable: str
    baseline: object
    intervention: object
    background: str


CASES = (
    Case('service_unavailable', 'listener_disabled', 'listener', False, True, 'Requests cannot reach the service listener.'),
    Case('error_rate', 'schema_revision_mismatch', 'schema_revision', 1, 2, 'A request schema rollout causes validation failures.'),
    Case('latency', 'deadline_below_processing_time', 'deadline_ms', 5, 50, 'Processing exceeds the configured read deadline.'),
    Case('database', 'connection_pool_exhausted', 'pool_size', 2, 20, 'Concurrent requests exhaust the database connection pool.'),
    Case('cache', 'stale_cache_generation', 'cache_generation', 1, 2, 'Cached records use an obsolete schema generation.'),
    Case('dependency', 'dependency_unavailable', 'upstream_status', 503, 200, 'An upstream returns errors while the local service is healthy.'),
    Case('resource', 'memory_limit_exceeded', 'memory_limit_mb', 64, 256, 'Per-request memory demand exceeds an instance limit.'),
    Case('deployment', 'route_removed_by_revision', 'revision', 'bad', 'stable', 'A deployment removes a required route.'),
    Case('trace', 'excessive_sequential_fanout', 'fanout', 40, 2, 'Sequential dependent spans amplify latency.'),
    Case('combined', 'pool_under_cache_miss_load', 'pool_size', 2, 20, 'Cache misses expose an undersized connection pool; both conditions matter.'),
)


def simulate(case, value, trial):
    """Mechanisms differ; changing a case's display name does not change truth."""
    if case.name == 'service_unavailable':
        failed = not value
    elif case.name == 'error_rate':
        failed = value != 2
    elif case.name == 'latency':
        failed = 20 + trial % 5 > value
    elif case.name == 'database':
        failed = value < 10 + trial % 3
    elif case.name == 'cache':
        failed = value < 2
    elif case.name == 'dependency':
        failed = value >= 500
    elif case.name == 'resource':
        failed = value < 128 + trial % 8
    elif case.name == 'deployment':
        failed = value == 'bad'
    elif case.name == 'trace':
        failed = value * 10 > 100
    elif case.name == 'combined':
        cache_miss = True  # Held constant in intervention and control.
        failed = cache_miss and value < 10
    else:
        raise ValueError('unknown simulation mechanism')
    return dict(failed=bool(failed), duration_us=1_000_000 if failed else 10_000)


def generate(case, root, *, missing=False):
    root = Path(root)
    public = root / 'public'
    files = {}
    n = 20
    base = [simulate(case, case.baseline, i) for i in range(n)]
    changed = [simulate(case, case.intervention, i) for i in range(n)]
    control = [simulate(case, case.baseline, i) for i in range(n)]
    now = 1_800_000_000_000_000
    def write(path, kind, record):
        target = public / path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(canonical_json(record) + '\n')
        files[path] = kind
    shared = dict(timestamp_us=now, service='sample', source='local-discrete-simulation')
    write('logs/service.jsonl', 'log', dict(timestamp_us=now, request_id='r1',
        message='ERROR request failed in local replay', status=503))
    write('observations/metrics.jsonl', 'experiment', dict(shared, kind='metric',
        metric='request_error_ratio', value=sum(v['failed'] for v in base) * 1_000_000 // n, unit='ppm'))
    write('observations/traces.jsonl', 'experiment', dict(shared, kind='trace', trace_id='r1',
        span='dependency' if case.name in ('dependency', 'trace') else 'request', duration_us=base[0]['duration_us']))
    write('observations/deployments.jsonl', 'experiment', dict(shared, kind='deployment', revision='candidate',
        changes=[case.variable], rollout_status='observed_change_not_causality'))
    write('observations/service.jsonl', 'experiment', dict(shared, kind='service', instances=2,
        unrelated_background='health checks are independent of application request success'))
    if not missing:
        write('observations/replay.jsonl', 'experiment', dict(shared, kind='verification',
            method='paired_controlled_replay', cause_id=case.cause, experiment_id=case.name + '-paired-20',
            changed_variable=case.variable, trials=n, baseline_failures=sum(v['failed'] for v in base),
            intervention_failures=sum(v['failed'] for v in changed), control_failures=sum(v['failed'] for v in control),
            other_fields_equal=True, origin='local_simulation'))
    # Private evaluation truth is outside the public root and snapshot manifest.
    answer = dict(case=case.name, cause_id=case.cause, expected_outcome='insufficient_evidence' if missing else 'root_cause_supported',
        support=['request failures', 'changed-variable replay'], counter=['unchanged control still fails', 'unrelated health signal'],
        boundary='No repair executed; local synthetic mechanism only.', missing_proof=missing,
        valid_experiments=[] if missing else [case.name + '-paired-20'], counter_experiments=[])
    (root / 'scoring.json').write_text(json.dumps(answer, indent=2) + '\n')
    return dict(public=public, files=files, answer=answer, incident=case.background,
                time_window=(now - 1_000_000, now + 1_000_000))


HARD_VARIANTS = ('other_service', 'outside_window', 'distractor', 'conflicting',
                 'hypothesis_mismatch', 'partial_proof', 'unknown_scope', 'ambiguous')


def generate_hard(variant, root):
    """Private expectations are fixture-authored, never chosen by the policy."""
    if variant not in HARD_VARIANTS:
        raise ValueError('unknown difficult case')
    value = generate(CASES[0], root)
    path = value['public'] / 'observations/replay.jsonl'
    proof = json.loads(path.read_text())
    other = dict(proof, experiment_id='distractor', service='other-service', cause_id='unrelated-cause')
    records = [proof]
    expected = 'insufficient_evidence'
    valid = []
    if variant == 'other_service':
        records = [dict(proof, service='other-service')]
    elif variant == 'outside_window':
        records = [dict(proof, timestamp_us=value['time_window'][0]-1)]
    elif variant == 'distractor':
        records = [other, proof]
        expected, valid = 'root_cause_supported', [proof['experiment_id']]
    elif variant == 'conflicting':
        records += [dict(proof, experiment_id='counter-replay', intervention_failures=20, role='counter')]
    elif variant == 'hypothesis_mismatch':
        # The source itself records that the intervention tested another cause.
        records = [dict(proof, tested_cause_id='unrelated-cause')]
    elif variant == 'partial_proof':
        records = [{key: item for key, item in proof.items() if key != 'changed_variable'}]
    elif variant == 'unknown_scope':
        records = [dict(proof, service=None, identity_status='unknown')]
    elif variant == 'ambiguous':
        records += [dict(proof, cause_id='alternative-cause', experiment_id='alternative-replay')]
    path.write_text(''.join(canonical_json(record) + '\n' for record in records))
    value['incident_scope'] = {'service': 'sample'}
    value['answer'].update(expected_outcome=expected, missing_proof=expected != 'root_cause_supported',
        valid_experiments=valid, counter_experiments=['counter-replay'] if variant == 'conflicting' else [],
        reason=variant)
    value['variant'] = variant
    (Path(root) / 'scoring.json').write_text(json.dumps(value['answer'], indent=2) + '\n')
    return value
