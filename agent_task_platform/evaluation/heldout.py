"""Real configured provider runner; private answers never enter model inputs.

Independent operators supply the heldout manifest and source snapshot. This
runner cannot attest training contamination or the truth of reference answers.
"""
import argparse
import asyncio
import json
import math
from pathlib import Path
import time

from ..domain.errors import InvalidInput
from ..product.config import ProductConfig, local_path, read_config
from ..product.host import ProductHost
from .scoring import judge

SCENARIOS = {'single_cause', 'similar_candidates', 'conflict', 'missing_evidence',
             'cross_service', 'wrong_window', 'source_failure', 'unknown'}


def load_cases(path, config):
    path = local_path(path)
    manifest = read_config(path)
    if (set(manifest) != {'version', 'provenance', 'tuning_case_ids', 'cases'} or
            manifest['version'] != 'heldout-v1' or not manifest['provenance'] or
            type(manifest['tuning_case_ids']) is not list or type(manifest['cases']) is not list):
        raise InvalidInput('invalid heldout manifest')
    snapshots = {item.alias: item for item in config.snapshots}
    if any(path == s.source_root or s.source_root in path.parents for s in config.snapshots):
        raise InvalidInput('private manifest must be outside public source roots')
    ids, scenarios = set(), set()
    for case in manifest['cases']:
        if set(case) != {'id', 'scenario', 'snapshot', 'incident', 'time_window', 'incident_scope',
                         'scope_sources', 'answer'}:
            raise InvalidInput('invalid heldout case')
        if case['id'] in ids or case['id'] in manifest['tuning_case_ids']:
            raise InvalidInput('heldout/tuning overlap')
        ids.add(case['id']); scenarios.add(case['scenario'])
        snap = snapshots[case['snapshot']]
        if path == snap.source_root or snap.source_root in path.parents:
            raise InvalidInput('private manifest must be outside public source roots')
        case['public'], case['files'] = snap.source_root, snap.files
        # Validate only the private reference shape; scoring remains independent
        # of production validators. No answer is included in submit().
        if set(case['answer']) - {'cause_id', 'expected_outcome', 'valid_experiments', 'counter_experiments', 'reason'}:
            raise InvalidInput('invalid private answer')
        if case['answer']['expected_outcome'] not in ('root_cause_supported', 'insufficient_evidence'):
            raise InvalidInput('invalid expected outcome')
    if not SCENARIOS <= scenarios:
        raise InvalidInput('all eight heldout scenarios required')
    return manifest


def aggregate(rows):
    def ratio(a, b):
        return a / b if b else None
    n = len(rows)
    unknown = [r for r in rows if r['expected'] == 'insufficient_evidence']
    positive = [r for r in rows if r['expected'] == 'root_cause_supported']
    times = sorted(r['elapsed_seconds'] for r in rows)
    def average_known(key):
        values = [r[key] for r in rows]
        return sum(values)/n if n and all(v is not None for v in values) else None
    calls = sum(r['model_calls'] for r in rows)
    return dict(samples=n, statistically_stable=False,
        root_accuracy=ratio(sum(r['score']['correct'] for r in positive), len(positive)),
        citation_correctness=ratio(sum(r['score']['traceable'] for r in rows), sum(r['score']['cited'] for r in rows)),
        citation_meaning='Byte/source traceability; semantic reference correctness requires independent review.',
        evidence_sufficiency=ratio(sum(r['score']['evidence_sufficient'] for r in rows), n),
        wrong_conclusion_rate=ratio(sum(bool(r['score']['wrong_roots']) for r in rows), n),
        unknown_false_certainty=ratio(sum(bool(r['predicted_roots']) for r in unknown), len(unknown)),
        false_positive_rate=ratio(sum(bool(r['predicted_roots']) for r in unknown), len(unknown)),
        false_negative_rate=ratio(sum(not r['score']['correct'] for r in positive), len(positive)),
        completion_rate=ratio(sum(r['state'] == 'completed' for r in rows), n),
        elapsed_mean_seconds=sum(times)/n if n else None,
        elapsed_p95_seconds=times[math.ceil(n*.95)-1] if n else None,
        tokens_mean=average_known('tokens'), cost_mean_nano_usd=average_known('cost_nano_usd'),
        model_failure_rate=ratio(sum(r['model_failures'] for r in rows), calls),
        model_calls=calls, additional_attempts=sum(r['additional_attempts'] for r in rows))


async def investigate(host, manifest, output):
    rows = []
    try:
        await host.start()
        for index, case in enumerate(manifest['cases']):
            begin = time.monotonic()
            snap = next(s for s in host.config.snapshots if s.alias == case['snapshot'])
            receipt = await host.submit(project_id=snap.project_id, snapshot=snap.alias,
                incident=case['incident'], idempotency_key='heldout:' + case['id'],
                time_window=case['time_window'], incident_scope=case['incident_scope'])
            async with asyncio.timeout(210):
                while True:
                    view = await host.view(receipt['task_id'], snap.project_id)
                    if view['execution_status'] not in ('queued', 'running'):
                        break
                    await asyncio.sleep(.1)
            # Save the original accepted report, evidence, errors, usage and
            # event times before independent scoring, including failed runs.
            (output / f'{index:03d}-view.json').write_text(json.dumps(view, ensure_ascii=False, indent=2)+'\n')
            score = judge(view, case)
            body = view['report']['body']['body'] if view['report'] else {}
            usage = [json.loads(m['provider_usage_json']) if m['provider_usage_json'] else {} for m in view['models']]
            tokens = sum(u['input_tokens']+u['output_tokens'] for u in usage) if usage and all(
                u.get('input_tokens') is not None and u.get('output_tokens') is not None for u in usage) else None
            costs = [b for b in view['budget'] if b['resource'] == 'cost_nano_usd']
            row = dict(case_id=case['id'], scenario=case['scenario'], state=view['execution_status'],
                expected=case['answer']['expected_outcome'], score=score,
                predicted_roots=[r['cause_id'] for r in body.get('supported_root_causes', [])],
                elapsed_seconds=time.monotonic()-begin, tokens=tokens,
                cost_nano_usd=costs[0]['settled_amount'] if host.config.prices and tokens is not None and costs and not costs[0]['outstanding_reserved'] else None,
                model_calls=len(view['models']), model_failures=sum(bool(m['error_code']) for m in view['models']),
                additional_attempts=sum(m['attempt_no'] > 1 for m in view['models']), view=f'{index:03d}-view.json')
            rows.append(row)
            (output / 'results.json').write_text(json.dumps(rows, ensure_ascii=False, indent=2)+'\n')
    finally:
        await host.close()
    return rows


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--config', required=True)
    parser.add_argument('--manifest', required=True)
    parser.add_argument('--output', required=True)
    args = parser.parse_args()
    config = ProductConfig.load(args.config)
    manifest = load_cases(args.manifest, config)
    output = local_path(args.output)
    output.mkdir(mode=0o700, parents=True, exist_ok=False)
    # No adapter/counter injection or simulated process context is permitted.
    host = ProductHost(config)
    rows = asyncio.run(investigate(host, manifest, output))
    summary = dict(mode='configured_provider_heldout', model=config.provider.model,
        exact_provider_version=None, parameters=dict(temperature=0, stream=False, max_tokens=1024),
        provenance=manifest['provenance'], provenance_verified=False, metrics=aggregate(rows),
        model_only_capability=None, platform_only_capability=None,
        combined_capability='Observed run judged against operator private references; requires review.',
        limitation='No training contamination attestation; no model-only baseline; configured prices are estimates; missing usage stays null.')
    (output / 'summary.json').write_text(json.dumps(summary, ensure_ascii=False, indent=2)+'\n')


if __name__ == '__main__':
    main()
