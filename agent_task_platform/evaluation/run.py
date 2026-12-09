"""Repeatable offline evaluation. Never described as real-model/Linux results."""
import argparse
import asyncio
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import time

from .cases import CASES, generate, HARD_VARIANTS, generate_hard
from .scoring import judge
from .reference import ReferenceCounter, ReferencePolicy
from .simulation import SimulatedTools
from ..product.config import ProductConfig, SnapshotConfig, local_path
from ..product.host import ProductHost
from ..product.api import render_report


async def evaluate(host, cases):
    await host.start()
    results = []
    try:
        for alias, case in cases.items():
            begin = time.monotonic()
            receipt = await host.submit(project_id='evaluation', snapshot=alias, incident=case['incident'],
                idempotency_key=alias, time_window=case['time_window'], incident_scope=case.get('incident_scope'))
            task = receipt['task_id']
            async with asyncio.timeout(30):
                while True:
                    view = await host.view(task, 'evaluation')
                    if view['execution_status'] not in ('queued', 'running'):
                        break
                    await asyncio.sleep(.01)
            report = view['report']['body']['body'] if view['report'] else None
            roots = report['supported_root_causes'] if report else []
            score = judge(view, case)
            units = {row['resource']: dict(settled=row['settled_amount'], unknown_reserved=row['outstanding_reserved']) for row in view['budget']}
            results.append(dict(case=alias, task_id=task, state=view['execution_status'], error=view['error_code'],
                **score, expected=case['answer']['expected_outcome'], outcome=report['outcome'] if report else None,
                predicted_roots=[item['cause_id'] for item in roots], acquired=len(view['evidence']),
                evaluation_kind='protocol_and_rule_mechanism', autonomous_model_reasoning_measured=False,
                elapsed_seconds=round(time.monotonic() - begin, 6), accounting=units,
                model_calls=len(view['models']), tool_calls=len(view['tools']), report=report,
                markdown=render_report(view)))
    finally:
        await host.close()
    return results


async def interrupt_after_result(host, case, alias):
    await host.engine.start()
    host.accepting = True
    async def pause(name, task):
        if name == 'after_result':
            host.engine._stop.set()
    host.engine._boundary_hook = pause
    receipt = await host.submit(project_id='evaluation', snapshot=alias, incident=case['incident'],
        idempotency_key='restart:' + alias, time_window=case['time_window'])
    try:
        await host.engine.run(receipt['task_id'], 'evaluation')
        return receipt['task_id'], host.adapter.calls
    finally:
        await host.close()


async def finish_recovery(host, task):
    await host.start()
    try:
        async with asyncio.timeout(30):
            while True:
                view = await host.view(task, 'evaluation')
                if view['execution_status'] not in ('queued', 'running'):
                    return view, host.adapter.calls
                await asyncio.sleep(.01)
    finally:
        await host.close()


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', required=True)
    args = parser.parse_args(argv)
    output = local_path(args.output)
    with TemporaryDirectory(prefix='atp-evaluation-') as root, SimulatedTools():
        root = Path(root)
        cases, snapshots = {}, []
        for case in CASES:
            for missing in (False, True):
                alias = case.name + ('-missing' if missing else '-full')
                value = generate(case, root / alias, missing=missing)
                cases[alias] = value
                snapshots.append(SnapshotConfig(alias, 'evaluation', value['public'], value['files'], True))
        for variant in HARD_VARIANTS:
            alias = 'hard-' + variant
            value = generate_hard(variant, root / alias)
            cases[alias] = value
            snapshots.append(SnapshotConfig(alias, 'evaluation', value['public'], value['files'], True))
        host = ProductHost(ProductConfig(root / 'runtime', tuple(snapshots)), adapter=ReferencePolicy(),
                           counter=ReferenceCounter(), offline=True)
        results = asyncio.run(evaluate(host, cases))
        recoveries = []
        for alias, case in cases.items():
            if not alias.endswith('-full'):
                continue
            config = ProductConfig(root / ('restart-' + alias),
                (SnapshotConfig(alias, 'evaluation', case['public'], case['files'], True),))
            old = ProductHost(config, adapter=ReferencePolicy(), counter=ReferenceCounter(), offline=True)
            task, before = asyncio.run(interrupt_after_result(old, case, alias))
            new = ProductHost(config, adapter=ReferencePolicy(), counter=ReferenceCounter(), offline=True)
            view, after = asyncio.run(finish_recovery(new, task))
            recovered = (view['execution_status'] == 'completed' and len(view['models']) == 4 and
                len(view['tools']) == 6 and before == 1 and after == 3)
            recoveries.append(dict(case=alias, success=recovered, model_calls_before=before,
                model_calls_after=after, persisted_model_attempts=len(view['models']), tool_attempts=len(view['tools'])))
        total, correct = len(results), sum(row['correct'] for row in results)
        cited = sum(row['cited'] for row in results)
        missing = [row for row in results if row['case'].endswith('-missing')]
        full = [row for row in results if row['case'].endswith('-full')]
        def ratio(numerator, denominator):
            return dict(numerator=numerator, denominator=denominator,
                        value=numerator / denominator if denominator else None)
        unknown_cases = [row for row in results if row['expected'] == 'insufficient_evidence']
        metrics = dict(
            citation_existence=ratio(sum(row['citation_exists'] for row in results), cited),
            source_traceability=ratio(sum(row['traceable'] for row in results), cited),
            scope_applicability=ratio(sum(row['scope_applicable'] for row in results), cited),
            evidence_sufficiency=ratio(sum(row['evidence_sufficient'] for row in results), total),
            false_root_rate=ratio(sum(bool(row['wrong_roots']) for row in results), total),
            unknown_correctness=ratio(sum(row['correct'] for row in unknown_cases), len(unknown_cases)),
            investigation_success=ratio(correct, total),
            recovery_success=ratio(sum(row['success'] for row in recoveries), len(recoveries)))
        artifact = dict(mode='offline_reference_policy_and_simulated_process_boundary',
            source_validation='actual local simulations, imported snapshots and persisted Runtime evidence',
            real_model_verified=False, real_linux_verified=False, production_verified=False,
            metrics=metrics, samples=total, correct=correct, investigation_success_rate=correct / total,
            root_accuracy=sum(row['correct'] for row in full) / len(full),
            unknown_accuracy=sum(row['correct'] for row in missing) / len(missing),
            false_root_rate=sum(bool(row['wrong_roots']) for row in results) / total,
            missing_false_root_rate=sum(bool(row['predicted_roots']) for row in missing) / len(missing),
            citation_existence=sum(row['citation_exists'] for row in results) / cited if cited else None,
            scope_applicability=sum(row['scope_applicable'] for row in results) / cited if cited else None,
            traceability_definition='source bytes, excerpt, source hash, view hash and evidence identity; not semantic correctness',
            autonomous_model_reasoning_measured=False,
            traceability=sum(row['traceable'] for row in results) / cited if cited else None,
            evidence_sufficiency=sum(row['evidence_sufficient'] for row in results) / total,
            recovery_success_rate=sum(row['success'] for row in recoveries) / len(recoveries),
            recovery_mode='actual database close/reopen after persisted response; graceful interruption, not process crash',
            crash_recovery_verified=False, recoveries=recoveries, human_baseline=None, ordinary_llm_baseline=None,
            token_unit='synthetic_reference_character_units; not provider tokens',
            monetary_cost=None, results=results)
        output.parent.mkdir(parents=True, exist_ok=True)
        output.write_text(json.dumps(artifact, ensure_ascii=False, indent=2) + '\n')
        print(json.dumps({key: value for key, value in artifact.items() if key not in ('results', 'recoveries')}))
        if correct != total or artifact['traceability'] != 1 or artifact['recovery_success_rate'] != 1:
            raise SystemExit(1)


if __name__ == '__main__':
    main()
