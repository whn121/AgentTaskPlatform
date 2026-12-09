"""Offline judge, independent of ReferencePolicy and production validators.

Checks source bytes and explicit case expectations. This is a mechanism judge,
not an assertion that synthetic observations establish production causality.
"""
import hashlib
import json
from ..domain.types import content_hash


def _in_scope(record, identity, window, sources):
    """Independent case judge: do not call the production applicability gate."""
    if type(record) is not dict or record.get('identity_status') == 'unknown':
        return False
    actual = {key: record.get(key) for key in ('service', 'environment', 'instance', 'revision')}
    if record.get('kind') in ('metric', 'log') and record.get('schema_version') == 2:
        labels = record.get('labels')
        if type(labels) is not dict:
            return False
        services = {labels[key] for key in ('service', 'service_name') if isinstance(labels.get(key), str) and labels[key]}
        actual = dict(service=next(iter(services)) if len(services) == 1 else None,
                      **{key: labels.get(key) for key in ('environment', 'instance', 'revision')})
    if not identity.get('service') or any(actual.get(key) != value for key, value in identity.items() if value is not None):
        return False
    timestamp = record.get('timestamp_us')
    extent = record.get('time_window', [timestamp, timestamp])
    if (not window or type(extent) not in (tuple, list) or len(extent) != 2 or
            any(type(value) is not int for value in extent) or
            not window[0] <= extent[0] <= extent[1] <= window[1] or
            ('timestamp_us' in record and (type(timestamp) is not int or not window[0] <= timestamp <= window[1])) or
            record.get('source') not in sources):
        return False
    if record.get('kind') == 'verification' and 'applicability' in record:
        declared = record['applicability']
        if type(declared) is not dict or not _in_scope(declared, identity, window, sources):
            return False
    return True


def judge(view, case):
    report = view['report']['body']['body'] if view['report'] else None
    roots = report.get('supported_root_causes', []) if report else []
    citations = set()
    if report:
        for fact in report['observed_facts']:
            citations.update(fact['evidence_refs'])
        for hypothesis in report['hypotheses']:
            citations.update(hypothesis['support_refs'] + hypothesis['counter_refs'])
        for root in roots:
            citations.update(root['support_refs'] + root['counter_refs'] + root['verification_refs'])
    evidence = {row['evidence_id']: row for row in view['evidence']}
    sourced, scoped, valid_proof = set(), set(), {}
    rationale = {}
    identity = case.get('incident_scope', {'service': 'sample'})
    for ref in citations | evidence.keys():
        row = evidence.get(ref)
        checks = dict(cited=ref in citations, exists=row is not None, source=False, scope=False, causal=False)
        if row:
            payload = json.loads(row['payload_json'])
            raw = (case['public'] / row['source_path']).read_bytes()
            lines = raw.splitlines(keepends=True)
            excerpt = lines[row['start_line']-1][row['start_byte']:row['end_byte']]
            checks['source'] = (content_hash(payload) == ref and
                payload.get('path') == row['source_path'] and
                all(payload.get(key) == row[key] for key in ('content', 'source_kind', 'source_hash', 'view_hash',
                    'start_line', 'end_line', 'start_byte', 'end_byte')) and
                hashlib.sha256(raw).hexdigest() == row['source_hash'] and
                hashlib.sha256(excerpt).hexdigest() == row['view_hash'] and excerpt.decode() == row['content'])
            if checks['source']:
                sourced.add(ref)
            try:
                record = json.loads(row['content'])
            except ValueError:
                record = {}
            if type(record) is not dict:
                record = {}
            window = case['time_window']
            checks['scope'] = _in_scope(record, identity, window, case.get('scope_sources', ['local-discrete-simulation']))
            if checks['scope']:
                scoped.add(ref)
            checks['causal'] = (checks['source'] and checks['scope'] and
                record.get('kind') == 'verification' and record.get('cause_id') == case['answer']['cause_id'] and
                record.get('experiment_id') in case['answer'].get('valid_experiments', []) and
                record.get('method') == 'paired_controlled_replay' and record.get('other_fields_equal') is True and
                record.get('tested_cause_id', record.get('cause_id')) == record.get('cause_id') and
                type(record.get('trials')) is int and 10 <= record['trials'] <= 10000 and
                all(type(record.get(key)) is int and 0 <= record[key] <= record['trials'] for key in
                    ('baseline_failures', 'intervention_failures', 'control_failures')) and
                record.get('intervention_failures') == 0 and record.get('baseline_failures', 0)*10 >= record['trials']*8 and
                record.get('control_failures', 0)*10 >= record['trials']*8 and
                record.get('origin') in ('local_simulation', 'operator_reviewed_replay'))
            if checks['causal']:
                valid_proof[ref] = record['cause_id']
        rationale[ref] = checks
    expected = case['answer']['expected_outcome']
    allowed_roots = [case['answer']['cause_id']] if expected == 'root_cause_supported' else []
    predicted = [root['cause_id'] for root in roots]
    counter_ids = set(case['answer'].get('counter_experiments', []))
    acquired_counter, observed_experiments = set(), set()
    for row in evidence.values():
        try:
            record = json.loads(row['content'])
        except ValueError:
            continue
        if type(record) is dict:
            experiment = record.get('experiment_id')
            if experiment:
                observed_experiments.add(experiment)
            if experiment in counter_ids:
                acquired_counter.add(row['evidence_id'])
    handled = counter_ids <= observed_experiments and ((not roots and bool(report and report['missing_evidence'])) or all(
        acquired_counter <= set(root['counter_refs']) for root in roots))
    supporting = bool(roots) and all(
        root['cause_id'] in allowed_roots and root['verification_refs'] and
        all(valid_proof.get(ref) == root['cause_id'] for ref in root['verification_refs']) and
        set(root['support_refs']) <= scoped & sourced for root in roots)
    coverage = set(case['files']) <= {row['source_path'] for row in evidence.values()}
    sufficient = bool(report and handled and coverage and (supporting if roots else
        expected == 'insufficient_evidence' and report['missing_evidence'] and report['limitations']))
    wrong = [root['cause_id'] for root in roots if root['cause_id'] not in allowed_roots or not handled or
             not root['verification_refs'] or any(valid_proof.get(ref) != root['cause_id'] for ref in root['verification_refs']) or
             not set(root['support_refs']) <= scoped & sourced]
    correct = bool(report and view['execution_status'] == 'completed' and
                   report['outcome'] == expected and predicted == allowed_roots and sufficient)
    return dict(correct=correct, evidence_sufficient=sufficient, cited=len(citations),
        citation_exists=len(citations & evidence.keys()), traceable=len(citations & sourced),
        scope_applicable=len(citations & scoped), conclusion_supported=supporting,
        counterevidence_handled=bool(handled), acquisition_coverage=coverage, wrong_roots=wrong,
        expected_evidence_basis=dict(reason=case['answer'].get('reason', expected),
            valid_experiments=case['answer'].get('valid_experiments', []), counter_experiments=sorted(counter_ids)),
        judgment=rationale)
