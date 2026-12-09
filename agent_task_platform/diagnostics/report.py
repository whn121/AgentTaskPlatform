"""Transaction-local verification of diagnostic report claims and provenance."""
import json
from ..runtime.decisions import DecisionError
from ..domain.types import content_hash
from .records import controlled_result
from .scope import applicable, load_incident


def validate_roots(conn, task, version, body):
    incident = load_incident(conn, task)
    acquired = {}
    for row in conn.execute('SELECT e.evidence_id,e.payload_json FROM context_evidence c '
        'JOIN evidence e USING(evidence_id) JOIN task_evidence t ON t.evidence_id=e.evidence_id AND t.task_id=c.task_id '
        'WHERE c.task_id=? AND c.context_version=?', (task, version)):
        acquired[row['evidence_id']] = json.loads(row['payload_json'])
        if content_hash(acquired[row['evidence_id']]) != row['evidence_id']:
            raise DecisionError('REPORT_VALIDATION_FAILED')
    for fact in body['observed_facts']:
        if not any(ref in acquired and fact['text'] == acquired[ref]['content'].strip()
                   for ref in fact['evidence_refs']):
            raise DecisionError('FACT_EXCERPT_REQUIRED')
    for root in body['supported_root_causes']:
        refs = root['support_refs'] + root['counter_refs'] + root['verification_refs']
        if any(ref not in acquired for ref in refs):
            raise DecisionError('REPORT_VALIDATION_FAILED')
        if not set(root['verification_refs']) <= set(root['support_refs']):
            raise DecisionError('CAUSAL_VERIFICATION_REQUIRED')
        for ref in root['counter_refs']:
            evidence = acquired[ref]
            if (incident is None or evidence.get('project_id') != incident['project_id'] or
                    evidence.get('snapshot_id') != incident['snapshot_id']):
                raise DecisionError('EVIDENCE_SCOPE_MISMATCH')
            try:
                record = json.loads(evidence['content'])
            except (ValueError, TypeError):
                record = None
            if not applicable(incident, record, replay=True):
                raise DecisionError('EVIDENCE_SCOPE_MISMATCH')
            # The protocol's counterexample is a paired replay of THIS cause
            # whose intervention still fails. A label or a related metric is
            # not a counterexample. Reuse the positive replay's structural
            # checks, validating the actual negative outcome separately.
            failures = record.get('intervention_failures')
            trials = record.get('trials')
            if not (evidence.get('source_kind') == 'experiment' and
                    record.get('role') == 'counter' and record.get('cause_id') == root['cause_id'] and
                    type(failures) is int and type(trials) is int and 0 < failures <= trials and
                    controlled_result(dict(record, intervention_failures=0), incident)):
                raise DecisionError('COUNTEREVIDENCE_REQUIRED')
        for ref, evidence in acquired.items():
            try:
                record = json.loads(evidence['content'])
            except (ValueError, TypeError):
                continue
            if (type(record) is dict and record.get('cause_id') == root['cause_id'] and
                    record.get('role') == 'counter' and applicable(incident, record, replay=True) and
                    ref not in root['counter_refs']):
                raise DecisionError('COUNTEREVIDENCE_OMITTED')
        for ref in root['support_refs']:
            if (incident is None or acquired[ref].get('project_id') != incident['project_id'] or
                    acquired[ref].get('snapshot_id') != incident['snapshot_id']):
                raise DecisionError('EVIDENCE_SCOPE_MISMATCH')
            try:
                record = json.loads(acquired[ref]['content'])
            except (ValueError, TypeError):
                record = None
            if not applicable(incident, record):
                raise DecisionError('EVIDENCE_SCOPE_MISMATCH')
        for ref in root['verification_refs']:
            evidence = acquired[ref]
            try:
                record = json.loads(evidence['content'])
            except (ValueError, TypeError):
                raise DecisionError('CAUSAL_VERIFICATION_REQUIRED') from None
            if not (evidence['source_kind'] == 'experiment' and controlled_result(record, incident) and
                    record['cause_id'] == root['cause_id']):
                raise DecisionError('CAUSAL_VERIFICATION_REQUIRED')
        if not root['verification_refs'] or root['confidence'] != 'supported_by_source_replay':
            raise DecisionError('CAUSAL_VERIFICATION_REQUIRED')

        # Acquired applicable counterexamples must be addressed, and a failed
        # replay of the same cause prevents an unqualified supported conclusion.
        for evidence in acquired.values():
            try:
                record = json.loads(evidence['content'])
            except (ValueError, TypeError):
                continue
            if (type(record) is dict and record.get('cause_id') == root['cause_id'] and
                    record.get('kind') == 'verification' and applicable(incident, record, replay=True) and
                    not controlled_result(record)):
                raise DecisionError('CONFLICTING_CAUSAL_EVIDENCE')
