"""Task-bound report references for the diagnostic excerpt protocol."""
from base64 import urlsafe_b64encode
import json
from uuid import UUID


EVIDENCE_FORMAT = 'diagnostic-numbered-excerpt-v1'


def report_numbers(task, evidence):
    # Encode the whole task UUID so a number issued to a different task cannot
    # resolve, even when both tasks acquired identical evidence from one snapshot.
    namespace = urlsafe_b64encode(UUID(task).bytes).decode('ascii').rstrip('=')
    ordered = sorted(evidence, key=lambda item: item['evidence_id'])
    return {f'{index}-{namespace}': item for index, item in enumerate(ordered, start=1)}


def bound_report_numbers(conn, task, version, request):
    if request.get('decision_schema') != 'diagnostic-report':
        return None
    data = json.loads(request['messages'][1]['content'])
    if data.get('evidence_format') != EVIDENCE_FORMAT:
        return None
    rows = conn.execute('SELECT e.evidence_id,e.payload_json FROM context_evidence c '
        'JOIN evidence e USING(evidence_id) WHERE c.task_id=? AND c.context_version=?',
        (task, version))
    evidence = [dict(evidence_id=row['evidence_id'], content=json.loads(row['payload_json'])['content'])
                for row in rows]
    numbers = report_numbers(task, evidence)
    for item in data['evidence']:
        # The serialized views were independently recomputed at context bind.
        if item.get('replay_check'):
            numbers[item['evidence_number']]['replay_check'] = item['replay_check']
    return numbers
