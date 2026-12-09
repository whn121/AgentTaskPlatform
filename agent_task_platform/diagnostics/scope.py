"""Incident identity is frozen input; evidence identity comes from source bytes.

Unknown identity is background, never a wildcard matching an incident.
"""
import json
from ..domain.errors import InvalidInput
from ..domain.types import content_hash, identifier, integer

IDENTITIES = ('service', 'environment', 'instance', 'revision')


def validate_incident(scope):
    if type(scope) is not dict or set(scope) != {
            'version', 'project_id', 'snapshot_id', 'time_window', 'sources', *IDENTITIES}:
        raise InvalidInput('invalid incident scope')
    if scope['version'] != 'incident-scope-v1':
        raise InvalidInput('unsupported incident scope')
    for key in ('project_id', 'snapshot_id'):
        identifier(scope[key], key)
    for key in IDENTITIES:
        if scope[key] is not None:
            identifier(scope[key], key)
    window = scope['time_window']
    if window is not None:
        if not isinstance(window, (list, tuple)) or len(window) != 2:
            raise InvalidInput('invalid incident window')
        integer(window[0], 'start'); integer(window[1], 'end')
        if window[0] > window[1]:
            raise InvalidInput('reversed incident window')
    if (type(scope['sources']) is not list or len(scope['sources']) > 1000 or
            any(not isinstance(item, str) for item in scope['sources']) or
            len(set(scope['sources'])) != len(scope['sources'])):
        raise InvalidInput('invalid incident sources')
    for source in scope['sources']:
        identifier(source, 'source')
    return scope


def metric_identity(labels):
    """Actual metric identity comes from series labels, never query metadata."""
    if type(labels) is not dict or any(not isinstance(k, str) or not isinstance(v, str) for k, v in labels.items()):
        return dict.fromkeys(IDENTITIES)
    services = {labels[key] for key in ('service', 'service_name') if labels.get(key)}
    return dict(service=next(iter(services)) if len(services) == 1 else None,
                **{key: labels.get(key) or None for key in IDENTITIES if key != 'service'})


def source_scope(record):
    """Read actual normalized/legacy source fields, never the requested service."""
    if type(record) is not dict:
        return {}
    actual = {key: record.get(key) for key in IDENTITIES}
    if record.get('kind') in ('metric', 'log') and record.get('schema_version') == 2:
        actual = metric_identity(record.get('labels'))
    if record.get('identity_status') == 'unknown':
        actual['service'] = None
    window = record.get('time_window')
    if window is None and type(record.get('timestamp_us')) is int:
        window = [record['timestamp_us'], record['timestamp_us']]
    return dict(version='evidence-scope-v1', **actual, time_window=window, source=record.get('source'))


def applicable(incident, evidence, *, replay=False):
    if not incident or not incident.get('service') or not incident.get('time_window'):
        return False
    actual = source_scope(evidence)
    if type(evidence) is not dict:
        return False
    if 'timestamp_us' in evidence and (type(evidence['timestamp_us']) is not int or
            not incident['time_window'][0] <= evidence['timestamp_us'] <= incident['time_window'][1]):
        return False
    if any(incident.get(key) is not None and actual.get(key) != incident[key] for key in IDENTITIES):
        return False
    window = actual.get('time_window')
    if (not isinstance(window, (list, tuple)) or len(window) != 2 or
            any(type(value) is not int for value in window) or
            not incident['time_window'][0] <= window[0] <= window[1] <= incident['time_window'][1] or
            actual.get('source') not in incident['sources']):
        return False
    # An explicit experiment applicability declaration can only restrict the
    # source identity; it cannot override a mismatching source record.
    if replay and 'applicability' in evidence:
        scope = evidence['applicability']
        if type(scope) is not dict or not applicable(incident, scope):
            return False
    return True


def load_incident(conn, task):
    row = conn.execute('SELECT i.input_json,t.project_id FROM task_inputs i JOIN tasks t USING(task_id) '
                       'WHERE task_id=?', (task,)).fetchone()
    inputs = json.loads(row['input_json'])
    incident = inputs.get('incident_scope')
    if incident is None:
        return None  # Older CP-v4 data has no proof of incident applicability.
    validate_incident(incident)
    if (incident['project_id'] != row['project_id'] or
            inputs['snapshot_refs'] != [incident['snapshot_id']] or
            inputs['time_window'] != incident['time_window']):
        raise InvalidInput('incident identity mismatch')
    config = conn.execute('SELECT body_json FROM runtime_configs WHERE task_id=?', (task,)).fetchone()
    if config and json.loads(config[0]).get('incident_scope_hash') != content_hash(incident):
        raise InvalidInput('frozen incident scope changed')
    return incident
