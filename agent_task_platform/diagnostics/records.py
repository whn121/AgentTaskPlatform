"""Bounded diagnostic JSONL. Missing sources and invalid data are failures."""
from ..runtime.decisions import strict_json, DecisionError
from ..tools.contracts import ToolError, ToolCode, safe_content

KINDS = dict(query_metrics='metric', query_traces='trace', query_deployments='deployment',
             service_info='service', verify_hypothesis='verification')


def validate_records(tool, raw):
    records = []
    try:
        for line in raw.decode('utf-8').splitlines():
            record = strict_json(line, max_bytes=8192, max_nodes=256)
            if (type(record) is not dict or record.get('kind') != KINDS[tool] or
                    type(record.get('timestamp_us')) is not int or record['timestamp_us'] < 0 or
                    (record.get('service') is not None and (not isinstance(record['service'], str) or not record['service'])) or
                    not isinstance(record.get('source'), str) or not record['source']):
                raise ValueError()
            safe_content(line)
            if tool == 'query_metrics' and (not isinstance(record.get('metric'), str) or
                    type(record.get('value')) is not int or not isinstance(record.get('unit'), str)):
                raise ValueError()
            if tool == 'query_metrics' and record.get('schema_version') == 2:
                from .scope import metric_identity
                from ..domain.types import content_hash
                actual = metric_identity(record.get('labels'))
                if (type(record.get('labels')) is not dict or
                        any(not isinstance(k, str) or not isinstance(v, str) for k, v in record['labels'].items()) or
                        any(record.get(key) != value for key, value in actual.items()) or
                        record.get('identity_status') != ('known' if actual['service'] else 'unknown') or
                        record.get('series_id') != content_hash(dict(source=record['source'], labels=record['labels']))):
                    raise ValueError()
            if tool == 'query_traces' and (not isinstance(record.get('trace_id'), str) or
                    not isinstance(record.get('span'), str) or type(record.get('duration_us')) is not int):
                raise ValueError()
            if tool == 'query_deployments' and (not isinstance(record.get('revision'), str) or
                    not isinstance(record.get('changes'), list)):
                raise ValueError()
            records.append(record)
        if not records:
            raise ValueError()
    except (UnicodeError, ValueError, KeyError, DecisionError):
        raise ToolError(ToolCode.SOURCE_INVALID) from None
    return records


def controlled_result(record, incident=None):
    """Validate an observed paired replay; this cannot execute a repair.

    This checks the evidence's experimental structure, not whether a source
    producer was truthful. Reports must preserve that provenance limitation.
    """
    if type(record) is not dict:
        return False
    if incident is not None:
        from .scope import applicable
        if not applicable(incident, record, replay=True):
            return False
    required = ('cause_id', 'experiment_id', 'changed_variable', 'baseline_failures',
                'intervention_failures', 'control_failures', 'trials', 'other_fields_equal', 'origin')
    if any(key not in record for key in required):
        return False
    if record.get('tested_cause_id', record['cause_id']) != record['cause_id']:
        return False
    n = record['trials']
    return (record.get('kind') == 'verification' and record.get('method') == 'paired_controlled_replay' and
        type(n) is int and 10 <= n <= 10000 and
        all(type(record[key]) is int and 0 <= record[key] <= n for key in
            ('baseline_failures', 'intervention_failures', 'control_failures')) and
        record['baseline_failures'] * 10 >= n * 8 and record['intervention_failures'] == 0 and
        record['control_failures'] * 10 >= n * 8 and record['other_fields_equal'] is True and
        all(isinstance(record[key], str) and record[key] for key in
            ('cause_id', 'experiment_id', 'changed_variable')) and
        record['origin'] in ('local_simulation', 'operator_reviewed_replay'))
