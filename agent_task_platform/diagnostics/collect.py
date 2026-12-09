"""Operator-only read-only HTTP collectors. Never called by model actions.

Prometheus query_range, Loki query_range, Tempo search and normalized deployment/
inventory JSON endpoints produce a reviewable snapshot, not live Agent access.
"""
from dataclasses import dataclass, field
from decimal import Decimal, InvalidOperation
import hashlib
import json
from pathlib import Path
import time
from urllib.parse import urlencode, quote

from ..models.http import PreparedHTTP, HTTPFailure
from ..domain.errors import InvalidInput
from ..domain.types import canonical_json, content_hash
from ..tools.contracts import safe_content
from ..product.config import local_path
from .records import validate_records


@dataclass(frozen=True)
class Source:
    name: str
    kind: str
    base_url: str
    query: str = ''
    token: str = field(default='', repr=False)


class Collector:
    def __init__(self, source, *, transport=None):
        if source.kind not in ('logs', 'metrics', 'traces', 'deployments', 'service'):
            raise InvalidInput('unsupported diagnostic source')
        self.source = source
        self.http = transport or PreparedHTTP(source.base_url, max_bytes=1_048_576)

    def prepare(self):
        self.http.prepare()

    async def collect(self, service, start_us, end_us):
        if (not isinstance(service, str) or not 1 <= len(service) <= 128 or
                type(start_us) is not int or type(end_us) is not int or
                not 0 <= start_us < end_us or end_us - start_us > 86_400_000_000):
            raise InvalidInput('bounded diagnostic time window required')
        source = self.source
        if source.kind == 'metrics':
            path = '/api/v1/query_range?' + urlencode(dict(query=source.query,
                start=start_us // 1_000_000, end=end_us // 1_000_000, step=max(1, (end_us-start_us)//1_000_000//100)))
        elif source.kind == 'logs':
            path = '/loki/api/v1/query_range?' + urlencode(dict(query=source.query,
                start=start_us * 1000, end=end_us * 1000, limit=100, direction='forward'))
        elif source.kind == 'traces':
            path = '/api/search?' + urlencode(dict(tags=source.query, start=start_us//1_000_000,
                end=end_us//1_000_000, limit=100))
        elif source.kind == 'deployments':
            path = '/deployments?' + urlencode(dict(service=service, start_us=start_us, end_us=end_us))
        else:
            path = '/services/' + quote(service, safe='')
        headers = {'Authorization': 'Bearer ' + source.token} if source.token else {}
        response = await self.http.request('GET', path, headers=headers, timeout=5)
        if response.status != 200:
            raise HTTPFailure('diagnostic source unavailable')
        try:
            data = json.loads(response.body)
            raw_hash = hashlib.sha256(response.body).hexdigest()
            collected = time.time_ns() // 1000
            shared = dict(requested_service=service, source=source.name, response_hash=raw_hash, collected_at_us=collected)
            records = []
            truncated = False
            if source.kind == 'metrics':
                if data['status'] != 'success' or data['data']['resultType'] != 'matrix':
                    raise ValueError()
                for series in data['data']['result']:
                    for timestamp, value in series['values']:
                        number = Decimal(value)
                        if not number.is_finite():
                            raise ValueError()
                        labels = series['metric']
                        if type(labels) is not dict or any(not isinstance(k, str) or not isinstance(v, str) for k, v in labels.items()):
                            raise ValueError()
                        from .scope import metric_identity
                        identity = metric_identity(labels)
                        actual = identity['service']
                        records.append(dict(shared, schema_version=2, kind='metric',
                            timestamp_us=int(Decimal(str(timestamp))*1_000_000),
                            service=actual, identity_status='known' if actual else 'unknown',
                            request_service_match=None if not actual else actual == service,
                            labels=dict(labels), series_id=content_hash(dict(source=source.name, labels=labels)),
                            instance=identity['instance'], environment=identity['environment'], revision=identity['revision'],
                            metric=labels.get('__name__', 'query_result'), value=int(number*1_000_000), unit='micro_units'))
                if data.get('warnings'):
                    raise ValueError()  # Partial monitoring answers are not complete evidence.
            elif source.kind == 'logs':
                if data['status'] != 'success' or data['data']['resultType'] != 'streams':
                    raise ValueError()
                for stream in data['data']['result']:
                    from .scope import metric_identity
                    labels = stream['stream']
                    if type(labels) is not dict or any(not isinstance(k, str) or not isinstance(v, str) for k, v in labels.items()):
                        raise ValueError()
                    identity = metric_identity(labels)
                    for timestamp, line in stream['values']:
                        safe_content(line)
                        records.append(dict(shared, **identity, schema_version=2, kind='log',
                            identity_status='known' if identity['service'] else 'unknown',
                            timestamp_us=int(timestamp)//1000, request_id='not_supplied', message=line, labels=labels))
                truncated = len(records) >= 100
                if data.get('warnings'):
                    raise ValueError()
            elif source.kind == 'traces':
                for trace in data['traces']:
                    records.append(dict(shared, service=trace.get('rootServiceName'), kind='trace', timestamp_us=int(trace['startTimeUnixNano'])//1000,
                        trace_id=trace['traceID'], span=trace['rootTraceName'], duration_us=int(trace['durationMs'])*1000))
                truncated = len(records) >= 100
            else:
                values = data if isinstance(data, list) else [data]
                for value in values:
                    if type(value) is not dict or value.get('service') != service:
                        raise ValueError()
                    records.append(dict(value, **{key: item for key, item in shared.items() if key != 'service'}))
            if truncated:
                raise HTTPFailure('diagnostic source may be truncated; narrow the operator time window')
            if source.kind == 'metrics':
                # Prometheus has no limit acknowledgement for query_range;
                # reject exact caps rather than calling possible truncation complete.
                truncated = len(records) >= 1000
            if truncated or len(records) > 1000:
                raise ValueError()
            for record in records:
                if not start_us <= record['timestamp_us'] <= end_us:
                    raise ValueError()
            diagnostic_tools = dict(metrics='query_metrics', traces='query_traces', deployments='query_deployments', service='service_info')
            if records and source.kind != 'logs':
                validate_records(diagnostic_tools[source.kind],
                    ''.join(canonical_json(record) + '\n' for record in records).encode())
            # Successful empty results remain explicitly observed empty sets;
            # an unavailable source never reaches this success envelope.
            return dict(status='ok', empty=not records, source=source.name, kind=source.kind,
                        response_hash=raw_hash, collected_at_us=collected, records=records)
        except (ValueError, TypeError, KeyError, AttributeError, RecursionError, InvalidOperation, InvalidInput):
            raise HTTPFailure('diagnostic response schema invalid') from None


def save_snapshot(directory, envelopes):
    directory = local_path(directory)
    if directory.exists():
        raise InvalidInput('collector output must be a new directory')
    directory.mkdir(parents=True, mode=0o700)
    files = {}
    for envelope in envelopes:
        kind = envelope['kind']
        path = 'logs/service.jsonl' if kind == 'logs' else f'observations/{kind}.jsonl'
        if path in files:
            raise InvalidInput('one explicit source per category')
        target = directory / path
        target.parent.mkdir(parents=True, exist_ok=True)
        records = envelope['records']
        if not records:
            # The operator can inspect an empty envelope; do not manufacture a
            # successful diagnostic observation or import an empty JSONL file.
            continue
        raw = ''.join(canonical_json(record) + '\n' for record in records)
        safe_content(raw)
        target.write_text(raw)
        files[path] = 'log' if kind == 'logs' else 'experiment'
    (directory / 'collection.json').write_text(json.dumps(dict(review_required=True, files=files,
        sources=[{key: value for key, value in item.items() if key != 'records'} for item in envelopes]), indent=2) + '\n')
    return files
