"""Deterministic finite file operations and independent parent-side source checks."""
import json
from .contracts import REGISTRY, ToolCode, ToolError, safe_content
from .snapshots import digest
from ..domain.types import canonical_json, content_hash
from ..runtime.decisions import strict_json, DecisionError


def failure(code, *, elapsed_ms=0):
    return dict(ok=False, data=None, evidence_refs=[], truncated=False, elapsed_ms=elapsed_ms,
                error_code=str(code), retryable=str(code) in ('TOOL_TIMEOUT', 'TOOL_PROCESS_EXIT', 'TOOL_INTERRUPTED'))


def read_observation(name, args, raw, entry):
    REGISTRY.validate(name, args)
    lines = raw.splitlines(keepends=True)
    path = args.get('path', args.get('source'))
    if name in REGISTRY.diagnostic_names:
        from ..diagnostics.records import validate_records
        validate_records(name, raw)
    excerpts, truncated, cursor = [], False, None
    first = args.get('start_line', 1)
    last = args.get('end_line', len(lines))
    if first > len(lines) or args.get('start_byte', 0) > len(lines[first-1]):
        raise ToolError(ToolCode.INVALID_ARGUMENT)
    for number in range(first, min(last, len(lines)) + 1):
        line = lines[number - 1]
        if name == 'query_logs':
            try:
                record = strict_json(line.decode('utf-8'), max_bytes=1_048_576, max_depth=8, max_nodes=2048)
                if type(record) is not dict or type(record['timestamp_us']) is not int or not isinstance(record['request_id'], str):
                    raise ValueError()
            except (ValueError, KeyError, TypeError, DecisionError):
                raise ToolError(ToolCode.SOURCE_INVALID) from None
            if not args['time_start'] <= record['timestamp_us'] <= args['time_end']:
                continue
            if 'request_id' in args and record['request_id'] != args['request_id']:
                continue
            if 'keyword' in args and args['keyword'] not in line.decode('utf-8'):
                continue
            if len(excerpts) >= args['limit']:
                truncated, cursor = True, {'line': number, 'byte': 0}
                break
        offset = args.get('start_byte', 0) if number == first else 0
        try:
            text = line[offset:offset + 1200].decode('utf-8')
        except UnicodeDecodeError:
            # A requested start offset must be a UTF-8 boundary. The end is
            # reduced to a complete code point, never silently replaced.
            try:
                line[offset:].decode('utf-8')
            except UnicodeDecodeError:
                raise ToolError(ToolCode.INVALID_ARGUMENT) from None
            text = line[offset:offset + 1200].decode('utf-8', errors='ignore')
        safe_content(text)
        end = offset + len(text.encode('utf-8'))
        excerpt = dict(path=path, source_hash=entry['hash'], source_kind=entry['kind'],
            start_line=number, end_line=number, start_byte=offset, end_byte=end,
            content=text, view_hash=digest(text.encode('utf-8')))
        # Budget the final platform-added full evidence IDs too.
        prospective = excerpts + [excerpt]
        packet = dict(ok=True, data={'excerpts': prospective, 'next': {'line': number, 'byte': end}},
            evidence_refs=['0' * 64] * len(prospective), truncated=True, elapsed_ms=999999,
            error_code=None, retryable=False)
        if len(canonical_json(packet).encode('utf-8')) > 7900:
            truncated, cursor = True, {'line': number, 'byte': offset}
            break
        excerpts.append(excerpt)
        if end < len(line):
            truncated, cursor = True, {'line': number, 'byte': end}
            break
    return dict(ok=True, data={'excerpts': excerpts, 'next': cursor}, evidence_refs=[],
                truncated=truncated, elapsed_ms=0, error_code=None, retryable=False)


def validate_observation(result, name, args, raw, entry):
    """Recompute against a pinned, hash-checked source; worker IDs are forbidden.

    The fixed worker is trusted code. This additional check detects malformed,
    forged, shifted, reordered, injected and truncated responses before acquire.
    It does not prove the application log itself describes a true event.
    """
    if type(result) is not dict or len(canonical_json(result).encode()) > 8192:
        raise ToolError(ToolCode.OUTPUT_INVALID)
    expected = read_observation(name, args, raw, entry)
    if result != expected:
        raise ToolError(ToolCode.OUTPUT_INVALID)
    return result


def evidence_payload(project_id, snapshot_id, excerpt):
    # task/attempt/collection time are acquisition provenance, NOT source identity.
    return dict(version='evidence-v1', project_id=project_id, snapshot_id=snapshot_id,
        policy_version='reviewed-redacted-v1', **excerpt)


def evidence_id(payload):
    return content_hash(payload)
