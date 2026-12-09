"""Static read-only contracts. No dynamic handlers, code, regex or shell inputs."""
from dataclasses import dataclass, asdict
from enum import StrEnum
from pathlib import PurePosixPath
import re

from ..domain.errors import InvalidInput
from ..domain.types import canonical_json, integer


class ToolCode(StrEnum):
    INVALID_ARGUMENT = 'TOOL_INVALID_ARGUMENT'
    FORBIDDEN = 'TOOL_FORBIDDEN'
    SOURCE_UNAVAILABLE = 'SOURCE_UNAVAILABLE'
    SOURCE_CHANGED = 'SOURCE_CHANGED'
    SOURCE_INVALID = 'SOURCE_INVALID'
    FILE_LIMIT = 'TOOL_FILE_LIMIT'
    OUTPUT_INVALID = 'TOOL_OUTPUT_INVALID'
    OUTPUT_LIMIT = 'TOOL_OUTPUT_LIMIT'
    TIMEOUT = 'TOOL_TIMEOUT'
    CANCELLED = 'TOOL_CANCELLED'
    PROCESS_EXIT = 'TOOL_PROCESS_EXIT'
    INTERRUPTED = 'TOOL_INTERRUPTED'
    CLEANUP_UNCONFIRMED = 'TOOL_CLEANUP_UNCONFIRMED'
    SENSITIVE = 'SENSITIVE_CONTENT_REJECTED'


class ToolError(InvalidInput):
    def __init__(self, code):
        self.code = str(code)
        super().__init__(self.code)


def safe_path(path):
    try:
        size = len(path.encode('utf-8')) if isinstance(path, str) else 0
    except UnicodeError:
        raise ToolError(ToolCode.INVALID_ARGUMENT) from None
    if (not isinstance(path, str) or not path or size > 240 or
        '\\' in path or any(ord(c) < 32 for c in path) or path.startswith('/') or
        any(p in ('', '.', '..') or p.startswith('.') for p in path.split('/'))):
        raise ToolError(ToolCode.FORBIDDEN)
    parts = PurePosixPath(path).parts
    if any(re.search(r'(?i)(credential|secret|token|password|answer|rubric|evaluator|fixture|expected|private)', p) for p in parts):
        raise ToolError(ToolCode.FORBIDDEN)
    if parts[0] not in ('code', 'config', 'logs', 'release', 'observations'):
        raise ToolError(ToolCode.FORBIDDEN)
    return path


def safe_content(text):
    # Defense in depth for already-reviewed synthetic/redacted snapshots. This
    # is a finite deny list, not a proof of semantic privacy or secret detection.
    if (not isinstance(text, str) or '\x00' in text or re.search(
        r'(?i)(-----BEGIN .*PRIVATE KEY|Bearer\s+\S+|\bsk-[A-Za-z0-9_-]{12,}|'
        r'(?:api[_-]?key|access[_-]?token|password|secret)\s*[=:]\s*[\"\']?[^\s\"\',}]{4,}|ATP_PRIVATE_CANARY)', text)):
        raise ToolError(ToolCode.SENSITIVE)
    text.encode('utf-8')
    return text


@dataclass(frozen=True)
class ToolDefinition:
    name: str
    version: str = 'readonly-v1'
    read_only: bool = True
    permission: str = 'authorized_snapshot_manifest_only'
    timeout_us: int = 5_000_000
    max_file_bytes: int = 1_048_576
    max_scan_bytes: int = 10_485_760
    max_output_bytes: int = 8192
    replay_safe: bool = True


class ToolRegistry:
    """Fixed registration. Callers cannot load modules or replace implementations."""
    names = ('read_file', 'read_config', 'query_logs')
    diagnostic_names = ('query_metrics', 'query_traces', 'query_deployments', 'service_info', 'verify_hypothesis')

    def definitions(self, *, diagnostic=False):
        names = self.names + (self.diagnostic_names if diagnostic else ())
        return [asdict(ToolDefinition(name)) | {'args': self.schema(name), 'result': 'observation-v1'} for name in names]

    def schema(self, name):
        if name == 'query_logs':
            return {'required': ['source', 'time_start', 'time_end', 'limit'],
                    'optional': ['keyword', 'request_id', 'start_line', 'start_byte'],
                    'time_unit': 'UTC microseconds', 'limit_max': 100}
        return {'required': ['path', 'start_line', 'end_line'], 'optional': ['start_byte'],
                'line_base': 1, 'line_interval': 'closed', 'byte_interval': 'half-open UTF-8'}

    def validate(self, name, args, files=None):
        if name not in self.names + self.diagnostic_names:
            raise ToolError('UNKNOWN_TOOL')
        if type(args) is not dict:
            raise ToolError(ToolCode.INVALID_ARGUMENT)
        spec = self.schema(name)
        if not set(spec['required']) <= args.keys() or args.keys() - set(spec['required'] + spec['optional']):
            raise ToolError(ToolCode.INVALID_ARGUMENT)
        path = safe_path(args['source' if name == 'query_logs' else 'path'])
        try:
            if name == 'query_logs':
                for key in ('time_start', 'time_end', 'limit'):
                    integer(args[key], key, minimum=1 if key == 'limit' else 0)
                if args['time_start'] > args['time_end'] or args['limit'] > 100:
                    raise InvalidInput('range')
                for key in ('keyword', 'request_id'):
                    if key in args and (not isinstance(args[key], str) or not args[key] or len(args[key].encode()) > 128):
                        raise InvalidInput('filter')
                if not any(k in args for k in ('keyword', 'request_id')):
                    raise InvalidInput('filter required')
                integer(args.get('start_line', 1), 'start_line', minimum=1)
                integer(args.get('start_byte', 0), 'start_byte')
            else:
                integer(args['start_line'], 'start_line', minimum=1)
                integer(args['end_line'], 'end_line', minimum=1)
                integer(args.get('start_byte', 0), 'start_byte')
                if args['end_line'] < args['start_line'] or args['end_line'] - args['start_line'] > 99:
                    raise InvalidInput('range')
                if args.get('start_byte', 0) and args['start_line'] != args['end_line']:
                    raise InvalidInput('byte offset requires one line')
            canonical_json(args)
        except (InvalidInput, UnicodeError) as exc:
            raise ToolError(ToolCode.INVALID_ARGUMENT) from exc
        if files is not None:
            entry = files.get(path)
            if (not entry or (name == 'query_logs' and entry['kind'] != 'log') or
                (name == 'read_config' and entry['kind'] != 'config') or
                (name == 'read_file' and entry['kind'] not in ('code','config','release','experiment'))):
                raise ToolError(ToolCode.FORBIDDEN)
            if name in self.diagnostic_names and (entry['kind'] != 'experiment' or not path.startswith('observations/')):
                raise ToolError(ToolCode.FORBIDDEN)
        return dict(args)


REGISTRY = ToolRegistry()
