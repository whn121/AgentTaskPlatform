"""Explicit public manifest loading. Private answers are never discovered or read.

This freezes materials and associations, not experimental truth. No simulator,
network, model, or semantic evaluator lives here.
"""
from dataclasses import dataclass
import hashlib
import json
from pathlib import Path

from ..domain.errors import InvalidInput
from ..domain.types import canonical_json, content_hash, integer
from ..runtime.decisions import strict_json, DecisionError
from ..tools.contracts import safe_path
from ..tools.snapshots import open_root, read_raw
from .contracts import digest, key, scope, sequence, shape, text


MANIFEST = 'release/case.json'


def validate_manifest(obj):
    shape(obj, 'version parameter_origin freeze_state artifacts builds configs runs requests time_observations')
    if obj['version'] != 'first-case-bundle-v1' or obj['parameter_origin'] != 'synthetic_fixture_parameter':
        raise InvalidInput('synthetic fixture designation required')
    if obj['freeze_state'] not in ('parameters_only', 'observations_frozen'):
        raise InvalidInput('invalid case freeze state')
    if type(obj['artifacts']) is not dict or not 1 <= len(obj['artifacts']) <= 128:
        raise InvalidInput('explicit public artifacts required')
    total = 0
    for path, artifact in obj['artifacts'].items():
        safe_path(path)
        if path == MANIFEST:
            raise InvalidInput('manifest cannot include its own digest')
        shape(artifact, 'kind hash size scope origin')
        digest(artifact['hash']); integer(artifact['size'], 'artifact size')
        total += artifact['size']
        if artifact['size'] > 1_048_576 or total > 10_485_760:
            raise InvalidInput('case artifact size limit')
        scope(artifact['scope'])
        prefixes = {'code': 'code/', 'config': 'config/', 'log': 'logs/',
                    'release': 'release/', 'experiment': 'observations/'}
        if artifact['kind'] not in prefixes or not path.startswith(prefixes[artifact['kind']]):
            raise InvalidInput('artifact category mismatch')
        if artifact['origin'] not in ('fixture_parameter', 'source_code', 'semantics', 'synthetic_simulation', 'local_loopback'):
            raise InvalidInput('invalid material origin')
    builds, configs, runs, requests = {}, {}, {}, {}
    for build in sequence(obj['builds'], 16):
        shape(build, 'build_id source_hash availability')
        identity = key(build['build_id'])
        if identity in builds or build['availability'] not in ('not_supplied', 'supplied'):
            raise InvalidInput('invalid build')
        if build['availability'] == 'supplied':
            digest(build['source_hash'])
            if not any(a['kind'] == 'code' and a['hash'] == build['source_hash'] for a in obj['artifacts'].values()):
                raise InvalidInput('build source not supplied')
        elif build['source_hash'] is not None:
            raise InvalidInput('missing build cannot have invented hash')
        builds[identity] = build
    for cfg in sequence(obj['configs'], 16):
        shape(cfg, 'config_id path content_hash')
        identity = key(cfg['config_id']); digest(cfg['content_hash'])
        artifact = obj['artifacts'].get(cfg['path'])
        if identity in configs or not artifact or artifact['kind'] != 'config' or artifact['hash'] != cfg['content_hash']:
            raise InvalidInput('invalid configuration identity')
        configs[identity] = cfg
    for run in sequence(obj['runs'], 16):
        shape(run, 'run_id build_id config_id mode status parameters')
        identity = key(run['run_id'])
        if identity in runs or run['build_id'] not in builds or run['config_id'] not in configs:
            raise InvalidInput('invalid run association')
        if run['mode'] not in ('virtual', 'loopback') or run['status'] not in ('planned', 'recorded'):
            raise InvalidInput('invalid run mode/status')
        shape(run['parameters'], 'read_wait_budget_ms upstream_ready_delay_ms origin')
        if run['parameters']['origin'] != 'synthetic_fixture_parameter':
            raise InvalidInput('targets are fixture parameters, not measurements')
        for name in ('read_wait_budget_ms', 'upstream_ready_delay_ms'):
            integer(run['parameters'][name], name, minimum=1)
        if obj['freeze_state'] == 'parameters_only' and run['status'] != 'planned':
            raise InvalidInput('unexecuted experiment cannot be recorded')
        runs[identity] = run
    logical = {}
    logical_runs = set()
    for request in sequence(obj['requests'], 160):
        shape(request, 'run_id request_id logical_request_key body_hash')
        rid, qid = key(request['run_id']), key(request['request_id'])
        key(request['logical_request_key']); digest(request['body_hash'])
        if rid not in runs or qid in requests:
            raise InvalidInput('request ids must be globally unique within case')
        logical_key = request['logical_request_key']
        if (rid,logical_key) in logical_runs or logical.get(logical_key,request['body_hash']) != request['body_hash']:
            raise InvalidInput('logical request pair body/identity mismatch')
        logical[logical_key] = request['body_hash']
        logical_runs.add((rid,logical_key))
        requests[qid] = request
    for artifact in obj['artifacts'].values():
        validate_scope(obj, artifact['scope'])
    seen = set()
    for obs in sequence(obj['time_observations'], 160):
        shape(obs, 'observation_id run_id request_id component event clock_domain value_us origin source_path')
        oid = key(obs['observation_id']); key(obs['component']); key(obs['event']); key(obs['clock_domain'])
        request = requests.get(obs['request_id'])
        run = runs.get(obs['run_id'])
        if oid in seen or not request or not run or request['run_id'] != obs['run_id'] or run['status'] != 'recorded':
            raise InvalidInput('invalid time observation association')
        seen.add(oid)
        if obj['freeze_state'] != 'observations_frozen':
            raise InvalidInput('parameters are not measurements')
        integer(obs['value_us'], 'observed time')
        expected_origin = 'synthetic_simulation' if run['mode'] == 'virtual' else 'local_loopback'
        artifact = obj['artifacts'].get(obs['source_path'])
        if obs['origin'] != expected_origin or not artifact or artifact['origin'] != obs['origin']:
            raise InvalidInput('observation origin mismatch')
        if artifact['scope']['run_id'] != obs['run_id']:
            raise InvalidInput('observation source run mismatch')
    if not builds or not configs or not runs:
        raise InvalidInput('case associations required')


def elapsed_us(start, end):
    """Only same-process clock-domain observations may be subtracted."""
    for record in (start,end):
        integer(record.get('value_us'), 'observed time')
        if record.get('origin') not in ('synthetic_simulation','local_loopback'):
            raise InvalidInput('planned targets are not observed time')
        for name in ('run_id','request_id','component','clock_domain'):
            key(record.get(name))
    if any(start[name]!=end[name] for name in ('run_id','request_id','component','clock_domain','origin')):
        raise InvalidInput('incomparable observation domains')
    result = end['value_us'] - start['value_us']
    if result < 0:
        raise InvalidInput('negative elapsed observation')
    return result


def validate_scope(manifest, value):
    scope(value)
    builds = {b['build_id'] for b in manifest['builds']}
    configs = {c['config_id'] for c in manifest['configs']}
    runs = {r['run_id']: r for r in manifest['runs']}
    requests = {q['request_id']: q for q in manifest['requests']}
    if value['build_id'] is not None and value['build_id'] not in builds or value['config_id'] is not None and value['config_id'] not in configs:
        raise InvalidInput('unknown build/configuration scope')
    run = runs.get(value['run_id'])
    if value['run_id'] is not None:
        if not run or value['build_id'] != run['build_id'] or value['config_id'] != run['config_id']:
            raise InvalidInput('run/build/configuration mismatch')
    if value['request_id'] is not None:
        request = requests.get(value['request_id'])
        if not request or request['run_id'] != value['run_id']:
            raise InvalidInput('request/run mismatch')


@dataclass(frozen=True, init=False)
class CaseBundle:
    _encoded: str
    _source_verified: bool

    def __init__(self, manifest):
        encoded = canonical_json(manifest)
        try:
            obj = strict_json(encoded, max_bytes=65536, max_depth=10, max_nodes=8192)
            validate_manifest(obj)
        except (KeyError, TypeError, DecisionError) as exc:
            raise InvalidInput('invalid case bundle') from exc
        object.__setattr__(self, '_encoded', encoded)
        object.__setattr__(self, '_source_verified', False)

    @classmethod
    def load(cls, public_root):
        fd = open_root(public_root)
        try:
            raw = read_raw(fd, MANIFEST)
            try:
                manifest = strict_json(raw.decode(), max_bytes=65536, max_depth=10, max_nodes=8192)
            except DecisionError as exc:
                raise InvalidInput('invalid case manifest') from exc
            bundle = cls(manifest)
            # A canonical manifest makes the snapshot binding unambiguous.
            if raw != bundle._encoded.encode():
                raise InvalidInput('case manifest must use canonical encoding')
            contents = {path: read_raw(fd, path, expected=entry) for path, entry in manifest['artifacts'].items()}
            for observation in manifest['time_observations']:
                records = []
                try:
                    for line in contents[observation['source_path']].decode().splitlines():
                        records.append(strict_json(line, max_bytes=8192, max_depth=8, max_nodes=2048))
                except DecisionError as exc:
                    raise InvalidInput('invalid observation source record') from exc
                fields = ('run_id', 'request_id', 'component', 'event', 'clock_domain', 'value_us', 'origin')
                if not any(type(r) is dict and all(type(r.get(k)) is type(observation[k]) and r.get(k) == observation[k] for k in fields) for r in records):
                    raise InvalidInput('time observation not present in source')
            object.__setattr__(bundle, '_source_verified', True)
            return bundle
        finally:
            import os
            os.close(fd)

    @property
    def payload(self):
        return json.loads(self._encoded)

    @property
    def case_id(self):
        return content_hash(self.payload)

    @property
    def snapshot_entries(self):
        entries = {p: {k: a[k] for k in ('kind', 'hash', 'size')} for p, a in self.payload['artifacts'].items()}
        raw = self._encoded.encode()
        entries[MANIFEST] = dict(kind='release', size=len(raw), hash=hashlib.sha256(raw).hexdigest())
        return entries

    @property
    def snapshot_files(self):
        return {p: a['kind'] for p, a in self.snapshot_entries.items()}
