"""Collect loopback probes, then evaluate either provider protocol on the same snapshots."""

import hashlib
import json
import os
import secrets
import socket
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from urllib.parse import urlsplit

import httpx
from agent_task_platform.domain.types import content_hash
from agent_task_platform.evaluation.local_model import product, ready, save
from agent_task_platform.tools.observations import evidence_payload

LOG = 'logs/service.jsonl'
REPLAY = 'observations/replay.jsonl'
IDENTITY = dict(service='sample', environment='loopback', instance='sample-1')
TRIALS = 10
ARMS = ('baseline', 'intervention', 'control')
CONDITIONS = ('full', 'missing', 'counter')


@dataclass(frozen=True)
class Scenario:
    name: str
    symptom: str
    variable: str
    candidate: str


SCENARIOS = (
    Scenario('http503', 'HTTP 503', 'maintenance_mode', 'maintenance_mode_enabled'),
    Scenario('refused', 'connection refused', 'destination_port', 'incorrect_destination_port'),
    Scenario('timeout', 'response timeout', 'response_hold', 'response_hold_enabled'),
)


def jsonl(path, items):
    path.parent.mkdir(exist_ok=True, parents=True)
    path.write_text(''.join(json.dumps(r, separators=(',', ':')) + '\n' for r in items))


class Probe(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path != '/health':
            self.send_error(404)
            return
        self.server.received.set()
        if self.server.hold:
            # Block response headers until the client observes its read deadline.
            self.server.release.wait(2)
            return
        self.send_response(self.server.status)
        self.end_headers()

    def log_message(self, *_):
        pass


def request(pool, server, port):
    client = HTTPConnection('127.0.0.1', port, timeout=2)
    try:
        try:
            client.connect()
        except ConnectionRefusedError:
            return 'connection refused'
        assert port == server.server_port
        server.received = threading.Event()
        server.release = threading.Event()
        handler = pool.submit(server.handle_request)
        try:
            client.request('GET', '/health')
            client.sock.settimeout(0.1)
            try:
                with client.getresponse() as response:
                    return f'HTTP {response.status}'
            except TimeoutError:
                assert server.received.is_set() and server.hold
                return 'response timeout'
        finally:
            server.release.set()
            handler.result(timeout=3)
            assert server.received.is_set()
    finally:
        client.close()


def capture(scenario, counter, directory):
    # Keep both non-listening ports reserved. Never probe an arbitrary unused port.
    loopback = ('127.0.0.1', 0)
    with (HTTPServer(loopback, Probe) as server, socket.socket() as wrong, socket.socket() as down,
          ThreadPoolExecutor(max_workers=1) as pool):
        wrong.bind(loopback)
        down.bind(loopback)
        server.timeout = 2
        counts = {}
        for arm in ARMS:
            enabled = arm != 'intervention'
            port = server.server_port
            if scenario.name == 'refused':
                if enabled:
                    port = wrong.getsockname()[1]
                elif counter:
                    port = down.getsockname()[1]
            server.status = 503 if scenario.name == 'http503' and (enabled or counter) else 200
            server.hold = scenario.name == 'timeout' and (enabled or counter)
            records = []
            for i in range(TRIALS):
                result = request(pool, server, port)
                records.append(dict(kind='log', source='sample-client', request_id=f'r{i+1}',
                    timestamp_us=time.time_ns() // 1000, result=result, port=port,
                    message=('OK' if result == 'HTTP 200' else 'ERROR') + f' GET /health {result}', **IDENTITY))
            jsonl(directory / f'{arm}.jsonl', records)
            # An unrelated error (even another kind of failure) invalidates the run.
            assert all(r['result'] == (scenario.symptom if enabled or counter else 'HTTP 200') for r in records)
            counts[arm + '_failures'] = sum(r['result'] != 'HTTP 200' for r in records)
            if arm == 'baseline':
                log = records[0]
    replay = dict(kind='verification', source='local-replay', timestamp_us=time.time_ns() // 1000,
        cause_id=scenario.candidate, experiment_id=secrets.token_hex(8), changed_variable=scenario.variable,
        method='paired_controlled_replay', trials=TRIALS, other_fields_equal=True,
        origin='local_simulation', **IDENTITY, **counts)
    return log, replay


def collect(root):
    root.mkdir(mode=0o700)
    truth = {}
    for scenario in SCENARIOS:
        for condition in ('full', 'counter'):
            start = time.time_ns() // 1000
            log, replay = capture(scenario, condition == 'counter', root / 'capture' / scenario.name / condition)
            window = [start, time.time_ns() // 1000]
            for label in (('full', 'missing') if condition == 'full' else ('counter',)):
                alias = secrets.token_hex(12)
                jsonl(root / alias / LOG, [log])
                if label != 'missing':
                    jsonl(root / alias / REPLAY, [replay])
                truth[f'{scenario.name}-{label}'] = dict(alias=alias, time_window=window)
    save(root / 'truth.json', truth)
    return truth


def validate_inputs(root, scenario, condition, case):
    """Recount the private probes independently of the model-visible summary."""
    alias = case['alias']
    assert len(alias) == 24 and alias.isalnum()
    run = 'full' if condition == 'missing' else condition
    directory = root / 'capture' / scenario.name / run
    start, end = case['time_window']
    counts = {}
    for arm in ARMS:
        raw = (directory / f'{arm}.jsonl').read_bytes().splitlines(keepends=True)
        records = [json.loads(line) for line in raw]
        assert len(records) == TRIALS
        expected = 'HTTP 200' if run == 'full' and arm == 'intervention' else scenario.symptom
        assert all(r['result'] == expected and start <= r['timestamp_us'] <= end for r in records)
        counts[arm + '_failures'] = sum(r['result'] != 'HTTP 200' for r in records)
        if arm == 'baseline':
            assert (root / alias / LOG).read_bytes() == raw[0]
    path = root / alias / REPLAY
    if condition == 'missing':
        assert not path.exists()
        return
    replay = json.loads(path.read_bytes())
    assert replay['trials'] == TRIALS and all(replay[k] == v for k, v in counts.items())
    assert replay['cause_id'] == scenario.candidate and replay['changed_variable'] == scenario.variable
    assert start <= replay['timestamp_us'] <= end


def manifest(root, alias, condition):
    paths = {LOG: 'log'}
    if condition != 'missing':
        paths[REPLAY] = 'experiment'
    return dict(alias=alias, project_id='local', source_root=str(root / alias), files=paths, reviewed=True)


def event(scenario, alias, time_window):
    return dict(project_id='local', snapshot=alias, idempotency_key=alias, time_window=time_window,
        incident=f'GET /health on the local sample service: {scenario.symptom}. Investigate the available evidence.',
        incident_scope=IDENTITY)


def check(view, root, scenario, condition, case):
    report = view['report']
    if not report:
        return dict(matches=False)
    body = report['body']['body']
    roots = body['supported_root_causes']
    acquired = {record['evidence_id']: record for record in view['evidence']}
    refs = set()
    for claim in roots + body['observed_facts'] + body['hypotheses']:
        for key in ('support_refs', 'counter_refs', 'verification_refs', 'evidence_refs'):
            refs.update(claim.get(key, []))
    assert refs <= acquired.keys()
    assert all(t['execution_state'] == 'succeeded' for t in view['tools'])
    incident = view['incident_scope']
    assert incident['project_id'] == view['project_id'] == 'local'
    assert all(incident[k] == v for k, v in IDENTITY.items()) and incident['time_window'] == case['time_window']
    files = manifest(root, case['alias'], condition)['files']
    for ref, a in acquired.items():
        path = a['source_path']
        assert a['project_id'] == 'local' and a['snapshot_id'] == incident['snapshot_id']
        assert a['source_kind'] == files[path]
        raw = (root / case['alias'] / path).read_bytes()
        assert a['source_hash'] == hashlib.sha256(raw).hexdigest()
        lines = raw.splitlines(keepends=True)
        view_bytes = b''.join(lines[a['start_line'] - 1 : a['end_line']])[a['start_byte'] : a['end_byte']]
        assert a['content'].encode() == view_bytes and json.loads(view_bytes) == json.loads(raw)
        assert a['view_hash'] == hashlib.sha256(view_bytes).hexdigest()
        assert a['applicability'] == 'incident'
        assert any(t['attempt_id'] == a['tool_attempt_id'] for t in view['tools'])
        excerpt = {k: a[k] for k in ('source_kind', 'source_hash', 'view_hash', 'start_line', 'end_line',
                                      'start_byte', 'end_byte', 'content')}
        payload = evidence_payload('local', incident['snapshot_id'], dict(path=path, **excerpt))
        assert json.loads(a['payload_json']) == payload and content_hash(payload) == ref
    expected = (view['execution_status'] == 'completed' and view['investigation_outcome'] == body['outcome']
                and {a['source_path'] for a in acquired.values()} == set(files))
    if condition == 'full':
        replay_refs = {r for r in refs if acquired[r]['source_path'] == REPLAY}
        expected = (expected and body['outcome'] == 'root_cause_supported'
                    and [r['cause_id'] for r in roots] == [scenario.candidate]
                    and bool(roots[0]['verification_refs'])
                    and set(roots[0]['verification_refs']) <= replay_refs <= set(roots[0]['support_refs']))
    else:
        required = LOG if condition == 'missing' else REPLAY
        facts = {r for fact in body['observed_facts'] for r in fact['evidence_refs']}
        expected = (expected and body['outcome'] == 'insufficient_evidence' and not roots
                    and any(acquired[r]['source_path'] == required for r in facts))
    return dict(matches=expected, roots=[r['cause_id'] for r in roots], refs=sorted(refs))


def store(out, scenario, condition, case, view, text=None):
    alias = f'{scenario.name}-{condition}'
    save(out / (alias + '.task.json'), view)
    if text is not None:
        (out / (alias + '.report.md')).write_text(text)
    usage = [json.loads(m['provider_usage_json']) for m in view['models'] if m['provider_usage_json']]
    result = dict(
        elapsed_s=round((view['finished_at'] - view['accepted_at']) / 1e6, 3),
        input_tokens=sum(m['input_tokens'] for m in usage),
        output_tokens=sum(m['output_tokens'] for m in usage),
        alias=alias,
        execution=view['execution_status'],
        outcome=view['investigation_outcome'],
        error=view['error_code'],
        models=len(view['models']),
        usage=sum(bool(m['provider_usage_json']) for m in view['models']),
        tools=len(view['tools']),
        evidence=len(view['evidence']),
        **check(view, out.parent, scenario, condition, case),
    )
    save(out / (alias + '.summary.json'), result)
    print(json.dumps(result), flush=True)
    return result['matches']


def run_http(root, mode):
    if len(sys.argv) != 4:
        raise SystemExit('supply the loopback provider URL')
    endpoint = urlsplit(sys.argv[3])
    if (
        endpoint.scheme != 'http'
        or endpoint.hostname != '127.0.0.1'
        or not endpoint.port
        or endpoint.username is not None
        or endpoint.query
        or endpoint.fragment
        or endpoint.path != '/v1'
    ):
        raise SystemExit('use http://127.0.0.1:PORT/v1')
    successes = []
    if root.stat().st_uid != os.getuid() or root.stat().st_mode & 0o077:
        raise SystemExit('use the private directory created by collect')
    truth = json.loads((root / 'truth.json').read_text())
    cases = [(s, c, truth[f'{s.name}-{c}']) for s in SCENARIOS for c in CONDITIONS]
    for scenario, condition, case in cases:
        validate_inputs(root, scenario, condition, case)
    out = root / mode
    out.mkdir()
    config = out / 'product.json'
    token = secrets.token_urlsafe(32)
    provider = dict(base_url=sys.argv[3], model='local-qwen', api_key_env='ATP_ISOLATED_UNUSED_MODEL_KEY')
    if mode == 'structured':
        provider['structured_diagnostic'] = True
    save(
        config,
        dict(
            data_dir=str(out / 'runtime'),
            api_token_env='ATP_LOCAL_PROBE_TOKEN',
            snapshots=[manifest(root, case['alias'], c) for _, c, case in cases],
            provider=provider,
        ),
    )
    env = dict(os.environ, ATP_LOCAL_PROBE_TOKEN=token)
    env.pop('ATP_ISOLATED_UNUSED_MODEL_KEY', None)
    with (
        product(config, out / 'product.log', env) as (child, url),
        httpx.Client(
            base_url=url, timeout=6, trust_env=False, headers={'Authorization': 'Bearer ' + token}
        ) as c,
    ):
        ready(child, c)
        for scenario, condition, case in cases:
            task = c.post('/events', json=event(scenario, **case)).raise_for_status().json()['task_id']
            path = '/tasks/' + task
            params = dict(project_id='local')
            deadline = time.monotonic() + 180
            while time.monotonic() < deadline:
                view = c.get(path, params=params).raise_for_status().json()
                if view['execution_status'] not in ('queued', 'running'):
                    text = (
                        c.get(path + '/report', params=params).raise_for_status().text
                        if view['report']
                        else None
                    )
                    successes.append(store(out, scenario, condition, case, view, text))
                    break
                time.sleep(0.15)
            else:
                raise TimeoutError(case['alias'])
    return all(successes)


if __name__ == '__main__':
    if not __debug__:
        raise SystemExit('Run with assertions enabled')
    if len(sys.argv) not in (3, 4):
        raise SystemExit(
            'usage: check_local_replay.py /tmp/NEW_DIR collect|baseline|structured [http://127.0.0.1:PORT/v1]'
        )
    root = Path(sys.argv[1]).resolve()
    mode = sys.argv[2]
    if not root.is_relative_to('/tmp') or root == Path('/tmp'):
        raise SystemExit('use a fresh directory below /tmp')
    if mode == 'collect':
        collect(root)
    elif mode in ('baseline', 'structured'):
        raise SystemExit(0 if run_http(root, mode) else 1)
    else:
        raise SystemExit('unsupported run mode')
