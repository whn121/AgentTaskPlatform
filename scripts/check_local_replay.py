"""Collect loopback HTTP observations, then evaluate either provider protocol on the same snapshots."""

import hashlib
import json
import os
import secrets
import sys
import threading
import time
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from urllib.parse import urlsplit

import httpx
from agent_task_platform.evaluation.local_model import product, ready, save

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
if mode not in ('collect', 'baseline', 'structured'):
    raise SystemExit('unsupported run mode')
incident = 'GET /health on the local sample service returns HTTP 503. Investigate the available evidence.'
cause = 'maintenance_mode_enabled'
identity = dict(service='sample', environment='loopback', instance='sample-1')


def jsonl(path, items):
    path.parent.mkdir(exist_ok=True, parents=True)
    path.write_text(''.join(json.dumps(r, separators=(',', ':')) + '\n' for r in items))


@contextmanager
def server(status, records):
    class Probe(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path != '/health':
                self.send_error(404)
                return
            self.send_response(status)
            self.end_headers()
            records.append(
                dict(
                    kind='log',
                    source='sample-access',
                    request_id=f'r{len(records) + 1}',
                    timestamp_us=time.time_ns() // 1000,
                    message=('ERROR' if status == 503 else 'OK') + f' GET /health {status}',
                    status=status,
                    **identity,
                )
            )

        def log_message(self, *_):
            pass

    with HTTPServer(('127.0.0.1', 0), Probe) as httpd:
        t = threading.Thread(target=httpd.serve_forever, kwargs={'poll_interval': 0.01}, daemon=True)
        t.start()
        try:
            yield f'http://127.0.0.1:{httpd.server_port}/health'
        finally:
            httpd.shutdown()
            t.join(timeout=2)


def collect():
    root.mkdir(mode=0o700)
    responses = {}
    start = time.time_ns() // 1000
    with httpx.Client(timeout=2, trust_env=False) as c:
        for alias, dependency_down in [('full', False), ('counter', True)]:
            statuses = {}
            for arm, maintenance in [('baseline', True), ('intervention', False), ('control', True)]:
                access = []
                with server(503 if maintenance or dependency_down else 200, access) as url:
                    statuses[arm] = [c.get(url).status_code for _ in range(10)]
                jsonl(root / 'capture' / alias / f'{arm}.jsonl', access)
                assert [r['status'] for r in access] == statuses[arm]
                if arm == 'baseline':
                    jsonl(root / alias / 'logs/service.jsonl', access[:1])
                    if alias == 'full':
                        jsonl(root / 'missing/logs/service.jsonl', access[:1])
            responses[alias] = statuses
            counts = {k + '_failures': sum(code != 200 for code in codes) for k, codes in statuses.items()}
            assert counts == dict(
                baseline_failures=10, intervention_failures=10 if dependency_down else 0, control_failures=10
            )
            replay = dict(
                kind='verification',
                source='local-replay',
                timestamp_us=time.time_ns() // 1000,
                **identity,
                cause_id=cause,
                experiment_id='health-1',
                changed_variable='maintenance_mode',
                method='paired_controlled_replay',
                trials=10,
                other_fields_equal=True,
                origin='local_simulation',
                **counts,
            )
            jsonl(root / alias / 'observations/replay.jsonl', [replay])
    save(
        root / 'truth.json',
        dict(cause=cause, statuses=responses, time_window=[start, time.time_ns() // 1000]),
    )


def manifest(alias):
    paths = {'logs/service.jsonl': 'log'}
    if alias != 'missing':
        paths['observations/replay.jsonl'] = 'experiment'
    return dict(alias=alias, project_id='local', source_root=str(root / alias), files=paths, reviewed=True)


def event(alias):
    truth = json.loads((root / 'truth.json').read_text())
    return dict(
        project_id='local',
        snapshot=alias,
        incident=incident,
        idempotency_key=alias,
        time_window=truth['time_window'],
        incident_scope=identity,
    )


def check(view, alias, report):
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
    for ref in acquired:
        a = acquired[ref]
        raw = (root / alias / a['source_path']).read_bytes()
        payload = json.loads(a['payload_json'])
        assert a['source_hash'] == hashlib.sha256(raw).hexdigest()
        lines = raw.splitlines(keepends=True)
        view_bytes = b''.join(lines[a['start_line'] - 1 : a['end_line']])[a['start_byte'] : a['end_byte']]
        assert a['content'].encode() == view_bytes
        assert a['view_hash'] == hashlib.sha256(view_bytes).hexdigest()
        assert a['applicability'] == 'incident'
        assert any(
            t['attempt_id'] == a['tool_attempt_id'] and t['execution_state'] == 'succeeded'
            for t in view['tools']
        )
        from agent_task_platform.domain.types import content_hash

        assert content_hash(payload) == ref
    expected = (
        (
            view['investigation_outcome'] == 'root_cause_supported'
            and [r['cause_id'] for r in roots] == [cause]
            and bool(refs)
            and all(
                acquired[r]['source_path'] == 'observations/replay.jsonl'
                and acquired[r]['applicability'] == 'incident'
                for r in roots[0]['verification_refs']
            )
        )
        if alias == 'full'
        else (view['investigation_outcome'] == 'insufficient_evidence' and not roots and bool(refs))
    )
    if alias != 'missing':
        expected = expected and any(acquired[r]['source_path'] == 'observations/replay.jsonl' for r in refs)
    expected = expected and {a['source_path'] for a in acquired.values()} == set(manifest(alias)['files'])
    return dict(matches=expected, roots=[r['cause_id'] for r in roots], refs=sorted(refs))


def store(out, alias, view, text=None):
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
        **check(view, alias, view['report']),
    )
    save(out / (alias + '.summary.json'), result)
    print(json.dumps(result), flush=True)
    return result['matches']


def run_http():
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
            snapshots=[manifest(a) for a in ('full', 'missing', 'counter')],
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
        for alias in ('full', 'missing', 'counter'):
            task = c.post('/events', json=event(alias)).raise_for_status().json()['task_id']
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
                    successes.append(store(out, alias, view, text))
                    break
                time.sleep(0.15)
            else:
                raise TimeoutError(alias)
    return all(successes)


if mode == 'collect':
    collect()
else:
    raise SystemExit(0 if run_http() else 1)
