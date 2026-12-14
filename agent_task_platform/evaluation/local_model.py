"""Run one disclosed, generated incident against a real loopback model endpoint.

This is an integration smoke, not independent accuracy or production validation.
"""
import argparse
from contextlib import contextmanager
import json
import os
from pathlib import Path
import secrets
import socket
import subprocess
import sys
import time
from urllib.parse import urlsplit

import httpx

from .cases import CASES, generate
from ..product.config import local_path


def save(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2) + '\n')


@contextmanager
def product(config, log, env):
    with socket.socket() as listener:
        listener.bind(('127.0.0.1', 0))
        port = listener.getsockname()[1]
    command = [sys.executable, '-B', '-m', 'agent_task_platform.product', 'serve',
               '--config', str(config), '--port', str(port)]
    with log.open('xb') as stream:
        child = subprocess.Popen(command, env=env, stdout=stream, stderr=subprocess.STDOUT)
        try:
            yield (child, f'http://127.0.0.1:{port}')
        finally:
            if child.poll() is None:
                child.terminate()
                try:
                    child.wait(timeout=20)
                except subprocess.TimeoutExpired:
                    child.kill()
                    child.wait()


def ready(child, client, timeout=15):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline and child.poll() is None:
        try:
            response = client.get('/health')
            if response.is_success and response.json().get('ready'):
                return
        except httpx.ConnectError:
            pass
        time.sleep(.1)
    raise RuntimeError(f'product did not get ready (exit={child.poll()}); see product.log')


def run(output, endpoint, model, key_env):
    url = urlsplit(endpoint)
    if (url.scheme != 'http' or url.hostname != '127.0.0.1' or not url.port or
            url.username is not None or url.query or url.fragment or url.path.rstrip('/') != '/v1'):
        raise ValueError('use an explicitly selected loopback model endpoint: http://127.0.0.1:PORT/v1')
    output = local_path(output)
    output.mkdir(mode=0o700, parents=True, exist_ok=False)
    case = generate(CASES[0], output / 'case')
    token = secrets.token_urlsafe(32)
    env = dict(os.environ, ATP_LOCAL_MODEL_SMOKE_TOKEN=token)
    config = output / 'product.json'
    save(config, dict(data_dir=str(output / 'runtime'), api_token_env='ATP_LOCAL_MODEL_SMOKE_TOKEN',
        snapshots=[dict(alias='incident', project_id='local', source_root=str(case['public']),
                        files=case['files'], reviewed=True)],
        provider=dict(base_url=endpoint, model=model, api_key_env=key_env)))
    result = dict(mode='loopback_provider_smoke', model=model, data='generated disclosed fixture',
                  production_deployed=False, independent_accuracy_verified=False, status='started')
    save(output / 'summary.json', result)
    start = time.monotonic()
    try:
        with product(config, output / 'product.log', env) as (child, base), httpx.Client(base_url=base,
                timeout=8, trust_env=False, headers={'Authorization': 'Bearer ' + token}) as client:
            ready(child, client)
            response = client.post('/events', json=dict(project_id='local', snapshot='incident',
                incident=case['incident'], idempotency_key='local-model-smoke', time_window=case['time_window'],
                incident_scope=dict(service='sample')))
            response.raise_for_status()
            task = response.json()['task_id']
            params = dict(project_id='local')
            deadline = time.monotonic() + 195
            while True:
                if time.monotonic() >= deadline:
                    raise TimeoutError('task did not finish')
                view = client.get('/tasks/' + task, params=params).raise_for_status().json()
                if view['execution_status'] not in ('queued', 'running'):
                    break
                time.sleep(.15)
            save(output / 'task.json', view)
            if view['report']:
                markdown = client.get('/tasks/' + task + '/report', params=params).raise_for_status().text
                (output / 'report.md').write_text(markdown)
            result.update(status='terminal', execution=view['execution_status'], outcome=view['investigation_outcome'],
                task_id=task, error_code=view['error_code'], model_attempts=len(view['models']),
                model_responses_with_usage=sum(bool(x['provider_usage_json']) for x in view['models']),
                tool_attempts=len(view['tools']), evidence_count=len(view['evidence']),
                report_hash=view['report']['hash'] if view['report'] else None)
    except (RuntimeError, TimeoutError, httpx.HTTPError) as error:
        result.update(status='failed', probe_error=type(error).__name__)
        raise
    finally:
        result['elapsed_seconds'] = round(time.monotonic() - start, 3)
        save(output / 'summary.json', result)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--endpoint', required=True)
    parser.add_argument('--model', required=True)
    parser.add_argument('--key-env', default='ATP_MODEL_API_KEY')
    args = parser.parse_args()
    result = run(args.output, args.endpoint, args.model, args.key_env)
    print(json.dumps(result, ensure_ascii=False))
    if result['execution'] != 'completed' or result['report_hash'] is None:
        raise SystemExit(1)


if __name__ == '__main__':
    main()
