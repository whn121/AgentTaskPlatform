"""Opt-in local full-wire acceptance: ATP -> ModelGate -> synthetic model.

Run from the ATP repo with PYTHONPATH=. and an explicitly trusted ModelGate binary.
Every HTTP endpoint is loopback. Uses a fresh directory, only kills its own
Gateway process and never starts real tools or uses external credentials.
"""
import argparse
import asyncio
import hashlib
import json
import os
from pathlib import Path
import secrets
import subprocess
import time

import httpx

from agent_task_platform.evaluation.cases import CASES, generate
from agent_task_platform.evaluation.local_check import cycle, listener
from agent_task_platform.evaluation.simulation import SimulatedTools
from agent_task_platform.models.openai import ProviderConfig
from agent_task_platform.product.config import ProductConfig, SnapshotConfig
from agent_task_platform.product.host import ProductHost


def sha(path):
    with path.open('rb') as file:
        return hashlib.file_digest(file, 'sha256').hexdigest()


def acceptance(binary, root):
    root.mkdir(mode=0o700, exist_ok=False)
    case = generate(CASES[0], root / 'case')
    model = 'synthetic-local-check'
    key, admin = secrets.token_urlsafe(32), secrets.token_urlsafe(32)
    with listener() as peer, listener() as api:
        with listener() as gateway_socket:
            gateway_port = gateway_socket.getsockname()[1]
        upstream_port = peer.getsockname()[1]
        gateway = f'http://127.0.0.1:{gateway_port}'
        cfg = dict(listen=dict(host='127.0.0.1', port=gateway_port, health_interval_ms=500),
            logging=dict(path=str(root / 'gateway-runtime.log')),
            models=[dict(name=model)],
            agents=[dict(agent_id='platform-acceptance', name='fixture', models=[model],
                keys=[dict(key_id='fixture', digest=hashlib.sha256(key.encode()).hexdigest())])],
            upstreams=[dict(name='synthetic', model=model, base_url=f'http://127.0.0.1:{upstream_port}/v1', timeout_ms=3000)])
        cfg_path = root / 'gateway.json'
        cfg_path.write_text(json.dumps(cfg))
        env = dict(os.environ, MODELGATE_ADMIN_KEY=admin, NO_PROXY='127.0.0.1', no_proxy='127.0.0.1')
        params = ProductConfig(root / 'runtime', (
            SnapshotConfig('incident', 'local', case['public'], case['files'], True),
            SnapshotConfig('missing', 'local', case['public'],
                           {k: v for k, v in case['files'].items() if 'replay' not in k}, True)),
            provider=ProviderConfig(gateway + '/v1', model, api_key=key, timeout=4),
            api_token=secrets.token_urlsafe(32))
        with (root / 'gateway-process.log').open('wb') as log, httpx.Client(trust_env=False, timeout=1) as http:
            proc = subprocess.Popen([str(binary), '--config=' + str(cfg_path)], stdout=log,
                                    stderr=subprocess.STDOUT, cwd=root, env=env)
            try:
                deadline = time.monotonic() + 5
                while proc.poll() is None and time.monotonic() < deadline:
                    try:
                        if http.get(gateway + '/healthz').status_code == 200:
                            break
                    except httpx.TransportError:
                        pass
                    time.sleep(.02)
                else:
                    raise RuntimeError('gateway did not start; inspect gateway-process.log')
                with SimulatedTools():
                    host = ProductHost(params)
                    run = asyncio.run(cycle(host, peer, api, case))
                deadline = time.monotonic() + 5
                while True:
                    response = http.get(gateway + '/metrics', headers={'Authorization': 'Bearer ' + admin})
                    response.raise_for_status()
                    metrics = {line.split()[0]: line.split()[1] for line in response.text.splitlines()
                               if line.startswith('modelgate_') and len(line.split()) == 2}
                    if metrics.get('modelgate_active_requests') == '0':
                        break
                    if time.monotonic() >= deadline:
                        raise RuntimeError('gateway retained an active request after cancellation')
                    time.sleep(.03)
                posts = sum(row == {'method': 'POST', 'path': '/v1/chat/completions'} for row in run['peer_requests'])
                if int(metrics['modelgate_upstream_requests_total']) != posts or posts < run['model_calls']:
                    raise RuntimeError('gateway and upstream observations disagree')
                if int(metrics['modelgate_requests_cancelled_total']) != 1:
                    raise RuntimeError('cancelled model request was not reclaimed by gateway')
            finally:
                if proc.poll() is None:
                    proc.terminate()
                    try:
                        proc.wait(timeout=8)
                    except subprocess.TimeoutExpired:
                        proc.kill()
                        proc.wait(timeout=4)
                        raise RuntimeError('gateway did not stop cleanly') from None
            if proc.returncode != 0:
                raise RuntimeError('gateway exited unsuccessfully')
    (root / 'gateway-metrics.txt').write_text(response.text)
    result = dict(scope='single loopback host; synthetic model, sources and tool process boundary',
        binary_sha256=sha(binary), upstream_post_count=posts, gateway_cancelled=1,
        investigation=run, production_deployed=False, real_model_evaluated=False)
    (root / 'acceptance.json').write_text(json.dumps(result, ensure_ascii=False, indent=2)+'\n')
    print(f'accepted: {posts} upstream POSTs, one cancellation reclaimed: {root / "acceptance.json"}')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--gateway-bin', required=True, type=lambda value: Path(value).resolve(strict=True))
    parser.add_argument('--output', required=True, type=lambda value: Path(value).resolve())
    args = parser.parse_args()
    if not args.gateway_bin.is_file() or not os.access(args.gateway_bin, os.X_OK):
        parser.error('gateway binary must be an executable file')
    acceptance(args.gateway_bin, args.output)
