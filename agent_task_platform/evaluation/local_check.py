"""Installed-product acceptance on loopback HTTP, synthetic model/data/processes.

Explicit operator command only. Never starts Supervisor or tool OS children,
never reads production credentials, never uses a remote address. SQLite,
Provider HTTP, API HTTP and lifecycle code are the actual product paths.
"""
import asyncio
from contextlib import contextmanager
from dataclasses import replace
import json
from pathlib import Path
import secrets
import socket
import time
from types import SimpleNamespace
from urllib.parse import urlsplit

from .cases import CASES, generate
from .reference import ReferencePolicy
from .simulation import SimulatedTools
from ..domain.errors import InvalidInput
from ..models.contracts import Message, ModelInput
from ..models.openai import ProviderConfig, UTF8UpperCounter
from ..product.config import ProductConfig, SnapshotConfig, local_path
from ..product.host import ProductHost
from ..product.api import create_app
from ..diagnostics.collect import Collector, Source, save_snapshot


def listener(port=0):
    handle = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        handle.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        handle.bind(('127.0.0.1', port))
        handle.listen(128)
        handle.setblocking(False)
        return handle
    except BaseException:
        handle.close()
        raise


class SyntheticPeer:
    """Actual HTTP wire peer, deterministic reference decisions, not a real LLM."""
    def __init__(self):
        self.policy = ReferencePolicy()
        self.handlers = set()
        self.holding = asyncio.Event()
        self.requests = []

    async def handle(self, reader, writer):
        task = asyncio.current_task()
        self.handlers.add(task)
        try:
            async with asyncio.timeout(10):
                first = await reader.readline()
                method, target, _ = first.decode('ascii').split()
                headers = {}
                while True:
                    line = await reader.readline()
                    if line == b'\r\n':
                        break
                    if not line or len(line) > 8192:
                        raise ValueError('invalid synthetic HTTP')
                    key, value = line.decode().split(':', 1)
                    headers[key.lower()] = value.strip()
                size = int(headers.get('content-length', '0'))
                if not 0 <= size <= 65536:
                    raise ValueError('body limit')
                body = await reader.readexactly(size)
                path = urlsplit(target).path
                self.requests.append(dict(method=method, path=path))
                now = 1_800_000_000_000_000
                if method == 'POST' and path == '/v1/chat/completions':
                    payload = json.loads(body)
                    model_input = ModelInput(tuple(Message(**message) for message in payload['messages']),
                        max_output_tokens=payload['max_tokens'])
                    data = json.loads(model_input.messages[1].content)
                    if data['scope'].startswith('local-check hold'):
                        self.holding.set()
                        await reader.read()  # Actual remote-side disconnect observation.
                        return
                    response = await self.policy.complete(SimpleNamespace(input=model_input), asyncio.Event())
                    value = dict(id='synthetic-http', choices=[dict(message=dict(content=response.text), finish_reason='stop')],
                        usage=dict(prompt_tokens=UTF8UpperCounter().count_input(model_input),
                            completion_tokens=(len(response.text.encode())+3)//4,
                            prompt_tokens_details=dict(cached_tokens=0)))
                    value['usage']['total_tokens'] = value['usage']['prompt_tokens'] + value['usage']['completion_tokens']
                elif method == 'GET' and path == '/v1/models':
                    value = dict(data=[dict(id='synthetic-local-check')])
                elif path == '/api/v1/query_range':
                    value = dict(status='success', data=dict(resultType='matrix', result=[dict(
                        metric={'__name__': 'errors', 'service': 'sample', 'instance': 'local'}, values=[[now//1_000_000, '1']])]))
                elif path == '/loki/api/v1/query_range':
                    value = dict(status='success', data=dict(resultType='streams', result=[dict(
                        stream={'service': 'sample'}, values=[[str(now*1000), 'ERROR synthetic request failure']])]))
                elif path == '/api/search':
                    value = dict(traces=[dict(traceID='local', rootServiceName='sample', rootTraceName='request',
                        startTimeUnixNano=str(now*1000), durationMs=20)])
                elif path == '/deployments':
                    value = [dict(kind='deployment', timestamp_us=now, service='sample', revision='local', changes=['synthetic'])]
                elif path == '/services/sample':
                    value = dict(kind='service', timestamp_us=now, service='sample', instances=1)
                else:
                    raise ValueError('unapproved local-check route')
                raw = json.dumps(value).encode()
                writer.write(b'HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: '+
                    str(len(raw)).encode()+b'\r\nConnection: close\r\n\r\n'+raw)
                await writer.drain()
        finally:
            writer.close()
            try:
                await writer.wait_closed()
            except (ConnectionError, OSError):
                pass
            self.handlers.discard(task)

    async def stop(self):
        pending = tuple(self.handlers)
        for task in pending:
            task.cancel()
        await asyncio.gather(*pending, return_exceptions=True)


async def collect_sources(handle, collectors, output):
    peer = SyntheticPeer()
    server = await asyncio.start_server(peer.handle, sock=handle)
    try:
        envelopes = [await collector.collect('sample', 1_799_999_999_000_000, 1_800_000_001_000_000)
                     for collector in collectors]
        files = save_snapshot(output, envelopes)
        return dict(files=files, categories=[item['kind'] for item in envelopes],
                    requests=peer.requests, records=sum(len(item['records']) for item in envelopes))
    finally:
        server.close()
        await server.wait_closed()
        await peer.stop()


async def cycle(host, peer_socket, api_socket, case, *, reopen=None):
    import httpx
    import uvicorn
    peer = SyntheticPeer()
    remote = await asyncio.start_server(peer.handle, sock=peer_socket)
    class LocalServer(uvicorn.Server):
        @contextmanager
        def capture_signals(self):
            yield  # This acceptance harness never installs/sends signal handlers.
    holder = {}
    class ObservedServer(LocalServer):
        def __init__(self, config):
            super().__init__(config)
            holder['server'] = self
    from ..product.server import serve_host
    operation = asyncio.create_task(serve_host(host, port=api_socket.getsockname()[1],
        sockets=[api_socket], server_class=ObservedServer))
    base = 'http://127.0.0.1:'+str(api_socket.getsockname()[1])
    try:
        async with asyncio.timeout(30):
            while 'server' not in holder or not holder['server'].started:
                if operation.done():
                    operation.result()
                    raise RuntimeError('local API did not start')
                await asyncio.sleep(.01)
            async with httpx.AsyncClient(base_url=base, timeout=10, trust_env=False) as client:
                if (await client.get('/health')).status_code != 401:
                    raise AssertionError('authentication boundary failed')
                client.headers['Authorization'] = 'Bearer '+host.config.api_token
                if not (await client.get('/health')).json()['ready']:
                    raise AssertionError('not ready')
                if reopen is not None:
                    view = (await client.get('/tasks/'+reopen['task'], params={'project_id': 'local'})).json()
                    if view['report']['hash'] != reopen['report_hash'] or view['execution_status'] != 'completed':
                        raise AssertionError('persisted report changed on reopen')
                    history = (await client.get('/tasks', params={'project_id': 'local'})).json()
                    if len(history) != 3:
                        raise AssertionError('history not persisted')
                    return dict(reopened=True, report_hash=view['report']['hash'], history_count=len(history),
                                provider_calls=peer.policy.calls)
                async def submit(key, incident, snapshot='incident'):
                    response = await client.post('/events', json=dict(project_id='local', snapshot=snapshot,
                        incident=incident, idempotency_key=key, time_window=case['time_window'],
                        incident_scope=dict(service='sample')))
                    if response.status_code != 202:
                        raise AssertionError('event admission failed: '+str(response.status_code))
                    return response.json()
                async def terminal(task):
                    while True:
                        response = await client.get('/tasks/'+task, params={'project_id': 'local'})
                        view = response.json()
                        if view['execution_status'] not in ('queued', 'running'):
                            return view
                        await asyncio.sleep(.01)
                first = await submit('incident', case['incident'])
                duplicate = await submit('incident', case['incident'])
                if duplicate['task_id'] != first['task_id'] or not duplicate['duplicate']:
                    raise AssertionError('idempotency failed')
                view = await terminal(first['task_id'])
                if (view['execution_status'] != 'completed' or view['investigation_outcome'] != 'root_cause_supported' or
                        len(view['tools']) < 3 or len(view['models']) < 3 or len(view['evidence']) < 3):
                    raise AssertionError('actual investigation failed: '+str(view['error_code']))
                markdown = await client.get('/tasks/'+first['task_id']+'/report', params={'project_id': 'local'})
                if 'Source-supported cause' not in markdown.text:
                    raise AssertionError('missing report')
                insufficient = await submit('missing', 'Investigate incomplete synthetic observations', 'missing')
                unknown = await terminal(insufficient['task_id'])
                if unknown['investigation_outcome'] != 'insufficient_evidence':
                    raise AssertionError('missing evidence falsely supported')
                held = await submit('cancel', 'local-check hold: cancel pending model')
                await peer.holding.wait()
                response = await client.post('/tasks/'+held['task_id']+'/cancel', params={'project_id': 'local'})
                if response.status_code != 200:
                    raise AssertionError('cancel rejected')
                cancelled = await terminal(held['task_id'])
                if cancelled['execution_status'] != 'cancelled' or cancelled['report'] is not None:
                    raise AssertionError('cancelled request produced success')
                history = (await client.get('/tasks', params={'project_id': 'local'})).json()
                return dict(task=first['task_id'], report_hash=view['report']['hash'], history_count=len(history),
                    execution_status=view['execution_status'], model_calls=len(view['models']), tool_calls=len(view['tools']),
                    evidence_count=len(view['evidence']), report=view['report'], evidence=view['evidence'],
                    models=view['models'], events=view['events'], markdown=markdown.text,
                    insufficient=unknown['investigation_outcome'], cancelled=cancelled['execution_status'],
                    duplicate_task=duplicate['task_id'], peer_requests=peer.requests)
    finally:
        if 'server' in holder:
            holder['server'].should_exit = True
        await operation
        await host.close()
        remote.close()
        await remote.wait_closed()
        await peer.stop()


def run(directory):
    begin = time.monotonic()
    directory = local_path(directory)
    if directory.exists():
        raise InvalidInput('local-check output must be a new directory')
    directory.mkdir(parents=True, mode=0o700)
    generated = generate(CASES[0], directory / 'case')
    collect_socket = listener()
    collect_base = 'http://127.0.0.1:'+str(collect_socket.getsockname()[1])
    collectors = [Collector(Source('local-'+kind, kind, collect_base, 'synthetic'))
                  for kind in ('logs', 'metrics', 'traces', 'deployments', 'service')]
    for collector in collectors:
        collector.prepare()
    collection = asyncio.run(collect_sources(collect_socket, collectors, directory / 'collection'))
    # Investigate actual collector output plus a clearly labelled pre-recorded
    # synthetic replay. Other categories were protocol-checked above; this
    # bounded incident selects only logs/metrics/replay to stay within 6144.
    root = directory / 'collection'
    (root / 'observations/replay.jsonl').write_bytes((generated['public'] / 'observations/replay.jsonl').read_bytes())
    files = {'logs/service.jsonl': 'log', 'observations/metrics.jsonl': 'experiment', 'observations/replay.jsonl': 'experiment'}
    provider_socket = listener()
    provider_port = provider_socket.getsockname()[1]
    api_socket = listener()
    provider = ProviderConfig('http://127.0.0.1:'+str(provider_port)+'/v1', 'synthetic-local-check')
    config = ProductConfig(directory / 'runtime', (
        SnapshotConfig('incident', 'local', root, files, True),
        SnapshotConfig('missing', 'local', root, {key: value for key, value in files.items() if 'replay' not in key}, True)),
        provider=provider, api_token=secrets.token_urlsafe(32))
    from ..product.maintenance import backup, restore
    with SimulatedTools():
        host = ProductHost(config)
        first = asyncio.run(cycle(host, provider_socket, api_socket, generated))
        second_host = ProductHost(config)
        second = asyncio.run(cycle(second_host, listener(provider_port), listener(), generated, reopen=first))
        archived = backup(config.data_dir, directory / 'backup.zip')
        config.data_dir.rename(directory / 'saved-runtime')
        restored = restore(directory / 'backup.zip', config.data_dir)
        restored_host = ProductHost(config)
        after_restore = asyncio.run(cycle(restored_host, listener(provider_port), listener(), generated, reopen=first))
    summary = dict(mode='local_http_acceptance_with_synthetic_model_sources_and_tool_process_boundary',
        real_model_verified=False, real_data_sources_verified=False, real_linux_isolation_verified=False,
        production_deployed=False, http_api=True, http_provider=True, source_protocols=collection,
        investigation=first, reopen=second, backup=archived, restore=restored, restored_reopen=after_restore,
        elapsed_seconds=round(time.monotonic()-begin, 3))
    (directory / 'acceptance.json').write_text(json.dumps(summary, ensure_ascii=False, indent=2)+'\n')
    (directory / 'report.md').write_text(first['markdown'])
    return dict(success=True, artifact=str(directory / 'acceptance.json'), model='synthetic reference policy',
                tools='simulated OS boundary; real source validation and SQLite', elapsed_seconds=summary['elapsed_seconds'])
