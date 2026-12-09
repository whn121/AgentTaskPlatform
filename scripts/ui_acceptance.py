"""Optional real-browser acceptance, explicitly synthetic model/source/OS boundary.

Requires externally installed playwright + Chromium; adds no product dependency.
Only loopback sockets and new temporary test data are used. No real model score.
"""
import argparse
import asyncio
from contextlib import contextmanager
from datetime import datetime, timezone
import json
from pathlib import Path
import secrets
import tempfile
import time

from agent_task_platform.evaluation.cases import CASES, generate
from agent_task_platform.evaluation.local_check import SyntheticPeer, listener
from agent_task_platform.evaluation.simulation import SimulatedTools
from agent_task_platform.models.openai import ProviderConfig
from agent_task_platform.product.config import ProductConfig, SnapshotConfig, local_path
from agent_task_platform.product.host import ProductHost
from agent_task_platform.product.server import serve_host


async def exercise(host, peer_socket, api_socket, case, output):
    import uvicorn
    from playwright.async_api import async_playwright
    peer = SyntheticPeer()
    remote = await asyncio.start_server(peer.handle, sock=peer_socket)
    holder = {}
    class BrowserServer(uvicorn.Server):
        def __init__(self, config):
            super().__init__(config); holder['server'] = self
        @contextmanager
        def capture_signals(self):
            yield
    operation = asyncio.create_task(serve_host(host, sockets=[api_socket], server_class=BrowserServer))
    errors, requests, checks = [], [], []
    try:
        async with asyncio.timeout(100):
            while 'server' not in holder or not holder['server'].started:
                if operation.done(): operation.result()
                await asyncio.sleep(.01)
            async with async_playwright() as p:
                browser = await p.chromium.launch(executable_path=p.chromium.executable_path,
                    headless=True, args=['--no-sandbox'])
                try:
                    with SimulatedTools():
                        page = await browser.new_page(viewport={'width':1440,'height':1000})
                        page.on('pageerror', lambda error: errors.append(str(error)))
                        page.on('request', lambda req: requests.append(dict(method=req.method,path=req.url.split('127.0.0.1:')[-1].split('/',1)[-1])))
                        await page.goto('http://127.0.0.1:'+str(api_socket.getsockname()[1])+'/ui')
                        await page.locator('#token').fill('wrong-token-123456789012345')
                        await page.locator('#login-form button').click()
                        await page.wait_for_function("() => document.getElementById('notice').textContent.includes('令牌无效')")
                        checks.append('invalid_token_rejected')
                        await page.locator('#token').fill(host.config.api_token)
                        await page.locator('#login-form button').click()
                        await page.wait_for_selector('#workspace:visible')
                        await page.wait_for_function("() => document.getElementById('history').textContent.includes('还没有')")
                        checks.append('login_empty_history_and_health')
                        async def submit(alias, incident):
                            await page.locator('nav a[href="#submit"]').click()
                            await page.locator('#snapshot').select_option(alias)
                            await page.locator('[name=service]').fill('sample')
                            for key,value in zip(('start','end'),case['time_window']):
                                date=datetime.fromtimestamp(value/1_000_000,timezone.utc).isoformat(timespec='milliseconds').replace('+00:00','')
                                await page.locator('[name='+key+']').fill(date)
                            await page.locator('[name=incident]').fill(incident)
                            await page.locator('#incident-form button').click()
                            await page.wait_for_function("() => document.getElementById('task-summary').textContent.includes('任务 ID')")
                        await submit('incident',case['incident'])
                        await page.wait_for_function("() => document.getElementById('task-summary').textContent.includes('completed')", timeout=20000)
                        first=(await host.history('browser'))[0]['task_id']
                        checks.append('submit_execute_terminal')
                        await page.locator('nav a[href="#evidence"]').click()
                        await page.wait_for_function("() => document.getElementById('evidence').textContent.includes('SHA256')")
                        view=await host.view(first,'browser')
                        assert view['evidence'][0]['evidence_id'] in await page.locator('#evidence').inner_text()
                        checks.append('actual_acquired_evidence_identity_and_sources')
                        await page.locator('nav a[href="#analysis"]').click()
                        assert CASES[0].cause in await page.locator('#analysis').inner_text()
                        checks.append('root_support_counter_verification_display')
                        await page.locator('nav a[href="#report"]').click()
                        assert 'Source-supported cause' in await page.locator('#report').inner_text()
                        async with page.expect_download() as downloaded:
                            await page.locator('#export-report').click()
                        await (await downloaded.value).save_as(output/'browser-report.md')
                        checks.append('report_export')
                        await page.locator('nav a[href="#history"]').click()
                        await page.locator('#refresh').click()
                        await page.wait_for_function("() => document.getElementById('notice').textContent === ''")
                        await page.locator('#history button').first.click()
                        await page.reload()
                        await page.locator('#token').fill(host.config.api_token)
                        await page.locator('#login-form button').click()
                        await page.wait_for_function("() => document.getElementById('task-summary').textContent.includes('completed')")
                        checks.append('history_and_refresh_restore_selected_task')
                        await submit('missing','Investigate missing evidence in browser')
                        await page.wait_for_function("() => document.getElementById('task-summary').textContent.includes('UNKNOWN')",timeout=20000)
                        checks.append('unknown_display')
                        # A real pending HTTP model request is cancelled by the UI.
                        await submit('incident','local-check hold browser cancellation')
                        await asyncio.wait_for(peer.holding.wait(),10)
                        await page.locator('#cancel').click()
                        await page.wait_for_function("() => document.getElementById('task-summary').textContent.includes('cancelled')",timeout=20000)
                        checks.append('real_cancel_endpoint_pending_request')
                        await page.locator('nav a[href="#system"]').click()
                        assert 'unverified' in await page.locator('#system').inner_text()
                        assert host.config.api_token not in await page.locator('body').inner_text()
                        assert await page.evaluate('Object.keys(localStorage).length+Object.keys(sessionStorage).length') == 0
                        checks.append('unverified_health_and_no_persisted_secret')
                        # Browser-only permission error presentation, never counted
                        # as external service permission acceptance.
                        await page.route('**/system', lambda route: route.fulfill(status=403,body='denied'))
                        await page.locator('#refresh').click()
                        await page.wait_for_function("() => document.getElementById('notice').textContent.includes('权限不足')")
                        await page.unroute('**/system')
                        checks.append('permission_error_presentation_browser_injection')
                        await page.locator('nav a[href="#overview"]').click()
                        await page.locator('#refresh').click()
                        await page.wait_for_function("() => document.getElementById('notice').textContent === ''")
                        await page.screenshot(path=str(output/'ui-desktop.png'),full_page=True)
                        await page.set_viewport_size({'width':390,'height':844})
                        await page.screenshot(path=str(output/'ui-mobile.png'),full_page=True)
                        assert await page.evaluate('document.documentElement.scrollWidth <= window.innerWidth')
                        checks.append('responsive_390px_no_horizontal_overflow')
                        if errors: raise AssertionError('browser JavaScript error')
                        return dict(status='PASS',checks=checks,browser=browser.version,console_errors=errors,
                            observed_requests=requests,real_model=False,real_sources=False,real_kernel_isolation=False,
                            boundary='real browser + HTTP + SQLite; synthetic model/sources and simulated OS process boundary')
                finally:
                    await browser.close()
    finally:
        if 'server' in holder: holder['server'].should_exit=True
        await operation
        remote.close();await remote.wait_closed();await peer.stop()


def main():
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('--output',required=True)
    args=parser.parse_args();output=local_path(args.output);output.mkdir(parents=True,exist_ok=False)
    begin=time.monotonic()
    with tempfile.TemporaryDirectory(prefix='atp-ui-browser-') as tmp:
        root=Path(tmp);case=generate(CASES[0],root/'case')
        peer_socket,api_socket=listener(),listener()
        # Keep the HTTP adapter's real 6144-token input cap, as local-check does.
        files={k:v for k,v in case['files'].items() if k in (
            'logs/service.jsonl','observations/metrics.jsonl','observations/replay.jsonl')}
        config=ProductConfig(root/'runtime',(
            SnapshotConfig('incident','browser',case['public'],files,True),
            SnapshotConfig('missing','browser',case['public'],{k:v for k,v in files.items() if 'replay' not in k},True)),
            provider=ProviderConfig('http://127.0.0.1:'+str(peer_socket.getsockname()[1])+'/v1','synthetic-browser-check'),
            api_token=secrets.token_urlsafe(32))
        host=ProductHost(config)
        try:
            result=asyncio.run(exercise(host,peer_socket,api_socket,case,output))
        except BaseException as error:
            (output/'result.json').write_text(json.dumps(dict(status='FAIL',error_type=type(error).__name__))+'\n')
            raise
    result['elapsed_seconds']=round(time.monotonic()-begin,3)
    (output/'result.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n')
    print(json.dumps(dict(status=result['status'],checks=len(result['checks']),elapsed_seconds=result['elapsed_seconds'])))


if __name__ == '__main__':main()
