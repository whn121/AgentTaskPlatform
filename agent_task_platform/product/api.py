"""Async-only local API; handlers never trigger an AnyIO/default worker pool."""
from contextlib import asynccontextmanager
import hmac
import json
import logging

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import HTMLResponse, PlainTextResponse

from ..domain.errors import CapacityExceeded, Conflict, InvalidInput, InvalidState, NotFound, StorageUnavailable


def markdown(value):
    """Escape source/model text as literal Markdown, including HTML and lines."""
    import re
    if value is None or value == '':
        return 'Unknown / not provided'
    import html
    text = html.escape(str(value), quote=False).replace('\r', ' ␍ ').replace('\n', ' ⏎ ').replace('\t', ' ⇥ ')
    return re.sub(r'([\\`*_{}\[\]<>#+.!|()~-])', r'\\\1', text)


def render_report(view):
    report = view.get('report')
    if not report:
        return '# Investigation\n\nNo accepted report. Status: ' + markdown(view.get('execution_status')) + '\n'
    body = report['body']['body']
    lines = ['# Investigation', '', 'Outcome: ' + markdown(body.get('outcome')), '',
             'Scope: ' + markdown(body.get('scope')), '']
    def items(title, values):
        lines.extend(['## ' + title, ''])
        lines.extend(['- ' + markdown(value) for value in values] if values else ['Unknown / not provided'])
        lines.append('')
    def references(title, values):
        lines.extend([title + ': ' + (', '.join(markdown(value) for value in values) if values else 'Unknown / not provided'), ''])
    items('Frozen incident scope', [json.dumps(view['incident_scope'], sort_keys=True, ensure_ascii=False)] if view.get('incident_scope') else [])
    lines.extend(['## Observed facts', ''])
    for fact in body.get('observed_facts', []):
        lines.extend([markdown(fact.get('claim_id')) + ': ' + markdown(fact.get('text')), ''])
        references('Sources', fact.get('evidence_refs', []))
    if not body.get('observed_facts'):
        lines.extend(['Unknown / not provided', ''])
    lines.extend(['## Hypotheses', ''])
    for hypothesis in body.get('hypotheses', []):
        lines.extend([markdown(hypothesis.get('text')), ''])
        references('Supporting evidence', hypothesis.get('support_refs', []))
        references('Counterevidence', hypothesis.get('counter_refs', []))
        references('Unresolved questions', hypothesis.get('missing', []))
    if not body.get('hypotheses'):
        lines.extend(['Unknown / not provided', ''])
    for root in body.get('supported_root_causes', []):
        lines.extend(['## Source-supported cause', '', markdown(root.get('cause_id')), '',
                      'Confidence: ' + markdown(root.get('confidence')), ''])
        references('Supporting evidence', root.get('support_refs', []))
        references('Counterevidence', root.get('counter_refs', []))
        references('Verification results', root.get('verification_refs', []))
    if not body.get('supported_root_causes'):
        items('Root cause', [])
    lines.extend(['## Evidence', ''])
    for item in view.get('evidence', []):
        lines.extend(['- ' + markdown(item.get('evidence_id')) + ' — ' + markdown(item.get('source_path')) +
            ':' + markdown(item.get('start_line')) + ' (tool ' + markdown(item.get('tool_attempt_id')) +
            ', acquired ' + markdown(item.get('acquired_at')) + ')',
            '  Applicability: ' + markdown(item.get('applicability')),
            '  Source scope: ' + markdown(json.dumps(item['evidence_scope'], sort_keys=True, ensure_ascii=False) if item.get('evidence_scope') else None),
            '  Excerpt: ' + markdown(item.get('content')), ''])
    if not view.get('evidence'):
        lines.extend(['Unknown / not provided', ''])
    items('Missing evidence and limitations', body.get('missing_evidence', []) + body.get('limitations', []))
    items('Platform validation', [report.get('validation', {}).get('limitation')] if report.get('validation', {}).get('limitation') else [])
    for recommendation in body.get('recommendations', []):
        lines.extend(['## Recommendation — not executed', '', markdown(recommendation.get('change')), '',
            'Execution status: ' + markdown(recommendation.get('execution_status')), '',
            'Validation: ' + markdown(recommendation.get('validation')), '',
            'Rollback: ' + markdown(recommendation.get('rollback')), ''])
    if not body.get('recommendations'):
        items('Recommendations', [])
    return '\n'.join(lines) + '\n'


def create_app(host):
    from importlib.resources import files
    # Load packaged UI once. Request handlers perform no filesystem I/O.
    resources = files('agent_task_platform.product').joinpath('resources')
    ui = {path: (resources.joinpath(name).read_text(encoding='utf-8'), media) for path, name, media in (
        ('/ui', 'ui.html', 'text/html'), ('/ui/app.js', 'ui.js', 'text/javascript'),
        ('/ui/style.css', 'ui.css', 'text/css'))}
    @asynccontextmanager
    async def lifespan(app):
        try:
            await host.start()
            yield
        finally:
            await host.close()

    app = FastAPI(title='AgentTaskPlatform', version='1.0.0', lifespan=lifespan,
                  docs_url=None, redoc_url=None)

    @app.middleware('http')
    async def boundary(request, call_next):
        if request.method == 'GET' and request.url.path in ui:
            from fastapi.responses import Response
            content, media = ui[request.url.path]
            return Response(content, media_type=media, headers={
                'Content-Security-Policy': "default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self'; img-src 'self'; base-uri 'none'; frame-ancestors 'none'; form-action 'none'",
                'X-Content-Type-Options': 'nosniff', 'Cache-Control': 'no-store',
                'Referrer-Policy': 'no-referrer'})
        supplied = request.headers.get('authorization', '')
        if (not host.config.api_token or not hmac.compare_digest(supplied.encode('utf-8'),
                ('Bearer ' + host.config.api_token).encode('utf-8'))):
            return PlainTextResponse('unauthorized', status_code=401)
        try:
            return await call_next(request)
        except Exception as error:
            # Raw provider data, credentials and filesystem details never form
            # an API error body. Specific domain errors are mapped below.
            logging.getLogger('atp.api').error('Request failed (%s)', type(error).__name__)
            return PlainTextResponse('internal error; inspect task error code', status_code=500)

    def mapped(error):
        codes = {CapacityExceeded: 429, Conflict: 409, NotFound: 404, InvalidState: 409,
                 InvalidInput: 400, StorageUnavailable: 503}
        detail = str(error) if isinstance(error, InvalidInput) and str(error) == 'INCIDENT_SCOPE_TOO_LARGE' else type(error).__name__
        return HTTPException(next((code for kind, code in codes.items() if isinstance(error, kind)), 500), detail)

    @app.get('/health')
    async def health():
        return host.health()

    @app.get('/snapshots')
    async def snapshots():
        return [dict(alias=alias, project_id=value[0], snapshot_id=value[1]) for alias, value in host.catalog.items()]

    @app.get('/system')
    async def system():
        return dict(health=host.health(),
            model=dict(name=host.config.provider.model if host.config.provider else None,
                verified=False, status='configured_unverified' if host.config.provider else 'not_configured'),
            sources=[dict(kind=kind, connection='unverified', read_only_permission='unverified')
                for kind in ('logs', 'metrics', 'traces', 'deployments', 'service')],
            snapshots=[dict(alias=alias, project_id=value[0], snapshot_id=value[1],
                **host._snapshot_scopes[alias]) for alias, value in host.catalog.items()])

    @app.post('/events', status_code=202)
    async def submit(request: Request):
        raw = bytearray()
        async for chunk in request.stream():
            raw.extend(chunk)
            if len(raw) > 8192:
                raise HTTPException(413, 'event too large')
        try:
            from ..runtime.decisions import strict_json
            body = strict_json(raw.decode(), max_bytes=8192)
            if (type(body) is not dict or set(body) - {'project_id', 'snapshot', 'incident', 'idempotency_key', 'time_window', 'incident_scope'} or
                    not {'project_id', 'snapshot', 'incident', 'idempotency_key'} <= body.keys()):
                raise InvalidInput('invalid event schema')
            return await host.submit(**body)
        except (InvalidInput, InvalidState, NotFound, Conflict, CapacityExceeded, StorageUnavailable) as error:
            raise mapped(error) from None
        except (UnicodeError, ValueError, TypeError):
            raise HTTPException(400, 'invalid event schema') from None

    @app.get('/tasks')
    async def history(project_id: str, limit: int = 50):
        try:
            return await host.history(project_id, limit=limit)
        except (InvalidInput, InvalidState, StorageUnavailable) as error:
            raise mapped(error) from None

    @app.get('/tasks/{task_id}')
    async def task(task_id: str, project_id: str):
        try:
            return await host.view(task_id, project_id)
        except (NotFound, InvalidState, StorageUnavailable) as error:
            raise mapped(error) from None

    @app.post('/tasks/{task_id}/cancel')
    async def cancel(task_id: str, project_id: str):
        try:
            return await host.cancel(task_id, project_id)
        except (NotFound, InvalidState, StorageUnavailable) as error:
            raise mapped(error) from None

    @app.get('/tasks/{task_id}/report', response_class=PlainTextResponse)
    async def report(task_id: str, project_id: str):
        try:
            return render_report(await host.view(task_id, project_id))
        except (NotFound, InvalidState, StorageUnavailable) as error:
            raise mapped(error) from None

    return app
