"""Shared rendering, local HTTP policy and launcher endpoints."""

from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
import re
import secrets
import sqlite3

from fastapi import APIRouter, Request
from fastapi.exceptions import RequestValidationError
from fastapi.exception_handlers import request_validation_exception_handler
from fastapi.responses import FileResponse, HTMLResponse, JSONResponse, RedirectResponse
from jinja2 import Environment, FileSystemLoader, select_autoescape
from starlette.exceptions import HTTPException as StarletteHTTPException

from .db import ConcurrencyConflict
from .live_summary import LiveSummaryService
from .navigation import RESEARCH_APPS
from .registry import APP_ROOT
from .simulation import SimulationConflict
from .simulation_routes import portfolio_error

TEMPLATES = Environment(loader=FileSystemLoader(APP_ROOT / 'ui/templates'), autoescape=select_autoescape())


def price_display(value, significant_digits=None):
    """Format a price; optional significant digits hide float precision noise."""
    if value is None:
        return 'Unavailable'
    if significant_digits is not None and isinstance(value, float):
        value = format(value, f'.{significant_digits}g')
    try:
        decimal_value = Decimal(str(value))
    except (InvalidOperation, ValueError):
        return str(value)
    if not decimal_value.is_finite():
        return str(value)
    if decimal_value == 0:
        return '0'
    text = format(decimal_value, 'f')
    return text.rstrip('0').rstrip('.') if '.' in text else text


TEMPLATES.filters['price_display'] = price_display
VIEWS = {'overview': 'Action Board', 'overlap': 'Signal Overlap', 'strategies': 'Strategies / Approved Configurations',
         'symbols': 'Symbols / Positions', 'backtests': 'Validated Backtests', 'history': 'History / Audit'}


@dataclass(frozen=True)
class DashboardPages:
    mode: str
    csrf: str
    live_summary: LiveSummaryService

    @property
    def cookie_name(self):
        return 'dashboard_csrf_' + self.mode

    def render(self, name, **context):
        return TEMPLATES.get_template(name).render(
            mode=self.mode, csrf=self.csrf, views=VIEWS, research_apps=RESEARCH_APPS,
            live_apps=self.live_summary.navigation_apps, **context,
        )


def local_host(host):
    match = re.fullmatch(r'(127\.0\.0\.1|localhost|testserver)(?::([0-9]{1,5}))?', host)
    return match is not None and (match[2] is None or 1 <= int(match[2]) <= 65535)


def configure_http(app, pages, control_token):
    render, cookie_name, csrf = pages.render, pages.cookie_name, pages.csrf

    @app.middleware('http')
    async def security(request, call_next):
        portfolio_api = request.url.path.startswith('/api/portfolio/')
        def denied(message,status,code):
            return portfolio_error(code,message,status) if portfolio_api else JSONResponse({'error':message},status_code=status)
        host = request.headers.get('host', '')
        if not local_host(host):
            return denied('Local host required',403,'local_host_required')
        if request.method not in ('GET','HEAD','OPTIONS'):
            try:
                length=int(request.headers.get('content-length','0'))
            except ValueError:
                return denied('Invalid Content-Length',422,'invalid_body')
            if length > 100_000:
                return denied('Request too large',413,'body_too_large')
            origin = request.headers.get('origin')
            expected = f'{request.url.scheme}://{host}'
            if origin != expected:
                return denied('Same-origin request required',403,'same_origin_required')
            token = request.headers.get('x-csrf-token', '')
            if request.url.path == '/api/shutdown':
                valid = control_token and secrets.compare_digest(token, control_token)
            else:
                valid = secrets.compare_digest(token, csrf) and secrets.compare_digest(request.cookies.get(cookie_name,''), csrf)
            if not valid:
                return denied('CSRF validation failed; reload the page.',403,'csrf_denied')
            if portfolio_api:
                chunks=[]
                size=0
                async for chunk in request.stream():
                    size+=len(chunk)
                    if size>100_000:
                        return denied('Request too large',413,'body_too_large')
                    chunks.append(chunk)
                request._body=b''.join(chunks)  # Preserve the bounded body for the downstream parser.
        response = await call_next(request)
        response.headers['Content-Security-Policy'] = "default-src 'self'; script-src 'self'; style-src 'self'; img-src 'self' data:; connect-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'self'"
        response.headers['X-Content-Type-Options'] = 'nosniff'
        response.headers['Referrer-Policy'] = 'same-origin'
        response.headers['Cache-Control'] = (
            'private, no-cache' if request.url.path.startswith('/static/')
            and request.method in {'GET', 'HEAD'} and response.status_code in {200, 304}
            else 'no-store'
        )
        return response

    @app.exception_handler(StarletteHTTPException)
    async def http_error(request, exc):
        if request.url.path.startswith('/api/portfolio/'):
            return portfolio_error('not_found' if exc.status_code==404 else 'request_failed',exc.detail,exc.status_code)
        if request.url.path.startswith('/api/'):
            return JSONResponse({'detail': exc.detail}, status_code=exc.status_code, headers=exc.headers)
        heading = 'Page not found' if exc.status_code == 404 else 'Request could not be completed'
        message = ('The requested Hades page does not exist or may have moved.'
                   if exc.status_code == 404 else str(exc.detail))
        return HTMLResponse(
            render('error.html', status_code=exc.status_code, heading=heading, message=message),
            status_code=exc.status_code,
            headers=exc.headers,
        )

    @app.exception_handler(ValueError)
    async def value_error(request, exc):
        return JSONResponse({'error':str(exc)[:3000]}, status_code=400)

    @app.exception_handler(ConcurrencyConflict)
    async def concurrency_conflict(request, exc):
        return JSONResponse({'error':str(exc)[:3000]}, status_code=409)

    @app.exception_handler(RequestValidationError)
    async def input_error(request,exc):
        if request.url.path.startswith('/api/portfolio/'):
            fields=[{'field':'.'.join(map(str,e['loc'])),'message':e['msg'][:3000]} for e in exc.errors()[:20]]
            return portfolio_error('invalid_settings' if request.url.path.endswith('/settings') else 'invalid_input','Invalid request fields.',fields=fields)
        return await request_validation_exception_handler(request,exc)

    @app.exception_handler(SimulationConflict)
    async def simulation_conflict(request,exc):
        if request.url.path.startswith('/api/portfolio/'):
            return portfolio_error(exc.code,str(exc),409)
        return JSONResponse({'error':str(exc)[:3000]},status_code=409)

    @app.exception_handler(sqlite3.IntegrityError)
    async def constraint_error(request, exc):
        return JSONResponse({'error':'Record conflicts with existing history; reload and review before retrying.'}, status_code=409)


def build_system_router(store, shutdown):
    router = APIRouter()
    mode, clock = store.mode, store.clock

    @router.get('/favicon.ico', include_in_schema=False)
    def favicon():
        return FileResponse(APP_ROOT / 'ui/static/icons/favicon.ico', media_type='image/x-icon')

    @router.get('/')
    @router.get('/live')
    def portfolio_home():
        return RedirectResponse('/portfolio', status_code=307)

    @router.get('/api/health')
    def health(request: Request):
        return {'status':'ok', 'mode':mode, 'now':clock(), 'policy':'demo-source-v1' if mode=='demo' else 'Not configured',
                'runtime_session_id': request.app.state.runtime_session_id}

    @router.post('/api/shutdown')
    def stop():
        if shutdown:
            shutdown()
        return {'message':'Stopping this dashboard and its owned calculation child.'}

    return router
