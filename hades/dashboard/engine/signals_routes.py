"""Signals pages, read-only views, history and study exports."""

import csv
import io
import json

from fastapi import APIRouter, HTTPException, Query, Request
from fastapi.responses import HTMLResponse, Response

from .crash_twap_live_view import CrashTwapLiveFilters
from .dip_live_view import DipLiveFilters
from .historical_performance import PublicationRace
from .low_volatility_live_view import LowVolatilityFilters
from .output_contracts import AppId
from .spikescope_live_view import SpikeScopeFilters


def build_signals_router(studies, pages):
    router = APIRouter()
    mode, live_summary = pages.mode, pages.live_summary
    render, cookie_name, csrf = pages.render, pages.cookie_name, pages.csrf
    spikescope_live_view = studies.live_views["spikescope"]
    low_volatility_live_view = studies.live_views["low-volatility"]
    dip_live_view = studies.live_views["dip"]
    crash_twap_live_view = studies.live_views["crash-twap"]
    dip_live_jobs = studies.live_jobs["dip"]
    historical_performance = studies.historical_performance

    @router.get('/api/live/{app_id}/historical-performance/revision')
    def historical_performance_revision(app_id: AppId):
        return historical_performance.revision(app_id)

    @router.get('/api/live/{app_id}/historical-performance')
    def active_historical_performance(app_id: AppId,
                                      expected_publication_version: str = Query(
                                          min_length=64, max_length=64, pattern=r'^[0-9a-f]{64}$')):
        try:
            return historical_performance.metrics(app_id, expected_publication_version)
        except PublicationRace as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc

    @router.get('/signals', response_class=HTMLResponse)
    @router.get('/live/summary', response_class=HTMLResponse)
    def live_summary_page():
        summary = live_summary.summary()
        response = HTMLResponse(render(
            "live_summary.html", title="Live Summary", page_kind="summary",
            summary=summary, applications=summary.applications, application=None,
            application_only=False, dip_history=[],
        ))
        response.set_cookie(cookie_name, csrf, httponly=True, samesite='strict')
        return response

    def dip_filters(q='', state='all', reason='all', analysis='all', threshold='',
                    horizon='', signal_mode='all', crossings='all', sort='buy_desc', page=1, page_size=10):
        return DipLiveFilters.parse(
            query=q, state=state, reason_code=reason, analysis=analysis,
            threshold_fraction=threshold, horizon_days=horizon,
            signal_mode=signal_mode, crossings_only=crossings, sort=sort, page=page, page_size=page_size,
        )

    @router.get('/live/dip', response_class=HTMLResponse)
    def live_dip_page(q='', state='all', reason='all', analysis='all', threshold='',
                      horizon='', signal_mode: str = Query('all', alias='mode'),
                      crossings='all', sort='buy_desc', page: int = Query(1, ge=1),
                      page_size: int = Query(10, ge=1, le=50)):
        filters = dip_filters(q, state, reason, analysis, threshold, horizon,
                              signal_mode, crossings, sort, page, page_size)
        response = HTMLResponse(render(
            'live_dip.html', title='Dip', live_view=dip_live_view.view(filters),
        ))
        response.set_cookie(cookie_name, csrf, httponly=True, samesite='strict')
        return response

    @router.get('/api/live/dip/view')
    def live_dip_view(q='', state='all', reason='all', analysis='all', threshold='',
                      horizon='', signal_mode: str = Query('all', alias='mode'),
                      crossings='all', sort='buy_desc', page: int = Query(1, ge=1),
                      page_size: int = Query(10, ge=1, le=50)):
        return dip_live_view.view(dip_filters(q, state, reason, analysis, threshold,
                                              horizon, signal_mode, crossings, sort, page, page_size))

    @router.get('/api/live/dip/section', response_class=HTMLResponse)
    def live_dip_section(q='', state='all', reason='all', analysis='all', threshold='',
                         horizon='', signal_mode: str = Query('all', alias='mode'),
                         crossings='all', sort='buy_desc', page: int = Query(1, ge=1),
                         page_size: int = Query(10, ge=1, le=50)):
        return render('live_dip_section.html', live_view=dip_live_view.view(
            dip_filters(q, state, reason, analysis, threshold, horizon,
                        signal_mode, crossings, sort, page, page_size)))

    @router.get('/api/live/dip/export')
    def live_dip_export(format='json', q='', state='all', reason='all', analysis='all',
                        threshold='', horizon='', signal_mode: str = Query('all', alias='mode'),
                        crossings='all',
                        sort='buy_desc'):
        if format not in {'json', 'csv'}:
            raise ValueError('export format must be csv or json')
        payload = dip_live_view.export_payload(dip_filters(
            q, state, reason, analysis, threshold, horizon, signal_mode, crossings, sort))
        filename = f'{mode}-dip-live-parameters.{format}'
        if format == 'json':
            data = json.dumps(payload, indent=2, ensure_ascii=False, allow_nan=False)
            media_type = 'application/json'
        else:
            fields = [
                'mode', 'app_id', 'active_shortlist_version', 'methodology_version',
                'source_artifact_sha256', 'source_artifact_generated_at',
                'snapshot_job_id', 'snapshot_run_id', 'snapshot_shortlist_version',
                'snapshot_attached_to_active', 'generated_at', 'calculated_at',
                'expected_completed_candle_date', 'evaluated_completed_candle_date',
                'freshness', 'source_timeframe', 'source_state', 'source_observed_bars',
                'symbol', 'analysis', 'threshold_fraction', 'threshold_percent',
                'horizon_days', 'signal_mode', 'crossings_only', 'parameter_token',
                'research_state', 'raw_state', 'actionable', 'historical',
                'reason_code', 'reason', 'evidence',
            ]
            output = io.StringIO(newline='')
            writer = csv.DictWriter(output, fieldnames=fields)
            writer.writeheader()
            for source in payload['rows']:
                row = dict(source)
                row['evidence'] = json.dumps(row['evidence'], sort_keys=True,
                                             ensure_ascii=False, allow_nan=False)
                escaped = {}
                for key in fields:
                    value = row.get(key)
                    cell = '' if value is None else str(value).lower() if isinstance(value, bool) else str(value)
                    escaped[key] = "'" + cell if cell.startswith(('=', '+', '-', '@', '\t', '\r')) else cell
                writer.writerow(escaped)
            data = output.getvalue()
            media_type = 'text/csv'
        return Response(data, media_type=media_type,
                        headers={'Content-Disposition': f'attachment; filename="{filename}"'})

    def crash_live_filters(request: Request, *, allow_format=False):
        allowed = {'q', 'state', 'reason', 'benchmark', 'horizon', 'sort', 'page',
                   'page_size', 'parameter', 'event', 'event_page', 'candidate_page'}
        if allow_format:
            allowed.add('format')
        names = [key for key, _ in request.query_params.multi_items()]
        if len(names) != len(set(names)):
            raise ValueError('Duplicate Crash TWAP live filter')
        unknown = set(request.query_params) - allowed
        if unknown:
            raise ValueError('Unknown Crash TWAP live filter: ' + ', '.join(sorted(unknown)))
        params = request.query_params
        return CrashTwapLiveFilters.parse(
            q=params.get('q', ''), state=params.get('state', 'all'),
            reason=params.get('reason', 'all'), benchmark=params.get('benchmark', ''),
            horizon=params.get('horizon', ''), sort=params.get('sort', 'buy_desc'),
            page=params.get('page', '1'), page_size=params.get('page_size', '10'),
            parameter=params.get('parameter', ''), event=params.get('event', ''),
            event_page=params.get('event_page', '1'),
            candidate_page=params.get('candidate_page', '1'))

    @router.get('/live/crash-twap', response_class=HTMLResponse)
    def live_crash_twap_page(request: Request):
        response = HTMLResponse(render('live_crash_twap.html', title='Crash TWAP',
                                       live_view=crash_twap_live_view.view(
                                           crash_live_filters(request))))
        response.set_cookie(cookie_name, csrf, httponly=True, samesite='strict')
        return response

    @router.get('/api/live/crash-twap/view')
    def live_crash_twap_view(request: Request):
        return crash_twap_live_view.view(crash_live_filters(request))

    @router.get('/api/live/crash-twap/section', response_class=HTMLResponse)
    def live_crash_twap_section(request: Request):
        return render('live_crash_twap_section.html', live_view=crash_twap_live_view.view(
            crash_live_filters(request)))

    @router.get('/api/live/crash-twap/export')
    def live_crash_twap_export(request: Request):
        format = request.query_params.get('format', 'json')
        if format not in {'json', 'csv'}:
            raise ValueError('export format must be csv or json')
        payload = crash_twap_live_view.export_payload(crash_live_filters(request, allow_format=True))
        filename = f'{mode}-crash-twap-live-parameters.{format}'
        if format == 'json':
            data = json.dumps(payload, indent=2, ensure_ascii=False, allow_nan=False)
            media_type = 'application/json'
        else:
            fields = ['parameter_id', 'benchmark_symbol', 'identity_json',
                      'total_matching_parameters', 'export_truncated', 'export_limit',
                      'forward_window_days',
                      'crash_window_days', 'crash_threshold', 'top_n',
                      'retest_tolerance', 'breadth_threshold', 'altcoin_count',
                      'state', 'actionable', 'reason_code', 'reason',
                      'target_open_date', 'event_count', 'candidate_count']
            output = io.StringIO(newline='')
            writer = csv.DictWriter(output, fieldnames=fields)
            writer.writeheader()
            for row in payload['rows']:
                escaped = {}
                for key in fields:
                    if key == 'identity_json':
                        value = json.dumps(row['identity'], sort_keys=True, separators=(',', ':'))
                    elif key == 'total_matching_parameters':
                        value = payload['total_matching_parameters']
                    elif key == 'export_truncated':
                        value = payload['truncated']
                    elif key == 'export_limit':
                        value = payload['export_limit']
                    else:
                        value = row.get(key)
                    escaped[key] = ("'" + value if value.startswith(('=', '+', '-', '@', '\t', '\r'))
                                    else value) if isinstance(value, str) else value
                writer.writerow(escaped)
            data = output.getvalue()
            media_type = 'text/csv'
        return Response(data, media_type=media_type,
                        headers={'Content-Disposition': f'attachment; filename="{filename}"',
                                 'X-Export-Truncated': str(payload['truncated']).lower(),
                                 'X-Export-Total': str(payload['total_matching_parameters']),
                                 'X-Export-Limit': str(payload['export_limit'])})

    def low_volatility_filters(q='', state='all', reason='all', window='', prior='',
                               percentile='', horizon='', sort='buy_desc', page='1',
                               page_size='50'):
        return LowVolatilityFilters.parse(
            query=q, state=state, reason_code=reason, window=window, prior=prior,
            percentile=percentile, horizon=horizon, sort=sort, page=page,
            page_size=page_size,
        )

    @router.get('/live/low-volatility', response_class=HTMLResponse)
    def live_low_volatility_page(q='', state='all', reason='all', window='', prior='',
                                 percentile='', horizon='', sort='buy_desc', page='1',
                                 page_size='50'):
        filters = low_volatility_filters(q, state, reason, window, prior, percentile,
                                         horizon, sort, page, page_size)
        response = HTMLResponse(render(
            'live_low_volatility.html', title='Low Volatility',
            live_view=low_volatility_live_view.view(filters),
        ))
        response.set_cookie(cookie_name, csrf, httponly=True, samesite='strict')
        return response

    @router.get('/api/live/low-volatility/view')
    def live_low_volatility_view(q='', state='all', reason='all', window='', prior='',
                                 percentile='', horizon='', sort='buy_desc', page='1',
                                 page_size='50'):
        return low_volatility_live_view.view(low_volatility_filters(
            q, state, reason, window, prior, percentile, horizon, sort, page, page_size))

    @router.get('/api/live/low-volatility/section', response_class=HTMLResponse)
    def live_low_volatility_section(q='', state='all', reason='all', window='', prior='',
                                    percentile='', horizon='', sort='buy_desc', page='1',
                                    page_size='50'):
        return render('live_low_volatility_section.html', live_view=low_volatility_live_view.view(
            low_volatility_filters(q, state, reason, window, prior, percentile, horizon,
                                   sort, page, page_size)))

    @router.get('/api/live/low-volatility/history')
    def live_low_volatility_history(page: int = 1, page_size: int = 10):
        return low_volatility_live_view.history(page, page_size)

    @router.get('/api/live/low-volatility/export')
    def live_low_volatility_export(format='json', q='', state='all', reason='all',
                                   window='', prior='', percentile='', horizon='',
                                   sort='buy_desc', page='1', page_size='50'):
        if format not in {'json', 'csv'}:
            raise ValueError('export format must be csv or json')
        filters = low_volatility_filters(q, state, reason, window, prior, percentile,
                                         horizon, sort, page, page_size)
        payload = low_volatility_live_view.export_payload(filters)
        filename = f'{mode}-low-volatility-live-parameters.{format}'
        if format == 'json':
            data = json.dumps(payload, indent=2, ensure_ascii=False, allow_nan=False)
            media_type = 'application/json'
        else:
            fields = [
                'mode', 'app_id', 'active_shortlist_version', 'active_shortlist_published_at',
                'methodology_version', 'source_artifact_sha256',
                'source_artifact_schema_version', 'source_artifact_generated_at',
                'snapshot_job_id', 'snapshot_run_id', 'snapshot_shortlist_version',
                'snapshot_attached_to_active_rows',
                'generated_at', 'calculated_at', 'expected_completed_candle_date',
                'evaluated_completed_candle_date', 'freshness', 'futures_source_state',
                'futures_source_latest_candle_date', 'symbol', 'volatility_window_days',
                'minimum_prior_history_windows', 'percentile_threshold_pct',
                'forward_horizon_days', 'parameter_token', 'research_state',
                'raw_state', 'actionable', 'historical', 'reason_code', 'reason', 'evidence',
            ]
            output = io.StringIO(newline='')
            writer = csv.DictWriter(output, fieldnames=fields)
            writer.writeheader()
            for source in payload['rows']:
                row = dict(source)
                row['evidence'] = json.dumps(row['evidence'], sort_keys=True,
                                             ensure_ascii=False, allow_nan=False)
                escaped = {}
                for key in fields:
                    value = row.get(key)
                    text = '' if value is None else str(value).lower() if isinstance(value, bool) else str(value)
                    escaped[key] = "'" + text if text.startswith(('=', '+', '-', '@', '\t', '\r')) else text
                writer.writerow(escaped)
            data = output.getvalue()
            media_type = 'text/csv'
        return Response(data, media_type=media_type,
                        headers={'Content-Disposition': f'attachment; filename="{filename}"'})

    @router.get('/api/live/summary')
    def live_summary_json():
        return live_summary.summary()

    @router.get('/api/live/summary/section', response_class=HTMLResponse)
    def live_summary_section(app_id:str=''):
        summary = live_summary.summary()
        applications = summary.applications
        application_only = False
        if app_id:
            applications = [item for item in applications if item.app_id == app_id]
            if not applications:
                raise HTTPException(404, 'Unknown live application.')
            application_only = True
        return render(
            'live_summary_section.html',
            summary=summary,
            applications=applications,
            application_only=application_only,
            dip_history=(dip_live_jobs.recent_jobs()[0]
                         if application_only and app_id == 'dip' else []),
        )

    def spikescope_filters(q='', state='all', reason='all', window='', target='', horizon='', sort='buy_desc'):
        return SpikeScopeFilters.parse(
            query=q,
            state=state,
            reason_code=reason,
            window_days=window,
            target_return_pct=target,
            forward_days=horizon,
            sort=sort,
        )

    @router.get('/live/spikescope', response_class=HTMLResponse)
    def live_spikescope_page(q='', state='all', reason='all', window='', target='', horizon='', sort='buy_desc'):
        filters = spikescope_filters(q, state, reason, window, target, horizon, sort)
        response = HTMLResponse(render(
            'live_spikescope.html',
            title='SpikeScope',
            live_view=spikescope_live_view.view(filters),
        ))
        response.set_cookie(cookie_name, csrf, httponly=True, samesite='strict')
        return response

    @router.get('/api/live/spikescope/view')
    def live_spikescope_view(q='', state='all', reason='all', window='', target='', horizon='', sort='buy_desc'):
        return spikescope_live_view.view(
            spikescope_filters(q, state, reason, window, target, horizon, sort)
        )

    @router.get('/api/live/spikescope/section', response_class=HTMLResponse)
    def live_spikescope_section(q='', state='all', reason='all', window='', target='', horizon='', sort='buy_desc'):
        return render(
            'live_spikescope_section.html',
            live_view=spikescope_live_view.view(
                spikescope_filters(q, state, reason, window, target, horizon, sort)
            ),
        )

    @router.get('/api/live/spikescope/export')
    def live_spikescope_export(format='json', q='', state='all', reason='all', window='', target='', horizon='', sort='buy_desc'):
        if format not in {'json', 'csv'}:
            raise ValueError('export format must be csv or json')
        filters = spikescope_filters(q, state, reason, window, target, horizon, sort)
        payload = spikescope_live_view.export_payload(filters)
        filename = f'{mode}-spikescope-live-parameters.{format}'
        if format == 'json':
            data = json.dumps(payload, indent=2, ensure_ascii=False, allow_nan=False)
            media_type = 'application/json'
        else:
            output = io.StringIO(newline='')
            fields = [
                'mode', 'app_id', 'active_shortlist_version', 'methodology_version',
                'generated_at', 'calculated_at', 'evaluated_completed_candle_date',
                'expected_completed_candle_date', 'freshness', 'symbol', 'window_days',
                'target_return_pct', 'forward_days', 'raw_state', 'actionable',
                'historical', 'reason_code', 'reason', 'evidence',
            ]
            writer = csv.DictWriter(output, fieldnames=fields)
            writer.writeheader()
            for source in payload['rows']:
                row = dict(source)
                row['evidence'] = json.dumps(
                    row['evidence'], sort_keys=True, ensure_ascii=False, allow_nan=False
                )
                escaped = {}
                for key in fields:
                    value = row.get(key)
                    if value is None:
                        text = ''
                    elif isinstance(value, bool):
                        text = str(value).lower()
                    else:
                        text = str(value)
                    escaped[key] = "'" + text if text.startswith(('=', '+', '-', '@', '\t', '\r')) else text
                writer.writerow(escaped)
            data = output.getvalue()
            media_type = 'text/csv'
        return Response(
            data,
            media_type=media_type,
            headers={'Content-Disposition': f'attachment; filename="{filename}"'},
        )

    @router.get('/api/live/spikescope/history')
    def live_spikescope_history(page: int = 1, page_size: int = 10):
        return spikescope_live_view.history(page, page_size)

    return router
