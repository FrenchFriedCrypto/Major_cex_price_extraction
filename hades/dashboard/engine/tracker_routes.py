"""Manual Track configuration, records, actions and exports."""

import csv
import io
import json
from urllib.parse import urlencode

from fastapi import APIRouter, HTTPException, Query
from fastapi.responses import HTMLResponse, JSONResponse, Response

from .db import ConcurrencyConflict
from .http_inputs import (TrackCreateInput, TrackSourceInput, TrackerActionEditInput,
                          TrackerActionsInput, TrackerConfigInput, TrackerEventEditInput,
                          TrackerStatusInput, TrackerStepInput)
from .research_routes import escape_csv
from .tracker import PreviewChanged

TRACKER_HISTORY_EXPORT_LIMIT = 10_000


def build_tracker_router(store, tracker, pages):
    router = APIRouter()
    mode = store.mode
    render, cookie_name, csrf = pages.render, pages.cookie_name, pages.csrf

    @router.get('/live/track/configuration', response_class=HTMLResponse)
    def tracker_configuration_page():
        response = HTMLResponse(render(
            'tracker_configuration.html', title='Tracker Configuration',
            tracker_settings=tracker.settings.rows(),
        ))
        response.set_cookie(cookie_name, csrf, httponly=True, samesite='strict')
        return response

    @router.post('/api/live/track/configuration/{application_id}')
    def save_tracker_configuration(application_id: str, body: TrackerConfigInput):
        return tracker.settings.save(application_id, body.buy_notional,
                                     body.expected_version)

    @router.post('/api/live/track/preview')
    def track_preview(body: TrackSourceInput):
        try:
            return tracker.flow.preview(body.app_id, body.job_id, body.parameter, body.event_id)
        except FileNotFoundError as exc:
            raise HTTPException(404, str(exc)) from exc

    @router.post('/api/live/track/records', status_code=201)
    def create_tracked_record(body: TrackCreateInput):
        try:
            return tracker.flow.create(body.app_id, body.job_id, body.parameter,
                                       body.event_id, body.configuration_version,
                                       body.preview_digest, body.title, body.notes)
        except PreviewChanged as exc:
            return JSONResponse({'error': str(exc), 'preview': exc.preview}, status_code=409)
        except ConcurrencyConflict as exc:
            refreshed = tracker.flow.preview(body.app_id, body.job_id,
                                             body.parameter, body.event_id)
            return JSONResponse({'error': str(exc), 'preview': refreshed}, status_code=409)
        except FileNotFoundError as exc:
            raise HTTPException(404, str(exc)) from exc

    @router.get('/live/track', response_class=HTMLResponse)
    def tracked_records_page(page: int = Query(1, ge=1), status: str = 'active',
                             application_id: str = '', search: str = '', due: str = 'all'):
        error = None
        try:
            overview = tracker.overview.page(status=status, application_id=application_id,
                                             search=search, due=due, page=page)
        except ValueError as exc:
            error = str(exc)
            overview = tracker.overview.page()
        query = {key: value for key, value in overview['filters'].items()
                 if value and not (key == 'status' and value == 'active') and
                 not (key == 'due' and value == 'all')}
        previous = '/live/track?' + urlencode({**query, 'page': overview['page'] - 1})
        next_page = '/live/track?' + urlencode({**query, 'page': overview['page'] + 1})
        response = HTMLResponse(render('tracked_records.html', title='Track',
                                       overview=overview, error=error,
                                       previous_href=previous, next_href=next_page),
                                status_code=400 if error else 200)
        response.set_cookie(cookie_name, csrf, httponly=True, samesite='strict')
        return response

    @router.get('/live/track/history', response_class=HTMLResponse)
    def tracked_action_history_page(page: int = Query(1, ge=1),
                                    from_date: str = Query('', alias='from'),
                                    to_date: str = Query('', alias='to'),
                                    application_id: str = '', instrument: str = '',
                                    action_type: str = ''):
        filters = {'from': from_date, 'to': to_date, 'application_id': application_id,
                   'instrument': instrument, 'action_type': action_type}
        error = None
        try:
            history = tracker.editor.history(page, from_date or None, to_date or None,
                                             application_id or None, instrument or None,
                                             action_type or None)
        except ValueError as exc:
            error = str(exc)
            history = {'rows': [], 'total': 0, 'page': 1, 'pages': 1}
        query = {key: value for key, value in filters.items() if value}
        previous = '/live/track/history?' + urlencode({**query, 'page': history['page'] - 1})
        next_page = '/live/track/history?' + urlencode({**query, 'page': history['page'] + 1})
        export_href = '/api/live/track/history/export.csv' + ('?' + urlencode(query) if query else '')
        response = HTMLResponse(render('tracked_action_history.html', title='Action History',
                                       history=history, filters=filters, error=error,
                                       previous_href=previous, next_href=next_page,
                                       export_href=export_href),
                                status_code=400 if error else 200)
        response.set_cookie(cookie_name, csrf, httponly=True, samesite='strict')
        return response

    @router.get('/api/live/track/history/export.csv')
    def export_tracked_action_history(from_date: str = Query('', alias='from'),
                                      to_date: str = Query('', alias='to'),
                                      application_id: str = '', instrument: str = '',
                                      action_type: str = ''):
        history = tracker.editor.history(
            1, from_date or None, to_date or None, application_id or None,
            instrument or None, action_type or None,
            page_size=TRACKER_HISTORY_EXPORT_LIMIT + 1,
        )
        if history['total'] > TRACKER_HISTORY_EXPORT_LIMIT:
            raise HTTPException(
                413, f'{history["total"]} actions match. Narrow the filters to at most '
                     f'{TRACKER_HISTORY_EXPORT_LIMIT:,} actions; no partial CSV was exported.',
            )
        output = io.StringIO(newline='')
        writer = csv.writer(output)
        writer.writerow(('event_id', 'event_title', 'application_id', 'instrument',
                         'action_type', 'actual_amount', 'currency', 'action_time_utc',
                         'remarks'))
        for row in history['rows']:
            writer.writerow(tuple(escape_csv(value) for value in (
                row['event_id'], row['title'], row['application_id'],
                row['instrument_symbol'], row['type'], row['actual_notional'],
                row['currency'], row['actual_at'], row['remarks'],
            )))
        return Response(
            output.getvalue(), media_type='text/csv; charset=utf-8',
            headers={'Content-Disposition': f'attachment; filename="{mode}-track-action-history.csv"',
                     'X-Export-Total-Matching': str(history['total']),
                     'X-Export-Limit': str(TRACKER_HISTORY_EXPORT_LIMIT),
                     'X-Export-Truncated': 'false'},
        )

    @router.patch('/api/live/track/{record_id}')
    def edit_tracked_record(record_id: str, body: TrackerEventEditInput):
        return tracker.editor.update_event(record_id, body.expected_version,
                                           body.title, body.notes)

    @router.patch('/api/live/track/{record_id}/status')
    def set_tracked_record_status(record_id: str, body: TrackerStatusInput):
        return tracker.editor.set_status(record_id, body.expected_version, body.status)

    @router.post('/api/live/track/{record_id}/steps', status_code=201)
    def add_tracked_step(record_id: str, body: TrackerStepInput):
        return tracker.editor.save_step(record_id, body.expected_version, body.model_dump())

    @router.patch('/api/live/track/{record_id}/steps/{step_id}')
    def edit_tracked_step(record_id: str, step_id: str, body: TrackerStepInput):
        return tracker.editor.save_step(record_id, body.expected_version, body.model_dump(), step_id)

    @router.post('/api/live/track/{record_id}/actions', status_code=201)
    def add_tracked_actions(record_id: str, body: TrackerActionsInput):
        return tracker.editor.add_actions(record_id, body.expected_version, body.type,
                                          body.actual_local, body.remarks,
                                          [entry.model_dump() for entry in body.entries],
                                          body.mark_step_done)

    @router.patch('/api/live/track/{record_id}/actions/{action_id}')
    def correct_tracked_action(record_id: str, action_id: str, body: TrackerActionEditInput):
        return tracker.editor.correct_action(record_id, action_id, body.expected_version,
                                             body.type, body.actual_local, body.instrument_id,
                                             body.step_id, body.actual_notional, body.remarks,
                                             body.mark_step_done)

    @router.get('/api/live/track/{record_id}/export.json')
    def export_tracked_record(record_id: str):
        record = tracker.flow.record(record_id)
        if record is None:
            raise HTTPException(404, 'Tracked record was not found.')
        payload = {'export_schema_version': 1, 'mode': mode,
                   'exported_at': store.clock().isoformat(), 'record': record}
        filename_id = ''.join(character for character in record_id
                              if character.isascii() and character.isalnum())[:64] or 'record'
        return Response(
            json.dumps(payload, ensure_ascii=False, allow_nan=False, indent=2),
            media_type='application/json; charset=utf-8',
            headers={'Content-Disposition': f'attachment; filename="{mode}-track-{filename_id}.json"'},
        )

    @router.get('/live/track/{record_id}', response_class=HTMLResponse)
    def tracked_record_page(record_id: str):
        record = tracker.flow.record(record_id)
        if record is None:
            raise HTTPException(404, 'Tracked record was not found.')
        response = HTMLResponse(render('tracked_record.html', title=record['title'],
                                       record=record))
        response.set_cookie(cookie_name, csrf, httponly=True, samesite='strict')
        return response

    return router
