"""Legacy dashboard views, demo operations and exports."""

import csv
import io
import json
from typing import Literal

from fastapi import APIRouter, HTTPException
from fastapi.responses import HTMLResponse, Response

from .contracts import ManualFill
from .dashboard_http import VIEWS
from .http_inputs import ConfigInput, EvaluationInput, FillInput, NoteInput
from .views import action_rows, filtered, overlap_rows, strategy_rows, symbol_rows


def build_legacy_router(store, jobs, pages):
    router = APIRouter()
    mode, clock = store.mode, store.clock
    render, cookie_name, csrf = pages.render, pages.cookie_name, pages.csrf

    def get_rows(view, q='', status='', intent='', group='', freshness='all'):
        if view == 'overview':
            rows = action_rows(store)
        elif view == 'overlap':
            return filtered(overlap_rows(store, intent or 'enter_long', group, freshness), q)
        elif view == 'strategies':
            rows = strategy_rows(store)
        elif view == 'symbols':
            rows = symbol_rows(store)
        elif view == 'history':
            return store.history_page(q,status,page_size=None)[0]
        elif view == 'backtests':
            rows = []
        else:
            raise HTTPException(404)
        return filtered(rows, q, status, intent if view=='overview' else '', group)

    @router.get('/legacy', response_class=HTMLResponse)
    def legacy_index():
        response = HTMLResponse(render('legacy_index.html', title='Legacy / Testing'))
        response.set_cookie(cookie_name, csrf, httponly=True, samesite='strict')
        return response

    @router.get('/view/{view}', response_class=HTMLResponse)
    @router.get('/live/{view}', response_class=HTMLResponse)
    def page(view='overview'):
        if view not in VIEWS:
            raise HTTPException(404)
        groups = {g.id:g.model_dump() for cfg in store.configs() for g in cfg.settings.groups}
        response = HTMLResponse(render('index.html', view=view, strategies=[s for s in strategy_rows(store) if s['config']], groups=list(groups.values())))
        response.set_cookie(cookie_name, csrf, httponly=True, samesite='strict')
        return response

    @router.get('/api/section/{view}', response_class=HTMLResponse)
    def section(view, q='', status='', intent='', group='', freshness='all', page:int=1, page_size:int=8):
        page_size = max(1, min(50,page_size))
        if view=='history':
            page_rows,total,page,pages=store.history_page(q[:200],status,page,page_size)
            rows=page_rows
        else:
            rows = get_rows(view, q[:200], status, intent, group, freshness)
            total=len(rows)
            pages = max(1,(total+page_size-1)//page_size)
            page = max(1,min(page,pages))
            page_rows=rows[(page-1)*page_size:page*page_size]
        all_actions = action_rows(store)
        counts = {s:sum(a['status']==s for a in all_actions) for s in ('Ready · demo','Conflict','Needs review','Stale','Unavailable')}
        jobs_list = store.active_runs()
        matrix_columns = sorted({i for r in rows for i in r.get('instances', {})}) if view=='overlap' else []
        return render('section.html', view=view, rows=page_rows, total=total, page=page, pages=pages, matrix_columns=matrix_columns,
                      counts=counts, now=clock().isoformat(), jobs=jobs_list, intent=intent or 'enter_long')

    @router.get('/api/contributors/{row_id}/{category}', response_class=HTMLResponse)
    def contributors(row_id, category, intent='enter_long'):
        row = next((r for r in overlap_rows(store,intent) if r['id']==row_id),None)
        if not row or category not in row['categories']:
            raise HTTPException(404)
        return render('contributors.html', category=category, contributors=row['categories'][category])

    @router.get('/api/run/{run_id}')
    def run(run_id):
        return store.run(run_id)

    @router.post('/api/evaluate', status_code=202)
    def evaluate(body:EvaluationInput):
        run, duplicate = store.submit(body.instance_id, body.scenario, body.request_key)
        return {'run_id':run.run_id, 'status':run.status, 'deduplicated':duplicate}

    @router.post('/api/cancel/{run_id}', status_code=202)
    def cancel(run_id):
        store.demo_only()
        jobs.cancel(run_id)
        return {'message':'Cancellation requested; coordinator will release the slot.'}

    @router.post('/api/config/{instance}')
    def config(instance, body:ConfigInput):
        return store.save_config(instance,body.settings,body.expected_version)

    @router.post('/api/note')
    def note(body:NoteInput):
        return store.audit('note',body.target,{'text':body.text},key=body.request_key)

    @router.post('/api/ack/{action_id}')
    def acknowledge(action_id):
        return store.audit('acknowledgement',action_id,{'text':'Reviewed by user. No execution or holding change.'},key='ack-'+action_id)

    @router.post('/api/fill')
    def fill(body:FillInput):
        return store.fill(ManualFill.model_validate({**body.model_dump(), 'recorded_at':clock()}))

    @router.post('/api/backup')
    def backup():
        path = store.backup()
        return {'message':f'Consistent {mode} SQLite database only backup saved; external simulator evidence is not included.',
                'kind':'sqlite_database_only', 'path':str(path)}

    @router.post('/api/reset-demo')
    def reset_demo():
        store.reset_demo()
        return {'message':'Synthetic demo reset explicitly. Real database untouched.'}

    @router.get('/api/export/{view}')
    def export(view, format:Literal['csv','json']='json', q='', status='', intent='', group='', freshness='all'):
        rows = get_rows(view,q,status,intent,group,freshness)
        if format == 'json':
            data = json.dumps({'schema_version':1,'mode':mode,'synthetic':mode=='demo','exported_at':clock().isoformat(),'rows':rows}, indent=2)
            mime='application/json'
        else:
            out = io.StringIO(newline='')
            writer=csv.writer(out)
            writer.writerow(['mode','synthetic','id','status','record_json'])
            for r in rows:
                values=[mode,str(mode=='demo'),r.get('id',''),r.get('status',''),json.dumps(r)]
                writer.writerow(["'"+v if v.startswith(('=','+','-','@','\t','\r')) else v for v in values])
            data=out.getvalue()
            mime='text/csv'
        return Response(data,media_type=mime,headers={'Content-Disposition':f'attachment; filename="{mode}-{view}.{format}"'})

    return router
