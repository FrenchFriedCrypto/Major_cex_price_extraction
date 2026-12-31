"""Refresh, status, snapshot and cancellation endpoints for the four original Signals apps."""

from fastapi import APIRouter, HTTPException

from .http_inputs import LiveRefreshInput
from .output_contracts import latest_completed_utc_daily_candle


def build_live_job_router(studies, jobs, clock):
    router = APIRouter()
    live_jobs = studies.live_jobs["spikescope"]
    low_volatility_live_jobs = studies.live_jobs["low-volatility"]
    dip_live_jobs = studies.live_jobs["dip"]
    crash_twap_live_jobs = studies.live_jobs["crash-twap"]

    @router.get('/api/live/spikescope/runs/{job_id}/snapshot')
    def spikescope_job_snapshot(job_id: str):
        try:
            return live_jobs.snapshot_for_job(job_id)
        except (FileNotFoundError, ValueError) as exc:
            raise HTTPException(404, str(exc)) from exc

    @router.get('/api/live/low-volatility/runs/{job_id}/snapshot')
    def low_volatility_job_snapshot(job_id: str):
        try:
            return low_volatility_live_jobs.snapshot_for_job(job_id)
        except (FileNotFoundError, ValueError) as exc:
            raise HTTPException(404, str(exc)) from exc

    @router.get('/api/live/dip/runs/{job_id}/snapshot')
    def dip_job_snapshot(job_id: str):
        try:
            return dip_live_jobs.snapshot_for_job(job_id)
        except (FileNotFoundError, ValueError) as exc:
            raise HTTPException(404, str(exc)) from exc

    @router.get('/api/live/crash-twap/runs/{job_id}/snapshot')
    def crash_twap_job_snapshot(job_id: str):
        try:
            return crash_twap_live_jobs.snapshot_for_job(job_id)
        except (FileNotFoundError, ValueError) as exc:
            raise HTTPException(404, str(exc)) from exc

    @router.post('/api/live/spikescope/refresh', status_code=202)
    def refresh_spikescope(body:LiveRefreshInput):
        manifest = studies.shortlists["spikescope"].active()
        if manifest is None:
            raise HTTPException(409, 'No active SpikeScope shortlist is published.')
        job, duplicate = live_jobs.submit(body.request_key, manifest)
        return {
            'job_id':job.job_id,
            'status':job.status,
            'shortlist_version':job.shortlist_version,
            'deduplicated':duplicate,
        }

    @router.get('/api/live/spikescope/status')
    def spikescope_status():
        return live_jobs.status()

    @router.get('/api/live/spikescope/runs/{job_id}')
    def spikescope_run(job_id):
        try:
            return live_jobs.job(job_id)
        except ValueError as exc:
            raise HTTPException(404, str(exc)) from exc

    @router.get('/api/live/spikescope/snapshot/current')
    def spikescope_current_snapshot():
        current = live_jobs.current_snapshot()
        if current is None:
            raise HTTPException(404, 'No current SpikeScope snapshot is available.')
        return current[0]

    @router.post('/api/live/spikescope/runs/{job_id}/cancel', status_code=202)
    def cancel_spikescope(job_id):
        try:
            job = jobs.cancel_live(job_id)
        except ValueError as exc:
            raise HTTPException(404, str(exc)) from exc
        return {
            'job_id':job.job_id,
            'status':job.status,
            'message':'Cancellation requested; coordinator will release the slot.',
        }

    @router.post('/api/live/low-volatility/refresh', status_code=202)
    def refresh_low_volatility(body: LiveRefreshInput):
        manifest = studies.shortlists["low-volatility"].active()
        if manifest is None:
            raise HTTPException(409, 'No active Low Volatility shortlist is published.')
        if manifest.methodology_version != low_volatility_live_jobs.methodology_version:
            raise HTTPException(409, 'Legacy Spot shortlist is historical only. Publish a Futures shortlist before refreshing.')
        job, duplicate = low_volatility_live_jobs.submit(body.request_key, manifest)
        return {
            'job_id': job.job_id, 'status': job.status,
            'shortlist_version': job.shortlist_version, 'deduplicated': duplicate,
        }

    @router.get('/api/live/low-volatility/status')
    def low_volatility_status():
        return low_volatility_live_jobs.status()

    @router.get('/api/live/low-volatility/runs/{job_id}')
    def low_volatility_run(job_id: str):
        try:
            return low_volatility_live_jobs.job(job_id)
        except ValueError as exc:
            raise HTTPException(404, str(exc)) from exc

    @router.get('/api/live/low-volatility/snapshot/current')
    def low_volatility_current_snapshot():
        current = low_volatility_live_jobs.current_snapshot()
        if current is None:
            raise HTTPException(404, 'No current Low Volatility snapshot is available.')
        return current[0]

    @router.post('/api/live/low-volatility/runs/{job_id}/cancel', status_code=202)
    def cancel_low_volatility(job_id: str):
        try:
            job = jobs.cancel_live(job_id, app_id='low-volatility')
        except ValueError as exc:
            raise HTTPException(404, str(exc)) from exc
        return {
            'job_id': job.job_id, 'status': job.status,
            'message': 'Cancellation requested; coordinator will release the slot.',
        }

    @router.post('/api/live/dip/refresh', status_code=202)
    def refresh_dip(body: LiveRefreshInput):
        manifest = studies.shortlists["dip"].active()
        if manifest is None:
            raise HTTPException(409, 'No active Dip shortlist is published.')
        job, duplicate = dip_live_jobs.submit(body.request_key, manifest)
        return {
            'job_id': job.job_id, 'status': job.status,
            'shortlist_version': job.shortlist_version, 'deduplicated': duplicate,
        }

    @router.get('/api/live/dip/status')
    def dip_status():
        return dip_live_jobs.status()

    @router.get('/api/live/dip/history')
    def dip_history(page: int = 1, page_size: int = 10):
        recent, total, page, pages = dip_live_jobs.recent_jobs(page, page_size)
        return {
            'page': page, 'page_size': page_size, 'total': total, 'pages': pages,
            'jobs': [
                {**job.model_dump(mode='json'),
                 'snapshot_href': (f'/api/live/dip/runs/{job.job_id}/snapshot'
                                   if job.snapshot_path else None)}
                for job in recent
            ],
        }

    @router.get('/api/live/dip/runs/{job_id}')
    def dip_run(job_id: str):
        try:
            return dip_live_jobs.job(job_id)
        except ValueError as exc:
            raise HTTPException(404, str(exc)) from exc

    @router.get('/api/live/dip/snapshot/current')
    def dip_current_snapshot():
        current = dip_live_jobs.current_snapshot()
        if current is None:
            raise HTTPException(404, 'No current Dip snapshot is available.')
        return current[0]

    @router.post('/api/live/dip/runs/{job_id}/cancel', status_code=202)
    def cancel_dip(job_id: str):
        try:
            job = jobs.cancel_live(job_id, app_id='dip')
        except ValueError as exc:
            raise HTTPException(404, str(exc)) from exc
        return {
            'job_id': job.job_id, 'status': job.status,
            'message': 'Cancellation requested; coordinator will release the slot.',
        }

    @router.post('/api/live/crash-twap/refresh', status_code=202)
    def refresh_crash_twap(body: LiveRefreshInput):
        manifest = studies.shortlists["crash-twap"].active()
        if manifest is None:
            raise HTTPException(409, 'No active Crash TWAP shortlist is published.')
        job, duplicate = crash_twap_live_jobs.submit(body.request_key, manifest)
        return {
            'job_id': job.job_id, 'status': job.status,
            'shortlist_version': job.shortlist_version, 'deduplicated': duplicate,
        }

    @router.get('/api/live/crash-twap/status')
    def crash_twap_status():
        status = crash_twap_live_jobs.status()
        expected = latest_completed_utc_daily_candle(clock())
        status['source_freshness'] = studies.health["crash-twap"].source_health(expected)
        return status

    @router.get('/api/live/crash-twap/history')
    def crash_twap_history(page: int = 1, page_size: int = 10):
        recent, total, page, pages = crash_twap_live_jobs.recent_jobs(page, page_size)
        return {
            'page': page, 'page_size': page_size, 'total': total, 'pages': pages,
            'jobs': [
                {**job.model_dump(mode='json'),
                 'snapshot_href': (f'/api/live/crash-twap/runs/{job.job_id}/snapshot'
                                   if job.snapshot_path else None)}
                for job in recent
            ],
        }

    @router.get('/api/live/crash-twap/runs/{job_id}')
    def crash_twap_run(job_id: str):
        try:
            return crash_twap_live_jobs.job(job_id)
        except ValueError as exc:
            raise HTTPException(404, str(exc)) from exc

    @router.get('/api/live/crash-twap/snapshot/current')
    def crash_twap_current_snapshot():
        current = crash_twap_live_jobs.current_snapshot()
        if current is None:
            raise HTTPException(404, 'No current Crash TWAP snapshot is available.')
        return current[0]

    @router.post('/api/live/crash-twap/runs/{job_id}/cancel', status_code=202)
    def cancel_crash_twap(job_id: str):
        try:
            job = jobs.cancel_live(job_id, app_id='crash-twap')
        except ValueError as exc:
            raise HTTPException(404, str(exc)) from exc
        return {
            'job_id': job.job_id, 'status': job.status,
            'message': 'Cancellation requested; coordinator will release the slot.',
        }

    return router
