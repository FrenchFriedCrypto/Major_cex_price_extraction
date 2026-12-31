"""HTTP exports against real position projections and concurrent snapshot reads."""

from concurrent.futures import ThreadPoolExecutor
from datetime import date, timedelta
import csv
import io
import sqlite3
import threading
from contextlib import closing

from engine.output_contracts import SpikeScopeParameterIdentity
from engine.portfolio_models import PlanInput, Reference, SourceBinding
from simulation_fixtures import Harness


def plan(h, publication, n):
    parameter = publication.parameters[0]
    signal = date(2026, 11, 24 if n < 10_000 else 25)
    return PlanInput(app_id='spikescope', methodology_version=publication.methodology_version,
        parameter=parameter.model_dump(mode='json'), source_occurrence={'event_id': f'owned-export-{n}'},
        signal_reference_date=signal, source=SourceBinding(**dict(h.sim.sources['spikescope'], symbol=parameter.symbol)),
        buys=(Reference(reference_date=signal, phase='close'),),
        exit=Reference(reference_date=date(2026, 11, 26 if n < 10_000 else 27), phase='close'))


def test_actual_positions_at_row_and_byte_export_bounds(tmp_path):
    with Harness(tmp_path) as h:
        # The maximum-length valid instrument expands multiple exported JSON
        # fields per lot. Do not depend on the temporary root's path length
        # to cross the separate byte cap.
        publication = h.publish([SpikeScopeParameterIdentity(
            symbol='X' * 36 + 'USDT', window_days=2,
            target_return_pct=20, forward_days=2)])
        assert h.command('start').status_code == 200
        h.clock.at += timedelta(days=3)
        with h.sim.ledger.atomic():
            for n in range(10_000):
                h.sim.ledger.create_plan(plan(h, publication, n))
        base = '/api/portfolio/export?entity=positions&format='
        csv_response = h.client.get(base + 'csv')
        assert csv_response.status_code == 200, csv_response.text[:500]
        assert csv_response.headers['X-Export-Total-Matching'] == '10000'
        assert len(list(csv.reader(io.StringIO(csv_response.text)))) == 10_002
        json_response = h.client.get(base + 'json')
        # This real 10,000-lot cohort fits CSV but its full lossless JSON is
        # larger than the separate byte cap. Both limits must be respected.
        assert json_response.status_code == 413
        assert '32,000,000' in json_response.json()['error']['message']
        assert json_response.json()['error']['current']['total_matching']==10_000
        assert 'Content-Disposition' not in json_response.headers
        h.sim.ledger.create_plan(plan(h, publication, 10_000))
        for name in ('csv', 'json'):
            rejected = h.client.get(base + name)
            assert rejected.status_code == 413
            assert rejected.json()['error']['current']['total_matching'] == 10_001
            assert 'Content-Disposition' not in rejected.headers
        filtered = h.client.get(base + 'json&from=2026-11-25&to=2026-11-25')
        assert filtered.status_code == 200
        assert filtered.json()['metadata']['row_count'] == 1
        assert filtered.json()['rows'][0]['signal_reference_date'] == '2026-11-25'


def test_concurrent_writer_cannot_mix_summary_rows_and_token(tmp_path, monkeypatch):
    with Harness(tmp_path) as h:
        publication = h.publish()
        assert h.command('start').status_code == 200
        h.clock.at += timedelta(days=2)
        h.sim.ledger.create_plan(plan(h, publication, 1))
        initial = h.client.get('/api/portfolio/positions').json()
        reads = h.app.state.simulation_reads
        token = reads.token
        arrived, release = threading.Event(), threading.Event()

        def hold_snapshot(c, completed):
            result = token(c, completed)
            arrived.set()
            assert release.wait(10)
            return result

        with monkeypatch.context() as scoped, ThreadPoolExecutor(max_workers=1) as pool:
            scoped.setattr(reads, 'token', hold_snapshot)
            request = pool.submit(h.client.get, '/api/portfolio/positions')
            try:
                assert arrived.wait(10)
                # Commit a real economic projection while the earlier HTTP
                # request owns its read transaction and has read its revision.
                h.sim.ledger.create_plan(plan(h, publication, 2))
            finally:
                release.set()
            response = request.result(timeout=10)
        assert response.status_code == 200
        assert response.json() == initial
        latest = h.client.get('/api/portfolio/positions').json()
        assert latest['read_token'] != initial['read_token']
        assert latest['data']['summary']['lot_count'] == len(latest['data']['rows']) == 2
        rejected = h.client.get('/api/portfolio/export', params={'entity': 'positions', 'format': 'csv',
            'expected_read_token': initial['read_token']})
        assert rejected.status_code == 409 and 'Content-Disposition' not in rejected.headers


def test_store_unavailable_and_private_shutdown_do_not_write(tmp_path, monkeypatch):
    with Harness(tmp_path) as h:
        h.publish()
        guard = {'Origin': 'http://127.0.0.1', 'X-CSRF-Token': h.app.state.csrf}
        control = h.client.get('/api/portfolio/revision').json()['data']['control']
        assert h.client.post('/api/shutdown', headers=guard).status_code == 403
        with monkeypatch.context() as scoped:
            def unavailable(*args, **kwargs):
                raise sqlite3.OperationalError('test-owned unavailable Store')
            scoped.setattr(h.sim.store, 'connection', unavailable)
            for endpoint in ('overview', 'positions', 'activity', 'health', 'settings', 'revision',
                             'settings/export.json', 'export?entity=positions&format=json'):
                r = h.client.get('/api/portfolio/' + endpoint)
                assert r.status_code == 503 and r.json()['error']['code'] == 'store_unavailable'
                assert r.json()['error']['retryable'] and 'Content-Disposition' not in r.headers
            r = h.client.post('/api/portfolio/control', headers=guard, json={'command': 'start',
                'portfolio_id': control['portfolio_id'], 'control_request_key': 'unavailable-start',
                'expected_control_revision': control['control_revision']})
            assert r.status_code == 503 and r.json()['error']['retryable']
        assert h.client.get('/api/portfolio/revision').json()['data']['control'] == control


def test_concurrent_first_start_is_a_single_durable_identity(tmp_path):
    with Harness(tmp_path) as h:
        h.publish()
        barrier = threading.Barrier(2)

        def start(key):
            barrier.wait(timeout=10)
            return h.command('start', key=key, expected=0, target=None)

        with ThreadPoolExecutor(max_workers=2) as pool:
            pending = [pool.submit(start, f'first-{i}') for i in range(2)]
            results = [future.result(timeout=10) for future in pending]
        # C4 explicitly permits a delayed first Start to no-op against the
        # already-running first portfolio, even with its old revision.
        assert [r.status_code for r in results] == [200, 200]
        assert {r.json()['receipt']['outcome'] for r in results} == {'accepted', 'no_op'}
        current = h.client.get('/api/portfolio/revision').json()['data']['control']
        assert current['control_state'] == 'running' and current['control_revision'] == 1
        with h.sim.store.connection() as c:
            assert c.execute('SELECT COUNT(*) FROM sim_portfolio').fetchone()[0] == 1
            assert c.execute("SELECT COUNT(*) FROM sim_command_receipt WHERE kind='control'").fetchone()[0] == 2
        assert h.command('pause').status_code == 200
        assert h.command('start', expected=0, target=None).status_code == 409
        paused = h.client.get('/api/portfolio/revision').json()['data']['control']
        assert paused['control_state'] == 'paused' and paused['portfolio_id'] == current['portfolio_id']


def test_sqlite_writer_busy_retry_keeps_control_receipt_truthful(tmp_path):
    with Harness(tmp_path) as h:
        h.publish(); assert h.command('start').status_code == 200
        before = h.client.get('/api/portfolio/revision').json()
        control = before['data']['control']
        with closing(sqlite3.connect(h.sim.store.root / 'app.sqlite3')) as blocker:
            blocker.execute('BEGIN IMMEDIATE')
            try:
                response = h.command('pause', key='owned-busy-pause', expected=control['control_revision'])
                assert response.status_code == 503 and response.json()['error']['retryable']
            finally:
                blocker.rollback()
        after = h.client.get('/api/portfolio/revision').json()
        assert after == before
        recovered = h.command('pause', key='owned-busy-pause', expected=control['control_revision'])
        assert recovered.status_code == 200 and recovered.json()['receipt']['outcome']=='accepted'
        assert h.command('pause', key='owned-busy-pause', expected=control['control_revision']).json()['replayed']
