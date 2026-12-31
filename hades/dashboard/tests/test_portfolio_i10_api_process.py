"""I10 HTTP/Store contracts and owned child lifetime integration."""

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path
import csv
import io
import json
import os
import socket
import subprocess
import sys
import threading
import time

from starlette.testclient import TestClient
import pytest
from engine.portfolio import activity_text_code

from engine.simulation_contracts import CalculationRequest
from simulation_fixtures import Clock, Harness, isolated_app


def revision(h):
    return h.client.get('/api/portfolio/revision').json()


def saved(h):
    with h.sim.store.connection() as c:
        return list(c.iterdump())


def test_http_read_write_replay_revision_and_export(tmp_path):
    with Harness(tmp_path) as h:
        setup = revision(h)
        original = saved(h)
        for _ in range(2):
            for view in ('overview', 'positions', 'activity', 'settings', 'health', 'revision',
                         'settings/export.json', 'export?entity=positions&format=json',
                         'export?entity=positions&format=csv'):
                response = h.client.get('/api/portfolio/' + view)
                assert response.status_code == 200, response.text
        assert saved(h) == original
        assert revision(h)['state_revision'] == setup['state_revision'] == 0
        settings = h.client.get('/api/portfolio/settings').json()['data']
        assert len(settings['extensions']) == 4
        assert settings['extensions'][0]['label'] == 'Daily market data updater'
        assert settings['market_updater']['state'] == 'disabled'
        assert all(not value['available'] and not value['required_for_local_simulation'] for value in settings['extensions'])
        assert h.client.get('/', follow_redirects=False).headers['location'] == '/portfolio'
        assert h.client.get('/live', follow_redirects=False).headers['location'] == '/portfolio'
        assert h.client.get('/signals').status_code == 200
        assert h.client.get('/live/summary').status_code == 200
        assert h.client.get('/legacy').status_code == 200

        h.publish()
        started = h.command('start').json()['current']
        portfolio = started['portfolio_id']
        headers = {'Origin': 'http://127.0.0.1', 'X-CSRF-Token': h.app.state.csrf}
        endpoint = '/api/portfolio/settings'
        before = revision(h)
        payload = dict(settings_request_key='i10-race-a', expected_operational_revision=1,
                       calculation_timeout_seconds=30)
        gate = threading.Barrier(2)

        def submit(body):
            gate.wait(timeout=5)
            return h.client.post(endpoint, json=body, headers=headers)

        second = {**payload, 'settings_request_key': 'i10-race-b', 'calculation_timeout_seconds': 60}
        with ThreadPoolExecutor(max_workers=2) as pool:
            responses = list(pool.map(submit, (payload, second)))
        assert sorted(r.status_code for r in responses) == [200, 409]
        winner = next(i for i, r in enumerate(responses) if r.status_code == 200)
        accepted = responses[winner].json()['current']
        conflict = responses[1 - winner].json()['error']
        assert conflict['code'] == 'settings_revision_conflict'
        assert conflict['current']['calculation_timeout_seconds'] == accepted['calculation_timeout_seconds']
        assert conflict['current']['operational_revision'] == 2
        assert revision(h)['state_revision'] == before['state_revision'] + 1
        replay = h.client.post(endpoint, json=(payload, second)[winner], headers=headers)
        assert replay.status_code == 200 and replay.json()['replayed'] is True
        unchanged = saved(h)
        for bad in (True, 1.5, 0, 901):
            assert h.client.post(endpoint, json={**payload, 'calculation_timeout_seconds': bad}, headers=headers).status_code == 422
        assert h.client.post(endpoint, json={**payload, 'fixed_policy': {}}, headers=headers).status_code == 422
        assert h.client.post(endpoint, json=payload).status_code == 403
        assert h.client.post(endpoint, json=payload, headers={**headers, 'Origin': 'http://localhost'}).status_code == 403
        assert h.client.post(endpoint, content=b' ' * 100_001, headers={**headers, 'Content-Type': 'application/json'}).status_code == 413
        assert h.client.get('/api/portfolio/positions?page_size=51').status_code == 422
        assert h.client.get('/api/portfolio/positions?page=1&page=2').status_code == 422
        assert h.client.get('/api/portfolio/export?entity=positions&format=json&page=1').status_code == 422
        assert saved(h) == unchanged
        stale = h.client.get('/api/portfolio/positions', params={'expected_read_token': before['read_token']})
        assert stale.status_code == 409 and stale.json()['error']['code'] == 'read_revision_conflict'
        assert stale.json()['error']['current']['read_token'] == revision(h)['read_token']

        h.clock.at = datetime(2026, 11, 25, 12, tzinfo=timezone.utc)
        h.catch_up()
        table = h.client.get('/api/portfolio/positions?app_id=spikescope').json()
        assert table['data']['pagination']['total_matching'] == 1
        lot, = table['data']['rows']
        assert lot['filled_buy_notional_usdt'] == '100' and lot['entry_fees_usdt'] == '0.1'
        fill, = h.client.get('/api/portfolio/activity?kind=fill').json()['data']['rows']
        assert (fill['lot_id'], fill['side'], fill['volume_usdt'], fill['fee_usdt'], fill['reference_precision']) == (
            lot['lot_id'], 'buy', '100', '0.1', 'date')
        export = h.client.get('/api/portfolio/export?entity=positions&format=json&app_id=spikescope')
        assert export.status_code == 200
        assert export.json()['metadata']['row_count'] == 1
        assert export.json()['rows'][0]['lot_id'] == lot['lot_id']
        assert export.json()['summary'] == table['data']['summary']
        csv_result = h.client.get('/api/portfolio/export?entity=positions&format=csv&app_id=spikescope')
        assert csv_result.status_code == 200
        assert len(list(csv.reader(io.StringIO(csv_result.text)))) == 3
        assert 'attachment;' in csv_result.headers['content-disposition']
        populated = saved(h)
        for path in ('positions/' + lot['lot_id'], 'positions/' + lot['lot_id'] + '/export.json',
                     'baskets/' + lot['basket_event_id'], 'health', 'settings', 'activity'):
            assert h.client.get('/api/portfolio/' + path).status_code == 200
        assert saved(h) == populated

        paused = h.command('pause', key='i10-pause').json()['current']
        assert paused['control_state'] == 'paused' and not paused['permits']['capture'] and paused['permits']['exits']
        h.clock.at = datetime(2026, 11, 27, 12, tzinfo=timezone.utc)
        h.catch_up()
        rows = h.client.get('/api/portfolio/positions').json()['data']['rows']
        assert len(rows) == 1 and rows[0]['position_state'] == 'closed'
        assert rows[0]['net_realized_pnl_usdt'] == '59.74'
        assert h.command('stop').json()['current']['control_state'] == 'stopped'
        assert h.command('start').json()['current']['portfolio_id'] == portfolio
        assert h.command('pause', key='i10-pause', expected=paused['control_revision'] - 1).json()['replayed'] is True
        assert revision(h)['data']['control']['control_state'] == 'running'
        before_midnight = revision(h)
        h.clock.at += timedelta(days=1)
        after_midnight = revision(h)
        assert before_midnight['state_revision'] == after_midnight['state_revision']
        assert before_midnight['read_token'] != after_midnight['read_token']


def test_actual_activity_export_row_and_byte_bounds(tmp_path):
    with Harness(tmp_path) as h:
        with h.sim.store.connection(True) as c:
            # Small independent saved bookkeeping rows; no fake fills or
            # external work is necessary to exercise the actual export boundary.
            row = ('control', None, None, None, None, None, '2026-11-25T12:00:00+00:00', None)
            message_code = activity_text_code(c, 'fixture')
            insert_activity = """INSERT INTO sim_activity
                (id,origin,kind,app_id,lot_id,basket_id,symbol,attempt_id,processed_at,reference_date,body,message_code)
                VALUES(?,?,?,?,?,?,?,?,?,?,?,?)"""
            c.executemany(insert_activity,
                          [(f'{i:032x}', f'owned-export-{i}', *row, '{}', message_code)
                           for i in range(10_000)])
        url = '/api/portfolio/export?entity=activity&format=json'
        full = h.client.get(url)
        assert full.status_code == 200 and full.json()['metadata']['row_count'] == 10_000
        assert len(full.json()['rows']) == 10_000
        csv_export = h.client.get(url.replace('format=json', 'format=csv'))
        assert csv_export.status_code == 200
        assert len(list(csv.reader(io.StringIO(csv_export.text)))) == 10_002
        with h.sim.store.connection(True) as c:
            c.execute(insert_activity,
                      (f'{10_000:032x}', 'owned-export-over', *row, '{}', message_code))
        rejected = h.client.get(url)
        assert rejected.status_code == 413 and 'content-disposition' not in rejected.headers
        with h.sim.store.connection(True) as c:
            c.execute("DELETE FROM sim_activity WHERE origin='owned-export-over'")
            c.execute('UPDATE sim_activity SET message_code=?', (activity_text_code(c, 'Δ' * 3000),))
        byte_rejected = h.client.get(url)
        assert byte_rejected.status_code == 413 and 'content-disposition' not in byte_rejected.headers
        assert 'UTF-8 bytes' in byte_rejected.json()['error']['message']
        from engine.portfolio_exports import BYTE_LIMIT, ExportLimit, _json_bytes
        empty = len(_json_bytes({'text': ''}, 1))
        assert len(_json_bytes({'text': 'a' * (BYTE_LIMIT - empty)}, 1)) == BYTE_LIMIT
        with pytest.raises(ExportLimit, match='UTF-8 bytes'):
            _json_bytes({'text': 'a' * (BYTE_LIMIT - empty + 1)}, 1)


def test_actual_worker_requires_live_parent_pipe(tmp_path):
    app = Path(__file__).resolve().parents[1]
    now = datetime(2026, 11, 25, tzinfo=timezone.utc)
    request = CalculationRequest(attempt_id='a' * 32, portfolio_id='b' * 32, mode='demo',
                                 app_id='spikescope', requested_at=now, assessment_at=now,
                                 scopes=(), prices=())
    req, result = tmp_path / 'request.json', tmp_path / 'output.json'
    req.write_text(request.model_dump_json(), encoding='utf-8')
    argv = [sys.executable, '-B', '-m', 'engine.simulation_worker', str(req), str(result)]
    with subprocess.Popen(argv, cwd=app, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE) as child:
        child.stdin.close()
        code = child.wait(timeout=20)
        assert code == 70, child.stderr.read().decode(errors='replace')
    assert not result.exists()
    with subprocess.Popen(argv, cwd=app, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE) as child:
        code = child.wait(timeout=20)
        assert code == 0, child.stderr.read().decode(errors='replace')
    output = json.loads(result.read_text(encoding='utf-8'))
    assert output['attempt_id'] == request.attempt_id
    assert Path(output['interpreter']).resolve() == Path(sys.executable).resolve()


def test_owned_timeout_reaps_only_child_and_retry_uses_new_snapshot(tmp_path, monkeypatch):
    with Harness(tmp_path) as h:
        h.publish()
        assert h.command('start').status_code == 200
        h.sim.settings(dict(settings_request_key='timeout-first', expected_operational_revision=1,
                            calculation_timeout_seconds=1))
        h.clock.at = datetime(2026, 11, 25, 12, tzinfo=timezone.utc)
        h.sim.cycle()
        pending = h.sim.pending()
        assert pending['timeout_seconds'] == 1
        # Substitute only the external calculation process with an owned slow
        # interpreter. Actual deadline, termination, persistence and retry run.
        real_popen = subprocess.Popen
        children = []

        def slow_child(argv, **options):
            assert argv[0] == str(Path(sys.executable).resolve())
            child = real_popen([sys._base_executable, '-B', '-c', 'import time; time.sleep(30)'], **options)
            children.append(child)
            return child

        with real_popen([sys._base_executable, '-B', '-c', 'import time; time.sleep(30)']) as sentinel:
            try:
                with monkeypatch.context() as scoped:
                    scoped.setattr(subprocess, 'Popen', slow_child)
                    h.app.state.jobs.domain = 'simulation'
                    try:
                        h.sim.execute(pending, h.app.state.jobs)
                    finally:
                        h.app.state.jobs.domain = None
                assert sentinel.poll() is None
                assert len(children) == 1 and children[0].poll() is not None
                assert h.app.state.jobs.child is None
            finally:
                sentinel.terminate()
                sentinel.wait(timeout=5)
        with h.sim.store.connection() as c:
            attempt = c.execute('SELECT state,error,timeout_seconds FROM sim_attempt WHERE id=?', (pending['id'],)).fetchone()
            assert attempt['state'] == 'failed' and 'timeout' in attempt['error'] and attempt['timeout_seconds'] == 1
            work = c.execute('SELECT state,failure_count,next_due_at FROM sim_work WHERE kind=\'strategy\' ORDER BY due_at LIMIT 1').fetchone()
            assert work['state'] == 'retry' and work['failure_count'] == 1
            assert datetime.fromisoformat(work['next_due_at']) == h.clock.at + timedelta(seconds=5)
            assert c.execute('SELECT COUNT(*) FROM sim_fill').fetchone()[0] == 0
        h.sim.settings(dict(settings_request_key='timeout-second', expected_operational_revision=2,
                            calculation_timeout_seconds=60))
        h.clock.at += timedelta(seconds=5)
        h.catch_up()
        with h.sim.store.connection() as c:
            assert c.execute('SELECT timeout_seconds FROM sim_attempt WHERE id=?', (pending['id'],)).fetchone()[0] == 1
            assert c.execute('SELECT COUNT(*) FROM sim_attempt WHERE timeout_seconds=60 AND state=\'completed\'').fetchone()[0] >= 1
            assert c.execute('SELECT COUNT(*) FROM sim_fill').fetchone()[0] == 1


def test_real_output_acceptance_rollback_and_durable_fresh_attempt_retry(tmp_path):
    with Harness(tmp_path) as h:
        h.publish()
        assert h.command('start').status_code == 200
        h.clock.at = datetime(2026, 11, 25, 12, tzinfo=timezone.utc)
        with h.sim.store.connection(True) as c:
            c.execute("CREATE TRIGGER owned_i10_fee_failure BEFORE INSERT ON sim_fee BEGIN SELECT RAISE(ABORT,'fixture fee failure'); END")
        for count, delay in enumerate((5, 15, 60, 300, 900, 900), 1):
            h.catch_up()
            with h.sim.store.connection() as c:
                attempts = c.execute("SELECT id,output_path FROM sim_attempt WHERE state='failed'").fetchall()
                assert len(attempts) == count
                assert all(row['output_path'] is None for row in attempts)
                work = c.execute("SELECT failure_count,next_due_at FROM sim_work WHERE state IN ('retry','blocked_retryable')").fetchone()
                assert work['failure_count'] == count
                assert datetime.fromisoformat(work['next_due_at']) == h.clock.at + timedelta(seconds=delay)
                assert not c.execute("SELECT 1 FROM sim_file_reference").fetchone()
                for table in ('sim_lot', 'sim_fill', 'sim_fee', 'sim_funding'):
                    assert c.execute(f'SELECT COUNT(*) FROM {table}').fetchone()[0] == 0
                assert not c.execute("SELECT 1 FROM sim_activity WHERE kind IN ('capture','fill')").fetchone()
            h.clock.at += timedelta(seconds=delay)
        with h.sim.store.connection(True) as c:
            c.execute('DROP TRIGGER owned_i10_fee_failure')
        h.catch_up()
        with h.sim.store.connection() as c:
            posted, = c.execute('SELECT attempt_id FROM sim_fill').fetchone()
            assert posted not in {row['id'] for row in attempts}
            assert c.execute('SELECT state FROM sim_attempt WHERE id=?', (posted,)).fetchone()[0] == 'completed'
            for table in ('sim_lot', 'sim_fill', 'sim_fee', 'sim_funding'):
                assert c.execute(f'SELECT COUNT(*) FROM {table}').fetchone()[0] == 1


def test_legacy_held_output_is_not_replayed_after_restart(tmp_path, monkeypatch):
    with Harness(tmp_path) as h:
        h.clock.at = datetime(2026, 11, 24, 12, tzinfo=timezone.utc)
        h.publish()
        assert h.command('start').status_code == 200
        h.clock.at += timedelta(days=1)
        accept = h.sim._accept_result
        interrupted = []

        def pause(attempt, data):
            interrupted.append(attempt)
            # A previously installed version could have persisted this result.
            output = h.sim.paths(attempt)[1]
            output.write_bytes(data)
            assert h.command('pause').status_code == 200
            return accept(attempt, data)

        with monkeypatch.context() as scoped:
            scoped.setattr(h.sim, '_accept_result', pause)
            h.catch_up()
        old, = interrupted
        output = h.sim.paths(old)[1]
        with h.sim.store.connection(True) as c:
            assert c.execute('SELECT state FROM sim_attempt WHERE id=?', (old,)).fetchone()[0] == 'interrupted'
            c.execute("UPDATE sim_attempt SET state='held',output_path=? WHERE id=?", (output.relative_to(h.sim.store.root).as_posix(), old))
            c.execute("UPDATE sim_work SET state='pending_ingestion' WHERE work_key IN (SELECT work_key FROM sim_attempt_work WHERE attempt_id=?)", (old,))
        clock = h.clock
    # Existing legacy files may still be present, but they are not input to acceptance.
    output.write_bytes(b'invalid legacy result')
    app = isolated_app(tmp_path, clock)
    from test_i10_adapter_acceptance import drain
    with TestClient(app, base_url='http://127.0.0.1') as client:
        sim = app.state.simulation
        with sim.store.connection() as c:
            assert c.execute('SELECT state FROM sim_attempt WHERE id=?', (old,)).fetchone()[0] == 'interrupted'
            assert c.execute('SELECT COUNT(*) FROM sim_fill').fetchone()[0] == 0
        control = client.get('/api/portfolio/revision').json()['data']['control']
        client.get('/portfolio')
        response = client.post('/api/portfolio/control', headers={'Origin':'http://127.0.0.1','X-CSRF-Token':app.state.csrf}, json={
            'command':'resume','portfolio_id':control['portfolio_id'],'expected_control_revision':control['control_revision'],'control_request_key':'legacy-fresh-resume'})
        assert response.status_code == 200, response.text
        drain(app)
        with sim.store.connection() as c:
            assert c.execute('SELECT state FROM sim_attempt WHERE id=?', (old,)).fetchone()[0] == 'interrupted'
            assert c.execute('SELECT COUNT(*) FROM sim_fill').fetchone()[0] == 1
            assert c.execute('SELECT attempt_id FROM sim_fill').fetchone()[0] != old
            assert not c.execute('SELECT 1 FROM sim_file_reference').fetchone()


def test_background_without_browser_and_restart_catchup(tmp_path):
    def await_financial_state(sim, predicate):
        deadline = time.monotonic() + 25
        while time.monotonic() < deadline:
            with sim.store.connection() as c:
                if predicate(c) and not c.execute("SELECT 1 FROM sim_attempt WHERE state IN ('pending','running')").fetchone():
                    return
            time.sleep(0.05)
        raise AssertionError('owned background coordinator did not reach the expected saved state')

    with Harness(tmp_path, start_jobs=True) as h:
        h.publish()
        started = h.command('start').json()['current']
        h.clock.at = datetime(2026, 11, 25, 12, tzinfo=timezone.utc)
        h.sim.wake.set()
        # No HTTP requests after the initial control. Observe saved rows only.
        await_financial_state(h.sim, lambda c: c.execute('SELECT COUNT(*) FROM sim_fill').fetchone()[0] == 1)
        with h.sim.store.connection() as c:
            lot = c.execute('SELECT id FROM sim_lot').fetchone()[0]
        clock = h.clock
        jobs = h.app.state.jobs
    assert jobs.thread is not None and not jobs.thread.is_alive() and jobs.child is None
    # Simulate the machine being asleep across the original exit day and an
    # ordinary server restart with unchanged running intent and first day.
    clock.at = datetime(2026, 11, 27, 12, tzinfo=timezone.utc)
    app = isolated_app(tmp_path, clock, start_jobs=True)
    with TestClient(app, base_url='http://127.0.0.1') as client:
        sim = app.state.simulation
        await_financial_state(sim, lambda c: c.execute("SELECT 1 FROM sim_leg WHERE lot_id=? AND side='sell' AND status='filled'", (lot,)).fetchone())
        detail = client.get('/api/portfolio/positions/' + lot).json()['data']
        assert detail['position_state'] == 'closed' and detail['net_realized_pnl_usdt'] == '59.74'
        control = client.get('/api/portfolio/revision').json()['data']['control']
        assert control['portfolio_id'] == started['portfolio_id']
        assert control['first_eligible_strategy_day'] == started['first_eligible_strategy_day']
        with sim.store.connection() as c:
            assert c.execute('SELECT COUNT(*) FROM sim_fill WHERE lot_id=?', (lot,)).fetchone()[0] == 2
    assert not app.state.jobs.thread.is_alive() and app.state.jobs.child is None


def test_restarted_launcher_actual_loopback_continues_original_source(tmp_path):
    # Relative to the real UTC date so this actual launcher regression does not
    # rely on a fake system clock or become a long catch-up on later runs.
    today = datetime.now(timezone.utc).date()
    first = datetime.combine(today - timedelta(days=9), datetime.min.time())
    signal_day = today - timedelta(days=3)
    exit_day = today - timedelta(days=1)
    clock = Clock()
    clock.at = datetime.combine(today - timedelta(days=4), datetime.min.time(), timezone.utc)
    with Harness(tmp_path, clock=clock, omit=(exit_day.isoformat(),), candle_first=first) as h:
        h.publish()
        started = h.command('start').json()['current']
        clock.at = datetime.combine(today - timedelta(days=2), datetime.min.time(), timezone.utc)
        h.catch_up()
        h.sim.manifests['spikescope'].deactivate()
        row, = h.client.get('/api/portfolio/positions').json()['data']['rows']
        assert row['signal_reference_date'] == signal_day.isoformat()
        assert row['position_state'] == 'open'
        lot = row['lot_id']
    target = tmp_path / 'runtime'
    from test_i10_adapter_acceptance import append
    from test_simulation_i10_integration import daily
    append(tmp_path / 'perpetual', '1d', 'TESTUSDT', list(daily(exit_day.isoformat(), [16])))
    from launch import request, stop
    with socket.socket() as sock:
        sock.bind(('127.0.0.1', 0))
        port = sock.getsockname()[1]
    app = Path(__file__).resolve().parents[1]
    env = os.environ.copy()
    for name in ('SPIKE_SWEEP_DB_PATH', 'LOW_VOLATILITY_SWEEP_DB_PATH',
                 'DIP_SWEEP_DB_PATH', 'CRASH_TWAP_SWEEP_DB_PATH'):
        env[name] = str(tmp_path / 'absent-research.duckdb')
    argv = [sys.executable, '-B', str(app / 'launch.py'), 'serve', '--mode', 'real', '--no-auto-update',
            '--runtime-root', str(target), '--port', str(port)]
    url = f'http://127.0.0.1:{port}'
    log = tmp_path / 'launcher.log'
    control = target / 'real-instance.json'
    with log.open('wb') as diagnostics:
        child = subprocess.Popen(argv, cwd=app, env=env, stdin=subprocess.DEVNULL,
                                 stdout=diagnostics, stderr=diagnostics)
        try:
            deadline = time.monotonic() + 25
            while time.monotonic() < deadline and child.poll() is None:
                if control.is_file():
                    try:
                        record = json.loads(control.read_text(encoding='utf-8'))
                        health = request(url + '/api/health')
                        # On Windows the venv redirector can have a different
                        # PID from the runtime it launched. Bind readiness to
                        # the fresh root, port, mode and session instead.
                        if (Path(record['runtime_root']).resolve() == target.resolve()
                                and record['port'] == port and record['mode'] == health['mode'] == 'real'
                                and record['runtime_session_id'] == health['runtime_session_id']):
                            break
                    except (OSError, ValueError, KeyError):
                        pass
                time.sleep(.1)
            else:
                pytest.fail('owned launcher readiness was not reached')
            while time.monotonic() < deadline and child.poll() is None:
                detail = request(url + '/api/portfolio/positions/' + lot)['data']
                if detail['position_state'] == 'closed':
                    break
                time.sleep(.1)
            else:
                pytest.fail('restarted launcher did not post the original exit')
            assert detail['net_realized_pnl_usdt'] == '59.74'
            assert detail['plan']['exit']['reference_date'] == exit_day.isoformat()
            assert detail['plan']['source']['declared_root'] == str((tmp_path / 'perpetual').resolve())
            assert len(detail['fills']) == 2
            state = request(url + '/api/portfolio/revision')['data']['control']
            assert state['portfolio_id'] == started['portfolio_id']
            stop('real', runtime_root=target)
            assert child.wait(timeout=10) == 0
            assert not control.exists()
        finally:
            if child.poll() is None:
                try:
                    stop('real', runtime_root=target)
                    child.wait(timeout=10)
                except (OSError, SystemExit, subprocess.TimeoutExpired):
                    child.terminate()
                    child.wait(timeout=5)
