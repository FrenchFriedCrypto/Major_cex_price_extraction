"""Shared real child admission, actual maintenance pages, and owned process races."""

from datetime import date, timedelta
import json
from pathlib import Path
import subprocess
import sys
import threading
import time

import pytest

from engine import output_contracts as contracts
from engine.portfolio_models import PlanInput, Reference, SourceBinding, leg_key
from portfolio_fixtures import crash_parameter
from simulation_fixtures import Clock, Harness
from test_simulation_i10_integration import daily, instant, positions, publish, write_market


def test_real_maintenance_drains_both_page_limits(tmp_path):
    clock = Clock()
    clock.at = instant('2026-11-24') + timedelta(hours=12)
    crash = contracts.CrashTwapParameterIdentity.model_validate(crash_parameter(1))
    write_market(tmp_path / 'perpetual', '1d', {'AAAUSDT': list(daily('2026-11-25', [10, 12]))})
    with Harness(tmp_path, clock=clock) as h:
        publish(h, 'crash-twap', crash, replay='2026-11-24')
        assert h.command('start').status_code == 200
        clock.at += timedelta(days=3)
        source = SourceBinding(**dict(h.sim.sources['crash-twap'], symbol='AAAUSDT'))
        ledger = h.sim.ledger
        with ledger.atomic():
            for i in range(310):
                p = PlanInput(app_id='crash-twap', methodology_version=crash.methodology_version,
                    parameter=crash.model_dump(mode='json'), source_occurrence={
                        'parent_event_id': f'crash-twap-event-page-{i}', 'candidate_symbol': 'AAAUSDT'},
                    signal_reference_date=date(2026, 11, 24), source=source,
                    buys=(Reference(reference_date=date(2026, 11, 25), phase='open'),),
                    exit=Reference(reference_date=date(2026, 12, 2), phase='close'))
                lot = ledger.create_plan(p)['lot_id']
                if i < 205:
                    ledger.post_buy(leg_key(lot, 'buy', 0), '10')
        h.sim.manifests['crash-twap'].deactivate()
        h.catch_up(limit=30)
        with h.sim.store.connection() as c:
            attempts = [json.loads(r[0]) for r in c.execute("SELECT request_json FROM sim_attempt WHERE kind='maintenance' ORDER BY rowid")]
            legs = [q['key'] for r in attempts for q in r['prices'] if q['kind'] == 'leg']
            marks = [q['key'] for r in attempts for q in r['prices'] if q['kind'] == 'mark']
            assert [sum(q['kind'] == 'leg' for q in r['prices']) for r in attempts][:2] == [100, 5]
            assert max(sum(q['kind'] == 'mark' for q in r['prices']) for r in attempts) == 200
            assert len(legs) == len(set(legs)) == 105
            assert len(marks) == len(set(marks)) == 310
            assert c.execute('SELECT COUNT(*) FROM sim_fill').fetchone()[0] == 310
            assert c.execute('SELECT COUNT(*) FROM sim_mark').fetchone()[0] == 310
            assert c.execute('SELECT COUNT(*) FROM sim_fee').fetchone()[0] == 310
            assert c.execute('SELECT COUNT(*) FROM sim_funding').fetchone()[0] == 310
        summary = h.client.get('/api/portfolio/overview').json()['data']['summary']
        assert summary['lot_count'] == 310 and summary['price_coverage_ratio'] == '1'
        assert summary['marked_value_usdt'] == '37200' and summary['total_net_pnl_usdt'] == '6169'
        h.catch_up()
        assert h.client.get('/api/portfolio/overview').json()['data']['summary'] == summary


def test_actual_mixed_fifo_contention_demo_and_real_isolated(tmp_path, monkeypatch):
    clock = Clock()
    clock.at = instant('2026-11-24') + timedelta(hours=12)
    with Harness(tmp_path / 'demo', clock=clock, mode='demo') as h, Harness(tmp_path / 'real', clock=clock) as real:
        h.publish()
        from test_i10_adapter_acceptance import append
        append(h.root / 'perpetual', '1d', 'VOLUSDT', list(daily('2026-11-18', [10, 11] * 5)))
        manifest = publish(h, 'low-volatility', contracts.LowVolatilityParameterIdentity(
            symbol='VOLUSDT', volatility_window_days=2, minimum_prior_history_windows=2,
            percentile_threshold_pct=0, forward_horizon_days=15))
        real.publish()
        assert h.command('start').status_code == real.command('start').status_code == 200
        clock.at += timedelta(days=1)
        jobs = h.app.state.jobs
        config = next(cfg for cfg in h.sim.store.configs() if cfg.settings.enabled)
        synthetic, replay = h.sim.store.submit(config.instance_id, 'normal', 'fifo-synthetic')
        assert not replay
        service = jobs.live_services['low-volatility']
        live, replay = service.submit('fifo-live', manifest)
        assert not replay
        h.sim.cycle()
        assert h.sim.pending()
        order = []

        def observe(domain, call):
            def wrapped(*args):
                assert jobs.domain == domain
                assert jobs.child is None
                order.append(domain)
                return call(*args)
            return wrapped

        monkeypatch.setattr(jobs, 'execute', observe('synthetic', jobs.execute))
        monkeypatch.setattr(jobs, 'execute_live', observe('live', jobs.execute_live))
        monkeypatch.setattr(h.sim, 'execute', observe('simulation', h.sim.execute))
        # Admission has already occurred; enter the ordinary FIFO loop, not
        # startup's abandoned-job recovery (which correctly interrupts these).
        jobs.thread = threading.Thread(target=jobs.loop, name='owned-i10-coordinator')
        jobs.thread.start()
        try:
            real.catch_up()
            deadline = time.monotonic() + 30
            while time.monotonic() < deadline:
                with h.sim.store.connection() as c:
                    if (c.execute('SELECT COUNT(*) FROM sim_fill').fetchone()[0] == 1
                            and c.execute("SELECT COUNT(*) FROM sim_attempt WHERE state IN ('pending','running')").fetchone()[0] == 0
                            and jobs.domain is None):
                        break
                time.sleep(.05)
            else:
                pytest.fail('owned demo queue did not become idle')
        finally:
            jobs.stop_event.set()
            h.sim.wake.set()
            jobs.thread.join(timeout=12)
            assert not jobs.thread.is_alive() and jobs.child is None
        assert order[:3] == ['synthetic', 'live', 'simulation']
        assert h.sim.store.run(synthetic.run_id).status == 'completed'
        assert service.job(live.job_id).status == 'completed'
        assert len(positions(h.client)) == len(positions(real.client)) == 1
        demo_lot, real_lot = positions(h.client)[0], positions(real.client)[0]
        assert demo_lot['lot_id'] != real_lot['lot_id']
        assert demo_lot['filled_buy_notional_usdt'] == real_lot['filled_buy_notional_usdt'] == '100'
        assert h.sim.store.root != real.sim.store.root


@pytest.mark.parametrize('kind', ['strategy', 'maintenance'])
def test_stop_during_actual_child_keeps_attempt_timeout_and_blocks_acceptance(tmp_path, monkeypatch, kind):
    clock = Clock()
    clock.at = instant('2026-11-24') + timedelta(hours=12)
    with Harness(tmp_path, clock=clock) as h:
        h.publish()
        assert h.command('start').status_code == 200
        clock.at += timedelta(days=1)
        if kind == 'maintenance':
            h.catch_up()
            h.sim.manifests['spikescope'].deactivate()
            clock.at += timedelta(days=2)
        h.sim.cycle()
        attempt = h.sim.pending()
        assert attempt and attempt['kind'] == kind and attempt['timeout_seconds'] == 600
        jobs = h.app.state.jobs
        started, release = threading.Event(), threading.Event()
        real_popen = subprocess.Popen
        children = []

        def owned_popen(argv, **kwargs):
            child = real_popen(argv, **kwargs)
            jobs.child = child
            children.append(child)
            started.set()
            if not release.wait(10):
                child.terminate()
                child.wait(timeout=5)
                raise RuntimeError('test control barrier timed out')
            return child

        def run():
            jobs.domain = 'simulation'
            try:
                h.sim.execute(attempt, jobs)
            finally:
                jobs.domain = None

        with monkeypatch.context() as scoped:
            scoped.setattr(subprocess, 'Popen', owned_popen)
            worker = threading.Thread(target=run)
            worker.start()
            try:
                assert started.wait(10)
                assert children[0].poll() is None
                h.sim.settings({'settings_request_key': 'inflight-timeout', 'expected_operational_revision': 1,
                                'calculation_timeout_seconds': 45})
                begin = time.monotonic()
                assert h.command('stop').status_code == 200
                with h.sim.store.connection() as c:
                    assert c.execute('SELECT timeout_seconds FROM sim_attempt WHERE id=?', (attempt['id'],)).fetchone()[0] == 600
                    assert c.execute('SELECT control_state FROM sim_portfolio').fetchone()[0] == 'stopping'
            finally:
                release.set()
                worker.join(12)
                if worker.is_alive():
                    jobs.stop_child()
                    worker.join(5)
                assert not worker.is_alive()
        assert time.monotonic() - begin < 12
        assert children[0].poll() is not None and jobs.child is None
        with h.sim.store.connection() as c:
            assert c.execute('SELECT control_state FROM sim_portfolio').fetchone()[0] == 'stopped'
            assert c.execute('SELECT COUNT(*) FROM sim_fill').fetchone()[0] == (1 if kind == 'maintenance' else 0)
        assert h.command('start').status_code == 200
        # Held-output ingestion can be metadata-only before the next physical
        # admission; exercise multiple ordinary deterministic scheduler cycles.
        from test_i10_adapter_acceptance import drain
        drain(h.app)
        with h.sim.store.connection() as c:
            assert c.execute('SELECT COUNT(*) FROM sim_fill').fetchone()[0] == (2 if kind == 'maintenance' else 1)
            assert c.execute('SELECT COUNT(*) FROM sim_fee').fetchone()[0] == (2 if kind == 'maintenance' else 1)


@pytest.mark.parametrize('boundary',['inflight','after_output'])
def test_actual_worker_parent_dies_inflight_then_recover(tmp_path,boundary):
    psutil = pytest.importorskip('psutil')
    clock = Clock()
    clock.at = instant('2026-11-24') + timedelta(hours=12)
    with Harness(tmp_path, clock=clock) as h:
        h.publish()
        assert h.command('start').status_code == 200
        clock.at += timedelta(days=1)
        h.sim.cycle()
        attempt = h.sim.pending()
        request, output, _ = h.sim.paths(attempt['id'])
        # Simulate process loss after the durable running-state commit, before
        # output registration. The actual calculation child is unmodified.
        with h.sim.store.connection(True) as c:
            c.execute("UPDATE sim_attempt SET state='running',started_at=? WHERE id=?", (h.sim.now(), attempt['id']))
        ready = tmp_path / 'owned-parent.json'
        parent_code = '''import json, os, subprocess, sys, time
from pathlib import Path
child = subprocess.Popen([sys.executable, '-B', '-m', 'engine.simulation_worker', sys.argv[1], sys.argv[2]], stdin=subprocess.PIPE, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
Path(sys.argv[3]).write_text(json.dumps({'parent': os.getpid(), 'child': child.pid}), encoding='utf-8')
while child.poll() is None: time.sleep(.02)
time.sleep(30)
'''
        parent = subprocess.Popen([sys.executable, '-B', '-c', parent_code, str(request), str(output), str(ready)],
                                  cwd=Path(__file__).resolve().parents[1], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        identities = None
        try:
            deadline = time.monotonic() + 10
            while not ready.exists() and time.monotonic() < deadline:
                time.sleep(.02)
            identities = json.loads(ready.read_bytes())
            owner = psutil.Process(identities['parent'])
            assert owner.pid == parent.pid or owner.pid in {p.pid for p in psutil.Process(parent.pid).children(recursive=True)}
            child = psutil.Process(identities['child'])
            assert owner.pid in {p.pid for p in child.parents()}
            descendants = [child, *child.children(recursive=True)]
            assert child.is_running() and not output.exists()
            if boundary=='after_output':
                # The real calculation completes but its owning parent dies
                # before any registration transaction. The valid file alone
                # must never become financial/progress authority on restart.
                deadline=time.monotonic()+15
                while not output.exists() and time.monotonic()<deadline:
                    time.sleep(.02)
                assert output.exists()
                from engine.simulation_contracts import CalculationResult
                assert CalculationResult.model_validate_json(output.read_bytes()).attempt_id==attempt['id']
            owner.terminate()
            parent.wait(timeout=8)
            _, alive = psutil.wait_procs(descendants, timeout=15)
            assert not alive, 'calculation child must exit on real parent pipe EOF'
            assert output.exists()==(boundary=='after_output')
        finally:
            if parent.poll() is None:
                parent.terminate()
                parent.wait(timeout=5)
        with h.sim.store.connection() as c:
            assert c.execute('SELECT COUNT(*) FROM sim_fill').fetchone()[0] == 0
            assert c.execute('SELECT output_path FROM sim_attempt WHERE id=?', (attempt['id'],)).fetchone()[0] is None
    from simulation_fixtures import isolated_app
    from starlette.testclient import TestClient
    from test_i10_adapter_acceptance import drain
    app = isolated_app(tmp_path, clock)
    with TestClient(app, base_url='http://127.0.0.1') as client:
        drain(app)
        clock.at += timedelta(seconds=5)
        drain(app)
        assert len(positions(client)) == 1
        with app.state.store.connection() as c:
            assert c.execute('SELECT state FROM sim_attempt WHERE id=?', (attempt['id'],)).fetchone()[0] == 'interrupted'
            assert c.execute('SELECT COUNT(*) FROM sim_fill').fetchone()[0] == 1
            assert c.execute('SELECT attempt_id FROM sim_fill').fetchone()[0] != attempt['id']
            assert c.execute("SELECT COUNT(*) FROM sim_file_reference WHERE attempt_id=? AND role='pending_output'",(attempt['id'],)).fetchone()[0]==0


def test_due_filter_keeps_exact_mark_refresh_rollover_and_source_retry(tmp_path):
    from test_i10_adapter_acceptance import append
    clock = Clock()
    clock.at = instant('2026-11-24') + timedelta(hours=12)
    with Harness(tmp_path, clock=clock, omit=('2026-11-26',)) as h:
        h.publish()
        assert h.command('start').status_code == 200
        clock.at += timedelta(days=1)
        h.catch_up()
        h.sim.manifests['spikescope'].deactivate()

        def count():
            with h.sim.store.connection() as c:
                return c.execute("SELECT COUNT(*) FROM sim_attempt WHERE kind='maintenance'").fetchone()[0]

        n = count()
        clock.at += timedelta(seconds=299, milliseconds=999)
        h.catch_up()
        assert count() == n
        clock.at += timedelta(milliseconds=1)
        h.catch_up()
        assert count() == n + 1
        clock.at = instant('2026-11-26') - timedelta(seconds=1)
        h.catch_up()
        n = count()
        clock.at += timedelta(seconds=2)
        h.catch_up()
        assert count() == n + 1
        lot, = positions(h.client)
        assert lot['mark_reference_date'] == '2026-11-25'
        clock.at = instant('2026-11-27') + timedelta(hours=12)
        h.catch_up()
        assert positions(h.client)[0]['position_state'] == 'open'
        n = count()
        append(tmp_path / 'perpetual', '1d', 'TESTUSDT', list(daily('2026-11-26', [16])))
        clock.at += timedelta(seconds=59)
        h.catch_up()
        assert count() == n and positions(h.client)[0]['position_state'] == 'open'
        clock.at += timedelta(seconds=1)
        h.catch_up()
        closed, = positions(h.client)
        assert closed['position_state'] == 'closed' and closed['net_realized_pnl_usdt'] == '59.74'


@pytest.mark.parametrize('damage', ['malformed', 'wrong_attempt'])
def test_actual_producer_output_rejected_before_acceptance_and_retried(tmp_path, monkeypatch, damage):
    clock = Clock()
    clock.at = instant('2026-11-24') + timedelta(hours=12)
    with Harness(tmp_path, clock=clock) as h:
        h.publish()
        assert h.command('start').status_code == 200
        clock.at += timedelta(days=1)
        accept = h.sim._accept_result
        rejected = []

        def change(attempt, data):
            if not rejected:
                rejected.append(attempt)
                if damage == 'malformed':
                    data = b'{'
                else:
                    body = json.loads(data)
                    body['attempt_id'] = '0' * 32
                    data = json.dumps(body).encode()
            return accept(attempt, data)

        with monkeypatch.context() as scoped:
            scoped.setattr(h.sim, '_accept_result', change)
            h.catch_up()
        with h.sim.store.connection() as c:
            assert c.execute('SELECT state FROM sim_attempt WHERE id=?', (rejected[0],)).fetchone()[0] == 'failed'
            assert c.execute("SELECT COUNT(*) FROM sim_file_reference WHERE attempt_id=? AND role='pending_output'", (rejected[0],)).fetchone()[0] == 0
            assert c.execute('SELECT COUNT(*) FROM sim_fill').fetchone()[0] == 0
            assert c.execute('SELECT COUNT(*) FROM sim_outcome WHERE disposition IN (\'captured\',\'no_signal\')').fetchone()[0] == 0
        clock.at += timedelta(seconds=5)
        h.catch_up()
        assert len(positions(h.client)) == 1
        with h.sim.store.connection() as c:
            assert c.execute('SELECT COUNT(*) FROM sim_fill').fetchone()[0] == 1


def test_stop_grace_reaps_owned_slow_child_without_financial_acceptance(tmp_path, monkeypatch):
    clock = Clock()
    clock.at = instant('2026-11-24') + timedelta(hours=12)
    with Harness(tmp_path, clock=clock) as h:
        h.publish(); assert h.command('start').status_code == 200
        clock.at += timedelta(days=1)
        h.sim.cycle(); attempt = h.sim.pending()
        real_popen = subprocess.Popen
        started = threading.Event()
        jobs = h.app.state.jobs
        children = []

        def slow(argv, **options):
            child = real_popen([sys._base_executable, '-B', '-c', 'import time; time.sleep(30)'], **options)
            jobs.child = child
            children.append(child); started.set()
            return child

        def work():
            jobs.domain = 'simulation'
            try:
                h.sim.execute(attempt, jobs)
            finally:
                jobs.domain = None

        with real_popen([sys._base_executable, '-B', '-c', 'import time; time.sleep(30)']) as sentinel:
            try:
                with monkeypatch.context() as scoped:
                    scoped.setattr(subprocess, 'Popen', slow)
                    worker = threading.Thread(target=work)
                    worker.start()
                    try:
                        assert started.wait(10)
                        begin=time.monotonic(); assert h.command('stop').status_code==200
                        worker.join(13)
                        assert not worker.is_alive()
                        elapsed=time.monotonic()-begin
                        assert 5.8 <= elapsed <= 13
                        assert children[0].poll() is not None and sentinel.poll() is None
                    finally:
                        if worker.is_alive():
                            jobs.stop_child(); worker.join(5)
            finally:
                sentinel.terminate(); sentinel.wait(timeout=5)
        with h.sim.store.connection() as c:
            assert c.execute('SELECT control_state FROM sim_portfolio').fetchone()[0]=='stopped'
            assert c.execute('SELECT state FROM sim_attempt WHERE id=?',(attempt['id'],)).fetchone()[0]=='interrupted'
            assert c.execute('SELECT COUNT(*) FROM sim_fill').fetchone()[0]==0


@pytest.mark.parametrize('stream,size', [('stderr', 512001), ('stdout', 32000001)])
def test_actual_pipe_or_diagnostic_bound_reaps_owned_process_and_retries(tmp_path,monkeypatch,stream,size):
    clock=Clock(); clock.at=instant('2026-11-24')+timedelta(hours=12)
    with Harness(tmp_path,clock=clock) as h:
        h.publish(); assert h.command('start').status_code==200
        clock.at+=timedelta(days=1); h.sim.cycle(); attempt=h.sim.pending()
        popen=subprocess.Popen; children=[]
        def noisy(argv,**kwargs):
            child=popen([sys._base_executable,'-B','-c',
                f'import sys,time; sys.{stream}.write("x"*{size}); sys.{stream}.flush(); time.sleep(30)'],**kwargs)
            children.append(child); return child
        with monkeypatch.context() as scoped:
            scoped.setattr(subprocess,'Popen',noisy)
            h.app.state.jobs.domain='simulation'
            try:
                h.sim.execute(attempt,h.app.state.jobs)
            finally:
                h.app.state.jobs.domain=None
        assert children[0].poll() is not None and h.app.state.jobs.child is None
        with h.sim.store.connection() as c:
            row=c.execute('SELECT state,error FROM sim_attempt WHERE id=?',(attempt['id'],)).fetchone()
            assert row['state']=='failed' and 'exceeded its bound' in row['error']
            assert c.execute('SELECT COUNT(*) FROM sim_fill').fetchone()[0]==0
        clock.at+=timedelta(seconds=5); h.catch_up()
        assert len(positions(h.client))==1


def test_four_study_mixed_health_matches_authoritative_work(tmp_path, monkeypatch):
    import lib_candle
    from serve_i10_fixture import matrix_fixture
    from starlette.testclient import TestClient
    from test_i10_adapter_acceptance import drain

    clock=Clock(); app=matrix_fixture(tmp_path,clock); sim=app.state.simulation
    with TestClient(app,base_url='http://127.0.0.1') as client:
        client.get('/portfolio')
        headers={'Origin':'http://127.0.0.1','X-CSRF-Token':app.state.csrf}
        assert client.post('/api/portfolio/control',headers=headers,json={'command':'start','portfolio_id':None,
            'expected_control_revision':0,'control_request_key':'health-start'}).status_code==200
        for stage in ('publish','capture'):
            assert client.post('/__i10_fixture/'+stage,headers=headers).status_code==200
        first=client.get('/api/portfolio/health').json()['data']
        unpublished={'combined-twap','combined-twap-long-short','intraday-spike','intraday-dip-spike-combined',
                     'spike-twap','vol-threshold','vol-threshold-directional','high-volatility-short','spike-price-short'}
        assert {a['selection_state'] for a in first['applications'] if a['app_id'] not in unpublished}=={'selected'}
        assert {a['selection_state'] for a in first['applications'] if a['app_id'] in unpublished}=={'no_publication'}
        # A real later gap/invalid bar in one app must not erase its earlier
        # successful checkpoint or obstruct the other app's held result.
        con=lib_candle.connect_path(lib_candle.db_path_for_interval('1d',data_dir=tmp_path/'perpetual'),read_only=False)
        try:
            con.execute("UPDATE candles SET close=0 WHERE symbol='VOLUSDT' AND open_time='2026-11-27'")
        finally:
            con.close()
        clock.at=instant('2026-11-28')+timedelta(hours=12)
        sim.next_app='low-volatility'
        sim.cycle()
        # A mark may be admitted before strategy; process ordinary work until
        # its actual native missing-input result has been accepted.
        for _ in range(10):
            pending=sim.pending()
            assert pending
            app.state.jobs.domain='simulation'
            try:
                sim.execute(pending,app.state.jobs)
            finally:
                app.state.jobs.domain=None
            state=next(a for a in client.get('/api/portfolio/health').json()['data']['applications'] if a['app_id']=='low-volatility')
            if state['selection_state']=='unavailable':
                break
            sim.next_app='low-volatility'
            sim.cycle()
        else:
            pytest.fail('native Low Volatility gap did not become visible')
        assert state['last_success_day']=='2026-11-26' and state['oldest_unresolved_day']=='2026-11-27'
        # Hold a distinct later candidate and separately interrupt its peer's
        # committed pointer projection; maintenance remains permitted paused.
        assert client.post('/__i10_fixture/hold',headers=headers).status_code==200
        dip=sim.manifests['dip']; write=dip._atomic_write
        def fail_pointer(path,body):
            if path==dip.active_path:
                raise OSError('owned projection write failure')
            return write(path,body)
        with monkeypatch.context() as scoped:
            scoped.setattr(dip,'_atomic_write',fail_pointer)
            with pytest.raises(OSError,match='projection write failure'):
                dip.deactivate()
            clock.at=instant('2026-12-02')+timedelta(hours=12)
            drain(app)
            health=client.get('/api/portfolio/health').json()['data']
            assert 'pending_ingestion_count' not in health and health['pending_projection_count']==1
            with sim.store.connection() as c:
                assert c.execute("SELECT 1 FROM sim_attempt WHERE app_id='crash-twap' AND state='interrupted'").fetchone()
            assert health['blocked_price_leg_count']>=1
            assert health['updater_notice']=='Daily market data updater: disabled'
            assert health['market_updater']['enabled'] is False
            assert health['resources']['worker_memory_bytes'] is None
            with sim.store.connection() as c:
                assert health['resources']['sqlite_main_bytes']==c.execute('PRAGMA page_count').fetchone()[0]*c.execute('PRAGMA page_size').fetchone()[0]
                for a in health['applications']:
                    progress=c.execute("SELECT resolved_day,last_success_day FROM sim_progress WHERE app_id=? AND scope_key='app'",(a['app_id'],)).fetchone()
                    assert (a['resolved_day'],a['last_success_day'])==tuple(progress)
                    assert a['source_waiting_work_count']==c.execute("SELECT COUNT(*) FROM sim_work WHERE app_id=? AND state='waiting_source'",(a['app_id'],)).fetchone()[0]
                    expected={r[0]:r[1] for r in c.execute('SELECT position_state,COUNT(*) FROM sim_read_lot WHERE app_id=? GROUP BY position_state',(a['app_id'],))}
                    assert a['position_state_counts']==expected
        sim.cycle()
        assert client.get('/api/portfolio/health').json()['data']['pending_projection_count']==0


def test_unexplained_changed_launch_source_blocks_capture_not_saved_original_exit(tmp_path):
    from simulation_fixtures import isolated_app, candles
    from starlette.testclient import TestClient
    from test_i10_adapter_acceptance import drain
    clock=Clock(); clock.at=instant('2026-11-24')+timedelta(hours=12)
    with Harness(tmp_path,clock=clock) as h:
        h.publish(); assert h.command('start').status_code==200
        clock.at+=timedelta(days=1); h.catch_up()
        lot,=positions(h.client)
    wrong=tmp_path/'different-perpetual'; candles(wrong,closes=[99]*9)
    clock.at+=timedelta(days=2)
    app=isolated_app(tmp_path,clock,spike_root=wrong)
    with TestClient(app,base_url='http://127.0.0.1') as client:
        drain(app)
        result,=positions(client)
        assert result['lot_id']==lot['lot_id'] and result['net_realized_pnl_usdt']=='59.74'
        health=next(a for a in client.get('/api/portfolio/health').json()['data']['applications'] if a['app_id']=='spikescope')
        assert health['source_binding_state']=='mismatch'
        assert health['oldest_unresolved_day'] is None or health['blocked_reason']=='source_binding_mismatch'
        detail=client.get('/api/portfolio/positions/'+lot['lot_id']).json()['data']
        assert detail['plan']['source']['declared_root']==str((tmp_path/'perpetual').resolve())


def test_cleanup_fallback_exact_wait_budgets_and_unconfirmed_state():
    from types import SimpleNamespace
    from engine.jobs import Coordinator
    calls=[]
    class OwnedChild:
        stdin=SimpleNamespace(closed=False,close=lambda:calls.append('close pipe'))
        def poll(self): return None
        def terminate(self): calls.append('terminate')
        def kill(self): calls.append('kill')
        def wait(self,timeout):
            calls.append(('wait',timeout))
            if calls.count(('wait',timeout))==1:
                raise subprocess.TimeoutExpired('owned test child',timeout)
            return 0
    class UnconfirmedThread:
        def join(self,timeout): calls.append(('join',timeout))
        def is_alive(self): return True
    sim=SimpleNamespace(quiesce=lambda:calls.append('quiesce'),wake=threading.Event(),phase='ready')
    coordinator=Coordinator(SimpleNamespace(interrupt_abandoned=lambda:calls.append('abandoned')),simulation=sim)
    coordinator.child=OwnedChild(); coordinator.thread=UnconfirmedThread()
    with pytest.raises(RuntimeError,match='cleanup is unconfirmed'):
        coordinator.stop()
    assert calls==['quiesce',('join',6),'close pipe','terminate',('wait',2),'kill',('wait',2),('join',3)]
    assert sim.phase=='cleanup_unconfirmed'


def test_actual_launcher_unconfirmed_shutdown_waits_20_seconds_without_killing(tmp_path):
    import os
    from engine.app import create_app
    from simulation_fixtures import owned_loopback
    import launch
    clock=Clock(); runtime=tmp_path/'runtime'; absent=tmp_path/'no-research.duckdb'
    callbacks=[]; token='owned-test-token-'+('x'*40)
    options={name:absent for name in ('research_path','low_volatility_research_path',
        'dip_research_path','crash_twap_research_path')}
    options.update({name:tmp_path/'no-candles' for name in ('candle_data_path','low_volatility_candle_data_path','dip_candle_data_path','crash_twap_candle_data_path')})
    app=create_app('real',root=runtime,clock=clock,start_jobs=False,control_token=token,
                   shutdown=lambda:callbacks.append('acknowledged'),**options)
    with owned_loopback(app) as client:
        path=launch.control_file('real',runtime)
        record=dict(mode='real',pid=os.getpid(),port=client.base_url.port,token=token,
                    runtime_session_id=app.state.runtime_session_id,runtime_root=str(runtime.resolve()))
        launch.write_control_record(path,record)
        try:
            started=time.monotonic()
            with pytest.raises(SystemExit,match='not yet confirmed'):
                launch.stop('real',runtime_root=runtime)
            elapsed=time.monotonic()-started
            assert 19.8<=elapsed<=25
            assert callbacks==['acknowledged'] and path.is_file()
            assert client.get('/api/health').status_code==200
        finally:
            path.unlink(missing_ok=True)
