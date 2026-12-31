"""Measured all-five active fixture, large single basket, real worker/read/idle workload."""

import argparse
from collections import Counter
from contextlib import contextmanager
from datetime import date, timedelta
import json
from pathlib import Path
import subprocess
import threading
import time
from types import SimpleNamespace

import pandas as pd
import psutil
from starlette.testclient import TestClient

from conftest import is_new_fixture_path
import lib_candle
from engine import output_contracts as contracts
from engine.crash_twap_identity import parameter_id
from engine.db import Store
from engine.portfolio_models import PlanInput, Reference, SourceBinding
from measure_i10_portfolio import stats
from portfolio_fixtures import crash_parameter
from serve_i10_fixture import matrix_fixture
from simulation_fixtures import Clock
from test_simulation_i10_integration import daily, instant, publish


def measure(root, lots):
    root = root.resolve()
    if not is_new_fixture_path(root):
        raise ValueError('use a fresh owned measurement root under dashboard/.work')
    root.mkdir()
    clock = Clock()
    app = matrix_fixture(root, clock)
    sim, jobs, store = app.state.simulation, app.state.jobs, app.state.store
    process = psutil.Process()
    reports, measurements = [], []
    original_popen = subprocess.Popen
    sampler_stop = threading.Event()
    resources = {'parent_peak_rss': 0, 'child_peak_total_rss': 0, 'peak_children': 0}

    def sample():
        while not sampler_stop.is_set():
            resources['parent_peak_rss'] = max(resources['parent_peak_rss'], process.memory_info().rss)
            active = []
            for child in process.children(recursive=True):
                try:
                    active.append(child.memory_info().rss)
                except psutil.NoSuchProcess:
                    pass
            resources['child_peak_total_rss'] = max(resources['child_peak_total_rss'], sum(active))
            resources['peak_children'] = max(resources['peak_children'], len(active))
            sampler_stop.wait(.05)

    def counted(argv, **kwargs):
        assert argv[2:4] == ['-m', 'engine.simulation_worker']
        report = root / f'worker-count-{len(reports)}.json'
        reports.append(report)
        return original_popen([argv[0], '-B', str(Path(__file__).with_name('measure_i10_worker_probe.py').resolve()),
                               argv[4], argv[5], str(report)], **kwargs)

    original_execute = sim.execute
    def execute(attempt, coordinator):
        start = time.perf_counter()
        request = json.loads(attempt['request_json'])
        original_execute(attempt, coordinator)
        measurements.append(dict(app_id=attempt['app_id'], kind=attempt['kind'],
            scope_count=len(request['scopes']), price_count=len(request['prices']),
            wall_seconds=time.perf_counter()-start))

    statements, connections = [], []
    original_connection = store.connection
    @contextmanager
    def traced(write=False):
        connections.append(write)
        with original_connection(write) as c:
            c.set_trace_callback(lambda sql: statements.append(sql.split(None,1)[0].upper()))
            try:
                yield c
            finally:
                c.set_trace_callback(None)

    def control(client, command, key):
        current = client.get('/api/portfolio/revision').json()['data']['control']
        r = client.post('/api/portfolio/control', headers=headers, json={'command': command,
            'portfolio_id': current['portfolio_id'], 'expected_control_revision':current['control_revision'],
            'control_request_key':key})
        assert r.status_code == 200, r.text

    sampler = threading.Thread(target=sample, name='owned-performance-sampling')
    sampler.start()
    subprocess.Popen, sim.execute = counted, execute
    try:
        with TestClient(app, base_url='http://127.0.0.1') as client:
            client.get('/portfolio')
            headers = {'Origin':'http://127.0.0.1', 'X-CSRF-Token':app.state.csrf}
            control(client, 'start', 'measure-first-start')
            for stage in ('publish','capture'):
                assert client.post('/__i10_fixture/'+stage, headers=headers).status_code == 200
            # Keep all original native publications active; seed the large
            # basket under a separate valid parameter and then retire only it.
            original = sim.manifests['crash-twap'].active()
            assets = [f'MEASURE{i:04d}USDT' for i in range(lots)]
            body = crash_parameter(1)
            body.update(altcoins=assets, crash_day_volume_top_n=lots)
            body['parameter_id'] = parameter_id(body)
            parameter = contracts.CrashTwapParameterIdentity.model_validate(body)
            h = SimpleNamespace(root=root, clock=clock, sim=sim)
            publish(h, 'crash-twap', [*original.parameters, parameter], replay='2026-11-25')
            connection = lib_candle.connect_path(lib_candle.db_path_for_interval('1d', data_dir=root/'perpetual'), read_only=False)
            try:
                fixture = pd.DataFrame(list(daily('2026-11-28', [10, 11])), columns=lib_candle.RAW_COLUMNS)
                for symbol in assets:
                    lib_candle.append_candles('1d', symbol, fixture, data_dir=root/'perpetual', connection=connection)
            finally:
                connection.close()
            clock.at = instant('2026-11-29') + timedelta(hours=12)
            start = time.perf_counter()
            with sim.ledger.atomic():
                for symbol in assets:
                    p = PlanInput(app_id='crash-twap', methodology_version=parameter.methodology_version,
                        parameter=parameter.model_dump(mode='json'), source_occurrence={'parent_event_id':'crash-twap-event-large-measure',
                            'candidate_symbol':symbol}, signal_reference_date=date(2026,11,27),
                        source=SourceBinding(**dict(sim.sources['crash-twap'], symbol=symbol)),
                        buys=(Reference(reference_date=date(2026,11,28),phase='open'),),
                        exit=Reference(reference_date=date(2026,12,5),phase='close'))
                    keys = sim.ledger.create_plan(p)
            seed_seconds = time.perf_counter()-start
            publish(h, 'crash-twap', original.parameters, replay='2026-11-25')
            admission = []
            begin = time.perf_counter()
            for _ in range(100):
                tick = time.perf_counter()
                sim.cycle()
                attempt = sim.pending()
                if not attempt:
                    break
                admission.append(time.perf_counter()-tick)
                jobs.domain='simulation'
                try:
                    sim.execute(attempt,jobs)
                finally:
                    jobs.domain=None
            else:
                raise AssertionError('large owned catch-up did not drain')
            catchup_seconds = time.perf_counter()-begin
            basket = client.get('/api/portfolio/baskets/'+keys['basket_event_id']).json()['data']
            assert basket['basket_member_count_total'] == lots
            assert basket['summary']['filled_buy_notional_usdt'] == str(lots*100)
            assert basket['summary']['price_coverage_ratio'] == '1'
            store.connection=traced
            reads={}
            workers_before_reads = len(reports)
            for view in ('revision','positions','overview','activity','health'):
                url='/api/portfolio/'+view
                tick=time.perf_counter(); cold=client.get(url); cold_ms=(time.perf_counter()-tick)*1000
                assert cold.status_code == 200
                timings=[]
                for _ in range(20):
                    tick=time.perf_counter(); response=client.get(url); timings.append(time.perf_counter()-tick)
                    assert response.status_code == 200 and response.json()==cold.json()
                reads[view]=dict(cold_ms=cold_ms, payload_bytes=len(cold.content), **stats(timings))
            assert len(reports) == workers_before_reads
            settings=[]
            for i in range(20):
                current=client.get('/api/portfolio/settings').json()['data']['operational']
                tick=time.perf_counter()
                r=client.post('/api/portfolio/settings',headers=headers,json={'settings_request_key':f'measure-setting-{i}',
                    'expected_operational_revision':current['operational_revision'],'calculation_timeout_seconds':60+i%2})
                settings.append(time.perf_counter()-tick); assert r.status_code==200
            # Actual background coordinator with running intent, populated five
            # apps and no newly eligible dates at the frozen assessment clock.
            jobs.start()
            try:
                time.sleep(.25)
                q,n=len(statements),len(connections)
                cpu=time.process_time(); before=time.perf_counter(); rss=process.memory_info().rss
                time.sleep(6)
                idle=dict(seconds=time.perf_counter()-before,cpu_seconds=time.process_time()-cpu,
                    connections=len(connections)-n,selects=statements[q:].count('SELECT'),
                    statements=len(statements)-q, rss_start=rss,rss_end=process.memory_info().rss)
            finally:
                jobs.stop_event.set(); sim.wake.set(); jobs.thread.join(12)
                assert not jobs.thread.is_alive() and jobs.child is None
            export=client.get('/api/portfolio/export?entity=positions&format=json')
            assert export.status_code==200
            with store.connection() as c:
                counts={table:c.execute(f'SELECT COUNT(*) FROM {table}').fetchone()[0]
                        for table in ('sim_lot','sim_fill','sim_attempt','sim_activity','sim_fee','sim_funding')}
            runtime=root/'runtime'
            storage={p.name:p.stat().st_size for p in runtime.glob('*.sqlite3*')}
            artifact_bytes=sum(p.stat().st_size for p in runtime.rglob('*') if p.is_file() and p.suffix in ('.json','.duckdb'))
    finally:
        subprocess.Popen, sim.execute, store.connection = original_popen, original_execute, original_connection
        sampler_stop.set(); sampler.join(5)
    begin=time.perf_counter()
    with Store('real',runtime) as backup_store:
        backup=backup_store.backup()
    backup_seconds=time.perf_counter()-begin
    query_counts=Counter()
    for report in reports:
        query_counts.update(json.loads(report.read_bytes()))
    result=dict(root=str(root), large_basket_lots=lots, **counts, seed_seconds=seed_seconds,
        catchup_seconds=catchup_seconds, admission=stats(admission), workers=measurements,
        source_calls=dict(query_counts), resources=resources, reads=reads, settings_submit=stats(settings),
        active_idle=idle, sqlite_bytes=storage, evidence_bytes=artifact_bytes, export_bytes=len(export.content),
        sqlite_backup_seconds=backup_seconds,sqlite_backup_bytes=backup.stat().st_size)
    (root/'measurement.json').write_text(json.dumps(result,indent=2),encoding='utf-8')
    return result


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--root',type=Path,required=True); parser.add_argument('--lots',type=int,default=205)
    args=parser.parse_args()
    if not 1<=args.lots<=300: parser.error('lots must be 1–300')
    print(json.dumps(measure(args.root,args.lots),indent=2))
