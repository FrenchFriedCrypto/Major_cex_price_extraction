"""Repeatable owned populated Store/read measurement (no market downloads)."""

import argparse
from contextlib import contextmanager
import json
from pathlib import Path
from statistics import median
import time
from types import SimpleNamespace

from starlette.testclient import TestClient

from conftest import is_new_fixture_path
from engine.db import Store
from engine.portfolio import SimulationLedger
from engine.portfolio_models import leg_key
from engine.simulation_reads import SimulationReads
from portfolio_fixtures import ASSETS, Clock, plan, start
from simulation_fixtures import isolated_app


def stats(values):
    ordered = sorted(values)
    return {'p50_ms': median(ordered) * 1000,
            'p95_ms': ordered[int((len(ordered) - 1) * .95)] * 1000,
            'min_ms': ordered[0] * 1000, 'max_ms': ordered[-1] * 1000}


def measure(root, baskets):
    root = root.resolve()
    if not is_new_fixture_path(root):
        raise ValueError('measurement requires a new directory under dashboard/.work')
    root.mkdir()
    clock = Clock()
    runtime = root / 'runtime'
    begin = time.perf_counter()
    with Store('real', runtime, clock) as store:
        ledger = SimulationLedger(store)
        SimulationReads(SimpleNamespace(store=store, ledger=ledger))
        start(ledger, root)
        for basket in range(baskets):
            with ledger.atomic():
                for symbol in ASSETS:
                    lot = ledger.create_plan(plan(root, count=3, symbol=symbol,
                                                  occurrence=f'fixture-crash-{basket}'))['lot_id']
                    for index, price in enumerate(('10', '20', '20')):
                        ledger.post_buy(leg_key(lot, 'buy', index), price)
                    ledger.reconcile_exit(lot, '16')
        with store.connection(True) as c:
            c.execute("UPDATE sim_portfolio SET control_state='stopped'")
        with store.connection() as c:
            counts = {name: c.execute(f'SELECT COUNT(*) FROM {name}').fetchone()[0]
                      for name in ('sim_basket', 'sim_lot', 'sim_fill', 'sim_fee', 'sim_funding', 'sim_activity')}
        seed_seconds = time.perf_counter() - begin
    clock.at = clock.at.replace(day=6)
    app = isolated_app(root, clock, runtime_root=runtime, start_jobs=True)
    store = app.state.store
    original = store.connection
    statements = []
    connections = []

    @contextmanager
    def traced(write=False):
        connections.append(write)
        with original(write) as c:
            c.set_trace_callback(lambda sql: statements.append(sql.split(None, 1)[0].upper()))
            try:
                yield c
            finally:
                c.set_trace_callback(None)

    store.connection = traced
    results = {}
    with TestClient(app, base_url='http://127.0.0.1') as client:
        for view in ('revision', 'positions', 'overview', 'activity', 'health'):
            path = '/api/portfolio/' + view
            start_time = time.perf_counter()
            query_start = len(statements)
            cold = client.get(path)
            select_count = statements[query_start:].count('SELECT')
            cold_ms = (time.perf_counter() - start_time) * 1000
            assert cold.status_code == 200, cold.text
            timings = []
            for _ in range(20):
                start_time = time.perf_counter()
                response = client.get(path)
                timings.append(time.perf_counter() - start_time)
                assert response.status_code == 200, response.text
                assert response.json() == cold.json(), view
            results[view] = {'select_count': select_count, 'cold_ms': cold_ms, 'payload_bytes': len(cold.content), **stats(timings)}
        positions = client.get('/api/portfolio/positions').json()['data']
        assert positions['summary']['lot_count'] == baskets * 4
        assert client.get('/api/portfolio/overview').json()['data']['summary'] == positions['summary']
        export = client.get('/api/portfolio/export?entity=positions&format=json')
        assert export.status_code == 200
        assert export.json()['metadata']['row_count'] == baskets * 4
        n, q = len(connections), len(statements)
        idle_started = time.perf_counter()
        cpu_started = time.process_time()
        time.sleep(6)
        idle = {'seconds': time.perf_counter() - idle_started,
                'process_cpu_seconds': time.process_time() - cpu_started,
                'connection_count': len(connections) - n,
                'select_count': statements[q:].count('SELECT'),
                'statement_count': len(statements) - q}
        bytes_on_disk = {p.name: p.stat().st_size for p in runtime.glob('*.sqlite3*')}
        return dict(root=str(root), baskets=baskets, **counts, seed_seconds=seed_seconds,
                    reads=results, export_bytes=len(export.content), idle=idle,
                    database_bytes=bytes_on_disk)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--root', required=True, type=Path)
    parser.add_argument('--baskets', type=int, default=100)
    args = parser.parse_args()
    if not 1 <= args.baskets <= 1000:
        parser.error('baskets must be in 1–1000')
    print(json.dumps(measure(args.root, args.baskets), indent=2))
