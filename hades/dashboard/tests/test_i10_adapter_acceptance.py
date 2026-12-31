"""Remaining dated multi-identity, missing-source and actual-child adapter cases."""

from datetime import timedelta
from decimal import Decimal
import json

import pandas as pd
import pytest
from starlette.testclient import TestClient

import lib_candle
from engine import output_contracts as contracts
from simulation_fixtures import Clock, Harness, isolated_app
from test_simulation_i10_integration import daily, five_minute, instant, positions, publish, write_market


def append(root, interval, symbol, rows):
    con = lib_candle.connect_path(lib_candle.db_path_for_interval(interval, data_dir=root), read_only=False)
    try:
        lib_candle.append_candles(interval, symbol, pd.DataFrame(list(rows), columns=lib_candle.RAW_COLUMNS),
                                  data_dir=root, connection=con)
    finally:
        con.close()


def answers(sim, app):
    with sim.store.connection() as c:
        attempts = c.execute("SELECT id FROM sim_attempt WHERE app_id=? AND kind='strategy' AND state='completed' ORDER BY rowid", (app,)).fetchall()
    return [answer for attempt in attempts for answer in json.loads(sim.paths(attempt['id'])[1].read_bytes())['strategies']]


def drain(app, limit=80):
    sim = app.state.simulation
    idle = False
    for _ in range(limit):
        sim.cycle()
        pending = sim.pending()
        if pending is None:
            # A released physical admission is a
            # metadata-only cycle; the very next cycle can admit due work.
            if idle:
                return
            idle = True
            continue
        idle = False
        app.state.jobs.domain = 'simulation'
        try:
            sim.execute(pending, app.state.jobs)
        finally:
            app.state.jobs.domain = None
    pytest.fail('owned fixture failed to drain')


def test_low_volatility_simultaneous_identities_partial_gap_remove_readd(tmp_path):
    clock = Clock()
    clock.at = instant('2026-11-04') + timedelta(hours=12)
    app = 'low-volatility'
    prices = list(daily('2026-11-01', [10 + i % 2 for i in range(35)]))
    p = contracts.LowVolatilityParameterIdentity(symbol='VOLUSDT', volatility_window_days=2,
        minimum_prior_history_windows=1, percentile_threshold_pct=100, forward_horizon_days=15)
    q = p.model_copy(update={'forward_horizon_days': 30})
    strict = p.model_copy(update={'percentile_threshold_pct': 0})
    missing = p.model_copy(update={'symbol': 'LATEUSDT'})
    short = p.model_copy(update={'symbol':'SHORTUSDT'})
    with Harness(tmp_path, clock=clock, mode='demo') as h:
        write_market(tmp_path / 'perpetual', '1d', {'VOLUSDT': prices, 'SHORTUSDT': list(daily('2026-11-03',[10,11]))})
        publish(h, app, [p, q, strict, missing,short])
        assert h.command('start').status_code == 200
        clock.at = instant('2026-11-05') + timedelta(hours=12)
        h.catch_up()
        first = positions(h.client)
        assert len(first) == 2 and {r['symbol'] for r in first} == {'VOLUSDT'}
        assert len({r['lot_id'] for r in first}) == 2 and len({r['source_binding_id'] for r in first}) == 1
        statuses = {(a['result']['parameter']['symbol'], a['result']['parameter']['forward_horizon_days'],
                     a['result']['parameter']['percentile_threshold_pct']): a['result']['state'] for a in answers(h.sim, app)}
        assert statuses == {('VOLUSDT', 15, 100): 'BUY', ('VOLUSDT', 30, 100): 'BUY',
                            ('VOLUSDT', 15, 0): 'NO BUY', ('LATEUSDT', 15, 100): 'UNAVAILABLE',
                            ('SHORTUSDT',15,100):'UNAVAILABLE'}
        health = next(a for a in h.client.get('/api/portfolio/health').json()['data']['applications'] if a['app_id'] == app)
        assert health['oldest_unresolved_day'] == '2026-11-04'
        clock.at += timedelta(days=1)
        h.catch_up()
        assert max(a['day'] for a in answers(h.sim, app)) == '2026-11-04'
        publish(h, app, [p, q, strict])  # retirement resolves only the old missing member
        h.catch_up()
        assert any(a['day'] == '2026-11-05' for a in answers(h.sim, app))
        new = positions(h.client)
        assert {r['lot_id'] for r in first} < {r['lot_id'] for r in new}
        assert len(new) == 3  # the strict identity genuinely triggers on day 5
        assert {a['result']['reason_code'] for a in answers(h.sim, app) if a['day'] == '2026-11-05'} == {'triggered', 'overlap_suppressed'}
        append(tmp_path / 'perpetual', '1d', 'LATEUSDT', prices)
        publish(h, app, [p, q, strict, missing])
        with h.sim.store.connection() as c:
            rows = c.execute("SELECT first_day,removed_at FROM sim_membership WHERE app_id=? AND json_extract(parameter_json,'$.symbol')='LATEUSDT' ORDER BY first_day", (app,)).fetchall()
            assert len(rows) == 2 and rows[0]['removed_at'] and rows[1]['first_day'] == '2026-11-06'
        old_ids = {r['lot_id'] for r in new}
    clock.at = instant('2026-11-07') + timedelta(hours=12)
    restarted = isolated_app(tmp_path, clock, mode='demo')
    with TestClient(restarted, base_url='http://127.0.0.1') as client:
        drain(restarted)
        assert old_ids <= {r['lot_id'] for r in positions(client)}
        assert not any(a['day'] < '2026-11-06' and a['result']['parameter']['symbol'] == 'LATEUSDT' and a['result']['state'] == 'BUY' for a in answers(restarted.state.simulation, app))
        with restarted.state.store.connection() as c:
            assert c.execute("SELECT COUNT(*) FROM sim_fill").fetchone()[0] == len(old_ids)


def test_spike_multi_horizon_suppression_missing_then_readded(tmp_path):
    clock = Clock()
    clock.at = instant('2026-11-03') + timedelta(hours=12)
    p = contracts.SpikeScopeParameterIdentity(symbol='TESTUSDT', window_days=2, target_return_pct=10, forward_days=2)
    q = p.model_copy(update={'forward_days': 3})
    all_rows = list(daily('2026-11-01', [10, 10, 12, 10, 15, 10, 12]))
    write_market(tmp_path / 'perpetual', '1d', {'TESTUSDT': all_rows[:5]})
    with Harness(tmp_path, clock=clock) as h:
        publish(h, 'spikescope', [p, q])
        assert h.command('start').status_code == 200
        clock.at = instant('2026-11-04') + timedelta(hours=12)
        h.catch_up()
        initial = positions(h.client)
        assert len(initial) == 2 and len({r['lot_id'] for r in initial}) == 2
        clock.at = instant('2026-11-06') + timedelta(hours=12)
        h.catch_up()
        outcomes = {(a['day'], a['result']['parameter']['forward_days']): a['result'] for a in answers(h.sim, 'spikescope')}
        assert outcomes[('2026-11-05', 2)]['state'] == 'BUY'
        assert outcomes[('2026-11-05', 3)]['reason_code'] == 'overlap_suppressed'
        assert outcomes[('2026-11-04', 2)]['state'] == 'NO BUY'
        clock.at = instant('2026-11-07') + timedelta(hours=12)
        h.catch_up()
        assert any(a['day'] == '2026-11-06' and a['result']['state'] == 'UNAVAILABLE' for a in answers(h.sim, 'spikescope'))
        h.sim.manifests['spikescope'].deactivate()
        append(tmp_path / 'perpetual', '1d', 'TESTUSDT', all_rows[5:])
        publish(h, 'spikescope', [p, q])
        clock.at += timedelta(days=1)
        h.catch_up()
        assert not any(a['day'] == '2026-11-06' and a['result']['state'] == 'BUY' for a in answers(h.sim, 'spikescope'))
        assert any(a['day'] == '2026-11-07' and a['result']['state'] == 'BUY' for a in answers(h.sim, 'spikescope'))
        before = positions(h.client)
        h.catch_up()
        assert positions(h.client) == before


@pytest.mark.parametrize('mode,crossings,selected_day', [('day-close', False, '2026-11-02'),
    ('intraday-max', False, '2026-11-02'), ('intraday-max', True, '2026-11-03'),
    ('day-close', True, '2026-11-03')])
def test_dip_volatility_native_modes_partial_grid_and_no_daily_fallback(tmp_path, mode, crossings, selected_day):
    clock = Clock()
    clock.at = instant(selected_day) + timedelta(hours=12)
    if crossings:
        raw = list(five_minute('2026-11-01', [10, 10, 10, 10]))
        # Completed preceding days have flat closes; third day crosses via intraday variation.
        for i in range(2 * 288, 3 * 288):
            opened, _, _, _, _, volume, closed = raw[i]
            price = 9 if i % 2 == 0 else 11
            raw[i] = (opened, 10, max(10, price), min(10, price), price, volume, closed)
    else:
        raw = list(five_minute('2026-11-01', [10, 11, 10]))
    # Omit one raw bar of original exit day; a daily perpetual candle at 99
    # must not stand in for the missing derived close or advance the exit.
    missing = raw[-2]
    write_market(tmp_path / 'five-minute', '5m', {'TESTUSDT': raw[:-2] + raw[-1:]})
    write_market(tmp_path / 'perpetual', '1d', {'TESTUSDT': list(daily('2026-11-01', [99] * 4))})
    p = contracts.DipParameterIdentity(symbol='TESTUSDT', analysis='vol-threshold', threshold_fraction=.001,
        horizon_days=1, signal_mode=mode, crossings_only=crossings)
    with Harness(tmp_path, clock=clock, mode='demo') as h:
        publish(h, 'dip', p)
        assert h.command('start').status_code == 200
        clock.at += timedelta(days=1)
        h.catch_up()
        lot, = positions(h.client)
        assert lot['signal_reference_date'] == selected_day and lot['filled_buy_notional_usdt'] == '100'
        h.sim.manifests['dip'].deactivate()
        clock.at += timedelta(days=1)
        h.catch_up()
        pending, = positions(h.client)
        assert pending['position_state'] == 'open' and pending['mark_price'] == '11'
        assert pending['price_state'] == 'stale'
        append(tmp_path / 'five-minute', '5m', 'TESTUSDT', [missing])
        clock.at += timedelta(minutes=2)
        h.catch_up()
        closed, = positions(h.client)
        assert closed['position_state'] == 'closed' and closed['lot_id'] == lot['lot_id']
        assert Decimal(closed['gross_return_pct']) < 0
        assert abs(Decimal(closed['gross_return_pct']) - (Decimal(10) / Decimal(11) - 1) * 100) < Decimal('1e-7')


@pytest.mark.parametrize('app,day,interval,folder,symbol', [
    ('low-volatility', '2026-11-04', '1d', 'perpetual', 'VOLUSDT'),
    ('spikescope', '2026-11-03', '1d', 'perpetual', 'TESTUSDT'),
    ('dip', '2026-11-01', '5m', 'five-minute', 'TESTUSDT'),
])
def test_native_invalid_source_remains_unresolved_then_recovers(tmp_path, app, day, interval, folder, symbol):
    clock = Clock()
    clock.at = instant(day) + timedelta(hours=12)
    source = tmp_path / folder
    if app == 'low-volatility':
        p = contracts.LowVolatilityParameterIdentity(symbol=symbol, volatility_window_days=2,
            minimum_prior_history_windows=1, percentile_threshold_pct=100, forward_horizon_days=15)
        rows = list(daily('2026-11-01', [10, 11, 10, 11]))
    elif app == 'spikescope':
        p = contracts.SpikeScopeParameterIdentity(symbol=symbol, window_days=2, target_return_pct=10, forward_days=2)
        rows = list(daily('2026-11-01', [10, 10, 12]))
    else:
        p = contracts.DipParameterIdentity(symbol=symbol, analysis='intraday-drop', threshold_fraction=.05,
            horizon_days=2, signal_mode=None, crossings_only=None)
        rows = list(five_minute('2026-11-01', [10]))
    with Harness(tmp_path, clock=clock) as h:
        if folder == 'spot':
            append(source, interval, symbol, rows)
        else:
            write_market(source, interval, {symbol: rows})
        target, original = rows[-1][0], rows[-1][4]
        con = lib_candle.connect_path(lib_candle.db_path_for_interval(interval, data_dir=source), read_only=False)
        try:
            con.execute('UPDATE candles SET close=0 WHERE symbol=? AND open_time=?', (symbol, target))
        finally:
            con.close()
        publish(h, app, p)
        assert h.command('start').status_code == 200
        clock.at += timedelta(days=1)
        h.catch_up()
        assert not positions(h.client)
        outcome, = answers(h.sim, app)
        assert outcome['result']['state'] == 'UNAVAILABLE'
        health = next(a for a in h.client.get('/api/portfolio/health').json()['data']['applications'] if a['app_id'] == app)
        assert health['oldest_unresolved_day'] == day
        assert health['selection_state'] == 'unavailable'
        con = lib_candle.connect_path(lib_candle.db_path_for_interval(interval, data_dir=source), read_only=False)
        try:
            con.execute('UPDATE candles SET close=? WHERE symbol=? AND open_time=?', (original, symbol, target))
        finally:
            con.close()
        clock.at += timedelta(minutes=2)
        h.catch_up()
        lot, = positions(h.client)
        assert lot['app_id'] == app and lot['signal_reference_date'] == day
        assert lot['filled_buy_notional_usdt'] == '100' and lot['entry_fees_usdt'] == '0.1'
