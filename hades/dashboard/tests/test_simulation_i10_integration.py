"""Owned completed-market fixtures through the real calculation child and Store."""

from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
import hashlib
import importlib
import json
from pathlib import Path
import sys

import duckdb
import pandas as pd
import pytest
from starlette.testclient import TestClient

import lib_candle
from engine import output_contracts as contracts
from engine.portfolio_models import PlanInput, Reference, SourceBinding, leg_key
from portfolio_fixtures import ASSETS, crash_parameter
from simulation_fixtures import Clock, Harness, isolated_app
from portfolio_replay import assert_replay_finances
from test_simulation_crash_twap_critical import _parameter


def instant(day):
    return datetime.combine(date.fromisoformat(day), datetime.min.time(), timezone.utc)


def write_market(root, interval, series):
    con = lib_candle.initialize_database(interval, data_dir=root)
    try:
        for symbol, rows in series.items():
            lib_candle.append_candles(
                interval, symbol, pd.DataFrame(rows, columns=lib_candle.RAW_COLUMNS),
                data_dir=root, connection=con,
            )
        lib_candle.set_migration_complete(con, True)
    finally:
        con.close()


def daily(start, closes, *, opens=None, lows=None):
    for index, close in enumerate(closes):
        day = datetime.fromisoformat(start) + timedelta(days=index)
        opened = opens[index] if opens is not None else close
        low = lows[index] if lows is not None else min(opened, close) - 0.5
        yield (day, opened, max(opened, close) + 1, low, close, 100,
               day + timedelta(days=1, seconds=-1))


def five_minute(start, closes):
    for i, close in enumerate(closes):
        for bar in range(288):
            opened = datetime.fromisoformat(start) + timedelta(days=i, minutes=5 * bar)
            yield (opened, 10, max(10, close) + 1, 9 if bar == 10 else min(10, close),
                   close, 100, opened + timedelta(minutes=5, seconds=-1))


def publish(h, app, parameter, *, replay=None):
    # Artifact provenance is intentionally small; the worker reads real owned
    # completed candles, not this research evidence or a mocked evaluator.
    artifact = h.root / 'research-evidence' / 'fixture-research.duckdb'
    artifact.parent.mkdir(exist_ok=True)
    if not artifact.exists():
        with duckdb.connect(str(artifact)) as con:
            con.execute('CREATE TABLE fixture(label VARCHAR)')
    sha = hashlib.sha256(artifact.read_bytes()).hexdigest()
    fields = dict(artifact_path=str(artifact), artifact_sha256=sha,
                  generated_at=h.clock(), artifact_schema_version=1)
    models = {
        'low-volatility': (contracts.LowVolatilityPublishedShortlist, contracts.LOW_VOLATILITY_METHODOLOGY_VERSION),
        'spikescope': (contracts.PublishedShortlist, contracts.SPIKESCOPE_METHODOLOGY_VERSION),
        'dip': (contracts.DipPublishedShortlist, contracts.DIP_METHODOLOGY_VERSION),
        'crash-twap': (contracts.CrashTwapPublishedShortlist, contracts.CRASH_TWAP_METHODOLOGY_VERSION),
    }
    model, method = models[app]
    parameters = list(parameter) if isinstance(parameter, (list, tuple)) else [parameter]
    extra = {}
    if app == 'dip':
        fields['artifact_schema_version'] = contracts.DIP_ARTIFACT_SCHEMA_VERSION
    if app == 'crash-twap':
        fields.update(artifact_schema_version=3, artifact_id='fixture-crash', methodology_version=method,
                      source=contracts.CrashTwapResearchSource(
                          timeframe='1d', data_dir=str(h.root / 'perpetual'),
                          database_path=str(h.root / 'perpetual/duckdb/klines_1d.duckdb'),
                          loaded_from_database=True, symbols=sorted({symbol for item in parameters for symbol in [item.benchmark_symbol, *item.altcoins]}),
                          fingerprint_sha256='a' * 64, fingerprint_scope='owned fixture'))
        provenance = contracts.CrashTwapArtifactProvenance(**fields)
        extra = dict(replay_start_date=date.fromisoformat(replay),
                     decision_policy=contracts.CrashTwapLiveDecisionPolicy(
                         policy_version=contracts.CRASH_TWAP_LIVE_POLICY_VERSION,
                         target_open_offset_days=1, missing_input_policy='conservative',
                         historical_evidence_policy='unbounded'))
    else:
        provenance = contracts.ResearchArtifactProvenance(**fields)
    manifest = model.publish(app_id=app, methodology_version=method, created_at=h.clock(),
                             source_artifact=provenance, parameters=parameters, **extra)
    store = h.sim.manifests[app]
    store.archive_artifact(artifact, sha)
    store.publish(manifest)
    return manifest


def positions(client):
    response = client.get('/api/portfolio/positions')
    assert response.status_code == 200, response.text
    return response.json()['data']['rows']


def assert_child_evidence(h, app):
    with h.sim.store.connection() as c:
        attempts = c.execute('SELECT * FROM sim_attempt WHERE app_id=? AND request_json IS NOT NULL', (app,)).fetchall()
    assert attempts
    assert all(a['state'] in ('completed', 'failed', 'interrupted') for a in attempts), [dict(a) for a in attempts]
    completed = [a for a in attempts if a['state'] == 'completed']
    assert completed
    for attempt in completed:
        output = json.loads(h.sim.paths(attempt['id'])[1].read_text(encoding='utf-8'))
        assert Path(output['interpreter']).resolve() == Path(sys.executable).resolve()


@pytest.mark.parametrize('app,first,exit_day,entry,exit_price', [
    ('low-volatility', '2026-11-04', '2026-11-19', '11', '10'),
    ('spikescope', '2026-11-03', '2026-11-05', '12', '15'),
    ('dip', '2026-11-01', '2026-11-03', '9.5', '12'),
])
def test_real_native_worker_capture_and_original_exit(tmp_path, app, first, exit_day, entry, exit_price):
    clock = Clock()
    clock.at = instant(first) + timedelta(hours=12)
    with Harness(tmp_path, clock=clock) as h:
        if app == 'low-volatility':
            symbol = 'VOLUSDT'
            write_market(tmp_path / 'perpetual', '1d', {symbol: list(daily('2026-11-01', [10 + i % 2 for i in range(19)]))})
            parameter = contracts.LowVolatilityParameterIdentity(symbol=symbol, volatility_window_days=2,
                minimum_prior_history_windows=1, percentile_threshold_pct=100, forward_horizon_days=15)
        elif app == 'spikescope':
            write_market(tmp_path / 'perpetual', '1d', {'TESTUSDT': list(daily('2026-11-01', [10, 10, 12, 10, 15]))})
            parameter = contracts.SpikeScopeParameterIdentity(symbol='TESTUSDT', window_days=2,
                target_return_pct=10, forward_days=2)
        else:
            write_market(tmp_path / 'five-minute', '5m', {'TESTUSDT': list(five_minute('2026-11-01', [10, 10, 12]))})
            parameter = contracts.DipParameterIdentity(symbol='TESTUSDT', analysis='intraday-drop',
                threshold_fraction=0.05, horizon_days=2, signal_mode=None, crossings_only=None)
        publish(h, app, parameter)
        assert h.command('start').status_code == 200
        clock.at = instant(first) + timedelta(days=1, hours=12)
        # Same native app-specific capture path must roll back its entire lot
        # on failed fee acceptance, then ingest the original artifact once.
        with h.sim.store.connection(True) as c:
            c.execute("CREATE TRIGGER owned_native_fee_failure BEFORE INSERT ON sim_fee BEGIN SELECT RAISE(ABORT,'fixture fee failure'); END")
        h.catch_up()
        with h.sim.store.connection() as c:
            failed, = c.execute("SELECT id,output_path FROM sim_attempt WHERE state='failed'").fetchall()
            assert failed['output_path'] is None
            assert all(c.execute(f'SELECT COUNT(*) FROM {table}').fetchone()[0] == 0
                       for table in ('sim_lot','sim_fill','sim_fee','sim_funding'))
        with h.sim.store.connection(True) as c:
            c.execute('DROP TRIGGER owned_native_fee_failure')
        clock.at += timedelta(seconds=5)
        h.sim.cycle()
        h.catch_up()
        with h.sim.store.connection() as c:
            assert c.execute('SELECT attempt_id FROM sim_fill').fetchone()[0] != failed['id']
        rows = positions(h.client)
        assert len(rows) == 1, h.client.get('/api/portfolio/health').json()
        lot = rows[0]
        assert lot['app_id'] == app and lot['signal_reference_date'] == first
        assert lot['filled_buy_notional_usdt'] == '100'
        assert lot['entry_fees_usdt'] == '0.1'
        assert lot['position_state'] == 'open'
        lot_id = lot['lot_id']
        h.sim.manifests[app].deactivate()
        clock.at = instant(exit_day) + timedelta(days=1, hours=12)
        h.catch_up()
        closed, = positions(h.client)
        assert closed['lot_id'] == lot_id and closed['position_state'] == 'closed'
        expected_gross = (Decimal(exit_price) / Decimal(entry) - 1) * 100
        assert abs(Decimal(closed['gross_return_pct']) - expected_gross) < Decimal('1e-7')
        assert Decimal(closed['net_realized_pnl_usdt']) == (
            Decimal(closed['gross_realized_pnl_usdt']) - Decimal(closed['entry_fees_usdt']) - Decimal(closed['exit_fees_usdt']))
        # The owned worker's committed exit must immediately reach the separate
        # analytics database, even after that shortlist was deactivated.
        with duckdb.connect(str(h.sim.trade_history.path), read_only=True) as analytics:
            saved = analytics.execute("SELECT trade_id,net_realized_pnl_usdt FROM all_completed_trades").fetchall()
            assert saved == [(lot_id, Decimal(closed['net_realized_pnl_usdt']))]
        # Run the native research transaction projection on the very same
        # completed owned market rows, then compare the accepted lot record.
        from core.research_transaction_adapters import (canonical_low_volatility_trades,
            canonical_doubling_trades, canonical_buy_dip_trades)
        root, interval = ((tmp_path/'perpetual','1d') if app in ('low-volatility','spikescope') else (tmp_path/'five-minute','5m'))
        connection = lib_candle.open_database_for_read(interval, data_dir=root)
        try:
            raw = lib_candle.load_raw_candles(interval, parameter.symbol, data_dir=root, connection=connection)
        finally:
            connection.close()
        if app=='low-volatility':
            producer = importlib.import_module('03_low_volatile')
            daily_frame = producer.database_history_to_candles(raw, parameter.symbol, date.fromisoformat(exit_day))
            history = producer.build_volatility_history(daily_frame, 2, 1, None, requested_horizons=(15,))
            _, events = producer.select_events(producer.apply_percentile_threshold(history,100), requested_horizons=(15,))
            canonical = canonical_low_volatility_trades(events, symbol=parameter.symbol, config_identity={})
        elif app=='spikescope':
            producer = importlib.import_module('05_spike_price')
            daily_frame = producer.prepare_daily_prices(raw, parameter.symbol)
            _, events = producer.build_event_study(daily_frame, window_days=2,target_return_pct=10,horizons=(2,))
            _, selected = producer.select_non_overlapping_events(events,(2,))
            canonical = canonical_doubling_trades(selected,config_identity={})
        else:
            from engine.simulation_worker import dated_dip_bars
            producer = importlib.import_module('core.dip_study')
            bars = dated_dip_bars(raw,date.fromisoformat(exit_day),producer)
            daily_frame = producer.build_daily_table(bars)
            touches = producer.find_first_threshold_touches(bars,daily_frame,.05)
            events = producer.build_intraday_drop_events(daily_frame,touches,parameter.symbol,.05,2,100)
            selected,_ = producer.suppress_signals_during_open_positions(events)
            canonical = canonical_buy_dip_trades(selected,symbol=parameter.symbol,config_identity={})
        reference = next(row for row in canonical if row['entry_date']==first)
        detail = h.client.get('/api/portfolio/positions/'+lot_id).json()['data']
        assert detail['plan']['source_occurrence']['event_id']==reference['source_event_id']
        assert detail['plan']['exit']['reference_date']==reference['exit_date']==exit_day
        assert Decimal(str(reference['entry_price']))==Decimal(entry)
        assert Decimal(str(reference['exit_price']))==Decimal(exit_price)
        assert abs(Decimal(closed['gross_return_pct'])-Decimal(str(reference['gross_return_pct']))) < Decimal('1e-7')
        assert_child_evidence(h, app)
        h.catch_up()
        assert positions(h.client) == [closed]
        if app=='dip':
            from test_i10_adapter_acceptance import append
            append(tmp_path/'five-minute','5m',parameter.symbol,list(five_minute('2026-11-04',[10])))
            publish(h,app,parameter)
            clock.at+=timedelta(days=1)
            h.catch_up()
            readded=positions(h.client)
            assert len(readded)==2
            assert next(r for r in readded if r['lot_id']==lot_id)['position_state']=='closed'
            assert next(r for r in readded if r['lot_id']!=lot_id)['signal_reference_date']=='2026-11-04'
        assert_replay_finances(h.sim.store, app)


def test_crash_real_delayed_candidates_restart_and_original_exit(tmp_path, monkeypatch):
    clock = Clock()
    clock.at = instant('2026-11-26') + timedelta(hours=12)
    parameter = _parameter(altcoins=['AAAUSDT','BBBUSDT','CCCUSDT'],exclude_symbols=['DDDUSDT'])
    series = {
        'BTCUSDT': list(daily('2026-11-24', [100, 80] + [80] * 14)),
        'AAAUSDT': list(daily('2026-11-24', [10, 8, 8, 8, 10, 10, 20, 20, 10, 10, 10, 10, 10, 10, 16, 16],
                              lows=[9, 5, 5, 7] + [7] * 12)),
        'BBBUSDT': list(daily('2026-11-24', [10, 8, 8, 8, 10, 10, 10, 20, 20, 10, 10, 10, 10, 10, 10, 16],
                              lows=[9, 5, 7, 5] + [7] * 12)),
        'CCCUSDT': [(*row[:5], 1, row[-1]) for row in daily('2026-11-24',[10,8]+[8]*14)],
        'DDDUSDT': [(*row[:5], 1000, row[-1]) for row in daily('2026-11-24',[10,8]+[8]*14)],
    }
    missing_second = series['AAAUSDT'][6]  # second scheduled open, supplied later on its UTC day
    missing_entry = series['AAAUSDT'][7]  # original Dec 1 open
    missing_exit = series['AAAUSDT'][14]  # original Dec 8 close
    series['AAAUSDT'] = [row for row in series['AAAUSDT'] if row not in (missing_second,missing_entry, missing_exit)]
    missing_rank=series['CCCUSDT'].pop(1)  # rank must be known even for an ultimately ineligible asset
    write_market(tmp_path / 'perpetual', '1d', series)
    with Harness(tmp_path, clock=clock) as h:
        publish(h, 'crash-twap', parameter, replay='2026-11-25')
        assert h.command('start').status_code == 200
        clock.at = instant('2026-11-28') + timedelta(hours=12)
        h.catch_up()
        assert not positions(h.client)
        gap=next(a for a in h.client.get('/api/portfolio/health').json()['data']['applications'] if a['app_id']=='crash-twap')
        assert gap['selection_state']=='unavailable' and gap['oldest_unresolved_day']=='2026-11-26'
        from test_i10_adapter_acceptance import append
        append(tmp_path/'perpetual','1d','CCCUSDT',[missing_rank])
        clock.at+=timedelta(seconds=60)
        h.catch_up()
        rows = positions(h.client)
        assert {row['symbol'] for row in rows} == {'AAAUSDT', 'BBBUSDT'}, h.client.get('/api/portfolio/health').json()
        assert len({row['basket_event_id'] for row in rows}) == 1
        assert all(row['position_state'] == 'pending_entry' for row in rows)
        # Compare the actual research producer's complete candidate path to
        # the dated worker's captured schedules, not a reconstructed formula.
        producer = importlib.import_module('01_crash_twap')
        from core.research_transaction_adapters import canonical_crash_trades
        config = producer.ResolvedStudyConfig(start_date='2026-11-25', end_date='2026-12-09',
            universe_symbols=parameter.altcoins, benchmark_symbols=[parameter.benchmark_symbol],
            crash_window_days=parameter.crash_window_days, crash_threshold=parameter.crash_threshold,
            crash_day_volume_top_n=parameter.crash_day_volume_top_n, retest_window_days=parameter.retest_window_days,
            retest_tolerances=[parameter.retest_tolerance], breadth_thresholds=[parameter.breadth_threshold],
            post_signal_candidate_window_days=parameter.post_signal_candidate_window_days,
            open_entry_delay_days=parameter.open_entry_delay_days, open_entry_split_days=parameter.open_entry_split_days,
            forward_windows=[parameter.forward_window_days], basket_notional=parameter.basket_notional,
            exclude_symbols=parameter.exclude_symbols, data_dir=str(tmp_path / 'perpetual'))
        # Research is a retrospective over the complete fixture, independent
        # of the simulated portfolio clock and the machine's current date.
        class ResearchDatetime(datetime):
            @classmethod
            def now(cls, tz=None):
                cutoff = instant('2026-12-10')
                return cutoff.astimezone(tz) if tz is not None else cutoff.replace(tzinfo=None)

        with monkeypatch.context() as patch:
            patch.setattr(producer, 'datetime', ResearchDatetime)
            _, universe, _, _, entries, returns, _, _ = producer.run_study(config)
        assert set(universe['altcoin_symbol'])=={'AAAUSDT','BBBUSDT'}
        canonical, _ = canonical_crash_trades(entries, returns, config, strategy_id='buy_after_crash_split_entry', split_entry=True)
        assert len(canonical) == 1 and canonical[0]['symbol'] == 'BBBUSDT'
        for row in rows:
            native, = entries.loc[entries['altcoin_symbol'].eq(row['symbol'])].to_dict('records')
            detail = h.client.get('/api/portfolio/positions/' + row['lot_id']).json()['data']['plan']
            assert detail['signal_reference_date'] == native['candidate_activation_date']
            assert detail['buys'][0]['reference_date'] == native['entry_start_date']
            assert detail['buys'][-1]['reference_date'] == native['entry_end_date']
        assert entries.loc[entries['altcoin_symbol'].eq('AAAUSDT'), 'fill_status'].iloc[0] == 'skipped'
        # Revising only an owned old retest bar can make the producer report a
        # later activation on a newly completed day. Its existing natural
        # parent/candidate lot must retain the original schedule, not clone.
        original_aaa=next(r for r in rows if r['symbol']=='AAAUSDT')
        con = lib_candle.connect_path(lib_candle.db_path_for_interval('1d', data_dir=tmp_path / 'perpetual'), read_only=False)
        try:
            con.execute("UPDATE candles SET low=7 WHERE symbol='AAAUSDT' AND open_time='2026-11-26'")
            con.execute("UPDATE candles SET low=5 WHERE symbol='AAAUSDT' AND open_time='2026-11-28'")
        finally:
            con.close()
        h.sim.manifests['crash-twap'].deactivate()
        publish(h,'crash-twap',parameter,replay='2026-11-25')
        clock.at = instant('2026-11-29') + timedelta(hours=12)
        with h.sim.store.connection(True) as c:
            c.execute("CREATE TRIGGER owned_crash_fee_failure BEFORE INSERT ON sim_fee BEGIN SELECT RAISE(ABORT,'fixture Crash fee failure'); END")
        h.catch_up()
        with h.sim.store.connection() as c:
            failed, = c.execute("SELECT id,output_path FROM sim_attempt WHERE kind='maintenance' AND state='failed'").fetchall()
            assert failed['output_path'] is None
            assert c.execute('SELECT COUNT(*) FROM sim_fill').fetchone()[0] == 0
            assert c.execute('SELECT COUNT(*) FROM sim_fee').fetchone()[0] == 0
            assert c.execute('SELECT COUNT(*) FROM sim_funding').fetchone()[0] == 0
        with h.sim.store.connection(True) as c:
            c.execute('DROP TRIGGER owned_crash_fee_failure')
        clock.at += timedelta(seconds=5)
        h.sim.cycle()
        h.catch_up()
        current = positions(h.client)
        assert {r['lot_id'] for r in current}=={r['lot_id'] for r in rows}
        assert next(r for r in current if r['symbol']=='AAAUSDT')['signal_reference_date']=='2026-11-26'
        with h.sim.store.connection() as c:
            revised=c.execute("SELECT o.body FROM sim_outcome o JOIN sim_scope s USING(work_key) WHERE s.strategy_day='2026-11-28'").fetchone()
            assert revised and original_aaa['lot_id'] in json.loads(revised[0])['lot_ids']
        # The completed Nov 29 close is valid for the first acquisition. A
        # missing Nov 30 open arrives later that same UTC day and changes the
        # whole-quantity basis, rendering that older close ineligible.
        clock.at=instant('2026-11-30')+timedelta(hours=12)
        h.catch_up()
        one=next(r for r in positions(h.client) if r['symbol']=='AAAUSDT')
        assert one['filled_buy_count']==1 and one['price_state']=='current'
        assert one['mark_reference_date']=='2026-11-29' and one['mark_price']=='10'
        append(tmp_path/'perpetual','1d','AAAUSDT',[missing_second])
        clock.at+=timedelta(seconds=60)
        h.catch_up()
        two=next(r for r in positions(h.client) if r['symbol']=='AAAUSDT')
        assert two['filled_buy_count']==2 and two['quantity_basis_revision']>one['quantity_basis_revision']
        assert two['price_state']=='missing' and two['mark_price'] is None and two['marked_value_usdt'] is None
        # An absent benchmark blocks new dated selection but must not gate
        # saved asset-priced entries, valuation or the original exit.
        con = lib_candle.connect_path(lib_candle.db_path_for_interval('1d', data_dir=tmp_path / 'perpetual'), read_only=False)
        try:
            con.execute("DELETE FROM candles WHERE symbol='BTCUSDT'")
        finally:
            con.close()
        clock.at = instant('2026-12-03') + timedelta(hours=12)
        h.catch_up()
        rows = positions(h.client)
        by_symbol = {row['symbol']: row for row in rows}
        assert by_symbol['AAAUSDT']['filled_buy_notional_usdt'] == '66.666666666666666666'
        assert by_symbol['BBBUSDT']['filled_buy_notional_usdt'] == '100'
        health = next(a for a in h.client.get('/api/portfolio/health').json()['data']['applications'] if a['app_id'] == 'crash-twap')
        assert health['selection_state'] == 'unavailable'
        h.sim.manifests['crash-twap'].deactivate()
        assert_child_evidence(h, 'crash-twap')
        old_token = h.client.get('/api/portfolio/revision').json()['read_token']
        with h.sim.store.connection() as c:
            tables = ('sim_basket', 'sim_lot', 'sim_plan', 'sim_leg', 'sim_fill', 'sim_fee', 'sim_funding', 'sim_outcome')
            saved = {name: [tuple(r) for r in c.execute(f'SELECT * FROM {name} ORDER BY 1')] for name in tables}
    restored = tmp_path / 'runtime'
    # Ordinary restart retains authoritative financial rows.
    from engine.db import Store
    with Store('real', restored, clock) as store:
        with store.connection() as c:
            for name, values in saved.items():
                assert [tuple(r) for r in c.execute(f'SELECT * FROM {name} ORDER BY 1')] == values
    app = isolated_app(tmp_path, clock, runtime_root=restored)
    with TestClient(app, base_url='http://127.0.0.1') as client:
        assert client.get('/api/portfolio/revision').json()['read_token'] != old_token
        sim = app.state.simulation
        clock.at = instant('2026-12-10') + timedelta(hours=12)
        for _ in range(40):
            sim.cycle()
            pending = sim.pending()
            if not pending:
                break
            app.state.jobs.domain = 'simulation'
            try:
                sim.execute(pending, app.state.jobs)
            finally:
                app.state.jobs.domain = None
        else:
            pytest.fail('restored fixture did not reach idle')
        after = positions(client)
        assert {row['lot_id'] for row in after} == {row['lot_id'] for row in rows}
        by_symbol = {row['symbol']: row for row in after}
        assert by_symbol['AAAUSDT']['position_state'] == 'open'
        assert by_symbol['AAAUSDT']['sealed_unspent_allocation_usdt'] == '33.333333333333333334'
        assert by_symbol['BBBUSDT']['position_state'] == 'closed'
        # Three equal allocations at 10/20/20 give 6.666... units;
        # exit 16 produces 106.666... gross proceeds and 6.46 net.
        # C1's separate 19.78 harmonic example has only two buys (50 each).
        assert by_symbol['BBBUSDT']['net_realized_pnl_usdt'] == '6.46'
        assert abs(Decimal(by_symbol['BBBUSDT']['gross_return_pct']) - Decimal(str(canonical[0]['gross_return_pct']))) < Decimal('1e-7')
        # The original missing close appears later. Also supply the already
        # sealed entry: it must never be posted or repriced after the horizon.
        con = lib_candle.connect_path(lib_candle.db_path_for_interval('1d', data_dir=tmp_path / 'perpetual'), read_only=False)
        try:
            lib_candle.append_candles('1d', 'AAAUSDT', pd.DataFrame(
                [missing_entry, missing_exit], columns=lib_candle.RAW_COLUMNS),
                data_dir=tmp_path / 'perpetual', connection=con)
        finally:
            con.close()
        clock.at += timedelta(minutes=2)
        for _ in range(40):
            sim.cycle()
            pending = sim.pending()
            if not pending:
                break
            app.state.jobs.domain = 'simulation'
            try:
                sim.execute(pending, app.state.jobs)
            finally:
                app.state.jobs.domain = None
        else:
            pytest.fail('recovered original exit did not reach idle')
        after = {row['symbol']: row for row in positions(client)}
        assert after['AAAUSDT']['position_state'] == 'closed'
        assert after['AAAUSDT']['net_realized_pnl_usdt'] == '13.186666666666666667'
        assert after['AAAUSDT']['sealed_unspent_allocation_usdt'] == '33.333333333333333334'
        assert after['BBBUSDT']['net_realized_pnl_usdt'] == '6.46'
        assert_replay_finances(sim.store, 'crash-twap')
        with duckdb.connect(str(sim.trade_history.path), read_only=True) as analytics:
            assert analytics.execute(
                "SELECT symbol,filled_buy_count,sealed_buy_count,net_realized_pnl_usdt "
                "FROM crash_twap_trades ORDER BY symbol"
            ).fetchall() == [('AAAUSDT', 2, 1, Decimal('13.186666666666666667')), ('BBBUSDT', 3, 0, Decimal('6.46'))]
        with sim.store.connection() as c:
            assert c.execute('SELECT COUNT(*) FROM sim_fill').fetchone()[0] == 7
            assert c.execute('SELECT COUNT(*) FROM sim_fee').fetchone()[0] == 7
            assert c.execute('SELECT COUNT(*) FROM sim_funding').fetchone()[0] == 7


def test_all_four_publications_shared_worker_and_discarded_output_restart(tmp_path, monkeypatch):
    clock = Clock()
    clock.at = instant('2026-11-26') + timedelta(hours=12)
    write_market(tmp_path / 'perpetual', '1d', {
        'TESTUSDT': list(daily('2026-11-24', [10, 10, 12, 10, 15])),
        'VOLUSDT': list(daily('2026-11-23', [10, 11, 10, 11, 10])),
        'BTCUSDT': list(daily('2026-11-24', [100, 80, 80, 80])),
        'AAAUSDT': list(daily('2026-11-24', [10, 8, 8, 8], opens=[10, 10, 10, 10], lows=[9, 5, 5, 7])),
        'BBBUSDT': list(daily('2026-11-24', [10, 8, 8, 8], opens=[10, 10, 10, 10], lows=[9, 5, 7, 5])),
    })
    write_market(tmp_path / 'five-minute', '5m', {'TESTUSDT': list(five_minute('2026-11-26', [10, 10, 12]))})
    with Harness(tmp_path, clock=clock) as h:
        publish(h, 'low-volatility', contracts.LowVolatilityParameterIdentity(
            symbol='VOLUSDT', volatility_window_days=2, minimum_prior_history_windows=1,
            percentile_threshold_pct=100, forward_horizon_days=15))
        publish(h, 'spikescope', contracts.SpikeScopeParameterIdentity(
            symbol='TESTUSDT', window_days=2, target_return_pct=10, forward_days=2))
        publish(h, 'dip', contracts.DipParameterIdentity(symbol='TESTUSDT', analysis='intraday-drop',
            threshold_fraction=0.05, horizon_days=2, signal_mode=None, crossings_only=None))
        publish(h, 'crash-twap', _parameter(), replay='2026-11-25')
        assert h.command('start').status_code == 200
        clock.at = instant('2026-11-27') + timedelta(hours=12)
        manual = {}
        for app_id in ('spikescope', 'low-volatility', 'dip', 'crash-twap'):
            service = h.app.state.jobs.live_services[app_id]
            job, replayed = service.submit('i10-manual-' + app_id, h.sim.manifests[app_id].active())
            assert not replayed
            manual[app_id] = (service, job.job_id)
        h.sim.cycle()
        assert h.sim.pending() is None  # all four global slots are occupied
        with h.sim.store.connection() as c:
            assert h.sim._capacity(c) == 4
            assert c.execute('SELECT COUNT(*) FROM sim_attempt').fetchone()[0] == 0
        service, job_id = manual.pop('dip')
        service.transition(job_id, 'cancelled', 'Owned fixture releases capacity')
        h.sim.cycle()
        admitted = h.sim.pending()
        assert admitted and admitted['app_id'] == 'dip'
        for service, job_id in manual.values():
            service.transition(job_id, 'cancelled', 'Owned fixture releases capacity')
        h.catch_up(limit=80)
        first = positions(h.client)
        assert {row['app_id'] for row in first} == {'low-volatility', 'spikescope', 'dip', 'crash-twap'}
        assert len(first) == 4
        overlap = [row for row in first if row['symbol'] == 'TESTUSDT']
        assert len(overlap) == 2 and len({row['lot_id'] for row in overlap}) == 2
        assert {row['market_type'] for row in overlap} == {'perpetual'}
        assert len({row['source_binding_id'] for row in overlap}) == 2
        # Pause at the fresh result boundary; it must not be committed or replayed.
        accept = h.sim._accept_result
        interrupted = []

        def pause_before_acceptance(attempt_id, data):
            with h.sim.store.connection() as c:
                row = c.execute('SELECT * FROM sim_attempt WHERE id=?', (attempt_id,)).fetchone()
            if row['app_id'] == 'crash-twap' and row['kind'] == 'strategy':
                interrupted.append(attempt_id)
                assert h.command('pause').status_code == 200
            return accept(attempt_id, data)

        monkeypatch.setattr(h.sim, '_accept_result', pause_before_acceptance)
        clock.at = instant('2026-11-28') + timedelta(hours=12)
        h.catch_up(limit=80)
        assert len(interrupted) == 1
        assert len(positions(h.client)) == 4
        old_ids = {row['lot_id'] for row in first}
        with h.sim.store.connection() as c:
            row = c.execute('SELECT state,output_path FROM sim_attempt WHERE id=?', (interrupted[0],)).fetchone()
            assert row['state'] == 'interrupted' and row['output_path'] is None
            assert not c.execute('SELECT 1 FROM sim_file_reference WHERE attempt_id=?', (interrupted[0],)).fetchone()
            count_before = c.execute('SELECT COUNT(*) FROM sim_fill').fetchone()[0]
        old_runtime_token = h.client.get('/api/portfolio/revision').json()['read_token']
    target = tmp_path / 'runtime'
    app = isolated_app(tmp_path, clock, runtime_root=target)
    with TestClient(app, base_url='http://127.0.0.1') as client:
        client.get('/portfolio')
        revision = client.get('/api/portfolio/revision').json()
        assert revision['read_token'] != old_runtime_token
        control = revision['data']['control']
        assert control['control_state'] == 'paused'
        sim = app.state.simulation
        sim.cycle()
        assert {row['lot_id'] for row in positions(client)} == old_ids
        response = client.post('/api/portfolio/control', headers={
            'Origin': 'http://127.0.0.1', 'X-CSRF-Token': app.state.csrf}, json={
                'command': 'resume', 'portfolio_id': control['portfolio_id'],
                'expected_control_revision': control['control_revision'], 'control_request_key': 'i10-held-resume'})
        assert response.status_code == 200, response.text
        from test_i10_adapter_acceptance import drain
        drain(app)  # fresh physical calculation after Resume
        after = positions(client)
        assert len(after) == 5 and old_ids < {row['lot_id'] for row in after}
        assert {row['symbol'] for row in after if row['app_id'] == 'crash-twap'} == {'AAAUSDT', 'BBBUSDT'}
        with sim.store.connection() as c:
            assert c.execute('SELECT state FROM sim_attempt WHERE id=?', (interrupted[0],)).fetchone()[0] == 'interrupted'
            assert c.execute('SELECT COUNT(*) FROM sim_fill').fetchone()[0] == count_before
            assert c.execute('SELECT COUNT(*) FROM sim_fee').fetchone()[0] == count_before


def test_saved_mark_remains_last_known_on_source_error_and_exit_waits(tmp_path):
    with Harness(tmp_path) as h:
        h.publish()
        assert h.command('start').status_code == 200
        h.clock.at = instant('2026-11-25') + timedelta(hours=12)
        h.catch_up()
        initial, = positions(h.client)
        assert initial['price_state'] == 'current' and initial['marked_value_usdt'] == '100'
        h.sim.manifests['spikescope'].deactivate()
        market = lib_candle.db_path_for_interval('1d', data_dir=tmp_path / 'perpetual').resolve()
        assert market.is_relative_to(tmp_path.resolve())
        hidden = market.with_suffix('.owned-fixture-held')
        market.rename(hidden)
        try:
            h.clock.at = instant('2026-11-27') + timedelta(hours=12)
            h.catch_up()
            pending, = positions(h.client)
            assert pending['lot_id'] == initial['lot_id']
            assert pending['position_state'] == 'open'
            assert pending['price_state'] == 'stale' and pending['evaluation_state'] == 'error'
            assert pending['mark_reference_date'] == '2026-11-24'
            assert pending['mark_price'] == '10' and pending['mark_lag_days'] == 2
            assert pending['mark_origin'] == 'saved_validated_mark'
            assert pending['quantity_basis_revision'] == initial['quantity_basis_revision']
            assert pending['marked_value_usdt'] == '100' and pending['total_net_pnl_usdt'] == '-0.1'
            assert pending['next_step']['reference_date'] == '2026-11-26'
            with h.sim.store.connection() as c:
                mark = json.loads(c.execute('SELECT body FROM sim_mark').fetchone()[0])
                assert mark['source_numeric_kind'] == 'float'
                assert c.execute('SELECT COUNT(*) FROM sim_fill').fetchone()[0] == 1
        finally:
            hidden.rename(market)
        h.clock.at += timedelta(minutes=6)
        h.catch_up()
        closed, = positions(h.client)
        assert closed['position_state'] == 'closed' and closed['net_realized_pnl_usdt'] == '59.74'


def test_committed_removal_pending_pointer_survives_restart_and_recovery(tmp_path, monkeypatch):
    with Harness(tmp_path) as h:
        original = h.publish()
        assert h.command('start').status_code == 200
        h.clock.at = instant('2026-11-25') + timedelta(hours=12)
        h.catch_up()
        before, = positions(h.client)
        manifest_store = h.sim.manifests['spikescope']
        write = manifest_store._atomic_write

        def interrupted_projection(path, text):
            if path == manifest_store.active_path:
                raise OSError('owned fixture interrupted pointer projection')
            return write(path, text)

        with monkeypatch.context() as scoped:
            scoped.setattr(manifest_store, '_atomic_write', interrupted_projection)
            with pytest.raises(OSError, match='interrupted pointer'):
                manifest_store.deactivate()
            assert manifest_store.pointer().shortlist_version == original.shortlist_version
            with pytest.raises(ValueError, match='configuration_projection_pending'):
                manifest_store.active()
            with h.sim.store.connection() as c:
                assert c.execute("SELECT projection_state FROM sim_publication WHERE app_id='spikescope'").fetchone()[0] == 'pending'
                assert c.execute("SELECT removed_at FROM sim_membership WHERE app_id='spikescope'").fetchone()[0]
            assert h.client.get('/api/portfolio/health').json()['data']['pending_projection_count'] == 1
        clock = h.clock
    target = tmp_path / 'runtime'
    clock.at = instant('2026-11-27') + timedelta(hours=12)
    app = isolated_app(tmp_path, clock, runtime_root=target)
    with TestClient(app, base_url='http://127.0.0.1') as client:
        sim = app.state.simulation
        assert sim.manifests['spikescope'].active() is None
        assert client.get('/api/portfolio/health').json()['data']['pending_projection_count'] == 0
        for _ in range(20):
            sim.cycle()
            pending = sim.pending()
            if pending is None:
                break
            app.state.jobs.domain = 'simulation'
            try:
                sim.execute(pending, app.state.jobs)
            finally:
                app.state.jobs.domain = None
        else:
            pytest.fail('owned pending projection continuation did not reach idle')
        closed, = positions(client)
        assert closed['lot_id'] == before['lot_id'] and closed['position_state'] == 'closed'
        assert closed['net_realized_pnl_usdt'] == '59.74'


def test_api_real_ledger_basket_counts_partial_net_and_activity_cohort(tmp_path):
    clock = Clock()
    clock.at = instant('2026-11-24') + timedelta(hours=12)
    write_market(tmp_path / 'perpetual', '1d', {'BBBUSDT': list(daily('2026-12-04', [12])),
        # This close predates the last acquisition of the current quantity;
        # it is not an eligible whole-lot mark for CCC.
        'CCCUSDT': list(daily('2026-12-01', [13]))})
    crash = contracts.CrashTwapParameterIdentity.model_validate(crash_parameter(2))
    partial = contracts.CrashTwapParameterIdentity.model_validate(crash_parameter(3))
    spike = contracts.SpikeScopeParameterIdentity(symbol='AAAUSDT', window_days=2, target_return_pct=10, forward_days=2)
    with Harness(tmp_path, clock=clock) as h:
        publish(h, 'crash-twap', [crash, partial], replay='2026-11-24')
        publish(h, 'spikescope', spike)
        assert h.command('start').status_code == 200
        clock.at = instant('2026-12-05') + timedelta(hours=12)
        ledger = h.sim.ledger
        lots = {}
        for symbol in ASSETS:
            activation = date(2026, 11, 24) if symbol in ('AAAUSDT', 'DDDUSDT') else date(2026, 11, 30)
            references = tuple(Reference(reference_date=activation + timedelta(days=offset), phase='open') for offset in (1, 2))
            source = SourceBinding(**dict(h.sim.sources['crash-twap'], symbol=symbol))
            plan = PlanInput(app_id='crash-twap', methodology_version=crash.methodology_version,
                             parameter=crash.model_dump(mode='json'),
                             source_occurrence={'parent_event_id': 'crash-twap-event-i10-metrics', 'candidate_symbol': symbol},
                             signal_reference_date=activation, source=source, buys=references,
                             exit=Reference(reference_date=references[-1].reference_date + timedelta(days=7), phase='close'))
            keys = ledger.create_plan(plan)
            lot = lots[symbol] = keys['lot_id']
            if symbol != 'DDDUSDT':
                ledger.post_buy(leg_key(lot, 'buy', 0), '10')
                ledger.post_buy(leg_key(lot, 'buy', 1), '20' if symbol == 'AAAUSDT' else '10')
            if symbol in ('AAAUSDT', 'DDDUSDT'):
                ledger.reconcile_exit(lot, '16')
        spike_plan = PlanInput(app_id='spikescope', methodology_version=contracts.SPIKESCOPE_METHODOLOGY_VERSION,
                               parameter=spike.model_dump(mode='json'), source_occurrence={'event_id': 'i10-spike-metrics'},
                               signal_reference_date=date(2026, 12, 4),
                               source=SourceBinding(**dict(h.sim.sources['spikescope'], symbol='AAAUSDT')),
                               buys=(Reference(reference_date=date(2026, 12, 4), phase='close'),),
                               exit=Reference(reference_date=date(2026, 12, 6), phase='close'))
        ledger.create_plan(spike_plan)
        assert h.command('pause').status_code == 200
        h.catch_up()
        data = h.client.get('/api/portfolio/positions').json()['data']
        summary = data['summary']
        assert summary['basket_event_count'] == 2 and summary['lot_count'] == 5
        assert summary['planned_buy_allocation_usdt'] == '500'
        assert summary['net_realized_pnl_usdt'] == '19.78'
        assert summary['executed_fees_usdt'] == '0.42' and summary['total_funding_usdt'] == '300.42'
        assert summary['price_coverage_ratio'] == '0.5' and summary['partial_net_pnl_usdt'] == '39.58'
        assert summary['total_net_pnl_usdt'] is None and summary['marked_value_usdt'] is None
        assert h.client.get('/api/portfolio/overview').json()['data']['summary'] == summary
        by_symbol = {row['symbol']: row for row in data['rows'] if row['app_id'] == 'crash-twap'}
        assert by_symbol['DDDUSDT']['position_state'] == 'unfilled'
        assert by_symbol['BBBUSDT']['price_state'] == 'current'
        assert by_symbol['CCCUSDT']['price_state'] == 'missing'
        basket = by_symbol['BBBUSDT']['basket_event_id']
        filtered = h.client.get('/api/portfolio/positions', params={'basket_event_id': basket, 'symbol': 'BBBUSDT'}).json()['data']
        assert filtered['pagination']['total_matching'] == 1
        assert h.client.get('/api/portfolio/baskets/' + basket).json()['data']['basket_member_count_total'] == 4
        cohort = h.client.get('/api/portfolio/positions?from=2026-11-24&to=2026-11-24').json()['data']
        assert cohort['summary']['net_realized_pnl_usdt'] == '19.78'
        processed = h.client.get('/api/portfolio/activity?kind=fill&from=2026-12-05&to=2026-12-05').json()['data']['rows']
        assert any(row['side'] == 'sell' and row['reference_date'] == '2026-12-03' for row in processed)
        referenced = h.client.get('/api/portfolio/activity?kind=fill&date_basis=reference&from=2026-12-03&to=2026-12-03').json()['data']['rows']
        assert len(referenced) == 1 and referenced[0]['side'] == 'sell'
        # The same financial cohort progresses from partial coverage to full
        # coverage, then explicitly last-known/error on a real source failure.
        from test_i10_adapter_acceptance import append
        append(tmp_path / 'perpetual', '1d', 'CCCUSDT', list(daily('2026-12-04', [12])))
        clock.at += timedelta(minutes=6)
        h.catch_up()
        complete = h.client.get('/api/portfolio/overview').json()['data']['summary']
        # Partial net already deducts the unpriced lot's known entry fee;
        # recovering its mark adds gross +20 (not a second fee deduction).
        assert complete['price_coverage_ratio'] == '1' and complete['total_net_pnl_usdt'] == '59.58'
        market = lib_candle.db_path_for_interval('1d', data_dir=tmp_path / 'perpetual')
        hidden = market.with_suffix('.owned-fixture-absent')
        market.rename(hidden)
        try:
            clock.at += timedelta(minutes=6)
            h.catch_up()
            check = {row['symbol']:row for row in positions(h.client) if row['position_state'] == 'open'}
            assert all(check[s]['evaluation_state'] == 'error' for s in ('BBBUSDT', 'CCCUSDT'))
            assert all(check[s]['mark_origin'] == 'saved_validated_mark' for s in ('BBBUSDT','CCCUSDT'))
            assert h.client.get('/api/portfolio/overview').json()['data']['summary']['total_net_pnl_usdt'] == '59.58'
        finally:
            hidden.rename(market)
        assert h.command('resume').status_code == 200
        refs = tuple(Reference(reference_date=date(2026, 11, 25) + timedelta(days=i), phase='open') for i in range(3))
        plan = PlanInput(app_id='crash-twap', methodology_version=partial.methodology_version,
            parameter=partial.model_dump(mode='json'), source_occurrence={'parent_event_id':'crash-twap-event-metrics-partial',
                'candidate_symbol':'DDDUSDT'}, signal_reference_date=date(2026,11,24),
            source=SourceBinding(**dict(h.sim.sources['crash-twap'],symbol='DDDUSDT')), buys=refs,
            exit=Reference(reference_date=date(2026,12,4),phase='close'))
        extra = ledger.create_plan(plan)['lot_id']
        ledger.post_buy(leg_key(extra, 'buy', 0), '10')
        ledger.post_buy(leg_key(extra, 'buy', 1), '20')
        append(tmp_path / 'perpetual','1d','DDDUSDT',list(daily('2026-12-04',[16])))
        assert h.command('pause').status_code == 200
        clock.at += timedelta(minutes=6)
        h.catch_up()
        result = h.client.get('/api/portfolio/positions/' + extra).json()['data']
        assert result['position_state']=='closed' and result['net_realized_pnl_usdt']=='13.186666666666666667'
        assert result['sealed_unspent_allocation_usdt']=='33.333333333333333334'
