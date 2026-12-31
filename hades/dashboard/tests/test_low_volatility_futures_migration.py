"""Market cutover must never reinterpret an immutable Spot signal or lot."""
from datetime import timedelta
from decimal import Decimal
import importlib
from types import SimpleNamespace

import pandas as pd
import pytest
from starlette.testclient import TestClient

from engine import output_contracts as contracts, simulation as simulation_module
from engine.market_updater import MarketUpdater
from engine.portfolio_models import MARKETS
from engine.shortlists import ShortlistManifestStore
from simulation_fixtures import Clock, Harness, isolated_app
from test_i10_adapter_acceptance import drain
from test_simulation_i10_integration import daily, instant, positions, publish, write_market


def test_legacy_spot_publication_and_lot_survive_new_futures_activation(tmp_path, monkeypatch):
    app_id = 'low-volatility'
    old_method = contracts.LOW_VOLATILITY_SPOT_METHODOLOGY_VERSION
    new_method = contracts.LOW_VOLATILITY_METHODOLOGY_VERSION
    clock = Clock()
    clock.at = instant('2026-11-04') + timedelta(hours=12)
    parameter = contracts.LowVolatilityParameterIdentity(symbol='VOLUSDT', volatility_window_days=2,
        minimum_prior_history_windows=1, percentile_threshold_pct=100, forward_horizon_days=15)
    legacy_root, futures_root = tmp_path / 'legacy-spot', tmp_path / 'perpetual'
    old_prices = [10 + i % 2 for i in range(25)]
    write_market(legacy_root, '1d', {'VOLUSDT': list(daily('2026-11-01', old_prices))})
    write_market(futures_root, '1d', {'VOLUSDT': list(daily('2026-11-02', [100 + 10 * (i % 2) for i in range(25)]))})

    # Build a genuine pre-cutover portfolio and published Spot snapshot using
    # the previous market/method configuration, then reopen with new defaults.
    with Harness(tmp_path, clock=clock) as h:
        with monkeypatch.context() as legacy:
            legacy.setattr(contracts, 'LOW_VOLATILITY_METHODOLOGY_VERSION', old_method)
            legacy.setattr(simulation_module, 'LOW_VOLATILITY_METHODOLOGY_VERSION', old_method)
            legacy.setitem(MARKETS, app_id, 'spot')
            legacy.setitem(ShortlistManifestStore._SUPPORTED_METHODOLOGIES, app_id, old_method)
            legacy.setitem(h.sim.sources, app_id, {**h.sim.sources[app_id], 'market_type': 'spot', 'declared_root': str(legacy_root)})
            jobs = h.app.state.low_volatility_live_jobs
            legacy.setattr(jobs, 'methodology_version', old_method)
            old_manifest = publish(h, app_id, parameter)
            assert h.command('start').status_code == 200
            clock.at = instant('2026-11-05') + timedelta(hours=12)
            h.catch_up()
            old_lot, = positions(h.client)
            assert old_lot['market_type'] == 'spot'
            job, _ = jobs.submit('legacy-spot-refresh', old_manifest)
            producer = importlib.import_module('03_low_volatile')
            candles = pd.DataFrame({'Close': old_prices[:4]}, index=pd.date_range('2026-11-01', periods=4))
            result, = producer.evaluate_live_symbol(candles, [parameter], clock.at.date() - timedelta(days=1),
                                                   legacy_root / 'duckdb' / 'klines_1d.duckdb')
            assert result.state == 'BUY'
            result = result.model_copy(update={'evidence': {k:v for k,v in result.evidence.items() if k != 'source_market'}})
            snapshot = contracts.LowVolatilityLiveEvaluationSnapshot(run_id='legacy-spot-run',
                request=contracts.LowVolatilityLiveEvaluationRequest(request_id=job.job_id, app_id=app_id,
                    shortlist_version=old_manifest.shortlist_version, requested_at=clock.at),
                shortlist=old_manifest, methodology_version=old_method, calculated_at=clock.at,
                completion_status='complete', results=[result])
            path = jobs.staging_path(job.job_id)
            path.write_text(snapshot.model_dump_json(), encoding='utf-8')
            assert jobs.publish(job.job_id, snapshot, path).promoted_as_current
    app = isolated_app(tmp_path, clock)
    with TestClient(app, base_url='http://127.0.0.1') as client:
        client.get('/portfolio')
        sim = app.state.simulation
        jobs = app.state.low_volatility_live_jobs
        assert sim.sources[app_id]['market_type'] == 'perpetual'
        assert sim.manifests[app_id].active() == old_manifest
        assert jobs.snapshot_for_job(job.job_id) == snapshot
        status = jobs.status()
        assert status['active_methodology_supported'] is False
        assert status['current_snapshot']['actionable_buy_parameter_count'] == 0
        headers = {'Origin': 'http://127.0.0.1', 'X-CSRF-Token': app.state.csrf}
        refresh = client.post('/api/live/low-volatility/refresh', json={'request_key': 'blocked-spot-refresh'}, headers=headers)
        assert refresh.status_code == 409 and 'Legacy Spot' in refresh.text
        page = client.get('/live/low-volatility')
        assert page.status_code == 200 and 'Futures 1d source' in page.text
        updater = MarketUpdater(sim, False)
        assert any(t['market'] == 'spot' and t['data_root'] == str(legacy_root) for t in updater.targets)
        with sim.store.connection() as c:
            assert not sim._configuration_ready(c, app_id)
        new_manifest = publish(SimpleNamespace(root=tmp_path, clock=clock, sim=sim), app_id, parameter)
        assert new_manifest.methodology_version == new_method
        with sim.store.connection() as c:
            assert sim._configuration_ready(c, app_id)
            members = c.execute('SELECT methodology_version,removed_at FROM sim_membership WHERE app_id=? ORDER BY activation_revision', (app_id,)).fetchall()
            assert [(m['methodology_version'], bool(m['removed_at'])) for m in members] == [(old_method, True), (new_method, False)]
        clock.at = instant('2026-11-06') + timedelta(hours=12)
        with pytest.raises(producer.LiveModeError, match='Legacy Spot'):
            producer.evaluate_live_shortlist(old_manifest, data_dir=futures_root, clock=clock)
        future_snapshot = producer.evaluate_live_shortlist(new_manifest, data_dir=futures_root, clock=clock)
        future_result, = future_snapshot.results
        assert future_result.state == 'BUY' and future_result.evidence['evaluated_close_usdt'] == 110
        assert future_result.evidence['source_market'] == producer.MARKET_ID
        drain(app)
        lots = positions(client)
        assert {lot['market_type'] for lot in lots} == {'spot', 'perpetual'}
        new_lot = next(lot for lot in lots if lot['market_type'] == 'perpetual')
        for lot, root, method in ((old_lot, legacy_root, old_method), (new_lot, futures_root, new_method)):
            detail = client.get('/api/portfolio/positions/' + lot['lot_id']).json()['data']
            assert detail['plan']['source']['declared_root'] == str(root)
            assert detail['plan']['methodology_version'] == method
        clock.at = instant('2026-11-20') + timedelta(hours=12)
        drain(app)
        old_after = next(lot for lot in positions(client) if lot['lot_id'] == old_lot['lot_id'])
        assert old_after['position_state'] == 'closed'
        assert old_after['market_type'] == 'spot'
        assert abs(Decimal(old_after['gross_return_pct']) - (Decimal(10)/Decimal(11)-1)*100) < Decimal('1e-7')
