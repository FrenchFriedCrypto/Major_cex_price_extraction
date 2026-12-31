"""Run a disposable populated Portfolio for manual browser verification."""

import argparse
from datetime import datetime, timedelta, timezone
import importlib
from pathlib import Path
import socket

import uvicorn

from conftest import is_new_fixture_path  # sets isolated test import paths
from simulation_fixtures import Clock, Harness, isolated_app
from engine import output_contracts as contracts
from engine.market_updater import schedule_today
from test_i10_adapter_acceptance import append, drain
from test_simulation_i10_integration import daily, five_minute, instant, publish, write_market
from test_simulation_crash_twap_critical import _parameter


def research_shortlist_fixture(root, clock):
    """Real, small producer artifact; all review/publication writes stay in the fixture."""
    source = root / 'prices.csv'
    source.write_text('date,close\n' + ''.join(
        f'{(datetime(2026, 11, 1) + timedelta(days=i)).date()},{price}\n'
        for i, price in enumerate([10, 10, 12, 14, 16, 10, 10, 12, 14, 16, 18])
    ), encoding='utf-8')
    artifact = root / 'spikescope.duckdb'
    producer = importlib.import_module('05_spike_price')

    def sweep(horizons):
        assert producer.main(['sweep', str(source), '--symbol', 'TESTUSDT',
                              '--window-days', '2', '--target-return-pcts', '10', '--horizons', horizons,
                              '--minimum-mean-return-pct', '-100', '--minimum-median-return-pct', '-100',
                              '--minimum-worst-return-pct', '-100', '--output', str(root / 'sweep.json'),
                              '--trades-output', str(artifact)]) == 0
        clock.at = datetime.now(timezone.utc)

    sweep('2,3')
    app = isolated_app(root, clock, research_path=artifact)

    @app.post('/__i10_fixture/remove-horizon')
    def remove_horizon():
        sweep('2')
        return {'stage': 'remove-horizon', 'clock': clock.at.isoformat()}

    return app


def matrix_fixture(root, clock):
    clock.at = instant('2026-11-26') + timedelta(hours=12)
    write_market(root / 'perpetual', '1d', {
        'TESTUSDT': list(daily('2026-11-24', [10, 10, 12, 10, 15])),
        'BTCUSDT': list(daily('2026-11-24', [100, 80] + [80] * 14)),
        'AAAUSDT': [(row) for i, row in enumerate(daily('2026-11-24',
            [10, 8, 8, 8, 10, 10, 20, 20, 10, 10, 10, 10, 10, 10, 16, 16],
            lows=[9, 5, 5, 7] + [7] * 12)) if i not in (7, 14, 15)],
        'BBBUSDT': list(daily('2026-11-24', [10, 8, 8, 8], lows=[9, 5, 7, 5])),
    })
    write_market(root / 'five-minute', '5m', {'TESTUSDT': list(five_minute('2026-11-26', [10, 10, 12]))})
    with Harness(root, clock=clock) as h:
        append(root / 'perpetual', '1d', 'VOLUSDT', list(daily('2026-11-23', [10 + i % 2 for i in range(19)])))
        manifests = {
            'low-volatility': publish(h, 'low-volatility', contracts.LowVolatilityParameterIdentity(
                symbol='VOLUSDT', volatility_window_days=2, minimum_prior_history_windows=1,
                percentile_threshold_pct=100, forward_horizon_days=15)),
            'spikescope': publish(h, 'spikescope', contracts.SpikeScopeParameterIdentity(
                symbol='TESTUSDT', window_days=2, target_return_pct=10, forward_days=2)),
            'dip': publish(h, 'dip', contracts.DipParameterIdentity(symbol='TESTUSDT', analysis='intraday-drop',
                threshold_fraction=.05, horizon_days=2, signal_mode=None, crossings_only=None)),
            'crash-twap': publish(h, 'crash-twap', _parameter(), replay='2026-11-25')}
        for store in h.sim.manifests.values():
            store.deactivate()
    app = isolated_app(root, clock)

    # Fixed, test-only clock/source stages. This route exists only in this
    # disposable loopback fixture, never in the shipping dashboard app.
    @app.post('/__i10_fixture/{stage}')
    def stage_fixture(stage: str):
        sim = app.state.simulation
        if stage in ('updater-running', 'updater-next-running', 'updater-partial', 'updater-failed', 'updater-successful'):
            # Presentation fixture only: the matrix has no running coordinator
            # and never starts a real market downloader.
            updater = app.state.market_updater
            updater.enabled = True
            state = 'running' if stage == 'updater-next-running' else stage.removeprefix('updater-')
            targets = updater.targets
            current = (targets[-1] if stage == 'updater-next-running' else targets[0]) if state == 'running' else None
            completed = (targets[:-1] if stage == 'updater-next-running' else []) if state == 'running' else targets
            results = []
            for target in completed:
                result_state = 'failed' if state == 'failed' or (state == 'partial' and target == targets[-1]) else 'successful'
                results.append({**target, 'state': result_state, 'succeeded': 12 if result_state == 'successful' else 0,
                                'failed': 0 if result_state == 'successful' else 1,
                                'error': 'Fixture source lock unavailable' if result_state == 'failed' else None})
            with sim.store.connection(True) as connection:
                saved = updater._read(connection)
                saved.update(state=state, last_attempted_update=sim.now(),
                             scheduled_for=schedule_today(clock()).isoformat(),
                             current_target=current, attempt_targets=targets, results=results,
                             finished_at=None if state == 'running' else sim.now(),
                             last_error='Fixture source lock unavailable' if state in ('partial', 'failed') else None)
                if state == 'successful':
                    saved['last_successful_update'] = sim.now()
                updater._save(connection, saved)
        elif stage == 'publish':
            for app_id, manifest in manifests.items():
                sim.manifests[app_id].publish(manifest)
        elif stage == 'capture':
            clock.at = instant('2026-11-27') + timedelta(hours=12)
            drain(app)
        elif stage in ('all-source-error','all-source-recover'):
            for folder,interval in [('perpetual','1d'),('five-minute','5m')]:
                source=root/folder/'duckdb'/f'klines_{interval}.duckdb'
                hidden=source.with_suffix('.owned-absent')
                if stage=='all-source-error':
                    source.rename(hidden)
                else:
                    hidden.rename(source)
            clock.at+=timedelta(minutes=6)
            drain(app)
        elif stage == 'queue':
            clock.at = instant('2026-11-28') + timedelta(hours=12)
            sim.cycle()
        elif stage == 'hold':
            accept = sim._accept_result
            def pause_before_acceptance(attempt, data):
                with sim.store.connection() as conn:
                    row = conn.execute('SELECT app_id,kind FROM sim_attempt WHERE id=?', (attempt,)).fetchone()
                    control = sim._control(conn)
                if row['app_id'] == 'crash-twap' and row['kind'] == 'strategy':
                    sim.control({'command': 'pause','portfolio_id': control['portfolio_id'],
                        'expected_control_revision': control['control_revision'], 'control_request_key': 'fixture-hold-pause'})
                return accept(attempt, data)
            sim._accept_result = pause_before_acceptance
            try:
                drain(app)
            finally:
                sim._accept_result = accept
        elif stage == 'catchup':
            drain(app)
        elif stage == 'later':
            drain(app)
            for store in sim.manifests.values():
                store.deactivate()
            clock.at = instant('2026-12-03') + timedelta(hours=12)
            drain(app)
        elif stage in ('error', 'source-recover'):
            source = root / 'perpetual/duckdb/klines_1d.duckdb'
            hidden = source.with_suffix('.owned-absent')
            if stage == 'error':
                source.rename(hidden)
            else:
                hidden.rename(source)
            clock.at += timedelta(minutes=6)
            drain(app)
        elif stage == 'stale':
            clock.at = instant('2026-12-10') + timedelta(hours=12)
            drain(app)
        elif stage == 'exit':
            append(root / 'perpetual', '1d', 'AAAUSDT', list(daily('2026-12-08', [16])))
            clock.at = instant('2026-12-12') + timedelta(hours=12)
            drain(app)
        elif stage == 'tick':
            drain(app)
        else:
            raise ValueError('Unknown owned fixture stage')
        return {'stage': stage, 'clock': clock.at.isoformat()}

    return app


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--root', type=Path, required=True)
    fixture = parser.add_mutually_exclusive_group()
    fixture.add_argument('--matrix', action='store_true', help='Four-study dated browser acceptance fixture')
    fixture.add_argument('--shortlist', action='store_true', help='SpikeScope research publication fixture')
    args = parser.parse_args()
    root = args.root.resolve()
    if not is_new_fixture_path(root):
        parser.error('use a fresh root under dashboard/.work')
    root.mkdir()
    clock = Clock()
    if args.shortlist:
        app = research_shortlist_fixture(root, clock)
    elif args.matrix:
        app = matrix_fixture(root, clock)
    else:
        with Harness(root, clock=clock) as h:
            h.publish()
            assert h.command('start').status_code == 200
            clock.at = datetime(2026, 11, 25, 12, tzinfo=timezone.utc)
            h.catch_up()
        app = isolated_app(root, clock, start_jobs=True)
    with socket.socket() as sock:
        sock.bind(('127.0.0.1', 0))
        sock.listen(128)
        print('I10_BROWSER_PORT', sock.getsockname()[1], flush=True)
        uvicorn.Server(uvicorn.Config(app, access_log=False, log_level='warning', log_config=None)).run(sockets=[sock])


if __name__ == '__main__':
    main()
