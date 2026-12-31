"""Manual Research refresh, publication identity and database-only backup contracts."""

from contextlib import closing
from datetime import timedelta
import sqlite3

import duckdb
import pytest

from engine import historical_performance
from engine.navigation import RESEARCH_APPS
from engine.research import ResearchRepository
from simulation_fixtures import Harness


def test_research_apps_no_longer_have_data_quality_pages(tmp_path):
    with Harness(tmp_path) as h:
        for app in RESEARCH_APPS:
            root = f'/research/{app}'
            page = h.client.get(root + '/overview')
            assert page.status_code == 200, app
            assert root + '/quality' not in page.text, app
            assert h.client.get(root + '/quality').status_code == 404, app
            assert h.client.get(f'/api/research/{app}/section/quality').status_code == 404, app
        for route in ('/research/quality', '/api/research/section/quality'):
            assert h.client.get(route).status_code == 404
        # Removing the UI does not remove the dedicated JSON diagnostic APIs.
        for app in ('low-volatility', 'dip', 'crash-twap'):
            diagnostic = h.client.get(f'/api/research/{app}/quality')
            assert diagnostic.status_code in (200, 503), app
            assert diagnostic.headers['content-type'].startswith('application/json'), app


def test_research_overviews_keep_summary_content_not_diagnostic_sections():
    import re
    from engine.app import TEMPLATES
    from engine.navigation import CRASH_TWAP_PAGES, DIP_PAGES

    common = dict(view='overview', title='Overview', mode='demo', csrf='test',
                  research_apps=RESEARCH_APPS, live_apps={}, views={}, error=None)
    timestamp = '2026-11-30T00:00:00Z'
    review = [{'symbol': 'TESTUSDT', 'note': 'Retired overview review marker'}]
    cases = [
        ('research_section.html', dict(overview=dict(available=True,
            counts=dict(unique_parameter_sets=12, total_trades=8, closed_trades=6, open_trades=2),
            metadata=dict(generated_at_utc=timestamp, symbols_processed=3, symbols_discovered=3,
                symbols_skipped=0, symbol_parameter_permutations_evaluated=24,
                parameter_grid={'window_days': [3, 7]}), file=dict(path='example.duckdb'))),
            ['Parameter grid', 'Resolved path']),
        ('low_volatility_sections/overview.html', dict(metadata=dict(
            parameter_result_count=12, parameter_trade_count=8, closed_trade_count=6,
            open_trade_count=2, symbols_successful=3, symbols_requested=3,
            symbols_skipped=0, symbols_failed=0, generated_at_utc=timestamp),
            grid=dict(volatility_window_days_requested=[7, 14], volatility_window_days_evaluated=[7, 14],
                percentile_threshold_pct_requested=[10], percentile_threshold_pct_evaluated=[10],
                minimum_prior_history_windows=3, forward_horizon_days=[2, 4]),
            utc=str, recent=review), ['6 closed · 2 open', 'Parameter grid']),
        ('dip.html', dict(dip_pages=DIP_PAGES, unavailable=None, payload=dict(available=True,
            counts=dict(parameter_count=12, zero_event_parameters=3, selected_count=8,
                        suppressed_count=1, closed_count=6, pending_count=1,
                        missing_forward_candle_count=1, symbol_count=3), metadata=dict(generated_at_utc=timestamp),
            path='example.duckdb')), ['6 closed · 2 open', 'Browse all combinations']),
        ('crash_twap.html', dict(pages=CRASH_TWAP_PAGES, root='/research/crash-twap',
            api_root='/api/research/crash-twap', metadata=dict(generated_at_utc=timestamp,
                schema_version=3, manifest=dict(requested_grid={'horizon': [2, 4]}, resolved_settings={},
                    counts=dict(source_failed_symbols=0, source_skipped_symbols=1))),
            data=dict(counts=dict(configurations=2, parameter_results=12, crash_events=3,
                                  event_summaries=6, trades=8, fills=10, source_coverage=4),
                      outcomes=[dict(outcome_status='closed', count=6), dict(outcome_status='pending_horizon', count=2)])),
            ['Parameter grid and sweep totals', 'Requested grid', 'Explore Strategy Results']),
    ]
    retired = ('Study provenance', 'Artifact provenance', 'Run provenance', 'Exit reasons',
               'Missing outcomes', 'Recently viewed', 'Recently reviewed', 'Read-only database',
               'Published sweep', 'Evaluation statuses', 'Trade outcomes', '<span>Unavailable outcomes</span>',
               'Retired overview review marker', 'RETIRED_COVERAGE_MARKER')
    for template, context, retained in cases:
        rendered = TEMPLATES.get_template(template).render(**common, **context)
        main = rendered.split('<main ', 1)[-1].split('</main>', 1)[0]
        cards = re.findall(r'<div class="metric"><span>(.*?)</span><strong>(.*?)</strong>', main)
        assert cards == [('Parameter results', '12'), ('Canonical events', '8'), ('Symbols', '3')], (template, cards)
        for label in retired:
            assert label.lower() not in main.lower(), (template, label)
        for label in (*retained, timestamp):
            assert label in main, (template, label)

def test_research_refresh_and_publication_revision_do_not_probe_dataset(tmp_path, monkeypatch):
    with Harness(tmp_path) as h:
        for route in ('/api/research/fingerprint', '/api/research/spikescope/fingerprint',
                      '/api/research/low-volatility/fingerprint'):
            assert h.client.get(route).status_code == 404
        page = h.client.get('/research/spikescope/overview')
        assert page.status_code == 200
        assert 'Manual refresh' in page.text and 'id="polling"' not in page.text
        script = h.client.get('/static/research.js').text
        assert 'checkArtifact' not in script and '/fingerprint' not in script

        h.publish()
        url = '/api/live/spikescope/historical-performance/revision'
        first = h.client.get(url).json()
        assert first['publication_version']

        def no_dataset_probe(*args, **kwargs):
            raise AssertionError('publication revision must not inspect research files')

        monkeypatch.setattr(historical_performance, '_marker', no_dataset_probe)
        assert h.client.get(url).json() == first
        h.clock.at += timedelta(seconds=1)
        h.publish()
        second = h.client.get(url).json()
        assert second['publication_version'] != first['publication_version']
        assert second['source_revision'] != first['source_revision']


def test_research_quality_reports_schema_without_hashing_dataset(tmp_path):
    artifact = tmp_path / 'incompatible.duckdb'
    with closing(duckdb.connect(str(artifact))) as conn:
        conn.execute('CREATE TABLE evidence(label VARCHAR)')
    quality = ResearchRepository(artifact).quality()
    assert quality['available'] and not quality['compatible']
    assert quality['file']['size_bytes'] > 0
    assert 'sha256' not in quality['file']


def test_sqlite_backup_contains_committed_financial_history_only(tmp_path):
    with Harness(tmp_path) as h:
        h.publish()
        assert h.command('start').status_code == 200
        h.clock.at += timedelta(days=2)
        h.catch_up()
        for route in ('settings', 'health'):
            result = h.client.get('/api/portfolio/' + route).json()['data']
            assert result['backup'] == {'kind': 'sqlite_only', 'full_bundle': False}
            assert 'pending_ingestion_count' not in result
        backup = h.sim.store.backup()
        assert backup.suffix == '.sqlite3'
        assert list(backup.parent.iterdir()) == [backup]
        with h.sim.store.connection() as saved, closing(sqlite3.connect(backup)) as copied:
            assert copied.execute('PRAGMA integrity_check').fetchone()[0] == 'ok'
            for table in ('sim_lot', 'sim_fill', 'sim_fee', 'sim_funding', 'sim_outcome'):
                expected = [tuple(row) for row in saved.execute(f'SELECT * FROM {table} ORDER BY 1')]
                assert expected
                assert copied.execute(f'SELECT * FROM {table} ORDER BY 1').fetchall() == expected
            assert not saved.execute('SELECT 1 FROM sim_file_reference').fetchone()
            assert not saved.execute('SELECT 1 FROM sim_attempt WHERE output_path IS NOT NULL').fetchone()
