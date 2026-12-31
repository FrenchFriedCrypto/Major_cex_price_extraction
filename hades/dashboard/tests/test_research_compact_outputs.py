"""Database publication, identity integrity, and lossless output-mode checks."""

import importlib
import json

import duckdb
import numpy as np
import pandas as pd
import pytest

from core.transaction_csv import compact_stable_id, stable_id
from engine.crash_twap import CrashTwapRepository
from engine.dip import DipRepository
from engine.research import ResearchRepository


def _assert_compact(db, table, columns):
    for column in columns:
        assert db.execute(f"SELECT count(*) FROM {table} WHERE {column} IS NOT NULL AND "
                          f"NOT regexp_full_match({column}, '[0-9a-f]{{20}}(:[0-9a-f]{{20}})?')").fetchone()[0] == 0


def test_compaction_preserves_hashes_and_compound_identity():
    a, b = stable_id("some-strategy-run", 1), stable_id("some-strategy", 2)
    assert compact_stable_id(a) == a[-20:]
    assert compact_stable_id(f"{a}:{b}") == f"{a[-20:]}:{b[-20:]}"
    assert compact_stable_id(a[-20:]) == a[-20:]
    assert compact_stable_id("BTCUSDT_20240101") == "BTCUSDT_20240101"
    assert compact_stable_id(None) is None


def test_dip_database_only_preserves_candidate_and_blocker_links(tmp_path, monkeypatch):
    from core import dip_study
    dip = dip_study.IntradaySweep()
    stamps = pd.date_range("2024-01-01", periods=5 * 288, freq="5min")
    bars = pd.DataFrame({"Open time": stamps, "Open": 10., "High": 11., "Low": 9., "Close": 10.})
    def open_dip_source(*args, **kwargs):
        db = duckdb.connect(":memory:")
        db.register("fixture_bars", bars)
        db.execute('CREATE TABLE candles AS SELECT \'TESTUSDT\' AS symbol, "Open time" AS open_time, '
                   '"Open", "High", "Low", "Close" FROM fixture_bars')
        return db
    monkeypatch.setattr(dip, "open_database_for_read", open_dip_source)
    monkeypatch.setattr(dip, "select_source_symbols", lambda *a: (["TESTUSDT"], 1))
    monkeypatch.setattr(dip, "OUTPUT_DIR", tmp_path)
    monkeypatch.setattr(dip, "THRESHOLDS", (0.05,))
    monkeypatch.setattr(dip, "HORIZON_DAYS", (2, 3))
    monkeypatch.setattr(dip, "MIN_CLOSED_TRADES", 0)  # Retain the small audit fixture.
    monkeypatch.setattr(dip, "SOURCE_CUTOFF_UTC", "2024-01-05T23:55:00Z")
    monkeypatch.setattr(dip, "MAX_WORKERS", 1)
    dip.main()
    path = tmp_path / dip.ARTIFACT_OUTPUT_FILENAME
    assert set(tmp_path.iterdir()) == {path}
    with duckdb.connect(str(path), read_only=True) as db:
        assert db.execute("SELECT count(*) FROM parameter_results").fetchone()[0] == 2
        assert db.execute("SELECT count(*) FROM parameter_trades").fetchone()[0] > 0
        assert db.execute("SELECT count(*) FROM candidate_selection_audit WHERE selection_status='suppressed'").fetchone()[0] > 0
        _assert_compact(db, "parameter_results", ("parameter_id",))
        _assert_compact(db, "parameter_trades", ("parameter_id", "parameter_trade_id", "trade_id", "run_id", "source_event_id"))
        _assert_compact(db, "candidate_selection_audit", ("parameter_id", "event_id", "blocking_event_id"))
        assert db.execute("""SELECT count(*) FROM parameter_trades t LEFT JOIN candidate_selection_audit a
            ON t.parameter_id=a.parameter_id AND t.source_event_id=a.event_id WHERE a.event_id IS NULL""").fetchone()[0] == 0
        assert db.execute("""SELECT count(*) FROM candidate_selection_audit a LEFT JOIN candidate_selection_audit b
            ON a.parameter_id=b.parameter_id AND a.blocking_event_id=b.event_id
            WHERE a.selection_status='suppressed' AND b.event_id IS NULL""").fetchone()[0] == 0
        dip.DipSweepStore.validate(db)
        assert db.execute("SELECT min(mae_pct) FROM parameter_trades").fetchone()[0] == pytest.approx(100 * (9 / 9.5 - 1))
        assert db.execute("SELECT count(*) FROM parameter_trades WHERE status='open' AND mae_pct IS NOT NULL").fetchone()[0] == 0
        trade_id = db.execute("SELECT parameter_trade_id FROM parameter_trades LIMIT 1").fetchone()[0]
    # Research readers use the stored opaque identifiers, not the live-ID format.
    with DipRepository(path).connection() as db:
        assert db.execute("SELECT count(*) FROM parameter_results").fetchone()[0] == 2
    assert DipRepository(path).trade(trade_id)["parameter_trade_id"] == trade_id
    rows = DipRepository(path).result_page({}).rows
    assert any(row["mae_count"] > 0 and row["worst_mae_pct"] < 0 for row in rows)


def test_spikescope_preserves_consolidated_report_and_compact_trade_keys(tmp_path):
    spike = importlib.import_module("05_spike_price")
    source = tmp_path / "candles.csv"
    close = 10. * 1.2 ** np.arange(25)
    pd.DataFrame({"date": pd.date_range("2024-01-01", periods=25), "close": close, "low": close * .5}).to_csv(source, index=False)
    output = tmp_path / "output"
    path, manifest = output / "spike.duckdb", output / "spike.json"
    assert spike.main(["sweep", str(source), "--symbol", "TESTUSDT",
                       "--window-days", "3", "--target-return-pcts", "10", "--horizons", "2",
                       "--minimum-mean-return-pct=-100", "--minimum-median-return-pct=-100",
                       "--minimum-worst-return-pct=-100", "--output", str(manifest),
                       "--trades-output", str(path)]) == 0
    assert set(output.iterdir()) == {path, manifest}
    assert json.loads(manifest.read_text(encoding="utf-8"))["qualifying_parameter_result_count"] > 0
    with duckdb.connect(str(path), read_only=True) as db:
        assert db.execute("SELECT count(*) FROM qualifying_trades").fetchone()[0] > 0
        _assert_compact(db, "qualifying_trades", ("parameter_trade_id", "trade_id", "run_id", "source_event_id"))
        assert db.execute("SELECT count(*) FROM qualifying_trades WHERE parameter_trade_id != run_id || ':' || trade_id").fetchone()[0] == 0
        assert db.execute("SELECT min(mae_pct) FROM qualifying_trades").fetchone()[0] == pytest.approx(-40)
        trade_id = db.execute("SELECT parameter_trade_id FROM qualifying_trades LIMIT 1").fetchone()[0]
    assert ResearchRepository(path).trade(trade_id)["parameter_trade_id"] == trade_id
    row = ResearchRepository(path).result_page({}).rows[0]
    assert row["mae_count"] > 0 and row["worst_mae_pct"] == pytest.approx(-40)
    # Legacy databases without the additive column remain queryable.
    with duckdb.connect(str(path)) as db:
        for index in ("qualifying_trade_id_idx", "qualifying_trade_parameters_idx", "qualifying_trade_dates_idx"):
            db.execute(f"DROP INDEX {index}")
        db.execute("ALTER TABLE qualifying_trades DROP COLUMN mae_pct")
    assert ResearchRepository(path).result_page({}).rows[0]["worst_mae_pct"] is None


def test_crash_sweep_preserves_public_keys_and_compacts_trade_fill_links(tmp_path):
    crash = importlib.import_module("01_crash_twap")
    symbols = [f"ALT{i:03}USDT" for i in range(100)]
    config = crash.ResolvedStudyConfig(start_date="2024-01-02", end_date="2024-01-15", universe_symbols=symbols,
        benchmark_symbols=["BTCUSDT"], crash_window_days=1, crash_threshold=-.15, crash_day_volume_top_n=len(symbols),
        retest_window_days=3, retest_tolerances=[.02], breadth_thresholds=[.5], post_signal_candidate_window_days=3,
        open_entry_delay_days=1, open_entry_split_days=1, forward_windows=[2], output_dir=str(tmp_path))
    frames = {}
    for markets, closes, lows in ((["BTCUSDT"], [100, 80] + [80]*13, [99, 79] + [79]*13),
                                  (symbols, [10, 8]+[8]*13, [9, 5, 5]+[7]*12)):
        opened = np.maximum(closes, 10)
        frame = pd.DataFrame({"open": opened, "high": opened+1, "low": lows, "close": closes,
                                      "volume": 100.}, index=pd.date_range("2024-01-01", periods=15))
        frames.update({symbol: frame.copy() for symbol in markets})
    path = tmp_path / "crash.duckdb"
    sweep = crash.SweepConfig(config, {key: [getattr(config, key)] for key in crash.SWEEP_GRID_DEFAULTS}, path)
    assert crash.run_sweep(crash, sweep, ohlcv_by_symbol=frames, workers=1, duckdb_worker_threads=1) == path
    assert set(tmp_path.iterdir()) == {path}
    with duckdb.connect(str(path), read_only=True) as db:
        assert db.execute("SELECT count(*) FROM trades").fetchone()[0] == 100
        _assert_compact(db, "trades", ("trade_id", "run_id"))
        _assert_compact(db, "fills", ("trade_id", "run_id", "fill_id"))
        _assert_compact(db, "breadth_observations", ("breadth_id", "universe_id", "retest_group_id"))
        assert db.execute("SELECT count(*) FROM fills f LEFT JOIN trades t USING (trade_id) WHERE t.trade_id IS NULL").fetchone()[0] == 0
        assert db.execute("SELECT min(mae_pct) FROM trades").fetchone()[0] == pytest.approx(-30)
        assert db.execute("SELECT worst_mae_pct FROM parameter_metrics").fetchone()[0] == pytest.approx(-30)
        assert db.execute("SELECT config_id,parameter_id FROM parameter_results").fetchone() == (
            crash.sweep_config_id(config), crash.parameter_id(config, "BTCUSDT", .02, .5, 2))
        parameter_id, trade_id = db.execute("SELECT parameter_id,trade_id FROM trades LIMIT 1").fetchone()
    repo = CrashTwapRepository(path)
    assert repo.validate_publication_rows()
    row = repo.results()["rows"][0]
    assert row["mae_count"] > 0 and row["worst_mae_pct"] == pytest.approx(-30)
    detail = repo.trade(parameter_id, trade_id)
    assert detail is not None
    assert detail["trade"]["trade_id"] == trade_id
