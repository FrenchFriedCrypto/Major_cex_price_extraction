"""Missing altcoin history must not invalidate an otherwise complete sweep."""
from contextlib import closing
from dataclasses import replace
from datetime import datetime, timezone
import importlib
import json
import sqlite3
import sys

import duckdb
import lib_candle
import pandas as pd
import pytest

from engine.crash_twap import CrashTwapRepository
from simulation_fixtures import candles


producer = importlib.import_module("01_crash_twap")


def freeze_study_clock(monkeypatch, instant):
    class FrozenDatetime(datetime):
        @classmethod
        def now(cls, tz=None):
            return instant.astimezone(tz) if tz is not None else instant.replace(tzinfo=None)

    monkeypatch.setattr(producer, "datetime", FrozenDatetime)


@pytest.fixture
def batches_db(tmp_path):
    path = tmp_path / "batches.db"
    with closing(sqlite3.connect(path)) as connection:
        connection.execute("CREATE TABLE batch_top_symbols (batch_id INTEGER, symbol TEXT)")
        connection.executemany("INSERT INTO batch_top_symbols VALUES (?, ?)", [
            (1, "AAAUSDT"), (1, "BTCUSDT"), (1, "USDCUSDT"),
            (2, "AAAUSDT"), (2, "EOSUSDT"),
        ])
        connection.commit()
    return path


@pytest.fixture
def config(tmp_path, batches_db, monkeypatch):
    freeze_study_clock(monkeypatch, datetime(2026, 11, 30, tzinfo=timezone.utc))
    root = tmp_path / "candles"
    candles(root, symbol="BTCUSDT", closes=[100, 100, 70, 70, 70, 70, 70, 70, 70])
    candles(root, symbol="AAAUSDT", closes=[10, 10, 7, 7, 7, 8, 9, 10, 11])
    candles(root, symbol="OUTSIDEUSDT", closes=[10, 10, 7, 7, 7, 8, 9, 10, 11])
    args = producer.build_parser().parse_args([
        "--single-config", "--data-dir", str(root), "--batches-db", str(batches_db),
    ])
    return producer.load_config(args, config_data_override={
        "start_date": "2026-11-19", "end_date": "2026-11-26",
        "benchmark_symbols": ["BTCUSDT"], "exclude_symbols": ["USDCUSDT"], "crash_window_days": 1,
        "crash_threshold": -0.15, "crash_day_volume_top_n": 2,
        "retest_window_days": 3, "retest_tolerances": [0.01], "breadth_thresholds": [0.6],
        "post_signal_candidate_window_days": 1, "open_entry_delay_days": 1,
        "open_entry_split_days": 1, "forward_windows": [1],
    })


def test_missing_altcoin_is_skipped_and_merged_sweep_publishes(config, tmp_path, monkeypatch):
    monkeypatch.setattr(producer, "MIN_CLOSED_TRADES", 0)
    grids = {name: [getattr(config, name)] for name in producer.SWEEP_GRID_DEFAULTS}
    grids["crash_threshold"] = [-0.15, -0.2]
    sweep = producer.SweepConfig(config, grids, tmp_path / "sweep.duckdb")
    path = producer.run_sweep(producer, sweep, workers=1, duckdb_worker_threads=1)

    with duckdb.connect(str(path), read_only=True) as connection:
        manifest = json.loads(connection.execute("SELECT manifest_json FROM manifest").fetchone()[0])
        assert manifest["status"] == "complete"
        assert manifest["counts"]["source_failed_symbols"] == 0
        assert manifest["counts"]["source_skipped_symbols"] == 1
        assert manifest["counts"]["benchmark_parameter_results"] == 2
        assert manifest["counts"]["failed"] == 0
        assert manifest["resolved_settings"]["altcoins"] == ["AAAUSDT", "EOSUSDT"]
        assert manifest["resolved_settings"]["batches_db"] == config.batches_db
        assert connection.execute("SELECT symbol FROM source_coverage ORDER BY symbol").fetchall() == [
            ("AAAUSDT",), ("BTCUSDT",), ("EOSUSDT",),
        ]
        assert connection.execute("SELECT load_status, valid_bar_count, failure_type, failure_detail FROM source_coverage WHERE symbol='EOSUSDT'").fetchone() == (
            "skipped", 0, "FileNotFoundError", "No stored 1d candles for EOSUSDT")
        assert connection.execute("SELECT count(*) FROM eligible_universe WHERE altcoin_symbol='EOSUSDT'").fetchone()[0] == 0
        assert connection.execute("SELECT count(*) FROM eligible_universe WHERE altcoin_symbol='AAAUSDT'").fetchone()[0] > 0
        assert connection.execute("SELECT count(*) FROM trades").fetchone()[0] > 0

    # The dashboard must accept the completed artifact and show skipped symbols first.
    repository = CrashTwapRepository(path)
    assert repository.metadata()["status"] == "complete"
    assert repository.quality()["coverage"][0]["symbol"] == "EOSUSDT"


@pytest.mark.parametrize("single_config", [True, False])
def test_batch_universe_config_modes(tmp_path, batches_db, single_config):
    argv = ["--data-dir", str(tmp_path), "--batches-db", str(batches_db)]
    if single_config:
        argv.append("--single-config")
    args = producer.build_parser().parse_args(argv)
    config = producer.load_config(args) if single_config else producer.load_sweep_config(args).base
    assert config.universe_symbols == ["AAAUSDT", "EOSUSDT", "USDCUSDT"]
    assert config.benchmark_symbols == ["BTCUSDT", "ETHUSDT"]
    assert config.batches_db == str(batches_db.resolve())


def test_legacy_batch_subset_does_not_limit_new_research(tmp_path, batches_db):
    config_file = tmp_path / "config.json"
    config_file.write_text(json.dumps({
        "batches_db": str(batches_db), "altcoins": ["EOSUSDT"],
    }), encoding="utf-8")
    args = producer.build_parser().parse_args([
        "--data-dir", str(tmp_path), "--config-file", str(config_file),
    ])
    assert producer.load_sweep_config(args).base.universe_symbols == ["AAAUSDT", "EOSUSDT", "USDCUSDT"]


@pytest.mark.parametrize("state, error, message", [
    ("missing", FileNotFoundError, "Batch database not found"),
    ("no_table", ValueError, "Cannot read batch_top_symbols"),
    ("empty", ValueError, "No symbols in batch_top_symbols"),
    ("excluded", ValueError, "At least one altcoin symbol is required"),
])
def test_unusable_batch_membership_fails_without_fallback(tmp_path, state, error, message):
    path = tmp_path / "batches.db"
    if state != "missing":
        with closing(sqlite3.connect(path)) as connection:
            if state in {"empty", "excluded"}:
                connection.execute("CREATE TABLE batch_top_symbols (symbol TEXT)")
            if state == "excluded":
                connection.execute("INSERT INTO batch_top_symbols VALUES ('BTCUSDT'), ('ETHUSDT')")
            connection.commit()
    before = path.read_bytes() if path.exists() else None
    args = producer.build_parser().parse_args(["--data-dir", str(tmp_path), "--batches-db", str(path)])
    with pytest.raises(error, match=message):
        producer.load_sweep_config(args)
    assert (path.read_bytes() if path.exists() else None) == before


def test_sweep_cannot_overwrite_batch_database(tmp_path, batches_db):
    args = producer.build_parser().parse_args([
        "--data-dir", str(tmp_path), "--batches-db", str(batches_db), "--artifact-path", str(batches_db),
    ])
    with pytest.raises(ValueError, match="source batch database"):
        producer.load_sweep_config(args)


def test_missing_benchmark_remains_a_source_failure(config):
    snapshot = producer.load_all_ohlcv(replace(config, benchmark_symbols=["EOSUSDT"]))
    assert snapshot.coverage["EOSUSDT"]["load_status"] == "failed"


def test_missing_store_is_not_a_symbol_skip(config, tmp_path):
    snapshot = producer.load_all_ohlcv(replace(config, data_dir=str(tmp_path / "absent")))
    assert {row["load_status"] for row in snapshot.coverage.values()} == {"failed"}


@pytest.mark.parametrize("fill_missing_prices", [False, True])
def test_bulk_load_preserves_daily_frames_and_coverage(config, monkeypatch, capsys, fill_missing_prices):
    root = config.data_dir
    candles(root, symbol="GAPUSDT", omit=("2026-11-21",))
    candles(root, symbol="OLDUSDT", first=datetime(2026, 10, 1))
    config = replace(config, start_date="2026-11-20", end_date="2026-11-24",
                     universe_symbols=[*config.universe_symbols, "GAPUSDT", "OLDUSDT"],
                     fill_missing_prices=fill_missing_prices)

    index = pd.date_range("2026-11-19", "2026-11-24", freq="D")
    expected = {}
    for symbol in ("BTCUSDT", "AAAUSDT", "GAPUSDT", "OLDUSDT"):
        raw = producer.fetch_daily_ohlcv(symbol, "2026-11-19", "2026-11-24", root)
        expected[symbol] = producer.align_ohlcv(raw, index, fill_missing_prices)

    # Observe actual SQL execution after the read-only store's schema checks.
    original_open = producer.open_database_for_read
    queries = []
    connections = []

    class TrackedConnection:
        def __init__(self, connection):
            self.connection = connection
            self.closed = False

        def execute(self, sql, parameters):
            queries.append((sql, parameters))
            return self.connection.execute(sql, parameters)

        def close(self):
            self.connection.close()
            self.closed = True

    def traced_open(*args, **kwargs):
        connection = TrackedConnection(original_open(*args, **kwargs))
        connections.append(connection)
        return connection

    monkeypatch.setattr(producer, "open_database_for_read", traced_open)
    snapshot = producer.load_all_ohlcv(config)
    assert len(connections) == 1 and connections[0].closed
    assert len(queries) == 1
    assert set(queries[0][1][:-1]) == set(config.benchmark_symbols + config.universe_symbols)
    assert set(snapshot) == set(config.benchmark_symbols + config.universe_symbols)
    for symbol, frame in expected.items():
        pd.testing.assert_frame_equal(snapshot[symbol], frame)
        assert snapshot[symbol].attrs == frame.attrs

    gap = snapshot.coverage["GAPUSDT"]
    assert (gap["available_start_date"], gap["available_end_date"]) == ("2026-11-19", "2026-11-24")
    assert (gap["valid_bar_count"], gap["missing_day_count"], gap["imputed_day_count"]) == (
        5, 1, int(fill_missing_prices))
    assert snapshot.coverage["OLDUSDT"]["load_status"] == "loaded"
    assert snapshot.coverage["OLDUSDT"]["valid_bar_count"] == 0
    assert snapshot.coverage["EOSUSDT"]["load_status"] == "skipped"
    output = capsys.readouterr().out
    assert "Daily data loaded:   35 candles across 4 symbols" in output
    assert "Loading BTCUSDT" not in output


def test_bulk_load_excludes_uncompleted_candles(config, monkeypatch):
    candles(config.data_dir, symbol="TODAYUSDT", first=datetime(2026, 11, 25), closes=[20])
    freeze_study_clock(monkeypatch, datetime(2026, 11, 25, 12, tzinfo=timezone.utc))
    config = replace(config, end_date="2026-11-25", universe_symbols=[*config.universe_symbols, "TODAYUSDT"])
    snapshot = producer.load_all_ohlcv(config)
    assert snapshot["BTCUSDT"].loc["2026-11-24", "close"] == 70
    assert snapshot["BTCUSDT"].loc["2026-11-25"].isna().all()
    assert snapshot.coverage["BTCUSDT"]["available_end_date"] == "2026-11-24"
    assert snapshot.coverage["TODAYUSDT"]["load_status"] == "skipped"


def test_bulk_query_failure_marks_all_symbols_failed(config, monkeypatch):
    class BrokenConnection:
        closed = False

        def execute(self, *args):
            raise duckdb.IOException("bulk candle read failed")

        def close(self):
            self.closed = True

    connection = BrokenConnection()
    monkeypatch.setattr(producer, "open_database_for_read", lambda *args, **kwargs: connection)
    snapshot = producer.load_all_ohlcv(config)
    assert connection.closed
    assert {row["load_status"] for row in snapshot.coverage.values()} == {"failed"}
    assert {row["failure_type"] for row in snapshot.coverage.values()} == {"IOException"}
    assert all(frame.isna().all().all() for frame in snapshot.values())


def test_bulk_load_with_no_matching_histories(config, capsys):
    snapshot = producer.load_all_ohlcv(replace(config, benchmark_symbols=["MISSINGBTCUSDT"],
                                              universe_symbols=["EOSUSDT"]))
    assert snapshot.coverage["MISSINGBTCUSDT"]["load_status"] == "failed"
    assert snapshot.coverage["EOSUSDT"]["load_status"] == "skipped"
    assert all(frame.isna().all().all() for frame in snapshot.values())
    assert "Daily data loaded:   0 candles across 0 symbols" in capsys.readouterr().out


def test_invalid_symbol_does_not_fail_other_symbols(config):
    snapshot = producer.load_all_ohlcv(replace(config, benchmark_symbols=["BTCUSDT", "INVALID/SYMBOL"]))
    assert snapshot.coverage["INVALID/SYMBOL"]["load_status"] == "failed"
    assert snapshot.coverage["BTCUSDT"]["load_status"] == "loaded"
    assert snapshot.coverage["EOSUSDT"]["load_status"] == "skipped"


def test_other_symbol_processing_errors_remain_failures(config, monkeypatch):
    original = producer._prepare_daily_ohlcv

    def broken_read(frame, symbol, *args, **kwargs):
        if symbol == "AAAUSDT":
            raise OSError("candle read failed")
        return original(frame, symbol, *args, **kwargs)

    monkeypatch.setattr(producer, "_prepare_daily_ohlcv", broken_read)
    snapshot = producer.load_all_ohlcv(config)
    assert snapshot.coverage["AAAUSDT"]["load_status"] == "failed"
    assert snapshot.coverage["EOSUSDT"]["load_status"] == "skipped"


def test_top_parameter_strategies_rank_and_limit():
    def row(identity, mean, median, count=3, status="completed"):
        return dict(parameter_id=identity, average_return_pct=mean, median_return_pct=median,
                    returned_filled_count=count, status=status)

    rows = [row(f"p{index:02}", index, index) for index in range(12)]
    rows += [row("a", 11, 12), row("b", 11, 12, 4), row("c", 11, 12, 4),
             row("failed", 100, 100, status="failed"), row("empty", 100, 100, 0),
             row("infinite", float("inf"), 100), row("missing", 100, float("nan"))]
    ranked = producer.top_parameter_strategies(pd.DataFrame(rows[::-1]))
    assert ranked["rank"].tolist() == list(range(1, 11))
    assert ranked["parameter_id"].tolist() == ["b", "c", "a", "p11", "p10", "p09", "p08", "p07", "p06", "p05"]


def test_top_parameter_strategies_empty_and_negative(capsys):
    results = pd.DataFrame([dict(parameter_id="loss", status="completed", returned_filled_count=1,
                                 average_return_pct=-10., median_return_pct=-10.)])
    assert producer.top_parameter_strategies(results)["parameter_id"].tolist() == ["loss"]
    producer.print_top_parameter_strategies(results.iloc[:0], "simple")
    assert "No parameter sets with completed trades" in capsys.readouterr().out


@pytest.mark.parametrize("single_config", [True, False])
def test_cli_prints_ranked_pooled_trade_metrics(config, tmp_path, monkeypatch, capsys, single_config):
    candles(config.data_dir, symbol="EOSUSDT", closes=[20, 20, 14, 14, 14, 13, 12, 11, 10])
    # Fifty rising and fifty falling markets reach the publication boundary
    # on each completed horizon. The final horizon extends past the cutoff.
    symbols = ["AAAUSDT", "EOSUSDT"]
    with closing(lib_candle.connect_database("1d", data_dir=config.data_dir)) as db:
        for source in ("AAAUSDT", "EOSUSDT"):
            rows = lib_candle.load_raw_candles("1d", source, connection=db)
            for i in range(1, 50):
                symbol = f"{source[:-4]}{i:02}USDT"
                lib_candle.append_candles("1d", symbol, rows, connection=db)
                symbols.append(symbol)
    with closing(sqlite3.connect(config.batches_db)) as db:
        db.executemany("INSERT INTO batch_top_symbols VALUES (3, ?)", [(s,) for s in symbols[2:]])
        db.commit()
    config = replace(config, universe_symbols=symbols, crash_day_volume_top_n=len(symbols),
                     forward_windows=[1, 2, 20], output_dir=str(tmp_path / "output"))
    config_path = tmp_path / "config.json"
    config_path.write_text(json.dumps(producer.resolved_settings(config)), encoding="utf-8")
    argv = ["01_crash_twap.py", "--config-file", str(config_path), "--workers", "1",
            "--duckdb-worker-threads", "1"]
    if single_config:
        argv.append("--single-config")
    monkeypatch.setattr(sys, "argv", argv)
    assert producer.main() == 0
    output = capsys.readouterr().out
    assert "Top 10 parameter strategies (highest mean closed-trade return)" in output

    if single_config:
        trades = pd.read_csv(tmp_path / "output" / config.trade_returns_filename)
    else:
        path = tmp_path / "output" / "crash_twap_parameter_sweep.duckdb"
        with duckdb.connect(str(path), read_only=True) as connection:
            trades = connection.execute("SELECT * FROM trades").fetchdf()
    closed = trades.loc[trades["outcome_status"].eq("closed")]
    expected = closed.groupby("research_horizon_days")["strategy_return_pct"].agg(["count", "mean", "median"])
    assert len(expected) == 2
    assert expected["count"].tolist() == [100, 100]
    expected = expected.sort_values("mean", ascending=False)

    settings = output.split("\nParameter settings\n", 1)[1].split("\n\n", 1)[0].splitlines()
    assert [int(line.split()[-1]) for line in settings[1:]] == expected.index.tolist()
    metrics = output.split("\nStrategy metrics (one observation per completed trade)\n", 1)[1].split("\n\n", 1)[0].splitlines()
    assert len(metrics) == 3
    for line, (_, row) in zip(metrics[1:], expected.iterrows()):
        fields = dict(zip(metrics[0].split(), line.split()))
        assert int(fields["closed_trades"]) == row["count"]
        assert float(fields["mean_%"]) == pytest.approx(row["mean"], abs=0.005)
        assert float(fields["median_%"]) == pytest.approx(row["median"], abs=0.005)


@pytest.mark.parametrize("single_config", [True, False])
def test_cli_reports_no_completed_parameter_strategies(config, tmp_path, monkeypatch, capsys, single_config):
    config = replace(config, crash_threshold=-0.95, output_dir=str(tmp_path / "output"))
    config_path = tmp_path / "config.json"
    config_path.write_text(json.dumps(producer.resolved_settings(config)), encoding="utf-8")
    argv = ["01_crash_twap.py", "--config-file", str(config_path), "--workers", "1",
            "--duckdb-worker-threads", "1"]
    if single_config:
        argv.append("--single-config")
    monkeypatch.setattr(sys, "argv", argv)
    assert producer.main() == 0
    output = capsys.readouterr().out
    if single_config:
        assert "No parameter sets have at least 100 closed trades; results discarded." in output
        assert not (tmp_path / "output" / config.trade_returns_filename).exists()
    else:
        assert "No parameter sets with completed trades" in output
        with duckdb.connect(str(tmp_path / "output" / "crash_twap_parameter_sweep.duckdb"), read_only=True) as db:
            assert db.execute("SELECT count(*) FROM parameter_results").fetchone() == (0,)


def test_task_priority_and_automatic_thread_budget(config, tmp_path, monkeypatch):
    grids = {name: [getattr(config, name)] for name in producer.SWEEP_GRID_DEFAULTS}
    grids.update(crash_day_volume_top_n=[1, 2], retest_window_days=[2, 3])
    sweep = producer.SweepConfig(config, grids, tmp_path / "sweep.duckdb")
    tasks = producer.build_tasks(sweep)
    scheduled = producer.prioritize_tasks(producer, sweep, tasks, producer.load_all_ohlcv(config))
    assert [task.keys[0][2:4] for task in scheduled] == [(2, 3), (2, 2), (1, 3), (1, 2)]
    assert sorted(scheduled, key=lambda task: task.index) == tasks
    monkeypatch.setattr(producer.os, "process_cpu_count", lambda: 32, raising=False)
    assert producer.resolve_worker_threads(None, 20) == 1
    assert producer.resolve_worker_threads(None, 8) == 4
    assert producer.resolve_worker_threads(5, 20) == 5
    with pytest.raises(ValueError, match="positive integer"):
        producer.resolve_worker_threads(0, 20)


@pytest.mark.parametrize("changes, reason", [
    ({}, None),
    ({"close": [1., float("nan")]}, "missing OHLCV"),
    ({"open": [float("inf"), 1.]}, "invalid price"),
    ({"volume": [1., -1.]}, "invalid volume"),
    ({"high": [0.5, 2.]}, "high is below low"),
    ({"open": [0., 1.], "volume": [1., float("nan")]}, "missing OHLCV"),
])
def test_numeric_window_validation_matches_scalar_path(changes, reason):
    index = pd.date_range("2024-01-01", periods=2)
    frame = pd.DataFrame({"open": 1., "high": 2., "low": 1., "close": 1., "volume": 1.}, index=index)
    for name, values in changes.items():
        frame[name] = values
    fast, fast_reason = producer.validate_ohlcv_window(frame, index[0], index[-1], "AAAUSDT")
    slow, slow_reason = producer.validate_ohlcv_window(frame.astype(object), index[0], index[-1], "AAAUSDT")
    assert fast_reason == slow_reason
    if reason is None:
        pd.testing.assert_frame_equal(fast, slow)
    else:
        assert fast is None and slow is None and reason in fast_reason


def test_outcome_cache_preserves_trade_context_and_missing_exits(config, monkeypatch):
    config = replace(config, forward_windows=[1, 20])
    frames = producer.load_all_ohlcv(config)
    events = producer.find_crash_events(config, frames)
    _, eligible, _ = producer.build_eligible_universe(events, frames, config)
    _, signals, candidates, _ = producer.build_retest_breadth(events, eligible, frames, config)
    entries, _ = producer.build_split_open_entries(signals, eligible, candidates, frames, config)
    cache = {}
    first, missing = producer.build_trade_returns(entries, frames, config, outcome_cache=cache)
    assert len(first) > 0 and len(missing) > 0
    changed = entries.assign(signal_id="different-signal", filled_basket_notional=123.)
    expected = producer.build_trade_returns(changed, frames, config)
    # These are the same price paths, despite changed signal IDs and notionals.
    def unexpected(*args):
        pytest.fail("cached outcome should not need another exit lookup")

    with monkeypatch.context() as patch:
        patch.setattr(producer, "get_valid_close", unexpected)
        actual = producer.build_trade_returns(changed, frames, config, outcome_cache=cache)
    for left, right in zip(actual, expected):
        pd.testing.assert_frame_equal(left, right)
    assert actual[0]["filled_basket_notional"].eq(123.).all()
    # Return mode must be part of the cache identity.
    log_config = replace(config, return_mode="log")
    log_cached = producer.build_trade_returns(entries, frames, log_config, outcome_cache=cache)
    log_uncached = producer.build_trade_returns(entries, frames, log_config)
    for left, right in zip(log_cached, log_uncached):
        pd.testing.assert_frame_equal(left, right)


def test_parallel_sweep_matches_sequential(config, tmp_path, monkeypatch):
    monkeypatch.setattr(producer, "MIN_CLOSED_TRADES", 0)
    grids = {name: [getattr(config, name)] for name in producer.SWEEP_GRID_DEFAULTS}
    grids.update(crash_day_volume_top_n=[1, 2], retest_window_days=[2, 3])
    sweep = producer.SweepConfig(config, grids, tmp_path / "serial.duckdb")
    frames = producer.prepare_snapshot(producer.load_all_ohlcv(config), config)
    serial = producer.run_sweep(producer, sweep, ohlcv_by_symbol=frames, workers=1, duckdb_worker_threads=1)
    parallel = producer.run_sweep(producer, replace(sweep, artifact_path=tmp_path / "parallel.duckdb"),
                                  ohlcv_by_symbol=frames, workers=2, duckdb_worker_threads=1)
    with duckdb.connect(str(serial), read_only=True) as connection:
        connection.execute(f"ATTACH '{parallel.as_posix()}' AS parallel (READ_ONLY)")
        for table in producer.SWEEP_TABLES:
            assert connection.execute(f"SELECT count(*) FROM (SELECT * FROM main.{table} EXCEPT ALL SELECT * FROM parallel.{table})").fetchone()[0] == 0, table
            assert connection.execute(f"SELECT count(*) FROM (SELECT * FROM parallel.{table} EXCEPT ALL SELECT * FROM main.{table})").fetchone()[0] == 0, table


def test_merge_rejects_conflicting_shared_evidence_atomically(config, tmp_path):
    grids = {name: [getattr(config, name)] for name in producer.SWEEP_GRID_DEFAULTS}
    grids["retest_window_days"] = [2, 3]
    sweep = producer.SweepConfig(config, grids, tmp_path / "merged.duckdb")
    frames = producer.prepare_snapshot(producer.load_all_ohlcv(config), config)
    tasks = producer.build_tasks(sweep)
    progress = producer.SweepProgress(tasks)
    results = []
    for task in tasks:
        shard = replace(sweep, artifact_path=tmp_path / f"{task.task_id}.duckdb")
        result = producer._evaluate_task(producer, shard, task, frames, False, lambda counts: None, 1)
        progress.finish(task.index, result)
        results.append(result)
    # One shard has the same source identity but altered evidence, including a
    # NULL -> non-NULL change. The merge must detect it, not silently deduplicate.
    with duckdb.connect(results[1]["path"]) as connection:
        connection.execute("UPDATE source_coverage SET failure_detail='changed' WHERE symbol='AAAUSDT'")
    with pytest.raises(ValueError, match="conflicting shared source_coverage evidence"):
        producer._merge_results(producer, sweep, tasks, results, tmp_path, progress)
    with duckdb.connect(str(sweep.artifact_path), read_only=True) as connection:
        assert connection.execute("SELECT count(*) FROM configurations").fetchone()[0] == len(tasks[0].keys)
        assert connection.execute("SELECT count(*) FROM manifest").fetchone()[0] == 0
