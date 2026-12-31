"""Exercise independent local candle loading and real sweep publication."""

import importlib
import json
import shutil
import sqlite3
import sys
from contextlib import closing
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from functools import partial
from pathlib import Path

import duckdb
import lib_candle
import pandas as pd
import pytest

from core import volatility_study
from core.transaction_csv import stable_id, stable_run_id
from engine.low_volatility import LowVolatilityRepository


research = importlib.import_module("03_low_volatile")
short_spike = importlib.import_module("03b_high_volotile_short")


def archived_sweep(args, study, loader):
    """Generate a historical artifact using its original methodology and the shared core."""
    return volatility_study.run_sweep(args, study=study, history_loader=loader)


@pytest.fixture
def sweep_args(tmp_path, tmp_path_factory, monkeypatch):
    # These small fixtures exercise source/format compatibility, including
    # legacy low-count artifacts. Default retention is tested separately.
    # The 48-day history and legacy shortlist tests require a 30-day horizon.
    monkeypatch.setattr(volatility_study, "FORWARD_HORIZONS", (30, 45, 60, 90, 120))
    monkeypatch.setattr(research, "main", partial(
        research.main, study=replace(research.LOW_VOLATILITY_STUDY, minimum_closed_trades=0),
    ))
    days = pd.date_range("2024-01-01", periods=48)
    prices = [10.0 + i % 2 for i in range(len(days))]
    candles = pd.DataFrame({key: prices for key in ("Open", "High", "Low", "Close")}, index=days)
    inputs = tmp_path_factory.mktemp("volatility-batch-inputs")
    batches = inputs / "batches.db"
    data_dir = inputs / "futures"
    with closing(sqlite3.connect(batches)) as con:
        con.execute("CREATE TABLE batch_top_symbols(batch_id INTEGER, symbol TEXT)")
        con.executemany("INSERT INTO batch_top_symbols VALUES (?,?)", [
            (1,"TESTUSDT"), (2,"testusdt"), (2,"测试USDT"), (3,"MISSINGUSDT"),
        ])
        con.commit()
    with closing(lib_candle.initialize_database("1d", data_dir=data_dir)) as con:
        for symbol in ("TESTUSDT", "测试USDT", "OUTSIDEUSDT"):
            raw = candles.reset_index(names="Open time")
            raw["Volume"] = 1.
            raw["Close time"] = raw["Open time"] + pd.Timedelta(86399, unit="s")
            lib_candle.append_candles("1d", symbol, raw[list(lib_candle.RAW_COLUMNS)], connection=con)
        lib_candle.set_migration_complete(con, True)
    return ["--symbol", "TESTUSDT", "--window-days", "2", "--min-history-windows", "1",
            "--output-dir", str(tmp_path), "--workers", "1", "--batches-db", str(batches),
            "--data-dir", str(data_dir)]


def test_archived_long_spike_sweep_preserves_complete_evidence(sweep_args, tmp_path, capsys):
    assert archived_sweep(sweep_args, volatility_study.VOLATILITY_SPIKE_STUDY, short_spike.load_research_histories) == 0
    db_path = tmp_path / "volatility_spike_parameter_sweep.duckdb"
    companion_path = db_path.with_suffix(".json")
    assert set(tmp_path.iterdir()) == {db_path, companion_path}

    companion = json.loads(companion_path.read_text(encoding="utf-8"))
    source_path = lib_candle.db_path_for_interval("1d", data_dir=Path(sweep_args[sweep_args.index("--data-dir") + 1]))
    with duckdb.connect(str(db_path), read_only=True) as db:
        assert db.execute("SELECT source, source_url, methodology_version FROM sweep_metadata").fetchone() == (
            research.SOURCE_LABEL, str(source_path.resolve()),
            'past-only-upper-percentile-independent-horizon-overlap-futures-v2')
        assert db.execute("SELECT DISTINCT market_id FROM parameter_trades").fetchall() == [(research.MARKET_ID,)]
        sweep_id, status = db.execute("SELECT sweep_id, completion_status FROM sweep_metadata").fetchone()
        assert (sweep_id, status) == (companion["sweep_id"], "complete")
        assert companion["completion_status"] == "complete"
        assert db.execute("SELECT count(*) FROM daily_candles").fetchone()[0] == 48
        assert db.execute("SELECT count(*) FROM ranked_days").fetchone()[0] == 45
        assert db.execute("SELECT count(*) FROM ranked_forward_returns").fetchone()[0] == 45 * len(volatility_study.FORWARD_HORIZONS)
        assert db.execute("SELECT count(*) FROM selection_decisions").fetchone()[0] > 0
        assert db.execute("SELECT count(*) FROM parameter_results").fetchone()[0] == 4 * len(volatility_study.FORWARD_HORIZONS)
        assert len(companion["parameter_results"]) == 4 * len(volatility_study.FORWARD_HORIZONS)
        assert companion["market_group_count"] == len(companion["market_group_results"]) == 4 * len(volatility_study.FORWARD_HORIZONS)
        assert companion["parameter_grid"]["grouping_scope"] == "all_markets"
        assert companion["parameter_grid"]["minimum_group_closed_trades"] == 0
        assert db.execute("SELECT DISTINCT percentile_threshold_pct FROM parameter_results ORDER BY 1").fetchall() == [
            (85.0,), (90.0,), (95.0,), (97.0,),
        ]
        trades, closed, open_trades = db.execute("""
            SELECT count(*), count(*) FILTER (WHERE status = 'closed'),
                   count(*) FILTER (WHERE status = 'open') FROM parameter_trades
        """).fetchone()
        assert closed > 0 and open_trades > 0
        assert db.execute("SELECT count(*) FROM parameter_trades WHERE status='closed' AND mae_pct IS NOT NULL").fetchone()[0] == closed
        assert db.execute("SELECT count(*) FROM parameter_trades WHERE status='open' AND mae_pct IS NOT NULL").fetchone()[0] == 0
        assert companion["counts"]["parameter_trade_count"] == trades
        assert db.execute("SELECT DISTINCT strategy_id FROM parameter_trades").fetchall() == [
            ("historic_volatility_spike_forward_returns",),
        ]
        # Compact IDs use the canonical digests, including the current source identity.
        for parameter_id, trade_id, run_id, event_id, strategy, symbol, entry, window, minimum, threshold, horizon in db.execute("""
            SELECT parameter_trade_id, trade_id, run_id, source_event_id, strategy_id,
                   symbol, entry_date, volatility_window_days, minimum_prior_history_windows,
                   percentile_threshold_pct, forward_horizon_days FROM parameter_trades
        """).fetchall():
            config = {
                "data_source": research.SOURCE_LABEL, "symbol": symbol,
                "volatility_window_days": window, "minimum_prior_volatility_windows": minimum,
                "volatility_spike_percentile_threshold_pct": threshold,
                "forward_horizons_days": volatility_study.FORWARD_HORIZONS,
            }
            old_ids = (
                stable_id("volatility-spike-parameter-trade", symbol, window, minimum,
                          threshold, horizon, entry.isoformat()),
                stable_id(strategy, symbol, entry.isoformat(), horizon),
                stable_run_id(strategy, config),
                stable_id("volatility-spike-event", symbol, entry.isoformat()),
            )
            assert (parameter_id, trade_id, run_id, event_id) == tuple(
                old_id.rsplit("-", 1)[1] for old_id in old_ids
            )
        assert db.execute("SELECT count(DISTINCT parameter_trade_id) FROM parameter_trades").fetchone()[0] == trades
    terminal = capsys.readouterr().out
    assert "Research artifact:" in terminal
    assert "Consolidated sweep summary:" in terminal
    assert "All-market parameter sets:" in terminal
    assert "Volatility history:" not in terminal
    assert "Selected events:" not in terminal


def test_short_spike_sweep_and_lab_import_without_low_volatility_entrypoint(sweep_args, tmp_path, monkeypatch):
    # Prevent the low-volatility entrypoint from being imported even if the
    # rest of this suite has already loaded it. Re-import the upper-tail CLI.
    monkeypatch.setitem(sys.modules, "03_low_volatile", None)
    monkeypatch.delitem(sys.modules, "03b_high_volotile_short")
    independent_spike = importlib.import_module("03b_high_volotile_short")

    assert independent_spike.main(sweep_args) == 0
    artifact = tmp_path / "volatility_spike_short_parameter_sweep.duckdb"
    companion = json.loads(artifact.with_suffix(".json").read_text(encoding="utf-8"))
    assert companion["completion_status"] == "complete"
    assert companion["market_group_count"] == 4 * len(volatility_study.FORWARD_HORIZONS)

    from research_lab.lab.store import Store

    store = Store(tmp_path / "lab")
    run = store.get_run(store.import_artifact(artifact)["run_id"])
    assert run["state"] == "complete"
    assert run["kind"] == "volatility_spike_short_all_markets"
    assert run["summary"]["parameter_count"] == companion["market_group_count"]


def test_directional_low_volatility_uses_exact_three_day_open_and_preserves_sweep(sweep_args, tmp_path, monkeypatch):
    monkeypatch.setattr(volatility_study, "FORWARD_HORIZONS", (1, 2, 3))
    data_dir = Path(sweep_args[sweep_args.index("--data-dir") + 1])
    with closing(duckdb.connect(str(lib_candle.db_path_for_interval("1d", data_dir=data_dir)))) as db:
        db.execute("""UPDATE candles SET open=CASE WHEN day(open_time)%2=0 THEN 20 ELSE 5 END,
            high=40, low=2""")
        # Jan 4 closes at 11: its exact 3-day reference is equal, so go long.
        db.execute("UPDATE candles SET open=11 WHERE open_time=TIMESTAMP '2024-01-01'")
        # Jan 18 still has a valid 2-return window, but Jan 15 is absent.
        db.execute("DELETE FROM candles WHERE symbol='TESTUSDT' AND open_time=TIMESTAMP '2024-01-15'")
    args = [*sweep_args[2:], "--percentile-threshold", "100"]
    assert research.main(args) == 0
    original = tmp_path / "low_volatility_parameter_sweep.duckdb"
    before = {path: path.read_bytes() for path in (original, original.with_suffix(".json"), original.with_suffix(".csv"))}
    assert archived_sweep(args, volatility_study.LOW_VOLATILITY_DIRECTIONAL_STUDY, research.load_research_histories) == 0
    artifact = tmp_path / "low_volatility_directional_parameter_sweep.duckdb"
    assert all(path.read_bytes() == content for path, content in before.items())
    assert artifact.with_suffix(".csv").is_file() and artifact.with_suffix(".json").is_file()
    with (closing(duckdb.connect(str(original), read_only=True)) as long_db,
          closing(duckdb.connect(str(artifact), read_only=True)) as db):
        pd.testing.assert_frame_equal(
            long_db.execute("SELECT * FROM ranked_days ORDER BY ALL").df(),
            db.execute("""SELECT * EXCLUDE(reference_open_date,reference_open,entry_minus_reference_open,position_side)
                FROM ranked_days ORDER BY ALL""").df(),
        )
        assert db.execute("""SELECT reference_open_date,reference_open,close_usdt,position_side
            FROM ranked_days WHERE symbol='TESTUSDT' AND signal_date=DATE '2024-01-04'""").fetchone() == (
                datetime(2024, 1, 1).date(), 11., 11., "long")
        assert db.execute("""SELECT reference_open,position_side FROM ranked_days
            WHERE symbol='TESTUSDT' AND signal_date=DATE '2024-01-18'""").fetchone() == (None, None)
        assert db.execute("""SELECT DISTINCT outcome_status FROM ranked_forward_returns
            WHERE symbol='TESTUSDT' AND signal_date=DATE '2024-01-18'""").fetchall() == [("missing_reference_open",)]
        assert db.execute("""SELECT count(*) FROM selection_decisions
            WHERE symbol='TESTUSDT' AND signal_date=DATE '2024-01-18'""").fetchone()[0] == 0
        assert db.execute("""SELECT DISTINCT position_side,entry_side,exit_side FROM parameter_trades
            WHERE status='closed' ORDER BY 1""").fetchall() == [
                ("long", "buy", "sell"), ("short", "sell", "buy")]
        assert db.execute("""SELECT count(*) FROM parameter_trades
            WHERE position_side IS DISTINCT FROM CASE WHEN reference_open>entry_price THEN 'short' ELSE 'long' END
            OR reference_open_date IS DISTINCT FROM CAST(entry_date-INTERVAL '3 days' AS DATE)
            OR (status='closed' AND abs(gross_return_pct-
                (exit_price/entry_price-1)*CASE WHEN position_side='short' THEN -100 ELSE 100 END)>1e-9)
            OR (status='open' AND (gross_return_pct IS NOT NULL OR mae_pct IS NOT NULL OR exit_side IS NOT NULL))
            """).fetchone()[0] == 0
        assert db.execute("""SELECT count(*) FROM parameter_trades WHERE status='closed' AND forward_horizon_days=1
            AND (mae_pct IS NULL OR abs(mae_pct-CASE WHEN position_side='short'
                THEN 100*(1-40/entry_price) ELSE 100*(2/entry_price-1) END)>1e-9)""").fetchone()[0] == 0
        assert db.execute("""SELECT count(*) FROM (
            SELECT entry_date,forward_horizon_days,lag(expected_exit_date) OVER(
                PARTITION BY symbol,forward_horizon_days ORDER BY entry_date) AS previous_exit
            FROM parameter_trades) WHERE entry_date<previous_exit""").fetchone()[0] == 0
        assert db.execute("SELECT distinct minimum_closed_trades FROM market_group_results").fetchall() == [(41,)]
        assert db.execute("SELECT count(*) FROM market_group_results WHERE eligible").fetchone()[0] > 0
        assert db.execute("SELECT count(*) FROM parameter_trades WHERE status='open'").fetchone()[0] > 0
        for column in ("parameter_trade_id", "trade_id", "run_id", "source_event_id"):
            assert {r[0] for r in db.execute(f"SELECT DISTINCT {column} FROM parameter_trades").fetchall()}.isdisjoint(
                r[0] for r in long_db.execute(f"SELECT DISTINCT {column} FROM parameter_trades").fetchall())
    from research_lab.lab.store import Store

    store = Store(tmp_path / "lab")
    store.import_existing(tmp_path)
    assert {r["kind"] for r in store.runs()} == {"low_volatility_all_markets"}
    store.import_artifact(artifact)
    assert {r["kind"] for r in store.runs()} == {"low_volatility_all_markets", "low_volatility_directional_all_markets"}


def test_short_spike_mirrors_long_signals_with_directional_returns_and_mae(sweep_args, tmp_path, monkeypatch):
    monkeypatch.setattr(volatility_study, "FORWARD_HORIZONS", (1, 2, 3))
    data_dir = Path(sweep_args[sweep_args.index("--data-dir") + 1])
    # Highs above twice the entry price verify short MAE is neither computed
    # from candle lows nor incorrectly capped at a 100% adverse move.
    with closing(duckdb.connect(str(lib_candle.db_path_for_interval("1d", data_dir=data_dir)))) as db:
        db.execute("UPDATE candles SET high=40")
    args = [*sweep_args[2:], "--percentile-threshold", "0,90"]
    assert archived_sweep(args, volatility_study.VOLATILITY_SPIKE_STUDY, short_spike.load_research_histories) == 0
    long_path = tmp_path / "volatility_spike_parameter_sweep.duckdb"
    long_before = long_path.read_bytes(), long_path.with_suffix(".json").read_bytes()

    assert short_spike.main(args) == 0
    short_path = tmp_path / "volatility_spike_short_parameter_sweep.duckdb"
    assert (long_path.read_bytes(), long_path.with_suffix(".json").read_bytes()) == long_before
    assert set(tmp_path.iterdir()) == {
        long_path, long_path.with_suffix(".json"), short_path, short_path.with_suffix(".json"),
    }

    with (closing(duckdb.connect(str(long_path), read_only=True)) as long_db,
          closing(duckdb.connect(str(short_path), read_only=True)) as short_db):
        assert short_db.execute("SELECT methodology_version FROM sweep_metadata").fetchone()[0] == (
            volatility_study.SPIKE_SHORT_METHODOLOGY_VERSION)
        for table in ("ranked_days", "selection_decisions"):
            pd.testing.assert_frame_equal(
                long_db.execute(f"SELECT * FROM {table} ORDER BY ALL").df(),
                short_db.execute(f"SELECT * FROM {table} ORDER BY ALL").df(),
            )
        ranked = long_db.execute("SELECT * FROM ranked_forward_returns ORDER BY ALL").df()
        ranked["gross_return_pct"] *= -1
        pd.testing.assert_frame_equal(ranked, short_db.execute(
            "SELECT * FROM ranked_forward_returns ORDER BY ALL").df())
        trade_keys = "symbol,volatility_window_days,percentile_threshold_pct,forward_horizon_days,entry_date"
        columns = trade_keys + ",status,entry_price,exit_price,gross_return_pct,gross_return_fraction,excess_return_percentage_points"
        longs = long_db.execute(f"SELECT {columns} FROM parameter_trades ORDER BY {trade_keys}").df()
        shorts = short_db.execute(f"SELECT {columns} FROM parameter_trades ORDER BY {trade_keys}").df()
        for column in ("gross_return_pct", "gross_return_fraction", "excess_return_percentage_points"):
            longs[column] *= -1
        pd.testing.assert_frame_equal(longs, shorts)
        completed = shorts.loc[shorts["status"] == "closed", "gross_return_pct"]
        assert completed.gt(0).any() and completed.lt(0).any()
        assert short_db.execute("""SELECT DISTINCT position_side,entry_side,exit_side,status
            FROM parameter_trades ORDER BY status""").fetchall() == [
                ("short", "sell", "buy", "closed"), ("short", "sell", None, "open"),
            ]
        assert short_db.execute("""SELECT count(*) FROM parameter_trades WHERE
            status='closed' AND (mae_pct IS NULL OR abs(mae_pct - 100*(1-40/entry_price))>1e-9 OR mae_pct>=-100)
            OR status='open' AND (mae_pct IS NOT NULL OR gross_return_pct IS NOT NULL)""").fetchone()[0] == 0
        for table in ("parameter_results", "market_group_results"):
            columns = ("mean_return_pct", "median_return_pct", "worst_return_pct", "best_return_pct",
                       "baseline_mean_return_pct", "mean_excess_return_percentage_points")
            query = f"SELECT {','.join(columns)} FROM {table} ORDER BY " + (
                "symbol," if table == "parameter_results" else "") + "volatility_window_days,percentile_threshold_pct,forward_horizon_days"
            long_metrics, short_metrics = long_db.execute(query).df(), short_db.execute(query).df()
            expected = -long_metrics
            expected["worst_return_pct"], expected["best_return_pct"] = (
                -long_metrics["best_return_pct"], -long_metrics["worst_return_pct"])
            pd.testing.assert_frame_equal(expected, short_metrics, check_exact=False, atol=1e-9)
        for column in ("trade_id", "source_event_id", "run_id", "parameter_trade_id"):
            assert {r[0] for r in long_db.execute(f"SELECT DISTINCT {column} FROM parameter_trades").fetchall()}.isdisjoint(
                r[0] for r in short_db.execute(f"SELECT DISTINCT {column} FROM parameter_trades").fetchall())

    from research_lab.lab.store import Store

    store = Store(tmp_path / "lab")
    store.import_existing(tmp_path)
    assert {r["kind"] for r in store.runs()} == {"volatility_spike_short_all_markets"}
    store.import_artifact(long_path)
    assert {r["kind"] for r in store.runs()} == {"volatility_spike_all_markets", "volatility_spike_short_all_markets"}


def test_directional_spike_uses_three_day_open_and_unchanged_upper_tail(sweep_args, tmp_path, monkeypatch):
    monkeypatch.setattr(volatility_study, "FORWARD_HORIZONS", (1, 2, 3))
    data_dir = Path(sweep_args[sweep_args.index("--data-dir") + 1])
    with closing(duckdb.connect(str(lib_candle.db_path_for_interval("1d", data_dir=data_dir)))) as db:
        db.execute("""UPDATE candles SET high=40, low=5,
            open=CASE WHEN day(open_time)%3=0 THEN 5
                      WHEN day(open_time)%3=1 THEN 30 ELSE 10 END""")
        db.execute("DELETE FROM candles WHERE open_time='2024-01-10'")
    args = [*sweep_args, "--percentile-threshold", "0,90"]
    assert short_spike.main(args) == 0
    short_path = tmp_path / "volatility_spike_short_parameter_sweep.duckdb"
    short_before = short_path.read_bytes(), short_path.with_suffix(".json").read_bytes()

    assert archived_sweep(args, volatility_study.VOLATILITY_SPIKE_DIRECTIONAL_STUDY, short_spike.load_research_histories) == 0
    path = tmp_path / "volatility_spike_directional_parameter_sweep.duckdb"
    assert (short_path.read_bytes(), short_path.with_suffix(".json").read_bytes()) == short_before
    assert set(tmp_path.iterdir()) == {path, path.with_suffix(".json"), short_path, short_path.with_suffix(".json")}
    companion = json.loads(path.with_suffix(".json").read_text(encoding="utf-8"))
    assert companion["methodology_version"] == volatility_study.SPIKE_DIRECTIONAL_METHODOLOGY_VERSION
    assert companion["parameter_grid"]["position_side"] == "directional"
    assert companion["parameter_grid"]["reference_open_days"] == 3
    assert companion["market_group_count"] == 6

    with (closing(duckdb.connect(str(short_path), read_only=True)) as short_db,
          closing(duckdb.connect(str(path))) as db):
        ranked_columns = ",".join(column[0] for column in short_db.execute("DESCRIBE ranked_days").fetchall())
        pd.testing.assert_frame_equal(
            short_db.execute(f"SELECT {ranked_columns} FROM ranked_days ORDER BY signal_date").df(),
            db.execute(f"SELECT {ranked_columns} FROM ranked_days ORDER BY signal_date").df(),
        )
        assert db.execute("""SELECT signal_date FROM ranked_days
            WHERE position_side IS NULL""").fetchall() == [(datetime(2024, 1, 13).date(),)]
        assert db.execute("""SELECT DISTINCT outcome_status FROM ranked_forward_returns
            WHERE signal_date='2024-01-13'""").fetchall() == [("missing_reference_open",)]
        assert db.execute("""SELECT count(*) FROM selection_decisions
            WHERE signal_date='2024-01-13'""").fetchone()[0] == 0

        candles = {day: (op, close) for day, op, close in db.execute(
            "SELECT candle_date,open_usdt,close_usdt FROM daily_candles"
        ).fetchall()}
        ranked = db.execute("""SELECT signal_date,volatility_history_percentile_pct,close_usdt
            FROM ranked_days ORDER BY signal_date""").fetchall()
        for threshold in (0, 90):
            for horizon in (1, 2, 3):
                expected = []
                next_allowed = None
                for day, rank, _ in ranked:
                    ref_day = day - timedelta(days=3)
                    if rank < threshold or ref_day not in candles:
                        continue
                    selected = next_allowed is None or day >= next_allowed
                    expected.append((day, selected))
                    if selected:
                        next_allowed = day + timedelta(days=horizon)
                assert db.execute("""SELECT signal_date,selected FROM selection_decisions
                    WHERE percentile_threshold_pct=? AND forward_horizon_days=?
                    ORDER BY signal_date""", [threshold, horizon]).fetchall() == expected
                expected_returns = []
                for day, _, close in ranked:
                    ref_day, exit_day = day - timedelta(days=3), day + timedelta(days=horizon)
                    if ref_day in candles and exit_day in candles:
                        sign = -1 if candles[ref_day][0] > close else 1
                        expected_returns.append(sign * (candles[exit_day][1] / close - 1) * 100)
                count, mean = db.execute("""SELECT baseline_sample_count,baseline_mean_return_pct
                    FROM parameter_results WHERE percentile_threshold_pct=? AND forward_horizon_days=?""",
                    [threshold, horizon]).fetchone()
                assert count == len(expected_returns)
                assert mean == pytest.approx(sum(expected_returns) / count)

        trades = db.execute("""SELECT entry_date,expected_exit_date,status,reference_open_date,
            reference_open,entry_minus_reference_open,position_side,entry_side,exit_side,
            entry_price,exit_price,gross_return_pct,mae_pct FROM parameter_trades""").fetchall()
        assert {row[6] for row in trades if row[2] == "closed"} == {"long", "short"}
        assert any(row[2] == "open" for row in trades)
        assert any(row[5] == 0 for row in trades)
        for (day, exit_day, status, ref_day, reference, delta, side, entry_side,
             exit_side, entry, exit_price, gross, mae) in trades:
            assert ref_day == day - timedelta(days=3)
            assert reference == candles[ref_day][0]
            assert delta == entry - reference
            is_short = reference > entry
            assert (side, entry_side) == (("short", "sell") if is_short else ("long", "buy"))
            if status == "open":
                assert exit_side is exit_price is gross is mae is None
                continue
            assert exit_side == ("buy" if is_short else "sell")
            assert gross == pytest.approx((exit_price / entry - 1) * (-100 if is_short else 100))
            if all(day + timedelta(days=step) in candles for step in range(1, (exit_day - day).days + 1)):
                assert mae == pytest.approx(100 * (1 - 40 / entry) if is_short else 100 * (5 / entry - 1))
            else:
                assert mae is None

        for column in ("trade_id", "source_event_id", "run_id", "parameter_trade_id"):
            assert {row[0] for row in short_db.execute(f"SELECT DISTINCT {column} FROM parameter_trades").fetchall()}.isdisjoint(
                row[0] for row in db.execute(f"SELECT DISTINCT {column} FROM parameter_trades").fetchall())

        # An upper-tail artifact must reject a trade below its cutoff, even
        # though the same reference-price rule also supports lower-tail studies.
        db.execute("""UPDATE parameter_trades SET percentile_threshold_pct=100
            WHERE volatility_history_percentile_pct<100""")
        with pytest.raises(ValueError, match="Directional trade disagrees"):
            volatility_study.validate_directional_evidence(db, upper_tail=True)


def test_short_spike_prints_top_ten_pooled_strategy_sets(sweep_args, tmp_path, monkeypatch, capsys):
    # Use multiple windows, horizons and markets so the ranking must truncate
    # and the set count must not be multiplied by the number of symbols.
    monkeypatch.setattr(volatility_study, "FORWARD_HORIZONS", (1, 2, 3, 4, 5))
    assert short_spike.main([*sweep_args[2:], "--window-days-grid", "2,3,4",
                       "--percentile-threshold", "0,100"]) == 0
    terminal = capsys.readouterr().out
    with closing(duckdb.connect(str(tmp_path / "volatility_spike_short_parameter_sweep.duckdb"), read_only=True)) as db:
        generated = db.execute("SELECT count(*) FROM market_group_results").fetchone()[0]
        expected = db.execute("""SELECT volatility_window_days, minimum_prior_history_windows,
            percentile_threshold_pct, forward_horizon_days, completed_count, mean_return_pct, median_return_pct
            FROM market_group_results WHERE eligible AND completed_count>0
            ORDER BY mean_return_pct DESC, median_return_pct DESC, completed_count DESC, group_id""").fetchall()
        assert db.execute("SELECT count(*) FROM parameter_results").fetchone()[0] == 2 * generated
    assert generated == 30 and len(expected) > 10
    assert f"All-market parameter sets: {generated} " in terminal
    assert f"Sets with rankable returns: {len(expected)}" in terminal
    table = terminal.split("Top 10 all-market strategy sets (highest mean completed-trade return)\n", 1)[1]
    assert "Mean (%)" in table.splitlines()[0] and "Median (%)" in table.splitlines()[0]
    rows = [line.split() for line in table.splitlines()[1:] if line.split() and line.split()[0].isdigit()]
    for rank, (fields, saved) in enumerate(zip(rows, expected[:10], strict=True), 1):
        window, minimum, threshold, horizon, closed, mean, median = saved
        assert fields[:6] == [str(rank), str(window), str(minimum), f"{threshold:g}", str(horizon), str(closed)]
        # DuckDB and the in-memory short return can carry opposite signs on zero.
        assert [float(value) for value in fields[6:]] == [round(mean, 3), round(median, 3)]
        assert all(len(value.partition(".")[2]) == 3 for value in fields[6:])


def test_short_spike_preview_handles_no_completed_returns(sweep_args, monkeypatch, capsys):
    monkeypatch.setattr(volatility_study, "FORWARD_HORIZONS", (1000,))
    assert short_spike.main([*sweep_args, "--percentile-threshold", "0"]) == 0
    terminal = capsys.readouterr().out
    assert "All-market parameter sets: 1 " in terminal
    assert "Sets with rankable returns: 0" in terminal
    assert "No strategy sets with completed return statistics." in terminal


def test_short_spike_leaves_old_individual_outputs_untouched(sweep_args, tmp_path):
    # A partial legacy export must not block a database-only rerun or be overwritten.
    old_history = tmp_path / "volatility_spike_short_history_testusdt_p90.csv"
    old_history.write_bytes(b"existing history\n")
    assert short_spike.main([*sweep_args, "--percentile-threshold", "90"]) == 0
    assert old_history.read_bytes() == b"existing history\n"
    assert {path.name for path in tmp_path.iterdir()} == {
        old_history.name, "volatility_spike_short_parameter_sweep.duckdb", "volatility_spike_short_parameter_sweep.json",
    }


def test_low_volatility_publishes_only_complete_sweep(sweep_args, tmp_path):
    old_history = tmp_path / "volatility_history_testusdt_p100.csv"
    old_history.write_bytes(b"existing history\n")
    assert research.main([*sweep_args, "--percentile-threshold", "100"]) == 0
    assert {path.name for path in tmp_path.iterdir()} == {
        old_history.name, "low_volatility_parameter_sweep.duckdb", "low_volatility_parameter_sweep.json",
        "low_volatility_parameter_sweep.csv",
    }
    assert old_history.read_bytes() == b"existing history\n"
    summary = json.loads((tmp_path / "low_volatility_parameter_sweep.json").read_text(encoding="utf-8"))
    assert summary["counts"]["ranked_day_count"] == 45
    assert summary["counts"]["closed_trade_count"] > 0
    with duckdb.connect(str(tmp_path / "low_volatility_parameter_sweep.duckdb"), read_only=True) as db:
        assert db.execute("SELECT source, methodology_version FROM sweep_metadata").fetchone() == (research.SOURCE_LABEL, research.METHODOLOGY_VERSION)
        assert db.execute("SELECT DISTINCT market_id FROM parameter_trades").fetchall() == [(research.MARKET_ID,)]
        assert db.execute("SELECT count(*) FROM parameter_results").fetchone()[0] == len(volatility_study.FORWARD_HORIZONS)
        assert db.execute("SELECT count(*) FROM ranked_forward_returns").fetchone()[0] == 45 * len(volatility_study.FORWARD_HORIZONS)
        assert db.execute("SELECT count(*) FROM parameter_trades WHERE "
            "NOT regexp_full_match(parameter_trade_id, '[0-9a-f]{20}') OR "
            "NOT regexp_full_match(trade_id, '[0-9a-f]{20}') OR "
            "NOT regexp_full_match(run_id, '[0-9a-f]{20}') OR "
            "NOT regexp_full_match(source_event_id, '[0-9a-f]{20}')").fetchone()[0] == 0
        trade_id = db.execute("SELECT parameter_trade_id FROM parameter_trades LIMIT 1").fetchone()[0]
    assert LowVolatilityRepository(tmp_path / "low_volatility_parameter_sweep.duckdb").trade_detail(trade_id)["parameter_trade_id"] == trade_id
    rows = LowVolatilityRepository(tmp_path / "low_volatility_parameter_sweep.duckdb").result_page().rows
    assert any(row["mae_count"] > 0 and row["worst_mae_pct"] <= 0 for row in rows)


@pytest.mark.parametrize("study", [research.LOW_VOLATILITY_STUDY, volatility_study.VOLATILITY_SPIKE_SHORT_STUDY])
@pytest.mark.parametrize("option,value", [
    ("--binance-api-url", "https://fapi.binance.com/fapi/v1/klines"),
    ("--binance-exchange-info-url", "https://fapi.binance.com/fapi/v1/exchangeInfo"),
    ("--request-timeout-seconds", "30"),
])
def test_rest_source_options_are_no_longer_supported(study, option, value):
    with pytest.raises(SystemExit) as exc:
        research.build_parser(study).parse_args([option, value])
    assert exc.value.code == 2


def test_research_rejects_known_spot_candle_root(sweep_args):
    batches = Path(sweep_args[sweep_args.index("--batches-db") + 1])
    with pytest.raises(ValueError, match="requires a Futures candle root"):
        research.resolve_research_universe(research.DEFAULT_FUTURES_DATA_DIR / "spot", batches)


def test_unicode_futures_symbol_research_identity_is_readable(sweep_args, tmp_path):
    from engine.low_volatility import LowVolatilityParameterKey
    from engine.output_contracts import LowVolatilityParameterIdentity

    symbol = "测试USDT"
    assert research.main([*sweep_args, '--symbol', symbol, '--percentile-threshold', '100']) == 0
    repo = LowVolatilityRepository(tmp_path / 'low_volatility_parameter_sweep.duckdb')
    rows = repo.result_page({'symbol': symbol}).rows
    assert rows and all(row['symbol'] == symbol for row in rows)
    key = LowVolatilityParameterKey.from_row(rows[0])
    assert LowVolatilityParameterKey.parse(key.token) == key
    assert LowVolatilityParameterIdentity(symbol=symbol, volatility_window_days=2,
        minimum_prior_history_windows=1, percentile_threshold_pct=100, forward_horizon_days=15).symbol == symbol


@pytest.mark.parametrize("producer,filename,threshold", [
    (research, "low_volatility_parameter_sweep.duckdb", "100"),
    (short_spike, "volatility_spike_short_parameter_sweep.duckdb", "0"),
])
def test_default_volatility_sweeps_intersect_batch_and_futures_history(producer, filename, threshold, sweep_args, tmp_path, monkeypatch):
    import hashlib

    batches = Path(sweep_args[sweep_args.index("--batches-db") + 1])
    data_dir = Path(sweep_args[sweep_args.index("--data-dir") + 1])
    candle_db = lib_candle.db_path_for_interval("1d", data_dir=data_dir)
    def hashes():
        return tuple(hashlib.sha256(p.read_bytes()).hexdigest() for p in (batches, candle_db))
    before = hashes()
    other = short_spike if producer is research else research
    original_load = producer.load_research_histories
    loaded = []

    def load(symbols, data_dir, cutoff):
        loaded.append(list(symbols))
        return original_load(symbols, data_dir, cutoff)

    monkeypatch.setattr(producer, "load_research_histories", load)
    monkeypatch.setattr(other, "load_research_histories", lambda *a, **kw: pytest.fail("shared candle loader"))
    assert producer.main([*sweep_args[2:], "--percentile-threshold", threshold, "--workers", "2"]) == 0
    assert loaded == [["TESTUSDT", "测试USDT"]]
    path = tmp_path / filename
    companion = json.loads(path.with_suffix(".json").read_text(encoding="utf-8"))
    assert companion["requested_symbols"] == ["MISSINGUSDT", "TESTUSDT", "测试USDT"]
    assert companion["counts"]["symbols_requested"] == 3
    assert companion["counts"]["symbols_successful"] == 2
    assert companion["counts"]["symbols_skipped"] == 1
    assert companion["completion_status"] == "complete_with_skips"
    universe = companion["universe"]
    assert universe["eligible_symbols"] == ["TESTUSDT", "测试USDT"]
    assert universe["missing_futures_symbols"] == ["MISSINGUSDT"]
    assert universe["batch_symbol_count"] == 3 and universe["batches_db_path"] == str(batches)
    with closing(duckdb.connect(str(path), read_only=True)) as db:
        assert json.loads(db.execute("SELECT universe_json FROM sweep_metadata").fetchone()[0]) == universe
        for table in ("parameter_results", "parameter_trades", "daily_candles", "symbol_coverage", "selection_decisions"):
            assert db.execute(f"SELECT DISTINCT symbol FROM {table} ORDER BY symbol").fetchall() == [("TESTUSDT",), ("测试USDT",)]
        assert db.execute("SELECT symbol,volatility_window_days,reason FROM skipped_evaluations").fetchall() == [
            ("MISSINGUSDT", 2, "No stored Futures daily candle history")]
        assert companion["market_group_count"] == len(volatility_study.FORWARD_HORIZONS)
        assert db.execute("""SELECT count(*), min(markets_in_scope), min(markets_evaluated), min(markets_skipped)
            FROM market_group_results""").fetchone() == (len(volatility_study.FORWARD_HORIZONS), 3, 2, 1)
        assert db.execute("SELECT count(DISTINCT symbol) FROM market_group_trades").fetchone()[0] == 2
    if producer is research:
        from engine.low_volatility import LowVolatilityParameterKey
        comparison = LowVolatilityRepository(path).cross_symbol(LowVolatilityParameterKey("TESTUSDT", 2, 1, 100., 30))
        missing = next(row for row in comparison["symbols"] if row["symbol"] == "MISSINGUSDT")
        assert missing["status"] == "skipped" and missing["reason"] == "No stored Futures daily candle history"
    assert hashes() == before


@pytest.mark.parametrize("producer,filename,threshold", [
    (research, "low_volatility_parameter_sweep.duckdb", "100"),
    (short_spike, "volatility_spike_short_parameter_sweep.duckdb", "0"),
])
def test_bulk_source_failure_does_not_replace_previous_outputs(producer, filename, threshold, sweep_args, tmp_path, monkeypatch):
    args = [*sweep_args, "--percentile-threshold", threshold]
    assert producer.main(args) == 0
    artifact = tmp_path / filename
    companion = artifact.with_suffix(".json")
    before = artifact.read_bytes(), companion.read_bytes()

    def broken_read(*args, **kwargs):
        raise duckdb.IOException("fixture bulk read failure")

    monkeypatch.setattr(producer, "load_research_histories", broken_read)
    assert producer.main(args) == 1
    assert (artifact.read_bytes(), companion.read_bytes()) == before


def test_explicit_volatility_market_must_be_in_batch_and_have_history(sweep_args, tmp_path, monkeypatch):
    assert research.main([*sweep_args, "--percentile-threshold", "100"]) == 0
    artifact = tmp_path / "low_volatility_parameter_sweep.duckdb"
    companion = artifact.with_suffix(".json")
    before = artifact.read_bytes(), companion.read_bytes()
    monkeypatch.setattr(research, "load_research_histories", lambda *a, **kw: pytest.fail("ineligible symbol was loaded"))
    assert research.main([*sweep_args, "--symbol", "OUTSIDEUSDT"]) == 1
    assert research.main([*sweep_args, "--symbol", "MISSINGUSDT"]) == 0
    missing_db = tmp_path / "missing.db"
    assert research.main([*sweep_args, "--batches-db", str(missing_db)]) == 1
    assert not missing_db.exists()
    assert (artifact.read_bytes(), companion.read_bytes()) == before
    batch_path = sweep_args[sweep_args.index("--batches-db") + 1]
    with pytest.raises(SystemExit) as exc:
        research.main([*sweep_args, "--artifact-path", batch_path])
    assert exc.value.code == 2


@pytest.mark.parametrize("producer", [research, short_spike])
def test_bulk_loader_matches_single_symbol_ohlc_and_excludes_incomplete_day(producer, sweep_args, monkeypatch, capsys):
    data_dir = Path(sweep_args[sweep_args.index("--data-dir") + 1])
    symbols = ["TESTUSDT", "测试USDT", "MISSINGUSDT"]
    connection = lib_candle.open_database_for_read("1d", data_dir=data_dir)
    queries = []
    closed = []

    class TracedConnection:
        def execute(self, sql, parameters):
            queries.append(parameters)
            return connection.execute(sql, parameters)

        def close(self):
            connection.close()
            closed.append(True)

    monkeypatch.setattr(producer, "open_database_for_read", lambda *a, **kw: TracedConnection())
    cutoff = datetime(2024, 1, 4, 12, tzinfo=timezone.utc)
    raw = producer.load_research_histories(symbols, data_dir, cutoff)
    assert closed and queries == [[symbols, datetime(2024, 1, 4)]]
    assert set(raw) == set(symbols[:2])
    for symbol in symbols[:2]:
        expected = lib_candle.load_raw_candles("1d", symbol, end=datetime(2024, 1, 4), data_dir=data_dir)
        expected = expected[list(raw[symbol].columns)]
        pd.testing.assert_frame_equal(raw[symbol], expected)
        candles = research.prepare_research_candles(raw[symbol], symbol)
        assert candles.index.date.tolist() == [datetime(2024, 1, day).date() for day in (1, 2, 3)]
        assert candles["Close"].tolist() == [10., 11., 10.]
    with pytest.raises(FileNotFoundError, match="MISSINGUSDT"):
        research.prepare_research_candles(raw.get("MISSINGUSDT"), "MISSINGUSDT")
    assert "Daily data loaded:   6 candles across 2 symbols" in capsys.readouterr().out
    with pytest.raises(ValueError, match="timezone-aware"):
        producer.load_research_histories(symbols, data_dir, datetime(2024, 1, 4))


def test_legacy_futures_rest_artifact_remains_readable(sweep_args, tmp_path):
    assert research.main([*sweep_args, "--percentile-threshold", "100"]) == 0
    artifact = tmp_path / "low_volatility_parameter_sweep.duckdb"
    with closing(duckdb.connect(str(artifact))) as db:
        db.execute("UPDATE sweep_metadata SET source='Binance USD-M Futures REST API', "
                   "source_url='https://fapi.binance.com/fapi/v1/klines'")
    repository = LowVolatilityRepository(artifact)
    assert repository.metadata()["source"] == "Binance USD-M Futures REST API"
    assert repository.result_page().rows


def test_legacy_spot_artifact_is_readable_but_requires_futures_rereview(sweep_args, tmp_path):
    from engine.app import create_app
    from engine.output_contracts import LOW_VOLATILITY_SPOT_METHODOLOGY_VERSION
    from starlette.testclient import TestClient

    assert research.main([*sweep_args, '--percentile-threshold', '100']) == 0
    futures = tmp_path / 'low_volatility_parameter_sweep.duckdb'
    current = tmp_path / 'current.duckdb'
    shutil.copyfile(futures, current)
    with duckdb.connect(str(current)) as db:
        db.execute("UPDATE sweep_metadata SET methodology_version=?,source='Binance Spot REST API',source_url='https://api.binance.com/api/v3/klines'",
                   [LOW_VOLATILITY_SPOT_METHODOLOGY_VERSION])
        db.execute("UPDATE parameter_trades SET market_id='binance_spot'")
    now = datetime.now(timezone.utc) + timedelta(minutes=1)
    app = create_app('demo', root=tmp_path/'runtime', clock=lambda: now, start_jobs=False,
                     low_volatility_research_path=current, candle_data_path=tmp_path/'futures')
    api = '/api/research/low-volatility'
    token = 'TESTUSDT|2|1|100|30'
    with TestClient(app, base_url='http://127.0.0.1') as client:
        assert client.get('/research/low-volatility/overview').status_code == 200
        headers = {'Origin': 'http://127.0.0.1', 'X-CSRF-Token': app.state.csrf}
        body = {'state':'shortlisted', 'note':'historical research', 'tags':[], 'expected_version':0}
        result = client.post(f'{api}/annotation/{token}', json=body, headers=headers)
        assert result.status_code == 200, result.text
        assert result.json()['methodology_version'] == LOW_VOLATILITY_SPOT_METHODOLOGY_VERSION
        batch = client.get(f'{api}/shortlists/batch').json()
        assert not batch['can_publish'] and any('legacy Spot' in e for e in batch['errors'])
        shutil.copyfile(futures, current)
        batch = client.get(f'{api}/shortlists/batch').json()
        assert not batch['can_publish'] and any('review this parameter' in e for e in batch['errors'])
        result = client.post(f'{api}/annotation/{token}', json={**body, 'expected_version':1}, headers=headers)
        assert result.status_code == 200, result.text
        assert result.json()['methodology_version'] == research.METHODOLOGY_VERSION
        batch = client.get(f'{api}/shortlists/batch').json()
        assert batch['can_publish'], batch['errors']
        publication = client.post(f'{api}/shortlists/batch/publish', json={key:batch[key] for key in ('batch_id','expected_pointer')}, headers=headers)
        assert publication.status_code == 201, publication.text
        assert publication.json()['manifest']['methodology_version'] == research.METHODOLOGY_VERSION


@pytest.mark.parametrize("study", [research.LOW_VOLATILITY_STUDY, volatility_study.VOLATILITY_SPIKE_SHORT_STUDY])
@pytest.mark.parametrize("option", ["--history-filename", "--events-filename", "--summary-filename"])
def test_volatility_sweeps_reject_individual_filename_options(option, study):
    with pytest.raises(SystemExit) as exc:
        research.build_parser(study).parse_args([option, "unused"])
    assert exc.value.code == 2
