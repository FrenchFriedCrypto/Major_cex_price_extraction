"""MAE is a complete held-price path metric, separate from closing return."""

import importlib
from datetime import datetime, timezone

import numpy as np
import pandas as pd
import pytest

from core.mae_metrics import CandleLows, mae_summary
from engine.app import TEMPLATES


def test_close_trade_excludes_entry_day_and_includes_exit_day():
    lows = CandleLows(pd.DataFrame({"low": [1, 85, 60, 1]},
                      index=pd.date_range("2024-01-01", periods=4)))
    trade = dict(status="closed", entry_date="2024-01-01", exit_date="2024-01-03",
                 entry_price=100, exit_price=105)
    assert lows.trade_mae(trade) == pytest.approx(-40)
    assert lows.trade_mae({**trade, "status": "open"}) is None
    assert lows.trade_mae({**trade, "entry_date": "2023-12-30"}) is None
    assert mae_summary([{"mae_pct": -40}, {"mae_pct": -10}, {"mae_pct": None}]) == {
        "mae_count": 2, "mean_mae_pct": -25, "worst_mae_pct": -40}


def test_close_only_or_incomplete_paths_are_not_zero_mae():
    stamps = pd.date_range("2024-01-01", periods=4)
    trade = dict(status="closed", entry_date="2024-01-01", exit_date="2024-01-03",
                 entry_price=100, exit_price=110)
    assert CandleLows(pd.DataFrame({"close": [100, 105, 110, 115]}, index=stamps)).trade_mae(trade) is None
    assert CandleLows(pd.DataFrame({"low": [10, 110, 120, 1]}, index=stamps)).trade_mae(trade) == 0
    assert CandleLows(pd.DataFrame({"low": [10, 110, np.nan, 1]}, index=stamps)).trade_mae(trade) is None


def test_intraday_touch_excludes_prior_candles_and_rejects_missing_bar():
    stamps = pd.date_range("2024-01-01 23:45", periods=3, freq="5min")
    candles = pd.DataFrame({"low": [20, 80, 90]}, index=stamps)
    trade = dict(status="closed", entry_date="2024-01-01", exit_date="2024-01-01",
                 entry_price=100, exit_price=110)
    assert CandleLows(candles, step="5min").trade_mae(trade, first_bar=stamps[1]) == pytest.approx(-20)
    assert CandleLows(candles.iloc[[0, 1]], step="5min").trade_mae(trade, first_bar=stamps[1]) is None


def test_twap_counts_only_capital_already_deployed_and_requires_complete_path():
    candles = pd.DataFrame({"low": [1, 80, 45, 90]}, index=pd.date_range("2024-01-01", periods=4))
    # At the second slice, 45 * mean(1/100, 1/50) = .675, a -32.5% excursion.
    assert CandleLows(candles).twap_mae("2024-01-02", "2024-01-04", [100, 50]) == pytest.approx(-32.5)
    candles.attrs["mae_missing_dates"] = [pd.Timestamp("2024-01-03")]
    assert CandleLows(candles).twap_mae("2024-01-02", "2024-01-04", [100, 50]) is None


def test_low_volatility_artifact_persists_mae(tmp_path):
    vol = importlib.import_module("03_low_volatile")
    dates = pd.date_range("2024-01-01", periods=20)
    close = np.arange(100., 120.)
    candles = pd.DataFrame({"Open": close, "High": close + 1, "Low": close * .5,
                            "Close": close}, index=dates)
    now = datetime(2024, 2, 1, tzinfo=timezone.utc)
    artifact = vol.LowVolatilityArtifact(tmp_path / "vol.duckdb", generated_at=now, cutoff=now,
                   source_url="fixture", symbols=["TESTUSDT"], windows=(2,), thresholds=(100.,),
                   horizons=(2,), min_history_windows=1)
    try:
        history = vol.build_volatility_history(candles, 2, 1, 100., requested_horizons=(2,))
        history, events = vol.select_events(history, requested_horizons=(2,))
        events["excess_return_percentage_points"] = events["forward_return_pct"] - history["forward_return_2d_pct"].mean()
        artifact.add_evaluation("TESTUSDT", 2, 100., candles, history, events, (2,))
        count, mean, worst = artifact.connection.execute(
            "SELECT mae_count,mean_mae_pct,worst_mae_pct FROM parameter_results").fetchone()
        assert count > 0 and worst <= mean < 0
        assert artifact.connection.execute(
            "SELECT count(*),avg(mae_pct),min(mae_pct) FROM parameter_trades WHERE mae_pct IS NOT NULL").fetchone() == pytest.approx((count, mean, worst))
    finally:
        artifact.abort()


def test_mae_cell_shows_count_and_legacy_unavailable():
    macro = TEMPLATES.get_template("_mae_metrics.html").module
    assert "MAE (mean / worst)" in macro.mae_header()
    assert "-25.00% / -40.00%" in macro.mae_cell({"mae_count": 2, "mean_mae_pct": -25, "worst_mae_pct": -40}, 3)
    assert "2 / 3 complete paths" in macro.mae_cell({"mae_count": 2, "mean_mae_pct": -25, "worst_mae_pct": -40}, 3)
    assert "N/A" in macro.mae_cell({}, 5)
