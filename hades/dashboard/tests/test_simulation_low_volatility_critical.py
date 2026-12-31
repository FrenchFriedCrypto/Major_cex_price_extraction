"""I03 producer and dated-boundary decisions; no worker, Store or API workflow."""

from datetime import datetime, timedelta, timezone
from pathlib import Path
import importlib
import sys

import pandas as pd
import pytest

from engine.contracts import digest
from engine.output_contracts import LowVolatilityParameterIdentity
from engine.portfolio_accounting import fill_numbers, price_input
from engine.portfolio_models import SourceDescriptor
from engine.simulation import validate_result_scope
from engine.simulation_contracts import (
    CalculationRequest, CalculationResult, StrategyAnswer, StrategyScope,
    low_volatility_occurrence_id,
)
from core.research_transaction_adapters import canonical_low_volatility_trades
from core.transaction_csv import stable_id


producer = importlib.import_module("03_low_volatile")
DAYS = pd.date_range("2026-11-01", periods=35)
FRAME = pd.DataFrame({"Close": [10 + (i % 2) for i in range(35)]}, index=DAYS)
PARAMETER = LowVolatilityParameterIdentity(
    symbol="TESTUSDT", volatility_window_days=2,
    minimum_prior_history_windows=1, percentile_threshold_pct=100,
    forward_horizon_days=15,
)
SOURCE = Path(__file__).resolve().parent / "duckdb" / "klines_1d.duckdb"


def _evaluate(index, candles=FRAME):
    return producer.evaluate_live_symbol(candles, [PARAMETER], DAYS[index].date(), SOURCE)[0]


def test_prior_history_selection_suppression_and_day_bound():
    early = _evaluate(2)
    assert early.state == "UNAVAILABLE" and early.reason_code == "missing_input"
    selected = _evaluate(3)
    assert selected.state == "BUY" and selected.evidence["selected_for_horizon"] is True
    assert selected.evidence["expected_exit_date"] == DAYS[18].date().isoformat()
    assert selected.evidence["evaluated_close_usdt"] == 11.0
    suppressed = _evaluate(4)
    assert suppressed.state == "NO BUY" and suppressed.reason_code == "overlap_suppressed"
    assert _evaluate(18).state == "BUY"  # equality with the prior exit day is allowed
    assert _evaluate(3, FRAME.iloc[:4]) == selected  # future outcomes never select the event
    assert PARAMETER.key == ("TESTUSDT", 2, 1, 100.0, 15)
    strict = PARAMETER.model_copy(update={"percentile_threshold_pct": 0.0})
    no_signal = producer.evaluate_live_symbol(FRAME, [strict], DAYS[3].date(), SOURCE)[0]
    assert no_signal.state == "NO BUY" and no_signal.reason_code == "not_triggered"


def test_native_complete_trade_reference_and_fee_separation():
    ranked = producer.build_volatility_history(
        FRAME, 2, 1, None, requested_horizons=(15,)
    )
    _, events = producer.select_events(
        producer.apply_percentile_threshold(ranked, 100), requested_horizons=(15,)
    )
    trade = next(row for row in canonical_low_volatility_trades(
        events, symbol="TESTUSDT", config_identity={}
    ) if row["entry_date"] == DAYS[3].date().isoformat())
    assert trade["source_event_id"] == low_volatility_occurrence_id("TESTUSDT", DAYS[3].date())
    assert trade["exit_date"] == DAYS[18].date().isoformat()
    assert trade["gross_return_pct"] == pytest.approx((10 / 11 - 1) * 100)
    entry = fill_numbers("buy", price_input(_evaluate(3).evidence["evaluated_close_usdt"]),
                         allocation=price_input("100").value)
    assert entry["volume_usdt"] == "100" and entry["fee_usdt"] == "0.1"
    assert entry["fee_funding_usdt"] == "0.1"


def test_dated_scope_and_canonical_output_validation():
    day = DAYS[3].date()
    source = SourceDescriptor(
        venue="Binance", market_type="perpetual", declared_root=str(SOURCE.parent.parent),
        source_timeframe="1d", mark_derivation="native_daily_close",
    )
    scope = StrategyScope(
        work_key="a" * 64, membership_id="b" * 64, day=day,
        parameter=PARAMETER, source=source,
    )
    request = CalculationRequest(
        attempt_id="c" * 32, portfolio_id="d" * 32, mode="demo",
        app_id="low-volatility", requested_at=datetime.combine(
            day + timedelta(days=1), datetime.min.time(), timezone.utc),
        assessment_at=datetime.combine(day + timedelta(days=1), datetime.min.time(), timezone.utc),
        scopes=(scope,), prices=(),
    )
    answer = StrategyAnswer(
        work_key=scope.work_key, day=day, result=_evaluate(3),
        source_occurrence_id=low_volatility_occurrence_id("TESTUSDT", day),
    )
    result = CalculationResult(
        attempt_id=request.attempt_id, request_digest=digest(request),
        processed_at=request.assessment_at, interpreter=sys.executable,
        strategies=(answer,), prices=(),
    )
    assert answer.source_occurrence_id == stable_id("low-volatility-event", "TESTUSDT", day.isoformat())
    validate_result_scope(request, result, sys.executable)
    assert type(CalculationResult.model_validate_json(result.model_dump_json()).strategies[0].result) is type(answer.result)
    strict = PARAMETER.model_copy(update={"percentile_threshold_pct": 0.0})
    no_signal = producer.evaluate_live_symbol(FRAME, [strict], day, SOURCE)[0]
    no_signal_scope = scope.model_copy(update={"parameter": strict})
    no_signal_request = request.model_copy(update={"scopes": (no_signal_scope,)})
    no_signal_result = result.model_copy(update={
        "request_digest": digest(no_signal_request),
        "strategies": (answer.model_copy(update={"result": no_signal,
                                                "source_occurrence_id": None}),),
    })
    validate_result_scope(no_signal_request, no_signal_result, sys.executable)
    with pytest.raises(ValueError, match="canonical"):
        validate_result_scope(request, result.model_copy(update={"strategies": (
            answer.model_copy(update={"source_occurrence_id": "low-volatility-event-" + "0" * 20}),
        )}), sys.executable)
    with pytest.raises(ValueError, match="date/parameter"):
        wrong_request = request.model_copy(update={"app_id": "spikescope"})
        validate_result_scope(wrong_request, result.model_copy(update={"request_digest": digest(wrong_request)}),
                              sys.executable)
    wrong_evidence = answer.result.model_copy(update={"evidence": {
        **answer.result.evidence, "source": "different-source.duckdb",
    }})
    with pytest.raises(ValueError, match="source/day"):
        validate_result_scope(request, result.model_copy(update={"strategies": (
            answer.model_copy(update={"result": wrong_evidence}),
        )}), sys.executable)


def test_native_normalization_excludes_future_and_rejects_bad_completed_bar():
    raw = pd.DataFrame({
        "Open time": [pd.Timestamp("2026-11-01"), pd.Timestamp("2026-11-02")],
        "Close time": [pd.Timestamp("2026-11-01 23:59:59"),
                       pd.Timestamp("2026-11-02 23:59:59")],
        "Close": [10, 11],
    })
    bounded = producer.database_history_to_candles(raw, "TESTUSDT", DAYS[0].date())
    assert list(bounded["Close"]) == [10]
    invalid = raw.copy()
    invalid.loc[0, "Open time"] = pd.Timestamp("2026-11-01 00:05")
    with pytest.raises(ValueError, match="off-grid"):
        producer.database_history_to_candles(invalid, "TESTUSDT", DAYS[0].date())
    with pytest.raises(ValueError):
        LowVolatilityParameterIdentity(
            symbol="TESTUSDT", volatility_window_days=2,
            minimum_prior_history_windows=0, percentile_threshold_pct=100,
            forward_horizon_days=15,
        )
