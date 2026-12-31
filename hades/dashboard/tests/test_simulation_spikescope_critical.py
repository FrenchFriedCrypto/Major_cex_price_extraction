"""I04 dated producer and plan-boundary decisions without worker or Store IO."""

from datetime import datetime, timedelta, timezone
import importlib
from pathlib import Path
import sys

import pandas as pd
import pytest

from engine.contracts import digest
from engine.output_contracts import (
    SPIKESCOPE_METHODOLOGY_VERSION,
    SpikeScopeParameterIdentity,
)
from engine.portfolio_models import PlanInput, Reference, SourceBinding, SourceDescriptor
from engine.simulation import validate_result_scope
from engine.simulation_contracts import (
    CalculationRequest, CalculationResult, StrategyAnswer, StrategyScope,
    spikescope_occurrence_id,
)
from engine.simulation_worker import dated_spikescope_daily
from core.research_transaction_adapters import canonical_doubling_trades
from core.transaction_csv import stable_id


producer = importlib.import_module("05_spike_price")
DAYS = pd.date_range("2026-11-01", periods=7)
CLOSES = [10, 10, 12, 10, 15, 10, 12]
RAW = pd.DataFrame({"Open time": DAYS, "Close": CLOSES})
PARAMETER = SpikeScopeParameterIdentity(
    symbol="TESTUSDT", window_days=2, target_return_pct=10, forward_days=2,
)
ROOT = Path(__file__).resolve().parent


def _daily(day, raw=RAW):
    return dated_spikescope_daily(raw, "TESTUSDT", DAYS[day].date(), producer)


def _request(day, parameter=PARAMETER, market="perpetual"):
    source = SourceDescriptor(
        venue="Binance", market_type=market, declared_root=str(ROOT),
        source_timeframe="1d", mark_derivation="native_daily_close",
    )
    scope = StrategyScope(
        work_key="a" * 64, membership_id="b" * 64, day=DAYS[day].date(),
        parameter=parameter, source=source,
    )
    assessment = datetime.combine(DAYS[day].date() + timedelta(days=1),
                                  datetime.min.time(), timezone.utc)
    request = CalculationRequest(
        attempt_id="c" * 32, portfolio_id="d" * 32, mode="demo",
        app_id="spikescope", requested_at=assessment, assessment_at=assessment,
        scopes=(scope,), prices=(),
    )
    return request, scope


def _result(request, scope, evaluation):
    answer = StrategyAnswer(
        work_key=scope.work_key, day=scope.day, result=evaluation,
        source_occurrence_id=(spikescope_occurrence_id(PARAMETER.symbol, scope.day)
                              if evaluation.state == "BUY" else None),
    )
    result = CalculationResult(
        attempt_id=request.attempt_id, request_digest=digest(request),
        processed_at=request.assessment_at, interpreter=sys.executable,
        strategies=(answer,), prices=(),
    )
    return answer, result


def test_bounded_grouped_hit_and_strict_horizon_selection():
    bounded = _daily(2)
    assert list(bounded["close"]) == CLOSES[:3]
    early = producer.evaluate_live_symbol(_daily(1), [PARAMETER], DAYS[1].date())[0]
    assert early.state == "UNAVAILABLE" and early.reason_code == "missing_input"
    selected = producer.evaluate_live_symbol(bounded, [PARAMETER], DAYS[2].date())[0]
    assert selected.state == "BUY" and selected.evidence["hit_selected"] is True
    assert selected.evidence["qualifying_start_window_count"] == 2
    assert selected.evidence["representative_start_date"] == DAYS[0].date().isoformat()
    assert selected.evidence["representative_start_close"] == 10
    assert selected.evidence["target_price"] == 11
    assert selected.evidence["first_hit_close"] == 12
    assert selected.evidence["forward_return_complete"] is False
    assert selected.evidence["expected_forward_date"] == DAYS[4].date().isoformat()
    assert PARAMETER.key == ("TESTUSDT", 2, 10.0, 2)
    long_horizon = PARAMETER.model_copy(update={"forward_days": 3})
    both = producer.evaluate_live_symbol(bounded, [PARAMETER, long_horizon], DAYS[2].date())
    assert [item.state for item in both] == ["BUY", "BUY"]
    assert both[1].evidence["expected_forward_date"] == DAYS[5].date().isoformat()
    assert both[1].evidence["qualifying_start_window_count"] == 2

    exit_day = producer.evaluate_live_symbol(_daily(4), [PARAMETER], DAYS[4].date())[0]
    assert exit_day.state == "BUY"  # equality with the previous exit is eligible
    suppressed = producer.evaluate_live_symbol(
        _daily(4), [long_horizon], DAYS[4].date(),
    )[0]
    assert suppressed.state == "NO BUY" and suppressed.reason_code == "overlap_suppressed"
    assert suppressed.evidence["blocking_selected_hit_date"] == DAYS[2].date().isoformat()
    assert suppressed.evidence["blocked_until_date"] == DAYS[5].date().isoformat()
    suppressed_request, suppressed_scope = _request(4, long_horizon)
    _, suppressed_output = _result(suppressed_request, suppressed_scope, suppressed)
    validate_result_scope(suppressed_request, suppressed_output, sys.executable)
    assert producer.evaluate_live_symbol(_daily(6), [long_horizon], DAYS[6].date())[0].state == "BUY"


def test_canonical_hit_close_forward_return_and_perpetual_plan_identity():
    daily = _daily(4)
    _, events = producer.build_event_study(
        daily, window_days=2, target_return_pct=10, horizons=(2,),
    )
    _, selected = producer.select_non_overlapping_events(events, (2,))
    trades = canonical_doubling_trades(selected, config_identity={})
    first = next(row for row in trades if row["entry_date"] == DAYS[2].date().isoformat())
    assert first["source_event_id"] == stable_id(
        "target-hit-event", "TESTUSDT", DAYS[2].date().isoformat(),
    ) == spikescope_occurrence_id("TESTUSDT", DAYS[2].date())
    assert first["entry_price"] == 12 and first["exit_price"] == 15
    assert first["expected_exit_date"] == DAYS[4].date().isoformat()
    assert first["gross_return_pct"] == pytest.approx(25)
    assert first["qualifying_windows_at_hit"] == 2
    assert first["market_id"] is None  # plan source, not research row, owns venue/market

    request, scope = _request(2)
    evaluation = producer.evaluate_live_symbol(_daily(2), [PARAMETER], scope.day)[0]
    answer, result = _result(request, scope, evaluation)
    validate_result_scope(request, result, sys.executable)
    restored = CalculationResult.model_validate_json(result.model_dump_json())
    assert type(restored.strategies[0].result) is type(evaluation)
    source = SourceBinding(**dict(scope.source.model_dump(), symbol=PARAMETER.symbol))
    plan = PlanInput(
        app_id="spikescope", methodology_version=SPIKESCOPE_METHODOLOGY_VERSION,
        parameter=PARAMETER.model_dump(mode="json"),
        source_occurrence={"event_date": scope.day.isoformat(),
                           "event_id": answer.source_occurrence_id},
        signal_reference_date=scope.day, source=source,
        buys=(Reference(reference_date=scope.day, phase="close"),),
        exit=Reference(reference_date=scope.day + timedelta(days=2), phase="close"),
        provenance={"evidence": evaluation.evidence},
    )
    assert plan.source.market_type == "perpetual"
    assert plan.buys[0].reference_date == scope.day
    assert plan.exit.reference_date == DAYS[4].date()
    other_horizon = PlanInput.model_validate({
        **plan.model_dump(mode="json"),
        "parameter": PARAMETER.model_copy(update={"forward_days": 3}).model_dump(mode="json"),
        "exit": Reference(reference_date=scope.day + timedelta(days=3),
                          phase="close").model_dump(mode="json"),
    })
    assert plan.keys(request.portfolio_id, "demo")["lot_id"] != other_horizon.keys(
        request.portfolio_id, "demo",
    )["lot_id"]
    with pytest.raises(ValueError, match="market mismatch"):
        PlanInput.model_validate({
            **plan.model_dump(mode="json"),
            "source": source.model_copy(update={"market_type": "spot"}).model_dump(),
        })


def test_missing_invalid_history_and_wrong_scope_are_rejected():
    with pytest.raises(FileNotFoundError, match="no completed daily close"):
        _daily(2, RAW.iloc[:2])
    invalid = RAW.copy()
    invalid.loc[2, "Close"] = -1
    with pytest.raises(producer.StudyError, match="Invalid closes"):
        _daily(2, invalid)
    with pytest.raises(ValueError):
        SpikeScopeParameterIdentity(
            symbol="TESTUSDT", window_days=2, target_return_pct=0, forward_days=2,
        )
    request, scope = _request(2)
    evaluation = producer.evaluate_live_symbol(_daily(2), [PARAMETER], scope.day)[0]
    answer, result = _result(request, scope, evaluation)
    no_signal = producer.evaluate_live_symbol(_daily(3), [PARAMETER], DAYS[3].date())[0]
    assert no_signal.state == "NO BUY" and no_signal.reason_code == "not_triggered"
    no_signal_request, no_signal_scope = _request(3)
    _, no_signal_output = _result(no_signal_request, no_signal_scope, no_signal)
    validate_result_scope(no_signal_request, no_signal_output, sys.executable)
    wrong = answer.model_copy(update={"source_occurrence_id": "target-hit-event-" + "0" * 20})
    with pytest.raises(ValueError, match="canonical"):
        validate_result_scope(request, result.model_copy(update={"strategies": (wrong,)}), sys.executable)
    altered = evaluation.model_copy(update={"evidence": {
        **evaluation.evidence, "first_hit_close": evaluation.evidence["target_price"],
    }})
    with pytest.raises(ValueError, match="representative hit"):
        validate_result_scope(request, result.model_copy(update={"strategies": (
            answer.model_copy(update={"result": altered}),
        )}), sys.executable)
    wrong_exit = evaluation.model_copy(update={"evidence": {
        **evaluation.evidence, "expected_forward_date": DAYS[3].date().isoformat(),
    }})
    with pytest.raises(ValueError, match="selected-event"):
        validate_result_scope(request, result.model_copy(update={"strategies": (
            answer.model_copy(update={"result": wrong_exit}),
        )}), sys.executable)
    spot_request, _ = _request(2, market="spot")
    with pytest.raises(ValueError, match="date/parameter"):
        validate_result_scope(spot_request, result.model_copy(update={
            "request_digest": digest(spot_request),
        }), sys.executable)
