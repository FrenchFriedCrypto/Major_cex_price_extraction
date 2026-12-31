"""I05 raw 5m, native Dip decision and dated plan boundary checks."""

from datetime import datetime, timedelta, timezone
import importlib
from pathlib import Path
import sys

import pandas as pd
import pytest

from engine.contracts import digest
from engine.output_contracts import DIP_METHODOLOGY_VERSION, DipParameterIdentity
from engine.portfolio_accounting import price_input
from engine.portfolio_models import PlanInput, Reference, SourceBinding, SourceDescriptor
from engine.simulation import validate_result_scope
from engine.simulation_contracts import (
    CalculationRequest, CalculationResult, PriceQuery, StrategyAnswer, StrategyScope,
    dip_occurrence_id,
)
from engine.simulation_worker import calculate, dated_dip_bars, dip_complete_days
from core.research_transaction_adapters import canonical_buy_dip_trades
from core.transaction_csv import stable_id


producer = importlib.import_module("core.dip_study")
DAYS = pd.date_range("2026-11-01", periods=5)
DROP = DipParameterIdentity(
    symbol="TESTUSDT", analysis="intraday-drop", threshold_fraction=0.05,
    horizon_days=2, signal_mode=None, crossings_only=None,
)
ROOT = Path(__file__).resolve().parent


def _raw(closes=(10, 10, 12, 10, 15), touches=(10, 10, 10, 10, 10)):
    rows = []
    for index, day in enumerate(DAYS):
        for bar, stamp in enumerate(pd.date_range(day, periods=288, freq="5min")):
            close = closes[index]
            low = 9 if bar == touches[index] else min(10, close)
            rows.append((stamp, 10, max(10, close), low, close))
    return pd.DataFrame(rows, columns=["Open time", "Open", "High", "Low", "Close"])


def _evaluate(raw, parameter, index):
    bars = dated_dip_bars(raw, DAYS[index].date(), producer)
    cutoff = datetime.combine(DAYS[index].date(), datetime.min.time(), timezone.utc)
    cutoff += timedelta(hours=23, minutes=55)
    return producer.evaluate_live_symbol(bars, [parameter], DAYS[index].date(), cutoff)[0]


def _request(index, parameter=DROP, timeframe="5m"):
    source = SourceDescriptor(
        venue="Binance", market_type="perpetual", declared_root=str(ROOT),
        source_timeframe=timeframe,
        mark_derivation="complete_5m_day_close" if timeframe == "5m" else "native_daily_close",
    )
    scope = StrategyScope(
        work_key="a" * 64, membership_id="b" * 64, day=DAYS[index].date(),
        parameter=parameter, source=source,
    )
    instant = datetime.combine(scope.day + timedelta(days=1), datetime.min.time(), timezone.utc)
    request = CalculationRequest(
        attempt_id="c" * 32, portfolio_id="d" * 32, mode="demo",
        app_id="dip", requested_at=instant, assessment_at=instant,
        scopes=(scope,), prices=(),
    )
    return request, scope


def _output(request, scope, evaluation):
    answer = StrategyAnswer(
        work_key=scope.work_key, day=scope.day, result=evaluation,
        source_occurrence_id=(dip_occurrence_id(scope.parameter, scope.day)
                              if evaluation.state == "BUY" else None),
    )
    result = CalculationResult(
        attempt_id=request.attempt_id, request_digest=digest(request),
        processed_at=request.assessment_at, interpreter=sys.executable,
        strategies=(answer,), prices=(),
    )
    return answer, result


def test_raw_288_grid_and_derived_mark_only():
    raw = _raw()
    complete = dip_complete_days(raw, DAYS[2].date(), producer)
    assert [day for day, _, _ in complete] == [day.date() for day in DAYS[:3]]
    assert complete[-1][2] == 12  # 23:55 source close, not another timeframe
    assert len(dated_dip_bars(raw, DAYS[2].date(), producer)) == 3 * 288
    assert len(dip_complete_days(raw, DAYS[0].date(), producer)) == 1
    invalid_cases = {
        "missing": raw.drop(index=287),
        "duplicate": pd.concat([raw, raw.iloc[[10]]], ignore_index=True),
        "off_grid": raw.assign(**{"Open time": raw["Open time"].where(
            raw.index != 10, raw.loc[10, "Open time"] + pd.Timedelta(1, unit="min")
        )}),
        "invalid_ohlc": raw.assign(**{"Low": raw["Low"].where(raw.index != 10, -1)}),
    }
    for name, bad in invalid_cases.items():
        with pytest.raises(ValueError, match="grid|OHLC"):
            dated_dip_bars(bad, DAYS[2].date(), producer)
        eligible = dip_complete_days(bad, DAYS[2].date(), producer)
        assert DAYS[0].date() not in [day for day, _, _ in eligible], name
        assert eligible[-1][0] == DAYS[2].date(), name
    stale = dip_complete_days(raw.drop(index=range(2 * 288, 3 * 288)),
                              DAYS[2].date(), producer)
    assert stale[-1][0] == DAYS[1].date()
    no_eligible = raw.loc[raw["Open time"].ge(DAYS[2])].drop(
        index=range(2 * 288, 3 * 288), errors="ignore"
    )
    assert dip_complete_days(no_eligible, DAYS[2].date(), producer) == []


@pytest.mark.filterwarnings("error:The 'generic' unit for NumPy timedelta is deprecated:DeprecationWarning")
def test_build_daily_table_complete_day_boundary():
    bars = _raw().rename(columns={
        "Open time": "open_time", "Open": "open", "High": "high",
        "Low": "low", "Close": "close",
    })
    # The second day ends at 23:50; the first and third days end at 23:55.
    bars = bars.iloc[:3 * 288].drop(index=2 * 288 - 1)

    daily = producer.build_daily_table(bars)

    assert daily["date"].tolist() == [DAYS[0], DAYS[2]]
    assert daily["bars"].tolist() == [288, 288]
    assert daily["day_close"].tolist() == [10, 12]


def test_threshold_touch_inclusive_suppression_and_canonical_gross():
    raw = _raw()
    first = _evaluate(raw, DROP, 0)
    assert first.state == "BUY" and first.evidence["selection_status"] == "selected"
    assert first.evidence["first_touch_bar_open_utc"] == "2026-11-01T00:50:00Z"
    assert first.evidence["historical_threshold_entry_price"] == pytest.approx(9.5)
    assert first.evidence["first_touch_low"] == 9
    assert first.evidence["expected_forward_date"] == DAYS[2].date().isoformat()
    assert first.evidence["event_outcome_status"] == "pending"
    assert _evaluate(raw, DROP, 1).reason_code == "overlap_suppressed"
    exit_day = _evaluate(raw, DROP, 2)
    assert exit_day.state == "NO BUY" and exit_day.reason_code == "overlap_suppressed"
    assert exit_day.evidence["blocked_through_date"] == DAYS[2].date().isoformat()
    suppressed_request, suppressed_scope = _request(2)
    _, suppressed_output = _output(suppressed_request, suppressed_scope, exit_day)
    validate_result_scope(suppressed_request, suppressed_output, sys.executable)
    assert _evaluate(raw, DROP, 3).state == "BUY"
    no_touch = _evaluate(_raw(touches=(-1, 10, 10, 10, 10)), DROP, 0)
    assert no_touch.state == "NO BUY" and no_touch.reason_code == "not_triggered"
    no_touch_request, no_touch_scope = _request(0)
    _, no_touch_output = _output(no_touch_request, no_touch_scope, no_touch)
    validate_result_scope(no_touch_request, no_touch_output, sys.executable)
    assert DROP.key == ("TESTUSDT", "intraday-drop", 0.05, 2, None, None)

    bars = dated_dip_bars(raw, DAYS[2].date(), producer)
    daily = producer.build_daily_table(bars)
    touches = producer.find_first_threshold_touches(bars, daily, 0.05)
    events = producer.build_intraday_drop_events(daily, touches, "TESTUSDT", 0.05, 2, 100)
    selected, _ = producer.suppress_signals_during_open_positions(events)
    trade = canonical_buy_dip_trades(selected, symbol="TESTUSDT", config_identity={})[0]
    assert trade["entry_price"] == pytest.approx(9.5)
    assert trade["exit_date"] == DAYS[2].date().isoformat()
    assert trade["exit_price"] == 12
    assert trade["gross_return_pct"] == pytest.approx((12 / 9.5 - 1) * 100)
    assert trade["source_event_id"] == stable_id(
        "buy-dip-event", *DROP.key[:4], DAYS[0].date().isoformat(), None, None,
    ) == dip_occurrence_id(DROP, DAYS[0].date())


def test_identity_plan_source_and_invalid_result_boundaries():
    raw = _raw()
    evaluation = _evaluate(raw, DROP, 0)
    request, scope = _request(0)
    answer, output = _output(request, scope, evaluation)
    validate_result_scope(request, output, sys.executable)
    restored = CalculationResult.model_validate_json(output.model_dump_json())
    assert type(restored.strategies[0].result) is type(evaluation)
    source = SourceBinding(**dict(scope.source.model_dump(), symbol=DROP.symbol))
    touch = datetime.fromisoformat(evaluation.evidence["first_touch_bar_open_utc"].replace("Z", "+00:00"))
    plan = PlanInput(
        app_id="dip", methodology_version=DIP_METHODOLOGY_VERSION,
        parameter=DROP.model_dump(mode="json"),
        source_occurrence={"event_date": scope.day.isoformat(),
                           "event_id": answer.source_occurrence_id},
        signal_reference_date=scope.day, source=source,
        buys=(Reference(reference_date=scope.day, phase="threshold",
                        precision="bar_open", bar_open_at=touch),),
        exit=Reference(reference_date=scope.day + timedelta(days=2), phase="close"),
        provenance={"evidence": evaluation.evidence},
    )
    assert plan.source.source_timeframe == "5m"
    assert plan.source.mark_derivation == "complete_5m_day_close"
    assert plan.buys[0].phase == "threshold"
    assert price_input(evaluation.evidence["historical_threshold_entry_price"]).source_numeric_kind == "float"

    for bad in ({"analysis": "intraday-drop", "signal_mode": "day-close"},
                {"analysis": "vol-threshold", "signal_mode": None},
                {"analysis": "intraday-drop", "crossings_only": False}):
        with pytest.raises(ValueError):
            DipParameterIdentity.model_validate({**DROP.model_dump(), **bad})
    wrong_source_request, _ = _request(0, timeframe="1d")
    with pytest.raises(ValueError, match="date/parameter"):
        validate_result_scope(wrong_source_request, output.model_copy(update={
            "request_digest": digest(wrong_source_request),
        }), sys.executable)
    wrong_entry = evaluation.model_copy(update={"evidence": {
        **evaluation.evidence, "historical_threshold_entry_price": -1,
    }})
    with pytest.raises(ValueError):
        validate_result_scope(request, output.model_copy(update={"strategies": (
            answer.model_copy(update={"result": wrong_entry}),
        )}), sys.executable)


def test_volatility_day_close_and_intraday_max_branches():
    raw = _raw(closes=(10, 11, 10, 11, 10))
    for mode in ("day-close", "intraday-max"):
        parameter = DipParameterIdentity(
            symbol="TESTUSDT", analysis="vol-threshold", threshold_fraction=0.001,
            horizon_days=1, signal_mode=mode, crossings_only=False,
        )
        evaluation = _evaluate(raw, parameter, 1)
        assert evaluation.parameter.key == parameter.key
        assert evaluation.state == "BUY"
        assert evaluation.evidence["selection_status"] == "selected"
        assert evaluation.evidence["day_close"] == 11
        assert evaluation.evidence["historical_threshold_entry_price"] is None
        request, scope = _request(1, parameter)
        _, output = _output(request, scope, evaluation)
        validate_result_scope(request, output, sys.executable)
        source = SourceBinding(**dict(scope.source.model_dump(), symbol=parameter.symbol))
        plan = PlanInput(
            app_id="dip", methodology_version=DIP_METHODOLOGY_VERSION,
            parameter=parameter.model_dump(mode="json"),
            source_occurrence={"event_date": scope.day.isoformat(),
                               "event_id": dip_occurrence_id(parameter, scope.day)},
            signal_reference_date=scope.day, source=source,
            buys=(Reference(reference_date=scope.day, phase="close"),),
            exit=Reference(reference_date=scope.day + timedelta(days=1), phase="close"),
        )
        assert plan.buys[0].phase == "close"

    crossing = DipParameterIdentity(
        symbol="TESTUSDT", analysis="vol-threshold", threshold_fraction=0.001,
        horizon_days=1, signal_mode="intraday-max", crossings_only=True,
    )
    crossing_raw = _raw(closes=(10, 10, 10, 10, 10))
    third_day = crossing_raw["Open time"].dt.date.eq(DAYS[2].date())
    alternating = [9 if bar % 2 == 0 else 11 for bar in range(288)]
    crossing_raw.loc[third_day, "Close"] = alternating
    crossing_raw.loc[third_day, "High"] = [max(10, close) for close in alternating]
    crossing_raw.loc[third_day, "Low"] = [min(10, close) for close in alternating]
    assert _evaluate(crossing_raw, crossing, 1).state == "UNAVAILABLE"
    crossing_result = _evaluate(crossing_raw, crossing, 2)
    assert crossing_result.state == "BUY"
    assert crossing_result.evidence["prior_raw_state"] is False


def test_direct_price_calculation_uses_only_complete_eligible_5m_close(monkeypatch):
    import lib_candle

    raw = _raw().drop(index=range(2 * 288, 3 * 288 - 1))
    opened = []

    class Connection:
        def close(self):
            opened.append("closed")

    def open_source(interval, *, data_dir):
        assert interval == "5m" and Path(data_dir) == ROOT
        opened.append("opened")
        return Connection()

    def read_source(interval, symbol, start=None, end=None, *, data_dir, connection):
        assert interval == "5m" and symbol == "TESTUSDT"
        assert Path(data_dir) == ROOT and isinstance(connection, Connection)
        lower = raw["Open time"].ge(pd.Timestamp(start)) if start else True
        return raw.loc[lower & raw["Open time"].lt(pd.Timestamp(end))].copy()

    monkeypatch.setattr(lib_candle, "open_database_for_read", open_source)
    monkeypatch.setattr(lib_candle, "load_raw_candles", read_source)
    request, scope = _request(2)
    source = SourceBinding(**dict(scope.source.model_dump(), symbol="TESTUSDT"))
    request = request.model_copy(update={"scopes": (), "prices": (
        PriceQuery(key="e" * 64, kind="mark", source=source,
                   minimum_date=DAYS[1].date(), basis_revision=1),
        PriceQuery(key="f" * 64, kind="leg", source=source,
                   reference_date=DAYS[2].date(), basis_revision=1),
        PriceQuery(key="a" * 64, kind="mark", source=source,
                   minimum_date=DAYS[2].date(), basis_revision=1),
    )})
    result = calculate(request)
    validate_result_scope(request, result, sys.executable)
    mark, exit_leg, ineligible = result.prices
    assert mark.reference_date == DAYS[1].date()
    assert mark.price_text == "10" and mark.source_numeric_kind == "integer"
    assert exit_leg.price_text is None and exit_leg.reason == "missing_or_invalid_price"
    assert ineligible.price_text is None
    assert opened == ["opened", "closed"]

    selected_request, _ = _request(0)
    selected_output = calculate(selected_request)
    validate_result_scope(selected_request, selected_output, sys.executable)
    selected = selected_output.strategies[0]
    assert selected.result.state == "BUY", selected.result.reason
    assert selected.result.evidence["historical_threshold_entry_price"] == 9.5
    assert selected.source_occurrence_id == dip_occurrence_id(DROP, DAYS[0].date())
    assert opened == ["opened", "closed", "opened", "closed"]
