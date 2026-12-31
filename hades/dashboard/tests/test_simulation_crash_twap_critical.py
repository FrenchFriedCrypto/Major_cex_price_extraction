"""I06 native candidate extraction, immutable schedules and partial accounting."""

from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
import importlib
import shutil
import sys
import uuid

import pandas as pd
import pytest

from engine.contracts import digest
from engine.crash_twap_identity import event_id, parameter_id
from engine.db import Store
from engine.output_contracts import (
    CRASH_TWAP_METHODOLOGY_VERSION, CrashTwapParameterIdentity,
)
from engine.portfolio import SimulationLedger
from engine.portfolio_accounting import fill_numbers, leg_allocation, lot_totals, price_input
from engine.portfolio_models import PlanInput, Reference, SourceBinding, SourceDescriptor, leg_key
from engine.simulation import activated_crash_candidates, validate_result_scope
from engine.simulation_contracts import (
    CalculationRequest, CalculationResult, PriceQuery, StrategyAnswer, StrategyScope,
)
from engine.simulation_worker import calculate, dated_crash_result
from portfolio_fixtures import Clock, crash_parameter, plan, start


producer = importlib.import_module("01_crash_twap")
ROOT = Path(__file__).resolve().parent
TRIGGER = date(2026, 11, 25)
REPLAY = TRIGGER


def _parameter(**changes):
    body = crash_parameter(3)
    body.update(altcoins=["AAAUSDT", "BBBUSDT"], crash_day_volume_top_n=2,
                retest_window_days=3, post_signal_candidate_window_days=3,
                open_entry_delay_days=3)
    body.update(changes)
    body["parameter_id"] = parameter_id(body)
    return CrashTwapParameterIdentity.model_validate(body)


def _source(day):
    index = pd.date_range("2026-11-24", day, freq="D")
    def frame(closes, lows):
        values = []
        for close, low in zip(closes, lows):
            opened = max(close, 10)
            values.append((opened, opened + 1, low, close, 100))
        return pd.DataFrame(values[:len(index)], index=index,
                            columns=["open", "high", "low", "close", "volume"])
    frames = {
        "BTCUSDT": frame([100, 80, 80, 80], [99, 79, 79, 79]),
        "AAAUSDT": frame([10, 8, 8, 8], [9, 5, 5, 7]),
        "BBBUSDT": frame([10, 8, 8, 8], [9, 5, 7, 5]),
    }
    return producer.CrashTwapLiveInput(
        frames=frames, errors={},
        first_dates={name: index[0].date() for name in frames},
        last_valid_dates={name: index[-1].date() for name in frames},
        fingerprint_sha256="a" * 64,
    )


def _native(day, parameter, monkeypatch):
    monkeypatch.setattr(producer, "load_crash_twap_live_input",
                        lambda shortlist, root, cutoff: _source(cutoff))
    return dated_crash_result(parameter, REPLAY, day, ROOT, producer)


def _request(day, parameter):
    source = SourceDescriptor(
        venue="Binance", market_type="perpetual", declared_root=str(ROOT),
        source_timeframe="1d", mark_derivation="native_daily_close",
    )
    scope = StrategyScope(
        work_key="a" * 64, membership_id="b" * 64, day=day,
        parameter=parameter, source=source, replay_start_date=REPLAY,
    )
    instant = datetime.combine(day + timedelta(days=1), datetime.min.time(), timezone.utc)
    request = CalculationRequest(
        attempt_id="c" * 32, portfolio_id="d" * 32, mode="demo",
        app_id="crash-twap", requested_at=instant, assessment_at=instant,
        scopes=(scope,), prices=(),
    )
    return request, scope


def _output(request, scope, evaluation, fingerprint):
    answer = StrategyAnswer(
        work_key=scope.work_key, day=scope.day, result=evaluation,
        input_fingerprint_sha256=fingerprint,
    )
    output = CalculationResult(
        attempt_id=request.attempt_id, request_digest=digest(request),
        processed_at=request.assessment_at, interpreter=sys.executable,
        strategies=(answer,), prices=(),
    )
    return answer, output


def test_native_delayed_candidates_are_captured_despite_no_buy_headline(monkeypatch):
    parameter = _parameter()
    first_day = date(2026, 11, 26)
    first, fingerprint = _native(first_day, parameter, monkeypatch)
    assert first.state == "NO BUY" and first.target_open_date == date(2026, 11, 27)
    selected = activated_crash_candidates(first, first_day)
    assert [(event.crash_trigger_date, candidate.altcoin_symbol)
            for event, candidate in selected] == [(TRIGGER, "AAAUSDT")]
    event, candidate = selected[0]
    assert event.signal_date == first_day
    assert candidate.first_retest_date == first_day
    assert candidate.scheduled_slices == [date(2026, 11, 29), date(2026, 11, 30),
                                          date(2026, 12, 1)]
    assert candidate.expected_exit_date == date(2026, 12, 8)
    assert event.event_id == event_id("BTCUSDT", TRIGGER, 1, -0.1)
    request, scope = _request(first_day, parameter)
    _, output = _output(request, scope, first, fingerprint)
    validate_result_scope(request, output, sys.executable)
    assert type(CalculationResult.model_validate_json(output.model_dump_json()).strategies[0].result) is type(first)
    no_benchmark = first.model_copy(update={
        "coverage": [item for item in first.coverage if item.symbol != "BTCUSDT"],
    })
    invalid = output.model_copy(update={
        "strategies": (output.strategies[0].model_copy(update={"result": no_benchmark}),),
    })
    with pytest.raises(ValueError, match="Crash TWAP dated scope mismatch"):
        validate_result_scope(request, invalid, sys.executable)

    second_day = date(2026, 11, 27)
    later, fingerprint = _native(second_day, parameter, monkeypatch)
    assert later.state == "NO BUY"  # delay > 1; tomorrow has no open slice
    selected = activated_crash_candidates(later, second_day)
    assert [candidate.altcoin_symbol for _, candidate in selected] == ["BBBUSDT"]
    assert selected[0][1].activation_date == second_day
    assert selected[0][0].event_id == event.event_id
    request, scope = _request(second_day, parameter)
    _, output = _output(request, scope, later, fingerprint)
    validate_result_scope(request, output, sys.executable)

    another = scope.model_copy(update={"work_key": "e" * 64})
    two_scopes = request.model_copy(update={"scopes": (scope, another)})
    two_answers = output.model_copy(update={
        "request_digest": digest(two_scopes),
        "strategies": (output.strategies[0],
                       output.strategies[0].model_copy(update={"work_key": another.work_key})),
    })
    validate_result_scope(two_scopes, two_answers, sys.executable)


def test_saved_asset_prices_do_not_require_benchmark(monkeypatch):
    import lib_candle

    class Connection:
        closed = False

        def close(self):
            self.closed = True

    connection = Connection()
    seen = []

    monkeypatch.setattr(lib_candle, "open_database_for_read", lambda *args, **kwargs: connection)

    def read(interval, symbol, **kwargs):
        seen.append((interval, symbol))
        assert symbol == "AAAUSDT"
        return pd.DataFrame([{"Open time": pd.Timestamp("2026-12-08"),
                              "Open": 14, "Close": 16}])

    monkeypatch.setattr(lib_candle, "load_raw_candles", read)
    source = SourceBinding(
        venue="Binance", market_type="perpetual", symbol="AAAUSDT",
        declared_root=str(ROOT), source_timeframe="1d",
        mark_derivation="native_daily_close",
    )
    when = datetime(2026, 12, 9, tzinfo=timezone.utc)
    request = CalculationRequest(
        attempt_id="c" * 32, portfolio_id="d" * 32, mode="demo",
        app_id="crash-twap", requested_at=when, assessment_at=when,
        scopes=(), prices=(
            PriceQuery(key="e" * 64, kind="leg", source=source,
                       reference_date=date(2026, 12, 8), phase="close",
                       basis_revision=1),
            PriceQuery(key="f" * 64, kind="mark", source=source,
                       minimum_date=date(2026, 11, 29), basis_revision=1),
        ),
    )
    result = calculate(request)
    assert [(item.reference_date, item.price_text, item.evaluation_state)
            for item in result.prices] == [
                (date(2026, 12, 8), "16", "ok"),
                (date(2026, 12, 8), "16", "ok"),
            ]
    assert seen == [("1d", "AAAUSDT"), ("1d", "AAAUSDT")]
    assert connection.closed


def test_parent_basket_candidate_lots_and_legacy_plan_keys():
    parameter = _parameter()
    parent = event_id("BTCUSDT", TRIGGER, 1, -0.1)
    activation = date(2026, 11, 26)
    plans = []
    for symbol in parameter.altcoins:
        source = SourceBinding(
            venue="Binance", market_type="perpetual", symbol=symbol,
            declared_root=str(ROOT), source_timeframe="1d",
            mark_derivation="native_daily_close",
        )
        scheduled = [activation + timedelta(days=3 + i) for i in range(3)]
        plans.append(PlanInput(
            app_id="crash-twap", methodology_version=CRASH_TWAP_METHODOLOGY_VERSION,
            parameter=parameter.model_dump(mode="json"),
            source_occurrence={"parent_event_id": parent, "candidate_symbol": symbol},
            signal_reference_date=activation, source=source,
            buys=tuple(Reference(reference_date=day, phase="open") for day in scheduled),
            exit=Reference(reference_date=scheduled[-1] + timedelta(days=7), phase="close"),
        ))
    left, right = [item.keys("a" * 32, "demo") for item in plans]
    assert left["basket_event_id"] == right["basket_event_id"]
    assert left["lot_id"] != right["lot_id"]
    assert left["source_binding_id"] != right["source_binding_id"]
    shifted = plans[0].model_copy(update={"signal_reference_date": activation + timedelta(days=1)})
    assert shifted.keys("a" * 32, "demo")["lot_id"] == left["lot_id"]
    assert plan(ROOT, count=3).keys("a" * 32, "demo")["lot_id"]  # old saved-plan shape remains valid
    with pytest.raises(ValueError, match="candidate/source"):
        PlanInput.model_validate({**plans[0].model_dump(mode="json"),
                                  "source_occurrence": {"parent_event_id": parent,
                                                        "candidate_symbol": "BBBUSDT"}})


def test_decimal_harmonic_and_partial_original_exit():
    full = [dict(side="buy", **fill_numbers("buy", price_input(price),
                                          allocation=Decimal(50)))
            for price in (10, 20)]
    full_quantity = sum(Decimal(row["quantity"]) for row in full)
    full.append(dict(side="sell", **fill_numbers("sell", price_input(16),
                                                 quantity=full_quantity)))
    totals = lot_totals(full)
    assert totals["effective_entry_price"].startswith("13.333333333333333333")
    assert totals["net_realized_pnl_usdt"] == "19.78"
    assert totals["total_funding_usdt"] == "100.22"

    allocations = [leg_allocation(3, index) for index in range(3)]
    assert [str(value) for value in allocations] == [
        "33.333333333333333333", "33.333333333333333333",
        "33.333333333333333334",
    ]
    partial = [dict(side="buy", **fill_numbers("buy", price_input(price),
                                             allocation=allocations[index]))
               for index, price in enumerate((10, 20))]
    acquired = sum(Decimal(row["quantity"]) for row in partial)
    assert str(acquired) == "4.99999999999999999995"
    partial.append(dict(side="sell", **fill_numbers("sell", price_input(16),
                                                    quantity=acquired)))
    result = lot_totals(partial)
    assert result["unspent_allocation_usdt"] == "33.333333333333333334"
    assert result["sell_proceeds_usdt"] == "79.999999999999999999"
    assert result["net_realized_pnl_usdt"] == "13.186666666666666667"
    assert lot_totals([], terminal_no_exposure=True)["position_state"] == "unfilled"


def test_direct_original_exit_seals_missing_slices_and_zero_exposure(request):
    tmp_path = ROOT / "i06_runtime" / uuid.uuid4().hex
    tmp_path.mkdir(parents=True)
    request.addfinalizer(lambda: shutil.rmtree(tmp_path))
    with Store("demo", tmp_path / "runtime", Clock()) as store:
        ledger = SimulationLedger(store)
        start(ledger, tmp_path)
        partial = ledger.create_plan(plan(tmp_path, count=3))["lot_id"]
        ledger.post_buy(leg_key(partial, "buy", 0), "10")
        ledger.post_buy(leg_key(partial, "buy", 1), "20")
        ledger.reconcile_exit(partial, "16")
        assert ledger.totals(partial)["net_realized_pnl_usdt"] == "13.186666666666666667"
        with store.connection() as c:
            statuses = [row[0] for row in c.execute(
                "SELECT status FROM sim_leg WHERE lot_id=? AND side='buy' ORDER BY sequence",
                (partial,),
            )]
        assert statuses == ["filled", "filled", "unfilled_at_exit"]
        with pytest.raises(ValueError):
            ledger.post_buy(leg_key(partial, "buy", 2), "10")

        missing = ledger.create_plan(plan(tmp_path, count=3, occurrence="missing"))["lot_id"]
        ledger.post_buy(leg_key(missing, "buy", 0), "10")
        ledger.post_buy(leg_key(missing, "buy", 1), "20")
        assert ledger.reconcile_exit(missing) is None
        assert ledger.totals(missing)["position_state"] == "open"
        with pytest.raises(ValueError):
            ledger.post_buy(leg_key(missing, "buy", 2), "10")
        ledger.reconcile_exit(missing, "16")
        assert ledger.totals(missing)["net_realized_pnl_usdt"] == "13.186666666666666667"

        empty = ledger.create_plan(plan(tmp_path, count=3, occurrence="zero"))["lot_id"]
        ledger.reconcile_exit(empty)
        assert ledger.totals(empty)["position_state"] == "unfilled"
        assert ledger.totals(empty)["fee_funding_usdt"] == "0"
        with store.connection() as c:
            exit_work = c.execute(
                "SELECT w.state FROM sim_work w JOIN sim_leg g ON g.id=w.leg_id "
                "WHERE g.lot_id=? AND g.side='sell'", (empty,),
            ).fetchone()[0]
        assert exit_work == "completed_no_exposure"
