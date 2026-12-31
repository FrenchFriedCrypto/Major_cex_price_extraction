"""Direct critical decisions for the I02 slice; no server, worker or shared store."""

from datetime import date, datetime, timezone
from decimal import Decimal
from pathlib import Path
import sqlite3
import sys
from types import SimpleNamespace

import pytest

from engine.app import local_host
from engine.contracts import digest
from engine.portfolio_accounting import Price, fill_numbers, price_input
from engine.portfolio_models import SourceBinding
from engine.portfolio import SimulationLedger
from engine.simulation import Simulation, source_price, validate_result_scope
from engine.simulation_contracts import (
    CalculationRequest,
    CalculationResult,
    PriceAnswer,
    PriceQuery,
)
from engine.simulation_reads import SimulationReads


def _scope(*, minimum=date(2026, 11, 24), reference=date(2026, 11, 24),
           price="1.234567890123456789"):
    source = SourceBinding(
        venue="Binance", market_type="perpetual", symbol="TESTUSDT",
        declared_root=str(Path(__file__).resolve().parent), source_timeframe="1d",
        mark_derivation="native_daily_close",
    )
    query = PriceQuery(
        key="a" * 64, kind="mark", source=source, minimum_date=minimum,
        basis_revision=1,
    )
    request = CalculationRequest(
        attempt_id="b" * 32, portfolio_id="c" * 32, mode="demo", app_id="spikescope",
        requested_at=datetime(2026, 11, 26, tzinfo=timezone.utc),
        assessment_at=datetime(2026, 11, 26, tzinfo=timezone.utc),
        scopes=(), prices=(query,),
    )
    answer = PriceAnswer(
        key=query.key, kind="mark", source=source, basis_revision=1,
        reference_date=reference, price_text=price,
        source_numeric_kind="decimal" if price is not None else None,
        evaluation_state="ok",
    )
    result = CalculationResult(
        attempt_id=request.attempt_id, request_digest=digest(request),
        processed_at=datetime(2026, 11, 26, tzinfo=timezone.utc),
        interpreter=sys.executable, prices=(answer,), strategies=(),
    )
    return request, result


def test_scope_keeps_exact_decimal_and_rejects_wrong_mark_dates():
    request, result = _scope()
    validate_result_scope(request, result, sys.executable)
    numbers = fill_numbers("buy", price_input(result.prices[0].price_text), allocation=Decimal("100"))
    assert numbers["execution_price"] == "1.234567890123456789"
    for reference in (date(2026, 11, 23), date(2026, 11, 26)):
        request, result = _scope(reference=reference)
        with pytest.raises(ValueError, match="price/source/basis"):
            validate_result_scope(request, result, sys.executable)


def test_scope_rejects_invalid_price_and_unpriced_reference():
    for price in ("NaN", "0", "1e1000", "bad"):
        request, result = _scope(price=price)
        with pytest.raises(ValueError):
            validate_result_scope(request, result, sys.executable)
    request, result = _scope(price=None)
    with pytest.raises(ValueError, match="unpriced"):
        validate_result_scope(request, result, sys.executable)


def test_source_price_preserves_numeric_kind_and_refuses_forged_text():
    request, result = _scope(price="1.234567890123456789")
    value = source_price(result.prices[0])
    assert value == Price(Decimal("1.234567890123456789"), "1.234567890123456789", "decimal")
    assert SimulationLedger._price(value) == value
    for text in ("1.250", "1e+1000"):
        answer = result.prices[0].model_copy(update={"price_text": text, "source_numeric_kind": "float"})
        with pytest.raises(ValueError):
            source_price(answer)
    with pytest.raises(ValueError):
        SimulationLedger._price(Price(Decimal("2"), "1", "integer"))


def test_retry_delay_and_query_bounds():
    assert [Simulation.retry_delay(i) for i in range(1, 7)] == [5, 15, 60, 300, 900, 900]
    assert SimulationReads.validate_query("positions", [("page", "1"), ("page_size", "50")])["page_size"] == 50
    for query in (
        [("page_size", "51")], [("page", "0")],
        [("sort", "invalid")], [("app_id", "spikescope"), ("app_id", "dip")],
    ):
        with pytest.raises(ValueError):
            SimulationReads.validate_query("positions", query)


def test_mark_read_never_prices_future_or_missing_exposure():
    body = {"remaining_quantity": "1", "mark_reference_date": "2026-11-25",
            "marked_value_usdt": "100", "gross_unrealized_pnl_usdt": "1",
            "net_unrealized_pnl_usdt": "0.9", "total_net_pnl_usdt": "0.9"}
    assert SimulationReads._row(body.copy(), "2026-11-24")["total_net_pnl_usdt"] is None
    assert SimulationReads._row(body.copy(), "2026-11-25")["price_state"] == "current"
    assert SimulationReads._row(body.copy(), "2026-11-26")["price_state"] == "stale"


def test_local_host_requires_exact_name_and_valid_port():
    for value in ("localhost", "127.0.0.1:8000", "testserver"):
        assert local_host(value)
    for value in ("localhost.evil", "127.0.0.1:bad", "127.0.0.1:0", "127.0.0.1:65536",
                  "localhost:80:evil", "user@localhost", "[::1]"):
        assert not local_host(value)


def test_control_permits_and_request_receipt_replay_conflict():
    c = sqlite3.connect(":memory:")
    c.row_factory = sqlite3.Row
    c.execute("CREATE TABLE sim_portfolio(mode TEXT, id TEXT, control_state TEXT, control_revision INTEGER, started_at TEXT, first_eligible_strategy_day TEXT)")
    c.execute("CREATE TABLE sim_command_receipt(mode TEXT,kind TEXT,request_key TEXT,payload_json TEXT,receipt_json TEXT)")
    sim = Simulation.__new__(Simulation)
    sim.store = SimpleNamespace(mode="demo")
    sim.phase = "ready"
    c.execute("INSERT INTO sim_portfolio VALUES('demo',?,'running',1,'2026-11-25T00:00:00Z','2026-11-25')", ("a" * 32,))
    assert all(sim._control(c)["permits"].values())
    c.execute("UPDATE sim_portfolio SET control_state='paused'")
    permits = sim._control(c)["permits"]
    assert permits == {"capture": False, "saved_buys": True, "exits": True, "valuation": True}
    sim.phase = "quiescing"
    assert not any(sim._control(c)["permits"].values())
    sim._save_receipt(c, "control", "key", {"command": "pause"}, {"accepted_revision": 2})
    assert sim._receipt(c, "control", "key", {"command": "pause"}) == {"accepted_revision": 2}
    with pytest.raises(ValueError, match="different inputs"):
        sim._receipt(c, "control", "key", {"command": "stop"})
    c.close()
