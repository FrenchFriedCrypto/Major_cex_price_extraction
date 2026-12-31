"""I09 direct read/filter/export decisions; no server or worker."""

import csv
from contextlib import contextmanager
from datetime import datetime, timezone
from decimal import Decimal
import io
import json
from pathlib import Path
import shutil
import sqlite3
from types import SimpleNamespace
from uuid import uuid4

import pytest

from engine import portfolio_exports
from engine.db import Store
from engine.portfolio_exports import export_payload, export_response
from engine.portfolio import SimulationLedger
from engine.portfolio_models import leg_key
from engine.simulation import SimulationConflict
from engine.simulation_reads import DecimalSum, ExportLimit, SimulationReads
from portfolio_fixtures import Clock, plan, start


OWNED = Path(__file__).resolve().parent / "i09_runtime"


def owned(request):
    root = OWNED / uuid4().hex
    root.mkdir(parents=True)
    def cleanup():
        assert root.resolve().is_relative_to(OWNED.resolve())
        shutil.rmtree(root)
    request.addfinalizer(cleanup)
    return root


def rows_db():
    c = sqlite3.connect(":memory:")
    c.row_factory = sqlite3.Row
    c.create_aggregate("decimal_sum", 1, DecimalSum)
    c.create_collation("DECIMAL", lambda a, b: (Decimal(a) > Decimal(b)) - (Decimal(a) < Decimal(b)))
    c.executescript("""
        CREATE TABLE sim_read_lot(lot_id TEXT,app_id TEXT,symbol TEXT,market_type TEXT,
            basket_id TEXT,signal_date TEXT,position_state TEXT,mark_date TEXT,
            evaluation_state TEXT,next_due TEXT,net_pnl_total TEXT,body TEXT);
        CREATE TABLE sim_leg(id TEXT,lot_id TEXT,side TEXT,sequence INTEGER,
            reference_date TEXT,reference_json TEXT,status TEXT);
        CREATE TABLE sim_work(leg_id TEXT,state TEXT,reason TEXT,due_at TEXT,next_due_at TEXT);
    """)
    def add(index, *, position, remaining, mark, gross_real, net_real, gross_open,
            net_open, fee_buy, fee_sell, funding, net_total):
        values = dict(
            lot_id=str(index) * 64, basket_event_id=str(index) * 64,
            app_id="spikescope", symbol=f"COIN{index}USDT", market_type="perpetual",
            signal_reference_date="2026-11-25", position_state=position,
            remaining_quantity=remaining, mark_reference_date=mark,
            planned_buy_allocation_usdt="100", pending_buy_allocation_usdt="0",
            sealed_unspent_allocation_usdt="0", unspent_allocation_usdt="0",
            filled_buy_notional_usdt="100", buy_notional_funding_usdt="100",
            fee_funding_usdt=funding, total_funding_usdt=str(Decimal("100") + Decimal(funding)),
            sell_proceeds_usdt="120" if position == "closed" else "0",
            gross_realized_pnl_usdt=gross_real, net_realized_pnl_usdt=net_real,
            entry_fees_usdt=fee_buy, exit_fees_usdt=fee_sell,
            remaining_buy_cost_usdt="0" if position == "closed" else "100",
            realized_buy_cost_usdt="100" if position == "closed" else "0",
            realized_entry_fees_usdt=fee_buy if position == "closed" else "0",
            remaining_entry_fees_usdt="0" if position == "closed" else fee_buy,
            marked_value_usdt="120" if mark else None,
            gross_unrealized_pnl_usdt=gross_open, net_unrealized_pnl_usdt=net_open,
            total_net_pnl_usdt=net_total, evaluation_state="success" if mark else "missing",
            parameter_summary="window_days=2", next_due=None,
        )
        c.execute("INSERT INTO sim_read_lot VALUES(?,?,?,?,?,?,?,?,?,?,?,?)", (
            values["lot_id"], values["app_id"], values["symbol"], values["market_type"],
            values["basket_event_id"], values["signal_reference_date"], position,
            mark, values["evaluation_state"], None, net_total, json.dumps(values),
        ))
    add(1, position="closed", remaining="0", mark=None, gross_real="20",
        net_real="19.78", gross_open="0", net_open="0", fee_buy="0.1",
        fee_sell="0.12", funding="0.22", net_total="19.78")
    add(2, position="open", remaining="10", mark="2026-11-25", gross_real="0",
        net_real="0", gross_open="20", net_open="19.9", fee_buy="0.1",
        fee_sell="0", funding="0.1", net_total="19.9")
    add(3, position="open", remaining="10", mark=None, gross_real="0",
        net_real="0", gross_open=None, net_open=None, fee_buy="0.1",
        fee_sell="0", funding="0.1", net_total=None)
    return c


def test_grouped_overview_matches_positions_and_attribution():
    c = rows_db()
    try:
        c.execute("UPDATE sim_read_lot SET app_id='dip' WHERE symbol='COIN3USDT'")
        reads = object.__new__(SimulationReads)
        whole = reads._positions(c, {}, '2026-11-25', True)
        assert whole['summary'] == reads._positions(c, {}, '2026-11-25', False)['summary']
        assert len(whole['app_attribution']) == 2
        for app in whole['app_attribution']:
            assert {k: v for k, v in app.items() if k != 'app_id'} == reads._positions(
                c, {'app_id': app['app_id']}, '2026-11-25', False)['summary']
        empty = reads._positions(c, {'app_id': 'crash-twap'}, '2026-11-25', True)
        assert empty['app_attribution'] == []
        assert empty['summary']['lot_count'] == empty['summary']['closed_lot_count'] == 0
    finally:
        c.close()


def test_filtered_exact_totals_coverage_decimal_order_and_page_clamp():
    c = rows_db()
    try:
        reads = object.__new__(SimulationReads)
        result = reads._positions(c, {"sort": "net_pnl_desc", "page_size": 1},
                                  "2026-11-25", False)
        summary = result["summary"]
        assert summary["basket_event_count"] == 3
        assert summary["captured_lot_count"] == 3
        assert (summary["open_exposure_lot_count"], summary["closed_lot_count"]) == (2, 1)
        assert summary["executed_fees_usdt"] == "0.42"
        assert summary["total_funding_usdt"] == "300.42"
        assert summary["price_coverage_ratio"] == "0.5"
        assert summary["marked_value_usdt"] is None
        assert summary["total_net_pnl_usdt"] is None
        assert summary["partial_net_pnl_usdt"] == "39.58"
        assert result["rows"][0]["lot_id"] == "2" * 64
        last = reads._positions(c, {"sort": "net_pnl_desc", "page_size": 1,
                                    "page": 99}, "2026-11-25", False)
        assert last["pagination"]["page"] == 3
        assert last["rows"][0]["lot_id"] == "3" * 64
        closed = reads._positions(c, {"position_state": "closed"}, "2026-11-25", False)
        assert closed["summary"]["total_net_pnl_usdt"] == "19.78"
        assert closed["summary"]["price_coverage_ratio"] is None
    finally:
        c.close()


def test_disposable_lot_projection_and_one_time_upgrade(request):
    base = owned(request)
    with Store("demo", base / "runtime", Clock()) as store:
        ledger = SimulationLedger(store)
        reads = SimulationReads(SimpleNamespace(store=store, ledger=ledger))
        start(ledger, base)
        lot = ledger.create_plan(plan(base, count=3))["lot_id"]
        ledger.post_buy(leg_key(lot, "buy", 0), "10")
        with store.connection() as c:
            body = json.loads(c.execute("SELECT body FROM sim_read_lot WHERE lot_id=?",
                                        (lot,)).fetchone()[0])
            before = c.execute("SELECT state_revision FROM sim_state").fetchone()[0]
        assert body["entry_progress"] == dict(scheduled_buy_count=3,
                                               filled_buy_count=1,
                                               pending_buy_count=2,
                                               sealed_buy_count=0)
        assert body["pending_buy_allocation_usdt"] == "66.666666666666666667"
        assert body["sealed_unspent_allocation_usdt"] == "0"
        assert body["plan_id"] and body["policy_ref"]["policy_version"] == "sim-policy.v1"
        with store.connection(True) as c:
            body.pop("entry_progress")
            c.execute("UPDATE sim_read_lot SET body=? WHERE lot_id=?",
                      (json.dumps(body), lot))
        assert reads.rebuild_missing_read_fields() == 1
        with store.connection() as c:
            repaired = json.loads(c.execute("SELECT body FROM sim_read_lot WHERE lot_id=?",
                                            (lot,)).fetchone()[0])
            assert repaired["entry_progress"]["pending_buy_count"] == 2
            assert c.execute("SELECT state_revision FROM sim_state").fetchone()[0] == before + 1
        assert reads.rebuild_missing_read_fields() == 0


def test_query_validation_and_export_page_rejection():
    valid = SimulationReads.validate_query("positions", [("symbol", " coin2usdt "),
                                                       ("page", "2"), ("page_size", "50")])
    assert valid["symbol"] == "COIN2USDT" and valid["page"] == 2
    for view, pairs in (
        ("positions", [("page", "0")]),
        ("positions", [("page_size", "51")]),
        ("positions", [("from", "2026-11-31")]),
        ("positions", [("from", "2026-11-26"), ("to", "2026-11-25")]),
        ("positions", [("symbol", "A"), ("symbol", "B")]),
        ("positions", [("sort", "not_a_sort")]),
        ("export_positions", [("page", "1")]),
        ("export_activity", [("page_size", "20")]),
        ("settings", [("app_id", "dip")]),
    ):
        with pytest.raises(ValueError):
            SimulationReads.validate_query(view, pairs)
    extensions = SimulationReads.extensions()
    assert [item["extension_id"] for item in extensions] == [
        "C8-EXT01", "C8-EXT02", "C8-EXT03", "C8-EXT04",
    ]
    assert extensions[0]["label"] == "Daily market data updater"
    assert extensions[0]["status"] == "disabled"
    assert all(item["available"] is False and
               item["required_for_local_simulation"] is False for item in extensions)


def test_activity_processed_and_reference_dates_and_applied_timeout():
    c = sqlite3.connect(":memory:")
    c.row_factory = sqlite3.Row
    c.executescript("""
        CREATE TABLE sim_activity(id TEXT,origin TEXT,kind TEXT,app_id TEXT,lot_id TEXT,
          basket_id TEXT,symbol TEXT,attempt_id TEXT,processed_at TEXT,reference_date TEXT,body TEXT,
          message_code INTEGER,reason_code INTEGER);
        CREATE TABLE sim_activity_text(code INTEGER PRIMARY KEY,text TEXT NOT NULL UNIQUE);
        INSERT INTO sim_activity_text VALUES(1,'Original exit filled'),(2,'Reference available');
        CREATE TABLE sim_attempt(id TEXT,operational_revision INTEGER,timeout_seconds INTEGER);
        INSERT INTO sim_attempt VALUES('attempt',4,90);
        INSERT INTO sim_activity VALUES('a','one','control',NULL,NULL,NULL,NULL,NULL,
          '2026-12-07T00:00:00Z',NULL,'{"message":"Paused"}',NULL,NULL);
        INSERT INTO sim_activity VALUES('b','two','fill','dip','lot','basket','TESTUSDT','attempt',
          '2026-12-07T00:01:00Z','2026-12-06',
          '{"reference_precision":"date"}',1,2);
    """)
    try:
        processed = SimulationReads._activity(c, {"from": "2026-12-07",
                                                  "to": "2026-12-07"})
        assert processed["pagination"]["total_matching"] == 2
        assert processed["rows"][0]["activity_id"] == "b"
        assert processed["rows"][0]["calculation_timeout_seconds"] == 90
        assert processed["rows"][0]["reference_precision"] == "date"
        reference = SimulationReads._activity(c, {"date_basis": "reference",
                                                  "from": "2026-12-06",
                                                  "to": "2026-12-06"})
        assert reference["pagination"]["total_matching"] == 1
        assert reference["rows"][0]["message"] == "Original exit filled"
        assert reference["rows"][0]["reason"] == "Reference available"
        assert json.loads(reference["rows"][0]["body"]) == {
            "message": "Original exit filled", "reason": "Reference available",
            "reference_precision": "date",
        }
        assert processed["rows"][1]["message"] == "Paused"
    finally:
        c.close()


def test_revision_token_changes_at_day_and_rejects_stale_read_without_write():
    c = sqlite3.connect(":memory:")
    c.row_factory = sqlite3.Row
    c.executescript("CREATE TABLE sim_state(state_revision INTEGER); INSERT INTO sim_state VALUES(7); "
                    "CREATE TABLE sim_attempt(request_json TEXT,state TEXT);")
    class Store:
        mode = "demo"

        @contextmanager
        def connection(self):
            try:
                yield c
            finally:
                c.rollback()

    class Simulation:
        store = Store()
        runtime_session_id = "session-a"
        runtime_revision = 0
        phase = "ready"
        assessment = datetime(2026, 11, 26, 0, 0, tzinfo=timezone.utc)

        def now(self):
            return self.assessment.isoformat()

        def _control(self, _):
            return dict(portfolio_id=None, state="not_started", runtime_phase="ready")

        def _capacity(self, _):
            return 0

    sim = Simulation()
    reads = object.__new__(SimulationReads)
    reads.sim = sim
    first = reads.read("revision")
    assert first["expected_completed_candle_date"] == "2026-11-25"
    assert c.total_changes == 1  # The fixture's initial sim_state insert only.
    sim.assessment = datetime(2026, 11, 27, 0, 0, tzinfo=timezone.utc)
    second = reads.read("revision")
    assert second["read_token"] != first["read_token"]
    with pytest.raises(SimulationConflict, match="Portfolio changed"):
        reads.read("revision", {"expected_read_token": first["read_token"]})
    assert c.total_changes == 1
    c.close()


def snapshot(rows, entity="positions"):
    return dict(read_schema_version=1, mode="demo", simulation_label="Simulation",
                portfolio_id="a" * 32, state_revision=4, read_token="b" * 64,
                assessment_at="2026-11-26T00:00:00Z",
                expected_completed_candle_date="2026-11-25",
                filters={"sort": "net_pnl_desc", "expected_read_token": "b" * 64},
                data=dict(rows=rows, pagination=dict(total_matching=len(rows)),
                          summary=dict(total_net_pnl_usdt=None,
                                       price_coverage_ratio="0.5"),
                          settings_snapshot=dict(fixed_policy=dict(policy_version="sim-policy.v1"),
                                                 operational=dict(operational_revision=2))))


def test_lossless_json_csv_metadata_formula_escaping_and_limits(monkeypatch):
    empty_csv, metadata = export_payload(snapshot([]), "positions", "csv")
    empty = list(csv.reader(io.StringIO(empty_csv.decode("utf-8"))))
    assert len(empty) == 2 and empty[1][0] == "metadata"
    assert metadata["row_count"] == 0 and metadata["total_matching"] == 0
    row = dict(lot_id="c" * 64, app_id="dip", symbol="TESTUSDT",
               net_realized_pnl_usdt="-0.000000000000000001",
               total_net_pnl_usdt=None, source={"note": "=SUM(1,2)\r\nΔ"})
    model = snapshot([row])
    json_bytes, _ = export_payload(model, "positions", "json")
    parsed = json.loads(json_bytes)
    assert parsed["rows"][0]["net_realized_pnl_usdt"] == row["net_realized_pnl_usdt"]
    assert parsed["rows"][0]["total_net_pnl_usdt"] is None
    assert parsed["metadata"]["filters"] == {"sort": "net_pnl_desc"}
    csv_bytes, meta = export_payload(model, "positions", "csv")
    table = list(csv.reader(io.StringIO(csv_bytes.decode("utf-8"))))
    assert table[2][table[0].index("net_realized_pnl_usdt")].startswith("'-")
    assert "Δ" in table[2][table[0].index("source_json")]
    assert export_response(csv_bytes, meta, "positions", "csv").headers["X-Export-Truncated"] == "false"
    assert portfolio_exports._cell("=SUM(1,2)") == "'=SUM(1,2)"
    assert portfolio_exports._cell("\tformula") == "'\tformula"
    assert portfolio_exports._cell("@formula") == "'@formula"
    full, count_meta = export_payload(snapshot([{}] * 10_000), "positions", "json")
    assert full and count_meta["row_count"] == 10_000
    with pytest.raises(ExportLimit):
        export_payload(snapshot([{}] * 10_001), "positions", "json")
    exact = len(portfolio_exports._json_bytes({"text": "Δ"}, 1))
    monkeypatch.setattr(portfolio_exports, "BYTE_LIMIT", exact)
    assert portfolio_exports._json_bytes({"text": "Δ"}, 1)
    monkeypatch.setattr(portfolio_exports, "BYTE_LIMIT", exact - 1)
    with pytest.raises(ExportLimit):
        portfolio_exports._json_bytes({"text": "Δ"}, 1)
    monkeypatch.setattr(portfolio_exports, "BYTE_LIMIT", 100)
    with pytest.raises(ExportLimit, match="UTF-8 bytes"):
        export_payload(model, "positions", "json")
    with pytest.raises(ExportLimit, match="UTF-8 bytes"):
        export_payload(model, "positions", "csv")
