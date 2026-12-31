"""Completed trades are a separate rebuildable analytical projection."""

from datetime import date, datetime, timezone
from decimal import Decimal
import json

import duckdb
import pytest

from engine.db import Store
from engine.portfolio import SimulationLedger
from engine.portfolio_models import PlanInput, Reference, leg_key, IDENTITIES, SIDE_APPS
from engine.trade_history import CompletedTradeHistory, PARAMETERS, TABLES
from portfolio_fixtures import Clock, baselines, binding, plan, start


# Exact approved v1 -> v2 removals (including the four exact-value arrays).
REMOVED = {
    "gross_return_pct", "net_return_pct", "total_funding_usdt", "closed_quantity",
    "holding_days", "planned_buy_allocation_usdt", "unspent_allocation_usdt",
    "quote_currency", "source_root", "plan_id", "app_id", "mode", "venue",
    "market_type", "parameter_key", "schema_version", "shortlist_version",
    "activation_revision", "policy_version", "accounting_version", "buy_fill_ids",
    "exit_fill_id", "source_occurrence",
    "buy_prices_exact", "buy_quantities_exact", "buy_notionals_exact", "buy_fees_exact",
    *{name + "_exact" for name in (
        "planned_buy_allocation_usdt", "filled_buy_notional_usdt", "unspent_allocation_usdt",
        "sell_proceeds_usdt", "entry_fees_usdt", "exit_fees_usdt", "total_fees_usdt",
        "gross_realized_pnl_usdt", "net_realized_pnl_usdt", "total_funding_usdt",
        "effective_entry_price", "exit_price", "acquired_quantity", "closed_quantity",
        "gross_return_pct", "net_return_pct",
    )},
}
RETAINED_COMMON = {
    "trade_id", "portfolio_id", "basket_event_id", "symbol", "source_timeframe",
    "parameter_id", "methodology_version", "signal_date", "entry_date", "last_entry_date",
    "exit_date", "captured_at", "completed_at", "scheduled_buy_count", "filled_buy_count",
    "sealed_buy_count", "buy_dates", "entry_reference_phase", "entry_bar_open_at",
    "plan_json", "fills_json", "filled_buy_notional_usdt", "sell_proceeds_usdt",
    "entry_fees_usdt", "exit_fees_usdt", "total_fees_usdt", "gross_realized_pnl_usdt",
    "net_realized_pnl_usdt", "effective_entry_price", "exit_price", "acquired_quantity",
}


def attach(store):
    history = CompletedTradeHistory(store)
    store.simulation_trade_closed = history.notify
    history.sync_due()
    assert history.status()["state"] == "current", history.status()
    return history


def query(history, sql, args=None):
    with duckdb.connect(str(history.path), read_only=True) as db:
        return db.execute(sql, args or []).fetchall()


def complete(ledger, lot, *, price="16"):
    ledger.post_buy(leg_key(lot, "buy", 0), "10")
    ledger.post_buy(leg_key(lot, "buy", 1), "20")
    return ledger.reconcile_exit(lot, price)


def test_all_intraday_and_original_parameter_schemas_and_exact_completed_pnl(tmp_path):
    parameters = {
        "spikescope": dict(symbol="AAAUSDT", window_days=3, target_return_pct=10.5, forward_days=2),
        "low-volatility": dict(symbol="AAAUSDT", volatility_window_days=3,
                               minimum_prior_history_windows=4, percentile_threshold_pct=12.5,
                               forward_horizon_days=4),
        "dip": dict(symbol="AAAUSDT", analysis="intraday-drop", threshold_fraction=.05,
                    horizon_days=2, signal_mode=None, crossings_only=None),
    }
    for app in ("intraday-spike", "intraday-dip-spike-combined"):
        parameters[app] = dict(parameters["dip"], analysis=app)
    with Store("real", tmp_path / "runtime", Clock()) as store:
        ledger = SimulationLedger(store)
        history = attach(store)
        initial = baselines(tmp_path)
        for app, parameter in parameters.items():
            initial[app].update(parameters=[parameter], manifest_id="original-publication")
        ledger.initialize(datetime(2026, 11, 24, 12, tzinfo=timezone.utc), initial)
        for app, parameter in parameters.items():
            p = PlanInput(app_id=app, methodology_version="fixture-v1", parameter=parameter,
                          source_occurrence={"event_id": "same-event-across-apps"},
                          source=binding(tmp_path, app),
                          signal_reference_date=date(2026, 11, 24),
                          buys=(Reference(reference_date=date(2026, 11, 24), phase="close"),),
                          exit=Reference(reference_date=date(2026, 11, 28), phase="close"),
                          provenance={"manifest_id": "original-publication", "activation_revision": 7})
            lot = ledger.create_plan(p)["lot_id"]
            ledger.post_buy(leg_key(lot, "buy", 0), "10")
            assert query(history, f"SELECT count(*) FROM {TABLES[app]}") == [(0,)]
            ledger.reconcile_exit(lot, "12")
        crash = ledger.create_plan(plan(tmp_path))["lot_id"]
        complete(ledger, crash)
        assert history.status()["pending_lots"] == 6
        history.sync_due()
        assert history.status()["state"] == "current", history.status()
        with duckdb.connect(str(history.path), read_only=True) as db:
            assert db.execute("SELECT count(*),count(DISTINCT trade_id) FROM all_completed_trades").fetchone() == (6, 6)
            for app, table in TABLES.items():
                if app in SIDE_APPS:
                    assert db.execute(f"SELECT count(*) FROM {table}").fetchone() == (0,)
                    assert {"position_side","filled_entry_notional_usdt","exit_notional_usdt"} <= {r[0] for r in db.execute(f"DESCRIBE {table}").fetchall()}
                    continue
                columns = {r[0] for r in db.execute(f"DESCRIBE {table}").fetchall()}
                assert set(IDENTITIES[app].model_fields) - {"schema_version"} <= columns
                assert columns == RETAINED_COMMON | set(PARAMETERS[app])
                assert not columns & REMOVED
                assert not any(name.endswith("_exact") for name in columns)
                actual = db.execute(f"SELECT net_realized_pnl_usdt, gross_realized_pnl_usdt, "
                                    f"total_fees_usdt, filled_buy_count FROM {table}").fetchone()
                if app == "crash-twap":
                    assert actual == (Decimal("19.78"), Decimal("20"), Decimal(".22"), 2)
                    assert db.execute(f"SELECT acquired_quantity,exit_price,open_entry_split_days,altcoins "
                                      f"FROM {table}").fetchone() == (7.5, 16.0, 2, ["AAAUSDT", "BBBUSDT", "CCCUSDT", "DDDUSDT"])
                    fills = json.loads(db.execute(f"SELECT fills_json FROM {table}").fetchone()[0])
                    assert [fill["execution_price"] for fill in fills if fill["side"] == "buy"] == ["10", "20"]
                else:
                    assert actual == (Decimal("19.78"), Decimal("20"), Decimal(".22"), 1)
                    normalized = IDENTITIES[app].model_validate(parameters[app]).model_dump()
                    assert db.execute(f"SELECT {', '.join(PARAMETERS[app])} FROM {table}").fetchone() == tuple(
                        normalized[key] for key in PARAMETERS[app]
                    )
            assert db.execute("SELECT window_days, threshold_fraction FROM all_completed_trades WHERE app_id='dip'").fetchone() == (None, .05)
            assert db.execute("SELECT 100 * net_realized_pnl_usdt / (filled_buy_notional_usdt + entry_fees_usdt) "
                              "FROM crash_twap_trades").fetchone()[0] == pytest.approx(19.78 / 100.1 * 100)
        # Retry, duplicate delivery and startup reconciliation cannot add rows.
        history.notify(crash)
        history.sync_due()
        assert query(history, "SELECT count(*) FROM all_completed_trades") == [(6,)]
    with Store("real", tmp_path / "runtime", Clock()) as store:
        history = attach(store)
        assert query(history, "SELECT count(*) FROM all_completed_trades") == [(6,)]
    with Store("demo", tmp_path / "runtime", Clock()) as store:
        demo = attach(store)
        assert demo.path != history.path
        assert query(demo, "SELECT count(*) FROM all_completed_trades") == [(0,)]


def test_only_committed_closed_lots_export_and_failed_sync_recovers(tmp_path, monkeypatch):
    root = tmp_path / "runtime"
    with Store("demo", root, Clock()) as store:
        ledger = SimulationLedger(store)
        history = attach(store)
        start(ledger, tmp_path)
        lot = ledger.create_plan(plan(tmp_path))["lot_id"]
        with pytest.raises(RuntimeError, match="rollback"):
            with ledger.atomic():
                complete(ledger, lot)
                raise RuntimeError("rollback")
        history.sync_due()
        assert history.status()["pending_lots"] == 0
        assert query(history, "SELECT count(*) FROM all_completed_trades") == [(0,)]
        no_exposure = ledger.create_plan(plan(tmp_path, occurrence="unfilled"))["lot_id"]
        ledger.reconcile_exit(no_exposure, "16")
        history.sync_due()
        assert query(history, "SELECT count(*) FROM all_completed_trades") == [(0,)]
        # Simulate a file locked by another process; the SQLite commit survives.
        sync = history._sync
        monkeypatch.setattr(history, "_sync", lambda *args: (_ for _ in ()).throw(OSError("locked")))
        complete(ledger, lot)
        history.sync_due()
        assert ledger.totals(lot)["position_state"] == "closed"
        assert history.status()["state"] == "retrying"
        assert history.status()["pending_lots"] == 1
        assert query(history, "SELECT count(*) FROM all_completed_trades") == [(0,)]
        monkeypatch.setattr(history, "_sync", sync)
        history._retry_at = 0
        history.sync_due()
        assert query(history, "SELECT trade_id FROM all_completed_trades") == [(lot,)]
        # A missed closure notification (e.g. process interruption after commit).
        store.simulation_trade_closed = None
        another = ledger.create_plan(plan(tmp_path, occurrence="missed"))["lot_id"]
        complete(ledger, another)
        assert query(history, "SELECT count(*) FROM all_completed_trades") == [(1,)]
    with Store("demo", root, Clock()) as store:
        rebuilt = attach(store)
        assert query(rebuilt, "SELECT trade_id FROM all_completed_trades ORDER BY trade_id") == [(i,) for i in sorted([lot, another])]
        rebuilt.path.unlink()
        rebuilt.sync_due()
        assert query(rebuilt, "SELECT count(*) FROM all_completed_trades") == [(2,)]


def test_v1_upgrade_preserves_completed_rows_and_retries_transactionally(tmp_path, monkeypatch):
    root = tmp_path / "runtime"
    with Store("real", root, Clock()) as store:
        ledger = SimulationLedger(store)
        history = attach(store)
        start(ledger, tmp_path)
        lot = ledger.create_plan(plan(tmp_path))["lot_id"]
        complete(ledger, lot)
        history.sync_due()
        original = query(history, "SELECT * FROM crash_twap_trades")
        # Recreate the old schema's column names with a version-1 metadata
        # record and a populated trade. Migration must retain every uncut
        # field, not just create empty new-format tables.
        with duckdb.connect(str(history.path)) as db:
            db.execute("DROP VIEW all_completed_trades")
            for app, table in TABLES.items():
                for column in sorted(REMOVED):
                    db.execute(f"ALTER TABLE {table} ADD COLUMN {column} VARCHAR")
                db.execute(f"UPDATE {table} SET app_id=?", [app])
            db.execute("CREATE TABLE low_volume_trades AS SELECT trade_id FROM crash_twap_trades")
            db.execute("UPDATE _trade_history_metadata SET schema_version=1")
            db.execute("CREATE VIEW all_completed_trades AS " +
                       " UNION ALL BY NAME ".join(f"SELECT * FROM {table}" for table in TABLES.values()))
        assert query(history, "SELECT count(*) FROM crash_twap_trades") == [(1,)]
        upgraded = CompletedTradeHistory(store)
        real_write = upgraded._write_batch
        monkeypatch.setattr(upgraded, "_write_batch",
                            lambda *args: (_ for _ in ()).throw(OSError("injected upgrade failure")))
        upgraded.sync_due()
        assert upgraded.status()["state"] == "retrying"
        # The failed DuckDB transaction must leave the old schema and row
        # intact; the authoritative SQLite ledger was never changed.
        assert query(upgraded, "SELECT schema_version FROM _trade_history_metadata") == [(1,)]
        assert query(upgraded, "SELECT trade_id FROM crash_twap_trades") == [(lot,)]
        assert query(upgraded, "SELECT trade_id FROM low_volume_trades") == [(lot,)]
        assert query(upgraded, "SELECT count(*) FROM information_schema.columns "
                               "WHERE table_name='crash_twap_trades' AND column_name='net_return_pct'") == [(1,)]
        monkeypatch.setattr(upgraded, "_write_batch", real_write)
        upgraded._retry_at = 0
        upgraded.sync_due()
        assert upgraded.status()["state"] == "current", upgraded.status()
        assert query(upgraded, "SELECT schema_version FROM _trade_history_metadata") == [(5,)]
        assert query(upgraded, "SELECT * FROM crash_twap_trades") == original
        assert query(upgraded, "SELECT count(*) FROM information_schema.tables WHERE table_name='low_volume_trades'") == [(0,)]
        for app, table in TABLES.items():
            expected=RETAINED_COMMON | set(PARAMETERS[app])
            if app in SIDE_APPS:
                expected=(expected-{"app_id"}) | {"position_side","filled_entry_notional_usdt","exit_notional_usdt"}
            assert {row[0] for row in query(upgraded, f"DESCRIBE {table}")} == expected
        assert query(upgraded, "SELECT app_id,trade_id FROM all_completed_trades") == [("crash-twap", lot)]
