"""Mode-isolated, rebuildable DuckDB projection of committed closed lots.

SQLite remains the only financial authority. No candle reads or recalculation
of execution prices is performed here, and an unavailable analytics file must
never roll back a successfully committed simulation trade.
"""

from collections import defaultdict
import json
import logging
import threading
import time

import duckdb

from .contracts import digest
from .portfolio_accounting import lot_totals
from .portfolio_models import IDENTITIES, COMBINED_APPS, SIDE_APPS
from .study_contracts import STUDY_APPS


TABLES = {app: app.replace("-", "_") + "_trades" for app in IDENTITIES}
PARAMETERS = {
    "spikescope": {
        "window_days": "BIGINT", "target_return_pct": "DOUBLE", "forward_days": "BIGINT",
    },
    "low-volatility": {
        "volatility_window_days": "BIGINT", "minimum_prior_history_windows": "BIGINT",
        "percentile_threshold_pct": "DOUBLE", "forward_horizon_days": "BIGINT",
    },
    "dip": {
        "analysis": "VARCHAR", "threshold_fraction": "DOUBLE", "horizon_days": "BIGINT",
        "signal_mode": "VARCHAR", "crossings_only": "BOOLEAN",
    },
    "crash-twap": {
        "benchmark_symbol": "VARCHAR", "crash_window_days": "BIGINT", "crash_threshold": "DOUBLE",
        "crash_day_volume_top_n": "BIGINT", "retest_window_days": "BIGINT",
        "post_signal_candidate_window_days": "BIGINT", "open_entry_delay_days": "BIGINT",
        "open_entry_split_days": "BIGINT", "retest_tolerance": "DOUBLE",
        "breadth_threshold": "DOUBLE", "forward_window_days": "BIGINT",
        "altcoins": "VARCHAR[]", "exclude_symbols": "VARCHAR[]",
        "allow_overlapping_events": "BOOLEAN", "fill_missing_prices": "BOOLEAN",
        "return_mode": "VARCHAR", "basket_notional": "DOUBLE",
        "include_activation_date_in_open_entry": "BOOLEAN",
    },
}

for app in COMBINED_APPS:
    PARAMETERS[app] = {
        "app_id":"VARCHAR","benchmark_symbol":"VARCHAR","altcoins":"VARCHAR[]","replay_start_date":"DATE",
        "event_window_days":"BIGINT","threshold":"DOUBLE","volume_top_n":"BIGINT",
        "retest_window_days":"BIGINT","retest_tolerance":"DOUBLE","breadth_threshold":"DOUBLE",
        "admission_days":"BIGINT","entry_delay_days":"BIGINT","entry_split_days":"BIGINT","horizon_days":"BIGINT",
        "allow_overlapping_events":"BOOLEAN",
    }

for app in ("intraday-spike", "intraday-dip-spike-combined"):
    PARAMETERS[app] = dict(PARAMETERS["dip"])

for app in STUDY_APPS:
    PARAMETERS[app] = {"app_id": "VARCHAR", "settings": "JSON"}

# Posted money uses the ledger's 18-place scale. Original exact execution
# evidence remains in SQLite and the retained plan/fill JSON.
MONEY_FIELDS = (
    "filled_buy_notional_usdt", "sell_proceeds_usdt", "entry_fees_usdt",
    "exit_fees_usdt", "total_fees_usdt", "gross_realized_pnl_usdt", "net_realized_pnl_usdt",
)
OTHER_NUMERIC = (
    "effective_entry_price", "exit_price", "acquired_quantity",
)
COMMON = {
    "trade_id": "VARCHAR PRIMARY KEY", "portfolio_id": "VARCHAR",
    "basket_event_id": "VARCHAR", "symbol": "VARCHAR", "source_timeframe": "VARCHAR",
    "parameter_id": "VARCHAR", "methodology_version": "VARCHAR",
    "signal_date": "DATE", "entry_date": "DATE", "last_entry_date": "DATE", "exit_date": "DATE",
    "captured_at": "TIMESTAMPTZ", "completed_at": "TIMESTAMPTZ",
    "scheduled_buy_count": "BIGINT", "filled_buy_count": "BIGINT", "sealed_buy_count": "BIGINT",
    "buy_dates": "DATE[]",
    "entry_reference_phase": "VARCHAR", "entry_bar_open_at": "TIMESTAMPTZ",
    "plan_json": "JSON", "fills_json": "JSON",
    **{field: "DECIMAL(38,18)" for field in MONEY_FIELDS},
    **{field: "DOUBLE" for field in OTHER_NUMERIC},
}
SCHEMA_VERSION = 5
RETRY_SECONDS = 30
BATCH_SIZE = 250


def history_columns(app):
    columns=COMMON | PARAMETERS[app]
    if app in SIDE_APPS:
        columns={k:v for k,v in columns.items() if k!="app_id"}
        columns.update(position_side="VARCHAR",filled_entry_notional_usdt="DECIMAL(38,18)",exit_notional_usdt="DECIMAL(38,18)")
    return columns


def _json(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


def _record(c, lot):
    plan = json.loads(lot["plan_json"])
    app = lot["app_id"]
    parameter = IDENTITIES[app].model_validate(plan["parameter"])
    fields = parameter.model_dump(mode="json")
    # Fail visibly rather than inadvertently hiding a newly introduced identity
    # field in JSON only.
    if set(fields) - {"symbol", "schema_version", "parameter_id", "methodology_version", "source_timeframe"} != set(PARAMETERS[app]):
        raise ValueError(f"Trade history parameter schema needs updating for {app}")
    legs = c.execute(
        "SELECT g.side,g.role,g.status,f.body fill_json FROM sim_leg g "
        "LEFT JOIN sim_fill f ON f.leg_id=g.id WHERE g.lot_id=? "
        "ORDER BY g.role,g.sequence", (lot["id"],),
    ).fetchall()
    fills = [json.loads(leg["fill_json"]) for leg in legs if leg["fill_json"] is not None]
    side=plan.get("position_side","long")
    buys=[fill for fill in fills if fill["side"]==("buy" if side=="long" else "sell")]
    sells=[fill for fill in fills if fill["side"]==("sell" if side=="long" else "buy")]
    totals=lot_totals(fills,position_side=side)
    if not buys or len(sells) != 1 or totals["position_state"] != "closed":
        raise ValueError("Completed trade is missing its committed buy or sell fills")
    saved = json.loads(lot["projection_json"])
    if any(saved.get(key) != value for key, value in totals.items()):
        raise ValueError("Completed trade totals disagree with the saved SQLite projection")
    sell = sells[0]
    source = plan["source"]
    first, last = (buy["reference"]["reference_date"] for buy in (buys[0], buys[-1]))
    exit_day = sell["reference"]["reference_date"]
    row = dict(
        trade_id=lot["id"], portfolio_id=lot["portfolio_id"],
        basket_event_id=lot["basket_id"], symbol=source["symbol"],
        source_timeframe=source["source_timeframe"],
        parameter_id=fields.get("parameter_id") or digest(["sim-parameter-v1", app, parameter.key]),
        methodology_version=plan["methodology_version"],
        signal_date=lot["signal_reference_date"], entry_date=first, last_entry_date=last,
        exit_date=exit_day,
        captured_at=lot["created_at"], completed_at=sell["processed_at"],
        scheduled_buy_count=sum(leg["role"] == "entry" for leg in legs),
        filled_buy_count=len(buys),
        sealed_buy_count=sum(leg["status"] == "unfilled_at_exit" for leg in legs),
        buy_dates=[buy["reference"]["reference_date"] for buy in buys],
        entry_reference_phase=buys[0]["reference"]["phase"],
        entry_bar_open_at=buys[0]["reference"]["bar_open_at"],
        plan_json=lot["plan_json"],
        fills_json=_json(fills),
    )
    totals["exit_price"] = sell["execution_price"]
    totals["total_fees_usdt"] = totals["fee_funding_usdt"]
    for key in MONEY_FIELDS + OTHER_NUMERIC:
        row[key] = totals[key]
    row.update({key: fields[key] for key in PARAMETERS[app] if key!="app_id"})
    if app in STUDY_APPS:
        row['settings'] = _json(fields['settings'])
    if app in SIDE_APPS:
        row["position_side"]=side
        row["filled_entry_notional_usdt"]=totals["filled_buy_notional_usdt"]
        row["exit_notional_usdt"]=totals["sell_proceeds_usdt"]
    return row


class CompletedTradeHistory:
    """Synchronize committed closures immediately and recover missed writes.

    Startup is a transactional reconciliation from authoritative SQLite rows.
    Subsequent syncs touch only newly closed lot IDs, queued after SQLite
    commit. Restart or a missing output file rebuilds the entire projection.
    A reader holding a foreign DuckDB lock merely delays synchronization.
    """

    def __init__(self, store):
        self.store = store
        self.path = store.root / store.mode / "simulation_trade_history.duckdb"
        self._pending = set()
        self._full = True
        self._lock = threading.Lock()
        self._sync_lock = threading.Lock()
        self._retry_at = 0.0
        self._error = None
        self._last_sync = None

    def notify(self, lot_id):
        with self._lock:
            self._pending.add(lot_id)

    def status(self):
        with self._lock:
            return dict(path=str(self.path), state="retrying" if self._error else
                        "pending" if self._full or self._pending else "current",
                        pending_lots=len(self._pending), last_sync_at=self._last_sync,
                        error=self._error)

    def sync_due(self):
        # Called by the owner after ingestion and on its normal scheduler loop.
        # This is deliberately outside the SQLite writer transaction.
        with self._sync_lock:
            with self._lock:
                full = self._full or not self.path.is_file()
                pending = set(self._pending)
                if (not full and not pending) or time.monotonic() < self._retry_at:
                    return
            try:
                self._sync(full, pending)
            except Exception as exc:
                logging.exception("Completed trade history sync will retry (%s)", self.store.mode)
                with self._lock:
                    self._full = full
                    self._error = str(exc)[:1000]
                    self._retry_at = time.monotonic() + RETRY_SECONDS
                return
            with self._lock:
                self._pending.difference_update(pending)
                self._full = False
                self._retry_at = 0.0
                self._error = None
                self._last_sync = self.store.clock().isoformat()

    def _schema(self, db):
        db.execute("CREATE TABLE IF NOT EXISTS _trade_history_metadata(mode VARCHAR PRIMARY KEY, schema_version INTEGER)")
        metadata = db.execute("SELECT mode,schema_version FROM _trade_history_metadata").fetchall()
        upgrade = metadata in ([(self.store.mode, 1)],[(self.store.mode, 2)],[(self.store.mode, 3)],[(self.store.mode, 4)])
        if metadata and metadata != [(self.store.mode, SCHEMA_VERSION)] and not upgrade:
            raise ValueError("Completed trade history database mode or schema version mismatch")
        if not metadata:
            db.execute("INSERT INTO _trade_history_metadata VALUES (?, ?)", [self.store.mode, SCHEMA_VERSION])
        if upgrade:
            # Completed trades are derived from SQLite. Replace the
            # application-owned tables and their view, in the same transaction
            # as the full reconstruction of all committed closed lots.
            db.execute("DROP VIEW IF EXISTS all_completed_trades")
            db.execute("DROP TABLE IF EXISTS low_volume_trades")
            for table in TABLES.values():
                db.execute(f"DROP TABLE IF EXISTS {table}")
            db.execute("UPDATE _trade_history_metadata SET schema_version=?", [SCHEMA_VERSION])
        for app, table in TABLES.items():
            columns = history_columns(app)
            db.execute(f"CREATE TABLE IF NOT EXISTS {table} (" +
                       ", ".join(f"{column} {kind}" for column, kind in columns.items()) + ")")
        # The source table is sufficient for strategy attribution. Keep the
        # existing combined-view grouping key as a computed literal only.
        db.execute("CREATE OR REPLACE VIEW all_completed_trades AS " +
                   " UNION ALL BY NAME ".join(f"SELECT '{app}' AS app_id, * FROM {table}"
                                             for app, table in TABLES.items()))
        return upgrade

    def _write_batch(self, db, c, lots):
        grouped = defaultdict(list)
        for lot in lots:
            row = _record(c, lot)
            grouped[lot["app_id"]].append(row)
        for app, rows in grouped.items():
            table = TABLES[app]
            columns = list(history_columns(app))
            # TRY_CAST leaves only out-of-range monetary values NULL; the
            # underlying exact fills are retained in fills_json and SQLite.
            args = ", ".join("TRY_CAST(? AS DECIMAL(38,18))" if col in MONEY_FIELDS else "?"
                             for col in columns)
            db.executemany(
                f"INSERT OR REPLACE INTO {table} ({', '.join(columns)}) VALUES ({args})",
                [[row[col] for col in columns] for row in rows],
            )

    def _sync(self, full, pending):
        self.store.ownership.check(self.store.root, self.store.mode)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        db = duckdb.connect(str(self.path))
        try:
            db.execute("BEGIN TRANSACTION")
            full = self._schema(db) or full
            with self.store.connection() as c:
                # A consistent SQLite snapshot, even if another app thread
                # captures or closes positions during a startup reconciliation.
                c.execute("BEGIN")
                query = (
                    "SELECT l.*,b.app_id,p.body plan_json,"
                    "j.body projection_json FROM sim_projection j "
                    "JOIN sim_lot l ON l.id=j.lot_id JOIN sim_basket b ON b.id=l.basket_id "
                    "JOIN sim_plan p ON p.lot_id=l.id "
                    "WHERE j.position_state='closed'"
                )
                if full:
                    for table in TABLES.values():
                        db.execute(f"DELETE FROM {table}")
                    cursor = c.execute(query)
                    while lots := cursor.fetchmany(BATCH_SIZE):
                        self._write_batch(db, c, lots)
                else:
                    keys = sorted(pending)
                    for start in range(0, len(keys), BATCH_SIZE):
                        batch = keys[start:start + BATCH_SIZE]
                        lots = c.execute(query + " AND l.id IN (" + ",".join("?" for _ in batch) + ")", batch).fetchall()
                        self._write_batch(db, c, lots)
            db.execute("COMMIT")
        finally:
            db.close()
