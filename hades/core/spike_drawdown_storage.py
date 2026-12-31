"""Standalone, causal spike-entry research output alongside the recovery study."""
from __future__ import annotations

import json
import os
from contextlib import closing
from datetime import date, timedelta
from pathlib import Path
from uuid import uuid4

import duckdb
import numpy as np
import pandas as pd

from core.mae_metrics import CandleLows
from core.research_trade_output import (
    EMPTY_METRICS, METRIC_COLUMNS, TRADE_COLUMNS, close_trade, file_sha256, populate_metrics,
    validate_metrics, validate_trades, write_json_atomic,
)
from core.transaction_csv import stable_id

ARTIFACT_NAME = "spike_drawdown_recovery_parameter_sweep.duckdb"
APP_ID = "spike-drawdown-recovery"
METHODOLOGY_VERSION = "spike-entry.trigger-close-fixed-horizon.v1"
STORAGE_SCHEMA_VERSION = 1
DAY = pd.Timedelta(1, unit="D")
DAY_NS = DAY.value


def close_day(boundary: int):
    """A UTC candle END boundary belongs to the preceding candle date."""
    return pd.Timestamp(boundary - DAY_NS, tz="UTC").date()


def parameter_identity(spike, window, horizon, universe_id, split, bounds):
    # Dip depth/window are outcome labels, not causal entry parameters.
    return stable_id("spike-entry-parameter", METHODOLOGY_VERSION, float(spike), int(window),
                     int(horizon), universe_id, split, [int(value) for value in bounds])


def event_identity(spike, window, symbol, entry_day):
    return stable_id("spike-entry-event", float(spike), int(window), symbol, entry_day)


PARAMETER_COLUMNS = {
    "parameter_id": "VARCHAR NOT NULL", "trade_config_id": "VARCHAR NOT NULL",
    "spike_pct": "DOUBLE NOT NULL", "window_days": "INTEGER NOT NULL", "recovery_days": "INTEGER NOT NULL",
    "split": "VARCHAR NOT NULL", "split_start": "TIMESTAMPTZ NOT NULL", "split_end": "TIMESTAMPTZ NOT NULL",
    "split_start_ns": "BIGINT NOT NULL", "split_end_ns": "BIGINT NOT NULL",
    "universe_id": "VARCHAR NOT NULL", "status": "VARCHAR NOT NULL", "evaluated_symbol_count": "BIGINT NOT NULL",
    "unavailable_symbol_count": "BIGINT NOT NULL", "candidate_count": "BIGINT NOT NULL",
    "purged_count": "BIGINT NOT NULL", **METRIC_COLUMNS,
}
SYMBOL_COLUMNS = {
    "parameter_id": "VARCHAR NOT NULL", "symbol": "VARCHAR NOT NULL", "status": "VARCHAR NOT NULL",
    "candidate_count": "BIGINT NOT NULL", "purged_count": "BIGINT NOT NULL", **METRIC_COLUMNS,
}
DECISION_COLUMNS = {
    "parameter_id": "VARCHAR NOT NULL", "source_event_id": "VARCHAR NOT NULL", "symbol": "VARCHAR NOT NULL",
    "entry_date": "DATE NOT NULL", "entry_price": "DOUBLE NOT NULL", "expected_exit_date": "DATE NOT NULL",
    "trigger_time": "TIMESTAMPTZ NOT NULL", "split": "VARCHAR NOT NULL",
    "selected": "BOOLEAN NOT NULL", "reason": "VARCHAR NOT NULL",
    "exit_price": "DOUBLE", "outcome_status": "VARCHAR NOT NULL",
}
COVERAGE_COLUMNS = {
    "split": "VARCHAR NOT NULL", "symbol": "VARCHAR NOT NULL", "status": "VARCHAR NOT NULL",
    "reason": "VARCHAR NOT NULL", "stored_rows": "BIGINT NOT NULL", "completed_rows": "BIGINT NOT NULL",
    "valid_completed_rows": "BIGINT NOT NULL", "invalid_rows": "BIGINT NOT NULL", "gaps": "BIGINT NOT NULL",
    "first_completed_date": "DATE", "last_completed_date": "DATE",
}
CONFIG_COLUMNS = {
    "config_id": "VARCHAR NOT NULL", "spike_pct": "DOUBLE NOT NULL", "window_days": "INTEGER NOT NULL",
    "dip_days": "INTEGER NOT NULL", "min_dip_pct": "DOUBLE", "recovery_days": "INTEGER NOT NULL",
    "selected": "BOOLEAN NOT NULL",
}
METADATA_COLUMNS = {
    "app_id": "VARCHAR NOT NULL", "storage_schema_version": "INTEGER NOT NULL",
    "methodology_version": "VARCHAR NOT NULL", "native_methodology_version": "VARCHAR NOT NULL",
    "sweep_id": "VARCHAR NOT NULL", "generated_at_utc": "TIMESTAMPTZ NOT NULL", "as_of_utc": "TIMESTAMPTZ NOT NULL",
    "candle_cutoff_date": "DATE NOT NULL", "source_kind": "VARCHAR NOT NULL", "timeframe": "VARCHAR NOT NULL",
    "source_path": "VARCHAR NOT NULL", "universe_id": "VARCHAR NOT NULL", "completion_status": "VARCHAR NOT NULL",
    "return_basis": "VARCHAR NOT NULL", "overlap_rule": "VARCHAR NOT NULL", "manifest_json": "JSON NOT NULL",
    "table_counts_json": "JSON NOT NULL",
}
EVENT_COLUMNS = [
    "event_id", "config_id", "spike_pct", "window_days", "dip_days", "recovery_days",
    "min_dip_pct", "symbol", "split", "selected", "nonoverlap",
    "left_boundary_onset_uncertain", "anchor_low_time", "anchor_low_price",
    "trigger_time", "trigger_high", "trigger_close", "rally_window_end",
    "peak_known_time", "peak_time", "peak_price", "peak_status",
    "dip_known_time", "trough_time", "trough_price", "time_to_trough_days",
    "signed_peak_to_trough_pct", "dip_depth_pct", "dip_status",
    "deadline", "terminal_close", "terminal_return_vs_peak_pct",
    "terminal_return_vs_trigger_close_pct", "terminal_above_trigger_close", "terminal_above_peak", "terminal_status",
    "any_reclaim", "first_reclaim_time", "days_to_first_reclaim",
    "first_reclaim_before_trough", "reclaim_after_trough", "recovery_status",
    "paired_eligible", "depth_filter_pass", "purged", "suppressed_candidates",
]


def native_event_columns(names):
    dates = {"anchor_low_time", "trigger_time", "rally_window_end", "peak_known_time", "peak_time",
             "dip_known_time", "trough_time", "deadline", "first_reclaim_time"}
    flags = {"selected", "nonoverlap", "left_boundary_onset_uncertain", "terminal_above_trigger_close",
             "terminal_above_peak", "any_reclaim", "first_reclaim_before_trough", "reclaim_after_trough",
             "paired_eligible", "depth_filter_pass", "purged"}
    texts = {"event_id", "config_id", "symbol", "split", "peak_status", "dip_status", "terminal_status", "recovery_status"}
    counts = {"window_days", "dip_days", "recovery_days", "suppressed_candidates"}
    return {name: ("TIMESTAMPTZ" if name in dates else "BOOLEAN" if name in flags else
                   "VARCHAR" if name in texts else "BIGINT" if name in counts else "DOUBLE") for name in names}


class SpikeTradeOutput:
    """Collect only the split passes requested by the existing statistical study."""

    def __init__(self, symbols, grid, splits, start, end, horizon):
        self.symbols = tuple(sorted(symbols))
        self.universe_id = stable_id("spike-entry-universe", self.symbols)
        self.bounds = splits or {"all": (start, end)}
        self.parameters = {}
        self.evaluated = set()
        self.decisions = []
        self.trades = []
        self.coverage = []
        for spike, window in sorted({(float(p[0]), int(p[1])) for p in grid}):
            for split, bounds in self.bounds.items():
                ident = parameter_identity(spike, window, horizon, self.universe_id, split, bounds)
                self.parameters[(spike, window, split)] = {
                    "parameter_id": ident, "trade_config_id": stable_id("spike-entry-config", METHODOLOGY_VERSION,
                                                                         spike, window, horizon, self.universe_id),
                    "spike_pct": spike, "window_days": window, "recovery_days": horizon, "split": split,
                    "split_start": pd.Timestamp(bounds[0], tz="UTC"), "split_end": pd.Timestamp(bounds[1], tz="UTC"),
                    "split_start_ns": int(bounds[0]), "split_end_ns": int(bounds[1]),
                    "universe_id": self.universe_id,
                }

    def admit(self, grid, allowed):
        self.evaluated.update((float(p[0]), int(p[1]), split) for p in grid for split in allowed)

    def record_coverage(self, symbol, allowed, quality, candles=None):
        for split in sorted(allowed):
            self.coverage.append({
                "symbol": symbol, "split": split,
                "status": "failed" if quality.get("failure") else "available" if quality["valid_completed_rows"] else "unavailable",
                "reason": quality.get("failure") or ("" if quality["valid_completed_rows"] else "no valid completed candles"),
                **{field: quality[field] for field in ("stored_rows", "completed_rows", "valid_completed_rows", "invalid_rows", "gaps")},
                "first_completed_date": close_day(int(candles.t[0])) if candles is not None and len(candles.t) else None,
                "last_completed_date": close_day(int(candles.t[-1])) if candles is not None and len(candles.t) else None,
            })

    def record_symbol(self, candles, rows, asof):
        lows = CandleLows(pd.DataFrame({"low": np.where(candles.valid, candles.low, np.nan)},
                                      index=pd.to_datetime(candles.t - DAY_NS, utc=True)))
        seen = set()
        for row in rows:
            key = (float(row["spike_pct"]), int(row["window_days"]), row["split"])
            parameter = self.parameters[key]
            trigger = pd.Timestamp(row["trigger_time"]).value
            entry_day = close_day(trigger)
            event = event_identity(*key[:2], candles.symbol, entry_day)
            grain = (parameter["parameter_id"], event)
            if grain in seen:
                continue  # All dip-depth/window variants share this same actual entry signal.
            seen.add(grain)
            horizon = parameter["recovery_days"]
            target = trigger + horizon * DAY_NS
            expected_exit = entry_day + timedelta(days=horizon)
            # Preserve chronological split isolation, but only purge using the planned trade
            # horizon, never the future peak/dip labels used by the descriptive study.
            purged = key[2] != "all" and target >= self.bounds[key[2]][1]
            exit_index = candles.index(target)
            if purged:
                outcome, exit_price = "split_purged", None
            elif target > asof:
                outcome, exit_price = "pending", None
            elif exit_index is None:
                outcome, exit_price = "missing", None
            elif not candles.valid[exit_index]:
                outcome, exit_price = "invalid_ohlc", None
            else:
                outcome, exit_price = "closed", float(candles.c[exit_index])
            self.decisions.append({"parameter_id": parameter["parameter_id"], "source_event_id": event,
                                   "symbol": candles.symbol, "entry_date": entry_day, "entry_price": row["trigger_close"],
                                   "expected_exit_date": expected_exit, "trigger_time": row["trigger_time"],
                                   "split": key[2], "selected": not purged, "reason": "split_purged" if purged else "selected",
                                   "exit_price": exit_price, "outcome_status": outcome})
            if not purged:
                self.trades.append(close_trade(strategy_id="spike_drawdown_recovery", parameter_id=parameter["parameter_id"],
                                               event_id=event, symbol=candles.symbol, entry_date=entry_day,
                                               entry_price=float(row["trigger_close"]), horizon=horizon, exit_price=exit_price,
                                               outcome_status=outcome, candle_lows=lows, market_id="binance_usdt_m_futures"))

    def parameter_rows(self):
        counts = {}
        for record in self.decisions:
            count = counts.setdefault(record["parameter_id"], [0, 0])
            count[0] += 1
            count[1] += not record["selected"]
        rows = []
        for key, parameter in self.parameters.items():
            available = sum(r["split"] == key[2] and r["status"] == "available" for r in self.coverage) if key in self.evaluated else 0
            unavailable = len(self.symbols) - available if key in self.evaluated else 0
            status = ("not_evaluated" if key not in self.evaluated else "source_unavailable" if not available else
                      "complete_with_skips" if unavailable else "evaluated")
            candidate, purged = counts.get(parameter["parameter_id"], (0, 0))
            rows.append({**parameter, "status": status, "evaluated_symbol_count": available,
                         "unavailable_symbol_count": unavailable, "candidate_count": candidate, "purged_count": purged,
                         **EMPTY_METRICS})
        return rows

    def symbol_rows(self):
        counts = {}
        for record in self.decisions:
            count = counts.setdefault((record["parameter_id"], record["symbol"]), [0, 0])
            count[0] += 1
            count[1] += not record["selected"]
        coverage = {(r["split"], r["symbol"]): r["status"] for r in self.coverage}
        for key, parameter in self.parameters.items():
            for symbol in self.symbols:
                ident = parameter["parameter_id"]
                status = coverage[(key[2], symbol)] if key in self.evaluated else "not_evaluated"
                count, purged = counts.get((ident, symbol), (0, 0))
                yield {"parameter_id": ident, "symbol": symbol, "status": status, "candidate_count": count,
                       "purged_count": purged, **EMPTY_METRICS}


def insert_rows(con, table, columns, key, rows):
    definition = ", ".join(f"{name} {kind}" for name, kind in columns.items())
    con.execute(f"CREATE TABLE {table} ({definition}, PRIMARY KEY ({key}))")
    if rows:
        frame = pd.DataFrame(rows, columns=list(columns))
        con.register("_incoming", frame)
        try:
            names = ", ".join(columns)
            con.execute(f"INSERT INTO {table} ({names}) SELECT {names} FROM _incoming")
        finally:
            con.unregister("_incoming")


def validate_artifact(path: Path):
    """Reconcile the published trade view against its causal audit and native evidence."""
    with closing(duckdb.connect(str(path), read_only=True)) as con:
        con.execute("SET TimeZone='UTC'")
        cursor = con.execute("SELECT * FROM sweep_metadata")
        names = [field[0] for field in cursor.description]
        rows = cursor.fetchall()
        if len(rows) != 1:
            raise ValueError("Expected a single spike-entry generation")
        metadata = dict(zip(names, rows[0]))
        if (metadata["app_id"], metadata["storage_schema_version"], metadata["methodology_version"]) != (APP_ID, STORAGE_SCHEMA_VERSION, METHODOLOGY_VERSION):
            raise ValueError("Incompatible spike-entry artifact")
        counts = json.loads(metadata["table_counts_json"])
        tables = {"sweep_metadata": (METADATA_COLUMNS, "sweep_id"), "parameter_results": (PARAMETER_COLUMNS, "parameter_id"),
                  "symbol_results": (SYMBOL_COLUMNS, "parameter_id,symbol"),
                  "parameter_trades": (TRADE_COLUMNS, "trade_id"),
                  "selection_decisions": (DECISION_COLUMNS, "parameter_id,source_event_id,symbol"),
                  "symbol_coverage": (COVERAGE_COLUMNS, "split,symbol"),
                  "research_configurations": (CONFIG_COLUMNS, "config_id"),
                  "research_events": (native_event_columns(EVENT_COLUMNS), "event_id")}
        if set(counts) != set(tables):
            raise ValueError("Spike-entry table inventory mismatch")
        for table, (columns, key) in tables.items():
            info = con.execute(f"PRAGMA table_info('{table}')").fetchall()
            actual = {r[1]: r[2] for r in info}
            expected = {name: kind.split(" NOT NULL")[0].replace("TIMESTAMPTZ", "TIMESTAMP WITH TIME ZONE") for name, kind in columns.items()}
            if (actual != expected or {r[1] for r in info if r[5]} != set(key.split(",")) or
                    any(not r[3] for r in info if "NOT NULL" in columns[r[1]])):
                raise ValueError(f"Invalid spike-entry {table} schema")
        if any(con.execute(f"SELECT count(*) FROM {table}").fetchone()[0] != count for table, count in counts.items()):
            raise ValueError("Spike-entry artifact counts disagree")
        validate_trades(con)
        validate_metrics(con, "parameter_results", ("parameter_id",))
        validate_metrics(con, "symbol_results", ("parameter_id", "symbol"))
        checks = {
            "trade and candidate mapping": """SELECT count(*) FROM parameter_trades t FULL JOIN
                (SELECT * FROM selection_decisions WHERE selected) d
                ON t.parameter_id=d.parameter_id AND t.source_event_id=d.source_event_id AND t.symbol=d.symbol
                WHERE t.trade_id IS NULL OR d.source_event_id IS NULL OR t.entry_date IS DISTINCT FROM d.entry_date
                OR t.entry_price IS DISTINCT FROM d.entry_price OR t.expected_exit_date IS DISTINCT FROM d.expected_exit_date
                OR t.exit_price IS DISTINCT FROM d.exit_price OR t.outcome_status IS DISTINCT FROM d.outcome_status
                OR t.strategy_id <> 'spike_drawdown_recovery' OR t.market_id IS DISTINCT FROM 'binance_usdt_m_futures'""",
            "candidate chronology": """SELECT count(*) FROM selection_decisions d LEFT JOIN parameter_results p USING(parameter_id)
                WHERE p.parameter_id IS NULL OR d.split<>p.split OR p.status='not_evaluated'
                OR epoch_ns(d.trigger_time) < p.split_start_ns OR epoch_ns(d.trigger_time) >= p.split_end_ns
                OR d.expected_exit_date <> d.entry_date + p.recovery_days
                OR d.entry_date <> (d.trigger_time - INTERVAL '1 day')::DATE
                OR d.selected IS DISTINCT FROM (p.split='all' OR epoch_ns(d.trigger_time) + p.recovery_days * 86400000000000 < p.split_end_ns)
                OR d.reason IS DISTINCT FROM CASE WHEN d.selected THEN 'selected' ELSE 'split_purged' END
                OR d.outcome_status NOT IN ('closed','pending','missing','invalid_ohlc','split_purged')
                OR (d.outcome_status='closed') IS DISTINCT FROM (d.exit_price IS NOT NULL)
                OR (d.outcome_status='split_purged') IS DISTINCT FROM NOT d.selected
                OR (d.selected AND (d.outcome_status='pending') IS DISTINCT FROM
                    (d.expected_exit_date > (SELECT candle_cutoff_date FROM sweep_metadata)))""",
            "candidate counts": """SELECT count(*) FROM parameter_results p LEFT JOIN
                (SELECT parameter_id, count(*) n, count(*) FILTER (WHERE NOT selected) purged FROM selection_decisions GROUP BY parameter_id) d
                USING(parameter_id) WHERE p.candidate_count<>coalesce(d.n,0) OR p.purged_count<>coalesce(d.purged,0)
                OR p.trade_count<>p.candidate_count-p.purged_count""",
            "symbol candidate counts": """SELECT count(*) FROM symbol_results s LEFT JOIN
                (SELECT parameter_id, symbol, count(*) n, count(*) FILTER (WHERE NOT selected) purged
                 FROM selection_decisions GROUP BY parameter_id,symbol) d
                USING(parameter_id,symbol) WHERE s.candidate_count<>coalesce(d.n,0) OR s.purged_count<>coalesce(d.purged,0)
                OR s.trade_count<>s.candidate_count-s.purged_count""",
            "symbol scope": """SELECT count(*) FROM symbol_results s LEFT JOIN parameter_results p USING(parameter_id)
                LEFT JOIN symbol_coverage c ON p.split=c.split AND s.symbol=c.symbol
                WHERE p.parameter_id IS NULL OR s.status IS DISTINCT FROM CASE WHEN p.status='not_evaluated' THEN 'not_evaluated' ELSE c.status END
                OR (s.status <> 'available' AND s.candidate_count<>0)""",
            "native event coverage": """SELECT count(*) FROM
                (SELECT DISTINCT p.parameter_id, e.symbol, e.trigger_time, e.trigger_close FROM research_events e
                 LEFT JOIN parameter_results p ON e.spike_pct=p.spike_pct AND e.window_days=p.window_days
                    AND e.recovery_days=p.recovery_days AND e.split=p.split) e
                FULL JOIN selection_decisions d USING(parameter_id,symbol,trigger_time)
                WHERE e.parameter_id IS NULL OR d.parameter_id IS NULL OR d.entry_price IS DISTINCT FROM e.trigger_close""",
            "native event configuration": """SELECT count(*) FROM research_events e LEFT JOIN research_configurations c USING(config_id)
                WHERE c.config_id IS NULL OR e.spike_pct IS DISTINCT FROM c.spike_pct OR e.window_days IS DISTINCT FROM c.window_days
                OR e.dip_days IS DISTINCT FROM c.dip_days OR e.recovery_days IS DISTINCT FROM c.recovery_days
                OR e.min_dip_pct IS DISTINCT FROM c.min_dip_pct OR e.selected IS DISTINCT FROM c.selected
                OR (e.split='holdout' AND NOT c.selected)""",
        }
        for label, query in checks.items():
            if con.execute(query).fetchone()[0]:
                raise ValueError(f"Spike-entry artifact failed {label} reconciliation")
        cursor = con.execute("SELECT * FROM parameter_results ORDER BY spike_pct,window_days,split")
        columns = [field[0] for field in cursor.description]
        parameters = [dict(zip(columns, row)) for row in cursor.fetchall()]
        manifest = json.loads(metadata["manifest_json"])
        symbols = tuple(sorted(manifest["selected_symbols"]))
        universe = stable_id("spike-entry-universe", symbols)
        bounds_by_split = manifest["splits"] or {"all": (manifest["analysis_start"], manifest["analysis_end"])}
        expected_keys = {(float(c["spike_pct"]), int(c["window_days"]), split)
                         for c in manifest["grid"] for split in bounds_by_split}
        if (metadata["universe_id"] != universe or metadata["source_kind"] != "binance-usdt-m-futures" or metadata["timeframe"] != "1d" or
                {(p["spike_pct"], p["window_days"], p["split"]) for p in parameters} != expected_keys or
                len(parameters) != len(expected_keys) or
                counts["symbol_results"] != len(parameters) * len(symbols)):
            raise ValueError("Incomplete spike-entry result grid or universe")
        actual_symbols = con.execute("SELECT DISTINCT symbol FROM symbol_results ORDER BY symbol").fetchall()
        if tuple(row[0] for row in actual_symbols) != symbols:
            raise ValueError("Spike-entry symbol result universe mismatch")
        selected_config = next((c for c in manifest["grid"] if c["config_id"] == manifest["selection"]["selected_config_id"]), None)
        configs = con.execute("SELECT config_id,spike_pct,window_days,dip_days,min_dip_pct,recovery_days,selected FROM research_configurations").fetchall()
        expected_configs = {(c["config_id"], c["spike_pct"], c["window_days"], c["dip_days"], c["min_dip_pct"], c["recovery_days"],
                             c["config_id"] == manifest["selection"]["selected_config_id"]) for c in manifest["grid"]}
        if set(configs) != expected_configs:
            raise ValueError("Native configuration grid mismatch")
        evaluated_splits = {p["split"] for p in parameters if p["status"] != "not_evaluated"}
        coverage = con.execute("SELECT split,symbol,status,valid_completed_rows,first_completed_date,last_completed_date FROM symbol_coverage").fetchall()
        if ({(split, symbol) for split, symbol, *_ in coverage} != {(split, symbol) for split in evaluated_splits for symbol in symbols} or
                any(status not in {"available", "failed", "unavailable"} or (status == "available") != (valid > 0)
                    or (first is not None and (last is None or not first <= last <= metadata["candle_cutoff_date"]))
                    for _, _, status, valid, first, last in coverage)):
            raise ValueError("Spike-entry source coverage mismatch")
        if metadata["completion_status"] != ("complete" if all(p["status"] == "evaluated" for p in parameters) else "complete_with_skips"):
            raise ValueError("Spike-entry completion status mismatch")
        for p in parameters:
            bounds = (p["split_start_ns"], p["split_end_ns"])
            expected_bounds = tuple(pd.Timestamp(value).value for value in bounds_by_split[p["split"]])
            should_evaluate = (p["split"] != "holdout" or (selected_config is not None and
                               (p["spike_pct"], p["window_days"]) == (selected_config["spike_pct"], selected_config["window_days"])))
            if (p["universe_id"] != universe or bounds != expected_bounds or
                    tuple(pd.Timestamp(p[field]).value for field in ("split_start", "split_end")) !=
                    tuple(value // 1000 * 1000 for value in bounds) or
                    p["recovery_days"] != manifest["arguments"]["recovery_days"] or
                    p["trade_config_id"] != stable_id("spike-entry-config", METHODOLOGY_VERSION, p["spike_pct"],
                                                        p["window_days"], p["recovery_days"], universe) or
                    p["parameter_id"] != parameter_identity(p["spike_pct"], p["window_days"], p["recovery_days"], universe, p["split"], bounds) or
                    should_evaluate != (p["status"] != "not_evaluated")):
                raise ValueError("Invalid spike-entry parameter identity")
            available = con.execute("SELECT count(*) FROM symbol_results WHERE parameter_id=? AND status='available'", [p["parameter_id"]]).fetchone()[0]
            unavailable = len(symbols) - available if should_evaluate else 0
            expected_status = ("not_evaluated" if not should_evaluate else "source_unavailable" if not available else
                               "complete_with_skips" if unavailable else "evaluated")
            if (p["evaluated_symbol_count"], p["unavailable_symbol_count"], p["status"]) != (available, unavailable, expected_status):
                raise ValueError("Spike-entry result coverage mismatch")
        cursor = con.execute("SELECT p.spike_pct,p.window_days,d.symbol,d.entry_date,d.source_event_id FROM selection_decisions d JOIN parameter_results p USING(parameter_id)")
        while batch := cursor.fetchmany(4096):
            if any(event != event_identity(spike, window, symbol, day) for spike, window, symbol, day, event in batch):
                raise ValueError("Invalid spike-entry event identity")
        return metadata, parameters


def companion_payload(metadata, parameters, artifact_path, sha256):
    def encode(value):
        if isinstance(value, date):
            return value.isoformat()
        raise TypeError(f"Not JSON serializable: {type(value).__name__}")
    summary = {name: metadata[name] for name in ("app_id", "storage_schema_version", "methodology_version",
               "sweep_id", "generated_at_utc", "as_of_utc", "candle_cutoff_date", "source_kind", "timeframe", "completion_status")}
    summary.update(artifact_path=str(artifact_path.resolve()), artifact_sha256=sha256,
                   counts=json.loads(metadata["table_counts_json"]), parameter_results=parameters)
    return json.loads(json.dumps(summary, default=encode, allow_nan=False))


def validate_companion(path: Path):
    metadata, parameters = validate_artifact(path)
    actual = json.loads(path.with_suffix(".json").read_text(encoding="utf-8"))
    expected = companion_payload(metadata, parameters, path, file_sha256(path))
    # The original path is provenance, not a constraint on where a copied artifact can be read.
    expected["artifact_path"] = actual.get("artifact_path")
    if actual != expected:
        raise ValueError("Spike-entry companion generation mismatch")
    return actual


def publish_artifact(folder: Path, output: SpikeTradeOutput, manifest, selection, native_rows):
    """Stage, reconcile and publish one self-contained DB, retaining legacy reports."""
    destination = folder / ARTIFACT_NAME
    stage = folder / f".{ARTIFACT_NAME}.{uuid4().hex}.tmp"
    companion_stage = stage.with_suffix(".json")
    try:
        with closing(duckdb.connect(str(stage))) as con:
            con.execute("SET TimeZone='UTC'")
            con.execute("BEGIN TRANSACTION")
            parameter_rows = output.parameter_rows()
            config_rows = [{**row, "selected": row["config_id"] == selection["selected_config_id"]} for row in manifest["grid"]]
            tables = {
                "parameter_results": (PARAMETER_COLUMNS, "parameter_id", parameter_rows),
                "symbol_results": (SYMBOL_COLUMNS, "parameter_id,symbol", list(output.symbol_rows())),
                "parameter_trades": (TRADE_COLUMNS, "trade_id", output.trades),
                "selection_decisions": (DECISION_COLUMNS, "parameter_id,source_event_id,symbol", output.decisions),
                "symbol_coverage": (COVERAGE_COLUMNS, "split,symbol", output.coverage),
                "research_configurations": (CONFIG_COLUMNS, "config_id", config_rows),
                "research_events": (native_event_columns(EVENT_COLUMNS), "event_id", native_rows),
            }
            for name, (columns, key, rows) in tables.items():
                insert_rows(con, name, columns, key, rows)
            populate_metrics(con, "parameter_results", ("parameter_id",))
            populate_metrics(con, "symbol_results", ("parameter_id", "symbol"))
            counts = {name: len(rows) for name, (_, _, rows) in tables.items()}
            counts["sweep_metadata"] = 1
            metadata = {"app_id": APP_ID, "storage_schema_version": STORAGE_SCHEMA_VERSION,
                        "methodology_version": METHODOLOGY_VERSION, "native_methodology_version": manifest["version"],
                        "sweep_id": folder.name, "generated_at_utc": pd.Timestamp.now(tz="UTC"),
                        "as_of_utc": manifest["as_of"], "candle_cutoff_date": (pd.Timestamp(manifest["as_of"]).floor("D") - DAY).date(),
                        "source_kind": "binance-usdt-m-futures", "timeframe": "1d", "source_path": manifest["source_path"],
                        "universe_id": output.universe_id,
                        "completion_status": "complete_with_skips" if any(p["status"] != "evaluated" for p in parameter_rows) else "complete",
                        "return_basis": "gross, fees and slippage not modeled",
                        "overlap_rule": "native spike episode suppression only; independent hypothetical observations may overlap",
                        "manifest_json": json.dumps({**manifest, "selection": selection}, allow_nan=False),
                        "table_counts_json": json.dumps(counts, sort_keys=True)}
            insert_rows(con, "sweep_metadata", METADATA_COLUMNS, "sweep_id", [metadata])
            con.execute("COMMIT")
        checked, parameters = validate_artifact(stage)
        summary = companion_payload(checked, parameters, destination, file_sha256(stage))
        write_json_atomic(companion_stage, summary)
        os.replace(stage, destination)
        try:
            os.replace(companion_stage, destination.with_suffix(".json"))
        except OSError as exc:
            raise OSError(f"Complete database published at {destination}, but companion publication failed: {exc}") from exc
        return destination
    finally:
        for path in (stage, Path(str(stage) + ".wal"), companion_stage):
            path.unlink(missing_ok=True)
