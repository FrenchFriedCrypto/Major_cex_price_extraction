#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Shared Dip research and completed-day live evaluation on 5m OHLCV data.

The independent study scripts configure their own sweep instances. The shared
live evaluator supports previously published shortlists containing either mode.
Sweep results, candidate decisions and trades are stored in DuckDB only. Signals for the same parameter
set are skipped while a position from that horizon is still open.
Parameter sets below MIN_CLOSED_TRADES are recorded only as skipped evaluations.
The artifact schema, validation, and publication are defined in this script.
"""

from __future__ import annotations

import argparse
import json
import sqlite3
import sys
import uuid
from concurrent.futures import Future, ThreadPoolExecutor
from contextlib import closing
from datetime import date, datetime, timezone
from itertools import product, repeat
from pathlib import Path
from queue import Empty, Full, Queue
from threading import Event
from typing import Any, Callable, Mapping, NamedTuple, Sequence

import duckdb
import numpy as np
import pandas as pd
from pydantic import ValidationError

PROJECT_ROOT = Path(__file__).resolve().parents[3]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))
RESEARCH_DIR = Path(__file__).resolve().parents[1]
if str(RESEARCH_DIR) not in sys.path:
    sys.path.insert(0, str(RESEARCH_DIR))

from lib_candle import (  # noqa: E402
    db_path_for_interval,
    list_symbols,
    load_raw_candles,
    normalize_symbol,
    open_database_for_read,
)
from core.research_transaction_adapters import (  # noqa: E402
    BUY_DIP_TRADE_EXTENSIONS,
    BUY_DIP_SPIKE_TRADE_EXTENSIONS,
    BUY_SPIKE_TRADE_EXTENSIONS,
    canonical_buy_dip_trades,
    canonical_buy_dip_spike_trades,
    canonical_buy_spike_trades,
    canonical_short_dip_trades,
    canonical_short_spike_trades,
    canonical_vol_threshold_trades,
)
from core.mae_metrics import CandleHighs, CandleLows, mae_summary  # noqa: E402
from core.transaction_csv import (  # noqa: E402
    TRADE_CORE_COLUMNS,
    compact_stable_id,
    validate_trade_records,
    stable_id,
)
from source_profile import resolve_profile  # noqa: E402
from core.output_contracts import (  # noqa: E402
    DIP_METHODOLOGY_VERSION,
    DipLiveEvaluationRequest,
    DipLiveEvaluationResult,
    DipLiveEvaluationSnapshot,
    DipParameterIdentity,
    DipPublishedShortlist,
    latest_completed_utc_daily_candle,
)

SOURCE_TIMEFRAME = "5m"

DEFAULT_DATA_DIR = PROJECT_ROOT / "Strategies" / "data"
RESEARCH_PROFILE = resolve_profile("crypto")
DEFAULT_TRADE_NOTIONAL = 100.0
BARS_PER_DAY = 288
SOURCE_BAR_DURATION = pd.Timedelta(5, unit="min")
OUTPUT_DIR = PROJECT_ROOT / "regime research" / "output"
DROP_ARTIFACT = "intraday_drop_parameter_sweep.duckdb"
SHORT_DROP_ARTIFACT = "intraday_drop_short_parameter_sweep.duckdb"
SHORT_DROP_ANALYSIS = "intraday-drop-short"
SPIKE_ARTIFACT = "intraday_spike_parameter_sweep.duckdb"
SPIKE_ANALYSIS = "intraday-spike"
SHORT_SPIKE_ARTIFACT = "intraday_spike_short_parameter_sweep.duckdb"
SHORT_SPIKE_ANALYSIS = "intraday-spike-short"
COMBINED_ARTIFACT = "intraday_dip_spike_combined_parameter_sweep.duckdb"
COMBINED_ANALYSIS = "intraday-dip-spike-combined"
SHORT_VOL_ANALYSIS = "vol-threshold-short"
DIRECTIONAL_VOL_ANALYSIS = "vol-threshold-directional"
SHORT_ANALYSES = (SHORT_DROP_ANALYSIS, SHORT_SPIKE_ANALYSIS, SHORT_VOL_ANALYSIS)
SPIKE_ANALYSES = (SPIKE_ANALYSIS, SHORT_SPIKE_ANALYSIS)
INTRADAY_ANALYSES = ("intraday-drop", SHORT_DROP_ANALYSIS, *SPIKE_ANALYSES, COMBINED_ANALYSIS)
VOL_ARTIFACT = "vol_threshold_parameter_sweep.duckdb"
SHORT_VOL_ARTIFACT = "vol_threshold_short_parameter_sweep.duckdb"
DIRECTIONAL_VOL_ARTIFACT = "vol_threshold_directional_parameter_sweep.duckdb"
VOL_VARIANT_ANALYSES = (SHORT_VOL_ANALYSIS, DIRECTIONAL_VOL_ANALYSIS)
VOL_REFERENCE_COLUMNS = ("reference_open_date", "reference_open", "entry_minus_reference_open")
LEGACY_ARTIFACT = "intraday_dip_parameter_sweep.duckdb"


STORAGE_SCHEMA_VERSION = 3
METHODOLOGY_VERSION = "dip-sweep.completed-utc-day-first-touch.v2"
RETURN_BASIS = "gross"
COST_TREATMENT = "fees_and_slippage_not_modeled"
if METHODOLOGY_VERSION != DIP_METHODOLOGY_VERSION:
    raise RuntimeError("Dip live and sweep methodology versions disagree")


class LiveModeError(ValueError):
    """Invalid live input or output that prevents a trustworthy snapshot."""


class LiveCutoffChanged(LiveModeError):
    """The required completed UTC day changed during evaluation."""


class LiveInputUnavailable(LiveModeError):
    """Stored candles exist, but cannot support a valid current decision."""

IDENTITY_COLUMNS = (
    "parameter_id", "symbol", "analysis", "threshold_fraction", "horizon_days",
    "signal_mode", "crossings_only",
)
PARAMETER_RESULT_COLUMNS = (
    *IDENTITY_COLUMNS, "source_timeframe", "source_cutoff_utc", "history_start_date",
    "history_end_date", "history_complete_days", "candidate_count", "selected_count",
    "suppressed_count", "closed_count", "pending_count", "missing_forward_candle_count",
    "mean_return_pct", "median_return_pct", "min_return_pct", "max_return_pct",
    "return_stddev_pct", "win_rate_pct", "total_spent_closed_usdt",
    "total_sale_proceeds_usdt", "gross_pnl_usdt", "gross_return_on_spent_capital_pct",
    "trade_notional_usdt", "evaluation_status",
    "mae_count", "mean_mae_pct", "worst_mae_pct",
)
PARAMETER_TRADE_COLUMNS = (
    "parameter_id", "parameter_trade_id", *TRADE_CORE_COLUMNS,
    *BUY_DIP_TRADE_EXTENSIONS, "crossings_only", "outcome_status",
    "first_touch_open_time_utc", "first_touch_low", "mae_pct",
)
CANDIDATE_AUDIT_COLUMNS = (
    *IDENTITY_COLUMNS, "event_id", "event_date", "first_touch_open_time_utc",
    "first_touch_low", "entry_price", "signal_value_pct", "day_open", "day_high", "day_low", "day_close",
    "event_day_bars", "forward_date", "forward_close", "forward_return_pct",
    "outcome_status", "selection_status", "blocking_event_id", "blocking_event_date",
    "trade_status",
)
COVERAGE_COLUMNS = (
    "symbol", "source_timeframe", "source_cutoff_utc", "raw_first_bar_utc",
    "raw_last_bar_utc", "raw_bar_count", "complete_first_date", "complete_last_date",
    "complete_day_count", "incomplete_day_count", "coverage_status", "error",
)
ISSUE_COLUMNS = (*IDENTITY_COLUMNS, "evaluation_status", "stage", "error_type", "error")
METADATA_COLUMNS = (
    "storage_schema_version", "methodology_version", "generated_at_utc",
    "source_timeframe", "source_cutoff_utc", "parameter_grid_json", "completion_status",
    "return_basis", "cost_treatment",
    "universe_mode", "symbols_discovered", "symbols_in_scope", "symbols_processed",
    "symbols_with_issues", "expected_evaluations",
    "completed_evaluations", "skipped_evaluations", "failed_evaluations",
    "candidate_count", "selected_trade_count", "suppressed_candidate_count",
    "closed_trade_count", "open_trade_count",
)

_BIGINT = {
    "mae_count",
    "storage_schema_version", "horizon_days", "history_complete_days", "candidate_count",
    "selected_count", "suppressed_count", "closed_count", "pending_count",
    "missing_forward_candle_count", "event_day_bars", "raw_bar_count", "complete_day_count",
    "incomplete_day_count", "symbols_discovered", "symbols_in_scope", "symbols_processed",
    "symbols_with_issues",
    "expected_evaluations", "completed_evaluations", "skipped_evaluations",
    "failed_evaluations", "selected_trade_count", "suppressed_candidate_count",
    "closed_trade_count", "open_trade_count", "holding_period_days", "holding_period_bars",
    "research_horizon_days",
}
_DOUBLE = {
    "reference_open", "entry_minus_reference_open",
    "mae_pct", "mean_mae_pct", "worst_mae_pct",
    "threshold_fraction", "mean_return_pct", "median_return_pct", "min_return_pct",
    "max_return_pct", "return_stddev_pct", "win_rate_pct", "total_spent_closed_usdt",
    "total_sale_proceeds_usdt", "gross_pnl_usdt", "gross_return_on_spent_capital_pct",
    "trade_notional_usdt", "first_touch_low", "first_touch_high", "entry_price", "signal_value_pct", "day_open", "day_high",
    "day_low", "day_close", "forward_close", "forward_return_pct", "exit_price",
    "quantity", "entry_notional", "gross_pnl", "net_pnl", "fees",
    "gross_return_fraction", "gross_return_pct", "net_return_fraction", "net_return_pct",
    "signal_threshold_fraction", "intraday_drop_pct", "intraday_spike_pct", "event_daily_vol_pct",
    "day_close_return_from_buy_pct", "forward_price_diff", "sale_proceeds",
}
_DATE = {
    "reference_open_date",
    "history_start_date", "history_end_date", "event_date", "forward_date",
    "blocking_event_date", "complete_first_date", "complete_last_date", "entry_date",
    "exit_date", "expected_exit_date",
}
_TIMESTAMPTZ = {
    "source_cutoff_utc", "first_touch_open_time_utc", "raw_first_bar_utc",
    "raw_last_bar_utc", "generated_at_utc", "entry_timestamp_utc", "exit_timestamp_utc",
}
_BOOLEAN = {"crossings_only"}
_LOOKUP_INDEXES = (
    ("result_parameters_idx", "parameter_results",
     "symbol, analysis, threshold_fraction, horizon_days, signal_mode, crossings_only"),
    ("trade_parameter_idx", "parameter_trades", "parameter_id"),
    ("audit_parameter_idx", "candidate_selection_audit", "parameter_id"),
)


def _column_type(column: str) -> str:
    if column in _BIGINT:
        return "BIGINT"
    if column in _DOUBLE:
        return "DOUBLE"
    if column in _DATE:
        return "DATE"
    if column in _TIMESTAMPTZ:
        return "TIMESTAMPTZ"
    if column in _BOOLEAN:
        return "BOOLEAN"
    return "VARCHAR"


def _utc(value: Any) -> Any:
    if value is None or pd.isna(value):
        return None
    stamp = pd.Timestamp(value)
    return stamp.tz_localize("UTC") if stamp.tzinfo is None else stamp.tz_convert("UTC")


class DipSweepStore:
    """Append bounded evaluation batches directly to the output database."""

    trade_columns = PARAMETER_TRADE_COLUMNS
    audit_columns = CANDIDATE_AUDIT_COLUMNS

    def __init__(self, output_path: Path) -> None:
        self.output_path = output_path.expanduser().resolve()
        self.output_path.parent.mkdir(parents=True, exist_ok=True)
        self.output_path.unlink(missing_ok=True)
        Path(f"{self.output_path}.wal").unlink(missing_ok=True)
        self.connection = duckdb.connect(str(self.output_path))
        self._closed = False
        self._published = False
        try:
            self._create_schema()
        except Exception:
            self.abort()
            raise

    def _create_schema(self) -> None:
        for name, columns in (
            ("parameter_results", PARAMETER_RESULT_COLUMNS),
            ("parameter_trades", self.trade_columns),
            ("candidate_selection_audit", self.audit_columns),
            ("symbol_history_coverage", COVERAGE_COLUMNS),
            ("evaluation_issues", ISSUE_COLUMNS),
            ("sweep_metadata", METADATA_COLUMNS),
        ):
            definitions = ", ".join(f'"{column}" {_column_type(column)}' for column in columns)
            self.connection.execute(f'CREATE TABLE "{name}" ({definitions})')
        self.connection.execute("CREATE UNIQUE INDEX result_identity_idx ON parameter_results(parameter_id)")
        self.connection.execute("CREATE UNIQUE INDEX trade_identity_idx ON parameter_trades(parameter_trade_id)")
        self.connection.execute("CREATE UNIQUE INDEX trade_canonical_idx ON parameter_trades(trade_id)")
        self.connection.execute("CREATE UNIQUE INDEX audit_event_idx ON candidate_selection_audit(event_id)")
        self.connection.execute("CREATE UNIQUE INDEX coverage_symbol_idx ON symbol_history_coverage(symbol)")
        self.connection.execute("CREATE UNIQUE INDEX issue_identity_idx ON evaluation_issues(parameter_id)")

    def _create_lookup_indexes(self) -> None:
        # Identity constraints stay active during ingestion. These non-unique
        # reader indexes are built only after the final evaluation batch.
        for name, table, columns in _LOOKUP_INDEXES:
            self.connection.execute(f"CREATE INDEX {name} ON {table}({columns})")

    def _append(self, table: str, records: Sequence[Mapping[str, Any]], columns: Sequence[str]) -> None:
        if not records:
            return
        frame = pd.DataFrame.from_records(records, columns=columns)
        for column in ("parameter_id", "parameter_trade_id", "trade_id", "run_id",
                       "source_event_id", "event_id", "blocking_event_id"):
            if column in frame:
                frame[column] = frame[column].map(compact_stable_id)
        for column in _TIMESTAMPTZ.intersection(frame.columns):
            frame[column] = frame[column].map(_utc)
        registration = f"{table}_batch"
        self.connection.register(registration, frame)
        try:
            self.connection.execute(f'INSERT INTO "{table}" BY NAME SELECT * FROM "{registration}"')
        finally:
            self.connection.unregister(registration)

    def append_coverage(self, coverage: Mapping[str, Any]) -> None:
        self._append("symbol_history_coverage", [coverage], COVERAGE_COLUMNS)

    def append_evaluation(
        self, result: Mapping[str, Any], trades: Sequence[Mapping[str, Any]],
        decisions: Sequence[Mapping[str, Any]],
    ) -> None:
        self.append_evaluations([(result, trades, decisions)])

    def append_evaluations(
        self, batches: Sequence[tuple[Mapping[str, Any], Sequence[Mapping[str, Any]],
                                     Sequence[Mapping[str, Any]]]],
    ) -> None:
        if not batches:
            return
        for result, trades, decisions in batches:
            if result["candidate_count"] != len(decisions) or result["selected_count"] != len(trades):
                raise ValueError("evaluation counts disagree with candidate/trade batches")
            if result["suppressed_count"] != sum(row["selection_status"] == "suppressed" for row in decisions):
                raise ValueError("suppression count disagrees with candidate audit")
        self.connection.execute("BEGIN TRANSACTION")
        try:
            self._append("parameter_results", [batch[0] for batch in batches], PARAMETER_RESULT_COLUMNS)
            self._append("parameter_trades", [trade for _, trades, _ in batches for trade in trades], self.trade_columns)
            self._append("candidate_selection_audit", [row for _, _, decisions in batches for row in decisions], self.audit_columns)
            self.connection.execute("COMMIT")
        except Exception:
            self.connection.execute("ROLLBACK")
            raise

    def append_issue(self, issue: Mapping[str, Any]) -> None:
        self.append_issues([issue])

    def append_issues(self, issues: Sequence[Mapping[str, Any]]) -> None:
        if any(issue["evaluation_status"] not in {"skipped", "failed"} for issue in issues):
            raise ValueError("evaluation issue must be skipped or failed")
        self._append("evaluation_issues", issues, ISSUE_COLUMNS)

    @staticmethod
    def validate(connection: duckdb.DuckDBPyConnection) -> None:
        indexes = {
            name: (table, unique, expressions)
            for name, table, unique, expressions in connection.execute(
                "SELECT index_name,table_name,is_unique,expressions FROM duckdb_indexes() "
                "WHERE schema_name='main' AND database_name=current_database()"
            ).fetchall()
        }
        for name, table, columns in _LOOKUP_INDEXES:
            if indexes.get(name) != (table, False, f"[{columns}]"):
                raise ValueError(f"missing or invalid lookup index: {name}")
        meta = connection.execute("SELECT * FROM sweep_metadata").df()
        if len(meta) != 1:
            raise ValueError("sweep_metadata must contain exactly one row")
        row = meta.iloc[0]
        if row["storage_schema_version"] != STORAGE_SCHEMA_VERSION or row["methodology_version"] != METHODOLOGY_VERSION:
            raise ValueError("unsupported sweep schema or methodology version")
        if row["return_basis"] != RETURN_BASIS or row["cost_treatment"] != COST_TREATMENT:
            raise ValueError("unsupported return basis or cost treatment")
        expected_status = (
            "partial" if row["failed_evaluations"] else
            "completed_with_skips" if row["skipped_evaluations"] else "completed"
        )
        if row["completion_status"] != expected_status:
            raise ValueError("sweep completion status disagrees with evaluation issues")
        counts = {
            table: connection.execute(f"SELECT count(*) FROM {table}").fetchone()[0]
            for table in ("parameter_results", "parameter_trades", "candidate_selection_audit",
                          "symbol_history_coverage", "evaluation_issues")
        }
        issues = connection.execute(
            "SELECT evaluation_status, count(*) FROM evaluation_issues GROUP BY 1"
        ).fetchall()
        issue_counts = dict(issues)
        if counts["parameter_results"] != row["completed_evaluations"]:
            raise ValueError("metadata parameter result count mismatch")
        if counts["evaluation_issues"] != row["skipped_evaluations"] + row["failed_evaluations"]:
            raise ValueError("metadata evaluation issue count mismatch")
        if issue_counts.get("skipped", 0) != row["skipped_evaluations"] or issue_counts.get("failed", 0) != row["failed_evaluations"]:
            raise ValueError("metadata issue status count mismatch")
        if row["expected_evaluations"] != counts["parameter_results"] + counts["evaluation_issues"]:
            raise ValueError("parameter grid is not fully accounted for")
        if counts["symbol_history_coverage"] != row["symbols_in_scope"]:
            raise ValueError("symbol coverage count mismatch")
        if row["symbols_in_scope"] > row["symbols_discovered"] or row["universe_mode"] not in {"all_symbols", "single_symbol"}:
            raise ValueError("invalid sweep universe metadata")
        symbols_with_issues = connection.execute(
            "SELECT count(DISTINCT symbol) FROM evaluation_issues"
        ).fetchone()[0]
        if symbols_with_issues != row["symbols_with_issues"]:
            raise ValueError("symbol issue count mismatch")
        if counts["parameter_trades"] != row["selected_trade_count"] or counts["candidate_selection_audit"] != row["candidate_count"]:
            raise ValueError("metadata trade/audit count mismatch")
        totals = connection.execute(
            """SELECT
                 (SELECT count(*) FROM candidate_selection_audit WHERE selection_status='suppressed'),
                 (SELECT count(*) FROM parameter_trades WHERE status='closed'),
                 (SELECT count(*) FROM parameter_trades WHERE status='open'),
                 (SELECT count(*) FROM symbol_history_coverage WHERE coverage_status='ready')"""
        ).fetchone()
        if totals != (
            row["suppressed_candidate_count"], row["closed_trade_count"],
            row["open_trade_count"], row["symbols_processed"],
        ):
            raise ValueError("metadata status count mismatch")
        bad_result = connection.execute(
            """WITH a AS (
                   SELECT parameter_id, count(*) n,
                          count(*) FILTER (WHERE selection_status='selected') selected,
                          count(*) FILTER (WHERE selection_status='suppressed') suppressed
                   FROM candidate_selection_audit GROUP BY 1
               ), t AS (
                   SELECT parameter_id, count(*) n,
                          count(*) FILTER (WHERE status='closed') closed,
                          count(*) FILTER (WHERE outcome_status='pending') pending,
                          count(*) FILTER (WHERE outcome_status='missing_forward_candle') missing
                   FROM parameter_trades GROUP BY 1
               )
               SELECT count(*) FROM parameter_results r
               LEFT JOIN a USING(parameter_id) LEFT JOIN t USING(parameter_id)
               WHERE r.candidate_count != coalesce(a.n,0)
                  OR r.selected_count != coalesce(a.selected,0)
                  OR r.suppressed_count != coalesce(a.suppressed,0)
                  OR r.selected_count != coalesce(t.n,0)
                  OR r.closed_count != coalesce(t.closed,0)
                  OR r.pending_count != coalesce(t.pending,0)
                  OR r.missing_forward_candle_count != coalesce(t.missing,0)
                  OR r.candidate_count != r.selected_count + r.suppressed_count
                  OR r.selected_count != r.closed_count + r.pending_count + r.missing_forward_candle_count"""
        ).fetchone()[0]
        if bad_result:
            raise ValueError(f"{bad_result} parameter result count reconciliations failed")
        bad_financial = connection.execute(
            """WITH t AS (
                   SELECT parameter_id,
                          sum(entry_notional) FILTER (WHERE status='closed') spent,
                          sum(sale_proceeds) FILTER (WHERE status='closed') proceeds,
                          sum(gross_pnl) FILTER (WHERE status='closed') pnl,
                          avg(gross_return_pct) FILTER (WHERE status='closed') mean_return,
                          median(gross_return_pct) FILTER (WHERE status='closed') median_return,
                          min(gross_return_pct) FILTER (WHERE status='closed') min_return,
                          max(gross_return_pct) FILTER (WHERE status='closed') max_return,
                          stddev_samp(gross_return_pct) FILTER (WHERE status='closed') stddev_return,
                          100.0 * count(*) FILTER (WHERE status='closed' AND gross_return_pct>0)
                            / nullif(count(*) FILTER (WHERE status='closed'),0) win_rate
                   FROM parameter_trades GROUP BY 1
               )
               SELECT count(*) FROM parameter_results r LEFT JOIN t USING(parameter_id)
               WHERE abs(r.total_spent_closed_usdt-coalesce(t.spent,0)) > 1e-8 * greatest(1,abs(r.total_spent_closed_usdt))
                  OR abs(r.total_sale_proceeds_usdt-coalesce(t.proceeds,0)) > 1e-8 * greatest(1,abs(r.total_sale_proceeds_usdt))
                  OR abs(r.gross_pnl_usdt-coalesce(t.pnl,0)) > 1e-8 * greatest(1,abs(r.gross_pnl_usdt))
                  OR (r.mean_return_pct IS NULL) != (t.mean_return IS NULL)
                  OR (r.mean_return_pct IS NOT NULL AND abs(r.mean_return_pct-t.mean_return)>1e-8)
                  OR (r.median_return_pct IS NULL) != (t.median_return IS NULL)
                  OR (r.median_return_pct IS NOT NULL AND abs(r.median_return_pct-t.median_return)>1e-8)
                  OR (r.min_return_pct IS NULL) != (t.min_return IS NULL)
                  OR (r.min_return_pct IS NOT NULL AND abs(r.min_return_pct-t.min_return)>1e-8)
                  OR (r.max_return_pct IS NULL) != (t.max_return IS NULL)
                  OR (r.max_return_pct IS NOT NULL AND abs(r.max_return_pct-t.max_return)>1e-8)
                  OR (r.return_stddev_pct IS NULL) != (t.stddev_return IS NULL)
                  OR (r.return_stddev_pct IS NOT NULL AND abs(r.return_stddev_pct-t.stddev_return)>1e-8)
                  OR (r.win_rate_pct IS NULL) != (t.win_rate IS NULL)
                  OR (r.win_rate_pct IS NOT NULL AND abs(r.win_rate_pct-t.win_rate)>1e-8)
                  OR (r.gross_return_on_spent_capital_pct IS NULL) != (t.spent IS NULL)
                  OR (r.gross_return_on_spent_capital_pct IS NOT NULL AND
                      abs(r.gross_return_on_spent_capital_pct - 100*t.pnl/t.spent)>1e-8)"""
        ).fetchone()[0]
        if bad_financial:
            raise ValueError(f"{bad_financial} parameter result financial reconciliations failed")
        bad_trade = connection.execute(
            """SELECT count(*) FROM parameter_trades t
               LEFT JOIN candidate_selection_audit a
                 ON t.parameter_id=a.parameter_id AND t.source_event_id=a.event_id
               WHERE a.event_id IS NULL OR a.selection_status!='selected'
                  OR t.status != a.trade_status OR t.outcome_status != a.outcome_status
                  OR (t.status='closed') != (t.outcome_status='closed')
                  OR (t.status='closed') != (t.exit_price IS NOT NULL)
                  OR (t.status='closed') != (t.exit_date IS NOT NULL)
                  OR t.fees IS NOT NULL OR t.fee_currency IS NOT NULL
                  OR t.net_pnl IS NOT NULL OR t.net_return_fraction IS NOT NULL
                  OR t.net_return_pct IS NOT NULL"""
        ).fetchone()[0]
        if bad_trade:
            raise ValueError(f"{bad_trade} selected trades lack a consistent candidate decision")
        bad_audit = connection.execute(
            """SELECT count(*) FROM candidate_selection_audit a
               LEFT JOIN candidate_selection_audit b
                 ON a.parameter_id=b.parameter_id AND a.blocking_event_id=b.event_id
               WHERE a.signal_value_pct IS NULL OR NOT isfinite(a.signal_value_pct)
                  OR (a.selection_status='selected' AND
                      (a.blocking_event_id IS NOT NULL OR a.blocking_event_date IS NOT NULL))
                  OR (a.selection_status='suppressed' AND
                      (b.event_id IS NULL OR b.selection_status!='selected'
                       OR a.blocking_event_date != b.event_date OR a.trade_status IS NOT NULL))
                  OR a.selection_status NOT IN ('selected','suppressed')"""
        ).fetchone()[0]
        if bad_audit:
            raise ValueError(f"{bad_audit} candidate decisions lack a valid blocker")
        duplicate = connection.execute(
            """SELECT count(*) FROM parameter_results r JOIN evaluation_issues i
               USING(parameter_id)"""
        ).fetchone()[0]
        if duplicate:
            raise ValueError("parameter identity appears as both result and issue")
        bad_provenance = connection.execute(
            """SELECT
                 (SELECT count(*) FROM parameter_results WHERE source_timeframe!=?
                    OR source_cutoff_utc!=?),
                 (SELECT count(*) FROM symbol_history_coverage WHERE source_timeframe!=?
                    OR source_cutoff_utc!=? OR coverage_status NOT IN ('ready','skipped','failed'))""",
            [row["source_timeframe"], row["source_cutoff_utc"],
             row["source_timeframe"], row["source_cutoff_utc"]],
        ).fetchone()
        if any(bad_provenance):
            raise ValueError("source provenance disagrees with sweep metadata")
        grid = json.loads(row["parameter_grid_json"])
        try:
            requested = {
                (analysis, float(threshold), int(horizon), mode, crossing)
                for analysis in grid["analyses"]
                for threshold in grid["threshold_fractions"]
                for horizon in grid["horizon_days"]
                for mode, crossing in (
                    ((None, None),) if analysis in INTRADAY_ANALYSES
                    else product(grid["vol_signal_modes"], grid["vol_crossings_only"])
                )
            }
        except (KeyError, TypeError, ValueError) as exc:
            raise ValueError("invalid parameter grid metadata") from exc
        minimum_closed_trades = grid.get("minimum_closed_trades", 0)
        if type(minimum_closed_trades) is not int or minimum_closed_trades < 0:
            raise ValueError("invalid minimum closed trades in parameter grid metadata")
        if minimum_closed_trades and connection.execute(
            "SELECT count(*) FROM parameter_results WHERE closed_count IS NULL OR closed_count < ?",
            [minimum_closed_trades],
        ).fetchone()[0]:
            raise ValueError("parameter result below the minimum closed trades")
        symbols = {symbol for (symbol,) in connection.execute(
            "SELECT symbol FROM symbol_history_coverage"
        ).fetchall()}
        if not requested or row["expected_evaluations"] != len(symbols) * len(requested):
            raise ValueError("requested parameter grid size disagrees with metadata")
        combined = """SELECT symbol,analysis,threshold_fraction,horizon_days,signal_mode,crossings_only
            FROM parameter_results UNION ALL SELECT symbol,analysis,threshold_fraction,
            horizon_days,signal_mode,crossings_only FROM evaluation_issues"""
        duplicate_settings = connection.execute(
            f"SELECT count(*) FROM (SELECT symbol,analysis,threshold_fraction,horizon_days,"
            f"signal_mode,crossings_only,count(*) n FROM ({combined}) GROUP BY ALL HAVING n>1)"
        ).fetchone()[0]
        if duplicate_settings:
            raise ValueError("duplicate logical parameter settings")
        cursor = connection.execute(combined)
        while batch := cursor.fetchmany(8192):
            if any(symbol not in symbols or (analysis, threshold, horizon, mode, crossing) not in requested
                   for symbol, analysis, threshold, horizon, mode, crossing in batch):
                raise ValueError("result or issue is outside the requested parameter grid")
        if COMBINED_ANALYSIS in grid["analyses"]:
            overlaps = connection.execute("""WITH selected AS (
                SELECT event_date, lag(forward_date) OVER (PARTITION BY parameter_id
                    ORDER BY event_date,first_touch_open_time_utc,trigger_type) AS previous_exit
                FROM candidate_selection_audit WHERE analysis=? AND selection_status='selected'
            ) SELECT count(*) FROM selected WHERE event_date<=previous_exit""", [COMBINED_ANALYSIS]).fetchone()[0]
            if overlaps:
                raise ValueError("Combined intraday trades overlap")
            invalid_triggers = connection.execute("""SELECT count(*) FROM candidate_selection_audit a
                LEFT JOIN candidate_selection_audit b ON a.parameter_id=b.parameter_id AND a.blocking_event_id=b.event_id
                WHERE a.analysis=? AND (a.trigger_type IS NULL OR a.trigger_type NOT IN ('dip','spike')
                    OR a.first_touch_open_time_utc IS NULL
                    OR (a.trigger_type='dip' AND (a.first_touch_low IS NULL OR a.first_touch_high IS NOT NULL))
                    OR (a.trigger_type='spike' AND (a.first_touch_high IS NULL OR a.first_touch_low IS NOT NULL))
                    OR (a.selection_status='suppressed' AND (a.event_date>b.forward_date
                        OR a.first_touch_open_time_utc<b.first_touch_open_time_utc
                        OR (a.first_touch_open_time_utc=b.first_touch_open_time_utc AND a.trigger_type<b.trigger_type))))
                """, [COMBINED_ANALYSIS]).fetchone()[0]
            if invalid_triggers:
                raise ValueError("Combined intraday signal evidence or cooldown is inconsistent")
            invalid_trades = connection.execute("""SELECT count(*) FROM parameter_trades t
                JOIN candidate_selection_audit a ON t.parameter_id=a.parameter_id AND t.source_event_id=a.event_id
                WHERE a.analysis=? AND t.trigger_type IS DISTINCT FROM a.trigger_type
                """, [COMBINED_ANALYSIS]).fetchone()[0]
            if invalid_trades:
                raise ValueError("Combined intraday trade trigger disagrees with its audit")

    def finalize(self, metadata: Mapping[str, Any]) -> None:
        try:
            self._append("sweep_metadata", [metadata], METADATA_COLUMNS)
            self._create_lookup_indexes()
            self.connection.execute("CHECKPOINT")
            self.connection.close()
            self._closed = True
            with duckdb.connect(str(self.output_path), read_only=True) as inspection:
                self.validate(inspection)
            self._published = True
        except BaseException:
            self.abort()
            raise

    def abort(self) -> None:
        if not self._closed:
            self.connection.close()
            self._closed = True


class SpikeSweepStore(DipSweepStore):
    """Retain the upside touch evidence without changing existing dip artifacts."""

    trade_columns = (*PARAMETER_TRADE_COLUMNS, "first_touch_high", "intraday_spike_pct")
    audit_columns = (*CANDIDATE_AUDIT_COLUMNS, "first_touch_high")


class CombinedIntradaySweepStore(SpikeSweepStore):
    """Record the originating signal alongside both types of touch evidence."""

    trade_columns = (*SpikeSweepStore.trade_columns, "trigger_type")
    audit_columns = (*SpikeSweepStore.audit_columns, "trigger_type")


class VolThresholdSweepStore(DipSweepStore):
    """Keep the directional decision evidence in the variants' own artifacts."""

    trade_columns = (*PARAMETER_TRADE_COLUMNS, *VOL_REFERENCE_COLUMNS)
    audit_columns = (*CANDIDATE_AUDIT_COLUMNS, "position_side", *VOL_REFERENCE_COLUMNS)


def load_ohlcv(
    symbol: str,
    data_dir: Path,
    connection: duckdb.DuckDBPyConnection | None = None,
    *,
    end: datetime | None = None,
    validate_prices: bool = False,
) -> pd.DataFrame:
    owned_connection = None
    if connection is None:
        owned_connection = open_database_for_read(SOURCE_TIMEFRAME, data_dir=data_dir)
        connection = owned_connection
    try:
        df = load_raw_candles(
            SOURCE_TIMEFRAME,
            symbol,
            end=end,
            data_dir=data_dir,
            connection=connection,
        )
    finally:
        if owned_connection is not None:
            owned_connection.close()

    return _prepare_ohlcv(df, symbol, validate_prices=validate_prices)


def _prepare_ohlcv(df: pd.DataFrame, symbol: str, *, validate_prices: bool = False) -> pd.DataFrame:
    if df.empty:
        raise FileNotFoundError(
            f"No stored {SOURCE_TIMEFRAME} candles "
            f"for {symbol.upper()}"
        )

    required_columns = [
        "Open time",
        "Open",
        "High",
        "Low",
        "Close",
    ]
    missing = [
        column
        for column in required_columns
        if column not in df.columns
    ]
    if missing:
        raise ValueError(
            f"{symbol.upper()}@{SOURCE_TIMEFRAME}: missing "
            f"columns {missing}; "
            f"available: {list(df.columns)}"
        )

    out = pd.DataFrame()
    out["open_time"] = pd.to_datetime(
        df["Open time"],
        errors="coerce",
        utc=True,
    ).dt.tz_localize(None)
    out["close"] = pd.to_numeric(
        df["Close"],
        errors="coerce",
    )
    out["open"] = pd.to_numeric(
        df["Open"],
        errors="coerce",
    )
    out["high"] = pd.to_numeric(
        df["High"],
        errors="coerce",
    )
    out["low"] = pd.to_numeric(
        df["Low"],
        errors="coerce",
    )

    if validate_prices:
        _validate_live_bars(out, symbol)

    out = out.dropna(
        subset=[
            "open_time",
            "open",
            "high",
            "low",
            "close",
        ]
    )
    out = (
        out.sort_values("open_time")
        .drop_duplicates("open_time", keep="last")
        .reset_index(drop=True)
    )
    return out


def add_rolling_daily_vol(df: pd.DataFrame, bars_per_day: int) -> pd.DataFrame:
    out = df.copy()
    log_return = np.log(out["close"] / out["close"].shift(1))
    out["rolling_daily_vol"] = log_return.rolling(bars_per_day).std(ddof=1) * np.sqrt(bars_per_day)
    return out


def build_daily_table(df: pd.DataFrame) -> pd.DataFrame:
    working = df.copy()
    if "rolling_daily_vol" not in working.columns:
        working["rolling_daily_vol"] = np.nan
    working["date"] = working["open_time"].dt.floor("D")
    working["is_source_grid_aligned"] = (
        (working["open_time"] - working["date"]) % SOURCE_BAR_DURATION
    ).eq(pd.Timedelta(0))

    daily = (
        working.groupby("date", as_index=False)
        .agg(
            day_open=("open", "first"),
            day_high=("high", "max"),
            day_low=("low", "min"),
            day_close=("close", "last"),
            daily_vol_close=("rolling_daily_vol", "last"),
            daily_vol_max=("rolling_daily_vol", "max"),
            bars=("close", "size"),
            unique_bar_opens=("open_time", "nunique"),
            all_bars_grid_aligned=("is_source_grid_aligned", "all"),
            first_bar_open_time=("open_time", "min"),
            last_bar_open_time=("open_time", "max"),
        )
    )
    daily["date"] = pd.to_datetime(daily["date"])
    expected_last_open = daily["date"] + pd.Timedelta(1, unit="D") - SOURCE_BAR_DURATION
    complete = (
        daily["bars"].eq(BARS_PER_DAY)
        & daily["unique_bar_opens"].eq(BARS_PER_DAY)
        & daily["all_bars_grid_aligned"]
        & daily["first_bar_open_time"].eq(daily["date"])
        & daily["last_bar_open_time"].eq(expected_last_open)
    )
    return daily.loc[complete].drop(
        columns=[
            "unique_bar_opens",
            "all_bars_grid_aligned",
            "first_bar_open_time",
            "last_bar_open_time",
        ]
    ).reset_index(drop=True)


def find_first_threshold_touches(
    bars: pd.DataFrame, daily: pd.DataFrame, threshold: float, *, spike: bool = False,
) -> pd.DataFrame:
    """Find the first 5m threshold touch (low for dips, high for spikes)."""
    extreme = "high" if spike else "low"
    day_entries = daily[["date", "day_open"]].copy()
    day_entries["entry_price"] = (day_entries["day_open"] + day_entries["day_open"] * threshold if spike else
                                  day_entries["day_open"] * (1 - threshold))
    candidates = bars[["open_time", extreme]].copy()
    candidates["date"] = candidates["open_time"].dt.floor("D")
    candidates = candidates.merge(day_entries, on="date", how="inner")
    # One ULP accommodates rounding at an exact upside touch (e.g. 10%).
    hit = (candidates[extreme] >= np.nextafter(candidates["entry_price"], -np.inf) if spike else
           candidates[extreme] <= candidates["entry_price"])
    touched = candidates.loc[hit]
    first = touched.sort_values("open_time", kind="stable").drop_duplicates("date")
    return first[["date", "open_time", extreme, "entry_price"]].rename(
        columns={"open_time": "first_touch_open_time_utc", extreme: f"first_touch_{extreme}"}
    )


def _add_forward_outcome(events: pd.DataFrame, daily: pd.DataFrame) -> pd.DataFrame:
    future_closes = daily[["date", "day_close"]].rename(
        columns={"date": "forward_date", "day_close": "forward_close"}
    )
    events = events.merge(future_closes, on="forward_date", how="left")
    events["has_forward_close"] = events["forward_close"].notna()
    last_complete_date = daily["date"].max()
    events["outcome_status"] = np.select(
        [events["has_forward_close"], events["forward_date"] > last_complete_date],
        ["closed", "pending"],
        default="missing_forward_candle",
    )
    return events


def _add_event_ids(events: pd.DataFrame) -> pd.DataFrame:
    # Iterate only identity fields; boxing the full event frame is costly for
    # every horizon, including combinations with few or no candidates.
    events["event_id"] = [
        stable_id(
            f"{'short' if analysis in SHORT_ANALYSES or position_side == 'short' else 'buy'}-"
            f"{trigger_type if analysis == COMBINED_ANALYSIS else 'spike' if analysis in SPIKE_ANALYSES else 'dip'}-event",
            symbol.upper(), analysis, threshold,
            horizon, event_date.date().isoformat(), signal_mode, crossings_only,
            *((trigger_type,) if analysis == COMBINED_ANALYSIS else ()),
        )
        for symbol, analysis, threshold, horizon, event_date, signal_mode, crossings_only, trigger_type, position_side in zip(
            events["symbol"], events["analysis"], events["threshold"],
            events["horizon_days"], events["event_date"],
            events.get("signal_mode", repeat(None)), events.get("crossings_only", repeat(None)),
            events.get("trigger_type", repeat(None)),
            events.get("position_side", repeat(None)),
        )
    ]
    return events


def build_intraday_drop_events(
    daily: pd.DataFrame,
    first_touches: pd.DataFrame,
    symbol: str,
    threshold: float,
    horizon_days: int,
    trade_notional: float,
) -> pd.DataFrame:
    """Build one evaluation; retain the standalone interface used by live mode."""
    candidates = _prepare_intraday_drop_candidates(
        daily, first_touches, symbol, threshold, trade_notional,
    )
    return _build_intraday_drop_events(
        candidates, daily.set_index("date")["day_close"], horizon_days,
    )


def _prepare_intraday_drop_candidates(
    daily: pd.DataFrame, first_touches: pd.DataFrame, symbol: str,
    threshold: float, trade_notional: float, *, short: bool = False, spike: bool = False,
) -> pd.DataFrame:
    """Prepare symbol/threshold evidence once, without any horizon state."""
    working = daily.copy()
    if spike:
        working["intraday_spike"] = working["day_high"] / working["day_open"] - 1
        working["intraday_spike_pct"] = working["intraday_spike"] * 100
    else:
        working["intraday_drop"] = 1 - working["day_low"] / working["day_open"]
    events = working.merge(first_touches, on="date", how="inner")
    entry_column = "sell_price" if short else "buy_price"
    quantity_column = "quantity_sold" if short else "quantity_bought"
    events = events.rename(columns={"entry_price": entry_column})
    events = events.rename(columns={"date": "event_date", "bars": "event_day_bars"})
    events["symbol"] = symbol
    events["analysis"] = (SHORT_SPIKE_ANALYSIS if short else SPIKE_ANALYSIS) if spike else (
        SHORT_DROP_ANALYSIS if short else "intraday-drop"
    )
    events["threshold"] = threshold
    if not spike:
        events["intraday_drop_pct"] = events["intraday_drop"] * 100
    if short:
        events["day_close_return_from_sell_pct"] = (1 - events["day_close"] / events[entry_column]) * 100
    else:
        events["day_close_return_from_buy_pct"] = (events["day_close"] / events[entry_column] - 1) * 100
    events["trade_notional"] = trade_notional
    events[quantity_column] = events["trade_notional"] / events[entry_column]
    return events


def prepare_combined_intraday_candidates(bars, daily, symbol, threshold, trade_notional):
    """Pool both first-touch signals before any position selection or cooldown."""
    candidates = []
    for spike in (False, True):
        touches = find_first_threshold_touches(bars, daily, threshold, spike=spike)
        events = _prepare_intraday_drop_candidates(
            daily, touches, symbol, threshold, trade_notional, spike=spike,
        )
        events["analysis"] = COMBINED_ANALYSIS
        events["trigger_type"] = "spike" if spike else "dip"
        events["signal_value_pct"] = events["intraday_spike_pct" if spike else "intraday_drop_pct"]
        candidates.append(events)
    return pd.concat(candidates, ignore_index=True, sort=False)


def _build_intraday_drop_events(
    candidates: pd.DataFrame, close_by_date: pd.Series, horizon_days: int,
    *, short: bool = False, spike: bool = False, combined: bool = False,
) -> pd.DataFrame:
    # Each evaluation owns its frame: neither forward calculations nor later
    # selection/evidence mutations may leak into another horizon's candidates.
    events = candidates.copy()
    events["horizon_days"] = horizon_days
    events["forward_date"] = events["event_date"] + pd.to_timedelta(horizon_days, unit="D")
    # Calendar dates, not row offsets: absent complete days must stay missing.
    events["forward_close"] = events["forward_date"].map(close_by_date)
    events["has_forward_close"] = events["forward_close"].notna()
    events["outcome_status"] = np.select(
        [events["has_forward_close"], events["forward_date"] > close_by_date.index.max()],
        ["closed", "pending"], default="missing_forward_candle",
    )
    events = _add_event_ids(events)
    entry_column = "sell_price" if short else "buy_price"
    quantity_column = "quantity_sold" if short else "quantity_bought"
    if short:
        events["forward_price_diff"] = events[entry_column] - events["forward_close"]
        events["forward_return"] = 1 - events["forward_close"] / events[entry_column]
        events["trade_pnl"] = events[quantity_column] * events["forward_price_diff"]
        # The legacy sweep financial columns report capital before and after
        # closing a trade. For a short this is reference notional plus gross P&L,
        # not the cash received when opening the short sale.
        events["sale_proceeds"] = events["trade_notional"] + events["trade_pnl"]
    else:
        events["forward_price_diff"] = events["forward_close"] - events[entry_column]
        events["forward_return"] = events["forward_close"] / events[entry_column] - 1
        events["sale_proceeds"] = events[quantity_column] * events["forward_close"]
        events["trade_pnl"] = events["sale_proceeds"] - events["trade_notional"]
    events["forward_return_pct"] = events["forward_return"] * 100
    events["trade_pnl_pct"] = events["trade_pnl"] / events["trade_notional"] * 100

    ordered_columns = [
        "symbol",
        "analysis",
        "event_date",
        "event_id",
        "first_touch_open_time_utc",
        *(["first_touch_low", "first_touch_high", "trigger_type"] if combined else
          ["first_touch_high" if spike else "first_touch_low"]),
        "day_open",
        "day_high",
        "day_low",
        "day_close",
        *(["intraday_drop_pct", "intraday_spike_pct", "signal_value_pct"] if combined else
          ["intraday_spike_pct" if spike else "intraday_drop_pct"]),
        "threshold",
        entry_column,
        "trade_notional",
        quantity_column,
        "day_close_return_from_sell_pct" if short else "day_close_return_from_buy_pct",
        "horizon_days",
        "forward_date",
        "forward_close",
        "forward_price_diff",
        "forward_return_pct",
        "sale_proceeds",
        "trade_pnl",
        "trade_pnl_pct",
        "has_forward_close",
        "outcome_status",
        "event_day_bars",
    ]
    order = ["event_date", "first_touch_open_time_utc", "trigger_type"] if combined else ["event_date"]
    return events[ordered_columns].sort_values(order, kind="stable").reset_index(drop=True)


def build_vol_threshold_events(
    daily: pd.DataFrame,
    symbol: str,
    threshold: float,
    horizon_days: int,
    signal_mode: str,
    crossings_only: bool,
    trade_notional: float,
    *,
    analysis: str = "vol-threshold",
) -> pd.DataFrame:
    if analysis not in ("vol-threshold", *VOL_VARIANT_ANALYSES):
        raise ValueError(f"Unsupported volatility analysis: {analysis}")
    vol_col = "daily_vol_close" if signal_mode == "day-close" else "daily_vol_max"
    working = daily.copy()
    working["signal_vol"] = working[vol_col]
    working["is_signal"] = working["signal_vol"] > threshold

    if crossings_only:
        previous_signal = working["is_signal"].shift(1, fill_value=False)
        working["is_signal"] = working["is_signal"] & ~previous_signal

    events = working.loc[working["is_signal"], ["date", "day_close", "signal_vol", "bars"]].copy()
    events = events.rename(
        columns={
            "date": "event_date",
            "day_close": "event_close",
            "signal_vol": "event_daily_vol",
            "bars": "event_day_bars",
        }
    )
    events["symbol"] = symbol
    events["analysis"] = analysis
    if analysis in VOL_VARIANT_ANALYSES:
        if analysis == DIRECTIONAL_VOL_ANALYSIS:
            # Look up the exact UTC calendar date, never the third available row.
            events["reference_open_date"] = events["event_date"] - pd.Timedelta(3, unit="D")
            events["reference_open"] = events["reference_open_date"].map(daily.set_index("date")["day_open"])
            valid_reference = np.isfinite(events["reference_open"]) & events["reference_open"].gt(0)
            events = events.loc[valid_reference].copy()
            events["entry_minus_reference_open"] = events["event_close"] - events["reference_open"]
            events["position_side"] = np.where(events["entry_minus_reference_open"].lt(0), "short", "long")
        else:
            events["position_side"] = "short"
        events["sell_price"] = events["event_close"]
    events["threshold"] = threshold
    events["signal_mode"] = signal_mode
    events["crossings_only"] = crossings_only
    events["horizon_days"] = horizon_days
    events["forward_date"] = events["event_date"] + pd.to_timedelta(horizon_days, unit="D")

    events = _add_forward_outcome(events, daily)
    events = _add_event_ids(events)
    events["forward_price_diff"] = events["forward_close"] - events["event_close"]
    events["forward_return"] = events["forward_close"] / events["event_close"] - 1
    events["forward_return_pct"] = events["forward_return"] * 100
    events["event_daily_vol_pct"] = events["event_daily_vol"] * 100
    events["trade_notional"] = trade_notional
    events["quantity_bought"] = events["trade_notional"] / events["event_close"]
    events["sale_proceeds"] = events["quantity_bought"] * events["forward_close"]
    events["trade_pnl"] = events["sale_proceeds"] - events["trade_notional"]
    if analysis in VOL_VARIANT_ANALYSES:
        short = events["position_side"].eq("short")
        events["quantity_sold"] = events["quantity_bought"]
        events.loc[short, "forward_price_diff"] *= -1
        events.loc[short, "forward_return"] *= -1
        events.loc[short, "forward_return_pct"] *= -1
        events.loc[short, "trade_pnl"] = events.loc[short, "quantity_sold"] * events.loc[short, "forward_price_diff"]
        events.loc[short, "sale_proceeds"] = events.loc[short, "trade_notional"] + events.loc[short, "trade_pnl"]
    events["trade_pnl_pct"] = events["trade_pnl"] / events["trade_notional"] * 100

    ordered_columns = [
        "symbol",
        "analysis",
        "event_date",
        "event_id",
        "event_close",
        "event_daily_vol_pct",
        "threshold",
        "trade_notional",
        "quantity_bought",
        "signal_mode",
        "crossings_only",
        "horizon_days",
        "forward_date",
        "forward_close",
        "forward_price_diff",
        "forward_return_pct",
        "sale_proceeds",
        "trade_pnl",
        "trade_pnl_pct",
        "has_forward_close",
        "outcome_status",
        "event_day_bars",
    ]
    if analysis in VOL_VARIANT_ANALYSES:
        ordered_columns.extend(("position_side", "sell_price", "quantity_sold"))
        if analysis == DIRECTIONAL_VOL_ANALYSIS:
            ordered_columns.extend(VOL_REFERENCE_COLUMNS)
    return events[ordered_columns].sort_values("event_date").reset_index(drop=True)


def suppress_signals_during_open_positions(events: pd.DataFrame) -> tuple[pd.DataFrame, int]:
    """Record every candidate's decision within its analysis configuration.

    A signal on the exit date is skipped because an intraday entry could occur
    before the existing position closes at the end of that day.
    """
    # Builders already return chronological rows for one symbol. Keep an owned
    # frame, but avoid sorting and then copying it a second time on that path.
    # Interleaved identities still use the independent cooldowns below.
    if "trigger_type" in events:
        # Across both signal types, the earliest observed 5m touch wins. A
        # same-bar tie has no knowable intrabar order: consistently prefer dip.
        ordered = events.sort_values(["event_date", "symbol", "first_touch_open_time_utc", "trigger_type"],
                                     kind="stable", ignore_index=True)
    elif events["event_date"].is_monotonic_increasing and events["symbol"].nunique(dropna=False) <= 1:
        ordered = events.reset_index(drop=True)
    else:
        ordered = events.sort_values(["event_date", "symbol"], kind="stable", ignore_index=True)
    next_available: dict[tuple, tuple[pd.Timestamp, str, pd.Timestamp]] = {}
    decisions: list[str] = []
    blocking_ids: list[str | None] = []
    blocking_dates: list[pd.Timestamp | None] = []

    # Keep the full frame for the audit, but do not materialize its prices and
    # returns as dictionaries just to decide the inclusive cooldown.
    for (symbol, analysis, threshold, horizon, signal_mode, crossings_only,
         event_date, forward_date, event_id) in zip(
        ordered["symbol"], ordered["analysis"], ordered["threshold"],
        ordered["horizon_days"], ordered.get("signal_mode", repeat(None)),
        ordered.get("crossings_only", repeat(None)), ordered["event_date"],
        ordered["forward_date"], ordered["event_id"],
    ):
        key = (
            symbol, analysis, threshold, horizon,
            None if signal_mode is pd.NA else signal_mode,
            None if crossings_only is pd.NA else crossings_only,
        )
        blocker = next_available.get(key)
        if blocker is not None and event_date <= blocker[0]:
            decisions.append("suppressed")
            blocking_ids.append(blocker[1])
            blocking_dates.append(blocker[2])
            continue
        decisions.append("selected")
        blocking_ids.append(None)
        blocking_dates.append(None)
        next_available[key] = (forward_date, event_id, event_date)

    ordered["selection_status"] = decisions
    ordered["blocking_event_id"] = blocking_ids
    ordered["blocking_event_date"] = blocking_dates
    ordered["trade_status"] = np.where(
        ordered["selection_status"].eq("selected"),
        np.where(ordered["outcome_status"].eq("closed"), "closed", "open"),
        None,
    )
    return ordered, decisions.count("suppressed")


def _available_number(value) -> float | None:
    return float(value) if pd.notna(value) and np.isfinite(value) else None


class CoverageBatch(NamedTuple):
    coverage: dict


class EvaluationBatch(NamedTuple):
    evaluations: list[tuple[dict, list[dict], list[dict]]]


class IssueBatch(NamedTuple):
    issues: list[dict]


class Progress(NamedTuple):
    evaluated: int
    total: int


class SymbolFinished(NamedTuple):
    completed: int = 0
    skipped: int = 0
    failed: int = 0
    error: BaseException | None = None


StreamItem = CoverageBatch | EvaluationBatch | IssueBatch | Progress | SymbolFinished


class _SymbolQueue(Queue[StreamItem]):
    """A bounded FIFO that wakes the coordinator after a successful enqueue."""

    def __init__(self, maxsize: int, ready: Event) -> None:
        super().__init__(maxsize=maxsize)
        self._ready = ready

    def put(self, item: StreamItem, block: bool = True, timeout: float | None = None) -> None:
        super().put(item, block=block, timeout=timeout)
        self._ready.set()


class _SweepCancelled(BaseException):
    """Stop a producer when the coordinator can no longer consume its queue."""


class UnsupportedDipMarket(ValueError):
    """The fixed USDT notional cannot be applied to this source market."""


def _emit(stream: Queue[StreamItem], stop: Event, item: StreamItem) -> None:
    while not stop.is_set():
        try:
            stream.put(item, timeout=0.1)
            return
        except Full:
            continue
    raise _SweepCancelled()


def _consume_symbol_item(
    symbol: str, item: StreamItem, store: DipSweepStore,
) -> SymbolFinished | None:
    if isinstance(item, CoverageBatch):
        store.append_coverage(item.coverage)
    elif isinstance(item, EvaluationBatch):
        store.append_evaluations(item.evaluations)
    elif isinstance(item, IssueBatch):
        store.append_issues(item.issues)
    elif isinstance(item, Progress):
        print(f"  {symbol}: {item.evaluated}/{item.total} combinations evaluated", flush=True)
    elif isinstance(item, SymbolFinished):
        if item.error is not None:
            raise item.error
        return item
    else:
        raise TypeError(f"unexpected stream item for {symbol}: {type(item).__name__}")
    return None


def print_top_parameter_symbols(artifact_path: Path, analysis: str) -> None:
    """Print one best completed parameter set per symbol from the finalized sweep."""
    with closing(duckdb.connect(str(artifact_path), read_only=True)) as connection:
        rows = connection.execute("""
            WITH ranked AS (
                SELECT symbol, threshold_fraction, horizon_days, closed_count,
                       mean_return_pct, worst_mae_pct,
                       row_number() OVER (
                           PARTITION BY symbol
                           ORDER BY mean_return_pct DESC, closed_count DESC,
                                    threshold_fraction, horizon_days, parameter_id
                       ) AS symbol_rank
                FROM parameter_results
                WHERE analysis = ? AND evaluation_status = 'completed'
                      AND closed_count > 0 AND isfinite(mean_return_pct)
            )
            SELECT symbol, threshold_fraction, horizon_days, closed_count,
                   mean_return_pct, worst_mae_pct
            FROM ranked
            WHERE symbol_rank = 1
            ORDER BY mean_return_pct DESC, symbol
            LIMIT 10
        """, [analysis]).fetchall()

    print("\nTop 10 symbols (highest mean closed-trade return per symbol)")
    if not rows:
        print("  No eligible parameter sets with completed trades.")
        return

    symbol_width = max(len("Symbol"), *(len(row[0]) for row in rows))
    print(f"{'Rank':>4}  {'Symbol':<{symbol_width}}  {'Threshold':>10}  {'Hold days':>9}  "
          f"{'Closed trades':>13}  {'Mean return':>13}  {'Worst MAE':>12}")
    for rank, (symbol, threshold, horizon, closed_count, mean_return, worst_mae) in enumerate(rows, 1):
        mae_text = f"{worst_mae:.2f}%" if worst_mae is not None and np.isfinite(worst_mae) else "N/A"
        print(f"{rank:>4}  {symbol:<{symbol_width}}  {threshold:>10.2%}  {horizon:>9}  "
              f"{closed_count:>13,}  {mean_return:>12.2f}%  {mae_text:>12}")


class DipSweep:
    """Shared sweep runner. Each concrete study supplies its own settings."""

    open_database_for_read = staticmethod(open_database_for_read)
    load_ohlcv = staticmethod(load_ohlcv)
    _prepare_ohlcv = staticmethod(_prepare_ohlcv)
    list_symbols = staticmethod(list_symbols)
    load_raw_candles = staticmethod(load_raw_candles)
    db_path_for_interval = staticmethod(db_path_for_interval)
    DipSweepStore = DipSweepStore
    SUPPORTS_LIVE = True

    @property
    def analysis(self) -> str:
        raise NotImplementedError

    def iter_research_histories(self, symbols: Sequence[str], data_dir: Path):
        """Read bounded batches of 5m histories, yielding one frame per worker."""
        try:
            connection = self.open_database_for_read(SOURCE_TIMEFRAME, data_dir=data_dir)
        except Exception as exc:
            for _ in symbols:
                yield exc
            return
        try:
            for start in range(0, len(symbols), self.CANDLE_BATCH_SIZE):
                batch = list(symbols[start:start + self.CANDLE_BATCH_SIZE])
                try:
                    raw = connection.execute("""
                        SELECT symbol, open_time AS "Open time", open AS "Open", high AS "High",
                               low AS "Low", close AS "Close"
                        FROM candles WHERE symbol IN (SELECT unnest(?::VARCHAR[]))
                        ORDER BY symbol, open_time
                    """, [batch]).fetchdf()
                except Exception as exc:
                    for _ in batch:
                        yield exc
                    continue
                print(f"5m data loaded:      {len(raw):,} candles across {raw['symbol'].nunique():,} symbols (batch)", flush=True)
                empty = raw.iloc[:0].drop(columns="symbol")
                grouped = raw.groupby("symbol", sort=False)
                for symbol in batch:
                    yield (grouped.get_group(symbol).drop(columns="symbol").reset_index(drop=True)
                           if symbol in grouped.indices else empty.copy())
                del grouped, raw, empty
        finally:
            connection.close()

    def parameter_grid(self) -> tuple[tuple[str, float, int, str | None, bool | None], ...]:
        raise NotImplementedError

    def prepare_event_builder(self, bars: pd.DataFrame, daily: pd.DataFrame, symbol: str) -> Callable:
        """Prepare mode-specific symbol state and return a per-setting event builder."""
        raise NotImplementedError

    def minimum_symbol_closed_trades(self) -> int:
        """Minimum applied before retaining a symbol's evaluation records."""
        return self.MIN_CLOSED_TRADES

    def create_store(self, artifact_path: Path) -> DipSweepStore:
        return self.DipSweepStore(artifact_path)

    def report_results(self, artifact_path: Path, failed: int) -> None:
        if self.analysis in INTRADAY_ANALYSES:
            if failed:
                print("WARNING: Some evaluations failed; symbol rankings are provisional.")
            print_top_parameter_symbols(artifact_path, self.analysis)

    def make_grid(
        self, options: Sequence[tuple[str | None, bool | None]], *, max_threshold: float | None = None,
    ) -> tuple[tuple[str, float, int, str | None, bool | None], ...]:
        thresholds = tuple(self.THRESHOLDS)
        horizons = tuple(self.HORIZON_DAYS)
        if not thresholds or len(set(thresholds)) != len(thresholds) or any(
            not np.isfinite(x) or x < 0 or (max_threshold is not None and x >= max_threshold)
            for x in thresholds
        ):
            raise ValueError("THRESHOLDS must be distinct, finite, and valid for each analysis")
        if not horizons or len(set(horizons)) != len(horizons) or any(
            type(x) is not int or x < 1 for x in horizons
        ):
            raise ValueError("HORIZON_DAYS must contain distinct positive integer days")
        if not np.isfinite(self.TRADE_NOTIONAL) or self.TRADE_NOTIONAL <= 0 or BARS_PER_DAY < 2:
            raise ValueError("TRADE_NOTIONAL and BARS_PER_DAY must be positive")
        if type(self.MIN_CLOSED_TRADES) is not int or self.MIN_CLOSED_TRADES < 0:
            raise ValueError("MIN_CLOSED_TRADES must be a non-negative integer")
        if self.EVALUATIONS_PER_BATCH < 1 or self.MAX_CANDIDATES_PER_BATCH < 1:
            raise ValueError("batch limits must be positive")
        return tuple(
            (self.analysis, float(threshold), horizon, mode, crossing)
            for threshold, horizon in product(thresholds, horizons)
            for mode, crossing in options
        )

    def source_cutoff(self) -> pd.Timestamp:
        if self.SOURCE_CUTOFF_UTC is None:
            return pd.Timestamp.now(tz="UTC").floor(SOURCE_BAR_DURATION) - SOURCE_BAR_DURATION
        cutoff = pd.Timestamp(self.SOURCE_CUTOFF_UTC)
        return cutoff.tz_localize("UTC") if cutoff.tzinfo is None else cutoff.tz_convert("UTC")

    def parameter_identity(self,
        symbol: str, setting: tuple[str, float, int, str | None, bool | None],
        cutoff: pd.Timestamp,
    ) -> dict:
        analysis, threshold, horizon, signal_mode, crossings_only = setting
        identity = {
            "symbol": symbol.upper(), "analysis": analysis, "threshold_fraction": threshold,
            "horizon_days": horizon, "signal_mode": signal_mode, "crossings_only": crossings_only,
        }
        identity["parameter_id"] = stable_id(
            "dip-parameter", SOURCE_TIMEFRAME, BARS_PER_DAY, cutoff.isoformat(),
            self.TRADE_NOTIONAL, symbol.upper(), analysis, threshold, horizon,
            signal_mode, crossings_only,
        )
        return identity

    def evaluation_records(self,
        symbol: str, setting: tuple[str, float, int, str | None, bool | None],
        cutoff: pd.Timestamp, daily: pd.DataFrame, decisions: pd.DataFrame,
        candle_lows: CandleLows | CandleHighs | None = None,
        candle_highs: CandleHighs | None = None,
    ) -> tuple[dict, list[dict], list[dict], list[dict]]:
        identity = self.parameter_identity(symbol, setting, cutoff)
        selected = decisions.loc[decisions["selection_status"].eq("selected")]
        complete = selected.loc[
            selected["outcome_status"].eq("closed"),
            ["forward_return_pct", "trade_notional", "sale_proceeds", "trade_pnl"],
        ]
        returns = complete["forward_return_pct"]
        spent = float(complete["trade_notional"].sum())
        proceeds = float(complete["sale_proceeds"].sum())
        pnl = float(complete["trade_pnl"].sum())
        result = {
            **identity, "source_timeframe": SOURCE_TIMEFRAME, "source_cutoff_utc": cutoff,
            "history_start_date": daily["date"].min(), "history_end_date": daily["date"].max(),
            "history_complete_days": len(daily), "candidate_count": len(decisions),
            "selected_count": len(selected),
            "suppressed_count": int(decisions["selection_status"].eq("suppressed").sum()),
            "closed_count": len(complete),
            "pending_count": int(selected["outcome_status"].eq("pending").sum()),
            "missing_forward_candle_count": int(selected["outcome_status"].eq("missing_forward_candle").sum()),
            "mean_return_pct": _available_number(returns.mean()),
            "median_return_pct": _available_number(returns.median()),
            "min_return_pct": _available_number(returns.min()),
            "max_return_pct": _available_number(returns.max()),
            "return_stddev_pct": _available_number(returns.std(ddof=1)),
            "win_rate_pct": float((returns > 0).mean() * 100) if len(complete) else None,
            "total_spent_closed_usdt": spent, "total_sale_proceeds_usdt": proceeds,
            "gross_pnl_usdt": pnl,
            "gross_return_on_spent_capital_pct": pnl / spent * 100 if spent else None,
            "trade_notional_usdt": self.TRADE_NOTIONAL, "evaluation_status": "completed",
        }
        is_short = setting[0] in SHORT_ANALYSES
        is_spike = setting[0] in SPIKE_ANALYSES
        is_combined = setting[0] == COMBINED_ANALYSIS
        is_intraday = setting[0] in INTRADAY_ANALYSES
        touch_columns = ("first_touch_low", "first_touch_high") if is_combined else (
            "first_touch_high" if is_spike else "first_touch_low",
        )
        if setting[0] in VOL_VARIANT_ANALYSES:
            canonical_adapter = canonical_vol_threshold_trades
        elif is_combined:
            canonical_adapter = canonical_buy_dip_spike_trades
        elif is_spike:
            canonical_adapter = canonical_short_spike_trades if is_short else canonical_buy_spike_trades
        else:
            canonical_adapter = canonical_short_dip_trades if is_short else canonical_buy_dip_trades
        canonical = canonical_adapter(
            selected, symbol=symbol,
            config_identity={**identity, "source_timeframe": SOURCE_TIMEFRAME,
                             "source_cutoff_utc": cutoff.isoformat(),
                             "bars_per_day": BARS_PER_DAY, "trade_notional_usdt": self.TRADE_NOTIONAL},
        )
        extensions = BUY_DIP_SPIKE_TRADE_EXTENSIONS if is_combined else (
            BUY_SPIKE_TRADE_EXTENSIONS if is_spike else BUY_DIP_TRADE_EXTENSIONS
        )
        validate_trade_records(canonical, extension_columns=extensions)
        by_event = {
            event_id: (
                outcome,
                None if first_touch is pd.NA else first_touch,
                {column: None if value is pd.NA else value for column, value in zip(touch_columns, extremes)},
            )
            for event_id, outcome, first_touch, *extremes in zip(
                selected["event_id"], selected["outcome_status"],
                selected.get("first_touch_open_time_utc", repeat(None)),
                *(selected.get(column, repeat(None)) for column in touch_columns),
            )
        }
        trades = []
        for trade in canonical:
            outcome, first_touch, extremes = by_event[trade["source_event_id"]]
            candle_path = candle_highs if trade["position_side"] == "short" and candle_highs is not None else candle_lows
            mae = (candle_path.trade_mae(trade, first_bar=first_touch if is_intraday else None)
                   if candle_path is not None and (not is_intraday or pd.notna(first_touch)) else None)
            trades.append({
                "parameter_id": identity["parameter_id"],
                "parameter_trade_id": stable_id("dip-parameter-trade", identity["parameter_id"], trade["trade_id"]),
                **trade, "crossings_only": setting[4], "outcome_status": outcome,
                "first_touch_open_time_utc": first_touch,
                **extremes,
                "mae_pct": mae,
            })
        result.update(mae_summary(trades))
        # Iterate only the audit columns, producing the final dictionaries directly
        # instead of first materializing every candidate's full event dictionary.
        audit_columns = {
            "event_id": decisions["event_id"], "event_date": decisions["event_date"],
            "first_touch_open_time_utc": decisions.get("first_touch_open_time_utc", repeat(None)),
            **{column: decisions.get(column, repeat(None)) for column in touch_columns},
            "entry_price": decisions.get("sell_price", decisions.get("buy_price", decisions.get("event_close", repeat(None)))),
            "signal_value_pct": decisions.get("signal_value_pct" if is_combined else "intraday_spike_pct" if is_spike else "intraday_drop_pct", decisions.get("event_daily_vol_pct", repeat(None))),
            "day_open": decisions.get("day_open", repeat(None)),
            "day_high": decisions.get("day_high", repeat(None)),
            "day_low": decisions.get("day_low", repeat(None)),
            "day_close": decisions.get("day_close", decisions.get("event_close", repeat(None))),
            "event_day_bars": decisions["event_day_bars"],
            "forward_date": decisions["forward_date"], "forward_close": decisions["forward_close"],
            "forward_return_pct": decisions["forward_return_pct"],
            "outcome_status": decisions["outcome_status"], "selection_status": decisions["selection_status"],
            "blocking_event_id": decisions["blocking_event_id"],
            "blocking_event_date": decisions["blocking_event_date"], "trade_status": decisions["trade_status"],
        }
        if is_combined:
            audit_columns["trigger_type"] = decisions["trigger_type"]
        if setting[0] in VOL_VARIANT_ANALYSES:
            audit_columns["position_side"] = decisions["position_side"]
        if setting[0] == DIRECTIONAL_VOL_ANALYSIS:
            evidence = selected.set_index("event_id")[list(VOL_REFERENCE_COLUMNS)].to_dict("index")
            for trade in trades:
                trade.update(evidence[trade["source_event_id"]])
            audit_columns.update({column: decisions[column] for column in VOL_REFERENCE_COLUMNS})
        audit = []
        for values in zip(*audit_columns.values()):
            row = identity.copy()
            row.update((name, None if value is pd.NA else value) for name, value in zip(audit_columns, values))
            audit.append(row)
        return result, trades, audit, canonical

    def run_symbol(self,
        symbol: str, data_dir: Path, grid: tuple, cutoff: pd.Timestamp,
        stream: Queue[StreamItem], stop: Event,
        raw_history: pd.DataFrame | Exception | None = None,
    ) -> tuple[int, int, int]:
        """Stream bounded, symbol-local calculations to the coordinator."""
        coverage = {
            "symbol": symbol, "source_timeframe": SOURCE_TIMEFRAME, "source_cutoff_utc": cutoff,
            "raw_first_bar_utc": None, "raw_last_bar_utc": None, "raw_bar_count": 0,
            "complete_first_date": None, "complete_last_date": None, "complete_day_count": 0,
            "incomplete_day_count": 0, "coverage_status": "ready", "error": None,
        }
        try:
            if isinstance(raw_history, Exception):
                raise raw_history
            bars = (self.load_ohlcv(symbol, data_dir) if raw_history is None else
                    self._prepare_ohlcv(raw_history, symbol))
            bars = bars.loc[bars["open_time"] <= cutoff.tz_localize(None)].copy()
            if bars.empty:
                raise FileNotFoundError("no source bars at or before the UTC cutoff")
            coverage["raw_first_bar_utc"] = bars["open_time"].min()
            coverage["raw_last_bar_utc"] = bars["open_time"].max()
            coverage["raw_bar_count"] = len(bars)
            daily = build_daily_table(bars)
            coverage["complete_day_count"] = len(daily)
            coverage["incomplete_day_count"] = bars["open_time"].dt.floor("D").nunique() - len(daily)
            if not daily.empty:
                coverage["complete_first_date"] = daily["date"].min()
                coverage["complete_last_date"] = daily["date"].max()
            else:
                raise FileNotFoundError("no complete UTC days at the source cutoff")
            if not (symbol.endswith("USDT") and len(symbol) > len("USDT")):
                raise UnsupportedDipMarket(
                    f"{symbol}: USDT spot market required for USDT notional"
                )
            build_events = self.prepare_event_builder(bars, daily, symbol)
        except Exception as exc:
            status = "skipped" if isinstance(exc, (FileNotFoundError, UnsupportedDipMarket)) else "failed"
            stage = "market_contract" if isinstance(exc, UnsupportedDipMarket) else "source_history"
            coverage["coverage_status"] = status
            coverage["error"] = str(exc)
            _emit(stream, stop, CoverageBatch(coverage))
            for start in range(0, len(grid), self.EVALUATIONS_PER_BATCH):
                _emit(stream, stop, IssueBatch([{
                    **self.parameter_identity(symbol, setting, cutoff), "evaluation_status": status,
                    "stage": stage, "error_type": type(exc).__name__, "error": str(exc),
                }
                for setting in grid[start:start + self.EVALUATIONS_PER_BATCH]]))
            return 0, len(grid) if status == "skipped" else 0, len(grid) if status == "failed" else 0

        candle_path_type = CandleHighs if self.analysis in SHORT_ANALYSES else CandleLows
        candle_lows = candle_path_type(bars, time_column="open_time", step=SOURCE_BAR_DURATION)
        candle_highs = (CandleHighs(bars, time_column="open_time", step=SOURCE_BAR_DURATION)
                        if self.analysis == DIRECTIONAL_VOL_ANALYSIS else None)
        _emit(stream, stop, CoverageBatch(coverage))
        completed = skipped = failed = 0
        pending_batch = []
        pending_candidates = 0
        pending_skips = []
        for setting_index, setting in enumerate(grid, start=1):
            if stop.is_set():
                raise _SweepCancelled()
            if setting_index > 1 and (setting_index - 1) % 50 == 0:
                _emit(stream, stop, Progress(setting_index - 1, len(grid)))
            try:
                events = build_events(setting)
                decisions, _ = suppress_signals_during_open_positions(events)
                # Count only selected events with completed exits, before building
                # trade records, MAE statistics and per-candidate audit records.
                closed_count = int(decisions["trade_status"].eq("closed").sum())
                minimum = self.minimum_symbol_closed_trades()
                if closed_count < minimum:
                    pending_skips.append({
                        **self.parameter_identity(symbol, setting, cutoff), "evaluation_status": "skipped",
                        "stage": "minimum_closed_trades", "error_type": "InsufficientClosedTrades",
                        "error": f"{closed_count} closed trades; need at least {minimum}",
                    })
                    skipped += 1
                    if len(pending_skips) >= self.EVALUATIONS_PER_BATCH:
                        _emit(stream, stop, IssueBatch(pending_skips))
                        pending_skips = []
                    continue
                result, trades, audit, _ = self.evaluation_records(
                    symbol, setting, cutoff, daily, decisions, candle_lows, candle_highs,
                )
            except Exception as exc:
                _emit(stream, stop, IssueBatch([{
                    **self.parameter_identity(symbol, setting, cutoff), "evaluation_status": "failed",
                    "stage": "evaluation", "error_type": type(exc).__name__, "error": str(exc),
                }]))
                failed += 1
                continue
            pending_batch.append((result, trades, audit))
            pending_candidates += len(audit)
            if (len(pending_batch) >= self.EVALUATIONS_PER_BATCH
                    or pending_candidates >= self.MAX_CANDIDATES_PER_BATCH):
                _emit(stream, stop, EvaluationBatch(pending_batch))
                pending_batch = []
                pending_candidates = 0
            completed += 1
        if pending_batch:
            _emit(stream, stop, EvaluationBatch(pending_batch))
        if pending_skips:
            _emit(stream, stop, IssueBatch(pending_skips))
        return completed, skipped, failed

    def _produce_symbol(self,
        symbol: str, data_dir: Path, grid: tuple, cutoff: pd.Timestamp,
        stream: Queue[StreamItem], stop: Event,
        raw_history: pd.DataFrame | Exception,
    ) -> None:
        try:
            completed, skipped, failed = self.run_symbol(symbol, data_dir, grid, cutoff, stream, stop, raw_history)
        except _SweepCancelled:
            return
        except BaseException as exc:
            _emit(stream, stop, SymbolFinished(error=exc))
            return
        _emit(stream, stop, SymbolFinished(completed, skipped, failed))

    def load_batch_symbols(self, batches_db: Path) -> list[str]:
        """Read the distinct symbol union across every batch and snapshot."""
        batches_db = RESEARCH_PROFILE.require_batch_database(batches_db)
        if not batches_db.is_file():
            raise FileNotFoundError(f"Batch database not found: {batches_db}")
        try:
            with closing(sqlite3.connect(batches_db.as_uri() + "?mode=ro", uri=True)) as connection:
                rows = connection.execute(
                    "SELECT DISTINCT symbol FROM batch_top_symbols ORDER BY symbol"
                ).fetchall()
        except sqlite3.Error as exc:
            raise ValueError(f"Cannot read batch_top_symbols from {batches_db}: {exc}") from exc
        symbols = sorted({normalize_symbol(row[0]) for row in rows})
        if not symbols:
            raise ValueError(f"No symbols in batch_top_symbols in {batches_db}")
        return symbols

    def select_source_symbols(self, data_dir: Path, requested_symbol: str | None) -> tuple[list[str], int]:
        """Use batch membership regardless of the candle root or symbol setting."""
        symbols = self.load_batch_symbols(self.BATCHES_DB)
        if requested_symbol is None:
            return symbols, len(symbols)
        symbol = normalize_symbol(requested_symbol)
        if symbol not in symbols:
            raise ValueError(f"{symbol} is not in the batch universe ({self.BATCHES_DB})")
        connection = self.open_database_for_read(SOURCE_TIMEFRAME, data_dir=data_dir)
        try:
            available_symbols = self.list_symbols(SOURCE_TIMEFRAME, data_dir=data_dir, connection=connection)
            if not available_symbols:
                raise ValueError(f"No symbols found in {SOURCE_TIMEFRAME} DuckDB database")
            if symbol not in available_symbols:
                raise ValueError(f"{symbol} is not in the {SOURCE_TIMEFRAME} DuckDB database")
            return [symbol], len(symbols)
        finally:
            connection.close()

    def main(self) -> None:
        if type(self.MAX_WORKERS) is not int or self.MAX_WORKERS < 1:
            raise ValueError("MAX_WORKERS must be a positive integer")
        grid = self.parameter_grid()
        cutoff = self.source_cutoff()
        data_dir = self.DATA_DIR if self.DATA_DIR.is_absolute() else PROJECT_ROOT / self.DATA_DIR
        output_dir = self.OUTPUT_DIR if self.OUTPUT_DIR.is_absolute() else PROJECT_ROOT / self.OUTPUT_DIR
        artifact_path = output_dir / self.ARTIFACT_OUTPUT_FILENAME
        if artifact_path.resolve() == RESEARCH_PROFILE.require_batch_database(self.BATCHES_DB):
            raise ValueError("Sweep artifact must not replace the batch database")
        symbols, symbols_discovered = self.select_source_symbols(data_dir, self.SYMBOL)

        store = None
        executor = None
        stop = Event()
        ready = Event()
        pending: dict[int, tuple[_SymbolQueue, Future[None], SymbolFinished | None]] = {}
        summaries: dict[int, SymbolFinished] = {}
        next_symbol = 0
        next_summary = 0
        histories = self.iter_research_histories(symbols, data_dir)

        def submit_next() -> None:
            nonlocal next_symbol
            if next_symbol < len(symbols):
                assert executor is not None
                stream = _SymbolQueue(maxsize=self.STREAM_QUEUE_SIZE, ready=ready)
                print(f"[{next_symbol + 1:,}/{len(symbols):,}] {symbols[next_symbol]}: evaluating", flush=True)
                future = executor.submit(
                    self._produce_symbol, symbols[next_symbol], data_dir, grid, cutoff, stream, stop, next(histories),
                )
                future.add_done_callback(lambda _: ready.set())
                pending[next_symbol] = (stream, future, None)
                next_symbol += 1

        try:
            store = self.create_store(artifact_path)
            executor = ThreadPoolExecutor(max_workers=min(self.MAX_WORKERS, len(symbols)))
            completed = skipped = failed = 0
            print(f"{self.analysis} sweep: {len(symbols):,} symbols × {len(grid):,} parameter combinations; cutoff {cutoff}")
            for _ in range(min(self.MAX_WORKERS, len(symbols))):
                submit_next()
            while pending:
                # Clear before scanning so an enqueue/completion during the scan
                # cannot lose its wakeup. Take at most one item per active worker
                # per pass; neither an empty queue nor a busy producer monopolizes
                # the single writer. No payloads move into an unbounded side buffer.
                ready.clear()
                consumed = False
                for index, (stream, future, finished) in list(pending.items()):
                    if finished is not None:
                        if not future.done():
                            continue
                        future.result()  # Also propagate exceptions after a terminal message.
                        completed += finished.completed
                        skipped += finished.skipped
                        failed += finished.failed
                        summaries[index] = finished
                        del pending[index]
                        submit_next()
                        consumed = True
                        continue
                    try:
                        item = stream.get_nowait()
                    except Empty:
                        if not future.done():
                            continue
                        future.result()
                        # The last message may have arrived between get_nowait()
                        # and done(). Recheck only after the producer has exited.
                        try:
                            item = stream.get_nowait()
                        except Empty:
                            raise RuntimeError(
                                f"{symbols[index]} worker ended without a completion record"
                            ) from None
                    finished = _consume_symbol_item(symbols[index], item, store)
                    pending[index] = (stream, future, finished)
                    consumed = True
                    del item
                # Only small completion counters wait for alphabetical reporting;
                # writing and replacement-worker submission never wait for them.
                while next_summary in summaries:
                    finished = summaries.pop(next_summary)
                    print(f"[{next_summary + 1:,}/{len(symbols):,}] {symbols[next_summary]}: "
                          f"{finished.completed} completed, {finished.skipped} skipped, "
                          f"{finished.failed} failed", flush=True)
                    next_summary += 1
                if not consumed:
                    ready.wait(0.1)
            counts = store.connection.execute(
                """SELECT (SELECT count(*) FROM candidate_selection_audit),
                          (SELECT count(*) FROM parameter_trades),
                          (SELECT count(*) FROM candidate_selection_audit WHERE selection_status='suppressed'),
                          (SELECT count(*) FROM parameter_trades WHERE status='closed'),
                          (SELECT count(*) FROM parameter_trades WHERE status='open'),
                          (SELECT count(DISTINCT symbol) FROM evaluation_issues),
                          (SELECT count(*) FROM symbol_history_coverage WHERE coverage_status='ready')"""
            ).fetchone()
            metadata = {
                "storage_schema_version": STORAGE_SCHEMA_VERSION,
                "methodology_version": METHODOLOGY_VERSION,
                "generated_at_utc": pd.Timestamp.now(tz="UTC"),
                "source_timeframe": SOURCE_TIMEFRAME, "source_cutoff_utc": cutoff,
                "return_basis": RETURN_BASIS, "cost_treatment": COST_TREATMENT,
                "parameter_grid_json": json.dumps({
                    "analyses": list(dict.fromkeys(x[0] for x in grid)),
                    "threshold_fractions": list(dict.fromkeys(x[1] for x in grid)),
                    "horizon_days": list(dict.fromkeys(x[2] for x in grid)),
                    "vol_signal_modes": list(dict.fromkeys(x[3] for x in grid if x[3] is not None)),
                    "vol_crossings_only": list(dict.fromkeys(x[4] for x in grid if x[4] is not None)),
                    "trade_notional_usdt": self.TRADE_NOTIONAL, "bars_per_day": BARS_PER_DAY,
                    "minimum_closed_trades": self.minimum_symbol_closed_trades(),
                }, allow_nan=False),
                "completion_status": "partial" if failed else "completed_with_skips" if skipped else "completed",
                "universe_mode": "all_symbols" if self.SYMBOL is None else "single_symbol",
                "symbols_discovered": symbols_discovered, "symbols_in_scope": len(symbols),
                "symbols_processed": counts[6],
                "symbols_with_issues": counts[5], "expected_evaluations": len(symbols) * len(grid),
                "completed_evaluations": completed, "skipped_evaluations": skipped,
                "failed_evaluations": failed, "candidate_count": counts[0],
                "selected_trade_count": counts[1], "suppressed_candidate_count": counts[2],
                "closed_trade_count": counts[3], "open_trade_count": counts[4],
            }
            store.finalize(metadata)
            print(f"Published {artifact_path.resolve()} ({metadata['completion_status']}; "
                  f"{completed:,} results, {counts[1]:,} trades, {counts[0]:,} candidates)")
            self.report_results(artifact_path, failed)
        finally:
            stop.set()
            histories.close()
            for _, future, _ in pending.values():
                future.cancel()
            if executor is not None:
                executor.shutdown(wait=True, cancel_futures=True)
            if store is not None:
                store.abort()


class IntradaySweep(DipSweep):
    """Shared first-touch sweep for pooled producers and historical symbol-level evidence."""

    DATA_DIR = DEFAULT_DATA_DIR
    BATCHES_DB = RESEARCH_PROFILE.batch_db
    SYMBOL = None
    THRESHOLDS = (.1, .15, .20)
    HORIZON_DAYS = (30, 60, 90, 120)
    MIN_CLOSED_TRADES = 41
    TRADE_NOTIONAL = DEFAULT_TRADE_NOTIONAL
    SOURCE_CUTOFF_UTC = None
    OUTPUT_DIR = OUTPUT_DIR
    ARTIFACT_OUTPUT_FILENAME = None
    EVALUATIONS_PER_BATCH = 32
    MAX_CANDIDATES_PER_BATCH = 20_000
    MAX_WORKERS = 20
    STREAM_QUEUE_SIZE = 2
    CANDLE_BATCH_SIZE = 10
    ANALYSIS = "intraday-drop"

    def __init__(self, analysis: str | None = None):
        if self.ARTIFACT_OUTPUT_FILENAME is not None and analysis not in (None, self.ANALYSIS):
            raise ValueError("a configured intraday producer cannot change its analysis")
        self._analysis = self.ANALYSIS if analysis is None else analysis
        filename, store = {
            "intraday-drop": (DROP_ARTIFACT, DipSweepStore),
            SHORT_DROP_ANALYSIS: (SHORT_DROP_ARTIFACT, DipSweepStore),
            SPIKE_ANALYSIS: (SPIKE_ARTIFACT, SpikeSweepStore),
            SHORT_SPIKE_ANALYSIS: (SHORT_SPIKE_ARTIFACT, SpikeSweepStore),
            COMBINED_ANALYSIS: (COMBINED_ARTIFACT, CombinedIntradaySweepStore),
        }[self._analysis]
        self.ARTIFACT_OUTPUT_FILENAME = self.ARTIFACT_OUTPUT_FILENAME or filename
        self.DipSweepStore = store
        self.SUPPORTS_LIVE = self.SUPPORTS_LIVE and self.analysis == "intraday-drop"

    @property
    def analysis(self) -> str:
        return self._analysis

    def parameter_grid(self):
        return self.make_grid(
            ((None, None),), max_threshold=None if self.analysis in SPIKE_ANALYSES else 1.0,
        )

    def prepare_event_builder(self, bars, daily, symbol):
        candidates_by_threshold = {}
        close_by_date = daily.set_index("date")["day_close"]
        spike = self.analysis in SPIKE_ANALYSES
        short = self.analysis in SHORT_ANALYSES
        combined = self.analysis == COMBINED_ANALYSIS

        def build_events(setting):
            _, threshold, horizon, _, _ = setting
            if threshold not in candidates_by_threshold:
                if combined:
                    candidates = prepare_combined_intraday_candidates(
                        bars, daily, symbol, threshold, self.TRADE_NOTIONAL,
                    )
                else:
                    touches = find_first_threshold_touches(bars, daily, threshold, spike=spike)
                    candidates = _prepare_intraday_drop_candidates(
                        daily, touches, symbol, threshold, self.TRADE_NOTIONAL, short=short, spike=spike,
                    )
                candidates_by_threshold[threshold] = candidates
            return _build_intraday_drop_events(
                candidates_by_threshold[threshold], close_by_date, horizon,
                short=short, spike=spike, combined=combined,
            )

        return build_events


class VolThresholdSweep(DipSweep):
    """Shared configuration validation and volatility preparation for variants."""

    SUPPORTS_LIVE = False
    DipSweepStore = VolThresholdSweepStore

    def parameter_grid(self):
        modes = tuple(self.SIGNAL_MODES) if self.SIGNAL_MODES is not None else (self.SIGNAL_MODE,)
        crossings = tuple(self.CROSSINGS_OPTIONS) if self.CROSSINGS_OPTIONS is not None else (self.CROSSINGS_ONLY,)
        if not modes or len(set(modes)) != len(modes) or set(modes) - {"day-close", "intraday-max"}:
            raise ValueError("SIGNAL_MODES must contain distinct supported modes")
        if not crossings or len(set(crossings)) != len(crossings) or any(type(x) is not bool for x in crossings):
            raise ValueError("CROSSINGS_OPTIONS must contain distinct booleans")
        return self.make_grid(tuple(product(modes, crossings)))

    def prepare_event_builder(self, bars, daily, symbol):
        vol_daily = build_daily_table(add_rolling_daily_vol(bars, BARS_PER_DAY))

        def build_events(setting):
            analysis, threshold, horizon, signal_mode, crossings_only = setting
            return build_vol_threshold_events(
                vol_daily, symbol, threshold, horizon, signal_mode, crossings_only,
                self.TRADE_NOTIONAL, analysis=analysis,
            )

        return build_events


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


def load_published_shortlist(path: Path) -> DipPublishedShortlist:
    """Load one content-validated version file without resolving active pointers."""
    resolved = path.expanduser().resolve()
    if resolved.name.lower() == "active.json":
        raise LiveModeError("--shortlist must be an immutable version, not active.json")
    if resolved.suffix.lower() != ".json":
        raise LiveModeError("--shortlist must be an immutable Dip version JSON")
    if not resolved.is_file():
        raise LiveModeError(f"Dip shortlist version file not found: {resolved}")
    try:
        return DipPublishedShortlist.model_validate_json(resolved.read_bytes())
    except (OSError, ValueError, ValidationError) as exc:
        raise LiveModeError(f"Invalid Dip shortlist version {resolved}: {exc}") from exc


def _date_text(value: Any) -> str | None:
    return None if value is None or pd.isna(value) else pd.Timestamp(value).date().isoformat()


def _bar_open_text(value: Any) -> str | None:
    if value is None or pd.isna(value):
        return None
    timestamp = pd.Timestamp(value)
    timestamp = timestamp.tz_localize("UTC") if timestamp.tzinfo is None else timestamp.tz_convert("UTC")
    return timestamp.isoformat().replace("+00:00", "Z")


def _finite_value(value: Any) -> float | None:
    if value is None or pd.isna(value):
        return None
    number = float(value)
    return number if np.isfinite(number) else None


def _live_evidence(parameter: DipParameterIdentity, signal_date: date,
                   cutoff: datetime, bars: pd.DataFrame | None = None,
                   daily: pd.DataFrame | None = None) -> dict[str, Any]:
    signal_timestamp = pd.Timestamp(signal_date)
    observed = 0 if bars is None else int(bars["open_time"].dt.floor("D").eq(signal_timestamp).sum())
    current = (None if daily is None else daily.loc[daily["date"].eq(signal_timestamp)])
    day = None if current is None or current.empty else current.iloc[0]
    return {
        "evaluated_day": signal_date.isoformat(),
        "source_timeframe": SOURCE_TIMEFRAME,
        "source_cutoff_utc": _bar_open_text(cutoff),
        "required_day_bars": BARS_PER_DAY,
        "observed_day_bars": observed,
        "raw_bar_count": 0 if bars is None else int(len(bars)),
        "first_raw_bar_open_utc": None if bars is None or bars.empty else _bar_open_text(bars["open_time"].min()),
        "last_raw_bar_open_utc": None if bars is None or bars.empty else _bar_open_text(bars["open_time"].max()),
        "complete_day_count": 0 if daily is None else int(len(daily)),
        "first_complete_day": None if daily is None or daily.empty else _date_text(daily["date"].min()),
        "last_complete_day": None if daily is None or daily.empty else _date_text(daily["date"].max()),
        "day_open": None if day is None else _finite_value(day["day_open"]),
        "day_high": None if day is None else _finite_value(day["day_high"]),
        "day_low": None if day is None else _finite_value(day["day_low"]),
        "day_close": None if day is None else _finite_value(day["day_close"]),
        "threshold_fraction": parameter.threshold_fraction,
        "signal_mode": parameter.signal_mode,
        "crossings_only": parameter.crossings_only,
        "daily_volatility_fraction": None,
        "prior_raw_state": None,
        "raw_threshold_above": None,
        "raw_condition": None,
        "selection_status": None,
        "first_touch_bar_open_utc": None,
        "first_touch_low": None,
        "historical_threshold_entry_price": None,
        "expected_forward_date": None,
        "event_outcome_status": None,
        "blocker_event_id": None,
        "blocker_event_date": None,
        "blocked_through_date": None,
    }


def _parameter_evidence(common: dict[str, Any], parameter: DipParameterIdentity) -> dict[str, Any]:
    return {**common, "threshold_fraction": parameter.threshold_fraction,
            "signal_mode": parameter.signal_mode, "crossings_only": parameter.crossings_only}


def _unavailable(parameter: DipParameterIdentity, code: str, reason: str,
                 evidence: dict[str, Any], candle_date: date | None = None) -> DipLiveEvaluationResult:
    return DipLiveEvaluationResult(
        parameter=parameter, latest_completed_candle_date=candle_date,
        state="UNAVAILABLE", reason_code=code, reason=reason, evidence=evidence,
    )


def _validate_live_bars(bars: pd.DataFrame, symbol: str) -> None:
    prices = bars[["open", "high", "low", "close"]].to_numpy(dtype=float)
    if (bars["open_time"].isna().any() or not np.isfinite(prices).all()
            or (prices <= 0).any()
            or (bars["high"] < bars[["open", "low", "close"]].max(axis=1)).any()
            or (bars["low"] > bars[["open", "high", "close"]].min(axis=1)).any()):
        raise LiveInputUnavailable(f"{symbol}@{SOURCE_TIMEFRAME} has invalid OHLC input")


def _require_live_methodology() -> None:
    if SOURCE_TIMEFRAME != "5m" or BARS_PER_DAY != 288 or SOURCE_BAR_DURATION != pd.Timedelta(5, unit="min"):
        raise LiveModeError("Dip live requires the supported 288-bar UTC 5m methodology")


def evaluate_live_symbol(bars: pd.DataFrame, parameters: Sequence[DipParameterIdentity],
                         signal_date: date, cutoff: datetime, *,
                         trade_notional: float = DEFAULT_TRADE_NOTIONAL) -> list[DipLiveEvaluationResult]:
    """Evaluate exact identities using the sweep's full-history event builders."""
    _require_live_methodology()
    if not parameters:
        return []
    symbol = parameters[0].symbol
    if any(parameter.symbol != symbol for parameter in parameters):
        raise LiveModeError("evaluate_live_symbol requires one market")
    bars = bars.loc[bars["open_time"].le(pd.Timestamp(cutoff).tz_localize(None))].copy()
    bars = bars.sort_values("open_time", kind="stable").reset_index(drop=True)
    _validate_live_bars(bars, symbol)
    daily = build_daily_table(bars) if not bars.empty else pd.DataFrame(columns=["date"])
    signal_timestamp = pd.Timestamp(signal_date)
    latest_date = None if daily.empty else daily["date"].max().date()
    current = daily.loc[daily["date"].eq(signal_timestamp)]
    common_evidence = _live_evidence(parameters[0], signal_date, cutoff, bars, daily)
    if current.empty:
        code = "stale_input" if latest_date is not None and latest_date < signal_date else "missing_input"
        reason = (f"{symbol}: last complete day {latest_date}; need {signal_date} UTC "
                  f"({common_evidence['observed_day_bars']}/{BARS_PER_DAY} bars)"
                  if code == "stale_input" else
                  f"{symbol}: no complete UTC day for {signal_date}")
        return [_unavailable(parameter, code, reason,
                             _parameter_evidence(common_evidence, parameter),
                             latest_date if code == "stale_input" else None)
                for parameter in parameters]

    vol_daily = None
    if any(parameter.analysis == "vol-threshold" for parameter in parameters):
        vol_daily = build_daily_table(add_rolling_daily_vol(bars, BARS_PER_DAY))
    # Resolve shared inputs on first use inside the per-parameter error boundary.
    day_open = None
    close_by_date = None
    vol_position = None
    vol_values: dict[str, tuple[float | None, float | None]] = {}
    touches: dict[tuple[str, float], pd.DataFrame] = {}
    results: list[DipLiveEvaluationResult] = []
    for parameter in parameters:
        evidence = _parameter_evidence(common_evidence, parameter)
        try:
            if parameter.analysis in ("intraday-drop", SPIKE_ANALYSIS, COMBINED_ANALYSIS):
                threshold = parameter.threshold_fraction
                combined = parameter.analysis == COMBINED_ANALYSIS
                spike = parameter.analysis == SPIKE_ANALYSIS
                cache_key = (parameter.analysis, threshold)
                if cache_key not in touches:
                    if combined:
                        touches[cache_key] = prepare_combined_intraday_candidates(
                            bars, daily, symbol, threshold, trade_notional)
                    else:
                        first_touches = find_first_threshold_touches(bars, daily, threshold, spike=spike)
                        touches[cache_key] = _prepare_intraday_drop_candidates(
                            daily, first_touches, symbol, threshold, trade_notional, spike=spike)
                if close_by_date is None:
                    close_by_date = daily.set_index("date")["day_close"]
                events = _build_intraday_drop_events(
                    touches[cache_key], close_by_date,
                    parameter.horizon_days, spike=spike, combined=combined)
                raw_condition = bool(events["event_date"].eq(signal_timestamp).any())
                evidence["raw_condition"] = raw_condition
                if not combined:
                    if day_open is None:
                        day_open = current["day_open"].iat[0]
                    evidence["historical_threshold_entry_price"] = float(
                        day_open * (1 + threshold if spike else 1 - threshold))
            else:
                assert vol_daily is not None
                mode = parameter.signal_mode
                vol_column = "daily_vol_close" if mode == "day-close" else "daily_vol_max"
                if vol_position is None:
                    row_positions = vol_daily.index[vol_daily["date"].eq(signal_timestamp)]
                    vol_position = int(row_positions[0])
                if vol_column not in vol_values:
                    values = vol_daily[vol_column].array
                    vol_values[vol_column] = (
                        _finite_value(values[vol_position]),
                        _finite_value(values[vol_position - 1]) if vol_position > 0 else None,
                    )
                current_vol, previous_vol = vol_values[vol_column]
                evidence["daily_volatility_fraction"] = current_vol
                evidence["prior_raw_state"] = (None if previous_vol is None else
                                                previous_vol > parameter.threshold_fraction)
                if current_vol is None or (parameter.crossings_only and previous_vol is None):
                    results.append(_unavailable(
                        parameter, "missing_input",
                        f"{symbol}: invalid/missing {mode} volatility or prior crossing data on {signal_date}",
                        evidence, signal_date))
                    continue
                above = current_vol > parameter.threshold_fraction
                evidence["raw_threshold_above"] = above
                raw_condition = above and (not parameter.crossings_only or
                                           not evidence["prior_raw_state"])
                evidence["raw_condition"] = raw_condition
                events = build_vol_threshold_events(
                    vol_daily, symbol, parameter.threshold_fraction, parameter.horizon_days,
                    mode, parameter.crossings_only, trade_notional)

            decisions, _ = suppress_signals_during_open_positions(events)
            positions = np.flatnonzero(decisions["event_date"].eq(signal_timestamp))
            if bool(positions.size) != raw_condition:
                raise LiveModeError("current event and raw condition disagree")
            if not positions.size:
                results.append(DipLiveEvaluationResult(
                    parameter=parameter, latest_completed_candle_date=signal_date,
                    state="NO BUY", reason_code="not_triggered",
                    reason="No qualifying event on the latest complete UTC day",
                    evidence=evidence))
                continue

            # Combined days may contain two candidates. Selection has already
            # applied chronological ordering, dip-first ties and the shared cooldown.
            statuses = decisions["selection_status"].array
            position = next((i for i in positions if statuses[i] == "selected"), positions[0])
            status = statuses[position]
            if parameter.analysis in ("intraday-drop", SPIKE_ANALYSIS, COMBINED_ANALYSIS):
                if parameter.analysis == COMBINED_ANALYSIS:
                    trigger = str(decisions["trigger_type"].iat[position])
                else:
                    trigger = "spike" if parameter.analysis == SPIKE_ANALYSIS else "dip"
                evidence["trigger_type"] = trigger
                evidence["first_touch_bar_open_utc"] = _bar_open_text(
                    decisions["first_touch_open_time_utc"].iat[position])
                touch_column = "first_touch_high" if trigger == "spike" else "first_touch_low"
                evidence[touch_column] = float(decisions[touch_column].iat[position])
                evidence["historical_threshold_entry_price"] = float(decisions["buy_price"].iat[position])
            evidence["selection_status"] = str(status)
            evidence["expected_forward_date"] = _date_text(decisions["forward_date"].iat[position])
            evidence["event_outcome_status"] = str(decisions["outcome_status"].iat[position])
            if status == "selected":
                state, code = "BUY", "triggered"
                reason = "Latest completed-day event selected for this horizon"
            elif status == "suppressed":
                state, code = "NO BUY", "overlap_suppressed"
                reason = "Latest event blocked by an active prior event"
                evidence["blocker_event_id"] = str(decisions["blocking_event_id"].iat[position])
                blocking_date = decisions["blocking_event_date"].iat[position]
                evidence["blocker_event_date"] = _date_text(blocking_date)
                evidence["blocked_through_date"] = _date_text(
                    pd.Timestamp(blocking_date) + pd.Timedelta(parameter.horizon_days, unit="D"))
            else:
                raise LiveModeError("unknown candidate selection status")
            results.append(DipLiveEvaluationResult(
                parameter=parameter, latest_completed_candle_date=signal_date,
                state=state, reason_code=code, reason=reason, evidence=evidence))
        except Exception as exc:
            results.append(_unavailable(
                parameter, "evaluation_error", f"{symbol} Dip evaluation failed: {exc}",
                evidence, signal_date))
    return results


def evaluate_live_shortlist(shortlist: DipPublishedShortlist, *, data_dir: Path = DEFAULT_DATA_DIR,
                            trade_notional: float = DEFAULT_TRADE_NOTIONAL,
                            expected_analysis: str | None = None,
                            request_id: str | None = None,
                            clock=utcnow) -> DipLiveEvaluationSnapshot:
    """Read each listed symbol once from the local 5m source and cover every identity."""
    _require_live_methodology()
    shortlist = DipPublishedShortlist.model_validate_json(shortlist.model_dump_json())
    if expected_analysis is not None and any(
        parameter.analysis != expected_analysis for parameter in shortlist.parameters
    ):
        raise LiveModeError(f"Shortlist must contain only {expected_analysis} parameters")
    requested_at = clock()
    request = DipLiveEvaluationRequest(
        request_id=request_id or f"dip-live-{uuid.uuid4().hex}", app_id=shortlist.app_id,
        shortlist_version=shortlist.shortlist_version, requested_at=requested_at)
    signal_date = latest_completed_utc_daily_candle(requested_at)
    cutoff = (pd.Timestamp(signal_date, tz="UTC") + pd.Timedelta(1, unit="D")
              - SOURCE_BAR_DURATION).to_pydatetime()
    end = (pd.Timestamp(signal_date, tz="UTC") + pd.Timedelta(1, unit="D")).to_pydatetime()
    by_symbol: dict[str, list[DipParameterIdentity]] = {}
    for parameter in shortlist.parameters:
        by_symbol.setdefault(parameter.symbol, []).append(parameter)

    result_map: dict[tuple, DipLiveEvaluationResult] = {}
    connection = None
    try:
        try:
            connection = open_database_for_read(SOURCE_TIMEFRAME, data_dir=data_dir)
        except Exception as exc:
            code = "missing_input" if isinstance(exc, FileNotFoundError) else "evaluation_error"
            for parameter in shortlist.parameters:
                result_map[parameter.key] = _unavailable(
                    parameter, code, f"Local {SOURCE_TIMEFRAME} candle store unavailable: {exc}",
                    _live_evidence(parameter, signal_date, cutoff))
        else:
            for symbol, parameters in by_symbol.items():
                try:
                    bars = load_ohlcv(symbol, data_dir, connection, end=end, validate_prices=True)
                    evaluated = evaluate_live_symbol(bars, parameters, signal_date, cutoff,
                                                     trade_notional=trade_notional)
                except Exception as exc:
                    code = ("missing_input" if isinstance(exc, (FileNotFoundError, LiveInputUnavailable))
                            else "evaluation_error")
                    evaluated = [_unavailable(
                        parameter, code, f"{symbol} candle loading/preparation failed: {exc}",
                        _live_evidence(parameter, signal_date, cutoff))
                        for parameter in parameters]
                result_map.update((result.parameter.key, result) for result in evaluated)
    finally:
        if connection is not None:
            connection.close()

    calculated_at = clock()
    if latest_completed_utc_daily_candle(calculated_at) != signal_date:
        raise LiveCutoffChanged("Required completed UTC day changed during evaluation; output was not replaced")
    results = [result_map[parameter.key] for parameter in shortlist.parameters]
    errors = sum(result.reason_code == "evaluation_error" for result in results)
    completion_status = "failed" if errors == len(results) else "partial" if errors else "complete"
    return DipLiveEvaluationSnapshot(
        run_id=f"dip-run-{uuid.uuid4().hex}", request=request, shortlist=shortlist,
        methodology_version=DIP_METHODOLOGY_VERSION, calculated_at=calculated_at,
        completion_status=completion_status, results=results)


def write_live_snapshot(snapshot: DipLiveEvaluationSnapshot, output_path: Path) -> Path:
    """Validate serialized contents, then write the destination directly."""
    destination = output_path.expanduser().resolve()
    validated = DipLiveEvaluationSnapshot.model_validate_json(snapshot.model_dump_json())
    serialized = validated.model_dump_json(indent=2) + "\n"
    destination.parent.mkdir(parents=True, exist_ok=True)
    with destination.open("w", encoding="utf-8", newline="\n") as output:
        output.write(serialized)
    return destination


def build_parser(sweep: DipSweep | None = None) -> argparse.ArgumentParser:
    if sweep is not None and not sweep.SUPPORTS_LIVE:
        parser = argparse.ArgumentParser(description=f"Run the configured {sweep.analysis} research sweep.")
        parser.add_subparsers(dest="command").add_parser(
            "sweep", help="Run the configured research sweep (the no-argument default).",
        )
        return parser
    parser = argparse.ArgumentParser(
        description=(f"Run the configured {sweep.analysis} sweep or live shortlist." if sweep else
                     "Evaluate a previously published Dip shortlist."),
        epilog=(("With no arguments, runs the configured sweep. " if sweep else "") +
                "Live exit 0 means a validated snapshot "
                "was written; inspect completion_status and each result for availability. "
                "Exit 1 means no snapshot; usage errors exit 2."))
    workflows = parser.add_subparsers(dest="command")
    if sweep is not None:
        workflows.add_parser("sweep", help="Run the configured research sweep (the no-argument default).")
    method_description = {
        "intraday-drop": "Intraday-drop uses the first threshold touch.",
        "vol-threshold": "Volatility uses the sweep's rolling signal and crossing rules.",
    }
    signal_description = (method_description[sweep.analysis] if sweep else
                          " ".join(method_description.values()))
    live = workflows.add_parser(
        "live", help="Evaluate exact Dip identities from completed local 5m candles.",
        description=("Read one immutable Dip shortlist and evaluate the previous UTC day "
                     f"from complete aligned 288-bar 5m history. {signal_description} "
                     "Cooldown includes the expected exit date."),
        epilog=("BUY records a selected historical completed-day event, not an available "
                "entry price or order. NO BUY distinguishes no event from overlap; "
                "UNAVAILABLE identifies missing, stale, or failed input. No candles are "
                "downloaded and no research artifacts or trades are written."))
    live.add_argument("--shortlist", type=Path, required=True,
                      help="Immutable Dip version JSON; active.json is not accepted.")
    live.add_argument("--output", type=Path, required=True,
                      help="Destination for the Dip snapshot JSON.")
    live.add_argument("--data-dir", type=Path, default=sweep.DATA_DIR if sweep else DEFAULT_DATA_DIR,
                      help="Existing local candle root (default: Strategies/data). Read-only.")
    live.add_argument("--request-id", default=None,
                      help="Optional stable request identifier; generated when omitted.")
    return parser


def run_live_cli(args: argparse.Namespace, parser: argparse.ArgumentParser,
                 sweep: DipSweep | None = None) -> int:
    shortlist_path = args.shortlist.expanduser().resolve()
    output_path = args.output.expanduser().resolve()
    data_dir = args.data_dir.expanduser().resolve()
    if output_path.suffix.lower() != ".json":
        parser.error("--output must be a .json file")
    if output_path.name.lower() == "active.json":
        parser.error("--output must not replace an active.json pointer")
    if output_path == shortlist_path:
        parser.error("--output must not replace the immutable shortlist manifest")
    artifact_paths = {OUTPUT_DIR / filename for filename in (DROP_ARTIFACT, VOL_ARTIFACT, LEGACY_ARTIFACT)}
    if sweep is not None:
        artifact_paths.add(sweep.OUTPUT_DIR / sweep.ARTIFACT_OUTPUT_FILENAME)
    if output_path in {path.resolve() for path in artifact_paths}:
        parser.error("--output must not replace a research sweep artifact")
    if output_path == db_path_for_interval(SOURCE_TIMEFRAME, data_dir=data_dir).resolve():
        parser.error("--output must not replace the source candle database")
    try:
        shortlist = load_published_shortlist(shortlist_path)
        if output_path == Path(shortlist.source_artifact.artifact_path).expanduser().resolve():
            parser.error("--output must not replace the source research artifact")
        snapshot = evaluate_live_shortlist(shortlist, data_dir=data_dir,
                                           request_id=args.request_id, clock=utcnow,
                                           expected_analysis=sweep.analysis if sweep else None,
                                           trade_notional=sweep.TRADE_NOTIONAL if sweep else DEFAULT_TRADE_NOTIONAL)
        destination = write_live_snapshot(snapshot, output_path)
    except (LiveModeError, ValidationError, OSError, ValueError, duckdb.Error) as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 1
    print(f"Dip live snapshot: {destination} ({snapshot.completion_status}; "
          f"{snapshot.triggered_parameter_count} BUY, "
          f"{sum(result.state == 'NO BUY' for result in snapshot.results)} NO BUY, "
          f"{sum(result.state == 'UNAVAILABLE' for result in snapshot.results)} UNAVAILABLE)")
    return 0


def cli_main(argv: Sequence[str] | None = None, *, sweep: DipSweep | None = None) -> int:
    """Dispatch CLI arguments without exposing them to programmatic main()."""
    parser = build_parser(sweep)
    args = parser.parse_args(sys.argv[1:] if argv is None else list(argv))
    if args.command in (None, "sweep"):
        if sweep is None:
            parser.error("Use one of the independent study scripts to run a sweep")
        sweep.main()
        return 0
    return run_live_cli(args, parser, sweep)


if __name__ == "__main__":
    raise SystemExit(cli_main(sys.argv[1:]))
