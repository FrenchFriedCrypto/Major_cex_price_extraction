"""Read-only, bounded access to the published intraday dip sweep."""
from __future__ import annotations

import hashlib
import json
import math
import os
from collections import deque
from contextlib import contextmanager
from contextvars import ContextVar
from datetime import date, datetime, timezone
from itertools import product
from pathlib import Path
from threading import Lock
from typing import Any, Iterator, Sequence

import duckdb

from core.dip_identity import DipParameterKey, valid_symbol as _valid_symbol
from core.intraday_apps import INTRADAY_APPS, INTRADAY_ANALYSES
from core.study_catalog import STUDY_CATALOG
from .registry import REPO_ROOT
from .research import ResearchUnavailable, ResultPage, _viewer_event, rows_as_dicts

APP_ID = "dip"
METHODOLOGY_VERSION = "dip-sweep.completed-utc-day-first-touch.v2"
SCHEMA_VERSION = 3
RETURN_BASIS = "gross"
COST_TREATMENT = "fees_and_slippage_not_modeled"
DEFAULT_PATH = REPO_ROOT / "regime research" / "output" / INTRADAY_APPS["dip"][2]
SYMBOL_DROP_PATH = DEFAULT_PATH.with_name("intraday_drop_parameter_sweep.duckdb")
VOL_THRESHOLD_PATH = DEFAULT_PATH.with_name("vol_threshold_parameter_sweep.duckdb")
LEGACY_PATH = DEFAULT_PATH.with_name("intraday_dip_parameter_sweep.duckdb")
IDENTITY = ("symbol", "analysis", "threshold_fraction", "horizon_days", "signal_mode", "crossings_only")
REQUIRED = {
    "parameter_results": {*IDENTITY, "parameter_id", "source_timeframe", "source_cutoff_utc", "history_start_date", "history_end_date", "history_complete_days", "candidate_count", "selected_count", "suppressed_count", "closed_count", "pending_count", "missing_forward_candle_count", "mean_return_pct", "median_return_pct", "min_return_pct", "max_return_pct", "return_stddev_pct", "win_rate_pct", "total_spent_closed_usdt", "total_sale_proceeds_usdt", "gross_pnl_usdt", "gross_return_on_spent_capital_pct", "trade_notional_usdt", "evaluation_status"},
    "parameter_trades": {"parameter_id", "parameter_trade_id", "trade_id", "source_event_id", "symbol", "status", "outcome_status", "entry_date", "entry_timestamp_utc", "entry_time_precision", "entry_price", "exit_date", "exit_timestamp_utc", "exit_time_precision", "exit_price", "expected_exit_date", "gross_return_pct", "entry_notional", "sale_proceeds", "gross_pnl", "fees", "fee_currency", "net_pnl", "net_return_fraction", "net_return_pct", "first_touch_open_time_utc", "first_touch_low"},
    "candidate_selection_audit": {*IDENTITY, "parameter_id", "event_id", "event_date", "first_touch_open_time_utc", "first_touch_low", "entry_price", "signal_value_pct", "day_open", "day_high", "day_low", "day_close", "event_day_bars", "forward_date", "forward_close", "forward_return_pct", "outcome_status", "selection_status", "blocking_event_id", "blocking_event_date", "trade_status"},
    "sweep_metadata": {"storage_schema_version", "methodology_version", "generated_at_utc", "source_timeframe", "source_cutoff_utc", "parameter_grid_json", "completion_status", "return_basis", "cost_treatment", "expected_evaluations", "completed_evaluations", "skipped_evaluations", "failed_evaluations", "candidate_count", "selected_trade_count", "suppressed_candidate_count", "closed_trade_count", "open_trade_count", "symbols_in_scope", "symbols_processed", "symbols_with_issues"},
    "symbol_history_coverage": {"symbol", "source_timeframe", "source_cutoff_utc", "raw_first_bar_utc", "raw_last_bar_utc", "raw_bar_count", "complete_first_date", "complete_last_date", "complete_day_count", "incomplete_day_count", "coverage_status", "error"},
    "evaluation_issues": {*IDENTITY, "parameter_id", "evaluation_status", "stage", "error_type", "error"},
}
RESULT_SORTS = {"symbol": "symbol", "analysis": "analysis", "threshold": "threshold_fraction", "horizon": "horizon_days", "selected": "selected_count", "closed": "closed_count", "pending": "pending_count", "missing": "missing_forward_candle_count", "mean": "mean_return_pct", "median": "median_return_pct", "min": "min_return_pct", "max": "max_return_pct", "stddev": "return_stddev_pct", "win": "win_rate_pct", "pnl": "gross_pnl_usdt", "review_state": "review_state"}
NUMERIC_FILTERS = {"mean": "mean_return_pct", "median": "median_return_pct", "min": "min_return_pct", "max": "max_return_pct", "stddev": "return_stddev_pct", "win": "win_rate_pct", "pnl": "gross_pnl_usdt", "threshold": "threshold_fraction", "horizon": "horizon_days"}
HEATMAP_METRICS = {"mean": "mean_return_pct", "median": "median_return_pct", "worst": "min_return_pct", "closed": "closed_count"}
TRADE_SORTS = {"entry": "entry_date", "exit": "exit_date", "return": "gross_return_pct", "status": "status", "id": "parameter_trade_id", "symbol": "symbol"}
TYPED_COLUMNS = {
    "parameter_results": {"threshold_fraction": "DOUBLE", "horizon_days": "BIGINT", "candidate_count": "BIGINT", "mean_return_pct": "DOUBLE", "gross_pnl_usdt": "DOUBLE", "gross_return_on_spent_capital_pct": "DOUBLE", "source_cutoff_utc": "TIMESTAMP WITH TIME ZONE", "crossings_only": "BOOLEAN"},
    "parameter_trades": {"entry_price": "DOUBLE", "gross_return_pct": "DOUBLE", "first_touch_open_time_utc": "TIMESTAMP WITH TIME ZONE", "crossings_only": "BOOLEAN"},
    "candidate_selection_audit": {"first_touch_open_time_utc": "TIMESTAMP WITH TIME ZONE", "signal_value_pct": "DOUBLE", "forward_return_pct": "DOUBLE", "crossings_only": "BOOLEAN"},
    "sweep_metadata": {"storage_schema_version": "BIGINT", "source_cutoff_utc": "TIMESTAMP WITH TIME ZONE"},
}


def _closed_trade_analytics(cursor, total: int, low: float | None, high: float | None) -> dict[str, Any]:
    """Scan every closed outcome; retain only a bounded plot sample."""
    bins = 0 if not total else 1 if low == high else min(20, max(5, math.ceil(math.sqrt(total))))
    distribution = [{"low": low if bins == 1 else low*(1-i/bins) + high*i/bins,
                     "high": high if bins == 1 else low*(1-(i+1)/bins) + high*(i+1)/bins,
                     "count": 0} for i in range(bins)]
    stride = max(1, math.ceil(total / 500))
    rolling: deque[float] = deque(maxlen=10)
    points: list[dict[str, Any]] = []
    bounds = {name: [None, None] for name in ("return_pct", "rolling_mean_pct", "cumulative_pct", "drawdown_pct")}
    cumulative, peak = 1.0, 1.0
    curve_unavailable_from = None
    count = 0
    while batch := cursor.fetchmany(8192):
        for trade_id, entry_date, value in batch:
            count += 1
            value = float(value)
            fraction = ((value/2-low/2)/(high/2-low/2) if not math.isfinite(high-low)
                        else (value-low)/(high-low)) if bins > 1 else 0
            index = min(bins-1, max(0, int(fraction*bins)))
            distribution[index]["count"] += 1
            rolling.append(value)
            rolling_mean = sum(item/len(rolling) for item in rolling)
            if curve_unavailable_from is None:
                next_value = cumulative * (1 + value/100)
                if not math.isfinite(next_value) or next_value < 0 or not math.isfinite((next_value-1)*100):
                    curve_unavailable_from = count
                    cumulative_value = drawdown = None
                else:
                    cumulative = next_value
                    peak = max(peak, cumulative)
                    cumulative_value = (cumulative-1)*100
                    drawdown = (cumulative/peak-1)*100
            else:
                cumulative_value = drawdown = None
            values = {"return_pct": value, "rolling_mean_pct": rolling_mean,
                      "cumulative_pct": cumulative_value, "drawdown_pct": drawdown}
            for name, current in values.items():
                if current is not None:
                    bounds[name][0] = current if bounds[name][0] is None else min(bounds[name][0], current)
                    bounds[name][1] = current if bounds[name][1] is None else max(bounds[name][1], current)
            if count == 1 or count == total or count % stride == 0:
                points.append({"index": count, "trade_id": trade_id, "entry_date": entry_date,
                               "rolling_count": len(rolling), **values})
    return {"total_points": count, "displayed_points": len(points), "downsampled": count > len(points),
            "sample_stride": stride, "rolling_window": 10, "points": points, "bounds": bounds,
            "distribution": distribution, "curve_unavailable_from": curve_unavailable_from,
            "sequence_note": "Chronological selected closed trades; each event compounds on the prior event. Separate parameter sets are alternatives, not one portfolio."}


class DipRepository:
    PRESENCE_BATCH_SIZE = 100
    MAX_PRESENCE_KEYS = 10_000

    def __init__(self, path: str | Path | None = None, *, app_id="dip") -> None:
        self.app_id = app_id
        self.label, self.analyses, filename, env = INTRADAY_APPS[app_id]
        configured = path or os.environ.get(env)
        primary = DEFAULT_PATH.with_name(filename)
        fallbacks = {
            "dip": (SYMBOL_DROP_PATH, VOL_THRESHOLD_PATH, LEGACY_PATH),
            "intraday-dip-spike-combined": (
                primary.with_name("intraday_dip_spike_combined_parameter_sweep.duckdb"),
            ),
        }
        candidate = Path(configured) if configured else next(
            (item for item in (primary, *fallbacks.get(app_id, ())) if item.is_file()),
            primary,
        )
        self.path = (candidate if candidate.is_absolute() else REPO_ROOT / candidate).expanduser().resolve()
        self._validated_fingerprint: tuple[int, ...] | None = None
        self._preview_hashes = ContextVar("dip_preview_hashes", default=None)
        self._preview_hash_lock = Lock()
        self._last_preview_hash = None

    @contextmanager
    def reuse_hashes_for_page_preview(self):
        """Reuse a digest only within one read-only page render."""
        token = self._preview_hashes.set({})
        try:
            yield
        finally:
            self._preview_hashes.reset(token)

    @staticmethod
    def _fingerprint(stat: os.stat_result) -> tuple[int, ...]:
        # Windows may update ctime when a file is opened, so it cannot be used
        # to compare path.stat() with fstat() on the same read handle.
        return (stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns)

    def _current_fingerprint(self) -> tuple[int, ...]:
        try:
            if not self.path.is_file():
                raise OSError("not a file")
            return self._fingerprint(self.path.stat())
        except OSError as exc:
            raise ResearchUnavailable(f"Dip sweep artifact unavailable at {self.path}: {exc}") from exc

    def file_state(self, with_hash: bool = False) -> dict[str, Any]:
        """Read bounded provenance and optionally hash the source incrementally."""
        try:
            stat = self.path.stat()
            if not self.path.is_file():
                raise OSError("not a file")
        except OSError as exc:
            return {"available": False, "path": str(self.path), "error": str(exc),
                    "fingerprint": "missing"}
        marker = self._fingerprint(stat)
        state: dict[str, Any] = {
            "available": True, "path": str(self.path),
            "size_bytes": stat.st_size, "modified_ns": stat.st_mtime_ns,
            "modified_at": datetime.fromtimestamp(stat.st_mtime, timezone.utc).isoformat(),
            "fingerprint": ":".join(map(str, marker)),
        }
        if not with_hash:
            return state
        preview_hashes = self._preview_hashes.get()
        cache_key = (str(self.path), marker)
        lock = self._preview_hash_lock
        with lock:
            cached = preview_hashes.get(cache_key) if preview_hashes is not None else None
            if cached is None and self._last_preview_hash is not None:
                previous_key, previous_hash = self._last_preview_hash
                if previous_key == cache_key:
                    cached = previous_hash
            if cached is not None:
                if preview_hashes is not None:
                    preview_hashes[cache_key] = cached
                state["sha256"] = cached
                return state
            try:
                digest = hashlib.sha256()
                with self.path.open("rb") as source:
                    if self._fingerprint(os.fstat(source.fileno())) != marker:
                        raise ResearchUnavailable("Dip sweep artifact changed during hashing; retry")
                    for block in iter(lambda: source.read(1024 * 1024), b""):
                        digest.update(block)
                    if self._fingerprint(os.fstat(source.fileno())) != marker:
                        raise ResearchUnavailable("Dip sweep artifact changed during hashing; retry")
                if self._current_fingerprint() != marker:
                    raise ResearchUnavailable("Dip sweep artifact changed during hashing; retry")
                state["sha256"] = digest.hexdigest()
                if preview_hashes is not None:
                    preview_hashes[cache_key] = state["sha256"]
                self._last_preview_hash = (cache_key, state["sha256"])
            except OSError as exc:
                state["hash_error"] = str(exc)
        return state

    @contextmanager
    def connection(self) -> Iterator[duckdb.DuckDBPyConnection]:
        try:
            stat = self.path.stat()
            if not self.path.is_file():
                raise OSError("not a file")
            con = duckdb.connect(str(self.path), read_only=True)
        except (OSError, duckdb.Error) as exc:
            raise ResearchUnavailable(f"Dip sweep artifact unavailable at {self.path}: {exc}") from exc
        try:
            con.execute("SET TimeZone='UTC'")
            fingerprint = self._fingerprint(stat)
            if self._current_fingerprint() != fingerprint:
                raise ResearchUnavailable("Dip sweep artifact changed during validation; retry")
            if fingerprint != self._validated_fingerprint:
                self._validate(con)
                if self._current_fingerprint() != fingerprint:
                    raise ResearchUnavailable("Dip sweep artifact changed during validation; retry")
                self._validated_fingerprint = fingerprint
            yield con
            if self._current_fingerprint() != fingerprint:
                raise ResearchUnavailable("Dip sweep artifact changed during query; retry")
        except duckdb.Error as exc:
            raise ResearchUnavailable(f"Dip sweep query failed: {exc}") from exc
        finally:
            con.close()

    def _invalid(self, message: str) -> None:
        study = STUDY_CATALOG[self.app_id]
        guidance = (f"Rebuild with {study.producer}" if study.producer else
                    "Supply a compatible historical spike artifact (no active standalone spike producer)")
        raise ResearchUnavailable(
            f"{self.label} sweep artifact is incompatible: {message}. "
            f"{guidance} and set "
            f"{study.environment} to the compatible artifact if needed."
        )

    def _validate(self, con: duckdb.DuckDBPyConnection) -> None:
        tables = {row[0] for row in con.execute("SELECT table_name FROM information_schema.tables WHERE table_schema='main'").fetchall()}
        missing = sorted(REQUIRED.keys() - tables)
        if missing:
            self._invalid("missing tables: " + ", ".join(missing))
        metadata_columns = {row[0] for row in con.execute('DESCRIBE "sweep_metadata"').fetchall()}
        if "storage_schema_version" not in metadata_columns:
            self._invalid("sweep_metadata.storage_schema_version is missing")
        schema_rows = con.execute("SELECT storage_schema_version FROM sweep_metadata LIMIT 2").fetchall()
        if len(schema_rows) != 1 or schema_rows[0][0] != SCHEMA_VERSION:
            found = schema_rows[0][0] if len(schema_rows) == 1 else "missing or multiple"
            self._invalid(f"storage schema version {found!r}; expected {SCHEMA_VERSION}")
        for table, columns in REQUIRED.items():
            present = {row[0]: row[1] for row in con.execute(f'DESCRIBE "{table}"').fetchall()}
            absent = columns - present.keys()
            if absent:
                self._invalid(f"{table} missing columns: {', '.join(sorted(absent))}")
            for field, expected in TYPED_COLUMNS.get(table, {}).items():
                if present[field] != expected:
                    self._invalid(f"{table}.{field} must be {expected}")
        meta_rows = rows_as_dicts(con.execute("SELECT * FROM sweep_metadata LIMIT 2"))
        if len(meta_rows) != 1:
            self._invalid("sweep_metadata must have one row")
        meta = meta_rows[0]
        if (meta["storage_schema_version"] != SCHEMA_VERSION
            or meta["methodology_version"] != METHODOLOGY_VERSION
            or meta["source_timeframe"] != "5m"
            or meta["source_cutoff_utc"] is None
            or meta["generated_at_utc"] is None):
            self._invalid("unsupported schema or methodology version")
        if meta["return_basis"] != RETURN_BASIS or meta["cost_treatment"] != COST_TREATMENT:
            self._invalid("unsupported return basis or cost treatment")
        try:
            grid = json.loads(meta["parameter_grid_json"])
            if not isinstance(grid, dict) or not {"analyses", "threshold_fractions", "horizon_days",
                                                     "vol_signal_modes", "vol_crossings_only",
                                                     "trade_notional_usdt", "bars_per_day"} <= grid.keys():
                raise ValueError
        except (TypeError, ValueError):
            self._invalid("invalid parameter grid")
        if not grid["analyses"] or not set(grid["analyses"]).issubset(self.analyses):
            self._invalid("parameter analyses belong to another application")
        counts = {table: con.execute(f'SELECT count(*) FROM "{table}"').fetchone()[0] for table in REQUIRED}
        issue_counts = dict(con.execute("SELECT evaluation_status,count(*) FROM evaluation_issues GROUP BY 1").fetchall())
        expected_status = "partial" if meta["failed_evaluations"] else "completed_with_skips" if meta["skipped_evaluations"] else "completed"
        if (meta["completion_status"] != expected_status
            or counts["parameter_results"] != meta["completed_evaluations"]
            or issue_counts.get("skipped", 0) != meta["skipped_evaluations"]
            or issue_counts.get("failed", 0) != meta["failed_evaluations"]
            or counts["evaluation_issues"] != sum(issue_counts.values())
            or meta["expected_evaluations"] != counts["parameter_results"] + counts["evaluation_issues"]
            or counts["parameter_trades"] != meta["selected_trade_count"]
            or counts["candidate_selection_audit"] != meta["candidate_count"]
            or counts["symbol_history_coverage"] != meta["symbols_in_scope"]):
            self._invalid("metadata completion or counts disagree with tables")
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
        except (TypeError, ValueError, KeyError):
            self._invalid("invalid parameter grid")
        symbols = {symbol for (symbol,) in con.execute(
            "SELECT symbol FROM symbol_history_coverage"
        ).fetchall()}
        if not requested or meta["expected_evaluations"] != len(symbols) * len(requested):
            self._invalid("requested parameter grid size disagrees with metadata")
        combined = """SELECT symbol,analysis,threshold_fraction,horizon_days,signal_mode,crossings_only
            FROM parameter_results UNION ALL SELECT symbol,analysis,threshold_fraction,
            horizon_days,signal_mode,crossings_only FROM evaluation_issues"""
        if con.execute(
            f"SELECT count(*) FROM (SELECT symbol,analysis,threshold_fraction,horizon_days,"
            f"signal_mode,crossings_only,count(*) n FROM ({combined}) GROUP BY ALL HAVING n>1)"
        ).fetchone()[0]:
            self._invalid("duplicate logical parameter settings")
        cursor = con.execute(combined)
        while batch := cursor.fetchmany(8192):
            if any(symbol not in symbols or (analysis, threshold, horizon, mode, crossing) not in requested
                   for symbol, analysis, threshold, horizon, mode, crossing in batch):
                self._invalid("result or issue is outside the requested parameter grid")
        totals = con.execute("""SELECT
            (SELECT count(*) FROM candidate_selection_audit WHERE selection_status='suppressed'),
            (SELECT count(*) FROM parameter_trades WHERE status='closed'),
            (SELECT count(*) FROM parameter_trades WHERE status='open'),
            (SELECT count(*) FROM symbol_history_coverage WHERE coverage_status='ready'),
            (SELECT count(DISTINCT symbol) FROM evaluation_issues)""").fetchone()
        if totals != (meta["suppressed_candidate_count"], meta["closed_trade_count"], meta["open_trade_count"], meta["symbols_processed"], meta["symbols_with_issues"]):
            self._invalid("metadata status counts disagree with tables")
        for table, fields in (("parameter_results", "parameter_id"), ("parameter_trades", "parameter_trade_id"), ("parameter_trades", "trade_id"), ("candidate_selection_audit", "event_id"), ("evaluation_issues", "parameter_id"), ("symbol_history_coverage", "symbol")):
            bad = con.execute(f'SELECT count(*)-count(DISTINCT "{fields}"), count(*) FILTER (WHERE "{fields}" IS NULL) FROM "{table}"').fetchone()
            if any(bad):
                self._invalid(f"duplicate or null {table}.{fields}")
        identities = ",".join(IDENTITY)
        for table in ("parameter_results", "evaluation_issues"):
            bad = con.execute(f'SELECT count(*) FROM (SELECT {identities},count(*) n FROM {table} GROUP BY ALL HAVING n>1)').fetchone()[0]
            if bad:
                self._invalid(f"duplicate {table} parameter identity")
        if con.execute("SELECT count(*) FROM parameter_results JOIN evaluation_issues USING(parameter_id)").fetchone()[0]:
            self._invalid("parameter identity is both completed and skipped/failed")
        bad = con.execute("""WITH a AS (SELECT parameter_id,count(*) n,
                count(*) FILTER(WHERE selection_status='selected') selected,
                count(*) FILTER(WHERE selection_status='suppressed') suppressed
                FROM candidate_selection_audit GROUP BY 1),
            t AS (SELECT parameter_id,count(*) n,count(*) FILTER(WHERE status='closed') closed,
                count(*) FILTER(WHERE outcome_status='pending') pending,
                count(*) FILTER(WHERE outcome_status='missing_forward_candle') missing
                FROM parameter_trades GROUP BY 1)
            SELECT count(*) FROM parameter_results r LEFT JOIN a USING(parameter_id) LEFT JOIN t USING(parameter_id)
            WHERE r.evaluation_status!='completed' OR r.candidate_count!=coalesce(a.n,0)
               OR r.selected_count!=coalesce(a.selected,0) OR r.suppressed_count!=coalesce(a.suppressed,0)
               OR r.selected_count!=coalesce(t.n,0) OR r.closed_count!=coalesce(t.closed,0)
               OR r.pending_count!=coalesce(t.pending,0) OR r.missing_forward_candle_count!=coalesce(t.missing,0)
               OR r.candidate_count!=r.selected_count+r.suppressed_count
               OR r.selected_count!=r.closed_count+r.pending_count+r.missing_forward_candle_count""").fetchone()[0]
        if bad:
            self._invalid("parameter counts do not reconcile")
        bad = con.execute("""SELECT count(*) FROM parameter_results
            WHERE symbol IS NULL OR analysis NOT IN ('intraday-drop','vol-threshold','intraday-spike','intraday-dip-spike-combined')
               OR analysis IS NULL OR threshold_fraction IS NULL OR horizon_days IS NULL
               OR NOT isfinite(threshold_fraction) OR threshold_fraction<0
               OR (analysis IN ('intraday-drop','intraday-dip-spike-combined') AND threshold_fraction>=1)
               OR (analysis!='vol-threshold' AND (signal_mode IS NOT NULL OR crossings_only IS NOT NULL))
               OR (analysis='vol-threshold' AND (signal_mode NOT IN ('day-close','intraday-max') OR crossings_only IS NULL))
               OR horizon_days<1 OR trade_notional_usdt IS NULL OR trade_notional_usdt<=0
               OR source_cutoff_utc IS NULL OR history_complete_days<0
               OR candidate_count<0 OR selected_count<0 OR suppressed_count<0
               OR closed_count<0 OR pending_count<0 OR missing_forward_candle_count<0
               OR NOT isfinite(trade_notional_usdt)
               OR NOT isfinite(total_spent_closed_usdt)
               OR NOT isfinite(total_sale_proceeds_usdt)
               OR NOT isfinite(gross_pnl_usdt)
               OR (mean_return_pct IS NOT NULL AND NOT isfinite(mean_return_pct))
               OR (median_return_pct IS NOT NULL AND NOT isfinite(median_return_pct))
               OR (min_return_pct IS NOT NULL AND NOT isfinite(min_return_pct))
               OR (max_return_pct IS NOT NULL AND NOT isfinite(max_return_pct))
               OR (return_stddev_pct IS NOT NULL AND NOT isfinite(return_stddev_pct))
               OR (win_rate_pct IS NOT NULL AND NOT isfinite(win_rate_pct))
               OR (gross_return_on_spent_capital_pct IS NOT NULL AND NOT isfinite(gross_return_on_spent_capital_pct))""").fetchone()[0]
        if bad:
            self._invalid("invalid parameter settings or nonfinite financial values")
        bad = con.execute("""WITH t AS (SELECT parameter_id,
                sum(entry_notional) FILTER(WHERE status='closed') spent,
                sum(sale_proceeds) FILTER(WHERE status='closed') proceeds,
                sum(gross_pnl) FILTER(WHERE status='closed') pnl,
                avg(gross_return_pct) FILTER(WHERE status='closed') mean_return,
                median(gross_return_pct) FILTER(WHERE status='closed') median_return,
                min(gross_return_pct) FILTER(WHERE status='closed') min_return,
                max(gross_return_pct) FILTER(WHERE status='closed') max_return,
                stddev_samp(gross_return_pct) FILTER(WHERE status='closed') stddev_return,
                100.0*count(*) FILTER(WHERE status='closed' AND gross_return_pct>0)
                    /nullif(count(*) FILTER(WHERE status='closed'),0) win_rate
                FROM parameter_trades GROUP BY 1)
            SELECT count(*) FROM parameter_results r LEFT JOIN t USING(parameter_id)
            WHERE abs(r.total_spent_closed_usdt-coalesce(t.spent,0))>1e-8*greatest(1,abs(r.total_spent_closed_usdt))
               OR abs(r.total_sale_proceeds_usdt-coalesce(t.proceeds,0))>1e-8*greatest(1,abs(r.total_sale_proceeds_usdt))
               OR abs(r.gross_pnl_usdt-coalesce(t.pnl,0))>1e-8*greatest(1,abs(r.gross_pnl_usdt))
               OR (r.mean_return_pct IS NULL)!=(t.mean_return IS NULL)
               OR (r.mean_return_pct IS NOT NULL AND abs(r.mean_return_pct-t.mean_return)>1e-8)
               OR (r.median_return_pct IS NULL)!=(t.median_return IS NULL)
               OR (r.median_return_pct IS NOT NULL AND abs(r.median_return_pct-t.median_return)>1e-8)
               OR (r.min_return_pct IS NULL)!=(t.min_return IS NULL)
               OR (r.min_return_pct IS NOT NULL AND abs(r.min_return_pct-t.min_return)>1e-8)
               OR (r.max_return_pct IS NULL)!=(t.max_return IS NULL)
               OR (r.max_return_pct IS NOT NULL AND abs(r.max_return_pct-t.max_return)>1e-8)
               OR (r.return_stddev_pct IS NULL)!=(t.stddev_return IS NULL)
               OR (r.return_stddev_pct IS NOT NULL AND abs(r.return_stddev_pct-t.stddev_return)>1e-8)
               OR (r.win_rate_pct IS NULL)!=(t.win_rate IS NULL)
               OR (r.win_rate_pct IS NOT NULL AND abs(r.win_rate_pct-t.win_rate)>1e-8)
               OR (r.gross_return_on_spent_capital_pct IS NULL)!=(t.spent IS NULL)
               OR (r.gross_return_on_spent_capital_pct IS NOT NULL AND abs(r.gross_return_on_spent_capital_pct-100*t.pnl/t.spent)>1e-8)""").fetchone()[0]
        if bad:
            self._invalid("stored and recalculated statistics disagree")
        bad = con.execute("""SELECT count(*) FROM parameter_trades t
            LEFT JOIN parameter_results r USING(parameter_id)
            LEFT JOIN candidate_selection_audit a ON t.parameter_id=a.parameter_id AND t.source_event_id=a.event_id
            WHERE r.parameter_id IS NULL OR a.event_id IS NULL OR a.selection_status!='selected'
               OR t.status IS NULL OR t.status NOT IN ('open','closed')
               OR t.status!=a.trade_status OR t.outcome_status!=a.outcome_status
               OR t.symbol!=r.symbol OR t.research_horizon_days!=r.horizon_days
               OR t.crossings_only IS DISTINCT FROM r.crossings_only
               OR t.first_touch_open_time_utc IS DISTINCT FROM a.first_touch_open_time_utc
               OR t.first_touch_low IS DISTINCT FROM a.first_touch_low
               OR (t.status='closed')!=(t.outcome_status='closed')
               OR t.outcome_status NOT IN ('closed','pending','missing_forward_candle')
               OR (t.status='closed')!=(t.exit_price IS NOT NULL)
               OR (t.status='closed')!=(t.exit_date IS NOT NULL)
               OR (t.status='open' AND t.exit_timestamp_utc IS NOT NULL)
               OR (t.status='closed')!=(t.gross_return_pct IS NOT NULL)
               OR (t.status='closed')!=(t.gross_pnl IS NOT NULL)
               OR (t.status='closed')!=(t.sale_proceeds IS NOT NULL)
               OR (t.status='open' AND (t.net_pnl IS NOT NULL OR t.exit_reason IS NOT NULL))
               OR (t.status='closed' AND (NOT isfinite(t.gross_return_pct) OR NOT isfinite(t.gross_pnl)))
               OR t.fees IS NOT NULL OR t.fee_currency IS NOT NULL
               OR t.net_pnl IS NOT NULL OR t.net_return_fraction IS NOT NULL
               OR t.net_return_pct IS NOT NULL""").fetchone()[0]
        if bad:
            self._invalid("trade outcome or candidate decision is inconsistent")
        bad = con.execute("""SELECT count(*) FROM candidate_selection_audit a
            LEFT JOIN candidate_selection_audit b ON a.parameter_id=b.parameter_id AND a.blocking_event_id=b.event_id
            LEFT JOIN parameter_results r ON a.parameter_id=r.parameter_id
            WHERE r.parameter_id IS NULL OR a.selection_status NOT IN ('selected','suppressed')
               OR a.outcome_status NOT IN ('closed','pending','missing_forward_candle')
               OR a.event_date IS NULL OR a.forward_date IS NULL OR a.entry_price IS NULL
               OR a.signal_value_pct IS NULL OR NOT isfinite(a.signal_value_pct)
               OR a.event_day_bars IS NULL OR a.event_day_bars<1
               OR (a.analysis='intraday-drop' AND
                   (a.first_touch_open_time_utc IS NULL OR a.first_touch_low IS NULL
                    OR a.day_open IS NULL OR a.day_high IS NULL
                    OR a.day_low IS NULL OR a.day_close IS NULL))
               OR a.symbol!=r.symbol OR a.analysis!=r.analysis
               OR a.threshold_fraction!=r.threshold_fraction OR a.horizon_days!=r.horizon_days
               OR a.signal_mode IS DISTINCT FROM r.signal_mode
               OR a.crossings_only IS DISTINCT FROM r.crossings_only
               OR (a.outcome_status='closed')!=(a.forward_close IS NOT NULL)
               OR (a.outcome_status='closed')!=(a.forward_return_pct IS NOT NULL)
               OR (a.outcome_status='pending' AND a.forward_date<=r.history_end_date)
               OR (a.outcome_status='missing_forward_candle' AND a.forward_date>r.history_end_date)
               OR (a.selection_status='selected' AND (a.blocking_event_id IS NOT NULL OR a.blocking_event_date IS NOT NULL))
               OR (a.selection_status='suppressed' AND (b.event_id IS NULL OR b.selection_status!='selected'
                    OR a.blocking_event_date!=b.event_date OR a.trade_status IS NOT NULL))""").fetchone()[0]
        if bad:
            self._invalid("candidate selection audit is inconsistent")
        provenance = con.execute("""SELECT
            (SELECT count(*) FROM parameter_results WHERE source_timeframe!=? OR source_cutoff_utc!=?),
            (SELECT count(*) FROM symbol_history_coverage WHERE source_timeframe!=? OR source_cutoff_utc!=?
                OR coverage_status NOT IN ('ready','skipped','failed'))""",
            [meta["source_timeframe"], meta["source_cutoff_utc"]]*2).fetchone()
        if any(provenance):
            self._invalid("source provenance disagrees with metadata")
        if self.app_id != "dip":
            for table in ("candidate_selection_audit", "parameter_trades"):
                columns = {row[0] for row in con.execute(f'DESCRIBE "{table}"').fetchall()}
                required = {"first_touch_high"}
                if self.app_id == "intraday-dip-spike-combined":
                    required.add("trigger_type")
                if required - columns:
                    self._invalid(f"{table} lacks directional first-touch evidence")
            trigger = "a.trigger_type" if self.app_id == "intraday-dip-spike-combined" else "'spike'"
            bad = con.execute(f"""SELECT count(*) FROM candidate_selection_audit a
                WHERE {trigger} IS NULL OR {trigger} NOT IN ('dip','spike')
                   OR a.first_touch_open_time_utc IS NULL
                   OR CAST(a.first_touch_open_time_utc AS DATE) != a.event_date
                   OR a.day_open IS NULL OR a.day_open<=0
                   OR NOT isfinite(a.entry_price) OR a.entry_price<=0
                   OR abs(a.entry_price - a.day_open * (1 + CASE WHEN {trigger}='spike'
                       THEN a.threshold_fraction ELSE -a.threshold_fraction END))
                       > 1e-10 * greatest(1,abs(a.entry_price))
                   OR ({trigger}='spike' AND (a.first_touch_high IS NULL
                       OR NOT isfinite(a.first_touch_high)
                       OR a.first_touch_high<nextafter(a.entry_price, '-Infinity'::DOUBLE)))
                   OR ({trigger}='dip' AND (a.first_touch_low IS NULL
                       OR NOT isfinite(a.first_touch_low) OR a.first_touch_low>a.entry_price))""").fetchone()[0]
            if bad:
                self._invalid("invalid directional threshold or first-touch evidence")
            extra = " OR t.trigger_type IS DISTINCT FROM a.trigger_type" if self.app_id == "intraday-dip-spike-combined" else ""
            if con.execute(f"""SELECT count(*) FROM parameter_trades t
                JOIN candidate_selection_audit a ON t.parameter_id=a.parameter_id AND t.source_event_id=a.event_id
                WHERE t.first_touch_high IS DISTINCT FROM a.first_touch_high {extra}""").fetchone()[0]:
                self._invalid("trade and candidate trigger evidence disagree")
            if con.execute("""WITH selected AS (
                SELECT event_date, lag(forward_date) OVER (
                    PARTITION BY parameter_id ORDER BY event_date,first_touch_open_time_utc,event_id) previous_exit
                FROM candidate_selection_audit WHERE selection_status='selected'
            ) SELECT count(*) FROM selected WHERE event_date<=previous_exit""").fetchone()[0]:
                self._invalid("selected intraday positions overlap through the scheduled exit day")

    @staticmethod
    def _where_key(key: DipParameterKey, alias: str = "") -> tuple[str, list[Any]]:
        prefix = alias + "." if alias else ""
        return (f"{prefix}symbol=? AND {prefix}analysis=? AND {prefix}threshold_fraction=? "
                f"AND {prefix}horizon_days=? AND {prefix}signal_mode IS NOT DISTINCT FROM ? "
                f"AND {prefix}crossings_only IS NOT DISTINCT FROM ?",
                [key.symbol, key.analysis, key.threshold_fraction, key.horizon_days, key.signal_mode, key.crossings_only])

    @staticmethod
    def _page(filters: dict[str, Any]) -> tuple[int, int]:
        size = max(1, min(100, int(filters.get("page_size", 25))))
        return max(1, int(filters.get("page", 1))), size

    @staticmethod
    def _filters(filters: dict[str, Any], alias: str = "") -> tuple[str, list[Any]]:
        prefix = alias + "." if alias else ""
        clauses, args = [], []
        for param, field, convert in (("symbols", "symbol", str), ("analyses", "analysis", str),
                                      ("thresholds", "threshold_fraction", float), ("horizons", "horizon_days", int),
                                      ("modes", "signal_mode", str)):
            raw = str(filters.get(param, ""))
            if len(raw) > 1000:
                raise ValueError("filter is too long")
            values = [convert(value.strip()) for value in raw.split(",") if value.strip()]
            if len(values) > 30:
                raise ValueError("too many filter values")
            if ((field == "symbol" and any(not _valid_symbol(value) for value in values))
                or (field == "analysis" and any(value not in {"intraday-drop", "vol-threshold"} for value in values))
                or (field == "signal_mode" and any(value not in {"day-close", "intraday-max"} for value in values))
                or (field == "threshold_fraction" and any(not math.isfinite(value) or value < 0 for value in values))
                or (field == "horizon_days" and any(value < 1 for value in values))):
                raise ValueError(f"invalid {param} filter")
            if values:
                clauses.append(f"{prefix}{field} IN ({','.join('?' for _ in values)})")
                args.extend(values)
        crossing = str(filters.get("crossings", ""))
        if crossing:
            if crossing not in {"true", "false", "none"}:
                raise ValueError("invalid crossings filter")
            clauses.append(f"{prefix}crossings_only IS NULL" if crossing == "none" else f"{prefix}crossings_only=?")
            if crossing != "none":
                args.append(crossing == "true")
        if filters.get("min_closed") not in (None, ""):
            count = int(filters["min_closed"])
            if count < 0:
                raise ValueError("min_closed must be nonnegative")
            clauses.append(f"{prefix}closed_count>=?")
            args.append(count)
        if filters.get("min_selected") not in (None, ""):
            count = int(filters["min_selected"])
            if count < 0:
                raise ValueError("min_selected must be nonnegative")
            clauses.append(f"{prefix}selected_count>=?")
            args.append(count)
        availability = str(filters.get("availability", ""))
        if availability:
            column = {"zero": "selected_count=0", "completed": "closed_count>0",
                      "pending": "pending_count>0", "missing": "missing_forward_candle_count>0"}.get(availability)
            if column is None:
                raise ValueError("invalid availability filter")
            clauses.append(prefix + column)
        for label, field in NUMERIC_FILTERS.items():
            for bound, operator in (("min", ">="), ("max", "<=")):
                name = f"{bound}_{label}"
                if filters.get(name) in (None, ""):
                    continue
                value = float(filters[name])
                if not math.isfinite(value) or (label in {"threshold", "horizon"} and value < 0) or (label == "win" and not 0 <= value <= 100):
                    raise ValueError(f"invalid {name} filter")
                clauses.append(f"{prefix}{field}{operator}?")
                args.append(value)
        query = str(filters.get("q", "")).strip()
        if query:
            if len(query) > 200:
                raise ValueError("search is too long")
            escaped = query.lower().replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
            clauses.append(f"lower({prefix}symbol) LIKE ? ESCAPE '\\'")
            args.append("%" + escaped + "%")
        return (" WHERE " + " AND ".join(clauses) if clauses else ""), args

    def metadata(self) -> dict[str, Any]:
        with self.connection() as con:
            meta = rows_as_dicts(con.execute("SELECT * FROM sweep_metadata"))[0]
        meta["parameter_grid"] = json.loads(meta["parameter_grid_json"])
        return meta

    def filter_options(self) -> dict[str, list[Any]]:
        with self.connection() as con:
            return {label: [row[0] for row in con.execute(f"SELECT DISTINCT {field} FROM parameter_results ORDER BY {field} NULLS FIRST LIMIT 2000").fetchall()]
                    for label, field in (("symbols", "symbol"), ("analyses", "analysis"), ("thresholds", "threshold_fraction"),
                                         ("horizons", "horizon_days"), ("modes", "signal_mode"), ("crossings", "crossings_only"))}

    def overview(self) -> dict[str, Any]:
        try:
            with self.connection() as con:
                meta = rows_as_dicts(con.execute("SELECT * FROM sweep_metadata"))[0]
                counts = rows_as_dicts(con.execute("""SELECT count(*) parameter_count,count(DISTINCT symbol) symbol_count,
                    coalesce(sum(candidate_count),0) candidate_count,coalesce(sum(selected_count),0) selected_count,
                    coalesce(sum(suppressed_count),0) suppressed_count,
                    coalesce(sum(closed_count),0) closed_count,coalesce(sum(pending_count),0) pending_count,
                    coalesce(sum(missing_forward_candle_count),0) missing_forward_candle_count,
                    coalesce(sum(gross_pnl_usdt),0) gross_pnl_usdt,
                    count(*) FILTER(WHERE selected_count=0) zero_event_parameters FROM parameter_results"""))[0]
            return {"available": True, "metadata": meta, "counts": counts, "path": str(self.path)}
        except ResearchUnavailable as exc:
            return {"available": False, "error": str(exc), "path": str(self.path)}

    def _result_selection(self, filters, annotation_keys=None, excluded_keys=None):
        where, args = self._filters(filters)
        fields = tuple(DipParameterKey.__dataclass_fields__)
        for keys, negate in ((annotation_keys, False), (excluded_keys, True)):
            if keys is None or (negate and not keys):
                continue
            # Nullable mode/crossing fields remain part of the exact identity.
            clause = "FALSE"
            if keys:
                values = ','.join('(' + ','.join('?' for _ in fields) + ')' for _ in keys)
                clause = (f"{'NOT ' if negate else ''}EXISTS (SELECT 1 FROM (VALUES {values}) "
                          f"AS k({','.join(fields)}) WHERE " + ' AND '.join(
                              f"parameter_results.{field} IS NOT DISTINCT FROM k.{field}" for field in fields) + ")")
                for key in keys:
                    args.extend(getattr(key, field) for field in fields)
            where += (" AND " if where else " WHERE ") + clause
        sort = RESULT_SORTS.get(str(filters.get("sort", "symbol")))
        direction = str(filters.get("direction", "asc")).lower()
        if sort is None or direction not in {"asc", "desc"}:
            raise ValueError("invalid result sort")
        return where, args, sort, direction

    def matching_result_keys(self, filters, annotation_keys=None, excluded_keys=None):
        self._page(filters)
        where, args, _, _ = self._result_selection(filters, annotation_keys, excluded_keys)
        with self.connection() as con:
            rows = rows_as_dicts(con.execute("SELECT " + ",".join(DipParameterKey.__dataclass_fields__) + " FROM parameter_results" + where, args))
            metadata = rows_as_dicts(con.execute("SELECT * FROM sweep_metadata"))[0]
        return [DipParameterKey.from_row(row) for row in rows], metadata

    def result_page(self, filters: dict[str, Any], annotation_keys: Sequence[DipParameterKey] | None = None,
                    excluded_keys=None, review_states: Sequence[tuple[DipParameterKey, str]] = ()) -> ResultPage:
        where, args, sort, direction = self._result_selection(filters, annotation_keys, excluded_keys)
        page, size = self._page(filters)
        with self.connection() as con:
            total = con.execute(f"SELECT count(*) FROM parameter_results{where}", args).fetchone()[0]
            pages = max(1, (total + size - 1)//size)
            page = min(page, pages)
            if sort == "review_state":
                con.execute("""CREATE TEMP TABLE review_sort AS SELECT symbol, analysis,
                    threshold_fraction, horizon_days, signal_mode, crossings_only,
                    CAST(NULL AS VARCHAR) AS state FROM parameter_results WHERE FALSE""")
                if review_states:
                    con.executemany("INSERT INTO review_sort VALUES (?, ?, ?, ?, ?, ?, ?)", [
                        (key.symbol, key.analysis, key.threshold_fraction, key.horizon_days,
                         key.signal_mode, key.crossings_only, state)
                        for key, state in review_states])
                identity = tuple(DipParameterKey.__dataclass_fields__)
                join = " AND ".join(f"p.{field} IS NOT DISTINCT FROM r.{field}" for field in identity)
                rows = rows_as_dicts(con.execute(
                    f"SELECT p.* FROM (SELECT * FROM parameter_results{where}) p "
                    f"LEFT JOIN review_sort r ON {join} "
                    f"ORDER BY coalesce(r.state, 'candidate') {direction}, p.symbol, p.parameter_id "
                    "LIMIT ? OFFSET ?", [*args, size, (page-1)*size]))
            else:
                rows = rows_as_dicts(con.execute(f"SELECT * FROM parameter_results{where} ORDER BY {sort} {direction} NULLS LAST,parameter_id LIMIT ? OFFSET ?", [*args, size, (page-1)*size]))
        for row in rows:
            row["key"] = DipParameterKey.from_row(row)
        return ResultPage(rows, total, page, pages, size)

    def _result_detail_on(self, con: duckdb.DuckDBPyConnection,
                          key: DipParameterKey) -> dict[str, Any] | None:
        where, args = self._where_key(key)
        rows = rows_as_dicts(con.execute(f"SELECT * FROM parameter_results WHERE {where} LIMIT 1", args))
        if not rows:
            return None
        row = rows[0]
        stats = rows_as_dicts(con.execute("""SELECT count(*) closed_count,
            avg(gross_return_pct) mean_return_pct, median(gross_return_pct) median_return_pct,
            min(gross_return_pct) min_return_pct, max(gross_return_pct) max_return_pct,
            stddev_samp(gross_return_pct) return_stddev_pct,
            100.0*count(*) FILTER(WHERE gross_return_pct>0)/nullif(count(*),0) win_rate_pct,
            coalesce(sum(entry_notional),0) total_spent_closed_usdt,
            coalesce(sum(sale_proceeds),0) total_sale_proceeds_usdt,
            coalesce(sum(gross_pnl),0) gross_pnl_usdt,
            100.0*sum(gross_pnl)/nullif(sum(entry_notional),0) gross_return_on_spent_capital_pct
            FROM parameter_trades WHERE parameter_id=? AND status='closed'""", [row["parameter_id"]]))[0]
        discrepancies = []
        for field, actual in stats.items():
            stored = row.get(field)
            if stored is None or actual is None:
                if stored is not None or actual is not None:
                    discrepancies.append(field)
            elif not math.isclose(float(stored), float(actual), rel_tol=1e-9, abs_tol=1e-7):
                discrepancies.append(field)
        analytics = _closed_trade_analytics(con.execute("""SELECT parameter_trade_id,entry_date,gross_return_pct
            FROM parameter_trades WHERE parameter_id=? AND status='closed'
            ORDER BY entry_date,parameter_trade_id""", [row["parameter_id"]]),
            stats["closed_count"], stats["min_return_pct"], stats["max_return_pct"])
        examples = {}
        for label, order in (("best", "gross_return_pct DESC,entry_date,parameter_trade_id"),
                             ("worst", "gross_return_pct ASC,entry_date,parameter_trade_id"),
                             ("recent", "entry_date DESC,parameter_trade_id DESC")):
            examples[label] = rows_as_dicts(con.execute(
                f"SELECT parameter_trade_id,entry_date,exit_date,gross_return_pct,gross_pnl "
                f"FROM parameter_trades WHERE parameter_id=? AND status='closed' ORDER BY {order} LIMIT 5",
                [row["parameter_id"]]))
        coverage = rows_as_dicts(con.execute(
            "SELECT * FROM symbol_history_coverage WHERE symbol=? LIMIT 1", [row["symbol"]]))
        decisions = rows_as_dicts(con.execute("""SELECT * FROM candidate_selection_audit WHERE parameter_id=?
            ORDER BY event_date,event_id LIMIT 500""", [row["parameter_id"]]))
        row["key"] = key
        return {"summary": {**row, "recalculated_mean_return_pct": stats["mean_return_pct"],
                            "recalculated_gross_pnl_usdt": stats["gross_pnl_usdt"] if stats["closed_count"] else None,
                            "low_sample": 0 < row["closed_count"] < 10},
                "recalculated": stats, "discrepancies": discrepancies,
                "analytics": analytics, "examples": examples, "coverage": coverage[0] if coverage else None,
                "candidate_decisions": decisions,
                "candidate_decisions_truncated": row["candidate_count"] > len(decisions)}

    def result_detail(self, key: DipParameterKey) -> dict[str, Any] | None:
        with self.connection() as con:
            return self._result_detail_on(con, key)

    def candidate_page(self, key: DipParameterKey, filters: dict[str, Any]) -> ResultPage:
        status = str(filters.get("selection_status", ""))
        if status and status not in {"selected", "suppressed"}:
            raise ValueError("invalid candidate selection status")
        page, size = self._page(filters)
        with self.connection() as con:
            predicate, identity_args = self._where_key(key)
            match = con.execute(f"SELECT parameter_id FROM parameter_results WHERE {predicate} LIMIT 1", identity_args).fetchone()
            if match is None:
                raise ValueError("dip parameter not found")
            where = "a.parameter_id=?" + (" AND a.selection_status=?" if status else "")
            args = [match[0], *([status] if status else [])]
            total = con.execute(f"SELECT count(*) FROM candidate_selection_audit a WHERE {where}", args).fetchone()[0]
            pages = max(1, (total + size - 1)//size)
            page = min(page, pages)
            rows = rows_as_dicts(con.execute(f"""SELECT a.*,t.parameter_trade_id FROM candidate_selection_audit a
                LEFT JOIN parameter_trades t ON t.parameter_id=a.parameter_id AND t.source_event_id=a.event_id
                WHERE {where} ORDER BY a.event_date,a.event_id LIMIT ? OFFSET ?""", [*args, size, (page-1)*size]))
        return ResultPage(rows, total, page, pages, size)

    def comparison(self, keys: Sequence[DipParameterKey]) -> list[dict[str, Any]]:
        if len(keys) > 6:
            raise ValueError("compare at most six parameter sets")
        if len({key.token for key in keys}) != len(keys):
            raise ValueError("duplicate dip parameter identity in comparison")
        with self.connection() as con:
            details = []
            for key in keys:
                detail = self._result_detail_on(con, key)
                if detail is None:
                    raise ValueError("dip parameter not found")
                details.append(detail)
            return details

    def comparison_distributions(self, details: Sequence[dict[str, Any]]) -> dict[str, Any]:
        lows = [d["recalculated"]["min_return_pct"] for d in details if d["recalculated"]["min_return_pct"] is not None]
        highs = [d["recalculated"]["max_return_pct"] for d in details if d["recalculated"]["max_return_pct"] is not None]
        if not lows:
            return {"edges": [], "series": []}
        low, high = min(lows), max(highs)
        count = 1 if low == high else 10
        edges = [low*(1-index/count) + high*index/count for index in range(count+1)]
        series = []
        with self.connection() as con:
            for detail in details:
                values = [0]*count
                cursor = con.execute("SELECT gross_return_pct FROM parameter_trades WHERE parameter_id=? AND status='closed'",
                                     [detail["summary"]["parameter_id"]])
                while batch := cursor.fetchmany(8192):
                    for (value,) in batch:
                        fraction = ((value/2-low/2)/(high/2-low/2) if not math.isfinite(high-low)
                                    else (value-low)/(high-low)) if count > 1 else 0
                        index = min(count-1, max(0, int(fraction*count)))
                        values[index] += 1
                series.append({"token": detail["summary"]["key"].token,
                               "label": detail["summary"]["key"].label, "counts": values})
        return {"edges": edges, "series": series}

    def heatmap(self, key: DipParameterKey, metric: str = "mean") -> dict[str, Any]:
        field = HEATMAP_METRICS.get(metric)
        if field is None:
            raise ValueError("invalid heatmap metric")
        with self.connection() as con:
            identity, identity_args = self._where_key(key)
            if con.execute(f"SELECT count(*) FROM parameter_results WHERE {identity}", identity_args).fetchone()[0] != 1:
                raise ValueError("dip parameter not found")
            meta = rows_as_dicts(con.execute("SELECT parameter_grid_json FROM sweep_metadata"))[0]
            grid = json.loads(meta["parameter_grid_json"])
            thresholds = sorted(set(float(value) for value in grid["threshold_fractions"]))
            horizons = sorted(set(int(value) for value in grid["horizon_days"]))
            if len(thresholds)*len(horizons) > 600:
                raise ValueError("heatmap grid exceeds 600 cells")
            where = "symbol=? AND analysis=? AND signal_mode IS NOT DISTINCT FROM ? AND crossings_only IS NOT DISTINCT FROM ?"
            args = [key.symbol, key.analysis, key.signal_mode, key.crossings_only]
            completed = rows_as_dicts(con.execute(
                f"SELECT threshold_fraction,horizon_days,selected_count,closed_count,{field} metric_value "
                f"FROM parameter_results WHERE {where}", args))
            issues = rows_as_dicts(con.execute(
                f"SELECT threshold_fraction,horizon_days,evaluation_status FROM evaluation_issues WHERE {where}", args))
        by_cell = {(r["threshold_fraction"], r["horizon_days"]): r for r in completed}
        issue_by_cell = {(r["threshold_fraction"], r["horizon_days"]): r["evaluation_status"] for r in issues}
        cells = []
        for threshold in thresholds:
            for horizon in horizons:
                selected = by_cell.get((threshold, horizon))
                status = ("zero_event" if selected and selected["selected_count"] == 0 else
                          "completed" if selected else issue_by_cell.get((threshold, horizon), "missing"))
                cell_key = DipParameterKey(key.symbol, key.analysis, threshold, horizon,
                                           key.signal_mode, key.crossings_only)
                cells.append({"threshold_fraction": threshold, "horizon_days": horizon,
                              "status": status, "value": selected["metric_value"] if selected else None,
                              "closed_count": selected["closed_count"] if selected else None,
                              "token": cell_key.token if selected else None})
        return {"metric": metric, "thresholds": thresholds, "horizons": horizons, "cells": cells,
                "fixed": {"symbol": key.symbol, "analysis": key.analysis,
                          "signal_mode": key.signal_mode, "crossings_only": key.crossings_only}}

    def cross_symbol(self, key: DipParameterKey) -> dict[str, Any]:
        with self.connection() as con:
            identity, identity_args = self._where_key(key)
            if con.execute(f"SELECT count(*) FROM parameter_results WHERE {identity}", identity_args).fetchone()[0] != 1:
                raise ValueError("dip parameter not found")
            rows = rows_as_dicts(con.execute("""SELECT symbol,parameter_id,selected_count,closed_count,
                mean_return_pct,median_return_pct,min_return_pct,win_rate_pct,gross_pnl_usdt,
                source_cutoff_utc,history_complete_days FROM parameter_results
                WHERE analysis=? AND threshold_fraction=? AND horizon_days=?
                AND signal_mode IS NOT DISTINCT FROM ? AND crossings_only IS NOT DISTINCT FROM ?
                ORDER BY symbol LIMIT 201""", [key.analysis, key.threshold_fraction, key.horizon_days,
                                                  key.signal_mode, key.crossings_only]))
        truncated = len(rows) > 200
        rows = rows[:200]
        for row in rows:
            row["key"] = DipParameterKey(row["symbol"], key.analysis, key.threshold_fraction,
                                         key.horizon_days, key.signal_mode, key.crossings_only)
        return {"rows": rows, "truncated": truncated, "total_shown": len(rows),
                "parameter": key}

    def parameter_exists(self, key: DipParameterKey) -> bool:
        where, args = self._where_key(key)
        with self.connection() as con:
            return bool(con.execute(f"SELECT count(*) FROM parameter_results WHERE {where}", args).fetchone()[0])

    def existing_keys(self, keys: Sequence[DipParameterKey], *, with_hash: bool = True) -> set[str]:
        """Check exact identities; live links need file stability, not a publication digest."""
        if len(keys) > self.MAX_PRESENCE_KEYS:
            raise ValueError("too many Dip parameter identities to check")
        if any(not isinstance(key, DipParameterKey) for key in keys):
            raise ValueError("Dip presence checks require DipParameterKey identities")
        before = self.file_state(with_hash=with_hash)
        if not before.get("available") or (with_hash and not before.get("sha256")):
            raise ResearchUnavailable(before.get("error") or before.get("hash_error")
                                      or "Dip sweep artifact is unavailable")
        present: set[str] = set()
        with self.connection() as con:
            for offset in range(0, len(keys), self.PRESENCE_BATCH_SIZE):
                chunk = keys[offset:offset + self.PRESENCE_BATCH_SIZE]
                predicates = " OR ".join("(" + " AND ".join(
                    f"{field} IS NOT DISTINCT FROM ?" for field in IDENTITY) + ")"
                    for _ in chunk)
                args = [getattr(key, field) for key in chunk for field in IDENTITY]
                rows = rows_as_dicts(con.execute(
                    f"SELECT {','.join(IDENTITY)} FROM parameter_results WHERE {predicates}", args))
                present.update(DipParameterKey.from_row(row).token for row in rows)
        after = self.file_state(with_hash=with_hash)
        fields = ("path", "fingerprint", "sha256") if with_hash else ("path", "fingerprint")
        if (not after.get("available") or (with_hash and not after.get("sha256")) or
                any(before.get(field) != after.get(field) for field in fields)):
            raise ResearchUnavailable("Dip sweep artifact changed during presence validation; retry")
        return present

    def trade(self, parameter_trade_id: str) -> dict[str, Any] | None:
        if not parameter_trade_id or len(parameter_trade_id) > 200:
            raise ValueError("invalid parameter trade ID")
        with self.connection() as con:
            rows = rows_as_dicts(con.execute("SELECT * FROM parameter_trades WHERE parameter_trade_id=? LIMIT 1", [parameter_trade_id]))
        return rows[0] if rows else None

    def trade_page(self, filters: dict[str, Any], key: DipParameterKey | None = None) -> ResultPage:
        result_only = {"min_closed", "min_selected", "availability", *(f"{bound}_{name}" for name in NUMERIC_FILTERS for bound in ("min", "max"))}
        where, args = self._filters({name: value for name, value in filters.items() if name not in result_only}, "r")
        clauses = [where.removeprefix(" WHERE ")] if where else []
        if key is not None:
            predicate, values = self._where_key(key, "r")
            clauses.append(predicate)
            args.extend(values)
        status = str(filters.get("status", ""))
        if status:
            if status not in {"open", "closed", "pending", "missing_forward_candle"}:
                raise ValueError("invalid outcome filter")
            field = "t.outcome_status" if status in {"pending", "missing_forward_candle"} else "t.status"
            clauses.append(f"{field}=?")
            args.append(status)
        for name, field, operator in (("entry_from", "entry_date", ">="), ("entry_to", "entry_date", "<="),
                                      ("exit_from", "exit_date", ">="), ("exit_to", "exit_date", "<=")):
            value = filters.get(name)
            if value:
                try:
                    date.fromisoformat(str(value))
                except ValueError as exc:
                    raise ValueError(f"invalid {name} date") from exc
                clauses.append(f"t.{field}{operator}?")
                args.append(value)
        for name, operator in (("return_min", ">="), ("return_max", "<=")):
            value = filters.get(name)
            if value not in (None, ""):
                number = float(value)
                if not math.isfinite(number):
                    raise ValueError(f"invalid {name} return")
                clauses.append(f"t.gross_return_pct{operator}?")
                args.append(number)
        if filters.get("trade_id"):
            trade_id = str(filters["trade_id"])
            if len(trade_id) > 200:
                raise ValueError("trade ID is too long")
            clauses.append("(t.parameter_trade_id=? OR t.trade_id=?)")
            args.extend([trade_id, trade_id])
        where = " WHERE " + " AND ".join(clauses) if clauses else ""
        sort = TRADE_SORTS.get(str(filters.get("sort", "entry")))
        direction = str(filters.get("direction", "desc")).lower()
        if sort is None or direction not in {"asc", "desc"}:
            raise ValueError("invalid trade sort")
        page, size = self._page(filters)
        join = " FROM parameter_trades t JOIN parameter_results r USING(parameter_id)"
        with self.connection() as con:
            total = con.execute("SELECT count(*)" + join + where, args).fetchone()[0]
            pages = max(1, (total + size - 1)//size)
            page = min(page, pages)
            rows = rows_as_dicts(con.execute(
                "SELECT t.*,r.analysis,r.threshold_fraction,r.horizon_days,r.signal_mode,r.crossings_only" + join + where +
                f" ORDER BY t.{sort} {direction} NULLS LAST,t.parameter_trade_id LIMIT ? OFFSET ?", [*args, size, (page-1)*size]))
        for row in rows:
            row["key"] = DipParameterKey.from_row(row)
        return ResultPage(rows, total, page, pages, size)

    def trade_viewer(self, key: DipParameterKey, limit: int = 5000) -> dict[str, Any] | None:
        size = max(1, min(5000, int(limit)))
        transactions = []
        with self.connection() as con:
            detail = self._result_detail_on(con, key)
            if detail is None:
                return None
            rows = rows_as_dicts(con.execute("SELECT * FROM parameter_trades WHERE parameter_id=? ORDER BY entry_date,parameter_trade_id LIMIT ?", [detail["summary"]["parameter_id"], size]))
        for row in rows:
            entry = _viewer_event(row, "entry")
            if key.analysis in INTRADAY_ANALYSES and row["first_touch_open_time_utc"]:
                entry = _viewer_event({**row, "entry_time_precision": "timestamp",
                                       "entry_timestamp_utc": row["first_touch_open_time_utc"]}, "entry")
            exit_event = _viewer_event(row, "exit") if row["status"] == "closed" else None
            transactions.append({**row, "id": row["parameter_trade_id"], "entry": entry, "exit": exit_event,
                                 "direction": row["position_side"], "label": f"Hypothetical {self.label} research outcome",
                                 "pnl": row["gross_pnl"] if row["status"] == "closed" else None,
                                 "pnl_label": "Simulated gross P&L USDT" if row["status"] == "closed" else None,
                                 "pnl_pct": row["gross_return_pct"] if row["status"] == "closed" else None,
                                 "performance_label": "Completed gross return" if row["status"] == "closed" else None,
                                 "outcome_available": row["status"] == "closed"})
        total = detail["summary"]["selected_count"]
        return {"schema_version": 1, "parameter": {"token": key.token, **{field: getattr(key, field) for field in IDENTITY}},
                "summary": {**detail["summary"], "selected_trades": total,
                            "closed_trades": detail["summary"]["closed_count"],
                            "open_trades": detail["summary"]["pending_count"] + detail["summary"]["missing_forward_candle_count"]},
                "transactions": transactions,
                "truncation": {"limit": size, "total": total, "returned": len(rows), "truncated": total > len(rows)},
                "data_quality": {"issues": [], "missing_canonical_fields": []}}

    def quality(self, page: int = 1, page_size: int = 25) -> dict[str, Any]:
        page, size = self._page({"page": page, "page_size": page_size})
        with self.connection() as con:
            metadata = rows_as_dicts(con.execute("SELECT * FROM sweep_metadata"))[0]
            issue_count = con.execute("SELECT count(*) FROM evaluation_issues").fetchone()[0]
            coverage_count = con.execute("SELECT count(*) FROM symbol_history_coverage").fetchone()[0]
            pages = max(1, (max(issue_count, coverage_count) + size - 1) // size)
            page = min(page, pages)
            issue_rows = rows_as_dicts(con.execute("SELECT * FROM evaluation_issues ORDER BY symbol,parameter_id LIMIT ? OFFSET ?", [size, (page-1)*size]))
            coverage_rows = rows_as_dicts(con.execute("SELECT * FROM symbol_history_coverage ORDER BY symbol LIMIT ? OFFSET ?", [size, (page-1)*size]))
            outcome_counts = rows_as_dicts(con.execute("""SELECT
                count(*) FILTER(WHERE gross_return_pct IS NULL) null_return_count,
                count(*) FILTER(WHERE outcome_status='pending') pending_count,
                count(*) FILTER(WHERE outcome_status='missing_forward_candle') missing_count
                FROM parameter_trades"""))[0]
        try:
            stat = self.path.stat()
        except OSError as exc:
            raise ResearchUnavailable(f"Dip sweep artifact unavailable at {self.path}: {exc}") from exc
        fingerprint = self._fingerprint(stat)
        return {"compatible": True, "completion_status": metadata["completion_status"],
                "metadata": metadata, "issue_count": issue_count, "coverage_count": coverage_count,
                "outcomes": outcome_counts,
                "artifact": {"path": str(self.path), "size_bytes": stat.st_size,
                             "modified_ns": stat.st_mtime_ns, "fingerprint": ":".join(map(str, fingerprint))},
                "checks": {"schema": True, "completion": True, "unique_identities": True,
                           "count_reconciliation": True, "closed_financials": True,
                           "null_outcomes": True, "source_provenance": True},
                "issues": issue_rows, "coverage": coverage_rows, "page": page,
                "pages": pages, "page_size": size}
