"""Read-only access to the versioned Low Volatility sweep snapshot."""
from __future__ import annotations

import hashlib
import json
import math
import os
import re
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import date, datetime, timezone
from pathlib import Path
from threading import Lock

import duckdb

from core.study_catalog import STUDY_CATALOG, OUTPUT_ROOT
from .research import ResearchUnavailable, ResultPage, rows_as_dicts
from .output_contracts import LOW_VOLATILITY_METHODOLOGY_VERSION, LOW_VOLATILITY_SPOT_METHODOLOGY_VERSION

APP_ID = "low-volatility"
SCHEMA_VERSION = 2
LEGACY_SCHEMA_VERSION = 1
METHODOLOGY_VERSION = LOW_VOLATILITY_METHODOLOGY_VERSION
IDENTITY = ("symbol", "volatility_window_days", "minimum_prior_history_windows",
            "percentile_threshold_pct", "forward_horizon_days")
STUDY = STUDY_CATALOG["low-volatility"]
DEFAULT_PATH = OUTPUT_ROOT / STUDY.filename
REQUIRED = {
    "sweep_metadata": {"storage_schema_version", "methodology_version", "completion_status", "generated_at_utc", "candle_cutoff_utc", "requested_symbols_json", "parameter_grid_json", "algorithm_rule", "overlap_rule", "source", "source_url", "source_timeframe", "symbols_requested", "symbols_successful", "symbols_skipped", "symbols_failed", "parameter_result_count", "parameter_trade_count", "closed_trade_count", "open_trade_count", "skipped_evaluation_count", "daily_candle_count", "ranked_day_count", "ranked_forward_count", "selection_decision_count"},
    "parameter_results": set(IDENTITY) | {"history_start", "history_end", "history_observations", "ranked_days", "candidate_count", "suppressed_count", "selected_count", "completed_count", "unavailable_count", "immature_count", "missing_exit_candle_count", "mean_return_pct", "median_return_pct", "worst_return_pct", "best_return_pct", "stddev_return_pct", "win_rate_pct", "baseline_sample_count", "baseline_mean_return_pct", "mean_excess_return_percentage_points"},
    "parameter_trades": set(IDENTITY) | {"parameter_trade_id", "trade_id", "run_id", "source_event_id", "strategy_id", "market_id", "position_side", "entry_date", "expected_exit_date", "exit_date", "entry_price", "exit_price", "status", "outcome_status", "gross_return_pct", "excess_return_percentage_points", "annualized_realized_volatility_pct", "prior_volatility_windows", "prior_median_volatility_pct", "volatility_vs_prior_median_pct", "volatility_history_percentile_pct"},
    "daily_candles": {"symbol", "candle_date", "open_usdt", "high_usdt", "low_usdt", "close_usdt"},
    "symbol_coverage": {"symbol", "history_start", "history_end", "history_observations", "ranked_window_count", "evaluation_status"},
    "ranked_days": {"symbol", "volatility_window_days", "minimum_prior_history_windows", "signal_date", "close_usdt", "annualized_realized_volatility_pct", "prior_volatility_windows", "prior_median_volatility_pct", "volatility_vs_prior_median_pct", "volatility_history_percentile_pct"},
    "ranked_forward_returns": {"symbol", "volatility_window_days", "minimum_prior_history_windows", "signal_date", "forward_horizon_days", "expected_exit_date", "exit_close_usdt", "gross_return_pct", "outcome_status"},
    "selection_decisions": set(IDENTITY) | {"signal_date", "selected", "suppressed", "blocking_entry_date"},
    "skipped_evaluations": {"symbol", "volatility_window_days", "minimum_prior_history_windows", "reason"},
    "failed_evaluations": {"symbol", "volatility_window_days", "minimum_prior_history_windows", "percentile_threshold_pct", "error"},
}
CANONICAL_V2_FIELDS = {
    "schema_version", "record_type", "entry_side", "exit_side",
    "entry_time_precision", "entry_timestamp_utc", "exit_time_precision",
    "exit_timestamp_utc", "quantity", "quantity_unit", "entry_notional",
    "notional_currency", "holding_period_days", "holding_period_bars",
    "research_horizon_days", "exit_reason", "gross_pnl", "net_pnl",
    "pnl_currency", "fees", "fee_currency", "gross_return_fraction",
    "net_return_fraction", "net_return_pct", "has_complete_return",
}


def _valid_symbol(value):
    return isinstance(value, str) and 2 <= len(value) <= 40 and value.isalnum() and value == value.upper()


@dataclass(frozen=True, slots=True)
class LowVolatilityParameterKey:
    symbol: str
    volatility_window_days: int
    minimum_prior_history_windows: int
    percentile_threshold_pct: float
    forward_horizon_days: int

    def __post_init__(self):
        if (not _valid_symbol(self.symbol)
                or self.volatility_window_days < 2
                or self.minimum_prior_history_windows < 1
                or self.forward_horizon_days < 1
                or not math.isfinite(self.percentile_threshold_pct)
                or not 0 <= self.percentile_threshold_pct <= 100):
            raise ValueError("invalid Low Volatility parameter identity")

    @property
    def token(self):
        # Preserve existing short tokens when they round-trip exactly. The
        # fallback keeps close but distinct supported float thresholds apart.
        threshold = format(self.percentile_threshold_pct, "g")
        if float(threshold) != self.percentile_threshold_pct:
            threshold = repr(self.percentile_threshold_pct)
        return (f"{self.symbol}|{self.volatility_window_days}|{self.minimum_prior_history_windows}|"
                f"{threshold}|{self.forward_horizon_days}")

    @property
    def legacy_token(self):
        return (f"{self.symbol}|{self.volatility_window_days}|{self.minimum_prior_history_windows}|"
                f"{self.percentile_threshold_pct:g}|{self.forward_horizon_days}")

    @property
    def label(self):
        return (f"{self.symbol} · V{self.volatility_window_days}d · P{self.percentile_threshold_pct:g}%"
                f" · H{self.forward_horizon_days}d · prior {self.minimum_prior_history_windows}")

    @classmethod
    def parse(cls, token):
        try:
            symbol, window, prior, percentile, horizon = token.split("|")
            return cls(symbol, int(window), int(prior), float(percentile), int(horizon))
        except (AttributeError, TypeError, ValueError) as exc:
            raise ValueError("invalid Low Volatility parameter identity") from exc

    @classmethod
    def from_row(cls, row):
        return cls(*(row[field] for field in IDENTITY))


def _same(a, b):
    if a is None or b is None:
        return a is b
    return math.isclose(float(a), float(b), rel_tol=1e-9, abs_tol=1e-8)


def _integer(value, name, minimum=0, maximum=1000000):
    if isinstance(value, bool) or not re.fullmatch(r"[0-9]+", str(value)):
        raise ValueError(f"{name} must be an integer")
    number = int(value)
    if not minimum <= number <= maximum:
        raise ValueError(f"{name} must be between {minimum} and {maximum}")
    return number


def _number(value, name, minimum=None, maximum=None):
    try:
        number = float(value)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"{name} must be a finite number") from exc
    if not math.isfinite(number) or (minimum is not None and number < minimum) or (maximum is not None and number > maximum):
        raise ValueError(f"{name} is outside its valid range")
    return number


def _day(value, name):
    if not isinstance(value, str) or not re.fullmatch(r"\d{4}-\d{2}-\d{2}", value):
        raise ValueError(f"{name} must be a YYYY-MM-DD date")
    try:
        return date.fromisoformat(value)
    except ValueError as exc:
        raise ValueError(f"{name} must be a valid date") from exc


def _invalid_symbol():
    raise ValueError("symbol must use 2 to 40 uppercase letters or digits")


def _sort(filters, allowed, default, default_direction="asc"):
    name = filters.get("sort") or default
    if name not in allowed:
        raise ValueError(f"invalid sort: {name}")
    direction = filters.get("direction") or default_direction
    if direction not in {"asc", "desc"}:
        raise ValueError("direction must be asc or desc")
    return allowed[name], direction.upper()


def _paging(filters, limit_override=None):
    requested_size = min(100, _integer(filters.get("page_size") or 50, "page_size", 1))
    page = _integer(filters.get("page") or 1, "page", 1, 1000000)
    size = _integer(limit_override, "export limit", 1, 10000) if limit_override is not None else requested_size
    return page, size


class LowVolatilityRepository:
    """Queries one immutable sweep at a time; never imports the producer."""

    def __init__(self, path=None):
        self.path = Path(path or os.environ.get(STUDY.environment) or DEFAULT_PATH).resolve()
        self._file_hash_cache: tuple[tuple[int, ...], str] | None = None
        self._file_hash_lock = Lock()

    @contextmanager
    def connection(self):
        try:
            if not self.path.is_file():
                raise ResearchUnavailable(f"Low Volatility artifact is missing: {self.path}")
            connection = duckdb.connect(str(self.path), read_only=True)
            try:
                self._validate(connection)
                yield connection
            finally:
                connection.close()
        except duckdb.Error as exc:
            raise ResearchUnavailable(f"Low Volatility artifact cannot be read: {exc}") from exc
        except OSError as exc:
            raise ResearchUnavailable(f"Low Volatility artifact cannot be accessed: {exc}") from exc

    @staticmethod
    def _validate(connection):
        names = {row[0] for row in connection.execute("SHOW TABLES").fetchall()}
        missing = set(REQUIRED) - names
        if missing:
            raise ResearchUnavailable(f"Low Volatility artifact schema is missing tables: {', '.join(sorted(missing))}")
        for table, fields in REQUIRED.items():
            actual = {row[1] for row in connection.execute(f"PRAGMA table_info('{table}')").fetchall()}
            absent = fields - actual
            if absent:
                raise ResearchUnavailable(f"Low Volatility artifact {table} is missing columns: {', '.join(sorted(absent))}")
        rows = rows_as_dicts(connection.execute("SELECT * FROM sweep_metadata LIMIT 2"))
        if len(rows) != 1:
            raise ResearchUnavailable("Low Volatility artifact must have exactly one metadata row")
        meta = rows[0]
        version = meta["storage_schema_version"]
        if version not in {LEGACY_SCHEMA_VERSION, SCHEMA_VERSION} or meta["methodology_version"] not in {METHODOLOGY_VERSION, LOW_VOLATILITY_SPOT_METHODOLOGY_VERSION}:
            raise ResearchUnavailable("Low Volatility artifact schema or methodology version is incompatible")
        if (meta["methodology_version"] == METHODOLOGY_VERSION
                and meta["source"] not in {"Binance USD-M Futures REST API", "Binance USD-M Futures local DuckDB"}):
            raise ResearchUnavailable("Low Volatility Futures artifact has an incompatible market source")
        if version == SCHEMA_VERSION:
            metadata_columns = {row[1] for row in connection.execute("PRAGMA table_info('sweep_metadata')").fetchall()}
            trade_columns = {row[1] for row in connection.execute("PRAGMA table_info('parameter_trades')").fetchall()}
            if not {"sweep_id", "symbol_coverage_count"} <= metadata_columns or not meta.get("sweep_id"):
                raise ResearchUnavailable("Low Volatility artifact is missing version 2 metadata")
            missing_core = CANONICAL_V2_FIELDS - trade_columns
            if missing_core:
                raise ResearchUnavailable("Low Volatility artifact is missing canonical fields: "
                                          + ", ".join(sorted(missing_core)))
        if meta["completion_status"] not in {"complete", "complete_with_skips"}:
            raise ResearchUnavailable("Low Volatility artifact is not complete")

    def metadata(self):
        with self.connection() as c:
            return rows_as_dicts(c.execute("SELECT * FROM sweep_metadata"))[0]

    def artifact_marker(self):
        try:
            stat = self.path.stat()
        except OSError as exc:
            raise ResearchUnavailable(f"Low Volatility artifact is missing or inaccessible: {exc}") from exc
        return (stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns)

    def unavailable_status(self, error=None):
        try:
            if not self.path.is_file():
                return "artifact_missing"
        except OSError:
            return "artifact_unavailable"
        message = str(error or "").lower()
        if "changed during the request" in message:
            return "artifact_replaced"
        if "not complete" in message:
            return "artifact_incomplete"
        if "incompatible" in message or "schema" in message or "missing columns" in message:
            return "artifact_incompatible"
        return "artifact_unavailable"

    @contextmanager
    def stable_artifact(self):
        before = self.artifact_marker()
        yield
        if self.artifact_marker() != before:
            raise ResearchUnavailable("Low Volatility artifact changed during the request; retry")

    def companion_state(self, metadata=None):
        """Report companion freshness without using JSON as a research source."""
        meta = metadata or self.metadata()
        if meta["storage_schema_version"] == LEGACY_SCHEMA_VERSION:
            return {"status": "unavailable_legacy", "path": None}
        path = self.path.with_suffix(".json")
        try:
            if not path.is_file():
                return {"status": "missing", "path": str(path)}
            payload = json.loads(path.read_text(encoding="utf-8"))
            if (payload.get("json_schema_version") != 1
                    or payload.get("sweep_id") != meta["sweep_id"]
                    or payload.get("storage_schema_version") != SCHEMA_VERSION
                    or not isinstance(payload.get("counts"), dict)
                    or any(payload["counts"].get(field) != meta[field] for field in (
                        "parameter_result_count", "parameter_trade_count", "closed_trade_count",
                        "open_trade_count", "symbol_coverage_count", "daily_candle_count",
                        "ranked_day_count"))
                    or not isinstance(payload.get("parameter_results"), list)
                    or len(payload["parameter_results"]) != meta["parameter_result_count"]):
                return {"status": "stale", "path": str(path)}
        except (OSError, UnicodeError, ValueError, AttributeError):
            return {"status": "invalid", "path": str(path)}
        return {"status": "current", "path": str(path)}

    def file_state(self, with_hash=None):
        """Return stable file provenance; the historical no-argument call hashes."""
        try:
            stat = self.path.stat()
        except OSError as exc:
            if with_hash is None:
                raise ResearchUnavailable(
                    f"Low Volatility artifact provenance cannot be read: {exc}") from exc
            return {"available": False, "path": str(self.path), "error": str(exc),
                    "fingerprint": "missing"}
        state = {"available": self.path.is_file(), "path": str(self.path),
                 "size_bytes": stat.st_size, "modified_ns": stat.st_mtime_ns,
                 "modified_at": datetime.fromtimestamp(stat.st_mtime, timezone.utc).isoformat(),
                 "fingerprint": f"{stat.st_size:x}-{stat.st_mtime_ns:x}"}
        if with_hash is False or not state["available"]:
            return state
        before = self.artifact_marker()
        if (stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns) != before:
            raise ResearchUnavailable("Low Volatility artifact changed during the request; retry")
        with self._file_hash_lock:
            if self._file_hash_cache is not None and self._file_hash_cache[0] == before:
                state["sha256"] = self._file_hash_cache[1]
                return state
            try:
                digest = hashlib.sha256()
                with self.path.open("rb") as handle:
                    opened = os.fstat(handle.fileno())
                    opened_marker = (opened.st_dev, opened.st_ino, opened.st_size, opened.st_mtime_ns)
                    if opened_marker != before:
                        raise ResearchUnavailable("Low Volatility artifact changed during the request; retry")
                    for block in iter(lambda: handle.read(1024 * 1024), b""):
                        digest.update(block)
                    closed = os.fstat(handle.fileno())
                    if (closed.st_dev, closed.st_ino, closed.st_size, closed.st_mtime_ns) != before:
                        raise ResearchUnavailable("Low Volatility artifact changed during the request; retry")
                if self.artifact_marker() != before:
                    raise ResearchUnavailable("Low Volatility artifact changed during the request; retry")
                state["sha256"] = digest.hexdigest()
                self._file_hash_cache = (before, state["sha256"])
            except OSError as exc:
                if with_hash is None:
                    raise ResearchUnavailable(
                        f"Low Volatility artifact provenance cannot be read: {exc}") from exc
                state["hash_error"] = str(exc)
        return state

    def filter_options(self):
        with self.connection() as c:
            return {label: [row[0] for row in c.execute(f"SELECT DISTINCT {field} FROM parameter_results ORDER BY 1").fetchall()]
                    for label, field in (("symbols", "symbol"), ("windows", "volatility_window_days"),
                                         ("prior_windows", "minimum_prior_history_windows"),
                                         ("percentiles", "percentile_threshold_pct"),
                                         ("horizons", "forward_horizon_days"))}

    def present_tokens(self, keys):
        if len(keys) > 100:
            raise ValueError("at most 100 identities may be checked at once")
        if not keys:
            return set()
        condition = " OR ".join("(" + " AND ".join(f"{field}=?" for field in IDENTITY) + ")"
                                for _ in keys)
        args = [getattr(key, field) for key in keys for field in IDENTITY]
        with self.connection() as c:
            rows = rows_as_dicts(c.execute(f"SELECT {', '.join(IDENTITY)} FROM parameter_results WHERE {condition}", args))
        return {LowVolatilityParameterKey.from_row(row).token for row in rows}

    def existing_keys(self, keys, *, with_hash=True):
        """Check exact identities; live links need file stability, not a publication digest."""
        marker = self.artifact_marker()
        before = self.file_state(with_hash=with_hash)
        if not before.get("available") or (with_hash and not before.get("sha256")):
            raise ResearchUnavailable(before.get("error") or before.get("hash_error")
                                      or "Low Volatility artifact is unavailable")
        present = set()
        with self.stable_artifact(), self.connection() as connection:
            for offset in range(0, len(keys), 100):
                chunk = keys[offset:offset + 100]
                condition = " OR ".join("(" + " AND ".join(f"{field}=?" for field in IDENTITY) + ")"
                                        for _ in chunk)
                args = [getattr(key, field) for key in chunk for field in IDENTITY]
                rows = rows_as_dicts(connection.execute(
                    f"SELECT {', '.join(IDENTITY)} FROM parameter_results WHERE {condition}", args))
                present.update(LowVolatilityParameterKey.from_row(row).token for row in rows)
        after = self.file_state(with_hash=with_hash)
        if (self.artifact_marker() != marker or not after.get("available") or
                (with_hash and not after.get("sha256")) or
                any(before.get(field) != after.get(field) for field in
                    ("path", "size_bytes", "modified_ns", "sha256"))):
            raise ResearchUnavailable("Low Volatility artifact changed during the request; retry")
        return present

    @staticmethod
    def _identity_where(filters, alias="r"):
        fields = {"symbol": ("symbol", lambda raw: raw if _valid_symbol(raw) else _invalid_symbol()),
                  "window": ("volatility_window_days", lambda raw: _integer(raw, "window", 2)),
                  "prior": ("minimum_prior_history_windows", lambda raw: _integer(raw, "prior", 1)),
                  "percentile": ("percentile_threshold_pct", lambda raw: _number(raw, "percentile", 0, 100)),
                  "horizon": ("forward_horizon_days", lambda raw: _integer(raw, "horizon", 1))}
        clauses, args = [], []
        for name, (field, cast) in fields.items():
            raw = filters.get(name)
            if raw not in (None, ""):
                value = cast(raw)
                clauses.append(f"{alias}.{field}=?")
                args.append(value)
        query = str(filters.get("q", "")).strip()[:200]
        if query:
            clauses.append(f"lower({alias}.symbol) LIKE ? ESCAPE '\\'")
            args.append("%" + query.lower().replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_") + "%")
        return clauses, args

    @staticmethod
    def _recalculated(connection):
        # Sample standard deviation mirrors the producer's pandas calculation.
        return """SELECT symbol, volatility_window_days, minimum_prior_history_windows,
            percentile_threshold_pct, forward_horizon_days,
            count(*) AS selected_recalculated,
            count(*) FILTER (WHERE status='closed') AS completed_recalculated,
            count(*) FILTER (WHERE status='open') AS unavailable_recalculated,
            count(*) FILTER (WHERE outcome_status='immature') AS immature_recalculated,
            count(*) FILTER (WHERE outcome_status='missing_exit_candle') AS missing_recalculated,
            avg(gross_return_pct) FILTER (WHERE status='closed') AS mean_recalculated,
            median(gross_return_pct) FILTER (WHERE status='closed') AS median_recalculated,
            min(gross_return_pct) FILTER (WHERE status='closed') AS worst_recalculated,
            max(gross_return_pct) FILTER (WHERE status='closed') AS best_recalculated,
            stddev_samp(gross_return_pct) FILTER (WHERE status='closed') AS stddev_recalculated,
            100.0 * count(*) FILTER (WHERE status='closed' AND gross_return_pct>0)
                / nullif(count(*) FILTER (WHERE status='closed'),0) AS win_rate_recalculated,
            avg(excess_return_percentage_points) FILTER (WHERE status='closed') AS excess_recalculated
            FROM parameter_trades GROUP BY ALL"""

    @classmethod
    def _enrich(cls, row):
        row["key"] = LowVolatilityParameterKey.from_row(row)
        count_fields = (("selected_count", "selected_recalculated"),
                        ("completed_count", "completed_recalculated"),
                        ("unavailable_count", "unavailable_recalculated"),
                        ("immature_count", "immature_recalculated"),
                        ("missing_exit_candle_count", "missing_recalculated"))
        # An identity with no trades has no group in the aggregate join. Its
        # independently recalculated counts are zero, not unavailable.
        for _, derived in count_fields:
            if row.get(derived) is None:
                row[derived] = 0
        stats = (("mean_return_pct", "mean_recalculated"),
                 ("median_return_pct", "median_recalculated"),
                 ("worst_return_pct", "worst_recalculated"),
                 ("best_return_pct", "best_recalculated"),
                 ("stddev_return_pct", "stddev_recalculated"),
                 ("win_rate_pct", "win_rate_recalculated"),
                 ("mean_excess_return_percentage_points", "excess_recalculated"))
        row["discrepancies"] = [stored for stored, derived in (*count_fields, *stats)
                                if not _same(row[stored], row.get(derived))]
        row["low_sample"] = row["completed_count"] < 30
        return row

    def _result_selection(self, filters, allowed_tokens, excluded_tokens):
        clauses, args = self._identity_where(filters)
        minimums = {"min_completed": ("completed_count", lambda value: _integer(value, "min_completed")),
                    "min_mean": ("mean_return_pct", lambda value: _number(value, "min_mean")),
                    "min_median": ("median_return_pct", lambda value: _number(value, "min_median")),
                    "min_worst": ("worst_return_pct", lambda value: _number(value, "min_worst")),
                    "min_excess": ("mean_excess_return_percentage_points", lambda value: _number(value, "min_excess"))}
        for name, (field, parse) in minimums.items():
            if filters.get(name) not in (None, ""):
                clauses.append(f"r.{field}>=?")
                args.append(parse(filters[name]))
        if filters.get("direction") not in (None, "", "asc", "desc"):
            raise ValueError("direction must be asc or desc")
        if filters.get("sort") not in (None, "", "symbol", "window", "prior", "percentile", "horizon",
                                       "sample", "completed", "candidate", "suppressed", "selected",
                                       "unavailable", "immature", "missing_exit_candle", "baseline_sample", "mean",
                                       "recalculated_mean", "median", "worst", "best", "stddev",
                                       "win_rate", "baseline", "excess"):
            raise ValueError("invalid sort")
        for tokens, negate in ((allowed_tokens, False), (excluded_tokens, True)):
            if tokens is None or (negate and not tokens):
                continue
            keys = [LowVolatilityParameterKey.parse(item) for item in tokens]
            if not keys:
                clauses.append("FALSE")
                continue
            values = ','.join('(' + ','.join('?' for _ in IDENTITY) + ')' for _ in keys)
            clauses.append(f"({','.join('r.' + field for field in IDENTITY)}) "
                           f"{'NOT IN' if negate else 'IN'} (VALUES {values})")
            for key in keys:
                args.extend(getattr(key, field) for field in IDENTITY)
        sort, direction = _sort(filters, {
            "symbol": "r.symbol", "window": "r.volatility_window_days", "prior": "r.minimum_prior_history_windows",
            "percentile": "r.percentile_threshold_pct", "horizon": "r.forward_horizon_days",
            "sample": "r.completed_count", "completed": "r.completed_count", "selected": "r.selected_count",
            "candidate": "r.candidate_count", "suppressed": "r.suppressed_count",
            "unavailable": "r.unavailable_count", "immature": "r.immature_count",
            "missing_exit_candle": "r.missing_exit_candle_count", "baseline_sample": "r.baseline_sample_count",
            "mean": "r.mean_return_pct",
            "recalculated_mean": "t.mean_recalculated", "median": "r.median_return_pct",
            "worst": "r.worst_return_pct", "best": "r.best_return_pct",
            "stddev": "r.stddev_return_pct", "win_rate": "r.win_rate_pct",
            "baseline": "r.baseline_mean_return_pct", "excess": "r.mean_excess_return_percentage_points",
        }, "symbol")
        where = " WHERE " + " AND ".join(clauses) if clauses else ""
        return where, args, sort, direction

    def matching_result_keys(self, filters, allowed_tokens=None, excluded_tokens=None):
        _paging(filters)
        where, args, _, _ = self._result_selection(filters, allowed_tokens, excluded_tokens)
        with self.connection() as c:
            rows = rows_as_dicts(c.execute(
                f"SELECT {','.join(IDENTITY)} FROM parameter_results r" + where, args))
            metadata = rows_as_dicts(c.execute("SELECT * FROM sweep_metadata"))[0]
        return [LowVolatilityParameterKey.from_row(row) for row in rows], metadata

    def result_page(self, filters=None, allowed_tokens=None, excluded_tokens=None,
                    limit_override=None, offset_override=None):
        filters = filters or {}
        page, page_size = _paging(filters, limit_override)
        where, args, sort, direction = self._result_selection(filters, allowed_tokens, excluded_tokens)
        with self.connection() as c:
            total = c.execute("SELECT count(*) FROM parameter_results r" + where, args).fetchone()[0]
            pages = max(1, (total + page_size - 1) // page_size)
            page = min(page, pages)
            sql = (f"SELECT r.*, t.* EXCLUDE ({', '.join(IDENTITY)}) FROM parameter_results r "
                   f"LEFT JOIN ({self._recalculated(c)}) t USING ({', '.join(IDENTITY)})" + where +
                   f" ORDER BY {sort} {direction} NULLS LAST, r.symbol, r.volatility_window_days,"
                   " r.minimum_prior_history_windows, r.percentile_threshold_pct, r.forward_horizon_days LIMIT ? OFFSET ?")
            offset = (page-1)*page_size if offset_override is None else _integer(offset_override, "offset", 0, 10000000)
            rows = [self._enrich(row) for row in rows_as_dicts(c.execute(sql, [*args, page_size, offset]))]
        return ResultPage(rows, total, page, pages, page_size)

    def result_detail(self, key):
        with self.connection() as c:
            args = [getattr(key, field) for field in IDENTITY]
            condition = " AND ".join(f"{field}=?" for field in IDENTITY)
            summary_rows = rows_as_dicts(c.execute(
                f"SELECT r.*, t.* EXCLUDE ({', '.join(IDENTITY)}) FROM parameter_results r "
                f"LEFT JOIN ({self._recalculated(c)}) t USING ({', '.join(IDENTITY)}) "
                f"WHERE {' AND '.join(f'r.{field}=?' for field in IDENTITY)}", args))
            if not summary_rows:
                return None
            summary = self._enrich(summary_rows[0])
            decisions = rows_as_dicts(c.execute(
                f"SELECT * FROM selection_decisions WHERE {condition} ORDER BY signal_date DESC LIMIT 100", args))
            ranked = rows_as_dicts(c.execute(
                "SELECT * FROM ranked_days WHERE symbol=? AND volatility_window_days=? AND minimum_prior_history_windows=? ORDER BY signal_date DESC LIMIT 30", args[:3]))
            completed = rows_as_dicts(c.execute(
                f"SELECT parameter_trade_id, trade_id, entry_date, exit_date, gross_return_pct, "
                f"excess_return_percentage_points FROM parameter_trades WHERE {condition} "
                "AND status='closed' ORDER BY exit_date, entry_date, parameter_trade_id LIMIT 10001", args))
            best = rows_as_dicts(c.execute(
                f"SELECT * FROM parameter_trades WHERE {condition} AND status='closed' "
                "ORDER BY gross_return_pct DESC, exit_date, parameter_trade_id LIMIT 5", args))
            worst = rows_as_dicts(c.execute(
                f"SELECT * FROM parameter_trades WHERE {condition} AND status='closed' "
                "ORDER BY gross_return_pct ASC, exit_date, parameter_trade_id LIMIT 5", args))
            recent = rows_as_dicts(c.execute(
                f"SELECT * FROM parameter_trades WHERE {condition} AND status='closed' "
                "ORDER BY exit_date DESC, entry_date DESC, parameter_trade_id LIMIT 5", args))
            coverage = rows_as_dicts(c.execute("SELECT * FROM symbol_coverage WHERE symbol=?", [key.symbol]))
            baseline = rows_as_dicts(c.execute(
                "SELECT count(gross_return_pct) AS sample_count, avg(gross_return_pct) AS mean_return_pct, "
                "count(*) FILTER (WHERE outcome_status<>'closed') AS unavailable_count "
                "FROM ranked_forward_returns WHERE symbol=? AND volatility_window_days=? "
                "AND minimum_prior_history_windows=? AND forward_horizon_days=?",
                [key.symbol, key.volatility_window_days, key.minimum_prior_history_windows,
                 key.forward_horizon_days]))[0]
            baseline_recent = rows_as_dicts(c.execute(
                "SELECT signal_date, expected_exit_date, gross_return_pct, outcome_status "
                "FROM ranked_forward_returns WHERE symbol=? AND volatility_window_days=? "
                "AND minimum_prior_history_windows=? AND forward_horizon_days=? "
                "ORDER BY signal_date DESC LIMIT 30", [key.symbol, key.volatility_window_days,
                    key.minimum_prior_history_windows, key.forward_horizon_days]))
            selection_totals = rows_as_dicts(c.execute(
                f"SELECT count(*) AS candidate_count, count(*) FILTER (WHERE selected) AS selected_count, "
                f"count(*) FILTER (WHERE suppressed) AS suppressed_count FROM selection_decisions WHERE {condition}", args))[0]
        for group in (best, worst, recent):
            for trade in group:
                self._canonical_trade(trade)
        timeline_truncated = len(completed) > 10000
        completed = completed[:10000]
        curve, wealth, peak, max_drawdown = [], 1.0, 1.0, 0.0
        for index, trade in enumerate(completed):
            returns = [float(item["gross_return_pct"]) for item in completed[max(0, index-9):index+1]]
            wealth *= 1 + float(trade["gross_return_pct"]) / 100
            peak = max(peak, wealth)
            drawdown = 100 * (wealth / peak - 1) if peak else 0.0
            max_drawdown = min(max_drawdown, drawdown)
            curve.append({**trade, "rolling_mean_return_pct": sum(returns)/len(returns),
                          "rolling_count": len(returns), "hypothetical_compounded_return_pct": 100*(wealth-1),
                          "event_drawdown_pct": drawdown})
        values = [float(item["gross_return_pct"]) for item in completed]
        distribution = []
        if values:
            lower, upper = min(values), max(values)
            width = (upper-lower)/10 if upper > lower else 1
            counts = [0]*10
            for value in values:
                counts[min(9, int((value-lower)/width))] += 1
            distribution = [{"lower_pct": lower+i*width, "upper_pct": lower+(i+1)*width,
                             "count": count} for i, count in enumerate(counts)]
        return {"summary": summary, "decisions": decisions, "ranked_days": ranked,
                "timeline": curve, "timeline_total": summary["completed_count"],
                "timeline_truncated": timeline_truncated,
                "rolling_window_events": 10, "rolling_short_sample_rule": "use all available prior completed events including the current event",
                "distribution": distribution,
                "curve_label": "Hypothetical sequential research-event curve",
                "curve_assumptions": "Completed gross returns compounded in exit-date order; no costs or portfolio sizing. Event-level drawdown, not account equity or intratrade drawdown.",
                "event_max_drawdown_pct": max_drawdown if completed and not timeline_truncated else None,
                "best_trades": best, "worst_trades": worst, "recent_trades": recent,
                "coverage": coverage[0] if coverage else None,
                "baseline_evidence": {**baseline, "recent": baseline_recent,
                    "stored_sample_count": summary["baseline_sample_count"],
                    "stored_mean_return_pct": summary["baseline_mean_return_pct"]},
                "selection_evidence": {**selection_totals, "recent_decisions": decisions,
                    "decisions_truncated": selection_totals["candidate_count"] > len(decisions)}}

    def resolve_token(self, token):
        """Resolve old shortened tokens only when one stored identity matches."""
        key = LowVolatilityParameterKey.parse(token)
        with self.connection() as c:
            rows = rows_as_dicts(c.execute("""SELECT DISTINCT symbol, volatility_window_days,
                minimum_prior_history_windows, percentile_threshold_pct,
                forward_horizon_days FROM parameter_results WHERE symbol=?
                AND volatility_window_days=? AND minimum_prior_history_windows=?
                AND forward_horizon_days=?""", [key.symbol, key.volatility_window_days,
                    key.minimum_prior_history_windows, key.forward_horizon_days]))
        matches = [candidate for candidate in map(LowVolatilityParameterKey.from_row, rows)
                   if candidate.legacy_token == token]
        if len(matches) > 1:
            raise ValueError("legacy parameter token is ambiguous; select an exact threshold")
        return matches[0] if matches else key

    def neighborhood(self, key, fixed="horizon", metric="mean_return_pct"):
        dimensions = {"window": "volatility_window_days", "percentile": "percentile_threshold_pct",
                      "horizon": "forward_horizon_days"}
        metrics = {"mean_return_pct", "median_return_pct", "worst_return_pct", "best_return_pct",
                   "stddev_return_pct", "win_rate_pct", "baseline_mean_return_pct",
                   "mean_excess_return_percentage_points", "completed_count"}
        if fixed not in dimensions or metric not in metrics:
            raise ValueError("invalid neighborhood dimension or metric")
        with self.connection() as c:
            meta = rows_as_dicts(c.execute("SELECT * FROM sweep_metadata"))[0]
            try:
                grid = json.loads(meta["parameter_grid_json"])
                values = {"window": sorted({_integer(value, "window", 2) for value in grid["volatility_window_days_requested"]}),
                          "percentile": sorted({_number(value, "percentile", 0, 100) for value in grid["percentile_threshold_pct_requested"]}),
                          "horizon": sorted({_integer(value, "horizon", 1) for value in grid["forward_horizon_days"]})}
                if any(not items for items in values.values()):
                    raise ValueError("empty parameter grid")
            except (ValueError, KeyError, TypeError) as exc:
                raise ResearchUnavailable("Low Volatility artifact has invalid parameter grid metadata") from exc
            varying = [name for name in dimensions if name != fixed]
            if len(values[varying[0]]) * len(values[varying[1]]) > 2500:
                raise ValueError("neighborhood exceeds 2500 cells")
            condition = " AND ".join(f"{field}=?" for field in IDENTITY)
            if not c.execute(f"SELECT 1 FROM parameter_results WHERE {condition}",
                             [getattr(key, field) for field in IDENTITY]).fetchone():
                return None
            fixed_field = dimensions[fixed]
            rows = rows_as_dicts(c.execute(
                f"SELECT * FROM parameter_results WHERE symbol=? AND minimum_prior_history_windows=? AND {fixed_field}=? LIMIT 2501",
                [key.symbol, key.minimum_prior_history_windows, getattr(key, fixed_field)]))
            if len(rows) > 2500:
                raise ResearchUnavailable("Low Volatility artifact has excessive neighborhood rows")
            skipped = rows_as_dicts(c.execute(
                "SELECT * FROM skipped_evaluations WHERE symbol=? AND minimum_prior_history_windows=? LIMIT 2501",
                [key.symbol, key.minimum_prior_history_windows]))
            if len(skipped) > 2500:
                raise ResearchUnavailable("Low Volatility artifact has excessive skipped evaluations")
        lookup = {tuple(row[dimensions[name]] for name in varying): row for row in rows}
        skipped_lookup = {(row["volatility_window_days"], row.get("percentile_threshold_pct"),
                           row.get("forward_horizon_days")): row["reason"] for row in skipped}
        cells = []
        for first in values[varying[0]]:
            for second in values[varying[1]]:
                coordinates = {varying[0]: first, varying[1]: second, fixed: getattr(key, dimensions[fixed])}
                row = lookup.get((first, second))
                reason = (skipped_lookup.get((coordinates["window"], coordinates["percentile"], coordinates["horizon"]))
                          or skipped_lookup.get((coordinates["window"], None, None)))
                status = ("evaluated_zero_event" if row and row["selected_count"] == 0 else "evaluated") if row else ("skipped" if reason else "unevaluated")
                cells.append({**coordinates, "status": status, "reason": reason if not row else None,
                              "value": row[metric] if row else None,
                              "completed_count": row["completed_count"] if row else None,
                              "unavailable_count": row["unavailable_count"] if row else None,
                              "parameter_token": LowVolatilityParameterKey(key.symbol,
                                  coordinates["window"], key.minimum_prior_history_windows,
                                  coordinates["percentile"], coordinates["horizon"]).token})
        return {"symbol": key.symbol, "minimum_prior_history_windows": key.minimum_prior_history_windows,
                "fixed_dimension": fixed, "fixed_value": getattr(key, dimensions[fixed]),
                "axes": varying, "metric": metric, "cells": cells}

    def cross_symbol(self, key):
        with self.connection() as c:
            meta = rows_as_dicts(c.execute("SELECT * FROM sweep_metadata"))[0]
            try:
                symbols = json.loads(meta["requested_symbols_json"])
                if not isinstance(symbols, list) or any(
                        not _valid_symbol(symbol)
                        for symbol in symbols):
                    raise ValueError("invalid symbols")
            except (ValueError, TypeError) as exc:
                raise ResearchUnavailable("Low Volatility artifact has invalid requested-symbol metadata") from exc
            if len(symbols) > 5000:
                raise ValueError("cross-symbol comparison exceeds 5000 symbols")
            if not c.execute("SELECT 1 FROM parameter_results WHERE " +
                             " AND ".join(f"{field}=?" for field in IDENTITY),
                             [getattr(key, field) for field in IDENTITY]).fetchone():
                return None
            rows = rows_as_dicts(c.execute(
                "SELECT * FROM parameter_results WHERE volatility_window_days=? "
                "AND minimum_prior_history_windows=? AND percentile_threshold_pct=? AND forward_horizon_days=? LIMIT 5001",
                [key.volatility_window_days, key.minimum_prior_history_windows,
                 key.percentile_threshold_pct, key.forward_horizon_days]))
            if len(rows) > 5000:
                raise ResearchUnavailable("Low Volatility artifact has excessive cross-symbol rows")
            skip_filter = ""
            skip_args = [key.volatility_window_days, key.minimum_prior_history_windows]
            if json.loads(meta["parameter_grid_json"]).get("minimum_closed_trades", 0):
                skip_filter = ("AND (percentile_threshold_pct IS NULL OR percentile_threshold_pct=?) "
                               "AND (forward_horizon_days IS NULL OR forward_horizon_days=?) ")
                skip_args.extend([key.percentile_threshold_pct, key.forward_horizon_days])
            skipped = rows_as_dicts(c.execute(
                "SELECT symbol, reason FROM skipped_evaluations WHERE volatility_window_days=? "
                "AND minimum_prior_history_windows=? " + skip_filter + "LIMIT 5001", skip_args))
            failed = rows_as_dicts(c.execute(
                "SELECT symbol, error FROM failed_evaluations WHERE volatility_window_days=? "
                "AND minimum_prior_history_windows=? AND (percentile_threshold_pct=? OR percentile_threshold_pct IS NULL) LIMIT 5001",
                [key.volatility_window_days, key.minimum_prior_history_windows,
                 key.percentile_threshold_pct]))
            if len(skipped) > 5000 or len(failed) > 5000:
                raise ResearchUnavailable("Low Volatility artifact has excessive comparison evidence")
        by_symbol = {row["symbol"]: row for row in rows}
        skipped_by_symbol = {row["symbol"]: row["reason"] for row in skipped}
        failed_by_symbol = {row["symbol"]: row["error"] for row in failed}
        comparison = []
        for symbol in symbols:
            row = by_symbol.get(symbol)
            status = ("evaluated_zero_event" if row["selected_count"] == 0 else "evaluated") if row else (
                "failed" if symbol in failed_by_symbol else "skipped" if symbol in skipped_by_symbol else "unevaluated")
            comparison.append({"symbol": symbol, "status": status,
                "reason": failed_by_symbol.get(symbol) or skipped_by_symbol.get(symbol) if not row else None,
                "completed_count": row["completed_count"] if row else None,
                "unavailable_count": row["unavailable_count"] if row else None,
                "mean_return_pct": row["mean_return_pct"] if row else None,
                "mean_excess_return_percentage_points": row["mean_excess_return_percentage_points"] if row else None,
                "parameter_token": LowVolatilityParameterKey(symbol, key.volatility_window_days,
                    key.minimum_prior_history_windows, key.percentile_threshold_pct,
                    key.forward_horizon_days).token})
        return {"fixed_parameters": {field: getattr(key, field) for field in IDENTITY if field != "symbol"},
                "symbols": comparison}

    def trade_page(self, filters=None, limit_override=None):
        filters = filters or {}
        clauses, args = self._identity_where(filters, "t")
        if filters.get("status"):
            if filters["status"] not in {"closed", "open"}:
                raise ValueError("invalid trade status")
            clauses.append("t.status=?")
            args.append(filters["status"])
        if filters.get("outcome"):
            if filters["outcome"] not in {"closed", "immature", "missing_exit_candle"}:
                raise ValueError("invalid outcome status")
            clauses.append("t.outcome_status=?")
            args.append(filters["outcome"])
        if filters.get("exit_reason") not in (None, ""):
            if filters["exit_reason"] != "research_horizon":
                raise ValueError("invalid exit reason")
            clauses.append("t.exit_reason=?")
            args.append(filters["exit_reason"])
        if filters.get("trade_id") not in (None, ""):
            if len(filters["trade_id"]) > 200:
                raise ValueError("trade_id is too long")
            clauses.append("t.trade_id=?")
            args.append(filters["trade_id"])
        dates = {}
        for name, field, op in (("entry_from", "entry_date", ">="), ("entry_to", "entry_date", "<="),
                                ("exit_from", "exit_date", ">="), ("exit_to", "exit_date", "<="),
                                ("expected_exit_from", "expected_exit_date", ">="),
                                ("expected_exit_to", "expected_exit_date", "<=")):
            if filters.get(name):
                value = _day(filters[name], name)
                clauses.append(f"t.{field}{op}?")
                args.append(value)
                dates[name] = value
        for prefix in ("entry", "exit", "expected_exit"):
            if dates.get(prefix+"_from") and dates.get(prefix+"_to") and dates[prefix+"_from"] > dates[prefix+"_to"]:
                raise ValueError(f"{prefix} date range is reversed")
        returns = {}
        for name, op in (("return_min", ">="), ("return_max", "<=")):
            if filters.get(name) not in (None, ""):
                value = _number(filters[name], name)
                clauses.append(f"t.gross_return_pct{op}?")
                args.append(value)
                returns[name] = value
        if returns.get("return_min") is not None and returns.get("return_max") is not None and returns["return_min"] > returns["return_max"]:
            raise ValueError("return range is reversed")
        where = " WHERE " + " AND ".join(clauses) if clauses else ""
        order, direction = _sort(filters, {"entry": "t.entry_date", "exit": "t.exit_date",
            "expected_exit": "t.expected_exit_date", "return": "t.gross_return_pct",
            "symbol": "t.symbol", "window": "t.volatility_window_days",
            "prior": "t.minimum_prior_history_windows", "percentile": "t.percentile_threshold_pct",
            "horizon": "t.forward_horizon_days", "entry_price": "t.entry_price",
            "exit_price": "t.exit_price", "status": "t.status", "outcome": "t.outcome_status",
            "excess": "t.excess_return_percentage_points", "parameter_trade_id": "t.parameter_trade_id",
            "trade_id": "t.trade_id"}, "entry", "desc")
        page, size = _paging(filters, limit_override)
        with self.connection() as c:
            if filters.get("exit_reason") and c.execute(
                    "SELECT storage_schema_version FROM sweep_metadata").fetchone()[0] == LEGACY_SCHEMA_VERSION:
                return ResultPage([], 0, 1, 1, size)
            total = c.execute("SELECT count(*) FROM parameter_trades t" + where, args).fetchone()[0]
            pages = max(1, (total+size-1)//size)
            page = min(page, pages)
            rows = rows_as_dicts(c.execute("SELECT t.* FROM parameter_trades t" + where +
                f" ORDER BY {order} {direction} NULLS LAST, t.parameter_trade_id LIMIT ? OFFSET ?",
                [*args, size, (page-1)*size]))
        for row in rows:
            self._canonical_trade(row)
        return ResultPage(rows, total, page, pages, size)

    @staticmethod
    def _canonical_trade(row):
        row["key"] = LowVolatilityParameterKey.from_row(row)
        if "record_type" not in row:
            row.update({field: None for field in CANONICAL_V2_FIELDS})
            row["unavailable_canonical_fields"] = sorted(CANONICAL_V2_FIELDS)
        else:
            row["unavailable_canonical_fields"] = []
        return row

    def trade_detail(self, parameter_trade_id):
        if not parameter_trade_id or len(parameter_trade_id) > 200:
            raise ValueError("invalid parameter trade id")
        with self.connection() as c:
            rows = rows_as_dicts(c.execute("SELECT * FROM parameter_trades WHERE parameter_trade_id=?",
                                           [parameter_trade_id]))
        return self._canonical_trade(rows[0]) if rows else None

    def viewer(self, key):
        marker = self.artifact_marker()
        detail = self.result_detail(key)
        if detail is None:
            if self.artifact_marker() != marker:
                raise ResearchUnavailable("Low Volatility artifact changed during the request; retry")
            return None
        filters = dict(zip(("symbol", "window", "prior", "percentile", "horizon"),
                           (getattr(key, field) for field in IDENTITY)))
        page = self.trade_page(filters, 5000)
        transactions = []
        legacy = self.metadata()["storage_schema_version"] == LEGACY_SCHEMA_VERSION
        for row in page.rows:
            def event(day, timestamp, precision, price, role):
                raw = timestamp if precision == "timestamp" else day
                if raw is None:
                    return None
                instant = datetime.fromisoformat(raw.replace("Z", "+00:00"))
                if instant.tzinfo is None:
                    instant = instant.replace(tzinfo=timezone.utc)
                return {"raw": raw, "epoch": int(instant.timestamp()),
                        "date_only": precision == "date", "time_precision": precision,
                        "price": price,
                        "price_raw": str(price) if price is not None else None, "role": role}
            entry_precision = "date" if legacy else row["entry_time_precision"]
            exit_precision = ("date" if row["exit_date"] else None) if legacy else row["exit_time_precision"]
            entry_side = "buy" if legacy else row["entry_side"]
            exit_side = "sell" if legacy else row["exit_side"]
            transactions.append({"id": row["parameter_trade_id"], "trade_id": row["trade_id"],
                "label": row["symbol"], "symbol": row["symbol"], "direction": row["position_side"],
                "entry": event(row["entry_date"], row["entry_timestamp_utc"], entry_precision,
                               row["entry_price"], (entry_side or "unknown").upper()),
                "exit": event(row["exit_date"], row["exit_timestamp_utc"], exit_precision,
                              row["exit_price"], (exit_side or "unknown").upper()),
                "expected_exit_date": row["expected_exit_date"], "status": row["status"],
                "outcome_status": row["outcome_status"], "exit_reason": row["exit_reason"],
                "quantity": row["quantity"], "entry_notional": row["entry_notional"],
                "pnl": row["net_pnl"] if row["net_pnl"] is not None else row["gross_pnl"],
                "pnl_pct": row["gross_return_pct"], "performance_label": "gross return",
                "excess_return_percentage_points": row["excess_return_percentage_points"]})
        if self.artifact_marker() != marker:
            raise ResearchUnavailable("Low Volatility artifact changed during the request; retry")
        return {"parameter": {field: getattr(key, field) for field in IDENTITY},
                "summary": {"selected_trades": page.total, "closed_trades": detail["summary"]["completed_count"],
                            "open_trades": detail["summary"]["unavailable_count"]},
                "transactions": transactions,
                "truncation": {"total": page.total, "returned": len(transactions), "truncated": page.total > len(transactions)},
                "data_quality": {"issues": detail["summary"]["discrepancies"],
                                 "missing_canonical_fields": sorted(CANONICAL_V2_FIELDS) if legacy else [],
                                 "legacy_derivations": ["date-only precision and long-side execution roles inferred from legacy rows"] if legacy else []},
                "available_candle_timeframes": ["1d"]}

    def candles(self, key, start, end, timeframe="1d"):
        if timeframe != "1d":
            raise ValueError("only artifact daily candles are available")
        try:
            start, end = int(start), int(end)
            start_date = datetime.fromtimestamp(start, timezone.utc).date()
            end_date = datetime.fromtimestamp(end, timezone.utc).date()
        except (TypeError, ValueError, OverflowError, OSError) as exc:
            raise ValueError("candle start and end must be valid Unix seconds") from exc
        if start > end or end-start > 100*366*86400:
            raise ValueError("invalid or excessive candle range")
        span_days = (end_date-start_date).days+1
        bucket_days = max(1, math.ceil(span_days/2000))
        with self.connection() as c:
            if not c.execute("SELECT 1 FROM parameter_results WHERE " + " AND ".join(f"{f}=?" for f in IDENTITY),
                             [getattr(key, f) for f in IDENTITY]).fetchone():
                return None
            rows = rows_as_dicts(c.execute("""SELECT min(candle_date) AS candle_date,
                arg_min(open_usdt,candle_date) AS open_usdt, max(high_usdt) AS high_usdt,
                min(low_usdt) AS low_usdt, arg_max(close_usdt,candle_date) AS close_usdt
                FROM daily_candles WHERE symbol=? AND candle_date BETWEEN ? AND ?
                GROUP BY floor(date_diff('day', DATE '1970-01-01', candle_date)/?)
                ORDER BY candle_date LIMIT 2001""", [key.symbol, start_date, end_date, bucket_days]))
        if len(rows) > 2000:
            raise ResearchUnavailable("Stored candle range could not be bounded")
        if any(row[field] is None or not math.isfinite(row[field]) or row[field] <= 0
               for row in rows for field in ("open_usdt", "high_usdt", "low_usdt", "close_usdt")):
            raise ResearchUnavailable("Stored artifact candles contain incomplete or invalid OHLC prices")
        candles = [{"time": int(datetime.fromisoformat(row["candle_date"]).replace(tzinfo=timezone.utc).timestamp()),
                    "open": row["open_usdt"], "high": row["high_usdt"],
                    "low": row["low_usdt"], "close": row["close_usdt"]} for row in rows]
        return {"symbol": key.symbol, "requested_timeframe": "1d",
                "actual_timeframe": "1d" if bucket_days == 1 else f"{bucket_days}d",
                "aggregated": bucket_days > 1, "bucket_days": bucket_days,
                "max_candles": 2000, "candles": candles,
                "coverage": {"start": candles[0]["time"] if candles else None,
                             "end": candles[-1]["time"] if candles else None, "count": len(candles)}}

    def quality(self):
        try:
            marker = self.artifact_marker()
            with self.connection() as c:
                meta = rows_as_dicts(c.execute("SELECT * FROM sweep_metadata"))[0]
                grid = json.loads(meta["parameter_grid_json"])
                windows = grid["volatility_window_days_evaluated"]
                thresholds = set(grid["percentile_threshold_pct_requested"])
                horizons = set(grid["forward_horizon_days"])
                skipped = rows_as_dicts(c.execute("SELECT * FROM skipped_evaluations ORDER BY symbol, volatility_window_days LIMIT 100"))
                failed = rows_as_dicts(c.execute("SELECT * FROM failed_evaluations ORDER BY symbol, volatility_window_days LIMIT 100"))
                def scalar(sql):
                    return c.execute(sql).fetchone()[0]
                expected = (scalar("SELECT coalesce(sum(ranked_window_count),0) FROM symbol_coverage")
                            * len(thresholds) * len(horizons))
                parameter_skip_clause = ""
                if grid.get("minimum_closed_trades", 0):
                    expected -= scalar("""SELECT count(*) FROM skipped_evaluations
                        WHERE percentile_threshold_pct IS NOT NULL AND forward_horizon_days IS NOT NULL""")
                    parameter_skip_clause = """
                        AND (skipped.percentile_threshold_pct IS NULL OR skipped.percentile_threshold_pct=p.value)
                        AND (skipped.forward_horizon_days IS NULL OR skipped.forward_horizon_days=h.value)
                    """
                missing_grid = c.execute(f"""WITH expected AS (
                    SELECT coverage.symbol, w.value AS volatility_window_days,
                           p.value AS percentile_threshold_pct,
                           h.value AS forward_horizon_days
                    FROM symbol_coverage coverage
                    CROSS JOIN unnest(?) AS w(value)
                    CROSS JOIN unnest(?) AS p(value)
                    CROSS JOIN unnest(?) AS h(value)
                    WHERE coverage.evaluation_status='evaluated'
                      AND NOT EXISTS (SELECT 1 FROM skipped_evaluations skipped
                                      WHERE skipped.symbol=coverage.symbol
                                        AND skipped.volatility_window_days=w.value
                                        {parameter_skip_clause})
                ) SELECT count(*) FROM expected e WHERE NOT EXISTS (
                    SELECT 1 FROM parameter_results r WHERE r.symbol=e.symbol
                      AND r.volatility_window_days=e.volatility_window_days
                      AND r.minimum_prior_history_windows=?
                      AND r.percentile_threshold_pct=e.percentile_threshold_pct
                      AND r.forward_horizon_days=e.forward_horizon_days)
                """, [windows, sorted(thresholds), sorted(horizons), grid["minimum_prior_history_windows"]]).fetchone()[0]
                duplicate_results = scalar("SELECT count(*) FROM (SELECT " + ",".join(IDENTITY) + " FROM parameter_results GROUP BY ALL HAVING count(*)>1)")
                duplicate_trades = scalar("SELECT count(*) FROM (SELECT parameter_trade_id FROM parameter_trades GROUP BY 1 HAVING count(*)>1)")
                orphan_trades = scalar("SELECT count(*) FROM parameter_trades t WHERE NOT EXISTS (SELECT 1 FROM parameter_results r WHERE " + " AND ".join(f"r.{f}=t.{f}" for f in IDENTITY) + ")")
                null_rule = scalar("""SELECT count(*) FROM parameter_trades WHERE
                    (status='open' AND (exit_date IS NOT NULL OR exit_price IS NOT NULL OR gross_return_pct IS NOT NULL OR excess_return_percentage_points IS NOT NULL OR outcome_status NOT IN ('immature','missing_exit_candle')))
                    OR (status='closed' AND (exit_date IS NULL OR exit_date<>expected_exit_date
                         OR exit_price IS NULL OR gross_return_pct IS NULL OR outcome_status<>'closed'))
                    OR status NOT IN ('open','closed')""")
                canonical_bad = (scalar("""SELECT count(*) FROM parameter_trades WHERE
                    schema_version IS DISTINCT FROM '1.0'
                    OR record_type IS DISTINCT FROM 'research'
                    OR entry_side IS DISTINCT FROM 'buy'
                    OR entry_time_precision IS DISTINCT FROM 'date'
                    OR entry_timestamp_utc IS NOT NULL OR exit_timestamp_utc IS NOT NULL
                    OR research_horizon_days IS DISTINCT FROM forward_horizon_days
                    OR expected_exit_date IS NULL
                    OR quantity IS NOT NULL OR entry_notional IS NOT NULL
                    OR fees IS NOT NULL OR gross_pnl IS NOT NULL OR net_pnl IS NOT NULL
                    OR net_return_fraction IS NOT NULL OR net_return_pct IS NOT NULL
                    OR (status='closed' AND (exit_side IS DISTINCT FROM 'sell'
                        OR exit_time_precision IS DISTINCT FROM 'date'
                        OR exit_reason IS DISTINCT FROM 'research_horizon'
                        OR holding_period_days IS DISTINCT FROM forward_horizon_days
                        OR has_complete_return IS DISTINCT FROM true
                        OR gross_return_fraction IS NULL
                        OR abs(gross_return_pct - 100*gross_return_fraction)>1e-8))
                    OR (status='open' AND (exit_side IS NOT NULL
                        OR exit_time_precision IS NOT NULL OR exit_reason IS NOT NULL
                        OR holding_period_days IS NOT NULL OR gross_return_fraction IS NOT NULL
                        OR has_complete_return IS DISTINCT FROM false))""")
                    if meta["storage_schema_version"] == SCHEMA_VERSION else 0)
                outcome_classification = scalar("""SELECT count(*) FROM parameter_trades t LEFT JOIN (
                    SELECT symbol, max(candle_date) AS last_candle FROM daily_candles GROUP BY symbol
                ) c USING (symbol) WHERE (t.outcome_status='immature' AND t.expected_exit_date<=c.last_candle)
                    OR (t.outcome_status='missing_exit_candle' AND t.expected_exit_date>c.last_candle)
                    OR (t.outcome_status='missing_exit_candle' AND EXISTS (
                        SELECT 1 FROM daily_candles candle WHERE candle.symbol=t.symbol
                          AND candle.candle_date=t.expected_exit_date))
                    OR c.last_candle IS NULL""")
                bad_candles = scalar("""SELECT count(*) FROM daily_candles WHERE
                    open_usdt IS NULL OR high_usdt IS NULL OR low_usdt IS NULL OR close_usdt IS NULL
                    OR NOT isfinite(open_usdt) OR NOT isfinite(high_usdt)
                    OR NOT isfinite(low_usdt) OR NOT isfinite(close_usdt)
                    OR open_usdt<=0 OR high_usdt<=0 OR low_usdt<=0 OR close_usdt<=0""")
                count_fields = (("selected_count", "selected_recalculated"),
                                ("completed_count", "completed_recalculated"),
                                ("unavailable_count", "unavailable_recalculated"),
                                ("immature_count", "immature_recalculated"),
                                ("missing_exit_candle_count", "missing_recalculated"))
                stat_fields = (("mean_return_pct", "mean_recalculated"),
                               ("median_return_pct", "median_recalculated"),
                               ("worst_return_pct", "worst_recalculated"),
                               ("best_return_pct", "best_recalculated"),
                               ("stddev_return_pct", "stddev_recalculated"),
                               ("win_rate_pct", "win_rate_recalculated"),
                               ("mean_excess_return_percentage_points", "excess_recalculated"))
                count_bad = " OR ".join(f"r.{stored} IS DISTINCT FROM coalesce(t.{derived},0)" for stored, derived in count_fields)
                stat_bad = " OR ".join(
                    f"NOT (abs(r.{stored}-t.{derived})<1e-8 OR r.{stored} IS NULL AND t.{derived} IS NULL)"
                    for stored, derived in stat_fields)
                reconciliation = c.execute(
                    f"SELECT count(*) FILTER (WHERE {count_bad}), count(*) FILTER (WHERE {stat_bad}) "
                    f"FROM parameter_results r LEFT JOIN ({self._recalculated(c)}) t USING ({', '.join(IDENTITY)})"
                ).fetchone()
                decision_bad = scalar("""SELECT count(*) FROM parameter_results r LEFT JOIN (
                    SELECT symbol, volatility_window_days, minimum_prior_history_windows,
                           percentile_threshold_pct, forward_horizon_days,
                           count(*) AS candidates, count(*) FILTER (WHERE selected) AS selected,
                           count(*) FILTER (WHERE suppressed) AS suppressed
                    FROM selection_decisions GROUP BY ALL
                ) d USING (symbol, volatility_window_days, minimum_prior_history_windows,
                           percentile_threshold_pct, forward_horizon_days)
                WHERE r.candidate_count IS DISTINCT FROM coalesce(d.candidates,0)
                   OR r.selected_count IS DISTINCT FROM coalesce(d.selected,0)
                   OR r.suppressed_count IS DISTINCT FROM coalesce(d.suppressed,0)""")
                baseline_bad = scalar("""SELECT count(*) FROM parameter_results r LEFT JOIN (
                    SELECT symbol, volatility_window_days, minimum_prior_history_windows,
                           forward_horizon_days, count(gross_return_pct) AS sample_count,
                           avg(gross_return_pct) AS mean_return_pct
                    FROM ranked_forward_returns GROUP BY ALL
                ) b USING (symbol, volatility_window_days, minimum_prior_history_windows,
                           forward_horizon_days)
                WHERE b.symbol IS NULL OR r.baseline_sample_count IS DISTINCT FROM b.sample_count
                   OR NOT (abs(r.baseline_mean_return_pct-b.mean_return_pct)<1e-8
                           OR r.baseline_mean_return_pct IS NULL AND b.mean_return_pct IS NULL)""")
                counts = {table: scalar(f"SELECT count(*) FROM {table}") for table in REQUIRED if table != "sweep_metadata"}
                checks = {"expected_grid_rows": expected, "actual_grid_rows": counts["parameter_results"],
                          "missing_grid_identities": missing_grid,
                          "duplicate_identities": duplicate_results, "duplicate_trade_ids": duplicate_trades,
                          "orphan_trades": orphan_trades, "null_outcome_violations": null_rule,
                          "canonical_trade_violations": canonical_bad,
                          "outcome_classification_violations": outcome_classification,
                          "invalid_candles": bad_candles,
                          "result_trade_mismatches": reconciliation[0],
                          "statistic_mismatches": reconciliation[1],
                          "selection_decision_mismatches": decision_bad,
                          "baseline_mismatches": baseline_bad,
                          "metadata_count_mismatches": sum(meta[field] != counts[table] for field, table in (("parameter_result_count", "parameter_results"), ("parameter_trade_count", "parameter_trades"), ("daily_candle_count", "daily_candles"), ("ranked_day_count", "ranked_days"), ("ranked_forward_count", "ranked_forward_returns"), ("selection_decision_count", "selection_decisions"), ("skipped_evaluation_count", "skipped_evaluations"))) + int(meta["closed_trade_count"] != scalar("SELECT count(*) FROM parameter_trades WHERE status='closed'")) + int(meta["open_trade_count"] != scalar("SELECT count(*) FROM parameter_trades WHERE status='open'")) + (int(meta["symbol_coverage_count"] != counts["symbol_coverage"]) if meta["storage_schema_version"] == SCHEMA_VERSION else 0),
                          "skipped_evaluation_count": counts["skipped_evaluations"], "failed_evaluation_count": counts["failed_evaluations"]}
                checks["passed"] = (expected == counts["parameter_results"] and not any(checks[k] for k in ("missing_grid_identities", "duplicate_identities", "duplicate_trade_ids", "orphan_trades", "null_outcome_violations", "canonical_trade_violations", "outcome_classification_violations", "invalid_candles", "result_trade_mismatches", "statistic_mismatches", "selection_decision_mismatches", "baseline_mismatches", "metadata_count_mismatches", "failed_evaluation_count")))
                coverage = rows_as_dicts(c.execute("SELECT * FROM symbol_coverage ORDER BY symbol LIMIT 100"))
            file = self.file_state(with_hash=False)
            companion = self.companion_state(meta)
            if self.artifact_marker() != marker:
                raise ResearchUnavailable("Low Volatility artifact changed during the request; retry")
            return {"available": True, "compatible": True, "state": "ready", "metadata": meta,
                    "file": file, "companion": companion,
                    "checks": checks, "coverage": coverage,
                    "skipped": skipped, "failed": failed}
        except (ResearchUnavailable, ValueError, KeyError) as exc:
            try:
                available = self.path.is_file()
            except OSError:
                available = False
            return {"available": available, "compatible": False,
                    "state": self.unavailable_status(exc), "error": str(exc)}
