"""Read-only access to the spike-price sweep research artifact.

This module deliberately owns every DuckDB query used by the dashboard.  It never
imports or executes the sweep module, opens one read-only connection per operation,
and keeps client-controlled values out of SQL identifiers.
"""
from __future__ import annotations

import hashlib
import json
import math
import os
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import date, datetime, timezone
from pathlib import Path
from threading import Lock
from typing import Any, Iterator, Literal, Sequence

import duckdb

from core.study_catalog import STUDY_CATALOG
from .registry import REPO_ROOT

STUDY = STUDY_CATALOG["spikescope"]
DATABASE_FILENAME = STUDY.filename
DEFAULT_RELATIVE_PATH = Path("regime research/output") / DATABASE_FILENAME
REQUIRED_TABLES = {"qualifying_trades", "closed_qualifying_trades", "sweep_metadata"}
REQUIRED_TRADE_COLUMNS = {
    "parameter_trade_id", "window_days", "target_return_pct", "forward_days",
    "mean_return_pct", "qualifying_windows", "selected_completed_events", "symbol",
    "status", "entry_date", "entry_timestamp_utc", "entry_price", "exit_date", "exit_timestamp_utc", "exit_price",
    "expected_exit_date", "exit_reason", "holding_period_days", "gross_return_pct",
    "trade_id", "run_id", "source_event_id",
}
KEY_COLUMNS = ("symbol", "window_days", "target_return_pct", "forward_days")
TRADE_SELECT = "* REPLACE (CAST(entry_timestamp_utc AS VARCHAR) AS entry_timestamp_utc, CAST(exit_timestamp_utc AS VARCHAR) AS exit_timestamp_utc)"
NeighborhoodDimension = Literal["window_days", "target_return_pct", "forward_days"]
TRADE_VIEWER_LIMIT = 5_000
TRADE_VIEWER_FIELDS = (
    "parameter_trade_id", "trade_id", "symbol", "window_days", "target_return_pct",
    "forward_days", "record_type", "position_side",
    "entry_side", "exit_side", "status", "entry_date", "entry_timestamp_utc",
    "entry_time_precision", "entry_price", "exit_date", "exit_timestamp_utc",
    "exit_time_precision", "exit_price", "expected_exit_date", "exit_reason",
    "holding_period_days", "quantity", "entry_notional", "gross_pnl", "net_pnl",
    "gross_return_pct", "net_return_pct", "fees", "run_id", "source_event_id",
)


class ResearchUnavailable(RuntimeError):
    """The external research artifact cannot currently be queried."""


def discover_research_database() -> tuple[Path, str | None]:
    """Resolve the default artifact without assuming which folder contains it.

    The conventional output location remains the first choice.  If it does not
    exist, search the repository for the exact artifact filename.  Refuse to
    guess when more than one moved copy is present.
    """
    preferred = (REPO_ROOT / DEFAULT_RELATIVE_PATH).resolve()
    if preferred.is_file():
        return preferred, None

    try:
        matches = sorted(
            {
                candidate.resolve()
                for candidate in REPO_ROOT.rglob(DATABASE_FILENAME)
                if candidate.is_file()
            },
            key=lambda candidate: str(candidate).casefold(),
        )
    except OSError as exc:
        return preferred, f"Research database discovery failed under {REPO_ROOT}: {exc}"

    if len(matches) == 1:
        return matches[0], None
    if len(matches) > 1:
        rendered = ", ".join(str(candidate) for candidate in matches)
        return preferred, (
            f"Multiple research databases were found; set {STUDY.environment} "
            f"to choose one: {rendered}"
        )
    return preferred, (
        f"No research database named {DATABASE_FILENAME} was found while "
        f"searching {REPO_ROOT}. Set {STUDY.environment} to use a database "
        "outside the repository."
    )


@dataclass(frozen=True, slots=True)
class ParameterKey:
    symbol: str
    window_days: int
    target_return_pct: float
    forward_days: int

    @property
    def token(self) -> str:
        return f"{self.symbol}|{self.window_days}|{self.target_return_pct:g}|{self.forward_days}"

    @classmethod
    def parse(cls, value: str) -> "ParameterKey":
        try:
            symbol, window, target, forward = value.split("|", 3)
            if not symbol or len(symbol) > 40:
                raise ValueError
            result = cls(symbol, int(window), float(target), int(forward))
            if result.window_days <= 0 or result.forward_days <= 0 or not math.isfinite(result.target_return_pct):
                raise ValueError
            return result
        except (TypeError, ValueError) as exc:
            raise ValueError("invalid parameter-set identity") from exc

    @classmethod
    def from_row(cls, row: dict[str, Any]) -> "ParameterKey":
        return cls(str(row["symbol"]), int(row["window_days"]), float(row["target_return_pct"]), int(row["forward_days"]))


@dataclass(slots=True)
class ResultPage:
    rows: list[dict[str, Any]]
    total: int
    page: int
    pages: int
    page_size: int


def json_value(value: Any) -> Any:
    if isinstance(value, (date, datetime)):
        return value.isoformat()
    if isinstance(value, float) and not math.isfinite(value):
        return None
    return value


def rows_as_dicts(cursor) -> list[dict[str, Any]]:
    columns = [item[0] for item in cursor.description]
    return [{name: json_value(value) for name, value in zip(columns, row)} for row in cursor.fetchall()]


def _finite_number(value: Any) -> float | None:
    if value is None:
        return None
    try:
        number = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return number if math.isfinite(number) else None


def _viewer_event(row: dict[str, Any], prefix: str) -> dict[str, Any] | None:
    precision = str(row.get(f"{prefix}_time_precision") or "").lower()
    raw = row.get(f"{prefix}_date") if precision == "date" else row.get(f"{prefix}_timestamp_utc")
    price = _finite_number(row.get(f"{prefix}_price"))
    if precision not in {"date", "timestamp"} or raw is None or price is None or price <= 0:
        return None
    try:
        if precision == "date":
            parsed = datetime.strptime(str(raw)[:10], "%Y-%m-%d").replace(tzinfo=timezone.utc)
        else:
            text = str(raw)
            parsed = datetime.fromisoformat(text[:-1] + "+00:00" if text.endswith(("Z", "z")) else text)
            parsed = parsed.replace(tzinfo=timezone.utc) if parsed.tzinfo is None else parsed.astimezone(timezone.utc)
    except (TypeError, ValueError, OverflowError):
        return None
    side = str(row.get(f"{prefix}_side") or "").lower()
    return {
        "raw": str(raw), "epoch": int(parsed.timestamp()), "date_only": precision == "date",
        "time_precision": precision, "price": price, "price_raw": str(row.get(f"{prefix}_price")),
        "role": side.upper() if side in {"buy", "sell"} else None,
    }


def _csv_list(value: str, cast=str, maximum=100) -> list[Any]:
    if not value:
        return []
    values = [part.strip() for part in value.split(",") if part.strip()]
    if len(values) > maximum:
        raise ValueError(f"too many filter values; maximum is {maximum}")
    try:
        return [cast(item) for item in values]
    except ValueError as exc:
        raise ValueError("invalid filter value") from exc


class ResearchRepository:
    RESULT_SORTS = {
        "symbol": "symbol", "window": "window_days", "target": "target_return_pct",
        "forward": "forward_days", "stored_mean": "stored_mean_return_pct",
        "recalculated_mean": "recalculated_mean_return_pct", "median": "median_return_pct",
        "completed": "closed_events", "open": "open_events", "win_rate": "win_rate_pct",
        "worst": "worst_return_pct", "best": "best_return_pct", "stddev": "return_stddev_pct", "first_entry": "first_entry_date",
        "last_entry": "last_entry_date", "qualifying_windows": "qualifying_windows",
    }
    TRADE_SORTS = {
        "entry": "entry_date", "exit": "exit_date", "symbol": "symbol",
        "return": "gross_return_pct", "status": "status", "window": "window_days",
        "target": "target_return_pct", "forward": "forward_days", "id": "parameter_trade_id",
        "entry_price": "entry_price", "expected_exit": "expected_exit_date",
    }
    NEIGHBORHOOD_METRICS = {
        "mean": ("avg(gross_return_pct) FILTER(WHERE status='closed' AND gross_return_pct IS NOT NULL)", "Mean completed return", "%", 2),
        "median": ("median(gross_return_pct) FILTER(WHERE status='closed' AND gross_return_pct IS NOT NULL)", "Median completed return", "%", 2),
        "win_rate": ("100.0*avg(CASE WHEN gross_return_pct>0 THEN 1.0 ELSE 0.0 END) FILTER(WHERE status='closed' AND gross_return_pct IS NOT NULL)", "Win rate", "%", 1),
        "sample": ("count(*) FILTER(WHERE status='closed')", "Completed sample count", "", 0),
        "worst": ("min(gross_return_pct) FILTER(WHERE status='closed' AND gross_return_pct IS NOT NULL)", "Worst completed return", "%", 2),
    }
    NEIGHBORHOOD_DIMENSIONS = {
        "forward_days": {
            "label": "horizon", "display_label": "Horizon", "value_suffix": "d",
            "x_dimension": "window_days", "x_label": "Window",
            "y_dimension": "target_return_pct", "y_label": "Target threshold",
        },
        "window_days": {
            "label": "window", "display_label": "Window", "value_suffix": "d",
            "x_dimension": "target_return_pct", "x_label": "Target threshold",
            "y_dimension": "forward_days", "y_label": "Horizon",
        },
        "target_return_pct": {
            "label": "target", "display_label": "Target threshold", "value_suffix": "%",
            "x_dimension": "window_days", "x_label": "Window",
            "y_dimension": "forward_days", "y_label": "Horizon",
        },
    }

    def __init__(self, path: str | Path | None = None):
        configured = path or os.environ.get(STUDY.environment)
        self.discovery_error: str | None = None
        if configured:
            candidate = Path(configured)
            if not candidate.is_absolute():
                candidate = REPO_ROOT / candidate
            self.path = candidate.resolve()
        else:
            self.path, self.discovery_error = discover_research_database()
        self._file_hash_cache: tuple[tuple[int, ...], str] | None = None
        self._file_hash_lock = Lock()

    @contextmanager
    def connection(self) -> Iterator[duckdb.DuckDBPyConnection]:
        if self.discovery_error:
            raise ResearchUnavailable(self.discovery_error)
        if not self.path.is_file():
            raise ResearchUnavailable(f"Research database is unavailable at {self.path}")
        try:
            connection = duckdb.connect(str(self.path), read_only=True)
        except (duckdb.Error, OSError) as exc:
            raise ResearchUnavailable(f"Research database could not be opened read-only: {exc}") from exc
        try:
            yield connection
        except duckdb.Error as exc:
            raise ResearchUnavailable(f"Research database query failed: {exc}") from exc
        finally:
            connection.close()

    def file_state(self, with_hash: bool = False) -> dict[str, Any]:
        if self.discovery_error:
            return {
                "available": False,
                "path": str(self.path),
                "error": self.discovery_error,
                "fingerprint": "discovery-error",
            }
        try:
            stat = self.path.stat()
        except OSError as exc:
            return {"available": False, "path": str(self.path), "error": str(exc), "fingerprint": "missing"}
        state = {
            "available": self.path.is_file(), "path": str(self.path), "size_bytes": stat.st_size,
            "modified_at": datetime.fromtimestamp(stat.st_mtime).astimezone().isoformat(),
            "modified_ns": stat.st_mtime_ns,
            "fingerprint": f"{stat.st_size:x}-{stat.st_mtime_ns:x}",
        }
        if with_hash and state["available"]:
            marker = (stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns)
            with self._file_hash_lock:
                if self._file_hash_cache is not None and self._file_hash_cache[0] == marker:
                    state["sha256"] = self._file_hash_cache[1]
                    return state
                digest = hashlib.sha256()
                try:
                    with self.path.open("rb") as source:
                        for block in iter(lambda: source.read(1024 * 1024), b""):
                            digest.update(block)
                    state["sha256"] = digest.hexdigest()
                    self._file_hash_cache = (marker, state["sha256"])
                except OSError as exc:
                    state["hash_error"] = str(exc)
        return state

    def schema(self, connection=None) -> dict[str, Any]:
        def inspect(con):
            relations = {row[0]: row[1] for row in con.execute(
                "SELECT table_name, table_type FROM information_schema.tables WHERE table_schema='main'"
            ).fetchall()}
            columns: dict[str, list[str]] = {}
            for name in REQUIRED_TABLES & relations.keys():
                columns[name] = [row[0] for row in con.execute(f'DESCRIBE "{name}"').fetchall()]
            missing_tables = sorted(REQUIRED_TABLES - relations.keys())
            missing_columns = sorted(REQUIRED_TRADE_COLUMNS - set(columns.get("qualifying_trades", [])))
            return {
                "relations": relations, "columns": columns, "missing_tables": missing_tables,
                "missing_columns": missing_columns, "compatible": not missing_tables and not missing_columns,
            }
        if connection is not None:
            return inspect(connection)
        with self.connection() as con:
            return inspect(con)

    def _require_schema(self, con) -> dict[str, Any]:
        schema = self.schema(con)
        if not schema["compatible"]:
            missing = schema["missing_tables"] + schema["missing_columns"]
            raise ResearchUnavailable("Research database is incompatible; missing: " + ", ".join(missing))
        return schema

    def metadata(self, con=None) -> dict[str, Any]:
        def read(connection):
            rows = rows_as_dicts(connection.execute("SELECT * FROM sweep_metadata LIMIT 1"))
            result = rows[0] if rows else {}
            try:
                result["parameter_grid"] = json.loads(result.get("parameter_grid_json") or "{}")
            except (TypeError, json.JSONDecodeError):
                result["parameter_grid"] = None
            return result
        if con is not None:
            return read(con)
        with self.connection() as connection:
            self._require_schema(connection)
            return read(connection)

    def filter_options(self) -> dict[str, list[Any]]:
        with self.connection() as con:
            self._require_schema(con)
            return {
                "symbols": [row[0] for row in con.execute("SELECT DISTINCT symbol FROM qualifying_trades WHERE symbol IS NOT NULL ORDER BY symbol").fetchall()],
                "windows": [row[0] for row in con.execute("SELECT DISTINCT window_days FROM qualifying_trades ORDER BY window_days").fetchall()],
                "targets": [row[0] for row in con.execute("SELECT DISTINCT target_return_pct FROM qualifying_trades ORDER BY target_return_pct").fetchall()],
                "forwards": [row[0] for row in con.execute("SELECT DISTINCT forward_days FROM qualifying_trades ORDER BY forward_days").fetchall()],
                "exit_reasons": [row[0] for row in con.execute("SELECT DISTINCT exit_reason FROM qualifying_trades WHERE exit_reason IS NOT NULL ORDER BY exit_reason").fetchall()],
            }

    def overview(self) -> dict[str, Any]:
        state = self.file_state()
        try:
            with self.connection() as con:
                schema = self._require_schema(con)
                metadata = self.metadata(con)
                counts = rows_as_dicts(con.execute("""
                    SELECT count(*) AS total_trades,
                           count(*) FILTER (WHERE status='closed') AS closed_trades,
                           count(*) FILTER (WHERE status='open') AS open_trades,
                           count(DISTINCT (symbol,window_days,target_return_pct,forward_days)) AS unique_parameter_sets,
                           min(entry_date) AS first_entry_date, max(entry_date) AS last_entry_date,
                           min(exit_date) AS first_exit_date, max(exit_date) AS last_exit_date,
                           count(*) FILTER (WHERE entry_date IS NULL) AS null_entry_dates,
                           count(*) FILTER (WHERE status='closed' AND gross_return_pct IS NULL) AS closed_null_returns,
                           count(*) FILTER (WHERE status='open' AND gross_return_pct IS NULL) AS open_unavailable_outcomes
                    FROM qualifying_trades
                """))[0]
                exits = rows_as_dicts(con.execute("""
                    SELECT coalesce(exit_reason,'Outcome unavailable') AS exit_reason, count(*) AS trade_count
                    FROM qualifying_trades GROUP BY 1 ORDER BY 2 DESC,1
                """))
            return {"available": True, "file": state, "schema": schema, "metadata": metadata, "counts": counts, "exit_reasons": exits}
        except ResearchUnavailable as exc:
            return {"available": False, "file": state, "error": str(exc), "schema": None, "metadata": {}, "counts": {}, "exit_reasons": []}

    @staticmethod
    def _identity_filter(keys: Sequence[ParameterKey], args: list[Any]) -> str:
        if not keys:
            return "FALSE"
        clauses = []
        for key in keys:
            clauses.append("(symbol=? AND window_days=? AND target_return_pct=? AND forward_days=?)")
            args.extend([key.symbol, key.window_days, key.target_return_pct, key.forward_days])
        return "(" + " OR ".join(clauses) + ")"

    def _result_grouped_query(
        self,
        filters: dict[str, Any],
        annotation_keys: Sequence[ParameterKey] | None = None,
        *, mae_available: bool = False,
    ) -> tuple[str, list[Any]]:
        conditions: list[str] = []
        having: list[str] = []
        args: list[Any] = []
        symbols = _csv_list(str(filters.get("symbols", "")))
        windows = _csv_list(str(filters.get("windows", "")), int)
        targets = _csv_list(str(filters.get("targets", "")), float)
        forwards = _csv_list(str(filters.get("forwards", "")), int)
        for name, values in (("symbol", symbols), ("window_days", windows), ("target_return_pct", targets), ("forward_days", forwards)):
            if values:
                conditions.append(f"{name} IN ({','.join('?' for _ in values)})")
                args.extend(values)
        query = str(filters.get("q", "")).strip()[:200]
        if query:
            conditions.append("lower(symbol) LIKE ? ESCAPE '\\'")
            args.append("%" + query.lower().replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_") + "%")
        if annotation_keys is not None:
            conditions.append(self._identity_filter(annotation_keys, args))
        if filters.get("min_stored_mean") not in (None, ""):
            having.append("max(mean_return_pct) >= ?"); args.append(float(filters["min_stored_mean"]))
        for name, column in (("min_median", "median_return_pct"), ("min_worst", "worst_return_pct")):
            if filters.get(name) not in (None, ""):
                minimum = _finite_number(filters[name])
                if minimum is None:
                    raise ValueError(f"{name} must be a finite number")
                having.append(f"{column} >= ?")
                args.append(minimum)
        if filters.get("min_completed") not in (None, ""):
            having.append("count(*) FILTER (WHERE status='closed') >= ?"); args.append(max(0, int(filters["min_completed"])))
        if filters.get("min_qualifying") not in (None, ""):
            having.append("max(qualifying_windows) >= ?"); args.append(max(0, int(filters["min_qualifying"])))
        availability = str(filters.get("availability", "all"))
        if availability == "open":
            having.append("count(*) FILTER (WHERE status='open') > 0")
        elif availability == "closed":
            having.append("count(*) FILTER (WHERE status='closed') > 0")
        elif availability == "both":
            having.extend(["count(*) FILTER (WHERE status='open') > 0", "count(*) FILTER (WHERE status='closed') > 0"])
        elif availability != "all":
            raise ValueError("invalid availability filter")
        if filters.get("entry_from"):
            having.append("max(entry_date) >= ?"); args.append(str(filters["entry_from"]))
        if filters.get("entry_to"):
            having.append("min(entry_date) <= ?"); args.append(str(filters["entry_to"]))
        where_sql = " WHERE " + " AND ".join(conditions) if conditions else ""
        having_sql = " HAVING " + " AND ".join(having) if having else ""
        mae_sql = ("count(mae_pct) FILTER (WHERE status='closed') AS mae_count, "
                   "avg(mae_pct) FILTER (WHERE status='closed') AS mean_mae_pct, "
                   "min(mae_pct) FILTER (WHERE status='closed') AS worst_mae_pct"
                   if mae_available else
                   "NULL::BIGINT AS mae_count, NULL::DOUBLE AS mean_mae_pct, NULL::DOUBLE AS worst_mae_pct")
        grouped = f"""
            SELECT symbol,window_days,target_return_pct,forward_days,
                   max(mean_return_pct) AS stored_mean_return_pct,
                   avg(gross_return_pct) FILTER (WHERE status='closed' AND gross_return_pct IS NOT NULL) AS recalculated_mean_return_pct,
                   median(gross_return_pct) FILTER (WHERE status='closed' AND gross_return_pct IS NOT NULL) AS median_return_pct,
                   count(*) FILTER (WHERE status='closed') AS closed_events,
                   count(*) FILTER (WHERE status='open') AS open_events,
                   100.0*avg(CASE WHEN gross_return_pct>0 THEN 1.0 ELSE 0.0 END) FILTER (WHERE status='closed' AND gross_return_pct IS NOT NULL) AS win_rate_pct,
                   min(gross_return_pct) FILTER (WHERE status='closed') AS worst_return_pct,
                   {mae_sql},
                   max(gross_return_pct) FILTER (WHERE status='closed') AS best_return_pct,
                   stddev_samp(gross_return_pct) FILTER (WHERE status='closed') AS return_stddev_pct,
                   min(entry_date) AS first_entry_date,max(entry_date) AS last_entry_date,
                   max(qualifying_windows) AS qualifying_windows,
                   max(selected_completed_events) AS stored_completed_events
            FROM qualifying_trades {where_sql}
            GROUP BY symbol,window_days,target_return_pct,forward_days {having_sql}
        """
        return grouped, args

    def matching_result_keys(
        self,
        filters: dict[str, Any],
        annotation_keys: Sequence[ParameterKey] | None = None,
    ) -> tuple[list[ParameterKey], dict[str, Any]]:
        """Return every qualifying identity matching the filters, without pagination."""
        grouped, args = self._result_grouped_query(filters, annotation_keys)
        with self.connection() as con:
            self._require_schema(con)
            metadata = self.metadata(con)
            rows = con.execute(
                f"""
                SELECT symbol, window_days, target_return_pct, forward_days
                FROM ({grouped}) grouped
                ORDER BY symbol, window_days, target_return_pct, forward_days
                """,
                args,
            ).fetchall()
        return [ParameterKey(*row) for row in rows], metadata

    def result_page(self, filters: dict[str, Any], annotation_keys: Sequence[ParameterKey] | None = None,
                    annotation_states: dict[ParameterKey, str] | None = None) -> ResultPage:
        sort_name = str(filters.get("sort", "stored_mean"))
        sort = self.RESULT_SORTS.get(sort_name)
        if sort_name != "review_state" and not sort:
            raise ValueError("invalid result sort column")
        if sort_name == "review_state" and annotation_states is None:
            raise ValueError("research status sort requires annotation states")
        direction = str(filters.get("direction", "desc")).lower()
        if direction not in {"asc", "desc"}:
            raise ValueError("invalid sort direction")
        page_size = max(1, min(100, int(filters.get("page_size", 25))))
        requested_page = max(1, int(filters.get("page", 1)))
        with self.connection() as con:
            schema = self._require_schema(con)
            grouped, args = self._result_grouped_query(filters, annotation_keys,
                mae_available="mae_pct" in schema["columns"]["qualifying_trades"])
            total = int(con.execute(f"SELECT count(*) FROM ({grouped}) grouped", args).fetchone()[0])
            pages = max(1, (total + page_size - 1) // page_size)
            page = min(requested_page, pages)
            source = f"({grouped}) grouped"
            order = sort
            state_args: list[Any] = []
            if sort_name == "review_state":
                ranks = {"candidate": 0, "rejected": 1, "reviewing": 2, "shortlisted": 3}
                states = [(key, ranks[state]) for key, state in annotation_states.items()
                          if state in ranks and state != "candidate"]
                if states:
                    values = ",".join("(?,?,?,?,?)" for _ in states)
                    source += (" LEFT JOIN (VALUES " + values + ") AS states"
                               "(symbol,window_days,target_return_pct,forward_days,rank)"
                               " USING (symbol,window_days,target_return_pct,forward_days)")
                    for key, rank in states:
                        state_args.extend([key.symbol, key.window_days, key.target_return_pct,
                                           key.forward_days, rank])
                    order = "coalesce(states.rank,0)"
                else:
                    order = "CAST(0 AS INTEGER)"
            query_args = [*args, *state_args, page_size, (page - 1) * page_size]
            rows = rows_as_dicts(con.execute(
                f"SELECT grouped.* FROM {source} ORDER BY {order} {direction} NULLS LAST,grouped.symbol,grouped.window_days,grouped.target_return_pct,grouped.forward_days LIMIT ? OFFSET ?",
                query_args,
            ))
        for row in rows:
            row["key"] = ParameterKey.from_row(row)
            stored, recalculated = row.get("stored_mean_return_pct"), row.get("recalculated_mean_return_pct")
            row["mean_discrepancy"] = stored is not None and recalculated is not None and abs(stored - recalculated) > .01
            row["low_sample"] = int(row.get("closed_events") or 0) < 10
        return ResultPage(rows, total, page, pages, page_size)

    def _key_where(self, key: ParameterKey) -> tuple[str, list[Any]]:
        return "symbol=? AND window_days=? AND target_return_pct=? AND forward_days=?", [key.symbol, key.window_days, key.target_return_pct, key.forward_days]

    def result_detail(self, key: ParameterKey) -> dict[str, Any] | None:
        where, args = self._key_where(key)
        with self.connection() as con:
            self._require_schema(con)
            summary = rows_as_dicts(con.execute(f"""
                SELECT symbol,window_days,target_return_pct,forward_days,max(mean_return_pct) stored_mean_return_pct,
                       max(qualifying_windows) qualifying_windows,max(unique_target_hit_dates) unique_target_hit_dates,
                       max(selected_non_overlapping_events) selected_non_overlapping_events,
                       max(selected_completed_events) stored_completed_events,
                       count(*) FILTER(WHERE status='closed') closed_events,count(*) FILTER(WHERE status='open') open_events,
                       avg(gross_return_pct) FILTER(WHERE status='closed') recalculated_mean_return_pct,
                       median(gross_return_pct) FILTER(WHERE status='closed') median_return_pct,
                       100.0*avg(CASE WHEN gross_return_pct>0 THEN 1.0 ELSE 0.0 END) FILTER(WHERE status='closed') win_rate_pct,
                       stddev_samp(gross_return_pct) FILTER(WHERE status='closed') return_stddev_pct,
                       min(gross_return_pct) FILTER(WHERE status='closed') worst_return_pct,
                       max(gross_return_pct) FILTER(WHERE status='closed') best_return_pct,
                       min(entry_date) first_entry_date,max(entry_date) last_entry_date
                FROM qualifying_trades WHERE {where}
                GROUP BY symbol,window_days,target_return_pct,forward_days
            """, args))
            if not summary:
                return None
            exits = rows_as_dicts(con.execute(f"""SELECT coalesce(exit_reason,'Outcome unavailable') exit_reason,count(*) trade_count
                FROM qualifying_trades WHERE {where} GROUP BY 1 ORDER BY 2 DESC,1""", args))
            timeline = rows_as_dicts(con.execute(f"""
                SELECT entry_date,exit_date,gross_return_pct,parameter_trade_id,trade_id
                FROM qualifying_trades WHERE {where} AND status='closed' AND gross_return_pct IS NOT NULL
                ORDER BY entry_date,parameter_trade_id LIMIT 5000
            """, args))
            best = rows_as_dicts(con.execute(f"SELECT {TRADE_SELECT} FROM qualifying_trades WHERE {where} AND status='closed' ORDER BY gross_return_pct DESC NULLS LAST LIMIT 5", args))
            worst = rows_as_dicts(con.execute(f"SELECT {TRADE_SELECT} FROM qualifying_trades WHERE {where} AND status='closed' ORDER BY gross_return_pct ASC NULLS LAST LIMIT 5", args))
            recent = rows_as_dicts(con.execute(f"SELECT {TRADE_SELECT} FROM qualifying_trades WHERE {where} ORDER BY entry_date DESC,parameter_trade_id DESC LIMIT 10", args))
        curve, peak, rolling_values = 1.0, 1.0, []
        returns: list[float] = []
        for index, point in enumerate(timeline):
            value = float(point["gross_return_pct"])
            returns.append(value)
            curve *= 1.0 + value / 100.0
            peak = max(peak, curve)
            point["cumulative_pct"] = (curve - 1.0) * 100.0
            point["drawdown_pct"] = (curve / peak - 1.0) * 100.0 if peak else None
            window = returns[max(0, index - 9):index + 1]
            point["rolling_mean_pct"] = sum(window) / len(window)
            point["rolling_count"] = len(window)
            rolling_values.append(point["rolling_mean_pct"])
        item = summary[0]
        item["key"] = key
        item["mean_discrepancy"] = item.get("stored_mean_return_pct") is not None and item.get("recalculated_mean_return_pct") is not None and abs(item["stored_mean_return_pct"] - item["recalculated_mean_return_pct"]) > .01
        item["low_sample"] = int(item.get("closed_events") or 0) < 10
        item["max_drawdown_pct"] = min((p["drawdown_pct"] for p in timeline if p["drawdown_pct"] is not None), default=None)
        return {"summary": item, "exit_reasons": exits, "timeline": timeline, "best": best, "worst": worst, "recent": recent}

    def trade_page(self, filters: dict[str, Any], shortlist_keys: Sequence[ParameterKey] | None = None, limit_override: int | None = None) -> ResultPage:
        conditions: list[str] = []
        args: list[Any] = []
        query = str(filters.get("q", "")).strip()[:200]
        if query:
            conditions.append("lower(symbol) LIKE ? ESCAPE '\\'")
            args.append("%" + query.lower().replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_") + "%")
        for column, key, cast in (("symbol", "symbols", str), ("window_days", "windows", int), ("target_return_pct", "targets", float), ("forward_days", "forwards", int)):
            values = _csv_list(str(filters.get(key, "")), cast)
            if values:
                conditions.append(f"{column} IN ({','.join('?' for _ in values)})"); args.extend(values)
        status = str(filters.get("status", ""))
        if status:
            if status not in {"open", "closed"}: raise ValueError("invalid trade status")
            conditions.append("status=?"); args.append(status)
        for column, key, operator in (("entry_date", "entry_from", ">="), ("entry_date", "entry_to", "<="), ("exit_date", "exit_from", ">="), ("exit_date", "exit_to", "<="), ("gross_return_pct", "return_min", ">="), ("gross_return_pct", "return_max", "<=")):
            if filters.get(key) not in (None, ""):
                conditions.append(f"{column} {operator} ?"); args.append(filters[key])
        if filters.get("exit_reason"):
            conditions.append("exit_reason=?"); args.append(str(filters["exit_reason"])[:100])
        if filters.get("trade_id"):
            conditions.append("(parameter_trade_id=? OR trade_id=?)"); args.extend([str(filters["trade_id"])[:200]] * 2)
        if shortlist_keys is not None:
            conditions.append(self._identity_filter(shortlist_keys, args))
        where_sql = " WHERE " + " AND ".join(conditions) if conditions else ""
        sort = self.TRADE_SORTS.get(str(filters.get("sort", "entry")))
        if not sort: raise ValueError("invalid trade sort column")
        direction = str(filters.get("direction", "desc")).lower()
        if direction not in {"asc", "desc"}: raise ValueError("invalid sort direction")
        page_size = max(1, min(100, int(limit_override or filters.get("page_size", 25))))
        page = 1 if limit_override else max(1, int(filters.get("page", 1)))
        with self.connection() as con:
            self._require_schema(con)
            total = int(con.execute("SELECT count(*) FROM qualifying_trades" + where_sql, args).fetchone()[0])
            pages = max(1, (total + page_size - 1) // page_size)
            page = min(page, pages)
            rows = rows_as_dicts(con.execute(
                f"SELECT {TRADE_SELECT} FROM qualifying_trades{where_sql} ORDER BY {sort} {direction} NULLS LAST,parameter_trade_id LIMIT ? OFFSET ?",
                [*args, page_size, (page - 1) * page_size],
            ))
        for row in rows:
            row["key"] = ParameterKey.from_row(row)
            row["outcome_available"] = row.get("status") == "closed" and row.get("gross_return_pct") is not None
        return ResultPage(rows, total, page, pages, page_size)

    def trade(self, parameter_trade_id: str) -> dict[str, Any] | None:
        with self.connection() as con:
            self._require_schema(con)
            rows = rows_as_dicts(con.execute(f"SELECT {TRADE_SELECT} FROM qualifying_trades WHERE parameter_trade_id=? LIMIT 1", [parameter_trade_id[:200]]))
        return rows[0] if rows else None

    def parameter_exists(self, key: ParameterKey) -> bool:
        where, args = self._key_where(key)
        with self.connection() as con:
            self._require_schema(con)
            return bool(con.execute(
                f"SELECT count(*) > 0 FROM qualifying_trades WHERE {where}", args
            ).fetchone()[0])

    def trade_viewer(self, key: ParameterKey, limit: int = TRADE_VIEWER_LIMIT) -> dict[str, Any] | None:
        """Return one exact parameter identity's canonical trades for charting.

        Column names come only from ``TRADE_VIEWER_FIELDS``. Values, including
        all four identity fields, are bound parameters.
        """
        normalized_limit = max(1, min(TRADE_VIEWER_LIMIT, int(limit)))
        where, args = self._key_where(key)
        with self.connection() as con:
            schema = self._require_schema(con)
            stored_columns = set(schema["columns"]["qualifying_trades"])
            counts = rows_as_dicts(con.execute(f"""
                SELECT count(*) AS total_trades,
                       count(*) FILTER(WHERE status='closed') AS closed_trades,
                       count(*) FILTER(WHERE status='open') AS open_trades,
                       count(*) FILTER(WHERE status NOT IN ('closed','open') OR status IS NULL) AS invalid_status_trades,
                       min(entry_date) AS first_entry_date,max(entry_date) AS last_entry_date
                FROM qualifying_trades WHERE {where}
            """, args))[0]
            total = int(counts["total_trades"] or 0)
            if not total:
                return None

            timestamp_fields = {"entry_timestamp_utc", "exit_timestamp_utc"}
            expressions = []
            for field in TRADE_VIEWER_FIELDS:
                if field not in stored_columns:
                    expressions.append(f'NULL AS "{field}"')
                elif field in timestamp_fields:
                    expressions.append(f'CAST("{field}" AS VARCHAR) AS "{field}"')
                else:
                    expressions.append(f'"{field}"')
            rows = rows_as_dicts(con.execute(
                f"SELECT {','.join(expressions)} FROM qualifying_trades WHERE {where} "
                "ORDER BY entry_date,entry_timestamp_utc,parameter_trade_id LIMIT ?",
                [*args, normalized_limit],
            ))

        issue_counts = {
            "missing_entry_marker": 0, "missing_exit_marker": 0,
            "missing_execution_side": 0, "open_row_with_stored_outcome": 0,
        }
        transactions: list[dict[str, Any]] = []
        outcome_fields = (
            "exit_date", "exit_timestamp_utc", "exit_time_precision", "exit_price",
            "exit_side", "exit_reason", "holding_period_days", "gross_pnl", "net_pnl",
            "gross_return_pct", "net_return_pct", "fees",
        )
        labels = {
            "actual": "Actual trade", "simulated": "Simulated research trade",
            "research": "Hypothetical research outcome",
        }
        for source in rows:
            row = dict(source)
            status = str(row.get("status") or "").lower()
            entry = _viewer_event(row, "entry")
            if entry is None:
                issue_counts["missing_entry_marker"] += 1
            elif entry["role"] is None:
                issue_counts["missing_execution_side"] += 1

            if status == "open":
                if any(row.get(field) is not None for field in outcome_fields):
                    issue_counts["open_row_with_stored_outcome"] += 1
                for field in outcome_fields:
                    row[field] = None
                exit_event = None
            else:
                exit_event = _viewer_event(row, "exit") if status == "closed" else None
                if status == "closed" and exit_event is None:
                    issue_counts["missing_exit_marker"] += 1
                elif exit_event is not None and exit_event["role"] is None:
                    issue_counts["missing_execution_side"] += 1

            if status == "closed":
                net_pnl = _finite_number(row.get("net_pnl"))
                gross_pnl = _finite_number(row.get("gross_pnl"))
                net_return = _finite_number(row.get("net_return_pct"))
                gross_return = _finite_number(row.get("gross_return_pct"))
                pnl = net_pnl if net_pnl is not None else gross_pnl
                pnl_measure = "net_pnl" if net_pnl is not None else "gross_pnl" if gross_pnl is not None else None
                performance = net_return if net_return is not None else gross_return
                performance_measure = "net_return_pct" if net_return is not None else "gross_return_pct" if gross_return is not None else None
            else:
                pnl = performance = None
                pnl_measure = performance_measure = None

            record_type = str(row.get("record_type") or "").lower()
            transactions.append({
                **row,
                "id": row.get("parameter_trade_id"),
                "direction": row.get("position_side"),
                "label": labels.get(record_type, "Research trade"),
                "entry": entry,
                "exit": exit_event,
                "pnl": pnl,
                "pnl_measure": pnl_measure,
                "pnl_label": "Net P&L" if pnl_measure == "net_pnl" else "Gross P&L" if pnl_measure else None,
                "pnl_pct": performance,
                "performance_measure": performance_measure,
                "performance_label": "Net return %" if performance_measure == "net_return_pct" else "Gross return %" if performance_measure else None,
                "horizon_days": key.forward_days,
                "outcome_available": status == "closed" and (pnl is not None or performance is not None),
            })

        issues: list[str] = []
        issue_labels = {
            "missing_entry_marker": "trade(s) have no valid stored entry marker",
            "missing_exit_marker": "closed trade(s) have no valid stored exit marker",
            "missing_execution_side": "event(s) have no valid stored BUY/SELL execution side",
            "open_row_with_stored_outcome": "open trade(s) contained outcome-like values; the viewer keeps them null",
        }
        for name, count in issue_counts.items():
            if count:
                issues.append(f"{count} {issue_labels[name]}")
        invalid_statuses = int(counts.get("invalid_status_trades") or 0)
        if invalid_statuses:
            issues.append(f"{invalid_statuses} trade(s) have an unsupported stored status")

        missing_canonical_fields = [field for field in TRADE_VIEWER_FIELDS if field not in stored_columns]
        returned = len(transactions)
        return {
            "schema_version": 1,
            "parameter": {
                "token": key.token, "symbol": key.symbol, "window_days": key.window_days,
                "target_return_pct": key.target_return_pct, "forward_days": key.forward_days,
            },
            "summary": {
                "selected_trades": total,
                "closed_trades": int(counts.get("closed_trades") or 0),
                "open_trades": int(counts.get("open_trades") or 0),
                "first_entry_date": counts.get("first_entry_date"),
                "last_entry_date": counts.get("last_entry_date"),
                "potential_markers": sum(
                    int(item.get("entry") is not None and item["entry"].get("role") is not None)
                    + int(item.get("exit") is not None and item["exit"].get("role") is not None)
                    for item in transactions
                ),
            },
            "transactions": transactions,
            "truncation": {
                "limit": normalized_limit, "total": total, "returned": returned,
                "truncated": total > returned,
            },
            "data_quality": {
                "issues": issues,
                "missing_canonical_fields": missing_canonical_fields,
            },
        }

    def comparison(self, keys: Sequence[ParameterKey]) -> list[dict[str, Any]]:
        if len(keys) > 6:
            raise ValueError("compare at most six parameter sets")
        return [detail for key in keys if (detail := self.result_detail(key)) is not None]

    def first_parameter_key(self) -> ParameterKey | None:
        """Return a deterministic valid starting point for standalone analyses."""
        with self.connection() as con:
            self._require_schema(con)
            row = con.execute("""
                SELECT symbol, window_days, target_return_pct, forward_days
                FROM qualifying_trades
                WHERE symbol IS NOT NULL AND window_days > 0 AND forward_days > 0
                  AND isfinite(target_return_pct)
                ORDER BY symbol, window_days, target_return_pct, forward_days
                LIMIT 1
            """).fetchone()
        return ParameterKey(*row) if row else None

    def existing_keys(self, keys: Sequence[ParameterKey]) -> set[str]:
        if not keys:
            return set()
        rows = []
        with self.connection() as con:
            self._require_schema(con)
            # Bound expression depth for batch publication of up to 10,000 keys.
            for offset in range(0, len(keys), 250):
                args: list[Any] = []
                where = self._identity_filter(keys[offset:offset + 250], args)
                rows.extend(con.execute(f"SELECT DISTINCT symbol,window_days,target_return_pct,forward_days FROM qualifying_trades WHERE {where}", args).fetchall())
        return {ParameterKey(str(row[0]), int(row[1]), float(row[2]), int(row[3])).token for row in rows}

    def neighborhood(self, symbol: str, fixed_dimension: NeighborhoodDimension | None, fixed_value: Any,
                     metric: str = "mean") -> dict[str, Any]:
        """Return a symbol's full parameter grid or one two-dimensional slice.

        SQL identifiers and metric expressions come exclusively from the allowlists
        above.  Browser values are used only as bound query parameters.
        """
        metric_spec = self.NEIGHBORHOOD_METRICS.get(metric)
        dimension = self.NEIGHBORHOOD_DIMENSIONS.get(fixed_dimension) if fixed_dimension is not None else None
        if not metric_spec:
            raise ValueError("invalid neighborhood metric")
        if fixed_dimension is not None and not dimension:
            raise ValueError("invalid neighborhood fixed dimension")
        if not symbol or len(symbol) > 40:
            raise ValueError("invalid neighborhood symbol")
        normalized_fixed_value = None
        if fixed_dimension in {"window_days", "forward_days"}:
            try:
                normalized_fixed_value = int(fixed_value)
                if float(fixed_value) != normalized_fixed_value or normalized_fixed_value <= 0:
                    raise ValueError
            except (TypeError, ValueError, OverflowError) as exc:
                raise ValueError("invalid neighborhood fixed value") from exc
        elif fixed_dimension is not None:
            try:
                normalized_fixed_value = float(fixed_value)
                if not math.isfinite(normalized_fixed_value):
                    raise ValueError
            except (TypeError, ValueError, OverflowError) as exc:
                raise ValueError("invalid neighborhood fixed value") from exc

        expression, metric_label, metric_suffix, metric_digits = metric_spec
        x_dimension = dimension["x_dimension"] if dimension else None
        y_dimension = dimension["y_dimension"] if dimension else None

        def coordinate_label(name: str, value: Any) -> str:
            compact = f"{float(value):g}" if name == "target_return_pct" else str(int(value))
            prefix, suffix = {
                "window_days": ("W", "d"), "target_return_pct": ("T", "%"), "forward_days": ("H", "d"),
            }[name]
            return f"{prefix}{compact}{suffix}"

        columns = f"{x_dimension},{y_dimension}" if dimension else "window_days,target_return_pct,forward_days"
        where = f"symbol=? AND {fixed_dimension}=?" if dimension else "symbol=?"
        args = [symbol, normalized_fixed_value] if dimension else [symbol]
        with self.connection() as con:
            self._require_schema(con)
            cells = rows_as_dicts(con.execute(f"""
                SELECT {columns},{expression} AS metric_value,
                       count(*) FILTER(WHERE status='closed') sample_count
                FROM qualifying_trades WHERE {where}
                GROUP BY {columns} ORDER BY {columns}
            """, args))
        for cell in cells:
            if dimension:
                cell.update({
                    "x_dimension": x_dimension, "x_value": cell[x_dimension], "x_label": dimension["x_label"],
                    "y_dimension": y_dimension, "y_value": cell[y_dimension], "y_label": dimension["y_label"],
                    "fixed_dimension": fixed_dimension, "fixed_value": normalized_fixed_value,
                    "fixed_label": dimension["display_label"],
                    "fixed_value_label": coordinate_label(fixed_dimension, normalized_fixed_value)[1:],
                    "coordinate_label": f"{coordinate_label(x_dimension, cell[x_dimension])} · {coordinate_label(y_dimension, cell[y_dimension])}",
                })
            else:
                cell["coordinate_label"] = " · ".join(
                    coordinate_label(name, cell[name])
                    for name in ("window_days", "target_return_pct", "forward_days")
                )
        return {
            "symbol": symbol, "metric": metric, "metric_label": metric_label,
            "metric_suffix": metric_suffix, "metric_digits": metric_digits,
            "fixed_dimension": fixed_dimension, "fixed_value": normalized_fixed_value,
            "fixed_label": dimension["display_label"] if dimension else None,
            "fixed_name": dimension["label"] if dimension else None,
            "fixed_value_suffix": dimension["value_suffix"] if dimension else "",
            "fixed_value_label": coordinate_label(fixed_dimension, normalized_fixed_value)[1:] if dimension else "",
            "x_dimension": x_dimension, "x_label": dimension["x_label"] if dimension else None,
            "y_dimension": y_dimension, "y_label": dimension["y_label"] if dimension else None,
            "cells": cells,
        }

    def cross_symbol(self, window: int, target: float, forward: int) -> list[dict[str, Any]]:
        with self.connection() as con:
            self._require_schema(con)
            return rows_as_dicts(con.execute("""
                SELECT symbol,avg(gross_return_pct) FILTER(WHERE status='closed') mean_return_pct,
                       median(gross_return_pct) FILTER(WHERE status='closed') median_return_pct,
                       100.0*avg(CASE WHEN gross_return_pct>0 THEN 1.0 ELSE 0.0 END) FILTER(WHERE status='closed') win_rate_pct,
                       count(*) FILTER(WHERE status='closed') closed_events,count(*) FILTER(WHERE status='open') open_events,
                       min(gross_return_pct) FILTER(WHERE status='closed') worst_return_pct
                FROM qualifying_trades WHERE window_days=? AND target_return_pct=? AND forward_days=?
                GROUP BY symbol ORDER BY mean_return_pct DESC NULLS LAST,symbol
            """, [int(window), float(target), int(forward)]))

    def quality(self) -> dict[str, Any]:
        state = self.file_state()
        try:
            with self.connection() as con:
                schema = self.schema(con)
                if not schema["compatible"]:
                    return {"available": True, "compatible": False, "file": state, "schema": schema, "checks": {}, "metadata": {}}
                metadata = self.metadata(con)
                checks = rows_as_dicts(con.execute("""
                    SELECT count(*) AS row_count,
                      count(DISTINCT (symbol,window_days,target_return_pct,forward_days)) unique_parameter_sets,
                      count(*)-count(DISTINCT parameter_trade_id) duplicate_parameter_trade_ids,
                      count(*) FILTER(WHERE status='closed') closed_rows,
                      count(*) FILTER(WHERE status='open') open_rows,
                      count(*) FILTER(WHERE status NOT IN ('closed','open') OR status IS NULL) invalid_status_rows,
                      count(*) FILTER(WHERE status='open' AND (exit_date IS NOT NULL OR gross_return_pct IS NOT NULL)) open_rows_with_outcome,
                      count(*) FILTER(WHERE status='closed' AND (exit_date IS NULL OR gross_return_pct IS NULL)) closed_rows_missing_outcome,
                      count(*) FILTER(WHERE entry_date IS NULL OR entry_price IS NULL) rows_missing_entry,
                      count(*) FILTER(WHERE gross_return_pct IS NOT NULL AND NOT isfinite(gross_return_pct)) nonfinite_returns,
                      min(entry_date) first_entry_date,max(entry_date) last_entry_date,min(exit_date) first_exit_date,max(exit_date) last_exit_date
                    FROM qualifying_trades
                """))[0]
                discrepancies = rows_as_dicts(con.execute("""
                    WITH grouped AS (
                      SELECT symbol,window_days,target_return_pct,forward_days,max(mean_return_pct) AS stored_mean,
                             avg(gross_return_pct) FILTER(WHERE status='closed') AS recalculated_mean
                      FROM qualifying_trades GROUP BY symbol,window_days,target_return_pct,forward_days
                    ) SELECT count(*) AS material_discrepancies,max(abs(stored_mean-recalculated_mean)) AS maximum_absolute_difference_pct
                      FROM grouped WHERE abs(stored_mean-recalculated_mean)>.01
                """))[0]
                grid = rows_as_dicts(con.execute("""
                    SELECT list(DISTINCT window_days ORDER BY window_days) windows,
                           list(DISTINCT target_return_pct ORDER BY target_return_pct) targets,
                           list(DISTINCT forward_days ORDER BY forward_days) horizons
                    FROM qualifying_trades
                """))[0]
            checks.update(discrepancies)
            return {"available": True, "compatible": True, "file": state, "schema": schema, "checks": checks, "metadata": metadata, "observed_grid": grid}
        except ResearchUnavailable as exc:
            return {"available": False, "compatible": False, "file": state, "error": str(exc), "schema": None, "checks": {}, "metadata": {}}
