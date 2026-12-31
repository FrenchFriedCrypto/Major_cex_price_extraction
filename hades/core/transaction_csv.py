#!/usr/bin/env python3
"""Canonical transaction-detail CSV normalization, validation, and export.

The research scripts keep their strategy calculations in their native tables and
adapt only their row-level transaction output through this module.  This keeps
schema concerns separate from signal selection and financial calculations.
"""

from __future__ import annotations

import csv
import hashlib
import json
import math
import re
from collections import Counter
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any, Iterable, Iterator, Mapping, Sequence

import pandas as pd


SCHEMA_VERSION = "1.0"
NULL_VALUE = ""

TRADE_CORE_COLUMNS = (
    "schema_version",
    "trade_id",
    "strategy_id",
    "run_id",
    "source_event_id",
    "record_type",
    "symbol",
    "market_id",
    "position_side",
    "entry_side",
    "exit_side",
    "status",
    "entry_time_precision",
    "entry_date",
    "entry_timestamp_utc",
    "entry_price",
    "exit_time_precision",
    "exit_date",
    "exit_timestamp_utc",
    "exit_price",
    "quantity",
    "quantity_unit",
    "entry_notional",
    "notional_currency",
    "holding_period_days",
    "holding_period_bars",
    "research_horizon_days",
    "exit_reason",
    "gross_pnl",
    "net_pnl",
    "pnl_currency",
    "fees",
    "fee_currency",
    "gross_return_fraction",
    "gross_return_pct",
    "net_return_fraction",
    "net_return_pct",
)

FILL_CORE_COLUMNS = (
    "schema_version",
    "trade_id",
    "fill_id",
    "strategy_id",
    "run_id",
    "source_event_id",
    "record_type",
    "symbol",
    "market_id",
    "position_side",
    "fill_role",
    "execution_side",
    "fill_sequence",
    "fill_count",
    "time_precision",
    "fill_date",
    "fill_timestamp_utc",
    "price",
    "quantity",
    "quantity_unit",
    "notional",
    "notional_currency",
    "fee",
    "fee_currency",
    "venue",
    "order_type",
)

TRADE_NUMERIC_COLUMNS = frozenset(
    {
        "entry_price",
        "exit_price",
        "quantity",
        "entry_notional",
        "holding_period_days",
        "holding_period_bars",
        "research_horizon_days",
        "gross_pnl",
        "net_pnl",
        "fees",
        "gross_return_fraction",
        "gross_return_pct",
        "net_return_fraction",
        "net_return_pct",
    }
)

FILL_NUMERIC_COLUMNS = frozenset(
    {"fill_sequence", "fill_count", "price", "quantity", "notional", "fee"}
)

SNAKE_CASE_RE = re.compile(r"^[a-z][a-z0-9_]*$")
DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
RECORD_TYPES = frozenset({"actual", "simulated", "research"})
POSITION_SIDES = frozenset({"long", "short"})
EXECUTION_SIDES = frozenset({"buy", "sell"})
STATUSES = frozenset({"open", "closed"})
TIME_PRECISIONS = frozenset({"date", "timestamp"})
FILL_ROLES = frozenset({"entry", "exit"})


class TransactionSchemaError(ValueError):
    """Raised when canonical transaction rows violate the documented contract."""

    def __init__(self, issues: Sequence[str]):
        self.issues = tuple(issues)
        super().__init__("; ".join(self.issues))


def _identity_value(value: Any) -> Any:
    if value is None or value is pd.NA:
        return None
    # The canonical trade/fill IDs overwhelmingly contain ordinary strings
    # and integers. Preserve the fallback for subclasses and other scalars.
    if type(value) in (str, int, bool):
        return value
    if isinstance(value, float) and math.isnan(value):
        return None
    if isinstance(value, (date, datetime, pd.Timestamp)):
        return pd.Timestamp(value).isoformat()
    if isinstance(value, Path):
        return str(value)
    if isinstance(value, range):
        return list(value)
    if isinstance(value, Mapping):
        return {str(key): _identity_value(value[key]) for key in sorted(value)}
    if isinstance(value, (list, tuple)):
        return [_identity_value(item) for item in value]
    return value


def stable_id(namespace: str, *identity_parts: Any) -> str:
    """Return a deterministic ID from semantic identity fields, never row order."""
    normalized_namespace = re.sub(r"[^a-z0-9]+", "-", namespace.lower()).strip("-")
    if not normalized_namespace:
        raise ValueError("namespace must contain letters or numbers")
    payload = json.dumps(
        [_identity_value(part) for part in identity_parts],
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")
    digest = hashlib.sha256(payload).hexdigest()[:20]
    return f"{normalized_namespace}-{digest}"


def stable_run_id(strategy_id: str, config_identity: Mapping[str, Any]) -> str:
    """Build a stable run/configuration ID from calculation-relevant settings."""
    return stable_id(f"{strategy_id}-run", config_identity)


_STABLE_ID_COMPONENT = re.compile(r"(?:^|(?<=:))[a-z0-9]+(?:-[a-z0-9]+)*-([0-9a-f]{20})(?=:|$)")


def compact_stable_id(value: Any) -> Any:
    """Remove display namespaces from stored IDs, retaining each digest and separator.

    Use at artifact storage boundaries, not when deriving identities: existing
    public identities and hashes of compound identity inputs must stay stable.
    """
    return _STABLE_ID_COMPONENT.sub(r"\1", value) if isinstance(value, str) else value


def empty_trade_record(**values: Any) -> dict[str, Any]:
    row = {column: None for column in TRADE_CORE_COLUMNS}
    row["schema_version"] = SCHEMA_VERSION
    row.update(values)
    return row


def empty_fill_record(**values: Any) -> dict[str, Any]:
    row = {column: None for column in FILL_CORE_COLUMNS}
    row["schema_version"] = SCHEMA_VERSION
    row.update(values)
    return row


def _is_null(value: Any) -> bool:
    if value is None or value is pd.NA:
        return True
    kind = type(value)
    if kind is float:
        return math.isnan(value)
    if kind in (int, bool):
        return False
    if isinstance(value, str):
        return not value.strip()
    try:
        missing = pd.isna(value)
    except (TypeError, ValueError):
        return False
    try:
        return bool(missing)
    except (TypeError, ValueError):
        return False


def _finite_number(value: Any) -> float | None:
    if type(value) is float:
        return value if math.isfinite(value) else None
    if type(value) is int:
        numeric = float(value)
        return numeric if math.isfinite(numeric) else None
    if _is_null(value) or isinstance(value, bool):
        return None
    try:
        numeric = float(value)
    except (TypeError, ValueError):
        return None
    return numeric if math.isfinite(numeric) else None


def _strict_date(value: Any) -> str | None:
    if _is_null(value):
        return None
    if isinstance(value, datetime):
        return None
    if isinstance(value, pd.Timestamp):
        if value.time() != datetime.min.time():
            return None
        value = value.date()
    if isinstance(value, date):
        return value.isoformat()
    text = str(value).strip()
    if not DATE_RE.fullmatch(text):
        return None
    try:
        return date.fromisoformat(text).isoformat()
    except ValueError:
        return None


def _utc_timestamp(value: Any) -> str | None:
    if _is_null(value):
        return None
    try:
        parsed = pd.Timestamp(value)
    except (TypeError, ValueError):
        return None
    if pd.isna(parsed) or parsed.tzinfo is None:
        return None
    parsed = parsed.tz_convert("UTC")
    return parsed.isoformat().replace("+00:00", "Z")


def _validate_extension_columns(
    extension_columns: Sequence[str], core_columns: Sequence[str]
) -> tuple[str, ...]:
    extensions = tuple(extension_columns)
    issues: list[str] = []
    if len(set(extensions)) != len(extensions):
        issues.append("extension columns contain duplicates")
    for column in extensions:
        if not SNAKE_CASE_RE.fullmatch(column):
            issues.append(f"extension column {column!r} is not snake_case")
        if column in core_columns:
            issues.append(f"extension column {column!r} duplicates a core column")
    if issues:
        raise TransactionSchemaError(issues)
    return extensions


def _records(value: Iterable[Mapping[str, Any]] | pd.DataFrame) -> list[dict[str, Any]]:
    if isinstance(value, pd.DataFrame):
        return value.to_dict("records")
    return [dict(row) for row in value]


def _time_value(row: Mapping[str, Any], prefix: str) -> tuple[str | None, Any]:
    precision = str(row.get(f"{prefix}_time_precision") or "").strip().lower()
    if precision == "date":
        return _strict_date(row.get(f"{prefix}_date")), row.get(f"{prefix}_date")
    if precision == "timestamp":
        return _utc_timestamp(row.get(f"{prefix}_timestamp_utc")), row.get(
            f"{prefix}_timestamp_utc"
        )
    return None, None


def _chronological_value(row: Mapping[str, Any], prefix: str) -> pd.Timestamp | None:
    value, _ = _time_value(row, prefix)
    if value is None:
        return None
    parsed = pd.Timestamp(value)
    if parsed.tzinfo is not None:
        parsed = parsed.tz_convert("UTC").tz_localize(None)
    return parsed


def _validate_trade_row(row: Mapping[str, Any], row_number: int) -> list[str]:
    label = f"row {row_number}"
    issues: list[str] = []
    required_text = (
        "schema_version",
        "trade_id",
        "strategy_id",
        "record_type",
        "symbol",
        "position_side",
        "entry_side",
        "status",
        "entry_time_precision",
    )
    for column in required_text:
        if _is_null(row.get(column)):
            issues.append(f"{label}: {column} is required")

    if str(row.get("schema_version") or "") != SCHEMA_VERSION:
        issues.append(f"{label}: unsupported schema_version {row.get('schema_version')!r}")
    if str(row.get("record_type") or "") not in RECORD_TYPES:
        issues.append(f"{label}: record_type must be one of {sorted(RECORD_TYPES)}")
    if str(row.get("position_side") or "") not in POSITION_SIDES:
        issues.append(f"{label}: position_side must be long or short")
    if str(row.get("entry_side") or "") not in EXECUTION_SIDES:
        issues.append(f"{label}: entry_side must be buy or sell")
    if str(row.get("status") or "") not in STATUSES:
        issues.append(f"{label}: status must be open or closed")

    side = str(row.get("position_side") or "")
    entry_side = str(row.get("entry_side") or "")
    if side == "long" and entry_side != "buy":
        issues.append(f"{label}: long positions must enter with buy")
    if side == "short" and entry_side != "sell":
        issues.append(f"{label}: short positions must enter with sell")

    entry_precision = str(row.get("entry_time_precision") or "")
    entry_value, _ = _time_value(row, "entry")
    if entry_precision not in TIME_PRECISIONS:
        issues.append(f"{label}: entry_time_precision must be date or timestamp")
    elif entry_value is None:
        issues.append(f"{label}: entry {entry_precision} is missing or invalid")
    if entry_precision == "date" and not _is_null(row.get("entry_timestamp_utc")):
        issues.append(f"{label}: date-only entry must not contain entry_timestamp_utc")
    if entry_precision == "timestamp" and not _is_null(row.get("entry_date")):
        issues.append(f"{label}: timestamp entry must not contain entry_date")

    entry_price = _finite_number(row.get("entry_price"))
    if entry_price is None or entry_price <= 0:
        issues.append(f"{label}: entry_price must be finite and positive")

    status = str(row.get("status") or "")
    exit_precision = str(row.get("exit_time_precision") or "")
    exit_value, _ = _time_value(row, "exit")
    exit_price = _finite_number(row.get("exit_price"))
    if status == "closed":
        if exit_precision not in TIME_PRECISIONS:
            issues.append(f"{label}: closed trade requires exit_time_precision")
        elif exit_value is None:
            issues.append(f"{label}: closed trade has missing or invalid exit time")
        if exit_price is None or exit_price <= 0:
            issues.append(f"{label}: closed trade requires a finite positive exit_price")
        expected_side = "sell" if side == "long" else "buy"
        if str(row.get("exit_side") or "") != expected_side:
            issues.append(f"{label}: {side} position must exit with {expected_side}")
        if _is_null(row.get("exit_reason")):
            issues.append(f"{label}: closed trade requires exit_reason")
        entry_chrono = _chronological_value(row, "entry")
        exit_chrono = _chronological_value(row, "exit")
        if entry_chrono is not None and exit_chrono is not None and exit_chrono < entry_chrono:
            issues.append(f"{label}: exit precedes entry")
    elif status == "open":
        for column in (
            "exit_side",
            "exit_time_precision",
            "exit_date",
            "exit_timestamp_utc",
            "exit_price",
            "exit_reason",
            "gross_pnl",
            "net_pnl",
            "gross_return_fraction",
            "gross_return_pct",
            "net_return_fraction",
            "net_return_pct",
        ):
            if not _is_null(row.get(column)):
                issues.append(f"{label}: open trade must leave {column} null")

    if exit_precision == "date" and not _is_null(row.get("exit_timestamp_utc")):
        issues.append(f"{label}: date-only exit must not contain exit_timestamp_utc")
    if exit_precision == "timestamp" and not _is_null(row.get("exit_date")):
        issues.append(f"{label}: timestamp exit must not contain exit_date")

    for column in TRADE_NUMERIC_COLUMNS:
        raw = row.get(column)
        if not _is_null(raw) and _finite_number(raw) is None:
            issues.append(f"{label}: {column} must be finite or null")
    for column in ("quantity", "entry_notional"):
        numeric = _finite_number(row.get(column))
        if numeric is not None and numeric <= 0:
            issues.append(f"{label}: {column} must be positive when present")
    if _finite_number(row.get("quantity")) is not None and _is_null(
        row.get("quantity_unit")
    ):
        issues.append(f"{label}: quantity_unit is required with quantity")
    if _finite_number(row.get("entry_notional")) is not None and _is_null(
        row.get("notional_currency")
    ):
        issues.append(f"{label}: notional_currency is required with entry_notional")
    if any(
        _finite_number(row.get(column)) is not None
        for column in ("gross_pnl", "net_pnl")
    ) and _is_null(row.get("pnl_currency")):
        issues.append(f"{label}: pnl_currency is required with monetary P&L")
    if _finite_number(row.get("fees")) is not None and _is_null(
        row.get("fee_currency")
    ):
        issues.append(f"{label}: fee_currency is required with fees")
    for column in ("holding_period_days", "holding_period_bars", "fees"):
        numeric = _finite_number(row.get(column))
        if numeric is not None and numeric < 0:
            issues.append(f"{label}: {column} must be nonnegative when present")
    horizon = _finite_number(row.get("research_horizon_days"))
    if horizon is not None and (horizon <= 0 or not horizon.is_integer()):
        issues.append(
            f"{label}: research_horizon_days must be a positive integer when present"
        )
    holding_bars = _finite_number(row.get("holding_period_bars"))
    if holding_bars is not None and not holding_bars.is_integer():
        issues.append(f"{label}: holding_period_bars must be an integer when present")

    for fraction_column, pct_column in (
        ("gross_return_fraction", "gross_return_pct"),
        ("net_return_fraction", "net_return_pct"),
    ):
        fraction = _finite_number(row.get(fraction_column))
        percentage = _finite_number(row.get(pct_column))
        if fraction is not None and percentage is not None:
            if not math.isclose(percentage, fraction * 100.0, rel_tol=1e-10, abs_tol=1e-10):
                issues.append(
                    f"{label}: {pct_column} must equal 100 * {fraction_column}"
                )
    return issues


def _normalize_cell(value: Any) -> Any:
    if value is None or value is pd.NA:
        return None
    kind = type(value)
    if kind is str:
        return value if value.strip() else None
    if kind is float:
        return None if math.isnan(value) else value
    if kind in (int, bool):
        return value
    if _is_null(value):
        return None
    if isinstance(value, bool):
        return value
    if isinstance(value, pd.Timestamp):
        return value.to_pydatetime()
    return value


def _validated_trade_rows(
    rows: Iterable[Mapping[str, Any]] | pd.DataFrame,
    columns: Sequence[str],
) -> Iterator[dict[str, Any]]:
    """Normalize and check every row; exhaust to check all issues and IDs."""
    source_rows = _records(rows)
    issues: list[str] = []
    allowed = set(columns)
    trade_ids: Counter[str] = Counter()
    for row_number, source in enumerate(source_rows, start=2):
        unknown = sorted(set(source).difference(allowed))
        if unknown:
            issues.append(f"row {row_number}: undeclared columns {unknown}")
        row = {column: _normalize_cell(source.get(column)) for column in columns}
        row["schema_version"] = row.get("schema_version") or SCHEMA_VERSION
        if row.get("entry_time_precision") == "date":
            row["entry_date"] = _strict_date(row.get("entry_date"))
        elif row.get("entry_time_precision") == "timestamp":
            row["entry_timestamp_utc"] = _utc_timestamp(
                row.get("entry_timestamp_utc")
            )
        if row.get("exit_time_precision") == "date":
            row["exit_date"] = _strict_date(row.get("exit_date"))
        elif row.get("exit_time_precision") == "timestamp":
            row["exit_timestamp_utc"] = _utc_timestamp(
                row.get("exit_timestamp_utc")
            )
        issues.extend(_validate_trade_row(row, row_number))
        trade_ids[str(row.get("trade_id") or "")] += 1
        yield row

    duplicates = sorted(
        value for value, count in trade_ids.items() if value and count > 1
    )
    if duplicates:
        issues.append(f"duplicate trade_id values: {duplicates[:10]}")
    if issues:
        raise TransactionSchemaError(issues)


def validate_trade_records(
    rows: Iterable[Mapping[str, Any]] | pd.DataFrame,
    *,
    extension_columns: Sequence[str] = (),
) -> None:
    """Apply the CSV trade contract without retaining or sorting an output frame."""
    extensions = _validate_extension_columns(extension_columns, TRADE_CORE_COLUMNS)
    for _ in _validated_trade_rows(rows, (*TRADE_CORE_COLUMNS, *extensions)):
        pass


def prepare_trade_frame(
    rows: Iterable[Mapping[str, Any]] | pd.DataFrame,
    *,
    extension_columns: Sequence[str] = (),
) -> pd.DataFrame:
    """Validate and deterministically order canonical trade rows."""
    extensions = _validate_extension_columns(extension_columns, TRADE_CORE_COLUMNS)
    columns = (*TRADE_CORE_COLUMNS, *extensions)
    normalized_rows = list(_validated_trade_rows(rows, columns))
    normalized_rows.sort(
        key=lambda row: (
            str(row.get("strategy_id") or ""),
            str(row.get("symbol") or ""),
            _chronological_value(row, "entry") or pd.Timestamp.max,
            _finite_number(row.get("research_horizon_days")) or -1,
            str(row.get("trade_id") or ""),
        )
    )
    return pd.DataFrame.from_records(normalized_rows, columns=columns)


def _validate_fill_row(row: Mapping[str, Any], row_number: int) -> list[str]:
    label = f"row {row_number}"
    issues: list[str] = []
    for column in (
        "schema_version",
        "trade_id",
        "fill_id",
        "strategy_id",
        "record_type",
        "symbol",
        "position_side",
        "fill_role",
        "execution_side",
        "quantity_unit",
        "notional_currency",
        "time_precision",
    ):
        if _is_null(row.get(column)):
            issues.append(f"{label}: {column} is required")
    if str(row.get("schema_version") or "") != SCHEMA_VERSION:
        issues.append(f"{label}: unsupported schema_version {row.get('schema_version')!r}")
    if str(row.get("record_type") or "") not in RECORD_TYPES:
        issues.append(f"{label}: invalid record_type")
    if str(row.get("position_side") or "") not in POSITION_SIDES:
        issues.append(f"{label}: invalid position_side")
    if str(row.get("fill_role") or "") not in FILL_ROLES:
        issues.append(f"{label}: fill_role must be entry or exit")
    if str(row.get("execution_side") or "") not in EXECUTION_SIDES:
        issues.append(f"{label}: execution_side must be buy or sell")
    side = str(row.get("position_side") or "")
    role = str(row.get("fill_role") or "")
    expected_execution_side = {
        ("long", "entry"): "buy",
        ("long", "exit"): "sell",
        ("short", "entry"): "sell",
        ("short", "exit"): "buy",
    }.get((side, role))
    if expected_execution_side and row.get("execution_side") != expected_execution_side:
        issues.append(
            f"{label}: {side} {role} fill must use {expected_execution_side}"
        )

    precision = str(row.get("time_precision") or "")
    if precision == "date":
        valid_time = _strict_date(row.get("fill_date"))
        if not _is_null(row.get("fill_timestamp_utc")):
            issues.append(f"{label}: date-only fill must not contain fill_timestamp_utc")
    elif precision == "timestamp":
        valid_time = _utc_timestamp(row.get("fill_timestamp_utc"))
        if not _is_null(row.get("fill_date")):
            issues.append(f"{label}: timestamp fill must not contain fill_date")
    else:
        valid_time = None
        issues.append(f"{label}: time_precision must be date or timestamp")
    if valid_time is None:
        issues.append(f"{label}: fill time is missing or invalid")

    for column in FILL_NUMERIC_COLUMNS:
        raw = row.get(column)
        if not _is_null(raw) and _finite_number(raw) is None:
            issues.append(f"{label}: {column} must be finite or null")
    sequence = _finite_number(row.get("fill_sequence"))
    count = _finite_number(row.get("fill_count"))
    if sequence is None or not sequence.is_integer() or sequence <= 0:
        issues.append(f"{label}: fill_sequence must be a positive integer")
    if count is None or not count.is_integer() or count <= 0:
        issues.append(f"{label}: fill_count must be a positive integer")
    if sequence is not None and count is not None and sequence > count:
        issues.append(f"{label}: fill_sequence cannot exceed fill_count")
    for column in ("price", "quantity", "notional"):
        numeric = _finite_number(row.get(column))
        if numeric is None or numeric <= 0:
            issues.append(f"{label}: {column} must be finite and positive")
    fee = _finite_number(row.get("fee"))
    if fee is not None and fee < 0:
        issues.append(f"{label}: fee must be nonnegative")
    if fee is not None and _is_null(row.get("fee_currency")):
        issues.append(f"{label}: fee_currency is required with fee")
    return issues


def prepare_fill_frame(
    rows: Iterable[Mapping[str, Any]] | pd.DataFrame,
    *,
    extension_columns: Sequence[str] = (),
    parent_trade_ids: Iterable[str] | None = None,
) -> pd.DataFrame:
    """Validate and deterministically order linked execution-fill rows."""
    extensions = _validate_extension_columns(extension_columns, FILL_CORE_COLUMNS)
    columns = (*FILL_CORE_COLUMNS, *extensions)
    source_rows = _records(rows)
    issues: list[str] = []
    allowed = set(columns)
    normalized_rows: list[dict[str, Any]] = []
    for row_number, source in enumerate(source_rows, start=2):
        unknown = sorted(set(source).difference(allowed))
        if unknown:
            issues.append(f"row {row_number}: undeclared columns {unknown}")
        row = {column: _normalize_cell(source.get(column)) for column in columns}
        row["schema_version"] = row.get("schema_version") or SCHEMA_VERSION
        if row.get("time_precision") == "date":
            row["fill_date"] = _strict_date(row.get("fill_date"))
        elif row.get("time_precision") == "timestamp":
            row["fill_timestamp_utc"] = _utc_timestamp(
                row.get("fill_timestamp_utc")
            )
        normalized_rows.append(row)
        issues.extend(_validate_fill_row(row, row_number))

    fill_ids = [str(row.get("fill_id") or "") for row in normalized_rows]
    duplicates = sorted(
        value for value, count in Counter(fill_ids).items() if value and count > 1
    )
    if duplicates:
        issues.append(f"duplicate fill_id values: {duplicates[:10]}")
    sequence_keys = [
        (str(row.get("trade_id") or ""), str(row.get("fill_role") or ""), row.get("fill_sequence"))
        for row in normalized_rows
    ]
    sequence_counts = Counter()
    unhashable_sequences = []
    for value in sequence_keys:
        try:
            sequence_counts[value] += 1
        except TypeError:
            # A unique invalid, unhashable sequence still reaches row validation.
            # Repeated unhashable keys raised TypeError in the original set check.
            if value in unhashable_sequences:
                raise
            unhashable_sequences.append(value)
    duplicate_sequences = sorted(
        value for value, count in sequence_counts.items() if count > 1
    )
    if duplicate_sequences:
        issues.append(f"duplicate trade/fill-role/sequence values: {duplicate_sequences[:10]}")
    if parent_trade_ids is not None:
        parents = set(parent_trade_ids)
        orphans = sorted(
            {str(row.get("trade_id") or "") for row in normalized_rows}.difference(parents)
        )
        if orphans:
            issues.append(f"fill rows reference unknown trade_id values: {orphans[:10]}")
    if issues:
        raise TransactionSchemaError(issues)

    normalized_rows.sort(
        key=lambda row: (
            str(row.get("trade_id") or ""),
            0 if row.get("fill_role") == "entry" else 1,
            int(float(row.get("fill_sequence") or 0)),
            str(row.get("fill_id") or ""),
        )
    )
    return pd.DataFrame.from_records(normalized_rows, columns=columns)


def _serialize(value: Any) -> str:
    if _is_null(value):
        return NULL_VALUE
    if isinstance(value, bool) or type(value).__name__ == "bool_":
        return "true" if value else "false"
    if isinstance(value, pd.Timestamp):
        value = value.to_pydatetime()
    if isinstance(value, datetime):
        if value.tzinfo is None:
            return value.isoformat()
        return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, float):
        if not math.isfinite(value):
            raise TransactionSchemaError(["cannot serialize a nonfinite number"])
        if value.is_integer():
            return str(int(value))
        return repr(value)
    return str(value)


def _write_frame(frame: pd.DataFrame, path: str | Path) -> Path:
    destination = Path(path)
    destination.parent.mkdir(parents=True, exist_ok=True)
    with destination.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(
            handle,
            fieldnames=list(frame.columns),
            extrasaction="raise",
            quoting=csv.QUOTE_MINIMAL,
            lineterminator="\n",
        )
        writer.writeheader()
        for record in frame.to_dict("records"):
            writer.writerow({column: _serialize(record[column]) for column in frame.columns})
    return destination


def write_trade_csv(
    rows: Iterable[Mapping[str, Any]] | pd.DataFrame,
    path: str | Path,
    *,
    extension_columns: Sequence[str] = (),
) -> pd.DataFrame:
    """Validate and write a UTF-8 canonical trade CSV, including empty headers."""
    frame = prepare_trade_frame(rows, extension_columns=extension_columns)
    _write_frame(frame, path)
    return frame


def write_fill_csv(
    rows: Iterable[Mapping[str, Any]] | pd.DataFrame,
    path: str | Path,
    *,
    extension_columns: Sequence[str] = (),
    parent_trade_ids: Iterable[str] | None = None,
) -> pd.DataFrame:
    """Validate and write a UTF-8 linked fill CSV, including empty headers."""
    frame = prepare_fill_frame(
        rows,
        extension_columns=extension_columns,
        parent_trade_ids=parent_trade_ids,
    )
    _write_frame(frame, path)
    return frame


def read_trade_csv(
    path: str | Path, *, extension_columns: Sequence[str] = ()
) -> pd.DataFrame:
    """Read and validate an already-canonical trade CSV without modifying it."""
    source = Path(path)
    with source.open("r", encoding="utf-8-sig", newline="") as handle:
        reader = csv.DictReader(handle)
        expected = [*TRADE_CORE_COLUMNS, *extension_columns]
        if reader.fieldnames != expected:
            raise TransactionSchemaError(
                [f"unexpected columns in {source}: {reader.fieldnames}; expected {expected}"]
            )
        rows = list(reader)
    return prepare_trade_frame(rows, extension_columns=extension_columns)


__all__ = [
    "FILL_CORE_COLUMNS",
    "NULL_VALUE",
    "SCHEMA_VERSION",
    "TRADE_CORE_COLUMNS",
    "TransactionSchemaError",
    "compact_stable_id",
    "empty_fill_record",
    "empty_trade_record",
    "prepare_fill_frame",
    "prepare_trade_frame",
    "read_trade_csv",
    "stable_id",
    "stable_run_id",
    "validate_trade_records",
    "write_fill_csv",
    "write_trade_csv",
]
