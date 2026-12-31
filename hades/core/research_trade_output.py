"""Canonical daily-close research trades and reconciled performance metrics."""
from __future__ import annotations

import hashlib
import json
import math
import os
from contextlib import contextmanager
from datetime import date, timedelta
from pathlib import Path
from typing import Literal
from uuid import uuid4

from core.transaction_csv import (
    TRADE_CORE_COLUMNS, TRADE_NUMERIC_COLUMNS, empty_trade_record, stable_id,
    validate_trade_records,
)

TRADE_EXTENSIONS = ("parameter_id", "expected_exit_date", "outcome_status", "mae_pct")
TRADE_COLUMNS = {
    **{name: ("DATE" if name in {"entry_date", "exit_date"} else
              "BIGINT" if name in {"holding_period_bars", "research_horizon_days"} else
              "DOUBLE" if name in TRADE_NUMERIC_COLUMNS else "VARCHAR")
       for name in TRADE_CORE_COLUMNS},
    "parameter_id": "VARCHAR NOT NULL", "expected_exit_date": "DATE NOT NULL",
    "outcome_status": "VARCHAR NOT NULL", "mae_pct": "DOUBLE",
}
METRIC_COLUMNS = {
    **dict.fromkeys(("trade_count", "closed_count", "open_count", "mae_count"), "BIGINT NOT NULL"),
    **dict.fromkeys(("mean_return_pct", "median_return_pct", "best_return_pct", "worst_return_pct",
                     "win_rate_pct", "return_stddev_pct", "mean_mae_pct", "worst_mae_pct"), "DOUBLE"),
}
EMPTY_METRICS = {name: 0 if kind.startswith("BIGINT") else None for name, kind in METRIC_COLUMNS.items()}
METRIC_SQL = """
    count(*) AS trade_count,
    count(*) FILTER (WHERE status='closed') AS closed_count,
    count(*) FILTER (WHERE status='open') AS open_count,
    count(mae_pct) FILTER (WHERE status='closed') AS mae_count,
    avg(gross_return_pct) FILTER (WHERE status='closed') AS mean_return_pct,
    median(gross_return_pct) FILTER (WHERE status='closed') AS median_return_pct,
    max(gross_return_pct) FILTER (WHERE status='closed') AS best_return_pct,
    min(gross_return_pct) FILTER (WHERE status='closed') AS worst_return_pct,
    100.0 * avg(CASE WHEN gross_return_pct > 0 THEN 1.0 ELSE 0.0 END)
        FILTER (WHERE status='closed') AS win_rate_pct,
    stddev_samp(gross_return_pct) FILTER (WHERE status='closed') AS return_stddev_pct,
    avg(mae_pct) FILTER (WHERE status='closed') AS mean_mae_pct,
    min(mae_pct) FILTER (WHERE status='closed') AS worst_mae_pct
"""


def close_trade(*, strategy_id: str, parameter_id: str, event_id: str, symbol: str,
                entry_date: date, entry_price: float, horizon: int, exit_price: float | None,
                outcome_status: str, candle_lows=None, market_id: str | None = None,
                position_side: Literal["long", "short"] = "long", candle_highs=None) -> dict:
    """Build a research observation, never an actual execution or sized position."""
    if position_side not in ("long", "short"):
        raise ValueError("position_side must be long or short")
    short = position_side == "short"
    if short and (candle_highs is None or candle_lows is not None):
        raise ValueError("Short research trades require candle_highs only")
    if not short and (candle_lows is None or candle_highs is not None):
        raise ValueError("Long research trades require candle_lows only")
    candle_path = candle_highs if short else candle_lows
    expected_exit = entry_date + timedelta(days=horizon)
    closed = exit_price is not None
    fraction = (-1 if short else 1) * (exit_price / entry_price - 1) if closed else None
    row = empty_trade_record(
        strategy_id=strategy_id, run_id=parameter_id, source_event_id=event_id,
        trade_id=stable_id(f"{strategy_id}-trade", parameter_id, event_id, symbol, entry_date, horizon),
        record_type="research", symbol=symbol, market_id=market_id, position_side=position_side,
        entry_side="sell" if short else "buy", exit_side=("buy" if short else "sell") if closed else None,
        status="closed" if closed else "open", entry_time_precision="date",
        entry_date=entry_date, entry_price=entry_price, exit_time_precision="date" if closed else None,
        exit_date=expected_exit if closed else None, exit_price=exit_price,
        holding_period_days=horizon if closed else None, holding_period_bars=horizon if closed else None,
        research_horizon_days=horizon, exit_reason="research_horizon" if closed else None,
        gross_return_fraction=fraction, gross_return_pct=100 * fraction if closed else None,
        parameter_id=parameter_id, expected_exit_date=expected_exit, outcome_status=outcome_status,
    )
    row["mae_pct"] = candle_path.trade_mae(row)
    return row


def grouped_metrics(con, keys: tuple[str, ...]) -> dict:
    names = ", ".join(keys)
    cursor = con.execute(f"SELECT {names}, {METRIC_SQL} FROM parameter_trades GROUP BY {names}")
    columns = [item[0] for item in cursor.description][len(keys):]
    return {row[:len(keys)]: dict(zip(columns, row[len(keys):])) for row in cursor.fetchall()}


def populate_metrics(con, table: str, keys: tuple[str, ...]) -> None:
    """Fill result rows from trades; retain explicitly initialized empty results."""
    names = ", ".join(keys)
    assignments = ", ".join(f"{name}=stats.{name}" for name in METRIC_COLUMNS)
    join = " AND ".join(f"target.{key}=stats.{key}" for key in keys)
    con.execute(f"UPDATE {table} AS target SET {assignments} FROM "
                f"(SELECT {names}, {METRIC_SQL} FROM parameter_trades GROUP BY {names}) stats WHERE {join}")


def validate_trades(con, *, position_side: Literal["long", "short"] = "long") -> None:
    """Validate the canonical schema and the daily-close lifecycle extensions in batches."""
    if position_side not in ("long", "short"):
        raise ValueError("position_side must be long or short")
    short = position_side == "short"
    cursor = con.execute("SELECT * FROM parameter_trades")
    names = [item[0] for item in cursor.description]
    while batch := cursor.fetchmany(4096):
        rows = [dict(zip(names, values)) for values in batch]
        validate_trade_records(rows, extension_columns=TRADE_EXTENSIONS)
        for row in rows:
            closed = row["status"] == "closed"
            mae = row["mae_pct"]
            if (row["position_side"] != position_side or row["record_type"] != "research"
                    or row["entry_time_precision"] != "date" or row["research_horizon_days"] <= 0
                    or row["expected_exit_date"] != row["entry_date"] + timedelta(days=row["research_horizon_days"])
                    or closed != (row["outcome_status"] == "closed")
                    or row["run_id"] != row["parameter_id"]
                    or row["trade_id"] != stable_id(f"{row['strategy_id']}-trade", row["parameter_id"],
                                                      row["source_event_id"], row["symbol"], row["entry_date"],
                                                      row["research_horizon_days"])):
                raise ValueError("Invalid research trade identity or lifecycle")
            if closed:
                fraction = (-1 if short else 1) * (row["exit_price"] / row["entry_price"] - 1)
                if (row["exit_date"] != row["expected_exit_date"]
                        or row["holding_period_days"] != row["research_horizon_days"]
                        or row["holding_period_bars"] != row["research_horizon_days"]
                        or row["gross_return_fraction"] is None or row["gross_return_pct"] is None
                        or not math.isclose(row["gross_return_fraction"], fraction, abs_tol=1e-10, rel_tol=1e-10)
                        or not math.isclose(row["gross_return_pct"], 100 * fraction, abs_tol=1e-10, rel_tol=1e-10)
                        or (mae is not None and (not math.isfinite(mae) or (not short and mae < -100)
                                                 or mae > min(0, 100 * fraction) + 1e-10))):
                    raise ValueError("Invalid closed research trade return or MAE")
            elif mae is not None or row["holding_period_days"] is not None or row["holding_period_bars"] is not None:
                raise ValueError("Open research trade contains completed holding period or MAE")


def validate_metrics(con, table: str, keys: tuple[str, ...]) -> None:
    groups = grouped_metrics(con, keys)
    columns = tuple(METRIC_COLUMNS)
    seen = set()
    for row in con.execute(f"SELECT {', '.join((*keys, *columns))} FROM {table}").fetchall():
        key = row[:len(keys)]
        expected = groups.get(key, EMPTY_METRICS)
        seen.add(key)
        for name, actual in zip(columns, row[len(keys):]):
            value = expected[name]
            if ((value is None) != (actual is None) or (value is not None and
                    (not math.isfinite(actual) or not math.isfinite(value) or
                     not math.isclose(actual, value, rel_tol=1e-10, abs_tol=1e-10)))):
                raise ValueError(f"{table} {key}: {name} disagrees with canonical trades")
    if set(groups) - seen:
        raise ValueError(f"{table}: missing result rows for trades")


def file_sha256(path: Path) -> str:
    with path.open("rb") as file:
        return hashlib.file_digest(file, "sha256").hexdigest()


@contextmanager
def publication_lock(destination: Path):
    """Cooperative exclusive local publication; never remove another writer's lock."""
    destination.parent.mkdir(parents=True, exist_ok=True)
    lock = destination.with_name(destination.name + ".publish.lock")
    try:
        fd = os.open(lock, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
    except FileExistsError as exc:
        raise ValueError(f"Publication is already locked: {lock}") from exc
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as file:
            file.write(str(os.getpid()))
        yield
    finally:
        lock.unlink(missing_ok=True)


def write_json_atomic(destination: Path, payload: dict, *, immutable: bool = False, before_replace=None) -> Path:
    destination = destination.expanduser().resolve()
    serialized = json.dumps(payload, indent=2, ensure_ascii=False, allow_nan=False) + "\n"
    with publication_lock(destination):
        if immutable and destination.exists():
            if destination.read_text(encoding="utf-8") == serialized:
                return destination
            raise ValueError(f"Refusing to overwrite immutable output: {destination}")
        staged = destination.with_name(f".{destination.name}.{uuid4().hex}.tmp")
        try:
            with staged.open("x", encoding="utf-8", newline="\n") as file:
                file.write(serialized)
                file.flush()
                os.fsync(file.fileno())
            if before_replace is not None:
                before_replace()
            os.replace(staged, destination)
        finally:
            staged.unlink(missing_ok=True)
    return destination
