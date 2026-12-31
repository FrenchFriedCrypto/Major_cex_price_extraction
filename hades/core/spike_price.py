"""Run spike-price research workflows and standalone live evaluation.

The ``study`` workflow evaluates one rolling-window and target-return
configuration for one symbol or every distinct symbol in the crypto batches.db
membership union, using the completed 1-day DuckDB candle store. It preserves
the audit-friendly rolling-window, qualifying-event,
non-overlapping-event, and summary CSV outputs.

The ``sweep`` workflow evaluates grids of rolling-window and target-return
configurations independently by symbol, then pools all-symbol sweeps by
window, target and horizon before applying mean, median and worst-return
thresholds. JSON and DuckDB retain pooled strategies and symbol evidence.
Single-symbol sweeps keep their existing qualification and ranking semantics.

The ``live`` workflow reads one immutable published SpikeScope shortlist,
evaluates only its exact parameter identities from the existing completed
daily-candle store, and writes a validated indicator snapshot directly. It
does not download candles, resolve the dashboard's active pointer, or place an
order.

Running this script with no arguments defaults to the full batch-symbol sweep.
Use the explicit ``sweep``, ``study``, and ``live`` subcommands to select a
workflow.
"""

from __future__ import annotations

import argparse
import json
import math
import numbers
import sqlite3
import sys
from concurrent.futures import ProcessPoolExecutor
from contextlib import closing
from datetime import date, datetime, timezone
from itertools import product
from multiprocessing import get_context
from pathlib import Path
from typing import Any, Sequence
from uuid import uuid4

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
    DEFAULT_DATA_DIR,
    load_raw_candles,
    normalize_symbol,
    open_database_for_read,
)
from source_profile import resolve_profile  # noqa: E402
from core.research_transaction_adapters import (  # noqa: E402
    DOUBLING_TRADE_EXTENSIONS,
    canonical_doubling_trades,
)
from core.transaction_csv import TRADE_CORE_COLUMNS, compact_stable_id, write_trade_csv  # noqa: E402
from core.mae_metrics import CandleHighs, CandleLows, annotate_close_events, attach_event_maes, mae_summary  # noqa: E402
from core.parameter_preview import print_top_individual_sets  # noqa: E402
from core import spike_price_market_groups as market_groups  # noqa: E402
from core.study_catalog import SPIKE_PRICE  # noqa: E402
from core.output_contracts import (  # noqa: E402
    LiveEvaluationRequest,
    LiveEvaluationResult,
    LiveEvaluationSnapshot,
    PublishedShortlist,
    SPIKESCOPE_METHODOLOGY_VERSION,
    SpikeScopeParameterIdentity,
    latest_completed_utc_daily_candle,
)


SOURCE_TIMEFRAME = "1d"
RESEARCH_PROFILE = resolve_profile("crypto")
DEFAULT_BATCHES_DB = RESEARCH_PROFILE.batch_db
DEFAULT_SYMBOL = "ETHUSDT"
DEFAULT_WINDOW_DAYS = 50
DEFAULT_TARGET_RETURN_PCT = 100.0
DEFAULT_FORWARD_HORIZONS = (7, 15, 30, 60, 90, 180)
DEFAULT_OUTPUT_DIR = PROJECT_ROOT / "regime research" / "output"

WINDOW_DAYS_GRID = (15, 30, 50, 60, 90, 100, 150, 180)
TARGET_RETURN_PCT_GRID = (30.0, 50.0, 70.0, 100.0, 150.0)
DEFAULT_MINIMUM_MEAN_RETURN_PCT = 30.0
DEFAULT_MINIMUM_MEDIAN_RETURN_PCT = 0.0
DEFAULT_MINIMUM_WORST_RETURN_PCT = -30.0
DEFAULT_WORKERS = 20
DEFAULT_OUTPUT_PATH = DEFAULT_OUTPUT_DIR / "spike_price_parameter_sweep.json"
DEFAULT_TRADES_DB_PATH = (
    DEFAULT_OUTPUT_DIR / "spike_price_parameter_sweep_trades.duckdb"
)
SHORT_OUTPUT_DIR = DEFAULT_OUTPUT_DIR / "spike_price_short"
SHORT_OUTPUT_PATH = SHORT_OUTPUT_DIR / "spike_price_short_parameter_sweep.json"
SHORT_TRADES_DB_PATH = SHORT_OUTPUT_DIR / "spike_price_short_parameter_sweep_trades.duckdb"
SHORT_METHODOLOGY_VERSION = "spike-price.daily-first-close-hit.short.v1"
QUALIFYING_TRADE_PARAMETER_COLUMNS = (
    "mae_pct",
    "parameter_trade_id",
    "window_days",
    "target_return_pct",
    "forward_days",
    "mean_return_pct",
    "qualifying_windows",
    "unique_target_hit_dates",
    "selected_non_overlapping_events",
    "selected_completed_events",
)

COLUMN_ALIASES = {
    "low": ("low", "low_price", "lowest_price"),
    "high": ("high", "high_price", "highest_price"),
    "time": (
        "time",
        "timestamp",
        "datetime",
        "date",
        "open_time",
        "opentime",
        "open date",
    ),
    "close": (
        "close",
        "closing_price",
        "closeprice",
        "adj_close",
        "adjusted_close",
        "price",
        "last",
    ),
    "symbol": (
        "symbol",
        "market",
        "ticker",
        "instrument",
        "pair",
    ),
}


class StudyError(ValueError):
    """An input or configuration error suitable for terminal display."""


class SymbolStudyError(StudyError):
    """A data-quality failure tied to one stage of one symbol study."""

    def __init__(self, stage: str, message: str) -> None:
        super().__init__(message)
        self.stage = stage


def configure_output_encoding() -> None:
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(encoding="utf-8", errors="replace")


def normalize_column_name(value: Any) -> str:
    """Normalize a heading for case- and punctuation-insensitive matching."""
    return "".join(character for character in str(value).lower() if character.isalnum())


def find_column(frame: pd.DataFrame, canonical_name: str) -> str | None:
    normalized = {normalize_column_name(column): str(column) for column in frame.columns}
    for alias in COLUMN_ALIASES[canonical_name]:
        match = normalized.get(normalize_column_name(alias))
        if match is not None:
            return match
    return None


def parse_horizons(value: str) -> tuple[int, ...]:
    try:
        horizons = tuple(sorted({int(item.strip()) for item in value.split(",")}))
    except ValueError as exc:
        raise argparse.ArgumentTypeError(
            "horizons must be comma-separated positive integers"
        ) from exc
    if not horizons or any(horizon <= 0 for horizon in horizons):
        raise argparse.ArgumentTypeError(
            "horizons must be comma-separated positive integers"
        )
    return horizons


def read_price_file(path: Path) -> pd.DataFrame:
    """Read a supported price-history file without changing its columns."""
    if not path.exists():
        raise StudyError(f"Input file not found: {path}")
    if not path.is_file():
        raise StudyError(f"Input path is not a file: {path}")

    lower_name = path.name.lower()
    try:
        if lower_name.endswith((".csv", ".csv.gz", ".txt")):
            return pd.read_csv(path)
        if lower_name.endswith((".parquet", ".pq")):
            return pd.read_parquet(path)
    except Exception as exc:
        raise StudyError(f"Could not read {path}: {exc}") from exc

    raise StudyError("Input must be a .csv, .csv.gz, .txt, .parquet, or .pq file.")


def load_batch_symbols(batches_db: Path) -> list[str]:
    """Read the historical batch membership union without modifying SQLite."""
    try:
        path = RESEARCH_PROFILE.require_batch_database(batches_db)
        if not path.is_file():
            raise FileNotFoundError(f"Batch database not found: {path}")
        with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as connection:
            rows = connection.execute("SELECT DISTINCT symbol FROM batch_top_symbols").fetchall()
        symbols = sorted({normalize_symbol(row[0]) for row in rows})
    except (sqlite3.Error, ValueError, OSError) as exc:
        raise StudyError(f"Cannot read batch_top_symbols from {batches_db}: {exc}") from exc
    if not symbols:
        raise StudyError(f"No symbols in batch_top_symbols in {path}")
    return symbols


def select_research_symbols(batches_db: Path, symbol: str | None) -> list[str]:
    """Limit database-backed research to batch members, including explicit selections."""
    symbols = load_batch_symbols(batches_db)
    if symbol is None:
        return symbols
    if symbol not in symbols:
        raise StudyError(f"{symbol} is not in batch_top_symbols in {batches_db}")
    return [symbol]


def load_database_history(
    symbol: str,
    data_dir: Path,
    *,
    connection: Any | None = None,
) -> pd.DataFrame:
    """Load one symbol's completed daily candles from the local candle store."""
    owned_connection = connection is None
    if owned_connection:
        try:
            connection = open_database_for_read(SOURCE_TIMEFRAME, data_dir=data_dir)
        except Exception as exc:
            raise StudyError(f"Could not open the 1-day candle database: {exc}") from exc

    try:
        frame = load_raw_candles(
            SOURCE_TIMEFRAME,
            symbol,
            data_dir=data_dir,
            connection=connection,
        )
    except Exception as exc:
        raise StudyError(f"Could not load {symbol} daily candles: {exc}") from exc
    finally:
        if owned_connection and connection is not None:
            connection.close()

    if frame.empty:
        raise StudyError(f"No stored {SOURCE_TIMEFRAME} candles found for {symbol}.")
    return frame


def load_database_histories(connection: Any, symbols: Sequence[str]) -> dict[str, pd.DataFrame]:
    """Read selected daily histories once before symbol-local evaluation."""
    try:
        raw = connection.execute("""
            SELECT symbol, open_time AS "Open time", open AS "Open", high AS "High",
                   low AS "Low", close AS "Close", volume AS "Volume", close_time AS "Close time"
            FROM candles WHERE symbol IN (SELECT unnest(?::VARCHAR[])) ORDER BY symbol, open_time
        """, [list(symbols)]).fetchdf()
    except Exception as exc:
        raise StudyError(f"Could not load daily candles: {exc}") from exc
    print(f"Daily data loaded:   {len(raw):,} candles across {raw['symbol'].nunique():,} symbols")
    return {symbol: rows.drop(columns="symbol").reset_index(drop=True)
            for symbol, rows in raw.groupby("symbol", sort=False)}


def require_history(raw: pd.DataFrame | None, symbol: str) -> pd.DataFrame:
    if raw is None or raw.empty:
        raise StudyError(f"No stored {SOURCE_TIMEFRAME} candles found for {symbol}.")
    return raw


def _parse_timestamps(values: pd.Series) -> pd.Series:
    """Parse strings or common Unix timestamp units as UTC timestamps."""
    numeric = pd.to_numeric(values, errors="coerce")
    non_null_values = values.notna().sum()
    if non_null_values and numeric.notna().sum() == non_null_values:
        finite = numeric[np.isfinite(numeric)]
        if finite.empty:
            return pd.to_datetime(values, errors="coerce", utc=True)
        magnitude = float(finite.abs().median())
        if magnitude >= 1e17:
            unit = "ns"
        elif magnitude >= 1e14:
            unit = "us"
        elif magnitude >= 1e11:
            unit = "ms"
        else:
            unit = "s"
        return pd.to_datetime(numeric, unit=unit, errors="coerce", utc=True)
    return pd.to_datetime(values, errors="coerce", utc=True)


def prepare_daily_prices(raw: pd.DataFrame, symbol: str, *, short: bool = False) -> pd.DataFrame:
    """Normalize raw data to one positive close per uninterrupted UTC day."""
    if raw.empty:
        raise StudyError("The price history has no rows.")

    time_column = find_column(raw, "time")
    close_column = find_column(raw, "close")
    symbol_column = find_column(raw, "symbol")
    missing = [
        name
        for name, column in (("timestamp/date", time_column), ("close", close_column))
        if column is None
    ]
    if missing:
        raise StudyError(
            "Missing required column(s): "
            + ", ".join(missing)
            + ". Column matching is case- and punctuation-insensitive."
        )

    selected = raw
    if symbol_column is not None:
        symbols = raw[symbol_column].astype("string").str.strip().str.upper()
        selected = raw.loc[symbols.eq(symbol)].copy()
        if selected.empty:
            available = sorted(value for value in symbols.dropna().unique() if value)
            preview = ", ".join(available[:10]) or "none"
            raise StudyError(
                f"No rows found for {symbol} in column {symbol_column!r}. "
                f"Available symbol(s): {preview}"
            )

    parsed_time = _parse_timestamps(selected[time_column])
    close = pd.to_numeric(selected[close_column], errors="coerce")
    invalid_time = parsed_time.isna()
    invalid_close = close.isna() | ~np.isfinite(close) | close.le(0)
    if invalid_time.any():
        raise StudyError(f"Invalid timestamps: {int(invalid_time.sum()):,}.")
    if invalid_close.any():
        raise StudyError(
            f"Invalid closes: {int(invalid_close.sum()):,}; "
            "expected finite positive prices."
        )

    normalized = pd.DataFrame(
        {
            "timestamp": parsed_time,
            "close": close.astype("float64"),
        }
    )
    extreme = "high" if short else "low"
    extreme_column = find_column(selected, extreme)
    if extreme_column is not None:
        normalized[extreme] = pd.to_numeric(selected[extreme_column], errors="coerce")
    aggregations = {"close": ("close", "last")}
    if extreme_column is not None:
        aggregations[extreme] = (
            extreme, lambda values: values.max(skipna=False) if short else values.min(skipna=False)
        )
    normalized["date"] = normalized["timestamp"].dt.tz_convert(None).dt.normalize()
    daily = (
        normalized.sort_values("timestamp", kind="stable")
        .groupby("date", as_index=False, sort=True)
        .agg(**aggregations)
    )

    if len(daily) < 2:
        raise StudyError("At least two daily closes are required.")

    expected_dates = pd.date_range(daily["date"].iloc[0], daily["date"].iloc[-1], freq="D")
    missing_dates = expected_dates.difference(pd.DatetimeIndex(daily["date"]))
    if len(missing_dates):
        preview = ", ".join(timestamp.date().isoformat() for timestamp in missing_dates[:10])
        suffix = " ..." if len(missing_dates) > 10 else ""
        raise StudyError(
            f"Missing {len(missing_dates):,} UTC day(s): {preview}{suffix}. "
            "Continuous daily data required."
        )

    daily.insert(0, "symbol", symbol)
    return daily


def validate_study_parameters(
    window_days: int,
    target_return_pct: float,
    horizons: Sequence[int],
) -> None:
    if isinstance(window_days, bool) or window_days < 1:
        raise StudyError("window_days must be a positive integer.")
    if not math.isfinite(target_return_pct) or target_return_pct <= 0:
        raise StudyError("target_return_pct must be a finite number greater than zero.")
    if not horizons or any(isinstance(horizon, bool) or horizon <= 0 for horizon in horizons):
        raise StudyError("Every forward horizon must be a positive integer.")


def _build_single_symbol_event_study(
    daily_prices: pd.DataFrame,
    *,
    window_days: int = DEFAULT_WINDOW_DAYS,
    target_return_pct: float = DEFAULT_TARGET_RETURN_PCT,
    horizons: Sequence[int] = DEFAULT_FORWARD_HORIZONS,
    short: bool = False,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Build resolved and pending rolling trigger windows for one symbol.

    Complete historical windows are evaluated as one vectorized block. The
    incomplete right edge contains at most ``window_days - 1`` starts and is
    evaluated against every close currently observed after each start. A hit
    resolves immediately; only a no-hit right-edge window remains pending.
    """
    horizons = tuple(sorted(set(horizons)))
    validate_study_parameters(window_days, target_return_pct, horizons)
    required = {"symbol", "date", "close"}
    missing = required.difference(daily_prices.columns)
    if missing:
        raise StudyError(f"Daily prices are missing columns: {sorted(missing)}")
    if daily_prices.empty:
        raise StudyError("Daily prices are empty.")

    daily = daily_prices.sort_values("date", kind="stable").reset_index(drop=True).copy()
    if len(daily) < 2:
        raise StudyError("At least two daily closes are required for one trigger window.")

    dates = pd.to_datetime(daily["date"]).reset_index(drop=True)
    closes = pd.to_numeric(daily["close"], errors="coerce").to_numpy(dtype="float64")
    if not np.isfinite(closes).all() or (closes <= 0).any():
        raise StudyError("Daily close prices must all be finite and greater than zero.")

    expected_dates = pd.date_range(dates.iloc[0], dates.iloc[-1], freq="D")
    if not pd.DatetimeIndex(dates).equals(expected_dates):
        raise StudyError(
            "Daily prices must contain exactly one row for every calendar day in order."
        )

    target_multiplier = 1.0 + target_return_pct / 100.0
    start_count = len(daily) - 1
    complete_count = max(0, len(daily) - window_days)
    start_positions = np.arange(start_count, dtype="int64")
    start_closes = closes[:-1]
    target_prices = start_closes * target_multiplier
    observed_subsequent_days = np.minimum(
        window_days, len(daily) - 1 - start_positions
    )
    last_observed_positions = start_positions + observed_subsequent_days
    scheduled_window_end_dates = (
        dates.iloc[:start_count] + pd.to_timedelta(window_days, unit="D")
    )

    qualifies = np.zeros(start_count, dtype=bool)
    days_to_target = np.zeros(start_count, dtype="int64")
    target_hit_dates = np.full(start_count, np.datetime64("NaT", "ns"), dtype="datetime64[ns]")
    target_hit_closes = np.full(start_count, np.nan, dtype="float64")
    window_max_closes = np.full(start_count, np.nan, dtype="float64")

    if complete_count:
        forward_windows = np.lib.stride_tricks.sliding_window_view(
            closes[1:], window_days
        )
        complete_targets = target_prices[:complete_count]
        hit_mask = forward_windows > complete_targets[:, np.newaxis]
        complete_qualifies = hit_mask.any(axis=1)
        complete_days_to_target = hit_mask.argmax(axis=1) + 1
        complete_hit_positions = (
            np.arange(complete_count, dtype="int64") + complete_days_to_target
        )
        qualifies[:complete_count] = complete_qualifies
        days_to_target[:complete_count] = complete_days_to_target
        target_hit_dates[:complete_count] = dates.iloc[
            complete_hit_positions
        ].to_numpy(dtype="datetime64[ns]")
        target_hit_dates[:complete_count][~complete_qualifies] = np.datetime64("NaT", "ns")
        target_hit_closes[:complete_count] = closes[complete_hit_positions]
        target_hit_closes[:complete_count][~complete_qualifies] = np.nan
        window_max_closes[:complete_count] = forward_windows.max(axis=1)

    for start_position in range(complete_count, start_count):
        last_position = int(last_observed_positions[start_position])
        observed_closes = closes[start_position + 1 : last_position + 1]
        window_max_closes[start_position] = float(observed_closes.max())
        hits = np.flatnonzero(observed_closes > target_prices[start_position])
        if len(hits):
            offset = int(hits[0]) + 1
            hit_position = start_position + offset
            qualifies[start_position] = True
            days_to_target[start_position] = offset
            target_hit_dates[start_position] = dates.iloc[hit_position].to_datetime64()
            target_hit_closes[start_position] = closes[hit_position]

    full_window_elapsed = observed_subsequent_days == window_days
    trigger_window_complete = qualifies | full_window_elapsed
    trigger_window_status = np.where(
        qualifies,
        "hit",
        np.where(full_window_elapsed, "complete_without_hit", "pending"),
    )
    window_end_closes = np.full(start_count, np.nan, dtype="float64")
    window_end_closes[full_window_elapsed] = closes[
        start_positions[full_window_elapsed] + window_days
    ]

    history = pd.DataFrame(
        {
            "window_id": np.arange(1, start_count + 1, dtype="int64"),
            "symbol": daily["symbol"].astype(str).iloc[:start_count].to_numpy(),
            "window_days": window_days,
            "target_return_pct": target_return_pct,
            "window_start_date": dates.iloc[:start_count].to_numpy(),
            "window_end_date": scheduled_window_end_dates.to_numpy(),
            "scheduled_window_end_date": scheduled_window_end_dates.to_numpy(),
            "last_observed_date": dates.iloc[last_observed_positions].to_numpy(),
            "observed_subsequent_days": observed_subsequent_days,
            "trigger_window_complete": trigger_window_complete,
            "trigger_window_status": trigger_window_status,
            "window_start_close": start_closes,
            "window_end_close": window_end_closes,
            "target_price": target_prices,
            "window_max_close": window_max_closes,
            "window_max_return_pct": (
                window_max_closes / start_closes - 1.0
            )
            * 100.0,
            "qualifies": qualifies,
            "target_hit_date": target_hit_dates,
            "target_hit_close": target_hit_closes,
            "days_to_target": pd.Series(days_to_target).where(qualifies).astype("Int64"),
        }
    )
    events = history.loc[history["qualifies"]].copy().reset_index(drop=True)
    events.insert(0, "event_id", np.arange(1, len(events) + 1, dtype="int64"))

    close_by_date = pd.Series(closes, index=pd.DatetimeIndex(dates))
    # Only forward outcomes change direction; all rolling trigger prices remain unchanged.
    direction = -1.0 if short else 1.0
    for horizon in horizons:
        events[f"forward_date_{horizon}d"] = (
            events["target_hit_date"] + pd.to_timedelta(horizon, unit="D")
        )
        forward_close = events[f"forward_date_{horizon}d"].map(close_by_date)
        events[f"forward_close_{horizon}d"] = forward_close
        events[f"price_change_{horizon}d_usdt"] = (
            forward_close - events["target_hit_close"]
        ) * direction
        events[f"price_change_{horizon}d_pct"] = (
            forward_close / events["target_hit_close"] - 1.0
        ) * (100.0 * direction)
        events[f"has_complete_{horizon}d_return"] = forward_close.notna()

    return history, events


def build_event_study(
    daily_prices: pd.DataFrame,
    *,
    window_days: int = DEFAULT_WINDOW_DAYS,
    target_return_pct: float = DEFAULT_TARGET_RETURN_PCT,
    horizons: Sequence[int] = DEFAULT_FORWARD_HORIZONS,
    short: bool = False,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Return evaluated windows without ever crossing symbol boundaries.

    Right-edge no-hit windows remain pending; right-edge hits are confirmed as
    soon as their first strict threshold-crossing close is observed.
    Multi-symbol inputs are split before evaluation.
    """
    required = {"symbol", "date", "close"}
    missing = required.difference(daily_prices.columns)
    if missing:
        raise StudyError(f"Daily prices are missing columns: {sorted(missing)}")
    if daily_prices.empty:
        raise StudyError("Daily prices are empty.")
    if daily_prices["symbol"].isna().any():
        raise StudyError("Daily prices contain missing symbols.")

    symbols = sorted(str(value) for value in daily_prices["symbol"].unique())
    if len(symbols) == 1:
        return _build_single_symbol_event_study(
            daily_prices,
            window_days=window_days,
            target_return_pct=target_return_pct,
            horizons=horizons,
            short=short,
        )

    histories: list[pd.DataFrame] = []
    events_by_symbol: list[pd.DataFrame] = []
    for symbol in symbols:
        symbol_daily = daily_prices.loc[daily_prices["symbol"].astype(str).eq(symbol)]
        history, events = _build_single_symbol_event_study(
            symbol_daily,
            window_days=window_days,
            target_return_pct=target_return_pct,
            horizons=horizons,
            short=short,
        )
        histories.append(history)
        events_by_symbol.append(events)

    history = pd.concat(histories, ignore_index=True).sort_values(
        ["symbol", "window_start_date"], kind="stable", ignore_index=True
    )
    events = pd.concat(events_by_symbol, ignore_index=True).sort_values(
        ["symbol", "target_hit_date", "window_start_date"],
        kind="stable",
        ignore_index=True,
    )
    events["event_id"] = np.arange(1, len(events) + 1, dtype="int64")
    return history, events


def select_non_overlapping_events(
    qualifying_windows: pd.DataFrame,
    horizons: Sequence[int],
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Select first-event-wins triggers independently for every horizon.

    Candidate triggers are unique target-hit dates. Once a candidate is
    selected for a horizon, another candidate is suppressed while
    ``target_hit_date < selected_hit_date + horizon``. A candidate exactly on
    the prior exit date is eligible. Candidates without a completed forward
    return are recorded as incomplete and still block later candidates. Outcome
    availability must not alter a historical admission decision.
    """
    horizons = tuple(sorted(set(horizons)))
    audit_columns = [
        "candidate_id",
        "horizon_days",
        "symbol",
        "representative_window_id",
        "qualifying_windows_at_hit",
        "earliest_window_start_date",
        "latest_window_start_date",
        "target_hit_date",
        "target_hit_close",
        "exit_date",
        "exit_close",
        "price_change_usdt",
        "price_change_pct",
        "has_complete_return",
        "is_selected",
        "is_overlap_suppressed",
        "blocking_selected_hit_date",
        "blocked_until_date",
    ]
    audit_records: list[dict[str, Any]] = []
    if qualifying_windows.empty:
        audit = pd.DataFrame(columns=audit_columns)
        selected = audit.copy()
        selected.insert(0, "selection_id", pd.Series(dtype="int64"))
        return audit, selected

    ordered = qualifying_windows.sort_values(
        ["symbol", "target_hit_date", "window_start_date"],
        kind="stable",
    )
    aggregations: dict[str, tuple[str, str]] = {
        "representative_window_id": ("window_id", "first"),
        "qualifying_windows_at_hit": ("window_id", "size"),
        "earliest_window_start_date": ("window_start_date", "min"),
        "latest_window_start_date": ("window_start_date", "max"),
        "target_hit_close": ("target_hit_close", "first"),
    }
    for horizon in horizons:
        forward_date_column = f"forward_date_{horizon}d"
        forward_close_column = f"forward_close_{horizon}d"
        change_usdt_column = f"price_change_{horizon}d_usdt"
        change_pct_column = f"price_change_{horizon}d_pct"
        required = {
            forward_date_column,
            forward_close_column,
            change_usdt_column,
            change_pct_column,
        }
        missing = required.difference(ordered.columns)
        if missing:
            raise StudyError(
                f"Qualifying windows are missing horizon columns: {sorted(missing)}"
            )

        aggregations[forward_date_column] = (forward_date_column, "first")
        aggregations[forward_close_column] = (forward_close_column, "first")
        aggregations[change_usdt_column] = (change_usdt_column, "first")
        aggregations[change_pct_column] = (change_pct_column, "first")

    candidates = (
        ordered.groupby(["symbol", "target_hit_date"], as_index=False, sort=True)
        .agg(**aggregations)
        .sort_values(["symbol", "target_hit_date"], kind="stable")
    )

    for horizon in horizons:
        forward_date_column = f"forward_date_{horizon}d"
        forward_close_column = f"forward_close_{horizon}d"
        change_usdt_column = f"price_change_{horizon}d_usdt"
        change_pct_column = f"price_change_{horizon}d_pct"

        for symbol, symbol_candidates in candidates.groupby("symbol", sort=True):
            next_allowed_date: pd.Timestamp | None = None
            last_selected_hit_date: pd.Timestamp | None = None
            for candidate_number, candidate in enumerate(
                symbol_candidates.itertuples(index=False), start=1
            ):
                target_hit_date = candidate.target_hit_date
                forward_close = getattr(candidate, forward_close_column)
                has_complete_return = pd.notna(forward_close)
                is_selected = False
                is_overlap_suppressed = False
                blocking_selected_hit_date = pd.NaT
                blocked_until_date = pd.NaT

                if next_allowed_date is None or target_hit_date >= next_allowed_date:
                    is_selected = True
                    last_selected_hit_date = target_hit_date
                    next_allowed_date = target_hit_date + pd.Timedelta(horizon, unit="D")
                else:
                    is_overlap_suppressed = True
                    blocking_selected_hit_date = last_selected_hit_date
                    blocked_until_date = next_allowed_date

                audit_records.append(
                    {
                        "candidate_id": candidate_number,
                        "horizon_days": horizon,
                        "symbol": symbol,
                        "representative_window_id": candidate.representative_window_id,
                        "qualifying_windows_at_hit": candidate.qualifying_windows_at_hit,
                        "earliest_window_start_date": candidate.earliest_window_start_date,
                        "latest_window_start_date": candidate.latest_window_start_date,
                        "target_hit_date": target_hit_date,
                        "target_hit_close": candidate.target_hit_close,
                        "exit_date": getattr(candidate, forward_date_column),
                        "exit_close": forward_close,
                        "price_change_usdt": getattr(candidate, change_usdt_column),
                        "price_change_pct": getattr(candidate, change_pct_column),
                        "has_complete_return": has_complete_return,
                        "is_selected": is_selected,
                        "is_overlap_suppressed": is_overlap_suppressed,
                        "blocking_selected_hit_date": blocking_selected_hit_date,
                        "blocked_until_date": blocked_until_date,
                    }
                )

    audit = pd.DataFrame.from_records(audit_records, columns=audit_columns)
    selected = audit.loc[audit["is_selected"]].copy().reset_index(drop=True)
    selected.insert(0, "selection_id", np.arange(1, len(selected) + 1, dtype="int64"))
    return audit, selected


def build_summary(
    selection_audit: pd.DataFrame,
    selected_events: pd.DataFrame,
    horizons: Sequence[int],
    *,
    symbol: str | None = None,
) -> pd.DataFrame:
    """Summarize selected events independently for each symbol and horizon."""
    rows: list[dict[str, Any]] = []
    known_symbols = sorted(
        {
            str(value)
            for frame in (selection_audit, selected_events)
            if "symbol" in frame
            for value in frame["symbol"].dropna().unique()
        }
    )
    if symbol is not None:
        known_symbols = [symbol]
    if not known_symbols:
        known_symbols = [None]

    for current_symbol in known_symbols:
        if current_symbol is None:
            symbol_audit = selection_audit
            symbol_events = selected_events
        else:
            symbol_audit = selection_audit.loc[
                selection_audit["symbol"].astype(str).eq(current_symbol)
            ]
            symbol_events = selected_events.loc[
                selected_events["symbol"].astype(str).eq(current_symbol)
            ]

        for horizon in sorted(set(horizons)):
            horizon_audit = symbol_audit.loc[
                symbol_audit["horizon_days"].eq(horizon)
            ]
            horizon_events = symbol_events.loc[
                symbol_events["horizon_days"].eq(horizon)
            ]
            returns = horizon_events["price_change_pct"].dropna()
            changes = horizon_events["price_change_usdt"].dropna()
            selected_count = len(horizon_events)
            rows.append(
                {
                    "symbol": current_symbol,
                    "horizon_days": horizon,
                    "qualifying_windows": int(
                        horizon_audit["qualifying_windows_at_hit"].sum()
                    ),
                    "unique_target_hit_dates": len(horizon_audit),
                    "completed_candidate_hits": int(
                        horizon_audit["has_complete_return"].sum()
                    ),
                    "incomplete_candidate_hits": int(
                        (~horizon_audit["has_complete_return"]).sum()
                    ),
                    "selected_non_overlapping_events": selected_count,
                    "selected_completed_events": int(
                        horizon_events["has_complete_return"].sum()
                    ),
                    "overlap_suppressed_hits": int(
                        horizon_audit["is_overlap_suppressed"].sum()
                    ),
                    "average_price_change_usdt": changes.mean(),
                    "median_price_change_usdt": changes.median(),
                    "average_price_change_pct": returns.mean(),
                    "median_price_change_pct": returns.median(),
                    "minimum_price_change_pct": returns.min(),
                    **mae_summary(horizon_events.to_dict("records")),
                    "maximum_price_change_pct": returns.max(),
                    "return_std_dev_pct": returns.std(ddof=1),
                    "positive_return_pct": (
                        returns.gt(0).mean() * 100.0 if selected_count else np.nan
                    ),
                    "negative_return_pct": (
                        returns.lt(0).mean() * 100.0 if selected_count else np.nan
                    ),
                }
            )
    return pd.DataFrame.from_records(rows)


def print_terminal_event_table(selected_events: pd.DataFrame) -> None:
    """Print selected non-overlapping events and their forward returns."""
    print("\nSELECTED NON-OVERLAPPING EVENTS")
    table_columns = [
        "horizon_days",
        "target_hit_date",
        "exit_date",
        "target_hit_close",
        "exit_close",
        "price_change_usdt",
        "price_change_pct",
        "qualifying_windows_at_hit",
    ]
    table = selected_events.reindex(columns=table_columns).copy()
    if table.empty:
        print("No selected non-overlapping events were found.")
        return

    table["target_hit_date"] = pd.to_datetime(table["target_hit_date"]).dt.strftime(
        "%Y-%m-%d"
    )
    table["exit_date"] = pd.to_datetime(table["exit_date"]).dt.strftime("%Y-%m-%d")
    table = table.rename(
        columns={
            "horizon_days": "horizon",
            "target_hit_date": "hit_date",
            "target_hit_close": "hit_close",
            "price_change_usdt": "change_usdt",
            "price_change_pct": "return_pct",
            "qualifying_windows_at_hit": "windows",
        }
    )
    formatters: dict[str, Any] = {
        "hit_close": lambda value: f"{value:,.2f}",
        "exit_close": lambda value: f"{value:,.2f}",
        "change_usdt": lambda value: f"{value:+,.2f}",
        "return_pct": lambda value: f"{value:+.2f}%",
    }
    print(table.to_string(index=False, na_rep="n/a", formatters=formatters))


def _filename_number(value: float) -> str:
    return f"{value:g}".replace("-", "neg").replace(".", "p")


def write_outputs(
    history: pd.DataFrame,
    qualifying_windows: pd.DataFrame,
    selected_events: pd.DataFrame,
    summary: pd.DataFrame,
    *,
    output_dir: Path,
    symbol: str,
    window_days: int,
    target_return_pct: float,
    short: bool = False,
) -> tuple[Path, Path, Path, Path]:
    output_dir.mkdir(parents=True, exist_ok=True)
    prefix = (
        f"{symbol.lower()}_{window_days}d_"
        f"{_filename_number(target_return_pct)}pct_initial_hit"
    )
    if short:
        prefix += "_short"
    history_path = output_dir / f"{prefix}_history.csv"
    qualifying_windows_path = output_dir / f"{prefix}_qualifying_windows.csv"
    events_path = output_dir / f"{prefix}_events.csv"
    summary_path = output_dir / f"{prefix}_summary.csv"
    history.to_csv(history_path, index=False, float_format="%.8f", date_format="%Y-%m-%d")
    qualifying_windows.to_csv(
        qualifying_windows_path,
        index=False,
        float_format="%.8f",
        date_format="%Y-%m-%d",
    )
    canonical_rows = canonical_doubling_trades(
        selected_events,
        short=short,
        config_identity={
            "symbol": symbol,
            "source_timeframe": SOURCE_TIMEFRAME,
            "window_days": window_days,
            "target_return_pct": target_return_pct,
            "forward_horizons_days": sorted(
                int(value) for value in summary["horizon_days"].tolist()
            )
            if "horizon_days" in summary
            else [],
        },
    )
    write_trade_csv(
        attach_event_maes(canonical_rows, selected_events, entry_date="target_hit_date"),
        events_path,
        extension_columns=(*DOUBLING_TRADE_EXTENSIONS, "mae_pct"),
    )
    summary.to_csv(summary_path, index=False, float_format="%.8f")
    return history_path, qualifying_windows_path, events_path, summary_path


def run_symbol_study(
    raw: pd.DataFrame,
    symbol: str,
    *,
    window_days: int = DEFAULT_WINDOW_DAYS,
    target_return_pct: float = DEFAULT_TARGET_RETURN_PCT,
    horizons: Sequence[int] = DEFAULT_FORWARD_HORIZONS,
    output_dir: Path | None = None,
    write_files: bool = True,
    short: bool = False,
) -> dict[str, Any]:
    """Run the complete existing workflow for one independent symbol."""
    normalized_symbol = symbol.strip().upper()
    if not normalized_symbol:
        raise SymbolStudyError("prepare_daily_prices", "symbol must not be empty")

    try:
        daily = prepare_daily_prices(raw, normalized_symbol, short=short)
    except StudyError as exc:
        raise SymbolStudyError("prepare_daily_prices", str(exc)) from exc

    try:
        history, qualifying_windows = build_event_study(
            daily,
            window_days=window_days,
            target_return_pct=target_return_pct,
            horizons=horizons,
            short=short,
        )
    except StudyError as exc:
        raise SymbolStudyError("build_event_study", str(exc)) from exc

    try:
        selection_audit, selected_events = select_non_overlapping_events(
            qualifying_windows,
            horizons,
        )
    except StudyError as exc:
        raise SymbolStudyError("select_non_overlapping_events", str(exc)) from exc

    try:
        candle_path = (CandleHighs if short else CandleLows)(daily, time_column="date")
        selected_events = annotate_close_events(selected_events, candle_path,
                                                entry_date="target_hit_date", entry_price="target_hit_close")
        summary = build_summary(
            selection_audit,
            selected_events,
            horizons,
            symbol=normalized_symbol,
        )
    except StudyError as exc:
        raise SymbolStudyError("build_summary", str(exc)) from exc

    output_paths: tuple[Path, Path, Path, Path] | None = None
    if write_files:
        destination = (output_dir or (SHORT_OUTPUT_DIR if short else DEFAULT_OUTPUT_DIR)).expanduser().resolve()
        output_paths = write_outputs(
            history,
            qualifying_windows,
            selected_events,
            summary,
            output_dir=destination,
            symbol=normalized_symbol,
            window_days=window_days,
            target_return_pct=target_return_pct,
            short=short,
        )

    return {
        "symbol": normalized_symbol,
        "daily_prices": daily,
        "history": history,
        "qualifying_windows": qualifying_windows,
        "selection_audit": selection_audit,
        "selected_events": selected_events,
        "summary": summary,
        "output_paths": output_paths,
    }


class SweepError(ValueError):
    """An invalid sweep configuration or result."""


def parse_positive_ints(value: str) -> tuple[int, ...]:
    try:
        parsed = tuple(dict.fromkeys(int(item.strip()) for item in value.split(",")))
    except ValueError as exc:
        raise argparse.ArgumentTypeError(
            "values must be comma-separated positive integers"
        ) from exc
    if not parsed or any(item <= 0 for item in parsed):
        raise argparse.ArgumentTypeError(
            "values must be comma-separated positive integers"
        )
    return parsed


def parse_worker_count(value: str) -> int:
    try:
        parsed = int(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("workers must be a positive integer") from exc
    if parsed <= 0:
        raise argparse.ArgumentTypeError("workers must be a positive integer")
    return parsed


def parse_positive_floats(value: str) -> tuple[float, ...]:
    try:
        parsed = tuple(dict.fromkeys(float(item.strip()) for item in value.split(",")))
    except ValueError as exc:
        raise argparse.ArgumentTypeError(
            "values must be comma-separated positive numbers"
        ) from exc
    if not parsed or any(not math.isfinite(item) or item <= 0 for item in parsed):
        raise argparse.ArgumentTypeError(
            "values must be comma-separated positive numbers"
        )
    return parsed


def matching_horizon_records(
    summary: pd.DataFrame,
    minimum_mean_return_pct: float,
    minimum_median_return_pct: float = DEFAULT_MINIMUM_MEDIAN_RETURN_PCT,
    minimum_worst_return_pct: float = DEFAULT_MINIMUM_WORST_RETURN_PCT,
) -> list[dict[str, int | float]]:
    """Return JSON-safe horizon rows meeting every return threshold."""
    required = {
        "horizon_days",
        "average_price_change_pct",
        "median_price_change_pct",
        "minimum_price_change_pct",
        "selected_non_overlapping_events",
        "selected_completed_events",
    }
    missing = required.difference(summary.columns)
    if missing:
        raise SweepError(f"Study summary is missing columns: {sorted(missing)}")

    matches: list[dict[str, int | float]] = []
    for row in summary.itertuples(index=False):
        mean_return = float(row.average_price_change_pct)
        median_return = float(row.median_price_change_pct)
        worst_return = float(row.minimum_price_change_pct)
        if (
            math.isfinite(mean_return)
            and math.isfinite(median_return)
            and math.isfinite(worst_return)
            and mean_return >= minimum_mean_return_pct
            and median_return >= minimum_median_return_pct
            and worst_return >= minimum_worst_return_pct
        ):
            matches.append(
                {
                    "horizon_days": int(row.horizon_days),
                    "mean_return_pct": mean_return,
                    "median_return_pct": median_return,
                    "worst_return_pct": worst_return,
                    "selected_non_overlapping_events": int(
                        row.selected_non_overlapping_events
                    ),
                    "selected_completed_events": int(row.selected_completed_events),
                }
            )
    return matches


def build_qualifying_trade_records(
    selected_events: pd.DataFrame,
    matches: Sequence[dict[str, int | float]],
    *,
    symbol: str,
    window_days: int,
    target_return_pct: float,
    horizons: Sequence[int],
    qualifying_windows: int,
    unique_target_hit_dates: int,
    short: bool = False,
) -> list[dict[str, Any]]:
    """Adapt selected events from qualifying horizons to canonical trade rows."""
    records: list[dict[str, Any]] = []
    for match in matches:
        forward_days = int(match["horizon_days"])
        horizon_events = selected_events.loc[
            selected_events["horizon_days"].eq(forward_days)
        ]
        canonical_rows = canonical_doubling_trades(
            horizon_events,
            short=short,
            config_identity={
                "symbol": symbol,
                "source_timeframe": SOURCE_TIMEFRAME,
                "window_days": int(window_days),
                "target_return_pct": float(target_return_pct),
                "forward_horizons_days": sorted(int(value) for value in horizons),
            },
        )
        for canonical in attach_event_maes(canonical_rows, horizon_events, entry_date="target_hit_date"):
            run_id = str(canonical["run_id"])
            trade_id = str(canonical["trade_id"])
            records.append(
                {
                    "parameter_trade_id": f"{run_id}:{trade_id}",
                    "window_days": int(window_days),
                    "target_return_pct": float(target_return_pct),
                    "forward_days": forward_days,
                    "mean_return_pct": float(match["mean_return_pct"]),
                    "qualifying_windows": int(qualifying_windows),
                    "unique_target_hit_dates": int(unique_target_hit_dates),
                    "selected_non_overlapping_events": int(
                        match["selected_non_overlapping_events"]
                    ),
                    "selected_completed_events": int(
                        match["selected_completed_events"]
                    ),
                    **canonical,
                }
            )
    return records


class QualifyingTradeStore:
    """Stream qualifying canonical trades to the final DuckDB file."""

    _INTEGER_COLUMNS = {
        "window_days",
        "forward_days",
        "qualifying_windows",
        "unique_target_hit_dates",
        "selected_non_overlapping_events",
        "selected_completed_events",
        "mae_count",
        "holding_period_days",
        "holding_period_bars",
        "research_horizon_days",
        "legacy_selection_id",
        "legacy_candidate_id",
        "representative_window_id",
        "qualifying_windows_at_hit",
    }
    _DOUBLE_COLUMNS = {
        "mae_pct",
        "target_return_pct",
        "mean_return_pct",
        "median_return_pct", "worst_return_pct", "mean_mae_pct", "worst_mae_pct",
        "entry_price",
        "exit_price",
        "quantity",
        "entry_notional",
        "gross_pnl",
        "net_pnl",
        "fees",
        "gross_return_fraction",
        "gross_return_pct",
        "net_return_fraction",
        "net_return_pct",
        "target_hit_close",
        "price_change_quote_currency",
    }
    _DATE_COLUMNS = {
        "entry_date",
        "exit_date",
        "earliest_window_start_date",
        "latest_window_start_date",
        "target_hit_date",
        "expected_exit_date",
    }
    _TIMESTAMP_COLUMNS = {"entry_timestamp_utc", "exit_timestamp_utc"}

    def __init__(self, output_path: Path | None, *, pooled: bool = False) -> None:
        self.pooled = pooled
        self.output_path = output_path.expanduser().resolve() if output_path is not None else None
        if self.output_path is not None:
            self.output_path.parent.mkdir(parents=True, exist_ok=True)
            for stale_path in (self.output_path, Path(f"{self.output_path}.wal")):
                if stale_path.exists():
                    stale_path.unlink()

        self.columns = (
            *QUALIFYING_TRADE_PARAMETER_COLUMNS,
            *TRADE_CORE_COLUMNS,
            *DOUBLING_TRADE_EXTENSIONS,
        )
        if self.output_path is None:
            self.columns = market_groups.SAMPLE_COLUMNS
        self.trade_table = "parameter_trades" if pooled else "qualifying_trades"
        self.connection = duckdb.connect(str(self.output_path) if self.output_path is not None else ":memory:")
        definitions = ", ".join(
            f'"{column}" {self._column_type(column)}'
            for column in self.columns
        )
        self.connection.execute(f"CREATE TABLE {self.trade_table} ({definitions})")
        if pooled:
            definitions = ", ".join(f'"{column}" {self._column_type(column)}' for column in market_groups.RESULT_COLUMNS)
            self.connection.execute(f"CREATE TABLE parameter_results ({definitions})")
        self.row_count = 0
        self.result_count = 0
        self._finalized = False

    @classmethod
    def _column_type(cls, column: str) -> str:
        if column in cls._INTEGER_COLUMNS:
            return "BIGINT"
        if column in cls._DOUBLE_COLUMNS:
            return "DOUBLE"
        if column in cls._DATE_COLUMNS:
            return "DATE"
        if column in cls._TIMESTAMP_COLUMNS:
            return "TIMESTAMPTZ"
        return "VARCHAR"

    def append(self, records: Sequence[dict[str, Any]]) -> None:
        if not records:
            return
        frame = pd.DataFrame.from_records(records, columns=self.columns)
        if self.output_path is not None:
            for column in ("parameter_trade_id", "trade_id", "run_id", "source_event_id"):
                frame[column] = frame[column].map(compact_stable_id)
        self.connection.register("qualifying_trade_batch", frame)
        try:
            self.connection.execute(
                f"INSERT INTO {self.trade_table} BY NAME "
                "SELECT * FROM qualifying_trade_batch"
            )
        finally:
            self.connection.unregister("qualifying_trade_batch")
        self.row_count += len(frame)

    def append_results(self, rows: Sequence[dict[str, Any]]) -> None:
        if rows:
            frame = pd.DataFrame.from_records(rows, columns=market_groups.RESULT_COLUMNS)
            self.connection.register("parameter_batch", frame)
            try:
                self.connection.execute("INSERT INTO parameter_results BY NAME SELECT * FROM parameter_batch")
            finally:
                self.connection.unregister("parameter_batch")
            self.result_count += len(frame)

    def finalize(self, payload: dict[str, Any]) -> None:
        qualifying_count = self.row_count
        if self.pooled:
            qualifying_count = self.connection.execute(f"""SELECT count(*) FROM parameter_trades t
                JOIN (SELECT {market_groups.SYMBOL_KEY_SQL} FROM parameter_results WHERE {market_groups.FILTER_SQL}) r
                USING({market_groups.SYMBOL_KEY_SQL})""", market_groups.filter_values(payload)).fetchone()[0]
        metadata = pd.DataFrame.from_records(
            [
                {
                    "storage_schema_version": 2 if self.pooled else 1,
                    "generated_at_utc": payload["generated_at_utc"],
                    "methodology_version": payload["methodology_version"],
                    "study": payload["study"],
                    "source": payload["source"],
                    "universe_mode": payload["universe"]["mode"],
                    "source_timeframe": payload["universe"]["timeframe"],
                    "symbols_discovered": payload["universe"]["symbols_discovered"],
                    "symbols_processed": payload["universe"]["symbols_processed"],
                    "symbols_skipped": payload["universe"]["symbols_skipped"],
                    "minimum_mean_return_pct": payload["filter"][
                        "minimum_mean_return_pct"
                    ],
                    "minimum_median_return_pct": payload["filter"][
                        "minimum_median_return_pct"
                    ],
                    "minimum_worst_return_pct": payload["filter"][
                        "minimum_worst_return_pct"
                    ],
                    "symbol_parameter_permutations_evaluated": payload[
                        "symbol_parameter_permutations_evaluated"
                    ],
                    "qualifying_symbol_parameter_set_count": payload[
                        "qualifying_symbol_parameter_set_count"
                    ],
                    "qualifying_parameter_result_count": payload[
                        "qualifying_parameter_result_count"
                    ],
                    "qualifying_trade_count": qualifying_count,
                    **({"parameter_result_count": self.result_count, "parameter_trade_count": self.row_count} if self.pooled else {}),
                    "parameter_grid_json": json.dumps(
                        payload["parameter_grid"], allow_nan=False
                    ),
                }
            ]
        )
        self.connection.register("sweep_metadata_frame", metadata)
        try:
            self.connection.execute(
                "CREATE TABLE sweep_metadata AS SELECT * FROM sweep_metadata_frame"
            )
        finally:
            self.connection.unregister("sweep_metadata_frame")

        if self.output_path is not None:
            self.connection.execute(f"CREATE UNIQUE INDEX qualifying_trade_id_idx ON {self.trade_table}(parameter_trade_id)")
            self.connection.execute(f"CREATE INDEX qualifying_trade_parameters_idx ON {self.trade_table}(symbol, window_days, target_return_pct, forward_days)")
            self.connection.execute(f"CREATE INDEX qualifying_trade_dates_idx ON {self.trade_table}(status, entry_date, exit_date)")
        if self.pooled:
            self.connection.execute(f"CREATE UNIQUE INDEX parameter_identity_idx ON parameter_results({market_groups.SYMBOL_KEY_SQL})")
            market_groups.create_views(self.connection)
            market_groups.validate(self.connection)
            cursor = self.connection.execute("SELECT * FROM market_group_results ORDER BY window_days,target_return_pct,forward_days")
            columns = [col[0] for col in cursor.description]
            groups = _json_safe([dict(zip(columns, row)) for row in cursor.fetchall()])
            payload["market_group_results"] = groups
            payload["market_group_count"] = len(groups)
            payload["qualifying_market_group_count"] = sum(row["eligible"] for row in groups)
        self.connection.execute(
            "CREATE VIEW closed_qualifying_trades AS "
            "SELECT * FROM qualifying_trades WHERE status = 'closed'"
        )
        self.connection.close()
        self._finalized = True

    def abort(self) -> None:
        if self._finalized:
            return
        try:
            self.connection.close()
        except Exception:
            pass


def _daily_symbol(daily_prices: pd.DataFrame, symbol: str | None) -> str:
    if symbol is not None:
        normalized = symbol.strip().upper()
        if normalized:
            return normalized
    if "symbol" not in daily_prices:
        raise SweepError("daily_prices must include a symbol column")
    symbols = sorted(str(value) for value in daily_prices["symbol"].dropna().unique())
    if len(symbols) != 1:
        raise SweepError("run_sweep requires exactly one prepared symbol")
    return symbols[0]


def run_sweep(
    daily_prices: pd.DataFrame,
    *,
    window_days_grid: Sequence[int],
    target_return_pct_grid: Sequence[float],
    horizons: Sequence[int],
    minimum_mean_return_pct: float,
    minimum_median_return_pct: float = DEFAULT_MINIMUM_MEDIAN_RETURN_PCT,
    minimum_worst_return_pct: float = DEFAULT_MINIMUM_WORST_RETURN_PCT,
    symbol: str | None = None,
    skipped_parameter_combinations: list[dict[str, Any]] | None = None,
    qualifying_trade_records: list[dict[str, Any]] | None = None,
    pooled_results: list[dict[str, Any]] | None = None,
    pooled_samples: list[dict[str, Any]] | None = None,
    show_progress: bool = True,
    short: bool = False,
) -> tuple[list[dict[str, Any]], int]:
    """Evaluate one symbol's grid and return flat qualifying horizon rows.

    Only ``StudyError`` data/configuration failures are recorded as parameter
    skips. Other exceptions intentionally propagate.
    """
    if not math.isfinite(minimum_mean_return_pct):
        raise SweepError("minimum_mean_return_pct must be finite")
    if not math.isfinite(minimum_median_return_pct):
        raise SweepError("minimum_median_return_pct must be finite")
    if not math.isfinite(minimum_worst_return_pct):
        raise SweepError("minimum_worst_return_pct must be finite")

    current_symbol = _daily_symbol(daily_prices, symbol)
    skipped = (
        skipped_parameter_combinations
        if skipped_parameter_combinations is not None
        else []
    )
    combinations = list(product(window_days_grid, target_return_pct_grid))
    qualifying: list[dict[str, Any]] = []
    candle_path = (CandleHighs if short else CandleLows)(daily_prices, time_column="date")
    evaluated = 0
    total = len(combinations)
    for position, (window_days, target_return_pct) in enumerate(combinations, start=1):
        try:
            _, qualifying_windows = build_event_study(
                daily_prices,
                window_days=int(window_days),
                target_return_pct=float(target_return_pct),
                horizons=horizons,
                short=short,
            )
            selection_audit, selected_events = select_non_overlapping_events(
                qualifying_windows,
                horizons,
            )
            selected_events = annotate_close_events(selected_events, candle_path,
                                                    entry_date="target_hit_date", entry_price="target_hit_close")
            summary = build_summary(
                selection_audit,
                selected_events,
                horizons,
                symbol=current_symbol,
            )
        except StudyError as exc:
            skipped.append(
                {
                    "symbol": current_symbol,
                    "window_days": int(window_days),
                    "target_return_pct": float(target_return_pct),
                    "processing_stage": "parameter_study",
                    "error": str(exc),
                }
            )
            if show_progress:
                print(
                    f"[{position:>2}/{total}] window={window_days:>3}d "
                    f"target={target_return_pct:>6g}%  skipped: {exc}"
                )
            continue

        evaluated += 1
        matches = matching_horizon_records(
            summary,
            minimum_mean_return_pct,
            minimum_median_return_pct,
            minimum_worst_return_pct,
        )
        if show_progress:
            matched_horizons = ",".join(
                str(item["horizon_days"]) for item in matches
            )
            match_text = f"matches={matched_horizons}d" if matches else "no match"
            print(
                f"[{position:>2}/{total}] window={window_days:>3}d "
                f"target={target_return_pct:>6g}%  {match_text}"
            )

        unique_hit_dates = int(qualifying_windows["target_hit_date"].nunique())
        evaluated_matches = matches if pooled_results is None else [
            {"horizon_days": int(row.horizon_days), "mean_return_pct": float(row.average_price_change_pct),
             "median_return_pct": float(row.median_price_change_pct), "worst_return_pct": float(row.minimum_price_change_pct),
             "selected_non_overlapping_events": int(row.selected_non_overlapping_events),
             "selected_completed_events": int(row.selected_completed_events)} for row in summary.itertuples(index=False)
        ]
        qualifying_horizons = {match["horizon_days"] for match in matches}
        for match in evaluated_matches:
            record = {
                    **mae_summary(selected_events.loc[selected_events["horizon_days"].eq(match["horizon_days"])].to_dict("records")),
                    "symbol": current_symbol,
                    "window_days": int(window_days),
                    "target_return_pct": float(target_return_pct),
                    "forward_days": int(match["horizon_days"]),
                    "mean_return_pct": float(match["mean_return_pct"]),
                    "median_return_pct": float(match["median_return_pct"]),
                    "worst_return_pct": float(match["worst_return_pct"]),
                    "qualifying_windows": int(len(qualifying_windows)),
                    "unique_target_hit_dates": unique_hit_dates,
                    "selected_non_overlapping_events": int(
                        match["selected_non_overlapping_events"]
                    ),
                    "selected_completed_events": int(
                        match["selected_completed_events"]
                    ),
                }
            if pooled_results is not None:
                pooled_results.append(record)
            if match["horizon_days"] in qualifying_horizons:
                qualifying.append(record)
        if qualifying_trade_records is not None and evaluated_matches:
            qualifying_trade_records.extend(
                build_qualifying_trade_records(
                    selected_events,
                    evaluated_matches,
                    symbol=current_symbol,
                    window_days=int(window_days),
                    target_return_pct=float(target_return_pct),
                    horizons=horizons,
                    qualifying_windows=len(qualifying_windows),
                    unique_target_hit_dates=unique_hit_dates,
                    short=short,
                )
            )
        if pooled_samples is not None and not selected_events.empty:
            samples = selected_events.rename(columns={"horizon_days": "forward_days", "price_change_pct": "gross_return_pct"}).assign(
                symbol=current_symbol, window_days=int(window_days), target_return_pct=float(target_return_pct),
                status=np.where(selected_events["has_complete_return"], "closed", "open"))
            pooled_samples.extend(samples[list(market_groups.SAMPLE_COLUMNS)].to_dict("records"))
    return qualifying, evaluated


def symbol_history_record(symbol: str, daily_prices: pd.DataFrame) -> dict[str, Any]:
    return {
        "symbol": symbol,
        "start_date": pd.Timestamp(daily_prices["date"].iloc[0]).date().isoformat(),
        "end_date": pd.Timestamp(daily_prices["date"].iloc[-1]).date().isoformat(),
        "daily_closes": int(len(daily_prices)),
    }


def process_symbol_worker(task: dict[str, Any]) -> dict[str, Any]:
    """Process one symbol's preloaded history in an isolated worker."""
    current_symbol = str(task["symbol"])
    short = bool(task.get("short", False))

    try:
        raw = require_history(task["raw"], current_symbol)
    except StudyError as exc:
        return {
            "symbol": current_symbol,
            "history": None,
            "qualifying": [],
            "evaluated": 0,
            "skipped_parameters": [],
            "trade_records": [],
            "skipped_symbol": {
                "symbol": current_symbol,
                "processing_stage": "load_history",
                "error": str(exc),
            },
        }

    try:
        daily_prices = prepare_daily_prices(raw, current_symbol, short=short)
    except StudyError as exc:
        return {
            "symbol": current_symbol,
            "history": None,
            "qualifying": [],
            "evaluated": 0,
            "skipped_parameters": [],
            "trade_records": [],
            "skipped_symbol": {
                "symbol": current_symbol,
                "processing_stage": "prepare_daily_prices",
                "error": str(exc),
            },
        }

    skipped_parameters: list[dict[str, Any]] = []
    trade_records: list[dict[str, Any]] | None = (
        [] if bool(task["collect_trades"]) else None
    )
    pooled_results = [] if task.get("pool_markets") else None
    pooled_samples = [] if task.get("pool_markets") and trade_records is None else None
    qualifying, evaluated = run_sweep(
        daily_prices,
        symbol=current_symbol,
        window_days_grid=task["window_days_grid"],
        target_return_pct_grid=task["target_return_pct_grid"],
        horizons=task["horizons"],
        minimum_mean_return_pct=float(task["minimum_mean_return_pct"]),
        minimum_median_return_pct=float(task["minimum_median_return_pct"]),
        minimum_worst_return_pct=float(task["minimum_worst_return_pct"]),
        skipped_parameter_combinations=skipped_parameters,
        qualifying_trade_records=trade_records,
        pooled_results=pooled_results,
        pooled_samples=pooled_samples,
        show_progress=False,
        short=short,
    )
    return {
        "symbol": current_symbol,
        "history": symbol_history_record(current_symbol, daily_prices),
        "qualifying": qualifying,
        "evaluated": evaluated,
        "skipped_parameters": skipped_parameters,
        "trade_records": trade_records or [],
        "pooled_results": pooled_results or [],
        "pooled_samples": pooled_samples or [],
        "skipped_symbol": None,
    }


def _json_safe(value: Any) -> Any:
    """Recursively convert pandas/numpy scalars and non-finite values."""
    if value is None:
        return None
    if isinstance(value, dict):
        return {str(key): _json_safe(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_json_safe(item) for item in value]
    if isinstance(value, (pd.Timestamp, datetime, date)):
        return value.isoformat()
    if isinstance(value, bool):
        return value
    if isinstance(value, numbers.Integral):
        return int(value)
    if isinstance(value, numbers.Real):
        number = float(value)
        return number if math.isfinite(number) else None
    if pd.isna(value):
        return None
    return value


def build_payload(
    *,
    source: str,
    window_days_grid: Sequence[int],
    target_return_pct_grid: Sequence[float],
    horizons: Sequence[int],
    minimum_mean_return_pct: float,
    qualifying_parameters: list[dict[str, Any]],
    minimum_median_return_pct: float = DEFAULT_MINIMUM_MEDIAN_RETURN_PCT,
    minimum_worst_return_pct: float = DEFAULT_MINIMUM_WORST_RETURN_PCT,
    symbol_parameter_permutations_evaluated: int | None = None,
    permutations_evaluated: int | None = None,
    universe: dict[str, Any] | None = None,
    symbol_histories: list[dict[str, Any]] | None = None,
    skipped_symbols: list[dict[str, Any]] | None = None,
    skipped_parameter_combinations: list[dict[str, Any]] | None = None,
    symbol: str | None = None,
    daily_prices: pd.DataFrame | None = None,
    short: bool = False,
) -> dict[str, Any]:
    """Build the schema-v3 all/single-symbol JSON payload.

    ``symbol`` and ``daily_prices`` remain accepted for callers that used the
    former single-symbol helper signature.
    """
    evaluated = symbol_parameter_permutations_evaluated
    if evaluated is None:
        evaluated = permutations_evaluated
    if evaluated is None:
        raise SweepError("symbol_parameter_permutations_evaluated is required")

    histories = list(symbol_histories or [])
    if not histories and symbol is not None and daily_prices is not None:
        histories = [symbol_history_record(symbol, daily_prices)]
    histories.sort(key=lambda row: str(row["symbol"]))

    skipped_symbol_rows = sorted(
        list(skipped_symbols or []), key=lambda row: str(row.get("symbol", ""))
    )
    skipped_parameter_rows = sorted(
        list(skipped_parameter_combinations or []),
        key=lambda row: (
            str(row.get("symbol", "")),
            int(row.get("window_days", 0)),
            float(row.get("target_return_pct", 0.0)),
        ),
    )
    qualifying_rows = [dict(row) for row in qualifying_parameters]
    if symbol is not None:
        for row in qualifying_rows:
            row.setdefault("symbol", symbol)
    qualifying_rows = sorted(
        qualifying_rows,
        key=lambda row: (
            str(row["symbol"]),
            int(row["window_days"]),
            float(row["target_return_pct"]),
            int(row["forward_days"]),
        ),
    )
    parameter_set_count = len(
        {
            (row["symbol"], row["window_days"], row["target_return_pct"])
            for row in qualifying_rows
        }
    )

    if universe is None:
        discovered = 1 if symbol is not None else len(histories) + len(skipped_symbol_rows)
        universe = {
            "mode": "single_symbol" if symbol is not None else "all_database_symbols",
            "timeframe": "1d",
            "symbols_discovered": discovered,
            "symbols_processed": len(histories),
            "symbols_skipped": len(skipped_symbol_rows),
            "symbols_failed": 0,
        }

    payload = {
        "schema_version": 3,
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "methodology_version": SHORT_METHODOLOGY_VERSION if short else SPIKESCOPE_METHODOLOGY_VERSION,
        "study": (
            "short forward return from initial target-hit close"
            if short else "forward return from initial target-hit close"
        ),
        "trigger_window_method": {
            "threshold_operator": ">",
            "right_edge_hits_confirmed_immediately": True,
            "no_hit_statuses": ["pending", "complete_without_hit"],
        },
        "source": source,
        "universe": universe,
        "filter": {
            "metric": "average_price_change_pct",
            "operator": ">=",
            "minimum_mean_return_pct": float(minimum_mean_return_pct),
            "minimum_median_return_pct": float(minimum_median_return_pct),
            "minimum_worst_return_pct": float(minimum_worst_return_pct),
            "criteria": [
                {
                    "metric": "average_price_change_pct",
                    "operator": ">=",
                    "value_pct": float(minimum_mean_return_pct),
                },
                {
                    "metric": "median_price_change_pct",
                    "operator": ">=",
                    "value_pct": float(minimum_median_return_pct),
                },
                {
                    "metric": "minimum_price_change_pct",
                    "operator": ">=",
                    "value_pct": float(minimum_worst_return_pct),
                },
            ],
        },
        "parameter_grid": {
            "window_days": [int(value) for value in window_days_grid],
            "target_return_pct": [float(value) for value in target_return_pct_grid],
            "forward_horizons_days": [int(value) for value in horizons],
        },
        "symbol_parameter_permutations_evaluated": int(evaluated),
        "qualifying_symbol_parameter_set_count": int(parameter_set_count),
        "qualifying_parameter_result_count": int(len(qualifying_rows)),
        "qualifying_parameter_columns": [
            "symbol",
            "window_days",
            "target_return_pct",
            "forward_days",
            "mean_return_pct",
            "median_return_pct",
            "worst_return_pct",
            "mae_count", "mean_mae_pct", "worst_mae_pct",
            "qualifying_windows",
            "unique_target_hit_dates",
            "selected_non_overlapping_events",
            "selected_completed_events",
        ],
        "qualifying_parameters": qualifying_rows,
        "symbol_histories": histories,
        "skipped_symbols": skipped_symbol_rows,
        "skipped_parameter_combinations": skipped_parameter_rows,
    }
    if short:
        payload["position_side"] = "short"
    return _json_safe(payload)


def write_json(payload: dict[str, Any], output_path: Path) -> None:
    """Write a standards-compliant JSON result directly."""
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(
        json.dumps(_json_safe(payload), indent=2, allow_nan=False) + "\n",
        encoding="utf-8",
    )


class LiveModeError(StudyError):
    """A live-mode input or evaluation error suitable for terminal display."""


class LiveCutoffChanged(LiveModeError):
    """The latest-completed daily candle changed while a live run was active."""


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


def load_published_shortlist(path: Path) -> PublishedShortlist:
    """Load one immutable SpikeScope shortlist version, never ``active.json``."""
    resolved = path.expanduser().resolve()
    if resolved.name.lower() == "active.json":
        raise LiveModeError(
            "--shortlist must reference an immutable version manifest, not active.json"
        )
    if not resolved.is_file():
        raise LiveModeError(f"Shortlist version file not found: {resolved}")
    try:
        shortlist = PublishedShortlist.model_validate_json(resolved.read_bytes())
    except (OSError, ValidationError, ValueError) as exc:
        raise LiveModeError(f"Invalid PublishedShortlist file {resolved}: {exc}") from exc
    if shortlist.app_id != "spikescope":
        raise LiveModeError("Live mode requires a shortlist with app_id='spikescope'")
    if shortlist.methodology_version != SPIKESCOPE_METHODOLOGY_VERSION:
        raise LiveModeError(
            "Unsupported SpikeScope methodology version: "
            f"{shortlist.methodology_version}; expected "
            f"{SPIKESCOPE_METHODOLOGY_VERSION}"
        )
    return shortlist


def _date_text(value: Any) -> str | None:
    if value is None or pd.isna(value):
        return None
    return pd.Timestamp(value).date().isoformat()


def _unavailable_result(
    parameter: SpikeScopeParameterIdentity,
    *,
    reason_code: str,
    reason: str,
    candle_date: date | None = None,
    evidence: dict[str, Any] | None = None,
) -> LiveEvaluationResult:
    return LiveEvaluationResult(
        parameter=parameter,
        latest_completed_candle_date=candle_date,
        state="UNAVAILABLE",
        reason_code=reason_code,
        reason=reason,
        evidence=_json_safe(evidence or {}),
    )


def evaluate_live_symbol(
    daily_prices: pd.DataFrame,
    parameters: Sequence[SpikeScopeParameterIdentity],
    signal_date: date,
) -> list[LiveEvaluationResult]:
    """Evaluate exact parameters for one current symbol with shared event logic."""
    if not parameters:
        return []
    symbol = parameters[0].symbol
    if any(parameter.symbol != symbol for parameter in parameters):
        raise LiveModeError("evaluate_live_symbol requires one symbol per call")

    daily = daily_prices.sort_values("date", kind="stable").reset_index(drop=True)
    signal_timestamp = pd.Timestamp(signal_date)
    latest_close = float(daily.loc[daily["date"].eq(signal_timestamp), "close"].iloc[-1])
    grouped: dict[tuple[int, float], list[SpikeScopeParameterIdentity]] = {}
    for parameter in parameters:
        grouped.setdefault(
            (parameter.window_days, parameter.target_return_pct), []
        ).append(parameter)

    results: dict[tuple[str, int, float, int], LiveEvaluationResult] = {}
    for (window_days, target_return_pct), group in grouped.items():
        horizons = tuple(sorted({parameter.forward_days for parameter in group}))
        if len(daily) < window_days + 1:
            for parameter in group:
                results[parameter.key] = _unavailable_result(
                    parameter,
                    reason_code="missing_input",
                    reason=(
                        f"{symbol}: {len(daily)} daily closes; "
                        f"need {window_days + 1}"
                    ),
                    candle_date=signal_date,
                    evidence={
                        "available_completed_candles": len(daily),
                        "required_completed_candles": window_days + 1,
                    },
                )
            continue

        try:
            history, events = build_event_study(
                daily,
                window_days=window_days,
                target_return_pct=target_return_pct,
                horizons=horizons,
            )
            selection_audit, _ = select_non_overlapping_events(events, horizons)
        except Exception as exc:
            for parameter in group:
                results[parameter.key] = _unavailable_result(
                    parameter,
                    reason_code="evaluation_error",
                    reason=f"{symbol} evaluation failed: {exc}",
                    candle_date=signal_date,
                )
            continue

        pending_count = int(history["trigger_window_status"].eq("pending").sum())
        hit_rows = events.loc[events["target_hit_date"].eq(signal_timestamp)].sort_values(
            "window_start_date", kind="stable"
        )
        representative_hit = hit_rows.iloc[0] if not hit_rows.empty else None
        common_evidence: dict[str, Any] = {
            "latest_close": latest_close,
            "target_threshold_pct": float(target_return_pct),
            "evaluated_trigger_window_count": int(len(history)),
            "pending_trigger_window_count": pending_count,
            "first_hit_candidate_on_signal_date": not hit_rows.empty,
        }
        if representative_hit is not None:
            common_evidence.update(
                {
                    "qualifying_start_window_count": int(len(hit_rows)),
                    "representative_start_date": _date_text(
                        representative_hit["window_start_date"]
                    ),
                    "representative_start_close": float(
                        representative_hit["window_start_close"]
                    ),
                    "target_price": float(representative_hit["target_price"]),
                    "first_hit_close": float(representative_hit["target_hit_close"]),
                }
            )

        for parameter in group:
            candidate = selection_audit.loc[
                selection_audit["horizon_days"].eq(parameter.forward_days)
                & selection_audit["target_hit_date"].eq(signal_timestamp)
            ]
            evidence = dict(common_evidence)
            if candidate.empty:
                evidence["hit_selected"] = False
                results[parameter.key] = LiveEvaluationResult(
                    parameter=parameter,
                    latest_completed_candle_date=signal_date,
                    state="NO BUY",
                    reason_code="not_triggered",
                    reason=(
                        "No first target hit on the latest completed UTC candle"
                    ),
                    evidence=_json_safe(evidence),
                )
                continue

            candidate_row = candidate.iloc[0]
            evidence["qualifying_start_window_count"] = int(
                candidate_row["qualifying_windows_at_hit"]
            )
            evidence["hit_selected"] = bool(candidate_row["is_selected"])
            evidence["expected_forward_date"] = _date_text(candidate_row["exit_date"])
            evidence["forward_return_complete"] = bool(
                candidate_row["has_complete_return"]
            )
            if bool(candidate_row["is_selected"]):
                results[parameter.key] = LiveEvaluationResult(
                    parameter=parameter,
                    latest_completed_candle_date=signal_date,
                    state="BUY",
                    reason_code="triggered",
                    reason=(
                        "Latest first target hit selected for this horizon"
                    ),
                    evidence=_json_safe(evidence),
                )
            else:
                evidence["blocking_selected_hit_date"] = _date_text(
                    candidate_row["blocking_selected_hit_date"]
                )
                evidence["blocked_until_date"] = _date_text(
                    candidate_row["blocked_until_date"]
                )
                results[parameter.key] = LiveEvaluationResult(
                    parameter=parameter,
                    latest_completed_candle_date=signal_date,
                    state="NO BUY",
                    reason_code="overlap_suppressed",
                    reason=(
                        "Latest first target hit blocked by an active prior event"
                    ),
                    evidence=_json_safe(evidence),
                )

    return [results[parameter.key] for parameter in parameters]


def _results_for_parameters(
    parameters: Sequence[SpikeScopeParameterIdentity],
    *,
    reason_code: str,
    reason: str,
    candle_date: date | None = None,
    evidence: dict[str, Any] | None = None,
) -> list[LiveEvaluationResult]:
    return [
        _unavailable_result(
            parameter,
            reason_code=reason_code,
            reason=reason,
            candle_date=candle_date,
            evidence=evidence,
        )
        for parameter in parameters
    ]


def evaluate_live_shortlist(
    shortlist: PublishedShortlist,
    *,
    data_dir: Path = DEFAULT_DATA_DIR,
    request_id: str | None = None,
    clock=utcnow,
) -> LiveEvaluationSnapshot:
    """Evaluate a validated immutable shortlist from the local candle store."""
    if shortlist.app_id != "spikescope":
        raise LiveModeError("Live mode requires a shortlist with app_id='spikescope'")
    if shortlist.methodology_version != SPIKESCOPE_METHODOLOGY_VERSION:
        raise LiveModeError(
            f"Unsupported methodology version: {shortlist.methodology_version}"
        )

    requested_at = clock()
    request = LiveEvaluationRequest(
        request_id=request_id or f"spikescope-live-{uuid4().hex}",
        app_id=shortlist.app_id,
        shortlist_version=shortlist.shortlist_version,
        requested_at=requested_at,
    )
    signal_date = latest_completed_utc_daily_candle(requested_at)
    by_symbol: dict[str, list[SpikeScopeParameterIdentity]] = {}
    for parameter in shortlist.parameters:
        by_symbol.setdefault(parameter.symbol, []).append(parameter)

    result_map: dict[tuple[str, int, float, int], LiveEvaluationResult] = {}
    connection = None
    try:
        try:
            connection = open_database_for_read(SOURCE_TIMEFRAME, data_dir=data_dir)
        except FileNotFoundError as exc:
            missing = _results_for_parameters(
                shortlist.parameters,
                reason_code="missing_input",
                reason=f"Daily candle store unavailable: {exc}",
            )
            result_map.update((result.parameter.key, result) for result in missing)
        except Exception as exc:
            failed = _results_for_parameters(
                shortlist.parameters,
                reason_code="evaluation_error",
                reason=f"Cannot open daily candle store: {exc}",
            )
            result_map.update((result.parameter.key, result) for result in failed)
        else:
            for symbol, parameters in by_symbol.items():
                try:
                    raw = load_database_history(
                        symbol, data_dir, connection=connection
                    )
                except StudyError as exc:
                    reason_code = (
                        "missing_input"
                        if str(exc).startswith("No stored")
                        else "evaluation_error"
                    )
                    unavailable = _results_for_parameters(
                        parameters,
                        reason_code=reason_code,
                        reason=str(exc),
                    )
                    result_map.update(
                        (result.parameter.key, result) for result in unavailable
                    )
                    continue

                try:
                    daily = prepare_daily_prices(raw, symbol)
                except StudyError as exc:
                    reason_code = (
                        "missing_input"
                        if "At least two daily closes" in str(exc)
                        or "has no rows" in str(exc)
                        else "evaluation_error"
                    )
                    unavailable = _results_for_parameters(
                        parameters,
                        reason_code=reason_code,
                        reason=f"{symbol} candle preparation failed: {exc}",
                    )
                    result_map.update(
                        (result.parameter.key, result) for result in unavailable
                    )
                    continue

                daily = daily.loc[
                    daily["date"].le(pd.Timestamp(signal_date))
                ].reset_index(drop=True)
                if daily.empty:
                    unavailable = _results_for_parameters(
                        parameters,
                        reason_code="missing_input",
                        reason=(
                            f"{symbol}: no completed candles through {signal_date.isoformat()} UTC"
                        ),
                    )
                else:
                    newest_date = pd.Timestamp(daily["date"].iloc[-1]).date()
                    if newest_date < signal_date:
                        unavailable = _results_for_parameters(
                            parameters,
                            reason_code="stale_input",
                            reason=(
                                f"{symbol}: last candle {newest_date}; need {signal_date} UTC"
                            ),
                            candle_date=newest_date,
                            evidence={"required_completed_candle_date": signal_date.isoformat()},
                        )
                    elif len(daily) < 2:
                        unavailable = _results_for_parameters(
                            parameters,
                            reason_code="missing_input",
                            reason=f"{symbol}: need two completed daily candles",
                            candle_date=newest_date,
                        )
                    else:
                        try:
                            unavailable = evaluate_live_symbol(
                                daily, parameters, signal_date
                            )
                        except Exception as exc:
                            unavailable = _results_for_parameters(
                                parameters,
                                reason_code="evaluation_error",
                                reason=(
                                    f"{symbol} evaluation failed: {exc}"
                                ),
                                candle_date=signal_date,
                            )
                result_map.update(
                    (result.parameter.key, result) for result in unavailable
                )
    finally:
        if connection is not None:
            connection.close()

    calculated_at = clock()
    if latest_completed_utc_daily_candle(calculated_at) != signal_date:
        raise LiveCutoffChanged(
            "UTC daily-candle boundary changed during evaluation; output was not "
            "replaced. Retry the live command."
        )

    results = [result_map[parameter.key] for parameter in shortlist.parameters]
    evaluation_errors = sum(
        result.reason_code == "evaluation_error" for result in results
    )
    if evaluation_errors == len(results):
        completion_status = "failed"
    elif evaluation_errors:
        completion_status = "partial"
    else:
        completion_status = "complete"
    return LiveEvaluationSnapshot(
        run_id=f"spikescope-run-{uuid4().hex}",
        request=request,
        shortlist=shortlist,
        methodology_version=SPIKESCOPE_METHODOLOGY_VERSION,
        calculated_at=calculated_at,
        completion_status=completion_status,
        results=results,
    )


def write_live_snapshot(snapshot: LiveEvaluationSnapshot, output_path: Path) -> Path:
    """Validate and write one standalone live snapshot JSON file."""
    destination = output_path.expanduser().resolve()
    destination.parent.mkdir(parents=True, exist_ok=True)
    validated = LiveEvaluationSnapshot.model_validate_json(
        snapshot.model_dump_json()
    )
    serialized = validated.model_dump_json(indent=2) + "\n"
    with destination.open("w", encoding="utf-8", newline="\n") as output:
        output.write(serialized)
    return destination


def _format_stat(value: Any, suffix: str = "") -> str:
    if value is None or pd.isna(value):
        return "n/a"
    return f"{float(value):+.2f}{suffix}"


def configure_study_parser(
    parser: argparse.ArgumentParser,
    *,
    short: bool = False,
) -> argparse.ArgumentParser:
    parser.add_argument(
        "input_file",
        nargs="?",
        type=Path,
        help=(
            "Optional CSV or Parquet price history. If omitted, the local completed "
            "1-day DuckDB candle store is used."
        ),
    )
    universe = parser.add_mutually_exclusive_group()
    universe.add_argument(
        "--symbol",
        default=None,
        help=f"Symbol to analyze. Default: {DEFAULT_SYMBOL}.",
    )
    universe.add_argument(
        "--all-symbols",
        action="store_true",
        help="Analyze every distinct symbol in the batch membership database.",
    )
    parser.add_argument(
        "--data-dir",
        type=Path,
        default=DEFAULT_DATA_DIR,
        help="Candle-store data root used when no input file is supplied.",
    )
    parser.add_argument(
        "--batches-db", type=Path, default=DEFAULT_BATCHES_DB,
        help="Crypto batch membership database for local candle research.",
    )
    parser.add_argument(
        "--window-days",
        type=int,
        default=DEFAULT_WINDOW_DAYS,
        help=f"Rolling close-to-close calendar-day window. Default: {DEFAULT_WINDOW_DAYS}.",
    )
    parser.add_argument(
        "--target-return-pct",
        type=float,
        default=DEFAULT_TARGET_RETURN_PCT,
        help=(
            "Strict rolling-return threshold in percent. "
            f"Default: {DEFAULT_TARGET_RETURN_PCT:g}."
        ),
    )
    parser.add_argument(
        "--horizons",
        type=parse_horizons,
        default=DEFAULT_FORWARD_HORIZONS,
        help="Comma-separated forward calendar days. Default: 7,15,30,60,90,180.",
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=SHORT_OUTPUT_DIR if short else DEFAULT_OUTPUT_DIR,
        help="Directory for history, event, and summary CSVs.",
    )
    return parser


def configure_sweep_parser(
    parser: argparse.ArgumentParser,
    *,
    short: bool = False,
) -> argparse.ArgumentParser:
    parser.add_argument(
        "input_file",
        nargs="?",
        type=Path,
        help=(
            "Optional CSV or Parquet history. Supplying a file selects a "
            "single-symbol sweep."
        ),
    )
    universe = parser.add_mutually_exclusive_group()
    universe.add_argument(
        "--symbol",
        default=None,
        help=(
            f"Symbol to sweep. Default with an input file: {DEFAULT_SYMBOL}. "
            "Without a file, omitting both universe options sweeps all symbols."
        ),
    )
    universe.add_argument(
        "--all-symbols",
        action="store_true",
        help="Sweep every distinct symbol in the batch membership database.",
    )
    parser.add_argument("--data-dir", type=Path, default=DEFAULT_DATA_DIR)
    parser.add_argument(
        "--batches-db", type=Path, default=DEFAULT_BATCHES_DB,
        help="Crypto batch membership database for local candle research.",
    )
    parser.add_argument(
        "--window-days",
        type=parse_positive_ints,
        default=WINDOW_DAYS_GRID,
        help="Comma-separated rolling windows. Default: 15,30,50,60,90,100,150,180.",
    )
    parser.add_argument(
        "--target-return-pcts",
        type=parse_positive_floats,
        default=TARGET_RETURN_PCT_GRID,
        help="Comma-separated target returns. Default: 30,50,70,100,150.",
    )
    parser.add_argument(
        "--horizons",
        type=parse_horizons,
        default=DEFAULT_FORWARD_HORIZONS,
        help="Comma-separated forward horizons. Default: 7,15,30,60,90,180.",
    )
    parser.add_argument(
        "--minimum-mean-return-pct",
        type=float,
        default=DEFAULT_MINIMUM_MEAN_RETURN_PCT,
        help="Retain horizons with mean return greater than or equal to this value.",
    )
    parser.add_argument(
        "--minimum-median-return-pct",
        type=float,
        default=DEFAULT_MINIMUM_MEDIAN_RETURN_PCT,
        help="Retain horizons with median return >= this value. Default: 0.",
    )
    parser.add_argument(
        "--minimum-worst-return-pct",
        type=float,
        default=DEFAULT_MINIMUM_WORST_RETURN_PCT,
        help="Retain horizons whose worst return is >= this value. Default: -30.",
    )
    parser.add_argument(
        "--workers",
        type=parse_worker_count,
        default=DEFAULT_WORKERS,
        help=(
            "Worker processes for all-symbol mode; each task handles one symbol. "
            "Default: 20. Use 1 for sequential processing."
        ),
    )
    parser.add_argument("--output", type=Path, default=SHORT_OUTPUT_PATH if short else DEFAULT_OUTPUT_PATH)
    trade_storage = parser.add_mutually_exclusive_group()
    trade_storage.add_argument(
        "--trades-output",
        type=Path,
        default=None,
        help=(
            "DuckDB output for canonical trades. "
            f"Defaults to {SHORT_TRADES_DB_PATH if short else DEFAULT_TRADES_DB_PATH} "
            "in all-symbol mode."
        ),
    )
    trade_storage.add_argument(
        "--no-trades-output",
        action="store_true",
        help="Do not save qualifying trades to DuckDB.",
    )
    return parser


def configure_live_parser(
    parser: argparse.ArgumentParser,
) -> argparse.ArgumentParser:
    parser.add_argument(
        "--shortlist",
        type=Path,
        required=True,
        help=(
            "Immutable PublishedShortlist version JSON. active.json is not "
            "accepted."
        ),
    )
    parser.add_argument(
        "--output",
        type=Path,
        required=True,
        help="Destination for the LiveEvaluationSnapshot JSON.",
    )
    parser.add_argument(
        "--data-dir",
        type=Path,
        default=DEFAULT_DATA_DIR,
        help=(
            "Existing completed-candle database root. Live mode is read-only and "
            "does not download or refresh candles."
        ),
    )
    parser.add_argument(
        "--request-id",
        default=None,
        help=(
            "Optional request ID using letters, numbers, underscore, period, colon, "
            "or hyphen. A unique ID is generated when omitted."
        ),
    )
    return parser


def build_study_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog=f"{SPIKE_PRICE} study",
        description=(
            "Run one spike-price rolling-window configuration for one symbol "
            "or every symbol."
        ),
        epilog=(
            "The study subcommand is explicit. Running the script with no "
            "arguments instead selects sweep --all-symbols."
        ),
    )
    return configure_study_parser(parser)


def build_sweep_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog=f"{SPIKE_PRICE} sweep",
        description=(
            "Sweep rolling-window and target-return grids independently by symbol. "
            "With no symbol and no input file, saved Futures USDT markets are processed."
        ),
        epilog=(
            "Running the script with no arguments is equivalent to this "
            "subcommand in all-symbol mode."
        ),
    )
    return configure_sweep_parser(parser)


def build_live_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog=f"{SPIKE_PRICE} live",
        description=(
            "Evaluate one immutable SpikeScope shortlist against stored completed "
            "UTC daily candles and write a validated indicator snapshot. A first "
            "close strictly above its target confirms immediately, including at "
            "the pending right edge; hit dates are deduplicated and first-event-"
            "wins overlap selection runs independently per forward horizon."
        ),
        epilog=(
            "BUY means today's candidate was selected; NO BUY means no candidate "
            "or overlap suppression; UNAVAILABLE distinguishes missing, stale, and "
            "failed evaluation input. This command performs no candle download, "
            "dashboard pointer lookup, trade execution, or research-artifact update."
        ),
    )
    return configure_live_parser(parser)


def build_parser(*, short: bool = False) -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "With no arguments, run the short-only batch-symbol Futures parameter sweep. "
            "The study command runs a single-configuration short research study."
            if short else
            "With no arguments, run the batch-symbol Futures parameter sweep. "
            "Other commands run spike-price research or live indicator evaluation."
        ),
        epilog=(
            "Default: %(prog)s is equivalent to %(prog)s sweep --all-symbols. "
            "Use '%(prog)s sweep --help' or '%(prog)s study --help' for workflow options."
            if short else
            "Default: %(prog)s is equivalent to %(prog)s sweep --all-symbols. "
            "Use '%(prog)s sweep --help', '%(prog)s study --help', or "
            "'%(prog)s live --help' for workflow options."
        ),
    )
    subparsers = parser.add_subparsers(dest="command", metavar="{sweep,study}" if short else "{sweep,study,live}")
    sweep_parser = subparsers.add_parser(
        "sweep",
        help="Run a parameter-grid sweep (defaults to all symbols).",
        description=(
            "Sweep rolling-window and target-return grids independently by symbol. "
            "With no symbol and no input file, all distinct batch symbols are processed."
        ),
        epilog=(
            "Running the script with no arguments is equivalent to this "
            "subcommand in all-symbol mode."
        ),
    )
    configure_sweep_parser(sweep_parser, short=short)
    study_parser = subparsers.add_parser(
        "study",
        help="Run the original single-configuration event study.",
        description=(
            "Run one spike-price rolling-window configuration for one symbol "
            "or every symbol."
        ),
        epilog=(
            "The study subcommand is explicit. Running the script with no "
            "arguments instead selects sweep --all-symbols."
        ),
    )
    configure_study_parser(study_parser, short=short)
    if short:
        return parser
    live_parser = subparsers.add_parser(
        "live",
        help="Evaluate one immutable published SpikeScope shortlist.",
        description=(
            "Read stored completed UTC daily candles, evaluate only the exact "
            "shortlisted identities, and write a live snapshot directly. A first "
            "close strictly above its target confirms immediately, including at "
            "the pending right edge; hit dates are deduplicated and first-event-"
            "wins overlap selection runs independently per forward horizon."
        ),
        epilog=(
            "BUY means today's candidate was selected; NO BUY means no candidate "
            "or overlap suppression; UNAVAILABLE distinguishes missing, stale, and "
            "failed evaluation input. No candles are downloaded and no research "
            "artifact, shortlist, active pointer, order, or dashboard job is changed."
        ),
    )
    configure_live_parser(live_parser)
    return parser


SPIKE_SET_COLUMNS = {
    "symbol": "Symbol",
    "window_days": "Window (d)",
    "target_return_pct": "Target (%)",
    "forward_days": "Forward (d)",
}


def print_study_individual_sets(
    summaries: Sequence[pd.DataFrame], *, window_days: int, target_return_pct: float
) -> None:
    results = pd.concat(summaries, ignore_index=True) if summaries else pd.DataFrame()
    results = results.assign(window_days=window_days, target_return_pct=target_return_pct).rename(columns={
        "horizon_days": "forward_days",
        "selected_completed_events": "completed_count",
        "average_price_change_pct": "mean_return_pct",
        "median_price_change_pct": "median_return_pct",
    })
    print_top_individual_sets(results, SPIKE_SET_COLUMNS)


def print_top_pooled_sets(groups: Sequence[dict[str, Any]], *, apply_filters: bool = True) -> None:
    ranked = sorted((row for row in groups if row["selected_completed_events"]>0
                     and row["mean_return_pct"] is not None and row["median_return_pct"] is not None
                     and math.isfinite(row["mean_return_pct"]) and math.isfinite(row["median_return_pct"])),
                    key=lambda row: (-row["mean_return_pct"], -row["median_return_pct"], -row["selected_completed_events"],
                                     row["window_days"], row["target_return_pct"], row["forward_days"]))
    print(f"\nAll-market strategy sets generated: {len(groups):,}")
    print(f"Sets with rankable returns: {len(ranked):,}")
    if apply_filters:
        print(f"Sets passing pooled return thresholds: {sum(row['eligible'] for row in groups):,}")
    print("\nTop 10 all-market strategy sets (highest mean completed-event return)")
    if not ranked:
        print("  No strategy sets with completed return statistics.")
        return
    columns = {"window_days": "Window (d)", "target_return_pct": "Target (%)", "forward_days": "Forward (d)",
               "markets_evaluated": "Markets", "selected_completed_events": "Completed", "mean_return_pct": "Mean (%)",
               "median_return_pct": "Median (%)", **({"eligible": "Qualified"} if apply_filters else {})}
    table = pd.DataFrame.from_records(ranked[:10])[list(columns)].rename(columns=columns)
    table.insert(0, "Rank", range(1, len(table)+1))
    print(table.to_string(index=False, formatters={"Target (%)": lambda value: f"{value:g}",
        "Mean (%)": lambda value: f"{value:.3f}", "Median (%)": lambda value: f"{value:.3f}",
        **({"Qualified": lambda value: "Yes" if value else "No"} if apply_filters else {})}))


def run_study_cli(
    args: argparse.Namespace,
    parser: argparse.ArgumentParser,
    *,
    short: bool = False,
) -> int:
    if args.all_symbols and args.input_file is not None:
        parser.error("--all-symbols is only supported with the local DuckDB database")
    symbol = (args.symbol or DEFAULT_SYMBOL).strip().upper()
    if not symbol:
        parser.error("--symbol must not be empty")
    try:
        validate_study_parameters(args.window_days, args.target_return_pct, args.horizons)
    except StudyError as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 1

    data_dir = args.data_dir.expanduser().resolve()
    output_dir = args.output_dir.expanduser().resolve()
    if args.input_file is None:
        try:
            batches_db = args.batches_db.expanduser().resolve()
            symbols = select_research_symbols(batches_db, None if args.all_symbols else symbol)
        except StudyError as exc:
            print(f"Error: {exc}", file=sys.stderr)
            return 1

    if args.all_symbols:
        try:
            connection = open_database_for_read(SOURCE_TIMEFRAME, data_dir=data_dir)
        except Exception as exc:
            print(f"Error: Could not open the 1-day candle database: {exc}", file=sys.stderr)
            return 1

        skipped: list[dict[str, str]] = []
        returns: dict[int, list[float]] = {h: [] for h in args.horizons}
        processed = 0
        discovered = len(symbols)
        print(f"Discovered {discovered:,} batch symbols in {batches_db}.")
        try:
            histories = load_database_histories(connection, symbols)
            for position, current_symbol in enumerate(symbols, start=1):
                print(f"[{position:>4}/{discovered}] {current_symbol}", end=" ")
                try:
                    raw = require_history(histories.pop(current_symbol, None), current_symbol)
                    result = run_symbol_study(
                        raw,
                        current_symbol,
                        window_days=args.window_days,
                        target_return_pct=args.target_return_pct,
                        horizons=args.horizons,
                        output_dir=output_dir / current_symbol.lower(),
                        short=short,
                    )
                except SymbolStudyError as exc:
                    skipped.append(
                        {
                            "symbol": current_symbol,
                            "processing_stage": exc.stage,
                            "error": str(exc),
                        }
                    )
                    print(f"skipped ({exc.stage}: {exc})")
                    continue
                except StudyError as exc:
                    skipped.append(
                        {
                            "symbol": current_symbol,
                            "processing_stage": "load_history",
                            "error": str(exc),
                        }
                    )
                    print(f"skipped (load_history: {exc})")
                    continue

                processed += 1
                for horizon in args.horizons:
                    events = result["selected_events"]
                    returns[horizon].extend(events.loc[events["horizon_days"].eq(horizon), "price_change_pct"].dropna().tolist())
                print(
                    f"processed ({len(result['history']):,} windows, "
                    f"{len(result['qualifying_windows']):,} qualifying)"
                )
        except StudyError as exc:
            print(f"Error: {exc}", file=sys.stderr)
            return 1
        finally:
            connection.close()

        output_dir.mkdir(parents=True, exist_ok=True)
        skipped_path = output_dir / (
            "spike_price_short_all_symbols_skipped.csv" if short else "spike_price_all_symbols_skipped.csv"
        )
        pd.DataFrame.from_records(
            skipped,
            columns=["symbol", "processing_stage", "error"],
        ).to_csv(skipped_path, index=False)
        print("\nALL-SYMBOL SHORT STUDY COMPLETE" if short else "\nALL-SYMBOL STUDY COMPLETE")
        print(f"Discovered: {discovered:,}")
        print(f"Processed:  {processed:,}")
        print(f"Skipped:    {len(skipped):,}")
        print("Failed:     0")
        print(f"Skipped log: {skipped_path}")
        print_top_pooled_sets([{"window_days": args.window_days, "target_return_pct": args.target_return_pct,
            "forward_days": horizon, "markets_evaluated": processed, "selected_completed_events": len(values),
            "mean_return_pct": float(np.mean(values)) if values else None,
            "median_return_pct": float(np.median(values)) if values else None} for horizon, values in returns.items()], apply_filters=False)
        return 0

    try:
        if args.input_file is None:
            raw = load_database_history(symbol, data_dir)
            source = f"local {SOURCE_TIMEFRAME} candle database"
        else:
            input_path = args.input_file.expanduser().resolve()
            raw = read_price_file(input_path)
            source = str(input_path)

        result = run_symbol_study(
            raw,
            symbol,
            window_days=args.window_days,
            target_return_pct=args.target_return_pct,
            horizons=args.horizons,
            output_dir=output_dir,
            short=short,
        )
    except StudyError as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 1

    daily = result["daily_prices"]
    history = result["history"]
    qualifying_windows = result["qualifying_windows"]
    selected_events = result["selected_events"]
    summary = result["summary"]
    assert result["output_paths"] is not None
    (
        history_path,
        qualifying_windows_path,
        events_path,
        summary_path,
    ) = result["output_paths"]

    print("\nROLLING PRICE-DOUBLING SHORT FORWARD-RETURN STUDY" if short else "\nROLLING PRICE-DOUBLING FORWARD-RETURN STUDY")
    print(f"Source:     {source}")
    print(f"Symbol:     {symbol}")
    print(f"History:    {daily['date'].iloc[0].date()} to {daily['date'].iloc[-1].date()} ({len(daily):,} days)")
    print(
        f"Signal:     first close > {args.target_return_pct:g}% above each window's "
        f"start, within {args.window_days} days"
    )
    pending_windows = int(history["trigger_window_status"].eq("pending").sum())
    resolved_windows = len(history) - pending_windows
    print(
        f"Windows:    {len(history):,} evaluated, {resolved_windows:,} resolved, "
        f"{pending_windows:,} pending; {len(qualifying_windows):,} first hits"
    )
    print(
        f"Hit dates:  {qualifying_windows['target_hit_date'].nunique():,} unique; "
        f"{len(selected_events):,} selected event/horizon pairs"
    )
    # print_terminal_event_table(selected_events)
    print("\nFORWARD RETURN FROM INITIAL TARGET-HIT CLOSE")
    if selected_events.empty:
        print("No qualifying events were found.")
    else:
        for row in summary.itertuples(index=False):
            print(
                f"{row.horizon_days:>3}d: selected="
                f"{row.selected_non_overlapping_events:>2}, "
                f"overlap skipped={row.overlap_suppressed_hits:>2}  "
                f"mean={_format_stat(row.average_price_change_pct, '%')}  "
                f"median={_format_stat(row.median_price_change_pct, '%')}  "
                f"positive={_format_stat(row.positive_return_pct, '%')}"
            )
    print(f"\nWindow history:       {history_path}")
    print(f"Qualifying windows:   {qualifying_windows_path}")
    print(f"Non-overlap events:   {events_path}")
    print(f"Non-overlap summary:  {summary_path}")
    print_study_individual_sets([summary], window_days=args.window_days, target_return_pct=args.target_return_pct)
    return 0


def run_sweep_cli(
    args: argparse.Namespace,
    parser: argparse.ArgumentParser,
    *,
    short: bool = False,
) -> int:
    if args.all_symbols and args.input_file is not None:
        parser.error("--all-symbols is only supported with the local DuckDB database")
    symbol = (args.symbol or DEFAULT_SYMBOL).strip().upper()
    if not symbol:
        parser.error("--symbol must not be empty")
    if not math.isfinite(args.minimum_mean_return_pct):
        parser.error("--minimum-mean-return-pct must be finite")
    if not math.isfinite(args.minimum_median_return_pct):
        parser.error("--minimum-median-return-pct must be finite")
    if not math.isfinite(args.minimum_worst_return_pct):
        parser.error("--minimum-worst-return-pct must be finite")

    trades_output_path: Path | None = None
    if not args.no_trades_output:
        if args.trades_output is not None:
            trades_output_path = args.trades_output.expanduser().resolve()
        elif args.all_symbols:
            trades_output_path = (SHORT_TRADES_DB_PATH if short else DEFAULT_TRADES_DB_PATH).resolve()
    if (
        trades_output_path is not None
        and trades_output_path.suffix.lower() not in {".duckdb", ".db"}
    ):
        parser.error("--trades-output must use a .duckdb or .db extension")

    data_dir = args.data_dir.expanduser().resolve()
    source = f"local {SOURCE_TIMEFRAME} candle database: {data_dir}"
    connection = None
    trade_store: QualifyingTradeStore | None = None
    try:
        if args.input_file is not None:
            input_path = args.input_file.expanduser().resolve()
            source = str(input_path)
            symbols = [symbol]
            raw_input = read_price_file(input_path)
        else:
            batches_db = args.batches_db.expanduser().resolve()
            symbols = select_research_symbols(batches_db, None if args.all_symbols else symbol)
            connection = open_database_for_read(
                SOURCE_TIMEFRAME,
                data_dir=data_dir,
            )
            raw_input = None

        symbols = sorted(symbols)
        source_histories = load_database_histories(connection, symbols) if raw_input is None else {}
        if connection is not None:
            connection.close()
            connection = None
        if trades_output_path is not None or args.all_symbols:
            trade_store = QualifyingTradeStore(trades_output_path, pooled=args.all_symbols)
        histories: list[dict[str, Any]] = []
        qualifying: list[dict[str, Any]] = []
        skipped_symbols: list[dict[str, Any]] = []
        skipped_parameters: list[dict[str, Any]] = []
        permutations_evaluated = 0
        discovered = len(symbols)
        print(f"Sweeping {discovered:,} symbol(s){' (short-only)' if short else ''}.")

        parallel = args.all_symbols and args.workers > 1 and discovered > 1
        if parallel:
            worker_count = min(args.workers, discovered)
            print(f"Worker processes: {worker_count:,} (one symbol per task).")
            task_common = {
                "window_days_grid": tuple(args.window_days),
                "target_return_pct_grid": tuple(args.target_return_pcts),
                "horizons": tuple(args.horizons),
                "minimum_mean_return_pct": args.minimum_mean_return_pct,
                "minimum_median_return_pct": args.minimum_median_return_pct,
                "minimum_worst_return_pct": args.minimum_worst_return_pct,
                "collect_trades": trades_output_path is not None,
                "pool_markets": args.all_symbols,
                "short": short,
            }
            tasks = [
                {**task_common, "symbol": current_symbol, "raw": source_histories.pop(current_symbol, None)}
                for current_symbol in symbols
            ]
            with ProcessPoolExecutor(
                max_workers=worker_count,
                mp_context=get_context("spawn"),
            ) as executor:
                results = executor.map(process_symbol_worker, tasks, chunksize=1)
                for position, result in enumerate(results, start=1):
                    current_symbol = str(result["symbol"])
                    print(f"\n[{position:>4}/{discovered}] {current_symbol}")
                    skipped_symbol = result["skipped_symbol"]
                    if skipped_symbol is not None:
                        skipped_symbols.append(skipped_symbol)
                        print(
                            f"skipped ({skipped_symbol['processing_stage']}: "
                            f"{skipped_symbol['error']})"
                        )
                        continue

                    histories.append(result["history"])
                    symbol_qualifying = result["qualifying"]
                    symbol_skipped_parameters = result["skipped_parameters"]
                    symbol_trade_records = result["trade_records"]
                    symbol_evaluated = int(result["evaluated"])
                    qualifying.extend(symbol_qualifying)
                    skipped_parameters.extend(symbol_skipped_parameters)
                    permutations_evaluated += symbol_evaluated
                    if trade_store is not None:
                        trade_store.append(symbol_trade_records if trades_output_path is not None else result["pooled_samples"])
                        if args.all_symbols:
                            trade_store.append_results(result["pooled_results"])
                    print(
                        f"evaluated={symbol_evaluated:,}, "
                        f"parameter skips={len(symbol_skipped_parameters):,}, "
                        f"qualifying rows={len(symbol_qualifying):,}, "
                        f"trades={len(symbol_trade_records):,}"
                    )
        else:
            if args.all_symbols:
                print("Worker processes: 1 (sequential fallback).")
            for position, current_symbol in enumerate(symbols, start=1):
                print(f"\n[{position:>4}/{discovered}] {current_symbol}")
                try:
                    raw = (
                        raw_input
                        if raw_input is not None
                        else require_history(source_histories.pop(current_symbol, None), current_symbol)
                    )
                except StudyError as exc:
                    if not args.all_symbols:
                        raise
                    skipped_symbols.append(
                        {
                            "symbol": current_symbol,
                            "processing_stage": "load_history",
                            "error": str(exc),
                        }
                    )
                    print(f"skipped (load_history: {exc})")
                    continue

                try:
                    daily_prices = prepare_daily_prices(raw, current_symbol, short=short)
                except StudyError as exc:
                    if not args.all_symbols:
                        raise
                    skipped_symbols.append(
                        {
                            "symbol": current_symbol,
                            "processing_stage": "prepare_daily_prices",
                            "error": str(exc),
                        }
                    )
                    print(f"skipped (prepare_daily_prices: {exc})")
                    continue

                histories.append(symbol_history_record(current_symbol, daily_prices))
                symbol_trade_records: list[dict[str, Any]] | None = (
                    [] if trades_output_path is not None else None
                )
                pooled_results = [] if args.all_symbols else None
                pooled_samples = [] if args.all_symbols and trades_output_path is None else None
                symbol_qualifying, symbol_evaluated = run_sweep(
                    daily_prices,
                    symbol=current_symbol,
                    window_days_grid=args.window_days,
                    target_return_pct_grid=args.target_return_pcts,
                    horizons=args.horizons,
                    minimum_mean_return_pct=args.minimum_mean_return_pct,
                    minimum_median_return_pct=args.minimum_median_return_pct,
                    minimum_worst_return_pct=args.minimum_worst_return_pct,
                    skipped_parameter_combinations=skipped_parameters,
                    qualifying_trade_records=symbol_trade_records,
                    pooled_results=pooled_results,
                    pooled_samples=pooled_samples,
                    show_progress=not args.all_symbols,
                    short=short,
                )
                if trade_store is not None:
                    trade_store.append(symbol_trade_records if symbol_trade_records is not None else pooled_samples or [])
                    if pooled_results is not None:
                        trade_store.append_results(pooled_results)
                qualifying.extend(symbol_qualifying)
                permutations_evaluated += symbol_evaluated
                if args.all_symbols:
                    symbol_skips = sum(
                        row["symbol"] == current_symbol
                        for row in skipped_parameters
                    )
                    print(
                        f"evaluated={symbol_evaluated:,}, "
                        f"parameter skips={symbol_skips:,}, "
                        f"qualifying rows={len(symbol_qualifying):,}, "
                        f"trades={len(symbol_trade_records or []):,}"
                    )

        universe = {
            "mode": "all_batch_symbols" if args.all_symbols else "single_symbol",
            "timeframe": SOURCE_TIMEFRAME,
            "symbols_discovered": int(discovered),
            "symbols_processed": int(len(histories)),
            "symbols_skipped": int(len(skipped_symbols)),
            "symbols_failed": 0,
        }
        if args.input_file is None:
            universe["batches_db_path"] = str(batches_db)
        payload = build_payload(
            source=source,
            universe=universe,
            symbol_histories=histories,
            window_days_grid=args.window_days,
            target_return_pct_grid=args.target_return_pcts,
            horizons=args.horizons,
            minimum_mean_return_pct=args.minimum_mean_return_pct,
            minimum_median_return_pct=args.minimum_median_return_pct,
            minimum_worst_return_pct=args.minimum_worst_return_pct,
            qualifying_parameters=qualifying,
            symbol_parameter_permutations_evaluated=permutations_evaluated,
            skipped_symbols=skipped_symbols,
            skipped_parameter_combinations=skipped_parameters,
            short=short,
        )
        output_path = args.output.expanduser().resolve()
        if args.all_symbols:
            payload["parameter_grid"]["grouping_scope"] = "all_markets"
            payload["filter"]["scope"] = "all_markets"
            payload["schema_version"] = 4
            payload["symbol_evidence_note"] = "Legacy qualifying_parameters retains symbol-filtered dashboard evidence; market_group_results is the pooled strategy grid."
        if trade_store is not None:
            trade_store.finalize(payload)
        write_json(payload, output_path)
    except (StudyError, SweepError, OSError, duckdb.Error, ValueError) as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 1
    finally:
        if connection is not None:
            connection.close()
        if trade_store is not None:
            trade_store.abort()

    print("\nSPIKE-PRICE SHORT SWEEP COMPLETE" if short else "\nSPIKE-PRICE SWEEP COMPLETE")
    print(f"Symbols discovered:                  {universe['symbols_discovered']:,}")
    print(f"Symbols processed:                   {universe['symbols_processed']:,}")
    print(f"Symbols skipped:                     {universe['symbols_skipped']:,}")
    print(f"Symbols failed:                      {universe['symbols_failed']:,}")
    print(f"Symbol/parameter permutations:       {permutations_evaluated:,}")
    print(
        "Qualifying symbol/parameter sets:   "
        f"{payload['qualifying_symbol_parameter_set_count']:,}"
    )
    print(
        "Qualifying parameter/forward rows:  "
        f"{payload['qualifying_parameter_result_count']:,}"
    )
    print(f"JSON: {output_path}")
    if trade_store is not None and trades_output_path is not None:
        print(f"{'Selected trades (before group filter)' if args.all_symbols else 'Qualifying trades'}: {trade_store.row_count:,}")
        print(f"Trades DuckDB: {trades_output_path}")
    if args.all_symbols:
        print("Pooled returns are trade observations, not compounded portfolio returns; qualification uses pooled mean, median and worst returns.")
        print_top_pooled_sets(payload["market_group_results"])
    else:
        print("Individual rankings include only sets passing the configured return thresholds.")
        print_top_individual_sets(
            pd.DataFrame.from_records(qualifying).rename(columns={"selected_completed_events": "completed_count"}),
            SPIKE_SET_COLUMNS, generated_count=permutations_evaluated * len(args.horizons),
        )
    return 0


def run_live_cli(
    args: argparse.Namespace,
    parser: argparse.ArgumentParser,
) -> int:
    shortlist_path = args.shortlist.expanduser().resolve()
    output_path = args.output.expanduser().resolve()
    if output_path.suffix.lower() != ".json":
        parser.error("--output must use a .json extension")
    if output_path == shortlist_path:
        parser.error("--output must not replace the immutable shortlist manifest")
    if output_path == DEFAULT_OUTPUT_PATH.resolve():
        parser.error("--output must be separate from the research sweep JSON artifact")
    if output_path.name.lower() == "active.json":
        parser.error("--output must not replace a shortlist active.json pointer")

    try:
        shortlist = load_published_shortlist(shortlist_path)
        snapshot = evaluate_live_shortlist(
            shortlist,
            data_dir=args.data_dir.expanduser().resolve(),
            request_id=args.request_id,
        )
        destination = write_live_snapshot(snapshot, output_path)
    except (LiveModeError, ValidationError, OSError, ValueError) as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 1

    buy_count = snapshot.triggered_parameter_count
    no_buy_count = sum(result.state == "NO BUY" for result in snapshot.results)
    unavailable_count = sum(
        result.state == "UNAVAILABLE" for result in snapshot.results
    )
    expected_candle = latest_completed_utc_daily_candle(snapshot.calculated_at)
    print("\nSPIKESCOPE LIVE EVALUATION COMPLETE")
    print(f"Shortlist version:       {shortlist.shortlist_version}")
    print(f"Expected completed day:  {expected_candle.isoformat()}")
    print(f"Evaluated parameters:    {len(snapshot.results):,}")
    print(f"BUY parameters:          {buy_count:,}")
    print(f"Triggered markets:       {snapshot.triggered_market_count:,}")
    print(f"NO BUY parameters:       {no_buy_count:,}")
    print(f"Unavailable parameters:  {unavailable_count:,}")
    print(f"Snapshot:                 {destination}")
    return 0


def main(argv: Sequence[str] | None = None, *, short: bool = False) -> int:
    """Dispatch to the default sweep or an explicit workflow subcommand."""
    configure_output_encoding()
    effective_argv = list(sys.argv[1:] if argv is None else argv)
    if not effective_argv:
        effective_argv = ["sweep"]

    parser = build_parser(short=short)
    args = parser.parse_args(effective_argv)
    if args.command == "sweep":
        if args.input_file is None and args.symbol is None and not args.all_symbols:
            args.all_symbols = True
        return run_sweep_cli(args, parser, short=short)
    if args.command == "study":
        return run_study_cli(args, parser, short=short)
    if args.command == "live" and not short:
        return run_live_cli(args, parser)

    parser.error("choose 'sweep' or 'study'" if short else "choose 'sweep', 'study', or 'live'")
    return 2
