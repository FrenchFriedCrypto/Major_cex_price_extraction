#!/usr/bin/env python3
"""Measure active batch constituents' forward returns after BTCUSDT ATR/ADX events.

The condition is measured on a completed BTCUSDT candle. Direction compares the
trigger day's close with the open DIRECTION_LOOKBACK_DAYS calendar days earlier.
A bullish BTC trigger simulates a long and a bearish BTC trigger a short in
every constituent of the batch whose inclusive real_start_date/real_end_date
contains the trigger date.
Each parameter set and horizon schedules BTC events once, earliest first; a new
event may begin at the preceding event's exit close. Each constituent uses its
own close on the trigger day and exactly H days later, even beyond the batch end.
Missing entry or exit prices leave events incomplete. BTC ATR% is ranked against
its preceding ATR% values for the same ATR period.

Run all configured parameter combinations:
    python "regime research/hades/07_spike_atr.py"

By default, read completed daily candles directly from
Strategies/data/duckdb/klines_1d.duckdb for BTCUSDT and the distinct batch members.
The date_batches and batch_top_symbols tables determine membership on the trigger
date, not the exit date. Full candle histories are retained for warmup and exits.
Use --symbols BTCUSDT,ETHUSDT to restrict measured members (BTCUSDT is always
loaded as a reference). A CSV/Parquet override must contain dated BTCUSDT and
constituent candles; the batch database is still required.
The default crypto batches.db and daily candle store are independent of
main.py:DATA_SOURCE. --batches-db and --data-dir accept alternate crypto inputs.

Each run writes one timestamped CSV row per parameter combination, market and
horizon with mean and median gains of completed events, ranked by mean gain.
The final terminal preview also ranks the top individual market/parameter/horizon
sets across all horizons, excluding pooled ALL rows and respecting the minimum
completed-event requirement.
Settings can be edited below or overridden with command-line arguments. Run
with ``--help`` to see every override.
"""

from __future__ import annotations

import argparse
import math
import sqlite3
import sys
from collections import defaultdict
from contextlib import closing
from dataclasses import dataclass
from datetime import date, datetime, timezone
from itertools import product
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd


PROJECT_ROOT = Path(__file__).resolve().parents[1]
# Shared modules live at the repository root, above the research directory.
if str(PROJECT_ROOT.parent) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT.parent))
if str(Path(__file__).resolve().parent) not in sys.path:
    sys.path.insert(0, str(Path(__file__).resolve().parent))

import lib_candle  # noqa: E402
from source_profile import resolve_profile  # noqa: E402
from core.parameter_preview import print_top_individual_sets  # noqa: E402

# =============================================================================
# EDITABLE SETTINGS
# =============================================================================

# None uses the daily DuckDB store and the distinct symbol union in batches.db.
# Set INPUT_FILE to a CSV/Parquet path to override the database source.
INPUT_FILE: Path | None = None
DATA_DIR = PROJECT_ROOT / ".." /"Strategies" / "data"
RESEARCH_PROFILE = resolve_profile("crypto")
BATCHES_DB = RESEARCH_PROFILE.batch_db
SYMBOLS: tuple[str, ...] = ()  # Empty means every historically active batch member.
TRIGGER_SYMBOL = "BTCUSDT"
TIMEFRAME = "1d"

# Rank ATR as a percentage of the candle's close against the preceding ATR%
# values for BTCUSDT, independently for each ATR period. The top 20% means a
# percentile rank of at least 80; ties at the cutoff qualify.
# Test each lookback (in preceding ATR% observations) in the parameter grid.
ATR_PERCENTILE_LOOKBACK = (30, 50, 100)

# Every combination of the following parameter values is tested at each horizon.
ATR_PERIODS = (7, 21)
ATR_TOP_PCTS = (5.0, 3.0, 1.0)
ADX_PERIODS = (14, 21)
ADX_HIGH_MINS = (25.0, 30.0, 35.0, 40.0)

# Compare today's BTC close with its open this many calendar days ago.
# Set to 0 for the original same-day open/close direction.
DIRECTION_LOOKBACK_DAYS = 3
# Exclude moves within this percentage of the lookback open (0.0 = unchanged).
DOJI_MAX_BODY_PCTS = (0.0,)
HORIZONS = (30, 60,90)

# Results below this number of completed events remain in the CSV but are marked as not ready
# for review and are excluded from the ranked terminal preview.
MINIMUM_REVIEW_SETUPS = 15
TOP_RESULTS_TO_PRINT = 10
MAX_COMBINATIONS = 50_000

OUTPUT_DIR = PROJECT_ROOT / "output"


COLUMN_ALIASES = {
    "time": (
        "time",
        "timestamp",
        "datetime",
        "date",
        "open_time",
        "opentime",
        "bar_time",
    ),
    "open": ("open", "o"),
    "high": ("high", "h"),
    "low": ("low", "l"),
    "close": ("close", "c", "adj_close", "adjusted_close", "last"),
    "symbol": ("symbol", "market", "ticker", "instrument", "pair"),
}


class StudyError(ValueError):
    """An input or configuration error that can be shown directly to a user."""


@dataclass(frozen=True)
class StudyConfig:
    input_file: Path | None = INPUT_FILE
    data_dir: Path = DATA_DIR
    batches_db: Path = BATCHES_DB
    symbols: tuple[str, ...] = SYMBOLS
    atr_percentile_lookback: tuple[int, ...] = ATR_PERCENTILE_LOOKBACK
    atr_periods: tuple[int, ...] = ATR_PERIODS
    atr_top_pcts: tuple[float, ...] = ATR_TOP_PCTS
    adx_periods: tuple[int, ...] = ADX_PERIODS
    adx_high_mins: tuple[float, ...] = ADX_HIGH_MINS
    doji_max_body_pcts: tuple[float, ...] = DOJI_MAX_BODY_PCTS
    horizons: tuple[int, ...] = HORIZONS
    minimum_review_setups: int = MINIMUM_REVIEW_SETUPS
    top_results_to_print: int = TOP_RESULTS_TO_PRINT
    max_combinations: int = MAX_COMBINATIONS
    output_dir: Path = OUTPUT_DIR
    direction_lookback_days: int = DIRECTION_LOOKBACK_DAYS

    @property
    def source_path(self) -> Path:
        if self.input_file is not None:
            return self.input_file
        return lib_candle.db_path_for_interval(TIMEFRAME, data_dir=self.data_dir)


@dataclass(frozen=True)
class ParameterSet:
    """One combination of the configured parameter values."""

    atr_period: int
    atr_percentile_lookback: int
    atr_top_pct: float
    adx_period: int
    adx_high_min: float
    doji_max_body_pct: float
    direction_lookback_days: int = DIRECTION_LOOKBACK_DAYS


@dataclass(frozen=True)
class BatchPeriod:
    """Static historical membership for an inclusive real-date interval."""

    batch_id: int
    start: date
    end: date
    symbols: tuple[str, ...]


@dataclass(frozen=True)
class SymbolHistory:
    """Membership and unadjusted returns aligned to the BTC event timeline."""

    market: str
    bars: int
    member_mask: np.ndarray
    forward_returns: dict[int, np.ndarray]
    data_start: str
    data_end: str


@dataclass(frozen=True)
class EventContext:
    btc_frame: pd.DataFrame
    btc_times: np.ndarray
    exit_times: dict[int, np.ndarray]
    active_batch: np.ndarray
    histories: tuple[SymbolHistory, ...]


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


def validate_config(config: StudyConfig) -> None:
    if config.input_file is not None and config.symbols:
        raise StudyError("--symbols applies to DuckDB input; omit it when using a CSV/Parquet file.")
    if (
        isinstance(config.direction_lookback_days, bool)
        or not isinstance(config.direction_lookback_days, (int, np.integer))
        or not 0 <= config.direction_lookback_days <= pd.Timedelta.max.days
    ):
        raise StudyError("DIRECTION_LOOKBACK_DAYS must be a non-negative integer day count "
                         f"up to {pd.Timedelta.max.days}.")
    if not config.atr_percentile_lookback or any(
        isinstance(value, bool)
        or not isinstance(value, (int, np.integer))
        or value < 1
        for value in config.atr_percentile_lookback
    ):
        raise StudyError("ATR_PERCENTILE_LOOKBACK must contain positive integers.")
    if config.minimum_review_setups < 1:
        raise StudyError("Minimum completed events for review must be at least 1.")
    if config.top_results_to_print < 1:
        raise StudyError("Top results to print must be at least 1.")
    if config.max_combinations < 1:
        raise StudyError("Maximum combinations must be at least 1.")

    integer_ranges = {
        "ATR_PERIODS": config.atr_periods,
        "ADX_PERIODS": config.adx_periods,
    }
    numeric_ranges = {
        "ADX_HIGH_MINS": config.adx_high_mins,
        "DOJI_MAX_BODY_PCTS": config.doji_max_body_pcts,
    }
    for name, values in integer_ranges.items():
        if not values:
            raise StudyError(f"{name} cannot be empty.")
        if any(
            isinstance(value, bool) or not math.isfinite(value) or int(value) != value or value <= 1
            for value in values
        ):
            raise StudyError(f"Every value in {name} must be an integer greater than 1.")
    for name, values in numeric_ranges.items():
        if not values:
            raise StudyError(f"{name} cannot be empty.")
        if any(not math.isfinite(float(value)) or float(value) < 0 for value in values):
            raise StudyError(f"Every value in {name} must be finite and 0 or greater.")

    if not config.atr_top_pcts or any(
        not math.isfinite(value) or not 0 < value <= 100
        for value in config.atr_top_pcts
    ):
        raise StudyError("ATR_TOP_PCTS must contain percentages greater than 0 and at most 100.")

    if not config.horizons or any(
        isinstance(value, bool) or not isinstance(value, (int, np.integer))
        or not 1 <= value <= pd.Timedelta.max.days
        for value in config.horizons
    ):
        raise StudyError(f"HORIZONS must contain positive integer day counts up to {pd.Timedelta.max.days}.")

    combination_count = grid_combination_count(config)
    if combination_count > config.max_combinations:
        raise StudyError(
            f"The parameter sweep contains {combination_count:,} combinations, above the "
            f"safety limit of {config.max_combinations:,}. Reduce the configured "
            "ranges or increase MAX_COMBINATIONS deliberately."
        )


def unique_values(values: tuple[Any, ...]) -> tuple[Any, ...]:
    """Remove duplicate grid entries while preserving their configured order."""
    return tuple(dict.fromkeys(values))


def normalized_grid_values(config: StudyConfig) -> tuple[tuple[Any, ...], ...]:
    return (
        unique_values(config.atr_periods),
        unique_values(config.atr_percentile_lookback),
        unique_values(config.atr_top_pcts),
        unique_values(config.adx_periods),
        unique_values(config.adx_high_mins),
        unique_values(config.doji_max_body_pcts),
    )


def grid_combination_count(config: StudyConfig) -> int:
    count = 1
    for values in normalized_grid_values(config):
        count *= len(values)
    return count


def build_parameter_grid(config: StudyConfig) -> list[tuple[str, ParameterSet]]:
    """Return deterministic IDs and every unique Cartesian parameter permutation."""
    combinations = product(*normalized_grid_values(config))
    return [
        (
            f"P{index:05d}",
            ParameterSet(
                atr_period=int(atr_period),
                atr_percentile_lookback=int(atr_percentile_lookback),
                atr_top_pct=float(atr_top_pct),
                adx_period=int(adx_period),
                adx_high_min=float(adx_minimum),
                doji_max_body_pct=float(doji_limit),
                direction_lookback_days=int(config.direction_lookback_days),
            ),
        )
        for index, (atr_period, atr_percentile_lookback, atr_top_pct, adx_period, adx_minimum, doji_limit) in enumerate(
            combinations,
            start=1,
        )
    ]


def load_batch_periods(path: Path) -> tuple[BatchPeriod, ...]:
    """Read and validate each real-date interval and its historical membership."""
    path = RESEARCH_PROFILE.require_batch_database(path)
    if not path.is_file():
        raise StudyError(f"Batch database not found: {path}")
    try:
        with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as connection:
            connection.execute("BEGIN")  # Read dates and membership from one consistent snapshot.
            dates = connection.execute(
                "SELECT batch_id, real_start_date, real_end_date FROM date_batches "
                "ORDER BY real_start_date, batch_id"
            ).fetchall()
            members = connection.execute(
                "SELECT DISTINCT batch_id, symbol FROM batch_top_symbols"
            ).fetchall()
        intervals = {batch_id: (date.fromisoformat(start), date.fromisoformat(end))
                     for batch_id, start, end in dates}
        membership: dict[int, set[str]] = defaultdict(set)
        for batch_id, symbol in members:
            if batch_id not in intervals:
                raise StudyError(f"Batch member refers to unknown batch ID {batch_id}.")
            membership[batch_id].add(lib_candle.normalize_symbol(symbol))
    except (sqlite3.Error, TypeError, ValueError) as error:
        raise StudyError(f"Could not read dated batch membership from {path}: {error}") from error
    if not intervals:
        raise StudyError(f"No date_batches in {path}")
    periods = []
    for batch_id, (start, end) in sorted(intervals.items(), key=lambda item: item[1][0]):
        if start > end:
            raise StudyError(f"Invalid real date range for batch {batch_id}: {start} to {end}.")
        if periods and start <= periods[-1].end:
            raise StudyError(f"Overlapping real date ranges for batches {periods[-1].batch_id} and {batch_id}.")
        if not membership[batch_id]:
            raise StudyError(f"No symbols in batch {batch_id}.")
        periods.append(BatchPeriod(batch_id, start, end, tuple(sorted(membership[batch_id]))))
    return tuple(periods)


def select_batch_symbols(periods: tuple[BatchPeriod, ...], requested: tuple[str, ...]) -> tuple[str, ...]:
    """Select the measured universe without changing BTC's event calendar."""
    universe = {symbol for period in periods for symbol in period.symbols}
    if requested:
        try:
            selected = {lib_candle.normalize_symbol(symbol) for symbol in requested}
        except ValueError as error:
            raise StudyError(str(error)) from error
        outside_batches = sorted(selected - universe)
        if outside_batches:
            raise StudyError("Requested symbols outside batches.db: " + ", ".join(outside_batches))
        universe = selected
    return tuple(sorted(universe))


def read_daily_price_history(config: StudyConfig, measured_symbols: tuple[str, ...]) -> pd.DataFrame:
    """Load completed daily OHLC for BTC and measured batch members."""
    symbols = sorted(set(measured_symbols) | {TRIGGER_SYMBOL})

    placeholders = ", ".join("?" for _ in symbols)
    # Stored timestamps are timezone-naive UTC. Capture one cutoff for the run.
    cutoff = datetime.now(timezone.utc).replace(tzinfo=None)
    try:
        candle_connection = lib_candle.open_database_for_read(TIMEFRAME, data_dir=config.data_dir)
        with closing(candle_connection) as connection:
            raw = connection.execute(
                f"""
                SELECT symbol, open_time AS time, open, high, low, close
                FROM candles
                WHERE symbol IN ({placeholders}) AND close_time < ?
                ORDER BY symbol, open_time
                """,
                [*symbols, cutoff],
            ).fetchdf()
    except (OSError, lib_candle.CandleStoreError, lib_candle.duckdb.Error) as error:
        raise StudyError(f"Could not read daily candles from {config.source_path}: {error}") from error

    available = set(raw["symbol"])
    if raw.empty:
        raise StudyError("No completed daily candles are available for the selected batch symbols.")
    print(f"Batch symbols:       {len(measured_symbols):,} selected from {config.batches_db}")
    print(f"Daily data loaded:   {len(raw):,} candles across {len(available):,} symbols")
    return raw


def read_price_history(config: StudyConfig, measured_symbols: tuple[str, ...]) -> pd.DataFrame:
    if config.input_file is not None:
        return read_input_file(config.input_file)
    return read_daily_price_history(config, measured_symbols)


def read_input_file(path: Path) -> pd.DataFrame:
    if not path.exists():
        raise StudyError(
            f"Input file not found: {path}\n"
            "Edit INPUT_FILE near the top of the script or pass a file path on the command line."
        )

    lower_name = path.name.lower()
    try:
        if lower_name.endswith((".csv", ".csv.gz", ".txt")):
            return pd.read_csv(path)
        if lower_name.endswith((".parquet", ".pq")):
            return pd.read_parquet(path)
    except Exception as error:
        raise StudyError(f"Could not read {path}: {error}") from error

    raise StudyError("Input must be a .csv, .csv.gz, .txt, .parquet, or .pq file.")


def prepare_price_history(raw: pd.DataFrame) -> tuple[pd.DataFrame, bool]:
    if raw.empty:
        raise StudyError("The input has no rows.")

    source_columns = {name: find_column(raw, name) for name in COLUMN_ALIASES}
    missing = [name for name in ("open", "high", "low", "close") if source_columns[name] is None]
    if missing:
        raise StudyError(
            "Missing required column(s): "
            + ", ".join(missing)
            + ". Column matching is case-insensitive."
        )

    rename_map = {
        source: canonical
        for canonical, source in source_columns.items()
        if source is not None
    }
    frame = raw.rename(columns=rename_map)[list(rename_map.values())].copy()

    for column in ("open", "high", "low", "close"):
        frame[column] = pd.to_numeric(frame[column], errors="coerce")
    bad_price_rows = ~np.isfinite(frame[["open", "high", "low", "close"]]).all(axis=1)
    if bad_price_rows.any():
        raise StudyError(
            f"Found {int(bad_price_rows.sum()):,} row(s) with missing, non-numeric or non-finite OHLC values."
        )
    if (frame[["open", "high", "low", "close"]] <= 0).any(axis=None):
        raise StudyError("OHLC prices must all be greater than zero.")
    invalid_range = (
        (frame["high"] < frame[["open", "close", "low"]].max(axis=1))
        | (frame["low"] > frame[["open", "close", "high"]].min(axis=1))
    )
    if invalid_range.any():
        raise StudyError(
            f"Found {int(invalid_range.sum()):,} row(s) where high/low do not contain open and close."
        )

    has_timestamp = "time" in frame.columns
    if has_timestamp:
        frame["time"] = pd.to_datetime(frame["time"], errors="coerce", utc=True)
        if frame["time"].isna().any():
            raise StudyError(
                f"Found {int(frame['time'].isna().sum()):,} invalid timestamp value(s)."
            )
    else:
        frame["time"] = np.arange(len(frame), dtype="int64")

    if "symbol" in frame.columns:
        if frame["symbol"].isna().any():
            raise StudyError("The symbol column contains missing values.")
        try:
            frame["symbol"] = frame["symbol"].map(lib_candle.normalize_symbol)
        except ValueError as error:
            raise StudyError(str(error)) from error
    else:
        frame["symbol"] = "ALL"

    duplicate = frame.duplicated(["symbol", "time"], keep=False)
    if has_timestamp and duplicate.any():
        raise StudyError(
            f"Found {int(duplicate.sum()):,} row(s) with duplicate symbol/timestamp pairs."
        )

    frame = frame.sort_values(["symbol", "time"], kind="stable").reset_index(drop=True)
    return frame, has_timestamp


def true_range(frame: pd.DataFrame) -> pd.Series:
    previous_close = frame["close"].shift(1)
    return pd.concat(
        [
            frame["high"] - frame["low"],
            (frame["high"] - previous_close).abs(),
            (frame["low"] - previous_close).abs(),
        ],
        axis=1,
    ).max(axis=1)


def atr_percentile_rank(atr_pct: pd.Series, lookback: int) -> pd.Series:
    """Percentage of the preceding lookback ATR% values <= the current ATR%."""
    # Rolling rank includes the current observation. Subtract its own rank
    # contribution so only the preceding lookback observations form the reference.
    # The maximum rank includes ties; a complete historical window is required.
    rank = atr_pct.rolling(lookback + 1, min_periods=lookback + 1).rank(method="max")
    return (rank - 1.0) * 100.0 / lookback


def calculate_indicators(frame: pd.DataFrame, config: ParameterSet) -> pd.DataFrame:
    """Add causal Wilder-style ATR and ADX columns to one symbol's history."""
    result = frame.copy()
    atr = true_range(result).ewm(
        alpha=1 / config.atr_period,
        adjust=False,
        min_periods=config.atr_period,
    ).mean()

    up_move = result["high"].diff()
    down_move = -result["low"].diff()
    plus_dm = pd.Series(
        np.where((up_move > down_move) & (up_move > 0), up_move, 0.0),
        index=result.index,
    )
    minus_dm = pd.Series(
        np.where((down_move > up_move) & (down_move > 0), down_move, 0.0),
        index=result.index,
    )
    plus_dm_smoothed = plus_dm.ewm(
        alpha=1 / config.adx_period,
        adjust=False,
        min_periods=config.adx_period,
    ).mean()
    minus_dm_smoothed = minus_dm.ewm(
        alpha=1 / config.adx_period,
        adjust=False,
        min_periods=config.adx_period,
    ).mean()

    adx_atr = true_range(result).ewm(
        alpha=1 / config.adx_period,
        adjust=False,
        min_periods=config.adx_period,
    ).mean()
    plus_di = 100.0 * plus_dm_smoothed / adx_atr.replace(0, np.nan)
    minus_di = 100.0 * minus_dm_smoothed / adx_atr.replace(0, np.nan)
    dx = 100.0 * (plus_di - minus_di).abs() / (plus_di + minus_di).replace(0, np.nan)

    result["atr"] = atr.replace([np.inf, -np.inf], np.nan)
    result["atr_pct"] = 100.0 * result["atr"] / result["close"]
    result["atr_percentile_rank"] = atr_percentile_rank(
        result["atr_pct"], config.atr_percentile_lookback
    )
    result["adx"] = dx.ewm(
        alpha=1 / config.adx_period,
        adjust=False,
        min_periods=config.adx_period,
    ).mean().replace([np.inf, -np.inf], np.nan)
    return result


def label_event_directions(frame: pd.DataFrame, config: ParameterSet) -> pd.DataFrame:
    """Compare today's close with the lookback day's open, without looking ahead."""
    result = frame.copy()
    if config.direction_lookback_days == 0:
        reference_open = result["open"]
    else:
        # Exact dates only: a missing historical candle cannot shift the lookback.
        reference_times = result["time"] - pd.Timedelta(int(config.direction_lookback_days), unit="D")
        reference_open = reference_times.map(result.set_index("time")["open"])
    price_change = result["close"] - reference_open
    body_pct = 100.0 * price_change.abs() / reference_open
    # Missing reference opens and moves within the doji threshold are ineligible.
    direction = np.sign(price_change).where(body_pct.gt(config.doji_max_body_pct), 0).astype("int8")
    result["candle_direction"] = direction
    result["is_eligible_event"] = (
        result["atr_percentile_rank"].notna()
        & result["adx"].notna()
        & direction.ne(0)
    )
    return result


def setup_condition_mask(frame: pd.DataFrame, config: ParameterSet) -> pd.Series:
    """Select rank-ready candles in the highest configured ATR% tail."""
    return (
        frame["is_eligible_event"]
        & frame["atr_percentile_rank"].ge(100.0 - config.atr_top_pct)
        & frame["adx"].ge(config.adx_high_min)
    )


def time_bound_text(value: Any) -> str:
    if isinstance(value, pd.Timestamp):
        return value.isoformat()
    return str(value)


def match_closes(times: np.ndarray, closes: np.ndarray, targets: np.ndarray) -> np.ndarray:
    """Match exact timestamps only; absent dates remain NaN."""
    positions = np.searchsorted(times, targets)
    in_range = np.flatnonzero(positions < len(times))
    matched = in_range[times[positions[in_range]] == targets[in_range]]
    values = np.full(len(targets), np.nan)
    values[matched] = closes[positions[matched]]
    return values


def prepare_event_context(
    frame: pd.DataFrame,
    periods: tuple[BatchPeriod, ...],
    measured_symbols: tuple[str, ...],
    horizons: tuple[int, ...],
) -> EventContext:
    """Align dated batch membership and symbol prices to the common BTC timeline."""
    if not pd.api.types.is_datetime64_any_dtype(frame["time"]):
        raise StudyError("Dated candle timestamps are required to match batch real dates.")
    groups = {str(symbol): group for symbol, group in frame.groupby("symbol", sort=False, observed=True)}
    if TRIGGER_SYMBOL not in groups:
        raise StudyError(f"Missing completed {TRIGGER_SYMBOL} candle history for the trigger signal.")
    btc_frame = groups[TRIGGER_SYMBOL].reset_index(drop=True)
    btc_times = pd.DatetimeIndex(btc_frame["time"]).to_numpy(dtype="datetime64[ns]")
    btc_days = btc_times.astype("datetime64[D]")
    exit_times = {}
    for horizon in horizons:
        try:
            exit_times[horizon] = (pd.DatetimeIndex(btc_times) + pd.Timedelta(int(horizon), unit="D")).to_numpy()
        except (OverflowError, ValueError) as error:
            raise StudyError(f"Horizon {horizon} exceeds supported BTC candle dates.") from error

    active_batch = np.zeros(len(btc_times), dtype=bool)
    member_masks = {symbol: np.zeros(len(btc_times), dtype=bool) for symbol in measured_symbols}
    for period in periods:
        active = (btc_days >= np.datetime64(period.start, "D")) & (btc_days <= np.datetime64(period.end, "D"))
        active_batch |= active
        for symbol in period.symbols:
            if symbol in member_masks:
                member_masks[symbol] |= active

    histories = []
    missing = []
    for symbol in measured_symbols:
        group = groups.get(symbol)
        if group is None:
            missing.append(symbol)
            times = np.array([], dtype="datetime64[ns]")
            closes = np.array([], dtype=float)
            data_start = data_end = ""
        else:
            times = pd.DatetimeIndex(group["time"]).to_numpy(dtype="datetime64[ns]")
            closes = group["close"].to_numpy(dtype=float)
            data_start = time_bound_text(group["time"].min())
            data_end = time_bound_text(group["time"].max())
        entry = match_closes(times, closes, btc_times)
        forward_returns = {}
        for horizon, targets in exit_times.items():
            future = match_closes(times, closes, targets)
            with np.errstate(over="ignore", invalid="ignore", divide="ignore"):
                forward_returns[horizon] = 100.0 * (future / entry - 1.0)
        histories.append(SymbolHistory(
            market=symbol, bars=len(times), member_mask=member_masks[symbol],
            forward_returns=forward_returns, data_start=data_start, data_end=data_end,
        ))
    if missing:
        print("WARNING: No candle history for batch members; their events will be incomplete: "
              + ", ".join(missing), file=sys.stderr)
    if not any(history.bars for history in histories):
        raise StudyError("No completed daily candles are available for the selected batch symbols.")
    return EventContext(btc_frame, btc_times, exit_times, active_batch, tuple(histories))


def schedule_non_overlapping_events(
    candidates: np.ndarray, times: np.ndarray, exit_times: np.ndarray
) -> np.ndarray:
    """Select the earliest remaining event; allow entry at the previous exit close."""
    # Candidate selection never consults whether a future close is available.
    # A missing exit therefore cannot retroactively release a blocked trigger.
    next_positions = np.searchsorted(times[candidates], exit_times[candidates], side="left")
    selected = []
    i = 0
    while i < len(candidates):
        selected.append(candidates[i])
        i = int(next_positions[i])
    return np.asarray(selected, dtype=np.intp)


def return_summary(
    market: str,
    bars: int,
    data_start: str,
    data_end: str,
    horizon: int,
    candidates: int,
    scheduled: int,
    completed: int,
    gain_sum: float,
    median_gain: float,
) -> dict[str, Any]:
    return {
        "market": market,
        "bars": bars,
        "data_start": data_start,
        "data_end": data_end,
        "horizon_days": horizon,
        "candidate_events": candidates,
        "scheduled_events": scheduled,
        "overlap_skipped_events": candidates - scheduled,
        "completed_events": completed,
        "incomplete_events": scheduled - completed,
        "average_gain_pct": gain_sum / completed if completed else math.nan,
        "median_gain_pct": median_gain,
    }


def build_condition_summary(
    direction_labeled: pd.DataFrame,
    config: ParameterSet,
    context: EventContext,
    horizons: tuple[int, ...],
) -> list[dict[str, Any]]:
    """Schedule BTC once per horizon and measure the active member/event pairs."""
    setup_mask = setup_condition_mask(direction_labeled, config).to_numpy() & context.active_batch
    candidates = np.flatnonzero(setup_mask)
    schedules = {
        h: schedule_non_overlapping_events(candidates, context.btc_times, context.exit_times[h])
        for h in horizons
    }
    directions = direction_labeled["candle_direction"].to_numpy()
    rows = []
    totals = {h: {"candidates": 0, "scheduled": 0, "completed": 0, "gain_sum": 0.0} for h in horizons}
    pooled_gains: dict[int, list[np.ndarray]] = {h: [] for h in horizons}
    for history in context.histories:
        candidate_count = int(np.count_nonzero(history.member_mask[candidates]))
        for horizon in horizons:
            scheduled = schedules[horizon]
            selected = scheduled[history.member_mask[scheduled]]
            # Every member follows BTC's lookback direction, not its own candle.
            gains = history.forward_returns[horizon][selected] * directions[selected]
            finite_gains = gains[np.isfinite(gains)]
            if len(finite_gains):
                pooled_gains[horizon].append(finite_gains)
            counts = {
                "candidates": candidate_count,
                "scheduled": len(selected),
                "completed": len(finite_gains),
                "gain_sum": float(finite_gains.sum()),
            }
            for key, value in counts.items():
                totals[horizon][key] += value
            if len(context.histories) > 1:
                rows.append(return_summary(
                    history.market, history.bars, history.data_start,
                    history.data_end, horizon, **counts,
                    median_gain=float(np.median(finite_gains)) if len(finite_gains) else math.nan,
                ))
    # Pool individual event gains: do not average per-symbol averages equally.
    data_start = min(history.data_start for history in context.histories if history.bars)
    data_end = max(history.data_end for history in context.histories if history.bars)
    bars = sum(history.bars for history in context.histories)
    for horizon in horizons:
        gains = pooled_gains[horizon]
        rows.append(return_summary(
            "ALL", bars, data_start, data_end, horizon, **totals[horizon],
            median_gain=float(np.median(np.concatenate(gains))) if gains else math.nan,
        ))
    return rows


def safe_stem(path: Path) -> str:
    name = path.name
    if name.lower().endswith(".csv.gz"):
        return name[:-7]
    return path.stem


GRID_RESULT_COLUMNS = [
    "run_timestamp_utc",
    "parameter_id",
    "input_file",
    "market",
    "data_start",
    "data_end",
    "bars",
    "atr_period",
    "atr_percentile_lookback",
    "atr_top_pct",
    "adx_period",
    "adx_high_min",
    "direction_lookback_days",
    "doji_max_body_pct",
    "horizon_days",
    "minimum_review_setups",
    "meets_minimum_setups",
    "rank_by_average_gain",
    "candidate_events",
    "scheduled_events",
    "overlap_skipped_events",
    "completed_events",
    "incomplete_events",
    "average_gain_pct",
    "median_gain_pct",
]


def add_grid_review_fields(results: pd.DataFrame, minimum_setups: int) -> pd.DataFrame:
    """Rank eligible rows independently within each market and horizon."""
    ranked = results.copy()
    ranked["minimum_review_setups"] = minimum_setups
    ranked["meets_minimum_setups"] = ranked["completed_events"].ge(minimum_setups)
    ranks = pd.Series(pd.NA, index=ranked.index, dtype="Int64")
    eligible = ranked["meets_minimum_setups"] & ranked["average_gain_pct"].notna()
    if eligible.any():
        eligible_ranks = ranked.loc[eligible].groupby(["market", "horizon_days"], sort=False)[
            "average_gain_pct"
        ].rank(method="min", ascending=False)
        ranks.loc[eligible] = eligible_ranks.astype("Int64")
    ranked["rank_by_average_gain"] = ranks
    return ranked


def build_grid_results(
    prepared: pd.DataFrame,
    config: StudyConfig,
    run_timestamp_utc: str,
    periods: tuple[BatchPeriod, ...],
) -> pd.DataFrame:
    """Evaluate the parameter grid using only BTC indicators and historical membership."""
    horizons = unique_values(config.horizons)
    measured_symbols = select_batch_symbols(periods, config.symbols)
    context = prepare_event_context(prepared, periods, measured_symbols, horizons)
    parameter_grid = build_parameter_grid(config)
    grouped_parameters: dict[tuple[int, int, int], list[tuple[str, ParameterSet]]] = defaultdict(list)
    for parameter_id, parameter_config in parameter_grid:
        period_key = (
            parameter_config.atr_period,
            parameter_config.atr_percentile_lookback,
            parameter_config.adx_period,
        )
        grouped_parameters[period_key].append((parameter_id, parameter_config))

    records: list[dict[str, Any]] = []
    indicator_job_count = len(grouped_parameters)
    for job_number, ((atr_period, atr_percentile_lookback, adx_period), parameter_group) in enumerate(
        grouped_parameters.items(),
        start=1,
    ):
        print(
            f"Indicator set {job_number:,}/{indicator_job_count:,}: "
            f"{TRIGGER_SYMBOL} ATR({atr_period}), rank lookback({atr_percentile_lookback}), ADX({adx_period})"
        )
        indicator_config = parameter_group[0][1]
        enriched = calculate_indicators(context.btc_frame, indicator_config)
        parameters_by_doji: dict[float, list[tuple[str, ParameterSet]]] = defaultdict(list)
        for parameter_id, parameter_config in parameter_group:
            parameters_by_doji[parameter_config.doji_max_body_pct].append(
                (parameter_id, parameter_config)
            )

        for doji_group in parameters_by_doji.values():
            direction_labeled = label_event_directions(
                enriched,
                doji_group[0][1],
            )
            for parameter_id, parameter_config in doji_group:
                summary = build_condition_summary(direction_labeled, parameter_config, context, horizons)
                for row in summary:
                    records.append(
                        {
                            "run_timestamp_utc": run_timestamp_utc,
                            "parameter_id": parameter_id,
                            "input_file": str(config.source_path),
                            "atr_period": parameter_config.atr_period,
                            "atr_percentile_lookback": parameter_config.atr_percentile_lookback,
                            "atr_top_pct": parameter_config.atr_top_pct,
                            "adx_period": parameter_config.adx_period,
                            "adx_high_min": parameter_config.adx_high_min,
                            "direction_lookback_days": parameter_config.direction_lookback_days,
                            "doji_max_body_pct": parameter_config.doji_max_body_pct,
                            **row,
                        }
                    )

    results = add_grid_review_fields(
        pd.DataFrame.from_records(records),
        config.minimum_review_setups,
    )
    return (
        results.reindex(columns=GRID_RESULT_COLUMNS)
        .sort_values(["market", "horizon_days", "parameter_id"], kind="stable")
        .reset_index(drop=True)
    )


def write_grid_results(
    results: pd.DataFrame,
    config: StudyConfig,
    filename_timestamp: str,
) -> Path:
    config.output_dir.mkdir(parents=True, exist_ok=True)
    stem = safe_stem(config.source_path)
    output_path = config.output_dir / (
        f"{stem}_btc_atr_adx_batch_horizon_results_{filename_timestamp}.csv"
    )
    # Publish only complete reports so Research Lab never imports a partial CSV.
    staging_path = output_path.with_suffix(".csv.writing")
    try:
        results.to_csv(staging_path, index=False, float_format="%.6f")
        staging_path.replace(output_path)
    finally:
        staging_path.unlink(missing_ok=True)
    return output_path


def print_grid_summary(
    results: pd.DataFrame,
    config: StudyConfig,
    output_path: Path,
    combination_count: int,
    measured_symbols: tuple[str, ...],
) -> None:
    print("\nBTC ATR + ADX BATCH PARAMETER SWEEP COMPLETE")
    print(f"Input:              {config.source_path}")
    print(f"Combinations tested: {combination_count:,}")
    print(f"Horizons (days):      {', '.join(map(str, unique_values(config.horizons)))}")
    print(f"ATR rank lookbacks:  {', '.join(map(str, unique_values(config.atr_percentile_lookback)))} bars")
    print(f"Direction lookback:  {config.direction_lookback_days} days before trigger")
    print(f"Result rows saved:   {len(results):,}")
    print(f"Minimum sample:      {config.minimum_review_setups:,} completed events")
    print(f"Results CSV:         {output_path}")

    eligible = results[results["market"].eq("ALL") & results["rank_by_average_gain"].notna()]
    for horizon in unique_values(config.horizons):
        preview = eligible[eligible["horizon_days"].eq(horizon)].nsmallest(
            config.top_results_to_print, "rank_by_average_gain"
        )
        print(f"\nTOP {horizon}-DAY RESULTS BY AVERAGE GAIN")
        if preview.empty:
            print("No parameter combination met the minimum completed-event count.")
            continue
        display = preview[
            ["rank_by_average_gain", "parameter_id", "atr_period", "atr_percentile_lookback", "atr_top_pct",
             "adx_period", "adx_high_min", "completed_events", "overlap_skipped_events",
             "average_gain_pct", "median_gain_pct"]
        ].rename(columns={
            "rank_by_average_gain": "rank",
            "atr_period": "p_atr",
            "atr_percentile_lookback": "rank_lookback",
            "atr_top_pct": "atr_top_%",
            "adx_period": "p_adx",
            "adx_high_min": "adx_min",
            "completed_events": "events",
            "overlap_skipped_events": "blocked",
            "average_gain_pct": "avg_gain_%",
            "median_gain_pct": "median_gain_%",
        })
        print(display.to_string(index=False, float_format=lambda value: f"{value:.2f}"))

    # With a single measured market, the ALL rows describe that market exactly
    # and individual rows are intentionally omitted from the CSV.
    individual = (
        results.assign(market=measured_symbols[0]) if len(measured_symbols) == 1
        else results.loc[results["market"].ne("ALL")]
    )
    print("\nIndividual rankings exclude pooled markets and respect the minimum sample.")
    print_top_individual_sets(
        individual.loc[individual["meets_minimum_setups"]].rename(columns={
            "completed_events": "completed_count",
            "average_gain_pct": "mean_return_pct",
            "median_gain_pct": "median_return_pct",
        }),
        {
            "market": "Symbol",
            "parameter_id": "Parameter",
            "atr_period": "ATR period",
            "atr_percentile_lookback": "Rank lookback",
            "atr_top_pct": "ATR top (%)",
            "adx_period": "ADX period",
            "adx_high_min": "ADX min",
            "direction_lookback_days": "Direction (d)",
            "doji_max_body_pct": "Doji (%)",
            "horizon_days": "Forward (d)",
        },
        generated_count=len(individual),
        limit=config.top_results_to_print,
    )


def parse_integer_list(value: str) -> tuple[int, ...]:
    try:
        parsed = tuple(int(item.strip()) for item in value.split(",") if item.strip())
    except ValueError as error:
        raise argparse.ArgumentTypeError("Expected comma-separated integers.") from error
    if not parsed:
        raise argparse.ArgumentTypeError("At least one integer is required.")
    return parsed


def parse_float_list(value: str) -> tuple[float, ...]:
    try:
        parsed = tuple(float(item.strip()) for item in value.split(",") if item.strip())
    except ValueError as error:
        raise argparse.ArgumentTypeError("Expected comma-separated numbers.") from error
    if not parsed:
        raise argparse.ArgumentTypeError("At least one number is required.")
    return parsed


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Measure active batch members' forward gains after BTCUSDT ATR and ADX triggers.",
        allow_abbrev=False,
    )
    parser.add_argument(
        "input_file",
        nargs="?",
        type=Path,
        help="Dated BTCUSDT and member CSV/Parquet override. Default: daily DuckDB candles.",
    )
    parser.add_argument(
        "--data-dir", type=Path,
        help=f"Data root containing duckdb/klines_1d.duckdb. Default: {DATA_DIR}",
    )
    parser.add_argument(
        "--batches-db", type=Path,
        help=f"SQLite batch database. Default: repository crypto {BATCHES_DB}, independent of main.py:DATA_SOURCE",
    )
    parser.add_argument(
        "--symbols", type=str,
        help="Optional comma-separated subset of measured batch symbols. BTCUSDT is always loaded as a reference.",
    )
    parser.add_argument(
        "--atr-percentile-lookback",
        type=parse_integer_list,
        help=f"Comma-separated counts of preceding ATR%% values used for ranking. Default: {ATR_PERCENTILE_LOOKBACK}.",
    )
    parser.add_argument(
        "--atr-periods",
        type=parse_integer_list,
        help="ATR lookbacks, comma separated (example: 7,14,21).",
    )
    parser.add_argument(
        "--atr-top-pcts",
        type=parse_float_list,
        help="Highest ATR%% tail sizes, comma separated (example: 10,20,30).",
    )
    parser.add_argument(
        "--adx-periods",
        type=parse_integer_list,
        help="ADX lookbacks, comma separated (example: 7,14,21).",
    )
    parser.add_argument(
        "--adx-high-mins",
        type=parse_float_list,
        help="ADX minimums, comma separated.",
    )
    parser.add_argument(
        "--direction-lookback-days",
        type=int,
        help=f"Calendar days before the trigger close to take BTC's open (0 = same day). Default: {DIRECTION_LOOKBACK_DAYS}.",
    )
    parser.add_argument(
        "--doji-max-body-pcts",
        type=parse_float_list,
        help="Maximum absolute move percentages from the lookback open to the trigger close to exclude, comma separated.",
    )
    parser.add_argument(
        "--horizons", type=parse_integer_list,
        help=f"Independently scheduled forward horizon days, comma separated. Default: {HORIZONS}.",
    )
    parser.add_argument(
        "--minimum-review-setups",
        type=int,
        help=f"Minimum completed events per horizon for ranking. Default: {MINIMUM_REVIEW_SETUPS}.",
    )
    parser.add_argument(
        "--top-results",
        type=int,
        help=f"Number of ranked results to print. Default: {TOP_RESULTS_TO_PRINT}.",
    )
    parser.add_argument("--output-dir", type=Path, help=f"Output folder. Default: {OUTPUT_DIR}")
    return parser


def config_from_args(args: argparse.Namespace) -> StudyConfig:
    input_file = args.input_file if args.input_file is not None else INPUT_FILE
    symbols = SYMBOLS
    if args.symbols is not None:
        try:
            symbols = tuple(sorted({lib_candle.normalize_symbol(item) for item in args.symbols.split(",")}))
        except ValueError as error:
            raise StudyError(str(error)) from error
    return StudyConfig(
        input_file=input_file.expanduser().resolve() if input_file is not None else None,
        data_dir=(args.data_dir if args.data_dir is not None else DATA_DIR).expanduser().resolve(),
        batches_db=(args.batches_db if args.batches_db is not None else BATCHES_DB).expanduser().resolve(),
        symbols=symbols,
        atr_percentile_lookback=(
            args.atr_percentile_lookback
            if args.atr_percentile_lookback is not None
            else ATR_PERCENTILE_LOOKBACK
        ),
        atr_periods=(
            args.atr_periods if args.atr_periods is not None else ATR_PERIODS
        ),
        atr_top_pcts=(
            args.atr_top_pcts if args.atr_top_pcts is not None else ATR_TOP_PCTS
        ),
        adx_periods=(
            args.adx_periods if args.adx_periods is not None else ADX_PERIODS
        ),
        adx_high_mins=(
            args.adx_high_mins if args.adx_high_mins is not None else ADX_HIGH_MINS
        ),
        direction_lookback_days=(
            args.direction_lookback_days if args.direction_lookback_days is not None else DIRECTION_LOOKBACK_DAYS
        ),
        doji_max_body_pcts=(
            args.doji_max_body_pcts
            if args.doji_max_body_pcts is not None
            else DOJI_MAX_BODY_PCTS
        ),
        horizons=args.horizons if args.horizons is not None else HORIZONS,
        minimum_review_setups=(
            args.minimum_review_setups
            if args.minimum_review_setups is not None
            else MINIMUM_REVIEW_SETUPS
        ),
        top_results_to_print=(
            args.top_results if args.top_results is not None else TOP_RESULTS_TO_PRINT
        ),
        output_dir=(args.output_dir if args.output_dir is not None else OUTPUT_DIR)
        .expanduser()
        .resolve(),
    )


def run(config: StudyConfig) -> tuple[pd.DataFrame, Path]:
    validate_config(config)
    periods = load_batch_periods(config.batches_db)
    measured_symbols = select_batch_symbols(periods, config.symbols)
    raw = read_price_history(config, measured_symbols)
    prepared, has_timestamp = prepare_price_history(raw)
    if not has_timestamp:
        raise StudyError("Dated candle timestamps are required to match batch real dates.")
    now = datetime.now(timezone.utc)
    run_timestamp_utc = now.isoformat(timespec="seconds").replace("+00:00", "Z")
    filename_timestamp = now.strftime("%Y%m%dT%H%M%S%fZ")
    combination_count = grid_combination_count(config)

    print("\nBTC ATR + ADX BATCH PARAMETER SWEEP")
    print(f"Input:              {config.source_path}")
    print(f"Combinations:       {combination_count:,}")
    print(f"Trigger symbol:     {TRIGGER_SYMBOL}")
    print(f"Batch periods:      {len(periods):,} ({periods[0].start} to {periods[-1].end})")
    print(f"Measured symbols:   {len(measured_symbols):,}")
    print(f"Horizons (days):    {', '.join(map(str, unique_values(config.horizons)))}")
    print(f"ATR rank lookbacks: {', '.join(map(str, unique_values(config.atr_percentile_lookback)))} bars")
    print(f"Direction lookback: {config.direction_lookback_days} days before trigger")
    print("Outcome:            BTC-direction-adjusted member close-to-close percentage gain")
    print("Overlap:            one BTC schedule per parameter combination and horizon")
    results = build_grid_results(prepared, config, run_timestamp_utc, periods)
    output_path = write_grid_results(results, config, filename_timestamp)
    print_grid_summary(
        results,
        config,
        output_path,
        combination_count,
        measured_symbols,
    )
    return results, output_path


def main() -> int:
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    try:
        config = config_from_args(build_parser().parse_args())
        run(config)
    except ValueError as error:
        print(f"\nERROR: {error}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
