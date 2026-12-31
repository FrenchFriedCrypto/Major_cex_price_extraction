#!/usr/bin/env python3
"""Measure next-candle direction after low-ATR, high-ADX candles.

The condition is measured on a completed candle (the "setup" candle). The
outcome is whether the immediately following candle closes in the same
direction. ATR is normalized by the setup candle's closing price and compared
with an absolute percentage ceiling. This avoids using any part of the outcome
candle in the signal and restores the original absolute ATR filter.

Run all configured parameter combinations:
    python "regime research/hades/07a_spike_atr_absolute.py"

By default, read completed daily candles directly from
Strategies/data/duckdb/klines_1d.duckdb for every distinct symbol in batches.db's
batch_top_symbols table, across all batches and snapshots. Batch dates do not
restrict price history. Missing candle histories are reported and skipped; if
none are available, the run fails. Use --symbols BTCUSDT,ETHUSDT to restrict the
batch universe, or pass a CSV/Parquet file to override the database input.
The default crypto batches.db and daily candle store are independent of
main.py:DATA_SOURCE. --batches-db and --data-dir accept alternate crypto inputs.

Each run writes one timestamped CSV row per parameter combination and market.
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
from datetime import datetime, timezone
from itertools import product
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd


PROJECT_ROOT = Path(__file__).resolve().parents[1]
# Shared modules live at the repository root, above the research directory.
if str(PROJECT_ROOT.parent) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT.parent))

import lib_candle  # noqa: E402
from source_profile import resolve_profile  # noqa: E402

# =============================================================================
# EDITABLE SETTINGS
# =============================================================================

# None uses the daily DuckDB store and the distinct symbol union in batches.db.
# Set INPUT_FILE to a CSV/Parquet path to override the database source.
INPUT_FILE: Path | None = None
DATA_DIR = PROJECT_ROOT / ".." /"Strategies" / "data"
RESEARCH_PROFILE = resolve_profile("crypto")
BATCHES_DB = RESEARCH_PROFILE.batch_db
SYMBOLS: tuple[str, ...] = ("SOLUSDT",)  # Empty means every batch symbol.
TIMEFRAME = "1d"

# Every combination of the following parameter values is tested. The defaults create
# 180 combinations: 3 ATR periods x 4 ATR ceilings x 3 ADX periods x 5 ADX
# minimums x 1 doji setting.
ATR_PERIODS = (7, 14, 21)

# ATR must be <= the ceiling as a percentage of the candle's closing price.
# These are absolute thresholds, not percentile ranks.
ATR_LOW_MAX_PCTS = (1.00, 1.50, 2.00, 3.00)
ADX_PERIODS = (7, 14, 21)
ADX_HIGH_MINS = (15, 20.0, 25.0, 30.0, 35.0, 40.0)

# With 0.0, only exact open == close is a doji. Outcome dojis count as
# "not the same direction" and are also reported separately.
DOJI_MAX_BODY_PCTS = (0.0,)

# Results below this sample size remain in the CSV but are marked as not ready
# for review and are excluded from the ranked terminal preview.
MINIMUM_REVIEW_SETUPS = 30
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
    atr_periods: tuple[int, ...] = ATR_PERIODS
    atr_low_max_pcts: tuple[float, ...] = ATR_LOW_MAX_PCTS
    adx_periods: tuple[int, ...] = ADX_PERIODS
    adx_high_mins: tuple[float, ...] = ADX_HIGH_MINS
    doji_max_body_pcts: tuple[float, ...] = DOJI_MAX_BODY_PCTS
    minimum_review_setups: int = MINIMUM_REVIEW_SETUPS
    top_results_to_print: int = TOP_RESULTS_TO_PRINT
    max_combinations: int = MAX_COMBINATIONS
    output_dir: Path = OUTPUT_DIR

    @property
    def source_path(self) -> Path:
        if self.input_file is not None:
            return self.input_file
        return lib_candle.db_path_for_interval(TIMEFRAME, data_dir=self.data_dir)


@dataclass(frozen=True)
class ParameterSet:
    """One combination of the configured parameter values."""

    atr_period: int
    atr_low_max_pct: float
    adx_period: int
    adx_high_min: float
    doji_max_body_pct: float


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
    if config.minimum_review_setups < 1:
        raise StudyError("Minimum review setups must be at least 1.")
    if config.top_results_to_print < 1:
        raise StudyError("Top results to print must be at least 1.")
    if config.max_combinations < 1:
        raise StudyError("Maximum combinations must be at least 1.")

    integer_ranges = {
        "ATR_PERIODS": config.atr_periods,
        "ADX_PERIODS": config.adx_periods,
    }
    numeric_ranges = {
        "ATR_LOW_MAX_PCTS": config.atr_low_max_pcts,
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
        unique_values(config.atr_low_max_pcts),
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
                atr_low_max_pct=float(atr_limit),
                adx_period=int(adx_period),
                adx_high_min=float(adx_minimum),
                doji_max_body_pct=float(doji_limit),
            ),
        )
        for index, (atr_period, atr_limit, adx_period, adx_minimum, doji_limit) in enumerate(
            combinations,
            start=1,
        )
    ]


def load_batch_symbols(path: Path) -> list[str]:
    """Read the distinct symbol union across all batches without modifying SQLite."""
    path = RESEARCH_PROFILE.require_batch_database(path)
    if not path.is_file():
        raise StudyError(f"Batch database not found: {path}")
    try:
        with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as connection:
            rows = connection.execute(
                "SELECT DISTINCT symbol FROM batch_top_symbols ORDER BY symbol"
            ).fetchall()
        symbols = sorted({lib_candle.normalize_symbol(row[0]) for row in rows})
    except (sqlite3.Error, ValueError) as error:
        raise StudyError(f"Could not read batch_top_symbols from {path}: {error}") from error
    if not symbols:
        raise StudyError(f"No symbols in batch_top_symbols in {path}")
    return symbols


def read_daily_price_history(config: StudyConfig) -> pd.DataFrame:
    """Load completed daily OHLC for batch members from the read-only candle store."""
    batches_path = RESEARCH_PROFILE.require_batch_database(config.batches_db)
    symbols = load_batch_symbols(batches_path)
    if config.symbols:
        try:
            selected = sorted({lib_candle.normalize_symbol(symbol) for symbol in config.symbols})
        except ValueError as error:
            raise StudyError(str(error)) from error
        outside_batches = sorted(set(selected) - set(symbols))
        if outside_batches:
            raise StudyError("Requested symbols outside batches.db: " + ", ".join(outside_batches))
        symbols = selected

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
    missing = sorted(set(symbols) - available)
    if missing:
        print(
            f"WARNING: Skipping {len(missing)} batch symbol(s) without completed daily candles: "
            + ", ".join(missing),
            file=sys.stderr,
        )
    if raw.empty:
        raise StudyError("No completed daily candles are available for the selected batch symbols.")
    print(f"Batch symbols:       {len(symbols):,} selected from {batches_path}")
    print(f"Daily data loaded:   {len(raw):,} candles across {len(available):,} symbols")
    return raw


def read_price_history(config: StudyConfig) -> pd.DataFrame:
    if config.input_file is not None:
        return read_input_file(config.input_file)
    return read_daily_price_history(config)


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
    bad_price_rows = frame[["open", "high", "low", "close"]].isna().any(axis=1)
    if bad_price_rows.any():
        raise StudyError(
            f"Found {int(bad_price_rows.sum()):,} row(s) with missing or non-numeric OHLC values."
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
        frame["symbol"] = frame["symbol"].astype(str).str.strip()
        if frame["symbol"].eq("").any():
            raise StudyError("The symbol column contains blank values.")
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
    result["adx"] = dx.ewm(
        alpha=1 / config.adx_period,
        adjust=False,
        min_periods=config.adx_period,
    ).mean().replace([np.inf, -np.inf], np.nan)
    return result


def label_direction_pairs(frame: pd.DataFrame, config: ParameterSet) -> pd.DataFrame:
    """Label candle directions and valid next-candle pairs for one symbol."""
    result = frame.copy()
    body_pct = 100.0 * (result["close"] - result["open"]).abs() / result["open"]
    direction = np.sign(result["close"] - result["open"]).astype("int8")
    direction = pd.Series(direction, index=result.index).mask(
        body_pct <= config.doji_max_body_pct,
        0,
    ).astype("int8")
    next_direction = direction.shift(-1)

    result["candle_direction"] = direction
    result["next_direction"] = next_direction

    valid_pair = (
        result["atr_pct"].notna()
        & result["adx"].notna()
        & direction.ne(0)
        & next_direction.notna()
    )
    result["is_baseline_pair"] = valid_pair
    result["baseline_same_direction"] = valid_pair & next_direction.eq(direction)
    return result


def setup_condition_mask(frame: pd.DataFrame, config: ParameterSet) -> pd.Series:
    """Select candles at or below the absolute ATR% ceiling and above the ADX minimum."""
    return (
        frame["is_baseline_pair"]
        & frame["atr_pct"].le(config.atr_low_max_pct)
        & frame["adx"].ge(config.adx_high_min)
    )


def calculate_price_history_indicators(
    frame: pd.DataFrame,
    config: ParameterSet,
) -> pd.DataFrame:
    """Calculate indicators independently for every symbol in the input."""
    enriched_groups = []
    for _, symbol_frame in frame.groupby("symbol", sort=False, observed=True):
        enriched_groups.append(
            calculate_indicators(symbol_frame.reset_index(drop=True), config)
        )
    return pd.concat(enriched_groups, ignore_index=True)


def label_price_history_direction_pairs(
    enriched: pd.DataFrame,
    config: ParameterSet,
) -> pd.DataFrame:
    """Label direction pairs independently for every symbol."""
    labeled_groups = []
    for _, symbol_frame in enriched.groupby("symbol", sort=False, observed=True):
        labeled_groups.append(
            label_direction_pairs(symbol_frame.reset_index(drop=True), config)
        )
    return pd.concat(labeled_groups, ignore_index=True)


def percentage(numerator: int, denominator: int) -> float:
    return 100.0 * numerator / denominator if denominator else math.nan


def wilson_interval(successes: int, total: int) -> tuple[float, float]:
    """Return a dependency-free 95% Wilson confidence interval in percent."""
    if total == 0:
        return math.nan, math.nan
    z = 1.959963984540054
    rate = successes / total
    denominator = 1 + z * z / total
    center = (rate + z * z / (2 * total)) / denominator
    margin = z * math.sqrt(rate * (1 - rate) / total + z * z / (4 * total * total)) / denominator
    return 100.0 * max(0.0, center - margin), 100.0 * min(1.0, center + margin)


def time_bound_text(value: Any) -> str:
    if isinstance(value, pd.Timestamp):
        return value.isoformat()
    return str(value)


def summarize_condition_rows(
    frame: pd.DataFrame,
    market: str,
    setup_mask: pd.Series,
) -> dict[str, Any]:
    """Summarize a setup mask without materializing its matching candle rows."""
    direction = frame["candle_direction"]
    next_direction = frame["next_direction"]
    setup_count = int(setup_mask.sum())
    same_mask = setup_mask & next_direction.eq(direction)
    opposite_mask = setup_mask & next_direction.eq(-direction)
    next_doji_mask = setup_mask & next_direction.eq(0)
    same_count = int(same_mask.sum())
    opposite_count = int(opposite_mask.sum())
    doji_count = int(next_doji_mask.sum())
    baseline_count = int(frame["is_baseline_pair"].sum())
    baseline_same_count = int(frame["baseline_same_direction"].sum())
    same_pct = percentage(same_count, setup_count)
    baseline_pct = percentage(baseline_same_count, baseline_count)
    ci_low, ci_high = wilson_interval(same_count, setup_count)

    bullish_mask = setup_mask & direction.eq(1)
    bearish_mask = setup_mask & direction.eq(-1)
    bullish_count = int(bullish_mask.sum())
    bearish_count = int(bearish_mask.sum())
    return {
        "market": market,
        "bars": len(frame),
        "data_start": time_bound_text(frame["time"].min()),
        "data_end": time_bound_text(frame["time"].max()),
        "setups": setup_count,
        "same_direction": same_count,
        "same_direction_pct": same_pct,
        "confidence_95_low_pct": ci_low,
        "confidence_95_high_pct": ci_high,
        "opposite_direction": opposite_count,
        "opposite_direction_pct": percentage(opposite_count, setup_count),
        "next_doji": doji_count,
        "next_doji_pct": percentage(doji_count, setup_count),
        "baseline_pairs": baseline_count,
        "baseline_same_direction_pct": baseline_pct,
        "lift_percentage_points": same_pct - baseline_pct,
        "bullish_setups": bullish_count,
        "bullish_continuation_pct": percentage(
            int((bullish_mask & same_mask).sum()), bullish_count
        ),
        "bearish_setups": bearish_count,
        "bearish_continuation_pct": percentage(
            int((bearish_mask & same_mask).sum()), bearish_count
        ),
    }


def build_condition_summary(
    direction_labeled: pd.DataFrame,
    config: ParameterSet,
) -> pd.DataFrame:
    """Build a summary for grid thresholds without copying the full history."""
    setup_mask = setup_condition_mask(direction_labeled, config)
    rows = [summarize_condition_rows(direction_labeled, "ALL", setup_mask)]
    symbols = direction_labeled["symbol"].drop_duplicates().tolist()
    if len(symbols) > 1:
        for symbol, symbol_frame in direction_labeled.groupby(
            "symbol", sort=True, observed=True
        ):
            rows.append(
                summarize_condition_rows(
                    symbol_frame,
                    str(symbol),
                    setup_mask.loc[symbol_frame.index],
                )
            )
    return pd.DataFrame(rows)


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
    "atr_low_max_pct",
    "adx_period",
    "adx_high_min",
    "doji_max_body_pct",
    "minimum_review_setups",
    "meets_minimum_setups",
    "rank_by_lift",
    "setups",
    "same_direction",
    "same_direction_pct",
    "confidence_95_low_pct",
    "confidence_95_high_pct",
    "opposite_direction",
    "opposite_direction_pct",
    "next_doji",
    "next_doji_pct",
    "baseline_pairs",
    "baseline_same_direction_pct",
    "lift_percentage_points",
    "bullish_setups",
    "bullish_continuation_pct",
    "bearish_setups",
    "bearish_continuation_pct",
]


def add_grid_review_fields(results: pd.DataFrame, minimum_setups: int) -> pd.DataFrame:
    """Mark adequate samples and rank eligible rows within each market."""
    ranked = results.copy()
    ranked["minimum_review_setups"] = minimum_setups
    ranked["meets_minimum_setups"] = ranked["setups"].ge(minimum_setups)
    ranks = pd.Series(pd.NA, index=ranked.index, dtype="Int64")
    eligible = ranked["meets_minimum_setups"] & ranked["lift_percentage_points"].notna()
    if eligible.any():
        eligible_ranks = ranked.loc[eligible].groupby("market", sort=False)[
            "lift_percentage_points"
        ].rank(method="min", ascending=False)
        ranks.loc[eligible] = eligible_ranks.astype("Int64")
    ranked["rank_by_lift"] = ranks
    return ranked


def build_grid_results(
    prepared: pd.DataFrame,
    config: StudyConfig,
    run_timestamp_utc: str,
) -> pd.DataFrame:
    """Evaluate the parameter grid while reusing period-level calculations."""
    parameter_grid = build_parameter_grid(config)
    grouped_parameters: dict[tuple[int, int], list[tuple[str, ParameterSet]]] = defaultdict(list)
    for parameter_id, parameter_config in parameter_grid:
        period_key = (parameter_config.atr_period, parameter_config.adx_period)
        grouped_parameters[period_key].append((parameter_id, parameter_config))

    records: list[dict[str, Any]] = []
    indicator_job_count = len(grouped_parameters)
    for job_number, ((atr_period, adx_period), parameter_group) in enumerate(
        grouped_parameters.items(),
        start=1,
    ):
        print(
            f"Indicator set {job_number:,}/{indicator_job_count:,}: "
            f"ATR({atr_period}), ADX({adx_period})"
        )
        indicator_config = parameter_group[0][1]
        enriched = calculate_price_history_indicators(prepared, indicator_config)
        parameters_by_doji: dict[float, list[tuple[str, ParameterSet]]] = defaultdict(list)
        for parameter_id, parameter_config in parameter_group:
            parameters_by_doji[parameter_config.doji_max_body_pct].append(
                (parameter_id, parameter_config)
            )

        for doji_group in parameters_by_doji.values():
            direction_labeled = label_price_history_direction_pairs(
                enriched,
                doji_group[0][1],
            )
            for parameter_id, parameter_config in doji_group:
                summary = build_condition_summary(direction_labeled, parameter_config)
                for row in summary.to_dict(orient="records"):
                    records.append(
                        {
                            "run_timestamp_utc": run_timestamp_utc,
                            "parameter_id": parameter_id,
                            "input_file": str(config.source_path),
                            "atr_period": parameter_config.atr_period,
                            "atr_low_max_pct": parameter_config.atr_low_max_pct,
                            "adx_period": parameter_config.adx_period,
                            "adx_high_min": parameter_config.adx_high_min,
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
        .sort_values(["market", "parameter_id"], kind="stable")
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
        f"{stem}_atr_adx_absolute_grid_results_{filename_timestamp}.csv"
    )
    results.to_csv(output_path, index=False, float_format="%.6f")
    return output_path


def print_grid_summary(
    results: pd.DataFrame,
    config: StudyConfig,
    output_path: Path,
    combination_count: int,
    has_timestamp: bool,
) -> None:
    print("\nABSOLUTE ATR + ADX PARAMETER SWEEP COMPLETE")
    print(f"Input:              {config.source_path}")
    print(f"Combinations tested: {combination_count:,}")
    print(f"Result rows saved:   {len(results):,}")
    print(f"Minimum sample:      {config.minimum_review_setups:,} setups")
    if not has_timestamp:
        print("Order:               no timestamp found; input row order was used")
    print(f"Results CSV:         {output_path}")

    preview = results[
        results["market"].eq("ALL") & results["meets_minimum_setups"]
    ].nsmallest(config.top_results_to_print, "rank_by_lift")
    if preview.empty:
        print("\nNo parameter combination met the minimum setup count.")
        return

    display = preview[
        [
            "rank_by_lift",
            "parameter_id",
            "atr_period",
            "atr_low_max_pct",
            "adx_period",
            "adx_high_min",
            "setups",
            "same_direction_pct",
            "lift_percentage_points",
        ]
    ].rename(
        columns={
            "rank_by_lift": "rank",
            "atr_period": "p_atr",
            "atr_low_max_pct": "atr_max_perc",
            "adx_period": "p_adx",
            "adx_high_min": "adx_min",
            "same_direction_pct": "same_%",
            "lift_percentage_points": "lift_pts",
        }
    )
    print("\nTOP RESULTS BY LIFT VS BASELINE")
    print(display.to_string(index=False, float_format=lambda value: f"{value:.2f}"))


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
        description="Estimate next-candle directional continuation when absolute ATR% is low and ADX is high.",
        allow_abbrev=False,
    )
    parser.add_argument(
        "input_file",
        nargs="?",
        type=Path,
        help="Optional CSV/Parquet override. Default: daily DuckDB candles for all batch symbols.",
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
        help="Optional comma-separated subset of batch symbols (example: BTCUSDT,ETHUSDT).",
    )
    parser.add_argument(
        "--atr-periods",
        type=parse_integer_list,
        help="ATR lookbacks, comma separated (example: 7,14,21).",
    )
    parser.add_argument(
        "--atr-low-max-pcts",
        type=parse_float_list,
        help="Absolute ATR%% ceilings, comma separated (example: 1,1.5,2,3).",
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
        "--doji-max-body-pcts",
        type=parse_float_list,
        help="Doji body percentages, comma separated.",
    )
    parser.add_argument(
        "--minimum-review-setups",
        type=int,
        help=f"Minimum setups for ranking. Default: {MINIMUM_REVIEW_SETUPS}.",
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
        atr_periods=(
            args.atr_periods if args.atr_periods is not None else ATR_PERIODS
        ),
        atr_low_max_pcts=(
            args.atr_low_max_pcts if args.atr_low_max_pcts is not None else ATR_LOW_MAX_PCTS
        ),
        adx_periods=(
            args.adx_periods if args.adx_periods is not None else ADX_PERIODS
        ),
        adx_high_mins=(
            args.adx_high_mins if args.adx_high_mins is not None else ADX_HIGH_MINS
        ),
        doji_max_body_pcts=(
            args.doji_max_body_pcts
            if args.doji_max_body_pcts is not None
            else DOJI_MAX_BODY_PCTS
        ),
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
    raw = read_price_history(config)
    prepared, has_timestamp = prepare_price_history(raw)
    now = datetime.now(timezone.utc)
    run_timestamp_utc = now.isoformat(timespec="seconds").replace("+00:00", "Z")
    filename_timestamp = now.strftime("%Y%m%dT%H%M%S%fZ")
    combination_count = grid_combination_count(config)

    print("\nABSOLUTE ATR + ADX PARAMETER SWEEP")
    print(f"Input:              {config.source_path}")
    print(f"Combinations:       {combination_count:,}")
    print("ATR filter:         ATR as percentage of close <= configured ceiling")
    print("Outcome:            next candle closes in the setup candle's direction")
    results = build_grid_results(prepared, config, run_timestamp_utc)
    output_path = write_grid_results(results, config, filename_timestamp)
    print_grid_summary(
        results,
        config,
        output_path,
        combination_count,
        has_timestamp,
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
