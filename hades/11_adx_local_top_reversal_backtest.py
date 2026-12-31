#!/usr/bin/env python3
"""Backtest an ADX local-top exhaustion reversal strategy on stored Binance daily data.

The strategy treats a new push through a recent confirmed ADX local top as a
possible trend-exhaustion event, then trades against the prevailing 60-bar
close-to-close trend.
The final individual-set ranking compares mean and median completed-trade
returns for each successfully evaluated symbol.
"""

from __future__ import annotations

import argparse
import json
import sys
from dataclasses import asdict, dataclass, field, fields
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

PROJECT_ROOT = Path(__file__).resolve().parents[2]
RESEARCH_DIR = Path(__file__).resolve().parent
for import_root in (PROJECT_ROOT, RESEARCH_DIR):
    if str(import_root) not in sys.path:
        sys.path.insert(0, str(import_root))

from lib_candle import (  # noqa: E402
    list_symbols,
    load_raw_candles,
    open_database_for_read,
)
from core.parameter_preview import print_top_individual_sets  # noqa: E402

DEFAULT_DATA_DIR = PROJECT_ROOT / "Strategies" / "data"
SOURCE_TIMEFRAME = "1d"
DEFAULT_OUTPUT_DIR = PROJECT_ROOT / "regime research" / "output"
ALL_SYMBOLS_SENTINEL = "ALL"

ADX_PERIOD = 14
ATR_PERIOD = 14
LOOKBACK_TOP_BARS = 60
TREND_BARS = 60
HOLD_BARS = 30
ATR_STOP_MULTIPLE = 2.5
TRAILING_STOP_BARS = 3
REVERSAL_MODE = "reversal"
CONTINUATION_MODE = "continuation"
VALID_DIRECTION_MODES = {REVERSAL_MODE, CONTINUATION_MODE}
OHLCV_COLUMNS = ["open", "high", "low", "close", "volume"]

TRADE_COLUMNS = [
    "symbol",
    "signal_time",
    "entry_time",
    "exit_time",
    "direction",
    "entry_price",
    "exit_price",
    "exit_reason",
    "return_pct",
    "pnl_per_100_usdt",
    "bars_held",
    "is_complete",
    "atr_at_signal",
    "hard_stop_price",
    "trailing_stop_price",
    "final_stop_price",
    "stop_loss_enabled",
    "adx_at_signal",
    "adx_threshold",
    "threshold_source_time",
    "threshold_age_bars",
    "trend_60b_return_pct",
    "trend_direction",
    "signal_bar_close",
    "entry_bar_open",
    "exit_bar_open",
    "exit_bar_high",
    "exit_bar_low",
    "exit_bar_close",
]

AUDIT_COLUMNS = [
    "symbol",
    "signal_time",
    "status",
    "skip_reason",
    "adx_at_signal",
    "adx_threshold",
    "threshold_source_time",
    "threshold_age_bars",
    "trend_60b_return_pct",
    "trend_direction",
    "intended_direction",
    "has_open_trade",
    "has_full_forward_window",
    "atr_at_signal",
    "has_valid_atr",
]

SUMMARY_COLUMNS = [
    "symbol",
    "trades",
    "win_rate_pct",
    "average_return_pct",
    "median_return_pct",
    "total_return_pct_sum",
    "average_pnl_per_100_usdt",
    "total_pnl_per_100_usdt",
    "long_trades",
    "short_trades",
    "long_avg_return_pct",
    "short_avg_return_pct",
    "stop_loss_trades",
    "time_exit_trades",
    "best_trade_pct",
    "worst_trade_pct",
    "average_atr_at_signal",
    "average_adx_at_signal",
    "average_threshold_adx",
    "average_trend_60b_return_pct",
]


@dataclass
class StudyConfig:
    symbols: list[str] = field(default_factory=lambda: [ALL_SYMBOLS_SENTINEL])
    start_date: str | None = None
    end_date: str | None = None
    direction_mode: str = REVERSAL_MODE
    adx_period: int = ADX_PERIOD
    atr_period: int = ATR_PERIOD
    lookback_top_bars: int = LOOKBACK_TOP_BARS
    trend_bars: int = TREND_BARS
    hold_bars: int = HOLD_BARS
    stop_loss: bool = True
    atr_stop_multiple: float = ATR_STOP_MULTIPLE
    trailing_stop_bars: int = TRAILING_STOP_BARS
    max_symbols: int | None = None
    include_incomplete: bool = False
    write_audit: bool = True
    data_dir: str = str(DEFAULT_DATA_DIR)
    output_dir: str = str(DEFAULT_OUTPUT_DIR)
    trades_filename: str = "adx_reversal_trades.csv"
    summary_filename: str = "adx_reversal_summary.csv"
    audit_filename: str = "adx_reversal_signal_audit.csv"
    config_filename: str = "adx_reversal_config.json"


@dataclass
class SymbolRunResult:
    trades: list[dict[str, Any]]
    audit_rows: list[dict[str, Any]]
    local_top_count: int
    valid_adx_rows: int


@dataclass
class TradeExit:
    exit_idx: int
    exit_price: float
    exit_reason: str
    stop_price: float
    hard_stop_price: float
    trailing_stop_price: float


def configure_output_encoding() -> None:
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(encoding="utf-8", errors="replace")


def parse_symbol_list(value: str | list[str] | tuple[str, ...]) -> list[str]:
    if isinstance(value, (list, tuple)):
        raw_items = value
    else:
        raw_items = str(value).replace(";", ",").split(",")
    symbols = [str(item).strip().upper() for item in raw_items if str(item).strip()]
    return list(dict.fromkeys(symbols))


def parse_utc_date(value: str) -> date:
    try:
        return datetime.strptime(value, "%Y-%m-%d").date()
    except ValueError as error:
        raise argparse.ArgumentTypeError(f"Expected YYYY-MM-DD date, got {value!r}") from error


def normalize_optional_date(value: Any) -> str | None:
    if value is None:
        return None
    text = str(value).strip()
    return text or None


def resolve_project_path(value: str | Path) -> Path:
    path = Path(value)
    return path if path.is_absolute() else PROJECT_ROOT / path


def timestamp_str(value: Any) -> str:
    return pd.Timestamp(value).strftime("%Y-%m-%d %H:%M:%S")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "Backtest an ADX local-top exhaustion reversal strategy on "
            "the completed Binance 1-day DuckDB database."
        )
    )
    parser.add_argument("--config-file", type=Path, help="Optional JSON config file.")
    parser.add_argument(
        "--data-dir",
        type=Path,
        help=(
            "Directory containing the completed timeframe DuckDB files. "
            f"Default: {DEFAULT_DATA_DIR}"
        ),
    )
    parser.add_argument("--output-dir", type=Path, help=f"Output directory. Default: {DEFAULT_OUTPUT_DIR}")
    parser.add_argument(
        "--symbols",
        help=(
            "Comma-separated symbols, or ALL for every stored 1-day symbol. "
            "Default: ALL."
        ),
    )
    parser.add_argument("--max-symbols", type=int, help="Limit the expanded symbol list.")
    parser.add_argument("--start-date", help="First date to include, YYYY-MM-DD.")
    parser.add_argument("--end-date", help="Last date to include, YYYY-MM-DD.")
    parser.add_argument(
        "--direction-mode",
        choices=sorted(VALID_DIRECTION_MODES),
        help=(
            "Trade against the 60-bar trend with reversal, or with the trend "
            f"using continuation. Default: {REVERSAL_MODE}."
        ),
    )
    parser.add_argument("--adx-period", type=int, help=f"Wilder ADX period. Default: {ADX_PERIOD}.")
    parser.add_argument("--atr-period", type=int, help=f"Wilder ATR period for stops. Default: {ATR_PERIOD}.")
    parser.add_argument(
        "--lookback-top-bars",
        type=int,
        help=f"Bars to remember confirmed ADX local tops. Default: {LOOKBACK_TOP_BARS}.",
    )
    parser.add_argument(
        "--trend-bars",
        type=int,
        help=f"Close-to-close trend lookback bars. Default: {TREND_BARS}.",
    )
    parser.add_argument("--hold-bars", type=int, help=f"Bars to hold after entry. Default: {HOLD_BARS}.")
    parser.add_argument(
        "--stop-loss",
        action=argparse.BooleanOptionalAction,
        default=None,
        help="Use the ATR hard stop plus rolling trailing stop. Default: true.",
    )
    parser.add_argument(
        "--atr-stop-multiple",
        type=float,
        help=f"Initial hard stop distance in ATR multiples. Default: {ATR_STOP_MULTIPLE}.",
    )
    parser.add_argument(
        "--trailing-stop-bars",
        type=int,
        help=f"Completed bars used for the rolling trailing stop. Default: {TRAILING_STOP_BARS}.",
    )
    parser.add_argument(
        "--include-incomplete",
        action=argparse.BooleanOptionalAction,
        default=None,
        help="Include signals without a full hold window by exiting on the last available close. Default: false.",
    )
    parser.add_argument(
        "--write-audit",
        action=argparse.BooleanOptionalAction,
        default=None,
        help="Write potential and skipped signal audit rows. Default: true.",
    )
    parser.add_argument("--trades-filename", help="Trades CSV filename.")
    parser.add_argument("--summary-filename", help="Summary CSV filename.")
    parser.add_argument("--audit-filename", help="Signal audit CSV filename.")
    parser.add_argument("--config-filename", help="Config JSON filename.")
    return parser


def load_config(args: argparse.Namespace) -> StudyConfig:
    config_data: dict[str, Any] = {}
    if args.config_file:
        with args.config_file.open("r", encoding="utf-8") as config_file:
            raw_config = json.load(config_file)
        valid_names = {item.name for item in fields(StudyConfig)}
        config_data = {key: value for key, value in raw_config.items() if key in valid_names}

    merged = asdict(StudyConfig(**config_data))
    cli_fields = (
        "symbols",
        "start_date",
        "end_date",
        "direction_mode",
        "adx_period",
        "atr_period",
        "lookback_top_bars",
        "trend_bars",
        "hold_bars",
        "stop_loss",
        "atr_stop_multiple",
        "trailing_stop_bars",
        "max_symbols",
        "include_incomplete",
        "write_audit",
        "data_dir",
        "output_dir",
        "trades_filename",
        "summary_filename",
        "audit_filename",
        "config_filename",
    )
    for field_name in cli_fields:
        value = getattr(args, field_name, None)
        if value is not None:
            merged[field_name] = str(value) if isinstance(value, Path) else value

    merged["start_date"] = normalize_optional_date(merged.get("start_date"))
    merged["end_date"] = normalize_optional_date(merged.get("end_date"))
    merged["symbols"] = parse_symbol_list(merged["symbols"])
    merged["direction_mode"] = str(merged["direction_mode"]).strip().lower()
    merged["data_dir"] = str(resolve_project_path(merged["data_dir"]))
    merged["output_dir"] = str(resolve_project_path(merged["output_dir"]))

    for int_field in ("adx_period", "atr_period", "lookback_top_bars", "trend_bars", "hold_bars", "trailing_stop_bars"):
        merged[int_field] = int(merged[int_field])
    merged["atr_stop_multiple"] = float(merged["atr_stop_multiple"])
    if merged["max_symbols"] is not None:
        merged["max_symbols"] = int(merged["max_symbols"])

    expanded_symbols = expand_symbols(merged["symbols"], Path(merged["data_dir"]))
    if merged["max_symbols"] is not None:
        expanded_symbols = expanded_symbols[: merged["max_symbols"]]
    merged["symbols"] = expanded_symbols

    config = StudyConfig(**merged)
    validate_config(config)
    return config


def validate_config(config: StudyConfig) -> None:
    if config.start_date is not None:
        parse_utc_date(config.start_date)
    if config.end_date is not None:
        parse_utc_date(config.end_date)
    if config.start_date and config.end_date and parse_utc_date(config.end_date) < parse_utc_date(config.start_date):
        raise ValueError("end_date must be on or after start_date")
    if not config.symbols:
        raise ValueError("At least one symbol is required")
    if config.direction_mode not in VALID_DIRECTION_MODES:
        raise ValueError(f"direction_mode must be one of: {', '.join(sorted(VALID_DIRECTION_MODES))}")
    if config.adx_period <= 1:
        raise ValueError("adx_period must be greater than 1")
    if config.atr_period <= 1:
        raise ValueError("atr_period must be greater than 1")
    if config.lookback_top_bars < 1:
        raise ValueError("lookback_top_bars must be >= 1")
    if config.trend_bars < 1:
        raise ValueError("trend_bars must be >= 1")
    if config.hold_bars < 1:
        raise ValueError("hold_bars must be >= 1")
    if config.atr_stop_multiple <= 0:
        raise ValueError("atr_stop_multiple must be greater than 0")
    if config.trailing_stop_bars < 1:
        raise ValueError("trailing_stop_bars must be >= 1")
    if config.max_symbols is not None and config.max_symbols < 1:
        raise ValueError("max_symbols must be >= 1")
    data_dir = Path(config.data_dir)
    if not data_dir.is_dir():
        raise ValueError(f"data_dir does not exist or is not a directory: {data_dir}")


def list_stored_symbols(data_dir: Path) -> list[str]:
    if not data_dir.is_dir():
        raise ValueError(
            f"data_dir does not exist or is not a directory: {data_dir}"
        )

    connection = open_database_for_read(
        SOURCE_TIMEFRAME,
        data_dir=data_dir,
    )
    try:
        symbols = list_symbols(
            SOURCE_TIMEFRAME,
            data_dir=data_dir,
            connection=connection,
        )
    finally:
        connection.close()

    if not symbols:
        raise ValueError(
            f"No symbols found in the completed "
            f"{SOURCE_TIMEFRAME} database"
        )

    return symbols


def expand_symbols(symbols: list[str], data_dir: Path) -> list[str]:
    if any(symbol in {ALL_SYMBOLS_SENTINEL, "*"} for symbol in symbols):
        expanded = list_stored_symbols(data_dir)
        print(
            f"Default symbol universe: "
            f"{len(expanded):,} stored {SOURCE_TIMEFRAME} symbol(s)"
        )
        return expanded
    return list(dict.fromkeys(symbols))


def load_symbol_ohlcv(
    symbol: str,
    config: StudyConfig,
    *,
    connection,
) -> pd.DataFrame:
    raw = load_raw_candles(
        SOURCE_TIMEFRAME,
        symbol,
        data_dir=config.data_dir,
        connection=connection,
    )

    if raw.empty:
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
        if column not in raw.columns
    ]
    if missing:
        raise ValueError(
            f"{symbol.upper()}@{SOURCE_TIMEFRAME} is missing "
            f"required columns: {missing}. "
            f"Found columns: {list(raw.columns)}"
        )

    times = (
        pd.to_datetime(
            raw["Open time"],
            errors="coerce",
            utc=True,
        )
        .dt.tz_convert(None)
        .dt.normalize()
        .astype("datetime64[ns]")
    )

    loaded = pd.DataFrame({"time": times})
    source_columns = {
        "open": "Open",
        "high": "High",
        "low": "Low",
        "close": "Close",
        "volume": "Volume",
    }

    for output_column in OHLCV_COLUMNS:
        source_column = source_columns[output_column]
        if source_column not in raw.columns:
            loaded[output_column] = np.nan
        else:
            loaded[output_column] = pd.to_numeric(
                raw[source_column],
                errors="coerce",
            ).to_numpy(dtype="float64")

    loaded = loaded.dropna(
        subset=[
            "time",
            "open",
            "high",
            "low",
            "close",
        ]
    )
    loaded = loaded.drop_duplicates(
        subset=["time"],
        keep="last",
    )
    loaded = loaded.sort_values("time")

    ohlc = loaded[
        ["open", "high", "low", "close"]
    ]
    valid_ohlc = (ohlc > 0).all(axis=1)
    valid_ohlc &= (
        loaded["high"] >= loaded["low"]
    )
    valid_ohlc &= (
        loaded["high"]
        >= loaded[["open", "close"]].max(axis=1)
    )
    valid_ohlc &= (
        loaded["low"]
        <= loaded[["open", "close"]].min(axis=1)
    )
    loaded = loaded.loc[valid_ohlc].copy()

    if config.start_date is not None:
        loaded = loaded[
            loaded["time"]
            >= pd.Timestamp(
                parse_utc_date(config.start_date)
            )
        ]

    if config.end_date is not None:
        loaded = loaded[
            loaded["time"]
            <= pd.Timestamp(
                parse_utc_date(config.end_date)
            )
        ]

    loaded = loaded.set_index("time")
    loaded.index.name = "time"
    return loaded.astype("float64")


def minimum_symbol_bars(config: StudyConfig) -> int:
    forward_bars = 1 if config.include_incomplete else config.hold_bars
    return max(
        config.adx_period * 3,
        config.atr_period,
        config.lookback_top_bars + 3,
        config.trailing_stop_bars + 1,
        config.trend_bars + forward_bars + 1,
    )


def true_range_series(df: pd.DataFrame) -> pd.Series:
    high = df["high"].astype(float)
    low = df["low"].astype(float)
    prev_close = df["close"].astype(float).shift(1)
    return pd.concat(
        [
            high - low,
            (high - prev_close).abs(),
            (low - prev_close).abs(),
        ],
        axis=1,
    ).max(axis=1)


def calculate_atr(df: pd.DataFrame, period: int) -> pd.Series:
    if period <= 1:
        raise ValueError("ATR period must be greater than 1")
    atr = true_range_series(df).ewm(alpha=1 / period, adjust=False, min_periods=period).mean()
    return atr.replace([np.inf, -np.inf], np.nan)


def add_atr(df: pd.DataFrame, period: int) -> pd.DataFrame:
    out = df.copy()
    out["ATR"] = calculate_atr(out, period)
    return out


def calculate_adx(df: pd.DataFrame, period: int) -> pd.DataFrame:
    """Causal Wilder-style ADX, +DI, and -DI calculation."""
    if period <= 1:
        raise ValueError("ADX period must be greater than 1")

    out = df.copy()
    high = out["high"].astype(float)
    low = out["low"].astype(float)

    prev_high = high.shift(1)
    prev_low = low.shift(1)

    up_move = high - prev_high
    down_move = prev_low - low

    plus_dm = np.where((up_move > down_move) & (up_move > 0), up_move, 0.0)
    minus_dm = np.where((down_move > up_move) & (down_move > 0), down_move, 0.0)

    atr = calculate_atr(out, period)
    plus_dm_smooth = pd.Series(plus_dm, index=out.index).ewm(
        alpha=1 / period,
        adjust=False,
        min_periods=period,
    ).mean()
    minus_dm_smooth = pd.Series(minus_dm, index=out.index).ewm(
        alpha=1 / period,
        adjust=False,
        min_periods=period,
    ).mean()

    plus_di = 100.0 * plus_dm_smooth / atr.replace(0, np.nan)
    minus_di = 100.0 * minus_dm_smooth / atr.replace(0, np.nan)
    dx_denominator = (plus_di + minus_di).replace(0, np.nan)
    dx = 100.0 * (plus_di - minus_di).abs() / dx_denominator
    adx = dx.ewm(alpha=1 / period, adjust=False, min_periods=period).mean()

    out["ADX"] = adx.replace([np.inf, -np.inf], np.nan)
    out["+DI"] = plus_di.replace([np.inf, -np.inf], np.nan)
    out["-DI"] = minus_di.replace([np.inf, -np.inf], np.nan)
    return out


def add_adx_local_top_thresholds(df: pd.DataFrame, config: StudyConfig) -> pd.DataFrame:
    out = df.copy()
    adx = out["ADX"].to_numpy(dtype="float64")
    n = len(out)

    local_top = np.zeros(n, dtype=bool)
    for idx in range(1, n - 1):
        prev_adx = adx[idx - 1]
        current_adx = adx[idx]
        next_adx = adx[idx + 1]
        if (
            np.isfinite(prev_adx)
            and np.isfinite(current_adx)
            and np.isfinite(next_adx)
            and prev_adx < current_adx
            and next_adx < current_adx
        ):
            local_top[idx] = True

    thresholds = np.full(n, np.nan, dtype="float64")
    source_indices = np.full(n, -1, dtype="int64")
    threshold_ages = np.full(n, np.nan, dtype="float64")
    active_top_indices: list[int] = []

    for idx in range(n):
        # A top at idx - 1 is first known at idx because ADX[idx] confirms it.
        newly_usable_top_idx = idx - 1
        if newly_usable_top_idx >= 0 and local_top[newly_usable_top_idx]:
            active_top_indices.append(newly_usable_top_idx)

        min_source_idx = idx - config.lookback_top_bars
        active_top_indices = [
            top_idx
            for top_idx in active_top_indices
            if min_source_idx <= top_idx < idx
        ]

        if not active_top_indices:
            continue

        best_top_idx = max(active_top_indices, key=lambda top_idx: (adx[top_idx], top_idx))
        thresholds[idx] = adx[best_top_idx]
        source_indices[idx] = best_top_idx
        threshold_ages[idx] = idx - best_top_idx

    source_times: list[str | float] = []
    previous_source = -1
    source_time: str | float = np.nan
    for source_idx in source_indices:
        # Consecutive bars often share the same confirmed top.
        if source_idx != previous_source:
            source_time = np.nan if source_idx < 0 else timestamp_str(out.index[int(source_idx)])
            previous_source = source_idx
        source_times.append(source_time)

    out["adx_local_top"] = local_top
    out["active_adx_threshold"] = thresholds
    out["threshold_source_index"] = source_indices
    out["threshold_source_time"] = source_times
    out["threshold_age_bars"] = threshold_ages
    return out


def finite_positive(value: Any) -> bool:
    return bool(np.isfinite(value) and float(value) > 0)


def direction_for_trend(trend_direction: str | None, direction_mode: str) -> str | None:
    if trend_direction == "UP":
        return "SHORT" if direction_mode == REVERSAL_MODE else "LONG"
    if trend_direction == "DOWN":
        return "LONG" if direction_mode == REVERSAL_MODE else "SHORT"
    return None


def trend_details(
    close_values: np.ndarray,
    signal_idx: int,
    trend_bars: int,
    direction_mode: str,
) -> tuple[float, str | None, str | None]:
    lookback_idx = signal_idx - trend_bars
    if lookback_idx < 0:
        return np.nan, None, None

    current_close = close_values[signal_idx]
    prior_close = close_values[lookback_idx]
    if not finite_positive(current_close) or not finite_positive(prior_close):
        return np.nan, None, None

    trend_return = float(current_close / prior_close - 1.0)
    if trend_return > 0:
        return trend_return * 100.0, "UP", direction_for_trend("UP", direction_mode)
    if trend_return < 0:
        return trend_return * 100.0, "DOWN", direction_for_trend("DOWN", direction_mode)
    return 0.0, "FLAT", None


def trade_return_pct(direction: str, entry_price: float, exit_price: float) -> float:
    raw_return = exit_price / entry_price - 1.0
    if direction == "SHORT":
        raw_return *= -1.0
    return raw_return * 100.0


def initial_hard_stop_price(direction: str, entry_price: float, atr_value: float, atr_multiple: float) -> float:
    if direction == "LONG":
        return float(entry_price - (atr_value * atr_multiple))
    if direction == "SHORT":
        return float(entry_price + (atr_value * atr_multiple))
    raise ValueError(f"Unsupported direction: {direction}")


def rolling_trailing_stop_price(
    direction: str,
    highs: np.ndarray,
    lows: np.ndarray,
    entry_idx: int,
    bar_idx: int,
    trailing_stop_bars: int,
) -> float:
    window_start = bar_idx - trailing_stop_bars
    window_end = bar_idx
    if window_start < entry_idx or window_end <= window_start:
        return np.nan

    if direction == "LONG":
        window = lows[window_start:window_end]
        finite_values = window[np.isfinite(window)]
        return float(finite_values.min()) if len(finite_values) == trailing_stop_bars else np.nan
    if direction == "SHORT":
        window = highs[window_start:window_end]
        finite_values = window[np.isfinite(window)]
        return float(finite_values.max()) if len(finite_values) == trailing_stop_bars else np.nan
    raise ValueError(f"Unsupported direction: {direction}")


def conservative_stop_price(direction: str, hard_stop_price: float, trailing_stop_price: float) -> float:
    if not np.isfinite(trailing_stop_price):
        return float(hard_stop_price)
    if direction == "LONG":
        return float(max(hard_stop_price, trailing_stop_price))
    if direction == "SHORT":
        return float(min(hard_stop_price, trailing_stop_price))
    raise ValueError(f"Unsupported direction: {direction}")


def stop_fill_price(
    direction: str,
    bar_open: float,
    bar_high: float,
    bar_low: float,
    stop_price: float,
) -> float | None:
    if not all(np.isfinite(value) for value in (bar_open, bar_high, bar_low, stop_price)):
        return None
    if direction == "LONG" and bar_low <= stop_price:
        return float(bar_open if bar_open < stop_price else stop_price)
    if direction == "SHORT" and bar_high >= stop_price:
        return float(bar_open if bar_open > stop_price else stop_price)
    return None


def simulate_trade_exit(
    direction: str,
    entry_idx: int,
    planned_exit_idx: int,
    entry_price: float,
    atr_at_signal: float,
    opens: np.ndarray,
    highs: np.ndarray,
    lows: np.ndarray,
    closes: np.ndarray,
    config: StudyConfig,
) -> TradeExit:
    if not config.stop_loss:
        return TradeExit(
            exit_idx=planned_exit_idx,
            exit_price=float(closes[planned_exit_idx]),
            exit_reason="TIME_EXIT",
            stop_price=np.nan,
            hard_stop_price=np.nan,
            trailing_stop_price=np.nan,
        )

    hard_stop_price = initial_hard_stop_price(
        direction,
        entry_price,
        atr_at_signal,
        config.atr_stop_multiple,
    )
    active_trailing_stop = np.nan
    stop_price_at_exit = hard_stop_price

    for bar_idx in range(entry_idx, planned_exit_idx + 1):
        trailing_stop_candidate = rolling_trailing_stop_price(
            direction,
            highs,
            lows,
            entry_idx,
            bar_idx,
            config.trailing_stop_bars,
        )
        if np.isfinite(trailing_stop_candidate):
            if not np.isfinite(active_trailing_stop):
                active_trailing_stop = trailing_stop_candidate
            elif direction == "LONG":
                active_trailing_stop = max(active_trailing_stop, trailing_stop_candidate)
            elif direction == "SHORT":
                active_trailing_stop = min(active_trailing_stop, trailing_stop_candidate)

        stop_price = conservative_stop_price(direction, hard_stop_price, active_trailing_stop)
        fill_price = stop_fill_price(
            direction,
            float(opens[bar_idx]),
            float(highs[bar_idx]),
            float(lows[bar_idx]),
            stop_price,
        )
        if fill_price is not None:
            return TradeExit(
                exit_idx=bar_idx,
                exit_price=fill_price,
                exit_reason="STOP_LOSS",
                stop_price=stop_price,
                hard_stop_price=hard_stop_price,
                trailing_stop_price=active_trailing_stop,
            )
        stop_price_at_exit = stop_price

    return TradeExit(
        exit_idx=planned_exit_idx,
        exit_price=float(closes[planned_exit_idx]),
        exit_reason="TIME_EXIT",
        stop_price=stop_price_at_exit,
        hard_stop_price=hard_stop_price,
        trailing_stop_price=active_trailing_stop,
    )


def audit_row(
    symbol: str,
    df: pd.DataFrame,
    signal_idx: int,
    status: str,
    skip_reason: str,
    trend_return_pct: float,
    trend_direction: str | None,
    intended_direction: str | None,
    has_open_trade: bool,
    has_full_forward_window: bool,
    atr_at_signal: float,
    has_valid_atr: bool,
) -> dict[str, Any]:
    # Keep Pandas' positional bounds diagnostic for direct callers.
    adx_at_signal = df["ADX"].iloc[signal_idx]
    return _audit_row_from_values(
        symbol=symbol,
        signal_time=timestamp_str(df.index[signal_idx]),
        adx_at_signal=float(adx_at_signal),
        adx_threshold=float(df["active_adx_threshold"].iat[signal_idx]),
        threshold_source_time=df["threshold_source_time"].iat[signal_idx],
        threshold_age_bars=int(df["threshold_age_bars"].iat[signal_idx]),
        trend_return_pct=trend_return_pct,
        trend_direction=trend_direction,
        intended_direction=intended_direction,
        has_open_trade=has_open_trade,
        has_full_forward_window=has_full_forward_window,
        atr_at_signal=atr_at_signal,
        has_valid_atr=has_valid_atr,
        status=status,
        skip_reason=skip_reason,
    )


def _audit_row_from_values(
    *,
    symbol: str,
    signal_time: str,
    adx_at_signal: float,
    adx_threshold: float,
    threshold_source_time: str | float,
    threshold_age_bars: int,
    trend_return_pct: float,
    trend_direction: str | None,
    intended_direction: str | None,
    has_open_trade: bool,
    has_full_forward_window: bool,
    atr_at_signal: float,
    has_valid_atr: bool,
    status: str = "SKIPPED",
    skip_reason: str = "",
) -> dict[str, Any]:
    return {
        "symbol": symbol,
        "signal_time": signal_time,
        "status": status,
        "skip_reason": skip_reason,
        "adx_at_signal": adx_at_signal,
        "adx_threshold": adx_threshold,
        "threshold_source_time": threshold_source_time,
        "threshold_age_bars": threshold_age_bars,
        "trend_60b_return_pct": trend_return_pct,
        "trend_direction": trend_direction,
        "intended_direction": intended_direction,
        "has_open_trade": bool(has_open_trade),
        "has_full_forward_window": bool(has_full_forward_window),
        "atr_at_signal": atr_at_signal,
        "has_valid_atr": bool(has_valid_atr),
    }


def run_symbol_backtest(symbol: str, ohlcv: pd.DataFrame, config: StudyConfig) -> SymbolRunResult:
    analyzed = calculate_adx(ohlcv, config.adx_period)
    analyzed = add_atr(analyzed, config.atr_period)
    analyzed = add_adx_local_top_thresholds(analyzed, config)

    times = analyzed.index
    opens = analyzed["open"].to_numpy(dtype="float64")
    highs = analyzed["high"].to_numpy(dtype="float64")
    lows = analyzed["low"].to_numpy(dtype="float64")
    closes = analyzed["close"].to_numpy(dtype="float64")
    adx = analyzed["ADX"].to_numpy(dtype="float64")
    atr = analyzed["ATR"].to_numpy(dtype="float64")
    thresholds = analyzed["active_adx_threshold"].to_numpy(dtype="float64")
    source_times = analyzed["threshold_source_time"].array
    threshold_ages = analyzed["threshold_age_bars"].to_numpy()
    bar_count = len(analyzed)

    trades: list[dict[str, Any]] = []
    audit_rows: list[dict[str, Any]] = []
    open_trade_exit_idx: int | None = None

    for signal_idx in range(1, bar_count):
        adx_prev = adx[signal_idx - 1]
        adx_now = adx[signal_idx]
        threshold = thresholds[signal_idx]
        if not (np.isfinite(adx_prev) and np.isfinite(adx_now) and np.isfinite(threshold)):
            continue
        if not (adx_prev < threshold and adx_now >= threshold):
            continue

        trend_return_pct, trend_direction, intended_direction = trend_details(
            closes,
            signal_idx,
            config.trend_bars,
            config.direction_mode,
        )
        atr_now = atr[signal_idx]
        atr_at_signal = float(atr_now) if np.isfinite(atr_now) else np.nan
        has_valid_atr = finite_positive(atr_at_signal)
        entry_idx = signal_idx + 1
        planned_exit_idx = entry_idx + config.hold_bars - 1
        has_entry_bar = entry_idx < bar_count
        has_full_forward_window = bool(has_entry_bar and planned_exit_idx < bar_count)
        has_open_trade = bool(open_trade_exit_idx is not None and signal_idx < open_trade_exit_idx)

        audit = _audit_row_from_values(
            symbol=symbol,
            signal_time=timestamp_str(times[signal_idx]),
            adx_at_signal=float(adx_now),
            adx_threshold=float(threshold),
            threshold_source_time=source_times[signal_idx],
            threshold_age_bars=int(threshold_ages[signal_idx]),
            trend_return_pct=trend_return_pct,
            trend_direction=trend_direction,
            intended_direction=intended_direction,
            has_open_trade=has_open_trade,
            has_full_forward_window=has_full_forward_window,
            atr_at_signal=atr_at_signal,
            has_valid_atr=has_valid_atr,
        )
        audit_rows.append(audit)

        if not np.isfinite(trend_return_pct):
            audit["skip_reason"] = "trend_return_unavailable"
        elif intended_direction is None:
            audit["skip_reason"] = "flat_60b_trend"
        elif has_open_trade:
            audit["skip_reason"] = "open_trade"
        elif not has_entry_bar:
            audit["skip_reason"] = "no_entry_bar"
        elif not has_full_forward_window and not config.include_incomplete:
            audit["skip_reason"] = "incomplete_forward_window"
        elif config.stop_loss and not has_valid_atr:
            audit["skip_reason"] = "atr_unavailable"
        else:
            exit_idx = planned_exit_idx if has_full_forward_window else bar_count - 1
            entry_price = float(opens[entry_idx])
            hard_stop_price = np.nan
            if config.stop_loss and finite_positive(entry_price):
                hard_stop_price = initial_hard_stop_price(
                    intended_direction,
                    entry_price,
                    atr_at_signal,
                    config.atr_stop_multiple,
                )
            if not finite_positive(entry_price):
                audit["skip_reason"] = "invalid_entry_or_exit_price"
            elif config.stop_loss and not finite_positive(hard_stop_price):
                audit["skip_reason"] = "invalid_hard_stop_price"
            else:
                trade_exit = simulate_trade_exit(
                    intended_direction,
                    entry_idx,
                    exit_idx,
                    entry_price,
                    atr_at_signal,
                    opens,
                    highs,
                    lows,
                    closes,
                    config,
                )
                exit_idx = trade_exit.exit_idx
                exit_price = trade_exit.exit_price
                if not finite_positive(exit_price):
                    audit["skip_reason"] = "invalid_entry_or_exit_price"
                    continue
                return_pct = trade_return_pct(intended_direction, entry_price, exit_price)
                bars_held = int(exit_idx - entry_idx + 1)
                trade_record = {
                    "symbol": symbol,
                    "signal_time": audit["signal_time"],
                    "entry_time": timestamp_str(times[entry_idx]),
                    "exit_time": timestamp_str(times[exit_idx]),
                    "direction": intended_direction,
                    "entry_price": entry_price,
                    "exit_price": exit_price,
                    "exit_reason": trade_exit.exit_reason,
                    "return_pct": return_pct,
                    "pnl_per_100_usdt": return_pct,
                    "bars_held": bars_held,
                    "is_complete": bool(has_full_forward_window),
                    "atr_at_signal": atr_at_signal,
                    "hard_stop_price": trade_exit.hard_stop_price,
                    "trailing_stop_price": trade_exit.trailing_stop_price,
                    "final_stop_price": trade_exit.stop_price,
                    "stop_loss_enabled": bool(config.stop_loss),
                    "adx_at_signal": audit["adx_at_signal"],
                    "adx_threshold": audit["adx_threshold"],
                    "threshold_source_time": audit["threshold_source_time"],
                    "threshold_age_bars": audit["threshold_age_bars"],
                    "trend_60b_return_pct": trend_return_pct,
                    "trend_direction": trend_direction,
                    "signal_bar_close": float(closes[signal_idx]),
                    "entry_bar_open": entry_price,
                    "exit_bar_open": float(opens[exit_idx]),
                    "exit_bar_high": float(highs[exit_idx]),
                    "exit_bar_low": float(lows[exit_idx]),
                    "exit_bar_close": float(closes[exit_idx]),
                }
                trades.append(trade_record)
                open_trade_exit_idx = exit_idx
                audit["status"] = "TRADED"

    return SymbolRunResult(
        trades=trades,
        audit_rows=audit_rows,
        local_top_count=int(analyzed["adx_local_top"].sum()),
        valid_adx_rows=int(analyzed["ADX"].notna().sum()),
    )


def initialize_csv(path: Path, columns: list[str]) -> None:
    pd.DataFrame(columns=columns).to_csv(path, index=False)


def append_csv_records(path: Path, records: list[dict[str, Any]], columns: list[str]) -> None:
    if not records:
        return
    frame = pd.DataFrame.from_records(records)
    frame = frame.reindex(columns=columns)
    frame.to_csv(path, mode="a", header=False, index=False)


def mean_or_nan(series: pd.Series) -> float:
    value = pd.to_numeric(series, errors="coerce").mean()
    return np.nan if pd.isna(value) else float(value)


def median_or_nan(series: pd.Series) -> float:
    value = pd.to_numeric(series, errors="coerce").median()
    return np.nan if pd.isna(value) else float(value)


def summary_row(symbol: str, group: pd.DataFrame) -> dict[str, Any]:
    returns = pd.to_numeric(group["return_pct"], errors="coerce")
    pnl = pd.to_numeric(group["pnl_per_100_usdt"], errors="coerce")
    long_returns = pd.to_numeric(group.loc[group["direction"] == "LONG", "return_pct"], errors="coerce")
    short_returns = pd.to_numeric(group.loc[group["direction"] == "SHORT", "return_pct"], errors="coerce")
    trades = int(len(group))

    return {
        "symbol": symbol,
        "trades": trades,
        "win_rate_pct": float((returns > 0).mean() * 100.0) if trades else np.nan,
        "average_return_pct": mean_or_nan(returns),
        "median_return_pct": median_or_nan(returns),
        "total_return_pct_sum": float(returns.sum()) if trades else np.nan,
        "average_pnl_per_100_usdt": mean_or_nan(pnl),
        "total_pnl_per_100_usdt": float(pnl.sum()) if trades else np.nan,
        "long_trades": int((group["direction"] == "LONG").sum()),
        "short_trades": int((group["direction"] == "SHORT").sum()),
        "long_avg_return_pct": mean_or_nan(long_returns),
        "short_avg_return_pct": mean_or_nan(short_returns),
        "stop_loss_trades": int((group["exit_reason"] == "STOP_LOSS").sum()) if "exit_reason" in group else 0,
        "time_exit_trades": int((group["exit_reason"] == "TIME_EXIT").sum()) if "exit_reason" in group else trades,
        "best_trade_pct": float(returns.max()) if returns.notna().any() else np.nan,
        "worst_trade_pct": float(returns.min()) if returns.notna().any() else np.nan,
        "average_atr_at_signal": mean_or_nan(group["atr_at_signal"]) if "atr_at_signal" in group else np.nan,
        "average_adx_at_signal": mean_or_nan(group["adx_at_signal"]),
        "average_threshold_adx": mean_or_nan(group["adx_threshold"]),
        "average_trend_60b_return_pct": mean_or_nan(group["trend_60b_return_pct"]),
    }


def build_summary(trades: pd.DataFrame) -> pd.DataFrame:
    if trades.empty:
        return pd.DataFrame(columns=SUMMARY_COLUMNS)

    normalized = trades.copy()
    rows = [summary_row("ALL", normalized)]
    for symbol, group in normalized.groupby("symbol", dropna=False):
        rows.append(summary_row(str(symbol), group))

    summary = pd.DataFrame.from_records(rows).reindex(columns=SUMMARY_COLUMNS)
    summary["_sort_key"] = np.where(summary["symbol"] == "ALL", "", summary["symbol"].astype(str))
    summary = summary.sort_values("_sort_key", kind="stable").drop(columns="_sort_key")
    return summary


def write_config(config: StudyConfig, path: Path) -> None:
    payload = asdict(config)
    payload["script"] = str(Path(__file__).resolve())
    payload["generated_at_utc"] = datetime.now(timezone.utc).isoformat()
    with path.open("w", encoding="utf-8") as config_file:
        json.dump(payload, config_file, indent=2)


def output_paths(config: StudyConfig) -> dict[str, Path]:
    output_dir = Path(config.output_dir)
    return {
        "trades": output_dir / config.trades_filename,
        "summary": output_dir / config.summary_filename,
        "audit": output_dir / config.audit_filename,
        "config": output_dir / config.config_filename,
    }


def print_summary_preview(summary: pd.DataFrame) -> None:
    if summary.empty:
        print("No completed trade rows were available for summary metrics.")
        return

    display_columns = [
        "symbol",
        "trades",
        "win_rate_pct",
        "average_return_pct",
        "median_return_pct",
        "total_pnl_per_100_usdt",
    ]
    formatters = {
        "win_rate_pct": "{:.2f}".format,
        "average_return_pct": "{:.2f}".format,
        "median_return_pct": "{:.2f}".format,
        "total_pnl_per_100_usdt": "{:.2f}".format,
    }
    print("\nSummary preview:")
    print(summary.head(12)[display_columns].to_string(index=False, formatters=formatters))


def print_individual_trade_sets(trades: pd.DataFrame, config: StudyConfig, processed_count: int) -> None:
    """Rank closed outcomes even when incomplete trades are included in the CSV."""
    complete = trades.loc[trades["is_complete"].eq(True), ["symbol", "return_pct"]].copy()
    complete["return_pct"] = pd.to_numeric(complete["return_pct"], errors="coerce")
    complete = complete.loc[np.isfinite(complete["return_pct"])]
    individual = complete.groupby("symbol", as_index=False).agg(
        completed_count=("return_pct", "size"),
        mean_return_pct=("return_pct", "mean"),
        median_return_pct=("return_pct", "median"),
    ).assign(
        direction_mode=config.direction_mode,
        adx_period=config.adx_period,
        atr_period=config.atr_period,
        lookback_top_bars=config.lookback_top_bars,
        trend_bars=config.trend_bars,
        hold_bars=config.hold_bars,
        stop_loss=config.stop_loss,
        atr_stop_multiple=config.atr_stop_multiple,
        trailing_stop_bars=config.trailing_stop_bars,
    )
    print("Individual rankings exclude incomplete trades and the pooled ALL summary.")
    print_top_individual_sets(individual, {
        "symbol": "Symbol",
        "direction_mode": "Mode",
        "adx_period": "ADX",
        "atr_period": "ATR",
        "lookback_top_bars": "Top lookback",
        "trend_bars": "Trend (bars)",
        "hold_bars": "Hold (bars)",
        "stop_loss": "Stop loss",
        "atr_stop_multiple": "ATR stop",
        "trailing_stop_bars": "Trail (bars)",
    }, generated_count=processed_count)


def run_study(config: StudyConfig) -> dict[str, Any]:
    paths = output_paths(config)
    output_dir = Path(config.output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)

    initialize_csv(paths["trades"], TRADE_COLUMNS)
    if config.write_audit:
        initialize_csv(paths["audit"], AUDIT_COLUMNS)
    write_config(config, paths["config"])

    total_trades = 0
    total_audit_rows = 0
    processed_symbols: list[str] = []
    skipped_symbols: list[dict[str, str]] = []
    min_bars = minimum_symbol_bars(config)
    source_connection = open_database_for_read(
        SOURCE_TIMEFRAME,
        data_dir=config.data_dir,
    )
    try:
        for symbol_number, symbol in enumerate(config.symbols, start=1):
            print(f"[{symbol_number:,}/{len(config.symbols):,}] Loading {symbol}...")
            try:
                ohlcv = load_symbol_ohlcv(
                    symbol,
                    config,
                    connection=source_connection,
                )
            except (FileNotFoundError, ValueError, OSError) as error:
                skipped_symbols.append({"symbol": symbol, "reason": str(error)})
                print(f"  {symbol}: skipped ({error})")
                continue

            if len(ohlcv) < min_bars:
                reason = f"insufficient bars after cleaning/filtering: {len(ohlcv):,} < {min_bars:,}"
                skipped_symbols.append({"symbol": symbol, "reason": reason})
                print(f"  {symbol}: skipped ({reason})")
                continue

            try:
                result = run_symbol_backtest(symbol, ohlcv, config)
            except (ValueError, FloatingPointError) as error:
                skipped_symbols.append({"symbol": symbol, "reason": str(error)})
                print(f"  {symbol}: skipped ({error})")
                continue

            append_csv_records(paths["trades"], result.trades, TRADE_COLUMNS)
            if config.write_audit:
                append_csv_records(paths["audit"], result.audit_rows, AUDIT_COLUMNS)
            processed_symbols.append(symbol)
            total_trades += len(result.trades)
            total_audit_rows += len(result.audit_rows)
            print(
                f"  {symbol}: {len(ohlcv):,} bar(s), "
                f"{result.valid_adx_rows:,} valid ADX row(s), "
                f"{result.local_top_count:,} local top(s), "
                f"{len(result.audit_rows):,} signal row(s), {len(result.trades):,} trade(s)"
            )

    finally:
        source_connection.close()

    trades = pd.read_csv(paths["trades"])
    summary = build_summary(trades)
    summary.to_csv(paths["summary"], index=False)

    print(f"\nProcessed {len(processed_symbols):,} symbol(s).")
    print(f"Skipped {len(skipped_symbols):,} symbol(s).")
    print(f"Generated {total_audit_rows:,} signal audit row(s).")
    print(f"Generated {total_trades:,} trade row(s).")
    print_summary_preview(summary)

    print("\nOutput files:")
    print(f"  trades:  {paths['trades']}")
    print(f"  summary: {paths['summary']}")
    if config.write_audit:
        print(f"  audit:   {paths['audit']}")
    print(f"  config:  {paths['config']}")
    print_individual_trade_sets(trades, config, len(processed_symbols))

    return {
        "paths": paths,
        "processed_symbols": processed_symbols,
        "skipped_symbols": skipped_symbols,
        "total_trades": total_trades,
        "total_audit_rows": total_audit_rows,
    }


def main() -> None:
    configure_output_encoding()
    parser = build_parser()
    args = parser.parse_args()
    config = load_config(args)
    run_study(config)


if __name__ == "__main__":
    main()
