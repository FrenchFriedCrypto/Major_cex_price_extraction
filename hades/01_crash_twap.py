#!/usr/bin/env python3
"""Study altcoin crash-low retests and split open-price entries.

This script reads UTC daily Binance OHLCV data from the completed 1-day
DuckDB database, finds
BTC/ETH crash events, tracks how many eligible altcoins later retest their own
crash-window lows, and simulates equal-notional entries across consecutive
daily opens after breadth thresholds are reached.
The research altcoin universe is selected from distinct symbols in batches.db
across all batches; benchmarks are included independently of batch membership.
Research loads completed candles for all selected symbols in one read-only
query, then applies the study's date range and warm-up period.

The event is known after the benchmark daily close on the trigger date. Retest
breadth and split open entries only use dates after that trigger date by
default.
After a breadth threshold is reached, late retesters can be admitted for a
configurable post-signal window and each candidate uses its own activation date
to determine the first open-entry slice.

By default the CLI runs the parameter sweep and writes a DuckDB artifact.
Only parameter sets with at least 100 closed trades across all events are
published, including their associated trade, fill and event evidence.
Edit the sweep defaults below to change the research grid. Use --single-config
for legacy CSV output or the separate live subcommand for shortlist evaluation.
"""

from __future__ import annotations

import argparse
import hashlib
import importlib.util
import itertools
import json
import math
import os
import pickle
import re
import sqlite3
import statistics
import sys
import tempfile
from uuid import uuid4
from collections import Counter, defaultdict
from concurrent.futures import FIRST_COMPLETED, ProcessPoolExecutor, wait
from contextlib import closing
from dataclasses import asdict, dataclass, field, replace
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from time import monotonic
from typing import Any, ClassVar

import duckdb
import numpy as np
import pandas as pd

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from lib_candle import (  # noqa: E402
    CandleStoreError,
    db_path_for_interval,
    load_raw_candles,
    normalize_symbol,
    open_database_for_read,
)
from source_profile import resolve_profile  # noqa: E402

RESEARCH_DIR = Path(__file__).resolve().parent
if str(RESEARCH_DIR) not in sys.path:
    sys.path.insert(0, str(RESEARCH_DIR))
from core.crash_twap_identity import (  # noqa: E402
    identity_number as _canonical_identity_number,
    parameter_id as _canonical_parameter_id,
)
from core.research_transaction_adapters import (  # noqa: E402
    CRASH_FILL_EXTENSIONS,
    CRASH_TRADE_EXTENSIONS,
    canonical_crash_trades,
)
from core.transaction_csv import (  # noqa: E402
    FILL_CORE_COLUMNS,
    FILL_NUMERIC_COLUMNS,
    TRADE_CORE_COLUMNS,
    TRADE_NUMERIC_COLUMNS,
    compact_stable_id,
    prepare_fill_frame,
    prepare_trade_frame,
    stable_id,
    write_fill_csv,
    write_trade_csv,
)
from core.mae_metrics import CandleLows  # noqa: E402
# =============================================================================
# EDITABLE SETTINGS
# =============================================================================

# Research source: completed daily candles and distinct historical batch members.
DEFAULT_DATA_DIR = PROJECT_ROOT / "Strategies" / "data"
RESEARCH_PROFILE = resolve_profile("crypto")
DEFAULT_BATCHES_DB = RESEARCH_PROFILE.batch_db
DEFAULT_OUTPUT_DIR = PROJECT_ROOT / "regime research" / "output"

# CLI study period and universe. None ends the study yesterday (UTC).
START_DATE = "2020-01-01"
END_DATE = None
BENCHMARK_SYMBOLS = ("BTCUSDT", "ETHUSDT")

# Benchmark rolling return: negative thresholds represent crash triggers.
# Spike TWAP uses the positive magnitudes of the same thresholds.
CRASH_WINDOW_DAYS = (30, 60)
CRASH_THRESHOLDS = (-0.25, -0.35, -0.5)

# Rank altcoins by quote volume on the benchmark trigger day; test each top N.
CRASH_DAY_VOLUME_TOP_N = (10, 20)

# Retest the altcoin crash-window low within the specified tolerance and period.
RETEST_WINDOW_DAYS = (60, 90)
RETEST_TOLERANCES = (0.02, 0.05)
# Fraction of eligible altcoins that must retest before a breadth signal.
BREADTH_THRESHOLDS = (0.60,)
# Days after the breadth signal during which late retesters may join.
POST_SIGNAL_CANDIDATE_WINDOW_DAYS = (3, 7)

# Enter at daily opens after candidate activation, split across consecutive days.
OPEN_ENTRY_DELAY_DAYS = (1, 3)
OPEN_ENTRY_SPLIT_DAYS = (1, 3, 7)
# Forward return horizons in calendar days.
FORWARD_WINDOWS = (60, 90)

# Maximum sweep processes and automatic DuckDB threads per worker.
DEFAULT_SWEEP_WORKERS = 20
DEFAULT_DUCKDB_WORKER_THREADS = 5

# =============================================================================
# INTERNAL CONFIGURATION (shared with live replay; not sweep tuning settings)
# =============================================================================

SOURCE_TIMEFRAME = "1d"
ARTIFACT_SCHEMA_VERSION = 3
METHODOLOGY_VERSION = "crash-twap-1"
MIN_CLOSED_TRADES = 100


@dataclass
class StudyConfig:
    """Resolved scalar study settings, shared by research and live replay."""

    event_name: ClassVar[str] = "crash"
    methodology_version: ClassVar[str] = METHODOLOGY_VERSION
    is_spike: ClassVar[bool] = False
    start_date: str
    end_date: str
    benchmark_symbols: list[str]
    crash_window_days: int = 30
    crash_threshold: float = -0.30
    crash_day_volume_top_n: int = 50
    retest_window_days: int = 180
    retest_tolerances: list[float] = field(default_factory=lambda: [0.01, 0.02])
    breadth_thresholds: list[float] = field(default_factory=lambda: [0.60,])
    post_signal_candidate_window_days: int = 7
    open_entry_delay_days: int = 1
    open_entry_split_days: int = 3
    forward_windows: list[int] = field(default_factory=lambda: [60, 90])
    allow_overlapping_events: bool = False
    fill_missing_prices: bool = False
    return_mode: str = "simple"
    basket_notional: float = 10000.0
    exclude_symbols: list[str] = field(default_factory=list)
    include_activation_date_in_open_entry: bool = False
    data_dir: str = str(DEFAULT_DATA_DIR)
    output_dir: str = str(DEFAULT_OUTPUT_DIR)
    crash_events_filename: str = "crash_events.csv"
    eligible_universe_filename: str = "eligible_universe.csv"
    retest_breadth_timeline_filename: str = "retest_breadth_timeline.csv"
    breadth_signals_filename: str = "breadth_signals.csv"
    open_entries_filename: str = "open_split_entries.csv"
    trade_returns_filename: str = "trade_returns.csv"
    summary_filename: str = "summary.csv"
    skip_log_filename: str = "skip_log.csv"
    config_filename: str = "config.json"
    sanity_check: bool = False
    sanity_check_rows: int = 5
    batches_db: str = str(DEFAULT_BATCHES_DB)

    @property
    def strategy_id(self) -> str:
        return f"buy_after_{self.event_name}_split_entry"


@dataclass
class SpikeStudyConfig(StudyConfig):
    """Upper-tail research variant; legacy field names preserve the shared schema."""

    event_name: ClassVar[str] = "spike"
    methodology_version: ClassVar[str] = "spike-twap-1"
    is_spike: ClassVar[bool] = True
    crash_threshold: float = 0.30
    output_dir: str = str(DEFAULT_OUTPUT_DIR / "spike_twap")
    crash_events_filename: str = "spike_events.csv"


@dataclass
class ResolvedStudyConfig(StudyConfig):
    """Run input with a universe resolved from batches or a frozen artifact."""

    universe_symbols: list[str] = field(kw_only=True)


@dataclass
class ResolvedSpikeStudyConfig(SpikeStudyConfig, ResolvedStudyConfig):
    """Resolved upper-tail study input."""


def resolved_settings(config: ResolvedStudyConfig) -> dict[str, Any]:
    """Preserve the artifact wire format used by shortlist and combined readers."""
    settings = asdict(config)
    settings["altcoins"] = settings.pop("universe_symbols")
    return settings


def restore_resolved_config(settings: dict[str, Any], *, is_spike: bool = False) -> ResolvedStudyConfig:
    values = dict(settings)
    values["universe_symbols"] = values.pop("altcoins")
    cls = ResolvedSpikeStudyConfig if is_spike else ResolvedStudyConfig
    return cls(**values)


# Research-only defaults. Keep StudyConfig scalar so live replay, combined
# studies and individual sweep workers can continue using the same contract.
SWEEP_GRID_DEFAULTS: dict[str, list[int | float]] = {
    "open_entry_split_days": list(OPEN_ENTRY_SPLIT_DAYS),
    "open_entry_delay_days": list(OPEN_ENTRY_DELAY_DAYS),
    "crash_threshold": list(CRASH_THRESHOLDS),
    "crash_window_days": list(CRASH_WINDOW_DAYS),
    "crash_day_volume_top_n": list(CRASH_DAY_VOLUME_TOP_N),
    "retest_window_days": list(RETEST_WINDOW_DAYS),
    "post_signal_candidate_window_days": list(POST_SIGNAL_CANDIDATE_WINDOW_DAYS),
}
SWEEP_LIST_DEFAULTS: dict[str, list[int | float]] = {
    "retest_tolerances": list(RETEST_TOLERANCES),
    "breadth_thresholds": list(BREADTH_THRESHOLDS),
    "forward_windows": list(FORWARD_WINDOWS),
}
SWEEP_LIST_FIELDS = tuple(SWEEP_LIST_DEFAULTS)


def default_sweep_values(name: str, config_type: type[StudyConfig]) -> list[int | float]:
    values = (SWEEP_GRID_DEFAULTS if name in SWEEP_GRID_DEFAULTS else SWEEP_LIST_DEFAULTS)[name]
    if name == "crash_threshold" and config_type.is_spike:
        return [abs(value) for value in values]
    return list(values)


SWEEP_INT_FIELDS = frozenset({
    "open_entry_split_days", "open_entry_delay_days", "crash_window_days",
    "crash_day_volume_top_n", "retest_window_days",
    "post_signal_candidate_window_days", "forward_windows",
})


@dataclass
class SweepConfig:
    base: ResolvedStudyConfig
    grids: dict[str, list[int | float]]
    artifact_path: Path

    @property
    def scalar_count(self) -> int:
        return math.prod(len(values) for values in self.grids.values())

    @property
    def combination_count(self) -> int:
        return self.scalar_count * math.prod(
            len(getattr(self.base, name)) for name in SWEEP_LIST_FIELDS
        )


class CandleSnapshot(dict):
    """One frozen run input, including failures recorded during source loading."""

    def __init__(self, *args, coverage=None, fingerprint=None, run_id=None, **kwargs):
        super().__init__(*args, **kwargs)
        self.coverage = coverage or {}
        self.fingerprint = fingerprint
        self.run_id = run_id


def _identity_number(value: int | float) -> str:
    return _canonical_identity_number(value)


def parameter_id(config: ResolvedStudyConfig, benchmark: str, tolerance: float,
                 breadth: float, horizon: int) -> str:
    """Semantic evaluation identity, independent of run dates and source snapshot."""
    identity = _canonical_parameter_id({
        **{name: getattr(config, name) for name in SWEEP_GRID_DEFAULTS},
        "methodology_version": config.methodology_version,
        "source_timeframe": SOURCE_TIMEFRAME,
        "benchmark_symbol": benchmark,
        "retest_tolerance": tolerance,
        "breadth_threshold": breadth,
        "forward_window_days": horizon,
        "altcoins": config.universe_symbols,
        "exclude_symbols": config.exclude_symbols,
        "allow_overlapping_events": config.allow_overlapping_events,
        "fill_missing_prices": config.fill_missing_prices,
        "return_mode": config.return_mode,
        "basket_notional": config.basket_notional,
        "include_activation_date_in_open_entry": config.include_activation_date_in_open_entry,
    })
    return identity.replace("crash-twap-", "spike-twap-", 1) if config.is_spike else identity


def _parameter_id_for(config, identities, benchmark, tolerance, breadth, horizon):
    """Reuse identities only within one effective sweep configuration."""
    key = (benchmark, tolerance, breadth, horizon)
    if key not in identities:
        identities[key] = parameter_id(config, *key)
    return identities[key]


def shared_event_id(event: dict[str, Any], config: StudyConfig) -> str:
    return stable_id(f"{config.event_name}-twap-event", config.methodology_version,
                     event["benchmark_symbol"], event["crash_trigger_date"],
                     config.crash_window_days, _identity_number(config.crash_threshold))


def universe_id(event_id: str, top_n: int) -> str:
    return stable_id("crash-twap-universe", event_id, top_n)


def eligibility_group_id(config: StudyConfig) -> str:
    return stable_id(f"{config.event_name}-twap-eligibility", config.methodology_version,
                     config.crash_window_days, _identity_number(config.crash_threshold),
                     config.crash_day_volume_top_n)


def retest_group_id(universe_key: str, days: int, tolerance: float) -> str:
    return stable_id("crash-twap-retest", universe_key, days, _identity_number(tolerance))


CRASH_EVENT_COLUMNS = [
    "crash_event_id",
    "benchmark_symbol",
    "crash_trigger_date",
    "benchmark_crash_window_start",
    "benchmark_crash_window_end",
    "crash_window_days",
    "benchmark_start_close",
    "benchmark_trigger_close",
    "benchmark_crash_return_pct",
    "crash_threshold_pct",
    "allow_overlapping_events",
]

ELIGIBLE_UNIVERSE_COLUMNS = [
    "crash_event_id",
    "benchmark_symbol",
    "crash_trigger_date",
    "altcoin_symbol",
    "crash_day_quote_volume",
    "crash_day_volume_rank",
    "crash_day_volume_top_n",
    "denominator_member",
    "eligible_altcoin_count",
    "benchmark_crash_return_pct",
    "benchmark_crash_window_start",
    "benchmark_crash_window_end",
    "alt_crash_low",
    "alt_crash_low_date",
    "alt_close_on_trigger_date",
    "eligibility_status",
]

RETEST_TIMELINE_COLUMNS = [
    "crash_event_id",
    "benchmark_symbol",
    "crash_trigger_date",
    "retest_tolerance",
    "date",
    "days_from_crash",
    "unique_retested_altcoins",
    "eligible_altcoin_count",
    "retest_breadth",
    "retest_breadth_pct",
]

BREADTH_SIGNAL_COLUMNS = [
    "signal_id",
    "crash_event_id",
    "benchmark_symbol",
    "crash_trigger_date",
    "retest_tolerance",
    "breadth_threshold",
    "signal_date",
    "days_from_crash_to_signal",
    "unique_retested_altcoins_at_signal",
    "eligible_altcoin_count",
    "retest_breadth_at_signal",
    "retest_breadth_pct_at_signal",
    "candidate_inclusion_end_date",
    "candidates_count",
]

OPEN_ENTRY_COLUMNS = [
    "signal_id",
    "crash_event_id",
    "benchmark_symbol",
    "crash_trigger_date",
    "altcoin_symbol",
    "retest_tolerance",
    "breadth_threshold",
    "signal_date",
    "first_retest_date",
    "candidate_activation_date",
    "entry_start_date",
    "entry_end_date",
    "entry_requested_days",
    "entry_filled_days",
    "alt_crash_low_date",
    "alt_crash_low",
    "fill_status",
    "skip_reason",
    "entry_date",
    "entry_price",
    "entry_avg_open",
    "entry_open_prices",
    "entry_min_low",
    "entry_max_high",
    "days_from_signal_to_entry",
    "days_from_crash_to_entry",
    "candidate_notional",
    "filled_basket_notional",
]

TRADE_RETURN_COLUMNS = [
    "signal_id",
    "crash_event_id",
    "benchmark_symbol",
    "crash_trigger_date",
    "altcoin_symbol",
    "retest_tolerance",
    "breadth_threshold",
    "signal_date",
    "entry_date",
    "entry_start_date",
    "entry_end_date",
    "entry_filled_days",
    "entry_price",
    "forward_window_days",
    "exit_date",
    "exit_close",
    "return_pct",
    "mae_pct",
    "candidate_notional",
    "filled_basket_notional",
]

SUMMARY_COLUMNS = [
    "benchmark_symbol",
    "crash_trigger_date",
    "retest_tolerance",
    "breadth_threshold",
    "forward_window_days",
    "candidates_count",
    "filled_count",
    "returned_filled_count",
    "missing_exit_count",
    "skipped_entry_unavailable_count",
    "fill_rate_pct",
    "average_return_pct",
    "median_return_pct",
    "win_rate_pct",
    "equal_weight_filled_basket_return_pct",
    "equal_weight_candidate_basket_return_pct",
    "min_return_pct",
    "max_return_pct",
    "average_days_from_crash_to_signal",
    "average_days_from_signal_to_entry",
    "average_days_from_crash_to_entry",
]

SKIP_COLUMNS = [
    "stage",
    "crash_event_id",
    "benchmark_symbol",
    "crash_trigger_date",
    "altcoin_symbol",
    "retest_tolerance",
    "breadth_threshold",
    "signal_date",
    "forward_window_days",
    "skip_reason",
]

OHLCV_COLUMNS = ["open", "high", "low", "close", "volume"]


def configure_output_encoding() -> None:
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(encoding="utf-8", errors="replace")


def utc_yesterday() -> str:
    return (datetime.now(timezone.utc).date() - timedelta(days=1)).isoformat()


def parse_symbol_list(value: str | list[str] | tuple[str, ...]) -> list[str]:
    if isinstance(value, (list, tuple)):
        raw_items = value
    else:
        raw_items = str(value).replace(";", ",").split(",")
    symbols = [str(item).strip().upper() for item in raw_items if str(item).strip()]
    return list(dict.fromkeys(symbols))


def parse_float_list(value: str | list[float] | tuple[float, ...]) -> list[float]:
    if isinstance(value, (list, tuple)):
        raw_items = value
    else:
        raw_items = str(value).replace(";", ",").split(",")
    return [float(item) for item in raw_items if str(item).strip()]


def parse_int_list(value: str | list[int] | tuple[int, ...]) -> list[int]:
    if isinstance(value, (list, tuple)):
        raw_items = value
    else:
        raw_items = str(value).replace(";", ",").split(",")
    return [int(item) for item in raw_items if str(item).strip()]


def parse_utc_date(value: str) -> date:
    try:
        return datetime.strptime(value, "%Y-%m-%d").date()
    except ValueError as error:
        raise argparse.ArgumentTypeError(f"Expected YYYY-MM-DD date, got {value!r}") from error


def date_str(value: Any) -> str:
    if pd.isna(value):
        return ""
    return pd.Timestamp(value).date().isoformat()


def build_parser(config_type: type[StudyConfig] = StudyConfig) -> argparse.ArgumentParser:
    event_name = config_type.event_name
    extreme = "high" if config_type.is_spike else "low"
    def grid_help(name: str) -> str:
        return ",".join(str(value) for value in default_sweep_values(name, config_type))
    parser = argparse.ArgumentParser(
        description=(
            f"Read stored Binance daily OHLCV data, find BTC/ETH {event_name} events, "
            f"track altcoin {event_name}-{extreme} retest breadth, and simulate long split open-price entries. "
            "Runs a parameter sweep by default; use --single-config for legacy CSV output."
        )
    )
    parser.add_argument("--config-file", type=Path, help="Optional JSON config file.")
    parser.add_argument("--single-config", action="store_true", help="Run one scalar configuration with legacy defaults and write the legacy CSV exports.")
    parser.add_argument("--artifact-path", type=Path, help=f"Sweep DuckDB output. Default: <output-dir>/{event_name}_twap_parameter_sweep.duckdb.")
    parser.add_argument("--workers", type=int, default=DEFAULT_SWEEP_WORKERS,
                        help=f"Maximum spawned sweep processes (default: {DEFAULT_SWEEP_WORKERS}), capped at dependency task count. Tasks are scheduled dynamically; use 1 for sequential execution.")
    parser.add_argument("--duckdb-worker-threads", type=int,
                        default=None,
                        help=f"DuckDB threads per sweep worker connection (default: automatic, at most {DEFAULT_DUCKDB_WORKER_THREADS} per worker).")
    parser.add_argument("--start-date", help=f"UTC study start date, YYYY-MM-DD. Default: {START_DATE}.")
    parser.add_argument("--end-date", help=f"UTC study end date, YYYY-MM-DD. Default: {END_DATE or 'yesterday UTC'}.")
    parser.add_argument(
        "--batches-db", type=Path,
        help=f"SQLite batch membership database. Default: {DEFAULT_BATCHES_DB}",
    )
    parser.add_argument(
        "--benchmarks",
        dest="benchmark_symbols",
        help=f"Comma-separated benchmark symbols. Default: {','.join(BENCHMARK_SYMBOLS)}.",
    )
    parser.add_argument(
        f"--{event_name}-window-days",
        "--trigger-window-days",
        dest="crash_window_days",
        metavar=event_name.upper() + "_WINDOW_DAYS",
        type=int,
        help=f"Rolling benchmark {event_name} window in days. Sweep default: {grid_help('crash_window_days')}.",
    )
    parser.add_argument(
        f"--{event_name}-threshold",
        dest="crash_threshold",
        metavar=event_name.upper() + "_THRESHOLD",
        type=float,
        help=f"{event_name.title()} trigger threshold as a decimal (uses the {'positive' if config_type.is_spike else 'negative'} magnitude). Sweep default: {grid_help('crash_threshold')}.",
    )
    parser.add_argument(
        f"--{event_name}-day-volume-top-n",
        dest="crash_day_volume_top_n",
        metavar=event_name.upper() + "_DAY_VOLUME_TOP_N",
        type=int,
        help=(
            "Only consider buys from the top N configured altcoins by "
            f"Binance quote-asset volume on the {event_name} trigger day. Sweep default: {grid_help('crash_day_volume_top_n')}."
        ),
    )
    parser.add_argument("--retest-window-days", type=int, help=f"Retest breadth window in days. Sweep default: {grid_help('retest_window_days')}.")
    parser.add_argument(
        "--retest-tolerances",
        help=f"Comma-separated tolerances around each alt {event_name} {extreme}. Sweep default: {grid_help('retest_tolerances')}.",
    )
    parser.add_argument(
        "--breadth-thresholds",
        help=f"Comma-separated breadth thresholds as decimals. Sweep default: {grid_help('breadth_thresholds')}.",
    )
    parser.add_argument(
        "--post-signal-candidate-window-days",
        type=int,
        help=(
            "Days after a breadth signal during which newly retested altcoins "
            f"can join the candidate basket. Use 0 for the old frozen-basket behavior. Sweep default: {grid_help('post_signal_candidate_window_days')}."
        ),
    )
    parser.add_argument(
        "--open-entry-delay-days",
        type=int,
        help=(
            "Days after each candidate activation to start entering at the daily open. "
            f"Sweep default: {grid_help('open_entry_delay_days')}; the breadth signal is known after the close."
        ),
    )
    parser.add_argument(
        "--open-entry-split-days",
        type=int,
        help=f"Number of consecutive daily opens to split each candidate entry across. Sweep default: {grid_help('open_entry_split_days')}.",
    )
    parser.add_argument(
        "--vwap-entry-window-days",
        dest="unused_vwap_entry_window_days",
        type=int,
        help=argparse.SUPPRESS,
    )
    parser.add_argument(
        "--forward-windows",
        help=f"Comma-separated forward return windows in days. Sweep default: {grid_help('forward_windows')}.",
    )
    parser.add_argument(
        "--allow-overlapping-events",
        action=argparse.BooleanOptionalAction,
        default=None,
        help=f"Record every trigger date instead of suppressing overlapping same-benchmark {event_name} windows.",
    )
    parser.add_argument(
        "--fill-missing-prices",
        action=argparse.BooleanOptionalAction,
        default=None,
        help="Forward-fill missing OHLC prices after daily alignment and set missing volume to zero.",
    )
    parser.add_argument(
        "--return-mode",
        choices=("simple", "log"),
        help="Use simple percentage returns or log returns. Default: simple.",
    )
    parser.add_argument("--basket-notional", type=float, help="Basket notional for sizing columns. Default: 10000.")
    parser.add_argument(
        "--exclude-symbols",
        help="Optional comma-separated symbols to exclude from the altcoin universe. Default: none.",
    )
    parser.add_argument(
        "--include-activation-date-in-open-entry",
        action=argparse.BooleanOptionalAction,
        default=None,
        help=(
            "Deprecated safety-incompatible option. Activation is only known after "
            "the daily close, so same-day-open entry is rejected."
        ),
    )
    parser.add_argument(
        "--include-signal-date-in-entry-scan",
        dest="include_activation_date_in_open_entry",
        action=argparse.BooleanOptionalAction,
        default=None,
        help=argparse.SUPPRESS,
    )
    parser.add_argument(
        "--data-dir",
        type=Path,
        help=(
            "Directory containing the completed timeframe DuckDB files. "
            f"Default: {DEFAULT_DATA_DIR}"
        ),
    )
    parser.add_argument("--output-dir", type=Path, help=f"Output directory. Default: {config_type.output_dir}")
    parser.add_argument(f"--{event_name}-events-filename", dest="crash_events_filename", help=f"{event_name.title()} events CSV filename.")
    parser.add_argument("--eligible-universe-filename", help="Eligible universe CSV filename.")
    parser.add_argument("--retest-breadth-timeline-filename", help="Retest breadth timeline CSV filename.")
    parser.add_argument("--breadth-signals-filename", help="Breadth signals CSV filename.")
    parser.add_argument("--open-entries-filename", help="Split open entries CSV filename.")
    parser.add_argument("--vwap-entries-filename", dest="open_entries_filename", help=argparse.SUPPRESS)
    parser.add_argument("--trade-returns-filename", help="Trade returns CSV filename.")
    parser.add_argument("--summary-filename", help="Summary CSV filename.")
    parser.add_argument("--skip-log-filename", help="Skip-log CSV filename.")
    parser.add_argument("--config-filename", help="Config JSON filename.")
    parser.add_argument("--sanity-check", action="store_true", help="Run extra consistency checks before exiting.")
    parser.add_argument("--sanity-check-rows", type=int, help="Number of sanity rows to print. Default: 5.")
    for field_name in SWEEP_GRID_DEFAULTS:
        public_name = field_name.replace("crash", event_name)
        parser.add_argument(
            "--" + public_name.replace("_", "-") + "-grid",
            dest=field_name + "_grid",
            metavar=public_name.upper() + "_GRID",
            help=f"Comma-separated sweep values for {public_name}; replaces its default grid. Cannot be combined with its scalar option at the same precedence level.",
        )
    return parser


def normalize_config_aliases(config_data: dict[str, Any], config_type: type[StudyConfig] = StudyConfig) -> dict[str, Any]:
    aliases = {
        "benchmarks": "benchmark_symbols",
        "benchmark": "benchmark_symbols",
        "trigger_window_days": "crash_window_days",
        "trigger_window": "crash_window_days",
        "local_data_dir": "data_dir",
        "forward_window_days": "forward_windows",
        "forward_windows_days": "forward_windows",
        "late_candidate_window_days": "post_signal_candidate_window_days",
        "post_threshold_candidate_window_days": "post_signal_candidate_window_days",
        "entry_split_days": "open_entry_split_days",
        "split_entry_days": "open_entry_split_days",
        "dca_entry_days": "open_entry_split_days",
        "include_signal_date_in_entry_scan": "include_activation_date_in_open_entry",
        "vwap_entries_filename": "open_entries_filename",
    }
    if config_type.is_spike:
        for name in (*SWEEP_GRID_DEFAULTS, "crash_events_filename"):
            if name.startswith("crash_"):
                aliases[name.replace("crash_", "spike_", 1)] = name
                if name in SWEEP_GRID_DEFAULTS:
                    aliases[name.replace("crash_", "spike_", 1) + "_grid"] = name + "_grid"
    normalized = dict(config_data)
    normalized.pop("vwap_entry_window_days", None)
    for old_key, new_key in aliases.items():
        if old_key in normalized:
            if new_key not in normalized:
                normalized[new_key] = normalized[old_key]
            normalized.pop(old_key)
    return normalized


def load_config(
    args: argparse.Namespace, *, config_data_override: dict[str, Any] | None = None,
    config_type: type[StudyConfig] = StudyConfig,
) -> ResolvedStudyConfig:
    defaults: dict[str, Any] = {
        "start_date": START_DATE,
        "end_date": END_DATE if END_DATE is not None else utc_yesterday(),
        "benchmark_symbols": list(BENCHMARK_SYMBOLS),
    }
    config_data: dict[str, Any] = {}
    if config_data_override is not None:
        config_data = dict(config_data_override)
    elif args.config_file:
        with args.config_file.open("r", encoding="utf-8") as config_file:
            config_data = normalize_config_aliases(json.load(config_file), config_type)

    # Old saved research configs may contain a universe; new runs always resolve it.
    if "altcoins" in config_data:
        print("Ignoring saved altcoins selection; using current batch membership.", file=sys.stderr)
        config_data.pop("altcoins")
    merged = asdict(config_type(**{**defaults, **config_data}))
    cli_fields = (
        "start_date",
        "end_date",
        "benchmark_symbols",
        "crash_window_days",
        "crash_threshold",
        "crash_day_volume_top_n",
        "retest_window_days",
        "retest_tolerances",
        "breadth_thresholds",
        "post_signal_candidate_window_days",
        "open_entry_delay_days",
        "open_entry_split_days",
        "forward_windows",
        "allow_overlapping_events",
        "fill_missing_prices",
        "return_mode",
        "basket_notional",
        "exclude_symbols",
        "include_activation_date_in_open_entry",
        "data_dir",
        "batches_db",
        "output_dir",
        "crash_events_filename",
        "eligible_universe_filename",
        "retest_breadth_timeline_filename",
        "breadth_signals_filename",
        "open_entries_filename",
        "trade_returns_filename",
        "summary_filename",
        "skip_log_filename",
        "config_filename",
        "sanity_check_rows",
    )
    for field_name in cli_fields:
        value = getattr(args, field_name, None)
        if value is not None:
            merged[field_name] = str(value) if isinstance(value, Path) else value

    if args.sanity_check:
        merged["sanity_check"] = True

    merged["benchmark_symbols"] = parse_symbol_list(merged["benchmark_symbols"])
    merged["exclude_symbols"] = parse_symbol_list(merged["exclude_symbols"])
    merged["retest_tolerances"] = parse_float_list(merged["retest_tolerances"])
    merged["breadth_thresholds"] = parse_float_list(merged["breadth_thresholds"])
    merged["forward_windows"] = parse_int_list(merged["forward_windows"])
    merged["crash_threshold"] = (1 if config_type.is_spike else -1) * abs(float(merged["crash_threshold"]))

    validate_config(config_type(**merged))
    merged["batches_db"] = str(Path(merged["batches_db"]).expanduser().resolve())
    universe = resolve_batch_universe(
        merged["benchmark_symbols"], merged["exclude_symbols"], Path(merged["batches_db"]),
    )
    cls = ResolvedSpikeStudyConfig if config_type.is_spike else ResolvedStudyConfig
    config = cls(**merged, universe_symbols=universe)
    validate_config(config)
    return config


def _parse_grid(
    name: str, value: Any, *, cli: bool = False, return_mode: str = "simple",
    is_spike: bool = False,
) -> list[int | float]:
    raw = value.replace(";", ",").split(",") if isinstance(value, str) and cli else value
    if not isinstance(raw, (list, tuple)):
        raw = [raw]
    if not raw or any(isinstance(item, str) and not item.strip() for item in raw):
        raise ValueError(f"{name} grid must not be empty")
    values: list[int | float] = []
    for item in raw:
        if name in SWEEP_INT_FIELDS:
            if cli and isinstance(item, str) and re.fullmatch(r"[+-]?\d+", item.strip()):
                number: int | float = int(item)
            elif type(item) is int:
                number = item
            else:
                raise ValueError(f"{name} requires integer values")
        else:
            if isinstance(item, bool) or not isinstance(item, (int, float, str)):
                raise ValueError(f"{name} requires finite numeric values")
            try:
                number = float(item)
            except ValueError as error:
                raise ValueError(f"{name} requires finite numeric values") from error
            if not math.isfinite(number):
                raise ValueError(f"{name} requires finite numeric values")
            if name == "crash_threshold":
                number = (1 if is_spike else -1) * abs(number)
        bounds = {
            "open_entry_split_days": number >= 1,
            "open_entry_delay_days": number >= 1,
            "crash_threshold": number > 0 if is_spike else (return_mode == "log" or number >= -1) and number < 0,
            "crash_window_days": number >= 1,
            "crash_day_volume_top_n": number >= 1,
            "retest_window_days": number >= 1,
            "post_signal_candidate_window_days": number >= 0,
            "forward_windows": number >= 1,
            "retest_tolerances": 0 <= number <= 1,
            "breadth_thresholds": 0 < number <= 1,
        }
        if not bounds[name]:
            raise ValueError(f"{name} has a value outside supported bounds: {item!r}")
        if number not in values:
            values.append(number)
    return values


def load_sweep_config(args: argparse.Namespace, config_type: type[StudyConfig] = StudyConfig) -> SweepConfig:
    config_data: dict[str, Any] = {}
    if args.config_file:
        with args.config_file.open("r", encoding="utf-8") as source:
            config_data = normalize_config_aliases(json.load(source), config_type)
    requested_artifact = args.artifact_path or Path(
        args.output_dir or config_data.get("output_dir", config_type.output_dir)
    ) / f"{config_type.event_name}_twap_parameter_sweep.duckdb"
    if requested_artifact.suffix.lower() not in {".duckdb", ".db"}:
        raise ValueError("artifact-path must use a .duckdb or .db extension")
    source_path = db_path_for_interval(
        SOURCE_TIMEFRAME,
        data_dir=args.data_dir or config_data.get("data_dir", DEFAULT_DATA_DIR),
    )
    if requested_artifact.expanduser().resolve() == source_path.expanduser().resolve():
        raise ValueError("artifact-path must differ from the source candle database")
    return_mode = args.return_mode or config_data.get("return_mode", "simple")
    grids: dict[str, list[int | float]] = {}
    for name in SWEEP_GRID_DEFAULTS:
        grid_name = name + "_grid"
        cli_scalar = getattr(args, name, None)
        cli_grid = getattr(args, grid_name, None)
        if cli_scalar is not None and cli_grid is not None:
            raise ValueError(f"Conflicting CLI declarations: {name} and {grid_name}")
        if name in config_data and grid_name in config_data:
            raise ValueError(f"Conflicting JSON declarations: {name} and {grid_name}")
        if cli_scalar is not None:
            selected, from_cli = cli_scalar, False
        elif cli_grid is not None:
            selected, from_cli = cli_grid, True
        elif name in config_data:
            selected, from_cli = config_data[name], False
        elif grid_name in config_data:
            selected, from_cli = config_data[grid_name], False
            if not isinstance(selected, list):
                raise ValueError(f"{grid_name} must be a JSON array")
        else:
            selected, from_cli = default_sweep_values(name, config_type), False
        grids[name] = _parse_grid(name, selected, cli=from_cli, return_mode=return_mode, is_spike=config_type.is_spike)
        config_data[name] = grids[name][0]
        config_data.pop(grid_name, None)
    for name in SWEEP_LIST_FIELDS:
        selected = getattr(args, name, None)
        if selected is None:
            selected = config_data.get(name, default_sweep_values(name, config_type))
        config_data[name] = _parse_grid(name, selected, cli=isinstance(selected, str))
    resolved_args = argparse.Namespace(**vars(args))
    resolved_args.config_file = None
    for name in SWEEP_GRID_DEFAULTS:
        setattr(resolved_args, name, None)
    base = load_config(resolved_args, config_data_override=config_data, config_type=config_type)
    if requested_artifact.expanduser().resolve() == Path(base.batches_db):
        raise ValueError("artifact-path must differ from the source batch database")
    return SweepConfig(base, grids, requested_artifact)


def iter_sweep_configs(sweep: SweepConfig):
    names = tuple(sweep.grids)
    for values in itertools.product(*(sweep.grids[name] for name in names)):
        yield replace(sweep.base, **dict(zip(names, values)))


def sweep_config_id(config: StudyConfig) -> str:
    return stable_id(f"{config.event_name}-twap-config", *(getattr(config, name) for name in SWEEP_GRID_DEFAULTS))


def validate_config(config: StudyConfig) -> None:
    start = parse_utc_date(config.start_date)
    end = parse_utc_date(config.end_date)
    if end < start:
        raise ValueError("end_date must be on or after start_date")
    if isinstance(config, ResolvedStudyConfig) and not config.universe_symbols:
        raise ValueError("At least one altcoin symbol is required")
    if not config.benchmark_symbols:
        raise ValueError("At least one benchmark symbol is required")
    if config.crash_window_days < 1:
        raise ValueError("crash_window_days must be >= 1")
    if config.is_spike and config.crash_threshold <= 0:
        raise ValueError("spike_threshold must be positive")
    if not config.is_spike and config.crash_threshold >= 0:
        raise ValueError("crash_threshold must be negative")
    if config.crash_day_volume_top_n < 1:
        raise ValueError("crash_day_volume_top_n must be >= 1")
    if config.retest_window_days < 1:
        raise ValueError("retest_window_days must be >= 1")
    if config.post_signal_candidate_window_days < 0:
        raise ValueError("post_signal_candidate_window_days must be >= 0")
    if config.open_entry_delay_days < 1:
        raise ValueError(
            "open_entry_delay_days must be >= 1 because activation uses completed "
            "daily-candle information"
        )
    if config.include_activation_date_in_open_entry:
        raise ValueError(
            "include_activation_date_in_open_entry is not causal: the activation "
            "date open occurs before the completed daily signal is available"
        )
    if config.open_entry_split_days < 1:
        raise ValueError("open_entry_split_days must be >= 1")
    if any(tolerance < 0 for tolerance in config.retest_tolerances):
        raise ValueError("retest_tolerances must be >= 0")
    if any(threshold <= 0 or threshold > 1 for threshold in config.breadth_thresholds):
        raise ValueError("breadth_thresholds must be in the interval (0, 1]")
    if any(window < 1 for window in config.forward_windows):
        raise ValueError("forward_windows must be >= 1")
    if config.return_mode not in {"simple", "log"}:
        raise ValueError("return_mode must be 'simple' or 'log'")
    if config.basket_notional <= 0:
        raise ValueError("basket_notional must be > 0")
    for name in SWEEP_GRID_DEFAULTS:
        _parse_grid(name, getattr(config, name), return_mode=config.return_mode, is_spike=config.is_spike)
    for name in SWEEP_LIST_FIELDS:
        _parse_grid(name, getattr(config, name))
    if not math.isfinite(config.basket_notional):
        raise ValueError("basket_notional must be finite")
    data_dir = Path(config.data_dir)
    if not data_dir.is_dir():
        raise ValueError(f"data_dir does not exist or is not a directory: {data_dir}")


def load_batch_symbols(batches_db: Path) -> list[str]:
    """Read the distinct symbol union across every batch and snapshot."""
    batches_db = RESEARCH_PROFILE.require_batch_database(batches_db)
    if not batches_db.is_file():
        raise FileNotFoundError(f"Batch database not found: {batches_db}")
    try:
        with closing(sqlite3.connect(batches_db.as_uri() + "?mode=ro", uri=True)) as connection:
            rows = connection.execute(
                "SELECT DISTINCT symbol FROM batch_top_symbols ORDER BY symbol"
            ).fetchall()
    except sqlite3.Error as error:
        raise ValueError(f"Cannot read batch_top_symbols from {batches_db}: {error}") from error
    symbols = sorted({normalize_symbol(row[0]) for row in rows})
    if not symbols:
        raise ValueError(f"No symbols in batch_top_symbols in {batches_db}")
    return symbols

def resolve_batch_universe(
    benchmark_symbols: list[str], exclude_symbols: list[str], batches_db: Path,
) -> list[str]:
    batch_symbols = load_batch_symbols(batches_db)
    excluded = set(benchmark_symbols) | set(exclude_symbols)
    symbols = [symbol for symbol in batch_symbols if symbol not in excluded]
    print(f"Batch altcoin universe: {len(symbols):,} of {len(batch_symbols):,} "
          f"distinct symbols ({batches_db}), excluding configured benchmarks and explicit exclusions")
    return symbols


def fetch_daily_ohlcv(
    symbol: str,
    start_date: str,
    end_date: str,
    data_dir: str | Path = DEFAULT_DATA_DIR,
    *,
    connection=None,
    bounded: bool = False,
) -> pd.DataFrame:
    """
    Load one symbol's full 1-day history from DuckDB, then apply the existing
    Pandas date filtering and output contract. Live mode can bound the read.
    """
    start = parse_utc_date(start_date)
    end = parse_utc_date(end_date)

    df = load_raw_candles(
        SOURCE_TIMEFRAME,
        symbol,
        start=start if bounded else None,
        end=end + timedelta(days=1) if bounded else None,
        data_dir=data_dir,
        connection=connection,
    )

    return _prepare_daily_ohlcv(df, symbol, start, end)


def _prepare_daily_ohlcv(
    df: pd.DataFrame, symbol: str, start: date, end: date,
) -> pd.DataFrame:
    """Apply the daily OHLCV contract to one symbol's retrieved rows."""
    if df.empty:
        raise FileNotFoundError(
            f"No stored {SOURCE_TIMEFRAME} candles for {symbol.upper()}"
        )

    required_columns = [
        "Open time",
        "Open",
        "High",
        "Low",
        "Close",
        "Volume",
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

    dates = (
        pd.to_datetime(
            df["Open time"],
            errors="coerce",
            utc=True,
        )
        .dt.tz_localize(None)
        .dt.normalize()
    )

    loaded = pd.DataFrame(index=dates)
    source_columns = {
        "open": "Open",
        "high": "High",
        "low": "Low",
        "close": "Close",
        "volume": "Volume",
    }

    for output_column in OHLCV_COLUMNS:
        loaded[output_column] = pd.to_numeric(
            df[source_columns[output_column]],
            errors="coerce",
        ).to_numpy()

    loaded = loaded[~loaded.index.isna()]
    loaded = loaded[
        ~loaded.index.duplicated(keep="last")
    ]
    loaded = loaded.sort_index()

    loaded = loaded.loc[
        (loaded.index >= pd.Timestamp(start))
        & (loaded.index <= pd.Timestamp(end))
    ]

    loaded.index.name = "date"
    return loaded.astype("float64")


def align_ohlcv(df: pd.DataFrame, full_index: pd.DatetimeIndex, fill_missing_prices: bool) -> pd.DataFrame:
    aligned = df.reindex(full_index)
    if fill_missing_prices:
        aligned.attrs["mae_missing_dates"] = aligned.index[aligned["low"].isna()].tolist()
        price_columns = ["open", "high", "low", "close"]
        aligned[price_columns] = aligned[price_columns].ffill()
        aligned["volume"] = aligned["volume"].fillna(0.0)
    return aligned


def load_all_ohlcv(
    config: ResolvedStudyConfig,
) -> dict[str, pd.DataFrame]:
    """Read completed histories in bulk, then align each study symbol."""
    study_start = parse_utc_date(config.start_date)
    study_end = parse_utc_date(config.end_date)
    load_start = study_start - timedelta(
        days=config.crash_window_days
    )
    load_start_str = load_start.isoformat()

    symbols = list(
        dict.fromkeys(
            config.benchmark_symbols + config.universe_symbols
        )
    )
    loaded: CandleSnapshot = CandleSnapshot()
    full_index = pd.date_range(
        load_start_str,
        config.end_date,
        freq="D",
    )

    def record_failure(symbol: str, error: Exception, status: str = "failed") -> None:
        loaded[symbol] = pd.DataFrame(index=full_index, columns=OHLCV_COLUMNS, dtype="float64")
        loaded.coverage[symbol] = {
            "requested_start_date": load_start_str, "requested_end_date": config.end_date,
            "available_start_date": None, "available_end_date": None,
            "valid_bar_count": 0, "missing_day_count": len(full_index),
            "imputed_day_count": 0, "load_status": status,
            "failure_type": type(error).__name__, "failure_detail": str(error),
        }

    normalized = {}
    invalid_symbols = {}
    for symbol in symbols:
        try:
            normalized[symbol] = normalize_symbol(symbol)
        except ValueError as error:
            invalid_symbols[symbol] = error

    selected = sorted(set(normalized.values()))
    if not selected:
        for symbol, error in invalid_symbols.items():
            record_failure(symbol, error)
            print(f"  {symbol}: failed — {error}")
        return loaded

    placeholders = ", ".join("?" for _ in selected)
    # Read full completed histories to distinguish absent symbols from symbols
    # whose history lies outside the requested research window.
    cutoff = datetime.now(timezone.utc).replace(tzinfo=None)
    print(f"Study symbols:       {len(symbols):,} selected (benchmarks and altcoins)")
    try:
        with closing(open_database_for_read(SOURCE_TIMEFRAME, data_dir=config.data_dir)) as connection:
            history = connection.execute(
                f"""
                SELECT symbol, open_time AS "Open time", open AS "Open", high AS "High",
                       low AS "Low", close AS "Close", volume AS "Volume"
                FROM candles
                WHERE symbol IN ({placeholders}) AND close_time < ?
                ORDER BY symbol, open_time
                """,
                [*selected, cutoff],
            ).fetchdf()
    except (FileNotFoundError, ValueError, OSError, CandleStoreError, duckdb.Error) as error:
        print(f"Daily data load failed: {error}")
        for symbol in symbols:
            record_failure(symbol, error)
        return loaded

    available = set(history["symbol"])
    print(f"Daily data loaded:   {len(history):,} candles across {len(available):,} symbols")
    print(f"Study date range:    {load_start_str} to {config.end_date} (including warm-up)")
    grouped = history.groupby("symbol", sort=False)
    for symbol in symbols:
        try:
            if symbol in invalid_symbols:
                raise invalid_symbols[symbol]
            if normalized[symbol] not in available:
                raise FileNotFoundError(f"No stored {SOURCE_TIMEFRAME} candles for {symbol.upper()}")
            raw = _prepare_daily_ohlcv(
                grouped.get_group(normalized[symbol]), symbol, load_start, study_end,
            )
            aligned = align_ohlcv(
                raw,
                full_index,
                config.fill_missing_prices,
            )
            loaded[symbol] = aligned

            valid_raw = pd.Series(
                np.isfinite(raw[OHLCV_COLUMNS].to_numpy(dtype=float)).all(axis=1)
                & (raw[["open", "high", "low", "close"]].to_numpy(dtype=float) > 0).all(axis=1)
                & (raw["volume"].to_numpy(dtype=float) >= 0)
                & (raw["high"].to_numpy(dtype=float) >= raw["low"].to_numpy(dtype=float)),
                index=raw.index,
            )
            missing_days = len(full_index.difference(raw.index))
            unaligned_prices = raw.reindex(full_index)[["open", "high", "low", "close"]]
            imputed_days = int((
                unaligned_prices.isna().any(axis=1)
                & aligned[["open", "high", "low", "close"]].notna().all(axis=1)
            ).sum()) if config.fill_missing_prices else 0
            loaded.coverage[symbol] = {
                "requested_start_date": load_start_str, "requested_end_date": config.end_date,
                "available_start_date": date_str(raw.index.min()) if not raw.empty else None,
                "available_end_date": date_str(raw.index.max()) if not raw.empty else None,
                "valid_bar_count": int(valid_raw.sum()), "missing_day_count": missing_days,
                "imputed_day_count": imputed_days,
                "load_status": "loaded", "failure_type": None, "failure_detail": None,
            }

        except (
            FileNotFoundError,
            ValueError,
            OSError,
            CandleStoreError,
            duckdb.Error,
        ) as error:
            # A symbol missing from an otherwise readable candle store is
            # not eligible for the sweep. Missing benchmarks and other
            # read errors still make the artifact incomplete.
            skip_missing = (isinstance(error, FileNotFoundError)
                            and symbol not in config.benchmark_symbols)
            status = "skipped" if skip_missing else "failed"
            print(f"  {symbol}: {status} — 0 stored daily OHLCV bars ({error})")
            record_failure(symbol, error, status)

    return loaded


def prepare_snapshot(candles: dict[str, pd.DataFrame], config: StudyConfig) -> CandleSnapshot:
    """Fingerprint the exact aligned values and load outcomes used by evaluators."""
    snapshot = candles if isinstance(candles, CandleSnapshot) else CandleSnapshot(
        candles, coverage=getattr(candles, "coverage", None),
        fingerprint=getattr(candles, "fingerprint", None),
        run_id=getattr(candles, "run_id", None),
    )
    if snapshot.fingerprint is not None:
        return snapshot
    digest = hashlib.sha256()
    requested_start = (parse_utc_date(config.start_date) - timedelta(days=config.crash_window_days)).isoformat()
    for symbol in sorted(snapshot):
        frame = snapshot[symbol].reindex(columns=OHLCV_COLUMNS)
        digest.update(symbol.encode("utf-8"))
        digest.update(pd.util.hash_pandas_object(frame, index=True).to_numpy(dtype="uint64").tobytes())
        if symbol not in snapshot.coverage:
            values = frame[OHLCV_COLUMNS].to_numpy(dtype=float)
            valid = (
                np.isfinite(values).all(axis=1)
                & (values[:, :4] > 0).all(axis=1)
                & (values[:, 4] >= 0)
                & (values[:, 1] >= values[:, 2])
            )
            requested_days = pd.date_range(requested_start, config.end_date, freq="D")
            snapshot.coverage[symbol] = {
                "requested_start_date": requested_start, "requested_end_date": config.end_date,
                "available_start_date": date_str(frame.index.min()) if not frame.empty else None,
                "available_end_date": date_str(frame.index.max()) if not frame.empty else None,
                "valid_bar_count": int(valid.sum()),
                "missing_day_count": len(requested_days.difference(frame.index)),
                "imputed_day_count": 0, "load_status": "loaded",
                "failure_type": None, "failure_detail": None,
            }
    digest.update(json.dumps(snapshot.coverage, sort_keys=True, default=str).encode("utf-8"))
    snapshot.fingerprint = digest.hexdigest()
    if snapshot.run_id is None:
        snapshot.run_id = stable_id(f"{config.event_name}-twap-artifact", os.urandom(16).hex())
    return snapshot


def compute_returns(price_series: pd.Series, window: int, return_mode: str = "simple") -> pd.Series:
    if return_mode == "log":
        return np.log(price_series / price_series.shift(window))
    return price_series / price_series.shift(window) - 1


def period_return(start_price: float, end_price: float, return_mode: str) -> float:
    if return_mode == "log":
        return math.log(end_price / start_price)
    return end_price / start_price - 1


def is_finite_positive(value: Any) -> bool:
    try:
        number = float(value)
    except (TypeError, ValueError):
        return False
    return math.isfinite(number) and number > 0


def is_finite_nonnegative(value: Any) -> bool:
    try:
        number = float(value)
    except (TypeError, ValueError):
        return False
    return math.isfinite(number) and number >= 0


def rows_match(frame: pd.DataFrame, predicate: Any) -> pd.Series:
    return frame.apply(lambda column: column.map(predicate)).all(axis=1)


def make_crash_event_id(benchmark_symbol: str, trigger_date: pd.Timestamp) -> str:
    return f"{benchmark_symbol}_{trigger_date.strftime('%Y%m%d')}"


def make_float_id(value: float) -> str:
    return f"{value:.8g}".replace("-", "m").replace(".", "p")


def make_signal_id(event_id: str, tolerance: float, threshold: float) -> str:
    return f"{event_id}_tol{make_float_id(tolerance)}_br{make_float_id(threshold)}"


def find_crash_events(config: StudyConfig, ohlcv_by_symbol: dict[str, pd.DataFrame], *, verbose: bool = True) -> pd.DataFrame:
    events: list[dict[str, Any]] = []
    study_start = pd.Timestamp(config.start_date)
    study_end = pd.Timestamp(config.end_date)

    for benchmark_symbol in config.benchmark_symbols:
        benchmark_df = ohlcv_by_symbol.get(benchmark_symbol)
        if benchmark_df is None or benchmark_df.empty:
            if verbose:
                print(
                    f"Benchmark {benchmark_symbol} not found in "
                    f"the stored {SOURCE_TIMEFRAME} data."
                )
            continue

        closes = benchmark_df["close"].astype(float)
        rolling_returns = compute_returns(closes, config.crash_window_days, config.return_mode)
        triggered = (rolling_returns >= config.crash_threshold if config.is_spike
                     else rolling_returns <= config.crash_threshold)
        candidates = rolling_returns[
            triggered
            & (rolling_returns.index >= study_start)
            & (rolling_returns.index <= study_end)
        ].dropna()

        next_allowed_date = pd.Timestamp.min
        benchmark_events = 0
        for trigger_date, trigger_return in candidates.items():
            if not config.allow_overlapping_events and trigger_date < next_allowed_date:
                continue
            crash_start = trigger_date - pd.Timedelta(config.crash_window_days, unit="D")
            start_close = closes.get(crash_start, np.nan)
            trigger_close = closes.get(trigger_date, np.nan)
            if not is_finite_positive(start_close) or not is_finite_positive(trigger_close):
                continue

            events.append(
                {
                    "crash_event_id": make_crash_event_id(benchmark_symbol, trigger_date),
                    "benchmark_symbol": benchmark_symbol,
                    "crash_trigger_date": date_str(trigger_date),
                    "benchmark_crash_window_start": date_str(crash_start),
                    "benchmark_crash_window_end": date_str(trigger_date),
                    "crash_window_days": config.crash_window_days,
                    "benchmark_start_close": float(start_close),
                    "benchmark_trigger_close": float(trigger_close),
                    "benchmark_crash_return_pct": float(trigger_return) * 100,
                    "crash_threshold_pct": config.crash_threshold * 100,
                    "allow_overlapping_events": config.allow_overlapping_events,
                }
            )
            benchmark_events += 1
            if not config.allow_overlapping_events:
                next_allowed_date = trigger_date + pd.Timedelta(config.crash_window_days, unit="D")

        if verbose:
            print(f"{benchmark_symbol}: {benchmark_events:,} benchmark {config.event_name} event(s) found")

    return pd.DataFrame(events, columns=CRASH_EVENT_COLUMNS)


def make_skip_row(
    stage: str,
    skip_reason: str,
    crash_event_id: str = "",
    benchmark_symbol: str = "",
    crash_trigger_date: str = "",
    altcoin_symbol: str = "",
    retest_tolerance: float | None = None,
    breadth_threshold: float | None = None,
    signal_date: str = "",
    forward_window_days: int | None = None,
) -> dict[str, Any]:
    return {
        "stage": stage,
        "crash_event_id": crash_event_id,
        "benchmark_symbol": benchmark_symbol,
        "crash_trigger_date": crash_trigger_date,
        "altcoin_symbol": altcoin_symbol,
        "retest_tolerance": retest_tolerance,
        "breadth_threshold": breadth_threshold,
        "signal_date": signal_date,
        "forward_window_days": forward_window_days,
        "skip_reason": skip_reason,
    }


def validate_ohlcv_window(
    df: pd.DataFrame,
    start: pd.Timestamp,
    end: pd.Timestamp,
    symbol: str,
) -> tuple[pd.DataFrame | None, str | None]:
    expected_index = pd.date_range(start, end, freq="D")
    window = df.reindex(expected_index)
    if window.empty:
        return None, f"{symbol} has no OHLCV rows in crash window"

    # Study snapshots use float64 OHLCV columns. Check the same conditions in
    # the same order in one array, avoiding per-column Python callbacks.
    prices_and_volume = window[OHLCV_COLUMNS]
    if all(dtype == np.dtype("float64") for dtype in prices_and_volume.dtypes):
        values = prices_and_volume.to_numpy(copy=False)
        prices, volume = values[:, :4], values[:, 4]
        checks = (
            (np.isnan(values).any(axis=1), "missing OHLCV in crash window on"),
            ((~np.isfinite(prices) | (prices <= 0)).any(axis=1), "has invalid price in crash window on"),
            (~np.isfinite(volume) | (volume < 0), "has invalid volume in crash window on"),
            (values[:, 1] < values[:, 2], "high is below low in crash window on"),
        )
        for mask, message in checks:
            if mask.any():
                return None, f"{symbol} {message} {date_str(window.index[np.flatnonzero(mask)[0]])}"
        return window.astype(float), None

    missing_mask = window[OHLCV_COLUMNS].isna().any(axis=1)
    if missing_mask.any():
        missing_date = date_str(missing_mask[missing_mask].index[0])
        return None, f"{symbol} missing OHLCV in crash window on {missing_date}"

    price_columns = ["open", "high", "low", "close"]
    bad_price_mask = ~rows_match(window[price_columns], is_finite_positive)
    if bad_price_mask.any():
        bad_date = date_str(bad_price_mask[bad_price_mask].index[0])
        return None, f"{symbol} has invalid price in crash window on {bad_date}"

    bad_volume_mask = ~window["volume"].map(is_finite_nonnegative)
    if bad_volume_mask.any():
        bad_date = date_str(bad_volume_mask[bad_volume_mask].index[0])
        return None, f"{symbol} has invalid volume in crash window on {bad_date}"

    bad_range_mask = window["high"] < window["low"]
    if bad_range_mask.any():
        bad_date = date_str(bad_range_mask[bad_range_mask].index[0])
        return None, f"{symbol} high is below low in crash window on {bad_date}"

    return window.astype(float), None


def rank_crash_day_quote_volumes(
    trigger_date: pd.Timestamp,
    altcoin_symbols: list[str],
    ohlcv_by_symbol: dict[str, pd.DataFrame],
    *,
    benchmark_symbol: str,
    exclude_symbols: set[str],
) -> dict[str, tuple[int, float]]:
    """Return deterministic 1-based ranks by trigger-day USDT traded value.

    The stored candle volume is Binance quote-asset volume. Symbols without a
    finite positive trigger-day value are not ranked. Equal volumes are ordered
    by symbol so the top-N cutoff always admits exactly N symbols when possible.
    """
    valid_volumes: list[tuple[str, float]] = []
    for altcoin_symbol in altcoin_symbols:
        if altcoin_symbol == benchmark_symbol or altcoin_symbol in exclude_symbols:
            continue
        alt_df = ohlcv_by_symbol.get(altcoin_symbol)
        if alt_df is None or alt_df.empty or trigger_date not in alt_df.index:
            continue
        volume = alt_df.at[trigger_date, "volume"]
        if not is_finite_positive(volume):
            continue
        valid_volumes.append((altcoin_symbol, float(volume)))

    valid_volumes.sort(key=lambda item: (-item[1], item[0]))
    return {
        symbol: (rank, volume)
        for rank, (symbol, volume) in enumerate(valid_volumes, start=1)
    }


def build_eligible_universe(
    crash_events_df: pd.DataFrame,
    ohlcv_by_symbol: dict[str, pd.DataFrame],
    config: ResolvedStudyConfig,
    *,
    volume_rank_cache: dict[tuple[str, str], dict[str, tuple[int, float]]] | None = None,
    window_cache: dict[tuple[str, str], tuple[float | None, pd.Timestamp | None, float | None, str | None]] | None = None,
) -> tuple[pd.DataFrame, dict[str, dict[str, dict[str, Any]]], pd.DataFrame]:
    universe_rows: list[dict[str, Any]] = []
    skip_rows: list[dict[str, Any]] = []
    eligible_by_event: dict[str, dict[str, dict[str, Any]]] = {}
    exclude_set = set(config.exclude_symbols)

    for _, event in crash_events_df.iterrows():
        event_id = str(event["crash_event_id"])
        benchmark_symbol = str(event["benchmark_symbol"])
        trigger_date = pd.Timestamp(event["crash_trigger_date"])
        crash_start = pd.Timestamp(event["benchmark_crash_window_start"])
        event_rows: list[dict[str, Any]] = []
        eligible_by_event[event_id] = {}
        rank_key = (benchmark_symbol, date_str(trigger_date))
        if volume_rank_cache is not None and rank_key in volume_rank_cache:
            crash_day_volume_ranks = volume_rank_cache[rank_key]
        else:
            crash_day_volume_ranks = rank_crash_day_quote_volumes(
                trigger_date, config.universe_symbols, ohlcv_by_symbol,
                benchmark_symbol=benchmark_symbol, exclude_symbols=exclude_set,
            )
            if volume_rank_cache is not None:
                volume_rank_cache[rank_key] = crash_day_volume_ranks

        for altcoin_symbol in config.universe_symbols:
            if altcoin_symbol == benchmark_symbol:
                skip_rows.append(
                    make_skip_row(
                        "eligible_universe",
                        "altcoin is the same as the active benchmark",
                        event_id,
                        benchmark_symbol,
                        date_str(trigger_date),
                        altcoin_symbol,
                    )
                )
                continue
            if altcoin_symbol in exclude_set:
                skip_rows.append(
                    make_skip_row(
                        "eligible_universe",
                        "symbol is in exclude_symbols",
                        event_id,
                        benchmark_symbol,
                        date_str(trigger_date),
                        altcoin_symbol,
                    )
                )
                continue

            ranked_volume = crash_day_volume_ranks.get(altcoin_symbol)
            if ranked_volume is None:
                skip_rows.append(
                    make_skip_row(
                        "eligible_universe",
                        "no finite positive quote volume on crash trigger day",
                        event_id,
                        benchmark_symbol,
                        date_str(trigger_date),
                        altcoin_symbol,
                    )
                )
                continue
            crash_day_volume_rank, crash_day_quote_volume = ranked_volume
            if crash_day_volume_rank > config.crash_day_volume_top_n:
                skip_rows.append(
                    make_skip_row(
                        "eligible_universe",
                        (
                            f"outside crash-day top {config.crash_day_volume_top_n} "
                            f"quote-volume symbols (rank {crash_day_volume_rank})"
                        ),
                        event_id,
                        benchmark_symbol,
                        date_str(trigger_date),
                        altcoin_symbol,
                    )
                )
                continue

            alt_df = ohlcv_by_symbol.get(altcoin_symbol)
            if alt_df is None or alt_df.empty:
                skip_rows.append(
                    make_skip_row(
                        "eligible_universe",
                        "altcoin was not loaded from the 1-day DuckDB database",
                        event_id,
                        benchmark_symbol,
                        date_str(trigger_date),
                        altcoin_symbol,
                    )
                )
                continue

            window_key = (event_id, altcoin_symbol)
            if window_cache is not None and window_key in window_cache:
                alt_crash_low, alt_crash_low_date, alt_close_on_trigger, invalid_reason = window_cache[window_key]
            else:
                crash_window, invalid_reason = validate_ohlcv_window(alt_df, crash_start, trigger_date, altcoin_symbol)
                if invalid_reason:
                    alt_crash_low = alt_crash_low_date = alt_close_on_trigger = None
                else:
                    assert crash_window is not None
                    # Keep the legacy column names in the research artifact;
                    # the spike study records the window HIGH in those fields.
                    if config.is_spike:
                        alt_crash_low = float(crash_window["high"].max())
                        alt_crash_low_date = pd.Timestamp(crash_window["high"].idxmax())
                    else:
                        alt_crash_low = float(crash_window["low"].min())
                        alt_crash_low_date = pd.Timestamp(crash_window["low"].idxmin())
                    alt_close_on_trigger = float(crash_window.loc[trigger_date, "close"])
                if window_cache is not None:
                    window_cache[window_key] = (
                        alt_crash_low, alt_crash_low_date, alt_close_on_trigger, invalid_reason
                    )
            if invalid_reason:
                skip_rows.append(
                    make_skip_row(
                        "eligible_universe",
                        invalid_reason,
                        event_id,
                        benchmark_symbol,
                        date_str(trigger_date),
                        altcoin_symbol,
                    )
                )
                continue

            assert alt_crash_low is not None and alt_crash_low_date is not None and alt_close_on_trigger is not None
            eligible_info = {
                "altcoin_symbol": altcoin_symbol,
                "alt_crash_low": alt_crash_low,
                "alt_crash_low_date": alt_crash_low_date,
                "alt_close_on_trigger_date": alt_close_on_trigger,
                "crash_trigger_date": trigger_date,
                "crash_day_quote_volume": crash_day_quote_volume,
                "crash_day_volume_rank": crash_day_volume_rank,
            }
            eligible_by_event[event_id][altcoin_symbol] = eligible_info
            event_rows.append(
                {
                    "crash_event_id": event_id,
                    "benchmark_symbol": benchmark_symbol,
                    "crash_trigger_date": date_str(trigger_date),
                    "altcoin_symbol": altcoin_symbol,
                    "crash_day_quote_volume": crash_day_quote_volume,
                    "crash_day_volume_rank": crash_day_volume_rank,
                    "crash_day_volume_top_n": config.crash_day_volume_top_n,
                    "denominator_member": True,
                    "eligible_altcoin_count": 0,
                    "benchmark_crash_return_pct": event["benchmark_crash_return_pct"],
                    "benchmark_crash_window_start": date_str(crash_start),
                    "benchmark_crash_window_end": date_str(trigger_date),
                    "alt_crash_low": alt_crash_low,
                    "alt_crash_low_date": date_str(alt_crash_low_date),
                    "alt_close_on_trigger_date": alt_close_on_trigger,
                    "eligibility_status": "eligible",
                }
            )

        eligible_count = len(event_rows)
        for row in event_rows:
            row["eligible_altcoin_count"] = eligible_count
        universe_rows.extend(event_rows)

        if eligible_count == 0:
            skip_rows.append(
                make_skip_row(
                    "eligible_universe",
                    "no eligible altcoins for crash event",
                    event_id,
                    benchmark_symbol,
                    date_str(trigger_date),
                )
            )

    universe_df = pd.DataFrame(universe_rows, columns=ELIGIBLE_UNIVERSE_COLUMNS)
    skips_df = pd.DataFrame(skip_rows, columns=SKIP_COLUMNS)
    return universe_df, eligible_by_event, skips_df


def first_retest_date(
    alt_df: pd.DataFrame,
    crash_low: float,
    tolerance: float,
    start: pd.Timestamp,
    end: pd.Timestamp,
    *,
    is_spike: bool = False,
) -> pd.Timestamp | None:
    if end < start:
        return None
    future_index = pd.date_range(start, end, freq="D")
    future = alt_df.reindex(future_index)
    if is_spike:
        threshold_price = crash_low * (1 - tolerance)
        valid_highs = pd.to_numeric(future["high"], errors="coerce")
        retest_mask = valid_highs >= threshold_price
    else:
        threshold_price = crash_low * (1 + tolerance)
        valid_lows = pd.to_numeric(future["low"], errors="coerce")
        retest_mask = valid_lows <= threshold_price
    if not retest_mask.any():
        return None
    return pd.Timestamp(retest_mask[retest_mask].index[0])


def build_retest_breadth(
    crash_events_df: pd.DataFrame,
    eligible_by_event: dict[str, dict[str, dict[str, Any]]],
    ohlcv_by_symbol: dict[str, pd.DataFrame],
    config: StudyConfig,
    *,
    retest_date_cache: dict[tuple[str, float, str], pd.Timestamp | None] | None = None,
    retest_cache_max_days: int | None = None,
    include_timeline: bool = True,
) -> tuple[pd.DataFrame, pd.DataFrame, dict[str, dict[str, pd.Timestamp]], pd.DataFrame]:
    timeline_rows: list[dict[str, Any]] = []
    signal_rows: list[dict[str, Any]] = []
    skip_rows: list[dict[str, Any]] = []
    signal_candidates: dict[str, dict[str, pd.Timestamp]] = {}
    study_end = pd.Timestamp(config.end_date)

    for _, event in crash_events_df.iterrows():
        event_id = str(event["crash_event_id"])
        benchmark_symbol = str(event["benchmark_symbol"])
        trigger_date = pd.Timestamp(event["crash_trigger_date"])
        retest_start = trigger_date + pd.Timedelta(1, unit="D")
        retest_end = min(trigger_date + pd.Timedelta(config.retest_window_days, unit="D"), study_end)
        eligible = eligible_by_event.get(event_id, {})
        eligible_count = len(eligible)
        if eligible_count == 0:
            continue

        for tolerance in config.retest_tolerances:
            retest_dates: dict[str, pd.Timestamp] = {}
            for altcoin_symbol, info in eligible.items():
                alt_df = ohlcv_by_symbol[altcoin_symbol]
                retest_key = (event_id, float(tolerance), altcoin_symbol)
                if retest_date_cache is not None and retest_key in retest_date_cache:
                    found_date = retest_date_cache[retest_key]
                else:
                    found_date = first_retest_date(
                        alt_df, float(info["alt_crash_low"]), tolerance,
                        retest_start,
                        min(trigger_date + pd.Timedelta(retest_cache_max_days or config.retest_window_days, unit="D"), study_end),
                        is_spike=config.is_spike,
                    )
                    if retest_date_cache is not None:
                        retest_date_cache[retest_key] = found_date
                if found_date is not None and found_date <= retest_end:
                    retest_dates[altcoin_symbol] = found_date

            sorted_retests = sorted(retest_dates.values())
            retested_count = 0
            crossings: dict[float, tuple[pd.Timestamp, int, float] | None] = {
                threshold: None for threshold in config.breadth_thresholds
            }
            for timeline_date in pd.date_range(retest_start, retest_end, freq="D"):
                while retested_count < len(sorted_retests) and sorted_retests[retested_count] <= timeline_date:
                    retested_count += 1
                breadth = retested_count / eligible_count if eligible_count else math.nan
                for threshold in config.breadth_thresholds:
                    if crossings[threshold] is None and breadth >= threshold:
                        crossings[threshold] = (timeline_date, retested_count, breadth)
                if include_timeline:
                    timeline_rows.append(
                        {
                            "crash_event_id": event_id,
                            "benchmark_symbol": benchmark_symbol,
                            "crash_trigger_date": date_str(trigger_date),
                            "retest_tolerance": tolerance,
                            "date": date_str(timeline_date),
                            "days_from_crash": int((timeline_date - trigger_date).days),
                            "unique_retested_altcoins": retested_count,
                            "eligible_altcoin_count": eligible_count,
                            "retest_breadth": breadth,
                            "retest_breadth_pct": breadth * 100,
                        }
                    )

            for threshold in config.breadth_thresholds:
                crossing = crossings[threshold]
                if crossing is None:
                    skip_rows.append(
                        make_skip_row(
                            "breadth_signal",
                            "breadth threshold was not reached within retest window",
                            event_id,
                            benchmark_symbol,
                            date_str(trigger_date),
                            retest_tolerance=tolerance,
                            breadth_threshold=threshold,
                        )
                    )
                    continue

                signal_date, retested_count, breadth = crossing
                signal_id = make_signal_id(event_id, tolerance, threshold)
                candidate_cutoff_date = min(
                    signal_date + pd.Timedelta(config.post_signal_candidate_window_days, unit="D"),
                    retest_end,
                )
                candidates = {
                    altcoin_symbol: when
                    for altcoin_symbol, when in retest_dates.items()
                    if when <= candidate_cutoff_date
                }
                signal_candidates[signal_id] = candidates
                signal_rows.append(
                    {
                        "signal_id": signal_id,
                        "crash_event_id": event_id,
                        "benchmark_symbol": benchmark_symbol,
                        "crash_trigger_date": date_str(trigger_date),
                        "retest_tolerance": tolerance,
                        "breadth_threshold": threshold,
                        "signal_date": date_str(signal_date),
                        "days_from_crash_to_signal": int((signal_date - trigger_date).days),
                        "unique_retested_altcoins_at_signal": retested_count,
                        "eligible_altcoin_count": eligible_count,
                        "retest_breadth_at_signal": breadth,
                        "retest_breadth_pct_at_signal": breadth * 100,
                        "candidate_inclusion_end_date": date_str(candidate_cutoff_date),
                        "candidates_count": len(candidates),
                    }
                )

    timeline_df = pd.DataFrame(timeline_rows, columns=RETEST_TIMELINE_COLUMNS)
    signals_df = pd.DataFrame(signal_rows, columns=BREADTH_SIGNAL_COLUMNS)
    skips_df = pd.DataFrame(skip_rows, columns=SKIP_COLUMNS)
    return timeline_df, signals_df, signal_candidates, skips_df


def optional_positive_float(value: Any) -> float:
    return float(value) if is_finite_positive(value) else math.nan


def format_float_sequence(values: list[float]) -> str:
    return ";".join(f"{float(value):.12g}" for value in values)


def parse_float_sequence(value: Any) -> list[float]:
    if pd.isna(value):
        return []
    return [float(item) for item in str(value).replace(",", ";").split(";") if item.strip()]


def equal_notional_effective_price(open_prices: list[float]) -> float:
    if not open_prices or any(not is_finite_positive(value) for value in open_prices):
        return math.nan
    return float(len(open_prices) / sum(1.0 / float(value) for value in open_prices))


def split_entry_return(entry_open_prices: list[float], exit_close: float, return_mode: str) -> float:
    if not entry_open_prices or not is_finite_positive(exit_close):
        return math.nan
    if any(not is_finite_positive(value) for value in entry_open_prices):
        return math.nan
    if return_mode == "log":
        return float(np.mean([math.log(exit_close / float(open_price)) for open_price in entry_open_prices]))
    return float(np.mean([(exit_close / float(open_price)) - 1 for open_price in entry_open_prices]))


def find_split_open_entry(
    df: pd.DataFrame,
    entry_start_date: pd.Timestamp,
    split_days: int,
) -> dict[str, Any]:
    entry_dates = pd.date_range(entry_start_date, periods=split_days, freq="D")
    positions = df.index.get_indexer(entry_dates)
    opens = df["open"].to_numpy()
    for entry_date, position in zip(entry_dates, positions):
        if position < 0 or pd.isna(opens[position]):
            return {
                "fill_status": "skipped",
                "skip_reason": f"open_entry_slice_missing_on_{date_str(entry_date)}",
            }
    open_prices = [float(opens[position]) for position in positions]
    for entry_date, price in zip(entry_dates, open_prices):
        if not is_finite_positive(price):
            return {
                "fill_status": "skipped",
                "skip_reason": f"open_entry_price_unavailable_on_{date_str(entry_date)}",
            }
    entry_price = equal_notional_effective_price(open_prices)
    entry_end_date = entry_dates[-1]
    lows = df["low"].to_numpy()[positions]
    highs = df["high"].to_numpy()[positions]
    valid_lows = lows[~pd.isna(lows)]
    valid_highs = highs[~pd.isna(highs)]

    return {
        "fill_status": "filled",
        "skip_reason": "",
        "entry_date": entry_end_date,
        "entry_price": entry_price,
        "entry_avg_open": float(np.mean(open_prices)),
        "entry_open_prices": format_float_sequence(open_prices),
        "entry_filled_days": len(open_prices),
        "entry_min_low": optional_positive_float(valid_lows.min() if len(valid_lows) else math.nan),
        "entry_max_high": optional_positive_float(valid_highs.max() if len(valid_highs) else math.nan),
    }


def build_split_open_entries(
    signals_df: pd.DataFrame,
    eligible_by_event: dict[str, dict[str, dict[str, Any]]],
    signal_candidates: dict[str, dict[str, pd.Timestamp]],
    ohlcv_by_symbol: dict[str, pd.DataFrame],
    config: StudyConfig,
    *,
    entry_fill_cache: dict[tuple[str, pd.Timestamp, int], dict[str, Any]] | None = None,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    entry_rows: list[dict[str, Any]] = []
    skip_rows: list[dict[str, Any]] = []

    for _, signal in signals_df.iterrows():
        signal_id = str(signal["signal_id"])
        event_id = str(signal["crash_event_id"])
        benchmark_symbol = str(signal["benchmark_symbol"])
        trigger_date = pd.Timestamp(signal["crash_trigger_date"])
        signal_date = pd.Timestamp(signal["signal_date"])
        candidates = signal_candidates.get(signal_id, {})
        candidate_count = len(candidates)
        candidate_notional = config.basket_notional / candidate_count if candidate_count else math.nan

        for altcoin_symbol, retest_date in candidates.items():
            info = eligible_by_event[event_id][altcoin_symbol]
            alt_crash_low_date = pd.Timestamp(info["alt_crash_low_date"])
            candidate_activation_date = max(signal_date, pd.Timestamp(retest_date))
            entry_start_date = candidate_activation_date + pd.Timedelta(
                config.open_entry_delay_days,
                unit="D",
            )
            entry_end_date = entry_start_date + pd.Timedelta(config.open_entry_split_days - 1, unit="D")
            fill_key = (altcoin_symbol, entry_start_date, config.open_entry_split_days)
            if entry_fill_cache is not None and fill_key in entry_fill_cache:
                fill_result = entry_fill_cache[fill_key]
            else:
                fill_result = find_split_open_entry(
                    ohlcv_by_symbol[altcoin_symbol],
                    entry_start_date,
                    config.open_entry_split_days,
                )
                if entry_fill_cache is not None:
                    entry_fill_cache[fill_key] = fill_result
            fill_status = str(fill_result.get("fill_status", "skipped"))
            skip_reason = str(fill_result.get("skip_reason", ""))
            entry_date = fill_result.get("entry_date")
            days_from_signal_to_entry = (
                int((pd.Timestamp(entry_date) - signal_date).days) if entry_date is not None else math.nan
            )
            days_from_crash_to_entry = (
                int((pd.Timestamp(entry_date) - trigger_date).days) if entry_date is not None else math.nan
            )

            entry_rows.append(
                {
                    "signal_id": signal_id,
                    "crash_event_id": event_id,
                    "benchmark_symbol": benchmark_symbol,
                    "crash_trigger_date": date_str(trigger_date),
                    "altcoin_symbol": altcoin_symbol,
                    "retest_tolerance": signal["retest_tolerance"],
                    "breadth_threshold": signal["breadth_threshold"],
                    "signal_date": date_str(signal_date),
                    "first_retest_date": date_str(retest_date),
                    "candidate_activation_date": date_str(candidate_activation_date),
                    "entry_start_date": date_str(entry_start_date),
                    "entry_end_date": date_str(entry_end_date),
                    "entry_requested_days": config.open_entry_split_days,
                    "entry_filled_days": fill_result.get("entry_filled_days", 0),
                    "alt_crash_low_date": date_str(alt_crash_low_date),
                    "alt_crash_low": info["alt_crash_low"],
                    "fill_status": fill_status,
                    "skip_reason": skip_reason,
                    "entry_date": date_str(entry_date) if entry_date is not None else "",
                    "entry_price": fill_result.get("entry_price", math.nan),
                    "entry_avg_open": fill_result.get("entry_avg_open", math.nan),
                    "entry_open_prices": fill_result.get("entry_open_prices", ""),
                    "entry_min_low": fill_result.get("entry_min_low", math.nan),
                    "entry_max_high": fill_result.get("entry_max_high", math.nan),
                    "days_from_signal_to_entry": days_from_signal_to_entry,
                    "days_from_crash_to_entry": days_from_crash_to_entry,
                    "candidate_notional": candidate_notional,
                    "filled_basket_notional": math.nan,
                }
            )

            if fill_status != "filled":
                skip_rows.append(
                    make_skip_row(
                        "open_split_entry",
                        skip_reason,
                        event_id,
                        benchmark_symbol,
                        date_str(trigger_date),
                        altcoin_symbol,
                        float(signal["retest_tolerance"]),
                        float(signal["breadth_threshold"]),
                        date_str(signal_date),
                    )
                )

    entries_df = pd.DataFrame(entry_rows, columns=OPEN_ENTRY_COLUMNS)
    if not entries_df.empty:
        filled_counts = entries_df[entries_df["fill_status"] == "filled"].groupby("signal_id").size()
        for signal_id, filled_count in filled_counts.items():
            mask = (entries_df["signal_id"] == signal_id) & (entries_df["fill_status"] == "filled")
            entries_df.loc[mask, "filled_basket_notional"] = config.basket_notional / filled_count

    skips_df = pd.DataFrame(skip_rows, columns=SKIP_COLUMNS)
    return entries_df, skips_df


def get_valid_close(df: pd.DataFrame, when: pd.Timestamp) -> float | None:
    if when not in df.index:
        return None
    value = df.loc[when, "close"]
    if not is_finite_positive(value):
        return None
    return float(value)


def build_trade_returns(
    entries_df: pd.DataFrame,
    ohlcv_by_symbol: dict[str, pd.DataFrame],
    config: StudyConfig,
    *,
    outcome_cache: dict | None = None,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    trade_rows: list[dict[str, Any]] = []
    skip_rows: list[dict[str, Any]] = []

    if entries_df.empty:
        return pd.DataFrame(columns=TRADE_RETURN_COLUMNS), pd.DataFrame(columns=SKIP_COLUMNS)

    filled_entries = entries_df[entries_df["fill_status"] == "filled"].copy()
    low_paths = {}
    for entry in records(filled_entries):
        altcoin_symbol = str(entry["altcoin_symbol"])
        entry_date = pd.Timestamp(entry["entry_date"])
        entry_price = float(entry["entry_price"])
        entry_open_prices = parse_float_sequence(entry["entry_open_prices"])
        alt_df = ohlcv_by_symbol[altcoin_symbol]
        for forward_window in config.forward_windows:
            exit_date = entry_date + pd.Timedelta(forward_window, unit="D")
            # The same physical entry may occur under several tolerances,
            # breadth thresholds, or admission windows. Only cache price-path
            # outcomes, not identities, notional amounts or event references.
            key = (altcoin_symbol, entry["entry_start_date"], entry_date,
                   tuple(entry_open_prices), forward_window, config.return_mode)
            cached = outcome_cache.get(key) if outcome_cache is not None else None
            if cached is None:
                exit_close = get_valid_close(alt_df, exit_date)
                return_pct = mae_pct = None
                if exit_close is not None:
                    if altcoin_symbol not in low_paths:
                        low_paths[altcoin_symbol] = CandleLows(alt_df)
                    return_pct = split_entry_return(entry_open_prices, exit_close, config.return_mode) * 100
                    mae_pct = low_paths[altcoin_symbol].twap_mae(entry["entry_start_date"], exit_date, entry_open_prices)
                cached = (exit_close, return_pct, mae_pct)
                if outcome_cache is not None:
                    outcome_cache[key] = cached
            exit_close, return_pct, mae_pct = cached
            if exit_close is None:
                skip_rows.append(
                    make_skip_row(
                        "trade_return",
                        "exit close unavailable",
                        str(entry["crash_event_id"]),
                        str(entry["benchmark_symbol"]),
                        str(entry["crash_trigger_date"]),
                        altcoin_symbol,
                        float(entry["retest_tolerance"]),
                        float(entry["breadth_threshold"]),
                        str(entry["signal_date"]),
                        forward_window,
                    )
                )
                continue

            trade_rows.append(
                {
                    "signal_id": entry["signal_id"],
                    "crash_event_id": entry["crash_event_id"],
                    "benchmark_symbol": entry["benchmark_symbol"],
                    "crash_trigger_date": entry["crash_trigger_date"],
                    "altcoin_symbol": altcoin_symbol,
                    "retest_tolerance": entry["retest_tolerance"],
                    "breadth_threshold": entry["breadth_threshold"],
                    "signal_date": entry["signal_date"],
                    "entry_date": date_str(entry_date),
                    "entry_start_date": entry["entry_start_date"],
                    "entry_end_date": entry["entry_end_date"],
                    "entry_filled_days": entry["entry_filled_days"],
                    "entry_price": entry_price,
                    "forward_window_days": forward_window,
                    "exit_date": date_str(exit_date),
                    "exit_close": exit_close,
                    "return_pct": return_pct,
                    "mae_pct": mae_pct,
                    "candidate_notional": entry["candidate_notional"],
                    "filled_basket_notional": entry["filled_basket_notional"],
                }
            )

    trades_df = pd.DataFrame(trade_rows, columns=TRADE_RETURN_COLUMNS)
    skips_df = pd.DataFrame(skip_rows, columns=SKIP_COLUMNS)
    return trades_df, skips_df


def summarize_results(
    signals_df: pd.DataFrame,
    entries_df: pd.DataFrame,
    trade_returns_df: pd.DataFrame,
    config: StudyConfig,
) -> pd.DataFrame:
    if signals_df.empty:
        return pd.DataFrame(columns=SUMMARY_COLUMNS)

    summary_rows: list[dict[str, Any]] = []
    for _, signal in signals_df.iterrows():
        signal_id = str(signal["signal_id"])
        signal_entries = entries_df[entries_df["signal_id"] == signal_id] if not entries_df.empty else pd.DataFrame()
        filled_entries = (
            signal_entries[signal_entries["fill_status"] == "filled"] if not signal_entries.empty else pd.DataFrame()
        )
        candidates_count = int(len(signal_entries))
        filled_count = int(len(filled_entries))
        skipped_entry_unavailable_count = (
            int((signal_entries["fill_status"] != "filled").sum()) if not signal_entries.empty else 0
        )
        fill_rate_pct = filled_count / candidates_count * 100 if candidates_count else math.nan
        avg_days_signal_to_entry = (
            pd.to_numeric(filled_entries["days_from_signal_to_entry"], errors="coerce").mean()
            if filled_count
            else math.nan
        )
        avg_days_crash_to_entry = (
            pd.to_numeric(filled_entries["days_from_crash_to_entry"], errors="coerce").mean()
            if filled_count
            else math.nan
        )

        for forward_window in config.forward_windows:
            if trade_returns_df.empty:
                returns = pd.Series(dtype="float64")
            else:
                returns = pd.to_numeric(
                    trade_returns_df[
                        (trade_returns_df["signal_id"] == signal_id)
                        & (trade_returns_df["forward_window_days"] == forward_window)
                    ]["return_pct"],
                    errors="coerce",
                ).dropna()

            returned_filled_count = int(len(returns))
            missing_exit_count = max(filled_count - returned_filled_count, 0)
            if returned_filled_count:
                average_return = float(returns.mean())
                median_return = float(returns.median())
                win_rate = float((returns > 0).mean() * 100)
                min_return = float(returns.min())
                max_return = float(returns.max())
                filled_basket_return = average_return
                candidate_basket_return = float(returns.sum() / candidates_count) if candidates_count else math.nan
            elif filled_count == 0 and candidates_count:
                average_return = math.nan
                median_return = math.nan
                win_rate = math.nan
                min_return = math.nan
                max_return = math.nan
                filled_basket_return = math.nan
                candidate_basket_return = 0.0
            else:
                average_return = math.nan
                median_return = math.nan
                win_rate = math.nan
                min_return = math.nan
                max_return = math.nan
                filled_basket_return = math.nan
                candidate_basket_return = math.nan

            summary_rows.append(
                {
                    "benchmark_symbol": signal["benchmark_symbol"],
                    "crash_trigger_date": signal["crash_trigger_date"],
                    "retest_tolerance": signal["retest_tolerance"],
                    "breadth_threshold": signal["breadth_threshold"],
                    "forward_window_days": forward_window,
                    "candidates_count": candidates_count,
                    "filled_count": filled_count,
                    "returned_filled_count": returned_filled_count,
                    "missing_exit_count": missing_exit_count,
                    "skipped_entry_unavailable_count": skipped_entry_unavailable_count,
                    "fill_rate_pct": fill_rate_pct,
                    "average_return_pct": average_return,
                    "median_return_pct": median_return,
                    "win_rate_pct": win_rate,
                    "equal_weight_filled_basket_return_pct": filled_basket_return,
                    "equal_weight_candidate_basket_return_pct": candidate_basket_return,
                    "min_return_pct": min_return,
                    "max_return_pct": max_return,
                    "average_days_from_crash_to_signal": signal["days_from_crash_to_signal"],
                    "average_days_from_signal_to_entry": avg_days_signal_to_entry,
                    "average_days_from_crash_to_entry": avg_days_crash_to_entry,
                }
            )

    summary_df = pd.DataFrame(summary_rows, columns=SUMMARY_COLUMNS)
    return summary_df.sort_values(
        ["benchmark_symbol", "crash_trigger_date", "retest_tolerance", "breadth_threshold", "forward_window_days"]
    )


def run_study(
    config: ResolvedStudyConfig,
) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame, pd.DataFrame, pd.DataFrame, pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    ohlcv_by_symbol = load_all_ohlcv(config)
    crash_events_df = find_crash_events(config, ohlcv_by_symbol)
    print(f"Total benchmark {config.event_name} events found: {len(crash_events_df):,}")

    eligible_universe_df, eligible_by_event, eligibility_skips_df = build_eligible_universe(
        crash_events_df, ohlcv_by_symbol, config
    )
    print(
        f"Eligible event/altcoin denominator rows after {config.event_name}-day top "
        f"{config.crash_day_volume_top_n} volume filter: "
        f"{len(eligible_universe_df):,}"
    )

    timeline_df, signals_df, signal_candidates, signal_skips_df = build_retest_breadth(
        crash_events_df, eligible_by_event, ohlcv_by_symbol, config
    )
    print(f"Retest breadth timeline rows: {len(timeline_df):,}")
    print(f"Breadth signals fired: {len(signals_df):,}")

    entries_df, entry_skips_df = build_split_open_entries(
        signals_df, eligible_by_event, signal_candidates, ohlcv_by_symbol, config
    )
    filled_count = int((entries_df["fill_status"] == "filled").sum()) if not entries_df.empty else 0
    print(f"Split open entry candidate rows: {len(entries_df):,}; filled entries: {filled_count:,}")

    trade_returns_df, trade_skips_df = build_trade_returns(entries_df, ohlcv_by_symbol, config)
    print(f"Trade return rows: {len(trade_returns_df):,}")

    summary_df = summarize_results(signals_df, entries_df, trade_returns_df, config)
    skip_rows: list[dict[str, Any]] = []
    for frame in (eligibility_skips_df, signal_skips_df, entry_skips_df, trade_skips_df):
        if not frame.empty:
            skip_rows.extend(frame.reindex(columns=SKIP_COLUMNS).to_dict("records"))
    skips_df = pd.DataFrame(skip_rows, columns=SKIP_COLUMNS)

    return (
        crash_events_df,
        eligible_universe_df,
        timeline_df,
        signals_df,
        entries_df,
        trade_returns_df,
        summary_df,
        skips_df,
    )


PARAMETER_KEYS = ("benchmark_symbol", "retest_tolerance", "breadth_threshold", "forward_window_days")


def retained_parameter_keys(returns: pd.DataFrame) -> pd.DataFrame:
    """Count completed trades separately for each full parameter identity."""
    counts = returns.groupby(list(PARAMETER_KEYS)).size()
    return counts[counts >= MIN_CLOSED_TRADES].reset_index()[list(PARAMETER_KEYS)]


def filter_single_results(frames):
    keys = retained_parameter_keys(frames[5])
    if keys.empty:
        return tuple(frame.iloc[:0].copy() for frame in frames), keys
    filtered = []
    for index, frame in enumerate(frames):
        columns = [name for name in PARAMETER_KEYS if name in frame.columns]
        if index == 7:
            # Skip records at earlier stages have no tolerance/breadth/horizon.
            mask = pd.Series(False, index=frame.index)
            for key in keys.to_dict("records"):
                matches = pd.Series(True, index=frame.index)
                for name in columns:
                    matches &= frame[name].isna() | frame[name].eq("") | frame[name].eq(key[name])
                mask |= matches
            filtered.append(frame.loc[mask])
        else:
            filtered.append(frame.merge(keys[columns].drop_duplicates(), on=columns, how="inner"))
    return tuple(filtered), keys


def write_outputs(
    crash_events_df: pd.DataFrame,
    eligible_universe_df: pd.DataFrame,
    timeline_df: pd.DataFrame,
    signals_df: pd.DataFrame,
    entries_df: pd.DataFrame,
    trade_returns_df: pd.DataFrame,
    summary_df: pd.DataFrame,
    skips_df: pd.DataFrame,
    config: StudyConfig,
) -> dict[str, Path]:
    retained = None
    if MIN_CLOSED_TRADES > 0:
        frames, retained = filter_single_results((
            crash_events_df, eligible_universe_df, timeline_df, signals_df, entries_df,
            trade_returns_df, summary_df, skips_df,
        ))
        if retained.empty:
            return {}
        (crash_events_df, eligible_universe_df, timeline_df, signals_df, entries_df,
         trade_returns_df, summary_df, skips_df) = frames
    output_dir = Path(config.output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)

    paths = {
        "crash_events": output_dir / config.crash_events_filename,
        "eligible_universe": output_dir / config.eligible_universe_filename,
        "retest_breadth_timeline": output_dir / config.retest_breadth_timeline_filename,
        "breadth_signals": output_dir / config.breadth_signals_filename,
        "open_entries": output_dir / config.open_entries_filename,
        "trade_returns": output_dir / config.trade_returns_filename,
        "trade_fills": output_dir / "trade_fills.csv",
        "summary": output_dir / config.summary_filename,
        "skip_log": output_dir / config.skip_log_filename,
        "config": output_dir / config.config_filename,
    }

    crash_events_df.to_csv(paths["crash_events"], index=False)
    eligible_universe_df.to_csv(paths["eligible_universe"], index=False)
    timeline_df.to_csv(paths["retest_breadth_timeline"], index=False)
    signals_df.to_csv(paths["breadth_signals"], index=False)
    entries_df.to_csv(paths["open_entries"], index=False)
    canonical_trades, canonical_fills = canonical_crash_trades(
        entries_df,
        trade_returns_df,
        config,
        strategy_id=config.strategy_id,
        split_entry=True,
    )
    if retained is not None:
        keys = set(retained.itertuples(index=False, name=None))
        canonical_trades = [
            row for row in canonical_trades
            if (row["benchmark_symbol"], row["retest_tolerance_fraction"],
                row["breadth_threshold_fraction"], row["research_horizon_days"]) in keys
        ]
        trade_ids = {row["trade_id"] for row in canonical_trades}
        canonical_fills = [row for row in canonical_fills if row["trade_id"] in trade_ids]
    canonical_trade_frame = write_trade_csv(
        canonical_trades,
        paths["trade_returns"],
        extension_columns=CRASH_TRADE_EXTENSIONS,
    )
    write_fill_csv(
        canonical_fills,
        paths["trade_fills"],
        extension_columns=CRASH_FILL_EXTENSIONS,
        parent_trade_ids=canonical_trade_frame["trade_id"].tolist(),
    )
    summary_df.to_csv(paths["summary"], index=False)
    skips_df.to_csv(paths["skip_log"], index=False)

    saved_config = resolved_settings(config)
    saved_config["generated_at_utc"] = datetime.now(timezone.utc).isoformat()
    saved_config["trigger_window_days"] = config.crash_window_days
    if retained is not None:
        saved_config["minimum_closed_trades"] = MIN_CLOSED_TRADES
        saved_config["retained_parameters"] = retained.to_dict("records")
    if config.is_spike:
        saved_config["methodology_version"] = config.methodology_version
        saved_config["legacy_column_mapping"] = {"alt_crash_low": "spike-window high", "alt_crash_low_date": "spike-window high date", "crash": "spike"}
    with paths["config"].open("w", encoding="utf-8") as config_file:
        json.dump(saved_config, config_file, indent=2, sort_keys=True)

    return paths


def sanity_result(label: str, passed: bool, detail: str = "") -> bool:
    status = "PASS" if passed else "FAIL"
    suffix = f" - {detail}" if detail else ""
    print(f"  {status}: {label}{suffix}")
    return passed


def run_sanity_checks(
    crash_events_df: pd.DataFrame,
    eligible_universe_df: pd.DataFrame,
    timeline_df: pd.DataFrame,
    signals_df: pd.DataFrame,
    entries_df: pd.DataFrame,
    config: StudyConfig,
) -> None:
    if not config.sanity_check:
        return

    print("\nSanity checks")
    print("-" * 80)
    checks: list[bool] = []
    checks.append(sanity_result(f"{config.event_name} events are found", not crash_events_df.empty, f"{len(crash_events_df):,} row(s)"))
    checks.append(
        sanity_result(
            "eligible universe is non-empty",
            not eligible_universe_df.empty,
            f"{len(eligible_universe_df):,} row(s)",
        )
    )
    if eligible_universe_df.empty:
        volume_filter_ok = True
        volume_filter_detail = "no eligible rows"
    else:
        volume_ranks = pd.to_numeric(
            eligible_universe_df["crash_day_volume_rank"], errors="coerce"
        )
        quote_volumes = pd.to_numeric(
            eligible_universe_df["crash_day_quote_volume"], errors="coerce"
        )
        volume_filter_ok = bool(
            volume_ranks.notna().all()
            and volume_ranks.between(1, config.crash_day_volume_top_n).all()
            and np.isfinite(quote_volumes).all()
            and (quote_volumes > 0).all()
        )
        volume_filter_detail = (
            f"top {config.crash_day_volume_top_n}; "
            f"{len(eligible_universe_df):,} row(s) checked"
        )
    checks.append(
        sanity_result(
            f"eligible symbols pass the {config.event_name}-day quote-volume rank filter",
            volume_filter_ok,
            volume_filter_detail,
        )
    )
    if timeline_df.empty:
        checks.append(sanity_result("retest breadth percentages are between 0 and 100", False, "timeline is empty"))
    else:
        breadth = pd.to_numeric(timeline_df["retest_breadth_pct"], errors="coerce")
        checks.append(
            sanity_result(
                "retest breadth percentages are between 0 and 100",
                bool(((breadth >= 0) & (breadth <= 100)).all()),
            )
        )

    first_crossing_ok = True
    for _, signal in signals_df.iterrows():
        subset = timeline_df[
            (timeline_df["crash_event_id"] == signal["crash_event_id"])
            & (timeline_df["retest_tolerance"] == signal["retest_tolerance"])
        ].copy()
        subset["date_ts"] = pd.to_datetime(subset["date"])
        signal_date = pd.Timestamp(signal["signal_date"])
        threshold = float(signal["breadth_threshold"])
        at_signal = subset[subset["date_ts"] == signal_date]
        before_signal = subset[subset["date_ts"] < signal_date]
        if at_signal.empty:
            first_crossing_ok = False
            break
        crosses_at_signal = float(at_signal.iloc[0]["retest_breadth"]) >= threshold
        no_earlier_cross = bool((before_signal["retest_breadth"] < threshold).all())
        if not crosses_at_signal or not no_earlier_cross:
            first_crossing_ok = False
            break
    checks.append(
        sanity_result(
            "threshold dates are first dates crossing each threshold",
            first_crossing_ok,
            f"{len(signals_df):,} signal(s) checked",
        )
    )

    if entries_df.empty:
        checks.append(sanity_result("candidate retests are within the post-signal inclusion window", len(signals_df) == 0))
        checks.append(sanity_result("split open entries use the configured candidate activation offset", len(signals_df) == 0))
        checks.append(sanity_result("filled entry prices equal the equal-notional effective open", True, "no fills"))
        checks.append(sanity_result("skipped tokens are not bought later", True, "no entry rows"))
    else:
        entries_working = entries_df.copy()
        entries_working["signal_date_ts"] = pd.to_datetime(entries_working["signal_date"])
        entries_working["first_retest_date_ts"] = pd.to_datetime(entries_working["first_retest_date"])
        entries_working["candidate_activation_date_ts"] = pd.to_datetime(entries_working["candidate_activation_date"])
        signals_working = signals_df.copy()
        signals_working["candidate_inclusion_end_date_ts"] = pd.to_datetime(
            signals_working["candidate_inclusion_end_date"]
        )
        entries_working = entries_working.merge(
            signals_working[["signal_id", "candidate_inclusion_end_date_ts"]],
            on="signal_id",
            how="left",
        )
        candidates_in_window = bool(
            (
                entries_working["first_retest_date_ts"] <= entries_working["candidate_inclusion_end_date_ts"]
            ).all()
        )
        activation_ok = bool(
            (
                entries_working["candidate_activation_date_ts"]
                == entries_working[["signal_date_ts", "first_retest_date_ts"]].max(axis=1)
            ).all()
        )
        signal_candidate_counts = entries_working.groupby("signal_id").size()
        for _, signal in signals_df.iterrows():
            if int(signal_candidate_counts.get(signal["signal_id"], 0)) != int(signal["candidates_count"]):
                candidates_in_window = False
                break
        checks.append(
            sanity_result(
                "candidate retests are within the post-signal inclusion window",
                candidates_in_window and activation_ok,
            )
        )

        entry_starts = pd.to_datetime(entries_working["entry_start_date"])
        entry_ends = pd.to_datetime(entries_working["entry_end_date"])
        expected_starts = entries_working["candidate_activation_date_ts"] + pd.to_timedelta(
            config.open_entry_delay_days,
            unit="D",
        )
        expected_ends = expected_starts + pd.to_timedelta(config.open_entry_split_days - 1, unit="D")
        requested_days_ok = bool(
            (pd.to_numeric(entries_working["entry_requested_days"], errors="coerce") == config.open_entry_split_days).all()
        )
        target_ok = bool(
            (entry_starts == expected_starts).all()
            and (entry_ends == expected_ends).all()
            and requested_days_ok
        )
        checks.append(sanity_result("split open entries use the configured candidate activation offset", target_ok))

        filled = entries_working[entries_working["fill_status"] == "filled"].copy()
        if filled.empty:
            fill_open_ok = True
            detail = "no fills"
        else:
            effective_prices = filled["entry_open_prices"].map(lambda value: equal_notional_effective_price(parse_float_sequence(value)))
            fill_open_ok = bool(
                np.isclose(
                    pd.to_numeric(filled["entry_price"], errors="coerce"),
                    pd.to_numeric(effective_prices, errors="coerce"),
                    equal_nan=False,
                ).all()
                and (pd.to_datetime(filled["entry_date"]) == pd.to_datetime(filled["entry_end_date"])).all()
                and (pd.to_numeric(filled["entry_filled_days"], errors="coerce") == config.open_entry_split_days).all()
            )
            detail = f"{len(filled):,} fill(s) checked"
        checks.append(sanity_result("filled entry prices equal the equal-notional effective open", fill_open_ok, detail))

        duplicate_status = entries_working.groupby(["signal_id", "altcoin_symbol"])["fill_status"].nunique()
        skipped_not_rebought = bool((duplicate_status <= 1).all())
        checks.append(sanity_result("skipped tokens are not bought later", skipped_not_rebought))

        if config.sanity_check_rows > 0 and not signals_df.empty:
            print("\nSignal samples")
            print(signals_df.head(config.sanity_check_rows).to_string(index=False))
            print("\nEntry samples")
            print(entries_df.head(config.sanity_check_rows).to_string(index=False))

    if not all(checks):
        raise ValueError("One or more sanity checks failed")


def format_metric(value: Any, digits: int = 2) -> str:
    if pd.isna(value):
        return ""
    if isinstance(value, (int, np.integer)):
        return f"{int(value):,}"
    if isinstance(value, (float, np.floating)):
        return f"{float(value):,.{digits}f}"
    return str(value)


def print_table(title: str, df: pd.DataFrame, digits: int = 2) -> None:
    print(f"\n{title}")
    if df.empty:
        print("  No rows")
        return
    formatters = {column: (lambda value, digits=digits: format_metric(value, digits)) for column in df.columns}
    print(df.to_string(index=False, formatters=formatters, na_rep=""))


def numeric_series(values: Any) -> pd.Series:
    return pd.to_numeric(values, errors="coerce").dropna()


def safe_mean(values: Any) -> float:
    series = numeric_series(values)
    return float(series.mean()) if not series.empty else math.nan


def safe_median(values: Any) -> float:
    series = numeric_series(values)
    return float(series.median()) if not series.empty else math.nan


def positive_rate(values: Any) -> float:
    series = numeric_series(values)
    return float((series > 0).mean() * 100) if not series.empty else math.nan


def print_forward_window_summary(summary_df: pd.DataFrame) -> None:
    if summary_df.empty:
        print_table("Performance by forward window", pd.DataFrame())
        return

    grouped = summary_df.groupby("forward_window_days")
    rows = []
    for forward_window, frame in grouped:
        candidate_returns = pd.to_numeric(
            frame["equal_weight_candidate_basket_return_pct"],
            errors="coerce",
        )
        filled_returns = pd.to_numeric(
            frame["equal_weight_filled_basket_return_pct"],
            errors="coerce",
        )
        rows.append(
            {
                "hold_d": int(forward_window),
                "signals": int(len(frame)),
                "avg_candidates": safe_mean(frame["candidates_count"]),
                "avg_filled": safe_mean(frame["filled_count"]),
                "fill_rate_%": safe_mean(frame["fill_rate_pct"]),
                "candidate_mean_%": safe_mean(candidate_returns),
                "candidate_median_%": safe_median(candidate_returns),
                "positive_signals_%": positive_rate(candidate_returns),
                "filled_mean_%": safe_mean(filled_returns),
                "filled_median_%": safe_median(filled_returns),
                "missing_exits": int(frame["missing_exit_count"].sum()),
            }
        )

    print_table("Performance by forward window", pd.DataFrame(rows))


def print_breadth_threshold_summary(summary_df: pd.DataFrame) -> None:
    if summary_df.empty:
        print_table("Performance by breadth threshold", pd.DataFrame())
        return

    rows = []
    grouped = summary_df.groupby(["breadth_threshold", "forward_window_days"])
    for (threshold, forward_window), frame in grouped:
        candidate_returns = pd.to_numeric(
            frame["equal_weight_candidate_basket_return_pct"],
            errors="coerce",
        )
        rows.append(
            {
                "breadth": threshold,
                "hold_d": int(forward_window),
                "signals": int(len(frame)),
                "candidate_mean_%": safe_mean(candidate_returns),
                "candidate_median_%": safe_median(candidate_returns),
                "positive_signals_%": positive_rate(candidate_returns),
                "fill_rate_%": safe_mean(frame["fill_rate_pct"]),
                "avg_candidates": safe_mean(frame["candidates_count"]),
            }
        )

    print_table("Performance by breadth threshold", pd.DataFrame(rows))


def grouped_performance_rows(summary_df: pd.DataFrame, group_columns: list[str]) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    grouped = summary_df.groupby(group_columns + ["forward_window_days"])
    for group_key, frame in grouped:
        if not isinstance(group_key, tuple):
            group_key = (group_key,)
        group_values = dict(zip(group_columns + ["forward_window_days"], group_key))
        candidate_returns = pd.to_numeric(
            frame["equal_weight_candidate_basket_return_pct"],
            errors="coerce",
        )
        row: dict[str, Any] = {}
        for column in group_columns:
            if column == "retest_tolerance":
                row["tolerance"] = group_values[column]
            elif column == "breadth_threshold":
                row["breadth"] = group_values[column]
            else:
                row[column] = group_values[column]
        row.update(
            {
                "hold_d": int(group_values["forward_window_days"]),
                "signals": int(len(frame)),
                "candidate_mean_%": safe_mean(candidate_returns),
                "candidate_median_%": safe_median(candidate_returns),
                "positive_signals_%": positive_rate(candidate_returns),
                "fill_rate_%": safe_mean(frame["fill_rate_pct"]),
                "avg_candidates": safe_mean(frame["candidates_count"]),
            }
        )
        rows.append(row)
    return rows


def print_retest_tolerance_summary(summary_df: pd.DataFrame) -> None:
    if summary_df.empty:
        print_table("Performance by retest tolerance", pd.DataFrame())
        return

    rows = grouped_performance_rows(summary_df, ["retest_tolerance"])
    print_table("Performance by retest tolerance", pd.DataFrame(rows))


def print_tolerance_breadth_summary(summary_df: pd.DataFrame) -> None:
    if summary_df.empty:
        print_table("Performance by tolerance + breadth", pd.DataFrame())
        return

    rows = grouped_performance_rows(summary_df, ["retest_tolerance", "breadth_threshold"])
    print_table("Performance by tolerance + breadth", pd.DataFrame(rows))


def print_candidate_timing_summary(
    signals_df: pd.DataFrame,
    entries_df: pd.DataFrame,
    trade_returns_df: pd.DataFrame,
    config: StudyConfig,
) -> None:
    if signals_df.empty or entries_df.empty:
        print_table("Candidate timing summary", pd.DataFrame())
        return

    timing_rows: list[dict[str, Any]] = []
    if "unique_retested_altcoins_at_signal" in signals_df.columns:
        late_candidates = (
            pd.to_numeric(signals_df["candidates_count"], errors="coerce")
            - pd.to_numeric(signals_df["unique_retested_altcoins_at_signal"], errors="coerce")
        ).clip(lower=0)
        timing_rows.append(
            {
                "metric": "signals_with_late_candidates",
                "value": f"{int((late_candidates > 0).sum()):,}",
            }
        )
        timing_rows.append({"metric": "late_candidates_total", "value": f"{int(late_candidates.sum()):,}"})
        timing_rows.append({"metric": "late_candidates_avg_per_signal", "value": f"{late_candidates.mean():.2f}"})
        timing_rows.append({"metric": "late_candidates_max_signal", "value": f"{int(late_candidates.max()):,}"})
    timing_rows.append({"metric": "post_signal_candidate_window_days", "value": str(config.post_signal_candidate_window_days)})
    timing_rows.append({"metric": "open_entry_split_days", "value": str(config.open_entry_split_days)})
    print_table("Candidate timing summary", pd.DataFrame(timing_rows))

    entries = entries_df.copy()
    entries["signal_date_ts"] = pd.to_datetime(entries["signal_date"])
    entries["first_retest_date_ts"] = pd.to_datetime(entries["first_retest_date"])
    entries["candidate_group"] = np.where(
        entries["first_retest_date_ts"] > entries["signal_date_ts"],
        "late",
        "at_signal",
    )
    entries["is_filled"] = entries["fill_status"] == "filled"
    entry_rows = []
    for group_name, frame in entries.groupby("candidate_group"):
        entry_rows.append(
            {
                "candidate_group": group_name,
                "candidates": int(len(frame)),
                "filled": int(frame["is_filled"].sum()),
                "fill_rate_%": frame["is_filled"].mean() * 100 if len(frame) else math.nan,
                "entry_skips": int((frame["fill_status"] != "filled").sum()),
                "avg_days_signal_to_entry": safe_mean(frame["days_from_signal_to_entry"]),
                "median_days_signal_to_entry": safe_median(frame["days_from_signal_to_entry"]),
            }
        )
    print_table("Entries by candidate timing", pd.DataFrame(entry_rows))

    if trade_returns_df.empty:
        print_table("Candidate-timing expected contribution", pd.DataFrame())
        return

    entry_flags = entries[["signal_id", "altcoin_symbol", "candidate_group"]].copy()
    group_counts = (
        entry_flags.groupby(["signal_id", "candidate_group"])
        .size()
        .rename("candidate_count")
        .reset_index()
    )
    returned = trade_returns_df[["signal_id", "altcoin_symbol", "forward_window_days", "return_pct"]].merge(
        entry_flags,
        on=["signal_id", "altcoin_symbol"],
        how="left",
    )
    return_sums = (
        returned.groupby(["signal_id", "candidate_group", "forward_window_days"])
        .agg(return_sum=("return_pct", "sum"), returned_trades=("return_pct", "size"))
        .reset_index()
    )

    base_rows = []
    for _, group_row in group_counts.iterrows():
        for forward_window in config.forward_windows:
            base_rows.append(
                {
                    "signal_id": group_row["signal_id"],
                    "candidate_group": group_row["candidate_group"],
                    "forward_window_days": forward_window,
                    "candidate_count": int(group_row["candidate_count"]),
                }
            )
    contribution = pd.DataFrame(base_rows).merge(
        return_sums,
        on=["signal_id", "candidate_group", "forward_window_days"],
        how="left",
    )
    contribution["return_sum"] = contribution["return_sum"].fillna(0.0)
    contribution["returned_trades"] = contribution["returned_trades"].fillna(0).astype(int)
    contribution["candidate_basket_return_pct"] = (
        contribution["return_sum"] / contribution["candidate_count"]
    )

    rows = []
    grouped = contribution.groupby(["candidate_group", "forward_window_days"])
    for (group_name, forward_window), frame in grouped:
        returns = pd.to_numeric(frame["candidate_basket_return_pct"], errors="coerce")
        rows.append(
            {
                "candidate_group": group_name,
                "hold_d": int(forward_window),
                "signal_groups": int(len(frame)),
                "candidates": int(frame["candidate_count"].sum()),
                "returned_trades": int(frame["returned_trades"].sum()),
                "candidate_mean_%": safe_mean(returns),
                "candidate_median_%": safe_median(returns),
                "positive_groups_%": (returns > 0).mean() * 100 if len(returns) else math.nan,
            }
        )

    print_table("Candidate-timing expected contribution", pd.DataFrame(rows))


def print_event_extremes(summary_df: pd.DataFrame, config: StudyConfig) -> None:
    if summary_df.empty or not config.forward_windows:
        print_table(f"Best/worst {config.event_name} dates", pd.DataFrame())
        return

    longest_window = max(config.forward_windows)
    event_summary = summary_df[summary_df["forward_window_days"] == longest_window].copy()
    if event_summary.empty:
        print_table(f"Best/worst {config.event_name} dates at {longest_window}d", pd.DataFrame())
        return

    grouped = event_summary.groupby("crash_trigger_date")
    rows = []
    for trigger_date, frame in grouped:
        returns = pd.to_numeric(frame["equal_weight_candidate_basket_return_pct"], errors="coerce")
        rows.append(
            {
                f"{config.event_name}_date": date_str(trigger_date),
                "candidate_mean_%": safe_mean(returns),
                "candidate_median_%": safe_median(returns),
                "positive_params_%": positive_rate(returns),
                "avg_candidates": safe_mean(frame["candidates_count"]),
                "fill_rate_%": safe_mean(frame["fill_rate_pct"]),
            }
        )

    event_df = pd.DataFrame(rows).dropna(subset=["candidate_mean_%"])
    if event_df.empty:
        print_table(f"Best/worst {config.event_name} dates at {longest_window}d", event_df)
        return

    worst = event_df.nsmallest(5, "candidate_mean_%").assign(rank_group="worst")
    best = event_df.nlargest(5, "candidate_mean_%").assign(rank_group="best")
    print_table(
        f"Best/worst {config.event_name} dates at {longest_window}d",
        pd.concat([worst, best], ignore_index=True),
    )


def print_results_summary(
    signals_df: pd.DataFrame,
    entries_df: pd.DataFrame,
    trade_returns_df: pd.DataFrame,
    summary_df: pd.DataFrame,
    config: StudyConfig,
) -> None:
    print("\nResult summary")
    print("-" * 80)
    print_forward_window_summary(summary_df)
    print_breadth_threshold_summary(summary_df)
    print_retest_tolerance_summary(summary_df)
    print_tolerance_breadth_summary(summary_df)
    print_candidate_timing_summary(signals_df, entries_df, trade_returns_df, config)
    print_event_extremes(summary_df, config)


def top_parameter_strategies(results: pd.DataFrame) -> pd.DataFrame:
    """Rank complete parameter identities, not individual crash events."""
    ranked = results.loc[
        results["status"].eq("completed")
        & results["returned_filled_count"].gt(0)
        & np.isfinite(results["average_return_pct"])
        & np.isfinite(results["median_return_pct"])
    ].sort_values(
        ["average_return_pct", "median_return_pct", "returned_filled_count", "parameter_id"],
        ascending=[False, False, False, True],
    ).head(10).copy()
    ranked.insert(0, "rank", range(1, len(ranked) + 1))
    return ranked


def print_top_parameter_strategies(results: pd.DataFrame, return_mode: str, *, event_name: str = "crash") -> None:
    ranked = top_parameter_strategies(results)
    print("\nTop 10 parameter strategies (highest mean closed-trade return)")
    print(f"All completed trades are pooled across {event_name} events within each parameter set.")
    print(f"Returns use {return_mode} percentages before costs; no portfolio compounding.")
    if ranked.empty:
        print("  No parameter sets with completed trades.")
        return

    settings = ranked[[
        "rank", "benchmark_symbol", "crash_window_days", "crash_threshold",
        "crash_day_volume_top_n", "retest_window_days", "retest_tolerance",
        "breadth_threshold", "post_signal_candidate_window_days",
        "open_entry_delay_days", "open_entry_split_days", "forward_window_days",
    ]].copy()
    for column in ("crash_threshold", "retest_tolerance", "breadth_threshold"):
        settings[column] *= 100
    print_table("Parameter settings", settings.rename(columns={
        "benchmark_symbol": "benchmark", "crash_window_days": f"{event_name}_days",
        "crash_threshold": f"{event_name}_%", "crash_day_volume_top_n": "top_n",
        "retest_window_days": "retest_days", "retest_tolerance": "tolerance_%",
        "breadth_threshold": "breadth_%", "post_signal_candidate_window_days": "admission_days",
        "open_entry_delay_days": "delay_days", "open_entry_split_days": "split_days",
        "forward_window_days": "hold_days",
    }))

    metrics = ranked[[
        "rank", "signal_count", "candidates_count", "filled_count", "returned_filled_count",
        "average_return_pct", "median_return_pct", "win_rate_pct", "sample_stddev_return_pct",
        "min_completed_return_pct", "max_completed_return_pct", "mean_mae_pct", "worst_mae_pct",
        "fill_rate_pct",
    ]].copy()
    metrics["completion_%"] = 100 * metrics["returned_filled_count"] / metrics["filled_count"]
    print_table("Strategy metrics (one observation per completed trade)", metrics.rename(columns={
        "signal_count": "signals", "candidates_count": "candidates", "filled_count": "filled",
        "returned_filled_count": "closed_trades", "average_return_pct": "mean_%",
        "median_return_pct": "median_%", "win_rate_pct": "win_%",
        "sample_stddev_return_pct": "stddev_%", "min_completed_return_pct": "worst_%",
        "max_completed_return_pct": "best_%", "mean_mae_pct": "mean_MAE_%",
        "worst_mae_pct": "worst_MAE_%", "fill_rate_pct": "fill_%",
    }))


def print_top_sweep_parameters(artifact_path: Path) -> None:
    """Read the finalized sweep's existing parameter-level performance metrics."""
    with closing(duckdb.connect(str(artifact_path), read_only=True)) as connection:
        manifest = json.loads(connection.execute("SELECT manifest_json FROM manifest").fetchone()[0])
        results = connection.execute("""
            SELECT p.*, c.open_entry_split_days, c.open_entry_delay_days,
                   c.crash_threshold, c.crash_window_days, c.crash_day_volume_top_n,
                   c.retest_window_days, c.post_signal_candidate_window_days
            FROM parameter_metrics p JOIN configurations c USING (config_id)
            WHERE p.status = 'completed'
        """).fetchdf()
    if manifest["status"] != "complete":
        print("\nWARNING: Sweep is incomplete; parameter rankings are provisional.")
    print_top_parameter_strategies(results, manifest["resolved_settings"]["return_mode"],
                                   event_name="spike" if manifest["methodology_version"] == SpikeStudyConfig.methodology_version else "crash")


def print_top_single_config_parameters(config, events, universe, signals, entries, returns, summaries):
    results, _, _ = result_frames(
        config, sweep_config_id(config), events, universe, signals, entries, returns, summaries,
    )
    keys = ["benchmark_symbol", "retest_tolerance", "breadth_threshold", "forward_window_days"]
    trade_metrics = returns.groupby(keys).agg(
        sample_stddev_return_pct=("return_pct", "std"),
        min_completed_return_pct=("return_pct", "min"),
        max_completed_return_pct=("return_pct", "max"),
        mean_mae_pct=("mae_pct", "mean"),
        worst_mae_pct=("mae_pct", "min"),
    ).reset_index()
    results = results.merge(trade_metrics, on=keys, how="left")
    results = results.assign(**{name: getattr(config, name) for name in SWEEP_GRID_DEFAULTS})
    print_top_parameter_strategies(results, config.return_mode, event_name=config.event_name)


def print_output_paths(paths: dict[str, Path], *, event_name: str = "crash") -> None:
    print("\nOutput files")
    print(f"{event_name.title()} events: {paths['crash_events']}")
    print(f"Eligible universe: {paths['eligible_universe']}")
    print(f"Retest breadth timeline: {paths['retest_breadth_timeline']}")
    print(f"Breadth signals: {paths['breadth_signals']}")
    print(f"Split open entries: {paths['open_entries']}")
    print(f"Trade returns: {paths['trade_returns']}")
    print(f"Summary: {paths['summary']}")
    print(f"Skip log: {paths['skip_log']}")
    print(f"Config JSON: {paths['config']}")


SWEEP_SUMMARY_COLUMNS = tuple(SUMMARY_COLUMNS)
PARAMETER_COLUMNS = (
    "parameter_id", "benchmark_symbol", "retest_tolerance", "breadth_threshold",
    "forward_window_days", "status", "event_count", "eligible_event_count",
    "signal_count", "candidates_count", "filled_count",
    "returned_filled_count", "missing_exit_count",
    "skipped_entry_unavailable_count", "fill_rate_pct",
    "average_return_pct", "median_return_pct", "win_rate_pct",
)
ISSUE_COLUMNS = (
    "stage", "crash_event_id", "benchmark_symbol", "crash_trigger_date",
    "altcoin_symbol", "retest_tolerance", "breadth_threshold",
    "signal_date", "forward_window_days", "skip_reason",
)
CONFIG_COLUMNS = (
    "config_id", "open_entry_split_days", "open_entry_delay_days",
    "crash_threshold", "crash_window_days", "crash_day_volume_top_n",
    "retest_window_days", "post_signal_candidate_window_days", "status",
    "event_count", "eligible_count", "signal_count", "candidate_count",
    "filled_count", "completed_return_count", "issue_count", "failure",
)
INTEGER_COLUMNS = frozenset({
    "forward_window_days", "candidates_count", "filled_count",
    "returned_filled_count", "missing_exit_count",
    "skipped_entry_unavailable_count", "event_count", "eligible_event_count",
    "signal_count", "open_entry_split_days", "open_entry_delay_days",
    "crash_window_days", "crash_day_volume_top_n", "retest_window_days",
    "post_signal_candidate_window_days", "eligible_count", "candidate_count",
    "completed_return_count", "issue_count", "entry_filled_days", "entry_requested_days",
    "crash_day_volume_rank", "crash_day_volume_top_n", "valid_bar_count",
    "missing_day_count", "imputed_day_count", "denominator_count", "retested_count",
    "admission_window_days", "requested_slice_count", "filled_slice_count",
    "holding_period_days", "holding_period_bars", "research_horizon_days",
    "fill_sequence", "fill_count",
})
DOUBLE_COLUMNS = frozenset({
    "mae_pct",
    "crash_threshold", "retest_tolerance", "breadth_threshold",
    "fill_rate_pct", "average_return_pct", "median_return_pct",
    "win_rate_pct", "equal_weight_filled_basket_return_pct",
    "equal_weight_candidate_basket_return_pct", "min_return_pct",
    "max_return_pct", "average_days_from_crash_to_signal",
    "average_days_from_signal_to_entry", "average_days_from_crash_to_entry",
    "candidate_notional", "filled_basket_notional",
    "arithmetic_mean_open_price", "retest_tolerance_fraction",
    "breadth_threshold_fraction", "strategy_return_pct",
    "benchmark_start_close", "benchmark_trigger_close", "benchmark_crash_return_pct",
    "crash_threshold_pct", "crash_day_quote_volume", "alt_crash_low",
    "alt_close_on_trigger_date", "observed_breadth", "entry_price", "entry_avg_open",
    "entry_min_low", "entry_max_high", "exit_close", "return_pct",
})
DATE_COLUMNS = frozenset({
    "crash_trigger_date", "benchmark_crash_window_start", "benchmark_crash_window_end",
    "alt_crash_low_date", "signal_date", "candidate_inclusion_end_date",
    "first_retest_date", "candidate_activation_date", "entry_start_date", "entry_end_date",
    "entry_date", "exit_date", "expected_exit_date", "fill_date", "requested_start_date",
    "requested_end_date", "available_start_date", "available_end_date", "observed_start_date",
    "observed_end_date", "requested_retest_end_date",
})
BOOLEAN_COLUMNS = frozenset({"denominator_member", "allow_overlapping_events", "window_complete", "retested"})
TIMESTAMPTZ_COLUMNS = frozenset({"entry_timestamp_utc", "exit_timestamp_utc", "fill_timestamp_utc"})


def _definition(columns: tuple[str, ...], *, numeric: frozenset[str] = frozenset()) -> str:
    definitions = []
    for name in columns:
        kind = (
            "BIGINT" if name in INTEGER_COLUMNS else
            "DATE" if name in DATE_COLUMNS else
            "BOOLEAN" if name in BOOLEAN_COLUMNS else
            "TIMESTAMPTZ" if name in TIMESTAMPTZ_COLUMNS else
            "DOUBLE" if name in DOUBLE_COLUMNS or name in numeric else "VARCHAR"
        )
        definitions.append(f'"{name}" {kind}')
    return ", ".join(definitions)


class CrashSweepArtifact:
    def __init__(self, destination: Path, *, staging_directory: Path | None = None,
                 duckdb_threads: int | None = None,
                 config_type: type[StudyConfig] = StudyConfig):
        self.destination = destination.expanduser().resolve()
        self.destination.parent.mkdir(parents=True, exist_ok=True)
        self.destination.unlink(missing_ok=True)
        self.destination.with_name(self.destination.name + ".wal").unlink(missing_ok=True)
        self.connection = None
        self.duckdb_threads = duckdb_threads
        self.config_type = config_type
        self.evaluation_cutoff = None
        try:
            self.connection = duckdb.connect(
                str(self.destination),
                config={"threads": duckdb_threads} if duckdb_threads is not None else {},
            )
            self._create_tables()
        except BaseException:
            self.abort()
            raise

    def _create_tables(self):
        con = self.connection
        con.execute(f"CREATE TABLE configurations ({_definition(CONFIG_COLUMNS)}, PRIMARY KEY (config_id))")
        con.execute(f"CREATE TABLE parameter_results (config_id VARCHAR, {_definition(PARAMETER_COLUMNS)}, PRIMARY KEY (parameter_id), UNIQUE (config_id, benchmark_symbol, retest_tolerance, breadth_threshold, forward_window_days))")
        con.execute(f"CREATE TABLE event_summaries (config_id VARCHAR, parameter_id VARCHAR, event_id VARCHAR, crash_event_id VARCHAR, signal_id VARCHAR, status VARCHAR, eligible_altcoin_count BIGINT, {_definition(SWEEP_SUMMARY_COLUMNS)}, PRIMARY KEY (config_id, crash_event_id, retest_tolerance, breadth_threshold, forward_window_days))")
        con.execute("CREATE TABLE eligibility_groups (group_id VARCHAR PRIMARY KEY, crash_window_days BIGINT, crash_threshold DOUBLE, crash_day_volume_top_n BIGINT)")
        con.execute(f"CREATE TABLE shared_eligibility_issues (group_id VARCHAR, issue_ordinal BIGINT, {_definition(ISSUE_COLUMNS)}, PRIMARY KEY (group_id, issue_ordinal))")
        con.execute("CREATE TABLE config_eligibility_groups (config_id VARCHAR PRIMARY KEY, group_id VARCHAR)")
        con.execute(f"CREATE TABLE configuration_issues (config_id VARCHAR, {_definition(ISSUE_COLUMNS)})")
        issue_columns = ", ".join(ISSUE_COLUMNS)
        shared_columns = ", ".join(
            "CASE WHEN e.crash_event_id IS NOT NULL AND e.crash_event_id!='' "
            "THEN r.config_id || ':' || e.crash_event_id ELSE e.crash_event_id END AS crash_event_id"
            if name == "crash_event_id" else f"e.{name}"
            for name in ISSUE_COLUMNS
        )
        con.execute(f"CREATE TABLE trades (config_id VARCHAR, parameter_id VARCHAR, {_definition(TRADE_CORE_COLUMNS + CRASH_TRADE_EXTENSIONS, numeric=TRADE_NUMERIC_COLUMNS)})")
        con.execute(f"CREATE TABLE fills (config_id VARCHAR, parameter_id VARCHAR, {_definition(FILL_CORE_COLUMNS + CRASH_FILL_EXTENSIONS, numeric=FILL_NUMERIC_COLUMNS)})")
        con.execute("CREATE TABLE crash_events (event_id VARCHAR PRIMARY KEY, crash_event_id VARCHAR, benchmark_symbol VARCHAR, crash_trigger_date DATE, benchmark_crash_window_start DATE, benchmark_crash_window_end DATE, crash_window_days BIGINT, benchmark_start_close DOUBLE, benchmark_trigger_close DOUBLE, benchmark_crash_return_pct DOUBLE, crash_threshold_pct DOUBLE, allow_overlapping_events BOOLEAN)")
        con.execute("CREATE TABLE eligible_universe (universe_id VARCHAR, event_id VARCHAR, altcoin_symbol VARCHAR, crash_day_quote_volume DOUBLE, crash_day_volume_rank BIGINT, crash_day_volume_top_n BIGINT, denominator_member BOOLEAN, eligible_altcoin_count BIGINT, alt_crash_low DOUBLE, alt_crash_low_date DATE, alt_close_on_trigger_date DOUBLE, eligibility_status VARCHAR, PRIMARY KEY (universe_id, altcoin_symbol))")
        con.execute("CREATE TABLE eligibility_rejections (group_id VARCHAR, universe_id VARCHAR, event_id VARCHAR, altcoin_symbol VARCHAR, crash_day_quote_volume DOUBLE, crash_day_volume_rank BIGINT, reason VARCHAR, logical_issue BOOLEAN, PRIMARY KEY (universe_id, altcoin_symbol))")
        con.execute(
            f"CREATE VIEW issues AS SELECT config_id, {issue_columns} FROM configuration_issues "
            f"UNION ALL SELECT r.config_id, {shared_columns} FROM config_eligibility_groups r "
            "JOIN shared_eligibility_issues e USING (group_id) "
            "WHERE EXISTS (SELECT 1 FROM parameter_results p WHERE p.config_id=r.config_id "
            "AND (e.benchmark_symbol IS NULL OR e.benchmark_symbol='' OR p.benchmark_symbol=e.benchmark_symbol)) "
            "UNION ALL SELECT r.config_id, 'eligible_universe' AS stage, "
            "r.config_id || ':' || e.crash_event_id AS crash_event_id, "
            "e.benchmark_symbol, e.crash_trigger_date, q.altcoin_symbol, "
            "CAST(NULL AS DOUBLE) AS retest_tolerance, "
            "CAST(NULL AS DOUBLE) AS breadth_threshold, "
            "CAST(NULL AS DATE) AS signal_date, "
            "CAST(NULL AS BIGINT) AS forward_window_days, q.reason AS skip_reason "
            "FROM config_eligibility_groups r JOIN eligibility_rejections q USING (group_id) "
            "JOIN crash_events e ON q.event_id=e.event_id WHERE q.logical_issue "
            "AND EXISTS (SELECT 1 FROM parameter_results p WHERE p.config_id=r.config_id "
            "AND p.benchmark_symbol=e.benchmark_symbol)"
        )
        con.execute("CREATE TABLE retest_observations (retest_group_id VARCHAR, universe_id VARCHAR, event_id VARCHAR, altcoin_symbol VARCHAR, retest_tolerance DOUBLE, observed_start_date DATE, requested_retest_end_date DATE, observed_end_date DATE, window_complete BOOLEAN, first_retest_date DATE, retested BOOLEAN, PRIMARY KEY (retest_group_id, altcoin_symbol))")
        con.execute("CREATE TABLE breadth_observations (breadth_id VARCHAR PRIMARY KEY, retest_group_id VARCHAR, universe_id VARCHAR, event_id VARCHAR, benchmark_symbol VARCHAR, retest_tolerance DOUBLE, breadth_threshold DOUBLE, admission_window_days BIGINT, observed_start_date DATE, requested_retest_end_date DATE, observed_end_date DATE, window_complete BOOLEAN, signal_date DATE, retested_count BIGINT, denominator_count BIGINT, observed_breadth DOUBLE, candidate_inclusion_end_date DATE, status VARCHAR)")
        con.execute("CREATE TABLE candidate_decisions (config_id VARCHAR, breadth_id VARCHAR, event_id VARCHAR, signal_id VARCHAR, altcoin_symbol VARCHAR, signal_date DATE, first_retest_date DATE, candidate_activation_date DATE, entry_start_date DATE, entry_end_date DATE, requested_slice_count BIGINT, filled_slice_count BIGINT, entry_date DATE, entry_price DOUBLE, entry_avg_open DOUBLE, entry_open_prices VARCHAR, alt_crash_low DOUBLE, alt_crash_low_date DATE, fill_status VARCHAR, skip_reason VARCHAR, candidate_notional DOUBLE, filled_basket_notional DOUBLE, PRIMARY KEY (config_id, signal_id, altcoin_symbol))")
        con.execute("CREATE TABLE source_coverage (symbol VARCHAR PRIMARY KEY, requested_start_date DATE, requested_end_date DATE, available_start_date DATE, available_end_date DATE, valid_bar_count BIGINT, missing_day_count BIGINT, imputed_day_count BIGINT, load_status VARCHAR, failure_type VARCHAR, failure_detail VARCHAR)")
        con.execute("CREATE TABLE manifest (manifest_json JSON)")
        con.execute("CREATE VIEW artifact_metadata AS SELECT CAST(manifest_json->>'schema_version' AS BIGINT) AS schema_version, manifest_json->>'methodology_version' AS methodology_version, manifest_json->>'artifact_id' AS artifact_id, CAST(manifest_json->>'generated_at_utc' AS TIMESTAMPTZ) AS generated_at_utc, manifest_json->>'status' AS status, CAST(manifest_json->'study_dates'->>'start_date' AS DATE) AS requested_start_date, CAST(manifest_json->'study_dates'->>'end_date' AS DATE) AS requested_end_date, CAST(manifest_json->'study_dates'->>'evaluation_cutoff' AS DATE) AS evaluation_cutoff, manifest_json->'source'->>'fingerprint_sha256' AS source_fingerprint_sha256, manifest_json FROM manifest")
        con.execute("CREATE VIEW parameter_metrics AS SELECT p.*, coalesce(m.pending_count,0) AS pending_count, coalesce(m.missing_exit_candle_count,0) AS missing_exit_candle_count, m.sample_stddev_return_pct, coalesce(m.mae_count,0) AS mae_count, m.mean_mae_pct, m.worst_mae_pct, m.min_completed_return_pct, m.max_completed_return_pct, m.first_entry_date, m.last_entry_date, CASE WHEN p.filled_count>0 THEN p.returned_filled_count::DOUBLE/p.filled_count ELSE NULL END AS completion_rate, CASE WHEN p.candidates_count>0 THEN p.filled_count::DOUBLE/p.candidates_count ELSE NULL END AS fill_rate FROM parameter_results p LEFT JOIN (SELECT parameter_id, count(*) FILTER (WHERE outcome_status='pending_horizon') AS pending_count, count(*) FILTER (WHERE outcome_status='missing_exit_candle') AS missing_exit_candle_count, stddev_samp(strategy_return_pct) FILTER (WHERE outcome_status='closed') AS sample_stddev_return_pct, count(mae_pct) FILTER (WHERE outcome_status='closed') AS mae_count, avg(mae_pct) FILTER (WHERE outcome_status='closed') AS mean_mae_pct, min(mae_pct) FILTER (WHERE outcome_status='closed') AS worst_mae_pct, min(strategy_return_pct) FILTER (WHERE outcome_status='closed') AS min_completed_return_pct, max(strategy_return_pct) FILTER (WHERE outcome_status='closed') AS max_completed_return_pct, min(entry_date) AS first_entry_date, max(entry_date) AS last_entry_date FROM trades GROUP BY parameter_id) m USING (parameter_id)")
        con.execute("CREATE VIEW event_basket_metrics AS SELECT e.*, CASE WHEN e.filled_count>0 THEN e.returned_filled_count::DOUBLE/e.filled_count ELSE NULL END AS return_completion_rate, CASE WHEN e.returned_filled_count>0 THEN e.equal_weight_filled_basket_return_pct ELSE NULL END AS observed_filled_basket_return_pct, CASE WHEN e.filled_count>0 AND e.returned_filled_count=e.filled_count THEN e.equal_weight_filled_basket_return_pct ELSE NULL END AS complete_filled_basket_return_pct, CASE WHEN e.candidates_count>0 AND e.returned_filled_count>0 THEN e.equal_weight_candidate_basket_return_pct ELSE NULL END AS observed_candidate_basket_return_pct, CASE WHEN e.candidates_count>0 AND e.filled_count=e.candidates_count AND e.returned_filled_count=e.filled_count THEN e.equal_weight_candidate_basket_return_pct ELSE NULL END AS complete_candidate_basket_return_pct FROM event_summaries e")

    def append(self, table: str, frame: pd.DataFrame) -> None:
        if frame.empty:
            return
        numeric = frame.select_dtypes(include="number")
        if not numeric.empty and np.isinf(numeric.to_numpy(dtype=float)).any():
            raise ValueError(f"{table} contains infinite numeric values")
        clean = frame.astype(object).where(pd.notna(frame), None)
        # Public parameter/config/event keys are consumed verbatim by the live
        # shortlist contract. Other stored IDs are opaque and can be compacted
        # consistently across the trade/fill and shared-evidence tables.
        for column in ("trade_id", "run_id", "fill_id", "group_id", "universe_id",
                       "retest_group_id", "breadth_id"):
            if column in clean:
                clean[column] = clean[column].map(compact_stable_id)
        for column in DATE_COLUMNS.intersection(clean.columns):
            clean[column] = clean[column].replace("", None)
        self.connection.register("crash_sweep_batch", clean)
        try:
            self.connection.execute(f"INSERT INTO {table} SELECT * FROM crash_sweep_batch")
        finally:
            self.connection.unregister("crash_sweep_batch")

    def validate(self, expected_configs: int, expected_results: int, *, filtered=False) -> None:
        con = self.connection
        counts = {
            name: con.execute(f"SELECT count(*) FROM {name}").fetchone()[0]
            for name in ("configurations", "parameter_results", "trades", "fills")
        }
        if counts["configurations"] != expected_configs or counts["parameter_results"] != expected_results:
            raise ValueError(f"sweep counts differ from requested grid: {counts}")
        bad_statuses = con.execute("""
            SELECT count(*) FROM configurations
            WHERE status IS NULL OR status NOT IN ('completed', 'skipped', 'failed')
               OR (status='failed' AND (failure IS NULL OR failure=''))
               OR (status!='failed' AND failure IS NOT NULL)
        """).fetchone()[0]
        if bad_statuses:
            raise ValueError(f"{bad_statuses} invalid configuration statuses")
        results_per_config = expected_results // expected_configs if expected_configs else 0
        operator = "=" if filtered else "!="
        bad_counts = con.execute(f"""
            SELECT count(*) FROM (
                SELECT c.config_id FROM configurations c
                LEFT JOIN parameter_results p USING (config_id)
                GROUP BY c.config_id HAVING count(p.config_id) {operator} ?
            )
        """, [0 if filtered else results_per_config]).fetchone()[0]
        if bad_counts:
            raise ValueError(f"{bad_counts} configurations have incorrect parameter result counts")
        for table in ("parameter_results", "event_summaries", "issues",
                      "configuration_issues", "config_eligibility_groups", "trades", "fills"):
            orphan_configs = con.execute(
                f"SELECT count(*) FROM {table} r LEFT JOIN configurations c USING (config_id) WHERE c.config_id IS NULL"
            ).fetchone()[0]
            if orphan_configs:
                raise ValueError(f"{table} has {orphan_configs} unknown configurations")
        for table in ("event_summaries", "issues", "configuration_issues", "trades"):
            bad_events = con.execute(
                f"SELECT count(*) FROM {table} WHERE crash_event_id IS NOT NULL AND crash_event_id != '' AND left(crash_event_id, length(config_id)+1) != config_id || ':'"
            ).fetchone()[0]
            if bad_events:
                raise ValueError(f"{table} has {bad_events} unscoped event references")
        bad = con.execute("""
            SELECT count(*) FROM configurations c
            LEFT JOIN config_eligibility_groups r USING (config_id)
            LEFT JOIN eligibility_groups g USING (group_id)
            WHERE (c.status='failed' AND r.config_id IS NOT NULL)
               OR (c.status!='failed' AND (
                   r.config_id IS NULL OR g.group_id IS NULL
                   OR g.crash_window_days IS DISTINCT FROM c.crash_window_days
                   OR g.crash_threshold IS DISTINCT FROM c.crash_threshold
                   OR g.crash_day_volume_top_n IS DISTINCT FROM c.crash_day_volume_top_n))
        """).fetchone()[0]
        if bad:
            raise ValueError(f"{bad} configuration scalar fields differ from eligibility references")
        bad = con.execute("""
            SELECT count(*) FROM shared_eligibility_issues i
            LEFT JOIN eligibility_groups g USING (group_id)
            WHERE g.group_id IS NULL
        """).fetchone()[0]
        if bad:
            raise ValueError(f"{bad} invalid shared eligibility issues")
        bad = con.execute("""
            SELECT count(*) FROM eligibility_rejections r
            LEFT JOIN eligibility_groups g USING (group_id)
            LEFT JOIN crash_events e ON r.event_id=e.event_id
            WHERE g.group_id IS NULL OR e.event_id IS NULL
               OR g.crash_window_days IS DISTINCT FROM e.crash_window_days
               OR abs(g.crash_threshold*100-e.crash_threshold_pct)>1e-8
               OR r.altcoin_symbol IS NULL OR r.altcoin_symbol=''
               OR r.logical_issue IS NULL
        """).fetchone()[0]
        if bad:
            raise ValueError(f"{bad} eligibility rejections have invalid group references")
        bad = con.execute("SELECT count(*) FROM configuration_issues WHERE stage='eligible_universe'").fetchone()[0]
        if bad:
            raise ValueError(f"{bad} eligibility issues were stored per configuration")
        bad = con.execute("""
            SELECT count(*) FROM configurations c LEFT JOIN (
                SELECT config_id, count(*) AS n FROM issues GROUP BY config_id
            ) i USING (config_id)
            WHERE c.issue_count IS DISTINCT FROM coalesce(i.n, 0)
        """).fetchone()[0]
        if bad:
            raise ValueError(f"{bad} configuration issue counts disagree with issues")
        for table, key in (("trades", "trade_id"), ("fills", "fill_id")):
            bad = con.execute(f"SELECT count(*)-count(DISTINCT {key}) FROM {table}").fetchone()[0]
            if bad:
                raise ValueError(f"duplicate {key} in {table}")
        orphan = con.execute("SELECT count(*) FROM fills f LEFT JOIN trades t ON f.trade_id=t.trade_id AND f.config_id=t.config_id WHERE t.trade_id IS NULL").fetchone()[0]
        if orphan:
            raise ValueError(f"{orphan} fills lack a trade in the same configuration")
        missing_fills = con.execute("SELECT count(*) FROM trades t WHERE NOT EXISTS (SELECT 1 FROM fills f WHERE f.trade_id=t.trade_id AND f.config_id=t.config_id)").fetchone()[0]
        if missing_fills:
            raise ValueError(f"{missing_fills} trades lack fills")
        mismatch = con.execute("""
            SELECT count(*) FROM (
                SELECT t.trade_id, t.quantity, t.entry_notional,
                       sum(f.quantity) AS fill_quantity, sum(f.notional) AS fill_notional
                FROM trades t JOIN fills f ON t.trade_id=f.trade_id AND t.config_id=f.config_id
                GROUP BY t.trade_id, t.quantity, t.entry_notional
            ) x WHERE abs(quantity-fill_quantity)>greatest(1e-8,abs(quantity)*1e-8)
                  OR abs(entry_notional-fill_notional)>greatest(1e-8,abs(entry_notional)*1e-8)
        """).fetchone()[0]
        if mismatch:
            raise ValueError(f"{mismatch} trades do not reconcile to fills")
        bad_scope = con.execute("SELECT count(*) FROM trades WHERE left(signal_id, length(config_id)+1) != config_id || ':'").fetchone()[0]
        if bad_scope:
            raise ValueError(f"{bad_scope} trades have unscoped signal references")
        required_types = {
            ("crash_events", "crash_trigger_date"): "DATE",
            ("source_coverage", "valid_bar_count"): "BIGINT",
            ("retest_observations", "window_complete"): "BOOLEAN",
            ("trades", "expected_exit_date"): "DATE",
            ("fills", "fill_date"): "DATE",
        }
        for (table, column), expected_type in required_types.items():
            actual = dict((row[0], row[1]) for row in con.execute(f"DESCRIBE {table}").fetchall())
            if actual.get(column) != expected_type:
                raise ValueError(f"{table}.{column} must be {expected_type}")
        checks = {
            f"{self.config_type.event_name} event values": "SELECT count(*) FROM crash_events WHERE crash_trigger_date IS NULL OR benchmark_crash_window_start IS NULL OR benchmark_crash_window_end!=crash_trigger_date OR benchmark_crash_window_start>crash_trigger_date OR benchmark_start_close<=0 OR benchmark_trigger_close<=0 OR NOT isfinite(benchmark_start_close) OR NOT isfinite(benchmark_trigger_close) OR NOT isfinite(benchmark_crash_return_pct) OR NOT isfinite(crash_threshold_pct) OR " + (
                "crash_threshold_pct<=0 OR benchmark_crash_return_pct<crash_threshold_pct-1e-8" if self.config_type.is_spike
                else "benchmark_crash_return_pct>crash_threshold_pct+1e-8"
            ) + " OR crash_window_days<=0",
            "parameter references": "SELECT count(*) FROM event_summaries e LEFT JOIN parameter_results p USING (parameter_id) LEFT JOIN crash_events c ON e.event_id=c.event_id WHERE p.parameter_id IS NULL OR c.event_id IS NULL OR p.config_id!=e.config_id OR p.benchmark_symbol!=e.benchmark_symbol OR p.retest_tolerance!=e.retest_tolerance OR p.breadth_threshold!=e.breadth_threshold OR p.forward_window_days!=e.forward_window_days",
            "universe references": "SELECT count(*) FROM eligible_universe u LEFT JOIN crash_events e ON u.event_id=e.event_id WHERE e.event_id IS NULL OR u.denominator_member IS DISTINCT FROM true OR u.eligibility_status!='eligible' OR u.crash_day_volume_rank>u.crash_day_volume_top_n OR NOT isfinite(u.crash_day_quote_volume) OR u.crash_day_quote_volume<=0 OR NOT isfinite(u.alt_crash_low) OR u.alt_crash_low<=0",
            "rejection references": "SELECT count(*) FROM eligibility_rejections r LEFT JOIN crash_events e ON r.event_id=e.event_id LEFT JOIN eligible_universe u ON r.universe_id=u.universe_id AND r.altcoin_symbol=u.altcoin_symbol WHERE e.event_id IS NULL OR u.altcoin_symbol IS NOT NULL OR r.reason IS NULL OR r.reason='' OR (r.crash_day_quote_volume IS NOT NULL AND (NOT isfinite(r.crash_day_quote_volume) OR r.crash_day_quote_volume<=0)) OR (r.crash_day_volume_rank IS NOT NULL AND r.crash_day_volume_rank<=0) OR (r.crash_day_quote_volume IS NULL) IS DISTINCT FROM (r.crash_day_volume_rank IS NULL)",
            "retest references": "SELECT count(*) FROM retest_observations r LEFT JOIN eligible_universe u ON r.universe_id=u.universe_id AND r.altcoin_symbol=u.altcoin_symbol WHERE u.altcoin_symbol IS NULL OR r.event_id!=u.event_id OR r.observed_end_date>r.requested_retest_end_date OR r.window_complete IS DISTINCT FROM (r.observed_end_date=r.requested_retest_end_date) OR r.retested IS DISTINCT FROM (r.first_retest_date IS NOT NULL) OR (r.first_retest_date IS NOT NULL AND (r.first_retest_date<r.observed_start_date OR r.first_retest_date>r.observed_end_date))",
            "breadth references": "SELECT count(*) FROM breadth_observations b LEFT JOIN crash_events e ON b.event_id=e.event_id WHERE e.event_id IS NULL OR b.denominator_count<0 OR b.retested_count<0 OR b.retested_count>b.denominator_count OR b.window_complete IS DISTINCT FROM (b.observed_end_date=b.requested_retest_end_date) OR b.status NOT IN ('signal','no_eligible_universe','no_signal_complete','observation_truncated') OR (b.status='signal') IS DISTINCT FROM (b.signal_date IS NOT NULL) OR (b.status='no_signal_complete' AND NOT b.window_complete) OR (b.status='observation_truncated' AND b.window_complete) OR (b.denominator_count=0 AND b.status!='no_eligible_universe') OR (b.denominator_count>0 AND (b.observed_breadth IS NULL OR abs(b.observed_breadth-b.retested_count::DOUBLE/b.denominator_count)>1e-10))",
            "candidate references": "SELECT count(*) FROM candidate_decisions d LEFT JOIN configurations c ON d.config_id=c.config_id LEFT JOIN breadth_observations b ON d.breadth_id=b.breadth_id LEFT JOIN retest_observations r ON b.retest_group_id=r.retest_group_id AND d.altcoin_symbol=r.altcoin_symbol WHERE c.config_id IS NULL OR b.breadth_id IS NULL OR b.status!='signal' OR r.altcoin_symbol IS NULL OR d.event_id!=b.event_id OR d.first_retest_date!=r.first_retest_date OR d.signal_date!=b.signal_date OR d.first_retest_date>b.candidate_inclusion_end_date OR d.candidate_activation_date!=greatest(d.signal_date,d.first_retest_date) OR d.entry_start_date<=d.candidate_activation_date OR d.entry_end_date!=(d.entry_start_date+CAST(d.requested_slice_count-1 AS INTEGER)) OR d.requested_slice_count<=0 OR d.filled_slice_count<0 OR d.filled_slice_count>d.requested_slice_count OR (d.fill_status='filled') IS DISTINCT FROM (d.entry_date=d.entry_end_date AND d.entry_price IS NOT NULL AND d.filled_slice_count=d.requested_slice_count) OR (d.fill_status='skipped' AND (d.entry_date IS NOT NULL OR d.entry_price IS NOT NULL OR d.skip_reason IS NULL OR d.filled_slice_count!=0)) OR d.fill_status NOT IN ('filled','skipped')",
            "trade references": "SELECT count(*) FROM trades t LEFT JOIN parameter_results p ON t.parameter_id=p.parameter_id LEFT JOIN candidate_decisions d ON t.config_id=d.config_id AND t.signal_id=d.signal_id AND t.symbol=d.altcoin_symbol WHERE p.parameter_id IS NULL OR p.config_id!=t.config_id OR d.altcoin_symbol IS NULL OR d.fill_status!='filled' OR t.benchmark_symbol!=p.benchmark_symbol OR t.retest_tolerance_fraction!=p.retest_tolerance OR t.breadth_threshold_fraction!=p.breadth_threshold OR t.research_horizon_days!=p.forward_window_days OR t.entry_date!=d.entry_date OR t.expected_exit_date!=(t.entry_date+CAST(t.research_horizon_days AS INTEGER)) OR t.status NOT IN ('open','closed') OR t.outcome_status NOT IN ('closed','pending_horizon','missing_exit_candle') OR (t.status='closed') IS DISTINCT FROM (t.outcome_status='closed') OR (t.outcome_status='closed') IS DISTINCT FROM (t.exit_date IS NOT NULL AND t.exit_price IS NOT NULL AND t.strategy_return_pct IS NOT NULL AND t.gross_return_pct IS NOT NULL) OR (t.outcome_status!='closed' AND (t.exit_date IS NOT NULL OR t.exit_price IS NOT NULL OR t.strategy_return_pct IS NOT NULL OR t.gross_return_pct IS NOT NULL)) OR (t.outcome_status='closed' AND (t.exit_date!=t.expected_exit_date OR abs(t.gross_return_pct-100*(t.exit_price/t.entry_price-1))>1e-7))",
            "fill parameter references": "SELECT count(*) FROM fills f JOIN trades t ON f.trade_id=t.trade_id WHERE f.parameter_id IS DISTINCT FROM t.parameter_id OR f.config_id IS DISTINCT FROM t.config_id OR f.fill_date<t.entry_start_date OR f.fill_date>t.entry_end_date",
            "fill schedule": "SELECT count(*) FROM fills f JOIN trades t ON f.trade_id=t.trade_id WHERE f.fill_date!=(t.entry_start_date+CAST(f.fill_sequence-1 AS INTEGER)) OR f.fill_count!=t.entry_filled_days OR f.price<=0 OR f.quantity<=0 OR f.notional<=0",
            "nonfinite returns": "SELECT count(*) FROM trades WHERE (gross_return_pct IS NOT NULL AND NOT isfinite(gross_return_pct)) OR (strategy_return_pct IS NOT NULL AND NOT isfinite(strategy_return_pct)) OR (entry_price IS NOT NULL AND (NOT isfinite(entry_price) OR entry_price<=0))",
            "source coverage": "SELECT count(*) FROM source_coverage WHERE load_status IS NULL OR load_status NOT IN ('loaded','skipped','failed') OR requested_start_date IS NULL OR requested_end_date IS NULL OR requested_start_date>requested_end_date OR available_start_date>available_end_date OR valid_bar_count<0 OR missing_day_count<0 OR imputed_day_count<0 OR (load_status IN ('failed','skipped') AND (failure_type IS NULL OR failure_detail IS NULL OR available_start_date IS NOT NULL OR available_end_date IS NOT NULL OR valid_bar_count IS DISTINCT FROM 0 OR imputed_day_count IS DISTINCT FROM 0)) OR (load_status='loaded' AND failure_type IS NOT NULL)",
        }
        for label, query in checks.items():
            bad = con.execute(query).fetchone()[0]
            if bad:
                raise ValueError(f"{bad} invalid {label}")
        bad = con.execute("""
            SELECT count(*) FROM breadth_observations b LEFT JOIN (
                SELECT retest_group_id, count(*) AS denominator,
                       count(*) FILTER (WHERE retested) AS retested
                FROM retest_observations GROUP BY retest_group_id
            ) r USING (retest_group_id)
            WHERE b.denominator_count!=coalesce(r.denominator,0)
               OR b.retested_count!=coalesce(r.retested,0)
        """).fetchone()[0]
        if bad:
            raise ValueError(f"{bad} breadth observations disagree with first retests")
        bad = con.execute("""
            SELECT count(*) FROM parameter_results p LEFT JOIN (
                SELECT parameter_id, count(*) AS events,
                       count(*) FILTER (WHERE eligible_altcoin_count>0) AS eligible_events,
                       count(*) FILTER (WHERE signal_id IS NOT NULL) AS signals
                FROM event_summaries GROUP BY parameter_id
            ) e USING (parameter_id)
            WHERE p.status!='failed' AND (
                p.event_count!=coalesce(e.events,0) OR
                p.eligible_event_count!=coalesce(e.eligible_events,0) OR
                p.signal_count!=coalesce(e.signals,0)
            )
        """).fetchone()[0]
        if bad:
            raise ValueError(f"{bad} parameter event or signal counts disagree with evidence")
        if self.evaluation_cutoff is not None:
            bad = con.execute("SELECT count(*) FROM trades WHERE (outcome_status='pending_horizon') IS DISTINCT FROM (status='open' AND expected_exit_date>?)", [self.evaluation_cutoff]).fetchone()[0]
            if bad:
                raise ValueError(f"{bad} trade outcomes disagree with frozen evaluation cutoff")
        bad = con.execute("""
            SELECT count(*) FROM parameter_results p
            LEFT JOIN (
                SELECT d.config_id, b.benchmark_symbol, b.retest_tolerance, b.breadth_threshold,
                       count(*) AS candidates, count(*) FILTER (WHERE d.fill_status='filled') AS filled
                FROM candidate_decisions d JOIN breadth_observations b USING (breadth_id)
                GROUP BY 1,2,3,4
            ) d ON p.config_id=d.config_id AND p.benchmark_symbol=d.benchmark_symbol
                 AND p.retest_tolerance=d.retest_tolerance AND p.breadth_threshold=d.breadth_threshold
            LEFT JOIN (
                SELECT parameter_id, count(*) AS trades,
                       count(*) FILTER (WHERE outcome_status='closed') AS closed
                FROM trades GROUP BY parameter_id
            ) t USING (parameter_id)
            WHERE p.status!='failed' AND (
                p.candidates_count!=coalesce(d.candidates,0) OR
                p.filled_count!=coalesce(d.filled,0) OR
                p.filled_count!=coalesce(t.trades,0) OR
                p.returned_filled_count!=coalesce(t.closed,0) OR
                p.missing_exit_count!=coalesce(t.trades,0)-coalesce(t.closed,0)
            )
        """).fetchone()[0]
        if bad:
            raise ValueError(f"{bad} parameter summaries disagree with decisions or trades")
        bad = con.execute("""
            SELECT count(*) FROM event_summaries e LEFT JOIN (
                SELECT d.config_id, d.event_id, b.retest_tolerance, b.breadth_threshold,
                       count(*) AS candidates,
                       count(*) FILTER (WHERE d.fill_status='filled') AS filled
                FROM candidate_decisions d JOIN breadth_observations b USING (breadth_id)
                GROUP BY 1,2,3,4
            ) d ON e.config_id=d.config_id AND e.event_id=d.event_id
                 AND e.retest_tolerance=d.retest_tolerance AND e.breadth_threshold=d.breadth_threshold
            LEFT JOIN (
                SELECT parameter_id, crash_event_id, count(*) AS trades,
                       count(*) FILTER (WHERE outcome_status='closed') AS closed
                FROM trades GROUP BY 1,2
            ) t ON e.parameter_id=t.parameter_id AND e.crash_event_id=t.crash_event_id
            WHERE e.candidates_count!=coalesce(d.candidates,0)
               OR e.filled_count!=coalesce(d.filled,0)
               OR e.filled_count!=coalesce(t.trades,0)
               OR e.returned_filled_count!=coalesce(t.closed,0)
               OR e.missing_exit_count!=coalesce(t.trades,0)-coalesce(t.closed,0)
        """).fetchone()[0]
        if bad:
            raise ValueError(f"{bad} event summaries disagree with decisions or trades")
        bad = con.execute("""
            SELECT count(*) FROM parameter_results p LEFT JOIN (
                SELECT parameter_id, avg(strategy_return_pct) AS mean_return,
                       median(strategy_return_pct) AS median_return,
                       100.0*count(*) FILTER (WHERE strategy_return_pct>0)/nullif(count(*),0) AS win_rate
                FROM trades WHERE outcome_status='closed' GROUP BY parameter_id
            ) t USING (parameter_id)
            WHERE p.status!='failed' AND (
                (p.average_return_pct IS NULL) IS DISTINCT FROM (t.mean_return IS NULL) OR
                (p.median_return_pct IS NULL) IS DISTINCT FROM (t.median_return IS NULL) OR
                (p.win_rate_pct IS NULL) IS DISTINCT FROM (t.win_rate IS NULL) OR
                coalesce(abs(p.average_return_pct-t.mean_return),0)>1e-7 OR
                coalesce(abs(p.median_return_pct-t.median_return),0)>1e-7 OR
                coalesce(abs(p.win_rate_pct-t.win_rate),0)>1e-7
            )
        """).fetchone()[0]
        if bad:
            raise ValueError(f"{bad} parameter performance summaries disagree with closed trades")
        bad = con.execute("""
            SELECT count(*) FROM trades t JOIN fills f USING (trade_id)
            WHERE t.outcome_status='closed' AND
                  abs(t.strategy_return_pct - 100.0 *
                      (CASE WHEN t.strategy_return_mode='log'
                            THEN ln(t.exit_price/f.price)
                            ELSE t.exit_price/f.price-1 END))>1e-7
                  AND t.entry_filled_days=1
        """).fetchone()[0]
        if bad:
            raise ValueError(f"{bad} single-slice strategy returns disagree with fills")
        bad = con.execute("""
            SELECT count(*) FROM (
                SELECT t.trade_id, t.strategy_return_pct,
                    100.0*avg(CASE WHEN t.strategy_return_mode='log'
                                   THEN ln(t.exit_price/f.price)
                                   ELSE t.exit_price/f.price-1 END) AS fill_return
                FROM trades t JOIN fills f USING (trade_id)
                WHERE t.outcome_status='closed'
                GROUP BY t.trade_id, t.strategy_return_pct
            ) x WHERE abs(strategy_return_pct-fill_return)>1e-7
        """).fetchone()[0]
        if bad:
            raise ValueError(f"{bad} strategy returns disagree with split fills")

    def discard_small_results(self, base: StudyConfig) -> None:
        """Remove rejected identities and evidence not used by any retained identity."""
        con = self.connection
        con.execute("DELETE FROM parameter_results WHERE returned_filled_count IS NULL OR returned_filled_count < ?", [MIN_CLOSED_TRADES])
        for table in ("event_summaries", "fills", "trades"):
            con.execute(f"DELETE FROM {table} WHERE parameter_id NOT IN (SELECT parameter_id FROM parameter_results)")

        # Breadth, retest and universe evidence is shared across horizons and
        # scalar configurations. Retain the exact dependency keys for survivors.
        dependencies = con.execute("""
            SELECT DISTINCT e.config_id, e.event_id, e.retest_tolerance, e.breadth_threshold,
                   c.crash_day_volume_top_n, c.retest_window_days, c.post_signal_candidate_window_days
            FROM event_summaries e JOIN configurations c USING (config_id)
        """).fetchall()
        evidence = set()
        for config_id, event_id, tolerance, breadth, top_n, days, admission in dependencies:
            config = replace(base, crash_day_volume_top_n=top_n, retest_window_days=days,
                             post_signal_candidate_window_days=admission)
            evidence.add((config_id, event_id,
                          compact_stable_id(universe_id(event_id, top_n)),
                          compact_stable_id(breadth_evidence_id(event_id, config, tolerance, breadth))))
        con.execute("CREATE TEMP TABLE retained_evidence (config_id VARCHAR, event_id VARCHAR, universe_id VARCHAR, breadth_id VARCHAR)")
        if evidence:
            con.register("retained_evidence_batch", pd.DataFrame(list(evidence)))
            try:
                con.execute("INSERT INTO retained_evidence SELECT * FROM retained_evidence_batch")
            finally:
                con.unregister("retained_evidence_batch")
        con.execute("""DELETE FROM candidate_decisions d WHERE NOT EXISTS (
            SELECT 1 FROM retained_evidence k WHERE k.config_id=d.config_id AND k.breadth_id=d.breadth_id)""")
        con.execute("""DELETE FROM configuration_issues i WHERE NOT EXISTS (
            SELECT 1 FROM parameter_results p WHERE p.config_id=i.config_id
            AND (i.benchmark_symbol IS NULL OR i.benchmark_symbol='' OR i.benchmark_symbol=p.benchmark_symbol)
            AND (i.retest_tolerance IS NULL OR i.retest_tolerance=p.retest_tolerance)
            AND (i.breadth_threshold IS NULL OR i.breadth_threshold=p.breadth_threshold)
            AND (i.forward_window_days IS NULL OR i.forward_window_days=p.forward_window_days))""")
        con.execute("DELETE FROM config_eligibility_groups WHERE config_id NOT IN (SELECT config_id FROM parameter_results)")
        con.execute("DELETE FROM configurations WHERE config_id NOT IN (SELECT config_id FROM parameter_results)")
        con.execute("DELETE FROM breadth_observations WHERE breadth_id NOT IN (SELECT breadth_id FROM retained_evidence)")
        con.execute("DELETE FROM retest_observations WHERE retest_group_id NOT IN (SELECT retest_group_id FROM breadth_observations)")
        for table in ("eligible_universe", "eligibility_rejections"):
            con.execute(f"DELETE FROM {table} WHERE universe_id NOT IN (SELECT universe_id FROM retained_evidence)")
        con.execute("DELETE FROM crash_events WHERE event_id NOT IN (SELECT event_id FROM retained_evidence)")
        con.execute("DELETE FROM eligibility_groups WHERE group_id NOT IN (SELECT group_id FROM config_eligibility_groups)")
        con.execute("""DELETE FROM shared_eligibility_issues i WHERE NOT EXISTS (
            SELECT 1 FROM config_eligibility_groups r JOIN parameter_results p USING (config_id)
            WHERE r.group_id=i.group_id AND (i.benchmark_symbol IS NULL OR i.benchmark_symbol=''
                OR i.benchmark_symbol=p.benchmark_symbol))""")
        con.execute("""UPDATE configurations c SET
            event_count=(SELECT count(DISTINCT event_id) FROM retained_evidence k WHERE k.config_id=c.config_id),
            eligible_count=(SELECT count(*) FROM (SELECT DISTINCT universe_id FROM retained_evidence k
                WHERE k.config_id=c.config_id) k JOIN eligible_universe u USING (universe_id)),
            signal_count=(SELECT count(DISTINCT signal_id) FROM event_summaries e WHERE e.config_id=c.config_id),
            candidate_count=(SELECT count(*) FROM candidate_decisions d WHERE d.config_id=c.config_id),
            filled_count=(SELECT count(*) FROM candidate_decisions d WHERE d.config_id=c.config_id AND d.fill_status='filled'),
            completed_return_count=(SELECT count(*) FROM trades t WHERE t.config_id=c.config_id AND t.outcome_status='closed'),
            issue_count=(SELECT count(*) FROM issues i WHERE i.config_id=c.config_id)
        """)
        con.execute("DROP TABLE retained_evidence")

    def finish(self, manifest: dict, *, publish: bool) -> Path:
        if manifest.get("schema_version") != ARTIFACT_SCHEMA_VERSION or manifest.get("methodology_version") != self.config_type.methodology_version:
            raise ValueError(f"invalid {self.config_type.event_name.title()} TWAP artifact schema or methodology version")
        if not manifest.get("artifact_id") or not manifest.get("source", {}).get("fingerprint_sha256"):
            raise ValueError("artifact identity or source fingerprint is missing")
        if not re.fullmatch(r"[0-9a-f]{64}", manifest["source"]["fingerprint_sha256"]):
            raise ValueError("source fingerprint is not a SHA-256 hex digest")
        generated = datetime.fromisoformat(manifest["generated_at_utc"])
        if generated.tzinfo is None or generated.utcoffset() != timedelta(0):
            raise ValueError("generation time must be timezone-aware UTC")
        bounds = manifest.get("study_dates", {})
        if not all(bounds.get(name) for name in ("start_date", "end_date", "evaluation_cutoff")):
            raise ValueError("requested study bounds or evaluation cutoff are missing")
        if date.fromisoformat(bounds["evaluation_cutoff"]) != date.fromisoformat(bounds["end_date"]):
            raise ValueError("evaluation cutoff must match the frozen study end date")
        if manifest.get("status") != ("complete" if publish else "incomplete"):
            raise ValueError("manifest status disagrees with publication decision")
        for table in SWEEP_TABLES:
            actual = self.connection.execute(f"SELECT count(*) FROM {table}").fetchone()[0]
            if manifest.get("table_counts", {}).get(table) != actual:
                raise ValueError(f"manifest count disagrees with {table}")
        if manifest["counts"]["scalar_configurations"] != manifest["table_counts"]["configurations"]:
            raise ValueError("manifest configuration count disagrees with table")
        if manifest["counts"]["source_failed_symbols"] != self.connection.execute(
            "SELECT count(*) FROM source_coverage WHERE load_status='failed'"
        ).fetchone()[0]:
            raise ValueError("manifest source failure count disagrees with coverage")
        if manifest["counts"]["source_skipped_symbols"] != self.connection.execute(
            "SELECT count(*) FROM source_coverage WHERE load_status='skipped'"
        ).fetchone()[0]:
            raise ValueError("manifest skipped source count disagrees with coverage")
        for status in STATUSES:
            actual = self.connection.execute(
                "SELECT count(*) FROM configurations WHERE status=?", [status]
            ).fetchone()[0]
            if manifest["counts"][status] != actual:
                raise ValueError(f"manifest {status} count disagrees with configurations")
        if manifest["counts"]["benchmark_parameter_results"] != manifest["table_counts"]["parameter_results"]:
            raise ValueError("manifest parameter result count disagrees with table")
        self.connection.execute("INSERT INTO manifest VALUES (?)", [json.dumps(manifest, sort_keys=True)])
        self.connection.execute("CHECKPOINT")
        self.connection.close()
        target = self.destination
        check = duckdb.connect(
            str(self.destination), read_only=True,
            config={"threads": self.duckdb_threads} if self.duckdb_threads is not None else {},
        )
        try:
            if check.execute("SELECT count(*) FROM manifest").fetchone()[0] != 1:
                raise ValueError("sweep manifest missing from artifact")
        finally:
            check.close()
        return target

    def abort(self) -> None:
        try:
            if self.connection is not None:
                self.connection.close()
        except duckdb.Error:
            pass


SWEEP_TABLES = (
    "configurations", "parameter_results", "event_summaries", "issues",
    "eligibility_groups", "shared_eligibility_issues", "config_eligibility_groups",
    "configuration_issues", "trades", "fills",
    "crash_events", "eligible_universe", "eligibility_rejections",
    "retest_observations", "breadth_observations", "candidate_decisions", "source_coverage",
)
MERGE_TABLES = tuple(table for table in SWEEP_TABLES if table != "issues")
SHARED_TABLES = frozenset({
    "crash_events", "eligible_universe", "eligibility_rejections",
    "eligibility_groups", "shared_eligibility_issues",
    "retest_observations", "breadth_observations", "source_coverage",
})
CONFIG_KEY_FIELDS = (
    "crash_window_days", "crash_threshold", "crash_day_volume_top_n",
    "retest_window_days", "post_signal_candidate_window_days",
    "open_entry_delay_days", "open_entry_split_days",
)


def _ordered_keys(sweep):
    """Use evaluation loop order so adjacent configurations retain stage cache reuse."""
    grid = sweep.grids
    return list(itertools.product(*(grid[name] for name in CONFIG_KEY_FIELDS)))


@dataclass(frozen=True)
class SweepTask:
    index: int
    task_id: str
    keys: tuple


def build_tasks(sweep):
    """Partition the resolved grid at the signal/retest dependency boundary."""
    keys = _ordered_keys(sweep)
    if not keys or len(set(keys)) != len(keys):
        raise ValueError("resolved sweep grid must be nonempty and unique")
    grouped = defaultdict(list)
    for key in keys:
        grouped[key[:4]].append(key)
    tasks = [
        SweepTask(index, "task-" + hashlib.sha256(json.dumps(dependency).encode()).hexdigest()[:16], tuple(members))
        for index, (dependency, members) in enumerate(grouped.items())
    ]
    covered = [key for task in tasks for key in task.keys]
    if Counter(covered) != Counter(keys) or len({task.task_id for task in tasks}) != len(tasks):
        raise ValueError("task partition does not cover the resolved grid exactly once")
    return tasks


def prioritize_tasks(study, sweep, tasks, candles):
    """Schedule estimated expensive tasks first; preserve their merge indices."""
    event_counts = {}
    for task in tasks:
        window, threshold, _, _ = task.keys[0][:4]
        key = (window, threshold)
        if key not in event_counts:
            config = replace(sweep.base, crash_window_days=window, crash_threshold=threshold)
            event_counts[key] = len(study.find_crash_events(config, candles, verbose=False))

    def priority(task):
        window, threshold, top_n, retest_days = task.keys[0][:4]
        candidates = event_counts[(window, threshold)] * min(top_n, len(sweep.base.universe_symbols))
        return (-candidates * len(task.keys), -retest_days, task.index)

    return sorted(tasks, key=priority)


def resolve_worker_threads(requested: int | None, workers: int) -> int:
    if requested is not None:
        if isinstance(requested, bool) or not isinstance(requested, int) or requested < 1:
            raise ValueError("--duckdb-worker-threads must be a positive integer")
        return requested
    cpu_count = (getattr(os, "process_cpu_count", os.cpu_count)() or 1)
    return min(DEFAULT_DUCKDB_WORKER_THREADS, max(1, cpu_count // workers))


STATUSES = ("completed", "skipped", "failed")


class SharedProgress:
    """Bounded latest-value mailbox; neither readers nor writers ever wait.

    Each row is (revision, completed, skipped, failed). Revision zero means
    not observed starting yet. Contended samples can be dropped: the next
    sample is cumulative, and the task result supplies authoritative totals.
    There is no queue feeder thread to block shutdown if the reader goes away.
    """

    def __init__(self, context, task_count):
        self.values = context.Array("q", task_count * 4)

    def update(self, index, counts):
        lock = self.values.get_lock()
        if not lock.acquire(False):
            return
        try:
            raw = self.values.get_obj()
            offset = index * 4
            raw[offset + 1:offset + 4] = counts
            raw[offset] += 1
        finally:
            lock.release()

    def snapshot(self):
        lock = self.values.get_lock()
        if not lock.acquire(False):
            return []
        try:
            values = self.values.get_obj()[:]
        finally:
            lock.release()
        return [(index // 4, *values[index:index + 4]) for index in range(0, len(values), 4)]


class SweepProgress:
    """Coordinator-owned counters; task completion includes artifact validation."""

    def __init__(self, tasks, *, interval=2.0, clock=monotonic, output=print):
        self.tasks = tasks
        self.total = sum(len(task.keys) for task in tasks)
        self.submitted = set()
        self.started = set()
        self.finished = set()
        self.counts = [(0, 0, 0) for _ in tasks]
        self.revisions = [0 for _ in tasks]
        self.interval, self.clock, self.output = interval, clock, output
        self.last_print = -math.inf

    def update(self, index, revision, *counts):
        if index in self.finished or revision <= self.revisions[index]:
            return
        if (len(counts) != 3 or any(new < old for new, old in zip(counts, self.counts[index]))
                or sum(counts) > len(self.tasks[index].keys)):
            raise ValueError(f"invalid progress for {self.tasks[index].task_id}: {counts}")
        self.started.add(index)
        self.revisions[index] = revision
        self.counts[index] = tuple(counts)

    def finish(self, index, result):
        if result["task_id"] != self.tasks[index].task_id:
            raise ValueError("worker returned the wrong task identity")
        counts = tuple(result["counts"][name] for name in STATUSES)
        if sum(counts) != len(self.tasks[index].keys):
            raise ValueError(f"incomplete task counters: {result['task_id']}")
        self.update(index, self.revisions[index] + 1, *counts)
        self.finished.add(index)

    def totals(self):
        return tuple(sum(row[column] for row in self.counts) for column in range(3))

    def report(self, *, force=False):
        now = self.clock()
        if not force and now - self.last_print < self.interval:
            return
        completed, skipped, failed = self.totals()
        evaluated = completed + skipped + failed
        active = len(self.started - self.finished)
        waiting = len(self.submitted - self.started - self.finished)
        queued = len(self.tasks) - len(self.submitted)
        self.output(
            f"Evaluating: {evaluated:,}/{self.total:,} configurations ({evaluated / self.total:.1%})\n"
            f"Tasks: {len(self.finished):,}/{len(self.tasks):,} finished | {active} active | "
            f"{waiting} submitted/waiting | {queued} not submitted\n"
            f"Completed: {completed:,} | Skipped: {skipped:,} | Failed: {failed:,}",
            flush=True,
        )


        self.last_print = now


def _estimated_candle_bytes(candles):
    return sum(frame.memory_usage(index=True, deep=True).sum() for frame in candles.values())


def _check_worker_memory(candles, count):
    estimate = _estimated_candle_bytes(candles)
    try:
        import psutil
    except ImportError:
        print(f"Estimated candle memory: {estimate / 2**20:.1f} MiB per worker across {count} processes", flush=True)
        return
    available = psutil.virtual_memory().available
    # One source snapshot and one task's caches per active process. Leave room
    # for Python, DuckDB, intermediate frames and the operating system.
    if estimate * count * 3 > available * 0.8:
        raise ValueError(
            f"{count} workers may require at least {estimate * count * 3 / 2**30:.1f} GiB "
            f"for candle data and intermediates; {available / 2**30:.1f} GiB is available. "
            "Use fewer --workers."
        )
    print(f"Estimated candle memory: {estimate / 2**20:.1f} MiB per worker across {count} processes", flush=True)


def _worker_study():
    """Import the numeric-named CLI module in a spawned process."""
    name = "_crash_twap_worker_study"
    spec = importlib.util.spec_from_file_location(name, Path(__file__).with_name("01_crash_twap.py"))
    if spec is None or spec.loader is None:
        raise RuntimeError("cannot import crash TWAP study in worker")
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


# Initialized exactly once in each spawned worker; calculation caches stay task-local.
_WORKER_STATE = None


def _initialize_worker(base_values, grids, candle_path, loaded_from_database, progress,
                       duckdb_worker_threads=DEFAULT_DUCKDB_WORKER_THREADS, is_spike=False):
    global _WORKER_STATE
    study = _worker_study()
    with open(candle_path, "rb") as source:
        candles = pickle.load(source)
    # The snapshot is a task-local input and carries source coverage and run identity.
    # Evaluation must not mutate its frames; tests exercise input immutability.
    _WORKER_STATE = (
        study, study.restore_resolved_config(base_values, is_spike=is_spike), grids, candles,
        loaded_from_database, progress, duckdb_worker_threads,
    )


def _evaluate_task(study, sweep, task, candles, loaded_from_database, update,
                   duckdb_worker_threads=DEFAULT_DUCKDB_WORKER_THREADS):
    update((0, 0, 0))
    try:
        path = _run_sequential(
            study, sweep, ohlcv_by_symbol=candles, selected_keys=set(task.keys),
            loaded_from_database=loaded_from_database, progress=update,
            duckdb_worker_threads=duckdb_worker_threads,
        )
        con = duckdb.connect(
            str(path), read_only=True, config={"threads": duckdb_worker_threads},
        )
        try:
            manifest = json.loads(con.execute("SELECT manifest_json FROM manifest").fetchone()[0])
        finally:
            con.close()
        return {"task_id": task.task_id, "path": str(path),
                "counts": {name: manifest["counts"][name] for name in STATUSES}}
    except Exception as error:
        raise RuntimeError(f"{task.task_id} dependencies={task.keys[0][:4]} failed: {error}") from error


def _run_worker(task, artifact_path):
    study, base, grids, candles, loaded_from_database, progress, duckdb_worker_threads = _WORKER_STATE
    sweep = study.SweepConfig(base, grids, Path(artifact_path))
    return _evaluate_task(
        study, sweep, task, candles, loaded_from_database,
        lambda counts: progress.update(task.index, counts),
        duckdb_worker_threads,
    )


def _schedule_tasks(pool, tasks, submit, on_result, poll, *, limit):
    """Refill a bounded set of futures after any completion, never a worker batch."""
    pending = {}
    next_index = 0
    try:
        while next_index < len(tasks) or pending:
            while next_index < len(tasks) and len(pending) < limit:
                task = tasks[next_index]
                pending[submit(pool, task)] = task
                next_index += 1
            poll()
            done, _ = wait(pending, timeout=0.2, return_when=FIRST_COMPLETED)
            # Inspect all completed futures before refilling, including failures.
            ready = []
            for future in sorted(done, key=lambda item: pending[item].index):
                task = pending[future]
                try:
                    ready.append((task, future.result()))
                except Exception as error:
                    raise RuntimeError(
                        f"{task.task_id} dependencies={task.keys[0][:4]} failed: {error}"
                    ) from error
            for task, result in ready:
                on_result(task, result)
            for future in done:
                del pending[future]
    except BaseException:
        for future in pending:
            future.cancel()
        raise


def _stop_pool(pool):
    """Stop only this run's children, including on Python <3.14 (Windows).

    shutdown(wait=True) alone can wait indefinitely for a stuck calculation.
    Python 3.14 has a public termination API; older executors require capturing
    their owned Process objects before shutdown. No PID search/kill is used.
    """
    if hasattr(pool, "terminate_workers"):
        pool.terminate_workers()
        return
    processes = list((pool._processes or {}).values())
    for process in processes:
        if process.is_alive():
            process.terminate()
    for process in processes:
        process.join(timeout=2)
        if process.is_alive():
            process.kill()
    pool.shutdown(wait=True, cancel_futures=True)


def _merge_results(study, sweep, tasks, results, temporary, progress):
    merge_started = monotonic()
    destination = sweep.artifact_path.expanduser().resolve()
    writer = CrashSweepArtifact(destination, staging_directory=Path(temporary), config_type=type(sweep.base))
    writer.evaluation_cutoff = sweep.base.end_date
    finished = False
    try:
        expected_ids = {
            study.sweep_config_id(replace(sweep.base, **dict(zip(CONFIG_KEY_FIELDS, key))))
            for task in tasks for key in task.keys
        }
        if len(expected_ids) != sweep.scalar_count:
            raise ValueError("requested configurations have duplicate identities")
        observed_ids = set()
        manifest = None
        last_report = -math.inf
        shared_keys = {
            "crash_events": "event_id", "eligible_universe": "universe_id, altcoin_symbol",
            "eligibility_rejections": "universe_id, altcoin_symbol",
            "eligibility_groups": "group_id",
            "shared_eligibility_issues": "group_id, issue_ordinal",
            "retest_observations": "retest_group_id, altcoin_symbol",
            "breadth_observations": "breadth_id", "source_coverage": "symbol",
        }
        print(f"Merging: 0/{len(tasks):,} artifacts", flush=True)
        for task, result in zip(tasks, results):
            con = writer.connection
            quoted_path = result["path"].replace("'", "''")
            con.execute(f"ATTACH '{quoted_path}' AS task_artifact (READ_ONLY)")
            try:
                ids = {row[0] for row in con.execute("SELECT config_id FROM task_artifact.configurations").fetchall()}
                task_ids = {
                    study.sweep_config_id(replace(sweep.base, **dict(zip(CONFIG_KEY_FIELDS, key))))
                    for key in task.keys
                }
                if ids != task_ids or ids & observed_ids:
                    raise ValueError(f"{task.task_id} returned unexpected configuration IDs")
                observed_ids.update(ids)
                shard_manifest = json.loads(con.execute("SELECT manifest_json FROM task_artifact.manifest").fetchone()[0])
                if manifest is None:
                    manifest = shard_manifest
                elif (shard_manifest["source"] != manifest["source"]
                      or shard_manifest["artifact_id"] != manifest["artifact_id"]
                      or shard_manifest["schema_version"] != manifest["schema_version"]
                      or shard_manifest["methodology_version"] != manifest["methodology_version"]):
                    raise ValueError(f"{task.task_id} loaded a different source or run contract")
                # Commit per shard, rather than per table, and compare only
                # rows sharing a primary key. Struct comparison is NULL-safe
                # and covers every stored field, including the key itself.
                con.execute("BEGIN TRANSACTION")
                try:
                    for table in MERGE_TABLES:
                        if table in SHARED_TABLES:
                            key = shared_keys[table]
                            conflict = con.execute(
                                f"SELECT EXISTS (SELECT 1 FROM task_artifact.{table} x "
                                f"JOIN main.{table} y USING ({key}) WHERE x IS DISTINCT FROM y)"
                            ).fetchone()[0]
                            if conflict:
                                raise ValueError(f"{task.task_id} has conflicting shared {table} evidence")
                        con.execute(
                            f"INSERT INTO main.{table} SELECT * FROM task_artifact.{table}"
                            + (" ON CONFLICT DO NOTHING" if table in SHARED_TABLES else "")
                        )
                    con.execute("COMMIT")
                except BaseException:
                    try:
                        con.execute("ROLLBACK")
                    except duckdb.Error:
                        pass  # Preserve the original write/validation failure.
                    raise
            finally:
                con.execute("DETACH task_artifact")
            now = monotonic()
            if now - last_report >= 2 or task.index + 1 == len(tasks):
                print(f"Merging: {task.index + 1:,}/{len(tasks):,} artifacts", flush=True)
                last_report = now
        validation_started = monotonic()
        print(f"Merge time: {validation_started - merge_started:.1f}s", flush=True)
        print("Validating: configuration coverage, statuses, and trade/fill relationships", flush=True)
        if observed_ids != expected_ids:
            raise ValueError("merged sweep is missing configuration IDs")
        expected_results = sweep.scalar_count * len(sweep.base.benchmark_symbols) * math.prod(
            len(getattr(sweep.base, name)) for name in study.SWEEP_LIST_FIELDS
        )
        writer.validate(sweep.scalar_count, expected_results)
        expected_config_rows = {
            (study.sweep_config_id(config), *(getattr(config, name) for name in SWEEP_GRID_DEFAULTS))
            for config in study.iter_sweep_configs(sweep)
        }
        observed_config_rows = set(writer.connection.execute(
            "SELECT config_id, " + ", ".join(SWEEP_GRID_DEFAULTS) + " FROM configurations"
        ).fetchall())
        if observed_config_rows != expected_config_rows:
            raise ValueError("configuration scalar fields differ from the exact requested grid")
        expected_parameter_rows = {
            (study.sweep_config_id(config), benchmark, tolerance, breadth, horizon,
             study.parameter_id(config, benchmark, tolerance, breadth, horizon))
            for config in study.iter_sweep_configs(sweep)
            for benchmark, tolerance, breadth, horizon in itertools.product(
                sweep.base.benchmark_symbols, sweep.base.retest_tolerances,
                sweep.base.breadth_thresholds, sweep.base.forward_windows,
            )
        }
        observed_parameter_rows = set(writer.connection.execute(
            "SELECT config_id, benchmark_symbol, retest_tolerance, breadth_threshold, "
            "forward_window_days, parameter_id FROM parameter_results"
        ).fetchall())
        if len(expected_parameter_rows) != expected_results or observed_parameter_rows != expected_parameter_rows:
            raise ValueError("parameter result identities differ from the exact requested grid")
        counts = dict.fromkeys(STATUSES, 0)
        for status, count in writer.connection.execute(
            "SELECT status, count(*) FROM configurations GROUP BY status"
        ).fetchall():
            if status not in counts:
                raise ValueError(f"merged sweep has unknown configuration status: {status}")
            counts[status] = count
        if tuple(counts[name] for name in STATUSES) != progress.totals():
            raise ValueError("merged sweep status counts differ from evaluation counters")
        manifest["generated_at_utc"] = datetime.now(timezone.utc).isoformat()
        source_failures = writer.connection.execute(
            "SELECT count(*) FROM source_coverage WHERE load_status='failed'"
        ).fetchone()[0]
        source_skips = writer.connection.execute(
            "SELECT count(*) FROM source_coverage WHERE load_status='skipped'"
        ).fetchone()[0]
        manifest["status"] = "incomplete" if counts["failed"] or source_failures else "complete"
        manifest["counts"] = {
            "scalar_configurations": sweep.scalar_count,
            "full_parameter_combinations": sweep.combination_count,
            "benchmark_parameter_results": expected_results,
            "source_failed_symbols": source_failures, "source_skipped_symbols": source_skips, **counts,
        }
        if MIN_CLOSED_TRADES > 0:
            manifest["evaluation_counts"] = dict(manifest["counts"])
            manifest["minimum_closed_trades"] = MIN_CLOSED_TRADES
            writer.discard_small_results(sweep.base)
            con = writer.connection
            retained_configs = con.execute("SELECT count(*) FROM configurations").fetchone()[0]
            retained_results = con.execute("SELECT count(*) FROM parameter_results").fetchone()[0]
            retained_combinations = con.execute("""
                SELECT count(*) FROM (SELECT DISTINCT config_id, retest_tolerance,
                    breadth_threshold, forward_window_days FROM parameter_results)
            """).fetchone()[0]
            manifest["counts"].update(
                scalar_configurations=retained_configs,
                full_parameter_combinations=retained_combinations,
                benchmark_parameter_results=retained_results,
                completed=retained_configs, skipped=0, failed=0,
            )
            writer.validate(retained_configs, retained_results, filtered=True)
            print(f"Retained {retained_results:,} parameter sets with at least {MIN_CLOSED_TRADES} closed trades; "
                  f"discarded {expected_results - retained_results:,}.", flush=True)
        manifest["table_counts"] = {
            table: writer.connection.execute(f"SELECT count(*) FROM {table}").fetchone()[0]
            for table in SWEEP_TABLES
        }
        print(f"Source coverage: {source_skips:,} skipped symbol(s), {source_failures:,} failed symbol(s)", flush=True)
        print(f"Publishing: {manifest['status']} artifact", flush=True)
        result = writer.finish(manifest, publish=manifest["status"] == "complete")
        finished = True
        print(f"Validation and publication time: {monotonic() - validation_started:.1f}s", flush=True)
        print(f"Sweep {manifest['status']}: {result}", flush=True)
        return result
    finally:
        if not finished:
            writer.abort()


def run_sweep(study, sweep, *, ohlcv_by_symbol=None, workers=DEFAULT_SWEEP_WORKERS,
              duckdb_worker_threads=None):
    """Evaluate dependency tasks against one snapshot, then write the artifact."""
    if workers < 1:
        raise ValueError("--workers must be at least 1")
    tasks = build_tasks(sweep)
    count = min(workers, len(tasks))
    duckdb_worker_threads = resolve_worker_threads(duckdb_worker_threads, count)
    destination = sweep.artifact_path.expanduser().resolve()
    destination.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix=f"{sweep.base.event_name}-twap-workers-", dir=destination.parent) as temporary:
        preparation_started = monotonic()
        loaded_from_database = ohlcv_by_symbol is None
        if ohlcv_by_symbol is None:
            ohlcv_by_symbol = study.load_all_ohlcv(
                replace(sweep.base, crash_window_days=max(sweep.grids["crash_window_days"]))
            )
        ohlcv_by_symbol = study.prepare_snapshot(
            ohlcv_by_symbol,
            replace(sweep.base, crash_window_days=max(sweep.grids["crash_window_days"])),
        )
        _check_worker_memory(ohlcv_by_symbol, count)
        evaluation_started = monotonic()
        print(f"Input preparation time: {evaluation_started - preparation_started:.1f}s", flush=True)
        progress = SweepProgress(tasks)
        results = [None] * len(tasks)
        print(f"Scheduling: {len(tasks):,} dependency tasks; {count} worker(s); "
              f"{duckdb_worker_threads} DuckDB thread(s) per worker", flush=True)

        def on_result(task, result):
            progress.finish(task.index, result)
            results[task.index] = result

        def task_path(task):
            return str(Path(temporary) / f"{task.task_id}.duckdb")

        if count == 1:
            for task in tasks:
                progress.submitted.add(task.index)

                def update(counts):
                    progress.update(task.index, progress.revisions[task.index] + 1, *counts)
                    progress.report()

                local_sweep = replace(sweep, artifact_path=Path(task_path(task)))
                on_result(task, _evaluate_task(
                    study, local_sweep, task, ohlcv_by_symbol, loaded_from_database, update,
                    duckdb_worker_threads,
                ))
        else:
            import multiprocessing
            schedule = prioritize_tasks(study, sweep, tasks, ohlcv_by_symbol)
            candle_path = str(Path(temporary) / "candles.pkl")
            with open(candle_path, "wb") as target:
                pickle.dump(ohlcv_by_symbol, target, protocol=pickle.HIGHEST_PROTOCOL)
            del ohlcv_by_symbol
            context = multiprocessing.get_context("spawn")
            mailbox = SharedProgress(context, len(tasks))
            pool = ProcessPoolExecutor(
                max_workers=count, mp_context=context, initializer=_initialize_worker,
                initargs=(resolved_settings(sweep.base), sweep.grids, candle_path, loaded_from_database,
                          mailbox, duckdb_worker_threads, sweep.base.is_spike),
            )

            def submit(executor, task):
                future = executor.submit(_run_worker, task, task_path(task))
                progress.submitted.add(task.index)
                return future

            def poll():
                for sample in mailbox.snapshot():
                    progress.update(*sample)
                progress.report()

            try:
                _schedule_tasks(pool, schedule, submit, on_result, poll, limit=2 * count)
                pool.shutdown(wait=True)
            except BaseException:
                _stop_pool(pool)
                raise
        progress.report(force=True)
        print(f"Evaluation and worker validation time: {monotonic() - evaluation_started:.1f}s", flush=True)
        return _merge_results(study, sweep, tasks, results, temporary, progress)


def scope(frame: pd.DataFrame, config_id: str) -> pd.DataFrame:
    result = frame.copy()
    for name in ("crash_event_id", "signal_id"):
        if name in result:
            result[name] = result[name].map(
                lambda value: f"{config_id}:{value}" if isinstance(value, str) and value else value
            )
    return result


def label(frame: pd.DataFrame, config_id: str, columns) -> pd.DataFrame:
    result = frame.reindex(columns=columns).copy()
    result.insert(0, "config_id", config_id)
    return result


def records(frame: pd.DataFrame):
    """Iterate rows without materializing pandas' per-column record conversion."""
    if frame.empty:
        return
    columns = tuple(frame.columns)
    for values in frame.itertuples(index=False, name=None):
        yield dict(zip(columns, values))


def result_frames(config, config_id, events, universe, signals, entries, returns, summaries,
                  parameter_ids=None):
    if parameter_ids is None:
        parameter_ids = {}
    parameter_rows = []
    event_rows = []
    events_by_benchmark = defaultdict(list)
    for event in records(events):
        events_by_benchmark[event["benchmark_symbol"]].append(event)
    eligible_counts = Counter(universe["crash_event_id"])
    signals_by_key = defaultdict(list)
    for signal in records(signals):
        signals_by_key[(signal["benchmark_symbol"], signal["retest_tolerance"], signal["breadth_threshold"])].append(signal)
    entries_by_key = defaultdict(list)
    for entry in records(entries):
        entries_by_key[(entry["benchmark_symbol"], entry["retest_tolerance"], entry["breadth_threshold"])].append(entry)
    returns_by_key = defaultdict(list)
    for returned in records(returns):
        returns_by_key[(returned["benchmark_symbol"], returned["retest_tolerance"], returned["breadth_threshold"], returned["forward_window_days"])].append(returned)
    summaries_by_key = {}
    for summary in records(summaries):
        key = (summary["benchmark_symbol"], summary["retest_tolerance"], summary["breadth_threshold"], summary["forward_window_days"], summary["crash_trigger_date"])
        summaries_by_key[key] = summary
    for benchmark in config.benchmark_symbols:
        bench_events = events_by_benchmark[benchmark]
        eligible_events = {
            event["crash_event_id"] for event in bench_events
            if eligible_counts[event["crash_event_id"]]
        }
        for tolerance, breadth, horizon in itertools.product(
            config.retest_tolerances, config.breadth_thresholds, config.forward_windows
        ):
            key = (benchmark, tolerance, breadth)
            sig = signals_by_key[key]
            ent = entries_by_key[key]
            ret = returns_by_key[(*key, horizon)]
            n_events = len(bench_events)
            n_candidates = len(ent)
            n_filled = sum(entry["fill_status"] == "filled" for entry in ent)
            n_returns = len(ret)
            if not n_events:
                status = "no_events"
            elif not eligible_events:
                status = "no_eligible_universe"
            elif not sig:
                status = "no_signal"
            elif not n_candidates:
                status = "no_candidates"
            elif not n_filled:
                status = "no_filled_entries"
            elif not n_returns:
                status = "no_completed_returns"
            else:
                status = "completed"
            values = [float(row["return_pct"]) for row in ret if pd.notna(row["return_pct"])]
            identity = _parameter_id_for(
                config, parameter_ids, benchmark, tolerance, breadth, horizon,
            )
            parameter_rows.append({
                "parameter_id": identity,
                "benchmark_symbol": benchmark, "retest_tolerance": tolerance,
                "breadth_threshold": breadth, "forward_window_days": horizon,
                "status": status, "event_count": n_events,
                "eligible_event_count": len(eligible_events), "signal_count": len(sig),
                "candidates_count": n_candidates, "filled_count": n_filled,
                "returned_filled_count": n_returns,
                "missing_exit_count": n_filled - n_returns,
                "skipped_entry_unavailable_count": n_candidates - n_filled,
                "fill_rate_pct": n_filled / n_candidates * 100 if n_candidates else math.nan,
                "average_return_pct": statistics.fmean(values) if values else math.nan,
                "median_return_pct": statistics.median(values) if values else math.nan,
                "win_rate_pct": sum(value > 0 for value in values) / len(values) * 100 if values else math.nan,
            })
            signals_by_date = {signal["crash_trigger_date"]: signal for signal in sig}
            for event in bench_events:
                event_id = event["crash_event_id"]
                trigger = event["crash_trigger_date"]
                matched = summaries_by_key.get((*key, horizon, trigger))
                matched_signal = signals_by_date.get(trigger)
                row = dict(matched) if matched is not None else {
                    name: math.nan for name in SWEEP_SUMMARY_COLUMNS
                }
                row.update({
                    "parameter_id": identity,
                    "event_id": shared_event_id(event, config),
                    "benchmark_symbol": benchmark, "crash_trigger_date": trigger,
                    "retest_tolerance": tolerance, "breadth_threshold": breadth,
                    "forward_window_days": horizon,
                    "crash_event_id": f"{config_id}:{event_id}",
                    "signal_id": matched_signal["signal_id"] if matched_signal else None,
                    "eligible_altcoin_count": eligible_counts[event_id],
                })
                if matched is None:
                    row.update({name: 0 for name in (
                        "candidates_count", "filled_count", "returned_filled_count",
                        "missing_exit_count", "skipped_entry_unavailable_count",
                    )})
                    row["status"] = "no_signal" if event_id in eligible_events else "no_eligible_universe"
                else:
                    row["status"] = "completed" if row["returned_filled_count"] else "no_completed_returns"
                event_rows.append(row)
    event_columns = ("parameter_id", "event_id", "crash_event_id", "signal_id", "status", "eligible_altcoin_count", *SWEEP_SUMMARY_COLUMNS)
    return (
        label(pd.DataFrame(parameter_rows), config_id, PARAMETER_COLUMNS),
        label(pd.DataFrame(event_rows), config_id, event_columns),
        sum(row["returned_filled_count"] for row in parameter_rows),
    )


def failure_results(config, config_id, parameter_ids=None):
    if parameter_ids is None:
        parameter_ids = {}
    rows = [
        {"parameter_id": _parameter_id_for(
             config, parameter_ids, benchmark, tolerance, breadth, horizon),
         "benchmark_symbol": benchmark, "retest_tolerance": tolerance,
         "breadth_threshold": breadth, "forward_window_days": horizon,
         "status": "failed"}
        for benchmark, tolerance, breadth, horizon in itertools.product(
            config.benchmark_symbols, config.retest_tolerances,
            config.breadth_thresholds, config.forward_windows,
        )
    ]
    return label(pd.DataFrame(rows), config_id, PARAMETER_COLUMNS)


def admission_variant(signals, retest_dates, config):
    """Vary candidate admission without recalculating retests or threshold crossings."""
    varied = signals.copy()
    candidates = {}
    study_end = pd.Timestamp(config.end_date)
    for index, signal in varied.iterrows():
        event_id = str(signal["crash_event_id"])
        signal_date = pd.Timestamp(signal["signal_date"])
        trigger = pd.Timestamp(signal["crash_trigger_date"])
        cutoff = min(
            signal_date + pd.Timedelta(config.post_signal_candidate_window_days, unit="D"),
            trigger + pd.Timedelta(config.retest_window_days, unit="D"),
            study_end,
        )
        tolerance = float(signal["retest_tolerance"])
        admitted = {
            symbol: when for (event, tol, symbol), when in retest_dates.items()
            if event == event_id and tol == tolerance and when is not None and when <= cutoff
        }
        candidates[str(signal["signal_id"])] = admitted
        varied.at[index, "candidate_inclusion_end_date"] = cutoff.date().isoformat()
        varied.at[index, "candidates_count"] = len(admitted)
    return varied, candidates


def candidate_fingerprint(candidates):
    return tuple(
        (signal_id, tuple(sorted((symbol, when.isoformat()) for symbol, when in members.items())))
        for signal_id, members in sorted(candidates.items())
    )


def append_records(writer: CrashSweepArtifact, table: str, rows: list[dict[str, Any]]) -> None:
    if rows:
        columns = [item[0] for item in writer.connection.execute(f"DESCRIBE {table}").fetchall()]
        writer.append(table, pd.DataFrame(rows).reindex(columns=columns))


def append_shared_events(writer, events, config):
    rows = []
    for event in records(events):
        rows.append({"event_id": shared_event_id(event, config), **event})
    append_records(writer, "crash_events", rows)


def append_universe_evidence(writer, events, universe, issues, config, rank_cache):
    group_key = eligibility_group_id(config)
    append_records(writer, "eligibility_groups", [{
        "group_id": group_key,
        "crash_window_days": config.crash_window_days,
        "crash_threshold": config.crash_threshold,
        "crash_day_volume_top_n": config.crash_day_volume_top_n,
    }])
    event_rows = {row["crash_event_id"]: row for row in records(events)}
    event_keys = {key: shared_event_id(row, config) for key, row in event_rows.items()}
    rows = []
    for row in records(universe):
        event_key = event_keys[row["crash_event_id"]]
        rows.append({"universe_id": universe_id(event_key, config.crash_day_volume_top_n),
                     "event_id": event_key, **row})
    append_records(writer, "eligible_universe", rows)
    rejected = []
    unmatched = []
    for ordinal, row in enumerate(records(issues)):
        symbol = row.get("altcoin_symbol")
        event_key = event_keys.get(row["crash_event_id"])
        if symbol and event_key:
            event = event_rows[row["crash_event_id"]]
            represented = make_skip_row(
                "eligible_universe", row["skip_reason"], row["crash_event_id"],
                event["benchmark_symbol"], event["crash_trigger_date"], symbol,
            )
            logical_issue = all(row.get(name) == represented[name] for name in ISSUE_COLUMNS)
            ranked = rank_cache.get((row["benchmark_symbol"], row["crash_trigger_date"]), {}).get(symbol)
            rejected.append({
                "group_id": group_key,
                "universe_id": universe_id(event_key, config.crash_day_volume_top_n),
                "event_id": event_key, "altcoin_symbol": symbol,
                "crash_day_volume_rank": ranked[0] if ranked else None,
                "crash_day_quote_volume": ranked[1] if ranked else None,
                "reason": row["skip_reason"],
                "logical_issue": logical_issue,
            })
            if not logical_issue:
                unmatched.append({"group_id": group_key, "issue_ordinal": ordinal, **row})
        else:
            unmatched.append({"group_id": group_key, "issue_ordinal": ordinal, **row})
    append_records(writer, "eligibility_rejections", rejected)
    append_records(writer, "shared_eligibility_issues", unmatched)
    return group_key


def append_retest_evidence(writer, events, eligible, retest_cache, config):
    rows = []
    cutoff = pd.Timestamp(config.end_date)
    for event in records(events):
        raw_event_id = event["crash_event_id"]
        event_key = shared_event_id(event, config)
        universe_key = universe_id(event_key, config.crash_day_volume_top_n)
        trigger = pd.Timestamp(event["crash_trigger_date"])
        requested_end = trigger + pd.Timedelta(config.retest_window_days, unit="D")
        observed_end = min(requested_end, cutoff)
        for tolerance in config.retest_tolerances:
            group_key = retest_group_id(universe_key, config.retest_window_days, tolerance)
            for symbol in eligible.get(raw_event_id, {}):
                found = retest_cache.get((raw_event_id, float(tolerance), symbol))
                observed = found if found is not None and found <= observed_end else None
                rows.append({
                    "retest_group_id": group_key, "universe_id": universe_key,
                    "event_id": event_key, "altcoin_symbol": symbol,
                    "retest_tolerance": tolerance,
                    "observed_start_date": date_str(trigger + pd.Timedelta(1, unit="D")),
                    "requested_retest_end_date": date_str(requested_end),
                    "observed_end_date": date_str(observed_end),
                    "window_complete": requested_end <= cutoff,
                    "first_retest_date": date_str(observed) if observed is not None else None,
                    "retested": observed is not None,
                })
    append_records(writer, "retest_observations", rows)


def breadth_evidence_id(event_key, config, tolerance, breadth):
    group_key = retest_group_id(
        universe_id(event_key, config.crash_day_volume_top_n),
        config.retest_window_days, tolerance,
    )
    return stable_id(f"{config.event_name}-twap-breadth", group_key, _identity_number(breadth),
                     config.post_signal_candidate_window_days)


def append_breadth_evidence(writer, events, eligible, retest_cache, signals, config):
    signal_map = {
        (row["crash_event_id"], row["retest_tolerance"], row["breadth_threshold"]): row
        for row in records(signals)
    }
    rows = []
    cutoff = pd.Timestamp(config.end_date)
    for event in records(events):
        raw_event_id = event["crash_event_id"]
        event_key = shared_event_id(event, config)
        universe_key = universe_id(event_key, config.crash_day_volume_top_n)
        trigger = pd.Timestamp(event["crash_trigger_date"])
        requested_end = trigger + pd.Timedelta(config.retest_window_days, unit="D")
        observed_end = min(requested_end, cutoff)
        denominator = len(eligible.get(raw_event_id, {}))
        for tolerance, breadth in itertools.product(config.retest_tolerances, config.breadth_thresholds):
            retested_count = sum(
                (found := retest_cache.get((raw_event_id, float(tolerance), symbol))) is not None
                and found <= observed_end
                for symbol in eligible.get(raw_event_id, {})
            )
            signal = signal_map.get((raw_event_id, tolerance, breadth))
            rows.append({
                "breadth_id": breadth_evidence_id(event_key, config, tolerance, breadth),
                "retest_group_id": retest_group_id(universe_key, config.retest_window_days, tolerance),
                "universe_id": universe_key, "event_id": event_key,
                "benchmark_symbol": event["benchmark_symbol"], "retest_tolerance": tolerance,
                "breadth_threshold": breadth,
                "admission_window_days": config.post_signal_candidate_window_days,
                "observed_start_date": date_str(trigger + pd.Timedelta(1, unit="D")),
                "requested_retest_end_date": date_str(requested_end),
                "observed_end_date": date_str(observed_end),
                "window_complete": requested_end <= cutoff,
                "signal_date": signal["signal_date"] if signal else None,
                "retested_count": retested_count, "denominator_count": denominator,
                "observed_breadth": retested_count / denominator if denominator else None,
                "candidate_inclusion_end_date": signal["candidate_inclusion_end_date"] if signal else None,
                "status": "signal" if signal else (
                    "no_eligible_universe" if not denominator else
                    "no_signal_complete" if requested_end <= cutoff else "observation_truncated"
                ),
            })
    append_records(writer, "breadth_observations", rows)


def append_candidate_evidence(writer, entries, events, config, config_id):
    events_by_legacy = {row["crash_event_id"]: shared_event_id(row, config) for row in records(events)}
    rows = []
    for entry in records(entries):
        raw_event_id = str(entry["crash_event_id"]).removeprefix(config_id + ":")
        event_key = events_by_legacy[raw_event_id]
        rows.append({
            "config_id": config_id,
            "breadth_id": breadth_evidence_id(event_key, config, entry["retest_tolerance"], entry["breadth_threshold"]),
            "event_id": event_key, "signal_id": entry["signal_id"],
            "altcoin_symbol": entry["altcoin_symbol"],
            "signal_date": entry["signal_date"], "first_retest_date": entry["first_retest_date"],
            "candidate_activation_date": entry["candidate_activation_date"],
            "entry_start_date": entry["entry_start_date"], "entry_end_date": entry["entry_end_date"],
            "requested_slice_count": entry["entry_requested_days"],
            "filled_slice_count": entry["entry_filled_days"],
            "entry_date": entry["entry_date"] or None,
            "entry_price": entry["entry_price"], "entry_avg_open": entry["entry_avg_open"],
            "entry_open_prices": entry["entry_open_prices"] or None,
            "alt_crash_low": entry["alt_crash_low"],
            "alt_crash_low_date": entry["alt_crash_low_date"],
            "fill_status": entry["fill_status"], "skip_reason": entry["skip_reason"] or None,
            "candidate_notional": entry["candidate_notional"],
            "filled_basket_notional": entry["filled_basket_notional"],
        })
    append_records(writer, "candidate_decisions", rows)


def _run_sequential(study, sweep, *, ohlcv_by_symbol=None, selected_keys=None,
                    loaded_from_database=None, progress=None,
                    duckdb_worker_threads=DEFAULT_DUCKDB_WORKER_THREADS):
    """Load once, reuse each stage only across configurations with identical inputs."""
    base = sweep.base
    if loaded_from_database is None:
        loaded_from_database = ohlcv_by_symbol is None
    if ohlcv_by_symbol is None:
        ohlcv_by_symbol = study.load_all_ohlcv(
            replace(base, crash_window_days=max(sweep.grids["crash_window_days"]))
        )
    ohlcv_by_symbol = study.prepare_snapshot(
        ohlcv_by_symbol,
        replace(base, crash_window_days=max(sweep.grids["crash_window_days"])),
    )
    prefixes = None if selected_keys is None else [
        {key[:length] for key in selected_keys} for length in range(1, 8)
    ]
    requested_count = sweep.scalar_count if selected_keys is None else len(selected_keys)
    writer = CrashSweepArtifact(sweep.artifact_path, duckdb_threads=duckdb_worker_threads, config_type=type(base))
    writer.evaluation_cutoff = base.end_date
    completed = skipped = failed = 0
    finished = False
    config_id = "dependency preparation"
    try:
        append_records(writer, "source_coverage", [
            {"symbol": symbol, **coverage}
            for symbol, coverage in sorted(ohlcv_by_symbol.coverage.items())
        ])
        for window, threshold in itertools.product(
            sweep.grids["crash_window_days"], sweep.grids["crash_threshold"]
        ):
            outer_key = (window, threshold)
            if prefixes is not None and outer_key not in prefixes[1]:
                continue
            crash_config = replace(base, crash_window_days=window, crash_threshold=threshold)
            events = study.find_crash_events(crash_config, ohlcv_by_symbol, verbose=False)
            append_shared_events(writer, events, crash_config)
            rank_cache, window_cache = {}, {}
            for top_n in sweep.grids["crash_day_volume_top_n"]:
                universe_key = (*outer_key, top_n)
                if prefixes is not None and universe_key not in prefixes[2]:
                    continue
                universe_config = replace(crash_config, crash_day_volume_top_n=top_n)
                universe, eligible, eligibility_issues = study.build_eligible_universe(
                    events, ohlcv_by_symbol, universe_config,
                    volume_rank_cache=rank_cache, window_cache=window_cache,
                )
                eligibility_key = append_universe_evidence(
                    writer, events, universe, eligibility_issues, universe_config, rank_cache,
                )
                eligibility_refs = []
                retest_cache = {}
                entry_fill_cache = {}
                trade_outcome_cache = {}
                for retest_days in sweep.grids["retest_window_days"]:
                    retest_key = (*universe_key, retest_days)
                    if prefixes is not None and retest_key not in prefixes[3]:
                        continue
                    retest_config = replace(universe_config, retest_window_days=retest_days)
                    timeline, base_signals, _, signal_issues = study.build_retest_breadth(
                        events, eligible, ohlcv_by_symbol, retest_config,
                        retest_date_cache=retest_cache,
                        retest_cache_max_days=(
                            max(key[3] for key in selected_keys) if selected_keys is not None
                            else max(sweep.grids["retest_window_days"])
                        ),
                        include_timeline=False,
                    )
                    append_retest_evidence(writer, events, eligible, retest_cache, retest_config)
                    del timeline
                    admission_variants = []
                    for admission_days in sweep.grids["post_signal_candidate_window_days"]:
                        admission_key = (*retest_key, admission_days)
                        if prefixes is not None and admission_key not in prefixes[4]:
                            continue
                        breadth_config = replace(
                            retest_config, post_signal_candidate_window_days=admission_days,
                        )
                        signals, candidates = admission_variant(base_signals, retest_cache, breadth_config)
                        append_breadth_evidence(
                            writer, events, eligible, retest_cache, signals, breadth_config,
                        )
                        admission_variants.append((
                            breadth_config, signals, candidates, candidate_fingerprint(candidates)
                        ))
                    repeated_candidates = Counter(item[3] for item in admission_variants)
                    entry_result_cache = {}
                    for breadth_config, signals, candidates, fingerprint in admission_variants:
                        for delay, split in itertools.product(
                            sweep.grids["open_entry_delay_days"],
                            sweep.grids["open_entry_split_days"],
                        ):
                            config = replace(
                                breadth_config, open_entry_delay_days=delay,
                                open_entry_split_days=split,
                            )
                            config_key = tuple(getattr(config, name) for name in CONFIG_KEY_FIELDS)
                            if selected_keys is not None and config_key not in selected_keys:
                                continue
                            config_id = study.sweep_config_id(config)
                            parameter_ids = {}
                            try:
                                scoped_signals = scope(signals, config_id)
                                entry_key = (fingerprint, delay, split)
                                cached = entry_result_cache.get(entry_key)
                                if cached is None:
                                    raw_entries, raw_entry_issues = study.build_split_open_entries(
                                        signals, eligible, candidates,
                                        ohlcv_by_symbol, config,
                                        entry_fill_cache=entry_fill_cache,
                                    )
                                    raw_returns, raw_return_issues = study.build_trade_returns(
                                        raw_entries, ohlcv_by_symbol, config,
                                        outcome_cache=trade_outcome_cache,
                                    )
                                    summaries = study.summarize_results(
                                        signals, raw_entries, raw_returns, config
                                    )
                                    cached = (raw_entries, raw_entry_issues, raw_returns, raw_return_issues, summaries)
                                    if repeated_candidates[fingerprint] > 1:
                                        entry_result_cache[entry_key] = cached
                                raw_entries, raw_entry_issues, raw_returns, raw_return_issues, summaries = cached
                                entries = scope(raw_entries, config_id)
                                entry_issues = scope(raw_entry_issues, config_id)
                                returns = scope(raw_returns, config_id)
                                return_issues = scope(raw_return_issues, config_id)
                                parameters, event_rows, outcomes = result_frames(
                                    config, config_id, events, universe,
                                    scoped_signals, entries, returns, summaries,
                                    parameter_ids,
                                )
                                issue_parts = [
                                    scope(signal_issues, config_id), entry_issues, return_issues,
                                ]
                                present_issues = [
                                    part.dropna(axis=1, how="all")
                                    for part in issue_parts if not part.empty
                                ]
                                if not present_issues:
                                    issues = pd.DataFrame(columns=ISSUE_COLUMNS)
                                elif len(present_issues) == 1:
                                    issues = present_issues[0].reindex(columns=ISSUE_COLUMNS)
                                else:
                                    issues = pd.concat(present_issues, ignore_index=True).reindex(columns=ISSUE_COLUMNS)
                                if entries.empty or not entries["fill_status"].eq("filled").any():
                                    trade_frame = fill_frame = pd.DataFrame()
                                else:
                                    trades, fills = canonical_crash_trades(
                                        entries, returns, config,
                                        strategy_id=config.strategy_id, split_entry=True,
                                    )
                                    trade_frame = prepare_trade_frame(trades, extension_columns=CRASH_TRADE_EXTENSIONS)
                                    fill_frame = prepare_fill_frame(
                                        fills, extension_columns=CRASH_FILL_EXTENSIONS,
                                        parent_trade_ids=trade_frame["trade_id"],
                                    )
                                    trade_frame.insert(0, "parameter_id", [
                                        _parameter_id_for(
                                            config, parameter_ids, row["benchmark_symbol"],
                                            row["retest_tolerance_fraction"],
                                            row["breadth_threshold_fraction"],
                                            row["research_horizon_days"],
                                        )
                                        for row in records(trade_frame)
                                    ])
                                    trade_ids = dict(zip(trade_frame["trade_id"], trade_frame["parameter_id"]))
                                    fill_frame.insert(0, "parameter_id", fill_frame["trade_id"].map(trade_ids))
                                status = "completed" if outcomes else "skipped"
                                append_candidate_evidence(writer, entries, events, config, config_id)
                                completed += status == "completed"
                                skipped += status == "skipped"
                                failure = None
                            except (ValueError, ArithmeticError) as error:
                                failed += 1
                                status = "failed"
                                failure = f"{type(error).__name__}: {error}"
                                parameters = failure_results(config, config_id, parameter_ids)
                                event_rows = pd.DataFrame()
                                issues = pd.DataFrame(columns=ISSUE_COLUMNS)
                                trade_frame = fill_frame = pd.DataFrame()
                                scoped_signals = signals
                                entries = returns = pd.DataFrame()
                            config_row = {
                                "config_id": config_id,
                                **{name: getattr(config, name) for name in study.SWEEP_GRID_DEFAULTS},
                                "status": status, "event_count": len(events),
                                "eligible_count": len(universe),
                                "signal_count": len(scoped_signals),
                                "candidate_count": len(entries),
                                "filled_count": int(entries["fill_status"].eq("filled").sum()) if not entries.empty else 0,
                                "completed_return_count": len(returns),
                                "issue_count": len(issues) + (
                                    len(eligibility_issues) if status != "failed" else 0
                                ), "failure": failure,
                            }
                            writer.append("configurations", pd.DataFrame([config_row], columns=CONFIG_COLUMNS))
                            writer.append("parameter_results", parameters)
                            writer.append("event_summaries", event_rows)
                            if status != "failed":
                                eligibility_refs.append({
                                    "config_id": config_id, "group_id": eligibility_key,
                                })
                            writer.append("configuration_issues", label(issues, config_id, ISSUE_COLUMNS))
                            if not trade_frame.empty:
                                writer.append("trades", label(trade_frame, config_id, trade_frame.columns))
                            if not fill_frame.empty:
                                writer.append("fills", label(fill_frame, config_id, fill_frame.columns))
                            if progress is not None:
                                progress((completed, skipped, failed))
                    del entry_result_cache, admission_variants
                del retest_cache, entry_fill_cache, trade_outcome_cache
                append_records(writer, "config_eligibility_groups", eligibility_refs)
            del rank_cache, window_cache
        expected_results = requested_count * len(base.benchmark_symbols) * math.prod(
            len(getattr(base, name)) for name in study.SWEEP_LIST_FIELDS
        )
        writer.validate(requested_count, expected_results)
        manifest = {
            "schema_version": ARTIFACT_SCHEMA_VERSION,
            "methodology_version": base.methodology_version,
            "artifact_id": ohlcv_by_symbol.run_id,
            "status": "complete" if not failed and not any(
                coverage["load_status"] == "failed"
                for coverage in ohlcv_by_symbol.coverage.values()
            ) else "incomplete",
            "generated_at_utc": datetime.now(timezone.utc).isoformat(),
            "requested_grid": sweep.grids, "resolved_settings": resolved_settings(base),
            "source": {
                "timeframe": study.SOURCE_TIMEFRAME,
                "data_dir": base.data_dir,
                "database_path": str(db_path_for_interval(study.SOURCE_TIMEFRAME, data_dir=base.data_dir)),
                "loaded_from_database": loaded_from_database,
                "symbols": list(ohlcv_by_symbol),
                "fingerprint_sha256": ohlcv_by_symbol.fingerprint,
                "fingerprint_scope": "SHA-256 of sorted symbol names, pandas row hashes for the exact aligned 1d OHLCV frames with date indexes, and sorted source-coverage records; no raw database bytes or upstream exchange provenance",
            },
            "study_dates": {"start_date": base.start_date, "end_date": base.end_date,
                            "evaluation_cutoff": base.end_date},
            "counts": {
                "scalar_configurations": requested_count,
                "full_parameter_combinations": requested_count * math.prod(len(getattr(base, name)) for name in study.SWEEP_LIST_FIELDS),
                "benchmark_parameter_results": expected_results,
                "completed": completed, "skipped": skipped, "failed": failed,
                "source_failed_symbols": sum(
                    coverage["load_status"] == "failed"
                    for coverage in ohlcv_by_symbol.coverage.values()
                ),
                "source_skipped_symbols": sum(
                    coverage["load_status"] == "skipped"
                    for coverage in ohlcv_by_symbol.coverage.values()
                ),
            },
            "aggregation": "parameter_results pools available candidate returns across events; counts sum over events. Unavailable performance is NULL. event_summaries retains each event and horizon.",
            "allocation_limitation": "Candidate and filled basket notionals use eventual candidate and fill counts, including late admissions; they are not point-in-time allocation decisions.",
            "methodology_rules": {
                "entry": "equal-notional daily-open slices; effective entry is harmonic mean of slice opens",
                "horizon": "calendar days after final entry slice",
                "gross_return": "simple exit / effective entry - 1",
                "strategy_return": base.return_mode,
                "costs": "unavailable; fees and net returns are NULL",
                "overlap": "allow" if base.allow_overlapping_events else "suppress overlapping benchmark events",
                "missing_prices": "forward-fill prices and zero-fill volume" if base.fill_missing_prices else "leave missing bars unavailable",
            },
        }
        if base.is_spike:
            manifest["methodology_rules"].update({
                "event": "benchmark rolling return >= positive spike threshold",
                "retest": "first subsequent daily high >= spike-window high * (1 - tolerance)",
                "position_side": "long",
                "legacy_column_mapping": {"alt_crash_low": "spike-window high", "alt_crash_low_date": "spike-window high date", "crash": "spike"},
            })
        manifest["table_counts"] = {
            table: writer.connection.execute(f"SELECT count(*) FROM {table}").fetchone()[0]
            for table in SWEEP_TABLES
        }
        destination = writer.finish(manifest, publish=manifest["status"] == "complete")
        finished = True
        return destination
    except Exception as error:
        raise RuntimeError(f"configuration {config_id}: {error}") from error
    finally:
        if not finished:
            writer.abort()


class CrashTwapLiveError(ValueError):
    """A fatal standalone live-mode validation or input error."""


class CrashTwapLiveCutoffChanged(CrashTwapLiveError):
    """The UTC completed-day boundary changed before publication."""


@dataclass
class CrashTwapLiveInput:
    frames: dict[str, pd.DataFrame]
    errors: dict[str, tuple[str, str]]
    first_dates: dict[str, date | None]
    last_valid_dates: dict[str, date | None]
    fingerprint_sha256: str


def load_crash_twap_live_shortlist(path: Path):
    """Read a self-contained immutable version, never a mutable pointer."""
    from pydantic import ValidationError
    from core.output_contracts import CrashTwapPublishedShortlist

    selected = path.expanduser().resolve()
    if selected.name.lower() == "active.json":
        raise CrashTwapLiveError("--shortlist must be an immutable version, not active.json")
    if not selected.is_file():
        raise CrashTwapLiveError(f"shortlist version file was not found: {selected}")
    try:
        return CrashTwapPublishedShortlist.model_validate_json(selected.read_bytes())
    except (OSError, ValidationError, ValueError) as exc:
        raise CrashTwapLiveError(f"invalid Crash TWAP shortlist version: {exc}") from exc


def _live_valid_bar(row: pd.Series) -> bool:
    return (all(is_finite_positive(row[name]) for name in ("open", "high", "low", "close"))
            and is_finite_nonnegative(row["volume"])
            and row["low"] <= min(row["open"], row["close"])
            and row["high"] >= max(row["open"], row["close"]))


def _live_last_valid_date(frame: pd.DataFrame) -> date | None:
    for when, row in frame.iloc[::-1].iterrows():
        if _live_valid_bar(row):
            return when.date()
    return None


def _live_clean_frame(frame: pd.DataFrame) -> pd.DataFrame:
    """Exclude corrupt bars from research helpers without imputing a price."""
    clean = frame.copy()
    invalid = ~frame.apply(_live_valid_bar, axis=1)
    clean.loc[invalid, OHLCV_COLUMNS] = math.nan
    return clean


def load_crash_twap_live_input(shortlist, data_dir: Path, cutoff: date) -> CrashTwapLiveInput:
    """Load one bounded, transaction-consistent completed-1d candle snapshot."""
    symbols = sorted({symbol for parameter in shortlist.parameters
                      for symbol in (parameter.benchmark_symbol, *parameter.altcoins)})
    warmup = max(parameter.crash_window_days for parameter in shortlist.parameters)
    load_start = shortlist.replay_start_date - timedelta(days=warmup)
    index = pd.date_range(load_start, cutoff, freq="D")
    frames: dict[str, pd.DataFrame] = {}
    errors: dict[str, tuple[str, str]] = {}
    first_dates: dict[str, date | None] = {}
    last_valid_dates: dict[str, date | None] = {}
    connection = open_database_for_read(SOURCE_TIMEFRAME, data_dir=data_dir)
    try:
        connection.begin()
        try:
            for symbol in symbols:
                try:
                    raw = fetch_daily_ohlcv(symbol, load_start.isoformat(), cutoff.isoformat(),
                                            data_dir=data_dir, connection=connection, bounded=True)
                    first_row = connection.execute(
                        "SELECT min(open_time) FROM candles WHERE symbol = ? AND open_time < ?",
                        [symbol, cutoff + timedelta(days=1)],
                    ).fetchone()
                    first_dates[symbol] = (pd.Timestamp(first_row[0]).date()
                                           if first_row and first_row[0] is not None else None)
                    aligned = align_ohlcv(raw, index, False)
                    frames[symbol] = aligned
                    last_valid_dates[symbol] = _live_last_valid_date(aligned)
                except (FileNotFoundError, ValueError, OSError, CandleStoreError, duckdb.Error) as exc:
                    errors[symbol] = ("missing" if isinstance(exc, FileNotFoundError) else "failed", str(exc)[:400])
                    frames[symbol] = pd.DataFrame(index=index, columns=OHLCV_COLUMNS, dtype="float64")
                    first_dates[symbol] = last_valid_dates[symbol] = None
        finally:
            connection.rollback()
    finally:
        connection.close()
    digest = hashlib.sha256()
    digest.update(json.dumps({"timeframe": SOURCE_TIMEFRAME, "start": load_start.isoformat(),
                              "cutoff": cutoff.isoformat(), "symbols": symbols},
                             sort_keys=True, separators=(",", ":")).encode("utf-8"))
    for symbol in symbols:
        digest.update(symbol.encode("utf-8"))
        digest.update(pd.util.hash_pandas_object(frames[symbol][OHLCV_COLUMNS], index=True)
                      .to_numpy(dtype="uint64").tobytes())
        digest.update(json.dumps(errors.get(symbol), sort_keys=True).encode("utf-8"))
    return CrashTwapLiveInput(frames, errors, first_dates, last_valid_dates, digest.hexdigest())


def _live_parameter_config(parameter, shortlist, cutoff: date, data_dir: Path) -> ResolvedStudyConfig:
    config_type = ResolvedSpikeStudyConfig if parameter.crash_threshold > 0 else ResolvedStudyConfig
    return config_type(
        start_date=shortlist.replay_start_date.isoformat(), end_date=cutoff.isoformat(),
        universe_symbols=list(parameter.altcoins), benchmark_symbols=[parameter.benchmark_symbol],
        crash_window_days=parameter.crash_window_days, crash_threshold=parameter.crash_threshold,
        crash_day_volume_top_n=parameter.crash_day_volume_top_n,
        retest_window_days=parameter.retest_window_days,
        retest_tolerances=[parameter.retest_tolerance],
        breadth_thresholds=[parameter.breadth_threshold],
        post_signal_candidate_window_days=parameter.post_signal_candidate_window_days,
        open_entry_delay_days=parameter.open_entry_delay_days,
        open_entry_split_days=parameter.open_entry_split_days,
        forward_windows=[parameter.forward_window_days],
        allow_overlapping_events=parameter.allow_overlapping_events,
        fill_missing_prices=parameter.fill_missing_prices,
        return_mode=parameter.return_mode, basket_notional=parameter.basket_notional,
        exclude_symbols=list(parameter.exclude_symbols),
        include_activation_date_in_open_entry=parameter.include_activation_date_in_open_entry,
        data_dir=str(data_dir),
    )


def _live_coverage(symbol: str, status: str, source: CrashTwapLiveInput,
                   explanation: str):
    from core.output_contracts import CrashTwapInputCoverage

    return CrashTwapInputCoverage(symbol=symbol, status=status,
        last_completed_candle_date=source.last_valid_dates.get(symbol),
        explanation=explanation[:500])


def _live_unavailable(parameter, cutoff: date, reason_code: str, reason: str,
                      coverage, latest: date | None = None):
    from core.output_contracts import CrashTwapLiveEvaluationResult

    return CrashTwapLiveEvaluationResult(
        parameter=parameter, benchmark_symbol=parameter.benchmark_symbol,
        latest_completed_candle_date=latest,
        target_open_date=cutoff + timedelta(days=1),
        state="UNAVAILABLE", reason_code=reason_code, reason=reason[:500],
        coverage=coverage, events=[],
    )


def _live_first_bad_day(frame: pd.DataFrame, start: date, end: date) -> date | None:
    for when in pd.date_range(start, end, freq="D"):
        row = frame.loc[when]
        if not _live_valid_bar(row):
            return when.date()
    return None


def _live_dependencies(parameter, shortlist, source: CrashTwapLiveInput,
                       cutoff: date, data_dir: Path):
    """Reuse producer event, ranking, eligibility and first-crossing calculations."""
    config = _live_parameter_config(parameter, shortlist, cutoff, data_dir)
    clean = {symbol: _live_clean_frame(source.frames[symbol])
             for symbol in (parameter.benchmark_symbol, *parameter.altcoins)}
    events = find_crash_events(config, clean, verbose=False)
    if events.empty:
        return config, events, {}, pd.DataFrame(columns=BREADTH_SIGNAL_COLUMNS), {}, {}, {}
    universe, eligible, _ = build_eligible_universe(events, clean, config)
    _, signals, candidates, _ = build_retest_breadth(
        events, eligible, clean, config, include_timeline=False)
    statuses = {symbol: "ineligible" for symbol in parameter.altcoins}
    explanations = {symbol: "Not required by this parameter."
                    for symbol in parameter.altcoins}
    event_uncertain: dict[str, bool] = {}
    for _, event in events.iterrows():
        event_key = str(event["crash_event_id"])
        trigger = date.fromisoformat(str(event["crash_trigger_date"]))
        crash_start = trigger - timedelta(days=parameter.crash_window_days)
        uncertain = False
        ranks = rank_crash_day_quote_volumes(
            pd.Timestamp(trigger), list(parameter.altcoins), clean,
            benchmark_symbol=parameter.benchmark_symbol,
            exclude_symbols=set(parameter.exclude_symbols),
        )
        for symbol in parameter.altcoins:
            if symbol in source.errors:
                statuses[symbol] = source.errors[symbol][0]
                explanations[symbol] = source.errors[symbol][1]
                uncertain = True
                continue
            frame = source.frames[symbol]
            first = source.first_dates[symbol]
            volume = frame.at[pd.Timestamp(trigger), "volume"]
            if symbol not in ranks:
                if first is None or (first <= trigger and not is_finite_nonnegative(volume)):
                    statuses[symbol] = "missing"
                    explanations[symbol] = f"Trigger-day volume unavailable: {trigger}."
                    uncertain = True
                elif first <= trigger and is_finite_positive(volume):
                    statuses[symbol] = "missing"
                    explanations[symbol] = f"Invalid trigger-day OHLCV: {trigger}."
                    uncertain = True
                continue
            if ranks[symbol][0] > parameter.crash_day_volume_top_n:
                continue
            if first is None:
                statuses[symbol] = "missing"
                explanations[symbol] = "No candle history for ranked symbol."
                uncertain = True
                continue
            if first > crash_start:
                # A listing after the required window start is provably ineligible.
                continue
            bad = _live_first_bad_day(frame, crash_start, trigger)
            if bad is not None:
                statuses[symbol] = "missing"
                explanations[symbol] = f"Missing/invalid crash-window OHLCV: {bad}."
                uncertain = True
                continue
            if symbol not in eligible.get(event_key, {}):
                continue
            if statuses[symbol] not in {"missing", "failed"}:
                statuses[symbol] = "complete"
                explanations[symbol] = "Ranking, eligibility and retest history complete."
            retest_end = min(trigger + timedelta(days=parameter.retest_window_days), cutoff)
            found = first_retest_date(clean[symbol],
                float(eligible[event_key][symbol]["alt_crash_low"]), parameter.retest_tolerance,
                pd.Timestamp(trigger + timedelta(days=1)), pd.Timestamp(retest_end), is_spike=config.is_spike)
            required_end = min(found.date(), retest_end) if found is not None else retest_end
            bad = _live_first_bad_day(frame, trigger + timedelta(days=1), required_end)
            if bad is not None:
                statuses[symbol] = "missing"
                explanations[symbol] = f"Missing/invalid retest low: {bad}."
                uncertain = True
        event_uncertain[event_key] = uncertain
    return config, events, eligible, signals, candidates, statuses, (explanations, event_uncertain)


def _live_result(parameter, shortlist, source: CrashTwapLiveInput,
                 cutoff: date, data_dir: Path, dependency):
    from core.output_contracts import (
        CrashTwapCandidateEvidence, CrashTwapEventEvidence,
        CrashTwapLiveEvaluationResult, CrashTwapObservedSlice,
    )
    config, events, eligible, signals, signal_candidates, statuses, extra = dependency
    cached_explanations, cached_uncertainty = extra if extra else ({}, {})
    statuses = dict(statuses)
    explanations = dict(cached_explanations)
    event_uncertain = dict(cached_uncertainty)
    benchmark = parameter.benchmark_symbol
    target = cutoff + timedelta(days=1)
    coverage = [_live_coverage(benchmark, "complete", source,
                              "Benchmark history complete through UTC cutoff.")]
    if events.empty:
        return CrashTwapLiveEvaluationResult(
            parameter=parameter, benchmark_symbol=benchmark,
            latest_completed_candle_date=cutoff, target_open_date=target,
            state="NO BUY", reason_code="not_triggered",
            reason="No crash event selected in replay period.",
            coverage=coverage, events=[])
    signal_by_event = {row["crash_event_id"]: row for _, row in signals.iterrows()}
    evidence = []
    for _, event in events.iterrows():
        key = str(event["crash_event_id"])
        stable_event = shared_event_id(event, config)
        trigger = date.fromisoformat(str(event["crash_trigger_date"]))
        members = eligible.get(key, {})
        denominator = len(members)
        retest_end = min(trigger + timedelta(days=parameter.retest_window_days), cutoff)
        retests = {}
        for symbol, info in members.items():
            found = first_retest_date(_live_clean_frame(source.frames[symbol]),
                float(info["alt_crash_low"]), parameter.retest_tolerance,
                pd.Timestamp(trigger + timedelta(days=1)), pd.Timestamp(retest_end))
            if found is not None:
                retests[symbol] = found.date()
        signal = signal_by_event.get(key)
        signal_date = date.fromisoformat(str(signal["signal_date"])) if signal is not None else None
        candidate_items = []
        if signal is not None:
            for symbol, first_retest in sorted(signal_candidates.get(str(signal["signal_id"]), {}).items()):
                activated = max(signal_date, first_retest.date())
                first_slice = activated + timedelta(days=parameter.open_entry_delay_days)
                slices = [first_slice + timedelta(days=offset)
                          for offset in range(parameter.open_entry_split_days)]
                observed = []
                missing_day = None
                for day in slices:
                    if day > cutoff:
                        continue
                    bar = source.frames[symbol].loc[pd.Timestamp(day)]
                    if _live_valid_bar(bar):
                        observed.append(CrashTwapObservedSlice(open_date=day,
                                                               open_price=float(bar["open"])))
                    else:
                        missing_day = day
                if missing_day is not None:
                    stage, candidate_coverage = "missing_slice", "unavailable"
                    statuses[symbol] = "missing"
                    explanations[symbol] = f"Missing/invalid scheduled open: {missing_day}."
                    event_uncertain[key] = True
                elif not observed:
                    stage, candidate_coverage = "scheduled", "partial"
                elif len(observed) == len(slices):
                    stage, candidate_coverage = "entry_complete", "complete"
                else:
                    stage, candidate_coverage = "entry_in_progress", "partial"
                candidate_items.append(CrashTwapCandidateEvidence(
                    event_id=stable_event, altcoin_symbol=symbol,
                    first_retest_date=first_retest.date(), activation_date=activated,
                    scheduled_slices=slices, observed_slices=observed,
                    target_open_date=target if target in slices else None,
                    expected_exit_date=slices[-1] + timedelta(days=parameter.forward_window_days),
                    stage=stage, coverage=candidate_coverage,
                    new_candidate_activation=activated == cutoff,
                    explanation=(f"Entry slices observed: {len(observed)}/{len(slices)}."
                                 if missing_day is None else explanations[symbol]),
                ))
        uncertain = event_uncertain.get(key, False)
        event_coverage = "unavailable" if uncertain else (
            "partial" if cutoff < trigger + timedelta(days=parameter.retest_window_days) else "complete")
        stage = "unavailable" if uncertain else (
            "breadth_signaled" if signal_date is not None else
            "retest_pending" if event_coverage == "partial" else "observation_complete")
        evidence.append(CrashTwapEventEvidence(
            event_id=stable_event, benchmark_symbol=benchmark,
            crash_trigger_date=trigger, signal_date=signal_date,
            denominator_count=denominator, retested_count=len(retests),
            observed_breadth=len(retests) / denominator if denominator else None,
            stage=stage, coverage=event_coverage,
            new_breadth_signal=signal_date == cutoff,
            explanation=("Required data unavailable; counts are provisional."
                         if uncertain else "Fixed eligible count; first retests through cutoff."),
            candidates=candidate_items,
        ))
    coverage.extend(_live_coverage(symbol, statuses[symbol], source, explanations[symbol])
                    for symbol in parameter.altcoins)
    unavailable = any(item.status in {"missing", "failed", "stale"} for item in coverage)
    unavailable |= any(item.coverage == "unavailable" for item in evidence)
    active = any(candidate.target_open_date == target
                 for event in evidence for candidate in event.candidates)
    state = "UNAVAILABLE" if unavailable else "BUY" if active else "NO BUY"
    code = "missing_input" if unavailable else "triggered" if active else "not_triggered"
    reason = ("Required benchmark, ranking, retest or entry-open data unavailable."
              if unavailable else "Entry slice scheduled for next UTC open."
              if active else "No entry slice scheduled for next UTC open.")
    return CrashTwapLiveEvaluationResult(
        parameter=parameter, benchmark_symbol=benchmark,
        latest_completed_candle_date=cutoff, target_open_date=target,
        state=state, reason_code=code, reason=reason,
        coverage=coverage, events=evidence,
    )


def evaluate_crash_twap_live_shortlist(shortlist, *, data_dir: Path = DEFAULT_DATA_DIR,
                                       request_id: str | None = None,
                                       clock=None):
    """Evaluate only the published identities as of one completed UTC day."""
    from core.output_contracts import (
        CrashTwapInputCoverage, CrashTwapLiveEvaluationRequest, CrashTwapLiveEvaluationSnapshot,
        CrashTwapPublishedShortlist, latest_completed_utc_daily_candle,
    )

    shortlist = (CrashTwapPublishedShortlist.model_validate_json(shortlist.model_dump_json())
                 if isinstance(shortlist, CrashTwapPublishedShortlist)
                 else CrashTwapPublishedShortlist.model_validate(shortlist))
    now = clock or (lambda: datetime.now(timezone.utc))
    requested_at = now()
    cutoff = latest_completed_utc_daily_candle(requested_at)
    if shortlist.replay_start_date > cutoff:
        raise CrashTwapLiveError(
            f"published replay start {shortlist.replay_start_date} follows completed UTC cutoff {cutoff}")
    request = CrashTwapLiveEvaluationRequest(
        request_id=request_id if request_id is not None else f"crash-twap-live-{uuid4().hex}",
        app_id="crash-twap",
        shortlist_version=shortlist.shortlist_version, requested_at=requested_at)
    result_map = {}
    source = None
    try:
        source = load_crash_twap_live_input(shortlist, Path(data_dir), cutoff)
    except (FileNotFoundError, CandleStoreError, duckdb.Error, OSError, ValueError) as exc:
        missing = isinstance(exc, FileNotFoundError)
        for parameter in shortlist.parameters:
            coverage = [CrashTwapInputCoverage(
                symbol=parameter.benchmark_symbol,
                status="missing" if missing else "failed",
                explanation=f"Cannot open daily candle store: {exc}"[:500])]
            result_map[parameter.parameter_id] = _live_unavailable(
                parameter, cutoff, "missing_input" if missing else "evaluation_error",
                f"Cannot open daily candle store: {exc}", coverage)
    else:
        cache = {}
        for parameter in shortlist.parameters:
            benchmark = parameter.benchmark_symbol
            last = source.last_valid_dates[benchmark]
            if benchmark in source.errors:
                kind, detail = source.errors[benchmark]
                result_map[parameter.parameter_id] = _live_unavailable(
                    parameter, cutoff, "missing_input" if kind == "missing" else "evaluation_error",
                    detail, [_live_coverage(benchmark, kind, source, detail)], last)
                continue
            if last is None:
                result_map[parameter.parameter_id] = _live_unavailable(
                    parameter, cutoff, "missing_input", "No valid completed benchmark candles.",
                    [_live_coverage(benchmark, "missing", source,
                                    "No valid completed benchmark candles.")])
                continue
            if last < cutoff:
                result_map[parameter.parameter_id] = _live_unavailable(
                    parameter, cutoff, "stale_input", f"Last valid benchmark candle: {last}; need {cutoff} UTC.",
                    [_live_coverage(benchmark, "stale", source,
                                    f"Last valid benchmark candle: {last}; need {cutoff} UTC.")], last)
                continue
            warmup_start = shortlist.replay_start_date - timedelta(days=parameter.crash_window_days)
            bad = _live_first_bad_day(source.frames[benchmark], warmup_start, cutoff)
            if bad is not None:
                result_map[parameter.parameter_id] = _live_unavailable(
                    parameter, cutoff, "missing_input", f"Missing/invalid benchmark candle: {bad}.",
                    [_live_coverage(benchmark, "missing", source,
                                    f"Missing/invalid benchmark candle: {bad}.")], cutoff)
                continue
            key = (shortlist.replay_start_date, cutoff, source.fingerprint_sha256,
                   parameter.model_dump_json(exclude={"parameter_id", "forward_window_days"}))
            try:
                if key not in cache:
                    cache[key] = _live_dependencies(parameter, shortlist, source, cutoff, Path(data_dir))
                result_map[parameter.parameter_id] = _live_result(
                    parameter, shortlist, source, cutoff, Path(data_dir), cache[key])
            except Exception as exc:
                result_map[parameter.parameter_id] = _live_unavailable(
                    parameter, cutoff, "evaluation_error",
                    f"Parameter {parameter.parameter_id} evaluation failed: {exc}",
                    [_live_coverage(benchmark, "complete", source,
                                    "Completed benchmark history available.")], cutoff)
    calculated_at = now()
    if latest_completed_utc_daily_candle(calculated_at) != cutoff:
        raise CrashTwapLiveCutoffChanged("UTC completed-day cutoff changed during evaluation; retry without replacing output")
    results = [result_map[item.parameter_id] for item in shortlist.parameters]
    errors = sum(item.reason_code == "evaluation_error" for item in results)
    completion = "failed" if errors == len(results) else "partial" if errors else "complete"
    return CrashTwapLiveEvaluationSnapshot(
        run_id=f"crash-twap-run-{uuid4().hex}", request=request, shortlist=shortlist,
        methodology_version=METHODOLOGY_VERSION, calculated_at=calculated_at,
        cutoff_date=cutoff, input_fingerprint_sha256=source.fingerprint_sha256 if source else None,
        completion_status=completion, results=results,
    )


def write_crash_twap_live_snapshot(snapshot, output_path: Path, *, clock=None,
                                   shortlist_path: Path | None = None,
                                   data_dir: Path | None = None) -> Path:
    """Validate and write one standalone snapshot JSON."""
    from core.output_contracts import (
        CrashTwapLiveEvaluationSnapshot, latest_completed_utc_daily_candle,
    )
    destination = output_path.expanduser().resolve()
    if destination.suffix.lower() != ".json" or destination.name.lower() == "active.json":
        raise CrashTwapLiveError("live output must be a JSON snapshot, not active.json")
    if shortlist_path is not None and destination == shortlist_path.expanduser().resolve():
        raise CrashTwapLiveError("live output cannot replace the immutable shortlist")
    if data_dir is not None and destination == db_path_for_interval(SOURCE_TIMEFRAME, data_dir=data_dir).resolve():
        raise CrashTwapLiveError("live output cannot replace the candle database")
    validated = CrashTwapLiveEvaluationSnapshot.model_validate_json(snapshot.model_dump_json())
    serialized = validated.model_dump_json(indent=2) + "\n"
    if len(serialized.encode("utf-8")) > 128 * 1024 * 1024:
        raise CrashTwapLiveError("live snapshot exceeds the 128 MiB output limit; no evidence was truncated")
    destination.parent.mkdir(parents=True, exist_ok=True)
    now = clock or (lambda: datetime.now(timezone.utc))
    if latest_completed_utc_daily_candle(now()) != validated.cutoff_date:
        raise CrashTwapLiveCutoffChanged("UTC completed-day cutoff changed before writing; prior output was preserved")
    with destination.open("w", encoding="utf-8", newline="\n") as output:
        output.write(serialized)
    return destination


def build_crash_twap_live_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog=f"{Path(__file__).name} live",
        description="Evaluate one immutable Crash TWAP shortlist using completed local 1d candles.")
    parser.add_argument("--shortlist", required=True, type=Path,
                        help="Immutable shortlist version JSON; active.json is not accepted.")
    parser.add_argument("--output", required=True, type=Path,
                        help="Destination for the live snapshot JSON.")
    parser.add_argument("--data-dir", type=Path, default=DEFAULT_DATA_DIR,
                        help="Existing completed 1d candle store root.")
    parser.add_argument("--request-id", default=None)
    return parser


def run_crash_twap_live_cli(argv: list[str]) -> int:
    parser = build_crash_twap_live_parser()
    args = parser.parse_args(argv)
    shortlist_path = args.shortlist.expanduser().resolve()
    output_path = args.output.expanduser().resolve()
    data_dir = args.data_dir.expanduser().resolve()
    if output_path.suffix.lower() != ".json":
        parser.error("--output must use a .json extension")
    if output_path in {shortlist_path, db_path_for_interval(SOURCE_TIMEFRAME, data_dir=data_dir).resolve()}:
        parser.error("--output cannot replace the shortlist manifest or candle database")
    if output_path.name.lower() == "active.json":
        parser.error("--output cannot replace active.json")
    try:
        shortlist = load_crash_twap_live_shortlist(shortlist_path)
        snapshot = evaluate_crash_twap_live_shortlist(shortlist, data_dir=data_dir,
                                                       request_id=args.request_id)
        destination = write_crash_twap_live_snapshot(snapshot, output_path,
            shortlist_path=shortlist_path, data_dir=data_dir)
    except KeyboardInterrupt:
        print("Interrupted while producing live output.", file=sys.stderr)
        return 130
    except Exception as exc:
        detail = str(exc)
        if len(detail) > 1600:
            detail = detail[:1600] + "... [truncated]"
        print(f"ERROR: {detail}", file=sys.stderr)
        return 1
    print("\nCRASH TWAP LIVE EVALUATION COMPLETE")
    print(f"Shortlist version:      {shortlist.shortlist_version}")
    print(f"Completed UTC day:      {snapshot.cutoff_date}")
    print(f"Evaluated parameters:   {len(snapshot.results):,}")
    print(f"BUY parameters:         {snapshot.triggered_parameter_count:,}")
    print(f"Indicated altcoins:     {snapshot.triggered_market_count:,}")
    print(f"Unavailable parameters: {sum(item.state == 'UNAVAILABLE' for item in snapshot.results):,}")
    print(f"Completion:             {snapshot.completion_status}")
    print(f"Snapshot:               {destination}")
    return 0


def main(argv: list[str] | None = None, *, config_type: type[StudyConfig] = StudyConfig) -> int:
    configure_output_encoding()
    argv = sys.argv[1:] if argv is None else argv
    if argv and argv[0] == "live" and not config_type.is_spike:
        return run_crash_twap_live_cli(argv[1:])
    parser = build_parser(config_type)
    args = parser.parse_args(argv)

    try:
        if args.workers < 1:
            raise ValueError("--workers must be at least 1")
        if args.duckdb_worker_threads is not None and args.duckdb_worker_threads < 1:
            raise ValueError("--duckdb-worker-threads must be at least 1")
        if not args.single_config:
            sweep = load_sweep_config(args, config_type)
            print(f"Requested grid: {sweep.scalar_count:,} scalar configurations; {sweep.combination_count:,} tolerance/breadth/horizon combinations")
            output_path = run_sweep(
                sys.modules[__name__], sweep, workers=args.workers,
                duckdb_worker_threads=args.duckdb_worker_threads,
            )
            print_top_sweep_parameters(output_path)
            return 0 if output_path == sweep.artifact_path.expanduser().resolve() else 1
        if any(getattr(args, name + "_grid") is not None for name in SWEEP_GRID_DEFAULTS):
            raise ValueError("--single-config cannot be combined with grid overrides")
        config = load_config(args, config_type=config_type)
        (
            crash_events_df,
            eligible_universe_df,
            timeline_df,
            signals_df,
            entries_df,
            trade_returns_df,
            summary_df,
            skips_df,
        ) = run_study(config)
        paths = write_outputs(
            crash_events_df,
            eligible_universe_df,
            timeline_df,
            signals_df,
            entries_df,
            trade_returns_df,
            summary_df,
            skips_df,
            config,
        )
        run_sanity_checks(crash_events_df, eligible_universe_df, timeline_df, signals_df, entries_df, config)
        if MIN_CLOSED_TRADES > 0:
            if not paths:
                print(f"No parameter sets have at least {MIN_CLOSED_TRADES} closed trades; results discarded.")
                return 0
            (crash_events_df, eligible_universe_df, timeline_df, signals_df, entries_df,
             trade_returns_df, summary_df, skips_df), _ = filter_single_results((
                crash_events_df, eligible_universe_df, timeline_df, signals_df, entries_df,
                trade_returns_df, summary_df, skips_df,
            ))
        print_top_single_config_parameters(
            config, crash_events_df, eligible_universe_df, signals_df, entries_df,
            trade_returns_df, summary_df,
        )
    except KeyboardInterrupt:
        print("Interrupted: sweep output was not published as successful.", file=sys.stderr)
        return 130
    except Exception as error:
        print(f"ERROR: {error}", file=sys.stderr)
        return 1

    print("\nDone")
    print(f"{config.event_name.title()} events: {len(crash_events_df):,}")
    print(f"Eligible universe rows: {len(eligible_universe_df):,}")
    print(f"Breadth signals: {len(signals_df):,}")
    print(f"Split open entry candidates: {len(entries_df):,}")
    print(f"Trade return rows: {len(trade_returns_df):,}")
    print(f"Skip-log rows: {len(skips_df):,}")
    print_results_summary(signals_df, entries_df, trade_returns_df, summary_df, config)
    print_output_paths(paths, event_name=config.event_name)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
