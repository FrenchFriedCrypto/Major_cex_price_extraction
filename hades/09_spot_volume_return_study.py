#!/usr/bin/env python3
"""Causal, read-only study of unusually high spot quote turnover and returns.

The local source is 5-minute OHLCV. A true 1-minute test is UNAVAILABLE;
5/15/30/60 are literal minutes, never bar counts. Same-bar results describe a
5-minute association. No prices or volumes are interpolated or forward-filled.

Dates are optional: by default use the earliest through latest completed candle
across the selected symbols in the chosen spot store, with one shared split.
The initial lookback still must be complete before a signal becomes eligible.

Example (no-argument default: all symbols, all available history):
    python "regime research/spot_volume_return_study.py"

Use --symbol BTCUSDT to limit the universe; --workers 4 requests four parallel
symbol processes. Automatic workers use up to two CPUs to limit memory use;
--workers 1 is serial. More workers require more RAM and disk throughput.

Detailed signal/outcome audit files are disabled by default. Use
--save-audits true to save both, or --save-audits false to skip them.
Summary tables, charts, the report and manifest are always saved.
The terminal also ranks individual high-volume forward-return sets by signed
mean return, with median return and the study's existing sample requirements.

Example (optional UTC dates, end exclusive):
    python "regime research/spot_volume_return_study.py" --symbols BTCUSDT ETHUSDT \
        --start 2025-01-01 --end 2025-04-01 --seed 1729 \
        --output-dir "regime research/output/spot_volume_smoke"

Dependencies: repository requirements (numpy, pandas, duckdb, matplotlib).
Only this script's output directory is written; lib_candle opens data read-only.
"""

from __future__ import annotations

import argparse
import gzip
import hashlib
import json
import math
import os
import shutil
import sys
import tempfile
import time
from collections import deque
from concurrent.futures import ProcessPoolExecutor
from contextlib import contextmanager
from dataclasses import asdict, dataclass
from functools import lru_cache
from multiprocessing import get_context
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[2]
for import_root in (ROOT, Path(__file__).resolve().parent):
    if str(import_root) not in sys.path:
        sys.path.insert(0, str(import_root))
from lib_candle import (  # noqa: E402
    db_path_for_interval, list_symbols, load_raw_candles, open_database_for_read,
)
from core.parameter_preview import print_top_individual_sets  # noqa: E402

BAR = pd.Timedelta(5, unit="min")
VALUE_COLUMNS = ["Open", "High", "Low", "Close", "Volume"]
SPLITS = ("development", "held_out")
CANDLE_BATCH_SIZE = 2  # Full 5m histories can be large; never load the whole universe at once.


def utc(value: Any) -> pd.Timestamp:
    value = pd.Timestamp(value)
    return value.tz_localize("UTC") if value.tzinfo is None else value.tz_convert("UTC")


def percentile_to_quantile(percentile: float) -> float:
    if not math.isfinite(percentile) or not 0 < percentile < 100:
        raise ValueError("percentile must be in (0, 100); use 99.5 for top 0.5%")
    return percentile / 100.0


def resolve_study_dates(data_dir: Path, symbols: list[str] | None,
                        start: str | None, end: str | None,
                        as_of: pd.Timestamp) -> tuple[pd.Timestamp, pd.Timestamp]:
    """Infer omitted signal-time bounds from selected history, without loading it.

    Signals arrive one bar after candle open. The exclusive upper bound needs
    one further bar so the last completed signal is included. For multiple
    symbols use the union of their histories, preserving a shared calendar split.
    Explicit bounds remain unchanged; incomplete candles cannot extend defaults.
    """
    if start is not None and end is not None:
        return utc(start), utc(end)
    first_times, last_times = [], []
    with open_database_for_read("5m", data_dir=data_dir) as con:
        con.execute("BEGIN TRANSACTION")
        available = list_symbols("5m", data_dir=data_dir, connection=con)
        selected = available if symbols is None else sorted(set(symbols))
        missing = sorted(set(selected) - set(available))
        if missing:
            raise ValueError(f"Symbols absent from local spot 5m store: {', '.join(missing)}")
        # One aggregate scan for both explicit subsets and the default universe.
        bounds = [con.execute(
            "SELECT min(open_time), max(open_time) FROM candles "
            "WHERE open_time < ? AND symbol IN (SELECT unnest(?::VARCHAR[]))",
            [as_of.floor("5min").tz_localize(None).to_pydatetime(), selected],
        ).fetchone()]
        for first, last in bounds:
            if first is not None and last is not None:
                first_times.append(utc(first))
                last_times.append(utc(last))
        con.execute("COMMIT")
    if not first_times:
        raise ValueError("No completed 5-minute history is available for the selected symbols as of this time")
    resolved_start = utc(start) if start is not None else min(first_times).floor("5min") + BAR
    resolved_end = utc(end) if end is not None else max(last_times).floor("5min") + 2 * BAR
    return resolved_start, resolved_end


@dataclass(frozen=True)
class Config:
    start: pd.Timestamp
    end: pd.Timestamp
    lookback_days: float = 30
    quantile: float = 0.995
    horizons: tuple[int, ...] = (1, 5, 15, 30, 60)
    volatility_minutes: int = 60
    block_days: int = 1
    bootstrap_reps: int = 1000
    seed: int = 1729
    min_group: int = 20
    min_blocks: int = 10
    min_event_blocks: int = 5
    min_stratum_baseline: int = 5
    material_bps: float = 1.0
    save_audits: bool = False

    @property
    def split(self) -> pd.Timestamp:
        return (self.start + (self.end - self.start) * 0.7).floor("5min")

    @property
    def lookback_duration(self) -> pd.Timedelta:
        # Preserve the existing float-to-nanosecond truncation at rolling-window boundaries.
        return pd.Timedelta(int(self.lookback_days * 24 * 3600 * 1_000_000_000), unit="ns")

    @property
    def reference_bars(self) -> int:
        return round(self.lookback_duration / BAR)

    @property
    def load_start(self) -> pd.Timestamp:
        warmup = max(self.lookback_duration, pd.Timedelta(self.volatility_minutes + 5, unit="min"))
        return self.start - BAR - warmup

    def validate(self) -> None:
        if self.start != self.start.floor("5min") or self.end != self.end.floor("5min"):
            raise ValueError("start and end must be on the UTC 5-minute grid")
        if not self.start < self.split < self.end:
            raise ValueError("dates must allow a nonempty 70/30 calendar split")
        if not math.isfinite(self.lookback_days) or self.lookback_days <= 0:
            raise ValueError("lookback-days must be positive")
        if self.reference_bars < 1 or not math.isclose(self.lookback_duration / BAR,
                            self.reference_bars, abs_tol=1e-8):
            raise ValueError("lookback-days must represent a whole number of 5-minute bars")
        if not 0 < self.quantile < 1:
            raise ValueError("quantile must be in (0, 1); use .995 for top 0.5%")
        if not self.horizons or any(h <= 0 for h in self.horizons):
            raise ValueError("horizons must be positive integer minutes")
        if self.volatility_minutes < 10 or self.volatility_minutes % 5:
            raise ValueError("volatility-minutes must be a multiple of 5, at least 10")
        if self.block_days < 1 or self.bootstrap_reps < 100 or self.seed < 0:
            raise ValueError("block-days >= 1, bootstrap-reps >= 100, seed >= 0 required")
        if min(self.min_group, self.min_blocks, self.min_event_blocks,
               self.min_stratum_baseline) < 2:
            raise ValueError("minimum counts must be at least 2")
        if not math.isfinite(self.material_bps) or self.material_bps < 0:
            raise ValueError("material-bps must be finite and nonnegative")


def clean_candles(raw: pd.DataFrame, start: pd.Timestamp, end: pd.Timestamp,
                  as_of: pd.Timestamp) -> tuple[pd.DataFrame, dict]:
    """Quarantine all duplicate timestamps, bad rows and uncompleted bars.

    Stored close timestamps are second-truncated (open + 299 seconds). Signal
    timestamps use open + 300 seconds, the first instant the bar is complete.
    Explicit NaN grid entries preserve gaps for rolling and forward coverage.
    """
    frame = raw.copy()
    opened = pd.to_datetime(frame["Open time"], utc=True, errors="coerce")
    closed = pd.to_datetime(frame["Close time"], utc=True, errors="coerce")
    values = frame[VALUE_COLUMNS].apply(pd.to_numeric, errors="coerce")
    duplicate = opened.duplicated(keep=False) & opened.notna()
    aligned = opened.notna() & opened.eq(opened.dt.floor("5min"))
    inside = opened.ge(start) & opened.lt(end)
    bad_close = closed.ne(opened + BAR - pd.Timedelta(1, unit="s")) | closed.isna()
    finite = pd.Series(np.isfinite(values.to_numpy()).all(axis=1), index=frame.index)
    prices = values[["Open", "High", "Low", "Close"]]
    valid_values = (finite & prices.gt(0).all(axis=1) & values.Volume.ge(0)
                    & values.High.ge(prices.max(axis=1))
                    & values.Low.le(prices.min(axis=1)))
    incomplete = opened.add(BAR).gt(as_of)
    valid = aligned & inside & ~duplicate & ~bad_close & valid_values & ~incomplete
    grid = pd.date_range(start, end, freq="5min", inclusive="left")
    present = pd.DatetimeIndex(opened[aligned & inside].drop_duplicates())
    quality = {
        "loaded_rows": len(raw), "expected_5m_slots": len(grid),
        "duplicate_rows": int(duplicate.sum()),
        "duplicate_timestamps": int(opened[duplicate].nunique()),
        "invalid_open_times": int((~aligned).sum()),
        "invalid_close_times": int(bad_close.sum()),
        "invalid_values": int((~valid_values).sum()),
        "incomplete_candles": int(incomplete.sum()),
        "outside_load_window": int((~inside).sum()),
        "missing_5m_slots": len(grid.difference(present)),
        "missing_minute_coverage": 5 * len(grid.difference(present)),
        "minute_resolution_available": False,
        "valid_rows": int(valid.sum()),
        "counts_may_overlap": True,
    }
    good = values.loc[valid].copy()
    good.index = pd.DatetimeIndex(opened[valid], name="bar_open_utc")
    good = good.reindex(grid.rename("bar_open_utc"))
    quality["unusable_5m_slots"] = int(good.Close.isna().sum())
    quality["raw_frame_sha256"] = hashlib.sha256(
        pd.util.hash_pandas_object(raw, index=False).values.tobytes()).hexdigest()
    return good, quality


def build_signals(candles: pd.DataFrame, cfg: Config) -> pd.DataFrame:
    result = candles.copy()
    prior = candles.Volume.rolling(cfg.lookback_duration, closed="left", min_periods=cfg.reference_bars)
    result["threshold"] = prior.quantile(cfg.quantile, interpolation="linear")
    result["reference_count"] = candles.Volume.rolling(
        cfg.lookback_duration, closed="left", min_periods=0).count()
    result["signal_utc"] = result.index + BAR
    result["valid_candle"] = candles[VALUE_COLUMNS].notna().all(axis=1)
    result["eligible_signal"] = result.valid_candle & result.threshold.notna()
    result["high_volume"] = result.eligible_signal & result.Volume.gt(result.threshold)
    # Previous close-to-close log returns only: the signal bar is excluded.
    log_return = np.log(candles.Close / candles.Close.shift(1))
    result["prior_volatility_bps"] = log_return.shift(1).rolling(
        cfg.volatility_minutes // 5, min_periods=cfg.volatility_minutes // 5).std() * 1e4
    result["utc_hour"] = result.signal_utc.dt.hour
    return result


def nonoverlap_flags(signals: pd.DataFrame, horizon: int) -> pd.Series:
    """Select first event before inspecting ANY future outcome or split filter."""
    flags = pd.Series(False, index=signals.index)
    next_allowed = None
    for bar_open, row in signals.loc[signals.high_volume, ["signal_utc"]].iterrows():
        time = row.signal_utc
        if next_allowed is None or time >= next_allowed:
            flags.loc[bar_open] = True
            next_allowed = time + pd.Timedelta(max(5, horizon), unit="min")
    return flags


def make_outcomes(signals: pd.DataFrame, cfg: Config, horizon: int) -> pd.DataFrame:
    """h=0 is same-bar association; h>0 starts at the completed signal close."""
    scope = signals.signal_utc.ge(cfg.start) & signals.signal_utc.lt(cfg.end)
    columns = ["signal_utc", "high_volume", "eligible_signal", "threshold", "Volume",
               "Close", "prior_volatility_bps", "utc_hour"]
    out = signals.loc[scope & signals.eligible_signal, columns].copy()
    out["outcome_utc"] = out.signal_utc + pd.Timedelta(horizon, unit="min")
    out["split"] = np.where(out.signal_utc < cfg.split, "development", "held_out")
    out["nonoverlap_selected"] = nonoverlap_flags(signals.loc[scope], horizon).reindex(out.index)
    out["horizon_minutes"] = horizon
    out["test_role"] = "descriptive" if horizon == 0 else ("primary" if horizon == 1 else "exploratory")
    out["reason"] = "eligible"
    if horizon % 5:
        out["return_bps"] = np.nan
        out["reason"] = "unavailable_at_5m_resolution"
    elif horizon == 0:
        out["return_bps"] = (signals.Close / signals.Open - 1).reindex(out.index) * 1e4
    else:
        steps = horizon // 5
        # Every intervening bar must exist and be valid, including the endpoint.
        coverage = signals.valid_candle.rolling(steps + 1, min_periods=steps + 1).sum().shift(-steps)
        ret = (signals.Close.shift(-steps) / signals.Close - 1) * 1e4
        out["return_bps"] = ret.reindex(out.index)
        complete = coverage.reindex(out.index).eq(steps + 1)
        out.loc[~complete, "reason"] = "missing_or_invalid_forward_coverage"
    crosses = ((out.split.eq("development") & out.outcome_utc.ge(cfg.split))
               | out.outcome_utc.ge(cfg.end))
    if horizon % 5 == 0:
        out.loc[crosses, "reason"] = "purged_split_or_study_boundary"
    out.loc[out.reason.ne("eligible"), "return_bps"] = np.nan
    nonfinite = out.reason.eq("eligible") & ~np.isfinite(out.return_bps)
    out.loc[nonfinite, "reason"] = "nonfinite_return"
    out.loc[nonfinite, "return_bps"] = np.nan
    out["absolute_return_bps"] = out.return_bps.abs()
    return out


def group_stats(values: pd.Series, cutoff: float, event_frequency: float) -> dict:
    values = values.dropna()
    absolute = values.abs()
    result = {
        "n": len(values), "event_frequency_pct": event_frequency,
        "mean_signed_bps": values.mean(), "median_signed_bps": values.median(),
        "positive_probability_pct": 100 * values.gt(0).mean() if len(values) else np.nan,
        "mean_absolute_bps": absolute.mean(), "median_absolute_bps": absolute.median(),
        "min_signed_bps": values.min(), "max_signed_bps": values.max(),
        "min_absolute_bps": absolute.min(), "max_absolute_bps": absolute.max(),
        "std_signed_bps": values.std(ddof=1), "extreme_cutoff_bps": cutoff,
    }
    for q in (1, 5, 50, 95, 99):
        result[f"signed_p{q:02d}_bps"] = values.quantile(q / 100, interpolation="linear")
    for q in (50, 90, 95, 99):
        result[f"absolute_p{q:02d}_bps"] = absolute.quantile(q / 100, interpolation="linear")
    for name, mask in (("extreme", absolute.gt(cutoff)),
                       ("extreme_positive", values.gt(cutoff)),
                       ("extreme_negative", values.lt(-cutoff))):
        result[f"{name}_probability_pct"] = 100 * mask.mean() if len(values) and np.isfinite(cutoff) else np.nan
    return result


def fit_extreme_cutoff(outcomes: pd.DataFrame, cfg: Config) -> tuple[float, int]:
    baseline = outcomes.loc[outcomes.split.eq("development") & ~outcomes.high_volume,
                            "absolute_return_bps"].dropna()
    cutoff = baseline.quantile(.95, interpolation="linear") if len(baseline) >= cfg.min_group else np.nan
    return cutoff, len(baseline)


def ratio(a: float, b: float) -> float:
    return a / b if np.isfinite(b) and b > 0 else np.nan


def comparison(high: dict, baseline: dict) -> dict:
    result = {"high_n": high["n"], "baseline_n": baseline["n"],
              "event_frequency_pct": high["event_frequency_pct"]}
    for name in high:
        if name.endswith("_bps") and name != "extreme_cutoff_bps":
            result[f"{name}_difference"] = high[name] - baseline[name]
        elif name.endswith("_probability_pct"):
            result[name.replace("_pct", "_difference_pp")] = high[name] - baseline[name]
    result["mean_absolute_ratio"] = ratio(high["mean_absolute_bps"], baseline["mean_absolute_bps"])
    for name in ("extreme", "extreme_positive", "extreme_negative"):
        key = f"{name}_probability_pct"
        result[f"{name}_probability_ratio"] = ratio(high[key], baseline[key])
    return result


def calendar_blocks(cfg: Config, split: str) -> np.ndarray:
    start, end = (cfg.start, cfg.split) if split == "development" else (cfg.split, cfg.end)
    length = cfg.block_days * 86400 * 10**9
    return np.arange(start.value // length, (end.value - 1) // length + 1)


def bootstrap_weights(cfg: Config, split: str) -> np.ndarray:
    n = len(calendar_blocks(cfg, split))
    rng = np.random.default_rng(np.random.SeedSequence([cfg.seed, SPLITS.index(split)]))
    return rng.multinomial(n, np.full(n, 1 / n), size=cfg.bootstrap_reps)


def bootstrap_comparison(out: pd.DataFrame, cutoff: float, cfg: Config, split: str,
                         weights: np.ndarray) -> tuple[dict, np.ndarray, pd.DataFrame]:
    """Fixed calendar-block pairs bootstrap using compact sufficient statistics.

    Whole signal blocks (including all overlapping outcomes) travel together.
    The same draw weights are reused for all symbols/horizons in each split.
    Extreme cutoffs are fixed, so CIs are conditional on development calibration.
    """
    blocks = calendar_blocks(cfg, split)
    block = (pd.DatetimeIndex(out.signal_utc).asi8 // (cfg.block_days * 86400 * 10**9))
    table = pd.DataFrame(index=blocks)
    for label, high in (("high", True), ("baseline", False)):
        mask = out.high_volume.eq(high)
        data = pd.DataFrame({"block": block[mask], "count": 1,
                             "absolute_sum": out.loc[mask, "absolute_return_bps"].to_numpy(),
                             "extreme_sum": out.loc[mask, "absolute_return_bps"].gt(cutoff).astype(int).to_numpy()})
        sums = data.groupby("block").sum().reindex(blocks, fill_value=0)
        for column in sums:
            table[f"{label}_{column}"] = sums[column]
    high_n, baseline_n = int(table.high_count.sum()), int(table.baseline_count.sum())
    occupied = int((table.high_count + table.baseline_count).gt(0).sum())
    event_blocks = int(table.high_count.gt(0).sum())
    problems = []
    if min(high_n, baseline_n) < cfg.min_group:
        problems.append("insufficient_group_observations")
    if occupied < cfg.min_blocks or event_blocks < cfg.min_event_blocks:
        problems.append("insufficient_calendar_or_event_blocks")
    if not np.isfinite(cutoff):
        problems.append("insufficient_development_baseline")
    draws = np.full((cfg.bootstrap_reps, 2), np.nan)
    if not problems:
        totals = weights @ table.to_numpy(dtype=float)
        with np.errstate(divide="ignore", invalid="ignore"):
            draws[:, 0] = totals[:, 1] / totals[:, 0] - totals[:, 4] / totals[:, 3]
            draws[:, 1] = 100 * (totals[:, 2] / totals[:, 0] - totals[:, 5] / totals[:, 3])
    valid = np.isfinite(draws).all(axis=1)
    if not problems and valid.mean() < 0.95:
        problems.append("too_many_empty_bootstrap_groups")
    info = {"reliability": ";".join(problems) or "ok", "calendar_blocks": len(blocks),
            "occupied_blocks": occupied, "event_blocks": event_blocks,
            "valid_bootstrap_reps": int(valid.sum())}
    for i, name in enumerate(("absolute_difference_bps", "extreme_difference_pp")):
        bounds = np.quantile(draws[valid, i], [0.025, 0.975]) if not problems else [np.nan, np.nan]
        info[f"{name}_ci_low"], info[f"{name}_ci_high"] = bounds
    if problems:
        draws[:] = np.nan
    table.index.name = "calendar_block_id"
    return info, draws, table.reset_index()


def fit_volatility_bins(signals: pd.DataFrame, cfg: Config) -> np.ndarray | None:
    train = signals.loc[signals.eligible_signal & signals.signal_utc.ge(cfg.start)
                        & signals.signal_utc.lt(cfg.split), "prior_volatility_bps"].dropna()
    if len(train) < cfg.min_group:
        return None
    return np.unique(train.quantile([1 / 3, 2 / 3], interpolation="linear").to_numpy())


def adjusted_comparison(out: pd.DataFrame, cutoff: float, edges: np.ndarray | None,
                        cfg: Config) -> dict:
    """ATT-style standardization: baseline reweighted to high-event hour/vol bins.

    Bins are frozen from development. Only strata with >= configured baseline
    observations are retained; coverage and raw-on-common-support are reported.
    This is a descriptive control, not a causal effect or inferential test.
    """
    result = {"reliability": "insufficient_matching_support", "high_n_total": int(out.high_volume.sum()),
              "matched_high_n": 0, "matched_baseline_n": 0, "event_coverage_pct": np.nan}
    if edges is None or not np.isfinite(cutoff):
        return result
    data = out.loc[out.prior_volatility_bps.notna()].copy()
    data["vol_bin"] = np.searchsorted(edges, data.prior_volatility_bps, side="right")
    high_parts, base_parts, counts, base_counts = [], [], [], []
    for _, stratum in data.groupby(["utc_hour", "vol_bin"]):
        high = stratum.loc[stratum.high_volume, "return_bps"]
        base = stratum.loc[~stratum.high_volume, "return_bps"]
        if len(high) and len(base) >= cfg.min_stratum_baseline:
            high_parts.append(group_stats(high, cutoff, np.nan))
            base_parts.append(group_stats(base, cutoff, np.nan))
            counts.append(len(high))
            base_counts.append(len(base))
    if not counts:
        return result
    result.update(matched_high_n=sum(counts), matched_baseline_n=sum(base_counts),
                  matched_strata=len(counts),
                  event_coverage_pct=100 * sum(counts) / result["high_n_total"])
    result["reliability"] = "descriptive_only" if min(sum(counts), sum(base_counts)) >= cfg.min_group else "insufficient_group_observations"
    for metric in ("mean_signed_bps", "mean_absolute_bps", "positive_probability_pct",
                   "extreme_probability_pct", "extreme_positive_probability_pct", "extreme_negative_probability_pct"):
        a = np.average([x[metric] for x in high_parts], weights=counts)
        b = np.average([x[metric] for x in base_parts], weights=counts)
        result[f"high_{metric}"] = a
        result[f"baseline_{metric}"] = b
        result[f"{metric}_difference"] = a - b
        if metric == "mean_absolute_bps":
            result["mean_absolute_ratio"] = ratio(a, b)
        if metric.endswith("probability_pct"):
            result[f"{metric}_difference_pp"] = result.pop(f"{metric}_difference")
            result[f"{metric}_ratio"] = ratio(a, b)
    return result


class CsvSink:
    """Append one symbol/horizon at a time, optionally inside a single gzip stream."""
    def __init__(self, path: Path, include_header: bool = True):
        self.file = gzip.open(path, "wt", compresslevel=3, encoding="utf-8", newline="") if path.suffix == ".gz" else path.open("w", encoding="utf-8", newline="")
        self.written = not include_header
        self.columns = None

    def write(self, frame: pd.DataFrame) -> None:
        if self.columns is None:
            self.columns = list(frame.columns)
        frame.to_csv(self.file, index=False, header=not self.written)
        self.written = True

    def close(self) -> None:
        self.file.close()


AUDIT_FILES = {name: f"{name}.csv.gz" for name in ("signal_audit", "outcome_audit", "bootstrap_blocks")}
AUDIT_FILES["absolute_histograms"] = "absolute_histograms.csv"


def enabled_audit_files(cfg: Config) -> dict[str, str]:
    return {name: filename for name, filename in AUDIT_FILES.items()
            if cfg.save_audits or name not in ("signal_audit", "outcome_audit")}


class MergedCsvSink:
    """Copy worker gzip members directly: one CSV header, no recompression."""
    def __init__(self, path: Path):
        self.file = path.open("wb")
        self.compressed = path.suffix == ".gz"
        self.columns = None

    def append(self, path: Path, columns: list[str]) -> None:
        if self.columns is None:
            self.columns = columns
            header = pd.DataFrame(columns=columns).to_csv(index=False).encode("utf-8")
            self.file.write(gzip.compress(header, mtime=0) if self.compressed else header)
        elif self.columns != columns:
            raise ValueError(f"Inconsistent worker CSV schema: {path.name}")
        with path.open("rb") as source:
            shutil.copyfileobj(source, self.file, length=1024 * 1024)

    def close(self) -> None:
        self.file.close()


def effective_workers(requested: int, symbol_count: int) -> int:
    if requested < 0 or (os.name == "nt" and requested > 61):
        raise ValueError("workers must be >= 0 (and at most 61 on Windows); 0 selects automatically")
    automatic = min(2, os.cpu_count() or 1)
    return max(1, min(requested or automatic, symbol_count))


@contextmanager
def worker_thread_environment():
    """Spawn children with one numeric thread each, avoiding CPU oversubscription."""
    keys = ("OMP_NUM_THREADS", "OPENBLAS_NUM_THREADS", "MKL_NUM_THREADS", "NUMEXPR_NUM_THREADS")
    previous = {key: os.environ.get(key) for key in keys}
    try:
        os.environ.update({key: "1" for key in keys})
        yield
    finally:
        for key, value in previous.items():
            if value is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = value


@lru_cache(maxsize=1)
def cached_bootstrap_weights(cfg: Config) -> dict:
    # Each process creates the SAME draws once. Worker count/order never enters
    # the random seed, preserving temporal and cross-symbol block dependence.
    return {split: bootstrap_weights(cfg, split) for split in SPLITS}


def iter_research_histories(connection, symbols: list[str], cfg: Config):
    """Read only the research window, in bounded multi-symbol 5m batches."""
    start = cfg.load_start.tz_convert("UTC").tz_localize(None).to_pydatetime()
    end = cfg.end.tz_convert("UTC").tz_localize(None).to_pydatetime()
    for first in range(0, len(symbols), CANDLE_BATCH_SIZE):
        batch = symbols[first:first + CANDLE_BATCH_SIZE]
        try:
            raw = connection.execute("""
                SELECT symbol, open_time AS "Open time", open AS "Open", high AS "High",
                       low AS "Low", close AS "Close", volume AS "Volume", close_time AS "Close time"
                FROM candles WHERE symbol IN (SELECT unnest(?::VARCHAR[]))
                    AND open_time >= ? AND open_time < ? ORDER BY symbol, open_time
            """, [batch, start, end]).fetchdf()
        except Exception as exc:
            for _ in batch:
                yield f"{type(exc).__name__}: {exc}"
            continue
        print(f"5m data loaded:      {len(raw):,} candles across {raw['symbol'].nunique():,} symbols (batch)", flush=True)
        empty = raw.iloc[:0].drop(columns="symbol")
        grouped = raw.groupby("symbol", sort=False)
        for symbol in batch:
            yield (grouped.get_group(symbol).drop(columns="symbol").reset_index(drop=True)
                   if symbol in grouped.indices else empty.copy())
        del grouped, raw, empty


def symbol_results(cfg: Config, symbols: list[str], data_dir: Path, temporary: Path,
                   as_of: pd.Timestamp, workers: int, connection=None):
    """At most `workers` symbols in flight; consume in stable symbol order."""
    if connection is None:
        with open_database_for_read("5m", data_dir=data_dir) as owned_connection:
            yield from symbol_results(cfg, symbols, data_dir, temporary, as_of, workers, owned_connection)
        return
    jobs = iter((cfg, symbol, data_dir, temporary / f"{i:06d}", as_of, raw)
                for i, (symbol, raw) in enumerate(zip(symbols, iter_research_histories(connection, symbols, cfg))))
    if workers == 1:
        for job in jobs:
            yield analyze_symbol(*job)
        return
    with worker_thread_environment(), ProcessPoolExecutor(
            max_workers=workers, mp_context=get_context("spawn")) as pool:
        pending = deque()
        for _ in range(workers):
            job = next(jobs, None)
            if job is not None:
                pending.append(pool.submit(analyze_symbol, *job))
        while pending:
            yield pending.popleft().result()
            job = next(jobs, None)
            if job is not None:
                pending.append(pool.submit(analyze_symbol, *job))


def json_safe(value: Any) -> Any:
    if isinstance(value, dict):
        return {str(k): json_safe(v) for k, v in value.items()}
    if isinstance(value, (list, tuple, np.ndarray)):
        return [json_safe(v) for v in value]
    if isinstance(value, (pd.Timestamp, Path)):
        return str(value)
    if isinstance(value, np.generic):
        return json_safe(value.item())
    if isinstance(value, float) and not math.isfinite(value):
        return None
    return value


def equal_weight_tables(groups: pd.DataFrame, comparisons: pd.DataFrame,
                        cfg: Config, boot_acc: dict) -> tuple[pd.DataFrame, pd.DataFrame]:
    group_rows, comparison_rows = [], []
    for (h, split, method), comp in comparisons.groupby(["horizon_minutes", "split", "method"], sort=True):
        eligible = comp.loc[comp.high_n.ge(cfg.min_group) & comp.baseline_n.ge(cfg.min_group)
                            & comp.extreme_cutoff_bps.notna(), "symbol"].tolist()
        key = dict(symbol="EQUAL_WEIGHT", horizon_minutes=h, split=split, method=method)
        stats = {}
        for group in ("high_volume", "baseline"):
            selected = groups.loc[groups.symbol.isin(eligible) & groups.horizon_minutes.eq(h)
                                  & groups.split.eq(split) & groups.method.eq(method) & groups.group.eq(group)]
            columns = [c for c in selected.select_dtypes(include="number") if c != "horizon_minutes"]
            values = selected[columns].mean().to_dict()
            values["n"] = int(selected.n.sum())  # Counts are totals, all other stats equal-weight.
            stats[group] = values
            group_rows.append({**key, "group": group, "eligible_symbols": len(eligible), **values})
        diff = comparison(stats["high_volume"], stats["baseline"])
        row = {**key, **diff, "eligible_symbols": len(eligible),
               "reliability": "no_eligible_symbols" if not eligible else "descriptive_only"}
        if method == "raw" and eligible:
            acc = boot_acc.get((h, split))
            if acc and acc["symbols"] == len(eligible) and not acc["failed"]:
                valid = acc["valid"] == len(eligible)
                if valid.mean() >= 0.95:
                    row["reliability"] = "ok"
                    for j, metric in enumerate(("absolute_difference_bps", "extreme_difference_pp")):
                        low, high = np.quantile(acc["sum"][valid, j] / len(eligible), [0.025, 0.975])
                        row[f"{metric}_ci_low"], row[f"{metric}_ci_high"] = low, high
                    row["valid_bootstrap_reps"] = int(valid.sum())
                else:
                    row["reliability"] = "too_many_empty_bootstrap_groups"
            else:
                row["reliability"] = "insufficient_symbol_observations_or_blocks"
        if h % 5:
            row["reliability"] = "unavailable_at_5m_resolution"
        comparison_rows.append(row)
    return pd.DataFrame(group_rows), pd.DataFrame(comparison_rows)


def equal_weight_adjusted(adjusted: pd.DataFrame, cfg: Config) -> pd.DataFrame:
    rows = []
    for (h, split), data in adjusted.groupby(["horizon_minutes", "split"]):
        eligible = data.loc[data.reliability.eq("descriptive_only")]
        numeric = [c for c in eligible.select_dtypes(include="number") if c != "horizon_minutes"]
        row = {"symbol": "EQUAL_WEIGHT", "horizon_minutes": h, "split": split,
               "eligible_symbols": len(eligible), **eligible[numeric].mean().to_dict()}
        # Ratios of equal-weight means/probabilities, not the mean of symbol ratios.
        row["mean_absolute_ratio"] = ratio(row.get("high_mean_absolute_bps", np.nan),
                                           row.get("baseline_mean_absolute_bps", np.nan))
        for prefix in ("positive", "extreme", "extreme_positive", "extreme_negative"):
            metric = f"{prefix}_probability_pct"
            row[f"{metric}_ratio"] = ratio(row.get(f"high_{metric}", np.nan), row.get(f"baseline_{metric}", np.nan))
        row["reliability"] = "descriptive_only" if len(eligible) else "no_eligible_symbols"
        rows.append(row)
    return pd.DataFrame(rows)


def make_plots(output: Path, histograms: pd.DataFrame, equal_groups: pd.DataFrame,
               cfg: Config) -> None:
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    horizons = [h for h in (0, *cfg.horizons) if h % 5 == 0]
    ncols = min(3, len(horizons))
    nrows = math.ceil(len(horizons) / ncols)
    fig, axes = plt.subplots(nrows, ncols, figsize=(5 * ncols, 3.8 * nrows), squeeze=False)
    for ax, h in zip(axes.flat, horizons):
        data = histograms.loc[histograms.horizon_minutes.eq(h)]
        for split in SPLITS:
            for group, color in (("high_volume", "tab:orange"), ("baseline", "tab:blue")):
                part = data.loc[data.group.eq(group) & data.split.eq(split)]
                if len(part):
                    by_bin = part.groupby("bin_right_bps").probability.mean().sort_index()
                    ax.step(by_bin.index[:-1], by_bin.cumsum().to_numpy()[:-1], where="post", color=color,
                            linestyle="-" if split == "development" else "--",
                            label=f"{split}: {group.replace('_', ' ')}")
        ax.set(xscale="log", xlabel="Absolute return (bps, log scale)", ylabel="Cumulative probability",
               title="Same 5-minute bar" if h == 0 else f"Forward {h} minutes (exploratory)", ylim=(0, 1.02))
        ax.grid(alpha=0.2)
        if len(data):
            ax.legend(fontsize=7)
        else:
            ax.text(0.5, 0.5, "Insufficient eligible symbols", transform=ax.transAxes, ha="center")
        if not data.split.eq("held_out").any():
            ax.text(0.03, 0.84, "Held-out: insufficient events", transform=ax.transAxes, fontsize=8)
    for ax in list(axes.flat)[len(horizons):]:
        ax.set_visible(False)
    fig.suptitle("Absolute-return distributions: equal-weight symbol CDFs")
    fig.tight_layout()
    fig.savefig(output / "absolute_return_distributions.png", dpi=150)
    plt.close(fig)

    fig, ax = plt.subplots(figsize=(10, 4.5))
    labels = ["Same 5m" if h == 0 else f"{h}m forward" for h in horizons]
    x = np.arange(len(horizons))
    for i, (split, group) in enumerate((s, g) for s in SPLITS for g in ("high_volume", "baseline")):
        part = equal_groups.loc[equal_groups.method.eq("raw") & equal_groups.split.eq(split)
                                & equal_groups.group.eq(group)].set_index("horizon_minutes")
        vals = part.extreme_probability_pct.reindex(horizons).to_numpy()
        ax.bar(x + (i - 1.5) * .2, vals, width=.2, label=f"{split}: {group}")
    ax.set(xticks=x, xticklabels=labels, ylabel="Extreme-move probability (%)",
           title="Equal-weight symbols; frozen development baseline 95th-percentile cutoff", ylim=(0, 100))
    ax.legend(fontsize=8)
    if not equal_groups.loc[equal_groups.split.eq("held_out") & equal_groups.method.eq("raw"), "eligible_symbols"].gt(0).any():
        ax.text(.02, .96, "Held-out: insufficient events; absent bars do not mean zero probability",
                transform=ax.transAxes, va="top", fontsize=9)
    ax.grid(axis="y", alpha=.2)
    fig.tight_layout()
    fig.savefig(output / "extreme_move_probabilities.png", dpi=150)
    plt.close(fig)


def fmt(value: Any, digits: int = 2) -> str:
    return f"{value:.{digits}f}" if pd.notna(value) and np.isfinite(value) else "unavailable"


def build_summary_tables(groups: pd.DataFrame, comparisons: pd.DataFrame,
                         cfg: Config) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Return magnitudes and cross-symbol effect extremes; never pool by liquidity."""
    distributions, effects = [], []
    raw = comparisons.loc[comparisons.method.eq("raw")]
    for (h, split), comp in raw.groupby(["horizon_minutes", "split"], sort=True):
        eligible = comp.loc[comp.high_n.ge(cfg.min_group) & comp.baseline_n.ge(cfg.min_group)
                            & comp.extreme_cutoff_bps.notna() & comp.mean_absolute_bps_difference.notna()]
        common = {"horizon_minutes": h, "split": split, "eligible_symbols": len(eligible)}
        for group in ("high_volume", "baseline"):
            part = groups.loc[groups.method.eq("raw") & groups.horizon_minutes.eq(h)
                              & groups.split.eq(split) & groups.group.eq(group)
                              & groups.symbol.isin(eligible.symbol)]
            distributions.append({**common, "group": group, "observations": int(part.n.sum()),
                "mean_signed_bps": part.mean_signed_bps.mean(),
                "median_signed_bps": part.median_signed_bps.mean(),
                "bottom_signed_bps": part.min_signed_bps.min(), "top_signed_bps": part.max_signed_bps.max(),
                "mean_absolute_bps": part.mean_absolute_bps.mean(),
                "median_absolute_bps": part.median_absolute_bps.mean(),
                "bottom_absolute_bps": part.min_absolute_bps.min(), "top_absolute_bps": part.max_absolute_bps.max()})
        metric = "mean_absolute_bps_difference"
        top = eligible.sort_values([metric, "symbol"], ascending=[False, True]).head(1)
        bottom = eligible.sort_values([metric, "symbol"]).head(1)
        effects.append({**common, "reliable_symbols": int(eligible.reliability.eq("ok").sum()),
                        "top_symbol": top.symbol.iloc[0] if len(top) else "unavailable",
                        "top_difference_bps": top[metric].iloc[0] if len(top) else np.nan,
                        "bottom_symbol": bottom.symbol.iloc[0] if len(bottom) else "unavailable",
                        "bottom_difference_bps": bottom[metric].iloc[0] if len(bottom) else np.nan,
                        "mean_difference_bps": eligible[metric].mean(),
                        "median_difference_bps": eligible[metric].median()})
    return pd.DataFrame(distributions), pd.DataFrame(effects)


def print_spot_volume_sets(groups: pd.DataFrame, comparisons: pd.DataFrame, cfg: Config) -> None:
    """Rank raw high-volume forward outcomes, not baseline or same-bar associations."""
    individual = groups.loc[
        groups["method"].eq("raw") & groups["group"].eq("high_volume") & groups["horizon_minutes"].gt(0)
    ]
    keys = ["symbol", "horizon_minutes", "split"]
    eligible = comparisons.loc[
        comparisons["method"].eq("raw")
        & comparisons["high_n"].ge(cfg.min_group)
        & comparisons["baseline_n"].ge(cfg.min_group)
        & comparisons["extreme_cutoff_bps"].notna()
        & comparisons["mean_absolute_bps_difference"].notna(),
        keys,
    ]
    ranked = individual.merge(eligible.drop_duplicates(), on=keys, how="inner").assign(
        lookback_days=cfg.lookback_days,
        percentile_pct=100 * cfg.quantile,
        mean_return_pct=lambda frame: frame["mean_signed_bps"] / 100,
        median_return_pct=lambda frame: frame["median_signed_bps"] / 100,
    ).rename(columns={"n": "completed_count"})
    print("Individual rankings describe raw high-volume forward outcomes, not traded positions.")
    print("Same-bar associations and baseline groups are excluded; existing sample/cutoff requirements apply.")
    print_top_individual_sets(ranked, {
        "symbol": "Symbol",
        "lookback_days": "Lookback (d)",
        "percentile_pct": "Percentile (%)",
        "horizon_minutes": "Forward (min)",
        "split": "Split",
    }, generated_count=len(individual))


def summary_table_text(distributions: pd.DataFrame, effects: pd.DataFrame) -> str:
    lines = ["## Final summary tables", "",
             "Raw comparisons only; 0m means the same 5-minute bar. All returns and differences below are in bps. "
             "Only symbols with sufficient observations in both groups and a frozen development cutoff enter these tables.", "",
             "### Return statistics", "",
             "Mean and median columns are equal-weight averages of each symbol's mean and median. "
             "Bottom/top are the smallest/largest individual returns observed across those eligible symbols; counts are summed.", "",
             "| Outcome | Split | Group | Symbols | N | Signed mean | Signed median | Signed bottom | Signed top | Abs mean | Abs median | Abs bottom | Abs top |",
             "|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|"]
    for _, row in distributions.iterrows():
        outcome = "Same 5m" if row.horizon_minutes == 0 else f"Forward {int(row.horizon_minutes)}m"
        numbers = " | ".join(fmt(row[key]) for key in (
            "mean_signed_bps", "median_signed_bps", "bottom_signed_bps", "top_signed_bps",
            "mean_absolute_bps", "median_absolute_bps", "bottom_absolute_bps", "top_absolute_bps"))
        lines.append(f"| {outcome} | {row.split} | {row.group} | {row.eligible_symbols} | {row.observations} | {numbers} |")
    lines += ["", "### Largest and smallest effects across symbols", "",
              "Effect = high-volume minus baseline mean absolute return. Mean/median summarize these per-symbol effects. "
              "Top/bottom are descriptive rankings, not selected strategies or profitable-alpha claims. "
              "The Reliable column counts symbols also meeting bootstrap requirements; inspect individual CIs before drawing conclusions.", "",
              "| Outcome | Split | Symbols | Reliable | Top symbol | Top effect | Bottom symbol | Bottom effect | Mean effect | Median effect |",
              "|---|---|---:|---:|---|---:|---|---:|---:|---:|"]
    for _, row in effects.iterrows():
        outcome = "Same 5m" if row.horizon_minutes == 0 else f"Forward {int(row.horizon_minutes)}m"
        lines.append(f"| {outcome} | {row.split} | {row.eligible_symbols} | {row.reliable_symbols} | "
                     f"{row.top_symbol} | {fmt(row.top_difference_bps)} | {row.bottom_symbol} | "
                     f"{fmt(row.bottom_difference_bps)} | {fmt(row.mean_difference_bps)} | {fmt(row.median_difference_bps)} |")
    return "\n".join(lines) + "\n"


def write_report(output: Path, cfg: Config, manifest: dict, ew_groups: pd.DataFrame,
                 ew_comparisons: pd.DataFrame, ew_adjusted: pd.DataFrame,
                 comparisons: pd.DataFrame, summary_text: str = "") -> None:
    lines = [
        "# Spot volume and return magnitude study", "",
        "**The primary 1-minute forward test is unavailable with the supplied 5-minute spot candles.** "
        "The study cannot establish the requested minute-level effect. Same-bar results describe completed "
        "5-minute candles; every available forward horizon is exploratory. No 1-minute observations were synthesized.", "",
        f"UTC signal window: [{cfg.start}, {cfg.end}); shared development/held-out boundary: **{cfg.split}**. "
        f"Requested symbols: {len(manifest['symbols'])}. Successfully processed: {len(manifest['quality'])}. "
        f"Failed symbols: {len(manifest['errors'])}.", "",
        f"Execution: {manifest['execution']['effective_workers']} worker(s), "
        "one symbol per process, with deterministic symbol-order merging and shared seeded bootstrap draws.", "",
        "## Results and interpretation", "",
        "Equal-weight estimates below require both groups to have at least "
        f"{cfg.min_group} outcomes and a fitted development cutoff. The same eligible symbols contribute "
        "to both groups. Eligible symbol membership may differ across splits/horizons; per-symbol tables "
        "must be checked before attributing a changing aggregate to temporal stability.", "",
        "| Outcome | Split | Symbols | High n | Baseline n | Abs difference (bps) | Abs ratio | 95% CI (bps) | Extreme difference (pp) | 95% CI (pp) |",
        "|---|---|---:|---:|---:|---:|---:|---|---:|---|",
    ]
    for _, row in ew_comparisons.loc[ew_comparisons.method.eq("raw")].iterrows():
        h = int(row.horizon_minutes)
        label = "Same 5m" if h == 0 else f"Forward {h}m"
        lines.append(f"| {label} | {row.split} | {row.eligible_symbols} | {row.high_n} | {row.baseline_n} | "
                     f"{fmt(row.mean_absolute_bps_difference)} | {fmt(row.mean_absolute_ratio)} | "
                     f"[{fmt(row.get('absolute_difference_bps_ci_low'))}, {fmt(row.get('absolute_difference_bps_ci_high'))}] | "
                     f"{fmt(row.extreme_probability_difference_pp)} | "
                     f"[{fmt(row.get('extreme_difference_pp_ci_low'))}, {fmt(row.get('extreme_difference_pp_ci_high'))}] |")
    lines += ["", "### What the held-out data says", ""]
    for h in (0, *cfg.horizons):
        if h % 5:
            lines.append(f"- Forward {h}m: unavailable at this source resolution. Insufficient evidence for the primary 1m question." if h == 1
                         else f"- Forward {h}m: unavailable at this source resolution.")
            continue
        row = ew_comparisons.loc[ew_comparisons.horizon_minutes.eq(h) & ew_comparisons.split.eq("held_out")
                                 & ew_comparisons.method.eq("raw")].iloc[0]
        dev = ew_comparisons.loc[ew_comparisons.horizon_minutes.eq(h) & ew_comparisons.split.eq("development")
                                 & ew_comparisons.method.eq("raw")].iloc[0]
        label = "Same-bar association" if h == 0 else f"Forward {h}m volatility information (exploratory)"
        effect = row.mean_absolute_bps_difference
        lower = row.get("absolute_difference_bps_ci_low", np.nan)
        if row.eligible_symbols == 0 or row.reliability != "ok" or not lower > 0:
            evidence = "Insufficient evidence of larger absolute returns under these settings"
        else:
            evidence = "Evidence of larger absolute returns within this exploratory comparison"
        magnitude = (f"exceeds the prespecified descriptive {cfg.material_bps:g} bps materiality yardstick"
                     if np.isfinite(effect) and abs(effect) >= cfg.material_bps else
                     f"does not establish a difference of at least {cfg.material_bps:g} bps")
        same_sign = np.isfinite(effect) and np.isfinite(dev.mean_absolute_bps_difference) and effect * dev.mean_absolute_bps_difference > 0
        lines.append(f"- **{label}:** {evidence}. Difference {fmt(effect)} bps; {magnitude}. "
                     f"Development difference {fmt(dev.mean_absolute_bps_difference)} bps; "
                     f"{'same' if same_sign else 'not consistently established'} sign across splits. Reliability: {row.reliability}.")
        if row.eligible_symbols:
            pos, neg = row.extreme_positive_probability_difference_pp, row.extreme_negative_probability_difference_pp
            if pos > 0 and neg > 0 and max(pos, neg) <= 2 * min(pos, neg):
                direction = "Tail enlargement is approximately symmetric by a descriptive two-to-one yardstick"
            elif pos > max(0, 2 * neg):
                direction = "The tail difference is mainly upward descriptively"
            elif neg > max(0, 2 * pos):
                direction = "The tail difference is mainly downward descriptively"
            else:
                direction = "There is no clear symmetric tail enlargement or directional pattern"
            lines.append(f"  {direction}: positive-tail difference {fmt(pos)} pp, negative-tail difference {fmt(neg)} pp; "
                         f"mean signed-return difference {fmt(row.mean_signed_bps_difference)} bps; "
                         f"positive-return probability difference {fmt(row.positive_probability_difference_pp)} pp. "
                         "Directional information has not received a separate confirmatory test.")
        adj = ew_adjusted.loc[ew_adjusted.horizon_minutes.eq(h) & ew_adjusted.split.eq("held_out")].iloc[0]
        sensitivity = ew_comparisons.loc[ew_comparisons.horizon_minutes.eq(h) & ew_comparisons.split.eq("held_out")
                                         & ew_comparisons.method.eq("nonoverlap")].iloc[0]
        lines.append(f"  UTC-hour/prior-volatility controlled difference: {fmt(adj.get('mean_absolute_bps_difference'))} bps "
                     f"({int(adj.eligible_symbols)} symbols; mean event coverage {fmt(adj.get('event_coverage_pct'))}%). "
                     f"Non-overlapping-event difference: {fmt(sensitivity.mean_absolute_bps_difference)} bps. "
                     "These sensitivity comparisons are descriptive and may use different supported subsets.")
        controlled = adj.get("mean_absolute_bps_difference", np.nan)
        lines.append("  The positive magnitude difference persists descriptively after these controls; this is not causal evidence."
                     if np.isfinite(controlled) and controlled > 0 else
                     "  The controlled comparison does not establish a persistent positive magnitude difference.")
        pair = comparisons.loc[comparisons.method.eq("raw") & comparisons.horizon_minutes.eq(h)
                               & comparisons.high_n.ge(cfg.min_group) & comparisons.baseline_n.ge(cfg.min_group)
                               & comparisons.extreme_cutoff_bps.notna()].pivot(
                                   index="symbol", columns="split", values="mean_absolute_bps_difference")
        if all(s in pair for s in SPLITS):
            pair = pair.dropna(subset=list(SPLITS))
            if len(pair):
                lines.append(f"  On the {len(pair)} symbols eligible in both splits, equal-weight differences are "
                             f"{fmt(pair.development.mean())} bps development and {fmt(pair.held_out.mean())} bps held-out; "
                             f"{int(((pair.development > 0) & (pair.held_out > 0)).sum())}/{len(pair)} are positive in both. "
                             "This checks common-universe sign stability, not additional independent validation.")
    lines += ["", "### Per-symbol held-out raw comparisons", "",
              "| Symbol | Horizon (minutes; 0=same 5m bar) | Events | Event frequency (%) | Abs difference (bps) | Abs ratio | Reliability |",
              "|---|---:|---:|---:|---:|---:|---|"]
    for _, row in comparisons.loc[comparisons.split.eq("held_out") & comparisons.method.eq("raw")].iterrows():
        lines.append(f"| {row.symbol} | {row.horizon_minutes} | {row.high_n} | {fmt(row.event_frequency_pct)} | "
                     f"{fmt(row.mean_absolute_bps_difference)} | {fmt(row.mean_absolute_ratio)} | {row.reliability} |")
    lines += ["", "## Methods and limits", "",
        "- Volume is already quote-asset turnover. Verified in `data_extract/subfunctions/binance_kline_utils.py`, "
        "`validate_and_convert_kline` (raw Binance field 7), and the direct volume projection in "
        "the local bulk candle query. It is never multiplied by price.",
        f"- Each threshold is the linear-interpolated quantile {cfg.quantile:g} (percentile {100 * cfg.quantile:g}) "
        f"of the preceding {cfg.lookback_days:g} calendar days, strictly excluding the signal bar. "
        f"All {cfg.reference_bars} expected 5-minute reference candles must be valid. The comparison is strictly `volume > threshold`. "
        "The rolling event frequency is measured, not assumed to equal the nominal tail probability.",
        "- The bar is indexed by UTC open; its signal is available at open + 5 minutes. Stored close time "
        "must be open + 299 seconds. Same-bar return = close/open - 1. Forward h-minute return = "
        "close of the bar opened h minutes later / signal-bar close - 1. Every intervening candle "
        "must be valid; missing observations never extend holding periods. All returns are in bps (10,000 × fraction).",
        "- Study membership uses signal availability time, start inclusive and end exclusive. The 70% boundary "
        "is rounded down to a 5-minute grid once for all symbols. Development outcomes reaching or crossing "
        "that boundary are purged; held-out outcomes reaching the study end are purged. No outcome after the "
        "requested period is admitted. Thresholds continue to update using past data in held-out evaluation.",
        "- Omitted CLI dates default to the earliest and latest completed candles across the selected symbols "
        "in the chosen store. The exclusive end includes the final completed signal. The initial lookback "
        "remains ineligible until complete; dates explicitly supplied on the CLI override those defaults.",
        "- The extreme cutoff is the linear 95th percentile of development non-high-volume absolute returns "
        "for each symbol/horizon after purging. It is frozen across splits and sensitivity comparisons. "
        "Extreme means strictly above the cutoff; positive and negative extremes use +cutoff and -cutoff.",
        f"- Bootstrap: {cfg.bootstrap_reps} seeded draws of {cfg.block_days}-day fixed, non-overlapping UTC calendar "
        "blocks anchored to the Unix epoch; edge blocks can be partial. All observations/outcomes assigned "
        "to a signal block stay together. The same sampled block multiplicities apply across symbols and "
        "horizons; splits are sampled independently. CIs are pointwise 2.5/97.5 percentiles, conditional on "
        "frozen cutoffs, not simultaneous intervals or a recalibration bootstrap. Dependence across block "
        "edges is not preserved; block length should comfortably exceed the longest outcome and clustering scale.",
        f"- CIs require >= {cfg.min_group} observations per group, >= {cfg.min_blocks} occupied blocks, "
        f">= {cfg.min_event_blocks} event-containing blocks and >= 95% finite bootstrap replicates. "
        "Equal-weight CIs keep a fixed symbol set; a failing constituent suppresses the aggregate CI. "
        "Point estimates remain visible with insufficiency flags. No 1m CI can be estimated.",
        "- Non-overlap sensitivity selects high-volume candidates chronologically before checking future outcomes: "
        "a selected event blocks later events for max(h, 5) minutes. This clock continues across the split. "
        "The baseline remains all eligible non-high-volume candles (and may overlap); this is event thinning, "
        "not an independent-observation test. Its frequency is the fraction after thinning; use raw for event incidence.",
        f"- Secondary control: UTC signal hour crossed with training-fitted terciles of prior {cfg.volatility_minutes}-minute "
        "close-to-close log-return standard deviation. Every volatility return precedes the signal candle. "
        f"Strata need >= {cfg.min_stratum_baseline} baseline observations and a high event. "
        "Baseline means/probabilities are standardized to the matched high-event stratum distribution. "
        "Cutpoints are frozen; baseline outcomes come from the evaluated split. Coverage is reported, "
        "and absent support is excluded. These adjusted estimates are descriptive, without bootstrap inference.",
        "- Equal-weight distributions/statistics average within-symbol statistics (including medians and standard "
        "deviations); they are not pooled distribution percentiles or a portfolio return. Counts are summed. "
        "Ratios divide equal-weight group means/probabilities. Plots use the same raw eligible symbol pairs.",
        "- The parent reads bounded multi-symbol candle batches and passes symbol-local histories to workers. "
        "Workers own private audit files and return compact statistics; compressed audit files are merged without recompression. At most the "
        "configured worker count is in flight. Automatic mode uses up to two workers to limit memory; "
        "--workers 1 runs serially. More workers can reduce wall time but do not provide exponential scaling; "
        "RAM, storage bandwidth and serial reporting limit throughput.",
        f"- Economic magnitude is judged only against a configurable {cfg.material_bps:g} bps descriptive yardstick, "
        "not a cost or profitability model. These are gross statistical returns, not simulated executable "
        "profits. Same-bar moves were already realized when volume became observable. Larger absolute returns "
        "may indicate volatility information without directional information or profitable alpha. "
        "No thresholds/horizons were selected against held-out performance; exploratory multiplicity, "
        "selection of the available local universe, and omitted confounders limit conclusions.",
        "", "## Data quality and files", "",
        "The manifest contains per-symbol load hashes, data-quality counts, exact exclusions by split/horizon, "
        "cutoffs, volatility bins, configuration, versions and source file metadata. Counts cover warmup plus "
        "study unless labeled as study-only. Missing-minute coverage is five times absent 5-minute slots; "
        "intra-candle minute gaps cannot be diagnosed from this source. Duplicate timestamps are entirely "
        "quarantined; no arbitrary duplicate is retained. No price or volume is filled.", "",
    ]
    for q in manifest["quality"]:
        lines.append(f"- {q['symbol']}: missing slots {q['missing_5m_slots']}, duplicate rows {q['duplicate_rows']}, "
                     f"invalid values {q['invalid_values']}, incomplete candles {q['incomplete_candles']}; "
                     f"study signals excluded for incomplete reference {q['study_incomplete_reference']}; "
                     f"eligible signals {q['study_eligible_signals']}, high events {q['study_high_events']} "
                     f"({fmt(q['study_event_frequency_pct'])}%).")
    for error in manifest["errors"]:
        lines.append(f"- ERROR {error['symbol']}: {error['error']}")
    lines += ["", "- `group_statistics.csv`, `comparisons.csv`: per-symbol groups, raw differences/CIs, non-overlap sensitivity.",
              "- `equal_weight_groups.csv`, `equal_weight_comparisons.csv`: paired equal-symbol summaries.",
              "- `adjusted_comparisons.csv`, `equal_weight_adjusted.csv`: UTC-hour/prior-volatility control."]
    if cfg.save_audits:
        lines += ["- `signal_audit.csv.gz`: every study slot, threshold, reference count, OHLCV, validity and event flags.",
                  "- `outcome_audit.csv.gz`: all eligible signal candidates by horizon, including excluded outcomes/reasons, "
                  "exact timestamps, return/absolute return, frozen cutoff, extreme flags and non-overlap selection."]
    else:
        lines.append("- Detailed signal/outcome audit files were not written (`--save-audits false`). "
                     "Use `--save-audits true` to enable both. Existing files from earlier runs are left untouched.")
    lines += ["- `bootstrap_blocks.csv.gz`: per-symbol sufficient statistics for every shared calendar block.",
              "- `absolute_histograms.csv`: per-symbol probability mass for the equal-weight CDF plots.",
              "- `summary_statistics.csv`, `symbol_effect_summary.csv`: final mean/median and top/bottom tables.",
              "- `manifest.json`, `absolute_return_distributions.png`, `extreme_move_probabilities.png`.",
              "", "## Exact invocation", "", "```powershell", manifest["command"], "```", ""]
    (output / "summary.md").write_text("\n".join(lines) + "\n" + summary_text, encoding="utf-8")


def analyze_symbol(cfg: Config, symbol: str, data_dir: Path,
                   shard: Path, as_of: pd.Timestamp, raw_history: pd.DataFrame | str | None = None) -> dict:
    """Worker owns its audit files and receives one bounded candle history."""
    started = time.perf_counter()
    sinks = {}
    try:
        shard.mkdir()
        sinks = {name: CsvSink(shard / filename, include_header=False)
                 for name, filename in enabled_audit_files(cfg).items()}
        groups, comparisons, adjusted = [], [], []
        histogram_acc, boot_acc = {}, {}
        weights = cached_bootstrap_weights(cfg)
        hist_edges = np.r_[0., np.geomspace(.01, 1e5, 180), np.inf]
        if isinstance(raw_history, str):
            return {"symbol": symbol, "shard": shard, "error": raw_history,
                    "seconds": time.perf_counter() - started, "pid": os.getpid()}
        if raw_history is None:
            with open_database_for_read("5m", data_dir=data_dir) as con:
                con.execute("SET threads = 1")
                raw = load_raw_candles("5m", symbol, cfg.load_start, cfg.end,
                                       data_dir=data_dir, connection=con)
        else:
            raw = raw_history
        candles, quality = clean_candles(raw, cfg.load_start, cfg.end, as_of)
        signals = build_signals(candles, cfg)
        scope = signals.signal_utc.ge(cfg.start) & signals.signal_utc.lt(cfg.end)
        studied = signals.loc[scope]
        quality.update(symbol=symbol, study_slots=len(studied),
                       study_invalid_candles=int((~studied.valid_candle).sum()),
                       study_incomplete_reference=int((studied.valid_candle & studied.threshold.isna()).sum()),
                       study_eligible_signals=int(studied.eligible_signal.sum()),
                       study_high_events=int(studied.high_volume.sum()),
                       study_event_frequency_pct=100 * ratio(int(studied.high_volume.sum()), int(studied.eligible_signal.sum())),
                       outcome_exclusions=[])
        if cfg.save_audits:
            sinks["signal_audit"].write(studied.assign(symbol=symbol).reset_index())
        vol_edges = fit_volatility_bins(signals, cfg)
        calibration = {"volatility_tercile_edges_bps": vol_edges, "extreme_cutoffs_bps": {}}
        for h in (0, *cfg.horizons):
            outcomes = make_outcomes(signals, cfg, h)
            cutoff, train_n = fit_extreme_cutoff(outcomes, cfg)
            calibration["extreme_cutoffs_bps"][str(h)] = {"cutoff": cutoff, "training_baseline_n": train_n}
            outcomes["extreme_cutoff_bps"] = cutoff
            for name, mask in (("extreme", outcomes.absolute_return_bps.gt(cutoff)),
                               ("extreme_positive", outcomes.return_bps.gt(cutoff)),
                               ("extreme_negative", outcomes.return_bps.lt(-cutoff))):
                outcomes[name] = mask.astype("boolean").mask(outcomes.return_bps.isna() | ~np.isfinite(cutoff))
            if cfg.save_audits:
                sinks["outcome_audit"].write(outcomes.assign(symbol=symbol).reset_index())
            for split in SPLITS:
                candidates = outcomes.loc[outcomes.split.eq(split)]
                for reason, count in candidates.reason.value_counts().items():
                    quality["outcome_exclusions"].append(dict(horizon_minutes=h, split=split, reason=reason, count=int(count)))
                valid = candidates.loc[candidates.return_bps.notna()]
                key = dict(symbol=symbol, horizon_minutes=h, split=split)
                info, draws, blocks = bootstrap_comparison(valid, cutoff, cfg, split, weights[split])
                if h % 5:
                    info["reliability"] = "unavailable_at_5m_resolution"
                sinks["bootstrap_blocks"].write(blocks.assign(**key))
                for method in ("raw", "nonoverlap"):
                    selected = valid if method == "raw" else valid.loc[~valid.high_volume | valid.nonoverlap_selected]
                    frequency = 100 * ratio(int(selected.high_volume.sum()), len(selected))
                    stats = {}
                    for group, high in (("high_volume", True), ("baseline", False)):
                        values = selected.loc[selected.high_volume.eq(high), "return_bps"]
                        stats[group] = group_stats(values, cutoff, frequency)
                        groups.append({**key, "method": method, "group": group, **stats[group]})
                        if method == "raw":
                            hist, _ = np.histogram(values.abs(), bins=hist_edges)
                            probabilities = hist / len(values) if len(values) else np.full(len(hist), np.nan)
                            sinks["absolute_histograms"].write(pd.DataFrame({**key, "group": group,
                                "bin_right_bps": hist_edges[1:], "count": hist, "probability": probabilities}))
                            if (min(int(valid.high_volume.sum()), int((~valid.high_volume).sum())) >= cfg.min_group
                                    and np.isfinite(cutoff)):
                                acc = histogram_acc.setdefault((h, split, group), {"sum": np.zeros(len(hist)), "symbols": 0})
                                acc["sum"] += probabilities
                                acc["symbols"] += 1
                    diff = comparison(stats["high_volume"], stats["baseline"])
                    reliability = "descriptive_only" if min(diff["high_n"], diff["baseline_n"]) >= cfg.min_group else "insufficient_group_observations"
                    comparisons.append({**key, "method": method, "extreme_cutoff_bps": cutoff, **diff,
                                        **(info if method == "raw" else {"reliability": reliability})})
                    if method == "raw" and min(diff["high_n"], diff["baseline_n"]) >= cfg.min_group and np.isfinite(cutoff):
                        acc = boot_acc.setdefault((h, split), {"sum": np.zeros_like(draws), "valid": np.zeros(cfg.bootstrap_reps, dtype=int), "symbols": 0, "failed": False})
                        acc["sum"] += np.nan_to_num(draws)
                        acc["valid"] += np.isfinite(draws).all(axis=1)
                        acc["symbols"] += 1
                        acc["failed"] |= info["reliability"] != "ok"
                adjusted.append({**key, **adjusted_comparison(valid, cutoff, vol_edges, cfg)})
        return {"symbol": symbol, "shard": shard, "quality": quality,
                "calibration": calibration, "groups": groups, "comparisons": comparisons,
                "adjusted": adjusted, "histogram_acc": histogram_acc, "boot_acc": boot_acc,
                "columns": {name: sink.columns for name, sink in sinks.items()},
                "seconds": time.perf_counter() - started, "pid": os.getpid()}
    except Exception as exc:
        return {"symbol": symbol, "shard": shard, "error": f"{type(exc).__name__}: {exc}",
                "seconds": time.perf_counter() - started, "pid": os.getpid()}
    finally:
        for sink in sinks.values():
            sink.close()


def run_study(cfg: Config, symbols: list[str] | None, data_dir: Path,
              output: Path, as_of: pd.Timestamp, command: str, workers: int = 0) -> int:
    started = time.perf_counter()
    cfg.validate()
    effective_workers(workers, 1)  # Validate before touching output files.
    output, data_dir = output.resolve(), data_dir.resolve()
    if output == data_dir or data_dir in output.parents:
        raise ValueError("output-dir must be outside the candle store")
    output.mkdir(parents=True, exist_ok=True)
    source = db_path_for_interval("5m", data_dir=data_dir)
    manifest = {"schema_version": 1, "configuration": asdict(cfg), "split_utc": cfg.split,
                "source": source, "source_interval": "5m", "market": "spot", "as_of_utc": as_of,
                "quantile_interpolation": "linear", "volume_unit": "quote_asset_turnover",
                "one_minute_primary": "unavailable_at_5m_resolution",
                "volume_convention_evidence": ["data_extract/subfunctions/binance_kline_utils.py:validate_and_convert_kline (field 7)",
                                               "09_spot_volume_return_study.py:iter_research_histories (volume unchanged)"],
                "command": command, "quality": [], "errors": [], "calibration": {},
                "versions": {"python": sys.version, "numpy": np.__version__, "pandas": pd.__version__},
                "warnings": []}
    if cfg.block_days * 1440 <= max(cfg.horizons):
        manifest["warnings"].append("Block length does not exceed the longest forward horizon; dependence approximation may be poor.")
    stat = source.stat()
    manifest["source_stat_before"] = {"bytes": stat.st_size, "mtime_ns": stat.st_mtime_ns}
    groups, comparisons, adjusted = [], [], []
    histogram_acc = {}
    boot_acc = {}
    hist_edges = np.r_[0., np.geomspace(.01, 1e5, 180), np.inf]
    audit_files = enabled_audit_files(cfg)
    sinks = {name: MergedCsvSink(output / filename) for name, filename in audit_files.items()}
    try:
        with open_database_for_read("5m", data_dir=data_dir) as con:
            available = list_symbols("5m", data_dir=data_dir, connection=con)
            symbols = available if symbols is None else sorted(set(symbols))
            missing = sorted(set(symbols) - set(available))
            if missing:
                raise ValueError(f"Symbols absent from local spot 5m store: {', '.join(missing)}")
            manifest["symbols"] = symbols
            manifest["versions"]["duckdb"] = con.execute("SELECT version()").fetchone()[0]
            count = effective_workers(workers, len(symbols))
            manifest["execution"] = {"requested_workers": workers, "effective_workers": count,
                                     "mode": "processes" if count > 1 else "serial",
                                     "merge_order": "sorted_symbols", "worker_pids": [],
                                     "bootstrap_draws": "identical_seeded_calendar_blocks_in_every_worker"}
            print(f"Processing {len(symbols)} symbols with {count} worker(s).", flush=True)
            # Only the parent reads candles in bounded groups; spawned workers
            # receive individual frames. No connection is pickled.
            with tempfile.TemporaryDirectory(prefix=".spot_volume_workers_", dir=output) as temp_name:
                temporary = Path(temp_name).resolve()
                if temporary.parent != output:
                    raise ValueError("Worker temporary directory must be inside the output directory")
                for number, result in enumerate(symbol_results(cfg, symbols, data_dir, temporary, as_of, count, con), 1):
                    symbol = result["symbol"]
                    if result["pid"] not in manifest["execution"]["worker_pids"]:
                        manifest["execution"]["worker_pids"].append(result["pid"])
                    if "error" in result:
                        manifest["errors"].append({"symbol": symbol, "error": result["error"]})
                        print(f"[{number}/{len(symbols)}] {symbol}: ERROR {result['error']}", flush=True)
                    else:
                        manifest["quality"].append(result["quality"])
                        manifest["calibration"][symbol] = result["calibration"]
                        groups.extend(result["groups"])
                        comparisons.extend(result["comparisons"])
                        adjusted.extend(result["adjusted"])
                        for key, value in result["histogram_acc"].items():
                            acc = histogram_acc.setdefault(key, {"sum": np.zeros_like(value["sum"]), "symbols": 0})
                            acc["sum"] += value["sum"]
                            acc["symbols"] += value["symbols"]
                        for key, value in result["boot_acc"].items():
                            acc = boot_acc.setdefault(key, {"sum": np.zeros_like(value["sum"]),
                                "valid": np.zeros_like(value["valid"]), "symbols": 0, "failed": False})
                            acc["sum"] += value["sum"]
                            acc["valid"] += value["valid"]
                            acc["symbols"] += value["symbols"]
                            acc["failed"] |= value["failed"]
                        for name, filename in audit_files.items():
                            sinks[name].append(result["shard"] / filename, result["columns"][name])
                        print(f"[{number}/{len(symbols)}] {symbol}: {result['quality']['study_high_events']} events "
                              f"({result['seconds']:.1f}s)", flush=True)
                    # Only known files in this run's verified temporary directory
                    # are removed. Finished symbols do not accumulate on disk.
                    shard = result["shard"].resolve()
                    if shard.parent != temporary:
                        raise ValueError("Unexpected worker output directory")
                    if shard.exists():
                        for filename in audit_files.values():
                            (shard / filename).unlink(missing_ok=True)
                        shard.rmdir()
    finally:
        for sink in sinks.values():
            sink.close()
    stat = source.stat()
    manifest["source_stat_after"] = {"bytes": stat.st_size, "mtime_ns": stat.st_mtime_ns}
    manifest["source_file_stat_changed"] = manifest["source_stat_before"] != manifest["source_stat_after"]
    if manifest["source_file_stat_changed"]:
        manifest["warnings"].append("Source file metadata changed during the run; candle batches were read separately. Check provenance before interpreting combined results.")
    if not groups:
        (output / "manifest.json").write_text(json.dumps(json_safe(manifest), indent=2, allow_nan=False), encoding="utf-8")
        (output / "summary.md").write_text("# Study unavailable\n\nNo symbols could be processed. See manifest.json. No results were inferred.\n", encoding="utf-8")
        print_top_individual_sets(pd.DataFrame(), {})
        return 1
    groups, comparisons, adjusted = map(pd.DataFrame, (groups, comparisons, adjusted))
    histograms = pd.DataFrame([
        {"horizon_minutes": h, "split": split, "group": group, "bin_right_bps": right,
         "probability": mass / acc["symbols"]}
        for (h, split, group), acc in histogram_acc.items()
        for right, mass in zip(hist_edges[1:], acc["sum"])
    ], columns=["horizon_minutes", "split", "group", "bin_right_bps", "probability"])
    ew_groups, ew_comparisons = equal_weight_tables(groups, comparisons, cfg, boot_acc)
    ew_adjusted = equal_weight_adjusted(adjusted, cfg)
    summary_stats, effect_summary = build_summary_tables(groups, comparisons, cfg)
    summary_text = summary_table_text(summary_stats, effect_summary)
    tables = {"group_statistics": groups, "comparisons": comparisons, "adjusted_comparisons": adjusted,
              "equal_weight_groups": ew_groups, "equal_weight_comparisons": ew_comparisons,
              "equal_weight_adjusted": ew_adjusted,
              "summary_statistics": summary_stats, "symbol_effect_summary": effect_summary}
    for name, table in tables.items():
        table.to_csv(output / f"{name}.csv", index=False)
    make_plots(output, histograms, ew_groups, cfg)
    write_report(output, cfg, manifest, ew_groups, ew_comparisons, ew_adjusted, comparisons, summary_text)
    manifest["execution"]["elapsed_seconds"] = time.perf_counter() - started
    disabled_audits = set(AUDIT_FILES.values()) - set(audit_files.values())
    manifest["outputs"] = sorted(p.name for p in output.iterdir()
                                 if p.is_file() and p.name not in disabled_audits)
    manifest["outputs"] = sorted(set(manifest["outputs"] + ["manifest.json"]))
    (output / "manifest.json").write_text(json.dumps(json_safe(manifest), indent=2, allow_nan=False), encoding="utf-8")
    print(f"Report: {output / 'summary.md'}", flush=True)
    print(summary_text, flush=True)
    print_spot_volume_sets(groups, comparisons, cfg)
    return 1 if manifest["errors"] else 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    selection = parser.add_mutually_exclusive_group()
    selection.add_argument("--symbols", "--symbol", nargs="+", help="Limit to these spot symbols, space/comma separated; default ALL symbols")
    selection.add_argument("--all-symbols", action="store_true", help="Every symbol in the local spot 5m store (default)")
    parser.add_argument("--start", help="UTC signal availability start (inclusive); default earliest selected history")
    parser.add_argument("--end", help="UTC signal availability end (exclusive); default includes latest completed selected candle")
    parser.add_argument("--lookback-days", type=float, default=30)
    percentile = parser.add_mutually_exclusive_group()
    percentile.add_argument("--percentile", type=float, default=None, help="Percent scale: 99.5 means top 0.5%%")
    percentile.add_argument("--quantile", type=float, default=None, help="Fraction scale: .995 means top 0.5%%")
    parser.add_argument("--horizons", default="1,5,15,30,60", help="Literal minutes; nonmultiples of 5 reported unavailable")
    parser.add_argument("--volatility-minutes", type=int, default=60)
    parser.add_argument("--block-days", type=int, default=1)
    parser.add_argument("--bootstrap-reps", type=int, default=1000)
    parser.add_argument("--seed", type=int, default=1729)
    parser.add_argument("--workers", type=int, default=10, help="Parallel symbol processes; 0=automatic (up to 2), 1=serial")
    parser.add_argument("--min-group", type=int, default=20)
    parser.add_argument("--min-blocks", type=int, default=10)
    parser.add_argument("--min-event-blocks", type=int, default=5)
    parser.add_argument("--min-stratum-baseline", type=int, default=5)
    parser.add_argument("--material-bps", type=float, default=1, help="Descriptive magnitude yardstick; not a trading-cost model")
    parser.add_argument("--data-dir", type=Path, default=ROOT / "Strategies" / "data" / "spot", help="Existing SPOT candle root")
    parser.add_argument("--output-dir", type=Path, default=ROOT / "regime research" / "output" / "spot_volume_return_study")
    parser.add_argument("--save-audits", type=str.lower, choices=("true", "false"), default="false",
                        help="Save signal_audit.csv.gz and outcome_audit.csv.gz (default: false)")
    parser.add_argument("--as-of", help="Frozen UTC observation time for completion checks; default current UTC")
    args = parser.parse_args(argv)
    try:
        quantile = args.quantile if args.quantile is not None else percentile_to_quantile(99.5 if args.percentile is None else args.percentile)
        effective_workers(args.workers, 1)
        symbols = None if args.symbols is None else [s.strip().upper() for item in args.symbols for s in item.split(",") if s.strip()]
        if symbols == []:
            raise ValueError("No symbols supplied")
        as_of = utc(args.as_of) if args.as_of else pd.Timestamp.now(tz="UTC")
        start, end = resolve_study_dates(args.data_dir, symbols, args.start, args.end, as_of)
        cfg = Config(start=start, end=end, quantile=quantile, save_audits=args.save_audits == "true",
                     horizons=tuple(sorted(set(int(h.strip()) for h in args.horizons.split(",")))),
                     **{k: getattr(args, k) for k in ("lookback_days", "volatility_minutes", "block_days", "bootstrap_reps",
                         "seed", "min_group", "min_blocks", "min_event_blocks", "min_stratum_baseline", "material_bps")})
        cfg.validate()
        print(f"UTC signal window: [{cfg.start}, {cfg.end}); shared split: {cfg.split}", flush=True)
        original = list(sys.argv[1:] if argv is None else argv)
        if args.as_of is None:
            original += ["--as-of", str(as_of)]
        # Pin inferred dates in the report's reproduction command, even if the
        # source later gains more history. No-date invocations remain dynamic.
        if args.start is None:
            original += ["--start", str(cfg.start)]
        if args.end is None:
            original += ["--end", str(cfg.end)]
        command = "python 'regime research/spot_volume_return_study.py' " + " ".join("'" + token.replace("'", "''") + "'" for token in original)
        return run_study(cfg, symbols, args.data_dir, args.output_dir, as_of, command, workers=args.workers)
    except (ValueError, FileNotFoundError) as exc:
        parser.error(str(exc))
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
