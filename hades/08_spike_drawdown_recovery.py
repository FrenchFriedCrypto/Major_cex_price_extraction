#!/usr/bin/env python3
"""Read-only 1d futures spike, fixed-peak drawdown and trigger-return event study.

Times are UTC candle END boundaries. See spike_drawdown_recovery_methodology.md.
The universe is the distinct symbol union across all batches in the crypto
batches.db's batch_top_symbols table; batch dates do not restrict price history.
The final individual-set ranking uses causal spike-entry trades, with sweep
rankings restricted to the validation split.
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
import math
import sqlite3
import subprocess
import sys
import uuid
from collections import defaultdict
from contextlib import closing
from dataclasses import dataclass
from datetime import datetime, timezone
from itertools import product
from pathlib import Path

import duckdb
import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
RESEARCH_DIR = Path(__file__).resolve().parent
if str(RESEARCH_DIR) not in sys.path:
    sys.path.insert(0, str(RESEARCH_DIR))
from lib_candle import (  # noqa: E402
    DEFAULT_DATA_DIR, db_path_for_interval, list_symbols, load_raw_candles,
    normalize_symbol, open_database_for_read,
)
from source_profile import resolve_profile  # noqa: E402
from core.parameter_preview import print_top_individual_sets  # noqa: E402
from core.spike_drawdown_storage import EVENT_COLUMNS, SpikeTradeOutput, publish_artifact  # noqa: E402

INTERVAL = "1d"
BAR = pd.Timedelta(1, unit="D")
BAR_NS = BAR.value
DEFAULT_GRID = {
    "spike_pct": [40, 50, 60], "window_days": [5, 7, 10],
    "dip_days": [150, 180, 270], "min_dip_pct": [ 30, 50, 70],
}
VERSION = "3.0"
PRIMARY_METRIC = "terminal_return_mean"
PRIMARY_RETURN_REFERENCE = "trigger_close"
PROJECT_ROOT = ROOT
RESEARCH_PROFILE = resolve_profile("crypto")
BATCHES_DB = RESEARCH_PROFILE.batch_db
OUTPUT = PROJECT_ROOT / "regime research" / "output" / "spike_drawdown_recovery"
SUMMARY_COLUMNS = [
    "scope", "config_id", "split", "symbols", "triggers", "finalized_peaks",
    "eligible_drawdown", "eligible_recovery", "censored", "invalid",
    "suppressed_candidates", "purged_events", "depth_filter_excluded", "nonoverlap_events", "dip_mean", "dip_median",
    "dip_std", "dip_min", "dip_max", "dip_p10", "dip_p25", "dip_p75",
    "dip_p90", "time_to_trough_mean_days", "time_to_trough_median_days",
    "time_to_trough_std_days", "time_to_trough_min_days", "time_to_trough_max_days",
    "time_to_trough_p10_days", "time_to_trough_p25_days", "time_to_trough_p75_days",
    "time_to_trough_p90_days",
    *[f"dip_ge_{x}_n" for x in range(10, 100, 10)],
    *[f"dip_ge_{x}_rate" for x in range(10, 100, 10)],
    "terminal_success", "terminal_failure", "terminal_rate", "any_success",
    "any_failure", "any_rate", "after_trough_success", "after_trough_rate",
    "terminal_return_mean", "terminal_return_median", "terminal_return_std",
    "terminal_return_min", "terminal_return_max", "terminal_return_p10",
    "terminal_return_p25", "terminal_return_p75", "terminal_return_p90",
    "peak_terminal_success", "peak_terminal_failure", "peak_terminal_rate",
    *[f"peak_terminal_return_{stat}" for stat in ("mean", "median", "std", "min", "max", "p10", "p25", "p75", "p90")],
    "ci_low", "ci_high", "ci_status",
]
QUALITY_COLUMNS = ["symbol", "source_kind", "stored_rows", "completed_rows", "valid_completed_rows", "invalid_rows", "gaps",
                   "duplicate_rows", "triggers", "no_usable_events", "failure",
                   "incomplete_followup", "lifecycle_boundary", "internal_gap",
                   "missing_target", "invalid_ohlc", "missing_peak_window"]


class ResearchError(RuntimeError):
    """Actionable research or source-integrity failure."""


def stamp(value: str | pd.Timestamp | None) -> pd.Timestamp | None:
    if value is None:
        return None
    try:
        t = pd.Timestamp(value)
        if pd.isna(t):
            raise ValueError()
        return t.tz_localize("UTC") if t.tzinfo is None else t.tz_convert("UTC")
    except (ValueError, TypeError, OverflowError) as exc:
        raise argparse.ArgumentTypeError(f"Invalid UTC timestamp: {value}") from exc


def iso(ns: int | None) -> str | None:
    return None if ns is None else pd.Timestamp(ns, tz="UTC").isoformat()


def days_ns(days: int) -> int:
    if days <= 0 or (duration_ns := pd.Timedelta(days, unit="D").value) % BAR_NS:
        raise ResearchError(f"Durations must be positive whole {INTERVAL} intervals")
    return duration_ns


def signature(path: Path) -> list[dict]:
    result = []
    for p in (path, Path(str(path) + ".wal")):
        try:
            s = p.stat()
            result.append({"path": str(p), "size": s.st_size,
                           "mtime_ns": s.st_mtime_ns, "inode": s.st_ino})
        except FileNotFoundError:
            result.append({"path": str(p), "missing": True})
    return result


def assert_source(path: Path, expected: list[dict]) -> None:
    if signature(path) != expected:
        raise ResearchError("Source database or WAL changed during the run; discard this run "
                            "and retry after the candle updater finishes.")


@dataclass
class Candles:
    symbol: str
    t: np.ndarray
    o: np.ndarray
    h: np.ndarray
    low: np.ndarray
    c: np.ndarray
    valid: np.ndarray
    quality: dict

    def index(self, target: int) -> int | None:
        i = int(np.searchsorted(self.t, target))
        return i if i < len(self.t) and self.t[i] == target else None

    def coverage(self, start: int, end: int, asof: int, *, endpoint: bool = True) -> str:
        """Require all daily boundaries in (start,end], including a valid endpoint."""
        if end <= start:
            return "invalid_window"
        if end > asof:
            return "incomplete_followup"
        if not len(self.t) or start < self.t[0] or end > self.t[-1]:
            return "lifecycle_boundary"
        left = int(np.searchsorted(self.t, start, side="right"))
        right = int(np.searchsorted(self.t, end, side="right"))
        expected = (end - start) // BAR_NS
        if right - left != expected:
            if endpoint and self.index(end) is None:
                return "missing_target"
            return "internal_gap"
        if not self.valid[left:right].all():
            return "invalid_ohlc"
        return "eligible"


def prepare(raw: pd.DataFrame, symbol: str, asof: pd.Timestamp) -> Candles:
    quality = dict.fromkeys(QUALITY_COLUMNS, 0)
    quality.update(symbol=symbol, source_kind="canonical",
                   stored_rows=len(raw), failure="")
    if raw.empty:
        return Candles(symbol, np.array([], dtype=np.int64), *[np.array([], dtype=float) for _ in range(4)],
                       np.array([], dtype=bool), quality)
    times = pd.to_datetime(raw["Open time"], utc=True).dt.as_unit("ns").astype("int64").to_numpy() + BAR_NS
    if np.any(np.diff(times) == 0):
        quality["duplicate_rows"] = int(np.sum(np.diff(times) == 0))
        raise ResearchError(f"{symbol}: duplicate candle timestamps ({quality['duplicate_rows']}); repair source")
    if np.any(np.diff(times) < 0):
        raise ResearchError(f"{symbol}: candle timestamps are not sorted")
    values = raw[["Open", "High", "Low", "Close"]].to_numpy(dtype=float)
    closes = pd.to_datetime(raw["Close time"], utc=True).dt.as_unit("ns").astype("int64").to_numpy()
    valid = (np.isfinite(values).all(axis=1) & (values > 0).all(axis=1)
             & (values[:, 1] >= values[:, [0, 2, 3]].max(axis=1))
             & (values[:, 2] <= values[:, [0, 1, 3]].min(axis=1))
             & (times % BAR_NS == 0) & (closes == times - 1_000_000_000))
    complete = times <= asof.value
    quality["invalid_rows"] = int((~valid).sum())
    quality["completed_rows"] = int(complete.sum())
    quality["valid_completed_rows"] = int((valid & complete).sum())
    times, values, valid = times[complete], values[complete], valid[complete]
    quality["gaps"] = int(np.sum(np.diff(times) != BAR_NS))
    return Candles(symbol, times, values[:, 0], values[:, 1], values[:, 2],
                   values[:, 3], valid, quality)


def config_id(spike: float, window: int, dip: int, depth: float | None,
              recovery_days: int = 270) -> str:
    base = f"s{spike:g}_w{window}_d{dip}_f{'none' if depth is None else f'{depth:g}'}"
    return base if recovery_days == 270 else f"{base}_r{recovery_days}"


def detect(c: Candles, spike: float, window: int, start: int, end: int) -> tuple[list[dict], int]:
    """Transition detector with a frozen low and suppression independent of labels."""
    n = days_ns(window) // BAR_NS
    if len(c.t) <= n:
        return [], 0
    # Moving minimum of preceding n bars. An earliest tie is numpy argmin's default.
    view = np.lib.stride_tricks.sliding_window_view(c.low[:-1], n)
    low_local = np.argmin(view, axis=1)
    indices = np.arange(n, len(c.t))
    anchor = indices - n + low_local
    gaps = np.r_[False, np.diff(c.t) != BAR_NS]
    bad_prefix = np.r_[0, np.cumsum((~c.valid).astype(np.int32))]
    gap_prefix = np.r_[0, np.cumsum(gaps.astype(np.int32))]
    contiguous = ((bad_prefix[indices + 1] - bad_prefix[indices - n] == 0)
                  & (gap_prefix[indices + 1] - gap_prefix[indices - n + 1] == 0))
    qualifying = contiguous & (c.h[indices] >= c.low[anchor] * (1 + spike / 100))
    out: list[dict] = []
    suppressed = 0
    armed = True
    suppressed_until = -1
    first_evaluable = True
    for k, i in enumerate(indices):
        if not contiguous[k]:
            continue  # Missing or invalid data cannot rearm an episode.
        yes = bool(qualifying[k])
        if i <= suppressed_until:
            if yes and start <= c.t[i] < end:
                suppressed += 1
            continue
        if not yes:
            armed = True
        elif armed:
            j = int(anchor[k])
            if start <= c.t[i] < end:
                out.append({"symbol": c.symbol, "anchor_index": j, "trigger_index": int(i),
                            "anchor_low_time": iso(int(c.t[j])), "anchor_low_price": float(c.low[j]),
                            "trigger_time": iso(int(c.t[i])), "trigger_high": float(c.h[i]),
                            "trigger_close": float(c.c[i]),
                            "rally_window_end": iso(int(c.t[j] + days_ns(window))),
                            "peak_known_time": iso(int(c.t[j] + days_ns(window))),
                            "left_boundary_onset_uncertain": first_evaluable})
            suppressed_until = int(np.searchsorted(c.t, c.t[j] + days_ns(window), side="right") - 1)
            armed = False
        first_evaluable = False
    return out, suppressed


def label(c: Candles, event: dict, dip_days: int, recovery_days: int, asof: int) -> dict:
    row = dict(event)
    j, i = row.pop("anchor_index"), row.pop("trigger_index")
    low_t, trigger_t = int(c.t[j]), int(c.t[i])
    peak_end = pd.Timestamp(row["rally_window_end"]).value
    deadline = trigger_t + days_ns(recovery_days)
    row.update(peak_time=None, peak_price=None, peak_status=None, dip_known_time=None,
               trough_time=None, trough_price=None, time_to_trough_days=None,
               signed_peak_to_trough_pct=None, dip_depth_pct=None, dip_status="unavailable_peak",
               deadline=iso(deadline), terminal_close=None, terminal_return_vs_peak_pct=None,
               terminal_return_vs_trigger_close_pct=None, terminal_above_trigger_close=None, terminal_above_peak=None,
               terminal_status="unavailable_peak", any_reclaim=None,
               first_reclaim_time=None, days_to_first_reclaim=None,
               first_reclaim_before_trough=None, reclaim_after_trough=None,
               recovery_status="unavailable_peak", paired_eligible=False)
    status = c.coverage(low_t, peak_end, asof, endpoint=False)
    row["peak_status"] = status
    if status != "eligible":
        row["peak_status"] = "missing_peak_window" if status in ("internal_gap", "missing_target") else status
        return row
    stop = c.index(peak_end)
    assert stop is not None
    peak_i = j + 1 + int(np.argmax(c.h[j + 1:stop + 1]))
    peak_t, peak = int(c.t[peak_i]), float(c.h[peak_i])
    dip_end = peak_t + days_ns(dip_days)
    row.update(peak_time=iso(peak_t), peak_price=peak, peak_status="eligible",
               dip_known_time=iso(dip_end))
    dip_status = c.coverage(peak_t, dip_end, asof)
    row["dip_status"] = dip_status
    if dip_status == "eligible":
        dip_stop = c.index(dip_end)
        assert dip_stop is not None
        trough_i = peak_i + 1 + int(np.argmin(c.low[peak_i + 1:dip_stop + 1]))
        trough = float(c.low[trough_i])
        row.update(trough_time=iso(int(c.t[trough_i])), trough_price=trough,
                   time_to_trough_days=(c.t[trough_i] - peak_t) / days_ns(1),
                   signed_peak_to_trough_pct=100 * (trough / peak - 1),
                   dip_depth_pct=max(0.0, 100 * (1 - trough / peak)))
    if deadline <= peak_t:
        row["terminal_status"] = "deadline_not_after_peak"
        row["recovery_status"] = "deadline_not_after_peak"
        return row
    terminal_i = c.index(deadline)
    if deadline > asof:
        terminal_status = "incomplete_followup"
    elif terminal_i is None:
        terminal_status = "lifecycle_boundary" if deadline > c.t[-1] else "missing_target"
    elif not c.valid[terminal_i]:
        terminal_status = "invalid_ohlc"
    else:
        terminal_status = "eligible"
        terminal = float(c.c[terminal_i])
        row.update(terminal_close=terminal, terminal_above_peak=terminal > peak,
                   terminal_above_trigger_close=terminal > row["trigger_close"],
                   terminal_return_vs_peak_pct=100 * (terminal / peak - 1),
                   terminal_return_vs_trigger_close_pct=100 * (terminal / row["trigger_close"] - 1))
    row["terminal_status"] = terminal_status
    recovery_status = c.coverage(peak_t, deadline, asof)
    row["recovery_status"] = recovery_status
    if recovery_status == "eligible" and terminal_status == "eligible":
        row["paired_eligible"] = True
    # Partial hits are retained for audit but never counted in the primary complete-case statistics.
    right = int(np.searchsorted(c.t, min(deadline, asof), side="right"))
    later = np.arange(peak_i + 1, right)
    hits = later[c.valid[later] & (c.h[later] > peak)]
    if len(hits):
        first = int(hits[0])
        row["any_reclaim"] = True
        row["first_reclaim_time"] = iso(int(c.t[first]))
        row["days_to_first_reclaim"] = (c.t[first] - peak_t) / days_ns(1)
    elif row["paired_eligible"]:
        row["any_reclaim"] = False
    if row["dip_status"] == "eligible" and row["paired_eligible"]:
        trough_t = pd.Timestamp(row["trough_time"]).value
        row["first_reclaim_before_trough"] = bool(len(hits) and c.t[hits[0]] < trough_t)
        row["reclaim_after_trough"] = bool(np.any(c.t[hits] > trough_t))
    return row


def split_boundaries(start: int, end: int) -> dict[str, tuple[int, int]]:
    width = end - start
    a = start + (width * 60 // 100 // BAR_NS) * BAR_NS
    b = start + (width * 80 // 100 // BAR_NS) * BAR_NS
    return {"development": (start, a), "validation": (a, b),
            "holdout": (b, end)}


def assign_split(trigger: int, splits: dict[str, tuple[int, int]]) -> str:
    return next((name for name, (lo, hi) in splits.items() if lo <= trigger < hi), "outside")


def is_purged(row: dict, split: str, splits: dict[str, tuple[int, int]]) -> bool:
    if split not in splits:
        return True
    end = splits[split][1]
    return any(pd.Timestamp(row[key]).value >= end for key in
               ("peak_known_time", "dip_known_time", "deadline") if row.get(key))


def mark_nonoverlap(rows: list[dict], dip_days: int, recovery_days: int) -> None:
    last: dict[str, int] = {}
    for row in sorted(rows, key=lambda x: (x["symbol"], x["trigger_time"])):
        anchor = pd.Timestamp(row["anchor_low_time"]).value
        accept = anchor > last.get(row["symbol"], -1)
        row["nonoverlap"] = accept
        if accept:
            last[row["symbol"]] = max(
                pd.Timestamp(row["rally_window_end"]).value + days_ns(dip_days),
                pd.Timestamp(row["trigger_time"]).value + days_ns(recovery_days))


def pct_stats(values: list[float], prefix: str) -> dict:
    if not values:
        return {f"{prefix}_{k}": None for k in
                ("mean", "median", "std", "min", "max", "p10", "p25", "p75", "p90")}
    v = np.asarray(values, dtype=float)
    return {f"{prefix}_mean": float(v.mean()), f"{prefix}_median": float(np.median(v)),
            f"{prefix}_std": float(v.std(ddof=1)) if len(v) > 1 else None,
            f"{prefix}_min": float(v.min()), f"{prefix}_max": float(v.max()),
            **{f"{prefix}_p{p}": float(np.percentile(v, p)) for p in (10, 25, 75, 90)}}


def block_interval(rows: list[dict], seed: int, repetitions: int, block_days: int,
                   minimum_blocks: int = 5, minimum_events: int = 30) -> tuple[float | None, float | None, str]:
    """Calendar-block confidence interval for mean trigger-close return (percentage points)."""
    eligible = [r for r in rows if r.get("paired_eligible") and not r.get("purged")
                and r.get("depth_filter_pass", True)]
    if len(eligible) < minimum_events:
        return None, None, "insufficient_events"
    block_ns = days_ns(block_days)
    groups: dict[int, list[float]] = defaultdict(list)
    for row in eligible:
        groups[pd.Timestamp(row["trigger_time"]).value // block_ns].append(float(row["terminal_return_vs_trigger_close_pct"]))
    keys = sorted(groups)
    if len(keys) < minimum_blocks:
        return None, None, "insufficient_calendar_blocks"
    rng = np.random.default_rng(seed)
    sums = np.array([sum(groups[k]) for k in keys])
    counts = np.array([len(groups[k]) for k in keys])
    samples = rng.integers(0, len(keys), size=(repetitions, len(keys)))
    means = sums[samples].sum(axis=1) / counts[samples].sum(axis=1)
    lo, hi = np.percentile(means, [2.5, 97.5])
    return float(lo), float(hi), "calendar_block_bootstrap"


def summarize(rows: list[dict], scope: str, config: str, split: str,
              seed: int, repetitions: int, block_days: int) -> dict:
    # Depth-filter failures do not enter conditional summaries.
    selected = [r for r in rows if r.get("depth_filter_pass", True) and not r.get("purged")]
    dips = [float(r["dip_depth_pct"]) for r in selected if r.get("dip_status") == "eligible"]
    paired = [r for r in selected if r.get("paired_eligible")]
    returns = [float(r["terminal_return_vs_trigger_close_pct"]) for r in paired]
    peak_returns = [float(r["terminal_return_vs_peak_pct"]) for r in paired]
    terminal_hits = sum(bool(r["terminal_above_trigger_close"]) for r in paired)
    peak_hits = sum(bool(r["terminal_above_peak"]) for r in paired)
    any_hits = sum(bool(r["any_reclaim"]) for r in paired)
    after = [r for r in paired if r.get("dip_status") == "eligible"]
    low, high, ci_status = block_interval(paired, seed, repetitions, block_days)
    out = {"scope": scope, "config_id": config, "split": split,
           "symbols": len({r["symbol"] for r in paired}), "triggers": len(rows),
           "finalized_peaks": sum(r.get("peak_status") == "eligible" for r in selected),
           "eligible_drawdown": len(dips), "eligible_recovery": len(paired),
           "censored": sum(any(r.get(k) in ("incomplete_followup", "lifecycle_boundary")
                               for k in ("peak_status", "dip_status", "recovery_status")) for r in selected),
           "invalid": sum(any(r.get(k) in ("invalid_ohlc", "missing_peak_window", "internal_gap", "missing_target")
                              for k in ("peak_status", "dip_status", "recovery_status")) for r in selected),
           "suppressed_candidates": sum(int(r.get("suppressed_candidates", 0)) for r in rows),
           "purged_events": sum(bool(r.get("purged")) for r in rows),
           "depth_filter_excluded": sum(not r.get("depth_filter_pass", True) for r in rows),
           "nonoverlap_events": sum(bool(r.get("nonoverlap")) for r in selected),
           "terminal_success": terminal_hits, "terminal_failure": len(paired) - terminal_hits,
           "terminal_rate": terminal_hits / len(paired) if paired else None,
           "peak_terminal_success": peak_hits, "peak_terminal_failure": len(paired) - peak_hits,
           "peak_terminal_rate": peak_hits / len(paired) if paired else None,
           "any_success": any_hits, "any_failure": len(paired) - any_hits,
           "any_rate": any_hits / len(paired) if paired else None,
           "after_trough_success": sum(bool(r["reclaim_after_trough"]) for r in after),
           "after_trough_rate": sum(bool(r["reclaim_after_trough"]) for r in after) / len(after) if after else None,
           "ci_low": low, "ci_high": high, "ci_status": ci_status}
    out.update(pct_stats(dips, "dip"))
    out.update(pct_stats(returns, "terminal_return"))
    out.update(pct_stats(peak_returns, "peak_terminal_return"))
    times = [float(r["time_to_trough_days"]) for r in selected if r.get("dip_status") == "eligible"]
    timing = pct_stats(times, "time_to_trough")
    out.update({f"{key}_days": value for key, value in timing.items()})
    for x in range(10, 100, 10):
        n = sum(d >= x for d in dips)
        out[f"dip_ge_{x}_n"] = n
        out[f"dip_ge_{x}_rate"] = n / len(dips) if dips else None
    return out


def depth_table(rows: list[dict], config: str, split: str) -> list[dict]:
    result = []
    for lo in range(0, 100, 10):
        hi = lo + 10
        cohort = [
            r for r in rows if r.get("dip_status") == "eligible" and r.get("paired_eligible")
            and not r.get("purged") and r.get("depth_filter_pass", True)
            and lo <= r["dip_depth_pct"] and (r["dip_depth_pct"] <= hi if hi == 100 else r["dip_depth_pct"] < hi)]
        hits = sum(bool(r["terminal_above_trigger_close"]) for r in cohort)
        returns = [float(r["terminal_return_vs_trigger_close_pct"]) for r in cohort]
        result.append({"config_id": config, "split": split, "depth_band": f"[{lo},{hi}{']' if hi == 100 else ')'}",
                       "eligible": len(cohort), "success": hits, "failure": len(cohort) - hits,
                       "terminal_rate": hits / len(cohort) if cohort else None,
                       "terminal_return_mean": float(np.mean(returns)) if returns else None,
                       "terminal_return_median": float(np.median(returns)) if returns else None,
                       "peak_terminal_rate": sum(bool(r["terminal_above_peak"]) for r in cohort) / len(cohort) if cohort else None,
                       "any_rate": sum(bool(r["any_reclaim"]) for r in cohort) / len(cohort) if cohort else None})
    return result


def candidate_grid(path: Path | None) -> list[tuple[float, int, int, float | None]]:
    """Expand only the explicitly configured parameter values."""
    try:
        grid = DEFAULT_GRID if path is None else json.loads(path.read_text(encoding="utf-8"))
    except json.JSONDecodeError as exc:
        raise ResearchError(f"Invalid grid JSON: {exc}") from exc
    if set(grid) != set(DEFAULT_GRID) or any(not isinstance(v, list) or not v for v in grid.values()):
        raise ResearchError(f"Grid JSON must contain nonempty lists: {', '.join(DEFAULT_GRID)}")
    result = []
    for spike, window, dip, depth in product(*(grid[k] for k in DEFAULT_GRID)):
        if type(spike) not in (int, float) or not math.isfinite(spike) or not 0 < spike < 1000:
            raise ResearchError("Spike percentages must be positive and below 1000")
        if type(window) is not int or type(dip) is not int:
            raise ResearchError("Grid durations must be whole days")
        days_ns(window)
        days_ns(dip)
        if depth is not None and (type(depth) not in (int, float) or
                                  not math.isfinite(depth) or not 0 <= depth <= 100):
            raise ResearchError("Minimum dip percentages must be null or in [0,100]")
        result.append((float(spike), window, dip, None if depth is None else float(depth)))
    return sorted(set(result), key=lambda x: (x[0], x[1], x[2], -1 if x[3] is None else x[3]))


def choose(results: list[dict], min_dev: int, min_dev_symbols: int,
           min_val: int, min_val_symbols: int) -> dict:
    by = {(r["config_id"], r["split"]): r for r in results}
    eligible = []
    for (config, split), val in by.items():
        if split != "validation":
            continue
        dev = by.get((config, "development"), {})
        if (dev.get("eligible_recovery", 0) >= min_dev and dev.get("symbols", 0) >= min_dev_symbols
                and val["eligible_recovery"] >= min_val and val["symbols"] >= min_val_symbols
                and val.get("quarters", 0) >= 2 and val[PRIMARY_METRIC] is not None):
            eligible.append(val)
    if not eligible:
        return {"selected_config_id": None, "supported_selection": False,
                "reason": "No candidate met fixed development/validation event, symbol, and quarter minimums"}
    winner = min(eligible, key=lambda r: (-r[PRIMARY_METRIC], -r["eligible_recovery"], r["config_id"]))
    concerns = []
    if winner.get("ci_status") != "calendar_block_bootstrap":
        concerns.append("calendar-block interval unavailable")
    if winner.get("largest_symbol_share") is not None and winner["largest_symbol_share"] > .30:
        concerns.append("more than 30% of observations from one symbol")
    if winner.get("neighbor_return_std_pct") is not None and winner["neighbor_return_std_pct"] > 15:
        concerns.append("neighboring mean returns vary by more than 15 percentage points")
    return {"selected_config_id": winner["config_id"], "supported_selection": True,
            "reason": "Highest validation mean trigger-close return among prequalified candidates; ties by support then configuration ID",
            "validation_mean_return_pct": winner[PRIMARY_METRIC],
            "validation_rate": winner["terminal_rate"], "validation_n": winner["eligible_recovery"],
            "exploratory": bool(concerns), "stability_concerns": concerns}


def write_csv(path: Path, rows: list[dict], columns: list[str]) -> None:
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=columns, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)


def write_json(path: Path, value: object) -> None:
    path.write_text(json.dumps(value, indent=2, sort_keys=True, default=str) + "\n", encoding="utf-8")


def plot_outputs(folder: Path, rows: list[dict], depth_rows: list[dict]) -> None:
    dips = [r["dip_depth_pct"] for r in rows if r.get("dip_status") == "eligible"
            and not r.get("purged") and r.get("depth_filter_pass", True)]
    fig, axes = plt.subplots(1, 2, figsize=(12, 4))
    if dips:
        axes[0].hist(dips, bins=np.arange(0, 105, 5), density=True)
        axes[1].step(np.sort(dips), np.arange(1, len(dips) + 1) / len(dips), where="post")
    axes[0].set(xlabel="Positive dip depth (%)", ylabel="Density", title=f"Drawdown distribution (n={len(dips)})")
    axes[1].set(xlabel="Positive dip depth (%)", ylabel="Cumulative fraction", title="Empirical CDF")
    fig.tight_layout()
    fig.savefig(folder / "drawdown_distribution.png", dpi=140)
    plt.close(fig)
    fig, (ax, rates_ax) = plt.subplots(2, 1, figsize=(10, 7), sharex=True)
    x = np.arange(len(depth_rows))
    values = [r["terminal_return_mean"] if r["terminal_return_mean"] is not None else np.nan for r in depth_rows]
    ax.bar(x, values)
    ax.axhline(0, color="black", linewidth=.8)
    ax.set(ylabel="Mean terminal return vs trigger close (%)")
    for i, row in enumerate(depth_rows):
        y = 0 if np.isnan(values[i]) else values[i]
        ax.text(i, y, f"n={row['eligible']}", ha="center", va="bottom" if y >= 0 else "top", fontsize=8)
    ax.margins(y=.15)
    for key, name, offset in (("terminal_rate", "Above trigger close", -.2),
                              ("peak_terminal_rate", "Above peak", .2)):
        rates_ax.bar(x + offset, [r[key] if r[key] is not None else np.nan for r in depth_rows],
                     width=.4, label=name)
    rates_ax.set_xticks(x, [r["depth_band"] for r in depth_rows], rotation=45)
    rates_ax.set(xlabel="Dip depth band (%)", ylabel="Terminal success fraction", ylim=(0, 1))
    rates_ax.legend()
    fig.tight_layout()
    fig.savefig(folder / "depth_recovery.png", dpi=140)
    plt.close(fig)


def event_path_plot(folder: Path, examples: list[tuple[Candles, dict]]) -> None:
    for index, (c, r) in enumerate(examples[:3], 1):
        lo = pd.Timestamp(r["anchor_low_time"]).value - days_ns(2)
        hi = min(pd.Timestamp(r["deadline"]).value, c.t[-1])
        mask = (c.t >= lo) & (c.t <= hi)
        if not mask.any():
            continue
        fig, ax = plt.subplots(figsize=(12, 4))
        ax.plot(pd.to_datetime(c.t[mask], utc=True), c.c[mask], linewidth=.7, label=f"{INTERVAL} close")
        for key, label_, color in (("anchor_low_time", "low", "green"),
                                   ("trigger_time", "trigger", "orange"),
                                   ("rally_window_end", "window end", "purple"),
                                   ("peak_time", "peak", "red"),
                                   ("trough_time", "trough", "brown"),
                                   ("deadline", "deadline", "black")):
            if r.get(key):
                ax.axvline(pd.Timestamp(r[key]), color=color, alpha=.7, label=label_)
        ax.set(title=f"{r['symbol']} {r['event_id']}", ylabel="Price")
        ax.legend(ncol=3, fontsize=8)
        fig.tight_layout()
        fig.savefig(folder / f"event_path_{index}.png", dpi=140)
        plt.close(fig)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=(
        f"Read-only {INTERVAL} futures wick event study. A trigger uses the minimum of preceding completed "
        "bars; same-candle low/high is excluded. The bounded peak is known at anchor low + spike "
        "window. Dip is measured from peak; primary appreciation is measured from trigger close "
        "to the exact close at trigger + recovery days. "
        f"UTC end boundaries are open time + {INTERVAL}; unfinished bars are excluded."))
    parser.add_argument("workflow", nargs="?", choices=("study", "sweep"), default="study")
    parser.add_argument("--symbols", help="Comma-separated subset of batch_top_symbols; default all batch symbols with daily candles")
    parser.add_argument("--batches-db", type=Path, default=BATCHES_DB,
                        help="Crypto SQLite batch database; default repository batches.db")
    parser.add_argument("--start", type=stamp, help="Inclusive UTC trigger-time analysis boundary")
    parser.add_argument("--end", type=stamp, help="Exclusive UTC trigger-time analysis boundary")
    parser.add_argument("--data-root", type=Path, default=DEFAULT_DATA_DIR,
                        help=f"Futures data root containing duckdb/klines_{INTERVAL}.duckdb")
    parser.add_argument("--as-of", type=stamp, help="Explicit UTC availability cutoff; default current UTC")
    parser.add_argument("--output-dir", type=Path, default=OUTPUT, help="Parent for new atomic run directory")
    parser.add_argument("--spike-pct", type=float, default=50)
    parser.add_argument("--window-days", type=int, default=7, help="Low-to-high window; 7 days = 7 daily intervals")
    parser.add_argument("--dip-days", type=int, default=180, help="Complete deepest-dip window from peak")
    parser.add_argument("--recovery-days", type=int, default=270, help="Exact terminal deadline from first trigger")
    parser.add_argument("--grid-file", type=Path,
                        help="JSON object with spike_pct/window_days/dip_days/min_dip_pct lists; "
                             "only listed combinations are evaluated (null depth means no filter)")
    parser.add_argument("--seed", type=int, default=20261023)
    parser.add_argument("--bootstrap-repetitions", type=int, default=1000)
    parser.add_argument("--block-days", type=int, default=300, help="Synchronized calendar bootstrap block length")
    parser.add_argument("--min-dev-events", type=int, default=100)
    parser.add_argument("--min-dev-symbols", type=int, default=10)
    parser.add_argument("--min-val-events", type=int, default=30)
    parser.add_argument("--min-val-symbols", type=int, default=5)
    parser.add_argument("--dry-run", action="store_true", help="Sweep scope/grid preflight without labels or outputs")
    args = parser.parse_args(argv)
    if not math.isfinite(args.spike_pct) or args.spike_pct <= 0 or args.spike_pct >= 1000:
        parser.error("--spike-pct must be in (0,1000)")
    for key in ("window_days", "dip_days", "recovery_days", "block_days"):
        try:
            days_ns(getattr(args, key))
        except ResearchError as exc:
            parser.error(f"--{key.replace('_','-')}: {exc}")
    for key in ("bootstrap_repetitions", "min_dev_events", "min_dev_symbols", "min_val_events", "min_val_symbols"):
        if getattr(args, key) <= 0:
            parser.error(f"--{key.replace('_','-')} must be positive")
    if args.seed < 0:
        parser.error("--seed must be nonnegative")
    if args.block_days < max(270, args.recovery_days, args.dip_days + args.window_days):
        parser.error("--block-days must cover the longest peak/dip or recovery overlap")
    if args.start and args.end and args.start >= args.end:
        parser.error("--start must precede --end")
    if args.workflow == "sweep" and args.recovery_days != 270:
        parser.error("Sweep ranking fixes recovery at 270 days")
    if args.dry_run and args.workflow != "sweep":
        parser.error("--dry-run applies only to sweep")
    if args.grid_file and args.workflow != "sweep":
        parser.error("--grid-file applies only to sweep")
    return args


def load_batch_symbols(path: Path) -> list[str]:
    """Read the distinct membership union, never modifying or creating SQLite data."""
    try:
        path = RESEARCH_PROFILE.require_batch_database(path)
        if not path.is_file():
            raise FileNotFoundError(f"Batch database not found: {path}")
        with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as con:
            rows = con.execute("SELECT DISTINCT symbol FROM batch_top_symbols ORDER BY symbol").fetchall()
        symbols = sorted({normalize_symbol(row[0]) for row in rows})
    except (sqlite3.Error, ValueError) as exc:
        raise ResearchError(f"Cannot read batch_top_symbols from {path}: {exc}") from exc
    if not symbols:
        raise ResearchError(f"No symbols in batch_top_symbols in {path}")
    return symbols


def select_batch_symbols(batch_symbols: list[str], requested: str | None) -> list[str]:
    if not requested:
        return batch_symbols
    try:
        selected = {normalize_symbol(token) for token in requested.split(",")}
    except ValueError as exc:
        raise ResearchError(str(exc)) from exc
    outside = sorted(selected - set(batch_symbols))
    if outside:
        raise ResearchError("Requested symbols outside batches.db: " + ", ".join(outside))
    return sorted(selected)


def read_scope(args: argparse.Namespace, source: Path, identity: list[dict],
               batch_symbols: list[str]) -> tuple[list[str], int, int, list[str]]:
    selected = select_batch_symbols(batch_symbols, args.symbols)
    assert_source(source, identity)
    con = open_database_for_read(INTERVAL, data_dir=args.data_root)
    try:
        stored = set(list_symbols(INTERVAL, data_dir=args.data_root, connection=con))
        requested = sorted(set(selected) & stored)
        missing = sorted(set(selected) - stored)
        if missing:
            message = "Batch symbols absent from daily futures store: " + ", ".join(missing)
            if args.symbols:
                raise ResearchError(message)
            print("WARNING: " + message, file=sys.stderr)
        if not requested:
            raise ResearchError("No batch symbols have stored daily candles")
        first, last = con.execute("SELECT min(open_time), max(open_time) FROM candles WHERE "
                                  "symbol IN (SELECT unnest(?))", [requested]).fetchone()
        if first is None:
            raise ResearchError("No stored candles for batch symbols")
        data_start = pd.Timestamp(first, tz="UTC").value + BAR_NS
        data_end = pd.Timestamp(last, tz="UTC").value + BAR_NS * 2
        start = args.start.value if args.start else data_start
        end = args.end.value if args.end else min(data_end, args.as_of.value + BAR_NS)
        if end <= start:
            raise ResearchError("No analysis interval remains after the UTC as-of cutoff")
        return requested, start, end, missing
    finally:
        con.close()
        assert_source(source, identity)


def load_source_candles(con: duckdb.DuckDBPyConnection, symbol: str,
                        data_root: Path) -> pd.DataFrame:
    return load_raw_candles(INTERVAL, symbol, data_dir=data_root, connection=con)


def load_source_histories(con: duckdb.DuckDBPyConnection, symbols: list[str]) -> dict[str, pd.DataFrame]:
    """Read the selected daily histories together, including quality evidence."""
    raw = con.execute("""
        SELECT symbol, open_time AS "Open time", open AS "Open", high AS "High",
               low AS "Low", close AS "Close", volume AS "Volume", close_time AS "Close time"
        FROM candles WHERE symbol IN (SELECT unnest(?::VARCHAR[])) ORDER BY symbol, open_time
    """, [symbols]).fetchdf()
    print(f"Daily data loaded:   {len(raw):,} candles across {raw['symbol'].nunique():,} symbols", flush=True)
    empty = raw.iloc[:0].drop(columns="symbol")
    histories = {symbol: rows.drop(columns="symbol").reset_index(drop=True)
                 for symbol, rows in raw.groupby("symbol", sort=False)}
    return {symbol: histories.get(symbol, empty.copy()) for symbol in symbols}


def evaluate_symbol(c: Candles, configurations: list[tuple], start: int, end: int,
                    asof: int, splits: dict | None, allowed_splits: set[str],
                    recovery_days: int = 270) -> tuple[list[dict], dict]:
    rows: list[dict] = []
    cache: dict[tuple[float, int], tuple[list[dict], int]] = {}
    label_cache: dict[tuple[float, int, int, str], dict] = {}
    for spike, window, dip, depth in configurations:
        key = (spike, window)
        if key not in cache:
            cache[key] = detect(c, spike, window, start, end)
        events, suppressed = cache[key]
        ident = config_id(spike, window, dip, depth, recovery_days)
        for e in events:
            split = assign_split(pd.Timestamp(e["trigger_time"]).value, splits) if splits else "all"
            if split not in allowed_splits:
                continue
            label_key = (spike, window, dip, e["trigger_time"])
            if label_key not in label_cache:
                label_cache[label_key] = label(c, e, dip, recovery_days, asof)
            r = dict(label_cache[label_key])
            r.update(config_id=ident, spike_pct=spike, window_days=window, dip_days=dip,
                     recovery_days=recovery_days, min_dip_pct=depth, split=split,
                     event_id=hashlib.sha256(f"{ident}|{c.symbol}|{e['trigger_time']}".encode()).hexdigest()[:20],
                     selected=False,
                     depth_filter_pass=(depth is None or
                                        (r["dip_status"] == "eligible" and
                                         pd.Timestamp(r["dip_known_time"]) < pd.Timestamp(r["deadline"]) and
                                         r["dip_depth_pct"] >= depth)),
                     suppressed_candidates=0,
                     purged=is_purged(r, split, splits) if splits else False)
            rows.append(r)
        # Suppression is a configuration-level count, not multiplied across events.
        if rows and events:
            next((r for r in rows if r["config_id"] == ident), {})["suppressed_candidates"] = suppressed
    for spike, window, dip, depth in configurations:
        subset = [r for r in rows if r["config_id"] == config_id(spike, window, dip, depth, recovery_days)]
        mark_nonoverlap(subset, dip, recovery_days)
    c.quality["triggers"] = len({(r["symbol"], r["trigger_time"]) for r in rows})
    c.quality["no_usable_events"] = int(not rows)
    for r in rows:
        for key in ("peak_status", "dip_status", "recovery_status"):
            status = r.get(key)
            if status in c.quality:
                c.quality[status] += 1
    return rows, c.quality


def score_candidates(rows: list[dict], grid: list[tuple], args: argparse.Namespace) -> list[dict]:
    result = []
    for params in grid:
        ident = config_id(*params)
        for split in ("development", "validation"):
            sample = [r for r in rows if r["config_id"] == ident and r["split"] == split]
            score = summarize(sample, "candidate", ident, split, args.seed,
                              args.bootstrap_repetitions, args.block_days)
            eligible = [r for r in sample if r.get("paired_eligible") and r.get("depth_filter_pass")
                        and not r.get("purged")]
            quarters = {(pd.Timestamp(r["trigger_time"]).year,
                         (pd.Timestamp(r["trigger_time"]).month - 1) // 3) for r in eligible}
            by_symbol = defaultdict(int)
            for r in eligible:
                by_symbol[r["symbol"]] += 1
            score.update(spike_pct=params[0], window_days=params[1], dip_days=params[2],
                         min_dip_pct=params[3], quarters=len(quarters),
                         largest_symbol_share=max(by_symbol.values()) / len(eligible) if eligible else None)
            result.append(score)
    values = {i: sorted({p[i] for p in grid}, key=lambda x: -1 if x is None else x)
              for i in range(4)}
    validation = {r["config_id"]: r for r in result if r["split"] == "validation"}
    for row in result:
        params = (row["spike_pct"], row["window_days"], row["dip_days"], row["min_dip_pct"])
        neighbors, neighbor_returns = [], []
        for dimension in range(4):
            ix = values[dimension].index(params[dimension])
            for neighbor_ix in (ix - 1, ix + 1):
                if 0 <= neighbor_ix < len(values[dimension]):
                    other = list(params)
                    other[dimension] = values[dimension][neighbor_ix]
                    candidate = validation.get(config_id(*other))
                    if candidate and candidate["terminal_rate"] is not None:
                        neighbors.append(candidate["terminal_rate"])
                    if candidate and candidate[PRIMARY_METRIC] is not None:
                        neighbor_returns.append(candidate[PRIMARY_METRIC])
        row["neighbor_count"] = len(neighbors)
        row["neighbor_mean_rate"] = float(np.mean(neighbors)) if neighbors else None
        row["neighbor_rate_std"] = float(np.std(neighbors)) if len(neighbors) > 1 else None
        row["neighbor_mean_return_pct"] = float(np.mean(neighbor_returns)) if neighbor_returns else None
        row["neighbor_return_std_pct"] = float(np.std(neighbor_returns)) if len(neighbor_returns) > 1 else None
    return result


def summary_tables(rows: list[dict], args: argparse.Namespace) -> tuple[list[dict], list[dict], list[dict], list[dict], list[dict]]:
    summary, per_symbol, cohorts, nonoverlap, depths = [], [], [], [], []
    groups = sorted({(r["config_id"], r["split"]) for r in rows})
    for config, split in groups:
        sample = [r for r in rows if r["config_id"] == config and r["split"] == split]
        summary.append(summarize(sample, "event_weighted", config, split,
                                 args.seed, args.bootstrap_repetitions, args.block_days))
        depths.extend(depth_table(sample, config, split))
        symbols = sorted({r["symbol"] for r in sample})
        symbol_scores = []
        for symbol in symbols:
            s = summarize([r for r in sample if r["symbol"] == symbol], "symbol", config,
                          split, args.seed, args.bootstrap_repetitions, args.block_days)
            s["symbol"] = symbol
            per_symbol.append(s)
            if s["terminal_rate"] is not None:
                symbol_scores.append(s)
        summary.append({"scope": "equal_symbol_weighted", "config_id": config, "split": split,
                        "symbols": len(symbol_scores),
                        "eligible_recovery": sum(s["eligible_recovery"] for s in symbol_scores),
                        "terminal_rate": float(np.mean([s["terminal_rate"] for s in symbol_scores])) if symbol_scores else None,
                        "terminal_return_mean": float(np.mean([s["terminal_return_mean"] for s in symbol_scores])) if symbol_scores else None,
                        "peak_terminal_rate": float(np.mean([s["peak_terminal_rate"] for s in symbol_scores])) if symbol_scores else None,
                        "peak_terminal_return_mean": float(np.mean([s["peak_terminal_return_mean"] for s in symbol_scores])) if symbol_scores else None,
                        "any_rate": float(np.mean([s["any_rate"] for s in symbol_scores])) if symbol_scores else None,
                        "ci_status": "unavailable_equal_symbol_interval"})
        quarter_groups: dict[str, list[dict]] = defaultdict(list)
        for r in sample:
            t = pd.Timestamp(r["trigger_time"])
            quarter_groups[f"{t.year}Q{(t.month - 1) // 3 + 1}"].append(r)
        for quarter, qrows in sorted(quarter_groups.items()):
            score = summarize(qrows, "calendar_quarter", config, split,
                              args.seed, args.bootstrap_repetitions, args.block_days)
            score["quarter"] = quarter
            cohorts.append(score)
        nonoverlap.append(summarize([r for r in sample if r.get("nonoverlap")],
                                    "nonoverlap", config, split, args.seed,
                                    args.bootstrap_repetitions, args.block_days))
    return summary, per_symbol, cohorts, nonoverlap, depths


def collect(args: argparse.Namespace, symbols: list[str], grid: list[tuple],
            start: int, end: int, source: Path, identity: list[dict],
            splits: dict | None, allowed: set[str], recovery_days: int,
            examples: list[tuple[Candles, dict]] | None = None,
            trade_output: SpikeTradeOutput | None = None) -> tuple[list[dict], list[dict]]:
    rows, qualities = [], []
    if trade_output is not None:
        trade_output.admit(grid, allowed)
    con = open_database_for_read(INTERVAL, data_dir=args.data_root)
    try:
        assert_source(source, identity)
        histories = load_source_histories(con, symbols)
        assert_source(source, identity)
        for number, symbol in enumerate(symbols, 1):
            assert_source(source, identity)
            try:
                raw = histories.pop(symbol)
                c = prepare(raw, symbol, args.as_of)
                symbol_rows, quality = evaluate_symbol(c, grid, start, end, args.as_of.value,
                                                       splits, allowed, recovery_days)
                rows.extend(symbol_rows)
                qualities.append(quality)
                if trade_output is not None:
                    trade_output.record_symbol(c, symbol_rows, args.as_of.value)
                    trade_output.record_coverage(symbol, allowed, quality, c)
                if examples is not None and len(examples) < 3:
                    eligible = next((r for r in symbol_rows if r.get("dip_status") == "eligible"
                                     and r.get("paired_eligible") and r.get("depth_filter_pass", True)
                                     and not r.get("purged")), None)
                    if eligible:
                        examples.append((c, eligible))
            except ResearchError as exc:
                if "duplicate candle" in str(exc):
                    qualities.append({**dict.fromkeys(QUALITY_COLUMNS, 0), "symbol": symbol,
                                      "source_kind": "canonical",
                                      "failure": str(exc), "duplicate_rows": 1, "no_usable_events": 1})
                else:
                    qualities.append({**dict.fromkeys(QUALITY_COLUMNS, 0), "symbol": symbol,
                                      "source_kind": "canonical",
                                      "failure": str(exc), "no_usable_events": 1})
                if trade_output is not None:
                    trade_output.record_coverage(symbol, allowed, qualities[-1])
            finally:
                assert_source(source, identity)
            if number % 100 == 0 or number == len(symbols):
                print(f"{number}/{len(symbols)} symbols read", flush=True)
    finally:
        con.close()
        assert_source(source, identity)
    return rows, qualities


def report_text(manifest: dict, summary: list[dict], candidate: list[dict],
                selection: dict, quality: list[dict], partial: list[dict],
                sensitivity: list[dict]) -> str:
    primary_config_id = selection["selected_config_id"]
    primary = next((r for r in summary if r["config_id"] == primary_config_id and r["scope"] == "event_weighted"
                    and r["split"] in ("all", "holdout")), None)
    lines = [f"# Futures {INTERVAL} spike, drawdown, and recovery", "",
             f"Run mode: **{manifest['workflow']}**. As-of: **{manifest['as_of']}** UTC. "
             f"Source: `{manifest['source_path']}`. "
             f"Universe: `{manifest['batches_db_path']}` (`batch_top_symbols`, distinct symbols across all batches). "
             f"Batch universe: {manifest['batch_symbol_count']}; selected canonical symbols: {manifest['canonical_symbol_count']}; "
             f"selected batch symbols missing daily history: {len(manifest['batch_symbols_missing_candles'])}. "
             "Batch dates do not restrict the historical event dates; separate archived lifecycle IDs are excluded.", "",
             "## Primary configuration", "",
             f"Configuration: **{primary_config_id or 'None selected'}**.", "",
             "**Primary metric:** mean percentage price appreciation from the trigger candle's "
             "close to the exact deadline candle's close. Peak-relative recovery is a secondary diagnostic.", ""]
    if primary_config_id is None:
        lines += ["No configuration met the selection requirements. Candidate results and development/validation "
                  "events are retained; holdout, sensitivity calculations and primary plots were skipped.", ""]
    elif primary:
        lines += [f"In the {primary['split']} sample, {primary['triggers']} triggers had "
                  f"{primary['eligible_drawdown']} complete drawdowns and {primary['eligible_recovery']} "
                  "complete paired outcome labels.",
                  f"Mean trigger-close return (%): {primary['terminal_return_mean']}; "
                  f"median trigger-close return (%): {primary['terminal_return_median']}; "
                  f"dip median: {primary['dip_median']}; terminal close above trigger close: "
                  f"{primary['terminal_success']}/{primary['eligible_recovery']} "
                  f"({primary['terminal_rate']}); terminal close above peak: "
                  f"{primary['peak_terminal_success']}/{primary['eligible_recovery']} "
                  f"({primary['peak_terminal_rate']}); any-time peak reclaim: "
                  f"{primary['any_success']}/{primary['eligible_recovery']} ({primary['any_rate']}).", ""]
    else:
        lines += ["No qualifying event had a reportable aggregate for the primary configuration in this scope; "
                  "CSV files retain headers and quality counts.", ""]
    lines += ["## Split results", "",
              "The table uses event-weighted complete paired labels. Return and interval values are percentages; success rates are fractions.", "",
              "| Configuration | Split | Triggers | Paired n | Mean trigger return (%) | Median trigger return (%) | Positive-return rate | Above-peak rate | Any peak reclaim rate | Mean return calendar-block interval (%) |",
              "|---|---|---:|---:|---:|---:|---:|---:|---:|---|"]
    for s in summary:
        if s["scope"] != "event_weighted":
            continue
        ci = (f"[{s['ci_low']:.3f}, {s['ci_high']:.3f}]" if s.get("ci_low") is not None
              else s.get("ci_status", "unavailable"))
        lines.append(f"| {s['config_id']} | {s['split']} | {s['triggers']} | {s['eligible_recovery']} | "
                     f"{s['terminal_return_mean']} | {s['terminal_return_median']} | {s['terminal_rate']} | "
                     f"{s['peak_terminal_rate']} | {s['any_rate']} | {ci} |")
    lines += ["", "Selection is exploratory when the calendar-block interval is unavailable, concentration is high, "
              "or neighboring settings are unstable. If no candidate meets the minimum support requirements, "
              "no configuration is selected. Holdout never changes the selection.", ""]
    lines += ["## Timing and denominators", "",
              "T is the completed candle's UTC end boundary (open + 1 day); stored close is checked "
              "against end minus 1 second (the source TIMESTAMP_S convention). A 7-day window contains 7 daily intervals. The "
              "anchor is the earliest tied minimum of the preceding configured number of valid contiguous bars, "
              "excluding the trigger bar. The first qualifying transition starts an episode; "
              "new triggers are suppressed through the frozen anchor + spike window, then require a "
              "fully evaluable false condition to rearm. A first evaluable qualifying bar is "
              "flagged as onset uncertain.", "",
              "The peak is the earliest tied highest high after the anchor through the finite "
              "rally-window end, and is known only at that end. Dip uses later lows through "
              "peak + configured dip window, excluding the peak bar. Primary terminal return is "
              "100 * (deadline close / trigger close - 1), with the default deadline at trigger + 270 days. "
              "The terminal success rate counts strictly positive trigger-close returns. "
              "Secondary peak recovery uses the exact deadline close strictly above peak; any-time uses later highs strictly "
              "above peak through that deadline. The first reclaim before trough and any reclaim "
              "strictly after trough are retrospective diagnostics.", "",
              "Primary return denominators retain the complete paired cohort: a finalized peak and uninterrupted valid "
              "coverage through the exact deadline. Complete drawdowns use their own cohort. "
              "Depth tables require both complete windows and dip_known_time before deadline. "
              "Partial hits and terminal-only observations are separate audit outputs; unknown "
              "outcomes remain blank. Missing endpoints, internal gaps, invalid OHLC, missing "
              "peak windows, incomplete follow-up, and observed lifecycle boundaries are distinct.", "",
              "## Calendar selection and uncertainty", "",
              "In sweep mode common calendar boundaries are 60% development, 20% validation, "
              "20% holdout of the configured history. Events crossing a partition end in peak "
              "finalization, dip feature, or outcome window are purged. Selection uses development "
              "support and highest validation mean trigger-close appreciation, with fixed minimums; the holdout "
              "is read for the frozen choice only after selection, and skipped when none qualifies. A prior inspected "
              "all-history study makes that history exploratory rather than untouched.", "",
              f"Selection: **{primary_config_id or 'None'}**; supported: "
              f"**{selection['supported_selection']}**. {selection['reason']}.", "",
              "Confidence intervals for mean trigger-close appreciation resample synchronized trigger-calendar blocks across all symbols, "
              f"block length {manifest['block_days']} days, seed {manifest['seed']}, "
              f"{manifest['bootstrap_repetitions']} repetitions, minimum 30 events and five "
              "occupied blocks. A second 540-day block length and stricter per-symbol "
              "nonoverlap sample are supplied as sensitivity. Missing support yields unavailable "
              "intervals. Search-wide multiplicity is not corrected.", "",
              f"Per-symbol failures: **{sum(bool(q.get('failure')) for q in quality)}**. "
              f"Partial-follow-up observed reclaim hits: **{len(partial)}**.", "",
              "## Interpretation limits", "",
              "These are empirical complete-case price returns and frequencies, not guaranteed future outcomes. "
              "Mean price returns may be dominated by extreme upside events; median and percentile results are also provided. "
              "Stored ticker lifecycles may be unresolved; neither episode suppression nor "
              "per-symbol nonoverlap removes cross-symbol market dependence. Delisting and "
              "missing history may bias complete cases. Wick order inside one candle is unknown. "
              "A depth filter becomes known only at dip_known_time; trigger-close appreciation for a depth-filtered cohort "
              "is a retrospective association, not a return from an entry that could have been selected at the trigger. "
              "Any-time reclaim can also precede dip_known_time. No ex-post trough entry, same-bar "
              "fill, leverage, fees, funding, or after-cost P&L is inferred.", "",
              "## Files", "",
              "`events.csv`, `summary.csv`, `per_symbol.csv`, `cohort_summary.csv`, "
              "`nonoverlap_summary.csv`, `depth_recovery.csv`, `candidate_results.csv`, "
              "`holdout_results.csv`, `data_quality.csv`, `partial_followup.csv`, "
              "`sensitivity.csv`, plots, and `manifest.json`.", "",
              "## Reproduce", "", f"`{manifest['reproduction_command']}`", ""]
    if sensitivity:
        lines += ["Sensitivity results are in `sensitivity.csv`; these horizons did not rank candidates.", ""]
    return "\n".join(lines)


def print_performance_summary(summary: list[dict], selection: dict, args: argparse.Namespace,
                              symbol_count: int) -> None:
    """Print the event-weighted performance of the primary configuration."""
    if args.workflow == "sweep":
        configs = [selection["selected_config_id"]] if selection["selected_config_id"] is not None else []
        splits = ("development", "validation", "holdout")
    else:
        custom = config_id(args.spike_pct, args.window_days, args.dip_days, None, args.recovery_days)
        configs = [custom]
        splits = ("all",)

    by_group = {(r["config_id"], r["split"]): r for r in summary if r["scope"] == "event_weighted"}

    def percent(value: float | None, *, signed: bool = False, fraction: bool = False) -> str:
        if value is None:
            return "N/A"
        if fraction:
            value *= 100
        return f"{value:+,.2f}%" if signed else f"{value:,.2f}%"

    display = []
    for config in configs:
        role = "Selected" if args.workflow == "sweep" else "Custom"
        for split in splits:
            row = by_group.get((config, split), {})
            display.append({
                "Configuration": config,
                "Role": role,
                "Period": split,
                "Triggers": f"{row.get('triggers', 0):,}",
                "Complete": f"{row.get('eligible_recovery', 0):,}",
                "Symbols": f"{row.get('symbols', 0):,}",
                "Mean return": percent(row.get(PRIMARY_METRIC), signed=True),
                "Median return": percent(row.get("terminal_return_median"), signed=True),
                "Positive rate": percent(row.get("terminal_rate"), fraction=True),
                "Median dip": percent(row.get("dip_median")),
                "Above peak": percent(row.get("peak_terminal_rate"), fraction=True),
            })
    print(f"\nPerformance summary ({INTERVAL}, {symbol_count:,} symbols in scope)")
    print("Return = price appreciation from trigger close to deadline close; mean return is primary.")
    if display:
        print(pd.DataFrame(display).to_string(index=False))
        print("Complete = events with eligible paired outcomes; rates use this denominator.")
        print("Median dip is peak-relative and uses the complete drawdown cohort.")
    if args.workflow == "sweep":
        print(f"Selected configuration: {selection['selected_config_id'] or 'None'} ({selection['reason']})")
        if selection.get("stability_concerns"):
            print("Selection concerns: " + "; ".join(selection["stability_concerns"]))
    print()


def print_spike_entry_sets(artifact: Path, workflow: str) -> None:
    """Report actual per-symbol causal trade sets, not future dip-label cohorts."""
    with closing(duckdb.connect(str(artifact), read_only=True)) as con:
        results = con.execute("""
            SELECT s.symbol, p.spike_pct, p.window_days, p.recovery_days, p.split,
                   s.closed_count AS completed_count, s.mean_return_pct, s.median_return_pct
            FROM symbol_results s JOIN parameter_results p USING (parameter_id)
            WHERE s.status = 'available'
        """).fetchdf()
    rank_split = "validation" if workflow == "sweep" else "all"
    print(f"Individual rankings use causal trigger-close trades ({rank_split} split only).")
    print("Dip-depth and dip-window outcome labels are not separate trade identities.")
    print_top_individual_sets(results.loc[results["split"].eq(rank_split)], {
        "symbol": "Symbol",
        "spike_pct": "Spike (%)",
        "window_days": "Window (d)",
        "recovery_days": "Forward (d)",
        "split": "Split",
    }, generated_count=len(results))


def revision() -> str | None:
    try:
        return subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT,
                                       text=True, stderr=subprocess.DEVNULL).strip()
    except (OSError, subprocess.CalledProcessError):
        return None


def run(args: argparse.Namespace) -> Path | None:
    args.data_root = args.data_root.expanduser().resolve()
    args.output_dir = args.output_dir.expanduser().resolve()
    args.batches_db = args.batches_db.expanduser().resolve()
    args.as_of = args.as_of or pd.Timestamp.now(tz="UTC")
    source = db_path_for_interval(INTERVAL, data_dir=args.data_root)
    identity = signature(source)
    grid = (candidate_grid(args.grid_file) if args.workflow == "sweep"
            else [(args.spike_pct, args.window_days, args.dip_days, None)])
    if args.block_days < max(270, args.recovery_days, *(window + dip for _, window, dip, _ in grid)):
        raise ResearchError("--block-days must cover the longest grid peak/dip or recovery overlap")
    batch_symbols = load_batch_symbols(args.batches_db)
    symbols, start, end, missing_batch_symbols = read_scope(args, source, identity, batch_symbols)
    universe = {"batches_db_path": str(args.batches_db),
                "batch_symbol_count": len(batch_symbols),
                "batch_membership_sha256": hashlib.sha256(json.dumps(batch_symbols).encode()).hexdigest(),
                "batch_symbols_missing_candles": missing_batch_symbols,
                "selected_symbols": symbols}
    splits = split_boundaries(start, end) if args.workflow == "sweep" else None
    if args.dry_run:
        print(json.dumps({"workflow": "sweep", "interval": INTERVAL,
                          "primary_metric": PRIMARY_METRIC, "primary_return_reference": PRIMARY_RETURN_REFERENCE,
                          "grid_size": len(grid), "symbols": len(symbols),
                          **universe,
                          "analysis_start": iso(start), "analysis_end": iso(end),
                          "as_of": args.as_of.isoformat(),
                          "splits": {k: [iso(v[0]), iso(v[1])] for k, v in splits.items()}}, indent=2))
        return None
    args.output_dir.mkdir(parents=True, exist_ok=True)
    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "_" + uuid.uuid4().hex[:8]
    final = args.output_dir / run_id
    final.mkdir()
    trade_output = SpikeTradeOutput(symbols, grid, splits, start, end, args.recovery_days)
    try:
        argument_dict = {k: str(v) if isinstance(v, (Path, pd.Timestamp)) else v
                         for k, v in vars(args).items()}
        manifest = {"version": VERSION, "workflow": args.workflow, "interval": INTERVAL, "arguments": argument_dict,
                    "primary_metric": PRIMARY_METRIC, "primary_return_reference": PRIMARY_RETURN_REFERENCE,
                    "primary_metric_units": "percent", "terminal_rate_definition": "fraction_strictly_above_trigger_close",
                    **universe,
                    "grid": [{"spike_pct": x[0], "window_days": x[1], "dip_days": x[2],
                              "min_dip_pct": x[3], "recovery_days": args.recovery_days,
                              "config_id": config_id(*x, args.recovery_days)} for x in grid],
                    "seed": args.seed,
                    "bootstrap_repetitions": args.bootstrap_repetitions, "block_days": args.block_days,
                    "as_of": args.as_of.isoformat(), "analysis_start": iso(start), "analysis_end": iso(end),
                    "splits": {k: [iso(v[0]), iso(v[1])] for k, v in (splits or {}).items()},
                    "source_path": str(source), "source_identity_before": identity,
                    "canonical_symbol_count": len(symbols),
                    "archive_lifecycle_count": 0,
                    "archive_lifecycle_ids": [],
                    "versions": {"python": sys.version.split()[0], "duckdb": duckdb.__version__,
                                 "numpy": np.__version__, "pandas": pd.__version__,
                                 "matplotlib": matplotlib.__version__}, "code_revision": revision(),
                    "script_sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
                    "reproduction_command": "python \"regime research/hades/08_spike_drawdown_recovery.py\" "
                    + ("sweep" if args.workflow == "sweep" else "study")
                    + f" --as-of {args.as_of.isoformat()}"
                    + (f" --start {args.start.isoformat()}" if args.start else "")
                    + (f" --end {args.end.isoformat()}" if args.end else "")
                    + (f" --symbols {args.symbols}" if args.symbols else "")
                    + (f" --grid-file \"{args.grid_file}\"" if args.grid_file else "")
                    + f" --data-root \"{args.data_root}\" --batches-db \"{args.batches_db}\" --seed {args.seed}"}
        write_json(final / "manifest.json", manifest)  # Boundaries fixed before scoring.
        examples: list[tuple[Candles, dict]] = []
        if args.workflow == "study":
            rows, quality = collect(args, symbols, grid, start, end, source, identity,
                                    None, {"all"}, args.recovery_days, examples, trade_output)
            primary_config = grid[0]
            candidate = []
            selection = {"selected_config_id": config_id(*primary_config, args.recovery_days), "supported_selection": False,
                         "reason": "Descriptive study; no parameter selection"}
        else:
            rows, quality = collect(args, symbols, grid, start, end, source, identity,
                                    splits, {"development", "validation"}, 270, trade_output=trade_output)
            candidate = score_candidates(rows, grid, args)
            selection = choose(candidate, args.min_dev_events, args.min_dev_symbols,
                               args.min_val_events, args.min_val_symbols)
            selection.update(primary_metric=PRIMARY_METRIC, primary_return_reference=PRIMARY_RETURN_REFERENCE)
            write_json(final / "selected_parameters.json", selection)  # Freeze before holdout read.
            primary_config = None
            if selection["selected_config_id"] is not None:
                primary_config = next(x for x in grid if config_id(*x) == selection["selected_config_id"])
                holdout, _ = collect(args, symbols, [primary_config], start, end, source, identity,
                                     splits, {"holdout"}, 270, examples, trade_output)
                rows += holdout
                # Keep first-pass quality counts; the second read is solely frozen holdout scoring.
        selection.update(primary_metric=PRIMARY_METRIC, primary_return_reference=PRIMARY_RETURN_REFERENCE)
        write_json(final / "selected_parameters.json", selection)
        for r in rows:
            r["selected"] = r["config_id"] == selection["selected_config_id"]
        rows.sort(key=lambda r: (r["config_id"], r["symbol"], r["trigger_time"]))
        quality.sort(key=lambda r: r["symbol"])
        assert_source(source, identity)
        if not any(q.get("valid_completed_rows", 0) for q in quality):
            write_csv(final / "data_quality.csv", quality, QUALITY_COLUMNS)
            raise ResearchError("No usable inputs")
        primary_config_id = selection["selected_config_id"]
        summary_rows = [r for r in rows if r["config_id"] == primary_config_id]
        summary, per_symbol, cohort, nonoverlap, depths = summary_tables(summary_rows, args)
        partial = [r for r in rows if r.get("any_reclaim") is True and not r.get("paired_eligible")]
        terminal_only = [r for r in rows if r.get("terminal_status") == "eligible" and not r.get("paired_eligible")]
        sensitivity = []
        for horizon in (240, 300) if primary_config is not None else ():
            # Separate labels and horizon-specific purging. Never used for ranking.
            sensitivity_rows, _ = collect(args, symbols, [primary_config], start, end, source,
                                          identity, splits, {"development", "validation", "holdout"}
                                          if splits else {"all"}, horizon)
            for split in (splits or {"all": (start, end)}):
                sample = [r for r in sensitivity_rows if r["split"] == split]
                s = summarize(sample, "horizon_sensitivity", primary_config_id, split, args.seed,
                              args.bootstrap_repetitions, args.block_days)
                s["horizon_days"] = horizon
                sensitivity.append(s)
        uncertainty_sensitivity = []
        if primary_config is not None:
            for split in (splits or {"all": (start, end)}):
                sample = [r for r in summary_rows if r["split"] == split]
                for block_length in (args.block_days, 540):
                    low, high, status = block_interval(sample, args.seed, args.bootstrap_repetitions,
                                                       block_length)
                    uncertainty_sensitivity.append({"config_id": primary_config_id, "split": split,
                        "block_days": block_length, "eligible_recovery": sum(bool(r.get("paired_eligible"))
                        and not r.get("purged") and r.get("depth_filter_pass", True) for r in sample),
                        "ci_low": low, "ci_high": high, "ci_status": status})
        write_csv(final / "events.csv", rows, EVENT_COLUMNS)
        write_csv(final / "summary.csv", summary, SUMMARY_COLUMNS)
        write_csv(final / "per_symbol.csv", per_symbol, ["symbol", *SUMMARY_COLUMNS])
        write_csv(final / "cohort_summary.csv", cohort, ["quarter", *SUMMARY_COLUMNS])
        write_csv(final / "nonoverlap_summary.csv", nonoverlap, SUMMARY_COLUMNS)
        write_csv(final / "depth_recovery.csv", depths,
                  ["config_id", "split", "depth_band", "eligible", "success", "failure", "terminal_rate",
                   "terminal_return_mean", "terminal_return_median", "peak_terminal_rate", "any_rate"])
        write_csv(final / "candidate_results.csv", candidate,
                  [*SUMMARY_COLUMNS, "spike_pct", "window_days", "dip_days", "min_dip_pct",
                   "quarters", "largest_symbol_share", "neighbor_count",
                   "neighbor_mean_rate", "neighbor_rate_std", "neighbor_mean_return_pct", "neighbor_return_std_pct"])
        write_csv(final / "holdout_results.csv",
                  [r for r in summary if r["split"] == "holdout" and r["scope"] == "event_weighted"],
                  SUMMARY_COLUMNS)
        write_csv(final / "data_quality.csv", quality, QUALITY_COLUMNS)
        write_csv(final / "partial_followup.csv", partial, EVENT_COLUMNS)
        write_csv(final / "terminal_only.csv", terminal_only, EVENT_COLUMNS)
        write_csv(final / "sensitivity.csv", sensitivity, ["horizon_days", *SUMMARY_COLUMNS])
        write_csv(final / "uncertainty_sensitivity.csv", uncertainty_sensitivity,
                  ["config_id", "split", "block_days", "eligible_recovery", "ci_low", "ci_high", "ci_status"])
        if primary_config is not None:
            plot_split = "all" if args.workflow == "study" else "holdout"
            primary_rows = [r for r in summary_rows if r["split"] == plot_split]
            plot_outputs(final, primary_rows, depth_table(primary_rows, primary_config_id, plot_split))
            event_path_plot(final, examples)
        manifest["source_identity_after"] = signature(source)
        manifest["symbol_count"] = len(symbols)
        manifest["event_rows"] = len(rows)
        manifest["symbol_failures"] = sum(bool(q.get("failure")) for q in quality)
        manifest["reproduction_command"] += (f" --spike-pct {args.spike_pct} --window-days {args.window_days}"
                                            f" --dip-days {args.dip_days} --recovery-days {args.recovery_days}"
                                            f" --bootstrap-repetitions {args.bootstrap_repetitions}"
                                            f" --block-days {args.block_days}"
                                            f" --min-dev-events {args.min_dev_events}"
                                            f" --min-dev-symbols {args.min_dev_symbols}"
                                            f" --min-val-events {args.min_val_events}"
                                            f" --min-val-symbols {args.min_val_symbols}")
        write_json(final / "manifest.json", manifest)
        (final / "report.md").write_text(report_text(manifest, summary, candidate, selection,
                                                         quality, partial, sensitivity), encoding="utf-8")
        assert_source(source, identity)
        artifact = publish_artifact(final, trade_output, manifest, selection, rows)
        print(f"Canonical spike-entry research artifact: {artifact}", flush=True)
        print_performance_summary(summary, selection, args, len(symbols))
        print_spike_entry_sets(artifact, args.workflow)
        return final
    except BaseException:
        # Direct outputs remain available for inspection when a run fails.
        raise


def main(argv: list[str] | None = None) -> int:
    try:
        result = run(parse_args(argv))
        if result:
            print(f"Completed run: {result}")
        return 0
    except (ResearchError, ValueError, OSError, duckdb.Error) as exc:
        print(f"Research failed: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
