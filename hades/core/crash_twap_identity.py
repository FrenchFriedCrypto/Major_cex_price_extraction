"""Canonical Crash TWAP parameter ID, shared by the producer and contracts.

Keep this module free of dashboard and candle-store imports. The JSON encoding
and 20-hex digest are the producer's existing ``stable_id`` wire algorithm.
"""
from __future__ import annotations

import hashlib
import json
import math
from typing import Any, Mapping
from datetime import date

SCALAR_FIELDS = (
    "open_entry_split_days", "open_entry_delay_days", "crash_threshold",
    "crash_window_days", "crash_day_volume_top_n", "retest_window_days",
    "post_signal_candidate_window_days",
)
METHODOLOGY_VERSION = "crash-twap-1"
SOURCE_TIMEFRAME = "1d"


def identity_number(value: int | float) -> str:
    number = float(value)
    if not math.isfinite(number):
        raise ValueError("parameter identity requires finite numbers")
    return format(number, ".17g")


def parameter_id(settings: Mapping[str, Any]) -> str:
    """Return the legacy producer ID from a complete effective parameter."""
    identity = {
        "methodology_version": settings["methodology_version"],
        "source_timeframe": settings["source_timeframe"],
        "scalar": {name: identity_number(settings[name]) for name in SCALAR_FIELDS},
        "benchmark": settings["benchmark_symbol"].upper(),
        "retest_tolerance": identity_number(settings["retest_tolerance"]),
        "breadth_threshold": identity_number(settings["breadth_threshold"]),
        "forward_window_days": int(settings["forward_window_days"]),
        "altcoins": sorted(set(settings["altcoins"])),
        "exclude_symbols": sorted(set(settings["exclude_symbols"])),
        "allow_overlapping_events": bool(settings["allow_overlapping_events"]),
        "fill_missing_prices": bool(settings["fill_missing_prices"]),
        "return_mode": settings["return_mode"],
        "basket_notional": identity_number(settings["basket_notional"]),
        "include_activation_date_in_open_entry": bool(settings["include_activation_date_in_open_entry"]),
    }
    payload = json.dumps([identity], ensure_ascii=False, sort_keys=True,
                         separators=(",", ":")).encode("utf-8")
    return "crash-twap-parameter-" + hashlib.sha256(payload).hexdigest()[:20]


def config_id(settings: Mapping[str, Any]) -> str:
    """Return the producer's seven-scalar configuration ID."""
    payload = json.dumps([settings[name] for name in SCALAR_FIELDS],
                         ensure_ascii=False, sort_keys=True,
                         separators=(",", ":")).encode("utf-8")
    return "crash-twap-config-" + hashlib.sha256(payload).hexdigest()[:20]


def event_id(benchmark_symbol: str, trigger_date: date,
             crash_window_days: int, crash_threshold: float) -> str:
    # The producer stores trigger dates as YYYY-MM-DD strings before hashing.
    parts = [METHODOLOGY_VERSION, benchmark_symbol, trigger_date.isoformat(),
             crash_window_days, identity_number(crash_threshold)]
    payload = json.dumps(parts, ensure_ascii=False, sort_keys=True,
                         separators=(",", ":")).encode("utf-8")
    return "crash-twap-event-" + hashlib.sha256(payload).hexdigest()[:20]
