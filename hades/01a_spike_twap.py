#!/usr/bin/env python3
"""Research long TWAP entries following benchmark spikes and altcoin high retests.

The upper-tail counterpart to 01_crash_twap.py: BTC/ETH rolling returns must
reach a positive threshold, and subsequent altcoin daily highs must reach the
spike-window high less the configured tolerance. The eligible universe, breadth,
late admissions, equal-notional long entry slices and exits are unchanged.

Run with no arguments for the mirrored parameter sweep, or --single-config
for CSV exports. Outputs are isolated under regime research/output/spike_twap.
Only parameter sets with at least 100 closed trades are published.
For direct comparison, the shared historical schema keeps crash_* column names;
alt_crash_low and alt_crash_low_date denote the spike-window high and its date.
This is a standalone backtest, not a Crash TWAP live/dashboard producer.
"""

from __future__ import annotations

import importlib

research = importlib.import_module("01_crash_twap")


def main(argv: list[str] | None = None) -> int:
    return research.main(argv, config_type=research.SpikeStudyConfig)


if __name__ == "__main__":
    raise SystemExit(main())
