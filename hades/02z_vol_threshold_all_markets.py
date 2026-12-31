#!/usr/bin/env python3
"""Long realized-volatility threshold research pooled across all batch markets.

One strategy is one threshold/horizon/signal-mode/crossing parameter set across
the market universe. Enter long at the completed event-day close and preserve
the original per-market signal and inclusive cooldown rules. Apply the minimum
closed-trade count after pooling markets, including individually small samples.

Edit Sweep settings and run with no arguments (or ``sweep``). Writes a separate
DuckDB artifact, grouped CSV and console performance table. Research only.
"""

from __future__ import annotations

from typing import Sequence

from core import dip_study
from core.dip_market_groups import VolThresholdMarketGroupSweep


class Sweep(VolThresholdMarketGroupSweep):
    DATA_DIR = dip_study.DEFAULT_DATA_DIR
    BATCHES_DB = dip_study.RESEARCH_PROFILE.batch_db
    SYMBOL = None  # All distinct batch symbols; optionally restrict the universe.
    THRESHOLDS = (0.10, 0.15, 0.20)  # Fractions, not percentages.
    HORIZON_DAYS = (30, 60, 90, 120)
    MIN_CLOSED_TRADES = 41  # Applied to the pooled parameter set; 0 disables it.
    TRADE_NOTIONAL = 100.0  # USDT per signal, independently in every market.
    SIGNAL_MODE = "day-close"  # "day-close" or "intraday-max".
    CROSSINGS_ONLY = False
    SIGNAL_MODES = None  # Optional tuple of signal modes.
    CROSSINGS_OPTIONS = None  # Optional tuple of crossing settings.
    SOURCE_CUTOFF_UTC = None  # Last completed 5m bar at run start.
    OUTPUT_DIR = dip_study.OUTPUT_DIR
    ARTIFACT_OUTPUT_FILENAME = "vol_threshold_all_markets_parameter_sweep.duckdb"
    EVALUATIONS_PER_BATCH = 32
    MAX_CANDIDATES_PER_BATCH = 20_000
    MAX_WORKERS = 20
    STREAM_QUEUE_SIZE = 2
    CANDLE_BATCH_SIZE = 10

    @property
    def analysis(self) -> str:
        return "vol-threshold"


def main() -> None:
    Sweep().main()


def cli_main(argv: Sequence[str] | None = None) -> int:
    return dip_study.cli_main(argv, sweep=Sweep())


if __name__ == "__main__":
    raise SystemExit(cli_main())
