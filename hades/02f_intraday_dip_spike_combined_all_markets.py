#!/usr/bin/env python3
"""Combined intraday dip/spike research pooled across all batch markets.

One strategy is one threshold/horizon parameter set across the market universe.
Both signal types share the threshold and inclusive position cooldown within
each symbol. Select the earliest touch, preferring the dip on a same-bar tie;
simultaneous positions in different markets remain independent.

Edit Sweep settings and run with no arguments (or ``sweep``). The separate
DuckDB artifact retains symbol evidence and market-group results, members and
trades. A CSV and console table report the pooled performance. No live workflow.
This producer uses the shared core signal and grouping implementations directly;
the individual-market dip, spike and combined study scripts are not required.
"""

from __future__ import annotations

from pathlib import Path
from typing import Sequence

from core import dip_study
from core.dip_market_groups import CombinedMarketGroupSweepStore, report_market_groups


class Sweep(dip_study.IntradaySweep):
    DATA_DIR = dip_study.DEFAULT_DATA_DIR
    BATCHES_DB = dip_study.RESEARCH_PROFILE.batch_db
    SYMBOL = None  # All distinct batch symbols; optionally restrict the universe.
    THRESHOLDS = (0.1, 0.15, 0.20)  # Same magnitude for dip and spike.
    HORIZON_DAYS = (30, 60, 90, 120)
    MIN_CLOSED_TRADES = 41  # Applied to pooled closed trades after combined suppression.
    TRADE_NOTIONAL = 100.0  # USDT per selected signal, independently in every market.
    SOURCE_CUTOFF_UTC = None  # Last completed 5m bar at run start.
    OUTPUT_DIR = dip_study.OUTPUT_DIR
    ARTIFACT_OUTPUT_FILENAME = "intraday_dip_spike_combined_all_markets_parameter_sweep.duckdb"
    EVALUATIONS_PER_BATCH = 32
    MAX_CANDIDATES_PER_BATCH = 20_000
    MAX_WORKERS = 20
    STREAM_QUEUE_SIZE = 2
    CANDLE_BATCH_SIZE = 10
    SUPPORTS_LIVE = False
    ANALYSIS = dip_study.COMBINED_ANALYSIS

    def minimum_symbol_closed_trades(self) -> int:
        return 0  # Retain every market before applying the pooled minimum.

    def create_store(self, artifact_path: Path) -> CombinedMarketGroupSweepStore:
        return CombinedMarketGroupSweepStore(artifact_path, self.MIN_CLOSED_TRADES)

    def report_results(self, artifact_path: Path, failed: int) -> None:
        report_market_groups(artifact_path)


def main() -> None:
    Sweep().main()


def cli_main(argv: Sequence[str] | None = None) -> int:
    return dip_study.cli_main(argv, sweep=Sweep())


if __name__ == "__main__":
    raise SystemExit(cli_main())
