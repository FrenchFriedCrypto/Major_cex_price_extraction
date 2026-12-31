#!/usr/bin/env python3
"""Intraday dip study with one strategy per parameter set across all batch markets.

Edit Sweep settings and run with no arguments (or ``sweep``). Entries, exits and
overlap suppression are unchanged within each symbol. Each parameter set pools
all markets' selected trades, including symbols below the group trade minimum.
The separate DuckDB artifact retains source evidence plus market_group_results,
market_group_members and market_group_trades. A CSV contains the grouped metrics.
This is an independent producer: its sweep and signal implementation depend
only on the shared core modules, not on the individual-market study scripts.
"""

from __future__ import annotations

from pathlib import Path
from typing import Sequence

from core import dip_study
from core.dip_market_groups import MarketGroupSweepStore, report_market_groups


class Sweep(dip_study.IntradaySweep):
    DATA_DIR = dip_study.DEFAULT_DATA_DIR
    BATCHES_DB = dip_study.RESEARCH_PROFILE.batch_db
    SYMBOL = None  # All distinct symbols in batches.db; optionally restrict the universe.
    THRESHOLDS = (0.1, 0.15, 0.20)
    HORIZON_DAYS = (30, 60, 90, 120)
    MIN_CLOSED_TRADES = 41  # Applied to the pooled parameter set; 0 disables it.
    TRADE_NOTIONAL = 100.0  # USDT per signal, independently in every market.
    SOURCE_CUTOFF_UTC = None
    OUTPUT_DIR = dip_study.OUTPUT_DIR
    ARTIFACT_OUTPUT_FILENAME = "intraday_drop_all_markets_parameter_sweep.duckdb"
    EVALUATIONS_PER_BATCH = 32
    MAX_CANDIDATES_PER_BATCH = 20_000
    MAX_WORKERS = 20
    STREAM_QUEUE_SIZE = 2
    CANDLE_BATCH_SIZE = 10
    SUPPORTS_LIVE = False
    ANALYSIS = "intraday-drop"

    def minimum_symbol_closed_trades(self) -> int:
        return 0  # Retain every market before applying the pooled minimum.

    def create_store(self, artifact_path: Path) -> MarketGroupSweepStore:
        return MarketGroupSweepStore(artifact_path, self.MIN_CLOSED_TRADES)

    def report_results(self, artifact_path: Path, failed: int) -> None:
        report_market_groups(artifact_path)


def main() -> None:
    Sweep().main()


def cli_main(argv: Sequence[str] | None = None) -> int:
    return dip_study.cli_main(argv, sweep=Sweep())


if __name__ == "__main__":
    raise SystemExit(cli_main())
