#!/usr/bin/env python3
"""Study short Futures USDT-pair returns after unusually high realized volatility.

This independent upper-tail producer uses the shared volatility research core
and historical batch/Futures daily-history eligibility universe. Local completed
daily candles are read through its own bulk loader. The 180-day sample standard
deviation of daily log returns, annualized by sqrt(365), is ranked against
earlier valid windows only after at least 360 prior windows.
Default percentile cutoffs are 97, 95, 90, and 85 (top 3%, 5%, 10%, and 15%).
A spike qualifies when its percentile rank is >= the cutoff. Ties count as <=
in the empirical rank, exactly as in the low-volatility study. This is a high
volatility regime signal, not a day-over-day increase or a threshold crossing.

Short positions sell at the signal day's close and buy back at the scheduled
exit day's close. Gross return is 100 * (1 - exit close / entry close), measured
over the same configured horizons. MAE uses daily highs after entry through
exit, with independent overlap suppression for each horizon. Fees, funding,
leverage and liquidation are not modeled. Incomplete
outcomes remain open and are excluded from return statistics. The DuckDB sweep
stores ranked histories, forward returns, selection decisions, canonical trades
and parameter results. Only the short-specific DuckDB and consolidated sweep JSON
are published; individual history/event CSVs and summary JSONs are not generated.
Each volatility window, prior-history requirement, percentile and forward horizon
defines one strategy across all markets. Trades are pooled for strategy statistics,
while signal selection, overlap suppression and baselines remain symbol-specific.
The final terminal summary reports the strategy count and the ten highest-mean
all-market strategy sets, including their median completed-trade returns.
Short trade, run, event and parameter-trade IDs are distinct from the long
study and use compact 20-character hashes.

Example: python "regime research/hades/03b_high_volotile_short.py" --symbol BTCUSDT
Use --percentile-threshold 95 for the top 5%, or --help for all sweep options.
"""

from __future__ import annotations

import sys
from contextlib import closing
from datetime import datetime
from pathlib import Path
from typing import Sequence

import pandas as pd

RESEARCH_DIR = Path(__file__).resolve().parent
PROJECT_ROOT = RESEARCH_DIR.parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))
if str(RESEARCH_DIR) not in sys.path:
    sys.path.insert(0, str(RESEARCH_DIR))
from lib_candle import open_database_for_read  # noqa: E402

from core import volatility_study  # noqa: E402


def load_research_histories(
    symbols: Sequence[str], data_dir: Path, cutoff: datetime,
) -> dict[str, pd.DataFrame]:
    """Read the upper-tail study's completed daily OHLC independently."""
    cutoff_utc = pd.Timestamp(cutoff)
    if cutoff_utc.tzinfo is None:
        raise ValueError("cutoff must be timezone-aware")
    end = cutoff_utc.tz_convert("UTC").normalize().tz_localize(None).to_pydatetime()
    if not symbols:
        return {}
    with closing(open_database_for_read("1d", data_dir=data_dir)) as connection:
        raw = connection.execute("""
            SELECT symbol, open_time AS "Open time", open AS "Open", high AS "High",
                   low AS "Low", close AS "Close"
            FROM candles WHERE symbol IN (SELECT unnest(?::VARCHAR[])) AND open_time < ?
            ORDER BY symbol, open_time
        """, [list(symbols), end]).fetchdf()
    print(f"Daily data loaded:   {len(raw):,} candles across {raw['symbol'].nunique():,} symbols", flush=True)
    return {symbol: rows.drop(columns="symbol").reset_index(drop=True)
            for symbol, rows in raw.groupby("symbol", sort=False)}


def main(argv: list[str] | None = None) -> int:
    return volatility_study.run_sweep(
        argv, study=volatility_study.VOLATILITY_SPIKE_SHORT_STUDY,
        history_loader=load_research_histories,
    )


if __name__ == "__main__":
    raise SystemExit(main())
