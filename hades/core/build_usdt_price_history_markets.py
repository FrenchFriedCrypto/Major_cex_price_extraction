#!/usr/bin/env python3
"""Index USDT markets with stored Binance Spot and USD-M Futures candles.

Run this after price-history updates to refresh ``usdt_price_history_markets.json``.
The index is based on completed local DuckDB candle stores, so delisted markets
with retained history are included. No exchange API call or candle scan is used.
"""

from __future__ import annotations

import argparse
import json
import sys
from datetime import datetime, timezone
from pathlib import Path


RESEARCH_DIR = Path(__file__).resolve().parent
PROJECT_ROOT = RESEARCH_DIR.parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from lib_candle import (  # noqa: E402
    DEFAULT_DATA_DIR,
    SUPPORTED_INTERVALS,
    db_path_for_interval,
    open_database_for_read,
)


DEFAULT_OUTPUT = RESEARCH_DIR / "usdt_price_history_markets.json"
DEFAULT_SPOT_DATA_DIR = DEFAULT_DATA_DIR / "spot"


def index_market(data_dir: Path) -> tuple[dict[str, list[str]], list[str]]:
    """Map each stored USDT symbol to timeframes with at least one candle."""
    markets: dict[str, list[str]] = {}
    scanned_intervals: list[str] = []
    for interval in SUPPORTED_INTERVALS:
        if not db_path_for_interval(interval, data_dir=data_dir).is_file():
            continue
        connection = open_database_for_read(interval, data_dir=data_dir)
        try:
            # symbol_state is the candle store's maintained per-symbol index.
            symbols = connection.execute(
                """SELECT symbol FROM symbol_state
                   WHERE row_count > 0
                     AND length(symbol) > 4
                     AND ends_with(symbol, 'USDT')
                   ORDER BY symbol"""
            ).fetchall()
        finally:
            connection.close()
        scanned_intervals.append(interval)
        for (symbol,) in symbols:
            markets.setdefault(symbol, []).append(interval)

    if not scanned_intervals:
        raise FileNotFoundError(f"No completed price-history DuckDB files in {data_dir / 'duckdb'}")
    return dict(sorted(markets.items())), scanned_intervals


def build_snapshot(futures_data_dir: Path, spot_data_dir: Path) -> dict[str, object]:
    futures, futures_intervals = index_market(futures_data_dir)
    spot, spot_intervals = index_market(spot_data_dir)
    return {
        "schema_version": 1,
        "generated_at_utc": datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z"),
        "sources": {
            "futures": {"data_dir": str(futures_data_dir.resolve()), "intervals": futures_intervals},
            "spot": {"data_dir": str(spot_data_dir.resolve()), "intervals": spot_intervals},
        },
        "markets": {"futures": futures, "spot": spot},
    }


def publish_snapshot(snapshot: dict[str, object], output: Path) -> None:
    """Write the index to its final destination."""
    output.parent.mkdir(parents=True, exist_ok=True)
    with output.open("w", encoding="utf-8", newline="\n") as handle:
        json.dump(snapshot, handle, ensure_ascii=False, indent=2)
        handle.write("\n")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--futures-data-dir", type=Path, default=DEFAULT_DATA_DIR)
    parser.add_argument("--spot-data-dir", type=Path, default=DEFAULT_SPOT_DATA_DIR)
    parser.add_argument("--output", type=Path, default=DEFAULT_OUTPUT)
    args = parser.parse_args()

    snapshot = build_snapshot(args.futures_data_dir, args.spot_data_dir)
    publish_snapshot(snapshot, args.output)
    print(f"Saved {len(snapshot['markets']['spot'])} Spot and "
          f"{len(snapshot['markets']['futures'])} Futures USDT markets to {args.output}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
