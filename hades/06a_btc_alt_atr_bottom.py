#!/usr/bin/env python3
"""Bottom-ATR counterpart of 06_btc_alt_atr.py.

Rank BTC daily raw ATR from lowest to highest, preserving the original
lookbacks, hold periods, positive-ATR requirement and pooled long trades.
Artifacts use a distinct methodology and filename; no live trades are placed.
"""

import importlib

research = importlib.import_module("06_btc_alt_atr")


def main(argv=None) -> int:
    return research.main(argv, rank_tail="bottom")


if __name__ == "__main__":
    raise SystemExit(main())
