#!/usr/bin/env python3
"""Short-only BTC ATR bottom-rank / altcoin study.

The trigger, overlap schedule, batch universe and holding periods are the
same as the corresponding long study. Enter short at the signal close,
cover at the horizon close, and calculate MAE using subsequent daily highs.
Research only; no orders, funding, fees, leverage or liquidation model.
"""

import importlib

research = importlib.import_module("06_btc_alt_atr")


def main(argv=None) -> int:
    return research.main(argv, rank_tail="bottom", position_side="short")


if __name__ == "__main__":
    raise SystemExit(main())
