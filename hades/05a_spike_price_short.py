#!/usr/bin/env python3
"""Short-only counterpart of 05_spike_price.py.

Use the same upward price-spike signal, batch universe, horizon grid,
first-event-wins overlap rules and pooled all-market sweep. Sell at the first
strict target-hit close and cover at the scheduled forward-day close. The
gross return is 100 * (1 - exit close / entry close); adverse excursion uses
daily highs after entry through exit. Incomplete trades remain open.

Run with no arguments (or ``sweep``) for the all-symbol sweep, or ``study`` for
individual event exports. Default artifacts are isolated under
regime research/output/spike_price_short. Research only: no live evaluation,
fees, funding, leverage, or liquidation model.
"""

from __future__ import annotations

from typing import Sequence

from core import spike_price as research


def main(argv: Sequence[str] | None = None) -> int:
    return research.main(argv, short=True)


if __name__ == "__main__":
    raise SystemExit(main())
