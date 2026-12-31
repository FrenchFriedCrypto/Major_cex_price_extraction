#!/usr/bin/env python3
"""Price Spike study, sweep and live CLI. Calculations live in core.spike_price."""

from pathlib import Path
import sys

# Also support research tools that load this numbered file directly by path.
hades = str(Path(__file__).resolve().parent)
if hades not in sys.path:
    sys.path.insert(0, hades)
from core import spike_price  # noqa: E402


def __getattr__(name):
    return getattr(spike_price, name)


if __name__ == "__main__":
    raise SystemExit(spike_price.main())

# Existing importers can override producer settings on the shared module.
sys.modules[__name__] = spike_price
