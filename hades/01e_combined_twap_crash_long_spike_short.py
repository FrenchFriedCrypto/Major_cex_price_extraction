#!/usr/bin/env python3
"""Standalone combined TWAP: crash enters long, spike enters short."""

from core.combined_twap_core import APPS, main as run


def main(argv=None):
    return run(APPS[1], argv)


if __name__ == "__main__":
    raise SystemExit(main())
