#!/usr/bin/env python3
"""Standalone combined Crash/Spike TWAP; both directions enter long."""

from core.combined_twap_core import APPS, main as run


def main(argv=None):
    return run(APPS[0], argv)


if __name__ == "__main__":
    raise SystemExit(main())
