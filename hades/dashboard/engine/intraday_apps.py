"""Compatibility import for core.intraday_apps."""

import sys

from core import intraday_apps

sys.modules[__name__] = intraday_apps
