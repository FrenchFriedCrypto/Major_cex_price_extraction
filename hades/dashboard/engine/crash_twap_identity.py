"""Compatibility import for core.crash_twap_identity."""

import sys

from core import crash_twap_identity

sys.modules[__name__] = crash_twap_identity
