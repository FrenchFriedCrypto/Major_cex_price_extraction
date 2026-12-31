"""Compatibility import for core.combined_twap_contracts."""

import sys

from core import combined_twap_contracts

sys.modules[__name__] = combined_twap_contracts
