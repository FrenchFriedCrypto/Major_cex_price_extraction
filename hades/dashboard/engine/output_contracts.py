"""Compatibility import for core.output_contracts."""

import sys

from core import output_contracts

sys.modules[__name__] = output_contracts
