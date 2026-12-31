"""Compatibility import for core.study_contracts."""

import sys

from core import study_contracts

sys.modules[__name__] = study_contracts
