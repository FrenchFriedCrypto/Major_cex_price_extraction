"""Compatibility import for core.artifacts.dip_artifacts."""

import sys

from core.artifacts import dip_artifacts

sys.modules[__name__] = dip_artifacts
