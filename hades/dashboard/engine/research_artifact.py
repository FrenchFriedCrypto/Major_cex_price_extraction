"""Compatibility import for core.research_artifact."""

import sys

from core import research_artifact

sys.modules[__name__] = research_artifact
