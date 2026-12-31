"""Research Lab discovery and compatibility imports for market group artifacts."""

from core.study_catalog import STUDY_CATALOG
from core.artifacts.market_group_artifacts import (  # noqa: F401 - compatibility exports
    ANALYSIS_EXPERIMENTS, PARAMETER_KEYS, EXTRA_METRIC_KEYS, validate, metrics_query,
)

FILENAMES = tuple(STUDY_CATALOG[app].filename for app in (
    "dip", "intraday-dip-spike-combined", "vol-threshold", "vol-threshold-directional",
))
