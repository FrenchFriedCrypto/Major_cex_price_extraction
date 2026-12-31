"""Explicit bindings for studies sharing the completed-day intraday engine."""

from core.study_catalog import STUDY_CATALOG

# Accepted analyses are a family-specific artifact and publication contract.
INTRADAY_APPS = {
    app: (STUDY_CATALOG[app].label, analyses, STUDY_CATALOG[app].filename, STUDY_CATALOG[app].environment)
    for app, analyses in {
        "dip": ("intraday-drop", "vol-threshold"),
        "intraday-spike": ("intraday-spike",),
        "intraday-dip-spike-combined": ("intraday-dip-spike-combined",),
    }.items()
}
INTRADAY_ANALYSES = frozenset({"intraday-drop", "intraday-spike", "intraday-dip-spike-combined"})


def validate_app_parameter(app_id, parameter):
    if app_id in INTRADAY_APPS and parameter.analysis not in INTRADAY_APPS[app_id][1]:
        raise ValueError("intraday parameter belongs to another application")
