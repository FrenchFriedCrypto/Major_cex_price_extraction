"""Canonical primary pages for each registered research application."""

from core.study_catalog import STUDY_CATALOG

PRIMARY_PAGES = (
    ("overview", "Overview"),
    ("results", "Strategy Results"),
    ("compare", "Compare"),
    ("trades", "Raw Trades"),
    ("notes", "Notes / Shortlist"),
)


def research_pages(app_id, pages=PRIMARY_PAGES):
    return {
        key: {"label": label, "href": f"/research/{app_id}/{key}"}
        for key, label in pages
    }


RESEARCH_APPS = {
    app_id: {"label": study.label, "href": f"/research/{app_id}/overview", "pages": research_pages(app_id)}
    for app_id, study in STUDY_CATALOG.items()
}

# The existing routers import these names. All render the same navigation registry.
SPIKESCOPE_PAGES = RESEARCH_APPS["spikescope"]["pages"]
LOW_VOLATILITY_PAGES = RESEARCH_APPS["low-volatility"]["pages"]
DIP_PAGES = RESEARCH_APPS["dip"]["pages"]
CRASH_TWAP_PAGES = RESEARCH_APPS["crash-twap"]["pages"]

SPIKESCOPE_ROOT = RESEARCH_APPS["spikescope"]["href"]
SPIKESCOPE_API_ROOT = "/api/research/spikescope"
LOW_VOLATILITY_API_ROOT = "/api/research/low-volatility"
