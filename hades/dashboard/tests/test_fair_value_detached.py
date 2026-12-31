"""Fair Value's standalone experiment has no active Hades integration."""

from fastapi.testclient import TestClient

from engine.navigation import RESEARCH_APPS
from engine.portfolio_models import APP_IDS
from simulation_fixtures import isolated_app


def test_fair_value_is_absent_from_research_live_and_simulation(tmp_path, fixed_clock):
    legacy_policy_apps = {"spikescope", "low-volatility", "dip", "crash-twap"}
    intraday_apps = {"intraday-spike", "intraday-dip-spike-combined"}
    expected = legacy_policy_apps | intraday_apps | {"combined-twap", "combined-twap-long-short"}
    standalone = {"spike-twap", "vol-threshold", "vol-threshold-directional",
                     "high-volatility-short", "spike-price-short"}
    expected |= standalone
    assert set(APP_IDS) == expected
    assert set(RESEARCH_APPS) == expected
    app = isolated_app(tmp_path, fixed_clock)
    assert not hasattr(app.state, "fair_value_research")
    assert all("fair-value" not in getattr(route, "path", "") for route in app.routes)

    with TestClient(app, base_url="http://127.0.0.1") as client:
        for route in (
            "/research/fair-value",
            "/research/fair-value/overview",
            "/research/fair-value/results",
            "/research/fair-value/compare",
            "/research/fair-value/trades",
            "/research/fair-value/notes",
            "/research/fair-value/detail/unused",
            "/research/fair-value/trade-viewer/unused",
            "/api/research/fair-value/overview",
            "/api/research/fair-value/results",
            "/api/research/fair-value/quality",
            "/api/research/fair-value/annotations/reset-shortlist",
            "/live/fair-value",
            "/api/live/fair-value/view",
            "/static/fair_value.js",
            "/static/fair_value_viewer.js",
            "/static/fair_value.css",
        ):
            assert client.get(route).status_code == 404, route

        for route in ("/research/spikescope/overview", "/live/summary", "/portfolio/settings"):
            response = client.get(route)
            assert response.status_code == 200, route
            assert "fair-value" not in response.text.lower()
            assert "fair value" not in response.text.lower()

        settings = client.get("/api/portfolio/settings").json()["data"]
        assert set(settings["fixed_policy"]["application_scope"]) == legacy_policy_apps | intraday_apps
        assert set(settings["sources"]) == expected
        # A fresh workspace has no published application configurations yet.
        assert {row["app_id"] for row in settings["applications"]} <= expected
