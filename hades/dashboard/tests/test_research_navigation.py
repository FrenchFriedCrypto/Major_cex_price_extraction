"""Research app switching preserves the active primary page."""

from html.parser import HTMLParser
from urllib.parse import quote

from fastapi.testclient import TestClient

from engine.app import TEMPLATES
from engine.navigation import DIP_PAGES, RESEARCH_APPS
from simulation_fixtures import isolated_app


class ResearchLinks(HTMLParser):
    def __init__(self, html):
        super().__init__()
        self.sidebar = []
        self.active_tabs = []
        self.feed(html)

    def handle_starttag(self, tag, attrs):
        attributes = dict(attrs)
        if tag != "a":
            return
        href = attributes.get("href", "")
        classes = attributes.get("class", "").split()
        active = attributes.get("aria-current") == "page"
        if "nav-link" in classes and href.startswith("/research/"):
            self.sidebar.append((href, active))
        if "research-app-nav-link" in classes and active:
            self.active_tabs.append(href)


def assert_research_links(html, source_app, page):
    links = ResearchLinks(html)
    assert links.sidebar == [
        (entry["pages"].get(page, entry)["href"], app == source_app)
        for app, entry in RESEARCH_APPS.items()
    ]
    assert links.active_tabs == [f"/research/{source_app}/{page}"]


def test_switching_research_apps_preserves_all_primary_pages(tmp_path, fixed_clock):
    app = isolated_app(tmp_path, fixed_clock)
    with TestClient(app, base_url="http://127.0.0.1") as client:
        for source_app, entry in RESEARCH_APPS.items():
            for page in entry["pages"]:
                response = client.get(f"/research/{source_app}/{page}")
                assert response.status_code == 200, str(response.url)
                assert_research_links(response.text, source_app, page)

        # App-specific filters are not copied to other applications.
        filtered = client.get("/research/spikescope/results?symbol=TESTUSDT&page=2")
        assert_research_links(filtered.text, "spikescope", "results")

        # Entering Research from Live still opens the app's Overview.
        live = client.get("/live/overview")
        assert live.status_code == 200
        assert ResearchLinks(live.text).sidebar == [
            (f"/research/{app}/overview", False) for app in RESEARCH_APPS
        ]


def test_switching_from_child_pages_uses_strategy_results(tmp_path, fixed_clock):
    tokens = {
        "spikescope": "TESTUSDT|7|10|2",
        "low-volatility": "TESTUSDT|7|3|10|2",
        "dip": "TESTUSDT|intraday-drop|0.1|2|-|-",
        "crash-twap": "crash-twap-parameter-" + "0" * 20,
    }
    app = isolated_app(tmp_path, fixed_clock)
    with TestClient(app, base_url="http://127.0.0.1") as client:
        for source_app, token in tokens.items():
            for child in ("detail", "trade-viewer"):
                # Dip detail requires a populated artifact; its shell is checked below.
                if source_app == "dip" and child == "detail":
                    continue
                response = client.get(f"/research/{source_app}/{child}/{quote(token, safe='')}")
                assert response.status_code == 200, str(response.url)
                assert_research_links(response.text, source_app, "results")

    dip_detail = TEMPLATES.get_template("dip.html").render(
        view="detail", title="Parameter detail", mode="demo", csrf="test",
        research_apps=RESEARCH_APPS, live_apps={}, views={}, dip_pages=DIP_PAGES,
        payload=None, unavailable="Test artifact unavailable",
    )
    assert_research_links(dip_detail, "dip", "results")


def test_sidebar_falls_back_to_overview_for_an_unsupported_page():
    apps = {**RESEARCH_APPS, "future-app": {
        "label": "Future App", "href": "/research/future-app/overview",
        "pages": {"overview": {"href": "/research/future-app/overview"}},
    }}
    sidebar = TEMPLATES.get_template("_navigation.html").module.sidebar_navigation(
        "research", apps, "spikescope", {}, "", {}, "", active_research_page="results",
    )
    assert ResearchLinks(sidebar).sidebar == [
        (f"/research/{app}/results", app == "spikescope") for app in RESEARCH_APPS
    ] + [("/research/future-app/overview", False)]


def test_portfolio_error_pages_share_navigation(tmp_path, fixed_clock):
    with TestClient(isolated_app(tmp_path, fixed_clock), base_url="http://127.0.0.1") as client:
        for route, expected in (("/portfolio/positions/invalid", 422), ("/portfolio/baskets/" + "0"*64, 404)):
            response = client.get(route)
            assert response.status_code == expected
            assert 'aria-label="Workspaces"' in response.text
            assert 'href="/research"' in response.text
            assert 'data-theme-choice="dark"' in response.text
        assert client.get("/api/portfolio/positions/invalid").headers["content-type"].startswith("application/json")

def test_retired_study_is_absent_from_dashboard_surfaces(tmp_path, fixed_clock):
    app = isolated_app(tmp_path, fixed_clock)
    with TestClient(app, base_url="http://127.0.0.1") as client:
        for path in ("/research/low-volume/overview", "/api/research/low-volume/results",
                     "/live/low-volume", "/api/live/summary/section?app_id=low-volume"):
            assert client.get(path).status_code == 404, path
        assert client.get("/api/portfolio/positions?app_id=low-volume").status_code == 422
        for path in ("/research/low-volatility/overview", "/live/summary", "/api/portfolio/settings"):
            response = client.get(path)
            assert response.status_code == 200
            assert "low-volume" not in response.text
            assert "low-volatility" in response.text
