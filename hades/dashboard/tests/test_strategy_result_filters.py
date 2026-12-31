"""The five Strategy Results pages share one screening contract."""
from html.parser import HTMLParser
from urllib.parse import parse_qs, urlsplit

import pytest
from fastapi.testclient import TestClient

from engine.app import TEMPLATES
from simulation_fixtures import isolated_app


class MinimumInputs(HTMLParser):
    def __init__(self):
        super().__init__()
        self.inputs = []

    def handle_starttag(self, tag, attrs):
        attributes = dict(attrs)
        key = attributes.get("name", attributes.get("id", ""))
        if tag == "input" and attributes.get("type") == "number" and key.startswith("min_"):
            self.inputs.append((key, attributes.get("value")))


@pytest.mark.parametrize("template,mean,worst,completed,client_side", [
    ("research.html", "min_stored_mean", "min_worst", "min_completed", True),
    ("low_volatility.html", "min_mean", "min_worst", "min_completed", False),
    ("dip.html", "min_mean", "min_min", "min_closed", False),
    ("crash_twap.html", "min_mean", "min_worst", "min_closed", False),
])
def test_rendered_results_show_same_minimums_first(template, mean, worst, completed, client_side):
    page = {"total": 0, "rows": [], "page": 1, "pages": 1, "page_size": 25}
    filters = {mean: "0", "min_median": "0", worst: "-20", completed: "5"}
    context = dict(view="results", title="Strategy Results", mode="demo", csrf="test",
                   research_apps={}, live_apps={}, views={}, pages={}, spikescope_pages={},
                   dip_pages={}, options={}, filters=filters,
                   page=page, data=page, payload=page, metadata={}, pager_filters=filters,
                   filters_no_page=filters, page_query="", publication="", role_names={},
                   root="/research/crash-twap", api_root="/api/research/crash-twap")
    if client_side:
        # These pages initialize their dynamically fetched results from HTML input values.
        context["filters"] = {}
    parser = MinimumInputs()
    parser.feed(TEMPLATES.get_template(template).render(**context))
    assert parser.inputs[:4] == list(filters.items())
    assert all(sum(key == name for key, _ in parser.inputs) == 1 for name in filters)
    if not client_side:
        context["filters"] = {mean: "", "min_median": "-5", worst: "-50", completed: "0"}
        parser = MinimumInputs()
        parser.feed(TEMPLATES.get_template(template).render(**context))
        assert parser.inputs[:4] == list(context["filters"].items())


def test_html_routes_redirect_to_applied_defaults_and_preserve_explicit_blanks(tmp_path, fixed_clock):
    app = isolated_app(tmp_path, fixed_clock)
    with TestClient(app, base_url="http://127.0.0.1") as client:
        for name, worst, completed in [("low-volatility", "min_worst", "min_completed"),
                                      ("dip", "min_min", "min_closed"),
                                      ("crash-twap", "min_worst", "min_closed")]:
            path = f"/research/{name}/results"
            response = client.get(path, follow_redirects=False)
            assert response.status_code == 307
            params = parse_qs(urlsplit(response.headers["location"]).query, keep_blank_values=True)
            assert {key: params[key] for key in ("min_mean", "min_median", worst, completed)} == {
                "min_mean": ["0"], "min_median": ["0"], worst: ["-20"], completed: ["5"]}
            custom = client.get(path + "?min_mean=&min_median=-3&page=2", follow_redirects=False)
            custom_url = custom.headers["location"]
            custom_params = parse_qs(urlsplit(custom_url).query, keep_blank_values=True)
            assert custom_params == {"min_mean": [""], "min_median": ["-3"], "page": ["2"],
                                     worst: ["-20"], completed: ["5"]}
            assert client.get(custom_url, follow_redirects=False).status_code != 307
