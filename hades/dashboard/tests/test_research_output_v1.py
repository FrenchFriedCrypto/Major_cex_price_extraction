"""Acceptance of a new producer from staged generation to dashboard results."""
from contextlib import closing
import json
import subprocess
import sys

import duckdb
import pytest
from fastapi.responses import HTMLResponse
from fastapi.testclient import TestClient

from conftest import HADES_ROOT
from dashboard.tests.example_research_output import publish
from engine.app import TEMPLATES
from engine.research_artifact import read_result_page, validate_artifact
from simulation_fixtures import isolated_app


@pytest.fixture
def artifact(tmp_path):
    return publish(tmp_path / "example")


def test_new_producer_to_dashboard(artifact, tmp_path, fixed_clock):
    summary = artifact.with_name("summary.json")
    fixture = isolated_app(tmp_path, fixed_clock)

    @fixture.get("/fixture/results", response_class=HTMLResponse)
    def results():
        rows = read_result_page(artifact)
        template = TEMPLATES.from_string(
            '{% extends "_shell.html" %}{% block content %}<main id="content"><table>'
            '{% for row in rows %}<tr><th>{{ row.parameter_id }}</th><td>{{ row.closed_count }}</td>'
            '</tr>{% endfor %}</table></main>{% endblock %}'
        )
        return template.render(rows=rows, mode="demo")

    with TestClient(fixture, base_url="http://127.0.0.1") as client:
        page = client.get("/fixture/results")
        assert page.status_code == 200
        assert "<th>h1</th><td>1</td>" in page.text
        assert "<th>h2</th><td>0</td>" in page.text
    run = subprocess.run([sys.executable, "-B", str(HADES_ROOT / "core" / "check_research_output.py"),
                          str(artifact), "--companion", str(summary)], cwd=artifact.parent, capture_output=True, text=True)
    assert run.returncode == 0, run.stderr
    assert json.loads(run.stdout)["trade_count"] == 2
    rows = read_result_page(artifact)
    assert rows[0]["open_count"] == 1 and rows[0]["worst_mae_pct"] == pytest.approx(-5)
    assert rows[1]["mean_mae_pct"] is None
    assert read_result_page(artifact, offset=1, limit=1) == rows[1:]


@pytest.mark.parametrize(("statement", "field"), [
    ("UPDATE sweep_metadata SET contract_version=2", "contract_version"),
    ("INSERT INTO parameter_results SELECT * FROM parameter_results LIMIT 1", "parameter_id"),
    ("UPDATE parameter_trades SET parameter_id='missing'", "parameter_id"),
    ("UPDATE parameter_results SET closed_count=20", "closed_count"),
    ("UPDATE sweep_metadata SET trade_count=0", "trade_count"),
    ("DELETE FROM source_coverage", "parameter_trades.symbol"),
    ("UPDATE parameter_trades SET mae_pct=-5 WHERE status='open'", "parameter_trades"),
    ("UPDATE source_coverage SET status='failed',reason=NULL", "source_coverage.status"),
])
def test_refuses_broken_generation(artifact, statement, field):
    with closing(duckdb.connect(str(artifact))) as db:
        db.execute(statement)
    with pytest.raises(ValueError, match=field):
        validate_artifact(artifact)


def test_mismatched_companion_is_a_cli_failure(artifact):
    summary = artifact.with_name("summary.json")
    summary.write_text('{"contract_version": 1, "app_id": "example", "sweep_id": "other"}')
    run = subprocess.run([sys.executable, "-B", str(HADES_ROOT / "core" / "check_research_output.py"),
                          str(artifact), "--companion", str(summary)], cwd=artifact.parent, capture_output=True, text=True)
    assert run.returncode == 1 and "companion.sweep_id" in run.stderr


def test_indicator_only_and_partial_source_coverage(artifact):
    with closing(duckdb.connect(str(artifact))) as db:
        db.execute("DROP TABLE parameter_trades")
        db.execute("UPDATE sweep_metadata SET has_trades=false,trade_count=0,completion_status='complete_with_issues'")
        db.execute("INSERT INTO source_coverage VALUES ('SKIPPED','skipped','missing history')")
        db.execute("CREATE TABLE indicators AS SELECT parameter_id,parameters,status,reason FROM parameter_results")
        db.execute("DROP TABLE parameter_results")
        db.execute("ALTER TABLE indicators RENAME TO parameter_results")
    assert validate_artifact(artifact)["trade_count"] == 0
    assert len(read_result_page(artifact, limit=1)) == 1
    with pytest.raises(ValueError, match="limit"):
        read_result_page(artifact, limit=101)
