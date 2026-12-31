"""Public factory contracts across sources, routing and ownership boundaries."""

import json

from fastapi.testclient import TestClient
import pytest

from engine.app import create_app
from engine.db import Store
from simulation_fixtures import isolated_app


def test_factory_binds_overrides_and_fallbacks_per_study(tmp_path, fixed_clock):
    daily, dip, crash = (tmp_path / name for name in ("daily", "dip", "crash"))
    grouped, spike, threshold = (tmp_path / name for name in ("combined", "spike", "threshold"))
    evidence = tmp_path / "evidence.duckdb"
    commands = {app: (lambda *args, name=app: [name]) for app in ("spikescope", "low-volatility", "dip", "crash-twap")}
    app = create_app(
        "real", tmp_path / "runtime", fixed_clock, False,
        research_path=evidence, dip_research_path=evidence, intraday_spike_research_path=evidence,
        candle_data_path=daily, dip_candle_data_path=dip, crash_twap_candle_data_path=crash,
        combined_twap_candle_data_path=grouped, intraday_candle_data_paths={"intraday-spike": spike},
        standalone_candle_data_paths={"vol-threshold": threshold, "dip": tmp_path / "unrelated"},
        live_command_builder=commands["spikescope"], low_volatility_command_builder=commands["low-volatility"],
        dip_command_builder=commands["dip"], crash_twap_command_builder=commands["crash-twap"],
    )
    expected = {
        "spikescope": daily, "low-volatility": daily, "dip": dip, "crash-twap": crash,
        "intraday-spike": spike, "intraday-dip-spike-combined": dip,
        "combined-twap": grouped, "combined-twap-long-short": grouped,
        "spike-twap": daily, "vol-threshold": threshold, "vol-threshold-directional": dip,
        "high-volatility-short": daily, "spike-price-short": daily,
    }
    with TestClient(app, base_url="http://127.0.0.1"):
        assert app.state.simulation.source_roots == expected
        assert app.state.research.path == app.state.dip_research.path == evidence
        assert app.state.intraday_repositories["intraday-spike"].path == evidence
        assert {k: job.candle_data_dir for k, job in app.state.jobs.live_services.items()} == {
            k: path for k, path in expected.items() if k != "intraday-spike"
        }
        for name, builder in commands.items():
            assert app.state.jobs.live_command_builders[name] is builder


def test_restore_uses_matching_alias_then_saved_source_and_honors_override(tmp_path, fixed_clock):
    # Seed real simulation settings so the source descriptors have their production shape.
    app = isolated_app(tmp_path, fixed_clock)
    with TestClient(app, base_url="http://127.0.0.1"):
        app.state.simulation.control(dict(command="start", portfolio_id=None, expected_control_revision=0,
                                          control_request_key="factory-restore"))
        sources = app.state.simulation.sources
        root = app.state.store.root
        with app.state.store.connection(True) as db:
            db.execute("INSERT OR REPLACE INTO sim_backup_status VALUES(1, ?)",
                       (json.dumps({"restored_from_bundle_id": "test-bundle"}),))
            for app_id, source in (("dip", sources["dip"]),
                                   ("crash-twap", {**sources["crash-twap"], "declared_root": str(tmp_path / "obsolete")})):
                db.execute("INSERT INTO sim_restore_alias VALUES(?,?,?,?)",
                           (app_id, app_id, json.dumps(source), str(tmp_path / "relocated")))
    for override, expected in ((None, "relocated"), (tmp_path / "explicit", "explicit")):
        reopened = create_app("real", root, fixed_clock, start_jobs=False,
                              research_path=tmp_path / "missing.duckdb", dip_candle_data_path=override)
        try:
            roots = reopened.state.simulation.source_roots
            assert roots["dip"] == tmp_path / expected
            assert str(roots["crash-twap"]) == sources["crash-twap"]["declared_root"]
        finally:
            reopened.state.store.close()


def test_concrete_routes_keep_precedence_and_reads_leave_jobs_idle(tmp_path, fixed_clock):
    app = isolated_app(tmp_path, fixed_clock, mode="demo")
    with TestClient(app, base_url="http://127.0.0.1") as client:
        for alias in ("/", "/live"):
            assert client.get(alias, follow_redirects=False).headers["location"] == "/portfolio"
        assert client.get("/signals").text == client.get("/live/summary").text
        summary = client.get("/api/live/summary").json()
        assert list(summary["candle_databases"]) == [item["app_id"] for item in summary["applications"]]
        assert client.get("/live/track/history").status_code == 200
        assert client.get("/live/track/no-such-record").status_code == 404
        assert client.get("/live/overview").text == client.get("/view/overview").text
        assert client.get("/api/health").json()["runtime_session_id"] == app.state.runtime_session_id
        response = client.post("/api/live/spikescope/refresh", json={"request_key": "blocked"})
        assert response.status_code == 403
        assert app.state.jobs.thread is None and app.state.jobs.child is None
        with app.state.store.connection() as db:
            assert db.execute("SELECT count(*) FROM live_indicator_jobs").fetchone()[0] == 0


def test_partial_startup_releases_runtime_for_next_owner(tmp_path, fixed_clock, monkeypatch):
    app = isolated_app(tmp_path, fixed_clock)
    def fail_recovery():
        raise RuntimeError("injected recovery failure")

    monkeypatch.setattr(app.state.simulation, "recover", fail_recovery)
    with pytest.raises(RuntimeError, match="injected recovery failure"):
        with TestClient(app):
            pytest.fail("application served after failed recovery")
    with Store("real", app.state.store.root, fixed_clock):
        pass
