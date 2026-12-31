"""Daily percentile output integration, including immutable evidence and accounting."""

from contextlib import closing
from datetime import date, timedelta
from pathlib import Path
import shutil
import socket
import statistics
import subprocess
import sys
from threading import Thread
import time

import duckdb
import pytest
import uvicorn
from fastapi.testclient import TestClient

LAB = Path(__file__).resolve().parents[1]
for root in (LAB, LAB.parent):
    if str(root) not in sys.path:
        sys.path.insert(0, str(root))

from lab.app import create_app  # noqa: E402
from lab.store import Store  # noqa: E402
from test_lab import request_headers  # noqa: E402


@pytest.mark.parametrize("source_fixture,kind,experiment_id,threshold", [
    ("pooled_low_volatility_source", "low_volatility_all_markets", "low-volatility-all-markets", 100),
    ("pooled_low_volatility_directional_source", "low_volatility_directional_all_markets", "low-volatility-directional-all-markets", 100),
    ("pooled_high_volatility_source", "volatility_spike_all_markets", "high-volatility-all-markets", 85),
    ("pooled_high_volatility_short_source", "volatility_spike_short_all_markets", "high-volatility-short-all-markets", 85),
    ("pooled_high_volatility_directional_source", "volatility_spike_directional_all_markets", "high-volatility-directional-all-markets", 85),
])
def test_pooled_volatility_api_and_accounting(tmp_path, request, source_fixture, kind, experiment_id, threshold):
    source = request.getfixturevalue(source_fixture)
    original_bytes = source.read_bytes()
    app = create_app(tmp_path / "lab", output_root=source.parent)
    store = app.state.store
    with TestClient(app, base_url="http://localhost") as client:
        headers = request_headers(client)
        receipts = [r for r in client.post("/api/import", headers=headers).json() if r["source"] == str(source)]
        if kind in {"low_volatility_all_markets", "volatility_spike_short_all_markets"}:
            receipt, = receipts
        else:
            assert not receipts
            receipt = store.import_artifact(source)
        assert receipt["status"] == "imported", receipt
        run_id = receipt["run_id"]
        run = store.get_run(run_id)
        assert run["kind"] == kind
        assert run["experiment_id"] == experiment_id
        assert not store.get_experiment(run["experiment_id"])["runnable"]
        if "directional" in kind:
            assert "retired from Lab source discovery" in store.get_experiment(experiment_id)["retired_reason"]
            assert client.post(f"/api/experiments/{experiment_id}/run", headers=headers).status_code == 409
            experiment = store.get_experiment(experiment_id)
            payload = {"name": experiment["name"], "spec": experiment["spec"], "hypothesis": "Review direction rule"}
            assert client.put(f"/api/experiments/{experiment_id}", headers=headers, json=payload).status_code == 200
            payload["spec"] = {**experiment["spec"], "parameter_grid": {}}
            assert client.put(f"/api/experiments/{experiment_id}", headers=headers, json=payload).status_code == 409
        if "short" in kind:
            assert "03b_high_volotile_short.py" in store.get_experiment(experiment_id)["retired_reason"]
            assert client.post(f"/api/experiments/{experiment_id}/run", headers=headers).status_code == 409
        base = f"/api/runs/{run_id}"
        rows = client.get(base + "/results").json()["rows"]
        grid = run["manifest"]["parameter_grid"]
        assert len(rows) == run["summary"]["parameter_count"] == (
            len(grid["volatility_window_days_evaluated"]) * len(grid["percentile_threshold_pct_evaluated"])
            * len(grid["forward_horizon_days"]))
        assert len({r["parameter_id"] for r in rows}) == len(rows)
        assert all(r["settings"]["grouping_scope"] == "all_markets" and "symbol" not in r["settings"] for r in rows)
        if kind.startswith("volatility_spike"):
            assert all(r["settings"]["study"] == kind.removesuffix("_all_markets") for r in rows)
            assert grid["minimum_group_closed_trades"] == 0
        row = next(r for r in rows if r["settings"]["volatility_window_days"] == 2
                   and r["settings"]["percentile_threshold_pct"] == threshold
                   and r["settings"]["forward_horizon_days"] == min(run["manifest"]["parameter_grid"]["forward_horizon_days"]))
        assert row["metrics"]["markets_in_scope"] == 3
        assert row["metrics"]["markets_evaluated"] == 2
        assert row["metrics"]["markets_skipped"] == 1
        assert row["metrics"]["eligible"]
        detail_url = f"{base}/parameters/{row['parameter_id']}"
        trades = client.get(detail_url + "/trades").json()["rows"]
        assert {t["symbol"] for t in trades} == {"AAAUSDT", "BBBUSDT"}
        if "directional" in kind:
            assert {t["position_side"] for t in trades} == {"long", "short"}
            assert all(t["reference_open_date"] and t["reference_open"] > 0 for t in trades)
            assert all(date.fromisoformat(t["reference_open_date"]) == date.fromisoformat(t["entry_date"])-timedelta(days=3)
                       for t in trades)
            assert row["settings"]["study"] == kind.removesuffix("_all_markets")
            assert grid["reference_open_days"] == 3
            assert all(t["position_side"] == ("short" if t["entry_minus_reference_open"] < 0 else "long") for t in trades)
        else:
            assert {t["position_side"] for t in trades} == {"short" if "short" in kind else "long"}
        with closing(duckdb.connect(str(source), read_only=True)) as db:
            evidence = db.execute("""SELECT symbol,gross_return_pct,mae_pct,excess_return_percentage_points
                FROM market_group_trades WHERE group_id=? AND status='closed'""", [row["parameter_id"]]).fetchall()
        assert len(evidence) == row["metrics"]["closed_trades"]
        if "short" in kind:
            assert all(mae < -100 for _, _, mae, _ in evidence)
        assert sum(t[0] == "AAAUSDT" for t in evidence) != sum(t[0] == "BBBUSDT" for t in evidence)
        assert client.post("/api/shortlist", headers=headers,
                           json={"run_id": run_id, "parameter_id": row["parameter_id"]}).status_code == 201
        for mode, stop in (("original", None), ("stop80", -80), ("stop60", -60), ("stop40", -40)):
            params = {"accounting": mode}
            page = client.get(base + "/strategy-metrics", params=params)
            assert page.status_code == 200, page.text
            result = next(r for r in page.json()["rows"] if r["parameter_id"] == row["parameter_id"])
            detail = client.get(detail_url, params=params).json()
            saved, = client.get("/api/shortlist", params=params).json()
            adjusted = [stop if stop is not None and mae is not None and mae <= stop else ret
                        for _, ret, mae, _ in evidence]
            expected_excess = statistics.mean(a - ret + excess for a, (_, ret, _, excess) in zip(adjusted, evidence))
            for metrics in (result["metrics"], detail["metrics"], saved["metrics"]):
                assert metrics["mean_return_pct"] == pytest.approx(statistics.mean(adjusted))
                assert metrics["median_return_pct"] == pytest.approx(statistics.median(adjusted))
                assert metrics["worst_return_pct"] == min(adjusted)
                assert metrics["mean_excess_return_percentage_points"] == pytest.approx(expected_excess)
                if "short" in kind or "directional" in kind:
                    assert metrics["baseline_mean_return_pct"] == row["metrics"]["baseline_mean_return_pct"]
            if ("short" in kind or "directional" in kind) and stop is not None:
                assert result["metrics"]["stopped_trades"] == len(evidence)
                adjusted_trades = client.get(detail_url + "/trades", params=params).json()["rows"]
                assert all(t["stop_applied"] for t in adjusted_trades if t["outcome_status"] == "closed")
                assert all(not t["stop_applied"] for t in adjusted_trades if t["outcome_status"] != "closed")
            assert result["metrics"]["stddev_return_pct"] == pytest.approx(statistics.stdev(adjusted))
            assert detail["equity"]["points"][-1]["cumulative_return_pct"] == pytest.approx(sum(adjusted))
        assert store.artifact_path(run).read_bytes() == original_bytes
        assert store.import_artifact(source)["status"] == "existing"


@pytest.mark.parametrize("source_fixture", ["pooled_low_volatility_source", "pooled_high_volatility_source"])
@pytest.mark.parametrize("change", [
    """UPDATE sweep_metadata SET parameter_grid_json=
        json_merge_patch(parameter_grid_json,'{"minimum_group_closed_trades":-1}')""",
    """UPDATE sweep_metadata SET parameter_grid_json=
        json_merge_patch(parameter_grid_json,'{"grouping_scope":"symbol"}')""",
    """UPDATE sweep_metadata SET parameter_grid_json=
        json_merge_patch(parameter_grid_json,'{"minimum_closed_trades":1}')""",
])
def test_invalid_pooled_volatility_policy(tmp_path, request, source_fixture, change):
    source = request.getfixturevalue(source_fixture)
    with closing(duckdb.connect(str(source))) as db:
        db.execute(change)
    with pytest.raises(ValueError):
        Store(tmp_path / "lab").import_artifact(source)


@pytest.mark.parametrize("source_fixture,kind", [("low_volatility_source", "low_volatility"),
                                                ("high_volatility_source", "volatility_spike")])
def test_daily_volatility_import_api_and_accounting(tmp_path, request, source_fixture, kind):
    source = request.getfixturevalue(source_fixture)
    experiment_id = "high-volatility" if kind == "volatility_spike" else "low-volatility"
    original_bytes = source.read_bytes()
    app = create_app(tmp_path / "lab", output_root=source.parent)
    store = app.state.store
    with TestClient(app, base_url="http://localhost") as client:
        headers = request_headers(client)
        response = client.post("/api/import", headers=headers)
        assert response.status_code == 200, response.text
        receipts = [r for r in response.json() if r["source"] == str(source)]
        if kind == "low_volatility":
            receipt, = receipts
        else:
            assert not receipts
            receipt = store.import_artifact(source)
        assert receipt["status"] == "imported", receipt
        run_id = receipt["run_id"]
        run = store.get_run(run_id)
        assert run["kind"] == kind and run["experiment_id"] == experiment_id
        assert run["manifest"]["completion_status"] == "complete_with_skips"
        assert run["fingerprint"] is None
        assert store.artifact_path(run).read_bytes() == original_bytes
        assert store.import_artifact(source)["status"] == "existing"
        base = f"/api/runs/{run_id}"
        results = client.get(base + "/results", params={"benchmark": "AAAUSDT"}).json()
        horizons = run["manifest"]["parameter_grid"]["forward_horizon_days"]
        thresholds = run["manifest"]["parameter_grid"]["percentile_threshold_pct_evaluated"]
        expected_count = 2*len(thresholds)*len(horizons)
        assert results["total"] == len(results["rows"]) == expected_count
        assert len({r["parameter_id"] for r in results["rows"]}) == expected_count
        assert client.get(base + "/results?benchmark=SHORTUSDT").json()["total"] == 0
        assert {(r["settings"]["volatility_window_days"], r["settings"]["percentile_threshold_pct"],
                 r["settings"]["forward_horizon_days"]) for r in results["rows"]} == {
                     (w, t, h) for w in (2, 3) for t in thresholds for h in horizons}
        if kind == "volatility_spike":
            assert all(row["settings"]["study"] == "volatility_spike" for row in results["rows"])
        experiment = store.get_experiment(experiment_id)
        assert not experiment["runnable"]
        assert client.post(f"/api/experiments/{experiment_id}/run", headers=headers).status_code == 409
        payload = {"name": "Daily volatility review", "spec": experiment["spec"], "hypothesis": "Review baseline"}
        assert client.put(f"/api/experiments/{experiment_id}", headers=headers, json=payload).status_code == 200
        payload["spec"] = {**experiment["spec"], "symbols_in_scope": 999}
        assert client.put(f"/api/experiments/{experiment_id}", headers=headers, json=payload).status_code == 409
        row = next(r for r in results["rows"] if r["settings"]["volatility_window_days"] == 2
                   and r["settings"]["percentile_threshold_pct"] == (85 if kind == "volatility_spike" else 100)
                   and r["settings"]["forward_horizon_days"] == min(horizons))
        detail_url = f"{base}/parameters/{row['parameter_id']}"
        trades_response = client.get(detail_url + "/trades", params={"limit": 100})
        assert trades_response.status_code == 200, trades_response.text
        trades = trades_response.json()["rows"]
        assert all(t["position_side"] == "long" for t in trades)
        assert any(t["outcome_status"] == "immature" for t in trades)
        closed = [t for t in trades if t["outcome_status"] == "closed"]
        assert len(closed) == row["metrics"]["closed_trades"] > 0
        assert sum(t["strategy_return_pct"] for t in closed) / len(closed) == pytest.approx(row["metrics"]["mean_return_pct"])
        assert client.post("/api/shortlist", headers=headers,
                           json={"run_id": run_id, "parameter_id": row["parameter_id"]}).status_code == 201
        for mode, stop in (("original", None), ("stop80", -80), ("stop60", -60), ("stop40", -40)):
            params = {"accounting": mode}
            response = client.get(base + "/strategy-metrics", params=params)
            assert response.status_code == 200, response.text
            page = response.json()
            assert page["total"] == expected_count
            assert next(c for c in page["columns"] if c["key"] == "mean_excess_return_percentage_points")["format"] == "points"
            metrics = next(r["metrics"] for r in page["rows"] if r["parameter_id"] == row["parameter_id"])
            mean = row["metrics"]["mean_return_pct"] if stop is None else stop
            assert metrics["mean_return_pct"] == pytest.approx(mean)
            assert metrics["baseline_mean_return_pct"] == row["metrics"]["baseline_mean_return_pct"]
            assert metrics["mean_excess_return_percentage_points"] == pytest.approx(mean-metrics["baseline_mean_return_pct"])
            detail = client.get(detail_url, params=params).json()
            assert detail["metrics"]["mean_excess_return_percentage_points"] == pytest.approx(metrics["mean_excess_return_percentage_points"])
            assert detail["equity"]["points"][-1]["cumulative_return_pct"] == pytest.approx(mean*len(closed))
            adjusted = client.get(detail_url + "/trades", params=params).json()["rows"]
            assert all(t["stop_applied"] is (stop is not None) for t in adjusted if t["outcome_status"] == "closed")
            assert all(not t["stop_applied"] for t in adjusted if t["outcome_status"] != "closed")
            saved, = client.get("/api/shortlist", params=params).json()
            assert saved["metrics"]["mean_return_pct"] == pytest.approx(mean)
            pending = next(r for r in results["rows"] if r["settings"]["forward_horizon_days"] == max(horizons))
            pending_detail = client.get(f"{base}/parameters/{pending['parameter_id']}", params=params).json()
            assert pending_detail["metrics"]["mean_return_pct"] is None
            assert pending_detail["equity"]["points"] == []
        assert source.read_bytes() == original_bytes
        assert client.post("/api/import", headers=headers).status_code == 200
        assert len(store.runs()) == 1

    with closing(duckdb.connect(str(source))) as db:
        db.execute("UPDATE sweep_metadata SET generated_at_utc=generated_at_utc+INTERVAL '1 day'")
    second = store.import_artifact(source)["run_id"]
    assert second != run_id
    assert store.compare([run_id, second])["total"] == 0
    assert "fingerprints" in store.compare([run_id, second])["reason"]
    assert store.artifact_path(run).read_bytes() == original_bytes
    store.delete_run(second)
    assert store.import_artifact(source)["status"] == "deleted"


@pytest.mark.parametrize("source_fixture", ["low_volatility_source", "high_volatility_source"])
@pytest.mark.parametrize("change", [
    "UPDATE sweep_metadata SET completion_status='incomplete'",
    "UPDATE sweep_metadata SET storage_schema_version=999",
    "UPDATE sweep_metadata SET parameter_result_count=999",
    "UPDATE parameter_results SET selected_count=999",
    "UPDATE parameter_results SET baseline_mean_return_pct=999 WHERE baseline_mean_return_pct IS NOT NULL",
    "UPDATE parameter_results SET mae_count=999",
    "UPDATE parameter_trades SET position_side='short'",
])
def test_reject_invalid_daily_volatility_generation(tmp_path, request, source_fixture, change):
    source = tmp_path / "invalid.duckdb"
    shutil.copyfile(request.getfixturevalue(source_fixture), source)
    with closing(duckdb.connect(str(source))) as db:
        db.execute(change)
    store = Store(tmp_path / "lab")
    with pytest.raises(ValueError):
        store.import_artifact(source)
    assert store.runs() == []


def test_low_volatility_rejects_upper_tail_method(tmp_path, low_volatility_source):
    source = tmp_path / "spike.duckdb"
    shutil.copyfile(low_volatility_source, source)
    with closing(duckdb.connect(str(source))) as db:
        db.execute("UPDATE sweep_metadata SET algorithm_rule=algorithm_rule||' Select volatility spikes where percentile rank >= threshold.'")
    with pytest.raises(ValueError, match="Unsupported"):
        Store(tmp_path / "lab").import_artifact(source)


def test_current_low_and_high_outputs_coexist(tmp_path, pooled_low_volatility_source, pooled_high_volatility_source, pooled_high_volatility_short_source, high_volatility_source):
    output = tmp_path / "sources"
    output.mkdir()
    for path in (pooled_low_volatility_source, pooled_high_volatility_source, pooled_high_volatility_short_source):
        shutil.copyfile(path, output / path.name)
    store = Store(tmp_path / "lab")
    receipts = {Path(r["source"]).name: r for r in store.import_existing(output)}
    assert pooled_high_volatility_source.name not in receipts
    for name in (pooled_low_volatility_source.name, pooled_high_volatility_short_source.name):
        assert receipts[name]["status"] == "imported", receipts[name]
        assert store.import_artifact(output / name)["status"] == "existing"
    assert store.import_artifact(high_volatility_source)["status"] == "imported"
    assert {r["kind"] for r in store.runs()} == {"low_volatility_all_markets", "volatility_spike_short_all_markets", "volatility_spike"}
    assert {e["id"] for e in store.experiments()} == {"low-volatility-all-markets", "high-volatility-short-all-markets", "high-volatility"}
    assert store.compare([r["id"] for r in store.runs()])["total"] == 0


@pytest.mark.parametrize("source_fixture", ["high_volatility_source", "pooled_high_volatility_source"])
@pytest.mark.parametrize("change", [
    "UPDATE parameter_trades SET strategy_id='historic_low_volatility_forward_returns'",
    "UPDATE sweep_metadata SET methodology_version='past-only-percentile-independent-horizon-overlap-futures-v2'",
])
def test_high_volatility_rejects_mixed_study_identity(tmp_path, request, source_fixture, change):
    source = request.getfixturevalue(source_fixture)
    with closing(duckdb.connect(str(source))) as db:
        db.execute(change)
    store = Store(tmp_path / "lab")
    with pytest.raises(ValueError):
        store.import_artifact(source)
    assert store.runs() == []


@pytest.mark.parametrize("change", [
    "UPDATE parameter_trades SET position_side='long'",
    "UPDATE parameter_trades SET entry_side='buy'",
    "UPDATE parameter_trades SET exit_side='sell' WHERE status='closed'",
    "UPDATE parameter_trades SET strategy_id='historic_volatility_spike_forward_returns'",
    "UPDATE parameter_trades SET mae_pct=1 WHERE status='closed'",
    """UPDATE sweep_metadata SET parameter_grid_json=
        json_merge_patch(parameter_grid_json,'{"position_side":"long"}')""",
])
def test_short_volatility_rejects_mixed_direction(tmp_path, pooled_high_volatility_short_source, change):
    with closing(duckdb.connect(str(pooled_high_volatility_short_source))) as db:
        db.execute(change)
    store = Store(tmp_path / "lab")
    with pytest.raises(ValueError):
        store.import_artifact(pooled_high_volatility_short_source)
    assert store.runs() == []


@pytest.mark.parametrize("source_fixture", ["pooled_low_volatility_directional_source", "pooled_high_volatility_directional_source"])
@pytest.mark.parametrize("change", [
    "UPDATE ranked_days SET reference_open=reference_open+1",
    "UPDATE parameter_trades SET reference_open_date=entry_date",
    "UPDATE parameter_trades SET position_side='long',entry_side='buy',exit_side=CASE WHEN status='closed' THEN 'sell' END WHERE position_side='short'",
    "UPDATE ranked_forward_returns SET gross_return_pct=-gross_return_pct WHERE gross_return_pct IS NOT NULL",
    """UPDATE sweep_metadata SET parameter_grid_json=
        json_merge_patch(parameter_grid_json,'{"reference_open_days":2}')""",
])
def test_directional_volatility_rejects_invalid_reference_or_direction(tmp_path, request, source_fixture, change):
    source = request.getfixturevalue(source_fixture)
    with closing(duckdb.connect(str(source))) as db:
        db.execute(change)
    store = Store(tmp_path / "lab")
    with pytest.raises(ValueError):
        store.import_artifact(source)
    assert store.runs() == []


def test_directional_outputs_coexist(tmp_path, pooled_low_volatility_directional_source, pooled_high_volatility_directional_source):
    output = tmp_path / "directional-sources"
    output.mkdir()
    ids = []
    source_paths = set()
    for source in (pooled_low_volatility_directional_source, pooled_high_volatility_directional_source):
        shutil.copyfile(source, output / source.name)
        source_paths.add(str(output / source.name))
        with closing(duckdb.connect(str(source), read_only=True)) as db:
            ids.append({r[0] for r in db.execute("SELECT DISTINCT parameter_trade_id FROM parameter_trades").fetchall()})
    assert ids[0] and ids[1] and ids[0].isdisjoint(ids[1])
    store = Store(tmp_path / "lab")
    assert not any(r["source"] in source_paths for r in store.import_existing(output))
    receipts = [store.import_artifact(Path(path)) for path in source_paths]
    assert all(r["status"] == "imported" for r in receipts), receipts
    assert {r["kind"] for r in store.runs()} == {"low_volatility_directional_all_markets", "volatility_spike_directional_all_markets"}
    assert {e["id"] for e in store.experiments()} == {"low-volatility-directional-all-markets", "high-volatility-directional-all-markets"}
    for listing in store.runs():
        run = store.get_run(listing["id"])
        assert store.artifact_path(run).read_bytes() == Path(run["source_path"]).read_bytes()
    assert not any(r["source"] in source_paths for r in store.import_existing(output))
    assert len(store.runs()) == 2
    assert store.compare([r["id"] for r in store.runs()])["total"] == 0


@pytest.mark.parametrize("source_fixture,kind", [("low_volatility_source", "low_volatility"),
                                                ("pooled_low_volatility_source", "low_volatility_all_markets"),
                                                ("pooled_low_volatility_directional_source", "low_volatility_directional_all_markets"),
                                                ("pooled_high_volatility_directional_source", "volatility_spike_directional_all_markets"),
                                                ("high_volatility_source", "volatility_spike"),
                                                ("pooled_high_volatility_source", "volatility_spike_all_markets"),
                                                ("pooled_high_volatility_short_source", "volatility_spike_short_all_markets")])
def test_low_volatility_browser(tmp_path, request, source_fixture, kind):
    low_volatility_source = request.getfixturevalue(source_fixture)
    node = shutil.which("node")
    chrome = Path("C:/Program Files/Google/Chrome/Application/chrome.exe")
    if not node or not chrome.is_file():
        pytest.skip("Chrome and Node needed for isolated browser verification")
    app = create_app(tmp_path / "lab", output_root=low_volatility_source.parent)
    if kind not in {"low_volatility", "low_volatility_all_markets", "volatility_spike_short_all_markets"}:
        assert app.state.store.import_artifact(low_volatility_source)["status"] == "imported"
    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    sock.listen(128)
    server = uvicorn.Server(uvicorn.Config(app, log_level="warning", access_log=False))
    thread = Thread(target=server.run, kwargs={"sockets": [sock]}, daemon=True)
    thread.start()
    try:
        deadline = time.monotonic() + 10
        while not server.started and time.monotonic() < deadline:
            time.sleep(.1)
        assert server.started
        result = subprocess.run([node, str(LAB / "tests" / "verify_volatility_browser.js"),
                                 str(tmp_path), str(sock.getsockname()[1]), str(chrome), kind],
                                capture_output=True, text=True, encoding="utf-8", timeout=90)
        assert result.returncode == 0, result.stdout + result.stderr
        prefix = (("high-volatility-directional" if kind.startswith("volatility_spike") else "low-volatility-directional") if "directional" in kind else "high-volatility-short" if "spike_short" in kind
                  else "high-volatility" if kind.startswith("volatility_spike") else "low-volatility")
        assert (tmp_path / f"{prefix}-desktop.png").is_file()
        assert (tmp_path / f"{prefix}-mobile.png").is_file()
    finally:
        server.should_exit = True
        thread.join(10)
        sock.close()
