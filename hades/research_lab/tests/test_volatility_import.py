"""Import actual volatility producer outputs through the Lab API."""

from contextlib import closing
import json
from pathlib import Path
import shutil
import socket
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


def test_import_volatility_variants_api_and_accounting(tmp_path, volatility_sources):
    output_root = next(iter(volatility_sources.values())).parent
    expected_experiments = {
        "vol-threshold": "intraday-dip",  # Preserve existing archives and grouping.
        "vol-threshold-short": "vol-threshold-short",
        "vol-threshold-directional": "vol-threshold-directional",
    }
    app = create_app(tmp_path / "lab", output_root=output_root)
    store = app.state.store
    archived = {str(source): store.import_artifact(source) for source in volatility_sources.values()}
    with TestClient(app, base_url="http://localhost") as client:
        headers = request_headers(client)
        response = client.post("/api/import", headers=headers)
        assert response.status_code == 200, response.text
        assert not any(receipt["source"] in archived for receipt in response.json())
        assert len(store.runs()) == len(store.experiments()) == 3
        for analysis, source in volatility_sources.items():
            receipt = archived[str(source)]
            assert receipt["status"] == "imported", receipt
            run_id = receipt["run_id"]
            run = store.get_run(run_id)
            assert run["experiment_id"] == expected_experiments[analysis]
            assert run["manifest"]["parameter_grid"]["analyses"] == [analysis]
            assert store.artifact_path(run).read_bytes() == source.read_bytes()
            assert not store.get_experiment(run["experiment_id"])["runnable"]
            assert client.post(f"/api/experiments/{run['experiment_id']}/run", headers=headers).status_code == 409

            base = f"/api/runs/{run_id}"
            results = client.get(f"{base}/results", params={"benchmark": "AAAUSDT"}).json()
            assert results["total"] == len(results["rows"]) == 8
            assert client.get(f"{base}/results", params={"benchmark": "MISSINGUSDT"}).json()["total"] == 0
            assert {(row["settings"]["signal_mode"], row["settings"]["crossings_only"])
                    for row in results["rows"]} == {
                        (mode, crossing) for mode in ("day-close", "intraday-max") for crossing in (False, True)
                    }
            empty = next(row for row in results["rows"] if row["settings"]["threshold_fraction"] == 100.)
            assert empty["metrics"]["closed_trades"] == 0 and empty["metrics"]["mean_return_pct"] is None
            row = next(row for row in results["rows"] if row["settings"]["threshold_fraction"] == .05
                       and row["settings"]["signal_mode"] == "day-close" and not row["settings"]["crossings_only"])
            detail_url = f"{base}/parameters/{row['parameter_id']}"
            trades = client.get(f"{detail_url}/trades").json()["rows"]
            sides = [trade["position_side"] for trade in trades]
            assert sides == (["long"] * 5 if analysis == "vol-threshold" else
                             ["short"] * 5 if analysis == "vol-threshold-short" else
                             ["short", "long", "long", "short"])
            assert trades[-1]["outcome_status"] == "pending" and trades[-1]["strategy_return_pct"] is None
            if analysis == "vol-threshold-directional":
                assert trades[0]["reference_open_date"] == "2024-01-01"
                assert trades[0]["reference_open"] == 100.
                assert trades[0]["entry_minus_reference_open"] == -10.
            if analysis != "vol-threshold":
                assert any(trade["mae_pct"] is not None and trade["mae_pct"] < -100 for trade in trades)

            assert client.post("/api/shortlist", headers=headers,
                               json={"run_id": run_id, "parameter_id": row["parameter_id"]}).status_code == 201
            for mode, stop in (("original", None), ("stop80", -80), ("stop60", -60), ("stop40", -40)):
                params = {"accounting": mode}
                detail = client.get(detail_url, params=params).json()
                metrics_response = client.get(f"{base}/strategy-metrics", params=params)
                assert metrics_response.status_code == 200, metrics_response.text
                metrics = next(item["metrics"] for item in metrics_response.json()["rows"]
                               if item["parameter_id"] == row["parameter_id"])
                closed = [trade for trade in trades if trade["outcome_status"] == "closed"]
                returns = [stop if stop is not None and trade["mae_pct"] is not None and trade["mae_pct"] <= stop
                           else trade["strategy_return_pct"] for trade in closed]
                assert detail["metrics"]["mean_return_pct"] == metrics["mean_return_pct"] == pytest.approx(sum(returns) / len(returns))
                assert detail["equity"]["points"][-1]["cumulative_return_pct"] == pytest.approx(sum(returns))
                adjusted_trades = client.get(f"{detail_url}/trades", params=params).json()["rows"]
                assert adjusted_trades[-1]["stop_applied"] is False
                saved = next(item for item in client.get("/api/shortlist", params=params).json() if item["run_id"] == run_id)
                assert saved["metrics"]["mean_return_pct"] == pytest.approx(metrics["mean_return_pct"])

        refreshed = client.post("/api/import", headers=headers).json()
        assert not any(item["source"] in archived for item in refreshed)
        assert len(store.runs()) == 3


def test_import_pooled_volatility_variants_api(tmp_path, pooled_volatility_sources, volatility_sources):
    output_root = next(iter(pooled_volatility_sources.values())).parent
    # Retired symbol-level sources coexist with active pooled sources on disk.
    for source in volatility_sources.values():
        shutil.copyfile(source, output_root / source.name)
    app = create_app(tmp_path / "lab", output_root=output_root)
    store = app.state.store
    retired = {"vol-threshold-short"}
    archived = {str(source): store.import_artifact(source) for analysis, source in pooled_volatility_sources.items()
                if analysis in retired}
    archived.update({str(source): store.import_artifact(source) for source in volatility_sources.values()})
    with TestClient(app, base_url="http://localhost") as client:
        headers = request_headers(client)
        response = client.post("/api/import", headers=headers)
        assert response.status_code == 200, response.text
        receipts = {receipt["source"]: receipt for receipt in response.json()}
        assert not any(str(output_root / source.name) in receipts for source in volatility_sources.values())
        assert not any(source in receipts for source in archived)
        assert len(store.runs()) == len(store.experiments()) == 6
        for analysis, source in pooled_volatility_sources.items():
            receipt = archived[str(source)] if analysis in retired else receipts[str(source)]
            assert receipt["status"] == "imported", receipt
            run = store.get_run(receipt["run_id"])
            assert run["kind"] == "dip_all_markets"
            assert run["experiment_id"] == analysis + "-all-markets"
            assert run["manifest"]["parameter_count"] == 8
            assert run["manifest"]["completed_evaluations"] == 16
            assert store.artifact_path(run).read_bytes() == source.read_bytes()
            assert not store.get_experiment(run["experiment_id"])["runnable"]

            base = f"/api/runs/{run['id']}"
            results = client.get(base + "/results").json()
            assert results["total"] == len(results["rows"]) == 8
            assert {(r["settings"]["signal_mode"], r["settings"]["crossings_only"])
                    for r in results["rows"]} == {
                        (mode, crossing) for mode in ("day-close", "intraday-max") for crossing in (False, True)}
            assert all(r["settings"]["grouping_scope"] == "all_markets" and
                       "symbol" not in r["settings"] for r in results["rows"])
            row = next(r for r in results["rows"] if r["settings"]["threshold_fraction"] == .05
                       and r["settings"]["signal_mode"] == "day-close" and not r["settings"]["crossings_only"])
            assert row["metrics"]["markets_in_scope"] == row["metrics"]["markets_evaluated"] == 2
            detail_url = f"{base}/parameters/{row['parameter_id']}"
            trades_response = client.get(detail_url + "/trades")
            assert trades_response.status_code == 200, trades_response.text
            trades = trades_response.json()["rows"]
            assert {t["symbol"] for t in trades} == {"AAAUSDT", "BBBUSDT"}
            expected_sides = ({"long"} if analysis == "vol-threshold" else
                              {"short"} if analysis == "vol-threshold-short" else {"long", "short"})
            assert {t["position_side"] for t in trades} == expected_sides
            if analysis == "vol-threshold-directional":
                assert all(t["reference_open_date"] and t["reference_open"] == 100. for t in trades)
            closed = [t for t in trades if t["outcome_status"] == "closed"]
            assert row["metrics"]["closed_trades"] == len(closed)
            for mode, stop in (("original", None), ("stop80", -80), ("stop60", -60), ("stop40", -40)):
                response = client.get(detail_url, params={"accounting": mode})
                assert response.status_code == 200, response.text
                detail = response.json()
                returns = [stop if stop is not None and t["mae_pct"] is not None and t["mae_pct"] <= stop
                           else t["strategy_return_pct"] for t in closed]
                assert detail["metrics"]["mean_return_pct"] == pytest.approx(sum(returns)/len(returns))
                assert detail["metrics"]["gross_pnl_usdt"] == pytest.approx(sum(returns))
                assert detail["equity"]["points"][-1]["cumulative_return_pct"] == pytest.approx(sum(returns))
            assert store.import_artifact(source)["status"] == "existing"
        assert len(store.runs()) == 6


@pytest.mark.parametrize("analysis,change", [
    ("vol-threshold-short", "UPDATE parameter_trades SET position_side='long'"),
    ("vol-threshold-directional", "UPDATE parameter_trades SET position_side='long',entry_side='buy',"
     "exit_side=CASE WHEN status='closed' THEN 'sell' ELSE NULL END WHERE reference_open>entry_price"),
    ("vol-threshold-directional", "UPDATE parameter_trades SET reference_open_date=entry_date"),
    ("vol-threshold-directional", "UPDATE parameter_trades SET reference_open=NULL"),
    ("vol-threshold-directional", "UPDATE candidate_selection_audit SET entry_minus_reference_open=999"),
    ("vol-threshold-directional", "UPDATE sweep_metadata SET completion_status='partial'"),
])
def test_invalid_volatility_generation_is_not_imported(tmp_path, volatility_sources, analysis, change):
    source = tmp_path / "invalid.duckdb"
    shutil.copyfile(volatility_sources[analysis], source)
    with closing(duckdb.connect(str(source))) as db:
        db.execute(change)
    store = Store(tmp_path / "lab")
    with pytest.raises(ValueError):
        store.import_artifact(source)
    assert store.runs() == []


def test_unsupported_volatility_analysis_is_not_imported(tmp_path, volatility_sources):
    source = tmp_path / "unsupported.duckdb"
    shutil.copyfile(volatility_sources["vol-threshold-short"], source)
    with closing(duckdb.connect(str(source))) as db:
        grid = json.loads(db.execute("SELECT parameter_grid_json FROM sweep_metadata").fetchone()[0])
        grid["analyses"] = ["vol-threshold-unknown"]
        db.execute("UPDATE sweep_metadata SET parameter_grid_json=?", [json.dumps(grid)])
    store = Store(tmp_path / "lab")
    with pytest.raises(ValueError, match="Unsupported"):
        store.import_artifact(source)
    assert store.runs() == []


def test_volatility_browser_workflow(tmp_path, volatility_sources):
    node = shutil.which("node")
    chrome = Path("C:/Program Files/Google/Chrome/Application/chrome.exe")
    if not node or not chrome.is_file():
        pytest.skip("Chrome and Node needed for isolated browser verification")
    output_root = next(iter(volatility_sources.values())).parent
    app = create_app(tmp_path / "lab", output_root=output_root)
    for source in volatility_sources.values():
        assert app.state.store.import_artifact(source)["status"] == "imported"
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
                                 str(tmp_path), str(sock.getsockname()[1]), str(chrome)],
                                capture_output=True, text=True, encoding="utf-8", timeout=90)
        assert result.returncode == 0, result.stdout + result.stderr
        assert (tmp_path / "volatility-directional-desktop.png").is_file()
        assert (tmp_path / "volatility-directional-mobile.png").is_file()
    finally:
        server.should_exit = True
        thread.join(10)
        sock.close()
