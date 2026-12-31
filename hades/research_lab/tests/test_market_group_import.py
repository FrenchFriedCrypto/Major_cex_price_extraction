"""All-market outputs must expose pooled parameter groups, not symbol rows."""

from contextlib import closing
import importlib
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


def test_group_import_pools_trade_evidence_and_accounting(tmp_path, market_group_sources, dip_source):
    output = next(iter(market_group_sources.values())).parent
    app = create_app(tmp_path / "lab", output_root=output)
    store = app.state.store
    # Original symbol-level Dip and both pooled studies retain independent identities.
    assert store.import_artifact(dip_source)["status"] == "imported"
    with TestClient(app, base_url="http://localhost") as client:
        headers = request_headers(client)
        response = client.post("/api/import", headers=headers)
        assert response.status_code == 200, response.text
        receipts = {r["source"]: r for r in response.json()}
        assert len(store.runs()) == len(store.experiments()) == 3
        for analysis, source in market_group_sources.items():
            receipt = receipts[str(source)]
            assert receipt["status"] == "imported", receipt
            run_id = receipt["run_id"]
            run = store.get_run(run_id)
            expected_experiment = "intraday-dip-all-markets" if analysis == "intraday-drop" else "intraday-dip-spike-combined-all-markets"
            assert run["experiment_id"] == expected_experiment and run["kind"] == "dip_all_markets"
            assert run["manifest"]["parameter_count"] == run["summary"]["parameter_count"] == 4
            assert run["manifest"]["completed_evaluations"] == 12
            assert run["manifest"]["completion_status"] == "completed_with_skips"
            assert store.artifact_path(run).read_bytes() == source.read_bytes()
            assert not store.get_experiment(expected_experiment)["runnable"]
            assert client.post(f"/api/experiments/{expected_experiment}/run", headers=headers).status_code == 409
            base = f"/api/runs/{run_id}"
            results = client.get(base + "/results").json()
            assert results["total"] == len(results["rows"]) == 4
            assert len({r["parameter_id"] for r in results["rows"]}) == 4
            assert {(r["settings"]["threshold_fraction"], r["settings"]["horizon_days"]) for r in results["rows"]} == {
                (.1, 2), (.1, 10), (.99, 2), (.99, 10)}
            row = next(r for r in results["rows"] if r["settings"]["threshold_fraction"] == .1 and r["settings"]["horizon_days"] == 2)
            assert row["settings"]["grouping_scope"] == "all_markets"
            assert row["settings"]["minimum_group_closed_trades"] == 3
            assert "symbol" not in row["settings"]
            metrics = row["metrics"]
            assert metrics["eligible"] is True
            assert metrics["markets_in_scope"] == 4 and metrics["markets_evaluated"] == 3
            assert metrics["markets_skipped"] == 1 and metrics["markets_failed"] == 0
            assert metrics["markets_with_closed_trades"] == 2
            assert metrics["closed_trades"] == 3 and metrics["pending_trades"] == 1
            original_mean = 20/3 if analysis == "intraday-dip-spike-combined" else (2*(132/90-1)*100-20)/3
            assert metrics["mean_return_pct"] == pytest.approx(original_mean)
            detail_url = f"{base}/parameters/{row['parameter_id']}"
            trades = client.get(detail_url + "/trades").json()
            assert trades["total"] == len(trades["rows"]) == 4
            assert {t["symbol"] for t in trades["rows"]} == {"AAAUSDT", "BBBUSDT"}
            assert all(t["position_side"] == "long" for t in trades["rows"])
            if analysis == "intraday-dip-spike-combined":
                assert [t["trigger_type"] for t in trades["rows"]] == ["spike", "spike", "dip", "dip"]
            assert client.post("/api/shortlist", headers=headers,
                               json={"run_id": run_id, "parameter_id": row["parameter_id"]}).status_code == 201
            for mode, stop in (("original", None), ("stop80", -80), ("stop60", -60), ("stop40", -40)):
                params = {"accounting": mode}
                response = client.get(base + "/strategy-metrics", params=params)
                assert response.status_code == 200, response.text
                page = response.json()
                assert page["total"] == 4
                observed = next(r["metrics"] for r in page["rows"] if r["parameter_id"] == row["parameter_id"])
                assert next(c for c in page["columns"] if c["key"] == "eligible")["format"] == "boolean"
                closed = [t for t in trades["rows"] if t["outcome_status"] == "closed"]
                returns = [stop if stop is not None and t["mae_pct"] <= stop else t["strategy_return_pct"] for t in closed]
                mean = sum(returns)/len(returns)
                assert observed["mean_return_pct"] == pytest.approx(mean)
                assert observed["gross_pnl_usdt"] == pytest.approx(sum(returns))  # 100 USDT per trade.
                assert observed["total_spent_closed_usdt"] == 300
                assert observed["total_sale_proceeds_usdt"] == pytest.approx(300+sum(returns))
                assert observed["gross_return_on_spent_capital_pct"] == pytest.approx(mean)
                detail = client.get(detail_url, params=params).json()
                assert detail["metrics"]["mean_return_pct"] == pytest.approx(mean)
                assert detail["metrics"]["gross_pnl_usdt"] == pytest.approx(sum(returns))
                assert detail["equity"]["closed_trades"] == 3
                assert detail["equity"]["points"][-1]["cumulative_return_pct"] == pytest.approx(sum(returns))
                adjusted = client.get(detail_url + "/trades", params=params).json()["rows"]
                assert adjusted[-1]["stop_applied"] is False and adjusted[-1]["strategy_return_pct"] is None
                saved = next(r for r in client.get("/api/shortlist", params=params).json() if r["run_id"] == run_id)
                assert saved["metrics"]["mean_return_pct"] == pytest.approx(mean)
                empty = next(r for r in page["rows"] if r["settings"]["threshold_fraction"] == .99)
                assert empty["metrics"]["eligible"] is False
                assert empty["metrics"]["closed_trades"] == 0 and empty["metrics"]["mean_return_pct"] is None
                assert empty["metrics"]["gross_pnl_usdt"] == 0
                assert empty["metrics"]["gross_return_on_spent_capital_pct"] is None
            assert store.import_artifact(source)["status"] == "existing"
        assert len(store.runs()) == 3
        run_ids = [r["id"] for r in store.runs() if r["kind"] == "dip_all_markets"]
        assert store.compare(run_ids)["total"] == 0


@pytest.mark.parametrize("change", [
    "UPDATE sweep_metadata SET completion_status='partial'",
    "UPDATE sweep_metadata SET selected_trade_count=999",
    "DELETE FROM market_groups WHERE threshold_fraction=.1",
    "UPDATE parameter_results SET closed_count=999",
    "UPDATE parameter_trades SET position_side='short'",
])
def test_reject_invalid_market_groups(tmp_path, market_group_sources, change):
    source = tmp_path / "invalid.duckdb"
    shutil.copyfile(market_group_sources["intraday-drop"], source)
    with closing(duckdb.connect(str(source))) as db:
        db.execute(change)
    store = Store(tmp_path / "lab")
    with pytest.raises(ValueError):
        store.import_artifact(source)
    assert store.runs() == []


@pytest.mark.parametrize("field,value", [("grouping_scope", "per_symbol"), ("minimum_group_closed_trades", -1)])
def test_reject_invalid_group_policy(tmp_path, market_group_sources, field, value):
    source = tmp_path / "invalid.duckdb"
    shutil.copyfile(market_group_sources["intraday-drop"], source)
    with closing(duckdb.connect(str(source))) as db:
        grid = json.loads(db.execute("SELECT parameter_grid_json FROM sweep_metadata").fetchone()[0])
        grid[field] = value
        db.execute("UPDATE sweep_metadata SET parameter_grid_json=?", [json.dumps(grid)])
    store = Store(tmp_path / "lab")
    with pytest.raises(ValueError):
        store.import_artifact(source)
    assert store.runs() == []


def test_all_markets_unavailable_still_imports_requested_groups(tmp_path, monkeypatch):
    study = importlib.import_module("02e_intraday_dip_all_markets").Sweep()
    for key, value in {"OUTPUT_DIR": tmp_path, "THRESHOLDS": (.1, .2), "HORIZON_DAYS": (2,),
                       "MIN_CLOSED_TRADES": 0, "MAX_WORKERS": 1, "SOURCE_CUTOFF_UTC": "2024-01-07T23:55:00Z"}.items():
        monkeypatch.setattr(study, key, value)
    monkeypatch.setattr(study, "select_source_symbols", lambda *_: (["MISSINGUSDT"], 1))
    monkeypatch.setattr(study, "iter_research_histories", lambda *_: (item for item in (FileNotFoundError("No history"),)))
    study.main()
    store = Store(tmp_path / "lab")
    receipt = store.import_artifact(tmp_path / study.ARTIFACT_OUTPUT_FILENAME)
    assert receipt["status"] == "imported"
    results = store.results(receipt["run_id"], mode="stop80")
    assert results["total"] == 2
    assert all(r["metrics"]["eligible"] is False and r["metrics"]["mean_return_pct"] is None for r in results["rows"])
    store.delete_run(receipt["run_id"])
    assert store.import_artifact(tmp_path / study.ARTIFACT_OUTPUT_FILENAME)["status"] == "deleted"


def test_market_group_browser(tmp_path, market_group_sources):
    node = shutil.which("node")
    chrome = Path("C:/Program Files/Google/Chrome/Application/chrome.exe")
    if not node or not chrome.is_file():
        pytest.skip("Chrome and Node needed for isolated browser verification")
    app = create_app(tmp_path / "lab", output_root=next(iter(market_group_sources.values())).parent)
    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    sock.listen(128)
    server = uvicorn.Server(uvicorn.Config(app, log_level="warning", access_log=False))
    thread = Thread(target=server.run, kwargs={"sockets": [sock]}, daemon=True)
    thread.start()
    try:
        deadline = time.monotonic()+10
        while not server.started and time.monotonic()<deadline:
            time.sleep(.1)
        assert server.started
        result = subprocess.run([node, str(LAB / "tests" / "verify_volatility_browser.js"), str(tmp_path),
                                 str(sock.getsockname()[1]), str(chrome), "all_markets"],
                                capture_output=True, text=True, encoding="utf-8", timeout=90)
        assert result.returncode == 0, result.stdout+result.stderr
        assert (tmp_path / "all-markets-desktop.png").is_file()
        assert (tmp_path / "all-markets-mobile.png").is_file()
    finally:
        server.should_exit = True
        thread.join(10)
        sock.close()
