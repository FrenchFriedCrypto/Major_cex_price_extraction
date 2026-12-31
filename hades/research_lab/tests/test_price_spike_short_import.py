"""Short Spike Price databases through the immutable Lab catalog and API."""

from contextlib import closing
import importlib
from pathlib import Path
import shutil
import statistics
import sys

import duckdb
from fastapi.testclient import TestClient
import pytest

LAB = Path(__file__).resolve().parents[1]
for root in (LAB, LAB.parent):
    if str(root) not in sys.path:
        sys.path.insert(0, str(root))

from lab.app import create_app  # noqa: E402
from lab.store import Store  # noqa: E402
from test_lab import request_headers  # noqa: E402


@pytest.mark.parametrize(
    "fixture,kind,count",
    [
        ("pooled_price_spike_short_source", "price_spike_short_all_markets", 24),
        ("price_spike_short_source", "price_spike_short", 4),
    ],
)
def test_short_spike_import_api(tmp_path, request, fixture, kind, count):
    source = request.getfixturevalue(fixture)
    original = source.read_bytes()
    app = create_app(tmp_path / "lab", output_root=source.parent.parent)
    store = app.state.store
    with TestClient(app, base_url="http://localhost") as client:
        headers = request_headers(client)
        receipt = next(
            r
            for r in client.post("/api/import", headers=headers).json()
            if r["source"] == str(source)
        )
        assert receipt["status"] == "imported", receipt
        run = store.get_run(receipt["run_id"])
        assert run["kind"] == kind and run["summary"]["parameter_count"] == count
        assert store.artifact_path(run).read_bytes() == original
        experiment = store.get_experiment(run["experiment_id"])
        assert (
            not experiment["runnable"]
            and "05a_spike_price_short.py" in experiment["retired_reason"]
        )
        assert (
            client.post(
                f"/api/experiments/{experiment['id']}/run", headers=headers
            ).status_code
            == 409
        )
        payload = {"name": "Short spike review", "spec": experiment["spec"]}
        assert (
            client.put(
                f"/api/experiments/{experiment['id']}", headers=headers, json=payload
            ).status_code
            == 200
        )
        payload["spec"] = {**experiment["spec"], "parameter_grid": {}}
        assert (
            client.put(
                f"/api/experiments/{experiment['id']}", headers=headers, json=payload
            ).status_code
            == 409
        )
        base = f"/api/runs/{run['id']}"
        results = client.get(base + "/results").json()
        assert results["total"] == len(results["rows"]) == count
        assert all(r["settings"]["position_side"] == "short" for r in results["rows"])
        grouped = kind.endswith("all_markets")
        assert client.get(base + "/results?benchmark=UNKNOWN").json()["total"] == 0
        if grouped:
            assert all(
                r["settings"]["grouping_scope"] == "all_markets"
                and "symbol" not in r["settings"]
                for r in results["rows"]
            )
        else:
            assert (
                client.get(base + "/results?benchmark=AAAUSDT").json()["total"] == count
            )
            assert any(r["metrics"]["worst_return_pct"] < -100 for r in results["rows"])
        row = next(
            r
            for r in results["rows"]
            if r["settings"]["window_days"] == 3 and r["settings"]["forward_days"] == 2
        )
        detail_url = base + f"/parameters/{row['parameter_id']}"
        trades = client.get(detail_url + "/trades?limit=100").json()["rows"]
        assert all(t["position_side"] == "short" for t in trades)
        closed = [t for t in trades if t["outcome_status"] == "closed"]
        assert len(closed) == row["metrics"]["closed_trades"] > 1
        assert all(t["mae_pct"] < -100 for t in closed)
        assert any(t["outcome_status"] == "unresolved" for t in trades)
        if grouped:
            assert {t["symbol"] for t in trades} == {"AAAUSDT", "BBBUSDT"}
        assert (
            client.post(
                "/api/shortlist",
                headers=headers,
                json={"run_id": run["id"], "parameter_id": row["parameter_id"]},
            ).status_code
            == 201
        )
        for mode, stop in (
            ("original", None),
            ("stop80", -80),
            ("stop60", -60),
            ("stop40", -40),
        ):
            params = {"accounting": mode}
            response = client.get(base + "/strategy-metrics", params=params)
            assert response.status_code == 200, response.text
            assert response.json()["total"] == count
            metrics = next(
                r["metrics"]
                for r in response.json()["rows"]
                if r["parameter_id"] == row["parameter_id"]
            )
            detail = client.get(detail_url, params=params).json()
            (saved,) = client.get("/api/shortlist", params=params).json()
            values = [
                t["strategy_return_pct"] if stop is None else stop for t in closed
            ]
            for actual in (metrics, detail["metrics"], saved["metrics"]):
                assert actual["mean_return_pct"] == pytest.approx(
                    statistics.mean(values)
                )
                assert actual["median_return_pct"] == pytest.approx(
                    statistics.median(values)
                )
                assert actual["worst_return_pct"] == pytest.approx(min(values))
                if grouped:
                    assert actual["eligible"] == row["metrics"]["eligible"]
            assert metrics["stddev_return_pct"] == pytest.approx(
                statistics.stdev(values)
            )
            assert detail["equity"]["points"][-1][
                "cumulative_return_pct"
            ] == pytest.approx(sum(values))
            evidence = client.get(detail_url + "/trades", params=params).json()["rows"]
            assert all(
                t["stop_applied"] is (stop is not None)
                for t in evidence
                if t["outcome_status"] == "closed"
            )
            assert all(
                not t["stop_applied"]
                for t in evidence
                if t["outcome_status"] != "closed"
            )
            if grouped:
                empty = next(
                    r for r in results["rows"] if r["settings"]["forward_days"] == 100
                )
                empty_detail = client.get(
                    base + f"/parameters/{empty['parameter_id']}", params=params
                ).json()
                assert empty_detail["metrics"]["mean_return_pct"] is None
                assert empty_detail["equity"]["points"] == []
        assert client.post("/api/import", headers=headers).status_code == 200
        assert len(store.runs()) == 1 and source.read_bytes() == original


@pytest.mark.parametrize(
    "fixture", ["pooled_price_spike_short_source", "price_spike_short_source"]
)
@pytest.mark.parametrize(
    "mutation",
    ["direction", "entry", "exit", "strategy", "sign", "mae", "method", "count"],
)
def test_short_spike_rejects_invalid_evidence(tmp_path, request, fixture, mutation):
    source = request.getfixturevalue(fixture)
    path = tmp_path / "invalid.duckdb"
    shutil.copyfile(source, path)
    table = "parameter_trades" if fixture.startswith("pooled") else "qualifying_trades"
    changes = {
        "direction": f"UPDATE {table} SET position_side='long'",
        "entry": f"UPDATE {table} SET entry_side='buy'",
        "exit": f"UPDATE {table} SET exit_side='sell' WHERE status='closed'",
        "strategy": f"UPDATE {table} SET strategy_id='rolling_doubling_initial_hit_forward_returns'",
        "sign": f"UPDATE {table} SET gross_return_pct=-gross_return_pct WHERE status='closed'",
        "mae": f"UPDATE {table} SET mae_pct=1 WHERE status='closed'",
        "method": "UPDATE sweep_metadata SET methodology_version='spikescope.daily-first-close-hit.v1'",
        "count": "UPDATE sweep_metadata SET qualifying_trade_count=999999",
    }
    with closing(duckdb.connect(str(path))) as db:
        db.execute(changes[mutation])
    store = Store(tmp_path / "lab")
    with pytest.raises(ValueError):
        store.import_artifact(path)
    assert not store.runs()


def test_short_and_long_spike_outputs_coexist(
    tmp_path, pooled_price_spike_source, pooled_price_spike_short_source
):
    output = tmp_path / "both"
    output.mkdir()
    long_path = output / pooled_price_spike_source.name
    short_path = output / "spike_price_short" / pooled_price_spike_short_source.name
    short_path.parent.mkdir()
    shutil.copyfile(pooled_price_spike_source, long_path)
    shutil.copyfile(pooled_price_spike_short_source, short_path)
    store = Store(tmp_path / "lab")
    sources = {str(long_path), str(short_path)}
    receipts = [r for r in store.import_existing(output) if r["source"] in sources]
    assert len(receipts) == 2 and all(r["status"] == "imported" for r in receipts), (
        receipts
    )
    assert {r["kind"] for r in store.runs()} == {
        "price_spike_all_markets",
        "price_spike_short_all_markets",
    }
    assert {e["id"] for e in store.experiments()} == {
        "price-spike-all-markets",
        "price-spike-short-all-markets",
    }
    for listing in store.runs():
        run = store.get_run(listing["id"])
        assert (
            store.artifact_path(run).read_bytes()
            == Path(run["source_path"]).read_bytes()
        )
    assert all(
        r["status"] == "existing"
        for r in store.import_existing(output)
        if r["source"] in sources
    )
    assert store.compare([r["id"] for r in store.runs()])["total"] == 0


def test_empty_short_spike_keeps_pooled_grid(tmp_path, pooled_price_spike_inputs):
    path = tmp_path / "empty-short.duckdb"
    assert (
        importlib.import_module("05a_spike_price_short").main(
            [
                *pooled_price_spike_inputs,
                "--target-return-pcts",
                "999999",
                "--output",
                str(path.with_suffix(".json")),
                "--trades-output",
                str(path),
            ]
        )
        == 0
    )
    app = create_app(tmp_path / "lab")
    store = app.state.store
    run_id = store.import_artifact(path)["run_id"]
    with TestClient(app, base_url="http://localhost") as client:
        for mode in ("original", "stop80", "stop60", "stop40"):
            response = client.get(
                f"/api/runs/{run_id}/strategy-metrics", params={"accounting": mode}
            )
            assert response.status_code == 200, response.text
            assert response.json()["total"] == 12
            assert all(
                r["metrics"]["mean_return_pct"] is None and not r["metrics"]["eligible"]
                for r in response.json()["rows"]
            )
            parameter = response.json()["rows"][0]["parameter_id"]
            detail = client.get(
                f"/api/runs/{run_id}/parameters/{parameter}",
                params={"accounting": mode},
            ).json()
            assert detail["equity"]["points"] == []


def test_dashboard_and_lab_read_the_same_short_spike_generation(tmp_path, pooled_price_spike_short_source):
    from dashboard.engine.app import create_app as create_dashboard

    source = pooled_price_spike_short_source
    lab = create_app(tmp_path / "lab", output_root=source.parent.parent)
    dashboard = create_dashboard("real", tmp_path / "dashboard", start_jobs=False,
                                 standalone_research_paths={"spike-price-short": source})
    with TestClient(lab, base_url="http://localhost") as lab_client, \
         TestClient(dashboard, base_url="http://127.0.0.1") as dashboard_client:
        receipt = lab.state.store.import_artifact(source)
        base = f"/api/runs/{receipt['run_id']}"
        archived = lab_client.get(base + "/strategy-metrics", params={"accounting": "original"})
        current = dashboard_client.get("/api/research/spike-price-short/results")
        assert archived.status_code == current.status_code == 200
        archive_rows, current_rows = archived.json(), current.json()
        assert archive_rows["total"] == current_rows["total"] == len(current_rows["rows"]) == 24
        expected = {row["parameter_id"]: (row["settings"], row["metrics"]) for row in archive_rows["rows"]}
        assert {row["parameter_id"]: (row["settings"], row["metrics"]) for row in current_rows["rows"]} == expected
        run = lab.state.store.get_run(receipt["run_id"])
        overview = dashboard_client.get("/api/research/spike-price-short/overview").json()
        assert overview["generated_at"] == run["manifest"]["generated_at_utc"]
        assert overview["methodology"] == run["methodology"]
