"""Real miniature TWAP artifacts, isolated persistence and API/browser flows."""

from contextlib import closing
from datetime import timedelta
import importlib
import json
from pathlib import Path
import re
import shutil
import socket
import sqlite3
import statistics
import subprocess
import sys
from threading import Thread
import time

import duckdb
import pandas as pd
import pytest
import uvicorn
from fastapi.testclient import TestClient

LAB = Path(__file__).resolve().parents[1]
for import_root in (LAB, LAB.parent):
    if str(import_root) not in sys.path:
        sys.path.insert(0, str(import_root))
from lab.app import create_app  # noqa: E402
from lab import accounting, artifacts  # noqa: E402
from lab import jobs  # noqa: E402
from lab.models import CombinedSpec, SweepSpec, ExperimentInput  # noqa: E402
from lab.store import Store  # noqa: E402

research = importlib.import_module("01_crash_twap")
import lib_candle  # noqa: E402


@pytest.fixture(scope="module")
def source_root(tmp_path_factory):
    root = tmp_path_factory.mktemp("twap-lab-sources")
    dates = pd.date_range("2024-01-01", periods=14)
    benchmark = [100, 130, 130, 90, 90, 120, 120, 80, 80, 80, 80, 80, 80, 80]
    altcoin = [15, 15, 15, 15, 15, 18, 16, 15, 15, 15, 15, 12, 12, 12]
    frames = {
        "BTCUSDT": pd.DataFrame({"open": benchmark, "high": [p+1 for p in benchmark], "low": [p-1 for p in benchmark], "close": benchmark, "volume": 100.}, index=dates, dtype=float),
        "AAAUSDT": pd.DataFrame({"open": 15., "high": 25., "low": 10., "close": altcoin, "volume": 100.}, index=dates, dtype=float),
    }
    config = dict(start_date="2024-01-02", end_date="2024-01-14", universe_symbols=["AAAUSDT"], benchmark_symbols=["BTCUSDT"],
                  crash_window_days=1, crash_day_volume_top_n=1, retest_window_days=2, retest_tolerances=[.01],
                  breadth_thresholds=[.5], post_signal_candidate_window_days=1, open_entry_delay_days=1,
                  open_entry_split_days=1, forward_windows=[2, 4])
    crash = root / "crash_twap_parameter_sweep.duckdb"
    spike = root / "spike_twap" / "spike_twap_parameter_sweep.duckdb"
    for cls, threshold, path in ((research.ResolvedStudyConfig,-.20,crash),(research.ResolvedSpikeStudyConfig,.20,spike)):
        spec = cls(crash_threshold=threshold, **config)
        grid = {key:[getattr(spec,key)] for key in research.SWEEP_GRID_DEFAULTS}
        # Use the complete miniature grid here to exercise lab persistence.
        with pytest.MonkeyPatch.context() as patch:
            patch.setattr(research, "MIN_CLOSED_TRADES", 0)
            research.run_sweep(research, research.SweepConfig(spec,grid,path),ohlcv_by_symbol=frames,workers=1,duckdb_worker_threads=1)
    market = root / "market"
    connection = lib_candle.initialize_database("1d", data_dir=market)
    try:
        for symbol, frame in frames.items():
            rows = [(day, *row, day + timedelta(days=1, seconds=-1))
                    for day, row in zip(frame.index, frame.itertuples(index=False, name=None))]
            lib_candle.append_candles("1d", symbol, pd.DataFrame(rows, columns=lib_candle.RAW_COLUMNS),
                                      data_dir=market, connection=connection)
        lib_candle.set_migration_complete(connection, True)
    finally:
        connection.close()
    with closing(sqlite3.connect(root / "batches.db")) as db:
        db.execute("CREATE TABLE batch_top_symbols(symbol TEXT)")
        db.execute("INSERT INTO batch_top_symbols VALUES ('AAAUSDT')")
        db.commit()
    for policy, directory in (("long_only", "twap_combined"), ("crash_long_spike_short", "twap_combined_long_short")):
        spec = CombinedSpec(position_policy=policy, start_date="2024-01-02", end_date="2024-01-14",
                            benchmark_symbols=["BTCUSDT"], crash_window_days_grid=[1], crash_threshold_grid=[.2],
                            crash_day_volume_top_n_grid=[1], retest_window_days_grid=[2], retest_tolerances=[.01],
                            breadth_thresholds=[.5], post_signal_candidate_window_days_grid=[1],
                            open_entry_delay_days_grid=[1], open_entry_split_days_grid=[1], forward_windows=[2,4])
        command = [sys.executable, str(LAB.parent / jobs.COMBINED_PRODUCERS[policy]), *spec.producer_args(),
                   "--data-dir", str(market), "--batches-db", str(root / "batches.db"),
                   "--artifact-path", str(root / directory / "sweep.duckdb")]
        result = subprocess.run(command, capture_output=True, text=True, encoding="utf-8")
        assert result.returncode == 0, result.stdout + result.stderr
    return root


@pytest.fixture
def lab_root(tmp_path, source_root, monkeypatch):
    command_for = jobs.command_for

    def fixture_command(*args, **kwargs):
        command, output, spec = command_for(*args, **kwargs)
        if spec.kind == "combined":
            command += ["--data-dir", str(source_root / "market"), "--batches-db", str(source_root / "batches.db")]
        return command, output, spec

    monkeypatch.setattr(jobs, "command_for", fixture_command)
    root = tmp_path / "lab"
    store = Store(root)
    result = store.import_existing(source_root)
    assert [r["status"] for r in result] == ["imported"]*4
    return root


def request_headers(client):
    page = client.get("/")
    token = re.search(r'<meta name="lab-token" content="([^"]+)"', page.text).group(1)
    return {"X-Lab-Token": token, "Origin": "http://localhost"}


def by_kind(runs, kind):
    return next(r for r in runs if r["kind"] == kind)


def test_import_standalone_without_directional_artifacts(tmp_path, source_root):
    store = Store(tmp_path / "late")
    first = store.import_artifact(source_root / "twap_combined" / "sweep.duckdb")
    second = store.import_artifact(source_root / "twap_combined_long_short" / "sweep.duckdb")
    assert store.compare([first["run_id"], second["run_id"]])["total"] == 2
    run = store.get_run(first["run_id"])
    assert run["spec"]["position_policy"] == "long_only"
    assert "crash_run_id" not in run["spec"] and "spike_run_id" not in run["spec"]
    assert store.get_experiment(run["experiment_id"])["runnable"]
    mtime = store.artifact_path(run).stat().st_mtime_ns
    assert [r["status"] for r in store.import_existing(source_root)] == ["imported", "imported", "existing", "existing"]
    assert all(r["status"] == "existing" for r in store.import_existing(source_root))
    assert store.artifact_path(run).stat().st_mtime_ns == mtime
    assert store.compare([first["run_id"], by_kind(store.runs(),"crash")["id"]])["total"] == 0


def test_repeat_import_skips_unchanged_and_deleted_generations(lab_root, source_root, monkeypatch):
    store = Store(lab_root)
    combined = next(run for run in store.runs() if run["kind"] == "combined")
    store.delete_run(combined["id"])

    def unexpected_inspection(_path):
        pytest.fail("An unchanged or deleted generation must not trigger full validation")

    monkeypatch.setattr(artifacts, "inspect_artifact", unexpected_inspection)
    receipts = store.import_existing(source_root)
    assert sorted(receipt["status"] for receipt in receipts) == ["deleted", "existing", "existing", "existing"]


def test_modified_twap_source_with_same_manifest_still_validated(tmp_path, source_root):
    source = tmp_path / "combined.duckdb"
    shutil.copyfile(source_root / "twap_combined" / "sweep.duckdb", source)
    store = Store(tmp_path / "lab")
    run_id = store.import_artifact(source)["run_id"]
    archived = store.artifact_path(store.get_run(run_id))
    archive_bytes = archived.read_bytes()
    with closing(duckdb.connect(str(source))) as db:
        assert db.execute("SELECT count(*) FROM parameter_trades WHERE status='closed'").fetchone()[0]
        db.execute("UPDATE parameter_trades SET mae_pct=1 WHERE status='closed'")
    with pytest.raises(ValueError, match="parameter_trades"):
        store.import_artifact(source)
    assert archived.read_bytes() == archive_bytes
    assert len(store.runs()) == 1


@pytest.mark.parametrize("policy", ["long_only", "crash_long_spike_short"])
def test_api_workflow_and_frozen_history(lab_root, source_root, policy):
    with TestClient(create_app(lab_root,output_root=source_root),base_url="http://localhost") as client:
        headers = request_headers(client)
        assert client.post("/api/notes",json={"title":"Should fail"}).status_code == 403
        assert client.post("/api/notes",json={"title":"Should fail"},headers={**headers,"Origin":"http://untrusted.local"}).status_code == 403
        initial = client.get("/api/bootstrap").json()
        runs = initial["runs"]
        crash = by_kind(runs,"crash")
        combined_runs = [r for r in runs if r["kind"] == "combined"]
        replay = next(r for r in combined_runs if r['methodology'] == artifacts.COMBINED_METHODS[artifacts.COMBINED_POLICY_APPS[policy]])
        comparison = client.get("/api/compare",params=[("run_ids",r["id"]) for r in combined_runs]+[("ranking","delta")]).json()
        assert comparison["total"] == 2
        assert all(len(row["values"]) == 2 for row in comparison["rows"])
        assert comparison["rows"][0]["settings"]["benchmark_symbol"] == "BTCUSDT"
        assert client.get(f"/api/runs/{crash['id']}/results?benchmark=ETHUSDT").json()["total"] == 0
        param = client.get(f"/api/runs/{replay['id']}/results?limit=1").json()["rows"][0]
        parameter_id = param["parameter_id"]
        assert client.get(f"/api/runs/{replay['id']}/parameters/{parameter_id}/trades").json()["total"] > 0
        shortlist = {"run_id":replay["id"],"parameter_id":parameter_id,"status":"investigating","label":"Candidate","notes":"Risk review"}
        assert client.post("/api/shortlist",json=shortlist,headers=headers).status_code == 201
        assert client.put("/api/shortlist",json={**shortlist,"notes":"Edited"},headers=headers).status_code == 200
        assert client.post("/api/shortlist",json=shortlist,headers=headers).status_code == 201
        assert client.get("/api/shortlist").json()[0]["notes"] == "Edited"
        note = client.post("/api/notes",json={"title":"Finding","body":"Initial","run_id":replay["id"]},headers=headers).json()
        assert client.put(f"/api/notes/{note['id']}",json={"title":"Finding","body":"Revised","run_id":replay["id"]},headers=headers).status_code == 200
        definition = {"name":"New experiment","hypothesis":"Repeat the original schedule","status":"investigating",
                      "spec":client.get(f"/api/runs/{replay['id']}").json()["spec"]}
        bad = {**definition,"spec":{**definition["spec"],"spike_run_id":crash["id"]}}
        assert client.post("/api/experiments",json=bad,headers=headers).status_code == 422
        created = client.post("/api/experiments",json=definition,headers=headers)
        assert created.status_code == 201, created.text
        experiment = created.json()
        run = client.post(f"/api/experiments/{experiment['id']}/run",headers=headers).json()
        deadline = time.monotonic()+30
        while time.monotonic()<deadline:
            fresh = client.get(f"/api/runs/{run['id']}").json()
            if fresh["state"] not in {"queued","running"}:
                break
            time.sleep(.1)
        assert fresh["state"] == "complete", client.get(f"/api/runs/{run['id']}/log").text
        assert fresh["summary"]["parameter_count"] == 2
        assert client.get(f"/api/runs/{run['id']}/log").text
        edited = {**definition,"name":"Renamed experiment","hypothesis":"New hypothesis"}
        assert client.put(f"/api/experiments/{experiment['id']}",json=edited,headers=headers).status_code == 200
        assert client.get(f"/api/runs/{run['id']}").json()["experiment_name"] == definition["name"]
        assert client.get("/api/compare",params=[("run_ids",replay["id"]),("run_ids",run["id"])]).json()["total"] == 2
    with TestClient(create_app(lab_root),base_url="http://localhost") as reopened:
        assert reopened.get("/api/notes").json()[0]["body"] == "Revised"
        assert reopened.get("/api/shortlist").json()[0]["notes"] == "Edited"
        assert len(reopened.get("/api/runs").json()) == 5


def test_scope_mismatch_and_validation(lab_root, source_root, tmp_path):
    store = Store(lab_root)
    runs = store.runs()
    crash = by_kind(runs,"crash")
    source = tmp_path / "different.duckdb"
    shutil.copyfile(source_root / "spike_twap" / "spike_twap_parameter_sweep.duckdb",source)
    with closing(duckdb.connect(str(source))) as db:
        manifest=json.loads(db.execute("SELECT manifest_json FROM manifest").fetchone()[0])
        manifest["source"]["fingerprint_sha256"]="1"*64
        manifest["artifact_id"]="different-generation"
        db.execute("UPDATE manifest SET manifest_json=?",[json.dumps(manifest)])
    new = store.import_artifact(source)
    result = store.compare([crash["id"],new["run_id"]])
    assert result["total"] == 0 and "fingerprints" in result["reason"]
    with pytest.raises(ValueError):
        SweepSpec(kind="crash",crash_threshold_grid=[-.2])
    assert "altcoins" not in SweepSpec(kind="crash", altcoins=["AAAUSDT"]).producer_config()


def test_only_one_active_run_and_interrupted_run_preserves_history(lab_root):
    store = Store(lab_root)
    experiment = next(e for e in store.experiments() if e["spec"]["kind"] == "combined")
    reserved = store.reserve_run(experiment["id"])
    with pytest.raises(ValueError, match="Another research run is active"):
        store.reserve_run(experiment["id"])
    store.mark_running(reserved["id"])
    store.interrupt_previous()
    assert store.get_run(reserved["id"])["state"] == "failed"
    assert "stopped before completion" in store.get_run(reserved["id"])["error"]
    assert len([r for r in store.runs() if r["state"] == "complete"]) == 4
    second = store.reserve_run(experiment["id"])
    store.mark_failed(second["id"], "Fixture")


def test_complete_strategy_metrics_read_from_archived_sweep(lab_root):
    store = Store(lab_root)
    runs = store.runs()
    with TestClient(create_app(lab_root), base_url="http://localhost") as client:
        for run in runs:
            kind = run["kind"]
            endpoint = f"/api/runs/{run['id']}/strategy-metrics"
            response = client.get(endpoint, params={"limit": 1})
            assert response.status_code == 200, response.text
            result = response.json()
            assert result["total"] == 2
            assert len([col for col in result["columns"] if col["group"] == "strategy"]) == 14
            row = result["rows"][0]
            metrics = row["metrics"]
            path = store.artifact_path(store.get_run(run["id"]))
            with closing(duckdb.connect(str(path), read_only=True)) as db:
                if kind == "combined":
                    expected = db.execute("""SELECT mean_return_pct,return_stddev_pct,worst_return_pct,best_return_pct,
                        closed_count,trade_count,(SELECT count(*) FROM candidate_decisions c WHERE c.parameter_id=p.parameter_id AND c.accepted)
                        FROM parameter_results p WHERE parameter_id=?""",
                        [row["parameter_id"]]).fetchone()
                else:
                    expected = db.execute("""SELECT average_return_pct,sample_stddev_return_pct,min_completed_return_pct,max_completed_return_pct,
                        returned_filled_count,filled_count,candidates_count FROM parameter_metrics WHERE parameter_id=?""",
                        [row["parameter_id"]]).fetchone()
            assert [metrics[key] for key in ("mean_return_pct", "stddev_return_pct", "worst_return_pct", "best_return_pct",
                    "closed_trades", "filled_count", "candidates")] == list(expected)
            assert metrics["completion_rate_pct"] == pytest.approx(100 * expected[4] / expected[5])
            assert metrics["fill_rate_pct"] == pytest.approx(100 * expected[5] / expected[6])
            assert client.get(endpoint, params={"min_closed": 99999}).json()["total"] == 0
            assert client.get(endpoint, params={"sort": "invalid"}).status_code == 400
            assert client.get(endpoint, params={"benchmark": "ETHUSDT"}).json()["total"] == 0
            ordered = client.get(endpoint, params={"sort":"closed_trades","descending":False}).json()["rows"]
            assert [r["metrics"]["closed_trades"] for r in ordered] == sorted(r["metrics"]["closed_trades"] for r in ordered)


@pytest.mark.parametrize("mode,threshold", [("stop80", -80), ("stop60", -60), ("stop40", -40)])
def test_fixed_stop_threshold_and_combined_basket_accounting(mode, threshold):
    with closing(duckdb.connect(":memory:")) as db:
        db.execute("""CREATE TABLE parameter_trades(
            parameter_id VARCHAR, source_event_id VARCHAR, direction VARCHAR,
            position_side VARCHAR, gross_return_pct DOUBLE, mae_pct DOUBLE, outcome_status VARCHAR, first_entry_date DATE)""")
        db.execute("CREATE TABLE sweep_metadata(cutoff_utc TIMESTAMPTZ); INSERT INTO sweep_metadata VALUES ('2024-01-10 23:59:59+00')")
        db.execute("CREATE TABLE signal_decisions(parameter_id VARCHAR,event_id VARCHAR,accepted BOOLEAN,busy_until DATE); INSERT INTO signal_decisions VALUES ('p','a',true,'2024-01-05'),('p','b',true,'2024-01-06'),('p','c',true,'2024-01-11')")
        db.executemany("INSERT INTO parameter_trades VALUES (?,?,?,?,?,?,?,NULL)", [
            ("p", "a", "crash", "long", 50, threshold, "closed"),
            ("p", "a", "crash", "long", 20, threshold + .01, "closed"),
            ("p", "b", "spike", "short", -120, -130, "closed"),
            ("p", "b", "spike", "short", 30, None, "closed"),
            ("p", "c", "spike", "short", None, -90, "pending_horizon"),
        ])
        metrics = dict(zip([c[0] for c in db.execute(accounting.aggregate_query(artifacts.STANDALONE, mode=mode)).description],
                           db.fetchone()))
    returns = [threshold, 20, threshold, 30]
    assert metrics["stopped_trades"] == 2
    assert metrics["closed_observations"] == 4
    assert metrics["unmeasured_mae_trades"] == 1
    assert metrics["mean_return_pct"] == pytest.approx(statistics.mean(returns))
    assert metrics["median_return_pct"] == statistics.median(returns)
    assert metrics["stddev_return_pct"] == pytest.approx(statistics.stdev(returns))
    assert metrics["win_rate_pct"] == 50
    assert metrics["worst_return_pct"] == metrics["worst_mae_pct"] == threshold
    assert metrics["best_return_pct"] == 30
    assert metrics["mae_count"] == 3
    assert metrics["mean_mae_pct"] == pytest.approx(statistics.mean([threshold, threshold + .01, threshold]))
    assert metrics["long_mean_return_pct"] == (threshold + 20) / 2
    assert metrics["short_mean_return_pct"] == (threshold + 30) / 2
    assert metrics["fully_closed_baskets"] == 2
    assert metrics["mean_basket_return_pct"] == (2 * threshold + 50) / 4
    assert metrics["basket_win_rate_pct"] == 0


def test_equity_uses_all_closed_trades_and_actual_exit_dates(tmp_path):
    path = tmp_path / "equity.duckdb"
    with closing(duckdb.connect(str(path))) as db:
        db.execute("""CREATE TABLE trades(parameter_id VARCHAR, entry_date DATE, exit_date DATE,
            outcome_status VARCHAR, strategy_return_pct DOUBLE, mae_pct DOUBLE)""")
        db.executemany("INSERT INTO trades VALUES (?,?,?,?,?,?)", [
            ("p", "2024-01-01", "2024-01-04", "closed", -2, -5),
            *[("p", "2024-01-02", "2024-01-03", "closed", 2, -10)] * 60,
            ("p", "2024-01-02", "2024-01-03", "closed", 10, -80),
            ("p", "2024-01-01", None, "pending_horizon", None, -90),
            ("p", "2024-01-01", None, "missing_exit_candle", None, None),
            ("other", "2024-01-01", "2024-01-03", "closed", 999, None),
        ])
    original = accounting.read_equity(path, "crash", "p")
    assert original == {"closed_trades": 62, "points": [
        {"date": "2024-01-01", "cumulative_return_pct": 0},
        {"date": "2024-01-03", "cumulative_return_pct": 130},
        {"date": "2024-01-04", "cumulative_return_pct": 128},
    ]}
    for mode, threshold in (("stop80", -80), ("stop60", -60), ("stop40", -40)):
        stopped = accounting.read_equity(path, "crash", "p", mode=mode)
        assert stopped["closed_trades"] == 62
        assert [p["cumulative_return_pct"] for p in stopped["points"]] == [0, 120 + threshold, 118 + threshold]
    assert accounting.read_equity(path, "crash", "absent") == {"closed_trades": 0, "points": []}


def test_parameter_equity_matches_archived_trades(lab_root):
    store = Store(lab_root)
    with TestClient(create_app(lab_root), base_url="http://localhost") as client:
        for run in store.runs():
            table, key = accounting.trade_source(artifacts.storage_kind(run))
            param = store.results(run["id"])["rows"][0]
            parameter_id = param["parameter_id"]
            endpoint = f"/api/runs/{run['id']}/parameters/{parameter_id}"
            with closing(duckdb.connect(str(store.artifact_path(store.get_run(run["id"]))), read_only=True)) as db:
                trades = db.execute(f"""SELECT entry_date,exit_date,strategy_return_pct,mae_pct
                    FROM {table} WHERE {key}=? AND outcome_status='closed' ORDER BY exit_date""",
                    [parameter_id]).fetchall()
            for mode, threshold in (("original", None), ("stop80", -80), ("stop60", -60), ("stop40", -40)):
                response = client.get(endpoint, params={"accounting": mode})
                assert response.status_code == 200, response.text
                detail = response.json()
                equity = detail["equity"]
                assert equity["return_mode"] == "simple"
                assert equity["closed_trades"] == detail["metrics"]["closed_trades"] == len(trades)
                points = equity["points"]
                if trades:
                    assert points[0] == {"date": min(t[0] for t in trades).isoformat(), "cumulative_return_pct": 0}
                    dates = sorted({t[1] for t in trades})
                    assert [point["date"] for point in points[1:]] == [date.isoformat() for date in dates]
                    for point, date in zip(points[1:], dates):
                        expected = sum(threshold if threshold is not None and mae is not None and mae <= threshold else ret
                                       for _, exit_date, ret, mae in trades if exit_date <= date)
                        assert point["cumulative_return_pct"] == pytest.approx(expected)
                else:
                    assert points == []
            assert client.get(f"/api/runs/{run['id']}/parameters/unknown").status_code == 404
            assert client.get(endpoint, params={"accounting": "invalid"}).status_code == 422


@pytest.mark.parametrize("mode,threshold", [("stop80", -80), ("stop60", -60), ("stop40", -40)])
def test_adjusted_accounting_across_lab_views(lab_root, mode, threshold):
    store = Store(lab_root)
    runs = store.runs()
    crash = by_kind(runs, "crash")
    run_id = crash["id"]
    path = store.artifact_path(store.get_run(run_id))
    # Manufacture a threshold touch in this isolated fixture only. Keeping the
    # raw return unchanged tests conversion of a recovered trade into a loss.
    with closing(duckdb.connect(str(path))) as db:
        parameter_id, trade_id, raw_return = db.execute(
            "SELECT parameter_id,trade_id,strategy_return_pct FROM trades WHERE outcome_status='closed' LIMIT 1"
        ).fetchone()
        db.execute("UPDATE trades SET mae_pct=-80 WHERE parameter_id=? AND trade_id=?", [parameter_id, trade_id])
        raw_returns = [r[0] for r in db.execute(
            "SELECT strategy_return_pct FROM trades WHERE parameter_id=? AND outcome_status='closed' AND trade_id<>?",
            [parameter_id, trade_id]).fetchall()]
    mtime = path.stat().st_mtime_ns
    base = f"/api/runs/{run_id}"
    params = {"accounting": mode}
    with TestClient(create_app(lab_root), base_url="http://localhost") as client:
        original = client.get(f"{base}/parameters/{parameter_id}").json()["metrics"]
        expected = statistics.mean([*raw_returns, threshold])
        detail = client.get(f"{base}/parameters/{parameter_id}", params=params)
        assert detail.status_code == 200, detail.text
        metrics = detail.json()["metrics"]
        assert metrics["stopped_trades"] == 1
        assert metrics["mean_return_pct"] == pytest.approx(expected)
        assert metrics["worst_mae_pct"] == metrics["worst_return_pct"] == threshold
        assert metrics["closed_trades"] == original["closed_trades"]
        trades = client.get(f"{base}/parameters/{parameter_id}/trades", params=params).json()["rows"]
        stopped = [t for t in trades if t["stop_applied"]]
        assert len(stopped) == 1
        assert stopped[0]["strategy_return_pct"] == stopped[0]["mae_pct"] == threshold
        assert stopped[0]["original_return_pct"] == raw_return
        assert all(t["strategy_return_pct"] == t["original_return_pct"] for t in trades if not t["stop_applied"])
        for route in ("results", "strategy-metrics"):
            response = client.get(f"{base}/{route}", params=params)
            assert response.status_code == 200, response.text
            row = next(r for r in response.json()["rows"] if r["parameter_id"] == parameter_id)
            assert row["metrics"]["mean_return_pct"] == pytest.approx(expected)
            assert row["metrics"]["stopped_trades"] == 1
        comparison = client.get("/api/compare", params=[("run_ids", r["id"]) for r in runs if r["kind"] != "combined"]+list(params.items()))
        assert comparison.status_code == 200, comparison.text
        assert comparison.json()["total"] == 2
        assert client.post("/api/shortlist", headers=request_headers(client),
                           json={"run_id": run_id, "parameter_id": parameter_id}).status_code == 201
        assert client.get("/api/shortlist", params=params).json()[0]["metrics"]["mean_return_pct"] == pytest.approx(expected)
        assert client.get(base, params=params).json()["summary"]["stopped_trade_observations"] == 1
        assert client.get(f"{base}/parameters/{parameter_id}").json()["metrics"] == original
        assert client.get(f"{base}/strategy-metrics", params={"accounting": "invalid"}).status_code == 422
        # Every source type supports the same normalized adjusted view.
        for run in runs:
            response = client.get(f"/api/runs/{run['id']}/strategy-metrics", params=params)
            assert response.status_code == 200, response.text
    assert path.stat().st_mtime_ns == mtime
    assert Store(lab_root).parameter(run_id, parameter_id, mode=mode)["metrics"] == metrics


def test_accounting_cache_modes_are_independent_and_upgrade_preserves_stop80(lab_root, monkeypatch):
    store = Store(lab_root)
    run = by_kind(store.runs(), "crash")
    run_id = run["id"]
    path = store.artifact_path(store.get_run(run_id))
    with closing(duckdb.connect(str(path))) as db:
        parameter_id, trade_id = db.execute(
            "SELECT parameter_id,trade_id FROM trades WHERE outcome_status='closed' LIMIT 1"
        ).fetchone()
        db.execute("UPDATE trades SET mae_pct=-80 WHERE parameter_id=? AND trade_id=?", [parameter_id, trade_id])
    prior = store.parameter(run_id, parameter_id, mode="stop80")["metrics"]
    original = store.parameter(run_id, parameter_id)["metrics"]
    # Simulate opening an existing pre-upgrade catalog (its stop80 data stays).
    with store.connect() as db:
        for mode in ("stop60", "stop40"):
            db.execute(f"DROP VIEW {mode}_result_index")
            db.execute(f"DROP TABLE {mode}_results")
            db.execute(f"DROP TABLE {mode}_summaries")
    upgraded = Store(lab_root)
    read_adjustments = accounting.read_adjustments
    computed = []

    def record_adjustments(path, kind, *, mode):
        computed.append(mode)
        return read_adjustments(path, kind, mode=mode)

    monkeypatch.setattr(accounting, "read_adjustments", record_adjustments)
    assert upgraded.parameter(run_id, parameter_id, mode="stop80")["metrics"] == prior
    for mode, threshold in (("stop60", -60), ("stop40", -40)):
        metrics = upgraded.parameter(run_id, parameter_id, mode=mode)["metrics"]
        assert metrics["worst_return_pct"] == threshold
        assert metrics == upgraded.parameter(run_id, parameter_id, mode=mode)["metrics"]
    assert computed == ["stop60", "stop40"]
    assert upgraded.parameter(run_id, parameter_id, mode="stop80")["metrics"] == prior
    assert upgraded.parameter(run_id, parameter_id)["metrics"] == original
    with upgraded.connect() as db:
        for mode in ("stop80", "stop60", "stop40"):
            assert db.execute(f"SELECT count(*) FROM {mode}_summaries WHERE run_id=?", [run_id]).fetchone()[0] == 1


def test_stop_modes_reject_log_return_runs(lab_root):
    store = Store(lab_root)
    run = by_kind(store.runs(), "crash")
    run_id = run["id"]
    manifest = store.get_run(run_id)["manifest"]
    manifest["return_mode"] = "log"
    with store.connect() as db:
        db.execute("UPDATE runs SET manifest_json=? WHERE id=?", [json.dumps(manifest), run_id])
    with TestClient(create_app(lab_root), base_url="http://localhost") as client:
        base = f"/api/runs/{run_id}"
        row = client.get(f"{base}/results").json()["rows"][0]
        assert client.post("/api/shortlist", headers=request_headers(client),
                           json={"run_id": run_id, "parameter_id": row["parameter_id"]}).status_code == 201
        for mode in ("stop80", "stop60", "stop40"):
            params = {"accounting": mode}
            assert client.get(base, params=params).json()["accounting_unavailable"]
            assert client.get(f"{base}/results", params=params).status_code == 409
            assert client.get(f"{base}/strategy-metrics", params=params).status_code == 409
            assert client.get("/api/shortlist", params=params).json()[0]["metrics"] == row["metrics"]
        assert client.get(f"{base}/results", params={"accounting": "stop20"}).status_code == 422
        assert client.get(f"{base}/results").status_code == 200


def test_delete_run_removes_only_selected_archive_and_retains_notes(lab_root, source_root):
    store = Store(lab_root)
    replay = by_kind(store.runs(), "combined")
    run_id = replay["id"]
    archive = store.run_dir(run_id)
    other_runs = [r for r in store.runs() if r["id"] != run_id]
    with TestClient(create_app(lab_root, output_root=source_root), base_url="http://localhost") as client:
        headers = request_headers(client)
        for mode in ("stop80", "stop60", "stop40"):
            assert client.get(f"/api/runs/{run_id}/results", params={"accounting": mode}).status_code == 200
        parameter = client.get(f"/api/runs/{run_id}/results?limit=1").json()["rows"][0]
        assert client.post("/api/shortlist", json={"run_id": run_id, "parameter_id": parameter["parameter_id"]}, headers=headers).status_code == 201
        note = client.post("/api/notes", json={"title": "Keep this finding", "body": "Research context", "run_id": run_id}, headers=headers).json()
        impact = client.get(f"/api/runs/{run_id}/deletion-impact").json()
        assert impact["parameter_count"] == 2 and impact["shortlist_count"] == 1 and impact["note_count"] == 1
        assert client.delete(f"/api/runs/{run_id}").status_code == 403
        result = client.delete(f"/api/runs/{run_id}", headers=headers)
        assert result.status_code == 200 and result.json()["cleanup_pending"] is False
        assert not archive.exists()
        assert client.get(f"/api/runs/{run_id}").status_code == 404
        assert not client.get("/api/shortlist").json()
        saved = client.get("/api/notes").json()[0]
        assert saved["id"] == note["id"] and saved["body"] == note["body"]
        assert saved["run_id"] is None and saved["experiment_id"] == replay["experiment_id"]
        assert any(e["id"] == replay["experiment_id"] for e in client.get("/api/experiments").json())
        assert all(store.run_dir(r["id"]).is_dir() for r in other_runs)
        assert Path(replay["source_path"]).is_file()
        imported = client.post("/api/import", headers=headers).json()
        assert sorted(r["status"] for r in imported) == ["deleted", "existing", "existing", "existing"]
        assert len(client.get("/api/runs").json()) == 3
        with store.connect() as db:
            assert db.execute("SELECT count(*) FROM results WHERE run_id=?", [run_id]).fetchone()[0] == 0
            for mode in ("stop80", "stop60", "stop40"):
                assert db.execute(f"SELECT count(*) FROM {mode}_results WHERE run_id=?", [run_id]).fetchone()[0] == 0
                assert db.execute(f"SELECT count(*) FROM {mode}_summaries WHERE run_id=?", [run_id]).fetchone()[0] == 0


def test_delete_directional_artifact_does_not_block_standalone_experiment(lab_root, source_root):
    store = Store(lab_root)
    crash = by_kind(store.runs(), "crash")
    spike = by_kind(store.runs(), "spike")
    replay = by_kind(store.runs(), "combined")
    impact = store.deletion_impact(crash["id"])
    assert not impact["dependent_experiments"]
    reserved = store.reserve_run(replay["experiment_id"])
    assert not store.deletion_impact(crash["id"])["can_delete"]
    with pytest.raises(ValueError, match="active research run"):
        store.delete_run(crash["id"])
    assert store.run_dir(crash["id"]).is_dir()
    store.mark_failed(reserved["id"], "Fixture")
    store.delete_run(crash["id"])
    assert store.get_run(replay["id"])["state"] == "complete"
    assert store.compare([replay["id"], spike["id"]])["total"] == 0
    next_run = store.reserve_run(replay["experiment_id"])
    store.mark_failed(next_run["id"], "Fixture")
    assert [r["status"] for r in store.import_existing(source_root)] == ["deleted", "existing", "existing", "existing"]


def test_deletion_transaction_recovers_archive_and_pending_cleanup(lab_root, monkeypatch):
    store = Store(lab_root)
    run = by_kind(store.runs(), "combined")
    run_id = run["id"]
    archive = store.run_dir(run_id)
    stage = store.root / ".deletion_staging" / run_id
    # Simulate termination after staging but before the catalog commit.
    stage.parent.mkdir(exist_ok=True)
    archive.rename(stage)
    assert store.recover_deletions() == []
    assert archive.is_dir() and not stage.exists()
    # A database rollback must restore the archive and leave all rows intact.
    with store.connect() as db:
        db.execute("CREATE TRIGGER fixture_rollback BEFORE DELETE ON runs BEGIN SELECT RAISE(ABORT,'fixture rollback'); END")
    with pytest.raises(sqlite3.IntegrityError, match="fixture rollback"):
        store.delete_run(run_id)
    assert archive.is_dir() and store.get_run(run_id)["state"] == "complete"
    assert store.results(run_id)["total"] == 2
    with store.connect() as db:
        db.execute("DROP TRIGGER fixture_rollback")
    # Committed deletion with an temporarily locked staged archive is retried
    # only for the recognized deleted run on next startup.
    with monkeypatch.context() as patch:
        def locked(_run_id):
            raise PermissionError("fixture file in use")
        patch.setattr(store, "_purge_staged_archive", locked)
        result = store.delete_run(run_id)
    assert result["cleanup_pending"] is True and stage.is_dir() and not archive.exists()
    assert store.recover_deletions() == [] and not stage.exists()


def test_browser_workflow(lab_root, tmp_path, source_root, dip_source):
    node = shutil.which("node")
    chrome = Path("C:/Program Files/Google/Chrome/Application/chrome.exe")
    if not node or not chrome.is_file():
        pytest.skip("Chrome and Node needed for isolated browser verification")
    assert Store(lab_root).import_artifact(dip_source)["status"] == "imported"
    app = create_app(lab_root,output_root=source_root)
    sock = socket.socket()
    sock.bind(("127.0.0.1",0))
    sock.listen(128)
    port=sock.getsockname()[1]
    server=uvicorn.Server(uvicorn.Config(app,log_level="warning",access_log=False))
    thread=Thread(target=server.run,kwargs={"sockets":[sock]},daemon=True)
    thread.start()
    try:
        deadline=time.monotonic()+10
        while not server.started and time.monotonic()<deadline:
            time.sleep(.1)
        assert server.started
        completed=subprocess.run([node,str(LAB / "tests" / "verify_browser.js"),str(tmp_path),str(port),str(chrome)],
                                 capture_output=True,text=True,encoding="utf-8",timeout=90)
        assert completed.returncode==0,completed.stdout+completed.stderr
        assert (tmp_path / "desktop.png").is_file() and (tmp_path / "mobile.png").is_file()
    finally:
        server.should_exit=True
        thread.join(10)
        sock.close()


def test_retired_definition_requires_explicit_edit(lab_root):
    store = Store(lab_root)
    original = next(e for e in store.experiments() if e["spec"]["kind"] == "combined")
    old = {"kind":"combined","position_policy":"candle_direction","crash_run_id":"old-crash",
           "spike_run_id":"old-spike","open_lookback_days":3}
    with store.connect() as db:
        db.execute("UPDATE experiments SET spec_json=? WHERE id=?", [json.dumps(old), original["id"]])
    assert store.get_experiment(original["id"])["spec"] == old
    assert not store.get_experiment(original["id"])["runnable"]
    with pytest.raises(ValueError, match="retired"):
        store.reserve_run(original["id"])
    store.save_experiment(ExperimentInput(name=original["name"], spec=original["spec"]), original["id"])
    assert store.get_experiment(original["id"])["runnable"]



def test_historical_archive_remains_readable_without_producer(tmp_path):
    # Historical evidence has its own older schema. The Lab retains a
    # read-only adapter, not an executable replay or source dependency.
    path = tmp_path / "historical.duckdb"
    manifest = {
        "schema_version": 1, "methodology_version": "combined-twap-crash-long-spike-short-1",
        "status": "complete", "parameter_count": 1, "return_mode": "simple",
        "source_fingerprint_sha256": "a"*64,
        "study_dates": {"start_date": "2024-01-01", "end_date": "2024-01-10"},
        "generated_at_utc": "2024-01-11T00:00:00+00:00",
        "sources": {"crash": {"artifact_id": "historic-crash"}, "spike": {"artifact_id": "historic-spike"}},
    }
    with closing(duckdb.connect(str(path))) as db:
        db.execute("CREATE TABLE manifest(manifest_json VARCHAR)")
        db.execute("INSERT INTO manifest VALUES (?)", [json.dumps(manifest)])
        db.execute("""CREATE TABLE parameter_results AS SELECT 'old-p' combined_parameter_id,
            'BTCUSDT' benchmark_symbol,1 event_window_days,20.0::DOUBLE threshold_pct,1 volume_top_n,
            2 retest_window_days,.01::DOUBLE retest_tolerance,.5::DOUBLE breadth_threshold,
            1 post_signal_candidate_window_days,1 open_entry_delay_days,1 open_entry_split_days,2 forward_window_days,
            1 total_signals,1 accepted_signals,0 blocked_signals,1 accepted_candidates,1 filled_count,1 closed_trades,
            10.0::DOUBLE mean_return_pct,10.0::DOUBLE median_return_pct,100.0::DOUBLE win_rate_pct,NULL::DOUBLE stddev_return_pct,
            10.0::DOUBLE worst_return_pct,10.0::DOUBLE best_return_pct,-10.0::DOUBLE mean_mae_pct,-10.0::DOUBLE worst_mae_pct""")
        db.execute("""CREATE TABLE selected_trades AS SELECT 'old-p' combined_parameter_id,
            'old-signal' signal_id,'old-trade' trade_id,'spike' direction,'short' position_side,'AAAUSDT' symbol,
            DATE '2024-01-04' entry_start_date,DATE '2024-01-04' entry_date,
            DATE '2024-01-06' expected_exit_date,DATE '2024-01-06' exit_date,
            'closed' outcome_status,10.0::DOUBLE strategy_return_pct,-10.0::DOUBLE mae_pct""")
    store = Store(tmp_path / "historical-lab")
    run_id = store.import_artifact(path)["run_id"]
    archived = store.get_run(run_id)
    assert not store.get_experiment(archived["experiment_id"])["runnable"]
    with TestClient(create_app(store.root), base_url="http://localhost") as client:
        response = client.get(f"/api/runs/{run_id}/parameters/old-p", params={"accounting":"stop80"})
        assert response.status_code == 200, response.text
        assert response.json()["metrics"]["mean_return_pct"] == 10
        assert response.json()["equity"]["closed_trades"] == 1
        trades = client.get(f"/api/runs/{run_id}/parameters/old-p/trades").json()
        assert trades["rows"][0]["position_side"] == "short"
        assert client.get(f"/api/runs/{run_id}/strategy-metrics").json()["total"] == 1



def test_standalone_import_rejects_incomplete_grid(tmp_path, source_root):
    path = tmp_path / "bad-grid.duckdb"
    shutil.copyfile(source_root / "twap_combined" / "sweep.duckdb", path)
    with closing(duckdb.connect(str(path))) as db:
        settings = json.loads(db.execute("SELECT resolved_settings FROM sweep_metadata").fetchone()[0])
        settings["grid"]["horizon_days"].append(99)
        db.execute("UPDATE sweep_metadata SET resolved_settings=?", [json.dumps(settings)])
    store = Store(tmp_path / "invalid-lab")
    with pytest.raises(ValueError, match="requested grid"):
        store.import_artifact(path)
    assert store.runs() == []


def test_zero_trade_standalone_grid_can_be_imported_and_reviewed(tmp_path, source_root):
    from core.combined_twap_core import Engine, Parameter, publish, load_candles

    start, end = pd.Timestamp("2024-01-02").date(), pd.Timestamp("2024-01-14").date()
    frames = load_candles(source_root / "market", ["BTCUSDT","AAAUSDT"], start-timedelta(days=1), end)
    p = Parameter(app_id="combined-twap", benchmark_symbol="BTCUSDT", altcoins=("AAAUSDT",),
                  replay_start_date=start, event_window_days=1, threshold=.99, volume_top_n=1,
                  retest_window_days=2, retest_tolerance=.01, breadth_threshold=.5,
                  admission_days=1, entry_delay_days=1, entry_split_days=1, horizon_days=2)
    path = tmp_path / "empty-grid.duckdb"
    publish(p.app_id, [p], Engine(frames,end), path)
    store = Store(tmp_path / "empty-lab")
    run_id = store.import_artifact(path)["run_id"]
    with TestClient(create_app(store.root), base_url="http://localhost") as client:
        for mode in ("original", "stop80", "stop60", "stop40"):
            result = client.get(f"/api/runs/{run_id}/strategy-metrics", params={"accounting":mode}).json()
            assert result["total"] == 1
            metrics = result["rows"][0]["metrics"]
            assert metrics["closed_trades"] == metrics["filled_count"] == 0
            assert metrics["mean_return_pct"] is None
            assert metrics["fill_rate_pct"] is None
            detail = client.get(f"/api/runs/{run_id}/parameters/{p.key}", params={"accounting":mode}).json()
            assert detail["equity"]["closed_trades"] == 0
            assert detail["equity"]["points"] == []
