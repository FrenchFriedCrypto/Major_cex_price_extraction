"""Native price-spike/BTC ATR imports and lossless ATR/ADX CSV snapshots."""

from contextlib import closing
import importlib
import hashlib
import json
from pathlib import Path
import shutil
import socket
import subprocess
import statistics
import sys
from threading import Thread
import time

import duckdb
import pandas as pd
import pytest
import uvicorn
from fastapi.testclient import TestClient

LAB = Path(__file__).resolve().parents[1]
for root in (LAB, LAB.parent):
    if str(root) not in sys.path:
        sys.path.insert(0, str(root))

from lab.app import create_app  # noqa: E402
from lab.store import Store  # noqa: E402
from lab import spike_atr_artifacts  # noqa: E402
from test_lab import request_headers  # noqa: E402


def test_pooled_price_spike_sweep_ranks_unfiltered_trades(tmp_path, pooled_price_spike_inputs, capsys):
    producer = importlib.import_module("05_spike_price")
    path = tmp_path / "pool.duckdb"
    manifest_path = path.with_suffix(".json")
    args = [*pooled_price_spike_inputs, "--output", str(manifest_path)]
    assert producer.main([*args, "--trades-output", str(path)]) == 0
    terminal = capsys.readouterr().out
    payload = json.loads(manifest_path.read_text(encoding="utf-8"))
    groups = payload["market_group_results"]
    assert payload["market_group_count"] == len(groups) == 24
    assert "All-market strategy sets generated: 24" in terminal
    table = terminal.split("Top 10 all-market strategy sets (highest mean completed-event return)\n")[1]
    assert "Symbol" not in table.splitlines()[0] and "Qualified" in table.splitlines()[0]
    assert len(table.splitlines()[1:]) == 10
    with closing(duckdb.connect(str(path), read_only=True)) as db:
        assert db.execute("SELECT count(*) FROM parameter_results").fetchone()[0] == 48
        assert db.execute("SELECT count(DISTINCT symbol) FROM parameter_trades").fetchone()[0] == 2
        assert db.execute("SELECT count(*) FROM parameter_trades").fetchone()[0] > db.execute("SELECT count(*) FROM qualifying_trades").fetchone()[0]
        for group in groups:
            trades = db.execute("SELECT symbol,gross_return_pct FROM market_group_trades WHERE group_id=? AND status='closed'", [group["group_id"]]).fetchall()
            assert group["selected_completed_events"] == len(trades)
            if trades:
                values = [t[1] for t in trades]
                assert group["mean_return_pct"] == pytest.approx(statistics.mean(values))
                assert group["median_return_pct"] == pytest.approx(statistics.median(values))
                assert group["eligible"] is (statistics.mean(values)>=30 and statistics.median(values)>=0 and min(values)>=-30)
            else:
                assert group["mean_return_pct"] is None and not group["eligible"]
        assert any(g["markets_with_closed_trades"]==2 for g in groups)
        assert all(g["markets_in_scope"]==3 and g["markets_evaluated"]==2 and g["markets_skipped"]==1 for g in groups)
    assert any(not g["eligible"] and g["selected_completed_events"]>0 for g in groups)
    ranked = sorted((g for g in groups if g["selected_completed_events"]>0), key=lambda g: (
        -g["mean_return_pct"],-g["median_return_pct"],-g["selected_completed_events"],g["window_days"],g["target_return_pct"],g["forward_days"]))
    assert [line.split() for line in table.splitlines()[1:]] == [
        [str(i),str(g["window_days"]),f"{g['target_return_pct']:g}",str(g["forward_days"]),str(g["markets_evaluated"]),
         str(g["selected_completed_events"]),f"{g['mean_return_pct']:.3f}",f"{g['median_return_pct']:.3f}","Yes" if g["eligible"] else "No"]
        for i,g in enumerate(ranked[:10],1)]
    assert producer.main([*args, "--no-trades-output", "--workers", "2"]) == 0
    second = json.loads(manifest_path.read_text(encoding="utf-8"))
    for before, after in zip(groups, second["market_group_results"]):
        for key,value in before.items():
            assert after[key] == (pytest.approx(value) if isinstance(value,float) else value)
    assert capsys.readouterr().out.split("Top 10 all-market strategy sets (highest mean completed-event return)\n")[1] == table


def test_pooled_price_spike_no_trades_remains_a_full_grid(tmp_path, pooled_price_spike_inputs, capsys):
    producer=importlib.import_module("05_spike_price")
    path=tmp_path/"empty-pool.duckdb"
    assert producer.main([*pooled_price_spike_inputs,"--target-return-pcts","999999", "--output",str(path.with_suffix('.json')),
                          "--trades-output",str(path)])==0
    output=capsys.readouterr().out
    assert "All-market strategy sets generated: 12" in output
    assert "Sets with rankable returns: 0" in output
    assert "No strategy sets with completed return statistics." in output
    store=Store(tmp_path/"lab")
    run=store.get_run(store.import_artifact(path)["run_id"])
    assert run["kind"]=="price_spike_all_markets" and run["summary"]["parameter_count"]==12
    assert all(r["metrics"]["mean_return_pct"] is None and not r["metrics"]["eligible"] for r in store.results(run["id"])["rows"])


@pytest.mark.parametrize("change", [
    "UPDATE sweep_metadata SET parameter_trade_count=999999",
    "UPDATE parameter_results SET selected_completed_events=999999",
    "UPDATE parameter_results SET mean_return_pct=999999 WHERE mean_return_pct IS NOT NULL",
    "DROP VIEW market_group_results",
])
def test_pooled_price_spike_rejects_inconsistent_evidence(tmp_path, pooled_price_spike_source, change):
    path=tmp_path/"invalid.duckdb"
    shutil.copyfile(pooled_price_spike_source,path)
    with closing(duckdb.connect(str(path))) as db:
        db.execute(change)
    store=Store(tmp_path/"lab")
    with pytest.raises(ValueError):
        store.import_artifact(path)
    assert not store.runs()


def test_pooled_price_spike_lab_api(tmp_path, pooled_price_spike_source, price_spike_source):
    app = create_app(tmp_path / "lab", output_root=pooled_price_spike_source.parent)
    store=app.state.store
    with TestClient(app, base_url="http://localhost") as client:
        headers=request_headers(client)
        receipt=next(r for r in client.post("/api/import",headers=headers).json() if r["source"]==str(pooled_price_spike_source))
        assert receipt["status"]=="imported",receipt
        run=store.get_run(receipt["run_id"])
        assert run["kind"]=="price_spike_all_markets" and run["summary"]["parameter_count"]==24
        base=f"/api/runs/{run['id']}"
        results=client.get(base+"/results").json()
        assert results["total"]==24
        assert all("symbol" not in row["settings"] and row["settings"]["grouping_scope"]=="all_markets" for row in results["rows"])
        assert client.get(base+"/results?benchmark=AAAUSDT").json()["total"]==0
        row=next(r for r in results["rows"] if r["settings"]["window_days"]==3 and r["settings"]["target_return_pct"]==10 and r["settings"]["forward_days"]==2)
        detail_url=f"{base}/parameters/{row['parameter_id']}"
        trades=client.get(detail_url+"/trades?limit=100").json()["rows"]
        assert {t["symbol"] for t in trades}=={"AAAUSDT","BBBUSDT"}
        closed=[t for t in trades if t["outcome_status"]=="closed"]
        assert len(closed)==row["metrics"]["closed_trades"]
        assert not row["metrics"]["eligible"]
        assert client.post("/api/shortlist",headers=headers,json={"run_id":run["id"],"parameter_id":row["parameter_id"]}).status_code==201
        for mode,stop in (("original",None),("stop80",-80),("stop60",-60),("stop40",-40)):
            values=[t["strategy_return_pct"] if stop is None or t["mae_pct"]>stop else stop for t in closed]
            params={"accounting":mode}
            response=client.get(base+"/strategy-metrics",params=params)
            assert response.status_code==200,response.text
            page=response.json()
            assert page["total"]==24
            metrics=next(r["metrics"] for r in page["rows"] if r["parameter_id"]==row["parameter_id"])
            detail=client.get(detail_url,params=params).json()
            saved,=client.get("/api/shortlist",params=params).json()
            for m in (metrics,detail["metrics"],saved["metrics"]):
                assert m["mean_return_pct"]==pytest.approx(statistics.mean(values))
                assert m["median_return_pct"]==pytest.approx(statistics.median(values))
                assert not m["eligible"]
            assert detail["equity"]["points"][-1]["cumulative_return_pct"]==pytest.approx(sum(values))
        assert store.import_artifact(price_spike_source)["status"]=="imported"
        assert {r["kind"] for r in store.runs()}=={"price_spike","price_spike_all_markets"}


@pytest.mark.parametrize(
    "fixture,kind,count",
    [("price_spike_source", "price_spike", 4), ("btc_atr_source", "btc_atr_alt", 8),
     ("btc_atr_bottom_source", "btc_atr_alt_bottom", 8),
     ("btc_atr_short_source", "btc_atr_alt_short", 8),
     ("btc_atr_bottom_short_source", "btc_atr_alt_bottom_short", 8)],
)
def test_native_study_import_api(tmp_path, request, fixture, kind, count):
    source = request.getfixturevalue(fixture)
    original = source.read_bytes()
    app = create_app(tmp_path / "lab", output_root=source.parent)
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
        base = f"/api/runs/{run['id']}"
        assert run["kind"] == kind and run["summary"]["parameter_count"] == count
        assert store.artifact_path(run).read_bytes() == original
        experiment = store.get_experiment(run["experiment_id"])
        assert not experiment["runnable"]
        assert (
            client.post(
                f"/api/experiments/{experiment['id']}/run", headers=headers
            ).status_code
            == 409
        )
        payload = dict(name="Study review", spec=experiment["spec"])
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
        results = client.get(base + "/results").json()
        assert results["total"] == len(results["rows"]) == count
        assert len({r["parameter_id"] for r in results["rows"]}) == count
        if kind.startswith("btc_atr_alt"):
            assert all(r["settings"]["symbol"] == "ALL_MARKETS" for r in results["rows"])
            count_key = "bottom_count" if "_bottom" in kind else "top_count"
            assert len({tuple(r["settings"][key] for key in ("atr_period", count_key, "lookback_bars", "horizon_bars"))
                        for r in results["rows"]}) == count
            assert count_key + "s" in experiment["spec"]["parameter_grid"]
            if kind.endswith("_short"):
                assert all(r["settings"]["position_side"] == "short" for r in results["rows"])
                assert experiment["spec"]["provenance"]["position_side"] == "short"
        assert client.get(base + "/results?benchmark=UNKNOWN").json()["total"] == 0
        row = max(results["rows"], key=lambda r: r["metrics"]["closed_trades"])
        detail_url = base + f"/parameters/{row['parameter_id']}"
        trades = client.get(detail_url + "/trades?limit=100").json()["rows"]
        closed = [t for t in trades if t["outcome_status"] == "closed"]
        assert len(closed) == row["metrics"]["closed_trades"] > 0
        side = "short" if kind.endswith("_short") else "long"
        assert all(t["position_side"] == side for t in trades)
        if side == "short":
            assert any(t["mae_pct"] is not None and t["mae_pct"] < -100 for t in closed)
            with closing(duckdb.connect(str(source), read_only=True)) as db:
                expected = {(symbol, day.isoformat()): 100 * (1 - exit_price / entry_price)
                            for symbol, day, entry_price, exit_price in db.execute(
                                "SELECT symbol,entry_date,entry_price,exit_price FROM parameter_trades "
                                "WHERE parameter_id=? AND status='closed'", [row["parameter_id"]]).fetchall()}
            assert all(t["strategy_return_pct"] == pytest.approx(expected[t["symbol"], t["entry_date"]]) for t in closed)
        if kind == "btc_atr_alt":
            # ALTUSDT's fixture exits are still unresolved; the pooled set must
            # retain its evidence alongside FLATUSDT's completed observations.
            assert {t["symbol"] for t in trades} == {"ALTUSDT", "FLATUSDT"}
            assert {t["symbol"] for t in closed} == {"FLATUSDT"}
        assert (
            client.post(
                "/api/shortlist",
                headers=headers,
                json=dict(run_id=run["id"], parameter_id=row["parameter_id"]),
            ).status_code
            == 201
        )
        for mode, stop in [
            ("original", None),
            ("stop80", -80),
            ("stop60", -60),
            ("stop40", -40),
        ]:
            params = {"accounting": mode}
            response = client.get(base + "/strategy-metrics", params=params)
            assert response.status_code == 200, response.text
            page = response.json()
            assert page["total"] == count
            m = next(
                r["metrics"]
                for r in page["rows"]
                if r["parameter_id"] == row["parameter_id"]
            )
            expected = [
                stop
                if stop is not None
                and t["mae_pct"] is not None
                and t["mae_pct"] <= stop
                else t["strategy_return_pct"]
                for t in closed
            ]
            assert m["mean_return_pct"] == pytest.approx(sum(expected) / len(expected))
            assert m["median_return_pct"] == pytest.approx(statistics.median(expected))
            detail = client.get(detail_url, params=params).json()
            assert detail["metrics"]["mean_return_pct"] == pytest.approx(
                m["mean_return_pct"]
            )
            assert detail["equity"]["points"][-1][
                "cumulative_return_pct"
            ] == pytest.approx(sum(expected))
            assert client.get("/api/shortlist", params=params).json()[0]["metrics"][
                "mean_return_pct"
            ] == pytest.approx(m["mean_return_pct"])
            if side == "short":
                adjusted = client.get(detail_url + "/trades", params=params).json()["rows"]
                assert all(not t["stop_applied"] for t in adjusted if t["outcome_status"] != "closed")
                assert sum(t["stop_applied"] for t in adjusted) == (0 if stop is None else len(closed))
            if kind.startswith("btc_atr_alt"):
                assert (
                    m["aggregate_change_pct"] == row["metrics"]["aggregate_change_pct"]
                )
                assert any(c["key"] == "btc_entry_atr_pct" for c in page["columns"])
            for empty in (
                r for r in results["rows"] if r["metrics"]["closed_trades"] == 0
            ):
                empty_detail = client.get(
                    base + f"/parameters/{empty['parameter_id']}", params=params
                ).json()
                assert empty_detail["metrics"]["mean_return_pct"] is None
                assert empty_detail["equity"]["points"] == []
        assert client.post("/api/import", headers=headers).status_code == 200
        assert len(store.runs()) == 1 and source.read_bytes() == original


def test_atr_adx_csv_snapshot_api(tmp_path, spike_atr_source):
    source = spike_atr_source
    original = source.read_bytes()
    app = create_app(tmp_path / "lab", output_root=source.parent)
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
        assert run["kind"] == "spike_atr" and run["summary"]["parameter_count"] == 12
        with closing(
            duckdb.connect(str(store.artifact_path(run)), read_only=True)
        ) as db:
            assert (
                db.execute("SELECT content FROM source_file").fetchone()[0] == original
            )
        assert (
            run["manifest"]["source_csv_sha256"] == hashlib.sha256(original).hexdigest()
        )
        base = f"/api/runs/{run['id']}"
        report = pd.read_csv(source)
        results = client.get(base + "/results").json()
        assert (
            results["total"] == 12
            and len({r["parameter_id"] for r in results["rows"]}) == 12
        )
        assert client.get(base + "/results?benchmark=AAAUSDT").json()["total"] == 4
        assert client.get(base + "/results?benchmark=UNKNOWN").json()["total"] == 0
        response = client.get(base + "/strategy-metrics")
        assert response.status_code == 200, response.text
        for row in response.json()["rows"]:
            s = row["settings"]
            native = report.loc[
                (report.market == s["symbol"])
                & (report.atr_top_pct == s["atr_top_pct"])
                & (report.horizon_days == s["horizon_days"])
            ].iloc[0]
            assert row["metrics"]["closed_trades"] == native.completed_events
            if native.completed_events:
                assert row["metrics"]["mean_return_pct"] == pytest.approx(
                    native.average_gain_pct
                )
            else:
                assert row["metrics"]["mean_return_pct"] is None
            assert "win_rate_pct" not in row["metrics"]
        row = max(results["rows"], key=lambda r: r["metrics"]["closed_trades"])
        detail_url = base + f"/parameters/{row['parameter_id']}"
        detail = client.get(detail_url).json()
        assert (
            detail["equity"]["available"] is False
            and "CSV" in detail["equity"]["reason"]
        )
        evidence = client.get(detail_url + "/trades").json()
        assert evidence["available"] is False and evidence["total"] is None
        assert (
            client.post(
                "/api/shortlist",
                headers=headers,
                json=dict(run_id=run["id"], parameter_id=row["parameter_id"]),
            ).status_code
            == 201
        )
        for mode in ["stop80", "stop60", "stop40"]:
            params = {"accounting": mode}
            assert client.get(base, params=params).json()["accounting_unavailable"]
            assert client.get("/api/bootstrap", params=params).status_code == 200
            assert client.get(base + "/results", params=params).status_code == 409
            assert (
                client.get(base + "/strategy-metrics", params=params).status_code == 409
            )
            assert client.get(detail_url, params=params).status_code == 409
            assert client.get("/api/shortlist", params=params).json()[0][
                "accounting_unavailable"
            ]
        assert client.post("/api/import", headers=headers).status_code == 200
        assert len(store.runs()) == 1 and source.read_bytes() == original
    frame = pd.read_csv(source)
    frame["run_timestamp_utc"] = "2024-07-01T00:00:00Z"
    frame.to_csv(source, index=False, float_format="%.6f")
    second = store.import_artifact(source)["run_id"]
    assert second != run["id"] and store.compare([run["id"], second])["total"] == 0
    store.delete_run(second)
    assert store.import_artifact(source)["status"] == "deleted"


@pytest.mark.parametrize(
    "fixture,sql",
    [
        ("price_spike_source", "UPDATE sweep_metadata SET qualifying_trade_count=999"),
        ("price_spike_source", "UPDATE qualifying_trades SET position_side='short'"),
        (
            "price_spike_source",
            "UPDATE qualifying_trades SET gross_return_pct=999 WHERE status='closed'",
        ),
        (
            "price_spike_source",
            "UPDATE qualifying_trades SET selected_completed_events=999",
        ),
        (
            "price_spike_source",
            "UPDATE sweep_metadata SET minimum_mean_return_pct=99999",
        ),
        ("btc_atr_source", "UPDATE sweep_metadata SET completion_status='partial'"),
        ("btc_atr_source", "UPDATE parameter_results SET trade_count=999"),
        (
            "btc_atr_source",
            "UPDATE parameter_results SET aggregate_change_pct=999 WHERE aggregate_change_pct IS NOT NULL",
        ),
        (
            "btc_atr_source",
            "UPDATE parameter_trades SET mae_pct=1 WHERE status='closed'",
        ),
    ],
)
def test_invalid_native_study(tmp_path, request, fixture, sql):
    source = tmp_path / "invalid.duckdb"
    shutil.copyfile(request.getfixturevalue(fixture), source)
    with closing(duckdb.connect(str(source))) as db:
        db.execute(sql)
    store = Store(tmp_path / "lab")
    with pytest.raises(ValueError):
        store.import_artifact(source)
    assert store.runs() == []


@pytest.mark.parametrize(
    "change",
    ["duplicate", "missing", "count", "mean", "timestamp", "truncated", "schema"],
)
def test_invalid_atr_adx_csv(tmp_path, spike_atr_source, change):
    source = spike_atr_source
    frame = pd.read_csv(source)
    if change == "duplicate":
        frame = pd.concat([frame, frame.iloc[:1]], ignore_index=True)
    if change == "missing":
        frame = frame.iloc[:-1]
    if change == "count":
        frame.loc[0, "scheduled_events"] = -1
    if change == "mean":
        frame.loc[
            (frame.market == "ALL") & (frame.completed_events > 0), "average_gain_pct"
        ] = 999
    if change == "timestamp":
        frame.loc[0, "run_timestamp_utc"] = "2024-01-01T00:00:00"
    if change == "schema":
        frame = frame.drop(columns="direction_lookback_days")
    frame.to_csv(source, index=False)
    if change == "truncated":
        source.write_bytes(source.read_bytes().rstrip(b"\n\r"))
    store = Store(tmp_path / "lab")
    with pytest.raises(ValueError):
        store.import_artifact(source)
    assert store.runs() == []


def test_empty_qualified_price_spike_report(tmp_path, price_spike_source):
    producer = importlib.import_module("05_spike_price")
    path = tmp_path / "empty" / "spike_price_parameter_sweep_trades.duckdb"
    assert (
        producer.main(
            [
                "sweep",
                str(tmp_path / "spike-prices.csv"),
                "--symbol",
                "AAAUSDT",
                "--window-days",
                "3",
                "--target-return-pcts",
                "10",
                "--horizons",
                "2",
                "--minimum-mean-return-pct",
                "1000000",
                "--output",
                str(path.with_suffix(".json")),
                "--trades-output",
                str(path),
            ]
        )
        == 0
    )
    store = Store(tmp_path / "lab")
    run_id = store.import_artifact(path)["run_id"]
    assert store.get_run(run_id)["summary"]["parameter_count"] == 0
    assert store.results(run_id)["total"] == 0
    assert store.accounted_run(run_id, "stop80")["summary"]["parameter_count"] == 0


def test_atr_adx_publication_cleans_failed_csv(tmp_path, monkeypatch):
    from dataclasses import replace

    producer = importlib.import_module("07_spike_atr")
    config = replace(producer.StudyConfig(), output_dir=tmp_path)

    def fail_csv(self, path, **kwargs):
        Path(path).write_text("partial report", encoding="utf-8")
        raise OSError("fixture write failure")

    monkeypatch.setattr(pd.DataFrame, "to_csv", fail_csv)
    with pytest.raises(OSError, match="fixture write failure"):
        producer.write_grid_results(pd.DataFrame({"value": [1]}), config, "fixture")
    assert list(tmp_path.iterdir()) == []


@pytest.mark.parametrize("table", ["source_file", "parameter_results"])
def test_atr_adx_snapshot_reconciles_original_csv(tmp_path, spike_atr_source, table):
    snapshot = tmp_path / "snapshot.duckdb"
    spike_atr_artifacts.snapshot_csv(spike_atr_source, snapshot)
    with closing(duckdb.connect(str(snapshot))) as db:
        if table == "source_file":
            db.execute("UPDATE source_file SET content=CAST('corrupt' AS BLOB)")
        else:
            db.execute(
                "UPDATE parameter_results SET average_gain_pct=999 WHERE completed_events>0"
            )
    with pytest.raises(ValueError, match="CSV"):
        Store(tmp_path / "lab").import_artifact(snapshot)


@pytest.mark.parametrize("mode", ["additional_studies", "price_spike_all_markets", "price_spike_short_all_markets"])
def test_additional_studies_browser(tmp_path, request, mode):
    node = shutil.which("node")
    chrome = Path("C:/Program Files/Google/Chrome/Application/chrome.exe")
    if not node or not chrome.is_file():
        pytest.skip("Chrome and Node needed for browser verification")
    if mode == "price_spike_short_all_markets":
        price_spike_source = request.getfixturevalue("pooled_price_spike_short_source")
        prefix = "pooled-price-short"
        output_root = price_spike_source.parent.parent
    elif mode == "price_spike_all_markets":
        price_spike_source = request.getfixturevalue("pooled_price_spike_source")
        prefix = "pooled-price"
        output_root = price_spike_source.parent
    else:
        price_spike_source = request.getfixturevalue("price_spike_source")
        assert price_spike_source.parent == request.getfixturevalue("btc_atr_source").parent == request.getfixturevalue("spike_atr_source").parent
        assert price_spike_source.parent == request.getfixturevalue("btc_atr_bottom_source").parent
        assert price_spike_source.parent == request.getfixturevalue("btc_atr_short_source").parent
        assert price_spike_source.parent == request.getfixturevalue("btc_atr_bottom_short_source").parent
        prefix = "additional-studies"
        output_root = price_spike_source.parent
    app = create_app(tmp_path / "lab", output_root=output_root)
    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    sock.listen(128)
    server = uvicorn.Server(uvicorn.Config(app, log_level="warning", access_log=False))
    thread = Thread(target=server.run, kwargs={"sockets": [sock]}, daemon=True)
    thread.start()
    try:
        deadline = time.monotonic() + 10
        while not server.started and time.monotonic() < deadline:
            time.sleep(0.1)
        assert server.started
        result = subprocess.run(
            [
                node,
                str(LAB / "tests/verify_volatility_browser.js"),
                str(tmp_path),
                str(sock.getsockname()[1]),
                str(chrome),
                mode,
            ],
            capture_output=True,
            text=True,
            encoding="utf-8",
            timeout=100,
        )
        assert result.returncode == 0, result.stdout + result.stderr
        assert (tmp_path / f"{prefix}-mobile.png").is_file()
        assert (tmp_path / f"{prefix}-desktop.png").is_file()
        if mode == "additional_studies":
            for variant in ("btc_atr_alt_bottom", "btc_atr_alt_short", "btc_atr_alt_bottom_short"):
                assert (tmp_path / f"{variant}-desktop.png").is_file()
                assert (tmp_path / f"{variant}-mobile.png").is_file()
    finally:
        server.should_exit = True
        thread.join(10)
        sock.close()
