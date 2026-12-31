"""Native standalone artifacts through the actual dashboard research routes."""

from contextlib import closing
from datetime import date, datetime, timedelta, timezone
import importlib
import json
import shutil
from uuid import uuid4

import duckdb
from fastapi.testclient import TestClient
import pandas as pd
import pytest

from engine.app import create_app
from engine.navigation import RESEARCH_APPS
from engine.portfolio_models import APP_IDS
from engine.research_studies import STUDIES, StudyRepository
from engine.study_contracts import StudyShortlist, StudyResult
from engine.study_evaluator import evaluate_shortlist
import lib_candle
from portfolio_replay import assert_replay_finances
from research_lab.tests.conftest import make_low_volatility_source
from research_lab.tests.conftest import (
    pooled_price_spike_inputs as pooled_price_spike_inputs,
    pooled_price_spike_short_source as pooled_price_spike_short_source,
)


@pytest.fixture
def spike_twap(tmp_path, monkeypatch):
    research = importlib.import_module("01_crash_twap")
    dates = pd.date_range("2024-01-01", periods=14)
    benchmark = [100, 130, 130, 90, 90, 120, 120, 80, 80, 80, 80, 80, 80, 80]
    frames = {
        "BTCUSDT": pd.DataFrame(
            {
                "open": benchmark,
                "high": [p + 1 for p in benchmark],
                "low": [p - 1 for p in benchmark],
                "close": benchmark,
                "volume": 100.0,
            },
            index=dates,
            dtype=float,
        ),
        "AAAUSDT": pd.DataFrame(
            {"open": 15.0, "high": 25.0, "low": 10.0, "close": 16.0, "volume": 100.0},
            index=dates,
            dtype=float,
        ),
    }
    spec = research.ResolvedSpikeStudyConfig(
        start_date="2024-01-02",
        end_date="2024-01-14",
        universe_symbols=["AAAUSDT"],
        benchmark_symbols=["BTCUSDT"],
        crash_window_days=1,
        crash_threshold=0.20,
        crash_day_volume_top_n=1,
        retest_window_days=2,
        retest_tolerances=[0.01],
        breadth_thresholds=[0.5],
        post_signal_candidate_window_days=1,
        open_entry_delay_days=1,
        open_entry_split_days=1,
        forward_windows=[2, 4],
    )
    path = tmp_path / "spike.duckdb"
    grid = {key: [getattr(spec, key)] for key in research.SWEEP_GRID_DEFAULTS}
    monkeypatch.setattr(research, "MIN_CLOSED_TRADES", 0)
    research.run_sweep(
        research,
        research.SweepConfig(spec, grid, path),
        ohlcv_by_symbol=frames,
        workers=1,
        duckdb_worker_threads=1,
    )
    market = tmp_path / "market"
    with closing(lib_candle.initialize_database("1d", data_dir=market)) as db:
        for symbol, frame in frames.items():
            raw = frame.reset_index().rename(
                columns={
                    "index": "Open time",
                    "open": "Open",
                    "high": "High",
                    "low": "Low",
                    "close": "Close",
                    "volume": "Volume",
                }
            )
            raw["Close time"] = raw["Open time"] + pd.Timedelta(seconds=86399)
            lib_candle.append_candles(
                "1d",
                symbol,
                raw[list(lib_candle.RAW_COLUMNS)],
                data_dir=market,
                connection=db,
            )
        lib_candle.set_migration_complete(db, True)
    return path


def volatility_threshold(tmp_path, monkeypatch, script):
    sweep = importlib.import_module(script).Sweep()
    targets = [100.0, 100.0, 100.0, 90.0, 100.0, 100.0, 120.0, 110.0, 100.0, 80.0]
    closes = [
        target * (1.01 if bar % 2 else 0.99) if bar != 287 else target
        for target in targets
        for bar in range(288)
    ]
    raw = pd.DataFrame(
        {
            "Open time": pd.date_range("2024-01-01", periods=len(closes), freq="5min"),
            "Open": 100.0,
            "High": [max(100.0, close) + 5 for close in closes],
            "Low": [min(100.0, close) - 5 for close in closes],
            "Close": closes,
        }
    )
    for key, value in dict(
        OUTPUT_DIR=tmp_path,
        SOURCE_CUTOFF_UTC="2024-01-10T23:55:00Z",
        THRESHOLDS=(0.05, 100.0),
        HORIZON_DAYS=(1,),
        MIN_CLOSED_TRADES=0,
        MAX_WORKERS=1,
    ).items():
        monkeypatch.setattr(sweep, key, value)
    monkeypatch.setattr(
        sweep, "select_source_symbols", lambda *_: (["AAAUSDT", "BBBUSDT"], 2)
    )
    monkeypatch.setattr(
        sweep,
        "iter_research_histories",
        lambda *_: (frame for frame in (raw, raw.iloc[: 7 * 288].copy())),
    )
    sweep.main()
    market = tmp_path / "market"
    with closing(lib_candle.initialize_database("5m", data_dir=market)) as db:
        for symbol, frame in [("AAAUSDT", raw), ("BBBUSDT", raw.iloc[: 7 * 288])]:
            data = frame.copy()
            data["Volume"] = 100.0
            data["Close time"] = data["Open time"] + pd.Timedelta(seconds=299)
            lib_candle.append_candles(
                "5m",
                symbol,
                data[list(lib_candle.RAW_COLUMNS)],
                data_dir=market,
                connection=db,
            )
        lib_candle.set_migration_complete(db, True)
    return tmp_path / sweep.ARTIFACT_OUTPUT_FILENAME


@pytest.fixture(params=list(STUDIES))
def source(request, tmp_path, monkeypatch):
    app_id = request.param
    if app_id == "spike-twap":
        path = request.getfixturevalue("spike_twap")
    elif app_id.startswith("vol-threshold"):
        path = volatility_threshold(
            tmp_path, monkeypatch, STUDIES[app_id].producer.removesuffix(".py")
        )
    elif app_id == "high-volatility-short":
        path = make_low_volatility_source(
            tmp_path, grouped=True, spike=True, short=True
        )
    else:
        path = request.getfixturevalue("pooled_price_spike_short_source")
    with closing(duckdb.connect(str(path))) as db:
        if app_id == "spike-twap":
            manifest = json.loads(
                db.execute("SELECT manifest_json FROM manifest").fetchone()[0]
            )
            manifest["generated_at_utc"] = "2023-12-31T00:00:00+00:00"
            db.execute("UPDATE manifest SET manifest_json=?", [json.dumps(manifest)])
        else:
            db.execute(
                "UPDATE sweep_metadata SET generated_at_utc='2023-12-31T00:00:00+00:00'"
            )
    market = tmp_path / (
        "candles"
        if app_id == "high-volatility-short"
        else "price-futures"
        if app_id == "spike-price-short"
        else "market"
    )
    return app_id, path, market


def test_standalone_study_routes(source, tmp_path, fixed_clock):
    app_id, path, market = source
    at = [fixed_clock()]
    before = path.stat().st_mtime_ns
    missing = tmp_path / "missing.duckdb"
    paths = dict.fromkeys(STUDIES, missing)
    paths[app_id] = path
    app = create_app(
        "real",
        root=tmp_path / "runtime",
        clock=lambda: at[0],
        start_jobs=False,
        standalone_research_paths=paths,
        standalone_candle_data_paths={app_id: market},
    )
    root, api = f"/research/{app_id}", f"/api/research/{app_id}"
    with TestClient(app, base_url="http://127.0.0.1") as client:
        for view in RESEARCH_APPS[app_id]["pages"]:
            response = client.get(root + "/" + view)
            assert response.status_code == 200, response.text
            assert f'data-research-app="{app_id}"' in response.text
            assert "Research artifact unavailable" not in response.text
        overview = client.get(api + "/overview").json()
        results = client.get(api + "/results").json()
        assert overview["available"] and results["total"] == overview["parameters"] > 0
        row = next(
            row for row in results["rows"] if row["metrics"]["closed_trades"] > 0
        )
        parameter = row["parameter_id"]
        if app_id != "spike-twap":
            assert row["settings"]["grouping_scope"] == "all_markets"
        trades = client.get(api + "/trades", params={"parameter": parameter}).json()
        assert trades["total"] >= row["metrics"]["closed_trades"]
        assert all(t["parameter_id"] == parameter for t in trades["rows"])
        expected_side = "short" if app_id.endswith("short") else "long"
        closed = [t for t in trades["rows"] if t["outcome_status"] == "closed"]
        assert closed
        for trade in closed:
            side = trade["position_side"]
            if app_id != "vol-threshold-directional":
                assert side == expected_side
            assert trade["return_pct"] == pytest.approx(
                100
                * (trade["exit_price"] / trade["entry_price"] - 1)
                * (-1 if side == "short" else 1)
            )
        comparison = client.get(
            api + "/compare", params={"parameters": parameter}
        ).json()
        assert comparison["rows"] == [row] and not comparison["missing_parameters"]
        assert (
            client.get(root + "/trades", params={"parameter": parameter}).status_code
            == 200
        )
        assert client.get(api + "/results?minimum=100000000").json()["total"] == 0
        assert client.get(api + "/results?page=0").status_code == 422
        assert client.get(api + "/compare?parameters=1,2,3,4,5,6,7").status_code == 422
        assert (
            client.get(api + "/trades", params={"parameter": "' OR 1=1 --"}).json()[
                "total"
            ]
            == 0
        )
        assert app_id in APP_IDS
        assert client.get(root + "/notes").status_code == 200
        live = f"/api/live/{app_id}"
        assert client.get(live + "/status").status_code == 200
        # Choose a real closed occurrence from the published native result.
        trade = min(closed, key=lambda t: t["entry_date"])
        day = date.fromisoformat(trade["entry_date"])
        if app_id == "spike-twap":
            day -= timedelta(days=row["settings"]["open_entry_delay_days"])
        at[0] = datetime.combine(day, datetime.min.time(), timezone.utc)
        headers = {"Origin": "http://127.0.0.1", "X-CSRF-Token": app.state.csrf}
        preview = client.get(
            api + "/shortlists/batch", params={"parameters": parameter}
        )
        assert preview.status_code == 200, preview.text
        batch = preview.json()
        body = {k: batch[k] for k in ("parameters", "batch", "expected_pointer")}
        assert client.post(api + "/shortlists/publish", json=body).status_code == 403
        published = client.post(api + "/shortlists/publish", headers=headers, json=body)
        assert published.status_code == 201, published.text
        manifest = StudyShortlist.model_validate(published.json()["manifest"])
        assert all(p.parameter_id == parameter for p in manifest.parameters)
        assert (
            client.post(
                api + "/shortlists/publish", headers=headers, json=body
            ).status_code
            == 409
        )
        hist = client.get(
            live + "/historical-performance",
            params={"expected_publication_version": manifest.shortlist_version},
        )
        assert hist.status_code == 200 and hist.json()["availability"] == "available", (
            hist.text
        )
        response = client.post(
            "/api/portfolio/control",
            headers=headers,
            json=dict(
                command="start",
                portfolio_id=None,
                expected_control_revision=0,
                control_request_key=uuid4().hex,
            ),
        )
        assert response.status_code == 200, response.text
        at[0] += timedelta(days=1)
        response = client.post(
            live + "/refresh", headers=headers, json={"request_key": uuid4().hex}
        )
        assert response.status_code == 202, response.text
        job = response.json()["job"]
        service = app.state.study_live_jobs[app_id]
        snapshot = evaluate_shortlist(
            manifest, market, job["job_id"], clock=lambda: at[0]
        )
        assert snapshot.completion_status == "complete", snapshot.model_dump_json()
        selected = [
            c
            for r in snapshot.results
            for c in r.candidates
            if c.activation_date == day and c.symbol == trade["symbol"]
        ]
        assert selected and selected[0].position_side == trade["position_side"], (
            snapshot.model_dump_json()
        )
        staging = service.staging_path(job["job_id"])
        staging.write_text(snapshot.model_dump_json(), encoding="utf-8")
        assert service.publish(job["job_id"], snapshot, staging).promoted_as_current
        assert (
            client.get(live + "/snapshot/current").json()["completion_status"]
            == "complete"
        )
        assert client.get("/live/" + app_id).status_code == 200
        summary = client.get("/api/live/summary").json()
        application = next(a for a in summary["applications"] if a["app_id"] == app_id)
        assert application["freshness_state"] == "fresh"
        assert (
            application["actionable_short_parameter_count"]
            == snapshot.short_parameter_count
        )
        assert (
            application["actionable_buy_parameter_count"]
            == snapshot.triggered_parameter_count
        )
        # A malformed selected side or schedule cannot pass the wire contract.
        selected_result = next(
            r for r in snapshot.results if selected[0] in r.candidates
        )
        corrupt = selected_result.model_dump(mode="json")
        corrupt["candidates"][0]["exit_date"] = day.isoformat()
        with pytest.raises(ValueError):
            StudyResult.model_validate(corrupt)
        # Failure after a valid snapshot never replaces the last good version.
        failed_job = client.post(
            live + "/refresh", headers=headers, json={"request_key": uuid4().hex}
        ).json()["job"]
        failed = evaluate_shortlist(
            manifest,
            tmp_path / "missing-market",
            failed_job["job_id"],
            clock=lambda: at[0],
        )
        failed_path = service.staging_path(failed_job["job_id"])
        failed_path.write_text(failed.model_dump_json(), encoding="utf-8")
        assert not service.publish(
            failed_job["job_id"], failed, failed_path
        ).promoted_as_current
        assert (
            client.get(live + "/snapshot/current").json()["run_id"] == snapshot.run_id
        )
        # Execute the actual paper worker and scheduled reference prices.
        at[0] = datetime.combine(
            date.fromisoformat(trade["exit_date"]) + timedelta(days=1),
            datetime.min.time(),
            timezone.utc,
        )
        sim = app.state.simulation
        for _ in range(35):
            sim.cycle()
            pending = sim.pending()
            if not pending:
                break
            app.state.jobs.domain = "simulation"
            try:
                sim.execute(pending, app.state.jobs)
            finally:
                app.state.jobs.domain = None
        with app.state.store.connection() as con:
            plans = [json.loads(r[0]) for r in con.execute("SELECT body FROM sim_plan")]
            captured = [
                p
                for p in plans
                if p["app_id"] == app_id
                and p["source"]["symbol"] == trade["symbol"]
                and p["signal_reference_date"] == day.isoformat()
            ]
            assert captured, plans
            assert captured[0]["position_side"] == trade["position_side"]
            assert not con.execute("PRAGMA foreign_key_check").fetchall()
        sim.trade_history.sync_due()
        with closing(duckdb.connect(str(sim.trade_history.path), read_only=True)) as db:
            recorded = db.execute(
                f"""SELECT effective_entry_price,exit_price,acquired_quantity,gross_realized_pnl_usdt,net_realized_pnl_usdt,total_fees_usdt
                FROM {app_id.replace("-", "_")}_trades WHERE symbol=? AND position_side=? AND signal_date=?""",
                [trade["symbol"], trade["position_side"], day],
            ).fetchone()
            assert recorded
            entry, exit_price, quantity, gross, net, fees = map(float, recorded)
            assert gross == pytest.approx(
                quantity
                * (exit_price - entry)
                * (-1 if trade["position_side"] == "short" else 1)
            )
            assert net == pytest.approx(gross - fees) and fees > 0
        assert_replay_finances(sim.store, app_id)
        assert (
            client.get(
                api + f"/shortlists/versions/{manifest.shortlist_version}/review"
            ).json()["batch"]
            == batch["batch"]
        )
        assert (
            client.get(
                api + f"/shortlists/versions/{manifest.shortlist_version}/artifact"
            ).content
            == path.read_bytes()
        )
    assert path.stat().st_mtime_ns == before

    # A source cannot be substituted for another study, and replacement of a
    # valid generation must invalidate the repository's cached validation.
    wrong_id = next(study for study in STUDIES if study != app_id)
    wrong = StudyRepository(wrong_id, path)
    from engine.research import ResearchUnavailable

    with pytest.raises(ResearchUnavailable, match="different study"):
        wrong.overview()
    replacement = tmp_path / "replacement.duckdb"
    shutil.copyfile(path, replacement)
    repository = StudyRepository(app_id, replacement)
    assert repository.overview()["available"]
    with closing(duckdb.connect(str(replacement))) as db:
        table = "manifest" if app_id == "spike-twap" else "sweep_metadata"
        db.execute(f"DELETE FROM {table}")
    with pytest.raises(ResearchUnavailable):
        repository.overview()


def test_real_live_cli(request, tmp_path):
    path = request.getfixturevalue("pooled_price_spike_short_source")
    market = tmp_path / "current-candles"
    today = datetime.now(timezone.utc).date()
    days = pd.date_range(today - timedelta(days=5), periods=5)
    with closing(lib_candle.initialize_database("1d", data_dir=market)) as db:
        for symbol in ("AAAUSDT", "BBBUSDT"):
            prices = [10.0, 12.0, 15.0, 18.0, 22.0]
            raw = pd.DataFrame(
                {
                    "Open time": days,
                    "Open": prices,
                    "High": prices,
                    "Low": prices,
                    "Close": prices,
                    "Volume": 1.0,
                    "Close time": days + pd.Timedelta(seconds=86399),
                }
            )
            lib_candle.append_candles("1d", symbol, raw, connection=db)
        lib_candle.set_migration_complete(db, True)
    app_id = "spike-price-short"
    app = create_app(
        "real",
        root=tmp_path / "runtime",
        start_jobs=False,
        standalone_research_paths={app_id: path},
        standalone_candle_data_paths={app_id: market},
    )
    api = f"/api/research/{app_id}"
    live = f"/api/live/{app_id}"
    with TestClient(app, base_url="http://127.0.0.1") as client:
        client.get(f"/research/{app_id}/notes")
        headers = {"Origin": "http://127.0.0.1", "X-CSRF-Token": app.state.csrf}
        rows = client.get(api + "/results").json()["rows"]
        key = next(
            r["parameter_id"]
            for r in rows
            if r["settings"]["window_days"] == 2
            and r["settings"]["forward_days"] == 1
            and r["settings"]["target_return_pct"] == 5
        )
        batch = client.get(api + "/shortlists/batch", params={"parameters": key}).json()
        published = client.post(
            api + "/shortlists/publish",
            headers=headers,
            json={k: batch[k] for k in ("parameters", "batch", "expected_pointer")},
        )
        assert published.status_code == 201, published.text
        queued = client.post(
            live + "/refresh", headers=headers, json={"request_key": uuid4().hex}
        )
        assert queued.status_code == 202, queued.text
        job = app.state.study_live_jobs[app_id].job(queued.json()["job"]["job_id"])
        app.state.jobs.execute_live(job)
        snapshot = client.get(live + "/snapshot/current")
        assert snapshot.status_code == 200, snapshot.text
        assert {r["state"] for r in snapshot.json()["results"]} == {"SHORT"}


@pytest.mark.parametrize("app_id", STUDIES)
def test_native_artifact_path(app_id, tmp_path, monkeypatch):
    study = STUDIES[app_id]
    monkeypatch.delenv(study.environment, raising=False)
    assert StudyRepository(app_id).path.as_posix().endswith("/output/" + study.filename)
    override = tmp_path / "override.duckdb"
    monkeypatch.setenv(study.environment, str(override))
    assert StudyRepository(app_id).path == override
    assert (
        StudyRepository(app_id, tmp_path / "explicit.duckdb").path
        == tmp_path / "explicit.duckdb"
    )
