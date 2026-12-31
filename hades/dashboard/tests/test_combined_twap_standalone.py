"""Standalone TWAP producer, typed publication, dated worker and ledger regression."""

from contextlib import closing
from datetime import date, datetime, timedelta, timezone
from uuid import uuid4
import json
import sqlite3
import subprocess
import sys
from pathlib import Path
from hashlib import sha256

import duckdb
import pandas as pd
import pytest
from fastapi.testclient import TestClient

from core.combined_twap_core import APPS, Engine, METHODOLOGY, Parameter, publish
from engine.app import create_app
from engine.db import Store
from engine.portfolio import SimulationLedger
from engine.portfolio_models import PlanInput, Reference, leg_key
from engine.research_artifact import validate_artifact
from portfolio_fixtures import baselines, binding
from simulation_fixtures import candles
from portfolio_replay import assert_replay_finances


START = date(2024, 1, 2)


def parameter(app=APPS[1], **changes):
    return Parameter(
        **dict(
            dict(
                app_id=app,
                benchmark_symbol="BTCUSDT",
                altcoins=("AAAUSDT",),
                replay_start_date=START,
                event_window_days=1,
                threshold=0.2,
                volume_top_n=1,
                retest_window_days=3,
                retest_tolerance=0.05,
                breadth_threshold=1.0,
                admission_days=1,
                entry_delay_days=1,
                entry_split_days=2,
                horizon_days=2,
            ),
            **changes,
        )
    )


def fixture_frames():
    dates = pd.date_range("2024-01-01", periods=16)

    def frame(closes):
        return pd.DataFrame(
            dict(
                open=closes,
                high=[p + 1 for p in closes],
                low=[p - 1 for p in closes],
                close=closes,
                volume=100.0,
            ),
            index=dates,
        )

    return {
        "BTCUSDT": frame(
            [100, 125, 125, 90, 90, 125, 125, 80, 80, 80, 80, 80, 110, 110, 80, 80]
        ),
        "AAAUSDT": frame([10] * 16),
    }


@pytest.mark.parametrize("app", APPS)
def test_independent_artifact_and_causal_selection(app, tmp_path):
    frames = fixture_frames()
    p = parameter(app)
    e = Engine(frames, date(2024, 1, 16))
    decisions = e.decisions(p)
    assert decisions[0]["direction"] == "spike"
    assert decisions[0]["position_side"] == ("short" if app == APPS[1] else "long")
    assert decisions[0]["accepted"] and not decisions[1]["accepted"]
    for day in pd.date_range("2024-01-02", "2024-01-16"):
        prefix = Engine(frames, day).decisions(p)
        assert [(s["event_id"], s["accepted"]) for s in prefix] == [
            (s["event_id"], s["accepted"])
            for s in decisions
            if s["signal_date"] <= day.date()
        ]
    destination = tmp_path / "sweep.duckdb"
    receipt = publish(app, [p, parameter(app, threshold=0.99)], e, destination)
    assert receipt == validate_artifact(destination)
    assert receipt["parameter_count"] == 2
    with closing(duckdb.connect(str(destination), read_only=True)) as db:
        assert (
            db.execute(
                "SELECT count(*) FROM parameter_results WHERE closed_count=0"
            ).fetchone()[0]
            >= 1
        )
        assert db.execute(
            "SELECT DISTINCT position_side FROM parameter_trades"
        ).fetchall()
        assert (
            db.execute("SELECT count(*) FROM fills WHERE fill_role='entry'").fetchone()[
                0
            ]
            > 0
        )


def test_partial_short_and_exact_exit(tmp_path):
    p = parameter()
    frames = fixture_frames()
    frames["AAAUSDT"].loc["2024-01-05", "open"] = float("nan")
    frames["AAAUSDT"].loc["2024-01-07", "close"] = 8.0
    e = Engine(frames, date(2024, 1, 9))
    first = e.decisions(p)[0]
    trade, fills = e.trade(p, first, first["candidates"][0])
    assert trade["entry_notional"] == 50
    assert trade["gross_return_pct"] == pytest.approx(20)
    assert len(fills) == 2
    assert fills[0]["execution_side"] == "sell"
    assert fills[1]["execution_side"] == "buy"
    publish(p.app_id, [p], e, tmp_path / "partial.duckdb")


@pytest.mark.parametrize(
    "cover, gross, net, funding",
    [("8", "20", "19.82", "100.18"), ("12", "-20", "-20.22", "100.22")],
)
def test_short_ledger_preserves_quantity_and_side_on_cover(
    tmp_path, cover, gross, net, funding
):
    p = parameter()

    def clock():
        return datetime(2024, 1, 15, tzinfo=timezone.utc)

    with Store("demo", tmp_path / "runtime", clock) as store:
        ledger = SimulationLedger(store)
        base = baselines(tmp_path)
        base[p.app_id].update(
            parameters=[p.model_dump(mode="json")], manifest_id="combined"
        )
        ledger.initialize(datetime(2024, 1, 2, tzinfo=timezone.utc), base)
        plan = PlanInput(
            app_id=p.app_id,
            methodology_version=METHODOLOGY[p.app_id],
            parameter=p.model_dump(mode="json"),
            source_occurrence={
                "parent_event_id": "event-1",
                "candidate_symbol": "AAAUSDT",
                "direction": "spike",
            },
            signal_reference_date=date(2024, 1, 3),
            source=binding(tmp_path, p.app_id),
            buys=(
                Reference(reference_date=date(2024, 1, 4), phase="open"),
                Reference(reference_date=date(2024, 1, 5), phase="open"),
            ),
            exit=Reference(reference_date=date(2024, 1, 7), phase="close"),
            plan_schema_version=2,
            position_side="short",
        )
        lot = ledger.create_plan(plan)["lot_id"]
        ledger.post_buy(leg_key(lot, "sell", 0), "10")
        ledger.post_buy(leg_key(lot, "sell", 1), "10")
        assert ledger.totals(lot)["remaining_quantity"] == "10"
        assert ledger.totals(lot, mark_price="12")["gross_unrealized_pnl_usdt"] == "-20"
        assert ledger.reconcile_exit(lot, None) is None
        assert ledger.totals(lot)["position_state"] == "open"
        fill = ledger.reconcile_exit(lot, cover)
        assert (
            fill["side"] == "buy"
            and fill["role"] == "exit"
            and fill["position_side"] == "short"
        )
        assert ledger.reconcile_exit(lot, cover) == fill
        result = ledger.totals(lot)
        assert result["gross_realized_pnl_usdt"] == gross
        assert result["net_realized_pnl_usdt"] == net
        assert result["total_funding_usdt"] == funding


@pytest.mark.parametrize("app_id", APPS)
def test_research_publish_schedule_and_capture(tmp_path, app_id):
    p = parameter(app_id)
    expected_side = "short" if app_id == APPS[1] else "long"
    artifact = tmp_path / "research.duckdb"
    frames = fixture_frames()
    publish(p.app_id, [p], Engine(frames, date(2024, 1, 2)), artifact)
    # Use a completed-day fixture at a synthetic replay time with an artifact
    # generated before publication. Clock advances only when the test requests it.
    with closing(duckdb.connect(str(artifact))) as db:
        db.execute(
            "UPDATE sweep_metadata SET generated_at_utc=?",
            [datetime(2024, 1, 3, 1, tzinfo=timezone.utc)],
        )
    root = tmp_path / "perpetual"
    for symbol, frame in frames.items():
        candles(
            root, symbol=symbol, first=datetime(2024, 1, 1), closes=frame.close.tolist()
        )
    at = [datetime(2024, 1, 3, 12, tzinfo=timezone.utc)]
    app = create_app(
        "real",
        root=tmp_path / "runtime",
        clock=lambda: at[0],
        start_jobs=False,
        combined_twap_research_path=artifact
        if app_id == APPS[0]
        else tmp_path / "missing",
        combined_twap_long_short_research_path=artifact
        if app_id == APPS[1]
        else tmp_path / "missing",
        candle_data_path=root,
        combined_twap_candle_data_path=root,
    )
    with TestClient(app, base_url="http://127.0.0.1") as client:
        api = f"/api/research/{p.app_id}"
        assert client.get(f"/research/{p.app_id}/results").status_code == 200
        result = client.get(api + "/results?minimum=0").json()
        headers = {"Origin": "http://127.0.0.1", "X-CSRF-Token": app.state.csrf}
        r = client.put(
            api + "/annotations/" + p.key,
            headers=headers,
            json={
                "expected_version": 0,
                "sweep_id": result["metadata"]["sweep_id"],
                "state": "shortlisted",
            },
        )
        assert r.status_code == 200, r.text
        batch = client.get(api + "/shortlists/batch").json()
        r = client.post(api + "/shortlists/publish", headers=headers, json=batch)
        assert r.status_code == 200, r.text
        assert client.get(f"/live/{p.app_id}").status_code == 200
        r = client.post(
            "/api/portfolio/control",
            headers=headers,
            json=dict(
                command="start",
                portfolio_id=None,
                expected_control_revision=0,
                control_request_key=uuid4().hex,
            ),
        )
        assert r.status_code == 200, r.text
        sim = app.state.simulation
        at[0] = datetime(2024, 1, 9, tzinfo=timezone.utc)
        for _ in range(30):
            sim.cycle()
            pending = sim.pending()
            if pending:
                # Exercise the same calculation and acceptance boundary used by
                # the coordinator, without a child process in the test runner.
                app.state.jobs.domain = "simulation"
                try:
                    sim.execute(pending, app.state.jobs)
                finally:
                    app.state.jobs.domain = None
            else:
                break
        with app.state.store.connection() as db:
            found = db.execute(
                "SELECT pn.body FROM sim_plan pn JOIN sim_lot l ON l.id=pn.lot_id JOIN sim_basket b ON b.id=l.basket_id WHERE b.app_id=?",
                [p.app_id],
            ).fetchall()
            assert found
        assert all(
            json.loads(row[0])["position_side"] == expected_side for row in found
        )
        response = client.get("/api/portfolio/positions")
        assert response.status_code == 200
        positions = response.json()["data"]["rows"]
        assert positions and all(
            row["position_side"] == expected_side for row in positions
        )
        assert any(row["position_state"] == "closed" for row in positions)
        sim.trade_history.sync_due()
        with closing(duckdb.connect(str(sim.trade_history.path), read_only=True)) as db:
            assert (
                db.execute(
                    f"SELECT count(*) FROM {app_id.replace(chr(45), chr(95))}_trades WHERE position_side=?",
                    [expected_side],
                ).fetchone()[0]
                >= 1
            )
        assert_replay_finances(sim.store, app_id)
        published = app.state.combined_shortlists[p.app_id].active()
        response = client.get(
            f"/api/live/{p.app_id}/historical-performance?expected_publication_version={published.shortlist_version}"
        )
        assert (
            response.status_code == 200
            and response.json()["availability"] == "available"
        )


@pytest.mark.parametrize(
    "app_id,script,state",
    [
        (APPS[0], "01b_combined_twap.py", "LONG"),
        (APPS[1], "01e_combined_twap_crash_long_spike_short.py", "SHORT"),
    ],
)
def test_real_cli_and_live_cli_without_directional_artifacts(
    tmp_path, app_id, script, state
):
    from engine.combined_twap_contracts import (
        CombinedShortlist,
        CombinedSource,
        CombinedSnapshot,
    )

    yesterday = datetime.now(timezone.utc).date() - timedelta(days=1)
    start = yesterday - timedelta(days=7)
    root = tmp_path / "market"
    first = datetime.combine(start - timedelta(days=1), datetime.min.time())
    candles(root, symbol="BTCUSDT", first=first, closes=[100] * 7 + [125, 125])
    candles(root, symbol="AAAUSDT", first=first, closes=[10] * 9)
    batch = tmp_path / "batches.db"
    with closing(sqlite3.connect(batch)) as db:
        db.execute("CREATE TABLE batch_top_symbols(symbol TEXT)")
        db.executemany(
            "INSERT INTO batch_top_symbols VALUES(?)", [("AAAUSDT",), ("BTCUSDT",)]
        )
        db.commit()
    artifact = tmp_path / "independent.duckdb"
    path = Path(__file__).resolve().parents[2] / script
    args = [
        sys.executable,
        str(path),
        "--start-date",
        start.isoformat(),
        "--end-date",
        yesterday.isoformat(),
        "--benchmarks",
        "BTCUSDT",
        "--data-dir",
        str(root),
        "--batches-db",
        str(batch),
        "--artifact-path",
        str(artifact),
        "--event-window-days",
        "1",
        "--threshold",
        ".2,.99",
        "--volume-top-n",
        "1",
        "--retest-window-days",
        "2",
        "--retest-tolerance",
        ".01",
        "--breadth-threshold",
        "1",
        "--admission-days",
        "1",
        "--entry-delay-days",
        "1",
        "--entry-split-days",
        "2",
        "--horizon-days",
        "2",
        "--workers",
        "2",
    ]
    proc = subprocess.run(args, capture_output=True, text=True, check=False)
    assert proc.returncode == 0, proc.stdout + proc.stderr
    receipt = validate_artifact(artifact)
    assert json.loads(proc.stdout) == receipt  # progress must not pollute the JSON receipt
    assert "Loading completed daily candles" in proc.stderr
    assert "2/2 parameters (100.0%)" in proc.stderr
    assert "Validating staged DuckDB artifact" in proc.stderr
    assert "Completed in " in proc.stderr
    assert receipt["parameter_count"] == 2 and receipt["app_id"] == app_id
    with closing(duckdb.connect(str(artifact), read_only=True)) as db:
        generation, generated, settings = db.execute(
            "SELECT sweep_id,generated_at_utc,resolved_settings FROM sweep_metadata"
        ).fetchone()
        p = Parameter.model_validate_json(
            db.execute(
                "SELECT parameters FROM parameter_results WHERE accepted_signals>0"
            ).fetchone()[0]
        )
    source = CombinedSource(
        artifact_path=str(artifact),
        artifact_sha256=sha256(artifact.read_bytes()).hexdigest(),
        generated_at=generated,
        sweep_id=generation,
        source_fingerprint=json.loads(settings)["source_fingerprint"],
    )
    manifest = CombinedShortlist.publish(
        app_id, source, [p], datetime.now(timezone.utc)
    )
    manifest_path = tmp_path / "published.json"
    manifest_path.write_text(manifest.model_dump_json(), encoding="utf-8")
    output = tmp_path / "snapshot.json"
    proc = subprocess.run(
        [
            sys.executable,
            str(path),
            "live",
            "--shortlist",
            str(manifest_path),
            "--output",
            str(output),
            "--data-dir",
            str(root),
            "--request-id",
            "fixture",
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stdout + proc.stderr
    snap = CombinedSnapshot.model_validate_json(output.read_bytes())
    assert snap.completion_status == "complete" and snap.results[0].state == state
    assert snap.short_parameter_count == int(state == "SHORT")
    assert not any(tmp_path.glob("*crash*duckdb")) and not any(
        tmp_path.glob("*spike*duckdb")
    )

    app = create_app(
        "real",
        root=tmp_path / "runtime",
        start_jobs=False,
        candle_data_path=root,
        combined_twap_candle_data_path=root,
    )
    with TestClient(app, base_url="http://127.0.0.1") as client:
        app.state.combined_shortlists[app_id].publish(manifest)
        assert client.get("/live/" + app_id).status_code == 200
        headers = {"Origin": "http://127.0.0.1", "X-CSRF-Token": app.state.csrf}
        response = client.post(
            f"/api/live/{app_id}/refresh",
            headers=headers,
            json={"request_key": uuid4().hex},
        )
        assert response.status_code == 200, response.text
        service = app.state.combined_live_jobs[app_id]
        job = service.job(response.json()["job_id"])
        app.state.jobs.execute_live(job)
        current = service.current_snapshot()
        assert current and current[0].results[0].state == state
        assert service.status()["current_snapshot"]["freshness"]["state"] == "fresh"


def test_unavailable_selection_is_not_no_signal_and_previous_generation_is_preserved(
    tmp_path,
):
    from engine.combined_twap_contracts import result_for

    p = parameter()
    frames = fixture_frames()
    source = Engine(frames, date(2024, 1, 16))
    path = tmp_path / "sweep.duckdb"
    publish(p.app_id, [p], source, path)
    original = sha256(path.read_bytes()).hexdigest()
    other = parameter(APPS[0])
    with pytest.raises(ValueError, match="another study"):
        publish(other.app_id, [other], source, path)
    assert sha256(path.read_bytes()).hexdigest() == original
    frames["BTCUSDT"].loc["2024-01-16"] = float("nan")
    response = result_for(Engine(frames, date(2024, 1, 16)), p, date(2024, 1, 16))
    assert response.state == "UNAVAILABLE" and response.reason_code == "stale_input"
    assert response.latest_completed_candle_date == date(2024, 1, 15)
