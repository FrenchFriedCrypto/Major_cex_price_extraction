"""Native intraday artifacts through review, publication and paper execution."""

from contextlib import closing
from datetime import datetime, timedelta, timezone
import importlib
import json
import sys
import sqlite3
from urllib.parse import quote
from uuid import uuid4

import duckdb
import pandas as pd
import pytest
from fastapi.testclient import TestClient

import lib_candle
from core.transaction_csv import stable_id
from engine import db as database
from engine.app import create_app
from engine.dip import DipRepository
from engine.output_contracts import DipParameterIdentity, DipPublishedShortlist
from engine.simulation import validate_result_scope
from engine.simulation_contracts import CalculationRequest, StrategyScope, dip_occurrence_id
from engine.simulation_worker import calculate
from engine.portfolio_models import SourceDescriptor, leg_key
from engine.portfolio import SimulationLedger
from portfolio_fixtures import baselines, plan
from portfolio_replay import assert_replay_finances


STUDIES = (
    ("intraday-spike", "intraday-spike", "intraday_spike_research_path"),
    ("intraday-dip-spike-combined", "02f_intraday_dip_spike_combined_all_markets", "intraday_combined_research_path"),
)
FIRST = datetime(2026, 1, 1)


def market_frame():
    frame = pd.DataFrame({
        "Open time": pd.date_range(FIRST, periods=8 * 288, freq="5min"),
        "Open": 100., "High": 105., "Low": 95., "Close": 100.,
    })
    frame.loc[288 + 5, "High"] = 115.  # first spike
    frame.loc[288 + 10, "Low"] = 85.  # combined must prefer earlier spike
    frame.loc[2 * 288 + 5, "Low"] = 85.  # blocked across trigger types
    frame.loc[3 * 288 + 5, "High"] = 115.  # scheduled exit day is blocked
    frame.loc[4 * 288 + 5, ["Low", "High"]] = [85., 115.]  # dip-first same-bar tie
    frame.loc[7 * 288 + 5, "High"] = 115.  # next entry, pending at cutoff
    return frame


def artifact_fixture(root, script, monkeypatch, raw=None):
    from core import dip_study
    # Spike is historical; combined has an active pooled producer.
    sweep = (dip_study.IntradaySweep(dip_study.SPIKE_ANALYSIS) if script == "intraday-spike"
             else importlib.import_module(script).Sweep())
    raw = market_frame() if raw is None else raw
    for key, value in dict(
        OUTPUT_DIR=root, SOURCE_CUTOFF_UTC="2026-01-08T23:55:00Z",
        THRESHOLDS=(.1, .8), HORIZON_DAYS=(2,), MAX_WORKERS=1, MIN_CLOSED_TRADES=0,
    ).items():
        monkeypatch.setattr(sweep, key, value)
    monkeypatch.setattr(sweep, "select_source_symbols", lambda *_: (["TESTUSDT"], 1))
    monkeypatch.setattr(sweep, "iter_research_histories", lambda *_: (frame for frame in [raw]))
    sweep.main()
    path = root / sweep.ARTIFACT_OUTPUT_FILENAME
    with closing(duckdb.connect(str(path))) as con:
        con.execute("UPDATE sweep_metadata SET generated_at_utc='2026-01-01T12:00:00Z'")
    return path, raw


def write_market(root, raw):
    frame = raw.copy()
    frame["Volume"] = 100.
    frame["Close time"] = frame["Open time"] + pd.Timedelta(minutes=5, milliseconds=-1)
    with closing(lib_candle.initialize_database("5m", data_dir=root)) as con:
        lib_candle.append_candles("5m", "TESTUSDT", frame[list(lib_candle.RAW_COLUMNS)],
                                 data_dir=root, connection=con)
        lib_candle.set_migration_complete(con, True)


@pytest.mark.parametrize("app_id,script,path_arg", STUDIES)
def test_research_publication_and_portfolio(tmp_path, monkeypatch, app_id, script, path_arg):
    artifact, raw = artifact_fixture(tmp_path, script, monkeypatch)
    market = tmp_path / "market"
    write_market(market, raw)
    at = [datetime(2026, 1, 2, tzinfo=timezone.utc)]
    missing = tmp_path / "missing.duckdb"
    options = dict.fromkeys(("research_path", "low_volatility_research_path",
                             "dip_research_path", "crash_twap_research_path",
                             "combined_twap_research_path", "combined_twap_long_short_research_path",
                             "intraday_spike_research_path", "intraday_combined_research_path"), missing)
    options[path_arg] = artifact
    app = create_app("real", root=tmp_path / "runtime", clock=lambda: at[0], start_jobs=False,
                     candle_data_path=market, dip_candle_data_path=market, **options)
    api = f"/api/research/{app_id}"
    page = f"/research/{app_id}"
    with TestClient(app, base_url="http://127.0.0.1") as client:
        for view in ("overview", "results", "compare", "trades", "notes"):
            response = client.get(page + "/" + view)
            assert response.status_code == 200, response.text
            assert f'data-research-app="{app_id}"' in response.text
        results = client.get(api + "/results").json()
        assert results["total"] == 2, results
        row = next(r for r in results["rows"] if r["threshold_fraction"] == .1)
        token = row["key"]["symbol"] + f"|{app_id}|0.1|2|-|-"
        encoded = quote(token, safe="")
        for suffix in ("detail/", "trade-viewer/"):
            response = client.get(page + "/" + suffix + encoded)
            assert response.status_code == 200, response.text
            assert f'data-api-root="{api}"' in response.text
        trades = client.get(api + "/trade-viewer/" + encoded).json()
        assert trades["transactions"]
        assert trades["transactions"][0]["entry"]["date_only"] is False
        headers = {"Origin": "http://127.0.0.1", "X-CSRF-Token": app.state.csrf}
        response = client.post(api + "/annotation/" + encoded, headers=headers,
                               json=dict(state="shortlisted", note="Reviewed", tags=[], expected_version=0))
        assert response.status_code == 200, response.text
        assert client.post(api + "/annotation/" + encoded, headers=headers,
                           json=dict(state="shortlisted", note="Conflict", tags=[], expected_version=0)).status_code == 409
        batch = client.get(api + "/shortlists/batch").json()
        assert batch["can_publish"], batch
        response = client.post(api + "/shortlists/batch/publish", headers=headers,
                               json={k: batch[k] for k in ("batch_id", "expected_pointer")})
        assert response.status_code == 201, response.text
        manifest = DipPublishedShortlist.model_validate(response.json()["manifest"])
        assert manifest.app_id == app_id
        assert app.state.dip_shortlists.active() is None
        assert client.get(api + f"/shortlists/versions/{manifest.shortlist_version}/review").status_code == 200
        assert client.get(api + f"/shortlists/versions/{manifest.shortlist_version}/artifact").content == artifact.read_bytes()
        response = client.get(f"/api/live/{app_id}/historical-performance?expected_publication_version={manifest.shortlist_version}")
        assert response.status_code == 200 and response.json()["availability"] == "available", response.text
        if app_id == 'intraday-dip-spike-combined':
            from core import dip_study
            at[0] = datetime(2026, 1, 3, tzinfo=timezone.utc)
            assert client.get(f'/live/{app_id}').status_code == 200
            queued = client.post(f'/api/live/{app_id}/refresh', headers=headers, json={'request_key':uuid4().hex})
            assert queued.status_code == 202, queued.text
            job_id = queued.json()['job']['job_id']
            service = app.state.intraday_combined_live_jobs
            snapshot = dip_study.evaluate_live_shortlist(manifest, data_dir=market, request_id=job_id, clock=lambda:at[0])
            assert snapshot.request.app_id == app_id
            assert snapshot.results[0].state == 'BUY'
            service.staging_path(job_id).write_text(snapshot.model_dump_json(), encoding='utf-8')
            parsed = service.parse_snapshot(snapshot.model_dump_json().encode())
            assert service.publish(job_id,parsed,service.staging_path(job_id)).promoted_as_current
            assert client.get(f'/api/live/{app_id}/snapshot/current').status_code == 200
            at[0] = datetime(2026, 1, 2, tzinfo=timezone.utc)
        response = client.post("/api/portfolio/control", headers=headers, json=dict(
            command="start", portfolio_id=None, expected_control_revision=0, control_request_key=uuid4().hex))
        assert response.status_code == 200, response.text
        sim = app.state.simulation
        at[0] = datetime(2026, 1, 10, tzinfo=timezone.utc)
        for _ in range(45):
            sim.cycle()
            pending = sim.pending()
            if not pending:
                break
            app.state.jobs.domain = "simulation"
            try:
                sim.execute(pending, app.state.jobs)
            finally:
                app.state.jobs.domain = None
        positions = client.get("/api/portfolio/positions").json()["data"]["rows"]
        assert len(positions) == 3, positions
        assert sum(r["position_state"] == "closed" for r in positions) == 2
        assert all(r["app_id"] == app_id for r in positions)
        with app.state.store.connection() as con:
            plans = [json.loads(r[0]) for r in con.execute("SELECT body FROM sim_plan")]
            assert [p["source"]["source_timeframe"] for p in plans] == ["5m"] * 3
            assert all(p["buys"][0]["phase"] == "threshold" for p in plans)
            entries = [p["provenance"]["evidence"]["historical_threshold_entry_price"] for p in plans]
            assert entries == pytest.approx([110, 90 if "combined" in app_id else 110, 110])
        sim.trade_history.sync_due()
        with closing(duckdb.connect(str(sim.trade_history.path), read_only=True)) as con:
            assert con.execute(f"SELECT count(*) FROM {app_id.replace('-', '_')}_trades").fetchone()[0] == 2
    # Saved manifests and natural occurrences survive restart without duplicate fills.
    restarted = create_app("real", root=tmp_path / "runtime", clock=lambda: at[0], start_jobs=False,
                           candle_data_path=market, dip_candle_data_path=market, **options)
    with TestClient(restarted, base_url="http://127.0.0.1") as client:
        assert_replay_finances(restarted.state.store, app_id)
        assert restarted.state.intraday_shortlists[app_id].active() == manifest
        assert len(client.get("/api/portfolio/positions").json()["data"]["rows"]) == 3
        with restarted.state.store.connection() as con:
            assert con.execute("SELECT count(*) FROM sim_fill").fetchone()[0] == 5
            assert not con.execute("PRAGMA foreign_key_check").fetchall()


@pytest.mark.parametrize("analysis", ("intraday-spike", "intraday-dip-spike-combined"))
def test_native_decisions_identity_and_invalid_inputs(tmp_path, analysis):
    parameter = DipParameterIdentity(symbol="TESTUSDT", analysis=analysis, threshold_fraction=.1,
                                     horizon_days=2, signal_mode=None, crossings_only=None)
    raw = market_frame()
    write_market(tmp_path, raw)
    source = SourceDescriptor(venue="Binance", market_type="perpetual", declared_root=str(tmp_path),
                              source_timeframe="5m", mark_derivation="complete_5m_day_close")
    for index, state, trigger in ((1, "BUY", "spike"), (3, "NO BUY", "spike"),
                                   (4, "BUY", "dip" if "combined" in analysis else "spike")):
        day = (FIRST + timedelta(days=index)).date()
        scope = StrategyScope(work_key="a" * 64, membership_id="b" * 64, day=day,
                              parameter=parameter, source=source)
        at = datetime.combine(day + timedelta(days=1), datetime.min.time(), timezone.utc)
        request = CalculationRequest(attempt_id="c" * 32, portfolio_id="d" * 32, mode="real",
                                     app_id=analysis, requested_at=at, assessment_at=at, scopes=(scope,), prices=())
        output = calculate(request)
        validate_result_scope(request, output, sys.executable)
        answer = output.strategies[0]
        assert answer.result.state == state, answer.result.reason
        assert answer.result.evidence["trigger_type"] == trigger
        if state == "BUY":
            parts = [*parameter.key[:4], day.isoformat(), None, None]
            if "combined" in analysis:
                parts.append(trigger)
            assert answer.source_occurrence_id == stable_id(f"buy-{trigger}-event", *parts)
            corrupted = answer.result.model_copy(update={"evidence": {
                **answer.result.evidence, "historical_threshold_entry_price": 1.}})
            with pytest.raises(ValueError, match="threshold"):
                validate_result_scope(request, output.model_copy(update={"strategies": (
                    answer.model_copy(update={"result": corrupted}),)}), sys.executable)
        wrong = request.model_copy(update={"app_id": "dip"})
        with pytest.raises(ValueError):
            validate_result_scope(wrong, output, sys.executable)
    with pytest.raises(ValueError):
        DipParameterIdentity.model_validate({**parameter.model_dump(), "signal_mode": "day-close"})
    if "combined" in analysis:
        with pytest.raises(ValueError):
            dip_occurrence_id(parameter, FIRST.date())
        with pytest.raises(ValueError):
            DipParameterIdentity.model_validate({**parameter.model_dump(), "threshold_fraction": 1.})
    else:
        assert DipParameterIdentity.model_validate({**parameter.model_dump(), "threshold_fraction": 1.5})


def test_repository_rejects_another_study(tmp_path, monkeypatch):
    path, _ = artifact_fixture(tmp_path, STUDIES[0][1], monkeypatch)
    assert DipRepository(path, app_id="intraday-spike").overview()["available"]
    assert not DipRepository(path).overview()["available"]


def test_dashboard_discovers_active_pooled_artifacts_with_historical_fallbacks(tmp_path, monkeypatch):
    from engine import dip
    from engine.intraday_apps import INTRADAY_APPS

    for app_id, (_, _, _, env) in INTRADAY_APPS.items():
        monkeypatch.delenv(env, raising=False)
    primary = tmp_path / INTRADAY_APPS["dip"][2]
    historical = tmp_path / "intraday_drop_parameter_sweep.duckdb"
    combined_primary = tmp_path / INTRADAY_APPS["intraday-dip-spike-combined"][2]
    combined_historical = tmp_path / "intraday_dip_spike_combined_parameter_sweep.duckdb"
    monkeypatch.setattr(dip, "DEFAULT_PATH", primary)
    monkeypatch.setattr(dip, "SYMBOL_DROP_PATH", historical)
    monkeypatch.setattr(dip, "VOL_THRESHOLD_PATH", tmp_path / "vol_threshold_parameter_sweep.duckdb")
    monkeypatch.setattr(dip, "LEGACY_PATH", tmp_path / "intraday_dip_parameter_sweep.duckdb")
    historical.touch()
    combined_historical.touch()
    assert DipRepository().path == historical
    assert DipRepository(app_id="intraday-dip-spike-combined").path == combined_historical
    path, _ = artifact_fixture(tmp_path, "02e_intraday_dip_all_markets", monkeypatch)
    assert path == primary
    repository = DipRepository()
    assert repository.path == primary
    assert repository.overview()["available"]
    assert repository.result_page({}).total == 2
    path, _ = artifact_fixture(tmp_path, "02f_intraday_dip_spike_combined_all_markets", monkeypatch)
    assert path == combined_primary
    repository = DipRepository(app_id="intraday-dip-spike-combined")
    assert repository.path == combined_primary
    assert repository.overview()["available"]
    assert repository.result_page({}).total == 2
    monkeypatch.setenv("DIP_SWEEP_DB_PATH", str(historical))
    assert DipRepository().path == historical
    assert DipRepository(primary).path == primary
    assert DipRepository(app_id="intraday-spike").path.name == "intraday_spike_parameter_sweep.duckdb"


@pytest.mark.parametrize("app_id,script,_", STUDIES)
def test_directional_artifact_evidence_is_required(tmp_path, monkeypatch, app_id, script, _):
    path, _raw = artifact_fixture(tmp_path, script, monkeypatch)
    with closing(duckdb.connect(str(path))) as con:
        con.execute("UPDATE candidate_selection_audit SET first_touch_high=1 WHERE first_touch_high IS NOT NULL")
    result = DipRepository(path, app_id=app_id).overview()
    assert not result["available"]
    assert "first-touch evidence" in result["error"]


@pytest.mark.parametrize("app_id,script,_", STUDIES)
def test_exact_upside_touch_rounding_and_missing_bar(tmp_path, monkeypatch, app_id, script, _):
    raw = market_frame()
    raw[["Open", "High", "Low", "Close"]] = [.55, .58, .52, .55]
    raw.loc[288 + 5, "High"] = .605  # modeled .55 + .55 * .1 is one ULP higher
    path, _raw = artifact_fixture(tmp_path, script, monkeypatch, raw)
    assert DipRepository(path, app_id=app_id).overview()["available"]
    source = SourceDescriptor(venue="Binance", market_type="perpetual", declared_root=str(tmp_path / "market"),
                              source_timeframe="5m", mark_derivation="complete_5m_day_close")
    day = (FIRST + timedelta(days=1)).date()
    at = datetime(2026, 1, 3, tzinfo=timezone.utc)
    scope = StrategyScope(work_key="a" * 64, membership_id="b" * 64, day=day, source=source,
                          parameter=DipParameterIdentity(symbol="TESTUSDT", analysis=app_id,
                              threshold_fraction=.1, horizon_days=2, signal_mode=None, crossings_only=None))
    request = CalculationRequest(attempt_id="c" * 32, portfolio_id="d" * 32, mode="real", app_id=app_id,
                                 requested_at=at, assessment_at=at, scopes=(scope,), prices=())
    write_market(tmp_path / "market", raw)
    output = calculate(request)
    assert output.strategies[0].result.state == "BUY"
    validate_result_scope(request, output, sys.executable)
    missing = tmp_path / "missing"
    write_market(missing, raw.drop(index=2 * 288 - 1))
    missing_scope = scope.model_copy(update={"source": source.model_copy(update={"declared_root": str(missing)})})
    request = request.model_copy(update={"scopes": (missing_scope,)})
    output = calculate(request)
    assert output.strategies[0].result.state == "UNAVAILABLE"
    assert output.strategies[0].source_occurrence_id is None
    validate_result_scope(request, output, sys.executable)


def test_schema_14_upgrade_preserves_existing_finances(tmp_path, monkeypatch):
    migration_root = tmp_path / "old_app"
    folder = migration_root / "engine" / "migrations"
    folder.mkdir(parents=True)
    for path in sorted((database.APP_ROOT / "engine/migrations").glob("*.sql"))[:14]:
        (folder / path.name).write_bytes(path.read_bytes())
    def at():
        return datetime(2026, 12, 5, tzinfo=timezone.utc)
    root = tmp_path / "runtime"
    with monkeypatch.context() as patch:
        patch.setattr(database, "APP_ROOT", migration_root)
        with database.Store("demo", root, at) as store:
            ledger = SimulationLedger(store)
            from engine.portfolio_models import LEGACY_APP_IDS, COMBINED_APPS
            old = {app: value for app, value in baselines(tmp_path).items()
                   if app in (*LEGACY_APP_IDS, *COMBINED_APPS)}
            ledger.initialize(datetime(2026, 11, 24, tzinfo=timezone.utc), old)
            lot = ledger.create_plan(plan(tmp_path))["lot_id"]
            ledger.post_buy(leg_key(lot, "buy", 0), "10")
            before = ledger.totals(lot)
            with store.connection() as con:
                saved = {table: [tuple(r) for r in con.execute(f"SELECT * FROM {table}")]
                         for table in ("sim_basket", "sim_lot", "sim_plan", "sim_fill", "sim_fee")}
    with database.Store("demo", root, at) as store:
        assert SimulationLedger(store).totals(lot) == before
        with store.connection() as con:
            assert con.execute("PRAGMA user_version").fetchone()[0] == 17
            assert not con.execute("PRAGMA foreign_key_check").fetchall()
            for table, rows in saved.items():
                assert [tuple(r) for r in con.execute(f"SELECT * FROM {table}")] == rows
            with pytest.raises(sqlite3.IntegrityError, match="immutable"):
                con.execute("UPDATE sim_basket SET natural_json='{}'")
