"""I07 direct scheduler, lifecycle, settings and output decisions."""

from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import shutil
import sqlite3
import sys
from types import SimpleNamespace
from uuid import uuid4

import pytest

from engine.contracts import digest
from engine.db import ConcurrencyConflict, Store
from engine.live_jobs import publication_projection_ready
from engine.portfolio_models import APP_IDS
from engine.shortlists import ShortlistManifestStore
from engine.simulation import (Simulation, app_order, discovery_due, due_strategy_scopes,
                               mark_refresh_due)
from engine.simulation_contracts import CalculationRequest, CalculationResult
from engine.simulation_reads import SimulationReads
from portfolio_fixtures import Clock
from launch import validate_control_record


ROOT = Path(__file__).resolve().parent


def owned_root(request):
    root = ROOT / "i07_runtime" / uuid4().hex
    root.mkdir(parents=True)
    request.addfinalizer(lambda: shutil.rmtree(root))
    return root


def test_oldest_gap_partial_scope_and_shared_admission_gate():
    assert app_order("dip") == (
        "dip", "intraday-spike", "intraday-dip-spike-combined", "crash-twap", "combined-twap", "combined-twap-long-short",
        "spike-twap", "vol-threshold", "vol-threshold-directional", "high-volatility-short", "spike-price-short", "spikescope", "low-volatility",
    )
    c = sqlite3.connect(":memory:")
    c.row_factory = sqlite3.Row
    c.executescript("""
        CREATE TABLE sim_work(work_key TEXT,app_id TEXT,next_due_at TEXT,state TEXT);
        CREATE TABLE sim_scope(work_key TEXT,membership_id TEXT,strategy_day TEXT);
        CREATE TABLE sim_membership(id TEXT,removed_at TEXT);
        CREATE TABLE sim_outcome(work_key TEXT);
        CREATE TABLE runs(status TEXT);
        CREATE TABLE live_indicator_jobs(app_id TEXT,status TEXT);
        CREATE TABLE sim_attempt(app_id TEXT,request_json TEXT,state TEXT);
    """)
    for key, day, due in (("a", "2026-11-25", "2026-11-27T00:01:00Z"),
                          ("b", "2026-11-25", None),
                          ("c", "2026-11-26", None)):
        c.execute("INSERT INTO sim_work VALUES(?,?,?,?)", (key, "dip", due, "retry"))
        c.execute("INSERT INTO sim_scope VALUES(?,?,?)", (key, key, day))
        c.execute("INSERT INTO sim_membership VALUES(?,NULL)", (key,))
    now = "2026-11-27T00:00:00Z"
    assert [row["work_key"] for row in due_strategy_scopes(c, "dip", now)] == ["b"]
    c.execute("INSERT INTO sim_outcome VALUES('b')")
    assert due_strategy_scopes(c, "dip", now) == []  # A's backoff blocks day 26.
    assert [row["work_key"] for row in due_strategy_scopes(
        c, "dip", "2026-11-27T00:01:00Z"
    )] == ["a"]
    assert [row["work_key"] for row in due_strategy_scopes(
        c, "dip", "2026-11-27T00:01:00Z", managed=True
    )] == ["a"]  # physical calculation retries keep their backoff
    c.execute("UPDATE sim_work SET state='waiting_source' WHERE work_key='a'")
    assert due_strategy_scopes(c, "dip", "2026-11-27T00:01:00Z", managed=True) == []
    c.execute("UPDATE sim_work SET next_due_at=NULL WHERE work_key='a'")
    assert [row["work_key"] for row in due_strategy_scopes(c, "dip", now, managed=True)] == ["a"]
    c.execute("INSERT INTO sim_outcome VALUES('a')")
    assert [row["work_key"] for row in due_strategy_scopes(c, "dip", now)] == ["c"]

    c.execute("INSERT INTO runs VALUES('pending')")
    c.execute("INSERT INTO live_indicator_jobs VALUES('dip','running')")
    c.execute("INSERT INTO sim_attempt VALUES('crash-twap','{}','pending')")
    assert Simulation._capacity(c) == 3
    assert not Simulation.admission_available(c, "dip")
    assert Simulation.admission_available(c, "spikescope")
    c.execute("INSERT INTO runs VALUES('running')")
    assert Simulation._capacity(c) == 4
    assert not Simulation.admission_available(c, "spikescope")
    c.close()


def test_fake_clock_discovery_source_and_valuation_cadences():
    now = datetime(2026, 12, 5, tzinfo=timezone.utc)
    assert discovery_due(now, None)
    assert not discovery_due(now + timedelta(seconds=59), now + timedelta(seconds=60))
    assert discovery_due(now + timedelta(seconds=60), now + timedelta(seconds=60))
    mark = {"basis_revision": 2, "body": json.dumps({
        "assessment_at": now.isoformat(),
        "expected_completed_candle_date": "2026-12-04",
    })}
    assert not mark_refresh_due(mark, 2, "2026-12-04", now + timedelta(seconds=299))
    assert mark_refresh_due(mark, 2, "2026-12-04", now + timedelta(seconds=300))
    assert mark_refresh_due(mark, 3, "2026-12-04", now)
    assert mark_refresh_due(mark, 2, "2026-12-05", now)
    assert not mark_refresh_due(mark, 2, "2026-12-04", now + timedelta(hours=12), now)
    assert mark_refresh_due(mark, 2, "2026-12-04", now + timedelta(hours=12), now + timedelta(minutes=5))
    assert [Simulation.retry_delay(count) for count in range(1, 7)] == [
        5, 15, 60, 300, 900, 900,
    ]
    c = sqlite3.connect(":memory:")
    c.execute("CREATE TABLE sim_work(work_key TEXT,state TEXT,reason TEXT,next_due_at TEXT)")
    c.execute("INSERT INTO sim_work(work_key,state) VALUES('a','pending')")
    sim = Simulation.__new__(Simulation)
    sim.now = lambda: now.isoformat()
    sim._waiting(c, "a", "missing_original_close")
    assert c.execute("SELECT state,reason,next_due_at FROM sim_work").fetchone() == (
        "waiting_source", "missing_original_close",
        (now + timedelta(seconds=60)).isoformat(),
    )
    c.close()


def test_settings_snapshots_replay_lifecycle_quiescence_and_read_tokens(request):
    root = owned_root(request)
    clock = Clock()
    with Store("demo", root, clock) as store:
        manifests = {app: SimpleNamespace(active=lambda: None, pointer=lambda: None)
                     for app in APP_IDS}
        sim = Simulation(store, manifests, {app: root / "candles" / app for app in APP_IDS},
                         uuid4().hex)
        sim.phase = "ready"
        invalid = dict(settings_request_key="bad", expected_operational_revision=0,
                       calculation_timeout_seconds=True)
        with pytest.raises(ValueError, match="invalid_settings"):
            sim.settings(invalid)
        with pytest.raises(ValueError, match="invalid_settings"):
            sim.settings({**invalid, "calculation_timeout_seconds": 300, "capital": 1})
        first = dict(settings_request_key="first", expected_operational_revision=0,
                     calculation_timeout_seconds=300)
        receipt, replayed = sim.settings(first)
        assert not replayed and receipt["accepted_revision"] == 1
        with store.connection() as c:
            assert c.execute("SELECT COUNT(*) FROM sim_portfolio").fetchone()[0] == 0
            before_start = c.execute("SELECT state_revision FROM sim_state").fetchone()[0]
            assert sim._settings(c)["calculation_timeout_seconds"] == 300
        with pytest.raises(ValueError, match="different inputs"):
            sim.settings({**first, "calculation_timeout_seconds": 301})

        start = dict(control_request_key="start", command="start", portfolio_id=None,
                     expected_control_revision=0)
        sim.control(start)
        with store.connection() as c:
            portfolio = c.execute("SELECT * FROM sim_portfolio").fetchone()
            assert portfolio["operational_revision"] == 1
            assert sim._control(c)["permits"]["capture"]
            first_day = portfolio["first_eligible_strategy_day"]
            assert first_day == "2026-12-05"
        key = "a" * 64
        with sim.write() as c:
            c.execute("INSERT INTO sim_work(work_key,portfolio_id,kind,app_id,natural_json,state,due_at) VALUES(?,?,?,'dip','{}','pending',?)",
                      (key, portfolio["id"], "strategy", sim.now()))
            old_attempt = sim.ledger._admit(c, portfolio, [key], {})
            sim.changed(c)
            sim.changed(c)
        with store.connection() as c:
            assert c.execute("SELECT state_revision FROM sim_state").fetchone()[0] == before_start + 2
            old = c.execute("SELECT operational_revision,timeout_seconds FROM sim_attempt WHERE id=?",
                            (old_attempt,)).fetchone()
            assert tuple(old) == (1, 300)
            token = SimulationReads(sim).token(c, "2026-12-04")[1]
            assert token == SimulationReads(sim).token(c, "2026-12-04")[1]
            assert token != SimulationReads(sim).token(c, "2026-12-05")[1]
            sim.runtime_revision += 1
            assert token != SimulationReads(sim).token(c, "2026-12-04")[1]

        with sim.write() as c:
            c.execute("UPDATE sim_attempt SET state='held',app_id='dip',kind='strategy',request_json='{}' WHERE id=?",
                      (old_attempt,))
            sim.changed(c)

        changed = dict(settings_request_key="second", expected_operational_revision=1,
                       calculation_timeout_seconds=600)
        assert sim.settings(changed)[0]["accepted_revision"] == 2
        sim.failure(old_attempt, "Queued calculation released for a new admission.", control=True)
        assert sim.settings(first) == (receipt, True)
        with pytest.raises(ValueError, match="revision"):
            sim.settings({**changed, "settings_request_key": "stale"})
        with sim.write() as c:
            new_attempt = sim.ledger._admit(c, c.execute("SELECT * FROM sim_portfolio").fetchone(),
                                            [key], {})
            sim.changed(c)
        with store.connection() as c:
            newer = c.execute("SELECT operational_revision,timeout_seconds FROM sim_attempt WHERE id=?",
                              (new_attempt,)).fetchone()
            assert tuple(newer) == (2, 600)
            assert tuple(c.execute("SELECT operational_revision,timeout_seconds FROM sim_attempt WHERE id=?",
                                   (old_attempt,)).fetchone()) == (1, 300)
            assert c.execute("SELECT state FROM sim_attempt WHERE id=?", (old_attempt,)).fetchone()[0] == "interrupted"
            assert tuple(c.execute("SELECT state,failure_count FROM sim_work WHERE work_key=?",
                                   (key,)).fetchone()) == ("pending", 0)

        sim.control(dict(control_request_key="pause", command="pause",
                         portfolio_id=portfolio["id"], expected_control_revision=1))
        with store.connection() as c:
            control = sim._control(c)
            assert control["state"] == "paused"
            assert control["pause_started_at"] is not None
            assert not control["permits"]["capture"] and control["permits"]["exits"]
        with store.connection(True) as c:
            with pytest.raises(ValueError, match="not permitted"):
                sim.ledger._portfolio(c, capture=True, app="dip")
            assert sim.ledger._portfolio(c, capture=False, app="dip")["id"] == portfolio["id"]
        stop = dict(control_request_key="stop", command="stop",
                    portfolio_id=portfolio["id"], expected_control_revision=2)
        stop_receipt, _ = sim.control(stop)
        child = SimpleNamespace(returncode=None, poll=lambda: None)
        sim.coordinator = SimpleNamespace(domain="simulation", child=child)
        sim.finish_stop()
        with store.connection() as c:
            assert sim._control(c)["state"] == "stopping"
        child.poll = lambda: 0
        sim.finish_stop()
        with store.connection() as c:
            control = sim._control(c)
            assert control["state"] == "stopped" and control["stopped_at"] is not None
            assert not any(control["permits"].values())
        assert sim.control(stop) == (stop_receipt, True)
        sim.control(dict(control_request_key="restart", command="start",
                         portfolio_id=portfolio["id"], expected_control_revision=4))
        with store.connection() as c:
            resumed = c.execute("SELECT * FROM sim_portfolio").fetchone()
            assert resumed["id"] == portfolio["id"]
            assert resumed["first_eligible_strategy_day"] == first_day
        with store.connection(True) as c:
            assert sim.ledger._portfolio(c, capture=True, app="dip")["id"] == portfolio["id"]
            original = sim.sources["dip"]
            sim.sources["dip"] = {**original, "declared_root": str(root / "wrong")}
            with pytest.raises(ValueError, match="binding or publication projection"):
                sim.ledger._portfolio(c, capture=True, app="dip")
            sim.sources["dip"] = original
            sim.manifests["dip"].pointer = lambda: SimpleNamespace(
                model_dump=lambda **_: {"app_id": "dip"}
            )
            with pytest.raises(ValueError, match="binding or publication projection"):
                sim.ledger._portfolio(c, capture=True, app="dip")
            sim.manifests["dip"].pointer = lambda: None
        manifest = ShortlistManifestStore(root, "demo", "dip", clock)
        pointer = manifest.deactivate()
        with sim.write() as c:
            c.execute("UPDATE sim_app_config SET pointer_json=? WHERE app_id='dip'",
                      (pointer.model_dump_json(),))
            c.execute("INSERT INTO sim_publication VALUES(?,?,?,?,?,?,?)",
                      ("demo", "dip", 1, sim.now(), pointer.model_dump_json(),
                       None, "complete"))
            sim.changed(c)
        sim.manifests["dip"] = manifest
        manifest.active_path.write_text("invalid pointer", encoding="utf-8")
        with store.connection(True) as c:
            with pytest.raises(ValueError, match="binding or publication projection"):
                sim.ledger._portfolio(c, capture=True, app="dip")
        sim.project("dip")
        assert manifest.pointer() == pointer
        with store.connection(True) as c:
            assert sim.ledger._portfolio(c, capture=True, app="dip")["id"] == portfolio["id"]
        sim.quiesce()
        with pytest.raises(ValueError, match="recovering or quiescing"):
            sim.guard(None)


def test_output_scope_validation_and_owned_control_record(request):
    root = owned_root(request)
    when = datetime(2026, 12, 5, tzinfo=timezone.utc)
    calculation = CalculationRequest(
        attempt_id="a" * 32, portfolio_id="b" * 32, mode="demo",
        app_id="dip", requested_at=when, assessment_at=when, scopes=(), prices=(),
    )
    result = CalculationResult(
        attempt_id=calculation.attempt_id, request_digest=digest(calculation),
        processed_at=when, interpreter=sys.executable, strategies=(), prices=(),
    )
    output = root / "result.json"
    output.write_text(result.model_dump_json(), encoding="utf-8")
    c = sqlite3.connect(":memory:")
    c.row_factory = sqlite3.Row
    c.execute("CREATE TABLE sim_attempt(id TEXT,app_id TEXT,request_json TEXT,output_path TEXT)")
    c.execute("INSERT INTO sim_attempt VALUES(?,?,?,NULL)",
              (calculation.attempt_id, "dip", calculation.model_dump_json()))

    @contextmanager
    def connection():
        yield c

    sim = Simulation.__new__(Simulation)
    sim.store = SimpleNamespace(connection=connection)
    sim.paths = lambda attempt, app=None: (root / "request.json", output, root / "log")
    assert sim.validate_output(calculation.attempt_id, output.read_bytes())[2] == result
    with pytest.raises(ValueError, match="unknown simulation attempt"):
        sim.validate_output("0" * 32, output.read_bytes())
    output.write_text(result.model_copy(update={"request_digest": "0" * 64}).model_dump_json(),
                      encoding="utf-8")
    with pytest.raises(ValueError, match="request/interpreter"):
        sim.validate_output(calculation.attempt_id, output.read_bytes())
    c.close()

    record = dict(mode="demo", pid=1234, port=8765, token="x" * 54,
                  runtime_session_id="a" * 32)
    assert validate_control_record(record, "demo") == record
    for wrong in ({**record, "port": 0}, {**record, "pid": True},
                  {**record, "mode": "real"}, {**record, "token": "short"},
                  {**record, "runtime_session_id": ""}):
        with pytest.raises(ValueError, match="control record"):
            validate_control_record(wrong, "demo")


def test_shortlist_deactivation_pointer_cas_and_idempotence(request):
    root = owned_root(request)
    manifests = ShortlistManifestStore(root, "demo", "dip", Clock())
    prior = manifests.deactivate()
    assert manifests.pointer() == prior
    row = {"pointer_json": prior.model_dump_json(), "projection_state": "complete"}
    assert publication_projection_ready(row, prior)
    assert not publication_projection_ready({**row, "projection_state": "pending"}, prior)
    assert not publication_projection_ready(row, None)
    assert manifests.deactivate(expected_pointer=manifests.pointer_fingerprint()) == prior
    with pytest.raises(ConcurrencyConflict, match="snapshot changed"):
        manifests.deactivate(expected_pointer="0" * 64)
