"""Startup and daily updater acceptance with test-owned roots and no Binance HTTP."""
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import subprocess
import sys
import time
from unittest.mock import Mock

import pytest
from starlette.testclient import TestClient

from engine.app import create_app
from engine.market_updater import MarketUpdater, update_targets
from engine.registry import REPO_ROOT
from engine.trade_viewer import CandleRepository, CandleUnavailable
from simulation_fixtures import Clock, Harness


def at(day=25, hour=0, minute=10):
    return datetime(2026, 11, day, hour, minute, tzinfo=timezone.utc)


def app_for(root, clock, *, start_jobs=False, enabled=True, mode="real", dip_root=None):
    return create_app(
        mode, root=root / "runtime", clock=clock, start_jobs=start_jobs,
        automatic_updates=enabled, candle_data_path=root / "futures",
        crash_twap_candle_data_path=root / "futures", dip_candle_data_path=dip_root or root / "futures",
        low_volatility_candle_data_path=root / "futures",
    )


def status(updater):
    with updater.store.connection() as c:
        return updater.status(c)


def successful(*args):
    return {"state": "successful", "succeeded": 1, "failed": 0, "error": None}


def test_startup_and_daily_slots_deduplicated_roots_and_restart_catchup(tmp_path, monkeypatch):
    clock = Clock()
    clock.at = at(minute=9)
    calls = []

    def download(target, coordinator):
        calls.append(target)
        return successful()

    monkeypatch.setattr(MarketUpdater, "download", lambda self, *args: download(*args))
    for timeline in [
        # First launch before today's slot: update now, then again at 08:10.
        [(at(minute=9), True, 1, None), (at(minute=9), False, 1, None),
         (at(), True, 2, at()), (at(minute=11), False, 2, at())],
        # A same-day restart updates even if today's scheduled attempt succeeded.
        [(at(hour=12), True, 3, at()), (at(hour=12), False, 3, at())],
        # After downtime before today's slot, the startup covers only the latest missed slot.
        [(at(day=29, minute=9), True, 4, at(day=28)),
         (at(day=29, minute=9), False, 4, at(day=28)),
         (at(day=29), True, 5, at(day=29))],
        # After today's slot on a later day, the startup covers today's download too.
        [(at(day=30, hour=12), True, 6, at(day=30)),
         (at(day=30, hour=12), False, 6, at(day=30))],
    ]:
        clock.at = timeline[0][0]
        app = app_for(tmp_path, clock)
        with TestClient(app):
            updater = MarketUpdater(app.state.simulation, True)
            updater.recover()
            for instant, due, expected_calls, daily_slot in timeline:
                clock.at = instant
                assert updater.run_due(app.state.jobs) is due
                assert len(calls) == expected_calls
                info = status(updater)
                assert info["timezone"] == "Asia/Kuala_Lumpur"
                assert info["scheduled_for"] == (daily_slot.isoformat() if daily_slot else None)
                next_slot = instant.replace(hour=0, minute=10)
                if instant >= next_slot:
                    next_slot += timedelta(days=1)
                assert info["next_scheduled_update"] == next_slot.isoformat()
                if due:
                    assert info["last_successful_update"] == instant.isoformat()
                    assert app.state.simulation.wake.is_set()
    assert [(target["market"], target["intervals"], Path(target["data_root"])) for target in calls[:1]] == [
        ("futures", ["1d", "5m"], tmp_path / "futures"),
    ]
    argv = MarketUpdater.command(calls[0])
    assert Path(argv[0]).resolve() == Path(sys.executable).resolve()
    assert Path(argv[3]).name == "00_futures_get_klines.py"
    assert argv[4:] == ["--intervals", "1d", "5m", "--data-root", str(tmp_path / "futures"),
                        "--all-symbols", "--owned"]


def test_failed_startup_before_daily_slot_does_not_repeat_until_due(tmp_path, monkeypatch):
    clock = Clock()
    clock.at = at(minute=9)
    app = app_for(tmp_path, clock)
    with TestClient(app):
        updater = MarketUpdater(app.state.simulation, True)
        updater.recover()
        download = Mock(side_effect=OSError("offline"))
        monkeypatch.setattr(updater, "download", download)
        assert updater.run_due(app.state.jobs)
        assert status(updater)["state"] == "failed"
        assert status(updater)["last_successful_update"] is None
        assert status(updater)["next_scheduled_update"] == at().isoformat()
        assert not updater.run_due(app.state.jobs)
        assert download.call_count == 1
        clock.at = at()
        monkeypatch.setattr(updater, "download", successful)
        assert updater.run_due(app.state.jobs)
        assert status(updater)["state"] == "successful"
        assert not updater.run_due(app.state.jobs)


def test_physical_source_aliases_separate_roots_and_collision(tmp_path):
    sources = {key: {"venue": "Binance", "market_type": market, "source_timeframe": timeframe,
                     "declared_root": str(tmp_path / "old")}
               for key, market, timeframe in [("a", "perpetual", "1d"), ("b", "perpetual", "5m"),
                                              ("c", "spot", "1d"), ("d", "spot", "1d")]}
    roots = {"a": tmp_path / "f1", "b": tmp_path / "f2", "c": tmp_path / "spot", "d": tmp_path / "spot"}
    targets = update_targets(sources, roots)
    assert [(item["intervals"], item["data_root"]) for item in targets] == [
        (["1d"], str(roots["a"])), (["5m"], str(roots["b"])), (["1d"], str(roots["c"])),
    ]
    roots["d"] = roots["a"]
    with pytest.raises(ValueError, match="cannot share"):
        update_targets(sources, roots)


@pytest.mark.parametrize("mode,enabled", [("demo", True), ("real", False)])
def test_disabled_service_never_runs_downloader(tmp_path, monkeypatch, mode, enabled):
    clock = Clock()
    clock.at = at(hour=12)
    download = Mock(side_effect=AssertionError("Unexpected downloader"))
    monkeypatch.setattr(MarketUpdater, "download", download)
    app = app_for(tmp_path, clock, start_jobs=True, enabled=enabled, mode=mode)
    with TestClient(app) as client:
        updater = app.state.market_updater
        assert updater.run_due(app.state.jobs) is False
        info = client.get("/api/portfolio/health").json()["data"]["market_updater"]
        assert info["state"] == "disabled" and info["next_scheduled_update"] is None
    download.assert_not_called()
    assert not (tmp_path / "futures").exists() and not (tmp_path / "spot").exists()


@pytest.mark.parametrize("code,report,expected", [
    (0, {"succeeded": 2, "failed": 0, "partial": 0, "last_error": None}, "successful"),
    (2, {"succeeded": 1, "failed": 1, "partial": 0, "last_error": "HTTP failure"}, "partial"),
    (2, {"succeeded": 0, "failed": 1, "partial": 1, "last_error": "Spot gap"}, "partial"),
    (1, {"succeeded": 0, "failed": 2, "partial": 0, "last_error": "failure"}, "failed"),
    (0, None, "failed"),
    (0, {"succeeded": 1, "failed": 1, "partial": 0, "last_error": "failure"}, "failed"),
    (130, None, "failed"),
])
def test_completion_requires_consistent_report(code, report, expected):
    tail = "diagnostics\n" + ("KLINE_UPDATE_RESULT " + json.dumps(report) if report else "")
    assert MarketUpdater.result(code, tail)["state"] == expected


def test_partial_failed_and_abandoned_claim_recovery(tmp_path, monkeypatch):
    clock = Clock()
    clock.at = at()
    app = app_for(tmp_path, clock, dip_root=tmp_path / "intraday")
    with TestClient(app):
        updater = MarketUpdater(app.state.simulation, True)
        updater.recover()
        monkeypatch.setattr(updater, "download", successful)
        assert updater.run_due(app.state.jobs)
        previous_success = status(updater)["last_successful_update"]
        clock.at += timedelta(days=1)
        monkeypatch.setattr(updater, "download", Mock(side_effect=[successful(),
            {"state": "failed", "error": "fixture lock busy"}]))
        assert updater.run_due(app.state.jobs)
        assert status(updater)["state"] == "partial"
        assert status(updater)["last_successful_update"] == previous_success
        assert status(updater)["last_error"] == "fixture lock busy"
        clock.at += timedelta(days=1)
        monkeypatch.setattr(updater, "download", Mock(side_effect=OSError("offline")))
        assert updater.run_due(app.state.jobs)
        assert status(updater)["state"] == "failed"
        clock.at += timedelta(days=1)
        # Crash after durable claim, before final status publication.
        with updater.store.connection(True) as c:
            saved = updater._read(c)
            saved.update(state="running", scheduled_for=clock.at.isoformat(),
                         last_attempted_update=clock.at.isoformat())
            updater._save(c, saved)
    app = app_for(tmp_path, clock, dip_root=tmp_path / "intraday")
    with TestClient(app):
        updater = MarketUpdater(app.state.simulation, True)
        updater.recover()
        assert status(updater)["state"] == "failed"
        assert "interrupted" in status(updater)["last_error"]
        monkeypatch.setattr(updater, "download", successful)
        assert updater.run_due(app.state.jobs) is True  # new service gets a fresh attempt
        assert status(updater)["state"] == "successful"
        assert status(updater)["last_successful_update"] == clock.at.isoformat()
        assert updater.run_due(app.state.jobs) is False


def wait_for(predicate, timeout=15):
    until = time.monotonic() + timeout
    while time.monotonic() < until:
        if predicate():
            return
        time.sleep(.05)
    pytest.fail("Updater fixture did not reach the expected state")


@pytest.mark.parametrize("interrupt", [False, True])
def test_owned_headless_process_and_shutdown(tmp_path, monkeypatch, interrupt):
    clock = Clock()
    clock.at = at(minute=9)  # startup must launch a real owned child before the daily slot
    script = tmp_path / "download_fixture.py"
    script.write_text(
        "import sys, time\n"
        "from pathlib import Path\n"
        f"sys.path.insert(0, {str(REPO_ROOT)!r})\n"
        "from data_extract.subfunctions.binance_update_cli import watch_owner, UpdateOutcome\n"
        "from data_extract.subfunctions.binance_file_utils import interprocess_file_lock\n"
        "import lib_candle\n"
        "root = Path(sys.argv[1]); root.mkdir(parents=True, exist_ok=True)\n"
        "watch_owner()\n"
        "with interprocess_file_lock(root / '.test-dataset'):\n"
        "    connection = lib_candle.initialize_database('1d', data_dir=root, migration_complete=True)\n"
        "    try:\n"
        "        (root / 'started').touch()\n"
        "        while not (root / 'release').exists(): time.sleep(.05)\n"
        "        lib_candle.checkpoint_database(connection)\n"
        "    finally: connection.close()\n"
        "    (root / 'committed').touch()\n"
        "outcome = UpdateOutcome(); outcome.succeeded = 1\n"
        "raise SystemExit(outcome.exit_code())\n",
        encoding="utf-8",
    )
    monkeypatch.setattr(MarketUpdater, "command", staticmethod(
        lambda target: [sys.executable, "-B", "-u", str(script), target["data_root"]]
    ))
    app = app_for(tmp_path, clock, start_jobs=True, dip_root=tmp_path / "intraday")
    updater = app.state.market_updater
    futures, intraday = tmp_path / "futures", tmp_path / "intraday"
    with TestClient(app) as client:
        # No HTTP/UI request causes the child to start.
        wait_for(lambda: (futures / "started").exists())
        child = app.state.jobs.child
        assert child is not None and child.poll() is None
        assert updater.run_due(app.state.jobs) is False  # durable running claim
        health = client.get("/api/portfolio/health").json()["data"]
        assert health["market_updater"]["state"] == "running"
        assert health["market_updater"]["current_target"]["market"] == "futures"
        assert health["active_work"] is True
        # Real cross-process DuckDB lock conflict: do not manufacture chart data.
        reader = CandleRepository(futures)
        assert reader.available_timeframes() == []
        with pytest.raises(CandleUnavailable):
            reader.load("TESTUSDT", "1d", int(at().timestamp()) - 86400, int(at().timestamp()))
        assert not (intraday / "started").exists()
        assert client.get("/portfolio/settings").status_code == 200
        if not interrupt:
            # Financial Stop must not wait for the unrelated downloader.
            def control(command):
                state = client.get("/api/portfolio/revision").json()["data"]["control"]
                return client.post("/api/portfolio/control", json={
                    "command": command, "portfolio_id": state["portfolio_id"],
                    "expected_control_revision": state["control_revision"],
                    "control_request_key": "fixture-" + command,
                }, headers={"Origin": "http://testserver", "X-CSRF-Token": app.state.csrf})

            assert control("start").status_code == 200
            assert control("stop").status_code == 200
            wait_for(lambda: client.get("/api/portfolio/revision").json()["data"]["control"]["state"] == "stopped")
            assert child.poll() is None
            (futures / "release").touch()
            wait_for(lambda: (intraday / "started").exists())
            assert (futures / "committed").exists() and child.poll() == 0
            assert reader.available_timeframes() == ["1d"]
            (intraday / "release").touch()
            wait_for(lambda: status(updater)["state"] == "successful")
            result = client.get("/api/portfolio/settings").json()["data"]["market_updater"]
            assert result["last_successful_update"] == clock.at.isoformat()
            assert (intraday / "committed").exists()
            assert app.state.jobs.child is None
    assert child.poll() is not None and not app.state.jobs.thread.is_alive()
    assert not (futures / "..test-dataset.lock").exists()
    if interrupt:
        assert not (intraday / "started").exists()
        app = app_for(tmp_path, clock, dip_root=tmp_path / "intraday")
        with TestClient(app):
            recovered = MarketUpdater(app.state.simulation, True)
            recovered.recover()
            assert status(recovered)["state"] == "failed"
            assert "shutdown" in status(recovered)["last_error"]
            monkeypatch.setattr(recovered, "download", successful)
            assert recovered.run_due(app.state.jobs)
            assert not recovered.run_due(app.state.jobs)


@pytest.mark.parametrize("market", ["futures", "spot"])
def test_invalid_cli_interval_is_rejected_before_root_creation(tmp_path, market):
    root = tmp_path / market
    script = REPO_ROOT / "data_extract" / f"00_{market}_get_klines.py"
    response = subprocess.run([sys.executable, "-B", str(script), "--intervals", "1d", "invalid",
                               "--data-root", str(root)], stdin=subprocess.DEVNULL,
                              capture_output=True, text=True, timeout=20)
    assert response.returncode == 2 and "invalid choice" in response.stderr
    assert not root.exists()


@pytest.mark.parametrize("command", ["start", "serve"])
def test_launcher_opt_out_is_forwarded(monkeypatch, command):
    import launch

    run = Mock()
    monkeypatch.setattr(launch, command, run)
    monkeypatch.setattr(sys, "argv", ["launch.py", command, "--mode", "real", "--no-auto-update"])
    launch.main()
    assert run.call_args.kwargs["automatic_updates"] is False
    assert run.call_args.args[0] == "real"


def test_updater_wake_preserves_accepted_financial_identities(tmp_path, monkeypatch):
    from test_i10_adapter_acceptance import append
    from test_simulation_i10_integration import daily, positions

    clock = Clock()
    with Harness(tmp_path, clock=clock, omit=("2026-11-26",)) as h:
        h.publish()
        assert h.command("start").status_code == 200
        clock.at = at(day=25, hour=12)
        h.catch_up()
        h.sim.manifests["spikescope"].deactivate()
        clock.at = at(day=27, hour=12)
        h.catch_up()
        row, = positions(h.client)
        assert row["position_state"] == "open"
        with h.sim.store.connection() as c:
            before = {table: c.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
                      for table in ("sim_fill", "sim_fee", "sim_funding")}
        assert before == {"sim_fill": 1, "sim_fee": 1, "sim_funding": 1}
        clock.at += timedelta(minutes=2)  # respect the existing source retry schedule
        updater = MarketUpdater(h.sim, True)
        updater.recover()

        def committed_download(target, coordinator):
            if target["market"] == "futures" and Path(target["data_root"]) == tmp_path / "perpetual":
                append(tmp_path / "perpetual", "1d", "TESTUSDT", list(daily("2026-11-26", [16])))
            return successful()

        monkeypatch.setattr(updater, "download", committed_download)
        h.sim.wake.clear()
        assert updater.run_due(h.app.state.jobs)
        assert h.sim.wake.is_set() and h.sim._next_discovery_at is None
        h.catch_up()
        row, = positions(h.client)
        assert row["position_state"] == "closed" and row["net_realized_pnl_usdt"] == "59.74"
        assert not updater.run_due(h.app.state.jobs)  # same slot cannot run twice
        h.sim.wake.set()
        h.catch_up()
        with h.sim.store.connection() as c:
            assert {table: c.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
                    for table in before} == {"sim_fill": 2, "sim_fee": 2, "sim_funding": 2}


def test_managed_simulation_only_reads_prices_after_acquisition(tmp_path, monkeypatch):
    from test_i10_adapter_acceptance import append
    from test_simulation_i10_integration import daily, positions

    clock = Clock()
    with Harness(tmp_path, clock=clock, omit=("2026-11-26",)) as h:
        updater = MarketUpdater(h.sim, True)
        h.sim.updater = updater
        updater.recover()
        scan = Mock(wraps=h.sim._price_queries)
        monkeypatch.setattr(h.sim, "_price_queries", scan)
        h.publish()
        assert h.command("start").status_code == 200

        def attempts():
            with h.sim.store.connection() as c:
                return c.execute("SELECT COUNT(*) FROM sim_attempt").fetchone()[0]

        def download(target, coordinator):
            if Path(target["data_root"]) == tmp_path / "five-minute":
                # Partial acquisition must not be reported as a full success;
                # validated daily data can still be consumed after all targets finish.
                return {"state": "failed", "error": "fixture unavailable"}
            return successful()

        monkeypatch.setattr(updater, "download", download)
        clock.at = at(day=25, hour=12)
        h.catch_up()
        assert attempts() == 0  # no acquisition has finished
        assert scan.call_count == 0
        assert updater.run_due(h.app.state.jobs)
        assert status(updater)["state"] == "partial"
        h.catch_up()
        row, = positions(h.client)
        assert row["position_state"] == "open"
        h.sim.manifests["spikescope"].deactivate()
        h.catch_up()
        h.catch_up()  # drain any committed configuration wake
        after_first = attempts()
        scans_after_first = scan.call_count
        clock.at += timedelta(hours=6)
        h.catch_up()
        clock.at = at(day=26, minute=5)
        h.catch_up()
        assert attempts() == after_first  # no timed mark or pre-update day discovery
        assert scan.call_count == scans_after_first

        clock.at = at(day=26)
        assert updater.run_due(h.app.state.jobs)
        h.catch_up()
        assert attempts() > after_first  # refresh the open position's mark
        after_mark = attempts()
        clock.at = at(day=27, minute=5)
        h.catch_up()
        assert attempts() == after_mark  # the exit day ended, but data isn't updated
        clock.at = at(day=27)
        assert updater.run_due(h.app.state.jobs)
        h.catch_up()
        after_missing = attempts()
        assert after_missing > after_mark
        row, = positions(h.client)
        assert row["position_state"] == "open"
        with h.sim.store.connection() as c:
            assert c.execute("SELECT COUNT(*) FROM sim_work WHERE state='waiting_source'").fetchone()[0] > 0

        clock.at += timedelta(hours=12)
        h.catch_up()
        clock.at = at(day=28, minute=5)
        h.catch_up()
        assert attempts() == after_missing

        def repaired_download(target, coordinator):
            if target["market"] == "futures" and Path(target["data_root"]) == tmp_path / "perpetual":
                append(tmp_path / "perpetual", "1d", "TESTUSDT", list(daily("2026-11-26", [16])))
            return successful()

        monkeypatch.setattr(updater, "download", repaired_download)
        clock.at = at(day=28)
        assert updater.run_due(h.app.state.jobs)
        h.catch_up()
        row, = positions(h.client)
        assert row["position_state"] == "closed"
        assert row["net_realized_pnl_usdt"] == "59.74"
        assert attempts() > after_missing
        after_exit = attempts()
        clock.at += timedelta(hours=4)
        h.catch_up()
        assert attempts() == after_exit


def test_managed_simulation_retries_calculation_failure_without_new_prices(tmp_path, monkeypatch):
    clock = Clock()
    with Harness(tmp_path, clock=clock) as h:
        updater = MarketUpdater(h.sim, True)
        h.sim.updater = updater
        updater.recover()
        monkeypatch.setattr(updater, "download", successful)
        h.publish()
        assert h.command("start").status_code == 200
        clock.at = at(day=25, hour=12)
        assert updater.run_due(h.app.state.jobs)
        h.sim.cycle()
        attempt = h.sim.pending()
        assert attempt is not None
        h.sim.failure(attempt["id"], "fixture calculation failure")
        h.sim.cycle()
        assert h.sim.pending() is None

        clock.at += timedelta(seconds=4)
        h.sim.cycle()
        assert h.sim.pending() is None
        clock.at += timedelta(seconds=1)
        h.sim.cycle()
        retry = h.sim.pending()
        assert retry is not None and retry["id"] != attempt["id"]
        assert not updater.run_due(h.app.state.jobs)
