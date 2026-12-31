"""Test-owned application, real completed Futures candles and immutable publication."""

from contextlib import contextmanager
import socket
import threading
import time
import httpx
import uvicorn
from datetime import datetime, timedelta, timezone
import hashlib
from pathlib import Path
from uuid import uuid4

import pandas as pd
from starlette.testclient import TestClient

import lib_candle
from engine.app import create_app
from engine.output_contracts import (
    SPIKESCOPE_METHODOLOGY_VERSION,
    SpikeScopeParameterIdentity,
    PublishedShortlist,
    ResearchArtifactProvenance,
)


class Clock:
    def __init__(self):
        self.at = datetime(2026, 11, 23, 12, 30, tzinfo=timezone.utc)

    def __call__(self):
        return self.at


def candles(root, *, symbol="TESTUSDT", omit=(), closes=None, first=None):
    first = first or datetime(2026, 11, 18)
    prices = closes or [9, 9, 9, 9, 9, 8, 10, 14, 16]
    volumes = [100, 100, 100, 100, 50, 100, 25, 100, 10]
    rows = []
    for index, (price, volume) in enumerate(zip(prices, volumes)):
        opened = first + timedelta(days=index)
        if opened.date().isoformat() in omit:
            continue
        rows.append(
            (
                opened,
                price,
                price + 1,
                price - 1,
                price,
                volume,
                opened + timedelta(days=1, seconds=-1),
            )
        )
    connection = lib_candle.initialize_database("1d", data_dir=root)
    try:
        lib_candle.append_candles(
            "1d",
            symbol,
            pd.DataFrame(rows, columns=lib_candle.RAW_COLUMNS),
            data_dir=root,
            connection=connection,
        )
        lib_candle.set_migration_complete(connection, True)
    finally:
        connection.close()


def isolated_app(root, clock, *, start_jobs=False, runtime_root=None, mode="real", spike_root=None, research_path=None):
    missing = root / "absent-research.duckdb"
    options = {
        name: missing
        for name in (
            "research_path",
            "low_volatility_research_path",
            "dip_research_path",
            "intraday_spike_research_path",
            "intraday_combined_research_path",
            "crash_twap_research_path",
            "combined_twap_research_path",
            "combined_twap_long_short_research_path",
        )
    }
    if research_path is not None:
        options["research_path"] = research_path
    from engine.research_studies import STUDIES
    options["standalone_research_paths"] = dict.fromkeys(STUDIES, missing)
    options.update(
        candle_data_path=spike_root or root / "perpetual",
        low_volatility_candle_data_path=root / "perpetual",
        dip_candle_data_path=root / "five-minute",
        crash_twap_candle_data_path=root / "perpetual",
    )
    return create_app(
        mode, root=runtime_root or root / "runtime", clock=clock, start_jobs=start_jobs, **options
    )


class Harness:
    def __init__(self, root, *, clock=None, start_jobs=False, omit=(), candle_first=None, mode="real"):
        self.root = Path(root)
        self.clock = clock or Clock()
        self.omit = omit
        self.candle_first = candle_first
        self.app = isolated_app(self.root, self.clock, start_jobs=start_jobs, mode=mode)
        self.client = TestClient(self.app, base_url="http://127.0.0.1")

    def __enter__(self):
        self.client.__enter__()
        assert self.client.get("/portfolio").status_code == 200
        return self

    def __exit__(self, *args):
        self.client.__exit__(*args)

    @property
    def sim(self):
        return self.app.state.simulation

    def publish(self, parameters=None):
        root = self.root / "perpetual"
        if not lib_candle.db_path_for_interval("1d", data_dir=root).exists():
            candles(root, omit=self.omit, first=self.candle_first)
        parameters = parameters or [
            SpikeScopeParameterIdentity(
                symbol="TESTUSDT",
                window_days=2,
                target_return_pct=20.0,
                forward_days=2,
            )
        ]
        artifact = self.root / "research-evidence" / "small-research-evidence.duckdb"
        artifact.parent.mkdir(exist_ok=True)
        if not artifact.exists():
            import duckdb

            con = duckdb.connect(str(artifact))
            con.execute("CREATE TABLE evidence(label VARCHAR)")
            con.close()
        sha = hashlib.sha256(artifact.read_bytes()).hexdigest()
        manifest = PublishedShortlist.publish(
            app_id="spikescope",
            methodology_version=SPIKESCOPE_METHODOLOGY_VERSION,
            created_at=self.clock(),
            source_artifact=ResearchArtifactProvenance(
                artifact_path=str(artifact),
                artifact_sha256=sha,
                artifact_schema_version=1,
                generated_at=self.clock(),
            ),
            parameters=parameters,
        )
        manifests = self.sim.manifests["spikescope"]
        manifests.archive_artifact(artifact, sha)
        return manifests.publish(manifest)

    def command(self, name, *, key=None, expected=None, target="current"):
        control = self.client.get("/api/portfolio/revision").json()["data"]["control"]
        return self.client.post(
            "/api/portfolio/control",
            json={
                "command": name,
                "portfolio_id": control["portfolio_id"]
                if target == "current"
                else target,
                "expected_control_revision": control["control_revision"]
                if expected is None
                else expected,
                "control_request_key": key or uuid4().hex,
            },
            headers={"Origin": "http://127.0.0.1", "X-CSRF-Token": self.app.state.csrf},
        )

    def step(self):
        self.sim.cycle()
        pending = self.sim.pending()
        if pending:
            self.app.state.jobs.domain = "simulation"
            try:
                self.sim.execute(pending, self.app.state.jobs)
            finally:
                self.app.state.jobs.domain = None
            return True
        return False

    def catch_up(self, limit=40):
        for _ in range(limit):
            if not self.step():
                return
        raise AssertionError(
            "Fixture work did not become idle within its bounded catch-up"
        )


@contextmanager
def owned_loopback(app):
    with socket.socket() as sock:
        sock.bind(('127.0.0.1', 0))
        sock.listen(128)
        port = sock.getsockname()[1]
        server = uvicorn.Server(uvicorn.Config(app, access_log=False, log_level='error', log_config=None))
        worker = threading.Thread(target=lambda: server.run(sockets=[sock]), name='owned-fixture-http')
        worker.start()
        try:
            deadline = time.monotonic() + 10
            while not server.started and worker.is_alive() and time.monotonic() < deadline:
                time.sleep(.02)
            assert server.started
            with httpx.Client(base_url=f'http://127.0.0.1:{port}', timeout=15) as client:
                yield client
        finally:
            server.should_exit = True
            worker.join(15)
            assert not worker.is_alive()


