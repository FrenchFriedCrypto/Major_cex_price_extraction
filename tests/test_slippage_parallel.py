"""Integration checks for the Windows-compatible spawn and private pipe paths."""

import asyncio
import json
import os
import sqlite3
import time
from collections import Counter
from contextlib import asynccontextmanager, closing
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import patch

import aiohttp
import pytest

from slippage import collect_slippage as cli
from slippage import collection, parallel
from slippage.collection import PublicClient, WebSocketFailure, group_symbols, utc_ms
from slippage.model import MarketRules


CLOCK_OFFSET_MS = 2500


@asynccontextmanager
async def replay_socket(self, url):
    streams = url.split("?streams=")[1].split("/")

    async def messages():
        for stream in streams:
            symbol = stream.split("@", 1)[0].upper()
            event = {
                "e": "depthUpdate", "s": symbol, "E": utc_ms() + CLOCK_OFFSET_MS,
                "U": 100, "u": 100, "pu": 99, "b": [], "a": [],
            }
            yield SimpleNamespace(
                type=aiohttp.WSMsgType.TEXT,
                data=json.dumps({"stream": stream, "data": event}),
            )
        await asyncio.Event().wait()

    yield messages()


def replay_worker(connection, settings):
    # The child is freshly spawned. Install its own fixture for the wire data.
    with patch.object(collection.Collector, "_open_socket", replay_socket):
        parallel.worker_entry(connection, settings)


def stopped_worker(connection, settings):
    connection.close()


def market_rules(symbols):
    return [
        MarketRules(symbol, symbol[:-4], "USDT", Decimal(1), Decimal(1), Decimal(100), Decimal(1))
        for symbol in symbols
    ]


def test_full_universe_assigns_eleven_sockets():
    args = cli.parse_args(["--symbols", "BTCUSDT"])
    assert args.workers == 3
    groups = group_symbols([f"X{i}USDT" for i in range(776)], args.symbols_per_connection)
    assert [len(groups[index::args.workers]) for index in range(args.workers)] == [4, 4, 3]
    assert cli.parse_args(["--symbols", "BTCUSDT", "--workers", "1"]).workers == 1


@pytest.mark.parametrize("optimax", [True, False])
def test_three_spawned_workers_share_rest_and_one_sqlite_writer(tmp_path, optimax):
    symbols = [f"X{i:02}USDT" for i in range(22)]
    groups = [tuple(symbols[i:i + 2]) for i in range(0, len(symbols), 2)]
    markets = market_rules(symbols)
    database = tmp_path / "parallel.sqlite3"
    args = cli.parse_args([
        "--symbols", *symbols, "--quantities", "1", "--db", str(database),
        "--depth", "5", "--samples", "2", "--interval", "0.02",
        "--optimax" if optimax else "--no-optimax",
    ])
    owner = os.getpid()
    requests = []
    writers = []
    worker_pids = []
    original_write = cli.MetricsStore._write

    class TrackedCollector(parallel.ParallelCollector):
        def start(self):
            super().start()
            assert [len(worker.symbols) for worker in self.workers] == [8, 8, 6]
            worker_pids.extend(worker.process.pid for worker in self.workers)

    async def exchange_info(self):
        now = time.monotonic()
        self.clock.synchronize(utc_ms() + CLOCK_OFFSET_MS, now, now)
        return {}

    @asynccontextmanager
    async def get(session, url, *, params, timeout):
        assert os.getpid() == owner
        assert url.endswith("/fapi/v1/depth")
        requests.append((params["symbol"], time.monotonic()))
        limited = len(requests) == 1

        async def chunks(size):
            yield b'{"lastUpdateId":100,"bids":[["99","2"]],"asks":[["101","2"]]}'

        yield SimpleNamespace(
            status=429 if limited else 200,
            headers={"Retry-After": "0.12"} if limited else {},
            content=SimpleNamespace(iter_chunked=chunks),
        )

    def write(store, rows):
        writers.append(os.getpid())
        original_write(store, rows)

    with (
        patch.object(parallel, "worker_entry", replay_worker),
        patch.object(collection, "CONNECTION_SPACING", 0),
        patch.object(cli, "group_symbols", return_value=groups),
        patch.object(cli, "ParallelCollector", TrackedCollector),
        patch.object(cli, "resolve_markets", return_value=markets),
        patch.object(PublicClient, "exchange_info", exchange_info),
        patch.object(aiohttp.ClientSession, "get", get),
        patch.object(cli.MetricsStore, "_write", write),
        patch.object(cli, "send_discord_alert") as discord,
    ):
        assert asyncio.run(asyncio.wait_for(cli.run(args), timeout=25)) == 0
        discord.assert_not_awaited()

    assert len(set(worker_pids)) == 3 and owner not in worker_pids
    assert writers and set(writers) == {owner}
    assert requests[0][0] == requests[1][0]
    assert requests[1][1] - requests[0][1] >= 0.12
    assert Counter(symbol for symbol, _ in requests[1:]) == Counter(symbols)
    with closing(sqlite3.connect(database)) as db:
        assert db.execute("SELECT count(*) FROM cycles").fetchone() == (2,)
        assert db.execute(
            "SELECT count(DISTINCT symbol), count(*), sum(outcome=0) FROM samples "
            "JOIN points ON samples.id=points.sample GROUP BY samples.cycle"
        ).fetchall() == [(22, 44, 44), (22, 44, 44)]
        assert db.execute("SELECT count(*) FROM point_details").fetchone() == (
            0 if optimax else 88,
        )
        assert db.execute("PRAGMA integrity_check").fetchone() == ("ok",)


def test_worker_loss_interrupts_wait_and_reaps_all_processes():
    async def exercise():
        symbols = ["XUSDT", "YUSDT"]
        args = cli.parse_args(["--symbols", *symbols])
        client = PublicClient(SimpleNamespace())
        collector = parallel.ParallelCollector(
            client, market_rules(symbols), [(symbol,) for symbol in symbols], args
        )
        try:
            collector.start()
            with pytest.raises(WebSocketFailure, match="worker_pipe_closed"):
                await collector.wait_interval(120)
        finally:
            await collector.close()
        assert all(worker.process._closed for worker in collector.workers)

    with patch.object(parallel, "worker_entry", stopped_worker):
        asyncio.run(asyncio.wait_for(exercise(), timeout=15))
