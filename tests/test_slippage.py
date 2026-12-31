"""Offline checks of both slippage collection modes and the SQLite read contract."""

import asyncio
import json
import logging
import sqlite3
import time
from contextlib import closing
from dataclasses import replace
from decimal import ROUND_UP, localcontext
from decimal import Decimal as D
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import aiohttp
import pytest

from slippage import collect_slippage as cli
from slippage.book import LocalBook
from slippage.calculation import (
    DECIMAL_FIELDS,
    FIELDS,
    INTEGER_FIELDS,
    OPTIMAX_FIELDS,
    measure,
)
from slippage.collection import Collector, ExchangeClock, WebSocketFailure, utc_ms
from slippage.dashboard import DashboardData, DashboardError, parse_filters
from slippage.model import BookView, MarketRules, Size, Unavailable, UnavailableMarket
from slippage.precision import CALCULATION_PRECISION, round_measurement
from slippage.schema import APPLICATION_ID, SCHEMA_VERSION, decimal_sql, pack_decimal
from slippage.storage import MetricsStore

T = 1_770_000_000_000
MARKET = MarketRules("XUSDT", "X", "USDT", D(".1"), D(".1"), D(50), D(1))
BOOK = BookView(
    ((D(99), D(2)), (D(98), D(3))),
    ((D(101), D(1)), (D(103), D(3))),
    123456789,
    T - 15,
    T - 5,
    1.0,
    "websocket",
)


@pytest.fixture(autouse=True)
def disable_live_webhook(monkeypatch):
    monkeypatch.setattr(cli, "DISCORD_WEBHOOK_URL", "")


def observation(
    value="1", side="buy", *, cycle="cycle", book=BOOK, market=MARKET, optimax=False
):
    return measure(
        market,
        Size("base_quantity", D(value)),
        side,
        book,
        cycle_id=cycle,
        cycle_started_ms=T,
        sample_ms=T,
        now_monotonic=1.005,
        max_age=3,
        fee_bps=D("2.50"),
        optimax=optimax,
    )


def test_default_csv_selects_active_usdt_symbols(tmp_path, monkeypatch):
    path = tmp_path / "binance_symbols.csv"
    path.write_text(
        "symbol,status\nBTCUSDT,active\nbtcusdt,ACTIVE\n"
        "ETHUSDC,active\nOLDUSDT,delisted\nMDTUSDT,reactivated\n"
        "哈基米USDT,active\nBTCUSDT_270326,active\n",
        encoding="utf-8-sig",
    )
    monkeypatch.setattr(cli, "DEFAULT_SYMBOLS_CSV", path)
    args = cli.parse_args([])
    assert args.symbols == ["BTCUSDT", "MDTUSDT", "哈基米USDT"]
    assert args.symbols_from_file
    assert all(
        isinstance(market, UnavailableMarket)
        for market in cli.resolve_markets({"symbols": []}, args)
    )


def test_explicit_symbols_and_batch_override_replace_csv(tmp_path, monkeypatch):
    monkeypatch.setattr(cli, "DEFAULT_SYMBOLS_CSV", tmp_path / "missing.csv")
    args = cli.parse_args(["--symbols", "哈基米USDT"])
    assert args.symbols == ["哈基米USDT"]
    assert not args.symbols_from_file
    batches = tmp_path / "batches.db"
    with closing(sqlite3.connect(batches)) as db:
        db.execute("CREATE TABLE batch_top_symbols(symbol TEXT)")
        db.execute("INSERT INTO batch_top_symbols VALUES (' ethusdt ')")
        db.commit()
    assert cli.parse_args(["--batches-db", str(batches)]).symbols == ["ETHUSDT"]


def test_flags(monkeypatch):
    args = ["--symbols", "XUSDT"]
    assert cli.parse_args(args).optimax
    assert not cli.parse_args([*args, "--no-optimax"]).optimax
    monkeypatch.setattr(cli, "OPTIMAX", False)
    assert not cli.parse_args(args).optimax
    assert cli.parse_args([*args, "--optimax"]).optimax


def test_exchange_clock_corrects_pc_drift_and_survives_clock_changes():
    client = cli.PublicClient(MagicMock())
    client.get = AsyncMock(
        side_effect=[
            ({}, 0.0, 0.8),
            ({"serverTime": T - 400}, 0.1, 0.9),
            ({"serverTime": T + 50}, 1.0, 1.1),
            (
                {
                    "E": T + 160,
                    "lastUpdateId": 42,
                    "bids": [["99", "1"]],
                    "asks": [["101", "1"]],
                },
                1.11,
                1.2,
            ),
        ]
    )
    with patch("slippage.collection.utc_ms", return_value=T + 100 - 1142):
        asyncio.run(client.exchange_info())
    assert [call.args[0] for call in client.get.await_args_list] == [
        "/fapi/v1/exchangeInfo",
        "/fapi/v1/time",
        "/fapi/v1/time",
    ]
    # Time now comes from the server reference even if Windows adjusts its clock.
    with patch("slippage.collection.utc_ms", return_value=T + 90_000):
        view = asyncio.run(client.snapshot(MARKET.symbol, 10, "rest"))
        assert view.receipt_ms == T + 200
        now = client.clock.now_ms(1.25)
        assert now == T + 250
        assert view.validate(now, 1.25, 3) == 90
    with pytest.raises(Unavailable, match="clock_skew"):
        replace(view, event_ms=now + 1001).validate(now, 1.25, 3)
    with pytest.raises(Unavailable, match="clock_skew"):
        view.validate(now, 1.0, 3)
    with pytest.raises(Unavailable, match="stale_book"):
        view.validate(client.clock.now_ms(5.0), 5.0, 3)


def test_clock_refresh_rejects_bad_samples_without_reversing_time():
    clock = ExchangeClock()
    clock.synchronize(T + 50, 1.0, 1.1)
    assert clock.now_ms(601.1) == T + 600_100
    clock.synchronize(T + 600_045, 601.0, 601.1)
    assert clock.now_ms(601.1) == T + 600_100
    with pytest.raises(Unavailable, match="invalid_server_time"):
        clock.synchronize(123, 602.0, 602.1)
    with pytest.raises(Unavailable, match="round_trip_too_long"):
        clock.synchronize(T + 600_999, 602.0, 604.0)
    assert clock.now_ms(605.0) == T + 603_995


def test_clock_refresh_failure_warns_once_and_keeps_last_reference(tmp_path):
    args = cli.parse_args(
        [
            "--mode", "rest",
            "--symbols", MARKET.symbol,
            "--samples", "2",
            "--interval", "0.01",
            "--quantities", "1",
            "--db", str(tmp_path / "clock.sqlite3"),
        ]
    )
    mono = time.monotonic()
    book = replace(BOOK, source="rest", receipt_monotonic=mono)
    with (
        patch.object(cli, "CLOCK_SYNC_INTERVAL", 0),
        patch.object(cli, "resolve_markets", return_value=[MARKET]),
        patch.object(
            cli.PublicClient, "get",
            side_effect=[
                ({}, mono, mono),
                ({"serverTime": T}, mono, mono),
                Unavailable("rest_http_503"),
                Unavailable("rest_cooldown"),
            ],
        ),
        patch.object(cli.PublicClient, "snapshot", return_value=book),
        patch.object(cli, "send_discord_alert") as alert,
    ):
        assert asyncio.run(cli.run(args)) == 0
        alert.assert_awaited_once()
        assert "Clock refresh failed (rest_http_503)" in alert.await_args.args[0]
    with closing(sqlite3.connect(args.db)) as db:
        assert db.execute(
            "SELECT count(*) FROM measurements WHERE status='ok' "
            "AND sample_time_ms BETWEEN ? AND ?", (T, T + 3000)
        ).fetchone()[0] == 4


@pytest.mark.parametrize("side", ["buy", "sell"])
@pytest.mark.parametrize(
    "value,status",
    [
        (".01", "invalid_size"),
        ("1.00", "ok"),
        ("3.79", "ok"),
        ("7", "insufficient_depth"),
        ("51", "insufficient_depth"),
    ],
)
def test_optimax_matches_full_calculation(side, value, status):
    full = observation(value, side)
    compact = observation(value, side, optimax=True)
    assert compact == {key: full[key] for key in OPTIMAX_FIELDS}
    assert compact["status"] == status
    if status == "insufficient_depth":
        assert full["partial_slippage_bps"] is not None
        assert compact["slippage_bps"] is None
        assert full["filled_quantity"] + full["unfilled_quantity"] == D(value)


@pytest.mark.parametrize("side", ["buy", "sell"])
@pytest.mark.parametrize("optimax", [False, True])
@pytest.mark.parametrize(
    "size",
    [Size("base_quantity", D("3.09")), Size("reference_notional_usd", D(309))],
)
def test_theoretical_sizes_use_entire_book_above_exchange_caps(side, optimax, size):
    # The midpoint is 100. Both inputs round to 3 units and need two levels.
    rules = replace(MARKET, max_quantity=D(2), max_notional=D(200))
    row = measure(
        rules,
        size,
        side,
        BOOK,
        cycle_id="no-caps",
        cycle_started_ms=T,
        sample_ms=T,
        now_monotonic=1.005,
        max_age=3,
        optimax=optimax,
    )
    assert row["status"] == "ok"
    assert row["slippage_bps"] == observation("3", side)["slippage_bps"]
    if not optimax:
        assert row["effective_quantity"] == row["filled_quantity"] == D(3)
        assert row["levels_consumed"] == 2
        assert row["reason"] is None


def test_missing_maximums_do_not_exclude_a_market_or_disable_minimums():
    info = {
        "symbols": [
            {
                "symbol": "XUSDT",
                "baseAsset": "X",
                "quoteAsset": "USDT",
                "marginAsset": "USDT",
                "contractType": "PERPETUAL",
                "status": "TRADING",
                "orderTypes": ["MARKET"],
                "filters": [
                    {"filterType": "LOT_SIZE", "stepSize": "0.1", "minQty": "0.2"},
                    {"filterType": "NOTIONAL", "minNotional": "50"},
                ],
            }
        ]
    }
    market = MarketRules.from_exchange_info(info, "XUSDT")
    rows = [
        measure(
            market,
            Size("base_quantity", D(value)),
            "buy",
            BOOK,
            cycle_id="minimums",
            cycle_started_ms=T,
            sample_ms=T,
            now_monotonic=1.005,
            max_age=3,
            optimax=False,
        )
        for value in ("0.1", "0.2", "1")
    ]
    assert [(row["status"], row["reason"]) for row in rows] == [
        ("invalid_size", "below_min_quantity"),
        ("invalid_size", "below_min_notional_at_reference"),
        ("ok", None),
    ]


@pytest.mark.parametrize(
    "book", [None, replace(BOOK, event_ms=T - 4000), replace(BOOK, synchronized=False)]
)
def test_unavailable_observation_has_no_metadata(book):
    row = observation(book=book, optimax=True)
    assert row.keys() == set(OPTIMAX_FIELDS)
    assert row["status"] == "unavailable"
    assert row["slippage_bps"] is None


def test_optimax_websocket_repeated_interval(tmp_path):
    path = tmp_path / "samples.sqlite3"
    args = cli.parse_args(
        [
            "--optimax",
            "--symbols",
            MARKET.symbol,
            "--quantities",
            ".01",
            "1.0",
            "1",
            "2",
            "7",
            "--taker-fee-bps",
            "5",
        ]
    )
    client = AsyncMock(clock=ExchangeClock())
    collector = Collector(client, [MARKET.symbol])
    book = LocalBook(BOOK, 10)
    book.apply(
        {
            "e": "depthUpdate",
            "s": MARKET.symbol,
            "E": T,
            "U": BOOK.update_id,
            "pu": BOOK.update_id - 1,
            "u": BOOK.update_id + 1,
            "b": [],
            "a": [["101", "1.5"]],
        },
        MARKET.symbol,
        T,
        1.0,
    )
    collector.states[MARKET.symbol].book = book
    markets = [MARKET, UnavailableMarket("GONEUSDT", "delisted")]

    async def collect():
        store = MetricsStore(path, optimax=True, max_pending=8)
        try:
            # Two distinct cycles may have the same timestamp.
            with (
                patch("slippage.collection.utc_ms", return_value=T),
                patch.object(cli, "time", monotonic=lambda: 1.005),
                patch("slippage.collection.time", monotonic=lambda: 1.005),
            ):
                for _ in range(2):
                    counts = await cli.collect_cycle(collector, markets, args, store)
                    assert counts == {
                        "ok": 4,
                        "invalid_size": 2,
                        "insufficient_depth": 2,
                        "unavailable": 8,
                    }
        finally:
            await store.close()

    asyncio.run(collect())
    client.snapshot.assert_not_awaited()
    with closing(sqlite3.connect(path)) as db:
        for table, expected in {
            "cycles": 2,
            "samples": 4,
            "sizes": 8,
            "points": 32,
            "sample_details": 0,
            "point_details": 0,
        }.items():
            assert db.execute(f"SELECT count(*) FROM {table}").fetchone()[0] == expected
        assert db.execute("PRAGMA foreign_key_check").fetchall() == []
        db.row_factory = sqlite3.Row
        rows = db.execute("SELECT * FROM measurements ORDER BY rowid").fetchall()
        for row in rows:
            assert row["sample_time_ms"] == T
            assert {k for k, v in dict(row).items() if v is not None} <= {
                "schema_version",
                "rowid",
                *OPTIMAX_FIELDS,
            }
            assert (row["slippage_bps"] is None) == (row["status"] != "ok")
        assert [D(r["slippage_bps"]) for r in rows if r["status"] == "ok"] == [
            D(100),
            D(150),
            D(100),
            D(100),
            D(100),
            D(150),
            D(100),
            D(100),
        ]
    dashboard = DashboardData(path)
    data = dashboard.payload(parse_filters("market=X&size=base_quantity:2&side=buy"))
    assert data["summary"]["mean_bps"] == 150
    assert data["summary"]["weighted_bps"] is None
    assert data["scope"]["optimax_rows"] == 2
    assert data["sources"] == data["conversions"] == {}
    assert data["observations"][0].keys() == {"rowid", *OPTIMAX_FIELDS}
    json.dumps(data, allow_nan=False)


def test_rest_notionals_and_repeated_interval(tmp_path):
    path = tmp_path / "run.sqlite3"
    args = cli.parse_args(
        [
            "--optimax",
            "--mode",
            "rest",
            "--symbols",
            MARKET.symbol,
            "--side",
            "sell",
            "--notionals",
            "100.00",
            "300",
            "--samples",
            "2",
            "--interval",
            "0.01",
            "--db",
            str(path),
        ]
    )
    with (
        patch.object(cli.PublicClient, "exchange_info", return_value={}),
        patch.object(cli, "resolve_markets", return_value=[MARKET]),
        patch.object(
            cli.PublicClient, "snapshot", return_value=replace(BOOK, source="rest")
        ),
        patch("slippage.collection.utc_ms", side_effect=[T, T + 1, T + 10, T + 11]),
        patch("slippage.sampling.time", monotonic=lambda: 1.005),
    ):
        assert asyncio.run(cli.run(args)) == 0
    with closing(sqlite3.connect(path)) as db:
        rows = db.execute(
            "SELECT sample_time_ms, side, sizing_mode, size_key, slippage_bps "
            "FROM measurements ORDER BY rowid"
        ).fetchall()
    assert [r[:4] for r in rows] == [
        (t, "sell", "reference_notional_usd", size)
        for t in (T + 1, T + 11)
        for size in ("100", "300")
    ]
    assert [D(r[-1]) for r in rows] == [
        D(100),
        observation("3", "sell")["slippage_bps"],
    ] * 2


@pytest.mark.parametrize("reason", ["websocket_closed", "sequence_gap"])
def test_stream_failure_wakes_interval_without_retry_or_fallback(reason):
    async def exercise():
        fail = asyncio.Event()
        first = {
            "e": "depthUpdate",
            "s": MARKET.symbol,
            "E": utc_ms(),
            "U": BOOK.update_id,
            "u": BOOK.update_id + 1,
            "pu": BOOK.update_id - 1,
            "b": [],
            "a": [],
        }

        async def messages():
            yield SimpleNamespace(type=aiohttp.WSMsgType.TEXT, data=json.dumps(first))
            await fail.wait()
            if reason == "sequence_gap":
                gap = dict(first, U=first["u"] + 5, u=first["u"] + 6, pu=first["u"] + 4)
                yield SimpleNamespace(type=aiohttp.WSMsgType.TEXT, data=json.dumps(gap))
                await asyncio.Event().wait()

        client = MagicMock(clock=ExchangeClock())
        client.session.ws_connect.return_value.__aenter__.return_value = messages()
        client.snapshot = AsyncMock(return_value=BOOK)
        collector = Collector(client, [MARKET.symbol])
        collector.start()
        try:
            await collector.warmup(1)
            assert (await collector.observation(MARKET.symbol))[1] == "websocket"
            fail.set()
            with pytest.raises(WebSocketFailure, match=reason):
                await asyncio.wait_for(collector.wait_interval(3600), timeout=1)
        finally:
            await collector.close()
        client.session.ws_connect.assert_called_once()
        client.snapshot.assert_awaited_once_with(
            MARKET.symbol, 1000, "rest_initialization"
        )
        assert all(task.done() for task in collector.tasks)
        assert collector.states[MARKET.symbol].book is None

    asyncio.run(exercise())


@pytest.mark.parametrize(
    "reason,bids,disconnect",
    [
        ("coverage_exhausted", [["99", "0"], ["98", "0"]], False),
        ("coverage_movement_resync", [["103", "1"]], False),
        (
            "coverage_capacity_resync",
            [["98.1", "1"], ["98.2", "1"], ["98.3", "1"]],
            False,
        ),
        ("coverage_exhausted", [["99", "0"], ["98", "0"]], True),
    ],
)
def test_only_coverage_loss_reconnects_and_replaces_the_book(reason, bids, disconnect):
    async def exercise():
        trigger = asyncio.Event()
        rebuilding = asyncio.Event()
        resume = asyncio.Event()
        old_id = BOOK.update_id
        new_id = old_id + 100

        def delta(update_id, changes):
            event = {
                "e": "depthUpdate",
                "s": MARKET.symbol,
                "E": utc_ms(),
                "U": update_id,
                "u": update_id + 1,
                "pu": update_id,
                "b": changes,
                "a": [],
            }
            return SimpleNamespace(type=aiohttp.WSMsgType.TEXT, data=json.dumps(event))

        async def original():
            yield delta(old_id, [])
            await trigger.wait()
            yield delta(old_id + 1, bids)
            await asyncio.Event().wait()

        async def replacement():
            yield delta(new_id, [["100", "4"]])
            await rebuilding.wait()
            if disconnect:
                await resume.wait()
                return
            await asyncio.Event().wait()

        async def snapshot(symbol, depth, source):
            assert (symbol, depth, source) == (MARKET.symbol, 2, "rest_initialization")
            if not trigger.is_set():
                return BOOK
            rebuilding.set()
            if disconnect:
                await asyncio.Event().wait()
            await resume.wait()
            return replace(BOOK, update_id=new_id, bids=((D(97), D(1)),))

        client = MagicMock(clock=ExchangeClock())
        client.snapshot = AsyncMock(side_effect=snapshot)
        sockets = [MagicMock(), MagicMock()]
        sockets[0].__aenter__.return_value = original()
        sockets[1].__aenter__.return_value = replacement()
        client.session.ws_connect.side_effect = sockets
        collector = Collector(client, [MARKET.symbol], depth=2)
        collector.start()
        try:
            await collector.warmup(1)
            trigger.set()
            await asyncio.wait_for(rebuilding.wait(), timeout=1)
            sockets[0].__aexit__.assert_awaited_once()
            assert collector.coverage_events == {MARKET.symbol: reason}
            assert await collector.observation(MARKET.symbol) == (
                None,
                "websocket",
                "coverage_rebuilding",
            )
            resume.set()
            if disconnect:
                with pytest.raises(WebSocketFailure, match="websocket_closed"):
                    await asyncio.wait_for(collector.wait_interval(3600), timeout=1)
            else:
                await collector.warmup(1)
                view, source, error = await collector.observation(MARKET.symbol)
                assert source == "websocket" and error is None
                assert view.update_id == new_id + 1
                assert view.bids == ((D(100), D(4)), (D(97), D(1)))
        finally:
            await collector.close()
        assert client.session.ws_connect.call_count == 2
        assert client.snapshot.await_count == 2
        sockets[1].__aexit__.assert_awaited_once()

    with patch("slippage.collection.CONNECTION_SPACING", 0):
        asyncio.run(exercise())


@pytest.mark.parametrize("case", ["quiet", "delayed", "heartbeat_failed"])
def test_socket_observation_uses_fresh_updates_and_detects_heartbeat_failure(case):
    async def exercise():
        resume = asyncio.Event()

        async def messages():
            event = {
                "e": "depthUpdate",
                "s": MARKET.symbol,
                "E": utc_ms() - (60_000 if case == "delayed" else 0),
                "U": BOOK.update_id,
                "u": BOOK.update_id + 1,
                "pu": BOOK.update_id - 1,
                "b": [],
                "a": [],
            }
            yield SimpleNamespace(type=aiohttp.WSMsgType.TEXT, data=json.dumps(event))
            await resume.wait()
            if case == "heartbeat_failed":
                yield SimpleNamespace(
                    type=aiohttp.WSMsgType.ERROR, data=asyncio.TimeoutError()
                )
            else:
                event.update(
                    E=utc_ms(), U=event["u"] + 1, u=event["u"] + 1, pu=event["u"]
                )
                yield SimpleNamespace(
                    type=aiohttp.WSMsgType.TEXT, data=json.dumps(event)
                )
            await asyncio.Event().wait()

        client = MagicMock(clock=ExchangeClock())
        client.session.ws_connect.return_value.__aenter__.return_value = messages()
        client.snapshot = AsyncMock(return_value=BOOK)
        collector = Collector(client, [MARKET.symbol], stream_timeout=0.1, max_age=0.1)
        collector.start()
        try:
            await collector.warmup(1)
            assert client.session.ws_connect.call_args.kwargs["heartbeat"] == 40
            # No depth changes for longer than the initial synchronization timeout.
            await collector.wait_interval(0.12)
            if case == "delayed":
                assert await collector.observation(MARKET.symbol, fresh_until=0) == (
                    None, "websocket", "stale_book"
                )
            observation = asyncio.create_task(collector.observation(MARKET.symbol))
            await asyncio.sleep(0)
            assert not observation.done()
            resume.set()
            if case == "heartbeat_failed":
                with pytest.raises(
                    WebSocketFailure, match="websocket_heartbeat_timeout"
                ):
                    await observation
            else:
                view, source, reason = await observation
                assert view.update_id == BOOK.update_id + 2
                assert source == "websocket" and reason is None
            client.session.ws_connect.assert_called_once()
            client.snapshot.assert_awaited_once()
        finally:
            await collector.close()

    asyncio.run(exercise())


def test_missing_book_and_warmup_timeout_are_fatal():
    client = AsyncMock(clock=ExchangeClock())
    collector = Collector(client, [MARKET.symbol])
    with pytest.raises(WebSocketFailure, match="synchronization_timeout"):
        asyncio.run(collector.warmup(0.001))
    with pytest.raises(WebSocketFailure, match=MARKET.symbol):
        asyncio.run(collector.observation(MARKET.symbol))
    client.snapshot.assert_not_awaited()


def test_disconnect_cancels_initial_snapshot():
    async def exercise():
        started = asyncio.Event()
        cancelled = asyncio.Event()

        async def snapshot(*args):
            started.set()
            try:
                await asyncio.Event().wait()
            finally:
                cancelled.set()

        async def messages():
            yield SimpleNamespace(type=aiohttp.WSMsgType.TEXT, data="{}")
            await started.wait()

        client = MagicMock(clock=ExchangeClock())
        client.session.ws_connect.return_value.__aenter__.return_value = messages()
        client.snapshot = AsyncMock(side_effect=snapshot)
        collector = Collector(client, [MARKET.symbol])
        collector.start()
        try:
            with pytest.raises(WebSocketFailure, match="websocket_closed"):
                await collector.warmup(1)
            assert cancelled.is_set()
            client.session.ws_connect.assert_called_once()
            client.snapshot.assert_awaited_once()
        finally:
            await collector.close()

    asyncio.run(exercise())


def test_websocket_heartbeat_timeout_stops_cli_and_alerts_once(
    tmp_path, monkeypatch, capsys
):
    log = tmp_path / "logs" / "collect_slippage.log"
    monkeypatch.setattr(cli, "LOG_PATH", log)
    monkeypatch.setattr(cli, "DISCORD_WEBHOOK_URL", "https://example.invalid/secret")
    handlers = list(cli.LOG.handlers)

    async def silent_socket():
        yield SimpleNamespace(type=aiohttp.WSMsgType.ERROR, data=asyncio.TimeoutError())

    with (
        patch.object(cli.PublicClient, "exchange_info", return_value={}),
        patch.object(cli.PublicClient, "snapshot") as snapshot,
        patch.object(cli, "resolve_markets", return_value=[MARKET]),
        patch.object(aiohttp.ClientSession, "ws_connect") as connect,
        patch.object(cli, "send_discord_alert") as alert,
    ):
        connect.return_value.__aenter__.return_value = silent_socket()
        assert (
            cli.main(
                [
                    "--symbols",
                    MARKET.symbol,
                    "--timeout",
                    "0.01",
                    "--warmup",
                    "1",
                    "--db",
                    str(tmp_path / "timeout.sqlite3"),
                ]
            )
            == 1
        )
        connect.assert_called_once()
        snapshot.assert_not_awaited()
        alert.assert_awaited_once()
        assert MARKET.symbol in alert.await_args.args[0]
        assert "websocket_heartbeat_timeout" in alert.await_args.args[0]
    assert cli.LOG.handlers == handlers
    for output in (capsys.readouterr().err, log.read_text(encoding="utf-8")):
        assert "Starting 1 WebSocket" in output
        assert "Discord=enabled" in output
        assert "secret" not in output
        assert f"WebSocket {MARKET.symbol} failed (websocket_heartbeat_timeout)" in output
        assert "exit code 1" in output


def test_cli_retains_failure_when_file_logging_is_unavailable(
    tmp_path, monkeypatch, capsys
):
    blocked = tmp_path / "blocked"
    blocked.write_text("preserve")
    monkeypatch.setattr(cli, "LOG_PATH", blocked / "collect_slippage.log")
    with (
        patch.object(logging.getLogger(), "level", logging.CRITICAL),
        patch.object(
            cli.PublicClient, "exchange_info", side_effect=Unavailable("rest_http_503")
        ),
    ):
        assert cli.main(["--symbols", MARKET.symbol, "--db", str(tmp_path / "db")]) == 1
    output = capsys.readouterr().err
    assert "Console logging only" in output
    assert "rest_http_503" in output
    assert blocked.read_text() == "preserve"


@pytest.mark.parametrize("flag", ["--optimax", "--no-optimax"])
@pytest.mark.parametrize("reason", ["quiet_market", "coverage_rebuilding", "stale_book"])
def test_quiet_books_are_sampled_and_delayed_or_rebuilding_books_are_unavailable(
    tmp_path, flag, reason
):
    path = tmp_path / "quiet.sqlite3"
    other = replace(MARKET, symbol="YUSDT")
    warmup = Collector.warmup

    async def after_warmup(self, seconds):
        await warmup(self, seconds)
        if reason == "coverage_rebuilding":
            state = self.states[MARKET.symbol]
            state.book, state.reason = None, reason
            self.coverage_events[MARKET.symbol] = "coverage_exhausted"

    async def connection(self, symbol):
        age = 60 if symbol == MARKET.symbol and reason == "quiet_market" else 0
        received = utc_ms() - age * 1000
        delay = 60_000 if symbol == MARKET.symbol and reason == "stale_book" else 10
        book = replace(
            BOOK,
            receipt_monotonic=time.monotonic() - age,
            receipt_ms=received,
            event_ms=received - delay,
        )
        self.states[symbol].book = SimpleNamespace(view=lambda: book)
        await asyncio.Event().wait()

    args = cli.parse_args(
        [
            flag,
            "--db",
            str(path),
            "--symbols",
            MARKET.symbol,
            other.symbol,
            "--quantities",
            "1",
            "--interval",
            "0.01",
            "--samples",
            "2",
        ]
    )
    with (
        patch.object(cli.PublicClient, "exchange_info", return_value={}),
        patch.object(cli.PublicClient, "snapshot") as snapshot,
        patch.object(cli, "resolve_markets", return_value=[MARKET, other]),
        patch(
            "slippage.collection.group_symbols",
            return_value=[(MARKET.symbol,), (other.symbol,)],
        ),
        patch.object(Collector, "_connection", connection),
        patch.object(Collector, "warmup", after_warmup),
        patch.object(cli, "send_discord_alert") as alert,
    ):
        exit_code = 0 if reason == "quiet_market" else 2
        assert asyncio.run(asyncio.wait_for(cli.run(args), timeout=2)) == exit_code
        snapshot.assert_not_awaited()
        if reason != "quiet_market":
            alert.assert_awaited_once()
            assert "1 active market missing data" in alert.await_args.args[0]
            heading = "Coverage exhausted" if reason == "coverage_rebuilding" else "Stale book"
            assert f"{heading}\n{MARKET.symbol}" in alert.await_args.args[0]
        else:
            alert.assert_not_awaited()

    with closing(sqlite3.connect(path)) as db:
        expected = (
            (MARKET.symbol, "unavailable", 4, 0)
            if reason != "quiet_market"
            else (MARKET.symbol, "ok", 4, 4)
        )
        assert db.execute(
            "SELECT symbol, status, count(*), count(slippage_bps) "
            "FROM measurements GROUP BY symbol, status ORDER BY symbol"
        ).fetchall() == [
            expected,
            (other.symbol, "ok", 4, 4),
        ]
        if not args.optimax and reason != "quiet_market":
            assert db.execute(
                "SELECT DISTINCT reason FROM measurements WHERE status='unavailable'"
            ).fetchall() == [(reason,)]
        elif not args.optimax:
            age, update_id = db.execute(
                "SELECT min(book_age_ms), max(book_update_id) FROM measurements "
                "WHERE symbol=?", (MARKET.symbol,)
            ).fetchone()
            assert age >= 60_000
            assert update_id == BOOK.update_id


def test_book_aging_out_between_validation_and_measurement(tmp_path):
    path = tmp_path / "age.sqlite3"
    args = cli.parse_args(["--symbols", MARKET.symbol, "--quantities", "1"])
    collector = AsyncMock(clock=ExchangeClock())
    collector.observation.return_value = (BOOK, "websocket", None)
    store = MetricsStore(path)
    try:
        with (
            patch("slippage.collection.utc_ms", return_value=BOOK.event_ms + 3001),
            patch("slippage.sampling.time", monotonic=lambda: 4.0),
        ):
            counts = asyncio.run(cli.collect_cycle(collector, [MARKET], args, store))
        assert counts == {"ok": 2}
        assert store.connection.execute(
            "SELECT DISTINCT book_age_ms, book_update_id FROM measurements"
        ).fetchall() == [(3001, BOOK.update_id)]
    finally:
        asyncio.run(store.close())


@pytest.mark.parametrize("flag", ["--optimax", "--no-optimax"])
def test_stop_flushes_completed_symbols_before_alert(tmp_path, flag):
    path = tmp_path / "stop.sqlite3"
    other = replace(MARKET, symbol="YUSDT")
    stopped = set()

    async def connection(self, symbol):
        book = replace(
            BOOK,
            receipt_monotonic=time.monotonic(),
            receipt_ms=utc_ms(),
            event_ms=utc_ms() + (0 if symbol == MARKET.symbol else 60_000),
        )
        self.states[symbol].book = SimpleNamespace(view=lambda: book)
        try:
            await asyncio.Event().wait()
        finally:
            stopped.add(symbol)

    async def inspect_alert(message):
        assert "YUSDT" in message and "clock_skew" in message
        assert stopped == {MARKET.symbol, other.symbol}
        with closing(sqlite3.connect(path)) as db:
            assert db.execute("SELECT symbol, status FROM measurements").fetchall() == [
                (MARKET.symbol, "ok"),
                (MARKET.symbol, "ok"),
            ]

    with (
        patch.object(cli.PublicClient, "exchange_info", return_value={}),
        patch.object(cli.PublicClient, "snapshot") as snapshot,
        patch.object(cli, "resolve_markets", return_value=[MARKET, other]),
        patch(
            "slippage.collection.group_symbols",
            return_value=[(MARKET.symbol,), (other.symbol,)],
        ),
        patch.object(Collector, "_connection", connection),
        patch.object(cli, "send_discord_alert", side_effect=inspect_alert) as alert,
    ):
        args = cli.parse_args(
            [
                flag,
                "--db",
                str(path),
                "--symbols",
                MARKET.symbol,
                other.symbol,
                "--quantities",
                "1",
                "--once",
            ]
        )
        with pytest.raises(WebSocketFailure, match="clock_skew"):
            asyncio.run(cli.run(args))
        snapshot.assert_not_awaited()
        alert.assert_awaited_once()


def test_discord_delivery_and_redaction(monkeypatch, caplog):
    url = "https://discord.com/api/webhooks/123/test-token"
    with patch.object(cli.aiohttp, "ClientSession") as session:
        asyncio.run(cli.send_discord_alert("disabled"))
        session.assert_not_called()
        monkeypatch.setattr(cli, "DISCORD_WEBHOOK_URL", url)
        # aiohttp.post returns an async context manager directly.
        post = MagicMock()
        session.return_value.__aenter__.return_value.post = post
        post.return_value.__aenter__.return_value.status = 204
        asyncio.run(cli.send_discord_alert("websocket_timeout"))
        assert session.call_args.kwargs["timeout"].total == 5
        assert post.call_args.args == (url,)
        assert post.call_args.kwargs["allow_redirects"] is False
        payload = post.call_args.kwargs["json"]
        assert "websocket_timeout" in payload["content"]
        assert payload["allowed_mentions"] == {"parse": []}
        lines = [f"TOKEN{i}USDT" for i in range(400)]
        asyncio.run(cli.send_discord_alert("Snapshot pending\n" + "\n".join(lines)))
        preview = post.call_args.kwargs["json"]["content"]
        assert len(preview.encode("utf-16-le")) <= 4000
        assert preview.splitlines()[1:-1] == lines[:len(preview.splitlines()) - 2]
        assert preview.endswith("More details in the collector log.")
        post.return_value.__aenter__.return_value.status = 429
        asyncio.run(cli.send_discord_alert("rate limit"))
        post.side_effect = OSError(url)
        asyncio.run(cli.send_discord_alert("offline"))
        assert "429" in caplog.text and "OSError" in caplog.text
        assert "test-token" not in caplog.text


def test_runtime_error_alert_and_deliberate_stop(tmp_path, monkeypatch):
    log = tmp_path / "collect_slippage.log"
    monkeypatch.setattr(cli, "LOG_PATH", log)
    args = ["--symbols", MARKET.symbol, "--db", str(tmp_path / "startup.sqlite3")]
    with (
        patch.object(cli, "send_discord_alert") as alert,
        patch.object(
            cli.PublicClient, "exchange_info", side_effect=Unavailable("rest_http_503")
        ),
    ):
        assert cli.main(args) == 1
        alert.assert_awaited_once()
        assert "rest_http_503" in alert.await_args.args[0]
        alert.reset_mock()
        with patch.object(cli, "_collect", side_effect=asyncio.CancelledError):
            assert cli.main(args) == 130
            alert.assert_not_awaited()
    assert log.read_text(encoding="utf-8").count("rest_http_503") == 1


def test_rest_issue_alert_once_until_recovered(tmp_path):
    args = cli.parse_args(
        [
            "--mode",
            "rest",
            "--symbols",
            MARKET.symbol,
            "--db",
            str(tmp_path / "rest.db"),
            "--samples",
            "4",
            "--interval",
            "0.001",
        ]
    )
    failed = Unavailable("rest_http_503")
    live = replace(
        BOOK, event_ms=None, receipt_monotonic=time.monotonic(), source="rest"
    )
    with (
        patch.object(cli.PublicClient, "exchange_info", return_value={}),
        patch.object(cli, "resolve_markets", return_value=[MARKET]),
        patch.object(
            cli.PublicClient, "snapshot", side_effect=[failed, failed, live, failed]
        ),
        patch.object(cli, "send_discord_alert") as alert,
    ):
        assert asyncio.run(cli.run(args)) == 2
        assert alert.await_count == 2
        assert "Cycle 1" in alert.await_args_list[0].args[0]
        assert "Cycle 4" in alert.await_args_list[1].args[0]


def test_detailed_round_trip_and_toggle(tmp_path):
    path = tmp_path / "mixed.sqlite3"
    rows = [observation(v, s) for s in ["buy", "sell"] for v in ["1", "3", "7", "51"]]
    store = MetricsStore(path)
    store.add(rows)
    asyncio.run(store.close())
    store = MetricsStore(path, optimax=True)
    compact = observation("2", cycle="next")
    store.add([compact])
    assert store.pending == [{k: compact[k] for k in OPTIMAX_FIELDS}]
    asyncio.run(store.close())
    with closing(sqlite3.connect(path)) as db:
        assert db.execute("PRAGMA user_version").fetchone()[0] == SCHEMA_VERSION
        assert db.execute("SELECT count(*) FROM sample_details").fetchone() == (1,)
        assert db.execute("SELECT count(*) FROM point_details").fetchone() == (8,)
        fetched = db.execute(
            f"SELECT {','.join(FIELDS)} FROM measurements ORDER BY rowid"
        ).fetchall()
        assert fetched[:-1] == [
            tuple(format(r[k], "f") if isinstance(r[k], D) else r[k] for k in FIELDS)
            for r in rows
        ]
    data = DashboardData(path, max_rows=4).payload(parse_filters(""))
    assert data["scope"]["truncated"]
    assert data["scope"]["optimax_rows"] == 1
    assert data["summary"]["metric_count"] == 2
    assert data["sources"] == {"websocket": 3}
    assert data["observations"][0]["cycle_id"] == "next"
    assert data["observations"][1]["best_bid"] == "99"


def test_dashboard_filters_by_batch_membership(tmp_path):
    path = tmp_path / "measurements.sqlite3"
    store = MetricsStore(path, optimax=True)
    store.add([
        observation(side=side, market=replace(MARKET, symbol=symbol))
        for symbol in ("XUSDT", "YUSDT", "ZUSDT", "OTHERUSDT")
        for side in ("buy", "sell")
    ])
    asyncio.run(store.close())

    batches = tmp_path / "batches.db"
    dashboard = DashboardData(path, batches_db=batches, refresh_seconds=0)
    all_rows = dashboard.payload(parse_filters(""))
    assert all_rows["summary"]["observations"] == 8
    assert not all_rows["options"]["batches_available"]
    assert not batches.exists()
    with pytest.raises(DashboardError, match="Cannot read batch windows or symbols"):
        dashboard.payload(parse_filters("universe=batches"))

    with closing(sqlite3.connect(batches)) as db:
        db.executescript("""
            CREATE TABLE date_batches(batch_id, real_start_date, real_end_date);
            INSERT INTO date_batches VALUES
                (1, '2024-01-01', '2024-06-30'),
                (2, '2024-07-01', '2024-12-31'),
                (3, '2025-01-01', '2025-06-30');
            CREATE TABLE batch_top_symbols(batch_id, symbol);
            INSERT INTO batch_top_symbols VALUES
                (1, ' xusdt '), (1, 'YUSDT'), (2, 'YUSDT'), (2, 'ZUSDT');
        """)

    union = dashboard.payload(parse_filters("universe=batches"))
    assert union["summary"]["observations"] == 6
    assert [window["id"] for window in union["options"]["batch_windows"]] == [3, 2, 1]
    assert {row["symbol"] for row in union["markets"]} == {"XUSDT", "YUSDT", "ZUSDT"}
    batch = dashboard.payload(parse_filters("universe=batch:1&side=buy"))
    assert batch["summary"]["observations"] == 2
    assert {row["symbol"] for row in batch["observations"]} == {"XUSDT", "YUSDT"}
    assert all(row["side"] == "buy" for row in batch["observations"])
    assert dashboard.payload(parse_filters("universe=batch:3"))["summary"]["observations"] == 0


def test_decimal_encoding_is_exact():
    with closing(sqlite3.connect(":memory:")) as db:
        sql = f"SELECT {decimal_sql('v')} FROM (SELECT ? AS v)"
        assert db.execute(sql, (None,)).fetchone() == (None,)
        for number in [
            "0",
            "-0.00",
            "0.0010",
            "-12345.67890",
            "1E-80",
            "1E+25",
            "9" * 80,
        ]:
            value = D(number)
            packed = pack_decimal(value)
            assert len(packed) == (len(format(value, "f")) + 1) // 2
            assert db.execute(sql, (packed,)).fetchone() == (format(value, "f"),)


def test_new_precision_full_and_partial_rows(tmp_path):
    assert CALCULATION_PRECISION == 10
    rows = [
        measure(
            MARKET,
            Size("reference_notional_usd", D(amount)),
            "buy",
            BOOK,
            cycle_id="sizing",
            cycle_started_ms=T,
            sample_ms=T,
            now_monotonic=1.005,
            max_age=3,
            rate=D("0.9995"),
            method="configured_rate",
            fee_bps=D("2.345"),
            optimax=False,
        )
        for amount in ("303.999", "1000.12345")
    ]
    store = MetricsStore(tmp_path / "precision.sqlite3")
    store.add(rows)
    asyncio.run(store.close())
    with closing(sqlite3.connect(store.path)) as db:
        db.row_factory = sqlite3.Row
        full, partial = db.execute("SELECT * FROM measurements ORDER BY rowid")
    assert full["calculation_version"] == "3"
    assert full["size_key"] == "303.999"
    assert full["requested_notional_usd"] == "304.00"
    assert full["requested_quantity"] == "3.041510755"
    assert full["execution_vwap"] == "102.3333333"
    assert full["quote_to_usd_rate"] == "1.000"
    # Sizing and costs use the supplied rate before its stored value is rounded.
    assert full["reference_notional_usd"] == "299.85"
    assert full["taker_fee_bps"] == "2.34"
    assert full["slippage_bps"] == "233.3333"
    assert full["slippage_pct"] == "2.333333"
    assert full["depth_impact_bps"] == "132.0132"
    assert partial["fill_ratio"] == "0.40"
    assert partial["slippage_bps"] is None
    assert partial["partial_slippage_bps"] == "250.0000"
    assert partial["partial_slippage_pct"] == "2.500000"
    assert partial["partial_depth_impact_bps"] == "148.5149"
    assert partial["partial_estimated_fee_usd"] == "0.10"
    assert partial["partial_total_execution_cost_usd"] == "10.09"
    for row in (full, partial):
        for key in DECIMAL_FIELDS:
            if row[key] is None:
                continue
            if key.endswith(("slippage_bps", "spread_bps", "depth_impact_bps")):
                assert D(row[key]).as_tuple().exponent == -4
            elif (
                "notional" in key
                or "cost" in key
                or "fee" in key
                or key == "fill_ratio"
            ):
                assert D(row[key]).as_tuple().exponent == -2


def test_rounding_large_amounts_and_half_even_ties():
    with localcontext() as ctx:
        ctx.prec = 10
        ctx.rounding = ROUND_UP
        row = round_measurement(
            {
                "reference_notional_usd": D("12345678901234567890.125"),
                "slippage_bps": D("-1.23445"),
                "slippage_pct": D("-0.0123445"),
                "partial_slippage_bps": None,
                "taker_fee_bps": D("2.355"),
            }
        )
    assert row["reference_notional_usd"] == D("12345678901234567890.12")
    assert row["slippage_bps"] == D("-1.2344")
    assert row["slippage_pct"] == D("-0.012344")
    assert row["partial_slippage_bps"] is None
    assert row["taker_fee_bps"] == D("2.36")


def test_near_full_ratio_does_not_change_fill_or_lot_size():
    market = replace(MARKET, step=D("0.000000000001"))
    book = replace(BOOK, asks=((D(101), D("1.000000000011")),))
    row = measure(
        market,
        Size("base_quantity", D("1.0000000000129")),
        "buy",
        book,
        cycle_id="partial",
        cycle_started_ms=T,
        sample_ms=T,
        now_monotonic=1.005,
        max_age=3,
        optimax=False,
    )
    assert row["effective_quantity"] == D("1.000000000012")
    assert row["unfilled_quantity"] == D("0.000000000001")
    assert str(row["fill_ratio"]) == "1.00"
    assert row["status"] == "insufficient_depth"
    assert row["slippage_bps"] is None
    assert row["partial_slippage_bps"] == D("100.0000")


def test_tiny_cost_preserves_weighted_slippage_and_optimax_bps(tmp_path):
    tight = replace(
        BOOK,
        bids=((D("99.999999"), D(10)),),
        asks=((D("100.000001"), D(10)),),
    )
    path = tmp_path / "tight.sqlite3"
    for compact in (False, True):
        store = MetricsStore(path, optimax=compact)
        store.add(
            [
                observation(book=tight, cycle=str(compact), side=side, optimax=compact)
                for side in ("buy", "sell")
            ]
        )
        asyncio.run(store.close())
    data = DashboardData(path).payload(parse_filters(""))
    assert data["summary"]["mean_cost_usd"] == 0
    assert data["summary"]["weighted_bps"] == pytest.approx(0.0001)
    assert data["precision"] == {
        "slippage_bps": 4,
        "spread_bps": 4,
        "depth_impact_bps": 4,
        "cost": 2,
    }
    assert [r["slippage_bps"] for r in data["observations"]] == ["0.0001"] * 4


def test_optimax_rejects_invalid_batch_before_buffering(tmp_path):
    store = MetricsStore(tmp_path / "bad.sqlite3", optimax=True)
    row = observation(optimax=True)
    try:
        for invalid in [
            dict(row, asks=[(1, 2)]),
            dict(row, slippage_bps=D("NaN")),
            dict(row, status="insufficient_depth"),
            dict(row, slippage_bps=None),
        ]:
            with pytest.raises(ValueError):
                store.add([row, invalid])
            assert not store.pending
    finally:
        asyncio.run(store.close())


def test_inconsistent_sample_rolls_back_and_cannot_mix_modes(tmp_path):
    path = tmp_path / "rollback.sqlite3"
    store = MetricsStore(path)
    try:
        with pytest.raises(ValueError, match="Inconsistent"):
            store._write([observation(), dict(observation("2"), best_bid=D(10))])
        for table in (
            "cycles",
            "samples",
            "sizes",
            "points",
            "sample_details",
            "point_details",
        ):
            assert store.connection.execute(
                f"SELECT count(*) FROM {table}"
            ).fetchone() == (0,)
        store.add([observation()])
    finally:
        asyncio.run(store.close())
    compact = MetricsStore(path, optimax=True)
    try:
        with pytest.raises(sqlite3.IntegrityError, match="storage mode"):
            compact._write([observation("2", optimax=True)])
    finally:
        asyncio.run(compact.close())


@pytest.mark.parametrize("optimax", [False, True])
def test_retry_is_atomic_and_idempotent(tmp_path, optimax):
    path = tmp_path / "busy.sqlite3"
    row = observation(optimax=optimax)
    store = MetricsStore(path, optimax=optimax, retries=0, busy_timeout_ms=0)
    with closing(sqlite3.connect(path)) as other:
        other.execute("BEGIN IMMEDIATE")
        store.add([row])
        with pytest.raises(RuntimeError, match="1 uncommitted"):
            asyncio.run(store.flush())
        assert store.pending == [row]
        other.rollback()
    asyncio.run(store.flush())
    store.add([row])
    asyncio.run(store.flush())
    assert store.connection.execute("SELECT count(*) FROM measurements").fetchone() == (
        1,
    )
    with pytest.raises(sqlite3.IntegrityError):
        store._write([dict(row, slippage_bps=D(12))])
    asyncio.run(store.close())


def test_reject_foreign_database_and_preserve_v1(tmp_path):
    path = tmp_path / "other.sqlite3"
    with closing(sqlite3.connect(path)) as db:
        db.execute("CREATE TABLE other (id INTEGER PRIMARY KEY)")
    before = path.read_bytes()
    with pytest.raises(ValueError, match="non-slippage"):
        MetricsStore(path, optimax=True)
    assert path.read_bytes() == before

    old = tmp_path / "legacy.sqlite3"
    columns = [f"{f} {'INTEGER' if f in INTEGER_FIELDS else 'TEXT'}" for f in FIELDS]
    with closing(sqlite3.connect(old)) as db:
        db.execute(
            f"CREATE TABLE measurements ({','.join(columns)}, PRIMARY KEY(measurement_id))"
        )
        db.execute(f"PRAGMA application_id={APPLICATION_ID}")
        db.execute("PRAGMA user_version=1")
    store = MetricsStore(old)
    store.add([observation()])
    asyncio.run(store.close())
    with pytest.raises(ValueError, match="new --db"):
        MetricsStore(old, optimax=True)
    data = DashboardData(old).payload(parse_filters(""))
    assert data["observations"][0]["schema_version"] == 1
    assert data["summary"]["mean_bps"] == 100
