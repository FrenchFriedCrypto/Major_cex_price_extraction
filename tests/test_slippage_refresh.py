"""Offline WebSocket replay and independent fill checks for depth refresh."""

import asyncio
from contextlib import closing
from dataclasses import replace
from decimal import Decimal as D
import json
import sqlite3
import threading
import time
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import aiohttp
import pytest

from slippage import collect_slippage as cli
from slippage.book import LocalBook
from slippage.calculation import measure
from slippage.collection import (
    Collector,
    ExchangeClock,
    PublicClient,
    RequestBudget,
    WebSocketFailure,
    group_symbols,
    utc_ms,
)
from slippage.model import BookView, MarketRules, Size, Unavailable
from slippage.storage import MetricsStore


MARKET = MarketRules("XUSDT", "X", "USDT", D(".1"), D(".1"), D(100), D(1))


def levels(*prices):
    return tuple((D(price), D(1)) for price in prices)


INITIAL = BookView(levels(99, 98, 97, 96), levels(101, 102, 103, 104),
                   100, None, 0, 0, "rest_initialization")
REFILL = replace(INITIAL, bids=levels(99, 95, 94, 93), update_id=101, source="rest_refresh")


def delta(seq, bids=(), asks=()):
    return dict(e="depthUpdate", s=MARKET.symbol, E=utc_ms(), U=seq, u=seq,
                pu=seq - 1, b=bids, a=asks)


def thin():
    return delta(101, [[98, 0], [97, 0], [96, 0]])


def simulate(view, side, amount, optimax=False, mode="base_quantity"):
    return measure(
        MARKET, Size(mode, D(amount)), side, view, cycle_id="test",
        cycle_started_ms=view.receipt_ms, sample_ms=view.receipt_ms,
        now_monotonic=view.receipt_monotonic, max_age=3, optimax=optimax,
    )


@pytest.mark.parametrize(
    "symbol_count,target,count", [(776, 50, 15), (776, 75, 11), (776, 100, 8), (800, 50, 16)]
)
def test_full_universe_fits_balanced_connection_groups(symbol_count, target, count):
    symbols = [f"TOKEN{i}USDT" for i in range(symbol_count)]
    groups = group_symbols(symbols, target)
    assert len(groups) == count
    assert sorted(symbol for group in groups for symbol in group) == sorted(symbols)
    assert all(50 <= len(group) <= 100 for group in groups)
    assert max(map(len, groups)) - min(map(len, groups)) <= 1


def test_full_universe_starts_eleven_sockets_even_when_all_symbols_are_quiet():
    async def exercise():
        symbols = [f"TOKEN{i}USDT" for i in range(776)]
        sockets = []

        async def messages():
            await asyncio.Event().wait()
            yield

        def connect(url, **kwargs):
            assert 50 <= len(url.split("?streams=")[1].split("/")) <= 100
            assert kwargs["heartbeat"] == 40
            socket = MagicMock()
            socket.__aenter__.return_value = messages()
            sockets.append(socket)
            return socket

        client = MagicMock(clock=ExchangeClock())
        client.session.ws_connect.side_effect = connect
        client.snapshot = AsyncMock()
        collector = Collector(client, symbols)
        collector.start()
        try:
            await collector.warmup(.15)
            assert len(sockets) == len(collector.tasks) == 11
            for symbol in symbols:
                assert await collector.observation(symbol) == (
                    None, "websocket", "waiting_for_depth"
                )
            client.snapshot.assert_not_awaited()
        finally:
            await collector.close()
        for socket in sockets:
            socket.__aexit__.assert_awaited_once()

    with patch("slippage.collection.CONNECTION_SPACING", 0):
        asyncio.run(asyncio.wait_for(exercise(), 4))


@pytest.mark.parametrize(
    "loss,failure",
    [
        ("coverage", "websocket_closed"),
        ("coverage", "websocket_heartbeat_timeout"),
        ("coverage", "websocket_protocol_error"),
        ("coverage", "sequence_gap"),
        ("overflow", "websocket_closed"),
    ],
)
def test_combined_socket_keeps_books_independent_and_stops_on_failure(
    tmp_path, loss, failure
):
    async def exercise():
        other = replace(MARKET, symbol="YUSDT")
        incoming = asyncio.Queue()
        rebuilding, resume = asyncio.Event(), asyncio.Event()
        stalled, drain = asyncio.Event(), asyncio.Event()
        rebuild_id = 105 if loss == "overflow" else 102
        initializations = []
        path = tmp_path / "combined.sqlite3"
        args = cli.parse_args([
            "--symbols", MARKET.symbol, other.symbol,
            "--quantities", "1", "--db", str(path),
        ])
        store = MetricsStore(path)

        async def messages():
            while (message := await incoming.get()) is not None:
                yield message

        def push(symbol, seq, bids=()):
            frame = {
                "stream": symbol.lower() + "@depth@100ms",
                "data": dict(delta(seq, bids), s=symbol),
            }
            incoming.put_nowait(SimpleNamespace(type=aiohttp.WSMsgType.TEXT, data=json.dumps(frame)))

        async def snapshot(symbol, depth, source):
            assert depth == 4 and source == "rest_initialization"
            initializations.append(symbol)
            if initializations.count(symbol) == 1:
                return INITIAL
            rebuilding.set()
            await resume.wait()
            return replace(INITIAL, update_id=rebuild_id)

        client = MagicMock(clock=ExchangeClock())
        client.session.ws_connect.return_value.__aenter__.return_value = _ClosingSocket(
            messages(), aiohttp.WSCloseCode.POLICY_VIOLATION
        )
        client.snapshot = AsyncMock(side_effect=snapshot)
        collector = Collector(client, [MARKET.symbol, other.symbol], depth=4, buffer_limit=3)
        read_next = collector._next

        async def delay_one_symbol(queue, reader, timeout):
            event = await read_next(queue, reader, timeout)
            if event[0]["s"] == MARKET.symbol and event[0]["u"] == 101:
                stalled.set()
                await drain.wait()
            return event

        if loss == "overflow":
            collector._next = delay_one_symbol
        collector.start()
        try:
            push(MARKET.symbol, 100)
            await collector.warmup(.05)
            assert initializations == [MARKET.symbol]
            assert await cli.collect_cycle(collector, [MARKET, other], args, store) == {
                "ok": 2,
                "unavailable": 2,
            }
            with closing(sqlite3.connect(path)) as db:
                assert db.execute(
                    "SELECT DISTINCT reason FROM measurements WHERE symbol=?", (other.symbol,)
                ).fetchall() == [("waiting_for_depth",)]

            push(other.symbol, 100)
            await collector.states[other.symbol].updated.wait()
            if loss == "coverage":
                push(MARKET.symbol, 101, [[p, 0] for p in range(96, 100)])
                push(MARKET.symbol, 102)
                await rebuilding.wait()
                assert await collector.observation(MARKET.symbol) == (
                    None, "websocket", "coverage_rebuilding"
                )
            else:
                push(MARKET.symbol, 101)
                await stalled.wait()
                for seq in range(102, rebuild_id + 1):
                    push(MARKET.symbol, seq)
            healthy = collector.states[other.symbol]
            healthy.updated.clear()
            push(other.symbol, 101, [[99, 7]])
            await healthy.updated.wait()
            healthy_view, _, _ = await collector.observation(other.symbol)
            assert healthy_view.update_id == 101 and healthy_view.bids[0] == (99, 7)
            if loss == "overflow":
                assert await collector.observation(MARKET.symbol) == (
                    None, "websocket", "coverage_rebuilding"
                )
                drain.set()
                await rebuilding.wait()

            rebuilt = collector.states[MARKET.symbol]
            rebuilt.updated.clear()
            push(MARKET.symbol, rebuild_id + 1, [[99, 2]])
            resume.set()
            await rebuilt.updated.wait()
            current, _, _ = await collector.observation(MARKET.symbol)
            assert current.update_id == rebuild_id + 1 and current.bids[0] == (99, 2)
            assert initializations == [MARKET.symbol, other.symbol, MARKET.symbol]
            client.session.ws_connect.assert_called_once()
            assert client.session.ws_connect.call_args.args[0].endswith(
                "/public/stream?streams=xusdt@depth@100ms/yusdt@depth@100ms"
            )
            assert client.session.ws_connect.call_args.kwargs["heartbeat"] == 40

            if failure == "sequence_gap":
                push(MARKET.symbol, 110)
            elif failure == "websocket_heartbeat_timeout":
                incoming.put_nowait(SimpleNamespace(
                    type=aiohttp.WSMsgType.ERROR, data=asyncio.TimeoutError()
                ))
            elif failure == "websocket_protocol_error":
                incoming.put_nowait(SimpleNamespace(
                    type=aiohttp.WSMsgType.ERROR,
                    data=aiohttp.WebSocketError(aiohttp.WSCloseCode.PROTOCOL_ERROR, "invalid frame"),
                ))
            else:
                incoming.put_nowait(None)
            with pytest.raises(WebSocketFailure, match=failure):
                await collector.wait_interval(60)
        finally:
            await collector.close()
            await store.close()
        client.session.ws_connect.assert_called_once()

    asyncio.run(asyncio.wait_for(exercise(), 4))


class _ClosingSocket:
    def __init__(self, messages, close_code, error=None):
        self.messages = messages
        self.close_code = close_code
        self.error = error

    def __aiter__(self):
        return self.messages

    def exception(self):
        return self.error


@pytest.mark.parametrize(
    "disconnect,reconnect_fails",
    [("close", False), ("frame", False), ("iterator", False), ("saved", False), ("frame", True)],
)
def test_combined_socket_reinitializes_once_after_disconnect(disconnect, reconnect_fails, caplog):
    def socket_error():
        error = ConnectionResetError(104, "raw socket error text")
        error.winerror = 10054
        return error

    async def exercise():
        symbols = [MARKET.symbol, "YUSDT"]
        healthy_symbols = ["ZUSDT", "WUSDT"]
        first, second = asyncio.Queue(), asyncio.Queue()
        healthy = asyncio.Queue()
        snapshot_pending, snapshot_cancelled = asyncio.Event(), asyncio.Event()
        reconnect_started, reconnect = asyncio.Event(), asyncio.Event()
        initialized = []

        async def messages(incoming):
            while (message := await incoming.get()) is not None:
                if isinstance(message, Exception):
                    raise message
                yield message

        def mock_socket(incoming):
            error = socket_error() if disconnect == "saved" else None
            return _ClosingSocket(messages(incoming), aiohttp.WSCloseCode.ABNORMAL_CLOSURE, error)

        def interrupt(incoming):
            message = None
            if disconnect == "iterator":
                message = socket_error()
            elif disconnect == "frame":
                message = SimpleNamespace(type=aiohttp.WSMsgType.ERROR, data=socket_error())
            incoming.put_nowait(message)

        def push(incoming, symbol, seq):
            frame = {
                "stream": symbol.lower() + "@depth@100ms",
                "data": dict(delta(seq), s=symbol),
            }
            incoming.put_nowait(SimpleNamespace(
                type=aiohttp.WSMsgType.TEXT, data=json.dumps(frame)
            ))

        async def snapshot(symbol, limit, source):
            if symbol in healthy_symbols:
                return INITIAL
            initialized.append((symbol, source))
            if not reconnect.is_set():
                if symbol == symbols[1]:
                    snapshot_pending.set()
                    try:
                        await asyncio.Event().wait()
                    finally:
                        snapshot_cancelled.set()
                return INITIAL
            return replace(INITIAL, update_id=200)

        async def open_second():
            reconnect_started.set()
            await reconnect.wait()
            if reconnect_fails:
                raise socket_error()
            return mock_socket(second)

        sockets = [MagicMock(), MagicMock()]
        sockets[0].__aenter__.return_value = mock_socket(first)
        sockets[1].__aenter__.side_effect = open_second
        other_socket = MagicMock()
        other_socket.__aenter__.return_value = _ClosingSocket(messages(healthy), None)
        affected_sockets = iter(sockets)

        def connect(url, **kwargs):
            if "zusdt@depth" in url:
                return other_socket
            return next(affected_sockets)

        client = MagicMock(clock=ExchangeClock())
        client.session.ws_connect.side_effect = connect
        client.snapshot = AsyncMock(side_effect=snapshot)
        collector = Collector(
            client, symbols + healthy_symbols,
            socket_groups={tuple(symbols): 1, tuple(healthy_symbols): 2},
        )
        collector.start()
        try:
            for symbol in symbols:
                push(first, symbol, 100)
            for symbol in healthy_symbols:
                push(healthy, symbol, 100)
            await snapshot_pending.wait()
            await collector.states[MARKET.symbol].updated.wait()
            healthy_state = collector.states[healthy_symbols[0]]
            await healthy_state.updated.wait()
            interrupt(first)
            await reconnect_started.wait()
            assert snapshot_cancelled.is_set()
            assert await collector.observation(MARKET.symbol) == (
                None, "websocket", "connection_reconnecting"
            )
            healthy_state.updated.clear()
            push(healthy, healthy_symbols[0], 101)
            await healthy_state.updated.wait()
            view, source, reason = await collector.observation(healthy_symbols[0])
            assert view.update_id == 101 and source == "websocket" and reason is None

            detail = "ConnectionResetError, winerror=10054, errno=104"
            if disconnect != "close":
                assert f"websocket_transport_error, {detail}" in caplog.text
                assert "raw socket error text" not in caplog.text
            if reconnect_fails:
                reconnect.set()
                with pytest.raises(WebSocketFailure, match=f"websocket_reconnect_failed, {detail}"):
                    await collector.wait_interval(10)
                assert client.session.ws_connect.call_count == 3
                return

            for symbol in symbols:
                push(second, symbol, 200)
            reconnect.set()
            await collector.warmup(1)
            for symbol in symbols:
                view, source, reason = await collector.observation(symbol)
                assert view.update_id == 200 and source == "websocket" and reason is None
            assert initialized == [(s, "rest_initialization") for s in symbols * 2]
            interrupt(second)
            failure = (
                "websocket_closed, code 1006" if disconnect == "close"
                else f"websocket_transport_error, {detail}"
            )
            with pytest.raises(WebSocketFailure, match=f"{failure}, reconnect limit reached"):
                await collector.wait_interval(10)
            assert client.session.ws_connect.call_count == 3
        finally:
            await collector.close()

    with (
        patch("slippage.collection.CONNECTION_SPACING", 0),
        patch("slippage.collection.SOCKET_RECONNECT_DELAY", 0),
        patch("slippage.collection.SOCKET_TRANSPORT_RECONNECT_DELAY", 0),
    ):
        asyncio.run(asyncio.wait_for(exercise(), 4))


@pytest.mark.parametrize("status", [429, 418, None])
def test_rate_limited_snapshots_resume_in_order_and_stay_paced(status):
    async def exercise():
        now = 0.0
        cooling, resume = asyncio.Event(), asyncio.Event()
        calls = []
        sleep = asyncio.sleep
        resume_at = 180 if status else 60
        before_cooldown = [("XUSDT", 0)] if status else []

        async def advance(delay):
            nonlocal now
            if delay >= resume_at and not resume.is_set():
                cooling.set()
                await resume.wait()
            now += delay
            await sleep(0)

        async def chunks(size):
            yield b'{"lastUpdateId":100,"bids":[["99","1"]],"asks":[["101","1"]]}'

        def get(url, *, params, timeout):
            calls.append((params["symbol"], now))
            response = SimpleNamespace(
                status=status if status and len(calls) == 1 else 200,
                headers={"Retry-After": "180"} if status and len(calls) == 1 else {},
                content=SimpleNamespace(iter_chunked=chunks),
            )
            request = MagicMock()
            request.__aenter__.return_value = response
            return request

        budget = RequestBudget(clock=lambda: now)
        budget.windows = [(60, 1200)]
        if status is None:
            budget.used.append((0, 1200))
        client = PublicClient(SimpleNamespace(get=get), budget=budget)
        with patch("slippage.collection.asyncio.sleep", advance):
            first = asyncio.create_task(
                client.snapshot("XUSDT", 1000, "rest_initialization")
            )
            await cooling.wait()
            second = asyncio.create_task(client.snapshot("YUSDT", 1000, "rest_refresh"))
            third = asyncio.create_task(client.snapshot("ZUSDT", 1000, "rest"))
            await sleep(0)
            with pytest.raises(Unavailable, match="rest_cooldown"):
                await client.get("/fapi/v1/time")
            assert calls == before_cooldown
            resume.set()
            await asyncio.gather(first, second, third)
        assert calls == [
            *before_cooldown,
            ("XUSDT", resume_at),
            ("YUSDT", resume_at + 1),
            ("ZUSDT", resume_at + 2),
        ]

    asyncio.run(asyncio.wait_for(exercise(), timeout=2))


def test_waiting_initial_snapshot_keeps_recent_updates_and_rejoins_sampling():
    async def exercise():
        requested, release, sent = asyncio.Event(), asyncio.Event(), asyncio.Event()

        async def messages():
            def frame(change):
                return SimpleNamespace(type=aiohttp.WSMsgType.TEXT, data=json.dumps(change))

            yield frame(delta(100))
            await requested.wait()
            for seq in range(101, 112):
                yield frame(delta(seq))
            yield frame(delta(112, [[99, 2]]))
            sent.set()
            await asyncio.Event().wait()

        async def snapshot(*args):
            requested.set()
            await release.wait()
            return replace(INITIAL, update_id=111)

        client = MagicMock(clock=ExchangeClock())
        client.session.ws_connect.return_value.__aenter__.return_value = messages()
        client.snapshot = AsyncMock(side_effect=snapshot)
        collector = Collector(client, [MARKET.symbol], depth=4, buffer_limit=3)
        collector.start()
        try:
            await sent.wait()
            await collector.warmup(0)
            assert await collector.observation(MARKET.symbol) == (
                None, "websocket", "snapshot_pending"
            )
            release.set()
            await collector.warmup(1)
            view, source, reason = await collector.observation(MARKET.symbol)
            assert source == "websocket" and reason is None
            assert view.update_id == 112 and view.bids[0] == (99, 2)
            client.snapshot.assert_awaited_once()
            client.session.ws_connect.assert_called_once()
        finally:
            await collector.close()

    asyncio.run(asyncio.wait_for(exercise(), timeout=2))


def test_refresh_thresholds_use_actual_snapshot_and_capacity():
    assert not LocalBook(INITIAL, 1000).needs_refresh()
    assert not LocalBook(replace(INITIAL, bids=levels(99)), 1000).needs_refresh()
    for side in ("b", "a"):
        book = LocalBook(INITIAL, 4)
        event = delta(100)
        prices = INITIAL.bids if side == "b" else INITIAL.asks
        event[side] = [[int(p), 0] for p, _ in prices[1:]]
        book.apply(event, MARKET.symbol, event["E"], 1)
        assert book.needs_refresh()
    book = LocalBook(INITIAL, 4)
    book.apply(delta(100, [[99.1, 1], [99.2, 1], [99.3, 1]]), MARKET.symbol, utc_ms(), 1)
    assert book.needs_refresh()


def test_refresh_requires_bridge_continuity_equal_id_and_matching_depth():
    book = LocalBook(INITIAL, 4)
    events = [(change, change["E"], 1) for change in (delta(100), thin(), delta(102), delta(103))]
    for change, ms, stamp in events:
        book.apply(change, MARKET.symbol, ms, stamp)
    original = book.view()
    for snapshot, replay, reason in (
        (REFILL, events[2:], "snapshot_alignment_gap"),
        (REFILL, [events[1], events[3]], "sequence_gap"),
        (REFILL, events[:-1], "refresh_alignment_gap"),
        (replace(REFILL, asks=levels(101, 102, 104)), events, "refresh_depth_mismatch"),
    ):
        with pytest.raises(Unavailable, match=reason):
            book.refreshed(snapshot, MARKET.symbol, replay)
        assert book.view() == original


def check_fills(view):
    # Midpoint 100. Buy two at 101 and one at 102. Sell one at 99 and one
    # at 95. Independently compute the expected slippage from fill totals.
    for side, qty, total in (("buy", 3, 304), ("sell", 2, 194)):
        bps = (abs(D(total) / qty - 100) * 100).quantize(D(".0001"))
        for mode, amount in (("base_quantity", qty), ("reference_notional_usd", qty * 100)):
            full = simulate(view, side, amount, mode=mode)
            compact = simulate(view, side, amount, True, mode)
            assert full["status"] == compact["status"] == "ok"
            assert full["slippage_bps"] == compact["slippage_bps"] == bps
            assert full["executed_notional_quote"] == total
            assert full["levels_consumed"] == 2
    assert simulate(view, "sell", 6)["slippage_bps"] is None


@pytest.mark.parametrize("case", ["delayed", "ahead", "error", "overflow", "cancel", "gap"])
def test_refresh_on_existing_socket(case):
    async def exercise():
        incoming = asyncio.Queue()
        requested, release, finished = asyncio.Event(), asyncio.Event(), asyncio.Event()

        async def messages():
            while True:
                yield SimpleNamespace(type=aiohttp.WSMsgType.TEXT,
                                      data=json.dumps(await incoming.get()))

        async def snapshot(symbol, depth, source):
            assert (symbol, depth) == (MARKET.symbol, 4)
            if source == "rest_initialization":
                return INITIAL
            assert source == "rest_refresh"
            requested.set()
            try:
                await release.wait()
                if case == "error":
                    raise Unavailable("rest_http_503")
                if case == "ahead":
                    return replace(REFILL, update_id=103, receipt_monotonic=time.monotonic())
                return replace(REFILL, receipt_monotonic=time.monotonic())
            finally:
                finished.set()

        client = MagicMock(clock=ExchangeClock())
        client.snapshot = AsyncMock(side_effect=snapshot)
        client.session.ws_connect.return_value.__aenter__.return_value = messages()
        collector = Collector(client, [MARKET.symbol], depth=4,
                              buffer_limit=2 if case == "overflow" else 64)
        state = collector.states[MARKET.symbol]

        async def push(event):
            state.updated.clear()
            incoming.put_nowait(event)
            await state.updated.wait()

        collector.start()
        try:
            await push(delta(100))
            original = state.book
            client.snapshot.assert_awaited_once()
            await push(thin())
            await requested.wait()
            assert state.book is original
            if case == "cancel":
                return
            if case == "gap":
                incoming.put_nowait(delta(104))
                with pytest.raises(WebSocketFailure, match="sequence_gap"):
                    await collector.wait_interval(10)
                return
            if case != "ahead":
                await push(delta(102, [[95, 2]], [[101, 2]]))
                view, _, _ = await collector.observation(MARKET.symbol)
                assert view.update_id == 102 and view.bids == levels(99)
                assert simulate(view, "sell", 2)["status"] == "insufficient_depth"
            release.set()
            await finished.wait()
            if case == "ahead":
                await push(delta(102))
                assert state.book is original and state.book.last_id == 102
            await push(delta(103))
            if case in ("error", "overflow"):
                assert state.book is original and state.book.last_id == 103
                assert state.book.view().bids == levels(99)
                return
            assert state.book is not original and state.book.last_id == 103
            if case == "ahead":
                await push(delta(104, [[95, 2]], [[101, 2]]))
            view, source, reason = await collector.observation(MARKET.symbol)
            assert source == "websocket" and reason is None
            assert view.bids[1] == (95, 2) and view.asks[0] == (101, 2)
            check_fills(view)
            await push(delta(view.update_id + 1, [[99, 0]]))
            assert state.book.view().bids[0] == (95, 2)
            assert not collector.coverage_events
        finally:
            await collector.close()
            assert finished.is_set() and state.book is None
            client.session.ws_connect.assert_called_once()
            assert client.snapshot.await_count == 2

    asyncio.run(asyncio.wait_for(exercise(), 3))


def test_missing_warnings_ignore_quiet_markets_and_rearm():
    streaks = {}
    quiet = {"XUSDT": "quiet_market"}
    both = {**quiet, "YUSDT": "coverage_exhausted"}
    assert cli.missing_warning(quiet, streaks) is None
    assert cli.missing_warning(both, streaks) is None
    warning = cli.missing_warning(both, streaks)
    assert "Coverage exhausted\nYUSDT" in warning and "XUSDT" not in warning
    assert cli.missing_warning(both, streaks) is None
    assert cli.missing_warning({**quiet, "YUSDT": "quiet_market"}, streaks) is None
    assert cli.missing_warning(both, streaks) is None
    assert "1 active market" in cli.missing_warning(both, streaks)
    assert cli.missing_warning({}, streaks) is None
    assert not streaks


def test_snapshot_pending_alert_streak_starts_after_startup_grace():
    pending = {"XUSDT": "snapshot_pending"}
    missing = {**pending, "YUSDT": "stale_book"}
    streaks = {}
    assert cli.missing_warning(missing, streaks, startup_grace=True) is None
    warning = cli.missing_warning(missing, streaks, startup_grace=True)
    assert "Stale book\nYUSDT" in warning
    assert "XUSDT" not in warning
    assert cli.missing_warning(pending, streaks, startup_grace=True) is None
    assert not streaks
    assert cli.missing_warning(pending, streaks) is None
    assert "Snapshot pending\nXUSDT" in cli.missing_warning(pending, streaks)


def test_missing_warnings_group_symbols_under_each_reason():
    missing = {
        "AMATUSDT": "snapshot_pending",
        "AMCUSDT": "snapshot_pending",
        "1000CHEEMSUSDT": "stale_book",
    }
    streaks = dict.fromkeys(missing, 1)
    assert cli.missing_warning(missing, streaks).split("\n\n") == [
        "3 active markets missing data for 2 consecutive cycles.",
        "Stale book\n1000CHEEMSUSDT",
        "Snapshot pending\nAMATUSDT\nAMCUSDT",
    ]


def test_transient_rebuild_and_quiet_cycle_only_log_locally(tmp_path):
    path = tmp_path / "noise.sqlite3"
    args = cli.parse_args(["--no-optimax", "--symbols", MARKET.symbol, "--db", str(path),
                           "--samples", "6", "--interval", ".001", "--quantities", "1"])
    cycles = iter(["coverage_rebuilding", None, "quiet_market", None,
                   "quiet_market", "quiet_market"])

    async def observe(self, symbol, **kwargs):
        reason = next(cycles)
        if reason == "coverage_rebuilding":
            self.coverage_events[symbol] = "coverage_exhausted"
        if reason:
            return None, "websocket", reason
        self.coverage_events.clear()
        now = self.clock.now_ms()
        view = replace(INITIAL, receipt_ms=now, event_ms=now,
                       receipt_monotonic=time.monotonic(), source="websocket")
        return view, "websocket", None

    with (
        patch.object(cli.PublicClient, "exchange_info", return_value={}),
        patch.object(cli, "resolve_markets", return_value=[MARKET]),
        patch.object(Collector, "start"),
        patch.object(Collector, "warmup"),
        patch.object(Collector, "observation", observe),
        patch.object(cli, "send_discord_alert") as alert,
    ):
        assert asyncio.run(cli.run(args)) == 2
        alert.assert_not_awaited()

    with closing(sqlite3.connect(path)) as db:
        assert dict(db.execute(
            "SELECT reason,count(*) FROM measurements WHERE status='unavailable' GROUP BY reason"
        )) == {"coverage_rebuilding": 2, "quiet_market": 6}


def test_burst_larger_than_queue_replays_in_order_without_reconnect():
    async def exercise():
        go = asyncio.Event()
        paused = asyncio.Event()
        resume = asyncio.Event()

        async def messages():
            yield SimpleNamespace(type=aiohttp.WSMsgType.TEXT, data=json.dumps(delta(100)))
            await go.wait()
            # The reader receives 200 frames without an intervening I/O wait.
            for seq in range(101, 301):
                change = delta(seq, [[99, seq]])
                yield SimpleNamespace(type=aiohttp.WSMsgType.TEXT, data=json.dumps(change))
            await asyncio.Event().wait()

        client = MagicMock(clock=ExchangeClock())
        client.snapshot = AsyncMock(return_value=INITIAL)
        client.session.ws_connect.return_value.__aenter__.return_value = messages()
        collector = Collector(client, [MARKET.symbol])
        next_message = collector._next

        async def slow_consumer(queue, reader, timeout):
            event = await next_message(queue, reader, timeout)
            if event[0]["u"] == 101:
                paused.set()
                await resume.wait()
            return event

        collector._next = slow_consumer
        collector.start()
        try:
            await collector.warmup(1)
            go.set()
            await paused.wait()
            state = collector.states[MARKET.symbol]
            assert state.pending_event is not None
            assert await collector.observation(MARKET.symbol, fresh_until=0) == (
                None, "websocket", "buffer_draining"
            )
            resume.set()
            while state.book.last_id < 300:
                collector.check_tasks()
                await asyncio.sleep(0)
            view, _, reason = await collector.observation(MARKET.symbol)
            assert reason is None and view.update_id == 300
            assert view.bids[0] == (99, 300)
            assert state.pending_event is None
            client.session.ws_connect.assert_called_once()
            client.snapshot.assert_awaited_once()
        finally:
            await collector.close()

    asyncio.run(asyncio.wait_for(exercise(), 3))


def test_stalled_queue_abandons_old_book_and_rebuilds_only_affected_socket():
    async def exercise():
        send_burst, rebuilt = asyncio.Event(), asyncio.Event()
        first = delta(100)

        async def original():
            yield SimpleNamespace(type=aiohttp.WSMsgType.TEXT, data=json.dumps(first))
            await send_burst.wait()
            for seq in (101, 102, 103, 104, 105):
                yield SimpleNamespace(type=aiohttp.WSMsgType.TEXT, data=json.dumps(delta(seq)))
            await asyncio.Event().wait()

        async def replacement():
            yield SimpleNamespace(type=aiohttp.WSMsgType.TEXT, data=json.dumps(delta(500)))
            await asyncio.Event().wait()

        async def snapshot(*args):
            if not send_burst.is_set():
                return INITIAL
            rebuilt.set()
            return replace(INITIAL, update_id=500)

        client = MagicMock(clock=ExchangeClock())
        client.snapshot = AsyncMock(side_effect=snapshot)
        sockets = [MagicMock(), MagicMock()]
        sockets[0].__aenter__.return_value = original()
        sockets[1].__aenter__.return_value = replacement()
        client.session.ws_connect.side_effect = sockets
        collector = Collector(client, [MARKET.symbol], buffer_limit=2, stream_timeout=.05)
        next_message = collector._next

        async def stalled_consumer(queue, reader, timeout):
            event = await next_message(queue, reader, timeout)
            if event[0]["u"] == 101:
                await reader
            return event

        collector._next = stalled_consumer
        collector.start()
        try:
            await collector.warmup(1)
            send_burst.set()
            await rebuilt.wait()
            await collector.warmup(1)
            assert client.session.ws_connect.call_count == 2
            assert client.snapshot.await_count == 2
            view, _, error = await collector.observation(MARKET.symbol)
            assert error is None and view.update_id == 500
            assert not collector.coverage_events
        finally:
            await collector.close()

    with patch("slippage.collection.CONNECTION_SPACING", 0):
        asyncio.run(asyncio.wait_for(exercise(), 3))


def test_alignment_retries_isolate_one_market_until_snapshot_replay(tmp_path):
    async def exercise():
        other = replace(MARKET, symbol="YUSDT", base_asset="Y")
        lose_depth, retrying, resume = asyncio.Event(), asyncio.Event(), asyncio.Event()
        attempts = {MARKET.symbol: 0, other.symbol: 0}

        async def messages(symbol, attempt):
            def frame(change):
                return SimpleNamespace(type=aiohttp.WSMsgType.TEXT,
                                       data=json.dumps(dict(change, s=symbol)))

            yield frame(delta(attempt * 100))
            if symbol == other.symbol:
                await retrying.wait()
                yield frame(delta(101, [[99, 5]]))
            elif attempt == 1:
                await lose_depth.wait()
                yield frame(delta(101, [[p, 0] for p in range(96, 100)]))
            elif attempt == 4:
                yield frame(delta(401, [[95, 2]], [[101, 2]]))
            await asyncio.Event().wait()

        def connect(url, **kwargs):
            symbol = url.rsplit("/", 1)[-1].split("@")[0].upper()
            attempts[symbol] += 1
            socket = MagicMock()
            socket.__aenter__.return_value = messages(symbol, attempts[symbol])
            return socket

        async def snapshot(symbol, depth, source):
            assert source == "rest_initialization"
            if attempts[symbol] == 4:
                retrying.set()
                await resume.wait()
                return replace(REFILL, update_id=400, source=source)
            # Attempts two and three start beyond this snapshot's last ID.
            return INITIAL

        client = MagicMock(clock=ExchangeClock())
        client.session.ws_connect.side_effect = connect
        client.snapshot = AsyncMock(side_effect=snapshot)
        collector = Collector(client, list(attempts), depth=4)
        collector.groups = [(symbol,) for symbol in attempts]
        path = tmp_path / "alignment.sqlite3"
        args = cli.parse_args(["--symbols", *attempts, "--db", str(path), "--quantities", "1"])
        store = MetricsStore(path)
        collector.start()
        try:
            await collector.warmup(1)
            healthy = collector.states[other.symbol]
            healthy.updated.clear()
            lose_depth.set()
            await healthy.updated.wait()
            assert healthy.book.last_id == 101
            assert collector.states[MARKET.symbol].book is None
            missing = {}
            counts = await cli.collect_cycle(
                collector, [MARKET, other], args, store, missing=missing
            )
            assert counts == {"unavailable": 2, "ok": 2}
            assert missing == {MARKET.symbol: "snapshot_alignment_gap"}
            resume.set()
            await collector.warmup(1)
            view, source, reason = await collector.observation(MARKET.symbol)
            assert source == "websocket" and reason is None and view.update_id == 401
            check_fills(view)
            assert not collector.coverage_events
            assert attempts == {MARKET.symbol: 4, other.symbol: 1}
            assert client.snapshot.await_count == 5
        finally:
            await collector.close()
            await store.close()
        with closing(sqlite3.connect(path)) as db:
            assert db.execute(
                "SELECT symbol, reason, count(*), count(slippage_bps) FROM measurements "
                "GROUP BY symbol, reason ORDER BY symbol"
            ).fetchall() == [
                (MARKET.symbol, "coverage_rebuilding", 2, 0),
                (other.symbol, None, 2, 2),
            ]

    with patch("slippage.collection.CONNECTION_SPACING", 0):
        asyncio.run(asyncio.wait_for(exercise(), 4))


@pytest.mark.parametrize("renewing", [False, True])
def test_repeated_alignment_gaps_during_warmup_or_renewal(renewing):
    async def exercise():
        async def messages():
            yield SimpleNamespace(type=aiohttp.WSMsgType.TEXT, data=json.dumps(delta(105)))
            await asyncio.Event().wait()

        def connect(*args, **kwargs):
            socket = MagicMock()
            socket.__aenter__.return_value = messages()
            return socket

        client = MagicMock(clock=ExchangeClock())
        client.session.ws_connect.side_effect = connect
        client.snapshot = AsyncMock(return_value=INITIAL)
        collector = Collector(client, [MARKET.symbol])
        if renewing:
            collector.states[MARKET.symbol].reason = "renewing"
        collector.start()
        try:
            if renewing:
                assert await collector.observation(MARKET.symbol) == (
                    None, "websocket", "snapshot_pending"
                )
            await collector.warmup(.2)
            assert await collector.observation(MARKET.symbol) == (
                None, "websocket", "coverage_rebuilding"
            )
            assert collector.coverage_events == {MARKET.symbol: "snapshot_alignment_gap"}
            while client.snapshot.await_count < 4:
                await collector.wait_interval(.01)
            await collector.wait_interval(.05)
            assert client.snapshot.await_count == 4  # Initial attempt plus three rebuilds.
            assert not collector.tasks[0].done()
        finally:
            await collector.close()

    with patch("slippage.collection.CONNECTION_SPACING", 0):
        asyncio.run(asyncio.wait_for(exercise(), 3))


def test_slow_write_keeps_loop_responsive_and_shutdown_waits_for_commit(tmp_path):
    async def exercise():
        path = tmp_path / "slow.sqlite3"
        store = MetricsStore(path)
        entered, release = threading.Event(), threading.Event()
        loop_thread = threading.get_ident()
        original = store._write

        def blocked(rows):
            assert threading.get_ident() != loop_thread
            entered.set()
            assert release.wait(2)
            original(rows)

        with patch.object(store, "_write", side_effect=blocked) as write:
            store.add([simulate(INITIAL, "buy", 1)])
            first = asyncio.create_task(store.flush())
            try:
                while not entered.is_set():
                    await asyncio.sleep(.001)
                # A later observation must survive the first batch's commit.
                store.add([simulate(INITIAL, "sell", 1)])
                first.cancel()
                await asyncio.sleep(0)
                assert not first.done()
                assert len(store.pending) == 2
            finally:
                release.set()
            with pytest.raises(asyncio.CancelledError):
                await first
            assert len(store.pending) == 1
            await store.close()
            assert write.call_count == 2
        with closing(sqlite3.connect(path)) as db:
            assert db.execute("SELECT count(*) FROM points").fetchone() == (2,)
            assert db.execute("PRAGMA foreign_key_check").fetchall() == []

    asyncio.run(asyncio.wait_for(exercise(), 4))
