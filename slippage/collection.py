"""Bounded asynchronous public market-data collection. Only GET endpoints exist."""

from __future__ import annotations

import asyncio
import json
import logging
import math
import ssl
import time
from collections import deque
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from email.utils import parsedate_to_datetime

import aiohttp

from .book import LocalBook
from .model import BookView, Unavailable, snapshot_view

LOG = logging.getLogger(__name__)
CONNECTION_SPACING = 1.1
REBUILD_ERRORS = frozenset(
    {
        "coverage_exhausted",
        "coverage_movement_resync",
        "coverage_capacity_resync",
        "websocket_buffer_overflow",
        "snapshot_alignment_gap",
    }
)
MAX_REBUILDS_PER_MINUTE = 3
REFRESH_COOLDOWN = 30.0
REFRESH_SPACING = 2.0
CLOCK_SYNC_INTERVAL = 600
REST_URL = "https://fapi.binance.com"
WS_URL = "wss://fstream.binance.com/public/ws/"
COMBINED_WS_URL = "wss://fstream.binance.com/public/stream?streams="
DEFAULT_SYMBOLS_PER_CONNECTION = 75
MAX_CONNECTIONS = 16
SOCKET_LIFETIME = 23 * 3600
SOCKET_PONG_TIMEOUT = 20.0
SOCKET_RECONNECT_DELAY = 2.0
SOCKET_TRANSPORT_RECONNECT_DELAY = 5.0
SOCKET_RECONNECT_WINDOW = 300.0
RETRYABLE_CLOSE_CODES = frozenset(
    {
        None,
        aiohttp.WSCloseCode.OK,
        aiohttp.WSCloseCode.GOING_AWAY,
        aiohttp.WSCloseCode.ABNORMAL_CLOSURE,
        aiohttp.WSCloseCode.SERVICE_RESTART,
        aiohttp.WSCloseCode.TRY_AGAIN_LATER,
    }
)
DEPTH_WEIGHTS = {5: 2, 10: 2, 20: 2, 50: 2, 100: 5, 500: 10, 1000: 20}
SNAPSHOT_WAIT_REASONS = frozenset(
    {"rest_cooldown", "rest_weight_budget", "rest_http_429", "rest_http_418"}
)


def utc_ms() -> int:
    return time.time_ns() // 1_000_000


class ExchangeClock:
    """Map monotonic time to Binance UTC for one collector session."""

    def __init__(self):
        self._offset_ms: float | None = None
        self._last_ms = 0

    @property
    def reference_ms(self) -> float | None:
        return self._offset_ms

    def adopt_reference(self, reference_ms: float | None) -> None:
        """Use the coordinator's time reference without reversing local time."""
        self._offset_ms = reference_ms

    def synchronize(self, server_ms: int, sent: float, received: float) -> None:
        if type(server_ms) is not int or not 10**12 <= server_ms < 10**13:
            raise Unavailable("invalid_server_time")
        if not 0 <= received - sent <= 1:
            raise Unavailable("server_time_round_trip_too_long")
        # The server timestamp was produced between send and receipt. Estimate
        # the midpoint without including time spent waiting for the REST budget.
        self._offset_ms = server_ms - (sent + received) * 500
        LOG.info(
            "Binance clock synchronized. Offset from PC %+d ms, round trip %.0f ms.",
            self.now_ms(received) - utc_ms(),
            (received - sent) * 1000,
        )

    def now_ms(self, monotonic: float | None = None) -> int:
        if self._offset_ms is None:
            return utc_ms()
        if monotonic is None:
            monotonic = time.monotonic()
        # Small changes in network latency at refresh must not reverse time.
        self._last_ms = max(self._last_ms, round(monotonic * 1000 + self._offset_ms))
        return self._last_ms


def retry_after(headers, default: float, now: float | None = None) -> float:
    """Honor the whole Retry-After, including HTTP dates; never cap a server ban."""
    raw = headers.get("Retry-After")
    if raw:
        try:
            seconds = float(raw)
        except ValueError:
            try:
                seconds = parsedate_to_datetime(raw).timestamp() - (
                    time.time() if now is None else now
                )
            except (ValueError, TypeError, OverflowError):
                return default
        if math.isfinite(seconds):
            return max(0, seconds)
    return default


class RequestBudget:
    """Conservative rolling weight windows, paced requests, and IP header feedback."""

    def __init__(self, clock=time.monotonic):
        self.clock = clock
        self.windows = [(60.0, 2160)]
        self.used = deque()
        self.next_request = 0.0
        self.blocked_until = 0.0

    def configure(self, info: dict) -> None:
        units = {"SECOND": 1, "MINUTE": 60, "HOUR": 3600, "DAY": 86400}
        windows = []
        for rule in info.get("rateLimits", []):
            if rule.get("rateLimitType") == "REQUEST_WEIGHT":
                try:
                    seconds = units[rule["interval"]] * int(rule["intervalNum"])
                    budget = int(int(rule["limit"]) * 0.9)
                    if seconds <= 0 or budget < 20:
                        raise ValueError
                    windows.append((float(seconds), budget))
                except (ValueError, KeyError, TypeError):
                    raise Unavailable("malformed_rate_limits") from None
        if windows:
            self.windows = windows

    async def reserve(self, weight: int) -> None:
        now = self.clock()
        if now < self.blocked_until:
            raise Unavailable("rest_cooldown", self.blocked_until - now)
        # The REST client serializes callers, so reservations cannot race.
        await asyncio.sleep(max(0, self.next_request - now))
        now = self.clock()
        horizon = max(w for w, _ in self.windows)
        while self.used and self.used[0][0] <= now - horizon:
            self.used.popleft()
        for seconds, budget in self.windows:
            recent = [(t, w) for t, w in self.used if t > now - seconds]
            if sum(w for _, w in recent) + weight > budget:
                wait = max(0.01, recent[0][0] + seconds - now)
                self.blocked_until = now + wait
                raise Unavailable("rest_weight_budget", wait)
        self.used.append((now, weight))
        self.next_request = now + max(
            weight * seconds / budget for seconds, budget in self.windows
        )

    def feedback(self, headers) -> None:
        letters = {1: "S", 60: "M", 3600: "H", 86400: "D"}
        for seconds, budget in self.windows:
            for unit, letter in sorted(letters.items(), reverse=True):
                if seconds % unit == 0:
                    name = f"X-MBX-USED-WEIGHT-{int(seconds / unit)}{letter}"
                    try:
                        if int(headers.get(name, 0)) >= budget:
                            self.blocked_until = max(
                                self.blocked_until, self.clock() + seconds
                            )
                    except (ValueError, TypeError):
                        pass
                    break


class PublicClient:
    def __init__(
        self,
        session: aiohttp.ClientSession,
        *,
        timeout: float = 10,
        budget: RequestBudget | None = None,
    ):
        self.session, self.timeout = session, timeout
        self.clock = ExchangeClock()
        self.budget = budget or RequestBudget()
        self.lock = asyncio.Lock()
        self.snapshot_lock = asyncio.Lock()
        self.failures = 0

    async def get(
        self, path: str, *, params: dict | None = None, weight: int = 1
    ) -> tuple[dict, float, float]:
        """Return the response and monotonic send and receipt times."""
        if path not in {"/fapi/v1/exchangeInfo", "/fapi/v1/time", "/fapi/v1/depth"}:
            raise ValueError(
                "Only public exchange information, time and depth GETs are permitted"
            )
        async with self.lock:
            await self.budget.reserve(weight)
            sent = time.monotonic()
            try:
                async with self.session.get(
                    REST_URL + path,
                    params=params,
                    timeout=aiohttp.ClientTimeout(total=self.timeout),
                ) as response:
                    self.budget.feedback(response.headers)
                    if response.status != 200:
                        self.failures += 1
                        wait = retry_after(
                            response.headers,
                            120
                            if response.status == 418
                            else min(60, 2 ** min(self.failures, 6)),
                        )
                        self.budget.blocked_until = max(
                            self.budget.blocked_until, self.budget.clock() + wait
                        )
                        raise Unavailable(f"rest_http_{response.status}", wait)
                    # Bound response memory even for malformed/chunked server responses.
                    body = bytearray()
                    async for chunk in response.content.iter_chunked(65536):
                        body.extend(chunk)
                        if len(body) > 8 * 1024 * 1024:
                            raise Unavailable("rest_payload_too_large")
                    received = time.monotonic()
                    payload = json.loads(body)
                    if not isinstance(payload, dict):
                        raise Unavailable("malformed_rest_response")
                    self.failures = 0
                    return payload, sent, received
            except (aiohttp.ClientError, asyncio.TimeoutError, ValueError) as exc:
                if isinstance(exc, Unavailable):
                    raise
                self.failures += 1
                delay = min(60, 2 ** min(self.failures, 6))
                self.budget.blocked_until = max(
                    self.budget.blocked_until, self.budget.clock() + delay
                )
                # Keep the exception class for diagnostics without logging the
                # request, proxy URL or response body.
                raise Unavailable(
                    f"rest_transport_or_json_error_{type(exc).__name__}", delay
                ) from None

    async def exchange_info(self) -> dict:
        payload, _, _ = await self.get("/fapi/v1/exchangeInfo")
        self.budget.configure(payload)
        await self.sync_clock()
        return payload

    async def sync_clock(self) -> None:
        # Prefer a low-latency reading. Never retry HTTP errors or cooldowns.
        readings = []
        for _ in range(3):
            payload, sent, received = await self.get("/fapi/v1/time")
            readings.append((payload.get("serverTime"), sent, received))
            if received - sent <= 0.25:
                break
        self.clock.synchronize(*min(readings, key=lambda r: r[2] - r[1]))

    async def snapshot(self, symbol: str, limit: int, source: str) -> BookView:
        # Keep the same place in the snapshot queue during a cooldown. Release
        # the REST lock between attempts so clock requests can fail fast.
        async with self.snapshot_lock:
            while True:
                try:
                    payload, _, received = await self.get(
                        "/fapi/v1/depth",
                        params={"symbol": symbol, "limit": limit},
                        weight=DEPTH_WEIGHTS[limit],
                    )
                    break
                except Unavailable as exc:
                    if exc.reason not in SNAPSHOT_WAIT_REASONS:
                        raise
                    # Header-based usage feedback may extend Retry-After.
                    wait = max(
                        0.01,
                        exc.retry_after,
                        self.budget.blocked_until - self.budget.clock(),
                    )
                    LOG.warning(
                        "%s snapshot waiting %.1fs for REST (%s)",
                        symbol, wait, exc.reason,
                    )
                    await asyncio.sleep(wait)
        return snapshot_view(
            payload, self.clock.now_ms(received), received, source, limit
        )


@dataclass
class StreamState:
    book: LocalBook | None = None
    reason: str = "initializing"
    updated: asyncio.Event = field(default_factory=asyncio.Event)
    refresh_after: float = 0.0
    awaiting_snapshot: bool = False
    buffer_overflow: bool = False
    # The last received event must be applied before the book can be sampled.
    pending_event: tuple | None = None


@dataclass
class _Refresh:
    task: asyncio.Task[BookView]
    events: deque


class WebSocketFailure(RuntimeError):
    """A failed live feed stops the whole run. Never include exchange payloads."""

    def __init__(self, symbol: str, reason: str):
        super().__init__(f"WebSocket {symbol} failed ({reason})")
        self.symbol = symbol
        self.reason = reason


def _socket_error_detail(error: BaseException) -> str:
    details = [type(error).__name__]
    for attribute in ("winerror", "errno"):
        code = getattr(error, attribute, None)
        if type(code) is int:
            details.append(f"{attribute}={code}")
    return ", ".join(details)


def group_symbols(symbols: list[str], target: int) -> list[tuple[str, ...]]:
    """Balance the subscriptions across a limited number of connections."""
    count = min(
        MAX_CONNECTIONS,
        (len(symbols) + target - 1) // target,
        max(1, len(symbols) // 50),
    )
    return [tuple(symbols[index::count]) for index in range(count)]


class RequestPacer:
    def __init__(self, spacing: float):
        self.spacing = spacing
        self.lock = asyncio.Lock()
        self.next_start = 0.0

    async def reserve(self) -> None:
        async with self.lock:
            while (remaining := self.next_start - time.monotonic()) > 0:
                await asyncio.sleep(remaining)
            self.next_start = time.monotonic() + self.spacing


class Collector:
    def __init__(
        self,
        client: PublicClient,
        symbols: list[str],
        *,
        mode: str = "websocket",
        depth: int = 1000,
        max_age: float = 3,
        stream_timeout: float = 10,
        buffer_limit: int = 64,
        symbols_per_connection: int = DEFAULT_SYMBOLS_PER_CONNECTION,
        socket_groups: dict[tuple[str, ...], int] | None = None,
        connection_slot: Callable[[], Awaitable[None]] | None = None,
    ):
        self.client, self.symbols, self.mode = client, symbols, mode
        self.clock = client.clock
        self.depth, self.max_age = depth, max_age
        self.stream_timeout = stream_timeout
        self.buffer_limit = buffer_limit
        self.group_ids = socket_groups or {}
        self.groups = list(self.group_ids) or group_symbols(symbols, symbols_per_connection)
        self.states = {symbol: StreamState() for symbol in symbols}
        self.coverage_events: dict[str, str] = {}
        self.tasks: list[asyncio.Task] = []
        self._combined_failure: WebSocketFailure | None = None
        self.connection_slot = connection_slot or RequestPacer(CONNECTION_SPACING).reserve
        self.next_refresh = 0.0

    def start(self) -> None:
        if self.mode == "websocket":
            self.tasks = [
                asyncio.create_task(
                    self._stream(group[0])
                    if len(group) == 1
                    else self._combined_stream(self.group_ids.get(group, index), group),
                    name=f"depth:{self._connection_label(self.group_ids.get(group, index), group)}",
                )
                for index, group in enumerate(self.groups, 1)
            ]

    @staticmethod
    def _connection_label(index: int, group: tuple[str, ...]) -> str:
        return group[0] if len(group) == 1 else f"group {index} ({len(group)} symbols)"

    async def _pace_connection(self) -> None:
        await self.connection_slot()

    def _open_socket(self, url: str):
        return self.client.session.ws_connect(
            url,
            autoping=True,
            # aiohttp waits half the heartbeat interval for a pong.
            heartbeat=2 * SOCKET_PONG_TIMEOUT,
            max_msg_size=1024 * 1024,
            timeout=aiohttp.ClientWSTimeout(ws_close=3),
        )

    def _decode_update(self, message) -> tuple[dict, int, float]:
        if message.type == aiohttp.WSMsgType.ERROR:
            if isinstance(message.data, asyncio.TimeoutError):
                raise Unavailable("websocket_heartbeat_timeout")
            raise Unavailable("websocket_transport_error")
        if message.type in {
            aiohttp.WSMsgType.CLOSE, aiohttp.WSMsgType.CLOSING, aiohttp.WSMsgType.CLOSED
        }:
            raise Unavailable("websocket_closed")
        if message.type != aiohttp.WSMsgType.TEXT:
            raise Unavailable("unexpected_websocket_message")
        try:
            data = json.loads(message.data)
        except (ValueError, TypeError):
            raise Unavailable("malformed_websocket_json") from None
        if not isinstance(data, dict):
            raise Unavailable("malformed_delta")
        received = time.monotonic()
        return data, self.clock.now_ms(received), received

    async def _read(
        self, ws, queue: asyncio.Queue, state: StreamState | None = None
    ) -> None:
        try:
            async for message in ws:
                event = self._decode_update(message)
                if state is not None:
                    state.pending_event = event
                try:
                    queue.put_nowait(event)
                except asyncio.QueueFull:
                    if state is not None and state.awaiting_snapshot:
                        # A fresh snapshot supersedes old pre-snapshot events.
                        # Retain a bounded tail and verify alignment before use.
                        queue.get_nowait()
                        queue.put_nowait(event)
                        continue
                    # aiohttp can deliver many already-buffered frames without
                    # yielding. Give the consumer time to make room, preserving
                    # the original receipt timestamp and every sequence ID.
                    try:
                        await asyncio.wait_for(
                            queue.put(event), timeout=min(self.max_age, self.stream_timeout)
                        )
                    except asyncio.TimeoutError:
                        if state is not None:
                            state.reason = "coverage_rebuilding"
                        raise Unavailable("websocket_buffer_overflow") from None
            raise Unavailable("websocket_closed")
        except (aiohttp.ClientError, OSError) as exc:
            raise Unavailable("websocket_transport_error") from exc
        finally:
            # Invalidate synchronously with reader failure, before another sampler
            # task can run, even if queued messages have yet to be consumed.
            if state is not None:
                state.book = None
                state.pending_event = None
                if state.reason not in {"renewing", "coverage_rebuilding"}:
                    state.reason = "websocket_reader_stopped"

    async def _next(
        self, queue: asyncio.Queue, reader: asyncio.Task | None, timeout: float | None
    ):
        if reader is None:
            # The combined socket supervisor cancels its book workers on loss.
            return await queue.get()
        if reader.done():
            await reader
        if not queue.empty():
            return queue.get_nowait()
        return await self._while_reading(queue.get(), reader, timeout)

    @staticmethod
    async def _while_reading(operation, reader: asyncio.Task, timeout=None):
        # A dead socket must also interrupt a pending initialization snapshot.
        pending = asyncio.create_task(operation)
        try:
            done, _ = await asyncio.wait(
                {pending, reader},
                timeout=timeout,
                return_when=asyncio.FIRST_COMPLETED,
            )
            if reader in done:
                await reader  # Fail closed even if the queue still holds old events.
                raise Unavailable("websocket_closed")
            if pending not in done:
                raise Unavailable("websocket_timeout")
            return pending.result()
        finally:
            pending.cancel()
            await asyncio.gather(pending, return_exceptions=True)

    def _finish_refresh(
        self, symbol: str, book: LocalBook, refresh: _Refresh, now: float
    ) -> LocalBook | None:
        """Keep the live book on failure. None means the stream is catching up."""
        try:
            snapshot = refresh.task.result()
            if now - snapshot.receipt_monotonic > self.stream_timeout:
                raise Unavailable("refresh_timeout")
            if snapshot.update_id > book.last_id:
                return None
            candidate = book.refreshed(snapshot, symbol, refresh.events)
            candidate.view().validate(self.clock.now_ms(now), now, self.max_age)
        except Unavailable as exc:
            LOG.warning("%s skipped depth refresh (%s)", symbol, exc.reason)
            return book
        LOG.info("%s depth refreshed at update %d", symbol, candidate.last_id)
        return candidate

    async def _consume_book(
        self, symbol: str, queue: asyncio.Queue, reader: asyncio.Task | None = None
    ) -> None:
        state = self.states[symbol]
        refresh = None
        try:
            if state.reason == "connection_reconnecting":
                return
            # A quiet symbol can wait indefinitely for its first update.
            # The reader independently checks the socket heartbeat.
            if state.reason != "coverage_rebuilding":
                state.reason = "waiting_for_depth"
            state.buffer_overflow = False
            state.awaiting_snapshot = True
            try:
                first_event = await self._next(queue, reader, None)
                if state.reason == "connection_reconnecting":
                    return
                if state.reason != "coverage_rebuilding":
                    state.reason = "snapshot_pending"
                request = self.client.snapshot(symbol, self.depth, "rest_initialization")
                if reader is None:
                    snapshot = await request
                else:
                    snapshot = await self._while_reading(request, reader)
            finally:
                state.awaiting_snapshot = False
            if state.reason == "connection_reconnecting":
                return
            if state.reason != "coverage_rebuilding":
                state.reason = "synchronizing"
            book = LocalBook(snapshot, self.depth)
            event = first_event
            while True:
                if state.reason == "connection_reconnecting":
                    return
                if reader is not None and reader.done():
                    await reader
                now = time.monotonic()
                if state.buffer_overflow:
                    raise Unavailable("websocket_buffer_overflow")
                changed = book.apply(event[0], symbol, event[1], event[2])
                if event is state.pending_event:
                    state.pending_event = None
                if refresh is not None and changed:
                    refresh.events.append(event)
                if not queue.empty():
                    # Replay all buffered deltas in sequence before publishing.
                    # Earlier buffered events can legitimately be old after
                    # REST initialization or a scheduling delay; freshness is
                    # enforced on the final view when it is sampled.
                    event = queue.get_nowait()
                    continue
                if book.synchronized and state.pending_event is None:
                    if refresh is not None and refresh.task.done():
                        updated = self._finish_refresh(symbol, book, refresh, now)
                        if updated is not None:
                            book, refresh = updated, None
                    if (
                        refresh is None
                        and now >= state.refresh_after
                        and now >= self.next_refresh
                        and book.needs_refresh()
                    ):
                        state.refresh_after = now + REFRESH_COOLDOWN
                        self.next_refresh = now + REFRESH_SPACING
                        # Include the trigger in case the snapshot ends at
                        # its update ID. Only retain events during a refresh.
                        refresh = _Refresh(
                            asyncio.create_task(
                                self.client.snapshot(symbol, self.depth, "rest_refresh")
                            ),
                            deque([event], maxlen=self.buffer_limit),
                        )
                    # apply() already validates changed levels, sequence and
                    # coverage. Sorting and revalidating the entire book on
                    # each 100 ms update starves the other symbol readers.
                    if state.reason == "coverage_rebuilding":
                        self.coverage_events.pop(symbol, None)
                        LOG.info("%s order book rebuilt and synchronized", symbol)
                    state.book, state.reason = book, "ok"
                    state.updated.set()
                event = await self._next(queue, reader, None)
        finally:
            state.book = None
            if refresh is not None:
                refresh.task.cancel()
                await asyncio.gather(refresh.task, return_exceptions=True)

    def _mark_rebuilding(self, symbol: str, reason: str) -> str:
        state = self.states[symbol]
        state.book, state.reason = None, "coverage_rebuilding"
        state.updated.set()
        self.coverage_events[symbol] = reason
        LOG.warning("%s rebuilding order book (%s)", symbol, reason)
        return state.reason

    async def _connection(self, symbol: str) -> str:
        await self._pace_connection()
        state = self.states[symbol]
        async with self._open_socket(WS_URL + symbol.lower() + "@depth@100ms") as ws:
            queue = asyncio.Queue(maxsize=self.buffer_limit)
            reader = asyncio.create_task(self._read(ws, queue, state))
            try:
                await asyncio.wait_for(
                    self._consume_book(symbol, queue, reader), timeout=SOCKET_LIFETIME
                )
                raise Unavailable("websocket_closed")
            except asyncio.TimeoutError:
                state.reason = "renewing"
                return state.reason
            except Unavailable as exc:
                if exc.reason not in REBUILD_ERRORS:
                    raise
                return self._mark_rebuilding(symbol, exc.reason)
            finally:
                reader.cancel()
                await asyncio.gather(reader, return_exceptions=True)

    async def _stream(self, symbol: str) -> None:
        rebuilds = deque(maxlen=MAX_REBUILDS_PER_MINUTE)
        try:
            while True:
                reason = await asyncio.wait_for(
                    self._connection(symbol), timeout=24 * 3600
                )
                if reason == "renewing":
                    continue
                if reason != "coverage_rebuilding":
                    raise Unavailable("websocket_closed")
                await self._pace_rebuild(symbol, rebuilds)
        except Unavailable as exc:
            raise WebSocketFailure(symbol, exc.reason) from exc
        except aiohttp.WSServerHandshakeError as exc:
            raise WebSocketFailure(symbol, f"handshake_http_{exc.status}") from exc
        except asyncio.TimeoutError as exc:
            raise WebSocketFailure(symbol, "websocket_timeout") from exc
        except Exception as exc:
            raise WebSocketFailure(symbol, type(exc).__name__) from exc

    async def _pace_rebuild(self, symbol: str, rebuilds: deque) -> None:
        if len(rebuilds) == MAX_REBUILDS_PER_MINUTE:
            delay = rebuilds[0] + 60 - time.monotonic()
            if delay > 0:
                LOG.warning("%s delaying book rebuild by %.1fs", symbol, delay)
                await asyncio.sleep(delay)
        rebuilds.append(time.monotonic())

    async def _read_combined(
        self, ws, label: str, streams: dict[str, str], queues: dict[str, asyncio.Queue]
    ) -> tuple[str, float]:
        frames = 0
        socket_error = None
        try:
            async for message in ws:
                if message.type == aiohttp.WSMsgType.ERROR:
                    if not isinstance(message.data, Exception):
                        raise Unavailable("unexpected_websocket_error")
                    socket_error = message.data
                    break
                envelope, receipt_ms, received = self._decode_update(message)
                stream, data = envelope.get("stream"), envelope.get("data")
                if not isinstance(stream, str) or not isinstance(data, dict):
                    raise Unavailable("malformed_combined_message")
                symbol = streams.get(stream)
                if symbol is None or data.get("s") != symbol:
                    raise Unavailable("wrong_stream")
                queue = queues[symbol]
                state = self.states[symbol]
                if queue.full():
                    # Keep the newest updates for a fresh snapshot. A book that
                    # lost an update is invalid until that snapshot is aligned.
                    queue.get_nowait()
                    if not state.awaiting_snapshot and not state.buffer_overflow:
                        state.buffer_overflow = True
                        self._mark_rebuilding(symbol, "websocket_buffer_overflow")
                event = (data, receipt_ms, received)
                state.pending_event = event
                queue.put_nowait(event)
                frames += 1
                if frames == 32:
                    # aiohttp may already have many frames buffered. Let the
                    # book workers run before draining another batch.
                    frames = 0
                    await asyncio.sleep(0)
        except Unavailable as exc:
            if exc.reason != "websocket_closed":
                self._combined_failure = WebSocketFailure(label, exc.reason)
                raise self._combined_failure from exc
        except (aiohttp.ClientError, aiohttp.WebSocketError, OSError) as exc:
            socket_error = exc

        # aiohttp's iterator stops on close frames. Read its saved details
        # before leaving the socket context and discarding the old books.
        if socket_error is None and hasattr(ws, "exception"):
            socket_error = ws.exception()
        delay = None
        if socket_error is None:
            code = getattr(ws, "close_code", None)
            close_detail = f"code {code}" if code is not None else "no close code"
            reason = f"websocket_closed, {close_detail}"
            if code in RETRYABLE_CLOSE_CODES:
                delay = SOCKET_RECONNECT_DELAY
        elif isinstance(socket_error, asyncio.TimeoutError):
            reason = "websocket_heartbeat_timeout"
        elif isinstance(socket_error, aiohttp.WebSocketError):
            reason = f"websocket_protocol_error, code {socket_error.code}"
        else:
            reason = f"websocket_transport_error, {_socket_error_detail(socket_error)}"
            if isinstance(socket_error, (aiohttp.ClientConnectionError, OSError)) and (
                not isinstance(socket_error, (aiohttp.ClientSSLError, ssl.SSLError))
            ):
                delay = SOCKET_TRANSPORT_RECONNECT_DELAY

        if delay is None:
            self._combined_failure = WebSocketFailure(label, reason)
            raise self._combined_failure from socket_error
        for symbol in streams.values():
            state = self.states[symbol]
            state.book, state.pending_event = None, None
            state.reason = "connection_reconnecting"
            state.updated.set()
        return reason, delay

    async def _combined_book(self, symbol: str, queue: asyncio.Queue) -> None:
        rebuilds = deque(maxlen=MAX_REBUILDS_PER_MINUTE)
        while True:
            try:
                await self._consume_book(symbol, queue)
                if self.states[symbol].reason == "connection_reconnecting":
                    return
                raise Unavailable("worker_stopped")
            except Unavailable as exc:
                if exc.reason not in REBUILD_ERRORS:
                    self._combined_failure = WebSocketFailure(symbol, exc.reason)
                    raise self._combined_failure from exc
                if self.coverage_events.get(symbol) != exc.reason:
                    self._mark_rebuilding(symbol, exc.reason)
            await self._pace_rebuild(symbol, rebuilds)

    async def _combined_stream(self, index: int, group: tuple[str, ...]) -> None:
        label = self._connection_label(index, group)
        streams = {symbol.lower() + "@depth@100ms": symbol for symbol in group}
        url = COMBINED_WS_URL + "/".join(streams)
        reconnect_allowed_at = 0.0
        reconnect_delay = None
        try:
            while True:
                await self._pace_connection()
                async with self._open_socket(url) as ws:
                    if reconnect_delay is not None:
                        LOG.info("WebSocket %s reconnected. Synchronizing its books.", label)
                        for symbol in group:
                            self.states[symbol].reason = "waiting_for_depth"
                        reconnect_delay = None
                    queues = {
                        symbol: asyncio.Queue(maxsize=self.buffer_limit)
                        for symbol in group
                    }
                    reader = asyncio.create_task(
                        self._read_combined(ws, label, streams, queues)
                    )
                    books = [
                        asyncio.create_task(
                            self._combined_book(symbol, queues[symbol]),
                            name=f"book:{symbol}",
                        )
                        for symbol in group
                    ]
                    tasks = [reader, *books]
                    try:
                        done, _ = await asyncio.wait(
                            tasks,
                            timeout=SOCKET_LIFETIME,
                            return_when=asyncio.FIRST_COMPLETED,
                        )
                        if done:
                            for symbol, worker in zip(group, books):
                                if worker in done:
                                    worker.result()
                                    if reader not in done:
                                        raise WebSocketFailure(symbol, "worker_stopped")
                            reason, reconnect_delay = reader.result()
                            now = time.monotonic()
                            if now < reconnect_allowed_at:
                                self._combined_failure = WebSocketFailure(
                                    label, f"{reason}, reconnect limit reached"
                                )
                                raise self._combined_failure
                            reconnect_allowed_at = now + SOCKET_RECONNECT_WINDOW
                            LOG.warning(
                                "WebSocket %s interrupted (%s). Reconnecting after %gs.",
                                label, reason, reconnect_delay,
                            )
                            for symbol in group:
                                self.coverage_events.pop(symbol, None)
                        else:
                            LOG.info("Renewing WebSocket %s", label)
                            for symbol in group:
                                self.states[symbol].reason = "renewing"
                                self.coverage_events.pop(symbol, None)
                    finally:
                        for symbol in group:
                            self.states[symbol].book = None
                            self.states[symbol].pending_event = None
                        for task in tasks:
                            task.cancel()
                        await asyncio.gather(*tasks, return_exceptions=True)
                if reconnect_delay is not None:
                    await asyncio.sleep(reconnect_delay)
        except Unavailable as exc:
            raise WebSocketFailure(label, exc.reason) from exc
        except aiohttp.WSServerHandshakeError as exc:
            raise WebSocketFailure(label, f"handshake_http_{exc.status}") from exc
        except asyncio.TimeoutError as exc:
            raise WebSocketFailure(label, "websocket_timeout") from exc
        except WebSocketFailure:
            raise
        except (aiohttp.ClientConnectionError, OSError) as exc:
            detail = _socket_error_detail(exc)
            reason = (
                f"websocket_reconnect_failed, {detail}"
                if reconnect_delay is not None
                else detail
            )
            raise WebSocketFailure(label, reason) from exc
        except Exception as exc:
            raise WebSocketFailure(label, type(exc).__name__) from exc

    async def warmup(self, seconds: float, *, total_connections: int | None = None) -> None:
        if self.mode != "websocket" or not self.symbols:
            return
        # A paced connection still waiting for its turn has not failed.
        stagger = max(0, (total_connections or len(self.groups)) - 1) * CONNECTION_SPACING
        LOG.info(
            "Starting %d WebSockets for %d symbols. Connection pacing takes about %.0fs. "
            "Allowing another %gs for synchronization before the first sample.",
            len(self.groups),
            len(self.symbols),
            stagger,
            seconds,
        )
        await self._wait_for_books(seconds + stagger)

    async def _wait_for_books(self, seconds: float) -> None:
        started = time.monotonic()
        deadline = started + seconds
        next_report = started + 15
        while True:
            self.check_tasks()
            now = time.monotonic()
            remaining = deadline - now
            # Only require the connection to open by the warmup deadline.
            # Books that are still aligning or rebuilding can finish later.
            for missing, state in self.states.items():
                if state.book is not None:
                    continue
                if (
                    remaining <= 0
                    and (
                        state.awaiting_snapshot
                        or state.reason in {
                            "synchronizing",
                            "coverage_rebuilding",
                            "waiting_for_depth",
                            "snapshot_pending",
                            "renewing",
                            "connection_reconnecting",
                        }
                    )
                ):
                    continue
                break
            else:
                return
            if remaining <= 0:
                raise WebSocketFailure(missing, "synchronization_timeout")
            if now >= next_report:
                LOG.info(
                    "Order books ready %d/%d after %.0fs. Next pending market is %s.",
                    sum(state.book is not None for state in self.states.values()),
                    len(self.states),
                    now - started,
                    missing,
                )
                next_report = now + 15
            await asyncio.sleep(min(0.05, remaining))

    def check_tasks(self) -> None:
        if self._combined_failure is not None:
            raise self._combined_failure
        for index, (group, task) in enumerate(zip(self.groups, self.tasks), 1):
            if task.done():
                if not task.cancelled():
                    task.result()
                raise WebSocketFailure(
                    self._connection_label(self.group_ids.get(group, index), group),
                    "worker_stopped",
                )

    async def wait_interval(self, seconds: float) -> None:
        """Wake on the first failed worker, even during a long sampling interval."""
        if not self.tasks:
            await asyncio.sleep(seconds)
            return
        await asyncio.wait(
            self.tasks, timeout=seconds, return_when=asyncio.FIRST_COMPLETED
        )
        self.check_tasks()

    async def _wait_for_update(self, symbol: str, deadline: float) -> bool:
        # Any failed worker must also interrupt a pending sample on a quiet feed.
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return False
        updated = self.states[symbol].updated
        updated.clear()
        update = asyncio.create_task(updated.wait())
        try:
            await asyncio.wait(
                [update, *self.tasks],
                timeout=remaining,
                return_when=asyncio.FIRST_COMPLETED,
            )
            self.check_tasks()
            return update.done()
        finally:
            update.cancel()
            await asyncio.gather(update, return_exceptions=True)

    async def observation(
        self, symbol: str, *, fresh_until: float | None = None
    ) -> tuple[BookView | None, str, str | None]:
        if self.mode == "rest":
            try:
                snapshot = await self.client.snapshot(symbol, self.depth, "rest")
                return snapshot, "rest", None
            except Unavailable as exc:
                return None, "rest", exc.reason
        state = self.states[symbol]
        while True:
            self.check_tasks()
            if state.book is None and state.reason in {
                "coverage_rebuilding", "connection_reconnecting"
            }:
                return None, "websocket", state.reason
            if state.book is None and state.reason == "waiting_for_depth":
                return None, "websocket", "waiting_for_depth"
            if state.book is None and (
                state.awaiting_snapshot or state.reason in {"synchronizing", "renewing"}
            ):
                return None, "websocket", "snapshot_pending"
            if state.book is None:
                reason = state.reason if state.reason != "ok" else "missing_book"
                raise WebSocketFailure(symbol, reason)
            if state.pending_event is not None:
                if fresh_until is None:
                    fresh_until = time.monotonic() + self.stream_timeout
                if not await self._wait_for_update(symbol, fresh_until):
                    return None, "websocket", "buffer_draining"
                continue
            view = state.book.view()
            now = time.monotonic()
            try:
                age = view.validate(
                    self.clock.now_ms(now), now, self.max_age, allow_quiet=True
                )
            except Unavailable as exc:
                if exc.reason != "stale_book":
                    raise WebSocketFailure(symbol, exc.reason) from exc
                age = None
            if age is not None and age <= self.max_age * 1000:
                return view, "websocket", None
            if fresh_until is None:
                fresh_until = now + self.stream_timeout
            if now >= fresh_until:
                if age is None:
                    LOG.warning(
                        "%s book update %d arrived %.1fs after its event time. "
                        "Sample unavailable (stale_book).",
                        symbol,
                        view.update_id,
                        (view.receipt_ms - view.event_ms) / 1000
                        if view.event_ms is not None
                        else now - view.receipt_monotonic,
                    )
                    return None, "websocket", "stale_book"
                LOG.info(
                    "%s quiet market. Sampling last synchronized book (age %.1fs).",
                    symbol, age / 1000,
                )
                return view, "websocket", None
            # Recheck stream health and book validity after waiting.
            await self._wait_for_update(symbol, fresh_until)

    async def close(self) -> None:
        for task in self.tasks:
            task.cancel()
        await asyncio.gather(*self.tasks, return_exceptions=True)
        for state in self.states.values():
            state.book = None
