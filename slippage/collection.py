"""Bounded asynchronous public market-data collection. Only GET endpoints exist."""

from __future__ import annotations

import asyncio
from collections import deque
from dataclasses import dataclass
from email.utils import parsedate_to_datetime
import json
import logging
import math
import random
import time

import aiohttp

from .book import LocalBook
from .model import BookView, Unavailable, snapshot_view

LOG = logging.getLogger(__name__)
REST_URL = "https://fapi.binance.com"
WS_URL = "wss://fstream.binance.com/public/ws/"
DEPTH_WEIGHTS = {5: 2, 10: 2, 20: 2, 50: 2, 100: 5, 500: 10, 1000: 20}


def utc_ms() -> int:
    return time.time_ns() // 1_000_000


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
        self.budget = budget or RequestBudget()
        self.lock = asyncio.Lock()
        self.failures = 0

    async def get(
        self, path: str, *, params: dict | None = None, weight: int = 1
    ) -> tuple:
        if path not in {"/fapi/v1/exchangeInfo", "/fapi/v1/depth"}:
            raise ValueError(
                "Only public exchange information and depth GETs are permitted"
            )
        async with self.lock:
            await self.budget.reserve(weight)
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
                    receipt, monotonic = utc_ms(), time.monotonic()
                    payload = json.loads(body)
                    if not isinstance(payload, dict):
                        raise Unavailable("malformed_rest_response")
                    self.failures = 0
                    return payload, receipt, monotonic
            except (aiohttp.ClientError, asyncio.TimeoutError, ValueError) as exc:
                if isinstance(exc, Unavailable):
                    raise
                self.failures += 1
                delay = min(60, 2 ** min(self.failures, 6))
                self.budget.blocked_until = max(
                    self.budget.blocked_until, self.budget.clock() + delay
                )
                raise Unavailable("rest_transport_or_json_error", delay) from None

    async def exchange_info(self) -> dict:
        payload, _, _ = await self.get("/fapi/v1/exchangeInfo")
        self.budget.configure(payload)
        return payload

    async def snapshot(self, symbol: str, limit: int, source: str) -> BookView:
        payload, receipt, monotonic = await self.get(
            "/fapi/v1/depth",
            params={"symbol": symbol, "limit": limit},
            weight=DEPTH_WEIGHTS[limit],
        )
        return snapshot_view(payload, receipt, monotonic, source, limit)


@dataclass
class StreamState:
    book: LocalBook | None = None
    reason: str = "initializing"


class Collector:
    def __init__(
        self,
        client: PublicClient,
        symbols: list[str],
        *,
        mode: str = "websocket",
        depth: int = 1000,
        max_age: float = 3,
        fallback_interval: float = 5,
        stream_timeout: float = 10,
        buffer_limit: int = 64,
    ):
        self.client, self.symbols, self.mode = client, symbols, mode
        self.depth, self.max_age = depth, max_age
        self.fallback_interval, self.stream_timeout = fallback_interval, stream_timeout
        self.buffer_limit = buffer_limit
        self.states = {symbol: StreamState() for symbol in symbols}
        self.last_fallback: dict[str, float] = {}
        self.tasks: list[asyncio.Task] = []
        self.connection_lock = asyncio.Lock()
        self.next_connection = 0.0

    def start(self) -> None:
        if self.mode == "websocket":
            self.tasks = [
                asyncio.create_task(self._stream(symbol), name=f"depth:{symbol}")
                for symbol in self.symbols
            ]

    async def _read(
        self, ws, queue: asyncio.Queue, state: StreamState | None = None
    ) -> None:
        try:
            async for message in ws:
                if message.type != aiohttp.WSMsgType.TEXT:
                    raise Unavailable("websocket_closed")
                try:
                    data = json.loads(message.data)
                except (ValueError, TypeError):
                    raise Unavailable("malformed_websocket_json") from None
                if not isinstance(data, dict):
                    raise Unavailable("malformed_delta")
                try:
                    queue.put_nowait((data, utc_ms(), time.monotonic()))
                except asyncio.QueueFull:
                    raise Unavailable("websocket_buffer_overflow") from None
            raise Unavailable("websocket_closed")
        except (aiohttp.ClientError, OSError) as exc:
            raise Unavailable("websocket_transport_error") from exc
        finally:
            # Invalidate synchronously with reader failure, before another sampler
            # task can run, even if queued messages have yet to be consumed.
            if state is not None:
                state.book = None
                state.reason = "websocket_reader_stopped"

    async def _next(self, queue: asyncio.Queue, reader: asyncio.Task):
        if reader.done():
            await reader
        if not queue.empty():
            return queue.get_nowait()
        getter = asyncio.create_task(queue.get())
        try:
            done, _ = await asyncio.wait(
                {getter, reader},
                timeout=self.stream_timeout,
                return_when=asyncio.FIRST_COMPLETED,
            )
            if reader in done:
                await reader  # Fail closed even if the queue still holds old events.
            if getter not in done:
                raise Unavailable("websocket_timeout")
            return getter.result()
        finally:
            getter.cancel()
            await asyncio.gather(getter, return_exceptions=True)

    async def _connection(self, symbol: str) -> None:
        # A process-wide connection pace keeps even repeated failures below 300/5min.
        async with self.connection_lock:
            while time.monotonic() < self.next_connection:
                await asyncio.sleep(self.next_connection - time.monotonic())
            self.next_connection = time.monotonic() + 1.1
        state = self.states[symbol]
        async with self.client.session.ws_connect(
            WS_URL + symbol.lower() + "@depth@100ms",
            autoping=True,
            max_msg_size=1024 * 1024,
            timeout=aiohttp.ClientWSTimeout(ws_close=3),
        ) as ws:
            queue = asyncio.Queue(maxsize=self.buffer_limit)
            reader = asyncio.create_task(self._read(ws, queue, state))
            try:
                # Start buffering before requesting the REST snapshot.
                first_event = await self._next(queue, reader)
                snapshot = await self.client.snapshot(
                    symbol, self.depth, "rest_initialization"
                )
                book = LocalBook(snapshot, self.depth)
                event = first_event
                started = time.monotonic()
                while True:
                    if reader.done():
                        await reader
                    if time.monotonic() - started > 23 * 3600:
                        raise Unavailable("scheduled_reconnect")
                    book.apply(event[0], symbol, event[1], event[2])
                    if not queue.empty():
                        # Replay all buffered deltas in sequence before publishing.
                        # Earlier buffered events can legitimately be old after
                        # REST initialization or a scheduling delay; freshness is
                        # enforced on the final view when it is sampled.
                        event = queue.get_nowait()
                        continue
                    if book.synchronized:
                        # apply() already validates changed levels, sequence and
                        # coverage. Sorting and revalidating the entire book on
                        # each 100 ms update starves the other symbol readers.
                        state.book, state.reason = book, "ok"
                    event = await self._next(queue, reader)
            finally:
                state.book = None
                reader.cancel()
                await asyncio.gather(reader, return_exceptions=True)

    async def _stream(self, symbol: str) -> None:
        failures = 0
        while True:
            self.states[symbol].book = None
            started = time.monotonic()
            try:
                await asyncio.wait_for(self._connection(symbol), timeout=24 * 3600)
            except (
                Unavailable,
                aiohttp.ClientError,
                OSError,
                asyncio.TimeoutError,
            ) as exc:
                reason = (
                    exc.reason
                    if isinstance(exc, Unavailable)
                    else "websocket_transport_error"
                )
                self.states[symbol] = StreamState(reason=reason)
                failures = (
                    1 if time.monotonic() - started > 60 else min(failures + 1, 6)
                )
                server_wait = (
                    retry_after(exc.headers or {}, 120 if exc.status == 418 else 2)
                    if isinstance(exc, aiohttp.WSServerHandshakeError)
                    else 0
                )
                if isinstance(exc, aiohttp.WSServerHandshakeError) and exc.status in {
                    418,
                    429,
                }:
                    # Retry-After applies to the IP, not only this symbol's task.
                    self.next_connection = max(
                        self.next_connection, time.monotonic() + server_wait
                    )
                    self.client.budget.blocked_until = max(
                        self.client.budget.blocked_until,
                        self.client.budget.clock() + server_wait,
                    )
                delay = max(
                    getattr(exc, "retry_after", 0), server_wait, min(60, 2**failures)
                )
                LOG.warning(
                    "%s websocket unavailable: %s; reconnect in %.1fs",
                    symbol,
                    reason,
                    delay,
                )
                await asyncio.sleep(delay + random.uniform(0, 0.5))

    async def warmup(self, seconds: float) -> None:
        deadline = time.monotonic() + seconds
        while self.mode == "websocket" and time.monotonic() < deadline:
            self.check_tasks()
            if all(s.book is not None for s in self.states.values()):
                return
            await asyncio.sleep(0.05)

    def check_tasks(self) -> None:
        for task in self.tasks:
            if task.done() and not task.cancelled():
                task.result()  # Unexpected programming errors must stop the collector.
                raise RuntimeError("Websocket worker stopped unexpectedly")

    async def observation(self, symbol: str) -> tuple[BookView | None, str, str | None]:
        self.check_tasks()
        state = self.states[symbol]
        if self.mode == "websocket" and state.book is not None:
            view = state.book.view()
            try:
                view.validate(utc_ms(), time.monotonic(), self.max_age)
                return view, "websocket", None
            except Unavailable as exc:
                state.reason = exc.reason
        source = "rest" if self.mode == "rest" else "rest_fallback"
        if self.mode == "websocket":
            now = time.monotonic()
            if now - self.last_fallback.get(symbol, -math.inf) < self.fallback_interval:
                return None, "websocket", state.reason + ":fallback_throttled"
            self.last_fallback[symbol] = now
        try:
            view = await self.client.snapshot(symbol, self.depth, source)
            return view, source, None
        except Unavailable as exc:
            return None, source, exc.reason

    async def close(self) -> None:
        for task in self.tasks:
            task.cancel()
        await asyncio.gather(*self.tasks, return_exceptions=True)
        for state in self.states.values():
            state.book = None
