"""Run groups of order books in separate processes behind one REST client."""

from __future__ import annotations

import asyncio
import logging
import multiprocessing
import signal
from argparse import Namespace
from dataclasses import dataclass, field
from multiprocessing.connection import Connection

import aiohttp

from . import collection
from .collection import Collector, ExchangeClock, PublicClient, RequestPacer, WebSocketFailure
from .model import MarketRules, Unavailable, UnavailableMarket
from .sampling import SampleCycle, sample_markets

LOG = logging.getLogger(__name__)


def _poll_message(connection: Connection):
    if connection.poll(0.2):
        return connection.recv()
    return None


class _Channel:
    """One reader and serialized writes on a private pipe, including on Windows."""

    def __init__(self, connection: Connection):
        self.connection = connection
        self.write_lock = asyncio.Lock()

    async def receive(self):
        while (message := await asyncio.to_thread(_poll_message, self.connection)) is None:
            pass
        return message

    async def send(self, *message) -> None:
        async with self.write_lock:
            write = asyncio.create_task(asyncio.to_thread(self.connection.send, message))
            try:
                await asyncio.shield(write)
            except asyncio.CancelledError:
                # A second write must not overlap an in-flight pipe write.
                await asyncio.gather(write, return_exceptions=True)
                raise


@dataclass
class _Settings:
    groups: dict[tuple[str, ...], int]
    markets: list[MarketRules]
    connections: int
    args: Namespace
    reference_ms: float | None


class _WorkerClient:
    """Use the worker's socket session and ask the coordinator for REST snapshots."""

    def __init__(self, channel: _Channel, session, reference_ms: float | None):
        self.channel = channel
        self.session = session
        self.clock = ExchangeClock()
        self.clock.adopt_reference(reference_ms)
        self.pending: dict[int, asyncio.Future] = {}
        self.commands = asyncio.Queue(maxsize=1)
        self.next_request = 0
        self.stopping = False

    async def _request(self, kind: str, *payload):
        self.next_request += 1
        request_id = self.next_request
        reply = asyncio.get_running_loop().create_future()
        self.pending[request_id] = reply
        try:
            await self.channel.send(kind, request_id, *payload)
            return await reply
        except asyncio.CancelledError:
            if not self.stopping:
                await self.channel.send("cancel", request_id)
            raise
        finally:
            self.pending.pop(request_id, None)

    async def snapshot(self, symbol: str, limit: int, source: str):
        return await self._request("snapshot", symbol, limit, source)

    async def connection_slot(self) -> None:
        await self._request("connection_slot")

    async def listen(self) -> None:
        try:
            while True:
                kind, *payload = await self.channel.receive()
                if kind == "stop":
                    return
                if kind == "sample":
                    self.commands.put_nowait(payload)
                    continue
                if kind != "reply":
                    raise RuntimeError("Unexpected command from the coordinator")
                request_id, value, error = payload
                reply = self.pending.get(request_id)
                if reply is None or reply.done():
                    continue
                if error is None:
                    reply.set_result(value)
                else:
                    reply.set_exception(Unavailable(*error))
        finally:
            self.stopping = True


class _WorkerLogs(logging.Handler):
    def __init__(self, channel: _Channel):
        super().__init__()
        self.channel = channel
        self.records = asyncio.Queue(maxsize=256)

    def emit(self, record: logging.LogRecord) -> None:
        try:
            self.records.put_nowait((record.levelno, record.getMessage()))
        except asyncio.QueueFull:
            # Network and sampling work must not wait on logging.
            pass

    async def forward(self) -> None:
        while True:
            await self.channel.send("log", *await self.records.get())


async def _serve_worker(channel: _Channel, settings: _Settings) -> None:
    args = settings.args
    logger = logging.getLogger("slippage")
    logs = _WorkerLogs(channel)
    logger.setLevel(logging.INFO)
    logger.addHandler(logs)
    try:
        async with aiohttp.ClientSession(
            timeout=aiohttp.ClientTimeout(total=args.timeout), trust_env=True
        ) as session:
            client = _WorkerClient(channel, session, settings.reference_ms)
            collector = Collector(
                client,
                [market.symbol for market in settings.markets],
                depth=args.depth,
                max_age=args.max_book_age,
                stream_timeout=args.timeout,
                socket_groups=settings.groups,
                connection_slot=client.connection_slot,
            )

            async def sample_loop() -> None:
                await collector.warmup(args.warmup, total_connections=settings.connections)
                await channel.send("ready")
                while True:
                    cycle, reference_ms, optimax = await client.commands.get()
                    client.clock.adopt_reference(reference_ms)
                    async for row in sample_markets(
                        collector, settings.markets, args, cycle, optimax=optimax
                    ):
                        await channel.send("rows", cycle.id, *row)
                    await channel.send("done", cycle.id)

            async def monitor() -> None:
                while True:
                    await collector.wait_interval(3600)

            collector.start()
            tasks = [
                asyncio.create_task(operation())
                for operation in (client.listen, sample_loop, monitor, logs.forward)
            ]
            try:
                done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
                for task in tasks:
                    if task in done:
                        task.result()
            finally:
                client.stopping = True
                for task in tasks:
                    task.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)
                await collector.close()
    finally:
        logger.removeHandler(logs)


def worker_entry(connection: Connection, settings: _Settings) -> None:
    # The parent owns the terminal and flushes SQLite on Ctrl+C.
    signal.signal(signal.SIGINT, signal.SIG_IGN)

    async def run() -> None:
        channel = _Channel(connection)
        try:
            await _serve_worker(channel, settings)
        except WebSocketFailure as exc:
            await channel.send("fatal", exc.symbol, exc.reason)
        except (EOFError, BrokenPipeError, ConnectionResetError):
            pass  # The coordinator has already closed the pipe.
        except Exception as exc:
            await channel.send("fatal", None, type(exc).__name__)

    try:
        asyncio.run(run())
    except (EOFError, OSError):
        pass
    finally:
        connection.close()


@dataclass
class _Worker:
    index: int
    symbols: set[str]
    process: multiprocessing.Process
    channel: _Channel
    listener: asyncio.Task | None = None
    requests: dict[int, asyncio.Task] = field(default_factory=dict)


class ParallelCollector:
    """Coordinate book workers. Only this process accesses REST and SQLite."""

    def __init__(self, client: PublicClient, markets: list[MarketRules], groups, args):
        self.client = client
        self.clock = client.clock
        self.args = args
        self.groups = list(enumerate(groups, 1))
        self.market_rules = {market.symbol: market for market in markets}
        self.workers: list[_Worker] = []
        self.events = asyncio.Queue(maxsize=64)
        self.failed = asyncio.Event()
        self.failure: WebSocketFailure | None = None
        self.closing = False
        self.connection_pacer = RequestPacer(collection.CONNECTION_SPACING)
        self.refresh_pacer = RequestPacer(collection.REFRESH_SPACING)

    def start(self) -> None:
        ctx = multiprocessing.get_context("spawn")
        count = min(self.args.workers, len(self.groups))
        partitions = [self.groups[index::count] for index in range(count)]
        LOG.info(
            "Starting %d WebSocket workers with %s sockets",
            count, " / ".join(str(len(partition)) for partition in partitions),
        )
        for index, partition in enumerate(partitions, 1):
            socket_groups = {group: number for number, group in partition}
            rules = [self.market_rules[symbol] for group in socket_groups for symbol in group]
            settings = _Settings(
                socket_groups, rules, len(self.groups), self.args, self.clock.reference_ms
            )
            parent, child = ctx.Pipe()
            process = ctx.Process(
                target=worker_entry, args=(child, settings),
                name=f"slippage-worker-{index}", daemon=True,
            )
            try:
                process.start()
            except BaseException:
                parent.close()
                raise
            finally:
                child.close()
            worker = _Worker(index, {market.symbol for market in rules}, process, _Channel(parent))
            self.workers.append(worker)
            worker.listener = asyncio.create_task(self._listen(worker))
            LOG.info(
                "WebSocket worker %d started with PID %s and %d sockets",
                index, process.pid, len(partition),
            )

    def _fail(self, symbol: str, reason: str) -> None:
        if self.failure is None and not self.closing:
            self.failure = WebSocketFailure(symbol, reason)
            self.failed.set()

    async def _listen(self, worker: _Worker) -> None:
        label = f"worker {worker.index}"
        try:
            while True:
                kind, *payload = await worker.channel.receive()
                if self.closing:
                    continue
                if kind in {"snapshot", "connection_slot"}:
                    request_id, *details = payload
                    request = asyncio.create_task(
                        self._reply(worker, kind, request_id, details)
                    )
                    worker.requests[request_id] = request
                    request.add_done_callback(
                        lambda task, key=request_id: worker.requests.pop(key, None)
                    )
                elif kind == "cancel":
                    if request := worker.requests.get(payload[0]):
                        request.cancel()
                elif kind == "log":
                    LOG.log(payload[0], "[%s] %s", label, payload[1])
                elif kind == "fatal":
                    self._fail(payload[0] or label, payload[1])
                elif kind in {"ready", "rows", "done"}:
                    await self.events.put((worker.index, kind, payload))
                else:
                    raise RuntimeError("Unexpected message from a worker")
        except (EOFError, OSError):
            self._fail(label, "worker_pipe_closed")
        except Exception as exc:
            self._fail(label, type(exc).__name__)

    async def _reply(self, worker: _Worker, kind: str, request_id: int, details) -> None:
        try:
            try:
                if kind == "connection_slot":
                    await self.connection_pacer.reserve()
                    result = None
                else:
                    symbol, limit, source = details
                    if (
                        symbol not in worker.symbols
                        or limit != self.args.depth
                        or source not in {"rest_initialization", "rest_refresh"}
                    ):
                        raise Unavailable("invalid_snapshot_request")
                    if source == "rest_refresh":
                        await self.refresh_pacer.reserve()
                    result = await self.client.snapshot(symbol, limit, source)
                await worker.channel.send("reply", request_id, result, None)
            except Unavailable as exc:
                await worker.channel.send("reply", request_id, None, (exc.reason, exc.retry_after))
        except Exception as exc:
            self._fail(f"worker {worker.index}", type(exc).__name__)

    def check_tasks(self) -> None:
        if self.failure is not None:
            raise self.failure

    async def _event(self):
        if not self.events.empty():
            return self.events.get_nowait()
        self.check_tasks()
        result = asyncio.create_task(self.events.get())
        stop = asyncio.create_task(self.failed.wait())
        try:
            done, _ = await asyncio.wait((result, stop), return_when=asyncio.FIRST_COMPLETED)
            if result in done:
                return result.result()
            self.check_tasks()
        finally:
            for task in (result, stop):
                task.cancel()
            await asyncio.gather(result, stop, return_exceptions=True)

    async def warmup(self, seconds: float) -> None:
        async def wait_for_workers() -> None:
            ready = set()
            while len(ready) < len(self.workers):
                index, kind, _ = await self._event()
                if kind != "ready":
                    raise WebSocketFailure(f"worker {index}", "unexpected_startup_message")
                ready.add(index)
            self.check_tasks()

        stagger = max(0, len(self.groups) - 1) * collection.CONNECTION_SPACING
        try:
            await asyncio.wait_for(wait_for_workers(), seconds + stagger + 30)
        except asyncio.TimeoutError as exc:
            raise WebSocketFailure("worker pool", "worker_startup_timeout") from exc

    async def wait_interval(self, seconds: float) -> None:
        try:
            await asyncio.wait_for(self.failed.wait(), timeout=seconds)
        except asyncio.TimeoutError:
            pass
        self.check_tasks()

    async def samples(self, rules, args, cycle: SampleCycle, *, optimax: bool):
        self.check_tasks()
        await asyncio.gather(*(
            worker.channel.send("sample", cycle, self.clock.reference_ms, optimax)
            for worker in self.workers
        ))
        inactive = [market for market in rules if isinstance(market, UnavailableMarket)]
        async for row in sample_markets(self, inactive, args, cycle, optimax=optimax):
            yield row

        pending = {worker.index: set(worker.symbols) for worker in self.workers}
        while pending:
            index, kind, payload = await self._event()
            if index not in pending or not payload or payload[0] != cycle.id:
                raise WebSocketFailure(f"worker {index}", "unexpected_sample")
            if kind == "rows":
                _, symbol, rows, missing = payload
                if symbol not in pending[index]:
                    raise WebSocketFailure(f"worker {index}", "unexpected_sample_symbol")
                pending[index].remove(symbol)
                yield symbol, rows, missing
            elif kind == "done" and not pending[index]:
                del pending[index]
            else:
                raise WebSocketFailure(f"worker {index}", "incomplete_cycle")
        self.check_tasks()

    async def close(self) -> None:
        self.closing = True
        while not self.events.empty():
            self.events.get_nowait()
        requests = [task for worker in self.workers for task in worker.requests.values()]
        for task in requests:
            task.cancel()

        async def stop(worker: _Worker) -> None:
            # Keep reading while the child closes its sockets. If IPC is stalled,
            # terminate the child to release any outstanding pipe operation.
            send = asyncio.create_task(worker.channel.send("stop"))
            try:
                await asyncio.to_thread(worker.process.join, 5)
                if worker.process.is_alive():
                    worker.process.terminate()
                    await asyncio.to_thread(worker.process.join, 5)
                if worker.process.is_alive():
                    worker.process.kill()
                    await asyncio.to_thread(worker.process.join, 5)
            finally:
                worker.channel.connection.close()
                tasks = [send]
                if worker.listener is not None:
                    worker.listener.cancel()
                    tasks.append(worker.listener)
                await asyncio.gather(*tasks, return_exceptions=True)
                worker.process.close()

        await asyncio.gather(*(stop(worker) for worker in self.workers))
        await asyncio.gather(*requests, return_exceptions=True)
