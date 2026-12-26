#!/usr/bin/env python3
"""Standalone, read-only Binance USDT perpetual slippage collector."""

from __future__ import annotations

import argparse
import asyncio
from collections import Counter
from contextlib import closing
from decimal import Decimal
import logging
import math
from pathlib import Path
import signal
import sqlite3
import sys
import time
from uuid import uuid4

if __package__ in {None, ""}:
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

import aiohttp

from data_extract.slippage.calculation import measure
from data_extract.slippage.collection import (
    Collector,
    DEPTH_WEIGHTS,
    PublicClient,
    utc_ms,
)
from data_extract.slippage.model import (
    MarketRules,
    Size,
    Unavailable,
    UnavailableMarket,
    decimal,
)
from data_extract.slippage.storage import MetricsStore
from source_profile import require_crypto_utility, resolve_profile

LOG = logging.getLogger("slippage")
DEFAULT_DB = (
    Path(__file__).resolve().parents[2] / "Strategies/data/slippage/measurements.sqlite3"
)
DEFAULT_BATCHES_DB = resolve_profile().batch_db
MAX_SYMBOLS = 1024


def load_batch_symbols(path: Path) -> list[str]:
    """Read the complete historical batch universe without creating/modifying its DB."""
    path = path.resolve()
    try:
        with closing(
            sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)
        ) as connection:
            rows = connection.execute(
                "SELECT DISTINCT UPPER(TRIM(symbol)) FROM batch_top_symbols "
                "WHERE symbol IS NOT NULL AND TRIM(symbol) <> '' ORDER BY 1 LIMIT ?",
                (MAX_SYMBOLS + 1,),
            ).fetchall()
    except sqlite3.Error as exc:
        raise ValueError(f"Cannot read batch_top_symbols from {path}: {exc}") from exc
    symbols = [row[0] for row in rows]
    if not symbols:
        raise ValueError(f"No symbols found in {path}:batch_top_symbols")
    if len(symbols) > MAX_SYMBOLS:
        raise ValueError(
            f"Batch universe exceeds the supported {MAX_SYMBOLS} symbols; use --symbols"
        )
    return symbols


def resolve_markets(info: dict, args) -> list[MarketRules | UnavailableMarket]:
    markets = []
    for symbol in args.symbols:
        try:
            markets.append(MarketRules.from_exchange_info(info, symbol))
        except Unavailable as exc:
            if not args.symbols_from_batches:
                raise
            # Historical batch membership does not establish today's tradability.
            # Retain the requested symbol in each cycle without fetching its book.
            markets.append(UnavailableMarket(symbol, exc.reason))
            LOG.warning("%s has no measurable market: %s", symbol, exc.reason)
    return markets


def positive_seconds(value: str) -> float:
    try:
        result = float(value)
        if not math.isfinite(result) or result <= 0 or result > 86400:
            raise ValueError
        return result
    except ValueError:
        raise argparse.ArgumentTypeError(
            "must be finite, positive, and at most 86400 seconds"
        ) from None


def positive_decimal(value: str) -> Decimal:
    try:
        return decimal(value, positive=True)
    except Unavailable:
        raise argparse.ArgumentTypeError(
            "must be a finite positive decimal (at most 28 digits)"
        ) from None


def nonnegative_decimal(value: str) -> Decimal:
    try:
        return decimal(value)
    except Unavailable:
        raise argparse.ArgumentTypeError(
            "must be a finite nonnegative decimal"
        ) from None


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--symbols",
        nargs="+",
        help="override the default full batches.db symbol universe",
    )
    parser.add_argument(
        "--batches-db",
        type=Path,
        default=DEFAULT_BATCHES_DB,
        help="read-only symbol source when --symbols is omitted",
    )
    parser.add_argument("--side", choices=["buy", "sell", "both"], default="both")
    sizes = parser.add_mutually_exclusive_group()
    sizes.add_argument(
        "--notionals",
        nargs="+",
        type=positive_decimal,
        help="USD notionals used to size quantities at the midpoint",
    )
    sizes.add_argument(
        "--quantities", nargs="+", type=positive_decimal, help="base-asset quantities"
    )
    parser.add_argument(
        "--interval",
        type=positive_seconds,
        default=30.0,
        help="seconds between measurement cycles (default: 30)",
    )
    parser.add_argument("--max-book-age", type=positive_seconds, default=3.0)
    parser.add_argument("--depth", type=int, choices=list(DEPTH_WEIGHTS), default=1000)
    parser.add_argument("--db", type=Path, default=DEFAULT_DB)
    parser.add_argument("--mode", choices=["websocket", "rest"], default="websocket")
    parser.add_argument("--once", action="store_true")
    parser.add_argument(
        "--samples", type=int, help="stop after this many cycles (default continuous)"
    )
    parser.add_argument("--timeout", type=positive_seconds, default=10.0)
    parser.add_argument("--warmup", type=positive_seconds, default=10.0)
    parser.add_argument("--fallback-interval", type=positive_seconds, default=5.0)
    parser.add_argument(
        "--quote-to-usd-rate",
        type=positive_decimal,
        help="user-supplied USDT/USD rate; default 1, labelled assumed_parity",
    )
    parser.add_argument("--taker-fee-bps", type=nonnegative_decimal)
    args = parser.parse_args(argv)
    try:
        require_crypto_utility("Binance slippage collection").require_batch_database(args.batches_db)
    except ValueError as exc:
        parser.error(str(exc))
    args.symbols_from_batches = args.symbols is None
    if args.symbols_from_batches:
        try:
            args.symbols = load_batch_symbols(args.batches_db)
        except ValueError as exc:
            parser.error(str(exc))
    args.symbols = list(dict.fromkeys(s.strip().upper() for s in args.symbols))
    if not 1 <= len(args.symbols) <= MAX_SYMBOLS or any(
        len(s) > 40 or not s.isascii() or not s.isalnum() for s in args.symbols
    ):
        parser.error(f"provide 1 to {MAX_SYMBOLS} valid Binance symbol names")
    if args.samples is not None and args.samples < 1:
        parser.error("--samples must be positive")
    if args.once and args.samples is not None:
        parser.error("--once and --samples are mutually exclusive")
    values = (
        args.quantities
        or args.notionals
        or list(map(Decimal, (1000, 5000, 10000, 25000, 50000, 100000)))
    )
    if len(values) > 64:
        parser.error("at most 64 sizes may be configured")
    args.sizes = [
        Size("base_quantity" if args.quantities else "reference_notional_usd", v)
        for v in dict.fromkeys(values)
    ]
    args.sides = ["buy", "sell"] if args.side == "both" else [args.side]
    args.conversion_method = (
        "configured_rate" if args.quote_to_usd_rate is not None else "assumed_parity"
    )
    args.quote_to_usd_rate = args.quote_to_usd_rate or Decimal(1)
    return args


async def collect_cycle(
    collector: Collector,
    rules: list[MarketRules | UnavailableMarket],
    args,
    store: MetricsStore,
) -> Counter:
    cycle, started = str(uuid4()), utc_ms()
    counts = Counter()
    # Append each symbol's complete immutable observation before awaiting the next.
    # Cancellation during another fetch still leaves completed measurements to flush.
    for market in rules:
        if isinstance(market, UnavailableMarket):
            book, source, reason = None, "exchange_info", market.reason
        else:
            book, source, reason = await collector.observation(market.symbol)
        sample, monotonic = utc_ms(), time.monotonic()
        rows = [
            measure(
                market,
                size,
                side,
                book,
                cycle_id=cycle,
                cycle_started_ms=started,
                sample_ms=sample,
                now_monotonic=monotonic,
                max_age=args.max_book_age,
                rate=args.quote_to_usd_rate,
                method=args.conversion_method,
                fee_bps=args.taker_fee_bps,
                source=source,
                reason=reason,
            )
            for side in args.sides
            for size in args.sizes
        ]
        calculated = utc_ms()
        for row in rows:
            row["calculation_time_ms"] = calculated
            counts[row["status"]] += 1
        if len(store.pending) + len(rows) > store.max_pending:
            await store.flush()
        store.add(rows)
        # observation() can return immediately for every healthy WebSocket.
        # Explicitly give readers time to advance between symbol calculations.
        await asyncio.sleep(0)
    await store.flush()
    return counts


async def run(args) -> int:
    # Opening the store first rejects an accidental candle/application DB path
    # before contacting the exchange. No application trading code is imported.
    store = MetricsStore(args.db)
    collector = None
    try:
        async with aiohttp.ClientSession(
            timeout=aiohttp.ClientTimeout(total=args.timeout),
            trust_env=True,
            # Long-lived WebSockets must not exhaust the default 100 connections
            # and starve their REST initialization/fallback requests.
            connector=aiohttp.TCPConnector(limit=max(100, len(args.symbols) + 10)),
        ) as session:
            client = PublicClient(session, timeout=args.timeout)
            info = await client.exchange_info()
            rules = resolve_markets(info, args)
            active_symbols = [
                market.symbol for market in rules if isinstance(market, MarketRules)
            ]
            collector = Collector(
                client,
                active_symbols,
                mode=args.mode,
                depth=args.depth,
                max_age=args.max_book_age,
                fallback_interval=args.fallback_interval,
                stream_timeout=args.timeout,
            )
            collector.start()
            try:
                await collector.warmup(args.warmup)
                LOG.info(
                    "Collecting %d symbols (%d active); interval=%gs mode=%s database=%s USD conversion=%s",
                    len(args.symbols),
                    len(active_symbols),
                    args.interval,
                    args.mode,
                    store.path,
                    args.conversion_method,
                )
                samples, failures = 0, 0
                target = 1 if args.once else args.samples
                last_counts = None
                while target is None or samples < target:
                    started = time.monotonic()
                    counts = await collect_cycle(collector, rules, args, store)
                    samples += 1
                    failures += counts["unavailable"]
                    if counts != last_counts or samples % 60 == 0 or target is not None:
                        LOG.info("Cycle %d committed: %s", samples, dict(counts))
                    last_counts = counts
                    if target is None or samples < target:
                        # No burst catch-up after network delays or database contention.
                        await asyncio.sleep(
                            max(0.01, args.interval - (time.monotonic() - started))
                        )
                return 2 if failures else 0
            finally:
                await collector.close()
    finally:
        # A SIGINT/SIGTERM cancels collection first; this final bounded flush is
        # allowed to finish after that cancellation and retains the original IDs.
        await store.close()


async def interruptible_run(args) -> int:
    task = asyncio.current_task()
    loop = asyncio.get_running_loop()
    previous = {}
    stopping = False

    def stop(signum, frame):
        nonlocal stopping
        if not stopping:
            stopping = True
            LOG.info("Shutdown requested; stopping collection and flushing metrics")
            loop.call_soon_threadsafe(task.cancel)

    for sig in (signal.SIGINT, signal.SIGTERM):
        previous[sig] = signal.signal(sig, stop)
    try:
        return await run(args)
    except asyncio.CancelledError:
        return 130
    finally:
        for sig, handler in previous.items():
            signal.signal(sig, handler)


def main(argv=None) -> int:
    args = parse_args(argv)
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s"
    )
    try:
        return asyncio.run(interruptible_run(args))
    except (ValueError, RuntimeError, OSError, sqlite3.Error) as exc:
        LOG.error("Collector stopped: %s", exc)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
