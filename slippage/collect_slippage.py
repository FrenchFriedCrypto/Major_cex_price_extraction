#!/usr/bin/env python3
"""Standalone, read-only Binance USDT perpetual slippage collector."""

from __future__ import annotations

import argparse
import asyncio
import csv
import logging
import math
import os
import signal
import sqlite3
import sys
import time
from collections import Counter
from contextlib import closing, contextmanager
from decimal import Decimal
from logging.handlers import RotatingFileHandler
from pathlib import Path
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[1]
if __package__ in {None, ""}:
    sys.path.insert(0, str(ROOT))

import aiohttp

from slippage.calculation import measure
from slippage.collection import (
    CLOCK_SYNC_INTERVAL,
    DEFAULT_SYMBOLS_PER_CONNECTION,
    DEPTH_WEIGHTS,
    Collector,
    PublicClient,
    WebSocketFailure,
)
from slippage.model import (
    MarketRules,
    Size,
    Unavailable,
    UnavailableMarket,
    decimal,
)
from slippage.schema import DEFAULT_DB
from slippage.storage import MetricsStore

try:
    from source_profile import require_crypto_utility
except ModuleNotFoundError as exc:
    if exc.name != "source_profile":
        raise

    # Standalone checkout without the parent application's profile module.
    require_crypto_utility = None

LOG = logging.getLogger("slippage")
LOG_PATH = ROOT / "logs" / "collect_slippage.log"
DEFAULT_SYMBOLS_CSV = Path(__file__).resolve().with_name("binance_symbols.csv")
OPTIMAX = True  # Save slippage only by default. Use --no-optimax for detailed storage.
# Prefer the environment variable so the private webhook token stays out of Git.
DISCORD_WEBHOOK_URL = os.getenv("DISCORD_WEBHOOK_URL", "https://discord.com/api/webhooks/1586305771870752829/eIozK874dnCD1euCIfD6VhEI82f9VfQeeYV3FgDTojQOq4xP6npGfHSUDb8l36RW1mnp")
MAX_SYMBOLS = 1024


@contextmanager
def collector_logging():
    """Keep CLI diagnostics visible even if the host configured the root logger."""
    level, propagate = LOG.level, LOG.propagate
    formatter = logging.Formatter("%(asctime)s %(levelname)s %(message)s")
    console = logging.StreamHandler()
    console.setFormatter(formatter)
    LOG.addHandler(console)
    LOG.setLevel(logging.INFO)
    LOG.propagate = False
    file = None
    try:
        try:
            LOG_PATH.parent.mkdir(parents=True, exist_ok=True)
            file = RotatingFileHandler(
                LOG_PATH, maxBytes=128 * 1024, backupCount=1, encoding="utf-8"
            )
        except OSError as exc:
            LOG.warning("Cannot open %s (%s). Console logging only.", LOG_PATH, exc)
        else:
            file.setFormatter(formatter)
            LOG.addHandler(file)
            LOG.info("Collector log at %s", LOG_PATH)
        yield
    finally:
        for handler in (console, file):
            if handler is not None:
                LOG.removeHandler(handler)
                handler.close()
        LOG.setLevel(level)
        LOG.propagate = propagate


async def send_discord_alert(message: str) -> None:
    """Best effort, including after the exchange session has been closed."""
    url = DISCORD_WEBHOOK_URL.strip()
    if not url:
        return
    if not url.startswith("https://"):
        LOG.warning("Discord alerts require an HTTPS webhook URL")
        return
    try:
        async with (
            aiohttp.ClientSession(
                timeout=aiohttp.ClientTimeout(total=5), trust_env=True
            ) as session,
            session.post(
                url,
                params={"wait": "true"},
                json={
                    "content": f"Slippage collector | {message}"[:2000],
                    "allowed_mentions": {"parse": []},
                },
                allow_redirects=False,
            ) as response,
        ):
            if not 200 <= response.status < 300:
                LOG.warning("Discord alert failed (HTTP %d)", response.status)
            else:
                LOG.info("Discord alert delivered")
    except Exception as exc:  # noqa: BLE001 - never mask the original failure
        # Network exception strings can include the full webhook URL and token.
        LOG.warning("Discord alert failed (%s)", type(exc).__name__)


def failure_summary(exc: Exception) -> str:
    """Keep local paths, HTTP responses and unexpected exception text local."""
    if isinstance(exc, WebSocketFailure):
        return str(exc)
    if isinstance(exc, Unavailable):
        return f"Exchange data unavailable ({exc.reason})"
    if isinstance(exc, sqlite3.Error) or isinstance(exc.__cause__, sqlite3.Error):
        return f"Database error ({type(exc).__name__})"
    return f"{type(exc).__name__}. Check the collector log for details."


def cycle_issues(unavailable: int | None, inactive: int, retried: bool) -> dict[str, str]:
    """Cycle-wide alerts. Live WebSocket misses are tracked per symbol."""
    issues = {}
    if inactive:
        issues["inactive"] = f"{inactive} unavailable configured markets"
    if unavailable is not None and unavailable > inactive:
        count = unavailable - inactive
        issues["data"] = f"{count} active market{'s' if count != 1 else ''} missing data"
    if retried:
        issues["busy"] = "SQLite was busy and required retries"
    return issues


def missing_warning(missing: dict[str, str], streaks: dict[str, int]) -> str | None:
    """Notify once on the second consecutive miss of each active symbol."""
    for symbol in streaks.keys() - missing.keys():
        del streaks[symbol]
    affected = []
    for symbol, reason in missing.items():
        streaks[symbol] = streaks.get(symbol, 0) + 1
        if streaks[symbol] == 2:
            affected.append(f"{symbol} ({reason})")
    if affected:
        count = len(affected)
        return (
            f"{count} active market{'s' if count != 1 else ''} missing data "
            f"for 2 consecutive cycles. {', '.join(affected)}"
        )
    return None


def load_csv_symbols(path: Path) -> list[str]:
    """Load active and reactivated USDT markets from the supplied market list."""
    try:
        with path.open(encoding="utf-8-sig", newline="") as source:
            rows = csv.DictReader(source)
            if not {"symbol", "status"}.issubset(rows.fieldnames or []):
                raise ValueError(f"{path} must have symbol and status columns")
            symbols = []
            for row in rows:
                symbol = (row["symbol"] or "").strip().upper()
                status = (row["status"] or "").strip().lower()
                if symbol.endswith("USDT") and len(symbol) > 4 and status in {
                    "active",
                    "reactivated",
                }:
                    symbols.append(symbol)
    except (OSError, UnicodeError, csv.Error) as exc:
        raise ValueError(f"Cannot read symbols from {path}: {exc}") from exc
    if not symbols:
        raise ValueError(f"No active or reactivated USDT symbols in {path}")
    return symbols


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
            if not args.symbols_from_file:
                raise
            # A symbol list can outlive a market's eligibility at the exchange.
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
        help="override the default active USDT markets from binance_symbols.csv",
    )
    parser.add_argument(
        "--batches-db",
        type=Path,
        help="use this read-only batch database instead of binance_symbols.csv",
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
        default=120.0,
        help="seconds between measurement cycles (default: %(default)g)",
    )
    parser.add_argument("--max-book-age", type=positive_seconds, default=3.0)
    parser.add_argument("--depth", type=int, choices=list(DEPTH_WEIGHTS), default=1000)
    parser.add_argument("--db", type=Path, default=DEFAULT_DB)
    parser.add_argument(
        "--optimax",
        action=argparse.BooleanOptionalAction,
        default=OPTIMAX,
        help="save only slippage (bps) and outcome per time, market, side and size",
    )
    parser.add_argument("--mode", choices=["websocket", "rest"], default="websocket")
    parser.add_argument(
        "--symbols-per-connection",
        type=int,
        default=DEFAULT_SYMBOLS_PER_CONNECTION,
        metavar="N",
        help="target symbols per combined WebSocket, 50 to 100 (default: %(default)s)",
    )
    parser.add_argument("--once", action="store_true")
    parser.add_argument(
        "--samples", type=int, help="stop after this many cycles (default continuous)"
    )
    parser.add_argument(
        "--timeout",
        type=positive_seconds,
        default=10.0,
        help="seconds for REST requests and fresh sample waits (default: 10)",
    )
    parser.add_argument(
        "--warmup",
        type=positive_seconds,
        default=10.0,
        help="seconds to synchronize in addition to connection pacing (default: 10)",
    )
    parser.add_argument(
        "--quote-to-usd-rate",
        type=positive_decimal,
        help="user-supplied USDT/USD rate; default 1, labelled assumed_parity",
    )
    parser.add_argument("--taker-fee-bps", type=nonnegative_decimal)
    args = parser.parse_args(argv)
    if not 50 <= args.symbols_per_connection <= 100:
        parser.error("--symbols-per-connection must be between 50 and 100")
    if require_crypto_utility is not None:
        try:
            profile = require_crypto_utility("Binance slippage collection")
            if args.batches_db is not None:
                profile.require_batch_database(args.batches_db)
        except ValueError as exc:
            parser.error(str(exc))
    args.symbols_from_file = args.symbols is None
    if args.symbols_from_file:
        try:
            args.symbols = (
                load_csv_symbols(DEFAULT_SYMBOLS_CSV)
                if args.batches_db is None
                else load_batch_symbols(args.batches_db)
            )
        except ValueError as exc:
            parser.error(str(exc))
    args.symbols = list(dict.fromkeys(s.strip().upper() for s in args.symbols))
    if not 1 <= len(args.symbols) <= MAX_SYMBOLS or any(
        len(s) > 40 or not s.isalnum() for s in args.symbols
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
    *,
    missing: dict[str, str] | None = None,
) -> Counter:
    cycle, started = str(uuid4()), collector.clock.now_ms()
    counts = Counter()
    # All quiet markets share one wait budget so they cannot each delay the
    # cycle by a full timeout. Readers continue updating every book meanwhile.
    fresh_until = time.monotonic() + min(args.interval, args.timeout)
    # Append each symbol's complete immutable observation before awaiting the next.
    # Cancellation during another fetch still leaves completed measurements to flush.
    for market in rules:
        if isinstance(market, UnavailableMarket):
            book, source, reason = None, "exchange_info", market.reason
        else:
            book, source, reason = await collector.observation(
                market.symbol, fresh_until=fresh_until
            )
        monotonic = time.monotonic()
        sample = collector.clock.now_ms(monotonic)
        # Validation can take the last milliseconds of a book's allowed age.
        # A view that just aged out follows the same rule as any quiet market.
        if (
            source == "websocket"
            and book is not None
            and book.age_ms(sample, monotonic) > args.max_book_age * 1000
        ):
            book, reason = None, "quiet_market"
            LOG.warning(
                "%s book aged out before sampling. Sample unavailable.", market.symbol
            )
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
                optimax=store.optimax,
            )
            for side in args.sides
            for size in args.sizes
        ]
        if (
            args.mode == "websocket"
            and isinstance(market, MarketRules)
            and rows[0]["status"] == "unavailable"
        ):
            if reason not in {
                "quiet_market",
                "coverage_rebuilding",
                "buffer_draining",
                "snapshot_pending",
                "waiting_for_depth",
            }:
                raise WebSocketFailure(
                    market.symbol, rows[0].get("reason") or "invalid_book"
                )
            if missing is not None:
                missing[market.symbol] = collector.coverage_events.get(market.symbol, reason)
        if not store.optimax:
            calculated = collector.clock.now_ms()
            for row in rows:
                row["calculation_time_ms"] = calculated
        counts.update(row["status"] for row in rows)
        if len(store.pending) + len(rows) > store.max_pending:
            await store.flush()
        store.add(rows)
        # observation() can return immediately for every healthy WebSocket.
        # Explicitly give readers time to advance between symbol calculations.
        await asyncio.sleep(0)
    await store.flush()
    return counts


async def run(args) -> int:
    try:
        return await _collect(args)
    except Exception as exc:
        # Record the cause before any webhook I/O, including when Discord is down.
        expected = isinstance(
            exc, (ValueError, RuntimeError, OSError, sqlite3.Error, aiohttp.ClientError)
        )
        LOG.error(
            "Collector stopped (exit code 1). %s: %s",
            type(exc).__name__,
            exc,
            exc_info=not expected,
        )
        # Finish network cleanup and the final SQLite flush before notifying.
        await send_discord_alert(f"Stopped in {args.mode} mode. {failure_summary(exc)}")
        raise


async def _collect(args) -> int:
    LOG.info(
        "Starting %s collection for %d symbols. Database=%s OPTIMAX=%s Discord=%s",
        args.mode,
        len(args.symbols),
        args.db,
        args.optimax,
        "enabled" if DISCORD_WEBHOOK_URL.strip() else "disabled",
    )
    # Opening the store first rejects an accidental candle/application DB path
    # before contacting the exchange. No application trading code is imported.
    store = MetricsStore(args.db, optimax=args.optimax)
    try:
        async with aiohttp.ClientSession(
            timeout=aiohttp.ClientTimeout(total=args.timeout),
            trust_env=True,
        ) as session:
            client = PublicClient(session, timeout=args.timeout)
            LOG.info("Fetching exchange metadata")
            info = await client.exchange_info()
            next_clock_sync = time.monotonic() + CLOCK_SYNC_INTERVAL
            clock_warning = None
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
                stream_timeout=args.timeout,
                symbols_per_connection=args.symbols_per_connection,
            )
            try:
                collector.start()
                await collector.warmup(args.warmup)
                LOG.info(
                    "Collecting %d symbols (%d active); interval=%gs mode=%s OPTIMAX=%s database=%s USD conversion=%s",
                    len(args.symbols),
                    len(active_symbols),
                    args.interval,
                    args.mode,
                    store.optimax,
                    store.path,
                    args.conversion_method,
                )
                samples, failures = 0, 0
                target = 1 if args.once else args.samples
                last_counts = None
                previous_issues = set()
                streaks = {}
                inactive = len(rules) - len(active_symbols)
                rows_per_market = len(args.sides) * len(args.sizes)
                while target is None or samples < target:
                    started = time.monotonic()
                    if started >= next_clock_sync:
                        # A transient time endpoint failure doesn't invalidate
                        # the existing monotonic reference or the depth feeds.
                        try:
                            await client.sync_clock()
                            clock_warning = None
                        except Unavailable as exc:
                            clock_warning = (
                                f"Clock refresh failed ({exc.reason}). "
                                "Continuing with the last Binance time reference."
                            )
                            LOG.warning(clock_warning)
                        next_clock_sync = time.monotonic() + CLOCK_SYNC_INTERVAL
                        collector.check_tasks()
                    retries = store.busy_retries
                    missing = {}
                    counts = await collect_cycle(collector, rules, args, store, missing=missing)
                    collector.check_tasks()
                    samples += 1
                    failures += counts["unavailable"]
                    if counts != last_counts or samples % 60 == 0 or target is not None:
                        LOG.info("Cycle %d committed: %s", samples, dict(counts))
                    last_counts = counts
                    # Report a continuing issue once, then rearm after recovery.
                    issues = cycle_issues(
                        counts["unavailable"] // rows_per_market if args.mode == "rest" else None,
                        inactive,
                        store.busy_retries > retries,
                    )
                    if clock_warning:
                        issues["clock"] = clock_warning
                    new = [v for k, v in issues.items() if k not in previous_issues]
                    warning = missing_warning(missing, streaks)
                    if warning:
                        new.append(warning)
                    if new:
                        await send_discord_alert(
                            f"Cycle {samples} ({args.mode}) warning. " + ". ".join(new)
                        )
                    previous_issues = set(issues)
                    if target is None or samples < target:
                        # No burst catch-up after network delays or database contention.
                        await collector.wait_interval(
                            max(0.01, args.interval - (time.monotonic() - started))
                        )
                collector.check_tasks()
                if failures:
                    LOG.warning(
                        "Finished %d cycles with %d unavailable observations "
                        "(%d inactive markets). Exiting with code 2.",
                        samples,
                        failures,
                        inactive,
                    )
                    return 2
                return 0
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
    except Exception:
        # run() logged the cause and attempted the configured alert.
        return 1
    finally:
        for sig, handler in previous.items():
            signal.signal(sig, handler)


@collector_logging()
def main(argv=None) -> int:
    try:
        args = parse_args(argv)
    except SystemExit as exc:
        if exc.code:
            LOG.error("Startup failed. Check arguments and the symbol list.")
            asyncio.run(
                send_discord_alert(
                    "Startup failed. Check arguments and the symbol list."
                )
            )
        raise
    try:
        return asyncio.run(interruptible_run(args))
    except Exception:
        LOG.exception("Collector stopped unexpectedly (exit code 1)")
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
