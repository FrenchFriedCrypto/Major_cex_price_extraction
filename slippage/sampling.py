"""Sample books and build scalar records in either the main or a worker process."""

from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass

from .calculation import measure
from .collection import WebSocketFailure
from .model import MarketRules, UnavailableMarket


@dataclass(frozen=True)
class SampleCycle:
    id: str
    started_ms: int
    fresh_until: float


async def sample_markets(collector, rules, args, cycle: SampleCycle, *, optimax: bool):
    """Yield one complete symbol at a time without holding book data across IPC."""
    for market in rules:
        if isinstance(market, UnavailableMarket):
            book, source, reason = None, "exchange_info", market.reason
        else:
            book, source, reason = await collector.observation(
                market.symbol, fresh_until=cycle.fresh_until
            )
        monotonic = time.monotonic()
        sample = collector.clock.now_ms(monotonic)
        rows = [
            measure(
                market,
                size,
                side,
                book,
                cycle_id=cycle.id,
                cycle_started_ms=cycle.started_ms,
                sample_ms=sample,
                now_monotonic=monotonic,
                max_age=args.max_book_age,
                rate=args.quote_to_usd_rate,
                method=args.conversion_method,
                fee_bps=args.taker_fee_bps,
                source=source,
                reason=reason,
                optimax=optimax,
                allow_quiet=args.mode == "websocket",
            )
            for side in args.sides
            for size in args.sizes
        ]
        missing = None
        if (
            args.mode == "websocket"
            and isinstance(market, MarketRules)
            and rows[0]["status"] == "unavailable"
        ):
            if reason not in {
                "quiet_market",
                "stale_book",
                "coverage_rebuilding",
                "connection_reconnecting",
                "buffer_draining",
                "snapshot_pending",
                "waiting_for_depth",
            }:
                raise WebSocketFailure(
                    market.symbol, rows[0].get("reason") or "invalid_book"
                )
            missing = collector.coverage_events.get(market.symbol, reason)
        if not optimax:
            calculated = collector.clock.now_ms()
            for row in rows:
                row["calculation_time_ms"] = calculated
        yield market.symbol, rows, missing
        # Give the WebSocket readers time to apply more deltas between symbols.
        await asyncio.sleep(0)
