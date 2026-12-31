"""Validated market metadata and immutable in-memory observations."""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal, InvalidOperation, localcontext
from functools import cached_property
from math import lcm

# Exchange rules are exact. Each accepted quantity spans at most 25 integer
# and 24 fractional places. The common step combines at most two lot filters.
QUANTITY_DIGITS = 25 + 24
ZERO = Decimal(0)


class Unavailable(ValueError):
    """A compact, payload-free reason for an unavailable observation."""

    def __init__(self, reason: str, retry_after: float = 0):
        super().__init__(reason)
        self.reason = reason
        self.retry_after = retry_after


def decimal(value: object, *, positive: bool = False) -> Decimal:
    try:
        number = Decimal(str(value))
    except (InvalidOperation, ValueError):
        raise Unavailable("malformed_decimal") from None
    if (
        not number.is_finite()
        or number < 0
        or (positive and number == 0)
        or len(number.as_tuple().digits) > 28
        or number.as_tuple().exponent < -24
        or number.adjusted() > 24
    ):
        raise Unavailable("malformed_decimal")
    return number


def integer(value: object) -> int:
    if type(value) is not int or not 0 <= value < 2**63:
        raise Unavailable("malformed_integer")
    return value


@dataclass(frozen=True)
class Size:
    mode: str
    value: Decimal

    def __post_init__(self):
        if self.mode not in {"reference_notional_usd", "base_quantity"}:
            raise ValueError("unsupported sizing mode")
        decimal(self.value, positive=True)

    @property
    def key(self) -> str:
        # Avoid Decimal.normalize(), which uses the caller's decimal context.
        return (
            format(self.value, "f").rstrip("0").rstrip(".")
            if "." in format(self.value, "f")
            else format(self.value, "f")
        )


@dataclass(frozen=True)
class UnavailableMarket:
    """A batch symbol with no validated current market; never eligible for simulation."""

    symbol: str
    reason: str
    base_asset: None = None
    quote_asset: None = None


@dataclass(frozen=True)
class MarketRules:
    symbol: str
    base_asset: str
    quote_asset: str
    step: Decimal
    min_quantity: Decimal
    max_quantity: Decimal
    min_notional: Decimal
    max_notional: Decimal = ZERO

    @classmethod
    def from_exchange_info(cls, info: dict, symbol: str) -> MarketRules:
        try:
            item = next(s for s in info["symbols"] if s["symbol"] == symbol)
            if (
                item["contractType"] not in {"PERPETUAL", "TRADIFI_PERPETUAL"}
                or item["status"] != "TRADING"
                or item["quoteAsset"] != "USDT"
                or item["marginAsset"] != "USDT"
                or "MARKET" not in item["orderTypes"]
                or not item["baseAsset"]
            ):
                raise Unavailable("symbol_not_active_usdt_perpetual")
            filters = {f["filterType"]: f for f in item["filters"]}
            lots = [filters[k] for k in ("LOT_SIZE", "MARKET_LOT_SIZE") if k in filters]
            if not lots:
                raise Unavailable("missing_quantity_filters")
            steps = [decimal(f["stepSize"]) for f in lots if decimal(f["stepSize"]) > 0]
            if not steps:
                raise Unavailable("missing_quantity_increment")
            with localcontext() as ctx:
                ctx.prec = 2 * QUANTITY_DIGITS
                scale = Decimal(10) ** max(-s.as_tuple().exponent for s in steps)
                step = Decimal(lcm(*(int(s * scale) for s in steps))) / scale
            minimum = max(decimal(f["minQty"]) for f in lots)
            # Keep published caps as metadata only. A theoretical size does
            # not require a positive per-order maximum from either lot filter.
            maximums = (decimal(f.get("maxQty", 0)) for f in lots)
            maximum = min((q for q in maximums if q > 0), default=ZERO)
            notionals = [ZERO]
            if "MIN_NOTIONAL" in filters:
                notionals.append(decimal(filters["MIN_NOTIONAL"]["notional"]))
            maximum_notional = ZERO
            if "NOTIONAL" in filters:
                f = filters["NOTIONAL"]
                if f.get("applyMinToMarket", True):
                    notionals.append(decimal(f["minNotional"]))
                if f.get("applyMaxToMarket", True):
                    maximum_notional = decimal(f.get("maxNotional", 0))
            return cls(
                symbol,
                item["baseAsset"],
                "USDT",
                step,
                minimum,
                maximum,
                max(notionals),
                maximum_notional,
            )
        except (KeyError, TypeError, StopIteration, ValueError) as exc:
            if isinstance(exc, Unavailable):
                raise
            raise Unavailable("missing_or_malformed_market_metadata") from None


Levels = tuple[tuple[Decimal, Decimal], ...]


def levels(raw: object, *, bids: bool, snapshot: bool, limit: int = 10000) -> Levels:
    if not isinstance(raw, (list, tuple)) or len(raw) > limit:
        raise Unavailable("malformed_levels")
    result = []
    seen = set()
    for pair in raw:
        if not isinstance(pair, (list, tuple)) or len(pair) != 2:
            raise Unavailable("malformed_levels")
        price, quantity = decimal(pair[0], positive=True), decimal(pair[1])
        if price in seen or (snapshot and quantity == 0):
            raise Unavailable("malformed_levels")
        seen.add(price)
        result.append((price, quantity))
    ordered = tuple(sorted(result, reverse=bids))
    if snapshot and tuple(result) != ordered:
        raise Unavailable("unordered_snapshot")
    return ordered


@dataclass(frozen=True)
class BookView:
    bids: Levels
    asks: Levels
    update_id: int
    event_ms: int | None
    receipt_ms: int
    receipt_monotonic: float
    source: str
    synchronized: bool = True

    def age_ms(self, now_ms: int, now_monotonic: float) -> int:
        local_age = int((now_monotonic - self.receipt_monotonic) * 1000)
        event_age = now_ms - self.event_ms if self.event_ms is not None else 0
        if local_age < 0 or event_age < -1000:
            raise Unavailable("clock_skew")
        return max(local_age, event_age, 0)

    @cached_property
    def _structure_error(self) -> str | None:
        # Views contain immutable tuples of Decimal pairs. Check each view once,
        # rather than reparsing every level for every size/side of a sample.
        try:
            levels(self.bids, bids=True, snapshot=True)
            levels(self.asks, bids=False, snapshot=True)
            if not self.bids or not self.asks:
                raise Unavailable("empty_book")
            if self.bids[0][0] >= self.asks[0][0]:
                raise Unavailable("crossed_book")
        except Unavailable as exc:
            return exc.reason
        return None

    def validate(
        self, now_ms: int, now_monotonic: float, max_age: float, *, allow_quiet: bool = False
    ) -> int:
        if not self.synchronized:
            raise Unavailable("unsynchronized")
        if self._structure_error is not None:
            raise Unavailable(self._structure_error)
        age = self.age_ms(now_ms, now_monotonic)
        age_limit = max_age * 1000
        if allow_quiet and self.source == "websocket" and self.event_ms is not None:
            # The caller has verified a healthy stream. Keep the limit on
            # exchange-to-collector delay, even when the book has not changed.
            if self.receipt_ms - self.event_ms > age_limit:
                raise Unavailable("stale_book")
        elif age > age_limit:
            raise Unavailable("stale_book")
        return age


def snapshot_view(
    payload: dict, receipt_ms: int, monotonic: float, source: str, depth_limit: int
) -> BookView:
    try:
        return BookView(
            levels(payload["bids"], bids=True, snapshot=True, limit=depth_limit),
            levels(payload["asks"], bids=False, snapshot=True, limit=depth_limit),
            integer(payload["lastUpdateId"]),
            integer(payload["E"]) if "E" in payload else None,
            receipt_ms,
            monotonic,
            source,
        )
    except (KeyError, TypeError):
        raise Unavailable("malformed_snapshot") from None
