"""Pure Decimal calculations. No simulation mutates a book."""

from __future__ import annotations

from decimal import ROUND_DOWN, ROUND_HALF_EVEN, Decimal, localcontext
from uuid import uuid4

from .model import (
    QUANTITY_DIGITS,
    BookView,
    MarketRules,
    Size,
    Unavailable,
    UnavailableMarket,
    decimal,
)
from .precision import CALCULATION_PRECISION, round_measurement

CALCULATION_VERSION = "3"
SCHEMA_VERSION = 2

# Explicit scalar allowlists. The measurements view exposes decimals as text.
TEXT_FIELDS = [
    "measurement_id",
    "cycle_id",
    "exchange",
    "market_type",
    "symbol",
    "base_asset",
    "quote_asset",
    "source",
    "calculation_version",
    "side",
    "sizing_mode",
    "size_key",
    "reference_type",
    "conversion_method",
    "status",
    "reason",
]
INTEGER_FIELDS = [
    "schema_version",
    "sample_time_ms",
    "cycle_started_ms",
    "exchange_event_ms",
    "receipt_time_ms",
    "calculation_time_ms",
    "book_age_ms",
    "book_update_id",
    "levels_consumed",
]
DECIMAL_FIELDS = [
    "requested_notional_usd",
    "requested_quantity",
    "effective_quantity",
    "reference_notional_quote",
    "reference_notional_usd",
    "filled_quantity",
    "unfilled_quantity",
    "fill_ratio",
    "reference_price",
    "best_bid",
    "best_ask",
    "spread_bps",
    "execution_vwap",
    "worst_consumed_price",
    "executed_notional_quote",
    "executed_notional_usd",
    "slippage_bps",
    "slippage_pct",
    "slippage_cost_quote",
    "slippage_cost_usd",
    "depth_impact_bps",
    "depth_impact_cost_quote",
    "depth_impact_cost_usd",
    "taker_fee_bps",
    "estimated_fee_quote",
    "estimated_fee_usd",
    "total_execution_cost_quote",
    "total_execution_cost_usd",
    "quote_to_usd_rate",
    "partial_execution_vwap",
    "partial_slippage_bps",
    "partial_slippage_pct",
    "partial_slippage_cost_quote",
    "partial_slippage_cost_usd",
    "partial_depth_impact_bps",
    "partial_depth_impact_cost_quote",
    "partial_depth_impact_cost_usd",
    "partial_estimated_fee_quote",
    "partial_estimated_fee_usd",
    "partial_total_execution_cost_quote",
    "partial_total_execution_cost_usd",
]
FIELDS = TEXT_FIELDS + INTEGER_FIELDS + DECIMAL_FIELDS
OPTIMAX_FIELDS = [
    "cycle_id",
    "symbol",
    "sample_time_ms",
    "side",
    "sizing_mode",
    "size_key",
    "status",
    "slippage_bps",
]


def cost_bps(cost: Decimal, quantity: Decimal, reference: Decimal) -> Decimal:
    return cost / (quantity * reference) * 10000


def execution_metrics(
    value: Decimal,
    quantity: Decimal,
    reference: Decimal,
    best: Decimal,
    side: str,
    rate: Decimal,
    fee_bps: Decimal | None,
    *,
    cost: Decimal | None = None,
    impact: Decimal | None = None,
) -> dict:
    # Callers with only an execution total can still supply the original inputs.
    sign = 1 if side == "buy" else -1
    if cost is None:
        cost = sign * (value - quantity * reference)
    if impact is None:
        impact = sign * (value - quantity * best)
    bps = cost_bps(cost, quantity, reference)
    result = {
        "execution_vwap": value / quantity,
        "slippage_bps": bps,
        "slippage_pct": bps / 100,
        "slippage_cost_quote": cost,
        "slippage_cost_usd": cost * rate,
        "depth_impact_bps": cost_bps(impact, quantity, best),
        "depth_impact_cost_quote": impact,
        "depth_impact_cost_usd": impact * rate,
    }
    if fee_bps is not None:
        fee = value * fee_bps / 10000
        result.update(
            estimated_fee_quote=fee,
            estimated_fee_usd=fee * rate,
            total_execution_cost_quote=cost + fee,
            total_execution_cost_usd=(cost + fee) * rate,
        )
    return result


def measure(
    rules: MarketRules | UnavailableMarket,
    size: Size,
    side: str,
    book: BookView | None,
    *,
    cycle_id: str,
    cycle_started_ms: int,
    sample_ms: int,
    now_monotonic: float,
    max_age: float,
    rate: Decimal = Decimal(1),
    method: str = "assumed_parity",
    fee_bps: Decimal | None = None,
    source: str = "websocket",
    reason: str | None = None,
    optimax: bool = True,
    allow_quiet: bool = False,
) -> dict:
    if side not in {"buy", "sell"}:
        raise ValueError("unsupported side")
    decimal(rate, positive=True)
    if fee_bps is not None:
        decimal(fee_bps)
    row = {
        "cycle_id": cycle_id,
        "symbol": rules.symbol,
        "side": side,
        "sizing_mode": size.mode,
        "size_key": size.key,
        "sample_time_ms": sample_ms,
        "status": "unavailable",
        "slippage_bps": None,
    }
    if not optimax:
        row = dict.fromkeys(FIELDS) | row
        active = isinstance(rules, MarketRules)
        row.update(
            measurement_id=str(uuid4()),
            exchange="binance",
            market_type="usdt_perpetual" if active else None,
            base_asset=rules.base_asset,
            quote_asset=rules.quote_asset,
            source=(book.source if book else source) if active else "exchange_info",
            calculation_version=CALCULATION_VERSION,
            schema_version=SCHEMA_VERSION,
            cycle_started_ms=cycle_started_ms,
            reference_type="midpoint",
            conversion_method=method if active else None,
            quote_to_usd_rate=rate if active else None,
            taker_fee_bps=fee_bps,
            reason=reason if active else rules.reason,
        )
        row[
            "requested_notional_usd"
            if size.mode == "reference_notional_usd"
            else "requested_quantity"
        ] = size.value
    if isinstance(rules, UnavailableMarket):
        return round_measurement(row)
    if book is None:
        if not optimax:
            row["reason"] = reason or "unsynchronized"
        return round_measurement(row)
    try:
        if not optimax:
            row.update(
                exchange_event_ms=book.event_ms,
                receipt_time_ms=book.receipt_ms,
                book_update_id=book.update_id,
            )
            row["book_age_ms"] = book.age_ms(sample_ms, now_monotonic)
        book.validate(sample_ms, now_monotonic, max_age, allow_quiet=allow_quiet)
    except Unavailable as exc:
        if not optimax:
            row["reason"] = exc.reason
        return round_measurement(row)
    with localcontext() as ctx:
        ctx.prec = CALCULATION_PRECISION
        ctx.rounding = ROUND_HALF_EVEN
        bid, ask = book.bids[0][0], book.asks[0][0]
        reference = (bid + ask) / 2
        with localcontext() as sizing_ctx:
            sizing_ctx.rounding = ROUND_DOWN
            requested = (
                size.value / (reference * rate)
                if size.mode == "reference_notional_usd"
                else size.value
            )
            # Lot counts and remaining liquidity must stay exact even when a
            # market uses more quantity digits than the financial calculations.
            sizing_ctx.prec = max(
                QUANTITY_DIGITS,
                requested.adjusted() + 1 - rules.step.as_tuple().exponent,
            )
            quantity = (requested // rules.step) * rules.step
        if not optimax:
            row.update(
                reference_price=reference,
                best_bid=bid,
                best_ask=ask,
                spread_bps=(ask - bid) / reference * 10000,
                requested_quantity=requested,
                effective_quantity=quantity,
                reference_notional_quote=quantity * reference,
                reference_notional_usd=quantity * reference * rate,
            )
        # Simulate the entire rounded quantity against one book. Exchange
        # per-order maximums must neither reject the size nor cap the fill.
        invalid = None
        if quantity <= 0 or quantity < rules.min_quantity:
            invalid = "below_min_quantity"
        elif quantity * reference < rules.min_notional:
            invalid = "below_min_notional_at_reference"
        if invalid:
            row["status"] = "invalid_size"
            if not optimax:
                row["reason"] = invalid
            return round_measurement(row)
        best = ask if side == "buy" else bid
        remaining, delta, count, worst = quantity, Decimal(0), 0, None
        for price, available in book.asks if side == "buy" else book.bids:
            taken = min(available, remaining)
            # Accumulate small price differences directly. Subtracting two
            # rounded notionals loses significant digits on tight books.
            delta = taken.fma(price - best, delta)
            remaining = sizing_ctx.subtract(remaining, taken)
            count += 1
            worst = price
            if remaining == 0:
                break
        filled = sizing_ctx.subtract(quantity, remaining)
        # Validated asks only rise from the best ask and bids only fall.
        impact = delta.copy_abs()
        cost = filled.fma((ask - bid) / 2, impact)
        row["status"] = "ok" if remaining == 0 else "insufficient_depth"
        if optimax:
            if remaining == 0:
                row["slippage_bps"] = cost_bps(cost, filled, reference)
            return round_measurement(row)
        value = filled.fma(best, delta)
        row.update(
            filled_quantity=filled,
            unfilled_quantity=remaining,
            fill_ratio=filled / quantity,
            executed_notional_quote=value,
            executed_notional_usd=value * rate,
            levels_consumed=count,
            worst_consumed_price=worst,
            reason=None if remaining == 0 else "known_depth_exhausted",
        )
        if filled:
            metrics = execution_metrics(
                value,
                filled,
                reference,
                best,
                side,
                rate,
                fee_bps,
                cost=cost,
                impact=impact,
            )
            row.update(
                {("partial_" if remaining else "") + k: v for k, v in metrics.items()}
            )
    return round_measurement(row)
