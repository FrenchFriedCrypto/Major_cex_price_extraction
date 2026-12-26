"""Pure Decimal calculations. No simulation mutates a book."""

from __future__ import annotations

from decimal import Decimal, ROUND_DOWN, ROUND_HALF_EVEN, localcontext
from uuid import uuid4

from .model import (
    BookView,
    MarketRules,
    PRECISION,
    Size,
    Unavailable,
    UnavailableMarket,
    decimal,
)

CALCULATION_VERSION = "1"
SCHEMA_VERSION = 1

# The storage contract is an explicit scalar allowlist. Decimal values use TEXT.
TEXT_FIELDS = """measurement_id cycle_id exchange market_type symbol base_asset quote_asset
source calculation_version side sizing_mode size_key reference_type conversion_method status reason""".split()
INTEGER_FIELDS = """schema_version sample_time_ms cycle_started_ms exchange_event_ms receipt_time_ms
calculation_time_ms book_age_ms book_update_id levels_consumed""".split()
DECIMAL_FIELDS = """requested_notional_usd requested_quantity effective_quantity
reference_notional_quote reference_notional_usd filled_quantity unfilled_quantity fill_ratio
reference_price best_bid best_ask spread_bps execution_vwap worst_consumed_price
executed_notional_quote executed_notional_usd slippage_bps slippage_pct slippage_cost_quote
slippage_cost_usd depth_impact_bps depth_impact_cost_quote depth_impact_cost_usd
taker_fee_bps estimated_fee_quote estimated_fee_usd total_execution_cost_quote
total_execution_cost_usd quote_to_usd_rate partial_execution_vwap partial_slippage_bps
partial_slippage_pct partial_slippage_cost_quote partial_slippage_cost_usd
partial_depth_impact_bps partial_depth_impact_cost_quote partial_depth_impact_cost_usd
partial_estimated_fee_quote partial_estimated_fee_usd partial_total_execution_cost_quote
partial_total_execution_cost_usd""".split()
FIELDS = TEXT_FIELDS + INTEGER_FIELDS + DECIMAL_FIELDS


def execution_metrics(
    value: Decimal,
    quantity: Decimal,
    reference: Decimal,
    best: Decimal,
    side: str,
    rate: Decimal,
    fee_bps: Decimal | None,
) -> dict:
    sign = Decimal(1 if side == "buy" else -1)
    vwap = value / quantity
    bps = sign * (vwap / reference - 1) * 10000
    cost = sign * (value - quantity * reference)
    impact = sign * (value - quantity * best)
    result = dict(
        execution_vwap=vwap,
        slippage_bps=bps,
        slippage_pct=bps / 100,
        slippage_cost_quote=cost,
        slippage_cost_usd=cost * rate,
        depth_impact_bps=sign * (vwap / best - 1) * 10000,
        depth_impact_cost_quote=impact,
        depth_impact_cost_usd=impact * rate,
    )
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
) -> dict:
    if side not in {"buy", "sell"}:
        raise ValueError("unsupported side")
    decimal(rate, positive=True)
    if fee_bps is not None:
        decimal(fee_bps)
    row = dict.fromkeys(FIELDS)
    row.update(
        measurement_id=str(uuid4()),
        cycle_id=cycle_id,
        exchange="binance",
        market_type="usdt_perpetual",
        symbol=rules.symbol,
        base_asset=rules.base_asset,
        quote_asset=rules.quote_asset,
        source=book.source if book else source,
        calculation_version=CALCULATION_VERSION,
        schema_version=SCHEMA_VERSION,
        side=side,
        sizing_mode=size.mode,
        size_key=size.key,
        sample_time_ms=sample_ms,
        cycle_started_ms=cycle_started_ms,
        reference_type="midpoint",
        conversion_method=method,
        quote_to_usd_rate=rate,
        taker_fee_bps=fee_bps,
        status="unavailable",
        reason=reason,
    )
    row[
        "requested_notional_usd"
        if size.mode == "reference_notional_usd"
        else "requested_quantity"
    ] = size.value
    if isinstance(rules, UnavailableMarket):
        row.update(
            source="exchange_info",
            reason=rules.reason,
            market_type=None,
            conversion_method=None,
            quote_to_usd_rate=None,
        )
        return row
    if book is None:
        row["reason"] = reason or "unsynchronized"
        return row
    row.update(
        exchange_event_ms=book.event_ms,
        receipt_time_ms=book.receipt_ms,
        book_update_id=book.update_id,
    )
    try:
        row["book_age_ms"] = book.age_ms(sample_ms, now_monotonic)
        book.validate(sample_ms, now_monotonic, max_age)
    except Unavailable as exc:
        row["reason"] = exc.reason
        return row
    with localcontext() as ctx:
        ctx.prec = PRECISION
        ctx.rounding = ROUND_HALF_EVEN
        bid, ask = book.bids[0][0], book.asks[0][0]
        reference = (bid + ask) / 2
        row.update(
            reference_price=reference,
            best_bid=bid,
            best_ask=ask,
            spread_bps=(ask - bid) / reference * 10000,
        )
        with localcontext() as sizing_ctx:
            sizing_ctx.rounding = ROUND_DOWN
            requested = (
                size.value / (reference * rate)
                if size.mode == "reference_notional_usd"
                else size.value
            )
            quantity = (requested / rules.step).to_integral_value(
                rounding=ROUND_DOWN
            ) * rules.step
        row.update(
            requested_quantity=requested,
            effective_quantity=quantity,
            reference_notional_quote=quantity * reference,
            reference_notional_usd=quantity * reference * rate,
        )
        invalid = None
        if quantity <= 0 or quantity < rules.min_quantity:
            invalid = "below_min_quantity"
        elif quantity > rules.max_quantity:
            invalid = "above_max_quantity"
        elif quantity * reference < rules.min_notional:
            invalid = "below_min_notional_at_reference"
        elif rules.max_notional and quantity * reference > rules.max_notional:
            invalid = "above_max_notional_at_reference"
        if invalid:
            row.update(status="invalid_size", reason=invalid)
            return row
        remaining, value, count, worst = quantity, Decimal(0), 0, None
        for price, available in book.asks if side == "buy" else book.bids:
            taken = min(available, remaining)
            value += taken * price
            remaining -= taken
            count += 1
            worst = price
            if remaining == 0:
                break
        filled = quantity - remaining
        row.update(
            filled_quantity=filled,
            unfilled_quantity=remaining,
            fill_ratio=filled / quantity,
            executed_notional_quote=value,
            executed_notional_usd=value * rate,
            levels_consumed=count,
            worst_consumed_price=worst,
            status="ok" if remaining == 0 else "insufficient_depth",
            reason=None if remaining == 0 else "known_depth_exhausted",
        )
        if filled:
            metrics = execution_metrics(
                value,
                filled,
                reference,
                ask if side == "buy" else bid,
                side,
                rate,
                fee_bps,
            )
            row.update(
                {("partial_" if remaining else "") + k: v for k, v in metrics.items()}
            )
    return row
