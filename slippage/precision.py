"""Calculation precision and the fixed decimal places of new measurements."""

from decimal import ROUND_HALF_EVEN, Decimal, localcontext

CALCULATION_PRECISION = 10

SLIPPAGE_BPS_DP = 4
SPREAD_BPS_DP = 4
DEPTH_IMPACT_BPS_DP = 4
FILL_RATIO_DP = 2
NOTIONAL_DP = 2
COST_DP = 2
FEE_DP = 2
CONVERSION_RATE_DP = 3


_PLACES = {
    "slippage_bps": SLIPPAGE_BPS_DP,
    "spread_bps": SPREAD_BPS_DP,
    "depth_impact_bps": DEPTH_IMPACT_BPS_DP,
    "fill_ratio": FILL_RATIO_DP,
    "requested_notional_usd": NOTIONAL_DP,
    "reference_notional_quote": NOTIONAL_DP,
    "reference_notional_usd": NOTIONAL_DP,
    "executed_notional_quote": NOTIONAL_DP,
    "executed_notional_usd": NOTIONAL_DP,
    "slippage_cost_quote": COST_DP,
    "slippage_cost_usd": COST_DP,
    "depth_impact_cost_quote": COST_DP,
    "depth_impact_cost_usd": COST_DP,
    "total_execution_cost_quote": COST_DP,
    "total_execution_cost_usd": COST_DP,
    "taker_fee_bps": FEE_DP,
    "estimated_fee_quote": FEE_DP,
    "estimated_fee_usd": FEE_DP,
    "quote_to_usd_rate": CONVERSION_RATE_DP,
}
_QUANTA = {key: Decimal(f"1e-{dp}") for key, dp in _PLACES.items()}


def round_measurement(row: dict) -> dict:
    """Round a completed row in place, after sizing, validation and simulation."""
    with localcontext() as ctx:
        ctx.rounding = ROUND_HALF_EVEN
        for key, value in row.items():
            if not isinstance(value, Decimal):
                continue
            name = key.removeprefix("partial_")
            quantum = _QUANTA.get(name)
            if quantum is None:
                continue
            # Formatting can need more than ten digits, e.g. 1234567890.00.
            # Allow room for the integer part, fractional places and a carry.
            ctx.prec = max(ctx.prec, value.adjusted() + _PLACES[name] + 2)
            row[key] = value.quantize(quantum)
            if name == "slippage_bps":
                pct = key.removesuffix("bps") + "pct"
                if pct in row:
                    row[pct] = row[key].scaleb(-2)
    return row
