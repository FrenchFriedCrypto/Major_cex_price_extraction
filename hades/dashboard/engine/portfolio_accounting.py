"""C1 Decimal accounting. Prices are consumed once; saved fills are authoritative."""

from dataclasses import dataclass
from decimal import (
    Context, Decimal, DecimalException, DivisionByZero, FloatOperation,
    Inexact, InvalidOperation, Overflow, ROUND_HALF_EVEN, Rounded, Underflow, localcontext,
)
import math
import re


ACCOUNTING_VERSION = 'c1.decimal.v1'
ALLOCATION_BASIS = 'per_asset_per_signal_split_installments'
MONEY = Decimal('1e-18')
ALLOCATION = Decimal('100')
RATE = Decimal('0.001')
ZERO = Decimal('0')
NUMBER = re.compile(r'[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?\Z')


class AccountingError(ValueError):
    def __init__(self, reason):
        self.reason = reason
        super().__init__(reason)


def context(precision=256, *, exact=False):
    traps = [InvalidOperation, DivisionByZero, Overflow, Underflow, FloatOperation]
    if exact:
        traps += [Inexact, Rounded]
    return Context(prec=max(precision, 1), rounding=ROUND_HALF_EVEN,
                   Emin=-999, Emax=999, clamp=0, traps=traps)


def canonical(value):
    if not isinstance(value, Decimal) or not value.is_finite():
        raise AccountingError('invalid_numeric')
    if value.is_zero():
        return '0'
    text = format(value, 'f')
    return text.rstrip('0').rstrip('.') if '.' in text else text


def exact_sum(values):
    values = tuple(values)
    if any(not isinstance(v, Decimal) or not v.is_finite() for v in values):
        raise AccountingError('invalid_numeric')
    nonzero = [v for v in values if v]
    precision = max(256, (max(v.adjusted() for v in nonzero)
                         - min(v.as_tuple().exponent for v in nonzero)
                         + 1 + len(str(len(values))) + 2) if nonzero else 256)
    with localcontext(context(precision, exact=True)):
        return sum(values, ZERO)


def difference(left, right):
    return exact_sum((left, right.copy_negate()))


def product(*values):
    with localcontext(context(max(256, sum(len(v.as_tuple().digits) for v in values)), exact=True)):
        result = Decimal(1)
        for value in values:
            result *= value
        return result


def divide50(numerator, denominator):
    with localcontext(context(50)):
        return numerator / denominator


def monetary(value):
    with localcontext(context(max(256, value.adjusted() + 22))):
        return value.quantize(MONEY)


@dataclass(frozen=True)
class Price:
    value: Decimal
    source_value_text: str
    source_numeric_kind: str


def price_input(raw):
    if raw is None:
        raise AccountingError('missing_price')
    # Unbox only actual NumPy number scalars; never call arbitrary item()/str().
    if type(raw).__module__.startswith('numpy'):
        import numpy as np
        if isinstance(raw, np.bool_):
            raise AccountingError('invalid_numeric')
        if isinstance(raw, (np.integer, np.floating)):
            raw = raw.item()
    if type(raw) not in (str, int, float, Decimal):
        raise AccountingError('invalid_numeric')
    if type(raw) is int:
        if raw <= 0:
            raise AccountingError('invalid_numeric')
        if raw > 10**100:
            raise AccountingError('numeric_out_of_range')
    kind = {str: 'string', int: 'integer', float: 'float', Decimal: 'decimal'}[type(raw)]
    if isinstance(raw, float) and not math.isfinite(raw):
        raise AccountingError('invalid_numeric')
    text = repr(raw) if isinstance(raw, float) else str(raw)
    if len(text) > 256 or not NUMBER.fullmatch(text.strip()):
        raise AccountingError('invalid_numeric')
    try:
        value = Decimal(text.strip())
    except DecimalException as exc:
        raise AccountingError('invalid_numeric') from exc
    if not value.is_finite() or value <= 0:
        raise AccountingError('invalid_numeric')
    digits = value.as_tuple().digits
    significant = len(digits)
    while significant > 1 and digits[significant - 1] == 0:
        significant -= 1
    if value < Decimal('1e-100') or value > Decimal('1e100') or significant > 50:
        raise AccountingError('numeric_out_of_range')
    return Price(value, text, kind)


def leg_allocation(count, sequence):
    """O(1) allocation, including validation before expanding any schedule."""
    if (type(count) is not int or count <= 0 or count > 10**20
            or type(sequence) is not int or not 0 <= sequence < count):
        raise AccountingError('allocation_invalid')
    with localcontext(context()):
        first = Decimal(10**20 // count) * MONEY
        return first if sequence < count - 1 else ALLOCATION - first * (count - 1)


def fill_numbers(side, price, *, allocation=None, quantity=None, role=None):
    """Return lossless string postings and raw-minus-posted residuals."""
    entry = role == 'entry' if role is not None else side == 'buy'
    if side not in ('buy','sell') or role not in (None,'entry','exit'):
        raise AccountingError('invalid_numeric')
    if entry:
        if not isinstance(allocation, Decimal) or not allocation.is_finite() or allocation <= 0:
            raise AccountingError('allocation_invalid')
        quantity = divide50(allocation, price.value)
    if not isinstance(quantity, Decimal) or not quantity.is_finite() or quantity <= 0:
        raise AccountingError('invalid_numeric')
    raw = product(quantity, price.value)
    volume = monetary(raw)
    residual = difference(raw, volume)
    if entry:
        bound = product(price.value, Decimal((0, (5,), quantity.adjusted() - 50)))
        if volume != allocation or residual.copy_abs() > bound:
            raise AccountingError('numeric_invariant_failed')
    fee_raw = product(raw.copy_abs(), RATE)
    fee = monetary(fee_raw)
    return {key: canonical(value) for key, value in dict(
        quantity=quantity, execution_price=price.value, raw_volume_usdt=raw,
        volume_usdt=volume, volume_residual_usdt=residual,
        raw_fee_usdt=fee_raw, fee_usdt=fee,
        fee_residual_usdt=difference(fee_raw, fee),
        buy_notional_funding_usdt=volume if entry and side == 'buy' else ZERO,
        fee_funding_usdt=fee,
    ).items()}


def lot_totals(fills, *, terminal_no_exposure=False, mark_price=None, position_side='long'):
    """Rebuild only from saved quantities, posted volumes and paid fees."""
    if position_side not in ('long','short'):
        raise AccountingError('invalid_numeric')
    entry_side = 'buy' if position_side == 'long' else 'sell'
    exit_side = 'sell' if position_side == 'long' else 'buy'
    buys = [f for f in fills if f['side'] == entry_side]
    sells = [f for f in fills if f['side'] == exit_side]
    def total(rows, key):
        return exact_sum(Decimal(f[key]) for f in rows)
    bought = total(buys, 'volume_usdt')
    acquired = total(buys, 'quantity')
    closed = total(sells, 'quantity')
    remaining = difference(acquired, closed)
    fees_buy, fees_sell = total(buys, 'fee_usdt'), total(sells, 'fee_usdt')
    proceeds = total(sells, 'volume_usdt')
    if remaining < 0 or (sells and remaining != 0) or len(sells) > 1 or bought > ALLOCATION:
        raise AccountingError('numeric_invariant_failed')
    realized_cost = bought if sells else ZERO
    remaining_cost = difference(bought, realized_cost)
    realized = difference(proceeds, realized_cost) if position_side == 'long' else difference(realized_cost, proceeds)
    fees = exact_sum((fees_buy, fees_sell))
    marked = (monetary(product(remaining, mark_price.value)) if remaining and mark_price is not None
              else None if remaining else ZERO)
    unrealized = (difference(marked, remaining_cost) if position_side == 'long' else difference(remaining_cost, marked)) if marked is not None else None
    realized_entry_fee = fees_buy if sells else ZERO
    remaining_entry_fee = difference(fees_buy, realized_entry_fee)
    values = dict(planned_buy_allocation_usdt=ALLOCATION, filled_buy_notional_usdt=bought,
                  unspent_allocation_usdt=difference(ALLOCATION, bought),
                  acquired_quantity=acquired, closed_quantity=closed, remaining_quantity=remaining,
                  effective_entry_price=divide50(bought, acquired) if acquired else None,
                  realized_buy_cost_usdt=realized_cost, remaining_buy_cost_usdt=remaining_cost,
                  sell_proceeds_usdt=proceeds, entry_fees_usdt=fees_buy, exit_fees_usdt=fees_sell,
                  realized_entry_fees_usdt=realized_entry_fee, remaining_entry_fees_usdt=remaining_entry_fee,
                  gross_realized_pnl_usdt=realized,
                  net_realized_pnl_usdt=difference(realized, exact_sum((realized_entry_fee, fees_sell))),
                  marked_value_usdt=marked, gross_unrealized_pnl_usdt=unrealized,
                  net_unrealized_pnl_usdt=difference(unrealized, remaining_entry_fee) if unrealized is not None else None,
                  buy_notional_funding_usdt=bought, fee_funding_usdt=fees,
                  total_funding_usdt=exact_sum((bought, fees)),
                  gross_return_pct=product(divide50(realized, bought), Decimal(100)) if sells and bought else None)
    result = {key: canonical(value) if value is not None else None for key, value in values.items()}
    if position_side == 'short':
        result.update(position_side='short', filled_entry_notional_usdt=result['filled_buy_notional_usdt'],
                      cover_cost_usdt=result['sell_proceeds_usdt'], short_entry_notional_funding_usdt=result['filled_buy_notional_usdt'])
    result['position_state'] = ('closed' if sells else 'open' if remaining else
                                'unfilled' if terminal_no_exposure else 'pending_entry')
    return result


def display_money(value):
    if value is None:
        return 'Unavailable'
    number = Decimal(value)
    if number and number.copy_abs() < Decimal('0.01'):
        return '-<0.01 USDT' if number < 0 else '<0.01 USDT'
    with localcontext(context(max(256, number.adjusted() + 5))):
        return format(number.quantize(Decimal('0.01')), '.2f') + ' USDT'


def display_significant(value, digits):
    if value is None:
        return 'Unavailable'
    with localcontext(context(digits)):
        return format(+Decimal(value), 'g')
