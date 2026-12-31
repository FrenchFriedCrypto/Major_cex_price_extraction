from datetime import datetime, timezone
from decimal import Decimal, ROUND_DOWN, localcontext
from itertools import permutations

import numpy as np
import pytest

from engine import portfolio_accounting as accounting
from engine.db import Store
from engine.portfolio import SimulationLedger
from engine.portfolio_models import leg_key
from portfolio_fixtures import ASSETS, Clock, plan, start


@pytest.fixture
def ledger(tmp_path):
    with Store('demo', tmp_path / 'runtime', Clock()) as store:
        result = SimulationLedger(store)
        start(result, tmp_path)
        yield result


def buy(ledger, lot, sequence, price):
    return ledger.post_buy(leg_key(lot, 'buy', sequence), price)


def test_c1_ex01_three_slices_exact_postings(ledger, tmp_path):
    lot = ledger.create_plan(plan(tmp_path, count=3))['lot_id']
    fills = [buy(ledger, lot, i, '3') for i in range(3)]
    assert fills[-1]['quantity'] == '11.111111111111111111333333333333333333333333333333'
    assert fills[-1]['volume_residual_usdt'] == '-0.' + '0' * 47 + '1'
    assert [f['volume_usdt'] for f in fills] == ['33.333333333333333333', '33.333333333333333333', '33.333333333333333334']
    totals = ledger.totals(lot)
    assert totals['filled_buy_notional_usdt'] == '100'
    assert totals['entry_fees_usdt'] == '0.099999999999999999'
    assert totals['total_funding_usdt'] == '100.099999999999999999'


def test_c1_ex02_four_independent_assets_and_overlap(ledger, tmp_path):
    lots = [ledger.create_plan(plan(tmp_path, count=1, symbol=s))['lot_id'] for s in ASSETS]
    assert len(set(lots)) == 4
    for lot, price in zip(lots, ('10', '20', '25', '50')):
        buy(ledger, lot, 0, price)
    rows = [ledger.totals(lot) for lot in lots]
    assert [r['acquired_quantity'] for r in rows] == ['10', '5', '4', '2']
    assert accounting.exact_sum(Decimal(r['total_funding_usdt']) for r in rows) == Decimal('400.4')
    again = ledger.create_plan(plan(tmp_path, count=1, occurrence='another-crash'))['lot_id']
    assert again not in lots


def test_c1_ex03_ex04_harmonic_entry_open_and_closed(ledger, tmp_path):
    lot = ledger.create_plan(plan(tmp_path))['lot_id']
    buy(ledger, lot, 0, '10')
    buy(ledger, lot, 1, '20')
    missing = ledger.totals(lot)
    assert missing['marked_value_usdt'] is None
    assert missing['net_unrealized_pnl_usdt'] is None
    assert missing['remaining_buy_cost_usdt'] == '100'
    assert missing['effective_entry_price'] == '13.' + '3' * 48
    marked = ledger.totals(lot, mark_price='14')
    assert marked['marked_value_usdt'] == '105'
    assert marked['gross_unrealized_pnl_usdt'] == '5'
    assert marked['net_unrealized_pnl_usdt'] == '4.9'
    assert marked['fee_funding_usdt'] == '0.1'
    ledger.reconcile_exit(lot, '16')
    closed = ledger.totals(lot)
    assert closed['net_realized_pnl_usdt'] == '19.78'
    assert closed['gross_realized_pnl_usdt'] == '20'
    assert closed['sell_proceeds_usdt'] == '120'
    assert closed['remaining_quantity'] == closed['remaining_buy_cost_usdt'] == '0'
    assert closed['fee_funding_usdt'] == '0.22'
    assert closed['total_funding_usdt'] == '100.22'
    assert closed['position_state'] == 'closed'


def test_c1_ex05_partial_original_exit_and_no_late_fill(ledger, tmp_path):
    lot = ledger.create_plan(plan(tmp_path, count=3))['lot_id']
    buy(ledger, lot, 0, '10')
    buy(ledger, lot, 1, '20')
    ledger.reconcile_exit(lot, '16')
    row = ledger.totals(lot)
    for key, expected in dict(filled_buy_notional_usdt='66.666666666666666666',
                              acquired_quantity='4.99999999999999999995',
                              unspent_allocation_usdt='33.333333333333333334',
                              sell_proceeds_usdt='79.999999999999999999',
                              net_realized_pnl_usdt='13.186666666666666667',
                              total_funding_usdt='66.813333333333333332').items():
        assert row[key] == expected
    with pytest.raises(ValueError, match='sealed'):
        buy(ledger, lot, 2, '30')
    with ledger.store.connection() as c:
        assert c.execute("SELECT status FROM sim_leg WHERE id=?", (leg_key(lot, 'buy', 2),)).fetchone()[0] == 'unfilled_at_exit'
        assert c.execute("SELECT reference_date FROM sim_leg WHERE lot_id=? AND side='sell'", (lot,)).fetchone()[0] == '2026-12-04'


def test_missing_exit_seals_entries_and_keeps_saved_quantity_open(ledger, tmp_path):
    lot = ledger.create_plan(plan(tmp_path, count=3))['lot_id']
    buy(ledger, lot, 0, '10')
    assert ledger.reconcile_exit(lot) is None
    assert ledger.totals(lot)['position_state'] == 'open'
    with pytest.raises(ValueError, match='sealed'):
        buy(ledger, lot, 1, '20')
    ledger.reconcile_exit(lot, '16')
    assert ledger.totals(lot)['position_state'] == 'closed'


def test_c1_ex06_repeat_and_conflicting_price_do_not_change_money(ledger, tmp_path, monkeypatch):
    saved_plan = plan(tmp_path, count=1)
    lot = ledger.create_plan(saved_plan)['lot_id']
    first = buy(ledger, lot, 0, '10')
    ledger.reconcile_exit(lot, '16')
    before = ledger.totals(lot)
    with ledger.store.connection() as c:
        revision = c.execute('SELECT state_revision FROM sim_state').fetchone()[0]
    monkeypatch.setattr(accounting, 'divide50', lambda *a: pytest.fail('duplicate redivided a saved buy'))
    assert buy(ledger, lot, 0, '10.0') == first
    ledger.reconcile_exit(lot, '16')
    assert ledger.create_plan(saved_plan.model_copy(update={'provenance': {'job_id': 'retry'}}))['lot_id'] == lot
    with pytest.raises(accounting.AccountingError, match='duplicate_payload_conflict'):
        ledger.reconcile_exit(lot, '17')
    with ledger.store.connection() as c:
        assert c.execute('SELECT state_revision FROM sim_state').fetchone()[0] == revision
        assert c.execute('SELECT COUNT(*) FROM sim_fill').fetchone()[0] == 2
        assert c.execute('SELECT COUNT(*) FROM sim_fee').fetchone()[0] == 2
    # Restore only the test spy before a read computes informational effective entry.
    monkeypatch.undo()
    assert ledger.totals(lot) == before


@pytest.mark.parametrize('entry,exit_price,proceeds,net', [
    ('1e-100', '1e-100', '100', '-0.2'),
    ('1e100', '1e-100', '0', '-100.1'),
])
def test_c1_ex07_ex08_extreme_and_subquantum(ledger, tmp_path, entry, exit_price, proceeds, net):
    lot = ledger.create_plan(plan(tmp_path, count=1))['lot_id']
    buy(ledger, lot, 0, entry)
    fill = ledger.reconcile_exit(lot, exit_price)
    assert ledger.totals(lot)['sell_proceeds_usdt'] == proceeds
    assert ledger.totals(lot)['net_realized_pnl_usdt'] == net
    assert Decimal(fill['raw_volume_usdt']) > 0


def test_min_entry_max_exit_is_finite(ledger, tmp_path):
    lot = ledger.create_plan(plan(tmp_path, count=1))['lot_id']
    buy(ledger, lot, 0, '1e-100')
    fill = ledger.reconcile_exit(lot, '1e100')
    assert Decimal(fill['volume_usdt']) == Decimal('1e202')
    assert ledger.totals(lot)['remaining_quantity'] == '0'


@pytest.mark.parametrize('value', [None, '', '1,000', '1_000', 'true', True, False,
    np.bool_(True), 'NaN', 'Infinity', float('nan'), float('inf'), 0, -1,
    '1e-101', '1e101', '1.' + '1' * 50, ' ' * 257, '١٢', object()])
def test_c1_ex09_invalid_source_has_no_postings(ledger, tmp_path, value):
    lot = ledger.create_plan(plan(tmp_path, count=1))['lot_id']
    with pytest.raises(accounting.AccountingError):
        buy(ledger, lot, 0, value)
    with ledger.store.connection() as c:
        assert c.execute('SELECT COUNT(*) FROM sim_fill').fetchone()[0] == 0
        assert c.execute('SELECT COUNT(*) FROM sim_fee').fetchone()[0] == 0
        assert c.execute('SELECT COUNT(*) FROM sim_funding').fetchone()[0] == 0
        assert set(r[0] for r in c.execute('SELECT state FROM sim_work')) == {'pending'}


def test_c1_ex10_completed_without_exposure_has_no_sale_or_return(ledger, tmp_path):
    lot = ledger.create_plan(plan(tmp_path, count=3))['lot_id']
    assert ledger.reconcile_exit(lot, '16') is None
    row = ledger.totals(lot)
    assert row['position_state'] == 'unfilled'
    assert row['unspent_allocation_usdt'] == '100'
    assert row['effective_entry_price'] is row['gross_return_pct'] is None
    assert row['total_funding_usdt'] == '0'
    with ledger.store.connection() as c:
        assert c.execute('SELECT COUNT(*) FROM sim_fill').fetchone()[0] == 0


def test_numeric_context_rounding_precision_and_source_text():
    with localcontext() as ambient:
        ambient.prec, ambient.rounding = 3, ROUND_DOWN
        assert accounting.monetary(Decimal('5e-19')) == 0
        assert accounting.monetary(Decimal('15e-19')) == Decimal('2e-18')
        values = (Decimal('1e202'), Decimal('1e-198'), Decimal('-1e202'))
        for order in permutations(values):
            assert accounting.exact_sum(order) == Decimal('1e-198')
        assert accounting.leg_allocation(3, 2) == Decimal('33.333333333333333334')
    assert accounting.price_input(0.1).source_value_text == '0.1'
    assert accounting.price_input('  +1.00e-2 ').source_value_text == '  +1.00e-2 '
    assert accounting.price_input(np.float64(0.1)).value == Decimal('0.1')
    assert accounting.price_input(np.int64(3)).value == 3
    assert accounting.canonical(Decimal('-0.000')) == '0'
    assert accounting.display_money('-0.001') == '-<0.01 USDT'
    assert accounting.display_money('19.785') == '19.78 USDT'
    assert accounting.display_significant('1e-100', 12) == '1e-100'
    assert accounting.leg_allocation(10**20, 0) == Decimal('1e-18')
    with pytest.raises(accounting.AccountingError, match='numeric_out_of_range'):
        accounting.price_input(10**5000)
    with pytest.raises(accounting.AccountingError, match='invalid_numeric'):
        accounting.price_input(-(10**5000))


@pytest.mark.parametrize('count', [0, -1, True, 2.5, 10**20+1])
def test_invalid_or_zero_allocation_split_rejected_before_expansion(count):
    with pytest.raises(accounting.AccountingError, match='allocation_invalid'):
        accounting.leg_allocation(count, 0)


def test_reference_day_guard_and_start_boundary(ledger, tmp_path):
    p = plan(tmp_path, count=1)
    ledger.store.clock.at = datetime(2026, 11, 24, 23, 59, tzinfo=timezone.utc)
    with pytest.raises(ValueError, match='not complete'):
        ledger.create_plan(p)
    ledger.store.clock.at = datetime(2026, 11, 25, 0, 0, tzinfo=timezone.utc)
    lot = ledger.create_plan(p)['lot_id']
    buy(ledger, lot, 0, '10')  # same-day scheduled open is permitted
    with pytest.raises(ValueError, match='not eligible'):
        ledger.reconcile_exit(lot, '16')
