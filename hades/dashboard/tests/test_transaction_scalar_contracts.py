"""Scalar normalization and canonical record validation across Hades producers."""

from datetime import datetime

import numpy as np
import pandas as pd
import pytest

import core.transaction_csv as transaction


@pytest.mark.parametrize("value, normalized, number", [
    (None, None, None), (pd.NA, None, None), (pd.NaT, None, None),
    (float("nan"), None, None), (np.float32("nan"), None, None),
    ("", None, None), (" \t", None, None),
    (" 12.5 ", " 12.5 ", 12.5), ("text", "text", None),
    (0, 0, 0.), (1, 1, 1.), (1.25, 1.25, 1.25),
    (float("inf"), float("inf"), None), (float("-inf"), float("-inf"), None),
    (True, True, None), (False, False, None), (np.int64(4), np.int64(4), 4.),
    (pd.Timestamp("2024-01-01"), datetime(2024, 1, 1), None),
])
def test_scalar_normalization_preserves_null_and_numeric_contract(value, normalized, number):
    assert transaction._is_null(value) == (normalized is None)
    actual = transaction._normalize_cell(value)
    assert actual == normalized
    assert type(actual) is type(normalized)
    assert transaction._finite_number(value) == number


def test_fill_validation_still_rejects_invalid_numbers_and_orphans():
    valid = transaction.empty_fill_record(
        trade_id="trade-1", fill_id="fill-1", strategy_id="example", record_type="research",
        symbol="AAAUSDT", position_side="long", fill_role="entry", execution_side="buy",
        fill_sequence=1, fill_count=1, time_precision="date", fill_date="2024-01-01",
        price=10., quantity=2., quantity_unit="AAA", notional=20., notional_currency="USDT",
    )
    frame = transaction.prepare_fill_frame([valid], parent_trade_ids=["trade-1"])
    assert frame.loc[0, "notional"] == 20.
    for value in (None, True, float("inf"), -1., "text"):
        with pytest.raises(transaction.TransactionSchemaError, match="price must be finite and positive"):
            transaction.prepare_fill_frame([{**valid, "price": value}], parent_trade_ids=["trade-1"])
    with pytest.raises(transaction.TransactionSchemaError, match="fill rows reference unknown trade_id values"):
        transaction.prepare_fill_frame([valid], parent_trade_ids=["other-trade"])
