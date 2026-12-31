"""Financial expectations from the original 13-study completed-day fixtures."""

from collections import Counter
from decimal import Decimal

# Executed prices (including repeats), total posted fees, gross and net realized USDT.
EXPECTED = {
    "spikescope": (("12", "15"), "0.225", "25", "24.775"),
    "low-volatility": (("10", "11"), "0.190909090909090909", "-9.090909090909090909", "-9.281818181818181818"),
    "dip": (("9.5", "9.5", "12"), "0.326315789473684211", "26.315789473684210526", "26.089473684210526315"),
    "crash-twap": (
        ("10", "10", "16", "16", "20", "20", "20"),
        "0.353333333333333332", "19.999999999999999999", "19.646666666666666667",
    ),
    "intraday-spike": (
        ("100", "100", "110", "110", "110"),
        "0.481818181818181818", "-18.181818181818181818", "-18.563636363636363636",
    ),
    "intraday-dip-spike-combined": (
        ("90", "100", "100", "110", "110"),
        "0.502020202020202020", "2.020202020202020202", "1.618181818181818182",
    ),
    "combined-twap": (("10", "10", "10"), "0.2", "0", "-0.2"),
    "combined-twap-long-short": (("10", "10", "10"), "0.2", "0", "-0.2"),
    "spike-twap": (("15", "15", "16"), "0.306666666666666667", "6.666666666666666667", "6.46"),
    "vol-threshold": (("100", "100", "100", "100"), "0.4", "0", "-0.4"),
    "vol-threshold-directional": (
        ("90", "90", "100", "100"),
        "0.422222222222222222", "-22.222222222222222222", "-22.644444444444444444",
    ),
    "high-volatility-short": (("110", "110"), "0.2", "0", "-0.2"),
    "spike-price-short": (
        ("9", "12", "12", "14.399999999999999", "14.399999999999999"),
        "0.494999999999999992", "5.000000000000008333", "4.605000000000008341",
    ),
}


def assert_replay_finances(store, app_id):
    prices, fees, gross, net = EXPECTED[app_id]
    with store.connection() as connection:
        fills = connection.execute(
            """SELECT json_extract(f.body, '$.execution_price'), fee.amount_usdt
               FROM sim_fill f JOIN sim_lot l ON l.id=f.lot_id JOIN sim_basket b ON b.id=l.basket_id
               LEFT JOIN sim_fee fee ON fee.fill_id=f.id WHERE b.app_id=?""", (app_id,)
        ).fetchall()
        projections = connection.execute(
            """SELECT json_extract(p.body, '$.gross_realized_pnl_usdt'), json_extract(p.body, '$.net_realized_pnl_usdt')
               FROM sim_projection p JOIN sim_lot l ON l.id=p.lot_id JOIN sim_basket b ON b.id=l.basket_id
               WHERE b.app_id=?""", (app_id,)
        ).fetchall()
    assert Counter(row[0] for row in fills) == Counter(prices)
    assert all(row[1] is not None for row in fills)
    assert sum(Decimal(row[1]) for row in fills) == Decimal(fees)
    assert sum(Decimal(row[0]) for row in projections) == Decimal(gross)
    assert sum(Decimal(row[1]) for row in projections) == Decimal(net)
