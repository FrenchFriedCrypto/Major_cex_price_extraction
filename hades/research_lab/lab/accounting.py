"""Trade-level accounting overlay for immutable research backtests.

This is deliberately not a new signal/stop-order replay. It assumes an exact
loss at the selected threshold for completed trades whose measured MAE reached it,
without changing original TWAP fills, scheduled exits or basket reservations.
Unmeasured/pending trades are not counted as having stopped.
"""

from contextlib import closing
from pathlib import Path
import statistics
from typing import Literal

import duckdb

from .artifacts import COMBINED_KINDS, STANDALONE, finite, rows_from_cursor
from core.artifacts.queries import trade_source
from . import low_volatility_artifacts

STOP_LOSS_PCT = -80.0
ORIGINAL = "original"
STOP80 = "stop80"
STOP_THRESHOLDS = {STOP80: STOP_LOSS_PCT, "stop60": -60.0, "stop40": -40.0}
Mode = Literal["original", "stop80", "stop60", "stop40"]


def stop_threshold(mode: Mode) -> float | None:
    if mode == ORIGINAL:
        return None
    if mode not in STOP_THRESHOLDS:
        raise ValueError("Unsupported accounting mode")
    return STOP_THRESHOLDS[mode]


def stop_label(mode: Mode) -> str:
    threshold = stop_threshold(mode)
    return "Original" if threshold is None else f"−{abs(threshold):g}%"


def stop_condition(alias="t", *, mode=STOP80):
    threshold = stop_threshold(mode)
    if threshold is None:
        return "false"
    return f"({alias}.outcome_status='closed' AND {alias}.mae_pct IS NOT NULL AND {alias}.mae_pct<={threshold})"


def adjusted_value(column, mode, alias="t"):
    threshold = stop_threshold(mode)
    if threshold is None:
        return f"{alias}.{column}"
    return f"CASE WHEN {stop_condition(alias, mode=mode)} THEN {threshold} ELSE {alias}.{column} END"


def read_equity(path: Path, kind: str, parameter_id: str, *, mode=ORIGINAL):
    """Additive realized returns, grouped by actual exit date, for one parameter."""
    table, key = trade_source(kind)
    with closing(duckdb.connect(str(path), read_only=True, config={"threads": 2})) as db:
        days = db.execute(f"""SELECT t.exit_date,min(t.entry_date),count(*),
            sum({adjusted_value("strategy_return_pct", mode)})
            FROM {table} t WHERE t.{key}=? AND t.outcome_status='closed'
            GROUP BY t.exit_date ORDER BY t.exit_date""", [parameter_id]).fetchall()
    points = []
    cumulative = 0.0
    if days:
        points.append({"date": min(day[1] for day in days).isoformat(), "cumulative_return_pct": cumulative})
        for exit_date, _, _, daily_return in days:
            cumulative += daily_return
            points.append({"date": exit_date.isoformat(), "cumulative_return_pct": cumulative})
    return {"closed_trades": sum(day[2] for day in days), "points": points}


def aggregate_query(kind, *, mode=STOP80):
    table, key = trade_source(kind)
    condition = stop_condition(mode=mode)
    direction_column = ",t.direction" if kind in COMBINED_KINDS else ""
    notional_column = ",t.entry_notional" if kind == "dip_all_markets" else ""
    financial_metrics = """,
               coalesce(sum(entry_notional) FILTER(WHERE outcome_status='closed'),0) AS total_spent_closed_usdt,
               coalesce(sum(entry_notional*(1+ret/100)) FILTER(WHERE outcome_status='closed'),0) AS total_sale_proceeds_usdt,
               coalesce(sum(entry_notional*ret/100) FILTER(WHERE outcome_status='closed'),0) AS gross_pnl_usdt,
               100.0*sum(entry_notional*ret/100) FILTER(WHERE outcome_status='closed')/
                   nullif(sum(entry_notional) FILTER(WHERE outcome_status='closed'),0) AS gross_return_on_spent_capital_pct
    """ if kind == "dip_all_markets" else ""
    # The relative return uses the trade's own symbol baseline, not the
    # unconditional baseline pooled across all market-days.
    excess_column = (f", t.excess_return_percentage_points + {adjusted_value('strategy_return_pct', mode)}"
                     " - t.strategy_return_pct AS adjusted_excess"
                     if kind in low_volatility_artifacts.GROUPED_KINDS else "")
    excess_metric = (",avg(adjusted_excess) FILTER(WHERE outcome_status='closed') AS mean_excess_return_percentage_points"
                     if kind in low_volatility_artifacts.GROUPED_KINDS else "")
    baskets = ""
    basket_select = ""
    basket_join = ""
    if kind in COMBINED_KINDS:
        # New producer reserves through scheduled exits, even for an unfilled
        # candidate. Its basket metric requires the inclusive lock to finish.
        eligible = ("WHERE EXISTS(SELECT 1 FROM signal_decisions s WHERE s.parameter_id=a.parameter_id "
                    "AND s.event_id=a.signal_id AND s.accepted AND s.busy_until <= "
                    "(SELECT CAST(cutoff_utc AT TIME ZONE 'UTC' AS DATE) FROM sweep_metadata))"
                    if kind == STANDALONE else "")
        baskets = f""", closed_baskets AS (
            SELECT parameter_id,direction,signal_id,avg(ret) AS basket_return
            FROM adjusted a {eligible} GROUP BY parameter_id,direction,signal_id
            HAVING count(*)=count(ret)
        ), basket_metrics AS (
            SELECT parameter_id,count(*) AS fully_closed_baskets,
                   avg(basket_return) AS mean_basket_return_pct,
                   median(basket_return) AS median_basket_return_pct,
                   100.0*count(*) FILTER(WHERE basket_return>0)/nullif(count(*),0) AS basket_win_rate_pct
            FROM closed_baskets GROUP BY parameter_id
        )"""
        basket_select = ",coalesce(b.fully_closed_baskets,0) AS fully_closed_baskets,b.mean_basket_return_pct,b.median_basket_return_pct,b.basket_win_rate_pct"
        basket_join = " LEFT JOIN basket_metrics b USING(parameter_id)"
    return f"""WITH adjusted AS (
        SELECT t.{key} AS parameter_id,t.signal_id,t.position_side{direction_column}{notional_column},
               {adjusted_value("strategy_return_pct", mode)} AS ret,
               {adjusted_value("mae_pct", mode)} AS mae,
               t.outcome_status,coalesce({condition},false) AS stopped{excess_column}
        FROM {table} t
    ), trade_metrics AS (
        SELECT parameter_id,count(*) FILTER(WHERE stopped) AS stopped_trades,
               count(*) FILTER(WHERE outcome_status='closed') AS closed_observations,
               count(*) FILTER(WHERE outcome_status='closed' AND mae IS NULL) AS unmeasured_mae_trades,
               avg(ret) FILTER(WHERE outcome_status='closed') AS mean_return_pct,
               median(ret) FILTER(WHERE outcome_status='closed') AS median_return_pct,
               100.0*count(*) FILTER(WHERE outcome_status='closed' AND ret>0)/nullif(count(ret) FILTER(WHERE outcome_status='closed'),0) AS win_rate_pct,
               stddev_samp(ret) FILTER(WHERE outcome_status='closed') AS stddev_return_pct,
               min(ret) FILTER(WHERE outcome_status='closed') AS worst_return_pct,
               max(ret) FILTER(WHERE outcome_status='closed') AS best_return_pct,
               avg(mae) FILTER(WHERE outcome_status='closed') AS mean_mae_pct,
               min(mae) FILTER(WHERE outcome_status='closed') AS worst_mae_pct,
               count(mae) FILTER(WHERE outcome_status='closed') AS mae_count,
               avg(ret) FILTER(WHERE outcome_status='closed' AND position_side='long') AS long_mean_return_pct,
               avg(ret) FILTER(WHERE outcome_status='closed' AND position_side='short') AS short_mean_return_pct,
               100.0*count(*) FILTER(WHERE outcome_status='closed' AND position_side='long' AND ret>0)/nullif(count(ret) FILTER(WHERE outcome_status='closed' AND position_side='long'),0) AS long_win_rate_pct,
               100.0*count(*) FILTER(WHERE outcome_status='closed' AND position_side='short' AND ret>0)/nullif(count(ret) FILTER(WHERE outcome_status='closed' AND position_side='short'),0) AS short_win_rate_pct{financial_metrics}{excess_metric}
        FROM adjusted GROUP BY parameter_id
    ){baskets}
    SELECT a.*{basket_select} FROM trade_metrics a{basket_join}"""


TRADE_METRIC_KEYS = frozenset({"mean_return_pct", "median_return_pct", "win_rate_pct", "stddev_return_pct",
                              "worst_return_pct", "best_return_pct", "mean_mae_pct", "worst_mae_pct", "mae_count",
                              "long_mean_return_pct", "short_mean_return_pct", "long_win_rate_pct", "short_win_rate_pct",
                              "fully_closed_baskets", "mean_basket_return_pct", "median_basket_return_pct", "basket_win_rate_pct"})
TRADE_METRIC_KEYS |= {"total_spent_closed_usdt", "total_sale_proceeds_usdt", "gross_pnl_usdt", "gross_return_on_spent_capital_pct"}
COUNT_KEYS = frozenset({"stopped_trades", "unmeasured_mae_trades", "mae_count", "fully_closed_baskets"})
ZERO_METRIC_KEYS = COUNT_KEYS | {"total_spent_closed_usdt", "total_sale_proceeds_usdt", "gross_pnl_usdt"}


def read_adjustments(path: Path, kind: str, *, mode=STOP80):
    with closing(duckdb.connect(str(path), read_only=True, config={"threads": 4})) as db:
        rows = rows_from_cursor(db.execute(aggregate_query(kind, mode=mode)))
    return {row["parameter_id"]: {key: finite(value) for key, value in row.items() if key != "parameter_id"} for row in rows}


def merge_metrics(original: dict, adjustment: dict | None, kind: str):
    result = dict(original)
    adjustment = adjustment or {}
    for key in result.keys() & TRADE_METRIC_KEYS:
        if kind not in COMBINED_KINDS and key in {"fully_closed_baskets", "mean_basket_return_pct", "median_basket_return_pct", "basket_win_rate_pct"}:
            continue
        result[key] = adjustment.get(key, 0 if key in ZERO_METRIC_KEYS else None)
    for key in ("stopped_trades", "unmeasured_mae_trades", "stddev_return_pct"):
        result[key] = adjustment.get(key, 0 if key in COUNT_KEYS else None)
    if kind in low_volatility_artifacts.KINDS - low_volatility_artifacts.GROUPED_KINDS:
        mean, baseline = result["mean_return_pct"], result["baseline_mean_return_pct"]
        result["mean_excess_return_percentage_points"] = mean-baseline if mean is not None and baseline is not None else None
    elif kind in low_volatility_artifacts.GROUPED_KINDS:
        result["mean_excess_return_percentage_points"] = adjustment.get("mean_excess_return_percentage_points")
    return result


def summarize(rows):
    def values(key):
        return [row[key] for row in rows if row.get(key) is not None]
    def median(key):
        data = values(key)
        return statistics.median(data) if data else None
    means = values("mean_return_pct")
    return {"parameter_count": len(rows), "median_mean_return_pct": median("mean_return_pct"),
            "median_median_return_pct": median("median_return_pct"), "median_win_rate_pct": median("win_rate_pct"),
            "best_mean_return_pct": max(means) if means else None, "positive_mean_count": sum(v>0 for v in means),
            "median_worst_mae_pct": median("worst_mae_pct"), "stopped_trade_observations": sum(row["stopped_trades"] for row in rows)}
