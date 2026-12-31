"""Native all-market Dip groups: one parameter result across the universe."""

import importlib

from . import dip_artifacts

ANALYSIS_EXPERIMENTS = {
    "intraday-drop": ("intraday-dip-all-markets", "Intraday Dip · all markets"),
    "intraday-dip-spike-combined": ("intraday-dip-spike-combined-all-markets", "Intraday Dip + Spike · all markets"),
    "vol-threshold": ("vol-threshold-all-markets", "Volatility Threshold · long · all markets"),
    "vol-threshold-short": ("vol-threshold-short-all-markets", "Volatility Threshold · short · all markets"),
    "vol-threshold-directional": ("vol-threshold-directional-all-markets", "Volatility Threshold · directional · all markets"),
}
PARAMETER_KEYS = ("analysis", "threshold_fraction", "horizon_days", "signal_mode", "crossings_only",
                  "grouping_scope", "minimum_group_closed_trades")
EXTRA_METRIC_KEYS = ("eligible", "minimum_closed_trades", "markets_in_scope", "markets_evaluated",
                     "markets_skipped", "markets_failed", "markets_with_trades", "markets_with_closed_trades",
                     "total_spent_closed_usdt", "total_sale_proceeds_usdt", "gross_pnl_usdt",
                     "gross_return_on_spent_capital_pct")


def validate(db):
    dip_artifacts.validate(db)
    producer = importlib.import_module("core.dip_market_groups")
    producer.MarketGroupSweepStore.validate(db)
    analyses = dip_artifacts.read_manifest(db)["parameter_grid"]["analyses"]
    if len(analyses) != 1 or analyses[0] not in ANALYSIS_EXPERIMENTS:
        raise ValueError("Unsupported all-market study")


def metrics_query():
    return """SELECT group_id AS parameter_id,'ALL_MARKETS' AS symbol,
        analysis,threshold_fraction,horizon_days,signal_mode,crossings_only,
        'all_markets' AS grouping_scope,minimum_closed_trades AS minimum_group_closed_trades,
        candidate_count AS signals,selected_count AS filled_count,selected_count AS accepted_signals,
        suppressed_count AS blocked_signals,closed_count AS closed_trades,pending_count AS pending_trades,
        missing_forward_candle_count AS missing_exit_trades,
        mean_return_pct,median_return_pct,win_rate_pct,return_stddev_pct AS stddev_return_pct,
        min_return_pct AS worst_return_pct,max_return_pct AS best_return_pct,mae_count,mean_mae_pct,worst_mae_pct,
        100.0*selected_count/nullif(candidate_count,0) AS fill_rate_pct,completion_rate_pct,
        eligible,minimum_closed_trades,markets_in_scope,markets_evaluated,markets_skipped,markets_failed,
        markets_with_trades,markets_with_closed_trades,total_spent_closed_usdt,total_sale_proceeds_usdt,
        gross_pnl_usdt,gross_return_on_spent_capital_pct FROM market_group_results"""
