"""Native trade sources and normalized parameter metrics for research artifacts."""

from .reader import IMPORTED_KINDS, STANDALONE, PARAMETER_KEYS, standalone_metrics_query
from . import dip_artifacts, low_volatility_artifacts, market_group_artifacts, study_artifacts, spike_atr_artifacts


def trade_source(kind):
    if kind in study_artifacts.METHODS:
        return f"({study_artifacts.trade_query(kind)})", "parameter_id"
    if kind == "dip_all_markets":
        return ("(SELECT * EXCLUDE(parameter_id),group_id AS parameter_id,gross_return_pct AS strategy_return_pct,"
                "source_event_id AS signal_id,entry_date AS entry_start_date FROM market_group_trades)", "parameter_id")
    if kind in low_volatility_artifacts.GROUPED_KINDS:
        return ("(SELECT *,group_id AS parameter_id,gross_return_pct AS strategy_return_pct,"
                "source_event_id AS signal_id,entry_date AS entry_start_date FROM market_group_trades)", "parameter_id")
    if kind in low_volatility_artifacts.KINDS:
        return (f"(SELECT *,{low_volatility_artifacts.parameter_id_sql()} AS parameter_id,"
                "gross_return_pct AS strategy_return_pct,source_event_id AS signal_id,"
                "entry_date AS entry_start_date FROM parameter_trades)", "parameter_id")
    if kind in {"crash", "spike"}:
        return "trades", "parameter_id"
    if kind == "combined":
        return "selected_trades", "combined_parameter_id"
    if kind == STANDALONE:
        return ("(SELECT *,gross_return_pct AS strategy_return_pct,source_event_id AS signal_id,"
                "first_entry_date AS entry_start_date FROM parameter_trades)", "parameter_id")
    if kind == "dip":
        return ("(SELECT *,gross_return_pct AS strategy_return_pct,source_event_id AS signal_id,"
                "entry_date AS entry_start_date FROM parameter_trades)", "parameter_id")
    raise ValueError("Unsupported research accounting source")


# The first group is the exact metric set printed by print_top_parameter_strategies
# in 01_crash_twap.py. Coverage columns supplement it without inventing returns.
CORE_COLUMNS = (
    ("signals", "Signals", "count"),
    ("candidates", "Candidates", "count"),
    ("filled_count", "Filled", "count"),
    ("closed_trades", "Closed trades", "count"),
    ("mean_return_pct", "Mean %", "signed"),
    ("median_return_pct", "Median %", "signed"),
    ("win_rate_pct", "Win %", "pct"),
    ("stddev_return_pct", "Stddev %", "pct"),
    ("worst_return_pct", "Worst %", "signed"),
    ("best_return_pct", "Best %", "signed"),
    ("mean_mae_pct", "Mean MAE %", "signed"),
    ("worst_mae_pct", "Worst MAE %", "signed"),
    ("fill_rate_pct", "Fill %", "pct"),
    ("completion_rate_pct", "Completion %", "pct"),
    ("baseline_sample_count", "Baseline samples", "count"),
    ("baseline_mean_return_pct", "Original baseline mean %", "signed"),
    ("mean_excess_return_percentage_points", "Excess vs orig. baseline (pp)", "points"),
    ("eligible", "Meets group minimum", "boolean"),
    ("minimum_closed_trades", "Min. closed trades", "count"),
    ("minimum_mean_return_pct", "Required mean %", "signed"),
    ("minimum_median_return_pct", "Required median %", "signed"),
    ("minimum_worst_return_pct", "Required worst %", "signed"),
    ("total_spent_closed_usdt", "Closed notional USDT", "amount"),
    ("total_sale_proceeds_usdt", "Proceeds USDT", "amount"),
    ("gross_pnl_usdt", "Gross PnL USDT", "amount"),
    ("gross_return_on_spent_capital_pct", "Return on notional %", "signed"),
    ("btc_entry_atr_pct", "BTC entry ATR %", "pct"),
    ("btc_future_atr_pct", "BTC future ATR %", "pct"),
    ("alt_entry_atr_pct", "Altcoin entry ATR %", "pct"),
    ("alt_future_atr_pct", "Altcoin future ATR %", "pct"),
    ("median_change_pct", "Median ATR change %", "signed"),
    ("aggregate_change_pct", "Aggregate ATR change %", "signed"),
    ("coverage_pct", "Altcoin ATR coverage %", "pct"),
    ("btc_coverage_pct", "BTC ATR coverage %", "pct"),
    ("alt_close", "Original altcoin close return %", "signed"),
    ("btc_close", "BTC close return %", "signed"),
    ("minimum_review_setups", "Min. completed events", "count"),
)
COVERAGE_COLUMNS = (
    ("unresolved_trades", "Unresolved exits", "count"),
    ("qualifying_windows", "Qualifying windows", "count"),
    *((key, key.replace('_', ' ').capitalize(), "count") for key in study_artifacts.ATR_METRICS[:11]),
    ("pending_trades", "Pending exits", "count"),
    ("missing_exit_trades", "Missing exits", "count"),
    ("skipped_entry_count", "Skipped entries", "count"),
    ("mae_count", "Measured MAE", "count"),
    ("event_count", "Benchmark events", "count"),
    ("eligible_event_count", "Eligible events", "count"),
    ("total_signals", "All signals", "count"),
    ("blocked_signals", "Blocked signals", "count"),
    ("overlap_blocked_signals", "Overlap blocked", "count"),
    ("neutral_signals", "Neutral signals", "count"),
    ("missing_trigger_signals", "Missing trigger prices", "count"),
    ("accepted_long_signals", "Long signals", "count"),
    ("accepted_short_signals", "Short signals", "count"),
    ("long_closed_trades", "Closed longs", "count"),
    ("short_closed_trades", "Closed shorts", "count"),
    ("long_mean_return_pct", "Long mean %", "signed"),
    ("short_mean_return_pct", "Short mean %", "signed"),
    ("long_win_rate_pct", "Long win %", "pct"),
    ("short_win_rate_pct", "Short win %", "pct"),
    ("markets_in_scope", "Markets in scope", "count"),
    ("markets_evaluated", "Markets evaluated", "count"),
    ("markets_skipped", "Markets skipped", "count"),
    ("markets_failed", "Markets failed", "count"),
    ("markets_with_trades", "Markets with trades", "count"),
    ("markets_with_closed_trades", "Markets with closed trades", "count"),
)
RAW_METRICS = {
    "signals": "p.signal_count", "candidates": "p.candidates_count", "filled_count": "p.filled_count",
    "closed_trades": "p.returned_filled_count", "mean_return_pct": "p.average_return_pct",
    "median_return_pct": "p.median_return_pct", "win_rate_pct": "p.win_rate_pct",
    "stddev_return_pct": "p.sample_stddev_return_pct", "worst_return_pct": "p.min_completed_return_pct",
    "best_return_pct": "p.max_completed_return_pct", "mean_mae_pct": "p.mean_mae_pct", "worst_mae_pct": "p.worst_mae_pct",
    "fill_rate_pct": "p.fill_rate_pct", "completion_rate_pct": "100.0*p.returned_filled_count/nullif(p.filled_count,0)",
    "pending_trades": "p.pending_count", "missing_exit_trades": "p.missing_exit_candle_count",
    "skipped_entry_count": "p.skipped_entry_unavailable_count", "mae_count": "p.mae_count",
    "event_count": "p.event_count", "eligible_event_count": "p.eligible_event_count",
}


def normalized_query(db, kind):
    if kind in {STANDALONE, *IMPORTED_KINDS}:
        query = (study_artifacts.metrics_query(kind) if kind in study_artifacts.METHODS else
                 spike_atr_artifacts.metrics_query() if kind == "spike_atr" else
                 low_volatility_artifacts.metrics_query(grouped=kind in low_volatility_artifacts.GROUPED_KINDS,
                                                       spike=kind in low_volatility_artifacts.SPIKE_KINDS,
                                                       short=kind in low_volatility_artifacts.SHORT_KINDS,
                                                       directional=kind in low_volatility_artifacts.DIRECTIONAL_KINDS)
                 if kind in low_volatility_artifacts.KINDS else
                 market_group_artifacts.metrics_query() if kind == "dip_all_markets" else
                 dip_artifacts.metrics_query() if kind == "dip" else standalone_metrics_query())
        present = {col[0] for col in db.execute(query + " LIMIT 0").description}
        columns = [col for col in (*CORE_COLUMNS, *COVERAGE_COLUMNS) if col[0] in present]
        return query, columns
    if kind in {"crash", "spike"}:
        metrics = RAW_METRICS
        settings = """p.parameter_id,p.benchmark_symbol,c.crash_window_days AS event_window_days,
            abs(c.crash_threshold)*100 AS threshold_pct,c.crash_day_volume_top_n AS volume_top_n,
            c.retest_window_days,p.retest_tolerance,p.breadth_threshold,c.post_signal_candidate_window_days,
            c.open_entry_delay_days,c.open_entry_split_days,p.forward_window_days"""
        source = "parameter_metrics p JOIN configurations c USING(config_id)"
    elif kind == "combined":
        present = {row[0] for row in db.execute("DESCRIBE parameter_results").fetchall()}
        metrics = {
            "signals": "p.accepted_signals", "candidates": "p.accepted_candidates",
            **{key: f"p.{key}" for key in ("filled_count", "closed_trades", "mean_return_pct", "median_return_pct", "win_rate_pct",
                                          "stddev_return_pct", "worst_return_pct", "best_return_pct", "mean_mae_pct", "worst_mae_pct")},
            "fill_rate_pct": "100.0*p.filled_count/nullif(p.accepted_candidates,0)",
            "completion_rate_pct": "100.0*p.closed_trades/nullif(p.filled_count,0)",
            "skipped_entry_count": "p.accepted_candidates-p.filled_count",
            **{key: f"p.{key}" for key, _, _ in COVERAGE_COLUMNS if key in present},
        }
        # Older combined artifacts have no stored MAE-coverage count, but the
        # original closed trade evidence is available in their own database.
        if "mae_count" not in metrics:
            metrics["mae_count"] = "coalesce(m.mae_count,0)"
            source = """parameter_results p LEFT JOIN (SELECT combined_parameter_id,
                count(mae_pct) FILTER(WHERE outcome_status='closed') AS mae_count
                FROM selected_trades GROUP BY combined_parameter_id) m USING(combined_parameter_id)"""
        else:
            source = "parameter_results p"
        settings = "p.combined_parameter_id AS parameter_id," + ",".join(f"p.{key}" for key in PARAMETER_KEYS)
    else:
        raise ValueError("Unsupported research run type")
    # Every core metric must exist; optional coverage fields differ by producer.
    columns = [col for col in (*CORE_COLUMNS, *COVERAGE_COLUMNS) if col[0] in metrics]
    query = "SELECT " + settings + "," + ",".join(f"{expression} AS {key}" for key, expression in metrics.items()) + " FROM " + source
    return query, columns
