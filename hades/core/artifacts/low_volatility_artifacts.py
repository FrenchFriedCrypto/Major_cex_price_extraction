"""Read-only adapter for the low/high daily percentile volatility studies."""

from datetime import datetime, timezone
import json
from types import SimpleNamespace


METHODOLOGY = "past-only-percentile-independent-horizon-overlap-futures-v2"
SPIKE_METHODOLOGY = "past-only-upper-percentile-independent-horizon-overlap-futures-v2"
SPIKE_SHORT_METHODOLOGY = "past-only-upper-percentile-independent-horizon-overlap-futures-short-v2"
DIRECTIONAL_METHODOLOGY = "past-only-percentile-independent-horizon-overlap-futures-directional-3d-v2"
SPIKE_DIRECTIONAL_METHODOLOGY = "past-only-upper-percentile-independent-horizon-overlap-futures-directional-3d-v2"
ALGORITHM = "Sample stddev of daily log returns, annualized sqrt(365); rank against prior valid windows using <=."
SPIKE_ALGORITHM = ALGORITHM + " Select volatility spikes where percentile rank >= threshold."
SPIKE_SHORT_ALGORITHM = SPIKE_ALGORITHM + " Short return is 100 * (1 - exit close / entry close)."
DIRECTIONAL_RULE = " Short if the open exactly 3 calendar days earlier exceeds the signal close; otherwise long. Missing reference opens are skipped."
DIRECTIONAL_ALGORITHM = ALGORITHM + DIRECTIONAL_RULE
SPIKE_DIRECTIONAL_ALGORITHM = SPIKE_ALGORITHM + DIRECTIONAL_RULE
PARAMETER_KEYS = ("symbol", "volatility_window_days", "minimum_prior_history_windows",
                  "percentile_threshold_pct", "forward_horizon_days")
GROUP_PARAMETER_KEYS = (*PARAMETER_KEYS[1:], "grouping_scope", "minimum_group_closed_trades")
SPIKE_PARAMETER_KEYS = (*PARAMETER_KEYS, "study")
METHODS = {"low_volatility": METHODOLOGY, "low_volatility_all_markets": METHODOLOGY,
           "volatility_spike": SPIKE_METHODOLOGY, "volatility_spike_all_markets": SPIKE_METHODOLOGY,
           "volatility_spike_short": SPIKE_SHORT_METHODOLOGY,
           "volatility_spike_short_all_markets": SPIKE_SHORT_METHODOLOGY,
           "low_volatility_directional": DIRECTIONAL_METHODOLOGY,
           "low_volatility_directional_all_markets": DIRECTIONAL_METHODOLOGY,
           "volatility_spike_directional": SPIKE_DIRECTIONAL_METHODOLOGY,
           "volatility_spike_directional_all_markets": SPIKE_DIRECTIONAL_METHODOLOGY}
KINDS = set(METHODS)
GROUPED_KINDS = {"low_volatility_all_markets", "volatility_spike_all_markets", "volatility_spike_short_all_markets",
                 "low_volatility_directional_all_markets", "volatility_spike_directional_all_markets"}
SPIKE_DIRECTIONAL_KINDS = {"volatility_spike_directional", "volatility_spike_directional_all_markets"}
DIRECTIONAL_KINDS = {"low_volatility_directional", "low_volatility_directional_all_markets", *SPIKE_DIRECTIONAL_KINDS}
SHORT_KINDS = {"volatility_spike_short", "volatility_spike_short_all_markets"}
SPIKE_KINDS = {"volatility_spike", "volatility_spike_all_markets", *SHORT_KINDS, *SPIKE_DIRECTIONAL_KINDS}
GROUP_METRIC_KEYS = ("eligible", "minimum_closed_trades", "markets_in_scope", "markets_evaluated",
                     "markets_skipped", "markets_failed", "markets_with_trades", "markets_with_closed_trades")


def parameter_id_sql():
    # Both native tables carry this composite identity; neither stores a Lab ID.
    return "sha256(to_json(struct_pack(" + ",".join(f"{key} := {key}" for key in PARAMETER_KEYS) + ")))"


def parameter_keys(kind):
    keys = GROUP_PARAMETER_KEYS if kind in GROUPED_KINDS else PARAMETER_KEYS
    return (*keys, "study") if kind in SPIKE_KINDS | DIRECTIONAL_KINDS else keys


def read_manifest(db):
    cursor = db.execute("SELECT * FROM sweep_metadata")
    rows = cursor.fetchall()
    if len(rows) != 1:
        raise ValueError("Expected exactly one daily volatility generation")
    meta = dict(zip((column[0] for column in cursor.description), rows[0]))
    short = meta["methodology_version"] == SPIKE_SHORT_METHODOLOGY
    spike_directional = meta["methodology_version"] == SPIKE_DIRECTIONAL_METHODOLOGY
    spike = short or spike_directional or meta["methodology_version"] == SPIKE_METHODOLOGY
    directional = spike_directional or meta["methodology_version"] == DIRECTIONAL_METHODOLOGY
    if (meta["storage_schema_version"] != 2 or meta["methodology_version"] not in METHODS.values()
            or meta["algorithm_rule"] != (SPIKE_DIRECTIONAL_ALGORITHM if spike_directional else DIRECTIONAL_ALGORITHM if directional else
                                          SPIKE_SHORT_ALGORITHM if short else SPIKE_ALGORITHM if spike else ALGORITHM)
            or meta["source_timeframe"] != "1d UTC completed candles"
            or meta["completion_status"] not in {"complete", "complete_with_skips"}
            or meta["symbols_failed"] != 0):
        raise ValueError("Unsupported or incomplete daily volatility generation")
    for key in ("generated_at_utc", "candle_cutoff_utc"):
        if not isinstance(meta[key], datetime) or meta[key].utcoffset() is None:
            raise ValueError("Daily volatility generation lacks UTC provenance")
        meta[key] = meta[key].astimezone(timezone.utc).isoformat()
    for source, target, expected in (("parameter_grid_json", "parameter_grid", dict),
                                     ("universe_json", "universe", dict),
                                     ("requested_symbols_json", "requested_symbols", list)):
        meta[target] = json.loads(meta.pop(source))
        if not isinstance(meta[target], expected):
            raise ValueError(f"Invalid daily volatility {target}")
    grouped = meta["parameter_grid"].get("grouping_scope") == "all_markets"
    has_groups = bool(db.execute("SELECT count(*) FROM information_schema.tables WHERE table_name='market_groups'").fetchone()[0])
    if grouped != has_groups:
        raise ValueError("Unsupported or inconsistent daily volatility grouping")
    parameter_count = (db.execute("SELECT count(*) FROM market_groups").fetchone()[0]
                       if grouped else meta["parameter_result_count"])
    kind = ("volatility_spike_directional" if spike_directional else "low_volatility_directional" if directional else "volatility_spike_short" if short else
            "volatility_spike" if spike else "low_volatility") + ("_all_markets" if grouped else "")
    return {**meta, "schema_version": 2, "app_id": kind, "return_mode": "simple",
            "source_cutoff_utc": meta["candle_cutoff_utc"], "status": meta["completion_status"],
            "parameter_count": parameter_count, "trade_count": meta["parameter_trade_count"]}


def validate(db):
    manifest = read_manifest(db)
    from core.volatility_study import LowVolatilityArtifact

    # Reuse the shared SQL publication checks with a read-only state object.
    # Constructing its writer would delete/recreate the source artifact.
    state = SimpleNamespace(connection=db,
        thresholds=manifest["parameter_grid"]["percentile_threshold_pct_evaluated"],
        horizons=manifest["parameter_grid"]["forward_horizon_days"],
        **{field: manifest[column] for field, column in (
            ("expected_results", "parameter_result_count"), ("expected_trades", "parameter_trade_count"),
            ("expected_candles", "daily_candle_count"), ("expected_coverage", "symbol_coverage_count"),
            ("expected_ranked", "ranked_day_count"), ("expected_forward", "ranked_forward_count"),
            ("expected_decisions", "selection_decision_count"))})
    LowVolatilityArtifact._validate(state)
    short = manifest["app_id"] in SHORT_KINDS
    directional = manifest["app_id"] in DIRECTIONAL_KINDS
    strategy = ("historic_volatility_spike_directional_forward_returns" if manifest["app_id"] in SPIKE_DIRECTIONAL_KINDS else
                "historic_low_volatility_directional_forward_returns" if directional else
                "historic_volatility_spike_short_forward_returns" if short else
                "historic_volatility_spike_forward_returns" if manifest["app_id"] in SPIKE_KINDS
                else "historic_low_volatility_forward_returns")
    invalid = db.execute(f"""WITH observed AS (
        SELECT {parameter_id_sql()} AS parameter_id,count(mae_pct) AS mae_count,
               avg(mae_pct) AS mean_mae_pct,min(mae_pct) AS worst_mae_pct
        FROM parameter_trades WHERE status='closed' GROUP BY parameter_id
    ), results AS (SELECT *,{parameter_id_sql()} AS parameter_id FROM parameter_results)
    SELECT count(*) FROM results r LEFT JOIN observed t USING(parameter_id)
    WHERE r.mae_count IS DISTINCT FROM coalesce(t.mae_count,0)
       OR (r.mean_mae_pct IS NULL)!=(t.mean_mae_pct IS NULL)
       OR (r.worst_mae_pct IS NULL)!=(t.worst_mae_pct IS NULL)
       OR abs(r.mean_mae_pct-t.mean_mae_pct)>1e-8 OR abs(r.worst_mae_pct-t.worst_mae_pct)>1e-8
    """).fetchone()[0]
    if invalid or db.execute("""SELECT count(*) FROM parameter_trades
        WHERE strategy_id IS DISTINCT FROM ?
           OR (NOT ? AND position_side IS DISTINCT FROM ?)
           OR (mae_pct IS NOT NULL AND (status!='closed' OR NOT isfinite(mae_pct) OR mae_pct>0
               OR (position_side='long' AND mae_pct< -100)))
        """, [strategy, directional, "short" if short else "long"]).fetchone()[0]:
        raise ValueError("Daily volatility trade strategy, direction or MAE disagrees with its evidence")


def metrics_query(*, grouped=False, spike=False, short=False, directional=False):
    study_column = (",'volatility_spike_directional' AS study" if directional and spike else
                    ",'low_volatility_directional' AS study" if directional else
                    ",'volatility_spike_short' AS study" if short else ",'volatility_spike' AS study" if spike else "")
    if grouped:
        return f"""SELECT group_id AS parameter_id,'ALL_MARKETS' AS symbol{study_column},
            volatility_window_days,minimum_prior_history_windows,percentile_threshold_pct,forward_horizon_days,
            'all_markets' AS grouping_scope,minimum_closed_trades AS minimum_group_closed_trades,
            candidate_count AS signals,selected_count AS filled_count,selected_count AS accepted_signals,
            suppressed_count AS blocked_signals,completed_count AS closed_trades,immature_count AS pending_trades,
            missing_exit_candle_count AS missing_exit_trades,mean_return_pct,median_return_pct,win_rate_pct,
            stddev_return_pct,worst_return_pct,best_return_pct,mae_count,mean_mae_pct,worst_mae_pct,
            baseline_sample_count,baseline_mean_return_pct,mean_excess_return_percentage_points,
            100.0*selected_count/nullif(candidate_count,0) AS fill_rate_pct,
            100.0*completed_count/nullif(selected_count,0) AS completion_rate_pct,
            eligible,minimum_closed_trades,markets_in_scope,markets_evaluated,markets_skipped,
            markets_failed,markets_with_trades,markets_with_closed_trades FROM market_group_results"""
    return f"""SELECT {parameter_id_sql()} AS parameter_id,{','.join(PARAMETER_KEYS)}{study_column},
        candidate_count AS signals,selected_count AS filled_count,selected_count AS accepted_signals,
        suppressed_count AS blocked_signals,completed_count AS closed_trades,immature_count AS pending_trades,
        missing_exit_candle_count AS missing_exit_trades,mean_return_pct,median_return_pct,win_rate_pct,
        stddev_return_pct,worst_return_pct,best_return_pct,mae_count,mean_mae_pct,worst_mae_pct,
        baseline_sample_count,baseline_mean_return_pct,mean_excess_return_percentage_points,
        100.0*selected_count/nullif(candidate_count,0) AS fill_rate_pct,
        100.0*completed_count/nullif(selected_count,0) AS completion_rate_pct
        FROM parameter_results"""
