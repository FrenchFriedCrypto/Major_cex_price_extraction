"""Pool daily percentile-study parameters without changing symbol-level evidence."""

import json


KEYS = ("volatility_window_days", "minimum_prior_history_windows",
        "percentile_threshold_pct", "forward_horizon_days")
KEY_SQL = ", ".join(KEYS)
ID_SQL = "sha256(to_json(struct_pack(" + ",".join(f"{k} := {k}" for k in KEYS) + ")))"


def create_views(db):
    # Derive the complete grid from the run configuration, including groups
    # with no trades or no available markets. IDs never include the symbol.
    db.execute(f"""CREATE VIEW market_groups AS
        WITH grid AS (
            SELECT DISTINCT w::BIGINT AS volatility_window_days,
                   json_extract_string(parameter_grid_json, '$.minimum_prior_history_windows')::BIGINT
                       AS minimum_prior_history_windows,
                   p::DOUBLE AS percentile_threshold_pct, h::BIGINT AS forward_horizon_days
            FROM sweep_metadata,
                 unnest(json_extract(parameter_grid_json, '$.volatility_window_days_evaluated')::BIGINT[]) AS windows(w),
                 unnest(json_extract(parameter_grid_json, '$.percentile_threshold_pct_evaluated')::DOUBLE[]) AS thresholds(p),
                 unnest(json_extract(parameter_grid_json, '$.forward_horizon_days')::BIGINT[]) AS horizons(h)
        )
        SELECT {ID_SQL} AS group_id, * FROM grid
    """)
    db.execute(f"""CREATE VIEW market_group_members AS
        SELECT g.*, s.symbol,
               CASE WHEN r.symbol IS NOT NULL THEN 'evaluated'
                    WHEN EXISTS (SELECT 1 FROM failed_evaluations f WHERE f.symbol=s.symbol
                         AND (f.volatility_window_days IS NULL OR f.volatility_window_days=g.volatility_window_days)
                         AND (f.percentile_threshold_pct IS NULL OR f.percentile_threshold_pct=g.percentile_threshold_pct))
                    THEN 'failed' ELSE 'skipped' END AS evaluation_status
        FROM market_groups g
        CROSS JOIN (SELECT unnest(requested_symbols_json::JSON::VARCHAR[]) AS symbol FROM sweep_metadata) s
        LEFT JOIN parameter_results r USING(symbol, {KEY_SQL})
    """)
    db.execute(f"""CREATE VIEW market_group_trades AS
        SELECT g.group_id, t.* FROM parameter_trades t JOIN market_groups g USING({KEY_SQL})
    """)
    # Count all market evidence; compute distribution metrics on the actual
    # closed trades rather than averaging symbol statistics.
    db.execute(f"""CREATE VIEW market_group_results AS
        WITH markets AS (
            SELECT m.group_id, count(*) AS markets_in_scope,
                   count(r.symbol) AS markets_evaluated,
                   count(*) FILTER (WHERE m.evaluation_status='skipped') AS markets_skipped,
                   count(*) FILTER (WHERE m.evaluation_status='failed') AS markets_failed,
                   count(*) FILTER (WHERE r.selected_count>0) AS markets_with_trades,
                   count(*) FILTER (WHERE r.completed_count>0) AS markets_with_closed_trades,
                   min(r.history_start) AS history_start, max(r.history_end) AS history_end,
                   coalesce(sum(r.history_observations),0)::BIGINT AS history_observations,
                   coalesce(sum(r.ranked_days),0)::BIGINT AS ranked_days,
                   coalesce(sum(r.candidate_count),0)::BIGINT AS candidate_count,
                   coalesce(sum(r.suppressed_count),0)::BIGINT AS suppressed_count,
                   coalesce(sum(r.selected_count),0)::BIGINT AS selected_count,
                   coalesce(sum(r.unavailable_count),0)::BIGINT AS unavailable_count,
                   coalesce(sum(r.immature_count),0)::BIGINT AS immature_count,
                   coalesce(sum(r.missing_exit_candle_count),0)::BIGINT AS missing_exit_candle_count,
                   coalesce(sum(r.baseline_sample_count),0)::BIGINT AS baseline_sample_count,
                   sum(r.baseline_mean_return_pct*r.baseline_sample_count) /
                       nullif(sum(r.baseline_sample_count),0) AS baseline_mean_return_pct
            FROM market_group_members m LEFT JOIN parameter_results r USING(symbol, {KEY_SQL})
            GROUP BY m.group_id
        ), closed AS (
            SELECT group_id, count(*) AS completed_count,
                   avg(gross_return_pct) AS mean_return_pct,
                   median(gross_return_pct) AS median_return_pct,
                   min(gross_return_pct) AS worst_return_pct,
                   max(gross_return_pct) AS best_return_pct,
                   stddev_samp(gross_return_pct) AS stddev_return_pct,
                   100.0 * count(*) FILTER (WHERE gross_return_pct>0)/count(*) AS win_rate_pct,
                   avg(excess_return_percentage_points) AS mean_excess_return_percentage_points,
                   count(mae_pct) AS mae_count, avg(mae_pct) AS mean_mae_pct,
                   min(mae_pct) AS worst_mae_pct
            FROM market_group_trades WHERE status='closed' GROUP BY group_id
        ), pooled AS (
            SELECT g.*, m.* EXCLUDE(group_id),
                   coalesce(c.completed_count,0) AS completed_count,
                   c.* EXCLUDE(group_id, completed_count, mae_count),
                   coalesce(c.mae_count,0) AS mae_count,
                   json_extract_string(s.parameter_grid_json, '$.minimum_group_closed_trades')::BIGINT
                       AS minimum_closed_trades
            FROM market_groups g JOIN markets m USING(group_id)
            LEFT JOIN closed c USING(group_id) CROSS JOIN sweep_metadata s
        )
        SELECT *, markets_evaluated>0 AND completed_count>=minimum_closed_trades AS eligible,
               CASE WHEN markets_evaluated=0 THEN 'unavailable'
                    WHEN completed_count<minimum_closed_trades THEN 'insufficient_closed_trades'
                    ELSE 'completed' END AS evaluation_status,
               CASE WHEN markets_failed>0 THEN 'partial'
                    WHEN markets_skipped>0 THEN 'completed_with_skips'
                    ELSE 'completed' END AS coverage_status
        FROM pooled
    """)


def validate(db):
    grid_json, symbols_json = db.execute(
        "SELECT parameter_grid_json,requested_symbols_json FROM sweep_metadata"
    ).fetchone()
    grid, symbols = json.loads(grid_json), json.loads(symbols_json)
    minimum = grid.get("minimum_group_closed_trades")
    if (grid.get("grouping_scope") != "all_markets" or grid.get("minimum_closed_trades") != 0
            or type(minimum) is not int or minimum < 0):
        raise ValueError("invalid low-volatility all-market grouping policy")
    expected = (len(grid["volatility_window_days_evaluated"])
                * len(grid["percentile_threshold_pct_evaluated"])
                * len(grid["forward_horizon_days"]))
    groups, distinct_ids, invalid = db.execute(f"""SELECT count(*),count(DISTINCT group_id),
        count(*) FILTER (WHERE group_id IS DISTINCT FROM {ID_SQL}
            OR markets_in_scope IS DISTINCT FROM ?
            OR markets_evaluated+markets_skipped+markets_failed != markets_in_scope
            OR minimum_closed_trades IS DISTINCT FROM ?
            OR eligible IS DISTINCT FROM (markets_evaluated>0 AND completed_count>=?)
            OR selected_count != completed_count+unavailable_count
            OR candidate_count != selected_count+suppressed_count)
        FROM market_group_results""", [len(symbols), minimum, minimum]).fetchone()
    if groups != expected or distinct_ids != expected or invalid:
        raise ValueError("low-volatility market group grid does not reconcile")
    member_count, evaluated_count = db.execute("""SELECT count(*),
        count(*) FILTER (WHERE evaluation_status='evaluated') FROM market_group_members""").fetchone()
    symbol_results = db.execute("SELECT count(*) FROM parameter_results").fetchone()[0]
    if member_count != expected * len(symbols) or evaluated_count != symbol_results:
        raise ValueError("low-volatility market group membership does not reconcile")
    count_fields = ("candidate_count", "selected_count", "suppressed_count", "completed_count",
                    "unavailable_count", "immature_count", "missing_exit_candle_count",
                    "baseline_sample_count", "mae_count")
    count_sql = ",".join(f"coalesce(sum({column}),0)" for column in count_fields)
    totals = db.execute(f"""SELECT {count_sql} FROM market_group_results
        UNION ALL SELECT {count_sql} FROM parameter_results""").fetchall()
    for column, pooled, native in zip(count_fields, *totals):
        if pooled != native:
            raise ValueError(f"low-volatility market group {column} does not reconcile")
    total, distinct_ids, bad_ids = db.execute(f"""SELECT count(*), count(DISTINCT parameter_trade_id),
        count(*) FILTER (WHERE group_id IS DISTINCT FROM {ID_SQL}) FROM market_group_trades""").fetchone()
    if total != distinct_ids or bad_ids or total != db.execute("SELECT count(*) FROM parameter_trades").fetchone()[0]:
        raise ValueError("low-volatility market group trades do not reconcile")
