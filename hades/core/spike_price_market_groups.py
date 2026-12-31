"""All-market Spike Price strategy results from unfiltered symbol evidence."""

import json
import math

KEYS = ("window_days", "target_return_pct", "forward_days")
KEY_SQL = ", ".join(KEYS)
SYMBOL_KEY_SQL = "symbol, " + KEY_SQL
ID_SQL = "sha256(to_json(struct_pack(" + ",".join(f"{key} := {key}" for key in KEYS) + ")))"
COUNT_COLUMNS = ("qualifying_windows", "unique_target_hit_dates", "selected_non_overlapping_events",
                 "selected_completed_events", "mae_count")
RESULT_COLUMNS = ("symbol", *KEYS, *COUNT_COLUMNS, "mean_return_pct", "median_return_pct", "worst_return_pct",
                  "mean_mae_pct", "worst_mae_pct")
SAMPLE_COLUMNS = ("symbol", *KEYS, "status", "gross_return_pct", "mae_pct")
FILTER_SQL = "mean_return_pct>=? AND median_return_pct>=? AND worst_return_pct>=? AND selected_completed_events>0"


def filter_values(payload):
    return [payload["filter"][key] for key in ("minimum_mean_return_pct", "minimum_median_return_pct", "minimum_worst_return_pct")]


def create_views(db):
    db.execute(f"""CREATE VIEW market_groups AS
        WITH grid AS (SELECT w::BIGINT AS window_days,p::DOUBLE AS target_return_pct,h::BIGINT AS forward_days
            FROM sweep_metadata,unnest(json_extract(parameter_grid_json,'$.window_days')::BIGINT[]) windows(w),
            unnest(json_extract(parameter_grid_json,'$.target_return_pct')::DOUBLE[]) targets(p),
            unnest(json_extract(parameter_grid_json,'$.forward_horizons_days')::BIGINT[]) horizons(h))
        SELECT {ID_SQL} AS group_id,* FROM grid""")
    db.execute(f"""CREATE VIEW market_group_trades AS
        SELECT g.group_id,t.* FROM parameter_trades t JOIN market_groups g USING({KEY_SQL})""")
    counts = ",".join(f"coalesce(sum(r.{col}),0)::BIGINT AS {col}" for col in COUNT_COLUMNS)
    db.execute(f"""CREATE VIEW market_group_results AS
        WITH coverage AS (
            SELECT g.group_id,count(r.symbol) AS markets_evaluated,
                count(*) FILTER(WHERE r.selected_non_overlapping_events>0) AS markets_with_trades,
                count(*) FILTER(WHERE r.selected_completed_events>0) AS markets_with_closed_trades,{counts}
            FROM market_groups g LEFT JOIN parameter_results r USING({KEY_SQL}) GROUP BY g.group_id
        ), observed AS (
            SELECT group_id,count(*) FILTER(WHERE status='open') AS unresolved_trades,
                avg(gross_return_pct) FILTER(WHERE status='closed') AS mean_return_pct,
                median(gross_return_pct) FILTER(WHERE status='closed') AS median_return_pct,
                min(gross_return_pct) FILTER(WHERE status='closed') AS worst_return_pct,
                max(gross_return_pct) FILTER(WHERE status='closed') AS best_return_pct,
                stddev_samp(gross_return_pct) FILTER(WHERE status='closed') AS stddev_return_pct,
                100.0*count(*) FILTER(WHERE status='closed' AND gross_return_pct>0)/
                    nullif(count(*) FILTER(WHERE status='closed'),0) AS win_rate_pct,
                avg(mae_pct) FILTER(WHERE status='closed') AS mean_mae_pct,
                min(mae_pct) FILTER(WHERE status='closed') AS worst_mae_pct
            FROM market_group_trades GROUP BY group_id
        ), pooled AS (SELECT g.*,c.* EXCLUDE(group_id),o.* EXCLUDE(group_id,unresolved_trades),
            coalesce(o.unresolved_trades,0) AS unresolved_trades,
            s.symbols_discovered AS markets_in_scope,s.symbols_discovered-c.markets_evaluated AS markets_skipped,
            0::BIGINT AS markets_failed, s.minimum_mean_return_pct,s.minimum_median_return_pct,s.minimum_worst_return_pct
            FROM market_groups g JOIN coverage c USING(group_id) LEFT JOIN observed o USING(group_id) CROSS JOIN sweep_metadata s)
        SELECT *,coalesce(selected_completed_events>0 AND mean_return_pct>=minimum_mean_return_pct
            AND median_return_pct>=minimum_median_return_pct AND worst_return_pct>=minimum_worst_return_pct,false) AS eligible
        FROM pooled""")
    # Keep the older dashboard's original symbol-filtered evidence interface.
    # The Lab never uses this view for pooled metrics or trade evidence.
    db.execute(f"""CREATE VIEW qualifying_trades AS SELECT t.* FROM parameter_trades t
        JOIN parameter_results r USING({SYMBOL_KEY_SQL}) CROSS JOIN sweep_metadata s
        WHERE r.mean_return_pct>=s.minimum_mean_return_pct AND r.median_return_pct>=s.minimum_median_return_pct
          AND r.worst_return_pct>=s.minimum_worst_return_pct AND r.selected_completed_events>0""")


def validate(db):
    grid_json, symbols, rows, trades = db.execute("SELECT parameter_grid_json,symbols_discovered,parameter_result_count,parameter_trade_count FROM sweep_metadata").fetchone()
    grid = json.loads(grid_json)
    expected = math.prod(len(grid[key]) for key in ("window_days", "target_return_pct", "forward_horizons_days"))
    count, unique, invalid = db.execute(f"""SELECT count(*),count(DISTINCT group_id),count(*) FILTER(
        WHERE group_id IS DISTINCT FROM {ID_SQL} OR markets_in_scope IS DISTINCT FROM ?
            OR markets_skipped<0 OR markets_evaluated+markets_skipped!=markets_in_scope
            OR selected_non_overlapping_events!=selected_completed_events+unresolved_trades
            OR selected_non_overlapping_events>unique_target_hit_dates
            OR eligible IS DISTINCT FROM coalesce(selected_completed_events>0 AND mean_return_pct>=minimum_mean_return_pct
                AND median_return_pct>=minimum_median_return_pct AND worst_return_pct>=minimum_worst_return_pct,false))
        FROM market_group_results""", [symbols]).fetchone()
    if grid.get("grouping_scope") != "all_markets" or count != expected or unique != expected or invalid:
        raise ValueError("Spike Price market group grid does not reconcile")
    if db.execute("SELECT count(*),count(DISTINCT (symbol,window_days,target_return_pct,forward_days)) FROM parameter_results").fetchone() != (rows,rows):
        raise ValueError("Spike Price symbol evidence does not reconcile")
    if db.execute("SELECT coalesce(sum(markets_evaluated),0) FROM market_group_results").fetchone()[0] != rows:
        raise ValueError("Spike Price grouped evaluation coverage does not reconcile")
    sums = ",".join(f"coalesce(sum({col}),0)" for col in COUNT_COLUMNS)
    pooled, native = db.execute(f"SELECT {sums} FROM market_group_results UNION ALL SELECT {sums} FROM parameter_results").fetchall()
    if pooled != native or db.execute("SELECT count(*),count(*) FILTER(WHERE status='closed') FROM market_group_trades").fetchone() != (trades,pooled[3]):
        raise ValueError("Spike Price grouped trade counts do not reconcile")
    if pooled[2] != trades:
        raise ValueError("Spike Price selected event count does not reconcile")
