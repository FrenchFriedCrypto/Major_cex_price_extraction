"""Native price-spike and BTC ATR study adapters; producer databases stay read-only."""

from datetime import datetime, timezone
import importlib
import json
from pathlib import Path


METHODS = {
    "price_spike": "spikescope.daily-first-close-hit.v1",
    "price_spike_all_markets": "spikescope.daily-first-close-hit.v1",
    "price_spike_short": "spike-price.daily-first-close-hit.short.v1",
    "price_spike_short_all_markets": "spike-price.daily-first-close-hit.short.v1",
    "btc_atr_alt": "btc-atr-alt.raw-atr-rank-independent-horizons.v1",
    "btc_atr_alt_bottom": "btc-atr-alt.raw-atr-bottom-rank-independent-horizons.v1",
    "btc_atr_alt_short": "btc-atr-alt.raw-atr-rank-independent-horizons.short.v1",
    "btc_atr_alt_bottom_short": "btc-atr-alt.raw-atr-bottom-rank-independent-horizons.short.v1",
}
PRICE_KEYS = ("symbol", "window_days", "target_return_pct", "forward_days")
PRICE_GROUP_KEYS = (*PRICE_KEYS[1:], "grouping_scope")
PRICE_SHORT_KINDS = {"price_spike_short", "price_spike_short_all_markets"}
PRICE_GROUPED_KINDS = {"price_spike_all_markets", "price_spike_short_all_markets"}
PRICE_KINDS = {"price_spike", "price_spike_all_markets", *PRICE_SHORT_KINDS}
PRICE_GROUP_METRICS = ("eligible", "minimum_mean_return_pct", "minimum_median_return_pct", "minimum_worst_return_pct",
                       "markets_in_scope", "markets_evaluated", "markets_skipped", "markets_failed", "markets_with_trades",
                       "markets_with_closed_trades", "unresolved_trades", "qualifying_windows")
ATR_BOTTOM_KINDS = {"btc_atr_alt_bottom", "btc_atr_alt_bottom_short"}
ATR_SHORT_KINDS = {"btc_atr_alt_short", "btc_atr_alt_bottom_short"}
ATR_KINDS = {"btc_atr_alt", *ATR_BOTTOM_KINDS, *ATR_SHORT_KINDS}
ATR_KEYS = (
    "symbol",
    "benchmark_symbol",
    "atr_period",
    "top_count",
    "lookback_bars",
    "horizon_bars",
)
ATR_METRICS = (
    "ranked_day_count",
    "candidate_count",
    "selected_event_count",
    "event_freq",
    "alt_close_count",
    "base_freq",
    "paired",
    "near_zero_excluded",
    "btc_base_freq",
    "btc_paired",
    "btc_near_zero_excluded",
    "btc_entry_atr_pct",
    "btc_future_atr_pct",
    "alt_entry_atr_pct",
    "alt_future_atr_pct",
    "median_change_pct",
    "aggregate_change_pct",
    "coverage_pct",
    "btc_coverage_pct",
    "alt_close",
    "btc_close",
)


def parameter_keys(kind):
    keys = PRICE_GROUP_KEYS if kind in PRICE_GROUPED_KINDS else PRICE_KEYS if kind in PRICE_KINDS else ATR_KEYS
    if kind in ATR_BOTTOM_KINDS:
        keys = tuple("bottom_count" if key == "top_count" else key for key in keys)
    return (*keys, "position_side") if kind in PRICE_SHORT_KINDS | ATR_SHORT_KINDS else keys


def parameter_id_sql():
    return (
        "sha256(to_json(struct_pack("
        + ",".join(f"{key} := {key}" for key in PRICE_KEYS)
        + ")))"
    )


def read_manifest(db):
    cursor = db.execute("SELECT * FROM sweep_metadata")
    rows = cursor.fetchall()
    if len(rows) != 1:
        raise ValueError("Expected exactly one completed study generation")
    meta = dict(zip((c[0] for c in cursor.description), rows[0]))
    kind = next(
        (
            k
            for k, method in METHODS.items()
            if method == meta.get("methodology_version")
        ),
        None,
    )
    if kind is None:
        raise ValueError("Unsupported price-spike or BTC ATR methodology")
    generated = meta["generated_at_utc"]
    if isinstance(generated, str):
        generated = datetime.fromisoformat(generated)
    if not isinstance(generated, datetime) or generated.utcoffset() is None:
        raise ValueError("Study generation lacks UTC provenance")
    meta["generated_at_utc"] = generated.astimezone(timezone.utc).isoformat()
    if kind in PRICE_KINDS:
        short = kind in PRICE_SHORT_KINDS
        if meta["storage_schema_version"] not in {1, 2} or meta["source_timeframe"] != "1d":
            raise ValueError("Unsupported price-spike schema")
        meta["parameter_grid"] = json.loads(meta.pop("parameter_grid_json"))
        grouped = meta["storage_schema_version"] == 2
        group_views = db.execute("""SELECT count(*) FROM information_schema.tables WHERE table_name IN
            ('market_groups','market_group_results','market_group_trades')""").fetchone()[0]
        if (grouped != (meta["parameter_grid"].get("grouping_scope") == "all_markets") or group_views != (3 if grouped else 0)):
            raise ValueError("Inconsistent price-spike market grouping")
        if grouped:
            kind = "price_spike_short_all_markets" if short else "price_spike_all_markets"
            count = db.execute("SELECT count(*) FROM market_groups").fetchone()[0]
            trades = meta["parameter_trade_count"]
        else:
            count = meta["qualifying_parameter_result_count"]
            trades = meta["qualifying_trade_count"]
        meta["completion_status"] = (
            "complete_with_skips" if meta["symbols_skipped"] else "complete"
        )
        meta["provenance"] = {
            k: meta[k]
            for k in (
                "source",
                "universe_mode",
                "symbols_processed",
                "symbols_skipped",
                "minimum_mean_return_pct",
                "minimum_median_return_pct",
                "minimum_worst_return_pct",
            )
        }
        if short:
            meta["position_side"] = "short"
            meta["provenance"]["position_side"] = "short"
    else:
        if (
            meta["storage_schema_version"] not in {2, 3, 4}
            or meta["app_id"] != "btc-atr-alt"
            or meta["completion_status"] not in {"complete", "complete_with_skips"}
            or meta["failed_parameter_count"]
        ):
            raise ValueError(
                "BTC ATR imports require a completed schema-2/3/4 trade artifact"
            )
        meta["parameter_grid"] = json.loads(meta.pop("evaluated_grid_json"))
        meta["requested_grid"] = json.loads(meta.pop("requested_grid_json"))
        if not isinstance(meta["parameter_grid"], dict) or not isinstance(meta["requested_grid"], dict):
            raise ValueError("BTC ATR requested and evaluated grids must be objects")
        if kind in ATR_BOTTOM_KINDS:
            for grid in (meta["parameter_grid"], meta["requested_grid"]):
                grid["bottom_counts"] = grid.pop("top_counts")
        meta["table_counts"] = json.loads(meta.pop("table_counts_json"))
        if not isinstance(meta["table_counts"], dict):
            raise ValueError("BTC ATR table counts must be an object")
        count, trades = (
            meta["parameter_count"],
            meta["table_counts"]["parameter_trades"],
        )
        meta["candle_cutoff_date"] = meta["candle_cutoff_date"].isoformat()
        meta["replay_anchor"] = meta["replay_anchor"].isoformat()
        meta["source_timeframe"] = meta["timeframe"]
        meta["provenance"] = {
            k: meta[k]
            for k in (
                "candle_path",
                "batches_db_path",
                "candle_cutoff_date",
                "replay_anchor",
                "universe_id",
                "input_fingerprint_sha256",
                "symbol_count",
            )
        }
        if kind in ATR_SHORT_KINDS:
            meta["position_side"] = "short"
            meta["provenance"]["position_side"] = "short"
        if meta["storage_schema_version"] >= 4:
            meta["provenance"].update({key: meta[key] for key in
                ("minimum_closed_trades", "generated_parameter_count", "discarded_parameter_count")})
    return {
        **meta,
        "app_id": kind,
        "schema_version": meta["storage_schema_version"],
        "return_mode": "simple",
        "status": meta["completion_status"],
        "parameter_count": count,
        "trade_count": trades,
    }


def trade_query(kind):
    if kind in ATR_KINDS:
        return """SELECT *,gross_return_pct AS strategy_return_pct,source_event_id AS signal_id,
            entry_date AS entry_start_date FROM parameter_trades"""
    grouped = kind in PRICE_GROUPED_KINDS
    identity = "group_id" if grouped else parameter_id_sql()
    table = "market_group_trades" if grouped else "qualifying_trades"
    return f"""SELECT *,{identity} AS parameter_id,gross_return_pct AS strategy_return_pct,
        source_event_id AS signal_id,entry_date AS entry_start_date,
        CASE WHEN status='closed' THEN 'closed' ELSE 'unresolved' END AS outcome_status FROM {table}"""


def metrics_query(kind):
    if kind in ATR_KINDS:
        count_column = ",p.top_count AS bottom_count" if kind in ATR_BOTTOM_KINDS else ""
        side_column = ",'short' AS position_side" if kind in ATR_SHORT_KINDS else ""
        return f"""WITH outcomes AS (SELECT parameter_id,
            count(*) FILTER(WHERE outcome_status='pending_horizon') AS pending_trades,
            count(*) FILTER(WHERE outcome_status='missing_exit_candle') AS missing_exit_trades
            FROM parameter_trades GROUP BY parameter_id)
        SELECT p.*{count_column}{side_column},'ALL_MARKETS' AS symbol,candidate_count AS signals,selected_event_count AS accepted_signals,
            candidate_count-selected_event_count AS blocked_signals,trade_count AS filled_count,closed_count AS closed_trades,
            return_stddev_pct AS stddev_return_pct,coalesce(o.pending_trades,0) AS pending_trades,
            coalesce(o.missing_exit_trades,0) AS missing_exit_trades,
            100.0*closed_count/nullif(trade_count,0) AS completion_rate_pct
        FROM parameter_results p LEFT JOIN outcomes o USING(parameter_id)"""
    side_column = ",'short' AS position_side" if kind in PRICE_SHORT_KINDS else ""
    if kind in PRICE_GROUPED_KINDS:
        return f"""SELECT group_id AS parameter_id,'ALL_MARKETS' AS symbol{side_column},window_days,target_return_pct,forward_days,
            'all_markets' AS grouping_scope,unique_target_hit_dates AS signals,selected_non_overlapping_events AS accepted_signals,
            unique_target_hit_dates-selected_non_overlapping_events AS blocked_signals,
            selected_non_overlapping_events AS filled_count,selected_completed_events AS closed_trades,unresolved_trades,
            mean_return_pct,median_return_pct,stddev_return_pct,win_rate_pct,worst_return_pct,best_return_pct,
            mae_count,mean_mae_pct,worst_mae_pct,100.0*selected_non_overlapping_events/nullif(unique_target_hit_dates,0) AS fill_rate_pct,
            100.0*selected_completed_events/nullif(selected_non_overlapping_events,0) AS completion_rate_pct,
            qualifying_windows,eligible,minimum_mean_return_pct,minimum_median_return_pct,minimum_worst_return_pct,
            markets_in_scope,markets_evaluated,markets_skipped,markets_failed,markets_with_trades,markets_with_closed_trades
            FROM market_group_results"""
    return f"""SELECT {parameter_id_sql()} AS parameter_id,{",".join(PRICE_KEYS)}{side_column},
        max(unique_target_hit_dates) AS signals,max(selected_non_overlapping_events) AS accepted_signals,
        max(unique_target_hit_dates)-max(selected_non_overlapping_events) AS blocked_signals,
        count(*) AS filled_count,count(*) FILTER(WHERE status='closed') AS closed_trades,
        count(*) FILTER(WHERE status='open') AS unresolved_trades,
        avg(gross_return_pct) FILTER(WHERE status='closed') AS mean_return_pct,
        median(gross_return_pct) FILTER(WHERE status='closed') AS median_return_pct,
        stddev_samp(gross_return_pct) FILTER(WHERE status='closed') AS stddev_return_pct,
        100.0*count(*) FILTER(WHERE status='closed' AND gross_return_pct>0)/nullif(count(*) FILTER(WHERE status='closed'),0) AS win_rate_pct,
        min(gross_return_pct) AS worst_return_pct,max(gross_return_pct) AS best_return_pct,
        count(mae_pct) AS mae_count,avg(mae_pct) AS mean_mae_pct,min(mae_pct) AS worst_mae_pct,
        100.0*count(*)/nullif(max(unique_target_hit_dates),0) AS fill_rate_pct,
        100.0*count(*) FILTER(WHERE status='closed')/nullif(count(*),0) AS completion_rate_pct,
        max(qualifying_windows) AS qualifying_windows
        FROM qualifying_trades GROUP BY ALL"""


def validate(db, kind):
    if kind in ATR_KINDS:
        # Match the producer's default connection settings and reuse its complete
        # identity, dated-membership, observation, ATR and trade reconciliation.
        path = db.execute("PRAGMA database_list").fetchone()[2]
        importlib.import_module("06_btc_alt_atr").validate_artifact(Path(path))
        return
    meta = read_manifest(db)
    grouped = kind in PRICE_GROUPED_KINDS
    short = kind in PRICE_SHORT_KINDS
    side, entry_side, exit_side = ("short", "sell", "buy") if short else ("long", "buy", "sell")
    strategy = "rolling_doubling_initial_hit_short_forward_returns" if short else "rolling_doubling_initial_hit_forward_returns"
    trade_table = "parameter_trades" if grouped else "qualifying_trades"
    grid = meta["parameter_grid"]
    for key in ("window_days", "target_return_pct", "forward_horizons_days"):
        if not isinstance(grid.get(key), list) or not grid[key]:
            raise ValueError("Invalid price-spike grid")

    def reject(query, message, args=None):
        if db.execute(query, args or []).fetchone()[0]:
            raise ValueError("Price-spike " + message)

    if (
        db.execute(f"SELECT count(*) FROM {trade_table}").fetchone()[0]
        != meta["trade_count"]
    ):
        raise ValueError("Price-spike trade count disagrees with metadata")
    reject(
        f"SELECT count(*) FROM (SELECT parameter_trade_id FROM {trade_table} GROUP BY ALL HAVING count(*)!=1)",
        "contains duplicate trades",
    )
    reject(
        f"""SELECT count(*) FROM {trade_table} WHERE parameter_trade_id IS NULL OR symbol IS NULL OR symbol=''
        OR strategy_id IS DISTINCT FROM ? OR position_side IS DISTINCT FROM ? OR entry_side IS DISTINCT FROM ?
        OR status IS NULL OR status NOT IN ('open','closed') OR entry_date IS NULL
        OR entry_price IS NULL OR NOT isfinite(entry_price) OR entry_price<=0
        OR expected_exit_date IS DISTINCT FROM CAST(entry_date+forward_days*INTERVAL '1 day' AS DATE)
        OR research_horizon_days IS DISTINCT FROM forward_days OR target_hit_date IS DISTINCT FROM entry_date
        OR (status='closed' AND (exit_side IS DISTINCT FROM ? OR exit_date IS DISTINCT FROM expected_exit_date OR exit_price IS NULL
            OR NOT isfinite(exit_price) OR exit_price<=0 OR gross_return_pct IS NULL OR NOT isfinite(gross_return_pct)
            OR abs(gross_return_pct-?*100*(exit_price/entry_price-1))>1e-8))
        OR (status='open' AND (exit_side IS NOT NULL OR exit_date IS NOT NULL OR exit_price IS NOT NULL OR gross_return_pct IS NOT NULL OR mae_pct IS NOT NULL))
        OR (mae_pct IS NOT NULL AND (NOT isfinite(mae_pct) OR mae_pct>0 OR (position_side='long' AND mae_pct< -100)))
        OR NOT list_contains(?,window_days) OR NOT list_contains(?,target_return_pct) OR NOT list_contains(?,forward_days)
        """,
        "trade evidence is invalid",
        [strategy, side, entry_side, exit_side, -1 if short else 1,
         grid["window_days"], grid["target_return_pct"], grid["forward_horizons_days"]],
    )
    groups = db.execute(f"SELECT count(*) FROM ({metrics_query(kind)})").fetchone()[0]
    if groups != meta["parameter_count"]:
        raise ValueError("Price-spike parameter count disagrees with metadata")
    if grouped:
        from core import spike_price_market_groups

        spike_price_market_groups.validate(db)
        if meta["parameter_result_count"] != meta["symbol_parameter_permutations_evaluated"]*len(grid["forward_horizons_days"]):
            raise ValueError("Price-spike evaluated symbol rows disagree with metadata")
        if db.execute("SELECT count(*) FROM qualifying_trades").fetchone()[0] != meta["qualifying_trade_count"]:
            raise ValueError("Price-spike historical dashboard evidence count disagrees with metadata")
        if db.execute(f"SELECT count(*) FROM parameter_results WHERE {spike_price_market_groups.FILTER_SQL}",
                      [meta[k] for k in ("minimum_mean_return_pct", "minimum_median_return_pct", "minimum_worst_return_pct")]).fetchone()[0] != meta["qualifying_parameter_result_count"]:
            raise ValueError("Price-spike historical symbol qualification count disagrees with metadata")
        keys = ",".join(PRICE_KEYS)
        reject(f"""WITH observed AS (SELECT {keys},count(*) AS selected,count(*) FILTER(WHERE status='closed') AS completed,
            avg(gross_return_pct) FILTER(WHERE status='closed') AS mean,median(gross_return_pct) FILTER(WHERE status='closed') AS med,
            min(gross_return_pct) AS worst,count(mae_pct) AS measured,avg(mae_pct) AS mean_mae,min(mae_pct) AS worst_mae
            FROM parameter_trades GROUP BY ALL)
            SELECT count(*) FROM parameter_results r FULL JOIN observed o USING({keys})
            WHERE r.symbol IS NULL OR r.selected_non_overlapping_events IS DISTINCT FROM coalesce(o.selected,0)
                OR r.selected_completed_events IS DISTINCT FROM coalesce(o.completed,0) OR r.mae_count IS DISTINCT FROM coalesce(o.measured,0)
                OR (r.mean_return_pct IS NULL)!=(o.mean IS NULL) OR abs(r.mean_return_pct-o.mean)>1e-8
                OR (r.median_return_pct IS NULL)!=(o.med IS NULL) OR abs(r.median_return_pct-o.med)>1e-8
                OR (r.worst_return_pct IS NULL)!=(o.worst IS NULL) OR abs(r.worst_return_pct-o.worst)>1e-8
                OR (r.mean_mae_pct IS NULL)!=(o.mean_mae IS NULL) OR abs(r.mean_mae_pct-o.mean_mae)>1e-8
                OR (r.worst_mae_pct IS NULL)!=(o.worst_mae IS NULL) OR abs(r.worst_mae_pct-o.worst_mae)>1e-8""",
            "unfiltered symbol metrics disagree with their trade evidence")
        return
    reject(
        f"""SELECT count(*) FROM ({metrics_query(kind)}) WHERE mean_return_pct<? OR median_return_pct<?
        OR worst_return_pct<? OR closed_trades=0""",
        "results violate the published qualification filter",
        [
            meta[k]
            for k in (
                "minimum_mean_return_pct",
                "minimum_median_return_pct",
                "minimum_worst_return_pct",
            )
        ],
    )
    reject(
        f"""SELECT count(*) FROM (SELECT {",".join(PRICE_KEYS)} FROM qualifying_trades GROUP BY ALL
        HAVING min(mean_return_pct) IS DISTINCT FROM max(mean_return_pct)
        OR abs(max(mean_return_pct)-avg(gross_return_pct) FILTER(WHERE status='closed'))>1e-8
        OR min(selected_non_overlapping_events) IS DISTINCT FROM count(*)
        OR max(selected_non_overlapping_events) IS DISTINCT FROM count(*)
        OR min(selected_completed_events) IS DISTINCT FROM count(*) FILTER(WHERE status='closed')
        OR max(selected_completed_events) IS DISTINCT FROM count(*) FILTER(WHERE status='closed'))""",
        "summaries disagree with their trade evidence",
    )
