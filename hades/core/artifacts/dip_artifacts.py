"""Native Dip sweep adapter, independent of TWAP parameter semantics."""

from datetime import datetime, timezone
import importlib
import json

METHODOLOGY = "dip-sweep.completed-utc-day-first-touch.v2"
ANALYSIS_EXPERIMENTS = {
    "intraday-drop": ("intraday-dip", "Intraday Dip"),
    "intraday-drop-short": ("intraday-dip-short", "Intraday Dip · short"),
    "intraday-spike": ("intraday-spike-long", "Intraday Spike · long"),
    "intraday-spike-short": ("intraday-spike-short", "Intraday Spike · short"),
    "intraday-dip-spike-combined": ("intraday-dip-spike-combined", "Intraday Dip + Spike · long"),
    "vol-threshold": ("intraday-dip", "Intraday Dip"),  # Preserve historical grouping.
    "vol-threshold-short": ("vol-threshold-short", "Volatility Threshold · short"),
    "vol-threshold-directional": ("vol-threshold-directional", "Volatility Threshold · directional"),
}
PARAMETER_KEYS = ("symbol", "analysis", "threshold_fraction", "horizon_days",
                  "signal_mode", "crossings_only")


def read_manifest(db):
    cursor = db.execute("SELECT * FROM sweep_metadata")
    columns = [column[0] for column in cursor.description]
    records = cursor.fetchall()
    if len(records) != 1:
        raise ValueError("Expected exactly one Dip sweep generation")
    meta = dict(zip(columns, records[0]))
    if (meta["storage_schema_version"] != 3 or meta["methodology_version"] != METHODOLOGY
            or meta["source_timeframe"] != "5m" or meta["return_basis"] != "gross"
            or meta["cost_treatment"] != "fees_and_slippage_not_modeled"
            or meta["completion_status"] not in {"completed", "completed_with_skips"}
            or meta["failed_evaluations"] != 0):
        raise ValueError("Unsupported or incomplete Dip sweep generation")
    for key in ("generated_at_utc", "source_cutoff_utc"):
        if not isinstance(meta[key], datetime) or meta[key].utcoffset() is None:
            raise ValueError("Dip sweep is missing its UTC provenance")
        meta[key] = meta[key].astimezone(timezone.utc).isoformat()
    grid_json = meta.pop("parameter_grid_json")
    if not isinstance(grid_json, str):
        raise ValueError("Dip sweep is missing its parameter grid")
    meta["parameter_grid"] = json.loads(grid_json)
    if not isinstance(meta["parameter_grid"], dict):
        raise ValueError("Invalid Dip parameter grid")
    analyses = meta["parameter_grid"].get("analyses")
    if (not isinstance(analyses, list) or not analyses or
            any(not isinstance(analysis, str) or analysis not in ANALYSIS_EXPERIMENTS for analysis in analyses)):
        raise ValueError("Unsupported Dip/spike or volatility analysis in parameter grid")
    grouped = db.execute("SELECT count(*) FROM information_schema.tables WHERE table_name='market_groups'").fetchone()[0] > 0
    if grouped or meta["parameter_grid"].get("grouping_scope") is not None:
        if not grouped or meta["parameter_grid"].get("grouping_scope") != "all_markets":
            raise ValueError("Invalid all-market grouping metadata")
        parameter_count = db.execute("SELECT count(*) FROM market_group_results").fetchone()[0]
    else:
        parameter_count = meta["completed_evaluations"]
    return {**meta, "schema_version": meta["storage_schema_version"], "app_id": "dip_all_markets" if grouped else "dip",
            "status": meta["completion_status"], "return_mode": "simple",
            "parameter_count": parameter_count, "trade_count": meta["selected_trade_count"]}


def validate(db):
    # Reuse the native producer's publication checks rather than reinterpret
    # its grid, audit, lifecycle and count contracts as TWAP.
    producer = importlib.import_module("core.dip_study")
    producer.DipSweepStore.validate(db)
    invalid_side = db.execute("""SELECT count(*) FROM parameter_trades t
        JOIN parameter_results r USING(parameter_id)
        WHERE t.analysis IS DISTINCT FROM r.analysis
           OR t.position_side IS NULL OR t.position_side NOT IN ('long','short')
           OR (r.analysis!='vol-threshold-directional' AND t.position_side IS DISTINCT FROM
               CASE WHEN r.analysis IN ('intraday-drop-short', 'intraday-spike-short', 'vol-threshold-short')
               THEN 'short' ELSE 'long' END)
           OR t.entry_side IS DISTINCT FROM CASE WHEN t.position_side='short' THEN 'sell' ELSE 'buy' END
           OR t.exit_side IS DISTINCT FROM CASE WHEN t.status='closed' THEN
               CASE WHEN t.position_side='short' THEN 'buy' ELSE 'sell' END ELSE NULL END
        """).fetchone()[0]
    if invalid_side:
        raise ValueError("Dip/spike or volatility trade direction disagrees with its analysis")
    if "vol-threshold-directional" in read_manifest(db)["parameter_grid"]["analyses"]:
        invalid_reference = db.execute("""WITH evidence AS (
            SELECT position_side,entry_price,entry_date AS event_date,
                   reference_open_date,reference_open,entry_minus_reference_open
            FROM parameter_trades WHERE analysis='vol-threshold-directional'
            UNION ALL
            SELECT position_side,entry_price,event_date,
                   reference_open_date,reference_open,entry_minus_reference_open
            FROM candidate_selection_audit WHERE analysis='vol-threshold-directional'
        ) SELECT count(*) FROM evidence
        WHERE reference_open_date IS DISTINCT FROM CAST(event_date-INTERVAL '3 days' AS DATE)
           OR reference_open IS NULL OR NOT isfinite(reference_open) OR reference_open<=0
           OR entry_price IS NULL OR NOT isfinite(entry_price) OR entry_price<=0
           OR entry_minus_reference_open IS NULL OR NOT isfinite(entry_minus_reference_open)
           OR abs(entry_minus_reference_open-(entry_price-reference_open))>1e-8*greatest(1,abs(entry_price),abs(reference_open))
           OR position_side IS DISTINCT FROM CASE WHEN reference_open>entry_price THEN 'short' ELSE 'long' END
        """).fetchone()[0]
        if invalid_reference:
            raise ValueError("Directional volatility evidence disagrees with its three-day reference open")
    invalid_mae = db.execute("""WITH observed AS (
        SELECT parameter_id,count(mae_pct) AS n,avg(mae_pct) AS mean_mae,min(mae_pct) AS worst_mae
        FROM parameter_trades WHERE status='closed' GROUP BY parameter_id
    )
    SELECT count(*) FROM parameter_results r LEFT JOIN observed t USING(parameter_id)
    WHERE r.mae_count IS DISTINCT FROM coalesce(t.n,0)
       OR (r.mean_mae_pct IS NULL) != (t.mean_mae IS NULL)
       OR (r.worst_mae_pct IS NULL) != (t.worst_mae IS NULL)
       OR abs(r.mean_mae_pct-t.mean_mae)>1e-8 OR abs(r.worst_mae_pct-t.worst_mae)>1e-8
    """).fetchone()[0]
    if invalid_mae or db.execute("""SELECT count(*) FROM parameter_trades
        WHERE mae_pct IS NOT NULL AND (status!='closed' OR NOT isfinite(mae_pct) OR mae_pct>0
            OR (position_side='long' AND mae_pct< -100))
        """).fetchone()[0]:
        raise ValueError("Dip MAE statistics disagree with trade evidence")


def metrics_query():
    return """SELECT parameter_id,symbol,analysis,threshold_fraction,horizon_days,signal_mode,crossings_only,
        candidate_count signals,selected_count filled_count,
        selected_count accepted_signals,suppressed_count blocked_signals,
        closed_count closed_trades,pending_count pending_trades,
        missing_forward_candle_count missing_exit_trades,
        mean_return_pct,median_return_pct,win_rate_pct,return_stddev_pct stddev_return_pct,
        min_return_pct worst_return_pct,max_return_pct best_return_pct,mae_count,mean_mae_pct,worst_mae_pct,
        100.0*selected_count/nullif(candidate_count,0) fill_rate_pct,
        100.0*closed_count/nullif(selected_count,0) completion_rate_pct
        FROM parameter_results"""
