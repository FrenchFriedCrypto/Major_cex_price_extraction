"""Read-only research artifact access and normalized comparison keys."""

from contextlib import closing
from dataclasses import dataclass
from datetime import timezone
import hashlib
import json
import math
from pathlib import Path
import re
import statistics

import duckdb

from core.combined_twap_identity import COMBINED_GRID, METHODOLOGY as COMBINED_METHODS
from core.research_artifact import validate_artifact
from . import dip_artifacts, low_volatility_artifacts, market_group_artifacts, study_artifacts, spike_atr_artifacts

STANDALONE = "standalone_combined"
COMBINED_KINDS = {"combined", STANDALONE}
IMPORTED_KINDS = {"dip", "dip_all_markets", "spike_atr", *study_artifacts.METHODS, *low_volatility_artifacts.KINDS}
PARAMETER_KEYS = (
    "benchmark_symbol", "event_window_days", "threshold_pct", "volume_top_n",
    "retest_window_days", "retest_tolerance", "breadth_threshold",
    "post_signal_candidate_window_days", "open_entry_delay_days", "open_entry_split_days",
    "forward_window_days",
)
SCOPE_KEYS = ("altcoins", "benchmark_symbols", "exclude_symbols", "allow_overlapping_events",
              "fill_missing_prices", "return_mode", "basket_notional", "include_activation_date_in_open_entry")
METRIC_KEYS = ("mean_return_pct", "median_return_pct", "win_rate_pct", "closed_trades",
               "filled_count", "pending_trades", "missing_exit_trades", "signals", "accepted_signals",
               "blocked_signals", "accepted_long_signals", "accepted_short_signals", "mean_mae_pct",
               "worst_mae_pct", "mae_count", "worst_return_pct", "best_return_pct",
               "fully_closed_baskets", "mean_basket_return_pct", "median_basket_return_pct",
               "basket_win_rate_pct", "long_mean_return_pct", "short_mean_return_pct",
               "baseline_sample_count", "baseline_mean_return_pct", "mean_excess_return_percentage_points")


def canonical(value) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False, default=str)


def digest(value) -> str:
    return hashlib.sha256(canonical(value).encode("utf-8")).hexdigest()


def finite(value):
    if isinstance(value, float) and not math.isfinite(value):
        return None
    return value


def rows_from_cursor(cursor):
    columns = [column[0] for column in cursor.description]
    return [dict(zip(columns, row)) for row in cursor.fetchall()]


def read_manifest(db) -> dict:
    if db.execute("SELECT count(*) FROM information_schema.tables WHERE table_name='sweep_metadata'").fetchone()[0]:
        columns = {row[0] for row in db.execute("DESCRIBE sweep_metadata").fetchall()}
        if "qualifying_parameter_result_count" in columns or "candle_cutoff_date" in columns:
            return study_artifacts.read_manifest(db)
        if "candle_cutoff_utc" in columns:
            return low_volatility_artifacts.read_manifest(db)
        if "storage_schema_version" in columns:
            return dip_artifacts.read_manifest(db)
        return read_standalone_manifest(db)
    rows = db.execute("SELECT manifest_json FROM manifest").fetchall()
    if len(rows) != 1:
        raise ValueError("Artifact must contain exactly one manifest")
    manifest = json.loads(rows[0][0])
    if manifest.get("status") != "complete":
        raise ValueError("Only complete TWAP artifacts can be cataloged")
    artifact_kind(manifest)
    return manifest


def is_standalone(manifest):
    return manifest.get("methodology_version") in COMBINED_METHODS.values()


def read_standalone_manifest(db):
    records = rows_from_cursor(db.execute("SELECT * FROM sweep_metadata"))
    if len(records) != 1:
        raise ValueError("Expected exactly one standalone generation")
    meta = records[0]
    if (any(meta[k] is None for k in ("generated_at_utc", "cutoff_utc", "resolved_settings", "parameter_count"))
            or meta["contract_version"] != 1 or meta["app_id"] not in COMBINED_METHODS
            or meta["methodology_version"] != COMBINED_METHODS[meta["app_id"]]
            or meta["source_kind"] != "binance-usdt-m-futures" or meta["timeframe"] != "1d"
            or meta["completion_status"] not in {"complete", "complete_with_issues"}):
        raise ValueError("Unsupported standalone TWAP generation")
    settings = json.loads(meta["resolved_settings"])
    if not isinstance(settings, dict):
        raise ValueError("Standalone resolved settings must be an object")
    raw = db.execute("SELECT parameters FROM parameter_results").fetchall()
    if not raw:
        raise ValueError("Standalone grid is empty")
    params = [json.loads(row[0]) for row in raw]
    if not all(isinstance(param, dict) for param in params):
        raise ValueError("Standalone parameters must be objects")
    first = params[0]
    grid = {key: sorted({param[key] for param in params}) for key in COMBINED_GRID.values()}
    benchmarks = sorted({param["benchmark_symbol"] for param in params})
    if settings.get("grid") is not None and {k: sorted(v) for k,v in settings["grid"].items()} != grid:
        raise ValueError("Standalone grid differs from the requested grid")
    if settings.get("benchmarks") is not None and sorted(settings["benchmarks"]) != benchmarks:
        raise ValueError("Standalone benchmark coverage differs from requested benchmarks")
    scope = (first["altcoins"], first["replay_start_date"], first["allow_overlapping_events"])
    if any((p["altcoins"],p["replay_start_date"],p["allow_overlapping_events"]) != scope for p in params):
        raise ValueError("Standalone parameters disagree on frozen scope")
    expected_count = len(benchmarks) * math.prod(map(len, grid.values()))
    if len(params) != expected_count or len(params) != meta["parameter_count"]:
        raise ValueError("Standalone artifact does not cover every requested identity")
    actual = {(p["benchmark_symbol"], *(p[k] for k in grid)) for p in params}
    if len(actual) != expected_count:
        raise ValueError("Standalone artifact does not cover every requested identity")
    cutoff = meta["cutoff_utc"].astimezone(timezone.utc)
    dates = {"start_date": first["replay_start_date"], "end_date": cutoff.date().isoformat()}
    if any(key in settings and settings[key] != value for key,value in dates.items()):
        raise ValueError("Standalone dates disagree with effective settings")
    settings.update(grid=grid, benchmarks=benchmarks, altcoins=first["altcoins"],
                    allow_overlapping_events=first["allow_overlapping_events"], **dates)
    settings.setdefault("exclude_symbols", [])
    return {"schema_version": 1, "contract_version": meta["contract_version"],
            "source_kind": meta["source_kind"], "timeframe": meta["timeframe"],
            "universe_id": meta["universe_id"], "has_trades": meta["has_trades"],
            "completion_status": meta["completion_status"],
            "app_id": meta["app_id"], "sweep_id": meta["sweep_id"],
            "methodology_version": meta["methodology_version"],
            "generated_at_utc": meta["generated_at_utc"].astimezone(timezone.utc).isoformat(),
            "cutoff_utc": cutoff.isoformat(), "status": meta["completion_status"],
            "parameter_count": meta["parameter_count"], "trade_count": meta["trade_count"],
            "source_fingerprint_sha256": settings["source_fingerprint"],
            "study_dates": dates, "return_mode": "simple", "resolved_settings": settings}


def standalone_context(manifest):
    settings = manifest["resolved_settings"]
    return {"fingerprint": source_fingerprint(manifest), "study_dates": manifest["study_dates"],
            "return_mode": "simple", "scope": {
                "execution_model": "standalone-combined-causal-scheduled-v1",
                "altcoins": sorted(settings["altcoins"]), "benchmark_symbols": sorted(settings["benchmarks"]),
                "exclude_symbols": sorted(settings["exclude_symbols"]),
                "allow_overlapping_events": settings["allow_overlapping_events"], "allocation_usdt": 100,
            }}


def standalone_metrics_query():
    """Normalize the new output contract to the Lab's established metric names."""
    return """WITH candidate_counts AS (
        SELECT parameter_id,count(*) FILTER(WHERE accepted) candidates
        FROM candidate_decisions GROUP BY parameter_id
    ), signals AS (
        SELECT parameter_id,count(*) FILTER(WHERE accepted AND position_side='long') accepted_long_signals,
               count(*) FILTER(WHERE accepted AND position_side='short') accepted_short_signals
        FROM signal_decisions GROUP BY parameter_id
    ), trade_counts AS (
        SELECT parameter_id,count(*) FILTER(WHERE outcome_status='pending_horizon') pending_trades,
               count(*) FILTER(WHERE outcome_status='missing_exit_candle') missing_exit_trades,
               100.0*count(*) FILTER(WHERE status='closed' AND position_side='long' AND gross_return_pct>0)/
                   nullif(count(*) FILTER(WHERE status='closed' AND position_side='long'),0) long_win_rate_pct,
               100.0*count(*) FILTER(WHERE status='closed' AND position_side='short' AND gross_return_pct>0)/
                   nullif(count(*) FILTER(WHERE status='closed' AND position_side='short'),0) short_win_rate_pct
        FROM parameter_trades GROUP BY parameter_id
    ), closed_baskets AS (
        SELECT t.parameter_id,t.source_event_id,avg(t.gross_return_pct) basket_return
        FROM parameter_trades t JOIN signal_decisions s
           ON t.parameter_id=s.parameter_id AND t.source_event_id=s.event_id
        WHERE s.accepted AND s.busy_until <= (SELECT CAST(cutoff_utc AT TIME ZONE 'UTC' AS DATE) FROM sweep_metadata)
        GROUP BY t.parameter_id,t.source_event_id HAVING count(*)=count(*) FILTER(WHERE t.status='closed')
    ), baskets AS (
        SELECT parameter_id,median(basket_return) median_basket_return_pct,
               100.0*count(*) FILTER(WHERE basket_return>0)/nullif(count(*),0) basket_win_rate_pct
        FROM closed_baskets GROUP BY parameter_id
    )
    SELECT p.parameter_id, json_extract_string(p.parameters,'$.benchmark_symbol') benchmark_symbol,
        CAST(json_extract(p.parameters,'$.event_window_days') AS BIGINT) event_window_days,
        CAST(json_extract(p.parameters,'$.threshold') AS DOUBLE)*100 threshold_pct,
        CAST(json_extract(p.parameters,'$.volume_top_n') AS BIGINT) volume_top_n,
        CAST(json_extract(p.parameters,'$.retest_window_days') AS BIGINT) retest_window_days,
        CAST(json_extract(p.parameters,'$.retest_tolerance') AS DOUBLE) retest_tolerance,
        CAST(json_extract(p.parameters,'$.breadth_threshold') AS DOUBLE) breadth_threshold,
        CAST(json_extract(p.parameters,'$.admission_days') AS BIGINT) post_signal_candidate_window_days,
        CAST(json_extract(p.parameters,'$.entry_delay_days') AS BIGINT) open_entry_delay_days,
        CAST(json_extract(p.parameters,'$.entry_split_days') AS BIGINT) open_entry_split_days,
        CAST(json_extract(p.parameters,'$.horizon_days') AS BIGINT) forward_window_days,
        p.accepted_signals signals,p.accepted_signals,p.blocked_signals,
        p.accepted_signals+p.blocked_signals total_signals,p.blocked_signals overlap_blocked_signals,
        coalesce(c.candidates,0) candidates,p.trade_count filled_count,p.closed_count closed_trades,
        p.mean_return_pct,p.median_return_pct,p.win_rate_pct,p.return_stddev_pct stddev_return_pct,
        p.worst_return_pct,p.best_return_pct,p.mean_mae_pct,p.worst_mae_pct,p.mae_count,
        100.0*p.trade_count/nullif(c.candidates,0) fill_rate_pct,
        100.0*p.closed_count/nullif(p.trade_count,0) completion_rate_pct,
        coalesce(c.candidates,0)-p.trade_count skipped_entry_count,
        coalesce(t.pending_trades,0) pending_trades,coalesce(t.missing_exit_trades,0) missing_exit_trades,
        coalesce(s.accepted_long_signals,0) accepted_long_signals,
        coalesce(s.accepted_short_signals,0) accepted_short_signals,
        p.closed_long_count long_closed_trades,p.closed_short_count short_closed_trades,
        p.mean_long_return_pct long_mean_return_pct,p.mean_short_return_pct short_mean_return_pct,
        t.long_win_rate_pct,t.short_win_rate_pct,
        p.closed_baskets fully_closed_baskets,p.mean_basket_return_pct,b.median_basket_return_pct,b.basket_win_rate_pct
    FROM parameter_results p LEFT JOIN candidate_counts c USING(parameter_id)
        LEFT JOIN signals s USING(parameter_id) LEFT JOIN trade_counts t USING(parameter_id)
        LEFT JOIN baskets b USING(parameter_id)"""


def artifact_kind(manifest: dict) -> str:
    method = manifest.get("methodology_version", "")
    if manifest.get("app_id") in study_artifacts.METHODS and method == study_artifacts.METHODS[manifest["app_id"]]:
        return manifest["app_id"]
    if manifest.get("app_id") == "spike_atr" and method == spike_atr_artifacts.METHODOLOGY:
        return "spike_atr"
    if manifest.get("app_id") == "dip_all_markets" and method == dip_artifacts.METHODOLOGY:
        return "dip_all_markets"
    if manifest.get("app_id") in low_volatility_artifacts.KINDS and method == low_volatility_artifacts.METHODS[manifest["app_id"]]:
        return manifest["app_id"]
    if manifest.get("app_id") == "dip" and method == dip_artifacts.METHODOLOGY:
        return "dip"
    if is_standalone(manifest):
        return "combined"
    if manifest.get("schema_version") == 3 and method in {"crash-twap-1", "spike-twap-1"}:
        return method.split("-")[0]
    if manifest.get("schema_version") == 1 and (
        method in {"combined-twap-signal-no-overlap-1", "combined-twap-crash-long-spike-short-1"}
        or re.fullmatch(r"combined-twap-(?:reverse-)?trigger-candle-direction(?:-open-[0-9]+d-ago)?-1", method)
    ):
        return "combined"
    raise ValueError(f"Unsupported artifact methodology: {method}")


def source_fingerprint(manifest: dict) -> str:
    value = manifest.get("source_fingerprint_sha256") or manifest.get("source", {}).get("fingerprint_sha256")
    if not isinstance(value, str) or not re.fullmatch(r"[0-9a-f]{64}", value):
        raise ValueError("Artifact has no valid source candle fingerprint")
    return value


def return_mode(manifest: dict) -> str:
    value = manifest.get("return_mode", manifest.get("resolved_settings", {}).get("return_mode"))
    if value not in {"simple", "log"}:
        raise ValueError("Artifact has no supported return mode")
    return value


def scope_settings(manifest: dict) -> dict:
    scope = {key: manifest["resolved_settings"][key] for key in SCOPE_KEYS}
    for key in ("altcoins", "benchmark_symbols", "exclude_symbols"):
        scope[key] = sorted(set(scope[key]))
    return scope


def context_for(manifest: dict) -> dict:
    if artifact_kind(manifest) == "combined":
        # A newly imported historical archive cannot establish equivalent raw
        # scope by itself. Its original source IDs isolate it from other runs.
        # Previously cataloged comparison contexts are left untouched.
        scope = {"unverified_ancestors": {name: value["artifact_id"] for name, value in manifest["sources"].items()}}
    else:
        scope = scope_settings(manifest)
    return {"fingerprint": source_fingerprint(manifest), "study_dates": manifest["study_dates"],
            "return_mode": return_mode(manifest), "scope": scope}


def normalize_metrics(row: dict, kind: str) -> dict:
    if kind == "combined":
        aliases = {"signals": "total_signals"}
    else:
        aliases = {"mean_return_pct": "average_return_pct", "closed_trades": "returned_filled_count",
                   "pending_trades": "pending_count", "missing_exit_trades": "missing_exit_candle_count",
                   "signals": "signal_count", "accepted_signals": "signal_count", "worst_return_pct": "min_completed_return_pct",
                   "best_return_pct": "max_completed_return_pct"}
    result = {key: finite(row.get(aliases.get(key, key))) for key in METRIC_KEYS}
    if kind != "combined":
        # Source sweep signals are admitted independently, not a combined basket lock.
        result["blocked_signals"] = 0
        result["accepted_long_signals"] = result["signals"]
        result["accepted_short_signals"] = 0
    if result["closed_trades"] is None or result["closed_trades"] < 0:
        raise ValueError("Invalid closed-trade count in artifact")
    return result


@dataclass
class Artifact:
    manifest: dict
    kind: str
    context: dict
    rows: list[dict]

    @property
    def external_key(self):
        return digest(self.manifest)

    @property
    def summary(self):
        def median(key):
            values = [row["metrics"][key] for row in self.rows if row["metrics"][key] is not None]
            return statistics.median(values) if values else None
        means = [row["metrics"]["mean_return_pct"] for row in self.rows if row["metrics"]["mean_return_pct"] is not None]
        return {"parameter_count": len(self.rows), "median_mean_return_pct": median("mean_return_pct"),
                "median_median_return_pct": median("median_return_pct"), "median_win_rate_pct": median("win_rate_pct"),
                "best_mean_return_pct": max(means) if means else None, "positive_mean_count": sum(v > 0 for v in means),
                "median_worst_mae_pct": median("worst_mae_pct")}


def inspect_artifact(path: Path) -> Artifact:
    with closing(duckdb.connect(str(path), read_only=True)) as db:
        manifest = read_manifest(db)
        kind = artifact_kind(manifest)
        if kind in IMPORTED_KINDS:
            adapter = (study_artifacts if kind in study_artifacts.METHODS else
                       spike_atr_artifacts if kind == "spike_atr" else
                       low_volatility_artifacts if kind in low_volatility_artifacts.KINDS else
                       market_group_artifacts if kind == "dip_all_markets" else dip_artifacts)
            if kind in study_artifacts.METHODS:
                adapter.validate(db, kind)
            else:
                adapter.validate(db)
            grouped_volatility = kind in low_volatility_artifacts.GROUPED_KINDS
            query = (adapter.metrics_query(kind) if kind in study_artifacts.METHODS else
                     adapter.metrics_query(grouped=grouped_volatility, spike=kind in low_volatility_artifacts.SPIKE_KINDS,
                                           short=kind in low_volatility_artifacts.SHORT_KINDS,
                                           directional=kind in low_volatility_artifacts.DIRECTIONAL_KINDS)
                     if kind in low_volatility_artifacts.KINDS else adapter.metrics_query())
            raw = rows_from_cursor(db.execute(query))
            parameter_keys = (adapter.parameter_keys(kind) if kind in low_volatility_artifacts.KINDS or kind in study_artifacts.METHODS else
                              adapter.PARAMETER_KEYS)
            extra_metrics = (adapter.ATR_METRICS if kind in study_artifacts.ATR_KINDS else
                             adapter.PRICE_GROUP_METRICS if kind in study_artifacts.PRICE_GROUPED_KINDS else
                             ("unresolved_trades", "qualifying_windows") if kind in study_artifacts.PRICE_KINDS else
                             adapter.GROUP_METRIC_KEYS if grouped_volatility else getattr(adapter, "EXTRA_METRIC_KEYS", ()))
            # These producers do not publish a candle fingerprint.
            # Generation-local keys deliberately prohibit cross-run matching.
            context = {"scope": {"execution_model": manifest["methodology_version"],
                                 "unverified_generation": digest(manifest)},
                       "fingerprint": None, "return_mode": "simple"}
            rows = []
            for row in raw:
                settings = {key: finite(row[key]) for key in parameter_keys}
                rows.append({"parameter_id": row["parameter_id"], "match_key": digest([context, settings]),
                             "settings": settings, "metrics": {
                                 key: finite(row.get(key)) for key in (*METRIC_KEYS, *extra_metrics)}})
            if (len(rows) != manifest["parameter_count"] or
                    any(not row["parameter_id"] for row in rows) or
                    len({row["parameter_id"] for row in rows}) != len(rows) or
                    len({row["match_key"] for row in rows}) != len(rows)):
                raise ValueError("Invalid imported parameter coverage or duplicate identities")
            return Artifact(manifest, kind, context, rows)
        if is_standalone(manifest):
            from core.combined_twap_identity import Parameter
            for row in db.execute("SELECT parameter_id,parameters FROM parameter_results").fetchall():
                p = Parameter.model_validate_json(row[1])
                if p.parameter_id != row[0] or p.app_id != manifest["app_id"]:
                    raise ValueError("Standalone parameter identity differs from artifact")
            raw = rows_from_cursor(db.execute(standalone_metrics_query()))
            context = standalone_context(manifest)
            rows = [{"parameter_id": row["parameter_id"],
                     "match_key": digest([context, {k: row[k] for k in PARAMETER_KEYS}]),
                     "settings": {k: row[k] for k in PARAMETER_KEYS},
                     "metrics": {key: finite(row.get(key)) for key in METRIC_KEYS}}
                    for row in raw]
            result = Artifact(manifest, kind, context, rows)
        elif kind == "combined":
            raw = rows_from_cursor(db.execute("SELECT * FROM parameter_results"))
            expected = manifest["parameter_count"]
            id_field = "combined_parameter_id"
        else:
            raw = rows_from_cursor(db.execute("""
                SELECT p.*, c.crash_window_days AS event_window_days,
                       abs(c.crash_threshold)*100 AS threshold_pct,
                       c.crash_day_volume_top_n AS volume_top_n, c.retest_window_days,
                       c.post_signal_candidate_window_days, c.open_entry_delay_days, c.open_entry_split_days
                FROM parameter_metrics p JOIN configurations c USING (config_id)
            """))
            expected = manifest["counts"]["benchmark_parameter_results"]
            id_field = "parameter_id"
        if not is_standalone(manifest):
            filtered = manifest.get("minimum_closed_trades")
            if (not raw and not filtered) or len(raw) != expected:
                raise ValueError("Artifact parameter coverage disagrees with manifest")
            closed_field = "closed_trades" if kind == "combined" else "returned_filled_count"
            if filtered and any(row[closed_field] is None or row[closed_field] < filtered for row in raw):
                raise ValueError("Artifact contains parameters below its closed-trade minimum")
            context = context_for(manifest)
            rows = []
            for row in raw:
                settings = {key: finite(row[key]) for key in PARAMETER_KEYS}
                if any(value is None for value in settings.values()) or not row[id_field]:
                    raise ValueError("Incomplete parameter identity")
                rows.append({"parameter_id": row[id_field], "match_key": digest([context, settings]),
                             "settings": settings, "metrics": normalize_metrics(row, kind)})
            if len({r["parameter_id"] for r in rows}) != len(rows) or len({r["match_key"] for r in rows}) != len(rows):
                raise ValueError("Duplicate parameter identities or comparison keys")
            return Artifact(manifest, kind, context, rows)

    validate_artifact(path)
    if len({r["parameter_id"] for r in result.rows}) != len(result.rows) or len({r["match_key"] for r in result.rows}) != len(result.rows):
        raise ValueError("Duplicate standalone parameter identities")
    return result
