"""Lossless snapshots of the BTC ATR/ADX producer's summary-only CSV reports."""

from datetime import datetime
from collections import defaultdict
import hashlib
import io
import json
import math

import pandas as pd

METHODOLOGY = "btc-atr-adx.batch-direction-summary.csv.v1"
PARAMETER_KEYS = (
    "symbol",
    "atr_period",
    "atr_percentile_lookback",
    "atr_top_pct",
    "adx_period",
    "adx_high_min",
    "direction_lookback_days",
    "doji_max_body_pct",
    "horizon_days",
)
EXTRA_METRIC_KEYS = ("minimum_review_setups", "eligible", "unresolved_trades")
EVIDENCE_REASON = "This CSV contains summary statistics only; trade evidence, equity and fixed-stop accounting are unavailable."
COUNT_FIELDS = (
    "bars",
    "candidate_events",
    "scheduled_events",
    "overlap_skipped_events",
    "completed_events",
    "incomplete_events",
    "minimum_review_setups",
)


def parameter_id_sql():
    return (
        "sha256(to_json(struct_pack("
        + ",".join(f"{key} := {key}" for key in PARAMETER_KEYS)
        + ")))"
    )


def csv_frame(raw):
    """Parse only the producer's explicit summary contract."""
    frame = pd.read_csv(io.BytesIO(raw), keep_default_na=False)
    from importlib import import_module

    required = import_module("07_spike_atr").GRID_RESULT_COLUMNS
    if set(frame.columns) != set(required) or frame.empty:
        raise ValueError("Unsupported or empty ATR/ADX CSV report")
    for key in (
        *COUNT_FIELDS,
        *PARAMETER_KEYS[1:],
        "average_gain_pct",
        "median_gain_pct",
        "rank_by_average_gain",
    ):
        frame[key] = pd.to_numeric(frame[key].replace("", None), errors="raise")
    if not frame["meets_minimum_setups"].isin([True, False, "True", "False"]).all():
        raise ValueError("Invalid ATR/ADX review eligibility")
    frame["meets_minimum_setups"] = frame["meets_minimum_setups"].map(
        lambda v: str(v) == "True"
    )
    frame["symbol"] = frame["market"]
    return frame


def metrics_query():
    return f"""SELECT {parameter_id_sql()} AS parameter_id,{",".join(PARAMETER_KEYS)},
        candidate_events AS signals,scheduled_events AS filled_count,scheduled_events AS accepted_signals,
        overlap_skipped_events AS blocked_signals,completed_events AS closed_trades,incomplete_events AS unresolved_trades,
        average_gain_pct AS mean_return_pct,median_gain_pct AS median_return_pct,
        minimum_review_setups,meets_minimum_setups AS eligible,
        100.0*scheduled_events/nullif(candidate_events,0) AS fill_rate_pct,
        100.0*completed_events/nullif(scheduled_events,0) AS completion_rate_pct
        FROM parameter_results"""


def validate(db):
    records = db.execute("SELECT manifest_json FROM manifest").fetchall()
    if len(records) != 1:
        raise ValueError("ATR/ADX snapshot requires one manifest")
    manifest = json.loads(records[0][0])
    files = db.execute("SELECT content FROM source_file").fetchall()
    if (
        len(files) != 1
        or hashlib.sha256(files[0][0]).hexdigest() != manifest["source_csv_sha256"]
    ):
        raise ValueError("ATR/ADX source CSV digest disagrees with its archive")
    original = csv_frame(files[0][0])
    db.register("original_csv_rows", original)
    try:
        changed = db.execute("""SELECT count(*) FROM (
            (SELECT * FROM parameter_results EXCEPT ALL SELECT * FROM original_csv_rows)
            UNION ALL (SELECT * FROM original_csv_rows EXCEPT ALL SELECT * FROM parameter_results))""").fetchone()[
            0
        ]
        if changed:
            raise ValueError("ATR/ADX archived results disagree with the original CSV")
    finally:
        db.unregister("original_csv_rows")
    grid = {key: sorted(original[key].unique().tolist()) for key in PARAMETER_KEYS[1:]}
    if grid != manifest["parameter_grid"]:
        raise ValueError("ATR/ADX frozen grid disagrees with its report")
    cursor = db.execute("SELECT * FROM parameter_results")
    rows = [
        dict(zip((c[0] for c in cursor.description), row)) for row in cursor.fetchall()
    ]
    if len(rows) != manifest["parameter_count"] or not rows:
        raise ValueError("ATR/ADX parameter count disagrees with its report")
    identities, native_ids = set(), {}
    parts_by_key = defaultdict(list)
    for row in rows:
        key = tuple(row[k] for k in PARAMETER_KEYS)
        if key in identities or not row["symbol"] or row["symbol"] != row["market"]:
            raise ValueError("Duplicate or invalid ATR/ADX market/horizon identity")
        identities.add(key)
        if row["symbol"] != "ALL":
            parts_by_key[row["parameter_id"], row["horizon_days"]].append(row)
        for k in (
            *COUNT_FIELDS,
            "atr_period",
            "atr_percentile_lookback",
            "adx_period",
            "direction_lookback_days",
            "horizon_days",
        ):
            v = row[k]
            if v is None or not math.isfinite(v) or v != int(v) or v < 0:
                raise ValueError("Invalid ATR/ADX count or period")
        if (
            min(
                row[k]
                for k in (
                    "atr_period",
                    "atr_percentile_lookback",
                    "adx_period",
                    "horizon_days",
                )
            )
            < 1
        ):
            raise ValueError("ATR/ADX periods must be positive")
        if (
            not 0 < row["atr_top_pct"] <= 100
            or not 0 <= row["adx_high_min"] <= 100
            or not math.isfinite(row["doji_max_body_pct"])
            or row["doji_max_body_pct"] < 0
        ):
            raise ValueError("Invalid ATR/ADX threshold")
        if (
            row["candidate_events"]
            != row["scheduled_events"] + row["overlap_skipped_events"]
            or row["scheduled_events"]
            != row["completed_events"] + row["incomplete_events"]
            or row["meets_minimum_setups"]
            != (row["completed_events"] >= row["minimum_review_setups"])
        ):
            raise ValueError("ATR/ADX selection counts disagree")
        for k in ("average_gain_pct", "median_gain_pct"):
            if (row[k] is None) != (row["completed_events"] == 0) or (
                row[k] is not None and not math.isfinite(row[k])
            ):
                raise ValueError(
                    "ATR/ADX return statistics disagree with completed coverage"
                )
        settings = tuple(row[k] for k in PARAMETER_KEYS[1:-1])
        if native_ids.setdefault(row["parameter_id"], settings) != settings:
            raise ValueError("ATR/ADX native parameter ID mixes settings")
        if row["bars"] == 0 and row["data_start"] == row["data_end"] == "":
            continue
        if datetime.fromisoformat(row["data_start"]) > datetime.fromisoformat(
            row["data_end"]
        ):
            raise ValueError("Invalid ATR/ADX history range")
    markets = {r["symbol"] for r in rows}
    horizons = {r["horizon_days"] for r in rows}
    if (
        len(rows) != len(markets) * len(horizons) * len(native_ids)
        or "ALL" not in markets
    ):
        raise ValueError(
            "ATR/ADX report has incomplete market/parameter/horizon coverage"
        )
    if len(native_ids) != math.prod(len(grid[key]) for key in PARAMETER_KEYS[1:-1]):
        raise ValueError("ATR/ADX report has incomplete parameter grid coverage")
    if len(markets) > 1:
        for total in (r for r in rows if r["symbol"] == "ALL"):
            parts = parts_by_key[total["parameter_id"], total["horizon_days"]]
            if any(
                total[k] != sum(r[k] for r in parts)
                for k in COUNT_FIELDS
                if k != "minimum_review_setups"
            ):
                raise ValueError("ATR/ADX pooled counts disagree with market rows")
            if total["completed_events"]:
                mean = (
                    sum(
                        (r["average_gain_pct"] or 0) * r["completed_events"]
                        for r in parts
                    )
                    / total["completed_events"]
                )
                if abs(mean - total["average_gain_pct"]) > 2e-6:
                    raise ValueError(
                        "ATR/ADX pooled mean disagrees with market observations"
                    )
