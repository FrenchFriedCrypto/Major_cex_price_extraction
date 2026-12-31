"""Capture a Lab CSV import as an immutable DuckDB artifact."""

from datetime import datetime, timezone
import hashlib
import json

import duckdb

from core.artifacts.spike_atr_artifacts import (  # noqa: F401 - compatibility exports
    METHODOLOGY, PARAMETER_KEYS, EXTRA_METRIC_KEYS, EVIDENCE_REASON, COUNT_FIELDS,
    parameter_id_sql, csv_frame, metrics_query, validate,
)

PATTERN = "*_btc_atr_adx_batch_horizon_results_*.csv"


def snapshot_csv(source, destination):
    """Capture the report and its exact original bytes in one immutable database."""
    before = source.stat()
    raw = source.read_bytes()
    after = source.stat()
    if (before.st_mtime_ns, before.st_size) != (
        after.st_mtime_ns,
        after.st_size,
    ) or not raw.endswith(b"\n"):
        raise ValueError(
            "ATR/ADX CSV is still being written; retry after the producer finishes"
        )
    frame = csv_frame(raw)
    generated = frame["run_timestamp_utc"].unique()
    if len(generated) != 1:
        raise ValueError("ATR/ADX CSV mixes generations")
    stamp = datetime.fromisoformat(str(generated[0]))
    if stamp.utcoffset() is None:
        raise ValueError("ATR/ADX CSV lacks UTC generation time")
    grid = {key: sorted(frame[key].unique().tolist()) for key in PARAMETER_KEYS[1:]}
    manifest = {
        "app_id": "spike_atr",
        "schema_version": 1,
        "methodology_version": METHODOLOGY,
        "status": "complete",
        "completion_status": "report_snapshot",
        "return_mode": "simple",
        "has_trades": False,
        "generated_at_utc": stamp.astimezone(timezone.utc).isoformat(),
        "parameter_grid": grid,
        "parameter_count": len(frame),
        "trade_count": None,
        "source_timeframe": "1d",
        "source_csv_sha256": hashlib.sha256(raw).hexdigest(),
        "evidence_unavailable": EVIDENCE_REASON,
        "provenance": {
            "input_files": sorted(frame["input_file"].unique().tolist()),
            "markets": sorted(frame["market"].unique().tolist()),
            "history_start": str(frame["data_start"].min()),
            "history_end": str(frame["data_end"].max()),
            "minimum_review_setups": sorted(
                frame["minimum_review_setups"].unique().tolist()
            ),
        },
    }
    with duckdb.connect(str(destination)) as db:
        db.register("csv_report", frame)
        db.execute("CREATE TABLE parameter_results AS SELECT * FROM csv_report")
        db.execute("CREATE TABLE manifest(manifest_json VARCHAR)")
        db.execute(
            "INSERT INTO manifest VALUES(?)",
            [json.dumps(manifest, allow_nan=False, sort_keys=True)],
        )
        db.execute("CREATE TABLE source_file(content BLOB)")
        db.execute("INSERT INTO source_file VALUES(?)", [raw])
        validate(db)
