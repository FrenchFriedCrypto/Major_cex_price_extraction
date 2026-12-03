"""Rotating integrity audit of pinned archive files and durable gap state."""

from dataclasses import dataclass
import json

from collector_archive import ArchivePublisher, _current_manifest
from collector_archive_common import ArchiveError, json_bytes
from collector_schedule import missing_spans
from collector_state import Registry
from futures_common import floor_to_candle_boundary


def _rotating(items, cursor, key, limit):
    ordered = sorted(items, key=key)
    if cursor is not None:
        after = [item for item in ordered if key(item) > tuple(cursor)]
        before = [item for item in ordered if key(item) <= tuple(cursor)]
        ordered = after + before
    return ordered[:limit]


def _merge_spans(rows, interval):
    result = []
    for a, b in rows:
        if (a >= b or floor_to_candle_boundary(interval, a) != a
                or floor_to_candle_boundary(interval, b) != b
                or (result and a < result[-1][1])):
            raise ArchiveError("gap/coverage ranges overlap or are off-grid")
        if result and a == result[-1][1]:
            result[-1] = result[-1][0], b
        else:
            result.append((a, b))
    return result


@dataclass(frozen=True)
class AuditResult:
    snapshot_id: str | None
    cursor_json: str
    partitions: int
    series: int


class IntegrityAuditor:
    def __init__(self, config, registry):
        self.config = config
        self.registry = registry

    def is_due(self, now):
        row = self.registry.db.execute(
            "SELECT audit_completed_ms FROM collector_runtime WHERE singleton=1").fetchone()
        return row[0] is None or now - row[0] >= self.config.scheduling.audit_cadence_seconds * 1000

    def prepare(self):
        # A worker pins the catalog and gap/coverage state using WAL; no
        # writes occur here and current-month collection can proceed.
        config = self.config
        with Registry(config.state_path, read_only=True) as reader:
            db = reader.db
            db.execute("BEGIN")
            try:
                state = db.execute("SELECT audit_cursor FROM collector_runtime WHERE singleton=1").fetchone()
                cursor = json.loads(state[0]) if state[0] else {}
                manifest = _current_manifest(db)
                publisher = ArchivePublisher(config, reader)
                publisher._validate_catalog(manifest, db)
                part_key = lambda p: (p["exchange"], p["interval"], p["year"], p["month"])
                parts = []
                if manifest is not None:
                    content = json_bytes(manifest)
                    pinned = publisher._snapshot_path(manifest["snapshot_id"])
                    if (not publisher.manifest_path.exists() or publisher.manifest_path.read_bytes() != content
                            or not pinned.exists() or pinned.read_bytes() != content):
                        raise ArchiveError("audit found a catalog/manifest discrepancy")
                    parts = _rotating(manifest["partitions"], cursor.get("partition"), part_key,
                                      config.scheduling.audit_partitions_per_job)
                    audited = {**manifest, "partitions": parts}
                    if "legacy_preservation" in manifest:
                        preservation = manifest["legacy_preservation"]
                        old_parts = _rotating(preservation["partitions"], cursor.get("preservation"),
                                              part_key, config.scheduling.audit_partitions_per_job)
                        old_metadata = _rotating(preservation["metadata_files"], cursor.get("metadata"),
                                                 lambda f: (f["path"],), config.scheduling.audit_partitions_per_job)
                        if old_parts:
                            cursor["preservation"] = part_key(old_parts[-1])
                        if old_metadata:
                            cursor["metadata"] = (old_metadata[-1]["path"],)
                        audited["legacy_preservation"] = {**preservation, "partitions": old_parts,
                                                           "metadata_files": old_metadata}
                    publisher._verify_files(audited, full_hash=True)
                series_key = lambda s: (s["market_id"], s["interval"])
                series = _rotating(db.execute("SELECT * FROM candle_series").fetchall(), cursor.get("series"),
                                   series_key, config.scheduling.audit_series_per_job)
                for row in series:
                    key = series_key(row)
                    coverage = [tuple(r) for r in db.execute(
                        """SELECT start_ms,end_ms FROM verified_coverage WHERE market_id=?
                           AND interval=? ORDER BY start_ms""", key)]
                    _merge_spans(coverage, row["interval"])
                    gaps = [tuple(r) for r in db.execute(
                        """SELECT start_ms,end_ms FROM candle_gaps WHERE market_id=?
                           AND interval=? ORDER BY start_ms""", key)]
                    expected = list(missing_spans(coverage, row["planned_start_ms"], row["planned_end_ms"]))
                    if (_merge_spans(gaps, row["interval"]) != expected
                            or row["first_verified_ms"] != (coverage[0][0] if coverage else None)
                            or row["last_verified_end_ms"] != (coverage[-1][1] if coverage else None)):
                        raise ArchiveError(f"gap queue differs from verified coverage for {key}")
                if parts:
                    cursor["partition"] = part_key(parts[-1])
                if series:
                    cursor["series"] = series_key(series[-1])
                return AuditResult(manifest["snapshot_id"] if manifest else None,
                                   json.dumps(cursor, separators=(",", ":")), len(parts), len(series))
            finally:
                db.rollback()

    def commit(self, result, now):
        self.registry.db.execute(
            """UPDATE collector_runtime SET audit_completed_ms=?,audit_snapshot_id=?,
               audit_cursor=?,audit_last_error=NULL WHERE singleton=1""",
            (now, result.snapshot_id, result.cursor_json))

    def record_failure(self, error):
        self.registry.db.execute("UPDATE collector_runtime SET audit_last_error=? WHERE singleton=1",
                                 (str(error)[:1000],))
