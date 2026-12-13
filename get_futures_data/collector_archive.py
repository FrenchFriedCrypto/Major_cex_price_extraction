"""Immutable Parquet publication with a transactional SQLite archive catalog.

Prepare reads a pinned SQLite WAL snapshot and writes only new, verified
generations. Commit runs on the single writer thread. Readers use a manifest,
never a recursive Parquet glob (obsolete generations are deliberately retained).
"""

from dataclasses import dataclass
import json
import os
from pathlib import Path
import re
import shutil
import tempfile
import uuid

import duckdb
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from collector_archive_common import (
    ALL_COLUMNS, KEY_COLUMNS, ORDER_COLUMNS, PRICE_SCHEMA, ArchiveError,
    Partition, atomic_write, check_free_space, check_parquet_file, durable_mkdir,
    flush_file, fsync_directory, json_bytes, month_from_ms, partition_coverage,
    next_month, previous_month, safe_file, sha256_file, utc_month_bounds,
    check_preservation,
)
from collector_state import Registry, latest_refresh_due_ms
from htf_trim_format import TRIM_VERSION, validate_trim_manifest, validate_gap_fill_manifest
from futures_common import INTERVAL_MS, utc_now_ms


MANIFEST_VERSION = 1
SELECT_HOT = """
    SELECT h.symbol,h.open_ms*1000,h.open,h.high,h.low,h.close,h.volume,
           h.close_ms*1000,m.native_id,m.lifecycle,h.revision
    FROM hot_candles h JOIN markets m ON m.id=h.market_id
    WHERE m.exchange=? AND h.interval=? AND h.open_ms>=? AND h.open_ms<?
"""
ORDER_HOT = " ORDER BY h.symbol,m.native_id,m.lifecycle,h.open_ms"


def _state(db):
    return db.execute("SELECT * FROM archive_state WHERE singleton=1").fetchone()


def _current_manifest(db):
    row = db.execute(
        """SELECT s.snapshot_id,s.created_ms,s.high_water_revision,s.manifest_json FROM archive_state a
           JOIN archive_snapshots s ON s.snapshot_id=a.current_snapshot_id
           WHERE a.singleton=1"""
    ).fetchone()
    if row is None:
        return None
    manifest = json.loads(row["manifest_json"])
    if any(manifest[field] != row[field] for field in ("snapshot_id", "created_ms", "high_water_revision")):
        raise ArchiveError("snapshot metadata differs from committed catalog")
    return manifest


def _partitions(db):
    result = {}
    for row in db.execute("SELECT * FROM archive_partitions"):
        part = Partition(row["exchange"], row["interval"], row["year"], row["month"])
        entry = json.loads(row["metadata_json"])
        if (tuple(entry[k] for k in ("exchange", "interval", "year", "month")) != part.key
                or entry["generation"] != row["generation"]
                or bool(entry["compacted"]) != bool(row["compacted"])):
            raise ArchiveError("partition metadata differs from catalog key")
        result[part] = entry
    return result


def _dirty_partitions(db, after_revision, high_water, *, before_ms=None):
    result = set()
    clause = "" if before_ms is None else " AND h.open_ms<?"
    parameters = (after_revision, high_water) if before_ms is None else (
        after_revision, high_water, before_ms)
    for row in db.execute(
        """SELECT DISTINCT m.exchange, h.interval,
           strftime('%Y',h.open_ms/1000,'unixepoch') AS year,
           strftime('%m',h.open_ms/1000,'unixepoch') AS month
           FROM hot_candles h JOIN markets m ON m.id=h.market_id
           WHERE h.revision>? AND h.revision<=?""" + clause,
        parameters,
    ):
        result.add(Partition(row["exchange"], row["interval"],
                             int(row["year"]), int(row["month"])))
    return result


def _covered_partitions(db):
    """Include even a completely missing hot partition in the coverage audit."""
    result = set()
    for row in db.execute(
        """SELECT m.exchange,c.interval,c.start_ms,c.end_ms
           FROM verified_coverage c JOIN markets m ON m.id=c.market_id"""
    ):
        interval = row["interval"]
        first = month_from_ms(row["start_ms"])
        last = month_from_ms(row["end_ms"] - (1 if interval == "1M" else INTERVAL_MS[interval]))
        while first <= last:
            result.add(Partition(row["exchange"], interval, *first))
            first = next_month(*first)
    return result


def _eligible_empty_partitions(db, config, now_ms):
    """Report empty current/previous segments for known eligible markets."""
    result = set()
    current = month_from_ms(now_ms)
    previous = previous_month(*current)
    for exchange in config.exchanges:
        for interval in config.intervals:
            for year, month in (current, previous):
                part = Partition(exchange, interval, year, month)
                if (year, month) == previous and part.due_ms(config) > now_ms:
                    continue
                start, end = part.bounds
                if db.execute(
                    """SELECT 1 FROM markets WHERE exchange=?
                       AND COALESCE(listing_ms,first_seen_ms)<?
                       AND (ended_ms IS NULL OR ended_ms>?) LIMIT 1""",
                    (exchange, min(end, now_ms), start),
                ).fetchone():
                    result.add(part)
    return result


def _due_compactions(config, now_ms, catalog, candidates):
    return {part for part in candidates
            if part.due_ms(config) <= now_ms
            and not catalog.get(part, {}).get("compacted", False)}


def _hot_tables(db, part, predicate, parameters, batch_rows):
    cursor = db.execute(SELECT_HOT + predicate + ORDER_HOT, (*part.key[:2], *part.bounds, *parameters))
    try:
        while rows := cursor.fetchmany(batch_rows):
            cols = list(zip(*rows))
            yield pa.Table.from_arrays([pa.array(col, type=field.type)
                                        for col, field in zip(cols, PRICE_SCHEMA)],
                                       schema=PRICE_SCHEMA)
    finally:
        cursor.close()


def _parquet_tables(paths):
    for path in paths:
        file = pq.ParquetFile(path)
        try:
            if file.schema_arrow != PRICE_SCHEMA:
                raise ArchiveError(f"unexpected written Parquet schema: {path}")
            for number in range(file.num_row_groups):
                yield file.read_row_group(number)
        finally:
            file.close()


def _verify_stream(expected, actual):
    """Compare the complete ordered value stream, bounded by two row groups."""
    expected, actual = iter(expected), iter(actual)
    def nonempty(iterator):
        return next((table for table in iterator if table.num_rows), None)
    try:
        left, right = nonempty(expected), nonempty(actual)
        while left is not None and right is not None:
            size = min(left.num_rows, right.num_rows)
            if not left.slice(0, size).equals(right.slice(0, size), check_metadata=True):
                raise ArchiveError("written Parquet values/order differ from validated input")
            left = left.slice(size) if left.num_rows > size else nonempty(expected)
            right = right.slice(size) if right.num_rows > size else nonempty(actual)
        if left is not None or right is not None:
            raise ArchiveError("written Parquet row count differs from validated input")
    finally:
        for iterator in (expected, actual):
            close = getattr(iterator, "close", None)
            if close:
                close()


def _write_hot_input(config, db, part, path, predicate, parameters):
    """Stage an exact, immutable copy of selected hot rows from the WAL snapshot."""
    rows = 0
    with pq.ParquetWriter(path, PRICE_SCHEMA, compression="zstd",
                          compression_level=config.compression_level) as writer:
        for table in _hot_tables(db, part, predicate, parameters, config.row_group_rows):
            writer.write_table(table, row_group_size=config.row_group_rows)
            rows += table.num_rows
    _verify_stream(_hot_tables(db, part, predicate, parameters, config.row_group_rows),
                   _parquet_tables([path]))
    return rows


def _connect(config, scratch):
    # Leave configured disk reserve available for SQLite and manifest commits
    # even if a large sort/merge spills to disk.
    spill_mib = max(0, shutil.disk_usage(config.data_directory).free // (1024 ** 2)
                    - config.min_free_mib)
    connection = duckdb.connect(":memory:", config={
        "memory_limit": f"{config.archive_memory_mib}MiB",
        "threads": str(config.archive_threads),
        "preserve_insertion_order": "false",
        "temp_directory": str(scratch / "duckdb-spill"),
        "max_temp_directory_size": f"{spill_mib}MiB",
    })
    connection.execute("SET TimeZone='UTC'")
    return connection


def _parquet_view(connection, name, paths):
    if paths:
        connection.read_parquet([str(path) for path in paths],
                                hive_partitioning=False).create_view(name)
    else:
        connection.register(name, pa.Table.from_batches([], schema=PRICE_SCHEMA))


def _key_join(left, right):
    return " AND ".join(f"{left}.{col}={right}.{col}" for col in KEY_COLUMNS)


def _validate_relation(connection, name, part, high_water, now_ms, config, *, unique_keys_proven=False):
    """Validate canonical rows and exact membership in verified coverage ranges."""
    start, end = (value * 1000 for value in part.bounds)
    settled_us = (now_ms - config.settlement_delay_seconds * 1000) * 1000
    if part.interval in ("1M", "1w"):
        unit = "month" if part.interval == "1M" else "week"
        boundary = f'"Open time"+INTERVAL 1 {unit.upper()}'
        grid = (f"""date_trunc('{unit}',"Open time")<>"Open time" OR
                 ("Close time"<>{boundary}-INTERVAL 1 MILLISECOND AND
                  NOT ("Revision"=0 AND "Close time"={boundary}-INTERVAL 1 SECOND))""")
    else:
        width = INTERVAL_MS[part.interval] * 1000
        grid = (f'epoch_us("Open time") % {width}<>0 OR '
                f'(epoch_us("Close time")<>epoch_us("Open time")+{width}-1000 AND '
                f'NOT ("Revision"=0 AND epoch_us("Close time")=epoch_us("Open time")+{width}-1000000))')
    nulls = " OR ".join(f'"{field.name}" IS NULL' for field in PRICE_SCHEMA)
    bad = connection.execute(
        f"""SELECT 1 FROM {name} WHERE {nulls}
            OR "Instrument id"='' OR "Symbol"='' OR "Lifecycle"<1
            OR "Revision"<0 OR "Revision">?
            OR epoch_us("Open time")<? OR epoch_us("Open time")>=?
            OR epoch_us("Close time")>=? OR {grid}
            OR NOT (isfinite("Open") AND isfinite("High") AND isfinite("Low")
                    AND isfinite("Close") AND isfinite("Volume"))
            OR least("Open","High","Low","Close")<=0 OR "Volume"<0
            OR "High"<greatest("Open","Low","Close") OR "Low">least("Open","High","Close")
            LIMIT 1""",
        (high_water, start, end, settled_us),
    ).fetchone()
    if bad:
        raise ArchiveError(f"invalid numeric, timestamp, lifecycle or revision data in {part.key}")
    if not unique_keys_proven and connection.execute(
        f"""SELECT 1 FROM {name} GROUP BY {', '.join(KEY_COLUMNS)}
            HAVING COUNT(*)>1 LIMIT 1"""
    ).fetchone():
        raise ArchiveError(f"duplicate canonical candle key in {part.key}")
    if connection.execute(
        f"""SELECT 1 FROM {name} c LEFT JOIN verified_ranges v ON v.native_id=c."Instrument id"
            AND v.lifecycle=c."Lifecycle" AND epoch_us(c."Open time")>=v.start_us
            AND epoch_us(c."Open time")<v.end_us WHERE v.native_id IS NULL LIMIT 1"""
    ).fetchone():
        raise ArchiveError(f"candle outside verified coverage in {part.key}")
    return connection.execute(f"SELECT COUNT(*) FROM {name}").fetchone()[0]


def _ordered_tables(connection, relation, config):
    # The relation reader executes lazily, rather than materializing a complete
    # connection.execute() result before the first Arrow batch is consumed.
    query = connection.sql(f"SELECT {ALL_COLUMNS} FROM {relation} ORDER BY {', '.join(ORDER_COLUMNS)}")
    # DuckDB 1.x changed the Arrow reader method name; support both.
    reader = (query.to_arrow_reader(config.row_group_rows) if hasattr(query, "to_arrow_reader")
              else query.fetch_record_batch(config.row_group_rows))
    try:
        for batch in reader:
            yield pa.Table.from_batches([batch]).cast(PRICE_SCHEMA)
    finally:
        reader.close()


def _merge_rows(connection, overlap):
    """Combine validated unique inputs; hot revisions are newer than old rows."""
    # Only the overlapping keys need a replacement. Avoid a full-partition
    # window sort followed by the output sort, which can exhaust DuckDB's cap.
    old_filter = (f"WHERE NOT EXISTS (SELECT 1 FROM hot_delta h WHERE {_key_join('p', 'h')})"
                  if overlap else "")
    connection.execute(f"""CREATE VIEW merged AS
        SELECT {ALL_COLUMNS} FROM previous_rows p {old_filter}
        UNION ALL SELECT {ALL_COLUMNS} FROM hot_delta""")


def _write_generation(connection, relation, part, generation, config, scratch):
    """Write bounded row groups/file sizes and verify every output value before rename."""
    stage_files = []
    writer = None
    file_rows = 0
    try:
        for table in _ordered_tables(connection, relation, config):
            if writer is None or file_rows + table.num_rows > config.max_file_rows:
                if writer is not None:
                    writer.close()
                check_free_space(config)
                number = len(stage_files)
                path = scratch / f"out-{number:04d}.parquet"
                writer = pq.ParquetWriter(
                    path, PRICE_SCHEMA, compression="zstd", compression_level=config.compression_level,
                )
                stage_files.append(path)
                file_rows = 0
            writer.write_table(table, row_group_size=config.row_group_rows)
            file_rows += table.num_rows
    finally:
        if writer is not None:
            writer.close()
    _verify_stream(_ordered_tables(connection, relation, config), _parquet_tables(stage_files))
    result = []
    for number, path in enumerate(stage_files):
        file = pq.ParquetFile(path)
        try:
            rows = file.metadata.num_rows
            min_open = max_open = None
            for batch in file.iter_batches(batch_size=config.row_group_rows, columns=["Open time"]):
                values = pc.min_max(batch.column(0).cast(pa.int64())).as_py()
                min_open = values["min"] if min_open is None else min(min_open, values["min"])
                max_open = values["max"] if max_open is None else max(max_open, values["max"])
        finally:
            file.close()
        relative = str(part.relative_file(generation, number))
        final = safe_file(config.data_directory, relative)
        durable_mkdir(final.parent)
        if final.exists():
            raise ArchiveError(f"generation path already exists: {relative}")
        flush_file(path)
        info = {"path": relative, "size_bytes": path.stat().st_size,
                "sha256": sha256_file(path), "row_count": rows,
                "min_open_us": min_open, "max_open_us": max_open}
        # Stage and output are below the same configured data root. A rename
        # across mount points fails instead of falling back to an unsafe copy.
        os.replace(path, final)
        fsync_directory(final.parent)
        result.append(info)
    return result


def _prepare_partition(config, db, part, old, after_revision, high_water, now_ms,
                       compact, summary, coverage, scratch):
    generation = uuid.uuid4().hex
    scratch.mkdir()
    delta_path = scratch / "hot.parquet"
    delta_rows = _write_hot_input(config, db, part, delta_path,
                                  " AND h.revision>? AND h.revision<=?",
                                  (after_revision, high_water))
    old_files = old["files"] if old else []
    old_count = sum(file["row_count"] for file in old_files)
    old_paths = [check_parquet_file(config.data_directory, file) for file in old_files]
    with _connect(config, scratch) as connection:
        _parquet_view(connection, "hot_delta", [delta_path])
        _parquet_view(connection, "previous_rows", old_paths)
        connection.register("verified_ranges", coverage)
        if _validate_relation(connection, "hot_delta", part, high_water, now_ms, config) != delta_rows:
            raise ArchiveError("hot delta row count changed while staging")
        overlap = 0
        if delta_rows and old_count:
            low, high = connection.execute(
                'SELECT min(epoch_us("Open time")),max(epoch_us("Open time")) FROM hot_delta'
            ).fetchone()
            if any(low <= f["max_open_us"] and high >= f["min_open_us"] for f in old_files):
                overlap = connection.execute(
                    f"SELECT COUNT(*) FROM hot_delta h JOIN previous_rows p ON {_key_join('h', 'p')}"
                ).fetchone()[0]
        rewrite = compact or bool(overlap) or bool(old and old["compacted"])
        if rewrite:
            if _validate_relation(connection, "previous_rows", part, after_revision,
                                  now_ms, config) != old_count:
                raise ArchiveError("old generation row count differs from catalog")
            _merge_rows(connection, overlap)
            expected = old_count + delta_rows - overlap
            count = _validate_relation(connection, "merged", part, high_water, now_ms, config)
            if count != expected:
                raise ArchiveError("canonical merge lost or duplicated a key")
            relation, files = "merged", []
        else:
            count, relation, files = old_count + delta_rows, "hot_delta", list(old_files)
        if count != summary["verified_rows"]:
            raise ArchiveError(f"archive rows do not equal verified coverage in {part.key}: "
                               f"{count} vs {summary['verified_rows']}")
        files.extend(_write_generation(connection, relation, part, generation, config, scratch))
    if sum(f["row_count"] for f in files) != count:
        raise ArchiveError("published file row counts differ from verified coverage")
    return {
        "exchange": part.exchange, "interval": part.interval, "year": part.year, "month": part.month,
        "generation": generation, "compacted": bool(compact or (old and old["compacted"])),
        "row_count": count, "high_water_revision": high_water,
        "coverage": summary, "files": files,
    }


@dataclass(frozen=True)
class PreparedPublication:
    base_snapshot_id: str | None
    manifest: dict
    daily_due_ms: int
    compacted: tuple[Partition, ...]


@dataclass(frozen=True)
class PreparedPrune:
    snapshot_id: str
    high_water: int
    # A candidate's revision cannot change without advancing past high water.
    # Only delete rows still satisfying the exact validated predicate.
    candidates: tuple[tuple[Partition, int, int], ...]
    file_stamps: tuple[tuple[str, int, int], ...]


class ArchivePublisher:
    """Prepare can run in a worker; catalog commit/recovery own the writer."""

    def __init__(self, config, registry):
        self.config = config
        self.registry = registry
        self.root = config.data_directory

    @property
    def manifest_path(self):
        return self.root / "metadata" / "published_manifest.json"

    def _snapshot_path(self, snapshot_id):
        if len(snapshot_id) != 32 or any(c not in "0123456789abcdef" for c in snapshot_id):
            raise ArchiveError("invalid snapshot ID")
        return self.root / "metadata" / "snapshots" / f"{snapshot_id}.json"

    def _verify_files(self, manifest, *, full_hash):
        if manifest["manifest_version"] == TRIM_VERSION:
            validate_trim_manifest(manifest)
        elif manifest["manifest_version"] != MANIFEST_VERSION:
            raise ArchiveError("unsupported published manifest version")
        paths, keys = set(), set()
        for partition in manifest["partitions"]:
            part = Partition(*(partition[k] for k in ("exchange", "interval", "year", "month")))
            if part.key in keys:
                raise ArchiveError("duplicate logical partition in manifest")
            keys.add(part.key)
            reconstructed = (partition.get("reconstructible_rows", 0)
                             if manifest["manifest_version"] == TRIM_VERSION else 0)
            if (sum(file["row_count"] for file in partition["files"]) != partition["row_count"]
                    or partition["row_count"] + reconstructed != partition["coverage"]["verified_rows"]):
                raise ArchiveError("manifest row count differs from files")
            start, end = (ms * 1000 for ms in part.bounds)
            for file in partition["files"]:
                if file["path"] in paths:
                    raise ArchiveError("duplicate file in active manifest")
                # The path may contain an older *fragment* generation, but
                # must match the partition whose active file set references it.
                match = re.search(r"([0-9a-f]{32})-(\d{4,})\.parquet$", file["path"])
                if (not match or str(part.relative_file(match[1], int(match[2]))) != file["path"]
                        or file["row_count"] <= 0 or file["size_bytes"] <= 0
                        or not start <= file["min_open_us"] <= file["max_open_us"] < end
                        or not re.fullmatch(r"[0-9a-f]{64}", file["sha256"])):
                    raise ArchiveError("invalid managed archive file metadata")
                paths.add(file["path"])
                check_parquet_file(self.root, file, full_hash=full_hash)
        if "legacy_preservation" in manifest:
            check_preservation(self.root, manifest["legacy_preservation"], full_hash=full_hash)

    def _publish_manifest(self, manifest):
        content = json_bytes(manifest)
        pinned = self._snapshot_path(manifest["snapshot_id"])
        if pinned.exists():
            if pinned.read_bytes() != content:
                raise ArchiveError("immutable snapshot manifest differs from catalog")
        else:
            atomic_write(pinned, content)
        if not self.manifest_path.exists() or self.manifest_path.read_bytes() != content:
            atomic_write(self.manifest_path, content)

    def recover(self, *, verify_all=False):
        """Finish catalog-committed publications before accepting more maintenance work."""
        manifest = _current_manifest(self.registry.db)
        self._validate_catalog(manifest)
        if manifest is None:
            if self.manifest_path.exists():
                raise ArchiveError("published manifest exists without a committed catalog snapshot")
            return None
        content = json_bytes(manifest)
        stale = not self.manifest_path.exists() or self.manifest_path.read_bytes() != content
        pinned = self._snapshot_path(manifest["snapshot_id"])
        pinned_exists = pinned.exists()
        if pinned_exists and pinned.read_bytes() != content:
            raise ArchiveError("immutable snapshot manifest differs from catalog")
        if verify_all or stale or not pinned_exists:
            self._verify_files(manifest, full_hash=True)
        if stale or not pinned_exists:
            self._publish_manifest(manifest)
        return manifest

    def _validate_catalog(self, manifest, db=None):
        db = self.registry.db if db is None else db
        catalog = _partitions(db)
        expected = {Partition(p["exchange"], p["interval"], p["year"], p["month"]): p
                    for p in manifest["partitions"]} if manifest else {}
        if catalog != expected:
            raise ArchiveError("active partition catalog differs from committed snapshot")
        if manifest and manifest["manifest_version"] == TRIM_VERSION:
            source_id = manifest["htf_trim"]["source_snapshot_id"]
            row = db.execute("SELECT manifest_json FROM archive_snapshots WHERE snapshot_id=?",
                             (source_id,)).fetchone()
            if not row:
                raise ArchiveError("Trim source snapshot missing from catalog")
            source = json.loads(row[0])
            if self._snapshot_path(source_id).read_bytes() != json_bytes(source):
                raise ArchiveError("Trim source immutable manifest differs from catalog")
            validate_trim_manifest(manifest, source)

    def is_due(self, now_ms, *, consolidate=True):
        db = self.registry.db
        state = _state(db)
        daily = latest_refresh_due_ms(now_ms, self.config.timezone, self.config.daily_publication_time)
        if state["last_daily_due_ms"] is None or state["last_daily_due_ms"] < daily:
            return True
        if not consolidate:
            return False
        # Frequent scheduling checks should not deserialize the manifest or
        # repeatedly scan the growing open-month delta.
        catalog = {
            Partition(row["exchange"], row["interval"], row["year"], row["month"]):
                {"compacted": bool(row["compacted"])}
            for row in db.execute("SELECT exchange,interval,year,month,compacted FROM archive_partitions")
        }
        previous = db.execute("SELECT high_water_revision FROM archive_snapshots WHERE snapshot_id=?",
                              (state["current_snapshot_id"],)).fetchone()
        after = previous[0] if previous else 0
        high = db.execute("SELECT revision FROM candle_revision").fetchone()[0]
        year, month = month_from_ms(now_ms)
        current_start = utc_month_bounds(year, month)[0]
        candidates = set(catalog) | _dirty_partitions(db, after, high, before_ms=current_start)
        candidates |= _eligible_empty_partitions(db, self.config, now_ms)
        return bool(_due_compactions(self.config, now_ms, catalog, candidates))

    def prepare(self, now_ms, *, force=False, consolidate=True):
        """Capture a high-water revision without blocking subsequent WAL writes."""
        config = self.config
        durable_mkdir(self.root / "staging")
        check_free_space(config)
        with Registry(config.state_path, read_only=True) as reader:
            db = reader.db
            db.execute("BEGIN")
            try:
                migration = db.execute("SELECT status FROM migration_state WHERE singleton=1").fetchone()
                if migration is not None and migration["status"] != "activated":
                    raise ArchiveError("historical migration must be verified and explicitly activated first")
                state = _state(db)
                previous = _current_manifest(db)
                if previous and previous["manifest_version"] != MANIFEST_VERSION:
                    raise ArchiveError("Read-only HTF trim archive cannot be republished by the live collector")
                self._validate_catalog(previous, db)
                after = previous["high_water_revision"] if previous else 0
                high = db.execute("SELECT revision FROM candle_revision").fetchone()[0]
                catalog = _partitions(db)
                dirty = _dirty_partitions(db, after, high)
                candidates = (set(catalog) | dirty | _covered_partitions(db)
                              | _eligible_empty_partitions(db, config, now_ms))
                monthly = _due_compactions(config, now_ms, catalog, candidates) if consolidate else set()
                daily = latest_refresh_due_ms(now_ms, config.timezone, config.daily_publication_time)
                if not force and not monthly and state["last_daily_due_ms"] is not None and daily <= state["last_daily_due_ms"]:
                    return None
                changed = dirty | monthly | (candidates - set(catalog))
                compactions = []
                output = []
                with tempfile.TemporaryDirectory(prefix="publication-", dir=self.root / "staging") as temp:
                    for index, part in enumerate(sorted(candidates)):
                        summary, ranges = partition_coverage(db, part, now_ms, config)
                        old = catalog.get(part)
                        if part in changed:
                            # Release each partition's spill/delta scratch as
                            # soon as its verified final files are durable.
                            with tempfile.TemporaryDirectory(prefix=f"partition-{index}-", dir=temp) as work:
                                entry = _prepare_partition(config, db, part, old, after, high, now_ms,
                                                           part in monthly, summary, ranges,
                                                           Path(work) / "work")
                            if entry["compacted"]:
                                compactions.append(part)
                        else:
                            if old["row_count"] != summary["verified_rows"]:
                                raise ArchiveError(f"unchanged partition coverage mismatch: {part.key}")
                            entry = {**old, "coverage": summary}
                        output.append(entry)
                manifest = {
                    "manifest_version": MANIFEST_VERSION, "snapshot_id": uuid.uuid4().hex,
                    "created_ms": now_ms, "high_water_revision": high,
                    "schema": [{"name": f.name, "type": str(f.type), "nullable": f.nullable}
                               for f in PRICE_SCHEMA],
                    "partitions": output,
                    "enabled_exchanges": list(config.exchanges), "enabled_intervals": list(config.intervals),
                }
                if previous and "legacy_preservation" in previous:
                    manifest["legacy_preservation"] = previous["legacy_preservation"]
                self._verify_files(manifest, full_hash=False)
                return PreparedPublication(state["current_snapshot_id"], manifest, daily, tuple(compactions))
            finally:
                db.rollback()

    def commit(self, prepared, *, migration_activation=False, offline_trim=False, gap_fill_state=None):
        if prepared is None:
            return self.recover()
        manifest = prepared.manifest
        check_free_space(self.config)
        old = self.recover()
        if (old["snapshot_id"] if old else None) != prepared.base_snapshot_id:
            raise ArchiveError("catalog changed during publication; discard prepared generation")
        if offline_trim:
            if old is None or old["manifest_version"] not in (MANIFEST_VERSION,TRIM_VERSION):
                raise ArchiveError("HTF trim requires a committed v1/v2 PC snapshot")
            validate_trim_manifest(manifest, old)
            if bool(manifest["htf_trim"].get("incremental")) != (gap_fill_state is not None):
                raise ArchiveError("Incremental VM repair must commit its coverage and revision atomically")
        elif manifest["manifest_version"] != MANIFEST_VERSION or (old and old["manifest_version"] != MANIFEST_VERSION):
            raise ArchiveError("Read-only HTF trim archive cannot be published by the live collector")
        if gap_fill_state is not None:
            if migration_activation or old is None:
                raise ArchiveError("VM gap-fill requires an existing PC archive")
            if not offline_trim:
                validate_gap_fill_manifest(manifest, old)
        # Files were value-verified before rename. Check every referenced path
        # still exists before recording the generation.
        self._verify_files(manifest, full_hash=False)
        old_paths = {f["path"] for p in old["partitions"] for f in p["files"]} if old else set()
        for entry in manifest["partitions"]:
            for file in entry["files"]:
                if file["path"] not in old_paths:
                    check_parquet_file(self.root, file)
        with self.registry.transaction():
            db = self.registry.db
            migration = db.execute("SELECT * FROM migration_state WHERE singleton=1").fetchone()
            if migration_activation:
                if (migration is None or migration["status"] != "verified"
                        or not migration["complete_selection"] or old is not None):
                    raise ArchiveError("migration activation requires a complete independently verified stage")
            elif migration is not None and migration["status"] != "activated":
                raise ArchiveError("historical migration has not been activated")
            state = _state(db)
            if state["current_snapshot_id"] != prepared.base_snapshot_id:
                raise ArchiveError("catalog changed during publication; discard prepared generation")
            current_revision = db.execute("SELECT revision FROM candle_revision").fetchone()[0]
            if gap_fill_state is not None:
                if current_revision != old["high_water_revision"]:
                    raise ArchiveError("Unpublished revisions exist before VM gap-fill")
                gap_fill_state(db)
                current_revision = db.execute("SELECT revision FROM candle_revision").fetchone()[0]
                if current_revision != manifest["high_water_revision"]:
                    raise ArchiveError("VM gap-fill did not commit the expected revision")
            if not ((old["high_water_revision"] if old else 0)
                    <= manifest["high_water_revision"] <= current_revision):
                raise ArchiveError("prepared snapshot has an invalid high-water revision")
            db.execute("INSERT INTO archive_snapshots VALUES (?,?,?,?)",
                       (manifest["snapshot_id"], manifest["created_ms"], manifest["high_water_revision"],
                        json_bytes(manifest).decode("utf-8")))
            consolidated = {part.key for part in prepared.compacted}
            for entry in manifest["partitions"]:
                key = tuple(entry[k] for k in ("exchange", "interval", "year", "month"))
                db.execute(
                    """INSERT INTO archive_partitions VALUES (?,?,?,?,?,?,?)
                       ON CONFLICT(exchange,interval,year,month) DO UPDATE SET
                        generation=excluded.generation,compacted=excluded.compacted,
                        metadata_json=excluded.metadata_json""",
                    (*key, entry["generation"], entry["compacted"], json_bytes(entry).decode("utf-8")),
                )
                if key in consolidated:
                    db.execute("INSERT INTO archive_compactions VALUES (?,?,?,?,?,?,?)",
                               (*key, entry["generation"], utc_now_ms(), entry["coverage"]["status"]))
            daily = max(prepared.daily_due_ms, state["last_daily_due_ms"] or prepared.daily_due_ms)
            db.execute("UPDATE archive_state SET current_snapshot_id=?,last_daily_due_ms=? WHERE singleton=1",
                       (manifest["snapshot_id"], daily))
            if migration_activation:
                db.execute("""UPDATE migration_state SET status='activated',baseline_snapshot_id=?
                              WHERE singleton=1""", (manifest["snapshot_id"],))
        # If this fails, the preceding committed generation is recoverable.
        # The old manifest and all its referenced files are still valid.
        self._publish_manifest(manifest)
        return manifest

    def publish(self, now_ms, *, force=False, consolidate=True):
        self.recover()
        return self.commit(self.prepare(now_ms, force=force, consolidate=consolidate))

    def verify_current(self):
        manifest = _current_manifest(self.registry.db)
        self._validate_catalog(manifest)
        if not manifest:
            if self.manifest_path.exists():
                raise ArchiveError("manifest without committed catalog")
            return None
        content = json_bytes(manifest)
        pinned = self._snapshot_path(manifest["snapshot_id"])
        if (not self.manifest_path.exists() or self.manifest_path.read_bytes() != content
                or not pinned.exists() or pinned.read_bytes() != content):
            raise ArchiveError("catalog and published snapshot differ; recover before use")
        self._verify_files(manifest, full_hash=True)
        return manifest

    def status(self):
        db = self.registry.db
        if db.execute("PRAGMA user_version").fetchone()[0] < 2:
            return {"state": "not_initialized"}
        manifest = _current_manifest(db)
        state = _state(db)
        high_water = manifest["high_water_revision"] if manifest else 0
        report = {
            "snapshot_id": manifest["snapshot_id"] if manifest else None,
            "created_ms": manifest["created_ms"] if manifest else None,
            "snapshot_age_seconds": max(0, (utc_now_ms() - manifest["created_ms"]) / 1000)
                                    if manifest else None,
            "high_water_revision": high_water,
            "hot_revision": db.execute("SELECT revision FROM candle_revision").fetchone()[0],
            "hot_rows": db.execute("SELECT COUNT(*) FROM hot_candles").fetchone()[0],
            "unpublished_hot_rows": db.execute("SELECT COUNT(*) FROM hot_candles WHERE revision>?",
                                                (high_water,)).fetchone()[0],
            "free_disk_mib": shutil.disk_usage(self.root).free // (1024 ** 2),
            "last_daily_due_ms": state["last_daily_due_ms"],
            "last_compaction_ms": db.execute("SELECT max(completed_ms) FROM archive_compactions").fetchone()[0],
            "partitions": len(manifest["partitions"]) if manifest else 0,
            "compacted_partitions": sum(bool(p["compacted"]) for p in manifest["partitions"]) if manifest else 0,
            "retained_snapshots": db.execute("SELECT COUNT(*) FROM archive_snapshots").fetchone()[0],
            "rows": sum(p["row_count"] for p in manifest["partitions"]) if manifest else 0,
            "reconstructible_rows": sum(p.get("reconstructible_rows", 0) for p in manifest["partitions"]) if manifest else 0,
            "logical_rows": sum(p["coverage"]["verified_rows"] for p in manifest["partitions"]) if manifest else 0,
            "partial_partitions": [
                {k: p[k] for k in ("exchange", "interval", "year", "month", "coverage")}
                for p in manifest["partitions"] if p["coverage"]["status"] == "partial"
            ] if manifest else [],
            "manifest_current": bool(manifest and self.manifest_path.exists()
                                     and self.manifest_path.read_bytes() == json_bytes(manifest)),
        }
        if db.execute("PRAGMA user_version").fetchone()[0] >= 4:
            stage = db.execute("""SELECT status,complete_selection,created_ms,verified_ms,baseline_snapshot_id
                                  FROM migration_state WHERE singleton=1""").fetchone()
            if stage:
                report["migration"] = dict(stage)
                report["migration"]["report"] = "metadata/migration_report.json"
        return report

    def prepare_prune(self, now_ms):
        """Prove exact key/value/revision matches before authorizing tail eviction."""
        config = self.config
        durable_mkdir(self.root / "staging")
        with Registry(config.state_path, read_only=True) as reader:
            db = reader.db
            db.execute("BEGIN")
            try:
                manifest = _current_manifest(db)
                if manifest is None:
                    return None
                if manifest["manifest_version"] != MANIFEST_VERSION:
                    raise ArchiveError("Read-only HTF trim archive cannot prune hot rows")
                self._validate_catalog(manifest, db)
                content = json_bytes(manifest)
                pinned = self._snapshot_path(manifest["snapshot_id"])
                if (not self.manifest_path.exists() or self.manifest_path.read_bytes() != content
                        or not pinned.exists() or pinned.read_bytes() != content):
                    raise ArchiveError("hot eviction requires a committed published manifest")
                high = manifest["high_water_revision"]
                cutoffs = {
                    interval: now_ms - hours * 3600000 for interval, hours in
                    (("5m", config.hot_5m_hours), ("4h", config.hot_4h_hours),
                     ("other", config.hot_other_hours))
                }
                parts = {Partition(p["exchange"], p["interval"], p["year"], p["month"]): p
                         for p in manifest["partitions"]}
                stale = set()
                for row in db.execute(
                    """SELECT DISTINCT m.exchange,h.interval,
                       strftime('%Y',h.open_ms/1000,'unixepoch') AS year,
                       strftime('%m',h.open_ms/1000,'unixepoch') AS month
                       FROM hot_candles h JOIN markets m ON m.id=h.market_id
                       WHERE h.revision<=? AND h.close_ms < CASE h.interval
                           WHEN '5m' THEN ? WHEN '4h' THEN ? ELSE ? END""",
                    (high, cutoffs["5m"], cutoffs["4h"], cutoffs["other"]),
                ):
                    stale.add(Partition(row["exchange"], row["interval"], int(row["year"]), int(row["month"])))
                candidates = []
                stamps = []
                with tempfile.TemporaryDirectory(prefix="eviction-", dir=self.root / "staging") as temp:
                    for index, part in enumerate(sorted(stale)):
                        if part not in parts:
                            raise ArchiveError("unpublished hot partition cannot be evicted")
                        check_free_space(config)
                        scratch = Path(temp) / f"partition-{index}"
                        scratch.mkdir()
                        cutoff = cutoffs.get(part.interval, cutoffs["other"])
                        hot_path = scratch / "candidate.parquet"
                        count = _write_hot_input(config, db, part, hot_path,
                                                " AND h.revision<=? AND h.close_ms<?",
                                                (high, cutoff))
                        paths = []
                        for info in parts[part]["files"]:
                            path = check_parquet_file(self.root, info)
                            paths.append(path)
                            stat = path.stat()
                            stamps.append((info["path"], stat.st_size, stat.st_mtime_ns))
                        with _connect(config, scratch) as con:
                            _parquet_view(con, "candidate_rows", [hot_path])
                            _parquet_view(con, "published_rows", paths)
                            if con.execute(
                                f"""SELECT 1 FROM (
                                    SELECT {ALL_COLUMNS} FROM candidate_rows EXCEPT ALL
                                    SELECT {ALL_COLUMNS} FROM published_rows) LIMIT 1"""
                            ).fetchone():
                                raise ArchiveError(f"hot eviction value/key mismatch in {part.key}")
                        candidates.append((part, cutoff, count))
                        # Scratch candidate files need not remain until all
                        # partitions have been validated.
                        hot_path.unlink()
                return PreparedPrune(manifest["snapshot_id"], high, tuple(candidates), tuple(stamps))
            finally:
                db.rollback()

    def commit_prune(self, prepared):
        if prepared is None or not prepared.candidates:
            return 0
        with self.registry.transaction():
            db = self.registry.db
            manifest = _current_manifest(db)
            if (not manifest or manifest["snapshot_id"] != prepared.snapshot_id
                    or not self.manifest_path.exists()
                    or self.manifest_path.read_bytes() != json_bytes(manifest)):
                raise ArchiveError("snapshot changed before hot eviction; revalidate candidates")
            for relative, size, modified in prepared.file_stamps:
                stat = safe_file(self.root, relative).stat()
                if (stat.st_size, stat.st_mtime_ns) != (size, modified):
                    raise ArchiveError("archive file changed since hot eviction validation")
            deleted = 0
            for part, cutoff, count in prepared.candidates:
                cursor = db.execute(
                    """DELETE FROM hot_candles WHERE market_id IN
                       (SELECT id FROM markets WHERE exchange=?) AND interval=?
                       AND open_ms>=? AND open_ms<? AND revision<=? AND close_ms<?""",
                    (*part.key[:2], *part.bounds, prepared.high_water, cutoff),
                )
                if cursor.rowcount > count:
                    raise ArchiveError("hot eviction would remove an unverified candle")
                deleted += cursor.rowcount
            return deleted

    def prune_retained(self, now_ms):
        return self.commit_prune(self.prepare_prune(now_ms))
