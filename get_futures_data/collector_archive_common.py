"""Shared UTC partition, schema and verified-file primitives for the archive."""

from dataclasses import dataclass
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import re
import shutil
import tempfile

import pyarrow as pa
import pyarrow.parquet as pq

from futures_common import (
    INTERVAL_MS, ceil_to_candle_boundary, floor_to_candle_boundary,
    settled_candle_end_ms,
)
from collector_state import valid_opening_hints


class ArchiveError(RuntimeError):
    """Publication must stop without advancing the manifest or pruning hot rows."""


def utc_ms(dt):
    return int(dt.timestamp() * 1000)


def month_from_ms(ms):
    date = datetime.fromtimestamp(ms / 1000, timezone.utc)
    return date.year, date.month


def next_month(year, month):
    return (year + 1, 1) if month == 12 else (year, month + 1)


def previous_month(year, month):
    return (year - 1, 12) if month == 1 else (year, month - 1)


def utc_month_bounds(year, month):
    next_year, next_value = next_month(year, month)
    return (utc_ms(datetime(year, month, 1, tzinfo=timezone.utc)),
            utc_ms(datetime(next_year, next_value, 1, tzinfo=timezone.utc)))


@dataclass(frozen=True, order=True)
class Partition:
    exchange: str
    interval: str
    year: int
    month: int

    def __post_init__(self):
        if (not re.fullmatch(r"[a-z0-9_]+", self.exchange)
                or self.interval not in INTERVAL_MS or not 1970 <= self.year < 9999
                or not 1 <= self.month <= 12):
            raise ArchiveError(f"invalid archive partition: {self!r}")

    @property
    def key(self):
        return self.exchange, self.interval, self.year, self.month

    @property
    def bounds(self):
        return utc_month_bounds(self.year, self.month)

    @property
    def grid_bounds(self):
        return tuple(ceil_to_candle_boundary(self.interval, ms) for ms in self.bounds)

    def due_ms(self, config):
        year, month = next_month(self.year, self.month)
        local = datetime.combine(datetime(year, month, 1).date(),
                                 config.monthly_consolidation_time, tzinfo=config.timezone)
        # A configured local time may precede closure in UTC. Never compact
        # the current UTC month or a not-yet-settled last candle.
        return max(utc_ms(local), self.grid_bounds[1] + config.settlement_delay_seconds * 1000,
                   self.bounds[1] + config.settlement_delay_seconds * 1000)

    def relative_file(self, generation, number):
        if not re.fullmatch(r"[0-9a-f]{32}", generation):
            raise ArchiveError("invalid Parquet generation ID")
        base = PurePosixPath("futures", self.exchange, self.interval, f"year={self.year:04d}")
        if self.interval == "4h":
            return base / f"month-{self.month:02d}-{generation}-{number:04d}.parquet"
        return base / f"month={self.month:02d}" / f"part-{generation}-{number:04d}.parquet"


# UTC microseconds preserve integer hot-store timestamps and leave room for the
# original historical timestamp precision in the subsequent migration stage.
PRICE_SCHEMA = pa.schema([
    pa.field("Symbol", pa.string(), nullable=False),
    pa.field("Open time", pa.timestamp("us", tz="UTC"), nullable=False),
    *(pa.field(name, pa.float64(), nullable=False)
      for name in ("Open", "High", "Low", "Close", "Volume")),
    pa.field("Close time", pa.timestamp("us", tz="UTC"), nullable=False),
    pa.field("Instrument id", pa.string(), nullable=False),
    pa.field("Lifecycle", pa.int64(), nullable=False),
    pa.field("Revision", pa.int64(), nullable=False),
])
LEGACY_RAW_SCHEMA = pa.schema([
    pa.field("Symbol", pa.string(), nullable=False),
    pa.field("Open time", pa.timestamp("us", tz="UTC"), nullable=False),
    *(pa.field(name, pa.float64(), nullable=True)
      for name in ("Open", "High", "Low", "Close", "Volume")),
    pa.field("Close time", pa.timestamp("us", tz="UTC"), nullable=False),
])
PRESERVATION_SCHEMA = pa.schema([
    *LEGACY_RAW_SCHEMA,
    pa.field("Source file", pa.string(), nullable=False),
    pa.field("Preservation reason", pa.string(), nullable=False),
])

KEY_COLUMNS = ('"Instrument id"', '"Lifecycle"', '"Open time"')
ORDER_COLUMNS = ('"Symbol"', *KEY_COLUMNS)
ALL_COLUMNS = ", ".join(f'"{field.name}"' for field in PRICE_SCHEMA)


def json_bytes(value):
    return (json.dumps(value, sort_keys=True, ensure_ascii=False, allow_nan=False,
                       separators=(",", ":")) + "\n").encode("utf-8")


def sha256_file(path):
    digest = hashlib.sha256()
    with Path(path).open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def safe_file(root, relative):
    rel = PurePosixPath(relative)
    if (rel.is_absolute() or not rel.parts or rel.parts[0] != "futures"
            or ".." in rel.parts or "\\" in str(relative) or rel.suffix != ".parquet"):
        raise ArchiveError(f"invalid managed file path: {relative!r}")
    root = Path(root).resolve()
    path = root.joinpath(*rel.parts)
    if not path.resolve().is_relative_to(root / "futures"):
        raise ArchiveError(f"managed file escapes archive: {relative}")
    return path


def safe_legacy_file(root, relative):
    rel = PurePosixPath(relative)
    if (rel.is_absolute() or len(rel.parts) < 3 or rel.parts[0] != "legacy"
            or rel.parts[1] not in {"futures", "metadata"} or ".." in rel.parts
            or "\\" in str(relative)):
        raise ArchiveError(f"invalid legacy preservation path: {relative!r}")
    root = Path(root).resolve()
    path = root.joinpath(*rel.parts)
    if not path.resolve().is_relative_to(root / "legacy"):
        raise ArchiveError(f"legacy preservation file escapes archive: {relative}")
    return path


def check_preservation(root, section, *, full_hash=True):
    if section.get("format_version") != 1:
        raise ArchiveError("unsupported legacy preservation version")
    paths = set()
    def check(file, parquet):
        if file["path"] in paths or not re.fullmatch(r"[0-9a-f]{64}", file["sha256"]):
            raise ArchiveError("invalid/duplicate preservation file metadata")
        paths.add(file["path"])
        path = safe_legacy_file(root, file["path"])
        if path.stat().st_size != file["size_bytes"] or (full_hash and sha256_file(path) != file["sha256"]):
            raise ArchiveError(f"legacy preservation file checksum/size mismatch: {file['path']}")
        if parquet and full_hash:
            reader = pq.ParquetFile(path)
            try:
                if reader.schema_arrow != PRESERVATION_SCHEMA or reader.metadata.num_rows != file["row_count"]:
                    raise ArchiveError("legacy preservation Parquet schema/count mismatch")
            finally:
                reader.close()
    for partition in section.get("partitions", []):
        if sum(f["row_count"] for f in partition["files"]) != partition["row_count"]:
            raise ArchiveError("legacy preservation row count mismatch")
        for file in partition["files"]:
            check(file, True)
    for file in section.get("metadata_files", []):
        check(file, False)


def fsync_directory(path):
    # POSIX directory fsync makes a rename durable across power loss. Windows
    # testing exercises atomic replacement; Linux is the production target.
    if os.name == "nt":
        return
    fd = os.open(path, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def durable_mkdir(path):
    path = Path(path)
    if not path.exists():
        durable_mkdir(path.parent)
        path.mkdir(exist_ok=True)
        fsync_directory(path.parent)


def flush_file(path):
    with Path(path).open("r+b") as stream:
        os.fsync(stream.fileno())


def atomic_write(path, content):
    path = Path(path)
    durable_mkdir(path.parent)
    fd, tmp = tempfile.mkstemp(prefix=f".{path.name}-", suffix=".tmp", dir=path.parent)
    try:
        with os.fdopen(fd, "wb") as stream:
            stream.write(content)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(tmp, path)
        fsync_directory(path.parent)
    finally:
        if os.path.exists(tmp):
            os.unlink(tmp)


def check_free_space(config):
    if shutil.disk_usage(config.data_directory).free < config.min_free_mib * 1024 ** 2:
        raise ArchiveError("archive free-disk safety threshold reached")


def check_parquet_file(root, info, *, full_hash=True):
    path = safe_file(root, info["path"])
    try:
        if path.stat().st_size != info["size_bytes"]:
            raise ArchiveError(f"archive file length mismatch: {info['path']}")
        if full_hash and sha256_file(path) != info["sha256"]:
            raise ArchiveError(f"archive file checksum mismatch: {info['path']}")
        if full_hash:
            file = pq.ParquetFile(path)
            try:
                if file.schema_arrow != PRICE_SCHEMA or file.metadata.num_rows != info["row_count"]:
                    raise ArchiveError(f"archive file schema/count mismatch: {info['path']}")
            finally:
                file.close()
    except OSError as exc:
        raise ArchiveError(f"archive file is unavailable: {info['path']}") from exc
    return path


def candle_count(interval, start, end):
    if start >= end:
        return 0
    if interval == "1M":
        sy, sm = month_from_ms(start)
        ey, em = month_from_ms(end)
        return (ey - sy) * 12 + em - sm
    return (end - start) // INTERVAL_MS[interval]


def partition_coverage(db, partition, now_ms, config):
    """Describe verified coverage, independently of the physical file grouping.

    Missing/uncertain lifecycle boundaries are never described as complete.
    A compacted partial month remains repairable in verified_coverage.
    """
    start, end = partition.grid_bounds
    settled = settled_candle_end_ms(partition.interval, now_ms,
                                    settlement_delay_ms=config.settlement_delay_seconds * 1000)
    expected_end = max(start, min(end, settled))
    markets = db.execute("SELECT * FROM markets WHERE exchange=?", (partition.exchange,)).fetchall()
    openings = valid_opening_hints(db, partition.exchange)
    ranges = {}
    rows = db.execute(
        """SELECT m.native_id,m.lifecycle,c.start_ms,c.end_ms
           FROM verified_coverage c JOIN markets m ON m.id=c.market_id
           WHERE m.exchange=? AND c.interval=? AND c.start_ms<? AND c.end_ms>?
           ORDER BY m.native_id,m.lifecycle,c.start_ms""",
        (partition.exchange, partition.interval, end, start),
    )
    for row in rows:
        key = row["native_id"], row["lifecycle"]
        a, b = max(start, row["start_ms"]), min(end, row["end_ms"])
        if (a >= b or floor_to_candle_boundary(partition.interval, a) != a
                or floor_to_candle_boundary(partition.interval, b) != b or b > settled):
            raise ArchiveError(f"invalid or unsettled verified coverage in {partition.key}")
        previous = ranges.setdefault(key, [])
        if previous and previous[-1][1] > a:
            raise ArchiveError(f"overlapping verified coverage in {partition.key}")
        previous.append((a, b))

    entries = [(native_id, lifecycle, a * 1000, b * 1000)
               for (native_id, lifecycle), spans in ranges.items() for a, b in spans]
    verified = sum(candle_count(partition.interval, a, b)
                   for spans in ranges.values() for a, b in spans)
    known_expected, missing, uncertain, gaps = 0, 0, 0, 0
    for m in markets:
        spans = ranges.get((m["native_id"], m["lifecycle"]), ())
        listing = openings.get(m["id"], m["listing_ms"])
        ended = m["ended_ms"]
        # Ended time is an observation, not necessarily the actual last
        # candle. A month containing that boundary remains explicitly partial.
        if ended is not None and ended <= start and not spans:
            continue
        if listing is not None and listing >= end and not spans:
            continue
        if listing is None or (ended is not None and ended < end) or m["status"] == "suspect":
            uncertain += 1
        if listing is None:
            continue
        a = max(start, floor_to_candle_boundary(partition.interval, listing))
        b = expected_end
        if ended is not None:
            b = min(b, ceil_to_candle_boundary(partition.interval, ended))
        if a >= b:
            continue
        known_expected += candle_count(partition.interval, a, b)
        cursor = a
        for x, y in spans:
            x, y = max(x, a), min(y, b)
            if x >= y:
                continue
            if cursor < x:
                missing += candle_count(partition.interval, cursor, x)
                gaps += 1
            cursor = max(cursor, y)
        if cursor < b:
            missing += candle_count(partition.interval, cursor, b)
            gaps += 1
    status = ("partial" if missing or uncertain else
              "complete" if now_ms >= partition.bounds[1] and expected_end == end else "interim")
    if now_ms >= partition.bounds[1] and expected_end < end:
        status = "partial"
    summary = {
        "status": status, "as_of_ms": now_ms, "verified_rows": verified,
        "verified_ranges": len(entries), "verified_markets": len(ranges),
        "known_expected_rows": known_expected, "missing_known_rows": missing,
        "known_gap_ranges": gaps, "uncertain_lifecycles": uncertain,
        "settled_end_ms": expected_end,
        "verified_start_ms": min((a // 1000 for _, _, a, _ in entries), default=None),
        "verified_end_ms": max((b // 1000 for _, _, _, b in entries), default=None),
    }
    # New scheduler records documented unavailability separately from repair
    # and inactive lifecycle gaps. Older schema snapshots still open read-only.
    if db.execute("PRAGMA user_version").fetchone()[0] >= 3:
        gap_summary = {key: {"rows": 0, "ranges": 0} for key in
                       ("repair", "backfill", "unreachable", "inactive")}
        pc_backed = {"rows": 0, "ranges": 0}
        for gap in db.execute(
            """SELECT g.* FROM candle_gaps g
               JOIN markets m ON m.id=g.market_id WHERE m.exchange=? AND g.interval=?
               AND g.start_ms<? AND g.end_ms>?""",
            (partition.exchange, partition.interval, expected_end, start),
        ):
            a, b = max(start, gap["start_ms"]), min(expected_end, gap["end_ms"])
            if a < b:
                key = gap["kind"] if gap["status"] == "pending" else gap["status"]
                gap_summary[key]["rows"] += candle_count(partition.interval, a, b)
                gap_summary[key]["ranges"] += 1
                if "pc_backed" in gap.keys() and gap["pc_backed"]:
                    pc_backed["rows"] += candle_count(partition.interval, a, b)
                    pc_backed["ranges"] += 1
        summary["scheduler_gaps"] = gap_summary
        summary["pc_archive_coverage_in_vm_gaps"] = pc_backed
        if any(value["rows"] for value in gap_summary.values()):
            summary["status"] = "partial"
    schema = pa.schema([
        ("native_id", pa.string()), ("lifecycle", pa.int64()),
        ("start_us", pa.int64()), ("end_us", pa.int64()),
    ])
    columns = list(zip(*entries)) if entries else [(), (), (), ()]
    table = pa.Table.from_arrays([pa.array(col, type=field.type)
                                 for col, field in zip(columns, schema)], schema=schema)
    return summary, table
