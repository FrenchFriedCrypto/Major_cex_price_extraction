"""Catalog the PC migration and query its canonical candles alongside a VM mirror."""

import argparse
from collections import defaultdict
from contextlib import closing, contextmanager
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import re
import sqlite3
import sys
import tempfile
import uuid

import duckdb
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from download_price_history import (
    PUBLISHED_MANIFEST, file_sha256, local_lock, manifest_files, safe_destination, snapshot_relative,
)

REPO = Path(__file__).resolve().parent
sys.path.insert(0, str(REPO / "get_futures_data"))
from collector_archive import _connect, _write_generation
from collector_archive_common import (
    ArchiveError, Partition, PRICE_SCHEMA, atomic_write, candle_count, check_parquet_file,
    json_bytes, month_from_ms,
)
from collector_config import load_config
from collector_migration import check_inventory, fingerprint
from collector_state import Registry
from futures_common import INTERVAL_MS, interprocess_file_lock
from pc_history_coverage import checksum, load_ranges
from htf_trim_format import TRIM_VERSION, physical_manifest, validate_trim_manifest
from retained_file_store import RetainedFileStore, load_retained_index

DEFAULT_BASELINE = REPO / "data/migration-full-20261202"
DEFAULT_MIRROR = REPO / "data/data_vm"
DEFAULT_CATALOG = REPO / "data/pc-history"
FIVE_US = INTERVAL_MS["5m"] * 1000


def read_state(root):
    return sqlite3.connect((root / "metadata/state.sqlite").resolve().as_uri() + "?mode=ro", uri=True)


def coverage_series(db):
    series = {}
    for exchange, symbol, interval, listing, ended, first, a, b in db.execute("""
            SELECT m.exchange,m.symbol,c.interval,l.declared_listing_ms,l.legacy_delisted,
                   l.first_verified_end_ms,c.start_ms,c.end_ms
            FROM verified_coverage c JOIN markets m ON m.id=c.market_id
            JOIN legacy_market_identity l ON l.exchange=m.exchange AND l.symbol=m.symbol
            WHERE m.lifecycle=1 AND m.native_id=l.canonical_native_id
            ORDER BY m.exchange,m.symbol,c.interval,c.start_ms"""):
        item = series.setdefault((exchange, symbol, interval), {
            "exchange": exchange, "symbol": symbol, "interval": interval, "listing_ms": listing,
            "delisted": bool(ended), "first_verified_end_ms": first, "ranges": []})
        item["ranges"].append([a, b])
    return list(series.values())


def published(root, *, allow_trim=False):
    manifest = json.loads((root / PUBLISHED_MANIFEST).read_bytes())
    if manifest != json.loads((root / snapshot_relative(manifest["snapshot_id"])).read_bytes()):
        raise ValueError("Published pointer differs from its immutable manifest")
    manifest_files(physical_manifest(manifest) if allow_trim and
                   manifest.get("manifest_version") == TRIM_VERSION else manifest)
    return manifest


def pc_snapshots(root):
    """Read the current PC archive and the frozen migration used for VM receipts."""
    active = published(root, allow_trim=True)
    with closing(read_state(root)) as db:
        db.execute("BEGIN")
        state = db.execute("SELECT status,verified_ms,baseline_snapshot_id FROM migration_state").fetchone()
        if not state or state[0] != "activated" or state[1] is None or not state[2]:
            raise ValueError("PC baseline must be an independently verified, activated, frozen migration")
        manifest = (active if state[2] == active["snapshot_id"] else
                    json.loads((root / snapshot_relative(state[2])).read_bytes()))
        archived = db.execute("SELECT manifest_json FROM archive_snapshots WHERE snapshot_id=?", (state[2],)).fetchone()
        if not archived or json.loads(archived[0]) != manifest or manifest["high_water_revision"] != 0:
            raise ValueError("PC catalog differs from the frozen migration")
        storage=load_retained_index(root,db)
        if storage:
            frozen_info=storage.get("snapshots",{}).get(state[2],{})
            if (storage.get("frozen_baseline_snapshot_id")!=state[2]
                    or frozen_info.get("manifest_sha256")!=hashlib.sha256(json_bytes(manifest)).hexdigest()):
                raise ValueError("Retained storage index differs from the frozen PC migration")
        trimmed = active.get("manifest_version") == TRIM_VERSION
        if trimmed:
            source_id = active["htf_trim"]["source_snapshot_id"]
            source = db.execute("SELECT manifest_json FROM archive_snapshots WHERE snapshot_id=?",
                                (source_id,)).fetchone()
            recorded = db.execute("SELECT manifest_json FROM archive_snapshots s JOIN archive_state a "
                                  "ON a.current_snapshot_id=s.snapshot_id WHERE s.snapshot_id=?",
                                  (active["snapshot_id"],)).fetchone()
            if not source or not recorded or json.loads(recorded[0]) != active:
                raise ValueError("Trimmed PC snapshot differs from committed catalog")
            source_manifest = json.loads(source[0])
            if source_manifest != json.loads((root / snapshot_relative(source_id)).read_bytes()):
                raise ValueError("Trim source pin differs from committed catalog")
            validate_trim_manifest(active, source_manifest)
        if db.execute("SELECT revision FROM candle_revision WHERE singleton=1").fetchone() == (0,):
            if manifest != active and not (trimmed and source_manifest == manifest):
                raise ValueError("Unexpected publication from frozen migration")
            series = coverage_series(db)
        else:
            pins = []
            for table in ("pc_monthly_reconciliation", "pc_daily_start_reconciliation", "pc_trim_frozen_coverage"):
                if db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,)).fetchone():
                    pin = db.execute(f"SELECT series_json,series_sha256 FROM {table} WHERE baseline=?",
                                     (state[2],)).fetchone()
                    if pin:
                        pins.append(pin)
            if not pins or any(pin != pins[0] for pin in pins):
                raise ValueError("PC archive has no consistent frozen coverage for its migration")
            pinned = pins[0]
            recorded = db.execute("SELECT manifest_json FROM archive_snapshots WHERE snapshot_id=?",
                                  (active["snapshot_id"],)).fetchone()
            if (not pinned or not recorded or json.loads(recorded[0]) != active or
                    active.get("legacy_preservation", {}).get("baseline_snapshot_id") != state[2]):
                raise ValueError("PC publication differs from its recorded migration lineage")
            series = json.loads(pinned[0])
            if checksum(series) != pinned[1]:
                raise ValueError("Frozen PC coverage checksum differs")
    totals = defaultdict(int)
    for s in series:
        totals[s["exchange"], s["interval"]] += sum(candle_count(s["interval"], a, b) for a,b in s["ranges"])
    expected = defaultdict(int)
    for p in manifest["partitions"]:
        expected[p["exchange"], p["interval"]] += p["row_count"]
    if any(totals[k] != expected[k] for k in set(totals) | set(expected)):
        raise ValueError("PC coverage does not match baseline candle counts")
    return active, manifest, series


def accepted_baseline(root):
    _, manifest, series = pc_snapshots(root)
    return manifest, series


def active_snapshot_summary(active):
    counts, physical = defaultdict(int), defaultdict(int)
    for p in active["partitions"]:
        key = f"{p['exchange']}/{p['interval']}"
        counts[key] += p["coverage"]["verified_rows"]
        physical[key] += p["row_count"]
    preservation = active.get("legacy_preservation", {})
    preserved = defaultdict(int)
    for p in preservation.get("partitions", []):
        preserved[f"{p['exchange']}/{p['interval']}"] += p["row_count"]
    return {"snapshot_id": active["snapshot_id"], "rows_by_dataset": dict(counts),
            "physical_rows_by_dataset": dict(physical),
            "reconstructible_rows": sum(counts.values()) - sum(physical.values()),
            "preserved_rows": sum(preserved.values()), "preserved_rows_by_dataset": dict(preserved),
            "discarded_rows": preservation.get("discarded_rows", 0)}


def retired_preservation_record(root, active, baseline_id):
    """Read pinned historical source statistics after explicitly retired Parquet files."""
    if not active:
        return None
    relative = f"legacy/metadata/retired-legacy-futures-{baseline_id}.json"
    item = next((f for f in active.get("legacy_preservation", {}).get("metadata_files", [])
                 if f["path"] == relative), None)
    if item is None:
        return None
    path = safe_destination(root, relative)
    if path.stat().st_size != item["size_bytes"] or file_sha256(path) != item["sha256"]:
        raise ValueError("Retired legacy source statistics differ from committed evidence")
    result = json.loads(path.read_bytes())
    if (result["baseline_snapshot_id"] != baseline_id or result["retired_path"] != "legacy/futures"
            or active["legacy_preservation"]["preserved_rows"] != 0 or not result["permanently_deleted"]):
        raise ValueError("Invalid legacy retirement record")
    return result


def receipt(root):
    manifest, series = accepted_baseline(root)
    # The original baseline remains byte-for-byte verifiable even when
    # an obsolete canonical generation has moved to a verified backup ZIP.
    with RetainedFileStore(root) as store:
        for f in manifest_files(manifest, include_preserved=False):
            store.verify(f)
    doc = {"version": 1, "baseline": manifest["snapshot_id"], "series": series, "sha256": checksum(series)}
    load_ranges(doc)
    return doc, manifest


def restore_snapshot(root, snapshot_id):
    """Restore missing canonical files from indexed ZIPs without switching snapshots."""
    root = Path(root).resolve()
    pinned = safe_destination(root, snapshot_relative(snapshot_id))
    state = root / "metadata/state.sqlite"
    if not state.is_file():
        raise ArchiveError("Missing PC archive catalog")
    with (
        interprocess_file_lock(state.with_suffix(".writer.lock"), timeout_seconds=0),
        interprocess_file_lock(root / "metadata/.snapshot-retirement.lock", timeout_seconds=0),
        Registry(state, read_only=True) as registry,
    ):
        index = load_retained_index(root, registry.db)
        if not index or snapshot_id not in index["snapshots"]:
            raise ArchiveError("Snapshot is not registered in the committed retained storage index")
        row = registry.db.execute("SELECT manifest_json FROM archive_snapshots WHERE snapshot_id=?",
                                  (snapshot_id,)).fetchone()
        if not row:
            raise ArchiveError("Retained snapshot is absent from the catalog")
        manifest = json.loads(row[0])
        raw = json_bytes(manifest)
        if (manifest["snapshot_id"] != snapshot_id or pinned.read_bytes() != raw
                or hashlib.sha256(raw).hexdigest() != index["snapshots"][snapshot_id]["manifest_sha256"]):
            raise ArchiveError("Retained snapshot differs from immutable catalog")
        if manifest["manifest_version"] == TRIM_VERSION:
            manifest = physical_manifest(manifest)
        manifest_files(manifest, include_preserved=False)
        restored = 0
        with RetainedFileStore(root, index) as store:
            for p in manifest["partitions"]:
                part = Partition(p["exchange"], p["interval"], p["year"], p["month"])
                for info in p["files"]:
                    relative = info["path"]
                    match = re.search(r"([0-9a-f]{32})-(\d{4,})\.parquet$", relative)
                    path = safe_destination(root, relative)
                    if (not match or part.relative_file(match[1], int(match[2])).as_posix() != relative
                            or path.resolve() != path):
                        raise ArchiveError(f"Unsafe generation target: {relative}")
                    if path.exists():
                        store.verify(info)
                    else:
                        store.copy_to(info, path)
                        restored += 1
        return restored


def binance_inventory(directory):
    """Read Binance futures candles and lifecycle archives from their native schema."""
    rows = []
    for path in sorted(directory.glob("klines_*.duckdb")):
        stamp = fingerprint(path)
        settings = {"threads": 3, "memory_limit": "512MiB", "preserve_insertion_order": "false"}
        with duckdb.connect(str(path), read_only=True, config=settings) as db:
            db.execute("BEGIN")
            version, interval = db.execute("SELECT schema_version,timeframe FROM schema_metadata").fetchone()
            if version != 2 or path.name != binance_filename(interval):
                raise ValueError(f"Unexpected Binance schema version or timeframe in {path}")
            symbols = [{"symbol": s, "rows": n, "first_open_utc": a.isoformat()+"Z",
                        "last_open_utc": b.isoformat()+"Z"} for s,n,a,b in db.execute(
                            "SELECT symbol,count(*),min(open_time),max(open_time) "
                            "FROM candles GROUP BY symbol ORDER BY symbol").fetchall()]
            archived = [{"symbol": s, "lifecycle_id": lifecycle, "class": category,
                         "research_ready": ready, "rows": n, "first_open_utc": a.isoformat()+"Z",
                         "last_open_utc": b.isoformat()+"Z"}
                        for s,lifecycle,category,ready,n,a,b in db.execute("""
                            SELECT exchange_symbol,lifecycle_id,record_class,is_research_ready,
                                   count(*),min(open_time),max(open_time)
                            FROM lifecycle_archive_candles GROUP BY ALL ORDER BY 1,2,3,4""").fetchall()]
        if fingerprint(path) != stamp:
            raise ValueError(f"Binance source changed during inventory: {path}")
        populations = symbols + archived
        rows.append({"key": "binance/"+interval, "source": str(path), "storage": "source_duckdb",
                     "parquet_status": "planned", "fingerprint": stamp, "symbols": symbols,
                     "archived_lifecycles": archived, "source_symbols": len({s["symbol"] for s in populations}),
                     "source_rows": sum(s["rows"] for s in populations),
                     "archived_rows": sum(s["rows"] for s in archived),
                     "first_open_utc": min((s["first_open_utc"] for s in populations), default=None),
                     "last_open_utc": max((s["last_open_utc"] for s in populations), default=None)})
    if not rows:
        raise ValueError(f"No Binance futures databases found at {directory}")
    return rows


def binance_filename(interval):
    from futures_common import INTERVAL_MS
    if interval not in INTERVAL_MS:
        raise ValueError(f"Unknown Binance interval {interval!r}")
    return "klines_" + ("1mo" if interval == "1M" else interval) + ".duckdb"


def registered_binance(output):
    path = output / "catalog.json"
    if path.is_file():
        value = json.loads(path.read_bytes()).get("binance_source")
        if value:
            return Path(value)
    return None


def catalog(root, output, binance=None, mirror=DEFAULT_MIRROR):
    root = root.resolve()
    report = json.loads((root / "metadata/migration_report.json").read_bytes())
    inventory = report["inventory"]
    check_inventory(inventory)
    active = None
    if report["status"] == "activated":
        active, _, series = pc_snapshots(root)
    else:
        with closing(read_state(root)) as db:
            series = coverage_series(db)
    retirement = retired_preservation_record(root, active, report["baseline_snapshot_id"])
    by_dataset = defaultdict(list)
    for s in series:
        by_dataset[s["exchange"] + "/" + s["interval"]].append(s)
    parts = defaultdict(list)
    for part in report["partitions"]:
        parts["/".join(part["partition"][:2])].append(part)
    rows = []
    inputs = {d["key"]: d["files"] for d in inventory["datasets"]}
    for d in report["datasets"]:
        key = d["key"]
        opens = []
        exceptions = defaultdict(int)
        for part in parts[key]:
            for f in part["verified_files"]:
                opens.extend(datetime.fromtimestamp(f[n] / 1000000, timezone.utc)
                             for n in ("min_open_us", "max_open_us"))
            for f in ([] if retirement else part["preservation_files"]):
                with pq.ParquetFile(safe_destination(root, f["path"])) as pf:
                    for batch in pf.iter_batches(batch_size=65536, columns=["Symbol", "Open time"]):
                        if batch.num_rows:
                            bounds = pc.min_max(batch.column("Open time")).as_py()
                            opens.extend((bounds["min"], bounds["max"]))
                            for group in pc.value_counts(batch.column("Symbol")).to_pylist():
                                exceptions[group["values"]] += group["counts"]
        if retirement and d["preserved_rows"]:
            historical = retirement["historical_preservation_statistics"][key]
            if historical["row_count"] != d["preserved_rows"]:
                raise ValueError(f"Retired preservation row count differs for {key}")
            exceptions.update(historical["rows_by_symbol"])
            opens.extend(datetime.fromisoformat(historical[k]) for k in ("first_open_utc", "last_open_utc"))
        r = by_dataset[key]
        symbols = {s["symbol"] for s in r} | exceptions.keys()
        if sum(exceptions.values()) != d["preserved_rows"]:
            raise ValueError(f"Preserved row totals differ for {key}")
        rows.append({**d, "first_open_utc": min(opens).isoformat() if opens else None,
                     "last_open_utc": max(opens).isoformat() if opens else None,
                     "source_symbols": len(symbols), "preserved_rows_by_symbol": dict(exceptions),
                     "input_bytes": sum(f["fingerprint"]["file"]["size"] for f in inputs[key]),
                     "wal_bytes": sum((f["fingerprint"].get("wal") or {}).get("size", 0) for f in inputs[key]),
                     "canonical_symbols": len(r), "contiguous_ranges": sum(len(s["ranges"]) for s in r)})
    doc = {"cataloged_utc": datetime.now(timezone.utc).isoformat(), "status": report["status"],
           "baseline_snapshot_id": report["baseline_snapshot_id"],
           "baseline_verified_ms": report["verified_ms"], "staged_capture_ms": report["created_ms"],
           "canonical_range_unit": "UTC epoch milliseconds, inclusive start and exclusive end",
           "source": inventory["source_root"], "files": inventory["datasets"], "datasets": rows,
           "preservation_reasons": report["preservation_reasons"], "canonical_coverage": series}
    lines = ["# Local futures history", "", f"Source directory `{inventory['source_root']}`",
             "", f"The migration is **{report['status']}**. "
             f"The {len(rows)} datasets contain {report['source_rows']:,} rows, including "
             f"{report['verified_rows']:,} canonical candles and {report['preserved_rows']:,} preserved rows. "
             "Dates are observed UTC candle opens across all source rows. "
             "Each symbol can have gaps. The JSON catalog records exact half-open canonical ranges in epoch milliseconds.",
             "", "| Exchange / interval | First open (UTC) | Last open (UTC) | Source rows | Canonical | Preserved | Symbols (canonical / source) | Ranges |",
             "|---|---|---|---:|---:|---:|---:|---:|"]
    for r in rows:
        lines.append(f"| {r['key']} | {(r['first_open_utc'] or '')[:19]} | {(r['last_open_utc'] or '')[:19]} | "
                     f"{r['source_rows']:,} | {r['verified_rows']:,} | {r['preserved_rows']:,} | "
                     f"{r['canonical_symbols']:,} / {r['source_symbols']:,} | {r['contiguous_ranges']:,} |")
    binance = binance or registered_binance(output)
    if binance:
        extra = binance_inventory(binance.resolve())
        doc["binance_source"] = str(binance.resolve())
        lines += ["", "## Binance futures in DuckDB", "", f"Source directory `{binance.resolve()}`.",
                  "These source rows can be queried directly. Their Parquet migration is planned. "
                  "The VM coverage receipt covers the activated Parquet baseline.",
                  "", "| Interval | First UTC open | Last UTC open | Symbols | Source rows | Archived lifecycle rows included |",
                  "|---|---|---|---:|---:|---:|"]
        for r in extra:
            lines.append(f"| {r['key']} | {(r['first_open_utc'] or '')[:19]} | {(r['last_open_utc'] or '')[:19]} | "
                         f"{r['source_symbols']:,} | {r['source_rows']:,} | {r['archived_rows']:,} |")
        rows.extend(extra)
    doc["source_rows"] = sum(r["source_rows"] for r in rows)
    lines[2:2] = [f"The inventory covers **{len(rows)} exchange/interval datasets** "
                   f"with **{doc['source_rows']:,} source rows**.", "", "## Four-exchange Parquet migration", ""]
    if active and active["snapshot_id"] != report["baseline_snapshot_id"]:
        doc["active_pc_snapshot"] = active_snapshot_summary(active)
        active_total = sum(doc["active_pc_snapshot"]["rows_by_dataset"].values())
        lines += ["", "## Current PC archive", "",
                  f"Snapshot `{active['snapshot_id']}` contains {active_total:,} logical canonical candles, "
                  f"including {active_total-report['verified_rows']:,} added since migration. "
                  "The migration table and VM receipt describe the original baseline."]
        if doc["active_pc_snapshot"]["reconstructible_rows"]:
            lines += [f"{doc['active_pc_snapshot']['reconstructible_rows']:,} candles are reconstructed from 5m; "
                      "the remaining logical candles are stored physically. The frozen baseline remains protected."]
        if doc["active_pc_snapshot"]["discarded_rows"]:
            lines += ["", f"The active preservation set retains {doc['active_pc_snapshot']['preserved_rows']:,} rows; "
                      f"{doc['active_pc_snapshot']['discarded_rows']:,} original legacy rows have been explicitly discarded "
                      "from the active archive. " + ("The original legacy Parquet generations have been permanently retired; historical migration statistics are pinned in the retirement receipt. Raw DuckDB sources remain available." if retirement else "The frozen migration remains intact.")]
    if active:
        storage=load_retained_index(root)
        if storage:
            doc["retained_canonical_storage"]={
                "storage_id":storage["storage_id"],
                "frozen_baseline_snapshot_id":storage["frozen_baseline_snapshot_id"],
                "backup_files":len(storage["files"]),
                "backup_bytes":sum(f["size_bytes"] for f in storage["files"].values()),
                "backups":storage["backups"],
            }
            lines += ["", "## Retained canonical generations", "",
                      f"{len(storage['files']):,} obsolete immutable files are recoverable from verified backup ZIPs. "
                      "The frozen baseline ID and receipt remain unchanged; restore a retained snapshot before use as a local physical dataset."]
    if retirement:
        doc["legacy_futures_retirement"] = {k: retirement[k] for k in ("baseline_snapshot_id", "retired_path", "deleted_file_count", "deleted_bytes", "permanently_deleted", "source_root", "source_files_verified")}
    vm_inventory = output / "vm-inventory.json"
    if (mirror / PUBLISHED_MANIFEST).is_file():
        current = published(mirror)
        datasets = defaultdict(lambda: {"rows": 0, "files": 0, "partial_partitions": 0})
        for p in current["partitions"]:
            stats = datasets[p["exchange"] + "/" + p["interval"]]
            stats["rows"] += p["row_count"]
            stats["files"] += len(p["files"])
            stats["partial_partitions"] += int(p["coverage"]["status"] == "partial")
        vm = {"snapshot_id": current["snapshot_id"], "created_ms": current["created_ms"],
              "revision": current["high_water_revision"], "datasets": dict(datasets)}
        location = "Local VM mirror"
    elif vm_inventory.is_file():
        vm = json.loads(vm_inventory.read_bytes())
        location = "Remote inventory at last inspection"
    else:
        vm = None
    if vm:
        doc["vm_snapshot"] = {"location": location, **vm}
        created = datetime.fromtimestamp(vm["created_ms"] / 1000, timezone.utc).isoformat()
        lines += ["", "## VM snapshot", "", f"{location}. Snapshot `{vm['snapshot_id']}` published {created}. "
                  "These counts can overlap the PC inventory. The combined reader resolves overlaps at query time.",
                  "", "| Exchange / interval | Published rows | Files | Partial partitions |", "|---|---:|---:|---:|"]
        for k, v in sorted(vm["datasets"].items()):
            lines.append(f"| {k} | {v['rows']:,} | {v['files']:,} | {v['partial_partitions']:,} |")
    atomic_write(output / "catalog.json", json_bytes(doc))
    atomic_write(output / "CATALOG.md", ("\n".join(lines) + "\n").encode())
    return rows


def parquet_sql(root, files):
    paths = [safe_destination(root, f["path"]) for f in files]
    if any(not p.is_file() for p in paths):
        raise ValueError("A manifest-referenced canonical file is missing")
    literals = ",".join("'" + p.as_posix().replace("'", "''") + "'" for p in paths)
    return f"SELECT * FROM read_parquet([{literals}], hive_partitioning=false)"


def _reconstruction_grid(interval):
    """DuckDB expressions for the UTC bucket, end and distinct aligned 5m opens."""
    day_us = INTERVAL_MS["1d"] * 1000
    if interval == "1M":
        step = "1 month"
        bucket = "epoch_us(date_trunc('month', make_timestamp(ts)))"
        end = "epoch_us(make_timestamp(k.start_us) + INTERVAL '1 month')"
        max_slots = 31 * day_us // FIVE_US
    else:
        width = INTERVAL_MS[interval] * 1000
        step = f"{width} microseconds"
        # Weeks start on Monday, three days before the Unix epoch.
        offset = 3 * day_us if interval == "1w" else 0
        bucket = f"(((ts + {offset}) // {width}) * {width} - {offset})"
        end = f"(k.start_us + {width})"
        max_slots = width // FIVE_US
    # A duplicate must never compensate for a missing slot in the same window.
    slot = f"((ts - {bucket}) // {FIVE_US})"
    bits = (f"bit_or(1::UBIGINT << {slot})" if max_slots <= 64 else
            f"bitstring_agg(CAST({slot} AS INTEGER), 0, {max_slots - 1})")
    slots = f"bit_count({bits} FILTER (WHERE ts % {FIVE_US} = 0))"
    return step, bucket, end, slots


def reconstructed_partition_sql(root, manifest, part):
    """Recreate only explicitly omitted keys, without filling existing gaps.

    Ranges preserve symbol, lifecycle, revision and the original close-time
    convention; price and volume come from the pinned 5m generation.
    """
    tf = part["interval"]
    # A weekly or three-day range can extend into the following UTC month.
    ranges = part["reconstruction_ranges"]
    first = month_from_ms(min(r[-2] for r in ranges) // 1000)
    last = month_from_ms((max(r[-1] for r in ranges) - 1) // 1000)
    five = [f for p in manifest["partitions"]
            if (p["exchange"], p["interval"]) == (part["exchange"], "5m")
            and first <= (p["year"], p["month"]) <= last for f in p["files"]]
    if not five:
        raise ValueError("HTF reconstruction has no pinned 5m files")
    def literal(v):
        return "'" + v.replace("'", "''") + "'" if isinstance(v, str) else str(v)
    values = ",".join("(" + ",".join(map(literal, r)) + ")" for r in ranges)
    step, bucket, end, slots = _reconstruction_grid(tf)
    # Aggregate each month once, then join exact original key membership.
    # The apply verification proves these windows; also fail on missing windows
    # instead of emitting a partial candle if files are no longer intact.
    return f"""
        WITH spans(id,lifecycle,symbol,revision,offset_us,begin_us,end_us) AS (VALUES {values}),
        keys AS (
            SELECT id,lifecycle,symbol,revision,offset_us,epoch_us(g.ts) AS start_us
            FROM spans, LATERAL generate_series(make_timestamp(begin_us),
                make_timestamp(end_us)-INTERVAL 1 MICROSECOND, INTERVAL '{step}') g(ts)
        ), lower_rows AS (
            SELECT "Instrument id" AS id,"Lifecycle" AS lifecycle,
                   epoch_us("Open time") AS ts,"Open" AS o,"High" AS h,
                   "Low" AS l,"Close" AS c,"Volume" AS v
            FROM ({parquet_sql(root, five)})
            WHERE "Open time" >= (SELECT make_timestamptz(min(begin_us)) FROM spans)
              AND "Open time" < (SELECT make_timestamptz(max(end_us)) FROM spans)
              AND ("Instrument id","Lifecycle") IN (SELECT id,lifecycle FROM spans)
        ), buckets AS (
            SELECT id,lifecycle,{bucket} AS start_us,count(*) AS n,
                   {slots} AS slots,
                   arg_min(o,ts) AS o,max(h) AS h,min(l) AS l,arg_max(c,ts) AS c,fsum(v) AS v
            FROM lower_rows GROUP BY 1,2,3
        )
        SELECT k.symbol AS "Symbol",make_timestamptz(k.start_us) AS "Open time",
               b.o AS "Open",
               b.h AS "High", b.l AS "Low", b.c AS "Close", b.v AS "Volume",
               make_timestamptz({end}-k.offset_us) AS "Close time",
               k.id AS "Instrument id",k.lifecycle::BIGINT AS "Lifecycle",k.revision::BIGINT AS "Revision"
        FROM keys k LEFT JOIN buckets b USING(id,lifecycle,start_us)
        WHERE CASE WHEN coalesce(b.n=({end}-k.start_us)//{FIVE_US} AND b.n=b.slots,false)
                    THEN true ELSE error('Invalid pinned 5m coverage for omitted HTF candle') END
    """


def _bind_trimmed_history(db, baseline, mirror, base, remote, exchange, interval):
    local = {(p["year"], p["month"]): p for p in base["partitions"]
             if (p["exchange"], p["interval"]) == (exchange, interval)
             and (p["files"] or p.get("reconstruction_ranges"))}
    vm = {(p["year"], p["month"]): p["files"] for p in (remote or {}).get("partitions", [])
          if (p["exchange"], p["interval"]) == (exchange, interval) and p["files"]}
    origin = base.get("legacy_preservation", {}).get("baseline_snapshot_id", base["snapshot_id"])
    same_origin = remote and remote.get("legacy_preservation", {}).get("baseline_snapshot_id") == origin
    if same_origin:
        local = {month: p for month, p in local.items() if p["high_water_revision"] > 0}
    aliases = {}
    if remote and local:
        path = safe_destination(mirror, f"metadata/pc-aliases/{remote['snapshot_id']}.json")
        if path.is_file():
            doc = json.loads(path.read_bytes())
            if (doc["baseline"], doc["snapshot"]) == (origin, remote["snapshot_id"]):
                aliases = {s: n for ex,s,n in doc["rows"] if ex == exchange}
    if aliases:
        db.register("pc_aliases", pa.table({"legacy": list(aliases), "native": list(aliases.values())}))
    queries = []
    for month in sorted(local.keys() | vm.keys()):
        p, new = local.get(month), vm.get(month)
        old_sql = []
        if p:
            if p["files"]:
                old_sql.append(parquet_sql(baseline, p["files"]))
            if p.get("reconstruction_ranges"):
                old_sql.append("(" + reconstructed_partition_sql(baseline, base, p) + ")")
        pc = " UNION ALL ".join(old_sql)
        if pc and same_origin:
            pc = f'SELECT * FROM ({pc}) WHERE "Revision">0'
        if pc and aliases:
            pc = (f'SELECT pc.* REPLACE (coalesce(a.native, pc."Instrument id") AS "Instrument id") '
                  f'FROM ({pc}) pc LEFT JOIN pc_aliases a ON pc."Instrument id"=a.legacy')
        if pc and new:
            vm_sql = parquet_sql(mirror, new)
            queries.append(f'SELECT pc.* FROM ({pc}) pc ANTI JOIN ({vm_sql}) vm '
                           f'USING ("Instrument id","Lifecycle","Open time") UNION ALL {vm_sql}')
        elif pc:
            queries.append(pc)
        elif new:
            queries.append(parquet_sql(mirror, new))
    if not queries:
        db.register("empty_candles", pa.Table.from_batches([], schema=PRICE_SCHEMA))
        queries.append("SELECT * FROM empty_candles")
    db.execute("CREATE OR REPLACE TEMP VIEW candles AS " + " UNION ALL ".join(queries))
    return 0


def history_view(db, baseline, mirror, exchange, interval):
    """Bind one logical dataset to the current immutable local and mirrored file sets."""
    baseline, mirror = baseline.resolve(), mirror.resolve()
    base, _, _ = pc_snapshots(baseline)
    remote = None
    if (mirror / PUBLISHED_MANIFEST).exists():
        remote = published(mirror)
    elif (mirror / ".price-history-sync.json").exists():
        raise ValueError("VM mirror contains legacy files. Convert it separately before combining archives.")
    _bind_history(db, baseline, mirror, base, remote, exchange, interval)


def _bind_history(db, baseline, mirror, base, remote, exchange, interval, *, build=False):
    if base.get("manifest_version") == TRIM_VERSION and any(
            p.get("reconstruction_ranges") and (p["exchange"],p["interval"]) == (exchange,interval)
            for p in base["partitions"]):
        # Existing consolidation cache keys describe physical inputs only.
        # Never reuse/materialize a cache on the basis of those keys.
        return 0 if build else _bind_trimmed_history(db, baseline, mirror, base, remote, exchange, interval)
    def months(manifest):
        return {(p["year"], p["month"]): p["files"] for p in (manifest or {}).get("partitions", [])
                if (p["exchange"], p["interval"]) == (exchange, interval) and p["files"]}
    local, vm = months(base), months(remote)
    origin = base.get("legacy_preservation", {}).get("baseline_snapshot_id", base["snapshot_id"])
    same_origin = remote and remote.get("legacy_preservation", {}).get("baseline_snapshot_id") == origin
    if same_origin:
        changed = {(p["year"], p["month"]) for p in base["partitions"]
                   if (p["exchange"], p["interval"]) == (exchange, interval) and p["high_water_revision"] > 0}
        local = {month: files for month, files in local.items() if month in changed}
    aliases = {}
    if remote and local:
        path = safe_destination(mirror, f"metadata/pc-aliases/{remote['snapshot_id']}.json")
        if path.is_file():
            doc = json.loads(path.read_bytes())
            if (doc["baseline"], doc["snapshot"]) == (origin, remote["snapshot_id"]):
                aliases = {s: n for ex, s, n in doc["rows"] if ex == exchange}
    if aliases:
        db.register("pc_aliases", pa.table({"legacy": list(aliases), "native": list(aliases.values())}))
    def pc_sql(files):
        sql = parquet_sql(baseline, files)
        if same_origin:
            sql = f'SELECT * FROM ({sql}) WHERE "Revision">0'
        if aliases:
            sql = (f'SELECT pc.* REPLACE (coalesce(a.native, pc."Instrument id") AS "Instrument id") '
                   f'FROM ({sql}) pc LEFT JOIN pc_aliases a ON pc."Instrument id"=a.legacy')
        return sql
    queries, only_local, all_vm = [], [], []
    consolidated = 0
    cache = safe_destination(mirror, "metadata/pc-consolidated")
    for month in sorted(local.keys() | vm.keys()):
        old, new = local.get(month, []), vm.get(month, [])
        new_hashes = {f["sha256"] for f in new}
        old = [f for f in old if f["sha256"] not in new_hashes]
        if old and new:
            part = Partition(exchange, interval, *month)
            signature = checksum([2 if same_origin else 1, part.key, [f["sha256"] for f in old],
                                  [f["sha256"] for f in new], aliases])
            marker = cache / "partitions" / (signature + ".json")
            if marker.is_file():
                files = json.loads(marker.read_bytes())
                if build:
                    for f in files:
                        check_parquet_file(cache, f)
                queries.append(parquet_sql(cache, files))
                continue
            remote_sql = parquet_sql(mirror, new)
            merged = (f'SELECT pc.* FROM ({pc_sql(old)}) pc ANTI JOIN '
                      f'({remote_sql}) vm USING ("Instrument id","Lifecycle","Open time") '
                      f'UNION ALL {remote_sql}')
            if build:
                for root, files in ((baseline, old), (mirror, new)):
                    for f in files:
                        check_parquet_file(root, f)
                db.execute("CREATE OR REPLACE TEMP TABLE pc_month AS " + merged)
                if db.execute('SELECT 1 FROM pc_month GROUP BY "Instrument id","Lifecycle","Open time" '
                              'HAVING count(*)>1 LIMIT 1').fetchone():
                    raise ValueError(f"Ambiguous instruments in combined partition {part.key}")
                with tempfile.TemporaryDirectory(dir=cache) as scratch:
                    files = _write_generation(db, "pc_month", part, uuid.uuid4().hex, build, Path(scratch))
                atomic_write(marker, json_bytes(files))
                consolidated += 1
                queries.append(parquet_sql(cache, files))
            else:
                queries.append(merged)
        else:
            only_local.extend(old)
            all_vm.extend(new)
    if only_local:
        queries.append(pc_sql(only_local))
    if all_vm:
        queries.append(parquet_sql(mirror, all_vm))
    if not queries:
        db.register("empty_candles", pa.Table.from_batches([], schema=PRICE_SCHEMA))
        queries.append("SELECT * FROM empty_candles")
    db.execute("CREATE OR REPLACE TEMP VIEW candles AS " + " UNION ALL ".join(queries))
    return consolidated


def consolidate(baseline, mirror):
    """Materialize only mixed-source UTC months. Immutable inputs identify reusable output."""
    baseline, mirror = baseline.resolve(), mirror.resolve()
    base, _, _ = pc_snapshots(baseline)
    if not (mirror / PUBLISHED_MANIFEST).is_file():
        return 0
    remote = published(mirror)
    if remote.get("legacy_preservation", {}).get("baseline_snapshot_id") == base["snapshot_id"]:
        return 0
    series = {(p["exchange"], p["interval"]) for p in remote["partitions"] if p["files"]}
    series &= {(p["exchange"], p["interval"]) for p in base["partitions"] if p["files"]}
    cache = safe_destination(mirror, "metadata/pc-consolidated")
    cfg = REPO / "data/migration-verification.toml"
    if not cfg.is_file():
        cfg = REPO / "get_futures_data/collector.toml"
    config = load_config(cfg, data_directory=cache)
    with local_lock(cache), tempfile.TemporaryDirectory(dir=cache) as scratch, _connect(config, Path(scratch)) as db:
        return sum(_bind_history(db, baseline, mirror, base, remote, ex, interval, build=config)
                   for ex, interval in sorted(series))


@contextmanager
def open_history(exchange, interval, *, baseline=DEFAULT_BASELINE, mirror=DEFAULT_MIRROR, binance_source=None):
    """Expose the same eight UTC OHLCV fields in prices for every registered exchange."""
    if exchange == "binance":
        directory = binance_source or registered_binance(DEFAULT_CATALOG)
        if directory is None:
            raise ValueError("Register the Binance futures source with the catalog command first")
        with duckdb.connect(str(directory / binance_filename(interval)), read_only=True) as db:
            if db.execute("SELECT timeframe FROM schema_metadata").fetchone() != (interval,):
                raise ValueError("Binance database timeframe differs from query")
            db.execute("SET TimeZone='UTC'")
            db.execute("""CREATE TEMP VIEW prices AS SELECT symbol AS "Symbol",
                open_time AT TIME ZONE 'UTC' AS "Open time", open AS "Open", high AS "High",
                low AS "Low", close AS "Close", volume AS "Volume",
                close_time AT TIME ZONE 'UTC' AS "Close time" FROM candles""")
            yield db
    else:
        with duckdb.connect() as db:
            db.execute("SET TimeZone='UTC'")
            history_view(db, baseline, mirror, exchange, interval)
            db.execute("""CREATE TEMP VIEW prices AS SELECT "Symbol","Open time","Open","High",
                "Low","Close","Volume","Close time" FROM candles""")
            yield db


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--baseline", type=Path, default=DEFAULT_BASELINE)
    parser.add_argument("--mirror", type=Path, default=DEFAULT_MIRROR)
    parser.add_argument("--binance-source", type=Path,
                        help="Directory containing Binance futures klines_*.duckdb files")
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("consolidate")
    restore = sub.add_parser("restore-snapshot", help="Restore missing canonical files from retained ZIPs")
    restore.add_argument("snapshot_id")
    cat = sub.add_parser("catalog")
    output = DEFAULT_CATALOG
    cat.add_argument("--output", type=Path, default=output)
    export = sub.add_parser("export-receipt")
    export.add_argument("--output", type=Path, default=output / "pc-history.json")
    query = sub.add_parser("query")
    query.add_argument("exchange")
    query.add_argument("interval")
    query.add_argument("sql", help="SQL over prices or exchange-specific candle tables")
    args = parser.parse_args()
    if args.command == "catalog":
        rows = catalog(args.baseline, args.output, args.binance_source, args.mirror)
        print(f"{len(rows)} datasets cataloged in {args.output}")
    elif args.command == "consolidate":
        print(f"Wrote {consolidate(args.baseline, args.mirror)} combined monthly generations")
    elif args.command == "restore-snapshot":
        count = restore_snapshot(args.baseline, args.snapshot_id)
        print(f"Restored {count:,} canonical files for {args.snapshot_id}. Active snapshot unchanged.")
    elif args.command == "export-receipt":
        doc, _ = receipt(args.baseline.resolve())
        atomic_write(args.output, json_bytes(doc))
        print(f"Baseline {doc['baseline']}: {len(doc['series'])} series exported to {args.output}")
    else:
        with open_history(args.exchange, args.interval, baseline=args.baseline, mirror=args.mirror,
                          binance_source=args.binance_source) as db:
            print(db.sql(args.sql))


if __name__ == "__main__":
    sys.stdout.reconfigure(encoding="utf-8")
    main()
