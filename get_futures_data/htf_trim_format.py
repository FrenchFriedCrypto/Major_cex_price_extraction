"""Read-only PC archive format for exact HTF key ranges reconstructed from 5m.

Version 2 is deliberately not a live collector or VM transfer format. Physical
file counts remain separate from the original logical verified coverage.
"""
import math
import re
from collections import defaultdict

from collector_archive_common import ArchiveError, Partition, candle_count
from futures_common import floor_to_candle_boundary

TRIM_VERSION = 2
# One half-open contiguous range, preserving all non-OHLCV source attributes.
RANGE_FIELDS = ("id", "lifecycle", "symbol", "revision", "close_offset_us",
                "start_us", "end_us")


def validate_trim_manifest(manifest, source=None):
    if manifest.get("manifest_version") != TRIM_VERSION:
        raise ArchiveError("Not a read-only HTF trim manifest")
    trim = manifest.get("htf_trim", {})
    if (trim.get("format_version") != 1 or
            not re.fullmatch(r"[0-9a-f]{32}", trim.get("source_snapshot_id", "")) or
            trim["source_snapshot_id"] == manifest["snapshot_id"] or
            type(trim.get("removed_rows")) is not int or
            any(type(trim.get(k)) not in (int, float) or not math.isfinite(trim[k]) or trim[k] < 0
                for k in ("price_rtol", "price_atol"))):
        raise ArchiveError("Invalid HTF trim lineage")
    # An incremental pass keeps every already-omitted key and may add
    # verified, absent 5m slots in the same atomic catalog transaction.
    increment = trim.get("incremental")
    additions = {}
    if increment is not None:
        fill = increment.get("vm_gap_fill", {})
        prior_count = increment.get("prior_removed_rows")
        new_count = increment.get("additional_removed_rows")
        kind=increment.get("kind")
        if (kind not in ("bybit_august_16","bybit_historical_vm")
                or not re.fullmatch(r"[0-9a-f]{64}",increment.get("analysis_sha256",""))
                or (kind=="bybit_august_16" and fill.get("date_utc") != "2026-08-16")
                or (kind=="bybit_historical_vm" and not re.fullmatch(r"[0-9a-f]{32}",increment.get("analysis_source_snapshot_id","")))
                or type(prior_count) is not int or prior_count <= 0
                or type(new_count) is not int or new_count <= 0
                or prior_count + new_count != trim["removed_rows"]
                or fill.get("source_snapshot_id") != trim["source_snapshot_id"]
                or fill.get("revision") != manifest["high_water_revision"]
                or not re.fullmatch(r"[0-9a-f]{32}",fill.get("vm_snapshot_id",""))
                or type(fill.get("added_rows")) is not int or fill["added_rows"] <= 0):
            raise ArchiveError("Invalid incremental HTF trim/gap-fill lineage")
        for e in fill["partitions"]:
            key = e["exchange"], "5m", e["year"], e["month"]
            if (key[0] != "bybit" or (kind=="bybit_august_16" and key != ("bybit","5m",2026,8))
                    or key in additions
                    or type(e["row_count"]) is not int or e["row_count"] <= 0):
                raise ArchiveError("Invalid incremental 5m partition count")
            additions[key] = e["row_count"]
        if (sum(additions.values()) != fill["added_rows"]
                or sum(r["slots"] for r in fill.get("required_ranges",[])) != fill["added_rows"]):
            raise ArchiveError("Incremental gap-fill total differs from requested keys/partition counts")
    removed = 0
    new_removed = 0
    old = {} if source is None else {
        tuple(p[k] for k in ("exchange", "interval", "year", "month")): p
        for p in source["partitions"]
    }
    if source is not None:
        version = TRIM_VERSION if increment is not None else 1
        if (source.get("manifest_version") != version
                or source["snapshot_id"] != trim["source_snapshot_id"]
                or source["high_water_revision"] + (1 if increment is not None else 0)
                    != manifest["high_water_revision"]
                or source.get("legacy_preservation") != manifest.get("legacy_preservation")
                or source.get("vm_gap_fill") != manifest.get("vm_gap_fill")):
            raise ArchiveError("HTF trim source differs from original archive")
        if increment is not None:
            validate_trim_manifest(source)
            if (source["htf_trim"]["removed_rows"] != increment["prior_removed_rows"]
                    or source["htf_trim"]["price_rtol"] != trim["price_rtol"]
                    or source["htf_trim"]["price_atol"] != trim["price_atol"]):
                raise ArchiveError("Prior reconstruction count/tolerance changed")
            if increment["kind"]=="bybit_historical_vm":
                previous=source["htf_trim"].get("incremental",{})
                if (previous.get("kind")!="bybit_august_16"
                        or previous.get("analysis_sha256")!=increment["analysis_sha256"]
                        or source["htf_trim"]["source_snapshot_id"]!=increment["analysis_source_snapshot_id"]):
                    raise ArchiveError("Historical VM repair does not extend its studied August pass")
    for p in manifest["partitions"]:
        part = Partition(*(p[k] for k in ("exchange", "interval", "year", "month")))
        ranges = p.get("reconstruction_ranges", [])
        logical = p["coverage"]["verified_rows"]
        physical = p["row_count"]
        reconstructed = p.get("reconstructible_rows", 0)
        if (type(reconstructed) is not int or reconstructed < 0 or
                physical + reconstructed != logical or bool(ranges) != bool(reconstructed) or
                (part.interval == "5m" and reconstructed)):
            raise ArchiveError(f"Invalid physical/logical coverage for {part.key}")
        n = 0
        spans = defaultdict(list)
        lo, hi = part.grid_bounds
        for r in ranges:
            if not isinstance(r, list) or len(r) != len(RANGE_FIELDS):
                raise ArchiveError("Malformed HTF reconstruction range")
            identity, lifecycle, symbol, revision, offset, start, end = r
            if (not isinstance(identity, str) or not identity or not isinstance(symbol, str) or not symbol
                    or any(type(x) is not int for x in (lifecycle, revision, offset, start, end))
                    or lifecycle < 1 or not 0 <= revision <= manifest["high_water_revision"]
                    or offset not in (1000, 1000000) or (offset == 1000000 and revision != 0)
                    or not lo*1000 <= start < end <= hi*1000 or start % 1000 or end % 1000
                    or floor_to_candle_boundary(part.interval, start//1000) != start//1000
                    or floor_to_candle_boundary(part.interval, end//1000) != end//1000):
                raise ArchiveError(f"Invalid HTF reconstruction range in {part.key}")
            n += candle_count(part.interval, start//1000, end//1000)
            spans[identity, lifecycle].append((start, end))
        for s in spans.values():
            s.sort()
            if any(a[1] > b[0] for a, b in zip(s, s[1:])):
                raise ArchiveError(f"Overlapping HTF reconstruction keys in {part.key}")
        if n != reconstructed:
            raise ArchiveError(f"HTF reconstruction range count differs in {part.key}")
        removed += n
        if source is not None:
            original = old.pop(part.key, None)
            if original is None:
                raise ArchiveError("HTF trim introduced an unregistered partition")
            if part.interval == "5m":
                added = additions.pop(part.key, 0)
                if added:
                    if (physical != original["row_count"]+added
                            or p["files"][:len(original["files"])] != original["files"]
                            or sum(f["row_count"] for f in p["files"][len(original["files"]):]) != added
                            or p["high_water_revision"] != manifest["high_water_revision"]):
                        raise ArchiveError("Incremental trim overwrote original 5m files or changed counts")
                elif p != original:
                    raise ArchiveError("HTF trim changed untouched 5m partition")
                continue
            old_reconstructed = original.get("reconstructible_rows",0)
            old_ranges = original.get("reconstruction_ranges",[])
            additional = reconstructed-old_reconstructed
            if (additional < 0 or (increment is not None and additional and part.exchange!="bybit")
                    or ranges[:len(old_ranges)] != old_ranges
                    or original["row_count"]-physical != additional
                    or original["coverage"] != p["coverage"]
                    or (not additional and original != p)):
                raise ArchiveError(f"HTF trim modified source coverage or previous reconstruction {part.key}")
            new_removed += additional
    if old or removed != trim.get("removed_rows") or removed <= 0:
        raise ArchiveError("HTF trim count or partition set differs")
    if source is not None and (additions or new_removed != (
            increment["additional_removed_rows"] if increment is not None else removed)):
        raise ArchiveError("Incremental trim addition/removal count differs from source")


def physical_manifest(manifest):
    """Project solely for validating physical file metadata with v1 validators."""
    validate_trim_manifest(manifest)
    return {**manifest, "manifest_version": 1, "partitions": [
        {**p, "coverage": {**p["coverage"], "verified_rows": p["row_count"]}}
        for p in manifest["partitions"]
    ]}

def validate_gap_fill_manifest(manifest, source):
    """Only append new 5m files; every original generation remains referenced."""
    fill = manifest.get("vm_gap_fill", {})
    if (manifest.get("manifest_version") != 1 or source.get("manifest_version") != 1
            or fill.get("source_snapshot_id") != source["snapshot_id"]
            or manifest["high_water_revision"] != source["high_water_revision"]+1
            or fill.get("revision") != manifest["high_water_revision"]
            or manifest.get("legacy_preservation") != source.get("legacy_preservation")
            or not re.fullmatch(r"[0-9a-f]{32}",fill.get("vm_snapshot_id",""))):
        raise ArchiveError("Invalid VM gap-fill manifest lineage")
    additions = {(e["exchange"],"5m",e["year"],e["month"]): e["row_count"]
                 for e in fill["partitions"]}
    old = {tuple(p[k] for k in ("exchange","interval","year","month")):p
           for p in source["partitions"]}
    total=0
    for p in manifest["partitions"]:
        key=tuple(p[k] for k in ("exchange","interval","year","month"))
        orig=old.pop(key,None)
        if orig is None:
            raise ArchiveError("Gap-fill introduced an unregistered archive partition")
        n=additions.pop(key,0)
        if not n:
            if p!=orig:
                raise ArchiveError("Gap-fill changed an untouched partition")
            continue
        if (type(n) is not int or n<=0 or key[1]!="5m"
                or p["row_count"]!=orig["row_count"]+n
                or p["coverage"]["verified_rows"]!=p["row_count"]
                or p["files"][:len(orig["files"])]!=orig["files"]
                or sum(f["row_count"] for f in p["files"][len(orig["files"]):])!=n
                or p["high_water_revision"]!=manifest["high_water_revision"]):
            raise ArchiveError("VM gap-fill modified original 5m generations or counts")
        total+=n
    if old or additions or total!=fill.get("added_rows") or not total:
        raise ArchiveError("VM gap-fill counts or partition set differ")
