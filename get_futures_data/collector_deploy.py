"""Read-only deployment guard and repeatable Linux acceptance measurements."""

import argparse
import json
from pathlib import Path
import shutil
import time

from collector_archive import ArchivePublisher, _current_manifest
from collector_config import load_config
from collector_health import collector_status
from collector_state import Registry


def preflight(config, *, verify_snapshot=False, standalone=False):
    """Refuse production startup on an empty, partial, or unactivated stage.

    On ordinary restarts the committed catalog may legitimately be ahead of
    the published pointer after a crash. The service's recovery verifies the
    files and repairs that pointer, so do not block recovery here. For a new
    deployment/transfer, verify_snapshot requires the pointer and all hashes.
    Explicit standalone operation permits a clean root or a non-migrated
    collector catalog, but does not accept incomplete historical migrations.
    """
    if standalone and verify_snapshot:
        raise ValueError("Standalone startup cannot certify a migrated snapshot")
    root = config.data_directory
    has_catalog = config.state_path.is_file()
    if not has_catalog:
        if not standalone:
            raise ValueError("No collector catalog; deploy the activated migration first")
        if root.exists() and (not root.is_dir() or any(root.iterdir())):
            raise ValueError("Nonempty collector directory has no catalog; inspect or restore it before startup")
    # A new standalone root does not exist yet; measure its existing ancestor.
    disk_root = root
    while not disk_root.exists():
        if disk_root == disk_root.parent:
            raise ValueError(f"No existing parent directory for collector root: {root}")
        disk_root = disk_root.parent
    if not disk_root.is_dir():
        raise ValueError(f"Collector root has a non-directory parent: {disk_root}")
    free = shutil.disk_usage(disk_root).free // (1024 ** 2)
    if free < config.min_free_mib:
        raise ValueError(f"Only {free} MiB free; configured reserve is {config.min_free_mib} MiB")
    if not has_catalog:
        return {"state": "ready", "mode": "standalone", "data_directory": str(root),
                "snapshot_id": None, "free_disk_mib": free, "minimum_free_mib": config.min_free_mib}
    with Registry(config.state_path, read_only=True) as registry:
        registry.db.execute("BEGIN")
        if registry.db.execute("PRAGMA user_version").fetchone()[0] < 4:
            raise ValueError("An activated schema-v4 migration is required")
        current = _current_manifest(registry.db)
        if current and current["manifest_version"] != 1:
            raise ValueError("Read-only HTF trim archive is not a live collector deployment")
        state = registry.db.execute("SELECT * FROM migration_state WHERE singleton=1").fetchone()
        if standalone and state is None:
            if any(registry.db.execute(f"SELECT 1 FROM {table} LIMIT 1").fetchone()
                   for table in ("migration_datasets", "migration_partitions")):
                raise ValueError("Incomplete migration records; inspect the collector catalog before startup")
            publisher = ArchivePublisher(config, registry)
            status = publisher.status()
            if not status["snapshot_id"] and publisher.manifest_path.exists():
                raise ValueError("Published manifest exists without a committed catalog snapshot")
            return {"state": "ready", "mode": "standalone", "data_directory": str(root),
                    "snapshot_id": status["snapshot_id"], "free_disk_mib": free,
                    "minimum_free_mib": config.min_free_mib}
        if (state is None or state["status"] != "activated" or not state["complete_selection"]
                or state["verified_ms"] is None or not state["baseline_snapshot_id"]):
            raise ValueError("Complete and independently verify/activate the migration before production startup")
        baseline = state["baseline_snapshot_id"]
        if not registry.db.execute("SELECT 1 FROM archive_snapshots WHERE snapshot_id=?", (baseline,)).fetchone():
            raise ValueError("Activated migration baseline is missing from the catalog")
        publisher = ArchivePublisher(config, registry)
        status = publisher.status()
        if not status["snapshot_id"]:
            raise ValueError("Activated migration has no committed snapshot")
        if verify_snapshot:
            publisher.verify_current()
        return {"state": "ready", "data_directory": str(config.data_directory),
                "baseline_snapshot_id": baseline, "snapshot_id": status["snapshot_id"],
                "manifest_current": status["manifest_current"], "full_hash_verified": verify_snapshot,
                "free_disk_mib": free, "minimum_free_mib": config.min_free_mib}


def assess(status, config, *, discovery_max_hours=26, publication_max_hours=26,
           live_5m_max_seconds=900, live_4h_max_seconds=1800):
    """Summarize acceptance alarms, without treating old backfill as live lag."""
    alarms = []
    now = status["now_ms"]
    runtime = status["collector"]
    archive = status["archive"]
    if runtime.get("state") != "heartbeat_fresh":
        alarms.append("collector heartbeat is not fresh")
    if runtime.get("last_error"):
        alarms.append("collector reported a runtime error")
    if runtime.get("audit_last_error"):
        alarms.append("archive/coverage audit failed")
    if status["free_disk_mib"] < config.min_free_mib:
        alarms.append("free disk below configured reserve")
    migration = archive.get("migration", {})
    if migration.get("status") != "activated" or not migration.get("complete_selection"):
        alarms.append("complete migration is not activated")
    if not archive.get("manifest_current"):
        alarms.append("published manifest is not current")
    age = archive.get("snapshot_age_seconds")
    if age is None or age > publication_max_hours * 3600:
        alarms.append("published snapshot is missing or overdue")
    for exchange, report in status["exchanges"].items():
        last = report.get("last_success_ms")
        if last is None or now - last > discovery_max_hours * 3600000:
            alarms.append(f"{exchange}: discovery overdue")
        if report.get("last_error"):
            alarms.append(f"{exchange}: discovery error")
        for interval, series in report.get("intervals", {}).items():
            limit = {"5m": live_5m_max_seconds, "4h": live_4h_max_seconds}.get(interval)
            if series.get("unscheduled_markets", 0):
                alarms.append(f"{exchange}/{interval}: unscheduled markets")
            if series.get("series_without_verified_candles", 0):
                alarms.append(f"{exchange}/{interval}: series without verified candles")
            lag = series.get("max_candle_lag_seconds")
            if limit is not None and lag is not None and lag > limit:
                alarms.append(f"{exchange}/{interval}: latest candle lag exceeds {limit}s")
    return alarms


def sample(config, **thresholds):
    if not config.state_path.is_file():
        raise ValueError("Collector catalog does not exist")
    with Registry(config.state_path, read_only=True) as registry:
        registry.db.execute("BEGIN")
        status = collector_status(config, registry)
    alarms = assess(status, config, **thresholds)
    return {"state": "alarm" if alarms else "healthy", "alarms": alarms, "status": status}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, default=Path(__file__).with_name("collector.toml"))
    parser.add_argument("--data-directory", type=Path)
    parser.add_argument("--verify-snapshot", action="store_true", help="hash all committed files during preflight")
    parser.add_argument("--standalone", action="store_true", help="allow a clean or non-migrated collector during preflight")
    parser.add_argument("--discovery-max-hours", type=float, default=26)
    parser.add_argument("--publication-max-hours", type=float, default=26)
    parser.add_argument("--live-5m-max-seconds", type=float, default=900)
    parser.add_argument("--live-4h-max-seconds", type=float, default=1800)
    parser.add_argument("--duration-hours", type=float, default=72)
    parser.add_argument("--sample-seconds", type=float, default=60)
    parser.add_argument("--output", type=Path, help="new JSONL file for soak evidence")
    parser.add_argument("command", choices=("preflight", "sample", "soak"))
    args = parser.parse_args(argv)
    if args.standalone and (args.command != "preflight" or args.verify_snapshot):
        parser.error("--standalone is only for preflight without --verify-snapshot")
    thresholds = {name: getattr(args, name) for name in
                  ("discovery_max_hours", "publication_max_hours", "live_5m_max_seconds", "live_4h_max_seconds")}
    if any(not 0 < v < float("inf") for v in (*thresholds.values(), args.duration_hours, args.sample_seconds)):
        parser.error("thresholds and durations must be positive finite numbers")
    config = load_config(args.config, data_directory=args.data_directory)
    if args.command == "preflight":
        result = preflight(config, verify_snapshot=args.verify_snapshot, standalone=args.standalone)
        print(json.dumps(result, indent=2))
        return 0
    if args.command == "sample":
        result = sample(config, **thresholds)
        print(json.dumps(result, indent=2))
        return int(bool(result["alarms"]))
    if args.output is None:
        parser.error("soak requires --output (a new evidence file)")
    # Write by exclusive creation; an interrupted/failed run stays available
    # for inspection and an operator can choose a different evidence path.
    start = time.monotonic()
    deadline = start + args.duration_hours * 3600
    total = failed = 0
    with args.output.open("x", encoding="utf-8") as out:
        while True:
            try:
                result = sample(config, **thresholds)
            except Exception as exc:
                result = {"state": "alarm", "alarms": [f"sampling failed: {exc}"]}
            # The full per-partition coverage is available from `sample`.
            # Don't replicate thousands of unchanged historical entries in
            # every minute's evidence; retain counts and the snapshot ID.
            archive = result.get("status", {}).get("archive", {})
            if "partial_partitions" in archive:
                archive["partial_partition_count"] = len(archive.pop("partial_partitions"))
            result["sampled_at_ms"] = time.time_ns() // 1000000
            out.write(json.dumps(result, separators=(",", ":")) + "\n")
            out.flush()
            total += 1
            failed += int(bool(result["alarms"]))
            print(json.dumps({"samples": total, "alarm_samples": failed, "alarms": result["alarms"]}), flush=True)
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            time.sleep(min(args.sample_seconds, remaining))
    return int(failed > 0)


if __name__ == "__main__":
    raise SystemExit(main())
