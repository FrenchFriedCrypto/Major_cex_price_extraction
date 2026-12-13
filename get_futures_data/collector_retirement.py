"""Conservative, read-only retirement planning for immutable generations.

No deletion is performed here. Independent backup/restore acceptance is a
later deployment gate. Downloader pins and the migration baseline are always
protected, including pins left behind by disconnected readers.
"""

import json
import re

from collector_archive import ArchivePublisher
from collector_archive_common import ArchiveError, safe_file, safe_legacy_file
from futures_common import interprocess_file_lock, utc_now_ms
from retained_file_store import load_retained_index


def _files(manifest):
    yield from (file for part in manifest["partitions"] for file in part["files"])
    preservation = manifest.get("legacy_preservation", {})
    yield from (file for part in preservation.get("partitions", []) for file in part["files"])
    yield from preservation.get("metadata_files", [])


def retirement_plan(config, registry, *, now=None, min_age_days=7, retain_recent=2):
    now = utc_now_ms() if now is None else now
    root = config.data_directory
    # Same OS lock path acquired by the Windows downloader's VM helper for
    # atomic snapshot choice/pinning. Replanning is required before any future
    # destructive maintenance tool; this report grants no deletion authority.
    with interprocess_file_lock(root/"metadata"/".snapshot-retirement.lock",timeout_seconds=5):
        registry.db.execute("BEGIN")
        try:
            current = ArchivePublisher(config,registry).verify_current()
            if current is None:
                return {"retirement_enabled": False, "reason":"no committed archive"}
            snapshots = {}
            for row in registry.db.execute(
                "SELECT snapshot_id,manifest_json FROM archive_snapshots ORDER BY created_ms DESC,snapshot_id DESC"):
                manifest = json.loads(row["manifest_json"])
                if manifest["snapshot_id"] != row["snapshot_id"]:
                    raise ArchiveError("snapshot catalog ID mismatch")
                snapshots[row["snapshot_id"]] = manifest
            protected = {current["snapshot_id"]: {"current"}}
            baseline = current.get("legacy_preservation",{}).get("baseline_snapshot_id")
            if baseline:
                if baseline not in snapshots:
                    raise ArchiveError("migration baseline is missing")
                protected.setdefault(baseline,set()).add("migration_baseline")
            for sid in list(snapshots)[:retain_recent]:
                protected.setdefault(sid,set()).add("recent")
            for sid, manifest in snapshots.items():
                if now-manifest["created_ms"] < min_age_days*86400000:
                    protected.setdefault(sid,set()).add("minimum_age")
            pin_dir = root/"metadata"/"snapshot_pins"
            if pin_dir.exists():
                if pin_dir.is_symlink() or not pin_dir.resolve().is_relative_to(root):
                    raise ArchiveError("unexpected snapshot pin directory")
                for path in pin_dir.glob("*.json"):
                    if path.is_symlink():
                        raise ArchiveError("unexpected snapshot pin symlink")
                    pin = json.loads(path.read_bytes())
                    sid = pin.get("snapshot_id")
                    if (pin.get("pin_version")!=1 or pin.get("pin_id")!=path.stem
                            or not isinstance(sid,str) or not re.fullmatch(r"[0-9a-f]{32}",sid)
                            or sid not in snapshots):
                        raise ArchiveError("invalid/unknown reader pin; refuse retirement plan")
                    protected.setdefault(sid,set()).add("reader_pin")
            known, retained_paths = {}, set()
            for sid, manifest in snapshots.items():
                for file in _files(manifest):
                    relative = file["path"]
                    safe = safe_legacy_file if relative.startswith("legacy/") else safe_file
                    safe(root,relative)  # only managed/catalogued paths, never a glob
                    if relative in known and known[relative]["sha256"] != file["sha256"]:
                        raise ArchiveError("immutable file has conflicting catalog hashes")
                    known[relative] = file
                    if sid in protected:
                        retained_paths.add(relative)
            storage=load_retained_index(root,registry.db)
            backup_paths=set((storage or {}).get("files",{}))
            candidates = [known[path] for path in sorted(set(known)-retained_paths-backup_paths)]
            return {"retirement_enabled":False,"reason":"independent backup and controlled cutover required",
                    "current_snapshot_id":current["snapshot_id"],
                    "protected_snapshots":{sid:sorted(reasons) for sid,reasons in protected.items()},
                    "candidate_snapshots":sorted(set(snapshots)-set(protected)),
                    "candidate_files":candidates,"candidate_bytes":sum(f["size_bytes"] for f in candidates),
                    "backup_backed_files":len(backup_paths),
                    "backup_backed_bytes":sum(known[p]["size_bytes"] for p in backup_paths if p in known)}
        finally:
            registry.db.rollback()
