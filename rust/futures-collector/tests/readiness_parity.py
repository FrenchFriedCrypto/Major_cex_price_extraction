"""Cross-language readiness checks on a disposable, restored Rust replay root.

Never run on the real migration. Exercises the actual downloader helper, the
Python reference's audit/retirement calculations, and independent file hashes.
Only pins owned by this test are released; no archive generations are deleted.
"""
import argparse
import hashlib
import json
from pathlib import Path
import subprocess
import sys

import pyarrow.parquet as pq

from parity import REPO, run
from collector_archive import ArchivePublisher
from collector_audit import IntegrityAuditor
from collector_config import load_config
from collector_retirement import retirement_plan
from collector_state import Registry

sys.path.insert(0, str(REPO.parent))
from download_price_history import (committed_listing, release_remote_pin,
                                    local_lock, RETIREMENT_LOCK_NAME, manifest_files)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--binary", type=Path, required=True)
    p.add_argument("--config", type=Path, required=True)
    p.add_argument("--root", type=Path, required=True)
    p.add_argument("--output", type=Path, required=True)
    a = p.parse_args()
    root, config, binary = (v.resolve(strict=True) for v in (a.root, a.config, a.binary))
    assert (root / ".rust-replay-v1").read_bytes() == b"futures-collector isolated Rust replay v1\n"
    assert not (root / "metadata/migration_inventory.json").exists(), "no migration roots"
    assert not a.output.exists(), "new report path required"
    cfg = load_config(config, data_directory=root)
    with Registry(cfg.state_path, read_only=True) as registry:
        current = ArchivePublisher(cfg, registry).verify_current()
        snapshots = [json.loads(r[0]) for r in registry.db.execute(
            "SELECT manifest_json FROM archive_snapshots ORDER BY created_ms,snapshot_id")]
        integrity = registry.db.execute("PRAGMA integrity_check").fetchone()[0]
        assert integrity == "ok"
        assert not registry.db.execute("PRAGMA foreign_key_check").fetchall()
    assert len(snapshots) >= 2 and current
    unique = {}
    for snapshot in snapshots:
        for f in manifest_files(snapshot):
            if f["path"] in unique:
                assert unique[f["path"]] == (f["sha256"], f["size_bytes"])
            else:
                path = root / f["path"]
                assert path.resolve().is_relative_to(root)
                with path.open("rb") as reader:
                    assert hashlib.file_digest(reader, "sha256").hexdigest() == f["sha256"]
                assert path.stat().st_size == f["size_bytes"]
                unique[f["path"]] = (f["sha256"], f["size_bytes"])
    rows = sum(pq.ParquetFile(root / f["path"]).metadata.num_rows
               for part in current["partitions"] for f in part["files"])
    assert rows == sum(part["row_count"] for part in current["partitions"])
    assert run(binary, config, root, "verify-snapshot")["snapshot_id"] == current["snapshot_id"]
    now = max(s["created_ms"] for s in snapshots) + 90 * 86400000

    def compare_plan():
        rs = run(binary, config, root, "retirement-plan", "--now-ms", now)
        with Registry(cfg.state_path, read_only=True) as reg:
            py = retirement_plan(cfg, reg, now=now,
                                 min_age_days=cfg.retirement_min_age_days,
                                 retain_recent=cfg.retirement_retain_recent)
        assert py == rs
        assert not rs["retirement_enabled"]
        return rs

    old = snapshots[0]["snapshot_id"]
    initial = compare_plan()
    listing, inventory, pin = committed_listing(root, {"snapshot_id": old, "published_only": True})
    assert listing["manifest"]["snapshot_id"] == old and inventory and pin
    try:
        pinned = compare_plan()
        assert "reader_pin" in pinned["protected_snapshots"][old]
        run(binary, config, root, "release-pin", "--pin-id", pin.stem)
        assert not pin.exists()
        assert compare_plan() == initial
    finally:
        if pin.exists():
            release_remote_pin(root, pin)

    rpin = run(binary, config, root, "pin-snapshot", "--snapshot-id", old)
    rpath = root / "metadata/snapshot_pins" / (rpin["pin_id"] + ".json")
    try:
        assert json.loads(rpath.read_bytes()) == rpin
        assert "reader_pin" in compare_plan()["protected_snapshots"][old]
    finally:
        release_remote_pin(root, rpath)
    assert compare_plan() == initial

    # Actual byte-range lock against the Python downloader on Windows (flock
    # on Unix). Rust must fail rather than plan/pin while the reader holds it.
    with local_lock(root / "metadata", lock_name=RETIREMENT_LOCK_NAME):
        blocked = subprocess.run([str(binary), "--config", str(config), "--data-directory",
                                  str(root), "retirement-plan", "--now-ms", str(now)],
                                 capture_output=True, text=True, encoding="utf8", timeout=15)
        assert blocked.returncode != 0 and "lock busy" in blocked.stderr, blocked.stderr
    assert compare_plan() == initial

    # A malformed/disconnected pin must never silently disappear from a plan.
    malformed = root / "metadata/snapshot_pins" / "readiness-invalid.json"
    with malformed.open("x", encoding="utf8") as f:
        f.write('{"pin_version":1}')
    try:
        blocked = subprocess.run([str(binary), "--config", str(config), "--data-directory",
                                  str(root), "retirement-plan", "--now-ms", str(now)],
                                 capture_output=True, text=True, encoding="utf8", timeout=15)
        assert blocked.returncode != 0
    finally:
        malformed.unlink()
    assert compare_plan() == initial

    audit_rounds = []
    for _ in range(3):
        with Registry(cfg.state_path, read_only=True) as reg:
            py = IntegrityAuditor(cfg, reg).prepare()
        rs = run(binary, config, root, "audit-once", "--now-ms", now)
        assert rs["snapshot_id"] == py.snapshot_id
        assert rs["cursor"] == json.loads(py.cursor_json)
        assert (rs["partitions"], rs["series"]) == (py.partitions, py.series)
        audit_rounds.append(rs)
    report = dict(status="passed", snapshot_count=len(snapshots), current_snapshot_id=current["snapshot_id"],
                  current_rows=rows, historical_unique_files=len(unique),
                  historical_unique_bytes=sum(v[1] for v in unique.values()),
                  sqlite_integrity=integrity, pin_parity=True, downloader_lock_contention=True,
                  malformed_pin_blocked=True, retirement_plan=initial, audit_rounds=audit_rounds)
    with a.output.open("x", encoding="utf8") as f:
        json.dump(report, f, indent=2); f.write("\n")
    print(json.dumps({k: v for k, v in report.items() if k not in ("retirement_plan", "audit_rounds")}, indent=2))


if __name__ == "__main__":
    main()
