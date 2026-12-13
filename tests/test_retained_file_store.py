"""Frozen receipts and recovery must work with the committed ZIP index."""

import hashlib
import zipfile
from datetime import datetime, timedelta

import duckdb
import pytest

from pc_futures_history import REPO, receipt, restore_snapshot
from collector_archive_common import ArchiveError, json_bytes
from collector_migration import main as migrate
from collector_state import Registry
from futures_common import PRICE_HISTORY_TABLE_SQL
from retained_file_store import commit_retained_index


def test_restore_from_committed_zip_preserves_receipt_and_pointer(tmp_path):
    source, symbols, root = (tmp_path / name for name in ("source", "symbols", "stage"))
    (symbols / "Delisted").mkdir(parents=True)
    (symbols / "bybit_symbols.csv").write_text("AAAUSDT\n")
    (source / "bybit").mkdir(parents=True)
    start = datetime(2026, 1, 1)
    with duckdb.connect(str(source / "bybit/15m.duckdb")) as db:
        db.execute(PRICE_HISTORY_TABLE_SQL)
        db.execute("INSERT INTO price_history VALUES (?,?,?,?,?,?,?,?)",
                   ["AAAUSDT", start, 10, 13, 9, 12, 6, start + timedelta(minutes=15, seconds=-1)])
    for command in ("stage", "verify", "activate"):
        assert migrate(["--source", str(source), "--symbols", str(symbols),
                        "--stage-directory", str(root), "--config",
                        str(REPO / "get_futures_data/collector.toml"), command]) == 0
    original_receipt, frozen = receipt(root)
    snapshot = frozen["snapshot_id"]
    pointer = root / "metadata/published_manifest.json"
    before = pointer.read_bytes()
    info, = [f for p in frozen["partitions"] for f in p["files"]]
    path = root / info["path"]
    data = path.read_bytes()
    backup = tmp_path / "stage.zip"
    member = f"{root.name}/{info['path']}"

    def write_backup(content):
        with zipfile.ZipFile(backup, "w", compression=zipfile.ZIP_STORED) as archive:
            archive.writestr(member, content)

    write_backup(data)
    with Registry(root / "metadata/state.sqlite") as registry:
        commit_retained_index(registry, root, {
            "version": 1, "storage_id": "a" * 32, "archive_name": root.name,
            "frozen_baseline_snapshot_id": snapshot,
            "snapshots": {snapshot: {"manifest_sha256": hashlib.sha256(json_bytes(frozen)).hexdigest()}},
            "backups": {"original": {"filename": backup.name, "size_bytes": backup.stat().st_size}},
            "files": {info["path"]: {**info, "member": member, "backup_id": "original"}},
        })
    path.unlink()
    assert receipt(root) == (original_receipt, frozen)
    with pytest.raises(ArchiveError, match="not registered"):
        restore_snapshot(root, "b" * 32)
    write_backup(bytes([data[0] ^ 1]) + data[1:])
    with pytest.raises(ArchiveError, match="verification"):
        restore_snapshot(root, snapshot)
    assert not path.exists()

    write_backup(data)
    assert restore_snapshot(root, snapshot) == 1
    assert path.read_bytes() == data
    assert restore_snapshot(root, snapshot) == 0
    assert pointer.read_bytes() == before
    assert receipt(root) == (original_receipt, frozen)
    path.write_bytes(b"unexpected")
    with pytest.raises(ArchiveError, match="checksum"):
        restore_snapshot(root, snapshot)
    assert path.read_bytes() == b"unexpected"
