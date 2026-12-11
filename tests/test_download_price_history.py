"""Offline integration tests for download_price_history.py (no SSH or VM needed)."""

import io
import hashlib
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import patch

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO))
import download_price_history as downloader


class DownloaderTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="price-downloader-test-")
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.remote = self.root / "remote"
        self.local = self.root / "local"
        self.exchange = self.remote / "futures" / "bybit"
        self.exchange.mkdir(parents=True)
        self.messages = []

    def sync(self, *extra):
        args = downloader.parse_args(["--remote-dir", str(self.remote), "--local-dir", str(self.local),
                                      "--busy-wait", "0", *extra])
        code = Path(downloader.__file__).read_bytes()
        process = subprocess.Popen([sys.executable, "-B", "-u", "-c", downloader.BOOTSTRAP],
                                   stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        try:
            process.stdin.write(f"{len(code)}\n".encode("ascii"))
            process.stdin.write(code)
            process.stdin.flush()
            status = downloader.sync(process.stdout, process.stdin, args,
                                     {"host": "offline-test", "username": "test", "port": 22}, self.messages.append)
            process.stdin.close()
            self.assertEqual(process.wait(timeout=30), 0, process.stderr.read().decode("utf-8", "replace"))
            return status
        finally:
            if process.poll() is None:
                process.terminate()
                process.wait(timeout=10)
            for stream in (process.stdin, process.stdout, process.stderr):
                stream.close()

    def manifest(self):
        return json.loads((self.local / downloader.MANIFEST_NAME).read_text(encoding="utf-8"))

    def committed_file(self, generation, payload, *, number=0, legacy=False):
        prefix = "legacy/futures/" if legacy else "futures/"
        relative = f"{prefix}bybit/5m/year=2026/month=11/part-{generation}-{number:04d}.parquet"
        path = self.remote / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(payload)
        return {"path":relative,"size_bytes":len(payload),"sha256":hashlib.sha256(payload).hexdigest(),
                "row_count":1,"min_open_us":1796000000000000,"max_open_us":1796000000000000}

    def committed_snapshot(self, snapshot_id, files, revision, *, preservation=None, publish=True):
        manifest={"manifest_version":1,"snapshot_id":snapshot_id,"created_ms":int(time.time()*1000),
                  "high_water_revision":revision,"partitions":[{"exchange":"bybit","interval":"5m",
                    "year":2026,"month":11,"row_count":sum(f["row_count"] for f in files),
                    "coverage":{"verified_rows":sum(f["row_count"] for f in files),"status":"partial",
                                "missing_known_rows":3},"files":files}]}
        if preservation is not None:
            manifest["legacy_preservation"]=preservation
        pinned=self.remote/downloader.snapshot_relative(snapshot_id)
        pinned.parent.mkdir(parents=True,exist_ok=True)
        downloader.save_manifest(pinned,manifest)
        if publish:
            downloader.save_manifest(self.remote/downloader.PUBLISHED_MANIFEST,manifest)
        return manifest

    def local_committed(self):
        return json.loads((self.local/downloader.PUBLISHED_MANIFEST).read_bytes())

    def test_pc_receipt_delivery_and_identical_file_reuse(self):
        import sqlite3
        from contextlib import closing
        generation = "a"*32
        file = self.committed_file(generation, b"frozen archive bytes")
        manifest = self.committed_snapshot("b"*32, [file], 0)
        with closing(sqlite3.connect(self.remote/"metadata/state.sqlite")) as db:
            db.execute("CREATE TABLE markets(id,native_id,exchange,symbol,listing_ms,lifecycle)")
            db.execute("INSERT INTO markets VALUES (1,'701','bybit','AAA',123,1)")
            db.commit()
        base = self.root / "baseline"
        path = base / file["path"]
        path.parent.mkdir(parents=True)
        path.write_bytes((self.remote/file["path"]).read_bytes())
        doc = {"baseline": generation, "version": 1,
               "series": [{"exchange":"bybit","symbol":"AAA","listing_ms":123}]}
        with patch("pc_futures_history.receipt", return_value=(doc, manifest)), patch.object(
                downloader, "receive_file", side_effect=AssertionError("unexpected VM transfer")):
            self.assertEqual(self.sync("--pc-baseline", str(base), "--register-pc-only"), 0)
            self.assertFalse(self.local.exists())
            self.assertEqual(self.sync("--pc-baseline", str(base), "--published-only"), 0)
            self.assertEqual(self.sync("--pc-baseline", str(base), "--published-only"), 0)
        self.assertEqual(json.loads((self.remote/"metadata/pc-history.json").read_bytes()), doc)
        self.assertEqual((self.local/file["path"]).read_bytes(), path.read_bytes())
        aliases = self.local / f"metadata/pc-aliases/{manifest['snapshot_id']}.json"
        self.assertEqual(json.loads(aliases.read_bytes())["rows"], [["bybit", "AAA", "701"]])

    def test_mirror_and_incremental_updates(self):
        path = self.exchange / "5m.csv"
        path.write_bytes(b"open,close\n1,2\n")
        (self.exchange / "ignore.duckdb.wal").write_bytes(b"not standalone")
        (self.exchange / "metadata").mkdir()
        (self.exchange / "metadata" / "symbols.csv").write_bytes(b"not prices")
        self.assertEqual(self.sync("--dry-run"), 0)
        self.assertFalse(self.local.exists())
        self.assertEqual(self.sync(), 0)
        destination = self.local / "futures/bybit/5m.csv"
        self.assertEqual(destination.read_bytes(), path.read_bytes())
        self.assertFalse((destination.parent / "ignore.duckdb.wal").exists())
        self.assertFalse((destination.parent / "metadata").exists())
        first_mtime = destination.stat().st_mtime_ns
        self.messages.clear()
        self.assertEqual(self.sync(), 0)
        self.assertIn("  Unchanged: 1", self.messages)
        self.assertEqual(destination.stat().st_mtime_ns, first_mtime)
        path.write_bytes(b"open,close\n1,2\n2,3\n")
        self.assertEqual(self.sync(), 0)
        self.assertEqual(destination.read_bytes(), path.read_bytes())
        path.unlink()
        (self.exchange / "4h.csv").write_bytes(b"open,close\n3,4\n")
        self.assertEqual(self.sync(), 0)
        self.assertTrue(destination.exists())
        self.assertNotIn("futures/bybit/5m.csv", self.manifest()["current_remote_files"])

    def test_unmanaged_file_is_preserved(self):
        (self.exchange / "5m.csv").write_bytes(b"remote")
        target = self.local / "futures/bybit/5m.csv"
        target.parent.mkdir(parents=True)
        target.write_bytes(b"local")
        self.assertEqual(self.sync(), 1)
        self.assertEqual(target.read_bytes(), b"local")
        self.assertEqual(self.sync("--replace-existing"), 0)
        self.assertEqual(target.read_bytes(), b"remote")

    def test_path_safety(self):
        for path in ("../outside.csv", "/absolute.csv", "foo/CON.csv", "foo/evil:stream.csv", "foo\\evil.csv"):
            with self.subTest(path=path), self.assertRaises(ValueError):
                downloader.safe_destination(self.local.resolve(), path)

    def test_incomplete_or_corrupt_transfer_preserves_previous_copy(self):
        target = self.local / "futures/bybit/5m.csv"
        target.parent.mkdir(parents=True)
        target.write_bytes(b"previous good copy")
        header = {"ok": True, "size": 3, "fingerprint": {}}
        for body, exception in ((b"x", ConnectionError),
                                (b"xyz" + json.dumps({"ok": True, "size": 3, "sha256": "bad"}).encode() + b"\n",
                                 RuntimeError)):
            with self.subTest(body=body):
                stream = io.BytesIO(json.dumps(header).encode() + b"\n" + body)
                with self.assertRaises(exception):
                    downloader.receive_file(stream, io.BytesIO(), "futures/bybit/5m.csv", target, self.messages.append)
                self.assertEqual(target.read_bytes(), b"previous good copy")
                self.assertEqual(list(target.parent.glob("*.part")), [])

    def test_duckdb_and_parquet_snapshot(self):
        try:
            import duckdb
        except ImportError:
            self.skipTest("DuckDB not installed")
        db = self.exchange / "5m.duckdb"
        parquet = self.exchange / "4h.parquet"
        with duckdb.connect(str(db)) as c:
            c.execute("CREATE TABLE price_history (symbol VARCHAR, t INTEGER, close DOUBLE)")
            c.execute("INSERT INTO price_history VALUES ('BTCUSDT', 1, 123.45)")
            c.execute("COPY price_history TO '" + parquet.as_posix() + "' (FORMAT PARQUET)")
        fingerprint = downloader.source_fingerprint(db)
        self.assertEqual(self.sync(), 0)
        self.assertEqual(downloader.source_fingerprint(db), fingerprint)
        target = self.local / "futures/bybit/5m.duckdb"
        with duckdb.connect(str(target), read_only=True) as c:
            self.assertEqual(c.execute("SELECT * FROM price_history").fetchall(), [("BTCUSDT", 1, 123.45)])
        self.assertEqual((self.local / "futures/bybit/4h.parquet").read_bytes(), parquet.read_bytes())
        # An actively locked database must not replace the previously valid local copy.
        with duckdb.connect(str(db)) as c:
            c.execute("INSERT INTO price_history VALUES ('BTCUSDT', 2, 200.0)")
            self.assertEqual(self.sync("--force"), 1)
        with duckdb.connect(str(target), read_only=True) as c:
            self.assertEqual(c.execute("SELECT count(*) FROM price_history").fetchone()[0], 1)
        self.assertEqual(self.sync(), 0)
        with duckdb.connect(str(target), read_only=True) as c:
            self.assertEqual(c.execute("SELECT count(*) FROM price_history").fetchone()[0], 2)

    def test_duckdb_wal_recovered_only_in_copy(self):
        try:
            import duckdb
        except ImportError:
            self.skipTest("DuckDB not installed")
        db = self.exchange / "5m.duckdb"
        # Simulate a previous collector process crash after a committed write.
        code = ("import duckdb, os, sys; c=duckdb.connect(sys.argv[1]); "
                "c.execute('CREATE TABLE price_history (t INT)'); "
                "c.execute('INSERT INTO price_history VALUES (42)'); os._exit(0)")
        subprocess.run([sys.executable, "-B", "-c", code, str(db)], check=True)
        wal = db.with_name(db.name + ".wal")
        self.assertTrue(wal.exists())
        fingerprint = downloader.source_fingerprint(db)
        self.assertEqual(self.sync(), 0)
        self.assertEqual(downloader.source_fingerprint(db), fingerprint)
        target = self.local / "futures/bybit/5m.duckdb"
        self.assertFalse(target.with_name(target.name + ".wal").exists())
        with duckdb.connect(str(target), read_only=True) as c:
            self.assertEqual(c.execute("SELECT * FROM price_history").fetchall(), [(42,)])

    def test_committed_mirror_incremental_compaction_and_preservation(self):
        old=self.committed_file("a"*32,b"old generation")
        other=self.committed_file("b"*32,b"unchanged file")
        preserved=self.committed_file("c"*32,b"raw legacy records",legacy=True)
        meta=self.remote/"legacy/metadata/symbols.csv"
        meta.parent.mkdir(parents=True,exist_ok=True)
        meta.write_bytes(b"AAA\n")
        extra={"format_version":1,"baseline_snapshot_id":"1"*32,"source_rows":3,
               "verified_rows_at_migration":2,"preserved_rows":1,
               "partitions":[{"exchange":"bybit","interval":"5m","year":2026,"month":11,
                              "row_count":1,"files":[preserved]}],
               "metadata_files":[{"path":"legacy/metadata/symbols.csv","size_bytes":4,
                                  "sha256":hashlib.sha256(b"AAA\n").hexdigest()}]}
        first=self.committed_snapshot("1"*32,[old,other],1,preservation=extra)
        self.assertEqual(self.sync("--dry-run"),0)
        self.assertFalse(self.local.exists())
        self.assertFalse((self.remote/"metadata/snapshot_pins").exists())
        self.assertFalse((self.remote/"metadata/snapshot_requests").exists())
        self.assertEqual(self.sync("--published-only"),0)
        self.assertEqual(self.local_committed(),first)
        replacement=self.committed_file("d"*32,b"compacted replacement")
        second=self.committed_snapshot("2"*32,[other,replacement],2,preservation=extra)
        self.messages.clear()
        self.assertEqual(self.sync("--published-only"),0)
        self.assertEqual(self.local_committed(),second)
        self.assertIn("  Unchanged: 3",self.messages)
        self.assertEqual({p.relative_to(self.local).as_posix() for p in downloader.active_price_paths(self.local)},
                         {other["path"],replacement["path"]})
        self.assertTrue((self.local/old["path"]).exists())
        self.assertTrue((self.local/downloader.snapshot_relative(first["snapshot_id"])).exists())
        self.assertEqual(len(downloader.preservation_paths(self.local)),2)
        self.assertEqual(list((self.remote/"metadata/snapshot_pins").glob("*.json")),[])

    def test_committed_hash_mismatch_cannot_advance_pointer(self):
        first_file=self.committed_file("a"*32,b"first")
        first=self.committed_snapshot("1"*32,[first_file],1)
        self.assertEqual(self.sync("--published-only"),0)
        good=self.committed_file("b"*32,b"good second")
        bad=self.committed_file("c"*32,b"correct")
        second=self.committed_snapshot("2"*32,[good,bad],2)
        (self.remote/bad["path"]).write_bytes(b"CORRUPT")  # equal length, wrong committed hash
        self.assertEqual(self.sync("--published-only"),1)
        self.assertEqual(self.local_committed(),first)
        self.assertTrue((self.local/good["path"]).exists())
        (self.remote/bad["path"]).write_bytes(b"correct")
        self.messages.clear()
        self.assertEqual(self.sync("--published-only"),0)
        self.assertEqual(self.local_committed(),second)
        self.assertIn("  Unchanged: 1",self.messages)

    def test_explicit_legacy_discard_preserves_original_migration_totals(self):
        canonical = self.committed_file("a"*32,b"canonical")
        legacy = self.committed_file("b"*32,b"legacy",legacy=True)
        preservation = {"format_version":1,"baseline_snapshot_id":"1"*32,"source_rows":5,
            "verified_rows_at_migration":1,"preserved_rows":1,"discarded_rows":3,
            "partitions":[{"exchange":"bybit","interval":"5m","year":2026,"month":11,
                            "row_count":1,"files":[legacy]}],"metadata_files":[]}
        manifest = self.committed_snapshot("2"*32,[canonical],1,preservation=preservation)
        self.assertEqual(downloader.manifest_files(manifest),[canonical,legacy])
        for invalid in (-1,True,2):
            manifest["legacy_preservation"]["discarded_rows"]=invalid
            with self.assertRaisesRegex(ValueError,"Legacy preservation totals disagree"):
                downloader.manifest_files(manifest)

    def test_stale_fallback_reports_age_and_refuses_downgrade(self):
        first=self.committed_snapshot("1"*32,[self.committed_file("a"*32,b"first")],1)
        self.assertEqual(self.sync("--snapshot-timeout","0"),2)
        self.assertEqual(self.local_committed(),first)
        newer=self.committed_snapshot("2"*32,[self.committed_file("b"*32,b"newer")],2)
        self.assertEqual(self.sync("--published-only"),0)
        downloader.save_manifest(self.remote/downloader.PUBLISHED_MANIFEST,first)
        self.assertEqual(self.sync("--published-only"),2)
        self.assertEqual(self.local_committed(),newer)

    def test_on_demand_request_uses_service_response(self):
        self.committed_snapshot("1"*32,[self.committed_file("a"*32,b"old")],1)
        next_snapshot=self.committed_snapshot("2"*32,[self.committed_file("b"*32,b"latest hot")],2,publish=False)
        stop=threading.Event()
        def fake_service():
            directory=self.remote/"metadata/snapshot_requests"
            while not stop.wait(.02):
                for path in directory.glob("*.json"):
                    request=json.loads(path.read_bytes())
                    response_dir=self.remote/"metadata/snapshot_responses"
                    response_dir.mkdir(parents=True,exist_ok=True)
                    downloader.save_manifest(self.remote/downloader.PUBLISHED_MANIFEST,next_snapshot)
                    downloader.save_manifest(response_dir/path.name,{"request_id":request["request_id"],
                        "status":"published","snapshot_id":next_snapshot["snapshot_id"],
                        "created_ms":next_snapshot["created_ms"],"high_water_revision":2,
                        "manifest_path":downloader.snapshot_relative(next_snapshot["snapshot_id"])})
                    return
        thread=threading.Thread(target=fake_service)
        thread.start()
        try:
            self.assertEqual(self.sync("--snapshot-timeout","5"),0)
            self.assertEqual(self.local_committed(),next_snapshot)
        finally:
            stop.set()
            thread.join(timeout=10)

    def test_remote_pin_stays_for_old_generation_during_compaction(self):
        old=self.committed_file("a"*32,b"old")
        snapshot=self.committed_snapshot("1"*32,[old],1)
        code=Path(downloader.__file__).read_bytes()
        process=subprocess.Popen([sys.executable,"-B","-u","-c",downloader.BOOTSTRAP],
                                 stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.PIPE)
        try:
            process.stdin.write(f"{len(code)}\n".encode()+code)
            process.stdin.flush()
            downloader.receive_json(process.stdout)
            downloader.send_json(process.stdin,{"op":"list","remote_dir":str(self.remote),
                                                 "published_only":True})
            listing=downloader.receive_json(process.stdout)
            self.assertEqual(listing["manifest"],snapshot)
            pins=list((self.remote/"metadata/snapshot_pins").glob("*.json"))
            self.assertEqual(len(pins),1)
            self.assertEqual(json.loads(pins[0].read_bytes())["snapshot_id"],snapshot["snapshot_id"])
            self.committed_snapshot("2"*32,[self.committed_file("b"*32,b"new")],2)
            target=self.root/"old-copy.parquet"
            downloader.receive_file(process.stdout,process.stdin,old["path"],target,self.messages.append,expected=old)
            self.assertEqual(target.read_bytes(),b"old")
            downloader.send_json(process.stdin,{"op":"quit"})
            process.stdin.close()
            self.assertEqual(process.wait(timeout=20),0)
            self.assertEqual(list((self.remote/"metadata/snapshot_pins").glob("*.json")),[])
        finally:
            if process.poll() is None:
                process.terminate()
                process.wait(timeout=10)
            for stream in (process.stdin,process.stdout,process.stderr):
                stream.close()

    def test_unactivated_root_is_never_recursively_mirrored(self):
        (self.exchange/"5m.csv").write_bytes(b"uncommitted staged data")
        marker=self.remote/"metadata/migration_inventory.json"
        marker.parent.mkdir(parents=True)
        marker.write_text("{}")
        with self.assertRaises(RuntimeError):
            self.sync("--published-only")
        self.assertFalse(self.local.exists())

    def test_committed_unmanaged_conflict_preserved(self):
        file=self.committed_file("a"*32,b"remote")
        self.committed_snapshot("1"*32,[file],1)
        local=self.local/file["path"]
        local.parent.mkdir(parents=True)
        local.write_bytes(b"unrelated")
        self.assertEqual(self.sync("--published-only","--replace-existing"),1)
        self.assertEqual(local.read_bytes(),b"unrelated")
        self.assertFalse((self.local/downloader.PUBLISHED_MANIFEST).exists())

    def test_committed_disconnect_prevents_atomic_replacement(self):
        target=self.local/"existing.parquet"
        target.parent.mkdir(parents=True)
        target.write_bytes(b"previous")
        header={"ok":True,"size":5,"fingerprint":{}}
        expected={"size_bytes":5,"sha256":hashlib.sha256(b"fresh").hexdigest()}
        stream=io.BytesIO(json.dumps(header).encode()+b"\nfr")
        with self.assertRaises(ConnectionError):
            downloader.receive_file(stream,io.BytesIO(),"futures/bybit/file.parquet",target,
                                    self.messages.append,expected=expected)
        self.assertEqual(target.read_bytes(),b"previous")

    def test_explicit_old_immutable_snapshot_on_separate_mirror(self):
        first=self.committed_snapshot("1"*32,[self.committed_file("a"*32,b"old")],1)
        self.committed_snapshot("2"*32,[self.committed_file("b"*32,b"new")],2)
        self.assertEqual(self.sync("--snapshot-id",first["snapshot_id"]),0)
        self.assertEqual(self.local_committed(),first)
        self.assertFalse((self.remote/"metadata/snapshot_requests").exists())

    def test_actual_collector_service_snapshot_and_downloader_protocol(self):
        repo=REPO
        sys.path.insert(0,str(repo/"get_futures_data"))
        try:
            from collector_config import load_config
            from collector_state import Registry
            from collector_markets import Market
            from collector_storage import HotStore
            from collector_archive import ArchivePublisher
            from collector_maintenance import ArchiveMaintenance
            from futures_common import FetchResult,utc_now_ms
            cfg=load_config(repo/"get_futures_data/collector.toml",data_directory=self.remote)
            now=utc_now_ms()
            step=300000
            end=(now-30000)//step*step
            start=end-2*step
            with Registry(cfg.state_path) as reg:
                reg.apply_snapshot("bybit",[Market("AAA","AAAUSDT",listing_ms=start)],now,
                                   retry_ms=5000,change_percent=100)
                market_id=reg.active_markets("bybit")[0]["id"]
                store=HotStore(reg)
                store.commit_window(market_id,"AAAUSDT","5m",start,start+step,
                    FetchResult.success([[start,10,12,9,11,1.5]]),now_ms=now)
                pub=ArchivePublisher(cfg,reg)
                first=pub.publish(now,force=True,consolidate=False)
                store.commit_window(market_id,"AAAUSDT","5m",start+step,end,
                    FetchResult.success([[start+step,11,13,10,12,2.5]]),now_ms=now)
                maintenance=ArchiveMaintenance(cfg,reg)
                with ThreadPoolExecutor(max_workers=1) as download_worker, ThreadPoolExecutor(max_workers=1) as archive_worker:
                    download=download_worker.submit(self.sync,"--snapshot-timeout","10")
                    deadline=time.monotonic()+15
                    while not download.done() and time.monotonic()<deadline:
                        maintenance.tick(archive_worker)
                        time.sleep(.02)
                    self.assertEqual(download.result(timeout=5),0)
                    while maintenance.busy:
                        maintenance.future.result(timeout=10)
                        maintenance.tick(archive_worker,stopping=True)
                local=self.local_committed()
                self.assertNotEqual(local["snapshot_id"],first["snapshot_id"])
                self.assertEqual(local["high_water_revision"],2)
                self.assertEqual(sum(p["row_count"] for p in local["partitions"] if p["interval"]=="5m"),2)
                self.assertEqual(local,pub.verify_current())
        finally:
            sys.path.remove(str(repo/"get_futures_data"))

    def test_repo_local_default_and_protected_roots(self):
        self.assertEqual(downloader.parse_args([]).local_dir, REPO / "data/data_vm")
        for path in (REPO, REPO / "data", REPO / "data/collector", REPO / "data/legacy-prices/futures",
                     REPO / "Symbols", REPO / "data/deprecated-price-output", REPO / "data/storage-benchmark",
                     REPO / "data/migration-test", REPO / "data/rust-vm-test", REPO.parent / "Strategies/data/futures"):
            with self.subTest(path=path), self.assertRaises(ValueError):
                downloader._protect_original(path)
        downloader._protect_original(REPO / "data/data_vm")
        downloader._protect_original(self.local)

    def test_repo_remote_discovery_ignores_benchmarks_and_mirrors(self):
        home = self.root / "home"
        repo = home / "AData" / "Major_cex_price_extraction"
        collector = repo / "data/collector"
        for name in ("data/migration-demo", "data/data_vm", "data/rust-benchmark"):
            path = repo / name / "metadata"
            path.mkdir(parents=True)
            (path / "published_manifest.json").write_text("{}")
        (collector / "metadata").mkdir(parents=True)
        (collector / "metadata/published_manifest.json").write_text("{}")
        with patch.object(Path, "home", return_value=home):
            self.assertEqual(downloader.find_data_root(None), collector.resolve())
            with self.assertRaises(ValueError):
                downloader.find_data_root(str(repo / "data"))
            # Unpublished collector is surfaced to the protocol, which must
            # refuse unactivated data instead of falling back to raw files.
            (collector / "metadata/published_manifest.json").unlink()
            (collector / "metadata/migration_inventory.json").write_text("{}")
            raw = repo / "data/legacy-prices/futures/bybit"
            raw.mkdir(parents=True)
            (raw / "5m.duckdb").write_bytes(b"fixture")
            self.assertEqual(downloader.find_data_root(None), collector.resolve())


if __name__ == "__main__":
    unittest.main()
