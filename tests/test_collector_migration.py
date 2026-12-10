"""Isolated historical conversion, exact-value validation and activation tests."""

from contextlib import redirect_stdout
from dataclasses import replace
from datetime import datetime, timezone, timedelta
from io import StringIO
import csv
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import duckdb
import pyarrow.parquet as pq

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "get_futures_data"))
from collector_migration import main, build_inventory, fingerprint, _partition_source
from collector_archive import ArchivePublisher
from collector_archive_common import ArchiveError, Partition, utc_ms
from collector_config import load_config
from collector_deploy import preflight, sample, assess
from collector_markets import Market
from collector_schedule import SeriesPlanner
from collector_retirement import retirement_plan
from collector_state import Registry
from collector_storage import HotStore
from futures_common import FetchResult, PRICE_HISTORY_TABLE_SQL, utc_now_ms


BASE = datetime(2026, 11, 30)
BASE_MS = utc_ms(BASE.replace(tzinfo=timezone.utc))
STEP = 300000
CONFIG = ROOT / "get_futures_data" / "collector.toml"


def price(symbol, open_time, close=10., volume=1.5, *, duration=timedelta(minutes=5)):
    return (symbol, open_time, 10., 12., 9., close, volume,
            open_time+duration-timedelta(seconds=1))


class MigrationTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root=Path(self.temp.name)
        self.source=self.root/"source"
        self.symbols=self.root/"symbols"
        self.stage=self.root/"stage"
        self.source.mkdir()
        self.symbols.mkdir()
        (self.symbols/"Delisted").mkdir()

    def db(self, exchange, interval, rows, *, metadata=False):
        path=self.source/exchange/f"{interval}.duckdb"
        path.parent.mkdir(parents=True,exist_ok=True)
        with duckdb.connect(str(path)) as c:
            c.execute(PRICE_HISTORY_TABLE_SQL)
            c.executemany("INSERT INTO price_history VALUES (?,?,?,?,?,?,?,?)",rows)
            if metadata:
                c.execute('CREATE TABLE symbol_history_metadata("Symbol" VARCHAR,"First open time" TIMESTAMP,"Verified at" TIMESTAMP)')
                c.execute('INSERT INTO symbol_history_metadata VALUES (?, ?, ?)',["AAAUSDT",BASE,BASE])
        return path

    def run_migration(self,command,*extra):
        with redirect_stdout(StringIO()):
            return main(["--source",str(self.source),"--symbols",str(self.symbols),
                         "--stage-directory",str(self.stage),*extra,command])

    def cfg(self):
        return load_config(CONFIG,data_directory=self.stage)

    def fixture(self):
        rows=[price("AAAUSDT",BASE),price("AAAUSDT",BASE+timedelta(minutes=5)),
              price("AAAUSDT",BASE+timedelta(minutes=10),volume=None),
              price("OLDUSDT",BASE),price("ALIASUSDT",BASE+timedelta(minutes=15))]
        db=self.db("bybit","5m",rows,metadata=True)
        weekly=self.db("bitget","1w",[
            price("BUSDT",BASE-timedelta(hours=8),duration=timedelta(days=7))])
        (self.symbols/"bybit_symbols.csv").write_text("AAAUSDT\nOLDUSDT\nALIASUSDT\n",encoding="utf8")
        (self.symbols/"Delisted/bybit_delisted_symbols.csv").write_text("OLDUSDT\n",encoding="utf8")
        (self.symbols/"bybit_symbols_metadata.csv").write_text(
            f"Symbol,Listing time ms\nAAAUSDT,{BASE_MS}\n",encoding="utf8")
        csv_path=self.source/"bybit/5m/AAAUSDT.csv"
        csv_path.parent.mkdir(parents=True)
        with csv_path.open("w",newline="") as f:
            writer=csv.writer(f)
            writer.writerow(["Open time","Open","High","Low","Close","Volume","Close time"])
            writer.writerow(price("AAAUSDT",BASE)[1:]) # identical duplicate
            writer.writerow(price("AAAUSDT",BASE+timedelta(minutes=5),close=11.)[1:]) # conflict
            writer.writerow(price("AAAUSDT",BASE+timedelta(minutes=20))[1:])
        return db,weekly,csv_path

    def test_stage_verify_activate_preserves_exact_values_and_identity(self):
        sources=self.fixture()
        stamps=[fingerprint(p) for p in sources]
        self.assertEqual(self.run_migration("stage"),0)
        self.assertFalse((self.stage/"metadata/published_manifest.json").exists())
        with Registry(self.cfg().state_path,read_only=True) as reg:
            state=reg.db.execute("SELECT status FROM migration_state").fetchone()[0]
            self.assertEqual(state,"staging")
        self.assertEqual(self.run_migration("stage"),0)  # idempotent resume
        self.assertEqual(self.run_migration("verify"),0)
        self.assertEqual(self.run_migration("activate"),0)
        self.assertEqual([fingerprint(p) for p in sources],stamps)
        with Registry(self.cfg().state_path) as reg:
            pub=ArchivePublisher(self.cfg(),reg)
            manifest=pub.verify_current()
            preservation=manifest["legacy_preservation"]
            self.assertEqual(preservation["source_rows"],9)
            self.assertEqual(preservation["verified_rows_at_migration"],4)
            self.assertEqual(preservation["preserved_rows"],5)
            reasons={k:v for p in preservation["partitions"] for k,v in p["reasons"].items()}
            self.assertEqual(reasons["conflicting_source_key"],2)
            self.assertEqual(reasons["duplicate_source_record"],1)
            self.assertEqual(reasons["invalid_ohlcv"],1)
            self.assertEqual(reasons["noncanonical_open_grid"],1)
            part=next(p for p in manifest["partitions"] if p["exchange"]=="bybit")
            rows=[row for f in part["files"] for row in pq.ParquetFile(self.stage/f["path"]).read().to_pylist()]
            aaa=next(r for r in rows if r["Symbol"]=="AAAUSDT")
            self.assertEqual(aaa["Revision"],0)
            self.assertEqual(utc_ms(aaa["Close time"]),BASE_MS+STEP-1000)
            old=reg.db.execute("SELECT * FROM markets WHERE symbol='OLDUSDT'").fetchone()
            self.assertEqual(old["status"],"delisted")
            aaa_id=reg.db.execute("SELECT id FROM markets WHERE symbol='AAAUSDT'").fetchone()[0]
            planner=SeriesPlanner(self.cfg(),reg)
            now=utc_now_ms()
            planner.sync(now)
            self.assertIsNone(planner.next_live("bybit",now)) # CSV isn't authoritative discovery
            reg.apply_snapshot("bybit",[
                Market("AAAUSDT","AAAUSDT",listing_ms=BASE_MS),
                Market("ALIASUSDT","ALIASUSDT"),
            ],now,retry_ms=5000,change_percent=100)
            accepted=reg.apply_snapshot("bybit",[
                Market("501","AAAUSDT",listing_ms=BASE_MS),
                Market("502","ALIASUSDT"),
            ],now+1000,retry_ms=5000,change_percent=100)
            self.assertTrue(accepted.accepted)
            self.assertEqual(reg.db.execute("SELECT id FROM markets WHERE native_id='AAAUSDT' AND ended_ms IS NULL").fetchone()[0],aaa_id)
            self.assertEqual(reg.db.execute("SELECT provider_native_id FROM legacy_market_identity WHERE symbol='AAAUSDT'").fetchone()[0],"501")
            HotStore(reg).commit_window(aaa_id,"AAAUSDT","5m",BASE_MS,BASE_MS+STEP,
                FetchResult.success([[BASE_MS,10,12,9,11,1.5]]),now_ms=now)
            # Refresh derived scheduler ranges before publishing newly covered data.
            planner.sync(now)
            later=pub.publish(now+1000,force=True,consolidate=True)
            self.assertEqual(later["legacy_preservation"],preservation)
            retirement=retirement_plan(self.cfg(),reg,now=now+20*86400000,min_age_days=1,retain_recent=1)
            self.assertIn("migration_baseline",retirement["protected_snapshots"][manifest["snapshot_id"]])
            self.assertFalse(retirement["retirement_enabled"])
            active=[r for p in later["partitions"] if p["exchange"]=="bybit" and p["interval"]=="5m"
                    for f in p["files"] for r in pq.ParquetFile(self.stage/f["path"]).read().to_pylist()]
            corrected=[r for r in active if r["Symbol"]=="AAAUSDT" and utc_ms(r["Open time"])==BASE_MS]
            self.assertEqual(len(corrected),1)
            self.assertEqual(corrected[0]["Close"],11.)
            self.assertEqual(utc_ms(corrected[0]["Close time"]),BASE_MS+STEP-1)

    def test_partial_selection_cannot_activate(self):
        self.fixture()
        self.run_migration("stage","--only","bitget/1w")
        self.run_migration("verify","--only","bitget/1w")
        with self.assertRaises(ArchiveError):
            self.run_migration("activate","--only","bitget/1w")
        self.assertFalse((self.stage/"metadata/published_manifest.json").exists())

    def test_parallel_verify_checkpoints_still_hash_every_file_on_resume(self):
        self.fixture()
        cfg = self.root/"verify.toml"
        cfg.write_text(CONFIG.read_text().replace("archive_threads = 1", "archive_threads = 4"))
        self.run_migration("stage")
        self.run_migration("verify", "--config", str(cfg), "--verify-workers", "2")
        with patch("collector_migration._verify_dataset", side_effect=AssertionError("unexpected rescan")):
            self.run_migration("verify", "--config", str(cfg), "--verify-workers", "2")
            payload = next((self.stage/"futures").rglob("*.parquet"))
            payload.write_bytes(b"broken generation")
            with self.assertRaises(ArchiveError):
                self.run_migration("verify", "--config", str(cfg), "--verify-workers", "2")
        with self.assertRaises(ArchiveError):
            self.run_migration("activate")

    def test_mixed_source_verification_across_utc_months(self):
        import pc_futures_history as history

        _, _, csv_path = self.fixture()
        with csv_path.open("a", newline="") as f:
            csv.writer(f).writerow(price("AAAUSDT", BASE-timedelta(days=31))[1:])
        self.run_migration("stage")
        self.assertEqual(self.run_migration("verify"), 0)
        with Registry(self.cfg().state_path, read_only=True) as registry:
            months = registry.db.execute(
                "SELECT month FROM migration_partitions WHERE exchange='bybit' ORDER BY month"
            ).fetchall()
            self.assertEqual([r[0] for r in months], [10, 11])
        rows = history.catalog(self.stage, self.root/"catalog", mirror=self.root/"mirror")
        bybit = next(row for row in rows if row["key"] == "bybit/5m")
        # The October observation also predates the declared November listing.
        self.assertEqual(bybit["preserved_rows_by_symbol"], {"AAAUSDT": 5})
        self.assertTrue(bybit["first_open_utc"].startswith("2026-10-30"))

    def test_native_verifier_detects_replaced_row_even_at_equal_count(self):
        import pyarrow as pa
        self.db("bybit", "5m", [price("AAA", BASE), price("AAA", BASE+timedelta(minutes=5))])
        self.run_migration("stage")
        path = next((self.stage/"futures").rglob("*.parquet"))
        with pq.ParquetFile(path) as f:
            table = f.read()
        pq.write_table(pa.concat_tables([table.slice(0,1), table.slice(0,1)]), path)
        with self.assertRaisesRegex(ArchiveError, "migration value-level"):
            self.run_migration("verify")

    def test_pc_history_combines_verified_baseline_and_independent_mirror(self):
        import pyarrow as pa
        import pc_futures_history as history
        import download_price_history as download

        self.fixture()
        self.run_migration("stage")
        with self.assertRaises((ValueError, FileNotFoundError)):
            history.receipt(self.stage)
        self.run_migration("verify")
        self.run_migration("activate")
        doc, base = history.receipt(self.stage)
        self.assertEqual(len(doc["series"]), 3)
        mirror = self.root / "mirror"
        part = next(p for p in base["partitions"] if p["exchange"] == "bybit")
        source = pq.ParquetFile(self.stage / part["files"][0]["path"]).read()
        row = next(r for r in source.to_pylist() if r["Symbol"] == "AAAUSDT")
        row.update({"Close": 11., "Instrument id": "501", "Revision": 1})
        newer = dict(row)
        for name in ("Open time", "Close time"):
            newer[name] += timedelta(minutes=30)
        snapshot = "2"*32
        relative = f"futures/bybit/5m/year=2026/month=11/part-{snapshot}-0000.parquet"
        path = mirror / relative
        path.parent.mkdir(parents=True)
        pq.write_table(pa.Table.from_pylist([row, newer], schema=source.schema), path)
        f = {"path": relative, "row_count": 2, "sha256": download.file_sha256(path),
             "size_bytes": path.stat().st_size}
        remote = {"manifest_version": 1, "snapshot_id": snapshot, "created_ms": BASE_MS,
                  "high_water_revision": 1, "partitions": [{**part, "row_count": 2, "files": [f],
                                                           "coverage": {"verified_rows": 2}}]}
        for rel in (download.PUBLISHED_MANIFEST, download.snapshot_relative(snapshot),
                    f"metadata/pc-aliases/{snapshot}.json"):
            dest = mirror / rel
            dest.parent.mkdir(parents=True, exist_ok=True)
            download.save_manifest(dest, remote if "pc-aliases" not in rel else
                                   {"baseline": base["snapshot_id"], "snapshot": snapshot,
                                    "rows": [["bybit", "AAAUSDT", "501"]]})
        with duckdb.connect() as db:
            history.history_view(db, self.stage, mirror, "bybit", "5m")
            self.assertEqual(db.execute('SELECT count(*),sum("Revision") FROM candles').fetchone(), (5, 2))
            self.assertEqual(db.execute('SELECT count(*) FROM candles WHERE "Instrument id"=\'501\'').fetchone(), (3,))
        self.assertEqual(history.consolidate(self.stage, mirror), 1)
        self.assertEqual(history.consolidate(self.stage, mirror), 0)
        with history.open_history("bybit", "5m", baseline=self.stage, mirror=mirror) as db:
            self.assertEqual(db.execute('SELECT count(*),sum("Revision") FROM candles').fetchone(), (5, 2))
            self.assertEqual(db.execute('SELECT count(*) FROM prices').fetchone(), (5,))

    def test_deployment_gate_and_recovery_after_interrupted_publication(self):
        with self.assertRaises(ValueError):
            preflight(self.cfg())
        self.db("bybit","5m",[price("AAAUSDT",BASE)])
        self.run_migration("stage")
        with self.assertRaises(ValueError):
            preflight(self.cfg())
        with self.assertRaises(ValueError):
            preflight(self.cfg(), standalone=True)
        self.run_migration("verify")
        with self.assertRaises(ValueError):
            preflight(self.cfg())
        with self.assertRaises(ValueError):
            preflight(self.cfg(), standalone=True)
        self.run_migration("activate")
        ready = preflight(self.cfg(),verify_snapshot=True)
        self.assertEqual(ready["state"],"ready")
        self.assertTrue(ready["full_hash_verified"])
        self.assertTrue(ready["manifest_current"])
        self.assertIn("collector heartbeat is not fresh",sample(self.cfg())["alarms"])
        # Startup must permit the normal catalog recovery path, rather than
        # create a crash loop if the manifest pointer write was interrupted.
        (self.stage/"metadata/published_manifest.json").unlink()
        self.assertFalse(preflight(self.cfg())["manifest_current"])
        with self.assertRaises(ArchiveError):
            preflight(self.cfg(),verify_snapshot=True)
        with Registry(self.cfg().state_path) as reg:
            ArchivePublisher(self.cfg(),reg).recover(verify_all=True)
        self.assertTrue(preflight(self.cfg(),verify_snapshot=True)["manifest_current"])

    def test_standalone_startup_accepts_clean_root_and_restart_only(self):
        config = self.cfg()
        self.assertFalse(config.data_directory.exists())
        with self.assertRaises(ValueError):
            preflight(config)
        ready = preflight(config, standalone=True)
        self.assertEqual(ready["mode"], "standalone")
        self.assertIsNone(ready["snapshot_id"])
        self.assertFalse(config.data_directory.exists())
        with self.assertRaisesRegex(ValueError, "configured reserve"):
            preflight(replace(config, min_free_mib=10**12), standalone=True)
        with self.assertRaises(ValueError):
            preflight(config, standalone=True, verify_snapshot=True)
        config.data_directory.mkdir()
        self.assertEqual(preflight(config, standalone=True)["state"], "ready")
        orphan = config.data_directory / "orphan.parquet"
        orphan.touch()
        with self.assertRaisesRegex(ValueError, "Nonempty collector directory"):
            preflight(config, standalone=True)
        orphan.unlink()
        with Registry(config.state_path):
            pass
        self.assertEqual(preflight(config, standalone=True)["state"], "ready")
        with self.assertRaises(ValueError):
            preflight(config)
        manifest = config.data_directory / "metadata/published_manifest.json"
        manifest.write_text("{}", encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "Published manifest exists"):
            preflight(config, standalone=True)
        manifest.unlink()
        with Registry(config.state_path) as registry:
            registry.db.execute("INSERT INTO migration_datasets VALUES ('bybit','5m','{}')")
        with self.assertRaisesRegex(ValueError, "Incomplete migration records"):
            preflight(config, standalone=True)

    def test_acceptance_monitor_flags_live_lag_not_historical_backfill(self):
        status = {"now_ms": 1000, "free_disk_mib": self.cfg().min_free_mib,
                  "collector": {"state":"heartbeat_fresh"},
                  "archive": {"manifest_current":True,"snapshot_age_seconds":0,
                              "migration":{"status":"activated","complete_selection":True}},
                  "exchanges": {"bybit": {"last_success_ms":1000,"intervals": {"5m": {
                      "max_candle_lag_seconds":60,"series_without_verified_candles":0,
                      "gaps":{"backfill":{"candles":10000000}}}}}}}
        self.assertFalse(assess(status,self.cfg()))
        status["exchanges"]["bybit"]["intervals"]["5m"]["max_candle_lag_seconds"]=901
        self.assertIn("bybit/5m: latest candle lag exceeds 900s",assess(status,self.cfg()))

    def test_changed_source_blocks_verify_and_source_root_is_not_overwritten(self):
        _,_,csv_path=self.fixture()
        self.run_migration("stage")
        with csv_path.open("a") as f:
            f.write("\n")
        with self.assertRaises(ArchiveError):
            self.run_migration("verify")
        self.assertFalse((self.stage/"metadata/published_manifest.json").exists())
        with self.assertRaises(ArchiveError):
            main(["--source",str(self.source),"--symbols",str(self.symbols),
                  "--stage-directory",str(self.source),"stage"])

    def test_published_manifest_cannot_be_built_without_activation(self):
        self.db("bybit","5m",[price("AAAUSDT",BASE)])
        self.run_migration("stage")
        with Registry(self.cfg().state_path) as reg:
            with self.assertRaises(ArchiveError):
                ArchivePublisher(self.cfg(),reg).publish(utc_now_ms(),force=True)

    def test_crashed_wal_source_is_read_only_and_lossless(self):
        path=self.source/"hyperliquid/5m.duckdb"
        path.parent.mkdir()
        code=("import duckdb,sys,os; c=duckdb.connect(sys.argv[1]); "
              "c.execute(sys.argv[2]); c.execute('INSERT INTO price_history VALUES (?,?,?,?,?,?,?,?)',"
              "['BTC','2026-11-30 00:00:00',10.,12.,9.,11.,1.5,'2026-11-30 00:04:59']); os._exit(0)")
        subprocess.run([sys.executable,"-B","-c",code,str(path),PRICE_HISTORY_TABLE_SQL],check=True)
        self.assertTrue(path.with_name(path.name+".wal").exists())
        before=fingerprint(path)
        self.run_migration("stage")
        self.run_migration("verify")
        self.assertEqual(fingerprint(path),before)

    def test_missing_imported_symbol_is_not_scheduled_until_actually_discovered(self):
        self.db("mexc","5m",[price("OLD_USDT",BASE),price("ACTIVE_USDT",BASE)])
        self.run_migration("stage")
        self.run_migration("verify")
        self.run_migration("activate")
        with Registry(self.cfg().state_path) as reg:
            now=utc_now_ms()
            reg.apply_snapshot("mexc",[Market("ACTIVE_USDT","ACTIVE_USDT")],
                               now,retry_ms=5000,change_percent=100)
            planner=SeriesPlanner(self.cfg(),reg)
            planner.sync(now)
            job=planner.next_live("mexc",now)
            self.assertEqual(job.symbol,"ACTIVE_USDT")
            self.assertIsNone(planner.next_live("mexc",now,busy=[
                (job.market_id,interval) for interval in self.cfg().intervals]))

    def test_reused_same_provider_symbol_creates_distinct_lifecycle(self):
        self.db("mexc","5m",[price("REUSED_USDT",BASE)])
        self.run_migration("stage")
        self.run_migration("verify")
        self.run_migration("activate")
        with Registry(self.cfg().state_path) as reg:
            old=reg.db.execute("SELECT id FROM markets WHERE symbol='REUSED_USDT'").fetchone()[0]
            now=utc_now_ms()
            result=reg.apply_snapshot("mexc",[Market("REUSED_USDT","REUSED_USDT",listing_ms=BASE_MS+10*STEP)],
                                      now,retry_ms=5000,change_percent=100)
            self.assertTrue(result.accepted)
            current=reg.active_markets("mexc")[0]
            self.assertNotEqual(current["id"],old)
            self.assertEqual(current["lifecycle"],2)
            self.assertEqual(reg.db.execute("SELECT mapping_reason FROM legacy_market_identity").fetchone()[0],"new_lifecycle")
            self.assertEqual(HotStore(reg).coverage(old,"5m"),[(BASE_MS,BASE_MS+STEP)])

    def test_nonfinite_and_microsecond_off_grid_values_are_preserved_exactly(self):
        source=self.db("bybit","5m",[
            price("NANUSDT",BASE,volume=float("nan")),
            price("MICROUSDT",BASE+timedelta(microseconds=123456)),
        ])
        before=fingerprint(source)
        self.run_migration("stage")
        self.run_migration("verify")
        self.run_migration("activate")
        with Registry(self.cfg().state_path,read_only=True) as reg:
            manifest=ArchivePublisher(self.cfg(),reg).verify_current()
            preserved=manifest["legacy_preservation"]
            self.assertEqual(preserved["preserved_rows"],2)
            rows=[r for p in preserved["partitions"] for f in p["files"]
                  for r in pq.ParquetFile(self.stage/f["path"]).read().to_pylist()]
            import math
            self.assertTrue(math.isnan(next(r["Volume"] for r in rows if r["Symbol"]=="NANUSDT")))
            self.assertEqual(next(r["Open time"].microsecond for r in rows if r["Symbol"]=="MICROUSDT"),123456)
        self.assertEqual(fingerprint(source),before)

    def test_native_timestamp_month_filter_matches_original_cast_filter(self):
        month = datetime(2026, 12, 1)
        for native in ("TIMESTAMP", "TIMESTAMP_S", "TIMESTAMP_MS", "TIMESTAMP WITH TIME ZONE"):
            with self.subTest(native=native), duckdb.connect(":memory:") as con:
                con.execute("SET TimeZone='UTC'")
                con.execute(f'''CREATE TABLE source_rows ("Symbol" VARCHAR, "Open time" {native},
                  "Open" DOUBLE, "High" DOUBLE, "Low" DOUBLE, "Close" DOUBLE, "Volume" DOUBLE,
                  "Close time" {native})''')
                con.executemany("INSERT INTO source_rows VALUES (?,?,?,?,?,?,?,?)",[
                    price("PREV",month-timedelta(seconds=1)),
                    price("MICRO",month-timedelta(microseconds=1)),
                    price("BOUNDARY",month),price("NEXT",month+timedelta(days=31)),
                ])
                con.execute('''CREATE TEMP VIEW legacy_native_rows AS SELECT *,
                            'data.duckdb' AS "Source file" FROM source_rows''')
                con.execute('''CREATE TEMP VIEW legacy_rows AS SELECT "Symbol",
                    CAST("Open time" AS TIMESTAMPTZ) AS "Open time", "Open", "High", "Low", "Close", "Volume",
                    CAST("Close time" AS TIMESTAMPTZ) AS "Close time", "Source file" FROM legacy_native_rows''')
                for part in (Partition("bybit","5m",2026,11), Partition("bybit","5m",2026,12)):
                    query = '''SELECT "Symbol",epoch_us("Open time"),"Open","High","Low","Close","Volume",
                               epoch_us("Close time"),"Source file" FROM partition_raw ORDER BY "Symbol"'''
                    _partition_source(con,part)
                    expected = con.execute(query).fetchall()
                    _partition_source(con,part,native)
                    self.assertEqual(con.execute(query).fetchall(),expected)


if __name__=="__main__":
    unittest.main()
