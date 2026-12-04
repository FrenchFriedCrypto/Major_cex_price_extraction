"""Offline archive publication/compaction failure-injection and snapshot tests."""

from dataclasses import replace
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import pyarrow.parquet as pq

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "get_futures_data"))

from collector_archive import ArchivePublisher, _connect, _merge_rows, _write_generation
from collector_archive_common import ArchiveError, Partition, PRICE_SCHEMA, sha256_file, utc_ms
from collector_config import load_config
from collector_markets import Market
from collector_maintenance import (
    ArchiveMaintenance, enqueue_snapshot_request, read_snapshot_response, request_snapshot,
)
from collector_state import Registry
from collector_retirement import retirement_plan
from collector_storage import HotStore
from futures_common import FetchResult


CONFIG = ROOT / "get_futures_data" / "collector.toml"
STEP = 300000
HOUR = 3600000
FOUR_HOURS = 4 * HOUR
MONTH_START = utc_ms(datetime(2026, 11, 1, tzinfo=timezone.utc))
MONTH_END = utc_ms(datetime(2026, 12, 1, tzinfo=timezone.utc))
BASE = MONTH_END - 24 * HOUR


def candle(open_ms, close=10.0):
    return [open_ms, 10.0, 12.0, 9.0, close, 1.5]


class ArchiveTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.config = replace(load_config(CONFIG, data_directory=self.root),
                              exchanges=("bybit",), intervals=("5m",),
                              row_group_rows=2, max_file_rows=4, min_free_mib=0)
        self.registry = Registry(self.config.state_path)
        self.addCleanup(lambda: self.registry.db.close())
        self.publisher = ArchivePublisher(self.config, self.registry)
        self.registry.apply_snapshot("bybit", [Market("native-a", "AAA", listing_ms=BASE),
                                               Market("native-b", "BBB", listing_ms=BASE)],
                                     BASE, retry_ms=5000, change_percent=100)
        self.ids = {m["symbol"]: m["id"] for m in self.registry.active_markets("bybit")}

    def commit(self, symbol, start, rows=1, *, interval="5m", close=10.0):
        step = STEP if interval == "5m" else FOUR_HOURS
        end = start + step * rows
        return HotStore(self.registry).commit_window(
            self.ids[symbol], symbol, interval, start, end,
            FetchResult.success([candle(value, close) for value in range(start, end, step)]),
            now_ms=end + 30000,
        )

    def publish(self, now=BASE + HOUR, *, consolidate=False):
        return self.publisher.publish(now, force=True, consolidate=consolidate)

    def partition(self, manifest, interval="5m", year=2026, month=11):
        return next(p for p in manifest["partitions"]
                    if (p["exchange"], p["interval"], p["year"], p["month"]) ==
                       ("bybit", interval, year, month))

    def file_rows(self, part):
        rows = []
        for file in part["files"]:
            path = self.root / file["path"]
            self.assertEqual(path.stat().st_size, file["size_bytes"])
            self.assertEqual(sha256_file(path), file["sha256"])
            parquet = pq.ParquetFile(path)
            try:
                self.assertEqual(parquet.schema_arrow, PRICE_SCHEMA)
                self.assertLessEqual(parquet.metadata.num_rows, self.config.max_file_rows)
                for group in range(parquet.num_row_groups):
                    meta = parquet.metadata.row_group(group)
                    self.assertLessEqual(meta.num_rows, self.config.row_group_rows)
                    self.assertEqual(meta.column(0).compression, "ZSTD")
                rows.extend(parquet.read().to_pylist())
            finally:
                parquet.close()
        self.assertEqual(len(rows), part["row_count"])
        return rows

    def test_sorted_type_correct_exact_rows_and_bounded_files(self):
        self.commit("BBB", BASE, 3)
        self.commit("AAA", BASE, 3)
        manifest = self.publish()
        part = self.partition(manifest)
        self.assertEqual(len(part["files"]), 2)
        self.assertTrue(all("/year=2026/month=11/" in f["path"] for f in part["files"]))
        rows = self.file_rows(part)
        self.assertEqual([row["Symbol"] for row in rows], ["AAA"] * 3 + ["BBB"] * 3)
        self.assertEqual(rows[0]["Open time"], datetime.fromtimestamp(BASE / 1000, timezone.utc))
        self.assertEqual(utc_ms(rows[0]["Close time"]), BASE + STEP - 1)
        self.assertEqual(rows[0]["Instrument id"], "native-a")
        self.assertEqual(rows[0]["Volume"], 1.5)
        self.assertEqual(part["coverage"]["verified_rows"], 6)
        self.assertEqual(part["coverage"]["status"], "partial")
        self.assertEqual(json.loads(self.publisher.manifest_path.read_bytes()), manifest)
        self.assertEqual(self.publisher.verify_current(), manifest)

    def test_large_correction_merge_and_sort_under_low_memory_limit(self):
        # Many symbols and rows, plus a smaller set of corrected keys. The
        # former window-plus-sort plan exhausted this memory budget.
        config = replace(self.config, archive_memory_mib=128, archive_threads=1,
                         row_group_rows=16384, max_file_rows=262144)
        count, corrections = 1_500_000, 100_000
        scratch = self.root / "low-memory-merge"
        scratch.mkdir()
        with _connect(config, scratch) as connection:
            connection.execute(f'''CREATE VIEW previous_rows AS SELECT
                'SYM'||(i%600)::VARCHAR AS "Symbol",
                make_timestamptz({MONTH_START * 1000} + (i//600)*300000000) AS "Open time",
                10.0::DOUBLE AS "Open", 12.0::DOUBLE AS "High", 9.0::DOUBLE AS "Low",
                10.0::DOUBLE AS "Close", 1.5::DOUBLE AS "Volume",
                make_timestamptz({MONTH_START * 1000} + (i//600)*300000000+299999000) AS "Close time",
                'id-'||(i%600)::VARCHAR AS "Instrument id", 1::BIGINT AS "Lifecycle",
                i::BIGINT AS "Revision" FROM range({count}) AS r(i)''')
            connection.execute(f'''CREATE VIEW hot_delta AS SELECT * REPLACE (
                "Revision"+{count} AS "Revision", 11.0::DOUBLE AS "Close")
                FROM previous_rows WHERE "Revision"<{corrections}''')
            _merge_rows(connection, corrections)
            files = _write_generation(connection, "merged", Partition("bybit", "5m", 2026, 11),
                                      "a" * 32, config, scratch)
            self.assertEqual(sum(file["row_count"] for file in files), count)
            self.assertTrue(all(file["row_count"] <= config.max_file_rows for file in files))
            result = connection.read_parquet([str(self.root / file["path"]) for file in files],
                                             hive_partitioning=False).aggregate('''count(*),
                sum("Revision"), sum("Close"), count(*) FILTER (WHERE "Revision">=1500000)''').fetchone()
            self.assertEqual(result, (count, count * (count - 1) // 2 + corrections * count,
                                      10.0 * count + corrections, corrections))

    def test_daily_append_and_correction_replace_only_affected_partition(self):
        self.commit("AAA", BASE, 2)
        first = self.publish()
        one = self.partition(first)
        self.commit("AAA", BASE + 2 * STEP)
        second = self.publish(BASE + 2 * HOUR)
        two = self.partition(second)
        self.assertEqual(two["files"][:len(one["files"])], one["files"])
        self.assertEqual(two["row_count"], 3)
        self.commit("AAA", BASE, close=11.0)
        third = self.publish(BASE + 3 * HOUR)
        three = self.partition(third)
        self.assertEqual(three["row_count"], 3)
        self.assertFalse({f["path"] for f in two["files"]} & {f["path"] for f in three["files"]})
        self.assertEqual(self.file_rows(three)[0]["Close"], 11.0)
        # Immutable snapshot pins remain valid across replacement.
        self.assertEqual(self.file_rows(one)[0]["Close"], 10.0)
        self.assertEqual(json.loads((self.root / "metadata" / "snapshots" /
                                     f"{first['snapshot_id']}.json").read_bytes()), first)

    def test_prepare_highwater_does_not_lose_concurrent_commits(self):
        self.commit("AAA", BASE)
        prepared = self.publisher.prepare(BASE + HOUR, force=True, consolidate=False)
        self.commit("AAA", BASE + STEP)
        first = self.publisher.commit(prepared)
        self.assertEqual(first["high_water_revision"], 1)
        self.assertEqual(self.partition(first)["row_count"], 1)
        second = self.publish(BASE + 2 * HOUR)
        self.assertEqual(second["high_water_revision"], 2)
        self.assertEqual(self.partition(second)["row_count"], 2)

    def test_closed_month_schedule_and_late_repair(self):
        self.commit("AAA", BASE)
        first = self.publish(MONTH_END + HOUR - 1, consolidate=True)
        self.assertFalse(self.partition(first)["compacted"])
        self.assertFalse(self.publisher.is_due(MONTH_END + HOUR - 1))
        self.assertTrue(self.publisher.is_due(MONTH_END + HOUR))
        compacted = self.publisher.publish(MONTH_END + HOUR, consolidate=True)
        part = self.partition(compacted)
        self.assertTrue(part["compacted"])
        self.assertEqual(part["coverage"]["status"], "partial")
        self.assertEqual(self.registry.db.execute("SELECT COUNT(*) FROM archive_compactions").fetchone()[0], 1)
        repeated = self.publisher.publish(MONTH_END + HOUR + 1000, consolidate=True)
        self.assertEqual(repeated["snapshot_id"], compacted["snapshot_id"])
        self.commit("AAA", BASE + STEP)
        repaired = self.publish(MONTH_END + 2 * HOUR)
        new = self.partition(repaired)
        self.assertTrue(new["compacted"])
        self.assertNotEqual(part["generation"], new["generation"])
        self.assertEqual(new["row_count"], 2)
        self.assertEqual(self.registry.db.execute("SELECT COUNT(*) FROM archive_compactions").fetchone()[0], 2)

    def test_year_segment_for_four_hour_and_complete_month(self):
        self.config = replace(self.config, intervals=("4h",), row_group_rows=32, max_file_rows=1024)
        self.publisher = ArchivePublisher(self.config, self.registry)
        # Both markets listed at BASE, then supply all six 4h opens until close.
        for symbol in ("AAA", "BBB"):
            self.commit(symbol, BASE, 6, interval="4h")
        manifest = self.publish(MONTH_END + HOUR, consolidate=True)
        part = self.partition(manifest, "4h")
        self.assertEqual(part["coverage"]["status"], "complete")
        self.assertEqual(part["row_count"], 12)
        self.assertTrue(part["compacted"])
        self.assertEqual(len(part["files"]), 1)
        self.assertIn("/4h/year=2026/month-11-", part["files"][0]["path"])
        self.assertNotIn("/month=11/", part["files"][0]["path"])
        self.file_rows(part)

    def test_crash_after_catalog_commit_recovery_retains_previous_snapshot(self):
        self.commit("AAA", BASE)
        first = self.publish()
        self.commit("AAA", BASE + STEP)
        prepared = self.publisher.prepare(BASE + 2 * HOUR, force=True, consolidate=False)
        with patch.object(self.publisher, "_publish_manifest", side_effect=OSError("simulated crash")):
            with self.assertRaises(OSError):
                self.publisher.commit(prepared)
        self.assertEqual(json.loads(self.publisher.manifest_path.read_bytes()), first)
        self.assertEqual(self.registry.db.execute("SELECT COUNT(*) FROM hot_candles").fetchone()[0], 2)
        self.registry.db.close()
        self.registry = Registry(self.config.state_path)
        self.publisher = ArchivePublisher(self.config, self.registry)
        recovered = self.publisher.recover()
        self.assertEqual(recovered, prepared.manifest)
        self.assertEqual(self.publisher.verify_current(), recovered)
        self.assertEqual(self.file_rows(self.partition(first))[0]["Close"], 10.0)

    def test_uncommitted_preparation_and_disk_full_keep_old_manifest(self):
        self.commit("AAA", BASE)
        first = self.publish()
        self.commit("AAA", BASE + STEP)
        abandoned = self.publisher.prepare(BASE + 2 * HOUR, force=True, consolidate=False)
        self.assertEqual(self.publisher.recover(), first)
        with patch("collector_archive.check_free_space", side_effect=ArchiveError("disk full")):
            with self.assertRaises(ArchiveError):
                self.publisher.commit(abandoned)
        self.assertEqual(self.publisher.verify_current(), first)
        second = self.publish(BASE + 3 * HOUR)
        self.assertEqual(self.partition(second)["row_count"], 2)
        with self.assertRaises(ArchiveError):
            self.publisher.commit(abandoned)

    def test_corruption_refuses_recovery_and_pruning(self):
        self.commit("AAA", BASE)
        first = self.publish()
        file = self.root / self.partition(first)["files"][0]["path"]
        with file.open("r+b") as stream:
            stream.seek(10)
            stream.write(b"CORRUPT")
        with self.assertRaises(ArchiveError):
            self.publisher.verify_current()
        with self.assertRaises(ArchiveError):
            self.publisher.prepare_prune(MONTH_END + 10 * 24 * HOUR)
        self.assertEqual(self.registry.db.execute("SELECT COUNT(*) FROM hot_candles").fetchone()[0], 1)

    def test_eviction_preserves_recent_tail_and_newer_revisions(self):
        self.commit("AAA", BASE, 2)
        self.commit("BBB", MONTH_END + STEP)
        first = self.publish(MONTH_END + HOUR)
        at = BASE + 49 * HOUR
        prepared = self.publisher.prepare_prune(at)
        # A correction committed after the eviction proof is not deleted.
        self.commit("AAA", BASE, close=11.0)
        self.assertEqual(self.publisher.commit_prune(prepared), 1)
        rows = self.registry.db.execute("SELECT symbol,open_ms,close FROM hot_candles ORDER BY open_ms").fetchall()
        self.assertEqual([tuple(r) for r in rows], [("AAA", BASE, 11.0), ("BBB", MONTH_END + STEP, 10.0)])
        self.assertEqual(HotStore(self.registry).coverage(self.ids["AAA"], "5m"), [(BASE, BASE + 2 * STEP)])
        second = self.publish(at)
        self.assertEqual(self.partition(second)["row_count"], 2)
        self.assertEqual(self.file_rows(self.partition(second))[0]["Close"], 11.0)
        self.assertEqual(self.publisher.prune_retained(at), 1)
        self.assertEqual(self.registry.db.execute("SELECT COUNT(*) FROM hot_candles").fetchone()[0], 1)
        self.assertEqual(self.file_rows(self.partition(first))[0]["Close"], 10.0)

    def test_eviction_validates_values_not_just_key_or_revision(self):
        self.commit("AAA", BASE)
        self.publish()
        self.registry.db.execute("UPDATE hot_candles SET close=11.0")
        with self.assertRaises(ArchiveError):
            self.publisher.prune_retained(BASE + 49 * HOUR)
        self.assertEqual(self.registry.db.execute("SELECT COUNT(*) FROM hot_candles").fetchone()[0], 1)

    def test_retention_is_independent_for_five_minute_and_four_hour_data(self):
        self.config = replace(self.config, intervals=("5m", "4h"))
        self.publisher = ArchivePublisher(self.config, self.registry)
        self.commit("AAA", BASE)
        self.commit("AAA", BASE, interval="4h")
        self.publish(MONTH_END + HOUR, consolidate=True)
        self.assertEqual(self.publisher.prune_retained(BASE + 49 * HOUR), 1)
        self.assertEqual(self.registry.db.execute("SELECT interval FROM hot_candles").fetchone()[0],
                         "4h")
        self.assertEqual(self.publisher.prune_retained(BASE + 173 * HOUR), 1)
        self.assertEqual(self.registry.db.execute("SELECT COUNT(*) FROM hot_candles").fetchone()[0], 0)
        self.assertEqual(self.publisher.verify_current()["high_water_revision"], 2)

    def test_unknown_listing_boundary_is_not_reported_complete(self):
        self.config = replace(self.config, row_group_rows=64, max_file_rows=1024)
        self.publisher = ArchivePublisher(self.config, self.registry)
        # Simulate a newly observed third instrument without a listing date.
        self.registry.apply_snapshot("bybit", [Market("native-a", "AAA", listing_ms=BASE),
                                               Market("native-b", "BBB", listing_ms=BASE),
                                               Market("native-c", "CCC")],
                                     BASE + 1000, retry_ms=5000, change_percent=100)
        self.commit("AAA", BASE, 288)
        self.commit("BBB", BASE, 288)
        part = self.partition(self.publish(MONTH_END + HOUR, consolidate=True))
        self.assertEqual(part["coverage"]["missing_known_rows"], 0)
        self.assertEqual(part["coverage"]["uncertain_lifecycles"], 1)
        self.assertEqual(part["coverage"]["status"], "partial")

    def test_coverage_mismatch_refuses_publication(self):
        self.commit("AAA", BASE, 2)
        self.registry.db.execute("DELETE FROM hot_candles WHERE open_ms=?", (BASE,))
        with self.assertRaises(ArchiveError):
            self.publish()
        self.assertFalse(self.publisher.manifest_path.exists())
        self.assertEqual(self.registry.db.execute("SELECT COUNT(*) FROM archive_snapshots").fetchone()[0], 0)

    def test_all_missing_historical_hot_rows_are_not_silently_ignored(self):
        self.commit("AAA", BASE)
        self.registry.db.execute("DELETE FROM hot_candles")
        # November is neither the current nor previous month. Verified coverage
        # still identifies the missing historical partition.
        with self.assertRaises(ArchiveError):
            self.publish(MONTH_END + 75 * 24 * HOUR)
        self.assertFalse(self.publisher.manifest_path.exists())

    def test_new_file_corruption_between_prepare_and_commit_is_rejected(self):
        self.commit("AAA", BASE)
        prepared = self.publisher.prepare(BASE + HOUR, force=True, consolidate=False)
        path = self.root / self.partition(prepared.manifest)["files"][0]["path"]
        with path.open("r+b") as stream:
            stream.seek(20)
            stream.write(b"BROKEN")
        with self.assertRaises(ArchiveError):
            self.publisher.commit(prepared)
        self.assertFalse(self.publisher.manifest_path.exists())

    def test_on_demand_requests_receive_consistent_separate_snapshots(self):
        self.commit("AAA", BASE)
        now = BASE + HOUR
        service = ArchiveMaintenance(self.config, self.registry, clock=lambda: now)
        first_token = enqueue_snapshot_request(self.config, now_ms=now)
        with ThreadPoolExecutor(max_workers=1) as executor:
            service.tick(executor)
            service.future.result(timeout=15)
            # The first worker captured revision 1; later requests must NOT
            # be answered by that now-stale snapshot.
            self.commit("AAA", BASE + STEP)
            second_token = enqueue_snapshot_request(self.config, now_ms=now)
            service.tick(executor)
            first = read_snapshot_response(self.config, first_token)
            self.assertEqual(first["high_water_revision"], 1)
            self.assertIsNone(read_snapshot_response(self.config, second_token))
            service.future.result(timeout=15)
            service.tick(executor, stopping=True)
        second = read_snapshot_response(self.config, second_token)
        self.assertEqual(second["high_water_revision"], 2)
        self.assertNotEqual(first["snapshot_id"], second["snapshot_id"])
        for response in (first, second):
            self.assertEqual(response["status"], "published")
            pinned = json.loads((self.root / response["manifest_path"]).read_bytes())
            self.assertEqual(pinned["high_water_revision"], response["high_water_revision"])
        fallback = request_snapshot(self.config, timeout_seconds=0)
        self.assertEqual(fallback["status"], "unavailable")
        self.assertEqual(fallback["latest_published_snapshot_id"], second["snapshot_id"])
        self.assertIn("latest_published_age_seconds", fallback)

    def test_actual_process_exit_after_catalog_commit_recovers(self):
        self.commit("AAA", BASE)
        first = self.publish()
        self.commit("AAA", BASE + STEP)
        self.registry.db.close()
        command = """
import os, sys
from dataclasses import replace
from pathlib import Path
sys.path.insert(0, sys.argv[1])
from collector_archive import ArchivePublisher
from collector_config import load_config
from collector_state import Registry
config = replace(load_config(Path(sys.argv[2]), data_directory=Path(sys.argv[3])),
                 exchanges=("bybit",), intervals=("5m",), row_group_rows=2, max_file_rows=4, min_free_mib=0)
registry = Registry(config.state_path)
publisher = ArchivePublisher(config, registry)
prepared = publisher.prepare(int(sys.argv[4]), force=True, consolidate=False)
publisher._publish_manifest = lambda manifest: os._exit(73)
publisher.commit(prepared)
""".strip()
        try:
            process = subprocess.run([sys.executable, "-c", command, str(ROOT / "get_futures_data"),
                                      str(CONFIG), str(self.root), str(BASE + 2 * HOUR)],
                                     capture_output=True, timeout=30, text=True)
            self.assertEqual(process.returncode, 73, process.stderr)
            self.assertEqual(json.loads(self.publisher.manifest_path.read_bytes()), first)
        finally:
            self.registry = Registry(self.config.state_path)
            self.publisher = ArchivePublisher(self.config, self.registry)
        recovered = self.publisher.recover()
        self.assertEqual(recovered["high_water_revision"], 2)
        self.assertEqual(self.partition(recovered)["row_count"], 2)
        self.assertEqual(self.publisher.verify_current(), recovered)

    def test_schema_one_upgrade_keeps_hot_state(self):
        self.commit("AAA", BASE)
        # Model the schema at the previous implementation checkpoint.
        for table in ("archive_compactions", "archive_partitions", "archive_state", "archive_snapshots"):
            self.registry.db.execute(f"DROP TABLE {table}")
        self.registry.db.execute("PRAGMA user_version=1")
        self.registry.db.close()
        self.registry = Registry(self.config.state_path)
        self.publisher = ArchivePublisher(self.config, self.registry)
        self.assertEqual(self.registry.db.execute("PRAGMA user_version").fetchone()[0], 4)
        self.assertEqual(self.registry.db.execute("SELECT COUNT(*) FROM hot_candles").fetchone()[0], 1)
        self.assertEqual(self.partition(self.publish())["row_count"], 1)

    def test_explicit_non_default_interval_remains_publishable(self):
        self.config = replace(self.config, intervals=("1M",))
        self.publisher = ArchivePublisher(self.config, self.registry)
        HotStore(self.registry).commit_window(
            self.ids["AAA"], "AAA", "1M", MONTH_START, MONTH_END,
            FetchResult.success([candle(MONTH_START)]), now_ms=MONTH_END + 30000)
        manifest = self.publish(MONTH_END + HOUR, consolidate=True)
        part = self.partition(manifest, "1M")
        self.assertEqual(part["row_count"], 1)
        self.assertEqual(utc_ms(self.file_rows(part)[0]["Close time"]), MONTH_END - 1)

    def test_utc_month_bounds_leap_year_and_year_rollover(self):
        leap = Partition("bybit", "5m", 2024, 2)
        self.assertEqual(leap.bounds[1] - leap.bounds[0], 29 * 24 * HOUR)
        self.assertEqual(leap.due_ms(self.config), leap.bounds[1] + HOUR)
        december = Partition("bybit", "4h", 2026, 12)
        self.assertEqual(december.bounds[1], utc_ms(datetime(2027, 1, 1, tzinfo=timezone.utc)))
        self.assertEqual(december.due_ms(self.config), december.bounds[1] + HOUR)

    def test_retirement_plan_protects_pinned_and_current_snapshots_without_deleting(self):
        self.commit("AAA", BASE)
        first=self.publish()
        self.commit("AAA", BASE, close=11.)
        second=self.publish(BASE+2*HOUR)
        self.commit("AAA", BASE, close=10.5)
        third=self.publish(BASE+3*HOUR)
        pin_dir=self.root/"metadata"/"snapshot_pins"
        pin_dir.mkdir()
        token="a"*32
        (pin_dir/f"{token}.json").write_text(json.dumps({"pin_version":1,"pin_id":token,
            "snapshot_id":second["snapshot_id"],"created_ms":BASE+3*HOUR}))
        report=retirement_plan(self.config,self.registry,now=BASE+20*24*HOUR,
                               min_age_days=1,retain_recent=1)
        self.assertIn("reader_pin",report["protected_snapshots"][second["snapshot_id"]])
        self.assertIn("current",report["protected_snapshots"][third["snapshot_id"]])
        self.assertEqual(report["candidate_snapshots"],[first["snapshot_id"]])
        self.assertEqual({f["path"] for f in report["candidate_files"]},
                         {f["path"] for f in self.partition(first)["files"]})
        self.assertTrue(all((self.root/f["path"]).exists() for f in report["candidate_files"]))


if __name__ == "__main__":
    unittest.main()
