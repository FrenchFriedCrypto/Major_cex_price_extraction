"""Deterministic offline tests for durable candle scheduling and repairs."""

from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import replace
from datetime import datetime, timezone
import importlib
from pathlib import Path
import sqlite3
import sys
import tempfile
import threading
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "get_futures_data"))

from collector_adapters import ExchangeAdapter
from collector_archive import ArchivePublisher
from collector_archive_common import ArchiveError, Partition, partition_coverage
from collector_audit import IntegrityAuditor
from collector_config import load_config
from collector_health import collector_status
from collector_markets import Market, hyperliquid_markets, DiscoveryError
from collector_maintenance import ArchiveMaintenance, enqueue_snapshot_request, read_snapshot_response
from collector_schedule import CandleJob, SeriesPlanner, documented_history_floor, response_spans, retreat
from collector_service import ContinuousCollector, ExchangeWorkerPool
from collector_state import Registry, HISTORY_PROBE_INTERVAL_MS, history_availability
from collector_storage import HotStore
from futures_collector import DiscoveryScheduler
from futures_common import (FetchResult, FetchStatus, RequestResult, RequestStatus,
                            KlineValidationError, expected_open_times, validate_raw_kline_rows)
import futures_rate_limit as rate


CONFIG = ROOT / "get_futures_data" / "collector.toml"
STEP = 300000
FOUR_HOURS = 14400000
DELAY = 30000
BASE = int(datetime(2026, 11, 30, tzinfo=timezone.utc).timestamp() * 1000)


def candle(open_ms, close=10):
    return [open_ms, 10, 12, 9, close, 1.5]


def success(job, *, close=10):
    return FetchResult.success(candle(t, close) for t in expected_open_times(
        job.start_ms, job.end_ms, job.interval))


class FakeAdapter:
    def __init__(self, limit=3):
        self.limit = limit
    def batch_limit(self, interval):
        return self.limit
    def fetch(self, job):
        return success(job)


class DeferredNetwork:
    def __init__(self):
        self.calls = []
    def submit(self, exchange, function, *args):
        future = Future()
        self.calls.append((exchange, function, args, future))
        return future


class SchedulingTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        base = load_config(CONFIG, data_directory=Path(self.temp.name))
        options = replace(base.scheduling, history_start_ms=BASE - 24 * STEP,
                          four_hour_stagger_seconds=0, revision_enabled=False)
        self.config = replace(base, exchanges=("bybit",), intervals=("5m",),
                              scheduling=options, min_free_mib=0, row_group_rows=16, max_file_rows=1024)
        self.registry = Registry(self.config.state_path)
        self.addCleanup(lambda: self.registry.db.close())
        self.now = BASE + 2 * STEP + DELAY

    def markets(self, markets, *, at=BASE, exchange="bybit"):
        self.registry.apply_snapshot(exchange, markets, at, retry_ms=5000, change_percent=100)
        return {m["symbol"]: m["id"] for m in self.registry.active_markets(exchange)}

    def service(self):
        planner = SeriesPlanner(self.config, self.registry, batch_limit=lambda ex, interval: 3,
                                jitter=lambda seconds: seconds)
        discovery = DiscoveryScheduler(
            self.config, self.registry, discover_fn=lambda ex: [Market("test", "TEST")],
            clock=lambda: self.now)
        return ContinuousCollector(self.config, self.registry, discovery,
                                   adapters={ex: FakeAdapter() for ex in self.config.exchanges},
                                   clock=lambda: self.now, planner=planner)

    def seed(self, market_id, symbol, start, end, interval="5m"):
        HotStore(self.registry).commit_window(
            market_id, symbol, interval, start, end,
            FetchResult.success(candle(t) for t in expected_open_times(start, end, interval)),
            now_ms=end + DELAY)

    def state(self, market_id, interval="5m"):
        return dict(self.registry.db.execute("SELECT * FROM candle_series WHERE market_id=? AND interval=?",
                                             (market_id, interval)).fetchone())

    def test_pc_receipt_skips_only_matched_ranges_and_can_be_withdrawn(self):
        import json
        from pc_history_coverage import RECEIPT, checksum
        listing = BASE - 8 * STEP
        mid = self.markets([Market("501", "AAA", listing_ms=listing)])["AAA"]
        item = {"exchange": "bybit", "symbol": "AAA", "interval": "5m", "listing_ms": listing,
                "first_verified_end_ms": listing + STEP, "delisted": False,
                "ranges": [[listing, listing + 2 * STEP], [listing + 3 * STEP, BASE]]}
        path = self.config.data_directory / RECEIPT
        path.write_text(json.dumps({"version": 1, "baseline": "1"*32, "series": [item],
                                    "sha256": checksum([item])}))
        service = self.service()
        service.planner.sync(self.now)
        live = service.planner.next_live("bybit", self.now)
        self.assertTrue(service.complete(live, success(live), self.now))
        gap = service.planner.next_background("bybit", self.now)
        self.assertEqual((gap.start_ms, gap.end_ms), (listing + 2 * STEP, listing + 3 * STEP))
        self.assertTrue(service.complete(gap, success(gap), self.now))
        self.assertIsNone(service.planner.next_background("bybit", self.now))
        part = Partition("bybit", "5m", 2026, 11)
        summary, _ = partition_coverage(self.registry.db, part, self.now, self.config)
        self.assertEqual(summary["pc_archive_coverage_in_vm_gaps"], {"rows": 7, "ranges": 2})
        self.assertEqual(summary["verified_rows"], 3)
        self.assertEqual(service.planner._coverage(mid, "5m"), [(gap.start_ms, gap.end_ms),
                                                               (live.start_ms, live.end_ms)])
        IntegrityAuditor(self.config, self.registry).prepare()
        self.registry.db.execute("UPDATE markets SET listing_ms=? WHERE id=?", (listing - STEP, mid))
        restarted = self.service()
        restarted.planner.sync(self.now)
        self.assertFalse(any(g.pc_backed for g in restarted.planner.gaps(mid, "5m")))
        self.registry.db.execute("UPDATE markets SET listing_ms=? WHERE id=?", (listing, mid))
        restarted = self.service()
        restarted.planner.sync(self.now)
        self.assertTrue(any(g.pc_backed for g in restarted.planner.gaps(mid, "5m")))
        path.unlink()
        restarted.planner.sync(self.now + 11000)
        self.assertFalse(any(g.pc_backed for g in restarted.planner.gaps(mid, "5m")))

    def test_partial_response_spans_follow_calendar_candle_boundaries(self):
        jan, feb, mar, apr, may = [int(datetime(2024, month, 1, tzinfo=timezone.utc).timestamp() * 1000)
                                  for month in range(1, 6)]
        self.assertEqual(response_spans("1M", jan, may, [apr, jan, mar, jan]),
                         [(jan, feb, True), (feb, mar, False), (mar, may, True)])
        with self.assertRaisesRegex(ValueError, "outside the requested candle grid"):
            response_spans("1M", jan, may, [feb + 1000])

    def test_settlement_and_native_four_hour_stagger(self):
        self.config = replace(self.config, intervals=("5m", "4h"),
                              scheduling=replace(self.config.scheduling, four_hour_stagger_seconds=900))
        ids = self.markets([Market("A", "AAA", listing_ms=BASE),
                            Market("B", "BBB", listing_ms=BASE)])
        svc = self.service()
        svc.planner.sync(BASE + STEP + DELAY - 1)
        self.assertIsNone(svc.planner.next_live("bybit", BASE + STEP + DELAY - 1))
        svc.planner.sync(BASE + STEP + DELAY)
        job = svc.planner.next_live("bybit", BASE + STEP + DELAY)
        self.assertEqual((job.interval, job.start_ms, job.end_ms), ("5m", BASE, BASE + STEP))
        svc.planner.sync(BASE + FOUR_HOURS + DELAY)
        for market_id in ids.values():
            s = self.state(market_id, "4h")
            self.assertEqual(s["live_target_ms"], BASE + FOUR_HOURS)
            self.assertGreaterEqual(s["live_due_ms"], BASE + FOUR_HOURS + DELAY)
            self.assertLess(s["live_due_ms"], BASE + FOUR_HOURS + DELAY + 900000)
        self.assertNotEqual(self.state(ids["AAA"], "4h")["live_due_ms"],
                            self.state(ids["BBB"], "4h")["live_due_ms"])
        self.assertEqual(svc.planner.next_live("bybit", BASE + FOUR_HOURS + DELAY).interval, "5m")

    def test_outage_coalesces_latest_then_repairs_interior_before_head(self):
        mid = self.markets([Market("A", "AAA", listing_ms=BASE - 4 * STEP)])["AAA"]
        self.seed(mid, "AAA", BASE, BASE + STEP)
        svc = self.service()
        self.now = BASE + 10 * STEP + DELAY
        svc.planner.sync(self.now)
        job = svc.planner.next_live("bybit", self.now)
        self.assertEqual((job.start_ms, job.end_ms), (BASE + 8 * STEP, BASE + 10 * STEP))
        self.assertTrue(svc.complete(job, success(job), self.now))
        gaps = svc.planner.gaps(mid, "5m")
        self.assertEqual([(g.start_ms, g.end_ms, g.kind) for g in gaps], [
            (BASE - 4 * STEP, BASE, "backfill"), (BASE + STEP, BASE + 8 * STEP, "repair")])
        repair = svc.planner.next_background("bybit", self.now)
        self.assertEqual((repair.kind, repair.start_ms, repair.end_ms), ("repair", BASE + STEP, BASE + 4 * STEP))
        self.assertTrue(svc.complete(repair, success(repair), self.now))
        # Reconstruct planner state from durable SQLite after a restart.
        self.registry.db.close()
        self.registry = Registry(self.config.state_path)
        svc = self.service()
        svc.planner.sync(self.now)
        self.assertIsNone(svc.planner.next_live("bybit", self.now))
        self.assertEqual(svc.planner.next_background("bybit", self.now).start_ms, BASE + 4 * STEP)

    def test_partial_live_result_never_commits_and_retries_latest_only(self):
        mid = self.markets([Market("A", "AAA", listing_ms=BASE)])["AAA"]
        svc = self.service()
        svc.planner.sync(self.now)
        job = svc.planner.next_live("bybit", self.now)
        self.assertFalse(svc.complete(job, FetchResult.success([candle(BASE + STEP)]), self.now))
        self.assertEqual(HotStore(self.registry).coverage(mid, "5m"), [])
        state = self.state(mid)
        self.assertEqual(state["last_result"], "partial")
        self.assertEqual(state["live_failures"], 1)
        self.assertIsNone(svc.planner.next_live("bybit", state["live_next_attempt_ms"] - 1))
        self.now = state["live_next_attempt_ms"]
        retry = svc.planner.next_live("bybit", self.now)
        self.assertEqual((retry.start_ms, retry.end_ms), (BASE + STEP, BASE + 2 * STEP))
        self.assertTrue(svc.complete(retry, success(retry), self.now))
        self.assertEqual(HotStore(self.registry).coverage(mid, "5m"), [(BASE + STEP, BASE + 2 * STEP)])
        self.assertEqual([(g.start_ms, g.end_ms) for g in svc.planner.gaps(mid, "5m")], [(BASE, BASE + STEP)])

    def test_retry_state_persists_and_empty_head_is_not_permanent(self):
        mid = self.markets([Market("A", "AAA")])["AAA"]
        svc = self.service()
        svc.planner.sync(self.now)
        live = svc.planner.next_live("bybit", self.now)
        svc.complete(live, success(live), self.now)
        gap = svc.planner.next_background("bybit", self.now)
        self.assertEqual(gap.kind, "backfill")
        self.assertFalse(svc.complete(gap, FetchResult.success([]), self.now))
        deferred = svc.planner.gaps(mid, "5m")
        self.assertEqual(len(deferred), 1)
        self.assertEqual((deferred[0].status, deferred[0].failure_kind), ("pending", "empty"))
        self.assertGreater(deferred[0].next_attempt_ms, self.now)
        self.registry.db.close()
        self.registry = Registry(self.config.state_path)
        svc = self.service()
        svc.planner.sync(self.now)
        self.assertEqual(svc.planner.gaps(mid, "5m"), deferred)
        self.assertIsNone(svc.planner.next_background("bybit", self.now))

    def test_partial_repair_splits_bounded_windows_without_accepting_partial_rows(self):
        mid = self.markets([Market("A", "AAA", listing_ms=BASE)])["AAA"]
        self.seed(mid, "AAA", BASE, BASE + STEP)
        self.seed(mid, "AAA", BASE + 4 * STEP, BASE + 5 * STEP)
        self.now = BASE + 5 * STEP + DELAY
        svc = self.service()
        svc.planner.sync(self.now)
        job = svc.planner.next_background("bybit", self.now)
        self.assertEqual((job.kind, job.start_ms, job.end_ms), ("repair", BASE + STEP, BASE + 4 * STEP))
        self.assertFalse(svc.complete(job, FetchResult.success([candle(BASE + STEP)]), self.now))
        gap = svc.planner.gaps(mid, "5m")[0]
        self.assertEqual(gap.batch_limit, 1)
        self.assertEqual(self.registry.db.execute("SELECT COUNT(*) FROM hot_candles").fetchone()[0], 2)
        self.now = gap.next_attempt_ms
        smaller = svc.planner.next_background("bybit", self.now)
        self.assertEqual(smaller.end_ms - smaller.start_ms, STEP)
        self.assertTrue(svc.complete(smaller, success(smaller), self.now))
        self.assertEqual(svc.planner.gaps(mid, "5m")[0].start_ms, BASE + 2 * STEP)

    def test_partial_repair_retries_exact_observed_runs_before_missing_ranges(self):
        mid = self.markets([Market("A", "AAA", listing_ms=BASE)])["AAA"]
        self.seed(mid, "AAA", BASE, BASE + STEP)
        self.seed(mid, "AAA", BASE + 11 * STEP, BASE + 12 * STEP)
        self.now = BASE + 12 * STEP + DELAY
        svc = self.service()
        svc.planner.batch_limit = lambda *_: 10
        svc.planner.sync(self.now)
        job = svc.planner.next_background("bybit", self.now)
        self.assertEqual((job.start_ms, job.end_ms), (BASE + STEP, BASE + 11 * STEP))
        rows = [candle(BASE + i * STEP) for i in (10, 9, 8, 7, 6, 4, 3, 3)]
        self.assertFalse(svc.complete(job, FetchResult.success(rows), self.now))
        store = HotStore(self.registry)
        self.assertEqual(store.coverage(mid, "5m"), [(BASE, BASE + STEP),
                                                     (BASE + 11 * STEP, BASE + 12 * STEP)])
        self.assertEqual(self.registry.db.execute("SELECT COUNT(*) FROM hot_candles").fetchone()[0], 2)
        gaps = svc.planner.gaps(mid, "5m")
        self.assertEqual([(g.start_ms, g.end_ms, g.failure_kind, g.batch_limit) for g in gaps],
                         [(BASE + STEP, BASE + 3 * STEP, "empty", 2),
                          (BASE + 3 * STEP, BASE + 5 * STEP, "partial", 2),
                          (BASE + 5 * STEP, BASE + 6 * STEP, "empty", 1),
                          (BASE + 6 * STEP, BASE + 11 * STEP, "partial", 5)])
        retry_at = self.now + self.config.scheduling.retry_base_seconds * 1000
        self.assertIsNone(svc.planner.next_background("bybit", retry_at - 1))
        expected = {(BASE + 3 * STEP, BASE + 5 * STEP), (BASE + 6 * STEP, BASE + 11 * STEP)}
        for _ in range(2):
            retry = svc.planner.next_background("bybit", retry_at)
            expected.remove((retry.start_ms, retry.end_ms))
            self.assertTrue(svc.complete(retry, success(retry), retry_at))
        self.assertFalse(expected)
        self.assertIsNone(svc.planner.next_background("bybit", retry_at))
        self.assertEqual(store.coverage(mid, "5m"), [(BASE, BASE + STEP),
                                                     (BASE + 3 * STEP, BASE + 5 * STEP),
                                                     (BASE + 6 * STEP, BASE + 12 * STEP)])
        self.assertEqual([(g.start_ms, g.end_ms, g.status) for g in svc.planner.gaps(mid, "5m")],
                         [(BASE + STEP, BASE + 3 * STEP, "pending"),
                          (BASE + 5 * STEP, BASE + 6 * STEP, "pending")])
        self.assertEqual(self.registry.db.execute("SELECT COUNT(*) FROM hot_candles").fetchone()[0], 9)

    def test_partial_backfill_uses_exact_available_suffix_and_defers_absent_prefix(self):
        mid = self.markets([Market("A", "AAA", listing_ms=BASE)])["AAA"]
        self.seed(mid, "AAA", BASE + 4 * STEP, BASE + 5 * STEP)
        self.now = BASE + 5 * STEP + DELAY
        svc = self.service()
        svc.planner.batch_limit = lambda *_: 10
        svc.planner.sync(self.now)
        job = svc.planner.next_background("bybit", self.now)
        self.assertEqual((job.kind, job.start_ms, job.end_ms), ("backfill", BASE, BASE + 4 * STEP))
        self.assertFalse(svc.complete(job, FetchResult.success([candle(BASE + 2 * STEP),
                                                                candle(BASE + 3 * STEP)]), self.now))
        self.assertEqual(HotStore(self.registry).coverage(mid, "5m"), [(BASE + 4 * STEP, BASE + 5 * STEP)])
        gap, available = svc.planner.gaps(mid, "5m")
        self.assertEqual((gap.start_ms, gap.end_ms, gap.failure_kind), (BASE, BASE + 2 * STEP, "empty"))
        retry = svc.planner.next_background("bybit", available.next_attempt_ms)
        self.assertEqual((retry.start_ms, retry.end_ms), (BASE + 2 * STEP, BASE + 4 * STEP))
        self.assertTrue(svc.complete(retry, success(retry), available.next_attempt_ms))
        self.assertEqual(svc.planner.gaps(mid, "5m"), [gap])

    def test_observed_subwindow_is_prioritized_over_unattempted_older_backfill(self):
        mid = self.markets([Market("A", "AAA", listing_ms=BASE)])["AAA"]
        self.seed(mid, "AAA", BASE + 9 * STEP, BASE + 10 * STEP)
        self.now = BASE + 10 * STEP + DELAY
        svc = self.service()
        svc.planner.batch_limit = lambda *_: 4
        svc.planner.sync(self.now)
        job = svc.planner.next_background("bybit", self.now)
        self.assertEqual((job.start_ms, job.end_ms), (BASE + 5 * STEP, BASE + 9 * STEP))
        self.assertFalse(svc.complete(job, FetchResult.success(candle(BASE + i * STEP)
                                                              for i in (6, 7, 8)), self.now))
        retry_at = self.now + self.config.scheduling.retry_base_seconds * 1000
        retry = svc.planner.next_background("bybit", retry_at)
        self.assertEqual((retry.start_ms, retry.end_ms), (BASE + 6 * STEP, BASE + 9 * STEP))
        self.assertTrue(svc.complete(retry, success(retry), retry_at))
        remaining = svc.planner.next_background("bybit", retry_at)
        self.assertEqual((remaining.start_ms, remaining.end_ms), (BASE + STEP, BASE + 5 * STEP))

    def test_invalid_partial_does_not_infer_available_candles(self):
        mid = self.markets([Market("A", "AAA", listing_ms=BASE)])["AAA"]
        self.seed(mid, "AAA", BASE + 3 * STEP, BASE + 4 * STEP)
        self.now = BASE + 4 * STEP + DELAY
        svc = self.service()
        svc.planner.sync(self.now)
        job = svc.planner.next_background("bybit", self.now)
        self.assertFalse(svc.complete(job, FetchResult.success([candle(BASE + STEP),
                                                                candle(job.end_ms)]), self.now))
        self.assertEqual(HotStore(self.registry).coverage(mid, "5m"), [(BASE + 3 * STEP, BASE + 4 * STEP)])
        gaps = svc.planner.gaps(mid, "5m")
        self.assertEqual([(g.start_ms, g.end_ms, g.failure_kind) for g in gaps],
                         [(job.start_ms, job.end_ms, "invalid")])

    def test_invalid_ohlc_isolation_refetches_valid_runs_without_committing_original(self):
        self.config = replace(self.config, exchanges=("mexc",))
        mid = self.markets([Market("A", "A_USDT", listing_ms=BASE)], exchange="mexc")["A_USDT"]
        self.seed(mid, "A_USDT", BASE + 7 * STEP, BASE + 8 * STEP)
        self.now = BASE + 8 * STEP + DELAY
        svc = self.service()
        svc.planner.batch_limit = lambda *_: 10
        svc.planner.sync(self.now)
        job = svc.planner.next_background("mexc", self.now)
        bad = candle(BASE + 2 * STEP, close=13)
        self.assertFalse(svc.complete(job, FetchResult.success([
            candle(BASE), candle(BASE + STEP), bad, candle(BASE + 3 * STEP),
            candle(BASE + 5 * STEP), candle(BASE + 6 * STEP, close=13),
        ]), self.now))
        store = HotStore(self.registry)
        self.assertEqual(store.coverage(mid, "5m"), [(BASE + 7 * STEP, BASE + 8 * STEP)])
        gaps = svc.planner.gaps(mid, "5m")
        self.assertEqual([(g.start_ms, g.end_ms, g.failure_kind) for g in gaps], [
            (BASE, BASE + 2 * STEP, "partial"),
            (BASE + 2 * STEP, BASE + 3 * STEP, "invalid_ohlc"),
            (BASE + 3 * STEP, BASE + 4 * STEP, "partial"),
            (BASE + 4 * STEP, BASE + 5 * STEP, "empty"),
            (BASE + 5 * STEP, BASE + 6 * STEP, "partial"),
            (BASE + 6 * STEP, BASE + 7 * STEP, "invalid_ohlc"),
        ])
        retry_at = self.now + 5000
        for _ in range(3):
            retry = svc.planner.next_background("mexc", retry_at)
            self.assertTrue(svc.complete(retry, success(retry), retry_at))
        self.assertIsNone(svc.planner.next_background("mexc", retry_at))
        remaining = svc.planner.gaps(mid, "5m")
        self.assertEqual([g.failure_kind for g in remaining], ["invalid_ohlc", "empty", "invalid_ohlc"])
        self.assertTrue(all(g.status == "pending" and g.next_attempt_ms == self.now + 1800000
                            for g in remaining))
        self.assertEqual(self.registry.db.execute("SELECT COUNT(*) FROM hot_candles").fetchone()[0], 5)

    def test_invalid_ohlc_with_ambiguous_conflict_never_provides_hints(self):
        mid = self.markets([Market("A", "AAA", listing_ms=BASE)])["AAA"]
        svc = self.service()
        svc.planner.sync(self.now)
        job = CandleJob("bybit", mid, "A", "AAA", "5m", BASE, BASE + 2 * STEP, "backfill")
        for rows in ([candle(BASE, close=13), candle(BASE), candle(BASE + STEP)],
                     [candle(BASE, close=13), candle(BASE + STEP + 1)],
                     [candle(BASE, close=13), candle(job.end_ms)]):
            self.assertFalse(svc.complete(job, FetchResult.success(rows), self.now))
            gaps = svc.planner.gaps(mid, "5m")
            self.assertEqual([(g.start_ms, g.end_ms, g.failure_kind) for g in gaps],
                             [(BASE, BASE + 2 * STEP, "invalid")])
        self.assertEqual(HotStore(self.registry).coverage(mid, "5m"), [])

    def test_bybit_confirmed_launch_prefix_backs_off_and_can_recover(self):
        mid = self.markets([Market("A", "AAA", listing_ms=BASE + 1000)])["AAA"]
        first = BASE + 6 * STEP
        self.seed(mid, "AAA", first, first + STEP)
        self.now = BASE + 3 * 86400000
        svc = self.service()
        svc.planner.sync(self.now)
        job = CandleJob("bybit", mid, "A", "AAA", "5m", BASE, first, "backfill")
        self.assertFalse(svc.complete(job, FetchResult.success([]), self.now))
        gap = svc.planner.gaps(mid, "5m")[0]
        self.assertEqual((gap.failure_kind, gap.next_attempt_ms), ("empty", self.now + 1800000))
        now = gap.next_attempt_ms
        self.assertFalse(svc.complete(job, FetchResult.success([]), now))
        gap = svc.planner.gaps(mid, "5m")[0]
        self.assertEqual((gap.failure_kind, gap.status, gap.next_attempt_ms),
                         ("launch_empty", "pending", now + 86400000))
        self.assertEqual(self.registry.active_markets("bybit")[0]["listing_ms"], BASE + 1000)
        self.assertTrue(svc.complete(job, success(job), gap.next_attempt_ms))
        self.assertEqual(HotStore(self.registry).coverage(mid, "5m"), [(BASE, first + STEP)])

    def test_bybit_long_leading_gap_is_not_classified_as_launch_empty(self):
        mid = self.markets([Market("A", "AAA", listing_ms=BASE)])["AAA"]
        first = BASE + 3 * 3600000
        self.seed(mid, "AAA", first, first + STEP)
        self.now = BASE + 3 * 86400000
        svc = self.service()
        svc.planner.sync(self.now)
        job = CandleJob("bybit", mid, "A", "AAA", "5m", BASE, BASE + STEP, "backfill")
        for delay in (1800000, 3600000):
            self.assertFalse(svc.complete(job, FetchResult.success([]), self.now))
            gap = svc.planner.gaps(mid, "5m")[0]
            self.assertEqual((gap.failure_kind, gap.next_attempt_ms), ("empty", self.now + delay))
            self.now = gap.next_attempt_ms

    def test_mexc_empirical_floor_only_defers_pending_gaps_and_expires(self):
        self.config = replace(self.config, exchanges=("mexc",))
        mid = self.markets([Market("A", "A_USDT", listing_ms=BASE)], exchange="mexc")["A_USDT"]
        self.seed(mid, "A_USDT", BASE, BASE + STEP)
        self.seed(mid, "A_USDT", BASE + 10 * STEP, BASE + 11 * STEP)
        self.now = BASE + 11 * STEP + DELAY
        svc = self.service()
        svc.planner.sync(self.now)
        before = svc.planner.gaps(mid, "5m")
        floor = BASE + 5 * STEP
        self.registry.record_history_probe(self.now, floor)
        report = collector_status(self.config, self.registry, now=self.now)["exchanges"]["mexc"]["intervals"]["5m"]
        self.assertEqual(report["actionable_repair"], {"ranges": 1, "candles": 5})
        retry = svc.planner.next_background("mexc", self.now)
        self.assertEqual((retry.start_ms, retry.end_ms), (floor, floor + 3 * STEP))
        self.assertEqual(svc.planner.gaps(mid, "5m"), before)
        self.assertTrue(svc.complete(retry, success(retry), self.now))
        retry = svc.planner.next_background("mexc", self.now)
        self.assertEqual((retry.start_ms, retry.end_ms), (floor + 3 * STEP, BASE + 10 * STEP))
        self.assertTrue(svc.complete(retry, success(retry), self.now))
        self.assertIsNone(svc.planner.next_background("mexc", self.now))
        report = collector_status(self.config, self.registry, now=self.now)["exchanges"]["mexc"]["intervals"]["5m"]
        self.assertEqual(report["availability_deferred"], {"ranges": 1, "candles": 4})
        self.assertEqual(report["actionable_repair"], {"ranges": 0, "candles": 0})
        gaps = svc.planner.gaps(mid, "5m")
        self.assertEqual((gaps[0].start_ms, gaps[0].end_ms, gaps[0].status, gaps[0].attempts),
                         (BASE + STEP, floor, "pending", 0))
        self.registry.db.close()
        self.registry = Registry(self.config.state_path)
        svc = self.service()
        self.assertIsNone(svc.planner.next_background("mexc", self.now))
        retry = svc.planner.next_background("mexc", self.now + HISTORY_PROBE_INTERVAL_MS)
        self.assertEqual(retry.start_ms, BASE + STEP)
        self.registry.record_history_probe(self.now + 1000, floor, "control failed")
        self.assertIsNone(history_availability(self.registry.db, "mexc", "5m", self.now + 1000)["floor_ms"])
        self.assertEqual(svc.planner.next_background("mexc", self.now + 1000).start_ms, BASE + STEP)

    def test_availability_probe_is_bounded_background_work_and_never_commits_candles(self):
        self.config = replace(self.config, exchanges=("mexc",))
        mid = self.markets([Market("A", "A_USDT", listing_ms=BASE)], exchange="mexc")["A_USDT"]
        self.seed(mid, "A_USDT", BASE + STEP, BASE + 2 * STEP)
        svc = self.service()
        svc.adapters["mexc"].probe_history = lambda _: (BASE + STEP, None)
        svc.planner.sync(self.now)
        network = DeferredNetwork()
        svc.dispatch(network, self.now)
        self.assertIsNotNone(svc.history_pending)
        self.assertLessEqual(len(network.calls), self.config.scheduling.workers["mexc"])
        svc.history_pending.set_result((BASE + STEP, None))
        svc._harvest_history_probe(self.now)
        self.assertIsNone(svc.history_pending)
        self.assertEqual(svc.history_probe_due, self.now + HISTORY_PROBE_INTERVAL_MS)
        self.assertEqual(HotStore(self.registry).coverage(mid, "5m"), [(BASE + STEP, BASE + 2 * STEP)])

    def test_mexc_availability_does_not_block_live_or_four_hour_history(self):
        self.config = replace(self.config, exchanges=("mexc",), intervals=("5m", "4h"))
        mid = self.markets([Market("A", "A_USDT", listing_ms=BASE)], exchange="mexc")["A_USDT"]
        self.now = BASE + 3 * FOUR_HOURS + DELAY
        self.seed(mid, "A_USDT", BASE + 2 * FOUR_HOURS, BASE + 3 * FOUR_HOURS, interval="4h")
        svc = self.service()
        svc.planner.sync(self.now)
        self.registry.record_history_probe(self.now, BASE + 2 * FOUR_HOURS)
        self.assertEqual(svc.planner.next_live("mexc", self.now).interval, "5m")
        # Make the 5m worker busy: 4h backfills below the empirical 5m floor
        # must still be selected and bounded normally.
        job = svc.planner.next_background("mexc", self.now, ((mid, "5m"),))
        self.assertEqual((job.interval, job.start_ms, job.end_ms),
                         ("4h", BASE, BASE + 2 * FOUR_HOURS))
        self.assertTrue(svc.complete(job, success(job), self.now))

    def test_history_availability_additive_schema_and_invalid_boundaries_fail_open(self):
        self.registry.db.execute("DROP TABLE history_availability")
        self.registry.db.close()
        with Registry(self.config.state_path, read_only=True) as old:
            self.assertIsNone(history_availability(old.db, "mexc", "5m", self.now))
        self.registry = Registry(self.config.state_path)
        self.registry.record_history_probe(self.now, BASE + 1)
        evidence = history_availability(self.registry.db, "mexc", "5m", self.now)
        self.assertIsNone(evidence["floor_ms"])
        self.assertIsNotNone(evidence["last_error"])
        self.registry.record_history_probe(self.now, BASE)
        self.assertIsNone(history_availability(self.registry.db, "mexc", "5m", self.now - 1000)["floor_ms"])
        self.assertEqual(self.registry.db.execute("PRAGMA user_version").fetchone()[0], 4)

    def test_old_empty_gap_backs_off_durably_but_remains_pending(self):
        start = BASE - 3 * 86400000
        mid = self.markets([Market("A", "AAA", listing_ms=start)])["AAA"]
        svc = self.service()
        svc.planner.sync(self.now)
        job = CandleJob("bybit", mid, "A", "AAA", "5m", start, start + STEP, "backfill")
        delays = (1800, 3600, 7200, 14400, 28800, 57600, *([86400] * 5))
        for attempts, delay in enumerate(delays, 1):
            self.assertFalse(svc.complete(job, FetchResult.success([]), self.now))
            gap = svc.planner.gaps(mid, "5m")[0]
            self.assertEqual((gap.attempts, gap.status, gap.failure_kind), (attempts, "pending", "empty"))
            self.assertEqual(gap.next_attempt_ms, self.now + delay * 1000)
            self.now = gap.next_attempt_ms
        self.assertEqual(HotStore(self.registry).coverage(mid, "5m"), [])
        self.registry.db.close()
        self.registry = Registry(self.config.state_path)
        svc = self.service()
        svc.planner.sync(self.now)
        self.assertEqual(svc.planner.gaps(mid, "5m")[0], gap)
        self.assertFalse(svc.complete(job, FetchResult.retryable_failure("connection failed"), self.now))
        self.assertEqual(svc.planner.gaps(mid, "5m")[0].next_attempt_ms,
                         self.now + self.config.scheduling.retry_max_seconds * 1000)

    def test_old_known_leading_empties_slow_down_but_remain_recoverable(self):
        self.config = replace(self.config, exchanges=("bybit", "mexc"), intervals=("5m", "4h"))
        start = BASE - 14 * 86400000
        for exchange, interval, step in (("bybit", "5m", STEP), ("mexc", "4h", FOUR_HOURS)):
            with self.subTest(exchange=exchange):
                mid = self.markets([Market("A", "AAA", listing_ms=start)], exchange=exchange)["AAA"]
                self.seed(mid, "AAA", start + step, start + 2 * step, interval)
                svc = self.service()
                svc.planner.sync(self.now)
                job = CandleJob(exchange, mid, "A", "AAA", interval, start, start + step, "backfill")
                now = self.now
                for attempt in range(1, 13):
                    svc.complete(job, FetchResult.success([]), now)
                    gap = svc.planner.gaps(mid, interval)[0]
                    self.assertEqual((gap.status, gap.attempts), ("pending", attempt))
                    if attempt < 12:
                        self.assertLessEqual(gap.next_attempt_ms - now, 86400000)
                        now = gap.next_attempt_ms
                self.assertEqual(gap.next_attempt_ms - now, 7 * 86400000)
                status = collector_status(self.config, self.registry, now=now)["exchanges"][exchange]["intervals"][interval]
                self.assertEqual(status["actionable_retry_wait"]["candles"], 1)
                self.assertEqual(status["actionable_backfill"]["candles"], 1)
                svc = self.service()
                svc.planner.sync(now)
                self.assertEqual(svc.planner.gaps(mid, interval)[0], gap)
                svc.complete(job, FetchResult.retryable_failure("timeout"), gap.next_attempt_ms)
                retry = svc.planner.gaps(mid, interval)[0].next_attempt_ms
                self.assertEqual(retry - gap.next_attempt_ms, self.config.scheduling.retry_max_seconds * 1000)
                self.assertTrue(svc.complete(job, success(job), retry))
                self.assertEqual(svc.planner._coverage(mid, interval)[0], (start, start + 2 * step))

    def test_old_partial_window_retries_observed_run_without_reopening_deferred_holes(self):
        start = BASE - 3 * 86400000
        mid = self.markets([Market("A", "AAA", listing_ms=start)])["AAA"]
        self.seed(mid, "AAA", start + 3 * STEP, start + 4 * STEP)
        svc = self.service()
        svc.planner.sync(self.now)
        job = CandleJob("bybit", mid, "A", "AAA", "5m", start, start + 3 * STEP, "backfill")
        for _ in range(7):
            self.assertFalse(svc.complete(job, FetchResult.success([]), self.now))
            self.now = svc.planner.gaps(mid, "5m")[0].next_attempt_ms
        self.assertFalse(svc.complete(job, FetchResult.success([candle(start + STEP)]), self.now))
        gaps = svc.planner.gaps(mid, "5m")[:3]
        self.assertEqual([(g.start_ms, g.end_ms, g.failure_kind) for g in gaps],
                         [(start, start + STEP, "empty"), (start + STEP, start + 2 * STEP, "partial"),
                          (start + 2 * STEP, start + 3 * STEP, "empty")])
        self.assertEqual(gaps[0].next_attempt_ms, self.now + 86400 * 1000)
        self.assertEqual(gaps[2].next_attempt_ms, self.now + 86400 * 1000)
        self.assertEqual(gaps[1].next_attempt_ms, self.now + 5000)
        self.assertEqual(HotStore(self.registry).coverage(mid, "5m"),
                         [(start + 3 * STEP, start + 4 * STEP)])

    def test_recent_empty_gap_keeps_existing_retry_ceiling(self):
        mid = self.markets([Market("A", "AAA", listing_ms=BASE)])["AAA"]
        svc = self.service()
        svc.planner.sync(self.now)
        job = CandleJob("bybit", mid, "A", "AAA", "5m", BASE, BASE + STEP, "backfill")
        for delay in (1800, 3600, 3600):
            self.assertFalse(svc.complete(job, FetchResult.success([]), self.now))
            gap = svc.planner.gaps(mid, "5m")[0]
            self.assertEqual(gap.next_attempt_ms, self.now + delay * 1000)
            self.now = gap.next_attempt_ms

    def test_adjacent_due_empty_repairs_batch_without_merging_retry_metadata(self):
        mid = self.markets([Market("A", "A_USDT", listing_ms=BASE)], exchange="mexc")["A_USDT"]
        self.config = replace(self.config, exchanges=("mexc",))
        self.seed(mid, "A_USDT", BASE, BASE + STEP)
        self.seed(mid, "A_USDT", BASE + 6 * STEP, BASE + 7 * STEP)
        self.now = BASE + 7 * STEP + DELAY
        svc = self.service()
        svc.planner.sync(self.now)
        for index in range(1, 6):
            job = CandleJob("mexc", mid, "A", "A_USDT", "5m",
                            BASE + index * STEP, BASE + (index + 1) * STEP, "repair")
            svc.planner.record_failure(job, self.now + index * 1000, "empty", "missing")
        gaps = svc.planner.gaps(mid, "5m")
        self.assertEqual(len(gaps), 5)
        # Only the first two are due; never cross a deferred gap.
        due = gaps[1].next_attempt_ms
        retry = svc.planner.next_background("mexc", due)
        self.assertEqual((retry.start_ms, retry.end_ms), (BASE + STEP, BASE + 3 * STEP))
        self.assertEqual(svc.planner.gaps(mid, "5m"), gaps)
        self.assertFalse(svc.complete(retry, FetchResult.success([]), due))
        updated = svc.planner.gaps(mid, "5m")
        self.assertEqual(updated[0].attempts, 2)
        self.assertEqual(updated[0].next_attempt_ms, due + 3600000)
        self.assertEqual(updated[-3:], gaps[-3:])
        self.assertEqual(HotStore(self.registry).coverage(mid, "5m"),
                         [(BASE, BASE + STEP), (BASE + 6 * STEP, BASE + 7 * STEP)])
        # Three remaining due ranges fit the native cap; commit exactly those.
        later = gaps[-1].next_attempt_ms
        retry = svc.planner.next_background("mexc", later)
        self.assertEqual((retry.start_ms, retry.end_ms), (BASE + 3 * STEP, BASE + 6 * STEP))
        self.assertTrue(svc.complete(retry, success(retry), later))
        self.assertEqual(HotStore(self.registry).coverage(mid, "5m"),
                         [(BASE, BASE + STEP), (BASE + 3 * STEP, BASE + 7 * STEP)])

    def test_batched_partial_repair_keeps_verified_islands_and_individual_backoff(self):
        mid = self.markets([Market("A", "A_USDT", listing_ms=BASE)], exchange="mexc")["A_USDT"]
        self.config = replace(self.config, exchanges=("mexc",))
        self.seed(mid, "A_USDT", BASE, BASE + STEP)
        self.seed(mid, "A_USDT", BASE + 4 * STEP, BASE + 5 * STEP)
        self.seed(mid, "A_USDT", BASE + 6 * STEP, BASE + 7 * STEP)
        self.now = BASE + 7 * STEP + DELAY
        svc = self.service()
        svc.planner.sync(self.now)
        svc.planner.batch_limit = lambda *_: 20
        # Persist differing retry counts, with all these ranges now due.
        for index, attempts in ((1, 2), (2, 1), (3, 1), (5, 1)):
            job = CandleJob("mexc", mid, "A", "A_USDT", "5m",
                            BASE + index * STEP, BASE + (index + 1) * STEP, "repair")
            for attempt in range(attempts):
                svc.planner.record_failure(job, self.now + index * 1000 + attempt,
                                           "empty", "missing")
        due = max(g.next_attempt_ms for g in svc.planner.gaps(mid, "5m"))
        # The oldest eligible row is in the middle; extend in both directions
        # but never bridge the verified candle at index four.
        retry = svc.planner.next_background("mexc", due)
        self.assertEqual((retry.start_ms, retry.end_ms), (BASE + STEP, BASE + 4 * STEP))
        self.assertFalse(svc.complete(retry, FetchResult.success([candle(BASE + 2 * STEP)]), due))
        gaps = svc.planner.gaps(mid, "5m")
        self.assertEqual([(g.start_ms, g.attempts, g.failure_kind) for g in gaps],
                         [(BASE + STEP, 3, "empty"), (BASE + 2 * STEP, 2, "partial"),
                          (BASE + 3 * STEP, 2, "empty"), (BASE + 5 * STEP, 1, "empty")])
        self.assertEqual(HotStore(self.registry).coverage(mid, "5m"),
                         [(BASE, BASE + STEP), (BASE + 4 * STEP, BASE + 5 * STEP),
                          (BASE + 6 * STEP, BASE + 7 * STEP)])

    def test_empty_repair_batch_respects_reserved_live_window(self):
        self.config = replace(self.config, exchanges=("mexc",))
        mid = self.markets([Market("A", "A_USDT", listing_ms=BASE)], exchange="mexc")["A_USDT"]
        self.seed(mid, "A_USDT", BASE, BASE + STEP)
        self.now = BASE + 6 * STEP + DELAY
        svc = self.service()
        svc.planner.batch_limit = lambda *_: 20
        svc.planner.sync(self.now)
        for index in range(1, 6):
            job = CandleJob("mexc", mid, "A", "A_USDT", "5m",
                            BASE + index * STEP, BASE + (index + 1) * STEP, "repair")
            svc.planner.record_failure(job, self.now + index * 1000, "empty", "missing")
        due = max(g.next_attempt_ms for g in svc.planner.gaps(mid, "5m"))
        retry = svc.planner.next_background("mexc", due)
        self.assertEqual((retry.start_ms, retry.end_ms), (BASE + STEP, BASE + 4 * STEP))
        self.assertEqual(retry.end_ms, self.state(mid)["live_reserve_start_ms"])

    def test_long_fragmented_empty_repair_uses_one_bounded_request(self):
        self.config = replace(self.config, exchanges=("mexc",))
        mid = self.markets([Market("A", "A_USDT", listing_ms=BASE)], exchange="mexc")["A_USDT"]
        self.seed(mid, "A_USDT", BASE, BASE + STEP)
        self.seed(mid, "A_USDT", BASE + 169 * STEP, BASE + 170 * STEP)
        self.now = BASE + 170 * STEP + DELAY
        svc = self.service()
        svc.planner.batch_limit = lambda *_: 2000
        svc.planner.sync(self.now)
        for index in range(1, 169):
            job = CandleJob("mexc", mid, "A", "A_USDT", "5m",
                            BASE + index * STEP, BASE + (index + 1) * STEP, "repair")
            svc.planner.record_failure(job, self.now + index * 1000, "empty", "missing")
        gaps = svc.planner.gaps(mid, "5m")
        self.assertEqual(len(gaps), 168)
        changed = [replace(gaps[0], last_error="updated"), *gaps[1:]]
        changes = self.registry.db.total_changes
        with self.registry.transaction():
            svc.planner._save_gaps(mid, "5m", gaps, changed)
        self.assertEqual(self.registry.db.total_changes - changes, 2)
        self.assertEqual(svc.planner.gaps(mid, "5m"), changed)
        due = max(g.next_attempt_ms for g in gaps)
        retry = svc.planner.next_background("mexc", due)
        self.assertEqual((retry.start_ms, retry.end_ms), (BASE + STEP, BASE + 169 * STEP))
        self.assertFalse(svc.complete(retry, FetchResult.success([]), due))
        self.assertEqual(svc.planner.gaps(mid, "5m")[0].attempts, 2)
        self.assertIsNone(svc.planner.next_background("mexc", due))
        self.assertEqual(HotStore(self.registry).coverage(mid, "5m"),
                         [(BASE, BASE + STEP), (BASE + 169 * STEP, BASE + 170 * STEP)])

    def test_mexc_opening_hint_preserves_earlier_coverage_and_archive_expectations(self):
        self.config = replace(self.config, exchanges=("mexc",))
        a = Market("A", "A_USDT", listing_ms=BASE, opening_ms=BASE + 2 * STEP)
        b = Market("B", "B_USDT", listing_ms=BASE, opening_ms=BASE + 2 * STEP)
        self.now = BASE + 4 * STEP + DELAY
        ids = self.markets([a, b], at=self.now, exchange="mexc")
        self.seed(ids["B_USDT"], "B_USDT", BASE, BASE + STEP)
        svc = self.service()
        svc.planner.sync(self.now)
        self.assertEqual(self.state(ids["A_USDT"])["planned_start_ms"], BASE + 2 * STEP)
        self.assertEqual(self.state(ids["B_USDT"])["planned_start_ms"], BASE)
        self.assertEqual(self.state(ids["A_USDT"])["first_verified_ms"], None)
        report, _ = partition_coverage(self.registry.db, Partition("mexc", "5m", 2026, 11),
                                       self.now, self.config)
        self.assertEqual(report["known_expected_rows"], 6)
        self.assertEqual(report["missing_known_rows"], 5)
        self.assertEqual(report["verified_rows"], 1)
        # A later opening change must not fork a lifecycle or move its bound forward.
        self.markets([replace(a, opening_ms=BASE + 3 * STEP), b], at=self.now + 1000, exchange="mexc")
        svc.planner.sync(self.now + 1000)
        self.assertEqual(self.registry.active_markets("mexc")[0]["id"], ids["A_USDT"])
        self.assertEqual(self.state(ids["A_USDT"])["planned_start_ms"], BASE + 2 * STEP)
        # In-flight data from before a hint is accepted and restores the creation bound.
        job = CandleJob("mexc", ids["A_USDT"], "A", "A_USDT", "5m", BASE, BASE + STEP, "backfill")
        self.assertTrue(svc.complete(job, success(job), self.now + 1000))
        self.assertEqual(self.state(ids["A_USDT"])["planned_start_ms"], BASE)
        self.assertEqual(HotStore(self.registry).coverage(ids["A_USDT"], "5m"), [(BASE, BASE + STEP)])
        # Hints remain separate from the listing identity across restarts.
        self.registry.db.close()
        self.registry = Registry(self.config.state_path)
        svc = self.service()
        svc.planner.sync(self.now + 1000)
        self.assertEqual(self.state(ids["A_USDT"])["planned_start_ms"], BASE)
        self.assertEqual(self.registry.active_markets("mexc")[0]["listing_ms"], BASE)

    def test_opening_hint_contradicted_by_another_interval_is_not_used(self):
        self.config = replace(self.config, exchanges=("mexc",), intervals=("5m", "4h"))
        a = Market("A", "A_USDT", listing_ms=BASE, opening_ms=BASE + FOUR_HOURS + STEP)
        self.now = BASE + 2 * FOUR_HOURS + DELAY
        mid = self.markets([a], at=self.now, exchange="mexc")["A_USDT"]
        self.seed(mid, "A_USDT", BASE, BASE + FOUR_HOURS, interval="4h")
        svc = self.service()
        svc.planner.sync(self.now)
        self.assertEqual(self.state(mid)["planned_start_ms"], BASE)
        self.assertEqual(self.state(mid, "4h")["planned_start_ms"], BASE)
        report, _ = partition_coverage(self.registry.db, Partition("mexc", "5m", 2026, 11),
                                       self.now, self.config)
        self.assertEqual(report["known_expected_rows"], 96)

    def test_empty_live_refresh_and_log_aggregation_preserve_all_failures(self):
        self.config = replace(self.config, exchanges=("mexc",))
        mid = self.markets([Market("A", "A_USDT", listing_ms=BASE)], exchange="mexc")["A_USDT"]
        self.now = BASE + 3600000 + DELAY
        svc = self.service()
        svc.planner.sync(self.now)
        with self.assertLogs("futures-collector", level="INFO") as logs:
            for count in range(3):
                job = svc.planner.next_live("mexc", self.now)
                self.assertFalse(svc.complete(job, FetchResult.success([]), self.now))
                self.now = self.state(mid)["live_next_attempt_ms"]
            svc.heartbeat(self.now + 60000, force=True)
        self.assertTrue(self.registry.is_refresh_due("mexc", self.now, self.config))
        self.assertEqual(self.state(mid)["failed_jobs"], 3)
        self.assertEqual(sum("candle_job_failed exchange=" in line for line in logs.output), 1)
        self.assertTrue(any("additional_jobs=2" in line for line in logs.output))
        self.assertEqual(HotStore(self.registry).coverage(mid, "5m"), [])
        self.assertEqual(self.registry.active_markets("mexc")[0]["status"], "active")

    def test_hyperliquid_persistent_empty_live_retry_slows_without_hiding_gap(self):
        self.config = replace(self.config, exchanges=("hyperliquid",))
        mid = self.markets([Market("A", "AAA", listing_ms=BASE)], exchange="hyperliquid")["AAA"]
        self.seed(mid, "AAA", BASE, BASE + STEP)
        svc = self.service()
        svc.planner.sync(self.now)
        job = svc.planner.next_live("hyperliquid", self.now)
        self.assertFalse(svc.complete(job, FetchResult.success([candle(BASE)]), self.now))
        self.assertEqual(self.state(mid)["live_next_attempt_ms"], self.now + 5000)
        retry = svc.planner.next_live("hyperliquid", self.now + 5000)
        self.assertEqual(retry.start_ms, BASE + STEP)
        self.assertFalse(svc.complete(retry, FetchResult.success([]), self.now + 5000))
        self.now += STEP
        self.assertEqual(self.state(mid)["live_next_attempt_ms"], self.now)
        self.assertIsNone(svc.planner.next_live("hyperliquid", self.now - 1))
        svc.planner.sync(self.now)
        job = svc.planner.next_live("hyperliquid", self.now)
        self.assertEqual(job.start_ms, BASE + 2 * STEP)
        self.assertTrue(svc.complete(job, success(job), self.now))
        self.assertEqual(self.state(mid)["live_failures"], 0)
        self.assertEqual(self.state(mid)["live_next_attempt_ms"], 0)
        gap, = svc.planner.gaps(mid, "5m")
        self.assertEqual((gap.kind, gap.status, gap.start_ms, gap.end_ms),
                         ("repair", "pending", BASE + STEP, BASE + 2 * STEP))

    def test_new_live_requests_precede_retries_for_the_same_close(self):
        ids = self.markets([Market("A", "AAA", listing_ms=BASE), Market("B", "BBB", listing_ms=BASE)])
        self.seed(ids["BBB"], "BBB", BASE, BASE + STEP)
        svc = self.service()
        svc.planner.sync(self.now)
        first = svc.planner.next_live("bybit", self.now)
        self.assertEqual(first.symbol, "AAA")
        svc.complete(first, FetchResult.retryable_failure("timeout"), self.now)
        self.assertEqual(svc.planner.next_live("bybit", self.now + 5000).symbol, "BBB")
        busy = [(ids["BBB"], "5m")]
        self.assertEqual(svc.planner.next_live("bybit", self.now + 5000, busy).symbol, "AAA")

    def test_hyperliquid_repeat_empty_repair_waits_only_with_retention_headroom(self):
        self.config = replace(self.config, exchanges=("hyperliquid",))
        floor = documented_history_floor("hyperliquid", "5m", self.now)
        mid = self.markets([Market("A", "AAA", listing_ms=floor)], exchange="hyperliquid")["AAA"]
        self.seed(mid, "AAA", floor, floor + STEP)
        self.seed(mid, "AAA", BASE + STEP, BASE + 2 * STEP)
        svc = self.service()
        svc.planner.sync(self.now)
        for start, expected_delay in ((floor + 20 * STEP, 3600000), (BASE, 86400000)):
            job = CandleJob("hyperliquid", mid, "A", "AAA", "5m", start, start + STEP, "repair")
            for now in (self.now, self.now + 1800000):
                self.assertFalse(svc.complete(job, FetchResult.success([]), now))
            gap = next(g for g in svc.planner.gaps(mid, "5m") if g.start_ms == start)
            self.assertEqual((gap.next_attempt_ms - now, gap.status), (expected_delay, "pending"))
            self.assertTrue(svc.complete(job, success(job), gap.next_attempt_ms))

    def test_busy_repair_queue_leaves_turns_for_revisions_and_backfill(self):
        self.config = replace(self.config, exchanges=("hyperliquid",),
                              scheduling=replace(self.config.scheduling, revision_enabled=True))
        mid = self.markets([Market("A", "AAA", listing_ms=BASE - 2 * STEP)], exchange="hyperliquid")["AAA"]
        self.seed(mid, "AAA", BASE - STEP, BASE)
        self.seed(mid, "AAA", BASE + STEP, BASE + 2 * STEP)
        planner = self.service().planner
        planner.sync(self.now)
        self.registry.db.execute("UPDATE candle_series SET revision_due_ms=?", (self.now - 1,))
        report = collector_status(self.config, self.registry, now=self.now)["exchanges"]["hyperliquid"]["intervals"]["5m"]
        self.assertEqual(report["revision_checks_overdue"], 1)
        kinds = [planner.next_background("hyperliquid", self.now).kind for _ in range(16)]
        self.assertEqual(kinds.count("revision"), 3)
        self.assertEqual(kinds.count("repair"), 12)
        self.assertEqual(kinds[-1], "backfill")

    def test_documented_hyperliquid_retention_and_existing_older_history(self):
        self.config = replace(self.config, exchanges=("hyperliquid",))
        floor = documented_history_floor("hyperliquid", "5m", self.now)
        mid = self.markets([Market("kPEPE", "kPEPE", listing_ms=floor - 10 * STEP,
                                   settlement="USDC")], exchange="hyperliquid")["kPEPE"]
        self.seed(mid, "kPEPE", floor - 10 * STEP, floor - 9 * STEP)
        svc = self.service()
        svc.planner.sync(self.now)
        gaps = svc.planner.gaps(mid, "5m")
        self.assertEqual((gaps[0].start_ms, gaps[0].end_ms, gaps[0].status),
                         (floor - 9 * STEP, floor, "unreachable"))
        self.assertEqual(gaps[1].status, "pending")
        job = svc.planner.next_live("hyperliquid", self.now)
        self.assertGreaterEqual(job.start_ms, floor)
        self.now += STEP
        svc.planner.sync(self.now)
        self.assertEqual(svc.planner.gaps(mid, "5m")[0].end_ms, floor + STEP)
        self.assertEqual(HotStore(self.registry).coverage(mid, "5m"), [(floor - 10 * STEP, floor - 9 * STEP)])

    def test_delisted_inflight_result_discarded_and_relist_reactivates(self):
        mid = self.markets([Market("A", "AAA", listing_ms=BASE),
                            Market("B", "BBB", listing_ms=BASE)])["AAA"]
        svc = self.service()
        svc.planner.sync(self.now)
        job = svc.planner.next_live("bybit", self.now)
        self.assertEqual(job.market_id, mid)
        self.markets([Market("A", "AAA", listing_ms=BASE, delisted=True),
                      Market("B", "BBB", listing_ms=BASE)], at=self.now)
        svc.planner.sync(self.now)
        self.assertFalse(svc.complete(job, success(job), self.now))
        self.assertTrue(all(g.status == "inactive" for g in svc.planner.gaps(mid, "5m")))
        self.assertEqual(HotStore(self.registry).coverage(mid, "5m"), [])
        self.markets([Market("A", "AAA", listing_ms=BASE), Market("B", "BBB", listing_ms=BASE)],
                     at=self.now + 1000)
        svc.planner.sync(self.now + 1000)
        self.assertTrue(all(g.status == "pending" for g in svc.planner.gaps(mid, "5m")))
        self.assertEqual(svc.planner.next_live("bybit", self.now + 1000).market_id, mid)

    def test_unknown_reused_symbol_backfill_cannot_cross_lifecycle_boundary(self):
        original = self.markets([Market("OLD", "AAA", listing_ms=BASE - STEP)])["AAA"]
        svc = self.service()
        svc.planner.sync(self.now)
        self.markets([Market("NEW", "AAA")], at=self.now + 1000)
        # Wholesale replacement of a one-symbol universe needs independent confirmation.
        ids = self.markets([Market("NEW", "AAA")], at=self.now + 6000)
        self.assertNotEqual(ids["AAA"], original)
        svc.planner.sync(self.now + 6000)
        expected = BASE + 3 * STEP
        self.assertEqual(self.state(ids["AAA"])["planned_start_ms"], expected)
        self.assertIsNone(svc.planner.next_live("bybit", self.now + 6000))

    def test_revision_updates_only_changed_candles_and_publishes_correction(self):
        self.config = replace(self.config, scheduling=replace(self.config.scheduling, revision_enabled=True))
        mid = self.markets([Market("A", "AAA", listing_ms=BASE)])["AAA"]
        svc = self.service()
        svc.planner.sync(self.now)
        live = svc.planner.next_live("bybit", self.now)
        self.assertTrue(svc.complete(live, success(live), self.now))
        publisher = ArchivePublisher(self.config, self.registry)
        first = publisher.publish(self.now, force=True, consolidate=False)
        self.registry.db.execute("UPDATE candle_series SET revision_due_ms=0 WHERE market_id=?", (mid,))
        job = svc.planner.next_background("bybit", self.now)
        self.assertEqual(job.kind, "revision")
        self.assertTrue(svc.complete(job, success(job), self.now))
        self.assertEqual(self.registry.db.execute("SELECT MAX(revision) FROM hot_candles").fetchone()[0], 1)
        unchanged = publisher.publish(self.now + 1000, force=True, consolidate=False)
        self.assertEqual(first["partitions"][0]["files"], unchanged["partitions"][0]["files"])
        self.registry.db.execute("UPDATE candle_series SET revision_due_ms=0 WHERE market_id=?", (mid,))
        correction = svc.planner.next_background("bybit", self.now)
        self.assertTrue(svc.complete(correction, success(correction, close=11), self.now))
        changed = publisher.publish(self.now + 2000, force=True, consolidate=False)
        self.assertNotEqual(changed["partitions"][0]["files"], unchanged["partitions"][0]["files"])
        self.assertEqual(changed["partitions"][0]["row_count"], 2)

    def test_atomic_scheduler_checkpoint_rollback_on_sql_failure(self):
        mid = self.markets([Market("A", "AAA", listing_ms=BASE)])["AAA"]
        svc = self.service()
        svc.planner.sync(self.now)
        job = svc.planner.next_live("bybit", self.now)
        self.registry.db.execute("""CREATE TRIGGER fail_job_checkpoint BEFORE UPDATE OF successful_jobs ON candle_series
                                 BEGIN SELECT RAISE(ABORT, 'simulated writer failure'); END""")
        with self.assertRaises(sqlite3.IntegrityError):
            svc.complete(job, success(job), self.now)
        self.assertEqual(HotStore(self.registry).coverage(mid, "5m"), [])
        self.assertEqual(self.registry.db.execute("SELECT COUNT(*) FROM hot_candles").fetchone()[0], 0)
        self.assertEqual(self.state(mid)["successful_jobs"], 0)

    def test_dispatch_bounds_priority_and_reserved_live_slot(self):
        self.config = replace(self.config, scheduling=replace(self.config.scheduling,
                              workers={**self.config.scheduling.workers, "bybit": 3}))
        self._assert_three_worker_dispatch("bybit")

    def test_bitget_default_three_workers_preserve_live_priority(self):
        self.assertEqual(self.config.scheduling.workers["bitget"], 3)
        self.assertEqual(self.config.scheduling.rate_budgets["bitget"], 4)
        self._assert_three_worker_dispatch("bitget")

    def _assert_three_worker_dispatch(self, exchange):
        self.config = replace(self.config, exchanges=(exchange,))
        self.markets([Market(str(i), f"S{i}", listing_ms=BASE - 10 * STEP) for i in range(4)],
                     exchange=exchange)
        svc = self.service()
        svc.planner.sync(self.now)
        network = DeferredNetwork()
        svc.dispatch(network, self.now)
        self.assertEqual(len(svc.pending), 3)
        self.assertTrue(all(job.kind == "live" for job, _ in svc.pending.values()))
        svc.dispatch(network, self.now)
        self.assertEqual(len(network.calls), 3)
        for job, future in svc.pending.values():
            future.set_result(success(job))
        svc.harvest(self.now)
        svc.dispatch(network, self.now)
        # The fourth live job is prioritized, then two bounded backfills.
        self.assertEqual(sum(j.kind == "live" for j, _ in svc.pending.values()), 1)
        self.assertEqual(sum(j.kind == "backfill" for j, _ in svc.pending.values()), 2)
        for job, future in svc.pending.values():
            future.set_result(success(job))
        svc.harvest(self.now)
        svc.dispatch(network, self.now)
        self.assertEqual(len(svc.pending), 2)  # idle slot reserved for new live work
        self.now += STEP
        svc.planner.sync(self.now)
        svc.dispatch(network, self.now)
        self.assertEqual(len(svc.pending), 3)
        self.assertEqual(sum(j.kind == "live" for j, _ in svc.pending.values()), 1)

    def test_month_end_grace_blocks_unattempted_tail_then_allows_partial(self):
        end = BASE + 24 * 3600000
        mid = self.markets([Market("A", "AAA", listing_ms=end - STEP)])["AAA"]
        svc = self.service()
        self.now = end + 3600000
        svc.planner.sync(self.now)
        self.assertFalse(svc.monthly_ready(self.now))
        self.assertTrue(svc.monthly_ready(self.now + self.config.scheduling.month_end_grace_seconds * 1000))
        report = collector_status(self.config, self.registry, now=self.now)
        self.assertEqual(report["exchanges"]["bybit"]["intervals"]["5m"]["series_behind"], 1)

    def test_overdue_four_hour_has_bounded_share_when_five_minute_backlogged(self):
        options = replace(self.config.scheduling, five_minute_priority_burst=1,
                          four_hour_overdue_seconds=0, workers={**self.config.scheduling.workers,"bybit":2})
        self.config = replace(self.config, intervals=("5m","4h"), scheduling=options)
        self.markets([Market("A","AAA",listing_ms=BASE), Market("B","BBB",listing_ms=BASE)])
        self.now = BASE + FOUR_HOURS + DELAY
        svc = self.service()
        svc.planner.sync(self.now)
        network = DeferredNetwork()
        svc.dispatch(network, self.now)
        jobs = [args[0] for _,_,args,_ in network.calls]
        self.assertEqual([j.interval for j in jobs], ["5m","4h"])

    def test_failed_exchange_discovery_does_not_block_other_exchange_jobs(self):
        self.config = replace(self.config, exchanges=("bybit","mexc"),
                              scheduling=replace(self.config.scheduling,
                                  workers={**self.config.scheduling.workers,"bybit":1,"mexc":1}))
        self.markets([Market("M","M_USDT",listing_ms=BASE)], exchange="mexc")
        svc = self.service()
        svc.planner.sync(self.now)
        network = DeferredNetwork()
        svc.dispatch(network,self.now)
        self.assertIn("bybit",svc.discovery.pending)
        self.assertEqual([job.exchange for job,_ in svc.pending.values()],["mexc"])
        svc.discovery.pending["bybit"].set_exception(OSError("connection unavailable"))
        svc.discovery.harvest()
        for job,future in svc.pending.values():
            future.set_result(success(job))
        svc.harvest(self.now)
        mid = self.registry.active_markets("mexc")[0]["id"]
        self.assertEqual(self.state(mid)["successful_jobs"],1)
        self.assertEqual(self.registry.discovery_state("bybit")["version"],0)

    def test_rotating_audit_validates_gap_state_and_pinned_files(self):
        self.config = replace(self.config, scheduling=replace(self.config.scheduling,
                              audit_partitions_per_job=1,audit_series_per_job=1))
        ids = self.markets([Market("A","AAA",listing_ms=BASE-STEP),
                            Market("B","BBB",listing_ms=BASE-STEP)])
        svc = self.service()
        svc.planner.sync(self.now)
        for _ in range(2):
            job = svc.planner.next_live("bybit",self.now)
            svc.complete(job,success(job),self.now)
        manifest = ArchivePublisher(self.config,self.registry).publish(self.now,force=True,consolidate=False)
        audit = IntegrityAuditor(self.config,self.registry)
        first = audit.prepare()
        self.assertEqual(first.snapshot_id,manifest["snapshot_id"])
        self.assertEqual(first.series,1)
        audit.commit(first,self.now)
        self.assertFalse(audit.is_due(self.now))
        second = audit.prepare()
        self.assertNotEqual(first.cursor_json,second.cursor_json)
        audit.commit(second,self.now+1)
        self.registry.db.execute("DELETE FROM candle_gaps WHERE market_id=?",(ids["AAA"],))
        with self.assertRaises(ArchiveError):
            audit.prepare()

    def test_failed_audit_blocks_archive_until_revalidated_across_restart(self):
        mid = self.markets([Market("A","AAA",listing_ms=BASE-STEP)])["AAA"]
        svc = self.service()
        svc.planner.sync(self.now)
        job = svc.planner.next_live("bybit",self.now)
        svc.complete(job,success(job),self.now)
        publisher = ArchivePublisher(self.config,self.registry)
        before = publisher.publish(self.now,force=True,consolidate=False)
        self.registry.db.execute("DELETE FROM candle_gaps WHERE market_id=?",(mid,))
        maintenance = ArchiveMaintenance(self.config,self.registry,clock=lambda:self.now)
        with ThreadPoolExecutor(max_workers=1) as executor:
            maintenance.tick(executor)
            self.assertEqual(maintenance.kind,"audit")
            with self.assertRaises(ArchiveError):
                maintenance.future.result(timeout=10)
            maintenance.tick(executor)
        self.assertTrue(maintenance.audit_blocked)
        self.assertIsNotNone(self.registry.db.execute(
            "SELECT audit_last_error FROM collector_runtime").fetchone()[0])
        # A new owner restores the persisted integrity block and refuses a
        # fresh snapshot while the still-inconsistent gap queue is audited.
        maintenance = ArchiveMaintenance(self.config,self.registry,clock=lambda:self.now)
        token = enqueue_snapshot_request(self.config,now_ms=self.now)
        with ThreadPoolExecutor(max_workers=1) as executor:
            maintenance.tick(executor)
            self.assertEqual(read_snapshot_response(self.config,token)["status"],"unavailable")
            with self.assertRaises(ArchiveError):
                maintenance.future.result(timeout=10)
            maintenance.tick(executor)
        self.assertEqual(publisher.verify_current(),before)

    def test_real_worker_service_loop_discovery_collection_and_publication(self):
        self.config = replace(self.config,scheduling=replace(self.config.scheduling,
                              backfill_enabled=False,repair_enabled=False,audit_enabled=False,
                              workers={**self.config.scheduling.workers,"bybit":1},poll_milliseconds=10))
        stop = threading.Event()
        class StopAfterOne(FakeAdapter):
            def fetch(self,job):
                stop.set()
                return success(job)
        discovery = DiscoveryScheduler(self.config,self.registry,
                                       discover_fn=lambda ex:[Market("A","AAA",listing_ms=BASE)],
                                       clock=lambda:self.now)
        svc = ContinuousCollector(self.config,self.registry,discovery,
                                  adapters={"bybit":StopAfterOne()},clock=lambda:self.now)
        timer = threading.Timer(10,stop.set)
        timer.start()
        try:
            svc.run(stop)
        finally:
            timer.cancel()
        mid = self.registry.active_markets("bybit")[0]["id"]
        self.assertEqual(HotStore(self.registry).coverage(mid,"5m"),[(BASE,BASE+2*STEP)])
        self.assertEqual(self.state(mid)["successful_jobs"],1)
        publisher = ArchivePublisher(self.config,self.registry)
        snapshot = publisher.publish(self.now+1000,force=True,consolidate=False)
        part = next(p for p in snapshot["partitions"] if p["interval"]=="5m")
        self.assertEqual(part["row_count"],2)
        self.assertEqual(publisher.verify_current(),snapshot)

    def test_schema_two_migration_keeps_archive_and_hot_coverage(self):
        mid = self.markets([Market("A","AAA",listing_ms=BASE)])["AAA"]
        self.seed(mid,"AAA",BASE,BASE+STEP)
        publisher = ArchivePublisher(self.config,self.registry)
        snapshot = publisher.publish(self.now,force=True,consolidate=False)
        for table in ("candle_gaps","candle_series","collector_runtime"):
            self.registry.db.execute(f"DROP TABLE {table}")
        self.registry.db.execute("PRAGMA user_version=2")
        self.registry.db.close()
        self.registry = Registry(self.config.state_path)
        svc = self.service()
        svc.planner.sync(self.now)
        self.assertEqual(self.registry.db.execute("PRAGMA user_version").fetchone()[0],4)
        self.assertEqual(self.state(mid)["last_verified_end_ms"],BASE+STEP)
        self.assertEqual(ArchivePublisher(self.config,self.registry).verify_current(),snapshot)


class ExchangeAndRateTests(unittest.TestCase):
    def test_mexc_history_calibration_requires_agreeing_valid_suffix_and_old_empty_controls(self):
        adapter = ExchangeAdapter("mexc", load_config(CONFIG))
        calls = []

        def observed(job):
            calls.append(job)
            if len(calls) > 2:
                return FetchResult.success([])
            return FetchResult.success(candle(t) for t in range(
                job.start_ms + 1000 * STEP, job.end_ms, STEP))

        with patch.object(adapter, "fetch", side_effect=observed):
            floor, error = adapter.probe_history(BASE)
        self.assertIsNone(error)
        self.assertEqual(floor, calls[0].start_ms + 1000 * STEP)
        self.assertEqual([j.symbol for j in calls], ["BTC_USDT", "ETH_USDT", "BTC_USDT", "ETH_USDT"])
        self.assertTrue(all(j.kind == "availability_probe" for j in calls))
        self.assertLess(calls[2].end_ms, calls[0].start_ms)

    def test_mexc_history_calibration_fails_open_on_disagreement_or_older_data(self):
        adapter = ExchangeAdapter("mexc", load_config(CONFIG))
        for case in ("disagreement", "old_rows", "invalid", "empty", "complete", "failure", "hole",
                     "inconsistent_status", "untyped"):
            with self.subTest(case=case):
                calls = []

                def response(job):
                    calls.append(job)
                    if case == "empty":
                        return FetchResult.success([])
                    if case == "failure":
                        return FetchResult.retryable_failure("connection failed")
                    if case == "complete":
                        return success(job)
                    if case == "invalid":
                        return FetchResult.success([candle(job.start_ms, close=13)])
                    if case == "hole":
                        return FetchResult.success([candle(job.start_ms), candle(job.end_ms - STEP)])
                    offset = 1000 + int(case == "disagreement" and job.symbol == "ETH_USDT")
                    if len(calls) > 2 and case == "old_rows":
                        return FetchResult.success([candle(job.start_ms)])
                    if len(calls) > 2 and case == "inconsistent_status":
                        return FetchResult(FetchStatus.SUCCESS_ROWS)
                    if case == "untyped":
                        return None
                    return FetchResult.success(candle(t) for t in range(
                        job.start_ms + offset * STEP, job.end_ms, STEP))

                with patch.object(adapter, "fetch", side_effect=response):
                    floor, error = adapter.probe_history(BASE)
                self.assertIsNone(floor)
                if case == "complete":
                    self.assertIsNone(error)
                else:
                    self.assertIsNotNone(error)

    def test_opt_in_hyperliquid_native_metadata_and_half_open_request(self):
        payload = {"universe": [{"name": "kPEPE", "szDecimals": 0},
                                {"name": "OLD", "szDecimals": 1, "isDelisted": True}]}
        markets = hyperliquid_markets(payload)
        self.assertEqual([(m.symbol, m.settlement, m.delisted) for m in markets],
                         [("kPEPE", "USDC", False), ("OLD", "USDC", True)])
        with self.assertRaises(DiscoveryError):
            hyperliquid_markets({"universe": [{"name": "@1", "szDecimals": 0}]})
        conf = load_config(CONFIG)
        adapter = ExchangeAdapter("hyperliquid", conf)
        job = CandleJob("hyperliquid", 1, "kPEPE", "kPEPE", "5m", BASE, BASE + STEP, "live")
        with patch.object(adapter.module, "post_info", return_value=[
            {"s":"kPEPE", "i":"5m", "t":BASE, "T":BASE+STEP-1, "o":"10", "h":"12",
             "l":"9", "c":"10", "v":"1.5"}]) as request:
            result = adapter.fetch(job)
        self.assertTrue(result.succeeded)
        self.assertEqual(request.call_args.args[0]["req"]["endTime"], BASE + STEP)
        self.assertEqual(result.rows[0][-1], "1.5")

    def test_hyperliquid_end_boundary_preserves_last_closed_candle(self):
        adapter = ExchangeAdapter("hyperliquid", load_config(CONFIG))
        for interval, step in (("5m", STEP), ("4h", FOUR_HOURS)):
            for count in (1, 3):
                with self.subTest(interval=interval, count=count):
                    job = CandleJob("hyperliquid", 1, "ICP", "ICP", interval,
                                    BASE, BASE + count * step, "backfill")

                    def snapshot(payload, **kwargs):
                        req = payload["req"]
                        # Reproduce the observed live API behavior: floor
                        # the end timestamp and exclude that boundary.
                        end = req["endTime"] // step * step
                        return [{"s": "ICP", "i": interval, "t": t, "T": t + step - 1,
                                 "o": "10", "h": "12", "l": "9", "c": "10", "v": "1.5"}
                                for t in range(req["startTime"], end, step)]

                    with patch.object(adapter.module, "post_info", side_effect=snapshot):
                        result = adapter.fetch(job)
                    self.assertTrue(result.succeeded)
                    self.assertEqual([row[0] for row in result.rows],
                                     list(range(job.start_ms, job.end_ms, step)))

    def test_hyperliquid_only_excludes_exact_end_boundary(self):
        adapter = ExchangeAdapter("hyperliquid", load_config(CONFIG))
        job = CandleJob("hyperliquid", 1, "SUPER", "SUPER", "5m",
                        BASE, BASE + STEP, "live")

        def row(t):
            return {"s": "SUPER", "i": "5m", "t": t, "T": t + STEP - 1,
                    "o": "10", "h": "12", "l": "9", "c": "10", "v": "1.5"}

        def fetch(*opens):
            with patch.object(adapter.module, "post_info", return_value=[row(t) for t in opens]):
                return adapter.fetch(job)

        result = fetch(BASE, job.end_ms)
        self.assertTrue(result.succeeded)
        self.assertEqual([r[0] for r in result.rows], [BASE])
        self.assertEqual(fetch(job.end_ms).status, FetchStatus.SUCCESS_EMPTY)
        result = fetch(BASE, job.end_ms, job.end_ms + STEP)
        with self.assertRaises(KlineValidationError):
            validate_raw_kline_rows(result.rows, symbol=job.symbol, interval=job.interval,
                                    start_ms=job.start_ms, end_ms=job.end_ms,
                                    require_full_window=True)

    def test_active_adapter_request_parameters_and_malformed_empty_distinction(self):
        cfg = load_config(CONFIG)
        bybit = ExchangeAdapter("bybit", cfg)
        job = CandleJob("bybit", 1, "BTC", "BTCUSDT", "4h", BASE, BASE + FOUR_HOURS,"live")
        with patch.object(bybit.module, "request_bybit_kline", return_value=RequestResult(
            RequestStatus.SUCCESS, {"retCode": 0, "result": {"list": [[BASE,"10","12","9","10","2","20"]]}})) as request:
            result = bybit.fetch(job)
        self.assertEqual(result.rows[0][-1], "20")
        self.assertEqual(request.call_args.args[1]["interval"], "240")
        mexc = ExchangeAdapter("mexc", cfg)
        job = replace(job, exchange="mexc", symbol="BTC_USDT")
        with patch.object(mexc.module, "request_json", return_value={"success":True,"data":{
            "time":[BASE//1000],"open":[10],"high":[12],"low":[9],"close":[10],"vol":[2],"amount":[20]}}) as request:
            result = mexc.fetch(job)
        self.assertEqual(result.rows[0][-1], 20)
        self.assertEqual(request.call_args.kwargs["params"]["interval"], "Hour4")
        with patch.object(mexc.module, "request_json", return_value={"success":True,"data":{}}):
            self.assertEqual(mexc.fetch(job).status, FetchStatus.TERMINAL_FAILURE)
        bitget = ExchangeAdapter("bitget", cfg)
        job = replace(job, exchange="bitget", symbol="BTCUSDT")
        with patch.object(bitget.module, "request_json", return_value={"code":"00000","data":[]}):
            self.assertEqual(bitget.fetch(job).status, FetchStatus.SUCCESS_EMPTY)
        with patch.object(bitget.module, "request_json", return_value={"code":"00000"}):
            self.assertEqual(bitget.fetch(job).status, FetchStatus.TERMINAL_FAILURE)
        self.assertEqual(bitget.batch_limit("1M"), 2)

    def test_shared_rate_budget_history_survives_lower_capacity(self):
        with tempfile.TemporaryDirectory() as tmp:
            clock = [100.0]
            def sleep(seconds):
                clock[0] += seconds
            path = Path(tmp) / "shared.json"
            hi = rate.CrossProcessRollingRateLimiter(path, 4, 1, clock=lambda: clock[0], sleeper=sleep)
            lo = rate.CrossProcessRollingRateLimiter(path, 2, 1, clock=lambda: clock[0], sleeper=sleep)
            hi.acquire(1)
            hi.acquire(1)
            lo.acquire(1)
            self.assertGreaterEqual(clock[0], 101)
            self.assertEqual(len(hi.snapshot()), 1)

    def test_network_worker_reuses_connection_and_shutdown_interrupts_rate_wait(self):
        cfg = load_config(CONFIG)
        cfg = replace(cfg, exchanges=("bybit",), scheduling=replace(cfg.scheduling,
                      workers={**cfg.scheduling.workers, "bybit":1}))
        stop = threading.Event()
        pool = ExchangeWorkerPool(cfg, stop)
        try:
            import futures_common
            first = pool.submit("bybit", lambda: id(futures_common._HTTP_SESSION.session)).result(timeout=5)
            second = pool.submit("bybit", lambda: id(futures_common._HTTP_SESSION.session)).result(timeout=5)
            self.assertEqual(first, second)
            started = threading.Event()
            def long_wait():
                started.set()
                rate.service_aware_sleep(600)
            future = pool.submit("bybit", long_wait)
            self.assertTrue(started.wait(5))
            stop.set()
            with self.assertRaises(rate.RequestCancelled):
                future.result(timeout=5)
        finally:
            pool.close()

    def test_bitget_three_concurrent_workers_use_one_configured_rate_limiter(self):
        cfg = replace(load_config(CONFIG), exchanges=("bitget",))
        stop = threading.Event()
        barrier = threading.Barrier(3, timeout=5)
        pool = ExchangeWorkerPool(cfg, stop)
        try:
            def worker():
                import futures_common
                limiter = rate.get_exchange_rate_limiter("bitget")
                barrier.wait()
                return threading.get_ident(), id(futures_common._HTTP_SESSION.session), limiter

            with (patch.object(rate, "_LIMITERS", {}),
                  patch.object(rate, "_EXCHANGE_BUDGETS", dict(rate._EXCHANGE_BUDGETS))):
                rate.configure_exchange_rate_limits(cfg.scheduling.rate_budgets)
                futures = [pool.submit("bitget", worker) for _ in range(3)]
                results = [future.result(timeout=10) for future in futures]
                self.assertEqual(len({r[0] for r in results}), 3)
                self.assertEqual(len({r[1] for r in results}), 3)
                self.assertTrue(all(r[2] is results[0][2] for r in results))
                self.assertEqual(results[0][2].capacity, 4)
                self.assertEqual(results[0][2].min_interval_seconds, 0.25)
        finally:
            pool.close()


if __name__ == "__main__":
    unittest.main()
