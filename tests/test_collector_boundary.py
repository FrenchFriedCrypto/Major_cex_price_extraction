"""Offline checks for Bitget history probes and reversible suspension."""

from concurrent.futures import Future
from dataclasses import replace
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import Mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "get_futures_data"))

from collector_config import load_config
from collector_health import collector_status
from collector_markets import Market
from collector_schedule import SeriesPlanner
from collector_service import ContinuousCollector
from collector_state import Registry
from collector_storage import HotStore
from futures_common import FetchResult, FetchStatus


CONFIG = ROOT / "get_futures_data" / "collector.toml"
STEP = 300000
DAY = 86400000
EDGE = 1795996800000
EMPTY = FetchResult.success([])


def candle(t):
    return [t, 10, 11, 9, 10, 2]


class BoundaryTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        base = load_config(CONFIG, data_directory=Path(tmp.name))
        self.config = replace(base, exchanges=("bitget",), intervals=("5m",),
                              scheduling=replace(base.scheduling, history_start_ms=EDGE - 60 * DAY,
                                                 revision_enabled=False))
        self.now = EDGE + STEP + 30000
        self.registry = Registry(self.config.state_path)
        self.addCleanup(lambda: self.registry.db.close())
        self.registry.apply_snapshot("bitget", [Market("AAA", "AAA")], self.now,
                                     retry_ms=5000, change_percent=100)
        self.mid = self.registry.active_markets("bitget")[0]["id"]
        self.seed(EDGE, EDGE + STEP)
        self.start()

    def seed(self, start, end):
        HotStore(self.registry).commit_window(
            self.mid, "AAA", "5m", start, end,
            FetchResult.success(candle(t) for t in range(start, end, STEP)), now_ms=end + 30000)

    def start(self):
        self.planner = SeriesPlanner(self.config, self.registry, jitter=lambda seconds: seconds)
        self.service = ContinuousCollector(self.config, self.registry, None,
                                           adapters={}, planner=self.planner)
        self.planner.sync(self.now)

    def restart(self):
        self.registry.db.close()
        self.registry = Registry(self.config.state_path)
        self.start()

    def evidence(self):
        return self.registry.db.execute(
            "SELECT * FROM historical_boundaries WHERE market_id=?", (self.mid,)).fetchone()

    def status(self):
        return collector_status(self.config, self.registry, now=self.now)["exchanges"]["bitget"]["intervals"]["5m"]

    def next_job(self, kind):
        job = self.planner.next_background("bitget", self.now)
        self.assertIsNotNone(job)
        self.assertEqual(job.kind, kind)
        return job

    def observe(self):
        # Three clean edge responses, separated by 12 hours. Model live candles
        # independently so re-opening the scheduler creates no extra repair work.
        for i in range(3):
            if i:
                start = self.now - 30000
                self.now += DAY // 2
                self.seed(start, self.now - 30000)
                self.planner.sync(self.now)
            job = self.next_job("backfill")
            self.service.complete(job, EMPTY, self.now)
            self.assertEqual(self.evidence()["empty_count"], i + 1)
            self.assertEqual(self.evidence()["next_probe_ms"] is None, i < 2)

    def empty_probes(self):
        for offset in (1, 7, 30):
            job = self.next_job("boundary_probe")
            self.assertEqual(job.end_ms, EDGE - offset * DAY)
            self.assertEqual(job.start_ms, job.end_ms - 200 * STEP)
            self.assertFalse(self.service.complete(job, EMPTY, self.now))

    def test_suspension_persists_and_renews_without_claiming_coverage(self):
        self.observe()
        old = self.planner.gaps(self.mid, "5m")
        coverage = self.planner._coverage(self.mid, "5m")
        self.assertEqual(self.status()["historical_boundary"]["probing_markets"], 1)
        self.empty_probes()
        self.restart()
        row = self.evidence()
        self.assertEqual((row["boundary_ms"], row["suspended_ms"]), (EDGE, self.now))
        self.assertEqual(row["next_probe_ms"], self.now + 30 * DAY)
        self.assertEqual(self.planner.gaps(self.mid, "5m"), old)
        self.assertEqual(self.planner._coverage(self.mid, "5m"), coverage)
        self.assertIsNone(self.registry.active_markets("bitget")[0]["listing_ms"])
        self.assertIsNone(self.planner.next_background("bitget", row["next_probe_ms"] - 1))
        status = self.status()
        self.assertEqual(status["historical_boundary"]["suspended_markets"], 1)
        self.assertEqual(status["historical_boundary"]["suspended_candles"], 60 * 288)
        self.assertEqual(status["actionable_backfill"]["candles"], 0)
        self.assertEqual(status["gaps"]["backfill"]["ranges"], 0)
        self.now = row["next_probe_ms"]
        self.empty_probes()
        self.assertEqual(self.evidence()["next_probe_ms"], self.now + 30 * DAY)

    def test_adding_four_hour_probes_preserves_legacy_five_minute_evidence(self):
        self.observe()
        self.empty_probes()
        legacy = replace(self.config.historical_boundary, intervals=("5m",))
        policy = json.dumps([vars(legacy), 200 * STEP], sort_keys=True)
        self.assertEqual(self.evidence()["policy"], policy)
        self.restart()
        self.assertEqual(self.evidence()["suspended_ms"], self.now)

    def test_four_hour_probes_beyond_entire_batch_reopen_on_positive_sample(self):
        step = 4 * 3600000
        self.config = replace(self.config, intervals=("4h",),
                              scheduling=replace(self.config.scheduling, history_start_ms=EDGE - 100 * DAY),
                              historical_boundary=replace(self.config.historical_boundary, intervals=("4h",)))
        self.now = EDGE + step + 30000
        HotStore(self.registry).commit_window(
            self.mid, "AAA", "4h", EDGE, EDGE + step, FetchResult.success([candle(EDGE)]), now_ms=self.now)
        self.start()
        for i in range(3):
            if i:
                self.now += DAY // 2
            job = self.next_job("backfill")
            self.assertEqual((job.interval, job.start_ms, job.end_ms), ("4h", EDGE - 200 * step, EDGE))
            self.service.complete(job, EMPTY, self.now)
        for days in (1, 7, 30):
            probe = self.next_job("boundary_probe")
            self.assertEqual(probe.end_ms, job.start_ms - days * DAY)
            self.assertEqual(probe.start_ms, probe.end_ms - DAY)
            self.service.complete(probe, EMPTY, self.now)
        report = collector_status(self.config, self.registry, now=self.now)["exchanges"]["bitget"]["intervals"]["4h"]
        self.assertEqual(report["historical_boundary"]["suspended_candles"], 600)
        self.assertEqual(report["actionable_backfill"]["candles"], 0)
        self.assertIsNone(self.planner.next_background("bitget", self.now + DAY))
        self.now += 30 * DAY
        probe = self.next_job("boundary_probe")
        self.service.complete(probe, FetchResult.success([candle(probe.start_ms)]), self.now)
        self.assertIsNone(self.evidence())
        self.assertEqual(self.planner._coverage(self.mid, "4h"), [(EDGE, EDGE + step)])
        retry = self.next_job("backfill")
        self.assertEqual((retry.start_ms, retry.end_ms), (probe.start_ms, probe.start_ms + step))

    def test_revalidation_rediscovers_sparse_rows_and_schedules_exact_refetch(self):
        self.observe()
        self.empty_probes()
        self.now += 30 * DAY
        self.service.complete(self.next_job("boundary_probe"), EMPTY, self.now)
        job = self.next_job("boundary_probe")
        t = job.start_ms + 9 * STEP
        result = FetchResult.success([candle(t + STEP), candle(t)])
        old = self.planner._coverage(self.mid, "5m")
        self.assertFalse(self.service.complete(job, result, self.now))
        self.assertEqual(self.planner._coverage(self.mid, "5m"), old)
        self.assertIsNone(self.evidence())
        recovery = self.next_job("backfill")
        self.assertEqual((recovery.start_ms, recovery.end_ms), (t, t + 2 * STEP))
        self.assertTrue(self.service.complete(recovery, result, self.now))
        self.assertEqual(self.planner._coverage(self.mid, "5m")[0], (t, t + 2 * STEP))
        self.assertTrue(any(g.kind == "repair" and g.end_ms == EDGE
                            for g in self.planner.gaps(self.mid, "5m")))

    def test_positive_initial_probe_aborts_suspension(self):
        self.observe()
        job = self.next_job("boundary_probe")
        result = FetchResult.success([candle(job.start_ms)])
        self.service.complete(job, result, self.now)
        self.assertIsNone(self.evidence())
        self.assertEqual(self.next_job("backfill").start_ms, job.start_ms)

    def test_probe_failures_retry_same_window_across_restart_and_exception(self):
        self.observe()
        self.service.complete(self.next_job("boundary_probe"), EMPTY, self.now)
        self.restart()
        job = self.next_job("boundary_probe")
        self.assertEqual(job.end_ms, EDGE - 7 * DAY)
        self.assertIsNone(self.planner.next_background("bitget", self.now, (job.series_key,)))
        for result in (None, FetchResult.terminal_failure("unavailable"),
                       FetchResult.retryable_failure("429"), FetchResult(FetchStatus.SUCCESS_ROWS),
                       FetchResult.success([candle(job.end_ms)]),
                       FetchResult.success([[job.start_ms, 10, 1, 5, 20, 0]])):
            self.service.complete(job, result, self.now)
            row = self.evidence()
            self.assertEqual(row["probe_index"], 1)
            self.assertIsNone(row["suspended_ms"])
            self.assertTrue(row["last_error"])
            self.assertGreater(row["next_probe_ms"], self.now)
            self.now = row["next_probe_ms"]
            self.assertEqual(self.next_job("boundary_probe"), job)
        future = Future()
        future.set_exception(TimeoutError("probe timed out"))
        self.service.pending[job.series_key] = (job, future)
        self.service.harvest(self.now)
        self.assertEqual(self.evidence()["last_error"], "probe timed out")
        self.assertEqual(self.status()["historical_boundary"]["probe_errors"], 1)
        self.assertEqual(self.planner.gaps(self.mid, "5m")[0].attempts, 3)

    def test_previous_retry_counts_do_not_count_as_observations(self):
        self.registry.db.execute("UPDATE candle_gaps SET attempts=18,failure_kind='empty'")
        self.service.complete(self.next_job("backfill"), EMPTY, self.now)
        self.restart()
        self.assertEqual(self.evidence()["empty_count"], 1)
        self.assertIsNone(self.evidence()["next_probe_ms"])

    def test_observation_span_and_consecutive_clean_results_required(self):
        for i in range(3):
            self.service.complete(self.next_job("backfill"), EMPTY, self.now)
            self.now = self.planner.gaps(self.mid, "5m")[0].next_attempt_ms
        self.assertEqual(self.evidence()["empty_count"], 3)
        self.assertIsNone(self.evidence()["next_probe_ms"])
        edge = self.next_job("backfill")
        self.service.complete(edge, FetchResult.retryable_failure("timeout"), self.now)
        self.assertIsNone(self.evidence())
        self.now += DAY
        self.service.complete(edge, FetchResult(FetchStatus.SUCCESS_ROWS), self.now)
        self.assertIsNone(self.evidence())
        self.now += DAY
        self.service.complete(edge, EMPTY, self.now)
        self.assertEqual(self.evidence()["empty_count"], 1)
        self.assertEqual(self.evidence()["first_empty_ms"], self.now)

    def test_new_listing_or_older_verified_data_invalidates_inference(self):
        self.observe()
        self.empty_probes()
        self.seed(EDGE - STEP, EDGE)
        self.restart()
        self.assertIsNone(self.evidence())
        self.now += DAY
        self.service.complete(self.next_job("backfill"), EMPTY, self.now)
        self.assertIsNotNone(self.evidence())
        self.registry.db.execute("UPDATE markets SET listing_ms=?", (EDGE - 50 * DAY,))
        self.restart()
        self.assertIsNone(self.evidence())
        job = self.planner.next_background("bitget", self.now + 3 * DAY)
        self.service.complete(job, EMPTY, self.now + 3 * DAY)
        self.assertIsNone(self.evidence())

    def test_disabling_releases_suspension_and_old_databases_remain_readable(self):
        self.observe()
        self.empty_probes()
        self.config = replace(self.config, historical_boundary=replace(
            self.config.historical_boundary, enabled=False))
        self.restart()
        self.assertIsNone(self.evidence())
        self.now += DAY
        self.service.complete(self.next_job("backfill"), EMPTY, self.now)
        self.assertIsNone(self.evidence())
        self.registry.db.execute("DROP TABLE historical_boundaries")
        self.config = replace(self.config, historical_boundary=replace(
            self.config.historical_boundary, enabled=True))
        with Registry(self.config.state_path, read_only=True) as reader:
            status = collector_status(self.config, reader, now=self.now)
            self.assertEqual(status["exchanges"]["bitget"]["intervals"]["5m"]
                             ["historical_boundary"]["suspended_markets"], 0)
        self.restart()
        self.assertIsNone(self.evidence())
        self.assertEqual(self.planner.gaps(self.mid, "5m")[0].attempts, 4)

    def test_other_markets_live_and_internal_repairs_are_unaffected(self):
        self.observe()
        self.empty_probes()
        self.registry.apply_snapshot("bitget", [Market("AAA", "AAA"), Market("BBB", "BBB")],
                                     self.now, retry_ms=5000, change_percent=100)
        self.now += 4 * STEP
        self.planner.sync(self.now)
        live = self.planner.next_live("bitget", self.now)
        self.assertEqual(live.kind, "live")
        # Finish the latest window on AAA, leaving an interior repair.
        if live.symbol == "BBB":
            live = self.planner.next_live("bitget", self.now, (live.series_key,))
        self.assertEqual(live.symbol, "AAA")
        result = FetchResult.success(candle(t) for t in range(live.start_ms, live.end_ms, STEP))
        self.assertTrue(self.service.complete(live, result, self.now))
        repair = self.next_job("repair")
        self.assertEqual(repair.symbol, "AAA")
        self.service.complete(repair, EMPTY, self.now)
        self.assertEqual(self.next_job("backfill").symbol, "BBB")
        self.assertIsNotNone(self.evidence()["suspended_ms"])

    def test_only_adjacent_edge_counts_across_split_retry_ranges(self):
        a = EDGE - 95 * STEP
        gap = self.planner.gaps(self.mid, "5m")[0]
        self.planner._save_gaps(self.mid, "5m", [gap],
                                [replace(gap, end_ms=a), replace(gap, start_ms=a, batch_limit=95)])
        self.service.complete(self.next_job("backfill"), EMPTY, self.now)
        self.assertEqual(self.evidence()["boundary_ms"], EDGE)
        older = self.next_job("backfill")
        self.assertEqual(older.end_ms, a)
        self.service.complete(older, EMPTY, self.now)
        self.assertEqual(self.evidence()["empty_count"], 1)
        for i in range(2):
            self.now += DAY
            job = self.next_job("backfill")
            self.assertEqual(job.end_ms, EDGE)
            self.service.complete(job, EMPTY, self.now)
            if not i:
                self.service.complete(self.next_job("backfill"), EMPTY, self.now)
        self.empty_probes()
        self.assertEqual(self.status()["historical_boundary"]["suspended_ranges"], 2)

    def test_never_probes_before_planned_start(self):
        self.config = replace(self.config, scheduling=replace(
            self.config.scheduling, history_start_ms=EDGE - 30 * DAY))
        self.start()
        self.service.complete(self.next_job("backfill"), EMPTY, self.now)
        self.assertIsNone(self.evidence())

    def test_existing_queue_exclusions_need_no_pc_lookup_for_decisions(self):
        # Simulate a previously split queue. Only its leading 55 days are
        # schedulable. There is no PC receipt, connection or archive in the test.
        edge = EDGE - 5 * DAY
        self.planner._pc_ranges[self.mid, "5m"] = [(edge, EDGE)]
        gap = self.planner.gaps(self.mid, "5m")[0]
        self.planner._save_gaps(self.mid, "5m", [gap], [gap])
        self.planner.pc_history = Mock(spec=[])
        for _ in range(3):
            job = self.next_job("backfill")
            self.assertEqual(job.end_ms, edge)
            self.service.complete(job, EMPTY, self.now)
            self.now += DAY
        for days in (1, 7, 30):
            probe = self.next_job("boundary_probe")
            self.assertEqual(probe.end_ms, edge - days * DAY)
            self.service.complete(probe, EMPTY, self.now)
        status = self.status()
        self.assertEqual(status["historical_boundary"]["suspended_candles"], 55 * 288)
        self.assertEqual(status["pc_archive_coverage_in_vm_gaps"]["candles"], 5 * 288)
        self.assertEqual(status["actionable_backfill"]["ranges"], 0)

    def test_revalidation_failure_does_not_renew_or_release(self):
        self.observe()
        self.empty_probes()
        suspended = self.now
        self.now += 30 * DAY
        job = self.next_job("boundary_probe")
        self.service.complete(job, FetchResult.retryable_failure("timeout"), self.now)
        self.assertEqual(self.evidence()["suspended_ms"], suspended)
        self.assertIsNone(self.planner.next_background("bitget", self.now))
        self.now += self.config.scheduling.retry_max_seconds * 1000
        self.assertEqual(self.next_job("boundary_probe"), job)
        self.empty_probes()
        self.assertEqual(self.evidence()["suspended_ms"], self.now)

    def test_stale_probe_cannot_suspend_new_lifecycle(self):
        self.observe()
        job = self.next_job("boundary_probe")
        self.registry.db.execute("UPDATE markets SET status='delisted', ended_ms=?", (self.now,))
        self.registry.apply_snapshot("bitget", [Market("AAA", "AAA")], self.now + DAY,
                                     retry_ms=5000, change_percent=100)
        self.assertNotEqual(self.registry.active_markets("bitget")[0]["id"], self.mid)
        self.planner.sync(self.now + DAY)
        self.service.complete(job, EMPTY, self.now + DAY)
        self.assertIsNone(self.registry.db.execute("SELECT * FROM historical_boundaries").fetchone())

    def test_no_verified_history_cannot_create_boundary(self):
        self.registry.db.execute("DELETE FROM verified_coverage")
        self.start()
        self.service.complete(self.next_job("backfill"), EMPTY, self.now)
        self.assertIsNone(self.evidence())

    def test_config_rejects_unsafe_or_unsupported_settings(self):
        path = Path(self.config.data_directory) / "test.toml"
        path.write_text('[storage]\ndata_directory="test"\n')
        self.assertFalse(load_config(path).historical_boundary.enabled)
        for option in ('enabled=1', 'exchanges=["bybit"]', 'intervals=["1h"]',
                       'minimum_empty_attempts=1', 'minimum_observation_hours=0',
                       'probe_lookback_days=[7,1]', 'probe_lookback_days=[1,1]',
                       'probe_candles=201', 'revalidation_days=0', 'bad_setting=1'):
            with self.subTest(option=option):
                path.write_text('[storage]\ndata_directory="test"\n[historical_boundary]\n' + option)
                with self.assertRaises(ValueError):
                    load_config(path)
