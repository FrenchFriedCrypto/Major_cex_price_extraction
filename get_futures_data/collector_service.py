"""Bounded continuous REST collection, using the registry and archive writer.

Workers only fetch immutable request windows. A single owner validates and
commits results, schedules discovery, and commits archive maintenance. There
is no queue of unbounded futures and no overlapping work for one series.
"""

from concurrent.futures import ThreadPoolExecutor
import json
import logging
import os
import threading

import requests

from collector_adapters import ExchangeAdapter
from collector_archive_common import check_free_space, Partition, month_from_ms, previous_month
from collector_maintenance import ArchiveMaintenance
from collector_schedule import SeriesPlanner, retreat
from collector_storage import HotStore
from collector_state import history_availability
from futures_common import (
    FetchResult, FetchStatus, KlineValidationError, OHLCRelationshipError,
    isolate_invalid_ohlc, pooled_http_session,
    utc_now_ms, validate_raw_kline_rows,
)
from futures_rate_limit import (
    RequestCancelled, cancellable_rate_waits, configure_exchange_rate_limits,
)


LOG = logging.getLogger("futures-collector")
EMPTY_LOG_INTERVAL_MS = 60000


class ExchangeWorkerPool:
    """Dedicated per-exchange bounded workers and per-thread HTTP sessions."""
    def __init__(self, config, stop):
        self.stop = stop
        self.executors = {
            ex: ThreadPoolExecutor(max_workers=config.scheduling.workers[ex],
                                   thread_name_prefix=f"rest-{ex}")
            for ex in config.exchanges
        }
        self.local = threading.local()
        self.sessions = []
        self.session_lock = threading.Lock()

    def _run(self, function, args):
        if self.stop.is_set():
            raise RequestCancelled("collector shutdown")
        session = getattr(self.local, "session", None)
        if session is None:
            session = requests.Session()
            self.local.session = session
            with self.session_lock:
                self.sessions.append(session)
        with pooled_http_session(session), cancellable_rate_waits(self.stop):
            return function(*args)

    def submit(self, exchange, function, *args):
        return self.executors[exchange].submit(self._run, function, args)

    def close(self):
        self.stop.set()
        for executor in self.executors.values():
            executor.shutdown(wait=True, cancel_futures=True)
        for session in self.sessions:
            session.close()


class ContinuousCollector:
    def __init__(self, config, registry, discovery, *, adapters=None, clock=utc_now_ms,
                 archive=None, planner=None):
        self.config = config
        self.registry = registry
        self.discovery = discovery
        self.clock = clock
        self.options = config.scheduling
        if adapters is None:
            configure_exchange_rate_limits(self.options.rate_budgets)
            adapters = {ex: ExchangeAdapter(ex, config) for ex in config.exchanges}
        self.adapters = adapters
        self.planner = planner or SeriesPlanner(
            config, registry, batch_limit=lambda ex, interval: self.adapters[ex].batch_limit(interval))
        self.store = HotStore(registry)
        self.archive = archive or ArchiveMaintenance(config, registry, clock=clock)
        self.pending = {}  # series key -> (job, future)
        self.history_pending = None
        evidence = history_availability(registry.db, "mexc", "5m", self.clock())
        self.history_probe_due = evidence["next_probe_ms"] if evidence else 0
        self.five_minute_streak = dict.fromkeys(config.exchanges, 0)
        self.heartbeat_due = 0
        self.empty_log = {}  # (exchange, interval, kind) -> (window start, suppressed count)
        self._monthly_guard_checked_at = None
        self._monthly_guard_value = True

    def _failure(self, job, failure, message, now, *, returned_opens=None, invalid_opens=()):
        refresh_candidate = (failure == "empty" and job.exchange == "mexc"
                             and job.kind == "live" and job.interval == "5m")
        prior = self.registry.db.execute(
            "SELECT live_failures,last_result FROM candle_series WHERE market_id=? AND interval=?",
            job.series_key,
        ).fetchone() if refresh_candidate else None
        self.planner.record_failure(job, now, failure, message,
                                    returned_opens=returned_opens, invalid_opens=invalid_opens)
        if (prior is not None and prior["live_failures"] >= 2 and prior["last_result"] == "empty"
                and self.planner.current_market(job) is not None
                and self.registry.request_early_refresh(job.exchange, now)):
            LOG.info("market_refresh_requested exchange=%s reason=repeated_empty_live symbol=%s",
                     job.exchange, job.symbol)
        if failure == "empty":
            self._flush_empty_logs(now)
            category = (job.exchange, job.interval, job.kind)
            if category in self.empty_log:
                started, count = self.empty_log[category]
                self.empty_log[category] = (started, count + 1)
                return
            self.empty_log[category] = (now, 0)
        LOG.warning("candle_job_failed exchange=%s symbol=%s interval=%s kind=%s "
                    "start=%s end=%s result=%s error=%s",
                    job.exchange, job.symbol, job.interval, job.kind, job.start_ms, job.end_ms,
                    failure, str(message)[:200])

    def _flush_empty_logs(self, now, *, force=False):
        for category, (started, count) in list(self.empty_log.items()):
            if force or now >= started + EMPTY_LOG_INTERVAL_MS:
                if count:
                    LOG.warning("candle_job_failed_summary exchange=%s interval=%s kind=%s "
                                "result=empty additional_jobs=%s window_seconds=%s",
                                *category, count, max(0, (now - started) // 1000))
                del self.empty_log[category]

    def complete(self, job, result, now):
        if job.kind == "boundary_probe":
            self.planner.record_boundary_probe(job, result, now)
            return False  # Evidence only. No probe rows enter the hot store.
        if self.planner.current_market(job) is None:
            LOG.info("candle_job_discarded exchange=%s market_id=%s reason=lifecycle_changed",
                     job.exchange, job.market_id)
            return False
        if not isinstance(result, FetchResult):
            self._failure(job, "invalid", "adapter did not return a typed FetchResult", now)
            return False
        if not result.succeeded:
            kind = "retryable" if result.status == FetchStatus.RETRYABLE_FAILURE else "terminal"
            self._failure(job, kind, result.message, now)
            return False
        if (result.status == FetchStatus.SUCCESS_EMPTY) != (not result.rows):
            self._failure(job, "invalid", "inconsistent adapter status and rows", now)
            return False
        if not result.rows:
            self._failure(job, "empty", "valid empty response for an expected closed window", now)
            return False
        try:
            validate_raw_kline_rows(
                result.rows, symbol=job.symbol, interval=job.interval, start_ms=job.start_ms,
                end_ms=job.end_ms, require_full_window=True,
            )
        except (KlineValidationError, TypeError, OverflowError) as exc:
            # A valid but incomplete response is a scheduling hint, not
            # verified coverage. NEVER commit its partial rows.
            returned_opens = None
            invalid_opens = ()
            try:
                validate_raw_kline_rows(
                    result.rows, symbol=job.symbol, interval=job.interval,
                    start_ms=job.start_ms, end_ms=job.end_ms, require_full_window=False,
                )
                failure = "partial"
                if job.kind in {"backfill", "repair"}:
                    returned_opens = tuple(int(float(row[0])) for row in result.rows)
            except (KlineValidationError, TypeError, ValueError, OverflowError):
                failure = "invalid"
                if isinstance(exc, OHLCRelationshipError) and job.kind in {"repair", "backfill"}:
                    hints = isolate_invalid_ohlc(
                        result.rows, symbol=job.symbol, interval=job.interval,
                        start_ms=job.start_ms, end_ms=job.end_ms,
                    )
                    if hints is not None:
                        returned_opens, invalid_opens = hints
            self._failure(job, failure, str(exc), now,
                          returned_opens=returned_opens, invalid_opens=invalid_opens)
            return False
        # SQLite errors or planner callback errors are fatal writer failures,
        # not retriable provider errors. The transaction rolls back as a unit.
        self.store.commit_window(
            job.market_id, job.symbol, job.interval, job.start_ms, job.end_ms, result,
            now_ms=now, settlement_delay_ms=self.config.settlement_delay_seconds * 1000,
            on_commit=lambda _revision: self.planner.record_success(job, now),
        )
        return True

    def harvest(self, now, *, stopping=False):
        for key, (job, future) in list(self.pending.items()):
            if not future.done():
                continue
            del self.pending[key]
            if future.cancelled():
                continue
            try:
                result = future.result()
            except RequestCancelled:
                # No verified progress, so restart re-derives this job.
                continue
            except Exception as exc:
                if not stopping:
                    self.complete(job, FetchResult.retryable_failure(str(exc)), now)
                continue
            # A completed, valid request may still be committed while draining.
            self.complete(job, result, now)

    def inflight(self, exchange):
        return [job for job, _ in self.pending.values() if job.exchange == exchange]

    def _harvest_history_probe(self, now):
        future = self.history_pending
        if future is None or not future.done():
            return
        self.history_pending = None
        if future.cancelled():
            return
        try:
            floor, error = future.result()
        except RequestCancelled:
            return
        except Exception as exc:
            floor, error = None, str(exc)
        self.registry.record_history_probe(now, floor, error)
        evidence = history_availability(self.registry.db, "mexc", "5m", now)
        self.history_probe_due = evidence["next_probe_ms"]
        LOG.info("history_availability exchange=mexc interval=5m floor_ms=%s error=%s",
                 evidence["floor_ms"], evidence["last_error"])

    def dispatch(self, network, now):
        for exchange in self.config.exchanges:
            workers = self.options.workers[exchange]
            inflight = self.inflight(exchange)
            probing = exchange == "mexc" and self.history_pending is not None
            occupied = len(inflight) + int(exchange in self.discovery.pending) + int(probing)
            if occupied < workers:
                if self.discovery.submit_exchange(
                    exchange, lambda fn, *args, ex=exchange: network.submit(ex, fn, *args)
                ):
                    occupied += 1
            background = sum(job.kind != "live" for job in inflight) + int(probing)
            background_cap = min(self.options.background_worker_limit, max(1, workers - 1))
            while occupied < workers:
                busy = tuple(self.pending)
                job = None
                if self.five_minute_streak[exchange] >= self.options.five_minute_priority_burst:
                    # A small bounded share for seriously overdue 4h jobs
                    # prevents indefinite starvation in an overloaded 5m cycle.
                    job = self.planner.next_live(exchange, now, busy, overdue_four_hour=True)
                if job is None:
                    job = self.planner.next_live(exchange, now, busy)
                if (job is None and background < background_cap and exchange == "mexc"
                        and "5m" in self.config.intervals and self.history_pending is None
                        and (self.options.repair_enabled or self.options.backfill_enabled)
                        and now >= self.history_probe_due
                        and hasattr(self.adapters[exchange], "probe_history")):
                    self.history_pending = network.submit(exchange, self.adapters[exchange].probe_history, now)
                    occupied += 1
                    background += 1
                    continue
                if job is None and background < background_cap:
                    job = self.planner.next_background(exchange, now, busy)
                if job is None:
                    break
                if job.series_key in self.pending:
                    raise RuntimeError("planner produced duplicate inflight series")
                future = network.submit(exchange, self.adapters[exchange].fetch, job)
                self.pending[job.series_key] = job, future
                if job.kind == "live" and job.interval == "5m":
                    self.five_minute_streak[exchange] += 1
                elif job.kind == "live" and job.interval == "4h":
                    self.five_minute_streak[exchange] = 0
                occupied += 1
                background += int(job.kind != "live")

    def monthly_ready(self, now):
        # Wait for at least one attempt at the final prior-month candle for
        # known active series. The bounded grace then permits partial archives,
        # rather than letting one unavailable instrument block publication.
        year, month = previous_month(*month_from_ms(now))
        for exchange in self.config.exchanges:
            for interval in self.config.intervals:
                part = Partition(exchange, interval, year, month)
                due = part.due_ms(self.config)
                if not due <= now < due + self.options.month_end_grace_seconds * 1000:
                    continue
                final_open = retreat(interval, part.grid_bounds[1], 1)
                if self.registry.db.execute(
                    """SELECT 1 FROM candle_gaps g JOIN markets m ON m.id=g.market_id
                       WHERE m.exchange=? AND m.ended_ms IS NULL AND g.interval=?
                       AND g.start_ms<=? AND g.end_ms>? AND g.status='pending' AND g.attempts=0 LIMIT 1""",
                    (exchange, interval, final_open, final_open),
                ).fetchone():
                    return False
        return True

    def heartbeat(self, now, *, force=False, error=None):
        self._flush_empty_logs(now, force=force)
        if not force and now < self.heartbeat_due:
            return
        self.heartbeat_due = now + 5000
        inflight = {}
        for ex in self.config.exchanges:
            jobs = self.inflight(ex)
            inflight[ex] = {
                "live": sum(j.kind == "live" for j in jobs),
                "repair": sum(j.kind == "repair" for j in jobs),
                "backfill": sum(j.kind == "backfill" for j in jobs),
                "revision": sum(j.kind == "revision" for j in jobs),
                "boundary_probe": sum(j.kind == "boundary_probe" for j in jobs),
                "discovery": int(ex in self.discovery.pending),
                "availability_probe": int(ex == "mexc" and self.history_pending is not None),
            }
        rss = None
        if os.name != "nt":
            try:
                with open("/proc/self/statm", encoding="ascii") as stream:
                    rss = int(stream.read().split()[1]) * os.sysconf("SC_PAGE_SIZE")
            except (OSError, ValueError, IndexError):
                pass
        self.registry.db.execute(
            """UPDATE collector_runtime SET heartbeat_ms=?,inflight_json=?,last_error=?,process_rss_bytes=?
               WHERE singleton=1""", (now, json.dumps(inflight), error, rss))

    def tick(self, network, archive_executor, *, stopping=False):
        now = self.clock()
        self.discovery.harvest(stopping=stopping)
        self._harvest_history_probe(now)
        self.planner.sync(now)
        self.harvest(now, stopping=stopping)
        if not stopping:
            self.dispatch(network, now)
        if self._monthly_guard_checked_at is None or now >= self._monthly_guard_checked_at + 1000:
            self._monthly_guard_value = self.monthly_ready(now)
            self._monthly_guard_checked_at = now
        self.archive.tick(archive_executor, stopping=stopping, consolidate=self._monthly_guard_value)
        self.heartbeat(now)

    def run(self, stop):
        self.archive.publisher.recover(verify_all=True)
        self.archive.prune_due = True
        started = self.clock()
        self.registry.db.execute(
            """UPDATE collector_runtime SET started_ms=?,heartbeat_ms=?,stopped_ms=NULL,
               last_error=NULL WHERE singleton=1""",
            (started, started))
        network = ExchangeWorkerPool(self.config, stop)
        delay = self.options.poll_milliseconds / 1000
        try:
            with ThreadPoolExecutor(max_workers=1, thread_name_prefix="archive") as archive_executor:
                try:
                    while (not stop.is_set() or self.pending or self.discovery.pending or self.history_pending
                           or self.archive.busy):
                        if not stop.is_set() and self.clock() >= self.heartbeat_due:
                            check_free_space(self.config)
                        self.tick(network, archive_executor, stopping=stop.is_set())
                        if stop.is_set():
                            if self.pending or self.discovery.pending or self.history_pending or self.archive.busy:
                                threading.Event().wait(delay)
                        else:
                            stop.wait(delay)
                except BaseException:
                    stop.set()
                    raise
            self.heartbeat(self.clock(), force=True)
            self.registry.db.execute("UPDATE collector_runtime SET stopped_ms=? WHERE singleton=1", (self.clock(),))
        except BaseException as exc:
            try:
                self.heartbeat(self.clock(), force=True, error=str(exc)[:1000])
                self.registry.db.execute("UPDATE collector_runtime SET stopped_ms=? WHERE singleton=1",
                                         (self.clock(),))
            except Exception:
                LOG.exception("collector heartbeat failed while stopping")
            raise
        finally:
            network.close()
