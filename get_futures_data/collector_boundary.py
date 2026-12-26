"""Temporary, per-lifecycle limits on speculative Bitget backfills.

Only the scheduler thread writes evidence. Probes never publish candles.
A missing next_probe_ms means observing, a non-null suspended_ms means
withhold earlier backfills even while a revalidation is in progress.
"""

import json
import logging

from futures_common import INTERVAL_MS, FetchResult, FetchStatus, KlineValidationError, validate_raw_kline_rows


LOG = logging.getLogger("futures-collector")
DAY_MS = 86400000


class HistoricalBoundaries:
    def __init__(self, db, config, batch_limit):
        self.db = db
        self.options = config.historical_boundary
        self.retry_ms = config.scheduling.retry_max_seconds * 1000
        self.batch_limit = batch_limit

    def _plan(self, interval):
        step = INTERVAL_MS[interval]
        limit = self.batch_limit("bitget", interval)
        # A 4h request can span 33 days. Sample beyond the original request,
        # using at most one day per probe so the offsets cannot overlap.
        offset = limit * step if interval == "4h" else 0
        width = min(self.options.probe_candles, limit, DAY_MS // step) * step
        return offset, width

    def _policy(self, interval):
        # Enabling another interval must preserve the original 5m fingerprint.
        offset, width = self._plan(interval)
        policy = [dict(vars(self.options), intervals=[interval]), width]
        if offset:
            policy.append(offset)
        return json.dumps(policy, sort_keys=True)

    def _get(self, key):
        return self.db.execute(
            "SELECT * FROM historical_boundaries WHERE market_id=? AND interval=?", key
        ).fetchone()

    def discard(self, key):
        self.db.execute("DELETE FROM historical_boundaries WHERE market_id=? AND interval=?", key)

    def _edge(self, key):
        """Find the newest end of the contiguous schedulable prefix.

        A partial response can split the prefix into multiple retry ranges.
        Never infer from internal holes, unverified returned rows, or a
        market without any verified candles. Use only the existing VM queue.
        """
        series = self.db.execute(
            """SELECT s.planned_start_ms,s.first_verified_ms FROM candle_series s
               JOIN markets m ON m.id=s.market_id WHERE s.market_id=? AND s.interval=?
               AND m.listing_ms IS NULL AND m.ended_ms IS NULL AND m.status='active'""", key
        ).fetchone()
        if not series or series["first_verified_ms"] is None:
            return None
        start, first = series
        edge = start
        for a, b, failure in self.db.execute(
            """SELECT start_ms,end_ms,failure_kind FROM candle_gaps
               WHERE market_id=? AND interval=? AND kind='backfill'
               AND status='pending' AND pc_backed=0 ORDER BY start_ms""", key):
            if a != edge:
                break
            if failure in ("partial", "invalid_ohlc"):
                return None
            edge = b
        # Do not clip, repeat or skip a probe if the available span is too short.
        offset, width = self._plan(key[1])
        if edge <= first and edge - offset - self.options.probe_lookback_days[-1] * DAY_MS - width >= start:
            return edge
        return None

    def reconcile(self, key):
        row = self._get(key)
        if row and (not self.options.applies("bitget", key[1]) or row["policy"] != self._policy(key[1])
                    or row["boundary_ms"] != self._edge(key)):
            self.discard(key)

    def observe(self, job, now, failure):
        if job.kind != "backfill" or not self.options.applies(job.exchange, job.interval):
            return
        key = job.series_key
        row = self._get(key)
        edge = self._edge(key)
        if row and row["boundary_ms"] != edge:
            self.discard(key)
            row = None
        if edge is None or job.end_ms != edge:
            return
        if failure != "empty":
            # Only consecutive, explicitly successful empty edge responses count.
            if row:
                self.discard(key)
            return
        if row and row["next_probe_ms"] is not None:
            return
        first = row["first_empty_ms"] if row else now
        count = row["empty_count"] + 1 if row else 1
        ready = (count >= self.options.minimum_empty_attempts
                 and now - first >= self.options.minimum_observation_hours * 3600000)
        self.db.execute(
            """INSERT INTO historical_boundaries
               (market_id,interval,boundary_ms,policy,first_empty_ms,last_empty_ms,empty_count,next_probe_ms)
               VALUES (?,?,?,?,?,?,?,?) ON CONFLICT(market_id,interval) DO UPDATE SET
               last_empty_ms=excluded.last_empty_ms,empty_count=excluded.empty_count,
               next_probe_ms=excluded.next_probe_ms""",
            (*key, edge, self._policy(job.interval), first, now, count, now if ready else None))

    def window(self, row):
        offset, width = self._plan(row["interval"])
        days = self.options.probe_lookback_days[row["probe_index"]]
        end = row["boundary_ms"] - offset - days * DAY_MS
        return end - width, end

    @staticmethod
    def _validate(job, result):
        if not isinstance(result, FetchResult) or not result.succeeded:
            raise ValueError(result.message if isinstance(result, FetchResult) else "invalid probe result")
        if result.status == FetchStatus.SUCCESS_EMPTY and not result.rows:
            return ()
        if result.status != FetchStatus.SUCCESS_ROWS or not result.rows:
            raise ValueError("inconsistent probe status and rows")
        validate_raw_kline_rows(result.rows, symbol=job.symbol, interval=job.interval,
                                start_ms=job.start_ms, end_ms=job.end_ms, require_full_window=False)
        return tuple(int(float(row[0])) for row in result.rows)

    def complete(self, job, result, now):
        """Advance one probe atomically. Return observed opens for normal re-fetch."""
        key = job.series_key
        row = self._get(key)
        if (not row or row["next_probe_ms"] is None or row["next_probe_ms"] > now
                or self.window(row) != (job.start_ms, job.end_ms)):
            return ()
        if self._edge(key) != row["boundary_ms"]:
            self.discard(key)
            return ()
        try:
            opens = self._validate(job, result)
        except (KlineValidationError, ValueError, TypeError, OverflowError) as exc:
            # Keep the same probe due, including when revalidating a suspension.
            self.db.execute(
                """UPDATE historical_boundaries SET next_probe_ms=?,last_error=?
                   WHERE market_id=? AND interval=?""", (now + self.retry_ms, str(exc)[:500], *key))
            return ()
        if opens:
            self.discard(key)
            LOG.info("historical_boundary_reopened symbol=%s interval=%s boundary_ms=%s",
                     job.symbol, job.interval, row["boundary_ms"])
            return opens
        index = row["probe_index"] + 1
        next_due = now
        suspended = row["suspended_ms"]
        if index == len(self.options.probe_lookback_days):
            index = 0
            suspended = now
            next_due = now + self.options.revalidation_days * DAY_MS
            LOG.info("historical_boundary_suspended symbol=%s interval=%s boundary_ms=%s next_probe_ms=%s",
                     job.symbol, job.interval, row["boundary_ms"], next_due)
        self.db.execute(
            """UPDATE historical_boundaries SET probe_index=?,next_probe_ms=?,suspended_ms=?,
               last_error=NULL WHERE market_id=? AND interval=?""",
            (index, next_due, suspended, *key))
        return ()
