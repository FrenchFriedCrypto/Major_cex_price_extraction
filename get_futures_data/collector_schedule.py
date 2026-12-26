"""Durable native candle targets and range-based repair/backfill planning.

Only compact coverage ranges are read when planning. No candle-table or
Parquet-history scan is needed to schedule work. The single writer owns all
state mutations; completed coverage and job outcomes commit together.
"""

from dataclasses import dataclass, replace
from datetime import datetime, timezone
import hashlib
import random

from futures_common import (
    INTERVAL_MS, advance_candle_open_ms, ceil_to_candle_boundary,
    floor_to_candle_boundary, settled_candle_end_ms,
)
from futures_rate_limit import HYPERLIQUID_CANDLE_LIMIT
from collector_boundary import HistoricalBoundaries
from collector_state import history_availability, valid_opening_hints
from pc_history_coverage import PcHistory, mark_pc_gaps


HISTORICAL_EMPTY_AGE_MS = 24 * 60 * 60 * 1000
STALE_BACKFILL_AGE_MS = 7 * HISTORICAL_EMPTY_AGE_MS
STALE_BACKFILL_ATTEMPTS = 12


def retreat(interval, boundary, count):
    if interval != "1M":
        return boundary - count * INTERVAL_MS[interval]
    current = datetime.fromtimestamp(boundary / 1000, timezone.utc)
    year, month = divmod(current.year * 12 + current.month - 1 - count, 12)
    return int(datetime(year, month + 1, 1, tzinfo=timezone.utc).timestamp() * 1000)


def count_candles(interval, start, end):
    if end <= start:
        return 0
    if interval != "1M":
        return (end - start) // INTERVAL_MS[interval]
    a, b = (datetime.fromtimestamp(value / 1000, timezone.utc) for value in (start, end))
    return (b.year - a.year) * 12 + b.month - a.month


def documented_history_floor(exchange, interval, now_ms):
    if exchange != "hyperliquid":
        return None
    # The API's most recent 5000 include a potentially forming candle.
    # Never claim the preceding missing history is verified.
    current = floor_to_candle_boundary(interval, now_ms)
    return max(ceil_to_candle_boundary(interval, 0),
               retreat(interval, current, HYPERLIQUID_CANDLE_LIMIT - 1))


def _offset(key, seconds):
    if seconds <= 0:
        return 0
    return int.from_bytes(hashlib.sha256(str(key).encode()).digest()[:8], "big") % seconds


@dataclass(frozen=True)
class Gap:
    start_ms: int
    end_ms: int
    kind: str = "backfill"
    status: str = "pending"
    attempts: int = 0
    next_attempt_ms: int = 0
    batch_limit: int | None = None
    failure_kind: str | None = None
    last_error: str | None = None
    pc_backed: bool = False


@dataclass(frozen=True)
class CandleJob:
    exchange: str
    market_id: int
    native_id: str
    symbol: str
    interval: str
    start_ms: int
    end_ms: int
    kind: str
    gap_start_ms: int | None = None
    gap_end_ms: int | None = None

    @property
    def series_key(self):
        return self.market_id, self.interval


def _merge_adjacent(gaps):
    result = []
    for gap in gaps:
        if gap.end_ms <= gap.start_ms:
            continue
        if (result and result[-1].end_ms == gap.start_ms
                and replace(result[-1], start_ms=gap.start_ms, end_ms=gap.end_ms) == gap):
            result[-1] = replace(result[-1], end_ms=gap.end_ms)
        else:
            result.append(gap)
    return result


def missing_spans(coverage, start, end):
    cursor = start
    for a, b in coverage:
        if b <= cursor:
            continue
        if a >= end:
            break
        if cursor < a:
            yield cursor, a
        cursor = max(cursor, b)
    if cursor < end:
        yield cursor, end


def response_spans(interval, start, end, returned_opens, invalid_opens=()):
    """Partition a window into observed, absent and isolated corrupt ranges."""
    spans = []
    cursor = start
    labels = dict.fromkeys(returned_opens, True)
    for open_ms in invalid_opens:
        if open_ms in labels:
            raise ValueError("conflicting partial response hint")
        labels[open_ms] = "invalid_ohlc"
    for open_ms, label in sorted(labels.items()):
        if not start <= open_ms < end or floor_to_candle_boundary(interval, open_ms) != open_ms:
            raise ValueError("partial response hint is outside the requested candle grid")
        if cursor < open_ms:
            spans.append((cursor, open_ms, False))
        next_open = advance_candle_open_ms(open_ms, interval, 1)
        if spans and spans[-1][2] == label and spans[-1][1] == open_ms:
            spans[-1] = (spans[-1][0], next_open, label)
        else:
            spans.append((open_ms, next_open, label))
        cursor = next_open
    if cursor < end:
        spans.append((cursor, end, False))
    return spans


def reconcile_ranges(coverage, previous, start, end, reachable, active):
    """Subtract verified coverage; retain retry metadata on still-missing spans."""
    first = coverage[0][0] if coverage else None
    result = []
    index = 0
    for a, b in missing_spans(coverage, start, end):
        cursor = a
        while index < len(previous) and previous[index].end_ms <= cursor:
            index += 1
        while cursor < b:
            prior = previous[index] if index < len(previous) else None
            if prior is None or prior.start_ms >= b:
                gap = Gap(cursor, b)
            elif prior.start_ms > cursor:
                gap = Gap(cursor, min(prior.start_ms, b))
            else:
                gap = replace(prior, start_ms=cursor, end_ms=min(prior.end_ms, b))
            kind = "backfill" if first is None or gap.end_ms <= first else "repair"
            gap = replace(gap, kind=kind)
            if reachable is not None and gap.start_ms < reachable:
                until = min(gap.end_ms, reachable)
                result.append(replace(gap, end_ms=until, status="unreachable",
                                      failure_kind="documented_retention",
                                      last_error="outside documented recent-candle reach"))
                if until < gap.end_ms:
                    result.append(replace(gap, start_ms=until,
                                          status="pending" if active else "inactive"))
            else:
                # A relisted identical lifecycle may resume its prior gaps.
                status = "unreachable" if gap.status == "unreachable" else (
                    "pending" if active else "inactive")
                result.append(replace(gap, status=status))
            cursor = gap.end_ms
            while index < len(previous) and previous[index].end_ms <= cursor:
                index += 1
    return _merge_adjacent(result)


class SeriesPlanner:
    def __init__(self, config, registry, *, batch_limit=None, jitter=None):
        self.config = config
        self.options = config.scheduling
        self.registry = registry
        self.db = registry.db
        self.batch_limit = batch_limit or (lambda exchange, _interval: self.options.batch_candles[exchange])
        self.boundaries = HistoricalBoundaries(self.db, config, self.batch_limit)
        self._probe_exchanges = {ex for ex in config.exchanges
                                 if any(config.historical_boundary.applies(ex, i) for i in config.intervals)}
        self._background_turn = dict.fromkeys(config.exchanges, 0)
        self.jitter = jitter or (lambda seconds: seconds * random.uniform(0.8, 1.2))
        self._synced = {}
        self.pc_history = PcHistory(config.data_directory)
        self._pc_ranges = {}

    @staticmethod
    def _key(row):
        return row["market_id"], row["interval"]

    def _coverage(self, market_id, interval):
        return [tuple(row) for row in self.db.execute(
            "SELECT start_ms,end_ms FROM verified_coverage WHERE market_id=? AND interval=? ORDER BY start_ms",
            (market_id, interval))]

    def gaps(self, market_id, interval):
        return [Gap(**dict(row)) for row in self.db.execute(
            """SELECT start_ms,end_ms,kind,status,attempts,next_attempt_ms,batch_limit,failure_kind,last_error,pc_backed
               FROM candle_gaps WHERE market_id=? AND interval=? ORDER BY start_ms""", (market_id, interval))]

    def _save_gaps(self, market_id, interval, old, new):
        spans = self._pc_ranges.get((market_id, interval), ())
        if spans or any(g.pc_backed for g in new):
            new = _merge_adjacent(mark_pc_gaps(new, spans))
        if old == new:
            return
        # A sparse series can have hundreds of independent retry ranges.
        # Replace only changed rows inside the caller's transaction.
        previous = set(old)
        self.db.executemany(
            "DELETE FROM candle_gaps WHERE market_id=? AND interval=? AND start_ms=?",
            ((market_id, interval, g.start_ms) for g in previous.difference(new)))
        self.db.executemany(
            """INSERT INTO candle_gaps
               (market_id,interval,start_ms,end_ms,kind,status,attempts,next_attempt_ms,batch_limit,failure_kind,last_error,pc_backed)
               VALUES (?,?,?,?,?,?,?,?,?,?,?,?)""",
            ((market_id, interval, g.start_ms, g.end_ms, g.kind, g.status, g.attempts,
              g.next_attempt_ms, g.batch_limit, g.failure_kind, g.last_error, g.pc_backed)
             for g in new if g not in previous))

    def _expected_start(self, market, interval):
        if market["listing_ms"] is not None:
            return floor_to_candle_boundary(interval, market["listing_ms"])
        if market["lifecycle"] > 1 or market["prior_symbol"]:
            # Without a listing timestamp a reused symbol cannot safely be
            # backfilled before this lifecycle was first observed.
            return ceil_to_candle_boundary(interval, market["first_seen_ms"])
        return ceil_to_candle_boundary(interval, self.options.history_start_ms)

    def _sync_one(self, market, interval, now, target, reachable, opening=None):
        market_id = market["id"]
        self._pc_ranges[market_id, interval] = self.pc_history.ranges_for(market, interval)
        start = self._expected_start(market, interval)
        active = market["ended_ms"] is None
        if not active:
            target = min(target, settled_candle_end_ms(
                interval, market["ended_ms"], settlement_delay_ms=self.config.settlement_delay_seconds * 1000))
        coverage = self._coverage(market_id, interval)
        first, latest = (coverage[0][0], coverage[-1][1]) if coverage else (None, None)
        if opening is not None:
            start = floor_to_candle_boundary(interval, opening)
        end = max(start, target)
        live_target = end if active and end > start else None
        stagger = (_offset((market["exchange"], market["native_id"], market["lifecycle"]),
                           self.options.four_hour_stagger_seconds) if interval == "4h" else 0)
        live_due = live_target + (self.config.settlement_delay_seconds + stagger) * 1000 if live_target else None
        count = min(self.options.live_window_candles, self.batch_limit(market["exchange"], interval))
        reserve = max(start, retreat(interval, live_target, count), reachable or 0) if live_target else None
        cadence = self.revision_cadence(interval)
        revision_due = now + (1 + _offset((market_id, interval), cadence)) * 1000
        self.db.execute(
            """INSERT INTO candle_series(market_id,interval,planned_start_ms,planned_end_ms,
               reachable_start_ms,first_verified_ms,last_verified_end_ms,live_target_ms,
               live_due_ms,live_reserve_start_ms,revision_due_ms) VALUES (?,?,?,?,?,?,?,?,?,?,?)
               ON CONFLICT(market_id,interval) DO UPDATE SET
                planned_start_ms=excluded.planned_start_ms,planned_end_ms=excluded.planned_end_ms,
                reachable_start_ms=excluded.reachable_start_ms,first_verified_ms=excluded.first_verified_ms,
                last_verified_end_ms=excluded.last_verified_end_ms,live_target_ms=excluded.live_target_ms,
                live_due_ms=excluded.live_due_ms,live_reserve_start_ms=excluded.live_reserve_start_ms,
                live_next_attempt_ms=CASE WHEN candle_series.live_target_ms IS NULL
                    AND excluded.live_target_ms IS NOT NULL THEN 0 ELSE candle_series.live_next_attempt_ms END,
                live_failures=CASE WHEN candle_series.live_target_ms IS NULL
                    AND excluded.live_target_ms IS NOT NULL THEN 0 ELSE candle_series.live_failures END""",
            (market_id, interval, start, end, reachable, first, latest, live_target,
             live_due, reserve, revision_due))
        old = self.gaps(market_id, interval)
        new = reconcile_ranges(coverage, old, start, end, reachable, active)
        self._save_gaps(market_id, interval, old, new)
        if market["exchange"] == "bitget" and interval in ("5m", "4h"):
            self.boundaries.reconcile((market_id, interval))

    def sync(self, now):
        """Recompute targets at native boundaries/discovery changes (and startup)."""
        if self.pc_history.refresh(now):
            self._synced.clear()
        for exchange in self.config.exchanges:
            version = self.registry.discovery_state(exchange)["version"]
            for interval in self.config.intervals:
                target = settled_candle_end_ms(interval, now,
                                               settlement_delay_ms=self.config.settlement_delay_seconds * 1000)
                reachable = documented_history_floor(exchange, interval, now)
                key, fingerprint = (exchange, interval), (version, target, reachable)
                if self._synced.get(key) == fingerprint:
                    continue
                with self.registry.transaction():
                    openings = valid_opening_hints(self.db, exchange)
                    markets = self.db.execute(
                        """SELECT m.*, EXISTS(SELECT 1 FROM markets p WHERE p.exchange=m.exchange
                               AND p.symbol=m.symbol AND p.id<m.id) AS prior_symbol
                           FROM markets m WHERE m.exchange=?""", (exchange,)).fetchall()
                    for market in markets:
                        self._sync_one(market, interval, now, target, reachable, openings.get(market["id"]))
                self._synced[key] = fingerprint

    def revision_cadence(self, interval):
        return max(self.options.revision_cadence_seconds, INTERVAL_MS[interval] // 1000)

    def _base_filter(self, exchange, busy, alias="s"):
        clauses = ["m.exchange=?", "m.ended_ms IS NULL",
                   """NOT EXISTS(SELECT 1 FROM legacy_market_identity l WHERE l.exchange=m.exchange
                        AND l.canonical_native_id=m.native_id AND l.provider_native_id IS NULL)""",
                   f"{alias}.interval IN ({','.join('?' for _ in self.config.intervals)})"]
        args = [exchange, *self.config.intervals]
        for market_id, interval in busy:
            clauses.append(f"NOT ({alias}.market_id=? AND {alias}.interval=?)")
            args.extend((market_id, interval))
        return " AND ".join(clauses), args

    @staticmethod
    def _job(row, start, end, kind, gap=None):
        return CandleJob(row["exchange"], row["market_id"], row["native_id"], row["symbol"],
                         row["interval"], start, end, kind,
                         gap["start_ms"] if gap is not None else None,
                         gap["end_ms"] if gap is not None else None)

    def next_live(self, exchange, now, busy=(), *, overdue_four_hour=False):
        filters, args = self._base_filter(exchange, busy)
        if overdue_four_hour:
            filters += " AND s.interval='4h' AND s.live_due_ms<=?"
            args.append(now - self.options.four_hour_overdue_seconds * 1000)
        row = self.db.execute(
            f"""SELECT s.*,m.exchange,m.native_id,m.symbol FROM candle_series s JOIN markets m ON m.id=s.market_id
                WHERE {filters} AND s.live_target_ms IS NOT NULL
                AND s.live_target_ms>COALESCE(s.last_verified_end_ms,-1)
                AND s.live_due_ms<=? AND s.live_next_attempt_ms<=?
                ORDER BY CASE s.interval WHEN '5m' THEN 0 WHEN '4h' THEN 1 ELSE 2 END,
                         CASE WHEN s.last_live_attempt_end_ms=s.live_target_ms THEN 1 ELSE 0 END,
                         COALESCE(s.last_verified_end_ms,-1),s.live_due_ms,COALESCE(s.last_attempt_ms,0),s.market_id
                LIMIT 1""", (*args, now, now)).fetchone()
        if row is None:
            return None
        end = row["live_target_ms"]
        start = row["live_reserve_start_ms"]
        if row["live_failures"]:
            # Partial/empty latest windows must not hide the newest candle:
            # retry it alone; preceding missing candles still have gap records.
            start = max(start, retreat(row["interval"], end, 1))
        return self._job(row, start, end, "live") if start < end else None

    def _next_gap(self, exchange, now, busy, kind):
        filters, args = self._base_filter(exchange, busy)
        if kind == "backfill" and exchange in self._probe_exchanges:
            filters += """ AND NOT EXISTS (
                SELECT 1 FROM historical_boundaries h
                WHERE h.market_id=g.market_id AND h.interval=g.interval
                AND h.suspended_ms IS NOT NULL AND g.end_ms<=h.boundary_ms)"""
        evidence = history_availability(self.db, exchange, "5m", now)
        floor = evidence["floor_ms"] if evidence else None
        if floor is not None:
            filters += " AND (g.interval!='5m' OR g.end_ms>?)"
            args.append(floor)
        row = self.db.execute(
            f"""SELECT g.*,s.live_target_ms,s.live_reserve_start_ms,s.last_verified_end_ms,
                m.exchange,m.native_id,m.symbol
                FROM candle_gaps g JOIN candle_series s USING(market_id,interval)
                JOIN markets m ON m.id=g.market_id
                WHERE {filters} AND g.kind=? AND g.status='pending' AND g.pc_backed=0 AND g.next_attempt_ms<=?
                AND (s.live_target_ms IS NULL OR COALESCE(s.last_verified_end_ms,-1)>=s.live_target_ms
                     OR g.start_ms<s.live_reserve_start_ms)
                ORDER BY {('g.start_ms,' if exchange == 'hyperliquid' and kind == 'repair' else '')}
                         s.last_background_ms,CASE WHEN g.failure_kind='partial' THEN 0 ELSE 1 END,
                         g.next_attempt_ms,g.end_ms DESC,g.market_id
                LIMIT 1""", (*args, kind, now)).fetchone()
        if row is None:
            return None
        interval = row["interval"]
        start, end = row["start_ms"], row["end_ms"]
        floor = floor if interval == "5m" else None
        if floor is not None:
            start = max(start, floor)
        if row["live_target_ms"] is not None and (row["last_verified_end_ms"] or -1) < row["live_target_ms"]:
            end = min(end, row["live_reserve_start_ms"])
        limit = min(self.batch_limit(exchange, interval), row["batch_limit"] or self.batch_limit(exchange, interval))
        if kind == "backfill":
            start = max(start, retreat(interval, end, limit))  # work back from verified recent history
        else:
            end = min(end, advance_candle_open_ms(start, interval, limit))
            if row["failure_kind"] == "empty" and start < end:
                start, end = self._coalesce_empty_repairs(row, now, start, end, floor=floor)
        return self._job(row, start, end, kind, row) if start < end else None

    def _coalesce_empty_repairs(self, row, now, start, end, *, floor=None):
        """Batch adjacent due empty ranges without merging durable metadata."""
        interval = row["interval"]
        limit = self.batch_limit(row["exchange"], interval)
        remaining = limit - count_candles(interval, start, end)
        if remaining <= 0:
            return start, end
        upper = advance_candle_open_ms(end, interval, remaining)
        if (row["live_target_ms"] is not None
                and (row["last_verified_end_ms"] or -1) < row["live_target_ms"]):
            upper = min(upper, row["live_reserve_start_ms"])
        neighbors = self.db.execute(
            """SELECT * FROM candle_gaps WHERE market_id=? AND interval=?
               AND status='pending' AND pc_backed=0 AND kind='repair' AND failure_kind='empty'
               AND next_attempt_ms<=? AND start_ms<? AND end_ms>?""",
            (row["market_id"], interval, now, upper, retreat(interval, start, remaining)),
        ).fetchall()
        by_end = {g["end_ms"]: g for g in neighbors}
        by_start = {g["start_ms"]: g for g in neighbors}
        # Expand left, then right, only over contiguous still-due empty gaps.
        while remaining and start in by_end and (floor is None or start > floor):
            gap = by_end[start]
            count = min(remaining, gap["batch_limit"] or limit,
                        count_candles(interval, max(gap["start_ms"], floor or gap["start_ms"]), start))
            start = retreat(interval, start, count)
            remaining -= count
        while remaining and end < upper and end in by_start:
            gap = by_start[end]
            count = min(remaining, gap["batch_limit"] or limit,
                        count_candles(interval, end, min(gap["end_ms"], upper)))
            end = advance_candle_open_ms(end, interval, count)
            remaining -= count
        return start, end

    def _next_revision(self, exchange, now, busy):
        filters, args = self._base_filter(exchange, busy)
        row = self.db.execute(
            f"""SELECT s.*,m.exchange,m.native_id,m.symbol FROM candle_series s JOIN markets m ON m.id=s.market_id
                WHERE {filters} AND s.revision_due_ms<=? AND s.last_verified_end_ms IS NOT NULL
                AND COALESCE(s.last_verified_end_ms,-1)>=s.live_target_ms
                ORDER BY s.revision_due_ms,s.last_background_ms,s.market_id LIMIT 1""",
            (*args, now)).fetchone()
        if row is None:
            return None
        interval = row["interval"]
        coverage = self._coverage(*self._key(row))
        a, end = coverage[-1]
        hours = (self.config.hot_5m_hours if interval == "5m" else
                 self.config.hot_4h_hours if interval == "4h" else self.config.hot_other_hours)
        start = max(a, row["planned_start_ms"], row["reachable_start_ms"] or 0,
                    ceil_to_candle_boundary(interval, now - hours * 3600000),
                    retreat(interval, end, min(self.options.revision_candles, self.batch_limit(exchange, interval))))
        if start >= end:
            self.db.execute("UPDATE candle_series SET revision_due_ms=? WHERE market_id=? AND interval=?",
                            (now + self.revision_cadence(interval)*1000, *self._key(row)))
            return None
        return self._job(row, start, end, "revision")

    def _next_boundary_probe(self, exchange, now, busy):
        filters, args = self._base_filter(exchange, busy, alias="h")
        row = self.db.execute(
            f"""SELECT h.*,m.exchange,m.native_id,m.symbol
                FROM historical_boundaries h JOIN markets m ON m.id=h.market_id
                WHERE {filters} AND h.next_probe_ms<=? AND m.listing_ms IS NULL
                AND m.status='active' ORDER BY h.next_probe_ms,h.market_id LIMIT 1""",
            (*args, now)).fetchone()
        if row:
            return self._job(row, *self.boundaries.window(row), "boundary_probe")

    def record_boundary_probe(self, job, result, now):
        with self.registry.transaction():
            if self.current_market(job) is None:
                return
            opens = self.boundaries.complete(job, result, now)
            if not opens:
                return
            # A positive sample may be far behind the empty edge. Prioritize
            # exact observed runs for normal full-window validation.
            old = self.gaps(*job.series_key)
            new = []
            for gap in old:
                if (gap.kind != "backfill" or gap.status != "pending" or gap.pc_backed
                        or gap.end_ms <= job.start_ms or gap.start_ms >= job.end_ms):
                    new.append(gap)
                    continue
                observed = [t for t in opens if gap.start_ms <= t < gap.end_ms]
                for a, b, present in response_spans(job.interval, gap.start_ms, gap.end_ms, observed):
                    if present:
                        new.append(Gap(a, b, failure_kind="partial",
                                       batch_limit=count_candles(job.interval, a, b)))
                    else:
                        new.append(replace(gap, start_ms=a, end_ms=b))
            self._save_gaps(*job.series_key, old, _merge_adjacent(new))

    def next_background(self, exchange, now, busy=()):
        # A permanently busy repair queue must leave room for other due work.
        # Count selections, not polls, and fall through when a queue is empty.
        turn = self._background_turn[exchange] + 1
        if turn == 16:
            order = ("backfill", "revision", "repair")
        elif turn % 4 == 0:
            order = ("revision", "repair", "backfill")
        else:
            order = ("repair", "revision", "backfill")
        for kind in order:
            job = None
            if kind == "repair" and self.options.repair_enabled:
                job = self._next_gap(exchange, now, busy, kind)
            elif kind == "revision" and self.options.revision_enabled:
                job = self._next_revision(exchange, now, busy)
            elif kind == "backfill" and self.options.backfill_enabled:
                if exchange in self._probe_exchanges:
                    job = self._next_boundary_probe(exchange, now, busy)
                if job is None:
                    job = self._next_gap(exchange, now, busy, kind)
            if job:
                self._background_turn[exchange] = turn % 16
                return job
        return None

    def current_market(self, job):
        market = self.db.execute("SELECT * FROM markets WHERE id=?", (job.market_id,)).fetchone()
        if (market is None or market["exchange"] != job.exchange or market["native_id"] != job.native_id
                or market["symbol"] != job.symbol or market["ended_ms"] is not None
                or (market["listing_ms"] is not None and job.start_ms <
                    floor_to_candle_boundary(job.interval, market["listing_ms"]))):
            return None
        return market

    def record_success(self, job, now):
        """Called by HotStore inside its candle/coverage transaction."""
        key = job.series_key
        state = self.db.execute("SELECT * FROM candle_series WHERE market_id=? AND interval=?", key).fetchone()
        coverage = self._coverage(*key)
        start = state["planned_start_ms"]
        # An already-in-flight fetch may establish history preceding a new
        # opening hint. Preserve the original creation boundary immediately.
        if job.exchange == "mexc" and coverage[0][0] < start:
            listing = self.db.execute("SELECT listing_ms FROM markets WHERE id=?", (job.market_id,)).fetchone()[0]
            if listing is not None:
                start = min(start, floor_to_candle_boundary(job.interval, listing))
                self.db.execute("UPDATE candle_series SET planned_start_ms=? WHERE market_id=? AND interval=?",
                                (start, *key))
                # A contradicting candle invalidates the hint for all native
                # intervals; refresh their plans on the next scheduler tick.
                for interval in self.config.intervals:
                    self._synced.pop((job.exchange, interval), None)
        old = self.gaps(*key)
        new = reconcile_ranges(coverage, old, start, state["planned_end_ms"],
                               state["reachable_start_ms"], True)
        self._save_gaps(*key, old, new)
        self.db.execute(
            """UPDATE candle_series SET first_verified_ms=?,last_verified_end_ms=?,
               last_attempt_ms=?,last_success_ms=?,last_result='success',last_error=NULL,
               successful_jobs=successful_jobs+1 WHERE market_id=? AND interval=?""",
            (coverage[0][0], coverage[-1][1], now, now, *key))
        if (self.config.historical_boundary.applies(job.exchange, job.interval)
                and coverage[0][0] != state["first_verified_ms"]):
            self.boundaries.reconcile(key)
        if job.kind == "live":
            self.db.execute(
                """UPDATE candle_series SET live_next_attempt_ms=0,live_failures=0,
                   last_live_attempt_ms=?, last_live_attempt_end_ms=? WHERE market_id=? AND interval=?""",
                (now, job.end_ms, *key))
        elif job.kind == "revision":
            self.db.execute(
                """UPDATE candle_series SET revision_due_ms=?,revision_failures=0,last_background_ms=?
                   WHERE market_id=? AND interval=?""",
                (now + self.revision_cadence(job.interval)*1000, now, *key))
        else:
            self.db.execute("UPDATE candle_series SET last_background_ms=? WHERE market_id=? AND interval=?",
                            (now, *key))

    def _retry_delay(self, attempts, failure, *, live=False, interval=None, historical_empty=False):
        base = self.options.retry_base_seconds
        if not live:
            if failure in {"empty", "invalid_ohlc", "launch_empty"}:
                base = self.options.empty_retry_seconds
            elif failure == "terminal":
                base = self.options.terminal_retry_seconds
        ceiling = self.options.retry_max_seconds
        if historical_empty and failure in {"empty", "invalid_ohlc", "launch_empty"} and not live:
            ceiling = self.options.historical_empty_retry_max_seconds
            if failure == "launch_empty":
                return ceiling * 1000
        if live:
            ceiling = min(ceiling, max(base, INTERVAL_MS[interval] // 1000))
        delay = min(ceiling, base * 2 ** min(attempts - 1, 20))
        return int(max(1, min(ceiling, self.jitter(delay))) * 1000)

    def record_failure(self, job, now, failure, message, *, returned_opens=None, invalid_opens=()):
        key = job.series_key
        message = str(message)[:1000]
        with self.registry.transaction():
            state = self.db.execute("SELECT * FROM candle_series WHERE market_id=? AND interval=?", key).fetchone()
            if state is None:
                return
            market = self.current_market(job)
            if market is None:
                return
            self.db.execute(
                """UPDATE candle_series SET last_attempt_ms=?,last_result=?,last_error=?,failed_jobs=failed_jobs+1
                   WHERE market_id=? AND interval=?""", (now, failure, message, *key))
            if job.kind == "live":
                attempts = state["live_failures"] + 1
                if (job.exchange == "hyperliquid" and job.interval == "5m" and failure == "empty"
                        and state["last_result"] in ("empty", "partial") and attempts >= 2
                        and job.end_ms - job.start_ms == INTERVAL_MS["5m"]):
                    # A sparse series still gets a live request at every close.
                    # After the first quick retry, leave missed slots to repair.
                    next_close = job.end_ms + INTERVAL_MS["5m"] + self.config.settlement_delay_seconds * 1000
                    retry = max(now, min(next_close, now + self.options.retry_max_seconds * 1000))
                else:
                    retry = now + self._retry_delay(attempts, failure, live=True, interval=job.interval)
                self.db.execute(
                    """UPDATE candle_series SET live_failures=?,live_next_attempt_ms=?,
                       last_live_attempt_ms=?,last_live_attempt_end_ms=? WHERE market_id=? AND interval=?""",
                    (attempts, retry, now, job.end_ms, *key))
            elif job.kind == "revision":
                attempts = state["revision_failures"] + 1
                self.db.execute(
                    """UPDATE candle_series SET revision_failures=?,revision_due_ms=?,last_background_ms=?
                       WHERE market_id=? AND interval=?""",
                    (attempts, now + self._retry_delay(attempts, failure), now, *key))
                return  # failed recheck does not erase already verified values
            else:
                self.db.execute("UPDATE candle_series SET last_background_ms=? WHERE market_id=? AND interval=?",
                                (now, *key))
            old = self.gaps(*key)
            new = []
            historical = job.kind in {"backfill", "repair"}
            partial_spans = (response_spans(job.interval, job.start_ms, job.end_ms, returned_opens, invalid_opens)
                             if historical and returned_opens is not None
                             and (failure == "partial" or (failure == "invalid" and invalid_opens)) else None)
            for gap in old:
                a, b = max(gap.start_ms, job.start_ms), min(gap.end_ms, job.end_ms)
                if a >= b or gap.status != "pending":
                    new.append(gap)
                    continue
                if (job.kind == "backfill" and failure == "empty" and market["listing_ms"] is None
                        and gap.kind == "backfill"):
                    # An empty nearest-head probe is not proof of listing or
                    # permanent unreachability. Slow the entire unknown head
                    # instead of hammering all older windows.
                    a, b = gap.start_ms, gap.end_ms
                if gap.start_ms < a:
                    new.append(replace(gap, end_ms=a))
                attempts = gap.attempts + 1
                if partial_spans is not None:
                    # A partial response supplies scheduling hints only. Keep
                    # every candle pending until a complete subwindow is fetched.
                    for start, end, present in partial_spans:
                        start, end = max(a, start), min(b, end)
                        if start >= end:
                            continue
                        kind = "partial" if present is True else ("invalid_ohlc" if present else "empty")
                        delay = self._retry_delay(1 if present is True else attempts, kind,
                                                  historical_empty=end <= now - HISTORICAL_EMPTY_AGE_MS)
                        error = (message if present is True else
                                 "isolated invalid OHLC candle(s)" if present else
                                 "no candles returned for this subrange of a partial response")
                        new.append(replace(gap, start_ms=start, end_ms=end, attempts=attempts,
                                           next_attempt_ms=now + delay,
                                           batch_limit=count_candles(job.interval, start, end),
                                           failure_kind=kind,
                                           last_error=error))
                    if b < gap.end_ms:
                        new.append(replace(gap, start_ms=b))
                    continue
                limit = gap.batch_limit
                if failure == "partial":
                    limit = max(1, count_candles(job.interval, job.start_ms, job.end_ms) // 2)
                gap_failure = failure
                if (job.exchange == "bybit" and job.interval == "5m" and job.kind == "backfill"
                        and failure == "empty" and gap.failure_kind in {"empty", "launch_empty"}
                        and attempts >= 2 and market["listing_ms"] is not None
                        and state["first_verified_ms"] is not None
                        and b <= state["first_verified_ms"] <=
                            floor_to_candle_boundary(job.interval, market["listing_ms"]) + 2 * 3600000
                        and b <= now - HISTORICAL_EMPTY_AGE_MS):
                    # Independently confirmed leading launch gaps stay pending,
                    # with a longer retry interval but unchanged listing identity.
                    gap_failure = "launch_empty"
                if failure == "empty" and gap.failure_kind == "invalid_ohlc":
                    gap_failure = "invalid_ohlc"
                delay = self._retry_delay(attempts, gap_failure,
                                          historical_empty=historical and b <= now - HISTORICAL_EMPTY_AGE_MS)
                if (job.exchange == "hyperliquid" and job.interval == "5m" and job.kind == "repair"
                        and failure == gap.failure_kind == "empty" and b - a == INTERVAL_MS["5m"]
                        and a >= documented_history_floor(job.exchange, job.interval, now + 2 * HISTORICAL_EMPTY_AGE_MS)):
                    # Rechecking thousands of individual empty slots hourly
                    # crowds out new gaps. Keep normal retries near expiry.
                    delay = max(delay, min(HISTORICAL_EMPTY_AGE_MS,
                                           self.options.historical_empty_retry_max_seconds * 1000))
                # Only slow confirmed empty leading ranges. Never infer a
                # listing date or defer an internal repair or partial response.
                if (job.exchange in ("bybit", "mexc") and job.kind == gap.kind == "backfill"
                        and failure == "empty" and gap.failure_kind in ("empty", "launch_empty")
                        and attempts >= STALE_BACKFILL_ATTEMPTS and b <= now - STALE_BACKFILL_AGE_MS
                        and market["listing_ms"] is not None and state["first_verified_ms"] is not None
                        and b <= state["first_verified_ms"]):
                    delay = max(delay, self.options.stale_backfill_retry_seconds * 1000)
                new.append(replace(gap, start_ms=a, end_ms=b, attempts=attempts,
                                   next_attempt_ms=now + delay,
                                   batch_limit=limit, failure_kind=gap_failure, last_error=message))
                if b < gap.end_ms:
                    new.append(replace(gap, start_ms=b))
            self._save_gaps(*key, old, _merge_adjacent(new))
            self.boundaries.observe(job, now, failure)
