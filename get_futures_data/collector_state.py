"""SQLite authority for discovery and instrument lifecycle state.

All writes are owned by the scheduler thread. Network workers return results
without touching this connection. Existing DuckDB and CSV data are untouched.
"""

from contextlib import contextmanager
from dataclasses import dataclass, replace
from datetime import datetime, timedelta, timezone
import hashlib
import json
from pathlib import Path
import sqlite3

from collector_markets import Market, DiscoveryError
from futures_common import floor_to_candle_boundary


EARLY_REFRESH_COOLDOWN_MS = 3600000
HISTORY_PROBE_INTERVAL_MS = 86400000
HISTORY_PROBE_RETRY_MS = 3600000


SCHEMA = """
CREATE TABLE IF NOT EXISTS discovery (
    exchange TEXT PRIMARY KEY,
    version INTEGER NOT NULL DEFAULT 0,
    last_success_ms INTEGER,
    last_attempt_ms INTEGER,
    next_attempt_ms INTEGER NOT NULL DEFAULT 0,
    last_error TEXT,
    pending_fingerprint TEXT
);
CREATE TABLE IF NOT EXISTS market_snapshots (
    exchange TEXT NOT NULL,
    version INTEGER NOT NULL,
    observed_ms INTEGER NOT NULL,
    active_count INTEGER NOT NULL,
    fingerprint TEXT NOT NULL,
    PRIMARY KEY (exchange, version)
);
CREATE TABLE IF NOT EXISTS markets (
    id INTEGER PRIMARY KEY,
    exchange TEXT NOT NULL,
    native_id TEXT NOT NULL,
    lifecycle INTEGER NOT NULL,
    symbol TEXT NOT NULL,
    product TEXT NOT NULL,
    settlement TEXT NOT NULL,
    listing_ms INTEGER,
    first_seen_ms INTEGER NOT NULL,
    last_seen_ms INTEGER NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('active', 'suspect', 'delisted')),
    missing_count INTEGER NOT NULL DEFAULT 0,
    snapshot_version INTEGER NOT NULL,
    ended_ms INTEGER,
    UNIQUE (exchange, native_id, lifecycle)
);
CREATE UNIQUE INDEX IF NOT EXISTS markets_current_native_id
    ON markets (exchange, native_id) WHERE ended_ms IS NULL;
CREATE UNIQUE INDEX IF NOT EXISTS markets_current_symbol
    ON markets (exchange, symbol) WHERE ended_ms IS NULL;
-- Additive metadata: listing_ms still identifies the lifecycle.
CREATE TABLE IF NOT EXISTS market_opening_hints (
    market_id INTEGER PRIMARY KEY REFERENCES markets(id),
    opening_ms INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS history_availability (
    exchange TEXT NOT NULL,
    interval TEXT NOT NULL,
    floor_ms INTEGER,
    checked_ms INTEGER NOT NULL,
    next_probe_ms INTEGER NOT NULL,
    last_error TEXT,
    PRIMARY KEY(exchange,interval)
);
CREATE TABLE IF NOT EXISTS candle_revision (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    revision INTEGER NOT NULL
);
INSERT OR IGNORE INTO candle_revision VALUES (1, 0);
CREATE TABLE IF NOT EXISTS hot_candles (
    market_id INTEGER NOT NULL REFERENCES markets(id),
    interval TEXT NOT NULL,
    open_ms INTEGER NOT NULL,
    close_ms INTEGER NOT NULL,
    symbol TEXT NOT NULL,
    open REAL NOT NULL,
    high REAL NOT NULL,
    low REAL NOT NULL,
    close REAL NOT NULL,
    volume REAL NOT NULL,
    revision INTEGER NOT NULL,
    PRIMARY KEY (market_id, interval, open_ms)
);
CREATE TABLE IF NOT EXISTS verified_coverage (
    market_id INTEGER NOT NULL REFERENCES markets(id),
    interval TEXT NOT NULL,
    start_ms INTEGER NOT NULL,
    end_ms INTEGER NOT NULL CHECK (end_ms > start_ms),
    PRIMARY KEY (market_id, interval, start_ms)
);
CREATE INDEX IF NOT EXISTS hot_candles_revision ON hot_candles(revision);
CREATE INDEX IF NOT EXISTS hot_candles_partition ON hot_candles(interval, open_ms, revision);
CREATE INDEX IF NOT EXISTS hot_candles_open_time ON hot_candles(open_ms, revision);

CREATE TABLE IF NOT EXISTS candle_series (
    market_id INTEGER NOT NULL REFERENCES markets(id),
    interval TEXT NOT NULL,
    planned_start_ms INTEGER NOT NULL,
    planned_end_ms INTEGER NOT NULL,
    reachable_start_ms INTEGER,
    first_verified_ms INTEGER,
    last_verified_end_ms INTEGER,
    live_target_ms INTEGER,
    live_due_ms INTEGER,
    live_reserve_start_ms INTEGER,
    live_next_attempt_ms INTEGER NOT NULL DEFAULT 0,
    live_failures INTEGER NOT NULL DEFAULT 0,
    last_live_attempt_ms INTEGER,
    last_live_attempt_end_ms INTEGER,
    revision_due_ms INTEGER NOT NULL,
    revision_failures INTEGER NOT NULL DEFAULT 0,
    last_background_ms INTEGER NOT NULL DEFAULT 0,
    last_attempt_ms INTEGER,
    last_success_ms INTEGER,
    last_result TEXT,
    last_error TEXT,
    successful_jobs INTEGER NOT NULL DEFAULT 0,
    failed_jobs INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY(market_id, interval)
);
CREATE INDEX IF NOT EXISTS candle_series_live_due ON candle_series(interval, live_due_ms, live_next_attempt_ms);
CREATE INDEX IF NOT EXISTS candle_series_revision_due ON candle_series(revision_due_ms);
-- Additive scheduling evidence only. Old readers can still use the full gap queue.
CREATE TABLE IF NOT EXISTS historical_boundaries (
    market_id INTEGER NOT NULL,
    interval TEXT NOT NULL,
    boundary_ms INTEGER NOT NULL,
    policy TEXT NOT NULL,
    first_empty_ms INTEGER NOT NULL,
    last_empty_ms INTEGER NOT NULL,
    empty_count INTEGER NOT NULL,
    probe_index INTEGER NOT NULL DEFAULT 0,
    next_probe_ms INTEGER,
    suspended_ms INTEGER,
    last_error TEXT,
    PRIMARY KEY(market_id,interval),
    FOREIGN KEY(market_id,interval) REFERENCES candle_series(market_id,interval) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS historical_boundaries_due ON historical_boundaries(next_probe_ms);
CREATE TABLE IF NOT EXISTS candle_gaps (
    market_id INTEGER NOT NULL,
    interval TEXT NOT NULL,
    start_ms INTEGER NOT NULL,
    end_ms INTEGER NOT NULL CHECK(end_ms>start_ms),
    kind TEXT NOT NULL CHECK(kind IN ('repair','backfill')),
    status TEXT NOT NULL CHECK(status IN ('pending','unreachable','inactive')),
    attempts INTEGER NOT NULL DEFAULT 0,
    next_attempt_ms INTEGER NOT NULL DEFAULT 0,
    batch_limit INTEGER,
    failure_kind TEXT,
    last_error TEXT,
    PRIMARY KEY(market_id,interval,start_ms),
    FOREIGN KEY(market_id,interval) REFERENCES candle_series(market_id,interval)
);
CREATE INDEX IF NOT EXISTS candle_gaps_due ON candle_gaps(status,kind,next_attempt_ms,market_id,interval);
CREATE INDEX IF NOT EXISTS candle_gaps_interval ON candle_gaps(interval,start_ms,end_ms);
CREATE INDEX IF NOT EXISTS markets_symbol_lifecycle ON markets(exchange,symbol,id);
CREATE TABLE IF NOT EXISTS collector_runtime (
    singleton INTEGER PRIMARY KEY CHECK(singleton=1),
    heartbeat_ms INTEGER,
    started_ms INTEGER,
    stopped_ms INTEGER,
    inflight_json TEXT NOT NULL DEFAULT '{}',
    last_error TEXT,
    audit_completed_ms INTEGER,
    audit_snapshot_id TEXT,
    audit_cursor TEXT,
    audit_last_error TEXT,
    process_rss_bytes INTEGER
);
INSERT OR IGNORE INTO collector_runtime(singleton) VALUES (1);

CREATE TABLE IF NOT EXISTS archive_snapshots (
    snapshot_id TEXT PRIMARY KEY,
    created_ms INTEGER NOT NULL,
    high_water_revision INTEGER NOT NULL,
    manifest_json TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS archive_state (
    singleton INTEGER PRIMARY KEY CHECK(singleton = 1),
    current_snapshot_id TEXT REFERENCES archive_snapshots(snapshot_id),
    last_daily_due_ms INTEGER
);
INSERT OR IGNORE INTO archive_state(singleton) VALUES (1);
CREATE TABLE IF NOT EXISTS archive_partitions (
    exchange TEXT NOT NULL,
    interval TEXT NOT NULL,
    year INTEGER NOT NULL,
    month INTEGER NOT NULL CHECK(month BETWEEN 1 AND 12),
    generation TEXT NOT NULL,
    compacted INTEGER NOT NULL CHECK(compacted IN (0, 1)),
    metadata_json TEXT NOT NULL,
    PRIMARY KEY(exchange, interval, year, month)
);
CREATE TABLE IF NOT EXISTS archive_compactions (
    exchange TEXT NOT NULL,
    interval TEXT NOT NULL,
    year INTEGER NOT NULL,
    month INTEGER NOT NULL,
    generation TEXT NOT NULL,
    completed_ms INTEGER NOT NULL,
    coverage_status TEXT NOT NULL,
    PRIMARY KEY(exchange, interval, year, month, generation)
);
CREATE TABLE IF NOT EXISTS legacy_market_identity (
    exchange TEXT NOT NULL,
    symbol TEXT NOT NULL,
    canonical_native_id TEXT NOT NULL,
    provider_native_id TEXT,
    declared_listing_ms INTEGER,
    first_verified_end_ms INTEGER,
    legacy_delisted INTEGER NOT NULL DEFAULT 0,
    mapping_reason TEXT,
    PRIMARY KEY(exchange,symbol)
);
CREATE UNIQUE INDEX IF NOT EXISTS legacy_provider_identity ON legacy_market_identity(exchange,provider_native_id)
    WHERE provider_native_id IS NOT NULL;
CREATE TABLE IF NOT EXISTS legacy_market_observations (
    exchange TEXT NOT NULL,
    symbol TEXT NOT NULL,
    first_ms INTEGER NOT NULL,
    last_ms INTEGER NOT NULL,
    PRIMARY KEY(exchange,symbol)
);
CREATE TABLE IF NOT EXISTS migration_state (
    singleton INTEGER PRIMARY KEY CHECK(singleton=1),
    status TEXT NOT NULL CHECK(status IN ('staging','verified','activated')),
    inventory_json TEXT NOT NULL,
    complete_selection INTEGER NOT NULL,
    created_ms INTEGER NOT NULL,
    verified_ms INTEGER,
    baseline_snapshot_id TEXT
);
CREATE TABLE IF NOT EXISTS migration_datasets (
    exchange TEXT NOT NULL,
    interval TEXT NOT NULL,
    report_json TEXT NOT NULL,
    PRIMARY KEY(exchange,interval)
);
CREATE TABLE IF NOT EXISTS migration_partitions (
    exchange TEXT NOT NULL,
    interval TEXT NOT NULL,
    year INTEGER NOT NULL,
    month INTEGER NOT NULL,
    active_json TEXT NOT NULL,
    preservation_json TEXT NOT NULL,
    PRIMARY KEY(exchange,interval,year,month)
);
"""


def latest_refresh_due_ms(now_ms, timezone_info, refresh_time):
    """Most recent scheduled local refresh (UTC milliseconds)."""
    local_now = datetime.fromtimestamp(now_ms / 1000, tz=timezone_info)
    due = datetime.combine(local_now.date(), refresh_time, tzinfo=timezone_info)
    if due > local_now:
        due = datetime.combine(local_now.date() - timedelta(days=1), refresh_time,
                               tzinfo=timezone_info)
    return int(due.timestamp() * 1000)


def valid_opening_hints(db, exchange):
    """Use a nearby opening only when no verified interval contradicts it."""
    if exchange != "mexc" or not db.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='market_opening_hints'"
    ).fetchone():
        return {}
    hints = dict(db.execute(
        """SELECT h.market_id,h.opening_ms FROM market_opening_hints h
           JOIN markets m ON m.id=h.market_id WHERE m.exchange=?""", (exchange,)))
    if hints:
        for market_id, interval, first in db.execute(
            """SELECT h.market_id,c.interval,MIN(c.start_ms)
               FROM market_opening_hints h JOIN markets m ON m.id=h.market_id
               JOIN verified_coverage c ON c.market_id=h.market_id
               WHERE m.exchange=? GROUP BY h.market_id,c.interval""", (exchange,)):
            opening = hints.get(market_id)
            if opening is not None and first < floor_to_candle_boundary(interval, opening):
                del hints[market_id]
    return hints


def history_availability(db, exchange, interval, now):
    """Return empirical evidence only while a fresh observation is available."""
    if exchange != "mexc" or interval != "5m" or not db.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='history_availability'"
    ).fetchone():
        return None
    row = db.execute("SELECT * FROM history_availability WHERE exchange=? AND interval=?",
                     (exchange, interval)).fetchone()
    if row is None:
        return None
    evidence = dict(row)
    if not evidence["checked_ms"] <= now < evidence["next_probe_ms"]:
        evidence["floor_ms"] = None  # expired observations must fail open
    return evidence


@dataclass(frozen=True)
class RefreshResult:
    accepted: bool
    version: int
    message: str = ""


class Registry:
    def __init__(self, path: Path, *, read_only=False, allow_trim_recovery=False):
        path = Path(path).resolve()
        if read_only:
            self.db = sqlite3.connect(path.as_uri() + "?mode=ro", uri=True, isolation_level=None)
        else:
            path.parent.mkdir(parents=True, exist_ok=True)
            self.db = sqlite3.connect(path, isolation_level=None)
        self.db.row_factory = sqlite3.Row
        self.db.execute("PRAGMA busy_timeout = 10000")
        self.db.execute("PRAGMA foreign_keys = ON")
        try:
            version = self.db.execute("PRAGMA user_version").fetchone()[0]
            if version not in ({1, 2, 3, 4} if read_only else {0, 1, 2, 3, 4}):
                raise ValueError(f"unsupported collector state schema version {version}")
            if not read_only:
                if version >= 2 and not allow_trim_recovery:
                    current = self.db.execute("""SELECT manifest_json FROM archive_snapshots s
                        JOIN archive_state a ON a.current_snapshot_id=s.snapshot_id""").fetchone()
                    if current and json.loads(current[0]).get("manifest_version") != 1:
                        raise ValueError("Read-only HTF trim archive cannot be opened for collector writes")
                self.db.execute("PRAGMA journal_mode = WAL")
                self.db.execute("PRAGMA synchronous = FULL")
                self.db.executescript("BEGIN IMMEDIATE;\n" + SCHEMA +
                                      "\nPRAGMA user_version = 4;\nCOMMIT;")
                with self.transaction():
                    if "pc_backed" not in {r[1] for r in self.db.execute("PRAGMA table_info(candle_gaps)")}:
                        self.db.execute("ALTER TABLE candle_gaps ADD COLUMN pc_backed INTEGER NOT NULL DEFAULT 0")
        except BaseException:
            self.db.close()
            raise

    def __enter__(self):
        return self

    def __exit__(self, *exc_info):
        self.db.close()

    @contextmanager
    def transaction(self):
        if self.db.in_transaction:
            # A batch of validated hot-store windows can commit as one unit.
            self.db.execute("SAVEPOINT registry_window")
            try:
                yield
            except BaseException:
                self.db.execute("ROLLBACK TO registry_window")
                raise
            finally:
                self.db.execute("RELEASE registry_window")
            return
        self.db.execute("BEGIN IMMEDIATE")
        try:
            yield
            self.db.commit()
        except BaseException:
            self.db.rollback()
            raise

    def discovery_state(self, exchange):
        result = self.db.execute("SELECT * FROM discovery WHERE exchange = ?", (exchange,)).fetchone()
        return dict(result) if result else {
            "exchange": exchange, "version": 0, "last_success_ms": None,
            "last_attempt_ms": None, "next_attempt_ms": 0, "last_error": None,
            "pending_fingerprint": None,
        }

    def record_history_probe(self, now, floor, error=None):
        """Store only a temporary scheduling hint, never verified coverage."""
        if floor is not None and (type(floor) is not int or floor <= 0 or floor >= now
                                  or floor_to_candle_boundary("5m", floor) != floor):
            error = "invalid history availability boundary"
        if error is not None:
            floor = None
        delay = HISTORY_PROBE_INTERVAL_MS if error is None else HISTORY_PROBE_RETRY_MS
        self.db.execute(
            """INSERT INTO history_availability VALUES ('mexc','5m',?,?,?,?)
               ON CONFLICT(exchange,interval) DO UPDATE SET floor_ms=excluded.floor_ms,
               checked_ms=excluded.checked_ms,next_probe_ms=excluded.next_probe_ms,last_error=excluded.last_error""",
            (floor, now, now + delay, str(error)[:1000] if error is not None else None))

    def is_refresh_due(self, exchange, now_ms, config):
        state = self.discovery_state(exchange)
        if now_ms < state["next_attempt_ms"]:
            return False
        return (state["next_attempt_ms"] > 0 or state["last_success_ms"] is None or state["last_error"] is not None
                or state["last_success_ms"] < latest_refresh_due_ms(
                    now_ms, config.timezone, config.refresh_time))

    def request_early_refresh(self, exchange, now_ms):
        """Persist an extra refresh request without bypassing retry cooldowns."""
        state = self.discovery_state(exchange)
        if (state["next_attempt_ms"] or state["last_attempt_ms"] is None
                or now_ms - state["last_attempt_ms"] < EARLY_REFRESH_COOLDOWN_MS):
            return False
        self.db.execute("UPDATE discovery SET next_attempt_ms=? WHERE exchange=?",
                        (now_ms, exchange))
        return True

    def active_markets(self, exchange):
        """Suspect (once-missing) instruments remain eligible for collection."""
        return [dict(row) for row in self.db.execute(
            "SELECT * FROM markets WHERE exchange = ? AND ended_ms IS NULL ORDER BY symbol",
            (exchange,),
        )]

    def _ensure_discovery_row(self, exchange):
        self.db.execute("INSERT OR IGNORE INTO discovery(exchange) VALUES (?)", (exchange,))

    def _record_failure(self, exchange, now_ms, retry_ms, error, fingerprint=None):
        self._ensure_discovery_row(exchange)
        self.db.execute(
            """UPDATE discovery SET last_attempt_ms=?, next_attempt_ms=?, last_error=?,
               pending_fingerprint=? WHERE exchange=?""",
            (now_ms, now_ms + retry_ms, str(error)[:1000], fingerprint, exchange),
        )

    def record_failure(self, exchange, now_ms, retry_ms, error):
        with self.transaction():
            self._record_failure(exchange, now_ms, retry_ms, error)

    def _end_market(self, market_id, version, now_ms, *, seen=False, missing_count=0):
        self.db.execute(
            """UPDATE markets SET status='delisted', ended_ms=?, snapshot_version=?,
               last_seen_ms=CASE WHEN ? THEN ? ELSE last_seen_ms END, missing_count=?
               WHERE id=?""",
            (now_ms, version, seen, now_ms, missing_count, market_id),
        )

    def _activate(self, exchange, market, previous, version, now_ms):
        # A changed known listing date denotes a different lifecycle. If a
        # delisted instrument reappears with its original listing date, restore
        # its old ID so collection coverage/checkpoints are not reset.
        same_listing = (
            previous is not None and market.listing_ms is not None
            and previous["listing_ms"] == market.listing_ms
        )
        if previous is not None and (
            (previous["ended_ms"] is None and (
                previous["listing_ms"] is None or market.listing_ms is None or same_listing
            )) or (previous["ended_ms"] is not None and same_listing)
        ):
            self.db.execute(
                """UPDATE markets SET symbol=?, product=?, settlement=?,
                   listing_ms=COALESCE(?, listing_ms), last_seen_ms=?, status='active',
                   missing_count=0, snapshot_version=?, ended_ms=NULL WHERE id=?""",
                (market.symbol, market.product, market.settlement, market.listing_ms,
                 now_ms, version, previous["id"]),
            )
            self._record_opening_hint(exchange, market, previous["id"], now_ms)
            return
        if previous is not None and previous["ended_ms"] is None:
            self._end_market(previous["id"], version, now_ms)
        lifecycle = 1 if previous is None else previous["lifecycle"] + 1
        cursor = self.db.execute(
            """INSERT INTO markets(exchange,native_id,lifecycle,symbol,product,settlement,
               listing_ms,first_seen_ms,last_seen_ms,status,snapshot_version)
               VALUES (?,?,?,?,?,?,?,?,?,'active',?)""",
            (exchange, market.native_id, lifecycle, market.symbol, market.product,
             market.settlement, market.listing_ms, now_ms, now_ms, version),
        )
        self._record_opening_hint(exchange, market, cursor.lastrowid, now_ms)

    def _record_opening_hint(self, exchange, market, market_id, now_ms):
        if (exchange != "mexc" or market.listing_ms is None or market.opening_ms is None
                or not 0 < market.opening_ms - market.listing_ms <= 86400000
                or market.opening_ms > now_ms):
            return
        # A later correction must not silently exclude additional history.
        self.db.execute(
            """INSERT INTO market_opening_hints VALUES (?,?)
               ON CONFLICT(market_id) DO UPDATE SET opening_ms=MIN(opening_ms,excluded.opening_ms)""",
            (market_id, market.opening_ms))

    def _resolve_legacy_identities(self, exchange, incoming):
        """Keep imported archive keys stable when actual provider IDs first appear.

        An absent or contradicting listing boundary is never used to merge an
        explicitly delisted legacy lifecycle into a new listing.
        """
        aliases, replacements, resolved = [], set(), []
        for market in incoming:
            alias = self.db.execute(
                "SELECT * FROM legacy_market_identity WHERE exchange=? AND provider_native_id=?",
                (exchange, market.native_id),
            ).fetchone()
            if alias is not None:
                resolved.append(replace(market, native_id=alias["canonical_native_id"]))
                continue
            alias = self.db.execute(
                """SELECT * FROM legacy_market_identity WHERE exchange=? AND symbol=?
                   AND (provider_native_id IS NULL OR
                        (exchange='bybit' AND provider_native_id=canonical_native_id))""",
                (exchange, market.symbol),
            ).fetchone()
            if alias is None:
                resolved.append(market)
                continue
            declared, observed_end = alias["declared_listing_ms"], alias["first_verified_end_ms"]
            mismatch = (market.listing_ms is not None and (
                (declared is not None and declared != market.listing_ms)
                or (observed_end is not None and market.listing_ms >= observed_end)))
            uncertain_delisted = alias["legacy_delisted"] and (
                market.listing_ms is None or declared != market.listing_ms)
            if mismatch or uncertain_delisted:
                # Same provider symbol/ID can be reused. End a provisional
                # active legacy record before activating a different listing.
                if market.native_id == alias["canonical_native_id"] and not market.delisted:
                    replacements.add(market.native_id)
                    aliases.append((market.native_id, "new_lifecycle", exchange, alias["symbol"]))
                resolved.append(market)
                continue
            if alias["legacy_delisted"] and market.delisted:
                resolved.append(market)
                continue
            reason = ("listing_match" if declared is not None and declared == market.listing_ms else
                      "observed_history_consistent" if market.listing_ms is not None else
                      "symbol_match_listing_unknown")
            aliases.append((market.native_id, reason, exchange, alias["symbol"]))
            resolved.append(replace(market, native_id=alias["canonical_native_id"]))
        return tuple(resolved), aliases, replacements

    def apply_snapshot(self, exchange, markets, now_ms, *, retry_ms, change_percent):
        """Publish a fully validated discovery result or leave the old registry intact."""
        markets = tuple(markets)
        if any(not isinstance(m, Market) or not m.symbol or not m.native_id for m in markets):
            raise DiscoveryError("invalid market record")
        active = {m.native_id: m for m in markets if not m.delisted}
        if (not active or len({m.native_id for m in markets}) != len(markets)
                or len({m.symbol for m in markets}) != len(markets)):
            raise DiscoveryError("empty or duplicate market snapshot")
        with self.transaction():
            markets, aliases, legacy_replacements = self._resolve_legacy_identities(exchange, markets)
            if len({m.native_id for m in markets}) != len(markets):
                raise DiscoveryError("ambiguous legacy/provider identity mapping")
            active = {m.native_id: m for m in markets if not m.delisted}
            fingerprint = hashlib.sha256(
                json.dumps(sorted((m.native_id, m.symbol, m.delisted) for m in markets),
                           separators=(",", ":")).encode("utf-8")
            ).hexdigest()
            state = self.discovery_state(exchange)
            if state["last_attempt_ms"] is not None and now_ms <= state["last_attempt_ms"]:
                raise DiscoveryError("stale/replayed discovery timestamp")
            current = {m["native_id"]: m for m in self.active_markets(exchange)}
            # Detect size changes AND wholesale replacement of a similar-size universe.
            change = len(set(current).symmetric_difference(active))
            if current and change * 100 > len(current) * change_percent:
                if state["pending_fingerprint"] != fingerprint or now_ms < state["next_attempt_ms"]:
                    message = "suspicious universe change; independent confirmation required"
                    self._record_failure(exchange, now_ms, retry_ms, message, fingerprint)
                    return RefreshResult(False, state["version"], message)

            version = state["version"] + 1
            # If a symbol now has a different native identifier, stop the old
            # lifecycle so two live jobs cannot fetch the same symbol.
            by_symbol = {m.symbol: m.native_id for m in active.values()}
            for native_id, old in current.items():
                if old["symbol"] in by_symbol and by_symbol[old["symbol"]] != native_id:
                    self._end_market(old["id"], version, now_ms)
                elif native_id in legacy_replacements:
                    self._end_market(old["id"], version, now_ms)
            self.db.executemany(
                "UPDATE legacy_market_identity SET provider_native_id=?,mapping_reason=? WHERE exchange=? AND symbol=?",
                aliases)

            for market in markets:
                previous = self.db.execute(
                    "SELECT * FROM markets WHERE exchange=? AND native_id=? ORDER BY lifecycle DESC LIMIT 1",
                    (exchange, market.native_id),
                ).fetchone()
                if market.delisted:
                    if previous is not None and previous["ended_ms"] is None:
                        self._end_market(previous["id"], version, now_ms, seen=True)
                else:
                    self._activate(exchange, market, previous, version, now_ms)

            reported = {m.native_id for m in markets}
            needs_confirmation = False
            for old in self.active_markets(exchange):
                if old["native_id"] in reported:
                    continue
                count = old["missing_count"] + 1
                if count >= 2:
                    self._end_market(old["id"], version, now_ms, missing_count=count)
                else:
                    needs_confirmation = True
                    self.db.execute(
                        "UPDATE markets SET status='suspect', missing_count=?, snapshot_version=? WHERE id=?",
                        (count, version, old["id"]),
                    )
            self._ensure_discovery_row(exchange)
            self.db.execute(
                """UPDATE discovery SET version=?, last_success_ms=?, last_attempt_ms=?,
                     next_attempt_ms=?, last_error=NULL, pending_fingerprint=NULL WHERE exchange=?""",
                (version, now_ms, now_ms, now_ms + retry_ms if needs_confirmation else 0, exchange),
            )
            self.db.execute("INSERT INTO market_snapshots VALUES (?,?,?,?,?)",
                            (exchange, version, now_ms, len(active), fingerprint))
            return RefreshResult(True, version)

    def status(self, exchanges):
        result = {}
        for exchange in exchanges:
            state = self.discovery_state(exchange)
            state.pop("pending_fingerprint")
            counts = self.db.execute("SELECT status, COUNT(*) AS n FROM markets WHERE exchange=? GROUP BY status",
                                     (exchange,))
            state["markets"] = {row["status"]: row["n"] for row in counts}
            result[exchange] = state
        return result
