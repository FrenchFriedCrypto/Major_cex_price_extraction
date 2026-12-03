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
