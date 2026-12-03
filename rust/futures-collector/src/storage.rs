//! Exact schema-v4 SQLite protocol. Only explicitly initialized replay roots
//! can acquire a Rust writer; the Python archive cannot be activated here.
use crate::{
    clock,
    config::Config,
    models::{Candle, Exchange, Interval, Job, Market, PriceRow, Span},
    validation,
};
use anyhow::{Context, Result, ensure};
use fs2::FileExt;
use rusqlite::{
    Connection, OpenFlags, OptionalExtension, Transaction, TransactionBehavior, params,
};
use serde::Serialize;
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, File, OpenOptions},
    io::Write,
    path::{Path, PathBuf},
    time::Duration,
};

pub const SCHEMA: &str = include_str!("schema.sql");
pub(crate) const MARKER: &str = ".rust-replay-v1";
pub(crate) const MARKER_BYTES: &[u8] = b"futures-collector isolated Rust replay v1\n";
pub(crate) fn ensure_replay_root(root: &Path) -> Result<()> {
    let marker = root.join(MARKER);
    ensure!(
        marker.is_file()
            && !fs::symlink_metadata(&marker)?.file_type().is_symlink()
            && fs::read(marker)? == MARKER_BYTES,
        "Rust writer requires its own replay marker"
    );
    ensure!(
        !root.join("metadata/migration_inventory.json").exists(),
        "refusing to write a Python migration root"
    );
    Ok(())
}
pub struct Store {
    pub root: PathBuf,
    pub(crate) db: Connection,
    _lock: File,
}
#[derive(Debug, Clone, Serialize)]
pub struct MarketRecord {
    pub id: i64,
    pub native_id: String,
    pub symbol: String,
    pub lifecycle: i64,
    pub listing_ms: Option<i64>,
    pub ended_ms: Option<i64>,
    pub first_seen_ms: i64,
    pub last_seen_ms: i64,
    pub missing_count: i64,
    pub snapshot_version: i64,
    pub status: String,
}
const MARKET_COLS: &str = "id,native_id,symbol,lifecycle,listing_ms,ended_ms,first_seen_ms,last_seen_ms,missing_count,snapshot_version,status";
fn record(r: &rusqlite::Row<'_>) -> rusqlite::Result<MarketRecord> {
    Ok(MarketRecord {
        id: r.get(0)?,
        native_id: r.get(1)?,
        symbol: r.get(2)?,
        lifecycle: r.get(3)?,
        listing_ms: r.get(4)?,
        ended_ms: r.get(5)?,
        first_seen_ms: r.get(6)?,
        last_seen_ms: r.get(7)?,
        missing_count: r.get(8)?,
        snapshot_version: r.get(9)?,
        status: r.get(10)?,
    })
}
pub fn open_readonly(root: &Path) -> Result<Connection> {
    let c = Connection::open_with_flags(
        root.join("metadata/state.sqlite"),
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )?;
    c.busy_timeout(Duration::from_secs(10))?;
    let version: i64 = c.pragma_query_value(None, "user_version", |r| r.get(0))?;
    ensure!(version == 4, "Rust inspector requires Python schema v4");
    Ok(c)
}
pub fn active_markets(db: &Connection, e: Exchange) -> Result<Vec<MarketRecord>> {
    let mut stmt = db.prepare(&format!(
        "SELECT {MARKET_COLS} FROM markets WHERE exchange=? AND ended_ms IS NULL ORDER BY symbol"
    ))?;
    Ok(stmt
        .query_map([e.as_str()], record)?
        .collect::<rusqlite::Result<_>>()?)
}
pub fn markets(db: &Connection, e: Exchange) -> Result<Vec<MarketRecord>> {
    let mut stmt = db.prepare(&format!(
        "SELECT {MARKET_COLS} FROM markets WHERE exchange=? ORDER BY id"
    ))?;
    Ok(stmt
        .query_map([e.as_str()], record)?
        .collect::<rusqlite::Result<_>>()?)
}
pub fn coverage(db: &Connection, market_id: i64, i: Interval) -> Result<Vec<Span>> {
    let mut stmt=db.prepare("SELECT start_ms,end_ms FROM verified_coverage WHERE market_id=? AND interval=? ORDER BY start_ms")?;
    Ok(stmt
        .query_map(params![market_id, i.as_str()], |r| {
            Ok(Span {
                start_ms: r.get(0)?,
                end_ms: r.get(1)?,
            })
        })?
        .collect::<rusqlite::Result<_>>()?)
}

#[derive(Debug, Serialize)]
pub struct Refresh {
    pub accepted: bool,
    pub version: i64,
    pub message: String,
}
#[derive(Debug, Clone)]
pub struct DiscoveryState {
    pub version: i64,
    pub last_success_ms: Option<i64>,
    pub last_attempt_ms: Option<i64>,
    pub next_attempt_ms: i64,
    pub last_error: Option<String>,
    pub pending_fingerprint: Option<String>,
}
pub fn discovery_state(db: &Connection, e: Exchange) -> Result<DiscoveryState> {
    Ok(db.query_row("SELECT version,last_success_ms,last_attempt_ms,next_attempt_ms,last_error,pending_fingerprint FROM discovery WHERE exchange=?",[e.as_str()],|r|Ok(DiscoveryState{version:r.get(0)?,last_success_ms:r.get(1)?,last_attempt_ms:r.get(2)?,next_attempt_ms:r.get(3)?,last_error:r.get(4)?,pending_fingerprint:r.get(5)?})).optional()?.unwrap_or(DiscoveryState{version:0,last_success_ms:None,last_attempt_ms:None,next_attempt_ms:0,last_error:None,pending_fingerprint:None}))
}
pub fn discovery_due(db: &Connection, e: Exchange, now: i64, config: &Config) -> Result<bool> {
    let state = discovery_state(db, e)?;
    let due = clock::latest_due(
        now,
        config.timezone()?,
        crate::config::parse_clock(&config.market_discovery.refresh_time)?,
    )?;
    Ok(now >= state.next_attempt_ms
        && (state.last_error.is_some() || state.last_success_ms.is_none_or(|last| last < due)))
}
fn end_market(
    tx: &Transaction<'_>,
    id: i64,
    version: i64,
    now: i64,
    seen: bool,
    missing: i64,
) -> Result<()> {
    tx.execute("UPDATE markets SET status='delisted',ended_ms=?,snapshot_version=?,last_seen_ms=CASE WHEN ? THEN ? ELSE last_seen_ms END,missing_count=? WHERE id=?",params![now,version,seen,now,missing,id])?;
    Ok(())
}
fn failure(
    tx: &Transaction<'_>,
    e: Exchange,
    now: i64,
    retry: i64,
    error: &str,
    fingerprint: Option<&str>,
) -> Result<()> {
    tx.execute(
        "INSERT OR IGNORE INTO discovery(exchange) VALUES (?)",
        [e.as_str()],
    )?;
    let message = error.chars().take(1000).collect::<String>();
    tx.execute("UPDATE discovery SET last_attempt_ms=?,next_attempt_ms=?,last_error=?,pending_fingerprint=? WHERE exchange=?",params![now,now+retry,message,fingerprint,e.as_str()])?;
    Ok(())
}

impl Store {
    pub fn open_replay(root: &Path, initialize: bool) -> Result<Self> {
        if initialize && !root.exists() {
            fs::create_dir_all(root)?;
        }
        let root = root.canonicalize().context("replay root does not exist")?;
        ensure!(root.is_dir(), "replay root is not a directory");
        let marker = root.join(MARKER);
        if initialize && !marker.exists() {
            ensure!(
                fs::read_dir(&root)?.next().is_none(),
                "refusing to initialize nonempty directory"
            );
            let mut f = OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&marker)?;
            f.write_all(MARKER_BYTES)?;
            f.sync_all()?;
        }
        ensure!(
            marker.is_file()
                && !fs::symlink_metadata(&marker)?.file_type().is_symlink()
                && fs::read(&marker)? == MARKER_BYTES,
            "Rust writer requires its own replay marker"
        );
        let metadata = root.join("metadata");
        if metadata.exists() {
            ensure!(
                !fs::symlink_metadata(&metadata)?.file_type().is_symlink()
                    && metadata.canonicalize()?.starts_with(&root),
                "unsafe metadata path"
            )
        } else {
            fs::create_dir(&metadata)?;
        }
        ensure!(
            !metadata.join("migration_inventory.json").exists(),
            "refusing to write a Python migration root"
        );
        let lock_path = metadata.join("state.writer.lock");
        let state_path = metadata.join("state.sqlite");
        for p in [&lock_path, &state_path] {
            if p.exists() {
                ensure!(
                    !fs::symlink_metadata(p)?.file_type().is_symlink()
                        && p.canonicalize()?.starts_with(&root),
                    "unsafe replay file path"
                );
            }
        }
        let lock = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(lock_path)?;
        FileExt::try_lock_exclusive(&lock).context("replay writer already running")?;
        let db = Connection::open(state_path)?;
        db.busy_timeout(Duration::from_secs(10))?;
        db.execute_batch(
            "PRAGMA foreign_keys=ON; PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL;",
        )?;
        let version: i64 = db.pragma_query_value(None, "user_version", |r| r.get(0))?;
        ensure!(version == 0 || version == 4, "unsupported replay schema");
        db.execute_batch(&format!(
            "BEGIN IMMEDIATE;\n{SCHEMA}\nPRAGMA user_version=4;\nCOMMIT;"
        ))?;
        ensure!(
            db.query_row("SELECT count(*) FROM migration_state", [], |r| r
                .get::<_, i64>(0))?
                == 0,
            "refusing to write migration catalog"
        );
        Ok(Self {
            root,
            db,
            _lock: lock,
        })
    }
    pub fn conn(&self) -> &Connection {
        &self.db
    }
    pub fn record_discovery_failure(
        &mut self,
        e: Exchange,
        now: i64,
        config: &Config,
        error: &str,
    ) -> Result<()> {
        let tx = self
            .db
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        failure(
            &tx,
            e,
            now,
            i64::from(config.market_discovery.retry_seconds) * 1000,
            error,
            None,
        )?;
        tx.commit()?;
        Ok(())
    }
    pub fn apply_snapshot(
        &mut self,
        e: Exchange,
        incoming: &[Market],
        now: i64,
        config: &Config,
    ) -> Result<Refresh> {
        validation::validate_markets(incoming)?;
        let tx = self
            .db
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        // Imported lifecycle aliases use the same schema and resolution rules.
        let mut resolved = Vec::new();
        let mut aliases = Vec::new();
        let mut replacements = BTreeSet::new();
        for m in incoming {
            let mut market = m.clone();
            let alias:Option<String>=tx.query_row("SELECT canonical_native_id FROM legacy_market_identity WHERE exchange=? AND provider_native_id=?",params![e.as_str(),m.native_id],|r|r.get(0)).optional()?;
            if let Some(id) = alias {
                market.native_id = id;
                resolved.push(market);
                continue;
            }
            let alias:Option<(String,Option<i64>,Option<i64>,bool,String)>=tx.query_row("SELECT canonical_native_id,declared_listing_ms,first_verified_end_ms,legacy_delisted,symbol FROM legacy_market_identity WHERE exchange=? AND symbol=? AND (provider_native_id IS NULL OR (exchange='bybit' AND provider_native_id=canonical_native_id))",params![e.as_str(),m.symbol],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?))).optional()?;
            if let Some((id, declared, end, delisted, symbol)) = alias {
                let mismatch = m.listing_ms.is_some_and(|l| {
                    declared.is_some_and(|d| l != d) || end.is_some_and(|d| l >= d)
                });
                let uncertain = delisted && (m.listing_ms.is_none() || declared != m.listing_ms);
                if mismatch || uncertain {
                    if m.native_id == id && !m.delisted {
                        replacements.insert(m.native_id.clone());
                        aliases.push((m.native_id.clone(), "new_lifecycle", symbol))
                    }
                } else if !(delisted && m.delisted) {
                    let reason = if declared.is_some() && declared == m.listing_ms {
                        "listing_match"
                    } else if m.listing_ms.is_some() {
                        "observed_history_consistent"
                    } else {
                        "symbol_match_listing_unknown"
                    };
                    aliases.push((m.native_id.clone(), reason, symbol));
                    market.native_id = id;
                }
            }
            resolved.push(market);
        }
        validation::validate_markets(&resolved)?;
        let state = discovery_state(&tx, e)?;
        ensure!(
            state.last_attempt_ms.is_none_or(|x| now > x),
            "stale discovery timestamp"
        );
        let mut entries = resolved
            .iter()
            .map(|m| (&m.native_id, &m.symbol, m.delisted))
            .collect::<Vec<_>>();
        entries.sort();
        let fingerprint = format!("{:x}", Sha256::digest(serde_json::to_vec(&entries)?));
        let current = active_markets(&tx, e)?;
        let active = resolved
            .iter()
            .filter(|m| !m.delisted)
            .map(|m| m.native_id.as_str())
            .collect::<BTreeSet<_>>();
        let old = current
            .iter()
            .map(|m| m.native_id.as_str())
            .collect::<BTreeSet<_>>();
        if !old.is_empty()
            && old.symmetric_difference(&active).count() * 100
                > old.len() * config.market_discovery.max_universe_change_percent as usize
            && (state.pending_fingerprint.as_deref() != Some(&fingerprint)
                || now < state.next_attempt_ms)
        {
            let msg = "suspicious universe change; independent confirmation required";
            failure(
                &tx,
                e,
                now,
                i64::from(config.market_discovery.retry_seconds) * 1000,
                msg,
                Some(&fingerprint),
            )?;
            tx.commit()?;
            return Ok(Refresh {
                accepted: false,
                version: state.version,
                message: msg.into(),
            });
        }
        let version = state.version + 1;
        let by_symbol = resolved
            .iter()
            .filter(|m| !m.delisted)
            .map(|m| (&m.symbol, &m.native_id))
            .collect::<BTreeMap<_, _>>();
        for m in &current {
            if by_symbol
                .get(&m.symbol)
                .is_some_and(|id| **id != m.native_id)
                || replacements.contains(&m.native_id)
            {
                end_market(&tx, m.id, version, now, false, 0)?
            }
        }
        for (provider, reason, symbol) in aliases {
            tx.execute("UPDATE legacy_market_identity SET provider_native_id=?,mapping_reason=? WHERE exchange=? AND symbol=?",params![provider,reason,e.as_str(),symbol])?;
        }
        for m in &resolved {
            let previous=tx.query_row(&format!("SELECT {MARKET_COLS} FROM markets WHERE exchange=? AND native_id=? ORDER BY lifecycle DESC LIMIT 1"),params![e.as_str(),m.native_id],record).optional()?;
            if m.delisted {
                if let Some(p) = previous.filter(|p| p.ended_ms.is_none()) {
                    end_market(&tx, p.id, version, now, true, 0)?
                }
                continue;
            }
            let same = previous
                .as_ref()
                .is_some_and(|p| p.listing_ms.is_some() && p.listing_ms == m.listing_ms);
            let reuse = previous.as_ref().is_some_and(|p| {
                (p.ended_ms.is_none() && (p.listing_ms.is_none() || m.listing_ms.is_none() || same))
                    || (p.ended_ms.is_some() && same)
            });
            if reuse {
                let p = previous.unwrap();
                tx.execute("UPDATE markets SET symbol=?,product=?,settlement=?,listing_ms=COALESCE(?,listing_ms),last_seen_ms=?,status='active',missing_count=0,snapshot_version=?,ended_ms=NULL WHERE id=?",params![m.symbol,m.product,m.settlement,m.listing_ms,now,version,p.id])?;
            } else {
                if let Some(p) = previous.as_ref().filter(|p| p.ended_ms.is_none()) {
                    end_market(&tx, p.id, version, now, false, 0)?
                }
                let lifecycle = previous.map_or(1, |p| p.lifecycle + 1);
                tx.execute("INSERT INTO markets(exchange,native_id,lifecycle,symbol,product,settlement,listing_ms,first_seen_ms,last_seen_ms,status,snapshot_version) VALUES (?,?,?,?,?,?,?,?,?,'active',?)",params![e.as_str(),m.native_id,lifecycle,m.symbol,m.product,m.settlement,m.listing_ms,now,now,version])?;
            }
        }
        let reported = resolved
            .iter()
            .map(|m| m.native_id.as_str())
            .collect::<BTreeSet<_>>();
        for m in active_markets(&tx, e)? {
            if reported.contains(m.native_id.as_str()) {
                continue;
            }
            let count = m.missing_count + 1;
            if count >= 2 {
                end_market(&tx, m.id, version, now, false, count)?
            } else {
                tx.execute("UPDATE markets SET status='suspect',missing_count=?,snapshot_version=? WHERE id=?",params![count,version,m.id])?;
            }
        }
        tx.execute(
            "INSERT OR IGNORE INTO discovery(exchange) VALUES (?)",
            [e.as_str()],
        )?;
        tx.execute("UPDATE discovery SET version=?,last_success_ms=?,last_attempt_ms=?,next_attempt_ms=0,last_error=NULL,pending_fingerprint=NULL WHERE exchange=?",params![version,now,now,e.as_str()])?;
        tx.execute(
            "INSERT INTO market_snapshots VALUES (?,?,?,?,?)",
            params![e.as_str(), version, now, active.len() as i64, fingerprint],
        )?;
        tx.commit()?;
        Ok(Refresh {
            accepted: true,
            version,
            message: String::new(),
        })
    }

    pub fn commit_window(
        &mut self,
        config: &Config,
        job: &Job,
        rows: &[Candle],
        now: i64,
    ) -> Result<i64> {
        let rows = validation::validate_window(
            rows,
            job.interval,
            job.span,
            now,
            config.delay_ms(),
            config.batch_limit(job.exchange, job.interval) as usize,
        )?;
        let tx = self
            .db
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let market = tx
            .query_row(
                "SELECT symbol,listing_ms,exchange,native_id FROM markets WHERE id=? AND ended_ms IS NULL",
                [job.market_id],
                |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, Option<i64>>(1)?,
                        r.get::<_, String>(2)?,
                        r.get::<_, String>(3)?,
                    ))
                },
            )
            .optional()?
            .context("market not found")?;
        ensure!(
            market.0 == job.symbol
                && market.2 == job.exchange.as_str()
                && market.3 == job.native_id,
            "market lifecycle identity changed"
        );
        if let Some(listing) = market.1 {
            ensure!(
                job.span.start_ms >= clock::floor(job.interval, listing)?,
                "candle before listing"
            )
        }
        let revision = tx.query_row(
            "UPDATE candle_revision SET revision=revision+1 WHERE singleton=1 RETURNING revision",
            [],
            |r| r.get::<_, i64>(0),
        )?;
        for row in rows {
            tx.execute("INSERT INTO hot_candles (market_id,interval,open_ms,close_ms,symbol,open,high,low,close,volume,revision) VALUES (?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT(market_id,interval,open_ms) DO UPDATE SET close_ms=excluded.close_ms,symbol=excluded.symbol,open=excluded.open,high=excluded.high,low=excluded.low,close=excluded.close,volume=excluded.volume,revision=excluded.revision WHERE hot_candles.symbol<>excluded.symbol OR hot_candles.close_ms<>excluded.close_ms OR hot_candles.open<>excluded.open OR hot_candles.high<>excluded.high OR hot_candles.low<>excluded.low OR hot_candles.close<>excluded.close OR hot_candles.volume<>excluded.volume",params![job.market_id,job.interval.as_str(),row.open_ms,clock::advance(job.interval,row.open_ms,1)?-1,job.symbol,row.open,row.high,row.low,row.close,row.volume,revision])?;
        }
        let mut merged = job.span;
        let touching = coverage(&tx, job.market_id, job.interval)?
            .into_iter()
            .filter(|s| s.start_ms <= job.span.end_ms && s.end_ms >= job.span.start_ms)
            .collect::<Vec<_>>();
        for s in touching {
            merged.start_ms = merged.start_ms.min(s.start_ms);
            merged.end_ms = merged.end_ms.max(s.end_ms);
            tx.execute(
                "DELETE FROM verified_coverage WHERE market_id=? AND interval=? AND start_ms=?",
                params![job.market_id, job.interval.as_str(), s.start_ms],
            )?;
        }
        tx.execute(
            "INSERT INTO verified_coverage VALUES (?,?,?,?)",
            params![
                job.market_id,
                job.interval.as_str(),
                merged.start_ms,
                merged.end_ms
            ],
        )?;
        crate::scheduler::record_success(&tx, config, job, now)?;
        tx.commit()?;
        Ok(revision)
    }
}

pub fn hot_rows(db: &Connection, e: Exchange, i: Interval, span: Span) -> Result<Vec<PriceRow>> {
    let mut stmt=db.prepare("SELECT h.symbol,h.open_ms*1000,h.open,h.high,h.low,h.close,h.volume,h.close_ms*1000,m.native_id,m.lifecycle,h.revision FROM hot_candles h JOIN markets m ON m.id=h.market_id WHERE m.exchange=? AND h.interval=? AND h.open_ms>=? AND h.open_ms<? ORDER BY h.symbol,m.native_id,m.lifecycle,h.open_ms")?;
    Ok(stmt
        .query_map(
            params![e.as_str(), i.as_str(), span.start_ms, span.end_ms],
            |r| {
                Ok(PriceRow {
                    symbol: r.get(0)?,
                    open_us: r.get(1)?,
                    open: r.get(2)?,
                    high: r.get(3)?,
                    low: r.get(4)?,
                    close: r.get(5)?,
                    volume: r.get(6)?,
                    close_us: r.get(7)?,
                    instrument_id: r.get(8)?,
                    lifecycle: r.get(9)?,
                    revision: r.get(10)?,
                })
            },
        )?
        .collect::<rusqlite::Result<_>>()?)
}
