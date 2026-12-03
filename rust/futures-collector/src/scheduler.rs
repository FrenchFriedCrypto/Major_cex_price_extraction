//! Range-derived durable scheduler. The replay CLI exercises planning and
//! transactional results; live background execution stays disabled until parity.
use crate::{
    clock,
    config::Config,
    models::{Exchange, Interval, Job, JobKind, Span},
    storage::{self, Store},
};
use anyhow::{Result, ensure};
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Gap {
    pub start_ms: i64,
    pub end_ms: i64,
    pub kind: String,
    pub status: String,
    pub attempts: i64,
    pub next_attempt_ms: i64,
    pub batch_limit: Option<i64>,
    pub failure_kind: Option<String>,
    pub last_error: Option<String>,
}
impl Gap {
    fn new(a: i64, b: i64) -> Self {
        Self {
            start_ms: a,
            end_ms: b,
            kind: "backfill".into(),
            status: "pending".into(),
            attempts: 0,
            next_attempt_ms: 0,
            batch_limit: None,
            failure_kind: None,
            last_error: None,
        }
    }
    fn slice(&self, a: i64, b: i64) -> Self {
        Self {
            start_ms: a,
            end_ms: b,
            ..self.clone()
        }
    }
}
pub fn missing_spans(coverage: &[Span], start: i64, end: i64) -> Vec<Span> {
    let mut cursor = start;
    let mut result = vec![];
    for s in coverage {
        if s.end_ms <= cursor {
            continue;
        }
        if s.start_ms >= end {
            break;
        }
        if cursor < s.start_ms {
            result.push(Span {
                start_ms: cursor,
                end_ms: s.start_ms,
            })
        }
        cursor = cursor.max(s.end_ms);
    }
    if cursor < end {
        result.push(Span {
            start_ms: cursor,
            end_ms: end,
        })
    }
    result
}
fn merge(gaps: Vec<Gap>) -> Vec<Gap> {
    let mut out: Vec<Gap> = vec![];
    for g in gaps {
        if g.end_ms <= g.start_ms {
            continue;
        }
        if let Some(last) = out.last_mut() {
            if last.end_ms == g.start_ms && last.slice(g.start_ms, g.end_ms) == g {
                last.end_ms = g.end_ms;
                continue;
            }
        }
        out.push(g)
    }
    out
}
pub fn reconcile(
    coverage: &[Span],
    prior: &[Gap],
    start: i64,
    end: i64,
    reachable: Option<i64>,
    active: bool,
) -> Vec<Gap> {
    let mut result = vec![];
    let mut index = 0;
    let first = coverage.first().map(|s| s.start_ms);
    for span in missing_spans(coverage, start, end) {
        let mut cursor = span.start_ms;
        while cursor < span.end_ms {
            while index < prior.len() && prior[index].end_ms <= cursor {
                index += 1
            }
            let mut g = match prior.get(index) {
                Some(p) if p.start_ms < span.end_ms => {
                    if p.start_ms > cursor {
                        Gap::new(cursor, p.start_ms)
                    } else {
                        p.slice(cursor, p.end_ms.min(span.end_ms))
                    }
                }
                _ => Gap::new(cursor, span.end_ms),
            };
            g.kind = if first.is_none_or(|x| g.end_ms <= x) {
                "backfill"
            } else {
                "repair"
            }
            .into();
            let until = g.end_ms;
            if let Some(floor) = reachable.filter(|x| g.start_ms < *x) {
                let boundary = g.end_ms.min(floor);
                let mut missing = g.slice(g.start_ms, boundary);
                missing.status = "unreachable".into();
                missing.failure_kind = Some("documented_retention".into());
                missing.last_error = Some("outside documented recent-candle reach".into());
                result.push(missing);
                if boundary < g.end_ms {
                    g.start_ms = boundary;
                    g.status = if active { "pending" } else { "inactive" }.into();
                    result.push(g)
                }
            } else {
                if g.status != "unreachable" {
                    g.status = if active { "pending" } else { "inactive" }.into()
                }
                result.push(g)
            }
            cursor = until;
        }
    }
    merge(result)
}
pub fn gaps(db: &Connection, id: i64, i: Interval) -> Result<Vec<Gap>> {
    let mut stmt=db.prepare("SELECT start_ms,end_ms,kind,status,attempts,next_attempt_ms,batch_limit,failure_kind,last_error FROM candle_gaps WHERE market_id=? AND interval=? ORDER BY start_ms")?;
    Ok(stmt
        .query_map(params![id, i.as_str()], |r| {
            Ok(Gap {
                start_ms: r.get(0)?,
                end_ms: r.get(1)?,
                kind: r.get(2)?,
                status: r.get(3)?,
                attempts: r.get(4)?,
                next_attempt_ms: r.get(5)?,
                batch_limit: r.get(6)?,
                failure_kind: r.get(7)?,
                last_error: r.get(8)?,
            })
        })?
        .collect::<rusqlite::Result<_>>()?)
}
fn save(db: &Connection, id: i64, i: Interval, old: &[Gap], new: &[Gap]) -> Result<()> {
    if old == new {
        return Ok(());
    }
    db.execute(
        "DELETE FROM candle_gaps WHERE market_id=? AND interval=?",
        params![id, i.as_str()],
    )?;
    for g in new {
        db.execute("INSERT INTO candle_gaps (market_id,interval,start_ms,end_ms,kind,status,attempts,next_attempt_ms,batch_limit,failure_kind,last_error) VALUES (?,?,?,?,?,?,?,?,?,?,?)",params![id,i.as_str(),g.start_ms,g.end_ms,g.kind,g.status,g.attempts,g.next_attempt_ms,g.batch_limit,g.failure_kind,g.last_error])?;
    }
    Ok(())
}
pub fn documented_floor(e: Exchange, i: Interval, now: i64) -> Result<Option<i64>> {
    if e == Exchange::Hyperliquid {
        Ok(Some(clock::ceil(i, 0)?.max(clock::advance(
            i,
            clock::floor(i, now)?,
            -4999,
        )?)))
    } else {
        Ok(None)
    }
}
fn offset(key: &str, seconds: u32) -> i64 {
    if seconds == 0 {
        0
    } else {
        let hash = Sha256::digest(key);
        (u64::from_be_bytes(hash[..8].try_into().unwrap()) % u64::from(seconds)) as i64
    }
}
fn cadence(config: &Config, i: Interval) -> i64 {
    i64::from(config.scheduling.revision_cadence_seconds).max(i.millis() / 1000)
}
pub fn sync(store: &mut Store, config: &Config, now: i64) -> Result<()> {
    let tx = store
        .db
        .transaction_with_behavior(TransactionBehavior::Immediate)?;
    for &e in &config.collector.exchanges {
        for &i in &config.collector.intervals {
            let target = config.live_target(i, now)?;
            let reachable = documented_floor(e, i, now)?;
            for m in storage::markets(&tx, e)? {
                let prior: bool = tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM markets WHERE exchange=? AND symbol=? AND id<?)",
                    params![e.as_str(), m.symbol, m.id],
                    |r| r.get(0),
                )?;
                let start = if let Some(l) = m.listing_ms {
                    clock::floor(i, l)?
                } else if m.lifecycle > 1 || prior {
                    clock::ceil(i, m.first_seen_ms)?
                } else {
                    clock::ceil(i, config.history_start_ms()?)?
                };
                let end = if let Some(ended) = m.ended_ms {
                    clock::settled(i, now, config.delay_ms())?
                        .min(clock::settled(i, ended, config.delay_ms())?)
                } else {
                    target
                }
                .max(start);
                let coverage = storage::coverage(&tx, m.id, i)?;
                let first = coverage.first().map(|s| s.start_ms);
                let latest = coverage.last().map(|s| s.end_ms);
                let live = (m.ended_ms.is_none() && end > start).then_some(end);
                let stagger = if i == Interval::H4 {
                    offset(
                        &format!("('{}', '{}', {})", e, m.native_id, m.lifecycle),
                        config.scheduling.four_hour_stagger_seconds,
                    )
                } else {
                    0
                };
                let due = live.map(|t| t + config.delay_ms() + stagger * 1000);
                let reserve = live
                    .map(|t| {
                        clock::advance(
                            i,
                            t,
                            -i64::from(config.live_batch_candles(e, i)),
                        )
                        .map(|v| start.max(v).max(reachable.unwrap_or(0)))
                    })
                    .transpose()?;
                let revision_due = now
                    + (1 + offset(&format!("({}, '{}')", m.id, i), cadence(config, i) as u32))
                        * 1000;
                tx.execute("INSERT INTO candle_series(market_id,interval,planned_start_ms,planned_end_ms,reachable_start_ms,first_verified_ms,last_verified_end_ms,live_target_ms,live_due_ms,live_reserve_start_ms,revision_due_ms) VALUES (?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT(market_id,interval) DO UPDATE SET planned_start_ms=excluded.planned_start_ms,planned_end_ms=excluded.planned_end_ms,reachable_start_ms=excluded.reachable_start_ms,first_verified_ms=excluded.first_verified_ms,last_verified_end_ms=excluded.last_verified_end_ms,live_target_ms=excluded.live_target_ms,live_due_ms=excluded.live_due_ms,live_reserve_start_ms=excluded.live_reserve_start_ms,live_next_attempt_ms=CASE WHEN candle_series.live_target_ms IS NULL AND excluded.live_target_ms IS NOT NULL THEN 0 ELSE candle_series.live_next_attempt_ms END,live_failures=CASE WHEN candle_series.live_target_ms IS NULL AND excluded.live_target_ms IS NOT NULL THEN 0 ELSE candle_series.live_failures END",params![m.id,i.as_str(),start,end,reachable,first,latest,live,due,reserve,revision_due])?;
                let old = gaps(&tx, m.id, i)?;
                let new = reconcile(&coverage, &old, start, end, reachable, m.ended_ms.is_none());
                save(&tx, m.id, i, &old, &new)?;
            }
        }
    }
    tx.commit()?;
    Ok(())
}

#[derive(Debug)]
struct Series {
    id: i64,
    interval: Interval,
    native: String,
    symbol: String,
    start: i64,
    end: i64,
    reachable: Option<i64>,
    last: Option<i64>,
    target: Option<i64>,
    due: Option<i64>,
    reserve: Option<i64>,
    retry: i64,
    failures: i64,
    revision_due: i64,
    last_background: i64,
    last_attempt: Option<i64>,
}
fn series(db: &Connection, e: Exchange) -> Result<Vec<Series>> {
    let mut st=db.prepare("SELECT s.market_id,s.interval,m.native_id,m.symbol,s.planned_start_ms,s.planned_end_ms,s.reachable_start_ms,s.last_verified_end_ms,s.live_target_ms,s.live_due_ms,s.live_reserve_start_ms,s.live_next_attempt_ms,s.live_failures,s.revision_due_ms,s.last_background_ms,s.last_attempt_ms FROM candle_series s JOIN markets m ON m.id=s.market_id WHERE m.exchange=? AND m.ended_ms IS NULL AND NOT EXISTS(SELECT 1 FROM legacy_market_identity l WHERE l.exchange=m.exchange AND l.canonical_native_id=m.native_id AND l.provider_native_id IS NULL)")?;
    let mut rows = st.query([e.as_str()])?;
    let mut out = vec![];
    while let Some(r) = rows.next()? {
        out.push(Series {
            id: r.get(0)?,
            interval: r.get::<_, String>(1)?.parse()?,
            native: r.get(2)?,
            symbol: r.get(3)?,
            start: r.get(4)?,
            end: r.get(5)?,
            reachable: r.get(6)?,
            last: r.get(7)?,
            target: r.get(8)?,
            due: r.get(9)?,
            reserve: r.get(10)?,
            retry: r.get(11)?,
            failures: r.get(12)?,
            revision_due: r.get(13)?,
            last_background: r.get(14)?,
            last_attempt: r.get(15)?,
        })
    }
    Ok(out)
}
fn make(s: &Series, e: Exchange, kind: JobKind, start: i64, end: i64) -> Option<Job> {
    (start < end).then(|| Job {
        exchange: e,
        market_id: s.id,
        native_id: s.native.clone(),
        symbol: s.symbol.clone(),
        interval: s.interval,
        span: Span {
            start_ms: start,
            end_ms: end,
        },
        kind,
    })
}
pub fn next_job(
    db: &Connection,
    config: &Config,
    e: Exchange,
    now: i64,
    busy: &BTreeSet<(i64, Interval)>,
    five_minute_streak: u32,
) -> Result<Option<Job>> {
    let rows = series(db, e)?
        .into_iter()
        .filter(|s| {
            config.collector.intervals.contains(&s.interval) && !busy.contains(&(s.id, s.interval))
        })
        .collect::<Vec<_>>();
    let pending = |s: &Series| {
        s.target.is_some_and(|t| s.last.unwrap_or(-1) < t)
            && s.due.is_some_and(|d| now >= d)
            && now >= s.retry
    };
    let mut live = rows.iter().filter(|s| pending(s)).collect::<Vec<_>>();
    live.sort_by_key(|s| {
        (
            if s.interval == Interval::M5 {
                0
            } else if s.interval == Interval::H4 {
                1
            } else {
                2
            },
            s.last.unwrap_or(-1),
            s.due,
            s.last_attempt.unwrap_or(0),
            s.id,
        )
    });
    let selected = if five_minute_streak >= config.scheduling.five_minute_priority_burst {
        live.iter()
            .copied()
            .find(|s| {
                s.interval == Interval::H4
                    && s.due.unwrap()
                        <= now - i64::from(config.scheduling.four_hour_overdue_seconds) * 1000
            })
            .or_else(|| live.first().copied())
    } else {
        live.first().copied()
    };
    if let Some(s) = selected {
        let end = s.target.unwrap();
        let mut start = s.reserve.unwrap();
        if s.failures > 0 {
            // On failure drop the overlap, not the newly closed live group.
            start = start.max(clock::advance(
                s.interval,
                end,
                -i64::from(config.live_group_candles(s.interval)),
            )?)
        }
        if let Some(j) = make(s, e, JobKind::Live, start, end) {
            return Ok(Some(j));
        }
    }
    for kind in [JobKind::Repair, JobKind::Revision, JobKind::Backfill] {
        let enabled = match kind {
            JobKind::Repair => config.scheduling.repair_enabled,
            JobKind::Revision => config.scheduling.revision_enabled,
            JobKind::Backfill => config.scheduling.backfill_enabled,
            _ => false,
        };
        if !enabled {
            continue;
        }
        if kind == JobKind::Revision {
            let mut due = rows
                .iter()
                .filter(|s| {
                    s.revision_due <= now
                        && s.last.is_some()
                        && s.target.is_some_and(|t| s.last.unwrap() >= t)
                })
                .collect::<Vec<_>>();
            due.sort_by_key(|s| (s.revision_due, s.last_background, s.id));
            for s in due {
                if let Some(last) = storage::coverage(db, s.id, s.interval)?.last() {
                    let hours = match s.interval {
                        Interval::M5 => config.storage.hot_5m_hours,
                        Interval::H4 => config.storage.hot_4h_hours,
                        _ => config.storage.hot_other_hours,
                    };
                    let start = last
                        .start_ms
                        .max(s.start)
                        .max(s.reachable.unwrap_or(0))
                        .max(clock::ceil(s.interval, now - i64::from(hours) * 3600000)?)
                        .max(clock::advance(
                            s.interval,
                            last.end_ms,
                            -i64::from(
                                config
                                    .scheduling
                                    .revision_candles
                                    .min(config.batch_limit(e, s.interval)),
                            ),
                        )?);
                    if let Some(j) = make(s, e, kind, start, last.end_ms) {
                        return Ok(Some(j));
                    }
                }
            }
            continue;
        }
        let name = if kind == JobKind::Repair {
            "repair"
        } else {
            "backfill"
        };
        let mut candidates = vec![];
        for s in &rows {
            for g in gaps(db, s.id, s.interval)? {
                if g.kind != name || g.status != "pending" || g.next_attempt_ms > now {
                    continue;
                }
                if s.target.is_some_and(|t| s.last.unwrap_or(-1) < t)
                    && s.reserve.is_some_and(|r| g.start_ms >= r)
                {
                    continue;
                }
                candidates.push((s, g));
            }
        }
        candidates.sort_by_key(|(s, g)| {
            (
                if e == Exchange::Hyperliquid && kind == JobKind::Repair {
                    g.start_ms
                } else {
                    0
                },
                s.last_background,
                g.next_attempt_ms,
                -g.end_ms,
                s.id,
            )
        });
        for (s, g) in candidates {
            let mut start = g.start_ms;
            let mut end = g.end_ms.min(s.end);
            if s.target.is_some_and(|t| s.last.unwrap_or(-1) < t) {
                end = end.min(s.reserve.unwrap_or(end))
            }
            let cap =
                i64::from(config.batch_limit(e, s.interval)).min(g.batch_limit.unwrap_or(i64::MAX));
            if kind == JobKind::Backfill {
                start = start.max(clock::advance(s.interval, end, -cap)?)
            } else {
                end = end.min(clock::advance(s.interval, start, cap)?)
            }
            if let Some(j) = make(s, e, kind, start, end) {
                return Ok(Some(j));
            }
        }
    }
    Ok(None)
}

pub(crate) fn record_success(db: &Connection, config: &Config, job: &Job, now: i64) -> Result<()> {
    let id = job.market_id;
    let i = job.interval;
    let plan:Option<(i64,i64,Option<i64>)>=db.query_row("SELECT planned_start_ms,planned_end_ms,reachable_start_ms FROM candle_series WHERE market_id=? AND interval=?",params![id,i.as_str()],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional()?;
    let Some((start, end, reachable)) = plan else {
        return Ok(());
    };
    let c = storage::coverage(db, id, i)?;
    let old = gaps(db, id, i)?;
    save(
        db,
        id,
        i,
        &old,
        &reconcile(&c, &old, start, end, reachable, true),
    )?;
    db.execute("UPDATE candle_series SET first_verified_ms=?,last_verified_end_ms=?,last_attempt_ms=?,last_success_ms=?,last_result='success',last_error=NULL,successful_jobs=successful_jobs+1 WHERE market_id=? AND interval=?",params![c.first().map(|s|s.start_ms),c.last().map(|s|s.end_ms),now,now,id,i.as_str()])?;
    match job.kind {
        JobKind::Live => {
            db.execute("UPDATE candle_series SET live_next_attempt_ms=0,live_failures=0,last_live_attempt_ms=?,last_live_attempt_end_ms=? WHERE market_id=? AND interval=?",params![now,job.span.end_ms,id,i.as_str()])?;
        }
        JobKind::Revision => {
            db.execute("UPDATE candle_series SET revision_due_ms=?,revision_failures=0,last_background_ms=? WHERE market_id=? AND interval=?",params![now+cadence(config,i)*1000,now,id,i.as_str()])?;
        }
        _ => {
            db.execute(
                "UPDATE candle_series SET last_background_ms=? WHERE market_id=? AND interval=?",
                params![now, id, i.as_str()],
            )?;
        }
    }
    Ok(())
}
fn retry_ms(config: &Config, attempts: i64, failure: &str, live: bool, i: Interval) -> i64 {
    let s = &config.scheduling;
    let base = if live {
        s.retry_base_seconds
    } else if failure == "empty" {
        s.empty_retry_seconds
    } else if failure == "terminal" {
        s.terminal_retry_seconds
    } else {
        s.retry_base_seconds
    };
    let limit = if live {
        i64::from(s.retry_max_seconds).min((i.millis() / 1000).max(i64::from(base)))
    } else {
        i64::from(s.retry_max_seconds)
    };
    limit.min(i64::from(base) * (1_i64 << ((attempts - 1).clamp(0, 20)))) * 1000
}
pub fn record_failure(
    store: &mut Store,
    config: &Config,
    job: &Job,
    now: i64,
    failure: &str,
    message: &str,
) -> Result<()> {
    ensure!(
        ["empty", "partial", "retryable", "terminal"].contains(&failure),
        "unknown failure kind"
    );
    let tx = store
        .db
        .transaction_with_behavior(TransactionBehavior::Immediate)?;
    let id = job.market_id;
    let i = job.interval;
    let row:Option<(i64,i64,Option<i64>)>=tx.query_row("SELECT s.live_failures,s.revision_failures,m.listing_ms FROM candle_series s JOIN markets m ON m.id=s.market_id WHERE s.market_id=? AND s.interval=? AND m.ended_ms IS NULL AND m.symbol=? AND m.native_id=? AND m.exchange=?",params![id,i.as_str(),job.symbol,job.native_id,job.exchange.as_str()],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional()?;
    let Some((live, revision, listing)) = row else {
        return Ok(());
    };
    let error = message.chars().take(1000).collect::<String>();
    tx.execute("UPDATE candle_series SET last_attempt_ms=?,last_result=?,last_error=?,failed_jobs=failed_jobs+1 WHERE market_id=? AND interval=?",params![now,failure,error,id,i.as_str()])?;
    if job.kind == JobKind::Live {
        tx.execute("UPDATE candle_series SET live_failures=?,live_next_attempt_ms=?,last_live_attempt_ms=?,last_live_attempt_end_ms=? WHERE market_id=? AND interval=?",params![live+1,now+retry_ms(config,live+1,failure,true,i),now,job.span.end_ms,id,i.as_str()])?;
    } else if job.kind == JobKind::Revision {
        tx.execute("UPDATE candle_series SET revision_failures=?,revision_due_ms=?,last_background_ms=? WHERE market_id=? AND interval=?",params![revision+1,now+retry_ms(config,revision+1,failure,false,i),now,id,i.as_str()])?;
        tx.commit()?;
        return Ok(());
    } else {
        tx.execute(
            "UPDATE candle_series SET last_background_ms=? WHERE market_id=? AND interval=?",
            params![now, id, i.as_str()],
        )?;
    }
    let old = gaps(&tx, id, i)?;
    let mut out = vec![];
    for g in &old {
        let mut a = g.start_ms.max(job.span.start_ms);
        let mut b = g.end_ms.min(job.span.end_ms);
        if a >= b || g.status != "pending" {
            out.push(g.clone());
            continue;
        }
        if job.kind == JobKind::Backfill
            && failure == "empty"
            && listing.is_none()
            && g.kind == "backfill"
        {
            a = g.start_ms;
            b = g.end_ms
        }
        if g.start_ms < a {
            out.push(g.slice(g.start_ms, a))
        }
        let mut next = g.slice(a, b);
        next.attempts += 1;
        next.next_attempt_ms = now + retry_ms(config, next.attempts, failure, false, i);
        next.failure_kind = Some(failure.into());
        next.last_error = Some(error.clone());
        if failure == "partial" {
            next.batch_limit = Some((clock::expected(i, job.span, 10000)?.len() / 2).max(1) as i64)
        }
        out.push(next);
        if b < g.end_ms {
            out.push(g.slice(b, g.end_ms))
        }
    }
    save(&tx, id, i, &old, &merge(out))?;
    tx.commit()?;
    Ok(())
}
