//! Bounded Tokio orchestration. Experimental service can write only Rust replay
//! roots; a production switch requires full independent parity and acceptance.
use crate::{
    archive, audit, clock,
    config::Config,
    http::HttpPool,
    maintenance,
    models::{Exchange, FetchOutcome, Interval, Job, JobKind, Market},
    scheduler,
    storage::{self, Store},
    validation,
};
use anyhow::{Context, Result, ensure};
use rusqlite::params;
use serde_json::json;
use std::{
    collections::{BTreeMap, BTreeSet},
    future::Future,
    sync::Arc,
    time::Duration,
};
use tokio::task::{JoinHandle, JoinSet};

pub trait Provider: Send + Sync + 'static {
    fn discover(&self, e: Exchange) -> impl Future<Output = Result<Vec<Market>>> + Send;
    fn fetch(&self, cfg: &Config, job: &Job) -> impl Future<Output = FetchOutcome> + Send;
}
impl Provider for HttpPool {
    async fn discover(&self, e: Exchange) -> Result<Vec<Market>> {
        HttpPool::discover(self, e).await
    }
    async fn fetch(&self, cfg: &Config, job: &Job) -> FetchOutcome {
        HttpPool::fetch(self, cfg, job).await
    }
}
enum Event {
    Discovery(Exchange, Result<Vec<Market>>),
    Candle(Job, FetchOutcome),
}
enum MaintenanceResult {
    Publish(archive::PreparedPublication),
    Prune(Option<archive::PreparedPrune>),
    Audit(audit::AuditResult),
}
enum MaintenanceKind {
    Publish(Vec<String>),
    Prune,
    Audit,
}
struct MaintenanceWork {
    kind: MaintenanceKind,
    handle: JoinHandle<Result<MaintenanceResult>>,
}
fn market_current(store: &Store, job: &Job) -> Result<bool> {
    Ok(storage::active_markets(store.conn(), job.exchange)?
        .iter()
        .any(|m| {
            m.id == job.market_id
                && m.native_id == job.native_id
                && m.symbol == job.symbol
                && m.listing_ms.is_none_or(|l| {
                    clock::floor(job.interval, l).is_ok_and(|b| job.span.start_ms >= b)
                })
        }))
}
fn complete(
    store: &mut Store,
    cfg: &Config,
    job: &Job,
    outcome: FetchOutcome,
    now: i64,
) -> Result<()> {
    if !market_current(store, job)? {
        return Ok(());
    }
    match outcome {
        FetchOutcome::RetryableFailure { reason } => {
            scheduler::record_failure(store, cfg, job, now, "retryable", &reason)
        }
        FetchOutcome::TerminalFailure { reason } => {
            scheduler::record_failure(store, cfg, job, now, "terminal", &reason)
        }
        FetchOutcome::Success { rows } => {
            if rows.is_empty() {
                scheduler::record_failure(
                    store,
                    cfg,
                    job,
                    now,
                    "empty",
                    "valid empty provider response",
                )
            } else {
                match validation::validate_window(
                    &rows,
                    job.interval,
                    job.span,
                    now,
                    cfg.delay_ms(),
                    cfg.batch_limit(job.exchange, job.interval) as usize,
                ) {
                    Ok(_) => {
                        store.commit_window(cfg, job, &rows, now)?;
                        Ok(())
                    }
                    Err(e) => scheduler::record_failure(
                        store,
                        cfg,
                        job,
                        now,
                        if e.to_string().contains("incomplete") {
                            "partial"
                        } else {
                            "terminal"
                        },
                        &e.to_string(),
                    ),
                }
            }
        }
    }
}
fn fingerprint(
    store: &Store,
    cfg: &Config,
    now: i64,
) -> Result<BTreeMap<(Exchange, Interval), (i64, i64, Option<i64>)>> {
    let mut out = BTreeMap::new();
    for &e in &cfg.collector.exchanges {
        let version = storage::discovery_state(store.conn(), e)?.version;
        for &i in &cfg.collector.intervals {
            out.insert(
                (e, i),
                (
                    version,
                    clock::settled(i, now, cfg.delay_ms())?,
                    scheduler::documented_floor(e, i, now)?,
                ),
            );
        }
    }
    Ok(out)
}
fn heartbeat(
    store: &Store,
    now: i64,
    pending: &BTreeMap<(i64, Interval), Job>,
    discovery: &BTreeSet<Exchange>,
) -> Result<()> {
    let work = json!({"candles":pending.values().collect::<Vec<_>>(),"discovery":discovery});
    store.conn().execute(
        "UPDATE collector_runtime SET heartbeat_ms=?,inflight_json=? WHERE singleton=1",
        params![now, serde_json::to_string(&work)?],
    )?;
    Ok(())
}

fn start_work(
    store: &Store,
    cfg: &Config,
    kind: MaintenanceKind,
    now: i64,
    consolidate: bool,
) -> MaintenanceWork {
    let root = store.root.clone();
    let cfg = cfg.clone();
    let which = match &kind {
        MaintenanceKind::Publish(_) => 0,
        MaintenanceKind::Prune => 1,
        MaintenanceKind::Audit => 2,
    };
    let handle = tokio::task::spawn_blocking(move || {
        let db = storage::open_readonly(&root)?;
        db.execute_batch("BEGIN")?;
        Ok(match which {
            0 => MaintenanceResult::Publish(archive::prepare(&root, &db, &cfg, now, consolidate)?),
            1 => MaintenanceResult::Prune(archive::prepare_prune(&root, &db, &cfg, now)?),
            _ => MaintenanceResult::Audit(audit::prepare(&root, &db, &cfg)?),
        })
    });
    MaintenanceWork { kind, handle }
}

pub async fn run_with_provider<P: Provider, C: Fn() -> i64>(
    store: &mut Store,
    cfg: &Config,
    provider: Arc<P>,
    now: C,
    stop: impl Future<Output = ()>,
) -> Result<()> {
    archive::recover(store)?;
    let start = now();
    store.conn().execute("UPDATE collector_runtime SET started_ms=?,heartbeat_ms=?,stopped_ms=NULL,last_error=NULL WHERE singleton=1",params![start,start])?;
    let config = Arc::new(cfg.clone());
    let mut network = JoinSet::new();
    let mut pending = BTreeMap::<(i64, Interval), Job>::new();
    let mut discovery = BTreeSet::new();
    let mut streak = BTreeMap::<Exchange, u32>::new();
    let mut previous = None;
    let mut next_heartbeat = start;
    let mut work = None::<MaintenanceWork>;
    let mut prune_due = true;
    let mut next_maintenance = start;
    let mut next_poll = start;
    let mut stopping = false;
    let mut needs_recovery = false;
    tokio::pin!(stop);
    let result: Result<()> = async {
        loop {
            let t = now();
            while let Some(joined) = network.try_join_next() {
                match joined.context("network task failed")? {
                    Event::Discovery(e, outcome) => {
                        discovery.remove(&e);
                        match outcome {
                            Ok(markets) => {
                                if let Err(err) = store.apply_snapshot(e, &markets, t, cfg) {
                                    store.record_discovery_failure(e, t, cfg, &err.to_string())?;
                                }
                            }
                            Err(err) => store.record_discovery_failure(e, t, cfg, &err.to_string())?,
                        }
                    }
                    Event::Candle(job, outcome) => {
                        pending.remove(&(job.market_id, job.interval));
                        complete(store, cfg, &job, outcome, t)?;
                    }
                }
            }
            if work.as_ref().is_some_and(|w| w.handle.is_finished()) {
                let w = work.take().unwrap();
                let finished = w.handle.await.context("archive worker failed")?.and_then(|prepared| {
                    match prepared {
                        MaintenanceResult::Publish(prepared) => {
                            let m = archive::commit(store, prepared)?;
                            if let MaintenanceKind::Publish(tokens) = &w.kind {
                                maintenance::publish_responses(&store.root, tokens, &m)?;
                            }
                            prune_due = true;
                        }
                        MaintenanceResult::Prune(p) => {
                            if let Some(p) = p { archive::commit_prune(store, p)?; }
                            prune_due = false;
                        }
                        MaintenanceResult::Audit(result) => {
                            audit::commit(store.conn(), &result, t)?;
                        }
                    }
                    Ok(())
                });
                if let Err(err) = finished {
                    eprintln!("archive maintenance failed: {err:#}");
                    if let MaintenanceKind::Publish(tokens) = &w.kind {
                        maintenance::fail_responses(&store.root, tokens, &err.to_string())?;
                        needs_recovery = true;
                    }
                    if matches!(w.kind, MaintenanceKind::Audit) {
                        audit::record_failure(store.conn(), &err.to_string())?;
                    }
                    next_maintenance = t + i64::from(cfg.market_discovery.retry_seconds) * 1000;
                }
            }
            if stopping {
                if work.is_none() { break; }
            } else {
                let f = fingerprint(store, cfg, t)?;
                if previous.as_ref() != Some(&f) {
                    scheduler::sync(store, cfg, t)?;
                    previous = Some(f);
                }
                for &e in &cfg.collector.exchanges {
                    let workers = cfg.scheduling.workers[&e] as usize;
                    let mut occupied = pending.values().filter(|j| j.exchange == e).count() + usize::from(discovery.contains(&e));
                    let mut background = pending.values().filter(|j| j.exchange == e && j.kind != JobKind::Live).count();
                    let cap = workers.saturating_sub(1).max(1).min(cfg.scheduling.background_worker_limit as usize);
                    if occupied < workers && !discovery.contains(&e) && discovery.len() < cfg.market_discovery.max_workers as usize && storage::discovery_due(store.conn(), e, t, cfg)? {
                        let p = provider.clone();
                        network.spawn(async move { Event::Discovery(e, p.discover(e).await) });
                        discovery.insert(e);
                        occupied += 1;
                    }
                    while occupied < workers {
                        let busy = pending.keys().copied().collect::<BTreeSet<_>>();
                        let Some(job) = scheduler::next_job(store.conn(), cfg, e, t, &busy, *streak.get(&e).unwrap_or(&0))? else { break; };
                        if job.kind != JobKind::Live && background >= cap { break; }
                        ensure!(!pending.contains_key(&(job.market_id,job.interval)), "duplicate in-flight series");
                        let p = provider.clone();
                        let conf = config.clone();
                        let j = job.clone();
                        network.spawn(async move { let result = p.fetch(&conf, &j).await; Event::Candle(j, result) });
                        if job.kind == JobKind::Live && job.interval == Interval::M5 {
                            *streak.entry(e).or_insert(0) += 1;
                        } else if job.kind == JobKind::Live && job.interval == Interval::H4 {
                            streak.insert(e, 0);
                        }
                        background += usize::from(job.kind != JobKind::Live);
                        occupied += 1;
                        pending.insert((job.market_id,job.interval), job);
                    }
                }
                if t >= next_heartbeat {
                    ensure!(fs2::available_space(&store.root)? / 1024 / 1024 >= u64::from(cfg.storage.min_free_mib), "free disk below configured reserve");
                    heartbeat(store, t, &pending, &discovery)?;
                    next_heartbeat = t + 5000;
                }
                if work.is_none() && t >= next_maintenance {
                    if needs_recovery {
                        match archive::recover(store) {
                            Ok(_) => { needs_recovery = false; prune_due = true; }
                            Err(err) => {
                                eprintln!("archive recovery deferred: {err:#}");
                                next_maintenance = t + i64::from(cfg.market_discovery.retry_seconds) * 1000;
                            }
                        }
                    }
                    if !needs_recovery {
                        let (audit_completed, audit_error): (Option<i64>, Option<String>) = store.conn().query_row("SELECT audit_completed_ms,audit_last_error FROM collector_runtime WHERE singleton=1", [], |r| Ok((r.get(0)?,r.get(1)?)))?;
                        let tokens = maintenance::pending(&store.root)?;
                        let ready = maintenance::monthly_ready(store.conn(), cfg, t)?;
                        if audit_error.is_some() {
                            maintenance::fail_responses(&store.root, &tokens, "archive integrity audit failed")?;
                            work = Some(start_work(store, cfg, MaintenanceKind::Audit, t, ready));
                        } else {
                            let scheduled = if t >= next_poll {
                                next_poll = t + i64::from(cfg.storage.maintenance_poll_seconds) * 1000;
                                archive::is_due(store.conn(),cfg,t,ready)?
                            } else { false };
                            if scheduled || !tokens.is_empty() {
                                work = Some(start_work(store,cfg,MaintenanceKind::Publish(tokens),t,ready));
                            } else if prune_due {
                                work = Some(start_work(store,cfg,MaintenanceKind::Prune,t,ready));
                            } else if cfg.scheduling.audit_enabled && audit_completed.is_none_or(|last| t-last >= i64::from(cfg.scheduling.audit_cadence_seconds)*1000) {
                                work = Some(start_work(store,cfg,MaintenanceKind::Audit,t,ready));
                            }
                        }
                    }
                }
            }
            if stopping {
                tokio::time::sleep(Duration::from_millis(20)).await;
            } else {
                tokio::select! {
                    _ = &mut stop => {
                        stopping = true;
                        network.abort_all();
                        while network.join_next().await.is_some() {}
                        pending.clear();
                        discovery.clear();
                    },
                    _ = tokio::time::sleep(Duration::from_millis(u64::from(cfg.scheduling.poll_milliseconds))) => {},
                }
            }
        }
        Ok(())
    }.await;
    network.abort_all();
    while network.join_next().await.is_some() {}
    if let Some(w) = work.take() {
        let _ = w.handle.await;
    }
    pending.clear();
    discovery.clear();
    let t = now();
    heartbeat(store, t, &pending, &discovery)?;
    store.conn().execute(
        "UPDATE collector_runtime SET stopped_ms=?,last_error=? WHERE singleton=1",
        params![t, result.as_ref().err().map(|err| err.to_string())],
    )?;
    result
}

pub async fn shutdown_signal() {
    #[cfg(unix)]
    {
        if let Ok(mut terminate) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            tokio::select! {_ = tokio::signal::ctrl_c()=>{},_ = terminate.recv()=>{}};
            return;
        }
    }
    let _ = tokio::signal::ctrl_c().await;
}
