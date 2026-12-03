//! Read-only service telemetry from the same durable catalog and rate state.
use crate::{
    archive, clock,
    config::Config,
    models::{Exchange, Interval},
    storage,
};
use anyhow::Result;
use chrono::Datelike;
use rusqlite::{Connection, params};
use serde_json::{Value, json};
use std::{collections::BTreeMap, fs, path::Path};

fn count_candles(i: Interval, a: i64, b: i64) -> Result<i64> {
    if b <= a {
        return Ok(0);
    }
    if i == Interval::Month {
        let a = clock::utc(a)?;
        let b = clock::utc(b)?;
        Ok(i64::from(
            (b.year() - a.year()) * 12 + b.month() as i32 - a.month() as i32,
        ))
    } else {
        Ok((b - a) / i.millis())
    }
}
fn rate(root: &Path, cfg: &Config, e: Exchange, now: i64) -> Value {
    let cap = cfg.scheduling.rate_budgets[&e];
    let window = if e == Exchange::Hyperliquid { 60 } else { 1 };
    let mut result = json!({"capacity":cap,"window_seconds":window,"state":"not_observed","used_weight":0,"utilization":0.0,"cooldown_seconds":0.0});
    if let Ok(data) = fs::read(root.join("rate-limits").join(format!("{e}.json"))) {
        if let Ok(v) = serde_json::from_slice::<Value>(&data) {
            let now = now as f64 / 1000.;
            if let Some(events) = v["events"].as_array() {
                let used = events
                    .iter()
                    .filter(|x| {
                        x["time"]
                            .as_f64()
                            .is_some_and(|t| t <= now && now - t < window as f64)
                    })
                    .filter_map(|x| x["weight"].as_u64())
                    .sum::<u64>();
                result = json!({"capacity":cap,"window_seconds":window,"state":"observed","used_weight":used,"utilization":used as f64/cap as f64,"cooldown_seconds":v["blocked_until"].as_f64().map(|t|(t-now).max(0.)).unwrap_or(0.)});
            } else {
                result["state"] = json!("unreadable")
            }
        } else {
            result["state"] = json!("unreadable")
        }
    }
    result
}
fn interval_status(
    db: &Connection,
    cfg: &Config,
    e: Exchange,
    i: Interval,
    now: i64,
    active: usize,
) -> Result<Value> {
    let settled = clock::settled(i, now, cfg.delay_ms())?;
    let target = cfg.live_target(i, now)?;
    let mut stmt=db.prepare("SELECT s.planned_start_ms,s.last_verified_end_ms,s.successful_jobs,s.failed_jobs FROM candle_series s JOIN markets m ON m.id=s.market_id WHERE m.exchange=? AND m.ended_ms IS NULL AND s.interval=?")?;
    let mut rows = stmt.query(params![e.as_str(), i.as_str()])?;
    let mut series = 0;
    let mut eligible = 0;
    let mut behind = 0;
    let mut missing = 0;
    let mut max_lag: Option<i64> = None;
    let mut successes = 0_i64;
    let mut failures = 0_i64;
    while let Some(r) = rows.next()? {
        series += 1;
        successes += r.get::<_, i64>(2)?;
        failures += r.get::<_, i64>(3)?;
        if r.get::<_, i64>(0)? < target {
            eligible += 1;
            let last: Option<i64> = r.get(1)?;
            if let Some(last) = last {
                let lag = (target - last).max(0) / 1000;
                max_lag = Some(max_lag.map_or(lag, |old| old.max(lag)));
                behind += usize::from(last < target)
            } else {
                missing += 1;
                behind += 1
            }
        }
    }
    let mut gaps = BTreeMap::from([
        ("repair".to_owned(), (0_i64, 0_i64)),
        ("backfill".to_owned(), (0, 0)),
        ("unreachable".to_owned(), (0, 0)),
        ("inactive".to_owned(), (0, 0)),
    ]);
    let mut deferred = 0;
    let mut stmt=db.prepare("SELECT g.start_ms,g.end_ms,g.kind,g.status,g.next_attempt_ms FROM candle_gaps g JOIN markets m ON m.id=g.market_id WHERE m.exchange=? AND g.interval=?")?;
    let mut rows = stmt.query(params![e.as_str(), i.as_str()])?;
    while let Some(r) = rows.next()? {
        let status: String = r.get(3)?;
        let key = if status == "pending" {
            deferred += i64::from(r.get::<_, i64>(4)? > now);
            r.get::<_, String>(2)?
        } else {
            status
        };
        let range = gaps.entry(key).or_default();
        range.0 += 1;
        range.1 += count_candles(i, r.get(0)?, r.get(1)?)?;
    }
    let gap_json: BTreeMap<_, _> = gaps
        .into_iter()
        .map(|(k, (ranges, candles))| (k, json!({"ranges":ranges,"candles":candles})))
        .collect();
    Ok(
        json!({"settled_end_ms":settled,"live_target_ms":target,"active_series":series,"eligible_series":eligible,"unscheduled_markets":active.saturating_sub(series),"series_without_verified_candles":missing,"series_behind":behind,"max_candle_lag_seconds":max_lag,"successful_jobs":successes,"failed_jobs":failures,"gap_ranges_deferred":deferred,"gaps":gap_json}),
    )
}
pub fn report(root: &Path, cfg: &Config) -> Result<Value> {
    let db = storage::open_readonly(root)?;
    db.execute_batch("BEGIN")?;
    let now = clock::latest_ms();
    let migration: Option<String> = rusqlite::OptionalExtension::optional(db.query_row(
        "SELECT status FROM migration_state WHERE singleton=1",
        [],
        |r| r.get(0),
    ))?;
    let manifest = archive::current(&db)?;
    let mut exchanges = vec![];
    for &e in &cfg.collector.exchanges {
        let d = storage::discovery_state(&db, e)?;
        let markets = storage::active_markets(&db, e)?;
        let mut intervals = BTreeMap::new();
        for &i in &cfg.collector.intervals {
            intervals.insert(
                i.as_str(),
                interval_status(&db, cfg, e, i, now, markets.len())?,
            );
        }
        exchanges.push(json!({"exchange":e,"version":d.version,"last_success_ms":d.last_success_ms,"last_error":d.last_error,"next_attempt_ms":d.next_attempt_ms,"active_or_suspect":markets.len(),"rate_budget":rate(root,cfg,e,now),"intervals":intervals}));
    }
    let runtime=db.query_row("SELECT started_ms,stopped_ms,heartbeat_ms,last_error,audit_completed_ms,audit_last_error,inflight_json FROM collector_runtime WHERE singleton=1",[],|r|Ok((r.get::<_,Option<i64>>(0)?,r.get::<_,Option<i64>>(1)?,r.get::<_,Option<i64>>(2)?,r.get::<_,Option<String>>(3)?,r.get::<_,Option<i64>>(4)?,r.get::<_,Option<String>>(5)?,r.get::<_,String>(6)?)))?;
    let heartbeat_age = runtime.2.map(|t| (now - t).max(0) / 1000);
    let runtime_state = if runtime.0.is_none() {
        "not_started"
    } else if runtime.1.is_some() {
        "stopped"
    } else if heartbeat_age.is_none_or(|a| a > 30) {
        "stale_heartbeat"
    } else {
        "heartbeat_fresh"
    };
    let count = |table: &str| -> Result<i64> {
        Ok(db.query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r.get(0))?)
    };
    let pointer = manifest.as_ref().is_some_and(|m| {
        fs::read(root.join("metadata/published_manifest.json"))
            .ok()
            .is_some_and(|v| archive::canonical_json(m).is_ok_and(|bytes| bytes == v))
    });
    Ok(
        json!({"schema_version":4,"migration_status":migration,"now_ms":now,"free_disk_mib":fs2::available_space(root)?/1024/1024,"snapshot_id":manifest.as_ref().map(|m|&m.snapshot_id),"snapshot_age_seconds":manifest.as_ref().map(|m|(now-m.created_ms).max(0)/1000),"manifest_current":pointer,"partitions":manifest.as_ref().map(|m|m.partitions.len()),"archive_rows":manifest.as_ref().map(|m|m.partitions.iter().map(|p|p.row_count).sum::<u64>()),"hot_rows":count("hot_candles")?,"coverage_ranges":count("verified_coverage")?,"gap_ranges":count("candle_gaps")?,"collector":{"state":runtime_state,"started_ms":runtime.0,"stopped_ms":runtime.1,"heartbeat_ms":runtime.2,"heartbeat_age_seconds":heartbeat_age,"last_error":runtime.3,"audit_completed_ms":runtime.4,"audit_last_error":runtime.5,"inflight":serde_json::from_str::<Value>(&runtime.6)?},"exchanges":exchanges}),
    )
}
