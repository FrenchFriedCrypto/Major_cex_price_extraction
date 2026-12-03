//! Python-compatible rotating audit of the pinned archive and durable series.
use crate::{
    archive, clock,
    config::Config,
    models::{Interval, Span},
    scheduler, storage,
};
use anyhow::{Context, Result, ensure};
use rusqlite::{Connection, params};
use serde::Serialize;
use serde_json::{Value, json};
use std::path::Path;

#[derive(Debug, Clone, Serialize)]
pub struct AuditResult {
    pub snapshot_id: Option<String>,
    pub cursor: Value,
    pub partitions: usize,
    pub series: usize,
    pub preservation_partitions: usize,
    pub metadata_files: usize,
}
type PartKey = (String, String, i32, u32);
fn rotate<T, K: Ord + Clone>(
    mut items: Vec<T>,
    key: impl Fn(&T) -> K,
    cursor: Option<K>,
    limit: usize,
) -> Vec<T> {
    items.sort_by_key(|x| key(x));
    if let Some(cursor) = cursor {
        let n = items.partition_point(|x| key(x) <= cursor);
        items.rotate_left(n);
    }
    items.truncate(limit);
    items
}
fn cursor<K: serde::de::DeserializeOwned>(v: &Value, key: &str) -> Result<Option<K>> {
    if v.get(key).is_none() || v[key].is_null() {
        Ok(None)
    } else {
        Ok(Some(
            serde_json::from_value(v[key].clone())
                .with_context(|| format!("invalid audit {key} cursor"))?,
        ))
    }
}
fn part_key(v: &archive::Entry) -> PartKey {
    (
        v.part.exchange.to_string(),
        v.part.interval.to_string(),
        v.part.year,
        v.part.month,
    )
}
fn legacy_key(v: &Value) -> Result<PartKey> {
    Ok((
        v["exchange"].as_str().context("legacy exchange")?.into(),
        v["interval"].as_str().context("legacy interval")?.into(),
        i32::try_from(v["year"].as_i64().context("legacy year")?)?,
        u32::try_from(v["month"].as_u64().context("legacy month")?)?,
    ))
}
fn merge_spans(spans: &[Span], interval: Interval) -> Result<Vec<Span>> {
    let mut result: Vec<Span> = vec![];
    for s in spans {
        ensure!(
            s.start_ms < s.end_ms
                && clock::floor(interval, s.start_ms)? == s.start_ms
                && clock::floor(interval, s.end_ms)? == s.end_ms,
            "gap/coverage ranges overlap or are off-grid"
        );
        if let Some(last) = result.last_mut() {
            ensure!(s.start_ms >= last.end_ms, "gap/coverage ranges overlap");
            if s.start_ms == last.end_ms {
                last.end_ms = s.end_ms;
                continue;
            }
        }
        result.push(*s);
    }
    Ok(result)
}

pub fn prepare(root: &Path, db: &Connection, cfg: &Config) -> Result<AuditResult> {
    let raw: Option<String> = db.query_row(
        "SELECT audit_cursor FROM collector_runtime WHERE singleton=1",
        [],
        |r| r.get(0),
    )?;
    let mut cur: Value = raw
        .map(|s| serde_json::from_str(&s))
        .transpose()?
        .unwrap_or_else(|| json!({}));
    ensure!(cur.is_object(), "invalid audit cursor");
    let mut counts = [0usize; 3];
    let current = archive::current(db)?;
    let snapshot_id = current.as_ref().map(|m| m.snapshot_id.clone());
    if let Some(mut m) = current {
        archive::verify_pointer(root, &m)?;
        let limit = cfg.scheduling.audit_partitions_per_job as usize;
        m.partitions = rotate(
            m.partitions,
            part_key,
            cursor::<PartKey>(&cur, "partition")?,
            limit,
        );
        counts[0] = m.partitions.len();
        if let Some(last) = m.partitions.last() {
            cur["partition"] = json!(part_key(last));
        }
        if let Some(p) = m.legacy_preservation.as_mut() {
            let parts = p["partitions"]
                .as_array()
                .context("invalid preservation parts")?
                .iter()
                .map(|v| Ok((legacy_key(v)?, v.clone())))
                .collect::<Result<Vec<_>>>()?;
            let parts = rotate(
                parts,
                |x| x.0.clone(),
                cursor::<PartKey>(&cur, "preservation")?,
                limit,
            );
            counts[1] = parts.len();
            if let Some(last) = parts.last() {
                cur["preservation"] = json!(last.0);
            }
            p["partitions"] = json!(parts.into_iter().map(|x| x.1).collect::<Vec<_>>());
            let metadata = p["metadata_files"]
                .as_array()
                .context("invalid preserved metadata")?
                .iter()
                .map(|v| {
                    Ok((
                        (v["path"]
                            .as_str()
                            .context("invalid metadata path")?
                            .to_owned(),),
                        v.clone(),
                    ))
                })
                .collect::<Result<Vec<_>>>()?;
            let metadata = rotate(
                metadata,
                |x| x.0.clone(),
                cursor::<(String,)>(&cur, "metadata")?,
                limit,
            );
            counts[2] = metadata.len();
            if let Some(last) = metadata.last() {
                cur["metadata"] = json!(last.0);
            }
            p["metadata_files"] = json!(metadata.into_iter().map(|x| x.1).collect::<Vec<_>>());
        }
        archive::verify_files(root, &m)?;
    } else {
        ensure!(
            !root.join("metadata/published_manifest.json").exists(),
            "published pointer exists without committed catalog"
        )
    }
    let mut stmt=db.prepare("SELECT market_id,interval,planned_start_ms,planned_end_ms,first_verified_ms,last_verified_end_ms FROM candle_series")?;
    let rows = stmt
        .query_map([], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, i64>(2)?,
                r.get::<_, i64>(3)?,
                r.get::<_, Option<i64>>(4)?,
                r.get::<_, Option<i64>>(5)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let chosen = rotate(
        rows,
        |r| (r.0, r.1.clone()),
        cursor::<(i64, String)>(&cur, "series")?,
        cfg.scheduling.audit_series_per_job as usize,
    );
    for (id, wire, start, end, first, last) in &chosen {
        let i: Interval = wire.parse()?;
        ensure!(
            start <= end && clock::floor(i, *start)? == *start && clock::floor(i, *end)? == *end,
            "invalid planned range"
        );
        let c = storage::coverage(db, *id, i)?;
        merge_spans(&c, i)?;
        let g = scheduler::gaps(db, *id, i)?
            .into_iter()
            .map(|g| Span {
                start_ms: g.start_ms,
                end_ms: g.end_ms,
            })
            .collect::<Vec<_>>();
        ensure!(
            merge_spans(&g, i)? == scheduler::missing_spans(&c, *start, *end)
                && *first == c.first().map(|s| s.start_ms)
                && *last == c.last().map(|s| s.end_ms),
            "gap queue differs from verified coverage for ({id}, {wire})"
        );
    }
    if let Some(r) = chosen.last() {
        cur["series"] = json!([r.0, r.1]);
    }
    Ok(AuditResult {
        snapshot_id,
        cursor: cur,
        partitions: counts[0],
        series: chosen.len(),
        preservation_partitions: counts[1],
        metadata_files: counts[2],
    })
}
pub fn commit(db: &Connection, result: &AuditResult, now: i64) -> Result<()> {
    db.execute("UPDATE collector_runtime SET audit_completed_ms=?,audit_snapshot_id=?,audit_cursor=?,audit_last_error=NULL WHERE singleton=1",params![now,result.snapshot_id,serde_json::to_string(&result.cursor)?])?;
    Ok(())
}
pub fn record_failure(db: &Connection, error: &str) -> Result<()> {
    db.execute(
        "UPDATE collector_runtime SET audit_last_error=? WHERE singleton=1",
        [error.chars().take(1000).collect::<String>()],
    )?;
    Ok(())
}
pub fn once(store: &storage::Store, cfg: &Config, now: i64) -> Result<AuditResult> {
    let db = storage::open_readonly(&store.root)?;
    db.execute_batch("BEGIN")?;
    match prepare(&store.root, &db, cfg) {
        Ok(r) => {
            drop(db);
            commit(store.conn(), &r, now)?;
            Ok(r)
        }
        Err(e) => {
            drop(db);
            record_failure(store.conn(), &e.to_string())?;
            Err(e)
        }
    }
}
