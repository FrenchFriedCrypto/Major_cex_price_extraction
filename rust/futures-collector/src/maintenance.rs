//! Python downloader's file-based snapshot request protocol and monthly guard.
use crate::{
    archive::{self, Manifest, Partition},
    clock,
    config::Config,
    storage,
};
use anyhow::{Result, ensure};
use chrono::Datelike;
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};
use std::{
    fs,
    path::{Path, PathBuf},
};

fn valid(token: &str) -> bool {
    token.len() == 32
        && token
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}
fn response_path(root: &Path, token: &str) -> Result<PathBuf> {
    ensure!(valid(token), "invalid snapshot request ID");
    Ok(root
        .join("metadata/snapshot_responses")
        .join(format!("{token}.json")))
}
pub fn respond(root: &Path, token: &str, mut message: Value) -> Result<()> {
    storage::ensure_replay_root(root)?;
    let path = response_path(root, token)?;
    if !path.exists() {
        message["request_id"] = json!(token);
        archive::atomic_write(
            &root.canonicalize()?,
            &path,
            &archive::canonical_json(&message)?,
        )?;
    }
    Ok(())
}
pub fn pending(root: &Path) -> Result<Vec<String>> {
    storage::ensure_replay_root(root)?;
    let dir = root.join("metadata/snapshot_requests");
    if !dir.exists() {
        return Ok(vec![]);
    }
    ensure!(
        dir.canonicalize()?.starts_with(root.canonicalize()?),
        "unsafe snapshot request directory"
    );
    let mut output = vec![];
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let path = entry.path();
        if path.extension().and_then(|s| s.to_str()) != Some("json") {
            continue;
        }
        let Some(token) = path.file_stem().and_then(|s| s.to_str()) else {
            continue;
        };
        if !valid(token) || response_path(root, token)?.exists() {
            continue;
        }
        let payload = (|| -> Result<Value> {
            ensure!(
                entry.file_type()?.is_file() && entry.metadata()?.len() <= 4096,
                "invalid snapshot request file"
            );
            Ok(serde_json::from_slice(&fs::read(&path)?)?)
        })();
        let good = payload.is_ok_and(|p| {
            p["request_version"].as_i64() == Some(1)
                && p["request_id"].as_str() == Some(token)
                && p["requested_ms"].as_i64().is_some()
        });
        if good {
            output.push(token.to_string())
        } else {
            respond(
                root,
                token,
                json!({"status":"unavailable","reason":"invalid snapshot request"}),
            )?;
        }
    }
    output.sort();
    Ok(output)
}
pub fn publish_responses(root: &Path, tokens: &[String], manifest: &Manifest) -> Result<()> {
    for token in tokens {
        respond(
            root,
            token,
            json!({"status":"published","snapshot_id":manifest.snapshot_id,"created_ms":manifest.created_ms,"high_water_revision":manifest.high_water_revision,"manifest_path":format!("metadata/snapshots/{}.json",manifest.snapshot_id)}),
        )?;
    }
    Ok(())
}
pub fn fail_responses(root: &Path, tokens: &[String], error: &str) -> Result<()> {
    let reason = error.chars().take(1000).collect::<String>();
    for token in tokens {
        respond(root, token, json!({"status":"unavailable","reason":reason}))?;
    }
    Ok(())
}

pub fn request_snapshot(root: &Path, timeout: std::time::Duration) -> Result<Value> {
    storage::ensure_replay_root(root)?;
    let root = root.canonicalize()?;
    let token = uuid::Uuid::new_v4().simple().to_string();
    let request = root
        .join("metadata/snapshot_requests")
        .join(format!("{token}.json"));
    archive::atomic_write(
        &root,
        &request,
        &archive::canonical_json(
            &json!({"request_version":1,"request_id":token,"requested_ms":clock::latest_ms()}),
        )?,
    )?;
    let response = response_path(&root, &token)?;
    let deadline = std::time::Instant::now() + timeout;
    loop {
        if response.exists() {
            let value: Value = serde_json::from_slice(&fs::read(&response)?)?;
            ensure!(
                value["request_id"].as_str() == Some(&token),
                "snapshot response token mismatch"
            );
            return Ok(value);
        }
        if std::time::Instant::now() >= deadline {
            return Ok(
                json!({"status":"unavailable","reason":"snapshot request timed out","request_id":token}),
            );
        }
        std::thread::sleep(std::time::Duration::from_millis(200));
    }
}

pub fn monthly_ready(db: &Connection, cfg: &Config, now: i64) -> Result<bool> {
    let date = clock::utc(now)?;
    let (year, month) = if date.month() == 1 {
        (date.year() - 1, 12)
    } else {
        (date.year(), date.month() - 1)
    };
    for &e in &cfg.collector.exchanges {
        for &i in &cfg.collector.intervals {
            let part = Partition {
                exchange: e,
                interval: i,
                year,
                month,
            };
            let due = part.due(cfg)?;
            if !(due <= now && now < due + i64::from(cfg.scheduling.month_end_grace_seconds) * 1000)
            {
                continue;
            }
            let final_open = clock::advance(i, clock::ceil(i, part.span()?.end_ms)?, -1)?;
            if db.query_row("SELECT 1 FROM candle_gaps g JOIN markets m ON m.id=g.market_id WHERE m.exchange=? AND m.ended_ms IS NULL AND g.interval=? AND g.start_ms<=? AND g.end_ms>? AND g.status='pending' AND g.attempts=0 LIMIT 1",params![e.as_str(),i.as_str(),final_open,final_open],|r|r.get::<_,i64>(0)).optional()?.is_some(){return Ok(false)}
        }
    }
    Ok(true)
}
