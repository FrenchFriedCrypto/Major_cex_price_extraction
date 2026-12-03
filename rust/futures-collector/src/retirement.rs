//! Shared Python/Windows downloader pin protocol. Planning only: no archive
//! generation is deleted, even after an independent backup has been made.
use crate::{
    archive::{self, Manifest},
    clock,
    config::Config,
    storage,
};
use anyhow::{Context, Result, ensure};
use fs2::FileExt;
use rusqlite::Connection;
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, File, OpenOptions},
    path::{Component, Path, PathBuf},
    time::{Duration, Instant},
};

pub const LOCK_NAME: &str = ".snapshot-retirement.lock";
fn token(s: &str) -> bool {
    s.len() == 32
        && s.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}
pub struct RetirementLock(File);
impl Drop for RetirementLock {
    fn drop(&mut self) {
        let _ = FileExt::unlock(&self.0);
    }
}
pub fn lock(root: &Path, timeout: Duration) -> Result<RetirementLock> {
    let root = root.canonicalize()?;
    let dir = root.join("metadata");
    ensure!(
        dir.is_dir()
            && !fs::symlink_metadata(&dir)?.file_type().is_symlink()
            && dir.canonicalize()?.starts_with(&root),
        "unsafe metadata directory"
    );
    let p = dir.join(LOCK_NAME);
    if p.exists() {
        ensure!(
            !fs::symlink_metadata(&p)?.file_type().is_symlink(),
            "unsafe retirement lock"
        );
    }
    let f = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(p)?;
    let deadline = Instant::now() + timeout;
    loop {
        match FileExt::try_lock_exclusive(&f) {
            Ok(()) => return Ok(RetirementLock(f)),
            Err(e) => {
                if Instant::now() >= deadline {
                    return Err(e).context("snapshot retirement lock busy");
                }
                std::thread::sleep(Duration::from_millis(50));
            }
        }
    }
}

pub(crate) fn managed(root: &Path, relative: &str) -> Result<PathBuf> {
    let p = Path::new(relative);
    ensure!(
        !relative.contains(['\\', ':'])
            && p.components().all(|c| matches!(c, Component::Normal(_))),
        "invalid catalog file path"
    );
    let prefix = if relative.starts_with("futures/")
        && p.extension().and_then(|e| e.to_str()) == Some("parquet")
    {
        "futures"
    } else if relative.starts_with("legacy/futures/") || relative.starts_with("legacy/metadata/") {
        "legacy"
    } else {
        anyhow::bail!("unmanaged catalog file path: {relative}")
    };
    let root = root.canonicalize()?;
    let path = root.join(p);
    ensure!(
        path.is_file()
            && !fs::symlink_metadata(&path)?.file_type().is_symlink()
            && path.canonicalize()?.starts_with(root.join(prefix)),
        "missing or unsafe catalog file: {relative}"
    );
    Ok(path)
}
pub(crate) fn snapshot_file(root: &Path, id: &str) -> Result<PathBuf> {
    ensure!(token(id), "invalid snapshot ID");
    let root = root.canonicalize()?;
    let path = root.join("metadata/snapshots").join(format!("{id}.json"));
    ensure!(
        path.is_file()
            && !fs::symlink_metadata(&path)?.file_type().is_symlink()
            && path
                .canonicalize()?
                .starts_with(root.join("metadata/snapshots")),
        "missing/unsafe immutable manifest"
    );
    Ok(path)
}
pub(crate) fn manifests(root: &Path, db: &Connection) -> Result<Vec<Manifest>> {
    let mut stmt=db.prepare("SELECT snapshot_id,created_ms,high_water_revision,manifest_json FROM archive_snapshots ORDER BY created_ms DESC,snapshot_id DESC")?;
    let mut rows = stmt.query([])?;
    let mut out = vec![];
    while let Some(r) = rows.next()? {
        let id: String = r.get(0)?;
        let m: Manifest = serde_json::from_str(&r.get::<_, String>(3)?)?;
        ensure!(
            token(&id)
                && m.snapshot_id == id
                && m.created_ms == r.get::<_, i64>(1)?
                && m.high_water_revision == r.get::<_, i64>(2)?,
            "historical snapshot catalog mismatch"
        );
        ensure!(
            fs::read(snapshot_file(root, &id)?)? == archive::canonical_json(&m)?,
            "immutable manifest differs from historical catalog"
        );
        out.push(m);
    }
    Ok(out)
}
pub(crate) fn files(m: &Manifest) -> Result<Vec<Value>> {
    let mut out = vec![];
    for p in &m.partitions {
        for f in &p.files {
            out.push(serde_json::to_value(f)?);
        }
    }
    if let Some(p) = &m.legacy_preservation {
        for part in p["partitions"].as_array().context("invalid legacy parts")? {
            out.extend(
                part["files"]
                    .as_array()
                    .context("invalid legacy files")?
                    .iter()
                    .cloned(),
            );
        }
        out.extend(
            p["metadata_files"]
                .as_array()
                .context("invalid legacy metadata")?
                .iter()
                .cloned(),
        );
    }
    Ok(out)
}
pub(crate) fn pin_dir(root: &Path) -> Result<PathBuf> {
    let root = root.canonicalize()?;
    let p = root.join("metadata/snapshot_pins");
    if p.exists() {
        ensure!(
            p.is_dir()
                && !fs::symlink_metadata(&p)?.file_type().is_symlink()
                && p.canonicalize()?.starts_with(root.join("metadata")),
            "unsafe reader pin directory"
        );
    }
    Ok(p)
}
pub(crate) fn pins(root: &Path, known: &BTreeSet<String>) -> Result<Vec<Value>> {
    let p = pin_dir(root)?;
    let mut result = vec![];
    if !p.exists() {
        return Ok(result);
    }
    for entry in fs::read_dir(p)? {
        let entry = entry?;
        let path = entry.path();
        if path.extension().and_then(|s| s.to_str()) != Some("json") {
            continue;
        }
        ensure!(
            entry.file_type()?.is_file() && entry.metadata()?.len() <= 4096,
            "malformed/unsafe reader pin"
        );
        let v: Value = serde_json::from_slice(&fs::read(&path)?)?;
        let id = v["pin_id"].as_str().context("missing pin ID")?;
        let sid = v["snapshot_id"]
            .as_str()
            .context("missing pin snapshot ID")?;
        ensure!(
            token(id)
                && path.file_stem().and_then(|s| s.to_str()) == Some(id)
                && v["pin_version"].as_u64() == Some(1)
                && token(sid)
                && known.contains(sid)
                && v["created_ms"].as_i64().is_some(),
            "invalid/unknown reader pin; refusing retirement"
        );
        result.push(v);
    }
    result.sort_by_key(|v| v["pin_id"].as_str().unwrap().to_owned());
    Ok(result)
}

pub fn pin(root: &Path, snapshot: Option<&str>) -> Result<Value> {
    storage::ensure_replay_root(root)?;
    let root = root.canonicalize()?;
    let _lock = lock(&root, Duration::from_secs(5))?;
    let db = storage::open_readonly(&root)?;
    db.execute_batch("BEGIN")?;
    let m = archive::verify_current(&root, &db)?;
    let selected = if let Some(id) = snapshot {
        manifests(&root, &db)?
            .into_iter()
            .find(|m| m.snapshot_id == id)
            .context("requested snapshot is not retained")?
    } else {
        m
    };
    archive::verify_files(&root, &selected)?;
    let pin_id = uuid::Uuid::new_v4().simple().to_string();
    let pin = json!({"pin_version":1,"pin_id":pin_id,"snapshot_id":selected.snapshot_id,"created_ms":clock::latest_ms()});
    let path = pin_dir(&root)?.join(format!("{pin_id}.json"));
    ensure!(!path.exists(), "pin already exists");
    archive::atomic_write(&root, &path, &archive::canonical_json(&pin)?)?;
    Ok(pin)
}
pub fn release(root: &Path, id: &str) -> Result<()> {
    storage::ensure_replay_root(root)?;
    ensure!(token(id), "invalid pin ID");
    let root = root.canonicalize()?;
    let _lock = lock(&root, Duration::from_secs(5))?;
    let db = storage::open_readonly(&root)?;
    db.execute_batch("BEGIN")?;
    let known = manifests(&root, &db)?
        .into_iter()
        .map(|m| m.snapshot_id)
        .collect();
    let listed = pins(&root, &known)?;
    ensure!(
        listed.iter().any(|v| v["pin_id"].as_str() == Some(id)),
        "unknown pin; no file removed"
    );
    fs::remove_file(pin_dir(&root)?.join(format!("{id}.json")))?;
    Ok(())
}

pub fn plan(root: &Path, cfg: &Config, now: i64) -> Result<Value> {
    storage::ensure_replay_root(root)?;
    let root = root.canonicalize()?;
    let _lock = lock(&root, Duration::from_secs(5))?;
    let db = storage::open_readonly(&root)?;
    db.execute_batch("BEGIN")?;
    let Some(current) = archive::current(&db)? else {
        return Ok(json!({"retirement_enabled":false,"reason":"no committed archive"}));
    };
    archive::verify_pointer(&root, &current)?;
    archive::verify_files(&root, &current)?;
    let snapshots = manifests(&root, &db)?;
    let known_ids = snapshots
        .iter()
        .map(|m| m.snapshot_id.clone())
        .collect::<BTreeSet<_>>();
    let mut protected = BTreeMap::<String, BTreeSet<String>>::new();
    let mut protect = |id: &str, reason: &str| {
        protected
            .entry(id.into())
            .or_default()
            .insert(reason.into());
    };
    protect(&current.snapshot_id, "current");
    if let Some(b) = current
        .legacy_preservation
        .as_ref()
        .and_then(|p| p["baseline_snapshot_id"].as_str())
    {
        ensure!(known_ids.contains(b), "migration baseline missing");
        protect(b, "migration_baseline");
    }
    for m in snapshots
        .iter()
        .take(cfg.storage.retirement_retain_recent as usize)
    {
        protect(&m.snapshot_id, "recent");
    }
    for m in &snapshots {
        if now.saturating_sub(m.created_ms)
            < i64::from(cfg.storage.retirement_min_age_days) * 86400000
        {
            protect(&m.snapshot_id, "minimum_age");
        }
    }
    for p in pins(&root, &known_ids)? {
        protect(p["snapshot_id"].as_str().unwrap(), "reader_pin");
    }
    let mut known = BTreeMap::<String, Value>::new();
    let mut retained = BTreeSet::new();
    for m in &snapshots {
        for f in files(m)? {
            let rel = f["path"]
                .as_str()
                .context("missing catalog path")?
                .to_owned();
            managed(&root, &rel)?;
            if let Some(old) = known.get(&rel) {
                ensure!(
                    old["sha256"] == f["sha256"] && old["size_bytes"] == f["size_bytes"],
                    "immutable file has conflicting catalog hashes/sizes"
                );
            }
            known.insert(rel.clone(), f);
            if protected.contains_key(&m.snapshot_id) {
                retained.insert(rel);
            }
        }
    }
    let candidates = known
        .into_iter()
        .filter(|(p, _)| !retained.contains(p))
        .map(|(_, f)| f)
        .collect::<Vec<_>>();
    let bytes = candidates
        .iter()
        .map(|f| f["size_bytes"].as_u64().context("missing file size"))
        .collect::<Result<Vec<_>>>()?
        .iter()
        .sum::<u64>();
    let candidate_snapshots = known_ids
        .into_iter()
        .filter(|id| !protected.contains_key(id))
        .collect::<Vec<_>>();
    Ok(
        json!({"retirement_enabled":false,"reason":"independent backup and controlled cutover required","current_snapshot_id":current.snapshot_id,"protected_snapshots":protected,"candidate_snapshots":candidate_snapshots,"candidate_files":candidates,"candidate_bytes":bytes}),
    )
}
