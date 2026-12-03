//! Verified offline replay backup and non-overwriting restore. Hold the sole
//! writer and downloader retirement locks while making an independent copy.
use crate::{
    archive, clock, retirement,
    storage::{self, Store},
};
use anyhow::{Context, Result, ensure};
use rusqlite::{Connection, backup::Backup};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, File, OpenOptions},
    io::Write,
    path::{Component, Path, PathBuf},
    time::Duration,
};

const MANIFEST: &str = "backup_manifest.json";
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct BackupFile {
    pub path: String,
    pub size_bytes: u64,
    pub sha256: String,
}
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct BackupManifest {
    pub backup_version: u32,
    pub created_ms: i64,
    pub current_snapshot_id: String,
    pub high_water_revision: i64,
    pub snapshot_count: usize,
    pub files: Vec<BackupFile>,
}

fn check_db(db: &Connection) -> Result<()> {
    let integrity: String = db.query_row("PRAGMA integrity_check", [], |r| r.get(0))?;
    ensure!(
        integrity == "ok",
        "SQLite integrity check failed: {integrity}"
    );
    let mut stmt = db.prepare("PRAGMA foreign_key_check")?;
    ensure!(
        stmt.query([])?.next()?.is_none(),
        "SQLite foreign key check failed"
    );
    ensure!(
        db.query_row("SELECT count(*) FROM migration_state", [], |r| r
            .get::<_, i64>(0))?
            == 0,
        "backup is not an isolated replay catalog"
    );
    Ok(())
}
fn checked_path(root: &Path, rel: &str) -> Result<PathBuf> {
    let p = Path::new(rel);
    ensure!(
        !rel.contains(['\\', ':'])
            && !rel.is_empty()
            && p.components().all(|c| matches!(c, Component::Normal(_))),
        "unsafe backup path"
    );
    let root = root.canonicalize()?;
    let path = root.join(p);
    ensure!(
        path.is_file()
            && !fs::symlink_metadata(&path)?.file_type().is_symlink()
            && path.canonicalize()?.starts_with(&root),
        "missing or unsafe backup file: {rel}"
    );
    Ok(path)
}
fn info(root: &Path, rel: &str) -> Result<BackupFile> {
    let p = checked_path(root, rel)?;
    Ok(BackupFile {
        path: rel.into(),
        size_bytes: p.metadata()?.len(),
        sha256: archive::sha256_file(&p)?,
    })
}
fn inventory(root: &Path, db: &Connection) -> Result<(archive::Manifest, usize, BTreeSet<String>)> {
    check_db(db)?;
    let current = archive::verify_current(root, db)?;
    let snapshots = retirement::manifests(root, db)?;
    let known = snapshots
        .iter()
        .map(|m| m.snapshot_id.clone())
        .collect::<BTreeSet<_>>();
    ensure!(
        known.contains(&current.snapshot_id),
        "missing current snapshot"
    );
    if let Some(id) = current
        .legacy_preservation
        .as_ref()
        .and_then(|p| p["baseline_snapshot_id"].as_str())
    {
        ensure!(known.contains(id), "missing migration baseline");
    }
    let mut paths = BTreeSet::from([
        "metadata/state.sqlite".into(),
        "metadata/published_manifest.json".into(),
    ]);
    let mut identities = BTreeMap::new();
    for m in &snapshots {
        archive::verify_files(root, m)?;
        paths.insert(format!("metadata/snapshots/{}.json", m.snapshot_id));
        for f in retirement::files(m)? {
            let rel = f["path"]
                .as_str()
                .context("missing catalog path")?
                .to_owned();
            retirement::managed(root, &rel)?;
            let sig = (f["sha256"].clone(), f["size_bytes"].clone());
            if let Some(old) = identities.insert(rel.clone(), sig.clone()) {
                ensure!(old == sig, "immutable file identity conflict");
            }
            paths.insert(rel);
        }
    }
    for p in retirement::pins(root, &known)? {
        paths.insert(format!(
            "metadata/snapshot_pins/{}.json",
            p["pin_id"].as_str().unwrap()
        ));
    }
    for key in [
        "bybit",
        "bitget",
        "mexc",
        "hyperliquid",
        "mexc_contract_detail",
    ] {
        let rel = format!("rate-limits/{key}.json");
        if root.join(&rel).exists() {
            let p = checked_path(root, &rel)?;
            let v: Value = serde_json::from_slice(&fs::read(p)?)?;
            ensure!(v.is_object(), "malformed rate-limit state");
            paths.insert(rel);
        }
    }
    Ok((current, snapshots.len(), paths))
}
fn new_destination(source: &Path, dest: &Path) -> Result<PathBuf> {
    let abs = if dest.is_absolute() {
        dest.to_owned()
    } else {
        std::env::current_dir()?.join(dest)
    };
    let name = abs.file_name().context("missing backup destination name")?;
    let parent = abs
        .parent()
        .context("missing backup destination parent")?
        .canonicalize()?;
    let path = parent.join(name);
    let source = source.canonicalize()?;
    ensure!(
        !path.exists() && !path.starts_with(&source) && !source.starts_with(&path),
        "destination must be new and separate from source"
    );
    Ok(path)
}
fn copy(root: &Path, target: &Path, rel: &str) -> Result<()> {
    let source = checked_path(root, rel)?;
    let dest = target.join(Path::new(rel));
    fs::create_dir_all(dest.parent().context("missing destination parent")?)?;
    let mut input = File::open(source)?;
    let mut output = OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(&dest)?;
    std::io::copy(&mut input, &mut output)?;
    output.sync_all()?;
    Ok(())
}
fn finish(temp: tempfile::TempDir, dest: &Path) -> Result<()> {
    ensure!(!dest.exists(), "destination created during operation");
    // The files have already been flushed. Persist their directory entries
    // from the leaves upward before exposing the final directory on Unix.
    #[cfg(unix)]
    fn sync_directories(path: &Path) -> Result<()> {
        for entry in fs::read_dir(path)? {
            let entry = entry?;
            if entry.file_type()?.is_dir() {
                sync_directories(&entry.path())?;
            }
        }
        File::open(path)?.sync_all()?;
        Ok(())
    }
    #[cfg(unix)]
    sync_directories(temp.path())?;
    let path = temp.keep();
    fs::rename(&path, dest)
        .with_context(|| format!("verified copy remains at {}", path.display()))?;
    #[cfg(unix)]
    File::open(dest.parent().unwrap())?.sync_all()?;
    Ok(())
}
fn write_manifest(root: &Path, m: &BackupManifest) -> Result<()> {
    let mut f = OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(root.join(MANIFEST))?;
    f.write_all(&archive::canonical_json(m)?)?;
    f.sync_all()?;
    Ok(())
}

pub fn create(store: &Store, dest: &Path) -> Result<BackupManifest> {
    storage::ensure_replay_root(&store.root)?;
    let dest = new_destination(&store.root, dest)?;
    let _lock = retirement::lock(&store.root, Duration::from_secs(5))?;
    let (current, count, paths) = inventory(&store.root, store.conn())?;
    let needed = paths
        .iter()
        .map(|p| checked_path(&store.root, p).and_then(|f| Ok(f.metadata()?.len())))
        .collect::<Result<Vec<_>>>()?
        .iter()
        .sum::<u64>();
    ensure!(
        fs2::available_space(dest.parent().unwrap())? > needed.saturating_add(64 * 1024 * 1024),
        "insufficient backup disk space"
    );
    let temp = tempfile::Builder::new()
        .prefix("rust-backup-")
        .tempdir_in(dest.parent().unwrap())?;
    let target = temp.path();
    fs::create_dir_all(target.join("metadata"))?;
    // SQLite online backup copies a consistent logical DB including committed
    // WAL data, rather than copying a changing .sqlite/.wal/shm byte set.
    {
        let mut db = Connection::open(target.join("metadata/state.sqlite"))?;
        let backup = Backup::new(store.conn(), &mut db)?;
        backup.run_to_completion(128, Duration::from_millis(5), None)?;
        drop(backup);
        db.execute_batch("PRAGMA journal_mode=DELETE; PRAGMA synchronous=FULL;")?;
        check_db(&db)?;
    }
    OpenOptions::new()
        .read(true)
        .write(true)
        .open(target.join("metadata/state.sqlite"))?
        .sync_all()?;
    for rel in &paths {
        if rel != "metadata/state.sqlite" {
            copy(&store.root, target, rel)?;
        }
    }
    let manifest = BackupManifest {
        backup_version: 1,
        created_ms: clock::latest_ms(),
        current_snapshot_id: current.snapshot_id,
        high_water_revision: current.high_water_revision,
        snapshot_count: count,
        files: paths
            .iter()
            .map(|p| info(target, p))
            .collect::<Result<_>>()?,
    };
    write_manifest(target, &manifest)?;
    verify(target)?;
    finish(temp, &dest)?;
    Ok(manifest)
}
pub fn verify(root: &Path) -> Result<BackupManifest> {
    let root = root.canonicalize()?;
    for rel in [
        storage::MARKER,
        "metadata/state.sqlite-wal",
        "metadata/state.sqlite-shm",
        "metadata/state.sqlite-journal",
    ] {
        ensure!(
            !root.join(rel).exists(),
            "unexpected writable state in backup: {rel}"
        );
    }
    let m: BackupManifest = serde_json::from_slice(&fs::read(checked_path(&root, MANIFEST)?)?)?;
    ensure!(m.backup_version == 1, "unsupported backup version");
    let mut paths = BTreeSet::new();
    for f in &m.files {
        ensure!(paths.insert(f.path.clone()), "duplicate backup path");
        ensure!(
            info(&root, &f.path)? == *f,
            "backup checksum/size mismatch: {}",
            f.path
        );
    }
    let db = storage::open_readonly(&root)?;
    let (current, count, expected) = inventory(&root, &db)?;
    ensure!(
        paths == expected
            && m.current_snapshot_id == current.snapshot_id
            && m.high_water_revision == current.high_water_revision
            && m.snapshot_count == count,
        "backup inventory/catalog discrepancy"
    );
    Ok(m)
}
pub fn restore(source: &Path, dest: &Path) -> Result<Value> {
    let source = source.canonicalize()?;
    let manifest = verify(&source)?;
    let dest = new_destination(&source, dest)?;
    let needed = manifest.files.iter().map(|f| f.size_bytes).sum::<u64>();
    ensure!(
        fs2::available_space(dest.parent().unwrap())? > needed.saturating_add(64 * 1024 * 1024),
        "insufficient restore space"
    );
    let temp = tempfile::Builder::new()
        .prefix("rust-restore-")
        .tempdir_in(dest.parent().unwrap())?;
    for f in &manifest.files {
        copy(&source, temp.path(), &f.path)?;
        ensure!(
            info(temp.path(), &f.path)? == *f,
            "restored file checksum mismatch"
        );
    }
    let db = storage::open_readonly(temp.path())?;
    let (current, count, expected) = inventory(temp.path(), &db)?;
    ensure!(
        current.snapshot_id == manifest.current_snapshot_id
            && count == manifest.snapshot_count
            && expected == manifest.files.iter().map(|f| f.path.clone()).collect(),
        "restored catalog differs"
    );
    drop(db);
    let mut marker = OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(temp.path().join(storage::MARKER))?;
    marker.write_all(storage::MARKER_BYTES)?;
    marker.sync_all()?;
    drop(marker);
    storage::ensure_replay_root(temp.path())?;
    finish(temp, &dest)?;
    Ok(
        json!({"state":"restored_verified","root":dest,"snapshot_id":current.snapshot_id,"snapshot_count":count,"files":manifest.files.len(),"high_water_revision":current.high_water_revision}),
    )
}
