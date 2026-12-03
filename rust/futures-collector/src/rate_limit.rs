//! Restart-safe weighted budgets with Python-compatible event JSON and lock
//! names. The experimental service uses only its isolated root's rate directory.
use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use std::{
    fs::{self, File, OpenOptions},
    io::Write,
    path::{Path, PathBuf},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

#[derive(Clone)]
pub struct PersistentLimiter {
    root: PathBuf,
    path: PathBuf,
    lock: PathBuf,
    capacity: u32,
    window: f64,
}
#[derive(Debug, Serialize, Deserialize)]
struct Event {
    id: String,
    time: f64,
    weight: u32,
}
#[derive(Debug, Serialize, Deserialize)]
struct State {
    capacity: u32,
    window_seconds: f64,
    events: Vec<Event>,
    blocked_until: f64,
}
struct Lock {
    path: PathBuf,
    _file: Option<File>,
}
impl Drop for Lock {
    fn drop(&mut self) {
        drop(self._file.take());
        let _ = fs::remove_file(&self.path);
    }
}
fn epoch() -> Result<f64> {
    Ok(SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs_f64())
}
impl PersistentLimiter {
    pub fn new(root: &Path, key: &str, capacity: u32, window: Duration) -> Result<Self> {
        ensure!(
            capacity > 0
                && !window.is_zero()
                && key.bytes().all(|b| b.is_ascii_lowercase() || b == b'_'),
            "invalid persisted limiter settings"
        );
        let root = root.canonicalize()?;
        crate::storage::ensure_replay_root(&root)?;
        let dir = root.join("rate-limits");
        if !dir.exists() {
            fs::create_dir(&dir)?;
        }
        ensure!(
            dir.canonicalize()?.starts_with(&root)
                && !fs::symlink_metadata(&dir)?.file_type().is_symlink(),
            "unsafe persistent rate directory"
        );
        Ok(Self {
            root,
            path: dir.join(format!("{key}.json")),
            lock: dir.join(format!("{key}.json.lock")),
            capacity,
            window: window.as_secs_f64(),
        })
    }
    fn lock(&self) -> Result<Lock> {
        let limit = Instant::now() + Duration::from_secs(40);
        loop {
            match OpenOptions::new()
                .create_new(true)
                .write(true)
                .open(&self.lock)
            {
                Ok(mut f) => {
                    f.write_all(format!("{}:rust", std::process::id()).as_bytes())?;
                    return Ok(Lock {
                        path: self.lock.clone(),
                        _file: Some(f),
                    });
                }
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                    if let Ok(m) = fs::symlink_metadata(&self.lock) {
                        ensure!(!m.file_type().is_symlink(), "unsafe rate limit lock");
                        if m.modified()?
                            .elapsed()
                            .is_ok_and(|age| age > Duration::from_secs(30))
                        {
                            let _ = fs::remove_file(&self.lock);
                        }
                    }
                    ensure!(Instant::now() < limit, "rate limit lock timed out");
                    std::thread::sleep(Duration::from_millis(10));
                }
                Err(e) => return Err(e.into()),
            }
        }
    }
    fn update<T>(&self, f: impl FnOnce(&mut State, f64) -> Result<T>) -> Result<T> {
        let _lock = self.lock()?;
        let now = epoch()?;
        let mut state = match fs::read(&self.path) {
            Ok(data) => {
                ensure!(
                    !fs::symlink_metadata(&self.path)?.file_type().is_symlink(),
                    "unsafe rate state path"
                );
                serde_json::from_slice::<State>(&data)
                    .context("invalid persisted rate state; refusing to reset budget")?
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => State {
                capacity: self.capacity,
                window_seconds: self.window,
                events: vec![],
                blocked_until: 0.,
            },
            Err(e) => return Err(e.into()),
        };
        // Preserve existing detail-request history when upgrading the buffer.
        let widening_mexc_detail = self.path.file_name().and_then(|n| n.to_str())
            == Some("mexc_contract_detail.json")
            && state.window_seconds == 5.
            && self.window == Duration::from_millis(5883).as_secs_f64();
        ensure!(
            state.capacity > 0
                && (state.window_seconds == self.window || widening_mexc_detail)
                && state.blocked_until.is_finite(),
            "invalid shared budget metadata"
        );
        ensure!(
            state.events.iter().all(|e| e.weight > 0
                && e.time.is_finite()
                && e.time >= 0.
                && e.time <= now + self.window
                && !e.id.is_empty()),
            "invalid rate events or wall clock moved backwards"
        );
        state.events.retain(|e| now - e.time < self.window);
        state.events.sort_by(|a, b| a.time.total_cmp(&b.time));
        state.capacity = self.capacity;
        state.window_seconds = self.window;
        let out = f(&mut state, now)?;
        crate::archive::atomic_write(
            &self.root,
            &self.path,
            &crate::archive::canonical_json(&state)?,
        )?;
        Ok(out)
    }
    pub async fn reserve(&self, weight: u32) -> Result<String> {
        ensure!(
            weight > 0 && weight <= self.capacity,
            "invalid reservation weight"
        );
        let id = uuid::Uuid::new_v4().simple().to_string();
        loop {
            let this = self.clone();
            let id2 = id.clone();
            let wait = tokio::task::spawn_blocking(move || {
                this.update(|state, now| {
                    if state.blocked_until > now {
                        return Ok(Some(state.blocked_until - now));
                    }
                    let used = state
                        .events
                        .iter()
                        .map(|e| u64::from(e.weight))
                        .sum::<u64>();
                    let cap = u64::from(this.capacity);
                    if used + u64::from(weight) <= cap {
                        state.events.push(Event {
                            id: id2,
                            time: now,
                            weight,
                        });
                        return Ok(None);
                    }
                    let required = used + u64::from(weight) - cap;
                    let mut expiring = 0;
                    for event in &state.events {
                        expiring += u64::from(event.weight);
                        if expiring >= required {
                            return Ok(Some((event.time + this.window - now).max(0.)));
                        }
                    }
                    Ok(Some(this.window))
                })
            })
            .await??;
            if let Some(wait) = wait {
                tokio::time::sleep(Duration::from_secs_f64(wait.max(0.01))).await
            } else {
                return Ok(id);
            }
        }
    }
    pub async fn reduce(&self, id: &str, weight: u32) -> Result<()> {
        ensure!(weight > 0, "invalid refund weight");
        let clone = self.clone();
        let id = id.to_string();
        tokio::task::spawn_blocking(move || {
            clone.update(|state, _| {
                if let Some(event) = state.events.iter_mut().find(|e| e.id == id) {
                    ensure!(
                        weight <= event.weight,
                        "refund would increase reserved weight"
                    );
                    event.weight = weight
                }
                Ok(())
            })
        })
        .await?
    }
    pub async fn cooldown(&self, duration: Duration) -> Result<()> {
        let clone = self.clone();
        tokio::task::spawn_blocking(move || {
            clone.update(|state, now| {
                state.blocked_until = state.blocked_until.max(now + duration.as_secs_f64());
                Ok(())
            })
        })
        .await?
    }
}
