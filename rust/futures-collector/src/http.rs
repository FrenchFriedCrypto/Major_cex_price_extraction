//! One pooled HTTP client and one weighted rolling budget per exchange.
//! Live requests require the explicitly experimental isolated collector command.
use crate::{
    config::Config,
    exchanges::{self, RequestSpec},
    models::{Exchange, FetchOutcome, Job, Market},
    rate_limit::PersistentLimiter,
};
use anyhow::{Context, Result, ensure};
use reqwest::Client;
use serde::Serialize;
use serde_json::Value;
use std::{
    collections::{BTreeMap, VecDeque},
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::sync::{Mutex, Semaphore};

#[derive(Debug)]
struct Reservation {
    id: u64,
    at: Instant,
    weight: u32,
}
#[derive(Debug)]
struct State {
    entries: VecDeque<Reservation>,
    blocked_until: Instant,
    next_id: u64,
}
#[derive(Debug)]
pub struct Limiter {
    capacity: u32,
    window: Duration,
    state: Mutex<State>,
}
impl Limiter {
    pub fn new(capacity: u32, window: Duration) -> Self {
        Self {
            capacity,
            window,
            state: Mutex::new(State {
                entries: VecDeque::new(),
                blocked_until: Instant::now(),
                next_id: 0,
            }),
        }
    }
    pub async fn reserve(&self, weight: u32) -> Result<u64> {
        ensure!(
            weight > 0 && weight <= self.capacity,
            "invalid reservation weight"
        );
        loop {
            let wait = {
                let mut s = self.state.lock().await;
                let now = Instant::now();
                while s
                    .entries
                    .front()
                    .is_some_and(|e| now.duration_since(e.at) >= self.window)
                {
                    s.entries.pop_front();
                }
                let used = s.entries.iter().map(|e| u64::from(e.weight)).sum::<u64>();
                if now >= s.blocked_until && used + u64::from(weight) <= u64::from(self.capacity) {
                    let id = s.next_id;
                    s.next_id = s.next_id.wrapping_add(1);
                    s.entries.push_back(Reservation {
                        id,
                        at: now,
                        weight,
                    });
                    return Ok(id);
                }
                let expiry = s.entries.front().map(|e| e.at + self.window).unwrap_or(now);
                std::cmp::max(s.blocked_until, expiry)
                    .saturating_duration_since(now)
                    .max(Duration::from_millis(1))
            };
            tokio::time::sleep(wait).await;
        }
    }
    pub async fn reduce(&self, id: u64, weight: u32) {
        let mut s = self.state.lock().await;
        if let Some(r) = s.entries.iter_mut().find(|e| e.id == id) {
            r.weight = r.weight.min(weight)
        }
    }
    pub async fn cooldown(&self, d: Duration) {
        let mut s = self.state.lock().await;
        s.blocked_until = s.blocked_until.max(Instant::now() + d)
    }
}

pub struct HttpPool {
    client: Client,
    limits: BTreeMap<Exchange, PersistentLimiter>,
    workers: BTreeMap<Exchange, Arc<Semaphore>>,
    mexc_detail: PersistentLimiter,
}
#[derive(Debug)]
pub enum RequestFailure {
    Retryable(String),
    Terminal(String),
}
#[derive(Debug, Serialize)]
pub struct WireOutcome {
    pub status: &'static str,
    pub value: Option<Value>,
    pub cooldown_seconds: f64,
    pub reason: String,
}
pub fn retry_after(value: Option<&str>, now_ms: i64) -> Option<f64> {
    let s = value?.trim();
    if let Ok(x) = s.parse::<f64>() {
        return x.is_finite().then(|| x.max(0.));
    }
    chrono::DateTime::parse_from_rfc2822(s)
        .ok()
        .map(|x| ((x.timestamp_millis() - now_ms) as f64 / 1000.).max(0.))
}
/// The durable scheduler, rather than a blocking HTTP worker, retries a
/// failed window. Classification agrees with the Python request layer;
/// provider retry-after is also persisted to prevent premature retries.
pub fn classify_response(
    exchange: Exchange,
    status: Option<u16>,
    body: &str,
    header: Option<&str>,
    now_ms: i64,
) -> WireOutcome {
    let failure = |status, cooldown_seconds, reason: String| WireOutcome {
        status,
        value: None,
        cooldown_seconds,
        reason,
    };
    let Some(code) = status else {
        return failure("retryable", 0., "transport failure".into());
    };
    let retry = retry_after(header, now_ms);
    if code == 403 && exchange == Exchange::Bybit {
        return failure(
            "retryable",
            retry.unwrap_or(600.).max(600.),
            "Bybit forbidden cooldown".into(),
        );
    }
    if matches!(code, 400 | 418 | 429) || code >= 500 {
        let default = if exchange == Exchange::Hyperliquid {
            6.
        } else {
            1.
        };
        let delay = if matches!(code, 418 | 429) {
            retry.unwrap_or(default)
        } else {
            retry.unwrap_or(0.)
        };
        return failure("retryable", delay, format!("HTTP {code}"));
    }
    if !(200..300).contains(&code) {
        return failure("terminal", 0., format!("HTTP {code}"));
    }
    let value = match serde_json::from_str::<Value>(body) {
        Ok(v) => v,
        Err(e) => return failure("retryable", 0., format!("malformed JSON: {e}")),
    };
    if exchange == Exchange::Bybit && value["retCode"].as_i64() == Some(10006) {
        return failure("retryable", 1., "Bybit rate limited".into());
    }
    WireOutcome {
        status: "success",
        value: Some(value),
        cooldown_seconds: 0.,
        reason: String::new(),
    }
}
impl HttpPool {
    pub fn new(config: &Config) -> Result<Self> {
        let client = Client::builder()
            .connect_timeout(Duration::from_secs(10))
            .timeout(Duration::from_secs(30))
            .pool_idle_timeout(Duration::from_secs(60))
            .redirect(reqwest::redirect::Policy::none())
            .build()?;
        Ok(Self {
            client,
            limits: Exchange::ALL
                .into_iter()
                .map(|e| -> Result<_> {
                    Ok((
                        e,
                        PersistentLimiter::new(
                            &config.storage.data_directory,
                            e.as_str(),
                            config.scheduling.rate_budgets[&e],
                            Duration::from_secs(if e == Exchange::Hyperliquid { 60 } else { 1 }),
                        )?,
                    ))
                })
                .collect::<Result<_>>()?,
            workers: Exchange::ALL
                .into_iter()
                .map(|e| {
                    (
                        e,
                        Arc::new(Semaphore::new(config.scheduling.workers[&e] as usize)),
                    )
                })
                .collect(),
            mexc_detail: PersistentLimiter::new(
                &config.storage.data_directory,
                "mexc_contract_detail",
                1,
                Duration::from_millis(5883), // ceil(5000 / 0.85)
            )?,
        })
    }
    pub async fn request(&self, r: &RequestSpec) -> std::result::Result<Value, RequestFailure> {
        let limiter = &self.limits[&r.exchange];
        let _permit = self.workers[&r.exchange]
            .acquire()
            .await
            .map_err(|e| RequestFailure::Retryable(e.to_string()))?;
        if r.detail_limit {
            self.mexc_detail
                .reserve(1)
                .await
                .map_err(|e| RequestFailure::Terminal(e.to_string()))?;
        }
        let token = limiter
            .reserve(r.weight)
            .await
            .map_err(|e| RequestFailure::Terminal(e.to_string()))?;
        let request = match &r.body {
            Some(body) => self.client.post(&r.url).json(body),
            None => self.client.get(&r.url).query(&r.query),
        };
        let response = request
            .send()
            .await
            .map_err(|e| RequestFailure::Retryable(e.to_string()))?;
        let status = response.status().as_u16();
        let retry = response
            .headers()
            .get("retry-after")
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned);
        let body = if (200..300).contains(&status) {
            response
                .text()
                .await
                .map_err(|e| RequestFailure::Retryable(e.to_string()))?
        } else {
            String::new()
        };
        let classified = classify_response(
            r.exchange,
            Some(status),
            &body,
            retry.as_deref(),
            crate::clock::latest_ms(),
        );
        if classified.cooldown_seconds > 0. {
            let delay = Duration::try_from_secs_f64(classified.cooldown_seconds)
                .map_err(|e| RequestFailure::Terminal(e.to_string()))?;
            limiter
                .cooldown(delay)
                .await
                .map_err(|e| RequestFailure::Retryable(e.to_string()))?;
            if r.detail_limit {
                self.mexc_detail
                    .cooldown(delay)
                    .await
                    .map_err(|e| RequestFailure::Retryable(e.to_string()))?;
            }
        }
        if classified.status == "retryable" {
            return Err(RequestFailure::Retryable(classified.reason));
        }
        if classified.status == "terminal" {
            return Err(RequestFailure::Terminal(classified.reason));
        }
        let value = classified
            .value
            .ok_or_else(|| RequestFailure::Retryable("missing decoded response".into()))?;
        if r.exchange == Exchange::Hyperliquid && r.weight == 104 {
            if let Some(rows) = value.as_array() {
                if rows.len() <= 5000 {
                    if let Err(err) = limiter
                        .reduce(&token, 20 + (rows.len() as u32).div_ceil(60))
                        .await
                    {
                        eprintln!("rate-limit refund deferred: {err}");
                    }
                }
            }
        }
        Ok(value)
    }
    pub async fn fetch(&self, config: &Config, job: &Job) -> FetchOutcome {
        let request = match exchanges::candle_request(
            config,
            job.exchange,
            &job.symbol,
            job.interval,
            job.span,
        ) {
            Ok(r) => r,
            Err(e) => {
                return FetchOutcome::TerminalFailure {
                    reason: e.to_string(),
                };
            }
        };
        match self.request(&request).await {
            Ok(v) if job.exchange == Exchange::Hyperliquid && v.is_null() => {
                FetchOutcome::RetryableFailure {
                    reason: "Hyperliquid request failed".into(),
                }
            }
            Ok(v) => match exchanges::parse_candle_window(
                job.exchange, &job.symbol, job.interval, job.span, &v,
            ) {
                Ok(rows) => FetchOutcome::Success { rows },
                Err(e) => FetchOutcome::TerminalFailure {
                    reason: e.to_string(),
                },
            },
            Err(RequestFailure::Retryable(reason)) => FetchOutcome::RetryableFailure { reason },
            // The Python Hyperliquid post_info adapter collapses a failed
            // transport to None; match its retryable window semantics.
            Err(RequestFailure::Terminal(reason)) if job.exchange == Exchange::Hyperliquid => {
                FetchOutcome::RetryableFailure { reason }
            }
            Err(RequestFailure::Terminal(reason)) => FetchOutcome::TerminalFailure { reason },
        }
    }
    pub async fn discover(&self, e: Exchange) -> Result<Vec<Market>> {
        let mut pages = Vec::new();
        let mut cursor = None::<String>;
        let mut visited = std::collections::BTreeSet::new();
        for _ in 0..1000 {
            let payload = self
                .request(&exchanges::discovery_request(e, cursor.as_deref()))
                .await
                .map_err(|err| anyhow::anyhow!("{err:?}"))?;
            let more = if e == Exchange::Bybit {
                let (_, next) = exchanges::bybit_page(&payload)?;
                if next.is_empty() {
                    None
                } else {
                    ensure!(visited.insert(next.to_owned()), "repeated Bybit cursor");
                    Some(next.to_owned())
                }
            } else {
                None
            };
            pages.push(payload);
            if more.is_none() {
                return exchanges::parse_discovery(e, &pages);
            }
            cursor = more;
        }
        Err(anyhow::anyhow!("discovery page limit exceeded")).context("incomplete market snapshot")
    }
}
