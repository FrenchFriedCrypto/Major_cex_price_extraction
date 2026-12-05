use crate::models::{Exchange, Interval};
use anyhow::{Context, Result, ensure};
use chrono::{NaiveDate, NaiveTime};
use chrono_tz::Tz;
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::{Path, PathBuf},
};

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
pub struct Config {
    pub collector: Collector,
    pub market_discovery: Discovery,
    pub storage: Storage,
    pub scheduling: Scheduling,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Collector {
    pub exchanges: Vec<Exchange>,
    pub intervals: Vec<Interval>,
    pub settlement_delay_seconds: u32,
}
impl Default for Collector {
    fn default() -> Self {
        Self {
            exchanges: vec![
                Exchange::Bybit,
                Exchange::Mexc,
                Exchange::Bitget,
                Exchange::Hyperliquid,
            ],
            intervals: vec![Interval::M5, Interval::H4],
            settlement_delay_seconds: 30,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Discovery {
    pub timezone: String,
    pub refresh_time: String,
    pub retry_seconds: u32,
    pub max_universe_change_percent: u32,
    pub max_workers: u32,
}
impl Default for Discovery {
    fn default() -> Self {
        Self {
            timezone: "Asia/Kuala_Lumpur".into(),
            refresh_time: "08:00".into(),
            retry_seconds: 300,
            max_universe_change_percent: 20,
            max_workers: 3,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Storage {
    pub data_directory: PathBuf,
    pub daily_publication_time: String,
    pub monthly_consolidation_time: String,
    pub compression_level: u32,
    pub row_group_rows: u32,
    pub max_file_rows: u32,
    pub archive_memory_mib: u32,
    pub archive_threads: u32,
    pub min_free_mib: u32,
    pub maintenance_poll_seconds: u32,
    pub retirement_min_age_days: u32,
    pub retirement_retain_recent: u32,
    pub hot_5m_hours: u32,
    pub hot_4h_hours: u32,
    pub hot_other_hours: u32,
}
impl Default for Storage {
    fn default() -> Self {
        Self {
            data_directory: PathBuf::new(),
            daily_publication_time: "03:00".into(),
            monthly_consolidation_time: "09:00".into(),
            compression_level: 3,
            row_group_rows: 122880,
            max_file_rows: 4915200,
            archive_memory_mib: 1024,
            archive_threads: 2,
            min_free_mib: 1024,
            maintenance_poll_seconds: 30,
            retirement_min_age_days: 7,
            retirement_retain_recent: 2,
            hot_5m_hours: 48,
            hot_4h_hours: 168,
            hot_other_hours: 168,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Scheduling {
    pub history_start_date: String,
    pub poll_milliseconds: u32,
    pub five_minute_live_cadence_seconds: u32,
    pub live_window_candles: u32,
    pub four_hour_stagger_seconds: u32,
    pub four_hour_overdue_seconds: u32,
    pub five_minute_priority_burst: u32,
    pub background_worker_limit: u32,
    pub retry_base_seconds: u32,
    pub retry_max_seconds: u32,
    pub empty_retry_seconds: u32,
    pub terminal_retry_seconds: u32,
    pub revision_candles: u32,
    pub revision_cadence_seconds: u32,
    pub repair_enabled: bool,
    pub backfill_enabled: bool,
    pub revision_enabled: bool,
    pub month_end_grace_seconds: u32,
    pub audit_enabled: bool,
    pub audit_cadence_seconds: u32,
    pub audit_partitions_per_job: u32,
    pub audit_series_per_job: u32,
    pub workers: BTreeMap<Exchange, u32>,
    pub rate_budgets: BTreeMap<Exchange, u32>,
    pub batch_candles: BTreeMap<Exchange, u32>,
}
impl Default for Scheduling {
    fn default() -> Self {
        Self {
            history_start_date: "2023-01-01".into(),
            poll_milliseconds: 100,
            // Configs shared with the Python collector retain per-bar cadence
            // unless they explicitly opt into Rust's grouped live requests.
            five_minute_live_cadence_seconds: 300,
            live_window_candles: 2,
            four_hour_stagger_seconds: 900,
            four_hour_overdue_seconds: 600,
            five_minute_priority_burst: 20,
            background_worker_limit: 3,
            retry_base_seconds: 5,
            retry_max_seconds: 3600,
            empty_retry_seconds: 1800,
            terminal_retry_seconds: 300,
            revision_candles: 12,
            revision_cadence_seconds: 14400,
            repair_enabled: true,
            backfill_enabled: true,
            revision_enabled: true,
            month_end_grace_seconds: 1800,
            audit_enabled: true,
            audit_cadence_seconds: 604800,
            audit_partitions_per_job: 8,
            audit_series_per_job: 128,
            workers: Exchange::ALL
                .into_iter()
                .map(|e| (e, e.workers()))
                .collect(),
            rate_budgets: Exchange::ALL
                .into_iter()
                .map(|e| (e, e.default_rate()))
                .collect(),
            batch_candles: Exchange::ALL
                .into_iter()
                .map(|e| (e, e.max_batch()))
                .collect(),
        }
    }
}

fn range(name: &str, num: u32, min: u32, max: u32) -> Result<()> {
    ensure!(
        (min..=max).contains(&num),
        "{name} must be in [{min}, {max}]"
    );
    Ok(())
}
pub fn parse_clock(s: &str) -> Result<NaiveTime> {
    ensure!(
        s.len() == 5 && s.as_bytes()[2] == b':',
        "clock must be HH:MM"
    );
    Ok(NaiveTime::parse_from_str(s, "%H:%M")?)
}
impl Config {
    pub fn load(path: &Path, root: Option<&Path>) -> Result<Self> {
        let mut c: Self =
            toml::from_str(&fs::read_to_string(path).context("read collector TOML")?)?;
        if let Some(root) = root {
            c.storage.data_directory = root.to_path_buf();
        }
        ensure!(
            !c.storage.data_directory.as_os_str().is_empty(),
            "storage.data_directory required"
        );
        if !c.storage.data_directory.is_absolute() {
            let base = if root.is_some() {
                std::env::current_dir()?
            } else {
                path.canonicalize()?
                    .parent()
                    .context("config parent missing")?
                    .to_owned()
            };
            c.storage.data_directory = base.join(&c.storage.data_directory)
        }
        c.validate()?;
        Ok(c)
    }
    pub fn timezone(&self) -> Result<Tz> {
        self.market_discovery
            .timezone
            .parse()
            .map_err(|_| anyhow::anyhow!("unknown timezone"))
    }
    pub fn history_start_ms(&self) -> Result<i64> {
        let d = NaiveDate::parse_from_str(&self.scheduling.history_start_date, "%Y-%m-%d")?;
        ensure!(
            d >= NaiveDate::from_ymd_opt(1970, 1, 1).unwrap(),
            "history start before Unix epoch"
        );
        Ok(d.and_hms_opt(0, 0, 0).unwrap().and_utc().timestamp_millis())
    }
    pub fn validate(&mut self) -> Result<()> {
        let c = &self.collector;
        ensure!(
            !c.exchanges.is_empty() && !c.intervals.is_empty(),
            "empty collector scope"
        );
        ensure!(
            c.exchanges.iter().collect::<BTreeSet<_>>().len() == c.exchanges.len()
                && c.intervals.iter().collect::<BTreeSet<_>>().len() == c.intervals.len(),
            "duplicate collector scope"
        );
        for &e in &c.exchanges {
            for &i in &c.intervals {
                ensure!(e.native(i), "{e} does not support {i}");
            }
        }
        range("settlement delay", c.settlement_delay_seconds, 30, 3600)?;
        self.timezone()?;
        self.history_start_ms()?;
        let d = &self.market_discovery;
        parse_clock(&d.refresh_time)?;
        range("discovery retry", d.retry_seconds, 5, 86400)?;
        range("universe change", d.max_universe_change_percent, 1, 100)?;
        range("discovery workers", d.max_workers, 1, 3)?;
        let s = &self.storage;
        parse_clock(&s.daily_publication_time)?;
        parse_clock(&s.monthly_consolidation_time)?;
        for (name, val, min, max) in [
            ("compression", s.compression_level, 1, 22),
            ("row group", s.row_group_rows, 1, 1000000),
            ("file rows", s.max_file_rows, s.row_group_rows, 50000000),
            ("archive memory", s.archive_memory_mib, 128, 65536),
            ("archive threads", s.archive_threads, 1, 16),
            ("disk reserve", s.min_free_mib, 0, 1048576),
            ("maintenance poll", s.maintenance_poll_seconds, 1, 3600),
            ("retirement age", s.retirement_min_age_days, 1, 3650),
            ("retirement count", s.retirement_retain_recent, 1, 1000),
            ("hot 5m", s.hot_5m_hours, 1, 8760),
            ("hot 4h", s.hot_4h_hours, 4, 8760),
            ("hot other", s.hot_other_hours, 1, 8760),
        ] {
            range(name, val, min, max)?;
        }
        let x = &mut self.scheduling;
        for e in Exchange::ALL {
            range("workers", *x.workers.entry(e).or_insert(e.workers()), 1, 16)?;
            range(
                "rate budget",
                *x.rate_budgets.entry(e).or_insert(e.default_rate()),
                if e == Exchange::Hyperliquid { 104 } else { 1 },
                e.max_rate(),
            )?;
            range(
                "batch candles",
                *x.batch_candles.entry(e).or_insert(e.max_batch()),
                1,
                e.max_batch(),
            )?;
        }
        for (name, val, min, max) in [
            ("poll", x.poll_milliseconds, 10, 5000),
            (
                "5m live cadence",
                x.five_minute_live_cadence_seconds,
                300,
                3600,
            ),
            ("live window", x.live_window_candles, 1, 20),
            ("stagger", x.four_hour_stagger_seconds, 0, 3600),
            ("4h overdue", x.four_hour_overdue_seconds, 0, 86400),
            ("priority burst", x.five_minute_priority_burst, 1, 1000),
            ("background workers", x.background_worker_limit, 1, 15),
            ("retry base", x.retry_base_seconds, 1, 3600),
            (
                "retry max",
                x.retry_max_seconds,
                x.retry_base_seconds,
                86400,
            ),
            (
                "empty retry",
                x.empty_retry_seconds,
                x.retry_base_seconds,
                x.retry_max_seconds,
            ),
            (
                "terminal retry",
                x.terminal_retry_seconds,
                x.retry_base_seconds,
                x.retry_max_seconds,
            ),
            ("revision candles", x.revision_candles, 1, 500),
            ("revision cadence", x.revision_cadence_seconds, 60, 604800),
            ("month end grace", x.month_end_grace_seconds, 0, 86400),
            ("audit cadence", x.audit_cadence_seconds, 60, 2592000),
            ("audit partitions", x.audit_partitions_per_job, 1, 1000),
            ("audit series", x.audit_series_per_job, 1, 10000),
        ] {
            range(name, val, min, max)?;
        }
        let cadence = x.five_minute_live_cadence_seconds;
        ensure!(
            cadence % 300 == 0 && 3600 % cadence == 0,
            "5m live cadence must be a multiple of 300 seconds dividing one hour"
        );
        if c.intervals.contains(&Interval::M5) {
            for e in &c.exchanges {
                ensure!(
                    x.batch_candles[e] >= cadence / 300,
                    "{e} batch limit must hold one full 5m live group"
                );
            }
        }
        Ok(())
    }
    pub fn live_target(&self, i: Interval, now: i64) -> Result<i64> {
        let settled = crate::clock::settled(i, now, self.delay_ms())?;
        if i != Interval::M5 {
            return Ok(settled);
        }
        let cadence_ms = i64::from(self.scheduling.five_minute_live_cadence_seconds) * 1000;
        ensure!(cadence_ms > 0, "invalid 5m live cadence");
        settled
            .checked_sub(settled.rem_euclid(cadence_ms))
            .context("live target underflow")
    }
    pub fn live_group_candles(&self, i: Interval) -> u32 {
        if i == Interval::M5 {
            self.scheduling.five_minute_live_cadence_seconds / 300
        } else {
            1
        }
    }
    pub fn live_batch_candles(&self, e: Exchange, i: Interval) -> u32 {
        (self.live_group_candles(i) + self.scheduling.live_window_candles - 1)
            .min(self.batch_limit(e, i))
    }
    pub fn batch_limit(&self, e: Exchange, i: Interval) -> u32 {
        let configured = self.scheduling.batch_candles[&e];
        if e == Exchange::Bitget {
            configured.min(if i == Interval::Month {
                2
            } else {
                ((90 * 86_400_000_i64 / i.millis() - 1).max(1)) as u32
            })
        } else {
            configured
        }
    }
    pub fn delay_ms(&self) -> i64 {
        i64::from(self.collector.settlement_delay_seconds) * 1000
    }
}
