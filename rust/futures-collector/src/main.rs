use anyhow::{Context, Result, ensure};
use clap::{Parser, Subcommand};
use futures_collector::{
    api_probe, archive, audit, backup, clock,
    config::Config,
    exchanges, health,
    http::HttpPool,
    maintenance,
    models::{Exchange, Interval, Job, JobKind, Span},
    parity, retirement, scheduler, service,
    storage::{self, Store},
    validation,
};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    collections::BTreeSet,
    fs,
    path::{Path, PathBuf},
};

#[derive(Parser)]
#[command(about = "Rust futures-collector parity implementation (production writes disabled)")]
struct Cli {
    #[arg(long, default_value = "config.toml", global = true)]
    config: PathBuf,
    #[arg(long, global = true)]
    data_directory: Option<PathBuf>,
    #[command(subcommand)]
    command: Command,
}
#[derive(Subcommand)]
enum Command {
    CheckConfig,
    /// Replay provider response/failure fixtures without network or writes.
    ApiProbe {
        #[arg(long)]
        fixture: PathBuf,
    },
    /// Initialize a new empty Rust-only root without API activity.
    InitReplay,
    /// Read Python-compatible catalog without any publisher or network.
    Status,
    /// Check a committed snapshot's catalog, schema, pointer and file hashes.
    VerifySnapshot,
    /// Decode and fingerprint staged Parquet read-only; no source verification.
    FingerprintStage {
        #[arg(long)]
        dataset: Option<String>,
    },
    /// Deterministically replay recorded or synthetic provider responses.
    Replay {
        #[arg(long)]
        fixture: PathBuf,
        #[arg(long)]
        initialize: bool,
    },
    /// Read-only next-job planner against an already synchronized state.
    Plan {
        #[arg(long)]
        exchange: Exchange,
        #[arg(long)]
        now_ms: i64,
    },
    /// Explicit offline publication in an initialized Rust replay root.
    Publish {
        #[arg(long)]
        now_ms: Option<i64>,
    },
    /// Recover an interrupted catalog-to-pointer publication in a replay root.
    Recover,
    /// Evict only exactly verified, published old hot rows in a replay root.
    PruneHot {
        #[arg(long)]
        now_ms: Option<i64>,
    },
    /// Run one bounded rotating integrity audit and persist its cursor.
    AuditOnce {
        #[arg(long)]
        now_ms: Option<i64>,
    },
    /// Preview one bounded audit without writing or advancing its cursor.
    AuditPreview,
    /// Compute protected snapshots and retirement candidates (never deletes).
    RetirementPlan {
        #[arg(long)]
        now_ms: Option<i64>,
    },
    /// Create a persistent downloader-compatible pin for a retained snapshot.
    PinSnapshot {
        #[arg(long)]
        snapshot_id: Option<String>,
    },
    /// Explicitly release one known reader pin, leaving all archive files intact.
    ReleasePin {
        #[arg(long)]
        pin_id: String,
    },
    /// Create a verified independent backup of a stopped isolated replay root.
    Backup {
        #[arg(long)]
        destination: PathBuf,
    },
    /// Verify a self-contained backup, including historical snapshots/pins.
    VerifyBackup {
        #[arg(long)]
        backup: PathBuf,
    },
    /// Restore a verified backup to a new, separate isolated replay root.
    RestoreBackup {
        #[arg(long)]
        backup: PathBuf,
        #[arg(long)]
        destination: PathBuf,
    },
    /// Ask the running experimental service to publish a compatible snapshot.
    RequestSnapshot {
        #[arg(long, default_value_t = 120)]
        timeout_seconds: u64,
    },
    /// Experimental live service: never permitted on a Python data root.
    RunCollector {
        #[arg(long)]
        initialize: bool,
        #[arg(long)]
        experimental_live: bool,
    },
}
#[derive(Deserialize)]
struct Scenario {
    steps: Vec<Step>,
}
#[derive(Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
enum Step {
    Discover {
        exchange: Exchange,
        now_ms: i64,
        pages: Vec<Value>,
    },
    Sync {
        now_ms: i64,
    },
    Plan {
        exchange: Exchange,
        now_ms: i64,
        #[serde(default)]
        five_minute_streak: u32,
    },
    Candle {
        exchange: Exchange,
        symbol: String,
        interval: Interval,
        start_ms: i64,
        end_ms: i64,
        now_ms: i64,
        kind: JobKind,
        payload: Value,
    },
    Publish {
        now_ms: i64,
    },
}
fn active_job(
    store: &Store,
    exchange: Exchange,
    symbol: &str,
    interval: Interval,
    span: Span,
    kind: JobKind,
) -> Result<Job> {
    let m = storage::active_markets(store.conn(), exchange)?
        .into_iter()
        .find(|m| m.symbol == symbol)
        .context("no active market for replay symbol")?;
    Ok(Job {
        exchange,
        market_id: m.id,
        native_id: m.native_id,
        symbol: m.symbol,
        interval,
        span,
        kind,
    })
}
fn output(v: &impl serde::Serialize) -> Result<()> {
    println!("{}", serde_json::to_string_pretty(v)?);
    Ok(())
}
fn replay(store: &mut Store, cfg: &Config, fixture: &Path) -> Result<Value> {
    let s: Scenario = serde_json::from_slice(&fs::read(fixture)?)?;
    let mut events = Vec::new();
    for step in s.steps {
        match step {
            Step::Discover {
                exchange,
                now_ms,
                pages,
            } => {
                ensure!(
                    cfg.collector.exchanges.contains(&exchange),
                    "exchange disabled"
                );
                match exchanges::parse_discovery(exchange, &pages) {
                    Ok(rows) => {
                        let result = store.apply_snapshot(exchange, &rows, now_ms, cfg)?;
                        events.push(json!({"op":"discover","exchange":exchange,"result":result}));
                    }
                    Err(e) => {
                        store.record_discovery_failure(exchange, now_ms, cfg, &e.to_string())?;
                        events.push(
                            json!({"op":"discover","exchange":exchange,"error":e.to_string()}),
                        );
                    }
                }
            }
            Step::Sync { now_ms } => {
                scheduler::sync(store, cfg, now_ms)?;
                events.push(json!({"op":"sync","now_ms":now_ms}));
            }
            Step::Plan {
                exchange,
                now_ms,
                five_minute_streak,
            } => {
                let job = scheduler::next_job(
                    store.conn(),
                    cfg,
                    exchange,
                    now_ms,
                    &BTreeSet::new(),
                    five_minute_streak,
                )?;
                events.push(json!({"op":"plan","job":job}));
            }
            Step::Candle {
                exchange,
                symbol,
                interval,
                start_ms,
                end_ms,
                now_ms,
                kind,
                payload,
            } => {
                ensure!(
                    cfg.collector.exchanges.contains(&exchange)
                        && cfg.collector.intervals.contains(&interval),
                    "disabled replay series"
                );
                let job = active_job(
                    store,
                    exchange,
                    &symbol,
                    interval,
                    Span::new(start_ms, end_ms)?,
                    kind,
                )?;
                let spec = exchanges::candle_request(cfg, exchange, &symbol, interval, job.span)?;
                let failure = match exchanges::parse_candle_window(
                    exchange, &symbol, interval, job.span, &payload,
                ) {
                    Ok(rows) if rows.is_empty() => {
                        Some(("empty", "valid empty provider response".to_string()))
                    }
                    Ok(rows) => match validation::validate_window(
                        &rows,
                        interval,
                        job.span,
                        now_ms,
                        cfg.delay_ms(),
                        cfg.batch_limit(exchange, interval) as usize,
                    ) {
                        Ok(canonical) => {
                            let revision = store.commit_window(cfg, &job, &rows, now_ms)?;
                            events.push(json!({"op":"candle","job":job,"request":spec,"status":"success","revision":revision,"rows":canonical}));
                            None
                        }
                        Err(e) => Some((
                            if e.to_string().contains("incomplete") {
                                "partial"
                            } else {
                                "terminal"
                            },
                            e.to_string(),
                        )),
                    },
                    Err(e) => Some(("terminal", e.to_string())),
                };
                if let Some((kind, error)) = failure {
                    scheduler::record_failure(store, cfg, &job, now_ms, kind, &error)?;
                    events.push(
                        json!({"op":"candle","job":job,"request":spec,"status":kind,"error":error}),
                    );
                }
            }
            Step::Publish { now_ms } => {
                let m = archive::publish(store, cfg, now_ms)?;
                events.push(json!({"op":"publish","snapshot_id":m.snapshot_id,"row_count":m.partitions.iter().map(|p|p.row_count).sum::<u64>()}));
            }
        }
    }
    Ok(json!({"events":events,"state":"offline_replay"}))
}
fn main() -> Result<()> {
    let cli = Cli::parse();
    let cfg = Config::load(&cli.config, cli.data_directory.as_deref())?;
    let root = &cfg.storage.data_directory;
    match cli.command {
        Command::CheckConfig => output(&cfg),
        Command::ApiProbe { fixture } => output(&api_probe::run(&cfg, &fixture)?),
        Command::Status => output(&health::report(root, &cfg)?),
        Command::InitReplay => {
            ensure!(
                cli.data_directory.is_some(),
                "init-replay requires explicit --data-directory"
            );
            let store = Store::open_replay(root, true)?;
            output(&json!({"state":"initialized","root":store.root}))
        }
        Command::VerifySnapshot => {
            let db = storage::open_readonly(root)?;
            db.execute_batch("BEGIN")?;
            let m = archive::verify_current(root, &db)?;
            output(
                &json!({"state":"verified","snapshot_id":m.snapshot_id,"partitions":m.partitions.len(),"rows":m.partitions.iter().map(|p|p.row_count).sum::<u64>()}),
            )
        }
        Command::FingerprintStage { dataset } => {
            ensure!(
                cli.data_directory.is_some(),
                "explicit migration stage required"
            );
            output(&parity::fingerprint_stage(root, dataset.as_deref())?)
        }
        Command::Plan { exchange, now_ms } => {
            let db = storage::open_readonly(root)?;
            db.execute_batch("BEGIN")?;
            output(&scheduler::next_job(
                &db,
                &cfg,
                exchange,
                now_ms,
                &BTreeSet::new(),
                0,
            )?)
        }
        Command::Replay {
            fixture,
            initialize,
        } => {
            ensure!(
                cli.data_directory.is_some(),
                "replay requires explicit --data-directory"
            );
            let mut store = Store::open_replay(root, initialize)?;
            output(&replay(&mut store, &cfg, &fixture)?)
        }
        Command::Publish { now_ms } => {
            ensure!(
                cli.data_directory.is_some(),
                "publish requires explicit --data-directory"
            );
            let mut store = Store::open_replay(root, false)?;
            output(&archive::publish(
                &mut store,
                &cfg,
                now_ms.unwrap_or_else(clock::latest_ms),
            )?)
        }
        Command::Recover => {
            ensure!(
                cli.data_directory.is_some(),
                "recover requires explicit --data-directory"
            );
            let store = Store::open_replay(root, false)?;
            output(&archive::recover(&store)?)
        }
        Command::PruneHot { now_ms } => {
            ensure!(
                cli.data_directory.is_some(),
                "prune-hot requires explicit --data-directory"
            );
            let mut store = Store::open_replay(root, false)?;
            output(
                &json!({"evicted_hot_rows":archive::prune(&mut store,&cfg,now_ms.unwrap_or_else(clock::latest_ms))?}),
            )
        }
        Command::RequestSnapshot { timeout_seconds } => {
            ensure!(
                cli.data_directory.is_some() && (1..=3600).contains(&timeout_seconds),
                "explicit replay root and timeout in [1,3600] required"
            );
            let result = maintenance::request_snapshot(
                root,
                std::time::Duration::from_secs(timeout_seconds),
            )?;
            output(&result)?;
            ensure!(
                result["status"] == "published",
                "snapshot request not fulfilled"
            );
            Ok(())
        }
        Command::AuditOnce { now_ms } => {
            ensure!(
                cli.data_directory.is_some(),
                "audit requires explicit replay root"
            );
            let store = Store::open_replay(root, false)?;
            output(&audit::once(
                &store,
                &cfg,
                now_ms.unwrap_or_else(clock::latest_ms),
            )?)
        }
        Command::AuditPreview => {
            ensure!(
                cli.data_directory.is_some(),
                "audit preview requires explicit root"
            );
            let db = storage::open_readonly(root)?;
            db.execute_batch("BEGIN")?;
            output(&audit::prepare(root, &db, &cfg)?)
        }
        Command::RetirementPlan { now_ms } => {
            ensure!(
                cli.data_directory.is_some(),
                "retirement plan requires explicit replay root"
            );
            output(&retirement::plan(
                root,
                &cfg,
                now_ms.unwrap_or_else(clock::latest_ms),
            )?)
        }
        Command::PinSnapshot { snapshot_id } => {
            ensure!(
                cli.data_directory.is_some(),
                "pin requires explicit replay root"
            );
            output(&retirement::pin(root, snapshot_id.as_deref())?)
        }
        Command::ReleasePin { pin_id } => {
            ensure!(
                cli.data_directory.is_some(),
                "release requires explicit replay root"
            );
            retirement::release(root, &pin_id)?;
            output(&json!({"state":"released","pin_id":pin_id}))
        }
        Command::Backup { destination } => {
            ensure!(
                cli.data_directory.is_some(),
                "backup requires explicit stopped replay root"
            );
            let store = Store::open_replay(root, false)?;
            output(&backup::create(&store, &destination)?)
        }
        Command::VerifyBackup { backup: path } => output(&backup::verify(&path)?),
        Command::RestoreBackup {
            backup: path,
            destination,
        } => output(&backup::restore(&path, &destination)?),
        Command::RunCollector {
            initialize,
            experimental_live,
        } => {
            ensure!(
                cli.data_directory.is_some() && experimental_live,
                "experimental collection requires --experimental-live and an explicit isolated --data-directory; never run concurrently with the Python collector"
            );
            let mut store = Store::open_replay(root, initialize)?;
            let provider = std::sync::Arc::new(HttpPool::new(&cfg)?);
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()?;
            runtime.block_on(service::run_with_provider(
                &mut store,
                &cfg,
                provider,
                clock::latest_ms,
                service::shutdown_signal(),
            ))
        }
    }
}
