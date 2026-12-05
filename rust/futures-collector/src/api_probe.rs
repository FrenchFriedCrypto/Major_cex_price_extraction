//! Offline adapter and wire-response parity runner. No network/state writes.
use crate::{
    config::Config,
    exchanges, http,
    models::{Exchange, Interval, Span},
    validation,
};
use anyhow::{Context, Result};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{fs, path::Path};

#[derive(Deserialize)]
struct Case {
    name: String,
    exchange: Exchange,
    operation: String,
    #[serde(default)]
    status: Option<u16>,
    #[serde(default)]
    body: String,
    #[serde(default)]
    retry_after: Option<String>,
    now_ms: i64,
    #[serde(default)]
    pages: Vec<Value>,
    #[serde(default)]
    symbol: Option<String>,
    #[serde(default)]
    interval: Option<Interval>,
    #[serde(default)]
    start_ms: Option<i64>,
    #[serde(default)]
    end_ms: Option<i64>,
}
#[derive(Deserialize)]
struct Fixture {
    cases: Vec<Case>,
}
pub fn run(cfg: &Config, path: &Path) -> Result<Value> {
    let f: Fixture = serde_json::from_slice(&fs::read(path)?)?;
    let mut outputs = vec![];
    for c in f.cases {
        let result = if c.operation == "discovery" && !c.pages.is_empty() {
            match exchanges::parse_discovery(c.exchange, &c.pages) {
                Ok(markets) => json!({"status":"success","markets":markets}),
                Err(e) => json!({"status":"terminal","reason":e.to_string()}),
            }
        } else {
            let wire = http::classify_response(
                c.exchange,
                c.status,
                &c.body,
                c.retry_after.as_deref(),
                c.now_ms,
            );
            if c.operation == "transport" {
                serde_json::to_value(wire)?
            } else if wire.status != "success" {
                let s = if c.operation == "candle" && c.exchange == Exchange::Hyperliquid {
                    "retryable"
                } else {
                    wire.status
                };
                json!({"status":s,"reason":wire.reason,"cooldown_seconds":wire.cooldown_seconds})
            } else {
                let payload = wire.value.context("missing payload")?;
                if c.operation == "discovery" {
                    match exchanges::parse_discovery(c.exchange, &[payload]) {
                        Ok(m) => json!({"status":"success","markets":m}),
                        Err(e) => json!({"status":"terminal","reason":e.to_string()}),
                    }
                } else {
                    let i = c.interval.context("missing interval")?;
                    let symbol = c.symbol.as_deref().context("missing symbol")?;
                    let span = Span::new(
                        c.start_ms.context("missing start")?,
                        c.end_ms.context("missing end")?,
                    )?;
                    if c.exchange == Exchange::Hyperliquid && payload.is_null() {
                        json!({"status":"retryable"})
                    } else {
                        match exchanges::parse_candle_window(c.exchange, symbol, i, span, &payload) {
                            Ok(rows) if rows.is_empty() => json!({"status":"empty"}),
                            Ok(rows) => match validation::validate_window(
                                &rows,
                                i,
                                span,
                                c.now_ms,
                                cfg.delay_ms(),
                                cfg.batch_limit(c.exchange, i) as usize,
                            ) {
                                Ok(rows) => json!({"status":"success","rows":rows}),
                                Err(e) => {
                                    json!({"status":if e.to_string().contains("incomplete"){"partial"}else{"terminal"},"reason":e.to_string()})
                                }
                            },
                            Err(e) => json!({"status":"terminal","reason":e.to_string()}),
                        }
                    }
                }
            }
        };
        outputs.push(
            json!({"name":c.name,"exchange":c.exchange,"operation":c.operation,"result":result}),
        );
    }
    Ok(json!({"cases":outputs}))
}
