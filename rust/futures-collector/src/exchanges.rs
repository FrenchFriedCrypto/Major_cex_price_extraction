//! Provider-native wire adapters. Parsing and request construction are pure
//! so archived fixtures can be replayed without any API traffic.
use crate::{
    clock,
    config::Config,
    models::{Candle, Exchange, Interval, Market, Span},
    validation::validate_markets,
};
use anyhow::{Context, Result, bail, ensure};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RequestSpec {
    pub exchange: Exchange,
    pub url: String,
    pub query: BTreeMap<String, String>,
    pub body: Option<Value>,
    pub weight: u32,
    pub detail_limit: bool,
}
fn spec(
    e: Exchange,
    url: impl Into<String>,
    query: &[(&str, String)],
    body: Option<Value>,
    weight: u32,
    detail_limit: bool,
) -> RequestSpec {
    RequestSpec {
        exchange: e,
        url: url.into(),
        query: query
            .iter()
            .map(|(k, v)| (k.to_string(), v.clone()))
            .collect(),
        body,
        weight,
        detail_limit,
    }
}

pub fn api_interval(e: Exchange, i: Interval) -> Result<&'static str> {
    ensure!(e.native(i), "unsupported native interval");
    use Interval::*;
    Ok(match e {
        Exchange::Bybit => match i {
            M5 => "5",
            M15 => "15",
            M30 => "30",
            H1 => "60",
            H2 => "120",
            H4 => "240",
            H6 => "360",
            H12 => "720",
            D1 => "D",
            W1 => "W",
            Month => "M",
            _ => unreachable!(),
        },
        Exchange::Mexc => match i {
            M5 => "Min5",
            M15 => "Min15",
            M30 => "Min30",
            H1 => "Min60",
            H4 => "Hour4",
            H8 => "Hour8",
            D1 => "Day1",
            W1 => "Week1",
            Month => "Month1",
            _ => unreachable!(),
        },
        Exchange::Bitget => match i {
            M5 => "5m",
            M15 => "15m",
            M30 => "30m",
            H1 => "1H",
            H4 => "4H",
            H6 => "6H",
            H12 => "12H",
            D1 => "1D",
            D3 => "3D",
            W1 => "1W",
            Month => "1M",
            _ => unreachable!(),
        },
        Exchange::Hyperliquid => i.as_str(),
    })
}
pub fn candle_request(
    config: &Config,
    e: Exchange,
    symbol: &str,
    i: Interval,
    span: Span,
) -> Result<RequestSpec> {
    ensure!(
        !symbol.trim().is_empty() && !symbol.contains(['/', ':', '?', '#', '\\']),
        "invalid native symbol"
    );
    let native = api_interval(e, i)?.to_owned();
    clock::expected(i, span, config.batch_limit(e, i) as usize)?;
    let (start, end) = (span.start_ms, span.end_ms);
    Ok(match e {
        Exchange::Bybit => spec(
            e,
            "https://api.bybit.com/v5/market/kline",
            &[
                ("category", "linear".into()),
                ("symbol", symbol.into()),
                ("interval", native),
                ("start", start.to_string()),
                ("end", (end - 1).to_string()),
                ("limit", "1000".into()),
            ],
            None,
            1,
            false,
        ),
        Exchange::Mexc => spec(
            e,
            format!("https://contract.mexc.com/api/v1/contract/kline/{symbol}"),
            &[
                ("interval", native),
                ("start", start.div_euclid(1000).to_string()),
                ("end", (end - 1).div_euclid(1000).to_string()),
            ],
            None,
            1,
            false,
        ),
        Exchange::Bitget => {
            ensure!(
                end - start <= 90 * 86_400_000,
                "Bitget window exceeds 90 days"
            );
            spec(
                e,
                "https://api.bitget.com/api/v2/mix/market/history-candles",
                &[
                    ("symbol", symbol.into()),
                    ("productType", "USDT-FUTURES".into()),
                    ("granularity", native),
                    ("startTime", start.to_string()),
                    ("endTime", end.to_string()),
                    ("limit", "200".into()),
                ],
                None,
                1,
                false,
            )
        }
        Exchange::Hyperliquid => spec(
            e,
            "https://api.hyperliquid.xyz/info",
            &[],
            Some(
                // Historical responses can floor endTime and exclude the
                // boundary candle. end - 1 can lose the final closed candle.
                json!({"type":"candleSnapshot","req":{"coin":symbol,"interval":native,"startTime":start,"endTime":end}}),
            ),
            104,
            false,
        ),
    })
}
pub fn discovery_request(e: Exchange, cursor: Option<&str>) -> RequestSpec {
    match e {
        Exchange::Bybit => {
            let mut r = spec(
                e,
                "https://api.bybit.com/v5/market/instruments-info",
                &[
                    ("category", "linear".into()),
                    ("status", "Trading".into()),
                    ("limit", "1000".into()),
                ],
                None,
                1,
                false,
            );
            if let Some(c) = cursor {
                r.query.insert("cursor".into(), c.into());
            }
            r
        }
        Exchange::Mexc => spec(
            e,
            "https://contract.mexc.com/api/v1/contract/detail",
            &[],
            None,
            1,
            true,
        ),
        Exchange::Bitget => spec(
            e,
            "https://api.bitget.com/api/v2/mix/market/contracts",
            &[("productType", "USDT-FUTURES".into())],
            None,
            1,
            false,
        ),
        Exchange::Hyperliquid => spec(
            e,
            "https://api.hyperliquid.xyz/info",
            &[],
            Some(json!({"type":"meta"})),
            20,
            false,
        ),
    }
}

fn number(v: &Value) -> Result<f64> {
    let n = v
        .as_f64()
        .or_else(|| v.as_str().and_then(|s| s.parse().ok()))
        .context("invalid numeric provider value")?;
    ensure!(n.is_finite(), "nonfinite provider value");
    Ok(n)
}
fn stamp(v: &Value) -> Result<i64> {
    let n = number(v)?;
    ensure!(
        n.fract() == 0. && n >= 0. && n < (i64::MAX as f64),
        "invalid integer timestamp"
    );
    Ok(n as i64)
}
fn str_field<'a>(v: &'a Value, k: &str) -> Result<&'a str> {
    let s = v
        .get(k)
        .and_then(Value::as_str)
        .context(format!("missing/invalid {k}"))?;
    ensure!(!s.trim().is_empty(), "empty {k}");
    Ok(s)
}
fn array<'a>(v: &'a Value, k: &str) -> Result<&'a Vec<Value>> {
    v.get(k)
        .and_then(Value::as_array)
        .context(format!("missing/invalid {k} array"))
}
fn optional_identity(v: &Value, k: &str, expected: &str) -> Result<()> {
    if let Some(actual) = v.get(k) {
        ensure!(
            actual.as_str() == Some(expected),
            "provider {k} identity mismatch"
        );
    }
    Ok(())
}
fn candle(t: i64, values: [&Value; 5]) -> Result<Candle> {
    Ok(Candle {
        open_ms: t,
        open: number(values[0])?,
        high: number(values[1])?,
        low: number(values[2])?,
        close: number(values[3])?,
        volume: number(values[4])?,
    })
}

pub fn parse_candles(
    e: Exchange,
    symbol: &str,
    i: Interval,
    payload: &Value,
) -> Result<Vec<Candle>> {
    let mut out = vec![];
    match e {
        Exchange::Bybit | Exchange::Bitget => {
            let list = if e == Exchange::Bybit {
                ensure!(payload["retCode"].as_i64() == Some(0), "Bybit API error");
                let r = &payload["result"];
                optional_identity(r, "symbol", symbol)?;
                optional_identity(r, "category", "linear")?;
                array(r, "list")?
            } else {
                ensure!(
                    payload["code"].as_str() == Some("00000"),
                    "Bitget API error"
                );
                array(payload, "data")?
            };
            for item in list {
                let r = item.as_array().context("invalid candle row")?;
                ensure!(r.len() >= 7, "quote turnover missing");
                out.push(candle(stamp(&r[0])?, [&r[1], &r[2], &r[3], &r[4], &r[6]])?);
            }
        }
        Exchange::Mexc => {
            ensure!(payload["success"].as_bool() == Some(true), "MEXC API error");
            let d = &payload["data"];
            let t = array(d, "time")?;
            let o = array(d, "open")?;
            let h = array(d, "high")?;
            let l = array(d, "low")?;
            let c = array(d, "close")?;
            let v = array(d, "vol")?;
            let amount = d.get("amount").and_then(Value::as_array);
            ensure!(
                d.get("amount").is_none() || amount.is_some(),
                "malformed amount array"
            );
            ensure!(amount.is_some() || t.is_empty(), "missing quote turnover");
            let empty = vec![];
            let a = amount.unwrap_or(&empty);
            ensure!(
                [o.len(), h.len(), l.len(), c.len(), v.len(), a.len()]
                    .iter()
                    .all(|&len| len == t.len()),
                "MEXC mismatched arrays"
            );
            for k in 0..t.len() {
                out.push(candle(
                    stamp(&t[k])?
                        .checked_mul(1000)
                        .context("timestamp overflow")?,
                    [&o[k], &h[k], &l[k], &c[k], &a[k]],
                )?)
            }
        }
        Exchange::Hyperliquid => {
            let rows = payload
                .as_array()
                .context("malformed Hyperliquid candle response")?;
            ensure!(rows.len() <= 5000, "Hyperliquid exceeded candle limit");
            for r in rows {
                optional_identity(r, "s", symbol)?;
                optional_identity(r, "i", api_interval(e, i)?)?;
                let t = stamp(&r["t"])?;
                if let Some(end) = r.get("T") {
                    ensure!(
                        stamp(end)? == clock::advance(i, t, 1)? - 1,
                        "Hyperliquid close timestamp mismatch"
                    );
                }
                out.push(candle(t, [&r["o"], &r["h"], &r["l"], &r["c"], &r["v"]])?)
            }
        }
    }
    Ok(out)
}

pub fn parse_candle_window(
    e: Exchange,
    symbol: &str,
    i: Interval,
    span: Span,
    payload: &Value,
) -> Result<Vec<Candle>> {
    let mut rows = parse_candles(e, symbol, i, payload)?;
    if e == Exchange::Hyperliquid {
        // Recent responses can include the exact end boundary instead.
        // Do not suppress any other out-of-window or missing candles.
        rows.retain(|row| row.open_ms != span.end_ms);
    }
    Ok(rows)
}

pub fn bybit_page(v: &Value) -> Result<(&Vec<Value>, &str)> {
    ensure!(v["retCode"].as_i64() == Some(0), "Bybit discovery failed");
    let r = &v["result"];
    optional_identity(r, "category", "linear")?;
    let list = array(r, "list")?;
    ensure!(!list.is_empty(), "empty Bybit page");
    let cursor = r["nextPageCursor"]
        .as_str()
        .context("missing/invalid Bybit pagination cursor")?;
    Ok((list, cursor))
}
fn listing(v: &Value) -> Result<Option<i64>> {
    if v.is_null() || v.as_str() == Some("") {
        return Ok(None);
    }
    if let Ok(n) = number(v) {
        let n = n as i64;
        if n == 0 || n == -1 {
            return Ok(None);
        }
        ensure!(n > 0, "invalid listing time");
        return Ok(Some(if n < 100_000_000_000 { n * 1000 } else { n }));
    }
    if let Some(s) = v.as_str() {
        if let Ok(t) = chrono::DateTime::parse_from_rfc3339(s) {
            return Ok(Some(t.timestamp_millis()));
        }
        for format in ["%Y-%m-%dT%H:%M:%S%.f", "%Y-%m-%d %H:%M:%S%.f"] {
            if let Ok(t) = chrono::NaiveDateTime::parse_from_str(s, format) {
                return Ok(Some(t.and_utc().timestamp_millis()));
            }
        }
    }
    bail!("invalid instrument listing time")
}
pub fn parse_discovery(e: Exchange, pages: &[Value]) -> Result<Vec<Market>> {
    ensure!(!pages.is_empty(), "empty discovery response");
    let mut markets = vec![];
    if e == Exchange::Bybit {
        ensure!(pages.len() <= 1000, "pagination limit exceeded");
        let mut cursors = BTreeSet::new();
        let mut symbols = BTreeSet::new();
        for (index, page) in pages.iter().enumerate() {
            let (rows, cursor) = bybit_page(page)?;
            ensure!(
                cursor.is_empty() == (index == pages.len() - 1),
                "incomplete or extra Bybit pages"
            );
            if !cursor.is_empty() {
                ensure!(cursors.insert(cursor), "repeated Bybit cursor")
            }
            for r in rows {
                let s = str_field(r, "symbol")?;
                ensure!(symbols.insert(s), "duplicate Bybit symbol across pages");
                let q = str_field(r, "quoteCoin")?;
                let settle = str_field(r, "settleCoin")?;
                let status = str_field(r, "status")?;
                let ty = str_field(r, "contractType")?;
                if s.ends_with("USDT")
                    && q == "USDT"
                    && settle == "USDT"
                    && status == "Trading"
                    && ty == "LinearPerpetual"
                {
                    let id = match r.get("symbolId") {
                        None | Some(Value::Null) => s.into(),
                        Some(Value::String(x)) if !x.trim().is_empty() => x.clone(),
                        Some(Value::Number(x)) if x.is_i64() || x.is_u64() => x.to_string(),
                        _ => bail!("invalid Bybit native id"),
                    };
                    markets.push(Market::new(
                        id,
                        s.into(),
                        listing(&r["launchTime"])?,
                        false,
                        e,
                    ));
                }
            }
        }
    } else {
        ensure!(pages.len() == 1, "unexpected multiple discovery pages");
        let p = &pages[0];
        match e {
            Exchange::Mexc => {
                ensure!(
                    p["success"].as_bool() == Some(true),
                    "MEXC discovery failed"
                );
                for r in array(p, "data")? {
                    let s = str_field(r, "symbol")?;
                    let q = str_field(r, "quoteCoin")?;
                    let settle = str_field(r, "settleCoin")?;
                    ensure!(r.get("state").is_some(), "missing state");
                    if s.ends_with("_USDT") && q == "USDT" && settle == "USDT" {
                        let state = r["state"].as_i64().context("invalid MEXC state")?;
                        ensure!((0..=4).contains(&state), "unknown MEXC state");
                        markets.push(Market::new(
                            s.into(),
                            s.into(),
                            listing(&r["createTime"])?,
                            matches!(state, 1..=3),
                            e,
                        ));
                    }
                }
            }
            Exchange::Bitget => {
                ensure!(
                    p["code"].as_str() == Some("00000"),
                    "Bitget discovery failed"
                );
                for r in array(p, "data")? {
                    let s = str_field(r, "symbol")?;
                    let q = str_field(r, "quoteCoin")?;
                    let ty = str_field(r, "symbolType")?;
                    let status = str_field(r, "symbolStatus")?.to_lowercase();
                    if s.ends_with("USDT") && q == "USDT" && ty == "perpetual" {
                        ensure!(
                            [
                                "normal",
                                "listed",
                                "maintain",
                                "limit_open",
                                "restrictedapi",
                                "off"
                            ]
                            .contains(&status.as_str()),
                            "unknown Bitget state"
                        );
                        markets.push(Market::new(
                            s.into(),
                            s.into(),
                            listing(&r["launchTime"])?,
                            status == "off",
                            e,
                        ));
                    }
                }
            }
            Exchange::Hyperliquid => {
                for r in array(p, "universe")? {
                    let s = str_field(r, "name")?;
                    ensure!(
                        !s.starts_with('@')
                            && !s.contains(['/', ':'])
                            && r["szDecimals"].as_u64().is_some(),
                        "malformed native Hyperliquid metadata"
                    );
                    let delisted = match r.get("isDelisted") {
                        None => false,
                        Some(v) => v.as_bool().context("invalid isDelisted")?,
                    };
                    markets.push(Market::new(s.into(), s.into(), None, delisted, e));
                }
            }
            _ => unreachable!(),
        }
    }
    validate_markets(&markets)?;
    Ok(markets)
}
