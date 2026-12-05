use anyhow::{Result, bail};
use serde::{Deserialize, Serialize};
use std::{fmt, str::FromStr};

macro_rules! wire_enum {
    ($name:ident { $($variant:ident => $wire:literal),+ $(,)? }) => {
        #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
        pub enum $name { $(#[serde(rename=$wire)] $variant),+ }
        impl $name { pub const fn as_str(self) -> &'static str { match self { $(Self::$variant => $wire),+ } } }
        impl fmt::Display for $name { fn fmt(&self,f:&mut fmt::Formatter<'_>)->fmt::Result { f.write_str(self.as_str()) } }
        impl FromStr for $name { type Err=anyhow::Error; fn from_str(s:&str)->Result<Self> { match s { $($wire=>Ok(Self::$variant)),+, _=>bail!("invalid {}: {s}", stringify!($name)) } } }
    };
}

wire_enum!(Exchange { Bybit=>"bybit", Mexc=>"mexc", Bitget=>"bitget", Hyperliquid=>"hyperliquid" });
wire_enum!(Interval { M5=>"5m", M15=>"15m", M30=>"30m", H1=>"1h", H2=>"2h", H4=>"4h", H6=>"6h", H8=>"8h", H12=>"12h", D1=>"1d", D3=>"3d", W1=>"1w", Month=>"1M" });
impl Exchange {
    pub const ALL: [Self; 4] = [Self::Bybit, Self::Mexc, Self::Bitget, Self::Hyperliquid];
    pub const fn workers(self) -> u32 {
        match self {
            Self::Bybit => 4,
            Self::Mexc => 3,
            Self::Bitget => 4,
            Self::Hyperliquid => 2,
        }
    }
    pub const fn max_rate(self) -> u32 {
        match self {
            Self::Bybit => 8,
            Self::Mexc => 8,
            Self::Bitget => 8,
            Self::Hyperliquid => 1020,
        }
    }
    pub const fn max_batch(self) -> u32 {
        match self {
            Self::Bybit => 1000,
            Self::Mexc => 2000,
            Self::Bitget => 200,
            Self::Hyperliquid => 5000,
        }
    }
    pub const fn default_rate(self) -> u32 {
        match self {
            Self::Bybit => 4,
            _ => self.max_rate(),
        }
    }
    pub fn native(self, i: Interval) -> bool {
        use Interval::*;
        match self {
            Self::Bybit => !matches!(i, H8 | D3),
            Self::Mexc => !matches!(i, H2 | H6 | H12 | D3),
            Self::Bitget => !matches!(i, H2 | H8),
            Self::Hyperliquid => !matches!(i, H6),
        }
    }
}
impl Interval {
    pub fn millis(self) -> i64 {
        match self {
            Self::M5 => 300_000,
            Self::M15 => 900_000,
            Self::M30 => 1_800_000,
            Self::H1 => 3_600_000,
            Self::H2 => 7_200_000,
            Self::H4 => 14_400_000,
            Self::H6 => 21_600_000,
            Self::H8 => 28_800_000,
            Self::H12 => 43_200_000,
            Self::D1 => 86_400_000,
            Self::D3 => 259_200_000,
            Self::W1 => 604_800_000,
            Self::Month => 2_592_000_000,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Candle {
    pub open_ms: i64,
    pub open: f64,
    pub high: f64,
    pub low: f64,
    pub close: f64,
    pub volume: f64,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Span {
    pub start_ms: i64,
    pub end_ms: i64,
}
impl Span {
    pub fn new(start_ms: i64, end_ms: i64) -> Result<Self> {
        if start_ms >= end_ms {
            bail!("empty or reversed half-open window")
        };
        Ok(Self { start_ms, end_ms })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Market {
    pub native_id: String,
    pub symbol: String,
    pub listing_ms: Option<i64>,
    #[serde(default = "perpetual")]
    pub product: String,
    #[serde(default = "usdt")]
    pub settlement: String,
    #[serde(default)]
    pub delisted: bool,
}
fn perpetual() -> String {
    "perpetual".into()
}
fn usdt() -> String {
    "USDT".into()
}
impl Market {
    pub fn new(
        native_id: String,
        symbol: String,
        listing_ms: Option<i64>,
        delisted: bool,
        exchange: Exchange,
    ) -> Self {
        Self {
            native_id,
            symbol,
            listing_ms,
            delisted,
            product: perpetual(),
            settlement: if exchange == Exchange::Hyperliquid {
                "USDC".into()
            } else {
                usdt()
            },
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum JobKind {
    Live,
    Repair,
    Revision,
    Backfill,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Job {
    pub exchange: Exchange,
    pub market_id: i64,
    pub native_id: String,
    pub symbol: String,
    pub interval: Interval,
    #[serde(flatten)]
    pub span: Span,
    pub kind: JobKind,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum FetchOutcome {
    Success { rows: Vec<Candle> },
    RetryableFailure { reason: String },
    TerminalFailure { reason: String },
}

/// Archive row keeps UTC microseconds (legacy second-resolution close times
/// must remain unchanged when reading and rewriting existing generations).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PriceRow {
    pub symbol: String,
    pub open_us: i64,
    pub open: f64,
    pub high: f64,
    pub low: f64,
    pub close: f64,
    pub volume: f64,
    pub close_us: i64,
    pub instrument_id: String,
    pub lifecycle: i64,
    pub revision: i64,
}
impl PriceRow {
    pub fn key(&self) -> (&str, i64, i64) {
        (&self.instrument_id, self.lifecycle, self.open_us)
    }
}
