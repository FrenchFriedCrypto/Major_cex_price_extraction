use crate::{
    clock,
    models::{Candle, Interval, Market, Span},
};
use anyhow::{Result, ensure};
use std::collections::{BTreeMap, BTreeSet};

pub fn validate_window(
    rows: &[Candle],
    interval: Interval,
    span: Span,
    now: i64,
    delay_ms: i64,
    bound: usize,
) -> Result<Vec<Candle>> {
    ensure!(
        span.end_ms <= clock::settled(interval, now, delay_ms)?,
        "window not settled"
    );
    let expected = clock::expected(interval, span, bound)?;
    let mut canonical = BTreeMap::<i64, Candle>::new();
    for row in rows {
        ensure!(
            row.open_ms >= span.start_ms
                && row.open_ms < span.end_ms
                && clock::floor(interval, row.open_ms)? == row.open_ms,
            "out-of-window/off-grid candle"
        );
        ensure!(
            [row.open, row.high, row.low, row.close, row.volume]
                .iter()
                .all(|v| v.is_finite()),
            "nonfinite OHLCV"
        );
        ensure!(
            row.open > 0. && row.high > 0. && row.low > 0. && row.close > 0. && row.volume >= 0.,
            "nonpositive price or negative volume"
        );
        ensure!(
            row.high >= row.open.max(row.close).max(row.low)
                && row.low <= row.open.min(row.close).min(row.high),
            "invalid OHLC relationship"
        );
        if let Some(previous) = canonical.insert(row.open_ms, row.clone()) {
            ensure!(previous == *row, "conflicting duplicate candle")
        }
    }
    ensure!(
        canonical.keys().copied().eq(expected),
        "incomplete candle response"
    );
    Ok(canonical.into_values().collect())
}
pub fn validate_markets(markets: &[Market]) -> Result<()> {
    let mut ids = BTreeSet::new();
    let mut symbols = BTreeSet::new();
    ensure!(
        markets.iter().any(|m| !m.delisted),
        "empty eligible market snapshot"
    );
    for m in markets {
        ensure!(
            !m.native_id.trim().is_empty()
                && !m.symbol.trim().is_empty()
                && ids.insert(&m.native_id)
                && symbols.insert(&m.symbol),
            "invalid or duplicate market identity"
        );
    }
    Ok(())
}
