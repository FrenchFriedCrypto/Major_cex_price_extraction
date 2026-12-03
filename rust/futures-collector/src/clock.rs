use crate::models::{Interval, Span};
use anyhow::{Context, Result, ensure};
use chrono::{DateTime, Datelike, Days, NaiveDate, NaiveTime, TimeZone, Utc};
use chrono_tz::Tz;

pub fn utc(ms: i64) -> Result<DateTime<Utc>> {
    DateTime::from_timestamp_millis(ms).context("timestamp out of range")
}
pub fn month_start(year: i32, month: u32) -> Result<i64> {
    Ok(NaiveDate::from_ymd_opt(year, month, 1)
        .context("invalid month")?
        .and_hms_opt(0, 0, 0)
        .unwrap()
        .and_utc()
        .timestamp_millis())
}
pub fn month_span(year: i32, month: u32) -> Result<Span> {
    let (y, m) = if month == 12 {
        (year + 1, 1)
    } else {
        (year, month + 1)
    };
    Span::new(month_start(year, month)?, month_start(y, m)?)
}
pub fn floor(i: Interval, ms: i64) -> Result<i64> {
    match i {
        Interval::Month => {
            let d = utc(ms)?;
            month_start(d.year(), d.month())
        }
        Interval::W1 => {
            let d = utc(ms)?;
            let start = d
                .date_naive()
                .checked_sub_days(Days::new(d.weekday().num_days_from_monday().into()))
                .context("week underflow")?;
            Ok(start
                .and_hms_opt(0, 0, 0)
                .unwrap()
                .and_utc()
                .timestamp_millis())
        }
        _ => ms
            .checked_sub(ms.rem_euclid(i.millis()))
            .context("boundary underflow"),
    }
}
pub fn advance(i: Interval, ms: i64, count: i64) -> Result<i64> {
    if i == Interval::Month {
        let d = utc(ms)?;
        let m = i64::from(d.year()) * 12 + i64::from(d.month0()) + count;
        month_start(
            i32::try_from(m.div_euclid(12))?,
            m.rem_euclid(12) as u32 + 1,
        )
    } else {
        ms.checked_add(i.millis().checked_mul(count).context("interval overflow")?)
            .context("timestamp overflow")
    }
}
pub fn ceil(i: Interval, ms: i64) -> Result<i64> {
    let b = floor(i, ms)?;
    if b == ms { Ok(b) } else { advance(i, b, 1) }
}
pub fn settled(i: Interval, now: i64, delay_ms: i64) -> Result<i64> {
    ensure!(delay_ms >= 30_000, "settlement delay below Python minimum");
    floor(
        i,
        now.checked_sub(delay_ms).context("settlement underflow")?,
    )
}
pub fn expected(i: Interval, span: Span, bound: usize) -> Result<Vec<i64>> {
    ensure!(
        span.start_ms < span.end_ms
            && floor(i, span.start_ms)? == span.start_ms
            && floor(i, span.end_ms)? == span.end_ms,
        "off-grid/empty window"
    );
    let mut values = Vec::new();
    let mut t = span.start_ms;
    while t < span.end_ms {
        ensure!(values.len() < bound, "window exceeds candle bound");
        values.push(t);
        t = advance(i, t, 1)?;
    }
    ensure!(t == span.end_ms, "off-grid window end");
    Ok(values)
}
pub fn latest_due(now: i64, tz: Tz, at: NaiveTime) -> Result<i64> {
    let local = utc(now)?.with_timezone(&tz);
    let date = local.date_naive();
    let resolve = |date: NaiveDate| {
        tz.from_local_datetime(&date.and_time(at))
            .earliest()
            .context("scheduled time falls in a timezone gap")
    };
    let due = resolve(date)?;
    if due.timestamp_millis() > now {
        Ok(resolve(date.pred_opt().context("date underflow")?)?.timestamp_millis())
    } else {
        Ok(due.timestamp_millis())
    }
}
pub fn latest_ms() -> i64 {
    Utc::now().timestamp_millis()
}
