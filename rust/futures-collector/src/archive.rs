//! Immutable Parquet and schema-v4 publication protocol. Replay writes are
//! bounded, value-verified, and retained; no archive-generation retirement.
use crate::{
    clock,
    config::{Config, parse_clock},
    models::{Exchange, Interval, PriceRow, Span},
    scheduler,
    storage::{self, Store},
};
#[path = "archive_spill.rs"]
mod spill;
use anyhow::{Context, Result, ensure};
use arrow_array::{
    Array, ArrayRef, Float64Array, Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray,
};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use chrono::{Datelike, TimeZone};
use parquet::{
    arrow::{ArrowWriter, arrow_reader::ParquetRecordBatchReaderBuilder},
    basic::{Compression, ZstdLevel},
    file::properties::WriterProperties,
};
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, File},
    io::{Read, Write},
    path::{Component, Path, PathBuf},
    sync::Arc,
};
use uuid::Uuid;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct Partition {
    pub exchange: Exchange,
    pub interval: Interval,
    pub year: i32,
    pub month: u32,
}
impl Partition {
    pub fn from_ms(e: Exchange, i: Interval, ms: i64) -> Result<Self> {
        let t = clock::utc(ms)?;
        Ok(Self {
            exchange: e,
            interval: i,
            year: t.year(),
            month: t.month(),
        })
    }
    pub fn span(self) -> Result<Span> {
        ensure!((1970..9999).contains(&self.year), "invalid partition year");
        clock::month_span(self.year, self.month)
    }
    pub fn relative(self, generation: &str, n: usize) -> Result<String> {
        ensure!(valid_id(generation), "invalid generation");
        let base = format!(
            "futures/{}/{}/year={:04}",
            self.exchange, self.interval, self.year
        );
        Ok(if self.interval == Interval::H4 {
            format!("{base}/month-{:02}-{generation}-{n:04}.parquet", self.month)
        } else {
            format!(
                "{base}/month={:02}/part-{generation}-{n:04}.parquet",
                self.month
            )
        })
    }
    pub fn due(self, config: &Config) -> Result<i64> {
        let s = self.span()?;
        let next = clock::utc(s.end_ms)?.date_naive();
        let at = next.and_time(parse_clock(&config.storage.monthly_consolidation_time)?);
        let due = config
            .timezone()?
            .from_local_datetime(&at)
            .earliest()
            .context("invalid monthly local due time")?
            .timestamp_millis();
        Ok(due
            .max(clock::ceil(self.interval, s.end_ms)? + config.delay_ms())
            .max(s.end_ms + config.delay_ms()))
    }
}
fn valid_id(s: &str) -> bool {
    s.len() == 32
        && s.bytes()
            .all(|v| v.is_ascii_digit() || (b'a'..=b'f').contains(&v))
}
fn valid_hash(s: &str) -> bool {
    s.len() == 64
        && s.bytes()
            .all(|v| v.is_ascii_digit() || (b'a'..=b'f').contains(&v))
}
pub fn price_schema() -> Arc<Schema> {
    let mut cols = vec![
        Field::new("Symbol", DataType::Utf8, false),
        Field::new(
            "Open time",
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            false,
        ),
    ];
    for name in ["Open", "High", "Low", "Close", "Volume"] {
        cols.push(Field::new(name, DataType::Float64, false))
    }
    cols.extend([
        Field::new(
            "Close time",
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            false,
        ),
        Field::new("Instrument id", DataType::Utf8, false),
        Field::new("Lifecycle", DataType::Int64, false),
        Field::new("Revision", DataType::Int64, false),
    ]);
    Arc::new(Schema::new(cols))
}
fn preservation_schema() -> Arc<Schema> {
    let fields = price_schema();
    let mut cols: Vec<Field> = fields.fields()[..8]
        .iter()
        .enumerate()
        .map(|(i, f)| f.as_ref().clone().with_nullable((2..7).contains(&i)))
        .collect();
    cols.extend([
        Field::new("Source file", DataType::Utf8, false),
        Field::new("Preservation reason", DataType::Utf8, false),
    ]);
    Arc::new(Schema::new(cols))
}
fn wire_schema() -> Value {
    Value::Array(price_schema().fields().iter().map(|f|json!({"name":f.name(),"type":match f.data_type(){DataType::Utf8=>"string",DataType::Float64=>"double",DataType::Int64=>"int64",_=>"timestamp[us, tz=UTC]"},"nullable":false})).collect())
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FileInfo {
    pub path: String,
    pub size_bytes: u64,
    pub sha256: String,
    pub row_count: u64,
    pub min_open_us: i64,
    pub max_open_us: i64,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Entry {
    #[serde(flatten)]
    pub part: Partition,
    pub generation: String,
    pub compacted: bool,
    pub row_count: u64,
    pub high_water_revision: i64,
    pub coverage: Value,
    pub files: Vec<FileInfo>,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Manifest {
    pub manifest_version: u32,
    pub snapshot_id: String,
    pub created_ms: i64,
    pub high_water_revision: i64,
    pub schema: Value,
    pub partitions: Vec<Entry>,
    pub enabled_exchanges: Vec<Exchange>,
    pub enabled_intervals: Vec<Interval>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub legacy_preservation: Option<Value>,
}
pub fn canonical_json<T: Serialize>(value: &T) -> Result<Vec<u8>> {
    let mut bytes = serde_json::to_vec(&serde_json::to_value(value)?)?;
    bytes.push(b'\n');
    Ok(bytes)
}
pub fn sha256_file(path: &Path) -> Result<String> {
    let mut f = File::open(path)?;
    let mut h = Sha256::new();
    let mut buf = vec![0; 1024 * 1024];
    loop {
        let n = f.read(&mut buf)?;
        if n == 0 {
            break;
        }
        h.update(&buf[..n]);
    }
    Ok(format!("{:x}", h.finalize()))
}
fn safe_path(root: &Path, relative: &str, kind: &str) -> Result<PathBuf> {
    ensure!(
        !relative.contains('\\')
            && !relative.contains(':')
            && relative.starts_with(&format!("{kind}/")),
        "invalid archive path"
    );
    let rel = Path::new(relative);
    ensure!(
        rel.components().all(|c| matches!(c, Component::Normal(_))),
        "unsafe archive path"
    );
    let base = root.canonicalize()?;
    let path = base.join(rel);
    ensure!(
        path.canonicalize()?.starts_with(&base.join(kind)),
        "archive path escaped managed root"
    );
    Ok(path)
}
fn validate_file(
    root: &Path,
    info: &FileInfo,
    part: Partition,
    paths: &mut BTreeSet<String>,
) -> Result<PathBuf> {
    ensure!(
        paths.insert(info.path.clone())
            && info.row_count > 0
            && info.size_bytes > 0
            && valid_hash(&info.sha256),
        "invalid or duplicate Parquet file metadata"
    );
    let span = part.span()?;
    ensure!(
        span.start_ms * 1000 <= info.min_open_us
            && info.min_open_us <= info.max_open_us
            && info.max_open_us < span.end_ms * 1000,
        "file open range outside partition"
    );
    let stem = Path::new(&info.path)
        .file_stem()
        .and_then(|s| s.to_str())
        .context("invalid file name")?;
    let mut pieces = stem.rsplitn(3, '-');
    let file_num = pieces.next().context("missing file number")?;
    let generation = pieces.next().context("missing file generation")?;
    ensure!(
        file_num.len() >= 4 && part.relative(generation, file_num.parse()?)? == info.path,
        "file path does not match partition"
    );
    let path = safe_path(root, &info.path, "futures")?;
    ensure!(
        path.metadata()?.len() == info.size_bytes && sha256_file(&path)? == info.sha256,
        "file checksum/size mismatch: {}",
        info.path
    );
    let builder = ParquetRecordBatchReaderBuilder::try_new(File::open(&path)?)?;
    ensure!(
        builder.schema().fields() == price_schema().fields()
            && builder.metadata().file_metadata().num_rows() == info.row_count as i64,
        "Parquet schema/count mismatch: {}",
        info.path
    );
    Ok(path)
}
fn verify_preservation(root: &Path, section: &Value) -> Result<()> {
    ensure!(
        section["format_version"].as_u64() == Some(1),
        "unsupported preservation version"
    );
    let mut seen = BTreeSet::new();
    let mut check = |f: &Value, parquet: bool| -> Result<u64> {
        let path = f["path"].as_str().context("missing preserved path")?;
        let hash = f["sha256"].as_str().context("missing preserved hash")?;
        ensure!(
            seen.insert(path.to_owned())
                && valid_hash(hash)
                && (path.starts_with("legacy/futures/") || path.starts_with("legacy/metadata/")),
            "invalid preservation path/hash"
        );
        let actual = safe_path(root, path, "legacy")?;
        ensure!(
            Some(actual.metadata()?.len()) == f["size_bytes"].as_u64()
                && sha256_file(&actual)? == hash,
            "preserved file checksum mismatch"
        );
        if parquet {
            let b = ParquetRecordBatchReaderBuilder::try_new(File::open(&actual)?)?;
            let rows = f["row_count"]
                .as_u64()
                .context("missing preserved row count")?;
            ensure!(
                b.schema().fields() == preservation_schema().fields()
                    && b.metadata().file_metadata().num_rows() == rows as i64,
                "preservation schema/count mismatch"
            );
            Ok(rows)
        } else {
            Ok(0)
        }
    };
    for p in section["partitions"]
        .as_array()
        .context("missing preservation partitions")?
    {
        let mut total = 0;
        for f in p["files"]
            .as_array()
            .context("missing preservation files")?
        {
            total += check(f, true)?;
        }
        ensure!(
            Some(total) == p["row_count"].as_u64(),
            "preservation count mismatch"
        )
    }
    for f in section["metadata_files"]
        .as_array()
        .context("missing preserved metadata files")?
    {
        check(f, false)?;
    }
    Ok(())
}
pub fn verify_files(root: &Path, manifest: &Manifest) -> Result<()> {
    ensure!(
        manifest.manifest_version == 1
            && valid_id(&manifest.snapshot_id)
            && manifest.schema == wire_schema(),
        "unsupported manifest schema/version"
    );
    let mut keys = BTreeSet::new();
    let mut paths = BTreeSet::new();
    for p in &manifest.partitions {
        ensure!(
            keys.insert(p.part)
                && valid_id(&p.generation)
                && p.files.iter().map(|f| f.row_count).sum::<u64>() == p.row_count
                && p.coverage["verified_rows"].as_u64() == Some(p.row_count),
            "partition count/identity mismatch"
        );
        for info in &p.files {
            validate_file(root, info, p.part, &mut paths)?;
        }
    }
    if let Some(section) = &manifest.legacy_preservation {
        verify_preservation(root, section)?
    }
    Ok(())
}
pub fn current(db: &Connection) -> Result<Option<Manifest>> {
    let row=db.query_row("SELECT s.snapshot_id,s.created_ms,s.high_water_revision,s.manifest_json FROM archive_state a JOIN archive_snapshots s ON a.current_snapshot_id=s.snapshot_id WHERE a.singleton=1",[],|r|Ok((r.get::<_,String>(0)?,r.get::<_,i64>(1)?,r.get::<_,i64>(2)?,r.get::<_,String>(3)?))).optional()?;
    let Some((id, created, revision, raw)) = row else {
        ensure!(
            db.query_row("SELECT count(*) FROM archive_partitions", [], |r| r
                .get::<_, i64>(0))?
                == 0,
            "partition catalog exists without a current snapshot"
        );
        return Ok(None);
    };
    let m: Manifest = serde_json::from_str(&raw)?;
    ensure!(
        m.snapshot_id == id && m.created_ms == created && m.high_water_revision == revision,
        "snapshot catalog mismatch"
    );
    let mut st=db.prepare("SELECT exchange,interval,year,month,generation,compacted,metadata_json FROM archive_partitions")?;
    let mut rows = st.query([])?;
    let mut catalog = BTreeMap::new();
    while let Some(r) = rows.next()? {
        let entry: Entry = serde_json::from_str(&r.get::<_, String>(6)?)?;
        ensure!(
            entry.part.exchange.as_str() == r.get::<_, String>(0)?
                && entry.part.interval.as_str() == r.get::<_, String>(1)?
                && entry.part.year == r.get::<_, i32>(2)?
                && entry.part.month == r.get::<_, u32>(3)?
                && entry.generation == r.get::<_, String>(4)?
                && entry.compacted == r.get::<_, bool>(5)?,
            "partition catalog metadata mismatch"
        );
        catalog.insert(entry.part, entry);
    }
    ensure!(
        catalog == m.partitions.iter().cloned().map(|p| (p.part, p)).collect(),
        "partition catalog differs from manifest"
    );
    Ok(Some(m))
}
fn pinned(root: &Path, id: &str) -> Result<PathBuf> {
    ensure!(valid_id(id), "invalid snapshot ID");
    Ok(root.join("metadata/snapshots").join(format!("{id}.json")))
}
pub fn verify_current(root: &Path, db: &Connection) -> Result<Manifest> {
    let m = current(db)?.context("no committed snapshot")?;
    verify_pointer(root, &m)?;
    verify_files(root, &m)?;
    Ok(m)
}
pub(crate) fn verify_pointer(root: &Path, m: &Manifest) -> Result<()> {
    let bytes = canonical_json(&m)?;
    ensure!(
        fs::read(root.join("metadata/published_manifest.json"))? == bytes
            && fs::read(pinned(root, &m.snapshot_id)?)? == bytes,
        "catalog and published snapshot differ"
    );
    Ok(())
}
fn sync_dir(path: &Path) -> Result<()> {
    #[cfg(unix)]
    File::open(path)?.sync_all()?;
    #[cfg(not(unix))]
    let _ = path;
    Ok(())
}
fn mkdir(root: &Path, path: &Path) -> Result<()> {
    if path.exists() {
        ensure!(
            path.canonicalize()?.starts_with(root),
            "unsafe archive directory"
        );
    } else {
        let parent = path.parent().context("directory parent missing")?;
        mkdir(root, parent)?;
        fs::create_dir(path)?;
        sync_dir(parent)?
    }
    Ok(())
}
pub(crate) fn atomic_write(root: &Path, path: &Path, bytes: &[u8]) -> Result<()> {
    let parent = path.parent().context("manifest missing parent")?;
    mkdir(root, parent)?;
    let mut tmp = tempfile::NamedTempFile::new_in(parent)?;
    tmp.write_all(bytes)?;
    tmp.as_file().sync_all()?;
    tmp.persist(path)?;
    sync_dir(parent)?;
    Ok(())
}
fn publish_pointer(root: &Path, m: &Manifest) -> Result<()> {
    let bytes = canonical_json(m)?;
    let pin = pinned(root, &m.snapshot_id)?;
    if pin.exists() {
        ensure!(fs::read(&pin)? == bytes, "immutable manifest differs")
    } else {
        atomic_write(root, &pin, &bytes)?
    }
    atomic_write(root, &root.join("metadata/published_manifest.json"), &bytes)
}
pub fn recover(store: &Store) -> Result<Option<Manifest>> {
    let m = current(&store.db)?;
    if let Some(m) = &m {
        verify_files(&store.root, m)?;
        publish_pointer(&store.root, m)?
    } else {
        ensure!(
            !store.root.join("metadata/published_manifest.json").exists(),
            "pointer without catalog"
        )
    }
    Ok(m)
}

fn batch(rows: &[PriceRow]) -> Result<RecordBatch> {
    let mut arrays: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from_iter_values(
            rows.iter().map(|r| r.symbol.as_str()),
        )),
        Arc::new(
            TimestampMicrosecondArray::from_iter_values(rows.iter().map(|r| r.open_us))
                .with_timezone("UTC"),
        ),
    ];
    for getter in [
        |r: &PriceRow| r.open,
        |r: &PriceRow| r.high,
        |r: &PriceRow| r.low,
        |r: &PriceRow| r.close,
        |r: &PriceRow| r.volume,
    ] as [fn(&PriceRow) -> f64; 5]
    {
        arrays.push(Arc::new(Float64Array::from_iter_values(
            rows.iter().map(getter),
        )))
    }
    arrays.extend([
        Arc::new(
            TimestampMicrosecondArray::from_iter_values(rows.iter().map(|r| r.close_us))
                .with_timezone("UTC"),
        ) as ArrayRef,
        Arc::new(StringArray::from_iter_values(
            rows.iter().map(|r| r.instrument_id.as_str()),
        )),
        Arc::new(Int64Array::from_iter_values(
            rows.iter().map(|r| r.lifecycle),
        )),
        Arc::new(Int64Array::from_iter_values(
            rows.iter().map(|r| r.revision),
        )),
    ]);
    Ok(RecordBatch::try_new(price_schema(), arrays)?)
}
fn read_each(
    path: &Path,
    batch_rows: usize,
    mut visit: impl FnMut(PriceRow) -> Result<()>,
) -> Result<u64> {
    let builder = ParquetRecordBatchReaderBuilder::try_new(File::open(path)?)?;
    ensure!(
        builder.schema().fields() == price_schema().fields(),
        "Parquet schema mismatch"
    );
    let expected = builder.metadata().file_metadata().num_rows();
    let reader = builder.with_batch_size(batch_rows).build()?;
    let mut count = 0_u64;
    for b in reader {
        let b = b?;
        let string = |col: usize| {
            b.column(col)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
        };
        let timestamp = |col: usize| {
            b.column(col)
                .as_any()
                .downcast_ref::<TimestampMicrosecondArray>()
                .unwrap()
        };
        let float = |col: usize| {
            b.column(col)
                .as_any()
                .downcast_ref::<Float64Array>()
                .unwrap()
        };
        let int = |col: usize| b.column(col).as_any().downcast_ref::<Int64Array>().unwrap();
        ensure!(
            b.columns().iter().all(|c| c.null_count() == 0),
            "null price value"
        );
        for k in 0..b.num_rows() {
            visit(PriceRow {
                symbol: string(0).value(k).into(),
                open_us: timestamp(1).value(k),
                open: float(2).value(k),
                high: float(3).value(k),
                low: float(4).value(k),
                close: float(5).value(k),
                volume: float(6).value(k),
                close_us: timestamp(7).value(k),
                instrument_id: string(8).value(k).into(),
                lifecycle: int(9).value(k),
                revision: int(10).value(k),
            })?;
            count += 1;
        }
    }
    ensure!(
        count == expected as u64,
        "Parquet row count differs from footer"
    );
    Ok(count)
}

fn count(i: Interval, a: i64, b: i64) -> Result<u64> {
    if a >= b {
        return Ok(0);
    }
    if i == Interval::Month {
        let a = clock::utc(a)?;
        let b = clock::utc(b)?;
        Ok(((b.year() - a.year()) * 12 + b.month() as i32 - a.month() as i32) as u64)
    } else {
        Ok(((b - a) / i.millis()) as u64)
    }
}
type Coverage = BTreeMap<(String, i64), Vec<Span>>;
fn coverage(db: &Connection, part: Partition, now: i64, cfg: &Config) -> Result<(Value, Coverage)> {
    let span = part.span()?;
    let a = clock::ceil(part.interval, span.start_ms)?;
    let b = clock::ceil(part.interval, span.end_ms)?;
    let settled = clock::settled(part.interval, now, cfg.delay_ms())?;
    let expected_end = a.max(b.min(settled));
    let mut ranges = Coverage::new();
    let mut verified = 0;
    let mut range_count = 0;
    let mut first: Option<i64> = None;
    let mut last: Option<i64> = None;
    let mut known = 0;
    let mut missing = 0;
    let mut uncertain = 0;
    let mut gap_count = 0;
    let mut scheduler_gaps = BTreeMap::from([
        ("repair".to_owned(), (0_u64, 0_u64)),
        ("backfill".to_owned(), (0, 0)),
        ("unreachable".to_owned(), (0, 0)),
        ("inactive".to_owned(), (0, 0)),
    ]);
    for m in storage::markets(db, part.exchange)? {
        let mut spans = vec![];
        for s in storage::coverage(db, m.id, part.interval)? {
            let x = s.start_ms.max(a);
            let y = s.end_ms.min(b);
            if x >= y {
                continue;
            }
            ensure!(
                clock::floor(part.interval, x)? == x
                    && clock::floor(part.interval, y)? == y
                    && y <= settled,
                "invalid verified coverage"
            );
            ensure!(
                spans.last().is_none_or(|p: &Span| p.end_ms <= x),
                "overlapping verified coverage"
            );
            spans.push(Span {
                start_ms: x,
                end_ms: y,
            });
            verified += count(part.interval, x, y)?;
            range_count += 1;
            first = Some(first.map_or(x, |t| t.min(x)));
            last = Some(last.map_or(y, |t| t.max(y)));
        }
        for g in scheduler::gaps(db, m.id, part.interval)? {
            let x = a.max(g.start_ms);
            let y = expected_end.min(g.end_ms);
            if x < y {
                let key = if g.status == "pending" {
                    g.kind
                } else {
                    g.status
                };
                let v = scheduler_gaps.get_mut(&key).context("unknown gap class")?;
                v.0 += count(part.interval, x, y)?;
                v.1 += 1;
            }
        }
        if !spans.is_empty() {
            ranges.insert((m.native_id.clone(), m.lifecycle), spans.clone());
        }
        if (m.ended_ms.is_some_and(|x| x <= a) || m.listing_ms.is_some_and(|x| x >= b))
            && spans.is_empty()
        {
            continue;
        }
        if m.listing_ms.is_none() || m.ended_ms.is_some_and(|x| x < b) || m.status == "suspect" {
            uncertain += 1;
        }
        if let Some(l) = m.listing_ms {
            let x = a.max(clock::floor(part.interval, l)?);
            let y = if let Some(ended) = m.ended_ms {
                expected_end.min(clock::ceil(part.interval, ended)?)
            } else {
                expected_end
            };
            if x < y {
                known += count(part.interval, x, y)?;
                for gap in scheduler::missing_spans(&spans, x, y) {
                    missing += count(part.interval, gap.start_ms, gap.end_ms)?;
                    gap_count += 1;
                }
            }
        }
    }
    let status = if missing > 0
        || uncertain > 0
        || scheduler_gaps.values().any(|x| x.0 > 0)
        || (now >= span.end_ms && expected_end < b)
    {
        "partial"
    } else if now >= span.end_ms && expected_end == b {
        "complete"
    } else {
        "interim"
    };
    let gaps: BTreeMap<_, _> = scheduler_gaps
        .into_iter()
        .map(|(k, (rows, ranges))| (k, json!({"rows":rows,"ranges":ranges})))
        .collect();
    Ok((
        json!({"status":status,"as_of_ms":now,"verified_rows":verified,"verified_ranges":range_count,"verified_markets":ranges.len(),"known_expected_rows":known,"missing_known_rows":missing,"known_gap_ranges":gap_count,"uncertain_lifecycles":uncertain,"settled_end_ms":expected_end,"verified_start_ms":first,"verified_end_ms":last,"scheduler_gaps":gaps}),
        ranges,
    ))
}
fn prove_row(row: &PriceRow, part: Partition, ranges: &Coverage, high: i64) -> Result<()> {
    let ms = row.open_us / 1000;
    ensure!(
        row.open_us % 1000 == 0
            && clock::floor(part.interval, ms)? == ms
            && row.revision >= 0
            && row.revision <= high,
        "invalid archive row grid/revision"
    );
    let end = clock::advance(part.interval, ms, 1)? * 1000;
    ensure!(
        row.close_us == end - 1000 || (row.revision == 0 && row.close_us == end - 1000000),
        "invalid archive close timestamp"
    );
    ensure!(
        !row.symbol.is_empty() && !row.instrument_id.is_empty() && row.lifecycle >= 1,
        "invalid archive instrument/lifecycle"
    );
    ensure!(
        ranges
            .get(&(row.instrument_id.clone(), row.lifecycle))
            .is_some_and(|s| s.iter().any(|s| s.start_ms <= ms && ms < s.end_ms)),
        "row outside verified range"
    );
    ensure!(
        [row.open, row.high, row.low, row.close, row.volume]
            .iter()
            .all(|v| v.is_finite())
            && row.open > 0.
            && row.high > 0.
            && row.low > 0.
            && row.close > 0.
            && row.volume >= 0.
            && row.high >= row.open.max(row.close).max(row.low)
            && row.low <= row.open.min(row.close).min(row.high),
        "invalid price row"
    );
    Ok(())
}

pub struct PreparedPublication {
    base: Option<String>,
    pub manifest: Manifest,
    compacted: Vec<Partition>,
    daily: i64,
}
fn ensure_audit_clear(db: &Connection) -> Result<()> {
    let error: Option<String> = db.query_row(
        "SELECT audit_last_error FROM collector_runtime WHERE singleton=1",
        [],
        |r| r.get(0),
    )?;
    ensure!(
        error.is_none(),
        "archive integrity audit failed; run a successful audit before publication or eviction"
    );
    Ok(())
}

/// Mirror Python's candidate inventory: a covered partition cannot disappear
/// simply because its hot/archive files are missing, and eligible current or
/// previous months must explicitly report empty/partial coverage.
fn coverage_candidates(db: &Connection, cfg: &Config, now: i64) -> Result<BTreeSet<Partition>> {
    let mut result = BTreeSet::new();
    let mut stmt=db.prepare("SELECT m.exchange,c.interval,c.start_ms,c.end_ms FROM verified_coverage c JOIN markets m ON m.id=c.market_id")?;
    let mut rows = stmt.query([])?;
    while let Some(r) = rows.next()? {
        let e: Exchange = r.get::<_, String>(0)?.parse()?;
        let i: Interval = r.get::<_, String>(1)?.parse()?;
        let start: i64 = r.get(2)?;
        let end: i64 = r.get(3)?;
        let first = Partition::from_ms(e, i, start)?;
        let last = Partition::from_ms(
            e,
            i,
            end - if i == Interval::Month { 1 } else { i.millis() },
        )?;
        let (mut y, mut m) = (first.year, first.month);
        while (y, m) <= (last.year, last.month) {
            let part = Partition {
                exchange: e,
                interval: i,
                year: y,
                month: m,
            };
            part.span()?;
            result.insert(part);
            if m == 12 {
                y += 1;
                m = 1
            } else {
                m += 1
            }
        }
    }
    result.extend(eligible_candidates(db, cfg, now)?);
    Ok(result)
}
fn eligible_candidates(db: &Connection, cfg: &Config, now: i64) -> Result<BTreeSet<Partition>> {
    let mut result = BTreeSet::new();
    let date = clock::utc(now)?;
    let current = (date.year(), date.month());
    let previous = if current.1 == 1 {
        (current.0 - 1, 12)
    } else {
        (current.0, current.1 - 1)
    };
    for &e in &cfg.collector.exchanges {
        for &i in &cfg.collector.intervals {
            for (y, m) in [current, previous] {
                let part = Partition {
                    exchange: e,
                    interval: i,
                    year: y,
                    month: m,
                };
                if (y, m) == previous && part.due(cfg)? > now {
                    continue;
                }
                let span = part.span()?;
                let eligible:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM markets WHERE exchange=? AND COALESCE(listing_ms,first_seen_ms)<? AND (ended_ms IS NULL OR ended_ms>?))",params![e.as_str(),span.end_ms.min(now),span.start_ms],|r|r.get(0))?;
                if eligible {
                    result.insert(part);
                }
            }
        }
    }
    Ok(result)
}

/// Prepare against a pinned SQLite read snapshot, never using the writer
/// connection on a background thread. New immutable files precede commit.
/// The month merge uses disk-backed scratch and bounded Arrow groups.
pub fn prepare(
    root: &Path,
    db: &Connection,
    cfg: &Config,
    now: i64,
    consolidate: bool,
) -> Result<PreparedPublication> {
    let root = root.canonicalize()?;
    storage::ensure_replay_root(&root)?;
    ensure_audit_clear(db)?;
    ensure!(
        fs2::available_space(&root)? / 1024 / 1024 >= u64::from(cfg.storage.min_free_mib),
        "insufficient free disk"
    );
    let old = current(db)?;
    if let Some(old) = &old {
        verify_files(&root, old)?;
    }
    let base = old.as_ref().map(|m| m.snapshot_id.clone());
    let water_before = old.as_ref().map_or(0, |m| m.high_water_revision);
    let high = db.query_row("SELECT revision FROM candle_revision", [], |r| {
        r.get::<_, i64>(0)
    })?;
    let mut entries = old
        .as_ref()
        .map(|m| {
            m.partitions
                .iter()
                .cloned()
                .map(|e| (e.part, e))
                .collect::<BTreeMap<_, _>>()
        })
        .unwrap_or_default();
    let mut touched = BTreeSet::new();
    {
        let mut stmt=db.prepare("SELECT DISTINCT m.exchange,h.interval,strftime('%Y',h.open_ms/1000,'unixepoch'),strftime('%m',h.open_ms/1000,'unixepoch') FROM hot_candles h JOIN markets m ON m.id=h.market_id WHERE h.revision>?")?;
        let mut rows = stmt.query([water_before])?;
        while let Some(r) = rows.next()? {
            touched.insert(Partition {
                exchange: r.get::<_, String>(0)?.parse()?,
                interval: r.get::<_, String>(1)?.parse()?,
                year: r.get::<_, String>(2)?.parse()?,
                month: r.get::<_, String>(3)?.parse()?,
            });
        }
    }
    for part in coverage_candidates(db, cfg, now)? {
        if !entries.contains_key(&part) {
            touched.insert(part);
        }
    }
    for (p, e) in &entries {
        if consolidate && !e.compacted && p.due(cfg)? <= now {
            touched.insert(*p);
        }
    }
    let mut compacted = vec![];
    for part in touched {
        let old_entry = entries.get(&part);
        let is_compacted =
            (consolidate && part.due(cfg)? <= now) || old_entry.is_some_and(|x| x.compacted);
        // Fast safe incremental append: a strictly later open-time range
        // cannot overlap ANY existing key. All uncertain/overlapping repairs
        // use the external key/revision merge instead; never guess.
        let span = part.span()?;
        let new_min:Option<i64>=db.query_row("SELECT min(h.open_ms)*1000 FROM hot_candles h JOIN markets m ON m.id=h.market_id WHERE m.exchange=? AND h.interval=? AND h.open_ms>=? AND h.open_ms<? AND h.revision>?",params![part.exchange.as_str(),part.interval.as_str(),span.start_ms,span.end_ms,water_before],|r|r.get(0))?;
        let append = !is_compacted
            && old_entry.is_some_and(|e| {
                new_min.is_some_and(|min| e.files.iter().all(|f| f.max_open_us < min))
            });
        let mut scratch = spill::Scratch::new(&root, cfg)?;
        if let Some(e) = old_entry.filter(|_| !append) {
            scratch.load(&root, cfg, e)?;
        }
        scratch.merge_hot(db, part, append.then_some(water_before))?;
        let fragment_count = scratch.count()?;
        let count = fragment_count
            + if append {
                old_entry.unwrap().row_count
            } else {
                0
            };
        let (summary, ranges) = coverage(db, part, now, cfg)?;
        ensure!(
            summary["verified_rows"].as_u64() == Some(count),
            "full coverage differs from merged/append file count"
        );
        let mut fragment_summary = summary.clone();
        fragment_summary["verified_rows"] = json!(fragment_count);
        let generation = Uuid::new_v4().simple().to_string();
        let new_files = scratch.write(
            &root,
            cfg,
            part,
            &generation,
            &fragment_summary,
            &ranges,
            high,
        )?;
        let mut files = if append {
            old_entry.unwrap().files.clone()
        } else {
            vec![]
        };
        files.extend(new_files);
        if is_compacted {
            compacted.push(part)
        }
        entries.insert(
            part,
            Entry {
                part,
                generation,
                compacted: is_compacted,
                row_count: count,
                high_water_revision: high,
                coverage: summary,
                files,
            },
        );
    }
    // Existing unchanged file generations stay immutable; refresh their coverage.
    for (part, e) in &mut entries {
        let (summary, _) = coverage(db, *part, now, cfg)?;
        ensure!(
            summary["verified_rows"].as_u64() == Some(e.row_count),
            "coverage changed without matching generation"
        );
        e.coverage = summary;
    }
    let manifest = Manifest {
        manifest_version: 1,
        snapshot_id: Uuid::new_v4().simple().to_string(),
        created_ms: now,
        high_water_revision: high,
        schema: wire_schema(),
        partitions: entries.into_values().collect(),
        enabled_exchanges: cfg.collector.exchanges.clone(),
        enabled_intervals: cfg.collector.intervals.clone(),
        legacy_preservation: old.as_ref().and_then(|m| m.legacy_preservation.clone()),
    };
    verify_files(&root, &manifest)?;
    let daily = clock::latest_due(
        now,
        cfg.timezone()?,
        parse_clock(&cfg.storage.daily_publication_time)?,
    )?;
    Ok(PreparedPublication {
        base,
        manifest,
        compacted,
        daily,
    })
}

/// Commit only on the single writer, with the captured high-water revision.
/// Newly collected hot revisions remain outside this prepared snapshot.
pub fn commit(store: &mut Store, prepared: PreparedPublication) -> Result<Manifest> {
    ensure_audit_clear(&store.db)?;
    let PreparedPublication {
        base,
        manifest,
        compacted,
        daily,
    } = prepared;
    let now = manifest.created_ms;
    let high = manifest.high_water_revision;
    verify_files(&store.root, &manifest)?;
    let tx = store
        .db
        .transaction_with_behavior(TransactionBehavior::Immediate)?;
    let state: Option<String> = tx.query_row(
        "SELECT current_snapshot_id FROM archive_state WHERE singleton=1",
        [],
        |r| r.get(0),
    )?;
    ensure!(state == base, "archive base changed");
    let current_revision: i64 =
        tx.query_row("SELECT revision FROM candle_revision", [], |r| r.get(0))?;
    let previous = current(&tx)?.map_or(0, |m| m.high_water_revision);
    ensure!(
        previous <= high && high <= current_revision,
        "prepared high-water revision is invalid"
    );
    let content = String::from_utf8(canonical_json(&manifest)?)?;
    tx.execute(
        "INSERT INTO archive_snapshots VALUES (?,?,?,?)",
        params![manifest.snapshot_id, now, high, content],
    )?;
    for e in &manifest.partitions {
        let p = e.part;
        tx.execute("INSERT INTO archive_partitions VALUES (?,?,?,?,?,?,?) ON CONFLICT(exchange,interval,year,month) DO UPDATE SET generation=excluded.generation,compacted=excluded.compacted,metadata_json=excluded.metadata_json",params![p.exchange.as_str(),p.interval.as_str(),p.year,p.month,e.generation,e.compacted,String::from_utf8(canonical_json(e)?)?])?;
        if compacted.contains(&p) {
            tx.execute(
                "INSERT INTO archive_compactions VALUES (?,?,?,?,?,?,?)",
                params![
                    p.exchange.as_str(),
                    p.interval.as_str(),
                    p.year,
                    p.month,
                    e.generation,
                    now,
                    e.coverage["status"].as_str()
                ],
            )?;
        }
    }
    tx.execute("UPDATE archive_state SET current_snapshot_id=?,last_daily_due_ms=max(COALESCE(last_daily_due_ms,?),?) WHERE singleton=1",params![manifest.snapshot_id,daily,daily])?;
    tx.commit()?;
    publish_pointer(&store.root, &manifest)?;
    Ok(manifest)
}

pub fn publish(store: &mut Store, cfg: &Config, now: i64) -> Result<Manifest> {
    ensure_audit_clear(store.conn())?;
    recover(store)?;
    let prepared = prepare(&store.root, &store.db, cfg, now, true)?;
    commit(store, prepared)
}

pub fn is_due(db: &Connection, cfg: &Config, now: i64, consolidate: bool) -> Result<bool> {
    let daily = clock::latest_due(
        now,
        cfg.timezone()?,
        parse_clock(&cfg.storage.daily_publication_time)?,
    )?;
    let last: Option<i64> = db.query_row(
        "SELECT last_daily_due_ms FROM archive_state WHERE singleton=1",
        [],
        |r| r.get(0),
    )?;
    if last.is_none_or(|last| last < daily) {
        return Ok(true);
    }
    if consolidate {
        let mut catalog = BTreeMap::new();
        let mut stmt =
            db.prepare("SELECT exchange,interval,year,month,compacted FROM archive_partitions")?;
        let mut rows = stmt.query([])?;
        while let Some(r) = rows.next()? {
            catalog.insert(
                Partition {
                    exchange: r.get::<_, String>(0)?.parse()?,
                    interval: r.get::<_, String>(1)?.parse()?,
                    year: r.get(2)?,
                    month: r.get(3)?,
                },
                r.get::<_, bool>(4)?,
            );
        }
        let mut candidates = catalog.keys().copied().collect::<BTreeSet<_>>();
        candidates.extend(eligible_candidates(db, cfg, now)?);
        let after:i64=db.query_row("SELECT COALESCE((SELECT s.high_water_revision FROM archive_snapshots s JOIN archive_state a ON a.current_snapshot_id=s.snapshot_id WHERE a.singleton=1),0)",[],|r|r.get(0))?;
        let high: i64 = db.query_row("SELECT revision FROM candle_revision", [], |r| r.get(0))?;
        let date = clock::utc(now)?;
        let current_start = clock::month_start(date.year(), date.month())?;
        let mut stmt=db.prepare("SELECT DISTINCT m.exchange,h.interval,strftime('%Y',h.open_ms/1000,'unixepoch'),strftime('%m',h.open_ms/1000,'unixepoch') FROM hot_candles h JOIN markets m ON m.id=h.market_id WHERE h.revision>? AND h.revision<=? AND h.open_ms<?")?;
        let mut rows = stmt.query(params![after, high, current_start])?;
        while let Some(r) = rows.next()? {
            candidates.insert(Partition {
                exchange: r.get::<_, String>(0)?.parse()?,
                interval: r.get::<_, String>(1)?.parse()?,
                year: r.get::<_, String>(2)?.parse()?,
                month: r.get::<_, String>(3)?.parse()?,
            });
        }
        for part in candidates {
            if !catalog.get(&part).copied().unwrap_or(false) && part.due(cfg)? <= now {
                return Ok(true);
            }
        }
    }
    Ok(false)
}

pub struct PreparedPrune {
    snapshot_id: String,
    high_water: i64,
    candidates: Vec<(Partition, i64, u64)>,
}
/// Only exact key, value, and revision matches in the committed snapshot
/// authorize hot deletion; archived files and coverage are never removed.
pub fn prepare_prune(
    root: &Path,
    db: &Connection,
    cfg: &Config,
    now: i64,
) -> Result<Option<PreparedPrune>> {
    storage::ensure_replay_root(root)?;
    ensure_audit_clear(db)?;
    let Some(manifest) = current(db)? else {
        return Ok(None);
    };
    verify_current(root, db)?;
    let mut stale = BTreeSet::new();
    let cutoffs = [
        now - i64::from(cfg.storage.hot_5m_hours) * 3600000,
        now - i64::from(cfg.storage.hot_4h_hours) * 3600000,
        now - i64::from(cfg.storage.hot_other_hours) * 3600000,
    ];
    let cutoff = |i: Interval| match i {
        Interval::M5 => cutoffs[0],
        Interval::H4 => cutoffs[1],
        _ => cutoffs[2],
    };
    let mut stmt=db.prepare("SELECT DISTINCT m.exchange,h.interval,strftime('%Y',h.open_ms/1000,'unixepoch'),strftime('%m',h.open_ms/1000,'unixepoch') FROM hot_candles h JOIN markets m ON m.id=h.market_id WHERE h.revision<=? AND h.close_ms<CASE h.interval WHEN '5m' THEN ? WHEN '4h' THEN ? ELSE ? END")?;
    let mut selected = stmt.query(params![
        manifest.high_water_revision,
        cutoffs[0],
        cutoffs[1],
        cutoffs[2]
    ])?;
    while let Some(r) = selected.next()? {
        stale.insert(Partition {
            exchange: r.get::<_, String>(0)?.parse()?,
            interval: r.get::<_, String>(1)?.parse()?,
            year: r.get::<_, String>(2)?.parse()?,
            month: r.get::<_, String>(3)?.parse()?,
        });
    }
    let mut candidates = vec![];
    for p in stale {
        let entry = manifest
            .partitions
            .iter()
            .find(|entry| entry.part == p)
            .context("unpublished hot partition cannot be evicted")?;
        let mut scratch = spill::Scratch::new(root, cfg)?;
        scratch.load(root, cfg, entry)?;
        let count =
            scratch.check_eviction(db, p, manifest.high_water_revision, cutoff(p.interval))?;
        candidates.push((p, cutoff(p.interval), count));
    }
    Ok(Some(PreparedPrune {
        snapshot_id: manifest.snapshot_id,
        high_water: manifest.high_water_revision,
        candidates,
    }))
}
pub fn commit_prune(store: &mut Store, prepared: PreparedPrune) -> Result<usize> {
    ensure_audit_clear(&store.db)?;
    let manifest = verify_current(&store.root, &store.db)?;
    ensure!(
        manifest.snapshot_id == prepared.snapshot_id,
        "published snapshot changed before eviction"
    );
    let tx = store
        .db
        .transaction_with_behavior(TransactionBehavior::Immediate)?;
    let mut deleted = 0;
    for (part, cutoff, count) in prepared.candidates {
        let span = part.span()?;
        let removed=tx.execute("DELETE FROM hot_candles WHERE market_id IN(SELECT id FROM markets WHERE exchange=?) AND interval=? AND open_ms>=? AND open_ms<? AND revision<=? AND close_ms<?",params![part.exchange.as_str(),part.interval.as_str(),span.start_ms,span.end_ms,prepared.high_water,cutoff])?;
        ensure!(
            removed as u64 <= count,
            "hot eviction would remove an unverified row"
        );
        deleted += removed;
    }
    tx.commit()?;
    Ok(deleted)
}
pub fn prune(store: &mut Store, cfg: &Config, now: i64) -> Result<usize> {
    let p = prepare_prune(&store.root, &store.db, cfg, now)?;
    match p {
        Some(p) => commit_prune(store, p),
        None => Ok(0),
    }
}
