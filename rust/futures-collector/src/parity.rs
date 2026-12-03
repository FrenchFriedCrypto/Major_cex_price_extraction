//! Read-only fingerprint of a migration stage. This deliberately does not
//! open the original DuckDB/CSV inputs or change migration verification state.
//! Fingerprints are independent of Arrow batch and row-group boundaries.
use crate::{
    archive::{price_schema, sha256_file},
    storage,
};
use anyhow::{Context, Result, ensure};
use arrow_array::{Array, Float64Array, StringArray};
use arrow_schema::{DataType, Schema};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use serde::Serialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeSet,
    fs::{self, File},
    path::{Component, Path, PathBuf},
    time::Instant,
};

fn managed(root: &Path, rel: &str, prefix: &str) -> Result<PathBuf> {
    let p = Path::new(rel);
    ensure!(
        rel.starts_with(prefix)
            && !rel.contains(['\\', ':'])
            && p.components().all(|c| matches!(c, Component::Normal(_))),
        "invalid parity inventory path {rel}"
    );
    let root = root.canonicalize()?;
    let full = root.join(p);
    ensure!(
        full.canonicalize()?.starts_with(&root),
        "parity inventory path escaped root"
    );
    Ok(full)
}
fn text<'a>(v: &'a Value, k: &str) -> Result<&'a str> {
    v[k].as_str().with_context(|| format!("missing {k}"))
}
fn integer(v: &Value, k: &str) -> Result<u64> {
    v[k].as_u64().with_context(|| format!("missing {k}"))
}
fn expected_schema(preserved: bool) -> Schema {
    let schema = price_schema();
    if !preserved {
        return schema.as_ref().clone();
    }
    let mut fields: Vec<_> = schema.fields()[..8]
        .iter()
        .enumerate()
        .map(|(i, f)| f.as_ref().clone().with_nullable((2..7).contains(&i)))
        .collect();
    fields.push(arrow_schema::Field::new(
        "Source file",
        DataType::Utf8,
        false,
    ));
    fields.push(arrow_schema::Field::new(
        "Preservation reason",
        DataType::Utf8,
        false,
    ));
    Schema::new(fields)
}

#[derive(Serialize)]
struct ColumnFingerprint {
    name: String,
    values_sha256: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    lengths_sha256: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    validity_sha256: Option<String>,
}
struct ColumnHasher {
    values: Sha256,
    lengths: Option<Sha256>,
    validity: Option<Sha256>,
}
impl ColumnHasher {
    fn new(field: &arrow_schema::Field) -> Self {
        Self {
            values: Sha256::new(),
            lengths: (field.data_type() == &DataType::Utf8).then(Sha256::new),
            validity: field.is_nullable().then(Sha256::new),
        }
    }
    fn update(&mut self, array: &dyn Array) -> Result<()> {
        if let Some(valid) = self.validity.as_mut() {
            let bytes = (0..array.len())
                .map(|i| u8::from(array.is_valid(i)))
                .collect::<Vec<_>>();
            valid.update(bytes);
        } else {
            ensure!(
                array.null_count() == 0,
                "non-nullable price column has nulls"
            )
        }
        if let Some(a) = array.as_any().downcast_ref::<StringArray>() {
            ensure!(a.null_count() == 0, "unexpected nullable strings");
            let offsets = a.value_offsets();
            let mut lengths = Vec::with_capacity(a.len() * 4);
            for w in offsets.windows(2) {
                lengths.extend_from_slice(&u32::try_from(w[1] - w[0])?.to_le_bytes());
            }
            self.lengths
                .as_mut()
                .context("unexpected string column")?
                .update(lengths);
            self.values
                .update(&a.value_data()[offsets[0] as usize..offsets[a.len()] as usize]);
        } else if array.null_count() > 0 {
            let a = array
                .as_any()
                .downcast_ref::<Float64Array>()
                .context("unexpected nullable numeric type")?;
            let mut bytes = Vec::with_capacity(a.len() * 8);
            for i in 0..a.len() {
                let bits = if a.is_null(i) {
                    0
                } else {
                    a.value(i).to_bits()
                };
                bytes.extend_from_slice(&bits.to_le_bytes());
            }
            self.values.update(bytes);
        } else {
            ensure!(
                matches!(
                    array.data_type(),
                    DataType::Float64 | DataType::Int64 | DataType::Timestamp(_, _)
                ),
                "unsupported fingerprint column type"
            );
            let data = array.to_data();
            let start = data.offset() * 8;
            let end = start + data.len() * 8;
            self.values
                .update(&data.buffers()[0].as_slice()[start..end]);
        }
        Ok(())
    }
    fn finish(self, name: String) -> ColumnFingerprint {
        ColumnFingerprint {
            name,
            values_sha256: format!("{:x}", self.values.finalize()),
            lengths_sha256: self.lengths.map(|h| format!("{:x}", h.finalize())),
            validity_sha256: self.validity.map(|h| format!("{:x}", h.finalize())),
        }
    }
}

pub fn fingerprint_file(path: &Path, preserved: bool, expected_rows: u64) -> Result<Value> {
    let expected = expected_schema(preserved);
    let builder = ParquetRecordBatchReaderBuilder::try_new(File::open(path)?)?;
    ensure!(
        builder.schema().fields() == expected.fields(),
        "Parquet schema mismatch: {}",
        path.display()
    );
    ensure!(
        builder.metadata().file_metadata().num_rows() == expected_rows as i64,
        "Parquet footer count mismatch"
    );
    let mut columns = expected
        .fields()
        .iter()
        .map(|f| ColumnHasher::new(f))
        .collect::<Vec<_>>();
    let mut count = 0_u64;
    for batch in builder.with_batch_size(122880).build()? {
        let batch = batch?;
        count += batch.num_rows() as u64;
        for (h, a) in columns.iter_mut().zip(batch.columns()) {
            h.update(a.as_ref())?
        }
    }
    ensure!(
        count == expected_rows,
        "decoded Parquet row count differs from footer"
    );
    let hashes = columns
        .into_iter()
        .zip(expected.fields())
        .map(|(h, f)| h.finish(f.name().clone()))
        .collect::<Vec<_>>();
    Ok(json!({"row_count":count,"columns":hashes}))
}

pub fn fingerprint_stage(root: &Path, dataset: Option<&str>) -> Result<Value> {
    ensure!(
        cfg!(target_endian = "little"),
        "fingerprint wire encoding requires a little-endian host"
    );
    let started = Instant::now();
    let root = root.canonicalize()?;
    let report: Value =
        serde_json::from_slice(&fs::read(root.join("metadata/migration_report.json"))?)?;
    let db = storage::open_readonly(&root)?;
    db.execute_batch("BEGIN")?;
    let state: String = db.query_row(
        "SELECT status FROM migration_state WHERE singleton=1",
        [],
        |r| r.get(0),
    )?;
    ensure!(
        report["status"].as_str() == Some(state.as_str()),
        "migration state/report mismatch"
    );
    let count: i64 = db.query_row("SELECT count(*) FROM migration_partitions", [], |r| {
        r.get(0)
    })?;
    let partitions = report["partitions"]
        .as_array()
        .context("missing partition report")?;
    ensure!(
        count == partitions.len() as i64,
        "migration partition count mismatch"
    );
    let mut paths = BTreeSet::new();
    let mut files = vec![];
    let mut canonical = 0_u64;
    let mut preserved_count = 0_u64;
    let mut total_partitions = 0;
    let mut datasets = BTreeSet::new();
    for p in partitions {
        let part = p["partition"].as_array().context("invalid partition key")?;
        ensure!(part.len() == 4, "invalid partition key");
        let key = format!(
            "{}/{}",
            part[0].as_str().context("invalid exchange")?,
            part[1].as_str().context("invalid interval")?
        );
        if dataset.is_some_and(|d| d != key) {
            continue;
        }
        datasets.insert(key.clone());
        total_partitions += 1;
        for (kind, field, count_field, prefix, preserved) in [
            (
                "canonical",
                "verified_files",
                "verified_rows",
                "futures/",
                false,
            ),
            (
                "preserved",
                "preservation_files",
                "preserved_rows",
                "legacy/futures/",
                true,
            ),
        ] {
            let mut rows = 0_u64;
            for f in p[field].as_array().context("missing file inventory")? {
                let rel = text(f, "path")?;
                ensure!(
                    paths.insert(rel.to_owned()),
                    "duplicate file in migration report"
                );
                let path = managed(&root, rel, prefix)?;
                let size = integer(f, "size_bytes")?;
                let expected = integer(f, "row_count")?;
                ensure!(path.metadata()?.len() == size, "file size mismatch {rel}");
                let hash = sha256_file(&path)?;
                ensure!(hash == text(f, "sha256")?, "file SHA mismatch {rel}");
                let fingerprint = fingerprint_file(&path, preserved, expected)
                    .with_context(|| format!("decode {rel}"))?;
                rows += expected;
                files.push(json!({"path":rel,"dataset":key,"kind":kind,"size_bytes":size,"sha256":hash,"fingerprint":fingerprint}));
                if files.len() % 100 == 0 {
                    eprintln!(
                        "Rust fingerprint: {} price files, {} decoded rows",
                        files.len(),
                        canonical + preserved_count + rows
                    );
                }
            }
            ensure!(
                rows == integer(p, count_field)?,
                "partition row count mismatch"
            );
            if preserved {
                preserved_count += rows
            } else {
                canonical += rows
            }
        }
    }
    ensure!(!datasets.is_empty(), "no datasets matched parity selection");
    if dataset.is_none() {
        ensure!(
            canonical == integer(&report, "verified_rows")?
                && preserved_count == integer(&report, "preserved_rows")?
                && canonical + preserved_count == integer(&report, "source_rows")?,
            "stage report total mismatch"
        );
    }
    let mut metadata = vec![];
    for d in report["datasets"]
        .as_array()
        .context("missing dataset report")?
    {
        if dataset.is_some_and(|wanted| d["key"].as_str() != Some(wanted)) {
            continue;
        }
        for f in d["metadata_files"]
            .as_array()
            .context("missing metadata files")?
        {
            let rel = text(f, "path")?;
            let full = managed(&root, rel, "legacy/metadata/")?;
            let len = full.metadata()?.len();
            let hash = sha256_file(&full)?;
            ensure!(
                len == integer(f, "size_bytes")? && hash == text(f, "sha256")?,
                "staged DB metadata mismatch"
            );
            metadata.push(json!({"path":rel,"size_bytes":len,"sha256":hash}));
        }
    }
    for f in report["inventory"]["symbol_metadata"]
        .as_array()
        .context("missing symbol metadata")?
    {
        let rel = format!("legacy/metadata/symbols/{}", text(f, "path")?);
        let full = managed(&root, &rel, "legacy/metadata/symbols/")?;
        let size = full.metadata()?.len();
        ensure!(
            size == integer(&f["fingerprint"]["file"], "size")?,
            "symbol metadata size differs"
        );
        metadata.push(json!({"path":rel,"size_bytes":size,"sha256":sha256_file(&full)?}));
    }
    Ok(
        json!({"migration_status":state,"datasets":datasets,"partition_count":total_partitions,"canonical_rows":canonical,"preserved_rows":preserved_count,"files":files,"metadata":metadata,"elapsed_seconds":started.elapsed().as_secs_f64()}),
    )
}
