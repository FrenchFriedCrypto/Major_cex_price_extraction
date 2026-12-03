//! External key/revision merge in a private, disposable on-disk SQLite table.
//! The authoritative SQLite catalog is never used as sorting scratch. Arrow
//! reads/writes are bounded by groups, regardless of the total partition size.
use super::*;
use rusqlite::Row;

const COLS: &str =
    "symbol,open_us,open,high,low,close,volume,close_us,instrument_id,lifecycle,revision";
const ORDER: &str = "symbol,instrument_id,lifecycle,open_us";
const INSERT: &str = "INSERT INTO prices(symbol,open_us,open,high,low,close,volume,close_us,instrument_id,lifecycle,revision) VALUES (?,?,?,?,?,?,?,?,?,?,?)";
const REPLACE: &str = "INSERT INTO prices(symbol,open_us,open,high,low,close,volume,close_us,instrument_id,lifecycle,revision) VALUES (?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT(instrument_id,lifecycle,open_us) DO UPDATE SET symbol=excluded.symbol,open=excluded.open,high=excluded.high,low=excluded.low,close=excluded.close,volume=excluded.volume,close_us=excluded.close_us,revision=excluded.revision WHERE excluded.revision>prices.revision";

pub(super) fn decode(r: &Row<'_>, offset: usize) -> rusqlite::Result<PriceRow> {
    Ok(PriceRow {
        symbol: r.get(offset)?,
        open_us: r.get(offset + 1)?,
        open: r.get(offset + 2)?,
        high: r.get(offset + 3)?,
        low: r.get(offset + 4)?,
        close: r.get(offset + 5)?,
        volume: r.get(offset + 6)?,
        close_us: r.get(offset + 7)?,
        instrument_id: r.get(offset + 8)?,
        lifecycle: r.get(offset + 9)?,
        revision: r.get(offset + 10)?,
    })
}
fn insert(st: &mut rusqlite::Statement<'_>, r: &PriceRow) -> Result<usize> {
    Ok(st.execute(params![
        r.symbol,
        r.open_us,
        r.open,
        r.high,
        r.low,
        r.close,
        r.volume,
        r.close_us,
        r.instrument_id,
        r.lifecycle,
        r.revision
    ])?)
}
fn group_rows(cfg: &Config) -> usize {
    (cfg.storage.row_group_rows as usize)
        .min((cfg.storage.archive_memory_mib as usize * 1024 * 1024 / 1024).max(1))
}
fn disk_reserve(root: &Path, cfg: &Config) -> Result<()> {
    ensure!(
        fs2::available_space(root)? / 1024 / 1024 >= u64::from(cfg.storage.min_free_mib),
        "insufficient free disk for archive scratch/output"
    );
    Ok(())
}

pub(super) struct Scratch {
    db: Connection,
    _dir: tempfile::TempDir,
}
impl Scratch {
    pub(super) fn new(root: &Path, cfg: &Config) -> Result<Self> {
        disk_reserve(root, cfg)?;
        let staging = root.join("staging");
        mkdir(root, &staging)?;
        let temp = tempfile::Builder::new()
            .prefix("rust-archive-")
            .tempdir_in(staging)?;
        let db = Connection::open(temp.path().join("merge.sqlite"))?;
        // Scratch is never recoverable authority. If interrupted, its files
        // are abandoned without affecting the committed manifest.
        db.execute_batch("PRAGMA journal_mode=OFF; PRAGMA synchronous=OFF; PRAGMA temp_store=FILE; PRAGMA mmap_size=0;")?;
        db.pragma_update(
            None,
            "cache_size",
            -(i64::from(cfg.storage.archive_memory_mib) * 1024 / 4),
        )?;
        db.execute_batch("CREATE TABLE prices(symbol TEXT NOT NULL,open_us INTEGER NOT NULL,open REAL NOT NULL,high REAL NOT NULL,low REAL NOT NULL,close REAL NOT NULL,volume REAL NOT NULL,close_us INTEGER NOT NULL,instrument_id TEXT NOT NULL,lifecycle INTEGER NOT NULL,revision INTEGER NOT NULL,PRIMARY KEY(instrument_id,lifecycle,open_us)) WITHOUT ROWID;")?;
        Ok(Self { db, _dir: temp })
    }
    pub(super) fn load(&mut self, root: &Path, cfg: &Config, entry: &Entry) -> Result<()> {
        let tx = self.db.transaction()?;
        {
            let mut statement = tx.prepare(INSERT)?;
            let mut loaded = 0;
            for info in &entry.files {
                disk_reserve(root, cfg)?;
                let file = safe_path(root, &info.path, "futures")?;
                let rows = read_each(&file, group_rows(cfg), |r| {
                    insert(&mut statement, &r)?;
                    Ok(())
                })
                .context("old generation contains duplicate or invalid rows")?;
                ensure!(rows == info.row_count, "old file count mismatch");
                loaded += rows;
            }
            ensure!(loaded == entry.row_count, "old partition count mismatch");
        }
        tx.commit()?;
        Ok(())
    }
    pub(super) fn merge_hot(
        &mut self,
        source: &Connection,
        part: Partition,
        after: Option<i64>,
    ) -> Result<()> {
        let tx = self.db.transaction()?;
        {
            let mut lookup = tx.prepare(&format!(
                "SELECT {COLS} FROM prices WHERE instrument_id=? AND lifecycle=? AND open_us=?"
            ))?;
            let mut replace = tx.prepare(REPLACE)?;
            each_hot(source, part, None, after, |_, r| {
                if let Some(old) = lookup
                    .query_row(params![r.instrument_id, r.lifecycle, r.open_us], |row| {
                        decode(row, 0)
                    })
                    .optional()?
                {
                    if old.revision > r.revision {
                        return Ok(());
                    }
                    if old.revision == r.revision {
                        ensure!(old == r, "conflicting same-revision row");
                        return Ok(());
                    }
                }
                ensure!(
                    insert(&mut replace, &r)? == 1,
                    "hot revision was not merged"
                );
                Ok(())
            })?;
        }
        tx.commit()?;
        Ok(())
    }
    pub(super) fn count(&self) -> Result<u64> {
        Ok(self
            .db
            .query_row("SELECT count(*) FROM prices", [], |r| r.get(0))?)
    }
    pub(super) fn prove_candidate(
        &self,
        lookup: &mut rusqlite::Statement<'_>,
        r: &PriceRow,
    ) -> Result<()> {
        let found = lookup
            .query_row(params![r.instrument_id, r.lifecycle, r.open_us], |row| {
                decode(row, 0)
            })
            .optional()?;
        ensure!(
            found.as_ref() == Some(r),
            "hot eviction value/key/revision mismatch"
        );
        Ok(())
    }
    pub(super) fn check_eviction(
        &self,
        source: &Connection,
        part: Partition,
        high: i64,
        cutoff: i64,
    ) -> Result<u64> {
        let mut lookup = self.db.prepare(&format!(
            "SELECT {COLS} FROM prices WHERE instrument_id=? AND lifecycle=? AND open_us=?"
        ))?;
        let mut count = 0;
        each_hot(source, part, Some((high, cutoff)), None, |_, r| {
            self.prove_candidate(&mut lookup, &r)?;
            count += 1;
            Ok(())
        })?;
        Ok(count)
    }
    pub(super) fn write(
        &self,
        root: &Path,
        cfg: &Config,
        part: Partition,
        generation: &str,
        summary: &Value,
        ranges: &Coverage,
        high: i64,
    ) -> Result<Vec<FileInfo>> {
        let total = self.count()?;
        ensure!(
            summary["verified_rows"].as_u64() == Some(total),
            "archive rows/verified coverage disagree"
        );
        if total == 0 {
            return Ok(vec![]);
        };
        disk_reserve(root, cfg)?;
        self.db.execute_batch(
            "CREATE INDEX prices_sorted ON prices(symbol,instrument_id,lifecycle,open_us);",
        )?;
        let mut statement = self
            .db
            .prepare(&format!("SELECT {COLS} FROM prices ORDER BY {ORDER}"))?;
        let mut rows = statement.query([])?;
        let mut files = vec![];
        let mut offset = 0_u64;
        let group = group_rows(cfg);
        let per_file = u64::from(cfg.storage.max_file_rows);
        while offset < total {
            disk_reserve(root, cfg)?;
            let size = per_file.min(total - offset);
            let relative = part.relative(generation, files.len())?;
            let path = root.join(&relative);
            let parent = path.parent().context("missing output parent")?;
            mkdir(root, parent)?;
            ensure!(!path.exists(), "generation path already exists");
            let mut tmp = tempfile::NamedTempFile::new_in(parent)?;
            let props = WriterProperties::builder()
                .set_compression(Compression::ZSTD(ZstdLevel::try_new(
                    cfg.storage.compression_level as i32,
                )?))
                .set_max_row_group_size(group)
                .build();
            let mut writer = ArrowWriter::try_new(tmp.as_file_mut(), price_schema(), Some(props))?;
            let mut n = 0_u64;
            let mut min = i64::MAX;
            let mut max = i64::MIN;
            while n < size {
                let take = (size - n).min(group as u64);
                let mut batch_rows = Vec::with_capacity(take as usize);
                for _ in 0..take {
                    let row = decode(
                        rows.next()?
                            .context("scratch row stream ended prematurely")?,
                        0,
                    )?;
                    prove_row(&row, part, ranges, high)?;
                    min = min.min(row.open_us);
                    max = max.max(row.open_us);
                    batch_rows.push(row);
                }
                writer.write(&batch(&batch_rows)?)?;
                n += take;
            }
            writer.close()?;
            tmp.as_file().sync_all()?;
            // Re-open the produced Parquet and compare its exact ordered
            // values against a separate scratch query, one batch at a time.
            let mut verify = self.db.prepare(&format!(
                "SELECT {COLS} FROM prices ORDER BY {ORDER} LIMIT ? OFFSET ?"
            ))?;
            let mut expected = verify.query(params![size as i64, offset as i64])?;
            let actual = read_each(tmp.path(), group, |row| {
                let original =
                    decode(expected.next()?.context("unexpected extra Parquet row")?, 0)?;
                ensure!(
                    original == row,
                    "Parquet readback differs from verified input"
                );
                Ok(())
            })?;
            ensure!(
                actual == size && expected.next()?.is_none(),
                "Parquet readback row count differs"
            );
            let info = FileInfo {
                path: relative,
                size_bytes: tmp.as_file().metadata()?.len(),
                sha256: sha256_file(tmp.path())?,
                row_count: size,
                min_open_us: min,
                max_open_us: max,
            };
            tmp.persist_noclobber(&path)?;
            sync_dir(parent)?;
            files.push(info);
            offset += size;
        }
        ensure!(
            rows.next()?.is_none(),
            "scratch contains unexpected extra rows"
        );
        Ok(files)
    }
}

fn each_hot(
    db: &Connection,
    part: Partition,
    eviction: Option<(i64, i64)>,
    after: Option<i64>,
    mut visit: impl FnMut(i64, PriceRow) -> Result<()>,
) -> Result<()> {
    let span = part.span()?;
    let mut st=db.prepare("SELECT h.market_id,h.symbol,h.open_ms*1000,h.open,h.high,h.low,h.close,h.volume,h.close_ms*1000,m.native_id,m.lifecycle,h.revision FROM hot_candles h JOIN markets m ON m.id=h.market_id WHERE m.exchange=? AND h.interval=? AND h.open_ms>=? AND h.open_ms<? AND (? IS NULL OR h.revision<=?) AND (? IS NULL OR h.close_ms<?) AND (? IS NULL OR h.revision>?)")?;
    let (high, cutoff) = eviction.map_or((None, None), |(h, c)| (Some(h), Some(c)));
    let mut rows = st.query(params![
        part.exchange.as_str(),
        part.interval.as_str(),
        span.start_ms,
        span.end_ms,
        high,
        high,
        cutoff,
        cutoff,
        after,
        after
    ])?;
    while let Some(r) = rows.next()? {
        visit(r.get(0)?, decode(r, 1)?)?;
    }
    Ok(())
}
