"""Read-only historical conversion into a separately activated collector root.

Every source row is represented either in the verified active archive or in
the explicitly separate, value-preserving exception dataset. Original files
are never modified. A deep independent verification is required for activation.
"""

import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import contextmanager
import csv
from dataclasses import replace
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import tempfile
import time
import uuid

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from collector_archive import ArchivePublisher, PreparedPublication, _write_generation, _validate_relation
from collector_archive_common import (
    ArchiveError, LEGACY_RAW_SCHEMA, PRESERVATION_SCHEMA, PRICE_SCHEMA, Partition,
    atomic_write, check_free_space, check_parquet_file, check_preservation,
    durable_mkdir, flush_file, fsync_directory, json_bytes, partition_coverage,
    safe_file, safe_legacy_file, sha256_file,
)
from collector_config import load_config
from collector_state import Registry, latest_refresh_due_ms
from futures_common import (
    INTERVAL_MS, coerce_epoch_ms, floor_to_candle_boundary, interprocess_file_lock,
    next_candle_open_ms, settled_candle_end_ms, utc_now_ms,
)


RAW_COLUMNS = tuple(field.name for field in LEGACY_RAW_SCHEMA)
RAW_SQL = ", ".join(f'"{name}"' for name in RAW_COLUMNS)
PROJECT_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_SOURCE = PROJECT_ROOT / "data" / "legacy-prices" / "futures"
DEFAULT_SYMBOLS = PROJECT_ROOT / "Symbols" / "futures"
DEFAULT_CONFIG = Path(__file__).with_name("collector.toml")
MARKER = "metadata/migration_inventory.json"


def sql_literal(value):
    return "'" + str(value).replace("'", "''") + "'"


def fingerprint(path):
    def stat(p):
        s = p.stat()
        return {"size": s.st_size, "mtime_ns": s.st_mtime_ns, "inode": s.st_ino, "device": s.st_dev}
    result = {"file": stat(path)}
    if path.suffix.lower() == ".duckdb":
        wal = path.with_name(path.name + ".wal")
        result["wal"] = stat(wal) if wal.exists() else None
    return result


def _source_file(root, path):
    if path.is_symlink() or not path.resolve().is_relative_to(root) or not path.is_file():
        raise ArchiveError(f"unsafe source file: {path}")
    return {"path": path.relative_to(root).as_posix(), "fingerprint": fingerprint(path)}


def build_inventory(source, symbols, only=None):
    source = Path(source).expanduser().resolve()
    if (source / "futures").is_dir():
        source = (source / "futures").resolve()
    if not source.is_dir():
        raise ArchiveError(f"legacy futures directory not found: {source}")
    symbols = Path(symbols).expanduser().resolve() if symbols is not None else None
    if symbols is not None and not symbols.is_dir():
        raise ArchiveError(f"legacy symbol metadata directory not found: {symbols}")
    datasets = {}
    def add(exchange, interval, path, kind, symbol=None):
        if interval not in INTERVAL_MS:
            raise ArchiveError(f"unrecognized legacy timeframe: {path}")
        entry = {**_source_file(source, path), "kind": kind, "symbol": symbol}
        datasets.setdefault(f"{exchange}/{interval}", []).append(entry)
    for exchange_dir in sorted(source.iterdir()):
        if not exchange_dir.is_dir() or exchange_dir.name.startswith("."):
            continue
        if exchange_dir.is_symlink() or not re.fullmatch(r"[a-z0-9_]+", exchange_dir.name):
            raise ArchiveError(f"unsafe legacy exchange directory: {exchange_dir}")
        exchange = exchange_dir.name
        for item in sorted(exchange_dir.iterdir()):
            if item.name.startswith("."):
                continue
            if item.is_file() and item.name.endswith(".duckdb"):
                add(exchange, item.stem, item, "duckdb")
            elif item.is_file() and item.name.endswith((".csv", ".csv.gz")):
                name = item.name.removesuffix(".gz").removesuffix(".csv")
                add(exchange, name, item, "csv")
            elif item.is_dir():
                files = [p for p in sorted(item.iterdir()) if p.is_file() and
                         not p.name.startswith(".") and p.name.endswith((".csv", ".csv.gz"))]
                if files and item.is_symlink():
                    raise ArchiveError(f"unsafe legacy CSV directory: {item}")
                for path in files:
                    symbol = path.name.removesuffix(".gz").removesuffix(".csv")
                    add(exchange, item.name, path, "csv", symbol)
    if not datasets:
        raise ArchiveError("no legacy DuckDB or CSV futures datasets found")
    keys = sorted(datasets)
    selection = list(dict.fromkeys(only or keys))
    if set(selection) - set(keys):
        raise ArchiveError(f"requested legacy datasets do not exist: {set(selection)-set(keys)}")
    metadata = []
    if symbols:
        for path in sorted(symbols.rglob("*")):
            if path.is_file() and path.suffix.lower() in {".csv", ".txt"}:
                metadata.append(_source_file(symbols, path))
    return {"source_root": str(source), "symbols_root": str(symbols) if symbols else None,
            "all_datasets": keys, "selection": sorted(selection),
            "complete_selection": set(selection) == set(keys),
            "datasets": [{"key": key, "files": datasets[key]} for key in sorted(selection)],
            "symbol_metadata": metadata}


def check_inventory(inventory):
    current = build_inventory(inventory["source_root"], inventory["symbols_root"], inventory["selection"])
    if current != inventory:
        raise ArchiveError("legacy source inventory or fingerprint changed; take a new consistent source stage")


def _checked_copy(source, target, expected):
    if fingerprint(source) != expected:
        raise ArchiveError(f"source changed before copy: {source}")
    durable_mkdir(target.parent)
    if target.exists():
        if sha256_file(source) != sha256_file(target):
            raise ArchiveError(f"existing staged metadata differs: {target}")
    else:
        fd, name = tempfile.mkstemp(prefix=".copy-", dir=target.parent)
        os.close(fd)
        try:
            shutil.copyfile(source, name)
            if fingerprint(source) != expected or sha256_file(source) != sha256_file(name):
                raise ArchiveError(f"source changed while copying: {source}")
            flush_file(name)
            os.replace(name, target)
            fsync_directory(target.parent)
        finally:
            Path(name).unlink(missing_ok=True)
    if fingerprint(source) != expected:
        raise ArchiveError(f"source changed during copy: {source}")


def _file_info(root, path, **extra):
    return {"path": path.relative_to(root).as_posix(), "size_bytes": path.stat().st_size,
            "sha256": sha256_file(path), **extra}


def _copy_symbol_metadata(config, inventory, *, verify=False):
    if not inventory["symbols_root"]:
        return []
    root = Path(inventory["symbols_root"])
    result = []
    for entry in inventory["symbol_metadata"]:
        path = safe_legacy_file(config.data_directory, "legacy/metadata/symbols/" + entry["path"])
        if verify and not path.is_file():
            raise ArchiveError(f"staged symbol metadata is missing: {path}")
        _checked_copy(root / entry["path"], path, entry["fingerprint"])
        result.append(_file_info(config.data_directory, path))
    return result


def _metadata_for(config, exchange):
    root = config.data_directory / "legacy" / "metadata" / "symbols"
    listing, listed, delisted = {}, set(), set()
    for path, target in ((root / f"{exchange}_symbols.csv", listed),
                         (root / "Delisted" / f"{exchange}_delisted_symbols.csv", delisted),
                         (root / f"{exchange}_delisted.txt", delisted)):
        if path.exists():
            with path.open(encoding="utf-8-sig", newline="") as f:
                for row in csv.reader(f):
                    if row and row[0].strip() and row[0].strip().upper() not in {"SYMBOL", "SYMBOLS"}:
                        target.add(row[0].strip())
    path = root / f"{exchange}_symbols_metadata.csv"
    if path.exists():
        with path.open(encoding="utf-8-sig", newline="") as f:
            reader = csv.DictReader(f)
            if not {"Symbol", "Listing time ms"} <= set(reader.fieldnames or ()):
                raise ArchiveError(f"unknown listing metadata schema: {path}")
            for row in reader:
                symbol = row["Symbol"].strip()
                value = coerce_epoch_ms(row["Listing time ms"])
                if not symbol or value is None:
                    raise ArchiveError(f"invalid listing metadata row in {path}")
                if symbol in listing and listing[symbol] != value:
                    raise ArchiveError(f"conflicting listing metadata for {exchange}/{symbol}")
                listing[symbol] = value
    return listed, delisted, listing


@contextmanager
def open_dataset(config, inventory, dataset, scratch):
    """Hold a native read-only DuckDB snapshot; copy CSVs into private scratch."""
    root = Path(inventory["source_root"])
    dbs = [entry for entry in dataset["files"] if entry["kind"] == "duckdb"]
    if len(dbs) > 1:
        raise ArchiveError("multiple DuckDB source files for one legacy dataset")
    for source in dataset["files"]:
        if fingerprint(root / source["path"]) != source["fingerprint"]:
            raise ArchiveError(f"source changed: {source['path']}")
    check_free_space(config)
    settings = {"threads": str(config.archive_threads), "memory_limit": f"{config.archive_memory_mib}MiB",
                "preserve_insertion_order": "false",
                "temp_directory": str(scratch / "spill"),
                "max_temp_directory_size": f"{max(0, shutil.disk_usage(config.data_directory).free//2**20-config.min_free_mib)}MiB"}
    path = root / dbs[0]["path"] if dbs else ":memory:"
    with duckdb.connect(str(path), read_only=bool(dbs), config=settings) as con:
        con.execute("SET TimeZone='UTC'")
        con.execute("BEGIN TRANSACTION")
        try:
            selects = []
            primary_key = False
            native_open_type = None
            for index, source in enumerate(dataset["files"]):
                if source["kind"] == "duckdb":
                    schema = con.execute("DESCRIBE price_history").fetchall()
                    if [row[0] for row in schema] != list(RAW_COLUMNS):
                        raise ArchiveError(f"unexpected legacy price schema: {source['path']}")
                    if (schema[0][1] != "VARCHAR" or any(row[1] != "DOUBLE" for row in schema[2:7])
                            or any(schema[i][1] not in {"TIMESTAMP", "TIMESTAMP_S", "TIMESTAMP_MS",
                                                        "TIMESTAMP WITH TIME ZONE"} for i in (1, 7))):
                        raise ArchiveError("legacy price types require explicit lossless conversion")
                    primary_key = [row[0] for row in schema if row[3] == "PRI"] == ["Symbol", "Open time"]
                    if len(dataset["files"]) == 1:
                        native_open_type = schema[1][1]
                        con.execute(f'CREATE TEMP VIEW legacy_native_rows AS SELECT {RAW_SQL}, '
                                    f'{sql_literal(source["path"])} AS "Source file" FROM price_history')
                    expression = "price_history"
                    symbol = '"Symbol"'
                else:
                    copied = scratch / f"csv-{index}{'.csv.gz' if source['path'].endswith('.gz') else '.csv'}"
                    _checked_copy(root / source["path"], copied, source["fingerprint"])
                    expression = (f"read_csv({sql_literal(copied)},header=true,all_varchar=true,"
                                  "strict_mode=true,normalize_names=false)")
                    schema = [row[0] for row in con.execute(f"DESCRIBE SELECT * FROM {expression}").fetchall()]
                    required = set(RAW_COLUMNS[1:])
                    if set(schema) not in (required, set(RAW_COLUMNS)):
                        raise ArchiveError(f"unexpected legacy CSV columns: {source['path']}")
                    if "Symbol" in schema:
                        symbol = '"Symbol"'
                        if source["symbol"] is not None and con.execute(
                            f'SELECT 1 FROM {expression} WHERE "Symbol" IS DISTINCT FROM ? LIMIT 1',
                            (source["symbol"],)).fetchone():
                            raise ArchiveError(f"CSV symbol differs from its filename: {source['path']}")
                    elif source["symbol"] is not None:
                        symbol = sql_literal(source["symbol"])
                    else:
                        raise ArchiveError("aggregate CSV must contain Symbol")
                selects.append(
                    f'SELECT CAST({symbol} AS VARCHAR) AS "Symbol", '
                    'CAST("Open time" AS TIMESTAMPTZ) AS "Open time", '
                    + ", ".join(f'CAST("{name}" AS DOUBLE) AS "{name}"' for name in RAW_COLUMNS[2:7])
                    + ', CAST("Close time" AS TIMESTAMPTZ) AS "Close time", '
                    + f'{sql_literal(source["path"])} AS "Source file" FROM {expression}')
            con.execute("CREATE TEMP VIEW legacy_rows AS " + " UNION ALL ".join(selects))
            check_rows = "legacy_native_rows" if native_open_type else "legacy_rows"
            if con.execute(f"""SELECT 1 FROM {check_rows} WHERE "Symbol" IS NULL OR "Symbol"=''
                OR "Open time" IS NULL OR "Close time" IS NULL OR NOT isfinite("Open time")
                OR NOT isfinite("Close time") OR epoch_us("Open time")<0
                OR epoch_us("Open time")>=epoch_us(TIMESTAMP '9999-01-01') LIMIT 1""").fetchone():
                raise ArchiveError("legacy source has invalid/unpartitionable primary keys; original retained")
            yield con, bool(dbs and len(dataset["files"]) == 1 and primary_key), native_open_type
            for source in dataset["files"]:
                if fingerprint(root / source["path"]) != source["fingerprint"]:
                    raise ArchiveError(f"source changed during conversion: {source['path']}")
        finally:
            con.rollback()


def _import_markets(registry, con, exchange, interval, metadata, now, *, native=False):
    listed, delisted, listing = metadata
    source = "legacy_native_rows" if native else "legacy_rows"
    observed = {row[0]: (row[1], row[2]) for row in con.execute(
        f"""SELECT "Symbol",min(epoch_ms("Open time")),max(epoch_ms("Close time"))
           FROM {source} GROUP BY "Symbol" """).fetchall()}
    with registry.transaction():
        db = registry.db
        db.executemany(
            """INSERT INTO legacy_market_observations VALUES(?,?,?,?)
               ON CONFLICT(exchange,symbol) DO UPDATE SET
                first_ms=MIN(legacy_market_observations.first_ms,excluded.first_ms),
                last_ms=MAX(legacy_market_observations.last_ms,excluded.last_ms)""",
            ((exchange, symbol, first, last) for symbol,(first,last) in observed.items()))
        aggregate = {r["symbol"]:(r["first_ms"],r["last_ms"]) for r in db.execute(
            "SELECT * FROM legacy_market_observations WHERE exchange=?", (exchange,))}
        for symbol in sorted(set(observed) | listed | delisted | set(listing)):
            first, last = aggregate.get(symbol, (now, now))
            ended = last if symbol in delisted else None
            db.execute(
                """INSERT INTO markets(exchange,native_id,lifecycle,symbol,product,settlement,listing_ms,
                   first_seen_ms,last_seen_ms,status,snapshot_version,ended_ms)
                   VALUES(?,?,1,?,'perpetual',?,?,?,?,?,0,?)
                   ON CONFLICT(exchange,native_id,lifecycle) DO UPDATE SET
                   first_seen_ms=excluded.first_seen_ms,last_seen_ms=excluded.last_seen_ms,
                   ended_ms=excluded.ended_ms""",
                (exchange, symbol, symbol, "USDC" if exchange == "hyperliquid" else "USDT",
                 listing.get(symbol), first, last, "delisted" if ended is not None else "suspect", ended))
            db.execute(
                """INSERT OR IGNORE INTO legacy_market_identity(exchange,symbol,canonical_native_id,
                   declared_listing_ms,legacy_delisted) VALUES(?,?,?,?,?)""",
                (exchange, symbol, symbol, listing.get(symbol), int(symbol in delisted)))


def _grid_expressions(interval):
    if interval in ("1M", "1w"):
        unit = "month" if interval == "1M" else "week"
        boundary = f"""epoch_us("Open time"+INTERVAL 1 {unit.upper()})"""
        off_grid = f"""date_trunc('{unit}',"Open time")<>"Open time" """
    else:
        width = INTERVAL_MS[interval] * 1000
        boundary = f'(epoch_us("Open time")+{width})'
        off_grid = f'epoch_us("Open time")%{width}<>0'
    return boundary, off_grid


def _partition_source(con, part, native_open_type=None, *, materialize=True):
    start, end = (ms * 1000 for ms in part.bounds)
    # With UTC set by open_dataset, casting month *bounds* to the native
    # timestamp type is equivalent to casting every timestamp before filtering.
    # Native bounds permit DuckDB's storage-level predicate/zone-map pruning.
    if native_open_type is not None:
        if native_open_type not in {"TIMESTAMP", "TIMESTAMP_S", "TIMESTAMP_MS", "TIMESTAMP WITH TIME ZONE"}:
            raise ArchiveError("unsupported native migration timestamp type")
        select = ('SELECT "Symbol", make_timestamptz(epoch_us("Open time")) AS "Open time", '
                  + ', '.join(f'"{c}"' for c in RAW_COLUMNS[2:7])
                  + ', make_timestamptz(epoch_us("Close time")) AS "Close time", "Source file" '
                  + 'FROM legacy_native_rows WHERE '
                  + f'"Open time">=CAST(make_timestamptz({start}) AS {native_open_type}) '
                  + f'AND "Open time"<CAST(make_timestamptz({end}) AS {native_open_type})')
    else:
        select = (f'SELECT * FROM legacy_rows WHERE "Open time">=make_timestamptz({start}) '
                  f'AND "Open time"<make_timestamptz({end})')
    kind = "TABLE" if materialize else "VIEW"
    con.execute(f"CREATE OR REPLACE TEMP {kind} partition_raw AS " + select)


def _classify(con, part, listing, now, config, unique):
    boundary, off_grid = _grid_expressions(part.interval)
    settled = settled_candle_end_ms(part.interval, now,
                                   settlement_delay_ms=config.settlement_delay_seconds*1000)*1000
    limits = pa.table({"symbol": pa.array(list(listing), type=pa.string()),
                       "first_open_us": pa.array([floor_to_candle_boundary(part.interval, value)*1000
                                                  for value in listing.values()], type=pa.int64())})
    con.register("legacy_listing_limits", limits)
    # An exact duplicate is represented once in active data and once per
    # extra source record in preservation. Conflicting keys are never guessed.
    if unique:
        ranked = "SELECT *,1 AS copies,1 AS variants,1 AS occurrence FROM partition_raw"
    else:
        ranked = """SELECT *,
            count(*) OVER key_window AS copies,
            count(DISTINCT row("Open","High","Low","Close","Volume","Close time")) OVER key_window AS variants,
            row_number() OVER (PARTITION BY "Symbol","Open time" ORDER BY "Source file") AS occurrence
            FROM partition_raw WINDOW key_window AS (PARTITION BY "Symbol","Open time")"""
    con.execute(f"""CREATE OR REPLACE TEMP TABLE classified AS
        SELECT r.*, {boundary} AS next_us,
        CASE WHEN variants>1 THEN 'conflicting_source_key'
             WHEN occurrence>1 THEN 'duplicate_source_record'
             WHEN {' OR '.join(f'"{c}" IS NULL OR NOT isfinite("{c}")' for c in RAW_COLUMNS[2:7])}
                  OR least("Open","High","Low","Close")<=0 OR "Volume"<0
                  OR "High"<greatest("Open","Low","Close") OR "Low">least("Open","High","Close")
                  THEN 'invalid_ohlcv'
             WHEN {off_grid} THEN 'noncanonical_open_grid'
             WHEN epoch_us("Close time") NOT IN ({boundary}-1000,{boundary}-1000000)
                  THEN 'noncanonical_close_time'
             WHEN {boundary}>{settled} THEN 'unsettled'
             WHEN epoch_us("Open time")<l.first_open_us THEN 'before_declared_listing'
             ELSE NULL END AS reason
        FROM ({ranked}) r LEFT JOIN legacy_listing_limits l ON r."Symbol"=l.symbol""")
    con.execute(f"""CREATE OR REPLACE TEMP VIEW valid_rows AS SELECT {RAW_SQL},
        "Symbol" AS "Instrument id",1::BIGINT AS "Lifecycle",0::BIGINT AS "Revision"
        FROM classified WHERE reason IS NULL""")
    con.execute(f"""CREATE OR REPLACE TEMP VIEW preserved_rows AS SELECT {RAW_SQL},
        "Source file",reason AS "Preservation reason" FROM classified WHERE reason IS NOT NULL""")


def _write_preserved(con, part, generation, config, scratch):
    query = con.execute(f"""SELECT * FROM preserved_rows ORDER BY "Symbol","Open time",
                        "Source file","Preservation reason" """)
    reader = query.to_arrow_reader(config.row_group_rows)
    paths, writer, rows = [], None, 0
    try:
        for batch in reader:
            table = pa.Table.from_batches([batch]).cast(PRESERVATION_SCHEMA)
            if not table.num_rows:
                continue
            if writer is None or rows + table.num_rows > config.max_file_rows:
                if writer is not None:
                    writer.close()
                path = scratch / f"preserved-{len(paths):04d}.parquet"
                writer = pq.ParquetWriter(path, PRESERVATION_SCHEMA, compression="zstd",
                                          compression_level=config.compression_level)
                paths.append(path)
                rows = 0
            writer.write_table(table, row_group_size=config.row_group_rows)
            rows += table.num_rows
    finally:
        reader.close()
        if writer is not None:
            writer.close()
    files = []
    for index, path in enumerate(paths):
        parquet = pq.ParquetFile(path)
        try:
            count = parquet.metadata.num_rows
            if parquet.schema_arrow != PRESERVATION_SCHEMA:
                raise ArchiveError("preserved row schema changed")
        finally:
            parquet.close()
        relative = "legacy/" + str(part.relative_file(generation, index))
        final = safe_legacy_file(config.data_directory, relative)
        durable_mkdir(final.parent)
        if final.exists():
            raise ArchiveError("preservation generation already exists")
        flush_file(path)
        os.replace(path, final)
        fsync_directory(final.parent)
        files.append(_file_info(config.data_directory, final, row_count=count))
    return files


def _compare_partition(con, config, active, preserved, *, unique=False):
    """Exact multiset comparison incl nullable/NaN values and duplicate records."""
    root = config.data_directory
    selects = []
    for entries, safe in ((active["files"], safe_file), (preserved["files"], safe_legacy_file)):
        if entries:
            paths = "[" + ",".join(sql_literal(safe(root, f["path"])) for f in entries) + "]"
            selects.append(f"SELECT {RAW_SQL} FROM read_parquet({paths}, hive_partitioning=false)")
    if selects:
        con.execute("CREATE OR REPLACE TEMP VIEW converted_rows AS " + " UNION ALL ".join(selects))
    else:
        con.execute(f"CREATE OR REPLACE TEMP VIEW converted_rows AS SELECT {RAW_SQL} FROM partition_raw WHERE FALSE")
    source_count = con.execute("SELECT count(*) FROM partition_raw").fetchone()[0]
    target_count = con.execute("SELECT count(*) FROM converted_rows").fetchone()[0]
    if source_count != target_count or source_count != active["row_count"] + preserved["row_count"]:
        raise ArchiveError("source/converted migration row counts differ")
    if unique:
        # A native primary key guarantees distinct source rows. With equal
        # cardinality, finding each complete source row proves a bijection.
        differences = " OR ".join(f's."{col}" IS DISTINCT FROM t."{col}"' for col in RAW_COLUMNS[2:])
        mismatch = con.execute(f"""SELECT 1 FROM partition_raw s LEFT JOIN converted_rows t
            USING ("Symbol","Open time") WHERE t."Symbol" IS NULL OR {differences} LIMIT 1""").fetchone()
    else:
        # Equal counts and an empty multiset difference imply equality in both
        # directions, including duplicate rows and nullable legacy values.
        mismatch = con.execute(f"""SELECT 1 FROM (SELECT {RAW_SQL} FROM partition_raw
            EXCEPT ALL SELECT {RAW_SQL} FROM converted_rows) LIMIT 1""").fetchone()
    if mismatch:
        raise ArchiveError("migration value-level bidirectional difference")
    return source_count


def _coverage_ranges(con, part):
    return con.execute("""WITH points AS (
        SELECT "Symbol" AS symbol,epoch_ms("Open time") AS start_ms,(next_us//1000)::BIGINT AS end_ms
        FROM classified WHERE reason IS NULL
    ), breaks AS (
        SELECT *,CASE WHEN lag(end_ms) OVER (PARTITION BY symbol ORDER BY start_ms)=start_ms
                    THEN 0 ELSE 1 END AS boundary FROM points
    ), islands AS (
        SELECT *,sum(boundary) OVER (PARTITION BY symbol ORDER BY start_ms ROWS UNBOUNDED PRECEDING) AS island
        FROM breaks
    ) SELECT symbol,min(start_ms),max(end_ms) FROM islands GROUP BY symbol,island ORDER BY symbol,min(start_ms)""")


def _add_coverage(registry, part, ranges):
    db = registry.db
    identities = {r["symbol"]: r["id"] for r in db.execute(
        "SELECT id,symbol FROM markets WHERE exchange=? AND lifecycle=1", (part.exchange,))}
    for symbol, start, end in ranges:
        market_id = identities[symbol]
        touching = db.execute("""SELECT start_ms,end_ms FROM verified_coverage
            WHERE market_id=? AND interval=? AND start_ms<=? AND end_ms>=?""",
            (market_id, part.interval, end, start)).fetchall()
        a = min([start] + [r["start_ms"] for r in touching])
        b = max([end] + [r["end_ms"] for r in touching])
        db.executemany("DELETE FROM verified_coverage WHERE market_id=? AND interval=? AND start_ms=?",
                       ((market_id, part.interval, r["start_ms"]) for r in touching))
        db.execute("INSERT INTO verified_coverage VALUES(?,?,?,?)", (market_id, part.interval, a, b))
        first_end = next_candle_open_ms(start, part.interval)
        db.execute("""UPDATE legacy_market_identity SET first_verified_end_ms=
            MIN(COALESCE(first_verified_end_ms,?),?) WHERE exchange=? AND symbol=?""",
            (first_end, first_end, part.exchange, symbol))


def _db_metadata(con, config, dataset, *, verify=False):
    if not any(f["kind"] == "duckdb" for f in dataset["files"]):
        return []
    result = []
    for name in ("legacy_csv_imports", "symbol_history_metadata"):
        if not con.execute("SELECT 1 FROM information_schema.tables WHERE table_name=? LIMIT 1", (name,)).fetchone():
            continue
        path = safe_legacy_file(config.data_directory, f"legacy/metadata/db/{dataset['key']}/{name}.parquet")
        durable_mkdir(path.parent)
        if not path.exists():
            if verify:
                raise ArchiveError("migrated DuckDB metadata missing")
            tmp = path.with_name(f".{uuid.uuid4().hex}.tmp")
            con.execute(f"COPY (SELECT * FROM {name}) TO {sql_literal(tmp)} (FORMAT PARQUET, COMPRESSION ZSTD)")
            flush_file(tmp)
            os.replace(tmp, path)
            fsync_directory(path.parent)
        relation = f"read_parquet({sql_literal(path)})"
        if (con.execute(f"SELECT 1 FROM (SELECT * FROM {name} EXCEPT ALL SELECT * FROM {relation}) LIMIT 1").fetchone()
                or con.execute(f"SELECT 1 FROM (SELECT * FROM {relation} EXCEPT ALL SELECT * FROM {name}) LIMIT 1").fetchone()):
            raise ArchiveError(f"DuckDB metadata values changed: {dataset['key']}/{name}")
        result.append(_file_info(config.data_directory, path))
    return result


def stage_dataset(config, registry, inventory, dataset, now):
    exchange, interval = dataset["key"].split("/")
    metadata = _metadata_for(config, exchange)
    with tempfile.TemporaryDirectory(prefix="legacy-dataset-", dir=config.data_directory / "staging") as work:
        scratch = Path(work)
        with open_dataset(config, inventory, dataset, scratch) as (con, unique, native_open_type):
            _import_markets(registry, con, exchange, interval, metadata, now, native=bool(native_open_type))
            source = "legacy_native_rows" if native_open_type else "legacy_rows"
            utc = 'make_timestamp(epoch_us("Open time"))'
            groups = con.execute(f"""SELECT year({utc}),month({utc}),count(*)
                                 FROM {source} GROUP BY 1,2 ORDER BY 1,2""").fetchall()
            for year, month, count in groups:
                part = Partition(exchange, interval, year, month)
                existing = registry.db.execute("SELECT * FROM migration_partitions WHERE exchange=? AND interval=? AND year=? AND month=?",
                                               part.key).fetchone()
                if existing:
                    active, preserved = json.loads(existing["active_json"]), json.loads(existing["preservation_json"])
                    if active["row_count"] + preserved["row_count"] != count:
                        raise ArchiveError("resumed partition source count differs")
                    for file in active["files"]:
                        check_parquet_file(config.data_directory, file)
                    check_preservation(config.data_directory, {"format_version": 1, "partitions": [preserved]})
                    continue
                check_free_space(config)
                # classified already materializes the month's rows. On native
                # stores re-read the pruned source for the independent comparison.
                _partition_source(con, part, native_open_type, materialize=not unique)
                _classify(con, part, metadata[2], now, config, unique)
                valid = con.execute("SELECT count(*) FROM valid_rows").fetchone()[0]
                reasons = dict(con.execute("SELECT reason,count(*) FROM classified WHERE reason IS NOT NULL GROUP BY reason").fetchall())
                generation = uuid.uuid4().hex
                with tempfile.TemporaryDirectory(prefix="legacy-part-", dir=scratch) as part_work:
                    files = _write_generation(con, "valid_rows", part, generation, config, Path(part_work))
                    exception_files = _write_preserved(con, part, generation, config, Path(part_work))
                key = {"exchange": exchange, "interval": interval, "year": year, "month": month}
                active = {**key, "generation": generation, "compacted": part.due_ms(config) <= now,
                          "row_count": valid, "high_water_revision": 0, "files": files}
                preserved = {**key, "row_count": sum(reasons.values()), "reasons": reasons,
                             "files": exception_files}
                _compare_partition(con, config, active, preserved, unique=unique)
                for file in files:
                    check_parquet_file(config.data_directory, file)
                check_preservation(config.data_directory, {"format_version": 1, "partitions": [preserved]})
                with registry.transaction():
                    cursor = _coverage_ranges(con, part)
                    while rows := cursor.fetchmany(10000):
                        _add_coverage(registry, part, rows)
                    summary, _ = partition_coverage(registry.db, part, now, config)
                    if summary["verified_rows"] != valid:
                        raise ArchiveError("migrated verified coverage does not match active rows")
                    active["coverage"] = summary
                    registry.db.execute("INSERT INTO migration_partitions VALUES (?,?,?,?,?,?)",
                        (*part.key, json_bytes(active).decode(), json_bytes(preserved).decode()))
                con.unregister("legacy_listing_limits")
                con.execute("DROP VIEW valid_rows")
                con.execute("DROP VIEW preserved_rows")
                con.execute("DROP TABLE classified")
                print(f"  staged {dataset['key']} {year:04d}-{month:02d}: {valid:,} verified, {preserved['row_count']:,} preserved-only", flush=True)
            db_metadata = _db_metadata(con, config, dataset)
    entries = _dataset_partitions(registry, exchange, interval)
    report = {"key": dataset["key"], "source_rows": sum(a["row_count"]+p["row_count"] for a,p in entries),
              "verified_rows": sum(a["row_count"] for a,p in entries),
              "preserved_rows": sum(p["row_count"] for a,p in entries), "partitions": len(entries),
              "metadata_files": db_metadata}
    with registry.transaction():
        registry.db.execute("INSERT OR REPLACE INTO migration_datasets VALUES (?,?,?)",
                            (exchange, interval, json_bytes(report).decode()))
    return report


def _dataset_partitions(registry, exchange, interval):
    return [(json.loads(r["active_json"]), json.loads(r["preservation_json"]))
            for r in registry.db.execute("""SELECT * FROM migration_partitions WHERE exchange=? AND interval=?
                                          ORDER BY year,month""", (exchange, interval))]


def _reports(registry):
    return [json.loads(r[0]) for r in registry.db.execute("SELECT report_json FROM migration_datasets ORDER BY exchange,interval")]


def write_report(config, registry, inventory):
    state = registry.db.execute("SELECT * FROM migration_state WHERE singleton=1").fetchone()
    datasets = _reports(registry)
    reasons = {}
    partitions = []
    for row in registry.db.execute("SELECT active_json,preservation_json FROM migration_partitions ORDER BY exchange,interval,year,month"):
        active, preserved = json.loads(row[0]), json.loads(row[1])
        for reason, count in preserved["reasons"].items():
            reasons[reason] = reasons.get(reason, 0) + count
        partitions.append({"partition": [active[k] for k in ("exchange","interval","year","month")],
                           "verified_rows": active["row_count"], "preserved_rows": preserved["row_count"],
                           "preservation_reasons": preserved["reasons"],
                           "verified_files": active["files"], "preservation_files": preserved["files"]})
    report = {"status": state["status"], "complete_selection": inventory["complete_selection"],
              "created_ms": state["created_ms"], "verified_ms": state["verified_ms"],
              "baseline_snapshot_id": state["baseline_snapshot_id"],
              "inventory": inventory, "datasets": datasets, "partitions": partitions,
              "source_rows": sum(r["source_rows"] for r in datasets),
              "verified_rows": sum(r["verified_rows"] for r in datasets),
              "preserved_rows": sum(r["preserved_rows"] for r in datasets),
              "preservation_reasons": reasons}
    atomic_write(config.data_directory/"metadata"/"migration_report.json",json_bytes(report))
    return report


def make_manifest(config, registry, inventory, now, snapshot_id=None):
    active, preserved = [], []
    for row in registry.db.execute("SELECT active_json,preservation_json FROM migration_partitions ORDER BY exchange,interval,year,month"):
        a, p = json.loads(row[0]), json.loads(row[1])
        part = Partition(*(a[k] for k in ("exchange","interval","year","month")))
        summary, _ = partition_coverage(registry.db, part, now, config)
        if summary["verified_rows"] != a["row_count"]:
            raise ArchiveError("staged partition coverage changed")
        a["coverage"] = summary
        active.append(a)
        if p["row_count"]:
            preserved.append(p)
    reports = _reports(registry)
    metadata = []
    for f in inventory["symbol_metadata"]:
        metadata.append(_file_info(config.data_directory, safe_legacy_file(
            config.data_directory, "legacy/metadata/symbols/"+f["path"])))
    metadata += [f for r in reports for f in r["metadata_files"]]
    snapshot_id = snapshot_id or uuid.uuid4().hex
    return {"manifest_version": 1, "snapshot_id": snapshot_id, "created_ms": now,
            "high_water_revision": 0,
            "schema": [{"name": f.name,"type":str(f.type),"nullable":f.nullable} for f in PRICE_SCHEMA],
            "partitions": active, "enabled_exchanges": list(config.exchanges), "enabled_intervals": list(config.intervals),
            "legacy_preservation": {"format_version":1,"baseline_snapshot_id":snapshot_id,
                "source_rows": sum(r["source_rows"] for r in reports),
                "verified_rows_at_migration": sum(r["verified_rows"] for r in reports),
                "preserved_rows": sum(r["preserved_rows"] for r in reports),
                "partitions": preserved, "metadata_files": metadata}}


def _verification_signature(config, registry, inventory, dataset, staged, capture, report):
    exchange, interval = dataset["key"].split("/")
    ranges = list(map(tuple, registry.db.execute("""SELECT m.native_id,m.lifecycle,c.start_ms,c.end_ms
        FROM verified_coverage c JOIN markets m ON m.id=c.market_id WHERE m.exchange=? AND c.interval=?
        ORDER BY 1,2,3,4""", (exchange, interval))))
    return hashlib.sha256(json_bytes([1, capture, config.settlement_delay_seconds, inventory, dataset,
                                      staged, ranges, report])).hexdigest()


def _verify_dataset(config, inventory, dataset, staged, capture, report):
    exchange, interval = dataset["key"].split("/")
    with (tempfile.TemporaryDirectory(prefix="legacy-verify-", dir=config.data_directory/"staging") as work,
          Registry(config.state_path, read_only=True) as reader,
          open_dataset(config, inventory, dataset, Path(work)) as (con, unique, native_type)):
        reader.db.execute("BEGIN")
        groups = {(a["year"], a["month"]) for a, _ in staged}
        # Native DuckDB row groups already support range pruning. CSV inputs
        # instead get one spillable, month-clustered table to avoid reparsing.
        relation = "legacy_native_rows" if native_type else "legacy_rows"
        utc = 'make_timestamp(epoch_us("Open time"))'
        clustered = not native_type and len(groups) > 1
        if clustered:
            con.execute(f"""CREATE TEMP TABLE source_months AS SELECT {RAW_SQL},
                (year({utc})*100+month({utc}))::INTEGER AS ym FROM legacy_rows ORDER BY ym""")
            relation = "source_months"
        actual = set(con.execute(f"SELECT DISTINCT year({utc}),month({utc}) FROM {relation}").fetchall())
        if actual != groups:
            raise ArchiveError("source partition inventory differs from staged counts")
        last_update = time.monotonic()
        for index, (a, p) in enumerate(staged, 1):
            part = Partition(exchange, interval, a["year"], a["month"])
            if clustered:
                con.execute(f"CREATE OR REPLACE TEMP VIEW partition_raw AS SELECT {RAW_SQL} "
                            f"FROM source_months WHERE ym={part.year*100+part.month}")
            else:
                _partition_source(con, part, native_type)
            _compare_partition(con, config, a, p, unique=unique)
            summary, ranges = partition_coverage(reader.db, part, capture, config)
            con.register("verified_ranges", ranges)
            if a["files"]:
                paths = "[" + ",".join(sql_literal(safe_file(config.data_directory, f["path"]))
                                       for f in a["files"]) + "]"
                con.execute(f"CREATE OR REPLACE TEMP VIEW migrated_active AS SELECT * FROM read_parquet({paths},hive_partitioning=false)")
                if con.execute('SELECT 1 FROM migrated_active WHERE "Instrument id"<>"Symbol" OR "Lifecycle"<>1 OR "Revision"<>0 LIMIT 1').fetchone():
                    raise ArchiveError("legacy canonical identity/revision changed")
                # Exact multiset equality with a primary-key source and the
                # identity check above already prove uniqueness of active keys.
                if _validate_relation(con, "migrated_active", part, 0, capture, config,
                                      unique_keys_proven=unique) != summary["verified_rows"]:
                    raise ArchiveError("independent verified coverage check failed")
            elif summary["verified_rows"]:
                raise ArchiveError("verified coverage refers to missing active files")
            con.unregister("verified_ranges")
            if time.monotonic() - last_update >= 30:
                print(f"  {dataset['key']} checked {index}/{len(staged)} UTC months", flush=True)
                last_update = time.monotonic()
        if _db_metadata(con, config, dataset, verify=True) != report["metadata_files"]:
            raise ArchiveError("staged DuckDB metadata changed")


def verify_stage(config, registry, inventory, *, workers=1):
    check_inventory(inventory)
    reports = _reports(registry)
    if {r["key"] for r in reports} != set(inventory["selection"]):
        raise ArchiveError("not all selected datasets are staged")
    registry.db.execute("UPDATE migration_state SET status='staging',verified_ms=NULL WHERE singleton=1")
    _copy_symbol_metadata(config, inventory, verify=True)
    capture = registry.db.execute("SELECT created_ms FROM migration_state WHERE singleton=1").fetchone()[0]
    registry.db.execute("CREATE TABLE IF NOT EXISTS migration_verification (dataset TEXT PRIMARY KEY, signature TEXT NOT NULL)")
    completed = dict(registry.db.execute("SELECT dataset,signature FROM migration_verification"))
    by_key = {r["key"]: r for r in reports}
    workers = min(workers, config.archive_threads, max(1, config.archive_memory_mib // 256), len(reports))
    budget = replace(config, archive_memory_mib=config.archive_memory_mib // workers,
                     archive_threads=max(1, config.archive_threads // workers))
    print(f"Verification uses {workers} dataset worker(s), each with a {budget.archive_memory_mib} MiB "
          f"DuckDB budget and {budget.archive_threads} threads", flush=True)
    with ThreadPoolExecutor(max_workers=workers) as pool:
        pending = {}
        for dataset in sorted(inventory["datasets"], key=lambda d: -by_key[d["key"]]["source_rows"]):
            key = dataset["key"]
            staged = _dataset_partitions(registry, *key.split("/"))
            signature = _verification_signature(config, registry, inventory, dataset, staged, capture, by_key[key])
            if completed.get(key) != signature:
                future = pool.submit(_verify_dataset, budget, inventory, dataset, staged, capture, by_key[key])
                pending[future] = (key, signature)
        try:
            for future in as_completed(pending):
                future.result()
                key, signature = pending[future]
                registry.db.execute("INSERT OR REPLACE INTO migration_verification VALUES (?,?)", (key, signature))
                print(f"  independently verified {key}", flush=True)
        finally:
            for future in pending:
                future.cancel()
    manifest = make_manifest(config,registry,inventory,capture)
    ArchivePublisher(config,registry)._verify_files(manifest,full_hash=True)
    check_inventory(inventory)
    with registry.transaction():
        registry.db.execute("UPDATE migration_state SET status='verified',verified_ms=? WHERE singleton=1",
                            (utc_now_ms(),))
    return manifest


def _guard_root(root, inventory):
    for source in (inventory["source_root"],inventory["symbols_root"]):
        if source:
            source = Path(source).resolve()
            if root.is_relative_to(source) or source.is_relative_to(root):
                raise ArchiveError("migration staging directory must be separate from legacy sources")
    marker = root / MARKER
    if root.exists() and any(root.iterdir()) and not marker.is_file():
        raise ArchiveError("migration requires a new empty staging directory or its own resumable marker")
    if marker.exists():
        if json.loads(marker.read_bytes()) != inventory:
            raise ArchiveError("staged inventory differs; use a new stage for changed sources")
    else:
        atomic_write(marker,json_bytes(inventory))


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source",type=Path,default=DEFAULT_SOURCE)
    parser.add_argument("--symbols",type=Path,default=DEFAULT_SYMBOLS)
    parser.add_argument("--stage-directory",type=Path)
    parser.add_argument("--config",type=Path,default=DEFAULT_CONFIG)
    parser.add_argument("--only",action="append",help="Optional exchange/timeframe subset for an isolated pilot; repeat to select multiple")
    parser.add_argument("--verify-workers", type=int, choices=range(1,5), default=1,
                        help="Concurrent datasets sharing the configured DuckDB memory and thread budgets (1-4)")
    parser.add_argument("command",choices=("plan","stage","verify","activate"))
    args=parser.parse_args(argv)
    inventory=build_inventory(args.source,args.symbols,args.only)
    if args.command=="plan":
        print(json.dumps(inventory,indent=2))
        return 0
    if args.stage_directory is None:
        parser.error("--stage-directory is required for migration writes")
    config=load_config(args.config,data_directory=args.stage_directory.resolve())
    if args.command != "stage" and not (config.data_directory / MARKER).is_file():
        raise ArchiveError("stage the data before verification/activation")
    _guard_root(config.data_directory,inventory)
    durable_mkdir(config.data_directory/"staging")
    with interprocess_file_lock(config.state_path.with_suffix(".writer.lock"),timeout_seconds=0):
        with Registry(config.state_path) as registry:
            db=registry.db
            state=db.execute("SELECT * FROM migration_state WHERE singleton=1").fetchone()
            if state is None:
                if args.command!="stage":
                    raise ArchiveError("stage the data before verification/activation")
                db.execute("""INSERT INTO migration_state(singleton,status,inventory_json,complete_selection,created_ms)
                    VALUES(1,'staging',?,?,?)""",(json_bytes(inventory).decode(),inventory["complete_selection"],utc_now_ms()))
                state=db.execute("SELECT * FROM migration_state WHERE singleton=1").fetchone()
            if json.loads(state["inventory_json"])!=inventory:
                raise ArchiveError("migration inventory differs from SQLite state")
            if state["status"]=="activated":
                if args.command!="activate":
                    raise ArchiveError("migration is already activated; use collector commands")
                print(json.dumps(ArchivePublisher(config,registry).recover(),indent=2))
                return 0
            if args.command=="stage":
                db.execute("UPDATE migration_state SET status='staging',verified_ms=NULL WHERE singleton=1")
                _copy_symbol_metadata(config,inventory)
                for dataset in inventory["datasets"]:
                    print(f"Converting {dataset['key']}",flush=True)
                    stage_dataset(config,registry,inventory,dataset,state["created_ms"])
                    write_report(config,registry,inventory)
                check_inventory(inventory)
                _copy_symbol_metadata(config,inventory,verify=True)
            elif args.command=="verify":
                verify_stage(config,registry,inventory,workers=args.verify_workers)
            else:
                if state["status"]!="verified" or not inventory["complete_selection"]:
                    raise ArchiveError("activation requires an independently verified complete inventory; partial pilots cannot activate")
                check_inventory(inventory)
                _copy_symbol_metadata(config,inventory,verify=True)
                now=utc_now_ms()
                manifest=make_manifest(config,registry,inventory,now)
                publisher=ArchivePublisher(config,registry)
                publisher._verify_files(manifest,full_hash=True)
                # Make the independently verified migration report available
                # alongside preserved rows/metadata in every future manifest.
                report_path=safe_legacy_file(config.data_directory,"legacy/metadata/migration-report.json")
                report=write_report(config,registry,inventory)
                report["baseline_snapshot_id"]=manifest["snapshot_id"]
                atomic_write(report_path,json_bytes(report))
                manifest["legacy_preservation"]["metadata_files"].append(_file_info(config.data_directory,report_path))
                compacted=tuple(Partition(*(p[k] for k in ("exchange","interval","year","month")))
                                 for p in manifest["partitions"] if p["compacted"])
                publisher.commit(PreparedPublication(None,manifest,
                    latest_refresh_due_ms(now,config.timezone,config.daily_publication_time),compacted),
                    migration_activation=True)
                publisher.verify_current()
            write_report(config,registry,inventory)
            print(json.dumps({"status":db.execute("SELECT status FROM migration_state").fetchone()[0],
                              "complete_selection":inventory["complete_selection"],"datasets":_reports(registry)},indent=2))
    return 0


if __name__=="__main__":
    raise SystemExit(main())
