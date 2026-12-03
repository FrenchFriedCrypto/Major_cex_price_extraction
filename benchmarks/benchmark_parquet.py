"""Read-only DuckDB -> partitioned Parquet/ZSTD size benchmark.

The source databases are opened read-only. Each temporary export is removed
after verification; JSON results remain available for inspection and resume.
"""

import argparse
import json
import shutil
import tempfile
import time
from pathlib import Path

import duckdb


HERE = Path(__file__).resolve().parent
DEFAULT_SOURCE = HERE.parent / "data" / "legacy-prices" / "futures"
WORK_ROOT = HERE.parent / "data" / "storage-benchmark"
MONTHLY = {"1m", "3m", "5m", "15m", "30m", "1h"}
EXPECTED_COLUMNS = ["Symbol", "Open time", "Open", "High", "Low", "Close", "Volume", "Close time"]


def sql_string(value):
    return "'" + str(value).replace("'", "''") + "'"


def fingerprint(path):
    stat = path.stat()
    wal = path.with_name(path.name + ".wal")
    wal_stat = wal.stat() if wal.exists() else None
    return {
        "duckdb_bytes": stat.st_size,
        "duckdb_mtime_ns": stat.st_mtime_ns,
        "wal_bytes": wal_stat.st_size if wal_stat else 0,
        "wal_mtime_ns": wal_stat.st_mtime_ns if wal_stat else None,
    }


def benchmark(path, source, args):
    key = path.relative_to(source).as_posix()
    before = fingerprint(path)
    monthly = path.stem in MONTHLY
    dimensions = ['"year"', '"month"'] if monthly else ['"year"']
    partitions = ", ".join(dimensions)
    date_columns = ', year("Open time") AS "year"'
    if monthly:
        date_columns += ', month("Open time") AS "month"'

    # A uniquely created scratch directory, never an input directory.
    with tempfile.TemporaryDirectory(prefix="scratch-", dir=WORK_ROOT) as scratch_name:
        scratch = Path(scratch_name).resolve()
        if scratch.parent != WORK_ROOT.resolve() or not scratch.name.startswith("scratch-"):
            raise RuntimeError("Unsafe scratch path")
        target = scratch / "parquet"
        spill = scratch / "spill"
        started = time.perf_counter()
        with duckdb.connect(str(path), read_only=True, config={
            "threads": args.threads,
            "memory_limit": args.memory_limit,
            "temp_directory": str(spill),
        }) as con:
            schema = con.execute("DESCRIBE price_history").fetchall()
            if [r[0] for r in schema] != EXPECTED_COLUMNS:
                raise ValueError(f"Unexpected price_history schema: {schema}")
            n_rows = con.execute("SELECT COUNT(*) FROM price_history").fetchone()[0]
            db_size = con.execute("PRAGMA database_size").fetchone()
            if not n_rows:
                raise ValueError("Empty source table")
            start_export = time.perf_counter()
            con.execute(f'''COPY (
                SELECT * {date_columns}
                FROM price_history
                ORDER BY {partitions}, "Symbol", "Open time"
            ) TO {sql_string(target.as_posix())} (
                FORMAT PARQUET, COMPRESSION ZSTD, COMPRESSION_LEVEL {args.level},
                ROW_GROUP_SIZE {args.row_group_size}, PARTITION_BY ({partitions})
            )''')
            export_seconds = time.perf_counter() - start_export
            files = sorted(target.rglob("*.parquet"))
            if not files:
                raise ValueError("No Parquet output")
            parquet_sizes = [p.stat().st_size for p in files]
            parquet_bytes = sum(parquet_sizes)
            pattern = (target / "**" / "*.parquet").as_posix()
            dest_schema = con.execute(
                f"DESCRIBE SELECT * FROM read_parquet({sql_string(pattern)}, hive_partitioning=false)"
            ).fetchall()
            dest_rows = con.execute(
                f"SELECT COUNT(*) FROM read_parquet({sql_string(pattern)}, hive_partitioning=false)"
            ).fetchone()[0]
            if dest_rows != n_rows or [(r[0], r[1]) for r in schema] != [(r[0], r[1]) for r in dest_schema]:
                raise ValueError(f"Source/export row count or schema mismatch: {n_rows}, {dest_rows}, {dest_schema}")
        if fingerprint(path) != before:
            raise RuntimeError("Source database or WAL changed during benchmark; result is not a stable comparison")
        return {
            "source": key,
            "status": "ok",
            **before,
            "source_rows": n_rows,
            "parquet_rows": dest_rows,
            "parquet_bytes": parquet_bytes,
            "parquet_files": len(files),
            "parquet_min_file_bytes": min(parquet_sizes),
            "parquet_max_file_bytes": max(parquet_sizes),
            "partitioning": "year/month" if monthly else "year",
            "database_block_size": db_size[2],
            "database_total_blocks": db_size[3],
            "database_used_blocks": db_size[4],
            "database_free_blocks": db_size[5],
            "export_seconds": round(export_seconds, 3),
            "total_seconds": round(time.perf_counter() - started, 3),
            "schema_and_row_count_match": True,
        }


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--source", type=Path, default=DEFAULT_SOURCE)
    ap.add_argument("--results", type=Path, default=WORK_ROOT / "results.json")
    ap.add_argument("--only", nargs="+", help="Optional source-relative paths to benchmark")
    ap.add_argument("--threads", type=int, default=4)
    ap.add_argument("--memory-limit", default="6GiB")
    ap.add_argument("--level", type=int, default=3)
    ap.add_argument("--row-group-size", type=int, default=122880)
    args = ap.parse_args()
    source = args.source.resolve()
    if not source.is_dir():
        ap.error(f"Source directory does not exist: {source}")
    WORK_ROOT.mkdir(parents=True, exist_ok=True)
    args.results.parent.mkdir(parents=True, exist_ok=True)
    settings = {
        "source_directory": str(source),
        "duckdb_version": duckdb.__version__,
        "compression": "ZSTD",
        "level": args.level,
        "row_group_size": args.row_group_size,
        "threads": args.threads,
        "memory_limit": args.memory_limit,
        "sort_order": "partition, Symbol, Open time",
        "historical_price_columns_only": True,
    }
    if args.results.exists():
        result = json.loads(args.results.read_text(encoding="utf-8"))
        if result["settings"] != settings:
            raise ValueError("Existing benchmark settings differ; use a different --results file")
    else:
        result = {"settings": settings, "datasets": {}}
    files = sorted(source.rglob("*.duckdb"), key=lambda p: p.stat().st_size)
    if args.only:
        selected = set(args.only)
        files = [p for p in files if p.relative_to(source).as_posix() in selected]
        if len(files) != len(selected):
            raise ValueError("One or more --only inputs not found")
    print(f"Source: {source}; datasets: {len(files)}; free GiB: {shutil.disk_usage(WORK_ROOT).free / 2**30:.1f}", flush=True)
    for idx, path in enumerate(files, 1):
        key = path.relative_to(source).as_posix()
        prior = result["datasets"].get(key, {})
        if prior.get("status") == "ok" and all(prior.get(k) == v for k, v in fingerprint(path).items()):
            print(f"[{idx}/{len(files)}] {key}: already measured", flush=True)
            continue
        print(f"[{idx}/{len(files)}] {key}: {path.stat().st_size / 2**20:,.1f} MiB source", flush=True)
        try:
            row = benchmark(path, source, args)
            print(f"  -> {row['parquet_bytes'] / 2**20:,.1f} MiB, {row['source_rows']:,} rows, "
                  f"{(1 - row['parquet_bytes'] / row['duckdb_bytes'])*100:.1f}% saved, "
                  f"{row['parquet_files']} files, {row['export_seconds']:.1f}s export", flush=True)
        except Exception as error:
            row = {"source": key, "status": "error", **fingerprint(path), "error": str(error)}
            print(f"  ERROR: {error}", flush=True)
        result["datasets"][key] = row
        args.results.write_text(json.dumps(result, indent=2), encoding="utf-8")


if __name__ == "__main__":
    main()
