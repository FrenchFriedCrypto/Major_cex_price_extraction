# PC futures history and the VM collector

For the current PC archive, start with the [Bitget HTF consolidation guide](BITGET_HTF_CONSOLIDATION.md)
or [restore historical files](#restoring-historical-files). The migration
and deployment commands below apply to a fresh version 1 stage. Keep the
consolidated version 2 archive on the PC.

Two local stores contain futures prices. The four-exchange store in `../Strategies/data/futures` holds 43 DuckDB databases and four associated 5-minute WALs. The December 2 conversion staged all 592,079,131 source rows in `data/migration-full-20261202`. The active schema can represent 589,298,952 of them. Legacy Parquet retains 2,780,179 rows with off-grid opens, noncanonical closes or invalid OHLCV. AlphaCube's separate Binance futures store holds 15 additional databases.

## Inventory

The [human-readable catalog](../data/pc-history/CATALOG.md) has one row per exchange and interval, with UTC date bounds, counts and the number of contiguous canonical ranges. The [JSON catalog](../data/pc-history/catalog.json) also identifies each source and WAL fingerprint, canonical series, listing metadata and exact coverage in epoch milliseconds. `start_ms` is inclusive and `end_ms` is exclusive. Source date bounds include preserved records. An empty canonical series count means that interval contributes zero skip ranges.

The catalog lists Binance symbols, dates and lifecycle archive counts by timeframe. It counts `candles` and `lifecycle_archive_candles` directly. The adjacent `spot/duckdb` directory is a separate market. To register the futures source on a fresh checkout, run

```powershell
.\.venv\Scripts\python.exe pc_futures_history.py --binance-source '<AlphaCube futures duckdb directory>' catalog
```

## Binance migration plan

1. Freeze a read-only snapshot of each registered `klines_*.duckdb` and its WAL if present. Match its `schema_metadata.timeframe` and version to the catalog. Preserve the `1m` minute and `1mo` calendar-month filename distinction on Windows.
2. Stage Binance in a separate migration root. Read current rows from `candles` and prior contract rows from `lifecycle_archive_candles`. Preserve `symbol_lifecycle`, `symbol_state`, archive metadata, migration and repair audits. Assign a stable integer lifecycle to each evidenced contract incarnation and persist the mapping to the original lifecycle ID. Reconcile conflicting, missing and ambiguous identities into preservation before producing skip coverage.
3. Map `symbol`, both timestamps and the five OHLCV fields to the standard `PRICE_SCHEMA` with UTC microsecond timestamps, float64 OHLCV, instrument ID, lifecycle and revision zero. Interpret the source timestamps as UTC and preserve their actual second-resolution closes. Validate interval boundaries using calendar months and exchange grid rules. Keep placeholders, forensic rows, conflicting keys and invalid candles in preservation with their source classifications.
4. Pilot the one-minute and calendar-month stores and one interval with long history. Publish generation-named Zstandard Parquet with the collector's UTC year/month partitioning and 4-hour filename convention. Keep interval identity in every manifest entry. Use explicit manifest paths on case-insensitive filesystems.
5. For each interval and month, prove equality of the source and the canonical-plus-preserved rows in both directions. Verify lifecycle mappings, row counts, Parquet schemas, file hashes and actual contiguous ranges. Activate that baseline and switch the catalog's Binance source binding to its immutable manifest. If a Binance collector is introduced on the VM, register its verified Binance-only ranges against matching instrument lifecycles. The current VM collector configuration schedules four other exchanges.

Until conversion, the catalog's query command opens each registered Binance source read-only. The `prices` view exposes the same eight UTC OHLCV fields across all five exchanges. For Binance it reads the native `candles` table. The lifecycle and audit tables remain queryable. For example, `pc_futures_history.py query binance 1m 'SELECT symbol, row_count FROM symbol_state ORDER BY row_count DESC LIMIT 5'` queries the minute store. Use `1M` for a calendar month.

## Migration and verification

1. Keep the original databases and WALs together. The migration tool checks the original files and symbol metadata against the frozen inventory.
2. Verify the stage with `collector_migration.py verify`. It checks exact equality of source and Parquet row multisets by exchange, interval and UTC month. It also checks canonical identity, grid, coverage, preserved values, metadata and file hashes.
3. Activate the verified stage locally and run snapshot preflight. Activation publishes a baseline manifest and keeps both the input and preserved exceptions. Keep this PC archive frozen for subsequent downloads.
4. Generate the catalog and the [portable VM coverage receipt](../data/pc-history/pc-history.json). The receipt exporter checks canonical file hashes and reconciles interval counts to the active manifest.

From the Windows repository, the commands for this stage are

```powershell
$py = '.\.venv\Scripts\python.exe'
$migration = @('--source','../Strategies/data/futures','--symbols','Symbols/futures','--config','data/migration-verification.toml','--stage-directory','data/migration-full-20261202')
& $py get_futures_data/collector_migration.py @migration --verify-workers 2 verify
if ($LASTEXITCODE -ne 0) { throw 'Verification failed' }
& $py get_futures_data/collector_migration.py @migration activate
if ($LASTEXITCODE -ne 0) { throw 'Activation failed' }
& $py get_futures_data/collector_deploy.py --config data/migration-verification.toml --data-directory data/migration-full-20261202 --verify-snapshot preflight
if ($LASTEXITCODE -ne 0) { throw 'Preflight failed' }
& $py pc_futures_history.py catalog
& $py pc_futures_history.py export-receipt
```

The PC verification TOML uses current collector settings, `archive_memory_mib = 1024` and `archive_threads = 6`. Two workers share both budgets, giving each dataset 512 MiB of DuckDB memory and three query threads. Windows process memory also includes Arrow, Python, WAL replay and library allocations. For a new checkout, copy `get_futures_data/collector.toml` to `data/migration-verification.toml` and set those two storage fields. The December 2 runtime TOML contains obsolete request budgets. After activation, use preflight and the catalog commands to recheck the baseline.

Native inputs use UTC range predicates on the original timestamp type. For a unique source key, an equal row count and an exact match for each source row prove equality, including nullable OHLCV fields. Mixed inputs retain multiset comparison. The verifier checkpoints each completed dataset in the staging catalog. A retry checks its source inventory, partition metadata and range signature, then rehashes all referenced files before marking the stage verified.

On this PC, verifying the October 2026 MEXC 5-minute partition (8,647,550 candles) with one 512 MiB worker and three query threads gave these measurements. The elapsed times include reading the source and checking the converted values and coverage.

| Verifier | Elapsed seconds | CPU seconds | Peak process memory |
|---|---:|---:|---:|
| Previous | 65.43 | 122.95 | 724 MiB |
| Revised | 6.97 | 11.67 | 707 MiB |

## Register coverage with an existing VM

The existing VM runs the Python collector in standalone mode from `~/Major_cex_price_extraction`. While it is stopped, register the receipt from Windows. When ready to resume, pull the collector changes on the VM with `git pull --ff-only`, then use its existing launcher, `/usr/bin/python3 deploy/run_tmux.py start --standalone`. This keeps its current archive and hot data. For a new, empty VM, the [baseline transfer and preflight](README.md#3-transfer-the-activated-baseline-then-verify-on-linux) also puts the historical candles on the VM.

After verifying the configured VM's SSH host key, run the normal downloader from this PC. With the default mirror and an activated local baseline it registers coverage automatically. To target a specific committed archive or mirror, supply the paths explicitly.

```powershell
& $py download_price_history.py --register-pc-only
& $py download_price_history.py --pc-baseline data/migration-full-20261202 --remote-dir '<absolute VM collector data root>' --local-dir data/data_vm
```

The VM helper atomically stores `metadata/pc-history.json` in the selected collector root and acknowledges its baseline ID. A dry run lists transfer requirements. The collector checks the receipt every ten seconds and splits historical repair and backfill jobs at exact candle boundaries. In `collector-status`, `pc_archive_coverage_in_vm_gaps` counts the intersection of PC coverage and VM gaps, including gaps already deferred by exchange retention. A receipt acknowledgement confirms delivery. Check the running collector's status after restart to confirm application. A zero count can mean the VM already holds those candles or the market identity did not match.

Skip eligibility uses the exchange, interval, symbol, lifecycle and available listing evidence. Changed listings, reused symbols and ambiguous provider IDs remain eligible for collection. The VM keeps the original gap and retry history and continues live and revision requests. Archive publication counts only the VM's own verified candles. A legacy DuckDB-only VM can still be mirrored, but requires collector migration before it can consume a receipt.

Keep the frozen PC baseline available while its receipt is in use. To withdraw it, disable automatic registration by using a separate mirror without `--pc-baseline`, and move `metadata/pc-history.json` out of the VM collector root. The planner makes the affected historical gaps eligible again on its next receipt check. A second, different baseline requires explicit removal of the first registration.

## Query the combined dataset

The standard mirror stays in `data/data_vm`. The downloader reuses matching local files after size and SHA-256 checks and downloads the remaining immutable VM files. Each new query binds the latest fully committed mirror manifest and the activated local baseline. A failed transfer leaves the last committed mirror visible.

Following a successful download, PC consolidation writes mixed-source UTC months to `data/data_vm/metadata/pc-consolidated`. Each generated Parquet file uses the collector's schema, sort order, compression, row-group and size limits. The writer compares every output value against the merge and then publishes the partition index atomically. A subsequent pull reuses a generation when its input checksums and identity mapping match. Single-source months are read directly from the baseline or mirror. Run `pc_futures_history.py consolidate` to resume a stopped consolidation. Readers use the verified input manifests for any month awaiting consolidation.

On the VM, daily publication and monthly consolidation report the subset of VM gaps backed by the PC in each partition's `pc_archive_coverage_in_vm_gaps` field. Local and remote row counts remain auditable independently.

Python callers can use `with pc_futures_history.open_history(exchange, interval) as db:` and query `prices` for any cataloged dataset.

```powershell
& $py pc_futures_history.py query bybit 5m 'SELECT Symbol, count(*) AS candles_held FROM candles GROUP BY Symbol ORDER BY 1 LIMIT 10'
```

Python callers can use `pc_futures_history.history_view(connection, baseline_path, mirror_path, exchange, interval)` and query `candles`. A VM snapshot descended from the PC baseline takes precedence as a complete manifest. For independent archives, matching instrument ID, lifecycle and open time identify an overlap within the exchange and interval. The VM row wins so corrections appear once. A unique provider alias with a matching declared listing time maps a legacy ID to the VM ID. Distinct unresolved IDs remain visible separately. Preserved rows are available through the migration report and the manifests' `legacy_preservation` sections.

### Permanent retirement of resolved legacy Parquet

Once all preserved candle records have been explicitly resolved and the current
manifest has zero active legacy candle partitions, the operator may permanently
retire `legacy/futures/`. `retire_resolved_legacy_futures.py` verifies the raw
source inventory and active references before deletion, records historical
statistics and file fingerprints in a committed retirement receipt, and
full-hash verifies the active archive afterward. The catalog continues to
report the original migration figures using the pinned retirement statistics.
The frozen manifest itself is not rewritten; its old legacy file references
are no longer directly verifiable. The original raw DuckDB files and WALs
must remain available for any future regeneration. `legacy/metadata/`, the
canonical `futures/` directory and active snapshot manifests must be retained.

## Reading the consolidated PC archive

The local archive in `data/migration-full-20261202` now uses a **read-only version 2
manifest**. The earlier migration, gap fills, Bybit repairs and cold storage
transfer have already run. The live collector, deployment preflight and VM
transfer require version 1.

Each partition's `row_count` counts physical Parquet rows. Add
`reconstructible_rows` to get `coverage.verified_rows`. The PC reader rebuilds
only the opens in `reconstruction_ranges` from pinned 5m files, preserving
symbol, instrument ID, lifecycle, revision and close-time convention. It
aggregates OHLC and sums 5m volume before merging with the VM mirror. An
original venue volume can differ from the sum. Use the history reader for
logical totals. Direct Parquet scans see only physical rows. The
`consolidate` command skips datasets with reconstruction ranges because the
monthly cache tracks physical inputs only.

## Restoring historical files

Keep the frozen baseline, immutable manifests, rollback pins and checkpoints,
the SQLite catalog, the committed index under `metadata/retained_storage/`,
its `metadata/retained_storage.json` mirror, the external recovery index and
**every ZIP listed in the index**. Keep the ZIPs beside the archive root.
The frozen receipt and downloader can read and verify historical canonical
files directly from those ZIPs. Maintain a separate off-device backup.

For an offline rollback, restore the required historical files **before**
replacing the catalog. An older checkpoint may predate the retained-storage
index. From the repository root, stop writers and use the snapshot ID from
the checkpoint and committed index.

```powershell
$py = '.\.venv\Scripts\python.exe'
& $py pc_futures_history.py restore-snapshot '<snapshot-id>'
```

This verifies existing canonical files and copies only missing ones from
verified ZIP members. It leaves the active pointer and catalog unchanged.
It cannot recover permanently retired legacy preservation. To switch back,
stop readers too, preserve the current state, restore the matching SQLite
backup and original pointer together with proper WAL/SHM handling, then run
`ArchivePublisher.verify_current()` and verify the frozen receipt before use.
