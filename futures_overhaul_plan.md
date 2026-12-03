# Futures Collector — Python Overhaul and Rust Migration Plan

**Status:** Python configuration, discovery, registry, transactional hot storage, Parquet publication/compaction, continuous scheduling/repair, historical migration tooling and committed/on-demand Windows downloads are implemented and tested. All **43 historical databases (592,079,131 rows)** have completed staging and per-partition exact comparisons. At the operator's request, the Rust release port's full staged-data reader parity and real-production-partition benchmarks have now passed, with no decoded value differences. Independent legacy-source verification, activation and Linux VM acceptance remain manual; production switching remains gated. See [production parity and release benchmark results](rust/futures-collector/PRODUCTION_PARITY_RESULTS.md).  
**Implementation order:** Python remains the reference. The operator approved parallel Rust implementation before manual Python verification/VM acceptance; no production activation or cutover gate has been waived.  
**Scope:** futures collection overhaul; spot, options, and deprecated futures collector logic is unchanged. The later repository storage-layout consolidation applies to their output paths as well.

This document supersedes the earlier chat proposals. It combines the original Rust migration plan, the actual storage benchmark, the local VM downloader, the 5m/4h decision, daily symbol discovery, monthly Parquet consolidation and the subsequent **Python-first** requirement into one implementation specification. Read and approve the whole plan before beginning the collector changes.

### Repository-local storage layout

All new collector writes, downloads, symbol files, rate-limit state, logs, experiments and benchmarks stay under this checkout. See [STORAGE_LAYOUT.md](STORAGE_LAYOUT.md). The existing full migration and its original frozen `../Strategies/data/futures` source remain at their recorded locations until the operator completes verification. See the [deployment runbook](deploy/README.md) for commands specific to the existing stage.

### Current situation and work already completed

| Item | Status |
| --- | --- |
| Existing Python collector | Bybit, MEXC and Bitget are active, with exchange-specific validation and rate limiting. Other futures symbol/reconciliation adapters exist; Hyperliquid has stored history. |
| Current persistent storage | DuckDB per exchange/timeframe, with legacy CSV support and separate symbol metadata CSVs. |
| Current operation | The legacy collectors remain available. The new explicit `run-collector` command runs continuous native 5m/4h collection, discovery and archive maintenance in a separate data root. A migration stage can initialize the history/catalog before live collection; partial pilots cannot activate. No new service is deployed against live APIs or the VM. |
| Storage benchmark | Completed, read-only, against all 43 existing futures databases. Original databases were not modified. |
| Local Windows downloader | `download_price_history.py` now auto-detects committed archives, requests a fresh service-owned snapshot, pins it during extraction and incrementally verifies manifest hashes before atomically advancing the local manifest. Legacy DuckDB/CSV support remains. The read-only SSH dry-run was retried after these changes but port 22 still timed out; no files were transferred and the actual VM path/permissions remain unverified. |
| Python overhaul | In progress: configuration, registry, storage, scheduler/audits, staged conversion, independent value/coverage verification, activation gate, and snapshot-aware synchronization. The existing scheduled collector and source historical data remain in place. |
| Rust port | Implemented and compiled the independent Rust collector at `rust/futures-collector/`. Full 592,079,131-row staged Python/Rust reader parity and production-partition release benchmarks passed on Windows. Rust writers remain restricted to explicitly initialized replay roots; production writes and systemd switch remain blocked on acceptance. |

### Implementation checkpoint — 2026-12-02

This is the **full historical staging and Linux deployment preparation increment**, following the registry/hot-store, archive, continuous collection, and committed downloader increments. It includes all real historical data but is not a production cutover.

| Phase A item | Progress |
| --- | --- |
| 1. Configuration | Initial validated TOML configuration and separate CLI implemented. Defaults: Bybit/MEXC/Bitget/Hyperliquid and native 5m/4h (Hyperliquid enabled at the owner's request). Existing launchers retain their original behavior until cutover. |
| 2. Shared exchange layer | Discovery and candle adapters reused by the new service; persistent per-worker HTTP sessions, bounded exchange-specific pools, configurable conservative caps and request windows, shared cooldowns and Retry-After handling. MEXC's separate contract-detail endpoint limit retained. Hyperliquid native perp metadata, weighted requests and its documented recent-history floor are implemented and now enabled by default at the owner's request. Linux live reachability/throughput remain acceptance gates. |
| 3. Registry | SQLite WAL registry and daily discovery scheduler implemented, including independent exchange refreshes, persisted retries, suspicious-change verification, missing-market confirmation and instrument lifecycles. CSV compatibility paths remain legacy-only. |
| 4. Storage | SQLite hot candle and verified coverage tables; immutable Zstd Parquet daily fragments, consolidated monthly segments, correction replacement, transactional active catalog, atomic snapshot manifests, crash recovery and verified hot-tail eviction implemented. The archive worker uses a pinned read transaction; the scheduler alone commits catalog changes. Superseded and abandoned generations are retained conservatively until downloader/reader retirement coordination is implemented. |
| 5. Continuous jobs | Implemented offline: coalesced 5m/4h live targets, staggered 4h scheduling with overdue fairness, prioritized incremental repairs/backfill, periodic recent revision checks, restart-safe coverage/gap retry state, single in-flight series jobs, one owner for all writes, graceful cancellation, month-end catch-up grace, health/status and rotating weekly archive/coverage audits. |
| 6. Historical migration and downloader | Implemented: resumable read-only DuckDB/WAL and legacy CSV conversion, lossless verified/preserved-only classification, metadata and coverage migration, independently verified activation gate, imported lifecycle/provider-ID mapping, service-owned snapshot requests, reader pins, atomic incremental local mirror and conservative retirement planning. **Full stage completed:** 43 databases, 592,079,131 rows; all partitions passed exact bidirectional comparison during staging. Full independent verification intentionally deferred to the operator after nine datasets completed; no activation or published pointer. |
| 7. Linux deployment and VM acceptance | Deployment tooling prepared: [systemd installer, read-only startup/transfer preflight, health and multi-day soak monitor, cutover/rollback and failure-drill runbook](deploy/README.md). Offline regression suite passed (180 tests, 52 subtests, excluding unrelated missing 0xarchive trade-import module); installer Bash syntax passed. Repeated Windows downloader SSH dry-run still timed out on port 22, and no local Linux distribution is installed. Actual VM SSH/API reachability and permissions, verified activated baseline transfer, controlled cutover, reboot/failure drills, backup/restore and live soak still required. No source historical files, live exchange/VM services or production launchers were changed. |

#### Current Python entry point

From the repository root, install `get_futures_data/requirements-collector.txt` in the collector's Python 3.11+ environment. Inspect configuration without creating a database:

```powershell
python get_futures_data/futures_collector.py --data-directory ./data/collector-dev check-config
python get_futures_data/futures_collector.py --data-directory ./data/collector-dev status
python get_futures_data/futures_collector.py --data-directory ./data/collector-dev collector-status
```

When ready to exercise discovery against the public APIs, the following explicit commands use the isolated test data root; they do not start price collection:

```powershell
python get_futures_data/futures_collector.py --data-directory ./data/collector-dev refresh-once
python get_futures_data/futures_collector.py --data-directory ./data/collector-dev run-registry
```

Archive-only commands (no exchange requests):

```powershell
python get_futures_data/futures_collector.py --data-directory ./data/collector-dev archive-status
python get_futures_data/futures_collector.py --data-directory ./data/collector-dev publish-once
python get_futures_data/futures_collector.py --data-directory ./data/collector-dev compact-once
python get_futures_data/futures_collector.py --data-directory ./data/collector-dev verify-snapshot
python get_futures_data/futures_collector.py --data-directory ./data/collector-dev prune-hot
```

`publish-once` captures all committed hot rows at a high-water revision and publishes a fresh snapshot; `compact-once` catches up due daily/monthly work and does not compact an unfinished UTC month. Successful publication also attempts verified eviction beyond the mutable tail. These offline writer commands require the writer lock; **do not run them as a second writer while a service is active**.

For a continuous maintenance process on the isolated root, use one of:

```powershell
python get_futures_data/futures_collector.py --data-directory ./data/collector-dev run-archive
python get_futures_data/futures_collector.py --data-directory ./data/collector-dev run-maintenance
```

`run-archive` handles storage only; `run-maintenance` additionally performs daily exchange discovery and therefore makes public API requests. Neither starts candle jobs. The complete continuous collector entry point is now:

```powershell
python get_futures_data/futures_collector.py --data-directory ./data/collector-dev run-collector
```

**This command makes live exchange requests and starts backfill according to the TOML configuration.** It has not been run against the real APIs or VM by the implementation tests. Keep the test data root separate from the legacy histories; the historical conversion/cutover is still pending. Run only one writer mode per data root. Stop with Ctrl+C or SIGTERM; completed valid responses are drained and retry/cooldown waits are cancellable. From a second terminal, request a service-owned snapshot:

```powershell
python get_futures_data/futures_collector.py --data-directory ./data/collector-dev --request-timeout 120 request-snapshot
```

The response is JSON with `status=published`, `snapshot_id`, `created_ms`, `high_water_revision` and a relative `manifest_path` on success. If the service cannot respond, the command exits nonzero with `status=unavailable` and the age/ID of the latest already-published snapshot when available. The service commits the catalog; the requesting process does not open a second SQLite writer.

The registry is stored at `metadata/state.sqlite` beneath the configured root. The legacy symbol files and price-history database locations are not used as authoritative state by the new CLI. Keep all concurrently operating futures commands on the same `FUTURES_RATE_LIMIT_STATE_DIR` when they share an IP. Every retry consumes the common exchange/IP state; lowering the new service's cap does not erase existing shared reservations. Independent legacy processes still have their own original conservative caps, so stop the legacy collectors during the eventual controlled cutover rather than assuming a lower new-service cap changes their settings. The API checks identified the additional [MEXC contract-detail constraint](https://mexcdevelop.github.io/apidocs/contract_v1_en/#get-the-contract-information); existing kline batch limits were checked against [Bybit](https://bybit-exchange.github.io/docs/v5/market/kline), [MEXC](https://mexcdevelop.github.io/apidocs/contract_v1_en/#k-line-data) and [Bitget](https://www.bitget.com/docs/catalog/classic-contract-market/classic-contract-market). Hyperliquid's [native perp metadata](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/info-endpoint/perpetuals), [candle endpoint](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/info-endpoint) and [weighted limits](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/rate-limits-and-user-limits) were checked for the optional adapter. Reachability, latency, available history and IP limits still require deployment-specific testing.

#### Continuous scheduling and repair protocol

- The `[scheduling]` configuration controls per-exchange workers, request-rate/weight budgets, batch caps, poll interval, live window, history fallback date, retry backoff, 4h staggering, repair/backfill/revision toggles, month-end grace and audit cadence. Defaults are Bybit 4 workers/50 requests per second, MEXC 3/8, Bitget 4/18. Hyperliquid is **enabled by default** at the owner's request. Its pool remains 2 workers/1,140 weighted units per minute. Native 5m/4h are the tested default intervals; any additional native interval needs its own live grid/reachability validation.
- Each exchange has its own bounded worker pool, with one in-flight request per series and no unbounded queue of request futures. A slot is reserved for live work when idle (except a single-worker explicit configuration); lower-priority work yields at request boundaries. Discovery is submitted when due using the same exchange pool and limiter. 5m is highest candle priority; 4h is deterministically staggered for up to 900 seconds. Seriously overdue 4h jobs receive a small bounded share after a burst of 5m jobs to avoid starvation.
- SQLite schema version 3 added `candle_series`, `candle_gaps` and `collector_runtime`; version 4 adds migration state and legacy identity/observation mappings without replacing existing data or archive state. The coverage intervals are authoritative; gap rows are compact missing ranges with retry metadata, not per-candle jobs. New native boundaries and registry changes update targets; after downtime, the most recent settled live window is coalesced, and prior uncovered gaps remain represented. Actual listing timestamps override the fallback history date. Unknown reused-symbol lifecycles start at a safe observed boundary rather than mixing generations.
- Live windows normally include the latest two settled candles; a partial response retries the latest candle alone and retains older gaps. Interior repairs precede recent revisions and head backfill. Backfill works backward from observed coverage using native bounded requests. Incomplete, malformed, failed and valid empty responses remain distinct, never advance verified coverage, and get persisted bounded backoff; partial ranges retry in smaller windows. A valid empty unknown-listing head defers older probes but is not treated as permanent proof of no history. Only documented retention is classified unreachable; Hyperliquid's rolling recent-candle floor moves forward without deleting existing older coverage. Inactive/delisted gaps remain explicit and are not requested under an unsafe old symbol lifecycle. Relists reactivate their matching series.
- Hot rows, exact coverage and the completed job checkpoint commit in one transaction. Identical hot-tail rechecks do not revise stored values; changed valid candles are published as corrections. Scheduler gap summaries (repair, backfill, documented unreachable and inactive) appear in archive partition coverage. The month-end job waits for the prior-month final-candle attempt for known still-missing active series, with a bounded 30-minute default grace, then permits explicitly partial compaction and later repair.
- `collector-status` is read-only and reports discovery state, per-exchange rate utilization/cooldown, verified candle lag, missing series, durable gap/candle counts, deferred retries, job counters, inflight work/heartbeat, snapshot age, disk space, Linux process RSS where available, and weekly audit result. Weekly rotating audit checks a configurable subset of pinned archive partitions and gap/coverage state; an integrity failure blocks further archive publication/eviction until revalidated while hot collection can continue, and persists across restart.

#### Published archive protocol (implementation v1)

- The catalog was introduced in SQLite schema version 2, the scheduler in version 3, and migration state/identity aliases in version 4. Existing registry, hot rows and committed archive state remain intact. The authoritative current pointer is `metadata/published_manifest.json`; immutable manifests are `metadata/snapshots/<snapshot_id>.json`.
- Each manifest contains `manifest_version=1`, the capture time `created_ms` (UTC epoch milliseconds), `high_water_revision`, schema, enabled exchanges/intervals and the partition list. Each partition identifies its exchange, timeframe, UTC year/month, active generation, compaction flag, row count, coverage summary and authoritative files. Each file entry includes relative POSIX path, SHA-256, byte size, row count and min/max open timestamps in **UTC epoch microseconds**. Coverage timestamps are UTC epoch milliseconds. Coverage marked partial includes missing known rows/gap ranges or uncertain lifecycle boundaries.
- The first eight Parquet columns retain the original price-history names and Float64 OHLCV; timestamp fields are UTC microseconds. `Instrument id`, `Lifecycle` and `Revision` are additional fields. The canonical candle key is exchange, interval, instrument ID, lifecycle and Open time. Each fragment is sorted by Symbol, Instrument id, Lifecycle and Open time; compacted segment files are written in that order across the generation. Only manifest-referenced files may be read together. **Never recursively glob the Parquet archive** because retained obsolete generations can duplicate logical rows.
- Non-overlapping changes append an immutable fragment; any overlapping correction, or late repair to an already compacted month, builds a new active generation of only the affected UTC month. 5m uses month directories and 4h uses year directories with monthly segment filenames. Writer bounds, Zstd level, row groups, file row limit, DuckDB memory/threads and disk reserve are configurable.
- Preparation uses a pinned SQLite WAL read snapshot and verifies exact ordered values against written files. The owner commits the catalog after durable renames, then replaces the manifest atomically. On interruption after catalog commit, recovery verifies the referenced generation and regenerates the manifest before further work. Downloader-selected snapshots have persistent reader pins coordinated by a common OS retirement lock. All earlier manifests/files remain available; no obsolete/archive file deletion is enabled before independent backup/restore acceptance.
- Verified hot-tail eviction is 48 hours for 5m and seven days for 4h by default. Eviction proves that each eligible key, value and revision exists in the published snapshot, retains newer revisions, and preserves the separate verified coverage ranges. A failed publication or verification never authorizes deletion. Only managed SQLite hot rows are evicted; no legacy files are removed.

#### Historical migration and verification commands

The migration entry point is separate from the collecting service. Run from the repository root. The following commands are for a **new full inventory** using repository-local legacy data; they require considerable time and separately staged disk space. For the already-staged `data/migration-full-20261202`, use the recorded source path and runtime TOML in [deploy/README.md](deploy/README.md), not these new-stage commands. The last command explicitly makes the verified stage authoritative; it does not start the collector or overwrite legacy databases.

```powershell
python get_futures_data/collector_migration.py --source data/legacy-prices/futures --symbols Symbols/futures plan
python get_futures_data/collector_migration.py --source data/legacy-prices/futures --symbols Symbols/futures --stage-directory ./data/migration-full stage
python get_futures_data/collector_migration.py --source data/legacy-prices/futures --symbols Symbols/futures --stage-directory ./data/migration-full verify
# Only after the complete inventory verifies and the controlled cutover is accepted:
python get_futures_data/collector_migration.py --source data/legacy-prices/futures --symbols Symbols/futures --stage-directory ./data/migration-full activate
```

Important invariants:

- Source DuckDB databases are opened with a native read-only connection and consistent transaction, including recoverable WAL content; active write locks defer/fail safely. Source CSVs are copied/checksummed into private scratch before parsing. The recorded file/WAL and metadata fingerprints must remain identical throughout staging, independent verification and activation. A changed source requires a new stage. No source files are removed, and unsupported primary keys or lossy timestamp types fail rather than silently discard rows.
- The separately staged archive contains all timeframes in the source inventory, including non-default intervals. Each partition proves a bidirectional exact multiset comparison of the original eight price fields (including duplicate records, null/nonfinite numeric values and timestamp precision). Native UTC-aligned, valid settled candles become canonical revision-zero Parquet rows; original second-resolution close timestamps are preserved. Noncanonical grids or close times, invalid numeric rows, conflicting/duplicate keys and rows before the declared listing or still unsettled are **separately preserved, not silently altered or declared verified**. The approved active schema stays strict and future live corrections have newer revisions.
- The archive manifest's `legacy_preservation` section lists separately preserved Parquet records (original eight fields, source path and preservation reason) and byte-verified legacy symbol/listing/delisting CSVs plus copied DuckDB metadata. The initial baseline snapshot remains protected. The active and preservation file sets are disjoint; do not union the latter into a verified trading dataset. Migration state/coverage are recorded in SQLite; legacy market IDs remain stable and fresh discovery binds actual provider identifiers without blindly merging reused symbols. CSV-only provisional markets cannot schedule requests until actually observed in a valid discovery result.
- Stage progress/report: `metadata/migration_inventory.json`, `metadata/migration_report.json`, and SQLite migration tables. Resume `stage` using the identical source selection and stage root; already staged partitions are hash/row-count checked. `verify` independently reopens sources read-only, repeats value-level comparisons and active canonical coverage checks, and rehashes staged files. Only `activate` can publish the first manifest, and only for a full independently verified inventory. No partial pilot can be activated.

Real, non-activated pilots (source files and WAL fingerprints remained unchanged):

| Dataset | Original rows | Verified canonical | Preserved-only | Reason for preserved-only |
| --- | ---: | ---: | ---: | --- |
| Bitget 4h | 2,183,750 | 2,183,750 | 0 | — |
| Hyperliquid 5m | 2,752,088 | 2,752,088 | 0 | — |
| Bybit 1M | 15,445 | 7,295 | 8,150 | Legacy close timestamps inconsistent with calendar-month boundaries |
| Bitget 1w | 51,500 | 0 | 51,500 | Legacy non-UTC-Monday open grid |
| **Total** | **5,002,783** | **4,943,133** | **59,650** | **Every original row independently verified** |

Reports: [native timeframe pilot](data/migration-pilot-native-20261202/metadata/migration_report.json) and [legacy timeframe pilot](data/migration-pilot-20261202/metadata/migration_report.json). Both remain in `verified` state with `complete_selection=false` and no authoritative published manifest. These are real price data pilots, not the earlier compression benchmark.

**Full local conversion:** `data/migration-full-20261202` is a separate, complete, non-activated staging root. Source database row total matches the earlier read-only 43-database storage benchmark exactly. The stage contains 1,940 monthly partitions and 1,970 referenced price Parquet files (11.517 GiB excluding metadata, SQLite and scratch). Each partition passed the full exact source-to-Parquet comparison, coverage validation and hashes during staging. Source fingerprint checks passed, and original sources remain intact.

| Exchange | Databases | Original rows | Canonical archive rows | Preserved-only |
| --- | ---: | ---: | ---: | ---: |
| Bitget | 11 | 180,053,309 | 177,325,773 | 2,727,536 |
| Bybit | 11 | 231,416,892 | 231,408,742 | 8,150 |
| Hyperliquid | 12 | 9,096,311 | 9,060,903 | 35,408 |
| MEXC | 9 | 171,512,619 | 171,503,534 | 9,085 |
| **Total** | **43** | **592,079,131** | **589,298,952** | **2,780,179** |

Preserved separately: 2,762,904 noncanonical open-grid rows, 17,274 noncanonical close-time rows, and one invalid OHLCV row. None were discarded or declared canonical. The independent `verify` pass was stopped at the operator's request after completing nine Bitget datasets (12h, 15m, 1M, 1d, 1h, 1w, 30m, 3d, 4h); it must be rerun for the whole inventory before activation. The stage's status is `staging` with `complete_selection=true`, and no `published_manifest.json` exists. Manual commands and the subsequent Linux deployment are documented in [deploy/README.md](deploy/README.md). The exact stage report is [migration_report.json](data/migration-full-20261202/metadata/migration_report.json); conversion and partial verification logs are `data/migration-full-stage-20261202.log`, `data/migration-full-stage-resume-20261202.log`, and `data/migration-full-verify-20261202.log`.

During full conversion the source month filter was optimized to cast UTC month bounds to the native DuckDB timestamp type before filtering and materialize only the selected month. The original cast-filter equivalence is regression-tested for all supported timestamp types, including boundary microseconds; the exact comparison and activation requirements remain unchanged. Already staged partitions were resumed by their committed checkpoints, not rewritten.

#### Committed Windows downloader

Run from `Major_cex_price_extraction`. The existing OpenSSH configuration in ignored `connect_vm.py` is reused with strict host-key checking; credentials are not duplicated. The default local destination is `data/data_vm`; writes into live collector, migration, original legacy and backup roots are refused.

```powershell
python download_price_history.py --dry-run
python download_price_history.py --remote-dir ~/AData/Major_cex_price_extraction/data/collector
python download_price_history.py --remote-dir ~/AData/Major_cex_price_extraction/data/collector --published-only
# Retrieve the immutable baseline/older snapshot into a separate mirror:
python download_price_history.py --remote-dir ~/AData/Major_cex_price_extraction/data/collector --snapshot-id <snapshot-id> --local-dir ./data/data_vm_baseline
```

The helper prefers a unique committed archive over legacy trees on auto-discovery. An unactivated stage is never recursively mirrored. By default it submits a collector request and waits up to `--snapshot-timeout` (120 seconds). If unavailable, it reports the latest published snapshot's age and returns exit code 2 after a successful stale mirror; `--published-only` intentionally skips the request. Dry-run writes neither local files nor remote requests/pins. Failed/incomplete transfers return nonzero and retain the previous local committed manifest. Local paths already managed under an immutable name may be repaired only against that same expected SHA-256; unrelated conflicts are never overwritten. Downloaded and unchanged files are verified against the selected manifest's hashes before the local pointer advances.

The VM helper creates a persistent snapshot pin under `metadata/snapshot_pins` using the common `metadata/.snapshot-retirement.lock`; it releases its own pin after transfer/session exit. A crashed reader may leave an orphan pin, which conservatively prevents retirement. `futures_collector.py retirement-plan` reports only catalog-managed candidate paths after protecting the current snapshot, migration baseline, configured recent/minimum-age snapshots and all reader pins. Deletion remains disabled until backup/restore and controlled retirement acceptance. Deployment must grant the SSH downloader identity read access to published archives and write access to only the request, pin and retirement-lock control locations, not the SQLite writer or archive files.

The local mirror retains old immutable snapshots and their files. Research code should open only the current manifest's referenced active paths:

```python
from download_price_history import active_price_paths
import duckdb
paths = active_price_paths("data/data_vm", exchange="bybit", interval="5m")
data = duckdb.read_parquet([str(p) for p in paths], hive_partitioning=False)
```

The helper `preservation_paths` identifies separately preserved exceptional legacy records and metadata. Never recursively glob the archive folder; retained obsolete generations and legacy backups would otherwise appear as duplicates.

#### Offline verification and measurement

Combined regression command from the repository: `python -m pytest -q tests --ignore=tests/test_0xarchive_trade_import.py`. Result: **177 tests and 48 subtests passed**. The excluded test references the pre-existing missing module `get_futures_data.import_0xarchive_trades`; do not treat it as a collector regression. Migration fixtures exercise mixed CSV/DuckDB records, value preservation including duplicates, nonfinite values and microsecond precision, WAL recovery, resumability, partial activation refusal, source change detection, legacy provider ID and lifecycle adoption, and correction merging. The downloader tests exercise legacy snapshots, committed initial/incremental transfers, compaction during transfer, stale response, unmanaged path conflicts, interrupted and bad-hash transfers, and the actual collector maintenance request protocol through a local helper subprocess. Archive and scheduling tests retain the previous failure-injection, restart, audit, prioritization, rate-limit and integrated service coverage.

Synthetic scheduling measurement (temporary SQLite root, no network): 3,000 instruments across the default exchanges, **6,000 series and 6,000 compact initial gap ranges**, initial planning 0.178 s and next native 5m boundary update 0.149 s. A separate simulated 90-job Bybit cycle, with 40 ms mock response delay and isolated rolling 50-request/sec limiter, took 5.788 s with one worker and 1.697 s with four. This measures local scheduling/commit overhead and concurrent wait handling, not live request rates or deployment candle lag; a short burst's average is not a rolling-window quota.

Synthetic writer measurement (local Windows, DuckDB 1.5.4 / PyArrow 25.0.0, 20 instruments with a full November 5m history): **172,800 rows**, 6,749,008 compressed bytes, 39.06 bytes/row, two row groups (122,880 and 49,920). Hot insertion 2.92 s; verification, consolidation and publication 2.00 s; exact-match eviction 2.14 s. This validates the configured writer shape on a small fabricated workload, not VM throughput or real-data compression. The original 43-database benchmark is unchanged and not directly comparable to these synthetic prices.

## 1. Objectives and agreed defaults

The collector should run unattended on a Linux VM, continually update futures market lists and price histories, preserve data integrity across interruptions, and make the newest verified price history available to a downloader on the local Windows PC.

| Setting | Default / decision |
| --- | --- |
| Enabled exchanges initially | Bybit, MEXC, Bitget (the current active collection set) |
| Additional existing futures adapters | Port and validate separately; Hyperliquid is the first priority because historical data already exists |
| Native candle intervals | `5m`, `4h` only; additional intervals must be explicitly enabled |
| Candle timestamps and partition boundaries | UTC |
| Market discovery | Daily at 08:00 `Asia/Kuala_Lumpur` (00:00 UTC); configurable |
| Candle settlement delay | 30 seconds initially; exchange-specific exceptions retain their existing safety delays |
| Collection service | Continuous operation, with automatic startup and restart on failure under Linux systemd |
| Durable hot data and collection state | SQLite (local disk, transactional writes) |
| Historical/cold data | Apache Parquet, Zstandard level 3 initially |
| Incremental publication | Daily, and on demand for downloads; publish only validated closed candles |
| Historical consolidation | **Once per closed UTC month**; initially at 09:00 Malaysia time on the first day of the next month |
| Existing historical intervals | Retain and optionally convert to Parquet; stop scheduled collection of non-default intervals, but do not delete their history |

All schedules, data directories, enabled exchanges, timeframes, retention periods, and limits must be configuration-driven. Do not require changes to individual exchange scripts to alter them.

**Why Rust ultimately?** A compiled, typed service should simplify deployment, offer good memory efficiency and bounded asynchronous execution, and reduce Python object/dataframe overhead. However, the existing workload is primarily governed by exchange latency, request quotas and backfill/reconciliation. The Python storage, scheduling and networking optimizations should deliver substantial benefits regardless of language. Measure CPU, memory, request throughput, candle lag and storage/write performance on the same workload before and after the language port; do not promise an unmeasured Rust speedup.

Illustrative shared configuration (final field names may evolve during Python implementation; Rust must honor the finalized Python format):

```toml
[collector]
exchanges = ["bybit", "mexc", "bitget", "hyperliquid"]
intervals = ["5m", "4h"]
settlement_delay_seconds = 30

[market_discovery]
timezone = "Asia/Kuala_Lumpur"
refresh_time = "08:00"
refresh_on_startup_if_stale = true

[storage]
data_directory = "../data/collector"
compression = "zstd"
compression_level = 3
daily_publication_time = "03:00"
monthly_consolidation_time = "09:00"
monthly_consolidation_day = 1

[reconciliation]
enabled = true
weekly_integrity_audit = true
```

## 2. Why monthly consolidation is recommended

The read-only benchmark performed on all 43 existing DuckDB futures databases measured 592,079,131 candles. With sorting and UTC date partitioning, Zstandard level 3 Parquet occupied 9.65 GiB rather than 39.98 GiB (75.86% smaller). This is a comparison against the current physical database footprint, including DuckDB indexes and unused blocks; it does not measure the performance of a new Python or Rust writer.

| Exchange | Databases | Candles | DuckDB | ZSTD Parquet | Reduction |
| --- | ---: | ---: | ---: | ---: | ---: |
| Bybit | 11 | 231,416,892 | 16.34 GiB | 3.87 GiB | 76.29% |
| Bitget | 11 | 180,053,309 | 11.75 GiB | 2.92 GiB | 75.12% |
| MEXC | 9 | 171,512,619 | 11.11 GiB | 2.67 GiB | 75.93% |
| Hyperliquid | 12 | 9,096,311 | 0.77 GiB | 0.18 GiB | 77.11% |
| **Total** | **43** | **592,079,131** | **39.98 GiB** | **9.65 GiB** | **75.86%** |

The export retained every original price-history column, with all exported row counts and column schemas matching the source. It used ZSTD level 3, 122,880-row groups, sorting by symbol/open time within UTC date partitions, four threads, and a 6 GiB DuckDB memory limit. It generated 679 temporary Parquet files in approximately 12 minutes 45 seconds of export time. Average storage fell from 72.50 to 17.50 bytes per candle; the exported history occupied 24.14% of the original database size. The benchmark did not perform the exhaustive value-level checks required for production cutover, nor did it migrate or permanently save the exports.

The two default timeframes alone contained:

| Interval | Candles | DuckDB | Parquet |
| --- | ---: | ---: | ---: |
| 5m | 351,264,100 | 21.15 GiB | 5.46 GiB |
| 4h | 9,121,226 | 0.99 GiB | 0.18 GiB |
| Total | 360,385,326 | 22.13 GiB | 5.64 GiB |

The selected intervals save 16.49 GiB (74.50%) on the existing dataset. The three originally enabled exchanges had 2,998 symbols in the local symbol lists; including Hyperliquid's 177 gives 3,175. Assuming every instrument provides 288 five-minute and six four-hour candles daily, four-exchange collection would produce approximately 341 million candles and 5.3 GiB of compressed historical data annually (about 5.0 GiB for the three original collectors). These are planning estimates assuming stable market counts and compression, and exclude hot data, metadata, backups and staging headroom. Monthly compaction is appropriate because it balances file count, efficient scans, incremental transfers and the size of historical repairs. It is a starting cadence, not a Parquet format requirement; adjust it based on actual file sizes and measurements.

**Monthly consolidation is not monthly persistence.** Waiting for month end to persist, export or download all price history would create unnecessary risk and stale research data. The collector must commit candles as they are validated, publish interim Parquet files regularly, and compact the previous month only after the month closes.

## 3. Python-first architecture

```text
Exchange discovery endpoints             Exchange kline endpoints
             |                                     |
    Daily market registry       Continuous live collection / backfill
             |                                     |
             +--------------- Scheduler -----------+
                                  |
                         Normalization / validation
                                  |
                         SQLite state and hot data
                                  |
                    Daily / on-demand Parquet publication
                                  |
                     Monthly archive consolidation
                                  |
                  Published manifest + Parquet dataset
                                  |
                   Windows downloader / strategy research
```

Consolidate shared behavior rather than creating additional copies of per-exchange collection and reconciliation code. The first implementation must be in Python and must remain usable throughout subsequent Rust development.

Suggested ownership of changes:

- `get_futures_data/futures_common.py`: candle models, normalization, validation, collection orchestration, compatibility during the storage transition.
- `get_futures_data/futures_rate_limit.py`: shared per-exchange rate budgets, weighted limits, retries and cooldowns.
- `get_futures_data/01_futures_*.py`: exchange-specific `discover_markets` and `fetch_klines` adapters; no duplicated service or storage logic.
- `get_futures_symbols/`: reuse the same discovery adapters and registry; retain existing manual entry points as thin wrappers if useful.
- `futures_reconcile/`: incremental gap tracking, repair scheduling and validation, sharing the same API clients and storage interface.
- New Python modules: operator configuration, continuous scheduler, SQLite state/catalog, Parquet publication/compaction, historical migration and snapshot export.
- Linux deployment: a service definition, environment/configuration documentation, health/status commands and log access. Retain the current launchers until cutover is verified.
- Local `download_price_history.py` (repository root): extend the existing downloader for committed Parquet snapshots, including the newest closed candles on demand.

Do not rewrite the existing Python code into Rust while these changes are unfinished. Maintain one shared behavior specification and regression test suite before beginning the language port.

## 4. Automated market discovery and registry

The current active collectors already refresh their market lists at startup. Move this into a persistent scheduler so that no collector restart is needed to see new markets.

| Exchange | Discovery request used by the current Python adapters |
| --- | --- |
| Bybit | `GET /v5/market/instruments-info`, with complete cursor pagination for linear futures |
| MEXC | `GET /api/v1/contract/detail` |
| Bitget | `GET /api/v2/mix/market/contracts`, `productType=USDT-FUTURES` |
| Hyperliquid | `POST /info` with `type: meta`; preserve exchange-native instrument identifiers and settlement semantics |

Verify current official API documentation, supported intervals, instrument filters, pagination, history reachability and rate limits when porting each adapter. Continue to collect the eligible perpetual futures universe; do not silently add spot, dated delivery futures or other settlement markets. Hyperliquid must use its own product semantics rather than a USDT suffix filter.

- Refresh each enabled exchange independently at 08:00 Malaysia time each day. Persist the date/time of the last successful refresh; catch up a missed refresh on startup and refresh immediately when no valid snapshot exists.
- A refresh must be complete and successfully validated before publishing its market list. Do not mark markets delisted after a failed, incomplete, malformed or unexpectedly empty response; suspicious universe-size changes require verification.
- Use the last valid registry while retrying failed discovery, without stopping valid price collection. Discovery also consumes the relevant exchange rate budget.
- Store exchange-native instrument identifier, symbol, product/settlement type, listing timestamp where available, first and last seen timestamps, lifecycle status and discovery snapshot/version in SQLite.
- New listings: queue recent live candles promptly, then backfill reachable history from their listing date or verified first available candle.
- Existing markets: keep collecting without resetting checkpoints.
- Explicitly delisted markets: stop scheduling future candles while retaining all history. A market missing from one otherwise valid snapshot must be marked suspect and confirmed using another valid refresh or a targeted exchange check before excluding it.
- Relisted markets: reactivate collection and distinguish separate instrument lifecycles if the exchange reuses a symbol; do not permanently exclude a symbol just because its name appears in an old delisted CSV.
- Export compatibility symbol CSVs from the registry if downstream tools need them, but do not use append-only CSVs as the authoritative active-market list.

## 5. Continuous scheduling and API optimization

| Task | Schedule / priority |
| --- | --- |
| Newly closed 5m candles | Every native 5-minute boundary plus settlement delay; high priority |
| Market discovery | Daily at 08:00 Malaysia time |
| Newly closed 4h candles | Every native 4-hour boundary plus settlement delay; stagger across subsequent live cycles to manage API budget |
| Recent revisions and gaps | Incremental, during normal operation |
| Historical backfill | Use remaining request capacity; preempt for live work |
| Incremental Parquet publication | Daily (initially 03:00 Malaysia time), plus on-demand snapshot requests |
| Monthly consolidation | First day of next UTC month, initially 09:00 Malaysia time; only once per verified/published period |
| Integrity audit | Weekly, rotating over partitions and known gaps instead of scanning the entire history every cycle |

All wall-clock scheduling must use the configured timezone; UTC determines candle boundaries and archive periods. Persist completed jobs so restarts and missed schedules remain idempotent. Recompute delayed or overdue work after reboot instead of enqueuing unlimited duplicate tasks.

Preserve and consolidate the existing per-exchange constraints (current configured budgets: Bybit 50 requests/sec, MEXC 8 requests/sec, Bitget 18 requests/sec and Hyperliquid 1,140 weighted units/min). These values are not a license to exceed current documented IP limits. Validate them against current exchange documentation before enabling a deployment. The same limiter must cover discovery, live polling, repair and backfill, including any independent operation sharing the same VM/IP budget.

- Reuse pooled HTTP connections and use bounded concurrency (measure an incremental worker-pool improvement or an asynchronous Python HTTP client rather than blindly increasing threads).
- Keep exchange-specific request windows, batch sizes, rate-limit weights, retry/cooldown behavior and historical lookback constraints. Honor `Retry-After` and exchange-specific errors; apply bounded exponential backoff and jitter for recoverable failures.
- Prioritize live 5m jobs; collect 4h only after closing, and stagger their bursts. Apply backpressure instead of increasing concurrency above rate budgets. Track end-to-end candle lag, not merely request throughput.
- Use one in-flight job per `(exchange, instrument, interval, range)` and coalesce overdue work. Use the earliest/latest active coverage to build large valid backfill requests when appropriate.
- Network failures, malformed responses and rate-limit errors are distinct from a valid empty response. Do not advance a verified checkpoint on a failed, incomplete or unexpected empty closed interval.
- Keep all existing strict finite-number, OHLC, nonnegative-volume, candle-grid and duplicate checks. Preserve each adapter's volume units, actual listing boundary and native timeframe semantics; do not assume all exchanges represent volume or timestamps identically.
- Keep native 4h data separate from 5m data. Future offline aggregation of other timeframes is optional and must be verified against the exchange's calendar and volume semantics before being regarded as equivalent.
- REST is the initial implementation. WebSocket collection is a possible later optimization only after measuring whether the REST budget is insufficient.

## 6. Transactional storage and monthly Parquet archiving

### 6.1 Directory layout and schema

Use a configurable root on the VM, defaulting to `data/collector` inside the repository checkout. Keep staging and transient files out of the published dataset. Suggested layout:

```text
data/
  futures/
    bybit/
      5m/year=2026/month=11/part-<generation>-000.parquet
      5m/year=2026/month=12/part-<generation>-000.parquet
      4h/year=2026/month-11-<generation>.parquet
    mexc/...
    bitget/...
    hyperliquid/...
  metadata/
    state.sqlite
    published_manifest.json
  staging/...
```

Preserve the original `price_history` fields (`Symbol`, `Open time`, `Open`, `High`, `Low`, `Close`, `Volume`, `Close time`) and Float64 OHLCV precision initially. Store UTC timestamps without lossy string conversions; handle existing timestamp precision explicitly during migration. Exchange, market/product and interval are determined by partition and registry metadata. Use the exchange-native instrument/lifecycle identifier when necessary to avoid collisions on reused symbols.

- 5m: partition by exchange and UTC year/month; sort by symbol/instrument and open time within a partition.
- 4h: partition by exchange and UTC year; produce consolidated monthly segments inside that year so month-end consolidation does not repeatedly rewrite a whole year. An optional year-end merge can combine small monthly segments.
- Use Zstandard level 3 and initially target approximately 122,880 rows per row group, matching the successful benchmark. Measure Python writer output because different Parquet encoders and file groupings may compress differently. Split large consolidated partitions into sensible-sized files; do not force tiny low-volume partitions to meet a target size.
- Do not write a separate Parquet file for every symbol or API response. Use a bounded number of active writer batches and consolidate small fragments routinely.

### 6.2 Durable hot data and interim publication

- Insert each verified contiguous batch and its coverage/checkpoint in a SQLite transaction. Retain a configurable recent mutable tail (initially 48 hours for 5m, seven days for 4h), along with durable repair/backfill staging as necessary. Current futures all-or-nothing symbol-window validation must not be weakened; if the scheduler changes checkpoint semantics, track coverage ranges so later valid updates cannot conceal earlier gaps.
- Publish immutable Parquet fragments daily and on explicit snapshot/export requests. Recent corrections replace the affected active shard or publish a new generation via the catalog; the reader must not union multiple obsolete generations of the same logical data.
- Before removing any hot candle from SQLite, ensure the committed Parquet generation contains it with the correct key and values. Keep recently revised rows available until the publication of the corrected generation succeeds.
- If there is a crash, recover from the durable SQLite state and any valid committed manifest. An unfinished file in `staging` can never appear as a published file.

### 6.3 Monthly consolidation job (required)

Schedule consolidation of the **previous closed UTC calendar month** for each exchange/timeframe once per month. Start at 09:00 `Asia/Kuala_Lumpur` on the first day of the next month, one hour after the UTC month boundary and daily market refresh; schedule retries when necessary. A VM restart must catch up any outstanding monthly job without repeating a successfully published generation.

For each eligible partition:

1. Ensure eligible last-month candles have settled and the live collector has attempted the trailing-window catch-up. Check expected coverage, listing/delisting boundaries, known unavailable historical ranges, and outstanding gaps. Do not call a partition complete while unexplained gaps remain; retry or publish explicitly partial coverage if necessary, retaining unresolved repair work.
2. Pin a consistent source snapshot of the active daily/interim Parquet file set and any unexported validated SQLite rows belonging to the month. New data for the current month must continue to be collected during this job.
3. Merge the fragments with validated corrections using the canonical candle key and revision ordering. Sort by symbol/instrument and UTC open time; exclude duplicates and unfinished candles.
4. Write compact Zstandard Parquet output under a unique staging path. Close the writer, verify schema, counts, key uniqueness, expected coverage, numeric values and file integrity; compare with the validated input. Durably flush the file and publish with atomic same-filesystem rename.
5. Transactionally record the new active generation and its coverage, counts, hash and file paths in the catalog. Publish the corresponding snapshot manifest atomically. Readers must see either the old validated set or the new validated set, never a mixture.
6. Retain superseded files until the committed manifest and recoverability are verified and active reader/downloader snapshots are no longer referencing them. Only then retire managed obsolete fragments; never remove unrelated historical files or source databases as part of compaction.
7. Record successful completion by `(exchange, interval, UTC year, UTC month, generation)`. Retry interrupted or failed jobs idempotently; alert if a partition remains unconsolidated or partially covered.

For a late historical correction, rebuild only the affected month/segment from its published data and validated repair rows, then atomically publish a replacement generation. Never append a second conflicting copy of the same candle to the active historical file set. Monthly compaction is a storage-maintenance operation, not an instruction to refetch every month in full from the exchange.

### 6.4 Latest-price downloads and committed snapshots

The existing local downloader has already been implemented in Python for the current storage layout. It uses the username/host/authentication from `connect_vm.py` (without duplicating connection credentials), discovers the VM's data directory, and incrementally mirrors available DuckDB, Parquet and legacy CSV price histories. DuckDB files are snapshotted consistently, including recovery of any WAL into the temporary copy; an actively locked source database is deferred instead of being copied unsafely. Immutable-file transfers use SHA-256 verification and atomic local replacement. Its default destination is `Major_cex_price_extraction/data/data_vm`, preserving original legacy sources and live collector state.

Current PC commands, run from `AData`:

```powershell
python download_price_history.py --dry-run
python download_price_history.py
python download_price_history.py --remote-dir "~/AData/Major_cex_price_extraction/data/legacy-prices"
python download_price_history.py --force
```

The last two commands are optional overrides for the remote directory and a complete re-download. The actual VM connection must be verified with `--dry-run` before relying on it; the offline test suite passed but the developer SSH probe timed out. No live price files were transferred during development.

The Windows downloader must not have to wait for the monthly archive. Update the existing `download_price_history.py` during the **Python phase** to request a new consistent published snapshot on demand (via an explicit collector command/control interface), then retrieve its manifest and all changed or missing referenced Parquet files using the existing SSH configuration and strict host-key verification. The snapshot should include all validated closed price candles committed at its high-water mark, including the open month's published/interim data and latest hot rows.

The service, not a second independent writer process, owns publication and the SQLite catalog. If a snapshot request is unavailable, report the age of the newest already-published snapshot rather than claiming that it contains the latest hot candles. A manifest lists the authoritative file set for that generation, with exchange/timeframe, coverage, file sizes/hashes and creation timestamp. Pin the snapshot while transferring so compaction cannot retire its files midway.

Retain the downloader's incremental transfers, checksum verification, atomic local replacement, dry-run and protection of original source, collector, backup and migration roots. The local mirror must use its committed manifest as the active dataset (or move obsolete managed generations out of the active tree), so monthly compaction does not create duplicate candles when querying a directory. Preserve locally retained historical backups; do not blindly mirror deletion. A download should report incomplete or stale partitions and preserve the previous consistent snapshot if the new one cannot be completed.

## 7. Reconciliation, data integrity and operational recovery

Replace repeated full-history scans with durable coverage intervals and a targeted missing-range queue. Store first/last verified candle, earliest reachable exchange history, validated ranges, known gaps, expected lifecycle boundaries and attempts/next retry per instrument/timeframe. Compare response timestamps against the exact expected closed range before advancing verified coverage.

Distinguish missing data that can still be repaired, temporarily unavailable requests and permanently unreachable history (e.g. the Hyperliquid recent-candle limit). Prioritize repair before an exchange's data retention expires. Preserve the original data and explicit gap records for delisted instruments; never synthesize missing OHLCV values. Periodic integrity audits must also validate published files and catalog consistency.

Add a health/status command and structured rotating logs with metrics for per-exchange last successful market refresh, active market count, last verified candle and lag, pending/unrepairable gap ranges, work queue depth, retries/rate-limit utilization, snapshot age, last successful monthly compaction, free disk space and memory. Run as a restricted Linux service user on persistent storage, with systemd restart-on-failure, graceful shutdown, and periodic independent backups. Disk-full conditions must stop unsafe publication rather than advancing checkpoints or deleting history.

### 7.1 Proposed VM deployment and capacity

| Resource | Initial planning recommendation |
| --- | --- |
| OS | A supported Ubuntu LTS or Debian release |
| CPU | 2–4 vCPUs |
| RAM | 4–8 GiB; measure during backfill and compaction, not just steady collection |
| Data volume | 100 GiB persistent SSD as an initial production target for the compressed archive; 150–200 GiB if keeping legacy databases and migration scratch space on the VM as well |
| Supervisor | systemd service, start on boot and restart on unexpected failure |
| Logs | journald with configured retention and useful health/status output |
| Backup | Independent, restorable backups of committed Parquet manifests/files and consistent SQLite state |

Size based on measured high-water usage and free-disk thresholds, including temporary legacy snapshots, compaction generations and backups; do not assume the compressed historical estimate covers all operational storage. Choose a VM location with permitted, reliable public exchange API access and verify each exchange before enabling it. A one-time controlled cutover may be needed for an authoritative snapshot of a mutable legacy database. After the Python service is accepted, routine discovery, backfill, archiving and PC downloads must not require restarting or stopping the service. Test process and VM reboots, graceful SIGTERM, and loss of connectivity.

## 8. Required implementation order

### Phase A — complete the Python overhaul and acceptance

1. **Configuration and scope:** add centralized configuration; default to native 5m/4h; preserve current exchange selection and implement Linux-friendly entry points without changing spot/options.
2. **Shared Python exchange layer:** consolidate discovery, kline adapters, validation, pooled HTTP connections, bounded concurrency and one rate limiter per exchange. Retain and adapt the existing futures tests and add fixtures for request and pagination edge cases.
3. **Persistent market registry:** replace authoritative append-only symbol/delisted CSVs with transactional lifecycle state; implement the daily 08:00 scheduler, startup catch-up, validated full snapshots and relisting behavior.
4. **Storage layer:** implement SQLite hot/state/catalog and Parquet writers, atomic publication/manifest, incremental exports, monthly consolidation and late repair replacement. Keep a compatibility path for current DuckDB databases until verified migration.
5. **Continuous jobs:** implement live per-interval scheduling, priority/backpressure, incremental reconciliation/backfill, restart recovery, health/status and monitoring; validate Bybit, MEXC and Bitget first, then Hyperliquid and additional supported futures adapters explicitly.
6. **Historical migration and local downloader:** convert existing DuckDB/legacy price data using consistent source snapshots into a separately staged Parquet archive; migrate symbol, listing, delisting and coverage metadata. Validate all original data, including no-longer-default intervals, against the destination before making it authoritative. Upgrade the Windows downloader to committed/on-demand snapshots and test compaction-aware incremental synchronization.
7. **Linux deployment and acceptance:** run the Python collector as a systemd service, perform crash/restart and missed-schedule tests, measure actual storage and collection latency, and complete a multi-day soak test (including a simulated month-end). Document the operating commands and configuration. Keep original databases, backups and prior launcher available until cutover passes.

**Python acceptance gate:** all listed operational features and tests must pass together on the Python implementation. The resulting Python code is the maintained reference version. At the operator's request, isolated Rust development may proceed while the operator completes Python verification and VM acceptance manually. The production activation/cutover gate remains unchanged: daily registry refresh, both candle intervals, crash-safe publication, monthly consolidation, incremental repairs and latest-price downloader must pass Python acceptance and Rust parity before switching the service.

### Phase B — Rust migration and parity (isolated development approved)

Port the proven Python behavior and fixtures, rather than redesigning storage or scheduling again during the language migration. Use the same configuration semantics, standardized candle schema, directory layout, SQLite catalog protocol, committed manifest format and reconciliation rules so the Python and Rust collectors/downloader remain compatible.

**Rust implementation checkpoint:** [`rust/futures-collector/README.md`](rust/futures-collector/README.md). The separate Cargo project includes configuration, shared native candle/calendar validation, all four adapters, pooled Reqwest HTTP, persistent weighted rate limits, schema-v4 SQLite lifecycle/coverage/revisions, durable job planning and retries, a bounded Tokio runtime, a pinned archive-preparation worker, immutable Zstd Arrow/Parquet generations, disk-backed key/revision merge/sort and streaming exact readback, safe nonoverlapping fragment append, parity-format catalog/manifest publication, daily/month-end guard, on-demand downloader snapshot responses, disk-backed exact hot eviction, audit blocking, health reporting and recovery. Default config now enables Bybit/MEXC/Bitget/Hyperliquid native 5m/4h. Rust writes require a new explicit replay marker and reject Python migration roots. An isolated experimental live entry point and example service definition exist, but no real live API or VM run has occurred.

**Evidence:** the workspace-local Rust 1.100.1/LLVM-MinGW build and all 13 normal Rust tests passed; the separately executed large disk-backed benchmark also passed. The synthetic four-provider fixture produced 4 identical planner decisions, 11 identical provider outcomes, exact transactional registry/hot/coverage/gap state, and 12 exact published rows across 8 partitions. Python and Rust independently verified each other's committed files; the existing Windows downloader accepted the Rust manifest. A separate two-row synthetic Python migration with one preserved-only record verified cross-language legacy metadata/preservation compatibility and that Rust refuses to write an activated Python migration root. The large test published and corrected **1,049,600 synthetic rows** in one month and verified exact eviction under a 128 MiB configuration; 202.42 seconds total in debug (initial publication 30.83s, correction 65.80s, eviction 88.86s). Rust read-only status of the real stage confirmed schema v4, `migration_status=staging`, no published snapshot. No full historical verification, activation, data changes or live deployment was performed.

**Production-data and release checkpoint:** [detailed report](rust/futures-collector/PRODUCTION_PARITY_RESULTS.md). Both independent readers checked all 1,970 staged price Parquet files and 83 metadata files across 1,940 monthly partitions/43 databases; all 589,298,952 canonical and 2,780,179 preservation rows matched exact ordered typed column fingerprints. Four actual isolated monthly test partitions (10,211,684 rows) passed compaction, one-key correction, exact hot eviction and committed verification parity. The largest MEXC 5m October 2026 month (8,647,550 rows) exposed Python DuckDB OOM at 1 and 2 GiB archive budgets; Python succeeded at 4 GiB, while Rust completed the full workflow at 1 GiB (64.17s compaction, 41.28s correction, 11.05s eviction; 555.5/553.3/313.1 MiB peaks). At matched 4 GiB Python rewrote the large month faster but used more RAM; no unsupported universal speedup claim. The real timestamp-tail append of 1,015 MEXC candles retained both existing files, with publish 0.62s Rust vs 1.22s Python and exact appended value parity. The release regression suite passed 15 tests plus the separate 1,049,600-row scale test (85.85s total at 128 MiB) and synthetic cross-language replay. Rust candidate-partition inventory and revision-zero legacy timestamp validation were aligned with Python and regression-tested. The original stage is still `staging`, no published manifest; this reader parity does not replace the owner's independent original-source verification or manual activation.

**Production-readiness checkpoint:** [detailed results](rust/futures-collector/PRODUCTION_READINESS_RESULTS.md). Optimized Rust passed 102 offline API response/failure cases and all 12 public response captures (3,083 discovered markets and eight exact settled candles) against Python. Bounded canonical/preservation/metadata/series audits now persist the Python-compatible rotation cursor and durable alarm; nine bounded cross-language rounds wrap through all eight synthetic partitions, the tiny Python migration verifies preservation audit parity without allowing Rust writes, and injected file/series corruption blocks publication/eviction until repaired. The 19-test release suite also covers failed-exchange isolation and restart retry, low-disk preflight and backup failure handling. The shared Windows downloader lock and pin protocol passed both pin/release directions, lock contention and malformed-pin refusal; retirement remains plan-only. Verified backup/restore of the prior isolated real MEXC benchmark retained 8,647,550 current rows, three snapshots, six historical Parquet files and 492,794,659 inventoried bytes; Python independently checked all historical file hashes, current rows, SQLite integrity, audit and retirement parity. Local copy/verify/restore took 3.20/0.71/3.04s. The real stage is unchanged and unactivated.

**Pending for production Rust parity:** the owner will perform Linux performance and multi-day VM acceptance and Python independent source-to-archive verification/activation. Reproduce live Reqwest/TLS/rate-budget acceptance, actual crash/disk-full/reboot/clock and interrupted downloader transfer tests on Linux; make and verify an independent off-machine backup, and test controlled migration-metadata-preserving production writes/fallback on a separate accepted copy. Optimize large overlapping rewrites if measured Linux latency demands it. The observed Python 1/2 GiB cap failures require sufficient actual VM headroom for the tested 4 GiB setting or a separately validated Python optimization; the repository production TOML is intentionally unchanged. All earlier cutover/backup obligations remain in force; no destructive retirement or live writer switch is enabled.

Suggested Rust components: Tokio scheduler and bounded tasks, Reqwest connection-pooling HTTP client, Serde typed exchange responses, UTC/timezone support, Apache Arrow/Parquet writer, Rusqlite state/catalog, tracing and CLI configuration. Retain the same exchange-specific limits and validation rules; benchmark expected performance improvements rather than assuming them.

The proposed Rust project layout from the original migration plan, subject to the finalized Python module interfaces, is:

```text
rust/futures-collector/
  Cargo.toml
  config.toml
  src/
    main.rs
    config.rs
    models.rs
    validation.rs
    rate_limit.rs
    scheduler.rs
    exchanges/
      bybit.rs
      mexc.rs
      bitget.rs
      hyperliquid.rs
    markets/discovery.rs
    reconciliation/gaps.rs
    storage/
      sqlite.rs
      parquet.rs
      compaction.rs
      publication.rs
  tests/
  deploy/futures-collector.service
```

The data and downloader remain language-independent; Python/Polars/DuckDB can continue to read the committed Parquet dataset for research, without requiring a rewrite of strategy code. DuckDB may remain a one-time legacy conversion or read-only analytical tool; it is no longer the authoritative price store after the Python cutover.

1. Establish Rust project and shared types/traits; port the Python regression fixtures.
2. Implement shared HTTP/limiter, clocks, scheduler, storage/catalog and publication with byte/schema compatibility tests.
3. Port Bybit, MEXC, Bitget, Hyperliquid and other validated Python futures adapters individually; preserve the current default enablement unless explicitly changed.
4. Replay captured responses against Python and Rust outputs; compare canonical rows, coverage, market lifecycle changes and snapshot manifests. Use separated test stores and avoid doubling live exchange request load.
5. Perform VM soak and failure-injection tests; verify the existing downloader and research readers against Rust publications. Switch the systemd service only after parity is demonstrated. Retain Python as a known-good fallback, with the same validated data/manifest conventions.

## 9. Acceptance tests and release gates

| Area | Required verification before Python completion, then repeated for Rust parity |
| --- | --- |
| Market registry | Complete multi-page refresh; failed/partial/empty refresh keeps prior snapshot; new listing, explicit delisting, suspect missing market, relisting; restart before/after 08:00 |
| Candle scheduling | Only enabled native intervals; exchange-specific boundaries and settlement delay; catch-up after outage; bounded queue and fair rate budgets including concurrent discovery/backfill |
| Validation | Invalid OHLCV, conflicting duplicates, off-grid and incomplete candles, partial responses, retries, no unsafe checkpoint advancement |
| Reconciliation | Head/interior/tail gaps; delisted and newly listed markets; limited historical reach; invalid range never silently marked complete |
| Storage | SQLite/Parquet transaction boundaries, sorted/type-correct files, number of rows and unique key equality, late corrections, disk-full and abrupt termination, no visible partial file |
| Monthly archive | UTC boundary vs local calendar, short/long/leap months and year rollover; interrupted and repeated compaction; partial coverage and late repair; manifest contains one active generation |
| Downloader | Initial full download, incremental/on-demand latest snapshot, hash mismatch or disconnect, source compaction during transfer, no duplicate active files or overwriting unrelated PC data |
| Historical conversion | Every migrated partition compared by row count, canonical keys, timestamp range, numeric values and exact deterministic checksums or bidirectional difference; preserve original source and metadata until separately validated |
| Service | Startup/reboot, failed exchange isolation, clean shutdown, status/log access, free-disk alarm, monitor latest-candle and market-discovery lag; multi-day Linux soak |

## 10. References and measurements

- Benchmark script and per-database results in the repository: `benchmarks/benchmark_parquet.py` and `data/storage-benchmark-20261202/results.json` (the actual historical datasets remain outside Git).
- Existing Windows downloader: `download_price_history.py`, based on `connect_vm.py`; offline tests: `tests/test_download_price_history.py` (no connection credentials should be copied into the repository or documentation).
- [Apache Parquet format](https://parquet.apache.org/docs/file-format/), [DuckDB Parquet tips](https://duckdb.org/docs/current/data/parquet/tips), [SQLite WAL](https://sqlite.org/wal.html).
- Official market discovery documentation: [Bybit](https://bybit-exchange.github.io/docs/v5/market/instrument), [MEXC](https://mexcdevelop.github.io/apidocs/contract_v1_en/#get-the-contract-information), [Bitget](https://www.bitget.com/docs/catalog/classic-contract-market/classic-contract-market), [Hyperliquid](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/info-endpoint/perpetuals).
- Existing futures tests are the starting suite for behavior parity (`tests/test_strict_futures_integrity.py`, `tests/test_futures_reconcile.py`, `tests/test_integrated_futures_symbols.py`, and the exchange-specific rate-limit/window tests).
