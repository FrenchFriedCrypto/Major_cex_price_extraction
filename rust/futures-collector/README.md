# Rust futures collector — Phase B parity implementation

**Status:** Rust development began at the operator's request while the separate
Python historical verification and VM acceptance are deferred to the operator.
This is an independently compiled, tested Rust implementation, **not a
production cutover**. The Python collector and its 43-database migration
stage remain untouched and are still the reference. Production archive writes
and migration activation from Rust are deliberately disabled.

**Production-data parity and release benchmarking completed:** see
[PRODUCTION_PARITY_RESULTS.md](PRODUCTION_PARITY_RESULTS.md) for the full
592,079,131-row independent staged-reader comparison, real four-exchange
monthly merge/correction/eviction and MEXC incremental-tail benchmark, exact
timings/RAM/bytes, the Python 1/2 GiB large-month OOM findings, and reproduction
commands. None of these checks replaces the owner's source-to-archive
verification or the deferred Linux VM acceptance.

**Production-readiness checkpoint completed locally:** see
[PRODUCTION_READINESS_RESULTS.md](PRODUCTION_READINESS_RESULTS.md) for 114/114
Python/Rust API response/failure cases (including 12 live public response
captures), rotating audits with durable alarms, Windows downloader-compatible
retirement pins and lock contention, and verified backup/restore of the isolated
8,647,550-row MEXC benchmark archive. The full historical stage is not activated.

## Implemented

| Area | Rust implementation |
| --- | --- |
| Configuration | Python TOML keys/defaults, validated native intervals, bounds, timezone and conservative exchange caps. Default enablement is Bybit/MEXC/Bitget/Hyperliquid 5m+4h. |
| Providers | Native Bybit, MEXC, Bitget and Hyperliquid discovery and candle request/response adapters, complete Bybit pagination, strict quote turnover for the first three and native Hyperliquid volume. |
| Networking | Reqwest pooled HTTP, bounded Tokio workers, separate MEXC detail limit, rolling weighted rates with Python-compatible persistent JSON/locks, conservative Hyperliquid 104-weight pre-reservation/refund, shared cooldowns and typed outcomes. |
| State | Python schema-v4 SQLite (WAL/FULL) including transactional discovery, confirmation of suspicious universes, suspect/delisted/relisted lifecycles, imported identity mapping, hot revisions and merged exact coverage. |
| Jobs | UTC 5m/4h and other supported native calendar grids, discovery catch-up, 5m priority/4h staggering and overdue fairness, coalesced live targets, repair/revision/backfill, persisted retries, documented Hyperliquid history floor, one in-flight series. |
| Archive | Arrow schema and UTC microseconds, Zstd Parquet, immutable monthly partition/generation names, exact streaming readback, per-file SHA-256, coverage proofs, revision-aware corrections, strictly nonoverlapping tail-fragment append, daily/on-demand publication, month-end grace and compaction. Disk-backed external merge/sort and bounded Arrow batches avoid storing a whole large month in RAM. Pinned read snapshot preparation runs on a separate worker; only the owner commits catalog and atomic manifest pointer. Old files are retained. |
| Maintenance | Verified snapshot recovery, Python request/response file protocol, exact hot eviction only when key/value/revision already appears in the committed files, bounded rotating audit with durable cursor/alarm blocking publication/eviction, graceful signal shutdown and durable runtime heartbeat. |
| Retirement and recovery | Downloader-compatible persistent pins and shared OS lock, conservative non-deleting retirement plan, verified SQLite logical backup with complete immutable history, and non-overwriting separate-root restore. |
| Read-only inspection | Schema-v4 catalog/status/next-job inspector, live candle lag and gap counts, heartbeat, discovery/archival age, rate utilization, disk reserve and committed snapshot verification including legacy preserved price and metadata files. |

The writer requires an **explicit, separately initialized** `.rust-replay-v1`
data root. It refuses any nonempty foreign directory, and any historical
migration root. You can inspect the Python root read-only; Rust cannot publish,
prune, activate, or start collecting against it. No Rust service or live API
call was made during development.

## Build and run the offline regression tests

Use a current stable Rust toolchain and a native C compiler for bundled SQLite,
TLS and Zstd; this project's `Cargo.lock` pins the tested dependencies.
On Linux, from this crate directory:

```bash
cargo fmt --all --check
cargo test --locked
cargo build --locked --release
python tests/parity.py --binary target/release/futures-collector
```

On this Windows development workstation, Rust 1.100.1 and LLVM-MinGW were
installed in the repository's ignored `data/rust-toolchain/` directory (no
system PATH or Python installation changes). Use the helper from the crate
directory to recreate the local process environment and run tests:

```powershell
.\scripts\windows-test.cmd 'C:\Users\nickh\AppData\Local\Programs\Python\Python312\python.exe'
# Include the separately opt-in million-row spill benchmark:
.\scripts\windows-test.cmd 'C:\Users\nickh\AppData\Local\Programs\Python\Python312\python.exe' large
# Reproduce optimized release build/test (optional third argument: large):
.\scripts\windows-test.cmd 'C:\Users\nickh\AppData\Local\Programs\Python\Python312\python.exe' release
# With an independently installed regular Rust toolchain instead:
cargo test --locked
python tests/parity.py --binary target/debug/futures-collector.exe
```

The tests use only synthetic temporary fixtures. They cover malformed and
partial responses, discovery pagination/lifecycle confirmation, calendar and
settlement boundaries, rate limits across instance restart, exact validation,
durable retries, late corrections, immutable generation recovery, pinned
high-water publication while new values arrive, safe hot eviction, and an
actual Tokio service with a mock provider and a fresh snapshot request. The
cross-language fixture replays the same provider payloads into both collectors
and compares planner choices, provider outcomes, lifecycles, SQLite revisions,
coverage and gap state, PyArrow values, catalog and manifest schema. Python and
Rust verify each other's snapshot, and Python's existing Windows downloader
accepts the Rust manifest. A separate tiny synthetic Python migration tests
canonical and preserved-only Parquet files and the Rust read-only guard.

**Earlier Windows evidence (debug build):** 13 normal Rust tests passed,
plus the separately executed million-row test. With an archive memory
configuration of 128 MiB, the latter generated 1,049,600 canonical synthetic
rows in one month, wrote six immutable Parquet files, republished after a late
correction, verified each manifest and evicted only exact committed hot rows.
Setup 16.60s; initial publication 30.83s; overlapping correction 65.80s;
exact eviction 88.86s; total 202.42s. This is an offline correctness/scale test,
not a release-build performance comparison or real exchange benchmark.
Linux/SOAK resource and latency measurement remains mandatory. The normal
suite also proves strictly later fragments retain the previously published file
instead of rebuilding the entire month. For a regular Rust toolchain, run the
large test separately using `cargo test --locked --test core large_partition_spill -- --ignored --nocapture`.

The final optimized `cargo test --release --locked` passed 15 normal tests;
the same separate million-row fixture passed in 85.85s under the 128 MiB
configuration. The release binary also passed synthetic cross-language and
legacy-preservation fixtures. All actual staged files were then independently
decoded by both readers with identical fingerprints, and real tests passed
on isolated monthly copies totaling 10,211,684 rows. See the production parity
report for the detailed Windows benchmark and measured limits.

## Offline CLI examples

From this crate (use `.exe` on Windows):

```powershell
target/debug/futures-collector.exe check-config
target/debug/futures-collector.exe --config tests/fixtures/config.toml --data-directory ../../data/rust-replay-demo replay --initialize --fixture tests/fixtures/provider_replay.json
target/debug/futures-collector.exe --config tests/fixtures/config.toml --data-directory ../../data/rust-replay-demo status
target/debug/futures-collector.exe --config tests/fixtures/config.toml --data-directory ../../data/rust-replay-demo verify-snapshot
target/debug/futures-collector.exe --config tests/fixtures/config.toml --data-directory ../../data/rust-replay-demo audit-once
target/debug/futures-collector.exe --config tests/fixtures/config.toml --data-directory ../../data/rust-replay-demo retirement-plan
target/debug/futures-collector.exe --config tests/fixtures/config.toml --data-directory ../../data/rust-replay-demo backup --destination ../../data/rust-replay-demo-backup
target/debug/futures-collector.exe --config tests/fixtures/config.toml verify-backup --backup ../../data/rust-replay-demo-backup
target/debug/futures-collector.exe --config tests/fixtures/config.toml restore-backup --backup ../../data/rust-replay-demo-backup --destination ../../data/rust-replay-demo-restored
```

Use a **new** replay directory for each scenario from the beginning; do not
replay old discovery timestamps into an already populated state. The fixture
config enables all four exchanges only to exercise the offline adapters. The
normal TOML also defaults to all four exchanges. Default Rust replay storage is the repository-root `data/rust-replay` (not
the live Python archive `data/collector`). See [storage layout](../../STORAGE_LAYOUT.md).

### Live 5m collection cadence

The Rust service's `config.toml` sets
`[scheduling].five_minute_live_cadence_seconds = 3600`. The stored candles
remain native 5m OHLCV: an hourly batch becomes due 30 seconds after each
UTC hour boundary and normally retrieves 12 new candles plus one overlapping
candle (13 total). On retry the overlap can be omitted, but the entire new
hour remains the live target. The scheduler does not create live or repair
jobs for candles in the unfinished collection hour; older backfill, repair
and revision jobs still run independently. Missed hours remain in the
durable gap queue for repair.

The 4h schedule, worker allocation, exchange budgets and 100 ms internal
scheduler poll are unchanged. The status report distinguishes actual
`settled_end_ms` from the scheduled `live_target_ms` so an intentionally
uncollected intra-hour tail does not count as live lag. Configs without
the new setting (including the shared Python parity fixtures) retain
the previous 300-second cadence.

The command arguments `--config` and `--data-directory` share the Python
semantics. `publish`, `recover`, `prune-hot` and `request-snapshot` are available
only in Rust replay roots. Read-only `status`
can inspect the full Python migration without independently verifying its price
files; `verify-snapshot` requires a committed snapshot and hashes its files.
`audit-preview` is bounded and read-only, including on Python catalogs.
`audit-once`, retirement and pin commands, and backup creation require an
explicit isolated replay root. Only release a pin you own and know is no
longer active. Backup and restored roots must be separate new directories;
the backup itself is read-only for collector purposes. No deletion exists.

## Experimental live service (not started or accepted)

The Tokio runtime can be exercised using the mock provider via `cargo test`.
An explicit opt-in `run-collector --experimental-live` is present for future
controlled live experiments, but it **will** issue real exchange API requests.
Do not run it alongside any legacy or Python collector. Do not deploy it to the
production root or enable the example systemd unit before independent Python
acceptance and a separately approved Rust test window. The included unit is
an example only; no installer changes the Python service or user credentials.
Use `init-replay` with a new explicit data path to initialize an empty test root
without API traffic; never reuse the synthetic replay demo for real collection.

## Remaining production gates

- Finish operator-owned Python independent historical verification/activation
  and Linux acceptance. Keep the source DuckDB files, baseline and backup.
- Windows production-data release parity and real multi-million-row benchmarks
  have passed. Reproduce locally on Linux during the owner's acceptance,
  verify disk scratch/headroom, and optimize overlapping repair if latency
  requires it (large Rust rewrites currently trade wall time for lower RAM;
  tested real strictly later tails already append). No archive retirement is
  enabled; reader pins are safe because old generations are retained.
- The local API/failure, bounded audit, reader-pin and backup/restore checkpoint
  has passed (see readiness report). Repeat under Linux, including actual
  abrupt termination/disk exhaustion, month-end and clock/timezone recovery,
  downloader transfer interruption and all production acceptance fixtures.
  Make and verify a separate off-machine backup before destructive retirement.
  The bundled offline fixtures are not a substitute for live soak.
- Validate Linux release build, TLS/API reachability, resource usage, restart
  and graceful shutdown, production scheduling/load and clock recovery.
  Compare storage and lag vs Python under equivalent conditions. The live
  service remains experimental until the multi-day acceptance passes.
- Only **after both implementations' acceptance**: enable controlled production
  catalog writes, preserve migration metadata across publications, demonstrate
  safe Python/Rust fallback on an independent copy, and replace the production
  systemd unit in an explicitly authorized switch. Do not copy the isolated
  replay marker into the real archive to bypass the guard.
