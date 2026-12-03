# Rust release production-data parity and performance results

**Status: passed on Windows, offline.** The operator requested that Rust parity
and release benchmarking proceed while Python's independent source-to-archive
verification, migration activation and Linux VM acceptance remain manual.
The real migration root was read-only throughout; all publication, correction,
eviction and append experiments used separately initialized copies. No live API
requests, VM changes, production configuration changes or source DuckDB reads
were made for this benchmark.

## 1. Complete staged-data reader parity

The Rust release `fingerprint-stage` command and the Python PyArrow parity
reader independently decoded the *full staged archive*, not a sample. Every
referenced price Parquet file was checked for size, SHA-256, schema, footer
count, decoded row count and typed ordered column values. The fingerprint
uses little-endian Float64/Int64/UTC-microsecond bytes, UTF-8 bytes plus string
lengths, and nullable-column validity masks with normalized null values. It
is independent of Arrow batch/row-group boundaries. Equality of every column
stream in its original row order establishes staged row-by-row reader parity.

| Metric | Result |
| --- | ---: |
| Exchange/interval databases | 43 |
| Monthly partitions | 1,940 |
| Canonical rows | 589,298,952 |
| Preserved-only rows | 2,780,179 |
| **Total rows compared** | **592,079,131** |
| Referenced price Parquet files | 1,970 |
| Referenced staged metadata files | 83 |
| Price file bytes | 12,366,465,215 (11.517 GiB) |
| Differences | **0** |

The existing SQLite migration partition catalog also matched the report's
partition/file inventories. Its before/after state remained `staging`,
`complete_selection=true`, `verified_ms=null`, `baseline_snapshot_id=null`;
no published manifest or Rust replay marker exists in the real root. The
stage report's SHA-256 remained
`97c83303e06444a50c009bad09dc768fddd960145db72499a3c79301de4f4d43`.

**Important:** This is independent Python-vs-Rust reading and exact decoded
value comparison of staged Parquet, not independent comparison with the
legacy source databases. It does not replace the owner's deferred Python
`collector_migration.py verify` or authorize activation.

### Full reader performance

| Reader | Wall time | CPU time | Decoded rows/s | Peak working set |
| --- | ---: | ---: | ---: | ---: |
| Rust release | 156.31 s | 116.84 s | 3.79 M | 61.5 MiB |
| Python / PyArrow | 85.71 s | 145.11 s | 6.91 M | 570.4 MiB |

Rust used about **89% less peak working set** but was slower in wall time.
The Rust reader ran first, and the Python reader could benefit from the warmed
Windows cache and PyArrow's parallel decoding. These numbers are a measured
one-pass comparison, not a cache-neutral throughput claim.

Evidence: [full summary](../../data/rust-production-parity-20261202/summary.json),
[combined machine-readable benchmark evidence](../../data/rust-production-parity-20261202/combined-benchmark-summary.json),
[Python fingerprints](../../data/rust-production-parity-20261202/python-fingerprints.json),
[Rust fingerprints](../../data/rust-production-parity-20261202/rust-fingerprints.json).
The mixed canonical/preserved Bybit monthly
[smoke test](../../data/rust-prod-parity-smoke-20261202/summary.json) also passed.

## 2. Real monthly publication and historical-correction comparison

Four complete real partitions were selected, including the largest five-minute
partition in the entire staged archive. The canonical files and clipped
coverage/market records were copied to separate Python and Rust benchmark
directories. An artificial un-compacted baseline flag required a genuine
month rewrite without changing any original candles. Then the test deliberately
changed one existing candle's volume inside each benchmark root and published
its revision. An independent streamed fingerprint proved equality to every
original row, with precisely that expected revision/close-time/volume change.
Both catalogs, complete coverage summaries, empty/partial months, compacted
flags and high-water revisions matched. Exact verified hot eviction removed
one synthetic correction only; the committed archive was independently
verified afterwards. All **10,211,684 real baseline candles** across the four
partitions were compared after both full rewrites.

Environment: Windows 11; Intel Core i5-14400F (10 cores, 16 logical processors),
approximately 32 GiB installed RAM; Rust 1.100.1 optimized `--release --locked`
with LLVM-MinGW, Python 3.12.10, DuckDB 1.5.4, PyArrow 25.0.0. Both sides used
the same TOML budget per case; Python archive threads = 2, Rust scratch SQLite
and Arrow groups are bounded but not an identical internal RAM algorithm.
Sequential processes include startup overhead; cache is not forcibly cleared,
and language order was alternated for the initial cases.

### End-to-end operation wall time (seconds)

| Actual partition | Rows | Archive setting | Python compact | Rust compact | Python correction | Rust correction | Python prune | Rust prune |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Bybit 4h, 2026-10 | 146,552 | 1 GiB | 1.51 | 0.71 | 1.52 | 0.71 | 1.01 | 0.31 |
| Bitget 4h, 2026-07 | 131,304 | 1 GiB | 1.52 | 0.61 | 3.72 | 0.64 | 1.01 | 0.21 |
| Hyperliquid 5m, 2026-08 | 1,286,278 | 1 GiB | 5.33 | 6.14 | 5.23 | 5.73 | 1.41 | 1.52 |
| MEXC 5m, 2026-10 | 8,647,550 | 4 GiB | 36.75 | 50.81 | 29.53 | 42.57 | 3.62 | 10.75 |

Correction means publication after the one normalized live revision was
committed. The separate per-operation JSON evidence includes ingestion and
snapshot verification timings, CPU time, exit codes and peak working set.
Small-case improvements include Python interpreter/import startup costs.
A final guarded-harness Bitget retest passed with reverse language order
(Python correction 1.42s, Rust 0.61s), demonstrating single-run variability;
the primary table retains the original sequential measurements.

### Peak working set during correction publication and output size

| Actual partition | Python peak MiB | Rust peak MiB | Python output bytes | Rust output bytes |
| --- | ---: | ---: | ---: | ---: |
| Bybit 4h | 216.6 | 78.7 | 3,882,698 | 3,901,777 |
| Bitget 4h | 210.9 | 76.2 | 3,419,267 | 3,416,469 |
| Hyperliquid 5m | 548.2 | 215.3 | 29,328,647 | 29,544,381 |
| MEXC 5m, 4 GiB setting | 2,763.9 | 1,593.9 | 163,733,555 | 164,275,716 |
| **Total active output bytes** | — | — | **200,364,167** | **201,138,343** |

The Rust Zstd encoder produced about 0.39% more active bytes in aggregate;
files differ in encoding and IDs, but exact decoded values and schema matched.
Rust is not universally faster: on the largest monthly rebuild and exact
eviction Python/DuckDB was faster with sufficient RAM. Rust's principal
measured advantage on these real data is lower working set and continued
correctness at a smaller configured archive budget.

## 3. Largest-partition memory limit finding

The MEXC 8,647,550-row month was attempted with the unchanged production
default **1 GiB** archive setting. Python 1 GiB failed safely with DuckDB
`OutOfMemoryException` during relation validation/merge; increasing only the
isolated test setting to **2 GiB** still failed (19.89s, observed process peak
2,185.4 MiB). Both failures retained the previous committed baseline. The
4 GiB comparison succeeded; it peaked around 2.7 GiB working set during the
Python monthly rewrite. No production settings were changed.

Rust's full isolated workflow also completed at the original 1 GiB setting:

| Rust release / MEXC 5m at 1 GiB | Wall time | Peak working set |
| --- | ---: | ---: |
| Full real-month compaction | 64.17 s | 555.5 MiB |
| Late correction publication | 41.28 s | 553.3 MiB |
| Exact hot eviction | 11.05 s | 313.1 MiB |
| Committed snapshot verification | 0.21 s | 9.7 MiB |

The 1 GiB Rust output was independently compared to the full original staged
month and to the expected one-key corrected value stream. Do not interpret the
configured archive memory budget as an OS-enforced hard cap. These measurements
make the Python 1 GiB default **unsuitable for the measured largest month**
under the tested 2-thread workload. For manual Linux acceptance, allow
sufficient RAM/headroom for the proven 4 GiB Python setting (or separately
optimize Python's largest-month rewrite and revalidate it), then measure on
the actual VM; a 4 GiB total-RAM VM is not a safe assumption for that setting.
Rust was successful at 1 GiB locally, but its Linux memory/latency still needs
the owner's acceptance.

Evidence: [initial three-case summary](../../data/rust-production-benchmark-20261202/summary.json),
[1 GiB exact Rust outcome](../../data/rust-production-benchmark-20261202/mexc-5m-2026-10/one-gib-outcome.json),
[1 GiB Rust completion](../../data/rust-production-benchmark-20261202/mexc-5m-2026-10/rust-only-completion.json),
[2 GiB failure evidence](../../data/rust-production-benchmark-mexc-2g-20261202/mexc-5m-2026-10/evidence.json),
[4 GiB matched benchmark](../../data/rust-production-benchmark-mexc-4g-20261202/summary.json).
The original failure logs and copied benchmark roots remain retained.

## 4. Real incremental-tail append at 1 GiB

Held back the last actual five-minute timestamp in the same MEXC month:
8,646,535 exact baseline rows and 1,015 real candles from that timestamp.
Both copies consumed all 1,015 active-market native payload rows using their
normal transactional hot-store paths; OHLCV values were unchanged, with only
new live revision/close-time precision. Before monthly compaction due time,
both compared the exact output and retained the two existing baseline files
with identical hashes, publishing one new fragment. All 8,647,550 candles
were again represented, without rewriting the baseline.

| Operation | Python wall s | Rust wall s | Python peak MiB | Rust peak MiB |
| --- | ---: | ---: | ---: | ---: |
| Ingest 1,015 native real tail windows | 3.23 | 3.02 | 107.7 | 17.1 |
| Incremental fragment publication | 1.22 | 0.62 | 129.1 | 13.5 |
| Verify committed snapshot | 1.01 | 0.21 | 111.2 | 9.9 |

New fragment sizes: Python 54,168 bytes; Rust 54,815 bytes. Evidence:
[real-tail append result](../../data/rust-production-benchmark-append-20261202/mexc-5m-2026-10-tail-append/evidence.json).

## 5. Rust parity corrections and release acceptance scope

Production-data testing identified two protocol differences, now fixed and
regression-tested in Rust: the candidate partition inventory includes
coverage-derived missing partitions and explicitly empty eligible current/
previous UTC months; and the legacy second-resolution close timestamp is
allowed only at revision zero, matching Python's validation. A covered month
without corresponding prices now fails publication instead of disappearing.
No Python core logic or production TOML was changed.

15 normal release-mode Rust regression tests passed, and the separately
executed 1,049,600-row synthetic spill/correction/eviction test passed again at
128 MiB in **85.85 seconds** (setup 9.19s, publication 8.30s, correction 24.95s,
exact eviction 43.37s; earlier debug run 202.42s on the same fixture). The
four-provider synthetic Python/Rust replay and two-row synthetic
legacy preservation/activation guard also passed against the release binary.
The source Python migration is still unactivated, and Rust writes still
require the separately initialized replay marker. Linux acceptance, real API
capture/replay and latency/rate-budget soak, backup/restore, full failure
injection/rotation and retirement-pin coordination were the next production
gates at this checkpoint. See the subsequent
[production readiness results](PRODUCTION_READINESS_RESULTS.md) for the
completed local response replay, bounded audit and pin coordination tests,
and real benchmark-copy backup/restore; Linux and off-machine acceptance
remain deferred.

## 6. Reproduction

From this crate with Python dependencies installed and an optimized Rust
binary built (`cargo build --release --locked`; `.exe` on Windows):

```powershell
# Existing Windows workspace-local toolchain, if needed:
.\scripts\windows-test.cmd 'C:\Users\nickh\AppData\Local\Programs\Python\Python312\python.exe' release
python tests/production_parity.py --stage ../../data/migration-full-20261202 --binary target/release/futures-collector.exe --output ../../data/rust-parity-new-run
python tests/production_benchmark.py --stage ../../data/migration-full-20261202 --binary target/release/futures-collector.exe --output ../../data/rust-benchmark-new-run --memory-mib 4096 --threads 2
python tests/production_benchmark.py --stage ../../data/migration-full-20261202 --binary target/release/futures-collector.exe --output ../../data/rust-append-new-run --append-case mexc/5m/2026/10 --memory-mib 1024 --threads 2
```

Choose new evidence directories; the scripts reject destinations inside or
above the real migration. The four-case default benchmark uses the requested
budget for every case; the measured report above used 1 GiB for the three
smaller cases and a separate 4 GiB run for the largest. To isolate one case,
pass `--case mexc/5m/2026/10`. The report includes failures rather than silently
discarding them. None of these commands opens the original legacy DuckDB files
or activates a historic migration.
