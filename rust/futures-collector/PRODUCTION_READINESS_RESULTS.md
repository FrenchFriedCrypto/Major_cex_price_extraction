# Rust production-readiness checkpoint — 2026-12-03

This is a Windows release-build acceptance checkpoint, not the production
switch. The earlier [production parity and benchmarks](PRODUCTION_PARITY_RESULTS.md)
remain the evidence for the 592,079,131 staged rows and four real monthly
benchmark partitions. This round did **not** rerun the owner's historical
source-to-archive verification, activate the migration, start a live collector,
delete immutable generations, or change the Python production configuration.

## 1. Public API response and failure parity

The offline `api-probe` command exercises the same Rust response classifier,
exchange parsers and exact-window validator used by collection. The Python
comparison calls its reference request layer with mocked HTTP responses and
the actual exchange adapters. All **102 deterministic cases matched**:
HTTP 400/401/403/404/418/429/500/503, timeouts, malformed JSON, fractional and
HTTP-date Retry-After, Bybit body-code 10006, incomplete/repeated discovery
cursors, duplicate/conflicting candles, invalid numbers, negative turnover,
off-grid timestamps, missing quote turnover, mismatched MEXC arrays, wrong
Hyperliquid identity/close time, and the checked-in normal/partial/empty fixtures.
Comparison covers normalized status, market identity/listing/lifecycle fields,
exact OHLCV and timestamp values, and minimum applicable cooldowns.

The transport classifier now matches Python's retryable/terminal distinctions,
including Bybit's minimum 600-second forbidden cooldown and Hyperliquid's
retryable failed `post_info` window. Retry-After cooldowns are shared and
persistent; MEXC detail requests also respect their endpoint limit. Rust
deliberately does not follow redirects, and defers window retries to its durable
scheduler rather than immediately bursting HTTP retries. For other retryable
HTTP conditions its persisted Retry-After can be more conservative than Python.

One bounded, unauthenticated, read-only public capture per exchange consisted
of discovery and one settled BTC 5m/4h request each. All 12 HTTP responses were
200; every normalized market/candle matched exactly. No extra discovery page
was required and no request was retried.

| Exchange | Matching discovered markets | Matching settled candles | HTTP responses |
| --- | ---: | ---: | ---: |
| Bybit | 842 | 2 | 3/3 |
| MEXC | 1,104 | 2 | 3/3 |
| Bitget | 902 | 2 | 3/3 |
| Hyperliquid | 235 | 2 | 3/3 |
| **Total** | **3,083** | **8** | **12/12** |

Combined result: **114/114** cases. The public capture used Python's HTTP
client to collect response bodies for independent replay; it is not an
end-to-end Reqwest/TLS live soak or a benchmark of provider latency. The
collector was not running. Authentic HTTP failure cases were simulated rather
than deliberately provoking a rate limit or violating an exchange restriction.

Evidence: [offline cases/report](../../data/rust-readiness-api-synthetic-20261203/report.json),
[capture and comparison report](../../data/rust-readiness-api-capture-20261203/report.json),
[captured response fixture](../../data/rust-readiness-api-capture-20261203/responses.json).

## 2. Rotating integrity audits and failure injection

Rust now uses the Python-compatible persisted cursor for independently bounded
canonical partitions, legacy preservation partitions, preserved metadata files
and series. It validates the current pointer/immutable manifest/catalog, hashes
selected files, checks aligned coverage and exact expected gaps, and confirms
the series' first/last verified bounds. The service's audit worker uses a pinned
read-only SQLite transaction; only the writer commits the cursor or alarm.
On an error, the cursor does not advance and publication and hot eviction are
blocked until a successful audit clears the alarm. Read-only `audit-preview`
does not advance the cursor and can inspect a compatible catalog. `audit-once`
requires a Rust replay root.

The four-provider replay matched Python for **nine** bounded audit rounds
through all eight partitions and wraparound. A separate two-row synthetic
activated Python migration matched the preservation and metadata audit cursor
without granting Rust write access. Three additional audits on the restored
real MEXC benchmark matched the reference (two partitions; no scheduled series
in this particular archive-only benchmark). Regression tests independently
exercise actual cursor rotation across multiple series and partitions, an
invalid first-verified marker, corrupted Parquet bytes, retained alarm and
cursor, refusal to publish/evict, and successful recovery after repair.

An offline mock 429 failure in Bybit left its coverage untouched while Bitget
continued to collect; the retry timestamp and failure persisted through a
restart, and successful later retry repaired coverage. A free-disk preflight
failure preserved the committed pointer and allowed publication once the
threshold was restored. This tests low-disk policy, not physical disk exhaustion.

## 3. Retirement and downloader pins

Implemented `retirement-plan`, `pin-snapshot`, and `release-pin` with the
same OS retirement lock and persisted version-1 JSON pin protocol as the
Windows downloader. Current, configured recent/young snapshots, a migration
baseline if present, and every persistent reader pin are protected. Candidate
files are catalogued immutable files unreferenced by protected snapshots; no
filesystem glob grants eligibility. Invalid pin records and conflicting
historical file identities fail closed. A lost reader connection is not a
reason to expire its pin automatically. No archive deletion command exists.

On the restored real MEXC copy, Python and Rust produced identical retirement
plans, including an eligible old generation of 163,733,550 bytes when unpinned.
The actual downloader helper pinned an old snapshot, Rust protected it and
released that exact pin; the reverse Rust-pin/Python-release workflow passed.
A Python-held Windows byte-range lock blocked the Rust planner, and a malformed
pin failed closed. All archive files were retained. The synthetic Rust test also
demonstrates that an old pinned snapshot and its immutable files survive backup
and restore, and that explicit release changes only planning eligibility.

## 4. Backup/restore and independent validation

`backup` requires an explicitly named stopped Rust replay root. It holds the
writer and downloader retirement locks, verifies the committed and historical
catalog, copies the logical SQLite database using SQLite's online backup API
(including committed WAL state, not live WAL/shm byte copies), copies every
catalogued immutable file, snapshot, pointer, reader pin and present shared
rate-limit state, and records byte sizes/SHA-256 in a versioned backup manifest.
SQLite integrity/foreign-key checks and exact file/inventory comparisons pass
before final exposure. A backup is not a writable replay root; unexpected WAL,
SHM or rollback-journal sidecars are rejected. `restore-backup` verifies again,
copies to a new temporary directory, revalidates and only then exposes a new
isolated replay root with its writer marker. Existing or nested destinations
are refused. No overwrite-in-place or promotion of a backup to production.

Tested using the prior **isolated** MEXC October 2026 5m Rust benchmark (not the
real Python migration). The complete historical archive and catalog were copied
to a new backup and independently restored to another new root:

| Result | Value |
| --- | ---: |
| Current archive rows | 8,647,550 |
| Immutable snapshots | 3 |
| Unique historical Parquet files | 6 |
| Historical file bytes | 492,284,970 |
| Backup inventoried files | 11 |
| Backup inventoried bytes | 492,794,659 |
| Backup + verification wall time | 3.20 s |
| Standalone backup verification | 0.71 s |
| Restore + verification wall time | 3.04 s |

Current snapshot ID `991cb33915674cf1b280f866b6e3cab5`, high-water revision 1.
Python independently verified the current manifest, SHA-256 and exact size of
all six historical files, Parquet footer row totals, SQLite integrity and
foreign keys; the Rust verification returned the same snapshot. The earlier
production-data parity report independently checked the corrected values.
This backed-up archive contains actual prices, not synthetic fake rows.

Separate synthetic tests cover two retained generations, a persistent old
reader pin, a committed-but-unpublished hot revision (restored and successfully
published), refusals to overwrite or nest destinations, tampered backup pointer,
unexpected WAL sidecar, failed restore with no destination exposed, and recovery
after correcting deliberately corrupted test files. No corruption was injected
into the real data copy. The backup is on the **same local Windows disk** for
functional testing; it is not yet the independent off-machine disaster-recovery
copy required for destructive archive retirement.

Evidence: [backup timings and manifest](../../data/rust-readiness-backup-log-20261203.json),
[restored-root verification and interoperability report](../../data/rust-readiness-restored-mexc-parity-20261203.json).

## 5. Reproduction and remaining gates

From the crate, use the installed release toolchain/Python environment. Choose
new evidence directories and use only an isolated, committed Rust root:

```powershell
.\scripts\windows-test.cmd 'C:\Users\nickh\AppData\Local\Programs\Python\Python312\python.exe' release
python tests/api_response_parity.py --binary target/release/futures-collector.exe --output ../../data/api-parity-new
# Exact replay of the saved captures (no network):
python tests/api_response_parity.py --binary target/release/futures-collector.exe --replay-fixture ../../data/rust-readiness-api-capture-20261203/responses.json --output ../../data/api-replay-new
# Optional public response captures, never retry restricted responses:
python tests/api_response_parity.py --binary target/release/futures-collector.exe --output ../../data/api-capture-new --capture
$bin = 'target/release/futures-collector.exe'
$cfg = '../../data/rust-production-benchmark-20261202/mexc-5m-2026-10/config.toml'
$source = '../../data/rust-production-benchmark-20261202/mexc-5m-2026-10/rust'
& $bin --config $cfg --data-directory $source backup --destination ../../data/backup-new
& $bin --config $cfg verify-backup --backup ../../data/backup-new
& $bin --config $cfg restore-backup --backup ../../data/backup-new --destination ../../data/restored-new
python tests/readiness_parity.py --binary $bin --config $cfg --root ../../data/restored-new --output ../../data/restored-parity-new.json
```

The release regression suite passed **19 normal tests**, with the separately
opt-in million-row test already executed during the preceding milestone.
The full synthetic replay, legacy preservation and bounded audit parity also
passed. These local tests complete the requested Windows readiness checkpoint.
Still required before production: operator-owned independent Python historical
verification/activation, Linux release/TLS/rate-budget and multi-day service
acceptance including actual crash/disk-full/reboot/clock and downloader transfer
behavior; independent off-machine backup/restore; controlled migration-
metadata-preserving production-write/fallback test on an accepted separate
copy. Do not bypass the replay marker or activate retirement. Replace the
systemd unit only after explicit cutover authorization.
