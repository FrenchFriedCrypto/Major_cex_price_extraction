# Bitget higher-timeframe consolidation on the local PC

**The existing suffix trim is complete for the current inputs.** The next
decision is whether to retain the whole history through each series’ last
unrecoverable candle or keep just the individual exceptions. The second
option could replace 35,640,184 more stored candles with reconstruction
ranges. It changes the retention rule and can change reported volume.
No further trim has been applied.

This guide covers `data/migration-full-20261202` only. The normal
`pc_futures_history.py consolidate` command builds a cache for mixed PC/VM
months and skips series with reconstruction ranges. There is currently no
command to publish a Bitget trim.

## Verified starting point

The 13 December 2026 read-only comparison used active PC snapshot
`8166ba875bd145988ee5e9c5d51e2771` and its 113,998,033 physical Bitget 5m
candles. The PC reader also rebuilt every existing Bitget range. Counts
below cover canonical higher-timeframe (HTF) candles only.

| Interval | Logical | Already rebuilt | Still stored | Pass 5m and OHLC checks | Must keep |
|---|---:|---:|---:|---:|---:|
| 15m | 34,937,280 | 11,631,146 | 23,306,134 | 23,301,952 | 4,182 |
| 30m | 17,470,546 | 7,828,028 | 9,642,518 | 9,639,378 | 3,140 |
| 1h | 8,736,164 | 6,246,823 | 2,489,341 | 2,487,328 | 2,013 |
| 4h | 2,183,750 | 1,971,231 | 212,519 | 211,526 | 993 |
| 1d | 6,842 | 0 | 6,842 | 0 | 6,842 |
| **Total** | **63,334,582** | **27,677,228** | **35,657,354** | **35,640,184** | **17,170** |

Of the 17,170 exceptions, 11,893 have no 5m data, 3,014 have partial
coverage and 2,263 have a price discrepancy. All stored daily candles
predate the local 5m history, which begins on 1 January 2023 UTC.

**Volume matters for this choice.** The existing rule tests OHLC only.
The reader sums 5m volume using DuckDB `fsum`. Of the passing rows, 8,627
differ in volume beyond the previous comparison tolerance
(`atol=1e-8`, `rtol=1e-6`). To preserve exact venue volume, compare it
separately and keep every differing row. Recompute the totals under that
rule. The estimate of about 764 MiB less active Parquet assumes the
OHLC-only rule and prorates compressed bytes. Older generations remain
pinned, so publication alone frees no disk space.

## Verify the inputs before planning

Run the following read-only checks from the repository root in PowerShell.
They hash active files and the frozen canonical files, including ZIP-backed
generations. Keep the [retained storage files and rollback checkpoints](PC_HISTORY.md#restoring-historical-files).

```powershell
@'
from pc_futures_history import DEFAULT_BASELINE, REPO, pc_snapshots, receipt
from collector_archive import ArchivePublisher
from collector_config import load_config
from collector_state import Registry

root = DEFAULT_BASELINE
cfg = load_config(REPO / "get_futures_data/collector.toml", data_directory=root)
active, frozen, series = pc_snapshots(root)
with Registry(cfg.state_path, read_only=True) as registry:
    assert ArchivePublisher(cfg, registry).verify_current() == active
print("Active", active["snapshot_id"], flush=True)
doc, original = receipt(root)
assert original == frozen and doc["series"] == series
print("Frozen", doc["baseline"], "coverage SHA-256", doc["sha256"])
'@ | .\.venv\Scripts\python.exe -
if ($LASTEXITCODE -ne 0) { throw 'PC verification failed' }
```

The frozen baseline is `d5d71c1bdd034f519feac151ddea8a36` and the coverage
SHA-256 is `532c2457c016584c753d24291ebf30ff55a1a4e8feaf72dd56104527aafb1d53`.
Stop on a verification failure. If any input ID or hash changes, regenerate
the comparison before relying on the counts. The original local evidence
is in `data/htf-trim-plan.json`, `data/htf-trim-current-summary.json` and
`data/bitget-remaining-cutoffs.json`. These files are outside Git.

## Build a read-only plan

1. Enumerate only `exchange == "bitget"` partitions and exact file paths from
   the active manifest. Read physical HTF rows and physical PC 5m rows
   separately with `hive_partitioning=false`. Exclude older generations,
   legacy preservation, previously omitted keys and the merged VM view.
   Work one UTC month and interval at a time. Reject duplicate HTF keys
   and opens outside verified SQLite coverage.
2. For each existing HTF open, match the same instrument ID and lifecycle
   over the half-open UTC window `[open, next_open)`. Use the exchange
   grid in `futures_common`. A symbol can change. Never join on symbol
   alone or create an HTF key for a gap. Require both total rows and
   distinct aligned 5m opens to equal the expected slot count
   (3, 6, 12, 48 or 288 respectively). Reject missing, duplicated and
   off-grid slots. Use integer microseconds in Parquet and milliseconds
   in the coverage catalog.
3. Compute first open, maximum high, minimum low and last close in timestamp
   order. For each price require finite values and
   `abs(stored - rebuilt) <= 1e-9 * max(abs(stored), abs(rebuilt))`.
   Record the volume comparison separately. For example, the COMPUSDT
   15m bar at 2026-03-26 12:00 UTC has all three slots but a stored close
   of 18.72 and a rebuilt close of 18.73. Keep the stored candle.
4. Save the source IDs, file hashes, chosen rule, exact eligible keys,
   exceptions by reason and per-partition counts outside the archive.
   Reconcile each month and the totals above before staging any change.

## Choose how to handle the exceptions

**Keep the current suffix rule by default.** For each instrument, lifecycle
and interval, find the latest failing open across all months. Keep that
row and all earlier physical rows. Only remove passing rows strictly after
it. If no row fails, all existing rows qualify. With unchanged inputs the
remaining physical rows yield zero additional suffix savings.

The cutoff report covers 1,788 series with passing rows held behind a
failure. It records 853 price discrepancies, 702 empty windows and 233
partial windows. The last window ends on 16 August 2026 at 15:00 UTC.
Local mirror `4b8e7ba33c4d42f1b789cd360c83391f` begins Bitget 5m coverage on
18 October 2026 at 23:00 UTC. It cannot supply those missing slots.
The 11 December status capture in
`data/pc-history/bitget-vm-collector-status-20261211T140024Z.json`
listed 9,310 distinct missing keys pending backfill and 360 with no
registered market lifecycle. Treat that as historical evidence. If a
newer verified mirror becomes available, check actual key membership and
listing identity. Stage only absent 5m keys, preserve all existing PC
values, and recompute every affected cutoff. A price disagreement with
complete coverage needs separate review.

**If individual exceptions are acceptable**, keep every failing row and
encode each passing run, including runs before a later failure. With the
existing OHLC-only test and unchanged inputs, this would give 17,170
physical plus 63,317,412 rebuilt HTF candles. This option needs no new
5m data. Never bridge an exception or an absent original HTF open.

## Publish only after implementing and testing Bitget support

1. The v2 validator in `get_futures_data/htf_trim_format.py` currently
   restricts incremental publications to two Bybit repairs.
   `ArchivePublisher.commit` also expects an incremental gap fill.
   Implement a distinct Bitget lineage and tests first. For a local-only
   pass require identical 5m files, coverage and revision. Any new 5m
   data requires a separate validated append path with an atomic coverage
   and revision update. Preserve the checks on older snapshots.
2. Work offline. Stop writers, acquire the writer and retirement locks,
   pin the active snapshot, and save a SQLite backup, pointer and plan
   outside the archive. Recheck hashes and IDs under the locks. Stage
   immutable Parquet generations for changed Bitget HTF partitions only.
   Keep prior ranges intact and append contiguous runs in the existing
   `[id, lifecycle, symbol, revision, close_offset_us, start_us, end_us]`
   format. Split at any metadata change, gap or partition boundary.
3. Verify retained rows exactly, including volume. Expand new ranges and
   compare both directions against omitted keys and metadata. Use
   `pc_futures_history.reconstructed_partition_sql` to verify every rebuilt
   window and the agreed price and volume rules. Require no overlap,
   no missing keys and `row_count + reconstructible_rows == coverage.verified_rows`
   in each partition. Verify all other exchanges are unchanged.
4. Publish the new snapshot through the transactional catalog and atomic
   pointer. Repeat the hash and receipt checks, compare logical reads
   with the pre-change dataset and confirm 63,334,582 Bitget HTF rows.
   A repeat plan should select zero keys. Keep all originals, pins and
   ZIPs. Use the [offline recovery procedure](PC_HISTORY.md#restoring-historical-files)
   if validation fails. Keep the v2 archive local.
