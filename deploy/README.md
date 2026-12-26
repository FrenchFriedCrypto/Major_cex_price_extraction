# Linux Python collector deployment and acceptance

The service is **not** enabled automatically. All persistent collector data,
code, configuration and the Python environment now live under this repository
checkout on both Windows and Linux. Only the systemd unit and OS journal are
host-managed. Deploy only after the complete
local migration has been independently verified and activated; keep the legacy
databases, old launcher and backups until Python acceptance is signed off.
Never run both legacy and new collectors against the same exchange budgets.

## 1. Finish the local migration gate

For the inventory of both PC futures stores, the current verification config, monthly consolidation and the coverage handoff to an existing standalone VM, follow [PC futures history](PC_HISTORY.md). The December 2 commands below describe the original stage. Current collector releases require the updated rate-budget settings in the PC procedure.

From the Windows `Major_cex_price_extraction` repository, the complete stage
created on 2026-12-02 is `data/migration-full-20261202`. All 43 databases
(592,079,131 rows) are staged. The independent verification was intentionally
stopped before completion at the operator's request. Resume the **full**
independent verification and then activate, in that order:

```powershell
python get_futures_data/collector_migration.py --source ../Strategies/data/futures --symbols Symbols/futures --config data/migration-full-runtime-20261202.toml --stage-directory data/migration-full-20261202 verify
# Proceed only if the command succeeds and the report status is verified.
python get_futures_data/collector_migration.py --source ../Strategies/data/futures --symbols Symbols/futures --config data/migration-full-runtime-20261202.toml --stage-directory data/migration-full-20261202 activate
python get_futures_data/collector_deploy.py --config data/migration-full-runtime-20261202.toml --data-directory data/migration-full-20261202 --verify-snapshot preflight
```

The migration verifies every source row and preserves invalid/noncanonical
records separately. `activate` requires all datasets, verified state and
unchanged source fingerprints; no bypass is provided. Activation does not start
the service or alter the original databases. The runtime TOML above is solely
for the Windows migration (6 GiB / four threads); the service uses the normal
config with an initially conservative archive memory limit.
The explicit `../Strategies/data/futures` source in these three commands is
intentional for this existing stage: its frozen inventory records that original
path and its fingerprints. New legacy collectors and new migration stages use
`data/legacy-prices/futures` inside the repository. Do not move or change the
original 43 databases before verifying and activating this existing stage.

## 2. Prepare a Linux host

Requirements: a systemd-based Linux VM, Python 3.11+ with venv/pip, network and
DNS access to the enabled exchanges, time synchronization, and sufficient RAM
and SSD storage for the archive, hot SQLite/WAL, temporary compaction and
retained generations. The staged referenced price Parquet files alone occupy
about 11.52 GiB, not including operational reserves, backups or transient files.
Start with at least the plan's storage headroom and measure actual usage.

Use the **existing non-root SSH account configured in the local, ignored `connect_vm.py`** for
both the collector service and Windows downloader. This is intentional: snapshot
requests/pins and atomic manifests (owner-only files) have the same owner. Do
not copy SSH secrets into code, config, the VM or logs. Keep the repository and
runtime data separate.

Clone or copy the repository source (not the local `data/`, `.env`,
`connect_vm.py`, downloaded files or caches) to the VM, owned by the SSH user.
Run from that repository on Linux:

```bash
sudo bash deploy/install-linux.sh "$(whoami)"
sudo systemctl cat futures-collector.service
```

The installer uses the existing source checkout, its `.venv`, config
`get_futures_data/collector.toml`, and a systemd unit referencing the absolute
checkout path. It refuses to overwrite an existing unit or change another
user's ownership. It runs `systemd-analyze verify` and reloads systemd
definitions, but does **not** start or enable the service. Inspect/edit
configuration before cutover; service writes are restricted to
`data/collector` and `.futures_rate_limits` in the checkout. An existing
installation using `/opt`, `/etc` and `/var/lib` is not automatically moved or
modified; stop and back it up before a separately controlled upgrade.
Default live collection is Bybit/MEXC/Bitget/Hyperliquid with native 5m and 4h;
Hyperliquid is enabled at the owner's request, with its existing conservative
weighted rate budget and documented history limit. Linux acceptance is still required.
The service sets `FUTURES_RATE_LIMIT_STATE_DIR` to a persistent, separate path.

**Measured archive RAM note for VM acceptance:** with the earlier Python
window-based merge, the real 8,647,550-row MEXC 5m October 2026 month safely
failed compaction at 1 GiB and at 2 GiB with two threads on Windows; 4 GiB
succeeded with approximately 2.7 GiB process peak working set. The current
writer avoids the redundant window sort, streams ordered Arrow batches, and
defaults to one DuckDB thread with insertion-order preservation disabled
(explicit canonical output ordering is retained). A synthetic 1,500,000-row
correction and rewrite passes at 128 MiB, where the earlier query failed.
The default archive cap remains 1 GiB; the largest real month still needs
remeasurement on the VM. Check total/available RAM and disk headroom before
raising `archive_memory_mib`; the DuckDB limit is not a process RSS limit.
See [real production parity and release results](../rust/futures-collector/PRODUCTION_PARITY_RESULTS.md).

## 3. Transfer the activated baseline, then verify on Linux

Before copying, ensure the local migration process has exited, verification and
activation succeeded, and no process is writing the stage. Transfer to a new
incoming directory as the SSH user, **not** the final live path. For example,
in PowerShell from the repository (substitute the existing SSH destination):

```powershell
$Stage = (Resolve-Path data/migration-full-20261202).Path
$Vm = '<existing-ssh-user>@<existing-vm-host>'
$RemoteRepo = '/home/<existing-ssh-user>/AData/Major_cex_price_extraction'  # actual absolute checkout path
ssh $Vm "umask 077; mkdir '$RemoteRepo/data/incoming-20261202'"
scp -r "$Stage/futures" "$Stage/legacy" "$Stage/metadata" "${Vm}:$RemoteRepo/data/incoming-20261202/"
```

`staging/` is intentionally excluded (it may contain abandoned scratch files).
For a more resumable transfer use your existing SSH/rsync setup against the
same three directories. Keep the local original and the activated baseline as
backups. On the VM as that SSH user:

```bash
# From the Major_cex_price_extraction checkout on the VM:
REPO=$(pwd -P)
PY="$REPO/.venv/bin/python"
APP="$REPO/get_futures_data"
CFG="$APP/collector.toml"
STATE="$REPO/data"
export FUTURES_RATE_LIMIT_STATE_DIR="$REPO/.futures_rate_limits"
"$PY" "$APP/collector_deploy.py" --config "$CFG" --data-directory "$STATE/incoming-20261202" --verify-snapshot preflight
# Only after successful preflight, and only if the final directory is absent:
test ! -e "$STATE/collector" && test ! -L "$STATE/collector" && mv -- "$STATE/incoming-20261202" "$STATE/collector"
"$PY" "$APP/collector_deploy.py" --config "$CFG" preflight
```

The transferred snapshot must match the committed catalog, immutable manifest
and every referenced file SHA-256. `preflight` refuses an empty or unactivated
archive; normal boot permits the service to recover a catalog-committed
publication whose pointer write was interrupted. Never copy a changing SQLite
database or substitute an unverified snapshot. If the destination already
exists, stop and audit its identity; do not overwrite it.

## 4. Controlled cutover and live smoke test

Check the actual VM SSH connection (`python download_price_history.py --dry-run`
from the Windows repository), access to each enabled exchange, and local time/NTP. Keep
the previous job available, but stop its actual running schedule/launcher
before starting the new collector so it cannot double API load. Starting the
service **is** the live cutover; do not start before preflight succeeds.

```bash
sudo systemctl start futures-collector.service
sudo systemctl status futures-collector.service
sudo journalctl -u futures-collector.service -f
```

### Alternative: run in a detached tmux session

For manual operation instead of systemd, install tmux (`sudo apt install tmux`)
and run as the same non-root SSH user from the VM checkout, after the same
migration/deployment preflight and cutover checks above:

```bash
python3 deploy/run_tmux.py start
python3 deploy/run_tmux.py status
python3 deploy/run_tmux.py attach
# Detach without stopping: Ctrl+B, then D.
python3 deploy/run_tmux.py logs   # recent pane history, not a persistent log
python3 deploy/run_tmux.py stop   # signals the collector and waits for exit
```

The single `futures-collector` session runs `futures_collector.py run-collector`
using the checkout's config and persistent rate-limit state. It uses the same
Python interpreter that runs the launcher, without automatically selecting
`.venv`. To use Ubuntu's system interpreter explicitly, run
`/usr/bin/python3 deploy/run_tmux.py start` and set `PY=/usr/bin/python3`
for the subsequent smoke tests. That interpreter must have Python 3.11+ and
the dependencies in `get_futures_data/requirements-collector.txt` installed,
and must pass the same preflight before launch. On an externally managed Ubuntu
Python installation, prefer OS-managed packages when compatible. If using pip
without a virtual environment, the SSH user may explicitly install into their
own user site (`/usr/bin/python3 -m pip install --user --break-system-packages -r get_futures_data/requirements-collector.txt`).
This can shadow distribution-managed package versions for that user; do not
use sudo with this pip command. The collector already
handles all configured exchanges, candle intervals, discovery, repairs and
archive maintenance; no per-exchange or separate maintenance process is needed.
The runner refuses to launch while the systemd service or default legacy tmux
sessions are active. Stop any other manually launched legacy collectors before
cutover as well. Do not run the old `01_00_run_kline_tmux.sh` alongside it.
Repeated starts do not create another session. tmux survives SSH logout, but
does not automatically restart the collector after a crash or VM reboot; use
systemd for unattended production supervision. The status command reports the
pane, not collector health; use `collector-status` and `sample` below for that.
`stop` sends SIGTERM to the collector process and waits up to 15 minutes for
outstanding collection and archive work. Use `stop --timeout 60` for a shorter
wait; expiry reports an unfinished shutdown, never kills a running collector.
If tmux retains an exited collector pane, the runner removes only that dead
pane. Other sessions and any unrelated panes are left untouched.

If intentionally starting collection from scratch rather than transferring the
historical migration, use the explicit standalone mode:

```bash
/usr/bin/python3 deploy/run_tmux.py start --standalone
```

Use the same flag for subsequent restarts of a standalone collector. This mode
accepts an absent/empty configured data root or an existing standalone catalog;
it does not overwrite orphaned files or allow an incomplete migration. It will
backfill according to `collector.toml`, not import the existing historical
baseline. Do not initialize the intended migration destination if you still
plan to transfer the baseline there. The normal migration preflight and systemd
startup remain unchanged; `sample` still expects an activated migration for
production acceptance.

From a separate shell as the SSH user (set `PY`, `APP`, `CFG`, `STATE` and the
rate-limit environment as above):

```bash
"$PY" "$APP/futures_collector.py" --config "$CFG" collector-status
"$PY" "$APP/collector_deploy.py" --config "$CFG" sample
"$PY" "$APP/futures_collector.py" --config "$CFG" --request-timeout 600 request-snapshot
```

The first startup may take time to verify the baseline and recover the archive;
allow time before interpreting startup lag. Confirm each enabled exchange has
accepted discovery, actual native 5m and 4h candles, and successful requests;
review request/cooldown counters, persistent gaps and latest candle lag. Do not
compensate for failed connectivity by increasing the rate limits. For Bitget,
the Python collector defaults to four requests per second shared by three workers
(up to two background jobs, retaining a slot for live collection),
with evenly spaced request starts shared by workers/processes and a shared
30/60/120-second cooldown on consecutive HTTP 429 responses
(longer `Retry-After` values are honored). If throttling persists, check for
other consumers on the same public IP and lower the Bitget budget further.
For historical candle gaps, a successful but empty response older than 24
hours normally uses an exponential retry ceiling of one day
(`historical_empty_retry_max_seconds`). On Bybit and MEXC, a leading gap
can move to weekly retries when its end is at least seven days old, the
listing date is known and verified candles follow the gap. This requires
at least 12 total attempts, an empty result and a prior empty indication.
Network failures, internal repairs and partial responses do not trigger
this extension. Set `stale_backfill_retry_seconds = 0` to disable it for
future retries. Custom configurations default to zero. Previously stored
deadlines survive a restart.

A valid partial historical response splits the
pending range at the actual returned/missing boundaries: observed contiguous
subwindows are re-requested promptly, and missing subwindows back off as
empty responses. No partial data is committed, no gap is declared verified or
permanently unreachable based on an empty response, and retry metadata is
persisted in the catalog. Existing progress is preserved on restart.

In the Python service, repeated MEXC 5m live failures ending in empty
responses can request a fresh full market snapshot, at most once per hour
outside normal discovery/confirmation retries. A market missing from a
valid snapshot remains suspect until another independently fetched valid
snapshot confirms its absence; confirmation is scheduled after the configured
discovery retry delay (rather than waiting for the next daily refresh).
Adjacent due empty repair ranges can share a bounded API request without
combining their durable retry histories or crossing verified/deferred ranges.
The first empty warning per exchange/interval/job kind is logged immediately;
additional empty jobs are counted in a minute summary. All job outcomes
continue to be recorded in SQLite.

Within each interval, new live requests have priority over retries for the
same close. On Hyperliquid 5m, the first missing close gets a quick retry.
If a single-candle request returns empty after a partial or empty result,
the next live check waits until the next settled close, within the retry
ceiling. The missing slot remains pending. A repair that again finds a
single slot empty waits a day by default, provided the slot has at least
two days left in the rolling history window. Ordinary retry rules apply
near expiry.

Live work retains priority. When all three background queues have work,
each exchange gives 12 of 16 selections to repairs, three to revisions
and one to backfills or boundary probes. Empty queues yield immediately.
In `collector-status`, `actionable_backfill` and `actionable_repair` count
pending ranges and candles after excluding PC coverage, suspended history
and candles below an active availability floor. `actionable_retry_wait`
is the subset of both queues waiting for a retry deadline. These counts
include outstanding live gaps. `revision_checks_overdue` counts eligible
series with verified candles whose revision deadline has passed.

MEXC lifecycle identity still uses contract creation time. A reported
opening time within 24 hours of creation and not in the future is recorded
separately as an opening hint. Scheduling and archive expectations use the
hint only where verified earlier candles do not contradict it; a relisting
or a distant opening time is not assumed to be an initial listing. No
verified coverage is removed. Opening hints use an additive SQLite table
created automatically by the Python writer; older catalogs remain readable.
The experimental Rust writer does not yet implement these Python-specific
discovery, opening-hint and scheduling enhancements.

The Python collector also calibrates MEXC 5m historical availability using
BTC/ETH public candle requests. Approximately once per day it probes a
bounded window starting 365 days ago, requiring the same strictly valid
contiguous suffix on both controls and an empty older sample from both.
If the observation expires, controls disagree, data is malformed, or
older data is returned, collection fails open (no historical deferral).
An inconclusive probe is retried after one hour. This is empirical evidence,
not a documented permanent retention limit: only scheduling of pending 5m
repair/backfill ranges is deferred; 4h, live jobs, archived coverage,
listing timestamps, and persisted retry deadlines remain unchanged. The
read-only `collector-status` reports `history_availability` and
`availability_deferred` for each interval. The additive history-availability
table is created automatically on writer startup.

### Bitget 5m and 4h historical backfills

The Python collector enables `[historical_boundary]` in the shipped
`get_futures_data/collector.toml`. A custom configuration without this
section keeps the previous behavior. The writer adds an evidence table
automatically on startup. Existing retry counts cannot establish how long
Bitget has returned empty responses, so each newly enabled interval starts
with fresh observations. Adding 4h preserves existing 5m evidence.

For an active market with verified candles and no listing date, the collector
tracks consecutive successful empty requests at the newest end of the leading
backfill gap. The default threshold is three such responses spanning at least
24 hours. On 5m it then checks 200-candle windows ending 1, 7 and 30 days
before that boundary. On 4h the original request can already span 200 candles
(33 days and 8 hours). The probes each cover one day, ending 1, 7 and 30 days
before the start of that full batch. This requires a leading gap of at least
386 four-hour candles with the shipped configuration. Shorter gaps stay on
the normal retry schedule. Both intervals use existing workers and budgets.
All three windows must fit the eligible range. The existing queue still skips
registered PC ranges. The probes require no PC connection or archive lookup.

Three empty probes suspend earlier backfills for that market for 30 days.
The same probes then run again. A valid candle in any probe reopens the
range and schedules a fresh request for the observed data through normal
validation. A failed or malformed probe retries the same window after
`retry_max_seconds` without confirming or renewing the suspension.
These samples cannot prove a listing date. All gap records, listing dates
and verified coverage remain intact. Live requests, repairs, revisions
and other intervals continue normally.

In `collector-status`, look under `exchanges.bitget.intervals` for 5m and 4h.
`historical_boundary` shows observations, probes, suspensions and the next
probe time in epoch milliseconds. `actionable_backfill` excludes suspended
and PC-backed ranges. The archive still reports actual missing coverage.
To return to ordinary scheduling, set `enabled = false` in this section
and restart the collector. Original retry deadlines still apply.

### Historical repairs and rate limits

For historical responses containing invalid OHLC relationships, strictly
validated timestamps and unambiguous rows can identify contiguous valid
subwindows for independent re-fetch; corrupt and missing subranges remain
pending and back off conservatively. Conflicting duplicates, off-grid rows
or unrelated malformed fields cannot provide isolation hints. Neither the
rejected batch nor repaired synthetic prices are ever committed. For Bybit
5m leading gaps within two hours of a known launch and adjacent to verified
history, repeated confirmed historical empties use the one-day retry
ceiling until the weekly retry criteria above apply.
The gaps remain pending and a later full successful response can fill them.

Bybit still uses its configured four requests/s service budget. Body
retCode 10006 and HTTP 429 responses escalate the shared persisted cooldown
from 1 to 2/4/8/16/32/60 seconds across symbols/workers, with the streak
decaying after two throttle-free minutes. Longer Retry-After or provider
reset timestamps are honored. Existing HTTP 403/IP cooldown protections
remain in place. These additional scheduling and cooldown changes apply to
the Python production service; the experimental Rust writer is not changed.
Stop the collector gracefully before applying config changes. On Windows:

```powershell
python download_price_history.py --dry-run
python download_price_history.py
python download_price_history.py
```

The downloader auto-discovers the repository's `data/collector`; use
`--remote-dir /absolute/VM/checkout/data/collector` if multiple archives exist.
The Windows mirror defaults to `data/data_vm` inside the local checkout.
Check the first committed transfer and the second incremental transfer, including
fresh snapshot status, manifest hashes and no duplicate/obsolete active files.

## 5. Multi-day acceptance and failure drills

`collector_deploy.py sample` returns JSON and a nonzero exit code on health
alarms. `soak` collects timestamped JSONL evidence (including the snapshot ID,
partial-partition count and live/repair/storage statistics) and reports the sample
and alarm counts; it does not change collector state or API activity. Choose a
new evidence file; it refuses to overwrite earlier evidence. Start **after**
the startup catch-up and allow the full interval (for example 72 hours):

```bash
"$PY" "$APP/collector_deploy.py" --config "$CFG" --duration-hours 72 --sample-seconds 60 --output "$STATE/acceptance-soak.jsonl" soak
```

Thresholds (adjust explicitly and document the reason): discovery and snapshot
maximum age 26 hours, largest latest-candle lag 900s for 5m and 1800s for 4h,
fresh collector heartbeat, no discovery/runtime/audit errors, and the configured
minimum free disk. Historical backfill is not counted as latest-candle lag;
unexplained gaps still must be tracked and repaired. Alarm samples during
intentional fault drills are expected; save those separately from a clean soak.

Before accepting Python, record evidence for each item:

| Drill | Required result |
| --- | --- |
| SIGTERM (`sudo systemctl stop`) | Network requests stop, committed data stays consistent, clean stop; restart catches up. |
| Unplanned exit (on an isolated test root/VM) | Automatic restart recovers catalog/pointer and durable coverage; no visible partial files. |
| VM reboot (scheduled) | After a successful smoke test, explicitly enable the unit for this drill; service starts exactly once after networking and catches missed 08:00 discovery and candle targets. |
| Simulated network failure/one failed exchange (isolated) | Other exchanges proceed; failed ranges remain pending and retry; no checkpoints advanced on failure. |
| Simulated closed UTC month on fixture data | Previous-month compaction is idempotent, partial coverage explicit, late repairs replace generation; use `tests/test_collector_archive.py` and `tests/test_collector_schedule.py` without altering production clocks. |
| Archive/disk | Verify snapshot, observe disk headroom, compare current vs. previous verified revisions; retain superseded files and original databases. |
| Windows downloader | Initial, incremental, on-demand snapshot, restart/disconnect and pinned compaction-aware download. |
| Multi-day soak | Real 5m/4h coverage, daily discovery/publication, acceptable lag, bounded CPU/RSS/disk; all unexpected alarms investigated. |

Do not deliberately kill the production VM or simulate disk-full against the
only copy of data. Planned fault drills need isolated fixtures or an explicit
maintenance window and a backup. For final acceptance, rerun the full offline
test suite and verify the committed snapshot; save logs, soak evidence, and
measured latency/storage. Enable boot startup explicitly after the smoke test
and before the planned reboot drill; leave it enabled only if acceptance passes:

```bash
sudo systemctl enable futures-collector.service
sudo systemctl is-enabled futures-collector.service
```

## Operating and rollback commands

### Send collector status from the VM to Windows

The VM can send a fresh JSON report to the `Downloads` folder in your Windows
account. The PC must be reachable from the VM (for example over your private
network or VPN), with OpenSSH Server running and an existing, writable
`Downloads` folder in that account's SFTP home.
[Windows OpenSSH Server setup](https://learn.microsoft.com/en-us/windows-server/administration/openssh/openssh_install_firstuse)

From the VM, replace `User@my-pc` with your Windows account and PC address, or
use a host alias from the VM user's `~/.ssh/config`. To check the connection,
run `sftp User@my-pc`, verify the PC's host key fingerprint on first use, then
enter `bye`. OpenSSH handles the key or prompts for the Windows account password
in your VM terminal.

Run from the collector checkout on the VM with the collector's Python interpreter:

```bash
python3 deploy/send_collector_status.py User@my-pc
```

For the systemd installation, use `.venv/bin/python` in place of `python3`.
If your collector uses a custom config or data root, pass its `--config` or
`--data-directory` to the script. Each successful run prints the path of a
new `collector-status-*.json` file on the PC. An interrupted upload can leave
a `.part` file. Rerunning generates a fresh report.

### Service management

`sudo systemctl stop|start|restart|status futures-collector.service`,
`sudo journalctl -u futures-collector.service --since '24 hours ago'`, and
`collector-status` are the normal operating tools. CLI mutations such as
`compact-once` require the single writer to be stopped; use `request-snapshot`
while the service runs. Keep the service stopped during backup/restore unless
using a verified committed immutable snapshot with its correct catalog backup.

If cutover fails, stop/disable the new service and restore the old launcher
against its unchanged legacy databases. Do not delete the new stage, baseline,
or any prior data. For code upgrades, stop the service, back up the installed
code/config and state catalog consistently, prepare a new code/venv installation
with matching dependencies, verify it on an isolated copy, then perform an
explicit controlled replacement/restart. Do not rerun the installer over an
existing tree. The operator has approved isolated Rust development in parallel
with manual Python acceptance. Rust cannot yet write the Python archive or
replace this service; production switching remains blocked until both the
Python acceptance gate and Rust parity/acceptance pass.
