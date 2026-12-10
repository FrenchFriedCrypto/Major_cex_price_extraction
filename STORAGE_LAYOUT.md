# Repository-local storage layout

All default persistent output paths are now anchored to the
`Major_cex_price_extraction` checkout, not to the current working directory or
an adjacent `Strategies` directory. The paths are the same relative to the
checkout on Windows and Linux.

```text
Major_cex_price_extraction/
  connect_vm.py                         # private configured Windows SSH launcher, ignored
  connect_vm.example.py                 # safe template, version-controlled
  download_price_history.py             # Windows downloader source, version-controlled
  tests/test_download_price_history.py  # offline protocol tests
  get_futures_data/collector.toml        # Python configuration
  rust/futures-collector/config.toml     # Rust configuration
  .venv/                                # Linux/Windows Python environment, ignored
  .futures_rate_limits/                 # shared Python rate-budget state, ignored
  Symbols/futures/                      # current/delisted futures symbol files, ignored
  Symbols/spot/                         # spot symbol files, ignored
  logs/                                 # legacy launcher logs, ignored
  data/                                 # everything below is ignored
    collector/                          # authoritative activated Python archive
      futures/                          # committed Parquet generations
      legacy/                           # preserved historical-only records/metadata
      metadata/                         # SQLite, manifests, pins and requests
      staging/                          # temporary publication work
    legacy-prices/futures/              # raw legacy futures DuckDB/CSV outputs
    legacy-prices/spot/                 # legacy spot CSV outputs
    deprecated-price-output/            # old standalone downloader outputs
    data_vm/                            # PC mirror downloaded from the Linux VM
    rust-replay/                        # isolated Rust test root, never Python archive
    migration-full-20261202/             # already-staged historical migration
    storage-benchmark-20261202/          # historical read-only benchmark results
    storage-benchmark/                  # new benchmark results/scratch
    rust-production-*/                  # isolated benchmark/verification evidence
    rust-readiness-*/                   # API fixtures, backups, restores and evidence
  rust/futures-collector/target/          # Rust build artifacts, ignored
```

The Python config resolves `../data/collector` relative to its own location;
the Rust config resolves `../../data/rust-replay` relative to its own location.
The CLI arguments `--data-directory`, `--local-dir`, `--stage-directory` and
other explicit operator-provided paths are still supported. The systemd service
is rendered against the Linux checkout rather than installing collector data
under `/var/lib`; only the operating system's unit and journal stay outside.
See [deploy/README.md](deploy/README.md) for deployment instructions.

## Existing files and the unactivated historical migration

For the current PC inventory, verification procedure, combined history reader and VM coverage registration, see [PC futures history and the VM collector](deploy/PC_HISTORY.md). The notes below record the state at the time of the original layout change.

The existing `connect_vm.py` (including its original credentials), downloader,
downloader tests, benchmark program and historical benchmark evidence have been
relocated into this repository. No credentials were copied into the safe
template. Only the template and downloader/tests are intended for Git.

The 43 original historical databases in `../Strategies/data/futures` remain at
their frozen source path, including their WALs. The full 592,079,131-row staged
migration inside `data/migration-full-20261202` records the exact source path
and filesystem fingerprints. Moving/copying/reopening the source before its
independent verification could invalidate that gate. These original databases
are **not a destination for new writes**; do not delete or relocate them before
the pending manual verification and activation. For the existing stage, use
the explicit original `--source ../Strategies/data/futures` commands in
[deploy/README.md](deploy/README.md). New stages default to repository-local
`data/legacy-prices/futures`. Do not accidentally resume legacy collectors on
a new empty raw data root unless that is intentional.

No archive activation, data deletion, VM transfer, service installation or
collector startup was performed by this layout change. If a pre-existing VM
deployment uses older `/var/lib`, `/opt` or `Strategies` paths, stop that
deployment and back it up before any migration; the installer refuses to
overwrite an existing service unit. The downloader still recognizes previous
remote layouts for backwards-compatible **read-only** inventory discovery.

## Commands

From this repository on Windows:

```powershell
python connect_vm.py
python download_price_history.py --dry-run
python download_price_history.py
```

On a fresh clone, copy `connect_vm.example.py` to `connect_vm.py` and fill in
the connection details locally; do not commit or transfer the configured file
to the VM. `--dry-run` only lists the available data. The default download
mirror is `data/data_vm`. The downloader refuses using the repository root,
live archive, original legacy source, migration, Rust or backup directories
as a mirror; use separate download directories for retained snapshots. If
multiple committed archives exist, specify the exact remote root:

```powershell
python download_price_history.py --remote-dir '~/AData/Major_cex_price_extraction/data/collector'
```

Adjust that path if the actual VM checkout is elsewhere. The repository's
whole `data/` directory is not a downloadable dataset because it may contain
multiple independent archives, backups and staging copies.

From the Linux checkout, after the historical acceptance gate:

```bash
sudo bash deploy/install-linux.sh "$(whoami)"
# Transfer and preflight the accepted archive at data/collector before start.
sudo systemctl start futures-collector.service
sudo journalctl -u futures-collector.service -f
```

For an isolated Rust offline check from the Linux checkout:

```bash
cd rust/futures-collector
cargo test --release --locked
cargo build --release --locked
./target/release/futures-collector --data-directory ../../data/rust-vm-test init-replay
```

Do not start a Rust live service alongside the Python or legacy collectors.

## Git hygiene

`.gitignore` excludes the private configured SSH script, credential/env/key
files, `data/`, `Symbols/`, logs, rate-limit state, virtual environments,
Python caches, Rust targets and accidental database/Parquet outputs. The
script sources, credential-free example, TOML templates, service definitions
and tests remain available for version control. Review `git status` before
committing: `.gitignore` is not a substitute for removing any secret that was
already committed elsewhere.
