# Dashboard handbook

Hades serves a local FastAPI application with server-rendered Jinja pages, local HTMX, and small page controllers. Portfolio owns the simulation ledger. Research owns study review. Publication connects a reviewed parameter set to capabilities explicitly implemented for its app.

## Setup and launch

Run from the Hades directory in PowerShell. Create the environment only when absent.

```powershell
python -m venv --without-pip dashboard/.venv
python -m pip --python dashboard/.venv/Scripts/python.exe install -r dashboard/requirements-lock.txt
$py = '.\dashboard\.venv\Scripts\python.exe'
& $py dashboard/launch.py start --mode demo
```

Open `http://127.0.0.1:8765`. When finished, run `& $py dashboard/launch.py stop --mode demo`. Use `--mode real` for the actual workspace, or `serve` in place of `start` for foreground diagnostics. Closing a browser tab leaves the service running. For an isolated instance select a fresh `--runtime-root` and unused `--port`, and pass the same root/mode when stopping it. The launcher enforces loopback binding and single ownership. Settings, credentials for local controls, runtime paths and worker ownership belong to the selected mode.

## Routes and ownership

| Area | Entry | Implementation |
| --- | --- | --- |
| Portfolio | `/` → `/portfolio`; Overview, Positions, Activity, Settings | [Routes](../dashboard/engine/simulation_routes.py), [read models](../dashboard/engine/simulation_reads.py), [scheduler](../dashboard/engine/simulation.py), [ledger](../dashboard/engine/portfolio.py) |
| Research | `/research` → SpikeScope Overview; independent app routers | [Navigation](../dashboard/engine/navigation.py), [SpikeScope router](../dashboard/engine/research_routes.py), and the other app-specific routers |
| Signals | `/signals` and `/live/summary`; app details at `/live/{app}` | [Signals routes](../dashboard/engine/signals_routes.py), [stored indicator summary](../dashboard/engine/live_summary.py), [job routes](../dashboard/engine/live_job_routes.py) |
| Legacy / Testing | `/legacy`; manual Track, action history, configuration, and operational pages | [Tracker routes](../dashboard/engine/tracker_routes.py), [legacy routes](../dashboard/engine/legacy_routes.py) |

### Shared interface

Full pages extend [the shell](../dashboard/ui/templates/_shell.html). It owns the head, brand, workspace links, keyboard skip link, current location, theme control, and responsive navigation. Each research app supplies its active page, data attributes, scoped assets and content. Section endpoints return just their fragment. Child pages keep Results selected. Review persistence and exact IDs stay app- and mode-scoped.

The pre-paint theme loader respects the saved light/dark preference or system default. Use semantic colors from [app.css](../dashboard/ui/static/app.css), shared layout in [desk.css](../dashboard/ui/static/desk.css), and chart theme events for canvas updates. Load strategy-specific chart code only on the pages that need it. At phone widths the Menu button controls the local destinations. Workspace links remain visible; Escape returns focus to Menu.

Portfolio renders the principal saved read and the health/updater read independently. Signals pages share visibility-aware polling, cancellation, error handling, localized freshness, and focus restoration. Research dataset refresh is manual. GETs do not start producers. Keep filters, keyboard focus, expanded evidence and dirty settings intact when refreshing.

For Spike TWAP, Volatility Threshold (Long and Directional), High Volatility
Short and Price Spike Short, open Strategy Results and select **Review**, or
enter multiple exact IDs on Notes / Shortlist. Preview the frozen market
membership, then publish explicitly. The archived artifact and immutable
manifest remain available from saved versions. Signals evaluates the active
version on request; Portfolio automatically captures only eligible completed
day occurrences after its original start and publication boundaries. The
Intraday Dip + Spike app also has a Signals view. No signal refresh submits
orders or changes a paper position. See the [study reference](STUDY_REFERENCE.md#registered-producers)
for source roots, direction, and scheduling rules.

## Simulation and persistence

For exact financial and valuation rules see [Portfolio accounting](PORTFOLIO_ACCOUNTING.md); for worker, source, lifecycle, interface and recovery obligations see [Portfolio runtime](PORTFOLIO_RUNTIME.md). Historical acceptance receipts are in [Portfolio verification](PORTFOLIO_VERIFICATION.md).

Start in Portfolio to fix the portfolio identity and first eligible UTC date. Research publications supply the eligible parameters. You can start with an empty publication set and publish later. Each candidate asset lot has 100 USDT planned across all its buy slices. Fees are funded separately. Pause capture holds new lots while previously scheduled work continues. Resume catches up eligible days. Stop waits for owned work to quiesce. A later Start keeps saved identity and history.

SQLite under `data/runtime/<mode>/` is authoritative for operational and financial state. Schema migrations run under mode ownership. Source bindings, original reference days, plans, fills and fee evidence survive restart. An unavailable original price leaves its lot unresolved. Settings displays the saved source bindings and lets you edit the calculation timeout (1–900 seconds). Configure supported candle-root overrides at launch. Activity shows processing and reference dates. Overview’s Work and source health section shows waiting and retrying work.

### Portfolio API

Page reads return a mode-scoped snapshot, state revision, read token, assessment time and bounded data. Positions filter a UTC signal cohort and report current lifetime economics. Activity filters the actual processing day or original strategy day. A stale `expected_read_token` returns 409. Preserve filters and restart at page one. Commands use CSRF, expected revisions and replayable request keys. Read-only exports retain the same scope, units, limits and truncation metadata. [Routes and export contracts](../dashboard/engine/simulation_routes.py)

### Completed simulation trade history

The dashboard maintains a separate analytical DuckDB file at
`<runtime>/<mode>/simulation_trade_history.duckdb` (normally
`data/runtime/real/simulation_trade_history.duckdb` in real mode).
The operational SQLite ledger remains authoritative; this is a derived,
read-only-for-analysts projection.

The database contains `spikescope_trades`,
`low_volatility_trades`, `dip_trades`, `intraday_spike_trades`,
`intraday_dip_spike_combined_trades`, `crash_twap_trades`, both Combined TWAP
tables, `spike_twap_trades`, `vol_threshold_trades`,
`vol_threshold_directional_trades`, `high_volatility_short_trades`, and
`spike_price_short_trades`, plus the
`all_completed_trades` view, which unions the tables by column name. Every row
is one independently captured and fully exited position, identified by its
unique SQLite lot ID (`trade_id`). Open, pending, and exited-without-exposure
positions are excluded. Each table includes every strategy's actual parameter
values in typed columns (the five standalone apps retain their typed settings
as JSON), the methodology, captured signal and fill reference
dates, quantity-weighted effective entry price, final exit price, buy and sell
notional, fees and realized P&L. The combined view supplies `app_id` from
the source table name; it is not stored in the individual tables.
Crash TWAP includes the frozen symbol universe and exclusions as lists and
all filled entry slices; original plan and complete fill JSON are also
retained for auditing. UTC reference dates do not invent execution times;
`completed_at` is when the simulated exit was accepted. Side-aware tables
include `position_side`, `filled_entry_notional_usdt` and `exit_notional_usdt`;
these are entry/exit exposure amounts whether the original leg is a buy or a sell.

Posted monetary columns are DECIMAL(38,18); prices, quantities and returns
calculated by SQL are analytical numeric values. Duplicate `*_exact` columns
are not stored; full precision is preserved in the original SQLite ledger and
the retained fill JSON. Monetary values outside DECIMAL capacity have a NULL
numeric column and can be reconstructed from that evidence. Gross return is
gross realized P&L divided by executed buy notional; net return is net realized
P&L divided by executed buy notional plus entry fees, both expressed as
percentages. Neither return is stored. Unspent/sealed buy allocation is not
treated as an executed trade.

For example:

```sql
SELECT app_id, COUNT(*) AS trades, SUM(net_realized_pnl_usdt) AS net_pnl_usdt,
       AVG(100.0 * net_realized_pnl_usdt /
           NULLIF(filled_buy_notional_usdt + entry_fees_usdt, 0)) AS mean_net_return_pct
FROM all_completed_trades
GROUP BY app_id
ORDER BY net_pnl_usdt DESC;
```

The file is created and reconciled at dashboard startup. Analytical schemas
1 through 4 are upgraded transactionally from the authoritative ledger to schema 5.
Each committed exit
that closes a lot triggers synchronization after the SQLite transaction;
replayed results do not create duplicate rows. The coordinator retries any
failed analytical write, without affecting the simulator's committed trades,
and startup reconstructs records after an interruption or SQLite restore. The
Overview's Work and source health section reports synchronization status.
DuckDB connections are opened only for synchronization and then closed; an
external reader holding a conflicting file lock may defer writes until it
disconnects. The file can be regenerated from the SQLite backup, so it is not
included in that backup. Do not edit or add application-owned rows directly.

### Daily market data updater (C8-EXT01)

The real launcher enables the service-owned updater by default. It runs immediately
on every new service startup and at **08:10 Asia/Kuala_Lumpur (00:10 UTC)** daily,
regardless of the OS timezone or whether a browser is open. It uses the existing calculation coordinator's
single slot, so an in-flight calculation finishes before the update starts;
dashboard reads and controls remain available. Portfolio Stop/Pause do not
disable acquisition. Stopping Hades interrupts its owned downloader.

- Required sources come from the registered strategy bindings: Futures daily and
  5-minute, Spot daily. Shared physical roots are deduplicated; custom source
  roots use the corresponding databases and dataset locks. Crash TWAP still
  receives the market-wide active symbol universe. Registry, exception and
  first-candle metadata retain their existing market-specific locations.
- Every new service startup triggers one update, even if today's scheduled update
  already ran. If a daily slot is due, the startup attempt satisfies the latest
  eligible slot instead of launching a duplicate download. A startup before 08:10
  still leaves today's daily slot due at 08:10. The mode SQLite database records
  each attempt before spawning; daily slots are claimed only once. A failed or
  interrupted update is not continuously retried, but restarting the service
  triggers a new attempt. Reissuing `start` while the service is still running
  does not launch a new instance or trigger another update.
- The updater requires a final per-symbol completion report after checkpointing.
  A partially successful run or unresolved Spot source anomaly is not a
  complete success. Existing writer locks and DuckDB validation remain active;
  a brief foreign-reader conflict is retried for up to 30 seconds. A persistent
  lock or invalid source is reported as failure, not a freshness claim.
  Each downloader has a 23-hour runtime and 32 MB captured-diagnostics bound;
  exceeded limits interrupt the owned child and report an incomplete update.
- The Market data updater panel on Portfolio Overview and Settings
  shows the current market, each target's status and reported symbol/timeframe counts,
  next due time, last attempt, last full success and any error. It refreshes
  automatically and identifies stale status if a read fails. With automatic updates,
  the simulator evaluates eligible strategy days, scheduled fills/exits and
  valuations against the latest finished acquisition. Missing source data waits
  for the next finished acquisition; marks are refreshed on acquisition or a
  changed position basis, not every five minutes. The coordinator continues
  processing admitted work, control changes and calculation-failure backoff.
  A successful acquisition is not proof of candle coverage, and partial/failed
  runs may have committed some valid candles, so every source is still validated.
- Demo never runs the updater. For a real service with externally managed
  candles, pass `--no-auto-update` to either `start` or `serve`; these modes
  retain periodic source discovery and retry because there is no owned update event. To use a
  headless VM supervisor, use foreground `serve --mode real` with the prepared
  Python environment and explicit roots as needed; no browser or interactive
  prompt is required. This does not install an OS service or startup task.

```powershell
# Background service with externally managed candles
& $py dashboard/launch.py start --mode real --port 8766 --no-auto-update

# Alternatively, start in the foreground with automatic updates enabled
& $py dashboard/launch.py serve --mode real
```

For manual scoped updates, from the repository root:

```powershell
python data_extract/00_futures_get_klines.py --intervals 1d 5m
python data_extract/00_spot_get_klines.py --intervals 1d
```

Optional `--data-root PATH` selects the physical candle root; `--all-symbols`
uses the active registry even if the script is configured for target mode.
Scoped commands never launch symbol refresh, gap validation or repair.
Running either script without arguments retains its configured standalone
timeframes, symbol mode and optional maintenance switches. Scoped exit codes
are 0 (successful), 2 (partial), 1 (failed); an invalid CLI also exits nonzero.

[start_dashboard.ps1](../dashboard/start_dashboard.ps1) and [stop_dashboard.ps1](../dashboard/stop_dashboard.ps1) also accept `-Mode demo|real` and, for start, `-Port`. Use the Python launcher if local PowerShell policy blocks these wrappers.

### Manual tracking

Tracker sizing is per scheduled buy of each instrument. Configure it at `/live/track/configuration`. Track previews a frozen indicator source and records independent manual plans and actual actions. Later publications or sizing edits do not change that evidence. Open `/live/track/history` for filtered actions and CSV export, or an individual record for full JSON. Tracker amounts and simulator lots have separate ownership.

### Backup and recovery

From Hades, run `dashboard/.venv/Scripts/python dashboard/launch.py backup --mode real`. The launcher delegates to the owning server or acquires ownership offline. It creates a consistent timestamped SQLite database including committed WAL records under the mode's backups directory. The backup excludes external research artifacts, source candles, immutable shortlist archives, live snapshots and launcher state. Keep independent copies when those are needed for recovery. There is no built-in full-runtime restore. The derived trade-history DuckDB rebuilds from the same-mode ledger.

### Troubleshooting

| Symptom | What to inspect |
| --- | --- |
| Research says unavailable or incompatible | The app's artifact path, accepted storage/methodology versions, completion status and read permissions in the [study reference](STUDY_REFERENCE.md). |
| A reviewed parameter never appears in Signals | Check the active immutable publication, app ID, source binding, completed UTC date, and latest evaluation job. |
| Portfolio totals show partial or unavailable | Inspect the original source, next required price and open mark coverage on the lot. Known cash flows remain available. |
| A background status read fails | The view keeps successful saved data. Reload the status and inspect the local service before issuing commands. |
| Port or runtime already owned | Start reports the existing URL for an owned instance. Stop using the same root and mode, or use another isolated runtime and loopback port. |

## Verification

Run from Hades with disposable inputs. Use a fresh directory each time; pytest may clear its own basetemp.

```powershell
$py = '.\dashboard\.venv\Scripts\python.exe'
New-Item -Force -ItemType Directory dashboard/.work | Out-Null
$tempRun = 'dashboard/.work/tests-' + [guid]::NewGuid().ToString('N')
& $py -B -m pytest -c dashboard/pytest.ini dashboard/tests --basetemp $tempRun
node dashboard/tests/test_portfolio_poll_critical.js
```

The two intraday integrations have a disposable browser flow:
`dashboard/.venv/Scripts/python dashboard/tests/verify_intraday_browser.py dashboard/.work/NEW`.
It checks research, keyboard comparison, review, publication, charts, empty and
unavailable states, and desktop/phone layouts without using the active runtime.

For a new study, first run the [offline artifact check](OUTPUT_CONTRACT.md#try-the-complete-offline-example) and verify its [registered routes](SCRIPT_INTEGRATION_STANDARD.md#2-connect-the-artifact-to-research).

For browser acceptance, run `dashboard/tests/serve_i10_fixture.py --root dashboard/.work/NEW --matrix` with the dashboard interpreter, then `node dashboard/tests/verify_i10_browser.js dashboard/.work/NEW PORT` using the printed port. The test owns its Chrome profile. For publication, start a fresh fixture server with `--shortlist` and run the browser with `--shortlist-only`. Use `--desk` with that fixture for desktop/phone timings and screenshots. When reusing a running server, create a separate empty output directory under `dashboard/.work` and pass it to the browser for each additional run. The browser requires an existing directory without its `owned-browser-profile` subdirectory. Use `--workspace` for cross-workspace navigation, keyboard focus, and the four tracker-enabled Signals pages. Stop the foreground fixture after the run. Compare Portfolio reads with `dashboard/tests/measure_i10_portfolio.py --root dashboard/.work/NEW --baskets 3`. Keep timing comparisons on the same fixture size and machine.

On the 200-lot, 50-basket Windows fixture, a Portfolio health read fell from 64 SQL SELECTs to 27. Warm median latency fell from 5.34 to 4.56 ms and the 95th percentile from 6.04 to 4.97 ms. The Positions read used 24 SELECTs, down from 25, with a warm median of 22.37 ms versus 21.73 ms before the change. These measurements use a local SQLite fixture. Use the same basket count when comparing future runs.

## Published historical performance

The historical-performance endpoints read saved research metrics for the active publication. Opening them leaves research and live jobs idle.

`GET /api/live/{app_id}/historical-performance/revision` returns `mode`,
`app_id`, `publication_version`, and a lightweight `source_revision`. The
revision is `<shortlist_version>:<metric_definition_version>` for the active
publication, or null when none is active. It does not monitor underlying file
replacement or modification times, read research rows, or hash the file.

`GET /api/live/{app_id}/historical-performance?expected_publication_version={sha256}`
returns one metric row for **every** active published parameter, in publication
order. `app_id` is a registered study ID, including `intraday-spike` and
`intraday-dip-spike-combined`. A missing or changed active publication returns HTTP 409.
The endpoint accepts no research path, SQL, filters, or page size.

Each row contains the exact `parameter` identity, `availability`,
`completed_count`, `median_return_pct`, `average_return_pct`,
`minimum_return_pct`, `return_mode`, and `error`. For a verified existing
parameter with no completed observations, the count is `0` and the three
returns are `null`. A missing parameter or source has a `null` count and an
unavailable state. Invalid closed returns or disagreement between stored and
recalculated metrics produce `integrity_error`; no partial statistic is shown.
Zero percent is a valid return.

The response also includes `publication_version`, `source_revision`, overall
`availability`, and `provenance`: published source hash, generation time,
artifact schema and methodology, selected archived/current source, recorded
source coverage and cutoff, statistical unit, return mode, and any source error.
Ordinary returns are gross percentages. Crash TWAP metrics describe closed
candidate trades using `strategy_return_pct` and retain each parameter's
`simple` or `log` return mode. They do not count fills or event baskets.

Crash TWAP reads only the saved archived DuckDB. For the other applications,
the archive is preferred; if absent, the published current path is accepted
after its metadata and file identity are checked. Archived bytes are not
verified by hashing on each read. A changed source or publication during a
request is rejected. Successful reads are cached by source file identity and exact
typed parameter set; failures are retried on the next request.

The SHA-based archive filename is assigned at publication. If saved DuckDB
bytes are changed later, downloads and metric reads may use those changed bytes
under the original filename. Archive storage must therefore be protected from
post-publication writes.

## Research review and audit follow-up

When changing SpikeScope publication or promotion, exercise output replacement, retained-history coverage, concurrent review edits, future timestamps and interruption between artifact and SQLite writes. For a new app, follow the [publication and Signals integration steps](SCRIPT_INTEGRATION_STANDARD.md#3-add-publication-and-signals-if-required).
