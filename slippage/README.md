# Visible-book slippage collector

`slippage/collect_slippage.py` measures hypothetical market-order execution on
Binance **active USDT-margined perpetual futures**. It uses public market
data GETs and depth streams. It needs no exchange credentials and submits no orders.
Optional Discord alerts use a separate outbound webhook.
The implementation lives under `slippage/` and is independent of
the backtest pipeline and existing candle, research, and application databases.

These are instantaneous visible-book execution estimates. Actual fills can differ
because of cancellations, latency, hidden/RPI liquidity, subsequent market movement,
and exchange execution controls. A successful simulation does not guarantee that an
exchange would accept or fill a real order.

## Run

Use Python 3.10+ and run from the repository root. Calculation, storage and
the dashboard use the standard library. The collector also needs `aiohttp`.

```powershell
python -m pip install "aiohttp>=3.12,<4"

# Slippage only, both sides, one point per requested size every two minutes.
python slippage/collect_slippage.py --optimax --symbols BTCUSDT ETHUSDT --notionals 1000 5000 10000 --interval 120

# Continuous collection of active USDT markets in binance_symbols.csv.
python slippage/collect_slippage.py

# Override the default universe explicitly when needed.
python slippage/collect_slippage.py --symbols BTCUSDT ETHUSDT

# One REST observation for two sizes and both sides.
python slippage/collect_slippage.py --symbols BTCUSDT --mode rest --once --notionals 1000 10000

# Explicit base-asset quantities, sell side, optional separate 5 bps fee estimate.
python slippage/collect_slippage.py --symbols ETHUSDT --quantities 1 5 10 --side sell --taker-fee-bps 5

# Bounded run into a dedicated database with explicit operational settings.
python slippage/collect_slippage.py --symbols BTCUSDT --samples 30 --interval 2 --depth 500 --max-book-age 3 --timeout 10 --db data/slippage/trial.sqlite3

# User-supplied conversion, labelled configured_rate (not independently verified).
python slippage/collect_slippage.py --symbols BTCUSDT --quote-to-usd-rate 0.999 --once
```

`--notionals` and `--quantities` are mutually exclusive. Use space-separated
decimal values without thousands separators. By default, the collector measures
both sides every two minutes at notionals of 1000, 5000, 10000, 25000, 50000 and
100000. The default depth is 1000 levels per side and the book freshness
threshold is 3 seconds. The request timeout and WebSocket warmup each default
to 10 seconds.
`--once` waits for synchronization before sampling in WebSocket mode.
`--samples N` stops after N cycles. At most 1024 distinct
symbols and 64 distinct sizes are accepted. Duplicate symbols/sizes are collapsed.

With no symbol arguments, the collector reads `slippage/binance_symbols.csv`
at startup. It selects distinct symbols ending in `USDT` whose status is
`active` or `reactivated`. It accepts names that contain non-ASCII letters.
Restart to pick up changes to the CSV.

Use `--symbols BTCUSDT ETHUSDT` for an explicit list or
`--batches-db path/to/batches.db` to load symbols from `batch_top_symbols`.
Only active USDT perpetuals that pass Binance metadata validation get a
WebSocket subscription. In either file-based list, an entry that fails
validation receives `unavailable` rows with the source `exchange_info` and a
reason in detailed mode. Invalid explicitly supplied symbols fail at startup.
The collector balances active symbols across up to 16 combined WebSockets.
`--symbols-per-connection N` sets the target group size from 50 to 100, with
a default of 75. A universe of 776 symbols uses 11 sockets at the default.
Each socket has its own heartbeat. Each symbol has its own book, snapshot,
sequence checks and freshness checks.

WebSocket runs use up to three worker processes by default. Eleven sockets
split 4, 4 and 3. A worker applies its own depth updates and calculates
slippage in memory. The main process receives the scalar results, writes
the cycle to one SQLite database and handles all REST requests. The workers
share the same clock reference, snapshot queue, request budget and
connection pacing. Use `--workers 1` to run everything in the main
process or `--workers 2` to use two workers. A run with only one socket or
explicit REST mode runs in the main process.

Startup allows `--warmup` plus 1.1 seconds per additional connection for
pacing. Sampling then begins for ready symbols. A quiet symbol stays
`unavailable` with reason `waiting_for_depth` until its first depth update
arrives. Symbols waiting for their snapshots or still synchronizing are also
unavailable until their books are ready. Snapshot requests share the REST rate
limiter, so full synchronization can continue for several cycles at scale.
The default two-minute interval controls saving calculated
measurements. WebSocket book updates continue between samples.

The console reports startup progress every 15 seconds during longer warmups.
If PyCharm shows only an exit code, open `logs/collect_slippage.log` at the repository root
and look for the last `ERROR` entry. It includes the symbol and reason for a
failed feed. The collector keeps a 128 KiB log and one previous file. If it
cannot open the log, it prints a warning and continues with console output.

The collector and dashboard default to `data/slippage/measurements.sqlite3` inside this checkout.
An explicit `--db` is relative to the caller's working directory. Existing files
are accepted only if they have this collector's application ID, schema version,
table set, and column names. An empty file can be initialized. Do not share this
path with another application.

Ctrl+C and SIGTERM stop network collection, flush completed measurements, and
close resources. Exit code 0 means success, 1 indicates a fatal startup,
WebSocket or storage failure, 2 indicates an argument error or a bounded run
with unavailable observations, and 130 indicates an intentional interruption.
`invalid_size` and `insufficient_depth` are valid measurement outcomes.
Continuous runs log changes in status counts and a summary every 60
cycles. Logs never contain raw market-data messages.

## WebSocket shutdown and Discord alerts

In the default WebSocket mode, the collector rebuilds individual books after
coverage loss, buffer overflow or snapshot alignment gaps. If a combined
socket closes unexpectedly with a retryable code or without a close code,
the collector logs the code and reconnects that group after two seconds.
Connection errors such as socket resets get the same recovery after a
five-second delay. The log records the exception type and available numeric
socket error codes.
Only one reconnect is allowed per group within five minutes. Its books stay
unavailable until they synchronize with fresh snapshots. Other groups keep
collecting during the reconnect.

Missed heartbeats, TLS or protocol errors, broken live update sequences,
malformed data, and another disconnect within the reconnect window trigger shutdown.
A failed reconnect or lost worker also stops the run.
The collector cancels the other streams, attempts to flush completed
measurements, closes SQLite and exits with code 1. The final cycle may
contain only the completed symbols.
The collector never substitutes REST measurements for WebSocket samples.

All WebSocket symbols automatically refresh depth in the background when a
side falls to 25% of its initial level count or grows to 175% of the configured
depth. At the default depth, a full 1,000-level side triggers at 250 or 1,750
levels. Each refresh uses the existing socket and one snapshot through the
shared REST budget. Refreshes are queued at least two seconds apart globally
and 30 seconds apart per symbol. Healthy books require no periodic refresh.

The collector continues sampling the current synchronized book while the
snapshot is pending. It keeps up to 64 recent updates for replay, waits for
the stream to reach the snapshot, verifies continuity and checks all prices
and quantities within the two books' common coverage. A replacement must be
fresh and have the same final update ID. An expired, malformed, unaligned
or conflicting refresh is logged and discarded. The live book still has
to pass its normal checks on every sample.

If coverage runs out first, the collector discards that symbol's book, buffers
updates, fetches a fresh depth snapshot and verifies the update sequence before
publishing the replacement. On a combined WebSocket, the rebuild uses the
existing connection so the other symbols keep collecting. A dedicated
single-symbol socket reconnects for the rebuild. During a rebuild, the affected
market records `unavailable` with NULL slippage. Detailed rows carry the reason
`coverage_rebuilding`.

If the first usable WebSocket update starts beyond the required snapshot's
last update ID (`snapshot_alignment_gap`), the collector discards that attempt
and retries the rebuild for that symbol. This applies at
startup, during a rebuild and during scheduled renewal.

Rebuilds use the existing connection pacing and REST request budget. Each
market can start up to three rebuilds per minute. Further attempts wait
for the next available slot. The log records the trigger and successful
synchronization. A connection failure, failed snapshot request or gap in
an already synchronized stream (`sequence_gap`) stops the run.

REST supplies exchange metadata, the server clock and the initial and
background depth snapshots. Use `--mode rest` to request REST-only sampling explicitly.
Remove the obsolete `--fallback-interval` argument from existing commands.

To receive alerts, set `DISCORD_WEBHOOK_URL` before starting the collector.
This PowerShell example prompts for the private URL so it stays out of the
source code and command history.

```powershell
$env:DISCORD_WEBHOOK_URL = Read-Host "Discord webhook URL"
python slippage/collect_slippage.py --optimax --symbols BTCUSDT ETHUSDT
```

The variable is beside `OPTIMAX` in `collect_slippage.py`. An empty value
disables alerts. Keep the URL private. The collector sends a channel message
for fatal errors, including the symbol and reason for WebSocket failures.
On WebSockets, two consecutive missed samples trigger one warning. The
warning groups symbols by reason and lists one symbol per line. The collector
log keeps the full list when a Discord alert reaches the message length limit.
Pending snapshots only count toward Discord alerts after 10 minutes of
WebSocket startup. After that, two consecutive misses with
`snapshot_pending` can trigger an alert. Sampling continues during startup.
A successful observation resets that symbol's streak.
Sampling a quiet market from its last synchronized book is logged locally.
A successful refresh, a recovered rebuild or a single missed cycle produces
no Discord warning.
The collector also warns about unavailable configured markets, REST observations
and database lock retries. These warnings rearm after a cycle clears the issue.
Normal completion, Ctrl+C, SIGTERM, invalid sizes and insufficient depth
do not trigger alerts.

Delivery is best effort with a five-second timeout. A Discord failure logs
the HTTP status or error type locally and leaves the collector's exit code
unchanged. Messages contain no book data or order details and disable
automatic mentions. See the [Discord webhook API](https://docs.discord.com/developers/resources/webhook#execute-webhook).

## OPTIMAX

The collector defaults to compact storage with `OPTIMAX = True`. Pass
`--no-optimax` for detailed storage on a single run. The `--optimax` switch
explicitly selects compact storage. Restart to change modes.

Every sampled symbol, side and requested size gets one result per cycle, even
when the book has not changed. The same rule applies to both collection modes.
OPTIMAX keeps only the cycle identifier, UTC sample time, symbol,
side, sizing mode, canonical requested size, outcome and **slippage in basis
points**. Divide bps by 100 for percent. Sizes come from `--notionals` (USD) or
`--quantities` (base units). Fees are excluded from slippage in both modes.

| Outcome | `slippage_bps` |
| --- | --- |
| `ok` | Midpoint slippage for a complete simulated fill, saved to 4 decimal places |
| `insufficient_depth` | NULL because the visible book could only fill part of the size |
| `invalid_size` | NULL because the quantity rounded to zero or fell below a quantity or notional minimum |
| `unavailable` | NULL because there was no valid observation |

The book stays in memory for simulation. OPTIMAX never buffers for storage or
writes prices, book metadata, source, detailed failure reasons, fill quantities,
VWAP, partial estimates, fees, cost or conversion data. Previous detailed rows
remain intact when switching modes in a version 2 file. To keep a file exclusively
for OPTIMAX, pass a fresh `--db data/slippage/optimax.sqlite3` to the collector
and the same path to the dashboard.

Version 1 files remain readable and accept detailed writes in their original
layout. Use a fresh `--db` path for OPTIMAX or for the smaller detailed layout.
There is no automatic migration or deletion of existing data.

## Live HTML dashboard

Run this alongside the collector, from the repository root:

```powershell
python slippage/collect_slipapge_dash.py --open

# Read a different collector database or increase the recent observation window.
python slippage/collect_slipapge_dash.py --db data/slippage/trial.sqlite3 --max-rows 250000 --port 8767 --open
```

The dashboard is available at `http://127.0.0.1:8766` and refreshes every 15
seconds. Leave its server running while viewing it; Ctrl+C stops the dashboard.
It reads the collector database in SQLite read-only mode and can read committed
WAL data while collection continues. It never starts collection or contacts an
exchange. No additional dependencies or internet assets are required. The HTML,
CSS, and JavaScript are in `slippage/dashboard_assets/` and are served
by the Python command (opening the HTML file directly cannot query SQLite).
If the database has not been created yet, the page shows a recoverable error and
retries automatically.

Use **Symbol universe** to show all loaded observations, observations for any
symbol in `batches.db`, or observations for members of one dated batch. Batch
dates label the membership window. **Time window** filters observation timestamps.
Use `--batches-db` to select a different membership database.

Features include full-fill rate, mean/median/P95/worst slippage, notional-weighted
slippage, spread, depth impact, buy/sell time series, requested-size comparison,
sortable market statistics, collection outcomes and failure reasons. Filter by
market name, time window, side, collected size, and outcome. Selecting a market
drills into it. Export the filtered market summary to CSV, or use the paginated
observation explorer to inspect all original stored fields, including partial
estimates, fee metadata, and exact decimal strings.

Slippage charts, size comparisons and outcome counts include both modes. Weighted
slippage, dollar costs, spread, depth impact and detailed metadata use only
detailed records. Missing metrics appear as a dash. The dashboard shows how
many selected observations used OPTIMAX.

**Coverage:** by default the dashboard reads the latest **100,000 inserted
observations**, using SQLite's rowid order to avoid scanning the whole historical
database. This limit is applied **before** filters; the page shows the actual
loaded time range and explicitly flags excluded earlier history. Time-window
filters intersect that loaded window and are anchored to the refresh time, not
the newest observation. `--max-rows` accepts 1 to 1,000,000; larger limits use more
memory and CPU. The oldest included cycle may be partial. Markets and sizes
outside the loaded window are not included. This is a recent-data dashboard,
not an all-history report. Results are cached for 15 seconds; Refresh can reuse
the current cached snapshot. Observations older than two minutes are marked
as having no recent samples; this is a freshness indicator, not a collector
health diagnosis.

**Statistics:** every side/size simulation is one observation. Slippage, spread,
and depth-impact statistics use `status = 'ok'` only; unsuccessful observations
remain visible in counts, reasons, and record details. Partial execution metrics
are never substituted for full-order metrics. P95 uses linear interpolation.
Weighted slippage is `sum(slippage_bps * reference_notional_usd) /
sum(reference_notional_usd)` over complete observations with a positive
reference notional in USD. Using stored BPS preserves small effects even
when their dollar cost rounds to zero.
Nulls stay null. Mean cost USD excludes fees and is a hypothetical per-observation
cost, not realized expenditure. All-size means mix order sizes; select a specific
size to compare like-for-like markets. Analytics use approximate floating-point
values while record details retain the stored decimal text. Base quantities
refer to each market's own base asset and are not equivalent notionals across
markets. The page labels USD conversion methods from the collector's metadata.

## Book correctness and collection

Combined streams use `wss://fstream.binance.com/public/stream?streams=...`
with one `<symbol>@depth@100ms` subscription per symbol.
REST metadata and snapshots use `https://fapi.binance.com/fapi/v1/exchangeInfo`
and `/fapi/v1/depth`. Symbol metadata must identify a trading, USDT-quoted,
USDT-margined `PERPETUAL` or `TRADIFI_PERPETUAL` supporting market orders.
Metadata is validated at startup; restart the collector to refresh exchange
filters after a rule change.

Synchronization follows Binance's USD-M protocol: open the stream and buffer
events before the REST snapshot; discard events with `u < lastUpdateId`; align
the first retained event with `U <= lastUpdateId <= u`; thereafter require `pu`
to match the previously applied `u`. Quantities are absolute replacements; zero
deletes a level, including harmless deletions of absent levels. Duplicate/old
events do not refresh the book's receipt time. An initial alignment gap
triggers a rebuild for that symbol. A subsequent `pu` mismatch stops collection.
No unsynchronized delta is measured.

Each side retains the snapshot's known price boundary. Sparse updates outside
those boundaries cannot extend coverage. Deletions can reduce known liquidity,
producing `insufficient_depth`. The collector rebuilds a book when a side
empties (`coverage_exhausted`), prices move beyond the known window
(`coverage_movement_resync`), or a side grows past twice the configured
depth (`coverage_capacity_resync`). A crossed book or malformed data stops
the WebSocket run. At most the configured
depth per side is exposed to simulation. Each symbol's cycle captures one immutable
view used by all sizes and both sides. Symbols may be captured at different times
within a cycle; inspect their individual `sample_time_ms` values.

Buffered events are replayed in sequence before publishing the latest book.
The age limit applies when sampling that book, not to each intermediate event
while catching up. Each update validates changed levels and continuity; full
book validation happens once per immutable sampled view. Sampling yields to
the WebSocket readers between symbols so the symbol list cannot block
updates throughout an entire calculation cycle.

Each symbol has a 64-message receive queue, and each socket has a 1 MiB limit
per message. If a symbol on a combined socket falls behind, its book is
invalidated and rebuilt from a fresh snapshot. The reader continues routing
other symbols' updates while it rebuilds. On a dedicated socket, the reader
first waits for room for up to the smaller of `--max-book-age` and `--timeout`.
All sockets renew after 23 hours. Server pings receive automatic pongs.

REST-only mode fetches a new snapshot each cycle. Failed observations receive
an explicit unavailable status. Prior successes are never carried forward.

REST requests from all workers serialize through the main process's budget with rolling windows
and pacing at 90% of exchangeInfo's REQUEST_WEIGHT limits (initially 2160/minute).
Depth weights are 2 for 5/10/20/50 levels, 5 for 100, 10 for 500, and 20 for 1000.
Used-weight headers account for observed IP usage by other clients; at the
conservative threshold the collector pauses requests for a full window. HTTP
errors and transport failures establish a shared cooldown, including the **entire**
Retry-After duration for 429/418. Snapshot requests keep their place in the
queue during cooldowns and resume one at a time under the same rate limit.
The request that receives a 429 or 418 retries after the cooldown. Other HTTP
and transport errors still fail that request.

In WebSocket mode, a symbol waiting for its first usable snapshot records
`unavailable` with reason `snapshot_pending`. While waiting, the stream keeps
a bounded buffer of its newest events and checks alignment against the fresh
snapshot before publishing the book. A rebuild continues to report
`coverage_rebuilding`. Healthy books can still be sampled.

This budget is per process. Coordinate other software sharing the public IP.
The older extraction helper is not reused because its
blocking sleeps and capped Retry-After cannot meet this collector's cancellation
and ban-handling requirements. The collector never writes that helper's database.

If requests, rate pacing, or database retries exceed the sampling interval,
cycles run slower. There is no burst catch-up or fabricated observation for an
elapsed interval. Startup metadata failure exits clearly before any measurements;
runtime snapshot failures in REST-only mode produce status rows.

## Sizing and arithmetic

The defaults in [precision.py](precision.py) apply to new measurements in
both modes. Financial calculations use Decimal with **10 significant digits**
and round half to even. Requested quantities round down. Exchange lot steps,
lot counts and remaining liquidity use exact decimal arithmetic so the
precision setting cannot round away an outstanding quantity.

The collector computes fill status and execution metrics before rounding the
output. The same decimal places apply to partial estimates.

| Metric | Stored decimal places |
| --- | ---: |
| Slippage, spread and depth impact in BPS | 4 |
| Slippage percent, derived from rounded BPS divided by 100 | 6 |
| Fill ratio | 2 |
| Requested, reference and executed notionals | 2 |
| Slippage, depth impact and total execution costs | 2 |
| Taker fee in BPS and estimated fee amounts | 2 |
| Quote-to-USD rate | 3 |

The sizing inputs and original size key retain their supplied precision.
The fee and conversion rate used in the calculation can have more digits
than their stored values. Independently rounded costs and fees can differ
from a stored total by a cent. A partial fill can have a rounded fill ratio
of `1.00`, so use `status` to determine completion.

New detailed rows use `calculation_version = '3'`. Earlier rows can still
show `invalid_size` for sizes above a per-order maximum. The storage schema
and existing measurements are unchanged. OPTIMAX
continues to store only the slippage series and its identifying fields.
Parsed inputs accept up to 28 significant digits, exponent >= -24 and
magnitude < 10^25. Binary floats are used for timers and dashboard statistics.

Let `P = (best_bid + best_ask) / 2`, using the same validated book. For
reference-notional sizing, requested base quantity is `requested_notional_usd /
(P * R)`, where `R` is quote-to-USD conversion. This sizes a quantity at the
midpoint; it is **not an exact spend budget**. Explicit quantities skip that
division. The collector rounds down to a common multiple of the active
`LOT_SIZE` and `MARKET_LOT_SIZE` steps and checks the minimum quantity and
minimum notional at the midpoint.

Both detailed and OPTIMAX simulations ignore exchange maximum quantity and
maximum notional limits. Each size consumes the visible book once, with no
clipping or splitting into smaller orders. If the full rounded quantity
exceeds visible liquidity, the outcome is `insufficient_depth` and full-fill
slippage stays NULL.

Detailed mode records the requested size key, pre-round requested quantity,
effective quantity and reference notionals after rounding. A quantity rounding to zero or
violating a constraint produces `invalid_size`, with no execution metrics.

Default `R=1` assumes **USDT/USD parity**. Both modes use the configured rate
for USD sizing. Detailed mode labels the default `assumed_parity` and a supplied
`--quote-to-usd-rate` as `configured_rate`. Neither is verified FX.
Detailed mode stores quote-currency values separately from USD values.

Buy simulations walk asks ascending; sell simulations walk bids descending.
The final consumed level supplies only the remaining quantity. Every simulation
starts with unchanged liquidity. With filled base quantity `Q`, consumed quote
value `V`, sign `s=+1` for buys and `-1` for sells:

```text
execution_vwap           = V / Q
executed_notional_quote  = V
executed_notional_usd    = V * R
slippage_bps            = s * (execution_vwap / P - 1) * 10000
slippage_pct            = slippage_bps / 100
slippage_cost_quote     = s * (V - Q * P)
slippage_cost_usd       = slippage_cost_quote * R
spread_bps              = (best_ask - best_bid) / P * 10000
```

The collector accumulates quantity times the price difference from the best
level and adds the half-spread cost. Dividing that cost by midpoint notional
gives the slippage rate without subtracting two large rounded notionals.
Positive slippage means worse execution for either side.
Depth impact uses starting best ask (buy) or best bid (sell), `B`,
instead of midpoint: `s * (VWAP / B - 1) * 10000` and `s * (V - Q * B)`.
It excludes the spread component and is separately named. Optional fees are
`V * taker_fee_bps / 10000`; total execution cost means midpoint slippage cost
plus estimated fees, not the total principal paid. Fees never change slippage.

In detailed mode, if known liquidity is insufficient, `filled_quantity`, `unfilled_quantity`,
`fill_ratio`, consumed value, worst consumed price, and level count describe only
available liquidity. All full-order VWAP, slippage, impact, fee, and total-cost
fields remain NULL. Corresponding estimates go in `partial_*` fields. There is
no extrapolation beyond the known book. Invalid books in REST-only mode
produce `unavailable` with execution metrics NULL. They stop WebSocket collection.

### Timestamp accuracy

At startup the collector reads [Binance server time](https://developers.binance.com/docs/derivatives/usds-margined-futures/market-data/rest-api/Check-Server-Time)
from `GET /fapi/v1/time` through the same request budget. It estimates the
server clock at the midpoint of the request and uses elapsed monotonic time
to keep UTC timestamps consistent for receipts, cycles, samples and calculations.
Exchange event timestamps remain unchanged. The collector leaves the computer's
clock alone. Log timestamps use local system time. The synchronization message
shows the estimated offset in milliseconds, positive when Binance is ahead.

If the round trip exceeds 250 ms the collector takes up to two more readings
and uses the fastest. An initial reading must be valid and take no more than
one second. The collector refreshes the clock at the first cycle after ten
minutes. If a refresh fails, it keeps the last good time reference, logs a
warning and sends a Discord alert when configured.

Book age is the larger of elapsed monotonic time since receipt and synchronized
UTC minus exchange event time. Events over one second in the future and
negative receipt ages still trigger `clock_skew`. An absent exchange timestamp
uses receipt age only and is stored as NULL.

A connected market can wait indefinitely for its first depth update or for
the updates needed to align its snapshot. The collector uses
[WebSocket heartbeats](https://docs.aiohttp.org/en/stable/client_reference.html#aiohttp.ClientSession.ws_connect)
to ping a connection after about 40 seconds of inactivity and allow 20 seconds
for the pong. A missed pong can cause `websocket_heartbeat_timeout`.
The heartbeat runs independently of the `--timeout` setting for REST requests
and sample waits.

A pong leaves the book's timestamp alone. If a timely update ages past
`--max-book-age` (3 seconds by default), the collector waits for a fresh,
sequence-checked update on the same stream. Quiet markets share one deadline
per cycle, measured from the start of the cycle and capped at the smaller of
`--timeout` and `--interval`. When that window ends, the collector simulates
slippage from the last book if the connection is healthy, the book is still
synchronized and received updates have been applied. The detailed sample
keeps the original event time, receipt time and update ID and reports the
book's actual age. OPTIMAX saves the slippage result alongside the sample time.
Markets waiting for synchronization, rebuilding or draining a backlog stay
unavailable.
If the latest depth update was already stale when received, the collector
waits for a timely update within the same deadline. If none arrives, only that
market's sample is `unavailable` with reason `stale_book`. Collection resumes
for the symbol when it receives a timely, sequence-checked update. Frequent
warnings across active symbols can indicate network delay, host clock error or
an overloaded collector.

## SQLite schema and reliability

Query the `measurements` view. Each row represents one symbol, side and requested
size in a sampling cycle. The view exposes the original column names and an
explicit `rowid` for insertion order. Detailed fields are NULL for OPTIMAX rows.
New databases use `PRAGMA user_version=2` and application ID `0x534C4950`.

- `cycles` stores the cycle UUID once. `samples` stores the symbol and UTC
  sample time once per cycle and symbol. A symbol/time index supports history.
- `sizes` assigns an integer key to each side, sizing mode and requested size.
  `points` stores the sample key, size key, integer outcome and nullable bps.
  A unique constraint on the two keys protects against duplicate writes.
- Only detailed collection inserts into `sample_details` and `point_details`.
  A book's scalar metadata is shared across the sizes and sides of that sample.
  No mode writes raw levels or messages.
- Decimal values use two symbols per byte in the underlying tables. The digits
  occupy nibbles 0–9, A represents the decimal point, B the minus sign and
  F the optional final padding. The view decodes this with built-in SQLite
  functions, preserving every digit and trailing zero without a custom extension.

The logical fields available in detailed mode are listed below.

| Column group | Columns |
| --- | --- |
| Identity/version | `measurement_id`, `cycle_id`, `calculation_version`, `schema_version` |
| UTC milliseconds | `cycle_started_ms`, `sample_time_ms`, `exchange_event_ms`, `receipt_time_ms`, `calculation_time_ms` |
| Book metadata | `book_age_ms`, `book_update_id`, `source` |
| Market | `exchange`, `market_type`, `symbol`, `base_asset`, `quote_asset` |
| Request | `side`, `sizing_mode`, `size_key`, `requested_notional_usd`, `requested_quantity`, `effective_quantity`, `reference_notional_quote`, `reference_notional_usd` |
| Reference | `reference_type`, `reference_price`, `best_bid`, `best_ask`, `spread_bps` |
| Fill | `filled_quantity`, `unfilled_quantity`, `fill_ratio`, `levels_consumed`, `worst_consumed_price`, `executed_notional_quote`, `executed_notional_usd` |
| Full execution | `execution_vwap`, `slippage_bps`, `slippage_pct`, `slippage_cost_quote`, `slippage_cost_usd`, `depth_impact_bps`, `depth_impact_cost_quote`, `depth_impact_cost_usd` |
| Optional fees | `taker_fee_bps`, `estimated_fee_quote`, `estimated_fee_usd`, `total_execution_cost_quote`, `total_execution_cost_usd` |
| Partial estimates | `partial_` prefixed versions of all Full execution metrics and estimated fee/total cost metrics |
| Conversion/status | `quote_to_usd_rate`, `conversion_method`, `status`, `reason` |

Times, versions, update IDs, book age, and level counts use INTEGER. Decimal
metrics appear as fixed-point **TEXT** at the stored precision. SQL NULL
represents unavailable values. `size_key` is a canonical decimal string
for indexing; use TEXT equality for selecting a requested size. SQLite casts
to REAL in analytics sacrifice precision; load TEXT into Python Decimal for
exact calculations. Never coalesce unavailable slippage to zero.

WAL and synchronous FULL are required. Parameterized inserts commit each cycle
in a transaction, or bounded chunks for cycles larger than 4096 rows.
The collector waits for each commit on a worker thread while the event loop
continues processing WebSocket updates. Only one transaction runs at a time.
Flushes lasting at least one second are logged with the batch size and elapsed
time. Shutdown waits for the in-flight transaction before closing SQLite.
Retries keep their original cycle identity. Two cycles at the same timestamp
remain separate observations. The scalar allowlists in `calculation.py` restrict
which values can enter the pending batch.

Pending writes are bounded to 4096 rows; larger cycles flush chunks under the
same cycle ID before accepting more measurements. Database BUSY/LOCKED
errors receive up to five retries with bounded backoff. Failed batches keep
their original cycle IDs in memory. Collection stops and shutdown attempts a final
flush. Permanent disk errors are explicit fatal failures with the pending count
and first cycle ID logged. There is no raw-data spool. Uncommitted data
cannot survive process termination if the final write also fails, power loss,
or forced process kill; monitor exit codes and storage availability. Completed
symbols in an interrupted cycle are flushed, so a shutdown cycle may contain
fewer rows than a full cycle.

## Query examples

Read a slippage series in either mode, including gaps.

```sql
SELECT sample_time_ms, symbol, side, sizing_mode, size_key, status, slippage_bps
FROM measurements
WHERE symbol = 'BTCUSDT' AND sizing_mode = 'reference_notional_usd'
  AND size_key = '5000'
ORDER BY sample_time_ms, rowid;
```

Latest observation per side and measured size, **including unavailable statuses**:

```sql
WITH latest AS (
  SELECT *, ROW_NUMBER() OVER (
    PARTITION BY symbol, side, sizing_mode, size_key
    ORDER BY sample_time_ms DESC, rowid DESC
  ) AS position
  FROM measurements WHERE symbol = 'BTCUSDT'
)
SELECT datetime(sample_time_ms / 1000.0, 'unixepoch') AS sample_utc,
       side, sizing_mode, size_key, source, status, reason,
       reference_price, effective_quantity, execution_vwap, slippage_bps,
       partial_execution_vwap, fill_ratio, conversion_method
FROM latest WHERE position = 1;
```

Hourly history grouped by collected USD size (REAL aggregates are approximate):

```sql
SELECT strftime('%Y-%m-%d %H:00', sample_time_ms / 1000.0, 'unixepoch') AS hour_utc,
       side, size_key AS requested_usd_size,
       COUNT(*) AS observations,
       SUM(status = 'ok') AS complete_fills,
       SUM(status = 'insufficient_depth') AS insufficient_depth,
       SUM(status = 'unavailable') AS unavailable,
       SUM(status = 'invalid_size') AS invalid_size,
       AVG(CASE WHEN status = 'ok' THEN CAST(slippage_bps AS REAL) END) AS mean_bps,
       MAX(CASE WHEN status = 'ok' THEN CAST(slippage_bps AS REAL) END) AS worst_bps
FROM measurements
WHERE symbol = 'BTCUSDT' AND sizing_mode = 'reference_notional_usd'
GROUP BY hour_utc, side, size_key
ORDER BY hour_utc, side, CAST(size_key AS REAL);
```

Only collected observations and configured sizes are queryable. Raw books are
not stored, so arbitrary past books or unmeasured sizes cannot be reconstructed.

## Verification and protocol references

```powershell
python -m pytest tests/test_slippage.py tests/test_slippage_refresh.py
node --check slippage/dashboard_assets/dashboard.js
```

Tests use deterministic book fixtures, mocked network boundaries and isolated
temporary SQLite databases. They cover both modes, WebSocket and REST samples,
partial and failed simulations, live-book handoffs, independent fill calculations,
WebSocket shutdown, per-symbol Discord warning suppression,
exact decimal round trips, retries, mixed-mode dashboard queries and legacy
database compatibility.

Protocol checked against the official documentation on 2026-09-26:

- [USD-M local order book synchronization](https://developers.binance.com/en/docs/products/derivatives-trading-usds-futures/websocket-market-streams/How-to-manage-a-local-order-book-correctly)
- [USD-M public depth streams](https://developers.binance.com/en/docs/catalog/core-trading-derivatives-trading-usd-s-m-futures/api/ws-streams/public)
- [USD-M market-data REST API and depth request weights](https://developers.binance.com/en/docs/catalog/core-trading-derivatives-trading-usd-s-m-futures/api/rest-api/market-data)
- [Binance general information and limits](https://developers.binance.com/en/docs/products/derivatives-trading-usds-futures/general-info)
