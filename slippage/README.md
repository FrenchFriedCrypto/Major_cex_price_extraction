# Visible-book slippage collector

`data_extract/slippage/collect_slippage.py` measures hypothetical market-order execution on
Binance **active USDT-margined perpetual futures**. It only uses public market
data GETs and depth streams: no credentials, order submission, or trading imports.
The implementation lives under `data_extract/slippage/`; it is independent of
the backtest pipeline and existing candle, research, and application databases.

These are instantaneous visible-book execution estimates. Actual fills can differ
because of cancellations, latency, hidden/RPI liquidity, subsequent market movement,
and exchange execution controls. A successful simulation does not guarantee that an
exchange would accept or fill a real order.

## Run

Use Python 3.10+ and install the repository requirements. The collector directly
depends on `aiohttp>=3.12,<4`; calculation and storage use the standard library.
Run from the repository root (or use an absolute script path):

```powershell
# Continuous collection of every symbol in batches.db, every 30 seconds.
python data_extract/slippage/collect_slippage.py

# Override the default universe explicitly when needed.
python data_extract/slippage/collect_slippage.py --symbols BTCUSDT ETHUSDT

# One REST observation for two sizes and both sides.
python data_extract/slippage/collect_slippage.py --symbols BTCUSDT --mode rest --once --notionals 1000 10000

# Explicit base-asset quantities, sell side, optional separate 5 bps fee estimate.
python data_extract/slippage/collect_slippage.py --symbols ETHUSDT --quantities 1 5 10 --side sell --taker-fee-bps 5

# Bounded run into a dedicated database with explicit operational settings.
python data_extract/slippage/collect_slippage.py --symbols BTCUSDT --samples 30 --interval 2 --depth 500 --max-book-age 3 --fallback-interval 5 --timeout 10 --db Strategies/data/slippage/trial.sqlite3

# User-supplied conversion, labelled configured_rate (not independently verified).
python data_extract/slippage/collect_slippage.py --symbols BTCUSDT --quote-to-usd-rate 0.999 --once
```

`--notionals` and `--quantities` are mutually exclusive. Use space-separated
decimal values without thousands separators. Defaults: notionals 1000, 5000,
10000, 25000, 50000, 100000; both sides; 30 seconds; depth 1000; max book age 3
seconds; 10-second connection/HTTP/stream timeout and WebSocket warmup. `--once`
waits for warmup before sampling in WebSocket mode and uses controlled REST
fallback if necessary. `--samples N` stops after N cycles. At most 1024 distinct
symbols and 64 distinct sizes are accepted. Duplicate symbols/sizes are collapsed.

When `--symbols` is omitted, the collector opens repository-root `batches.db`
read-only and loads every distinct nonblank `batch_top_symbols.symbol` across
all batch IDs and snapshot dates, sorted and normalized to uppercase. It reads
this universe once at startup; restart to pick up later batch changes. Override
the source with `--batches-db path/to/batches.db`. A missing, empty, or incompatible
source fails clearly without creating or changing it. Explicit `--symbols`
bypasses this lookup.

Historical batch symbols that are delisted, absent from exchange metadata, or
otherwise not valid active USDT perpetuals still receive `unavailable` rows each
cycle, with source `exchange_info`, a reason, and NULL market/asset/conversion
metadata and execution metrics. Only validated symbols have network book
collectors. Invalid explicitly supplied `--symbols` continue to fail at startup.
With a large universe, paced connections take time to initialize; early cycles
may contain fallback or unavailable observations. The 30-second setting controls
saving calculated measurements; WebSocket book updates continue between samples.

The default database is repository-anchored at
`Strategies/data/slippage/measurements.sqlite3`, an ignored runtime location retained after the script relocation.
An explicit `--db` is relative to the caller's working directory. Existing files
are accepted only if they have this collector's application ID, schema version,
table set, and column names. An empty file can be initialized. Do not share this
path with another application.

Ctrl+C and SIGTERM stop network collection, flush completed measurements, and
close resources. Exit codes: 0 completed; 1 configuration/startup/storage failure;
2 a bounded run collected at least one unavailable observation; 130 interrupted.
`invalid_size` and `insufficient_depth` are valid measurement outcomes, not process
failures. Continuous runs log changes in status counts and a summary every 60
cycles. Logs never contain raw market-data messages.

## Live HTML dashboard

Run this alongside the collector, from the repository root:

```powershell
python data_extract/slippage/collect_slipapge_dash.py --open

# Read a different collector database or increase the recent observation window.
python data_extract/slippage/collect_slipapge_dash.py --db Strategies/data/slippage/trial.sqlite3 --max-rows 250000 --port 8767 --open
```

The dashboard is available at `http://127.0.0.1:8766` and refreshes every 15
seconds. Leave its server running while viewing it; Ctrl+C stops the dashboard.
It reads the collector database in SQLite read-only mode and can read committed
WAL data while collection continues. It never starts collection or contacts an
exchange. No additional dependencies or internet assets are required. The HTML,
CSS, and JavaScript are in `data_extract/slippage/dashboard_assets/` and are served
by the Python command (opening the HTML file directly cannot query SQLite).
If the database has not been created yet, the page shows a recoverable error and
retries automatically.

Features include full-fill rate, mean/median/P95/worst slippage, notional-weighted
slippage, spread, depth impact, buy/sell time series, requested-size comparison,
sortable market statistics, collection outcomes and failure reasons. Filter by
market name, time window, side, collected size, and outcome. Selecting a market
drills into it. Export the filtered market summary to CSV, or use the paginated
observation explorer to inspect all original stored fields, including partial
estimates, fee metadata, and exact decimal strings.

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
are never substituted for full-order metrics. P95 uses linear interpolation;
weighted slippage is `10000 * sum(slippage_cost_usd) /
sum(reference_notional_usd)` over complete observations with both values.
Nulls stay null. Mean cost USD excludes fees and is a hypothetical per-observation
cost, not realized expenditure. All-size means mix order sizes; select a specific
size to compare like-for-like markets. Analytics use approximate floating-point
values while record details retain exact original decimal text. Base quantities
refer to each market's own base asset and are not equivalent notionals across
markets. The page labels USD conversion methods from the collector's metadata.

Verification:

```powershell
python -m pytest tests/test_slippage_dashboard.py tests/test_slippage.py
python -m ruff check data_extract/slippage/collect_slipapge_dash.py data_extract/slippage tests/test_slippage_dashboard.py tests/test_slippage.py
node --check data_extract/slippage/dashboard_assets/dashboard.js
```

## Book correctness and collection

The stream is `wss://fstream.binance.com/public/ws/<symbol>@depth@100ms`.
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
events do not refresh the book's receipt time. A gap invalidates the book and
reconnects with a new snapshot. No unsynchronized delta is measured.

Each side retains the snapshot's known price boundary. Sparse updates outside
those boundaries cannot extend coverage. Deletions can reduce known liquidity,
producing `insufficient_depth`. Exhausted sides, movement outside the known
window, crossing, malformed data, or more than twice the configured depth on
either side trigger resynchronization, never silent pruning. At most the configured
depth per side is exposed to simulation. Each symbol's cycle captures one immutable
view used by all sizes and both sides. Symbols may be captured at different times
within a cycle; inspect their individual `sample_time_ms` values.

Buffered events are replayed in sequence before publishing the latest book.
The age limit applies when sampling that book, not to each intermediate event
while catching up. Each update validates changed levels and continuity; full
book validation happens once per immutable sampled view. Sampling yields to
the WebSocket readers between symbols so the full batch universe cannot block
updates throughout an entire calculation cycle. Stale sampled books still use
controlled fallback or produce unavailable rows; the freshness limit is not relaxed.

WebSocket input is bounded to 64 pending messages of at most 1 MiB each. An
overflow invalidates the book and reconnects. Reconnection uses exponential
backoff up to 60 seconds plus jitter, honors handshake Retry-After, and paces
connection attempts process-wide to at least 1.1 seconds apart. Healthy streams
are renewed after 23 hours. Server pings receive automatic pongs.

REST-only mode fetches a new snapshot each cycle. Unavailable or stale WebSocket
books permit one fallback request per symbol per `--fallback-interval` (default
5 seconds). Intermediate samples are explicit unavailable rows; prior successes
are never carried forward. Actual sources are `websocket`, `rest`, or
`rest_fallback`. An unsuccessful fallback records its attempted source. A fallback
blocked by the per-symbol interval records `websocket` and the underlying reason.

REST requests serialize through one process-wide budget with rolling windows
and pacing at 90% of exchangeInfo's REQUEST_WEIGHT limits (initially 2160/minute).
Depth weights are 2 for 5/10/20/50 levels, 5 for 100, 10 for 500, and 20 for 1000.
Used-weight headers account for observed IP usage by other clients; at the
conservative threshold the collector pauses requests for a full window. HTTP
errors and transport failures establish a shared cooldown, including the **entire**
Retry-After duration for 429/418. Cooldown observations are saved as unavailable
without retry storms. This budget is per process; coordinate other software
sharing the public IP. The older extraction helper is not reused because its
blocking sleeps and capped Retry-After cannot meet this collector's cancellation
and ban-handling requirements. The collector never writes that helper's database.

If requests, rate pacing, or database retries exceed the sampling interval,
cycles run slower. There is no burst catch-up or fabricated observation for an
elapsed interval. Startup metadata failure exits clearly before any measurements;
runtime collection failures produce status rows.

## Sizing and arithmetic

Prices, sizes, values, and ratios use Decimal with 80 significant digits,
ROUND_HALF_EVEN for arithmetic, and ROUND_DOWN for quantity sizing. Parsed
inputs are finite, at most 28 significant digits, and within the documented
implementation bounds of decimal exponent >= -24 and magnitude < 10^25. No
binary floats participate in financial calculations. Floats are used for timers.

Let `P = (best_bid + best_ask) / 2`, using the same validated book. For
reference-notional sizing, requested base quantity is `requested_notional_usd /
(P * R)`, where `R` is quote-to-USD conversion. This sizes a quantity at the
midpoint; it is **not an exact spend budget**. Explicit quantities skip that
division. Round down to a common multiple of all active LOT_SIZE and
MARKET_LOT_SIZE steps (do not use quantityPrecision). Validate their intersecting
min/max quantities and the applicable MIN_NOTIONAL/NOTIONAL thresholds using
the rounded quantity's midpoint notional. The notional check is explicitly
reference-valued; Binance's own market-order valuation/execution controls can
use other prices and are not reproduced by this hypothetical estimator.

Record the original requested size, pre-round requested quantity, effective
quantity, and reference notionals after rounding. A quantity rounding to zero or
violating a constraint produces `invalid_size`, with no execution metrics.

Default `R=1` is an **assumed USDT/USD parity**, saved as `assumed_parity`.
`--quote-to-usd-rate` is labelled `configured_rate`. Neither is verified FX.
Quote-currency values are always stored separately from USD values.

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

Positive slippage is worse execution for either side; negative values are
preserved. Depth impact uses starting best ask (buy) or best bid (sell), `B`,
instead of midpoint: `s * (VWAP / B - 1) * 10000` and `s * (V - Q * B)`.
It excludes the spread component and is separately named. Optional fees are
`V * taker_fee_bps / 10000`; total execution cost means midpoint slippage cost
plus estimated fees, not the total principal paid. Fees never change slippage.

If known liquidity is insufficient, `filled_quantity`, `unfilled_quantity`,
`fill_ratio`, consumed value, worst consumed price, and level count describe only
available liquidity. All full-order VWAP, slippage, impact, fee, and total-cost
fields remain NULL. Corresponding estimates go in `partial_*` fields. There is
no extrapolation beyond the known book. Empty, crossed, stale, malformed, and
unsynchronized books produce `unavailable` with execution metrics NULL.

Book age is the larger of elapsed monotonic time since receipt and local UTC
minus exchange event time. Future exchange timestamps beyond one second are
rejected as `clock_skew`. Keep the host clock synchronized. An absent exchange
timestamp uses receipt age only and is stored as NULL.

`stale_book` means the sampled data is older than `--max-book-age` (3 seconds by
default), not that trading volume was zero. `websocket_timeout` means no depth
message arrived within `--timeout` (10 seconds by default). An inactive book may
produce that timeout, but widespread warnings on active symbols can also indicate
network delay, host clock error, or an overloaded collector. Increasing the save
interval does not stop live book updates or extend the allowed book age.

## SQLite schema and reliability

One `measurements` row represents one symbol, side, and requested size in a
sampling cycle. `PRAGMA user_version=1` and application ID `0x534C4950` identify
the schema. WAL and synchronous FULL are required. The scalar column allowlist
is defined in `calculation.py`; storage rejects additional fields and containers.
There are no book-level, fill, or payload tables or JSON columns.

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
metrics use exact fixed-point **TEXT**, preserving calculated precision; SQL
NULL represents unavailable values. `size_key` is a canonical decimal string
for indexing; use TEXT equality for selecting a requested size. SQLite casts
to REAL in analytics sacrifice precision; load TEXT into Python Decimal for
exact calculations. Never coalesce unavailable slippage to zero.

Parameterized inserts commit each cycle in a transaction, or bounded chunks for
cycles larger than 4096 rows. A primary key on the
generated measurement UUID makes retries idempotent; a unique index covers
`(cycle_id,symbol,side,sizing_mode,size_key)`. Further indexes cover
`(symbol,side,sizing_mode,size_key,sample_time_ms)` and `(symbol,sample_time_ms)`.
Every later cycle gets a new UUID even when the book update ID is unchanged.

Pending writes are bounded to 4096 rows; larger cycles flush chunks under the
same cycle ID before accepting more measurements. Database BUSY/LOCKED
errors receive up to five retries with bounded backoff. Failed batches keep
their original row IDs in memory; collection stops and shutdown attempts a final
flush. Permanent disk errors are explicit fatal failures with the pending count
and first measurement ID logged. There is no raw-data spool. Uncommitted data
cannot survive process termination if the final write also fails, power loss,
or forced process kill; monitor exit codes and storage availability. Completed
symbols in an interrupted cycle are flushed, so a shutdown cycle may contain
fewer rows than a full cycle.

## Query examples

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
python -m pytest tests/test_slippage.py
python -m ruff check data_extract/slippage/collect_slippage.py data_extract/slippage tests/test_slippage.py
```

Tests use deterministic book fixtures, mocked network boundaries, and isolated
temporary SQLite databases. They cover both sides, exact boundaries, partial
fills, Decimal rounding, invalid sizes/books, futures synchronization, sequence
gaps, buffer overflow, reconnects, REST fallback, throttling, retries, and shutdown.

Protocol checked against the official documentation on 2026-09-26:

- [USD-M local order book synchronization](https://developers.binance.com/en/docs/products/derivatives-trading-usds-futures/websocket-market-streams/How-to-manage-a-local-order-book-correctly)
- [USD-M public depth streams](https://developers.binance.com/en/docs/catalog/core-trading-derivatives-trading-usd-s-m-futures/api/ws-streams/public)
- [USD-M market-data REST API and depth request weights](https://developers.binance.com/en/docs/catalog/core-trading-derivatives-trading-usd-s-m-futures/api/rest-api/market-data)
- [Binance general information and limits](https://developers.binance.com/en/docs/products/derivatives-trading-usds-futures/general-info)
