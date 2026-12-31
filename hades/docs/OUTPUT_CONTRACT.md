# Research output contract

A new Research app consumes a published DuckDB generation. Expose the v1 relations in DuckDB’s `main` schema as tables or views. The artifact version is integer `1`. Trade and fill rows use the separate transaction schema string `"1.0"`. The five established apps use their own readers and versioned native formats. [Existing producers](STUDY_REFERENCE.md#registered-producers) · [App registration](SCRIPT_INTEGRATION_STANDARD.md)

## Try the complete offline example

Run from the Hades directory with the [dashboard environment](DASHBOARD.md#setup-and-launch). The producer takes a new directory with an existing parent. The checker takes the **database file**. Both commands use synthetic data locally.

```powershell
$py = '.\dashboard\.venv\Scripts\python.exe'
New-Item -Force -ItemType Directory dashboard/.work | Out-Null
$generation = Join-Path 'dashboard/.work' ('example-' + [guid]::NewGuid().ToString('N'))
& $py -B -m dashboard.tests.example_research_output $generation
& $py -B core/check_research_output.py (Join-Path $generation 'sweep.duckdb') --companion (Join-Path $generation 'summary.json')
```

A successful check exits 0 and prints this receipt. The two trades belong to `h1` (one closed and one open). The other parameter, `h2`, has zero events. An invalid artifact or mismatched companion exits 1 with a diagnostic on stderr. For a database-only producer, omit `--companion`. [Example producer](../dashboard/tests/example_research_output.py) · [CLI](../core/check_research_output.py)

```json
{"app_id":"example","contract_version":1,"methodology_version":"close-horizon-v1","parameter_count":2,"sweep_id":"fixture-1","trade_count":2}
```

## Required relations

| Relation | Fields and rules checked at publication |
| --- | --- |
| `sweep_metadata` | Exactly one row. `contract_version INTEGER` equals 1. `app_id`, `sweep_id`, `methodology_version`, `source_kind`, `timeframe`, `universe_id` and `completion_status` are nonempty `VARCHAR`. `cutoff_utc` and `generated_at_utc` are `TIMESTAMPTZ`, with cutoff at or before generation. `resolved_settings JSON` is an object. `has_trades BOOLEAN`, `parameter_count BIGINT` and `trade_count BIGINT` are required. All metadata fields are non-null. |
| `source_coverage` | Unique nonempty `symbol VARCHAR`, `status VARCHAR` in `included/skipped/failed`, and `reason VARCHAR`. Supply a nonblank reason for each skip or failure. Record every requested symbol, including missing inputs. |
| `parameter_results` | Unique nonempty `parameter_id VARCHAR`, `parameters JSON` containing the full identity object, `status VARCHAR` in `evaluated/skipped/failed`, and `reason VARCHAR`. Supply a nonblank reason for each skip or failure. Keep a row for each requested identity, including evaluated zero-event cases. Store the study’s own result columns alongside these fields. |

`parameter_count` counts all result rows, including skips and failures. Set `completion_status` to `complete_with_issues` if either coverage or results has a skipped or failed row, otherwise `complete`. Record the grid, source boundaries, units and assumptions used by the producer. The checker compares the supplied relations. Producer tests compare their contents against the intended universe and grid. Reuse `META`, `COVERAGE` and `RESULT` for exact DuckDB types. [Validator](../core/research_artifact.py)

| What the study produces | Additional output |
| --- | --- |
| Indicators or scores only | Set `has_trades=false` and `trade_count=0`. Omit `parameter_trades` and `fills`. The three relations above are sufficient. |
| Trade lifecycles | Set `has_trades=true`. Expose `parameter_trades` and parameter-level aggregate columns even when the trade relation is empty. |
| Trades with modeled execution slices | Also expose `fills` with the [linked fill fields](#linked-fill-schema). |

## Trade-producing studies

Each `parameter_trades` row carries every [core lifecycle column](#trade-lifecycle-schema), plus `parameter_id VARCHAR` and nullable `mae_pct DOUBLE`. Use `TRADE_COLUMNS` for the physical types. Entry/exit dates use `DATE`, UTC timestamp strings use `VARCHAR`, bar counts and research horizon use `BIGINT`, and other numeric core fields use `DOUBLE`. The shared daily-close example also emits `expected_exit_date` and `outcome_status`; those are extensions to v1. [Column definitions](../core/research_trade_output.py)

Use a unique, stable `trade_id`, `record_type='research'`, and `strategy_id` equal to the generation’s `app_id`. Each trade references an **evaluated** parameter and an **included** source symbol. `sweep_metadata.trade_count` counts open and closed trades. Open trades retain null exit, realized return and MAE fields. A closed trade may have an observed return and unavailable MAE. Valid MAE is finite and nonpositive, with a lower bound of −100% for longs. [MAE methodology](#maximum-adverse-excursion)

Add `METRIC_COLUMNS` to **every** parameter result row. The four counts are `trade_count`, `closed_count`, `open_count` and `mae_count` (`BIGINT`). The nullable `DOUBLE` statistics are `mean_return_pct`, `median_return_pct`, `best_return_pct`, `worst_return_pct`, `win_rate_pct`, `return_stddev_pct`, `mean_mae_pct` and `worst_mae_pct`. Compute return statistics from closed trades for that exact parameter, with strictly positive gross returns counted as wins and sample standard deviation (null for a single observed return). MAE summaries use closed rows with known MAE. Initialize empty scopes with `EMPTY_METRICS` (zero counts, null statistics), then use `populate_metrics(db, "parameter_results", ("parameter_id",))` to reconcile against the actual trades. [Aggregate definitions](../core/research_trade_output.py)

For `fills`, the checker requires every core fill column, valid row values, unique `fill_id`, a parent trade, and a unique `(trade_id, fill_role, fill_sequence)`. Producer tests should also reconcile parent provenance, units, quantities and slice totals. Keep selection decisions or rejected candidates in a native relation when needed to explain the selected trades.

## Publication and companion

Write a new generation in a staging directory beside the destination. Close the database writer, run the read-only checker, then publish the validated files together. The example renames the staged directory to a fresh destination. A producer using an active pointer should switch it only after validation succeeds. On failure keep the previous generation readable.

An optional UTF-8 JSON companion must contain all six receipt fields shown above with the same values **and JSON types**. The checker permits additional fields and checks the receipt fields when `--companion` is supplied. If a companion also claims a file digest, per-parameter metrics or source details, verify those in the producer’s own tests. The [integration guide](SCRIPT_INTEGRATION_STANDARD.md) covers immutable shortlists, live snapshots and Portfolio workers for apps that offer those capabilities.

## Transaction and fill columns

The transaction row version is `1.0`. Use the following field semantics for DuckDB lifecycles and optional CSV exports. Exact column order, string formatting and line endings below apply to CSV serialization.

This contract applies only to row-level trade lifecycles and linked execution
fills. Signals, candidate events, qualifying windows, price histories,
summaries, predictions, and diagnostics remain in their native schemas.

`core.transaction_csv.prepare_trade_frame(rows, extension_columns=...)` validates,
normalizes, sorts, and returns the export DataFrame. Call
`validate_trade_records(rows, extension_columns=...)` when only validation is
needed; it returns `None` and uses the same normalization, row checks, extension
checks, and duplicate-ID checks without building or sorting the output frame.
Both accept a DataFrame or iterable of mappings, leave the input unchanged,
and report contract violations as `TransactionSchemaError`. CSV writers and
readers continue to use `prepare_trade_frame`.

## Trade lifecycle schema

One row represents one selected trade lifecycle for one strategy configuration
and, for research studies, one research horizon. Alternative horizons are
separate hypothetical trades; they are not combined into a portfolio. A row
may be `open` when the intended exit observation is unavailable. Open rows do
not receive fabricated exit values.

Core columns appear first and in this exact order. `Required` means every row;
`closed` means required only when `status=closed`. All decimal numbers are
finite base-10 CSV values written at Python round-trip precision, without a
display-rounding format.

| Column | Type | Required | Meaning and permitted values |
| --- | --- | --- | --- |
| `schema_version` | string | yes | Exactly `1.0`. |
| `trade_id` | string | yes | Deterministic semantic identity, unique within one exported run/file. It is never based on row position. |
| `strategy_id` | string | yes | Stable strategy identifier. In research interchange v1 it must exactly match `sweep_metadata.app_id`. |
| `run_id` | string | nullable | Producer-defined stable run or configuration identity. The daily-close helper uses the parameter ID. |
| `source_event_id` | string | nullable | Stable source signal/event identity when the producer has one. |
| `record_type` | enum | yes | `actual`, `simulated`, or `research`. Future observed prices in an event study remain `research`, not actual executions. |
| `symbol` | string | yes | Instrument symbol, uppercase in current adapters. |
| `market_id` | string | nullable | Venue/market identity only when the source establishes it, for example `binance_spot`. |
| `position_side` | enum | yes | `long` or `short`. |
| `entry_side` | enum | yes | `buy` for long and `sell` for short. |
| `exit_side` | enum | closed | `sell` for long and `buy` for short; null while open. |
| `status` | enum | yes | `open` or `closed`. |
| `entry_time_precision` | enum | yes | `date` or `timestamp`. |
| `entry_date` | ISO date | conditional | `YYYY-MM-DD` only when entry precision is `date`; otherwise null. |
| `entry_timestamp_utc` | UTC timestamp | conditional | RFC 3339 with `Z`, for example `2025-01-02T03:04:05Z`, only when precision is `timestamp`; otherwise null. |
| `entry_price` | number | yes | Finite positive price in the quote asset of `symbol`, per base-asset unit. |
| `exit_time_precision` | enum | closed | `date` or `timestamp`; null while open. |
| `exit_date` | ISO date | conditional | Date-only exit when exit precision is `date`; null otherwise. |
| `exit_timestamp_utc` | UTC timestamp | conditional | UTC exit timestamp when exit precision is `timestamp`; null otherwise. |
| `exit_price` | number | closed | Finite positive price in the same quote asset as `entry_price`; null while open. |
| `quantity` | number | nullable | Positive position quantity when actually modeled. |
| `quantity_unit` | string | nullable | Unit of `quantity`, normally the base asset such as `ETH`. |
| `entry_notional` | number | nullable | Positive entry notional when modeled. |
| `notional_currency` | string | nullable | Unit of `entry_notional`, for example `USDT`. |
| `holding_period_days` | number | nullable | Completed observed holding period in calendar days. It remains null for incomplete/open outcomes. |
| `holding_period_bars` | integer | nullable | Completed holding period in source bars; nonnegative. |
| `research_horizon_days` | integer | nullable | Requested forward research horizon. This remains populated for an incomplete outcome. |
| `exit_reason` | string | closed | Strategy exit reason or `research_horizon`; null while open. |
| `gross_pnl` | number | nullable | Realized monetary P&L before fees, only when the producer actually models position size. |
| `net_pnl` | number | nullable | Realized monetary P&L after fees, only when calculated by the producer. |
| `pnl_currency` | string | nullable | Unit shared by populated P&L fields. |
| `fees` | number | nullable | Nonnegative modeled fees. Null means unavailable/unmodeled; zero means known zero. |
| `fee_currency` | string | nullable | Unit of `fees`. |
| `gross_return_fraction` | number | nullable | Simple gross return as a fraction: `0.10` means 10%. |
| `gross_return_pct` | number | nullable | The same gross return in percentage units: `10.0` means 10%. Must equal 100 times the fraction when both exist. |
| `net_return_fraction` | number | nullable | Simple return after modeled fees, as a fraction. |
| `net_return_pct` | number | nullable | Net return in percentage units. Must equal 100 times the fraction when both exist. |

Derive `trade_id` from stable inputs such as parameter identity, source event, symbol, entry and research horizon. It must survive reordering and be unique across the entire artifact, including trades from different parameters.

For the active producers, symbols are explicit base/quote pairs ending in
`USDT`; consequently entry/exit/fill prices are USDT per base-asset unit.
`quantity_unit` names that base asset and `notional_currency` names the quote
asset whenever quantity/notional is modeled. A future adapter for a symbol
whose quote asset is not established by its source must first add an explicit
strategy extension (or a new schema-version core field); it must not guess the
currency from an ambiguous ticker.

### Time rules

- Genuine timestamps are serialized in UTC with a terminal `Z`.
- A producer may mark a source timestamp UTC only when its data contract says
  so. The current timestamped momentum producer parses its candle times with
  `utc=True`; the adapters do not guess timezones for arbitrary input.
- Daily studies remain date-only. Their dates are visually anchored by the
  viewer to a UTC calendar day, but the CSV does not claim a fabricated
  midnight execution.
- A closed exit cannot precede its entry. An open row has null exit time, price,
  side, reason, realized P&L, and realized returns.

### CSV representation

- Encoding: UTF-8 without a BOM.
- Header and column order: exact core order above, followed by declared
  strategy extensions.
- Delimiter: comma. Quoting: RFC-compatible minimal CSV quoting. Line ending:
  LF.
- Null: empty field. Strings such as `N/A`, `None`, and `nan` are not null
  tokens.
- Boolean extension values: lowercase `true` and `false`.
- Rows: deterministic order by strategy, symbol, entry time, research horizon,
  and `trade_id`.
- Empty results: header row is still written.

## Linked fill schema

Fills preserve meaningful execution slices and partial executions rather than
collapsing them. The current split-entry study emits one entry fill per daily
open for every parent horizon trade. A future partial-exit producer uses the
same schema with multiple `fill_role=exit` rows.

| Column | Type | Required | Meaning and permitted values |
| --- | --- | --- | --- |
| `schema_version` | string | yes | Exactly `1.0`. |
| `trade_id` | string | yes | Parent lifecycle ID; must exist in the paired trade file. |
| `fill_id` | string | yes | Deterministic unique fill identity. |
| `strategy_id`, `run_id`, `source_event_id` | string | same as trade | Parent provenance. |
| `record_type` | enum | yes | `actual`, `simulated`, or `research`. |
| `symbol`, `market_id`, `position_side` | string/enum | same as trade | Parent market identity and `long`/`short`. |
| `fill_role` | enum | yes | `entry` or `exit`. |
| `execution_side` | enum | yes | Long entry/exit is `buy`/`sell`; short entry/exit is `sell`/`buy`. |
| `fill_sequence` | integer | yes | One-based sequence within `(trade_id, fill_role)`. |
| `fill_count` | integer | yes | Intended/known number of fills for that role. A partial exit may have fewer observed rows than this value. |
| `time_precision` | enum | yes | `date` or `timestamp`. |
| `fill_date` | ISO date | conditional | Populated only for date precision. |
| `fill_timestamp_utc` | UTC timestamp | conditional | Populated only for timestamp precision. |
| `price` | number | yes | Finite positive price in `notional_currency` per `quantity_unit`. |
| `quantity`, `quantity_unit` | number/string | yes | Positive fill quantity and its unit. |
| `notional`, `notional_currency` | number/string | yes | Positive fill notional and its unit. |
| `fee`, `fee_currency` | number/string | nullable | Modeled fill fee; null if unavailable. |
| `venue` | string | nullable | Venue only when known. |
| `order_type` | string | nullable | Execution assumption/type, for example `market_at_daily_open`. |

Fill rows are ordered by parent trade, entry fills before exit fills, sequence,
then `fill_id`. Duplicate fill identities, duplicate role/sequence pairs,
or orphaned parent IDs are rejected.

## Strategy extensions

CSV extensions follow the core columns. Declare each extension explicitly in snake_case and keep its type and unit stable. The ordered tuples in the [canonical adapters](../core/research_transaction_adapters.py) define the existing Crash TWAP trade/fill, Dip, Momentum, Low Volatility and doubling exports. A new producer should declare only the extensions it actually supplies. The [study reference](STUDY_REFERENCE.md#native-output-and-identifiers) records existing native formats and compact identity behavior.

`strategy_return_pct` preserves a crash study’s selected simple or log return. The core `gross_return_fraction` and `gross_return_pct` express the simple return in fraction and percentage units respectively.

## Examples

A date-only research trade has `entry_time_precision=date`, an `entry_date`,
and no entry timestamp. If its future close is missing, it remains open while
`research_horizon_days` and the strategy extension `expected_exit_date` retain
the study design.

A timestamped short has `position_side=short`, `entry_side=sell`, and
`exit_side=buy`. Its timestamp fields end in `Z`; a date field is not also
populated.

## Legacy mappings and migration behavior

| Legacy field | Canonical field/behavior |
| --- | --- |
| `event_date`, `target_hit_date`, `entry_date` | `entry_date` with `entry_time_precision=date` |
| `entry_time` | `entry_timestamp_utc` with timestamp precision when the producer establishes UTC |
| `buy_price`, `event_close`, `target_hit_close`, `entry_close(_usdt)`, `entry_price` | `entry_price` |
| `forward_date`, `exit_date` | Closed `exit_date`; expected date stays an extension if the outcome is incomplete |
| `forward_close`, `exit_close(_usdt)`, `exit_price` | Closed `exit_price` |
| `direction` | `position_side`, plus explicit execution sides |
| `has_forward_close`, `has_complete_return`, `is_closed`, `is_complete` | `status`; open rows have no artificial exit |
| `trade_notional`, `quantity_bought`, `quantity` | `entry_notional`, `quantity`, with explicit units |
| `trade_pnl`, `pnl_usdt` | `gross_pnl`; net remains null unless fees were modeled |
| `return_pct`, `forward_return_pct`, `price_change_pct`, `pnl_pct` | `gross_return_pct` plus its fractional companion; strategy-specific log return also remains an extension |
| `price_change_usdt` in the doubling study | `price_change_quote_currency` extension, not monetary P&L |
| TWAP `entry_open_prices` | One linked fill row per dated open price |
| Momentum `end_of_data` exit-like values | Open lifecycle with separate `mark_*` and `unrealized_*` extensions |

Existing files under `regime research/output` are not rewritten. The viewer
continues to read the two observed legacy detail formats as compatibility
adapters and also reads canonical `1.0` files. Future executions of CSV-producing
research scripts write canonical detail rows at their configured detail paths. No
bulk migration is required; a downstream consumer can transition using the
mapping above or the viewer's common JSON interface.

## Maximum adverse excursion

Apply these rules to every new or
standardized trade-producing research script prepared for Hades, even when
dashboard integration is not yet requested. For indicator-only v1 artifacts, `has_trades=false` conveys that these trade metrics do not apply.

| Logical output | Field | DuckDB type | Definition |
| --- | --- | --- | --- |
| Selected trade | `mae_pct` | Nullable `DOUBLE` | Signed worst held raw-price return in percentage units, capped at zero. Null if the trade is open or its held-price path is incomplete or invalid. |
| Parameter result | `mae_count` | `BIGINT` | Number of closed selected trades with valid, non-null MAE for this exact parameter identity and horizon. Zero if none. |
| Parameter result | `mean_mae_pct` | Nullable `DOUBLE` | Arithmetic mean of those MAE values; null when `mae_count=0`. |
| Parameter result | `worst_mae_pct` | Nullable `DOUBLE` | Minimum (most negative) of those MAE values; null when `mae_count=0`. |

MAE measures adverse movement relative to entry cost, not peak-to-trough
drawdown. For a single-fill long trade it is
`100 * min(0, minimum_held_price / entry_price - 1)`, including entry and exit
prices in the held-price path. A trade entered at 100, falling to 70 while held
and exiting at 110, has `mae_pct=-30` and a gross return of +10%. MAE must not
change realized P&L, return, fees, win rate, selection or exit rules. It does
not model leverage, stop-loss executions or portfolio drawdown.

- Use the same historical source and cutoff as the trade evidence. Require
  complete, positive, finite adverse-price observations throughout actual
  exposure: missing candles/lows, invalid prices, forward-filled lows and
  close-only data cannot establish long MAE. Do not substitute realized returns
  or silently make missing MAE zero. Zero means a complete path had no adverse
  excursion. Closed returns may still be valid when MAE is unavailable.
- Match the held interval to the execution assumption. For daily close entries,
  exclude entry-day lows and include subsequent days through the exit close.
  For daily open entries include the entry day. For Dip threshold-touch entries,
  use five-minute lows from the first touch bar through the exit day's final
  bar; a close entry starts on the following day. Do not include observations
  outside exposure or after exit; specify intrabar ordering assumptions.
- For Crash TWAP-style equal-notional entry slices, measure each day's low
  against only the quantity and cumulative entry cost actually filled by that
  day's open. Do not value future slices as if already invested. Document the
  corresponding held-exposure method for any different fill/exit schedule or
  position side; the existing shared helper implements long trades only.
- Prefer the shared [`mae_metrics.py`](../core/mae_metrics.py) helpers for supported
  close-to-close, first-touch and TWAP long paths (`CandleLows`, `mae_summary`,
  `annotate_close_events`, `attach_event_maes`). Persist MAE on each canonical
  trade and expose aggregates in the parameter result table or a typed result
  view. Only selected closed trades with non-null MAE contribute; alternative
  horizons and configurations are aggregated independently. Include the same
  aggregates in any JSON companion that publishes parameter results.
- Treat `mae_pct` as a declared nullable transaction extension after the
  existing core/strategy columns for CSV export; retain canonical schema `1.0`
  and its fixed ordering. In DuckDB expose the four fields even on a zero-event
  or entirely incomplete-path result. Validate `0 <= mae_count <= closed_count`
  (using the app's completed-trade count), `worst_mae_pct <= mean_mae_pct <= 0`
  when MAE exists, and reconcile the count exactly and mean/minimum within
  the producer's numeric tolerance against trade evidence. Reject MAE on open
  trades.
- Preserve the existing artifact compatibility policy. Older artifacts without
  MAE columns may remain readable with MAE unavailable (N/A), not zero.
  Populate historical MAE by regenerating against the intended source candles,
  rather than inferring it from exit returns or silently using newer sources.
