# Study reference

The table below lists the producers and outputs for the 13 dashboard studies. Their executable paths and artifact defaults are declared in the [study catalog](../core/study_catalog.py).

- [Registered producers](#registered-producers)
- [Market eligibility](#market-eligibility)
- [Market history index](#market-history-index)
- [Low Volatility API](#low-volatility-api)
- [Fair Value](#fair-value)
- [Fair Value methodology follow-up](#fair-value-methodology-follow-up)
- [BTC ATR and altcoin response](#btc-atr-and-altcoin-response)
- [Spike drawdown and recovery](#spike-drawdown-and-recovery)
- [Crash TWAP live decisions](#crash-twap-live-decisions)

## Registered producers

Run command blocks containing `regime research/hades` or `tests/test_*.py` from the repository root. Other paths in the text are relative to Hades unless stated otherwise.
Default research outputs are relative to `regime research/output/`; candle roots
are relative to the repository. The table lists **current producers'** output
versions rather than every historical version accepted by the readers.

| Research app ID | Producer | Research invocation / primary output | Current artifact schema | Default simulation/live source |
| --- | --- | --- | --- | --- |
| `spikescope` | `05_spike_price.py` | `sweep` (also no arguments); `spike_price_parameter_sweep.json` + `spike_price_parameter_sweep_trades.duckdb` | JSON 4, DuckDB 2 (all markets); legacy 3/1 | Futures/perpetual `Strategies/data`, 1d |
| `low-volatility` | `03_low_volatile.py` | Default CLI sweep (no `sweep` subcommand); batch members with Futures history; `low_volatility_parameter_sweep.duckdb` + consolidated JSON | DuckDB 2, JSON 1 | Futures/perpetual `Strategies/data`, 1d |
| `dip` (intraday-drop) | `02e_intraday_dip_all_markets.py` | `sweep` (also no arguments); `intraday_drop_all_markets_parameter_sweep.duckdb` | 3 | Futures/perpetual `Strategies/data`, 5m |
| `dip` (historical vol-threshold) | Historical artifact only | `vol_threshold_parameter_sweep.duckdb` | 3 | Futures/perpetual `Strategies/data`, 5m |
| `intraday-spike` | Historical artifact only | `intraday_spike_parameter_sweep.duckdb`; no active standalone spike producer | 3 | Futures/perpetual `Strategies/data`, 5m |
| `intraday-dip-spike-combined` | `02f_intraday_dip_spike_combined_all_markets.py` | `sweep` (also no arguments); `intraday_dip_spike_combined_all_markets_parameter_sweep.duckdb` | 3 | Futures/perpetual `Strategies/data`, 5m |
| `crash-twap` | `01_crash_twap.py` | Default CLI sweep (`--single-config` for legacy scalar study); `crash_twap_parameter_sweep.duckdb` | 3 | Futures/perpetual `Strategies/data`, 1d |
| `combined-twap` | `01b_combined_twap.py` | Standalone grid; `twap_combined/sweep.duckdb` | 1 | Futures/perpetual `Strategies/data`, 1d |
| `combined-twap-long-short` | `01e_combined_twap_crash_long_spike_short.py` | Standalone grid; `twap_combined_long_short/sweep.duckdb` | 1 | Futures/perpetual `Strategies/data`, 1d |
| `spike-twap` | `01a_spike_twap.py` | Default CLI sweep; `spike_twap/spike_twap_parameter_sweep.duckdb` | 3 | Futures/perpetual `Strategies/data`, 1d |
| `vol-threshold` | `02z_vol_threshold_all_markets.py` | Default CLI sweep; `vol_threshold_all_markets_parameter_sweep.duckdb` | 3 | Futures/perpetual `Strategies/data`, 5m |
| `vol-threshold-directional` | `02z_vol_threshold_directional_all_markets.py` | Default CLI sweep; `vol_threshold_directional_all_markets_parameter_sweep.duckdb` | 3 | Futures/perpetual `Strategies/data`, 5m |
| `high-volatility-short` | `03b_high_volotile_short.py` | Default CLI sweep; `volatility_spike_short_parameter_sweep.duckdb` | 2 | Futures/perpetual `Strategies/data`, 1d |
| `spike-price-short` | `05a_spike_price_short.py` | `sweep` (also no arguments); `spike_price_short/spike_price_short_parameter_sweep_trades.duckdb` | 2 (all markets); 1 (symbol) | Futures/perpetual `Strategies/data`, 1d |

Research source choices can differ from live/simulation sources. For example,
Low Volatility's research CLI uses USD-M Futures REST data, while its live calculation
uses local Futures candles. Record the actual source, not one inferred from
the app label or ticker.

The dashboard supports these existing artifact overrides and methodology IDs:

| App ID | Current methodology version | Research artifact override |
| --- | --- | --- |
| `spikescope` | `spikescope.daily-first-close-hit.v1` | `SPIKE_SWEEP_DB_PATH` |
| `low-volatility` | `past-only-percentile-independent-horizon-overlap-futures-v2` | `LOW_VOLATILITY_SWEEP_DB_PATH` |
| `dip` | `dip-sweep.completed-utc-day-first-touch.v2` | `DIP_SWEEP_DB_PATH` |
| `intraday-spike` | `dip-sweep.completed-utc-day-first-touch.v2` | `INTRADAY_SPIKE_SWEEP_DB_PATH` |
| `intraday-dip-spike-combined` | `dip-sweep.completed-utc-day-first-touch.v2` | `INTRADAY_DIP_SPIKE_COMBINED_SWEEP_DB_PATH` |
| `crash-twap` | `crash-twap-1` (live decision policy `crash-twap.next-open-slice.v1`) | `CRASH_TWAP_SWEEP_DB_PATH` |
| `spike-twap` | `spike-twap-1` | `SPIKE_TWAP_SWEEP_DB_PATH` |
| `vol-threshold` | `dip-sweep.completed-utc-day-first-touch.v2` | `VOL_THRESHOLD_ALL_MARKETS_SWEEP_DB_PATH` |
| `vol-threshold-directional` | `dip-sweep.completed-utc-day-first-touch.v2` | `VOL_THRESHOLD_DIRECTIONAL_SWEEP_DB_PATH` |
| `high-volatility-short` | `past-only-upper-percentile-independent-horizon-overlap-futures-short-v2` | `HIGH_VOLATILITY_SHORT_SWEEP_DB_PATH` |
| `spike-price-short` | `spike-price.daily-first-close-hit.short.v1` | `SPIKE_PRICE_SHORT_SWEEP_DB_PATH` |

Use absolute artifact paths for environment overrides. `create_app` also allows
explicit per-app research paths and live candle roots for isolated tests. Keep
the artifact schema version separate from the methodology version and the
shortlist/live wire schema version. A version identifies a contract, not proof
that historical statistics in every old artifact used the latest methodology.

The original five apps support shortlist publication, a `live` subcommand, and Portfolio simulation. Combined TWAP capabilities are described below.

The five standalone apps expose Overview, Strategy Results, Compare, Raw Trades,
Notes / Shortlist, Signals and paper Portfolio simulation. Generate their artifacts
with the indicated producer, then reload Research; page reads never run a producer.
The all-market results remain pooled. A reviewed parameter group freezes its
evaluated market members as separate exact execution identities; skipped or failed
research histories are not silently added. Review the full selection before
publishing an immutable version. Spike TWAP freezes its benchmark, candidate
universe, replay start and scheduled open-slice settings. Estimated/missing-price
fills and activation-day opens cannot be published for causal simulation.

Signals refresh explicitly queues the shared trusted `engine.study_evaluator live`
worker. Paper simulation evaluates each eligible completed day independently of
Signals refresh. Price Spike Short enters at the first strict hit close (including
a hit before the full rolling window elapses); High Volatility Short enters at the
selected upper-percentile daily close. Threshold Long enters at the qualifying
complete UTC day close; Threshold Directional shorts only when the exact open three
calendar days earlier exceeds that close. The native per-market cooldowns and
scheduled exits apply. Spike TWAP selects positive benchmark events and high
retests, schedules delayed equal-notional opens, and exits after its final slice.
Paper lots use the existing side-aware 100 USDT allocation and 0.1% per-fill fee
policy, not leverage, funding or actual orders. `create_app(standalone_research_paths=
{app_id: path}, standalone_candle_data_paths={app_id: root})` overrides inputs for
isolated workspaces; default daily and 5m roots follow the configured common
Futures and Dip roots respectively.

### All-market Intraday Dip

[02e_intraday_dip_all_markets.py](../02e_intraday_dip_all_markets.py) is a separate
research copy of Intraday Dip. One strategy is one threshold/horizon parameter
set across all distinct batch symbols. Configure its independent `Sweep` settings
and run from the repository root:

```powershell
python "regime research/hades/02e_intraday_dip_all_markets.py"
```

The default universe is the union of symbols in `batches.db`; `SYMBOL` optionally
restricts that universe. Entry, exit and inclusive cooldown rules remain local
to each market. Concurrent positions across markets are allowed, with the same
`TRADE_NOTIONAL` allocated to each signal. `MIN_CLOSED_TRADES` applies to the
pooled closed trades; individual low-count markets still contribute.

The independent output is
`regime research/output/intraday_drop_all_markets_parameter_sweep.duckdb`, plus
a same-named `.csv` and a console performance table. Query `market_group_results`
for one row per parameter string, including market coverage, candidate/selected/
suppressed/closed/pending/missing-exit counts, mean/median/min/max return, sample
standard deviation, win rate, spent capital, proceeds, gross PnL/ROI and MAE.
Distribution statistics use individual closed trades, so markets with more
trades contribute proportionally. Pending and missing exits carry no return.
These are gross trade statistics with no fees or slippage and no portfolio
compounding or shared capital constraint.

All parameter sets remain visible. `eligible` identifies groups meeting the
pooled trade minimum; `evaluation_status` distinguishes insufficient samples
and unavailable histories. `coverage_status` and market issue counts expose
incomplete coverage. `market_group_members` maps each group to its symbol-level
evaluations, and `market_group_trades` preserves each trade's real symbol along
with its group ID and parameter string. The original symbol evidence tables
remain available for auditing. This copy is a standalone research tool with no
live command; its grouped views and CSV are the performance outputs.

### All-market Intraday Dip + Spike

[02f_intraday_dip_spike_combined_all_markets.py](../02f_intraday_dip_spike_combined_all_markets.py)
is the corresponding standalone copy of the combined study. Run it from the
repository root:

```powershell
python "regime research/hades/02f_intraday_dip_spike_combined_all_markets.py"
```

Each threshold/horizon parameter string pools both dip and spike trades across
all batch markets. The earliest first touch wins within each market, with dip
priority for a same-bar tie. Both signal types share that market's inclusive
cooldown through the scheduled exit day. Different markets can hold positions
at the same time. Its independent `MIN_CLOSED_TRADES` applies to pooled completed
trades after this selection, including low-count markets.

Outputs are `intraday_dip_spike_combined_all_markets_parameter_sweep.duckdb`
and a same-named `.csv` under `regime research/output/`, plus the console table.
The grouped views, performance metrics, eligibility and coverage fields follow
the all-market Dip contract above. Trades and candidate audits also retain
`trigger_type`, `first_touch_low` and `first_touch_high` evidence. The metrics
combine both triggers within one strategy and use gross individual trade
returns without portfolio compounding or a shared capital constraint. This
research copy has no live command.

### All-market Volatility Threshold studies

The long, directional and short volatility producers also have independent
`02z_vol_threshold*_all_markets.py` copies. They pool all batch markets by
threshold, horizon, signal mode and crossing setting, applying the trade minimum
to the group. Each writes separate DuckDB/CSV outputs and a console performance
table. See [Volatility threshold variations](VOL_THRESHOLD_VARIANTS.md#all-market-copies)
for script links, commands, output filenames and the grouping contract.

### Intraday Spike and Intraday Dip + Spike

Run `02f_intraday_dip_spike_combined_all_markets.py` from Hades to generate the
combined artifact. Intraday Spike continues to read existing standalone spike
artifacts; it cannot substitute a combined artifact for a pure spike study.
Open **Research → Intraday Spike** or
**Research → Intraday Dip + Spike** for Overview, Strategy Results, Compare,
Raw Trades and Notes / Shortlist, including detail charts and candidate audits.
The normal result minimums still apply; lower them to inspect small samples.
Review identities as Shortlisted, then publish the whole reviewed batch on
Notes / Shortlist. Portfolio simulation captures eligible new occurrences from
the active publication. Intraday Dip + Spike also exposes Signals through the shared
Dip evaluator; the historical-only Intraday Spike app remains simulation-only.

Both strategies enter long at the exact first-touch threshold, use complete
288-bar UTC days from Futures 5m candles, and exit at the configured forward
day's close. The combined strategy chooses the earliest dip or spike, prefers
the dip on a same-bar tie, and blocks both types through the scheduled exit
day inclusive. Its audit retains both selected and suppressed candidates.
Missing or incomplete source days remain unavailable; missing exit prices
remain pending. Portfolio fees follow the existing simulation policy; research
returns remain gross and exclude fees and slippage.

Explicit factory overrides are `intraday_spike_research_path` and
`intraday_combined_research_path`. `intraday_candle_data_paths` can map either
app ID to an isolated Futures candle root; otherwise the configured Dip candle
root is used, with restored bindings taking precedence over defaults.
Research, annotations, immutable manifests, occurrence identities and completed
trade-history tables are owned separately by each app. Existing portfolio plans
and fills retain their saved policy and identities when schema 15 is applied.

Crash TWAP prints the top 10 parameter strategies after a research run, including
`--single-config`. Each strategy is one complete combination of benchmark and
parameter settings. Ranking is by descending mean return across all completed
trades, then median return and completed-trade count (descending), then parameter
ID (ascending) for ties. The console shows the settings, candidate/fill/closed-trade
counts, mean and median trade return, win rate, sample standard deviation, best
and worst return, MAE, and fill and completion rates. Pending or missing exits
are excluded from return statistics and still reflected in completion rates.
These are historical, before-cost trade-level metrics, not compounded portfolio
returns; rankings from incomplete sweeps are provisional.

The sweep keeps configurations grouped by their shared crash/retest inputs and
schedules larger estimated candidate workloads first to reduce the idle-worker
tail. Worker count is still set by `--workers` (default 20); when
`--duckdb-worker-threads` is omitted, the per-worker thread budget is the available
logical CPU count divided by the active worker count, capped at five and at least
one. An explicit thread setting overrides this budget. Physical entry outcomes
are cached only within the frozen task input; trade/fill identities and allocation
remain configuration-specific. Merge commits are batched by worker artifact,
with NULL-safe shared evidence checks and the existing full validation retained.
The console reports input, evaluation, merge, and validation/publication timings.

### Standalone Spike TWAP counterpart

`01a_spike_twap.py` is a historical-only, long-entry counterpart of Crash TWAP.
It uses the same completed daily Futures candles, batch universe, volume ranking,
breadth/admission timing, entry slices, exit horizons and aggregation. The two
directional conditions are reversed: a benchmark triggers on a rolling return
at or above the positive threshold (default sweep +25%, +35%, +50%); an altcoin
retests when its first subsequent daily high reaches the spike-window maximum
high multiplied by `(1 - retest_tolerance)`. The trigger day itself does not
count toward retest breadth. Long entry and exit accounting are unchanged.

```powershell
python "regime research/hades/01a_spike_twap.py"
python "regime research/hades/01a_spike_twap.py" --single-config --spike-threshold 0.25 --spike-window-days 30
```

The default output is `spike_twap/spike_twap_parameter_sweep.duckdb` under the
research output directory; scalar CSVs are isolated in the same subdirectory.
The artifact uses schema 3 with methodology `spike-twap-1` and distinct spike
parameter/config/event and trade identities. For comparison with Crash TWAP,
historical tables and columns retain their existing `crash_*` names. In the
spike artifact, `alt_crash_low` and `alt_crash_low_date` store the spike-window
high and its date, not a low. The manifest records this mapping. The dashboard
registers it separately as Spike TWAP, with its own Signals and Portfolio publication.

### Integrated independent Combined TWAP

Run from the repository root:

```powershell
python "regime research/hades/01b_combined_twap.py"
python "regime research/hades/01e_combined_twap_crash_long_spike_short.py"
```

The first enters long on both signal types; the second enters long after a
crash and short after a spike. Neither imports either directional producer nor
reads its sweep artifact. Both read local completed Futures daily candles and
the distinct batch universe. Their methodology IDs are
`combined-twap-causal-scheduled-v1` and
`combined-twap-long-short-causal-scheduled-v1`. The default grid mirrors the
Crash/Spike threshold magnitudes. The independent core caches trigger, rank,
extreme, retest, entry-price and MAE work; `--workers 1` is the serial default
(1–20 supported). Output rows are written in bounded, typed column batches to the
staged DuckDB artifact, which is still fully validated before publication.
Progress is reported on stderr, including parameter count, throughput, elapsed
time, estimated remaining sweep time and finalization stages. Stdout remains
the final JSON receipt; the estimate excludes final aggregation and validation.

For a small offline run, supply `--start-date`, `--end-date`, `--benchmarks`,
`--data-dir`, `--batches-db`, and scalar or comma-separated values for
`--event-window-days`, `--threshold`, `--volume-top-n`, `--retest-window-days`,
`--retest-tolerance`, `--breadth-threshold`, `--admission-days`,
`--entry-delay-days`, `--entry-split-days`, and `--horizon-days`.
Use `--artifact-path` or `--output-dir` to isolate a generation. New outputs
use Research contract v1 and the complete requested grid, including zero-event
parameters. Results initially filter to 100 closed trades, not a publication
restriction. Missing entry slices do not discard acquired slices; missing exit
observations remain open. Returns and MAE are gross, with uncapped shorts.
A basket is reserved inclusively through the admission window and the latest
scheduled candidate exit, independent of the availability of execution prices.
This is a new methodology, not a rewrite of the historical replay artifacts.

Open either app in Hades Research; review and explicitly publish a shortlist,
then refresh its Signals page or start the paper Portfolio. Published parameters
freeze the candidate universe and replay start. Portfolio captures only newly
activated eligible candidates, even with delayed opens. Short entries sell and
exits buy to cover using the same per-candidate 100 USDT allocation. The existing
five apps and Research Lab retain their former policies and artifacts.

The separate Research Lab also invokes these independent producers and imports
their completed native sweep artifacts. Historical combined replay archives
remain readable in the Lab, but the old source-artifact-based experiment
definitions are retired. Edit an old definition to select one of the two
standalone strategies and a new parameter grid before running again. Existing
results, shortlists and notes are preserved; the standalone methodology is not
treated as a like-for-like continuation of the old replay.

### Native output and identifiers

Low Volatility and High Volatility Short publish a sweep DuckDB and consolidated JSON. Dip publishes a sweep DuckDB. Crash TWAP and SpikeScope retain standalone study exports. The deprecated standalone CSV viewer is archived in [Depreciated/trade_viewer](../../../Depreciated/trade_viewer/) for legacy CSV exports. Fair Value’s standalone report reads its publication bundle.

Stored IDs may differ from public parameter keys. Low Volatility and its upper-tail variant store the 20-character digests of trade, run, source-event and parameter-trade IDs. SpikeScope retains both digests of a composite parameter-trade ID. Dip compacts corresponding parameter and event references. Crash TWAP retains its public parameter, configuration and event keys. Fair Value reconstructs prefixed IDs in its compatibility views. Preserve the matching references when reading existing artifacts. [Compact output tests](../dashboard/tests/test_research_compact_outputs.py)

## Market eligibility

### Low and High Volatility USD-M Futures

The volatility producers use local completed Binance USD-M Futures daily candles, with
eligibility restricted to distinct historical `batch_top_symbols` in the crypto
`batches.db` that also have stored local Futures USDT daily candles. Batch
dates do not restrict the researched price history. Missing Futures history is
skipped without downloading that market. `--batches-db` and `--data-dir` select
the membership database and eligibility candle store. An explicit `--symbol`
must be a batch member; a missing-history symbol is skipped without replacing
existing outputs when no market is eligible. A custom exchangeInfo endpoint
can further narrow the intersection, never expand it. The DuckDB and JSON
companion record the resolved universe and skips.
Low Volatility takes long positions after a lower-tail signal. Its live CLI and
the dashboard's Low Volatility simulation read the local Futures store
(`Strategies/data` or the configured Futures candle root).

High Volatility Short selects days at or above the past-only percentile cutoff
(defaults 97, 95, 90 and 85). It sells at the signal close and buys back at the
scheduled exit close. Gross return and the unconditional baseline use
`100 * (1 - exit_close / entry_close)`. Adverse excursion uses daily highs after
entry through exit and can exceed a 100% loss. The study publishes
`volatility_spike_short_parameter_sweep.duckdb` and a JSON companion. [High Volatility Short producer](../03b_high_volotile_short.py)

Archived High Volatility Long artifacts use the same upper-tail signals with long
returns. Archived directional artifacts use the upper tail for High Volatility
and the lower tail for Low Volatility. They compare the signal close with the
open exactly three calendar days earlier. A higher reference open selects a
short position. A lower or equal open selects a long position. A missing
reference open excludes the signal before overlap selection. The saved
reference date, price and side identify the decision. [Shared volatility methodology](../core/volatility_study.py)

Low and High Volatility pool all markets into one strategy parameter per volatility
window, minimum prior-history windows, percentile threshold and forward horizon.
Signal selection and overlap suppression remain independent by symbol. The
41-closed-trade minimum applies to the pooled Low Volatility parameter, while
High Volatility retains its zero minimum; symbol evidence is
never discarded for failing the group minimum. The DuckDB exposes
`market_groups`, `market_group_members`, `market_group_trades` and
`market_group_results`, with coverage and eligibility; the JSON companion
includes the group results, and Low Volatility also reports pooled metrics in a CSV.
Research Lab discovers only the current Low Volatility and High Volatility Short
outputs. Previously archived high-volatility long and directional studies remain readable,
but their output files are no longer discovered.
The dashboard's symbol-level
evidence and live evaluation retain their existing logic.

From the repository root, regenerate Futures results with:

```powershell
python "regime research/hades/03_low_volatile.py"
python "regime research/hades/03b_high_volotile_short.py"
```

For existing Spot publications and lots, follow the [Spot-to-Futures cutover](#spot-to-futures-cutover).

## Market history index

Run from the repository root after the Binance price-history downloaders update the local stores:

```powershell
python "regime research/hades/core/build_usdt_price_history_markets.py"
```

This refreshes `regime research/hades/core/usdt_price_history_markets.json` from the completed DuckDB databases under `Strategies/data/duckdb` (USD-M Futures) and `Strategies/data/spot/duckdb` (Spot). The script reads the per-symbol candle index, includes symbols with at least one stored candle, and retains delisted symbols with history. It does not contact Binance. A failed read leaves the previous JSON file intact.

`markets.spot` and `markets.futures` each map a USDT symbol to the intervals available for that market. The `sources` section records the roots and intervals scanned, and `generated_at_utc` records when the snapshot was built. The file is a history inventory, not a list of currently tradable markets. Regenerate it when the candle stores change.

```python
import json
from pathlib import Path

path = Path("regime research/hades/core/usdt_price_history_markets.json")
snapshot = json.loads(path.read_text(encoding="utf-8"))
spot_symbols = list(snapshot["markets"]["spot"])
futures_1d_symbols = [
    symbol for symbol, intervals in snapshot["markets"]["futures"].items()
    if "1d" in intervals
]
```

Use `--futures-data-dir`, `--spot-data-dir`, and `--output` to index other local candle stores or choose another JSON destination.

### Research script defaults

The two Dip sweeps run independently and write different DuckDB files. Edit the
`Sweep` settings in [intraday-drop all markets](../02e_intraday_dip_all_markets.py) or
[vol-threshold](../02z_vol_threshold.py); only the volatility script has signal
mode and crossing options. Both use the distinct `batch_top_symbols.symbol`
union across all batches and snapshots in the repository's crypto `batches.db`
(editable `BATCHES_DB` setting), including with a custom candle root. An explicit
`SYMBOL` must belong to that union and have stored 5-minute candles. The
all-symbol sweep records batch members without usable history as skipped;
membership does not restrict candle date ranges. The pooled dip producer is
research-only; the volatility script's `live` command requires a shortlist for
that analysis. The shared
[live evaluator](../core/dip_study.py) also accepts legacy mixed shortlists.
The Research Lab can import both outputs and the historical combined artifact
`intraday_dip_parameter_sweep.duckdb`. The dashboard reads one artifact at a
time; set `DIP_SWEEP_DB_PATH` to select one explicitly. Without an override it
prefers the all-market intraday-drop artifact, then the historical symbol-level
drop artifact, then volatility threshold, then the legacy mixed file. Combined
Dip + Spike similarly prefers the new all-market artifact and falls back to its
historical symbol-level output. The dashboard keeps per-symbol results and
shortlist identities using the retained native evidence tables; Research Lab
uses the pooled group views as distinct experiments.

Dip retains research parameter results only when at least `MIN_CLOSED_TRADES` (default 41) selected trades have completed exits, after overlap suppression. Rejected combinations are recorded as skipped evaluations without result, trade or candidate audit rows. Set the minimum to `0` to retain all evaluated combinations. Live evaluation is unchanged.

SpikeScope's database-backed sweep and study use the distinct `batch_top_symbols.symbol` union across all batches and snapshots in the repository's crypto `batches.db`. Use `--batches-db` to override membership, including when using a custom candle root. An explicit database-backed `--symbol` must belong to that union. Batch members without usable daily candles are reported as skipped in all-symbol runs; membership does not restrict candle date ranges. Explicit CSV/Parquet studies and published-shortlist live evaluation are unchanged.

The standalone [short Spike Price study](../05a_spike_price_short.py) shares SpikeScope's upward spike trigger, parameter grid, batch universe, per-symbol overlap rules, and all-market pooling. It sells at the same target-hit close and buys back at the scheduled forward-day close. Gross short return is `100 * (1 - exit_close / entry_close)`; the legacy forward `price_change_*` columns express direction-adjusted gross changes, while trigger-window prices and dates remain unchanged. MAE uses daily highs after entry through exit, and missing extremes leave MAE unavailable. Pending exits remain open with no realized return. The standalone short study has a distinct methodology and canonical trade identity; its default sweep JSON, trades DuckDB and study CSVs are under `regime research/output/spike_price_short`. Run `python "regime research/hades/05a_spike_price_short.py"` for the pooled sweep, or use `study` for the original single-configuration workflow. It does not publish to the long-only dashboard/live contract, and fees, funding, leverage and liquidation are not modeled.

The all-symbol sweep's pooled strategy grain is window, target threshold and
forward horizon. All selected market trades contribute before the existing
return qualification thresholds are applied. `market_group_results` and the
JSON counterpart contain the full grid with qualification flags and the Lab
opens those pooled sets. `parameter_results` and `parameter_trades` preserve
unfiltered symbol evidence; the original `qualifying_trades` interface remains
available for the dashboard's historical symbol-specific workflows.

The standalone FV06 CUSUM and FV09 Uptick scripts use Futures `1d` for the default candle root and enumerate local USDT daily symbols for a custom root. The main Fair Value study uses the crypto batch symbol union, including when a custom candle root is supplied. [Fair Value source selection](../aa_fair_value.py)

For the batch and local-history rules used by both volatility variants, see [market eligibility](#market-eligibility). An explicit exchange-info or custom Binance API URL can narrow the volatility producers’ eligible set to active USDT perpetuals.

Crash TWAP (`01_crash_twap.py`) also selects its research altcoin universe from the distinct `batch_top_symbols.symbol` values across all batches and snapshots in the repository's `batches.db`. `--batches-db` overrides the membership database. New research always uses the complete batch universe, excluding configured benchmarks but not automatically excluding stablecoins; explicit `--exclude-symbols` or saved configuration exclusions are still supported. Benchmark candles are loaded independently, and batch symbols without daily candles are reported as skipped. Batch membership selects symbols, not historical date ranges. Live evaluation continues using the universe frozen in the published shortlist.

## Low Volatility API

The `/api/research/low-volatility` routes read a completed Low Volatility sweep from the configured DuckDB artifact. Version 1 and 2 artifacts are supported. Research rows and candles are never written by dashboard requests. Review notes and comparisons live in the dashboard's app- and mode-scoped SQLite store.

### Artifact and identity

An exact parameter token is `SYMBOL|volatility_window_days|minimum_prior_history_windows|percentile_threshold_pct|forward_horizon_days`. Use the `parameter_token` supplied by the API to retain full threshold precision. A shortened legacy token is resolved only when it identifies one stored parameter. The optional JSON companion is checked for freshness by `/quality`, but is never used as a research source.

`GET /quality` reports `state` (`ready`, `artifact_missing`, `artifact_incomplete`, `artifact_incompatible`, `artifact_replaced`, or `artifact_unavailable`), compatibility, provenance, and reconciliation checks. Research endpoints return 503 with an explicit reason when the artifact cannot be read, and 404 for a missing exact identity. A generation change detected while assembling a multi-query response returns 503 and asks the client to retry.

### Results and detail

`GET /results` accepts `symbol`, `window`, `prior`, `percentile`, and `horizon` as exact identity filters. Optional inclusive minimums are `min_completed`, `min_mean`, `min_median`, `min_worst`, and `min_excess`. No minimum is active by default. A NULL metric never satisfies a metric minimum; unfiltered results include zero-event rows. `review_state` and `tag` filter app-local review metadata. `page` starts at 1; `page_size` defaults to 50 and is capped at 100.

Result sort names are `symbol`, `window`, `prior`, `percentile`, `horizon`, `sample` (alias `completed`), `candidate`, `suppressed`, `selected`, `unavailable`, `immature`, `missing_exit_candle`, `baseline_sample`, `mean`, `recalculated_mean`, `median`, `worst`, `best`, `stddev`, `win_rate`, `baseline`, `excess`, and `review_status`. `direction` is `asc` or `desc`. Results use the exact identity as a stable tie breaker. Malformed values return 400.

`GET /detail/{token}` returns the stored summary and independently recalculated closed-trade statistics, plus coverage, ranked-day baseline evidence, selection evidence, best/worst/recent closed trades, a return distribution, and a completed-event timeline. Timeline points are ordered by exit date, entry date, then parameter trade ID, so realized outcomes appear on exit dates. `rolling_mean_return_pct` uses up to the ten available completed events ending at each point, including short initial samples. The compounded series is a **hypothetical sequential research-event curve** using gross returns without costs or portfolio sizing; `event_drawdown_pct` is measured only at those event points. It is not account equity or intratrade drawdown. The timeline is capped at 10,000 events and declares `timeline_truncated`; stored/recalculated headline statistics still use the full exact-identity sample.

`GET /neighborhood/{token}?fixed=horizon&metric=mean_return_pct` holds the selected symbol and prior-history setting fixed. `fixed` is one of `window`, `percentile`, or `horizon`; the other two dimensions vary over requested grid values. The metric is one of the stored result statistics or `completed_count`. Each of at most 2,500 cells is labeled `evaluated`, `evaluated_zero_event`, `skipped`, or `unevaluated`, with completed and unavailable counts where evaluated. `GET /cross-symbol/{token}` holds all four non-symbol parameters fixed and reports each requested symbol, up to 5,000 symbols, including evaluated, zero-event, skipped, failed, and unevaluated statuses.

### Trades and candles

`GET /trades` supports the five identity filters, `status`, `outcome`, `entry_from`, `entry_to`, `exit_from`, `exit_to`, `expected_exit_from`, `expected_exit_to`, `return_min`, `return_max`, `exit_reason`, and exact `trade_id`. Date boundaries and return boundaries are inclusive. Dates use `YYYY-MM-DD`; return filters exclude open outcomes with NULL returns. Sort by `entry`, `exit`, `expected_exit`, `return`, `symbol`, `status`, or `outcome`, with stable parameter trade ID ties. `GET /trade/{parameter_trade_id}` returns the stored canonical row and marks fields unavailable in version 1 artifacts. Expected and actual exits remain separate.

`GET /trade-viewer/{token}` returns exact-identity transactions and declares its 5,000-row display cap. Headline completed/open counts come from the full result, not the viewer list. `GET /trade-viewer/{token}/candles?start=...&end=...&timeframe=1d` accepts Unix seconds and uses only daily candles stored in this artifact. Requests are capped at 2,000 returned candles and a 100-year range. Long ranges are grouped into consecutive UTC day buckets; `actual_timeframe`, `bucket_days`, and `aggregated` disclose the grouping. No outside candle store or download is used.

### Exports and reviews

`GET /export/results` and `GET /export/trades` accept the same filters and ordering as their respective lists, plus `format=csv|json`. Exports always start from the first matching row regardless of the displayed `page`; the cap is 10,000 rows. JSON declares `total_matching`, `exported_rows`, `truncated`, active filters, and `source_artifact` provenance. Rows include the exact parameter token and artifact generation fields. CSV includes the same row fields and keeps formula escaping. Both formats set `X-Export-Total-Matching`, `X-Exported-Rows`, `X-Export-Truncated`, `X-Export-Limit`, and artifact headers. Nonfinite JSON numbers are emitted as null.

`GET/POST /annotation/{token}` and `POST /comparison` use only app-local review storage. Annotation states are `candidate`, `reviewing`, `shortlisted`, and `rejected`; writes require the expected version for optimistic concurrency. Review metadata stores the supporting artifact's generation time, methodology version, and version 2 sweep ID. Reads report `artifact_status`: `current`, `artifact_changed`, `identity_missing`, or an artifact availability state. The Notes page retains saved notes and comparisons even when the research artifact is missing. Existing notes can still be edited with optimistic concurrency when their research identity is unavailable; their original artifact provenance is retained. Creating a new note still requires a current identity.

### Whole-batch shortlist publication

The existing Notes route is labeled **Notes / Shortlist**. It shows the filter-independent Shortlisted batch beside saved review notes, exact five-field identities, validation issues, changed-review counts, active and last-published state, saved versions, archived datasets and batch-review receipts. A focused confirmation submits the displayed batch fingerprint and expected active pointer; publication never starts live evaluation. A separate confirmation moves missing saved identities to Candidate while retaining notes, other tags and provenance. If the current research artifact is unavailable, saved notes and publication history stay readable while source-dependent actions are disabled.

`GET /shortlists/batch` previews every saved Shortlisted Low Volatility annotation, across all Notes pages and independently of display filters. It reports the exact five-field parameter rows, per-row problems, distinct parameter and market counts, added/removed/retained identities, changed-review count, source artifact provenance, a batch fingerprint, expected active-pointer fingerprint, publication eligibility, repeat-publication status, and saved version status. The maximum is 10,000 parameters. Presence is checked against `parameter_results`, including rows with zero selected events. Publication requires a compatible completed schema 1 or 2 artifact and supported forward horizons (15, 30, 45, 60, 90, 180, or 360 days). Invalid, ambiguous, missing, or unavailable identities block the entire batch. Confirming a batch acknowledges older individual reviews without changing their note, provenance, version, or sweep ID.

`POST /shortlists/batch/publish` accepts the preview's `batch_id` and `expected_pointer` as JSON. It revalidates the complete batch inside the SQLite writer reservation, archives DuckDB bytes under the saved source SHA-256 identity, saves an immutable manifest and review receipt, and activates the version only after the source and pointer still match. A conflict leaves the previous active publication in place. This is an indicator shortlist; publication creates no executable trading contract. `POST /shortlists/deactivate` accepts `{}` and clears activation while retaining prior versions and history. These writes require the dashboard's same-origin and CSRF headers and cookie.

`GET /shortlists/versions/{version}` returns a saved manifest. Add `/artifact` to download its archived DuckDB snapshot, or `/review` to read its validated batch receipt. The requested version is a 64-character lowercase SHA-256 identifier; callers cannot supply an archive path. Saved status and history remain available from the batch preview and Notes view when the current research artifact is unavailable. In that state, publication is disabled.

`GET /annotations/missing` previews all saved Low Volatility annotations absent from the current compatible artifact and returns a `snapshot_id`. `POST /annotations/mark-missing` accepts that ID and atomically moves absent rows to Candidate with the `Missing from current artifact` tag. Notes, other tags, and review provenance are retained. Already-correct rows are skipped. An unavailable artifact cannot establish absence; concurrent annotation or artifact changes and tag-limit violations roll back the group.

### Live indicator jobs

`POST /api/live/low-volatility/refresh` accepts a `request_key`, resolves the active immutable shortlist once, and queues its version for the dashboard's shared calculation slot. The server runs the trusted `03_low_volatile.py live` evaluator with its configured Futures candle root; requests cannot choose a command, script, manifest path, or candle directory. Configure that root with `dashboard/launch.py start --mode demo --low-volatility-data-dir <futures-root>` (or `create_app(..., low_volatility_candle_data_path=...)`). It defaults to `Strategies/data` or the configured common Futures candle root and is also the source for this app's candle freshness summary.

`GET /api/live/low-volatility/status`, `/runs/{job_id}`, `/runs/{job_id}/snapshot`, and `/snapshot/current` read app- and mode-owned job state and validated snapshots. `POST /runs/{job_id}/cancel` requests cancellation. Refresh and cancel require same-origin and CSRF protections. A complete, exact-coverage snapshot becomes current only while its queued shortlist version remains active. Failed, partial, cancelled, stale, or superseded runs retain history without replacing the last good current snapshot. The `/live/low-volatility` page and `/api/live/summary` report signal, operation, active-version, completed-candle, and Futures source freshness separately; only fresh, available BUY parameter identities contribute to actionable counts.

### Live application view and exports

`GET /live/low-volatility` is a read-only live indicator page for the active published universe. It shows the required and evaluated completed UTC candle dates, independent Futures source freshness, current job and cancellation, exact five-field parameter rows, explanatory volatility evidence, publication provenance, and immutable job history. A `BUY` means the latest completed-day research event was selected for that exact horizon; it does not describe an open position or filled trade. Prior-history minimum counts are shown as an eligibility requirement, separate from the expanding-history rank and its observed count. An unavailable or missing current research artifact disables only research detail links; saved publication and live evidence remain readable.

`GET /api/live/low-volatility/view` returns the typed app-scoped projection, and `/section` returns its HTML fragment for read-only polling. Both accept `q` (symbol substring, at most 80 characters), `state`, `reason`, `window`, `prior`, `percentile`, `horizon`, `sort`, `page`, and `page_size` (1–100). `window` is at least 2, `prior` is at least 1, and `percentile` is finite in [0, 100]. Page numbering starts at 1. `GET /history` provides newest-first bounded job history with `page` and `page_size` (at most 50). The page keeps stale, inactive-version, not-evaluated, unavailable, partial/failure and complete zero-BUY contexts separate. Only results from a complete validated snapshot for the active version and required completed day contribute to actionable counts.

`GET /api/live/low-volatility/export?format=json|csv` applies the same filters and ordering but exports **all matching identities**, independent of the visible page. Each row contains the five fields, lossless token, app/mode/version and source provenance, freshness, state, reason, research availability and unmodified evidence. JSON preserves unknown values as `null`; CSV leaves them blank and escapes text that spreadsheet programs could treat as formulas. Exporting, navigating and polling never evaluate or download candles. Only the explicit protected refresh endpoint queues work.

### Spot-to-Futures cutover

The current methodology is `past-only-percentile-independent-horizon-overlap-futures-v2`; earlier `past-only-percentile-independent-horizon-overlap-v1` artifacts, manifests and snapshots remain readable as historical Spot evidence. Refreshing a legacy active shortlist returns HTTP 409, historical BUY counts remain non-actionable, and the batch publisher requires a completed Futures artifact with Futures trade market IDs and re-reviewed parameter annotations. New Futures live results use the configured local Futures store. The live view source field is `futures_source`; JSON/CSV exports use `futures_source_state` and `futures_source_latest_candle_date` (JSON export schema 2).

Publishing the new shortlist changes only future Low Volatility simulation membership and saved capture source. Even identical parameter keys are retired and re-admitted under the new methodology, so old Spot decisions cannot be reused as Futures decisions. Previously captured Spot lots, plans, provenance and original price queries are retained; the market updater also includes distinct original Spot roots with outstanding positions. Historical tracker previews retain the market of their stored snapshot. A custom Futures root must not reuse a Spot source root.

## Fair Value

From Hades, use `python core/fair_value_report.py --input-dir <publication>` for the standard HTML report or `python core/fair_value_report.py --distribution --input-dir <publication>` for the distribution report. For legacy standalone CSV transaction exports, the deprecated viewer can still be launched from the repository root with `python "Depreciated/trade_viewer/trade_viewer_server.py" --open` or its adjacent batch launcher.

The Fair Value study now evaluates only FV01, FV02, FV03 and FV05 (FV01 and
FV02 enabled by default). FV05 qualifies its reference using at least 20% modal
occupancy of daily typical prices in a 30-day window, without FV02's price-range
or midpoint-shift conditions. Every main fair-value run evaluates all 15
non-empty indicator subsets at the configured variants (six pairs, four triples,
one four-way rule and the four individual indicators), plus the other solo
variants and the original controls. Each multi-indicator subset is compared
against all four configured-variant solo studies on common eligible dates.
The main study's local trading universe is limited to the distinct symbols
in the repository's crypto `batches.db` (`batch_top_symbols` across every
batch and snapshot, regardless of batch dates). `--symbol` may only narrow
this union; `--batches-db` allows an isolated alternative crypto database.
FV04, FV07 and FV08 are retired. The CUSUM and uptick
methods have independent backtesting entry points and output roots:

| Producer | Default output directory under `regime research/output/` |
| --- | --- |
| `aa_fair_value.py` | `fair_value_research/` |
| `ab_fv06_cusum.py` | `fv06_cusum_research/` |
| `ac_fv09_uptick.py` | `fv09_uptick_research/` |

All three accept `--synthetic --horizons 15 --fixed-exits-only --workers 1`
for an offline smoke run or `--symbol BTCUSDT` for a single historical market.
Each producer has its own editable `HORIZONS` tuple (currently 30, 60, 90,
180 days); a JSON configuration or the `--horizons` flag can override it.
The standalone FV06 and FV09 runs include the full event-study, fixed,
reference-recovery and risk-exit simulations and one-position replay.
The existing nine-candidate publications are retained
as historical evidence; new runs use the revised methodology identity.

Fair Value publication reconciles physical row counts without expanding the
logical evidence views. If publication stops after all symbols, aggregates,
coverage and configuration tables have been staged, but before database
metadata and indexes are created, recover the closed staged database with:

```powershell
python "regime research/hades/core/recover_fair_value.py" "regime research/output/fair_value_research/failed-<generation>.json"
```

Recovery verifies the diagnostic, coverage, row grids, decision totals and
stored evidence, then finalizes a separate copy and publishes it. The failed
database and diagnostic are retained; an incomplete study is not recoverable
by this command.

## Fair Value methodology follow-up

The October 2026 audit evaluated the nine-candidate predecessor. Its Low Volatility control applied the then-Spot formula to Futures candles. Common-date reporting does not gate admission. Revalidate these questions against the current split producers.


1. Define and archive point-in-time Futures membership, lifecycle identity, and candle versions. Compare dated symbol sets and repair histories; then regenerate **all historical candidate, signal, event, execution, aggregate, and report artifacts** under the corrected universe. This is necessary before using historical performance to rank settings.
2. Declare an executable order contract for the next-open condition, model latency/fills and nonzero plausible costs, and rerun **fills, exits, one-position replay, executable summaries, comparisons, and reports**. Preserve event-mark outcomes as descriptive diagnostics.
3. Publish attempt-level denominators, censoring sensitivity, and a common follow-up cutoff alongside completed-only means; regenerate **summaries, aggregate intervals, dashboard/offline reports**. Keep missing exits and no-fills explicit.
4. Record parameter proposal dates and predeclared selection criteria. Evaluate a genuinely untouched later period or run a prospective shadow study. Recompute uncertainty with the chosen selection process and overlap structure; do not interpret the current held-out label as proof of blinding.
5. When changing the methodology, rerun the isolated research, storage, streaming, reporting and dashboard suites, including chronological and perturbation cases. The [dashboard handbook](DASHBOARD.md#verification) lists the current test environment.

## BTC ATR and altcoin response

The standalone producer is implemented in `06_btc_alt_atr.py`. No Hades dashboard,
shortlist store, background job, market updater or simulator integration is
provided by this phase. The BTC trigger is global; altcoin observations describe
responses, not separate BTC signals or executed orders. Version 2 introduced
canonical hypothetical long trades; version 3 restricts altcoin responses and
trades to dated batch membership at the BTC signal.

The companion `06a_btc_alt_atr_bottom.py` uses the same research design but
ranks BTC raw ATR from lowest to highest (rank = 1 + count of strictly lower
readings). It selects the bottom N of the complete rolling lookback, including
the current candle, with ties qualifying and zero ATR excluded as in the
original study. Signals are still long altcoin observations, not shorts.
Run it with the same default grid, or specify `--bottom-count` instead of
`--top-count`:

```powershell
python "regime research/hades/06a_btc_alt_atr_bottom.py" sweep
python "regime research/hades/06a_btc_alt_atr_bottom.py" sweep --bottom-count 10 --lookback 180
```

The low-ATR study writes `btc_atr_alt_bottom_parameter_sweep.duckdb` and its
JSON companion (legacy CSV stems use `bottom` rather than `top`). It shares
the schema, carrying the count as the existing `top_count` field, but uses
methodology `btc-atr-alt.raw-atr-bottom-rank-independent-horizons.v1` and
strategy ID `btc_atr_alt_bottom` for distinct identities. Shortlist and live
evaluation derive the rank direction from the archived methodology. Both
studies can coexist in Research Lab.

The short-only counterparts `06b_btc_alt_atr_short.py` (high ATR) and
`06c_btc_alt_atr_bottom_short.py` (low ATR) preserve their respective
BTC candidate dates, overlap rules, batch eligibility and scheduled exits.
They sell at the signal-day close and buy to close at the horizon-day close,
with gross return `100 * (1 - exit_price / entry_price)`. MAE uses highs
from the day after entry through exit, including the exit price; adverse
movement can exceed 100%. Missing paths leave MAE undefined. Pending or
missing endpoint observations remain open. ATR and `alt_close`/`btc_close`
diagnostics remain underlying price changes, not strategy returns; the pooled
strategy return metrics and ranking use the actual short return. There is no
leverage, liquidation, fees or funding simulation.

```powershell
python "regime research/hades/06b_btc_alt_atr_short.py" sweep
python "regime research/hades/06c_btc_alt_atr_bottom_short.py" sweep
```

Each publishes a distinct `btc_atr_alt_short_parameter_sweep.duckdb` or
`btc_atr_alt_bottom_short_parameter_sweep.duckdb` plus JSON companion,
using separate methodology/strategy identities; legacy CSV stems include
`_short`. The short scripts accept the same options as their respective
long scripts. Shortlist/live evaluation is research-only and reports
`SELL`/`NO SELL` instead of `BUY`/`NO BUY` for the selected short methodology.

### Running and files

The default (with or without `sweep`) is a completed-UTC-day research sweep of
ATR(5), top counts `(3, 10, 15, 20)`, lookbacks `(90, 180, 360)` and horizons
`(30, 60, 90)`, i.e. 36 generated parameter identities. The default publication
retains only identities with at least 100 completed altcoin trades pooled over
all eligible symbols. Rejected strategies and their dependent evidence are not
published. The existing Futures daily store
and crypto `batches.db` distinct-symbol union remain the defaults. For each
selected BTC event, only symbols belonging to the batch whose inclusive real
date range contains the trigger date are measured. Membership is the distinct
symbol union within that batch across snapshots. BTCUSDT is loaded independently
and excluded from the altcoin universe, but continues to be measured at every
selected signal, including dates without an active batch. The global BTC schedule,
full candle histories for ATR warmup, and exact horizon exits (even beyond the
batch end) are unchanged. An alternate
`--data-dir` must contain the same Futures dataset kind; the shared candle
schema is market-neutral and cannot authenticate an arbitrary copied store's
exchange market. Known Spot, TGCC and relative-series roots are rejected.

```powershell
python "regime research/hades/06_btc_alt_atr.py" sweep
python "regime research/hades/06_btc_alt_atr.py" sweep --symbols ETHUSDT,SOLUSDT --top-count 20 --lookback 180 --as-of 2026-11-28 --output-dir "regime research/output/btc-atr-fixture"
python "regime research/hades/06_btc_alt_atr.py" list-parameters --artifact "regime research/output/btc_atr_alt_parameter_sweep.duckdb"
```

`--as-of` is a historical completed UTC day, not an intra-day cutoff. A normal
sweep writes only `btc_atr_alt_parameter_sweep.duckdb` and the same-stem JSON
companion. Both console tables retain their established column order. Append
`--legacy-csv` to additionally export the old `btc_atr5_topNofK_1d_events.csv`,
`_alt_atr_details.csv.gz` and `_alt_atr_summary.csv` files; these exports read the
finalized DB, not a second calculation. Only retained parameters appear in the
new database, companion JSON and optional legacy CSV exports. A fully filtered
sweep is a valid empty publication.

The sweep opens the source and batch store read-only, captures a single cutoff
and source read transaction, computes each symbol ATR once and each BTC
lookback rank history once, and streams observations in batches. Missing
requested research histories and malformed/incomplete historical bars fail the
publication; older last candles (including delisted histories) are recorded in
coverage. A valid but empty parameter is retained with null means and zero
counts. Source coverage counts missing dates between first and last observed
bars, not dates before listing or after the last observed bar.

The DB is authoritative. The writer uses a unique same-directory staging DB,
transaction, read-only reconciliation, and `os.replace` only after successful
validation. An exclusive `*.publish.lock` prevents concurrent cooperative
publishers. A confirmed abandoned lock after forced termination may require
manual removal. If the target is locked by an existing Windows reader or the
staging process fails, the previous canonical DB is preserved. The companion
includes the finalized DB SHA-256, generation, counts and parameter preview;
its metadata/hash/preview must match the DB. In the event of a companion-only
replace failure the DB is still complete and the command reports that failure;
never merge a stale companion with a different DB generation.

### Identity and table schema

`app_id = btc-atr-alt`, `storage_schema_version = 4`,
`methodology_version = btc-atr-alt.raw-atr-rank-independent-horizons.v1`,
`source_kind = binance-usdt-m-futures`, `timeframe = 1d`.

Semantic IDs are full lowercase SHA-256 digests of canonical UTF-8 JSON (sorted
object keys, compact separators, no NaN/Infinity). The producer defines
`universe_digest`, `trigger_digest`,
`parameter_digest`, `event_digest`, and `observation_digest`. The universe digest
covers sorted altcoin symbols; the trigger digest additionally covers method,
source, interval, BTC, ATR period, rank, lookback, and the first BTC replay day;
the parameter digest adds the independent horizon and universe ID. Candidate
event IDs add the observed BTC event day to the trigger ID. Observation IDs add
the exact parameter, candidate event and symbol. Stable semantic IDs do not use
generation timestamps. The unique sweep ID and artifact SHA-256 are generation
provenance, not parameter IDs. BTC replay begins at the frozen first candle,
even if later input contains prepended history. The logical input fingerprint
combines sorted symbol hashes of exact ordered candle timestamps and OHLC
values encoded as IEEE hexadecimal floats and, for versions 3 and later, the frozen dated
membership of the selected altcoins. The trigger methodology and semantic IDs
remain unchanged; schema version and input fingerprint distinguish the new
observation eligibility rule from earlier generations.

`SCHEMAS` in `06_btc_alt_atr.py` is the authoritative typed column and
primary-key definition; these are the public table grains. Date fields are
UTC dates, `*_time_utc` fields are timezone-naive UTC `TIMESTAMP` consistent
with `lib_candle`, `generated_at_utc` is `TIMESTAMPTZ`, counts are integers,
means/returns are nullable `DOUBLE`, and grid/counts payloads are `JSON`.

| Table | Key and fields |
| --- | --- |
| `sweep_metadata` | One `sweep_id`: app/schema/method/source, generated time, cutoff, candle/batch paths, input fingerprint, anchor/universe, requested/evaluated grid, algorithm/overlap rules, completion, parameter/symbol/table counts, minimum closed trades and generated/discarded counts (schema 4). |
| `universe_symbols` | `symbol`: `universe_id`, `role` (`benchmark` or `altcoin`). |
| `batch_memberships` | `(batch_id, symbol)`: frozen selected-altcoin membership with inclusive `real_start_date` and `real_end_date`. |
| `symbol_coverage` | `symbol`: first/last completed date, valid candles, missing days, gaps, ATR available count/current flag, load status (`complete`/`stale`), reason, fingerprint. |
| `parameter_results` | `parameter_id`: trigger ID, benchmark/source/method/timeframe, ATR period/top count/lookback/horizon, universe/anchor, ranked days, candidates, selected events, BTC `event_freq`, internal `alt_close_count`, baseline/paired/near-zero counts for both, BTC/alt entry and future normalized ATR, alt median/aggregate ATR change, coverages, `alt_close`, `btc_close`, first/last selected date, status, canonical altcoin trade and MAE metrics. |
| `symbol_results` | `(parameter_id, symbol)`: role and horizon; `btc_candidate_events` and `scheduled_signals` count only candidates and selected signals for which the symbol is eligible (global counts for BTC); baseline available/missing, paired, near-zero excluded, future missing from baseline; raw/normalized entry/future ATR aggregates, mean/median ATR change, close available/missing and mean close change, canonical trade and MAE metrics. Includes BTC as evidence only (zero trades, null trade metrics). |
| `btc_candidates` | `candidate_event_id`: trigger ID, period/count/lookback, exact signal open/close, raw ATR, absolute rank, lookback dates/count. |
| `selection_decisions` | `(parameter_id, candidate_event_id)`: selected boolean, `selected`/`overlap_suppressed` status, blocking event/date (only suppressed), next eligible date, expected horizon date. |
| `event_observations` | `observation_id`, unique `(parameter_id, candidate_event_id, symbol)`: role/horizon, exact BTC and future timestamps, BTC ATR, `atr_t0`, `atr_pct_t0`, `atr_future`, `atr_pct_future`, `atr_pct_change`, `close_t0`, `close_future`, `close_pct_change`, statuses and validity masks. Every selected event has one row for BTC and each eligible altcoin, including missing-entry rows for eligible symbols only. |
| `parameter_trades` | `trade_id`, unique `(parameter_id, source_event_id, symbol)`: ordered canonical transaction columns, `parameter_id`, `expected_exit_date`, `outcome_status`, nullable `mae_pct`. One hypothetical long or short trade (according to the methodology) per selected BTC event and active altcoin with an observed entry close. |

`parameter_results.status` is `evaluated`, `insufficient_history` (no full valid
rank days), `no_events` (rank days but no qualifying positive ATR), or
`no_usable_endpoints` (selected signals but no valid close pairs). The metadata
is `complete` when all generated rows are retained and evaluated, otherwise
`complete_with_skips` for unavailable or filtered sets. Failed or unfinished generations are never
published at the canonical DB path. `event_freq` counts BTC pairs with valid
entry and horizon close, not all candidate or scheduled events. All aggregate
means and coverage retain the original method; paired ATR and close masks are
independent. Altcoin ATR coverage is `100 * paired / base_freq`.

Observation entry/future close status is `observed`/`missing` (future also
`pending` when its requested day exceeds cutoff). ATR status is `observed`,
`missing`, `warmup_or_gap`, or `pending` for an uncompleted future day. ATR
change status is `valid`, `near_zero` or `unavailable`; the separate booleans
`atr_pair_valid`, `near_zero_excluded`, `close_pair_valid` retain the exact
denominator masks. Null metrics are not zero. No fills or actual executions are fabricated.

### Canonical trade output (storage schemas 2–4)

The new trade view is additive: its entry is the altcoin's trigger-day close,
its scheduled exit is the exact close `horizon_bars` calendar days later, and
it retains the original global horizon-specific BTC event schedule. Missing
entry closes remain observation diagnostics, not trades. Missing or pending
exit closes remain open trades (`outcome_status=missing_exit_candle` or
`pending_horizon`), without realized values. Closed trades use
`outcome_status=closed`, `record_type=research`, the methodology's
`position_side=long` or `short`, date-only candle dates and gross simple returns. Quantity,
monetary P&L, net returns and fees are null because they are not modeled.
BTC benchmark observations are not traded. The existing ATR and return
calculations, parameter IDs, legacy CSV schemas, and shortlist/live methodology
are unchanged.

Both result tables expose the [trade aggregates](OUTPUT_CONTRACT.md#trade-producing-studies). MAE uses contiguous held daily lows (long) or highs (short), excluding the entry candle. The JSON companion includes the same parameter metrics. Version 1 and 2 artifacts retain their original shortlist provenance and remain readable with their original undated-universe semantics. Regenerate them for dated batch eligibility (and canonical trades and MAE for version 1).

Use `validate_artifact(path)` to obtain `ResearchArtifact.metadata`,
`parameter_rows`, typed `parameters`, frozen `altcoins`, and `path`;
`parameter_observations(artifact, parameter_id)` performs a read-only per-ID
query and rejects a changed generation. `validate_companion(path)` explicitly
checks companion consistency. Example later-consumer query (read-only DuckDB):

```sql
SELECT top_count, lookback_bars, horizon_bars, parameter_id,
       event_freq, alt_close, btc_close, median_change_pct, status
FROM parameter_results
ORDER BY top_count, lookback_bars, horizon_bars;
```

### Immutable shortlist and live JSON

Use `list-parameters` then explicitly select IDs with repeated
`--parameter-id` arguments. The producer does not rank or automatically approve
configurations. A complete artifact's zero-event row may be deliberately
selected. Example:

```powershell
# REVIEWED_ID is a placeholder for the full listed parameter ID.
python "regime research/hades/06_btc_alt_atr.py" shortlist --artifact "regime research/output/btc_atr_alt_parameter_sweep.duckdb" --parameter-id REVIEWED_ID --output "regime research/btc-atr-alt-shortlist.json"
python "regime research/hades/06_btc_alt_atr.py" live --shortlist "regime research/btc-atr-alt-shortlist.json" --output "regime research/btc-atr-alt-live.json"
```

`PublishedShortlist` is a strict frozen Pydantic 2 wire model with
`schema_version=1`, app/methodology, `shortlist_version` (SHA-256 of canonical
JSON excluding the version itself), `created_at`, `source_artifact`
(`artifact_path`, artifact SHA-256, sweep ID, artifact schema, generated time,
cutoff date), benchmark/source/timeframe, sorted exact `altcoins`, `universe_id`,
`replay_anchor` and canonically sorted exact `parameters` (`ParameterIdentity`
includes all identity fields). The publisher verifies the artifact before and
after review, permits only exact explicit IDs and does not rewrite a differing
immutable manifest. `load_shortlist(path)` verifies the manifest, including all
identity hashes; `verify_shortlist_artifact(manifest)` optionally verifies an
available original artifact generation. The live process is self-contained
from the immutable manifest, so replacing the research sweep does not mutate or
invalidate a previously published shortlist. Its historical provenance remains
the original SHA-256; the future Hades integration can archive that generation.

`LiveSnapshot` v1 contains `app_id`, `methodology_version`, `run_id`, `request`
(request ID, app ID, shortlist version, requested UTC time), self-contained
`shortlist`, `calculated_at`, `cutoff_date`, `source_kind`,
`input_fingerprint_sha256`, `coverage`, `completion_status`, `unavailable_count`
and `results`. Each result carries the full exact parameter, latest observed
completed date, `state`, `reason_code`, reason and `evidence`. Evidence includes
raw/normalized BTC ATR, rank, valid lookback count/start/end, candidate and
selected flags, last selected event/date, blocking event/date, next eligible
day, active-window flag and horizon-end date. Missing evidence is null. The
coverage object describes only BTC (the trigger dependency), not pretend
per-altcoin decisions. A shortlist retains the frozen altcoin research cohort.

| State | Reason | Meaning |
| --- | --- | --- |
| `BUY` (long) / `SELL` (short) | `triggered` | Current completed-day event newly selected for this horizon. |
| `NO BUY` (long) / `NO SELL` (short) | `not_triggered` | Full current rank window, but no qualifying positive ATR. |
| `NO BUY` (long) / `NO SELL` (short) | `overlap_suppressed` | Current candidate blocked by earlier selected event until its horizon boundary. |
| `UNAVAILABLE` | `stale_input`, `missing_input`, `evaluation_error` | No current valid decision. |

For live, the required date is yesterday UTC; the evaluator replays the
anchored BTC prefix using the identical rank and suppression functions. Earlier
prefix evaluations are independent of future bars; an event exactly at the
previous selected date plus horizon is eligible. Active prior windows are
separate evidence, not a repeated `BUY` or `SELL`. No altcoin price or future outcome
affects the BTC state. A `complete` snapshot can legitimately report unavailable
inputs (for example stale candles); `partial`/`failed` identify mixed/all
evaluation errors and return nonzero from the CLI. They cannot replace an
existing snapshot. A new diagnostic output may contain a failed/partial
snapshot. The writer validates the whole snapshot and rechecks the UTC day
before atomic replacement; no result may claim a future candle. No mutable
`active.json` pointer or dashboard runtime output is accepted.

The producer defines the wire models in `06_btc_alt_atr.py`. JSON round-trip
validation is the normative schema. The producer uses the existing local
Pydantic 2 and DuckDB dependencies, not `engine.output_contracts` or an app
registration. No automatic execution, downloads or Hades job scheduling occur.

### Verification and future integration

Focused verification from the repository root:

```powershell
python -m pytest -q -p no:cacheprovider -W error::DeprecationWarning -W error::FutureWarning tests/test_btc_adx_alt_atr.py
```

`tests/fixtures/btc_atr_alt_reference.json` captures pre-refactor method outputs
on a fixed multi-symbol history, including ties, gaps, missing endpoints,
near-zero ATR and pending outcomes. Tests cover the typed artifact, original
CSV/terminal parity, exact identity and immutable manifest behavior, zero-event
rows, publication failure protection, live prefix parity and source failures.

The BTC shortlist and live JSON are standalone formats. For a dashboard integration, map the native artifact and these identities using the [script integration guide](SCRIPT_INTEGRATION_STANDARD.md).

## Spike drawdown and recovery

`08_spike_drawdown_recovery.py` retains its original statistical study and
parameter-selection reports. Both `study` (the no-argument default) and `sweep`
add a canonical research artifact inside the same unique run directory:

```powershell
python "regime research/hades/08_spike_drawdown_recovery.py" sweep
python "regime research/hades/08_spike_drawdown_recovery.py" study --symbols BTCUSDT --spike-pct 50 --window-days 7 --recovery-days 270
```

The default parent is `regime research/output/spike_drawdown_recovery/`.
Each completed run produces `spike_drawdown_recovery_parameter_sweep.duckdb`
and its same-stem JSON companion, as well as the existing CSVs, manifest,
selection, report and optional charts. The DB is authoritative. The companion
identifies the DB by SHA-256 and carries parameter statistics and table counts.
The output is staged and validated before publication; a failed run does not
replace previous run directories. Database-only consumers must check the
artifact and companion generation before combining them. The standalone
`core.spike_drawdown_storage.validate_artifact(path)` and `validate_companion(path)`
helpers perform these checks read-only.

### Causal long trade interpretation

- Market: the existing local Binance USD-M futures daily candle source.
- Entry: the completed close of each qualifying native spike trigger. The
  detector, preceding-low anchor and episode suppression are unchanged.
- Exit: the exact close `recovery_days` later (270 by default; fixed at 270 in
  `sweep`). No future price, peak, dip or recovery test can choose the entry.
- Native episode suppression remains in force. Distinct retained episodes may
  overlap in holding time, as in the primary event-weighted study. They are
  independent hypothetical observations, not a leveraged or funded portfolio.
  The native non-overlap summaries remain separate.
- `dip_days` and `min_dip_pct` are **outcome analysis dimensions**, not trade
  parameters. The trade artifact deduplicates native configurations sharing
  spike threshold, spike window and recovery horizon. The native grid and its
  depth-filtered selection are not altered.
- The trade view uses only the existing split passes: all configurations in
  development/validation; only the native selected configuration's spike pair
  in holdout. Others have explicit `not_evaluated` result rows. A planned exit
  at or beyond a split's exclusive end is purged, independently of future dip
  and peak labels. Single `study` mode has no split purge.
- The native timestamps are UTC candle **end** boundaries. Canonical trade
  dates identify the candle's UTC date (one day before the end boundary).
  A missing/invalid scheduled exit remains open and null-valued; a valid
  endpoint exit is closed even if a peak/dip label or interior price is missing.
  Entry-day lows are excluded from MAE. Interior gaps or invalid OHLC make MAE
  null without invalidating an otherwise observed close-to-close return.
- Trades are `record_type=research`, `position_side=long`, with no assumed
  position size, fees, net returns, leverage or execution fills.

### Versioned database

Application ID `spike-drawdown-recovery`, storage schema `1`, canonical trade
methodology `spike-entry.trigger-close-fixed-horizon.v1`. The original study's
methodology version is recorded separately. IDs are deterministic from the
effective strategy parameters and universe; the split identity also binds its
exact UTC boundaries (integer nanoseconds as well as UTC timestamp columns).
`trade_config_id` groups the same causal configuration
across splits. Event identity is independent of dip labels and derived from
spike threshold/window, symbol and trigger candle date.

| Relation | Grain and contents |
| --- | --- |
| `sweep_metadata` | One run: source, UTC cutoff, generation, versions, scope/grid, selection and manifest JSON, return/overlap assumptions, completion status and counts. |
| `parameter_results` | One row per causal configuration and split, including zero-event and not-evaluated scopes; candidate/purge counts, source status and canonical performance metrics. |
| `symbol_results` | One row per parameter and frozen symbol; source status, candidate/purge counts and performance metrics. |
| `parameter_trades` | Canonical [transaction schema](OUTPUT_CONTRACT.md) with `parameter_id`, `expected_exit_date`, `outcome_status`, `mae_pct`. |
| `selection_decisions` | Unique parameter/event/symbol records for every detected causal candidate, including split purges, observed prices and missing/pending/invalid exit status. |
| `symbol_coverage` | Source coverage/status per evaluated split and symbol; actual available date bounds, row counts, invalid rows, gaps and failure reasons. |
| `research_configurations` | Full original statistical grid, including dip settings and native selection. |
| `research_events` | Original per-configuration peak, drawdown, recovery, depth filter, split, purging and non-overlap evidence (same grain as `events.csv`). |

The parameter and symbol result tables expose the [trade aggregates](OUTPUT_CONTRACT.md#trade-producing-studies). For this native format, `not_evaluated` means the holdout was never read. Native conditional returns filter on future outcomes and can therefore differ from canonical trade returns. The native candidate ranking and holdout scoring use the original statistical study.

This is producer output only: no dashboard registration, shortlist publication,
live signal generation or portfolio simulator integration has been added.

### Verification

```powershell
python -m pytest -q tests/test_spike_drawdown_recovery.py
```

## Crash TWAP live decisions

The `crash-twap` publication and snapshot models live in
[shared wire models](../core/output_contracts.py). The standalone evaluator in `01_crash_twap.py`
reads an immutable publication and completed local daily candles. It writes
one validated snapshot; it does not publish a batch, place an order, or change
a position.

### Immutable publication

A `CrashTwapPublishedShortlist` contains one or more complete effective
parameters, a frozen resolved altcoin and exclusion universe, the reviewed
research artifact's ID, schema 2, SHA-256, generation time, methodology
`crash-twap-1`, and source provenance. The source records timeframe, candle
paths, loaded symbols, source fingerprint and its scope. The replay start date
is copied from the reviewed artifact's `study_dates.start_date`; the research
end date is not a live end date. The producer's seven effective scalar values
come from `configurations` joined to `parameter_results`, while fixed policies
and the resolved universe come from `resolved_settings`. The repository's
read-only `publication_inputs()` provides these exact definitions.

The declared `parameter_id` must match the producer's original canonical hash:
sorted JSON under the `crash-twap-parameter` namespace, with finite numbers
formatted to 17 significant digits and a 20-hex SHA-256 prefix. Sorted,
unique resolved symbol lists prevent equivalent universes with different
publication encodings. The immutable `shortlist_version` hashes every field
of the publication, including replay start, decision policy and source
provenance. Existing applications keep their existing shortlist hash format.

The only supported live policy is `crash-twap.next-open-slice.v1`, with target
offset one UTC day, conservative missing-input handling, and unbounded
historical evidence. Its version and settings must be explicit. Live
publication rejects `fill_missing_prices=true` and activation-day entry;
research artifacts and the producer's research CLI retain their prior rules.

### Whole-batch publication API

The dashboard exposes app-scoped endpoints below
`/api/research/crash-twap`. `GET /shortlists/batch` previews **all** saved
Shortlisted annotations in the selected demo or real mode, regardless of Notes
filters or pagination. It returns member issues, source provenance, added and
removed identities, a batch fingerprint, and the expected active-pointer
fingerprint. `POST /shortlists/batch/publish` requires those two fingerprints.
Publication rechecks notes, effective artifact rows and IDs, the source file
identity, and the active pointer while holding the annotation write transaction.
It archives the read-only research DuckDB by SHA-256 and saves an immutable
group-review receipt before activating the version. No GET publishes or
evaluates anything.

`GET /shortlists/status` and `GET /shortlists/versions/{version}` expose status
and history; version-specific `/artifact` endpoints check that the saved archive
exists, while `/review` validates receipt ownership before download. The archive
is not rehashed on download. `POST /shortlists/deactivate` clears only the active
pointer and retains the last publication. The batch cap is 10,000 parameters,
and overflow blocks publication without truncation.

`GET /annotations/missing` checks every saved Crash TWAP annotation against a
compatible current artifact. `POST /annotations/mark-missing` requires its
verified snapshot fingerprint and atomically moves verified absent identities
to Candidate with `Missing from current artifact`. Existing notes, other tags,
and review provenance remain. Existing saved notes can be read and edited while
their parameter is absent or the artifact is unavailable; new reviewed
identities still require a current artifact generation.

The Notes / Shortlist page displays that complete batch above its filtered note
table, including all member settings, frozen universe, source hash, validation
issues, publication differences, and immutable history. The confirmation posts
only the displayed batch and pointer fingerprints; a stale response requires a
new preview and confirmation. Note edits and missing-parameter cleanup refresh
the batch while retaining the current note filter URL. Its Live handoff opens
`/live/crash-twap` after the route is registered.

### Dashboard job lifecycle

An explicit same-origin, CSRF-protected `POST /api/live/crash-twap/refresh`
with `{"request_key":"<id>"}` freezes the active immutable version and
queues the standalone `01_crash_twap.py live` process in the dashboard's shared
calculation slot. The worker receives only server-owned manifest and staging
paths, the configured completed `1d` candle root, and the job ID. The default
candle root is `Strategies/data`; `create_app(...,
crash_twap_candle_data_path=...)` and `dashboard/launch.py start --mode demo --crash-twap-data-dir <candle-root>` override it for both evaluation and database freshness reads.
Research artifact overrides do not change the live candle root.
The status endpoint checks every frozen benchmark and altcoin for a valid
completed candle on the required UTC day from that same root. It reports
current, stale, missing, and invalid dependencies separately; an unrelated
fresh symbol cannot make the published set healthy. The evaluated snapshot
retains per-symbol replay coverage for the frozen universe.

`GET /api/live/crash-twap/status`, `/history`, `/runs/{job_id}`,
`/runs/{job_id}/snapshot`, and `/snapshot/current` read durable app-owned
state. `POST /runs/{job_id}/cancel` requests cancellation. The history is
immutable and mode scoped. A complete validated snapshot becomes current only
while its version is active. A complete result may contain `UNAVAILABLE`
parameter decisions; this is technical completion with uncertain inputs, not
a BUY. Partial, failed, cancelled and superseded attempts retain the previous
current snapshot, which is marked stale or inactive when appropriate. Status
counts unique traded altcoins for BUY markets and excludes benchmarks. Reads
never enqueue evaluation, refresh candles, or open the research artifact.

### Read-only Live view

`GET /live/crash-twap` shows the complete active publication, including
parameters with no BUY or no attached evaluation. It groups exact identities
under frozen benchmark dependencies and shows event and candidate stages,
fixed denominators, breadth crossing, admission window, scheduled slices,
hypothetical observed opens, indicated target date, expected exit, and input
coverage. The indicated open date may already be past when the page is read;
it is never presented as a current executable quote. Missing current research
detail does not remove published identities or stored evidence. The page links
to the immutable manifest, archived research bytes and review receipt.

`GET /api/live/crash-twap/view` returns the typed stored view;
`/api/live/crash-twap/section` returns only the replaceable HTML section for
read-only polling. Filters accept exact benchmark, horizon, state, reason and
parameter IDs plus a bounded search term. Parameter pages contain at most 50
rows; selected evidence pages contain at most five events and ten candidates.
Coverage lists and displayed slice lists are bounded with omission counts.
The full untruncated evidence remains in immutable job snapshots.

`GET /api/live/crash-twap/export?format=json|csv` exports exact filtered
parameter summaries and their complete frozen identities across all pages,
with a 10,000-row cap and explicit truncation metadata in JSON and CSV rows.
Exports do not include full event/candidate evidence; use
an immutable job snapshot for that. Neither page reads nor exports create jobs.
Only a fresh complete result attached to the currently active publication can
contribute a positive Live summary indicator. Distinct BUY markets are
candidate altcoins, deduplicated across events and horizons; benchmarks and
published parameter counts are reported separately.

### Completed-day decision

Let `D` be the latest completed UTC daily candle at snapshot calculation.
Each admitted candidate has:

```text
activation_date   = max(first_breadth_signal_date, first_retest_date)
first_slice_date  = activation_date + open_entry_delay_days
last_slice_date   = first_slice_date + open_entry_split_days - 1
expected_exit     = last_slice_date + forward_window_days
target_open_date  = D + 1
```

`BUY` means at least one candidate has a slice scheduled for `D + 1` and all
material dependencies are available. `NO BUY` means complete inputs establish
that no slice is scheduled. A missing or failed dependency makes the parameter
`UNAVAILABLE`, even when another candidate supplies positive evidence.
The target is the **scheduled UTC open date**, not a price or executable order.
If calculation happens after that date's midnight, the scheduled open is
already in the past; the contract does not claim a currently obtainable fill.
An open after `D` must not have an observed price. Historical observed opens
are hypothetical evidence; missing already-due opens make that candidate's
decision unavailable. A candidate's exit date is a schedule, not a realized
return. The snapshot does not represent trade quantities or positions.

Each snapshot contains exactly one result for every published parameter.
Results carry benchmark and frozen-universe coverage, typed crash events and
candidates, fixed denominator and observed breadth, signal/retest/activation
dates, scheduled and observed slices, stages, explanations, and new-signal and
new-activation flags. Event IDs use the producer's stable event identity.
The schema requires unique event, candidate, coverage and slice identities,
and rejects future observations and inconsistent date or state combinations.

Historical event and candidate lists are **unbounded** in this version.
The contract never silently removes an active decision to satisfy a display
limit. The writer fails explicitly when serialized evidence exceeds 128 MiB;
the existing output is preserved. This version has no truncation marker.

### Standalone CLI

```text
python "regime research/hades/01_crash_twap.py" live --shortlist <immutable-version.json> --output <snapshot.json> [--data-dir <completed-1d-store>] [--request-id <id>]
```

The manifest must be a validated immutable version. `active.json`, mismatched
hashes, unsupported policy or methodology, and output paths colliding with the
manifest, active pointer, or candle database are rejected. Live dispatch runs
before the research sweep parser, so existing no-subcommand and
`--single-config` invocations keep their behavior. The CLI reads the manifest
and the local `1d` candle store only. It does not open the research artifact or
refresh exchange data.

At run start the evaluator freezes one UTC cutoff `D`: yesterday's UTC date.
It loads the frozen benchmark and altcoin universe in one read transaction,
bounded from `replay_start_date - max(crash_window_days)` through `D`. The
snapshot carries a SHA-256 fingerprint of that bounded candle input and source
load failures. The evaluator rechecks the cutoff after calculation and again
before atomic replacement. A UTC rollover fails without replacing the prior
output. Output is written to a temporary file, flushed and synced, then
atomically replaced. Exit code `0` means a validated snapshot was written,
including `partial` or `failed` parameter completion; `1` is a fatal command
failure, and `130` is interruption.

The evaluator runs exactly the published parameters, with no grid expansion.
Research crash detection, quote-volume ranking, eligibility, first retest,
breadth crossing, and candidate admission determine the evidence. An absent
benchmark day, uncertain ranking or retest input, or invalid already-due open
makes the affected parameter unavailable. A proven ineligible symbol does not
shrink an event's fixed denominator. Every selected event and admitted candidate
is retained, including concurrent events. Future slices have dates but no
observed price or trade. Different published forward horizons keep separate
results and expected exit dates even when earlier evidence is shared.

### Counts and provenance

Manifest status keeps `parameter_count`. For Crash TWAP, `market_count` is
zero because the manifest has no indicated markets yet; it separately reports
`benchmark_count` and `candidate_universe_count`. A live snapshot's
`triggered_market_count` counts distinct indicated **altcoins** across BUY
results, not benchmark symbols. All other applications keep their existing
market counts and payloads.
