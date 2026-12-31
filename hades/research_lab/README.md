# Hades Research Lab

A separate, local-only research application for Crash TWAP, Spike TWAP,
their combined non-overlapping variants and imported intraday, daily volatility,
price-spike and BTC ATR studies. It does not modify or register routes
in the existing Hades dashboard and does not access the Portfolio/Signals state.

## Start

From the repository root:

```powershell
python "regime research/hades/research_lab/launch.py"
```

Open **http://127.0.0.1:8777/**. On Windows you can alternatively run
`start_research_lab.bat`. The launcher prefers this app's `.venv`, then the
existing dashboard's prepared environment. For a fully independent Python
environment, create `.venv` in `research_lab` and install `requirements.txt`.
The market-data and batch loaders are the existing project producers.

Use `--port 8778` for a different local port; use `--data-root PATH` for an
isolated Lab catalog. Only one Lab instance can use the same data root. Stop
the server with Ctrl+C. It is deliberately bound to loopback, not exposed
to the LAN or a remote service.

## Workflow

1. **Overview** displays counts and run-level summaries (medians across
   parameter configurations, not portfolio returns).
2. **Experiments** creates or edits a saved hypothesis. Crash, Spike and standalone combined sweeps
   accept a validated JSON grid. Combined sweeps select either long-only or
   crash-long/spike-short and require no directional source runs. Edit a
   definition without changing any past run. Use **Run test** or **Save & run**
   to create a new immutable run. One producer runs at a time.
3. **Runs** inspects state, log, exact frozen definition and manifest, paginated
   parameter results, and a bounded preview of underlying trade evidence.
   Each **Details** popup shows the selected parameter's full cumulative-return
   equity line, using all closed trades (not just the preview). Returns are
   summed by actual exit date under the selected accounting mode; the line
   is additive, not compounded or a simulated portfolio.
   Each row has a **Delete** action with an impact preview and confirmation.
   Deleting a run removes only its Lab archive, indexed results and shortlist
   entries. Experiment definitions and notes remain; linked notes are detached
   from the run and associated with its originating experiment. Deleting a directional run does not
   affect either standalone combined strategy. Existing combined archives remain readable. Deletion is disabled during active runs;
   deleted artifact generations are not automatically reimported. If archive
   cleanup is interrupted, the launcher recovers the staged deletion on startup.
   **Strategy metrics** opens a separate full-width table for the selected run,
   with all of the producer's printed trade-observation metrics: signal,
   candidate and fill counts, closed trades, mean/median/win returns, sample
   standard deviation, best/worst return, mean/worst MAE, fill and completion
   rates. Enable coverage metrics for pending/missing exits and available
   direction counts. The values are read directly from the archived DuckDB,
   not the compact normalized catalog; zero-denominator statistics stay blank.
4. **Compare** selects two to eight runs in order, matching the exact benchmark,
   threshold magnitude, trigger/retest/admission windows, rank size, tolerance,
   breadth, entry delay, slices and horizon. Rank by the baseline value or the
   difference from the last selected run. Comparisons reject unlike source
   fingerprints, date ranges, return modes, execution methodologies or non-directional scope. No missing
   parameter is substituted by a similar one.
5. **Shortlist** saves a specific parameter in a specific immutable run. Edit
   labels, review statuses and research notes without altering metrics.
6. **Research notes** creates, edits and deletes plain-text notes, optionally
   linked to an experiment and/or run.

Standalone combined sweeps use an independent causal signal stream: earliest breadth signal wins,
with the inclusive reservation through the latest candidate's scheduled exit.
Price-return measures exclude pending and missing exits. The workspace defaults
to **−80% stop** accounting. Choose **−60% stop**, **−40% stop**, or
**Original** in the Accounting selector to switch the entire workspace.
In each stop mode, a completed trade with measured MAE less than or equal to
the selected threshold has both its return and its MAE set to that exact
threshold. All return and MAE statistics, rankings and combined basket
returns are recomputed from these trade observations. Results are cached
separately for each mode; the first selection may take longer. Original
shows uncapped results. The assumption does not
reconstruct stop timing or change fills, scheduled exits, accepted signals or
non-overlapping basket reservations; trades without measured MAE and unresolved
trades are not assumed stopped. The original producer output and archived
DuckDB remain unchanged. This fixed loss rule is available for simple returns,
not log returns. Uncapped short losses can exceed entry notional; funding, fees,
margin and forced liquidation are not simulated. Matched mean/median comparisons
are historical and before costs.

## Sources and local storage

The Lab invokes the standalone `01b_combined_twap.py` (long-only) and
`01e_combined_twap_crash_long_spike_short.py` (crash long, spike short) producers
directly. Both read the project futures candle store and batch universe rather
than archived Crash/Spike sweeps, and write an isolated native `results.duckdb`
for each Lab run. Their strategies have the same signal-selection and execution
schedule, so matched parameter grids can be compared when their frozen candle
fingerprints, dates and scope agree.

On startup, the Lab imports known complete artifacts from active Hades scripts
in `regime research/output`:

- `crash_twap_parameter_sweep.duckdb`
- `spike_twap/spike_twap_parameter_sweep.duckdb`
- `twap_combined/sweep.duckdb`
- `twap_combined_long_short/sweep.duckdb`
- `intraday_drop_all_markets_parameter_sweep.duckdb`
- `intraday_dip_spike_combined_all_markets_parameter_sweep.duckdb`
- `vol_threshold_all_markets_parameter_sweep.duckdb`
- `vol_threshold_directional_all_markets_parameter_sweep.duckdb`
- `low_volatility_parameter_sweep.duckdb`
- `volatility_spike_short_parameter_sweep.duckdb`
- `spike_price_parameter_sweep_trades.duckdb`
- `spike_price_short/spike_price_short_parameter_sweep_trades.duckdb`
- `btc_atr_alt_parameter_sweep.duckdb`
- `btc_atr_alt_bottom_parameter_sweep.duckdb`
- `btc_atr_alt_short_parameter_sweep.duckdb`
- `btc_atr_alt_bottom_short_parameter_sweep.duckdb`
- `*_btc_atr_adx_batch_horizon_results_*.csv` (all timestamped reports)

Outputs of removed scripts and scripts moved to `hades/unused/` are no longer
discovered by startup or **Import sources**, even if the files still exist.
Previously imported immutable runs, experiments, notes and shortlists are retained.

### Daily low and high volatility

Run `03_low_volatile.py` or `03b_high_volotile_short.py`, then use **Import sources**
or restart the Lab. Current schema-v2 outputs appear separately as
**Low Volatility · all markets** and **High Volatility · short · all markets**.
The previous high-volatility long and low/high directional studies are archive-only.
High volatility uses
the upper percentile tail: a cutoff of 97 selects ranks at or above 97 (top 3%),
including ties. The UI shows this upper-tail rule and its producer script.
The original studies remain long-only. The short study uses the same upper-tail
signals, with sell entries, buy exits, short returns and high-based MAE.
The directional studies retain their original lower- or upper-tail signals.
They short if the open exactly three calendar days earlier exceeds the signal-day
close, and otherwise go long, including equality. Signals without that exact
reference are skipped. Both sides share one overlap schedule per symbol and
horizon. Lab validates and displays the reference date, price and selected side;
the descriptive baselines use the same direction rule. Low directional retains
the pooled minimum of 41 closed trades; high directional retains a zero minimum.
Short MAE can fall below -100%; Lab preserves those losses in Original accounting
and applies the selected fixed-stop overlay only to completed, measured trades.
Distinct methodology and trade strategy identifiers prevent mixing study directions.
Previously archived symbol-level artifacts remain viewable as
**Low Volatility** or **High Volatility**.
The Lab archives the original DuckDB unchanged and validates the producer's
counts, selection decisions, trade outcomes, baseline statistics and measured MAE.
Skipped evaluations remain in the archive; failed or incomplete sweeps are rejected.
The JSON companion is a producer report; the Lab reads the DuckDB evidence.

Current daily volatility parameter identities include volatility window, minimum
prior-history windows, percentile threshold and forward horizon, not the symbol. Signals
and overlap suppression are calculated independently per market. All market trades
are pooled before applying the 41-closed-trade group minimum for low volatility;
high volatility retains its existing zero minimum. Groups
below the minimum are displayed with an ineligible flag. Coverage includes
skipped markets. The native symbol-level tables remain diagnostic evidence.
These import-only runs support metrics, equity, trade previews,
all accounting modes, shortlists (symbol-level studies also support symbol filters),
notes and deletion. Source fingerprints are unavailable, so cross-run comparison
is disabled. Edit names and hypotheses in the Lab; configure new sweeps in the producer.
Historical symbol-level results include the symbol in each parameter identity.
Pooled trade previews retain every trade's actual symbol. Concurrent positions in
different markets are allowed; pooled returns are trade observations, not compounded portfolio returns.

Strategy metrics include the producer's baseline sample count, original baseline
mean and excess return in percentage points. The pooled baseline mean is weighted
by historical sample count; excess is the average of trade-level excess against
each trade's own symbol baseline. Fixed-stop accounting adjusts selected
trades and recomputes their excess against those original, uncapped baselines;
it does not apply a stop to the unconditional baseline population.

### Intraday dips, spikes and volatility

Run the corresponding script in `regime research/hades`:

| Script | Analysis |
| --- | --- |
| `02e_intraday_dip_all_markets.py` | Dip parameter sets pooled across all batch markets |
| `02f_intraday_dip_spike_combined_all_markets.py` | Combined dip/spike parameter sets pooled across all batch markets |
| `02z_vol_threshold_all_markets.py` | Long volatility threshold, pooled across all batch markets |
| `02z_vol_threshold_directional_all_markets.py` | Directional volatility threshold, pooled across all batch markets |

Each script has its own sweep settings and output file. Then use **Import sources**
(or restart the Lab) to import the completed outputs independently. Each
price-threshold strategy is cataloged as a separate experiment. Historical
symbol-level Dip, Spike, Dip + Spike and volatility artifacts remain viewable
under their original experiment identities, but are no longer discovered. New intraday dip and
combined research uses the two pooled scripts; there is no active standalone
spike producer. The combined
strategy uses one shared threshold magnitude and holding horizon for both
signal types; whichever touches first opens the position, with dip priority
for otherwise indistinguishable same-bar ties. Both types are suppressed
through the selected trade's exit day.
Historical volatility short runs and current directional outputs remain separate experiments.
Original volatility runs retain their historical **Intraday Dip** grouping.
Directional trades are short when the open exactly three UTC days earlier
exceeds the entry close; otherwise they are long, including ties. The Lab
validates the saved reference evidence and shows it alongside each trade's
actual side in Details. All three volatility variants preserve their signal
mode, crossing setting and independent parameter identities.
The four active all-market scripts have separate experiments and import one result per
parameter group (threshold, horizon, and where applicable signal mode and crossing
setting) from the native `market_group_results` view. Returns,
distribution statistics, PnL and equity use the group's individual trades,
including markets below the symbol-level trade minimum. The Lab retains groups
below the pooled minimum and groups with unavailable evidence, displaying their
eligibility and market coverage. Enable coverage metrics to inspect evaluated,
skipped and trading-market counts. Trade previews retain each actual symbol and
the combined strategy's trigger type. Each market has its own cooldown, so
positions can overlap across markets; these are pooled trade observations, not
compounded portfolio returns. All accounting modes adjust pooled trades and
monetary totals consistently. The CSV companion is a report; DuckDB remains the
archived evidence. Cross-run comparison stays disabled without a source fingerprint.
The Lab validates the native schema-v3 generation and reconciles its trade
evidence, archives the original DuckDB unchanged, and indexes evaluated
parameters by **symbol**, analysis, threshold fraction, horizon, volatility
signal mode and crossing setting. Completed generations with skips are accepted
with their coverage and issues retained in the archive; partial/failed or
in-progress generations are not imported.

Intraday runs support Overview, Runs, Strategy metrics, symbol filtering, original
and fixed −80%, −60%, or −40% accounting, equity charts, trade previews, shortlists and notes.
Candidate signals are potential entries; selected trades exclude overlap-
suppressed signals. Short MAE is signed and can be below -100% when price rises
more than 100% from entry; this is an unlevered reference-notional research
measure, not a liquidation simulation. The experiments are import-only: edit their hypotheses,
names and review status in the Lab, and configure/run new sweeps in the producer.
Each imported generation gets a frozen configuration and an immutable archive.
Dip does not publish a source candle fingerprint, so cross-run matching is
disabled rather than treating a shared cutoff or similar settings as proof
of matching candle data.

**Import sources** refreshes this scan. Repeated imports deduplicate by manifest
identity. An unchanged TWAP file is compared byte-for-byte with its existing
validated archive, avoiding another full trade/fill validation. New or changed
TWAP files still receive full validation, and known deleted generations are
skipped. In-progress, locked, invalid or unsupported files are reported rather
than published as completed runs; retry after the source producer finishes.
Existing raw outputs are never modified.

Previously archived combined results remain readable with their original
methodology and frozen comparison context. Historical replay definitions are
marked retired and cannot be rerun. Edit the definition to choose a standalone
policy and grid; archived runs, notes and shortlists remain unchanged. The Lab
does not automatically import obsolete replay output directories or compare the
new standalone execution methodology against historical raw/replay artifacts.

```text
research_lab/
  launch.py
  lab/
    models.py       # editable definitions / input validation
    artifacts.py    # read-only artifact adapters and comparison normalization
    dip_artifacts.py # native Dip schema and metrics adapter
    store.py        # SQLite catalog, immutable run refs, editable research data
    jobs.py         # trusted producer execution with isolated output
    app.py          # independent local API
  ui/              # HTML, CSS, JS workspace
  tests/           # isolated artifacts, API integration and browser flow
  data/            # ignored local runtime data, NOT shared with dashboard
    catalog.sqlite3
    runs/<run-id>/
      config.json
      manifest.json
      results.duckdb
      run.log       # Lab runs only
```

`catalog.sqlite3` is the authoritative editable research catalog and normalized
comparison index. Archived `results.duckdb` files remain the authoritative
calculated evidence; never edit their metrics. To back up everything,
stop the Lab and copy the entire `data/` directory. Do not copy just the catalog
without the run archives if you want to preserve detailed evidence and reruns.

New Lab runs use the existing project candle store read-only and existing batch
universe. The standalone combined producers fingerprint the bounded candle
snapshot and preserve every requested parameter identity, including grids with
zero or insufficient closed trades. Re-run both standalone policies against the
same candle snapshot for a matched comparison after local prices are revised.

### Price Spike and BTC ATR studies

`05_spike_price.py` all-symbol sweeps import as **Price Spike · all markets**.
Schema-2 DuckDB artifacts include one strategy per rolling window, target-return
threshold and forward horizon, plus all pre-filter symbol results and trades.
The Lab shows the entire pooled grid and marks whether each set passes the
original mean/median/worst-return filters, which apply after pooling. The terminal
reports the top ten pooled means with their medians and qualification flags.
Trade evidence retains actual symbols, and open outcomes are shown as unresolved
because the database does not publish a history cutoff sufficient for maturity.
Single-symbol and historical schema-1 qualifying-trade archives remain importable
as **Price Spike**. The older dashboard's symbol-filtered trade view is preserved;
it is not used for the pooled Lab results. All Lab accounting modes use the same
pooled trades with qualification recorded from the original returns.

`05a_spike_price_short.py` imports separately as **Price Spike · short · all
markets**. Its default database is discovered in `output/spike_price_short/`.
The upward-spike signal is unchanged: the short sells at the first strict
target-hit close and buys back at the scheduled exit close. Lab validates the
short methodology, strategy and order sides, and reconciles returns using
`100 * (1 - exit close / entry close)`. Original returns and high-based MAE can
fall below -100%; they remain uncapped in Original accounting. Fixed-stop
overlays apply only to completed trades with measured MAE. All pooled parameter
sets remain available, including sets that fail the original return filters or
have no completed trades. Schema-1 single-symbol qualifying-trade outputs also
import as **Price Spike · short**. Names, frozen definitions and archives remain
distinct from the long study; metrics, equity, trade evidence, shortlists and all
accounting modes are supported.

The BTC ATR studies import as separate experiments:

| Producer | BTC ATR ranks | Position | Lab name |
| --- | --- | --- | --- |
| `06_btc_alt_atr.py` | Top | Long | BTC ATR / Altcoins |
| `06a_btc_alt_atr_bottom.py` | Bottom | Long | BTC ATR Bottom / Altcoins |
| `06b_btc_alt_atr_short.py` | Top | Short | BTC ATR / Altcoins · short |
| `06c_btc_alt_atr_bottom_short.py` | Bottom | Short | BTC ATR Bottom / Altcoins · short |

Bottom studies expose bottom-count settings instead of top-count settings.
The producer's pooled parameter IDs and trade direction remain distinct across
all four studies. Their trade evidence, returns, MAE, equity and stop overlays
follow the selected position side. Short MAE can fall below -100%; raw ATR and
underlying close-price-change diagnostics retain their original interpretation
when switching accounting modes.
Schema-2/3/4 databases are
validated by the producer's read-only validator. Results retain the native
pooled parameter grain, BTC trigger settings, altcoin close-return statistics,
ATR changes and coverage. Trade evidence identifies the measured altcoins.
The terminal ranks the same pooled ATR-period/rank-count/lookback/horizon sets
as the Lab, showing the total strategy count and top ten mean/median returns.
New default schema-4 sweeps retain only sets with at least 100 pooled closed
trades; metadata records the generated and discarded counts. Research Lab
imports only the retained strategies. Existing schema-2/3 archives are unchanged.
Fixed-stop accounting changes the trade-return/MAE metrics; the original ATR
observations remain unchanged. Schema-1 archives lack trade evidence and must
be regenerated before importing.

These study databases support metrics, equity, trade evidence, shortlists and all
accounting modes. Their archived definitions are frozen; run their producer
scripts externally to change settings. Cross-run matching is disabled for
these imported contracts.

`07_spike_atr.py` imports as **BTC ATR + ADX** from its timestamped CSV output.
Lab keeps every market/horizon configuration, including pooled `ALL` rows,
empty results and results below the review minimum. Identities include actual
settings, market and horizon because the CSV's `P00001`-style IDs repeat across
markets and horizons. Pooled counts and weighted means reconcile to market
rows. Reports are published atomically so the importer scans finished files.

Select **Original** accounting for these summary reports. The producer does not
export individual dated trades, MAE, win rate or return standard deviation;
those statistics, equity and stop overlays remain explicitly unavailable.
Each immutable Lab snapshot contains the original CSV bytes and their SHA-256,
alongside normalized rows that are checked against those bytes. Reimporting
the same report deduplicates; new reports preserve prior archives and notes.

## Verification and extension

```powershell
& "regime research/hades/dashboard/.venv/Scripts/python.exe" -m pytest -q "regime research/hades/research_lab/tests"
ruff check "regime research/hades/research_lab"
node --check "regime research/hades/research_lab/ui/lab.js"
```

Browser tests use a disposable loopback instance and fresh Chrome profile. The
implementation supports TWAP, imported Dip sweeps, daily volatility,
price spikes and BTC ATR studies. Dashboard and Lab share the read-only [artifact inspector](../core/artifacts/reader.py) and [metric and trade queries](../core/artifacts/queries.py). The Lab owns discovery, experiment definitions and archived copies. Future studies should add a
validated experiment specification, artifact adapter and explicit producer
dispatch, then define which comparison settings are semantically compatible.
Do not register unrelated studies in the current TWAP adapter or compare
unrelated parameter identities simply because they share column names.
