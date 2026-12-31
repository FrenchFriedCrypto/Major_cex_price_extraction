# Volatility threshold variations

Run these independent research scripts from the repository root:

```powershell
python "regime research/hades/02z_vol_threshold_short.py"
python "regime research/hades/02z_vol_threshold_directional.py"
```

Both preserve the volatility signals and close-based entries of
`02z_vol_threshold.py`. Rolling realized volatility must strictly exceed the
configured threshold. `SIGNAL_MODE` selects the completed UTC day's closing
volatility or maximum intraday volatility; entry is at the event day's close
in either mode. `CROSSINGS_ONLY` preserves the original crossing rule.

| Script | Position | DuckDB output under `regime research/output/` |
| --- | --- | --- |
| `02z_vol_threshold.py` | Long | `vol_threshold_parameter_sweep.duckdb` |
| `02z_vol_threshold_short.py` | Short | `vol_threshold_short_parameter_sweep.duckdb` |
| `02z_vol_threshold_directional.py` | Compare the earlier open with the event-day close | `vol_threshold_directional_parameter_sweep.duckdb` |

The directional variation uses the open of the complete UTC day exactly three
calendar days before the event. If that open is higher than the event-day close,
it enters short; otherwise it enters long, including equal prices. Events with
a missing or incomplete reference day, or an invalid reference open, are skipped.
The saved trades and candidate audit include `reference_open_date`,
`reference_open`, and `entry_minus_reference_open` (entry close minus reference
open). The audit also records each candidate's `position_side`.

Each script has its own editable `Sweep` settings. Defaults match the original:
thresholds 10%, 15%, 20%; horizons 30, 60, 90, 120 days; minimum 41 closed trades;
and 100 USDT entry notional. Run without arguments or with `sweep`. The two new
variations are standalone research producers and do not expose live evaluation
or dashboard/Portfolio integration.

Exit remains the complete UTC close on the configured forward calendar date.
The same parameter cannot enter again through its exit date, regardless of the
next signal's direction. Missing forward candles and pending exits retain the
original unavailable/open treatment and are excluded from realized statistics.

Long return is `exit / entry - 1`; short return is `1 - exit / entry`. Quantity
is entry notional divided by entry close. Research returns are gross and exclude
fees, slippage, funding, borrowing, and liquidation. For shorts, the inherited
`sale_proceeds` field stores reference notional plus gross P&L. Adverse movement
uses post-entry candle lows for longs and highs for shorts, excluding the
event day's movement before the close entry.

## All-market copies

The following standalone copies treat each full parameter set as one strategy
across the batch market universe:

| Copy | Position | Output filename under `regime research/output/` |
| --- | --- | --- |
| [02z_vol_threshold_all_markets.py](../02z_vol_threshold_all_markets.py) | Long | `vol_threshold_all_markets_parameter_sweep.duckdb` |
| [02z_vol_threshold_directional_all_markets.py](../02z_vol_threshold_directional_all_markets.py) | Directional | `vol_threshold_directional_all_markets_parameter_sweep.duckdb` |
| [02z_vol_threshold_short_all_markets.py](../02z_vol_threshold_short_all_markets.py) | Short | `vol_threshold_short_all_markets_parameter_sweep.duckdb` |

```powershell
python "regime research/hades/02z_vol_threshold_all_markets.py"
python "regime research/hades/02z_vol_threshold_directional_all_markets.py"
python "regime research/hades/02z_vol_threshold_short_all_markets.py"
```

Each copy has independent editable `Sweep` settings. With `SYMBOL = None`,
the universe is every distinct symbol in `batches.db`. Groups include analysis,
threshold, horizon, signal mode and crossing setting, so different modes and
crossing policies always remain separate strategies. Signal timing, close
fills, direction selection and inclusive cooldowns remain local to each
market. Concurrent positions across markets are allowed.

`MIN_CLOSED_TRADES` applies to the pooled completed trades, including markets
that individually have fewer than the minimum. Performance comes from the
individual closed trades across the group; it does not average symbol-level
metrics. Directional groups pool their long and short trades together. Missing
histories remain visible in market coverage, and pending or missing exits
carry no realized return.

Each run writes its own DuckDB artifact, a same-named `.csv` with full grouped
metrics, and a console table that includes signal mode and crossing policy.
Query `market_group_results` for group performance and eligibility,
`market_group_members` for the symbol evaluations in each group, and
`market_group_trades` for pooled trades with their original symbols. Original
symbol-level result, trade and candidate-audit tables remain available. Short
and directional artifacts retain position-side and reference-day evidence.
All parameter sets are reported; `eligible` marks those meeting the pooled
minimum, and coverage fields identify incomplete evaluations. Returns are
gross trade statistics without compounding or a shared capital constraint.
All three copies are research-only and expose no live workflow.
