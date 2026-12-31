#!/usr/bin/env python3
"""Prototype price-only consolidation-discount research using local candle data.

# Consolidation-discount prototype

`aa_fair_value.py` implements four price-only statistical-reference candidates: FV01, FV02, FV03 and FV05.
FV06 and FV09 are independent backtests in `ab_fv06_cusum.py` and
`ac_fv09_uptick.py`; FV04, FV07 and FV08 have been removed.
It is a research prototype, not evidence of intrinsic fair value, independent
signals, or investment performance. It creates no dashboard and changes no
existing low-volatility output. All proposed settings are exploratory.

## Run and configure

Run the distinct symbols in the repository's crypto `batches.db` (the default):

```powershell
python "regime research/hades/aa_fair_value.py"
```

After a completed run, build a standalone offline HTML explorer with:

```powershell
python "regime research/hades/core/fair_value_report.py"
```

Open `output/fair_value_research/fair_value_results.html` in Edge or Chrome.
The companion report reads the current completed publication without rerunning
the study. It includes retained indicator subsets, solo variants and removals, exact
parameters, return distributions, yearly/symbol comparisons, common-eligibility
controls and a filtered outcome CSV download. Rebuild it after each new run.
Use the report's `--input-dir` and `--output` flags for other result locations.
Add `--distribution` for the per-study empirical distribution report, written
as `fair_value_return_distributions.html` by default.

The local universe is the distinct union of symbols in `batch_top_symbols`
across all batches and snapshots; batch dates do not restrict price history.
Use `--batches-db PATH` to select another crypto batch database. Use
`--symbol ETHUSDT` to restrict a run to a member of that union; repeat
`--symbol` to choose several members. Non-members are rejected. Synthetic and
explicit snapshot demonstrations remain independent of the local universe.

Symbols without completed input history at the cutoff are skipped and recorded
in source coverage. Other input and evaluation errors remain failures. A run
with no usable histories is not published.

Run a small offline demonstration (310 synthetic days, one horizon, central
costs, fixed exit). These are explicitly synthetic data, not Binance history:

```powershell
python "regime research/hades/aa_fair_value.py" --synthetic --horizons 15 --central-costs-only --fixed-exits-only
```

Defaults enable FV01 and FV02, so both must agree. The four retained candidates
have boolean master switches: `--fv01`, `--fv02`, `--fv03`, `--fv05` and their
`--no-` forms. Any subset, including none or all four, is valid. For example,
add `--no-fv02 --fv03` to replace FV02 with FV03. All switches off
produce explicit `zero_enabled` combined results; separately labeled solo
controls remain available and never contribute votes to that combined rule.
Independently of these switches, the main study tests every non-empty subset of
FV01, FV02, FV03 and FV05: four individual indicators, six pairs, four triples,
and all four together. Subsets use each candidate's selected variant and the
same strict-majority rule. The explicit combined and removal labels are reused
where they already cover a subset. There is no Cartesian product of variants.

Use `--fv01-variant` / `--fv02-variant` / `--fv03-variant` / `--fv05-variant` (0–3) to choose settings:

| Candidate | Variant 0 | Variant 1 | Variant 2 | Variant 3 |
| --- | --- | --- | --- | --- |
| FV01/02/03 | W30, 5% | W30, 8% | W60, 5% | W60, 8% |
| FV05 | bin 1%, 5% | bin 1%, 8% | bin 2%, 5% | bin 2%, 8% |

Default horizons are 30, 60, 90, 180 UTC calendar days. `--horizons` accepts a
distinct subset of 15, 30, 45, 60, 90, 180, 360. By default the run includes
all three exit designs and only 0 bp fees / 0 bp slippage per side, including
the one-position replay. Explicit JSON cost grids remain supported; nonzero
grids must include the central 10/5 bp pair used by their replay.
`--central-costs-only` explicitly selects that 10/5 bp pair. `--neighbors`
adds the other three variants of each enabled candidate to the combined rule,
changing one candidate at a time. All 16 solo settings, all multi-candidate
subsets, and enabled-candidate removals are always reported. There is no winner selection.

For local snapshots:

```powershell
python "regime research/hades/aa_fair_value.py" --snapshot ETHUSDT=eth_daily.csv --snapshot BTCUSDT=btc_daily.csv --cutoff 2026-01-01T00:00:00Z
```

CSV input requires `date,Open,High,Low,Close`. Dates identify UTC candle opens.
The input must represent Binance Spot completed daily candles; its provenance
is the user's responsibility. `--source-label` records it. A generated
single-symbol `daily_candles.csv` is also accepted (explicit missing rows are
reconstructed). Use separate per-symbol files for a multi-symbol snapshot.
No OHLC input is adjusted, forward-filled or date-compressed. Duplicate or
off-grid dates fail the source. Finite positive prices and ordering
`low <= min(open,close) <= max(open,close) <= high` are required for completed
bar signals. Invalid observations remain in the snapshot with rejection
reasons and break qualifying evidence. Bars after the cutoff are excluded.
The calendar extends through the last completed day at the cutoff, so overdue
missing trailing candles are missing outcomes rather than immature labels.

To select specific symbols from local DuckDB price history:

```powershell
python "regime research/hades/aa_fair_value.py" --local --symbol ETHUSDT --symbol BTCUSDT --workers 2
```

The default source is `Strategies/data/duckdb/klines_1d.duckdb`, resolved from
the repository rather than the working directory. `--data-dir PATH` selects
another data root containing `duckdb/klines_1d.duckdb`. The shared candle reader
opens it read-only and validates its daily timeframe, schema, completed
migration and DuckDB runtime version. Missing files or symbols fail explicitly;
there is no network fallback or automatic exchange-universe discovery. Omitting
`--symbol` uses the distinct batch membership union; an empty batch universe
fails before computation. `--local` is optional because local data is the default.
`--binance-api-url` is no longer supported.

Only daily bars completed at `--cutoff` are used. The local database is not
refreshed by this script; missing or stale days remain explicit calendar gaps.
Invalid OHLC values are retained for the same rejection audit as CSV snapshots.
Source metadata records the absolute candle database path and the batch universe
source and membership count. Local transactions leave
`market_id` null because the candle schema does not identify Spot versus Futures.

Each symbol owns and closes its database connection. Concurrency is bounded
(default 20, allowed 1–32), and symbol results are consumed in alphabetical order.
Loaded candles are reused for every candidate and explicit configuration in
that invocation. Volume and all non-OHLC market fields are discarded before
computation. CSV snapshots and the synthetic demonstration remain available.

`--config settings.json` accepts `StudyConfig` fields. Repeat it to evaluate
only those explicit configurations; duplicate identities are deduplicated.
CLI overrides take precedence. A supplied `switches` or `variants` object must
contain exactly the FV01, FV02, FV03 and FV05 keys; switches must be JSON
booleans, variants 0–3.
The stable identity includes all four switches, all candidate parameters
(including disabled candidates), detector constants, costs, exits, horizons,
chronological boundaries, bootstrap settings and methodology version. Output
paths, concurrency and execution time are excluded. Metadata separately hashes
the implementation and candle snapshot and records source and cutoff.

## Causal candidate contract

Each window contains consecutive calendar days. Confirmation requires Q now,
three true Q values among the last four, and all four checks available. The
combined evidence span, including prior volatility-rank windows and the first
true-range previous close where needed, must contain no missing/invalid bars.
One detector failure may be tolerated; an unavailable check is never tolerated.

Ordinary anchors freeze at first confirmation; ordinary votes start at the
next completed close. A frozen anchor lasts through age 90 inclusive. Active
anchors are not rewritten by overlapping windows. At expiry/invalidation the
latest eligible confirmation is chosen; its entire combined evidence span
must start strictly after the previous anchor's confirmation. One confirmation
per candidate/variant/day makes ties deterministic. No eligible replacement
means no reference and an explicit reason. Gaps prevent votes and confirmations;
ordinary previously frozen anchors retain their calendar expiry through a gap.

| Candidate | Detector, reference and special timing |
| --- | --- |
| FV01 | Sample SD of W−1 log-close returns × sqrt(365); rank against exactly 120 earlier valid windows with `prior <= current`; rank <=25 and endpoint drift <=3%; median closes. Flat zero-volatility ties rank 100, not zero. |
| FV02 | `(max H-min L)/median C <=12%`; halves' `(max H+min L)/2` differ <=2% of median; linear q20/q80 and their midpoint; save below-q20 flag. |
| FV03 | Mean true range / median C <=3%, range <=12%, drift <=3%; sort `(H+L+C)/3`, trim exactly `floor(0.1W)` from each tail, average remainder. Requires the close preceding the window. |
| FV05 | W30; bin daily typical prices `P=(H+L+C)/3` into log bins `floor(log(P)/log(1+b))`. Q is modal share >=20%, independent of FV02's range and midpoint-shift conditions. Most occupied bin, then closest geometric bin center to median P, then lower price. Reference is the geometric bin center. This is occupancy of sampled daily prices, not volume profile or actual intraday time at price. |


Discount is `100*(reference-close)/reference`, with equality included. Numerical
threshold comparisons use a 1e-12 relative/absolute equality tolerance; modal
price-distance ties allow four ULPs of the median to avoid asymmetric rounding.
No additional indicators, confidence weights, availability gates, or minimum
candidate count are used. Every enabled candidate contributes exactly one 0/1
vote; unavailable candidates stay in denominator N and supply zero. Signal is
`N>0 and votes >= floor(N/2)+1`. Yes-voter price references get coefficient 1/V
each; reference spread, constituent prices and the entire vote vector are
stored. Selected-event references never change afterward. The schema 4
vote mask retains the nine historical bit positions for compatibility;
out-of-scope positions always remain zero and are never evaluated.

The execution threshold for a mixture of candidate settings is the arithmetic
mean of the yes-voters' percentage thresholds, frozen with the event. This is
an explicit prototype convention because the proposed designs do not specify
a mixed-threshold execution rule. It is not an extra signal gate. With unlike
references/thresholds, the next-open check can cancel even at an unchanged price.

## Two distinct research layers

**Comparable event study.** Each horizon independently admits the first signal,
then suppresses signals in `[selected date, selected date+h)`. A signal at the
previous exit date may be admitted. Suppression records the blocking selected
event even when its outcome is still immature or its exit candle is missing.
Research outcomes mark signal close to the exact t+h close. They are descriptive
`record_type=research`, not historical executions.

**Executable simulation.** Every admitted research event is separately offered
at next calendar-day open; no-fill rows are decisions, not invented trades.
Cancel `gap_above_threshold` if the selected combined discount no longer meets
its frozen threshold. Missing/invalid opens produce explicit no-fill reasons.
An open is validated on its own finite positive value: future HLC cannot decide
an already observable open fill. Invalid completed bars cannot trigger exits.

The same admitted and filled entries feed all exit modes and costs:

* `fixed`: exit at the open exactly h calendar days after entry open.
* `reference`: first completed close >= frozen combined reference, followed by
  next-open execution; maximum holding is min(h, configured maximum), default 180.
* `risk`: same reference and maximum, plus completed-close loss >=15% from entry
  raw open or expiry of the earliest constituent frozen anchor. Stop takes
  precedence over expiry, then recovery; execute at the following open. The
  invalidation deadline is frozen at entry and later anchors cannot extend it.

Missing exact exit opens remain incomplete; the model does not skip forward to
another open. There are no intrabar limit/stop assumptions or favorable OHLC
ordering. Slippage changes buy/sell prices by ±s. Gross return uses those prices;
net return is `sell*(1-fee)/(buy*(1+fee))-1`. Fee and slippage are proposed
per-side assumptions, not reconstructed historical charges. Quantity and
monetary P&L/fees are unmodeled and remain null.

A separate `one_position_replay` evaluates every signal using zero costs for a
zero-only cost grid, otherwise central 10/5 bp costs. It blocks while a position
is open and waits five completed valid bars after exit before
the next signal. The exit-day completed bar counts as the first cooldown bar.
An unresolved exit continues to block. Every blocked re-entry is recorded.
These are per-symbol/configuration hypothetical paths, not portfolio returns.

## Controls and reports

The run evaluates every attempted configuration, including zero-event rows, all
16 solo candidate settings, all eleven multi-candidate subsets at their selected
variants, each enabled candidate removed, a simple rolling
same-estimator dip without consolidation, and current `03_low_volatile.py`'s
180-log-return/360-prior-window/5th-percentile signal. Dip references use the
previous completed window, with the same candidate estimator and warm-up; the
simple dip omits all consolidation confirmation, freezing and special trigger
gates. Optional combined neighbors are also distinct configurations. The
publication minimum is applied only after all symbols have been evaluated.

Eligible-day baselines use every day with the enabled estimators warmed up,
without consolidation or anchor availability. Warm-up includes four available
detector checks; low-volatility comparisons additionally require that control's
own 180+360 history. Outcomes use exact calendar days. Baseline and
low-volatility controls have no discounted-entry gate
because their entry rules do not specify one. They otherwise use the same
next-open timing, costs and exit accounting. Comparison rows report intersected
eligible calendars, actual selected-event coverage and completed counts; date
matching is only for reporting and cannot remove a combined signal. Each
multi-candidate subset also has four direct comparisons against the individual
indicators at the same selected variants, with mean differences and coverage
on the intersection of eligible calendars. The unconditional baseline and
other original controls remain specific to the explicit combined rule.
Every subset uses the identical return, recovery, risk, exit and cost summaries.
Different
signal entry rules can consequently produce different fill coverage. The
zero-enabled combined rule has no baseline eligibility.

Reports contain counts, mean/median, sample dispersion, strictly-positive win
rate, worst loss, fifth percentile and lower-tail mean. Executable reports use
net returns, raw-price MAE/MFE, observed recovery frequency and Kaplan–Meier
recovery estimates. Recovery is measured at completed closes; right edges and
missing paths censor it. Per-trade durations and censor flags are retained.
Full-sample, yearly, symbol and chronological split summaries are separate.
Aggregates include event-weighted and equal-symbol means; sparse evidence is
flagged below 30 completed observations. Correlation/co-occurrence tables cover
all six retained candidate pairs; constant vote vectors
have null correlation with an explicit zero-variance flag.

Chronological defaults are development through 2020, validation through 2022,
held out afterward; override boundaries before examining results. No random
split or automated parameter selection is performed. Split reports purge
signals within 360 calendar days of a subsequent boundary, plus any crossing
label. Only completed, unpurged development labels are marked tuning-eligible.
All full-sample and yearly output remains retrospective, including baselines.
Neighbor/solo stability is exploratory and does not select a winner.

Uncertainty resamples 360-day UTC calendar blocks jointly across symbols with
a deterministic seed, retaining within-block dependence and common shocks.
Fewer than three occupied blocks yield no interval. Boundary dependence and
multiple comparisons remain limitations; intervals are not adjusted for
searching many settings. Historical delisting/listing coverage is not rebuilt.

## Artifact and transaction contract

Default output root: `regime research/output/fair_value_research/`. Each run has
an immutable bundle containing `fair_value_v4.duckdb`, `metadata.json` and
`report.json`. Canonical transactions are stored in DuckDB. Hades generates
requested CSV/JSON downloads from database queries; runs create no CSV files.
`current.json` points to the published bundles. Read its `artifacts` array
once, then open each named bundle. Failed data runs retain their diagnostic
bundle, and publication failures get a separate diagnostic JSON. The bundle
is written and reconciled before `current.json` is replaced atomically.

Tables and views include `run_metadata`, `symbol_coverage`, `config_settings`,
`study_candidates`, `parameter_definitions`, `parameter_results`,
`parameter_trades`, `parameter_result_trades`, `daily_candles`,
`parameter_grid`, `configurations`, `candidate_days`, `combined_days`,
`selection_decisions`, `fill_decisions`, `outcomes`, `replay_decisions`,
`transactions`, `summaries`, `eligible_day_outcomes`, `comparisons`,
`vote_dependence`, `aggregates`, `stability`, and `metadata`.
Compatibility views expose typed query columns and reconstruct a complete JSON
`payload` on demand. Compact physical records store categories as numeric codes
with an immutable versioned dictionary, without duplicate full-row JSON.
Anchor indices in the payload refer to the uncompressed symbol calendar;
anchor window, confirmation and freeze dates are also typed columns. Candidate
history includes disabled candidates as solo diagnostics; combined history
records each explicit configuration's switches/variant selection through its
configuration identity. See `FAIR_VALUE_ARTIFACT.md` for the schema-4 storage and
schema-2-compatible SQL
contract, exact identities, joins, and multi-configuration discovery.

Canonical `1.0` core fields use the shared in-memory transaction validator. Research marks
have date precision; simulated opens have real modeled UTC timestamps. Open
outcomes have null exits, holding periods and realized returns. No-fill attempts
are never fabricated as trades. Extensions, in exact order, are `config_id`,
`study_id`, `cohort`, `signal_date`, `expected_exit_date`, `outcome_status`,
`exit_mode`, `fee_bps`, `slippage_bps`. Anchor/vote details live in study tables,
not transaction extensions. All numeric returns are percentages except the
canonical explicitly named fraction companions.

Reconciliation checks the full candidate and configuration/day grids, majority
and reference arithmetic, selection/suppression links, admitted fills, cost/exit
grid sizes, canonical IDs, null open exits and summary counts/means.
Before publication, scenarios with fewer than 100 total trade records across
all processed symbols are discarded. Each study, horizon, cohort, exit mode and
fee/slippage pair is counted separately; open trades count, no-fills do not.
All scopes of a qualifying scenario are retained, regardless of their individual
counts. Candle and signal evidence remains available for auditing the sweep.
Use `--min-total-trades 0` to retain the full grid for diagnostic runs.
Invalid price values
serialize as null in strict JSON, with their distinct data-rejection reason;
they are never used as substituted prices.

## Verification

```powershell
python -m pytest tests/test_fair_value_candidate_split.py tests/test_fair_value_missing_source.py tests/test_fair_value_min_total_trades.py tests/test_fair_value_publication_recovery.py -q -p no:cacheprovider
node --test tests/test_fair_value_report_analytics.js
```

The tests cover numerical definitions, timing, majority boundaries, references,
gaps/invalid data, prefix and incremental invariance, independent horizons,
no-fills, exits, costs, cooldown, controls, zero-event CLI outputs, spawned-process
equivalence, reconciliation and preservation of prior publication on failure.
Local data tests also cover UTC cutoffs, database validation and connection
cleanup, missing/invalid observations, and equivalence with CSV inputs while
network access is blocked. No large data sweep is part of verification.

## Research scope and design rationale

The hypothesis is that sustained consolidation establishes a historical price
reference whose later discount may predict mean reversion. Detection, price
estimation, discount measurement and anchor lifetime are separate decisions.
A dimensionless detector score is never itself a reference price. Historical
low volatility need not persist during a decline; the freeze/update policies
above make that distinction explicit and limit reference drift.

Core signals use only historical OHLC prices and time: volume, VWAP, volume
profile, order books, funding, open interest, on-chain and fundamental data are
outside scope. Smooth trends, permanent repricing, flash declines, stale
plateaus and regime changes can defeat this hypothesis. Published indicators
and intuitive mechanisms do not establish profitable crypto performance.
Volatility-scaled or robust-distribution discounts, alternative regime/change
detectors, predeclared limit orders and walk-forward selection were research
alternatives, not implemented modes. Portfolio allocation, leverage, live
execution and dashboard integration are outside this study. Claims about any
future extension require separate causal definitions and empirical validation.

"""

from __future__ import annotations

import argparse
import importlib
import copy
import json
import math
import os
import pickle
import re
import shutil
import sqlite3
import sys
import uuid
from collections import defaultdict, deque
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor
from contextlib import closing
from multiprocessing import get_context
from time import perf_counter
from dataclasses import asdict, dataclass, field, fields
from datetime import datetime, timezone
from itertools import combinations
from pathlib import Path
from typing import Any

import duckdb
import numpy as np
import pandas as pd

RESEARCH_DIR = Path(__file__).resolve().parent
PROJECT_ROOT = RESEARCH_DIR.parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))
if str(RESEARCH_DIR) not in sys.path:
    sys.path.insert(0, str(RESEARCH_DIR))

from lib_candle import (  # noqa: E402
    DEFAULT_DATA_DIR, CandleStoreError, db_path_for_interval, list_symbols, load_raw_candles, normalize_symbol,
    open_database_for_read,
)
from source_profile import resolve_profile  # noqa: E402
from core.usdt_market_universe import load_usdt_market_symbols, uses_default_candle_root  # noqa: E402
from core.transaction_csv import (  # noqa: E402
    TRADE_CORE_COLUMNS, empty_trade_record, stable_id, validate_trade_records,
)
import core.fair_value_storage as storage  # noqa: E402


# =============================================================================
# Configuration, candle validation and causal candidates
# =============================================================================

METHOD_VERSION = "consolidation-discount-v4"
STANDALONE_METHOD_VERSION = "consolidation-discount-v2"
CANDIDATES = ("FV01", "FV02", "FV03", "FV05")
STANDALONE_MODULES = {"FV06": "ab_fv06_cusum", "FV09": "ac_fv09_uptick"}
CANDIDATE_SCOPES = (CANDIDATES, ("FV06",), ("FV09",))
RESEARCH_PROFILE = resolve_profile("crypto", root=PROJECT_ROOT)
DEFAULT_BATCHES_DB = RESEARCH_PROFILE.batch_db


def standalone_module(candidate: str):
    return importlib.import_module(STANDALONE_MODULES[candidate])


HORIZONS = (30,60, 90, 180)
MIN_TOTAL_TRADES = 100
PROPOSED_HORIZONS = (15, 30, 45, 60, 90, 180, 360)
DAY = pd.Timedelta(1, unit="D")
OHLC = ("Open", "High", "Low", "Close")


def default_horizons(candidates: tuple[str, ...] = CANDIDATES) -> tuple[int, ...]:
    """Read the editable holding periods from the selected producer."""
    if candidates == CANDIDATES:
        return HORIZONS
    return tuple(standalone_module(candidates[0]).HORIZONS)


def at_least(value: float, threshold: float) -> bool:
    """Include numerical equality without changing the proposed thresholds."""
    return value >= threshold or math.isclose(value, threshold, rel_tol=1e-12, abs_tol=1e-12)


def at_most(value: float, threshold: float) -> bool:
    return value <= threshold or math.isclose(value, threshold, rel_tol=1e-12, abs_tol=1e-12)


def parameter_grid(candidate: str) -> tuple[dict, ...]:
    if candidate in STANDALONE_MODULES:
        return standalone_module(candidate).parameter_grid()
    if candidate not in CANDIDATES:
        raise ValueError(f"Unknown candidate: {candidate}")
    if candidate == "FV05":
        return tuple(dict(window=30, bin_fraction=b, discount_pct=d)
                     for b in (.01, .02) for d in (5., 8.))
    return tuple(dict(window=w, discount_pct=d) for w in (30, 60) for d in (5., 8.))


@dataclass
class StudyConfig:
    switches: dict[str, bool] = field(default_factory=lambda: {
        c: c in ("FV01", "FV02") for c in CANDIDATES})
    variants: dict[str, int] = field(default_factory=lambda: dict.fromkeys(CANDIDATES, 0))
    horizons: tuple[int, ...] = HORIZONS
    fee_bps: tuple[float, ...] = (0.,)
    slippage_bps: tuple[float, ...] = (0.,)
    exit_modes: tuple[str, ...] = ("fixed", "reference", "risk")
    stop_pct: float = 15.
    max_holding_days: int = 180
    cooldown_bars: int = 5
    development_end: str = "2020-12-31"
    validation_end: str = "2022-12-31"
    bootstrap_samples: int = 200
    bootstrap_block_days: int = 360
    seed: int = 1729
    neighbors: bool = False

    @property
    def candidates(self) -> tuple[str, ...]:
        for scope in CANDIDATE_SCOPES:
            if set(self.switches) == set(scope):
                return scope
        raise ValueError("Candidate switches must match a supported study scope")

    def validate(self) -> None:
        candidates = self.candidates
        if any(type(v) is not bool for v in self.switches.values()):
            raise ValueError("Candidate master switches must be boolean")
        if set(self.variants) != set(candidates) or any(
                type(v) is not int or v not in range(4) for v in self.variants.values()):
            raise ValueError("Every candidate needs a variant integer from 0 through 3")
        if not self.horizons or len(set(self.horizons)) != len(self.horizons) or any(
                type(h) is not int or h not in PROPOSED_HORIZONS for h in self.horizons):
            raise ValueError("horizons must be distinct proposed calendar-day horizons")
        for values in (self.fee_bps, self.slippage_bps):
            if not values or len(set(values)) != len(values) or any(
                    isinstance(x, bool) or not math.isfinite(x) or not 0 <= x < 10000
                    for x in values):
                raise ValueError("Costs must be distinct finite bps in [0,10000)")
        central_fee, central_slippage = self.central_costs
        if central_fee not in self.fee_bps or central_slippage not in self.slippage_bps:
            raise ValueError("Costs must be zero-only or include the central 10 bp fee / 5 bp slippage case")
        if not self.exit_modes or len(set(self.exit_modes)) != len(self.exit_modes) or any(
                x not in ("fixed", "reference", "risk") for x in self.exit_modes):
            raise ValueError("exit_modes must be distinct fixed, reference, or risk")
        if not math.isfinite(self.stop_pct) or not 0 < self.stop_pct < 100:
            raise ValueError("stop_pct must be finite and in (0,100)")
        for key in ("max_holding_days", "cooldown_bars", "bootstrap_samples",
                    "bootstrap_block_days", "seed"):
            value = getattr(self, key)
            if type(value) is not int or value < (0 if key in ("cooldown_bars", "seed") else 1):
                raise ValueError(f"Invalid {key}")
        for value in (self.development_end, self.validation_end):
            if pd.Timestamp(value).strftime("%Y-%m-%d") != value:
                raise ValueError("Split boundaries must be ISO dates")
        if self.development_end >= self.validation_end:
            raise ValueError("development_end must precede validation_end")
        if type(self.neighbors) is not bool:
            raise ValueError("neighbors must be boolean")

    @property
    def central_costs(self) -> tuple[float, float]:
        """Honor zero-only runs while preserving explicit nonzero grids' replay."""
        return (0., 0.) if self.fee_bps == (0.,) and self.slippage_bps == (0.,) else (10., 5.)

    @property
    def methodology(self) -> str:
        # The FV06/FV09 rules and identities are unaffected by the FV05 change.
        return METHOD_VERSION if "FV05" in self.candidates else STANDALONE_METHOD_VERSION

    def identity(self) -> dict:
        self.validate()
        return {**asdict(self), "methodology": self.methodology,
                "parameters": {c: parameter_grid(c)[self.variants[c]] for c in self.candidates},
                "rules": {"rank_prior_windows": 120, "rank_max_pct": 25,
                          "confirmation_checks": 4, "confirmation_min_true": 3,
                          "anchor_max_age_days": 90, "drift_max_pct": 3,
                          "zone_range_max_pct": 12, "center_shift_max_pct": 2,
                          "true_range_max_pct": 3,
                          "trim_each_tail_fraction": .1,
                          "modal_min_share": .2,
                          **({"fv05_detector": "occupancy_only",
                              "combination_sweep": "all_nonempty_subsets_selected_variants"}
                             if self.candidates == CANDIDATES else {}),
                          "cusum_drift": .002, "combined_threshold": "mean_yes_thresholds",
                          "numeric_equality_tolerance": 1e-12, "modal_distance_tie_ulps": 4,
                          "purge_days": 360, "low_volatility": [180, 360, 5.]}}

    @property
    def config_id(self) -> str:
        return stable_id("fair-value-config", self.identity())


def bar_reason(bar: dict[str, float] | None) -> str | None:
    if bar is None:
        return "missing_candle"
    if any(not math.isfinite(bar[x]) or bar[x] <= 0 for x in OHLC):
        return "invalid_ohlc"
    if not bar["Low"] <= min(bar["Open"], bar["Close"]) <= max(
            bar["Open"], bar["Close"]) <= bar["High"]:
        return "invalid_ohlc_order"
    return None


class NoCompletedCandlesError(ValueError):
    """A particular symbol has no completed candle history to evaluate."""


def normalize_candles(candles: pd.DataFrame, cutoff: pd.Timestamp) -> pd.DataFrame:
    """Retain invalid observations for audit; gaps are explicit calendar rows."""
    if cutoff.tzinfo is None:
        raise ValueError("cutoff must be timezone-aware")
    if not set(OHLC).issubset(candles.columns):
        raise ValueError("Candle snapshot requires Open, High, Low, Close")
    data = candles.loc[:, list(OHLC)].copy()
    data.index = pd.to_datetime(data.index, utc=True, errors="raise")
    if data.index.hasnans or data.index.has_duplicates or any(data.index != data.index.normalize()):
        raise ValueError("Candle dates must be unique UTC daily boundaries")
    data = data.sort_index().loc[lambda x: x.index + DAY <= cutoff]
    data = data.apply(pd.to_numeric, errors="raise").astype(float)
    if data.empty:
        raise NoCompletedCandlesError("No completed candles at cutoff")
    data["observed"] = True
    data = data.reindex(pd.date_range(data.index.min(), (cutoff - DAY).normalize(), freq="D"))
    data["observed"] = data["observed"].eq(True)
    data["data_reason"] = [bar_reason(row) if observed else "missing_candle"
                           for row, observed in zip(data.to_dict("records"), data.observed)]
    return data


def occupancy(prices: np.ndarray, b: float) -> dict:
    step = math.log1p(b)
    bins = np.floor(np.log(prices) / step).astype(np.int64)
    unique, counts = np.unique(bins, return_counts=True)
    most = int(counts.max())
    median = float(np.median(prices))
    distances = {int(j): abs(math.exp((int(j) + .5) * step) - median)
                 for j in unique[counts == most]}
    closest = min(distances.values())
    # Symmetric price distances may differ by a final floating-point ULP.
    winner = min(j for j, distance in distances.items()
                 if math.isclose(distance, closest, rel_tol=0., abs_tol=4 * math.ulp(median)))
    return {"mode": math.exp((int(winner) + .5) * step), "bin": int(winner),
            "modal_share": most / len(prices)}


class CandidateEngine:
    """One append-only stream shared by all parameter variants; no future labels."""

    def __init__(self, candidates: tuple[str, ...] = CANDIDATES) -> None:
        if candidates not in CANDIDATE_SCOPES:
            raise ValueError("Unsupported candidate scope")
        self.candidates = candidates
        self.dates: list[pd.Timestamp] = []
        self.bars: list[dict | None] = []
        self.reasons: list[str | None] = []
        self.detectors: dict[tuple, list[dict]] = {}
        self.states: dict[tuple, dict] = {}
        self.volatility: dict[int, deque] = {}

    def _window(self, w: int, extra: int = 0) -> tuple[np.ndarray | None, str | None]:
        if len(self.bars) < w + extra:
            return None, "insufficient_history"
        reasons = self.reasons[-w - extra:]
        if any(reasons):
            reason = "missing_candle" if "missing_candle" in reasons else "invalid_input_window"
            return None, reason
        return np.array([[bar[x] for x in OHLC] for bar in self.bars[-w:]]), None

    def detector(self, kind: str, w: int, b: float = .01) -> dict:
        key = (kind, w, b)
        history = self.detectors.setdefault(key, [])
        if len(history) == len(self.bars):
            return history[-1]
        a, reason = self._window(w, int(kind == "FV03"))
        out: dict[str, Any] = {"q": False, "available": reason is None, "reason": reason,
                               "reference": None, "window_start": len(self.bars) - w,
                               "evidence_start": len(self.bars) - w - int(kind == "FV03")}
        if a is not None and kind == "FV05":
            # The modal share is the entire qualification rule for FV05.
            # Typical-price bins do not depend on FV02's price range or center shift.
            out.update(occupancy(a[:, 1] / 3 + a[:, 2] / 3 + a[:, 3] / 3, b))
            out.update(q=at_least(out["modal_share"], .2), reference=out["mode"])
        elif a is not None:
            closes, high, low = a[:, 3], a[:, 1], a[:, 2]
            median = float(np.median(closes))
            if not math.isfinite(median) or median <= 0:
                out.update(available=False, reason="invalid_detector_denominator")
                history.append(out)
                return out
            drift = abs(float(closes[-1] / closes[0] - 1))
            range_fraction = float((max(high) - min(low)) / median)
            out.update(median=median, drift=drift, range_fraction=range_fraction)
            out["reference"] = median
            if kind == "FV01":
                vol = float(np.std(np.diff(np.log(closes)), ddof=1) * math.sqrt(365))
                prior = self.volatility.setdefault(w, deque(maxlen=120))
                out["volatility"] = vol
                out["prior_windows"] = len(prior)
                if len(prior) == 120:
                    rank = 100 * sum(v <= vol for _, v in prior) / 120
                    out.update(rank_pct=rank, evidence_start=prior[0][0],
                               q=at_most(rank, 25) and at_most(drift, .03))
                else:
                    out.update(available=False, reason="insufficient_rank_history")
                prior.append((len(self.bars) - w, vol))
            elif kind == "FV02":
                half = w // 2
                centers = [max(high[s]) / 2 + min(low[s]) / 2
                           for s in (slice(None, half), slice(half, None))]
                shift = float(abs(centers[1] - centers[0]) / median)
                q20, q80 = np.quantile(closes, [.2, .8], method="linear")
                out.update(q=at_most(range_fraction, .12) and at_most(shift, .02),
                           half_center_shift=shift, q20=float(q20), q80=float(q80),
                           reference=float((q20 + q80) / 2))
            elif kind == "FV03":
                previous = np.r_[self.bars[-w - 1]["Close"], closes[:-1]]
                tr = np.maximum.reduce([high - low, abs(high - previous), abs(low - previous)])
                trim = math.floor(.1 * w)
                prices = np.sort((high + low + closes) / 3)
                ratio = float(np.mean(tr) / median)
                out.update(q=at_most(ratio, .03) and at_most(range_fraction, .12) and at_most(drift, .03),
                           true_range_fraction=ratio, trim_each_tail=trim,
                           reference=float(np.mean(prices[trim:w - trim])))
        if a is not None and (not math.isfinite(out["reference"]) or out["reference"] <= 0):
            out.update(q=False, available=False, reference=None, reason="invalid_reference")
        if out["available"] and not out["q"]:
            out["reason"] = "insufficient_modal_occupancy" if kind == "FV05" else "detector_failed"
        history.append(out)
        return out

    def confirmed(self, kind: str, w: int, b: float = .01) -> tuple[bool, dict]:
        current = self.detector(kind, w, b)
        checks = self.detectors[(kind, w, b)][-4:]
        out = copy.deepcopy(current)
        ok = len(checks) == 4 and all(c["available"] for c in checks)
        if ok:
            start = min(c["evidence_start"] for c in checks)
            out["evidence_start"] = start
            ok = start >= 0 and not any(self.reasons[start:])
            if not ok:
                out["reason"] = "broken_confirmation_evidence"
        out["confirmation_available"] = bool(ok)
        return bool(ok and current["q"] and sum(c["q"] for c in checks) >= 3), out

    def candidate_state(self, candidate: str, variant: int) -> dict:
        return self.states.setdefault((candidate, variant), {
            "anchor": None, "latest": None, "old_confirmation": -1, "g": 0.,
            "breach": None, "armed": True, "expired": False})

    def expire_anchor(self, state: dict) -> str | None:
        anchor = state["anchor"]
        if anchor is not None and len(self.bars) - 1 - anchor["age_start"] > 90:
            state["old_confirmation"] = anchor["confirmation_index"]
            state.update(anchor=None, breach=None, expired=True)
            return "anchor_expired"
        return None

    def anchor_proposal(self, detector: dict) -> dict:
        i = len(self.bars) - 1
        return {"reference": detector["reference"], "q20": detector.get("q20"),
                "q80": detector.get("q80"), "confirmation_index": i,
                "window_start": detector["window_start"], "window_end": i,
                "evidence_start": detector["evidence_start"], "age_start": i,
                "tracking": False, "freeze_index": None}

    def frozen_anchor(self, state: dict, confirmed: bool, detector: dict) -> tuple[bool, str | None]:
        invalidation = self.expire_anchor(state)
        if confirmed:
            proposal = self.anchor_proposal(detector)
            if proposal["evidence_start"] > state["old_confirmation"]:
                state["latest"] = proposal
        replacement = False
        if state["anchor"] is None and state["latest"] is not None:
            proposed = state["latest"]
            if (len(self.bars) - 1 - proposed["confirmation_index"] <= 90 and
                    proposed["evidence_start"] > state["old_confirmation"]):
                state.update(anchor=copy.deepcopy(proposed), breach=None, armed=True, expired=False)
                replacement = state["old_confirmation"] >= 0
        return replacement, invalidation

    def candidate_measure(self, anchor: dict | None, params: dict) -> tuple[bool, float | None, bool]:
        valid = not self.reasons[-1]
        ready = anchor is not None and len(self.bars) - 1 > anchor["confirmation_index"] and valid
        discount = (100 * (anchor["reference"] - self.bars[-1]["Close"]) / anchor["reference"]
                    if anchor is not None and valid else None)
        return bool(ready), discount, discount is not None and at_least(discount, params["discount_pct"])

    def candidate_row(self, candidate: str, variant: int, params: dict, state: dict,
                      confirmed: bool, detector: dict, replacement: bool, invalidation: str | None,
                      ready: bool, discount: float | None, vote: bool, *, alarm: bool = False,
                      breach_status: str | None = None, cusum: float | None = None,
                      waiting_reason: str | None = None) -> dict:
        anchor = state["anchor"]
        reason = self.reasons[-1]
        if reason:
            rejection = reason
        elif anchor is None:
            rejection = invalidation or ("anchor_expired" if state["expired"] else
                                          detector.get("reason") or "not_confirmed")
        elif not ready:
            rejection = "confirmation_bar"
        elif vote:
            rejection = "signal"
        else:
            rejection = waiting_reason or "discount_below_threshold"
        detector_reason = detector["reason"] if not detector["available"] else None
        return {"date": self.dates[-1].date().isoformat(), "candidate": candidate, "variant": variant,
                "vote": int(vote), "available": bool(ready), "reason": rejection,
                "availability_reason": None if ready else reason or detector_reason or rejection,
                "reference": anchor["reference"] if anchor else None, "discount_pct": discount,
                "threshold_pct": params["discount_pct"], "confirmed": confirmed, "detector": detector,
                "replacement": replacement, "invalidation": invalidation, "alarm": alarm,
                "breach_status": breach_status, "cusum": cusum,
                "anchor_age": len(self.bars) - 1 - anchor["age_start"] if anchor else None,
                "anchor": copy.deepcopy(anchor), "anchor_after_close": copy.deepcopy(anchor),
                "below_q20": bool(anchor and anchor.get("q20") and not reason and
                                    self.bars[-1]["Close"] < anchor["q20"])}

    def _candidate(self, candidate: str, variant: int) -> dict:
        if candidate in STANDALONE_MODULES:
            return standalone_module(candidate).evaluate(self, variant, at_least=at_least)
        params = parameter_grid(candidate)[variant]
        confirmed, detector = self.confirmed(candidate, params["window"], params.get("bin_fraction", .01))
        state = self.candidate_state(candidate, variant)
        replacement, invalidation = self.frozen_anchor(state, confirmed, detector)
        ready, discount, threshold_met = self.candidate_measure(state["anchor"], params)
        return self.candidate_row(candidate, variant, params, state, confirmed, detector,
                                  replacement, invalidation, ready, discount, ready and threshold_met)

    def append(self, date: pd.Timestamp, bar: dict | None) -> list[dict]:
        date = pd.Timestamp(date)
        if date.tzinfo is None:
            date = date.tz_localize("UTC")
        date = date.tz_convert("UTC")
        if date != date.normalize() or (self.dates and date != self.dates[-1] + DAY):
            raise ValueError("Append exactly one UTC calendar day, including explicit missing bars")
        bar = {x: float(bar[x]) for x in OHLC} if bar is not None else None
        self.dates.append(date)
        self.bars.append(bar)
        self.reasons.append(bar_reason(bar))
        # Cache each detector once per day, in deterministic order. All variant
        # streams start at the same first candle, including disabled solo controls.
        return [self._candidate(c, v) for c in self.candidates for v in range(4)]


def candidate_history(calendar: pd.DataFrame, candidates: tuple[str, ...] = CANDIDATES) -> list[dict]:
    engine = CandidateEngine(candidates)
    rows = []
    for date, bar in calendar.iterrows():
        rows.extend(engine.append(date, bar.to_dict() if bar.observed else None))
    return rows


def combine(votes: dict[str, dict], switches: dict[str, bool]) -> dict:
    enabled = [c for c in storage.VOTE_KEYS if switches.get(c, False)]
    if any(votes[c]["vote"] not in (0, 1) for c in enabled):
        raise ValueError("Candidate votes must be binary")
    yes = [c for c in enabled if votes[c]["vote"] == 1]
    refs = [votes[c]["reference"] for c in yes]
    if any(r is None or not math.isfinite(r) or r <= 0 for r in refs):
        raise ValueError("Every yes vote must supply a finite positive reference price")
    n, v = len(enabled), len(yes)
    reference = math.fsum(r / v for r in refs) if v else None
    return {"signal": n > 0 and v >= n // 2 + 1, "votes": v, "denominator": n,
             # Schema 4 reserves all nine original bit positions. Out-of-scope
             # slots are always zero and do not represent computed candidates.
             "majority": n // 2 + 1 if n else 0, "vote_vector": {c: int(votes[c]["vote"])
             if switches.get(c, False) else 0 for c in storage.VOTE_KEYS}, "reference": reference,
            "constituent_references": {c: votes[c]["reference"] for c in yes},
            "reference_spread": max(refs) - min(refs) if v else None,
            "reference_spread_pct": 100 * (max(refs) - min(refs)) / reference if v else None,
            "threshold_pct": math.fsum(votes[c]["threshold_pct"] for c in yes) / v if v else None,
            "reason": "zero_enabled" if not n else ("strict_majority" if v >= n // 2 + 1 else "no_majority")}


# =============================================================================
# Study definitions, controls and independent event scheduling
# =============================================================================

TRADE_EXTENSIONS = (
    "config_id", "study_id", "cohort", "signal_date", "expected_exit_date",
    "outcome_status", "exit_mode", "fee_bps", "slippage_bps",
)


def date_string(date) -> str:
    return pd.Timestamp(date).date().isoformat()


def utc(date) -> pd.Timestamp:
    return pd.Timestamp(date, tz="UTC")


def study_definitions(config: StudyConfig) -> list[dict]:
    """All indicator subsets, solo settings, and the explicit rule's controls."""
    identity = config.identity()
    definitions = []

    def add(label, switches, variants, kind="candidate"):
        definitions.append({"label": label, "switches": dict(switches), "variants": dict(variants),
                            "kind": kind, "study_id": stable_id("fv-study", identity, label,
                            switches, variants, kind)})

    add("combined", config.switches, config.variants)
    for c in config.candidates:
        for v in range(4):
            variants = {**config.variants, c: v}
            add(f"solo_{c}_v{v}", {x: x == c for x in config.candidates}, variants)
        if config.switches[c]:
            add(f"without_{c}", {**config.switches, c: False}, config.variants)
            if config.neighbors:
                for v in range(4):
                    if v != config.variants[c]:
                        add(f"neighbor_{c}_v{v}", config.switches, {**config.variants, c: v})
    # Preserve the explicit combined and removal labels. If either already
    # represents a multi-candidate subset at the selected variants, do not
    # duplicate the same backtest under a second combination label.
    if config.candidates == CANDIDATES:
        represented = {tuple(c for c in config.candidates if d["switches"][c])
                       for d in definitions if d["variants"] == config.variants}
        for size in range(2, len(config.candidates) + 1):
            for subset in combinations(config.candidates, size):
                if subset not in represented:
                    add("combo_" + "_".join(subset),
                        {c: c in subset for c in config.candidates}, config.variants)
    add("same_estimator_dip", config.switches, config.variants, "dip")
    add("existing_low_volatility", config.switches, config.variants, "low_volatility")
    add("eligible_days", config.switches, config.variants, "eligible")
    return definitions


def outcome_settings(config: StudyConfig) -> list[tuple]:
    """The identical cohort/exit/cost grid for every study and horizon."""
    settings = [("event", "close_mark", None, None)]
    settings += [("matched_entries", m, f, s) for m in config.exit_modes
                 for f in config.fee_bps for s in config.slippage_bps]
    settings += [("one_position_replay", m, *config.central_costs) for m in config.exit_modes]
    return settings


def low_volatility_signals(calendar: pd.DataFrame) -> dict[str, dict]:
    """Current 03_low_volatile default estimator: 180 returns, expanding prior ranks."""
    close = calendar.Close.where(calendar.data_reason.isna())
    vol = np.log(close / close.shift()).rolling(180, min_periods=180).std(ddof=1) * math.sqrt(365)
    prior = []
    rows = {}
    for date, value in vol.items():
        rank = None
        if math.isfinite(value):
            if len(prior) >= 360:
                rank = 100 * sum(x <= value for x in prior) / len(prior)
            prior.append(value)
        rows[date_string(date)] = {"rank_pct": rank, "signal": rank is not None and rank <= 5.}
    return rows


def build_schedules(calendar: pd.DataFrame, config: StudyConfig, histories: list[dict]) -> tuple[list, list]:
    grouped = defaultdict(dict)
    for row in histories:
        grouped[row["date"]][(row["candidate"], row["variant"])] = row
    definitions = study_definitions(config)
    low_vol = low_volatility_signals(calendar)
    schedules = []
    previous = None
    for date, day in calendar.iterrows():
        ds = date_string(date)
        rows = grouped[ds]
        for definition in definitions:
            chosen = {c: rows[(c, definition["variants"][c])] for c in config.candidates}
            enabled = [c for c in config.candidates if definition["switches"][c]]
            # Baseline eligibility is based on estimator warm-up, never anchor
            # availability or outcomes, and never gates the combined signal.
            eligible = bool(enabled and day.data_reason is None and all(
                chosen[c]["detector"]["confirmation_available"] for c in enabled))
            if definition["kind"] == "dip":
                chosen = copy.deepcopy(chosen)
                for c in config.candidates:
                    ref = previous[(c, definition["variants"][c])]["detector"]["reference"] if previous else None
                    discount = 100 * (ref - day.Close) / ref if ref and day.data_reason is None else None
                    chosen[c].update(reference=ref, vote=int(eligible and discount is not None and
                                      at_least(discount, chosen[c]["threshold_pct"])))
            combined = combine(chosen, definition["switches"])
            if definition["kind"] in ("eligible", "low_volatility"):
                if definition["kind"] == "low_volatility":
                    eligible = eligible and low_vol[ds]["rank_pct"] is not None
                signal = eligible and (definition["kind"] == "eligible" or low_vol[ds]["signal"])
                combined.update(signal=bool(signal), reference=float(day.Close) if signal else None,
                                threshold_pct=None, reason="control_signal" if signal else "control_unavailable")
            ages = [chosen[c]["anchor_age"] for c in enabled if chosen[c]["vote"] and
                    chosen[c]["anchor_age"] is not None]
            expiry = date + (90 - max(ages)) * DAY if ages else None
            schedules.append({"date": ds, "study_id": definition["study_id"], "label": definition["label"],
                              "kind": definition["kind"], "eligible": eligible, **combined,
                              "anchor_valid_through": date_string(expiry) if expiry is not None else None,
                              "low_vol_rank_pct": low_vol[ds]["rank_pct"]})
        previous = rows
    return definitions, schedules


class EventScheduler:
    """Incremental independent-horizon admission, with no outcome inputs."""

    def __init__(self, horizons: tuple[int, ...]) -> None:
        self.horizons = horizons
        self.blocking: dict[tuple, dict] = {}

    def append(self, row: dict) -> tuple[list, list]:
        decisions, events = [], []
        if not row["signal"]:
            return decisions, events
        date = utc(row["date"])
        for h in self.horizons:
            key = row["study_id"], h
            prior = self.blocking.get(key)
            selected = prior is None or date >= utc(prior["date"]) + h * DAY
            event_id = stable_id("fv-event", row["study_id"], row["date"], h)
            decisions.append({"event_id": event_id, "study_id": row["study_id"], "date": row["date"],
                              "horizon": h, "selected": selected, "suppressed": not selected,
                              "blocking_event": None if selected else prior["event_id"],
                              "reason": "selected" if selected else "overlapping_horizon"})
            if selected:
                event = {**row, "event_id": event_id, "horizon": h}
                self.blocking[key] = event
                events.append(event)
        return decisions, events


def select_events(schedules: list[dict], horizons: tuple[int, ...]) -> tuple[list, list]:
    scheduler = EventScheduler(horizons)
    decisions, events = [], []
    for row in schedules:
        day_decisions, day_events = scheduler.append(row)
        decisions.extend(day_decisions)
        events.extend(day_events)
    return decisions, events


# =============================================================================
# Research outcomes, executable fills, exits and replay
# =============================================================================

def exact_price(calendar: pd.DataFrame, date: pd.Timestamp, column: str) -> tuple[float | None, str]:
    if date > calendar.index.max():
        return None, "immature"
    if date not in calendar.index or not calendar.at[date, "observed"]:
        return None, "missing_exit_candle"
    # An open is observable independently of that day's later HLC. Never let
    # an entry fill depend on information revealed after the open.
    value = float(calendar.at[date, column])
    if not math.isfinite(value) or value <= 0 or (column != "Open" and
                                               calendar.at[date, "data_reason"] is not None):
        return None, "invalid_exit_candle"
    return value, "closed"


def research_outcomes(calendar: pd.DataFrame, events: list[dict]) -> list[dict]:
    results = []
    for event in events:
        start = utc(event["date"])
        end = start + event["horizon"] * DAY
        exit_price, status = exact_price(calendar, end, "Close")
        entry = float(calendar.at[start, "Close"])
        results.append({**event, "cohort": "event", "exit_mode": "close_mark",
                        "entry_date": event["date"], "expected_exit_date": date_string(end),
                        "exit_date": date_string(end) if status == "closed" else None,
                        "entry_price": entry, "exit_price": exit_price, "outcome_status": status,
                        "gross_return_pct": 100 * (exit_price / entry - 1) if exit_price else None,
                        "net_return_pct": None, "fee_bps": None, "slippage_bps": None,
                        "exit_reason": "research_horizon" if exit_price else None})
    return results


def admitted_fill(calendar: pd.DataFrame, event: dict) -> dict:
    date = utc(event["date"]) + DAY
    price, status = exact_price(calendar, date, "Open")
    if price is None:
        reason = "no_fill_missing_open" if status != "invalid_exit_candle" else "no_fill_invalid_open"
    elif event["threshold_pct"] is not None and not at_least(
            100 * (event["reference"] - price) / event["reference"], event["threshold_pct"]):
        reason = "gap_above_threshold"
    else:
        reason = "filled"
    return {"event_id": event["event_id"], "study_id": event["study_id"], "signal_date": event["date"],
            "horizon": event["horizon"], "entry_date": date_string(date),
            "open_price": price, "fill_status": reason}


def exit_plan(calendar: pd.DataFrame, event: dict, fill: dict, mode: str, config: StudyConfig) -> dict:
    entry_date = utc(fill["entry_date"])
    hold = event["horizon"] if mode == "fixed" else min(event["horizon"], config.max_holding_days)
    scheduled = entry_date + hold * DAY
    reason = "fixed_horizon" if mode == "fixed" else "maximum_holding"
    trigger_date = None
    if mode != "fixed":
        for date, day in calendar.loc[(calendar.index >= entry_date) & (calendar.index < scheduled)].iterrows():
            if day.data_reason is not None:
                continue
            stop = mode == "risk" and at_least(100 * (1 - day.Close / fill["open_price"]), config.stop_pct)
            invalid = mode == "risk" and event["anchor_valid_through"] is not None and (
                date > utc(event["anchor_valid_through"]))
            target = day.Close >= event["reference"]
            if stop or invalid or target:
                scheduled, trigger_date = date + DAY, date_string(date)
                reason = "close_stop" if stop else "anchor_expiry" if invalid else "close_reference_recovery"
                break
    exit_price, status = exact_price(calendar, scheduled, "Open")
    return {"expected_exit_date": date_string(scheduled), "exit_date": date_string(scheduled) if exit_price else None,
            "exit_open": exit_price, "outcome_status": status, "exit_reason": reason if exit_price else None,
            "planned_exit_reason": reason, "exit_trigger_date": trigger_date}


def excursions(calendar: pd.DataFrame, event: dict, fill: dict, plan: dict) -> dict:
    entry_date = utc(fill["entry_date"])
    end = min(utc(plan["expected_exit_date"]), calendar.index.max() + DAY)
    interval = calendar.loc[(calendar.index >= entry_date) & (calendar.index < end)]
    # Censor at the first unavailable daily path; never infer recovery across it.
    observed = []
    recovery = None
    gap = False
    for date, row in interval.iterrows():
        if row.data_reason is not None:
            gap = True
            break
        observed.append(row)
        if recovery is None and row.Close >= event["reference"]:
            recovery = int((date - entry_date).days) + 1
    duration = recovery if recovery is not None else len(observed)
    complete = not gap and plan["outcome_status"] == "closed"
    lows = [fill["open_price"], *(x.Low for x in observed)]
    highs = [fill["open_price"], *(x.High for x in observed)]
    if complete and plan["exit_open"] is not None:
        lows.append(plan["exit_open"])
        highs.append(plan["exit_open"])
    return {"mae_pct": 100 * (min(lows) / fill["open_price"] - 1),
            "mfe_pct": 100 * (max(highs) / fill["open_price"] - 1),
            "excursions_complete": complete, "recovered": recovery is not None,
            "recovery_days": recovery, "recovery_duration_days": duration,
            "recovery_censored": recovery is None, "path_gap": gap}


def executable_outcomes(calendar: pd.DataFrame, events: list[dict], config: StudyConfig) -> tuple[list, list]:
    fills, outcomes = [], []
    for event in events:
        fill = admitted_fill(calendar, event)
        fills.append(fill)
        if fill["fill_status"] != "filled":
            continue
        for mode in config.exit_modes:
            plan = exit_plan(calendar, event, fill, mode, config)
            path = excursions(calendar, event, fill, plan)
            for fee in config.fee_bps:
                for slip in config.slippage_bps:
                    buy = fill["open_price"] * (1 + slip / 10000)
                    sell = plan["exit_open"] * (1 - slip / 10000) if plan["exit_open"] else None
                    gross = sell / buy - 1 if sell else None
                    net = sell * (1 - fee / 10000) / (buy * (1 + fee / 10000)) - 1 if sell else None
                    outcomes.append({**event, **plan, **path, "cohort": "matched_entries", "exit_mode": mode,
                                     "entry_date": fill["entry_date"], "entry_price": buy, "exit_price": sell,
                                     "fee_bps": fee, "slippage_bps": slip,
                                     "gross_return_pct": 100 * gross if gross is not None else None,
                                     "net_return_pct": 100 * net if net is not None else None})
    return fills, outcomes


def replay_positions(calendar: pd.DataFrame, schedules: list[dict], config: StudyConfig) -> tuple[list, list]:
    """Separate one-position replay; unresolved exits block subsequent entries."""
    decisions, trades = [], []
    states = {}
    for signal in schedules:
        if not signal["signal"]:
            continue
        date = utc(signal["date"])
        for h in config.horizons:
            for mode in config.exit_modes:
                key = signal["study_id"], h, mode
                blocking = states.get(key)
                reason = None
                if blocking:
                    if blocking["exit_date"] is None or date < utc(blocking["exit_date"]):
                        reason = "position_open"
                    else:
                        exit_date = utc(blocking["exit_date"])
                        complete = calendar.loc[(calendar.index >= exit_date) & (calendar.index <= date)]
                        if int(complete.data_reason.isna().sum()) < config.cooldown_bars:
                            reason = "cooldown"
                event = {**signal, "horizon": h, "event_id": stable_id(
                    "fv-replay", signal["study_id"], signal["date"], h, mode)}
                decision = {"event_id": event["event_id"], "study_id": signal["study_id"], "date": signal["date"],
                            "horizon": h, "exit_mode": mode, "reason": reason,
                            "blocking_event": blocking["event_id"] if reason else None}
                if reason:
                    decisions.append(decision)
                    continue
                fill = admitted_fill(calendar, event)
                decision["reason"] = fill["fill_status"]
                decision.update(entry_date=fill["entry_date"], open_price=fill["open_price"],
                                fill_status=fill["fill_status"])
                decisions.append(decision)
                if fill["fill_status"] == "filled":
                    # Same pricing contract as matched entries; only central costs.
                    central = copy.deepcopy(config)
                    fee, slip = config.central_costs
                    central.exit_modes, central.fee_bps, central.slippage_bps = (mode,), (fee,), (slip,)
                    _, rows = executable_outcomes(calendar, [event], central)
                    row = rows[0]
                    row["cohort"] = "one_position_replay"
                    states[key] = row
                    trades.append(row)
    return decisions, trades


def canonical_trades(rows: list[dict], symbol: str, config: StudyConfig,
                     *, market_id: str | None = "binance_spot") -> list[dict]:
    records = []
    config_id = config.config_id
    for row in rows:
        closed = row["outcome_status"] == "closed"
        research = row["cohort"] == "event"
        entry_date = utc(row["entry_date"])
        exit_date = utc(row["exit_date"]) if closed else None
        trade = empty_trade_record(
            trade_id=stable_id("fv-trade", config_id, symbol, row["event_id"], row["cohort"],
                               row["exit_mode"], row["fee_bps"], row["slippage_bps"]),
            strategy_id=("consolidation_discount" if config.candidates == CANDIDATES else
                         f"consolidation_discount_{config.candidates[0].lower()}"), run_id=config_id,
            source_event_id=stable_id("fv-source", symbol, row["event_id"]),
            record_type="research" if research else "simulated", symbol=symbol,
            market_id=market_id, position_side="long", entry_side="buy",
            exit_side="sell" if closed else None, status="closed" if closed else "open",
            entry_time_precision="date" if research else "timestamp",
            entry_date=row["entry_date"] if research else None,
            entry_timestamp_utc=None if research else entry_date.isoformat().replace("+00:00", "Z"),
            entry_price=row["entry_price"], exit_time_precision=("date" if research else "timestamp") if closed else None,
            exit_date=row["exit_date"] if closed and research else None,
            exit_timestamp_utc=exit_date.isoformat().replace("+00:00", "Z") if closed and not research else None,
            exit_price=row["exit_price"] if closed else None,
            holding_period_days=(exit_date - entry_date).days if closed else None,
            research_horizon_days=row["horizon"], exit_reason=row["exit_reason"] if closed else None,
            gross_return_fraction=row["gross_return_pct"] / 100 if closed else None,
            gross_return_pct=row["gross_return_pct"] if closed else None,
            net_return_fraction=row["net_return_pct"] / 100 if closed and not research else None,
            net_return_pct=row["net_return_pct"] if closed and not research else None,
        )
        trade.update(config_id=config_id, study_id=row["study_id"], cohort=row["cohort"],
                     signal_date=row["date"], expected_exit_date=row["expected_exit_date"],
                     outcome_status=row["outcome_status"], exit_mode=row["exit_mode"],
                     fee_bps=row["fee_bps"], slippage_bps=row["slippage_bps"])
        records.append(trade)
    return records


# =============================================================================
# Statistics, chronological splits and per-symbol computation
# =============================================================================

def statistics(values: list[float]) -> dict:
    a = np.asarray([x for x in values if x is not None], dtype=float)
    p05 = float(np.quantile(a, .05)) if len(a) else None
    return {"completed_count": len(a), "mean_return_pct": float(np.mean(a)) if len(a) else None,
            "median_return_pct": float(np.median(a)) if len(a) else None,
            "stddev_return_pct": float(np.std(a, ddof=1)) if len(a) > 1 else None,
            "win_rate_pct": float(100 * np.mean(a > 0)) if len(a) else None,
            "worst_return_pct": float(np.min(a)) if len(a) else None,
            "best_return_pct": float(np.max(a)) if len(a) else None,
            "p05_return_pct": p05,
            "tail_mean_return_pct": float(np.mean(a[a <= p05])) if len(a) else None,
            "sparse": len(a) < 30}


def period_assignment(row: dict, config: StudyConfig) -> dict:
    date = utc(row["date"])
    dev, val = utc(config.development_end) + DAY, utc(config.validation_end) + DAY
    end = dev if date < dev else val if date < val else None
    split = "development" if date < dev else "validation" if date < val else "held_out"
    # No tuning is automated. All settings are reported; this conservative guard
    # permits cross-horizon selection using only matured, non-crossing labels.
    label_end = utc(row["expected_exit_date"])
    purge = end is not None and (date + 360 * DAY >= end or label_end >= end)
    return {"split": split, "purged": purge, "period": row["date"][:4],
            "tuning_eligible": split == "development" and not purge and row["outcome_status"] == "closed"}


def recovery_summary(rows: list[dict]) -> dict:
    if not rows:
        return {"recovery_frequency_pct": None, "km_recovery_pct": None, "km_median_recovery_days": None}
    durations = sorted(set(r["recovery_duration_days"] for r in rows))
    survival, median = 1., None
    for d in durations:
        at_risk = sum(r["recovery_duration_days"] >= d for r in rows)
        recovered = sum(r["recovery_duration_days"] == d and r["recovered"] for r in rows)
        survival *= 1 - recovered / at_risk
        if median is None and survival <= .5:
            median = d
    return {"recovery_frequency_pct": 100 * sum(r["recovered"] for r in rows) / len(rows),
            "km_recovery_pct": 100 * (1 - survival), "km_median_recovery_days": median}


def summarize(definitions: list, rows: list, decisions: list, fills: list, config: StudyConfig,
              replay_decisions: list | None = None) -> list:
    summaries = []
    empty_statistics = statistics([])
    empty_recovery = recovery_summary([])
    groups = defaultdict(list)
    scoped_rows = defaultdict(list)
    assignments = {}
    for row in rows:
        # Exit dates and statuses do not change with costs. Assign each distinct
        # outcome once, then retain the original row order within every scope.
        assignment_key = row["date"], row["expected_exit_date"], row["outcome_status"]
        if assignment_key not in assignments:
            assignments[assignment_key] = period_assignment(row, config)
        row.update(assignments[assignment_key])
        key = row["study_id"], row["horizon"], row["cohort"], row["exit_mode"], row["fee_bps"], row["slippage_bps"]
        groups[key].append(row)
        scoped_rows[key, row["period"]].append(row)
        if not row["purged"]:
            scoped_rows[key, row["split"]].append(row)

    # A decision's scope depends on signal date and horizon, never on the
    # cohort, exit mode, fee or slippage of a summary row. Fills use signal
    # dates; replay decisions remain a separate admission population.
    decision_scopes = {}
    def scopes_for(date, horizon):
        key = date, horizon
        if key not in decision_scopes:
            assignment = period_assignment({"date": date,
                "expected_exit_date": date_string(utc(date) + horizon * DAY),
                "outcome_status": "closed"}, config)
            scopes = ("full_sample_retrospective", date[:4])
            if not assignment["purged"]:
                scopes += (assignment["split"],)
            decision_scopes[key] = scopes
        return decision_scopes[key]

    decision_counts = defaultdict(lambda: [0, 0, 0])
    fill_counts = defaultdict(lambda: [0, 0])
    replay_counts = defaultdict(lambda: [0, 0, 0])
    for decision in decisions:
        for scope in scopes_for(decision["date"], decision["horizon"]):
            counts = decision_counts[decision["study_id"], decision["horizon"], scope]
            counts[0] += 1
            counts[1] += decision["selected"]
            counts[2] += decision["suppressed"]
    for fill in fills:
        for scope in scopes_for(fill["signal_date"], fill["horizon"]):
            counts = fill_counts[fill["study_id"], fill["horizon"], scope]
            counts[0] += 1
            counts[1] += fill["fill_status"] != "filled"
    for decision in replay_decisions or []:
        for scope in scopes_for(decision["date"], decision["horizon"]):
            counts = replay_counts[decision["study_id"], decision["horizon"], decision["exit_mode"], scope]
            counts[0] += 1
            counts[1] += decision["reason"] == "filled"
            counts[2] += decision["reason"] in ("position_open", "cooldown")
    for definition in definitions:
        for h in config.horizons:
            for cohort, mode, fee, slip in outcome_settings(config):
                key = definition["study_id"], h, cohort, mode, fee, slip
                data = groups[key]
                full_decisions = decision_counts[definition["study_id"], h, "full_sample_retrospective"]
                full_fills = fill_counts[definition["study_id"], h, "full_sample_retrospective"]
                scopes = ["full_sample_retrospective", "development", "validation", "held_out"]
                scopes += sorted({r["period"] for r in data})
                for scope in scopes:
                    subset = data if scope == "full_sample_retrospective" else scoped_rows[key, scope]
                    metric = "gross_return_pct" if cohort == "event" else "net_return_pct"
                    stat = statistics([r[metric] for r in subset]) if subset else empty_statistics
                    scoped_decisions = decision_counts[definition["study_id"], h, scope]
                    scoped_fills = fill_counts[definition["study_id"], h, scope]
                    scoped_replay = replay_counts[definition["study_id"], h, mode, scope]
                    summary = {"study_id": definition["study_id"], "label": definition["label"], "horizon": h,
                               "cohort": cohort, "exit_mode": mode, "fee_bps": fee, "slippage_bps": slip,
                               "scope": scope, "count": len(subset), **stat,
                               "unavailable_count": len(subset) - stat["completed_count"],
                               "immature_count": sum(r["outcome_status"] == "immature" for r in subset),
                               "missing_count": sum(r["outcome_status"] == "missing_exit_candle" for r in subset),
                               "invalid_count": sum(r["outcome_status"] == "invalid_exit_candle" for r in subset),
                               "purged_count": sum(r["purged"] for r in data) if scope == "full_sample_retrospective" else None,
                               "full_sample_candidate_count": full_decisions[0], "full_sample_suppressed_count": full_decisions[2],
                               "full_sample_selected_count": full_decisions[1],
                               "full_sample_no_fill_count": full_fills[1],
                               "scope_candidate_count": scoped_decisions[0],
                               "scope_selected_count": scoped_decisions[1],
                               "scope_suppressed_count": scoped_decisions[2],
                               "scope_no_fill_count": scoped_fills[1],
                               "scope_replay_attempt_count": scoped_replay[0] if cohort == "one_position_replay" else None,
                               "scope_replay_filled_count": scoped_replay[1] if cohort == "one_position_replay" else None,
                               "scope_replay_blocked_count": scoped_replay[2] if cohort == "one_position_replay" else None,
                               "zero_reason": ("zero_enabled" if not any(definition["switches"].values()) else
                                               "no_selected_or_filled_events") if not subset else None}
                    if cohort != "event":
                        summary.update(recovery_summary(subset) if subset else empty_recovery)
                        summary["mean_mae_pct"] = statistics([r["mae_pct"] for r in subset])["mean_return_pct"] if subset else None
                        summary["mean_mfe_pct"] = statistics([r["mfe_pct"] for r in subset])["mean_return_pct"] if subset else None
                    summaries.append(summary)
    return summaries


def vote_dependence(histories: list, config: StudyConfig) -> list:
    by_day = defaultdict(dict)
    for row in histories:
        if row["variant"] == config.variants[row["candidate"]]:
            by_day[row["date"]][row["candidate"]] = row
    results = []
    for a, b in combinations(config.candidates, 2):
        x = np.array([day[a]["vote"] for day in by_day.values()])
        y = np.array([day[b]["vote"] for day in by_day.values()])
        both = int(np.sum((x == 1) & (y == 1)))
        union = int(np.sum((x == 1) | (y == 1)))
        results.append({"candidate_a": a, "candidate_b": b, "days": len(x),
                        "yes_a": int(sum(x)), "yes_b": int(sum(y)), "both_yes": both,
                        "either_yes": union, "jaccard": both / union if union else None,
                        "correlation": float(np.corrcoef(x, y)[0, 1]) if np.std(x) and np.std(y) else None,
                        "zero_variance": not bool(np.std(x) and np.std(y))})
    return results


def compute_symbol(symbol: str, calendar: pd.DataFrame, config: StudyConfig,
                   *, market_id: str | None = "binance_spot") -> dict:
    histories = candidate_history(calendar, config.candidates)
    definitions, schedules = build_schedules(calendar, config, histories)
    decisions, events = select_events(schedules, config.horizons)
    research = research_outcomes(calendar, events)
    fills, simulated = executable_outcomes(calendar, events, config)
    replay_decisions, replay = replay_positions(calendar, schedules, config)
    outcomes = research + simulated + replay
    summaries = summarize(definitions, outcomes, decisions, fills, config, replay_decisions)
    return {"symbol": symbol, "market_id": market_id, "calendar": calendar, "definitions": definitions,
            "candidate_days": histories, "combined_days": schedules, "selection_decisions": decisions,
            "events": events, "fill_decisions": fills, "outcomes": outcomes, "summaries": summaries,
            "replay_decisions": replay_decisions, "vote_dependence": vote_dependence(histories, config),
            "trades": canonical_trades(outcomes, symbol, config, market_id=market_id)}


# =============================================================================
# Matched coverage, uncertainty and aggregate reports
# =============================================================================

def eligible_day_outcomes(result: dict, config: StudyConfig) -> list:
    """Every combined-estimator eligible day; no signal or overlap filter."""
    calendar = result["calendar"]
    rows = []
    for day in result["combined_days"]:
        if day["label"] != "eligible_days" or not day["eligible"]:
            continue
        for h in config.horizons:
            event = {**day, "event_id": stable_id("fv-baseline", day["date"], h), "horizon": h}
            date = utc(day["date"])
            close, status = exact_price(calendar, date + h * DAY, "Close")
            mark = float(calendar.at[date, "Close"])
            row = {"date": day["date"], "horizon": h, "expected_exit_date": date_string(date + h * DAY),
                   "cohort": "event", "exit_mode": "close_mark", "fee_bps": None, "slippage_bps": None,
                   "outcome_status": status, "return_pct": 100 * (close / mark - 1) if close else None}
            row.update(period_assignment(row, config))
            rows.append(row)
            fill = admitted_fill(calendar, event)
            for mode in config.exit_modes:
                plan = exit_plan(calendar, event, fill, mode, config) if fill["fill_status"] == "filled" else None
                for fee in config.fee_bps:
                    for slip in config.slippage_bps:
                        exit_price = plan["exit_open"] if plan else None
                        value = (100 * (exit_price * (1 - slip / 10000) * (1 - fee / 10000) /
                                        (fill["open_price"] * (1 + slip / 10000) * (1 + fee / 10000)) - 1)
                                 if exit_price else None)
                        row = {"date": day["date"], "horizon": h, "cohort": "matched_entries", "exit_mode": mode,
                               "fee_bps": fee, "slippage_bps": slip, "return_pct": value,
                               "expected_exit_date": plan["expected_exit_date"] if plan else date_string(date + (h + 1) * DAY),
                               "outcome_status": plan["outcome_status"] if plan else fill["fill_status"]}
                        row.update(period_assignment(row, config))
                        rows.append(row)
    return rows


def matched_comparisons(result: dict, config: StudyConfig, baseline: list) -> list:
    """Compare each multi-indicator subset to same-variant solo studies.

    The explicitly configured rule also retains its existing comparisons to
    all studies and eligible-day controls. Eligibility is a reporting filter,
    not an input to the signal or event selection.
    """
    eligible_dates = defaultdict(set)
    for row in result["combined_days"]:
        if row["eligible"]:
            eligible_dates[row["label"]].add(row["date"])
    scenarios_by_label = defaultdict(dict)
    rows_by_scope = defaultdict(list)
    for row in result["outcomes"]:
        scenario = (row["horizon"], row["cohort"], row["exit_mode"], row["fee_bps"], row["slippage_bps"])
        key = (row["label"], *scenario)
        scenarios_by_label[row["label"]][scenario] = None
        rows_by_scope[key, "full_sample_retrospective"].append(row)
        if not row["purged"]:
            rows_by_scope[key, row["split"]].append(row)
    base_by_scope = defaultdict(list)
    for row in baseline:
        key = row["horizon"], row["cohort"], row["exit_mode"], row["fee_bps"], row["slippage_bps"]
        base_by_scope[key, "full_sample_retrospective"].append(row)
        if not row["purged"]:
            base_by_scope[key, row["split"]].append(row)

    # Keep all prior comparisons of the user-selected rule. Every canonical
    # multi-indicator subset additionally gets four like-for-like solo
    # comparisons (including zero-outcome rows), not a parameter cross-product.
    pairs = {("combined", d["label"]): False for d in result["definitions"]
             if d["label"] != "combined"}
    if config.candidates == CANDIDATES:
        for definition in result["definitions"]:
            if (definition["kind"] == "candidate" and definition["variants"] == config.variants
                    and sum(definition["switches"].values()) >= 2):
                for candidate in config.candidates:
                    solo = f"solo_{candidate}_v{config.variants[candidate]}"
                    pairs[definition["label"], solo] = True

    all_scenarios = [(h, *setting) for h in config.horizons for setting in outcome_settings(config)]
    comparisons = []
    empty_statistics = statistics([])
    for (subject, control_label), complete_grid in pairs.items():
        subject_dates, control_dates = eligible_dates[subject], eligible_dates[control_label]
        common = subject_dates & control_dates
        scenarios = all_scenarios if complete_grid else scenarios_by_label[subject]
        for scenario in scenarios:
            horizon, cohort, exit_mode, fee, slip = scenario
            key, other_key = (subject, *scenario), (control_label, *scenario)
            metric = "gross_return_pct" if cohort == "event" else "net_return_pct"
            for scope in ("full_sample_retrospective", "development", "validation", "held_out"):
                combined_before = rows_by_scope[key, scope]
                control_before = rows_by_scope[other_key, scope]
                combined = [r for r in combined_before if r["date"] in common]
                control = [r for r in control_before if r["date"] in common]
                cs = statistics([r[metric] for r in combined]) if combined else empty_statistics
                os = statistics([r[metric] for r in control]) if control else empty_statistics
                # The existing unconditional baseline belongs only to the
                # configured rule. Never reuse it for a different subset's
                # eligibility calendar; those rows compare directly to solos.
                base = ([r["return_pct"] for r in base_by_scope[scenario, scope] if r["date"] in common]
                        if subject == "combined" else [])
                bs = statistics(base) if base else empty_statistics
                cm, om, bm = cs["mean_return_pct"], os["mean_return_pct"], bs["mean_return_pct"]
                comparisons.append({"combined_label": subject, "control": control_label,
                                    "horizon": horizon, "cohort": cohort, "exit_mode": exit_mode,
                                    "fee_bps": fee, "slippage_bps": slip, "scope": scope,
                                    "common_eligible_days": len(common),
                                    "combined_eligible_days": len(subject_dates),
                                    "control_eligible_days": len(control_dates),
                                    "combined_events": len(combined), "control_events": len(control),
                                    "combined_events_before_date_matching": len(combined_before),
                                    "control_events_before_date_matching": len(control_before),
                                    "combined_completed": cs["completed_count"], "control_completed": os["completed_count"],
                                    "baseline_completed": bs["completed_count"] if subject == "combined" else None,
                                    "combined_mean_pct": cm,
                                    "control_mean_pct": om, "baseline_mean_pct": bm,
                                    "control_excess_pp": cm - om if cm is not None and om is not None else None,
                                    "eligible_day_excess_pp": cm - bm if cm is not None and bm is not None else None,
                                    "sparse": cs["sparse"] or os["sparse"]})
    return comparisons


def block_uncertainty(rows: list, config: StudyConfig) -> dict:
    """Non-overlapping UTC calendar blocks, resampled jointly across symbols."""
    valid = [r for r in rows if r["value"] is not None]
    blocks = defaultdict(list)
    epoch = utc("1970-01-01")
    for row in valid:
        block = (utc(row["date"]) - epoch).days // config.bootstrap_block_days
        blocks[block].append(row["value"])
    if len(blocks) < 3:
        return {"ci_low_pct": None, "ci_high_pct": None, "calendar_blocks": len(blocks),
                "uncertainty_reason": "fewer_than_three_calendar_blocks"}
    # Include empty intervening blocks so inactivity remains part of calendar dependence.
    samples = [np.array(blocks.get(i, [])) for i in range(min(blocks), max(blocks) + 1)]
    rng = np.random.default_rng(config.seed)
    means = []
    for _ in range(config.bootstrap_samples):
        draw = np.concatenate([samples[i] for i in rng.integers(0, len(samples), len(samples))])
        if len(draw):
            means.append(float(np.mean(draw)))
    lo, hi = np.quantile(means, [.025, .975])
    return {"ci_low_pct": float(lo), "ci_high_pct": float(hi), "calendar_blocks": len(blocks),
            "uncertainty_reason": "exploratory_joint_calendar_block_bootstrap"}


def aggregate_results(results: list[dict], config: StudyConfig) -> dict:
    grouped = defaultdict(list)
    for result in results:
        for row in result["outcomes"]:
            metric = "gross_return_pct" if row["cohort"] == "event" else "net_return_pct"
            key = row["label"], row["horizon"], row["cohort"], row["exit_mode"], row["fee_bps"], row["slippage_bps"]
            for scope in ("full_sample_retrospective", row["period"], row["split"]):
                if scope == row["split"] and row["purged"]:
                    continue
                grouped[(*key, scope)].append({"symbol": result["symbol"], "date": row["date"], "value": row[metric]})
    aggregates = []
    for key, rows in sorted(grouped.items(), key=lambda x: str(x[0])):
        symbol_values = defaultdict(list)
        for row in rows:
            if row["value"] is not None:
                symbol_values[row["symbol"]].append(row["value"])
        symbol_means = [float(np.mean(values)) for values in symbol_values.values()]
        aggregates.append({"label": key[0], "horizon": key[1], "cohort": key[2], "exit_mode": key[3],
                           "fee_bps": key[4], "slippage_bps": key[5], "scope": key[6],
                           "event_weighted": statistics([r["value"] for r in rows]),
                           "equal_symbol": statistics(symbol_means), "symbols_with_completed_events": len(symbol_values),
                           "uncertainty": block_uncertainty(rows, config)})
    stability = []
    for result in results:
        for c in config.candidates:
            for h in config.horizons:
                variants = [r for r in result["summaries"] if r["label"].startswith(f"solo_{c}_") and
                            r["horizon"] == h and r["cohort"] == "event" and r["scope"] == "full_sample_retrospective"]
                means = [r["mean_return_pct"] for r in variants if r["mean_return_pct"] is not None]
                stability.append({"symbol": result["symbol"], "candidate": c, "horizon": h,
                                  "attempted_variants": len(variants), "variants_with_outcomes": len(means),
                                  "mean_return_range_pp": max(means) - min(means) if means else None,
                                  "sparse": any(r["sparse"] for r in variants)})
    return {"aggregates": aggregates, "stability": stability,
            "limitations": [
                "Exploratory parameters; every attempted configuration is reported; no automatic tuning or winner selection.",
                "Multiple comparisons are unadjusted; confidence intervals are descriptive and may be unstable with few blocks.",
                "Joint 360-day calendar blocks retain within-block dependence and common cross-symbol shocks; boundary dependence remains.",
                "Full-sample outputs and yearly breakdowns are retrospective. Split results purge 360 calendar days and crossing labels.",
                "Equal-symbol means weight observed symbols equally; no capital allocation or portfolio returns are inferred.",
                "Candidate detectors share price information; vote counts do not establish independent evidence.",
                "Price references are statistical, not intrinsic value. Daily occupancy is neither volume nor intraday time at price.",
                "Costs are proposed assumptions. Daily OHLC cannot establish intraday execution or target/stop ordering.",
                "Recovery is a completed-close observation; missing paths and right edges are censored.",
                "A user-selected or current-exchange universe can have survivorship bias; historical listing coverage is not reconstructed.",
            ]}


def add_reports(result: dict, config: StudyConfig) -> None:
    result["eligible_day_outcomes"] = eligible_day_outcomes(result, config)
    result["comparisons"] = matched_comparisons(result, config, result["eligible_day_outcomes"])


def publication_limitations(config: StudyConfig, minimum: int = 0) -> list[str]:
    limitations = aggregate_results([], config)["limitations"]
    if minimum:
        limitations[0] = (f"Exploratory parameters; only scenarios with at least {minimum} total trades "
                          "across symbols are published; stability covers retained variants only. "
                          "No automatic tuning or winner selection.")
    return limitations


# =============================================================================
# Provenance, reconciliation and direct artifact writing
# =============================================================================

SCHEMA_VERSION = storage.STORAGE_VERSION
ARTIFACT_FILENAME = "fair_value_v4.duckdb"


def parameter_id(symbol: str, config_id: str, row: dict) -> str:
    """Stable semantic identity; JSON null costs are distinct from numeric zero."""
    return stable_id("fv-parameter-v2", symbol, config_id, row["study_id"], row["horizon"],
                     row["cohort"], row["exit_mode"], row["fee_bps"], row["slippage_bps"])


def result_id(symbol: str, config_id: str, row: dict) -> str:
    return stable_id("fv-result-v2", parameter_id(symbol, config_id, row), row["scope"])


def clean(value):
    if isinstance(value, dict):
        return {str(k): clean(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [clean(x) for x in value]
    if isinstance(value, (pd.Timestamp, Path)):
        return str(value)
    if isinstance(value, np.generic):
        value = value.item()
    if isinstance(value, float) and not math.isfinite(value):
        return None
    return value


def dumps(value) -> str:
    return json.dumps(clean(value), sort_keys=True, ensure_ascii=False, allow_nan=False, separators=(",", ":"))


def validate_results(results: list, config: StudyConfig) -> None:
    """Reject inconsistencies before any completed bundle can become current."""
    for result in results:
        if len(result["candidate_days"]) != len(result["calendar"]) * len(config.candidates) * 4:
            raise ValueError("Candidate-day grid does not reconcile")
        daily = {(r["date"], r["candidate"], r["variant"]): r for r in result["candidate_days"]}
        if len(daily) != len(result["candidate_days"]):
            raise ValueError("Duplicate candidate days")
        definitions = {d["study_id"]: d for d in result["definitions"]}
        if result["definitions"] != study_definitions(config):
            raise ValueError("Attempted configurations do not match metadata configuration")
        if len(result["combined_days"]) != len(result["calendar"]) * len(definitions):
            raise ValueError("Combined-day grid does not reconcile")
        for row in result["combined_days"]:
            definition = definitions[row["study_id"]]
            if definition["kind"] != "candidate":
                continue
            votes = {c: daily[(row["date"], c, definition["variants"][c])] for c in config.candidates}
            expected = combine(votes, definition["switches"])
            if any(row[k] != v for k, v in expected.items()):
                raise ValueError("Votes, references or majority do not reconcile")
        selected = {d["event_id"] for d in result["selection_decisions"] if d["selected"]}
        expected_decisions, expected_events = select_events(result["combined_days"], config.horizons)
        if result["selection_decisions"] != expected_decisions or result["events"] != expected_events:
            raise ValueError("Selections do not match the causal signal schedule")
        event_map = {r["event_id"]: r for r in result["events"]}
        research = [r for r in result["outcomes"] if r["cohort"] == "event"]
        if selected != {r["event_id"] for r in research} or len(selected) != len(research):
            raise ValueError("Selected research events do not reconcile")
        if selected != {r["event_id"] for r in result["fill_decisions"]}:
            raise ValueError("Fill decisions do not reconcile")
        for d in result["selection_decisions"]:
            if d["suppressed"] and d["blocking_event"] not in selected:
                raise ValueError("Suppression has no selected blocking event")
        filled = {r["event_id"] for r in result["fill_decisions"] if r["fill_status"] == "filled"}
        simulated = [r for r in result["outcomes"] if r["cohort"] == "matched_entries"]
        if len(simulated) != len(filled) * len(config.exit_modes) * len(config.fee_bps) * len(config.slippage_bps):
            raise ValueError("Executable cost/exit grid does not reconcile")
        if any(r["event_id"] not in filled for r in simulated):
            raise ValueError("Executable trade without admitted fill")
        if len(result["trades"]) != len(result["outcomes"]):
            raise ValueError("Canonical trades do not reconcile")
        if result["trades"] != canonical_trades(result["outcomes"], result["symbol"], config,
                                                market_id=result.get("market_id", "binance_spot")):
            raise ValueError("Canonical trade values do not reconcile")
        for r in result["outcomes"]:
            if r["cohort"] != "one_position_replay" and any(r[k] != event_map[r["event_id"]][k]
                    for k in ("reference", "threshold_pct", "vote_vector", "constituent_references")):
                raise ValueError("Selected frozen reference/votes changed in an outcome")
            closed = r["outcome_status"] == "closed"
            if closed != (r["exit_date"] is not None and r["exit_price"] is not None):
                raise ValueError("Outcome status/exit mismatch")
            if not closed and any(r[k] is not None for k in ("exit_price", "exit_date", "gross_return_pct", "net_return_pct")):
                raise ValueError("Open outcome has realized exit values")
        expected_grid = len(definitions) * len(config.horizons) * (
            1 + len(config.exit_modes) * (len(config.fee_bps) * len(config.slippage_bps) + 1))
        summaries = [r for r in result["summaries"] if r["scope"] == "full_sample_retrospective"]
        if len(summaries) != expected_grid:
            raise ValueError("Summary configuration grid does not reconcile")
        grouped = {}
        for r in result["outcomes"]:
            key = (r["study_id"], r["horizon"], r["cohort"], r["exit_mode"], r["fee_bps"], r["slippage_bps"])
            grouped.setdefault(key, []).append(r)
        for summary in summaries:
            key = tuple(summary[k] for k in ("study_id", "horizon", "cohort", "exit_mode", "fee_bps", "slippage_bps"))
            rows = grouped.get(key, [])
            metric = "gross_return_pct" if summary["cohort"] == "event" else "net_return_pct"
            values = [r[metric] for r in rows if r["outcome_status"] == "closed"]
            if summary["count"] != len(rows) or summary["completed_count"] != len(values):
                raise ValueError("Summary counts do not reconcile")
            mean = summary["mean_return_pct"]
            if (not values and mean is not None) or (values and (
                    mean is None or not math.isclose(mean, sum(values) / len(values), abs_tol=1e-9))):
                raise ValueError("Summary returns do not reconcile")


TABLE_COLUMNS = {
    "candidate_days": {"date": "DATE", "candidate": "VARCHAR", "variant": "INTEGER", "vote": "INTEGER",
                       "available": "BOOLEAN", "reason": "VARCHAR", "reference": "DOUBLE", "discount_pct": "DOUBLE",
                       "anchor_age": "INTEGER", "confirmed": "BOOLEAN", "replacement": "BOOLEAN", "invalidation": "VARCHAR",
                       "window_start": "DATE", "window_end": "DATE", "confirmation_date": "DATE", "freeze_date": "DATE"},
    "combined_days": {"date": "DATE", "study_id": "VARCHAR", "label": "VARCHAR", "signal": "BOOLEAN",
                      "votes": "INTEGER", "denominator": "INTEGER", "majority": "INTEGER", "reference": "DOUBLE",
                      "threshold_pct": "DOUBLE", "reference_spread": "DOUBLE", "reason": "VARCHAR"},
    "selection_decisions": {"event_id": "VARCHAR", "study_id": "VARCHAR", "date": "DATE", "horizon": "INTEGER",
                            "selected": "BOOLEAN", "suppressed": "BOOLEAN", "blocking_event": "VARCHAR", "reason": "VARCHAR"},
    "fill_decisions": {"event_id": "VARCHAR", "study_id": "VARCHAR", "signal_date": "DATE", "horizon": "INTEGER",
                       "entry_date": "DATE", "open_price": "DOUBLE", "fill_status": "VARCHAR"},
    "outcomes": {"event_id": "VARCHAR", "study_id": "VARCHAR", "date": "DATE", "horizon": "INTEGER",
                 "cohort": "VARCHAR", "exit_mode": "VARCHAR", "entry_date": "DATE", "exit_date": "DATE",
                 "expected_exit_date": "DATE", "outcome_status": "VARCHAR", "reference": "DOUBLE",
                 "entry_price": "DOUBLE", "exit_price": "DOUBLE", "gross_return_pct": "DOUBLE", "net_return_pct": "DOUBLE",
                 "fee_bps": "DOUBLE", "slippage_bps": "DOUBLE", "split": "VARCHAR", "purged": "BOOLEAN"},
    "summaries": {"study_id": "VARCHAR", "label": "VARCHAR", "horizon": "INTEGER", "cohort": "VARCHAR",
                  "exit_mode": "VARCHAR", "fee_bps": "DOUBLE", "slippage_bps": "DOUBLE", "scope": "VARCHAR",
                  "count": "INTEGER", "completed_count": "INTEGER", "mean_return_pct": "DOUBLE", "zero_reason": "VARCHAR"},
    "replay_decisions": {"event_id": "VARCHAR", "study_id": "VARCHAR", "date": "DATE", "horizon": "INTEGER",
                         "exit_mode": "VARCHAR", "reason": "VARCHAR", "blocking_event": "VARCHAR"},
    "vote_dependence": {"candidate_a": "VARCHAR", "candidate_b": "VARCHAR", "days": "INTEGER", "both_yes": "INTEGER",
                        "correlation": "DOUBLE", "jaccard": "DOUBLE"},
    "eligible_day_outcomes": {"date": "DATE", "horizon": "INTEGER", "cohort": "VARCHAR", "exit_mode": "VARCHAR",
                              "fee_bps": "DOUBLE", "slippage_bps": "DOUBLE", "return_pct": "DOUBLE", "outcome_status": "VARCHAR"},
    "comparisons": {"control": "VARCHAR", "horizon": "INTEGER", "cohort": "VARCHAR", "exit_mode": "VARCHAR",
                    "scope": "VARCHAR", "control_excess_pp": "DOUBLE", "eligible_day_excess_pp": "DOUBLE"},
}

# Logical columns retain schema-2 ordering. Storage v3 reconstructs payloads
# from these columns and the additional evidence fields only when requested.
TABLE_COLUMNS["candidate_days"].update(threshold_pct="DOUBLE", breach_status="VARCHAR")
TABLE_COLUMNS["combined_days"].update(kind="VARCHAR", eligible="BOOLEAN", vote_vector="JSON",
    constituent_references="JSON", anchor_valid_through="DATE", low_vol_rank_pct="DOUBLE",
    reference_spread="DOUBLE")
TABLE_COLUMNS["outcomes"].update(parameter_id="VARCHAR", trade_id="VARCHAR", label="VARCHAR",
    signal_date="DATE", threshold_pct="DOUBLE", votes="INTEGER", denominator="INTEGER",
    majority="INTEGER",
    anchor_valid_through="DATE", entry_price="DOUBLE", exit_price="DOUBLE",
    exit_reason="VARCHAR", planned_exit_reason="VARCHAR", exit_trigger_date="DATE",
    mae_pct="DOUBLE", mfe_pct="DOUBLE", excursions_complete="BOOLEAN", recovered="BOOLEAN",
    recovery_days="INTEGER", recovery_duration_days="INTEGER", recovery_censored="BOOLEAN",
    path_gap="BOOLEAN", period="VARCHAR", tuning_eligible="BOOLEAN")
TABLE_COLUMNS["summaries"].update(parameter_id="VARCHAR", parameter_result_id="VARCHAR",
    return_basis="VARCHAR", median_return_pct="DOUBLE", stddev_return_pct="DOUBLE",
    unavailable_count="INTEGER",
    win_rate_pct="DOUBLE", worst_return_pct="DOUBLE", best_return_pct="DOUBLE",
    p05_return_pct="DOUBLE", tail_mean_return_pct="DOUBLE", sparse="BOOLEAN",
    immature_count="INTEGER", missing_count="INTEGER", invalid_count="INTEGER",
    purged_count="INTEGER", full_sample_candidate_count="INTEGER",
    full_sample_suppressed_count="INTEGER", full_sample_selected_count="INTEGER",
    full_sample_no_fill_count="INTEGER", recovery_frequency_pct="DOUBLE",
    scope_candidate_count="INTEGER", scope_selected_count="INTEGER", scope_suppressed_count="INTEGER",
    scope_no_fill_count="INTEGER", scope_replay_attempt_count="INTEGER",
    scope_replay_filled_count="INTEGER", scope_replay_blocked_count="INTEGER",
    km_recovery_pct="DOUBLE", km_median_recovery_days="DOUBLE", mean_mae_pct="DOUBLE",
    mean_mfe_pct="DOUBLE")
TABLE_COLUMNS["replay_decisions"].update(entry_date="DATE", open_price="DOUBLE", fill_status="VARCHAR")
TABLE_COLUMNS["vote_dependence"].update(yes_a="INTEGER", yes_b="INTEGER", either_yes="INTEGER",
    zero_variance="BOOLEAN")
TABLE_COLUMNS["eligible_day_outcomes"].update(expected_exit_date="DATE", split="VARCHAR",
    purged="BOOLEAN", tuning_eligible="BOOLEAN", period="VARCHAR")
TABLE_COLUMNS["comparisons"].update(study_id="VARCHAR", combined_parameter_id="VARCHAR",
    control_parameter_id="VARCHAR", fee_bps="DOUBLE", slippage_bps="DOUBLE",
    common_eligible_days="INTEGER", combined_eligible_days="INTEGER",
    control_eligible_days="INTEGER", combined_events="INTEGER", control_events="INTEGER",
    combined_events_before_date_matching="INTEGER", control_events_before_date_matching="INTEGER",
    combined_completed="INTEGER", control_completed="INTEGER", baseline_completed="INTEGER",
    combined_mean_pct="DOUBLE", control_mean_pct="DOUBLE", baseline_mean_pct="DOUBLE", sparse="BOOLEAN")

TRANSACTION_TYPES = {column: ("DATE" if column in ("entry_date", "exit_date") else
    "TIMESTAMPTZ" if column in ("entry_timestamp_utc", "exit_timestamp_utc") else
    "INTEGER" if column in ("holding_period_days", "holding_period_bars", "research_horizon_days") else
    "DOUBLE" if column in ("entry_price", "exit_price", "quantity", "entry_notional", "gross_pnl",
                           "net_pnl", "fees", "gross_return_fraction", "gross_return_pct",
                           "net_return_fraction", "net_return_pct") else "VARCHAR")
    for column in TRADE_CORE_COLUMNS}
TRANSACTION_TYPES.update({"config_id": "VARCHAR", "study_id": "VARCHAR", "cohort": "VARCHAR",
    "signal_date": "DATE", "expected_exit_date": "DATE", "outcome_status": "VARCHAR",
    "exit_mode": "VARCHAR", "fee_bps": "DOUBLE", "slippage_bps": "DOUBLE"})

DAILY_CANDLE_COLUMNS = {"date": "DATE", "Open": "DOUBLE", "High": "DOUBLE", "Low": "DOUBLE",
    "Close": "DOUBLE", "observed": "BOOLEAN", "data_reason": "VARCHAR"}
CONFIGURATION_COLUMNS = {"study_id": "VARCHAR", "label": "VARCHAR", "kind": "VARCHAR",
    "study_role": "VARCHAR", "parent_study_id": "VARCHAR", "changed_candidate": "VARCHAR",
    "changed_variant": "INTEGER", "switches": "JSON", "variants": "JSON",
    "resolved_parameters": "JSON"}
STUDY_CANDIDATE_COLUMNS = {"study_id": "VARCHAR", "candidate": "VARCHAR",
    "enabled": "BOOLEAN", "variant": "INTEGER", "window_days": "INTEGER",
    "discount_pct": "DOUBLE", "bin_fraction": "DOUBLE", "alarm_h": "DOUBLE",
    "uptick_days": "INTEGER"}
AGGREGATE_COLUMNS = {"label": "VARCHAR", "horizon": "INTEGER", "cohort": "VARCHAR",
    "exit_mode": "VARCHAR", "fee_bps": "DOUBLE", "slippage_bps": "DOUBLE",
    "scope": "VARCHAR", "event_weighted": "JSON", "equal_symbol": "JSON",
    "symbols_with_completed_events": "INTEGER", "uncertainty": "JSON",
    "event_weighted_mean_pct": "DOUBLE", "equal_symbol_mean_pct": "DOUBLE",
    "event_weighted_completed_count": "INTEGER", "equal_symbol_completed_count": "INTEGER",
    "ci_low_pct": "DOUBLE", "ci_high_pct": "DOUBLE", "calendar_blocks": "INTEGER",
    "uncertainty_reason": "VARCHAR"}
STABILITY_COLUMNS = {"candidate": "VARCHAR", "horizon": "INTEGER", "attempted_variants": "INTEGER",
    "variants_with_outcomes": "INTEGER", "mean_return_range_pp": "DOUBLE", "sparse": "BOOLEAN"}
PARAMETER_DEFINITION_COLUMNS = {"parameter_id": "VARCHAR", "config_id": "VARCHAR",
    "study_id": "VARCHAR", "horizon": "INTEGER", "cohort": "VARCHAR", "exit_mode": "VARCHAR",
    "fee_bps": "DOUBLE", "slippage_bps": "DOUBLE"}
SYMBOL_COVERAGE_COLUMNS = {"history_start": "DATE", "history_end": "DATE",
    "calendar_days": "INTEGER", "observed_days": "INTEGER", "valid_days": "INTEGER",
    "evaluation_status": "VARCHAR", "failure_stage": "VARCHAR", "failure_reason": "VARCHAR",
    "rejections": "JSON"}
STAGED_TABLE_COLUMNS = {**TABLE_COLUMNS,
    "daily_candles": DAILY_CANDLE_COLUMNS, "configurations": CONFIGURATION_COLUMNS,
    "study_candidates": STUDY_CANDIDATE_COLUMNS,
    "aggregates": AGGREGATE_COLUMNS, "stability": STABILITY_COLUMNS,
    "parameter_definitions": PARAMETER_DEFINITION_COLUMNS,
    "symbol_coverage": SYMBOL_COVERAGE_COLUMNS}
FRAGMENT_TABLES = (*TABLE_COLUMNS, "daily_candles", "configurations",
                   "study_candidates", "parameter_definitions")


class StagedTableWriter:
    """Append bounded row batches and reconcile their database row counts."""

    CHUNK_SIZE = 4096

    def __init__(self, db) -> None:
        self.db = db
        self.counts = dict.fromkeys(STAGED_TABLE_COLUMNS, 0)
        storage.initialize(db)
        for name, columns in STAGED_TABLE_COLUMNS.items():
            storage.create_table(db, name, columns)

    def _flatten(self, name: str, row: dict) -> dict:
        return storage.compact_row(name, STAGED_TABLE_COLUMNS[name], row, clean, dumps)

    def append(self, name: str, rows) -> None:
        batch = []
        for row in rows:
            batch.append(self._flatten(name, row))
            if len(batch) == self.CHUNK_SIZE:
                self._insert(name, batch)
                batch = []
        if batch:
            self._insert(name, batch)

    def _insert(self, name: str, batch: list[dict]) -> None:
        storage.insert_batch(self.db, name, batch)
        self.counts[name] += len(batch)

    def reconcile(self) -> None:
        _reconcile_table_counts(self.db, self.counts)


def _stored_count(db, name: str) -> int:
    # Logical views have exactly one row per physical record. Counting them
    # can nevertheless expand correlated evidence/dictionary lookups in DuckDB.
    return db.execute(f'SELECT count(*) FROM "{storage.physical(name)}"').fetchone()[0]


def _reconcile_table_counts(db, counts: dict) -> None:
    for name, expected in counts.items():
        if _stored_count(db, name) != expected:
            raise ValueError(f"{name} row count mismatch")


def _write_table(db, name: str, columns: dict, rows: list) -> None:
    storage.create_table(db, name, columns)
    if rows:
        storage.insert_batch(db, name, [storage.compact_row(name, columns, r, clean, dumps) for r in rows])
    if _stored_count(db, name) != len(rows):
        raise ValueError(f"{name} row count mismatch")


def _require_unique(db, table: str, columns: tuple[str, ...]) -> None:
    # Category codes are bijective (validated by validate_references); decode
    # compact fixed-namespace IDs so mixed representations cannot hide duplicates.
    grouped = ", ".join(storage.identity_expression(column) for column in columns)
    duplicates = db.execute(f'SELECT count(*) FROM (SELECT {grouped} FROM "{storage.physical(table)}" '
                            f'GROUP BY {grouped} HAVING count(*) > 1)').fetchone()[0]
    if duplicates:
        raise ValueError(f"{table} has {duplicates} duplicate identities")


def _transaction_count(db) -> tuple[int, int]:
    identity = storage.identity_expression("trade_id")
    return db.execute(f"SELECT count(*), count(DISTINCT {identity}) FROM storage_transactions").fetchone()


def _transaction_table(db, trades: list[dict]) -> None:
    if not db.execute("SELECT count(*) FROM information_schema.tables WHERE table_name='category_dictionary'").fetchone()[0]:
        storage.initialize(db)
    storage.create_table(db, "transactions", TRANSACTION_TYPES, payload=False)
    _stage_transactions(db, trades)
    count = _transaction_count(db)
    if count != (len(trades), len(trades)):
        raise ValueError("Canonical table identities do not reconcile")


def _stability_rows(result: dict, config: StudyConfig) -> list[dict]:
    rows = []
    for c in config.candidates:
        for h in config.horizons:
            variants = [r for r in result["summaries"] if r["label"].startswith(f"solo_{c}_") and
                        r["horizon"] == h and r["cohort"] == "event" and r["scope"] == "full_sample_retrospective"]
            means = [r["mean_return_pct"] for r in variants if r["mean_return_pct"] is not None]
            rows.append({"symbol": result["symbol"], "candidate": c, "horizon": h,
                         "attempted_variants": len(variants), "variants_with_outcomes": len(means),
                         "mean_return_range_pp": max(means) - min(means) if means else None,
                         "sparse": any(r["sparse"] for r in variants)})
    return rows


def _stage_aggregate_inputs(db, result: dict, ordinal: int) -> int:
    batch = []
    for row in result["outcomes"]:
        metric = "gross_return_pct" if row["cohort"] == "event" else "net_return_pct"
        key = (row["label"], row["horizon"], row["cohort"], row["exit_mode"],
               row["fee_bps"], row["slippage_bps"])
        for scope in ("full_sample_retrospective", row["period"], row["split"]):
            if scope == row["split"] and row["purged"]:
                continue
            batch.append((*key, scope, result["symbol"], row["date"], row[metric], ordinal))
            if len(batch) == StagedTableWriter.CHUNK_SIZE:
                _insert_aggregate_inputs(db, batch)
                batch = []
        ordinal += 1
    if batch:
        _insert_aggregate_inputs(db, batch)
    return ordinal


def _insert_aggregate_inputs(db, batch: list[tuple]) -> None:
    frame = pd.DataFrame(batch, columns=("label", "horizon", "cohort", "exit_mode", "fee_bps",
                                         "slippage_bps", "scope", "symbol", "date", "value", "ordinal"))
    db.register("aggregate_rows", frame)
    try:
        db.execute("INSERT INTO _aggregate_inputs SELECT * FROM aggregate_rows")
    finally:
        db.unregister("aggregate_rows")


def _aggregate_staged(db, config: StudyConfig, stability: list[dict]) -> dict:
    key_columns = "label, horizon, cohort, exit_mode, fee_bps, slippage_bps, scope"
    keys = sorted(db.execute(f"SELECT DISTINCT {key_columns} FROM _aggregate_inputs").fetchall(), key=str)
    aggregates = []
    db.execute("CREATE TEMP TABLE _aggregate_keys (key_order INTEGER, label VARCHAR, horizon INTEGER, "
        "cohort VARCHAR, exit_mode VARCHAR, fee_bps DOUBLE, slippage_bps DOUBLE, scope VARCHAR)")
    for start in range(0, len(keys), StagedTableWriter.CHUNK_SIZE):
        frame = pd.DataFrame([(order, *key) for order, key in
            enumerate(keys[start:start + StagedTableWriter.CHUNK_SIZE], start)],
            columns=("key_order", *key_columns.split(", ")))
        db.register("aggregate_keys", frame)
        try:
            db.execute("INSERT INTO _aggregate_keys SELECT * FROM aggregate_keys")
        finally:
            db.unregister("aggregate_keys")

    def finish(key: tuple, rows: list[dict]) -> None:
        symbol_values = defaultdict(list)
        for row in rows:
            if row["value"] is not None:
                symbol_values[row["symbol"]].append(row["value"])
        symbol_means = [float(np.mean(values)) for values in symbol_values.values()]
        aggregates.append({"label": key[0], "horizon": key[1], "cohort": key[2], "exit_mode": key[3],
                           "fee_bps": key[4], "slippage_bps": key[5], "scope": key[6],
                           "event_weighted": statistics([r["value"] for r in rows]),
                           "equal_symbol": statistics(symbol_means), "symbols_with_completed_events": len(symbol_values),
                           "uncertainty": block_uncertainty(rows, config)})

    columns = key_columns.split(", ")
    join = " AND ".join(f"i.{column} IS NOT DISTINCT FROM k.{column}" for column in columns)
    cursor = db.execute("SELECT k.key_order, i.symbol, i.date, i.value FROM _aggregate_inputs i "
        f"JOIN _aggregate_keys k ON {join} ORDER BY k.key_order, i.ordinal")
    current_order = None
    rows = []
    while batch := cursor.fetchmany(StagedTableWriter.CHUNK_SIZE):
        for order, symbol, date, value in batch:
            if current_order is not None and order != current_order:
                finish(keys[current_order], rows)
                rows = []
            current_order = order
            rows.append({"symbol": symbol, "date": str(date), "value": value})
    if current_order is not None:
        finish(keys[current_order], rows)
    db.execute("DROP TABLE _aggregate_keys")
    return {"aggregates": aggregates, "stability": stability,
            "limitations": aggregate_results([], config)["limitations"]}


def _result_table_rows(result: dict, config: StudyConfig, name: str):
    symbol = result["symbol"]
    definitions = {d["label"]: d for d in result["definitions"]}
    for raw in result[name]:
        row = {"symbol": symbol, **raw}
        if name == "candidate_days":
            anchor = raw["anchor"]
            for column, field in (("window_start", "window_start"), ("window_end", "window_end"),
                                  ("confirmation_date", "confirmation_index"), ("freeze_date", "freeze_index")):
                index = anchor.get(field) if anchor else None
                row[column] = result["calendar"].index[index].date().isoformat() if index is not None else None
        elif name == "outcomes":
            row["parameter_id"] = parameter_id(symbol, config.config_id, row)
            row["trade_id"] = stable_id("fv-trade", config.config_id, symbol,
                row["event_id"], row["cohort"], row["exit_mode"], row["fee_bps"], row["slippage_bps"])
            row["signal_date"] = row["date"]
        elif name == "summaries":
            row["parameter_id"] = parameter_id(symbol, config.config_id, row)
            row["parameter_result_id"] = result_id(symbol, config.config_id, row)
            row["return_basis"] = "gross" if row["cohort"] == "event" else "net"
        elif name == "comparisons":
            definition = definitions[row["control"]]
            subject = definitions[row.pop("combined_label")]
            row["study_id"] = definition["study_id"]
            row["control_parameter_id"] = parameter_id(symbol, config.config_id, row)
            row["combined_parameter_id"] = parameter_id(symbol, config.config_id,
                {**row, "study_id": subject["study_id"]})
        yield row


def _configuration_rows(result: dict):
    symbol = result["symbol"]
    combined_id = next(d["study_id"] for d in result["definitions"] if d["label"] == "combined")
    for raw in result["definitions"]:
        row = {"symbol": symbol, **raw}
        label = row["label"]
        row["study_role"] = ("combined" if label == "combined" or label.startswith("combo_") else
            "solo" if label.startswith("solo_") else "candidate_removal" if label.startswith("without_") else
            "neighbor" if label.startswith("neighbor_") else "control")
        row["parent_study_id"] = (combined_id if
            row["study_role"] in ("candidate_removal", "neighbor") else None)
        row["changed_candidate"] = (label.split("_", 1)[1].split("_", 1)[0] if
            row["study_role"] in ("solo", "candidate_removal", "neighbor") else None)
        row["changed_variant"] = (row["variants"][row["changed_candidate"]] if
            row["changed_candidate"] else None)
        row["resolved_parameters"] = {c: parameter_grid(c)[row["variants"][c]] for c in row["variants"]}
        yield row


def _study_candidate_rows(result: dict):
    for definition in _configuration_rows(result):
        for candidate in definition["resolved_parameters"]:
            parameters = definition["resolved_parameters"][candidate]
            yield {"symbol": result["symbol"], "study_id": definition["study_id"],
                   "candidate": candidate, "enabled": definition["switches"][candidate],
                   "variant": definition["variants"][candidate], "window_days": parameters["window"],
                   "discount_pct": parameters["discount_pct"],
                   "bin_fraction": parameters.get("bin_fraction"), "alarm_h": parameters.get("alarm_h"),
                   "uptick_days": parameters.get("uptick_days")}


def _parameter_definition_rows(result: dict, config: StudyConfig):
    for summary in result["summaries"]:
        if summary["scope"] == "full_sample_retrospective":
            yield {"symbol": result["symbol"], "parameter_id": parameter_id(result["symbol"], config.config_id, summary),
                   "config_id": config.config_id, **{key: summary[key] for key in
                   ("study_id", "horizon", "cohort", "exit_mode", "fee_bps", "slippage_bps")}}


def _stage_transactions(db, trades: list[dict]) -> None:
    validate_trade_records(trades, extension_columns=TRADE_EXTENSIONS)
    for start in range(0, len(trades), StagedTableWriter.CHUNK_SIZE):
        chunk = [storage.compact_row("transactions", TRANSACTION_TYPES, trade, clean, dumps, payload=False)
                 for trade in trades[start:start + StagedTableWriter.CHUNK_SIZE]]
        storage.insert_batch(db, "transactions", chunk)


def _processed_coverage(result: dict) -> dict:
    calendar = result["calendar"]
    return {"symbol": result["symbol"], "calendar_days": len(calendar),
            "observed_days": int(calendar.observed.sum()),
            "valid_days": int(calendar.data_reason.isna().sum()),
            "history_start": date_string(calendar.index.min()),
            "history_end": date_string(calendar.index.max()),
            "evaluation_status": "processed",
            "rejections": calendar.data_reason.dropna().value_counts().to_dict()}


def _symbol_counts(result: dict) -> dict:
    return {"selected_signals": sum(d["selected"] for d in result["selection_decisions"]),
            "suppressed_signals": sum(d["suppressed"] for d in result["selection_decisions"]),
            "filled_attempts": sum(f["fill_status"] == "filled" for f in result["fill_decisions"]),
            "no_fill_attempts": sum(f["fill_status"] != "filled" for f in result["fill_decisions"]),
            "completed_outcomes": sum(o["outcome_status"] == "closed" for o in result["outcomes"]),
            "unavailable_outcomes": sum(o["outcome_status"] != "closed" for o in result["outcomes"]),
            "zero_event_results": sum(s["count"] == 0 for s in result["summaries"])}


def stage_symbol_fragment(fragment: Path, result: dict, config: StudyConfig) -> dict:
    """Write one worker-owned database; no detailed result crosses the process boundary."""
    validate_results([result], config)
    fragment.mkdir(parents=True)
    symbol = result["symbol"]
    with duckdb.connect(str(fragment / "symbol.duckdb")) as db:
        writer = StagedTableWriter(db)
        storage.create_table(db, "transactions", TRANSACTION_TYPES, payload=False)
        db.execute("CREATE TABLE _aggregate_inputs (label VARCHAR, horizon INTEGER, "
            "cohort VARCHAR, exit_mode VARCHAR, fee_bps DOUBLE, slippage_bps DOUBLE, "
            "scope VARCHAR, symbol VARCHAR, date DATE, value DOUBLE, ordinal BIGINT)")
        for name in TABLE_COLUMNS:
            writer.append(name, _result_table_rows(result, config, name))
        writer.append("daily_candles", ({"symbol": symbol, "date": date.date().isoformat(),
            **row.to_dict()} for date, row in result["calendar"].iterrows()))
        writer.append("configurations", _configuration_rows(result))
        writer.append("study_candidates", _study_candidate_rows(result))
        writer.append("parameter_definitions", _parameter_definition_rows(result, config))
        _stage_transactions(db, result["trades"])
        outcome_count = _stage_aggregate_inputs(db, result, 0)
        writer.reconcile()
        storage.validate_references(db)
        db.execute("CHECKPOINT")
    cohort_counts = {cohort: [0, 0] for cohort in ("event", "matched_entries", "one_position_replay")}
    for outcome in result["outcomes"]:
        cohort_counts[outcome["cohort"]][outcome["outcome_status"] != "closed"] += 1
    metadata = {"symbol": symbol, "coverage": _processed_coverage(result),
        "skip": not any(d["signal"] for d in result["combined_days"] if d["label"] == "combined"),
        "counts": _symbol_counts(result), "table_counts": writer.counts,
        "stability": _stability_rows(result, config), "outcome_count": outcome_count}
    with (fragment / "metadata.pkl").open("wb") as handle:
        pickle.dump(metadata, handle, protocol=pickle.HIGHEST_PROTOCOL)
    return {"signal_count": sum(d["signal"] for d in result["combined_days"] if d["label"] == "combined"),
            "study_count": len(result["definitions"]), "cohort_counts": cohort_counts}


def run_symbol_task(task: tuple) -> dict:
    """Compute and stage one symbol; transfer only a fragment path and small counters."""
    symbol, cache_path, fragment_path, config_data, market_id = task
    calendar = None
    stage = "compute"
    try:
        config = StudyConfig(**config_data)
        config.validate()
        calendar = pd.read_pickle(cache_path)
        result = compute_symbol(symbol, calendar, config, market_id=market_id)
        add_reports(result, config)
        stage = "stage"
        completion = stage_symbol_fragment(Path(fragment_path), result, config)
        return {"symbol": symbol, "fragment": fragment_path, "completion": completion,
                "pid": os.getpid()}
    except Exception as exc:
        failure = {"symbol": symbol, "stage": stage, "error": f"{type(exc).__name__}: {exc}"}
        if calendar is not None:
            failure.update(history_start=date_string(calendar.index.min()),
                history_end=date_string(calendar.index.max()), calendar_days=len(calendar),
                observed_days=int(calendar.observed.sum()),
                valid_days=int(calendar.data_reason.isna().sum()))
        return {"symbol": symbol, "error": failure, "pid": os.getpid()}


def _merge_symbol_fragment(db, writer: StagedTableWriter,
                           fragment: Path, ordinal: int) -> tuple[dict, int]:
    with (fragment / "metadata.pkl").open("rb") as handle:
        metadata = pickle.load(handle)
    database_path = str(fragment / "symbol.duckdb").replace("'", "''")
    db.execute(f"ATTACH '{database_path}' AS symbol_fragment (READ_ONLY)")
    try:
        storage.validate_references(db, "symbol_fragment")
        storage.merge_evidence(db, "symbol_fragment")
        for name in FRAGMENT_TABLES:
            table = storage.physical(name)
            db.execute(f'INSERT INTO "{table}" SELECT * FROM symbol_fragment."{table}" ORDER BY rowid')
            writer.counts[name] += metadata["table_counts"][name]
        db.execute("INSERT INTO storage_transactions SELECT * FROM symbol_fragment.storage_transactions ORDER BY rowid")
        db.execute("INSERT INTO _aggregate_inputs SELECT label, horizon, cohort, exit_mode, "
            "fee_bps, slippage_bps, scope, symbol, date, value, ordinal + ? "
            "FROM symbol_fragment._aggregate_inputs ORDER BY rowid", [ordinal])
    finally:
        db.execute("DETACH symbol_fragment")
    return metadata, ordinal + metadata["outcome_count"]


def _filter_trade_results(db, writer: StagedTableWriter, counts: dict, minimum: int,
                          *, staged_aggregates: bool) -> set[tuple]:
    """Keep whole scenarios by their cross-symbol full-sample trade count."""
    columns = ("study_id", "horizon", "cohort", "exit_mode", "fee_bps", "slippage_bps")
    group = ", ".join(columns)
    db.execute(f"CREATE TEMP TABLE _retained_scenarios AS SELECT label, {group} "
        "FROM storage_summaries WHERE scope='full_sample_retrospective' "
        f"GROUP BY label, {group} HAVING sum(\"count\") >= ?", [minimum])
    join = " AND ".join(f"p.{c} IS NOT DISTINCT FROM s.{c}" for c in columns)
    db.execute("CREATE TEMP TABLE _retained_parameters AS SELECT p.parameter_id, "
        f"{storage.identity_expression('parameter_id')} AS logical_id "
        f"FROM storage_parameter_definitions p JOIN _retained_scenarios s ON {join}")
    # Parameter IDs are symbol-specific; qualifying scenarios keep every symbol
    # and every reporting scope, including zero-trade slices of those scenarios.
    db.execute("DELETE FROM storage_transactions WHERE trade_id IN (SELECT trade_id FROM storage_outcomes "
               "WHERE parameter_id NOT IN (SELECT parameter_id FROM _retained_parameters))")
    for name in ("outcomes", "summaries", "parameter_definitions"):
        db.execute(f"DELETE FROM storage_{name} WHERE parameter_id NOT IN "
                   "(SELECT parameter_id FROM _retained_parameters)")
    db.execute("DELETE FROM storage_comparisons WHERE combined_parameter_id NOT IN "
               "(SELECT logical_id FROM _retained_parameters) OR control_parameter_id NOT IN "
               "(SELECT logical_id FROM _retained_parameters)")
    scenario_columns = columns[1:]
    join = " AND ".join(f"p.{c} IS NOT DISTINCT FROM s.{c}" for c in scenario_columns)
    db.execute("DELETE FROM storage_eligible_day_outcomes p WHERE NOT EXISTS "
               f"(SELECT 1 FROM _retained_scenarios s WHERE s.label='combined' AND {join})")
    if staged_aggregates:
        join = " AND ".join(f"p.{c} IS NOT DISTINCT FROM s.{c}" for c in
                            ("label", *scenario_columns) if c not in ("cohort", "exit_mode"))
        db.execute("DELETE FROM _aggregate_inputs p WHERE NOT EXISTS (SELECT 1 FROM _retained_scenarios s "
                   f"WHERE {join} AND p.cohort=fv_key(s.cohort) AND p.exit_mode=fv_key(s.exit_mode))")
    for name in ("outcomes", "summaries", "parameter_definitions", "comparisons", "eligible_day_outcomes"):
        writer.counts[name] = _stored_count(db, name)
    completed, unavailable = db.execute("SELECT count(*) FILTER (WHERE outcome_status=?), "
        "count(*) FILTER (WHERE outcome_status<>?) FROM storage_outcomes", [storage.encode("closed")] * 2).fetchone()
    counts.update(completed_outcomes=completed, unavailable_outcomes=unavailable,
                  zero_event_results=db.execute('SELECT count(*) FROM storage_summaries WHERE "count"=0').fetchone()[0])
    return set(db.execute("SELECT label, horizon, fv_key(cohort), fv_key(exit_mode), fee_bps, slippage_bps "
                          "FROM _retained_scenarios").fetchall())


def _retained_stability(db, stability: list[dict]) -> list[dict]:
    """Remove discarded variants' statistics from the stability report."""
    rows = db.execute("SELECT symbol, substr(label, 6, 4), horizon, count(*), count(mean_return_pct), "
        "max(mean_return_pct)-min(mean_return_pct), bool_or(sparse) FROM storage_summaries "
        "WHERE starts_with(label, 'solo_') AND scope='full_sample_retrospective' AND cohort=? "
        "GROUP BY 1, 2, 3", [storage.encode("event")]).fetchall()
    retained = {tuple(r[:3]): r[3:] for r in rows}
    result = []
    for row in stability:
        attempted, outcomes, spread, sparse = retained.get((row["symbol"], row["candidate"], row["horizon"]),
                                                          (0, 0, None, False))
        result.append({**row, "attempted_variants": attempted, "variants_with_outcomes": outcomes,
                       "mean_return_range_pp": spread, "sparse": sparse})
    return result


def _finalize_database(db, metadata: dict, table_counts: dict, progress=None) -> None:
    """Validate staged records and finish the shared publication contract."""
    # All symbol workers have finished. Bound parallel memory use for the
    # large reference-validation joins and ART index builds.
    threads = db.execute("SELECT current_setting('threads')").fetchone()[0]
    if threads > 4:
        db.execute("SET threads=4")
    counts = metadata["counts"]
    counts.update(table_counts)
    grid_count = 4 * len(metadata["config"]["switches"])
    counts.update(config_settings=1, parameter_grid=grid_count, transactions=table_counts["outcomes"],
                  parameter_results=table_counts["summaries"], parameter_trades=table_counts["outcomes"])
    if progress:
        progress("Reconciling physical table row counts and canonical transaction IDs")
    _reconcile_table_counts(db, {**table_counts, "config_settings": 1, "parameter_grid": grid_count})
    transaction_count = _transaction_count(db)
    if transaction_count != (table_counts["outcomes"], table_counts["outcomes"]):
        raise ValueError("Canonical table identities do not reconcile")
    if progress:
        progress("Validating stored category and evidence references")
    storage.validate_references(db)
    if progress:
        progress("Creating publication metadata and compatibility views")
    storage.create_metadata(db, metadata, dumps)
    storage.create_run_metadata(db)
    db.execute("CREATE VIEW parameter_results AS SELECT * FROM summaries")
    db.execute("CREATE VIEW parameter_trades AS SELECT o.*, "
        "e.vote_vector, e.constituent_references, "
        "t.source_event_id, t.status, t.record_type, t.entry_time_precision, t.entry_timestamp_utc, "
        "t.exit_time_precision, t.exit_timestamp_utc, "
        "COALESCE(t.entry_date, CAST(t.entry_timestamp_utc AT TIME ZONE 'UTC' AS DATE)) "
        "AS transaction_entry_date, COALESCE(t.exit_date, CAST(t.exit_timestamp_utc AT TIME ZONE 'UTC' AS DATE)) "
        "AS transaction_exit_date FROM outcomes o JOIN transactions t ON o.trade_id=t.trade_id "
        "JOIN outcome_evidence e ON e.trade_id=o.trade_id")
    db.execute("CREATE VIEW parameter_result_trades AS SELECT r.parameter_result_id, t.* "
        "FROM parameter_results r JOIN parameter_trades t ON r.parameter_id=t.parameter_id "
        "WHERE r.scope='full_sample_retrospective' OR "
        "(r.scope=t.period AND regexp_matches(r.scope, '^[0-9]{4}$')) OR "
        "(r.scope=t.split AND NOT t.purged)")
    for table, keys in (("parameter_definitions", ("parameter_id",)),
                        ("summaries", ("parameter_result_id",)),
                        ("outcomes", ("trade_id",)),
                        ("configurations", ("symbol", "study_id")),
                        ("study_candidates", ("symbol", "study_id", "candidate")),
                        ("selection_decisions", ("symbol", "study_id", "event_id")),
                        ("fill_decisions", ("symbol", "study_id", "event_id")),
                        ("daily_candles", ("symbol", "date"))):
        if progress:
            progress(f"Validating unique identities: {table}")
        _require_unique(db, table, keys)
    if progress:
        progress("Creating index: candidate_lookup")
    db.execute("CREATE INDEX candidate_lookup ON storage_candidate_days(symbol, candidate, variant, date)")
    if progress:
        progress("Creating index: event_lookup")
    db.execute("CREATE INDEX event_lookup ON storage_outcomes(symbol, study_id, horizon, date)")
    if progress:
        progress("Creating index: result_identity")
    db.execute("CREATE UNIQUE INDEX result_identity ON storage_summaries(parameter_result_id)")
    if progress:
        progress("Creating index: trade_identity")
    db.execute("CREATE UNIQUE INDEX trade_identity ON storage_transactions(trade_id)")
    if progress:
        progress("Creating index: parameter_identity")
    db.execute("CREATE UNIQUE INDEX parameter_identity ON storage_parameter_definitions(parameter_id)")
    if progress:
        progress("Creating index: selection_event_lookup")
    db.execute("CREATE INDEX selection_event_lookup ON storage_selection_decisions(symbol, study_id, event_id)")
    if progress:
        progress("Creating index: fill_event_lookup")
    db.execute("CREATE INDEX fill_event_lookup ON storage_fill_decisions(symbol, study_id, event_id)")
    if progress:
        progress("Creating index: replay_event_lookup")
    db.execute("CREATE INDEX replay_event_lookup ON storage_replay_decisions(symbol, study_id, event_id)")
    if progress:
        progress("Checkpointing final database")
    db.execute("CHECKPOINT")


def _replace_current(output_dir: Path, manifest: dict) -> None:
    temp = output_dir / f".current-{uuid.uuid4().hex}.json"
    try:
        temp.write_text(dumps(manifest) + "\n", encoding="utf-8")
        temp.replace(output_dir / "current.json")
    finally:
        temp.unlink(missing_ok=True)


def _write_bundle_files(output_dir: Path, bundle: Path, metadata: dict, report: dict, *, commit: bool) -> None:
    (bundle / "metadata.json").write_text(dumps(metadata) + "\n", encoding="utf-8")
    (bundle / "report.json").write_text(dumps(report) + "\n", encoding="utf-8")
    if commit and metadata["completion_status"] == "complete":
        run_name = bundle.name
        artifact = f"{run_name}/{ARTIFACT_FILENAME}"
        manifest = {"schema_version": SCHEMA_VERSION, "bundle": run_name,
            "artifact": artifact, "config_id": metadata["config_id"],
            "artifact_generation_id": metadata["artifact_generation_id"], "completion_status": "complete",
            "artifacts": [{"config_id": metadata["config_id"], "bundle": run_name, "artifact": artifact}]}
        _replace_current(output_dir, manifest)


def publish(output_dir: Path, results, config: StudyConfig, report: dict | None,
            *, cutoff: str, source: str, failures: list | None = None,
            source_skips: list | None = None,
            requested_symbols: list[str] | None = None, universe: dict | None = None, commit: bool = True,
            progress=None, min_total_trades: int = 0) -> Path:
    """Write each ordered symbol into the final run bundle."""
    if type(min_total_trades) is not int or min_total_trades < 0:
        raise ValueError("min_total_trades must be a nonnegative integer")
    failures = [] if failures is None else failures
    source_skips = [] if source_skips is None else source_skips
    output_dir = output_dir.resolve()
    output_dir.mkdir(parents=True, exist_ok=True)
    token = uuid.uuid4().hex
    run_name = f"run-{config.config_id}-{token[:8]}"
    bundle = output_dir / run_name
    stage = bundle
    stage.mkdir()
    metadata = {"schema_version": SCHEMA_VERSION, "methodology": config.methodology,
                "generated_at_utc": datetime.now(timezone.utc).isoformat(),
                "artifact_generation_id": token, "source_timeframe": "1d",
                "duckdb_version": duckdb.__version__, "numpy_version": np.__version__,
                "pandas_version": pd.__version__, "python_version": sys.version,
                "config_id": config.config_id, "config": config.identity(),
                "cutoff_utc": cutoff, "source": source, "symbols": [],
                "requested_symbols": [], "failures": failures, "completion_status": "complete",
                "counts": {}, "skips": [], "coverage": []}
    if universe is not None:
        metadata["universe"] = universe
    try:
        with duckdb.connect(str(stage / ARTIFACT_FILENAME)) as db:
            writer = StagedTableWriter(db)
            storage.create_table(db, "transactions", TRANSACTION_TYPES, payload=False)
            if report is None:
                db.execute("CREATE TEMP TABLE _aggregate_inputs (label VARCHAR, horizon INTEGER, "
                    "cohort VARCHAR, exit_mode VARCHAR, fee_bps DOUBLE, slippage_bps DOUBLE, "
                    "scope VARCHAR, symbol VARCHAR, date DATE, value DOUBLE, ordinal BIGINT)")
            stability = []
            ordinal = 0
            counts = metadata["counts"]
            counts.update(selected_signals=0, suppressed_signals=0, filled_attempts=0,
                          no_fill_attempts=0, completed_outcomes=0, unavailable_outcomes=0,
                          zero_event_results=0)
            for result in results:
                if isinstance(result, Path):
                    if report is not None:
                        raise ValueError("Staged symbol fragments require staged aggregation")
                    fragment_metadata, ordinal = _merge_symbol_fragment(db, writer, result, ordinal)
                    symbol = fragment_metadata["symbol"]
                    metadata["symbols"].append(symbol)
                    metadata["coverage"].append(fragment_metadata["coverage"])
                    if fragment_metadata["skip"]:
                        metadata["skips"].append({"symbol": symbol, "reason": "no_combined_signals"})
                    stability.extend(fragment_metadata["stability"])
                    for key, value in fragment_metadata["counts"].items():
                        counts[key] += value
                    resolved_fragment = result.resolve()
                    if (not resolved_fragment.is_relative_to(output_dir) or
                            not resolved_fragment.parent.name.startswith(".fragments-")):
                        raise ValueError(f"Unexpected staged fragment path: {result}")
                    shutil.rmtree(resolved_fragment)
                    del result
                    continue
                validate_results([result], config)
                symbol = result["symbol"]
                metadata["symbols"].append(symbol)
                metadata["coverage"].append(_processed_coverage(result))
                if not any(d["signal"] for d in result["combined_days"] if d["label"] == "combined"):
                    metadata["skips"].append({"symbol": symbol, "reason": "no_combined_signals"})
                for name in TABLE_COLUMNS:
                    writer.append(name, _result_table_rows(result, config, name))
                writer.append("daily_candles", ({"symbol": symbol, "date": date.date().isoformat(),
                    **row.to_dict()} for date, row in result["calendar"].iterrows()))
                writer.append("configurations", _configuration_rows(result))
                writer.append("study_candidates", _study_candidate_rows(result))
                writer.append("parameter_definitions", _parameter_definition_rows(result, config))
                _stage_transactions(db, result["trades"])
                if report is None:
                    ordinal = _stage_aggregate_inputs(db, result, ordinal)
                    stability.extend(_stability_rows(result, config))
                for key, value in _symbol_counts(result).items():
                    counts[key] += value
                del result

            if min_total_trades:
                metadata["min_total_trades"] = min_total_trades
                retained = _filter_trade_results(db, writer, counts, min_total_trades,
                                                 staged_aggregates=report is None)
                if progress:
                    progress(f"Retained {len(retained)} trade scenarios with at least {min_total_trades} total trades")
                stability = _retained_stability(db, stability if report is None else report["stability"])
                if report is not None:
                    report = {**report, "stability": stability, "aggregates": [r for r in report["aggregates"]
                        if tuple(r[c] for c in ("label", "horizon", "cohort", "exit_mode", "fee_bps", "slippage_bps"))
                        in retained]}
                metadata["outcomes_by_cohort"] = {cohort: [completed, unavailable] for cohort, completed, unavailable in
                    db.execute("SELECT fv_key(cohort), count(*) FILTER (WHERE outcome_status=?), "
                        "count(*) FILTER (WHERE outcome_status<>?) FROM storage_outcomes GROUP BY cohort",
                        [storage.encode("closed")] * 2).fetchall()}

            if progress:
                progress(f"Staged {len(metadata['symbols'])} symbols; calculating cross-symbol report")
            if report is None:
                report = _aggregate_staged(db, config, stability)
                db.execute("DROP TABLE _aggregate_inputs")
            if min_total_trades:
                report["limitations"] = publication_limitations(config, min_total_trades)
            if progress:
                progress(f"Calculated {len(report['aggregates'])} aggregate rows; finalizing database")
            if requested_symbols is None:
                requested_symbols = sorted(metadata["symbols"] + [f["symbol"] for f in failures]
                                           + [s["symbol"] for s in source_skips])
            metadata["requested_symbols"] = requested_symbols
            metadata["skips"].extend(source_skips)
            for status, items in (("skipped", source_skips), ("failed", failures)):
                metadata["coverage"].extend({"symbol": f["symbol"], "calendar_days": f.get("calendar_days", 0),
                    "observed_days": f.get("observed_days", 0), "valid_days": f.get("valid_days", 0),
                    "history_start": f.get("history_start"), "history_end": f.get("history_end"),
                    "evaluation_status": status, "failure_stage": f.get("stage"),
                    "failure_reason": f.get("error"), "rejections": {}} for f in items)
            covered = [row["symbol"] for row in metadata["coverage"]]
            if len(set(covered)) != len(covered) or sorted(covered) != sorted(requested_symbols):
                raise ValueError("Requested symbol coverage does not reconcile")
            metadata["symbols_requested"] = len(requested_symbols)
            metadata["symbols_processed"] = len(metadata["symbols"])
            metadata["symbols_failed"] = len(failures)
            metadata["symbols_skipped"] = len(source_skips)
            metadata["completion_status"] = "failed" if failures or not metadata["symbols"] else "complete"
            writer.append("symbol_coverage", metadata["coverage"])
            for row in report["aggregates"]:
                row["event_weighted_mean_pct"] = row["event_weighted"]["mean_return_pct"]
                row["equal_symbol_mean_pct"] = row["equal_symbol"]["mean_return_pct"]
                row["event_weighted_completed_count"] = row["event_weighted"]["completed_count"]
                row["equal_symbol_completed_count"] = row["equal_symbol"]["completed_count"]
                row["ci_low_pct"] = row["uncertainty"]["ci_low_pct"]
                row["ci_high_pct"] = row["uncertainty"]["ci_high_pct"]
                row["calendar_blocks"] = row["uncertainty"]["calendar_blocks"]
                row["uncertainty_reason"] = row["uncertainty"]["uncertainty_reason"]
            writer.append("aggregates", report["aggregates"])
            writer.append("stability", report["stability"])
            _write_table(db, "config_settings", {"config_id": "VARCHAR", "horizons": "JSON",
                "fee_bps": "JSON", "slippage_bps": "JSON", "exit_modes": "JSON",
                "stop_pct": "DOUBLE", "max_holding_days": "INTEGER", "cooldown_bars": "INTEGER",
                "development_end": "DATE", "validation_end": "DATE", "bootstrap_samples": "INTEGER",
                "bootstrap_block_days": "INTEGER", "seed": "INTEGER", "neighbors": "BOOLEAN",
                "methodology_rules": "JSON"}, [{"config_id": config.config_id, **asdict(config),
                    "methodology_rules": config.identity()["rules"]}])
            grid = [{"candidate": c, "variant": v, "parameters": p}
                    for c in config.candidates for v, p in enumerate(parameter_grid(c))]
            _write_table(db, "parameter_grid", {"candidate": "VARCHAR", "variant": "INTEGER",
                "parameters": "JSON"}, grid)
            if min_total_trades:
                # Recovery must reconcile the filtered grid, whose size cannot
                # be inferred from the complete attempted parameter grid.
                counts.update(writer.counts)
            _finalize_database(db, metadata, writer.counts, progress)
        _write_bundle_files(output_dir, bundle, metadata, report, commit=commit)
        return bundle
    except Exception as exc:
        diagnostic = {**metadata, "completion_status": "failed",
                      "publication_error": f"{type(exc).__name__}: {exc}"}
        (output_dir / f"failed-{token}.json").write_text(dumps(diagnostic) + "\n", encoding="utf-8")
        raise


# =============================================================================
# Local and offline input, CLI configuration and entry point
# =============================================================================

def fetch_candles(symbol: str, cutoff: pd.Timestamp, data_dir: Path = DEFAULT_DATA_DIR) -> pd.DataFrame:
    """Read local daily OHLC with an owned read-only connection; never download."""
    if cutoff.tzinfo is None:
        raise ValueError("cutoff requires a timezone")
    cutoff = cutoff.tz_convert("UTC")
    # The shared reader validates the schema, timeframe and migration/runtime
    # metadata and closes its connection even when querying fails.
    raw = load_raw_candles("1d", symbol, end=cutoff.normalize(), data_dir=data_dir)
    return _prepare_fair_value_candles(raw, symbol, cutoff)


def _prepare_fair_value_candles(raw: pd.DataFrame | None, symbol: str, cutoff: pd.Timestamp) -> pd.DataFrame:
    if raw is None:
        raise NoCompletedCandlesError(f"No completed local 1d candles for {symbol} at cutoff {cutoff.isoformat()}")
    raw = raw.set_index("Open time").loc[:, list(OHLC)]
    raw.index = pd.to_datetime(raw.index, utc=True).as_unit("ns")
    raw.index.name = "date"
    if raw.index.hasnans or raw.index.has_duplicates or any(raw.index != raw.index.normalize()):
        raise ValueError("Candle dates must be unique UTC daily boundaries")
    raw = raw.loc[raw.index + DAY <= cutoff]
    if raw.empty:
        raise NoCompletedCandlesError(f"No completed local 1d candles for {symbol} at cutoff {cutoff.isoformat()}")
    return raw


def fetch_candle_histories(symbols: list[str], cutoff: pd.Timestamp, data_dir: Path) -> dict[str, pd.DataFrame]:
    """Read all selected completed-day OHLC histories from one local snapshot."""
    if cutoff.tzinfo is None:
        raise ValueError("cutoff requires a timezone")
    end = cutoff.tz_convert("UTC").normalize().tz_localize(None).to_pydatetime()
    with closing(open_database_for_read("1d", data_dir=data_dir)) as connection:
        raw = connection.execute("""
            SELECT symbol, open_time AS "Open time", open AS "Open", high AS "High",
                   low AS "Low", close AS "Close"
            FROM candles WHERE symbol IN (SELECT unnest(?::VARCHAR[])) AND open_time < ?
            ORDER BY symbol, open_time
        """, [symbols, end]).fetchdf()
    console_print(f"Daily data loaded:   {len(raw):,} candles across {raw['symbol'].nunique():,} symbols", flush=True)
    return {symbol: rows.drop(columns="symbol").reset_index(drop=True)
            for symbol, rows in raw.groupby("symbol", sort=False)}


def synthetic_candles(days: int = 310) -> pd.DataFrame:
    """Deterministic consolidation, decline and uptick, explicitly synthetic."""
    t = np.arange(days)
    close = np.where(t < 180, 100 + 4 * (-1.) ** t, 100.)
    close[245:250] = [94., 92., 93., 93.5, 94.]
    close[250:] = np.linspace(94., 106., days - 250)
    return pd.DataFrame({"Open": close, "High": close + .25, "Low": close - .25, "Close": close},
                        index=pd.date_range("2023-01-01", periods=days, tz="UTC"))


def load_batch_symbols(path: Path) -> list[str]:
    """Read the distinct crypto batch membership union without modifying SQLite."""
    path = RESEARCH_PROFILE.require_batch_database(path)
    if not path.is_file():
        raise FileNotFoundError(f"Batch database not found: {path}")
    try:
        with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
            rows = db.execute("SELECT DISTINCT symbol FROM batch_top_symbols ORDER BY symbol").fetchall()
    except sqlite3.Error as exc:
        raise ValueError(f"Cannot read batch_top_symbols from {path}: {exc}") from exc
    symbols = sorted({normalize_symbol(row[0]) for row in rows})
    if not symbols:
        raise ValueError(f"No symbols in batch_top_symbols in {path}")
    return symbols


def default_local_symbols(data_dir: Path, *, candidates: tuple[str, ...] = CANDIDATES,
                          batches_db: Path = DEFAULT_BATCHES_DB) -> list[str]:
    """Main-study batch universe; separate standalone studies retain their source."""
    if candidates == CANDIDATES:
        return load_batch_symbols(batches_db)
    if uses_default_candle_root(data_dir, "futures"):
        return load_usdt_market_symbols("futures", "1d")
    return [s for s in list_symbols("1d", data_dir=data_dir) if s.endswith("USDT")]


def build_parser(candidates: tuple[str, ...] = CANDIDATES, *,
                 output_name: str = "fair_value_research") -> argparse.ArgumentParser:
    # Keep CLI help concise while the module docstring carries the full methodology.
    parser = argparse.ArgumentParser(description=(__doc__.split("\n\n", 1)[0] if candidates == CANDIDATES else
                     standalone_module(candidates[0]).__doc__.split("\n", 1)[0]))
    source = parser.add_mutually_exclusive_group()
    source.add_argument("--synthetic", action="store_true", help="Small deterministic offline demonstration")
    source.add_argument("--snapshot", action="append", metavar="SYMBOL=CSV", help="OHLC snapshot, date column; repeat per symbol")
    source.add_argument("--local", action="store_true",
                        help="Read local DuckDB (default source; no network)")
    universe_help = "distinct symbols from batches.db" if candidates == CANDIDATES else "saved Futures USDT daily-history markets"
    parser.add_argument("--symbol", action="append",
                        help=f"Restrict local input to this uppercase USDT pair; repeat per symbol (default: {universe_help})")
    if candidates == CANDIDATES:
        parser.add_argument("--batches-db", type=Path, default=DEFAULT_BATCHES_DB,
                            help="Crypto batch universe SQLite file (default: repository batches.db)")
    parser.add_argument("--data-dir", type=Path, default=DEFAULT_DATA_DIR,
                        help="Candle data root containing duckdb/klines_1d.duckdb (default: Strategies/data)")
    parser.add_argument("--source-label", default="user_supplied_binance_spot_snapshot")
    parser.add_argument("--cutoff", default=None, help="Timezone-aware UTC cutoff; default current UTC time")
    parser.add_argument("--config", action="append", type=Path, help="Explicit StudyConfig JSON; repeat for selected configurations")
    parser.add_argument("--workers", type=int, default=25,
                        help="spawned CPU workers, 1 through 32 (default: 2)")
    parser.add_argument("--horizons", help=("Comma-separated subset of 15,30,45,60,90,180,360 "
                        f"(default: {','.join(map(str, default_horizons(candidates)))})"))
    parser.add_argument("--central-costs-only", action="store_true",
                        help="Use only 10 bp fees / 5 bp slippage per side instead of the zero-cost default")
    parser.add_argument("--fixed-exits-only", action="store_true")
    if candidates == CANDIDATES:
        parser.add_argument("--min-total-trades", type=int, default=MIN_TOTAL_TRADES,
                            help="Minimum trades across symbols per study/horizon/cohort/exit/cost scenario "
                                 f"(default: {MIN_TOTAL_TRADES}; 0 disables filtering)")
    else:
        parser.set_defaults(min_total_trades=0)
    parser.add_argument("--neighbors", action="store_true", default=None, help="Add one-candidate parameter neighbors of the configured rule")
    parser.add_argument("--development-end")
    parser.add_argument("--validation-end")
    parser.add_argument("--output-dir", type=Path, default=RESEARCH_DIR.parent / "output" / output_name)
    for c in candidates:
        parser.add_argument(f"--{c.lower()}", action=argparse.BooleanOptionalAction, default=None)
        parser.add_argument(f"--{c.lower()}-variant", type=int, choices=range(4), default=None)
    return parser


def configurations(args, candidates: tuple[str, ...] = CANDIDATES) -> list[StudyConfig]:
    sources = args.config or [None]
    configs = []
    for path in sources:
        data = json.loads(path.read_text(encoding="utf-8")) if path else {}
        if not isinstance(data, dict) or set(data) - {f.name for f in fields(StudyConfig)}:
            raise ValueError("Configuration must be an object containing only StudyConfig fields")
        for key in ("horizons", "fee_bps", "slippage_bps", "exit_modes"):
            if key in data:
                data[key] = tuple(data[key])
        data.setdefault("horizons", default_horizons(candidates))
        if candidates != CANDIDATES:
            data.setdefault("switches", dict.fromkeys(candidates, True))
            data.setdefault("variants", dict.fromkeys(candidates, 0))
        config = StudyConfig(**data)
        if config.candidates != candidates or set(config.variants) != set(candidates):
            raise ValueError("Configuration candidates do not match this script")
        for c in candidates:
            value = getattr(args, c.lower())
            if value is not None:
                config.switches[c] = value
            variant = getattr(args, f"{c.lower()}_variant")
            if variant is not None:
                config.variants[c] = variant
        if args.horizons:
            config.horizons = tuple(int(x) for x in args.horizons.split(","))
        if args.central_costs_only:
            config.fee_bps, config.slippage_bps = (10.,), (5.,)
        if args.fixed_exits_only:
            config.exit_modes = ("fixed",)
        for key in ("development_end", "validation_end", "neighbors"):
            if getattr(args, key) is not None:
                setattr(config, key, getattr(args, key))
        config.validate()
        if config.config_id not in {c.config_id for c in configs}:
            configs.append(config)
    return configs


def load_snapshot(path: Path) -> pd.DataFrame:
    try:
        data = pd.read_csv(path)
    except FileNotFoundError as exc:
        raise NoCompletedCandlesError(f"No candle snapshot at {path}") from exc
    if "date" not in data:
        raise ValueError("Snapshot must contain date, Open, High, Low, Close")
    if "observed" in data:
        data = data.loc[data.observed.astype(str).str.lower() == "true"]
    return data.set_index("date").loc[:, list(OHLC)]


def console_print(message: str, *, file=None, flush: bool = False) -> None:
    """Do not let an unsupported Unicode market name abort a publication."""
    stream = sys.stdout if file is None else file
    encoding = getattr(stream, "encoding", None)
    if encoding:
        message = message.encode(encoding, errors="backslashreplace").decode(encoding)
    print(message, file=stream, flush=flush)


def main(argv: list[str] | None = None, *, candidates: tuple[str, ...] = CANDIDATES,
         output_name: str = "fair_value_research") -> int:
    parser = build_parser(candidates, output_name=output_name)
    args = parser.parse_args(argv)
    try:
        if not 1 <= args.workers <= 32:
            raise ValueError("workers must be from 1 through 32")
        if args.min_total_trades < 0:
            raise ValueError("min-total-trades must be nonnegative")
        cutoff = pd.Timestamp(args.cutoff) if args.cutoff else pd.Timestamp.now(tz="UTC")
        if cutoff.tzinfo is None:
            raise ValueError("cutoff requires a timezone")
        cutoff = cutoff.tz_convert("UTC")
        configs = configurations(args, candidates)
        universe = None
        if args.synthetic:
            inputs = {"SYNTHUSDT": None}
            source = "synthetic_demonstration_not_market_data"
            if args.cutoff is None:
                cutoff = synthetic_candles().index.max() + DAY
        elif args.snapshot:
            inputs = {}
            for value in args.snapshot:
                symbol, sep, path = value.partition("=")
                if not sep or symbol in inputs:
                    raise ValueError("Snapshot arguments must be unique SYMBOL=CSV pairs")
                inputs[symbol] = Path(path)
            source = args.source_label
        else:
            args.local = True
            args.data_dir = args.data_dir.resolve()
            if candidates == CANDIDATES:
                batch_path = RESEARCH_PROFILE.require_batch_database(args.batches_db)
                members = default_local_symbols(args.data_dir, batches_db=batch_path)
                outside = sorted(set(args.symbol or ()) - set(members))
                if outside:
                    raise ValueError("Requested symbols outside batches.db: " + ", ".join(outside))
                symbols = args.symbol or members
                universe = {"kind": "distinct_batch_symbol_union", "batches_db_path": str(batch_path),
                            "table": "batch_top_symbols", "batch_symbol_count": len(members)}
            else:
                symbols = args.symbol or default_local_symbols(args.data_dir, candidates=candidates)
            if not symbols:
                raise ValueError(f"No USDT symbols found in {db_path_for_interval('1d', data_dir=args.data_dir)}")
            inputs = dict.fromkeys(symbols)
            source = f"local_duckdb_utc_daily:{db_path_for_interval('1d', data_dir=args.data_dir)}"
        # Some stored base assets use Unicode letters; the quote remains USDT.
        if any(s != s.upper() or not re.fullmatch(r"[^\W_]+USDT", s) for s in inputs):
            raise ValueError("Symbols must be uppercase USDT pairs")
    except (ValueError, TypeError, OSError, CandleStoreError) as exc:
        parser.error(str(exc))

    started = perf_counter()

    def progress(message: str) -> None:
        console_print(f"[{perf_counter() - started:.1f}s] {message}", flush=True)

    progress(f"Loading {len(inputs)} symbols from {source}")

    # Normalize once across explicit configurations, but keep histories on disk.
    # The cache is private to this invocation and is never a published artifact.
    cache_root = args.output_dir.resolve() / f".candles-{uuid.uuid4().hex}"
    cache_root.mkdir(parents=True)
    histories = {}
    source_error = None

    def load(item):
        index, symbol = item
        if source_error is not None:
            return symbol, None, source_error, False
        try:
            raw = synthetic_candles() if args.synthetic else (
                load_snapshot(inputs[symbol]) if args.snapshot else
                _prepare_fair_value_candles(histories.get(symbol), symbol, cutoff))
            calendar = normalize_candles(raw, cutoff)
            cache_path = cache_root / f"{index:08d}.pkl"
            calendar.to_pickle(cache_path)
            return symbol, cache_path, None, False
        except NoCompletedCandlesError as exc:
            return symbol, None, f"{type(exc).__name__}: {exc}", True
        except Exception as exc:
            return symbol, None, f"{type(exc).__name__}: {exc}", False

    try:
        if not args.synthetic and not args.snapshot:
            try:
                histories = fetch_candle_histories(sorted(inputs), cutoff, args.data_dir)
            except Exception as exc:
                source_error = f"{type(exc).__name__}: {exc}"
        with ThreadPoolExecutor(max_workers=min(args.workers, 8)) as pool:
            loaded = list(pool.map(load, enumerate(sorted(inputs))))
        histories.clear()
        load_failures = [{"symbol": s, "error": e, "stage": "data"} for s, _, e, skip in loaded if e and not skip]
        source_skips = [{"symbol": s, "error": e, "stage": "data", "reason": "missing_source_history"}
                        for s, _, e, skip in loaded if skip]
        progress(f"Loaded {len(loaded) - len(load_failures) - len(source_skips)}/{len(inputs)} candle histories; "
                 f"{len(source_skips)} skipped, {len(load_failures)} data failures")
        for skipped in source_skips:
            progress(f"Skipped {skipped['symbol']}: {skipped['error']}")
        if not any(path is not None for _, path, _, _ in loaded):
            for failure in load_failures:
                console_print(json.dumps(failure, sort_keys=True), file=sys.stderr)
            console_print("No symbols have usable candle history; no study published.", file=sys.stderr)
            return 1
        exit_code = 0
        published = []
        for config in configs:
            failures = load_failures.copy()
            signal_counts = []
            cohort_counts = {cohort: [0, 0] for cohort in ("event", "matched_entries", "one_position_replay")}
            study_count = 0
            output_dir = args.output_dir / config.config_id if len(configs) > 1 else args.output_dir
            fragment_root = output_dir.resolve() / f".fragments-{uuid.uuid4().hex}"
            fragment_root.mkdir(parents=True)
            config_data = asdict(config)
            progress(f"Computing configuration {config.config_id} with {args.workers} spawned workers")

            def ordered_fragments():
                nonlocal study_count
                items = iter((index, item) for index, item in enumerate(loaded) if item[1] is not None)
                # Spawn must unpickle a stable module-level callable even when this
                # CLI was launched as __main__ or loaded under a benchmark alias.
                worker_task = importlib.import_module("aa_fair_value").run_symbol_task
                with ProcessPoolExecutor(max_workers=args.workers, mp_context=get_context("spawn")) as pool:
                    pending = deque()

                    def submit_next() -> None:
                        while item := next(items, None):
                            index, (symbol, cache_path, _, _) = item
                            fragment = fragment_root / f"{index:08d}-{symbol}"
                            task = (symbol, str(cache_path), str(fragment),
                                    config_data, None if args.local else "binance_spot")
                            try:
                                pending.append((symbol, pool.submit(worker_task, task)))
                                return
                            except Exception as exc:
                                failures.append({"symbol": symbol, "stage": "worker",
                                    "error": f"{type(exc).__name__}: {exc}"})
                                progress(f"Worker failed for {symbol}; {len(failures)} failures")

                    for _ in range(args.workers):
                        submit_next()
                    while pending:
                        symbol, future = pending.popleft()
                        try:
                            completion = future.result()
                        except Exception as exc:
                            completion = {"error": {"symbol": symbol, "stage": "worker",
                                "error": f"{type(exc).__name__}: {exc}"}}
                        if "error" in completion:
                            failures.append(completion["error"])
                            progress(f"Worker failed for {symbol}; {len(failures)} failures")
                        else:
                            info = completion["completion"]
                            signal_counts.append((symbol, info["signal_count"]))
                            study_count = info["study_count"]
                            for cohort, values in info["cohort_counts"].items():
                                cohort_counts[cohort][0] += values[0]
                                cohort_counts[cohort][1] += values[1]
                            progress(f"Completed {symbol}: {len(signal_counts)} processed, "
                                     f"{len(failures)} failed; {info['signal_count']} combined signal days")
                            yield Path(completion["fragment"])
                        del future, completion
                        submit_next()

            try:
                fragments = ordered_fragments()
                try:
                    path = publish(output_dir, fragments, config, None, cutoff=cutoff.isoformat(),
                                   source=source, failures=failures, source_skips=source_skips,
                                   requested_symbols=sorted(inputs),
                                   universe=universe,
                                   commit=len(configs) == 1, progress=progress,
                                   min_total_trades=args.min_total_trades)
                finally:
                    fragments.close()
                if not failures:
                    published.append((config, path))
                for symbol, signals in signal_counts:
                    console_print(f"{symbol}: {signals} combined signal days; {config.config_id}")
                console_print(f"{'FAILED diagnostic' if failures else 'Published'}: {path}")
                progress(f"{'Failed' if failures else 'Published'} {config.config_id}: "
                         f"{len(signal_counts)} processed, {len(source_skips)} skipped, {len(failures)} failed")
                if not failures:
                    saved_metadata = json.loads((path / "metadata.json").read_text(encoding="utf-8"))
                    counts = saved_metadata["counts"]
                    console_print(f"Coverage: {len(inputs)} requested, {len(signal_counts)} processed, {len(source_skips)} skipped, 0 failed; "
                          f"{study_count} studies per symbol; "
                          f"{counts['parameter_results']} parameter results ({counts['zero_event_results']} zero-event); "
                          f"event admissions {counts['selected_signals']} selected / {counts['suppressed_signals']} suppressed; "
                          f"fills {counts['filled_attempts']} / no-fills {counts['no_fill_attempts']}; "
                          f"outcomes {counts['completed_outcomes']} completed / {counts['unavailable_outcomes']} unavailable")
                    saved_cohorts = dict.fromkeys(cohort_counts, (0, 0)) | saved_metadata.get(
                        "outcomes_by_cohort", cohort_counts)
                    console_print("Outcomes by cohort (completed/unavailable): " + ", ".join(
                        f"{cohort} {completed}/{unavailable}" for cohort, (completed, unavailable) in
                        saved_cohorts.items()))
                    console_print(f"Artifact: {path / ARTIFACT_FILENAME}; canonical transactions: DuckDB transactions table")
                for failure in failures:
                    console_print(json.dumps(failure, sort_keys=True), file=sys.stderr)
                if failures:
                    exit_code = 1
            except Exception as exc:
                console_print(f"Publication failed: {type(exc).__name__}: {exc}", file=sys.stderr)
                exit_code = 1
            finally:
                resolved_fragments = fragment_root.resolve()
                if (resolved_fragments.parent == output_dir.resolve() and
                        resolved_fragments.name.startswith(".fragments-")):
                    shutil.rmtree(resolved_fragments)
    finally:
        if cache_root.parent == args.output_dir.resolve() and cache_root.name.startswith(".candles-"):
            shutil.rmtree(cache_root)
    if len(configs) > 1 and exit_code == 0:
        root = args.output_dir.resolve()
        root.mkdir(parents=True, exist_ok=True)
        token = uuid.uuid4().hex
        artifacts = [{"config_id": config.config_id,
                      "bundle": path.relative_to(root).as_posix(),
                      "artifact": (path / ARTIFACT_FILENAME).relative_to(root).as_posix()}
                     for config, path in published]
        try:
            _replace_current(root, {"schema_version": SCHEMA_VERSION,
                "publication_id": token, "generated_at_utc": datetime.now(timezone.utc).isoformat(),
                "completion_status": "complete", "artifacts": artifacts})
            console_print(f"Published {len(artifacts)} configurations: {root / 'current.json'}")
            progress(f"Committed {len(artifacts)} configurations")
        except Exception as exc:
            console_print(f"Publication failed: {type(exc).__name__}: {exc}", file=sys.stderr)
            exit_code = 1
    return exit_code


if __name__ == "__main__":
    raise SystemExit(main())
