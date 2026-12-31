# Portfolio accounting and valuation

Current financial and market-price contract for Hades, consolidated from C1 and C2. The fixed policy is `sim-policy.v1`; financial arithmetic is `c1.decimal.v1` and mark semantics are `c2.daily-close.v1`. Contract IDs and worked scenario IDs are retained for traceability. The simulator places no exchange orders. These rules describe the supported behavior; they are not evidence of a new test run.

Sources: [accounting implementation](../dashboard/engine/portfolio_accounting.py), [policy and source models](../dashboard/engine/portfolio_models.py), [ledger](../dashboard/engine/portfolio.py), [scheduler and valuation](../dashboard/engine/simulation.py), [read models](../dashboard/engine/simulation_reads.py), and [completed trade history](../dashboard/engine/trade_history.py). See [Portfolio runtime](PORTFOLIO_RUNTIME.md) for durable work, source binding, controls and interface details; [verification](PORTFOLIO_VERIFICATION.md) for observed acceptance evidence.

## C1 — Decimal accounting

### C1.2. Confirmed constraints and selected defaults

**User-confirmed policy:** 100 USDT of buy notional per asset per distinct selected signal; installments split that total, with final allocation remainder. Independent overlapping lots and unlimited capital. Fees are separate expenses/funding at `0.001 × abs(executed quantity × price)` on each executed buy/sell; zero slippage and all other costs zero. Perpetuals use simple price exposure. At the original scheduled exit, sell all acquired quantity even with missing entries; unfilled allocation is unspent with no fee and cannot fill after exit. Preserve processed results, legacy sizing, source identity, demo/actual-data isolation and Simulation labeling. No discretionary partial-sell feature is added.

The following are the selected technical accounting defaults. They define finite decimal representation explicitly.

| Decision | Exact selection and reason |
| --- | --- |
| C1-D01 — arithmetic context | Use an explicit local Decimal context, baseline **256 significant digits**, `ROUND_HALF_EVEN`, `Emin=-999`, `Emax=999`, `clamp=0`. Trap `InvalidOperation`, `DivisionByZero`, `Overflow`, `Underflow`, `FloatOperation`; `Rounded`/`Inexact` are expected only at the stated rounding/division boundaries. Never depend on the process/thread default context. The large bounded working context accommodates the price/quantity range below and exact single-fill products/residuals. |
| C1-D02 — money and quantities | Posted USDT amounts use quantum **`0.000000000000000001` (1e-18 USDT)**. Round monetary postings half-even. Each buy quantity is `allocation / price`, rounded **once directly in a 50-significant-digit division context**, half-even; no fixed base-asset quantum. Preserve exact finite sums of those saved quantities. Derived effective-entry output uses a direct 50-significant-digit division, never as an input for cost accounting. |
| C1-D03 — allocation | Basis **`per_asset_per_signal_split_installments`**. In scheduled leg order, first N−1 equal allocations are `floor_to_1e-18(100 / N)`; final allocation is `100 − sum(previous allocations)`. This deliberate `ROUND_DOWN` split is the sole allocation exception to half-even. Each allocation must be positive; N is a positive non-boolean integer no greater than `10**20` at the arithmetic boundary (the plan model caps scheduled buys at 10,000). Do not redistribute a missing leg's amount to other legs. |
| C1-D04 — numeric domain | Each source execution/mark price is finite, positive, **inclusive `1e-100 ≤ price ≤ 1e100`**, with at most **50 significant decimal digits** after ignoring coefficient trailing zeros. Reject values outside this domain rather than rounding them into it. Input numeric text is at most 256 characters before expansion. This comfortably contains ordinary source values and makes extreme tiny-price behavior deliberate. It is a technical numeric boundary, not a capital constraint. |
| C1-D05 — storage/API | Persist authoritative money, quantities, consumed prices and signed rounding residuals as decimal TEXT; serialize decimals as JSON strings, not JSON binary numbers. Canonical text uses fixed-point, no exponent, no leading `+`, no redundant leading/trailing fractional zeros; zero is `"0"`, never `"-0"`. Do not use context-sensitive normalization that rounds digits. Counts/sequence numbers remain integers; unavailable values are null with a reason. C6 defines response layout; CSV retains existing formula escaping (including signed cells), while JSON preserves canonical decimal strings losslessly. |
| C1-D06 — display | Money: 2 decimal places, half-even, with USDT label. A nonzero value whose magnitude is <0.01 displays `"<0.01"` or `"-<0.01"` rather than an apparent exact zero. Prices: 12 significant digits; quantities: 8 significant digits, half-even, using scientific notation where needed to keep small positives visible. Details/exports expose full authoritative text, including residuals. Display values never feed calculations or comparisons. |
| C1-D07 — comparisons | Posted money identities, saved quantity conservation, duplicate identity/payload checks and storage round trips require **exact equality**. Rounding residual bounds are stated in C1.4. Only comparison with existing floating-point **gross return percentages** permits `max(1e-7 percentage points, abs(reference_percent) × 1e-12)`; this tolerance never validates an invalid price, deduplicates distinct parameters, or converts null to zero. Consumed price text must match its normalization exactly. |

For aggregation, widen precision beyond 256 when necessary so additions/subtractions are exact: use at least `largest operand adjusted exponent − smallest operand exponent + 1 + digits(number of operands) + 2` significant digits, as well as the baseline. Ignore zero operands for exponent sizing. Use the same widening rule for residual differences and aggregate P&L. Never round a quantity sum back to 50 digits; 50 is the **per-fill division**, not an aggregate limit. The exponent range remains ample for the stated individual values; an actual representational failure is explicit and atomic, never a fabricated zero or insufficient-cash outcome. There is no finite portfolio cash/capital ceiling.

#### Input conversion and validation

1. Accept trusted numeric source scalars (Decimal, integer, finite Python float, or explicitly unboxed equivalent numerical scalars) and numeric strings. Reject booleans, including NumPy boolean scalars, before integer/numeric coercion. Reject arbitrary objects/containers rather than calling their `str` method as numeric authority.
2. For strings, trim outer whitespace and accept ASCII decimal notation with optional sign, decimal point and decimal exponent. No underscores, commas, currency symbols, Unicode digits, empty strings, `NaN`, `sNaN` or infinity. Validate length before parsing, finiteness/sign/range before fixed-point expansion. `None` is missing, not zero. At most 50 significant digits applies to consumed source **prices**, not calculated totals/residuals.
3. For float source values, save the shortest round-trip `repr` text (after finite/type validation) and use `Decimal(that_text)`, **never `Decimal(float)`**. For Decimal/integer/string sources, preserve the available original text/type and exact decimal value. Preserve original JSON lexical text only if actually available; a parsed float does not reconstruct it. Zero-padding or 50-digit quantity arithmetic does not claim 50 digits of source accuracy.
4. Store `source_value_text`, `source_numeric_kind` and normalized `execution_price` (or mark input) alongside source root/venue/market/symbol/timeframe and reference. A producer-derived Dip threshold is the consumed source price, not a fresh Decimal recomputation of day open × threshold. Full parameter identity/hash conventions remain those of the producer.
5. Allocations, execution prices and acquired/sold quantities must be strictly positive. Reject zero, negative, boolean, nonfinite or malformed values in those roles. Negative realized/unrealized P&L and signed residuals, zero valid P&L and zero rounded fees/proceeds are legitimate **derived** results, not valid substitutes for a missing price. Fee rate is fixed `0.001`; externally supplied fee/funding/P&L values cannot override calculations.

Selected accounting error reasons: `missing_price`, `invalid_numeric`, `numeric_out_of_range`, `allocation_invalid`, `numeric_invariant_failed`, `arithmetic_error`, `duplicate_payload_conflict`. C6 owns transport/status presentation, C3 owns retry selection. Invalid/unavailable work creates no fill/fee/funding and advances no fill-completion checkpoint; already committed fills remain visible. No historical repair or restatement is introduced.

### C1.3. Inputs, outputs, identities and units

These are field meanings and persistence obligations. Physical columns and public response shapes are defined by the linked implementation. Monetary fields below are posted at 1e-18 unless called raw/residual. Prices are USDT per base-asset unit; quantities are base-asset units.

| Field/group | Meaning, authority and nullability |
| --- | --- |
| Identity envelope | Mode, Simulation label, portfolio, app, methodology, full producer parameter identity, basket/source occurrence, independent asset lot, planned leg and side/sequence, instrument symbol/venue/market/quote currency. C3/C6 own precise identifier encoding. A changing publication/job ID is provenance, not sole transaction identity. |
| Accounting/policy envelope | `accounting_version = c1.decimal.v1`, allocation basis above, immutable policy/plan version, currency USDT, fee rate `0.001`, zero slippage/other costs. C5 defines immutable `policy_version = sim-policy.v1`; database migration numbering is outside C1. Legacy manual version/basis remains unchanged. |
| `planned_buy_allocation_usdt`, `leg_allocation_usdt` | 100 per lot, immutable split across N legs. Planned allocation records intent; it does not create spent capital, funding or a fee. Basket planned allocation sums independent asset lots. |
| `filled_buy_notional_usdt` (B), `unspent_allocation_usdt` | B is sum of allocations of executed buys; unspent = 100 − B, retained even after a partial-entry plan exits. A filled buy's authoritative posted notional equals its saved leg allocation; do not change it to a rounded product or silently underspend. |
| `fill_quantity`, `acquired_quantity` (Q), `closed_quantity` (C), `remaining_quantity` | Per-buy saved 50-significant-digit quotient; Q is their exact sum. Remaining = Q − C exactly. Supported scheduled sale uses the **entire remaining quantity**, not a re-derived or rounded-down sell quantity. All quantity state is scoped to one instrument/lot. |
| `effective_entry_price` (E) | Direct 50-digit B / Q, informational/derived; null when Q=0. Its rounded representation does not replace B or original per-leg evidence. Harmonic for equal allocations; allocation-weighted harmonic when final remainders differ. |
| `remaining_buy_cost_usdt`, `realized_buy_cost_usdt` | Original executed buy cost assigned to remaining/closed quantity. Their sum equals B exactly. A fully open lot retains B; the supported full exit assigns all remaining cost to realized, leaving exactly zero. Unfilled planned allocation is never cost basis. |
| `sell_proceeds_usdt` (S), `marked_value_usdt` (V) | Gross executed sell volume or value of remaining quantity at a valid C2 mark. S is 0 before any sale as an actual-volume total; V is null if open exposure cannot be priced. Neither includes fee deduction. Empty exposure value can be 0 without pretending an open unpriced lot is valued. |
| `entry_fees_usdt` (Fb), `exit_fees_usdt` (Fs), allocated entry-fee portions | Exact sums of posted transaction fees. Paid entry-fee amounts assigned to realized/remaining quantity conserve Fb. Before an exit, **no future sell fee accrues**. Missing/unfilled legs incur no fee. |
| `buy_notional_funding_usdt`, `fee_funding_usdt`, `total_funding_usdt` | Cumulative **executed** buy funding B; fee funding Fb+Fs; total B+Fb+Fs. Sale fees receive separate fee funding too. No starting balance, available cash, equity, cash rejection, reinvestment constraint or sale-proceeds subtraction from cumulative funding. C6 owns visible metric names. |
| Gross/net realized/unrealized P&L | Cash-flow definitions below; signed USDT. Open unrealized values are null if required mark is unavailable. A missing exit price gives no realized sale result. Fees/cost/funding that are already known remain known. |
| Raw/residual evidence | For each fill, raw quantity×price volume, signed raw-minus-posted volume residual, raw fee and signed raw-minus-posted fee residual; allocation split remainder is separately part of the final planned leg. These are reconciliation evidence, not extra fees, cash flows or correction records. |
| Temporal/provenance envelope | Scheduled reference UTC date, or UTC bar-open timestamp plus source timeframe/precision; actual processed timestamp is aware UTC, preserving available precision up to microseconds. Date-only evidence does not acquire a fabricated execution instant. Display timezone Asia/Kuala_Lumpur (UTC+08:00) does not change strategy dates. C2/C3 select marks/work-day timing. |

Example closed accounting fragment (decimal values are strings; identity/time fields omitted here, not optional in a persisted fill):

```json
{
  "accounting_version": "c1.decimal.v1",
  "allocation_basis": "per_asset_per_signal_split_installments",
  "currency": "USDT",
  "planned_buy_allocation_usdt": "100",
  "filled_buy_notional_usdt": "100",
  "acquired_quantity": "7.5",
  "remaining_quantity": "0",
  "sell_proceeds_usdt": "120",
  "entry_fees_usdt": "0.1",
  "exit_fees_usdt": "0.12",
  "gross_realized_pnl_usdt": "20",
  "net_realized_pnl_usdt": "19.78",
  "buy_notional_funding_usdt": "100",
  "fee_funding_usdt": "0.22",
  "total_funding_usdt": "100.22"
}
```

### C1.4. Posting, reconciliation and persistence rules

Let `M(x)` mean half-even rounding to 1e-18 USDT; products use working precision, and sums/subtractions use exact widened precision as needed.

**Buy:** for allocation a and consumed valid price p, save `q = divide50(a, p)`. Compute raw volume `v = q × p` and require **`M(v) = a`**. The allocated notional a and saved q are authoritative; do not recompute q on read/retry or replace a with the unrounded product. Save `r_buy = v − a`. The direct quotient rounding bound is `abs(r_buy) ≤ p × 0.5 × 10^(adjusted(q) − 49)` (conservative at a power-of-ten rounding boundary); posted equality must also hold. A failed bound/equality rejects the posting as a numeric invariant failure. The selected range/precision makes this discrepancy far smaller than the monetary quantum.

**Sell:** sell the exact remaining saved quantity c at consumed price x. Raw volume `s_raw = c × x`; post `S = M(s_raw)` and save `r_sell = s_raw − S`. There is no new quantity division or residual dust position. Marked value similarly is `V = M(remaining_quantity × mark_price)` with raw-minus-posted valuation residual if applicable; C2 owns whether that mark is usable.

**Fees:** on **each** executed transaction, `fee_raw = abs(saved_quantity × execution_price) × 0.001`; post `fee = M(fee_raw)` and save `r_fee = fee_raw − fee`. This applies the confirmed executed-volume formula with explicit currency rounding. Do not round the rate, aggregate raw fees before rounding, or force a final installment's fee to make total fees equal 0.10. Per monetary posting, `abs(raw − posted) ≤ 0.5e-18 USDT`; N fee postings can have up to N times that aggregate rounding difference. Rounding residuals are not funded, charged or added as invented fills/fees.

**P&L authority:** retain the economic relationships `quantity = allocation / entry_price`, `gross_realized = closed_quantity × (exit_price − effective_entry)` and `gross_unrealized = remaining_quantity × (mark_price − effective_entry)`. With finite saved quantities and rounded volume postings, use **posted cash flows and cost** as authoritative ledger results:

```text
gross_realized_pnl   = posted_sell_proceeds − realized_buy_cost
net_realized_pnl     = gross_realized_pnl − realized_entry_fees − executed_exit_fees
gross_unrealized_pnl = posted_marked_value − remaining_buy_cost
net_unrealized_pnl   = gross_unrealized_pnl − remaining_paid_entry_fees
```

Do not multiply by rounded E to reconstruct cost. For a full exit, the exact reconciliation with per-fill price differences is:

```text
S − B = sum(q_i × (x − p_i)) − r_sell + sum(r_buy_i)
```

For a fully open marked lot, replace x/S/r_sell with mark/V/valuation residual. This makes any last-digit difference from the ideal price formula explicit, preserves exactly allocated buy notional, and adds no trading cost. Portfolio arithmetic is gross realized plus eligible gross unrealized P&L minus **all executed fees once**; summing the corresponding net components is equivalent only when their allocated fees do not overlap. C2 owns partial coverage and C6 the display contract. Do not sum trade percentages/log returns into portfolio P&L. Return denominators must be explicit. The derived completed-trade history uses gross realized P&L / executed buy notional and net realized P&L / (executed buy notional + entry fees), both expressed as percentages; absent/zero denominator is null. See [completed simulation trade history](DASHBOARD.md#completed-simulation-trade-history).

For compatibility with the original specification, the conservation rule for any future partial-closure design is: a nonfinal closed fraction c/Q receives money-rounded proportional cost and entry fees, the remainder stays with open quantity, and the last closure consumes the exact saved remainders. **The supported simulator performs one full acquired-quantity exit; no partial-sale actions, routes or scheduling exist.** The ordinary exit therefore moves all remaining cost/entry fees at once, without proportional rounding or a remaining dust fee.

**Executed funding:** one accepted buy posts a + entry fee; a sale adds its exit fee to fee funding, records gross sale proceeds, and does not reuse or net them against cumulative funding. Funding is not P&L and is not subtracted from P&L again. A missing price, an unfilled planned allocation or a repeated transaction adds no funding.

**Idempotency/atomicity obligation:** stable lot/leg/transaction identity links fill, fee and associated funding. A duplicate accepted identity with identical immutable payload returns the existing recorded outcome without recalculation/extra fee/funding. A conflicting duplicate payload is reported; keep the original outcome, do not restate it using changed candles. C3 owns exact work/key construction and retries. Newly accepted fills, executed fees/funding, cost/quantity state, projection changes and relevant progress must commit consistently under the Store boundary. Failure leaves no partial posting or advanced fill checkpoint; independent prior committed fills survive.

C5 snapshots accounting version/basis/policy and preserves saved plans. SQLite-only backup retains the authoritative decimals, residuals, identities and fee/funding linkage. Rebuild projections from saved postings rather than re-dividing original prices or auditing old market data.

### C1.5. Worked observable examples

Dates are UTC strategy references, not exact execution instants. Processing times display in Asia/Kuala_Lumpur (UTC+08:00). These worked examples are regression expectations; see the [verification record](PORTFOLIO_VERIFICATION.md) for actual test evidence.

#### C1-EX01 — Three installments, final allocation and repeating division

100 USDT split across three planned legs, in schedule order:

```text
33.333333333333333333
33.333333333333333333
33.333333333333333334
---------------------
100.000000000000000000
```

At price 3 for all legs, the last saved quantity is `11.111111111111111111333333333333333333333333333333`; its raw buy-volume residual is `-1e-48 USDT`. Posted buy volumes still total exactly 100. Each posted buy fee is `0.033333333333333333`; their authoritative total is **0.099999999999999999 USDT**, displaying 0.10. Total executed funding is **100.099999999999999999**. The fee quantization difference is recorded, not charged as another fee. Allocation remainder and fee residual are distinct.

#### C1-EX02 — Four independent assets

Four one-leg lots at prices 10, 20, 25 and 50 each buy 100 USDT, acquiring 10, 5, 4 and 2 units respectively. Planned/filled buy notional = **400**, entry fees = **0.40**, executed funding = **400.40 USDT**. Each lot has its own parameter/occurrence/instrument identity, regardless of overlapping dates. A second distinct signal for one asset adds another independent 100-USDT plan. A merely planned, unfilled lot contributes allocation but no executed funding.

#### C1-EX03 — Two-price harmonic entry and full exit

Two buys of 50 USDT at 10 and 20 acquire 5 + 2.5 = **7.5 units**. Effective entry is `13.333333333333333333333333333333333333333333333333`, not 15. Full scheduled exit at 16 produces **120** gross sale proceeds, **20** gross realized P&L, **0.10** entry fees and **0.12** exit fee; **net realized P&L = 19.78 USDT**. All remaining quantity/cost/entry-fee attribution becomes zero. Cumulative buy funding = 100, fee funding = 0.22, total funding = **100.22**; proceeds are recorded separately.

#### C1-EX04 — Open exposure and only paid fees

Before EX03's exit, with a valid C2 mark of 14: marked value = **105**, gross unrealized = **5**, net unrealized = **4.90**, paid fees = **0.10**, executed funding = **100.10**. No hypothetical exit fee of 0.105 is charged/accrued. If the mark is missing, marked value and unrealized P&L are null/unavailable; the 100 buy cost, 0.10 paid fees and quantities remain visible. A missing exit at its due date does not create realized sale proceeds, an exit fee or a closed result.

#### C1-EX05 — Two of three legs filled, original exit retained

For a captured candidate activated on 2026-11-24, delay 1, slices at UTC opens on 25/26/27, horizon 7: the saved exit is the **2026-12-04 close**. Use EX01's allocations. First two slices fill at 10 and 20; the third price is unavailable. At the saved exit, price 16 exists:

| Observable amount | Authoritative result |
| --- | --- |
| Filled buy notional | `66.666666666666666666` USDT |
| Acquired/sold quantity | `4.99999999999999999995` units |
| Unspent third allocation | `33.333333333333333334` USDT |
| Sale proceeds | `79.999999999999999999` USDT |
| Gross realized P&L | `13.333333333333333333` USDT |
| Paid buy fees / sell fee | `0.066666666666666666` / `0.08` USDT |
| Net realized P&L | **`13.186666666666666667` USDT** |
| Total executed funding | `66.813333333333333332` USDT |

All acquired quantity is sold, remaining cost/quantity is exactly zero, and the plan does not wait for the missing installment. No fee/funding is charged for the unspent amount. No later candle insertion fills that leg or reopens the exit. Processing the reference close at `2026-12-05T00:05:00Z` displays `2026-12-05 08:05:00 UTC+08:00`; it does not change the reference exit date or invent an exact execution time within that daily candle.

#### C1-EX06 — Repeat processing and conflicting payload

After EX03, repeat the same buy/sell transaction identities during polls, identical republication, job retry and restart. Expected totals remain B=100, fees=0.22, funding=100.22, net realized=19.78; **incremental** fills/fees/funding are all zero. A repeated sell identity proposing price 17 is a `duplicate_payload_conflict`; the recorded price-16 result remains.

#### C1-EX07 — Deliberate tiny-price boundary

At accepted minimum price **`1e-100`**, a single 100-USDT buy saves **`1e102` base units**, 0.10 fee and 100.10 funding. No binary float quantity/overflow is used. At exit `1e-100`, proceeds=100, gross=0 and net=-0.20. The maximum accepted exit price `1e100` produces finite raw/posted proceeds `1e202`; the 256-digit working context accommodates that amount at monetary scale. `1e-101`, `1e101`, zero and negative prices are rejected with no fill/fee/funding. Canonical API text expands exponents; compact notation here is explanatory. This range does not imply exchange tick-size precision or real market plausibility.

#### C1-EX08 — Monetary ties, tiny derived values and source precision

Half-even monetary postings: raw `5e-19` → `0`; raw `15e-19` → `2e-18`. If a valid buy at `1e100` acquires `1e-98` units and a valid exit at `1e-100` occurs, raw proceeds `1e-198` post as 0 with residual `1e-198`; the fee also rounds to 0. This is a known priced calculation below the selected monetary quantum, **not missing-data success or zero P&L** (buy cost remains 100). Preserve the raw value/residual in details so subquantum proceeds are distinguishable from an absent price.

A Python source float `0.1` is consumed as text `"0.1"`, normalized Decimal `0.1`; do not store the long binary expansion from `Decimal(0.1)`. A parsed float does not establish the original exchange/JSON precision.

#### C1-EX09 — Invalid/unavailable and atomic failure

Price inputs `None`, `""`, `"1,000"`, `"1_000"`, `"true"`, `true`, `false`, NumPy booleans, `"NaN"`, `"Infinity"`, 0, -1, excess significant digits or overlong text produce missing/invalid/out-of-range outcomes as applicable, never a fill or zero-P&L substitute. A ledger write failure after calculation commits no new fill/fee/funding/progress; prior valid lots remain readable. A normal retry may commit once.

#### C1-EX10 — No acquired quantity

If none of a plan's entry legs filled, executed buy cost, fees and funding are all genuinely zero, unspent allocation is 100, effective entry and return are null. At exit there is no positive quantity to sell and no sell fee/fill is invented. C3/C6 own the exact terminal plan-state label; this cannot be displayed as a successfully closed priced trade with a fabricated 0% return.

## C2 — Valuation and freshness

### C2.2. Confirmed constraints versus selected defaults

**User-confirmed:** latest completed candle closes for open P&L; preserve venue/market/instrument identity, reference precision, existing current freshness warnings and coverage validation. No intraday feed is required. A stale last-known mark is labeled stale; an unpriced lot cannot look fully valued. Keep processed fills/results recorded while current marks can change. Use C1's simple price exposure, known executed fees and unlimited funding without invented equity/cash or future exit fees. No historical availability reconstruction, repeated verification of processed source data, restatement, late-entry repair or forced delisting closure.

**Selected technical defaults:**

| ID | Exact choice and reason |
| --- | --- |
| C2-D01 — mark granularity | All five apps use **completed UTC daily close marks**. Dip's daily close is derived solely from its complete 5m source day; the others use stored 1d closes. This follows the existing completed-day checker and avoids adding an intraday mark cadence or inconsistent intraday/day comparisons. |
| C2-D02 — identity/precedence | Use the saved source binding and the table below. No Spot/perpetual, venue, root, instrument, threshold/open price, timeframe or chart-coarsening fallback. A default root's producer context is Binance; store the declared venue rather than inferring it from symbol text. Custom paths retain their explicitly configured source identity; a pathname alone is not proof of venue. |
| C2-D03 — assessment | Capture one aware `assessment_at` for an assessment and compute `expected_completed_candle_date` with the existing helper. Candidate mark dates must be ≤ the expected date of the assessment (last completed acquisition for managed mode; actual UTC clock for external mode). Current freshness is reassessed against actual current UTC time on reads/rollover; a persisted mark never retains yesterday's `current` label by cache alone. Cadence belongs to C3. |
| C2-D04 — temporal eligibility | A whole lot is priced only if one usable daily close covers **all remaining acquired quantity**: `mark_reference_date >= latest_remaining_entry_reference_date`. Reference phase matters: yesterday's closing boundary does not price a buy at today's open, even if their mathematical boundary timestamps coincide. No within-lot partial mark allocation is introduced. |
| C2-D05 — last-known values | Use the latest valid, complete, temporally eligible close at/before the expected day. Older marks have no arbitrary expiry; label their actual age and keep source warnings. On a price-read/calculation failure, a saved validated same-source eligible mark can remain usable with an explicit evaluation-error warning. Successful assessments of invalid/absent data follow the distinct fallback rule below. Never reuse a saved valuation's totals against a changed quantity/cost basis. |
| C2-D06 — aggregation | Coverage is counted by independent **open asset lot** (remaining quantity >0), not basket, symbol or installment. Include usable stale marks in a complete last-known total, explicitly labeled stale. If any open lot is unpriced, full marked/gross/net totals are null; expose only named priced-subset/partial amounts with counts and missing cost/fees. |
| C2-D07 — persistence | Save current valuation inputs/results, source/mark references, quantity/cost basis revision, calculation/assessment times, coverage and failures/last success separately. Recompute projections from saved fills and current permitted marks. Do not add a candle-version archive, market-data integrity replay or an append-only history of every poll. |

#### Source and mark table

`data root` means the application's configured root when the lot's source binding is saved. `lib_candle` resolves its actual database file; do not infer a new path layout or fall back to a research artifact.

| App | Saved market / venue context | Default data root and source timeframe | Authoritative mark / precedence |
| --- | --- | --- | --- |
| SpikeScope | Perpetual, default Binance context; exact symbol/USDT quote | `Strategies/data`, `1d` | That source's latest eligible completed daily `close`. A target-hit threshold or saved entry price is not a replacement mark. |
| Low Volatility | Binance USD-M Futures/perpetual (legacy Spot lots retain their saved Spot source); exact symbol/USDT quote | `Strategies/data`, `1d` (legacy `Strategies/data/spot`) | The bound market/root's latest eligible completed daily close; never substitute Spot for Futures or vice versa. |
| Dip | Perpetual, default Binance context; exact symbol/USDT quote | `Strategies/data`, **`5m`** | A complete UTC day's derived `day_close`: last close from the 23:55 5m bar after all 288 aligned valid bars exist. `source_timeframe = 5m`, `mark_timeframe = 1d`, `mark_derivation = complete_5m_day_close`. This wins over any stored 1d close. If it is unavailable, **do not switch** to that 1d store or use a latest intraday 5m close. |
| Crash TWAP | Candidate asset perpetual, default Binance context; preserve benchmark/candidate distinction | `Strategies/data`, `1d` | Candidate asset's latest eligible completed daily close. No benchmark substitute, harmonic entry value or synthetic fill-missing price. Existing candidate/benchmark source-health warnings remain independently visible. |

Source equality includes declared venue, market type, instrument/quote currency, canonical configured root/source ID, source timeframe and derivation. Canonical root equality can reuse read work but cannot merge independent lot accounting or override a different market binding. Unknown/conflicting saved identity produces `source_identity_mismatch`/`source_identity_missing`, not a guessed quote. No browser source-path editor or relocation workflow exists. Previously recorded restore aliases may remain readable for compatibility; no new aliases or restore tooling are provided. Low Volatility's approved Futures cutover does not rebind existing Spot lots. Normal operation does not remap old lots merely because an app setting points elsewhere.

#### Completion, reference time and eligibility

- For strategy day D, a daily mark becomes complete when UTC reaches D+1 00:00. Use D's stored daily close, with its available source `close_time` precision. The mark is a **daily reference close**, not a fabricated exact exchange execution tick.
- A daily reference carries `mark_reference_date`, source bar-open/close timestamps where supplied, and computed `period_start_utc` / `period_end_exclusive_utc`. Period boundaries describe coverage. They do not upgrade date-only trade evidence to an execution instant. DuckDB source timestamps have seconds precision; processing timestamps retain their actual aware UTC precision.
- Dip's day D requires the exact raw 288-bar UTC grid, no duplicate/off-grid/missing opens, and the producer's valid positive finite consistent OHLC. Last bar open is D 23:55; its close belongs to that completed day. A partial current-day grid cannot be a daily mark, even if a later partial bar has a close.
- For other apps, use the required day's correct symbol and daily bar conventions, finite positive C1-valid close and the applicable source validation (including Crash OHLCV and Low Volatility close-time checks). Do not rerun a strategy, demand all historical warm-up candles, or audit previously processed candles to obtain a mark.
- Resolve the latest valid completed candidate, with source invalid/missing-day diagnostics retained. An invalid latest price can leave an older valid close usable **as stale**; it cannot turn the invalid current input into a current price. A missing file/schema failure/lock is not a successful zero-price/no-signal result. Use existing read transactions/locking and close owned connections; C3 owns retry/backoff.
- A successful read's newly valid close takes precedence over a saved mark, including a same-day changed close. If that read explicitly finds an invalid/absent day, do not revive a saved price for that contradicted day as a healthy current mark; use a valid earlier eligible day or leave the lot unpriced, retaining the prior valuation separately. This is current mark selection, not auditing or restating processed trades. If the read itself fails, no trustworthy contrary price was obtained, so the saved-mark/error rule applies.
- Reject source dates after the cutoff even if such rows appear in a local file. Preserve the existing database-wide freshness warning if its MAX date is unexpected (including future/current unfinished rows); independently disclose the valid per-lot cutoff-bounded mark. Do not weaken that UI checker by changing its expected day.
- Temporal eligibility uses the newest executed buy reference among the quantity still held, not the lot creation/processing clock. A close on entry day D can value an entry at D open, a retrospective Dip touch within D, or the D close. A D−1 close cannot value any D buy. If no single eligible close covers the lot, all its current value/unrealized P&L is null. Planned/unfilled later legs do not raise this boundary.

All examples assume lots have already met the simulator's eligibility rules; C3 owns the first eligible day and persisted post-start boundary. A current mark is neither an entry admission rule nor an exit instruction. Missing scheduled exits remain open; a later current mark must not be substituted for the original exit reference price.

### C2.3. States, coverage and known values under warnings

Keep three independent axes rather than conflating portfolio value with indicator freshness:

| Axis | Exact values and meaning |
| --- | --- |
| Current source health | Retain existing provider `state` values `current`, `stale`, `partial`, `unavailable`, warning labels/details and coverage counts. `partial` describes input coverage, such as Dip's incomplete grid or one fresh and one stale required symbol. Existing indicator metadata may separately say `fresh`, `stale_candle`, `inactive_version`. |
| Per-lot `price_state` | `current`: usable mark date equals expected date; `stale`: usable older date; `missing`: no usable source/temporal/numeric mark; `not_required`: no remaining acquired quantity. `price_available` is true only for current/stale. This classifies reference age/eligibility, not whether the last read succeeded. |
| Per-lot `evaluation_state` | `ok`: latest applicable price read/calculation succeeded; `error`: read/validation machinery, schema/runtime, locking, arithmetic or calculation failed; `not_run`: no assessment yet. Preserve failure reason and last success. Invalid/partial/absent **price rows in a successfully read store** are a successful assessment of unavailability, with their reason. A missing/unreadable database file is a read failure (`missing_source`/`source_read_error`) rather than a successful row assessment. |

A read error may coexist with a valid saved `current`-dated or stale price. Show **“Price check failed — last-known valuation”**, its reference date and failure, and never claim a healthy current valuation. If no saved eligible mark exists, price is missing and amounts are null. Expected-day input missing/partial but an older usable close exists means stale valuation plus source coverage warning, not a missing numeric value.

Warnings identify the affected saved source/instrument and expected day. Missing/stale/partial data directs the user to the owned updater or externally managed candle workflow and a later recheck. Updater execution status is independent of actual candle availability/freshness. Read/schema/lock failures retain their specific cause for C3 retry/health. Polling does not download, repair history or fill a pending trade.

Required valuation symbols include all saved lots with acquired remaining quantity **even if their parameters are no longer published**. Current signal-health providers can still report “No active publication”; that does not prohibit reading a saved lot's same-source price. Crash benchmark/other candidate input failures can block new signal evaluation without unpricing a separately valid held candidate. Do not add a new all-source health gate to already recorded results or ordinary unprocessed work.

#### Portfolio coverage and presentation precedence

Let N = open exposure lot count, K = count with usable marks. Partition exactly:

```text
N = current_valued_lot_count + stale_valued_lot_count + unpriced_lot_count
K = current_valued_lot_count + stale_valued_lot_count
```

`evaluation_error_lot_count` is an **additional overlapping** count, not part of that partition; errors may retain current/stale saved prices. `valuation_complete = (K == N)`; this means all acquired open exposure is priced, not that it is fresh. `price_coverage_ratio = K/N` as a C1 decimal string when N>0, otherwise null; use direct 50-significant-digit half-even division for its representation, with integer counts authoritative. The ratio is not a monetary or aggregation input. `all_marks_current` is true only if N>0, K=N, all price states are current and there are no valuation evaluation errors; it is null when N=0. Source/indicator warnings remain separate even when this is true.

Select aggregate `valuation_state` in this order:

1. No captured lots/plans: `empty` — “No simulated lots.” No open exposure: `no_open_exposure` — “No open exposure.” Both have null coverage ratio; known zero/closed results remain genuine amounts.
2. 0<K<N: `partial` — “Only K of N open lots valued”; append stale/error counts and missing-price causes. Full totals are null.
3. K=0 and N>0: `error` if any valuation errors, otherwise `unavailable` — “No open lots can be valued.” Known realized results/fees still display.
4. K=N>0 with valuation errors: `error` — all available numbers are labeled last-known/check failed.
5. K=N>0 with any stale mark: `stale` — “All open lots valued using last-known closes; X stale.”
6. Otherwise: `current` — “All open lots valued at the latest completed daily close.”

The health panel can simultaneously show a source warning, pending exit or paused scheduler. C4/C6 own those status compositions; C2 does not redefine process/control/trade states.

#### What is safe to sum

Use C1 saved quantities, cost and paid-fee attribution, exact widened sums, 1e-18 USDT monetary rounding and residual evidence. For each usable open lot:

```text
marked_value_usdt         = C1.M(remaining_quantity × mark_price)
gross_unrealized_pnl_usdt = marked_value_usdt − remaining_buy_cost_usdt
net_unrealized_pnl_usdt   = gross_unrealized_pnl_usdt − remaining_paid_entry_fees_usdt
```

No hypothetical future exit fee. Realized gross/net results and all actually paid fees/funding are independent of current open mark availability and always remain readable. Keep price exposure/cost separate from unlimited funding; do not invent starting cash/equity or aggregate trade-return percentages.

| Aggregate semantic field | Availability / arithmetic |
| --- | --- |
| `gross_realized_pnl_usdt`, `net_realized_pnl_usdt`, `executed_fees_usdt`, cumulative funding | Known committed C1 values across all lots, even when K=0. Missing current marks never erase them. |
| `priced_marked_value_usdt`, `gross_unrealized_pnl_priced_usdt`, `net_unrealized_pnl_priced_usdt` | Sums over usable open lots only. If N>0 and K=0, null (do not display a zero-valued portfolio); if N=0, genuine zero open-exposure aggregates. When K>0 include stale/saved eligible marks with warnings. Net subtotal deducts only these priced lots' remaining paid entry fees. |
| `unpriced_remaining_buy_cost_usdt`, `unpriced_remaining_entry_fees_usdt` | Exact known cost and paid entry fees of missing-price open lots; never substitute that cost or zero for market value. Always numeric, including genuine zero when none are unpriced. |
| `marked_value_usdt`, `gross_unrealized_pnl_usdt`, `net_unrealized_pnl_usdt`, `total_gross_pnl_usdt`, `total_net_pnl_usdt` | Full-portfolio fields are null when K<N. If K=N they are known totals using these marks; retain stale/error labels. Total net = gross realized + gross unrealized − **all executed fees exactly once**. With N=0, open components are zero and total net is recorded net realized, including a closed-only portfolio. |
| `partial_net_pnl_usdt` | Present only for 0<K<N: gross realized + gross unrealized of priced lots − all executed fees, explicitly labeled **partial, missing the unpriced gross component**. Equivalently: net realized + net unrealized of priced lots − remaining entry fees of unpriced lots. This accounts for known unpriced-lot expenses without assuming its unknown market P&L is zero. Null when K=0 or K=N. |

Coverage metadata must accompany every subtotal/total response/export, including filters. C6 owns exact visible metric labels, endpoint shapes and filter scope; it must preserve these meanings rather than silently calling a priced-subset figure the portfolio total. Summing per-lot **rounded display** figures is not authoritative accounting.

### C2.4. Inputs, outputs, persistence and triggers

These are semantic field contracts; the implementation owns exact response shapes. Prices are USDT per base-asset unit, quantities are base-asset units, monetary/P&L values are USDT, and coverage ratios are unitless. Monetary/quantity/price values and ratios use C1 decimal strings; counts are integers, flags booleans, dates ISO UTC dates, instants aware ISO UTC timestamps. Null is explicit, never an omitted numeric zero.

| Input/output group | Required meaning / nullability |
| --- | --- |
| Identity/basis inputs | Portfolio/mode/Simulation identity, independent lot ID, app/methodology, saved instrument/venue/market/USDT quote and source binding, `c1.decimal.v1`, immutable policy/plan ID, saved quantity/cost/fee basis and its revision. C6 owns ID encoding. |
| Assessment inputs/output | `assessment_at`, `expected_completed_candle_date`, `valuation_calculated_at` (actual successful calculation time, null until one succeeds), `last_valuation_attempt_at` (actual success/failure attempt, not a mere GET), `basis_revision`, `mark_rule_version = c2.daily-close.v1`. Source groups can be read at different instants; record `source_checked_at` per group and never claim a globally atomic multi-database market snapshot. Read-time assessment may be newer than the saved calculation and must reassess reference-date freshness accordingly. |
| Mark output | `mark_price`, raw source numeric text/kind per C1, source reference, `source_timeframe`, `mark_timeframe`, `mark_derivation`, `mark_reference_date`, reference bar timestamps/precision, computed coverage-period boundaries. `mark_lag_days = expected_completed_candle_date − mark_reference_date` is 0 for current, positive for stale, null without a usable mark. Null mark price/reference when no usable mark. Never relabel an older date as the expected day. |
| Eligibility/diagnostics | `latest_remaining_entry_reference_date`, `price_available`, `price_state`, `evaluation_state`, reason codes and readable reason, last successful check/calculation, mark origin `local_source` or `saved_validated_mark`. Reasons include `missing_source`, `missing_price`, `partial_day`, `invalid_price`, `mark_before_entry`, `source_identity_missing`, `source_identity_mismatch`, `source_read_error`, `source_schema_error`, `valuation_error`, `not_evaluated`. C1 retains its numeric failure details. |
| Lot numeric output | `remaining_quantity`, `remaining_buy_cost_usdt`, paid remaining entry fees, nullable `marked_value_usdt`, gross/net unrealized P&L, valuation raw-minus-posted residual per C1. Known realized/fee/funding data remains separate. `not_required` has no mark price and zero open-exposure value/P&L, not a fabricated trade return. |
| Coverage output | Counts/ratio/flags/state as C2.3, list or bounded page of unpriced/stale/error lot IDs and reasons, omitted/total diagnostic counts where truncated. Diagnostic truncation must not truncate financial totals or coverage counts. Add per-source/symbol dependency summaries; do not use symbol count as lot denominator. |
| Source health output | Existing native provider state/labels/details/counts and current expected day, checked time; exact source-update time may be null. File mtime or reference close is not proof of historic availability. The independent `market_updater` read reports execution status; see C8. |

Example partial result, from C2-EX05 below (reduced semantic fragment; transport/identity wrappers are specified in C6):

```json
{
  "mark_rule_version": "c2.daily-close.v1",
  "assessment_at": "2026-11-25T01:00:00Z",
  "expected_completed_candle_date": "2026-11-24",
  "valuation_state": "partial",
  "open_exposure_lot_count": 2,
  "current_valued_lot_count": 1,
  "stale_valued_lot_count": 0,
  "unpriced_lot_count": 1,
  "evaluation_error_lot_count": 0,
  "price_coverage_ratio": "0.5",
  "valuation_complete": false,
  "all_marks_current": false,
  "priced_marked_value_usdt": "120",
  "gross_unrealized_pnl_priced_usdt": "20",
  "net_unrealized_pnl_priced_usdt": "19.9",
  "unpriced_remaining_buy_cost_usdt": "100",
  "unpriced_remaining_entry_fees_usdt": "0.1",
  "gross_realized_pnl_usdt": "20",
  "net_realized_pnl_usdt": "19.78",
  "executed_fees_usdt": "0.42",
  "marked_value_usdt": null,
  "total_net_pnl_usdt": null,
  "partial_net_pnl_usdt": "39.58"
}
```

#### Update/persistence boundary

- Triggers: committed fill/exit changes quantity/cost basis, completed-day rollover, source readiness, retry, startup/resume and completed owned acquisition. With automatic updates disabled, [C3](PORTFOLIO_RUNTIME.md#c3--scheduling-and-progress) uses 60-second source/discovery checks and 300-second mark refresh plus event/dirty triggers. With enabled automatic updates, eligible work and marks use the last finished acquisition; missing-source work wakes on the next acquisition, and marks are refreshed against that cutoff or a changed basis. UI freshness still uses actual UTC. [C4](PORTFOLIO_RUNTIME.md#c4--lifecycle-controls) permits saved-plan processing and valuation during capture pause, but not while stopped.
- Read source data through existing read-only committed-store conventions, grouping only equal source bindings. Do price reads/calculations outside SQLite write transactions. Publish valuations against the exact ledger basis read; if it changed in flight, do not attach old totals to new quantities. C3 owns the atomic/optimistic publication and retry details; C6 exposes basis/state revisions.
- Keep the last validated mark and last successful numeric valuation separate from current assessment/error metadata. Reuse an eligible saved mark under warning and recompute C1 values for the current basis; otherwise a prior valuation with an old basis remains visibly historical, excluded from current totals. A newer entry after that mark's day makes the **entire lot** unpriced until an eligible mark exists.
- Current marks/projections can update when the source changes, even for the same completed reference day. This is an ordinary new current assessment, not restatement of a processed fill/indicator/closed trade. Never repeatedly compare processed fills/source hashes with candles to prove they remained unchanged. A new valuation neither creates fees/funding nor advances strategy/fill progress.
- GETs/polling read saved state and assess current freshness without starting producers, downloading, writing marks/fills or advancing checkpoints. A read-time UTC rollover changes warnings even if the persisted valuation revision has not changed. C6 includes the actual completed UTC day and runtime namespace in its read token; GET/read-time reassessment must not cache a permanently fresh label by valuation revision alone.

### C2.5. Observable scenarios and expected outcomes

All lots are hypothetical already-captured eligible simulation lots. Currency is USDT, processing is UTC and display is Asia/Kuala_Lumpur (UTC+08:00). These examples define expected outcomes, not fresh test executions.

#### C2-EX01 — Healthy completed day

At `2026-11-25T01:00:00Z` (09:00 UTC+08), expected day is **2026-11-24**. C1-EX03's open lot has Q=7.5, cost=100, paid entry fees=0.10 and latest entry reference no later than day 24. Same-source day-24 close=14 is valid: value=105, gross unrealized=5, net unrealized=**4.90**, `price_state=current`, evaluation ok. No exit fee is invented; funding remains 100.10. Fresh source/indicator status is reported separately.

#### C2-EX02 — Unfinished current day and rollover

At `2026-11-25T23:59:59Z`, day 25 is unfinished; use eligible day-24 close, never day-25 partial bars. At `2026-11-26T00:00:00Z`, expected day becomes 25. If no completed day-25 mark exists, the saved day-24 mark becomes stale immediately on read, without a GET write. A locally present future/unfinished row is ignored for mark selection while existing source warnings remain. No strategy-start or post-start admission rule is inferred from these valuation dates.

#### C2-EX03 — Stale last-known mark

At the EX01 assessment time, latest same-source usable close is day **23**, price 14, and it covers all entry references. Values remain 105 / 5 / 4.90 with `price_state=stale`, actual reference date shown and an out-of-date warning. Do not forward-date the price. A long-dormant/delisted asset may remain open with such a mark or missing mark; no forced zero/write-off/exit follows. An open lot waiting for its scheduled exit price remains open even when this stale valuation is available.

#### C2-EX04 — One current and one stale symbol

Two independent open lots each bought 100 at 10 (Q=10, entry fee=0.10). At EX01 time, A's day-24 close=12, B's latest eligible day-23 close=8. Aggregate value=**200**, gross unrealized=0, net unrealized=**-0.20**. N=2, current=1, stale=1, unpriced=0; valuation complete but stale, all-marks-current false. The source DB's global MAX day 24 does not make B current. This is also “partial” **source** coverage, distinct from financial `valuation_state=stale` because both lots have prices.

#### C2-EX05 — One unpriced lot, priced subtotal and realized results

Open A bought 100 at 10 and has a usable current mark 12: value=120, gross=20, net=19.90. Open C bought 100 at 10 but has no eligible same-source mark; its paid entry fee is 0.10. A separate closed lot retains C1's gross realized=20, net realized=19.78, fees=0.22. Total executed fees across all three lots are **0.42**.

N=2, K=1, coverage=0.5. Full marked/unrealized/portfolio total fields are null. Known realized net remains 19.78; priced net unrealized=19.90. Labeled partial net = `20 + 20 − 0.42 = 39.58`, equivalently `19.78 + 19.90 − 0.10`. C's unknown gross component is excluded, **not assumed zero**. Show its unpriced cost=100 and fee=0.10. Merely adding the two displayed net components would omit C's paid fee; the explicit partial formula prevents that error.

#### C2-EX06 — Dip granularity and precedence

For day 24, exactly 288 aligned valid 5m bars end with the 23:55 bar's close **12**. A competing stored 1d close is **99**. Dip Q=10, cost=100, paid fee=0.10 uses derived daily mark **12**, value=120, net unrealized=19.90; mark source remains 5m-derived-1d. With 287 bars, a duplicate/off-grid raw grid, or invalid required OHLC, day 24 is not a complete Dip mark. Use a valid older **5m-derived complete day** as stale only if temporally eligible; otherwise unpriced. Never use the 1d value 99 or an unfinished day-25 5m close to hide missing coverage.

#### C2-EX07 — Same asset, Spot and perpetual

Two same-symbol lots have different source bindings. Spot lot: Q=10, cost=100, entry fee=0.10, Spot close=12. Perpetual lot: Q=5, cost=100, entry fee=0.10, perpetual close=18. Values are 120 and 90; combined gross=10, net=**9.80**. They remain two lots and two market/source identities. If the perpetual source is missing, the Spot price does not value it; full totals become null, even when canonical symbol text matches.

#### C2-EX08 — Mark predating a new entry

An open Crash lot buys its next slice at the **2026-11-25 open**. At `2026-11-25T01:00:00Z`, latest completed close is day 24. That close cannot value the newly acquired slice; the whole lot is unpriced with `mark_before_entry`. A prior valuation of its older quantity is historical and excluded from current totals. An unfilled planned day-25 slice, by contrast, adds no quantity and would not invalidate a mark for older acquired quantity. A Dip day-24 first-touch bar at 10:35 UTC can use the complete day-24 derived close once day 24 completes; no exact touch execution tick or startup-time admission gate is invented.

#### C2-EX09 — Read failure with saved evidence

A price read encounters a transient lock or incompatible store schema. With a saved same-source day-24 mark covering current quantity, retain the numeric last-known valuation, `evaluation_state=error`, actual mark date/age and failure reason. It may have `price_state=current` by date but `all_marks_current=false` and aggregate state error; no healthy “Updated” claim. Without a saved eligible mark, numeric valuation is null and state error. If the lot's basis changed, recompute from that saved eligible price or leave current valuation unavailable; do not copy prior totals to new quantity. Closed results, cost, executed fees/funding and original fills are unaffected. C3 later retries; no zero-signal or fill checkpoint is advanced by this error.

#### C2-EX10 — Current marks change, processed results do not

C1's open Q=7.5 / cost=100 / entry fee=0.10 lot changes mark from 14 to 16: value 105→120, gross 5→20, net **4.90→19.90**. No additional fee/funding/fill is created. A previously closed lot's 19.78 recorded net and processed strategy decisions stay recorded even if old candles are later different. A same-day current close correction can change the next current valuation; it does not trigger a source audit, trade replay or historical correction workflow.

#### C2-EX11 — Empty, unpriced and closed-only portfolios

An empty portfolio has no lots, known totals zero, `valuation_state=empty` and null price-coverage ratio. A portfolio with one acquired lot and no eligible mark has N=1/K=0, `unavailable` (or error with a failed calculation), null market/P&L totals and known paid fees/cost/funding — not zero P&L. A closed-only portfolio has `no_open_exposure`, null coverage ratio, zero open value/unrealized exposure and its recorded realized net (for C1-EX03, 19.78). Pending plans with no acquired quantity likewise do not fabricate a priced trade return.

#### C2-EX12 — Publication removal and independent health scopes

Remove a parameter after a lot acquires quantity. Current indicator health may show inactive/no publication; continue using the saved lot's bound source for its mark and saved plan for its eventual exit. A Crash benchmark's missing candle can keep signal evaluation unavailable while a held candidate's own valid daily close still prices it. A removed lot with missing prices remains unpriced/open; neither publication removal nor source-health failure creates a closure or transfers it to a different venue/root.
