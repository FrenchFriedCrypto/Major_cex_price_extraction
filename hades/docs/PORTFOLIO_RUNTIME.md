# Portfolio runtime, controls and interfaces

Current operating contract for the thirteen supported simulator apps. C3–C8 identifiers remain stable for regression traceability. Use [Portfolio accounting](PORTFOLIO_ACCOUNTING.md) for C1/C2 economics and mark coverage, [Dashboard handbook](DASHBOARD.md) for commands and operations, and [Portfolio verification](PORTFOLIO_VERIFICATION.md) for actual test and benchmark evidence. This is a behavior contract, not a code-generation prompt or a fresh acceptance claim.

## Current architecture and scope

The Portfolio simulator captures every eligible producer-selected occurrence from active published complete identities, creates independent asset lots and executes saved reference-price plans. It performs ongoing hypothetical performance tracking without exchange orders, intraday cash constraints, discretionary partial sales or historical repair. Preserve exact strategy-specific suppression and timing (TWAP activation and delay; retrospective Dip threshold/close and other daily-close entries). Research review, Signals, and legacy manual tracking remain separate from the financial ledger. The four legacy apps, both intraday Spike/Dip + Spike apps, both standalone Combined TWAP apps, and the five explicitly published standalone studies are supported; Fair Value and other standalone research are not implicitly simulator apps.

The user-approved 27 November revised architecture is authoritative: manual Research dataset refresh, explicit publication identity rather than dataset-change polling, newly delivered bounded typed child results rather than persisted-output registration/hashing/replay, and SQLite-only backup. Retain publication-time provenance, explicit archival of reviewed datasets, exact ID/methodology validation, current source/financial validation, optimistic revision guards and historical migration compatibility. Old held-output/file-reference/backup-status states and aliases are compatibility data only; never replay or recreate those workflows. Failed acceptance rolls back and retries with a fresh physical attempt. The 29 November updater and subsequent source cutover are accounted for below.

Implementation sources: [simulation](../dashboard/engine/simulation.py), [coordinator](../dashboard/engine/jobs.py), [worker contracts](../dashboard/engine/simulation_contracts.py), [portfolio models](../dashboard/engine/portfolio_models.py), [ledger](../dashboard/engine/portfolio.py), [Store](../dashboard/engine/db.py), [reads](../dashboard/engine/simulation_reads.py), [routes](../dashboard/engine/simulation_routes.py), [exports](../dashboard/engine/portfolio_exports.py), [market updater](../dashboard/engine/market_updater.py) and [launcher](../dashboard/launch.py). The public API implementations define exact wire fields where earlier semantic names differ. The C1–C8 example IDs are retained for historical traceability; examples are not newly executed tests.

The scheduler admits dated work from saved memberships and source bindings. In the worker, the family adapter evaluates selections and a read-only candle session supplies scheduled prices. In the owning process, the adapter checks the dated evidence and describes each lot’s entry and exit references. The scheduler passes those plans to the ledger inside the acceptance transaction. A same-day entry can post there immediately. A TWAP entry waits for the scheduled open. [Family adapters](../dashboard/engine/simulation_adapters/) · [Candle reads and prices](../dashboard/engine/simulation_market.py) · [Result validation](../dashboard/engine/simulation_validation.py)

## Intraday Spike and Dip + Spike extension

`intraday-spike` and `intraday-dip-spike-combined` use the same dated 5m
source/mark contract as Dip, with independent research artifacts, publications,
memberships and occurrence IDs. Both enter long at the modeled threshold.
Combined decisions share the symbol/parameter cooldown across dip and spike,
including the scheduled exit day, and use dip priority for same-bar ties.
Only the selected candidate creates a lot; suppressed candidates remain research
audit evidence. Complete 288-bar days, source isolation, original exits, fees,
retry and restart rules apply unchanged. Schema 15 extends basket ownership
without rewriting saved plans or financial rows. See the [study reference](STUDY_REFERENCE.md#intraday-spike-and-intraday-dip--spike)
for producer commands, artifacts and overrides.

## Combined TWAP runtime extension

The two combined applications participate in the same four-request admission
capacity and single calculation slot, with registered applications in
round-robin order. Each publication keeps a frozen standalone parameter and
per-app Futures source binding. A dated worker reconstructs both tails from
candles, retains committed decision evidence from the last resolved strategy
day, and captures only newly activated candidates of accepted baskets. The
inclusive reservation ends on the scheduled date even when an original exit
price is missing. Missing selection prerequisites remain retryable, while
saved execution and valuation work remains independent. Existing portfolios
acquire empty combined configuration/progress slots on startup without changing
their original policy or first eligible date; a new publication establishes
the new app's membership boundary.

## Standalone study runtime extension

Schema 16 adds Spike TWAP, long/directional Volatility Threshold, High Volatility
Short and Price Spike Short as independent owners. Existing portfolios gain
empty configuration/progress slots and version-2 side-aware per-app policies
without altering original plans, fills, boundaries or baseline policy bytes.
The two threshold applications use complete 5m UTC days; the others use daily
Futures candles. The published parameter group freezes each evaluated symbol
and the exact native settings; each symbol keeps independent overlap/selection
state. Spike TWAP retains one frozen benchmark/candidate universe and schedules
only newly activated candidates. Directional entries determine side at the
completed reference close. Every new lot uses the same separate-fee 100 USDT
paper allocation and original scheduled exit as the side-aware Combined TWAP
policy. Completed history schema 5 includes separate app-owned tables and preserves
the immutable SQLite plans and position side for short fills. No actual orders,
leverage, funding or liquidation are modeled.

## C3 — Scheduling and progress

### C3.2. Confirmed constraints and selected technical defaults

**Confirmed policy:** registered apps only; every producer-selected occurrence from published complete identities, independent lots and C1 accounting; daily post-start scope and ordinary restart catch-up using current local data. Retain processed outcomes, producer suppression and reference-price conventions. Removal stops new lots; captured plans continue. Original exits sell acquired quantity even when entries are incomplete; no late historical-entry repair/reopening. Preserve current freshness warnings, browser-independent operation, mode/source isolation and read-only HTTP GETs. Owned candle acquisition is C8-EXT01; no historical availability archive, processed-source audit or restatement.

Selected technical defaults (C4 lifecycle and C5 operational settings apply):

| ID | Exact selection / reason |
| --- | --- |
| C3-D01 — first day | `first_eligible_strategy_day = UTC date(first successful simulator start)`. Persist that date and actual aware `started_at` once with portfolio/mode identity. Evaluate that day only when it completes. Yesterday's visible signal is excluded; retrospective events within the launch day are admitted without an intraday Dip first-touch gate. This is daily bookkeeping, not a promise of tick-level post-start reconstruction. |
| C3-D02 — membership | A newly added full identity begins on its publication UTC date, clamped to the portfolio's first day. Retained identities keep their continuous membership start across new/identical publications. Removal/deactivation immediately prohibits new lot capture, including queued/unprocessed older work; saved lots continue. Re-addition begins a new current-day interval and never fills the inactive interval. C3.3 specifies commit guards and historical dispositions. |
| C3-D03 — cadences | Externally managed mode: discovery/source rechecks every **60 seconds**, marks every **300 seconds**, with event/dirty wakes and UTC rollover. In enabled updater mode use the most recent finished acquisition as eligibility cutoff; do not repeatedly retry missing-source work before the next acquisition. Re-evaluate marks after acquisition or a changed position basis. Calculation-failure backoff and lifecycle events remain independent. UI freshness uses actual UTC. Coalesce missed ticks; no repeated evaluation of accepted days. |
| C3-D04 — wake-up | Wake the coordinator/scheduler on committed due work, job completion, publication/control events and the next durable timer. **5-second maximum idle recovery poll**, rather than the historical 0.15-second idle query loop. SQLite is authoritative; process-local events are hints. Active-child cancellation/timeout monitoring retains existing behavior. |
| C3-D05 — capacity/fairness | Preserve **1 calculation slot**, **4 pending+running admitted requests across synthetic/manual live/simulation**, and **1 active app-owned request per app** across manual live and simulation. Durable backlog is separate from admitted queue capacity. Round-robin registered apps; work beyond admission capacity remains due. Existing admitted FIFO is preserved. Detailed class/age rules are in C3.4. |
| C3-D06 — retry | Known missing/partial/invalid price data stays `waiting_source`. Without an owned updater recheck after **60 seconds**; with it wait for the next finished acquisition. Exception/lock/timeout/write failures use delays **5, 15, 60, 300 seconds after failures 1–4**, then `blocked_retryable` with **900-second** retries. Recovery wakes missing-source work; unchanged warnings do not bypass calculation-failure backoff. |
| C3-D07 — execution limits | Use C5 simulation `calculation_timeout_seconds`, strict integer **1–900**, default **600 seconds**, preserving the existing live timeout bounds. Freeze value/operational revision at each physical attempt admission; pending/running attempts keep their snapshot, later retries/re-admissions use the latest revision without resetting backoff. Existing manual/synthetic timeout configuration is unchanged; existing default output **32,000,000 bytes**, diagnostic **512,000 bytes**, existing clamps, child cancellation/cleanup, `shell=False`, hidden Windows workers and numerical thread limits of 1. Owned updater uses noninteractive workers with its own bounds (C8). SQLite busy timeout remains 5 seconds. Failure never advances financial progress. |
| C3-D08 — progress | Terminal per-parameter/day outcomes are saved once. Process the oldest unresolved eligible day per app; partial valid outcomes commit while unavailable/error scopes remain pending. Later strategy days in that app wait behind the gap; other apps, saved plans and valuations continue. Advanced per-parameter gap arbitration is C8-EXT02, a selected optional deferral, not ordinary catch-up/retry deferral. |
| C3-D09 — saved plans | Run saved-leg/exit work independently of active shortlist and strategy-day progress. Reference-ordered catch-up of never-completed work uses current local prices. At first eligible exit reconciliation, seal missing entries and sell acquired quantity when the **original exit close** exists; a missing exit keeps quantity open but entries sealed. C3.6 defines the boundary against late-entry repair. |
| C3-D10 — observations | Focused rollover/background/restart/duplicate/failure checks and matched measurements remain required. A 24-hour observation and numerical latency budgets are optional proposals (C8-OBS01), not approved release gates. |

### C3.3. Start boundary and effective published configuration

#### Initial start and ordinary restart

Persist portfolio/mode ID, actual `started_at`, `first_eligible_strategy_day`, initial active membership baseline and first due strategy-day cursor in one short start transaction. If no shortlist is active, startup still records the same boundary; later additions begin on their publication day. Restart/resume/repeated start must not create a new boundary or portfolio merely to recover work. [C4](PORTFOLIO_RUNTIME.md#c4--lifecycle-controls) defines the controls and transition idempotency: repeated Start/Resume keep this boundary and one portfolio; Start from stopped resumes its unprocessed interval.

Missing/stale market data does not defer the start boundary until the first successful evaluation, signal or fresh source; it creates pending work against the already saved day. Start/configuration validation and any failed first-start transition belong to C4/C5, not a new historical data-availability gate.

At time T, `latest_completed_strategy_day = latest_completed_utc_daily_candle(T)`. Eligible strategy work has `first_eligible_day ≤ day ≤ latest_completed_strategy_day`. No day before launch/addition is backfilled into the portfolio. Earlier candles and parent crashes remain available as strategy warm-up/selection context; do not reset producer suppression/history at simulator start.

Example: start `2026-11-25T12:30:00Z` (20:30 Asia/Kuala_Lumpur). First eligible day is **2026-11-25**, first confirmable at **2026-11-26T00:00:00Z** (08:00 UTC+08). An already displayed day-24 BUY cannot create a lot. A selected day-25 Dip touch at 02:00 UTC can create its idealized reference entry after the day completes; no comparison of 02:00 with the startup instant is added. A start at exactly UTC midnight or 23:59 of day 25 still uses day 25. C1/C2 reference/processing precision stays unchanged.

#### Membership rules for normal publication/removal

Use normalized full producer parameter identity plus app/methodology, not a mutable note state, UI label or changing shortlist version, to compare memberships.

| Publication case | Selected behavior |
| --- | --- |
| First start with an existing active manifest | Seed its identities with effective first day equal to simulator first day; retain actual manifest provenance. Do not infer earlier simulated membership from its research/publication date. |
| Add identity at time A | Effective first day = max(portfolio first day, UTC date(A)). That day is its eligibility boundary; actual evaluation still waits behind any unresolved older app day under C3-D08. A newcomer is not included in earlier-day scopes. Never backfill older dates merely because research history contains signals. |
| New manifest retains identity | Preserve its current interval's first day, pending day progress and all accepted outcomes. Use the new publication as provenance where appropriate; unchanged membership is not another occurrence. |
| Identical republication/poll | No interval reset, checkpoint rewind or duplicate work/lot/fill/fee/funding. An unchanged saved Shortlisted annotation is not a publication. |
| Remove identity or deactivate app | At committed effective removal time, new capture is forbidden, including results calculated before removal but not yet ingested. Mark its unprocessed eligible scopes `skipped_configuration` with `removed_before_capture`; this is a policy disposition, **not** a successful no-signal calculation. Previously accepted outcomes/lots/plans remain. |
| Re-add later | New interval starts on re-add UTC date, clamped to first day. Retired earlier days are not replayed. Since evaluation days must already be complete, even a same-UTC-day remove/re-add does not reactivate the previous completed day's unprocessed scope. Existing occurrence uniqueness still applies. |
| No eligible identities for a completed day | Advance bookkeeping with `skipped_configuration / no_eligible_parameters` (consecutive empty intervals may be compacted). Do not run an empty producer request or report no-signal. `last_success_at` is not updated by this disposition. |
Admission is checked both when selecting work and **inside the ingestion transaction** against current committed membership/activation revision. If one parameter was removed, skip only that identity and retain valid still-admissible results. A newly added identity not included in the frozen scope receives its own later eligible work; never treat it as evaluated by an older request. Removing a parameter must not cancel independent existing-lot buys, exits or marks.

#### Durable activation versus a file pointer

The simulator integrates the registered batch/individual publication paths and deactivation routes; polling an `active.json` pointer alone cannot recover ordinary effective history. Selected boundary:

1. Prepare/validate immutable manifest/review files outside the ledger transaction, retaining existing preview/source and `expected_pointer` concurrency checks.
2. In a short Store writer transaction, commit a monotonic activation revision, actual effective UTC time, desired active manifest (or deactivation), membership diff and durable **pending pointer projection** receipt together. This committed receipt is the simulator admission authority; removal stops capture at this boundary. Repeated confirmation of the same accepted operation returns/reconciles its receipt, not another membership interval.
3. Project the committed pointer to its owned file using a temporary file and atomic replacement; mark projection complete idempotently. While pending/inconsistent, expose `configuration_projection_pending` and admit no new strategy calculations for the affected app. Manual indicator refresh/promotion must not promote a version inconsistent with the committed desired activation; retain old evidence under a nonactionable configuration warning until reconciled, then apply the normal date/active-version checks. Continue saved plans/valuation. Do not claim SQLite and filesystem are one transaction. New configuration changes require reconciliation/concurrency handling before overtaking a pending projection.
4. On restart, reconcile pending projections from committed receipts before new admissions. An uncommitted intent/file preparation alone does not activate membership. A temporarily unreadable pointer does not erase a committed removal or invent a new start boundary. No processed market-data audit is involved.

Direct unsupported pointer edits must surface a configuration mismatch and stop new capture until reconciled; do not guess historical intervals. C5 defines source/configuration handling. The SQLite backup retains activation receipts, intervals and pending projections. This is publication/restart consistency, not a separate configuration platform.

### C3.4. Durable work identity, selection and outcomes

#### Identity and persistence contract

Use canonical sorted compact JSON and SHA-256, following [contracts.py `digest`](../dashboard/engine/contracts.py), with stable versioned prefixes. Use existing producer-normalized parameter keys/numeric identity rules (including Crash's validated `parameter_id`), not re-rounded C1 display values. Hashes are database uniqueness keys; preserve their natural fields for inspection.

| Identity/group | Natural content / obligation |
| --- | --- |
| Strategy work | `sim-work-v1, portfolio_id, mode, strategy, app_id, methodology_version, full_parameter_key, strategy_day`. Does **not** include job/run/publication IDs, physical source path/mtime/hash, retry count or processing time. Save the trusted source binding/provenance separately; C5 forbids silent source rebinding; operational revisions are provenance only and cannot replay a completed work key. |
| Basket/source occurrence and lot | Use portfolio/mode/app/methodology/full parameter plus canonical producer occurrence; a lot additionally has exact venue/market/symbol/quote instrument key. SpikeScope uses grouped selected target-hit day; Low Volatility selected event day; Dip's stable full-identity event ID/date. Crash uses canonical **parent crash event ID + candidate instrument within the full parameter**; save activation date immutably as evidence, not as a way to create a second lot for the same candidate after source changes. Multiple candidates link to one parameter-specific basket. |
| Planned leg / executed fill | `sim-leg-v1, lot_id, buy, saved sequence` or `sim-leg-v1, lot_id, sell, 0` for the single full-quantity exit. Reference dates/prices/allocation belong to the immutable saved plan/evidence. Exactly one accepted fill per leg; no discretionary partial-sell flow. Fee and notional/fee-funding records use deterministic fill-linked identities per C1. |
| Attempt/request | A distinct physical attempt ID per new calculation admission/retry/re-admission plus frozen scope of logical work keys, actual requested/started/ended timestamps, expected source dates and manifest provenance. Attempts may vary; logical accepted outcomes/occurrences/legs do not. A batch request digest identifies its sorted work scope; an attempt sequence distinguishes actual retries. |
| Progress | Per-parameter/day result/disposition, per-app contiguous resolved day, per-source dependency/readiness/next retry, saved-leg pending/completed/sealed state, valuation basis/dirty cursor, pending projection receipt, error/failure counts and next-due times. No “last run date” alone substitutes for these obligations. |

C6 supplies public UUID4-hex portfolio/attempt IDs and 64-hex digest IDs: `sim-basket-v1`, `sim-lot-v1`, `sim-plan-v1` and `sim-fill-v1`, retaining the natural fields above and existing `sim-leg-v1` construction. Plan identity is one per lot; fill identity is one per leg. Mode-scoped transition-linked Activity IDs do not alter work/event/leg deduplication.

Canonical result/fill duplicate checks compare immutable economic/plan fields, not volatile job/provenance timestamps. A repeat key returns the recorded accepted result; changed economic payload under an accepted identity is a conflict, not another fill/restatement. Already accepted work is skipped before reading/recalculating strategy inputs; changing current candles do not trigger a historical check.

When new-day discovery reports an occurrence/Crash candidate whose natural lot key is already accepted, link the existing lot and record `already_captured_count` without comparing its historical source prices, re-emitting its plan or creating another lot. This guard also handles a recomputed candidate activation date changing in current source data. Conflict checks protect an actual attempted duplicate financial/plan write; they are not a recurring audit of old evidence. A successful signal scope may therefore have zero newly captured lots and one already captured lot.

#### Selection, capacity and starvation protection

- Maintain durable cursors/due items lazily; do not enqueue every missed day/parameter into the four-request execution queue. Repeated timer ticks, startup and source polls coalesce the same logical work. Queue-full is `waiting_capacity`, does not count as an attempt/failure, and leaves due work intact for completion wake-up or the 5-second recovery check.
- Round-robin apps in registry order: SpikeScope, Low Volatility, Dip, Intraday Spike, Intraday Dip + Spike, Crash TWAP, Combined TWAP Long Only, Combined TWAP Long/Short, retaining the next app cursor. Skip an app with an active manual/live/simulation request. At admission recheck shared count <4 and app gate under the Store writer. A returned existing request can be reused only if kind/day/frozen work scope and ownership match; otherwise wait for it, never attach unrelated work or cancel it implicitly.
- Within an eligible app choose: (1) due original exit reconciliation, (2) due saved entries not sealed, (3) due valuation, (4) oldest unresolved strategy day, (5) standalone source recheck. Known delayed/blocked items wait for their `next_attempt_at`; they do not monopolize the slot. Coalesce a due source check into other app work rather than enqueueing an extra producer calculation.
- If valuation is due, after **three non-valuation admissions for that app**, its next eligible admission must serve valuation before more non-valuation work. This bounds starvation during heavy catch-up; it is not a finish-time promise. Existing queued requests still execute in shared FIFO order. Per-app round-robin similarly prevents the first four apps from perpetually taking the fifth app's slot.
- Price-plan work processes at most **100 lots per app request**, in reference due-date then stable lot-ID order; each lot's due entry/exit reconciliation remains coherent. Valuation requests process at most **200 open lots**, using durable stable-ID/dirty cursors; more pages remain immediately due, not silently truncated. Strategy requests cover only unresolved eligible identities for the app's oldest day, within existing manifest/output bounds. Calculations remain outside short per-result/lot writer transactions.

#### Outcome meaning and checkpoints

| Logical outcome | Checkpoint / retry behavior |
| --- | --- |
| `succeeded_signal` | Producer selection is valid for this exact day/identity; persist normalized occurrence/lot/immutable plan and durable due legs with the outcome. It can have future/pending fills. Capture progress does not claim a buy/exit executed. |
| `succeeded_no_signal` | Valid available NO BUY/not-triggered/producer suppression for this exact scope, or Crash has no new selected candidate occurrence for the day. Save evidence and advance its result once. No lot/funding. |
| `waiting_source` | Required current-local inputs for the **work's strategy/reference day** are missing, stale relative to that day, partial or invalid. No successful result/fill checkpoint; retain valid other scopes/fills and show dependency/reason and next permitted source recheck. A complete snapshot with `UNAVAILABLE` is still this outcome. |
| `retry_wait` / `blocked_retryable` | Calculation/validation/write/lock/timeout failure. Persist attempt/error/backoff, preserve accepted data and original due reference; no progress for the failed scope. Slow retries continue while lifecycle permits. |
| Interrupted physical attempt | Unfinished calculations are discarded; unresolved work is due again without a failure penalty for control interruption. Legacy pending-ingestion rows are recovered as interrupted. |
| `skipped_configuration` | No eligible membership or removal-before-capture disposition. It can resolve bookkeeping but is never described as a producer's no-signal success. Does not discard existing lots. |
| Saved entry `unfilled_at_exit` / exit `completed_no_exposure` | Entry sealing/no acquired quantity, per C3.6. These are explicit no-fill dispositions with no fee/funding, not fabricated executions/0% trades. C6 owns final presentation labels. |

The app's contiguous resolved day advances only when every applicable scope for that day is accepted success or explicit configuration disposition. A partial batch can save successful parameter results but leaves the app frontier at its first gap; retries request only unresolved scopes. Other apps and saved-plan/valuation classes proceed. `last_success_at` denotes a real accepted available calculation, not source failure, capacity wait, heartbeat or configuration skip.

#### Publication/ingestion and restart boundary

The parent validates newly consumed output against actual job/mode/app/methodology/immutable manifest and exact requested scope; reject malformed/missing/duplicate coverage, future strategy dates or fabricated reference precision. Process exit code 0 or overall `complete` alone does not establish availability.

The owning coordinator receives a bounded result directly from its owned child; there is no persisted-output hash, registration or re-ingestion. Recheck admission and atomically commit the validated occurrence/plan/due work, projection, outcome and frontier. Each fill transaction commits its fee, funding, quantity and progress together. An exception rolls back acceptance; a fresh physical attempt retries unresolved work. Optional diagnostics never constitute ingestion authority. Do not hold a writer during source reads or calculation.

On ordinary restart retain the original start/membership/progress, interrupt abandoned running and legacy held attempts, and reconcile publication projections. Running intent resumes unresolved work; paused intent permits saved plans/valuation only; stopping finishes stopped. Never consume previous attempt result files or regenerate accepted outcomes. C7 retains SQLite-only backups; browser state is irrelevant.

### C3.5. Historical evaluation context and source readiness

Separate four values: actual request/processing UTC timestamps, `strategy_day` of an unprocessed occurrence, reference leg date/bar, and today's `current_expected_completed_day`. Use the existing completed-day helper for the last one. Do not pass a synthetic historical clock into normal live wrappers to evade their latest-day checks or request-after-publication guards.

The simulator result boundary carries explicit `strategy_day` and frozen requested scope. It reuses exact-identity, methodology, provenance, coverage and numeric validations while validating availability against **that strategy day**. Normal current-indicator contracts/GET freshness and active-version promotion remain intact. Historical simulation results do not replace today's `live_indicator_current` or become current actionable BUY counts.

| App / source | Date-bounded reuse and occurrence extraction |
| --- | --- |
| SpikeScope / perpetual 1d | [05_spike_price.py](../05_spike_price.py): bound daily history to day d **before** `evaluate_live_symbol(..., signal_date=d)`, `build_event_study`, `select_non_overlapping_events`. Preserve grouped target-hit selection and history suppression; selected d close entry, expected forward-day close exit. The symbol evaluator does not itself supply the history bound. |
| Low Volatility / perpetual 1d | [03_low_volatile.py](../03_low_volatile.py): `evaluate_live_symbol(..., required_day=d, source_path=...)`, date-bounded normalization/history/`select_events`; preserve all five fields and prior-history requirement. Only current Futures methodology admits new captures; old Spot lots retain their original source. |
| Dip / perpetual 5m | [core/dip_study.py](../core/dip_study.py): `evaluate_live_symbol(..., signal_date=d, cutoff=...)` with source opens bounded strictly before d+1 00:00 UTC (equivalent final open d 23:55). Preserve full 288-bar validity, threshold/first-touch evidence, six-field analysis and inclusive suppression through prior exit day. No intraday start comparison or added next-day entry delay. |
| Crash TWAP / perpetual 1d | [01_crash_twap.py](../01_crash_twap.py): `load_crash_twap_live_input(..., cutoff=d)`, `_live_dependencies(..., cutoff=d)`, `_live_result(..., cutoff=d)` around existing event/universe/retest/breadth methods. Extract every valid producer-selected candidate with `activation_date == d`, not merely next-open headline BUY/observed slices. Delay can exceed 1, so today's NO BUY headline does not mean no newly activated candidate. `activation = max(breadth signal_date, first_retest_date)`; preserve candidate window/frozen universe and final scheduled slice exit anchor. Parent crash age does not set the simulator boundary. |

New evaluation inputs come from **current committed local candles**, bounded to d plus required earlier warm-up/selection context; later outcomes do not influence d's admission. Read only the current required source/window and validate it under existing conventions; no database-availability timestamp, candle revision archive, historical hash scan or past wall-clock data reconstruction. A current UI source warning can be stale today while d's inputs are perfectly adequate. Conversely, a database-wide fresh MAX date cannot hide a missing required symbol/grid for d.

For Crash, missing scheduled entry evidence in a later read does not revoke an already captured candidate or block its saved exit. Selection prerequisites and saved-plan price dependencies are distinct. If new candidate selection is genuinely unavailable, leave that scope pending; do not fabricate activation or no-signal. Saved candidate lots continue even when the current published parameter or benchmark input is unavailable.

Simulation calculations use the dashboard interpreter (`sys.executable`, absolute path), `cwd = dashboard`, explicit frozen request/date context, numerical thread limits 1, bounded result pipe and diagnostics, and `shell=False`. Import producer methods only in calculation work, not page rendering. The owning coordinator validates fresh typed output before accepting it; no persisted-result replay. See [worker](../dashboard/engine/simulation_worker.py) and [wire models](../dashboard/engine/simulation_contracts.py).

### C3.6. Scheduled legs, exit sealing and valuation

- Each saved plan retains its own entry/exit reference rules, source binding, C1 allocation/policy and original dates after membership removal. A leg is due only when its reference event has occurred and required local evidence exists. Completed-day signal assessment does not turn every entry into a next-day-open method.
- Daily-close entries/exits require the referenced UTC day to be complete. A saved Crash daily-open leg is not attempted before its scheduled open; candidate confirmation/delay already authorizes it. Use the legitimately committed reference open available under the existing source contract. If the local source only publishes completed 1d bars, record that open when its bar arrives; do not fabricate it or shift the scheduled date. An available authorized open is separate from confirming today's unfinished strategy day or using an unfinished close as a C2 mark.
- Ordinary catch-up may process **never-completed** entry work whose reference date is in the past, using current local data, in plan reference order. Pending missing-price work remains unprocessed, not an accepted zero fill. Retain successful other slices/fees; do not block the entire plan on one missing slice.
- When an exit reference day first becomes complete and exit reconciliation runs, first resolve still-unprocessed earlier scheduled entry legs from reference prices **available in that reconciliation**, in reference order. Seal any still-missing entries as `unfilled_at_exit` with their unspent allocation; persist that seal even if the exit price is missing. Do not wait for a missing installment to complete before checking the exit. This also handles a first restart after the whole scheduled plan has elapsed without reconstructing earlier data availability.
- Then sell all acquired remaining quantity at the **original scheduled exit close** when available, using one unique exit leg and C1 fees. If that close is absent, keep `pending_exit_price` and open quantity, with entries sealed; retry the exit independently. If quantity is zero, resolve `completed_no_exposure`, with no sell/funding/fee or fabricated priced return. Sealing and any successful fills/exit/progress for that reconciliation commit consistently, with arithmetic precomputed outside the writer.
- Normal pending work/catch-up before entry sealing is distinguished from excluded late historical-entry repair: never repair or insert old candles to manufacture a financial result, revise a completed/expired entry, fill a sealed allocation when old data arrives, restate a fill or reopen an exited plan. Entry sealing is durable across retries/restart. The wall-clock age of an untouched reference alone does not prohibit ordinary post-start catch-up.
- C2 valuations use its current daily cutoff and temporal guard. A current-day open buy may temporarily make the entire lot unpriced until an eligible completed mark covers it. On each accepted fill/exit, mark affected valuation dirty. Publish per-lot valuation against the quantity/cost basis revision actually read; discard/requeue an old-basis projection rather than attaching it to new exposure. A mark calculation changes no fills/fees/funding or strategy/leg checkpoint.

These selections clarify ordinary processing boundaries, not a new historical repair subsystem. Under C4, capture-paused saved buys/exits/sealing/valuation continue; during simulator stopping/stopped all financial acceptance waits for later Start. Resume/Start does not reopen sealed entries or shift original reference dates. C5 timeout edits never change saved financial plans, original references or lifecycle permits.

### C3.7. Health fields, controls and observation scope

Semantic fields below describe read and persistence obligations. See C6 for the public interface. Dates are UTC ISO dates; instants aware UTC ISO timestamps; durations seconds, counts integers; monetary/quantity values follow C1. Display Asia/Kuala_Lumpur UTC+08 with the UTC reference preserved.

| Field/group | Meaning / unavailable behavior |
| --- | --- |
| Portfolio/control input | Portfolio/mode ID, `started_at`, immutable first eligible day, current activation revision, `c3.daily-progress.v1`; C4 lifecycle permits for capture, saved buys, exits and valuation. Ready/running permits all four; ready/paused denies capture only; stopping/stopped/recovering/quiescing deny simulator financial execution until appropriate recovery. Source rechecks continue while ready/paused. C4 defines the single pause behavior. |
| Per-app progress | `last_completed_strategy_day` (contiguous resolved frontier; null before any resolution), `oldest_unprocessed_day`, count of unresolved scopes, earliest membership first day, last successful available calculation time. A configuration skip may advance the frontier without updating success time. |
| Due/retry state | Work kind/key, strategy/reference day, current attempt ID/stage, `next_run_at`, `next_source_check_at`, `next_valuation_at`, `next_attempt_at`, failure count, oldest due time, blocking reason/dependency and last error. Null when no such pending work; do not show an invented success timestamp. |
| Queue/runtime | Active request/running child ownership, total admitted count/max=4, single slot, per-app gate, pending projection counts and interrupted attempt history, heartbeat separate from real success. Capacity wait is not a source error or completed day. |
| Saved exposure | Due entry count, sealed unspent allocations, pending exit count, blocked-price leg count and oldest reference. Independent of current membership and strategy-day gap. C1/C2 own money and current price coverage; C6 defines basket versus independent-lot counts and separate pending-entry/open/closed/unfilled position states. Sealed entries remain plan dispositions, not reopened/failed positions. |
| Source/valuation health | Current source expected day, actual coverage/warnings/check time, evaluation work's required day separately, C2 price/evaluation/coverage axes, basis/last successful valuation and recent error. Updater execution status is a separate read under C8; only actual source evidence establishes readiness. |

C5 makes only calculation timeout editable within 1–900 seconds, default 600, effective on the next newly admitted physical simulation attempt. Existing pending/running attempts retain their value/revision; retries/re-admissions take the latest without changing work identity/backoff. Cadences/capacity/retry/output/cleanup remain read-only selected defaults. Settings revision is independent of control/publication/plan versions. C4 now specifies pause/resume, in-flight handling, graceful stop and paused/stopped-interval catch-up without resetting this start/work identity. A running local process cannot operate while powered off; recovery follows durable work once controls permit. Closing the browser does not stop it. No Windows task/service setup is included.
### C3.8. Dated acceptance scenarios

#### C3-EX01 — Mid-day first launch and first new completed day

Start at `2026-11-25T12:30:00Z` (20:30 UTC+08); save first day 25 once. Day-24 visible BUY is excluded. At `2026-11-26T00:00:00Z`, day 25 becomes eligible; external-mode discovery or the completed managed acquisition/event wake makes it due without a new browser action. A selected day-25 close or retrospective Dip touch captures one plan/lot; repeat start/poll does not reset the day or duplicate it. Valid suppression/NO BUY records success without a lot. Processing times remain actual day 26.

#### C3-EX02 — Sleep/restart catch-up

Day 25 was resolved; machine sleeps and restarts `2026-11-29T03:00:00Z`. Latest completed day=28; process unprocessed **26, 27, 28** in order, not 25 again or unfinished 29. Use current local candles bounded to each day. If day 26 is unavailable, that app's day-27/28 evaluation waits, while other apps, its saved exits and C2 valuations continue. Original portfolio/start/membership remain stable; no claim about which data existed during sleep.

#### C3-EX03 — Source delayed, then available

At `2026-11-26T00:00:00Z`, a required Dip symbol has 287 rather than 288 bars for day 25. Record `waiting_source`, no successful scope checkpoint/no lot/no fee; existing input warning remains. Recheck after 60 seconds in external mode or on the next completed managed acquisition. A later normal committed complete day permits the still-unprocessed scope; no financial repair or historical audit is invoked. Day-24 marks may be stale or pre-entry-unusable under C2, independently of strategy progress.

#### C3-EX04 — Addition, removal before evaluation and republication

Retained P was active from day 25; newly added Q is published `2026-11-27T10:00:00Z`, first eligible day 27. A delayed day-26 job can evaluate/capture P, **not Q**. Remove P at 11:00 before its result ingests: skip P as removed-before-capture, not no-signal. A P lot accepted before 11:00 keeps its saved plan. Identical republication of Q keeps its first day and creates no duplicate work. Re-add P at `2026-11-28T09:00:00Z`: its new interval begins 28; do not capture retired day 26/27 signals.

#### C3-EX05 — Partial results and app-local frontier

For day 25, P returns a valid selected event, Q valid suppression, R missing input. Atomically accept P's occurrence/plan/due legs and Q's no-signal outcomes; leave R pending. Day 25 is not advertised as fully resolved; retry only R, never re-evaluate P/Q to inspect historical changes. The current indicator's “complete snapshot” flag, if present with UNAVAILABLE data, does not override this. Other apps continue; advanced scheduling of P on later days past R's gap remains the named C8-EXT02 optional deferral.

#### C3-EX06 — Transient lock, timeout and bounded backoff

If failures completed instantaneously beginning `2026-11-26T00:00:00Z`, exception attempts would fail at 00:00:00, 00:00:05, 00:00:20, 00:01:20 and 00:06:20. Next slow retry is **00:21:20**. Actual deadlines are measured from each real failure completion; a 600-second timeout is not instantaneous. Persist reason/count/next time, keep failed work unprocessed and do not sleep holding a writer. Unchanged source warnings/GET polls do not reset the backoff. A known missing row instead uses the source-wait rule (60 seconds external, next acquisition managed).

#### C3-EX07 - Failed write and fresh attempt retry

A day-25 calculation completes but the financial writer fails. No partial lot, fill, fee, funding or checkpoint persists. Save failed physical attempt evidence and the durable retry delay. The later retry uses a new physical attempt for the same logical work and can commit once. A previous result file is never consumed.

#### C3-EX08 — Five apps and a four-request queue

All five are due after rollover and no manual/synthetic requests are active. First round admits SpikeScope, Dip, Low Volatility and Spike TWAP (one may run, three wait); Crash stays durable due with `waiting_capacity`, not failure. A completion wakes admission and the rotating cursor serves Crash. With existing manual/synthetic requests, admit only remaining slots. An unrelated active same-app job returned by submit cannot be mistaken for the simulation's strategy-day work. Due valuation gets service after at most three non-valuation admissions for that app.

#### C3-EX09 — Crash activation distinct from startup/parent crash

Simulator starts day 25. Parent crash on day 22 is strategy context; breadth on **25**, candidate first retest on **26** gives activation **26**. Confirm activation after day 26 completes, then schedule daily opens **27/28/29**, exit close **2026-12-06** for horizon 7. Capture the candidate at its activation occurrence, even if delay>1 makes the next-open headline NO BUY, and link later candidates to the saved basket. Do not add parent-crash-age exclusion or buy the benchmark. Saved plan timing is independent of the app's start clock and publication/job IDs.

#### C3-EX10 — Partial entry reaches original exit

For EX09's three slices, use C1's split: first two allocations `33.333333333333333333` fill at 10 and 20; third `33.333333333333333334` is missing. When day **2026-12-06** completes, exit reconciliation finds no third entry price but original exit close 16. Seal the missing leg and sell acquired **4.99999999999999999995** units. Proceeds=`79.999999999999999999`, net realized=`13.186666666666666667`, unspent allocation=`33.333333333333333334`; fee/funding rules are C1's. Later appearance of the missing entry candle adds no fill or fee. If exit close is missing too, entries remain sealed while acquired quantity stays open/pending exit; a current mark does not supply the exit.

#### C3-EX11 — First recovery after all reference dates elapsed

The process was off across EX09's entire schedule and restarts `2026-12-08T01:00:00Z`, with eligible membership and never-processed post-start work. Catch up the activation day, capture its plan, then reconcile due earlier entry legs in reference order using current local prices, seal unavailable allocations and process original exit if priced. This is ordinary unprocessed work, not replay of completed trades or proof of historical data availability. If the plan had already sealed/exited before shutdown, skip its entries and preserve the recorded result instead.

#### C3-EX12 — Publication projection interrupted

Removal commits at `2026-11-27T11:00:00Z`, but process stops before pointer projection completes. Restart reconciles the committed receipt; new captures from the removed identity remain forbidden even if an old pointer temporarily exists. A prepared manifest without a committed receipt does not activate. Pending projection blocks that app's new strategy admissions, not its saved fills/exits/valuation. No historical candle validation is required to repair this configuration boundary.

#### C3-EX13 — Valuation, current freshness and controls boundary

At `2026-11-29T03:00:00Z`, internal day-26 strategy work may use day-26 inputs while UI freshness still expects day 28; valuations use the applicable assessment cutoff. A new accepted current-day open can make a day-28 mark pre-entry-unusable under C2; publish null/coverage, never price new quantity with an older close. A delayed valuation result for an older ledger revision is requeued, not attached to the new quantity. Closing the browser changes none of this. Under C4, Pause prevents new strategy capture/checkpoints while saved buys/exits/valuation continue; Resume catches up the held interval without resetting the portfolio. Simulator Stop suspends all simulator financial work until Start; process interruption preserves running/paused intent.

## C4 — Lifecycle controls

### C4.2. Confirmed constraints and selected defaults

**User-confirmed:** persistent post-start identity and ordinary unprocessed catch-up; completed-day/reference timing, independent lots, saved plans after parameter removal, original acquired-quantity exits and no duplicate fills/fees/funding. Browser closure must not stop the process. Preserve mode/source/legacy isolation, current freshness warnings, C1 accounting and C2 coverage. Power-off cannot process work; restart uses C3. No exchange execution, historical availability reconstruction, source auditing/restatement or late-entry repair.

Selected lifecycle behavior:

| ID | Exact choice and reason |
| --- | --- |
| C4-D01 — one pause behavior | **Pause new-signal evaluation/capture; continue saved buys, original exits, valuations and source checks.** Resume catches up the unprocessed paused interval under C3. Label/copy must state both consequences. This preserves saved-plan obligations and avoids a pause accidentally stranding acquired exposure. No second pause mode or “skip paused dates” option is introduced. |
| C4-D02 — durable control state | Use `not_started`, `running`, `paused`, `stopping`, `stopped`. `not_started` is absence of an active simulation portfolio in that runtime/mode; GET does not create it. Persist real transitions, revision, command receipts and timestamps; transient process readiness is a separate axis. |
| C4-D03 — stable restart | One active portfolio per runtime/mode. First successful Start creates its C3 boundary once. Resume and Start from stopped reuse that portfolio/boundary/plans/progress. A normal process restart retains running/paused intent; explicit simulator Stop leaves stopped intent. No reset/new-portfolio action is added. |
| C4-D04 — commit barrier | Recheck effective class permission and portfolio/runtime ownership inside every financial/strategy ingestion transaction. Pause/Stop transitions serialize with those writes. A transaction committed before the barrier remains accepted; forbidden work cannot commit after it. No half-fill/checkpoint or retroactive undo. |
| C4-D05 — idempotent controls | Commands are named Start/Pause/Resume/Stop, never a blind toggle. Use a durable `control_request_key`, target mode/portfolio and expected control revision. Exact same-key replay returns the accepted receipt plus current state without another transition. Conflicting replay is rejected; C4.4 specifies safe no-ops and stale edits. |
| C4-D06 — graceful simulator Stop | Commit `stopping` and disable all new simulator execution/financial acceptance immediately; keep due work/results for later Start. Allow the owned active simulation calculation up to **6 seconds** to finish output, then terminate/wait **2**, kill/wait **2**, join/confirm handoff up to **3 seconds**. Mark `stopped` only after quiescence is observed. This is not a request to close positions or wait for future prices. |
| C4-D07 — process ownership | Preserve locks, private token, loopback server and one coordinator. Owned simulation workers use the parent-held pipe/EOF lifetime pattern and intended dashboard environment's absolute interpreter. |
| C4-D08 — process confirmation | Launcher-owned shutdown confirmation ceiling **20 seconds**; a timeout is not proof of death. Unconfirmed cleanup remains visible, never “Stopped” by timeout or a global PID kill. UI simulator controls acknowledge asynchronously. |

### C4.3. Separate state axes and transition table

| Axis | Meaning |
| --- | --- |
| Process liveness | Online/offline/unknown from actual process/connection evidence. A failed browser request is not proof of a stopped portfolio. An offline process cannot serve live health; cached state must say last known. |
| Runtime phase | Starting/recovering/ready/quiescing/shutdown-error for the current process session. Only a ready, mode-owned runtime can execute/commit allowed financial work. Recovery can coexist with saved running intent. |
| Durable simulator control | `not_started`, `running`, `paused`, `stopping`, `stopped` below. Independent of source availability and individual job/trade status. |
| Source/valuation state | C2 current/stale/missing/partial/error axes and existing native warnings; none silently changes the control state. “Running, waiting for candles” and “Paused, existing exit pending price” are valid combinations. |
| Job/plan/lot state | C3 queued/running/retry/interrupted and C1 lot quantity/realization/entry sealing. Pause does not mark a trade paused/closed or mark a planned buy done. |

Commands require a live owned app session, valid security context and storage. Read-only viewing/export remains available wherever saved data can be read. Source data may be missing/stale; it does not make a first Start or recovery invalid by itself.

| Current durable state | Operation/event | Durable result / observable behavior |
| --- | --- | --- |
| `not_started` | First setup/read | Show fixed Simulation policy, selected mode and source/publication warnings. No portfolio/start boundary or job is created by GET. Setup is ready or has an explicit configuration/storage error, not an invented balance. |
| `not_started` | Start | Validate ownership/mode, fixed policy and ability to freeze the active-publication baseline; atomically create portfolio/control receipt with `started_at`, first eligible UTC day and C3 progress. Become `running`; calculations start only when runtime ready. No active shortlist is valid empty configuration; missing/stale candles are waiting work. |
| `not_started` | Pause / Resume / Stop | Pause/Resume reject invalid state. Stop is a no-op, remaining not started; it must not create a portfolio. |
| `running` | Start / Resume | Idempotent no-op; return existing identity/boundary/current revision. No extra portfolio, signal scan or restart. |
| `running` | Pause | Commit `paused`, close capture permission and wake/suspend the relevant queued work. Acknowledgement states saved plans continue and unprocessed signal dates will catch up. |
| `paused` | Pause / Resume | Pause is a no-op. Resume commits `running`, closes that pause interval and wakes oldest unprocessed C3 work. Preserve start identity and membership history. |
| `paused` | Start | Reject invalid state and direct to Resume. A stale Start request must not silently defeat an intentional pause. |
| `running` or `paused` | Stop | Commit `stopping`; bar new simulator work/financial acceptance, preserve backlog and clean up only simulator-owned attempts. Acknowledgement is “Stopping,” not “Stopped.” |
| `stopping` | Stop / cleanup / other start controls | Repeated Stop returns the current stopping operation. On confirmed simulator quiescence, commit `stopped`. Start/Pause/Resume reject transition-in-progress. Failed cleanup stays stopping with a reason. |
| `stopped` | Start | Start the **same** portfolio's processing, become running and perform C3 recovery/catch-up. First day, saved plans, sealed entries and accepted results remain unchanged. |
| `stopped` | Stop / Pause / Resume | Stop no-op. Pause/Resume reject invalid state; Start is the restart control. Reads remain available. |
| `running` or `paused` | App/process shutdown or power loss | Process becomes quiescing/offline; preserve the durable running/paused intent and C3 progress. On next owned launch, recover that intent automatically after ownership/storage recovery. This is distinct from explicit simulator Stop. |
| `stopping` or `stopped` | Process restart after interruption | Reconcile abandoned attempts/ownership; finish a persisted stopping intent as stopped after quiescence, or remain stopped. Never automatically run from stopping/stopped. |

A failed first Start (e.g. invalid mode/policy, incompatible/unwritable Store, or corrupt active-publication metadata that cannot be frozen) commits no portfolio boundary or success receipt. Report the actual setup error. Missing market prices/no active shortlist do **not** defer the boundary until a signal/fresh-data success. Retrying a failed, uncommitted start is a fresh attempt at the actual successful UTC time; C5 exposes policy/source fields read-only and only the operational calculation timeout as editable. First Start materializes absent operational defaults without overwriting a pre-start edit; settings CAS never changes this control state or boundary.

Before first Start, `portfolio_id`, `started_at` and `first_eligible_strategy_day` are null and the read-only derived control revision is 0. First successful Start initializes revision 1. A not-started no-op Stop may have a mode-scoped receipt but must not create a portfolio/boundary or increment that derived revision.

#### Effective work permits

These apply when the runtime is **ready**. Recovering/quiescing/offline overrides financial permits to false. Configuration/control receipt reconciliation can still complete as metadata work without pretending strategy/fill progress succeeded.

| Control state | New-signal evaluate/capture | Saved buys | Saved exits / entry sealing | C2 valuations | Background source rechecks |
| --- | --- | --- | --- | --- | --- |
| `not_started` | No | No | No | No | No simulator loop; normal read-only source views remain available |
| `running` | Yes | Yes | Yes | Yes | Yes |
| `paused` | **No** | **Yes** | **Yes** | **Yes** | **Yes** |
| `stopping` / `stopped` | No | No | No | No | No simulator loop; GET freshness can still be assessed read-only |

Permits are class-specific. A Pause revision change does not invalidate an otherwise permitted saved buy/exit simply because its calculation started earlier; C1/C2 basis/plan validation still applies. Every strategy financial capture after Pause must be prevented; forbidden output is discarded, even if calculated earlier. Stop bars all simulator financial acceptance after its commit barrier.

### C4.4. Control consistency, paused work and idempotency

#### Pause and resume consequences

- Record actual aware UTC `paused_at` and a control revision. Do not deactivate published parameters, change membership start dates, move the C3 first day, seal entries merely because Pause was pressed, or create another portfolio.
- Admit no new strategy-evaluation requests while paused. Release queued, not-yet-started simulator strategy attempts from execution capacity as interrupted with `paused_before_execution`; retain their logical work and do not increment failure/backoff or mark a successful day. This prevents suspended queue entries consuming the four slots needed for saved plans/valuation. Unrelated manual/synthetic requests are not cancelled.
- A strategy calculation already running may finish within its normal C3 limits. Discard the result and record the physical attempt as interrupted unless capture has again become permitted; do not create new lots or success/no-signal checkpoints after the pause barrier. Do not kill it solely for Pause. Display any finishing calculation honestly; saved exits can wait for that bounded shared-slot work, rather than running a second calculation slot.
- Saved lots include all asset lots accepted before the barrier, even if their first buy is later. Their planned buys, original exits/sealing, retries, fees/funding and valuation continue under C1–C3. A later Crash candidate not yet captured is **new capture**, even if its basket parent already exists, and is not captured until Resume.
- Do not turn paused dates into no-signal or skipped-date outcomes. Keep unprocessed dates; discard unfinished result payloads. Source checks/valuations and saved-leg checkpoints continue. An explicit publication removal can still record C3's `skipped_configuration` disposition/advance bookkeeping while paused; it is not an evaluation success and must not update `last_success_at`.
- Resume changes only the control intent/revision and pause-interval end, then wakes oldest eligible work under C3's unchanged queue/retry rules. Check **current committed membership** and plan/source identity again. A removed parameter creates no new lot from unresolved prior work; existing lots still finish. Unchanged active parameters catch up completed paused days using current local data and real processing timestamps. No intraday paused-time filter is added to retrospective Dip events.
- Resume may therefore add hypothetical lots whose strategy/reference day occurred while paused. Required explanatory copy: **“Existing plans continue while paused. New signals catch up on resume.”** There is no pause mode that discards those dates. The paused interval is control history, not a historical market-data availability archive.

#### Mutation and replay contract

Logical inputs: command name, server-owned runtime/mode scope, target portfolio ID, `control_request_key`, and nonnegative integer `expected_control_revision` (reject boolean/malformed values). A null target is allowed for first-Start/concurrent-first-Start/replay handling or a not-started no-op Stop; state-changing operations on an existing portfolio require its current ID. C6 uses `POST /api/portfolio/control`, lowercase `command=start|pause|resume|stop`, the same target/key/expected revision inputs and receipt/replayed/current envelope. HTTP 200 acknowledges intent, never confirmed cleanup. C5 defines placement/read-only versus editable settings. These operations are not generic process commands and accept no arbitrary executable/path/PID.

1. Apply same-origin/CSRF/mode/ownership and input validation **before** receipt lookup or mutation. Resolve the active portfolio from server context, not a client-supplied runtime root.
2. Same key plus same immutable command/target returns the original acceptance/no-op receipt and the **current** state/revision. Do not replay the action because the current state later changed. Same key plus conflicting body is `control_request_conflict`, with no mutation.
3. If the operation is an allowed no-op in the current table state, return that current state without incrementing revision or scheduling more work. This remains safe for a stale expected revision; it cannot change intent. Otherwise, require the expected revision and target identity to match before transitioning. Reject stale state-changing requests as `control_revision_conflict` and return current state for reload.
4. Serialize state transition/receipt with the Store writer and enforce one active portfolio per runtime/mode. Concurrent first Starts converge on one portfolio. A delayed first-start request with no portfolio ID can no-op against an already running first portfolio, but cannot start a now-stopped/paused existing portfolio; return target/state conflict and require the current identity.
5. Increment `control_revision` for every real durable transition, including stopping→stopped, not for no-op/replay/heartbeat. Preserve actual UTC transition times. On write failure/lock, no success/state/revision/wake is published; show `control_write_failed`/retryable error. An uncertain HTTP acknowledgement is resolved by same-key retry/current-state read, not a new toggle.

Financial ingestion rechecks mode/portfolio, runtime ownership/readiness and the class permit **in the same short transaction** as fill/fee/funding/plan/checkpoint writes. SQLite serialization makes the commit order unambiguous: a result committed before Pause/Stop stays accepted; forbidden result acceptance serialized after it is discarded. Acknowledgement never rolls back an accepted fill or claims it did not happen. C3 admission revision and C1/C2 duplicate/basis rules remain additional guards.

### C4.5. Graceful stop, process shutdown and interruption recovery

#### Simulator Stop

Stop is scoped to simulation work in the selected runtime/mode. Keep Hades/Research/legacy/manual views and unrelated jobs available. Do not invoke the global `Coordinator.stop()` merely to implement this control.

1. Commit stopping intent/receipt and the all-class financial/admission barrier. A financial writer already serialized ahead of Stop completes or rolls back **before** that barrier; Stop does not kill a writer mid-transaction. Preserve pending logical work, due dates, immutable plans, accepted results and C3 retries.
2. Remove/suspend queued simulator attempts so they release shared capacity. Do not advance their checkpoints or count control interruption as a calculation failure. A running simulator calculation may finish output during the 6-second grace; retain interrupted attempt metadata for the next Start, discard its result, and accept no new financial/strategy result after the barrier. Unvalidated/incomplete staging is not success.
3. At the grace limit, close the parent lifetime pipe/terminate only the owned simulator child; use the existing 2-second terminate and 2-second kill waits and up-to-3-second handoff/join confirmation. No process-name scan or unrelated PID termination. A manual/synthetic child owned by the shared coordinator is outside simulator-only Stop and must keep running.
4. Mark stopped only when no simulator-owned calculation/commit is active and its queued attempts are released. Do not wait for a trade's horizon, source freshness or an unavailable exit price. Pending plans remain saved for later Start. If ownership/death cannot be confirmed, remain stopping with `cleanup_unconfirmed`, no false success; repeated Stop/status reads refer to the same transition.

Start from stopped re-admits unprocessed strategy/saved-plan work under C3. The stopped interval is ordinary unprocessed time, not a reset/backfill before the original boundary. At an overdue exit, C3's available-entry reconciliation/sealing/original-close rules apply; no sealed leg or exited plan reopens.

#### Hades process shutdown

The private-token launcher Stop and lifespan shutdown affect the **owned mode process**, including the coordinator and its owned children. They preserve the durable simulator intent if it was running/paused; impose a runtime quiescing/commit barrier and use the same owned-child cleanup discipline. The next user-launched process can recover that running/paused intent. If simulator Stop was already stopping/stopped, preserve that intent and finalize stopped rather than resuming.

Acquire mode ownership before Store construction/migrations or evidence writes, with safe lifetime transfer/reuse. CLI-only `--runtime-root` scopes launcher/server/child/Store/locks/control/log/status paths consistently, retaining existing defaults. No browser request selects a root.

Keep mode launcher lock and mode runtime lock, bind to loopback with one server worker, preserve token-matched control-record cleanup and fail closed on stale/malformed/unowned records. Reuse the existing `/api/shutdown` private-token path; new browser simulator controls do not inherit that token. The 20-second launcher confirmation budget accommodates the cleanup path; a timeout remains “shutdown not yet confirmed,” not authority to kill another process.

Owned simulation workers must not outlive their calculation owner. The parent-held pipe/EOF pattern, explicit owned-child termination and direct bounded result pipe protect calculation lifetime. A child computes reference results; only the owning coordinator may accept newly delivered validated output and post financial changes. Parent death/EOF cannot independently create a fill.

Run the server and workers through the intended dashboard environment's absolute interpreter. Preserve CLI/mode/hidden-worker conventions. Verify actual child interpreter, ownership and lifecycle in isolated process tests.

#### Ordinary restart after interruption

After acquiring exclusive mode ownership and loading valid storage, report runtime recovering. Reconcile C3 activation projections, interrupt abandoned and legacy held **attempts**, validate current-session child ownership, then enable only the saved control state's permitted work. No accepted financial result is recalculated or rechecked against old candles.

- Saved running: automatically recover same portfolio and C3 catch-up when runtime is ready; stale sources leave work pending with warnings, not a new portfolio or a failed control state.
- Saved paused: remain paused for capture, recover saved buys/exits/valuation/source checks; unresolved strategy work waits for explicit Resume.
- Saved stopping: finish cleanup/recovery and durable transition to stopped; no automatic capture or saved fills during that reconciliation.
- Saved stopped/not_started: keep processing disabled until explicit Start. Do not manufacture a missing first boundary during a GET/startup probe.

No live process can execute while the machine sleeps/powers off. Next ordinary launch follows these rules using current local data. C8-EXT04 defers Windows scheduled tasks/services/startup-at-login; C8-EXT03 defers advanced manual recovery tools and grants no force-unlock/arbitrary-PID authority; ordinary parent lifetime, interruption safety and duplicate-free catch-up are core.

### C4.6. Inputs, output/persistence fields and UI observations

These are semantic fields; C6 defines the public interface. IDs are opaque; revisions/counts integers, flags booleans, dates ISO UTC dates, instants aware ISO UTC with actual precision, display Asia/Kuala_Lumpur (UTC+08:00). Monetary/quantity/source values retain C1/C2 units and serialization.

| Field/group | Meaning / persistence obligation |
| --- | --- |
| Stable identity | Mode and Simulation label, active portfolio ID, original `started_at`, `first_eligible_strategy_day`, immutable policy/plan/accounting/mark/progress version references. Never change them merely to pause/resume/restart. |
| Durable control | `control_state`, `control_revision`, `lifecycle_version = c4.capture-pause.v1`, accepted command key/target/result, transition UTC times, pause-interval start/end, stop request/completion. Stopping→stopped is durable; failed/unconfirmed cleanup has no invented completion time. |
| Runtime evidence | Current mode-owned process/session, `process_online`, runtime phase, active simulator-owned attempt, cleanup progress/error. Session ownership/readiness is re-established on each launch, not restored as live from a backup. Do not expose private tokens in these fields. |
| Effective permits | Capture, saved buys, exits/sealing, valuation and source rechecks, derived from durable state plus runtime readiness/barriers. A paused state can have a running saved-leg job; a running state can have stale sources. |
| Work/progress | C3 oldest unprocessed day, interrupted attempt history and paused/stopped unresolved work, source retry and saved-plan/exit counts, next run per allowed work class. While capture is paused, its effective next execution time is null with “Resume required”; retain its original durable due time for backlog/age display. |
| Display/error | Required continuation/catch-up notice, accepted versus completed Stop, state/target/revision conflict, setup/storage/ownership/cleanup error and recovery action. Source warning/mark date/partial coverage remain independent C2 fields, never hidden by Paused/Stopped. |

Representative paused-state fragment, now using C6 public identity/label and nested permit names (C6 supplies the common envelope):

```json
{
  "mode": "real",
  "simulation_label": "Simulation",
  "portfolio_id": "11111111111141118111111111111111",
  "lifecycle_version": "c4.capture-pause.v1",
  "control_state": "paused",
  "control_revision": 4,
  "process_online": true,
  "runtime_phase": "ready",
  "started_at": "2026-11-25T12:30:00Z",
  "first_eligible_strategy_day": "2026-11-25",
  "effective_permits": {
    "capture": false,
    "saved_buys": true,
    "exits": true,
    "valuation": true,
    "source_rechecks": true
  },
  "notice": "Existing plans continue while paused. New signals catch up on resume."
}
```

C5 places this single control policy alongside fixed financial/source descriptions and one editable calculation timeout. Its saves never imply Start/Resume/Stop; existing pending/running attempt snapshots persist. No editable fee/capital/precision/pause mode is added. C6 must keep command acknowledgement and observed state separate, preserve focused controls and filters during polling, announce changes without stealing focus, and make source/cleanup/connection errors readable. Stop confirmation must not be inferred from a browser timeout. Closing a tab, CSRF cookie expiry or reopening a page performs no implicit control mutation; reload obtains the new session's CSRF context and current state.

SQLite-only backup includes the durable control/progress records. Ordinary restart re-establishes locks, process sessions and fresh secrets with no old-session claim. There is no full-runtime restoration utility.

### C4.7. Dated observable scenarios

#### C4-EX01 — First setup/start and repeated Start

At `2026-11-25T12:30:00Z` (20:30 UTC+08), first successful Start atomically creates portfolio A, running state and first eligible day 25. Missing candles/no active shortlist show warnings but do not postpone this boundary. Day 25 first completes at `2026-11-26T00:00:00Z`. Duplicate/concurrent Starts converge on A with unchanged original start/day; a failed storage/configuration validation commits no first start. Refreshing a setup page creates nothing.

#### C4-EX02 — Pause versus an in-flight strategy result

Day-25 evaluation starts `2026-11-26T00:00:00Z`; Pause commits at 00:00:05, and output validates at 00:01:00. State is paused immediately after its durable barrier; output is discarded with no new lot or strategy success checkpoint. A transaction already committed before 00:00:05 remains accepted and its saved plan continues. An allowed saved buy/exit finishing after Pause can commit once with C1/C3 checks. No producer code was executed for this scenario.

#### C4-EX03 — Paused open TWAP near original exit

Use C3's candidate with scheduled opens November 27/28/29 and exit **2026-12-06 close**. First two allocations fill at 10 and 20; the third is missing. Pause at `2026-12-06T23:50:00Z`. At `2026-12-07T00:00:00Z` (08:00 UTC+08), the exit is due and close 16 exists. While still paused, C3 seals the missing leg and sells acquired `4.99999999999999999995` units: gross proceeds `79.999999999999999999`, entry fees `0.066666666666666666`, sell fee `0.08`, net `13.186666666666666667`. No third-leg fee or shifted exit. If exit price is missing, retain open quantity/pending original exit and sealed entries; valuation/warnings continue and no sell fee is invented.

#### C4-EX04 — Resume across rollover and removal while paused

Last resolved strategy day is December 5; Pause spans EX03 until `2026-12-08T00:10:00Z`. Resume keeps A/start day and catches up completed **December 6, 7** for unchanged eligible published parameters. A parameter removed on December 7 cannot create a lot from its unresolved December-6 work; record C3's removal disposition. Its previously captured plan still finished while paused. A newly activated uncaptured candidate is new capture, not captured until Resume; no parent-basket exception bypasses Pause.

#### C4-EX05 — Browser closed/reopened

Close the tab at `2026-11-26T02:00:00Z`; running app/control processing continues at C3 cadence. Reopen at 06:00 and GET state; no start/resume/reset occurs. If control was paused, it is still paused, with saved-plan progress visible. If the process is offline, display connection failure/last-known state rather than claiming Stop completed or valuing missing exposure as zero.

#### C4-EX06 — Simulator graceful Stop during a job

From running revision 7, Stop at `2026-11-26T02:00:00Z` commits stopping revision 8 and bars later financial acceptance. An active calculation can finish its owned output in the grace; otherwise it is interrupted/cleaned up under owned limits. After confirmed simulator quiescence, state becomes stopped revision 9, without deleting pending work/closing positions. Start at 03:00 with the current portfolio/revision moves to running revision 10 and recovers once. Replaying the original Stop key returns its revision-8 acceptance plus current revision-10 state; it **does not Stop again**. A new stale state-changing request is rejected. Manual/synthetic work remains outside simulator-only Stop.

#### C4-EX07 — Graceful process shutdown and ordinary relaunch

With saved running intent, the owner invokes the mode's private-token process shutdown at `2026-11-26T04:00:00Z`. Runtime quiesces, guards commits and cleans only its owned children; actual process exit is confirmed separately. Relaunch at `2026-11-27T01:00:00Z` recovers running A and day-26 work under C3. With saved paused intent, relaunch remains capture-paused while saved plans/source/valuation resume. Browser closure is never this shutdown operation; no tokens are exported or process-name kills used.

#### C4-EX08 — Unexpected interruption and stale data

Power/process loss on November 26 prevents execution; restart `2026-11-29T03:00:00Z`, saved running intent, last resolved day 25. Recover abandoned attempts and unprocessed days 26–28 using current local data. If inputs are still stale/missing, show “Running — waiting for candles” and C3 retry/backoff/C2 coverage. Do not reset the first day, advance success or duplicate fees. Saved paused intent remains paused; the same source problem does not silently resume capture.

#### C4-EX09 — Interrupted Stop and unconfirmed cleanup

Explicit simulator Stop persisted stopping revision 8, then process dies before stopped is confirmed. Next launch reconciles ownership/attempts and finalizes stopped; it does not auto-run merely because no child is now active. While a live process cannot confirm owned-child cleanup, state remains stopping with a reason, and Start/Resume are unavailable. Source staleness alone does not prevent a safe quiescent Stop from completing.

#### C4-EX10 — Control write failure and competing commands

Pause cannot acquire/commit the Store writer: report retryable control-write failure and keep prior durable state; do not display successful Pause. For a commit-before-HTTP-timeout, same-key replay recovers the receipt. Conflicting same-key commands and stale state-changing revisions mutate nothing. A delayed first-Start request cannot restart a stopped or paused existing portfolio. Stop/Pause racing a financial commit are ordered by the writer barrier, not by browser click time.

#### C4-EX11 — Security and instance ownership

A cross-origin/missing-CSRF browser mutation, mismatched mode/portfolio target, invalid input or unowned process command is rejected without state/progress/fee change. Demo controls cannot mutate real-mode simulation or terminate another mode's server; duplicate same-mode app startup fails ownership acquisition instead of creating another coordinator. A new simulation worker loses its parent pipe: it exits without ledger authority, and incomplete output never becomes a fill. These are required future negative/integration checks, not passed checks from this preparation.

## C5 — Settings and policy

### C5.2. Confirmed constraints versus selected technical defaults

**User-confirmed:** exactly five apps; every producer-selected signal from full published identities with producer suppression; independent overlapping lots; 100 USDT per asset/distinct signal split across installments; unlimited capital and separately funded 0.1% executed-volume fees; zero slippage/all other costs zero. Perpetuals use simple price exposure. Preserve each producer's reference timing, completed-day freshness, C3 post-start catch-up and processed results. Removal stops new lots while saved plans finish; identical events/jobs/retries do not duplicate money. Keep original exits/partial-entry handling, legacy semantics, mode/source isolation and the Simulation label. Automatic noninteractive acquisition is C8-EXT01.

**Selected technical defaults**, not newly user-confirmed preferences:

| ID | Exact selection and reason |
| --- | --- |
| C5-D01 — fixed policy identity | `policy_version = sim-policy.v1`, immutable per mode/portfolio, with `accounting_version = c1.decimal.v1` and allocation basis `per_asset_per_signal_split_installments`. Save the complete policy payload, not merely current UI defaults. A version is an interpretation/compatibility identifier, not permission to edit economics. |
| C5-D02 — minimal editable operation | Expose only `calculation_timeout_seconds`, strict integer **1–900**, default **600**, shared by simulation calculation attempts for all five apps within the selected mode. This gives bounded-job recovery a useful existing limit without inventing financial knobs. It does not edit the legacy live/synthetic coordinator's configuration. |
| C5-D03 — effect boundary | Freeze timeout plus `operational_revision` when each physical simulation calculation attempt is durably **admitted to the bounded queue**, before `pending`. An edit affects attempts admitted after its commit, including later retries; an already pending/running attempt retains its snapshot. Never reset backoff or cancel a job because a setting changed. |
| C5-D04 — separate versions | One mode-scoped simulation operational settings record; derived default revision **0** until a write. First successful settings save or first Start materializes revision **1**; later effective value changes increment by one. Use Store CAS and replay-safe settings receipts, independently of C4 control revision, publication activation revision, manual sizing version and lot basis revision. |
| C5-D05 — source exposure | Configured bindings are read-only; no browser path editor or relocation workflow. Changed launch binding cannot silently remap existing saved plans or admissions. Previously recorded alias metadata remains readable only; no new restore aliases are created. |
| C5-D06 — placement | One Simulation Settings view: fixed-policy summary, calculation-timeout form, source/publication status and market updater status. Reuse C4 Start/Pause/Resume/Stop in the existing simulation control/health area. Research publication and legacy manual sizing stay in their own workflows, with links from settings. No second pause, reset, capital or approval control. |

### C5.3. Field inventory and exact boundaries

Names below describe logical contract fields. `RO` = read-only description; `edit` = the one simulation operational edit. Decimal policy values are canonical C1 JSON strings; counts/seconds/revisions are integers. Validation is authoritative on the server, not just HTML constraints. “Now” means the successful Store commit in aware UTC; show time in Asia/Kuala_Lumpur (UTC+08) without changing UTC strategy dates.

| Name / meaning, type and unit | Default / confirmed value | Validation | Access | Effective time | Existing-plan impact | Persistence / version | UI placement |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `mode`, `simulation_label` — runtime scope and display strings | `demo` or internal `real`; actual-data label **Simulation — actual data**, demo label **Simulation — demo** | Server-owned mode; reject cross-mode/unknown targets | RO | Selected owned runtime; never switched by a settings save | No plan/ledger copied across modes | Every policy/settings/receipt/plan/export scoped to mode | Persistent banner and Settings |
| `policy_version`, `accounting_version`, `allocation_basis` — interpretation strings | `sim-policy.v1`, `c1.decimal.v1`, `per_asset_per_signal_split_installments` | Exact supported versions/payload; unknown/conflicting version is configuration error | RO | Freeze at first Start; copy/reference on each capture | Remain with saved plans/fills | Immutable policy record and complete plan snapshot | Fixed-policy summary/details |
| `allocation_usdt_per_asset_signal` — decimal buy notional | `"100"` USDT, split across N producer-planned installments | C1 allocation sum exactly 100, positive legs, deterministic final remainder | RO | At plan capture | Saved allocations unchanged | Policy + per-asset plan/leg texts | Fixed-policy summary; plan details |
| `capital_model`, `fee_funding` — enum descriptions | Unlimited; executed fees funded separately | No starting cash/balance/insufficient-cash option | RO | Every new fill under saved policy | No repricing or cash constraint | Policy; C1 executed funding postings | Fixed-policy summary/funding details |
| `transaction_fee_rate`, `slippage`, `other_costs` — decimal rates/descriptions | `"0.001"` buy/sell executed volume; zero slippage, all other costs zero | Exact saved values; per-fill C1 monetary rounding; no fee on unfilled allocation | RO | Each execution from its saved policy | Paid fees/results never recalculated | Policy + linked fill/fee/funding evidence | Fixed-policy summary/fee breakdown |
| `application_scope`, `signal_selection` — app IDs/selection rule | SpikeScope, Low Volatility, Dip, Crash TWAP; producer-selected occurrences only | Full producer identity/methodology; no Fair Value, synthetic universe or internally suppressed trade | RO | Eligible published membership under C3 | No merging overlapping lots | Policy scope + plan app/identity/provenance | Summary; publication status |
| `market_model`, `instrument_source` — market/venue/quote strings | Spike/Dip/Crash/Low Volatility perpetual simple price exposure; legacy Low Volatility Spot lots retain their binding; USDT quote | Preserve declared venue/instrument; no leverage/margin/funding/liquidation or cross-market substitution | RO | Freeze source at membership baseline/capture | Original binding remains authoritative | Policy model + source registry/plan binding | Sources and plan details |
| `entry_exit_method` — producer rule and scheduled dates | Producer-specific references; Crash activation=max(breadth,retest), delay ≥1 day, exit horizon from final scheduled slice | Exact complete parameters and adapter methodology; missing entry never shifts original exit; C3 seals missing entries at exit reconciliation | RO | Freeze at capture | Future fills/exits use saved plan even after removal | Methodology/parameter/plan schema version **1** in simulation namespace; saved dates/legs | Plan details; summary explanation |
| `mark_rule_version`, `mark_source` — valuation rule | `c2.daily-close.v1`; completed UTC daily close; Dip only complete 288-bar 5m-derived day | C2 source, eligibility, stale/error/coverage rules; no intraday or alternate-market fallback | RO | Current permitted mark assessment | Fill history unchanged; current valuation may update | Valuation/basis/version/source records | Fixed summary; health/coverage |
| `started_at`, `first_eligible_strategy_day` — timestamp/date | Null before first Start; first successful Start's UTC instant/date | C3/C4 once-only boundary; completed-day eligibility | RO | First Start transaction | Never reset by settings, publication, Resume or later Start | Portfolio/control/start records | Controls and settings details |
| `calculation_timeout_seconds` — elapsed child execution limit, integer seconds | **600** | Strict integer 1–900; reject bool, fractional number, string, null, NaN/Infinity, extra fields | **edit** | Next newly admitted simulation attempt after commit; starts counting at child launch, not queue wait | No financial/plan change; existing pending/running attempt retains timeout | Mode operational record, revisions/receipts; attempt stores value/revision | Operational form; attempt details |
| `operational_revision`, `updated_at` — concurrency integer/UTC timestamp | Derived **0**/null; persisted **1** on first save/Start | Nonnegative strict expected revision; persisted positive; server timestamp | RO; expected revision supplied on save | Store commit; no bump for persisted equal-value no-op/replay | Independent of policy/control/plan revisions | Current settings plus prior effective values referenced by attempts/receipts | Form version/conflict/details |
| `discovery_seconds`, `source_recheck_seconds`, `valuation_seconds`, `idle_recovery_seconds` — scheduler seconds | External sources: **60 / 60 / 300 / 5**, plus event wakes. Managed sources: completed-acquisition and basis-driven work, as C3/C8 specify | No editable cadence; not browser polling | RO | Runtime; coalesce ticks | No reference-date/financial shift | Scheduler version/current health, not user settings rows | Operational details/next due |
| `capacity`, `retry`, `output_limits`, `cleanup` — execution bounds | C3 1 slot/4 admitted/1 active per app; retry 5/15/60/300 then 900 seconds; source wait 60 external or next acquisition managed; output/log 32,000,000/512,000 bytes with existing clamps; C4 cleanup 6+2+2+3 seconds and 20-second confirmation ceiling | Existing bounded execution/ownership; timeout is not proof of stopped; SQLite busy 5 seconds | RO | C3/C4 admission/retry/stop boundaries | No forced closure or cancelled money | Attempts/progress/control receipts; versioned runtime constants | Operational/health details |
| `capture_control` — C4 commands/state | Start, one capture Pause, Resume, Stop; saved buys/exits/valuation/source checks continue while paused | C4 mode/target/replay/CAS/ownership rules; no alternate pause mode | Commands, **not a settings edit** | C4 writer barrier | Saved plan/economics unchanged; Resume/Start catches eligible backlog | Separate `control_revision`/receipts/state | Existing control/health area |
| `active_shortlists`, `activation_revision` — per-app published identity set/version | Whatever is normally published in this mode; none is valid empty setup | Existing full-identity review/provenance + C3 activation CAS/projection | Existing publish/remove actions; not free-form settings JSON | C3 committed activation/membership boundary | Removed identities cannot create new lots; saved plans finish | Immutable manifest/review + activation receipt/intervals/projection | Research publication; read-only Settings status/link |
| `research_annotations` — shortlist/reject/note/tag review state | Existing saved research state | Existing annotation edit-version validation | Existing Research edits | Annotation commit only | No activation, plan edit or removal by annotation alone | Existing annotation version, separate from publication | Research; explanatory link |
| `source_bindings` — source ID, canonical root, venue, market, instrument/quote, timeframe/derivation | Configured per-app sources; defaults per C2: `Strategies/data` perpetual, `Strategies/data/spot` Spot, Dip 5m, others 1d | Match owned configured binding to saved identity; no silent root/market/timeframe fallback | RO; no new path editor | Established baseline at first Start; runtime mismatch is explicit unavailable configuration | Existing lots retain old binding | Mode source registry/baseline and plan references; C7 inventory | Sources/details, with mismatch reason |
| `legacy.buy_notional`, `legacy.version` — decimal USDT per scheduled buy per instrument | Existing per-app amount; otherwise null/version 0 | Existing positive finite decimal string ≤100 characters; exact nonnegative integer version | Existing legacy manual edit only | New reviewed manual preview/record after save; stale preview must be refreshed | Old immutable snapshot unchanged; never controls Simulation | Existing tracker settings/snapshot/edit-version namespaces unchanged | Legacy manual configuration, clearly labeled |
| `market_updater` — execution status | Enabled for real launcher by default; disabled in demo/opt-out | Read-only actual claim/attempt/result/status, separate from freshness | RO | Service startup/daily schedule | No plan/policy change | C8 / mode-owned SQLite | Overview and Settings |

Other C1 precision/display constants are read-only contract details. Published strategy parameters (including research basket notional, overlap/fill-missing/return options) remain producer provenance and methodology; none silently changes the simulator's per-asset 100 USDT or fees. No fee/capital/currency/allocation/market/app enablement/source-path/timezone/reset option is added.

### C5.4. Inputs, versions, saves and unavailable outcomes

The one settings mutation accepts server-owned mode scope, `settings_request_key` (reuse `Id`: 1–160 characters, `[A-Za-z0-9_.:-]+`), strict nonnegative integer `expected_operational_revision`, and strict integer `calculation_timeout_seconds`. Do not accept policy fields, source paths, arbitrary app IDs, process commands, control state or alternate runtime targets. The following is an illustrative logical request, not a new endpoint:

```json
{
  "settings_request_key": "timeout-20261125-01",
  "expected_operational_revision": 3,
  "calculation_timeout_seconds": 300
}
```

All saves, no-ops and receipt lookups require the current session's ordinary browser authorization first: local Host, exact same Origin, matching mode CSRF cookie/header with constant-time comparison and the existing 100,000-byte mutation bound. Preserve `extra=forbid` and finite-input validation. `/api/shutdown`'s private launcher token never authorizes a browser settings save. Reads are read-only; refresh does not create a settings row, policy, portfolio, job or receipt. No user-controlled path/executable/PID, secret/token export or external network service is introduced.

Under a short Store writer transaction:

1. Resolve this runtime's mode-specific simulation settings, not `DemoSettings` or `tracker_settings`. Security/structural validation precedes lookup. Check an existing request-key receipt before a new write: exact normalized payload (including expected revision) replays the accepted receipt **and current values/revision**; same key with a different payload is a conflict. Do not reapply an old value after a newer edit.
2. For a fresh request, require `expected_operational_revision` to match current revision, even for an equal-value submission. A stale form is a conflict; return current value/revision for explicit review, preserve typed input and do not auto-overwrite/retry. This is settings CAS, distinct from C4's safe state-command no-op rule.
3. If settings are absent, materialize validated defaults/desired value at revision 1, even when saving 600. If persisted value equals the requested value, save the receipt but keep revision and `updated_at` unchanged. Otherwise store new value at revision+1 with actual aware UTC `updated_at` and receipt atomically. Retain prior effective values needed by receipts/attempt provenance; no poll-by-poll settings history.
4. First Start under C4 materializes defaults only if the row is still absent; it never overwrites a prior successful pre-start edit. Snapshot the fixed policy/source/publication baseline in the same first-Start boundary. A default settings save alone does not create portfolio identity or start time. A first-Start/save race is serialized: whichever writes first determines whether revision 0 remains valid. Settings save errors do not mutate C4 state.
5. Publish a settings/read revision notification after commit. Wake the existing scheduler only as a hint; retain existing due times/backoff, bounded queue and class permits. No financial transaction or strategy success checkpoint is caused by the save itself. GET/polling never repairs configuration or runs calculations.

Selected logical outcomes: validation failure (`invalid_settings`, including unknown/fixed fields) → **422**, no mutation; current-session/mode authorization failure → **403**, no mutation; stale revision/request-key mismatch → **409**, no mutation; transient Store busy/write failure → **503**, retryable with same key; corrupt/unsupported persisted settings/policy/source binding → explicit `configuration_unavailable` with reason and no success/default substitution. Prepared C6 selects `POST /api/portfolio/settings` with these exact inputs, receipt/replayed/current output and typed error envelope; readable unavailable configuration remains explicit and a blocked command returns 409. A lost HTTP response after commit is recovered by same-key replay; UI must not claim failure means rollback. No key/value “set anything” API is implied.

Before any persisted settings exist, a read may show validated default 600 with revision 0 and `persisted=false`. Once a row exists, unreadable/unsupported values are not replaced with 600. Deny new calculation admission that cannot obtain a valid settings snapshot; expose the configuration error. Already admitted attempts use their valid snapshot, and saved-plan processing that does not need a new calculation admission remains governed by C3/C4. Retain known portfolio results and C2 eligible last-known marks with honest health/error labels. Do not report a configuration error as no signal, a zero price or a successful empty portfolio.

### C5.5. Effective settings, immutable policy and saved plans

Settings may be saved before Start and while running, paused, stopping or stopped. Saving never starts/resumes/stops the simulator. C4's writer permits and runtime ownership still gate processing. On restart/restore use the persisted operational value, not the new process's default. Legacy manual and synthetic jobs continue using their existing configuration; a simulation timeout change cannot alter their jobs or capacity semantics.

Each newly **admitted attempt**, including retry/re-admission, records the settings revision, exact timeout, admission timestamp and ordinary C3 attempt/work identifiers. Durable logical backlog outside the four-request admission limit has no frozen timeout until admitted. Queue wait does not consume the child-execution timeout. Pending/running attempts keep the old limit even if execution starts after the edit. C4-pause-interrupted queued attempts release capacity; later re-admission creates a new physical attempt ID and gets the then-current revision, preserving the old interrupted attempt and its frozen settings, and discarded in-flight results retain their old attempt history. Restart re-admits unfinished work under the saved plan/policy using fresh attempt settings. New retries may use the latest timeout but retain work identity, attempt history and backoff; timeout changes do not permit replay of accepted outcomes or new event keys.

First Start saves one supported immutable policy version/payload. Every captured plan retains complete policy/accounting references and payload, simulation plan schema version 1, exact methodology/full parameters, original membership/shortlist provenance, source binding, occurrence/instrument identity, allocation texts and original entry/exit references/dates. Fills/fees/funding reference that plan/policy. Runtime operations never select money rules from the latest mutable settings or from the legacy manual amount. Operational revision is execution provenance, **not** part of C3 work/lot/leg uniqueness or financial policy identity.

If an already known policy version is encountered with a different payload, fail explicitly as incompatible/conflicting configuration; do not update it in place or invent another editable version. The current scope authorizes no alternate economic policy. A later explicitly authorized policy change would require a separately prepared compatible version, defined effective boundary and new-plan snapshot behavior; it cannot reprice old lots, fees, posted results or sealed entries. Version storage alone does not authorize that future feature.

Current permitted valuations may change under C2 as local prices arrive; processed indicators/fills remain recorded. Settings changes do not audit historical candles/hashes, revise past results, reconstruct data availability, reopen exited lots or reset the original start boundary. Reference dates retain source day/bar precision; processing/settings/admission times are actual aware UTC instants. Local UI time is UTC+08 display only.

### C5.6. Publication, annotations, source binding and legacy isolation

Use normal Research review/publication, including complete batch selection across pages; do not turn a settings app checkbox or annotation tag into an active shortlist. Publish/replacement/deactivation must join C3's activation receipt, membership diff, desired pointer and pending projection protocol. A successful manifest write alone does not authorize capture. Projection-pending/mismatched configuration bars new affected strategy admissions/capture as C3 specifies, while saved lots/valuation continue.

- A genuinely added full identity starts on publication's UTC date, clamped to the portfolio's first eligible day. Retained identities preserve their continuous interval/progress across publication revisions; identical membership does not reset dates or replay accepted work. A pending/running calculation retains its reviewed input/attempt, but ingestion must still check current membership and C4 permits.
- Removal/deactivation immediately denies new capture, including old output arriving afterward; unresolved scopes receive C3's explicit configuration disposition, never a fake no-signal success. Re-addition starts a new current-day interval with no inactive-period backfill. Annotations alone neither activate nor remove anything.
- Saved lots retain original allocations, sources, remaining slices and exit regardless of active membership, notes, changed timeout or app-level source warnings. Use C3 natural work/event/lot/leg uniqueness; publication/job/settings revisions are provenance, not new event identities. Exact repeats link/no-op as specified; a conflicting duplicate financial payload is an error without a second fill/fee/funding posting. No continual comparison of old source candles is introduced.

Source binding includes declared venue/market/instrument/quote, canonical configured root/source identity, timeframe and C2 derivation. Freeze the per-app source baseline at first Start and save the actual lot binding on capture; active publication does not rewrite it. Binding validation concerns declared identity/configuration, not fresh candles: a valid configured source with missing/stale prices does not block first Start or defer its boundary. On restart, a launch configuration that differs from the saved baseline must show `source_binding_mismatch` and block affected **new** strategy admission/capture until the intended configuration is restored; do not silently treat it as a new source for the same portfolio. Retain current results. Saved legs/marks read their saved binding only through the existing owned repository/transaction/connection-cleanup boundaries. If that source is inaccessible or mismatched, affected operations stay unavailable/pending with their original references; do not borrow another app's root or venue. Other valid apps/sources continue. No browser relocation, arbitrary SQL/file access or global shared connection is added. Historical aliases are compatibility-only; the approved Low Volatility Futures migration preserves existing Spot lots while updating the app baseline for new Futures captures.

Legacy manual settings remain per app and mode, using `per_scheduled_buy_per_instrument`. A saved manual record keeps its exact amount/configuration snapshot; later settings changes affect only newly reviewed manual captures. Stale manual previews must be refreshed through existing validation, and manual event edit versions remain separate. Null-sized reference-only records stay null; missing prices/quantities/fees are never inferred into economic fills. Existing intentional duplicate manual captures remain legacy behavior, separate from automatic simulator deduplication. Demo-only synthetic groups/config versions likewise do not define actual-data policy or publish research selections.

### C5.7. Concrete acceptance examples

These scenarios define regression expectations; see the verification record for actual tests.

#### C5-EX01 — Read-only confirmed policy

Settings shows 100 USDT total per asset/signal, separately funded 0.1% executed-volume fees, unlimited capital and zero slippage. For three installments C1 allocations are `33.333333333333333333`, `33.333333333333333333`, `33.333333333333333334`. A submission containing `transaction_fee_rate="0"` or allocation 200 is rejected as a fixed/unknown field; no policy/version/plan is changed. There is no editable cash balance.

#### C5-EX02 — Valid operational edit and exact future boundary

In actual-data Simulation, persisted revision 3 has timeout 600. SpikeScope attempt A is admitted at `2026-11-25T12:29:59Z` (20:29:59 UTC+08), pending with 600. At `12:30:00Z`, the request in C5.4 saves 300 as revision 4. A starts at `12:30:05Z` and retains **600 seconds from child launch**; no cancellation occurs. Dip attempt B admitted at `12:30:01Z` uses 300/revision 4 and waits for the shared calculation slot. An old saved TWAP still uses its original 100 USDT/fees/dates. Demo and legacy manual jobs/amounts are unchanged. Saving while paused/stopped changes the next permitted admission but performs no Resume/Start.

#### C5-EX03 — Invalid values and unavailable settings

Reject `0`, `901`, `true`, `300.5`, `"300"`, null and unknown fields before any receipt/revision write; integer 1 and 900 are valid boundaries. Malformed/nonfinite JSON is invalid. If the Store writer is busy, show retryable save failure/current last-known view and do not claim a saved revision. Corrupt persisted timeout/policy cannot silently fall back to 600 or mutate first-start/control state; report configuration unavailable, retaining existing results.

#### C5-EX04 — Concurrent edit, no-op and repeated submission

Two tabs read revision 4/value 300. X saves 450 with key X/expected 4 → revision 5. Y saves 200 with fresh key Y/expected 4 → 409 with current 450/revision 5, no write. A new equal-value 450 save with expected 5 records a receipt but remains revision 5; an equal-value save with stale expected 4 conflicts. If a later edit reaches revision 6/value 200, replay of X's exact request returns X's accepted revision 5 plus **current 6/value 200**; it does not restore 450. Reusing X with a different value conflicts.

#### C5-EX05 — Removal during open Crash TWAP

Candidate activation is November 25, delay 1, three slice opens November 26/27/28 and exit horizon 8 days from final slice → original exit close December 6, available after `2026-12-07T00:00:00Z` (08:00 UTC+08). Remove the full identity November 27 at 12:00Z after two fills. No new lot may capture after removal, even from already running output. Slice 3 and the original exit remain due under the saved plan; an annotation change or timeout edit cannot cancel them. If slice 3 remains missing at exit reconciliation, C3 seals it unfilled and sells only acquired quantity when the original exit price exists; unspent allocation has no fee and is never filled later. Capture Pause also leaves this saved-plan processing enabled; Stop waits for later Start without shifting dates.

#### C5-EX06 — Legacy manual sizing stays per installment

A legacy manual setting of `"40"` USDT and three scheduled buys for one instrument means recommended total **120 USDT**, not 40 split three ways. Save a new legacy amount `"60"` with its current manual settings version: a newly reviewed manual record recommends **180 USDT**, while the old record remains 120 with its old snapshot. A simulator plan for three installments remains **100 USDT total**. Null-sized manual records remain null; old manual actions do not become fills. Automatic simulator dedup does not erase intentional legacy duplicate records.

#### C5-EX07 — Publication and identical occurrence

First Start is November 25. Add full identity P on November 26 at 14:00Z (22:00 UTC+08): its first eligible day is November 26, evaluated only after completion. Editing research notes before publication does not add P. Republishing a new manifest retaining P keeps its interval/progress; the same producer event/instrument links to the same lot with no second allocation, fill, fee or funding. Remove/re-add P on November 28: unprocessed inactive days are not backfilled, and a repeated previously captured event is still not a new lot. A genuinely distinct producer-selected occurrence may create an independent lot.

#### C5-EX08 — First save/Start, pending pause and source mismatch

Before persistence, GET shows 600/revision 0 and creates nothing. Save 300/expected 0 first → revision 1 with no portfolio; later Start keeps 300 and creates its own C4 start/control state. If Start materializes 600/revision 1 first, a stale settings save with expected 0 conflicts. A queued attempt released by capture Pause and re-admitted after an edit uses the new revision; discarded output retains only its old attempt metadata; a fresh attempt is required before acceptance. Restarting with another root never silently rebinds existing lots/new strategy work; show the mismatch and retain readable results/other sources. Updater execution status remains independent of candle freshness.

## C6 — Portfolio read models and interfaces

### C6.2. Confirmed policy and selected interface defaults

**Confirmed constraints:** five producer-selected apps/full identities; independent overlapping lots; fixed 100 USDT per asset/signal, split installments, separately funded executed fees of 0.1%, unlimited capital, zero other costs and simple perpetual price exposure. Use C1 decimals, C2 daily marks/coverage, C3 post-start work/identities/immutable original exits, C4 lifecycle permits and C5 fixed policy/one editable timeout. Keep processed results, legacy records, source/market/mode isolation and Research workflows. Actual-data results are **Simulation**, never exchange execution, cash/equity or a compounded portfolio return.

**Selected technical defaults**, not new user-confirmed policy:

| ID | Exact choice / reason |
| --- | --- |
| C6-D01 — everyday views | Portfolio Overview, Positions, Activity and Settings; secondary Signals and Legacy / Testing destinations. Server-rendered Jinja pages plus scoped JSON reads/DOM updates fit the existing app; no framework replacement. |
| C6-D02 — row/count unit | Positions contains **one independent asset lot per row**, including pending-entry and terminal unfilled lots. All apps have a basket/source-occurrence wrapper; ordinary single-asset signals have one member, Crash may have several. Never count a basket, symbol, slice or job as a lot. |
| C6-D03 — query bounds | Page **1**, page size **20**, allowed sizes **1–50**; one allowlisted sort, stable ID tie-break. Clamp a valid too-large page to the last page and report the actual page; empty results have page/pages=1. Strictly reject invalid filters instead of silently showing another scope. |
| C6-D04 — date meaning | Overview/Positions dates select a **signal-date cohort in UTC**, inclusive at both dates; totals show those lots' current lifetime results, not period cash flows or historical marks. Activity defaults to actual processed UTC date, with explicit optional reference-date basis. |
| C6-D05 — revisions | A mode Store `state_revision` changes with committed relevant state; a read token also includes current runtime session/phase revision and completed UTC day. Snapshot reads and optional expected-token checks prevent silently mixing changed pages. No historical snapshot archive is added. |
| C6-D06 — polling | Visible-tab revision poll every **3 seconds** while admitted/running/stopping/recovering work is active; otherwise **30 seconds**. Read timeout **10 seconds**; failure delay `min(120, base × 2^failures)` seconds, resetting on success. Hidden tabs/user-disabled polling stop requests; background simulation continues. |
| C6-D07 — export bounds | CSV/JSON exports include **all filtered rows**, independent of UI pagination, up to **10,000 data rows** and **32,000,000 encoded UTF-8 bytes**. Over either limit: 413, no partial file. Diagnostic lists may be bounded only with explicit omitted counts, never financial totals. |
| C6-D08 — display | C1 formatting: money 2 decimals half-even with signed `<0.01` for tiny nonzero amounts, prices 12 significant digits, quantities 8; full canonical texts in details/JSON. UTC dates stay dates; actual instants display Asia/Kuala_Lumpur, UTC+08, with UTC available. No aggregate trade-return percentage is shown. |

### C6.3. Identity links and separate position/plan states

Public IDs are opaque; routes validate their syntax and look up within the server-owned mode/portfolio. `portfolio_id` is a generated lowercase UUID4 hex string (32 characters). Content-key IDs below are lowercase SHA-256 hex (64 characters). Use C3's sorted compact canonical JSON/digest and producer-normalized complete parameter/instrument identities; do not re-round identity numbers for display. Preserve natural fields beside digests. The exact domain tags below fill C3's interface encoding handoff without changing its natural keys.

| Identity / link | Meaning and stable construction |
| --- | --- |
| `portfolio_id`, `mode` | One C4 portfolio in this mode; original start survives Resume/Start/restart. Every row/export/control is scoped to both. No request chooses another runtime directory or copies data across modes. |
| `basket_event_id` | Digest domain `sim-basket-v1` plus portfolio/mode/app/methodology/full parameter/canonical source occurrence from C3. Crash uses its parent crash event within that full parameter; selected candidates are member lots. A coincident event under another parameter is another basket. |
| `source_occurrence` | Saved producer occurrence ID/natural fields and precision, linked to the basket. Each lot additionally saves `signal_reference_date`: Spike selected target-hit day, Low Volatility selected day, Dip selected event day, Crash **candidate activation day**. Crash parent date is separate evidence and never a simulator age gate. |
| `lot_id`, `plan_id` | Lot digest domain `sim-lot-v1` plus C3 basket natural fields and exact venue/market/symbol/quote instrument key. One immutable plan per lot: plan digest domain `sim-plan-v1` plus `lot_id`. Neither includes job/publication/settings revision/path/processing time. Save simulation `plan_schema_version=1`, allocations, original references/dates and full methodology/parameters. |
| `leg_id` | C3 digest of `sim-leg-v1, lot_id, buy, saved sequence`, or `sim-leg-v1, lot_id, sell, 0`. Preserve producer's saved buy ordering; the single full acquired-quantity exit uses sell sequence 0. No new partial-sale interface. |
| `fill_id` | Digest domain `sim-fill-v1` plus `leg_id`; one accepted fill per leg. Fee/funding references are fill-linked per C1. A fill refers to basket/lot/plan/policy/source and actual attempt evidence; retries never manufacture another ID for it. |
| `policy_ref`, `source_binding_id` | Policy reference is `(mode, portfolio_id, policy_version=sim-policy.v1)` with complete immutable payload/accounting version. Source binding ID resolves to saved declared venue/market/instrument/quote/canonical root/timeframe/derivation, through an owned repository; never a client-supplied file path. |
| `attempt_id`, `work_key`, `activity_id` | Use UUID4 hex for C3 attempt IDs, separate from deterministic logical work keys. `activity_id` is a mode-local UUID4 hex per durable transition, with a unique origin transition reference so replay does not duplicate activity. Attempt transition rows (`kind=attempt`) carry applied timeout/operational revision, requested/admitted/started/ended times (null until reached), work scope and available result/no-signal/unavailable counts; they are provenance, not another lot. |

Every basket detail returns its total member count plus a link to filtered/paginated Positions; do not inline an unbounded candidate list. Filtering members gives `matching_lot_count` alongside `basket_member_count_total`, never a misleading full-basket subtotal. Lot detail links to basket, read-only saved source evidence, plan/legs/fills, policy and paginated Activity. Full parameter/source evidence is available in drill-down/export, not repeated in every compact row.

| `position_state` | Quantity/result criterion | Plan/step presentation |
| --- | --- | --- |
| `pending_entry` | No acquired quantity; entries not terminally sealed | Show planned allocation and next entry/work reason. Zero executed cost/fees, no priced trade return. |
| `open` | `remaining_quantity > 0` | May be partly/fully entered, waiting for later slices/horizon, retrying or waiting for exit price. Remains open while an original exit price is missing. |
| `closed` | A real saved exit fill has closed all acquired quantity | May retain sealed `unfilled_at_exit` entries/unspent allocation. Show one closed position, executed realized result and no pending buy. Do not also call it a failed/open trade because entries were incomplete. |
| `unfilled` | C3 exit disposition `completed_no_exposure`, no quantity ever acquired | Terminal plan with no sell/fill/fee/funding; label “Completed without entry”; not a closed executed trade or 0% return. |

Separate `entry_progress` counts: `scheduled_buy_count = filled_buy_count + pending_buy_count + sealed_buy_count`; terminal sealing counts as sealed, not pending/failed. A planned leg exposes `leg_status = planned | filled | unfilled_at_exit | completed_no_exposure` plus separate C3 work/attempt state, reason and next retry. `completed_no_exposure` applies only to the zero-quantity exit. `next_step` is null when no unresolved leg remains; otherwise carries leg/side, original reference date/precision, work state, blocking reason, durable due time and effective next execution time (null with Resume/Start required when barred). Pause/Stop is a portfolio control state, never a position-state rewrite. C2 `price_state`/`evaluation_state` and source-health axes remain independent.

### C6.4. Metric dictionary and price coverage

All sums use C1 authoritative postings and widened exact Decimal addition, not UI-rounded amounts. Aggregates cover **all matching lots**, not only the current page. An unfiltered Overview is the whole portfolio; filtered Overview/Positions display a visible scope description and normalized filters. Cohort totals include all lifetime executions/current permitted valuations of those selected lots, even when a fill occurred outside the selected signal-date range. Global controls/health are labeled global rather than filtered financial totals.

| Field / visible label | Unit, counting scope and exact definition |
| --- | --- |
| `basket_event_count` / Signal events | Count distinct `basket_event_id` represented by matching captured lots. Not producer NO BUY evaluations, slices, symbols or attempts. |
| `captured_lot_count`, `pending_entry_lot_count`, `open_exposure_lot_count`, `closed_lot_count`, `unfilled_lot_count` | Integer lots. The last four partition captured lots; only `open` is C2's N. Closed counts require actual exit fills; empty completed plans are separate. |
| `planned_buy_allocation_usdt` / Planned buy allocation | Sum saved **100 USDT per matching lot**, including closed/unfilled history. Basket amounts sum member allocations; no shared 100 USDT basket budget. |
| `open_planned_buy_allocation_usdt` / Open-lot allocation | Saved planned allocation of matching lots with remaining quantity >0; not current market exposure, cost or funding. Pending-entry allocation is shown separately, not hidden in this label. |
| `filled_buy_notional_usdt` / Executed buys | Cumulative executed buy allocations B across matching lots. `unspent_allocation_usdt = planned − filled`; includes still-pending and permanently sealed unspent amounts. |
| `pending_buy_allocation_usdt`, `sealed_unspent_allocation_usdt` | Saved allocations of unresolved buy legs versus sealed unfilled buy legs. Their sum equals unspent allocation. No fees/funding arise merely from planned/pending/sealed amounts. |
| `acquired_quantity`, `closed_quantity`, `remaining_quantity`, `effective_entry_price` | Lot-only base-asset units and USDT/base-unit price. Q and Q−C are exact saved sums; effective entry is 50-digit B/Q, null if Q=0. Never sum quantities of unlike instruments or average entry prices across lots. |
| `remaining_buy_cost_usdt` / Open buy cost | Executed cost basis still assigned to remaining quantity; “deployed cost” means this field, never planned amount or market value. `realized_buy_cost_usdt` is cost assigned to executed closures; together they equal B. |
| `sell_proceeds_usdt` | Cumulative posted gross executed sale proceeds S; zero before any sale. A pending exit is not proceeds. |
| `marked_value_usdt` / Current exposure | Full C2 marked value of remaining acquired quantity, in USDT; null if any required lot is unpriced. `priced_marked_value_usdt` is the explicitly named priced subset, not a substitute full exposure. |
| `entry_fees_usdt`, `exit_fees_usdt`, `executed_fees_usdt` / Paid fees | Exact posted buys/sells; executed total = entry + exit. Realized/remaining paid entry-fee attribution conserves entry fees. No future sell fee, sealed-entry fee or extra deduction for funding. |
| `buy_notional_funding_usdt`, `fee_funding_usdt`, `total_funding_usdt` / Cumulative simulated funding | Executed B, executed entry+exit fees, and their sum. Sale proceeds do **not** reduce cumulative funding. Unlimited capital has no account equity, initial cash, available balance or insufficient-cash condition. |
| `gross_realized_pnl_usdt`, `net_realized_pnl_usdt` | Gross = S − realized buy cost; net = gross − realized paid entry fees − executed exit fees. Known committed values remain visible even with missing open marks. An open unfilled exit creates no sale result. |
| `gross_unrealized_pnl_usdt`, `net_unrealized_pnl_usdt` | Gross = C1-rounded marked value − remaining buy cost; net = gross − remaining **paid** entry fees. Nullable under C2 coverage. No hypothetical exit fee. |
| `total_gross_pnl_usdt`, `total_net_pnl_usdt` | Gross realized + gross unrealized; net = total gross − **all executed fees once**. Same as realized net + unrealized net when fully valued. Null when K<N; never add percentages/individual strategy log returns or subtract funding again. |
| `gross_unrealized_pnl_priced_usdt`, `net_unrealized_pnl_priced_usdt` | Exact subtotal over usable open marks, including stale eligible marks. If N>0/K=0: null; if N=0: genuine zero open exposure. |
| `unpriced_remaining_buy_cost_usdt`, `unpriced_remaining_entry_fees_usdt`, `partial_net_pnl_usdt` | Known missing-price cost/paid entry fees remain numeric. Partial net exists **only for 0<K<N**: gross realized + priced gross unrealized − all executed fees. Label “Partial net — missing unpriced gross P&L”; it is not a full portfolio total. |

Retain C2 names exactly: `current_valued_lot_count + stale_valued_lot_count + unpriced_lot_count = open_exposure_lot_count (N)`; `K=current+stale`. `evaluation_error_lot_count` overlaps that partition. `price_coverage_ratio` is a 50-significant-digit half-even K/N decimal string when N>0, otherwise null; counts are authoritative. `valuation_complete=(K==N)`; `all_marks_current` is null for N=0, otherwise true only for complete current marks with no valuation errors. Every financial aggregate/export carries these counts/flags and C2 `valuation_state` precedence: empty/no_open_exposure; partial; unavailable/error with zero priced lots; error with all marks usable; stale; current. Source-health warnings remain separate even if all acquired exposure is priced.

N=0 gives genuine zero open exposure/unrealized components and null coverage ratio, with known realized results/fees intact. Pending plans alone do not create priced exposure. For N>0/K=0, full marked/unrealized/total P&L fields and priced subtotals are null; realized/cost/fees/funding remain known. Last-known eligible prices can retain numbers with stale/error labels; a newly changed quantity basis cannot inherit an old amount. No UI/API export calls unavailable P&L zero. Per-lot percentage returns are omitted in this minimal interface; no unexplained denominator is introduced.

### C6.5. Serialization, reads, filters, errors and revisions

#### Common read envelope

New JSON reads use `{read_schema_version, mode, simulation_label, portfolio_id, state_revision, read_token, assessment_at, expected_completed_candle_date, filters, data}`. `read_schema_version=1`; `simulation_label="Simulation"`; `mode=demo|real` with visible “Simulation — demo” or “Simulation — actual data”. Portfolio ID is null before first Start; revision/counts remain integers. All decimal monetary/quantity/price/ratio fields are C1 canonical fixed-point **strings**; unavailable is explicit null with state/reason. JSON numbers never contain NaN/Infinity. Instants use UTC `Z`, preserving actual precision up to microseconds; date-only/reference-bar fields retain `reference_precision` and optional source timestamps, never a fabricated fill instant. JSON fields/HTML text are escaped by the standard serializer/Jinja/DOM text APIs.

Every read assembles projections, counts, totals, rows and `state_revision` from one short SQLite read transaction. No candle scans, producer imports/calculations, backfill, file repair, settings default materialization, receipt creation or ledger/checkpoint write occurs on GET. Background C3 source/valuation checks supply persisted read evidence; GET may reinterpret saved freshness against actual UTC time without pretending a new source check succeeded. Independent source groups retain their own `source_checked_at`; do not claim a globally atomic market snapshot.

#### Query contract

| Endpoint scope / input | Meaning, validation and defaults |
| --- | --- |
| Overview and Positions shared lot filters | Optional `app_id` exact five IDs, `symbol` exact canonical stored symbol (trim/uppercase input), `market_type=spot\|perpetual`, `basket_event_id`, `lot_id`, `position_state=all\|pending_entry\|open\|closed\|unfilled` (default all), `price_state=all\|current\|stale\|missing\|not_required` (default all), `q` (trimmed, ≤100 characters, literal case-insensitive substring on symbol/readable parameter summary), `from`, `to`. Missing optional values mean all; unknown enum/extra/repeated keys are 422. A valid unknown symbol/ID filter returns an empty match, not another scope. |
| Overview/Positions `from`, `to` | ISO UTC calendar dates, inclusive on saved `signal_reference_date`; reject impossible/reversed dates. Labels say “Signal date (UTC)” and “Current lifetime results of matching lots”. They do not constrain `processed_at`, entry dates, later exits or mark dates. |
| Positions pagination/sort | `page` positive integer (default 1), `page_size` integer 1–50 (20), `sort=signal_date_desc\|symbol_asc\|next_due_asc\|net_pnl_desc` (default signal_date_desc). Tie-break `lot_id ASC`; null sort keys last in either direction. Financial sorting uses authoritative Decimal-compatible order, never string/float order; source dates use saved day, `next_due` original unresolved-leg reference order, and net sort uses full lot realized+unrealized, null for unpriced exposure. |
| Activity filters | Optional `app_id`, `symbol`, `lot_id`, `basket_event_id`, `attempt_id`; `kind=all\|capture\|fill\|attempt\|waiting\|retry\|recovery\|control\|settings\|publication` (all); `from`, `to`; `date_basis=processed\|reference` (processed); same page/page_size bounds. Rows without a lot/app/symbol do not match such a filter. No lot filter means mode-global control/settings/recovery rows remain eligible. |
| Activity dates/sort | Processed basis selects actual transition UTC date; reference basis selects `reference_date` (date-only evidence permitted). Null references do not match a bounded reference-date range. `sort=processed_desc\|reference_desc` (processed_desc); corresponding descending date/instant, null last, then processed time DESC and `activity_id ASC`. Never pretend a recovery/control time is a strategy reference tick. |
| Singleton reads/details | Settings, health, revision and exact lot/basket details accept only optional `expected_read_token`; no client mode/root. Malformed path ID →422; well-formed absent/other-mode detail →404 with no cross-mode disclosure. Basket members are fetched through Positions with its basket filter. |
| Scope/pagination response | Echo normalized `filters` and sort; `pagination={page,page_size,pages,total_matching,has_previous,has_next}`. `summary` is over all matching lots, independent of page. Display matching versus full-basket member counts explicitly. Detail links have validated IDs/URL encoding. |

All `from`/`to` inputs use strict ISO UTC dates and reject impossible/reversed ranges; a single bound is allowed. All new reads accept optional `expected_read_token` in addition to their listed filters. Omit default/empty query values in canonical browser URLs, preserve meaningful filters/sort/page for bookmarks, and reset page to 1 only on an explicit filter/sort change. Reload/back/forward restores scope. Unknown keys are rejected on new APIs; legacy APIs keep their current validation. Query integers arrive as decimal strings and must parse as bounded integral values; mutation integer JSON fields remain strict integers rejecting booleans/strings/fractions.

#### Revision and stale-read contract

`state_revision` is a durable mode-local monotonic integer, initially 0 before any relevant persisted state. Increment it **once per successful writer transaction with any changed visible state**, including financial/projection, control, settings, activation/progress, attempt/activity or persisted source-health/valuation changes; a transaction changing several groups still increments once; do not increment for GET, heartbeat or exact no-op/replay without changed visible state. Each Store read remains internally consistent even if a later commit occurs while its HTTP response is in flight.

Initialize a fresh process `runtime_session_id` on startup, not GET/restore. An in-memory `runtime_revision` changes for observed readiness/ownership/phase/cleanup changes not already represented durably; it excludes raw heartbeat time. `read_token` is SHA-256 of canonical JSON containing interface version, mode, runtime session ID, runtime revision, state revision and actual `expected_completed_candle_date`. Capture runtime/time context once per response. Thus midnight can change freshness/token without a ledger write; restart/restore cannot accidentally reuse a previously cached live token. `assessment_at`/countdowns do not force a new token each poll. These are invalidation tokens, not authorization or historical snapshot handles.

`GET /api/portfolio/revision` returns the common identity/time/revision fields plus effective active-work flag and control/runtime phase, without full rows/sums/source scans. When its token changes, reload the visible read model/health, not all hidden pages. `expected_read_token` is optional on reads/exports; when supplied and different from the captured current token, return 409 `read_revision_conflict` with the new token, no mixed page/file. No old snapshot is reconstructed. UI pins subsequent pagination to its token; on conflict fetch page 1 of the **same filters**, show “Portfolio changed; list refreshed”, preserving selection by ID when present. Separate endpoints may naturally represent different revisions; do not combine their financial numbers as one total unless tokens match. Financial cards/rows/summary use the same endpoint snapshot.

#### Endpoint inventory and security

| Method and path | Response / behavior |
| --- | --- |
| GET `/portfolio`, `/portfolio/overview` | Same Overview page; `/portfolio` is canonical home. |
| GET `/portfolio/positions`, `/portfolio/activity`, `/portfolio/settings` | Page shells/initial read model, ordinary mode-CSRF context for forms. |
| GET `/portfolio/positions/{lot_id}`, `/portfolio/baskets/{basket_event_id}` | Lot/plan/fill detail or basket summary with member-page link; no mutation on viewing. |
| GET `/api/portfolio/overview`, `/api/portfolio/positions` | Common envelope; overview `data={summary,app_attribution,control,health_summary}`, positions `data={rows,summary,pagination}`. At most five app-attribution rows; filtered totals use identical lot predicates. |
| GET `/api/portfolio/positions/{lot_id}`, `/api/portfolio/baskets/{basket_event_id}` | Saved identity/plan/legs/fills/policy/source detail, or basket/member summary/links. Current per-lot valuation and basis are separate from immutable fills. Per-lot arrays retain validated producer plan bounds; activity/attempt history is paginated, not embedded unboundedly. |
| GET `/api/portfolio/activity`, `/api/portfolio/settings`, `/api/portfolio/health`, `/api/portfolio/revision` | Activity page; fixed/editable settings view; global health; small revision read. Settings/health response field groups below. No user-triggered evaluation/download hidden in Reload. |
| POST `/api/portfolio/control` | Exact body `command=start\|pause\|resume\|stop`, `portfolio_id` (null only under C4 first-start/no-op rules), `control_request_key`, `expected_control_revision`. C4 target/replay/no-op/CAS rules are unchanged. **200** acknowledges durable acceptance/no-op/replay; it never implies cleanup complete. |
| POST `/api/portfolio/settings` | Exact C5 body `settings_request_key`, `expected_operational_revision`, `calculation_timeout_seconds`. **200** with accepted receipt and current settings, preserving C5 no-op/CAS/replay/next-admission boundary. No policy/source editor. |
| GET `/api/portfolio/export` | C6.7 filtered CSV/JSON, `entity=positions\|activity`, `format=csv\|json`. No `page`/`page_size` accepted, so current-page truncation cannot masquerade as full export. |
| GET `/api/portfolio/positions/{lot_id}/export.json`, `/api/portfolio/settings/export.json` | Self-contained saved-lot/plan/fill/source details or complete fixed/operational settings payload plus export metadata; same consistency/size/security rules. Declare these static paths before parameter-catching routes where necessary. |

Mutations reuse local Host, exact same Origin, matching current mode-cookie/header CSRF with constant-time comparison and the 100,000-byte request bound; use strict typed inputs, extra-field rejection and no GET/HEAD mutation. Authorization precedes receipt lookup. Do not accept runtime root/executable/PID or expose CSRF/private shutdown token. Preserve existing private `/api/shutdown` separation, CSP, same-origin fetch credentials and cache policy; new portfolio JSON/export responses use `Cache-Control: no-store`. Page rendering supplies the current CSRF context; reconnecting/reloading does not issue a command. Signals' explicit existing refresh/cancel operations remain separate from automatic portfolio work.

Successful mutation envelope: `{read_schema_version, mode, simulation_label, receipt, replayed, current}`. `receipt` contains request key, target/command or normalized settings payload, original accepted revision/time and `outcome=accepted|no_op`; `replayed` is a separate boolean. `current` is a fresh matching control/settings view: current portfolio ID, state revision/read token and either C4 control state/revision/runtime/permits or C5 operational value/revision/update time/persisted flag. C4 control revision differs from C5 operational revision and the broader state revision. A replay returns the old receipt plus current state, never reapplying an action/value. Stop shows `stopping` until observed quiescence commits `stopped`; a lost HTTP reply means outcome uncertain, resolved by same-key replay/current read, never a new toggle.

New API errors use `{error:{code,message,retryable,field_errors,current}}`, no secrets/raw traceback. **422** invalid query/body/fixed/extra fields; **403** local/session/CSRF/scope denial; **404** absent scoped detail; **409** control target/state/revision/request conflict, settings revision/request conflict or read-token conflict (specific code/current state); **413** body/export size; **503** retryable Store/write/read unavailability. Configuration validation that blocks a command returns 409 `configuration_unavailable` with actionable reason; readable saved results retain 200 with their explicit warnings instead. `field_errors` is at most 20 field/message entries (messages at most 3,000 characters), otherwise empty; `current` is an authorized domain read/token or null. C5 `invalid_settings`, C4 control conflict/write-failure reasons and C2 valuation reasons are retained. Existing endpoints' `error`/`detail` formats stay compatible; the new route boundary normalizes only new portfolio errors.

### C6.6. Representative read fields

The following table describes representative semantic fields; the [read implementation](../dashboard/engine/simulation_reads.py) is authoritative for the full wire schema.

| View / group | Representative fields, units and nullability |
| --- | --- |
| Overview | `summary` metrics/coverage, `app_attribution[]` using the same units/scope, original `started_at`/first day, `control` and concise global health. Before Start: null identity/start, `control_state=not_started`, genuine empty metrics; no lazy portfolio write. |
| Position row | `lot_id`, `basket_event_id`, `plan_id`, `app_id`, saved `symbol/venue/market_type/quote_currency`, readable parameter summary and full-identity detail link, `signal_reference_date`, `position_state`, `entry_progress`, allocation/executed/unspent/cost/quantity/effective entry, realized/unrealized/net amounts, C2 price/mark/basis/error fields and `next_step`. Per-lot `total_net_pnl_usdt` is null for unpriced remaining exposure; not derived from an aggregate partial amount. |
| Lot detail | Row plus immutable policy/parameter/source occurrence/source binding/plan/leg/fill evidence; actual processing versus reference precision, C1 raw/posted residuals, applied per-fill attempt settings; links to paginated Activity filtered by lot/attempt. No merge of symbol-equivalent lots or editable saved policy. |
| Activity row | `activity_id`, `kind`, `processed_at`, nullable `reference_date/reference_precision`, nullable app/basket/lot/plan/leg/fill/attempt IDs, readable message/state/reason, nullable executed monetary/quantity/price/fee fields, optional `operational_revision/calculation_timeout_seconds`. Capture/schedule/attempt/wait/retry rows do not claim fill amounts. Single-reference transitions carry that date; a multi-reference attempt has null `reference_date` with explicit scope links, not an arbitrary first date. One durable transition row, not a new event on every identical poll/retry response. |
| Settings | `fixed_policy` complete versioned C5 payload; `operational_settings={calculation_timeout_seconds,operational_revision,updated_at,persisted}`; source baseline/bindings, per-app active publication/activation/projection status, C3 read-only cadence/limits, original activation/start, C4 controls and independent `market_updater` status. Current values and each attempt's applied revision/value are distinct. Read-only backup capability reports SQLite-only. C8 adds `extension_contract_version` and exactly four read-only `extensions` records (ID/classification/status/availability/label/owner/limitation/required_for_local_simulation); no mutation API or new policy edit. |
| Health/control | `control_state/control_revision`, runtime phase/online/readiness/permits, heartbeat distinct from accepted work; five `apps[]` with `last_completed_strategy_day` (label **Resolved through UTC day**, including explicit configuration dispositions), `oldest_unprocessed_day`, unresolved counts, separate actual `last_success_at`, due/retry/error; source groups with native state/warnings/check/reference dates; C2 valuation coverage/basis/last attempt/success. Queue admitted/max=4/slot=1, interrupted attempt history/pending projections, due/blocked legs, pending exits and oldest references. |
| Health time/storage/diagnostics | `next_run_at` is earliest **permitted** execution, null if none; retain `next_source_check_at/next_valuation_at/next_attempt_at`, original due times and reasons. No conflation of heartbeat, UI load, source check and successful calculation. `storage` has nullable measured SQLite/WAL/artifact/backup bytes, measurement time/deltas and errors; unknown is null, not zero growth. `backup` reports kind=sqlite_only, full_bundle=false; no full-bundle status or restore-check fields remain. Recent issues bounded to **20** with `total_issue_count/omitted_issue_count` and filtered detail links; totals/counts are complete. |

Activity message/reason strings are interned in immutable `sim_activity_text` by [migration 013](../dashboard/engine/migrations/013_activity_text_codes.sql); read/export bodies reconstruct the exact original text. The code references are storage-only, not new API fields or financial identities. Completed exited lots also synchronize to the derived [trade-history DuckDB](DASHBOARD.md#completed-simulation-trade-history); SQLite remains authoritative.

`pending_exit_count` counts unresolved exit legs for acquired exposure; `blocked_price_leg_count` counts unresolved buy/exit legs blocked on required prices, once each, not lots or all retries. Both can overlap a single open lot. An expired missing entry sealed at exit is no longer pending/blocked. Job interruption/retry and source-current versus strategy-required-day diagnostics retain C3's exact distinctions.

### C6.7. Minimal CSV/JSON export contract

`GET /api/portfolio/export` requires the entity/format from C6.5; accepts that entity's normalized filters/sort and optional expected token, rejects page/page_size/unknown options. Export the complete matching set from one consistent Store read snapshot. UI always supplies the currently displayed token/filter scope; 409 asks the user to review the refreshed same-scope result before exporting. More than 10,000 rows or 32,000,000 encoded UTF-8 bytes yields **413** `export_limit_exceeded`, with matching count/limit and no partial CSV/JSON attachment. No silent truncation, arbitrary server filename/path or database archive is produced.

Common metadata: `export_schema_version=1`, `interface_version`, `entity`, `simulation_label=Simulation`, mode, portfolio ID, `exported_at` (UTC), `assessment_at`, completed candle day, state revision/read token, normalized filters/sort, `total_matching`, `row_count`, `export_limit=10000`, `export_truncated=false`, units/time conventions, current settings/policy version references and applicable complete metrics/coverage. Activity export also includes the matching-lot financial scope summary (lot-linked rows only) when applicable, clearly separate from transition row counts. Mode-global settings/control rows do not invent lot totals. Preserve C2 coverage alongside any provided total, including stale/error/incomplete flags. No diagnostics limit truncates amounts.

- **JSON:** `{metadata, settings, summary, rows}`; decimal strings/nulls exact; `summary` is the matching lot cohort's complete metrics/coverage for Positions and the explicitly described lot-linked scope for Activity. `settings` includes current fixed policy/operational/sources/limits, without security secrets. Position rows include complete saved parameter/policy/source references and applied capture-attempt timeout/revision; Activity rows include applied attempt versions/values wherever an attempt exists. Full immutable plan/leg/fill/raw-residual evidence is available through the lot JSON export, with IDs to join paginated execution Activity. Settings JSON export uses `{metadata,settings}`. This is data export, not C7 backup.
- **CSV:** UTF-8, ordinary `csv.writer` quoting/newlines. Entity-specific fixed columns begin `row_type,export_schema_version,simulation_label,mode,portfolio_id,exported_at,read_token,metadata_json`, followed by the entity's fields from C6.6 (nested identity/parameter/source/entry-progress objects in named `_json` cells). Always emit one first **metadata** row with `row_type=metadata`, metadata JSON including settings/scope/coverage/limits, and empty entity fields; subsequent rows have `row_type=position|activity`. This keeps mode/filter/coverage identity even for an empty CSV. `row_count`/10,000 limit count data rows only. Null cells are empty and accompanied by relevant state/reason fields; a literal `"0"` means a known zero. No locale separators/time conversion or float reformatting.
- Run **all CSV cells** through existing `escape_csv`, including metadata, user/source text, formulas and signed numeric text. Formula-prone negatives may have a leading protection apostrophe in CSV; JSON remains the canonical lossless numeric representation. Do not remove protection to make spreadsheet calculations convenient. Spreadsheet coercion must not feed ledger calculations; preserve quotes, CR/LF, commas and Unicode safely. Server/browser UI renders source text as text, never trusted HTML.
- Both formats use sanitized attachment names `simulation-{mode}-{entity}-{UTC timestamp}.{csv|json}` (validated alphanumeric ID suffix for detail), correct UTF-8 content types, `Cache-Control: no-store`, and headers `X-Export-Total-Matching`, `X-Export-Limit`, `X-Export-Truncated: false`. No security tokens, live process ownership credentials or unfiltered legacy/synthetic rows. Legacy `/api/live/track/...` exports retain old schema/basis and are linked as **Legacy manual**; never combine manual amounts/actions into simulator fills.

### C6.8. Navigation compatibility and usable UI states

| Destination | Current mapping |
| --- | --- |
| `/`, `/live` | Temporary 307 GET redirect to canonical `/portfolio`; this deliberately changes the default destination. Preserve supported destination filters only by explicit allowlist, never carry arbitrary query targets. Old summary data remains at `/live/summary`. |
| `/portfolio` and its four views | Primary **Portfolio** workspace; Overview is default. Positions links to lot/basket details; Activity and Settings are parallel everyday destinations. Preserve existing theme, page shells and Research switch. |
| `/signals`, `/live/summary`, five `/live/{app_id}` pages | `/signals` aliases the existing summary under secondary **Signals** labeling; `/live/summary` and five existing app URLs still serve their current data/filters. Existing `/api/live/...` summary/view/section/status/history/refresh/cancel/snapshot/export endpoints remain unchanged and accessible. No exchange-trading label on the new portfolio. |
| All `/research/{app_id}/...` and `/api/research/...` | Registered **Research** pages, annotations/publications/export/viewers stay accessible. Fair Value is detached pending redesign. Changing Research review state alone does not alter saved portfolio plans. |
| `/legacy` index; `/live/track`, `/live/track/history`, `/live/track/configuration`, `/live/track/{record_id}` and APIs | Link as **Legacy / Testing — manual tracking**, preserving records/edits/versions/exports/current URL query behavior. No redirect into simulation detail IDs, dedup or financial interpretation. |
| `/live/{view}`, `/view/{view}` where view is existing `overview,overlap,strategies,symbols,backtests,history`; `/api/section/{view}`, `/api/export/{view}`, run/contributor/config/evaluate/manual-action routes | Retain as **Legacy / Testing — operational foundation**, preserving demo-only guards and original API behavior. “Symbols / Positions” here remains explicitly legacy; the new Positions URL is `/portfolio/positions`. `/api/health` stays its existing process endpoint, separate from portfolio health. |
| Existing `/api/backup`, private `/api/shutdown`, demo reset | Preserve current access/guards. Do not turn these into browser simulator Stop or a new simulation reset. Settings labels the existing backup SQLite-only and gives its CLI instructions. No new online restore/upload/path editor is added; a data restore never claims behavioral continuation was checked. |

| Required state | Readable message / evidence / next action |
| --- | --- |
| Initial loading | “Loading saved portfolio…” with busy region/skeleton, not zero metrics; if refresh fails retain last successful content plus load-error banner/time. First-load failure displays unavailable, Reload and reason. |
| First setup | “Simulation has not started.” Fixed policy/mode/source scope, Start action and C4 original-day explanation. No rows or invented start/balance; source warnings/no shortlist do not postpone first Start. |
| No configured parameters | “No published parameters. Publish a shortlist in Research.” If already started, keep saved lot processing/results; no fake NO BUY success timestamp. |
| No signals yet | “No new signals in the completed days evaluated.” Only when valid available evaluated scope supports it; show oldest unprocessed day/source failure separately. Empty filtered results say “No lots match these filters”, with Clear filters, not “No signals”. |
| Open / partial TWAP | “Open — 2 of 3 buys filled”; allocation versus executed cost, paid fees, next original slice/horizon. Missing pending slice says “Waiting for candles”, cause/day and next source check. It does not erase valid exposure. |
| Waiting for exit price | “Open — waiting for exit price for [original UTC date].” Retain acquired quantity/current eligible mark and fees; sealed entries shown separately. Next local-source recheck, no force-close or shifted exit. |
| Successful exit / zero entry | “Closed — exited acquired quantity”; realized gross/net/fees and sealed unspent amount. With no fills: “Completed without entry”, separate state/count and no 0% return. |
| Healthy / stale / partial / missing mark | Healthy “Updated” only with the displayed successful calculation/coverage context; otherwise “Last-known close”, “Only K of N open lots valued” or “Price unavailable”. Show mark date/age/error and null full totals, known realized/fees/cost, named priced/partial subtotal. Direct to local-data workflow; never imply Reload downloaded candles. |
| Paused / stopping / stopped | C4 continuation/catch-up notice during Pause; “Stopping — cleanup not yet confirmed” until observed stop; “Stopped — Start resumes saved work and unprocessed eligible days”. Control action labels and source/coverage warnings remain independent. |
| Retrying / interrupted / recovered | “Retrying [operation] at [time]” with bounded cause and original reference; interrupted work has no false checkpoint. “Recovered — saved work resumed” only after actual ownership/recovery evidence, with real last success; never merely because a page reconnected. |
| Source/configuration/security/conflict | Source missing/mismatched → named source/day and actionable configuration/local-data fix; Settings/command conflict → current revision with typed input retained for review. Session expiry → reload CSRF context before resubmission. Unknown command outcome → same-key read/replay, never automatic opposite/new toggle. Updater status is shown independently of source freshness. |

Compact desktop table columns: Asset/app, state, allocated/executed buy cost, remaining quantity, effective entry, daily mark/date, gross/net result with coverage, next step. App attribution and basket context link to detail. Advanced exact parameters/market/source filters are disclosures, while app/asset/status/date filters remain directly available and URLs retain them. Empty/invalid inputs have labeled inline errors and a linked error summary; messages explain which values are unavailable and why.

At **≤760 CSS pixels**, keep asset/app, textual state, net result/coverage and next step visible; move secondary values to a labeled expandable row/detail view with the same data. Do not make the whole page scroll horizontally. Use real table headers/captions and `aria-sort`, text as well as color, visible focus, sufficiently labeled controls, skip link and standard theme tokens. Row disclosure is a keyboard button with `aria-expanded`/`aria-controls`; detail navigation is a real link. Keep focus on the activating control; deliberate navigation may focus the detail heading. Do not duplicate interactive controls across responsive variants.

Polling uses one active request/controller and monotonically increasing UI request generation; abort/ignore responses for older filter/page/selection generations even when network cancellation loses a race. Capture current scroll **after** response completion and preserve selected IDs, expanded rows, browser URL and focused element. Patch changed text/rows by stable ID; never replace a focused filter, timeout editor, open dialog or control group. If a focused row disappears or a dirty editor would be replaced, retain it with a “New data available” action until safe user refresh; no automatic focus jump. Changing filters explicitly resets page, cancels stale request and renders only the new scope. A stale page token uses the C6.5 same-scope refresh rule. Hidden-tab timers/requests stop; on visibility/reconnect, fetch current revision/read and show last-load age, not fake recovery.

Use a restrained `aria-live=polite` status region for meaningful new results/control acceptance/recovery/conflicts; no per-second countdown announcements. Critical form errors use a linked alert/error summary. UI request timeout means connection outcome unknown, never proof of stop, rollback or failed fill. Keep same pending command/settings request key for retry, disable only the submitting control while unresolved, and keep keyboard access to Reload/navigation. Browser closure/polling toggle has no processing/control effect.

### C6.9. Stable acceptance scenarios

These are regression expectations; historical and actual executed evidence is recorded separately.

| Scenario | Concrete expected result |
| --- | --- |
| C6-EX01 — identity/counts | A Crash basket with four candidate lots plus a single-asset Spike basket gives 2 events, 5 lots, 500 USDT planned allocation. Same-symbol independent lots remain distinct. Filtering one Crash candidate reports one matching lot and four total basket members; no job/slice multiplication. |
| C6-EX02 — complete/partial totals | C1's two 50 buys at 10/20 and full exit at 16 give realized gross 20/net 19.78, fees 0.22, cumulative funding 100.22. Add two open lots costing 100 each, fees 0.1 each, one marked 120 and the other unpriced: N=2/K=1, coverage 0.5, known realized net 19.78/fees 0.42/funding 300.42, full totals null, partial net **39.58**, not 39.68. No future sell fee. |
| C6-EX03 — state/exit separation | C1's two-of-three filled lot exits at its original close: one `closed` row, quantity 0, 2 filled/1 sealed/0 pending buys, unspent `33.333333333333333334`, net `13.186666666666666667`. Missing exit keeps it `open/pending_exit_price`; no entries acquired resolves `unfilled/completed_no_exposure` without fill/fee/return. |
| C6-EX04 — cohort versus activity dates | Lot activation November 25, entry November 26 and exit December 6 processed December 7. Positions `from=2026-11-25&to=2026-11-25` includes its full current lifetime result. Activity processed-date December 7 includes the exit; reference-date December 6 includes it. Display of December 7 00:01Z as 08:01 UTC+08 never changes either date filter. |
| C6-EX05 — read-only and revision race | Repeated GET/setup/revision/export creates no settings/portfolio/work/receipt/fill/checkpoint. Fill commit changes state revision; second-page request with prior token gets 409, refreshes same filter at page 1 without mixing old totals. UTC midnight changes freshness/token even without a fill; restart/restore changes runtime namespace. A slow old-filter response cannot overwrite the new filter. |
| C6-EX06 — export limits/escaping | 10,000 filtered data rows export, 10,001 or excessive bytes get 413/no attachment. Exports ignore UI pagination by rejecting its parameters; empty CSV still has metadata row with Simulation/mode/scope. Formula text, signed decimals, quotes/commas/CRLF/Unicode round-trip safely as protected CSV; JSON keeps exact signed Decimal strings/nulls and full source references. No legacy data enters the new export. |
| C6-EX07 — control/settings acknowledgement | Pause acknowledgement can coexist with an open saved buy/exit; discarded strategy output is not captured. Stop returns accepted/current stopping until observed stopped. Same-key replay after a newer state/value returns old receipt plus current revision. Typed timeout input survives a stale edit conflict, and an existing admitted attempt keeps its old limit. Wrong mode/session/target/extra/fixed fields fail without mutation. |
| C6-EX08 — source/empty/error states | No publication, valid NO BUY, waiting inputs and producer error have different messages/checkpoints. N=0 has null coverage ratio/genuine zero exposure; N>0/K=0 has null full open/total P&L and known cost/fees. Stale/error eligible saved marks stay labeled last-known; today's newly acquired quantity cannot reuse yesterday's ineligible mark. Removed lots still price/exit against saved sources. |
| C6-EX09 — navigation/accessibility/polling | Existing Research/Signals/manual/testing URLs and exports still expose their original data/guards. New Portfolio defaults work at desktop and 390/760-pixel widths and 200% zoom without page-wide overflow. Keyboard can filter/page/open/close detail/save/control; focus, selection, dirty inputs and scroll survive polling, hidden-tab pause, reconnect and row removal. Announce transitions once, not countdowns. |

## C7 — SQLite-only backup

Retain the mode-owned `Store.backup()`, `launch.py backup --mode demo|real`, and protected `POST /api/backup` SQLite backup. SQLite's backup API includes committed database records and WAL changes. No external Research artifacts, candle files, shortlist/review files, live snapshots, simulation diagnostics, derived trade-history DuckDB or launcher state are included. No full-runtime restoration or behavioral recovery is promised. The analytical completed-trade history can be reconstructed from the ledger (see [Dashboard handbook](DASHBOARD.md#completed-simulation-trade-history)).

Preserve existing mode/root ownership, access guards, migration history, checksums and historical database/backup files. Settings, health and exports report `backup={"kind":"sqlite_only","full_bundle":false}`. Do not expose obsolete full-bundle/manifest/status/restore commands or claims, or create new restore aliases. Historical tables, states and aliases remain readable for compatibility only. Ordinary process restart is C3/C4 recovery, not a backup restore operation. Verify backup integrity and committed financial records using the real CLI/API with isolated test data; exact evidence is in [Portfolio verification](PORTFOLIO_VERIFICATION.md).

## C8 — Extension points

**Selected technical defaults:**

| ID | Exact decision |
| --- | --- |
| C8-D01 — bounded set | Retain exactly **four** named extension descriptions, C8-EXT01–EXT04. EXT01 is implemented; EXT02–EXT04 are optional operational deferrals grounded in C3/C4. No plugin framework or generic action registry. |
| C8-D02 — availability | EXT01 is `enabled` or `disabled` according to service mode and launch option; `available` reflects enablement. EXT02–EXT04 remain `deferred`, `available=false`. Work/source/control/valuation states independently explain actual backlog/error. |
| C8-D03 — presentation | C6 Settings has a read-only advanced `extensions` list with these four records and inventory version; mandatory updater notice also remains in Sources/health. Show a relevant work limitation where it occurs, without making every healthy Overview a warning about optional tools. No extension mutation endpoint, disabled configuration form or arbitrary command/path/PID input is added. |
| C8-D04 — optional ideas | Former full-bundle convenience ideas are retired, without runtime controls. Mode-owned SQLite backup and ordinary restart remain core. |
| C8-D05 — observation | C8-OBS01 remains **not_selected**; duration null, no mandatory 24-hour run or approved performance budget. Focused new implementation/rollover/background/restart/SQLite-backup/browser checks and appropriate measurements remain required. |

### C8.2. Implemented and deferred extensions

#### C8-EXT01 — Daily market data updater integration

| Boundary field | Contract |
| --- | --- |
| Classification / status | **Implemented.** Real launcher `start` / `serve` enables automatic updates by default; `--no-auto-update` disables them for that service lifetime. Demo never downloads automatically. Embedded `create_app` opts in with `automatic_updates=True` and running jobs. |
| Owner / schedule | [MarketUpdater](../dashboard/engine/market_updater.py) runs in the existing calculation coordinator's single owned slot, before due simulator discovery. Update immediately once on every new enabled service startup, and daily at 08:10 Asia/Kuala_Lumpur (00:10 UTC), using IANA zone data, independent of OS timezone. An already running calculation is not preempted. Startup satisfies the latest eligible missed daily slot if one is due, otherwise leaves daily slot history unchanged; a pre-slot startup does not suppress today's scheduled update. A committed SQLite claim precedes launch. A daily slot is not retried automatically, including failure/interruption, but a new service startup triggers a new attempt. Reissuing `start` against a running instance is not a new startup. |
| Inputs / commands | Group existing simulation source descriptors by market and resolved physical root, deduplicate timeframes, reject shared Spot/Futures roots. Default plan: Futures `--intervals 1d 5m`, Spot `--intervals 1d`. Include distinct saved Spot roots of outstanding legacy Low Volatility lots, honoring existing source aliases. Use the service interpreter and explicit `--data-root`, `--all-symbols`, `--owned` arguments. Market-wide active registry preserves Crash TWAP candidates. Suppress symbol-refresh, gap validation and repair in scoped runs; retain standalone defaults without arguments. |
| Ownership / writes | Sequential noninteractive owned subprocesses; stdin is an anonymous owner-liveness pipe, not a prompt. EOF requests interruption with bounded forced-exit fallback. Existing per-root dataset locks and validated atomic per-symbol DuckDB updates/checkpoints remain in force. Briefly retry DuckDB reader lock conflicts; actual busy or incompatible sources fail closed. Ordinary dashboard reads remain responsive and may report temporary candle unavailability. |
| Results / read contract | `market_updater` in Portfolio health, revision and settings (also settings/export metadata) reports enabled, state (idle/running/successful/partial/failed/disabled), schedule/attempt/success timestamps, current and planned market/root/timeframes, per-target results and last error. UTC ISO timestamps are displayed in Kuala Lumpur time. A final completion record plus matching process exit is required: exit 0 all selected symbol operations succeeded; exit 2 partial; exit 1 failed. Unknown Spot gaps/truncated closes remain partial, with valid rows retained. Interrupted/fatal work may have committed some data but never claims a complete success. |
| Main-flow impact | End of update releases child and locks before waking simulator discovery. In managed mode evaluate from the last completed acquisition and wake missing-source work at the next completed acquisition; refresh marks against that cutoff or changed basis. External-mode periodic rechecks and calculation-failure backoff remain available. Preserve C2 current/stale/partial/unavailable checks. A successful updater is not proof of every required candle's freshness or coverage; missing original work-day prices stay pending. No browser GET, polling, backup or updater result accepts a strategy outcome or posts a fill. |
| Verification | Isolated CLI, schedule/restart/catch-up, actual owned fixture process, lock/partial/shutdown, API/status and financial wake regressions; actual results are recorded in the [verification record](PORTFOLIO_VERIFICATION.md#c8-ext01--daily-market-data-updater-integration-29-november-2026). No production network acquisition or VM provisioning is part of verification. |
This is a data-publication boundary, not authority to repair already processed history. A completed script must still pass ordinary source format/coverage checks; a source can be fresh while the updater is disabled or has failed. Execution status must not be inferred from database timestamps.

#### C8-EXT02 — Advanced per-parameter gap arbitration

| Boundary field | Contract |
| --- | --- |
| Classification / status / limitation | **Selected optional deferral** from C3. `deferred`, `available=false`; Settings label **Advanced per-parameter scheduling deferred**. Work detail says **Later days wait behind this app's oldest unresolved day**, with app/day/scope reason. |
| Owner / seam | C3 chronological strategy-scope selection before admission to the existing `jobs.Coordinator` bounded slot. Proposed refinement is a `select_next_strategy_scope` step in the later simulation scheduler, not an existing function or new concurrent worker. It must retain C3 natural work keys/partial outcomes/frontiers and C4/C5 permissions/settings snapshots. |
| Future inputs / outputs / units | Inputs: mode/portfolio/app/full parameter membership, accepted outcomes, per-parameter gaps, strategy UTC dates, retry times, queue permits/capacity. Output: unresolved eligible scopes or explicit waiting reason, never a synthetic success. Any finer parameter cursor would be durable, mode-scoped and included in the authoritative SQLite state; no such extra cursor/schema is required now. |
| Behavior while absent / main-flow impact | Accept valid scopes on an app's oldest day while unavailable ones remain pending; retry only unresolved scopes. Do not run later strategy days in that app past the gap. **Other apps, saved buys/exits/entry sealing, valuations and source rechecks continue** under existing permits. Expose C3 oldest day/unresolved counts/next retry; never skip the gap, erase accepted outcomes or block the whole portfolio. |
| Reason / usage trigger | The baseline deliberately favors simple chronological app progress. Revisit only when observed prolonged single-parameter gaps materially delay healthy parameters' later signals, with recorded app/day/scope/latency evidence. No fairness/throughput benefit is claimed without that evidence. |
| Future check — not run | Controlled same-app blocked/healthy parameter fixture across multiple days: later healthy scopes can advance only after that refinement is explicitly implemented, while contiguous app frontier still reflects unresolved gaps. Verify membership boundaries, deterministic identities, bounded one-slot capacity, independent saved exits, no replay and restart of finer cursors. Baseline tests must currently assert later-day waiting. |

#### C8-EXT03 — Exhaustive uncommon manual recovery controls

| Boundary field | Contract |
| --- | --- |
| Classification / status / limitation | **Selected optional deferral** from C4/C7. `deferred`, `available=false`; label **Advanced manual recovery tools unavailable**. No force-unlock/adopt-unknown-PID/repair console or in-place runtime replacement action is provided. |
| Owner / seam | C4 owned process/lock/EOF/cleanup diagnostics in `launch.py`/`InstanceLock`/coordinator; C6 bounded issue/action presentation; C7 mode-owned SQLite backup. Any later operator tool must be a narrow explicit entry, not a browser process command or financial rewrite. |
| Future inputs / outputs / units | A later diagnostic tool could accept a validated mode/root and saved ownership/operation/issue identity; output an evidenced diagnosis and bounded operator action/result with aware UTC times. It cannot accept arbitrary PID/executable/SQL, infer ownership from a filename, or turn a repair into a fill. No new input/API is accepted while absent. |
| Behavior while absent / main-flow impact | Ordinary source/lock/write failures retain C3 bounded retries; startup interruption, parent death, quiescence, control receipts, pending projection/fresh retry and duplicate-free catch-up remain core. Unconfirmed cleanup stays stopping/cleanup_unconfirmed; busy mode stays runtime_busy; inconsistent configuration/missing required files stay explicit errors. Full-bundle operations are retired. |
| Reason / usage trigger | There is no evidence yet for an exhaustive exceptional operator surface. Revisit after repeated **documented uncommon ownership/diagnostic cases** exceed normal owned shutdown/retry and ordinary restart. A broken core retry/restart flow is a defect to fix within core scope, not justification to label it deferred. |
| Future check — not run | Isolated owned and unrelated sentinel processes/roots: verify a proposed recovery action has positive ownership evidence, preserves unrelated resources/original ledger/receipts, reports uncertainty honestly, and cannot bypass C7 target/path/mode checks. Unknown ownership never authorizes broad process kills or live overwrite. |

This deferral does not promise corruption salvage, financial correction, old-candle repair, delisting closure or a force-close trade action. The system does not provide full-bundle validation or restoration.

#### C8-EXT04 — Unattended Windows startup

| Boundary field | Contract |
| --- | --- |
| Classification / status / limitation | **Selected optional deployment deferral** from C4/brief. `deferred`, `available=false`; label **Unattended startup not configured**. No scheduled task, service, startup-at-login installer, auto-boot daemon or wake/power policy is configured. |
| Owner / seam | Windows deployment wrapper around the existing `launch.py start/serve/stop` interface, C4 intended absolute interpreter/owned lifetime and C7 CLI-only root scoping. Manual launch, fresh mode locks/tokens and preserved control intent are core, not part of this deferral. |
| Future inputs / outputs / units | A later explicit deployment request would identify account/trigger, intended absolute dashboard interpreter, mode, runtime root, loopback port and saved source bindings. Output is an observed owned process start/failure with actual UTC time; not a new portfolio, backfilled fill or source update. No account/task/service secrets are stored in policy/plans/bundles. |
| Behavior while absent / main-flow impact | User launches Hades normally. No local process can run while powered off; next launch catches unprocessed post-start work using current local data under C3. Saved running/paused/stopping/stopped intent retains C4 meaning; a task wrapper must never implicitly Resume/Start a stopped portfolio. Browser closure/polling is unrelated to process startup. |
| Reason / usage trigger | Manual local operation is the supported default. Revisit only if the user requests automatic availability after logon/reboot or repeated missed manual launches make that deployment useful. Do not silently create an OS task during main implementation. |
| Future check — not run | On an isolated Windows account/runtime, verify the requested trigger/interpreter/root/port, one owned instance, fresh credentials, source errors and no implicit financial/control transition. Include missed-time catch-up and duplicate-free restart; verify intended behavior when the machine was off. No task/service was installed or observed here. |

### C8.3. C6 status/read interface and persistence

C6 `GET /api/portfolio/settings` exposes `data.extension_contract_version` and exactly four `data.extensions` records in stable ID order. Each record has `extension_id`, `classification=implemented|selected_optional_deferral`, `status=enabled|disabled|deferred`, `available`, `label`, `owner_contracts`, `limitation`, and `required_for_local_simulation=false`. C6 exports include the same bounded read-only description; it is not another editable policy or runtime plugin registry. No mutation endpoint/action is added.

EXT01 replaces the old placeholder with the read-only `market_updater` object. Extension availability must not overwrite C2 native source-health states, `price_state`, `evaluation_state`, coverage/null rules; C3 outcome/attempt/retry/frontier; C4 control/runtime/permits; or C7 SQLite-only backup capability. A core blocked operation shows its existing reason/time/context even if an extension might later improve convenience. The derived C6 issue reason `app_chronological_gap` names EXT02's later-day limitation; it is **not** a new persisted C3 outcome, successful no-signal or another failed attempt.
`owner_contracts`, `limitation` and target/result details are omitted from this fragment only. EXT01's latest execution claim and results are persisted under the mode SQLite `meta.market_updater_v1` key, so existing SQLite backups include them without a schema migration. GET remains read-only; updater status does not bump the financial revision. Portfolio revision polling carries updater status independently. Current source/time/runtime changes continue to invalidate C6 financial reads normally.

Do not invent updater attempt/success/schedule times, installed task counts, completed advanced recovery, or financial totals from an unavailable extension. Where an existing optional time field has no evidence, return null. Money/quantities/ratios retain C1 decimal strings; work/reference dates remain UTC dates, actual instants UTC `Z`, display Asia/Kuala_Lumpur UTC+08. Last source candle date/file mtime is not an updater execution or historical availability timestamp.

### C8.4. Proposals and C7 ideas that are not retained placeholders

#### C8-OBS01 — Optional operating observation and proposed budgets

Classification **unapproved proposal**, `not_selected`, duration null. C3 owns the baseline focused rollover/background/restart/duplicate/failure checks, workload measurements and any later selected observation duration. The original proposals of **24 hours**, warm read p95 **<300 ms**, simple setting/job submission **<500 ms** and **≥90% fewer idle queue DB checks** remain proposals, not measured/approved promises. No soak/benchmark success is claimed and no 24-hour scheduled run is added. Focused critical-flow and affected performance checks during implementation are still required.

A longer populated operating observation is optional and requires a separate decision. If selected, use isolated data, actual UTC rollover, browser-closed background and ordinary restart; record workload, duration, metrics and errors. No runtime is unhealthy merely because the optional observation was not selected.

The following C7 ideas are **not selected, not promised extension implementations**, and add no placeholder controls to Settings. Their absence never relaxes C7 integrity/compatibility/target safety or claims success:

| Candidate ID / prior idea | Current supported boundary and actual future trigger/check |
| --- | --- |
| C8-OPT01 to OPT04 — retired backup convenience ideas | No full-bundle integration or runtime control is provided. |

Former backup convenience ideas are retired. No retention/deletion policy, backup platform or unowned automation dependency was selected. Mode ownership, explicit root selection, SQLite backup and ordinary continuation remain core.
**Excluded from this scope, not promised follow-up work:** historical candle/source auditing or version archives; historical data-availability reconstruction; automatic restatement/reversal/correction pipelines; late historical-entry repair, filling sealed allocations or reopening exited lots; forced delisting closure/write-offs; exchange orders/execution; leverage/margin/funding/liquidation or finite-balance constraints. Normal current source format/coverage validation and unprocessed local-data catch-up remain supported and distinct. No new editable economic policy, source-path editor, alternate pause/reset or financial repair console is selected.

### C8.5. Stable acceptance examples

| Scenario | Expected observable outcome |
| --- | --- |
| C8-EX01 — updater disabled, valid local data | Source has a valid required completed day and price; EXT01 remains disabled. Permitted C3 work/C1 execution proceeds normally with saved evidence/fees; no download-success record or extra freshness gate. |
| C8-EX02 — missing prices in managed and external modes | Required work-day data is missing: waiting_source and next 60-second check in external mode or next finished acquisition in managed mode, no no-signal/fill/fee checkpoint. N=1/K=0 open exposure gives coverage `"0"`, null full marked/unrealized/total P&L and known cost/fees/realized values. An eligible older close instead supports explicitly stale valuation. Absence never means zero P&L. |
| C8-EX03 — publication handoff | A needed new source day is not yet committed/published: keep affected work waiting with its actual missing/migrating reason while valid existing committed data remains usable. Once committed final data passes normal source checks, C3 retry/event wake consumes only unprocessed permitted scopes. Prior fills/results stay recorded; no source audit, double fee or fabricated updater timestamp. EXT01 executes headlessly and reports incomplete execution independently. |
| C8-EX04 — same-app gap | For day November 25, P succeeds, Q returns valid suppression, R unavailable. Save P/Q once; R remains pending, contiguous frontier does not claim day 25 complete and later days in this app wait. Another app and a captured lot's due exit/mark continue. EXT02 absence neither skips R nor blocks all portfolio work. |
| C8-EX05 — uncommon ownership problem | Owned cleanup is not confirmed: state stopping/cleanup_unconfirmed, not “Stopped/Recovered”. EXT03 deferred supplies no force-unlock/PID action. Normal bounded diagnostics, owned cleanup/retry and ordinary restart remain available core requirements; unrelated sentinel process/runtime untouched. |
| C8-EX06 — manual next launch | Last completed strategy day November 25; machine/process off until November 29 01:00Z (09:00 UTC+08). No unattended task runs. Next manual launch of saved running intent catches unprocessed November 26–28 from current local data, retaining the original start. Saved stopped intent remains stopped until explicit Start; EXT04 does not auto-resume it. |
| C8-EX07 - SQLite backup | Verify a consistent mode database backup includes committed records; no full-runtime restore claim or optional bundle control. |
| C8-EX08 — proposal versus evidence | OBS01 is not_selected with duration null. A short focused run is recorded only for its actual duration; it is not proof of 24-hour operation or the proposed p95/idle budgets. No mandatory soak gate/status is invented. |
| C8-EX09 — excluded exit/repair action | Delisted/missing original exit price leaves acquired quantity open/pending under C1–C3. No EXT record creates a forced sale/write-off, fee, zero P&L, old-entry repair or reopened plan. Known results and appropriate last-known/null mark coverage remain readable. |

## Cross-contract acceptance trace

The original review-level app acceptance IDs are retained below, with the superseded market and recovery requirements reconciled. Use C1–C8 scenarios for shared rules. Reference gross-return comparisons alone use the explicitly allowed C1 float tolerance; money, quantities, fee/funding postings, natural identities and duplicate-payload comparisons require exact equality. No hypothetical scenario is represented as an executed test.

| ID | Required coverage |
| --- | --- |
| R09-AT02 — Low Volatility | All five identity fields including minimum prior history; actual producer selection independent of future-return maturity, required-day bound, Futures source and canonical gross parity (legacy Spot positions retain their saved source). Insufficient history is unavailable as specified, not a fabricated lot; verify the actual worker's requests dependency/interpreter. |
| R09-AT03 — SpikeScope | Complete four-field identity; qualifying windows group to one selected target-hit occurrence, entry is hit-day close rather than threshold/window start; bound history before evaluator, preserve horizon suppression/exit-day candidate and canonical gross parity. Independent perpetual source/lot identity. |
| R09-AT04 — Dip | All six fields/analysis-specific nulls, complete raw 288-bar grid, stored threshold/first-touch for intraday-drop versus close for volatility branches, inclusive suppression through exit day. Same-start-day earlier touch remains valid; no 1d/intraday fallback, missing forward close stays pending, source precision and canonical complete gross parity preserved. |
| R09-AT05 — Crash TWAP | Full validated parameter_id/effective fields/frozen universe; parent/breadth/retest/candidate windows/overlap preserved. Activation not parent/start time, delay>1 despite NO BUY headline, independent later candidates, daily opens/final-slice horizon, complete canonical gross parity, separate per-asset 100 allocation/fees, partial/zero/missing exit, removal/duplicate activation recomputation and no benchmark-price substitution. |
| R09-AT06 — reconciliation/negative integration | New admission waits behind app gap but preserves publication eligibility; new physical attempt ID on re-admission preserves old timeout/history; one general revision per changed writer transaction; resolved-through label includes configuration skips without last-success update; abandoned output is discarded and only fresh results may commit. Add in-writer pause/stop races, cross-mode/CSRF/path/schema negatives and no writes/producer/download from GET. |

| Requirement / stable ID | Contract | Acceptance trace |
| --- | --- | --- |
| R09-R01 — every producer-selected signal from all five apps/full published identities; preserve suppression | C3/C5 | R09-AT01–AT05; C3-EX05/EX09, C5-EX07; a partial/UNAVAILABLE producer result never becomes NO BUY. |
| R09-R02 — distinct app/parameter/signal lots stay independent; four assets allocate 400 USDT | C1/C3/C6 | C1-EX02, C6-EX01; basket/lot/slice/job counts and same-symbol overlap stay separate. |
| R09-R03 — exactly 100 USDT per asset/signal across installments, final remainder, unspent not redistributed | C1 | C1-EX01/EX05, C3-EX10; exact allocations/quantities and no fee on unfilled allocation. |
| R09-R04 — USDT/unlimited capital, separate cumulative notional and fee funding | C1/C6 | C1-EX03/EX04, C6-EX02; funding is not equity/P&L or netted against sale proceeds. |
| R09-R05 — every executed buy/sell charged 0.1%, zero other costs/slippage; perpetual simple price exposure | C1/C5 | C1-EX03/EX05/EX08, C5-EX01; per-fill rounding/residuals, no future sell fee, leverage or funding expense. |
| R09-R06 — each app's idealized reference prices/exits, gross parity, retrospective entries and precision | C1/C3 | R09-AT01–AT05, C1-EX07/EX09, C2-EX06; consumed source price/bar precision versus actual processing time. |
| R09-R07 — Crash breadth/retest candidate activation, delay≥1, daily opens, last scheduled slice horizon, parent not start gate | C3/C5 | C3-EX09, C5-EX05, R09-T03/T04 and R09-AT05; later candidates/NO BUY headline handled correctly. |
| R09-R08 — post-start boundary, earlier warm-up/suppression context, no historical portfolio backfill or availability archive | C3/C4 | C3-EX01/EX02, C4-EX01; R09-T01/T08 and retrospective same-day Dip case. |
| R09-R09 — repeated jobs/polls/retries/publications cannot duplicate events/fills/fees/funding | C1/C3/C5 | C1-EX06, C3-EX07, C5-EX07, R09-T02; exact repeat returns prior outcome, conflicting financial payload rejected. |
| R09-R10 — normal publish/add/remove/re-add semantics and captured plans surviving removal | C3/C5 | C3-EX04/EX12, C5-EX05/EX07, R09-T05; effective receipt/projection and current membership ingestion guard. |
| R09-R11 — partial entries exit all acquired quantity at original exit; missing exit/delisting stays pending; no sealed-entry repair | C1/C3/C6 | C1-EX05/EX10, C3-EX10/EX11, C6-EX03, R09-T04; zero acquired quantity is completed without entry. |
| R09-R12 — processed records unchanged as local history changes; future unprocessed operations/marks use current data | C1/C2/C3 | C1-EX06, C2-EX10, C3-EX07, C8-EX09; no audit/replay/reversal gate. |
| R09-R13 — latest completed same-source closes, source venue/market/instrument/quote/timeframe preserved | C2/C5 | C2-EX01/EX06/EX07/EX08, C5-EX08; daily temporal eligibility, no intraday/coarser/Spot-perpetual fallback. |
| R09-R14 — coverage, stale/errors, partial totals and unavailable numbers displayed honestly | C2/C6 | C2-EX04/EX05/EX09/EX11, C6-EX02/EX08, R09-T06; priced subset never relabeled full total. |
| R09-R15 — existing current-day checker/warnings; distinguish missing inputs, error, no signal and no configuration | C2/C3/C6 | C2-EX02/EX03/EX12, C3-EX03/EX13, C6-EX08; current UI day separate from an unprocessed work day. |
| R09-R16 — owned noninteractive updater; usable committed data and honest independent freshness/status | C8/C2/C5 | C8-EX01/EX02/EX03 and C8-EXT01 managed/external scheduling; no download or success implied by GET or a fresh source. |
| R09-R17 — browser-independent continuous work, bounded execution, retries/atomicity and normal sleep/restart catch-up | C3/C4 | C3-EX06/EX07/EX08, C4-EX05/EX07/EX08, R09-T08; no app-global blockage from one parameter or five jobs forced into four slots. |
| R09-R18 — start/pause/resume/stop/ownership and safe current-state acknowledgement | C4/C5/C6 | C4-EX02/EX03/EX04/EX06/EX09/EX10/EX11, C6-EX07, R09-T07; in-writer permits and accepted receipt versus completed cleanup. |
| R09-R19 — fixed policy/immutable plans, future-only operational edit and separate versions | C5/C4 | C5-EX01/EX02/EX03/EX04/EX08, R09-AT06; editing does not restart/kill/reprice a pending attempt/lot. |
| R09-R20 — legacy manual sizing/nulls/evidence, Research, demo/actual-data isolation and Simulation labeling | C1/C5/C6 | C5-EX06, C6-EX09; legacy 40×3=120 versus new simulator total 100 stays explicit. |
| R09-R21 — useful Portfolio Overview/Positions/Activity/Settings, Signals/Research/legacy URLs and exports | C6 | C6-EX01–EX09; API-to-DB metrics/filter/pagination/error, CSV safety, desktop/narrow/keyboard/focus/polling checks. |
| R09-R22 — consistent mode-owned SQLite backup, ordinary restart from authoritative saved work | C7/C1–C6 | C7 and C8-EX07; SQLite integrity and committed financial records, no full-bundle create/validate/restore, no new aliases or retired status gates. |
| R09-R23 — measured affected resource behavior/documentation and bounded actual extensions | C3/C6/C8 | C8-EX04–EX08 plus populated same-fixture before/after measurements; focused checks required, numerical/24-hour proposals not mandatory. |
| R09-R24 — read-only GET, scoped trusted writes, local/Origin/CSRF, owned bounded workers and safe paths | C3/C4/C6/C7 | C4-EX11, C6-EX05/EX07; no arbitrary PID/command/root, secret export or financial work caused by polling. Retain mode-owned SQLite backup guards. |

Original review timelines R09-T01–T08 remain represented by the detailed examples: first start/day (C3-EX01, C4-EX01), Crash activation/slices/exit (C3-EX09/EX10), partial entry and missing exit (C1-EX05/EX10), remove/re-add (C3-EX04/EX12), mark coverage (C2-EX04/EX05/EX09), control and timeout edits (C4/C5), and restart catch-up (C3-EX02, C4-EX08). R09-T09's original complete-bundle/restore flow is retired; verify SQLite-only backup and normal restart instead.
