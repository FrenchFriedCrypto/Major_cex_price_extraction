# Hades Python-to-Rust migration plan

**Prepared:** 29 November 2026  
**Status:** planned; no native Hades implementation, parity result or speedup is claimed.  
**Next phase:** HR00 after explicit selection. HR07 is optional and unselected. See [phase status](#phase-status).

## 1. Objective and scope

Accelerate computationally expensive Hades research producers and the shared calculations used by the daily Portfolio simulator, while preserving the Python reference implementation and identical observable strategy/financial behavior. Prioritize measured end-to-end improvement, efficient memory use and independent deployment of Hades to a VM. This is a migration of calculation kernels, not a rewrite of the application.

This plan covers four Portfolio producers. Fair Value is a research-only additional migration phase. High Volatility Short shares the volatility calculation core and is included in the Low Volatility parity checks. Other standalone research studies have a conditional, individually measured assessment phase; they are not required simulator capabilities.

| Producer / entry point | Source | Priority and initial candidate |
| --- | --- | --- |
| [Low Volatility](../03_low_volatile.py) and [High Volatility Short](../03b_high_volotile_short.py) | USD-M Futures 1d | First: expanding prior-window percentile/median, then event selection if measured |
| [Crash TWAP](../01_crash_twap.py) | Perpetual 1d | Second: expensive candidate/retest/breadth and split-entry kernels; complex multi-market replay |
| [Intraday drop](../02e_intraday_dip_all_markets.py), [combined intraday](../02f_intraday_dip_spike_combined_all_markets.py), [volatility threshold](../02z_vol_threshold.py) and [shared Dip implementation](../core/dip_study.py) | Perpetual 5m | Third: first-touch, intraday candidates, overlap; high input volume |
| [SpikeScope](../05_spike_price.py) | Perpetual 1d | Fourth: target-hit search and horizon selection; existing NumPy vectorization makes benefit uncertain |
| [Fair Value](../aa_fair_value.py) | Perpetual 1d | Sixth: candidate state machines, scheduling/replay, subject to profiling; no new Portfolio adapter |
| [BTC ATR and altcoin response](../06_btc_alt_atr.py), [Spike ATR](../07_spike_atr.py), [Spike Drawdown Recovery](../08_spike_drawdown_recovery.py), [Spot Volume Return Study](../09_spot_volume_return_study.py) | Inspect actual source and modes per study | Conditional: profile each separately; migrate only proven useful kernels after selection |

No migration of the `unused/` scripts, dashboard UI, HTTP framework, SQLite accounting, DuckDB storage/publication, downloader or market-source rules is implied. Do not change the strategy methodology, parameter grids, current CLI contracts, source dates, historical research outputs or financial policy to obtain a faster result. Do not introduce a sixth Portfolio producer. Preserve the implemented market updater on every new service startup and at 08:10 Asia/Kuala_Lumpur daily, its single-slot coordination, locks and status; it is outside Rust calculation scope.

## 2. Starting point and authoritative contracts

The inspected [simulation worker](../dashboard/engine/simulation_worker.py) imports the same four Python producers for dated calculation. `calculate()` calls app-specific evaluation functions; the worker reads committed local candles, validates requests and returns typed results to the owning coordinator. A kernel migration must benefit the real research and simulation paths, not merely an isolated benchmark function.

The following review inputs are required before any implementation phase:

- [Hades README](README.md), [dashboard handbook](DASHBOARD.md).
- [Portfolio accounting/valuation](PORTFOLIO_ACCOUNTING.md), [runtime and revised architecture](PORTFOLIO_RUNTIME.md#current-architecture-and-scope), and [verification evidence, including C8-EXT01](PORTFOLIO_VERIFICATION.md). Historical held-output/full-bundle gates are retired. Preserve the current fresh-result acceptance and SQLite-only backup design.
- [Simulation contracts](../dashboard/engine/simulation_contracts.py), [producer/output models](../dashboard/engine/output_contracts.py), [source and plan identities](../dashboard/engine/portfolio_models.py), [canonical transaction adapters](../core/research_transaction_adapters.py), [transaction schema](OUTPUT_CONTRACT.md#transaction-and-fill-columns) and [Fair Value methodology follow-up](STUDY_REFERENCE.md#fair-value-methodology-follow-up).
- [Main Rust migration reference](../../../RUST_MIGRATION_EXECUTION_PLAN.md), [existing Cargo workspace](../../../rust_engine/Cargo.toml), [public shared core](../../../rust_engine/crates/alphacube-core/src/lib.rs), and [existing Python native dispatch](../../../alphacube_native/__init__.py). These are reusable references, not authorization to extend or modify the main engine.

HR00 must record the actual shared-core API, toolchain, dependency versions and Python ABI at baseline. Inspect each candidate API for the exact ranking and transport semantics. Build a wheel for the target platform and interpreter.

### Current research publication and identity contracts

Freeze the existing files, CLI behavior, compact identifiers, references and logical views documented in the [native output reference](STUDY_REFERENCE.md#native-output-and-identifiers). Capture each exercised producer’s outputs before porting. Check both components of composite IDs and compare the public shortlist/live identities and native stored identities at their respective boundaries. For Fair Value, compare logical views and reconstructed JSON in addition to physical rows. The [interchange for new apps](OUTPUT_CONTRACT.md) is a separate integration target.

Include `dashboard/tests/test_research_compact_outputs.py` and `dashboard/tests/test_volatility_spike_output.py` in the appropriate baseline, phase-specific and final checks. Preserve startup updater behavior as well as scheduled slot deduplication; use `--no-auto-update` when running real launcher fixtures and mock the download boundary for updater-specific tests.

## 3. Strict Hades ownership and workspace design

All newly created Hades-native source, binding, dispatch, build configuration, parity tests, benchmark harnesses, compact evidence, and migration documentation belong inside `regime research/hades/`. Changes to existing Hades producer modules and dashboard files are allowed within that folder. No changes to the main Rust engine, root native Python package, other strategies, root build files or global configuration merely to accommodate a Hades-only calculation.

```text
regime research/hades/
  rust_engine/                       # independent workspace, not a main workspace member
    Cargo.toml
    Cargo.lock
    rust-toolchain.toml               # compatible local toolchain pin
    pyproject.toml                   # independent Hades-native wheel
    crates/
      hades-core/
        Cargo.toml
        src/lib.rs                   # pure Rust, no Python or database I/O
        src/low_volatility.rs
        src/crash_twap.rs
        src/dip.rs
        src/spikescope.rs
        src/fair_value.rs
      hades-python/                  # narrow PyO3 boundary
        Cargo.toml
        src/lib.rs
    python/hades_native/             # isolated Python dispatch/package
    tests/                           # native parity and package checks
  benchmarks/rust_migration/
    README.md
    fixtures/                        # small deterministic fixtures/manifests
    runners/                         # repeatable replay/comparison/measurement tools
    results/<phase>/<run-id>/         # compact evidence, not large DB copies
  dashboard/tests/                   # existing integration tests; extend as needed
  docs/HADES_RUST_MIGRATION_PLAN.md
```

Create only the modules actually needed at each phase. No stub strategy implementations or dormant placeholder capabilities. Keep `hades-core` independent of PyO3, FastAPI, pandas and database libraries. The `hades-python` crate exposes typed, bounded array/batch APIs. The Python producers retain their original input preparation, CLI, artifact writing, canonical adapters and strategy-level orchestration until there is measured reason to move a local CPU kernel.

Dependency direction: Hades Python producers → `hades_native` → `hades-python` → `hades-core` → optional **existing** `alphacube-core` Rust library path dependency. The shared core must never depend on Hades, and the Hades wheel must not require the main Python extension to be installed simply to reuse a Rust function. Independently build/test the Hades crate and lockfile. Record the exact compatible shared-core revision when used. Keep new calculations local to Hades, even if they might later be generic; promotion to the main engine requires a separate user-authorized change. If no compatible shared function exists, implement it locally rather than modifying the main engine.

### Backend dispatch and rollout

Use an independent `HADES_ENGINE=python|rust|auto` selector (default `python` initially) inherited by the Hades research CLI, process pool and real simulation worker. Keep `ALPHACUBE_ENGINE` and all main engine defaults unaffected.

| Mode | Contract |
| --- | --- |
| `python` | Execute the preserved Python oracle, even if a native wheel is installed. No hidden call to Rust. |
| `rust` | Require the explicitly declared migrated capabilities for the requested producer; missing wheel, incompatible ABI/API, missing capability or unsupported migrated request fails clearly. Until all phases are ready, run forced-native scenarios only for migrated producers; do not silently run unfinished producers as Rust. Python orchestration is not a fallback. |
| `auto` | Select only verified capabilities explicitly enabled for rollout. Document/observe unavailable-capability fallback to Python; never hide a computation, panic, validation or data failure by retrying in Python. |

Record actual resolved backend/capability for each intended call in bounded diagnostics or test-only instrumentation. Do not change financial identity, persist runtime output digests, or change public output schemas solely for benchmarking. Increment the native API version when its binding contract changes. Preserve the Python path as immediate operational rollback; do not delete it. Rollout is phase-specific, and switching the default requires a separately recorded release decision (see HR08).

## 4. Common parity contract — mandatory for every port

Before optimizing a producer, freeze and execute its current Python oracle on the exact fixture/configuration, and audit whether any existing behavior is ambiguous. Capture the actual working-tree source identity (including uncommitted or untracked relevant source/configuration and any reused shared-core dependencies), not just the Git HEAD; retain the pre-port implementation and manifest. If an intervening source/dependency change affects a recorded baseline, characterize it again and rerun the affected parity/benchmark checks against a matched reference. If the reference has a defect, report it separately before altering expectations; do not disguise a methodology fix as migration. Repeatability and fixture sensitivity are prerequisites for valid comparisons.

| Category | Comparison rule |
| --- | --- |
| Source and scope | Exact market, symbol, interval, requested parameter identities, completed UTC coverage, reference-date/phase and missing/invalid input classification. No lookahead. |
| Decisions | Exact qualifying/no-signal/unavailable, thresholds including equality, ties, chronological order, first-event-wins suppression, candidate/admission/exit/seal decisions, open versus closed outcomes. Floating tolerance may not change a decision. |
| Identity | Exact event/parameter/basket/lot/leg/fill identities and counts, universe membership and duplicate handling. Check canonical/live identities separately from the current stored compact IDs and their references, including reconstructed Fair Value logical IDs. Compare explicit deterministic ordering where contracted; otherwise compare by unique natural key and row multiplicity. |
| Numerics | Preserve IEEE behavior, signed zero where material, finite/nonfinite categories, null versus zero, date units, return units and rounding. Exact integers/counts, canonical serialized prices/returns where contracted, and exact Python-posted Decimal money, quantities, fees/funding and raw/residual evidence. Do not quantize inside Rust differently. |
| Unrounded floating diagnostics | Freeze per-field absolute/relative tolerances before native implementation. Start from the main migration candidate `abs_error <= 1e-12 + 1e-10 * abs(reference)` only for genuinely unrounded floats; tighten to existing contract, validate near zero and report max abs/rel error. Exact serialized/public/decision categories override tolerance. Never widen tolerances to turn a failure into a pass. |
| Output artifacts | Validate the current mode-specific file set and CLI behavior, schema/version, table and column types, identity row sets, counts, deterministic ordering, missingness, CSV headers/formatting where still exported, JSON fields and canonical trade adapters. Compare logical DuckDB rows and validate contracted compact physical IDs/references; do not compare physical file bytes merely because storage layout varies. Ignore only a documented allowlist of run-specific timestamps, path roots, execution durations/session IDs; normalize such values without masking policy or provenance. |
| Simulation | For each of the four live producers, compare real Python and Rust worker results plus independently seeded ledger/API state from identical dated fixtures: selected occurrences, planned exposures, original price/date exits, source state, fees/funding, retry, no duplicate posting, marks and coverage. Normalize only ephemeral physical attempt IDs/session timestamps with explicit joins. |
| Failure handling | Empty/singleton inputs, bad shape, invalid dates or prices, NaN/inf, missing days, unsupported mode/grid, deterministic error classifications, forced missing native capability and native error propagation are exercised. |

Unit tests compare Rust against Python via the actual PyO3 boundary as well as pure Rust tests. Negative fixtures must demonstrate that the comparator catches one numeric, identity, timestamp, decision, order/schema or missingness mismatch, and that forced-native tests cannot pass with a Python fallback. Use real producer entry points and output contracts on nonempty cases; a Rust transport test or mock returning Python results alone is not a migrated producer. Python financial validation and posting remain authoritative. Offline fixture identity, output comparison or hashes used solely by reproducible tests do **not** reintroduce runtime calculation output hashing, backup/restore or Research change detection.

## 5. Common benchmark protocol — mandatory for every phase

Each phase supplies a reproducible Python baseline, matched Rust benchmark and differential evidence before being advanced. Performance figures are observations, not promised speedups. HR00 has transport/scaffold benchmarks and Python characterization; it does not claim a Rust strategy speedup. Conditional research-only phases follow the same protocol if selected.

1. **Freeze workload first.** Record actual pre-port source/dependency identity, producer/config, publication mode and expected file set, dataset identity, source market/interval, exact date/cutoff, symbol/parameter/horizon counts, number of candle rows, expected outcomes and deterministic seed. Use a small adversarial fixture plus nonempty representative history (multi-symbol, multi-parameter; long histories for rank kernels, multi-market for Crash, dense 5m for Dip). Include a realistic full-workload run where available and practical, explicitly label slice versus full. Read market data only; materialize an owned frozen fixture or equivalent fixed logical snapshot so Python and Rust never see different candle generations. No download or production artifact overwrite. Keep small fixtures and manifests under Hades; large data and run roots ignored/test-owned. Use a fresh directory under `dashboard/.work/` for dashboard verification.
2. **Profile before port.** Measure whole producer and target kernel including row conversions, FFI/dispatch, worker startup, reads and writes. Use the actual Python CLI or callable, appropriate real worker for simulator producers, and identify whether CPU, data I/O, process startup or artifact persistence dominates. A local kernel port that cannot improve whole-workflow cost may be a no-go; do not rewrite unrelated code to manufacture a win.
3. **Measure matched release builds.** Same interpreter, hardware/VM resources, Python dependencies, data, output schema, worker count, numerical library/thread limits and comparable cache behavior, same run configuration. Record compiler/build/API and actual backend. Separate first/cold execution (define cache conditions honestly) from warmed repeat and any process initialization; use at least one excluded warm-up and three measured alternating Python/Rust pairs when feasible. For expensive full runs report each actual repeat/count/variation, avoiding invented confidence intervals; pair and label any intentional reduced workload. Do not compare a Rust release to a debug/native fallback or a differently sized Python run.
4. **Record both kernel and full-path metrics.** Wall-clock seconds per run; per-run and median speedup `Python_s / Rust_s`, improvement %, peak parent and aggregate child RSS where available, CPU time, candle/symbol/parameter/event throughput, data read/query counts and output rows/bytes. For simulation also time actual worker admission→result→acceptance and catch-up, number of attempts/lot/fill records, and idle checks with source updater disabled or mocked. If the path is I/O-bound, label it. Keep raw repeats, not just the best run. Avoid p95 claims from a handful of samples.
5. **Require matched parity of measured outputs.** Compare the actual outputs of every measured pair (not only an unrelated tiny unit run). Record Python versus Rust capability evidence for each. No faster partial output, changed parameter set, reduced history, lower precision, changed thread count or omitted persistence is a valid same-workload improvement.
6. **Make a rollout decision.** Correctness and compatibility are hard gates. Report measured benefit, variation and tradeoffs; a material end-to-end regression or unexplained memory increase is a defect/no-go. Resolve fixable bottlenecks or leave Python/default and record why. No arbitrary universal speed target, unmeasured promise or requirement to port code that already runs efficiently in NumPy/DuckDB. A verified native implementation that provides no useful whole-workflow gain can remain disabled; explicitly distinguish completed measurement from approved rollout.

Compact evidence convention (created only during execution):

```text
benchmarks/rust_migration/results/HRxx/<run-id>/
  manifest.json        # source/fixture, configs, environment, commands and scopes
  timings.json          # raw paired repeats, cold/warm labels, wall/CPU/RSS/throughput
  parity.json           # contract-level comparisons, tolerances, mismatch counts/locations
  backend.json          # actual resolved backend/capability and forced-native evidence
  summary.md            # profiler findings, decisions, actual test counts and limitations
```

Keep compact reports reproducible; do not check in large candle databases, generated production outputs, wheels, compiled `target/`, secrets or transient logs. Use the Hades-local ignore policy for new artifacts. A synthetic speedup alone is not evidence of production throughput or VM savings.

## 6. Sequential phase tracker and acceptance gates

Execute one selected phase at a time. Each required predecessor needs a verified outcome or an evidenced no-go. Python remains the operational default for disabled or unverified capabilities.

### Phase status

| ID | Phase | Depends on | Required verification/benchmark gate | Status |
| --- | --- | --- | --- | --- |
| HR00 | Independent foundation, baseline & harness | Current Hades and shared core | Actual release extension/ABI, transport parity, forced mode failure, Python characterization and repeatable harness | planned |
| HR01 | Low Volatility + High Volatility Short | HR00 | Prior rank/median and event decision parity; real study/sweep + dated worker replay/benchmark | planned |
| HR03 | Crash TWAP | HR01 | Multi-market event/retest/breadth/split-entry/closed-partial evidence; real sweep and catch-up measurements | planned |
| HR04 | Dip | HR03 | 5m completeness, first-touch/threshold and calendar/exit parity; dense 5m sweep/worker measurement | planned |
| HR05 | SpikeScope | HR04 | Strict target-hit, open/pending/grouped-window and horizon parity; profile existing NumPy and compare end-to-end | planned |
| HR06 | Fair Value research | HR05 | Exact candidate/variant selection, event labels, next-open and replay/split semantics; real research/report artifact comparison | planned |
| HR07 | Conditional standalone studies | HR06 | Separate profile and, for each authorized selected study, parity/benchmark; documented no-go for unselected candidates | optional |
| HR08 | Consolidated Hades integration & release decision | HR01–HR06; HR07 only if selected | Four verified producer paths, full dashboard suite/updater/ownership, repeatable mixed workload and VM/package readiness | planned |

Update this table when a phase changes state and append its measured evidence using the [handoff template](#handoff-template-fill-only-after-actual-execution).

### HR00 — Foundation and frozen Python characterization

- Verify actual prepared Hades interpreter, imports, Rust/MSVC or Linux toolchain as applicable, Python ABI, release wheel installation method, process pool/spawn on the current machine and `sys.executable` used by actual workers. Do not install globally or modify the main engine; choose a scoped build method. Record any genuine missing prerequisite.
- Create independent Cargo workspace/lockfile, Hades native API version, Python dispatch and real transport probe (including empty, signed-zero, NaN/infinity categories). Reuse an existing compatible shared kernel if useful to prove linkage; do not invent algorithms solely for the foundation. Check Python mode without native dependency, forced-Rust success/failure and auto visibility. Validate loaders and comparator negative cases. Build release, run Cargo/Python tests, package import, actual child and multiprocessing spawn probe.
- Characterize Python producers and baseline Hades catch-up on owned fixtures for the four Portfolio apps, High Volatility Short and Fair Value research. Establish benchmark runner, manifest schema, comparison rules/frozen tolerances and fixture sensitivity; record transport overhead and Python baseline runtime/CPU/RSS. Run the current compact-output regression tests, record the exact publication mode/file set and both stored and canonical identity contracts. Each later phase refreezes its exact baseline immediately before porting, using the same protocol. No native strategy result implied by the foundation.

### HR01 — Low Volatility and High Volatility Short

- Profile `build_volatility_history`, `apply_percentile_threshold`, `select_events`, `evaluate_live_symbol` and actual sweep path. The current expanding rank converts `prior_valid` to arrays and repeatedly counts/medians; consider an exact order-statistics algorithm in Hades Rust rather than merely moving an O(n²) loop. Preserve sample standard deviation (`ddof=1`), annualization, finite prior observations, `<=` ties, current-day exclusion and minimum-history warmup. Verify lower-tail `<=` for Low Volatility and upper-tail `>=` for High Volatility Short. Check short returns and high-based adverse excursion against the Python producer.
- Parity fixtures: long/short histories, ties and threshold equality, zero volatility, gap/invalid price, insufficient prior history, open right edge, varied windows and horizons, exact independent suppression, mean/median/excess and canonical trades. Compare full result grid and artifact tables, both variants' DuckDB and consolidated JSON publications, the Low Volatility pooled CSV, compact stored trade IDs and live exact-parameter evidence; assert removed CLI options and untouched legacy files with `test_volatility_spike_output.py`. Run real Low Volatility dated child through ledger (selected/no-signal/unavailable and original exit); ensure no lookahead on pre-exit days.
- Benchmark expanding rank/median versus Python on increasing N, realistic multi-symbol/multi-window study/sweep and real worker path. Compare scaling, RSS, kernel and end-to-end medians, and output parity for each pair. Candidate tests: `test_simulation_low_volatility_critical.py`, matching adapter/integration cases and canonical contracts.

### HR03 — Crash TWAP

- Profile real multi-market replay plus sweep before choosing subkernels: `find_crash_events`, `rank_crash_day_quote_volumes`, `build_eligible_universe`, `first_retest_date`, `build_retest_breadth`, `build_split_open_entries`, `build_trade_returns`, `_evaluate_task`, `run_sweep` and the dated adapter. Port incrementally: deterministic retest/search and breadth first, then candidate/entry/returns only when measured. Record separate sub-step parity and paired benchmarks before composing the phase; Python identity/publication and financial execution stay authoritative. Reuse one frozen benchmark/asset universe, preserve threshold and tie order, reference dates, no future candles in admission.
- Parity: overlapping events and independent configurations, incomplete benchmark/market windows, volume-ranked ties, universe/membership, retest day and breadth threshold, delayed post-signal candidate activation, duplicate parent/candidate identities, split entry dates/prices, missing open/close, sealed/unfilled/partial exposure, original exit and late arrival, return convention and legacy supported artifact schemas. Verify all actual typed evidence, normalized DuckDB schema/tables, canonical trades and all frozen live candidate/price states; actual worker/ledger must preserve parent/lot IDs, partial fills, fees/funding and original exit once across retry/restart/wake. No reinterpretation of past fills.
- Benchmark genuine multi-market events (nonzero candidates), multiple configurations/tolerances/breadth thresholds, sweep and actual dated catch-up via child; measure incremental kernels and total CPU/RSS/source loads and result bytes. Preserve source binding and process ownership. Candidate tests: `test_simulation_crash_twap_critical.py`, `test_simulation_i10_integration.py`, relevant `test_i10_adapter_acceptance.py` and scheduler cases.

### HR04 — Dip

- Profile dense 5m `find_first_threshold_touches`, `_prepare_intraday_drop_candidates`, `_build_intraday_drop_events`, `build_vol_threshold_events`, `suppress_signals_during_open_positions`, `evaluate_live_symbol`; keep pandas where vectorized work is already faster. Port contiguous-grid/first-touch search or event-selection kernels only if measured. Preserve existing completed UTC day validation, 5m bar precision vs date-only references, threshold/crossing modes, daily derivation and exact horizon exits.
- Parity: complete/incomplete day, duplicate/off-grid/gapped 5m bars, first/last eligible touch and equality, several touches and crossing policy, rolling-history warmup, open/no-signal/unavailable outcomes, event suppression, canonical transaction timing, original exit and derived mark versus other source prices. Compare all analysis modes and DuckDB-only sweep tables, including compact candidate/blocker links, plus actual live/simulation child, lot and mark outcomes; verify no substitute price and no future information.
- Benchmark dense history with meaningful 5m rows, different thresholds/horizons/both analysis modes and multi-symbol sweep; measure conversion overhead/peak RSS, current-day worker result and long catch-up. Candidate tests: `test_simulation_dip_critical.py`, dated multi-identity adapter acceptance and integration.

### HR05 — SpikeScope

- Profile `_build_single_symbol_event_study`, `select_non_overlapping_events`, `build_qualifying_trade_records`, `run_sweep`, `evaluate_live_symbol`. Existing `sliding_window_view` and NumPy masks already run much computation natively; prioritize avoiding oversized masks or duplicate passes only if profiled. Rust must preserve strict target **greater-than**, first qualifying date, grouped/window-hit semantics and independent horizons.
- Parity: equality must not trigger; ties, incomplete right edge, no hits, consecutive/grouped hits, invalid/missing calendar coverage, warmup/exact cutoff, non-overlap and exact entry reference/exit timing, qualifying trade IDs/stored returns. Compare complete grid and evidence, JSON/CSV/DuckDB and real worker/ledger. Candidate tests: `test_simulation_spikescope_critical.py`, corresponding adapter/integration coverage.
- Benchmark window width and history length scaling incl dense/no-hit, realistic sweep and live/catch-up; report both memory and CPU. If current NumPy wins, record profile-based no-go or verified-disabled rather than regress live calculations.

### HR06 — Fair Value (research-only)

- Read the methodology audit first; do not correct its documented historical universe/latency assumptions as part of Rust migration. Profile `candidate_history`, state update/detectors, `build_schedules`, `select_events`, `research_outcomes`, `executable_outcomes`, `replay_positions`, `canonical_trades`. Port measured state machines or numerical kernels while preserving frozen universe, candidate/variant votes, decision-time versus label-time boundary, acceptance/cancellation, fixed and reference/risk exits and the existing report/storage/worker contracts. Keep accepted assumptions, not an unapproved methodology revision.
- Parity: threshold equality and tolerance, multi-candidate/variant vote combination and ordering, missing/invalid future label vs present decision, prefix/no-lookahead tests, fixed/stop/expiry/recovery priority, next-open acceptance and exact return/cost semantics, one-position/cooldown, development/validation/held-out scope boundaries, complete research artifact schema and rows (including candidates, events, labels and aggregates), report-facing outputs and canonical trades. Run real research producer/reports and dashboard read compatibility; no simulator integration or fabricated Portfolio results.
- Benchmark actual realistic symbol/variant/grid and worker configuration, long history and prefix replay, end-to-end research publication/report read and targeted kernels. Keep Python DuckDB writes and reports unless a separate measured kernel requires change. Include applicable discovered Fair Value tests; if historical tests are absent, add focused tests under Hades rather than claiming them run.

### HR07 — Optional standalone migration assessment

Only execute following separate selection of this scope. Independently profile each listed standalone script (`06`, `07`, `08`, `09`), record actual modes/timeframes, workload and existing output contracts. Start with ADX/ATR rolling ranking, Spike ATR, Spike Drawdown Recovery event/forward windows, or Spot Volume Return Study rolling/nonoverlap/bootstrap (preserve random seed/reference and sample policy) only where measured. Reuse compatible Hades or existing shared core kernels, not duplicate implementations. For each selected script, freeze config/inputs and Python oracle, port one measured kernel group, test all decision/time/missing/boundary behavior and canonical artifacts, run matched kernel plus full script benchmarks and compare every measured pair. A script may be documented no-go if no meaningful benefit; do not change excluded studies. The final four-app integration must not depend on any optional port.

### HR08 — Final integration, packaging and release decision

Verify each phase's actual handoff/evidence and unresolved no-go/disabled status; no silent native fallback. Exercise real research CLIs and choose and record a populated representative fixture for the four applications with actual published exact identities, multiple parameter scopes, source gaps, partial Crash fills, Dip 5m and original exits. Run the same mixed workload in Python and forced Rust for every migrated capability with per-app evidence; any deliberately retained Python-only app remains explicitly identified and tested in Python/auto. Re-run all focused comparisons for changes to shared native dispatch, full dashboard suite including `test_market_updater.py`, lifecycle/ownership, revised architecture, all-five HTTP/browser integration when affected; run applicable nearby root tests only for dependency impact. Confirm updater schedule/claims/pause/stop/single slot and no downloads from benchmark fixtures. Exact ledger/API comparison includes source/plan/valuation/receipts/financial effects and rollback, actual worker EOF/timeout/retry, and ordinary restart. Preserve existing Research UI and SQLite backup behavior.

Measure the **mixed** representative full producer workload and actual four-app simulator catch-up on the same frozen inputs, counts and timestamps in Python versus proposed mixed-native backend, plus cold startup, idle CPU/RSS, worker startup, query/row counts and resource limits. Report total savings, per-app contribution and retained Python paths; this is a final cross-phase benchmark, not a substitute for individual phase evidence. Compare outputs for every measured pair. Use the existing `dashboard/tests/measure_i10_active.py` as a reference for owned fixture design, not a sufficient market-wide benchmark.

Confirm independent Hades release wheel build/import in the Hades interpreter, actual launcher/child inheritance of backend, clean stop/restart, package reproducibility and Python rollback. Provide VM-specific build/install/run instructions; if the actual target VM/OS is not available, record unverified target compatibility without claiming deployment. Do not run against real databases, deploy, expose ports, change OS startup or select an unapproved default. Present explicit per-app rollout decision and default recommendation to the user. Save final handoff with exact tests, benchmark reports, remaining limitations and follow-up; no automatic new phase.

## 7. Verification and handoff checklist

For each phase, read the actual code and tests, prior handoff and the selected phase. Verify scope, run before and after checks, fix defects, rerun affected checks. Record exact commands/interpreter/working directory, exit status and counts, actual native capability, data/config manifest, report links, profiler summary, observed speedup/resources and decision. Use the command-monitor skill for long test/benchmark commands if available. Appropriate command families (resolve exact commands in HR00; these are plans, not executed results):

- `cargo fmt --manifest-path "regime research/hades/rust_engine/Cargo.toml" --all -- --check`; crate-targeted `cargo clippy` and `cargo test` with applicable features; release wheel build/install via scoped maturin.
- Hades dashboard `.venv` Python `-B -m pytest` with appropriate `-c dashboard/pytest.ini`, `--basetemp` fresh owned path if necessary, Hades parity tests forced Python and forced Rust, real worker and CLI fixture tests, actual capability and comparator negative checks.
- Recorded Hades benchmark runner commands for Python, Rust, logical artifact comparison and reports, including mixed final integration. Static/compile/lint/dependency checks appropriate to changed code, final diff review and isolated resource cleanup.

Handoff is not complete unless relevant correctness tests genuinely pass, measured comparisons are present and conform to parity, limitations are explicit, and the phase's rollout status is justified. If unavailable environment/data prevents the required evidence, leave `blocked` or `in_progress` with precise missing dependency and available evidence. Do not mark a phase complete based on a successful build or on checks from the main Alphacube Rust migration. Keep saved source data, prior results, runtime and unrelated workspace changes intact.

## Execution rules

- Execute only the selected phase. Read the plan and most recent handoff. All new Hades implementation assets stay under the Hades app root; the main Rust engine is only a reusable dependency.
- Record `planned`, `in_progress` or `blocked` until the required parity and benchmark gates pass. Then record `verified_enabled` for an enabled port or `verified_disabled` when rollout is withheld. Use `no_go` for a profiling or benchmark decision to leave a kernel in Python.
- Append actual results, including failures and their reruns; never overwrite the reference baseline or earlier observations. Default backend remains Python until separately authorized release.
- Store compact per-phase evidence in `benchmarks/rust_migration/results/<phase>/<run-id>/`. Record owned fixture roots and immutable comparison manifests; no user runtime/source/production outputs or downloader invocation. Preserve prior Portfolio and C8 updater behavior.

## Handoff template (fill only after actual execution)

- **Phase / date / actual status:**
- **Scope / previous accepted handoff:**
- **Implementation / local files / shared-core reuse:**
- **Python interpreter, Rust toolchain, native API, package and build configuration:**
- **Frozen input/configuration and Python baseline evidence:**
- **Actual native capabilities and backend verification:**
- **Parity metrics, exact comparisons, frozen numeric tolerances, mismatches/defects, reruns:**
- **Benchmarks:** exact commands, matched workload, cold/warm classification, raw repetitions, medians/speedup, CPU/RSS, throughput and source/output counts; include report links.
- **Tests/static/build/integration:** exact commands, exit status, pass/fail/skip counts and coverage, genuine limitations.
- **Decision:** verified enabled/disabled, measured no-go or precise blocker; Python rollback.
- **Scope review, resource cleanup, remaining limitations and next authorized phase:**

Freeze the actual working-tree source/configuration, including compact research IDs, Fair Value compatibility views, the Futures Low Volatility migration, the daily market updater and shared-core API. HR00 establishes fresh reference data, parity, build/ABI and independent benchmarks.
