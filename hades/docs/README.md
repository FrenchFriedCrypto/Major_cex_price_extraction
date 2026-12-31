# Hades

Hades is a local research and portfolio simulation dashboard. Open **Portfolio** to inspect saved positions, signals, and simulation activity. Open **Research** to review a study, compare parameters, inspect trades, and publish a shortlist.

Run the guide commands from the Hades app root (`regime research/hades/`) unless a command specifies another working directory.

## Start the dashboard

The [dashboard setup and launch instructions](DASHBOARD.md#setup-and-launch) cover the first run, demo and real modes, the local URL, and how to stop the service.

| Task | Guide |
| --- | --- |
| Install, operate, troubleshoot, or change the UI | [Dashboard handbook](DASHBOARD.md) |
| Add a study and choose its dashboard capabilities | [Script integration](SCRIPT_INTEGRATION_STANDARD.md) |
| Produce or validate a new script's output | [Output contract](OUTPUT_CONTRACT.md) |
| Look up an existing study, artifact, market, or compatibility rule | [Study reference](STUDY_REFERENCE.md) |
| Run the standalone short and directional volatility studies | [Volatility variations](VOL_THRESHOLD_VARIANTS.md) |
| Understand financial policy, exact accounting and mark coverage | [Portfolio accounting](PORTFOLIO_ACCOUNTING.md) |
| Maintain simulation scheduling, lifecycle, sources, API and backup | [Portfolio runtime](PORTFOLIO_RUNTIME.md) |
| Review observed acceptance, benchmarks and verification limitations | [Portfolio verification](PORTFOLIO_VERIFICATION.md) |
| Continue the planned native calculation work | [Rust migration](HADES_RUST_MIGRATION_PLAN.md) |

Experiment entry points remain in the Hades root. Shared research modules, maintenance utilities, and the saved market-universe index live in `core/`; import shared modules as `core.<module>`.

The [registered producers](STUDY_REFERENCE.md#registered-producers) have dashboard routes. Standalone study scripts and the Fair Value reports have their own entry points. The legacy CSV trade viewer is deprecated and archived in [Depreciated/trade_viewer](../../../Depreciated/trade_viewer/); the dashboard trade viewers remain active. Research artifacts normally live in `regime research/output/`. Dashboard runtime state lives under `dashboard/data/runtime/<mode>/`.

## Standalone TWAP Research Lab

For iterative Crash/Spike TWAP experiments and their combined variations, use
the independent [Research Lab](../research_lab/README.md) at
`http://127.0.0.1:8777/` after running `research_lab/launch.py`. It archives each
completed generation and owns its experiment definitions, exact-parameter
comparisons, shortlist and notes separately from the dashboard.
