#!/usr/bin/env python3
"""Standalone FV06 backtest: downside CUSUM after a confirmed stable zone.

Uses the most recent confirmed 30-day stable zone's median closing price.
Processes each alarm against the pre-bar anchor, then installs any new zone.
The four variants combine 4%/6% log alarm levels with 5%/8% discounts.

Run without arguments for the saved Futures USDT universe, or use
--synthetic, --symbol, --horizons and --output-dir for a bounded study.
Edit HORIZONS below for the default complete-trade holding periods.
--horizons accepts a comma-separated subset of 15,30,45,60,90,180,360.
Default output: regime research/output/fv06_cusum_research.
"""

from __future__ import annotations

import copy
import importlib
import math

CANDIDATE = "FV06"
HORIZONS = (30, 60, 90, 180)


def parameter_grid() -> tuple[dict, ...]:
    return tuple(dict(window=30, alarm_h=math.log(x), discount_pct=d)
                 for x in (1.04, 1.06) for d in (5., 8.))


def evaluate(engine, variant: int, *, at_least) -> dict:
    """Evaluate the completed bar without including it in the alarm reference."""
    params = parameter_grid()[variant]
    confirmed, detector = engine.confirmed("FV02", params["window"])
    detector["reference"] = detector.get("median")
    state = engine.candidate_state(CANDIDATE, variant)
    invalidation = engine.expire_anchor(state)
    if confirmed:
        state["latest"] = engine.anchor_proposal(detector)

    anchor = state["anchor"]
    ready, discount, threshold_met = engine.candidate_measure(anchor, params)
    alarm = False
    if (not engine.reasons[-1] and len(engine.bars) > 1
            and not engine.reasons[-2] and anchor):
        state["g"] = max(0., state["g"] + math.log(engine.bars[-2]["Close"]) -
                         math.log(engine.bars[-1]["Close"]) - .002)
        alarm = at_least(state["g"], params["alarm_h"])
    else:
        state["g"] = 0.
    g_before_reset = state["g"]
    if alarm:
        state["g"] = 0.
    vote = ready and alarm and threshold_met
    row = engine.candidate_row(
        CANDIDATE, variant, params, state, confirmed, detector, False, invalidation,
        ready, discount, vote, alarm=alarm, cusum=g_before_reset,
        waiting_reason=None if alarm else "no_alarm")
    if confirmed:
        state["anchor"] = copy.deepcopy(state["latest"])
        state["expired"] = False
    row["anchor_after_close"] = copy.deepcopy(state["anchor"])
    return row


def main(argv: list[str] | None = None) -> int:
    backtest = importlib.import_module("aa_fair_value")
    return backtest.main(argv, candidates=(CANDIDATE,), output_name="fv06_cusum_research")


if __name__ == "__main__":
    raise SystemExit(main())
