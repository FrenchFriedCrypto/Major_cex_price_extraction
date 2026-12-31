#!/usr/bin/env python3
"""Standalone FV09 backtest: first uptick after a consolidation discount.

Uses a frozen 30-day stable-zone q20/q80 midpoint. After a discount breach,
the first higher daily close within K calendar days must still be discounted.
A missing bar or timeout expires the breach; a close above the threshold
rearms it. Variants combine 3/7-day windows with 5%/8% discounts.

Run without arguments for the saved Futures USDT universe, or use
--synthetic, --symbol, --horizons and --output-dir for a bounded study.
Edit HORIZONS below for the default complete-trade holding periods.
--horizons accepts a comma-separated subset of 15,30,45,60,90,180,360.
Default output: regime research/output/fv09_uptick_research.
"""

from __future__ import annotations

import importlib

CANDIDATE = "FV09"
HORIZONS = (30, 60, 90, 180)


def parameter_grid() -> tuple[dict, ...]:
    return tuple(dict(window=30, uptick_days=k, discount_pct=d)
                 for k in (3, 7) for d in (5., 8.))


def evaluate(engine, variant: int, *, at_least) -> dict:
    """Evaluate the first qualifying higher close after a recorded breach."""
    params = parameter_grid()[variant]
    confirmed, detector = engine.confirmed("FV02", params["window"])
    state = engine.candidate_state(CANDIDATE, variant)
    replacement, invalidation = engine.frozen_anchor(state, confirmed, detector)
    anchor = state["anchor"]
    ready, discount, threshold_met = engine.candidate_measure(anchor, params)
    i = len(engine.bars) - 1
    vote = False
    breach_status = None
    if engine.reasons[-1]:
        if state["breach"] is not None:
            breach_status = "expired_breach_missing_input"
            state["breach"] = None
    elif anchor is not None:
        if not threshold_met:
            state.update(armed=True, breach=None)
            breach_status = "rearmed_above_discount_threshold"
        elif state["breach"] is not None:
            elapsed = i - state["breach"]
            if elapsed > params["uptick_days"]:
                state["breach"] = None
                breach_status = "expired_breach"
            elif (ready and elapsed > 0 and not engine.reasons[-2]
                  and engine.bars[-1]["Close"] > engine.bars[-2]["Close"]):
                vote = True
                state["breach"] = None
                breach_status = "uptick_vote"
            elif elapsed == params["uptick_days"]:
                state["breach"] = None
                breach_status = "expired_breach"
        elif state["armed"]:
            state.update(breach=i, armed=False)
            breach_status = "breach_started"
    return engine.candidate_row(
        CANDIDATE, variant, params, state, confirmed, detector, replacement, invalidation,
        ready, discount, vote, breach_status=breach_status,
        waiting_reason=(breach_status or "waiting_for_uptick_or_rearm") if threshold_met else None)


def main(argv: list[str] | None = None) -> int:
    backtest = importlib.import_module("aa_fair_value")
    return backtest.main(argv, candidates=(CANDIDATE,), output_name="fv09_uptick_research")


if __name__ == "__main__":
    raise SystemExit(main())
