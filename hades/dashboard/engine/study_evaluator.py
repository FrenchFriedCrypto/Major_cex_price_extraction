"""Trusted completed-day evaluator shared by Signals and the paper worker."""

import argparse
from contextlib import closing
from datetime import datetime, timedelta, timezone
import math
import os
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

from core.study_catalog import STUDY_CATALOG
from .study_contracts import (
    StudyCandidate,
    StudyResult,
    StudyShortlist,
    StudyRequest,
    StudySnapshot,
    STUDY_5M_APPS,
    canonical_hash,
)
from .registry import REPO_ROOT


def daily_candidate(p, day, price, side, reference=None):
    return StudyCandidate(
        event_id=canonical_hash([p.key, day.isoformat()]),
        symbol=p.symbol,
        position_side=side,
        activation_date=day,
        entry_dates=(day,),
        exit_date=day + timedelta(days=p.horizon),
        entry_price=float(price),
        reference_open=reference,
    )


def spike_twap_candidates(p, day, root, producer):
    import pandas as pd

    s = p.settings
    if day < s.replay_start_date:
        raise ValueError("completed day predates the frozen study replay")
    native_parameter = SimpleNamespace(
        benchmark_symbol=p.symbol, **s.model_dump(exclude={"replay_start_date"})
    )
    shortlist = SimpleNamespace(
        parameters=[native_parameter], replay_start_date=s.replay_start_date
    )
    native = producer.load_crash_twap_live_input(shortlist, root, day)
    if (
        p.symbol in native.errors
        or native.last_valid_dates[p.symbol] != day
        or producer._live_first_bad_day(
            native.frames[p.symbol],
            s.replay_start_date - timedelta(days=s.crash_window_days),
            day,
        )
    ):
        raise FileNotFoundError(
            f"{p.symbol}: missing completed Spike TWAP benchmark history"
        )
    config, events, _, signals, candidates, statuses, extra = (
        producer._live_dependencies(native_parameter, shortlist, native, day, root)
    )
    if (
        any(state in {"missing", "failed", "stale"} for state in statuses.values())
        or extra
        and any(extra[1].values())
    ):
        raise FileNotFoundError(
            "Spike TWAP ranking or high-retest evidence is incomplete"
        )
    by_event = {str(e["crash_event_id"]): e for _, e in events.iterrows()}
    result = []
    for _, signal in signals.iterrows():
        event = by_event[str(signal["crash_event_id"])]
        trigger = pd.Timestamp(event["crash_trigger_date"]).date()
        signal_day = pd.Timestamp(signal["signal_date"]).date()
        for symbol, retest in sorted(
            candidates.get(str(signal["signal_id"]), {}).items()
        ):
            activation = max(signal_day, retest.date())
            opens = tuple(
                activation + timedelta(days=s.open_entry_delay_days + i)
                for i in range(s.open_entry_split_days)
            )
            if activation != day and day + timedelta(days=1) not in opens:
                continue
            if any(
                not producer._live_valid_bar(native.frames[symbol].loc[pd.Timestamp(d)])
                for d in opens
                if d <= day
            ):
                raise FileNotFoundError(
                    f"{symbol}: missing observed Spike TWAP entry slice"
                )
            result.append(
                StudyCandidate(
                    event_id=producer.shared_event_id(event, config),
                    symbol=symbol,
                    position_side="long",
                    trigger_date=trigger,
                    activation_date=activation,
                    entry_dates=opens,
                    exit_date=opens[-1] + timedelta(days=p.horizon),
                )
            )
    return tuple(result), native.fingerprint_sha256


def evaluate(p, day, root, raw_loader):
    """Use the research producer's exact selection rules at a bounded cutoff."""
    import pandas as pd
    from .simulation_adapters.intraday import dated_dip_bars
    from .simulation_adapters.spikescope import dated_spikescope_daily

    try:
        s = p.settings
        producer = STUDY_CATALOG[p.app_id].load_calculation()
        candidates = ()
        fingerprint = None
        if p.app_id == "spike-twap":
            candidates, fingerprint = spike_twap_candidates(p, day, root, producer)
        elif p.app_id in STUDY_5M_APPS:
            raw = raw_loader(p.symbol, "5m")
            bars = dated_dip_bars(raw, day, producer)
            daily = producer.build_daily_table(
                producer.add_rolling_daily_vol(bars, producer.BARS_PER_DAY)
            )
            current = daily.loc[daily["date"].eq(pd.Timestamp(day))]
            col = "daily_vol_close" if s.signal_mode == "day-close" else "daily_vol_max"
            if current.empty or not math.isfinite(float(current.iloc[0][col])):
                raise FileNotFoundError("Missing completed-day volatility")
            if s.crossings_only and (
                len(daily) < 2 or not math.isfinite(float(daily.iloc[-2][col]))
            ):
                raise FileNotFoundError("Missing prior completed-day crossing state")
            analysis = (
                "vol-threshold-directional"
                if p.app_id.endswith("directional")
                else "vol-threshold"
            )
            events = producer.build_vol_threshold_events(
                daily,
                p.symbol,
                s.threshold_fraction,
                s.horizon_days,
                s.signal_mode,
                s.crossings_only,
                100.0,
                analysis=analysis,
            )
            decisions, _ = producer.suppress_signals_during_open_positions(events)
            selected = decisions.loc[
                decisions["event_date"].eq(pd.Timestamp(day))
                & decisions["selection_status"].eq("selected")
            ]
            if not selected.empty:
                e = selected.iloc[0]
                candidates = (
                    daily_candidate(
                        p,
                        day,
                        e["event_close"],
                        e.get("position_side", "long"),
                        float(e["reference_open"])
                        if p.app_id.endswith("directional")
                        else None,
                    ),
                )
        elif p.app_id == "high-volatility-short":
            raw = raw_loader(p.symbol, "1d")
            candles = producer.prepare_research_candles(raw, p.symbol)
            if candles.index[-1].date() != day:
                raise FileNotFoundError("Missing current completed daily candle")
            study = producer.VOLATILITY_SPIKE_SHORT_STUDY
            history = producer.build_volatility_history(
                candles,
                s.volatility_window_days,
                s.minimum_prior_history_windows,
                s.percentile_threshold_pct,
                (s.forward_horizon_days,),
                study=study,
            )
            if history.empty or history.iloc[-1]["date"] != day:
                raise FileNotFoundError("Missing current past-only volatility rank")
            _, events = producer.select_events(
                history, (s.forward_horizon_days,), study=study
            )
            selected = events.loc[events["event_date"].eq(day)]
            if not selected.empty:
                candidates = (
                    daily_candidate(
                        p, day, selected.iloc[0]["entry_close_usdt"], "short"
                    ),
                )
        else:
            daily = dated_spikescope_daily(
                raw_loader(p.symbol, "1d"), p.symbol, day, producer
            )
            # The native study resolves a right-edge trigger immediately on its
            # first strict hit; requiring a fully elapsed window would lose it.
            _, events = producer.build_event_study(
                daily,
                window_days=s.window_days,
                target_return_pct=s.target_return_pct,
                horizons=(s.forward_days,),
                short=True,
            )
            _, selected = producer.select_non_overlapping_events(
                events, (s.forward_days,)
            )
            current = selected.loc[selected["target_hit_date"].eq(pd.Timestamp(day))]
            if not current.empty:
                candidates = (
                    daily_candidate(
                        p, day, current.iloc[0]["target_hit_close"], "short"
                    ),
                )
        actionable = [
            c
            for c in candidates
            if (day + timedelta(days=1) if p.app_id == "spike-twap" else day)
            in c.entry_dates
        ]
        state = actionable[0].position_side.upper() if actionable else "NO SIGNAL"
        return StudyResult(
            parameter=p,
            cutoff_date=day,
            latest_completed_candle_date=day,
            state=state,
            reason_code="triggered" if actionable else "not_triggered",
            reason="Selected completed-day entry"
            if actionable
            else "No selected entry for this signal day",
            candidates=candidates,
            input_fingerprint_sha256=fingerprint,
        )
    except Exception as exc:
        return StudyResult(
            parameter=p,
            cutoff_date=day,
            latest_completed_candle_date=None,
            state="UNAVAILABLE",
            reason_code="missing_input"
            if isinstance(exc, FileNotFoundError)
            else "evaluation_error",
            reason=(str(exc) or type(exc).__name__)[:500],
        )


def evaluate_shortlist(
    shortlist, data_dir, request_id, *, clock=lambda: datetime.now(timezone.utc)
):
    import sys

    if str(REPO_ROOT) not in sys.path:
        sys.path.insert(0, str(REPO_ROOT))
    from lib_candle import open_database_for_read, load_raw_candles

    requested_at = clock()
    day = requested_at.astimezone(timezone.utc).date() - timedelta(days=1)
    frames = {}

    def raw(symbol, timeframe):
        key = symbol, timeframe
        if key not in frames:
            # One symbol's potentially multi-year 5m history is enough. The
            # iteration below groups parameters so the cache stays bounded.
            frames.clear()
            with closing(open_database_for_read(timeframe, data_dir=data_dir)) as db:
                frames[key] = load_raw_candles(
                    timeframe,
                    symbol,
                    end=datetime.combine(day + timedelta(days=1), datetime.min.time()),
                    data_dir=data_dir,
                    connection=db,
                )
        return frames[key]

    by_key = {
        p.key: evaluate(p, day, data_dir, raw)
        for p in sorted(shortlist.parameters, key=lambda p: p.symbol)
    }
    results = tuple(by_key[p.key] for p in shortlist.parameters)
    unavailable = sum(r.state == "UNAVAILABLE" for r in results)
    return StudySnapshot(
        run_id=uuid4().hex,
        request=StudyRequest(
            app_id=shortlist.app_id,
            request_id=request_id,
            shortlist_version=shortlist.shortlist_version,
            requested_at=requested_at,
        ),
        shortlist=shortlist,
        methodology_version=shortlist.methodology_version,
        calculated_at=clock(),
        cutoff_date=day,
        completion_status="failed"
        if unavailable == len(results)
        else "partial"
        if unavailable
        else "complete",
        results=results,
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=["live"])
    parser.add_argument("--shortlist", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--data-dir", type=Path, required=True)
    parser.add_argument("--request-id", required=True)
    args = parser.parse_args()
    shortlist_path = args.shortlist.resolve()
    output_path = args.output.resolve()
    if (
        shortlist_path.suffix.lower() != ".json"
        or shortlist_path.name.lower() == "active.json"
        or output_path.suffix.lower() != ".json"
        or output_path.name.lower() == "active.json"
        or output_path == shortlist_path
    ):
        parser.error(
            "Use an immutable version JSON and a separate snapshot JSON destination"
        )
    shortlist = StudyShortlist.model_validate_json(shortlist_path.read_bytes())
    if output_path == Path(shortlist.source_artifact.artifact_path).resolve():
        parser.error("Snapshot must not replace its source research artifact")
    snapshot = evaluate_shortlist(shortlist, args.data_dir, args.request_id)
    temporary = output_path.with_name(output_path.name + "." + uuid4().hex + ".tmp")
    try:
        temporary.write_text(snapshot.model_dump_json(), encoding="utf-8")
        os.replace(temporary, output_path)
    finally:
        temporary.unlink(missing_ok=True)


if __name__ == "__main__":
    main()
