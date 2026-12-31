#!/usr/bin/env python3
"""Study Futures USDT-pair returns after low realized volatility.

Volatility is the sample standard deviation of 180 daily log returns,
annualized with sqrt(365). Each completed day's volatility is ranked against
all *earlier* valid volatility windows. By default, the bottom 5%, 10%, and
15% are studied in that order after at least 360 earlier windows exist.

For each forward horizon, the first qualifying signal is kept and later signals
are ignored until that event's exit date. Each horizon has an independent
schedule. Forward close-to-close returns are percentages, and their excess
over the same symbol's unconditional average for that horizon is reported in
percentage points. All forward returns use completed UTC daily candles from
the local Binance USD-M Futures DuckDB store, loaded in one bulk read. By default, distinct historical symbols in crypto
batches.db with stored Futures USDT daily history are analyzed alphabetically.
Batch dates do not restrict the researched candle history.
The complete sweep is published as a versioned DuckDB snapshot and consolidated
JSON companion, without redundant per-symbol files.
The strategy parameter is the window, prior-history requirement, percentile
and horizon across all markets. Individual market evidence is retained;
the minimum of 41 closed trades applies only to the pooled parameter.
"""

from __future__ import annotations

import argparse
import math
import sys
import uuid
from contextlib import closing
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable, Sequence

import numpy as np
import pandas as pd

PROJECT_ROOT = Path(__file__).resolve().parents[2]
RESEARCH_DIR = Path(__file__).resolve().parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))
if str(RESEARCH_DIR) not in sys.path:
    sys.path.insert(0, str(RESEARCH_DIR))
from lib_candle import open_database_for_read  # noqa: E402
from core import volatility_study  # noqa: E402

# Keep the study's existing calculation and artifact API available to callers.
from core.volatility_study import (  # noqa: E402, F401
    add_relative_event_returns,
    apply_percentile_threshold,
    build_parser,
    build_summary,
    build_volatility_history,
    compute_symbol,
    configure_output_encoding,
    DEFAULT_BATCHES_DB,
    DEFAULT_FUTURES_DATA_DIR,
    DEFAULT_MIN_HISTORY_WINDOWS,
    DEFAULT_OUTPUT_DIR,
    DEFAULT_PERCENTILE_THRESHOLDS,
    DEFAULT_WORKERS,
    evaluation_output_filenames,
    EVENT_COLUMNS,
    FORWARD_HORIZONS,
    is_futures_usdt_symbol,
    json_safe,
    load_batch_symbols,
    LOW_VOLATILITY_EXTENSION_TYPES,
    LOW_VOLATILITY_STUDY,
    LowVolatilityArtifact,
    MARKET_ID,
    METHODOLOGY_VERSION,
    parse_percentile_thresholds,
    parse_window_grid,
    persist_symbol,
    prepare_research_candles,
    print_final_counts,
    print_top_market_group_sets,
    RESEARCH_PROFILE,
    resolve_research_universe,
    SCHEMA_VERSION,
    select_events,
    SOURCE_LABEL,
    summarize_series,
    SWEEP_JSON_SCHEMA_VERSION,
    SymbolResult,
    threshold_output_filename,
    ThresholdResult,
    TRADE_CORE_TYPES,
    VOLATILITY_SPIKE_STUDY,
    VolatilityStudy,
    WindowResult,
    write_outputs,
)


def load_research_histories(
    symbols: Sequence[str], data_dir: Path, cutoff: datetime,
) -> dict[str, pd.DataFrame]:
    """Read the low-volatility study's completed daily OHLC in one query."""
    cutoff_utc = pd.Timestamp(cutoff)
    if cutoff_utc.tzinfo is None:
        raise ValueError("cutoff must be timezone-aware")
    end = cutoff_utc.tz_convert("UTC").normalize().tz_localize(None).to_pydatetime()
    if not symbols:
        return {}
    with closing(open_database_for_read("1d", data_dir=data_dir)) as connection:
        raw = connection.execute("""
            SELECT symbol, open_time AS "Open time", open AS "Open", high AS "High",
                   low AS "Low", close AS "Close"
            FROM candles WHERE symbol IN (SELECT unnest(?::VARCHAR[])) AND open_time < ?
            ORDER BY symbol, open_time
        """, [list(symbols), end]).fetchdf()
    print(f"Daily data loaded:   {len(raw):,} candles across {raw['symbol'].nunique():,} symbols", flush=True)
    return {symbol: rows.drop(columns="symbol").reset_index(drop=True)
            for symbol, rows in raw.groupby("symbol", sort=False)}


class LiveModeError(ValueError):
    """Invalid live input or a live run that cannot be published."""


class LiveCutoffChanged(LiveModeError):
    """The required completed UTC day changed during a live run."""


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


def _live_contracts():
    from core import output_contracts
    return output_contracts


def _live_candle_store():
    if str(PROJECT_ROOT) not in sys.path:
        sys.path.insert(0, str(PROJECT_ROOT))
    import lib_candle
    return lib_candle


def load_published_shortlist(path: Path):
    """Validate one immutable Low Volatility version, never an active pointer."""
    contracts = _live_contracts()
    resolved = path.expanduser().resolve()
    if resolved.name.lower() == "active.json":
        raise LiveModeError("--shortlist must be an immutable version, not active.json")
    if not resolved.is_file():
        raise LiveModeError(f"Shortlist version file not found: {resolved}")
    try:
        shortlist = contracts.LowVolatilityPublishedShortlist.model_validate_json(
            resolved.read_bytes()
        )
    except (OSError, ValueError) as exc:
        raise LiveModeError(f"Invalid Low Volatility shortlist file {resolved}: {exc}") from exc
    if shortlist.methodology_version != contracts.LOW_VOLATILITY_METHODOLOGY_VERSION:
        raise LiveModeError("Legacy Spot shortlist cannot be evaluated with Futures candles; publish a Futures shortlist first")
    return shortlist


def database_history_to_candles(raw: pd.DataFrame, symbol: str, required_day: date) -> pd.DataFrame:
    """Normalize completed UTC Futures daily closes without compressing date gaps."""
    if not {"Open time", "Close time", "Close"} <= set(raw.columns):
        raise ValueError(f"{symbol} daily candles are missing Open time, Close time, or Close")
    if raw.empty:
        raise FileNotFoundError(f"No local Futures daily candles found for {symbol}")
    timestamps = pd.to_datetime(raw["Open time"], errors="coerce", utc=True)
    if timestamps.isna().any():
        raise ValueError(f"{symbol} contains an invalid daily open timestamp")
    completed = timestamps < pd.Timestamp(required_day + timedelta(days=1), tz="UTC")
    timestamps = timestamps.loc[completed].dt.tz_convert(None)
    if not timestamps.eq(timestamps.dt.normalize()).all():
        raise ValueError(f"{symbol} contains an off-grid completed daily candle")
    close_times = pd.to_datetime(raw.loc[completed, "Close time"], errors="coerce", utc=True)
    if close_times.isna().any():
        raise ValueError(f"{symbol} contains an invalid completed daily close timestamp")
    close_times = close_times.dt.tz_convert(None)
    if ((close_times < timestamps + pd.Timedelta(1, unit="D") - pd.Timedelta(1, unit="s")) |
            (close_times >= timestamps + pd.Timedelta(1, unit="D"))).any():
        raise ValueError(f"{symbol} contains an off-grid completed daily close timestamp")
    candles = pd.DataFrame({
        "date": timestamps.to_numpy(),
        "Close": pd.to_numeric(raw.loc[completed, "Close"], errors="coerce").to_numpy(),
    })
    if candles["date"].duplicated().any():
        raise ValueError(f"{symbol} contains duplicate completed daily candles")
    closes = candles["Close"].to_numpy(dtype="float64")
    if not np.isfinite(closes).all() or (closes <= 0).any():
        raise ValueError(f"{symbol} contains a non-finite or non-positive completed close")
    return candles.set_index("date")[["Close"]].sort_index()


def _live_coverage(candles: pd.DataFrame, source_path: Path) -> dict[str, Any]:
    coverage: dict[str, Any] = {
        "source": str(source_path), "source_timeframe": "1d", "source_market": MARKET_ID,
        "history_start": None, "history_end": None,
        "observed_candle_count": len(candles), "missing_calendar_days": None,
    }
    if not candles.empty:
        first, last = candles.index[0].date(), candles.index[-1].date()
        coverage.update(history_start=first.isoformat(), history_end=last.isoformat(),
                        missing_calendar_days=(last - first).days + 1 - len(candles))
    return coverage


def _live_unavailable(parameter, reason_code: str, reason: str, *,
                      candle_date: date | None = None,
                      evidence: dict[str, Any] | None = None):
    return _live_contracts().LowVolatilityLiveEvaluationResult(
        parameter=parameter, latest_completed_candle_date=candle_date,
        state="UNAVAILABLE", reason_code=reason_code, reason=reason[:500],
        evidence=evidence or {},
    )


def _live_unavailable_group(parameters, reason_code: str, reason: str, *,
                            candle_date: date | None = None,
                            evidence: dict[str, Any] | None = None):
    return [_live_unavailable(parameter, reason_code, reason,
                              candle_date=candle_date, evidence=evidence)
            for parameter in parameters]


def _finite_or_none(value: Any) -> float | None:
    number = float(value)
    return number if math.isfinite(number) else None


def evaluate_live_symbol(candles: pd.DataFrame, parameters: Sequence[Any],
                         required_day: date, source_path: Path) -> list[Any]:
    """Evaluate exact parameter tuples, sharing ranked and threshold histories."""
    if not parameters:
        return []
    symbol = parameters[0].symbol
    if any(parameter.symbol != symbol for parameter in parameters):
        raise LiveModeError("evaluate_live_symbol requires one symbol per call")
    candles = candles.loc[candles.index.date <= required_day].sort_index()
    coverage = _live_coverage(candles, source_path)
    required_timestamp = pd.Timestamp(required_day)
    groups: dict[tuple[int, int], list[Any]] = {}
    for parameter in parameters:
        groups.setdefault((parameter.volatility_window_days,
                           parameter.minimum_prior_history_windows), []).append(parameter)
    results = {}
    for (window, minimum), group in groups.items():
        span = (required_day - candles.index[0].date()).days if not candles.empty else -1
        if window > span:
            try:
                window_start = (required_day - timedelta(days=window)).isoformat()
            except (OverflowError, ValueError):
                window_start = None
            valid_returns = int((candles.index.to_series().diff() == pd.Timedelta(1, unit="D")).sum())
            evidence = {**coverage, "required_completed_candle_date": required_day.isoformat(),
                        "volatility_window_start": window_start,
                        "volatility_window_end": required_day.isoformat(),
                        "valid_return_count": valid_returns,
                        "minimum_prior_history_windows": minimum}
            unavailable = _live_unavailable_group(
                group, "missing_input", f"{symbol}: insufficient candles for {window} daily returns",
                candle_date=required_day, evidence=evidence)
            results.update((item.parameter.key, item) for item in unavailable)
            continue
        try:
            reference = pd.date_range(end=required_timestamp, periods=window + 1, freq="D")
            window_closes = candles["Close"].reindex(reference)
            valid_returns = int((window_closes.notna() & window_closes.shift(1).notna()).sum())
        except Exception as exc:
            unavailable = _live_unavailable_group(
                group, "evaluation_error", f"{symbol} window {window} preparation failed: {exc}",
                candle_date=required_day, evidence=coverage)
            results.update((item.parameter.key, item) for item in unavailable)
            continue
        common = {**coverage, "required_completed_candle_date": required_day.isoformat(),
                  "volatility_window_start": reference[0].date().isoformat(),
                  "volatility_window_end": required_day.isoformat(),
                  "valid_return_count": valid_returns,
                  "minimum_prior_history_windows": minimum}
        if valid_returns < window:
            unavailable = _live_unavailable_group(
                group, "missing_input", f"{symbol}: incomplete {window}-return window",
                candle_date=required_day, evidence=common)
            results.update((item.parameter.key, item) for item in unavailable)
            continue
        horizons = tuple(sorted({parameter.forward_horizon_days for parameter in group}))
        try:
            ranked = build_volatility_history(candles, window, minimum, None,
                                              requested_horizons=horizons)
            current_rows = ranked.loc[ranked["date"].eq(required_day)]
        except Exception as exc:
            unavailable = _live_unavailable_group(
                group, "evaluation_error", f"{symbol} window {window} ranking failed: {exc}",
                candle_date=required_day, evidence=common)
            results.update((item.parameter.key, item) for item in unavailable)
            continue
        common.update(
            ranked_history_start=ranked.iloc[0]["date"].isoformat() if not ranked.empty else None,
            ranked_history_end=ranked.iloc[-1]["date"].isoformat() if not ranked.empty else None,
            ranked_day_count=len(ranked),
        )
        if len(current_rows) != 1:
            calendar_close = candles["Close"].reindex(
                pd.date_range(candles.index.min(), required_timestamp, freq="D"))
            daily_returns = np.log(calendar_close / calendar_close.shift(1))
            prior_volatility = daily_returns.rolling(
                window, min_periods=window).std(ddof=1).iloc[:-1]
            common["prior_volatility_windows"] = int(np.isfinite(prior_volatility).sum())
            unavailable = _live_unavailable_group(
                group, "missing_input", f"{symbol}: no rank for {required_day}; check prior history",
                candle_date=required_day, evidence=common)
            results.update((item.parameter.key, item) for item in unavailable)
            continue
        for threshold in dict.fromkeys(parameter.percentile_threshold_pct for parameter in group):
            threshold_group = [parameter for parameter in group
                               if parameter.percentile_threshold_pct == threshold]
            requested_horizons = tuple(sorted({parameter.forward_horizon_days
                                               for parameter in threshold_group}))
            try:
                selected, _ = select_events(
                    apply_percentile_threshold(ranked, threshold),
                    requested_horizons=requested_horizons)
                latest_rows = selected.loc[selected["date"].eq(required_day)]
                if len(latest_rows) != 1:
                    raise ValueError("required day is absent from selected ranked history")
                latest = latest_rows.iloc[0]
                count = int(latest["prior_volatility_windows"])
                rank = float(latest["volatility_history_percentile_pct"])
                median = float(latest["prior_median_volatility_pct"])
                ratio = _finite_or_none(latest["volatility_vs_prior_median_pct"])
                qualified = bool(latest["is_historically_low_volatility"])
                evidence = {**common, "evaluated_candle_date": required_day.isoformat(),
                            "evaluated_close_usdt": float(latest["close_usdt"]),
                            "annualized_realized_volatility_pct": float(
                                latest["annualized_realized_volatility_pct"]),
                            "prior_volatility_windows": count,
                            "prior_median_volatility_pct": median,
                            "volatility_vs_prior_median_pct": ratio,
                            "volatility_vs_prior_median_unavailable_reason":
                                "zero_prior_median" if median == 0 else
                                "non_finite_ratio" if ratio is None else None,
                            "percentile_numerator": int(round(rank * count / 100)),
                            "volatility_history_percentile_pct": rank,
                            "percentile_threshold_pct": float(threshold),
                            "raw_condition_met": qualified}
                for parameter in threshold_group:
                    horizon = parameter.forward_horizon_days
                    selected_column = f"is_selected_{horizon}d_event"
                    chosen = bool(latest[selected_column])
                    detail = {**evidence, "selected_for_horizon": chosen,
                              "overlap_suppressed": qualified and not chosen,
                              "expected_exit_date": (required_day + timedelta(days=horizon)).isoformat(),
                              "blocking_selected_date": None, "blocked_until_date": None}
                    if chosen:
                        state, code, reason = "BUY", "triggered", "Latest low-volatility event selected for this horizon"
                    elif qualified:
                        prior = selected.loc[selected["date"].lt(required_day) & selected[selected_column]]
                        if prior.empty:
                            raise ValueError("overlap suppression has no preceding selected event")
                        blocking = prior.iloc[-1]["date"]
                        detail["blocking_selected_date"] = blocking.isoformat()
                        detail["blocked_until_date"] = (blocking + timedelta(days=horizon)).isoformat()
                        state, code, reason = "NO BUY", "overlap_suppressed", "Prior event still blocks this horizon"
                    else:
                        state, code, reason = "NO BUY", "not_triggered", "Volatility rank exceeds threshold"
                    results[parameter.key] = _live_contracts().LowVolatilityLiveEvaluationResult(
                        parameter=parameter, latest_completed_candle_date=required_day,
                        state=state, reason_code=code, reason=reason, evidence=detail)
            except Exception as exc:
                unavailable = _live_unavailable_group(
                    threshold_group, "evaluation_error",
                    f"{symbol} selection failed (window {window}, threshold {threshold}): {exc}",
                    candle_date=required_day, evidence=common)
                results.update((item.parameter.key, item) for item in unavailable)
    return [results[parameter.key] for parameter in parameters]


def evaluate_live_shortlist(shortlist, *, data_dir: Path = DEFAULT_FUTURES_DATA_DIR,
                            request_id: str | None = None, clock=utcnow):
    """Read each symbol once and return one result per immutable identity."""
    contracts = _live_contracts()
    shortlist = contracts.LowVolatilityPublishedShortlist.model_validate(shortlist)
    if shortlist.methodology_version != METHODOLOGY_VERSION:
        raise LiveModeError("Legacy Spot shortlist cannot be evaluated with Futures candles; publish a Futures shortlist first")
    data_dir = Path(data_dir).resolve()
    if data_dir.is_relative_to((DEFAULT_FUTURES_DATA_DIR / "spot").resolve()):
        raise LiveModeError("Low Volatility live evaluation requires a Futures candle root, not the Spot store")
    requested_at = clock()
    required_day = contracts.latest_completed_utc_daily_candle(requested_at)
    request = contracts.LowVolatilityLiveEvaluationRequest(
        request_id=(request_id if request_id is not None else
                    f"low-volatility-live-{uuid.uuid4().hex}"),
        app_id="low-volatility", shortlist_version=shortlist.shortlist_version,
        requested_at=requested_at)
    by_symbol: dict[str, list[Any]] = {}
    for parameter in shortlist.parameters:
        by_symbol.setdefault(parameter.symbol, []).append(parameter)
    result_map = {}
    candle_store = _live_candle_store()
    source_path = candle_store.db_path_for_interval("1d", data_dir=data_dir).resolve()
    connection = None
    try:
        try:
            connection = candle_store.open_database_for_read("1d", data_dir=data_dir)
        except FileNotFoundError as exc:
            unavailable = _live_unavailable_group(shortlist.parameters, "missing_input",
                f"Local Futures daily candle store unavailable: {exc}",
                evidence=_live_coverage(pd.DataFrame(), source_path))
            result_map.update((item.parameter.key, item) for item in unavailable)
        except Exception as exc:
            unavailable = _live_unavailable_group(shortlist.parameters, "evaluation_error",
                f"Cannot open local Futures daily candle store: {exc}",
                evidence=_live_coverage(pd.DataFrame(), source_path))
            result_map.update((item.parameter.key, item) for item in unavailable)
        else:
            exclusive_end = datetime.combine(required_day + timedelta(days=1), datetime.min.time())
            for symbol, parameters in by_symbol.items():
                try:
                    raw = candle_store.load_raw_candles(
                        "1d", symbol, end=exclusive_end, data_dir=data_dir,
                        connection=connection)
                    daily = database_history_to_candles(raw, symbol, required_day)
                except FileNotFoundError as exc:
                    unavailable = _live_unavailable_group(parameters, "missing_input", str(exc),
                        evidence=_live_coverage(pd.DataFrame(), source_path))
                except Exception as exc:
                    unavailable = _live_unavailable_group(parameters, "evaluation_error",
                        f"{symbol} candle preparation failed: {exc}",
                        evidence=_live_coverage(pd.DataFrame(), source_path))
                else:
                    coverage = _live_coverage(daily, source_path)
                    if daily.empty:
                        unavailable = _live_unavailable_group(parameters, "missing_input",
                            f"{symbol}: no completed local candles", evidence=coverage)
                    elif daily.index[-1].date() < required_day:
                        newest = daily.index[-1].date()
                        unavailable = _live_unavailable_group(parameters, "stale_input",
                            f"{symbol}: last candle {newest}; need {required_day} UTC",
                            candle_date=newest, evidence={**coverage,
                                "required_completed_candle_date": required_day.isoformat()})
                    else:
                        try:
                            unavailable = evaluate_live_symbol(daily, parameters,
                                                               required_day, source_path)
                        except Exception as exc:
                            unavailable = _live_unavailable_group(parameters, "evaluation_error",
                                f"{symbol} evaluation failed: {exc}",
                                candle_date=required_day, evidence=coverage)
                result_map.update((item.parameter.key, item) for item in unavailable)
    finally:
        if connection is not None:
            connection.close()
    calculated_at = clock()
    if contracts.latest_completed_utc_daily_candle(calculated_at) != required_day:
        raise LiveCutoffChanged("UTC daily-candle boundary changed during evaluation; output was not replaced")
    results = [result_map[parameter.key] for parameter in shortlist.parameters]
    errors = sum(result.reason_code == "evaluation_error" for result in results)
    completion_status = "failed" if errors == len(results) else "partial" if errors else "complete"
    return contracts.LowVolatilityLiveEvaluationSnapshot(
        run_id=f"low-volatility-run-{uuid.uuid4().hex}", request=request,
        shortlist=shortlist, methodology_version=shortlist.methodology_version,
        calculated_at=calculated_at, completion_status=completion_status,
        results=results)


def write_live_snapshot(snapshot, output_path: Path, *, clock=utcnow) -> Path:
    """Validate JSON, then write the destination while cutoff is fixed."""
    contracts = _live_contracts()
    validated = contracts.LowVolatilityLiveEvaluationSnapshot.model_validate_json(
        snapshot.model_dump_json())
    serialized = validated.model_dump_json(indent=2) + "\n"
    destination = output_path.expanduser().resolve()
    destination.parent.mkdir(parents=True, exist_ok=True)
    required_day = contracts.latest_completed_utc_daily_candle(validated.request.requested_at)
    if contracts.latest_completed_utc_daily_candle(clock()) != required_day:
        raise LiveCutoffChanged("UTC daily-candle boundary changed before publication; output was not replaced")
    with destination.open("w", encoding="utf-8", newline="\n") as output:
        output.write(serialized)
    return destination


def build_live_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog=f"{Path(__file__).name} live",
        description="Evaluate only an immutable Low Volatility shortlist from local Futures daily candles.",
        epilog="This read-only indicator does not download candles, resolve active.json, or place orders.",
    )
    parser.add_argument("--shortlist", type=Path, required=True,
                        help="Immutable Low Volatility shortlist version JSON.")
    parser.add_argument("--output", type=Path, required=True,
                        help="Destination for the live snapshot JSON.")
    parser.add_argument("--data-dir", type=Path, default=DEFAULT_FUTURES_DATA_DIR,
                        help=f"Local Futures candle root. Default: {DEFAULT_FUTURES_DATA_DIR}")
    parser.add_argument("--request-id", default=None, help="Optional request ID.")
    return parser


def _validate_live_output_path(destination: Path, shortlist_path: Path,
                               data_dir: Path, shortlist) -> None:
    if destination.suffix.lower() != ".json":
        raise LiveModeError("--output must use a .json extension")
    if destination == shortlist_path or destination.name.lower() == "active.json":
        raise LiveModeError("--output must not replace a shortlist manifest or active pointer")
    if shortlist_path.parent.name.lower() == "versions" and destination.parent == shortlist_path.parent:
        raise LiveModeError("--output must be outside immutable shortlist versions")
    if destination.is_relative_to(DEFAULT_OUTPUT_DIR.resolve()) or destination.is_relative_to(data_dir):
        raise LiveModeError("--output must be outside research outputs and source data")
    source = Path(shortlist.source_artifact.artifact_path).expanduser()
    source = (source if source.is_absolute() else PROJECT_ROOT / source).resolve()
    if destination in {source, source.with_suffix(".json")}:
        raise LiveModeError("--output must not replace the source artifact or companion")


def run_live_cli(args: argparse.Namespace) -> int:
    shortlist_path = args.shortlist.expanduser().resolve()
    output_path = args.output.expanduser().resolve()
    data_dir = args.data_dir.expanduser().resolve()
    try:
        shortlist = load_published_shortlist(shortlist_path)
        _validate_live_output_path(output_path, shortlist_path, data_dir, shortlist)
        snapshot = evaluate_live_shortlist(shortlist, data_dir=data_dir,
                                           request_id=args.request_id)
        destination = write_live_snapshot(snapshot, output_path)
    except (LiveModeError, ImportError, OSError, ValueError) as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 1
    required_day = _live_contracts().latest_completed_utc_daily_candle(snapshot.request.requested_at)
    print("\nLOW VOLATILITY LIVE EVALUATION COMPLETE")
    print(f"Shortlist version:       {shortlist.shortlist_version}")
    print(f"Expected completed day:  {required_day.isoformat()}")
    print(f"Completion status:       {snapshot.completion_status}")
    print(f"Evaluated parameters:    {len(snapshot.results):,}")
    print(f"BUY parameters:          {snapshot.triggered_parameter_count:,}")
    print(f"Triggered markets:       {snapshot.triggered_market_count:,}")
    print(f"NO BUY parameters:       {sum(item.state == 'NO BUY' for item in snapshot.results):,}")
    print(f"Unavailable parameters:  {sum(item.state == 'UNAVAILABLE' for item in snapshot.results):,}")
    print(f"Snapshot:                 {destination}")
    return 0


def main(
    argv: list[str] | None = None, *, study: VolatilityStudy = LOW_VOLATILITY_STUDY,
    history_loader: Callable[[Sequence[str], Path, datetime], dict[str, pd.DataFrame]] | None = None,
) -> int:
    effective_argv = list(sys.argv[1:] if argv is None else argv)
    if not study.upper_tail and effective_argv and effective_argv[0] == "live":
        configure_output_encoding()
        return run_live_cli(build_live_parser().parse_args(effective_argv[1:]))
    return volatility_study.run_sweep(
        effective_argv, study=study,
        history_loader=history_loader if history_loader is not None else load_research_histories,
    )


if __name__ == "__main__":
    raise SystemExit(main())
