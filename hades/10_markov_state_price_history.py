#!/usr/bin/env python3
"""
Test whether a simple Markov state built from daily price history has
out-of-sample predictive power.

Default use:
    python "regime research/hades/10_markov_state_price_history.py"

The script reads every CSV in Strategies/data/4h_binance by default. Each bar is
assigned a state from its close-to-close return bucket. For each test bar, the
script only uses already matured historical transitions from the same current
state to estimate the next-bar expected return, then records whether that
state-conditional expectation had predictive value.
The final individual-set table ranks net returns on active out-of-sample
signals, excluding flat predictions.
"""

from __future__ import annotations

import argparse
import math
import sys
from pathlib import Path
from typing import Optional

import numpy as np
import pandas as pd


PROJECT_ROOT = Path(__file__).resolve().parents[2]
RESEARCH_DIR = Path(__file__).resolve().parent
if str(RESEARCH_DIR) not in sys.path:
    sys.path.insert(0, str(RESEARCH_DIR))
from core.parameter_preview import print_top_individual_sets  # noqa: E402

DEFAULT_DATA_DIR = PROJECT_ROOT / "Strategies" / "data" / "4h_binance"
DEFAULT_OUTPUT_DIR = (
    PROJECT_ROOT / "regime research" / "output"
)
DEFAULT_THRESHOLDS = "-0.05,-0.02,0,0.02,0.05"
TRADING_DAYS_PER_YEAR = 365


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Build return-bucket Markov states from daily Binance price history "
            "and test next-bar predictive power out of sample."
        )
    )
    parser.add_argument(
        "--data-dir",
        type=Path,
        default=DEFAULT_DATA_DIR,
        help=f"Folder containing OHLCV CSV files. Default: {DEFAULT_DATA_DIR}",
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=DEFAULT_OUTPUT_DIR,
        help=f"Folder for result CSVs. Default: {DEFAULT_OUTPUT_DIR}",
    )
    parser.add_argument(
        "--state-thresholds",
        default=DEFAULT_THRESHOLDS,
        help=(
            "Comma-separated close-to-close return thresholds used to create "
            "states. Default: -0.05,-0.02,0,0.02,0.05"
        ),
    )
    parser.add_argument(
        "--horizon-bars",
        type=int,
        default=1,
        help="Forward bars to predict. Default: 1.",
    )
    parser.add_argument(
        "--min-train-bars",
        type=int,
        default=252,
        help="Minimum matured historical transitions before testing a bar. Default: 252.",
    )
    parser.add_argument(
        "--lookback-bars",
        type=int,
        default=0,
        help=(
            "Rolling history length for transition estimates. Use 0 for expanding "
            "history. Default: 0."
        ),
    )
    parser.add_argument(
        "--min-state-samples",
        type=int,
        default=20,
        help="Minimum prior transitions from the current state required. Default: 20.",
    )
    parser.add_argument(
        "--min-edge",
        type=float,
        default=0.0,
        help=(
            "Minimum absolute expected forward return required to take a long/short "
            "signal. Default: 0.0."
        ),
    )
    parser.add_argument(
        "--fee-bps",
        type=float,
        default=0.0,
        help=(
            "Simple friction in basis points subtracted from each active signal "
            "return. Default: 0."
        ),
    )
    parser.add_argument(
        "--symbols",
        nargs="*",
        default=None,
        help="Optional symbol stems to include, for example BTCUSDT ETHUSDT.",
    )
    parser.add_argument(
        "--max-symbols",
        type=int,
        default=None,
        help="Optional cap on number of CSV files processed, useful for quick tests.",
    )
    parser.add_argument(
        "--write-predictions",
        action="store_true",
        help="Write the full out-of-sample prediction table. This can be large.",
    )
    parser.add_argument(
        "--top",
        type=int,
        default=15,
        help="Number of top symbols to print by net strategy return. Default: 15.",
    )
    parser.add_argument(
        "--min-top-signals",
        type=int,
        default=100,
        help=(
            "Minimum active signals required for a symbol to appear in the console "
            "top table. CSV outputs remain unfiltered. Default: 100."
        ),
    )
    return parser.parse_args()


def find_column(columns: pd.Index, candidates: tuple[str, ...]) -> Optional[str]:
    normalized = {"".join(ch.lower() for ch in str(col) if ch.isalnum()): col for col in columns}
    for candidate in candidates:
        key = "".join(ch.lower() for ch in candidate if ch.isalnum())
        if key in normalized:
            return normalized[key]
    return None


def parse_thresholds(raw: str) -> list[float]:
    thresholds = [float(part.strip()) for part in raw.split(",") if part.strip()]
    if not thresholds:
        raise ValueError("At least one state threshold is required.")

    thresholds = sorted(set(thresholds))
    if len(thresholds) < 1:
        raise ValueError("At least one unique state threshold is required.")
    return thresholds


def format_return(value: float) -> str:
    return f"{value * 100:.2f}%"


def build_state_definitions(thresholds: list[float]) -> pd.DataFrame:
    bounds = [-math.inf, *thresholds, math.inf]
    rows: list[dict[str, object]] = []
    for state_id, (lower, upper) in enumerate(zip(bounds[:-1], bounds[1:])):
        state = f"S{state_id}"
        if math.isinf(lower):
            description = f"return <= {format_return(upper)}"
            lower_value: Optional[float] = None
            upper_value: Optional[float] = upper
        elif math.isinf(upper):
            description = f"return > {format_return(lower)}"
            lower_value = lower
            upper_value = None
        else:
            description = f"{format_return(lower)} < return <= {format_return(upper)}"
            lower_value = lower
            upper_value = upper
        rows.append(
            {
                "state_id": state_id,
                "state": state,
                "lower_return_exclusive": lower_value,
                "upper_return_inclusive": upper_value,
                "description": description,
            }
        )
    return pd.DataFrame(rows)


def assign_states(returns: np.ndarray, thresholds: list[float]) -> np.ndarray:
    states = np.full(len(returns), -1, dtype=np.int16)
    valid = np.isfinite(returns)
    states[valid] = np.searchsorted(thresholds, returns[valid], side="right")
    return states


def load_price_history(path: Path) -> pd.DataFrame:
    df = pd.read_csv(path)
    time_col = find_column(df.columns, ("Open time", "open_time", "timestamp", "datetime", "date"))
    close_col = find_column(df.columns, ("Close", "close"))
    if not time_col or not close_col:
        raise ValueError(
            "CSV must include time and close columns. "
            f"Found columns: {', '.join(map(str, df.columns))}"
        )

    out = df[[time_col, close_col]].copy()
    out.columns = ["open_time", "close"]
    out["open_time"] = pd.to_datetime(out["open_time"], errors="coerce")
    out["close"] = pd.to_numeric(out["close"], errors="coerce")
    out = out.dropna(subset=["open_time", "close"])
    out = out.loc[out["close"] > 0]
    out = out.sort_values("open_time").drop_duplicates("open_time", keep="last")
    return out.reset_index(drop=True)


def build_cumulative_stats(
    states: np.ndarray,
    future_returns: np.ndarray,
    num_states: int,
) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    n = len(states)
    counts = np.zeros((num_states, n + 1), dtype=np.int32)
    sums = np.zeros((num_states, n + 1), dtype=np.float64)
    positive_counts = np.zeros((num_states, n + 1), dtype=np.int32)

    valid_future = np.isfinite(future_returns)
    for state_id in range(num_states):
        mask = (states == state_id) & valid_future
        counts[state_id, 1:] = np.cumsum(mask, dtype=np.int32)
        sums[state_id, 1:] = np.cumsum(np.where(mask, future_returns, 0.0), dtype=np.float64)
        positive_counts[state_id, 1:] = np.cumsum(
            mask & (future_returns > 0),
            dtype=np.int32,
        )
    return counts, sums, positive_counts


def window_values(cumulative: np.ndarray, start: int, end: int) -> np.ndarray:
    if end < start:
        return np.zeros(cumulative.shape[0], dtype=cumulative.dtype)
    return cumulative[:, end + 1] - cumulative[:, start]


def build_symbol_predictions(
    symbol: str,
    df: pd.DataFrame,
    thresholds: list[float],
    horizon_bars: int,
    min_train_bars: int,
    lookback_bars: int,
    min_state_samples: int,
    min_edge: float,
    fee_bps: float,
) -> tuple[pd.DataFrame, np.ndarray]:
    close = df["close"].to_numpy(dtype=np.float64)
    dates = df["open_time"].to_numpy()
    returns = np.full(len(close), np.nan, dtype=np.float64)
    returns[1:] = close[1:] / close[:-1] - 1.0

    future_returns = np.full(len(close), np.nan, dtype=np.float64)
    future_returns[:-horizon_bars] = close[horizon_bars:] / close[:-horizon_bars] - 1.0

    states = assign_states(returns, thresholds)
    num_states = len(thresholds) + 1
    counts, sums, positive_counts = build_cumulative_stats(states, future_returns, num_states)

    target_states = np.full(len(states), -1, dtype=np.int16)
    target_states[:-horizon_bars] = states[horizon_bars:]
    transition_counts = np.zeros((num_states, num_states), dtype=np.int64)
    valid_transitions = (states >= 0) & (target_states >= 0)
    np.add.at(transition_counts, (states[valid_transitions], target_states[valid_transitions]), 1)

    rows: list[dict[str, object]] = []
    last_test_index = len(close) - horizon_bars - 1
    if last_test_index <= 1:
        return pd.DataFrame(), transition_counts

    start_index = max(1, min_train_bars + horizon_bars)
    for i in range(start_index, last_test_index + 1):
        current_state = int(states[i])
        realized = float(future_returns[i])
        if current_state < 0 or not math.isfinite(realized):
            continue

        train_end = i - horizon_bars
        train_start = 1 if lookback_bars <= 0 else max(1, train_end - lookback_bars + 1)

        state_counts = window_values(counts, train_start, train_end)
        state_sums = window_values(sums, train_start, train_end)
        state_positive = window_values(positive_counts, train_start, train_end)
        total_count = int(state_counts.sum())
        current_count = int(state_counts[current_state])
        if total_count < min_train_bars or current_count < min_state_samples:
            continue

        current_sum = float(state_sums[current_state])
        expected_return = current_sum / current_count
        unconditional_mean = float(state_sums.sum() / total_count)
        positive_probability = float(state_positive[current_state] / current_count)

        if expected_return > min_edge:
            prediction = 1
        elif expected_return < -min_edge:
            prediction = -1
        else:
            prediction = 0

        if unconditional_mean > min_edge:
            unconditional_prediction = 1
        elif unconditional_mean < -min_edge:
            unconditional_prediction = -1
        else:
            unconditional_prediction = 0

        gross_strategy_return = prediction * realized
        net_strategy_return = gross_strategy_return
        if prediction != 0:
            net_strategy_return -= fee_bps / 10_000.0

        baseline_return = unconditional_prediction * realized
        if unconditional_prediction != 0:
            baseline_return -= fee_bps / 10_000.0

        rows.append(
            {
                "symbol": symbol,
                "date": pd.Timestamp(dates[i]),
                "close": close[i],
                "state_id": current_state,
                "state": f"S{current_state}",
                "current_return": returns[i],
                "horizon_bars": horizon_bars,
                "forward_return": realized,
                "target_state_id": int(target_states[i]),
                "target_state": f"S{int(target_states[i])}" if target_states[i] >= 0 else "",
                "state_sample_count": current_count,
                "all_state_sample_count": total_count,
                "state_expected_forward_return": expected_return,
                "state_positive_probability": positive_probability,
                "unconditional_expected_forward_return": unconditional_mean,
                "prediction": prediction,
                "unconditional_prediction": unconditional_prediction,
                "strategy_return_gross": gross_strategy_return,
                "strategy_return_net": net_strategy_return,
                "unconditional_strategy_return_net": baseline_return,
                "correct_direction": (
                    int(np.sign(prediction) == np.sign(realized))
                    if prediction != 0 and realized != 0
                    else np.nan
                ),
            }
        )

    return pd.DataFrame(rows), transition_counts


def safe_mean(values: pd.Series) -> float:
    return float(values.mean()) if len(values) else math.nan


def safe_std(values: pd.Series) -> float:
    return float(values.std(ddof=1)) if len(values) > 1 else math.nan


def annualized_sharpe(values: pd.Series, horizon_bars: int) -> float:
    std = safe_std(values)
    if not math.isfinite(std) or std == 0:
        return math.nan
    annual_factor = math.sqrt(TRADING_DAYS_PER_YEAR / horizon_bars)
    return safe_mean(values) / std * annual_factor


def t_stat(values: pd.Series) -> float:
    std = safe_std(values)
    if not math.isfinite(std) or std == 0:
        return math.nan
    return safe_mean(values) / (std / math.sqrt(len(values)))


def binomial_two_sided_p(successes: int, trials: int) -> float:
    if trials <= 0:
        return math.nan
    z = (successes - 0.5 * trials) / math.sqrt(0.25 * trials)
    return math.erfc(abs(z) / math.sqrt(2.0))


def summarize_predictions(label: str, predictions: pd.DataFrame, horizon_bars: int) -> dict[str, object]:
    if predictions.empty:
        return {
            "symbol": label,
            "eligible_predictions": 0,
            "active_signals": 0,
        }

    active = predictions.loc[predictions["prediction"] != 0].copy()
    correct = active["correct_direction"].dropna()
    successes = int(correct.sum()) if len(correct) else 0
    trials = int(len(correct))
    net = predictions["strategy_return_net"]
    active_net = active["strategy_return_net"]
    baseline = predictions["unconditional_strategy_return_net"]

    return {
        "symbol": label,
        "start_date": predictions["date"].min(),
        "end_date": predictions["date"].max(),
        "eligible_predictions": int(len(predictions)),
        "active_signals": int(len(active)),
        "signal_coverage": float(len(active) / len(predictions)) if len(predictions) else math.nan,
        "long_signals": int((predictions["prediction"] == 1).sum()),
        "short_signals": int((predictions["prediction"] == -1).sum()),
        "flat_signals": int((predictions["prediction"] == 0).sum()),
        "directional_accuracy": float(successes / trials) if trials else math.nan,
        "directional_trials": trials,
        "directional_p_value_vs_50pct": binomial_two_sided_p(successes, trials),
        "mean_forward_return": safe_mean(predictions["forward_return"]),
        "positive_forward_rate": safe_mean((predictions["forward_return"] > 0).astype(float)),
        "mean_strategy_return_net": safe_mean(net),
        "mean_active_strategy_return_net": safe_mean(active_net),
        "mean_unconditional_strategy_return_net": safe_mean(baseline),
        "edge_vs_unconditional_return": safe_mean(net) - safe_mean(baseline),
        "strategy_t_stat": t_stat(net),
        "strategy_sharpe_ann": annualized_sharpe(net, horizon_bars),
        "active_strategy_t_stat": t_stat(active_net),
        "active_strategy_sharpe_ann": annualized_sharpe(active_net, horizon_bars),
        "avg_state_sample_count": safe_mean(predictions["state_sample_count"]),
        "median_state_sample_count": float(predictions["state_sample_count"].median()),
    }


def summarize_by_state(predictions: pd.DataFrame) -> pd.DataFrame:
    if predictions.empty:
        return pd.DataFrame()

    rows: list[dict[str, object]] = []
    for (state_id, state), group in predictions.groupby(["state_id", "state"], sort=True):
        active = group.loc[group["prediction"] != 0]
        rows.append(
            {
                "state_id": state_id,
                "state": state,
                "eligible_predictions": int(len(group)),
                "active_signals": int(len(active)),
                "mean_forward_return": safe_mean(group["forward_return"]),
                "positive_forward_rate": safe_mean((group["forward_return"] > 0).astype(float)),
                "mean_expected_forward_return": safe_mean(group["state_expected_forward_return"]),
                "mean_positive_probability_estimate": safe_mean(group["state_positive_probability"]),
                "mean_strategy_return_net": safe_mean(group["strategy_return_net"]),
                "directional_accuracy": safe_mean(active["correct_direction"].dropna()),
                "avg_state_sample_count": safe_mean(group["state_sample_count"]),
            }
        )
    return pd.DataFrame(rows)


def transition_matrix_to_frame(matrix: np.ndarray) -> pd.DataFrame:
    rows: list[dict[str, object]] = []
    row_sums = matrix.sum(axis=1)
    for source_id in range(matrix.shape[0]):
        for target_id in range(matrix.shape[1]):
            count = int(matrix[source_id, target_id])
            total = int(row_sums[source_id])
            rows.append(
                {
                    "source_state_id": source_id,
                    "source_state": f"S{source_id}",
                    "target_state_id": target_id,
                    "target_state": f"S{target_id}",
                    "transition_count": count,
                    "transition_probability": count / total if total else math.nan,
                }
            )
    return pd.DataFrame(rows)


def select_csv_files(data_dir: Path, symbols: Optional[list[str]], max_symbols: Optional[int]) -> list[Path]:
    files = sorted(data_dir.glob("*.csv"))
    if symbols:
        wanted = {symbol.upper().removesuffix(".CSV") for symbol in symbols}
        files = [path for path in files if path.stem.upper() in wanted]
    if max_symbols is not None:
        files = files[:max_symbols]
    return files


def main() -> None:
    args = parse_args()
    thresholds = parse_thresholds(args.state_thresholds)

    if args.horizon_bars < 1:
        raise ValueError("--horizon-bars must be >= 1.")
    if args.min_train_bars < 1:
        raise ValueError("--min-train-bars must be >= 1.")
    if args.min_state_samples < 1:
        raise ValueError("--min-state-samples must be >= 1.")
    if args.lookback_bars < 0:
        raise ValueError("--lookback-bars must be >= 0.")

    data_dir = args.data_dir.resolve()
    output_dir = args.output_dir.resolve()
    if not data_dir.exists():
        raise FileNotFoundError(f"Data folder not found: {data_dir}")

    csv_files = select_csv_files(data_dir, args.symbols, args.max_symbols)
    if not csv_files:
        raise FileNotFoundError(f"No CSV files found in {data_dir}")

    output_dir.mkdir(parents=True, exist_ok=True)
    state_defs = build_state_definitions(thresholds)
    state_defs.to_csv(output_dir / "markov_state_definitions.csv", index=False)

    all_predictions: list[pd.DataFrame] = []
    symbol_summaries: list[dict[str, object]] = []
    individual_sets: list[dict[str, object]] = []
    skipped: list[dict[str, object]] = []
    transition_counts = np.zeros((len(thresholds) + 1, len(thresholds) + 1), dtype=np.int64)

    print(f"Data dir: {data_dir}")
    print(f"CSV files selected: {len(csv_files)}")
    print(f"Output dir: {output_dir}")
    print(f"State thresholds: {thresholds}")

    for index, path in enumerate(csv_files, start=1):
        symbol = path.stem
        try:
            history = load_price_history(path)
            min_required_rows = args.min_train_bars + args.horizon_bars + 2
            if len(history) < min_required_rows:
                skipped.append(
                    {
                        "symbol": symbol,
                        "path": str(path),
                        "reason": f"not enough rows: {len(history)} < {min_required_rows}",
                    }
                )
                continue

            predictions, symbol_transitions = build_symbol_predictions(
                symbol=symbol,
                df=history,
                thresholds=thresholds,
                horizon_bars=args.horizon_bars,
                min_train_bars=args.min_train_bars,
                lookback_bars=args.lookback_bars,
                min_state_samples=args.min_state_samples,
                min_edge=args.min_edge,
                fee_bps=args.fee_bps,
            )
            transition_counts += symbol_transitions
            if predictions.empty:
                skipped.append(
                    {
                        "symbol": symbol,
                        "path": str(path),
                        "reason": "no eligible out-of-sample predictions",
                    }
                )
                continue

            all_predictions.append(predictions)
            summary = summarize_predictions(symbol, predictions, args.horizon_bars)
            summary["source_rows"] = int(len(history))
            symbol_summaries.append(summary)
            active_returns = predictions.loc[predictions["prediction"].ne(0), "strategy_return_net"]
            active_returns = active_returns.loc[np.isfinite(active_returns)]
            individual_sets.append({
                "symbol": symbol,
                "completed_count": len(active_returns),
                "mean_return_pct": 100 * safe_mean(active_returns),
                "median_return_pct": 100 * active_returns.median(),
            })
        except Exception as exc:
            skipped.append({"symbol": symbol, "path": str(path), "reason": str(exc)})
        finally:
            if index % 100 == 0 or index == len(csv_files):
                print(f"Processed {index}/{len(csv_files)} files...")

    symbol_results = pd.DataFrame(symbol_summaries)
    if not symbol_results.empty:
        symbol_results = symbol_results.sort_values(
            ["mean_strategy_return_net", "active_signals"],
            ascending=[False, False],
            na_position="last",
        )
    symbol_results.to_csv(output_dir / "markov_symbol_results.csv", index=False)

    skipped_df = pd.DataFrame(skipped)
    skipped_df.to_csv(output_dir / "markov_skipped_symbols.csv", index=False)

    transition_frame = transition_matrix_to_frame(transition_counts)
    transition_frame.to_csv(output_dir / "markov_transition_matrix.csv", index=False)

    if all_predictions:
        predictions_all = pd.concat(all_predictions, ignore_index=True)
        overall = pd.DataFrame(
            [summarize_predictions("ALL", predictions_all, args.horizon_bars)]
        )
        overall.to_csv(output_dir / "markov_overall_summary.csv", index=False)

        state_summary = summarize_by_state(predictions_all)
        state_summary = state_defs.merge(state_summary, on=["state_id", "state"], how="left")
        state_summary.to_csv(output_dir / "markov_state_summary.csv", index=False)

        if args.write_predictions:
            predictions_all.to_csv(output_dir / "markov_predictions.csv", index=False)

        overall_row = overall.iloc[0]
        print("")
        print("Overall out-of-sample summary")
        print(f"Eligible predictions: {int(overall_row['eligible_predictions']):,}")
        print(f"Active signals: {int(overall_row['active_signals']):,}")
        print(f"Directional accuracy: {overall_row['directional_accuracy']:.4f}")
        print(f"Mean net strategy return/bar: {overall_row['mean_strategy_return_net']:.6f}")
        print(
            "Mean unconditional wide_params_base return/bar: "
            f"{overall_row['mean_unconditional_strategy_return_net']:.6f}"
        )
        print(f"Edge vs unconditional/bar: {overall_row['edge_vs_unconditional_return']:.6f}")
        print(f"Annualized Sharpe: {overall_row['strategy_sharpe_ann']:.4f}")

        if not symbol_results.empty and args.top > 0:
            print("")
            display_results = symbol_results.loc[
                symbol_results["active_signals"] >= args.min_top_signals
            ]
            if display_results.empty:
                display_results = symbol_results
                min_signal_note = "no min-signal filter applied"
            else:
                min_signal_note = f"min {args.min_top_signals} active signals"
            print(
                f"Top {min(args.top, len(display_results))} symbols by mean net strategy return "
                f"({min_signal_note})"
            )
            cols = [
                "symbol",
                "eligible_predictions",
                "active_signals",
                "directional_accuracy",
                "mean_strategy_return_net",
                "edge_vs_unconditional_return",
                "strategy_sharpe_ann",
            ]
            print(display_results[cols].head(args.top).to_string(index=False))
    else:
        pd.DataFrame([{"symbol": "ALL", "eligible_predictions": 0, "active_signals": 0}]).to_csv(
            output_dir / "markov_overall_summary.csv",
            index=False,
        )
        pd.DataFrame().to_csv(output_dir / "markov_state_summary.csv", index=False)
        print("No eligible predictions were produced. Check skipped symbols for details.")

    print("")
    print("Wrote:")
    for filename in [
        "markov_state_definitions.csv",
        "markov_symbol_results.csv",
        "markov_overall_summary.csv",
        "markov_state_summary.csv",
        "markov_transition_matrix.csv",
        "markov_skipped_symbols.csv",
    ]:
        print(f"  {output_dir / filename}")
    if args.write_predictions:
        print(f"  {output_dir / 'markov_predictions.csv'}")

    individual = pd.DataFrame.from_records(individual_sets, columns=[
        "symbol", "completed_count", "mean_return_pct", "median_return_pct",
    ]).assign(
        horizon_bars=args.horizon_bars,
        lookback_bars=args.lookback_bars,
        min_train_bars=args.min_train_bars,
        min_state_samples=args.min_state_samples,
        min_edge_pct=100 * args.min_edge,
        fee_bps=args.fee_bps,
    )
    print(f"Individual rankings use active net out-of-sample returns (minimum {args.min_top_signals:,} active signals).")
    print("Lookback 0 means expanding history; flat predictions do not enter return statistics.")
    print_top_individual_sets(individual.loc[individual["completed_count"].ge(args.min_top_signals)], {
        "symbol": "Symbol",
        "lookback_bars": "Lookback (bars)",
        "horizon_bars": "Forward (bars)",
        "min_train_bars": "Min train",
        "min_state_samples": "Min state",
        "min_edge_pct": "Edge (%)",
        "fee_bps": "Fee (bps)",
    }, generated_count=len(individual))


if __name__ == "__main__":
    main()
