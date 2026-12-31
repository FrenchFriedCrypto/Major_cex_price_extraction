"""Shared daily realized-volatility calculations and sweep publication.

The lower- and upper-tail study entrypoints supply their study settings and
completed daily candle loaders. This module does not import either entrypoint.
"""

from __future__ import annotations

import argparse
import json
import math
import sqlite3
import sys
import uuid
from concurrent.futures import Future, ThreadPoolExecutor
from contextlib import closing
from dataclasses import dataclass, replace
from datetime import date, datetime, timezone
from numbers import Integral, Real
from pathlib import Path
from typing import Any, Callable, Sequence

import duckdb
import numpy as np
import pandas as pd

PROJECT_ROOT = Path(__file__).resolve().parents[3]
RESEARCH_DIR = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))
if str(RESEARCH_DIR) not in sys.path:
    sys.path.insert(0, str(RESEARCH_DIR))
from lib_candle import db_path_for_interval, normalize_symbol, open_database_for_read  # noqa: E402
from source_profile import resolve_profile  # noqa: E402

DEFAULT_OUTPUT_DIR = PROJECT_ROOT / "regime research" / "output"
DEFAULT_FUTURES_DATA_DIR = PROJECT_ROOT / "Strategies" / "data"
RESEARCH_PROFILE = resolve_profile("crypto")
DEFAULT_BATCHES_DB = RESEARCH_PROFILE.batch_db
SOURCE_LABEL = "Binance USD-M Futures local DuckDB"
MARKET_ID = "binance_usdt_m_futures"
DEFAULT_MIN_HISTORY_WINDOWS = 360
DEFAULT_WORKERS = 20
DEFAULT_PERCENTILE_THRESHOLDS = (5.0, 10.0, 15.0)
FORWARD_HORIZONS = (45, 60, 90, 120)
EVENT_COLUMNS = (
    "event_date",
    "horizon_days",
    "exit_date",
    "has_complete_return",
    "entry_close_usdt",
    "exit_close_usdt",
    "forward_return_pct",
    "excess_return_percentage_points",
    "annualized_realized_volatility_pct",
    "prior_volatility_windows",
    "prior_median_volatility_pct",
    "volatility_vs_prior_median_pct",
    "volatility_history_percentile_pct",
)

from core.research_transaction_adapters import (  # noqa: E402
    LOW_VOLATILITY_TRADE_EXTENSIONS,
    canonical_low_volatility_trades,
    canonical_volatility_spike_trades,
    canonical_short_volatility_spike_trades,
    canonical_directional_low_volatility_trades,
    canonical_directional_volatility_spike_trades,
)
from core.transaction_csv import TRADE_CORE_COLUMNS, compact_stable_id, stable_id, write_trade_csv  # noqa: E402
from core.mae_metrics import CandleHighs, CandleLows, annotate_close_events, attach_event_maes, mae_summary  # noqa: E402
from core import low_volatility_market_groups  # noqa: E402


SCHEMA_VERSION = 2
SWEEP_JSON_SCHEMA_VERSION = 1
METHODOLOGY_VERSION = "past-only-percentile-independent-horizon-overlap-futures-v2"
SPIKE_METHODOLOGY_VERSION = "past-only-upper-percentile-independent-horizon-overlap-futures-v2"
SPIKE_SHORT_METHODOLOGY_VERSION = "past-only-upper-percentile-independent-horizon-overlap-futures-short-v2"
DIRECTIONAL_METHODOLOGY_VERSION = "past-only-percentile-independent-horizon-overlap-futures-directional-3d-v2"
SPIKE_DIRECTIONAL_METHODOLOGY_VERSION = "past-only-upper-percentile-independent-horizon-overlap-futures-directional-3d-v2"
DIRECTIONAL_RULE = " Short if the open exactly 3 calendar days earlier exceeds the signal close; otherwise long. Missing reference opens are skipped."
DIRECTIONAL_REFERENCE_TYPES = {
    "reference_open_date": "DATE",
    "reference_open": "DOUBLE",
    "entry_minus_reference_open": "DOUBLE",
}
_DATETIME_TYPE = datetime  # Timestamp conversion is independent of the run clock.


@dataclass(frozen=True)
class VolatilityStudy:
    """Signal and output identities shared by the lower- and upper-tail studies."""

    name: str
    description: str
    upper_tail: bool
    thresholds: tuple[float, ...]
    signal_column: str
    threshold_key: str
    days_key: str
    history_filename: str
    output_prefix: str
    publish_individual_outputs: bool = True
    compact_trade_ids: bool = False
    minimum_closed_trades: int = 0
    pool_markets: bool = False
    publish_group_csv: bool = False
    short: bool = False
    directional: bool = False

    @property
    def event_key(self) -> str:
        return f"{self.name}_events"

    @property
    def artifact_filename(self) -> str:
        return f"{self.name}_parameter_sweep.duckdb"

    @property
    def trade_adapter(self):
        if self.directional:
            return (canonical_directional_volatility_spike_trades if self.upper_tail
                    else canonical_directional_low_volatility_trades)
        if self.short:
            return canonical_short_volatility_spike_trades
        return canonical_volatility_spike_trades if self.upper_tail else canonical_low_volatility_trades

    @property
    def methodology_version(self) -> str:
        if self.directional:
            return SPIKE_DIRECTIONAL_METHODOLOGY_VERSION if self.upper_tail else DIRECTIONAL_METHODOLOGY_VERSION
        if self.short:
            return SPIKE_SHORT_METHODOLOGY_VERSION
        return SPIKE_METHODOLOGY_VERSION if self.upper_tail else METHODOLOGY_VERSION


LOW_VOLATILITY_STUDY = VolatilityStudy(
    name="low_volatility", description="low realized volatility", upper_tail=False,
    thresholds=DEFAULT_PERCENTILE_THRESHOLDS,
    signal_column="is_historically_low_volatility",
    threshold_key="historically_low_percentile_threshold_pct",
    days_key="historically_low_days", history_filename="volatility_history.csv",
    output_prefix="historic_low_vol",
    publish_individual_outputs=False,
    compact_trade_ids=True,
    minimum_closed_trades=41,
    pool_markets=True,
    publish_group_csv=True,
)
LOW_VOLATILITY_DIRECTIONAL_STUDY = replace(
    LOW_VOLATILITY_STUDY,
    name="low_volatility_directional",
    description="low realized volatility (directional long/short positions)",
    history_filename="volatility_directional_history.csv",
    output_prefix="historic_low_vol_directional",
    directional=True,
)
VOLATILITY_SPIKE_STUDY = VolatilityStudy(
    name="volatility_spike", description="volatility spikes", upper_tail=True,
    thresholds=(97.0, 95.0, 90.0, 85.0),
    signal_column="is_volatility_spike",
    threshold_key="volatility_spike_percentile_threshold_pct",
    days_key="volatility_spike_days", history_filename="volatility_spike_history.csv",
    output_prefix="historic_volatility_spike",
    publish_individual_outputs=False,
    compact_trade_ids=True,
    pool_markets=True,
)
VOLATILITY_SPIKE_SHORT_STUDY = replace(
    VOLATILITY_SPIKE_STUDY,
    name="volatility_spike_short",
    description="volatility spikes (short positions)",
    history_filename="volatility_spike_short_history.csv",
    output_prefix="historic_volatility_spike_short",
    short=True,
)
VOLATILITY_SPIKE_DIRECTIONAL_STUDY = replace(
    VOLATILITY_SPIKE_STUDY,
    name="volatility_spike_directional",
    description="volatility spikes (directional long/short positions)",
    history_filename="volatility_spike_directional_history.csv",
    output_prefix="historic_volatility_spike_directional",
    directional=True,
)


# The SQL contract follows core.transaction_csv.TRADE_CORE_COLUMNS in its original order.
TRADE_CORE_TYPES = {
    **dict.fromkeys(TRADE_CORE_COLUMNS, "VARCHAR"),
    **dict.fromkeys(("entry_date", "exit_date"), "DATE"),
    **dict.fromkeys(("entry_timestamp_utc", "exit_timestamp_utc"), "TIMESTAMPTZ"),
    **dict.fromkeys(("entry_price", "exit_price", "quantity", "entry_notional",
                     "holding_period_days", "gross_pnl", "net_pnl", "fees",
                     "gross_return_fraction", "gross_return_pct", "net_return_fraction",
                     "net_return_pct"), "DOUBLE"),
    **dict.fromkeys(("holding_period_bars", "research_horizon_days"), "BIGINT"),
}
LOW_VOLATILITY_EXTENSION_TYPES = {
    "annualized_realized_volatility_pct": "DOUBLE",
    "prior_volatility_windows": "BIGINT",
    "prior_median_volatility_pct": "DOUBLE",
    "volatility_vs_prior_median_pct": "DOUBLE",
    "volatility_history_percentile_pct": "DOUBLE",
    "excess_return_percentage_points": "DOUBLE",
    "expected_exit_date": "DATE",
    "has_complete_return": "BOOLEAN",
}
assert set(TRADE_CORE_TYPES) == set(TRADE_CORE_COLUMNS)
assert set(LOW_VOLATILITY_EXTENSION_TYPES) == set(LOW_VOLATILITY_TRADE_EXTENSIONS)


def _json_value(value: Any) -> Any:
    """Convert DuckDB and pandas scalars to strict, portable JSON values."""
    if value is None or value is pd.NA:
        return None
    if isinstance(value, (_DATETIME_TYPE, date, pd.Timestamp)):
        if isinstance(value, _DATETIME_TYPE):
            value = value.astimezone(timezone.utc) if value.tzinfo else value.replace(tzinfo=timezone.utc)
            return value.isoformat().replace("+00:00", "Z")
        return value.isoformat()
    if isinstance(value, np.generic):
        value = value.item()
    if isinstance(value, float) and not math.isfinite(value):
        return None
    if isinstance(value, dict):
        return {key: _json_value(item) for key, item in value.items()}
    if isinstance(value, (tuple, list)):
        return [_json_value(item) for item in value]
    return value


def _query_dicts(connection: duckdb.DuckDBPyConnection, query: str) -> list[dict[str, Any]]:
    result = connection.execute(query)
    columns = [item[0] for item in result.description]
    return [dict(zip(columns, row)) for row in result.fetchall()]


def adverse_paths(candles: pd.DataFrame, study: VolatilityStudy) -> dict[str, CandleLows | CandleHighs]:
    paths = {}
    if not study.short:
        paths["long"] = CandleLows(candles)
    if study.short or study.directional:
        paths["short"] = CandleHighs(candles)
    return paths


def annotate_study_maes(events: pd.DataFrame, paths: dict[str, CandleLows | CandleHighs],
                        study: VolatilityStudy) -> pd.DataFrame:
    kwargs = {"entry_price": "entry_close_usdt", "exit_price": "exit_close_usdt"}
    if not study.directional:
        return annotate_close_events(events, paths["short" if study.short else "long"], **kwargs)
    # Mixed positions use the same close-to-close boundaries, but adverse
    # extremes depend on the chosen side. Keep original ordering and null MAE.
    result = events.copy()
    result["mae_pct"] = np.nan
    for side, path in paths.items():
        selected = events["position_side"].eq(side)
        if selected.any():
            annotated = annotate_close_events(events.loc[selected], path, **kwargs)
            result.loc[selected, "mae_pct"] = pd.to_numeric(annotated["mae_pct"]).to_numpy(dtype=float)
    return result


def validate_directional_evidence(connection: duckdb.DuckDBPyConnection, *, upper_tail: bool = False) -> None:
    """Reconcile the three-day reference and both directions with stored candles."""
    if connection.execute("""WITH evidence AS (
        SELECT r.*, d.close_usdt AS actual_close,
               CASE WHEN isfinite(ref.open_usdt) AND ref.open_usdt>0 THEN ref.open_usdt END AS actual_open
        FROM ranked_days r
        LEFT JOIN daily_candles d ON d.symbol=r.symbol AND d.candle_date=r.signal_date
        LEFT JOIN daily_candles ref ON ref.symbol=r.symbol
            AND ref.candle_date=CAST(r.signal_date-INTERVAL '3 days' AS DATE)
    )
    SELECT count(*) FROM evidence
    WHERE close_usdt IS DISTINCT FROM actual_close
       OR reference_open_date IS DISTINCT FROM CAST(signal_date-INTERVAL '3 days' AS DATE)
       OR reference_open IS DISTINCT FROM actual_open
       OR entry_minus_reference_open IS DISTINCT FROM close_usdt-actual_open
       OR position_side IS DISTINCT FROM CASE WHEN actual_open IS NULL THEN NULL
                WHEN actual_open>close_usdt THEN 'short' ELSE 'long' END
    """).fetchone()[0]:
        raise ValueError("Directional ranked-day evidence disagrees with three-day reference open")
    if connection.execute("""SELECT count(*) FROM ranked_forward_returns f
        LEFT JOIN ranked_days r USING(symbol,volatility_window_days,minimum_prior_history_windows,signal_date)
        LEFT JOIN daily_candles d ON d.symbol=f.symbol AND d.candle_date=f.expected_exit_date
        WHERE r.signal_date IS NULL OR f.exit_close_usdt IS DISTINCT FROM d.close_usdt
           OR (r.position_side IS NULL AND (f.outcome_status!='missing_reference_open' OR f.gross_return_pct IS NOT NULL))
           OR (r.position_side IS NOT NULL AND (
                (d.close_usdt IS NULL AND (f.gross_return_pct IS NOT NULL OR f.outcome_status NOT IN ('immature','missing_exit_candle')))
                OR (d.close_usdt IS NOT NULL AND (f.outcome_status!='closed' OR f.gross_return_pct IS NULL
                    OR abs(f.gross_return_pct-(d.close_usdt/r.close_usdt-1)*
                        CASE WHEN r.position_side='short' THEN -100 ELSE 100 END)>1e-9))))
    """).fetchone()[0]:
        raise ValueError("Directional forward returns disagree with ranked-day evidence")
    if connection.execute("""SELECT count(*) FROM parameter_trades t LEFT JOIN ranked_days r
        ON r.symbol=t.symbol AND r.volatility_window_days=t.volatility_window_days
        AND r.minimum_prior_history_windows=t.minimum_prior_history_windows AND r.signal_date=t.entry_date
        WHERE r.position_side IS NULL OR r.position_side IS DISTINCT FROM t.position_side
           OR t.entry_price IS DISTINCT FROM r.close_usdt
           OR t.reference_open_date IS DISTINCT FROM r.reference_open_date
           OR t.reference_open IS DISTINCT FROM r.reference_open
           OR t.entry_minus_reference_open IS DISTINCT FROM r.entry_minus_reference_open
           OR CASE WHEN ? THEN r.volatility_history_percentile_pct<t.percentile_threshold_pct
                   ELSE r.volatility_history_percentile_pct>t.percentile_threshold_pct END
    """, [upper_tail]).fetchone()[0]:
        raise ValueError("Directional trade disagrees with its ranked-day reference and direction")
    if connection.execute("""SELECT count(*) FROM selection_decisions s
        LEFT JOIN ranked_days r USING(symbol,volatility_window_days,minimum_prior_history_windows,signal_date)
        WHERE r.position_side IS NULL
           OR CASE WHEN ? THEN r.volatility_history_percentile_pct<s.percentile_threshold_pct
                   ELSE r.volatility_history_percentile_pct>s.percentile_threshold_pct END
    """, [upper_tail]).fetchone()[0]:
        raise ValueError("Directional candidate lacks qualifying rank or reference open")


class LowVolatilityArtifact:
    """Write a private database and publish it only after SQL reconciliation."""

    def __init__(self, destination: Path, *, generated_at: datetime, cutoff: datetime,
                 source_url: str, symbols: list[str], windows: tuple[int, ...],
                 thresholds: tuple[float, ...], horizons: tuple[int, ...],
                 min_history_windows: int,
                 requested_windows: tuple[int, ...] | None = None,
                 universe: dict[str, Any] | None = None,
                 study: VolatilityStudy = LOW_VOLATILITY_STUDY) -> None:
        self.study = study
        self.destination = destination.resolve()
        self.companion = self.destination.with_suffix(".json")
        self.destination.parent.mkdir(parents=True, exist_ok=True)
        self.destination.unlink(missing_ok=True)
        Path(f"{self.destination}.wal").unlink(missing_ok=True)
        self.connection = duckdb.connect(str(self.destination))
        self.closed = False
        self.sweep_id = str(uuid.uuid4())
        self.companion_published = False
        self.expected_results = 0
        self.expected_trades = 0
        self.expected_candles = 0
        self.expected_coverage = 0
        self.expected_ranked = 0
        self.expected_forward = 0
        self.expected_decisions = 0
        self.symbols = symbols
        self.universe = universe if universe is not None else {"eligible_symbols": symbols}
        self.windows = windows
        self.requested_windows = requested_windows or windows
        self.thresholds = tuple(dict.fromkeys(thresholds))
        self.requested_thresholds = thresholds
        self.horizons = horizons
        self.min_history_windows = min_history_windows
        self.generated_at = generated_at
        self.cutoff = cutoff
        self.source_url = source_url
        self.current_window: int | None = None
        self.current_threshold: float | None = None
        self._symbol_checkpoint: tuple[int, int, int, int, int, int, int] | None = None
        try:
            self._create_schema()
        except Exception:
            self.connection.close()
            raise

    def _create_schema(self) -> None:
        reference_columns = (", " + ", ".join(f"{name} {kind}" for name, kind in DIRECTIONAL_REFERENCE_TYPES.items())
                             if self.study.directional else "")
        self.connection.execute("""CREATE TABLE daily_candles (
            symbol VARCHAR NOT NULL, candle_date DATE NOT NULL, open_usdt DOUBLE,
            high_usdt DOUBLE, low_usdt DOUBLE, close_usdt DOUBLE NOT NULL
        )""")
        self.connection.execute("""CREATE TABLE symbol_coverage (
            symbol VARCHAR NOT NULL, history_start DATE, history_end DATE,
            history_observations BIGINT NOT NULL, ranked_window_count BIGINT NOT NULL,
            evaluation_status VARCHAR NOT NULL
        )""")
        self.connection.execute(f"""CREATE TABLE ranked_days (
            symbol VARCHAR NOT NULL, volatility_window_days BIGINT NOT NULL,
            minimum_prior_history_windows BIGINT NOT NULL, signal_date DATE NOT NULL,
            close_usdt DOUBLE NOT NULL, annualized_realized_volatility_pct DOUBLE NOT NULL,
            prior_volatility_windows BIGINT NOT NULL, prior_median_volatility_pct DOUBLE,
            volatility_vs_prior_median_pct DOUBLE,
            volatility_history_percentile_pct DOUBLE NOT NULL
            {reference_columns}{", position_side VARCHAR" if self.study.directional else ""}
        )""")
        self.connection.execute("""CREATE TABLE ranked_forward_returns (
            symbol VARCHAR NOT NULL, volatility_window_days BIGINT NOT NULL,
            minimum_prior_history_windows BIGINT NOT NULL,
            signal_date DATE NOT NULL, forward_horizon_days BIGINT NOT NULL,
            expected_exit_date DATE NOT NULL, exit_close_usdt DOUBLE,
            gross_return_pct DOUBLE, outcome_status VARCHAR NOT NULL
        )""")
        self.connection.execute("""CREATE TABLE selection_decisions (
            symbol VARCHAR NOT NULL, volatility_window_days BIGINT NOT NULL,
            minimum_prior_history_windows BIGINT NOT NULL,
            percentile_threshold_pct DOUBLE NOT NULL, forward_horizon_days BIGINT NOT NULL,
            signal_date DATE NOT NULL, selected BOOLEAN NOT NULL,
            suppressed BOOLEAN NOT NULL, blocking_entry_date DATE
        )""")
        self.connection.execute("""CREATE TABLE parameter_results (
            symbol VARCHAR NOT NULL, volatility_window_days BIGINT NOT NULL,
            minimum_prior_history_windows BIGINT NOT NULL,
            percentile_threshold_pct DOUBLE NOT NULL, forward_horizon_days BIGINT NOT NULL,
            history_start DATE, history_end DATE, history_observations BIGINT NOT NULL,
            ranked_days BIGINT NOT NULL, candidate_count BIGINT NOT NULL,
            suppressed_count BIGINT NOT NULL, selected_count BIGINT NOT NULL,
            completed_count BIGINT NOT NULL, unavailable_count BIGINT NOT NULL,
            immature_count BIGINT NOT NULL, missing_exit_candle_count BIGINT NOT NULL,
            mean_return_pct DOUBLE, median_return_pct DOUBLE, worst_return_pct DOUBLE,
            best_return_pct DOUBLE, stddev_return_pct DOUBLE, win_rate_pct DOUBLE,
            baseline_sample_count BIGINT NOT NULL, baseline_mean_return_pct DOUBLE,
            mean_excess_return_percentage_points DOUBLE,
            mae_count BIGINT, mean_mae_pct DOUBLE, worst_mae_pct DOUBLE
        )""")
        core_columns = ", ".join(f"{name} {TRADE_CORE_TYPES[name]}" for name in TRADE_CORE_COLUMNS)
        extension_columns = ", ".join(
            f"{name} {LOW_VOLATILITY_EXTENSION_TYPES[name]}"
            for name in LOW_VOLATILITY_TRADE_EXTENSIONS
        )
        self.connection.execute(f"""CREATE TABLE parameter_trades (
            parameter_trade_id VARCHAR NOT NULL,
            volatility_window_days BIGINT NOT NULL,
            minimum_prior_history_windows BIGINT NOT NULL,
            percentile_threshold_pct DOUBLE NOT NULL,
            forward_horizon_days BIGINT NOT NULL,
            outcome_status VARCHAR NOT NULL,
            {core_columns}, {extension_columns}, mae_pct DOUBLE{reference_columns}
        )""")
        self.connection.execute("""CREATE TABLE skipped_evaluations (
            symbol VARCHAR NOT NULL, volatility_window_days BIGINT,
            minimum_prior_history_windows BIGINT, reason VARCHAR NOT NULL,
            percentile_threshold_pct DOUBLE, forward_horizon_days BIGINT
        )""")
        self.connection.execute("""CREATE TABLE failed_evaluations (
            symbol VARCHAR NOT NULL, volatility_window_days BIGINT,
            minimum_prior_history_windows BIGINT, percentile_threshold_pct DOUBLE,
            error VARCHAR NOT NULL
        )""")
        self.connection.execute("""CREATE TABLE sweep_metadata (
            storage_schema_version BIGINT NOT NULL, sweep_id VARCHAR NOT NULL,
            methodology_version VARCHAR NOT NULL,
            generated_at_utc TIMESTAMPTZ NOT NULL, candle_cutoff_utc TIMESTAMPTZ NOT NULL,
            source VARCHAR NOT NULL, source_url VARCHAR NOT NULL,
            source_timeframe VARCHAR NOT NULL, completion_status VARCHAR NOT NULL,
            requested_symbols_json VARCHAR NOT NULL, universe_json VARCHAR NOT NULL, parameter_grid_json VARCHAR NOT NULL,
            algorithm_rule VARCHAR NOT NULL, overlap_rule VARCHAR NOT NULL,
            symbols_requested BIGINT NOT NULL, symbols_successful BIGINT NOT NULL,
            symbols_skipped BIGINT NOT NULL, symbols_failed BIGINT NOT NULL,
            parameter_result_count BIGINT NOT NULL, parameter_trade_count BIGINT NOT NULL,
            closed_trade_count BIGINT NOT NULL, open_trade_count BIGINT NOT NULL,
            skipped_evaluation_count BIGINT NOT NULL,
            symbol_coverage_count BIGINT NOT NULL,
            daily_candle_count BIGINT NOT NULL, ranked_day_count BIGINT NOT NULL,
            ranked_forward_count BIGINT NOT NULL, selection_decision_count BIGINT NOT NULL
        )""")

    def _append(self, table: str, rows: list[dict[str, Any]]) -> None:
        if not rows:
            return
        frame = pd.DataFrame.from_records(rows)
        frame = frame.replace([math.inf, -math.inf], float("nan"))
        frame = frame.where(pd.notna(frame), None)
        self.connection.register("artifact_batch", frame)
        try:
            self.connection.execute(f"INSERT INTO {table} BY NAME SELECT * FROM artifact_batch")
        finally:
            self.connection.unregister("artifact_batch")

    def add_symbol(self, symbol: str, candles: pd.DataFrame, ranked_window_count: int) -> None:
        rows = []
        for candle_date, candle in candles.iterrows():
            rows.append({
                "symbol": symbol, "candle_date": candle_date.date(),
                "open_usdt": candle.get("Open"), "high_usdt": candle.get("High"),
                "low_usdt": candle.get("Low"), "close_usdt": candle["Close"],
            })
        self._append("daily_candles", rows)
        self.expected_candles += len(rows)
        self._append("symbol_coverage", [{
            "symbol": symbol, "history_start": candles.index.min().date(),
            "history_end": candles.index.max().date(),
            "history_observations": len(candles),
            "ranked_window_count": ranked_window_count,
            "evaluation_status": "evaluated" if ranked_window_count else "skipped",
        }])
        self.expected_coverage += 1

    def skip(self, symbol: str, window: int | None, reason: str, *,
             threshold: float | None = None, horizon: int | None = None) -> None:
        self._append("skipped_evaluations", [{
            "symbol": symbol, "volatility_window_days": window,
            "minimum_prior_history_windows": self.min_history_windows,
            "reason": reason,
            "percentile_threshold_pct": threshold, "forward_horizon_days": horizon,
        }])

    def begin_symbol(self) -> None:
        self._symbol_checkpoint = (
            self.expected_results, self.expected_trades, self.expected_candles,
            self.expected_coverage,
            self.expected_ranked, self.expected_forward, self.expected_decisions,
        )
        self.current_window = None
        self.current_threshold = None
        self.connection.execute("BEGIN TRANSACTION")

    def end_symbol(self, *, commit: bool) -> None:
        self.connection.execute("COMMIT" if commit else "ROLLBACK")
        if not commit:
            assert self._symbol_checkpoint is not None
            (self.expected_results, self.expected_trades, self.expected_candles,
             self.expected_coverage,
             self.expected_ranked, self.expected_forward,
             self.expected_decisions) = self._symbol_checkpoint
        self._symbol_checkpoint = None
        self.current_window = None
        self.current_threshold = None

    def fail(self, symbol: str, error: str, window: int | None,
             threshold: float | None) -> None:
        self._append("failed_evaluations", [{
            "symbol": symbol, "volatility_window_days": window,
            "minimum_prior_history_windows": self.min_history_windows,
            "percentile_threshold_pct": threshold, "error": error,
        }])

    def add_ranked_history(self, symbol: str, window: int, history: pd.DataFrame,
                           last_candle_date: Any) -> None:
        rows = [{
            "symbol": symbol, "volatility_window_days": window,
            "minimum_prior_history_windows": self.min_history_windows,
            "signal_date": row["date"], "close_usdt": row["close_usdt"],
            "annualized_realized_volatility_pct": row["annualized_realized_volatility_pct"],
            "prior_volatility_windows": row["prior_volatility_windows"],
            "prior_median_volatility_pct": row["prior_median_volatility_pct"],
            "volatility_vs_prior_median_pct": row["volatility_vs_prior_median_pct"],
            "volatility_history_percentile_pct": row["volatility_history_percentile_pct"],
            **({key: row[key] for key in (*DIRECTIONAL_REFERENCE_TYPES, "position_side")}
               if self.study.directional else {}),
        } for row in history.to_dict("records")]
        self._append("ranked_days", rows)
        self.expected_ranked += len(rows)
        forward_rows = []
        last_candle = last_candle_date
        for row in history.to_dict("records"):
            for horizon in self.horizons:
                expected_exit = (pd.Timestamp(row["date"]) + pd.Timedelta(horizon, unit="D")).date()
                gross_return = row[f"forward_return_{horizon}d_pct"]
                forward_rows.append({
                    "symbol": symbol, "volatility_window_days": window,
                    "minimum_prior_history_windows": self.min_history_windows,
                    "signal_date": row["date"], "forward_horizon_days": horizon,
                    "expected_exit_date": expected_exit,
                    "exit_close_usdt": row[f"future_close_{horizon}d_usdt"],
                    "gross_return_pct": gross_return,
                    "outcome_status": ("missing_reference_open" if self.study.directional and pd.isna(row["position_side"])
                        else "closed" if pd.notna(gross_return) else
                        "immature" if expected_exit > last_candle else "missing_exit_candle"),
                })
        self._append("ranked_forward_returns", forward_rows)
        self.expected_forward += len(forward_rows)

    def add_evaluation(self, symbol: str, window: int, threshold: float,
                       candles: pd.DataFrame, history: pd.DataFrame,
                       events: pd.DataFrame, horizons: tuple[int, ...]) -> None:
        retained_horizons = []
        minimum_symbol_trades = 0 if self.study.pool_markets else self.study.minimum_closed_trades
        for horizon in horizons:
            completed = events.loc[events["horizon_days"].eq(horizon), "forward_return_pct"].count()
            if completed < minimum_symbol_trades:
                reason = (f"Only {completed} closed trades; need at least "
                          f"{minimum_symbol_trades} after overlap suppression")
                self.skip(symbol, window, reason, threshold=threshold, horizon=horizon)
                print(f"Skipped {symbol} | window {window}d | percentile {threshold:g}% | "
                      f"horizon {horizon}d: {reason}")
            else:
                retained_horizons.append(horizon)
        events = events.loc[events["horizon_days"].isin(retained_horizons)]
        config = {
            "data_source": SOURCE_LABEL, "symbol": symbol,
            "volatility_window_days": window,
            "minimum_prior_volatility_windows": self.min_history_windows,
            self.study.threshold_key: threshold,
            "forward_horizons_days": horizons,
        }
        canonical = self.study.trade_adapter(events, symbol=symbol, config_identity=config, market_id=MARKET_ID)
        if "mae_pct" not in events:
            events = annotate_study_maes(events, adverse_paths(candles, self.study), self.study)
        canonical = attach_event_maes(canonical, events)
        trade_rows = []
        last_candle = candles.index.max().date()
        for trade in canonical:
            horizon = int(trade["research_horizon_days"])
            expected_exit = trade["expected_exit_date"]
            outcome = ("closed" if trade["status"] == "closed" else
                       "immature" if pd.Timestamp(expected_exit).date() > last_candle
                       else "missing_exit_candle")
            trade_row = {
                **trade,
                "parameter_trade_id": stable_id(f"{self.study.name.replace('_', '-')}-parameter-trade", symbol,
                    window, self.min_history_windows, threshold, horizon, trade["entry_date"],
                    *(("spike-directional",) if self.study.directional and self.study.upper_tail
                      else ("directional",) if self.study.directional else ("short",) if self.study.short else ())),
                "volatility_window_days": window,
                "minimum_prior_history_windows": self.min_history_windows,
                "percentile_threshold_pct": threshold, "forward_horizon_days": horizon,
                "outcome_status": outcome,
            }
            if self.study.compact_trade_ids:
                # Keep the existing deterministic digests; the database already
                # provides separate strategy, parameter and ID-column context.
                for column in ("parameter_trade_id", "trade_id", "run_id", "source_event_id"):
                    trade_row[column] = compact_stable_id(trade_row[column])
            trade_rows.append(trade_row)
        self._append("parameter_trades", trade_rows)
        self.expected_trades += len(trade_rows)

        decision_rows = []
        result_rows = []
        for horizon in retained_horizons:
            candidates = history.loc[history[f"is_{horizon}d_event_candidate"]]
            blocking_entry = None
            for row in candidates.to_dict("records"):
                selected = bool(row[f"is_selected_{horizon}d_event"])
                if selected:
                    blocking_entry = row["date"]
                decision_rows.append({
                    "symbol": symbol, "volatility_window_days": window,
                    "minimum_prior_history_windows": self.min_history_windows,
                    "percentile_threshold_pct": threshold,
                    "forward_horizon_days": horizon, "signal_date": row["date"],
                    "selected": selected, "suppressed": not selected,
                    "blocking_entry_date": None if selected else blocking_entry,
                })
            chosen = events.loc[events["horizon_days"].eq(horizon)]
            returns = chosen["forward_return_pct"].dropna()
            baseline = history[f"forward_return_{horizon}d_pct"].dropna()
            unavailable = chosen.loc[chosen["forward_return_pct"].isna()]
            immature = sum(row["exit_date"] > last_candle for row in unavailable.to_dict("records"))
            result_rows.append({
                **mae_summary(t for t in trade_rows if t["forward_horizon_days"] == horizon),
                "symbol": symbol, "volatility_window_days": window,
                "minimum_prior_history_windows": self.min_history_windows,
                "percentile_threshold_pct": threshold, "forward_horizon_days": horizon,
                "history_start": candles.index.min().date(),
                "history_end": candles.index.max().date(),
                "history_observations": len(candles), "ranked_days": len(history),
                "candidate_count": len(candidates),
                "suppressed_count": int(history[f"is_{horizon}d_overlap_suppressed"].sum()),
                "selected_count": len(chosen), "completed_count": len(returns),
                "unavailable_count": len(unavailable), "immature_count": immature,
                "missing_exit_candle_count": len(unavailable) - immature,
                "mean_return_pct": returns.mean() if len(returns) else None,
                "median_return_pct": returns.median() if len(returns) else None,
                "worst_return_pct": returns.min() if len(returns) else None,
                "best_return_pct": returns.max() if len(returns) else None,
                "stddev_return_pct": returns.std(ddof=1) if len(returns) > 1 else None,
                "win_rate_pct": returns.gt(0).mean() * 100 if len(returns) else None,
                "baseline_sample_count": len(baseline),
                "baseline_mean_return_pct": baseline.mean() if len(baseline) else None,
                "mean_excess_return_percentage_points": (
                    returns.mean() - baseline.mean() if len(returns) and len(baseline) else None
                ),
            })
        self._append("selection_decisions", decision_rows)
        self.expected_decisions += len(decision_rows)
        self._append("parameter_results", result_rows)
        self.expected_results += len(result_rows)

    def publish(self, *, successful: int, skipped: int, failed: int) -> Path:
        if failed or not successful:
            raise ValueError(f"cannot publish an incomplete {self.study.name.replace('_', '-')} sweep")
        return self._finalize(successful=successful, skipped=skipped, failed=0,
                              status="complete_with_skips" if skipped else "complete",
                              destination=self.destination)

    def publish_failed(self, *, successful: int, skipped: int, failed: int) -> Path:
        if not failed and successful:
            raise ValueError("run is complete")
        return self._finalize(successful=successful, skipped=skipped, failed=failed,
                              status="failed" if failed else "incomplete",
                              destination=self.destination)

    def _finalize(self, *, successful: int, skipped: int, failed: int,
                  status: str, destination: Path) -> Path:
        closed_trades, open_trades = self.connection.execute("""
            SELECT count(*) FILTER (WHERE status='closed'),
                   count(*) FILTER (WHERE status='open') FROM parameter_trades
        """).fetchone()
        skipped_evaluations = self.connection.execute(
            "SELECT count(*) FROM skipped_evaluations"
        ).fetchone()[0]
        metadata = [{
            "storage_schema_version": SCHEMA_VERSION,
            "sweep_id": self.sweep_id,
            "methodology_version": self.study.methodology_version,
            "generated_at_utc": self.generated_at,
            "candle_cutoff_utc": self.cutoff,
            "source": SOURCE_LABEL, "source_url": self.source_url,
            "source_timeframe": "1d UTC completed candles",
            "completion_status": ("complete_with_skips" if status == "complete" and skipped_evaluations
                                  else status),
            "requested_symbols_json": json.dumps(self.symbols),
            "universe_json": json.dumps(self.universe, ensure_ascii=False, allow_nan=False),
            "parameter_grid_json": json.dumps({
                "volatility_window_days_requested": self.requested_windows,
                "volatility_window_days_evaluated": self.windows,
                "percentile_threshold_pct_requested": self.requested_thresholds,
                "percentile_threshold_pct_evaluated": self.thresholds,
                "minimum_prior_history_windows": self.min_history_windows,
                "forward_horizon_days": self.horizons,
                "minimum_closed_trades": 0 if self.study.pool_markets else self.study.minimum_closed_trades,
                **({"position_side": "directional", "reference_open_days": 3} if self.study.directional
                   else {"position_side": "short"} if self.study.short else {}),
                **({"grouping_scope": "all_markets",
                    "minimum_group_closed_trades": self.study.minimum_closed_trades}
                   if self.study.pool_markets else {}),
            }),
            "algorithm_rule": (
                "Sample stddev of daily log returns, annualized sqrt(365); rank against prior valid windows using <=."
                + (" Select volatility spikes where percentile rank >= threshold."
                   if self.study.upper_tail else "")
                + (" Short return is 100 * (1 - exit close / entry close)."
                   if self.study.short else "")
                + (DIRECTIONAL_RULE if self.study.directional else "")
            ),
            "overlap_rule": "For each horizon select first candidate; suppress later candidates before expected exit date, regardless of outcome availability.",
            "symbols_requested": len(self.symbols), "symbols_successful": successful,
            "symbols_skipped": skipped, "symbols_failed": failed,
            "parameter_result_count": self.expected_results,
            "parameter_trade_count": self.expected_trades,
            "closed_trade_count": closed_trades,
            "open_trade_count": open_trades,
            "skipped_evaluation_count": skipped_evaluations,
            "symbol_coverage_count": self.expected_coverage,
            "daily_candle_count": self.expected_candles,
            "ranked_day_count": self.expected_ranked,
            "ranked_forward_count": self.expected_forward,
            "selection_decision_count": self.expected_decisions,
        }]
        self._append("sweep_metadata", metadata)
        self.connection.execute("CREATE UNIQUE INDEX daily_candle_identity_idx ON daily_candles(symbol, candle_date)")
        self.connection.execute("CREATE UNIQUE INDEX symbol_coverage_identity_idx ON symbol_coverage(symbol)")
        self.connection.execute("CREATE UNIQUE INDEX ranked_day_identity_idx ON ranked_days(symbol, volatility_window_days, minimum_prior_history_windows, signal_date)")
        self.connection.execute("CREATE UNIQUE INDEX ranked_forward_identity_idx ON ranked_forward_returns(symbol, volatility_window_days, minimum_prior_history_windows, signal_date, forward_horizon_days)")
        self.connection.execute("CREATE UNIQUE INDEX selection_decision_identity_idx ON selection_decisions(symbol, volatility_window_days, minimum_prior_history_windows, percentile_threshold_pct, forward_horizon_days, signal_date)")
        self.connection.execute("CREATE UNIQUE INDEX parameter_result_identity_idx ON parameter_results(symbol, volatility_window_days, minimum_prior_history_windows, percentile_threshold_pct, forward_horizon_days)")
        self.connection.execute("CREATE UNIQUE INDEX parameter_trade_id_idx ON parameter_trades(parameter_trade_id)")
        self.connection.execute("CREATE INDEX parameter_trade_identity_idx ON parameter_trades(symbol, volatility_window_days, minimum_prior_history_windows, percentile_threshold_pct, forward_horizon_days)")
        self.connection.execute("CREATE INDEX parameter_trade_date_idx ON parameter_trades(status, entry_date, expected_exit_date)")
        self.connection.execute("CREATE VIEW closed_parameter_trades AS SELECT * FROM parameter_trades WHERE status = 'closed'")
        self.connection.execute("CREATE VIEW open_parameter_trades AS SELECT * FROM parameter_trades WHERE status = 'open'")
        if self.study.pool_markets:
            low_volatility_market_groups.create_views(self.connection)
        self._validate(allow_failures=status in {"failed", "incomplete"})
        self.connection.close()
        self.closed = True
        # Validate the database before writing its companion JSON.
        with duckdb.connect(str(self.destination), read_only=True) as check:
            persisted_meta = _query_dicts(check, "SELECT * FROM sweep_metadata")
            if len(persisted_meta) != 1 or persisted_meta[0]["completion_status"] != metadata[0]["completion_status"]:
                raise ValueError("artifact completion status was not persisted")
            if persisted_meta[0]["sweep_id"] != self.sweep_id:
                raise ValueError("artifact sweep identifier changed after close")
            if check.execute("SELECT count(*) FROM parameter_results").fetchone()[0] != self.expected_results:
                raise ValueError("artifact result count changed after close")
            if status not in {"failed", "incomplete"}:
                payload = self._companion_payload(check, persisted_meta[0])
                if (payload["sweep_id"] != self.sweep_id
                        or len(payload["parameter_results"]) != self.expected_results
                        or payload["counts"]["parameter_trade_count"] != self.expected_trades):
                    raise ValueError("companion JSON does not reconcile with database")
                self.companion.write_text(
                    json.dumps(payload, indent=2, allow_nan=False) + "\n", encoding="utf-8"
                )
                self.companion_published = True
                if self.study.pool_markets:
                    grouped = check.execute("""SELECT * FROM market_group_results
                        ORDER BY eligible DESC, mean_return_pct DESC NULLS LAST,
                                 completed_count DESC, group_id""").df()
                    if self.study.publish_group_csv:
                        grouped.to_csv(destination.with_suffix(".csv"), index=False)
                    print(f"\nAll-market parameter sets: {len(grouped)} "
                          f"({int(grouped['eligible'].sum())} meet the minimum of "
                          f"{self.study.minimum_closed_trades} pooled closed trades)")
                    print("Concurrent trades in different markets are allowed; "
                          "returns are not compounded portfolio returns.")
                    if grouped["markets_skipped"].gt(0).any():
                        print("WARNING: Market coverage is incomplete; pooled metrics use available evaluations only.")
                    if self.study.upper_tail:
                        print_top_market_group_sets(grouped)
                    else:
                        print(grouped[["volatility_window_days", "percentile_threshold_pct",
                                       "forward_horizon_days", "markets_evaluated", "markets_in_scope",
                                       "completed_count", "mean_return_pct", "median_return_pct",
                                       "worst_return_pct", "win_rate_pct", "worst_mae_pct", "eligible"]]
                              .to_string(index=False, na_rep="N/A", float_format=lambda x: f"{x:.2f}"))
                    if self.study.publish_group_csv:
                        print(f"Full grouped metrics: {destination.with_suffix('.csv')}")
        return destination

    def _companion_payload(self, connection: duckdb.DuckDBPyConnection,
                           metadata: dict[str, Any]) -> dict[str, Any]:
        result_order = ("symbol, volatility_window_days, minimum_prior_history_windows, "
                        "percentile_threshold_pct, forward_horizon_days")
        results = _query_dicts(connection, f"SELECT * FROM parameter_results ORDER BY {result_order}")
        coverage = _query_dicts(connection, "SELECT * FROM symbol_coverage ORDER BY symbol")
        skipped = _query_dicts(connection, "SELECT * FROM skipped_evaluations ORDER BY symbol, volatility_window_days NULLS FIRST, reason")
        failed = _query_dicts(connection, "SELECT * FROM failed_evaluations ORDER BY symbol, volatility_window_days NULLS FIRST, percentile_threshold_pct NULLS FIRST, error")
        count_names = (
            "symbols_requested", "symbols_successful", "symbols_skipped", "symbols_failed",
            "parameter_result_count", "parameter_trade_count", "closed_trade_count",
            "open_trade_count", "skipped_evaluation_count", "daily_candle_count",
            "symbol_coverage_count", "ranked_day_count", "ranked_forward_count",
            "selection_decision_count",
        )
        group_results = (_query_dicts(connection, """SELECT * FROM market_group_results
                            ORDER BY volatility_window_days, minimum_prior_history_windows,
                                     percentile_threshold_pct, forward_horizon_days""")
                         if self.study.pool_markets else None)
        return _json_value({
            "json_schema_version": SWEEP_JSON_SCHEMA_VERSION,
            "sweep_id": metadata["sweep_id"],
            "storage_schema_version": metadata["storage_schema_version"],
            "methodology_version": metadata["methodology_version"],
            "generated_at_utc": metadata["generated_at_utc"],
            "candle_cutoff_utc": metadata["candle_cutoff_utc"],
            "completion_status": metadata["completion_status"],
            "source": {key: metadata[key] for key in ("source", "source_url", "source_timeframe")},
            "requested_symbols": json.loads(metadata["requested_symbols_json"]),
            "universe": json.loads(metadata["universe_json"]),
            "parameter_grid": json.loads(metadata["parameter_grid_json"]),
            "methodology": {key: metadata[key] for key in ("algorithm_rule", "overlap_rule")},
            "counts": {key: metadata[key] for key in count_names},
            "symbol_coverage": coverage,
            "parameter_results": results,
            **({"market_group_results": group_results,
                "market_group_count": len(group_results)} if group_results is not None else {}),
            "skipped_evaluations": skipped,
            "failed_evaluations": failed,
        })

    def _validate(self, *, allow_failures: bool = False) -> None:
        for table, expected in (
            ("parameter_results", self.expected_results),
            ("parameter_trades", self.expected_trades),
            ("daily_candles", self.expected_candles),
            ("symbol_coverage", self.expected_coverage),
            ("ranked_days", self.expected_ranked),
            ("ranked_forward_returns", self.expected_forward),
            ("selection_decisions", self.expected_decisions),
        ):
            actual = self.connection.execute(f"SELECT count(*) FROM {table}").fetchone()[0]
            if actual != expected:
                raise ValueError(f"{table} row count {actual} differs from {expected}")
        if self.connection.execute("SELECT count(*) FROM sweep_metadata").fetchone()[0] != 1:
            raise ValueError("artifact must have one metadata row")
        if not allow_failures and self.connection.execute("SELECT count(*) FROM failed_evaluations").fetchone()[0]:
            raise ValueError("failed evaluations cannot be published as complete")
        evaluated_windows = self.connection.execute(
            "SELECT coalesce(sum(ranked_window_count),0) FROM symbol_coverage"
        ).fetchone()[0]
        grid_json, methodology = self.connection.execute(
            "SELECT parameter_grid_json, methodology_version FROM sweep_metadata"
        ).fetchone()
        grid = json.loads(grid_json)
        short = methodology == SPIKE_SHORT_METHODOLOGY_VERSION
        directional = methodology in (DIRECTIONAL_METHODOLOGY_VERSION, SPIKE_DIRECTIONAL_METHODOLOGY_VERSION)
        side = "directional" if directional else "short" if short else "long"
        if grid.get("position_side", "long") != side:
            raise ValueError("Position direction disagrees with volatility methodology")
        if directional and grid.get("reference_open_days") != 3:
            raise ValueError("Directional volatility requires a three-day reference open")
        minimum_closed_trades = grid.get("minimum_closed_trades", 0)
        if type(minimum_closed_trades) is not int or minimum_closed_trades < 0:
            raise ValueError("minimum_closed_trades must be a non-negative integer")
        filtered_results = 0
        if minimum_closed_trades:
            filtered_results = self.connection.execute("""
                SELECT count(*) FROM skipped_evaluations
                WHERE percentile_threshold_pct IS NOT NULL AND forward_horizon_days IS NOT NULL
            """).fetchone()[0]
            if self.connection.execute(
                "SELECT count(*) FROM parameter_results WHERE completed_count < ?",
                [minimum_closed_trades],
            ).fetchone()[0]:
                raise ValueError("parameter results are below the minimum closed trades")
        if self.expected_results + filtered_results != evaluated_windows * len(self.thresholds) * len(self.horizons):
            raise ValueError("parameter result grid is incomplete")
        if self.expected_forward != self.expected_ranked * len(self.horizons):
            raise ValueError("ranked forward return grid is incomplete")
        invalid_results = self.connection.execute("""
            SELECT count(*) FROM parameter_results
            WHERE candidate_count != selected_count + suppressed_count
               OR selected_count != completed_count + unavailable_count
               OR unavailable_count != immature_count + missing_exit_candle_count
               OR baseline_sample_count > ranked_days
               OR (completed_count = 0 AND (
                   mean_return_pct IS NOT NULL OR median_return_pct IS NOT NULL
                   OR worst_return_pct IS NOT NULL OR best_return_pct IS NOT NULL
                   OR stddev_return_pct IS NOT NULL OR win_rate_pct IS NOT NULL
                   OR mean_excess_return_percentage_points IS NOT NULL))
        """).fetchone()[0]
        if invalid_results:
            raise ValueError(f"{invalid_results} parameter results have invalid counts or nulls")
        invalid_trades = self.connection.execute("""
            SELECT count(*) FROM parameter_trades
            WHERE (status = 'closed' AND (outcome_status != 'closed'
                   OR exit_date != expected_exit_date OR exit_price IS NULL
                   OR gross_return_pct IS NULL OR gross_return_fraction IS NULL
                   OR exit_time_precision != 'date' OR exit_side IS DISTINCT FROM
                       CASE WHEN position_side='short' THEN 'buy' ELSE 'sell' END
                   OR exit_reason != 'research_horizon'
                   OR holding_period_days != forward_horizon_days
                   OR has_complete_return IS DISTINCT FROM true))
               OR (status = 'open' AND (outcome_status NOT IN
                   ('immature', 'missing_exit_candle') OR exit_date IS NOT NULL
                   OR exit_price IS NOT NULL OR gross_return_pct IS NOT NULL
                   OR gross_return_fraction IS NOT NULL
                   OR excess_return_percentage_points IS NOT NULL
                   OR exit_time_precision IS NOT NULL OR exit_side IS NOT NULL
                   OR exit_reason IS NOT NULL OR holding_period_days IS NOT NULL
                   OR has_complete_return IS DISTINCT FROM false))
               OR schema_version IS DISTINCT FROM '1.0'
               OR record_type IS DISTINCT FROM 'research'
               OR market_id IS DISTINCT FROM 'binance_usdt_m_futures'
               OR position_side IS NULL OR position_side NOT IN ('long', 'short')
               OR (NOT ? AND position_side IS DISTINCT FROM ?)
               OR entry_side IS DISTINCT FROM CASE WHEN position_side='short' THEN 'sell' ELSE 'buy' END
               OR entry_time_precision IS DISTINCT FROM 'date'
               OR entry_timestamp_utc IS NOT NULL OR exit_timestamp_utc IS NOT NULL
               OR research_horizon_days IS DISTINCT FROM forward_horizon_days
               OR expected_exit_date IS NULL
               OR quantity IS NOT NULL OR entry_notional IS NOT NULL
               OR fees IS NOT NULL OR gross_pnl IS NOT NULL OR net_pnl IS NOT NULL
               OR net_return_fraction IS NOT NULL OR net_return_pct IS NOT NULL
               OR (status='closed' AND abs(gross_return_pct-100*gross_return_fraction)>1e-9)
               OR (status='closed' AND abs(gross_return_pct -
                    CASE WHEN position_side='short' THEN -100 ELSE 100 END * (exit_price / entry_price - 1))>1e-9)
               OR status NOT IN ('closed', 'open')
        """, [directional, side]).fetchone()[0]
        if invalid_trades:
            raise ValueError(f"{invalid_trades} parameter trades have invalid outcomes")
        if directional:
            validate_directional_evidence(self.connection, upper_tail=methodology == SPIKE_DIRECTIONAL_METHODOLOGY_VERSION)
        orphans = self.connection.execute("""
            SELECT count(*) FROM parameter_trades t ANTI JOIN parameter_results r
            USING (symbol, volatility_window_days, minimum_prior_history_windows,
                   percentile_threshold_pct, forward_horizon_days)
        """).fetchone()[0]
        if orphans:
            raise ValueError(f"{orphans} trades lack parameter results")
        mismatches = self.connection.execute("""
            SELECT count(*) FROM parameter_results r LEFT JOIN (
                SELECT symbol, volatility_window_days, minimum_prior_history_windows,
                       percentile_threshold_pct, forward_horizon_days,
                       count(*) AS selected_count,
                       count(*) FILTER (WHERE status='closed') AS completed_count,
                       count(*) FILTER (WHERE status='open') AS unavailable_count,
                       count(*) FILTER (WHERE outcome_status='immature') AS immature_count,
                       count(*) FILTER (WHERE outcome_status='missing_exit_candle') AS missing_count,
                       avg(gross_return_pct) AS mean_return_pct,
                       median(gross_return_pct) AS median_return_pct,
                       min(gross_return_pct) AS worst_return_pct,
                       max(gross_return_pct) AS best_return_pct,
                       stddev_samp(gross_return_pct) AS stddev_return_pct,
                       avg(CASE WHEN status='closed' THEN CAST(gross_return_pct > 0 AS DOUBLE) END) * 100 AS win_rate_pct,
                       avg(excess_return_percentage_points) AS mean_excess
                FROM parameter_trades GROUP BY ALL
            ) t USING (symbol, volatility_window_days, minimum_prior_history_windows,
                       percentile_threshold_pct, forward_horizon_days)
            WHERE r.selected_count != coalesce(t.selected_count,0)
               OR r.completed_count != coalesce(t.completed_count,0)
               OR r.unavailable_count != coalesce(t.unavailable_count,0)
               OR r.immature_count != coalesce(t.immature_count,0)
               OR r.missing_exit_candle_count != coalesce(t.missing_count,0)
               OR NOT (abs(r.mean_return_pct-t.mean_return_pct) < 1e-9 OR r.mean_return_pct IS NULL AND t.mean_return_pct IS NULL)
               OR NOT (abs(r.median_return_pct-t.median_return_pct) < 1e-9 OR r.median_return_pct IS NULL AND t.median_return_pct IS NULL)
               OR NOT (abs(r.worst_return_pct-t.worst_return_pct) < 1e-9 OR r.worst_return_pct IS NULL AND t.worst_return_pct IS NULL)
               OR NOT (abs(r.best_return_pct-t.best_return_pct) < 1e-9 OR r.best_return_pct IS NULL AND t.best_return_pct IS NULL)
               OR NOT (abs(r.stddev_return_pct-t.stddev_return_pct) < 1e-9 OR r.stddev_return_pct IS NULL AND t.stddev_return_pct IS NULL)
               OR NOT (abs(r.win_rate_pct-t.win_rate_pct) < 1e-9 OR r.win_rate_pct IS NULL AND t.win_rate_pct IS NULL)
               OR NOT (abs(r.mean_excess_return_percentage_points-t.mean_excess) < 1e-9 OR r.mean_excess_return_percentage_points IS NULL AND t.mean_excess IS NULL)
        """).fetchone()[0]
        if mismatches:
            raise ValueError(f"{mismatches} parameter results do not reconcile with trades")
        decisions = self.connection.execute("""
            SELECT count(*) FROM parameter_results r LEFT JOIN (
                SELECT symbol, volatility_window_days, minimum_prior_history_windows,
                       percentile_threshold_pct, forward_horizon_days,
                       count(*) AS candidates, count(*) FILTER (WHERE selected) AS selected,
                       count(*) FILTER (WHERE suppressed) AS suppressed
                FROM selection_decisions GROUP BY ALL
            ) d USING (symbol, volatility_window_days, minimum_prior_history_windows,
                       percentile_threshold_pct, forward_horizon_days)
            WHERE r.candidate_count != coalesce(d.candidates,0)
               OR r.selected_count != coalesce(d.selected,0)
               OR r.suppressed_count != coalesce(d.suppressed,0)
        """).fetchone()[0]
        if decisions:
            raise ValueError(f"{decisions} parameter results do not reconcile with decisions")
        baseline_mismatches = self.connection.execute("""
            SELECT count(*) FROM parameter_results r LEFT JOIN (
                SELECT symbol, volatility_window_days, minimum_prior_history_windows,
                       forward_horizon_days, count(gross_return_pct) AS sample_count,
                       avg(gross_return_pct) AS mean_return_pct
                FROM ranked_forward_returns GROUP BY ALL
            ) b USING (symbol, volatility_window_days, minimum_prior_history_windows,
                       forward_horizon_days)
            WHERE b.symbol IS NULL OR r.baseline_sample_count != b.sample_count
               OR NOT (abs(r.baseline_mean_return_pct-b.mean_return_pct) < 1e-9
                       OR r.baseline_mean_return_pct IS NULL AND b.mean_return_pct IS NULL)
        """).fetchone()[0]
        if baseline_mismatches:
            raise ValueError(f"{baseline_mismatches} baseline statistics do not reconcile")
        if grid.get("grouping_scope") == "all_markets":
            low_volatility_market_groups.validate(self.connection)

    def abort(self) -> None:
        if not self.closed:
            self.connection.close()
            self.closed = True


def configure_output_encoding() -> None:
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(encoding="utf-8", errors="replace")


def is_futures_usdt_symbol(symbol: str) -> bool:
    return 4 < len(symbol) <= 40 and symbol.isalnum() and symbol == symbol.upper() and symbol.endswith("USDT")


def load_batch_symbols(batches_db: Path) -> list[str]:
    """Read the distinct crypto batch membership union without writing SQLite."""
    path = RESEARCH_PROFILE.require_batch_database(batches_db)
    if not path.is_file():
        raise FileNotFoundError(f"Batch database not found: {path}")
    try:
        with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as connection:
            rows = connection.execute("SELECT DISTINCT symbol FROM batch_top_symbols").fetchall()
        symbols = sorted({normalize_symbol(row[0]) for row in rows})
    except (sqlite3.Error, ValueError) as exc:
        raise ValueError(f"Cannot read batch_top_symbols from {path}: {exc}") from exc
    if not symbols:
        raise ValueError(f"No symbols in batch_top_symbols in {path}")
    return symbols


def resolve_research_universe(data_dir: Path, batches_db: Path,
                              requested_symbol: str | None = None) -> tuple[list[str], list[str], dict[str, Any]]:
    """Intersect batch members with the actual local Futures daily candle index."""
    path = RESEARCH_PROFILE.require_batch_database(batches_db)
    data_dir = Path(data_dir).resolve()
    if data_dir.is_relative_to((DEFAULT_FUTURES_DATA_DIR / "spot").resolve()):
        raise ValueError("Volatility research requires a Futures candle root, not the Spot store")
    batch_symbols = set(load_batch_symbols(path))
    if requested_symbol is not None and requested_symbol not in batch_symbols:
        raise ValueError(f"{requested_symbol} is not in batch_top_symbols in {path}")
    with closing(open_database_for_read("1d", data_dir=data_dir)) as connection:
        futures_symbols = {row[0] for row in connection.execute(
            "SELECT symbol FROM symbol_state WHERE row_count > 0").fetchall()
            if is_futures_usdt_symbol(row[0])}
    # The producer and dashboard have a USDT-only identity contract.
    supported = {symbol for symbol in batch_symbols if is_futures_usdt_symbol(symbol)}
    requested = {requested_symbol} if requested_symbol is not None else supported
    eligible = sorted(requested & futures_symbols)
    missing = sorted(requested - futures_symbols)
    return eligible, missing, {
        "policy": "distinct batch_top_symbols intersect local Futures USDT daily candle history",
        "batches_db_path": str(path),
        "futures_data_dir": str(data_dir),
        "batch_symbol_count": len(batch_symbols),
        "futures_symbol_count": len(futures_symbols),
        "unsupported_batch_symbols": sorted(batch_symbols - supported),
        "eligible_symbols": eligible,
        "missing_futures_symbols": missing,
    }


def prepare_research_candles(raw: pd.DataFrame | None, symbol: str) -> pd.DataFrame:
    """Normalize loaded OHLC for the shared volatility calculation.

    Daily completion follows the UTC open-day boundary, as before; legacy
    exchange close-time metadata can be anomalous. Retain the original
    positive-price, sorted-date and duplicate-date treatment.
    """
    if raw is None or raw.empty:
        raise FileNotFoundError(f"No completed local Futures daily candles for {symbol}")
    df = raw.copy()
    timestamps = pd.to_datetime(df["Open time"], utc=True, errors="coerce")
    if (timestamps.notna() & timestamps.ne(timestamps.dt.normalize())).any():
        raise ValueError(f"{symbol} contains an off-grid daily candle")
    df["date"] = timestamps.dt.date
    for column in ("Open", "High", "Low", "Close"):
        df[column] = pd.to_numeric(df[column], errors="coerce").astype("float64")
    df = df.dropna(subset=["date", "Open", "High", "Low", "Close"])
    df = df[(df[["Open", "High", "Low", "Close"]] > 0).all(axis=1)]
    df = df.sort_values("date").drop_duplicates("date", keep="last")
    df = df.set_index(pd.to_datetime(df["date"]))
    return df[["Open", "High", "Low", "Close"]]


def build_volatility_history(
    candles: pd.DataFrame,
    window_days: int,
    min_history_windows: int,
    percentile_threshold: float | None,
    requested_horizons: Sequence[int] = FORWARD_HORIZONS,
    *, study: VolatilityStudy = LOW_VOLATILITY_STUDY,
) -> pd.DataFrame:
    """Calculate past-only ranks and exact-day returns, optionally flagging a threshold."""
    if window_days < 2:
        raise ValueError("--window-days must be at least 2")
    if min_history_windows < 1:
        raise ValueError("--min-history-windows must be positive")
    if percentile_threshold is not None and (
        not math.isfinite(percentile_threshold)
        or not 0 <= percentile_threshold <= 100
    ):
        raise ValueError("--percentile-threshold must be between 0 and 100")
    if candles.empty:
        raise ValueError("candles must not be empty")

    # Reindex before shifting so missing candles cannot silently turn a
    # forward horizon or a 180-day volatility window into a longer period.
    calendar = candles.reindex(pd.date_range(candles.index.min(), candles.index.max(), freq="D"))
    close = calendar["Close"]
    if (close.dropna() <= 0).any():
        raise ValueError("close prices must be positive")
    daily_log_return = np.log(close / close.shift(1))
    volatility = daily_log_return.rolling(window_days, min_periods=window_days).std(ddof=1)
    volatility = volatility * math.sqrt(365) * 100

    values = volatility.to_numpy(dtype="float64")
    ranks = np.full(len(values), np.nan)
    prior_medians = np.full(len(values), np.nan)
    prior_counts = np.zeros(len(values), dtype=int)
    prior_valid: list[float] = []
    for position, current in enumerate(values):
        if not math.isfinite(current):
            continue
        if len(prior_valid) >= min_history_windows:
            history = np.asarray(prior_valid)
            prior_counts[position] = len(history)
            ranks[position] = np.count_nonzero(history <= current) / len(history) * 100
            prior_medians[position] = float(np.median(history))
        prior_valid.append(current)

    result = pd.DataFrame(index=calendar.index)
    result["date"] = result.index.date
    result["close_usdt"] = close
    result["annualized_realized_volatility_pct"] = volatility
    result["prior_volatility_windows"] = prior_counts
    result["prior_median_volatility_pct"] = prior_medians
    with np.errstate(divide="ignore", invalid="ignore"):
        result["volatility_vs_prior_median_pct"] = (volatility.to_numpy() / prior_medians - 1) * 100
    result["volatility_history_percentile_pct"] = ranks
    if study.directional:
        reference = calendar["Open"].shift(3)
        reference = reference.where(np.isfinite(reference) & reference.gt(0))
        result["reference_open_date"] = (result.index - pd.Timedelta(3, unit="D")).date
        result["reference_open"] = reference
        result["entry_minus_reference_open"] = close - reference
        result["position_side"] = pd.Series(
            np.where(reference.gt(close), "short", "long"), index=result.index,
        ).where(reference.notna() & close.notna())
        direction = result["position_side"].map({"long": 100, "short": -100})
    else:
        direction = -100 if study.short else 100
    for horizon in requested_horizons:
        future_close = close.shift(-horizon)
        result[f"future_close_{horizon}d_usdt"] = future_close
        result[f"forward_return_{horizon}d_pct"] = (future_close / close - 1) * direction

    ranked = result.loc[result["volatility_history_percentile_pct"].notna()].reset_index(drop=True)
    if percentile_threshold is None:
        return ranked
    return apply_percentile_threshold(ranked, percentile_threshold, study=study)


def apply_percentile_threshold(
    history: pd.DataFrame, threshold: float, *,
    study: VolatilityStudy = LOW_VOLATILITY_STUDY,
) -> pd.DataFrame:
    """Flag qualifying days without mutating the shared ranked history."""
    if not math.isfinite(threshold) or not 0 <= threshold <= 100:
        raise ValueError("--percentile-threshold must be between 0 and 100")
    result = history.copy()
    rank_column = "volatility_history_percentile_pct"
    result.insert(
        result.columns.get_loc(rank_column) + 1,
        study.signal_column,
        result[rank_column] >= threshold if study.upper_tail else result[rank_column] <= threshold,
    )
    return result


def parse_percentile_thresholds(value: str) -> tuple[float, ...]:
    """Parse one or more thresholds without changing their requested order."""
    try:
        thresholds = tuple(float(item.strip()) for item in value.split(","))
    except ValueError as exc:
        raise argparse.ArgumentTypeError(
            "--percentile-threshold must be a number or comma-separated numbers from 0 to 100"
        ) from exc
    if not thresholds or any(
        not math.isfinite(threshold) or not 0 <= threshold <= 100
        for threshold in thresholds
    ):
        raise argparse.ArgumentTypeError(
            "--percentile-threshold must contain finite numbers from 0 to 100"
        )
    return thresholds


def parse_window_grid(value: str) -> tuple[int, ...]:
    """Parse a comma-separated window grid, preserving requested order."""
    try:
        windows = tuple(int(item.strip()) for item in value.split(","))
    except ValueError as exc:
        raise argparse.ArgumentTypeError("--window-days-grid requires integers at least 2") from exc
    if not windows or any(window < 2 for window in windows):
        raise argparse.ArgumentTypeError("--window-days-grid requires integers at least 2")
    return windows


def threshold_output_filename(
    filename: str, symbol: str, threshold: float, occurrence: int
) -> str:
    """Add symbol and threshold tags, distinguishing repeated thresholds."""
    path = Path(filename)
    label = str(threshold).removesuffix(".0").replace(".", "p")
    repeat = f"_{occurrence}" if occurrence > 1 else ""
    return str(path.with_name(f"{path.stem}_{symbol.lower()}_p{label}{repeat}{path.suffix}"))


def evaluation_output_filenames(
    args: argparse.Namespace, symbol: str, window: int,
    threshold: float, occurrence: int,
) -> tuple[str, str, str]:
    filenames = tuple(
        threshold_output_filename(filename, symbol, threshold, occurrence)
        for filename in (args.history_filename, args.events_filename, args.summary_filename)
    )
    if len(args.windows) > 1:
        filenames = tuple(str(Path(filename).with_name(
            f"{Path(filename).stem}_w{window}_m{args.min_history_windows}{Path(filename).suffix}"
        )) for filename in filenames)
    return filenames


def select_events(
    history: pd.DataFrame, requested_horizons: Sequence[int] = FORWARD_HORIZONS,
    *, study: VolatilityStudy = LOW_VOLATILITY_STUDY,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Select signals independently of whether their forward outcome has matured."""
    history = history.sort_values("date").reset_index(drop=True).copy()
    event_frames: list[pd.DataFrame] = []

    for horizon in requested_horizons:
        candidate_column = f"is_{horizon}d_event_candidate"
        selected_column = f"is_selected_{horizon}d_event"
        suppressed_column = f"is_{horizon}d_overlap_suppressed"
        return_column = f"forward_return_{horizon}d_pct"
        candidate = history[study.signal_column]
        if study.directional:
            candidate = candidate & history["position_side"].notna()
        selected = pd.Series(False, index=history.index)
        next_allowed: pd.Timestamp | None = None

        for position in history.index[candidate]:
            event_date = pd.Timestamp(history.at[position, "date"])
            if next_allowed is None or event_date >= next_allowed:
                selected.at[position] = True
                next_allowed = event_date + pd.Timedelta(horizon, unit="D")

        history[candidate_column] = candidate
        history[selected_column] = selected
        history[suppressed_column] = candidate & ~selected

        frame = history.loc[selected, [
            "date",
            "close_usdt",
            f"future_close_{horizon}d_usdt",
            return_column,
            "annualized_realized_volatility_pct",
            "prior_volatility_windows",
            "prior_median_volatility_pct",
            "volatility_vs_prior_median_pct",
            "volatility_history_percentile_pct",
            *((*DIRECTIONAL_REFERENCE_TYPES, "position_side") if study.directional else ()),
        ]].rename(columns={
            "date": "event_date",
            "close_usdt": "entry_close_usdt",
            f"future_close_{horizon}d_usdt": "exit_close_usdt",
            return_column: "forward_return_pct",
        })
        if not frame.empty:
            frame.insert(1, "horizon_days", horizon)
            frame.insert(2, "exit_date", (
                pd.to_datetime(frame["event_date"]) + pd.Timedelta(horizon, unit="D")
            ).dt.date)
            frame.insert(3, "has_complete_return", frame["exit_close_usdt"].notna())
            event_frames.append(frame)

    event_columns = [*EVENT_COLUMNS, *DIRECTIONAL_REFERENCE_TYPES, "position_side"] if study.directional else list(EVENT_COLUMNS)
    if not event_frames:
        return history, pd.DataFrame(columns=event_columns)
    events = pd.concat(event_frames, ignore_index=True)
    events["excess_return_percentage_points"] = np.nan
    events = events.loc[:, event_columns].sort_values(
        ["horizon_days", "event_date"]
    ).reset_index(drop=True)
    return history, events


def json_safe(value: Any, digits: int = 12) -> Any:
    if value is None or value is pd.NA:
        return None
    if isinstance(value, (bool, np.bool_)):
        return bool(value)
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, Integral):
        return int(value)
    if isinstance(value, Real):
        return round(float(value), digits) if math.isfinite(float(value)) else None
    return value


def summarize_series(series: pd.Series) -> dict[str, Any]:
    clean = series.dropna()
    return {
        "count": int(len(clean)),
        "min": json_safe(clean.min()),
        "25th_percentile": json_safe(clean.quantile(0.25)),
        "average": json_safe(clean.mean()),
        "median": json_safe(clean.median()),
        "75th_percentile": json_safe(clean.quantile(0.75)),
        "max": json_safe(clean.max()),
        "positive_pct": json_safe(clean.gt(0).mean() * 100) if len(clean) else None,
    }


def add_relative_event_returns(history: pd.DataFrame, events: pd.DataFrame) -> pd.DataFrame:
    """Attach each event's excess return over all comparable ranked days."""
    events = events.copy()
    for horizon in FORWARD_HORIZONS:
        baseline_mean = history[f"forward_return_{horizon}d_pct"].mean()
        selected = events["horizon_days"].eq(horizon)
        events.loc[selected, "excess_return_percentage_points"] = (
            events.loc[selected, "forward_return_pct"] - baseline_mean
        )
    return events


def build_summary(
    source_path: str,
    symbol: str,
    candles: pd.DataFrame,
    history: pd.DataFrame,
    events: pd.DataFrame,
    window_days: int,
    min_history_windows: int,
    percentile_threshold: float,
    history_path: Path | None,
    events_path: Path | None,
    generated_at: datetime,
    *, study: VolatilityStudy = LOW_VOLATILITY_STUDY,
) -> dict[str, Any]:
    horizon_results: dict[str, Any] = {}
    for horizon in FORWARD_HORIZONS:
        column = f"forward_return_{horizon}d_pct"
        baseline = history[column].dropna()
        selected = events.loc[events["horizon_days"].eq(horizon), "forward_return_pct"]
        baseline_mean = baseline.mean()
        horizon_results[f"{horizon}d"] = {
            **mae_summary(events.loc[events["horizon_days"].eq(horizon)].to_dict("records")),
            f"candidate_{study.name}_days": int(history[f"is_{horizon}d_event_candidate"].sum()),
            "completed_candidate_returns": int(
                (
                    history[f"is_{horizon}d_event_candidate"]
                    & history[column].notna()
                ).sum()
            ),
            "overlapping_signals_suppressed": int(history[f"is_{horizon}d_overlap_suppressed"].sum()),
            "all_eligible_days": summarize_series(baseline),
            study.event_key: summarize_series(selected),
            "average_excess_vs_all_days_percentage_points": json_safe(
                selected.mean() - baseline_mean
            ),
        }

    latest = history.iloc[-1] if not history.empty else None
    return {
        "generated_at_utc": generated_at.isoformat(timespec="seconds"),
        "data_source": SOURCE_LABEL,
        "source_path": source_path,
        "symbol": symbol,
        "usd_proxy": "USDT",
        "volatility_window_days": window_days,
        "minimum_prior_volatility_windows": min_history_windows,
        study.threshold_key: percentile_threshold,
        "history_start": str(candles.index.date[0]),
        "history_end": str(candles.index.date[-1]),
        "history_observations": int(len(candles)),
        "ranked_volatility_days": int(len(history)),
        study.days_key: int(history[study.signal_column].sum()),
        **({"missing_reference_open_days": int((history[study.signal_column] & history["position_side"].isna()).sum())}
           if study.directional else {}),
        "selected_event_horizon_pairs": int(len(events)),
        "completed_event_horizon_pairs": int(events["has_complete_return"].sum()),
        "latest_ranked_day": {key: json_safe(value) for key, value in latest.items()} if latest is not None else None,
        "forward_performance": horizon_results,
        **({"volatility_history_csv": str(history_path), "events_csv": str(events_path)}
           if history_path is not None and events_path is not None else {}),
        "method_note": (
            "Daily log-return sample standard deviation over the configured window is "
            "annualized with sqrt(365). Percentile rank is 100 times the fraction of "
            "earlier valid volatility windows less than or equal to today's value; "
            "there is no future information in the signal. For each horizon, signal "
            "admission and overlap suppression are performed without consulting future-"
            "return availability. The first candidate is selected and later candidates "
            "before its exit date are suppressed; incomplete selected outcomes remain "
            "open and are excluded from return statistics; "
            "each horizon has an independent event schedule. Baseline returns use "
            "all ranked days with that horizon's forward return available. Excess "
            "return is the event mean minus the baseline mean, in percentage points. "
            "Overlapping baseline returns are descriptive, not independent trials."
            + (" Volatility spikes qualify when percentile rank is greater than or equal "
               "to the configured threshold (97 means the top 3%). Ties use the same "
               "less-than-or-equal ranking rule; this measures unusually high realized "
               "volatility, not a day-over-day volatility jump or a threshold crossing."
               if study.upper_tail else "")
            + (" Short returns are measured as 100 * (1 - exit close / entry close), "
               "without fees, funding, leverage or liquidation modeling."
               if study.short else "")
            + (DIRECTIONAL_RULE + " Baselines use the same direction rule on every ranked day."
               if study.directional else "")
        ),
    }


def write_outputs(
    history: pd.DataFrame,
    events: pd.DataFrame,
    output_dir: Path,
    history_filename: str,
    events_filename: str,
    summary_filename: str,
    summary: dict[str, Any],
    *, study: VolatilityStudy = LOW_VOLATILITY_STUDY,
) -> None:
    output_dir.mkdir(parents=True, exist_ok=True)
    history_path = output_dir / history_filename
    events_path = output_dir / events_filename
    summary_path = output_dir / summary_filename
    existing = [path for path in (history_path, events_path, summary_path) if path.exists()]
    if existing:
        if len(existing) != 3:
            raise ValueError(f"incomplete legacy output set at {summary_path}; refusing overwrite")
        try:
            previous = json.loads(summary_path.read_text(encoding="utf-8"))
        except (OSError, ValueError) as exc:
            raise ValueError(f"cannot verify legacy output identity at {summary_path}") from exc
        identity_keys = (
            "source_path", "symbol", "volatility_window_days",
            "minimum_prior_volatility_windows",
            study.threshold_key,
        )
        if any(previous.get(key) != summary.get(key) for key in identity_keys):
            raise ValueError(f"different configuration already uses legacy outputs at {summary_path}")
    history.to_csv(history_path, index=False)
    canonical_rows = study.trade_adapter(
        events,
        symbol=str(summary["symbol"]),
        market_id=MARKET_ID,
        config_identity={
            "data_source": summary["data_source"],
            "symbol": summary["symbol"],
            "volatility_window_days": summary["volatility_window_days"],
            "minimum_prior_volatility_windows": summary["minimum_prior_volatility_windows"],
            study.threshold_key: summary[study.threshold_key],
            "forward_horizons_days": FORWARD_HORIZONS,
        },
    )
    write_trade_csv(
        attach_event_maes(canonical_rows, events),
        events_path,
        extension_columns=(*LOW_VOLATILITY_TRADE_EXTENSIONS, "mae_pct",
                           *(DIRECTIONAL_REFERENCE_TYPES if study.directional else ())),
    )
    summary_path.write_text(json.dumps(summary, indent=2, allow_nan=False), encoding="utf-8")


def build_parser(study: VolatilityStudy = LOW_VOLATILITY_STUDY) -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            f"Study {', '.join(map(str, FORWARD_HORIZONS))}-day returns after "
            f"{study.description}. By default, process distinct batch symbols "
            "with local Futures USDT daily history alphabetically."
            + (" Pool the results across markets for each parameter set." if study.pool_markets else "")
        )
    )
    parser.add_argument(
        "--symbol",
        default=None,
        help="Process a single batch symbol with local USD-M Futures daily history.",
    )
    parser.add_argument("--batches-db", type=Path, default=DEFAULT_BATCHES_DB,
                        help=f"Crypto batch membership database. Default: {DEFAULT_BATCHES_DB}")
    parser.add_argument("--data-dir", type=Path, default=DEFAULT_FUTURES_DATA_DIR,
                        help=f"Local Futures daily candle root. Default: {DEFAULT_FUTURES_DATA_DIR}")
    parser.add_argument("--window-days", type=int, default=180, help="Rolling daily-return volatility window. Default: 180.")
    parser.add_argument("--window-days-grid", type=parse_window_grid, default=None,
                        help="Comma-separated volatility windows; overrides --window-days for a sweep.")
    parser.add_argument("--min-history-windows", type=int, default=DEFAULT_MIN_HISTORY_WINDOWS,
                        help=f"Prior volatility windows required before percentile ranking. Default: {DEFAULT_MIN_HISTORY_WINDOWS}.")
    parser.add_argument("--percentile-threshold", type=parse_percentile_thresholds,
                        default=study.thresholds,
                        help=("One threshold or comma-separated thresholds from 0 to 100, in run order. "
                              f"Default: {','.join(f'{value:g}' for value in study.thresholds)}."
                              + (" Select ranks >= threshold; 97 means the top 3%%."
                                 if study.upper_tail else "")))
    parser.add_argument("--output-dir", type=Path, default=DEFAULT_OUTPUT_DIR, help="Output directory.")
    parser.add_argument("--workers", type=int, default=DEFAULT_WORKERS,
                        help=f"Maximum symbols processed concurrently. Default: {DEFAULT_WORKERS}.")
    parser.add_argument("--artifact-path", type=Path, default=None,
                        help=f"DuckDB sweep artifact. Default: <output-dir>/{study.artifact_filename}.")
    if study.publish_individual_outputs:
        parser.add_argument(
            "--history-filename",
            default=study.history_filename,
            help="Base filename for ranked daily volatility CSV; symbol and threshold are added.",
        )
        parser.add_argument(
            "--events-filename",
            default=f"{study.output_prefix}_events.csv",
            help="Base filename for canonical event CSV; symbol and threshold are added.",
        )
        parser.add_argument(
            "--summary-filename",
            default=f"{study.output_prefix}_summary.json",
            help="Base filename for summary JSON; symbol and threshold are added.",
        )
    parser.set_defaults(study=study)
    return parser


@dataclass
class ThresholdResult:
    threshold: float
    occurrence: int
    history: pd.DataFrame
    events: pd.DataFrame
    summary: dict[str, Any]
    filenames: tuple[str, str, str] | None


@dataclass
class WindowResult:
    window: int
    ranked_history: pd.DataFrame | None
    skip_reason: str | None
    thresholds: list[ThresholdResult]


@dataclass
class SymbolResult:
    symbol: str
    candles: pd.DataFrame | None
    windows: list[WindowResult]
    skip_reason: str | None = None
    error: Exception | None = None
    error_window: int | None = None
    error_threshold: float | None = None


def compute_symbol(
    symbol: str, args: argparse.Namespace, output_dir: Path,
    generated_at: datetime, raw_history: pd.DataFrame | None,
) -> SymbolResult:
    """Calculate one preloaded symbol without touching shared run state."""
    current_window: int | None = None
    current_threshold: float | None = None
    try:
        try:
            candles = prepare_research_candles(raw_history, symbol)
        except FileNotFoundError as exc:
            return SymbolResult(symbol, None, [], skip_reason=str(exc))

        adverse_prices = adverse_paths(candles, args.study)
        windows: list[WindowResult] = []
        for window in args.windows:
            current_window, current_threshold = window, None
            base_history = build_volatility_history(
                candles, window, args.min_history_windows, None, FORWARD_HORIZONS, study=args.study
            )
            if base_history.empty:
                reason = (
                    f"Insufficient history: need {args.min_history_windows} "
                    f"prior {window}-day volatility windows"
                )
                windows.append(WindowResult(window, None, reason, []))
                continue
            thresholds: list[ThresholdResult] = []
            occurrences: dict[float, int] = {}
            for threshold in args.percentile_threshold:
                current_threshold = threshold
                occurrences[threshold] = occurrences.get(threshold, 0) + 1
                filenames = (evaluation_output_filenames(
                    args, symbol, window, threshold, occurrences[threshold]
                ) if args.study.publish_individual_outputs else None)
                history, events = select_events(
                    apply_percentile_threshold(base_history, threshold, study=args.study),
                    FORWARD_HORIZONS, study=args.study,
                )
                events = add_relative_event_returns(history, events)
                events = annotate_study_maes(events, adverse_prices, args.study)
                summary = build_summary(
                    str(args.source_path), symbol, candles, history, events,
                    window, args.min_history_windows, threshold,
                    output_dir / filenames[0] if filenames is not None else None,
                    output_dir / filenames[1] if filenames is not None else None,
                    generated_at,
                    study=args.study,
                )
                if filenames is not None:
                    summary["summary_json"] = str(output_dir / filenames[2])
                thresholds.append(ThresholdResult(threshold, occurrences[threshold],
                                                  history, events, summary, filenames))
            windows.append(WindowResult(window, base_history, None, thresholds))
        skip_reason = None if any(window.ranked_history is not None for window in windows) else windows[0].skip_reason
        return SymbolResult(symbol, candles, windows, skip_reason=skip_reason)
    except Exception as exc:
        return SymbolResult(symbol, None, [], error=exc,
                            error_window=current_window, error_threshold=current_threshold)


def persist_symbol(
    result: SymbolResult, position: int, total: int,
    args: argparse.Namespace, output_dir: Path, artifact: LowVolatilityArtifact,
) -> str | None:
    """Write one computed symbol on the coordinator thread, within its transaction."""
    symbol = result.symbol
    if result.candles is None:
        assert result.skip_reason is not None
        artifact.skip(symbol, None, result.skip_reason)
        return result.skip_reason
    candles = result.candles
    valid_windows = 0
    for window_result in result.windows:
        window = window_result.window
        artifact.current_window, artifact.current_threshold = window, None
        if window_result.skip_reason is not None:
            artifact.skip(symbol, window, window_result.skip_reason)
            continue
        assert window_result.ranked_history is not None
        valid_windows += 1
        artifact.add_ranked_history(symbol, window, window_result.ranked_history,
                                    candles.index.max().date())
        for threshold_result in window_result.thresholds:
            threshold = threshold_result.threshold
            artifact.current_threshold = threshold
            print(f"\n=== [{position}/{total}] {symbol} | percentile threshold {threshold:g}% ===")
            history, events, summary = (threshold_result.history, threshold_result.events,
                                        threshold_result.summary)
            if threshold_result.filenames is not None:
                write_outputs(history, events, output_dir, *threshold_result.filenames,
                              summary, study=args.study)
            if threshold_result.occurrence == 1:
                artifact.add_evaluation(symbol, window, threshold, candles, history,
                                        events, FORWARD_HORIZONS)

            print(f"Data source: {SOURCE_LABEL} ({args.source_path})")
            print(f"History: {summary['history_start']} to {summary['history_end']} ({summary['history_observations']:,} days)")
            print(f"Ranked volatility days: {summary['ranked_volatility_days']:,}")
            tail_label = f"Top {100 - threshold:g}%" if args.study.upper_tail else f"Bottom {threshold:g}%"
            print(f"{tail_label} volatility days: {summary[args.study.days_key]:,}")
            if args.study.directional:
                print(f"Signals skipped for missing three-day reference open: {summary['missing_reference_open_days']:,}")
            print(f"Completed event/horizon pairs: {summary['completed_event_horizon_pairs']:,}")
            if threshold_result.filenames is not None:
                history_filename, events_filename, summary_filename = threshold_result.filenames
                print(f"Volatility history: {output_dir / history_filename}")
                print(f"Selected events: {output_dir / events_filename}")
                print(f"Summary: {output_dir / summary_filename}")
            for horizon in FORWARD_HORIZONS:
                performance = summary["forward_performance"][f"{horizon}d"]
                event_count = performance[args.study.event_key]["count"]
                suppressed_count = performance["overlapping_signals_suppressed"]
                event_mean = performance[args.study.event_key]["average"]
                baseline_mean = performance["all_eligible_days"]["average"]
                excess = performance["average_excess_vs_all_days_percentage_points"]
                if event_mean is None or baseline_mean is None:
                    print(f"{horizon}d: no completed events available for comparison")
                else:
                    print(f"{horizon}d: {event_count} events, {suppressed_count} overlapping signals skipped; "
                          f"mean return {event_mean:+.2f}%, "
                          f"all days {baseline_mean:+.2f}%, excess {excess:+.2f} pp")
    artifact.add_symbol(symbol, candles, valid_windows)
    return result.skip_reason


def print_top_market_group_sets(grouped: pd.DataFrame) -> None:
    """Display the best completed-return strategies, not individual markets."""
    ranked = grouped.loc[
        grouped["eligible"] & grouped["completed_count"].gt(0)
        & np.isfinite(grouped["mean_return_pct"]) & np.isfinite(grouped["median_return_pct"])
    ].sort_values(
        ["mean_return_pct", "median_return_pct", "completed_count", "group_id"],
        ascending=[False, False, False, True],
    )
    print(f"Sets with rankable returns: {len(ranked):,}")
    print("\nTop 10 all-market strategy sets (highest mean completed-trade return)")
    if ranked.empty:
        print("  No strategy sets with completed return statistics.")
        return
    columns = {
        "volatility_window_days": "Window (d)",
        "minimum_prior_history_windows": "Prior windows",
        "percentile_threshold_pct": "Percentile",
        "forward_horizon_days": "Hold (d)",
        "completed_count": "Closed trades",
        "mean_return_pct": "Mean (%)",
        "median_return_pct": "Median (%)",
    }
    display = ranked.head(10)[list(columns)].rename(columns=columns)
    display.insert(0, "Rank", range(1, len(display) + 1))
    print(display.to_string(index=False, float_format=lambda value: f"{value:g}", formatters={
        "Mean (%)": lambda value: f"{value:.3f}",
        "Median (%)": lambda value: f"{value:.3f}",
    }))


def print_final_counts(
    successful: list[str], skipped: dict[str, str], failed: dict[str, str],
    artifact: LowVolatilityArtifact | None = None,
) -> None:
    print("\nFinal symbol counts:")
    print(f"Successful: {len(successful)}")
    print(f"Skipped: {len(skipped)}")
    for symbol, reason in skipped.items():
        print(f"  Skipped {symbol}: {reason}")
    print(f"Failed: {len(failed)}")
    for symbol, reason in failed.items():
        print(f"  Failed {symbol}: {reason}")
    if artifact is not None:
        print(f"{'Symbol evidence' if artifact.study.pool_markets else 'Parameter grid'} rows: {artifact.expected_results}")
        print(f"Selected trade rows: {artifact.expected_trades}")
        print(f"Coverage rows: {artifact.expected_coverage}")
        print(f"Daily candle rows: {artifact.expected_candles}")
        print(f"Database target path: {artifact.destination}")
        print(f"Companion JSON target path: {artifact.companion} "
              f"({'published' if artifact.companion_published else 'not published for this run'})")


def run_sweep(
    argv: list[str] | None = None, *, study: VolatilityStudy,
    history_loader: Callable[[Sequence[str], Path, datetime], dict[str, pd.DataFrame]],
) -> int:
    """Run a daily volatility sweep using the entrypoint's own history loader."""
    configure_output_encoding()
    parser = build_parser(study)
    args = parser.parse_args(argv)

    if args.window_days < 2:
        parser.error("--window-days must be at least 2")
    args.windows = tuple(dict.fromkeys(args.window_days_grid or (args.window_days,)))
    if args.min_history_windows < 1:
        parser.error("--min-history-windows must be positive")
    if args.workers < 1:
        parser.error("--workers must be at least 1")

    symbol = args.symbol.strip().upper() if args.symbol is not None else None
    if symbol is not None and not is_futures_usdt_symbol(symbol):
        parser.error("--symbol must be a Binance USD-M Futures USDT symbol")

    successful: list[str] = []
    skipped: dict[str, str] = {}
    failed: dict[str, str] = {}
    output_dir = args.output_dir.expanduser().resolve()
    artifact_path = (args.artifact_path.expanduser().resolve() if args.artifact_path
                     else output_dir / study.artifact_filename)
    if artifact_path.suffix.lower() not in {".duckdb", ".db"}:
        parser.error("--artifact-path must use a .duckdb or .db extension")
    data_dir = args.data_dir.expanduser().resolve()
    try:
        batches_db = RESEARCH_PROFILE.require_batch_database(args.batches_db)
    except ValueError as exc:
        parser.error(str(exc))
    args.source_path = db_path_for_interval("1d", data_dir=data_dir).resolve()
    protected = {batches_db, args.source_path}
    if (artifact_path in protected or artifact_path.with_suffix(".json") in protected
            or (study.pool_markets and study.publish_group_csv and artifact_path.with_suffix(".csv") in protected)):
        parser.error("Research outputs must not overwrite the batch or Futures candle database")
    if study.publish_individual_outputs:
        output_names = (args.history_filename, args.events_filename, args.summary_filename)
        if len({str((output_dir / name).resolve()).casefold() for name in output_names}) != 3:
            parser.error("history, events, and summary filenames must be distinct")
        if str(artifact_path).casefold() in {
            str((output_dir / name).resolve()).casefold() for name in output_names
        }:
            parser.error("--artifact-path must differ from legacy output files")
    try:
        symbols, missing_symbols, universe = resolve_research_universe(data_dir, batches_db, symbol)
    except (duckdb.Error, OSError, ValueError, RuntimeError) as exc:
        print(f"Error resolving batch/Futures universe: {exc}", file=sys.stderr)
        return 1
    requested_symbols = sorted([*symbols, *missing_symbols])
    skipped.update({item: "No stored Futures daily candle history" for item in missing_symbols})
    universe["mode"] = "single_batch_futures_symbol" if symbol is not None else "batch_futures_intersection"
    universe["not_in_exchange_info_symbols"] = []
    unsupported = universe["unsupported_batch_symbols"]
    if unsupported:
        print(f"Ignoring {len(unsupported)} unsupported non-USDT batch symbols.")
    print(f"Batch symbols considered: {len(requested_symbols)}; eligible Futures markets: {len(symbols)}; excluded: {len(skipped)}.")
    if not symbols:
        print("No eligible batch markets with Futures history. Existing research outputs were not replaced.")
        print_final_counts(successful, skipped, failed)
        return 0

    if study.publish_individual_outputs:
        reserved_outputs = set()
        for current_symbol in symbols:
            for window in args.windows:
                occurrences: dict[float, int] = {}
                for threshold in args.percentile_threshold:
                    occurrences[threshold] = occurrences.get(threshold, 0) + 1
                    reserved_outputs.update(str((output_dir / filename).resolve()).casefold()
                        for filename in evaluation_output_filenames(
                            args, current_symbol, window, threshold, occurrences[threshold]))
        companion_path = artifact_path.with_suffix(".json")
        if (str(artifact_path).casefold() in reserved_outputs
                or str(companion_path).casefold() in reserved_outputs
                or str(companion_path).casefold() in {
                    str((output_dir / filename).resolve()).casefold() for filename in output_names
                }):
            parser.error("artifact and companion paths must differ from legacy output files")

    generated_at = datetime.now(timezone.utc)
    cutoff = pd.Timestamp(generated_at).floor("D").to_pydatetime()
    try:
        histories = history_loader(symbols, data_dir, cutoff)
    except Exception as exc:
        print(f"Error loading local Futures daily candles: {exc}", file=sys.stderr)
        return 1
    try:
        artifact = LowVolatilityArtifact(
            artifact_path, generated_at=generated_at, cutoff=cutoff,
            source_url=str(args.source_path), symbols=requested_symbols, windows=args.windows,
            thresholds=args.percentile_threshold, horizons=FORWARD_HORIZONS,
            min_history_windows=args.min_history_windows,
            requested_windows=args.window_days_grid or (args.window_days,),
            universe=universe,
            study=study,
        )
    except Exception as exc:
        print(f"Error creating {study.name.replace('_', '-')} artifact: {exc}", file=sys.stderr)
        return 1
    print(f"Processing {len(symbols)} Futures symbol(s) in alphabetical order.")
    worker_count = min(args.workers, len(symbols))
    executor: ThreadPoolExecutor | None = None
    pending: dict[int, Future[SymbolResult]] = {}
    next_symbol = 0

    def submit_next() -> None:
        nonlocal next_symbol
        if next_symbol < len(symbols):
            assert executor is not None
            pending[next_symbol] = executor.submit(
                compute_symbol, symbols[next_symbol], args, output_dir,
                generated_at, histories.pop(symbols[next_symbol], None),
            )
            next_symbol += 1

    try:
        for excluded_symbol, reason in skipped.items():
            for window in args.windows:
                artifact.skip(excluded_symbol, window, reason)
        try:
            executor = ThreadPoolExecutor(max_workers=worker_count)
            for _ in range(worker_count):
                submit_next()
            for index, current_symbol in enumerate(symbols):
                print(f"\n[{index + 1}/{len(symbols)}] {current_symbol}: evaluating loaded daily candles...", flush=True)
                future = pending.pop(index)
                try:
                    result = future.result()
                except Exception as exc:
                    result = SymbolResult(current_symbol, None, [], error=exc)
                transaction_open = False
                try:
                    artifact.begin_symbol()
                    transaction_open = True
                    if result.error is not None:
                        artifact.fail(current_symbol,
                                      f"{type(result.error).__name__}: {result.error}",
                                      result.error_window, result.error_threshold)
                        skip_reason = None
                    else:
                        skip_reason = persist_symbol(
                            result, index + 1, len(symbols), args, output_dir, artifact,
                        )
                    artifact.end_symbol(commit=True)
                    transaction_open = False
                except Exception as exc:
                    failed_window = artifact.current_window
                    failed_threshold = artifact.current_threshold
                    if transaction_open:
                        artifact.end_symbol(commit=False)
                    artifact.fail(current_symbol, f"{type(exc).__name__}: {exc}",
                                  failed_window, failed_threshold)
                    result.error = exc
                if result.error is not None:
                    failed[current_symbol] = f"{type(result.error).__name__}: {result.error}"
                    print(f"Failed {current_symbol}: {failed[current_symbol]}", file=sys.stderr)
                elif skip_reason is not None:
                    skipped[current_symbol] = skip_reason
                    print(f"Skipped {current_symbol}: {skip_reason}")
                else:
                    successful.append(current_symbol)
                # A slot is refilled only after its ordered result is persisted.
                # This bounds all running and completed, unconsumed symbol results.
                del result, future
                submit_next()
        finally:
            for future in pending.values():
                future.cancel()
            if executor is not None:
                executor.shutdown(wait=True, cancel_futures=True)
    except BaseException:
        artifact.abort()
        raise

    try:
        if successful and not failed:
            try:
                artifact.publish(successful=len(successful), skipped=len(skipped), failed=0)
                print(f"Research artifact: {artifact_path}")
                print(f"Consolidated sweep summary: {artifact.companion}")
            except Exception as exc:
                failed["<publication>"] = f"{type(exc).__name__}: {exc}"
                print(f"Failed to publish research artifact: {exc}", file=sys.stderr)
                artifact.abort()
        else:
            try:
                failure_path = artifact.publish_failed(
                    successful=len(successful), skipped=len(skipped), failed=len(failed)
                )
                print(f"Incomplete research artifact: {failure_path}")
            except Exception as exc:
                print(f"Failed to publish incomplete research artifact: {exc}", file=sys.stderr)
                artifact.abort()
    except BaseException:
        artifact.abort()
        raise

    print_final_counts(successful, skipped, failed, artifact)
    return 0 if successful and not failed else 1
