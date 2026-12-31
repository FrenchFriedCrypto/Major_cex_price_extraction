"""Bounded, read-only candle access for the integrated research Trade Viewer."""
from __future__ import annotations

import math
import sys
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any
import duckdb

from .registry import REPO_ROOT

if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

import lib_candle  # noqa: E402


MAX_CANDLES = 12_000
MAX_QUERY_YEARS = 20


class CandleRequestError(ValueError):
    """The requested timeframe or range is invalid."""


class CandleUnavailable(RuntimeError):
    """A completed candle database or symbol coverage is unavailable."""


def _datetime_from_epoch(value: int) -> datetime:
    return datetime.fromtimestamp(value, tz=timezone.utc).replace(tzinfo=None)


def _epoch_from_database(value: Any) -> int:
    if hasattr(value, "to_pydatetime"):
        value = value.to_pydatetime()
    if not isinstance(value, datetime):
        value = datetime.fromisoformat(str(value))
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    else:
        value = value.astimezone(timezone.utc)
    return int(value.timestamp())


class CandleRepository:
    """Use the repository's shared candle contract without exposing paths or symbols."""

    def __init__(self, data_dir: str | Path | None = None):
        self.data_dir = Path(data_dir or lib_candle.DEFAULT_DATA_DIR).resolve()

    def latest_completed_daily_candle_date(self) -> date | None:
        """Return the newest date stored in the completed daily DuckDB."""
        connection = lib_candle.open_database_for_read("1d", data_dir=self.data_dir)
        try:
            row = connection.execute(
                "SELECT MAX(CAST(open_time AS DATE)) FROM candles"
            ).fetchone()
        finally:
            connection.close()
        return row[0] if row else None

    def available_timeframes(self, symbol: str | None = None) -> list[str]:
        try:
            normalized_symbol = lib_candle.normalize_symbol(symbol) if symbol else None
        except ValueError as exc:
            raise CandleRequestError(str(exc)) from exc
        available: list[str] = []
        for interval in lib_candle.SUPPORTED_INTERVALS:
            path = lib_candle.db_path_for_interval(interval, data_dir=self.data_dir)
            if not path.is_file():
                continue
            try:
                connection = lib_candle.open_database_for_read(interval, data_dir=self.data_dir)
                try:
                    if normalized_symbol and not lib_candle.symbol_exists(
                        interval, normalized_symbol, data_dir=self.data_dir, connection=connection
                    ):
                        continue
                finally:
                    connection.close()
            except (FileNotFoundError, lib_candle.CandleStoreError, OSError, duckdb.Error):
                continue
            available.append(interval)
        return available

    def _candidate_timeframes(self, requested: str, start_epoch: int, end_epoch: int) -> list[str]:
        try:
            normalized = lib_candle.normalize_interval(requested)
        except ValueError as exc:
            raise CandleRequestError(str(exc)) from exc
        available = self.available_timeframes()
        if normalized not in available:
            raise CandleUnavailable(f"Candle timeframe {normalized} is not available in the completed candle store.")
        duration = max(1, end_epoch - start_epoch)
        requested_seconds = lib_candle.INTERVAL_SECONDS[normalized]
        # Both ends of the database range may be present, so reserve one slot
        # for the inclusive boundary instead of relying on duration/interval.
        minimum_seconds = math.ceil(duration / (MAX_CANDLES - 1))
        candidates = sorted(
            (
                interval for interval in available
                if lib_candle.INTERVAL_SECONDS[interval] >= max(requested_seconds, minimum_seconds)
            ),
            key=lambda interval: lib_candle.INTERVAL_SECONDS[interval],
        )
        if not candidates:
            raise CandleRequestError(
                "The selected time range is too wide for the available candle timeframes."
            )
        return candidates

    def load(self, symbol: str, requested_timeframe: str, start_epoch: int, end_epoch: int) -> dict[str, Any]:
        try:
            normalized_symbol = lib_candle.normalize_symbol(symbol)
        except ValueError as exc:
            raise CandleRequestError(str(exc)) from exc
        if isinstance(start_epoch, bool) or isinstance(end_epoch, bool):
            raise CandleRequestError("Candle start and end must be Unix seconds.")
        if end_epoch <= start_epoch:
            raise CandleRequestError("Candle end time must be after the start time.")
        maximum_span = MAX_QUERY_YEARS * 366 * 24 * 60 * 60
        if end_epoch - start_epoch > maximum_span:
            raise CandleRequestError(f"Candle requests are limited to {MAX_QUERY_YEARS} years.")
        try:
            start_datetime = _datetime_from_epoch(start_epoch)
            end_datetime = _datetime_from_epoch(end_epoch)
        except (OverflowError, OSError, ValueError) as exc:
            raise CandleRequestError("Candle start or end is outside the supported timestamp range.") from exc

        candidates = self._candidate_timeframes(requested_timeframe, start_epoch, end_epoch)
        actual_timeframe: str | None = None
        frame = None
        last_error: BaseException | None = None
        for candidate in candidates:
            try:
                connection = lib_candle.open_database_for_read(candidate, data_dir=self.data_dir)
                try:
                    if not lib_candle.symbol_exists(
                        candidate, normalized_symbol, data_dir=self.data_dir, connection=connection
                    ):
                        continue
                    frame = lib_candle.load_raw_candles(
                        candidate,
                        normalized_symbol,
                        start_datetime,
                        end_datetime,
                        data_dir=self.data_dir,
                        connection=connection,
                    )
                    if len(frame) > MAX_CANDLES:
                        last_error = CandleRequestError(
                            f"{candidate} returned {len(frame):,} candles, above the "
                            f"{MAX_CANDLES:,}-candle safety limit."
                        )
                        frame = None
                        continue
                    actual_timeframe = candidate
                    break
                finally:
                    connection.close()
            except (FileNotFoundError, lib_candle.CandleStoreError, OSError, duckdb.Error) as exc:
                last_error = exc

        if actual_timeframe is None or frame is None:
            if isinstance(last_error, CandleRequestError):
                raise last_error
            detail = f": {last_error}" if last_error else ""
            raise CandleUnavailable(
                f"No completed candle coverage is available for {normalized_symbol}{detail}"
            )
        candles: list[dict[str, Any]] = []
        for row in frame.itertuples(index=False, name=None):
            open_time, open_price, high, low, close, _volume, _close_time = row
            try:
                values = tuple(float(value) for value in (open_price, high, low, close))
            except (TypeError, ValueError, OverflowError):
                continue
            if not all(math.isfinite(value) for value in values):
                continue
            normalized_open, normalized_high, normalized_low, normalized_close = values
            candles.append({
                "time": _epoch_from_database(open_time),
                "open": normalized_open,
                "high": normalized_high,
                "low": normalized_low,
                "close": normalized_close,
            })
        if not candles:
            raise CandleUnavailable(
                f"{normalized_symbol}@{actual_timeframe} has no candles in the requested window."
            )

        requested = lib_candle.normalize_interval(requested_timeframe)
        return {
            "symbol": normalized_symbol,
            "requested_timeframe": requested,
            "actual_timeframe": actual_timeframe,
            "aggregated": actual_timeframe != requested,
            "max_candles": MAX_CANDLES,
            "truncated": False,
            "candles": candles,
            "coverage": {
                "requested_start": start_epoch,
                "requested_end": end_epoch,
                "start": candles[0]["time"],
                "end": candles[-1]["time"],
                "count": len(candles),
            },
        }
