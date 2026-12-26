"""Thin service interface over the existing exchange-specific kline adapters."""

import importlib

from collector_schedule import CandleJob, count_candles
from futures_common import (FetchResult, FetchStatus, KlineValidationError, expected_open_times,
                            floor_to_candle_boundary, validate_raw_kline_rows)


DAY_MS = 86400000
STEP_5M = 300000


class ExchangeAdapter:
    def __init__(self, exchange, config):
        self.exchange = exchange
        self.module = importlib.import_module(f"01_futures_{exchange}")
        self.config = config

    def batch_limit(self, interval):
        if self.exchange == "bitget":
            native_limit = self.module.bitget_batch_candles(interval)
        elif self.exchange == "hyperliquid":
            native_limit = self.module.HYPERLIQUID_CANDLE_LIMIT
        else:
            native_limit = self.module.KLINE_LIMIT
        return min(native_limit, self.config.scheduling.batch_candles[self.exchange])

    def fetch(self, job):
        if (job.exchange != self.exchange or job.interval not in self.module.INTERVALS
                or job.start_ms >= job.end_ms
                or floor_to_candle_boundary(job.interval, job.start_ms) != job.start_ms
                or floor_to_candle_boundary(job.interval, job.end_ms) != job.end_ms
                or count_candles(job.interval, job.start_ms, job.end_ms) > self.batch_limit(job.interval)):
            return FetchResult.terminal_failure("invalid adapter request window")
        api_interval = self.module.INTERVALS[job.interval]
        if self.exchange == "hyperliquid":
            return self.module.fetch_klines(job.symbol, api_interval, job.start_ms, job.end_ms)
        # The production service requires the documented quote turnover field;
        # don't silently mix base/contract volumes with quote turnover.
        return self.module.fetch_klines(job.symbol, api_interval, job.start_ms, job.end_ms,
                                        strict_volume=True)

    def probe_history(self, now):
        """Calibrate MEXC 5m availability, not a contractual retention limit.

        Two liquid controls must agree on an exact contiguous suffix and
        also return no data in an older independent sample. Any inconclusive
        or malformed evidence disables the hint; never write probe candles.
        """
        if self.exchange != "mexc":
            raise ValueError("history probe is only supported for MEXC")
        capacity = self.batch_limit("5m")
        if capacity < 2:
            return None, "batch limit too small for history calibration"
        start = floor_to_candle_boundary("5m", now - 365 * DAY_MS)
        end = start + capacity * STEP_5M
        floors = []
        for symbol in ("BTC_USDT", "ETH_USDT"):
            job = CandleJob("mexc", 0, symbol, symbol, "5m", start, end, "availability_probe")
            result = self.fetch(job)
            if not isinstance(result, FetchResult) or result.status != FetchStatus.SUCCESS_ROWS or not result.rows:
                return None, f"{symbol}: history calibration returned no usable data"
            try:
                validate_raw_kline_rows(result.rows, symbol=symbol, interval="5m", start_ms=start,
                                        end_ms=end, require_full_window=False)
                opens = sorted({int(float(row[0])) for row in result.rows})
            except (KlineValidationError, TypeError, ValueError, OverflowError) as exc:
                return None, f"{symbol}: invalid history calibration: {exc}"
            if opens != expected_open_times(opens[0], end, "5m"):
                return None, f"{symbol}: history calibration is not a contiguous suffix"
            floors.append(opens[0])
        if floors[0] != floors[1]:
            return None, "history calibration controls disagree"
        if floors[0] == start:
            return None, None  # older data is available; do not defer it
        older = start - 30 * DAY_MS
        for symbol in ("BTC_USDT", "ETH_USDT"):
            job = CandleJob("mexc", 0, symbol, symbol, "5m", older,
                            older + min(capacity, 288) * STEP_5M, "availability_probe")
            result = self.fetch(job)
            if not isinstance(result, FetchResult) or result.status != FetchStatus.SUCCESS_EMPTY or result.rows:
                return None, f"{symbol}: older control did not confirm an empty response"
        return floors[0], None
