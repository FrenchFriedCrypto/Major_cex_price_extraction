"""Thin service interface over the existing exchange-specific kline adapters."""

import importlib

from collector_schedule import count_candles
from futures_common import FetchResult, floor_to_candle_boundary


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
