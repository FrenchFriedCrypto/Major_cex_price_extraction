"""First transactional hot-store primitive.

Storage is keyed by registry lifecycle, not just symbol text. The legacy
validator is reused before committing every complete, settled window.
The archive publisher validates immutable Parquet generations before eviction.
"""

from futures_common import (
    FetchResult, FetchWindowError, KlineValidationError, INTERVAL_MS, expected_open_times,
    settled_candle_end_ms, validate_raw_kline_rows, candle_close_ms,
    floor_to_candle_boundary,
)


class HotStore:
    def __init__(self, registry):
        self.registry = registry
        self.db = registry.db

    def commit_window(self, market_id, symbol, interval, start_ms, end_ms,
                      result: FetchResult, *, now_ms, settlement_delay_ms=30000,
                      on_commit=None):
        if not isinstance(result, FetchResult) or not result.succeeded:
            if isinstance(result, FetchResult):
                raise FetchWindowError(result)
            raise TypeError("expected a typed FetchResult")
        if (start_ms >= end_ms
                or settlement_delay_ms < 30000
                or end_ms > settled_candle_end_ms(interval, now_ms,
                                                    settlement_delay_ms=settlement_delay_ms)):
            raise KlineValidationError("window is empty or not settled")
        # API windows are already bounded by the adapter; protect storage from
        # accidental huge expected-range allocation at this public boundary.
        if end_ms - start_ms > 10000 * 31 * 86400000:
            raise KlineValidationError("request window exceeds storage bound")
        if interval != "1M":
            if (end_ms - start_ms) // INTERVAL_MS[interval] > 10000:
                raise KlineValidationError("request window exceeds storage bound")
        rows = validate_raw_kline_rows(
            result.rows, symbol=symbol, interval=interval, start_ms=start_ms,
            end_ms=end_ms, require_full_window=True,
        )
        opens = expected_open_times(start_ms, end_ms, interval)
        with self.registry.transaction():
            market = self.db.execute(
                "SELECT symbol, listing_ms FROM markets WHERE id=?", (market_id,)
            ).fetchone()
            if market is None or market["symbol"] != symbol:
                raise ValueError("market lifecycle/symbol does not match the requested window")
            if (market["listing_ms"] is not None and start_ms <
                    floor_to_candle_boundary(interval, market["listing_ms"])):
                raise KlineValidationError("window starts before listing")
            revision = self.db.execute(
                "UPDATE candle_revision SET revision=revision+1 WHERE singleton=1 RETURNING revision"
            ).fetchone()[0]
            self.db.executemany(
                """INSERT INTO hot_candles
                   (market_id,interval,open_ms,close_ms,symbol,open,high,low,close,volume,revision)
                   VALUES (?,?,?,?,?,?,?,?,?,?,?)
                   ON CONFLICT(market_id, interval, open_ms) DO UPDATE SET
                       close_ms=excluded.close_ms, symbol=excluded.symbol,
                       open=excluded.open, high=excluded.high, low=excluded.low,
                       close=excluded.close, volume=excluded.volume, revision=excluded.revision
                   WHERE hot_candles.symbol<>excluded.symbol OR hot_candles.close_ms<>excluded.close_ms
                      OR hot_candles.open<>excluded.open OR hot_candles.high<>excluded.high
                      OR hot_candles.low<>excluded.low OR hot_candles.close<>excluded.close
                      OR hot_candles.volume<>excluded.volume""",
                ((market_id, interval, open_ms, candle_close_ms(open_ms, interval),
                  symbol, *row[1:6], revision) for open_ms, row in zip(opens, rows)),
            )
            # Merge only touching/overlapping verified ranges. A successful
            # later window must never obscure an unresolved earlier gap.
            touching = self.db.execute(
                """SELECT start_ms,end_ms FROM verified_coverage
                   WHERE market_id=? AND interval=? AND start_ms<=? AND end_ms>=?""",
                (market_id, interval, end_ms, start_ms),
            ).fetchall()
            merged_start = min([start_ms] + [row["start_ms"] for row in touching])
            merged_end = max([end_ms] + [row["end_ms"] for row in touching])
            self.db.executemany(
                "DELETE FROM verified_coverage WHERE market_id=? AND interval=? AND start_ms=?",
                ((market_id, interval, row["start_ms"]) for row in touching),
            )
            self.db.execute("INSERT INTO verified_coverage VALUES (?,?,?,?)",
                            (market_id, interval, merged_start, merged_end))
            if on_commit is not None:
                on_commit(revision)
        return revision

    def coverage(self, market_id, interval):
        return [tuple(row) for row in self.db.execute(
            """SELECT start_ms,end_ms FROM verified_coverage
               WHERE market_id=? AND interval=? ORDER BY start_ms""",
            (market_id, interval),
        )]

    def gaps(self, market_id, interval, start_ms, end_ms):
        """Return gaps inside the expected half-open range without scanning candles."""
        result = []
        cursor = start_ms
        for covered_start, covered_end in self.coverage(market_id, interval):
            if covered_end <= cursor:
                continue
            if covered_start >= end_ms:
                break
            if covered_start > cursor:
                result.append((cursor, covered_start))
            cursor = max(cursor, covered_end)
        if cursor < end_ms:
            result.append((cursor, end_ms))
        return result
