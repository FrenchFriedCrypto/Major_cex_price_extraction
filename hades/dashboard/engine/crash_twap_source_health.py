"""Read-only completed-day health for every frozen Crash TWAP dependency."""
from __future__ import annotations

from datetime import date, datetime, time, timedelta
from pathlib import Path

from lib_candle import open_database_for_read


class CrashTwapSourceHealth:
    """Check the required day per symbol; replay coverage remains in snapshots."""

    DISPLAY_LIMIT = 100

    def __init__(self, shortlists, data_dir: str | Path):
        self.shortlists = shortlists
        self.data_dir = Path(data_dir).resolve()

    def source_health(self, expected: date) -> dict:
        base = {
            "timeframe": "1d", "source_root": str(self.data_dir),
            "expected_candle_date": expected, "required_symbol_count": 0,
            "benchmark_count": 0, "altcoin_count": 0,
            "complete_symbol_count": 0, "partial_symbol_count": 0,
            "stale_symbol_count": 0, "absent_symbol_count": 0,
            "symbol_coverage": [], "omitted_symbol_count": 0,
        }
        try:
            active = self.shortlists.active()
        except (OSError, ValueError) as exc:
            return {**base, "state": "unavailable", "warning_label": "Crash TWAP publication unavailable",
                    "warning_detail": f"Active publication could not be validated: {exc}"[:2000]}
        if active is None:
            return {**base, "state": "unavailable", "warning_label": "No active Crash TWAP publication",
                    "warning_detail": "Publish a shortlist to inspect its frozen daily dependencies."}
        benchmarks = {parameter.benchmark_symbol for parameter in active.parameters}
        altcoins = {symbol for parameter in active.parameters for symbol in parameter.altcoins}
        symbols = sorted(benchmarks | altcoins)
        base.update(required_symbol_count=len(symbols), benchmark_count=len(benchmarks),
                    altcoin_count=len(altcoins))
        start = datetime.combine(expected, time.min)
        end = start + timedelta(days=1)
        try:
            connection = open_database_for_read("1d", data_dir=self.data_dir)
            try:
                connection.begin()
                try:
                    rows = connection.execute(
                        "SELECT symbol, max(open_time), "
                        "sum(CASE WHEN open_time >= ? AND open_time < ? THEN 1 ELSE 0 END), "
                        "sum(CASE WHEN open_time = ? AND "
                        "isfinite(open) AND isfinite(high) AND isfinite(low) AND "
                        "isfinite(close) AND isfinite(volume) AND "
                        "open > 0 AND high > 0 AND low > 0 AND close > 0 AND volume >= 0 AND "
                        "low <= least(open, close) AND high >= greatest(open, close) "
                        "THEN 1 ELSE 0 END) "
                        "FROM candles WHERE symbol IN (SELECT unnest(?::VARCHAR[])) "
                        "AND open_time < ? GROUP BY symbol",
                        [start, end, start, symbols, end],
                    ).fetchall()
                finally:
                    connection.rollback()
            finally:
                connection.close()
        except Exception as exc:
            return {**base, "state": "unavailable", "warning_label": "Crash TWAP 1d source unavailable",
                    "warning_detail": f"Completed daily candles could not be checked: {exc}"[:2000]}
        by_symbol = {row[0]: row for row in rows}
        counts = {"current": 0, "partial": 0, "stale": 0, "absent": 0}
        problems = []
        for symbol in symbols:
            row = by_symbol.get(symbol)
            observed = int(row[2]) if row else 0
            valid = int(row[3]) if row else 0
            if observed == 1 and valid == 1:
                state = "current"
            elif observed:
                state = "partial"
            elif row:
                state = "stale"
            else:
                state = "absent"
            counts[state] += 1
            if state != "current":
                problems.append({"symbol": symbol, "role": "benchmark" if symbol in benchmarks else "altcoin",
                                 "state": state, "observed_bars": observed,
                                 "last_open_time": row[1].isoformat() if row and row[1] else None})
        base.update(complete_symbol_count=counts["current"], partial_symbol_count=counts["partial"],
                    stale_symbol_count=counts["stale"], absent_symbol_count=counts["absent"],
                    symbol_coverage=problems[:self.DISPLAY_LIMIT],
                    omitted_symbol_count=max(0, len(problems) - self.DISPLAY_LIMIT))
        if counts["current"] == len(symbols):
            return {**base, "state": "current", "latest_candle_date": expected}
        state = ("partial" if counts["partial"] or counts["current"] else
                 "stale" if counts["stale"] else "unavailable")
        return {**base, "state": state,
                "warning_label": "Crash TWAP 1d dependencies incomplete",
                "warning_detail": (f"For {expected}, {counts['current']} of {len(symbols)} frozen symbols "
                                   f"have one valid daily candle; {counts['partial']} partial, "
                                   f"{counts['stale']} stale, {counts['absent']} absent. "
                                   "Snapshot coverage also checks replay history.")}
