"""Read-only 5-minute candle coverage for the active Dip shortlist."""
from __future__ import annotations

from datetime import date, datetime, time, timedelta
from pathlib import Path

from lib_candle import open_database_for_read


class DipSourceHealth:
    """Bounded day-coverage queries; no indicator or event calculations."""

    BATCH_SIZE = 200
    DISPLAY_LIMIT = 100

    def __init__(self, shortlists, data_dir: str | Path, label='Dip'):
        self.shortlists = shortlists
        self.data_dir = Path(data_dir).resolve()
        self.label = label

    def source_health(self, expected: date) -> dict:
        base = {
            "timeframe": "5m", "expected_candle_date": expected,
            "source_root": str(self.data_dir), "required_market_count": 0,
            "complete_market_count": 0, "partial_market_count": 0,
            "stale_market_count": 0, "absent_market_count": 0,
        }
        try:
            manifest = self.shortlists.active()
        except (OSError, ValueError) as exc:
            return {**base, "state": "unavailable", "warning_label": f"{self.label} shortlist unavailable",
                    "warning_detail": f"Active {self.label} shortlist could not be validated: {exc}"[:2000]}
        if manifest is None:
            return {**base, "state": "unavailable", "warning_label": f"No active {self.label} shortlist",
                    "warning_detail": f"Publish a {self.label} shortlist to check its 5m candle coverage."}

        symbols = sorted({parameter.symbol for parameter in manifest.parameters})
        base["required_market_count"] = len(symbols)
        day_start = datetime.combine(expected, time.min)
        day_end = day_start + timedelta(days=1)
        try:
            connection = open_database_for_read("5m", data_dir=self.data_dir)
            try:
                coverage = self._coverage(connection, symbols, day_start, day_end)
            finally:
                connection.close()
        except Exception as exc:
            return {**base, "state": "unavailable",
                    "warning_label": f"{self.label} 5m candle source unavailable",
                    "warning_detail": f"The 5m candle database could not be validated: {exc}"[:2000]}

        counts = {"current": 0, "partial": 0, "stale": 0, "absent": 0}
        for row in coverage:
            counts[row["state"]] += 1
        base.update(complete_market_count=counts["current"],
                    partial_market_count=counts["partial"],
                    stale_market_count=counts["stale"],
                    absent_market_count=counts["absent"])
        problems = [row for row in coverage if row["state"] != "current"]
        base["symbol_coverage"] = problems[:self.DISPLAY_LIMIT]
        base["omitted_symbol_count"] = max(0, len(problems) - self.DISPLAY_LIMIT)
        if counts["current"] == len(symbols):
            return {**base, "state": "current", "latest_candle_date": expected}
        if counts["partial"] or (counts["current"] and (counts["stale"] or counts["absent"])):
            state = "partial"
        elif counts["stale"]:
            state = "stale"
        else:
            state = "unavailable"
        return {
            **base, "state": state,
            "warning_label": f"{self.label} 5m day coverage incomplete",
            "warning_detail": (
                f"For {expected.isoformat()}, {counts['current']} of {len(symbols)} active {self.label} markets "
                f"have all 288 aligned 5m bars; {counts['partial']} partial, "
                f"{counts['stale']} stale, {counts['absent']} absent."
            ),
        }

    def _coverage(self, connection, symbols: list[str], start: datetime,
                  end: datetime) -> list[dict[str, str | int | None]]:
        rows = []
        for offset in range(0, len(symbols), self.BATCH_SIZE):
            batch = symbols[offset:offset + self.BATCH_SIZE]
            placeholders = ",".join("?" for _ in batch)
            day_rows = connection.execute(
                "SELECT symbol, count(*), count(DISTINCT open_time), "
                "min(open_time), max(open_time), "
                "sum(CASE WHEN CAST(epoch(open_time) AS BIGINT) % 300 = 0 THEN 0 ELSE 1 END) "
                f"FROM candles WHERE symbol IN ({placeholders}) "
                "AND open_time >= ? AND open_time < ? GROUP BY symbol",
                [*batch, start, end],
            ).fetchall()
            current = {row[0]: row for row in day_rows}
            state_rows = connection.execute(
                f"SELECT symbol, last_open_time FROM symbol_state WHERE symbol IN ({placeholders})",
                batch,
            ).fetchall()
            last_open = dict(state_rows)
            for symbol in batch:
                day = current.get(symbol)
                count = int(day[1]) if day else 0
                complete = bool(day and count == 288 and int(day[2]) == 288
                                and day[3] == start and day[4] == end - timedelta(minutes=5)
                                and int(day[5]) == 0)
                if complete:
                    state = "current"
                elif count:
                    state = "partial"
                elif last_open.get(symbol) is not None:
                    state = "stale"
                else:
                    state = "absent"
                rows.append({"symbol": symbol, "state": state, "observed_bars": count,
                             "last_open_time": (last_open[symbol].isoformat()
                                                if last_open.get(symbol) else None)})
        return rows
