"""Read-only, bounded analytics for the collector's SQLite output.

Statistics are approximate display values; persisted Decimal text is never changed.
The row limit is applied BEFORE filters, so every view describes the same window.
"""

from __future__ import annotations

import math
import sqlite3
import threading
import time
from collections import Counter, OrderedDict, defaultdict, namedtuple
from contextlib import closing
from pathlib import Path
from urllib.parse import parse_qs

from .calculation import OPTIMAX_FIELDS
from .precision import COST_DP, DEPTH_IMPACT_BPS_DP, SLIPPAGE_BPS_DP, SPREAD_BPS_DP
from .schema import DEFAULT_DB, STATUSES, database_version

DEFAULT_BATCHES_DB = Path(__file__).resolve().parents[1] / "batches.db"
PAGE_SIZE = 50
COLUMNS = [
    "rowid",
    "sample_time_ms",
    "symbol",
    "side",
    "sizing_mode",
    "size_key",
    "status",
    "reason",
    "source",
    "conversion_method",
    "slippage_bps",
    "slippage_cost_usd",
    "reference_notional_usd",
    "spread_bps",
    "depth_impact_bps",
    "fill_ratio",
    "book_age_ms",
]
Observation = namedtuple("Observation", COLUMNS)


class DashboardError(Exception):
    """A readable data-source error that the browser can recover from."""


def number(value):
    if value is None:
        return None
    try:
        result = float(value)
    except (ValueError, TypeError, OverflowError):
        return None
    return result if math.isfinite(result) else None


def mean(values):
    values = [v for v in values if v is not None]
    return math.fsum(values) / len(values) if values else None


def percentile(ordered, fraction):
    """Linear interpolation between adjacent ranks, including singletons."""
    if not ordered:
        return None
    rank = (len(ordered) - 1) * fraction
    lo, hi = math.floor(rank), math.ceil(rank)
    return ordered[lo] + (ordered[hi] - ordered[lo]) * (rank - lo)


def summarize(rows):
    statuses = Counter(r.status for r in rows)
    complete = [r for r in rows if r.status == "ok"]
    values = sorted(r.slippage_bps for r in complete if r.slippage_bps is not None)
    weighted = [
        r
        for r in complete
        if r.slippage_bps is not None
        and r.reference_notional_usd is not None
        and r.reference_notional_usd > 0
    ]
    notional = math.fsum(r.reference_notional_usd for r in weighted)
    return {
        "observations": len(rows),
        "markets": len({r.symbol for r in rows}),
        "statuses": {s: statuses[s] for s in STATUSES},
        "complete_pct": 100 * statuses["ok"] / len(rows) if rows else None,
        "metric_count": len(values),
        "mean_bps": mean(values),
        "median_bps": percentile(values, 0.5),
        "p95_bps": percentile(values, 0.95),
        "worst_bps": values[-1] if values else None,
        "weighted_bps": (
            # A nonzero BPS value can have a cost below half a cent.
            math.fsum(r.slippage_bps * r.reference_notional_usd for r in weighted)
            / notional
        )
        if notional
        else None,
        "buy_bps": mean(r.slippage_bps for r in complete if r.side == "buy"),
        "sell_bps": mean(r.slippage_bps for r in complete if r.side == "sell"),
        "mean_cost_usd": mean(r.slippage_cost_usd for r in complete),
        "mean_spread_bps": mean(r.spread_bps for r in complete),
        "mean_depth_bps": mean(r.depth_impact_bps for r in complete),
        "latest_ms": max((r.sample_time_ms for r in rows), default=None),
    }


def parse_filters(query):
    raw = parse_qs(query, keep_blank_values=True, max_num_fields=12)
    allowed = {
        "universe", "market", "exact", "side", "size", "status", "minutes", "page"
    }
    if set(raw) - allowed or any(len(v) != 1 for v in raw.values()):
        raise ValueError("Unknown or repeated filter.")
    filters = {k: v[0] for k, v in raw.items()}
    market = filters.get("market", "").strip().upper()
    if len(market) > 40 or (market and (not market.isascii() or not market.isalnum())):
        raise ValueError("Market must contain only letters and digits (up to 40).")
    filters["market"] = market
    for key, values in (
        ("exact", ("", "1")),
        ("side", ("", "buy", "sell")),
        ("status", ("", *STATUSES)),
        ("minutes", ("", "15", "60", "360", "1440")),
    ):
        if filters.get(key, "") not in values:
            raise ValueError(f"Invalid {key} filter.")
    if len(filters.get("size", "")) > 100:
        raise ValueError("Invalid size filter.")
    if len(filters.get("universe", "")) > 26:
        raise ValueError("Invalid symbol universe.")
    try:
        page = int(filters.get("page", "1"))
        if not 1 <= page <= 20000:
            raise ValueError
    except ValueError:
        raise ValueError("Page must be an integer between 1 and 20000.") from None
    filters["page"] = page
    return filters


class DashboardData:
    def __init__(
        self,
        path=DEFAULT_DB,
        *,
        batches_db=DEFAULT_BATCHES_DB,
        max_rows=100_000,
        refresh_seconds=15,
    ):
        if not 1 <= max_rows <= 1_000_000:
            raise ValueError("max_rows must be between 1 and 1000000")
        self.path = Path(path).resolve()
        self.batches_path = Path(batches_db).resolve()
        self.max_rows = max_rows
        self.refresh_seconds = refresh_seconds
        self.lock = threading.Lock()
        self.loaded_at = -math.inf
        self.rows = []
        self.responses = OrderedDict()

    def connect(self):
        try:
            connection = sqlite3.connect(
                self.path.as_uri() + "?mode=ro", uri=True, timeout=2
            )
        except sqlite3.Error as exc:
            raise DashboardError(
                f"Cannot open {self.path.name}. Start collect_slippage.py or check --db."
            ) from exc
        try:
            connection.execute("PRAGMA query_only=ON")
            try:
                if not database_version(connection):
                    raise ValueError("Empty database")
            except ValueError as exc:
                raise DashboardError(
                    "This file is not a supported slippage measurements database."
                ) from exc
            deadline = time.monotonic() + 10
            connection.set_progress_handler(
                lambda: int(time.monotonic() > deadline), 10000
            )
            return connection
        except BaseException:
            connection.close()
            raise

    def load_batches(self):
        try:
            with closing(
                sqlite3.connect(
                    self.batches_path.as_uri() + "?mode=ro", uri=True, timeout=2
                )
            ) as connection:
                connection.execute("BEGIN")
                windows = [
                    {
                        "key": f"batch:{batch_id}",
                        "id": batch_id,
                        "start_date": start,
                        "end_date": end,
                    }
                    for batch_id, start, end in connection.execute(
                        "SELECT batch_id, real_start_date, real_end_date FROM date_batches "
                        "ORDER BY real_start_date DESC, batch_id DESC"
                    )
                ]
                members = connection.execute(
                    "SELECT DISTINCT batch_id, UPPER(TRIM(symbol)) FROM batch_top_symbols "
                    "WHERE TRIM(symbol) <> ''"
                ).fetchall()
        except sqlite3.Error:
            return None, []

        symbols = {window["key"]: set() for window in windows}
        symbols["batches"] = {symbol for _, symbol in members}
        for batch_id, symbol in members:
            key = f"batch:{batch_id}"
            if key in symbols:
                symbols[key].add(symbol)
        return symbols, windows

    def refresh(self):
        if time.monotonic() - self.loaded_at < self.refresh_seconds:
            return
        # rowid order avoids a full scan or new index on the collector's large DB.
        with closing(self.connect()) as connection:
            raw = connection.execute(
                f"SELECT {','.join(COLUMNS)} FROM measurements ORDER BY rowid DESC LIMIT ?",
                (self.max_rows + 1,),
            ).fetchall()
        self.truncated = len(raw) > self.max_rows
        interned = {}
        rows = []
        for row in raw[: self.max_rows]:
            rows.append(
                Observation(
                    *row[:2],
                    *(interned.setdefault(v, v) for v in row[2:10]),
                    *(number(v) for v in row[10:]),
                )
            )
        self.rows = rows
        self.batch_symbols, self.batch_windows = self.load_batches()
        self.loaded_at = time.monotonic()
        self.loaded_ms = int(time.time() * 1000)
        self.responses.clear()

    def payload(self, filters):
        with self.lock:
            try:
                self.refresh()
                key = tuple(sorted(filters.items()))
                # Time filters are anchored to the snapshot's wall clock, not its
                # newest record, so an idle collector cannot look artificially live.
                if key not in self.responses:
                    self.responses[key] = self.build_payload(filters)
                    if len(self.responses) > 8:
                        self.responses.popitem(last=False)
                return self.responses[key]
            except sqlite3.Error as exc:
                raise DashboardError(
                    "The measurements database is busy or unreadable. Retry shortly."
                ) from exc

    def build_payload(self, filters):
        universe = filters.get("universe", "")
        symbols = None
        if universe:
            if self.batch_symbols is None:
                raise DashboardError(
                    f"Cannot read batch windows or symbols from {self.batches_path.name}. "
                    "Check --batches-db or select All observations."
                )
            if universe not in self.batch_symbols:
                raise ValueError("Unknown symbol universe. Choose an available batch window.")
            symbols = self.batch_symbols[universe]
        sizes = sorted(
            {(r.sizing_mode, r.size_key) for r in self.rows},
            key=lambda v: (v[0], number(v[1]) or 0, v[1]),
        )
        size = filters.get("size", "")
        size_keys = {f"{mode}:{value}" for mode, value in sizes}
        if size and size not in size_keys:
            raise ValueError("That order size is not present in the loaded window.")
        minutes = int(filters.get("minutes") or 0)
        cutoff = self.loaded_ms - minutes * 60_000 if minutes else None
        rows = [
            r
            for r in self.rows
            if (symbols is None or r.symbol in symbols)
            and (
                not filters["market"]
                or (
                    r.symbol == filters["market"]
                    if filters.get("exact") == "1"
                    else filters["market"] in r.symbol
                )
            )
            and (not filters.get("side") or r.side == filters["side"])
            and (not size or f"{r.sizing_mode}:{r.size_key}" == size)
            and (not filters.get("status") or r.status == filters["status"])
            and (cutoff is None or r.sample_time_ms >= cutoff)
        ]
        # Keep history order correct even if the local clock moved backwards.
        rows.sort(key=lambda r: (r.sample_time_ms, r.rowid), reverse=True)
        by_market, by_size = defaultdict(list), defaultdict(list)
        for row in rows:
            by_market[row.symbol].append(row)
            by_size[(row.sizing_mode, row.size_key)].append(row)
        markets = [
            dict(symbol=symbol, **summarize(group))
            for symbol, group in sorted(by_market.items())
        ]
        size_stats = [
            dict(mode=mode, size=value, **summarize(by_size[(mode, value)]))
            for mode, value in sizes
            if (mode, value) in by_size
        ]
        start = min((r.sample_time_ms for r in rows), default=None)
        end = max((r.sample_time_ms for r in rows), default=None)
        # At most ~60 buckets; missing sides stay null, never zero-filled.
        bucket_ms = max(
            60_000, math.ceil(((end or 0) - (start or 0) + 1) / 60_000 / 60) * 60_000
        )
        buckets = defaultdict(lambda: {"buy": [], "sell": []})
        for row in rows:
            bucket = buckets[row.sample_time_ms // bucket_ms * bucket_ms]
            if row.status == "ok" and row.slippage_bps is not None:
                bucket[row.side].append(row.slippage_bps)
        trend = [
            {"time_ms": stamp, **{side: mean(group[side]) for side in ("buy", "sell")}}
            for stamp, group in sorted(buckets.items())
        ]
        pages = max(1, math.ceil(len(rows) / PAGE_SIZE))
        page = min(filters["page"], pages)
        ids = [r.rowid for r in rows[(page - 1) * PAGE_SIZE : page * PAGE_SIZE]]
        observations = []
        if ids:
            with closing(self.connect()) as connection:
                connection.row_factory = sqlite3.Row
                fetched = connection.execute(
                    f"SELECT rowid,* FROM measurements WHERE rowid IN ({','.join('?' for _ in ids)})",
                    ids,
                ).fetchall()
                lookup = {
                    r["rowid"]: (
                        dict(r)
                        if r["measurement_id"] is not None
                        else {k: r[k] for k in ("rowid", *OPTIMAX_FIELDS)}
                    )
                    for r in fetched
                }
                observations = [lookup[i] for i in ids if i in lookup]
        return {
            "precision": {
                "slippage_bps": SLIPPAGE_BPS_DP,
                "spread_bps": SPREAD_BPS_DP,
                "depth_impact_bps": DEPTH_IMPACT_BPS_DP,
                "cost": COST_DP,
            },
            "scope": {
                "database": self.path.name,
                "loaded_rows": len(self.rows),
                "optimax_rows": sum(r.source is None for r in rows),
                "max_rows": self.max_rows,
                "truncated": self.truncated,
                "start_ms": min((r.sample_time_ms for r in self.rows), default=None),
                "end_ms": max((r.sample_time_ms for r in self.rows), default=None),
                "refreshed_ms": self.loaded_ms,
                "refresh_seconds": self.refresh_seconds,
                "filtered_start_ms": start,
                "filtered_end_ms": end,
            },
            "options": {
                "sizes": [
                    {"mode": m, "value": v, "key": f"{m}:{v}"} for m, v in sizes
                ],
                "batches_available": self.batch_symbols is not None,
                "batch_windows": self.batch_windows,
            },
            "summary": summarize(rows),
            "markets": markets,
            "sizes": size_stats,
            "trend": trend,
            "bucket_ms": bucket_ms,
            "sources": dict(Counter(r.source for r in rows if r.source is not None)),
            "conversions": dict(
                Counter(
                    r.conversion_method or "unavailable"
                    for r in rows
                    if r.source is not None
                )
            ),
            "reasons": [
                {"reason": reason, "count": count}
                for reason, count in Counter(
                    r.reason for r in rows if r.reason
                ).most_common()
            ],
            "observations": observations,
            "page": page,
            "pages": pages,
        }
