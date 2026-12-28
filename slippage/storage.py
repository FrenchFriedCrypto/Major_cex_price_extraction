"""Dedicated, versioned SQLite metrics store; no raw book persistence."""

from __future__ import annotations

import asyncio
import logging
import sqlite3
import time
from decimal import Decimal
from pathlib import Path

from .calculation import DECIMAL_FIELDS, FIELDS, OPTIMAX_FIELDS, SCHEMA_VERSION
from .precision import round_measurement
from .schema import (
    APPLICATION_ID,
    DETAIL_FIELDS,
    SAMPLE_FIELDS,
    STATUSES,
    create_schema,
    database_version,
    pack_decimal,
)

__all__ = ["APPLICATION_ID", "MetricsStore"]

LOG = logging.getLogger(__name__)
FULL_KEYS = frozenset(FIELDS)
OPTIMAX_KEYS = frozenset(OPTIMAX_FIELDS)


def _values(row: dict, fields: list[str], *, legacy: bool = False) -> tuple:
    def encode(value):
        if not isinstance(value, Decimal):
            return value
        return format(value, "f") if legacy else pack_decimal(value)

    return tuple(encode(row[k]) for k in fields)


def _insert_sql(table: str, fields: list[str]) -> str:
    return f"INSERT INTO {table} ({','.join(fields)}) VALUES ({','.join('?' for _ in fields)})"


INSERT_SAMPLE = _insert_sql("sample_details", ["sample", *SAMPLE_FIELDS])
INSERT_DETAIL = _insert_sql("point_details", ["point", *DETAIL_FIELDS])
INSERT_LEGACY = (
    _insert_sql("measurements", FIELDS) + " ON CONFLICT(measurement_id) DO NOTHING"
)


class MetricsStore:
    """One bounded pending batch. Failure retains its identity and stops collection."""

    def __init__(
        self,
        path: Path,
        *,
        optimax: bool = False,
        max_pending: int = 4096,
        retries: int = 5,
        busy_timeout_ms: int = 250,
    ):
        self.path = Path(path).resolve()
        self.optimax = optimax
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.max_pending, self.retries = max_pending, retries
        self.busy_retries = 0
        self.pending: list[dict] = []
        # Flushes use a worker thread so a durable commit cannot stall the
        # socket readers. Only one transaction may own the connection at once.
        self._write_lock = asyncio.Lock()
        self.connection = sqlite3.connect(
            self.path, timeout=busy_timeout_ms / 1000, check_same_thread=False
        )
        try:
            c = self.connection
            self.version = database_version(c)
            if self.version == 1 and optimax:
                raise ValueError(
                    "OPTIMAX requires a new --db path for this version 1 database"
                )
            # Validate ownership before changing journal mode or any other database state.
            if c.execute("PRAGMA journal_mode=WAL").fetchone()[0].lower() != "wal":
                raise ValueError("SQLite WAL mode is required")
            c.execute("PRAGMA synchronous=FULL")
            c.execute("PRAGMA foreign_keys=ON")
            if self.version == 0:
                with c:
                    c.execute("BEGIN IMMEDIATE")
                    if database_version(c) == 0:
                        create_schema(c)
                    self.version = database_version(c)
                    if self.version != SCHEMA_VERSION:
                        raise ValueError(
                            "Database schema changed during initialization"
                        )
        except BaseException:
            self.connection.close()
            raise

    def add(self, rows: list[dict]) -> None:
        if len(self.pending) + len(rows) > self.max_pending:
            raise RuntimeError(
                "Pending measurement limit reached; collection must stop"
            )
        batch = []
        for row in rows:
            if row.keys() != FULL_KEYS and not (
                self.optimax and row.keys() == OPTIMAX_KEYS
            ):
                raise ValueError("Measurement fields must match the scalar schema")
            if any(isinstance(v, (dict, list, tuple, bytes)) for v in row.values()):
                raise ValueError("Only scalar measurements may be persisted")
            if self.optimax:
                # Project before buffering, even for callers supplying a full row.
                row = {k: row[k] for k in OPTIMAX_FIELDS}
            for key in ("slippage_bps",) if self.optimax else DECIMAL_FIELDS:
                if row[key] is not None and (
                    not isinstance(row[key], Decimal) or not row[key].is_finite()
                ):
                    raise ValueError("Metric values must be finite Decimal or NULL")
            if row["status"] not in STATUSES or (
                (row["status"] == "ok") != (row["slippage_bps"] is not None)
            ):
                raise ValueError(
                    "slippage_bps must be present exactly for complete fills"
                )
            # Enforce the same scales for callers supplying precomputed rows.
            batch.append(round_measurement(row if self.optimax else dict(row)))
        self.pending.extend(batch)

    def _write(self, rows: list[dict]) -> None:
        with self.connection as c:
            if self.version == 1:
                c.executemany(
                    INSERT_LEGACY,
                    (
                        _values(dict(row, schema_version=1), FIELDS, legacy=True)
                        for row in rows
                    ),
                )
                return
            # Resolve each key once per batch. Never reuse IDs after a rollback.
            cycles, sizes, samples = {}, {}, {}
            for row in rows:
                cycle = row["cycle_id"]
                if cycle not in cycles:
                    c.execute(
                        "INSERT INTO cycles(cycle_id) VALUES (?) ON CONFLICT DO NOTHING",
                        (cycle,),
                    )
                    cycles[cycle] = c.execute(
                        "SELECT id FROM cycles WHERE cycle_id=?", (cycle,)
                    ).fetchone()[0]
                key = (cycles[cycle], row["symbol"])
                if key not in samples:
                    samples[key] = self._sample(key, row), row
                sample, first = samples[key]
                if first["sample_time_ms"] != row["sample_time_ms"] or (
                    not self.optimax and any(first[f] != row[f] for f in SAMPLE_FIELDS)
                ):
                    raise ValueError(
                        "Inconsistent observations for one symbol and cycle"
                    )
                size = (row["side"], row["sizing_mode"], row["size_key"])
                if size not in sizes:
                    c.execute(
                        "INSERT INTO sizes(side,sizing_mode,size_key) VALUES (?,?,?) "
                        "ON CONFLICT DO NOTHING",
                        size,
                    )
                    sizes[size] = c.execute(
                        "SELECT id FROM sizes WHERE side=? AND sizing_mode=? AND size_key=?",
                        size,
                    ).fetchone()[0]
                self._point(sample, sizes[size], row)

    def _sample(self, key: tuple, row: dict) -> int:
        c = self.connection
        cursor = c.execute(
            "INSERT INTO samples(cycle,symbol,sample_time_ms) VALUES (?,?,?) "
            "ON CONFLICT(cycle,symbol) DO NOTHING",
            (*key, row["sample_time_ms"]),
        )
        if not cursor.rowcount:
            sample, stamp, detailed = c.execute(
                "SELECT s.id, s.sample_time_ms, d.sample IS NOT NULL FROM samples s "
                "LEFT JOIN sample_details d ON d.sample=s.id WHERE cycle=? AND symbol=?",
                key,
            ).fetchone()
            if stamp != row["sample_time_ms"] or detailed == self.optimax:
                raise sqlite3.IntegrityError("Conflicting sample time or storage mode")
            if detailed:
                stored = c.execute(
                    f"SELECT {','.join(SAMPLE_FIELDS)} FROM sample_details WHERE sample=?",
                    (sample,),
                ).fetchone()
                if stored != _values(row, SAMPLE_FIELDS):
                    raise sqlite3.IntegrityError("Conflicting sample details")
            return sample
        sample = cursor.lastrowid
        if not self.optimax:
            c.execute(INSERT_SAMPLE, (sample, *_values(row, SAMPLE_FIELDS)))
        return sample

    def _point(self, sample: int, size: int, row: dict) -> None:
        c = self.connection
        bps = row["slippage_bps"]
        values = (
            STATUSES.index(row["status"]),
            None if bps is None else pack_decimal(bps),
        )
        cursor = c.execute(
            "INSERT INTO points(sample,size,outcome,slippage_bps) VALUES (?,?,?,?) "
            "ON CONFLICT(sample,size) DO NOTHING",
            (sample, size, *values),
        )
        if not cursor.rowcount:
            existing = c.execute(
                "SELECT outcome, slippage_bps, measurement_id FROM points p "
                "LEFT JOIN point_details d ON d.point=p.id WHERE sample=? AND size=?",
                (sample, size),
            ).fetchone()
            if existing != (*values, row.get("measurement_id")):
                raise sqlite3.IntegrityError(
                    "Conflicting measurement for cycle, symbol and size"
                )
        elif not self.optimax:
            c.execute(INSERT_DETAIL, (cursor.lastrowid, *_values(row, DETAIL_FIELDS)))

    async def flush(self) -> None:
        async with self._write_lock:
            if not self.pending:
                return
            # Cancelling an asyncio waiter cannot interrupt a SQLite commit.
            # Finish the batch before shutdown can flush again or close SQLite.
            task = asyncio.create_task(self._commit(self.pending.copy()))
            try:
                await asyncio.shield(task)
            except asyncio.CancelledError:
                await task
                raise

    async def _commit(self, rows: list[dict]) -> None:
        started = time.monotonic()
        for attempt in range(self.retries + 1):
            try:
                await asyncio.to_thread(self._write, rows)
                del self.pending[:len(rows)]
                elapsed = time.monotonic() - started
                if elapsed >= 1:
                    LOG.warning("Slow SQLite flush: %d measurements in %.2fs", len(rows), elapsed)
                return
            except sqlite3.OperationalError as exc:
                retryable = (getattr(exc, "sqlite_errorcode", 0) & 0xFF) in {
                    sqlite3.SQLITE_BUSY,
                    sqlite3.SQLITE_LOCKED,
                }
                if not retryable or attempt == self.retries:
                    raise RuntimeError(
                        f"Database write failed; {len(self.pending)} uncommitted measurements "
                        f"retained in memory (first cycle {self.pending[0]['cycle_id']})"
                    ) from exc
                self.busy_retries += 1
                LOG.warning(
                    "Database busy; retry %d/%d, pending=%d",
                    attempt + 1,
                    self.retries,
                    len(self.pending),
                )
                await asyncio.sleep(min(2, 0.1 * 2**attempt))

    async def close(self) -> None:
        try:
            await self.flush()
        finally:
            self.connection.close()
