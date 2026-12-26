"""Dedicated, versioned SQLite metrics store; no raw book persistence."""

from __future__ import annotations

import asyncio
import logging
from decimal import Decimal
from pathlib import Path
import sqlite3

from .calculation import DECIMAL_FIELDS, FIELDS, INTEGER_FIELDS, SCHEMA_VERSION

LOG = logging.getLogger(__name__)
APPLICATION_ID = 0x534C4950  # SLIP


class MetricsStore:
    """One bounded pending batch. Failure retains its identity and stops collection."""

    def __init__(
        self,
        path: Path,
        *,
        max_pending: int = 4096,
        retries: int = 5,
        busy_timeout_ms: int = 250,
    ):
        self.path = Path(path).resolve()
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.max_pending, self.retries = max_pending, retries
        self.pending: list[dict] = []
        self.connection = sqlite3.connect(self.path, timeout=busy_timeout_ms / 1000)
        try:
            c = self.connection
            app_id = c.execute("PRAGMA application_id").fetchone()[0]
            version = c.execute("PRAGMA user_version").fetchone()[0]
            tables = {
                r[0]
                for r in c.execute("SELECT name FROM sqlite_master WHERE type='table'")
            }
            if tables or app_id or version:
                if (
                    app_id != APPLICATION_ID
                    or version != SCHEMA_VERSION
                    or tables != {"measurements"}
                ):
                    raise ValueError(
                        "Refusing a non-slippage database or unsupported schema version"
                    )
                actual = [r[1] for r in c.execute("PRAGMA table_info(measurements)")]
                if actual != FIELDS:
                    raise ValueError(
                        "Slippage database columns do not match schema version"
                    )
            # Validate ownership before changing journal mode or any other database state.
            if c.execute("PRAGMA journal_mode=WAL").fetchone()[0].lower() != "wal":
                raise ValueError("SQLite WAL mode is required")
            c.execute("PRAGMA synchronous=FULL")
            columns = []
            for name in FIELDS:
                kind = "INTEGER" if name in INTEGER_FIELDS else "TEXT"
                constraint = " PRIMARY KEY NOT NULL" if name == "measurement_id" else ""
                columns.append(f"{name} {kind}{constraint}")
            with c:
                c.execute("BEGIN IMMEDIATE")
                c.execute(
                    "CREATE TABLE IF NOT EXISTS measurements ("
                    + ",".join(columns)
                    + ")"
                )
                c.execute(
                    "CREATE UNIQUE INDEX IF NOT EXISTS measurement_cycle_size ON measurements "
                    "(cycle_id,symbol,side,sizing_mode,size_key)"
                )
                c.execute(
                    "CREATE INDEX IF NOT EXISTS measurement_history ON measurements "
                    "(symbol,side,sizing_mode,size_key,sample_time_ms)"
                )
                c.execute(
                    "CREATE INDEX IF NOT EXISTS measurement_symbol_time ON measurements "
                    "(symbol,sample_time_ms)"
                )
                c.execute(f"PRAGMA application_id={APPLICATION_ID}")
                c.execute(f"PRAGMA user_version={SCHEMA_VERSION}")
        except BaseException:
            self.connection.close()
            raise

    def add(self, rows: list[dict]) -> None:
        if len(self.pending) + len(rows) > self.max_pending:
            raise RuntimeError(
                "Pending measurement limit reached; collection must stop"
            )
        for row in rows:
            if set(row) != set(FIELDS):
                raise ValueError("Measurement fields must match the scalar schema")
            if any(isinstance(v, (dict, list, tuple, bytes)) for v in row.values()):
                raise ValueError("Only scalar measurements may be persisted")
            for key in DECIMAL_FIELDS:
                if row[key] is not None and (
                    not isinstance(row[key], Decimal) or not row[key].is_finite()
                ):
                    raise ValueError("Metric values must be finite Decimal or NULL")
        self.pending.extend(dict(row) for row in rows)

    def _write(self, rows: list[dict]) -> None:
        sql = (
            "INSERT INTO measurements ("
            + ",".join(FIELDS)
            + ") VALUES ("
            + ",".join("?" for _ in FIELDS)
            + ") ON CONFLICT(measurement_id) DO NOTHING"
        )
        with self.connection:
            self.connection.executemany(
                sql,
                [
                    tuple(
                        format(row[k], "f") if isinstance(row[k], Decimal) else row[k]
                        for k in FIELDS
                    )
                    for row in rows
                ],
            )

    async def flush(self) -> None:
        if not self.pending:
            return
        for attempt in range(self.retries + 1):
            try:
                self._write(self.pending)
                self.pending.clear()
                return
            except sqlite3.OperationalError as exc:
                retryable = (getattr(exc, "sqlite_errorcode", 0) & 0xFF) in {
                    sqlite3.SQLITE_BUSY,
                    sqlite3.SQLITE_LOCKED,
                }
                if not retryable or attempt == self.retries:
                    raise RuntimeError(
                        f"Database write failed; {len(self.pending)} uncommitted measurements "
                        f"retained in memory (first ID {self.pending[0]['measurement_id']})"
                    ) from exc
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
