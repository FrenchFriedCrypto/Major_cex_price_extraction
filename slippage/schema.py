"""SQLite layout shared by the slippage writer and read-only dashboard."""

from __future__ import annotations

import sqlite3
from decimal import Decimal
from pathlib import Path

from .calculation import (
    DECIMAL_FIELDS,
    FIELDS,
    INTEGER_FIELDS,
    OPTIMAX_FIELDS,
    SCHEMA_VERSION,
)

APPLICATION_ID = 0x534C4950  # SLIP
DEFAULT_DB = Path(__file__).resolve().parents[1] / "data/slippage/measurements.sqlite3"
STATUSES = ("ok", "insufficient_depth", "invalid_size", "unavailable")

# One immutable book per symbol and cycle. These fields have the same value
# for every size and both sides, and are absent for OPTIMAX samples.
SAMPLE_FIELDS = [
    "cycle_started_ms",
    "calculation_time_ms",
    "exchange_event_ms",
    "receipt_time_ms",
    "book_age_ms",
    "book_update_id",
    "exchange",
    "market_type",
    "base_asset",
    "quote_asset",
    "source",
    "calculation_version",
    "reference_type",
    "conversion_method",
    "quote_to_usd_rate",
    "taker_fee_bps",
    "reference_price",
    "best_bid",
    "best_ask",
    "spread_bps",
]
DETAIL_FIELDS = [
    f
    for f in FIELDS
    if f not in OPTIMAX_FIELDS and f not in SAMPLE_FIELDS and f != "schema_version"
]


def pack_decimal(value: Decimal) -> bytes:
    """Two decimal digits per byte, A for the point, B for minus, F for padding."""
    digits = format(value, "f").replace(".", "A").replace("-", "B")
    return bytes.fromhex(digits + ("F" if len(digits) % 2 else ""))


def decimal_sql(name: str) -> str:
    # Stock SQLite can reconstruct the exact fixed-point string. hex(NULL)
    # returns an empty string, so explicitly preserve missing observations.
    return (
        f"CASE WHEN {name} IS NOT NULL THEN "
        f"replace(replace(rtrim(hex({name}), 'F'), 'A', '.'), 'B', '-') END"
    )


def columns(fields: list[str]) -> str:
    types = dict.fromkeys(INTEGER_FIELDS, "INTEGER") | dict.fromkeys(
        DECIMAL_FIELDS, "BLOB"
    )
    return ", ".join(f"{f} {types.get(f, 'TEXT')}" for f in fields)


TABLES = {
    "cycles": "id INTEGER PRIMARY KEY, cycle_id TEXT NOT NULL UNIQUE",
    "samples": """
        id INTEGER PRIMARY KEY, cycle INTEGER NOT NULL REFERENCES cycles,
        symbol TEXT NOT NULL, sample_time_ms INTEGER NOT NULL,
        UNIQUE(cycle, symbol)""",
    "sizes": """
        id INTEGER PRIMARY KEY, side TEXT NOT NULL, sizing_mode TEXT NOT NULL,
        size_key TEXT NOT NULL, UNIQUE(side, sizing_mode, size_key)""",
    "points": """
        id INTEGER PRIMARY KEY, sample INTEGER NOT NULL REFERENCES samples,
        size INTEGER NOT NULL REFERENCES sizes, outcome INTEGER NOT NULL,
        slippage_bps BLOB, CHECK(outcome BETWEEN 0 AND 3),
        CHECK((outcome = 0) = (slippage_bps IS NOT NULL)), UNIQUE(sample, size)""",
    "sample_details": "sample INTEGER PRIMARY KEY REFERENCES samples, "
    + columns(SAMPLE_FIELDS),
    "point_details": "point INTEGER PRIMARY KEY REFERENCES points, "
    + columns(DETAIL_FIELDS)
    + ", UNIQUE(measurement_id)",
}


def measurement_view() -> str:
    # Expose the original names to SQL users. The joins by INTEGER PRIMARY KEY
    # also let the dashboard seek to a page or read the tail in insertion order.
    expressions = {
        **{f: decimal_sql(f) for f in DECIMAL_FIELDS},
        "schema_version": str(SCHEMA_VERSION),
        "status": "CASE p.outcome "
        + " ".join(f"WHEN {i} THEN '{status}'" for i, status in enumerate(STATUSES))
        + " END",
    }
    fields = ", ".join(f"{expressions.get(f, f)} AS {f}" for f in FIELDS)
    return f"""CREATE VIEW measurements AS
        SELECT p.id AS rowid, {fields}
        FROM points p
        JOIN sizes z ON z.id = p.size
        JOIN samples s ON s.id = p.sample
        JOIN cycles c ON c.id = s.cycle
        LEFT JOIN sample_details b ON b.sample = s.id
        LEFT JOIN point_details d ON d.point = p.id"""


SCHEMA = {
    name: f"CREATE TABLE {name} ({definition})" for name, definition in TABLES.items()
}
SCHEMA["measurements"] = measurement_view()


def create_schema(connection: sqlite3.Connection) -> None:
    for statement in SCHEMA.values():
        connection.execute(statement)
    connection.execute("CREATE INDEX sample_history ON samples(symbol, sample_time_ms)")
    connection.execute(f"PRAGMA application_id={APPLICATION_ID}")
    connection.execute(f"PRAGMA user_version={SCHEMA_VERSION}")


def database_version(connection: sqlite3.Connection) -> int:
    """Return 0 only for empty files. Validate ownership before any writes."""
    app_id = connection.execute("PRAGMA application_id").fetchone()[0]
    version = connection.execute("PRAGMA user_version").fetchone()[0]
    objects = dict(
        connection.execute(
            "SELECT name, sql FROM sqlite_master WHERE type IN ('table', 'view')"
        )
    )
    if not objects and not app_id and not version:
        return 0
    if app_id == APPLICATION_ID:
        if version == 1 and set(objects) == {"measurements"}:
            if [
                r[1] for r in connection.execute("PRAGMA table_info(measurements)")
            ] == FIELDS:
                return 1
        elif (
            version == SCHEMA_VERSION
            and objects.keys() == SCHEMA.keys()
            and all(
                objects[name].split() == definition.split()
                for name, definition in SCHEMA.items()
            )
        ):
            return version
    raise ValueError("Refusing a non-slippage database or unsupported schema version")
