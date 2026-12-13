"""Read-only coverage for reconstruction from the PC archive's pinned 5m files."""

from datetime import datetime, timezone

import duckdb
import pytest

from pc_futures_history import reconstructed_partition_sql


@pytest.mark.parametrize("interval, start_date, minutes", [
    ("15m", "2024-02-01", 15),
    ("1w", "2024-01-29", 7 * 1440),
    ("1M", "2024-02-01", 29 * 1440),
])
def test_pinned_range_rebuilds_original_identity_across_months(tmp_path, interval, start_date, minutes):
    start = datetime.fromisoformat(start_date).replace(tzinfo=timezone.utc)
    begin = int(start.timestamp()) * 1_000_000
    end = begin + minutes * 60_000_000
    n = minutes // 5
    part = {"exchange": "bitget", "interval": interval, "year": start.year, "month": start.month,
            "reconstruction_ranges": [["id", 1, "OLD", 0, 1_000_000, begin, end]]}
    manifest = {"partitions": []}
    with duckdb.connect() as db:
        db.execute("SET TimeZone='UTC'")
        db.execute("""CREATE TEMP TABLE bars AS
            SELECT 'id' AS "Instrument id", 1 AS "Lifecycle", make_timestamptz(? + i*300000000) AS "Open time",
                   10+i AS "Open", 13+i AS "High", 9+i AS "Low", 12+i AS "Close", 2 AS "Volume"
            FROM range(?) AS r(i)""", [begin, n])
        # Unrelated incarnations must never contribute to the aggregate.
        db.execute('INSERT INTO bars SELECT * REPLACE (2 AS "Lifecycle") FROM bars')
        for month, in db.execute('SELECT DISTINCT month("Open time") FROM bars').fetchall():
            path = tmp_path / f"{month}.parquet"
            db.sql('SELECT * FROM bars WHERE month("Open time") = ?', params=[month]).write_parquet(str(path))
            manifest["partitions"].append({"exchange": "bitget", "interval": "5m", "year": 2024,
                                           "month": month, "files": [{"path": path.name}]})
        sql = reconstructed_partition_sql(tmp_path, manifest, part)
        rows = db.execute(f'''SELECT * REPLACE (epoch_us("Open time") AS "Open time",
                              epoch_us("Close time") AS "Close time") FROM ({sql})''')
        assert rows.fetchall() == [
            ("OLD", begin, 10, 12 + n, 9, 11 + n, 2 * n, end - 1_000_000, "id", 1, 0)
        ]


@pytest.mark.parametrize("minutes", [(0, 10), (0, 0, 10), (0, 6, 10)])
def test_missing_duplicate_or_off_grid_open_fails_closed(tmp_path, minutes):
    part = {"exchange": "bitget", "interval": "15m", "year": 1970, "month": 1,
            "reconstruction_ranges": [["id", 1, "AAA", 0, 1000, 0, 900_000_000]]}
    manifest = {"partitions": [{"exchange": "bitget", "interval": "5m", "year": 1970, "month": 1,
                                "files": [{"path": "bars.parquet"}]}]}
    with duckdb.connect() as db:
        db.sql("""
            SELECT 'id' AS "Instrument id", 1 AS "Lifecycle", make_timestamptz(i*60000000) AS "Open time",
                   10 AS "Open", 13 AS "High", 9 AS "Low", 12 AS "Close", 2 AS "Volume"
            FROM unnest(?) AS r(i)""", params=[list(minutes)]).write_parquet(str(tmp_path / "bars.parquet"))
        with pytest.raises(duckdb.Error, match="Invalid pinned 5m coverage"):
            db.execute(reconstructed_partition_sql(tmp_path, manifest, part)).fetchall()
