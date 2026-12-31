"""Validate and read the Hades v1 research artifact interchange format."""
from contextlib import closing
from pathlib import Path
import json

import duckdb

from core.research_trade_output import METRIC_COLUMNS, TRADE_COLUMNS, validate_metrics
from core.transaction_csv import FILL_CORE_COLUMNS, TRADE_CORE_COLUMNS, prepare_fill_frame, validate_trade_records


META = {
    "contract_version": "INTEGER", "app_id": "VARCHAR", "sweep_id": "VARCHAR",
    "methodology_version": "VARCHAR", "source_kind": "VARCHAR", "timeframe": "VARCHAR",
    "generated_at_utc": "TIMESTAMP WITH TIME ZONE", "cutoff_utc": "TIMESTAMP WITH TIME ZONE",
    "universe_id": "VARCHAR", "resolved_settings": "JSON", "completion_status": "VARCHAR",
    "has_trades": "BOOLEAN", "parameter_count": "BIGINT", "trade_count": "BIGINT",
}
RESULT = {"parameter_id": "VARCHAR", "parameters": "JSON", "status": "VARCHAR", "reason": "VARCHAR"}
COVERAGE = {"symbol": "VARCHAR", "status": "VARCHAR", "reason": "VARCHAR"}


def _columns(db, table, required):
    actual = dict(db.execute(
        "SELECT column_name, data_type FROM information_schema.columns "
        "WHERE table_schema='main' AND table_name=?", [table]
    ).fetchall())
    for name, kind in required.items():
        if name not in actual or (kind and actual[name] != kind):
            raise ValueError(f"{table}.{name}: expected {kind or 'column'}, found {actual.get(name, 'missing')}")
    return actual


def _reject(db, table, query):
    invalid = db.execute(query + " LIMIT 1").fetchone()
    if invalid:
        raise ValueError(f"{table}: invalid or inconsistent record {invalid}")


def _unique(db, table, key):
    _reject(db, table + "." + key, f"SELECT {key} FROM {table} GROUP BY {key} "
            f"HAVING {key} IS NULL OR trim({key})='' OR count(*)>1")


def _validate_lifecycles(db, table, core, validator):
    cursor = db.execute(f"SELECT * FROM {table}")
    names = [field[0] for field in cursor.description]
    extensions = [name for name in names if name not in core]
    while batch := cursor.fetchmany(1024):
        try:
            validator([dict(zip(names, row)) for row in batch], extension_columns=extensions)
        except ValueError as exc:
            raise ValueError(f"{table}: {exc}") from exc


def validate_artifact(path: Path, companion: Path | None = None) -> dict:
    """Check an entire staged generation before publication. Never opens a writer."""
    with closing(duckdb.connect(str(path), read_only=True)) as db:
        _columns(db, "sweep_metadata", META)
        cursor = db.execute("SELECT " + ", ".join(META) + " FROM sweep_metadata LIMIT 2")
        metadata = cursor.fetchall()
        if len(metadata) != 1:
            raise ValueError("sweep_metadata: expected one generation")
        meta = dict(zip(META, metadata[0]))
        if meta["contract_version"] != 1:
            raise ValueError(f"sweep_metadata.contract_version: unsupported {meta['contract_version']!r}")
        for name, value in meta.items():
            if value is None or isinstance(value, str) and not value.strip():
                raise ValueError(f"sweep_metadata.{name}: missing value")
        if not isinstance(json.loads(meta["resolved_settings"]), dict):
            raise ValueError("sweep_metadata.resolved_settings: expected a JSON object")
        if meta["cutoff_utc"] > meta["generated_at_utc"]:
            raise ValueError("sweep_metadata.cutoff_utc exceeds generation time")
        _columns(db, "source_coverage", COVERAGE)
        _columns(db, "parameter_results", RESULT)
        for table, key, success in (("source_coverage", "symbol", "included"),
                                    ("parameter_results", "parameter_id", "evaluated")):
            _unique(db, table, key)
            _reject(db, table + ".status", f"SELECT {key},status FROM {table} WHERE status IS NULL OR "
                    f"status NOT IN ('{success}','failed','skipped') OR "
                    f"(status!='{success}' AND coalesce(trim(reason),'')='')")
        _reject(db, "parameter_results.parameters", "SELECT parameter_id FROM parameter_results "
                "WHERE parameters IS NULL OR json_type(parameters)!='OBJECT'")
        incomplete = db.execute("SELECT EXISTS(SELECT 1 FROM source_coverage WHERE status!='included') OR "
                                "EXISTS(SELECT 1 FROM parameter_results WHERE status!='evaluated')").fetchone()[0]
        expected_status = "complete_with_issues" if incomplete else "complete"
        if meta["completion_status"] != expected_status:
            raise ValueError(f"sweep_metadata.completion_status: expected {expected_status}")
        tables = {r[0] for r in db.execute("SELECT table_name FROM information_schema.tables WHERE table_schema='main'").fetchall()}
        if ("parameter_trades" in tables) != meta["has_trades"]:
            raise ValueError("sweep_metadata.has_trades disagrees with parameter_trades")
        counted = {"parameter_count": db.execute("SELECT count(*) FROM parameter_results").fetchone()[0],
                   "trade_count": 0}
        if meta["has_trades"]:
            required = {k: v.split(" NOT NULL")[0] for k, v in TRADE_COLUMNS.items()
                        if k in TRADE_CORE_COLUMNS or k in {"parameter_id", "mae_pct"}}
            _columns(db, "parameter_trades", required)
            _columns(db, "parameter_results", {k: v.split()[0] for k, v in METRIC_COLUMNS.items()})
            _unique(db, "parameter_trades", "trade_id")
            _reject(db, "parameter_trades.parameter_id",
                    "SELECT t.trade_id,t.parameter_id FROM parameter_trades t LEFT JOIN parameter_results p "
                    "USING(parameter_id) WHERE p.status IS DISTINCT FROM 'evaluated'")
            _reject(db, "parameter_trades.symbol",
                    "SELECT t.trade_id,t.symbol FROM parameter_trades t LEFT JOIN source_coverage s USING(symbol) "
                    "WHERE s.status IS DISTINCT FROM 'included'")
            _reject(db, "parameter_trades", "SELECT trade_id FROM parameter_trades WHERE record_type IS DISTINCT FROM 'research' "
                    "OR strategy_id IS DISTINCT FROM (SELECT app_id FROM sweep_metadata) OR schema_version IS DISTINCT FROM '1.0' "
                    "OR (mae_pct IS NOT NULL AND (NOT isfinite(mae_pct) OR mae_pct>0 OR (position_side='long' AND mae_pct < -100) OR status!='closed'))")
            _validate_lifecycles(db, "parameter_trades", TRADE_CORE_COLUMNS, validate_trade_records)
            validate_metrics(db, "parameter_results", ("parameter_id",))
            counted["trade_count"] = db.execute("SELECT count(*) FROM parameter_trades").fetchone()[0]
        if "fills" in tables:
            if not meta["has_trades"]:
                raise ValueError("fills: missing parameter_trades")
            _columns(db, "fills", dict.fromkeys(FILL_CORE_COLUMNS))
            _unique(db, "fills", "fill_id")
            _reject(db, "fills.trade_id", "SELECT f.fill_id FROM fills f LEFT JOIN parameter_trades t USING(trade_id) "
                    "WHERE t.trade_id IS NULL OR f.schema_version IS DISTINCT FROM '1.0'")
            _reject(db, "fills.fill_sequence", "SELECT trade_id,fill_role,fill_sequence FROM fills "
                    "GROUP BY ALL HAVING count(*)>1")
            _validate_lifecycles(db, "fills", FILL_CORE_COLUMNS, prepare_fill_frame)
        for field, count in counted.items():
            if meta[field] != count:
                raise ValueError(f"sweep_metadata.{field}: expected {count}, found {meta[field]}")
        receipt = {key: meta[key] for key in ("contract_version", "app_id", "sweep_id", "methodology_version", *counted)}
        if companion:
            data = json.loads(companion.read_text(encoding="utf-8"))
            for key, expected in receipt.items():
                if not isinstance(data, dict) or type(data.get(key)) is not type(expected) or data[key] != expected:
                    raise ValueError(f"companion.{key}: expected {expected!r}")
        return receipt


def read_result_page(path: Path, *, offset=0, limit=50):
    """Bounded results for an app adapter consuming a validated v1 publication."""
    if not 1 <= limit <= 100 or offset < 0:
        raise ValueError("expected limit 1–100 and nonnegative offset")
    with closing(duckdb.connect(str(path), read_only=True)) as db:
        cursor = db.execute("SELECT * FROM parameter_results ORDER BY parameter_id LIMIT ? OFFSET ?", [limit, offset])
        columns = [item[0] for item in cursor.description]
        return [dict(zip(columns, row)) for row in cursor.fetchall()]
