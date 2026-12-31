"""Build a tiny, deterministic research generation using only synthetic candles.

From Hades: python -m dashboard.tests.example_research_output NEW_DIRECTORY
"""
import argparse
from contextlib import closing
from datetime import date
import json
from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb
import pandas as pd

from core.research_artifact import COVERAGE, META, RESULT, validate_artifact
from core.mae_metrics import CandleLows
from core.research_trade_output import EMPTY_METRICS, METRIC_COLUMNS, TRADE_COLUMNS, close_trade, populate_metrics


def create_table(db, name, definitions):
    db.execute(f"CREATE TABLE {name} (" + ", ".join(f"{k} {v}" for k, v in definitions.items()) + ")")


def insert(db, table, values):
    db.execute(f"INSERT INTO {table} VALUES (" + ",".join("?" for _ in values) + ")", values)


def publish(directory):
    directory = Path(directory).resolve()
    if directory.exists():
        raise FileExistsError(directory)
    # Publish the database and its receipt together only after both validate.
    with TemporaryDirectory(dir=directory.parent) as staging:
        bundle = Path(staging) / "generation"
        bundle.mkdir()
        artifact = bundle / "sweep.duckdb"
        with closing(duckdb.connect(str(artifact))) as db:
            create_table(db, "sweep_metadata", META)
            create_table(db, "source_coverage", COVERAGE)
            create_table(db, "parameter_results", {**RESULT, **METRIC_COLUMNS})
            create_table(db, "parameter_trades", TRADE_COLUMNS)
            insert(db, "sweep_metadata", [1, "example", "fixture-1", "close-horizon-v1", "synthetic",
                   "1d", "2026-01-04T00:00:00Z", "2026-01-03T23:59:59Z", "fixture",
                   '{"horizons":[1,2]}', "complete", True, 2, 2])
            insert(db, "source_coverage", ["TESTUSDT", "included", None])
            for horizon in (1, 2):
                insert(db, "parameter_results", [f"h{horizon}", json.dumps({"horizon": horizon}), "evaluated",
                                                 None, *EMPTY_METRICS.values()])
            lows = CandleLows(pd.DataFrame({"low": [95.]}, index=["2026-01-02"]))
            for entry, exit_price in [(date(2026, 1, 1), 110.), (date(2026, 1, 3), None)]:
                row = close_trade(strategy_id="example", parameter_id="h1", event_id=f"event-{entry}",
                                  symbol="TESTUSDT", entry_date=entry, entry_price=100., horizon=1,
                                  exit_price=exit_price, outcome_status="closed" if exit_price else "pending",
                                  candle_lows=lows)
                insert(db, "parameter_trades", [row.get(key) for key in TRADE_COLUMNS])
            populate_metrics(db, "parameter_results", ("parameter_id",))
        companion = bundle / "summary.json"
        receipt = validate_artifact(artifact)
        companion.write_text(json.dumps(receipt, indent=2) + "\n", encoding="utf-8")
        validate_artifact(artifact, companion)
        bundle.rename(directory)
    return directory / artifact.name


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    print(publish(parser.parse_args().directory))
