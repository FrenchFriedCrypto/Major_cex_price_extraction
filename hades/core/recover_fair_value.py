"""Finish a fully staged, unpublished Fair Value run without recomputing symbols."""

from __future__ import annotations

import argparse
import copy
import importlib
import json
import re
import shutil
import sys
import uuid
from dataclasses import asdict, fields
from datetime import datetime, timezone
from pathlib import Path
from time import perf_counter

import duckdb

HADES_ROOT = Path(__file__).resolve().parents[1]
if str(HADES_ROOT) not in sys.path:
    sys.path.insert(0, str(HADES_ROOT))

fv = importlib.import_module("aa_fair_value")


def _payloads(db, table):
    return [json.loads(row[0]) for row in db.execute(
        f'SELECT payload FROM "records_{table}" ORDER BY __rowid').fetchall()]


def _recover_staged(db, metadata, config):
    """Only accept the post-report, pre-metadata publication stage."""
    if db.execute("SELECT count(*) FROM duckdb_tables() WHERE table_name='storage_metadata'").fetchone()[0]:
        raise ValueError("Recovery requires an unfinished database without publication metadata")
    if db.execute("SELECT count(*) FROM duckdb_indexes()").fetchone()[0]:
        raise ValueError("Recovery requires an unfinished database without publication indexes")
    return _reconcile_evidence(db, metadata, config)


def _reconcile_evidence(db, metadata, config, progress=None):
    """Reconcile existing evidence without rerunning symbol computation."""
    expected_settings = {"config_id": config.config_id, **asdict(config),
                         "methodology_rules": config.identity()["rules"]}
    if _payloads(db, "config_settings") != [fv.clean(expected_settings)]:
        raise ValueError("Stored configuration does not reconcile with the diagnostic")
    grid = [{"candidate": c, "variant": v, "parameters": p}
            for c in config.candidates for v, p in enumerate(fv.parameter_grid(c))]
    if _payloads(db, "parameter_grid") != grid:
        raise ValueError("Stored parameter grid is incomplete or incompatible")
    coverage = _payloads(db, "symbol_coverage")
    processed_coverage = [row for row in coverage if row["evaluation_status"] == "processed"]
    if coverage != metadata["coverage"] or [r["symbol"] for r in processed_coverage] != metadata["symbols"]:
        raise ValueError("Stored coverage does not reconcile with the diagnostic")

    counts = {name: fv._stored_count(db, name) for name in fv.STAGED_TABLE_COLUMNS}
    original = metadata["counts"]
    # New diagnostics retain the original ingestion counts. Older ones only
    # retain outcome/decision totals, so also verify the complete per-symbol grids.
    fv._reconcile_table_counts(db, {name: original[name] for name in counts if name in original})
    studies = len(fv.study_definitions(config))
    parameters = studies * len(config.horizons) * (
        1 + len(config.exit_modes) * (len(config.fee_bps) * len(config.slippage_bps) + 1))
    grids = {"daily_candles": lambda r: r["calendar_days"],
             "candidate_days": lambda r: r["calendar_days"] * len(config.candidates) * 4,
             "combined_days": lambda r: r["calendar_days"] * studies,
             "configurations": lambda r: studies,
             "study_candidates": lambda r: studies * len(config.candidates),
             "stability": lambda r: len(config.candidates) * len(config.horizons),
             "vote_dependence": lambda r: len(config.candidates) * (len(config.candidates) - 1) // 2}
    minimum = metadata.get("min_total_trades", 0)
    if minimum:
        # The filtered parameter grid is rectangular across processed symbols,
        # not across all attempted scenarios. Validate retained trade support.
        invalid = db.execute("""SELECT count(*) FROM (
            SELECT p.study_id, p.horizon, p.cohort, p.exit_mode, p.fee_bps, p.slippage_bps
            FROM storage_parameter_definitions p LEFT JOIN storage_outcomes o USING (parameter_id)
            GROUP BY 1, 2, 3, 4, 5, 6
            HAVING count(DISTINCT p.symbol) <> ? OR count(DISTINCT p.parameter_id) <> ?
                OR count(o.trade_id) < ?
        )""", [len(processed_coverage), len(processed_coverage), minimum]).fetchone()[0]
        if invalid:
            raise ValueError("Incomplete or undersized retained parameter grid")
    else:
        grids["parameter_definitions"] = lambda r: parameters
    for table, expected in grids.items():
        if progress:
            progress(f"Reconciling per-symbol grid: {table}")
        actual = dict(db.execute(f'SELECT symbol, count(*) FROM "{fv.storage.physical(table)}" '
                                 'GROUP BY symbol').fetchall())
        expected_counts = {row["symbol"]: expected(row) for row in processed_coverage}
        if actual != {symbol: count for symbol, count in expected_counts.items() if count}:
            raise ValueError(f"Incomplete per-symbol {table} grid")

    selected, suppressed = db.execute("SELECT count(*) FILTER (WHERE selected), "
        "count(*) FILTER (WHERE suppressed) FROM storage_selection_decisions").fetchone()
    filled, no_fill = db.execute("SELECT count(*) FILTER (WHERE fill_status=?), "
        "count(*) FILTER (WHERE fill_status<>?) FROM storage_fill_decisions",
        [fv.storage.encode("filled")] * 2).fetchone()
    closed, unavailable = db.execute("SELECT count(*) FILTER (WHERE outcome_status=?), "
        "count(*) FILTER (WHERE outcome_status<>?) FROM storage_outcomes",
        [fv.storage.encode("closed")] * 2).fetchone()
    zero = db.execute('SELECT count(*) FROM storage_summaries WHERE "count"=0').fetchone()[0]
    for key, value in {"selected_signals": selected, "suppressed_signals": suppressed,
                       "filled_attempts": filled, "no_fill_attempts": no_fill,
                       "completed_outcomes": closed, "unavailable_outcomes": unavailable,
                       "zero_event_results": zero}.items():
        if original[key] != value:
            raise ValueError(f"Stored {key} does not reconcile with the diagnostic")
    if (selected + suppressed != counts["selection_decisions"] or filled + no_fill != counts["fill_decisions"]
            or closed + unavailable != counts["outcomes"]):
        raise ValueError("Stored decision/outcome totals are incomplete")

    report = {"aggregates": _payloads(db, "aggregates"), "stability": _payloads(db, "stability"),
              "limitations": fv.publication_limitations(config, minimum)}
    return counts, report


def _config_from_metadata(metadata):
    config_data = {f.name: metadata["config"][f.name] for f in fields(fv.StudyConfig)}
    for key in ("horizons", "fee_bps", "slippage_bps", "exit_modes"):
        config_data[key] = tuple(config_data[key])
    config = fv.StudyConfig(**config_data)
    if (metadata["methodology"] != config.methodology or config.config_id != metadata["config_id"]
            or fv.clean(config.identity()) != metadata["config"]):
        raise ValueError("Diagnostic configuration is incompatible with the current methodology")
    return config


def recover(diagnostic_path: Path, *, progress=None) -> Path:
    """Copy the finished staging data, validate it, and publish a new bundle."""
    diagnostic_path = diagnostic_path.resolve()
    root = diagnostic_path.parent
    metadata = json.loads(diagnostic_path.read_text(encoding="utf-8"))
    token = metadata["artifact_generation_id"]
    if (not re.fullmatch(r"[0-9a-f]{32}", token)
            or diagnostic_path.name != f"failed-{token}.json"
            or metadata["completion_status"] != "failed" or not metadata.get("publication_error")
            or metadata["schema_version"] != fv.SCHEMA_VERSION
            or metadata["methodology"] not in (fv.METHOD_VERSION, fv.STANDALONE_METHOD_VERSION)):
        raise ValueError("Expected a compatible Fair Value publication-failure diagnostic")
    symbols = metadata["symbols"]
    requested = metadata["requested_symbols"]
    skipped = [row["symbol"] for row in metadata["coverage"] if row["evaluation_status"] == "skipped"]
    skip_records = [row["symbol"] for row in metadata["skips"] if row["reason"] == "missing_source_history"]
    if (metadata["failures"] or metadata["symbols_failed"] or not symbols
            or set(symbols) & set(skipped) or set(symbols + skipped) != set(requested)
            or sorted(skipped) != sorted(skip_records) or len(set(skipped)) != len(skipped)
            or len(skipped) != metadata.get("symbols_skipped", 0)
            or len(set(symbols)) != len(symbols) or len(set(requested)) != len(requested)
            or len(symbols) != metadata["symbols_processed"]
            or len(requested) != metadata["symbols_requested"]):
        raise ValueError("Recovery requires all requested symbols to have completed or been skipped for missing source history")
    config = _config_from_metadata(metadata)
    source = root / f"run-{config.config_id}-{token[:8]}" / fv.ARTIFACT_FILENAME
    if not source.is_file() or source.with_suffix(source.suffix + ".wal").exists():
        raise ValueError("Recovery requires a closed, checkpointed staged database")

    new_token = uuid.uuid4().hex
    bundle = root / f"run-{config.config_id}-{new_token[:8]}"
    bundle.mkdir()
    metadata.pop("publication_error")
    metadata.update(artifact_generation_id=new_token, recovered_from_generation_id=token,
                    completion_status="complete")
    try:
        if progress:
            progress("Copying the staged database; preserving the original failed run")
        target = bundle / fv.ARTIFACT_FILENAME
        shutil.copy2(source, target)
        # Finalization is serial across configurations; limit query concurrency
        # for recovery to avoid using every logical processor on large joins/ARTs.
        with duckdb.connect(str(target), config={"threads": 4}) as db:
            if progress:
                progress("Checking staged coverage, configuration, report and decision totals")
            counts, report = _recover_staged(db, metadata, config)
            fv._finalize_database(db, metadata, counts, progress)
        fv._write_bundle_files(root, bundle, metadata, report, commit=True)
    except Exception as exc:
        # Keep the failed copy for diagnosis, never advance current.json.
        diagnostic = {**metadata, "completion_status": "failed",
                      "publication_error": f"{type(exc).__name__}: {exc}"}
        (root / f"failed-{new_token}.json").write_text(fv.dumps(diagnostic) + "\n", encoding="utf-8")
        raise
    return bundle


def recover_missing_source(failed_bundle: Path, *, progress=None) -> Path:
    """Publish a validated copy of a finalized run failed solely by absent histories."""
    failed_bundle = failed_bundle.resolve()
    root = failed_bundle.parent
    original = json.loads((failed_bundle / "metadata.json").read_text(encoding="utf-8"))
    report = json.loads((failed_bundle / "report.json").read_text(encoding="utf-8"))
    token = original["artifact_generation_id"]
    config = _config_from_metadata(original)
    if (original["schema_version"] != fv.SCHEMA_VERSION
            or original["completion_status"] != "failed" or original.get("publication_error")
            or not re.fullmatch(r"[0-9a-f]{32}", token)
            or failed_bundle.name != f"run-{config.config_id}-{token[:8]}"
            or not original["source"].startswith("local_duckdb_utc_daily:")):
        raise ValueError("Expected a finalized local Fair Value run failed by missing history")
    failures = original["failures"]
    symbols, requested = original["symbols"], original["requested_symbols"]
    missing = {row["symbol"]: row for row in failures}
    if (not failures or len(missing) != len(failures) or not symbols
            or len(failures) != original["symbols_failed"]
            or len(symbols) != original["symbols_processed"] or len(set(symbols)) != len(symbols)
            or len(requested) != original["symbols_requested"] or len(set(requested)) != len(requested)
            or set(symbols) & missing.keys() or set(symbols) | missing.keys() != set(requested)
            or original.get("symbols_skipped", 0)):
        raise ValueError("Processed and failed symbols do not reconcile with the requested universe")
    for symbol, failure in missing.items():
        message = f"No completed local 1d candles for {symbol} at cutoff {original['cutoff_utc']}"
        if failure["stage"] != "data" or failure["error"] not in (
                f"ValueError: {message}", f"NoCompletedCandlesError: {message}"):
            raise ValueError(f"Cannot skip a genuine failure: {symbol}: {failure['error']}")
    coverage = original["coverage"]
    if (len(coverage) != len(requested) or set(row["symbol"] for row in coverage) != set(requested)
            or [row["symbol"] for row in coverage if row["evaluation_status"] == "processed"] != symbols):
        raise ValueError("Source coverage does not reconcile with the requested universe")
    for row in coverage:
        if row["symbol"] in missing:
            if (row["evaluation_status"] != "failed" or row["failure_stage"] != "data"
                    or row["failure_reason"] != missing[row["symbol"]]["error"]
                    or any(row[k] != 0 for k in ("calendar_days", "observed_days", "valid_days"))
                    or row["history_start"] is not None or row["history_end"] is not None):
                raise ValueError(f"Missing source has inconsistent coverage: {row['symbol']}")

    source = failed_bundle / fv.ARTIFACT_FILENAME
    if not source.is_file() or source.with_suffix(source.suffix + ".wal").exists():
        raise ValueError("Recovery requires a closed, checkpointed database")
    source_stat = source.stat()
    pointer = root / "current.json"
    prior_pointer = pointer.read_bytes() if pointer.exists() else None
    new_token = uuid.uuid4().hex
    bundle = root / f"run-{config.config_id}-{new_token[:8]}"
    bundle.mkdir()
    metadata = copy.deepcopy(original)
    metadata.update(artifact_generation_id=new_token, recovered_from_generation_id=token,
                    recovered_at_utc=datetime.now(timezone.utc).isoformat(),
                    completion_status="complete", symbols_failed=0, symbols_skipped=len(missing), failures=[])
    metadata["skips"].extend({**row, "reason": "missing_source_history"} for row in failures)
    for row in metadata["coverage"]:
        if row["symbol"] in missing:
            row["evaluation_status"] = "skipped"
    try:
        if progress:
            progress(f"Copying finalized database ({source_stat.st_size:,} bytes); preserving original")
        target = bundle / fv.ARTIFACT_FILENAME
        shutil.copy2(source, target)
        if (source.stat().st_size, source.stat().st_mtime_ns) != (source_stat.st_size, source_stat.st_mtime_ns):
            raise ValueError("Source changed while copying")
        with duckdb.connect(str(target), config={"threads": 4}) as db:
            if db.execute("SELECT count(*) FROM duckdb_indexes()").fetchone()[0] != 8:
                raise ValueError("Finalized database is missing publication indexes")
            if json.loads(db.execute("SELECT payload FROM metadata").fetchone()[0]) != original:
                raise ValueError("Stored metadata does not match the failed bundle")
            fv.storage.validate_dictionary(db)
            counts, stored_report = _reconcile_evidence(db, original, config, progress)
            if stored_report != report:
                raise ValueError("Stored aggregate report does not match the original report")
            if counts["symbol_coverage"] != len(requested):
                raise ValueError("Symbol coverage count differs from the requested universe")
            if fv._transaction_count(db) != (counts["outcomes"], counts["outcomes"]):
                raise ValueError("Canonical transaction identities do not reconcile")
            for table in ("storage_summaries", "storage_outcomes", "storage_transactions"):
                if db.execute(f"SELECT count(*) FROM {table} WHERE symbol IN (SELECT unnest(?))", [list(missing)]).fetchone()[0]:
                    raise ValueError(f"Missing source unexpectedly has {table} records")
            if progress:
                progress(f"Reclassifying {len(missing)} missing source symbol(s); retaining all calculated rows")
            db.execute("BEGIN TRANSACTION")
            try:
                if db.execute("SELECT DISTINCT dictionary_version FROM category_dictionary").fetchone()[0] == 1:
                    db.execute("UPDATE category_dictionary SET dictionary_version=?", [fv.storage.DICTIONARY_VERSION])
                    db.executemany("INSERT INTO category_dictionary VALUES (?, ?, ?, ?)", [
                        (fv.storage.DICTIONARY_VERSION, *row) for row in fv.storage.CATEGORIES if row[0] in (65, 66)])
                db.execute("UPDATE storage_symbol_coverage SET evaluation_status=? WHERE symbol IN (SELECT unnest(?))",
                           [fv.storage.encode("skipped"), list(missing)])
                db.execute("UPDATE storage_metadata SET residual=?", [fv.dumps(fv.storage.metadata_residual(metadata))])
                db.execute("DROP VIEW run_metadata")
                fv.storage.create_run_metadata(db)
                if json.loads(db.execute("SELECT payload FROM metadata").fetchone()[0]) != metadata:
                    raise ValueError("Recovered metadata does not reconcile")
                if db.execute("SELECT completion_status, symbols_requested, symbols_processed, symbols_skipped, symbols_failed FROM run_metadata").fetchone() != (
                        "complete", len(requested), len(symbols), len(missing), 0):
                    raise ValueError("Recovered run metadata counts do not reconcile")
                fv.storage.validate_dictionary(db)
                db.execute("COMMIT")
            except BaseException:
                db.execute("ROLLBACK")
                raise
            db.execute("CHECKPOINT")
        if progress:
            progress("Checking the recovered artifact read-only and publishing its manifest")
        with duckdb.connect(str(target), read_only=True, config={"threads": 4}) as db:
            fv._reconcile_table_counts(db, counts)
            if json.loads(db.execute("SELECT payload FROM metadata").fetchone()[0]) != metadata:
                raise ValueError("Recovered metadata changed after checkpoint")
            fv.storage.validate_dictionary(db)
        if (pointer.read_bytes() if pointer.exists() else None) != prior_pointer:
            raise ValueError("Current publication changed during recovery; refusing to replace it")
        fv._write_bundle_files(root, bundle, metadata, report, commit=True)
    except Exception as exc:
        diagnostic = {**metadata, "completion_status": "failed", "publication_error": f"{type(exc).__name__}: {exc}"}
        (root / f"failed-{new_token}.json").write_text(fv.dumps(diagnostic) + "\n", encoding="utf-8")
        raise
    return bundle


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("diagnostic", type=Path, help="The failed-<generation>.json diagnostic or finalized failed bundle")
    parser.add_argument("--skip-missing-source", action="store_true", help="Recover a finalized run failed solely by absent local histories")
    args = parser.parse_args(argv)
    started = perf_counter()

    def progress(message):
        print(f"[{perf_counter() - started:.1f}s] {message}", flush=True)

    recover_fn = recover_missing_source if args.skip_missing_source else recover
    bundle = recover_fn(args.diagnostic, progress=progress)
    progress(f"Recovered and published: {bundle}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
