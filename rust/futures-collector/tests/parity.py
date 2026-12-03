"""Offline cross-language fixture replay; never opens production data or APIs.

Usage: python tests/parity.py --binary target/debug/futures-collector.exe
"""
import argparse
import importlib
import json
from pathlib import Path
import subprocess
import sys
import tempfile
from contextlib import redirect_stdout
from datetime import datetime, timedelta, timezone
from io import StringIO
from unittest.mock import patch

import duckdb
import pyarrow.parquet as pq

CRATE = Path(__file__).resolve().parents[1]
REPO = CRATE.parents[1]
sys.path.insert(0, str(REPO / "get_futures_data"))
from collector_archive import ArchivePublisher
from collector_audit import IntegrityAuditor
from collector_config import load_config
from collector_markets import (bybit_markets, fetch_bybit_instruments, mexc_markets,
                                bitget_markets, hyperliquid_markets)
from collector_schedule import CandleJob, SeriesPlanner
from collector_state import Registry
from collector_storage import HotStore
from futures_common import RequestResult, RequestStatus, KlineValidationError, PRICE_HISTORY_TABLE_SQL


def run(binary, config, root, *args):
    result = subprocess.run([str(binary), "--config", str(config), "--data-directory",
                             str(root), *map(str, args)], check=True, text=True,
                            encoding="utf8", capture_output=True)
    return json.loads(result.stdout)


def discovery(exchange, pages):
    if exchange == "bybit":
        it = iter(pages)
        return bybit_markets(fetch_bybit_instruments(lambda *_a, **_k: next(it), "fixture"))
    return {"mexc": mexc_markets, "bitget": bitget_markets,
            "hyperliquid": hyperliquid_markets}[exchange](pages[0])


def candles(step):
    exchange = step["exchange"]
    module = importlib.import_module(f"01_futures_{exchange}")
    request = RequestResult(RequestStatus.SUCCESS, step["payload"])
    hook, value = (("request_bybit_kline", request) if exchange == "bybit" else
                   ("post_info", step["payload"]) if exchange == "hyperliquid" else
                   ("request_json_outcome", request))
    kwargs = {} if exchange == "hyperliquid" else {"strict_volume": True}
    with patch.object(module, hook, return_value=value):
        return module.fetch_klines(step["symbol"], module.INTERVALS[step["interval"]],
                                   step["start_ms"], step["end_ms"], **kwargs)


def replay_python(config, root, fixture):
    cfg = load_config(config, data_directory=root)
    plans, results = [], []
    with Registry(cfg.state_path) as reg:
        store = HotStore(reg)
        planner = SeriesPlanner(cfg, reg, jitter=lambda delay: delay)
        publisher = ArchivePublisher(cfg, reg)
        for step in fixture["steps"]:
            now, op = step["now_ms"], step["op"]
            if op == "discover":
                result = reg.apply_snapshot(step["exchange"], discovery(step["exchange"], step["pages"]),
                    now, retry_ms=cfg.retry_seconds*1000, change_percent=cfg.max_universe_change_percent)
                assert result.accepted
            elif op == "sync":
                planner.sync(now)
            elif op == "plan":
                job = planner.next_live(step["exchange"], now) or planner.next_background(step["exchange"], now)
                plans.append(None if job is None else {key: getattr(job, key) for key in
                    ("exchange", "market_id", "native_id", "symbol", "interval", "start_ms", "end_ms", "kind")})
            elif op == "candle":
                m = next(m for m in reg.active_markets(step["exchange"]) if m["symbol"] == step["symbol"])
                job = CandleJob(step["exchange"], m["id"], m["native_id"], m["symbol"], step["interval"],
                                step["start_ms"], step["end_ms"], step["kind"])
                result = candles(step)
                if not result.succeeded:
                    planner.record_failure(job, now, "terminal", "fixture rejected")
                    results.append("terminal")
                elif not result.rows:
                    planner.record_failure(job, now, "empty", "fixture empty")
                    results.append("empty")
                else:
                    try:
                        store.commit_window(m["id"], m["symbol"], job.interval, job.start_ms, job.end_ms,
                                            result, now_ms=now, on_commit=lambda _r: planner.record_success(job, now))
                    except KlineValidationError as e:
                        kind = "partial" if "incomplete" in str(e) else "terminal"
                        planner.record_failure(job, now, kind, str(e))
                        results.append(kind)
                    else:
                        results.append("success")
            elif op == "publish":
                publisher.publish(now, force=True, consolidate=True)
        publisher.verify_current()
    return plans, results


def projection(db, query):
    return [tuple(r) for r in db.execute(query)]


def compare_catalog(config, python_root, rust_root):
    pc, rc = (load_config(config, data_directory=root) for root in (python_root, rust_root))
    with Registry(pc.state_path, read_only=True) as p, Registry(rc.state_path, read_only=True) as r:
        for query in (
            "SELECT * FROM markets ORDER BY id",
            "SELECT * FROM market_snapshots ORDER BY exchange,version",
            "SELECT * FROM candle_revision",
            "SELECT * FROM verified_coverage ORDER BY market_id,interval,start_ms",
            "SELECT * FROM hot_candles ORDER BY market_id,interval,open_ms",
            "SELECT market_id,interval,planned_start_ms,planned_end_ms,reachable_start_ms,first_verified_ms,last_verified_end_ms,live_target_ms,live_due_ms,live_reserve_start_ms,live_next_attempt_ms,live_failures,revision_due_ms,last_background_ms,last_attempt_ms,last_success_ms,last_result,successful_jobs,failed_jobs FROM candle_series ORDER BY market_id,interval",
            "SELECT market_id,interval,start_ms,end_ms,kind,status,attempts,next_attempt_ms,batch_limit,failure_kind FROM candle_gaps ORDER BY market_id,interval,start_ms",
        ):
            a, b = projection(p.db, query), projection(r.db, query)
            assert a == b, (query, a[:10], b[:10])
        pm, rm = ArchivePublisher(pc, p).verify_current(), ArchivePublisher(rc, r).verify_current()
        # Rust files are independently parsed and hash-checked by Python.
        def rows(root, manifest):
            out = {}
            for part in manifest["partitions"]:
                key = tuple(part[k] for k in ("exchange", "interval", "year", "month"))
                values = [row for file in part["files"] for row in pq.ParquetFile(root/file["path"]).read().to_pylist()]
                out[key] = (part["coverage"], values)
            return out
        assert rows(python_root, pm) == rows(rust_root, rm), "canonical rows/coverage diverged"
        assert pm["schema"] == rm["schema"]
        return sum(p["row_count"] for p in rm["partitions"]), len(rm["partitions"])


def verify_legacy_preservation(binary, config, work):
    """Exercise a tiny activated Python migration, not the owner's real stage."""
    from collector_migration import main as migrate
    source, symbols, stage = work / "synthetic-source", work / "symbols", work / "synthetic-migration"
    (source / "bybit").mkdir(parents=True)
    (symbols / "Delisted").mkdir(parents=True)
    first = datetime(2023, 1, 1, tzinfo=timezone.utc).replace(tzinfo=None)
    with duckdb.connect(str(source / "bybit/5m.duckdb")) as db:
        db.execute(PRICE_HISTORY_TABLE_SQL)
        db.executemany("INSERT INTO price_history VALUES (?,?,?,?,?,?,?,?)", [
            ("AAAUSDT", first, 10., 12., 9., 11., 1.5, first+timedelta(minutes=5, seconds=-1)),
            ("AAAUSDT", first+timedelta(minutes=5), 10., 12., 9., 11., 1.5, first+timedelta(minutes=8)),
        ])
    migration_args = ["--source", str(source), "--symbols", str(symbols), "--config", str(config),
                      "--stage-directory", str(stage)]
    for command in ("stage", "verify", "activate"):
        with redirect_stdout(StringIO()):
            assert migrate([*migration_args, command]) == 0
    pointer = stage / "metadata/published_manifest.json"
    before = pointer.read_bytes()
    m = json.loads(before)
    assert m["legacy_preservation"]["source_rows"] == 2
    assert m["legacy_preservation"]["preserved_rows"] == 1
    assert run(binary, config, stage, "verify-snapshot")["rows"] == 1
    assert run(binary, config, stage, "status")["migration_status"] == "activated"
    cfg = load_config(config, data_directory=stage)
    with Registry(cfg.state_path, read_only=True) as reg:
        expected = IntegrityAuditor(cfg, reg).prepare()
    actual = run(binary, config, stage, "audit-preview")
    assert actual["cursor"] == json.loads(expected.cursor_json)
    assert actual["preservation_partitions"] == 1
    assert actual["metadata_files"] > 0
    assert actual["snapshot_id"] == expected.snapshot_id
    refused = subprocess.run([str(binary), "--config", str(config), "--data-directory", str(stage),
                              "publish"], capture_output=True)
    assert refused.returncode != 0 and pointer.read_bytes() == before
    print("Synthetic legacy preservation passed: Rust verified Python's canonical/preserved files, "
          "migration metadata and committed catalog, and refused to write the activated Python root.")


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--binary", type=Path, required=True)
    args = p.parse_args()
    binary = args.binary.resolve(strict=True)
    fixture_path = CRATE / "tests/fixtures/provider_replay.json"
    fixture = json.loads(fixture_path.read_text(encoding="utf8"))
    with tempfile.TemporaryDirectory(prefix="rust-python-parity-") as d:
        work = Path(d)
        config = work / "config.toml"
        config.write_text((REPO / "get_futures_data/collector.toml").read_text(encoding="utf8").replace(
            '["bybit", "mexc", "bitget"]', '["bybit", "mexc", "bitget", "hyperliquid"]').replace(
            'audit_partitions_per_job = 8', 'audit_partitions_per_job = 1').replace(
            'audit_series_per_job = 128', 'audit_series_per_job = 1'), encoding="utf8")
        py_root, rs_root = work / "py", work / "rs"
        py_plans, py_results = replay_python(config, py_root, fixture)
        rust = run(binary, config, rs_root, "replay", "--initialize", "--fixture", fixture_path)
        assert py_plans == [event["job"] for event in rust["events"] if event["op"] == "plan"]
        assert py_results == [event["status"] for event in rust["events"] if event["op"] == "candle"]
        row_count, partitions = compare_catalog(config, py_root, rs_root)
        # Independently verify Python-created files using the Rust reader.
        verified = run(binary, config, py_root, "verify-snapshot")
        assert verified["rows"] == row_count
        assert run(binary, config, rs_root, "verify-snapshot")["rows"] == row_count
        # Python's downloader protocol accepts the exact Rust manifest format.
        sys.path.insert(0, str(REPO.parent))
        from download_price_history import manifest_files
        manifest = json.loads((rs_root / "metadata/published_manifest.json").read_bytes())
        assert sum(f["row_count"] for f in manifest_files(manifest)) == row_count
        cfg = load_config(config, data_directory=rs_root)
        cursors = []
        for index in range(partitions + 1):
            with Registry(cfg.state_path, read_only=True) as reg:
                expected = IntegrityAuditor(cfg, reg).prepare()
            actual = run(binary, config, rs_root, "audit-once", "--now-ms", fixture["steps"][-1]["now_ms"] + index)
            assert actual["cursor"] == json.loads(expected.cursor_json)
            assert (actual["partitions"], actual["series"]) == (expected.partitions, expected.series)
            cursors.append(actual["cursor"]["partition"])
        assert len({tuple(c) for c in cursors[:-1]}) == partitions and cursors[0] == cursors[-1]
        print(f"Rotating audit matched Python for {len(cursors)} bounded rounds, including wraparound.")
        print(f"Parity passed: {len(py_plans)} native planner decisions, {len(py_results)} provider outcomes, "
              f"{row_count} exact published rows in {partitions} partitions, SQLite state, coverage, "
              "bidirectional Python/Rust manifest verification and downloader inventory.")
        verify_legacy_preservation(binary, config, work)


if __name__ == "__main__":
    main()
