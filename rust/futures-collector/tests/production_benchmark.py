"""Real-partition Python vs Rust release benchmark in isolated replay roots.

Copy committed-format *staged* canonical files and clipped registry coverage
into separate benchmark roots. The benchmark baseline is NOT activation of
the user's staged migration. Test full monthly compaction, a deliberately
synthetic one-candle revision applied to real values, exact hot eviction and
snapshot verification. No source databases or external APIs are opened.
"""
import argparse
import hashlib
import json
import math
import os
from pathlib import Path
import platform
import re
import shutil
import subprocess
import sys
import time
import uuid
from datetime import datetime, timezone

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import duckdb

from production_parity import (CRATE, REPO, managed, measured, sha256_file, stage_state)
from collector_archive import ArchivePublisher
from collector_archive_common import Partition, PRICE_SCHEMA, json_bytes, partition_coverage, check_parquet_file
from collector_config import load_config
from collector_state import Registry, latest_refresh_due_ms
from collector_storage import HotStore
from futures_common import FetchResult, floor_to_candle_boundary, next_candle_open_ms

BENCHMARK_MARKER=b"isolated production-data benchmark copy, never authoritative\n"


def config_file(case, key, memory, threads):
    text = (REPO/"get_futures_data/collector.toml").read_text(encoding="utf8")
    changes = {"exchanges": json.dumps([key[0]]), "intervals": json.dumps([key[1]]),
               "archive_memory_mib": str(memory), "archive_threads": str(threads)}
    for name, value in changes.items():
        text = re.sub(rf"(?m)^{name}\s*=.*$", f"{name} = {value}", text)
    target = case/"config.toml"
    target.write_text(text, encoding="utf8")
    return target


def read_manifest(root):
    return json.loads((root/"metadata/published_manifest.json").read_bytes())


def part_key(p):
    return tuple(p[k] for k in ("exchange", "interval", "year", "month"))


def partition_entry(manifest, key):
    return next(p for p in manifest["partitions"] if part_key(p)==tuple(key))


def seed(stage, case, roots, binary, cfg_path, partition, now, *, baseline_override=None, file_root=None, coverage_ceiling=None):
    """Use original canonical Parquet bytes; only the benchmark catalog is new."""
    began = time.perf_counter()
    key = partition.key
    grid_start, grid_end = partition.grid_bounds
    if coverage_ceiling is not None:
        grid_end=min(grid_end,coverage_ceiling)
    with Registry(stage/"metadata/state.sqlite", read_only=True) as src:
        source = src.db.execute("SELECT active_json FROM migration_partitions WHERE exchange=? AND interval=? AND year=? AND month=?", key).fetchone()
        baseline = json.loads(source[0])
        if baseline_override is not None:
            baseline={**baseline,**baseline_override}
        markets = [dict(r) for r in src.db.execute("SELECT * FROM markets WHERE exchange=? ORDER BY id", (partition.exchange,))]
        coverage = [(r[0], r[1], max(grid_start, r[2]), min(grid_end, r[3])) for r in src.db.execute(
            "SELECT c.market_id,c.interval,c.start_ms,c.end_ms FROM verified_coverage c JOIN markets m ON m.id=c.market_id WHERE m.exchange=? AND c.interval=? AND c.start_ms<? AND c.end_ms>?",
            (partition.exchange, partition.interval, grid_end, grid_start))]
    assert baseline["row_count"] > 0 and baseline["high_water_revision"] == 0
    rust_root = roots["rust"]
    subprocess.run([str(binary), "--config", str(cfg_path), "--data-directory", str(rust_root), "init-replay"], check=True, capture_output=True)
    roots["python"].mkdir()
    (roots["python"]/".python-benchmark-copy").write_bytes(BENCHMARK_MARKER)
    baseline_snapshot_id = uuid.uuid4().hex
    for lang, root in roots.items():
        config = load_config(cfg_path, data_directory=root)
        for f in baseline["files"]:
            src_file = managed(file_root or stage, f["path"], "futures/")
            target = root/f["path"]
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(src_file, target)
            assert target.stat().st_size == f["size_bytes"] and sha256_file(target) == f["sha256"]
        with Registry(config.state_path) as reg:
            db = reg.db
            with reg.transaction():
                names = list(markets[0])
                db.executemany(f"INSERT INTO markets ({','.join(names)}) VALUES ({','.join('?' for _ in names)})",
                               [tuple(m[n] for n in names) for m in markets])
                db.executemany("INSERT INTO verified_coverage VALUES (?,?,?,?)", coverage)
                summary, _ = partition_coverage(db, partition, now, config)
                assert summary["verified_rows"] == baseline["row_count"]
                # Mark a real archived month as requiring compaction on the
                # separate fixture, without altering its source data/coverage.
                entry = {**baseline, "compacted": False, "coverage": summary}
                manifest = {"manifest_version": 1, "snapshot_id": baseline_snapshot_id, "created_ms": now,
                    "high_water_revision": 0, "schema": [{"name":f.name,"type":str(f.type),"nullable":f.nullable} for f in PRICE_SCHEMA],
                    "partitions": [entry], "enabled_exchanges": list(config.exchanges), "enabled_intervals": list(config.intervals)}
                db.execute("INSERT INTO archive_partitions VALUES (?,?,?,?,?,?,?)", (*key, entry["generation"], False, json_bytes(entry).decode()))
                db.execute("INSERT INTO archive_snapshots VALUES (?,?,?,?)", (baseline_snapshot_id, now, 0, json_bytes(manifest).decode()))
                db.execute("UPDATE archive_state SET current_snapshot_id=?,last_daily_due_ms=?", (baseline_snapshot_id, 0))
            ArchivePublisher(config, reg)._publish_manifest(manifest)
        print(f"  seeded {lang}: {baseline['row_count']:,} actual canonical rows in {len(baseline['files'])} files", flush=True)
    return baseline, markets, time.perf_counter()-began


def pick_correction(stage, baseline, markets, interval):
    # Select a real row whose lifecycle is still active in the copied registry.
    active = {(m["native_id"], m["lifecycle"]): m for m in markets if m["ended_ms"] is None}
    for f in baseline["files"]:
        with pq.ParquetFile(managed(stage, f["path"], "futures/")) as reader:
            for batch in reader.iter_batches(batch_size=4096):
                for row in batch.to_pylist():
                    m = active.get((row["Instrument id"], row["Lifecycle"]))
                    if not m or m["symbol"] != row["Symbol"]:
                        continue
                    stamp = int(row["Open time"].timestamp()*1000)
                    if m["listing_ms"] is not None and stamp < floor_to_candle_boundary(interval, m["listing_ms"]):
                        continue
                    value = row["Volume"] + 1.0
                    if value == row["Volume"]:
                        value = float(np.nextafter(row["Volume"], np.inf))
                    if not math.isfinite(value) or value == row["Volume"]:
                        continue
                    end = next_candle_open_ms(stamp, interval)
                    return dict(market_id=m["id"], native_id=m["native_id"], lifecycle=m["lifecycle"], symbol=m["symbol"],
                        open_ms=stamp, end_ms=end, close_us=(end-1)*1000,
                        open=row["Open"], high=row["High"], low=row["Low"], close=row["Close"],
                        original_volume=row["Volume"], volume=value, synthetic_revision=1)
    raise RuntimeError("no eligible real row found for isolated correction")


def payload(exchange, interval, c):
    t, o, h, l, close, v = (c[k] for k in ("open_ms", "open", "high", "low", "close", "volume"))
    if exchange == "bybit":
        return {"retCode":0,"result":{"symbol":c["symbol"],"category":"linear","list":[[str(t),str(o),str(h),str(l),str(close),"0",str(v)]]}}
    if exchange == "mexc":
        return {"success":True,"data":{"time":[t//1000],"open":[o],"high":[h],"low":[l],"close":[close],"vol":[0],"amount":[v]}}
    if exchange == "bitget":
        return {"code":"00000","data":[[str(t),str(o),str(h),str(l),str(close),"0",str(v)]]}
    return [{"s":c["symbol"],"i":interval,"t":t,"T":c["end_ms"]-1,"o":str(o),"h":str(h),"l":str(l),"c":str(close),"v":str(v)}]


def generation_fingerprint(root, files, correction=None):
    """Across file boundaries, fingerprint the entire ordered canonical stream.

    Optional correction is independently applied to one original staged key,
    yielding the exact expected output of the isolated historical revision.
    """
    values = [hashlib.sha256() for _ in PRICE_SCHEMA]
    lengths = [hashlib.sha256() if pa.types.is_string(f.type) else None for f in PRICE_SCHEMA]
    rows = matches = 0
    for f in files:
        path = managed(root, f["path"], "futures/")
        assert path.stat().st_size == f["size_bytes"] and sha256_file(path) == f["sha256"]
        with pq.ParquetFile(path) as reader:
            assert reader.schema_arrow == PRICE_SCHEMA and reader.metadata.num_rows == f["row_count"]
            for batch in reader.iter_batches(batch_size=122880):
                arrays = list(batch.columns)
                rows += batch.num_rows
                if correction:
                    mask = pc.and_(pc.and_(pc.equal(arrays[8], correction["native_id"]), pc.equal(arrays[9], correction["lifecycle"])),
                                   pc.equal(arrays[1], pa.scalar(correction["open_ms"]*1000, type=PRICE_SCHEMA[1].type)))
                    hits = pc.sum(mask).as_py() or 0
                    if hits:
                        matches += hits
                        for idx, value in ((6, correction["volume"]),(7, correction["close_us"]),(10, correction["synthetic_revision"])):
                            arrays[idx] = pc.if_else(mask, pa.scalar(value, type=PRICE_SCHEMA[idx].type), arrays[idx])
                for idx, array in enumerate(arrays):
                    assert array.null_count == 0
                    if lengths[idx] is not None:
                        _, offsets, data = array.buffers()
                        offsets = np.frombuffer(offsets, dtype="<i4", count=len(array)+1, offset=array.offset*4)
                        lengths[idx].update(np.diff(offsets).astype("<u4", copy=False))
                        values[idx].update(memoryview(data)[int(offsets[0]):int(offsets[-1])])
                    else:
                        values[idx].update(memoryview(array.buffers()[1])[array.offset*8:(array.offset+len(array))*8])
    assert rows == sum(f["row_count"] for f in files)
    if correction:
        assert matches == 1, "correction must match exactly one original real key"
    return dict(rows=rows, values=[x.hexdigest() for x in values], lengths=[x.hexdigest() if x else None for x in lengths])


def normalized(manifest):
    return {part_key(p): (p["row_count"], p["compacted"], p["coverage"], p["high_water_revision"]) for p in manifest["partitions"]}


def assert_outputs(roots, key, expected, high):
    manifests = {lang:read_manifest(root) for lang, root in roots.items()}
    assert manifests["python"]["schema"] == manifests["rust"]["schema"]
    assert manifests["python"]["high_water_revision"] == manifests["rust"]["high_water_revision"] == high
    assert normalized(manifests["python"]) == normalized(manifests["rust"]), "manifest coverage/partition state differs"
    sizes = {}
    for lang, root in roots.items():
        p = partition_entry(manifests[lang], key)
        assert p["compacted"] and p["row_count"] == expected["rows"]
        fp = generation_fingerprint(root, p["files"])
        assert fp == expected, f"{lang}: published generation differs from exact expected values"
        sizes[lang] = dict(files=len(p["files"]), bytes=sum(f["size_bytes"] for f in p["files"]),
                           snapshot_id=manifests[lang]["snapshot_id"])
    return sizes


def worker(args):
    root=args.root.resolve(strict=True)
    assert (root/".python-benchmark-copy").is_file() and (root/".python-benchmark-copy").read_bytes()==BENCHMARK_MARKER, "benchmark workers only operate on their own isolated Python fixture root"
    assert not (root/"metadata/migration_inventory.json").exists(), "refusing historical migration root"
    config = load_config(args.config, data_directory=args.root)
    if args.worker == "verify":
        with Registry(config.state_path, read_only=True) as reg:
            m = ArchivePublisher(config, reg).verify_current()
            print(json.dumps(dict(state="verified", snapshot_id=m["snapshot_id"], rows=sum(p["row_count"] for p in m["partitions"]))))
        return
    with Registry(config.state_path) as reg:
        publisher = ArchivePublisher(config, reg)
        if args.worker == "publish":
            print(json.dumps(publisher.publish(args.now_ms, force=True, consolidate=True)))
        elif args.worker == "prune":
            print(json.dumps(dict(evicted_hot_rows=publisher.prune_retained(args.now_ms))))
        elif args.worker in ("correct","append"):
            rows=json.loads(args.correction.read_bytes());rows=rows if args.worker=="append" else [rows]
            store=HotStore(reg);r=0
            for c in rows:
                result = FetchResult.success([[c["open_ms"], c["open"],c["high"],c["low"],c["close"],c["volume"]]])
                r=store.commit_window(c["market_id"],c["symbol"],config.intervals[0],c["open_ms"],c["end_ms"],result,now_ms=args.now_ms)
            print(json.dumps(dict(revision=r,windows=len(rows))))


def run_case(stage, output, binary, key, memory, threads, order):
    partition = Partition(*key)
    case = output/("-".join(map(str,key)))
    case.mkdir(exist_ok=False)
    roots = {lang:case/lang for lang in ("python","rust")}
    cfg_path = config_file(case,key,memory,threads)
    cfg = load_config(cfg_path,data_directory=roots["python"])
    now = partition.due_ms(cfg)+1000
    print(f"\nBenchmark {key}, archive memory {memory} MiB / Python threads {threads}, order {order}", flush=True)
    baseline, markets, seed_seconds=seed(stage,case,roots,binary,cfg_path,partition,now)
    correction=pick_correction(stage,baseline,markets,partition.interval)
    correction_path=case/"synthetic-correction.json"
    correction_path.write_text(json.dumps(correction,indent=2)+"\n",encoding="utf8")
    replay_path=case/"correction-replay.json"
    replay_path.write_text(json.dumps({"steps":[{"op":"candle","exchange":partition.exchange,"symbol":correction["symbol"],"interval":partition.interval,
        "start_ms":correction["open_ms"],"end_ms":correction["end_ms"],"now_ms":now+1,"kind":"revision","payload":payload(partition.exchange,partition.interval,correction)}]},indent=2)+"\n",encoding="utf8")
    evidence=dict(partition=list(key),row_count=baseline["row_count"],source_files=len(baseline["files"]),
                  source_bytes=sum(f["size_bytes"] for f in baseline["files"]),seed_seconds=seed_seconds,metrics={},outputs={})
    def run_step(step, timestamp):
        evidence["metrics"][step]={}
        for lang in order:
            print(f"  {lang:6} {step} starting",flush=True)
            if lang=="python":
                sub={"compact":"publish","correction_publish":"publish","correct":"correct","prune":"prune","verify":"verify"}[step]
                command=[sys.executable,__file__,"--worker",sub,"--config",cfg_path,"--root",roots[lang],"--now-ms",timestamp]
                if step=="correct":command += ["--correction",correction_path]
            else:
                sub={"compact":["publish","--now-ms",timestamp],"correction_publish":["publish","--now-ms",timestamp],
                     "correct":["replay","--fixture",replay_path],"prune":["prune-hot","--now-ms",timestamp],"verify":["verify-snapshot"]}[step]
                command=[binary,"--config",cfg_path,"--data-directory",roots[lang],*sub]
            dest=case/f"{lang}-{step}.json"
            metrics=measured(command,dest,check=False)
            evidence["metrics"][step][lang]=metrics
            (case/"evidence.json").write_text(json.dumps(evidence,indent=2)+"\n",encoding="utf8")
            if metrics["exit_code"]:
                evidence.update(status="failed",failed_step=step,failed_language=lang)
                (case/"evidence.json").write_text(json.dumps(evidence,indent=2)+"\n",encoding="utf8")
                raise RuntimeError(f"{lang} {step} failed ({metrics['exit_code']}); evidence retained in {case}")
            raw=json.loads(dest.read_text(encoding="utf8"))
            if step=="correct":
                assert (raw["revision"]==1 if lang=="python" else raw["events"][0]["status"]=="success" and raw["events"][0]["revision"]==1)
            if step=="prune":assert raw["evicted_hot_rows"]==1
            if step=="verify":assert raw["state"]=="verified" and raw["rows"]==baseline["row_count"]
            print(f"  {lang:6} {step}: {metrics['wall_seconds']:.2f}s, peak {((metrics['peak_working_set_bytes'] or 0)/2**20):.1f} MiB",flush=True)
        (case/"evidence.json").write_text(json.dumps(evidence,indent=2)+"\n",encoding="utf8")

    expected=generation_fingerprint(stage,baseline["files"])
    run_step("compact",now)
    evidence["outputs"]["compact"]=assert_outputs(roots,key,expected,0)
    print("  compaction exact complete-generation values and coverage match",flush=True)
    run_step("correct",now+1)
    run_step("correction_publish",now+1)
    expected_corrected=generation_fingerprint(stage,baseline["files"],correction)
    evidence["outputs"]["correction_publish"]=assert_outputs(roots,key,expected_corrected,1)
    print("  one isolated synthetic revision; every other real candle remains exactly equal",flush=True)
    run_step("prune",now+8*86400000)
    for root in roots.values():
        with Registry(root/"metadata/state.sqlite",read_only=True) as reg:
            assert reg.db.execute("SELECT count(*) FROM hot_candles").fetchone()[0]==0
            assert reg.db.execute("SELECT count(*) FROM verified_coverage").fetchone()[0]>0
    run_step("verify",now+8*86400000)
    evidence["expected_fingerprint"]=expected_corrected
    evidence["status"]="passed"
    (case/"evidence.json").write_text(json.dumps(evidence,indent=2)+"\n",encoding="utf8")
    return evidence


def resume_rust_only(stage, case, binary):
    """Finish the low-memory Rust case after Python's recorded safe OOM.

    The original benchmark root is already a verified, isolated replay root.
    Refuse a nonzero high-water baseline or a missing successful compaction;
    never reconstruct or overwrite the owner's migration stage.
    """
    state, report=stage_state(stage)
    outcome_path=case/"one-gib-outcome.json"
    assert outcome_path.is_file(), "expected recorded isolated Rust compaction outcome"
    outcome=json.loads(outcome_path.read_bytes())
    assert outcome["python_baseline_unchanged"]
    root=case/"rust"
    assert (root/".rust-replay-v1").is_file() and not root.is_relative_to(stage) and not stage.is_relative_to(root)
    config_path=case/"config.toml"
    config=load_config(config_path,data_directory=root)
    manifest=read_manifest(root)
    assert manifest["high_water_revision"]==0
    initial=next(p for p in manifest["partitions"] if p["row_count"]>0)
    key=part_key(initial); part=Partition(*key)
    baseline=next(p for p in report["partitions"] if tuple(p["partition"])==key)
    assert initial["compacted"] and generation_fingerprint(root,initial["files"])==generation_fingerprint(stage,baseline["verified_files"])
    correction=json.loads((case/"synthetic-correction.json").read_bytes())
    expected=generation_fingerprint(stage,baseline["verified_files"],correction)
    now=part.due_ms(config)+1000
    results=dict(status="running",partition=list(key),row_count=initial["row_count"],archive_memory_mib=config.archive_memory_mib,
                 initial_compaction=outcome,metrics={})
    evidence_path=case/"rust-only-completion.json";assert not evidence_path.exists()
    for step, sub in (("correct",["replay","--fixture",case/"correction-replay.json"]),
                      ("correction_publish",["publish","--now-ms",now+1]),
                      ("prune",["prune-hot","--now-ms",now+8*86400000]),
                      ("verify",["verify-snapshot"])):
        print(f"Rust-only 1 GiB {step} starting",flush=True)
        target=case/f"rust-only-{step}.json"
        metrics=measured([binary,"--config",config_path,"--data-directory",root,*sub],target,check=False)
        results["metrics"][step]=metrics
        evidence_path.write_text(json.dumps(results,indent=2)+"\n",encoding="utf8")
        assert metrics["exit_code"]==0,f"Rust-only {step} failed"
        raw=json.loads(target.read_text(encoding="utf8"))
        if step=="correct":assert raw["events"][0]["status"]=="success" and raw["events"][0]["revision"]==1
        if step=="correction_publish":
            revised=partition_entry(read_manifest(root),key)
            assert generation_fingerprint(root,revised["files"])==expected
            results["corrected_files"]=len(revised["files"]);results["corrected_bytes"]=sum(f["size_bytes"] for f in revised["files"])
        if step=="prune":assert raw["evicted_hot_rows"]==1
        if step=="verify":assert raw["state"]=="verified" and raw["rows"]==initial["row_count"]
        print(f"Rust-only 1 GiB {step}: {metrics['wall_seconds']:.2f}s, peak {(metrics['peak_working_set_bytes'] or 0)/2**20:.1f} MiB",flush=True)
    after,_=stage_state(stage);assert state==after
    results.update(status="passed",stage_state=after,expected_fingerprint=expected)
    evidence_path.write_text(json.dumps(results,indent=2)+"\n",encoding="utf8")
    print(f"Rust-only 1 GiB full workflow exact parity with source stage passed: {initial['row_count']:,} real candles",flush=True)


def run_real_append(stage, output, binary, key, memory, threads):
    """Hold back the last real candle time, then append its active markets.

    The existing generation is a filtered copy of the real month, and the
    appended candles use unmodified historical OHLCV. Only live-format close
    precision/revision differs. The real stage stays read-only.
    """
    began=time.perf_counter();before,report=stage_state(stage)
    part=Partition(*key);case=output/("-".join(map(str,key))+"-tail-append");case.mkdir(parents=True,exist_ok=False)
    source=next(p for p in report["partitions"] if tuple(p["partition"])==tuple(key));files=source["verified_files"]
    tail_us=max(f["max_open_us"] for f in files);assert tail_us%1000==0;tail_ms=tail_us//1000;end=next_candle_open_ms(tail_ms,part.interval)
    config_path=config_file(case,key,memory,threads);roots={lang:case/lang for lang in ("python","rust")}
    cfg=load_config(config_path,data_directory=roots["python"]);now=end+cfg.settlement_delay_seconds*1000+1
    assert now<part.due_ms(cfg),"tail fixture must be before monthly compaction due time"
    trimmed=case/"trimmed-baseline";trimmed.mkdir();generation=uuid.uuid4().hex;trimmed_files=[];tail=[];trimmed_count=0
    for index,f in enumerate(files):
        relative=str(part.relative_file(generation,index));path=trimmed/relative;path.parent.mkdir(parents=True,exist_ok=True)
        n=0;min_us=None;max_us=None
        with pq.ParquetFile(managed(stage,f["path"],"futures/")) as reader, pq.ParquetWriter(path,PRICE_SCHEMA,compression="zstd",compression_level=cfg.compression_level) as writer:
            for batch in reader.iter_batches(batch_size=cfg.row_group_rows):
                timestamps=batch.column(1);mask=pc.equal(timestamps,pa.scalar(tail_us,type=PRICE_SCHEMA[1].type));hits=pc.sum(mask).as_py() or 0
                if hits:tail.extend(batch.filter(mask).to_pylist())
                keep=batch.filter(pc.invert(mask))
                if keep.num_rows:
                    stamp=pc.min_max(pc.cast(keep.column(1),pa.int64())).as_py()
                    min_us=stamp["min"] if min_us is None else min(min_us,stamp["min"]);max_us=stamp["max"] if max_us is None else max(max_us,stamp["max"])
                    writer.write_batch(keep,row_group_size=cfg.row_group_rows);n+=keep.num_rows
        if n:trimmed_files.append(dict(path=relative,size_bytes=path.stat().st_size,sha256=sha256_file(path),row_count=n,min_open_us=min_us,max_open_us=max_us));trimmed_count+=n
    assert trimmed_count+len(tail)==source["verified_rows"] and tail and trimmed_count
    baseline,markets,seed_seconds=seed(stage,case,roots,binary,config_path,part,now,
        baseline_override=dict(row_count=trimmed_count,files=trimmed_files,generation=generation),file_root=trimmed,coverage_ceiling=tail_ms)
    active={(m["native_id"],m["lifecycle"]):m for m in markets if m["ended_ms"] is None};jobs=[];expected=[]
    for row in sorted(tail,key=lambda r:(r["Symbol"],r["Instrument id"],r["Lifecycle"])):
        m=active.get((row["Instrument id"],row["Lifecycle"]))
        if not m or m["symbol"]!=row["Symbol"] or (m["listing_ms"] is not None and tail_ms<floor_to_candle_boundary(part.interval,m["listing_ms"])):continue
        jobs.append(dict(market_id=m["id"],symbol=m["symbol"],open_ms=tail_ms,end_ms=end,open=row["Open"],high=row["High"],low=row["Low"],close=row["Close"],volume=row["Volume"]))
        expected.append({**row,"Close time":datetime.fromtimestamp((end-1)/1000,timezone.utc),"Revision":len(jobs)})
    assert jobs;print(f"Append fixture: {trimmed_count:,} copied baseline rows, {len(tail):,} real tail candidates, {len(jobs):,} eligible active tail candles",flush=True)
    tail_jobs=case/"tail-jobs.json";tail_jobs.write_text(json.dumps(jobs,indent=2)+"\n",encoding="utf8")
    replay=case/"tail-replay.json";replay.write_text(json.dumps({"steps":[{"op":"candle","exchange":part.exchange,"symbol":c["symbol"],"interval":part.interval,"start_ms":tail_ms,"end_ms":end,"now_ms":now,"kind":"live","payload":payload(part.exchange,part.interval,c)} for c in jobs]},indent=2)+"\n",encoding="utf8")
    expected_root=case/"expected-tail";relative=str(part.relative_file(uuid.uuid4().hex,0));expected_path=expected_root/relative;expected_path.parent.mkdir(parents=True,exist_ok=True)
    pq.write_table(pa.Table.from_pylist(expected,schema=PRICE_SCHEMA),expected_path,compression="zstd",compression_level=cfg.compression_level)
    expected_fp=generation_fingerprint(expected_root,[dict(path=relative,row_count=len(jobs),size_bytes=expected_path.stat().st_size,sha256=sha256_file(expected_path))])
    evidence=dict(status="running",partition=list(key),real_source_rows=source["verified_rows"],baseline_rows=trimmed_count,staged_tail_rows=len(tail),appended_rows=len(jobs),archive_memory_mib=memory,python_archive_threads=threads,setup_seconds=time.perf_counter()-began,metrics={},outputs={})
    path=case/"evidence.json"
    for step in ("ingest_tail","publish_tail","verify"):
        evidence["metrics"][step]={}
        for lang in ("rust","python"):
            print(f"  {lang} {step} starting",flush=True)
            if lang=="python":
                command=[sys.executable,__file__,"--worker",{"ingest_tail":"append","publish_tail":"publish","verify":"verify"}[step],"--config",config_path,"--root",roots[lang],"--now-ms",now]
                if step=="ingest_tail":command += ["--correction",tail_jobs]
            else:
                sub={"ingest_tail":["replay","--fixture",replay],"publish_tail":["publish","--now-ms",now],"verify":["verify-snapshot"]}[step]
                command=[binary,"--config",config_path,"--data-directory",roots[lang],*sub]
            result_file=case/f"{lang}-{step}.json";metrics=measured(command,result_file,check=False);evidence["metrics"][step][lang]=metrics;path.write_text(json.dumps(evidence,indent=2)+"\n",encoding="utf8");assert metrics["exit_code"]==0
            raw=json.loads(result_file.read_text(encoding="utf8"));
            if step=="ingest_tail":assert (raw["revision"]==len(jobs) if lang=="python" else len(raw["events"])==len(jobs) and all(e["status"]=="success" for e in raw["events"]))
            if step=="verify":assert raw["rows"]==trimmed_count+len(jobs)
            print(f"  {lang} {step}: {metrics['wall_seconds']:.2f}s, peak {(metrics['peak_working_set_bytes'] or 0)/2**20:.1f} MiB",flush=True)
    manifests={lang:read_manifest(root) for lang,root in roots.items()};assert normalized(manifests["python"])==normalized(manifests["rust"])
    for lang,root in roots.items():
        p=partition_entry(manifests[lang],key);assert not p["compacted"] and p["row_count"]==trimmed_count+len(jobs);assert p["files"][:len(trimmed_files)]==trimmed_files,"old immutable files must not be rewritten"
        new=p["files"][len(trimmed_files):];assert generation_fingerprint(root,new)==expected_fp
        for f in trimmed_files:assert sha256_file(root/f["path"])==f["sha256"]
        evidence["outputs"][lang]=dict(unchanged_files=len(trimmed_files),new_files=len(new),new_bytes=sum(f["size_bytes"] for f in new))
    after,_=stage_state(stage);assert before==after;evidence.update(status="passed",stage_state=after,expected_tail_fingerprint=expected_fp)
    path.write_text(json.dumps(evidence,indent=2)+"\n",encoding="utf8");print(f"Real-tail append parity passed: {len(jobs):,} actual candles, baseline files unchanged. Evidence: {path}",flush=True)


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--stage",type=Path)
    p.add_argument("--binary",type=Path)
    p.add_argument("--output",type=Path)
    p.add_argument("--memory-mib",type=int,default=1024)
    p.add_argument("--threads",type=int,default=2)
    p.add_argument("--case",action="append",help="optional exchange/interval/year/month; default largest representative per exchange")
    p.add_argument("--resume-rust-only",type=Path,help="finish an isolated 1 GiB case after a recorded Python OOM")
    p.add_argument("--append-case",help="hold back the final real timestamp and benchmark an incremental tail append: exchange/interval/year/month")
    p.add_argument("--worker",choices=("publish","correct","append","prune","verify"),help=argparse.SUPPRESS)
    p.add_argument("--config",type=Path,help=argparse.SUPPRESS)
    p.add_argument("--root",type=Path,help=argparse.SUPPRESS)
    p.add_argument("--now-ms",type=int,help=argparse.SUPPRESS)
    p.add_argument("--correction",type=Path,help=argparse.SUPPRESS)
    args=p.parse_args()
    if args.worker:
        return worker(args)
    if args.resume_rust_only:
        if not args.stage or not args.binary:p.error("--stage and --binary required for Rust-only continuation")
        return resume_rust_only(args.stage.resolve(strict=True),args.resume_rust_only.resolve(strict=True),args.binary.resolve(strict=True))
    if not all([args.stage,args.binary,args.output]):p.error("--stage, --binary and --output required")
    stage=args.stage.resolve(strict=True);binary=args.binary.resolve(strict=True);output=args.output.resolve()
    assert not output.is_relative_to(stage) and not stage.is_relative_to(output),"benchmark root must be separate from stage"
    output.mkdir(parents=True,exist_ok=False)
    if args.append_case:
        key=tuple([*args.append_case.split("/")[:2],*map(int,args.append_case.split("/")[2:])])
        return run_real_append(stage,output,binary,key,args.memory_mib,args.threads)
    before, report=stage_state(stage)
    if args.case:
        keys=[tuple([*v.split("/")[:2], *map(int,v.split("/")[2:])]) for v in args.case]
    else:
        keys=[]
        for e,i in (("bybit","4h"),("bitget","4h"),("hyperliquid","5m"),("mexc","5m")):
            entry=max((p for p in report["partitions"] if p["partition"][:2]==[e,i]),key=lambda p:p["verified_rows"])
            keys.append(tuple(entry["partition"]))
    report_out=dict(status="running",stage=str(stage),platform=platform.platform(),python=sys.version,pyarrow=pa.__version__,duckdb=duckdb.__version__,
                    logical_processors=os.cpu_count(),archive_memory_mib=args.memory_mib,python_archive_threads=args.threads,
                    notes="Sequential child wall/CPU/peak working set; OS cache is not forcibly cleared; no network or source reads; Rust release binary.",cases=[])
    (output/"summary.json").write_text(json.dumps(report_out,indent=2)+"\n",encoding="utf8")
    try:
        for index,key in enumerate(keys):
            result=run_case(stage,output,binary,key,args.memory_mib,args.threads,["python","rust"] if index%2==0 else ["rust","python"])
            report_out["cases"].append(result)
            (output/"summary.json").write_text(json.dumps(report_out,indent=2)+"\n",encoding="utf8")
    except Exception as exc:
        after,_=stage_state(stage)
        report_out.update(status="failed",error=str(exc),stage_state=after,stage_unchanged=after==before)
        (output/"summary.json").write_text(json.dumps(report_out,indent=2)+"\n",encoding="utf8")
        raise
    after,_=stage_state(stage);assert before==after,"stage changed during benchmarking"
    report_out.update(status="passed",stage_state=after)
    (output/"summary.json").write_text(json.dumps(report_out,indent=2)+"\n",encoding="utf8")
    print(f"\nProduction benchmark passed: {len(report_out['cases'])} actual partitions, {sum(c['row_count'] for c in report_out['cases']):,} canonical candles. Evidence: {output/ 'summary.json'}",flush=True)


if __name__=="__main__":
    main()
