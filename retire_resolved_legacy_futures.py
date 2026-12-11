"""Prepare and record permanent retirement of the resolved legacy/futures tree.

Deletion is deliberately a separate, explicitly scoped PowerShell operation.
This tool verifies the active manifest, unchanged raw source fingerprints and
all retired file hashes, preserves historical catalog statistics, and verifies
the entire active archive after retirement.
"""
import argparse
from collections import Counter, defaultdict
from datetime import datetime, timezone
import json
from pathlib import Path
import uuid

import pyarrow.compute as pc
import pyarrow.parquet as pq

from pc_futures_history import DEFAULT_BASELINE,DEFAULT_CATALOG,REPO,pc_snapshots,active_snapshot_summary,retired_preservation_record
from collector_archive import ArchivePublisher,PreparedPublication
from collector_archive_common import atomic_write,json_bytes,sha256_file,safe_legacy_file
from collector_migration import fingerprint
from collector_state import Registry,latest_refresh_due_ms
from collector_config import load_config
from download_price_history import manifest_files,safe_destination
from futures_common import interprocess_file_lock,utc_now_ms


def verify_sources(root):
    inventory=json.loads((root/"metadata/migration_inventory.json").read_bytes());source=Path(inventory["source_root"])
    count=0;wals=0
    for d in inventory["datasets"]:
        for entry in d["files"]:
            path=source/entry["path"]
            if not path.is_file() or fingerprint(path)!=entry["fingerprint"]:
                raise ValueError(f"Original raw source differs: {path}")
            count+=1;wals+=int(entry["fingerprint"].get("wal") is not None)
    if count!=43 or wals!=4:raise ValueError("Unexpected raw source inventory")
    return str(source),count,wals


def historical_stats(root,base):
    stats=defaultdict(lambda:{"rows_by_symbol":Counter(),"first_open_utc":None,"last_open_utc":None,"row_count":0})
    for p in base["legacy_preservation"]["partitions"]:
        s=stats[f"{p['exchange']}/{p['interval']}"]
        for f in p["files"]:
            path=safe_legacy_file(root,f["path"])
            with pq.ParquetFile(path) as pf:
                if pf.metadata.num_rows!=f["row_count"]:raise ValueError("Frozen legacy file row count differs")
                for batch in pf.iter_batches(batch_size=65536,columns=["Symbol","Open time"]):
                    if not batch.num_rows:continue
                    bounds=pc.min_max(batch.column("Open time")).as_py();lo,hi=bounds["min"].isoformat(),bounds["max"].isoformat()
                    s["first_open_utc"]=min(s["first_open_utc"],lo) if s["first_open_utc"] else lo
                    s["last_open_utc"]=max(s["last_open_utc"],hi) if s["last_open_utc"] else hi
                    s["rows_by_symbol"].update({x["values"]:x["counts"] for x in pc.value_counts(batch.column("Symbol")).to_pylist()})
                    s["row_count"]+=batch.num_rows
    if sum(s["row_count"] for s in stats.values())!=base["legacy_preservation"]["preserved_rows"]:
        raise ValueError("Frozen historical statistics differ from source migration")
    return dict(stats)


def assert_active_empty(root,active):
    section=active["legacy_preservation"]
    if section["preserved_rows"]!=0 or section["partitions"] or section["discarded_rows"]!=section["source_rows"]-section["verified_rows_at_migration"]:
        raise ValueError("Active legacy candle data is not fully resolved")
    files=manifest_files(active)
    if any(f["path"].startswith("legacy/futures/") for f in files):raise ValueError("Active manifest still references deletion target")
    for f in files:
        path=safe_destination(root,f["path"])
        if not path.is_file() or path.stat().st_size!=f["size_bytes"]:
            raise ValueError(f"Active archive file missing or changed: {path}")
    return files


def prepare(root,out):
    active,base,_=pc_snapshots(root);active_files=assert_active_empty(root,active)
    raw,raw_count,wals=verify_sources(root)
    target=(root/"legacy/futures").resolve()
    if target!=root.resolve()/"legacy/futures" or not target.is_dir():raise ValueError("Unexpected retirement target")
    known={}
    for snap in (root/"metadata/snapshots").glob("*.json"):
        m=json.loads(snap.read_bytes())
        for f in manifest_files(m):
            if f["path"].startswith("legacy/futures/"):
                if f["path"] in known and known[f["path"]]["sha256"]!=f["sha256"]:raise ValueError("Conflicting historical file hashes")
                known[f["path"]]=f
    files=[]
    for path in sorted(target.rglob("*")):
        if path.is_symlink() or not path.resolve().is_relative_to(target):raise ValueError("Unsafe legacy path")
        if path.is_dir():continue
        if not path.is_file() or path.suffix!=".parquet":raise ValueError(f"Unexpected legacy folder member: {path}")
        relative=path.relative_to(root).as_posix();size=path.stat().st_size;sha=sha256_file(path)
        if relative in known and (sha,size)!=(known[relative]["sha256"],known[relative]["size_bytes"]):
            raise ValueError(f"Historic legacy file differs from recorded fingerprint: {path}")
        files.append({"path":relative,"size_bytes":size,"sha256":sha,"referenced_by_historical_snapshot":relative in known})
    if len(files)!=799 or not all(f["referenced_by_historical_snapshot"] for f in files):
        raise ValueError("Unexpected physical legacy file inventory")
    if set(f["path"] for f in files)!=set(known):raise ValueError("Some historical legacy generations are missing before retirement")
    stats=historical_stats(root,base)
    plan={"retired_path":"legacy/futures","absolute_target":str(target),"prior_snapshot_id":active["snapshot_id"],
        "baseline_snapshot_id":base["snapshot_id"],"prior_manifest_sha256":sha256_file(root/"metadata/published_manifest.json"),
        "active_file_count":len(active_files),"active_file_bytes":sum(f["size_bytes"] for f in active_files),
        "active_canonical_rows":sum(p["row_count"] for p in active["partitions"]),"historical_preserved_rows":base["legacy_preservation"]["preserved_rows"],
        "source_root":raw,"source_files_verified":raw_count,"source_wals_verified":wals,"deleted_file_count":len(files),
        "deleted_bytes":sum(f["size_bytes"] for f in files),"historical_preservation_statistics":stats,"files":files,
        "permanently_deleted":False}
    atomic_write(out/"plan.json",json_bytes(plan))
    print(f"Prepared {len(files)} legacy files ({plan['deleted_bytes']:,} bytes); active refs: 0; all {raw_count} raw files unchanged",flush=True)


def commit(config,out,inventory):
    root=config.data_directory;plan=json.loads((out/"plan.json").read_bytes())
    if (root/"legacy/futures").exists():raise ValueError("Retirement target still exists; no deletion will be recorded")
    if verify_sources(root)!=(plan["source_root"],plan["source_files_verified"],plan["source_wals_verified"]):
        raise ValueError("Raw source inventory changed")
    with interprocess_file_lock(config.state_path.with_suffix(".writer.lock"),timeout_seconds=0):
        with Registry(config.state_path) as reg:
            pub=ArchivePublisher(config,reg);pub.recover();active,base,_=pc_snapshots(root);files=assert_active_empty(root,active)
            committed=retired_preservation_record(root,active,base["snapshot_id"])
            if committed:
                result=committed
            else:
                if active["snapshot_id"]!=plan["prior_snapshot_id"] or sha256_file(root/"metadata/published_manifest.json")!=plan["prior_manifest_sha256"] or len(files)!=plan["active_file_count"]:
                    raise ValueError("Active archive changed between preparation and deletion")
                result={**plan,"permanently_deleted":True,"deleted_utc":datetime.now(timezone.utc).isoformat(),
                    "warning":"Frozen legacy Parquet files no longer exist; original raw DuckDB sources and historical statistics are retained. Older legacy-bearing snapshots cannot be independently checked without regenerating their lost files."}
                relative=f"legacy/metadata/retired-legacy-futures-{base['snapshot_id']}.json";path=safe_legacy_file(root,relative)
                content=json_bytes(result)
                if path.exists() and path.read_bytes()!=content:raise ValueError("Existing retirement receipt differs")
                if not path.exists():atomic_write(path,content)
                now=utc_now_ms();manifest=json.loads(json.dumps(active));manifest.update(snapshot_id=uuid.uuid4().hex,created_ms=now)
                manifest["legacy_preservation"]["metadata_files"].append({"path":relative,"sha256":sha256_file(path),"size_bytes":len(content)})
                manifest_files(manifest)
                due=latest_refresh_due_ms(now,config.timezone,config.daily_publication_time)
                new=pub.commit(PreparedPublication(active["snapshot_id"],manifest,due,()))
                if new["partitions"]!=active["partitions"] or new["high_water_revision"]!=active["high_water_revision"]:
                    raise ValueError("Canonical data unexpectedly changed")
                active=new
            print("Verifying all active Parquet and metadata SHA-256 hashes after deletion...",flush=True)
            verified=pub.verify_current()
            if verified!=active:raise ValueError("Active archive changed during verification")
    info=active_snapshot_summary(active);active_files=manifest_files(active)
    summary={k:result[k] for k in ("baseline_snapshot_id","retired_path","deleted_file_count","deleted_bytes","permanently_deleted","source_root","source_files_verified","source_wals_verified")}
    summary.update(active_snapshot_id=active["snapshot_id"],active_canonical_rows=sum(info["rows_by_dataset"].values()),
        active_file_count=len(active_files),active_full_hash_verified=True,active_legacy_rows=0)
    atomic_write(out/"retirement-result.json",json_bytes(summary))
    path=inventory/"catalog.json";doc=json.loads(path.read_bytes());doc["active_pc_snapshot"]=info
    doc["legacy_futures_retirement"]=summary;atomic_write(path,json_bytes(doc))
    md=inventory/"CATALOG.md";previous=md.read_text(encoding="utf-8").split("\n## Permanent legacy/futures retirement\n",1)[0].rstrip()
    atomic_write(md,(previous+f"\n\n## Permanent legacy/futures retirement\n\nThe resolved `legacy/futures` directory was permanently deleted with user approval. "
        f"{summary['deleted_file_count']} files ({summary['deleted_bytes']:,} bytes) were retired. "
        f"Current snapshot `{active['snapshot_id']}` has {summary['active_canonical_rows']:,} canonical candles and zero active legacy candles. "
        "All active file hashes were verified after deletion. Original raw DuckDB files and WAL fingerprints still match the migration inventory; "
        "the legacy portions of older frozen manifests are no longer directly reproducible without regenerating the Parquet. Historical source statistics are pinned in the retirement receipt.\n").encode())
    print(json.dumps(summary),flush=True)


def main():
    parser=argparse.ArgumentParser(description=__doc__);mode=parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--prepare",action="store_true");mode.add_argument("--record-and-verify",action="store_true")
    parser.add_argument("--baseline",type=Path,default=DEFAULT_BASELINE);parser.add_argument("--inventory",type=Path,default=DEFAULT_CATALOG)
    args=parser.parse_args();root=args.baseline.resolve();out=args.inventory/"legacy-futures-retirement";out.mkdir(parents=True,exist_ok=True)
    if args.prepare:prepare(root,out)
    else:commit(load_config(REPO/"data/migration-verification.toml",data_directory=root),out,args.inventory)


if __name__=="__main__":main()
