"""Read-only Python/Rust parity of the real staged Parquet dataset.

This is not source-to-archive migration verification. No source DuckDB is
opened, no activation or database write occurs, and all evidence is external
to the migration root. Both readers independently check every file and
fingerprint decoded column values, including null masks and string lengths.
"""
import argparse
import ctypes
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import subprocess
import sys
import time

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

CRATE = Path(__file__).resolve().parents[1]
REPO = CRATE.parents[1]
sys.path.insert(0, str(REPO / "get_futures_data"))
from collector_archive_common import PRICE_SCHEMA, PRESERVATION_SCHEMA
from collector_state import Registry


def sha256_file(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def managed(root, relative, prefix):
    path = PurePosixPath(relative)
    if not relative.startswith(prefix) or "\\" in relative or ":" in relative or path.is_absolute() or ".." in path.parts:
        raise ValueError(f"unsafe report path: {relative}")
    resolved = (root / Path(*path.parts)).resolve(strict=True)
    if not resolved.is_relative_to(root):
        raise ValueError(f"managed path escapes stage: {relative}")
    return resolved


def file_fingerprint(path, schema, row_count):
    """Hash each ordered, typed column separately, independent of batching."""
    digests = [(hashlib.sha256(), hashlib.sha256() if pa.types.is_string(f.type) else None,
                hashlib.sha256() if f.nullable else None) for f in schema]
    total = 0
    with pq.ParquetFile(path) as reader:
        assert reader.schema_arrow == schema, f"schema mismatch: {path}"
        assert reader.metadata.num_rows == row_count, f"footer count mismatch: {path}"
        for batch in reader.iter_batches(batch_size=122880):
            total += batch.num_rows
            for field, array, (values, lengths, validity) in zip(schema, batch.columns, digests):
                if validity is not None:
                    validity.update(array.is_valid().to_numpy(zero_copy_only=False).astype(np.uint8, copy=False))
                else:
                    assert array.null_count == 0, f"unexpected nulls: {path}/{field.name}"
                if lengths is not None:
                    assert array.null_count == 0
                    _, offsets, data = array.buffers()
                    offsets = np.frombuffer(offsets, dtype="<i4", count=len(array)+1, offset=array.offset*4)
                    lengths.update(np.diff(offsets).astype("<u4", copy=False))
                    values.update(memoryview(data)[int(offsets[0]):int(offsets[-1])])
                else:
                    if array.null_count:
                        assert pa.types.is_float64(field.type)
                        array = array.fill_null(0.0)
                    values.update(memoryview(array.buffers()[1])[array.offset*8:(array.offset+len(array))*8])
    assert total == row_count, f"decoded count mismatch: {path}"
    columns = []
    for field, (v, lengths, validity) in zip(schema, digests):
        col = {"name": field.name, "values_sha256": v.hexdigest()}
        if lengths is not None:
            col["lengths_sha256"] = lengths.hexdigest()
        if validity is not None:
            col["validity_sha256"] = validity.hexdigest()
        columns.append(col)
    return {"row_count": total, "columns": columns}


def stage_state(root):
    """Small catalog/report check; intentionally no raw legacy source read."""
    path = root / "metadata/migration_report.json"
    report = json.loads(path.read_bytes())
    with Registry(root / "metadata/state.sqlite", read_only=True) as reg:
        state = dict(reg.db.execute("SELECT status,complete_selection,verified_ms,baseline_snapshot_id FROM migration_state").fetchone())
        state["dataset_count"] = reg.db.execute("SELECT count(*) FROM migration_datasets").fetchone()[0]
        state["partition_count"] = reg.db.execute("SELECT count(*) FROM migration_partitions").fetchone()[0]
        catalog = {(a["exchange"], a["interval"], a["year"], a["month"]): (a, p)
                   for a, p in ((json.loads(row[0]), json.loads(row[1])) for row in reg.db.execute(
                       "SELECT active_json,preservation_json FROM migration_partitions"))}
    assert state["status"] == report["status"] and state["partition_count"] == len(report["partitions"])
    assert state["dataset_count"] == len(report["datasets"])
    for p in report["partitions"]:
        a, b = catalog[tuple(p["partition"])]
        assert a["row_count"] == p["verified_rows"] and b["row_count"] == p["preserved_rows"]
        assert a["files"] == p["verified_files"] and b["files"] == p["preservation_files"]
    state.update(report_sha256=sha256_file(path), published_manifest=(root/"metadata/published_manifest.json").exists(),
                 rust_marker=(root/".rust-replay-v1").exists())
    return state, report


def python_fingerprint(root, dataset=None):
    start = time.perf_counter()
    state, report = stage_state(root)
    files, metadata, seen, datasets = [], [], set(), set()
    canonical, preserved, partition_count = 0, 0, 0
    for p in report["partitions"]:
        key = "/".join(p["partition"][:2])
        if dataset and key != dataset:
            continue
        datasets.add(key)
        partition_count += 1
        for kind, field, countfield, prefix, schema in (
            ("canonical", "verified_files", "verified_rows", "futures/", PRICE_SCHEMA),
            ("preserved", "preservation_files", "preserved_rows", "legacy/futures/", PRESERVATION_SCHEMA),
        ):
            rows = 0
            for f in p[field]:
                relative = f["path"]
                assert relative not in seen
                seen.add(relative)
                path = managed(root, relative, prefix)
                assert path.stat().st_size == f["size_bytes"]
                digest = sha256_file(path)
                assert digest == f["sha256"], f"file SHA mismatch: {relative}"
                fp = file_fingerprint(path, schema, f["row_count"])
                rows += f["row_count"]
                files.append(dict(path=relative, dataset=key, kind=kind, size_bytes=f["size_bytes"],
                                  sha256=digest, fingerprint=fp))
                if len(files) % 100 == 0:
                    print(f"Python fingerprint: {len(files)} price files, {canonical+preserved+rows:,} decoded rows", file=sys.stderr, flush=True)
            assert rows == p[countfield]
            if kind == "canonical":
                canonical += rows
            else:
                preserved += rows
    assert datasets
    if not dataset:
        assert (canonical, preserved, canonical+preserved) == (report["verified_rows"], report["preserved_rows"], report["source_rows"])
    for d in report["datasets"]:
        if dataset and d["key"] != dataset:
            continue
        for f in d["metadata_files"]:
            path = managed(root, f["path"], "legacy/metadata/")
            assert path.stat().st_size == f["size_bytes"] and sha256_file(path) == f["sha256"]
            metadata.append(f)
    for f in report["inventory"]["symbol_metadata"]:
        relative = "legacy/metadata/symbols/" + f["path"]
        path = managed(root, relative, "legacy/metadata/symbols/")
        size = path.stat().st_size
        assert size == f["fingerprint"]["file"]["size"]
        metadata.append(dict(path=relative, size_bytes=size, sha256=sha256_file(path)))
    return dict(migration_status=state["status"], datasets=sorted(datasets), partition_count=partition_count,
                canonical_rows=canonical, preserved_rows=preserved, files=files, metadata=metadata,
                elapsed_seconds=time.perf_counter()-start)


class ProcessMeter:
    """Measure child wall time and OS peak working set (not a hard RAM limit)."""
    def __init__(self, pid):
        self.pid, self.peak, self.cpu = pid, 0, None
        self.handle = None
        if os.name == "nt":
            from ctypes import wintypes
            self.kernel = ctypes.WinDLL("kernel32", use_last_error=True)
            self.psapi = ctypes.WinDLL("psapi", use_last_error=True)
            self.kernel.OpenProcess.argtypes = [wintypes.DWORD, wintypes.BOOL, wintypes.DWORD]
            self.kernel.OpenProcess.restype = wintypes.HANDLE
            self.kernel.CloseHandle.argtypes = [wintypes.HANDLE]
            self.kernel.GetProcessTimes.argtypes = [wintypes.HANDLE]+[ctypes.POINTER(wintypes.FILETIME)]*4
            self.psapi.GetProcessMemoryInfo.argtypes = [wintypes.HANDLE, ctypes.c_void_p, wintypes.DWORD]
            self.handle = self.kernel.OpenProcess(0x0400 | 0x0010, False, pid)
            class Counters(ctypes.Structure):
                _fields_ = [("cb", wintypes.DWORD), ("PageFaultCount", wintypes.DWORD)]+[(n, ctypes.c_size_t) for n in
                    ("PeakWorkingSetSize", "WorkingSetSize", "QuotaPeakPagedPoolUsage", "QuotaPagedPoolUsage",
                     "QuotaPeakNonPagedPoolUsage", "QuotaNonPagedPoolUsage", "PagefileUsage", "PeakPagefileUsage", "PrivateUsage")]
            self.Counters, self.wintypes = Counters, wintypes

    def sample(self):
        if self.handle:
            v = self.Counters()
            v.cb = ctypes.sizeof(v)
            if self.psapi.GetProcessMemoryInfo(self.handle, ctypes.byref(v), v.cb):
                self.peak = max(self.peak, v.PeakWorkingSetSize)
            times = [self.wintypes.FILETIME() for _ in range(4)]
            if self.kernel.GetProcessTimes(self.handle, *(ctypes.byref(t) for t in times)):
                self.cpu = sum((t.dwHighDateTime << 32) + t.dwLowDateTime for t in times[2:])/1e7
        elif os.name != "nt":
            try:
                status = Path(f"/proc/{self.pid}/status").read_text()
                for line in status.splitlines():
                    if line.startswith("VmHWM:"):
                        self.peak = max(self.peak, int(line.split()[1])*1024)
            except OSError:
                pass

    def finish(self):
        self.sample()
        if self.handle:
            self.kernel.CloseHandle(self.handle)
        return dict(peak_working_set_bytes=self.peak or None, cpu_seconds=self.cpu)


def measured(command, stdout_path, *, check=True):
    start = time.perf_counter()
    with stdout_path.open("w", encoding="utf8") as out:
        proc = subprocess.Popen([str(x) for x in command], stdout=out)
        meter = ProcessMeter(proc.pid)
        while proc.poll() is None:
            meter.sample()
            time.sleep(0.1)
        metrics = meter.finish()
    metrics["wall_seconds"] = time.perf_counter()-start
    metrics["exit_code"] = proc.returncode
    if proc.returncode and check:
        raise RuntimeError(f"process failed ({proc.returncode}): {command}")
    return metrics


def compare(left, right):
    for key in ("migration_status", "datasets", "partition_count", "canonical_rows", "preserved_rows"):
        assert left[key] == right[key], f"parity count mismatch: {key}"
    for kind in ("files", "metadata"):
        lmap, rmap = ({f["path"]: f for f in d[kind]} for d in (left, right))
        assert len(lmap) == len(left[kind]) and len(rmap) == len(right[kind]) and lmap.keys() == rmap.keys(), f"{kind} inventory mismatch"
        for path, value in lmap.items():
            if value != rmap[path]:
                raise AssertionError(f"independent decoded-data fingerprint differs: {path}\nPython: {value}\nRust: {rmap[path]}")


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--stage", type=Path, required=True)
    p.add_argument("--binary", type=Path)
    p.add_argument("--output", type=Path)
    p.add_argument("--dataset", help="optional single exchange/interval smoke test")
    p.add_argument("--python-fingerprint", action="store_true", help=argparse.SUPPRESS)
    args = p.parse_args()
    root = args.stage.resolve(strict=True)
    if args.python_fingerprint:
        print(json.dumps(python_fingerprint(root, args.dataset), separators=(",", ":")))
        return
    if args.binary is None or args.output is None:
        p.error("--binary and --output required")
    output = args.output.resolve()
    assert not output.is_relative_to(root) and not root.is_relative_to(output), "evidence directory must be separate"
    output.mkdir(parents=True, exist_ok=False)
    state_before, _ = stage_state(root)
    selection = ["--dataset", args.dataset] if args.dataset else []
    print("Starting independent Rust release reader", flush=True)
    rust = measured([args.binary.resolve(strict=True), "--config", REPO/"get_futures_data/collector.toml",
                     "--data-directory", root, "fingerprint-stage", *selection], output/"rust-fingerprints.json")
    print("Starting independent Python PyArrow reader", flush=True)
    python = measured([sys.executable, __file__, "--stage", root, "--python-fingerprint", *selection], output/"python-fingerprints.json")
    left, right = [json.loads((output/f"{name}-fingerprints.json").read_text(encoding="utf8")) for name in ("python", "rust")]
    compare(left, right)
    state_after, _ = stage_state(root)
    assert state_before == state_after, "stage state changed during read-only parity"
    result = dict(status="passed", stage=str(root), dataset_count=len(left["datasets"]), partition_count=left["partition_count"],
        canonical_rows=left["canonical_rows"], preserved_rows=left["preserved_rows"], price_files=len(left["files"]),
        metadata_files=len(left["metadata"]), price_file_bytes=sum(f["size_bytes"] for f in left["files"]),
        python=python, rust=rust, stage_state=state_after, scope="staged Parquet reader parity; not source migration verification")
    (output/"summary.json").write_text(json.dumps(result, indent=2)+"\n", encoding="utf8")
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
