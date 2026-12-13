"""Pull price-history files from the Linux VM configured in connect_vm.py.

Run from Windows with: python download_price_history.py
The default destination is data/data_vm within this repository (collector,
legacy and migration roots are never mirror destinations). Use --dry-run to inspect the remote inventory, --remote-dir to
override discovery, and --local-dir to choose a different mirror.

Ordinary mirror transfers use Python's standard library and the OpenSSH client.
The optional PC baseline integration also uses requirements-collector.txt.
The VM needs Python 3 and, for DuckDB snapshots only, its existing DuckDB
Python environment. A small helper is sent over SSH; nothing is installed.
"""

import argparse
import contextlib
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import re
import shlex
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import time
import uuid


CHUNK_SIZE = 1024 * 1024
MANIFEST_NAME = ".price-history-sync.json"
SNAPSHOT_CACHE_NAME = ".price-history-snapshot-cache.json"
PUBLISHED_MANIFEST = "metadata/published_manifest.json"
RETIREMENT_LOCK_NAME = ".snapshot-retirement.lock"
LOCK_NAME = ".price-history-sync.lock"
SKIP_DIRS = {"metadata", "staging", "tmp", "temp", "logs", "__pycache__"}
FILE_SUFFIXES = (".duckdb", ".parquet", ".csv", ".csv.gz")
PROTOCOL = 1
SNAPSHOT_ID = re.compile(r"[0-9a-f]{32}")

# These small bootstraps allow the same script to run on the VM without
# copying/installing it there. No contents of connect_vm.py are sent.
BOOTSTRAP = (
    "import sys; n=int(sys.stdin.buffer.readline()); "
    "source=sys.stdin.buffer.read(n); sys.argv=['price-history-helper','--remote-helper']; "
    "exec(compile(source,'<price-history-helper>','exec'),"
    "{'__name__':'__main__','_SCRIPT_SOURCE':source})"
)
WORKER_BOOTSTRAP = (
    "import sys; source=sys.stdin.buffer.read(); "
    "exec(compile(source,'<price-history-worker>','exec'),"
    "{'__name__':'__main__','_SCRIPT_SOURCE':source})"
)


def send_json(stream, payload):
    stream.write((json.dumps(payload, ensure_ascii=True) + "\n").encode("utf-8"))
    stream.flush()


def receive_json(stream):
    line = stream.readline()
    if not line:
        raise ConnectionError("SSH connection closed unexpectedly")
    try:
        return json.loads(line.decode("utf-8"))
    except (UnicodeError, json.JSONDecodeError) as exc:
        raise ConnectionError("VM returned an unexpected response; check its SSH/Python setup") from exc


def file_stat(path):
    """Return a fingerprint sensitive to replacement and ordinary edits."""
    s = path.stat()
    return {"size": s.st_size, "mtime_ns": s.st_mtime_ns, "inode": s.st_ino, "device": s.st_dev}


def source_fingerprint(path):
    result = {"file": file_stat(path)}
    if path.suffix.lower() == ".duckdb":
        wal = path.with_name(path.name + ".wal")
        try:
            result["wal"] = file_stat(wal)
        except FileNotFoundError:
            result["wal"] = None
    return result


def eligible_file(path):
    name = path.name.lower()
    return not name.startswith(".") and name.endswith(FILE_SUFFIXES)


def iter_price_files(root):
    for directory, dirs, files in os.walk(root, followlinks=False):
        base = Path(directory)
        # A committed or not-yet-activated collector subtree is never a
        # legacy recursive inventory (it contains obsolete/staged generations).
        if ((base / PUBLISHED_MANIFEST).is_file()
                or (base / "metadata/migration_inventory.json").is_file()
                or (base / "metadata/state.sqlite").is_file()):
            dirs.clear()
            continue
        dirs[:] = sorted(d for d in dirs if not d.startswith(".") and d.lower() not in SKIP_DIRS
                         and not (base / d).is_symlink())
        for name in sorted(files):
            path = base / name
            if eligible_file(path) and not path.is_symlink() and path.is_file():
                yield path


def find_data_root(requested):
    if requested:
        root = Path(requested).expanduser().resolve()
        if not root.is_dir():
            raise ValueError(f"Remote data directory does not exist: {root}")
        if root.name == "data" and root.parent.name == "Major_cex_price_extraction":
            raise ValueError("Choose data/collector or data/legacy-prices, not the repository's entire data directory")
        return root

    home = Path.home()
    candidates = [home / "Strategies/data", home / "AData/Strategies/data",
                  home / "Desktop/AData/Strategies/data", Path("/var/lib/futures-collector/data"),
                  Path("/var/lib/futures-collector")]
    # Never recursively inventory a repository's whole data/ directory:
    # migration stages, backups, test roots and Windows mirrors may coexist.
    def add_repo(repo):
        candidates.extend((repo / "data/collector", repo / "data/legacy-prices"))
    for repo in (home / "Major_cex_price_extraction", home / "AData/Major_cex_price_extraction",
                 home / "Desktop/AData/Major_cex_price_extraction"):
        add_repo(repo)
    # Look for the layout used by the existing Python collectors without
    # searching unrelated system locations or following links.
    for base, dirs, _ in os.walk(home, followlinks=False):
        base = Path(base)
        depth = len(base.relative_to(home).parts)
        dirs[:] = [d for d in dirs if not d.startswith(".") and d not in {"venv", "node_modules", "data"}
                   and not (base / d).is_symlink()]
        if base.name == "Major_cex_price_extraction":
            add_repo(base)
            dirs.clear()
        elif base.name == "Strategies":
            candidates.append(base / "data")
            dirs.clear()
        elif depth >= 4:
            dirs.clear()

    found = []
    for candidate in candidates:
        candidate = candidate.resolve()
        if (candidate not in found and candidate.is_dir()
                and ((candidate / PUBLISHED_MANIFEST).is_file()
                     or (candidate / "metadata/migration_inventory.json").is_file()
                     or (candidate / "metadata/state.sqlite").is_file()
                     or next(iter_price_files(candidate), None))):
            found.append(candidate)
    committed = [candidate for candidate in found if (candidate / PUBLISHED_MANIFEST).is_file()]
    if len(committed) == 1:
        return committed[0]
    if len(committed) > 1:
        raise ValueError("Multiple committed archives found; use --remote-dir: " + ", ".join(map(str, committed)))
    # Refuse to silently substitute legacy data for an unactivated collector.
    unpublished = [r for r in found if (r / "metadata/state.sqlite").is_file()
                   or (r / "metadata/migration_inventory.json").is_file()]
    if len(unpublished) == 1:
        return unpublished[0]
    if len(unpublished) > 1:
        raise ValueError("Multiple unpublished collector archives found; use --remote-dir explicitly")
    # A parent Rust data directory may contain the canonical data/ child.
    roots = [r for r in found if not any(r in other.parents for other in found)]
    if len(roots) == 1:
        return roots[0]
    if roots:
        raise ValueError("Multiple data directories found; use --remote-dir: " + ", ".join(map(str, roots)))
    raise ValueError("No price-history directory found. Specify --remote-dir /path/to/Major_cex_price_extraction/data/collector")


def file_sha256(path):
    digest = hashlib.sha256()
    with Path(path).open("rb") as stream:
        for block in iter(lambda: stream.read(CHUNK_SIZE), b""):
            digest.update(block)
    return digest.hexdigest()


def snapshot_relative(snapshot_id):
    if not isinstance(snapshot_id, str) or not SNAPSHOT_ID.fullmatch(snapshot_id):
        raise ValueError("Invalid committed snapshot ID")
    return f"metadata/snapshots/{snapshot_id}.json"


def manifest_files(manifest, *, include_preserved=True):
    """Validate the authoritative file set without requiring Parquet libraries."""
    if not isinstance(manifest, dict) or manifest.get("manifest_version") != 1:
        raise ValueError("Unsupported committed archive manifest")
    snapshot_relative(manifest.get("snapshot_id"))
    if any(type(manifest.get(key)) is not int or manifest[key] < 0
           for key in ("created_ms", "high_water_revision")):
        raise ValueError("Invalid committed snapshot metadata")
    paths, keys, result = set(), set(), []
    def add(info, prefix, *, parquet):
        path = info.get("path")
        if not isinstance(path, str):
            raise ValueError("Invalid committed file path")
        rel = PurePosixPath(path)
        if (rel.is_absolute() or ".." in rel.parts or rel.as_posix() != path or "\\" in path
                or ":" in path or not path.startswith(prefix)
                or (parquet and rel.suffix != ".parquet")
                or path.casefold() in paths):
            raise ValueError(f"Unsafe or duplicate committed file: {path}")
        if (type(info.get("size_bytes")) is not int or info["size_bytes"] < 0
                or not isinstance(info.get("sha256"), str)
                or not re.fullmatch(r"[0-9a-f]{64}", info["sha256"])):
            raise ValueError(f"Invalid file checksum/size: {path}")
        if parquet and (type(info.get("row_count")) is not int or info["row_count"] <= 0):
            raise ValueError(f"Invalid committed file row count: {path}")
        paths.add(path.casefold())
        result.append(info)
    def partition_rows(partition, prefix):
        key = tuple(partition.get(k) for k in ("exchange", "interval", "year", "month"))
        if (not isinstance(key[0], str) or not re.fullmatch(r"[a-z0-9_]+", key[0])
                or not isinstance(key[1], str) or not re.fullmatch(r"[1-9][0-9]*[mhdwM]", key[1])
                or type(key[2]) is not int or type(key[3]) is not int
                or not 1970 <= key[2] < 9999 or not 1 <= key[3] <= 12
                or not isinstance(partition.get("files"), list)
                or type(partition.get("row_count")) is not int or partition["row_count"] < 0):
            raise ValueError("Invalid committed partition")
        path_prefix = f"{prefix}{key[0]}/{key[1]}/year={key[2]:04d}/"
        if key[1] == "4h":
            path_prefix += f"month-{key[3]:02d}-"
        else:
            path_prefix += f"month={key[3]:02d}/"
        for info in partition["files"]:
            add(info, path_prefix, parquet=True)
        if sum(f["row_count"] for f in partition["files"]) != partition["row_count"]:
            raise ValueError("Committed partition row counts disagree")
        return key
    if not isinstance(manifest.get("partitions"), list):
        raise ValueError("Missing committed partition list")
    for partition in manifest["partitions"]:
        key = partition_rows(partition, "futures/")
        if key in keys or partition.get("coverage", {}).get("verified_rows") != partition["row_count"]:
            raise ValueError("Duplicate partition or invalid verified coverage")
        keys.add(key)
    if include_preserved and "legacy_preservation" in manifest:
        preservation = manifest["legacy_preservation"]
        if (preservation.get("format_version") != 1
                or not isinstance(preservation.get("partitions"), list)
                or not isinstance(preservation.get("metadata_files"), list)):
            raise ValueError("Invalid legacy preservation manifest")
        seen = set()
        for partition in preservation["partitions"]:
            key = partition_rows(partition, "legacy/futures/")
            if key in seen:
                raise ValueError("Duplicate preservation partition")
            seen.add(key)
        for info in preservation["metadata_files"]:
            add(info, "legacy/metadata/", parquet=False)
        discarded = preservation.get("discarded_rows", 0)
        if (type(discarded) is not int or discarded < 0
                or sum(p["row_count"] for p in preservation["partitions"]) != preservation.get("preserved_rows")
                or preservation.get("source_rows") !=
                 preservation.get("verified_rows_at_migration", -1) + preservation.get("preserved_rows", -1) + discarded):
            raise ValueError("Legacy preservation totals disagree")
    return result


def safe_remote_file(root, relative):
    rel = PurePosixPath(relative)
    if rel.is_absolute() or ".." in rel.parts or rel.as_posix() != relative or "\\" in relative:
        raise ValueError("Unsafe committed remote path")
    path = root.joinpath(*rel.parts)
    if path.resolve() != path or not path.is_file():
        raise ValueError(f"Committed remote file is unavailable: {relative}")
    return path


def _control_dir(root, relative):
    path = root.joinpath(*PurePosixPath(relative).parts)
    if not path.resolve().is_relative_to(root) or path.resolve() != path:
        raise ValueError("Unsafe archive control directory")
    path.mkdir(parents=True, exist_ok=True)
    return path


def request_remote_snapshot(root, timeout):
    """Use the collector's service-owned filesystem request protocol."""
    token = uuid.uuid4().hex
    try:
        requests_dir = _control_dir(root, "metadata/snapshot_requests")
        save_manifest(requests_dir / f"{token}.json",
                      {"request_version": 1, "request_id": token, "requested_ms": int(time.time()*1000)})
    except (OSError, ValueError) as exc:
        return None, f"snapshot request unavailable: {exc}"
    response_path = root / "metadata" / "snapshot_responses" / f"{token}.json"
    deadline = time.monotonic() + timeout
    while True:
        if response_path.is_file():
            try:
                response = json.loads(safe_remote_file(root, response_path.relative_to(root).as_posix()).read_bytes())
                if response.get("request_id") != token:
                    raise ValueError("snapshot response token mismatch")
                if response.get("status") != "published":
                    return None, response.get("reason", "collector could not publish")
                if response.get("manifest_path") != snapshot_relative(response.get("snapshot_id")):
                    raise ValueError("unexpected response manifest path")
                return response, None
            except (OSError, ValueError, TypeError) as exc:
                return None, f"invalid snapshot response: {exc}"
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return None, "snapshot request timed out"
        time.sleep(min(.25, remaining))


def _new_pin(root, snapshot_id):
    directory = _control_dir(root, "metadata/snapshot_pins")
    token = uuid.uuid4().hex
    path = directory / f"{token}.json"
    save_manifest(path, {"pin_version": 1, "pin_id": token, "snapshot_id": snapshot_id,
                         "created_ms": int(time.time()*1000)})
    return path


def release_remote_pin(root, pin):
    if pin is None:
        return
    # The same lock is used by any future managed retirement operation.
    # A crashed helper may leave a persistent pin; that is conservative.
    with local_lock(root / "metadata", lock_name=RETIREMENT_LOCK_NAME):
        pin.unlink(missing_ok=True)


def committed_listing(root, command):
    dry_run = bool(command.get("dry_run"))
    published_only = bool(command.get("published_only")) or dry_run
    requested_id = command.get("snapshot_id")
    if (not (root / PUBLISHED_MANIFEST).is_file()
            and (root / "metadata/migration_inventory.json").is_file()):
        raise RuntimeError("Historical migration root is not activated; refusing staged files")
    response, reason = (None, None) if published_only or requested_id else request_remote_snapshot(
        root, float(command.get("snapshot_timeout", 120)))
    mode = "fresh" if response else ("published_only" if published_only or requested_id else "stale")
    if not response and not requested_id and not (root / PUBLISHED_MANIFEST).is_file():
        raise RuntimeError(f"No committed snapshot is available: {reason or 'not yet published'}")
    lock = contextlib.nullcontext() if dry_run else local_lock(
        root / "metadata", lock_name=RETIREMENT_LOCK_NAME)
    with lock:
        if requested_id:
            manifest = json.loads(safe_remote_file(root, snapshot_relative(requested_id)).read_bytes())
            snapshot_id = requested_id
            if manifest.get("snapshot_id") != snapshot_id:
                raise RuntimeError("Requested immutable snapshot ID mismatch")
        elif response:
            snapshot_id = response["snapshot_id"]
            manifest = json.loads(safe_remote_file(root, snapshot_relative(snapshot_id)).read_bytes())
            if any(manifest.get(key) != response.get(key)
                   for key in ("snapshot_id", "created_ms", "high_water_revision")):
                raise RuntimeError("Collector response differs from immutable manifest")
        else:
            pointer = json.loads(safe_remote_file(root, PUBLISHED_MANIFEST).read_bytes())
            snapshot_id = pointer.get("snapshot_id")
            manifest = json.loads(safe_remote_file(root, snapshot_relative(snapshot_id)).read_bytes())
            if manifest != pointer:
                raise RuntimeError("Published pointer differs from its immutable snapshot")
        files = manifest_files(manifest)
        inventory = {}
        for info in files:
            path = safe_remote_file(root, info["path"])
            if path.stat().st_size != info["size_bytes"]:
                raise RuntimeError(f"Committed remote file size mismatch: {info['path']}")
            inventory[info["path"]] = path
        pin = None if dry_run else _new_pin(root, snapshot_id)
    return ({"ok": True, "root": str(root), "mode": "committed", "manifest": manifest,
             "snapshot_status": mode, "snapshot_reason": reason,
             "age_seconds": max(0, (time.time()*1000-manifest["created_ms"])/1000)},
            inventory, pin)


def find_duckdb_python(root, requested):
    """Find the VM's installed DuckDB environment without installing packages."""
    if requested:
        candidates = [str(Path(requested).expanduser()) if "/" in requested else requested]
    else:
        candidates = [sys.executable]
        for parent in (root, *root.parents, Path.home(), Path.home() / "AData"):
            for repo in (parent, parent / "Major_cex_price_extraction"):
                candidates.extend(str(repo / env / "bin/python") for env in (".venv", "venv"))
    for candidate in dict.fromkeys(candidates):
        executable = shutil.which(candidate)
        if not executable:
            continue
        try:
            result = subprocess.run([executable, "-B", "-c", "import duckdb"],
                                    stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=10)
        except (OSError, subprocess.TimeoutExpired):
            continue
        if result.returncode == 0:
            return executable
    raise RuntimeError("VM DuckDB Python package not found. Use --remote-python ~/path/to/.venv/bin/python")


def is_lock_error(exc):
    message = str(exc).lower()
    return any(fragment in message for fragment in (
        "could not set lock", "conflicting lock", "could not open file", "file is already open",
        "used by another process", "locked", "sharing violation",
    )) and not any(fragment in message for fragment in ("no such file", "permission denied", "not a valid duckdb"))


def snapshot_duckdb(source, target, busy_wait):
    """Copy a DB and its WAL under a native read-only DuckDB connection.

    The lock is released before the network transfer. If present, the copied
    WAL is checkpointed into the *temporary copy*; the source is never opened
    read-write. This avoids unusable DB/WAL pairs on the local PC.
    """
    import duckdb

    deadline = time.monotonic() + busy_wait
    while True:
        try:
            connection = duckdb.connect(str(source), read_only=True, config={"threads": 1})
            break
        except Exception as exc:
            if not is_lock_error(exc) or time.monotonic() >= deadline:
                raise RuntimeError(f"Cannot open DB safely (it may be busy): {exc}") from exc
            time.sleep(min(2, max(0, deadline - time.monotonic())))

    with connection:
        connection.execute("SELECT 1 FROM price_history LIMIT 1").fetchall()
        fingerprint = source_fingerprint(source)
        required = fingerprint["file"]["size"] + (fingerprint.get("wal") or {}).get("size", 0)
        if shutil.disk_usage(target.parent).free < required + 64 * 1024 * 1024:
            raise RuntimeError("Not enough free temporary space on the VM for a consistent DuckDB snapshot")
        shutil.copyfile(source, target)
        if fingerprint.get("wal") is not None:
            shutil.copyfile(source.with_name(source.name + ".wal"), target.with_name(target.name + ".wal"))
        if source_fingerprint(source) != fingerprint:
            raise RuntimeError("Source changed while creating snapshot; retry later")

    if fingerprint.get("wal") is not None:
        # Only the isolated temporary copy is writable.
        with duckdb.connect(str(target), config={"threads": 1}) as copied:
            copied.execute("CHECKPOINT")
            copied.execute("SELECT 1 FROM price_history LIMIT 1").fetchall()
    if target.with_name(target.name + ".wal").exists():
        raise RuntimeError("Snapshot still has a WAL; refusing to transfer an incomplete database")
    return fingerprint


def snapshot_worker(argv):
    try:
        source, target, wait = argv
        fp = snapshot_duckdb(Path(source), Path(target), float(wait))
        print(json.dumps({"ok": True, "fingerprint": fp}), flush=True)
        return 0
    except Exception as exc:
        print(json.dumps({"ok": False, "error": str(exc)}), flush=True)
        return 1


def make_snapshot(interpreter, source, target, busy_wait):
    code = globals().get("_SCRIPT_SOURCE")
    if code is None:
        code = Path(__file__).read_bytes()
    proc = subprocess.run([interpreter, "-B", "-c", WORKER_BOOTSTRAP, "--snapshot-worker",
                           str(source), str(target), str(busy_wait)], input=code,
                          stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    try:
        answer = json.loads(proc.stdout)
    except (ValueError, UnicodeError) as exc:
        raise RuntimeError("VM snapshot helper failed: " + proc.stderr.decode("utf-8", "replace")[-1000:]) from exc
    if proc.returncode or not answer.get("ok"):
        raise RuntimeError(answer.get("error", "VM snapshot failed"))
    return answer["fingerprint"]


def send_file(output, path, fingerprint, live_source=None):
    """Send exactly one length-framed file, followed by a hash and status."""
    try:
        f = path.open("rb")
        try:
            opened = os.fstat(f.fileno())
            size = opened.st_size
            if live_source is not None:
                opened_stat = {"size": size, "mtime_ns": opened.st_mtime_ns,
                               "inode": opened.st_ino, "device": opened.st_dev}
                if opened_stat != fingerprint["file"] or source_fingerprint(live_source) != fingerprint:
                    raise RuntimeError("File changed before transfer; retry later")
        except Exception:
            f.close()
            raise
    except (OSError, RuntimeError) as exc:
        # No binary data was sent, so this failure can be isolated to the file.
        send_json(output, {"ok": False, "error": str(exc)})
        return
    with f:
        send_json(output, {"ok": True, "size": size, "fingerprint": fingerprint})
        digest = hashlib.sha256()
        remaining = size
        while remaining:
            chunk = f.read(min(CHUNK_SIZE, remaining))
            if not chunk:
                raise ConnectionError("Remote file truncated during transfer")
            output.write(chunk)
            digest.update(chunk)
            remaining -= len(chunk)
        unchanged = True
        if live_source is not None:
            try:
                unchanged = source_fingerprint(live_source) == fingerprint
            except (OSError, RuntimeError):
                unchanged = False
        send_json(output, {"ok": unchanged, "sha256": digest.hexdigest(), "size": size,
                           "error": None if unchanged else "Remote file changed during transfer; retry later"})


def pc_aliases(root, receipt):
    """Map provider IDs only when both catalogs identify the same listing."""
    listings = {(s["exchange"], s["symbol"]): s["listing_ms"] for s in receipt["series"]
                if s["listing_ms"] is not None}
    with contextlib.closing(sqlite3.connect(
            (root / "metadata/state.sqlite").as_uri() + "?mode=ro", uri=True)) as db:
        markets = db.execute("""SELECT exchange,symbol,native_id,listing_ms FROM markets m
            WHERE lifecycle=1 AND native_id<>symbol AND listing_ms IS NOT NULL
            AND NOT EXISTS (SELECT 1 FROM markets other WHERE other.exchange=m.exchange
                            AND other.symbol=m.symbol AND other.id<>m.id)""")
        return [[ex, sym, native] for ex, sym, native, listing in markets
                if listings.get((ex, sym)) == listing]


def remote_helper():
    """VM side: only transfer the selected legacy inventory or pinned snapshot."""
    incoming, out = sys.stdin.buffer, sys.stdout.buffer
    root = None
    inventory = {}
    expected = {}
    pin = None
    interpreter = None
    remote_python = None
    busy_wait = 0
    send_json(out, {"ok": True, "protocol": PROTOCOL})
    try:
        for raw in incoming:
            try:
                command = json.loads(raw)
                operation = command.get("op")
                if operation == "quit":
                    return 0
                if operation == "pc_history":
                    if pin is None or not (root / "metadata/state.sqlite").is_file():
                        raise ValueError("PC coverage requires a pinned collector archive")
                    receipt = command["receipt"]
                    snapshot_relative(receipt["baseline"])
                    aliases = pc_aliases(root, receipt)
                    path = safe_destination(root, "metadata/pc-history.json")
                    with local_lock(path.parent, lock_name=".pc-history.lock"):
                        existing = json.loads(path.read_bytes()) if path.exists() else None
                        if existing is not None and existing != receipt:
                            raise ValueError("A different PC baseline is already registered on the VM")
                        if existing is None:
                            save_manifest(path, receipt)
                    send_json(out, {"ok": True, "baseline": receipt["baseline"], "aliases": aliases})
                    continue
                if operation == "list":
                    if pin is not None:
                        release_remote_pin(root, pin)
                        pin = None
                    root = find_data_root(command.get("remote_dir"))
                    remote_python = command.get("remote_python")
                    busy_wait = float(command.get("busy_wait", 0))
                    interpreter = None
                    inventory, expected = {}, {}
                    if ((root / PUBLISHED_MANIFEST).is_file()
                            or (root / "metadata/state.sqlite").is_file()
                            or (root / "metadata/migration_inventory.json").is_file()):
                        listing, inventory, pin = committed_listing(root, command)
                        expected = {f["path"]: f for f in manifest_files(listing["manifest"])}
                        send_json(out, listing)
                        continue
                    if command.get("snapshot_id"):
                        raise ValueError("Requested immutable snapshot but remote directory is legacy-only")
                    files, warnings = [], []
                    for path in iter_price_files(root):
                        relative = path.relative_to(root).as_posix()
                        try:
                            stamp = source_fingerprint(path)
                        except OSError as exc:
                            warnings.append(f"{relative}: {exc}")
                            continue
                        inventory[relative] = path
                        files.append({"path": relative, "fingerprint": stamp})
                    send_json(out, {"ok": True, "root": str(root), "files": files, "warnings": warnings,
                                    "mode": "legacy"})
                    continue
                if operation != "get" or root is None or command.get("path") not in inventory:
                    raise ValueError("Invalid file request; refresh the remote inventory")
                relative = command["path"]
                path = inventory[relative]
                if path.is_symlink() or path.resolve() != path or not path.is_file():
                    raise ValueError("Source is no longer a regular file within the data directory")
                if relative in expected and path.stat().st_size != expected[relative]["size_bytes"]:
                    raise ValueError("Committed source changed after snapshot selection")
                if path.suffix.lower() == ".duckdb":
                    if interpreter is None:
                        interpreter = find_duckdb_python(root, remote_python)
                    with tempfile.TemporaryDirectory(prefix="price-history-snapshot-") as scratch:
                        target = Path(scratch) / "snapshot.duckdb"
                        stamp = make_snapshot(interpreter, path, target, busy_wait)
                        try:
                            send_file(out, target, stamp)
                        except Exception:
                            return 1
                else:
                    stamp = source_fingerprint(path)
                    try:
                        send_file(out, path, stamp, live_source=path)
                    except Exception:
                        return 1
            except Exception as exc:
                send_json(out, {"ok": False, "error": str(exc)})
    finally:
        if pin is not None:
            try:
                release_remote_pin(root, pin)
            except (OSError, RuntimeError):
                # Retaining an orphan pin is safer than retiring its files.
                pass
    return 0

def safe_destination(root, remote_path):
    """Reject traversal, Windows-incompatible names, and local symlinks."""
    relative = PurePosixPath(remote_path)
    if not relative.parts or relative.is_absolute() or ".." in relative.parts:
        raise ValueError(f"Unsafe remote path: {remote_path!r}")
    reserved = {"CON", "PRN", "AUX", "NUL", *(f"COM{i}" for i in range(1, 10)),
                *(f"LPT{i}" for i in range(1, 10))}
    target = root
    for component in relative.parts:
        if (component.endswith((".", " ")) or any(c in component for c in '\\:<>"|?*')
                or any(ord(c) < 32 for c in component) or component.split(".")[0].upper() in reserved):
            raise ValueError(f"Unsupported local filename: {component!r}")
        target = target / component
        if target.is_symlink():
            raise ValueError(f"Refusing to follow a local symlink: {target}")
    if not target.resolve().is_relative_to(root):
        raise ValueError(f"Unsafe destination: {target}")
    return target


@contextlib.contextmanager
def local_lock(root, *, lock_name=LOCK_NAME):
    root.mkdir(parents=True, exist_ok=True)
    path = root / lock_name
    if path.is_symlink():
        raise RuntimeError("Unexpected symlink at the synchronization lock")
    with path.open("a+b") as f:
        f.seek(0)
        if not f.read(1):
            f.write(b"\0")
            f.flush()
        f.seek(0)
        try:
            if os.name == "nt":
                import msvcrt
                msvcrt.locking(f.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl
                fcntl.flock(f.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as exc:
            raise RuntimeError("Another downloader is already writing this directory") from exc
        try:
            yield
        finally:
            f.seek(0)
            if os.name == "nt":
                msvcrt.locking(f.fileno(), msvcrt.LK_UNLCK, 1)
            else:
                fcntl.flock(f.fileno(), fcntl.LOCK_UN)


def save_manifest(path, manifest):
    tmp = None
    try:
        with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=path.parent,
                                         prefix=".manifest-", suffix=".part", delete=False) as f:
            tmp = Path(f.name)
            json.dump(manifest, f, indent=2, ensure_ascii=True)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, path)
        if os.name != "nt":
            fd = os.open(path.parent, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
            try:
                os.fsync(fd)
            finally:
                os.close(fd)
    finally:
        if tmp is not None:
            tmp.unlink(missing_ok=True)


def local_fingerprint(path):
    s = path.stat()
    return {"size": s.st_size, "mtime_ns": s.st_mtime_ns}


def already_synced(destination, entry, source):
    return (entry is not None and entry.get("source") == source and destination.is_file()
            and local_fingerprint(destination) == entry.get("local"))


def receive_file(incoming, outgoing, relative, destination, progress, *, expected=None):
    send_json(outgoing, {"op": "get", "path": relative})
    header = receive_json(incoming)
    if not header.get("ok"):
        raise RuntimeError(header.get("error", "VM could not prepare file"))
    size = int(header["size"])
    if size < 0:
        raise ConnectionError("VM returned an invalid transfer length")
    if expected is not None and size != expected["size_bytes"]:
        # A binary payload follows the header. Refuse and close the stream
        # instead of trying to continue with an untrusted frame length.
        raise ConnectionError("Committed snapshot size differs from transfer header")
    destination.parent.mkdir(parents=True, exist_ok=True)
    tmp = None
    digest = hashlib.sha256()
    received = 0
    started = time.monotonic()
    last_report = started
    # Any local I/O failure after the header means the SSH stream can no longer
    # safely be reused. Convert it to a connection failure and leave the old file.
    try:
        with tempfile.NamedTemporaryFile(dir=destination.parent, prefix=".price-download-",
                                         suffix=".part", delete=False) as f:
            tmp = Path(f.name)
            while received < size:
                chunk = incoming.read(min(CHUNK_SIZE, size - received))
                if not chunk:
                    raise ConnectionError("SSH disconnected before the file was fully received")
                f.write(chunk)
                digest.update(chunk)
                received += len(chunk)
                now = time.monotonic()
                if now - last_report >= 5:
                    progress(f"    {received / 2**20:,.0f}/{size / 2**20:,.0f} MiB "
                             f"({received / max(size, 1):.0%}, {received / max(now-started, .001) / 2**20:.1f} MiB/s)")
                    last_report = now
            f.flush()
            os.fsync(f.fileno())
        trailer = receive_json(incoming)
        if not trailer.get("ok"):
            raise RuntimeError(trailer.get("error", "Remote file changed during download"))
        if trailer.get("size") != received or trailer.get("sha256") != digest.hexdigest():
            raise RuntimeError("SHA-256 or byte count mismatch; old local file retained")
        if expected is not None and digest.hexdigest() != expected["sha256"]:
            raise RuntimeError("Downloaded SHA-256 differs from committed snapshot; previous mirror retained")
        # Never replace a local DuckDB file while a WAL belonging to it exists.
        if destination.suffix.lower() == ".duckdb" and destination.with_name(destination.name + ".wal").exists():
            raise RuntimeError("Local DuckDB has a WAL; close the local writer and retry")
        os.replace(tmp, destination)
        return {"source": header["fingerprint"], "local": local_fingerprint(destination),
                "sha256": digest.hexdigest()}, size
    except OSError as exc:
        if isinstance(exc, ConnectionError):
            raise
        raise ConnectionError(f"Transfer could not be completed: {exc}") from exc
    finally:
        if tmp is not None:
            tmp.unlink(missing_ok=True)


def active_price_paths(root, *, exchange=None, interval=None):
    """Return only the active, canonical Parquet files, never obsolete generations."""
    root = Path(root).expanduser().resolve()
    manifest = json.loads(safe_destination(root, PUBLISHED_MANIFEST).read_bytes())
    manifest_files(manifest)
    paths = [safe_destination(root, f["path"]) for p in manifest["partitions"]
             if (exchange is None or p["exchange"] == exchange) and (interval is None or p["interval"] == interval)
             for f in p["files"]]
    if any(not p.is_file() for p in paths):
        raise RuntimeError("Local committed archive is missing a referenced file; resynchronize it")
    return paths


def preservation_paths(root):
    """Separate legacy records/metadata; do not union these into canonical history."""
    root = Path(root).expanduser().resolve()
    manifest = json.loads(safe_destination(root, PUBLISHED_MANIFEST).read_bytes())
    paths = [safe_destination(root, f["path"]) for f in manifest_files(manifest)
             if f["path"].startswith("legacy/")]
    if any(not p.is_file() for p in paths):
        raise RuntimeError("Local legacy preservation set is incomplete; resynchronize it")
    return paths


def _protect_original(root):
    repo = Path(__file__).resolve().parent
    root = root.resolve()
    protected = (repo.parent / "Strategies/data", repo / "data/legacy-prices",
                 repo / "data/collector", repo / "data/rust-replay",
                 repo / "data/deprecated-price-output", repo / "data/storage-benchmark")
    if root == repo or root == repo / "data" or repo.is_relative_to(root):
        raise ValueError("Refusing to use the repository or data parent as a mirror; choose data/data_vm")
    if any(root.is_relative_to(p.resolve()) or p.resolve().is_relative_to(root) for p in protected):
        raise ValueError("Refusing to write into a live or original price data root; use a separate mirror")
    data = repo / "data"
    if root.is_relative_to(repo) and not root.is_relative_to(data):
        raise ValueError("A repository-local mirror must be within data/, not a source or symbol directory")
    if root.is_relative_to(data):
        first = root.relative_to(data).parts[0]
        if first.startswith(("migration-", "rust-", "storage-benchmark-")):
            raise ValueError("Refusing to use migration, Rust replay, or benchmark storage as a mirror")
    # Also protect explicitly named collector/staging/backup roots elsewhere.
    for parent in (root, *root.parents):
        if any((parent / marker).exists() for marker in (
            "metadata/state.sqlite", "metadata/migration_inventory.json",
            ".rust-replay-v1", "backup_manifest.json",
        )):
            raise ValueError("Refusing to write into a collector, migration or backup root; choose a separate mirror")


def reuse_baseline_file(source, destination, info):
    destination.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(dir=destination.parent, delete=False) as temp:
        scratch = Path(temp.name)
    try:
        shutil.copyfile(source, scratch)
        if scratch.stat().st_size != info["size_bytes"] or file_sha256(scratch) != info["sha256"]:
            raise ValueError("Local baseline differs from the VM checksum")
        with scratch.open("rb+") as stream:
            os.fsync(stream.fileno())
        os.replace(scratch, destination)
    finally:
        scratch.unlink(missing_ok=True)


def register_pc_history(incoming, outgoing, baseline, progress):
    from pc_futures_history import receipt
    pc_receipt, manifest = receipt(baseline)
    send_json(outgoing, {"op": "pc_history", "receipt": pc_receipt})
    ack = receive_json(incoming)
    if not ack.get("ok") or ack.get("baseline") != pc_receipt["baseline"]:
        raise RuntimeError(ack.get("error", "VM did not acknowledge PC coverage"))
    progress(f"VM stored PC coverage for baseline {ack['baseline']}. "
             "The Python collector with PC history support applies it to background jobs.")
    return manifest, ack["aliases"]


def sync_committed(incoming, outgoing, args, connection_identity, listing, progress):
    """Incremental immutable transfer. Advance the local pointer only as a set."""
    root = args.local_dir.expanduser().resolve()
    snapshot = listing["manifest"]
    files = sorted(manifest_files(snapshot), key=lambda f: f["path"].casefold())
    snapshot_id = snapshot["snapshot_id"]
    status = listing.get("snapshot_status")
    if status not in {"fresh", "published_only", "stale"}:
        raise RuntimeError("Unknown snapshot freshness status")
    age = float(listing.get("age_seconds", 0))
    progress(f"VM directory: {listing['root']}")
    progress(f"Local directory: {root}")
    progress(f"Committed snapshot {snapshot_id} | revision {snapshot['high_water_revision']} "
             f"| age {age/3600:.2f} h | {status}")
    if status == "stale":
        progress(f"  [WARN] Fresh snapshot unavailable: {listing.get('snapshot_reason')}; using published history only.")
    partial = [p for p in snapshot["partitions"] if p["coverage"].get("status") == "partial"]
    progress(f"Found {len(files):,} committed files, {sum(p['row_count'] for p in snapshot['partitions']):,} "
             f"verified candles, {len(partial)} partial partitions.")
    if partial:
        for p in partial[:10]:
            progress(f"  [PARTIAL] {p['exchange']}/{p['interval']} {p['year']:04d}-{p['month']:02d}: "
                     f"{p['coverage'].get('missing_known_rows', 'unknown')} known missing candles")
        if len(partial) > 10:
            progress(f"  ... {len(partial)-10} additional partial partitions (see manifest)")
    if "legacy_preservation" in snapshot:
        progress(f"  Separately preserved legacy records: {snapshot['legacy_preservation']['preserved_rows']:,}")
    # Validate all Windows paths up front; neither a partial transfer nor a
    # path collision is allowed to become the current local snapshot.
    destinations = {f["path"]: safe_destination(root, f["path"]) for f in files}
    pointer = safe_destination(root, PUBLISHED_MANIFEST)
    immutable = safe_destination(root, snapshot_relative(snapshot_id))
    cache_path = safe_destination(root, SNAPSHOT_CACHE_NAME)
    remote = {**connection_identity, "root": listing["root"]}
    downloaded = unchanged = planned = transferred = failures = 0
    with (contextlib.nullcontext() if args.dry_run else local_lock(root)), contextlib.ExitStack() as stack:
        cache = {"version": 1, "remote": remote, "files": {}}
        if cache_path.exists():
            cache = json.loads(cache_path.read_bytes())
            if cache.get("version") != 1 or cache.get("remote") != remote:
                raise ValueError("Committed mirror belongs to a different remote archive; choose another --local-dir")
        previous = None
        if pointer.exists():
            previous = json.loads(pointer.read_bytes())
            manifest_files(previous)
            if not cache_path.exists():
                raise ValueError("Local committed manifest has no mirror identity ledger; choose another mirror")
            if (snapshot["high_water_revision"], snapshot["created_ms"]) < (
                    previous["high_water_revision"], previous["created_ms"]):
                progress("  [WARN] Remote snapshot is older than the local committed mirror; local pointer retained.")
                send_json(outgoing, {"op": "quit"})
                return 2
        if immutable.exists() and json.loads(immutable.read_bytes()) != snapshot:
            raise ValueError("Immutable local snapshot ID reused with different content")
        entries = cache["files"]
        baseline_files = {}
        reused = 0
        aliases = None
        if args.pc_baseline:
            from pc_futures_history import accepted_baseline
            from retained_file_store import RetainedFileStore
            baseline = args.pc_baseline.resolve()
            if args.dry_run:
                baseline_manifest, _ = accepted_baseline(baseline)
            else:
                baseline_manifest, rows = register_pc_history(incoming, outgoing, baseline, progress)
                aliases = {"baseline": baseline_manifest["snapshot_id"], "snapshot": snapshot_id, "rows": rows}
            baseline_store=stack.enter_context(RetainedFileStore(baseline))
            baseline_files = {f["sha256"]: f for f in manifest_files(baseline_manifest)
                              if baseline_store.available(f)}
        previous_hashes = {f["path"]: f["sha256"] for f in manifest_files(previous)} if previous else {}
        for index, info in enumerate(files, 1):
            relative, target = info["path"], destinations[info["path"]]
            try:
                entry = entries.get(relative)
                expected_hash = info["sha256"]
                if (entry is not None and entry.get("sha256") != expected_hash
                        or relative in previous_hashes and previous_hashes[relative] != expected_hash):
                    raise ValueError("Immutable generation path reused with a different hash")
                matches = (target.is_file() and target.stat().st_size == info["size_bytes"]
                           and file_sha256(target) == expected_hash)
                if matches and not args.force:
                    unchanged += 1
                    if not args.dry_run:
                        entries[relative] = {"sha256": expected_hash, "size_bytes": info["size_bytes"]}
                    continue
                if target.exists() and not matches and entry is None and relative not in previous_hashes:
                    # Do not overwrite unmanaged immutable paths, even with
                    # legacy --replace-existing. Use a separate mirror.
                    raise ValueError("Unmanaged file conflicts with immutable generation; choose another --local-dir")
                if not args.force and expected_hash in baseline_files:
                    if not args.dry_run:
                        source_info=baseline_files[expected_hash]
                        if source_info["size_bytes"]!=info["size_bytes"]:
                            raise ValueError("PC baseline checksum has conflicting size")
                        source=baseline_store.local_path(source_info)
                        if source.is_file():
                            reuse_baseline_file(source, target, info)
                        else:
                            baseline_store.copy_to(source_info,target,overwrite=True)
                        entries[relative] = {"sha256": expected_hash, "size_bytes": info["size_bytes"]}
                    reused += 1
                    continue
                planned += 1
                progress(f"[{index}/{len(files)}] {'WOULD DOWNLOAD' if args.dry_run else 'Downloading'} "
                         f"{relative} ({info['size_bytes']/2**20:,.1f} MiB)")
                if args.dry_run:
                    continue
                if shutil.disk_usage(root).free < info["size_bytes"]:
                    raise RuntimeError("Insufficient local disk space for committed file")
                _, size = receive_file(incoming, outgoing, relative, target, progress, expected=info)
                entries[relative] = {"sha256": expected_hash, "size_bytes": size}
                downloaded += 1
                transferred += size
                save_manifest(cache_path, cache)
            except ConnectionError:
                raise
            except (OSError, RuntimeError, ValueError) as exc:
                failures += 1
                progress(f"  [WARN] {relative}: {exc}")
        if not args.dry_run:
            # All file bytes were verified against the committed remote
            # hashes, including reused files. Never advance on any failure.
            save_manifest(cache_path, cache)
            if failures == 0:
                if aliases is not None:
                    path = safe_destination(root, f"metadata/pc-aliases/{snapshot_id}.json")
                    path.parent.mkdir(parents=True, exist_ok=True)
                    save_manifest(path, aliases)
                immutable.parent.mkdir(parents=True, exist_ok=True)
                if not immutable.exists():
                    save_manifest(immutable, snapshot)
                pointer.parent.mkdir(parents=True, exist_ok=True)
                save_manifest(pointer, snapshot)
    send_json(outgoing, {"op": "quit"})
    progress("\nSummary")
    progress(f"  {'Would download' if args.dry_run else 'Downloaded'}: {planned if args.dry_run else downloaded}")
    progress(f"  Unchanged: {unchanged}")
    if reused:
        progress(f"  {'Would reuse' if args.dry_run else 'Reused'} from the PC baseline: {reused}")
    progress(f"  Failed/deferred: {failures}")
    progress(f"  Transferred: {transferred/2**30:.3f} GiB")
    if failures:
        progress("  Previous committed manifest retained. Verified downloaded files can be reused on retry.")
        return 1
    if not args.dry_run:
        progress(f"  Local snapshot committed: {snapshot_id}")
    return 2 if status == "stale" and not args.dry_run else 0


def sync(incoming, outgoing, args, connection_identity, progress=print):
    hello = receive_json(incoming)
    if hello.get("protocol") != PROTOCOL:
        raise ConnectionError("VM helper protocol mismatch")
    _protect_original(args.local_dir.expanduser().resolve())
    send_json(outgoing, {"op": "list", "remote_dir": args.remote_dir,
                         "remote_python": args.remote_python, "busy_wait": args.busy_wait,
                         "dry_run": args.dry_run, "published_only": args.published_only,
                         "snapshot_timeout": args.snapshot_timeout, "snapshot_id": args.snapshot_id})
    listing = receive_json(incoming)
    if not listing.get("ok"):
        raise RuntimeError(listing.get("error", "Could not list remote files"))
    if args.register_pc_only:
        if listing.get("mode") != "committed":
            raise ValueError("PC coverage registration requires a committed Python collector archive")
        register_pc_history(incoming, outgoing, args.pc_baseline.resolve(), progress)
        send_json(outgoing, {"op": "quit"})
        return 0
    if listing.get("mode") == "committed":
        return sync_committed(incoming, outgoing, args, connection_identity, listing, progress)
    if args.pc_baseline:
        progress("VM selected a legacy file archive. PC coverage registration needs a committed collector archive.")
    root = args.local_dir.expanduser().resolve()
    if (root / PUBLISHED_MANIFEST).exists():
        raise ValueError("Local mirror already has a committed archive; use a different legacy mirror")
    files = sorted(listing["files"], key=lambda f: f["path"].casefold())
    progress(f"VM directory: {listing['root']}")
    progress(f"Local directory: {root}")
    progress(f"Found {len(files):,} price-history files.")
    if not files:
        raise RuntimeError("No eligible files found at the remote data directory")
    for warning in listing.get("warnings", []):
        progress(f"  [WARN] {warning}")

    manifest_path = root / MANIFEST_NAME
    manifest = {"version": PROTOCOL, "remote": {**connection_identity, "root": listing["root"]}, "files": {}}
    failures = len(listing.get("warnings", []))
    unchanged = downloaded = bytes_downloaded = planned = 0
    seen = set()
    lock = contextlib.nullcontext() if args.dry_run else local_lock(root)
    with lock:
        if manifest_path.is_symlink():
            raise RuntimeError("Unexpected symlink at the synchronization manifest")
        if manifest_path.exists():
            previous = json.loads(manifest_path.read_text(encoding="utf-8"))
            if previous.get("remote") != manifest["remote"] or previous.get("version") != PROTOCOL:
                raise RuntimeError("This mirror belongs to another remote data directory; choose a different --local-dir")
            manifest = previous
        entries = manifest["files"]
        manifest["current_remote_files"] = [entry["path"] for entry in files]
        if not args.dry_run:
            manifest["last_run_started_utc"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
            manifest["last_run_status"] = "in_progress"
            save_manifest(manifest_path, manifest)
        for index, item in enumerate(files, 1):
            relative = item["path"]
            try:
                target = safe_destination(root, relative)
                key = str(target).casefold()
                if key in seen:
                    raise ValueError("Remote filenames collide on a case-insensitive filesystem")
                seen.add(key)
                if not args.force and already_synced(target, entries.get(relative), item["fingerprint"]):
                    unchanged += 1
                    continue
                if target.exists() and relative not in entries and not args.replace_existing:
                    raise ValueError("Unmanaged local file already exists; use --replace-existing to overwrite it")
                if target.suffix.lower() == ".duckdb" and target.with_name(target.name + ".wal").exists():
                    raise ValueError("Local DB has a WAL; close the local writer before replacing it")
                size = item["fingerprint"]["file"]["size"]
                planned += 1
                progress(f"[{index}/{len(files)}] {'WOULD DOWNLOAD' if args.dry_run else 'Downloading'} "
                         f"{relative} ({size / 2**20:,.1f} MiB)")
                if args.dry_run:
                    continue
                source_wal = item["fingerprint"].get("wal") or {}
                if shutil.disk_usage(root).free < size + source_wal.get("size", 0):
                    raise RuntimeError("Insufficient free disk space for the temporary download")
                entry, received = receive_file(incoming, outgoing, relative, target, progress)
                entries[relative] = entry
                downloaded += 1
                bytes_downloaded += received
                save_manifest(manifest_path, manifest)
                progress("    Verified and saved.")
            except ConnectionError:
                # The protocol stream may no longer be synchronized. Successful
                # files have already been recorded; restart to resume the rest.
                raise
            except (OSError, RuntimeError, ValueError) as exc:
                failures += 1
                progress(f"  [WARN] {relative}: {exc}")
        if not args.dry_run:
            manifest["last_run_finished_utc"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
            manifest["last_run_failures"] = failures
            manifest["last_run_status"] = "partial" if failures else "complete"
            save_manifest(manifest_path, manifest)
    send_json(outgoing, {"op": "quit"})
    progress("\nSummary")
    progress(f"  {'Would download' if args.dry_run else 'Downloaded'}: {planned if args.dry_run else downloaded}")
    progress(f"  Unchanged: {unchanged}")
    progress(f"  Failed/deferred: {failures}")
    progress(f"  Transferred: {bytes_downloaded / 2**30:.3f} GiB")
    if failures:
        progress("  Run again to retry failed files. Existing local copies were retained.")
    return 1 if failures else 0


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--remote-dir", help="VM data directory (default: discover repository data/collector or legacy price root)")
    parser.add_argument("--local-dir", type=Path, default=Path(__file__).resolve().parent / "data/data_vm",
                        help="Local mirror (default: data/data_vm next to this script)")
    parser.add_argument("--remote-python", help="VM Python interpreter with DuckDB installed, if auto-discovery fails")
    parser.add_argument("--busy-wait", type=float, default=15,
                        help="Seconds to wait per busy remote DuckDB before deferring it (default: 15)")
    parser.add_argument("--dry-run", action="store_true", help="List what would be downloaded; do not write local data")
    parser.add_argument("--force", action="store_true", help="Re-download even unchanged managed files")
    parser.add_argument("--replace-existing", action="store_true", help="Allow replacing local files not created by this downloader")
    parser.add_argument("--published-only", action="store_true",
                        help="Use the current committed manifest without requesting fresh hot candles")
    parser.add_argument("--pc-baseline", type=Path,
                        help="Register this frozen activated PC migration and reuse matching immutable files")
    parser.add_argument("--register-pc-only", action="store_true",
                        help="Send and confirm the PC coverage receipt without downloading any price files")
    parser.add_argument("--snapshot-timeout", type=float, default=120,
                        help="Maximum seconds to wait for an on-demand collector snapshot")
    parser.add_argument("--snapshot-id", help="Retrieve a specific retained immutable snapshot (use a separate mirror for older data)")
    args = parser.parse_args(argv)
    default_data = Path(__file__).resolve().parent / "data"
    baseline = default_data / "migration-full-20261202"
    if (args.pc_baseline is None and args.local_dir.resolve() == default_data / "data_vm"
            and (baseline / PUBLISHED_MANIFEST).is_file()):
        args.pc_baseline = baseline
    if args.register_pc_only:
        if args.pc_baseline is None or args.dry_run:
            parser.error("--register-pc-only requires an activated PC baseline and is incompatible with --dry-run")
        args.published_only = True
    if args.busy_wait < 0:
        parser.error("--busy-wait cannot be negative")
    if not 0 <= args.snapshot_timeout <= 3600:
        parser.error("--snapshot-timeout must be between 0 and 3600 seconds")
    if args.snapshot_id is not None and not SNAPSHOT_ID.fullmatch(args.snapshot_id):
        parser.error("--snapshot-id must be a 32-character lowercase hexadecimal ID")
    return args


def main(argv=None):
    args = parse_args(argv)
    # Reuse the user's existing connection details and askpass mechanism, but
    # do not open a terminal or duplicate/store the password in this script.
    try:
        import connect_vm as connection
    except ModuleNotFoundError as exc:
        if exc.name != "connect_vm":
            raise
        print("Create connect_vm.py from connect_vm.example.py and configure your SSH details locally.", file=sys.stderr)
        return 1

    client = shutil.which("ssh.exe") or shutil.which("ssh")
    if not client:
        print("OpenSSH client not found. Enable the Windows OpenSSH Client feature.", file=sys.stderr)
        return 1
    identity = {"host": connection.hostname, "username": connection.username, "port": connection.port}
    try:
        with connection.password_environment() as environment:
            command = [client, "-T", "-p", str(connection.port), "-l", connection.username,
                       "-o", "StrictHostKeyChecking=yes", "-o", "ConnectTimeout=15",
                       "-o", "ServerAliveInterval=15", "-o", "ServerAliveCountMax=3"]
            if environment is not None:
                command.extend(["-o", "PreferredAuthentications=password", "-o", "NumberOfPasswordPrompts=1"])
            command.extend([connection.hostname, "python3 -u -c " + shlex.quote(BOOTSTRAP)])
            print(f"Connecting to {connection.username}@{connection.hostname}...", flush=True)
            with subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, env=environment) as process:
                try:
                    code = Path(__file__).read_bytes()
                    process.stdin.write(f"{len(code)}\n".encode("ascii"))
                    process.stdin.write(code)
                    process.stdin.flush()
                    status = sync(process.stdout, process.stdin, args, identity, progress=lambda msg: print(msg, flush=True))
                    process.stdin.close()
                    # Always allow the VM helper to release its persistent
                    # transfer pin, including stale/partial nonzero exits.
                    try:
                        remote_status = process.wait(timeout=30)
                    except subprocess.TimeoutExpired:
                        remote_status = 1
                    if (not status and not remote_status and args.pc_baseline and not args.dry_run
                            and not args.register_pc_only and (args.local_dir / PUBLISHED_MANIFEST).is_file()):
                        from pc_futures_history import consolidate
                        written = consolidate(args.pc_baseline, args.local_dir)
                        print(f"PC consolidation wrote {written} combined monthly generations.")
                    return status or remote_status
                finally:
                    if process.stdin is not None and not process.stdin.closed:
                        try:
                            process.stdin.close()
                        except OSError:
                            pass
                    if process.poll() is None:
                        try:
                            process.wait(timeout=5)
                        except subprocess.TimeoutExpired:
                            process.terminate()
    except KeyboardInterrupt:
        print("\nDownload interrupted. Completed files are retained; run again to resume.", file=sys.stderr)
        return 130
    except (OSError, RuntimeError, ValueError) as exc:
        print(f"\nDownload incomplete: {exc}", file=sys.stderr)
        print("Successful files are retained; run again to resume. Check VM connectivity and --remote-dir.", file=sys.stderr)
        return 1


if __name__ == "__main__":
    if "--remote-helper" in sys.argv[1:]:
        sys.exit(remote_helper())
    elif "--snapshot-worker" in sys.argv[1:]:
        sys.exit(snapshot_worker(sys.argv[2:]))
    else:
        sys.exit(main())
