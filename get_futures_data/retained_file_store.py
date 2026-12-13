"""Verified cold storage for immutable historical canonical Parquet generations.

The active manifest still requires its files locally. A committed retained
storage index allows *historical* manifests and the frozen PC receipt to
resolve exact original bytes from user/ supplemental ZIP backups. Snapshot IDs,
manifest contents and frozen receipt identity are never rewritten.
"""
from contextlib import closing, contextmanager
import hashlib
import json
import os
from pathlib import Path
import re
import sqlite3
import tempfile
import zipfile

from collector_archive_common import ArchiveError, atomic_write, json_bytes, safe_file, safe_legacy_file, fsync_directory

TABLE = "archive_retained_storage"
INDEX_NAME = "metadata/retained_storage.json"


def storage_index_path(root, storage_id):
    if not isinstance(storage_id,str) or not re.fullmatch(r"[0-9a-f]{32}",storage_id):
        raise ArchiveError("Invalid retained storage ID")
    root=Path(root).resolve()
    path=root/"metadata/retained_storage"/f"{storage_id}.json"
    if not path.resolve().is_relative_to(root/"metadata") or path.is_symlink():
        raise ArchiveError("Unsafe retained storage index path")
    return path


def _db_index(db):
    if not db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?",(TABLE,)).fetchone():
        return None
    return db.execute(f"SELECT storage_id,sha256 FROM {TABLE} WHERE singleton=1").fetchone()


def load_retained_index(root, db=None):
    """Resolve the catalog-committed immutable index, never an uncommitted JSON."""
    root=Path(root).resolve()
    if db is None:
        state=root/"metadata/state.sqlite"
        if not state.is_file():
            return None
        with closing(sqlite3.connect(state.as_uri()+"?mode=ro",uri=True)) as reader:
            row=_db_index(reader)
    else:
        row=_db_index(db)
    if row is None:
        if (root/INDEX_NAME).is_file():
            raise ArchiveError("Retained storage pointer is not committed in SQLite")
        return None
    path=storage_index_path(root,row[0])
    raw=path.read_bytes()
    if hashlib.sha256(raw).hexdigest()!=row[1]:
        raise ArchiveError("Committed retained storage index checksum differs")
    doc=json.loads(raw)
    if doc.get("version")!=1 or doc.get("storage_id")!=row[0] or doc.get("archive_name")!=root.name:
        raise ArchiveError("Invalid retained storage index")
    return doc


def commit_retained_index(registry,root,doc):
    """Publish immutable index first, commit pointer in SQLite, then mirror JSON.

    A failed pointer write cannot authorise deletion: the operator tool
    verifies both the committed index and human-readable mirror first.
    """
    root=Path(root).resolve()
    raw=json_bytes(doc)
    digest=hashlib.sha256(raw).hexdigest()
    path=storage_index_path(root,doc["storage_id"])
    if path.exists() and path.read_bytes()!=raw:
        raise ArchiveError("Retained storage index ID reused with different data")
    if not path.exists():atomic_write(path,raw)
    with registry.transaction():
        registry.db.execute(f"""CREATE TABLE IF NOT EXISTS {TABLE} (
            singleton INTEGER PRIMARY KEY CHECK(singleton=1),storage_id TEXT NOT NULL,
            sha256 TEXT NOT NULL)""")
        registry.db.execute(f"""INSERT INTO {TABLE} VALUES (1,?,?)
            ON CONFLICT(singleton) DO UPDATE SET storage_id=excluded.storage_id,sha256=excluded.sha256""",
            (doc["storage_id"],digest))
    atomic_write(root/INDEX_NAME,raw)
    if load_retained_index(root)!=doc or (root/INDEX_NAME).read_bytes()!=raw:
        raise ArchiveError("Retained storage index publication failed")


def backup_path(root, filename):
    root=Path(root).resolve()
    if (not isinstance(filename,str) or filename!=Path(filename).name
            or filename in (".","..") or "/" in filename or "\\" in filename
            or ":" in filename or not filename.lower().endswith(".zip")):
        raise ArchiveError("Unsafe retained backup filename")
    path=root.parent/filename
    if path.is_symlink() or path.resolve().parent!=root.parent:
        raise ArchiveError("Retained ZIP escapes archive parent")
    return path


def stream_fingerprint(stream):
    digest=hashlib.sha256()
    size=0
    for data in iter(lambda:stream.read(1024*1024),b""):
        digest.update(data)
        size+=len(data)
    return size,digest.hexdigest()


class RetainedFileStore:
    """Open and verify local or backup-backed original immutable file bytes."""
    def __init__(self,root,index=None):
        self.root=Path(root).resolve()
        self.index=load_retained_index(self.root) if index is None else index
        self._archives={}
        self._members={}

    def __enter__(self):return self
    def __exit__(self,*exc):self.close()
    def close(self):
        for z in self._archives.values():z.close()
        self._archives.clear()
        self._members.clear()

    def local_path(self,info):
        return (safe_legacy_file(self.root,info["path"]) if info["path"].startswith("legacy/")
                else safe_file(self.root,info["path"]))

    def _entry(self,info):
        entry=(self.index or {}).get("files",{}).get(info["path"])
        if entry is None:return None
        if (entry["size_bytes"]!=info["size_bytes"] or entry["sha256"]!=info["sha256"]
                or entry["member"]!=f"{self.root.name}/{info['path']}"):
            raise ArchiveError(f"Retained backup reference differs from immutable manifest: {info['path']}")
        return entry

    def _zip(self,backup_id):
        if backup_id not in self._archives:
            backup=(self.index or {}).get("backups",{}).get(backup_id)
            if not backup:raise ArchiveError("Unknown retained backup ID")
            path=backup_path(self.root,backup["filename"])
            if not path.is_file() or path.stat().st_size!=backup["size_bytes"]:
                raise ArchiveError(f"Retained ZIP missing or changed: {path}")
            z=zipfile.ZipFile(path,"r")
            members={}
            try:
                for member in z.infolist():
                    if member.filename in members:
                        raise ArchiveError(f"Duplicate retained ZIP member: {member.filename}")
                    members[member.filename]=member
            except BaseException:
                z.close()
                raise
            self._archives[backup_id]=z
            self._members[backup_id]=members
        return self._archives[backup_id],self._members[backup_id]

    def available(self,info):
        path=self.local_path(info)
        if path.is_file():
            return path.stat().st_size==info["size_bytes"]
        entry=self._entry(info)
        if not entry:return False
        z,members=self._zip(entry["backup_id"])
        member=members.get(entry["member"])
        return member is not None and member.file_size==entry["size_bytes"]

    @contextmanager
    def open(self,info,*,backup_only=False):
        if not backup_only:
            path=self.local_path(info)
            try:stream=path.open("rb")
            except FileNotFoundError:stream=None
            if stream is not None:
                with stream:yield stream
                return
        entry=self._entry(info)
        if not entry:
            raise ArchiveError(f"Historical canonical file unavailable locally and no verified backup reference: {info['path']}")
        z,members=self._zip(entry["backup_id"])
        member=members.get(entry["member"])
        if member is None or member.file_size!=entry["size_bytes"]:
            raise ArchiveError(f"Retained ZIP member missing or wrong size: {entry['member']}")
        with z.open(member,"r") as stream:yield stream

    def verify(self,info,*,backup_only=False):
        with self.open(info,backup_only=backup_only) as stream:
            actual=stream_fingerprint(stream)
        if actual!=(info["size_bytes"],info["sha256"]):
            raise ArchiveError(f"Historical immutable file checksum/size differs: {info['path']}")

    def copy_to(self,info,destination,*,overwrite=False):
        """Stream exact original content to a verified atomic destination."""
        destination=Path(destination)
        if destination.exists() and not overwrite:
            raise ArchiveError(f"Refuse overwriting existing restore target: {destination}")
        destination.parent.mkdir(parents=True,exist_ok=True)
        fd,tmp=tempfile.mkstemp(prefix=f".{destination.name}-",suffix=".tmp",dir=destination.parent)
        scratch=Path(tmp)
        try:
            size=0
            digest=hashlib.sha256()
            with os.fdopen(fd,"wb") as out,self.open(info) as inp:
                for block in iter(lambda:inp.read(1024*1024),b""):
                    out.write(block);digest.update(block);size+=len(block)
                out.flush();os.fsync(out.fileno())
            if (size,digest.hexdigest())!=(info["size_bytes"],info["sha256"]):
                raise ArchiveError(f"Retained file copy failed verification: {info['path']}")
            if destination.exists() and not overwrite:
                raise ArchiveError(f"Restore target appeared while copying: {destination}")
            os.replace(scratch,destination)
            fsync_directory(destination.parent)
        finally:
            if scratch.exists():scratch.unlink()
