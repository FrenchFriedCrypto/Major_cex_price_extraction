"""Daily/monthly maintenance and service-owned on-demand snapshots.

The scheduler (writer thread) commits validated results from a single bounded
archive worker. Registry updates and future candle jobs need not wait for
Parquet writes, sorting or value verification.
"""

from concurrent.futures import ThreadPoolExecutor
import json
import logging
from pathlib import Path
import re
import threading
import time
import uuid

from collector_archive import ArchivePublisher
from collector_audit import IntegrityAuditor
from collector_archive_common import ArchiveError, atomic_write, json_bytes
from futures_common import utc_now_ms


LOG = logging.getLogger("futures-collector")
TOKEN = re.compile(r"[0-9a-f]{32}")


def _request_path(root, token):
    if not TOKEN.fullmatch(token):
        raise ArchiveError("invalid snapshot request ID")
    return Path(root) / "metadata" / "snapshot_requests" / f"{token}.json"


def _response_path(root, token):
    if not TOKEN.fullmatch(token):
        raise ArchiveError("invalid snapshot request ID")
    return Path(root) / "metadata" / "snapshot_responses" / f"{token}.json"


def enqueue_snapshot_request(config, *, now_ms=None):
    token = uuid.uuid4().hex
    atomic_write(_request_path(config.data_directory, token), json_bytes({
        "request_version": 1, "request_id": token,
        "requested_ms": utc_now_ms() if now_ms is None else now_ms,
    }))
    return token


def read_snapshot_response(config, token):
    path = _response_path(config.data_directory, token)
    if not path.exists():
        return None
    response = json.loads(path.read_bytes())
    if response.get("request_id") != token:
        raise ArchiveError("snapshot response ID mismatch")
    return response


def _fallback(config, reason):
    """Never present the old published snapshot as an on-demand fresh result."""
    response = {"status": "unavailable", "reason": reason}
    manifest_path = config.data_directory / "metadata" / "published_manifest.json"
    try:
        manifest = json.loads(manifest_path.read_bytes())
        snapshot_id = manifest["snapshot_id"]
        if not TOKEN.fullmatch(snapshot_id):
            raise ValueError("invalid snapshot ID")
        response.update({
            "latest_published_snapshot_id": snapshot_id,
            "latest_published_created_ms": manifest["created_ms"],
            "latest_published_age_seconds": max(0, (utc_now_ms() - manifest["created_ms"]) / 1000),
            "latest_published_manifest": f"metadata/snapshots/{snapshot_id}.json",
        })
    except (OSError, ValueError, KeyError, TypeError):
        response["latest_published_snapshot_id"] = None
    return response


def request_snapshot(config, *, timeout_seconds=120):
    """Request publication by the service, without opening SQLite as a writer."""
    if not config.state_path.exists():
        return _fallback(config, "collector state is not initialized")
    token = enqueue_snapshot_request(config)
    deadline = time.monotonic() + timeout_seconds
    while True:
        response = read_snapshot_response(config, token)
        if response is not None:
            return response if response["status"] == "published" else {
                **_fallback(config, response.get("reason", "publication failed")), "request_id": token,
            }
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return {**_fallback(config, "snapshot request timed out"), "request_id": token}
        threading.Event().wait(min(0.2, remaining))


class ArchiveMaintenance:
    def __init__(self, config, registry, *, clock=utc_now_ms):
        self.config = config
        self.publisher = ArchivePublisher(config, registry)
        self.clock = clock
        self.future = None
        self.kind = None
        self.requests = ()
        self.next_attempt_ms = 0
        self.next_poll_ms = 0
        self.prune_due = False
        self.needs_recovery = False
        audit_error = registry.db.execute(
            "SELECT audit_last_error FROM collector_runtime WHERE singleton=1").fetchone()[0]
        self.audit_blocked = audit_error is not None
        self.auditor = IntegrityAuditor(config, registry) if (
            config.scheduling.audit_enabled or self.audit_blocked) else None

    @property
    def busy(self):
        return self.future is not None

    def _pending_requests(self):
        directory = self.config.data_directory / "metadata" / "snapshot_requests"
        if not directory.exists():
            return ()
        pending = []
        for path in sorted(directory.glob("*.json")):
            token = path.stem
            if not TOKEN.fullmatch(token) or _response_path(self.config.data_directory, token).exists():
                continue
            try:
                request = json.loads(path.read_bytes())
                if (request.get("request_version") != 1 or request.get("request_id") != token
                        or type(request.get("requested_ms")) is not int):
                    raise ValueError("invalid request payload")
            except (OSError, ValueError, AttributeError):
                self._respond(token, {"status": "unavailable", "reason": "invalid snapshot request"})
                continue
            pending.append(token)
        return tuple(pending)

    def _respond(self, token, response):
        path = _response_path(self.config.data_directory, token)
        if not path.exists():
            atomic_write(path, json_bytes({"request_id": token, **response}))

    def _fail(self, error):
        LOG.exception("archive_maintenance_failed kind=%s", self.kind)
        for token in self.requests:
            try:
                self._respond(token, {"status": "unavailable", "reason": str(error)[:1000]})
            except OSError:
                LOG.exception("snapshot_response_write_failed")
        self.requests = ()
        self.next_attempt_ms = self.clock() + self.config.retry_seconds * 1000
        self.needs_recovery = True
        if self.kind == "prune":
            self.prune_due = True
        elif self.kind == "audit":
            self.auditor.record_failure(error)
            # A failed audit is an integrity alarm, not permission to publish
            # or evict more rows against a known-suspect catalog. Live hot
            # collection continues; the audit is retried after backoff.
            self.audit_blocked = True

    def tick(self, executor, *, stopping=False, consolidate=True):
        if self.future is not None:
            if not self.future.done():
                return
            future, self.future = self.future, None
            try:
                prepared = future.result()
                if self.kind == "publish":
                    manifest = self.publisher.commit(prepared)
                    if manifest is not None:
                        for token in self.requests:
                            self._respond(token, {
                                "status": "published", "snapshot_id": manifest["snapshot_id"],
                                "created_ms": manifest["created_ms"],
                                "high_water_revision": manifest["high_water_revision"],
                                "manifest_path": f"metadata/snapshots/{manifest['snapshot_id']}.json",
                            })
                        LOG.info("archive_snapshot_published id=%s revision=%s",
                                 manifest["snapshot_id"], manifest["high_water_revision"])
                        self.prune_due = True
                elif self.kind == "prune":
                    deleted = self.publisher.commit_prune(prepared)
                    LOG.info("archive_hot_eviction rows=%s", deleted)
                    self.prune_due = False
                else:
                    self.auditor.commit(prepared, self.clock())
                    self.audit_blocked = False
                    LOG.info("archive_integrity_audit partitions=%s series=%s", prepared.partitions, prepared.series)
                self.requests = ()
            except Exception as exc:
                self._fail(exc)
            finally:
                self.kind = None
        if stopping:
            return
        now = self.clock()
        if now < self.next_attempt_ms:
            return
        if self.needs_recovery:
            try:
                self.publisher.recover()
                self.needs_recovery = False
                self.prune_due = True
            except Exception as exc:
                self._fail(exc)
                return
        requests = self._pending_requests()
        if self.audit_blocked:
            for token in requests:
                self._respond(token, {"status": "unavailable", "reason": "archive integrity audit failed"})
            self.kind = "audit"
            self.future = executor.submit(self.auditor.prepare)
            return
        scheduled = False
        if now >= self.next_poll_ms:
            self.next_poll_ms = now + self.config.maintenance_poll_seconds * 1000
            scheduled = self.publisher.is_due(now, consolidate=consolidate)
        if requests or scheduled:
            self.requests = requests
            self.kind = "publish"
            # Capture the clock in the worker rather than when queued.
            self.future = executor.submit(lambda: self.publisher.prepare(
                self.clock(), force=bool(requests), consolidate=consolidate))
        elif self.prune_due:
            self.kind = "prune"
            self.future = executor.submit(lambda: self.publisher.prepare_prune(self.clock()))
        elif self.auditor is not None and self.config.scheduling.audit_enabled and self.auditor.is_due(now):
            self.kind = "audit"
            self.future = executor.submit(self.auditor.prepare)

    def run(self, stop):
        self.publisher.recover(verify_all=True)
        self.prune_due = True  # resume any eviction interrupted by a restart
        with ThreadPoolExecutor(max_workers=1, thread_name_prefix="archive") as executor:
            while self.busy or not stop.is_set():
                self.tick(executor, stopping=stop.is_set())
                if self.busy or not stop.is_set():
                    if stop.is_set():
                        threading.Event().wait(0.2)
                    else:
                        stop.wait(0.2)
