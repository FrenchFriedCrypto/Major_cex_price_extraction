"""Durable app-owned live-indicator jobs and immutable snapshot publication.

This domain is deliberately separate from executable adapter runs, signals,
actions, fills, and positions.  A published snapshot describes an indicator;
it is never an execution instruction.
"""
from __future__ import annotations
from core.combined_twap_identity import METHODOLOGY as COMBINED_METHODOLOGY
from .study_contracts import STUDY_METHODS, STUDY_APPS

from datetime import datetime
import json
from pathlib import Path
from typing import Annotated, Literal
from uuid import uuid4

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, TypeAdapter, model_validator

from .contracts import Id
from .db import ConcurrencyConflict, encoded
from .output_contracts import (
    AppId,
    CompletionStatus,
    LiveEvaluationSnapshot,
    LowVolatilityLiveEvaluationSnapshot,
    LowVolatilityPublishedShortlist,
    LOW_VOLATILITY_METHODOLOGY_VERSION,
    DipLiveEvaluationSnapshot,
    DipPublishedShortlist,
    DIP_METHODOLOGY_VERSION,
    CrashTwapLiveEvaluationSnapshot,
    CrashTwapPublishedShortlist,
    CRASH_TWAP_METHODOLOGY_VERSION,
    PublishedShortlist,
    SPIKESCOPE_METHODOLOGY_VERSION,
    Sha256,
    latest_completed_utc_daily_candle,
    parse_live_snapshot,
)


def publication_projection_ready(publication, pointer):
    return (publication is None or pointer is not None
            and publication["projection_state"] == "complete"
            and json.loads(publication["pointer_json"])
            == pointer.model_dump(mode="json"))


LiveJobStatus = Literal[
    "pending",
    "running",
    "completed",
    "partial",
    "failed",
    "cancelled",
    "interrupted",
]
DashboardMode = Literal["demo", "real"]
RelativeSnapshotPath = Annotated[
    str, Field(pattern=r"^snapshots/[A-Za-z0-9_.:-]+\.json$", max_length=240)
]
BoundedMessage = Annotated[str, Field(min_length=1, max_length=2000)]
ID_ADAPTER = TypeAdapter(Id)
SNAPSHOT_PATH_ADAPTER = TypeAdapter(RelativeSnapshotPath)


class LiveIndicatorJob(BaseModel):
    """Small durable job record; the potentially large snapshot stays on disk."""

    model_config = ConfigDict(extra="forbid", allow_inf_nan=False, frozen=True)
    schema_version: Literal[1] = 1
    job_id: Id
    request_key: Id
    app_id: AppId
    mode: DashboardMode
    shortlist_version: Sha256
    status: LiveJobStatus
    requested_at: AwareDatetime
    started_at: AwareDatetime | None = None
    ended_at: AwareDatetime | None = None
    duration_seconds: float | None = Field(default=None, ge=0)
    snapshot_run_id: Id | None = None
    snapshot_completion_status: CompletionStatus | None = None
    promoted_as_current: bool = False
    not_promoted_reason: BoundedMessage | None = None
    error: BoundedMessage | None = None
    snapshot_path: RelativeSnapshotPath | None = None

    @model_validator(mode="after")
    def validate_lifecycle(self) -> "LiveIndicatorJob":
        if self.started_at and self.started_at < self.requested_at:
            raise ValueError("live job cannot start before it was requested")
        if self.ended_at and self.ended_at < (self.started_at or self.requested_at):
            raise ValueError("live job cannot end before it starts")
        if self.status in {"pending", "running"} and self.ended_at is not None:
            raise ValueError("active live job cannot have an end time")
        if self.promoted_as_current and (
            self.status != "completed"
            or self.snapshot_completion_status != "complete"
            or self.snapshot_path is None
        ):
            raise ValueError("only a complete validated snapshot can be current")
        if self.snapshot_path is None and (
            self.snapshot_run_id is not None
            or self.snapshot_completion_status is not None
            or self.promoted_as_current
        ):
            raise ValueError("snapshot metadata requires an immutable snapshot path")
        return self


class LiveIndicatorJobs:
    """Persistence and publication boundary for one allowlisted live evaluator."""

    APP_ID: AppId = "spikescope"
    TERMINAL = {"completed", "partial", "failed", "cancelled", "interrupted"}

    def __init__(self, store, shortlists, candle_data_dir: str | Path, *,
                 app_id: AppId = "spikescope"):
        self.APP_ID = app_id
        self.methodology_version = {
            "spikescope": SPIKESCOPE_METHODOLOGY_VERSION,
            "low-volatility": LOW_VOLATILITY_METHODOLOGY_VERSION,
            "dip": DIP_METHODOLOGY_VERSION,
            "intraday-dip-spike-combined": DIP_METHODOLOGY_VERSION,
            "crash-twap": CRASH_TWAP_METHODOLOGY_VERSION,
            **COMBINED_METHODOLOGY,
            **STUDY_METHODS,
        }[app_id]
        self.store = store
        self.shortlists = shortlists
        self.candle_data_dir = Path(candle_data_dir).resolve()
        self.root = self.store.root / self.store.mode / "live" / self.APP_ID
        self.staging = self.root / "staging"
        self.snapshots = self.root / "snapshots"
        self.staging.mkdir(parents=True, exist_ok=True)
        self.snapshots.mkdir(parents=True, exist_ok=True)

    @staticmethod
    def _job(row) -> LiveIndicatorJob:
        return LiveIndicatorJob.model_validate_json(row[0])

    def staging_path(self, job_id: str) -> Path:
        # Keep the legacy method name while writing directly to the snapshot path.
        job_id = ID_ADAPTER.validate_python(job_id)
        return self.snapshot_path(f"snapshots/{job_id}.json")

    def diagnostic_path(self, job_id: str, stream: Literal["stdout", "stderr"]) -> Path:
        job_id = ID_ADAPTER.validate_python(job_id)
        return self.staging / f"{job_id}.{stream}.log"

    def snapshot_path(self, relative: str) -> Path:
        relative = SNAPSHOT_PATH_ADAPTER.validate_python(relative)
        candidate = (self.root / relative).resolve()
        if candidate.parent != self.snapshots.resolve() or candidate.suffix != ".json":
            raise ValueError("invalid stored live snapshot path")
        return candidate

    def submit(
        self,
        request_key: str,
        manifest: PublishedShortlist | LowVolatilityPublishedShortlist | DipPublishedShortlist | CrashTwapPublishedShortlist,
        *,
        max_queue: int = 4,
    ) -> tuple[LiveIndicatorJob, bool]:
        if manifest.app_id != self.APP_ID:
            raise ValueError("unsupported live-indicator application")
        if manifest.methodology_version != self.methodology_version:
            raise ValueError("unsupported live-indicator methodology")
        if self.shortlists.manifest(manifest.shortlist_version) != manifest:
            raise ValueError("queued shortlist does not match its immutable manifest")
        # Validate the key before opening the write transaction.
        probe = LiveIndicatorJob(
            job_id=uuid4().hex,
            request_key=request_key,
            app_id=self.APP_ID,
            mode=self.store.mode,
            shortlist_version=manifest.shortlist_version,
            status="pending",
            requested_at=self.store.clock(),
        )
        with self.store.connection(True) as connection:
            existing = connection.execute(
                "SELECT body FROM live_indicator_jobs WHERE app_id=? AND request_key=?",
                (self.APP_ID, request_key),
            ).fetchone()
            if existing:
                old = self._job(existing)
                if old.shortlist_version != manifest.shortlist_version:
                    raise ConcurrencyConflict(
                        "request key was already used for a different shortlist version"
                    )
                return old, True

            active = connection.execute(
                "SELECT body FROM live_indicator_jobs "
                "WHERE app_id=? AND status IN ('pending','running') "
                "ORDER BY requested_at,rowid LIMIT 1",
                (self.APP_ID,),
            ).fetchone()
            if active:
                queued = self._job(active)
                if (queued.shortlist_version == manifest.shortlist_version
                        and latest_completed_utc_daily_candle(queued.requested_at)
                        == latest_completed_utc_daily_candle(probe.requested_at)):
                    return queued, True
                raise ConcurrencyConflict(
                    "This application has a different admitted refresh; wait for it to finish."
                )

            if connection.execute("SELECT 1 FROM sim_attempt WHERE app_id=? AND request_json IS NOT NULL AND state IN ('pending','running')", (self.APP_ID,)).fetchone():
                raise ValueError('This application already has an admitted simulation calculation.')
            synthetic_count = connection.execute(
                "SELECT count(*) FROM runs WHERE status IN ('pending','running')"
            ).fetchone()[0]
            live_count = connection.execute(
                "SELECT count(*) FROM live_indicator_jobs "
                "WHERE status IN ('pending','running')"
            ).fetchone()[0]
            simulation_count = connection.execute("SELECT COUNT(*) FROM sim_attempt WHERE request_json IS NOT NULL AND state IN ('pending','running')").fetchone()[0]
            if synthetic_count + live_count + simulation_count >= max_queue:
                raise ValueError("queue full; wait for an active job to finish")

            connection.execute(
                "INSERT INTO live_indicator_jobs "
                "(id,app_id,request_key,shortlist_version,status,requested_at,body) "
                "VALUES(?,?,?,?,?,?,?)",
                (
                    probe.job_id,
                    probe.app_id,
                    probe.request_key,
                    probe.shortlist_version,
                    probe.status,
                    probe.requested_at.isoformat(),
                    encoded(probe),
                ),
            )
        return probe, False

    def job(self, job_id: str) -> LiveIndicatorJob:
        with self.store.connection() as connection:
            row = connection.execute(
                "SELECT body FROM live_indicator_jobs WHERE id=? AND app_id=?",
                (job_id, self.APP_ID),
            ).fetchone()
        if not row:
            raise ValueError("unknown live-indicator job")
        return self._job(row)

    def pending(self) -> LiveIndicatorJob | None:
        with self.store.connection() as connection:
            row = connection.execute(
                "SELECT body FROM live_indicator_jobs WHERE app_id=? AND status='pending' "
                "ORDER BY requested_at,rowid LIMIT 1", (self.APP_ID,)
            ).fetchone()
        return self._job(row) if row else None

    def active_job(self) -> LiveIndicatorJob | None:
        with self.store.connection() as connection:
            row = connection.execute(
                "SELECT body FROM live_indicator_jobs "
                "WHERE app_id=? AND status IN ('pending','running') "
                "ORDER BY requested_at,rowid LIMIT 1",
                (self.APP_ID,),
            ).fetchone()
        return self._job(row) if row else None

    def latest_attempt(self) -> LiveIndicatorJob | None:
        with self.store.connection() as connection:
            row = connection.execute(
                "SELECT body FROM live_indicator_jobs WHERE app_id=? "
                "ORDER BY requested_at DESC,rowid DESC LIMIT 1",
                (self.APP_ID,),
            ).fetchone()
        return self._job(row) if row else None

    def recent_jobs(
        self, page: int = 1, page_size: int = 10
    ) -> tuple[list[LiveIndicatorJob], int, int, int]:
        """Return bounded, newest-first job history for this mode and app."""

        if page < 1:
            raise ValueError("history page must be at least 1")
        if page_size < 1 or page_size > 50:
            raise ValueError("history page size must be between 1 and 50")
        with self.store.connection() as connection:
            total = int(
                connection.execute(
                    "SELECT count(*) FROM live_indicator_jobs WHERE app_id=?",
                    (self.APP_ID,),
                ).fetchone()[0]
            )
            pages = max(1, (total + page_size - 1) // page_size)
            page = min(page, pages)
            rows = connection.execute(
                "SELECT body FROM live_indicator_jobs WHERE app_id=? "
                "ORDER BY requested_at DESC,rowid DESC LIMIT ? OFFSET ?",
                (self.APP_ID, page_size, (page - 1) * page_size),
            ).fetchall()
        return [self._job(row) for row in rows], total, page, pages

    def parse_snapshot(self, payload: bytes):
        snapshot = parse_live_snapshot(payload)
        if snapshot.request.app_id != self.APP_ID:
            raise ValueError("live snapshot belongs to another application")
        return snapshot

    def snapshot_for_job(self, job_id: str) -> LiveEvaluationSnapshot | LowVolatilityLiveEvaluationSnapshot | DipLiveEvaluationSnapshot | CrashTwapLiveEvaluationSnapshot:
        """Load and validate only the immutable snapshot owned by ``job_id``."""

        job = self.job(job_id)
        if job.snapshot_path is None:
            raise FileNotFoundError("live-indicator job has no stored snapshot")
        path = self.snapshot_path(job.snapshot_path)
        if not path.is_file():
            raise FileNotFoundError("stored live snapshot was not found")
        snapshot = self.parse_snapshot(path.read_bytes())
        self.validate_snapshot(job, snapshot)
        if (
            job.snapshot_run_id != snapshot.run_id
            or job.snapshot_completion_status != snapshot.completion_status
        ):
            raise ValueError("stored live snapshot metadata is inconsistent")
        return snapshot

    @staticmethod
    def _duration(now: datetime, job: LiveIndicatorJob) -> float:
        return max(0, (now - (job.started_at or job.requested_at)).total_seconds())

    def transition(
        self, job_id: str, status: LiveJobStatus, error: str | None = None
    ) -> LiveIndicatorJob:
        with self.store.connection(True) as connection:
            row = connection.execute(
                "SELECT body FROM live_indicator_jobs WHERE id=? AND app_id=?", (job_id, self.APP_ID),
            ).fetchone()
            if not row:
                raise ValueError("unknown live-indicator job")
            job = self._job(row)
            if job.status not in {"pending", "running"}:
                return job
            now = self.store.clock()
            data = job.model_dump()
            data.update(status=status, error=error[:2000] if error else None)
            if status == "running":
                data["started_at"] = now
            else:
                data.update(
                    ended_at=now,
                    duration_seconds=self._duration(now, job),
                    not_promoted_reason=error[:2000] if error else job.not_promoted_reason,
                )
            updated = LiveIndicatorJob.model_validate(data)
            connection.execute(
                "UPDATE live_indicator_jobs SET status=?,body=? WHERE id=? AND app_id=?",
                (updated.status, encoded(updated), updated.job_id, self.APP_ID),
            )
        return updated

    def interrupt_abandoned(self) -> None:
        with self.store.connection() as connection:
            ids = [
                row[0]
                for row in connection.execute(
                    "SELECT id FROM live_indicator_jobs "
                    "WHERE app_id=? AND status IN ('pending','running')", (self.APP_ID,)
                )
            ]
        for job_id in ids:
            self.transition(
                job_id,
                "interrupted",
                "Application stopped before completion. Explicit retry required.",
            )
            self.staging_path(job_id).unlink(missing_ok=True)
            for stream in ("stdout", "stderr"):
                self.diagnostic_path(job_id, stream).unlink(missing_ok=True)

    def validate_snapshot(
        self, job: LiveIndicatorJob,
        snapshot: LiveEvaluationSnapshot | LowVolatilityLiveEvaluationSnapshot | DipLiveEvaluationSnapshot | CrashTwapLiveEvaluationSnapshot,
    ) -> PublishedShortlist | LowVolatilityPublishedShortlist | DipPublishedShortlist | CrashTwapPublishedShortlist:
        if (job.app_id != self.APP_ID or job.mode != self.store.mode or
                snapshot.request.app_id != self.APP_ID):
            raise ValueError("live snapshot belongs to another application")
        if self.APP_ID == "spikescope" and type(snapshot) is not LiveEvaluationSnapshot:
            raise ValueError("wrong application snapshot contract")
        if self.APP_ID == "low-volatility" and type(snapshot) is not LowVolatilityLiveEvaluationSnapshot:
            raise ValueError("wrong application snapshot contract")
        if self.APP_ID in ("dip", "intraday-dip-spike-combined") and type(snapshot) is not DipLiveEvaluationSnapshot:
            raise ValueError("wrong application snapshot contract")
        if self.APP_ID == "crash-twap" and type(snapshot) is not CrashTwapLiveEvaluationSnapshot:
            raise ValueError("wrong application snapshot contract")
        manifest = self.shortlists.manifest(job.shortlist_version)
        if snapshot.request.request_id != job.job_id:
            raise ValueError("live snapshot request ID does not match the queued job")
        if snapshot.request.requested_at < job.requested_at:
            raise ValueError("live snapshot request predates the queued job")
        if snapshot.request.app_id != self.APP_ID or snapshot.shortlist.app_id != self.APP_ID:
            raise ValueError("live snapshot belongs to another application")
        if snapshot.request.shortlist_version != job.shortlist_version:
            raise ValueError("live snapshot shortlist version does not match the queued job")
        if snapshot.shortlist != manifest:
            raise ValueError("embedded shortlist does not match the queued immutable manifest")
        if snapshot.methodology_version != manifest.methodology_version:
            raise ValueError("live snapshot methodology is not supported")
        expected = [parameter.key for parameter in manifest.parameters]
        actual = [result.parameter.key for result in snapshot.results]
        if len(actual) != len(set(actual)) or set(actual) != set(expected):
            raise ValueError("live snapshot does not cover the exact queued parameters")
        return manifest

    def publish(
        self,
        job_id: str,
        snapshot: LiveEvaluationSnapshot | LowVolatilityLiveEvaluationSnapshot | DipLiveEvaluationSnapshot | CrashTwapLiveEvaluationSnapshot,
        staging_path: Path,
    ) -> LiveIndicatorJob:
        job = self.job(job_id)
        self.validate_snapshot(job, snapshot)
        relative = f"snapshots/{job.job_id}.json"
        destination = self.snapshot_path(relative)
        if staging_path.resolve() != self.staging_path(job.job_id):
            raise ValueError("live result was not written to its owned snapshot path")
        if not destination.is_file():
            raise FileNotFoundError("live result was not written to its snapshot path")

        reasons = {
            "partial": "partial_snapshot",
            "failed": "failed_snapshot",
        }
        status: LiveJobStatus = {
            "complete": "completed",
            "partial": "partial",
            "failed": "failed",
        }[snapshot.completion_status]

        with self.store.connection(True) as connection, self.shortlists._lock:
            row = connection.execute(
                "SELECT body FROM live_indicator_jobs WHERE id=? AND app_id=?",
                (job_id, self.APP_ID),
            ).fetchone()
            if row is None:
                raise ValueError("unknown live-indicator job")
            stored = self._job(row)
            if stored.status not in {"pending", "running"}:
                return stored
            # Batch publishers hold this SQLite writer reservation through
            # pointer activation. Check the pointer at the promotion boundary.
            try:
                pointer = self.shortlists.pointer()
                active = self.shortlists.active()
            except (OSError, ValueError):
                pointer, active = None, None
            publication = connection.execute(
                "SELECT pointer_json,projection_state FROM sim_publication WHERE mode=? AND app_id=?",
                (self.store.mode, self.APP_ID),
            ).fetchone()
            projection_ready = publication_projection_ready(publication, pointer)
            promote = (snapshot.completion_status == "complete" and active is not None
                       and active.shortlist_version == job.shortlist_version
                       and snapshot.methodology_version == self.methodology_version
                       and projection_ready)
            reason = ("configuration_projection_pending" if snapshot.completion_status == "complete" and not projection_ready
                      else "shortlist_changed" if snapshot.completion_status == "complete" and not promote
                      else reasons.get(snapshot.completion_status))
            now = self.store.clock()
            updated = LiveIndicatorJob.model_validate(
                {
                    **stored.model_dump(),
                    "status": status,
                    "ended_at": now,
                    "duration_seconds": self._duration(now, stored),
                    "snapshot_run_id": snapshot.run_id,
                    "snapshot_completion_status": snapshot.completion_status,
                    "snapshot_path": relative,
                    "promoted_as_current": promote,
                    "not_promoted_reason": reason,
                    "error": (
                        "Evaluator returned a failed snapshot."
                        if snapshot.completion_status == "failed"
                        else None
                    ),
                }
            )
            connection.execute(
                "UPDATE live_indicator_jobs SET status=?,body=? WHERE id=? AND app_id=?",
                (updated.status, encoded(updated), updated.job_id, self.APP_ID),
            )
            if promote:
                connection.execute(
                    "INSERT INTO live_indicator_current "
                    "(app_id,job_id,shortlist_version,snapshot_path,promoted_at) "
                    "VALUES(?,?,?,?,?) ON CONFLICT(app_id) DO UPDATE SET "
                    "job_id=excluded.job_id,shortlist_version=excluded.shortlist_version,"
                    "snapshot_path=excluded.snapshot_path,promoted_at=excluded.promoted_at",
                    (
                        self.APP_ID,
                        updated.job_id,
                        updated.shortlist_version,
                        relative,
                        now.isoformat(),
                    ),
                )
            # Commit while the pointer lock is still held. Deactivation and
            # publication cannot overtake the final active-version check.
            connection.commit()
        return updated

    def current_snapshot(self) -> tuple[LiveEvaluationSnapshot | LowVolatilityLiveEvaluationSnapshot | DipLiveEvaluationSnapshot | CrashTwapLiveEvaluationSnapshot, dict] | None:
        with self.store.connection() as connection:
            row = connection.execute(
                "SELECT job_id,shortlist_version,snapshot_path,promoted_at "
                "FROM live_indicator_current WHERE app_id=?",
                (self.APP_ID,),
            ).fetchone()
        if not row:
            return None
        snapshot = self.parse_snapshot(self.snapshot_path(row["snapshot_path"]).read_bytes())
        job = self.job(row["job_id"])
        self.validate_snapshot(job, snapshot)
        if (
            not job.promoted_as_current
            or job.snapshot_completion_status != "complete"
            or snapshot.completion_status != "complete"
            or job.snapshot_path != row["snapshot_path"]
            or job.shortlist_version != row["shortlist_version"]
        ):
            raise ValueError("current live snapshot pointer is inconsistent")
        return snapshot, dict(row)

    @staticmethod
    def _counts(snapshot: LiveEvaluationSnapshot | CrashTwapLiveEvaluationSnapshot) -> dict[str, int]:
        return {
            **({"short_parameter_count":snapshot.short_parameter_count,"short_market_count":snapshot.short_market_count} if hasattr(snapshot,"short_parameter_count") else {}),
            "buy_parameter_count": snapshot.triggered_parameter_count,
            "buy_market_count": snapshot.triggered_market_count,
            "no_buy_count": sum(result.state in {"NO BUY", "NO SIGNAL"} for result in snapshot.results),
            "unavailable_count": sum(
                result.state == "UNAVAILABLE" for result in snapshot.results
            ),
        }

    def status(self) -> dict:
        pointer_error = False
        try:
            pointer = self.shortlists.pointer()
            active = self.shortlists.active()
        except (OSError, ValueError):
            pointer, active = None, None
            pointer_error = True
        with self.store.connection() as connection:
            publication = connection.execute(
                "SELECT pointer_json,projection_state FROM sim_publication WHERE mode=? AND app_id=?",
                (self.store.mode, self.APP_ID),
            ).fetchone()
        configuration_ready = (not pointer_error
                               and publication_projection_ready(publication, pointer))
        methodology_supported = active is None or active.methodology_version == self.methodology_version
        if active is None:
            active_market_count = 0
        elif self.APP_ID in {"crash-twap", "combined-twap", "combined-twap-long-short"}:
            active_market_count = len({symbol for parameter in active.parameters
                                       for symbol in parameter.altcoins})
        elif self.APP_ID == 'spike-twap':
            active_market_count = len({symbol for parameter in active.parameters for symbol in parameter.settings.altcoins})
        else:
            active_market_count = len({parameter.symbol for parameter in active.parameters})
        current = self.current_snapshot()
        active_job = self.active_job()
        latest_attempt = self.latest_attempt()
        metadata = None
        if current:
            snapshot, pointer = current
            evaluated_date = latest_completed_utc_daily_candle(snapshot.calculated_at)
            expected_date = latest_completed_utc_daily_candle(self.store.clock())
            active_version = active.shortlist_version if active else None
            active_match = snapshot.request.shortlist_version == active_version and methodology_supported
            date_match = evaluated_date == expected_date
            fresh = active_match and date_match and configuration_ready
            raw_counts = self._counts(snapshot)
            if not configuration_ready:
                freshness_state = "configuration_projection_pending"
            elif not active_match:
                freshness_state = "inactive_version"
            elif not date_match:
                freshness_state = "stale_candle"
            else:
                freshness_state = "fresh"
            metadata = {
                "job_id": pointer["job_id"],
                "snapshot_run_id": snapshot.run_id,
                "shortlist_version": snapshot.request.shortlist_version,
                "completion_status": snapshot.completion_status,
                "calculated_at": snapshot.calculated_at.isoformat(),
                "evaluated_completed_candle_date": evaluated_date.isoformat(),
                "expected_completed_candle_date": expected_date.isoformat(),
                "raw_counts": raw_counts,
                "actionable_buy_parameter_count": (
                    raw_counts["buy_parameter_count"] if fresh else 0
                ),
                "actionable_buy_market_count": (
                    raw_counts["buy_market_count"] if fresh else 0
                ),
                "freshness": {
                    "state": freshness_state,
                    "is_fresh": fresh,
                    "is_active_shortlist_version": active_match,
                    "is_latest_completed_candle": date_match,
                },
                "promoted_at": pointer["promoted_at"],
            }
        return {
            "app_id": self.APP_ID,
            "mode": self.store.mode,
            "active_shortlist_version": active.shortlist_version if active else None,
            "active_shortlist_parameter_count": len(active.parameters) if active else 0,
            "active_methodology_supported": methodology_supported,
            "active_shortlist_market_count": active_market_count,
            "configuration_projection_state": "complete" if configuration_ready else "pending",
            "active_job": active_job.model_dump(mode="json") if active_job else None,
            "latest_attempt": (
                latest_attempt.model_dump(mode="json") if latest_attempt else None
            ),
            "current_snapshot": metadata,
        }
