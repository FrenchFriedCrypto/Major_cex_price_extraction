"""Immutable shortlist publication for research applications.

The filesystem layout and active pointer are shared infrastructure. Selection
and artifact validation use app-specific publishers and typed manifests.
"""
from __future__ import annotations

import hashlib
import json
import re
import threading
import os
from uuid import uuid4
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Literal, Sequence

from pydantic import AwareDatetime, BaseModel, ConfigDict

from .intraday_apps import INTRADAY_APPS
from .db import ConcurrencyConflict
from .output_contracts import (
    AppId,
    PublishedShortlist,
    ResearchArtifactProvenance,
    SPIKESCOPE_METHODOLOGY_VERSION,
    LOW_VOLATILITY_METHODOLOGY_VERSION,
    DIP_METHODOLOGY_VERSION,
    CRASH_TWAP_METHODOLOGY_VERSION,
    Sha256,
    SpikeScopeParameterIdentity,
    LowVolatilityPublishedShortlist,
    DipPublishedShortlist,
    CrashTwapPublishedShortlist,
    parse_published_shortlist,
)
from .research import ParameterKey, ResearchRepository
from core.combined_twap_identity import METHODOLOGY as COMBINED_METHODOLOGY
from .study_contracts import STUDY_METHODS


class ActiveShortlistPointer(BaseModel):
    """Mutable pointer written directly; version manifests stay immutable."""

    model_config = ConfigDict(extra="forbid", frozen=True)
    schema_version: Literal[1] = 1
    app_id: AppId
    shortlist_version: Sha256 | None
    updated_at: AwareDatetime
    last_published_version: Sha256 | None = None


class ShortlistManifestStore:
    """Mode-isolated, app-owned storage for immutable shortlist manifests."""

    _VERSION_PATTERN = re.compile(r"^[0-9a-f]{64}$")
    _SUPPORTED_METHODOLOGIES = {
        "spikescope": SPIKESCOPE_METHODOLOGY_VERSION,
        "low-volatility": LOW_VOLATILITY_METHODOLOGY_VERSION,
        **dict.fromkeys(INTRADAY_APPS, DIP_METHODOLOGY_VERSION),
        "crash-twap": CRASH_TWAP_METHODOLOGY_VERSION,
        **COMBINED_METHODOLOGY,
        **STUDY_METHODS,
    }

    def __init__(self, runtime_root: str | Path, mode: str, app_id: AppId, clock):
        if mode not in {"demo", "real"}:
            raise ValueError("shortlist storage requires explicit demo or real mode")
        if app_id not in self._SUPPORTED_METHODOLOGIES:
            raise ValueError("unsupported shortlist application")
        self.mode = mode
        self.app_id = app_id
        self.clock = clock
        self.owner_store = None
        self.activation_handler = None
        self.root = Path(runtime_root).resolve() / mode / "shortlists" / app_id
        self.versions = self.root / "versions"
        self.active_path = self.root / "active.json"
        self.versions.mkdir(parents=True, exist_ok=True)
        # Publication's after-commit pointer projection re-enters this lock.
        # Recovery and activation must not project different revisions at once.
        self._lock = threading.RLock()

    @staticmethod
    def _serialized(model: BaseModel) -> str:
        return model.model_dump_json(indent=2) + "\n"

    @staticmethod
    def _atomic_write(path: Path, text: str) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        temporary = path.with_name(path.name + '.' + uuid4().hex + '.tmp')
        try:
            with temporary.open('x', encoding='utf-8', newline='\n') as output:
                output.write(text)
                output.flush()
                os.fsync(output.fileno())
            os.replace(temporary, path)
        finally:
            temporary.unlink(missing_ok=True)

    def _check_owner(self):
        if self.owner_store is not None:
            self.owner_store.ownership.check(self.owner_store.root, self.mode)

    def version_path(self, shortlist_version: str) -> Path:
        if not self._VERSION_PATTERN.fullmatch(shortlist_version):
            raise ValueError("invalid shortlist version")
        return self.versions / f"{shortlist_version}.json"

    def manifest(self, shortlist_version: str) -> PublishedShortlist | LowVolatilityPublishedShortlist | DipPublishedShortlist | CrashTwapPublishedShortlist:
        path = self.version_path(shortlist_version)
        if not path.is_file():
            raise FileNotFoundError("shortlist version was not found")
        manifest = parse_published_shortlist(path.read_bytes())
        if manifest.app_id != self.app_id:
            raise ValueError("shortlist manifest belongs to another application")
        if manifest.shortlist_version != shortlist_version:
            raise ValueError("shortlist manifest version does not match its saved path")
        return manifest

    def pointer(self) -> ActiveShortlistPointer | None:
        if not self.active_path.is_file():
            return None
        pointer = ActiveShortlistPointer.model_validate_json(
            self.active_path.read_bytes()
        )
        if pointer.app_id != self.app_id:
            raise ValueError("active shortlist pointer belongs to another application")
        return pointer

    def active(self) -> PublishedShortlist | LowVolatilityPublishedShortlist | DipPublishedShortlist | CrashTwapPublishedShortlist | None:
        if self.owner_store is not None:
            with self.owner_store.connection() as c:
                desired = c.execute('SELECT pointer_json,projection_state FROM sim_publication WHERE mode=? AND app_id=?', (self.mode, self.app_id)).fetchone()
            if desired:
                current = self.pointer()
                if desired['projection_state'] != 'complete' or current is None or current.model_dump(mode='json') != json.loads(desired['pointer_json']):
                    raise ValueError('configuration_projection_pending')
        pointer = self.pointer()
        if pointer is None or pointer.shortlist_version is None:
            return None
        return self.manifest(pointer.shortlist_version)

    def pointer_fingerprint(self) -> str:
        pointer = self.pointer()
        body = pointer.model_dump(mode="json") if pointer else None
        return hashlib.sha256(json.dumps(body, sort_keys=True).encode()).hexdigest()

    def artifact_path(self, artifact_sha256: str) -> Path:
        if not self._VERSION_PATTERN.fullmatch(artifact_sha256):
            raise ValueError("invalid research artifact hash")
        return self.root / "research-artifacts" / f"{artifact_sha256}.duckdb"

    def archive_artifact(self, source: Path, artifact_sha256: str) -> Path:
        """Retain source bytes before publication; identical IDs share a copy."""
        self._check_owner()
        destination = self.artifact_path(artifact_sha256)
        destination.parent.mkdir(parents=True, exist_ok=True)
        if destination.is_file():
            return destination
        before = source.stat()
        marker = (before.st_dev, before.st_ino, before.st_size, before.st_mtime_ns)
        with source.open("rb") as current, destination.open("xb") as output:
            for block in iter(lambda: current.read(1024 * 1024), b""):
                output.write(block)
        after = source.stat()
        if (after.st_dev, after.st_ino, after.st_size, after.st_mtime_ns) != marker:
            destination.unlink(missing_ok=True)
            raise ConcurrencyConflict("Research dataset changed while saving the snapshot. Refresh and review again.")
        return destination

    def review_path(self, shortlist_version: str) -> Path:
        self.version_path(shortlist_version)  # Validate before constructing a path.
        return self.root / "reviews" / f"{shortlist_version}.json"

    def publish(self, manifest: PublishedShortlist | LowVolatilityPublishedShortlist | DipPublishedShortlist | CrashTwapPublishedShortlist, *, expected_pointer=None,
                review=None, before_activate=None) -> PublishedShortlist | LowVolatilityPublishedShortlist | DipPublishedShortlist | CrashTwapPublishedShortlist:
        self._check_owner()
        manifest = parse_published_shortlist(manifest.model_dump_json())
        if manifest.app_id != self.app_id:
            raise ValueError("cannot publish a shortlist for another application")
        if manifest.methodology_version != self._SUPPORTED_METHODOLOGIES[self.app_id]:
            raise ValueError("unsupported shortlist methodology version")
        version_path = self.version_path(manifest.shortlist_version)
        serialized = self._serialized(manifest)
        with self._lock:
            if expected_pointer is not None and self.pointer_fingerprint() != expected_pointer:
                raise ConcurrencyConflict("Published snapshot changed. Refresh and review the replacement again.")
            if review is not None:
                review_path = self.review_path(manifest.shortlist_version)
                review_text = json.dumps(review, indent=2, sort_keys=True, allow_nan=False) + "\n"
                if review_path.exists() and review_path.read_text(encoding="utf-8") != review_text:
                    raise ValueError("immutable batch review has conflicting contents")
                if not review_path.exists():
                    self._atomic_write(review_path, review_text)
            if version_path.exists():
                existing = parse_published_shortlist(version_path.read_bytes())
                if existing != manifest:
                    raise ValueError("immutable shortlist version has conflicting contents")
            else:
                self._atomic_write(version_path, serialized)
            pointer = ActiveShortlistPointer(
                app_id=self.app_id,
                shortlist_version=manifest.shortlist_version,
                updated_at=self.clock(),
                last_published_version=manifest.shortlist_version,
            )
            if before_activate:
                before_activate()
            if self.activation_handler is not None:
                self.activation_handler(pointer, manifest)
            else:
                self._atomic_write(self.active_path, self._serialized(pointer))
        return manifest

    def deactivate(self, *, expected_pointer=None) -> ActiveShortlistPointer:
        self._check_owner()
        with self._lock:
            if expected_pointer is not None and self.pointer_fingerprint() != expected_pointer:
                raise ConcurrencyConflict("Published snapshot changed. Refresh before deactivating.")
            previous = self.pointer()
            if previous is not None and previous.shortlist_version is None:
                return previous
            pointer = ActiveShortlistPointer(
                app_id=self.app_id,
                shortlist_version=None,
                updated_at=self.clock(),
                last_published_version=(previous.shortlist_version or previous.last_published_version) if previous else None,
            )
            if self.activation_handler is not None:
                self.activation_handler(pointer, None)
            else:
                self._atomic_write(self.active_path, self._serialized(pointer))
        return pointer

    def list_versions(self) -> list[PublishedShortlist | LowVolatilityPublishedShortlist | DipPublishedShortlist | CrashTwapPublishedShortlist]:
        manifests = [
            self.manifest(path.stem)
            for path in self.versions.glob("*.json")
            if self._VERSION_PATTERN.fullmatch(path.stem)
        ]
        return sorted(
            manifests,
            key=lambda item: (item.created_at, item.shortlist_version),
            reverse=True,
        )

    def status(self) -> dict[str, Any]:
        active = self.active()
        active_version = active.shortlist_version if active else None
        versions = self.list_versions()
        pointer = self.pointer()
        last_version = (pointer.shortlist_version or pointer.last_published_version) if pointer else None
        last = self.manifest(last_version) if last_version else None
        return {
            "active": active.model_dump(mode="json") if active else None,
            "last_published": last.model_dump(mode="json") if last else None,
            "last_artifact_saved": bool(last and self.artifact_path(last.source_artifact.artifact_sha256).is_file()),
            "versions": [
                {
                    "shortlist_version": manifest.shortlist_version,
                    "created_at": manifest.created_at.isoformat(),
                    "parameter_count": len(manifest.parameters),
                    "market_count": (0 if manifest.app_id == "crash-twap" else len(
                        {symbol for parameter in manifest.parameters for symbol in parameter.settings.altcoins}
                    ) if manifest.app_id == 'spike-twap' else len(
                        {parameter.symbol for parameter in manifest.parameters}
                    )),
                    **({"benchmark_count": len({parameter.benchmark_symbol for parameter in manifest.parameters}),
                        "candidate_universe_count": len({symbol for parameter in manifest.parameters for symbol in parameter.altcoins})}
                       if manifest.app_id == "crash-twap" else {}),
                    "methodology_version": manifest.methodology_version,
                    "source_artifact": manifest.source_artifact.model_dump(mode="json"),
                    "is_active": manifest.shortlist_version == active_version,
                    "artifact_saved": self.artifact_path(manifest.source_artifact.artifact_sha256).is_file(),
                    "batch_review_saved": self.review_path(manifest.shortlist_version).is_file(),
                }
                for manifest in versions
            ],
        }


class SpikeScopeShortlistPublisher:
    """Validate reviewed SpikeScope identities and publish their manifest."""

    MAX_PARAMETERS = 100

    def __init__(
        self,
        annotations,
        repository: ResearchRepository,
        manifests: ShortlistManifestStore,
        clock,
    ):
        self.annotations = annotations
        self.repository = repository
        self.manifests = manifests
        self.clock = clock

    @staticmethod
    def _canonical_keys(parameter_keys: Sequence[str]) -> list[ParameterKey]:
        if not 1 <= len(parameter_keys) <= SpikeScopeShortlistPublisher.MAX_PARAMETERS:
            raise ValueError("select between 1 and 100 parameter identities")
        parsed = [ParameterKey.parse(value) for value in parameter_keys]
        identities = [
            (key.symbol, key.window_days, key.target_return_pct, key.forward_days)
            for key in parsed
        ]
        if len(set(identities)) != len(identities):
            raise ValueError("shortlist selection contains duplicate parameter identities")
        return sorted(
            parsed,
            key=lambda key: (
                key.symbol,
                key.window_days,
                key.target_return_pct,
                key.forward_days,
            ),
        )

    @staticmethod
    def _same_instant(value: str | datetime | None, expected: datetime) -> bool:
        if value is None:
            return False
        try:
            parsed = value if isinstance(value, datetime) else datetime.fromisoformat(
                value.replace("Z", "+00:00")
            )
            if parsed.tzinfo is None or parsed.utcoffset() is None:
                return False
            return parsed.astimezone(timezone.utc) == expected.astimezone(timezone.utc)
        except (TypeError, ValueError):
            return False

    @staticmethod
    def _state_identity(state: dict[str, Any]) -> tuple[Any, ...]:
        return (
            state.get("path"),
            state.get("size_bytes"),
            state.get("modified_ns"),
            state.get("sha256"),
        )

    def _artifact_and_presence(
        self, keys: Sequence[ParameterKey]
    ) -> tuple[ResearchArtifactProvenance, set[str]]:
        before = self.repository.file_state(with_hash=True)
        if not before.get("available"):
            raise ValueError(before.get("error") or "research artifact is unavailable")
        if not before.get("sha256"):
            raise ValueError(
                before.get("hash_error") or "research artifact SHA-256 is unavailable"
            )
        metadata = self.repository.metadata()
        present = self.repository.existing_keys(keys)
        after = self.repository.file_state(with_hash=True)
        if self._state_identity(before) != self._state_identity(after):
            raise ValueError(
                "research artifact changed during shortlist validation; preview again"
            )
        return ResearchArtifactProvenance(
            artifact_path=str(Path(after["path"]).resolve()),
            artifact_sha256=after["sha256"],
            artifact_schema_version=int(metadata["storage_schema_version"]),
            generated_at=metadata["generated_at_utc"],
        ), present

    def _validate(
        self,
        parameter_keys: Sequence[str],
        *,
        expected_artifact_sha256: str | None = None,
        expected_artifact_generated_at: datetime | None = None,
        expected_annotation_versions: dict[str, int] | None = None,
    ) -> tuple[
        list[ParameterKey],
        list[SpikeScopeParameterIdentity],
        ResearchArtifactProvenance,
        list[dict[str, Any]],
    ]:
        keys = self._canonical_keys(parameter_keys)
        canonical_tokens = [key.token for key in keys]
        provenance, present = self._artifact_and_presence(keys)

        if expected_artifact_sha256 is not None and (
            provenance.artifact_sha256 != expected_artifact_sha256
            or expected_artifact_generated_at is None
            or provenance.generated_at != expected_artifact_generated_at
        ):
            raise ValueError(
                "research artifact changed since preview; preview the selection again"
            )

        missing = [token for token in canonical_tokens if token not in present]
        if missing:
            raise ValueError(
                "selected parameter identity is missing from the current research artifact: "
                + ", ".join(missing)
            )

        rows, total, _, _ = self.annotations.research_annotations(
            keys=keys, page_size=self.MAX_PARAMETERS
        )
        if total != len(keys):
            raise ValueError(
                "every selected parameter identity must have a research annotation"
            )
        mapped = {
            ParameterKey(
                row["symbol"],
                row["window_days"],
                row["target_return_pct"],
                row["forward_days"],
            ).token: row
            for row in rows
        }

        if expected_annotation_versions is not None and set(
            expected_annotation_versions
        ) != set(canonical_tokens):
            raise ValueError(
                "annotation expectations must exactly match the selected identities"
            )

        ordered_annotations = []
        for token in canonical_tokens:
            annotation = mapped[token]
            if annotation["state"] != "shortlisted":
                raise ValueError(
                    f"selected parameter is no longer marked Shortlisted: {token}"
                )
            reviewed_generation = annotation.get("artifact_generated_at")
            if reviewed_generation is None:
                raise ValueError(
                    f"selected parameter has a stale review with no artifact generation: {token}"
                )
            if not self._same_instant(reviewed_generation, provenance.generated_at):
                raise ValueError(
                    f"selected parameter was reviewed against a changed artifact: {token}"
                )
            if (
                expected_annotation_versions is not None
                and int(annotation["version"])
                != expected_annotation_versions[token]
            ):
                raise ValueError(
                    f"selected parameter annotation changed since preview: {token}"
                )
            ordered_annotations.append(annotation)

        parameters = [
            SpikeScopeParameterIdentity(
                symbol=key.symbol,
                window_days=key.window_days,
                target_return_pct=key.target_return_pct,
                forward_days=key.forward_days,
            )
            for key in keys
        ]
        return keys, parameters, provenance, ordered_annotations

    def preview(self, parameter_keys: Sequence[str]) -> dict[str, Any]:
        keys, parameters, provenance, annotations = self._validate(parameter_keys)
        provenance_json = provenance.model_dump(mode="json")
        publication_request = {
            "parameter_keys": [key.token for key in keys],
            "expected_artifact_sha256": provenance.artifact_sha256,
            "expected_artifact_generated_at": provenance_json["generated_at"],
            "annotation_versions": [
                {"parameter_key": key.token, "version": int(annotation["version"])}
                for key, annotation in zip(keys, annotations)
            ],
        }
        return {
            "app_id": "spikescope",
            "methodology_version": SPIKESCOPE_METHODOLOGY_VERSION,
            "count": len(parameters),
            "markets": sorted({parameter.symbol for parameter in parameters}),
            "parameters": [parameter.model_dump(mode="json") for parameter in parameters],
            "source_artifact": provenance_json,
            "publication_request": publication_request,
        }

    def publish(
        self,
        parameter_keys: Sequence[str],
        *,
        expected_artifact_sha256: str,
        expected_artifact_generated_at: datetime,
        annotation_versions: Sequence[dict[str, Any]],
    ) -> PublishedShortlist:
        expected_versions: dict[str, int] = {}
        for item in annotation_versions:
            token = ParameterKey.parse(str(item["parameter_key"])).token
            if token in expected_versions:
                raise ValueError("duplicate annotation version expectation")
            expected_versions[token] = int(item["version"])
        _, parameters, provenance, _ = self._validate(
            parameter_keys,
            expected_artifact_sha256=expected_artifact_sha256,
            expected_artifact_generated_at=expected_artifact_generated_at,
            expected_annotation_versions=expected_versions,
        )
        manifest = PublishedShortlist.publish(
            app_id="spikescope",
            methodology_version=SPIKESCOPE_METHODOLOGY_VERSION,
            created_at=self.clock(),
            source_artifact=provenance,
            parameters=parameters,
        )
        return self.manifests.publish(manifest)
