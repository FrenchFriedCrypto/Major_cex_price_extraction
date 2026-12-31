"""Whole-batch Dip shortlist review and immutable publication."""

from __future__ import annotations

import hashlib
import json
from datetime import datetime, timezone
from pathlib import Path

from .db import ConcurrencyConflict
from .dip import DipParameterKey, DipRepository
from .output_contracts import (
    DIP_METHODOLOGY_VERSION,
    DipParameterIdentity,
    DipPublishedShortlist,
    ResearchArtifactProvenance,
)
from .research import ResearchUnavailable
from .shortlists import ShortlistManifestStore


class DipBatchPublisher:
    MAX_BATCH_PARAMETERS = 10_000
    FIELDS = ("symbol", "analysis", "threshold_fraction", "horizon_days",
              "signal_mode", "crossings_only")

    def __init__(self, annotations, repository: DipRepository,
                 manifests: ShortlistManifestStore, clock):
        if manifests.app_id != repository.app_id:
            raise ValueError("Dip publisher requires Dip storage")
        self.app_id = repository.app_id
        self.annotations = annotations
        self.repository = repository
        self.manifests = manifests
        self.clock = clock

    @staticmethod
    def _state_identity(state):
        return tuple(state.get(name) for name in
                     ("path", "size_bytes", "modified_ns", "sha256"))

    @staticmethod
    def _same_instant(value, expected: datetime) -> bool:
        try:
            parsed = value if isinstance(value, datetime) else datetime.fromisoformat(
                str(value).replace("Z", "+00:00"))
            return (parsed.tzinfo is not None and parsed.utcoffset() is not None
                    and parsed.astimezone(timezone.utc) == expected.astimezone(timezone.utc))
        except (TypeError, ValueError):
            return False

    @classmethod
    def _identity(cls, row):
        source = (row.get("saved_parameter_identity") if "parameter_token" in row
                  else {field: row[field] for field in cls.FIELDS})
        parameter = DipParameterIdentity.model_validate(source)
        if "parameter_token" in row and row.get("symbol") != parameter.symbol:
            raise ValueError("saved identity symbol disagrees with its annotation")
        key = DipParameterKey(*parameter.key)
        return parameter, key

    def _artifact_and_presence(self, keys):
        before = self.repository.file_state(with_hash=True)
        if not before.get("available") or not before.get("sha256"):
            raise ResearchUnavailable(before.get("error") or before.get("hash_error")
                                      or "Dip research artifact is unavailable")
        metadata = self.repository.metadata()
        grid = metadata.get("parameter_grid") or {}
        if metadata.get("storage_schema_version") != 3:
            raise ValueError("Unsupported Dip artifact storage schema")
        if metadata.get("methodology_version") != DIP_METHODOLOGY_VERSION:
            raise ValueError("Unsupported Dip artifact methodology")
        if metadata.get("source_timeframe") != "5m" or grid.get("bars_per_day") != 288:
            raise ValueError("Dip artifact must use complete 288-bar UTC days from 5m candles")
        if any(not key.symbol.endswith("USDT") for key in keys):
            raise ValueError("Dip publication requires USDT markets")
        present = self.repository.existing_keys(keys)
        after = self.repository.file_state(with_hash=True)
        if self._state_identity(before) != self._state_identity(after):
            raise ConcurrencyConflict("Research artifact changed during validation; refresh and review again.")
        provenance = ResearchArtifactProvenance(
            artifact_path=str(Path(after["path"]).resolve()),
            artifact_sha256=after["sha256"],
            artifact_schema_version=metadata["storage_schema_version"],
            generated_at=metadata["generated_at_utc"],
        )
        return provenance, present, after, metadata

    def validate_receipt(self, manifest, review):
        if (not isinstance(review, dict) or review.get("schema_version") != 1
                or review.get("app_id") != self.app_id or review.get("mode") != self.manifests.mode
                or review.get("shortlist_version") != manifest.shortlist_version
                or review.get("source_artifact") != manifest.source_artifact.model_dump(mode="json")
                or review.get("reviewed_at") != manifest.created_at.isoformat()):
            raise ValueError("Saved batch review failed its identity check")
        rows = review.get("annotations")
        if not isinstance(rows, list):
            raise ValueError("Saved batch review has no annotations")
        identities = []
        for row in rows:
            if not isinstance(row, dict) or row.get("state") != "shortlisted":
                raise ValueError("Saved batch review has an invalid annotation")
            parameter, key = self._identity(row)
            if row.get("parameter_token") != key.token:
                raise ValueError("Saved batch review has an invalid identity token")
            identities.append(parameter.key)
        if len(identities) != len(set(identities)) or identities != [
                item.key for item in manifest.parameters]:
            raise ValueError("Saved batch review parameters do not match the manifest")
        expected = self._batch_id(review["source_artifact"], rows)
        if review.get("batch_id") != expected:
            raise ValueError("Saved batch review fingerprint does not match its contents")

    def _batch_id(self, source, annotations):
        contents = {"app_id": self.app_id, "mode": self.manifests.mode,
                    "methodology_version": DIP_METHODOLOGY_VERSION,
                    "source_artifact": source, "annotations": annotations}
        return hashlib.sha256(json.dumps(contents, sort_keys=True,
                                         allow_nan=False).encode()).hexdigest()

    def preview_batch(self, connection=None):
        annotations = self.annotations.shortlisted_research_snapshot(connection, app_id=self.app_id)

        def sort_key(row):
            try:
                return (0, self._identity(row)[0].key)
            except (KeyError, TypeError, ValueError):
                return (1, str(row.get("parameter_token", "")))

        ordered = sorted(annotations, key=sort_key)
        ordered = json.loads(json.dumps(ordered, default=str, allow_nan=True), parse_constant=str)
        entries, keys, errors = [], [], []
        if not ordered:
            errors.append("Shortlist at least one Dip parameter first.")
        if len(ordered) > self.MAX_BATCH_PARAMETERS:
            errors.append(f"The batch has {len(ordered):,} parameters; the supported maximum is 10,000. Reduce the shortlist before publishing.")
        for row in ordered:
            try:
                parameter, key = self._identity(row)
                if row.get("parameter_token") != key.token:
                    raise ValueError("stored token does not match its six-field identity")
                keys.append(key)
                identity = parameter.model_dump(mode="json")
                problem = None
            except (KeyError, TypeError, ValueError) as exc:
                key, identity = None, {}
                problem = f"Invalid parameter identity: {exc}; re-review required"
                errors.append(f"{row.get('parameter_token', '')}: {problem}.")
            entries.append(dict(identity, token=key.token if key else row.get("parameter_token", ""),
                                problem=problem, annotation_version=row.get("version")))
        if len({key.token for key in keys}) != len(keys):
            errors.append("The batch contains duplicate parameter identities.")

        provenance, present, source_state, metadata = None, set(), None, None
        try:
            provenance, present, source_state, metadata = self._artifact_and_presence(
                keys if len(ordered) <= self.MAX_BATCH_PARAMETERS else [])
            if provenance.generated_at > self.clock():
                errors.append("The research dataset generation is in the future.")
        except (ResearchUnavailable, ConcurrencyConflict, ValueError, OSError, KeyError, TypeError) as exc:
            errors.append(f"Research dataset cannot be validated: {exc}")
        for entry, row in zip(entries, ordered):
            if entry["problem"] is None:
                entry["problem"] = (
                    "Dataset unavailable; presence not validated" if provenance is None else
                    None if entry["token"] in present else "Missing from the current research dataset")
                if entry["problem"] and provenance is not None:
                    errors.append(f"{entry['token']}: {entry['problem']}.")
            entry["result_missing"] = bool(provenance is not None and entry["token"] not in present)
            entry["review_changed"] = bool(provenance and (
                not self._same_instant(row.get("artifact_generated_at"), provenance.generated_at)
                or row.get("methodology_version") != DIP_METHODOLOGY_VERSION))
        source = provenance.model_dump(mode="json") if provenance else None
        batch_id = self._batch_id(source, ordered)
        pointer_before = self.manifests.pointer_fingerprint()
        status = self.manifests.status()
        if self.manifests.pointer_fingerprint() != pointer_before:
            errors.append("Published snapshot changed while loading. Refresh before confirming.")
        active = status["active"]
        already_published = False
        if active:
            review_path = self.manifests.review_path(active["shortlist_version"])
            if review_path.is_file():
                try:
                    review = json.loads(review_path.read_text(encoding="utf-8"))
                    self.validate_receipt(self.manifests.manifest(active["shortlist_version"]), review)
                    already_published = review.get("batch_id") == batch_id
                except (OSError, ValueError, TypeError, KeyError) as exc:
                    errors.append(f"Saved batch review cannot be validated: {exc}")
        last = status["last_published"]
        previous = {DipParameterKey(*self._identity(item)[0].key).token
                    for item in last["parameters"]} if last else set()
        current = {entry["token"] for entry in entries if "symbol" in entry}
        if len(current) != sum("symbol" in entry for entry in entries):
            errors.append("The batch contains duplicate resolved parameter identities.")
        return dict(
            batch_id=batch_id, expected_pointer=pointer_before,
            count=len(ordered), market_count=len({key.symbol for key in keys}),
            parameters=entries, source_artifact=source, source_state=source_state,
            completion_context=({field: metadata.get(field) for field in (
                "completion_status", "expected_evaluations", "completed_evaluations",
                "skipped_evaluations", "failed_evaluations")} if metadata else None),
            annotations=ordered, errors=errors,
            can_publish=bool(ordered) and not errors and not already_published,
            already_published=already_published,
            added=sorted(current - previous), removed=sorted(previous - current),
            retained=sorted(current & previous),
            review_changed_count=sum(item["review_changed"] for item in entries),
            shortlist_status=status,
        )

    def publish_batch(self, *, batch_id: str, expected_pointer: str):
        with self.annotations.connection(True) as connection:
            batch = self.preview_batch(connection)
            if batch["batch_id"] != batch_id:
                raise ConcurrencyConflict("The shortlisted batch or research dataset changed. Refresh and review again.")
            if batch["expected_pointer"] != expected_pointer:
                raise ConcurrencyConflict("Published snapshot changed. Refresh and review again.")
            if not batch["can_publish"]:
                if batch["already_published"]:
                    raise ValueError("This exact reviewed batch is already active.")
                raise ValueError("Batch validation failed. " + " ".join(batch["errors"]))
            parameters = [DipParameterIdentity(**{field: item[field] for field in self.FIELDS})
                          for item in batch["parameters"]]
            manifest = DipPublishedShortlist.publish(
                app_id=self.app_id, methodology_version=DIP_METHODOLOGY_VERSION,
                created_at=self.clock(),
                source_artifact=ResearchArtifactProvenance.model_validate(batch["source_artifact"]),
                parameters=parameters)
            self.manifests.archive_artifact(
                self.repository.path, manifest.source_artifact.artifact_sha256)

            def verify_source():
                current = self.repository.file_state(with_hash=True)
                if (not current.get("available") or
                        self._state_identity(current) != self._state_identity(batch["source_state"])):
                    raise ConcurrencyConflict("Research dataset changed during publication. Refresh and review again.")
                if self.manifests.pointer_fingerprint() != expected_pointer:
                    raise ConcurrencyConflict("Published snapshot changed during publication. Refresh and review again.")

            receipt = dict(schema_version=1, app_id=self.app_id, mode=self.manifests.mode,
                           batch_id=batch_id, reviewed_at=manifest.created_at.isoformat(),
                           shortlist_version=manifest.shortlist_version,
                           source_artifact=batch["source_artifact"], annotations=batch["annotations"])
            return self.manifests.publish(
                manifest, expected_pointer=expected_pointer, review=receipt,
                before_activate=verify_source)
