"""Whole-batch, app-owned Crash TWAP shortlist publication."""

from __future__ import annotations

import hashlib
import json
from datetime import date, datetime, timezone

from .crash_twap import CrashTwapRepository, saved_crash_key
from .db import ConcurrencyConflict
from .output_contracts import (
    CRASH_TWAP_METHODOLOGY_VERSION,
    CrashTwapArtifactProvenance,
    CrashTwapLiveDecisionPolicy,
    CrashTwapPublishedShortlist,
)
from .research import ResearchUnavailable
from .shortlists import ShortlistManifestStore


class CrashTwapBatchPublisher:
    MAX_BATCH_PARAMETERS = 10_000

    def __init__(self, annotations, repository: CrashTwapRepository,
                 manifests: ShortlistManifestStore, clock):
        if manifests.app_id != "crash-twap":
            raise ValueError("Crash TWAP publisher requires Crash TWAP storage")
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

    @staticmethod
    def _policy():
        return CrashTwapLiveDecisionPolicy(
            policy_version="crash-twap.next-open-slice.v1",
            target_open_offset_days=1, missing_input_policy="conservative",
            historical_evidence_policy="unbounded",
        )

    def _batch_id(self, source, replay_start, annotations):
        contents = dict(app_id="crash-twap", mode=self.manifests.mode,
                        methodology_version=CRASH_TWAP_METHODOLOGY_VERSION,
                        source_artifact=source, replay_start_date=replay_start,
                        decision_policy=self._policy().model_dump(mode="json"),
                        annotations=annotations)
        return hashlib.sha256(json.dumps(contents, sort_keys=True,
                                         allow_nan=False).encode()).hexdigest()

    def _artifact_and_definitions(self, saved):
        before = self.repository.file_state(with_hash=True)
        if not before.get("available") or not before.get("sha256"):
            raise ResearchUnavailable(before.get("error") or before.get("hash_error")
                                      or "Crash TWAP artifact is unavailable")
        metadata = self.repository.metadata()
        if metadata.get("schema_version") not in {2, 3} or metadata.get("methodology_version") != CRASH_TWAP_METHODOLOGY_VERSION:
            raise ValueError("Unsupported Crash TWAP research artifact")
        artifact_keys = self.repository.parameter_keys([key.token for key in saved])
        statuses = self.repository.parameter_statuses([key.token for key in saved])
        present = [key.token for key in saved if key.token in artifact_keys
                   and statuses.get(key.token) != "failed"]
        definitions = {}
        if present:
            identities, provenance, replay_start = self.repository.publication_inputs(present)
            definitions = {item.parameter_id: item for item in identities}
        else:
            provenance = CrashTwapArtifactProvenance.model_validate({
                "artifact_path": str(self.repository.path),
                "artifact_sha256": before["sha256"],
                "artifact_schema_version": metadata["schema_version"],
                "artifact_id": metadata["artifact_id"],
                "generated_at": metadata["generated_at_utc"],
                "methodology_version": metadata["methodology_version"],
                "source": metadata["manifest"]["source"],
            })
            replay_start = date.fromisoformat(metadata["manifest"]["study_dates"]["start_date"])
        after = self.repository.file_state(with_hash=True)
        if self._state_identity(before) != self._state_identity(after):
            raise ConcurrencyConflict("Research artifact changed during validation; refresh and review again.")
        return provenance, replay_start, artifact_keys, statuses, definitions, after, metadata

    def validate_receipt(self, manifest, review):
        if (not isinstance(review, dict) or review.get("schema_version") != 1
                or review.get("app_id") != "crash-twap"
                or review.get("mode") != self.manifests.mode
                or review.get("shortlist_version") != manifest.shortlist_version
                or review.get("source_artifact") != manifest.source_artifact.model_dump(mode="json")
                or review.get("replay_start_date") != manifest.replay_start_date.isoformat()
                or review.get("decision_policy") != manifest.decision_policy.model_dump(mode="json")
                or review.get("reviewed_at") != manifest.created_at.isoformat()):
            raise ValueError("Saved Crash TWAP batch review failed its identity check")
        rows = review.get("annotations")
        if not isinstance(rows, list):
            raise ValueError("Saved Crash TWAP review has no annotations")
        keys = []
        for row in rows:
            if not isinstance(row, dict) or row.get("state") != "shortlisted":
                raise ValueError("Saved Crash TWAP review has an invalid annotation")
            keys.append(saved_crash_key(row))
        if (len({key.token for key in keys}) != len(keys)
                or [key.token for key in keys] != [item.parameter_id for item in manifest.parameters]):
            raise ValueError("Saved Crash TWAP review does not match manifest parameters")
        if review.get("batch_id") != self._batch_id(review["source_artifact"],
                                                     review["replay_start_date"], rows):
            raise ValueError("Saved Crash TWAP review fingerprint does not match")

    def preview_batch(self, connection=None):
        annotations = self.annotations.shortlisted_research_snapshot(connection, app_id="crash-twap")
        ordered = sorted(annotations, key=lambda row: str(row.get("parameter_token", "")))
        ordered = json.loads(json.dumps(ordered, default=str, allow_nan=True), parse_constant=str)
        entries, saved, errors = [], [], []
        if not ordered:
            errors.append("Shortlist at least one Crash TWAP parameter first.")
        if len(ordered) > self.MAX_BATCH_PARAMETERS:
            errors.append(f"The batch has {len(ordered):,} parameters; the supported maximum is 10,000.")
        for row in ordered:
            try:
                if row.get("state") != "shortlisted":
                    raise ValueError("annotation is not Shortlisted")
                key = saved_crash_key(row)
                saved.append(key)
                problem = None
            except (KeyError, TypeError, ValueError) as exc:
                key = None
                problem = f"Invalid saved parameter identity: {exc}; re-review required"
                errors.append(f"{row.get('parameter_token', '')}: {problem}.")
            entries.append(dict(token=key.token if key else row.get("parameter_token", ""),
                                problem=problem, annotation_version=row.get("version")))
        if len({key.token for key in saved}) != len(saved):
            errors.append("The batch contains duplicate parameter identities.")

        provenance = replay_start = source_state = metadata = None
        artifact_keys, statuses, definitions = {}, {}, {}
        try:
            provenance, replay_start, artifact_keys, statuses, definitions, source_state, metadata = (
                self._artifact_and_definitions(saved if len(ordered) <= self.MAX_BATCH_PARAMETERS else []))
            if provenance.generated_at > self.clock():
                errors.append("The research dataset generation is in the future.")
        except (ResearchUnavailable, ConcurrencyConflict, ValueError, OSError, KeyError, TypeError) as exc:
            errors.append(f"Research dataset cannot be validated: {exc}")
        for entry, row in zip(entries, ordered):
            token = entry["token"]
            if entry["problem"] is None:
                if provenance is None:
                    entry["problem"] = "Dataset unavailable; presence not validated"
                elif token not in artifact_keys:
                    entry["problem"] = "Missing from the current research dataset"
                elif statuses.get(token) == "failed":
                    entry["problem"] = "Research parameter evaluation failed"
                elif token not in definitions:
                    entry["problem"] = "Research definition could not be validated"
                else:
                    try:
                        if saved_crash_key(row) != artifact_keys[token]:
                            raise ValueError("saved effective settings disagree with artifact")
                        if (definitions[token].fill_missing_prices or
                                definitions[token].include_activation_date_in_open_entry):
                            raise ValueError("live publication requires observed prices and delayed entry")
                        entry.update(definitions[token].model_dump(mode="json"))
                    except ValueError as exc:
                        entry["problem"] = f"Invalid saved parameter identity: {exc}"
                if entry["problem"] and provenance is not None:
                    errors.append(f"{token}: {entry['problem']}.")
            entry["result_missing"] = bool(provenance is not None and token not in artifact_keys)
            entry["review_changed"] = bool(provenance and (
                not self._same_instant(row.get("artifact_generated_at"), provenance.generated_at)
                or row.get("methodology_version") != CRASH_TWAP_METHODOLOGY_VERSION))
        source = provenance.model_dump(mode="json") if provenance else None
        replay_text = replay_start.isoformat() if replay_start else None
        batch_id = self._batch_id(source, replay_text, ordered)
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
        previous = {item["parameter_id"] for item in last["parameters"]} if last else set()
        current = {entry["token"] for entry in entries}
        return dict(batch_id=batch_id, expected_pointer=pointer_before,
                    count=len(ordered), parameter_count=len(ordered), market_count=0,
                    benchmark_count=len({key.benchmark_symbol for key in saved}),
                    candidate_universe_count=len({symbol for item in definitions.values()
                                                  for symbol in item.altcoins}),
                    parameters=entries, source_artifact=source, source_state=source_state,
                    replay_start_date=replay_text,
                    decision_policy=self._policy().model_dump(mode="json"),
                    completion_context={"status": metadata.get("status")}
                    if metadata else None,
                    annotations=ordered, errors=errors,
                    can_publish=bool(ordered) and not errors and not already_published,
                    already_published=already_published,
                    added=sorted(current - previous), removed=sorted(previous - current),
                    retained=sorted(current & previous),
                    review_changed_count=sum(item["review_changed"] for item in entries),
                    shortlist_status=status)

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
            definitions, provenance, replay_start = self.repository.publication_inputs(
                [item["token"] for item in batch["parameters"]])
            if (provenance.model_dump(mode="json") != batch["source_artifact"]
                    or replay_start.isoformat() != batch["replay_start_date"]
                    or [item.model_dump(mode="json") for item in definitions] != [
                        {name: value for name, value in entry.items()
                         if name in type(definitions[0]).model_fields}
                        for entry in batch["parameters"]]):
                raise ConcurrencyConflict("Research definitions changed during publication; refresh and review again.")
            manifest = CrashTwapPublishedShortlist.publish(
                created_at=self.clock(), source_artifact=provenance,
                replay_start_date=replay_start, decision_policy=self._policy(),
                parameters=definitions)
            self.manifests.archive_artifact(
                self.repository.path, manifest.source_artifact.artifact_sha256)

            def verify_source():
                current = self.repository.file_state(with_hash=True)
                if (not current.get("available") or
                        self._state_identity(current) != self._state_identity(batch["source_state"])):
                    raise ConcurrencyConflict("Research dataset changed during publication. Refresh and review again.")
                if self.manifests.pointer_fingerprint() != expected_pointer:
                    raise ConcurrencyConflict("Published snapshot changed during publication. Refresh and review again.")

            receipt = dict(schema_version=1, app_id="crash-twap", mode=self.manifests.mode,
                           batch_id=batch_id, reviewed_at=manifest.created_at.isoformat(),
                           shortlist_version=manifest.shortlist_version,
                           source_artifact=batch["source_artifact"],
                           replay_start_date=batch["replay_start_date"],
                           decision_policy=batch["decision_policy"],
                           annotations=batch["annotations"])
            return self.manifests.publish(
                manifest, expected_pointer=expected_pointer, review=receipt,
                before_activate=verify_source)
