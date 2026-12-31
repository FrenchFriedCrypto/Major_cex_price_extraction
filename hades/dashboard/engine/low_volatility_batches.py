"""Whole-batch Low Volatility shortlist review and immutable publication."""

from __future__ import annotations

import hashlib
import json
from datetime import datetime, timezone
from pathlib import Path

from .db import ConcurrencyConflict
from .low_volatility import LowVolatilityParameterKey, LowVolatilityRepository
from .output_contracts import (
    LOW_VOLATILITY_METHODOLOGY_VERSION,
    LOW_VOLATILITY_SUPPORTED_HORIZONS,
    LowVolatilityParameterIdentity,
    LowVolatilityPublishedShortlist,
    ResearchArtifactProvenance,
)
from .research import ResearchUnavailable
from .shortlists import ShortlistManifestStore


class LowVolatilityBatchPublisher:
    MAX_BATCH_PARAMETERS = 10_000
    FIELDS = (
        "symbol", "volatility_window_days", "minimum_prior_history_windows",
        "percentile_threshold_pct", "forward_horizon_days",
    )

    def __init__(self, annotations, repository: LowVolatilityRepository,
                 manifests: ShortlistManifestStore, clock):
        if manifests.app_id != "low-volatility":
            raise ValueError("Low Volatility publisher requires Low Volatility storage")
        self.annotations = annotations
        self.repository = repository
        self.manifests = manifests
        self.clock = clock

    @staticmethod
    def _state_identity(state):
        return tuple(state.get(field) for field in
                     ("path", "size_bytes", "modified_ns", "sha256"))

    @staticmethod
    def _same_instant(value, expected: datetime) -> bool:
        if not value:
            return False
        try:
            parsed = value if isinstance(value, datetime) else datetime.fromisoformat(
                str(value).replace("Z", "+00:00")
            )
            return (parsed.tzinfo is not None and parsed.utcoffset() is not None
                    and parsed.astimezone(timezone.utc) == expected.astimezone(timezone.utc))
        except (TypeError, ValueError):
            return False

    @classmethod
    def _identity(cls, row):
        parameter = LowVolatilityParameterIdentity(**{
            field: row[field] for field in cls.FIELDS
        })
        key = LowVolatilityParameterKey(*parameter.key)
        if key.forward_horizon_days not in LOW_VOLATILITY_SUPPORTED_HORIZONS:
            raise ValueError("unsupported Low Volatility forward horizon")
        return parameter, key

    def _artifact_and_presence(self, keys):
        before = self.repository.file_state(with_hash=True)
        if not before.get("available") or not before.get("sha256"):
            raise ResearchUnavailable(before.get("error") or before.get("hash_error")
                                      or "Low Volatility research artifact is unavailable")
        metadata = self.repository.metadata()
        if metadata.get("storage_schema_version") not in {1, 2}:
            raise ValueError("Unsupported Low Volatility artifact storage schema")
        if metadata.get("methodology_version") != LOW_VOLATILITY_METHODOLOGY_VERSION:
            raise ValueError("Publish a regenerated USD-M Futures Low Volatility artifact; legacy Spot artifacts are historical only")
        with self.repository.connection() as connection:
            if connection.execute("SELECT 1 FROM parameter_trades WHERE market_id IS DISTINCT FROM 'binance_usdt_m_futures' LIMIT 1").fetchone():
                raise ValueError("The Futures research artifact contains non-Futures trade records")
        if metadata.get("completion_status") not in {"complete", "complete_with_skips"}:
            raise ValueError("Low Volatility artifact is incomplete")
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
        """Check saved review bytes against their immutable publication."""
        if (not isinstance(review, dict) or
                review.get("schema_version") != 1 or
                review.get("app_id") != "low-volatility" or
                review.get("mode") != self.manifests.mode or
                review.get("shortlist_version") != manifest.shortlist_version or
                review.get("source_artifact") != manifest.source_artifact.model_dump(mode="json") or
                review.get("reviewed_at") != manifest.created_at.isoformat()):
            raise ValueError("Saved batch review failed its identity check")
        rows = review.get("annotations")
        if not isinstance(rows, list):
            raise ValueError("Saved batch review has no annotations")
        identities = []
        for row in rows:
            if not isinstance(row, dict) or row.get("state") != "shortlisted":
                raise ValueError("Saved batch review has an invalid annotation")
            parameter, key = self._identity(row)
            if row.get("parameter_token") not in {key.token, key.legacy_token}:
                raise ValueError("Saved batch review has an invalid identity token")
            identities.append(parameter.key)
        if len(identities) != len(set(identities)) or identities != [
                item.key for item in manifest.parameters]:
            raise ValueError("Saved batch review parameters do not match the manifest")
        expected = hashlib.sha256(json.dumps({
            "app_id": "low-volatility", "mode": self.manifests.mode,
            "methodology_version": manifest.methodology_version,
            "source_artifact": review["source_artifact"], "annotations": rows,
        }, sort_keys=True, allow_nan=False).encode()).hexdigest()
        if review.get("batch_id") != expected:
            raise ValueError("Saved batch review fingerprint does not match its contents")

    def preview_batch(self, connection=None):
        annotations = self.annotations.shortlisted_research_snapshot(
            connection, app_id="low-volatility"
        )
        def sort_key(row):
            try:
                return (0, self._identity(row)[0].key)
            except (KeyError, TypeError, ValueError):
                return (1, str(row.get("parameter_token", "")))

        ordered = sorted(annotations, key=sort_key)
        # Old corrupt rows can contain nonfinite JSON values. Show the note
        # and a validation problem without emitting invalid JSON.
        ordered = json.loads(json.dumps(ordered, default=str, allow_nan=True), parse_constant=str)
        entries, keys, errors = [], [], []
        if not ordered:
            errors.append("Shortlist at least one Low Volatility parameter first.")
        if len(ordered) > self.MAX_BATCH_PARAMETERS:
            errors.append(
                f"The batch has {len(ordered):,} parameters; the supported maximum is 10,000. Reduce the shortlist before publishing."
            )
        for row in ordered:
            try:
                parameter, key = self._identity(row)
                stored = row["parameter_token"]
                if stored != key.token:
                    if stored != key.legacy_token:
                        raise ValueError("stored token does not match its identity; re-review required")
                    # The stored JSON is authoritative. Resolve only to detect
                    # ambiguous old rounded tokens, never to replace that JSON.
                    resolved = self.repository.resolve_token(stored)
                    if resolved != key:
                        raise ValueError("legacy token resolves to another identity; re-review required")
                keys.append(key)
                identity = parameter.model_dump(mode="json")
                problem = None
            except (KeyError, TypeError, ValueError, ResearchUnavailable) as exc:
                key, identity = None, {}
                problem = f"Invalid or ambiguous parameter identity: {exc}; re-review required"
                errors.append(f"{row.get('parameter_token', '')}: {problem}.")
            entries.append(dict(identity, token=key.token if key else row.get("parameter_token", ""),
                                problem=problem, annotation_version=row.get("version")))
        if len({key.token for key in keys}) != len(keys):
            errors.append("The batch contains duplicate parameter identities.")

        provenance, present, source_state, metadata = None, set(), None, None
        try:
            provenance, present, source_state, metadata = self._artifact_and_presence(
                keys if len(ordered) <= self.MAX_BATCH_PARAMETERS else []
            )
            if provenance.generated_at > self.clock():
                errors.append("The research dataset generation is in the future.")
        except (ResearchUnavailable, ConcurrencyConflict, ValueError, OSError, KeyError, TypeError) as exc:
            errors.append(f"Research dataset cannot be validated: {exc}")
        for entry, row in zip(entries, ordered):
            if entry["problem"] is None:
                entry["problem"] = (
                    "Dataset unavailable; presence not validated" if provenance is None else
                    None if entry["token"] in present else
                    "Missing from the current research dataset"
                )
                if entry["problem"] and provenance is not None:
                    errors.append(f"{entry['token']}: {entry['problem']}.")
            entry["result_missing"] = bool(provenance is not None and entry["token"] not in present)
            entry["review_changed"] = bool(
                provenance and (
                    not self._same_instant(row.get("artifact_generated_at"), provenance.generated_at)
                    or row.get("methodology_version") != LOW_VOLATILITY_METHODOLOGY_VERSION
                    or (row.get("artifact_sweep_id") is not None
                        and row["artifact_sweep_id"] != metadata.get("sweep_id"))
                )
            )
            if provenance and row.get("methodology_version") != LOW_VOLATILITY_METHODOLOGY_VERSION:
                errors.append(f"{entry['token']}: review this parameter against the Futures artifact before publication.")
        source = provenance.model_dump(mode="json") if provenance else None
        batch_id = hashlib.sha256(json.dumps({
            "app_id": "low-volatility", "mode": self.manifests.mode,
            "methodology_version": LOW_VOLATILITY_METHODOLOGY_VERSION,
            "source_artifact": source, "annotations": ordered,
        }, sort_keys=True, allow_nan=False).encode()).hexdigest()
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
        previous = {LowVolatilityParameterKey(*self._identity(item)[0].key).token
                    for item in last["parameters"]} if last else set()
        current = {entry["token"] for entry in entries if "symbol" in entry}
        if len(current) != sum("symbol" in entry for entry in entries):
            errors.append("The batch contains duplicate resolved parameter identities.")
        return dict(
            batch_id=batch_id, expected_pointer=pointer_before,
            count=len(ordered), market_count=len({key.symbol for key in keys}),
            parameters=entries, source_artifact=source, source_state=source_state,
            annotations=ordered,
            errors=errors, can_publish=bool(ordered) and not errors and not already_published,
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
                raise ConcurrencyConflict(
                    "The shortlisted batch or research dataset changed. Refresh and review again."
                )
            if batch["expected_pointer"] != expected_pointer:
                raise ConcurrencyConflict("Published snapshot changed. Refresh and review again.")
            if not batch["can_publish"]:
                if batch["already_published"]:
                    raise ValueError("This exact reviewed batch is already active.")
                raise ValueError("Batch validation failed. " + " ".join(batch["errors"]))
            parameters = [LowVolatilityParameterIdentity(**{
                field: item[field] for field in self.FIELDS
            }) for item in batch["parameters"]]
            manifest = LowVolatilityPublishedShortlist.publish(
                app_id="low-volatility",
                methodology_version=LOW_VOLATILITY_METHODOLOGY_VERSION,
                created_at=self.clock(),
                source_artifact=ResearchArtifactProvenance.model_validate(batch["source_artifact"]),
                parameters=parameters,
            )
            self.manifests.archive_artifact(
                self.repository.path, manifest.source_artifact.artifact_sha256
            )

            def verify_source():
                current = self.repository.file_state(with_hash=True)
                if (not current.get("available") or
                        self._state_identity(current) != self._state_identity(batch["source_state"])):
                    raise ConcurrencyConflict(
                        "Research dataset changed during publication. Refresh and review again."
                    )
                if self.manifests.pointer_fingerprint() != expected_pointer:
                    raise ConcurrencyConflict(
                        "Published snapshot changed during publication. Refresh and review again."
                    )

            receipt = dict(
                schema_version=1, app_id="low-volatility", mode=self.manifests.mode,
                batch_id=batch_id, reviewed_at=manifest.created_at.isoformat(),
                shortlist_version=manifest.shortlist_version,
                source_artifact=batch["source_artifact"], annotations=batch["annotations"],
            )
            return self.manifests.publish(
                manifest, expected_pointer=expected_pointer, review=receipt,
                before_activate=verify_source,
            )
