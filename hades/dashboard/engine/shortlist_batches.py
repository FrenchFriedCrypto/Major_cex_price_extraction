"""Whole-shortlist review and replacement, with recoverable research snapshots."""

from __future__ import annotations

import hashlib
import json

from .db import ConcurrencyConflict
from .output_contracts import (
    PublishedShortlist,
    ResearchArtifactProvenance,
    SPIKESCOPE_METHODOLOGY_VERSION,
    SpikeScopeParameterIdentity,
)
from .research import ParameterKey, ResearchUnavailable
from .shortlists import SpikeScopeShortlistPublisher


class SpikeScopeBatchPublisher(SpikeScopeShortlistPublisher):
    MAX_BATCH_PARAMETERS = 10_000  # Matches the published and live output contracts.

    def preview_batch(self, connection=None):
        """A read-only, content-addressed view of every shortlisted annotation."""
        annotations = self.annotations.shortlisted_research_snapshot(connection)
        keys = [
            ParameterKey(
                row["symbol"],
                row["window_days"],
                row["target_return_pct"],
                row["forward_days"],
            )
            for row in annotations
        ]
        ordered = sorted(
            zip(keys, annotations),
            key=lambda pair: (
                pair[0].symbol,
                pair[0].window_days,
                pair[0].target_return_pct,
                pair[0].forward_days,
            ),
        )
        keys = [key for key, _ in ordered]
        annotations = [row for _, row in ordered]
        errors = []
        if not keys:
            errors.append("Shortlist at least one parameter in Strategy Results first.")
        if len(keys) > self.MAX_BATCH_PARAMETERS:
            errors.append(
                f"The batch has {len(keys):,} parameters; the supported maximum is 10,000. Reduce the shortlist before publishing."
            )
        if len({key.token for key in keys}) != len(keys):
            errors.append("The batch contains duplicate parameter identities.")
        provenance = None
        present = set()
        try:
            provenance, present = self._artifact_and_presence(keys)
            if provenance.generated_at > self.clock():
                errors.append("The research dataset generation is in the future.")
        except (ResearchUnavailable, ValueError, OSError, KeyError, TypeError) as exc:
            errors.append(f"Research dataset cannot be validated: {exc}")
        entries = []
        for key, annotation in ordered:
            try:
                parameter = SpikeScopeParameterIdentity(
                    symbol=key.symbol,
                    window_days=key.window_days,
                    target_return_pct=key.target_return_pct,
                    forward_days=key.forward_days,
                ).model_dump(mode="json")
                problem = (
                    "Dataset unavailable; presence not validated"
                    if provenance is None
                    else None
                    if key.token in present
                    else "Missing from the current research dataset"
                )
            except ValueError:
                parameter = dict(
                    symbol=key.symbol,
                    window_days=key.window_days,
                    target_return_pct=key.target_return_pct,
                    forward_days=key.forward_days,
                )
                problem = "Invalid parameter identity"
            if problem and provenance is not None:
                errors.append(f"{key.token}: {problem}.")
            entries.append(
                dict(
                    parameter,
                    token=key.token,
                    problem=problem,
                    result_missing=provenance is not None and key.token not in present,
                    annotation_version=annotation["version"],
                    review_changed=bool(
                        provenance
                        and not self._same_instant(
                            annotation.get("artifact_generated_at"),
                            provenance.generated_at,
                        )
                    ),
                )
            )
        source = provenance.model_dump(mode="json") if provenance else None
        contents = dict(
            app_id="spikescope",
            mode=self.manifests.mode,
            methodology_version=SPIKESCOPE_METHODOLOGY_VERSION,
            source_artifact=source,
            annotations=annotations,
        )
        batch_id = hashlib.sha256(
            json.dumps(contents, sort_keys=True, allow_nan=False).encode()
        ).hexdigest()
        pointer_before = self.manifests.pointer_fingerprint()
        status = self.manifests.status()
        if self.manifests.pointer_fingerprint() != pointer_before:
            errors.append(
                "Published snapshot changed while loading. Refresh before confirming."
            )
        last = status["last_published"]
        active = status["active"]
        already_published = False
        if active:
            review_path = self.manifests.review_path(active["shortlist_version"])
            if review_path.is_file():
                review = json.loads(review_path.read_text(encoding="utf-8"))
                already_published = review.get("batch_id") == batch_id
        previous = (
            {
                ParameterKey(
                    item["symbol"],
                    item["window_days"],
                    item["target_return_pct"],
                    item["forward_days"],
                ).token
                for item in last["parameters"]
            }
            if last
            else set()
        )
        current = {key.token for key in keys}
        return dict(
            batch_id=batch_id,
            expected_pointer=pointer_before,
            count=len(keys),
            market_count=len({key.symbol for key in keys}),
            parameters=entries,
            source_artifact=source,
            annotations=annotations,
            errors=errors,
            can_publish=bool(keys) and not errors and not already_published,
            already_published=already_published,
            added=sorted(current - previous),
            removed=sorted(previous - current),
            retained=sorted(current & previous),
            review_changed_count=sum(entry["review_changed"] for entry in entries),
            shortlist_status=status,
        )

    def publish_batch(self, *, batch_id: str, expected_pointer: str):
        # Hold SQLite's writer reservation until activation. No research notes are
        # rewritten: the immutable receipt is the group review, avoiding a split
        # transaction between annotation updates and the filesystem pointer.
        with self.annotations.connection(True) as connection:
            batch = self.preview_batch(connection)
            if batch["batch_id"] != batch_id:
                raise ConcurrencyConflict(
                    "The shortlisted batch or research dataset changed. Refresh and review the new snapshot before confirming."
                )
            if batch["expected_pointer"] != expected_pointer:
                raise ConcurrencyConflict(
                    "Published snapshot changed. Refresh and review the replacement again."
                )
            if not batch["can_publish"]:
                if batch["already_published"]:
                    raise ValueError("This exact reviewed batch is already active.")
                raise ValueError(
                    "Batch validation failed. " + " ".join(batch["errors"])
                )
            parameters = [
                SpikeScopeParameterIdentity(
                    **{
                        field: item[field]
                        for field in (
                            "symbol",
                            "window_days",
                            "target_return_pct",
                            "forward_days",
                        )
                    }
                )
                for item in batch["parameters"]
            ]
            manifest = PublishedShortlist.publish(
                app_id="spikescope",
                methodology_version=SPIKESCOPE_METHODOLOGY_VERSION,
                created_at=self.clock(),
                source_artifact=ResearchArtifactProvenance.model_validate(
                    batch["source_artifact"]
                ),
                parameters=parameters,
            )
            self.manifests.archive_artifact(
                self.repository.path, manifest.source_artifact.artifact_sha256
            )

            def verify_source():
                current = self.repository.file_state(with_hash=True)
                if (
                    not current.get("available")
                    or current.get("sha256") != manifest.source_artifact.artifact_sha256
                ):
                    raise ConcurrencyConflict(
                        "Research dataset changed during publication. Refresh and review again."
                    )

            receipt = dict(
                schema_version=1,
                app_id="spikescope",
                mode=self.manifests.mode,
                batch_id=batch_id,
                reviewed_at=manifest.created_at.isoformat(),
                shortlist_version=manifest.shortlist_version,
                source_artifact=batch["source_artifact"],
                annotations=batch["annotations"],
            )
            return self.manifests.publish(
                manifest,
                expected_pointer=expected_pointer,
                review=receipt,
                before_activate=verify_source,
            )
