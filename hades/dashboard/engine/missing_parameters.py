"""Review all saved app-owned parameters absent from the current artifact."""

import hashlib
import json

from .intraday_apps import INTRADAY_APPS
from .db import ConcurrencyConflict
from .research import ParameterKey, ResearchUnavailable
from .review import artifact_check

MISSING_ARTIFACT_TAG = "Missing from current artifact"


class MissingParameterReviewer:
    def __init__(self, store, repository, *, app_id="spikescope",
                 key_type=ParameterKey, methodology_version=None):
        self.store = store
        self.repository = repository
        self.app_id = app_id
        self.key_type = key_type
        self.methodology_version = methodology_version

    def _snapshot(self, connection=None, *, validate_all=True):
        check = artifact_check(self.repository.path)
        source = self.repository.file_state(with_hash=True)
        if not source.get("available") or not source.get("sha256"):
            raise ResearchUnavailable(source.get("error") or source.get("hash_error")
                                      or "Research artifact is unavailable")
        if self.app_id in {"low-volatility", "crash-twap", *INTRADAY_APPS}:
            marker_check = check

            def check():
                marker_check()
                current = self.repository.file_state(with_hash=True)
                if not current.get("available") or current.get("sha256") != source["sha256"]:
                    raise ResearchUnavailable("Research artifact changed during the request; reload results")

        rows = self.store.research_annotation_snapshot(connection, self.app_id)
        if self.app_id == "crash-twap":
            from .crash_twap import saved_crash_key
            keys = []
            for row in rows:
                try:
                    keys.append(saved_crash_key(row))
                except (KeyError, TypeError, ValueError) as exc:
                    raise ResearchUnavailable(
                        "Invalid saved Crash TWAP identity; re-review before changing missing annotations"
                    ) from exc
        elif self.app_id in INTRADAY_APPS:
            keys = []
            for row in rows:
                try:
                    identity = row["saved_parameter_identity"]
                    if not isinstance(identity, dict) or set(identity) != set(
                            self.key_type.__dataclass_fields__):
                        raise ValueError("saved identity JSON is incomplete")
                    key = self.key_type.from_row(identity)
                    if row.get("symbol") != key.symbol:
                        raise ValueError("saved identity symbol disagrees with its annotation")
                    if row["parameter_token"] != key.token:
                        raise ValueError("stored token does not match its identity")
                    keys.append(key)
                except (KeyError, TypeError, ValueError) as exc:
                    raise ResearchUnavailable(
                        "Invalid saved Dip identity; re-review before changing missing annotations"
                    ) from exc
        elif self.app_id == "low-volatility":
            # The stored JSON is the precise identity. A shortened token may
            # identify multiple current thresholds and must never choose one.
            keys = []
            for row in rows:
                try:
                    key = self.key_type.from_row(row)
                    token = row["parameter_token"]
                    if token != key.token:
                        if token != key.legacy_token:
                            raise ValueError("stored token does not match its identity")
                        resolved = self.repository.resolve_token(token)
                        if (resolved != key and
                                resolved.token in self.repository.existing_keys([resolved])):
                            raise ValueError("legacy token resolves to another identity")
                    keys.append(key)
                except (KeyError, TypeError, ValueError) as exc:
                    raise ResearchUnavailable(
                        "Ambiguous or invalid legacy Low Volatility identity; re-review before changing missing annotations"
                    ) from exc
        else:
            keys = [self.key_type.parse(row["parameter_token"]) for row in rows]
        # Validate availability/schema even for an empty annotation list.
        metadata = self.repository.metadata()
        if (self.methodology_version is not None and
                metadata.get("methodology_version") != self.methodology_version):
            raise ResearchUnavailable("Research artifact methodology is unsupported")
        if self.app_id in INTRADAY_APPS and (
                metadata.get("storage_schema_version") != 3
                or metadata.get("source_timeframe") != "5m"
                or metadata.get("parameter_grid", {}).get("bars_per_day") != 288):
            raise ResearchUnavailable("Dip research artifact must use schema 3 and complete 288-bar UTC days from 5m candles")
        if self.app_id == "crash-twap":
            current_keys = self.repository.parameter_keys([key.token for key in keys])
            if any(current_keys.get(key.token) not in (None, key) for key in keys):
                raise ResearchUnavailable(
                    "Saved Crash TWAP identity disagrees with the current artifact; re-review before marking missing")
            present = set(current_keys)
        elif self.app_id in INTRADAY_APPS:
            present = set()
            for offset in range(0, len(keys), self.repository.MAX_PRESENCE_KEYS):
                present.update(self.repository.existing_keys(
                    keys[offset:offset + self.repository.MAX_PRESENCE_KEYS]))
            if not keys:
                self.repository.existing_keys([])  # Validate an empty artifact too.
        else:
            present = self.repository.existing_keys(keys)
        if self.app_id == "low-volatility":
            present = {row["parameter_token"] for row, key in zip(rows, keys)
                       if key.token in present}
        missing = [
            row for row in rows
            if row["parameter_token"] not in present
            and (row["state"] != "candidate" or MISSING_ARTIFACT_TAG.casefold()
                 not in {tag.casefold() for tag in row["tags"]})
        ]
        if self.app_id == "crash-twap" and (validate_all or missing):
            try:
                self.repository.validate_publication_rows()
            except (ValueError, KeyError, TypeError) as exc:
                raise ResearchUnavailable(
                    "Crash TWAP artifact parameter identities are incompatible; no annotations were changed"
                ) from exc
        check()
        snapshot = hashlib.sha256(json.dumps({
            "source": source["sha256"],
            "annotations": [(row["parameter_token"], row["version"]) for row in rows],
            "missing": [row["parameter_token"] for row in missing],
        }, sort_keys=True).encode()).hexdigest()
        return {"count": len(missing), "snapshot_id": snapshot, "error": None}, missing, check

    def preview(self, *, fast_if_no_missing=False):
        try:
            return self._snapshot(validate_all=not fast_if_no_missing)[0]
        except (ResearchUnavailable, ValueError) as exc:
            return {"count": 0, "snapshot_id": None, "error": str(exc)}

    def apply(self, snapshot_id):
        with self.store.connection(True) as connection:
            preview, rows, check = self._snapshot(connection)
            if preview["snapshot_id"] != snapshot_id:
                raise ConcurrencyConflict(
                    "Research annotations or artifact changed; refresh and try again. No parameters were changed."
                )
            self.store.mark_missing_research_candidates(
                rows, MISSING_ARTIFACT_TAG, connection, app_id=self.app_id,
            )
            check()
        count = len(rows)
        return {
            "changed_count": count,
            "message": (
                f"Moved {count} missing parameters to Candidate and added the tag {MISSING_ARTIFACT_TAG}. "
                "Existing notes and tags were retained; the published snapshot is unchanged."
                if count else "No missing parameters need updating."
            ),
        }
