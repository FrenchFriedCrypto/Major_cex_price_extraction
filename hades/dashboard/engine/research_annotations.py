"""Research review operations using the owning Store's connection and clock."""

import hashlib
import json

from .storage_errors import ConcurrencyConflict


class ResearchAnnotations:
    """Store methods for app-scoped annotations, shortlist snapshots and saved comparisons."""

    @staticmethod
    def _research_identity(key):
        token = str(key.token)
        if getattr(key, "app_id", None) in {"combined-twap", "combined-twap-long-short"}:
            identity = dict(
                key.model_dump(mode="json"), symbol=key.benchmark_symbol, parameter_id=key.parameter_id
            )
        elif (
            hasattr(key, "parameter_id")
            and hasattr(key, "benchmark_symbol")
            and hasattr(key, "retest_tolerance")
        ):
            identity = {
                name: getattr(key, name)
                for name in (
                    "parameter_id",
                    "benchmark_symbol",
                    "config_id",
                    "open_entry_split_days",
                    "open_entry_delay_days",
                    "crash_threshold",
                    "crash_window_days",
                    "crash_day_volume_top_n",
                    "retest_window_days",
                    "post_signal_candidate_window_days",
                    "retest_tolerance",
                    "breadth_threshold",
                    "forward_window_days",
                )
            }
            identity["symbol"] = identity["benchmark_symbol"]
        elif hasattr(key, "config_id") and hasattr(key, "study_id") and hasattr(key, "cohort"):
            identity = {
                "symbol": str(key.symbol),
                "config_id": str(key.config_id),
                "study_id": str(key.study_id),
                "horizon": int(key.horizon),
                "cohort": str(key.cohort),
                "exit_mode": str(key.exit_mode),
                "fee_bps": None if key.fee_bps is None else float(key.fee_bps),
                "slippage_bps": None if key.slippage_bps is None else float(key.slippage_bps),
                "scope": str(key.scope),
            }
        elif hasattr(key, "analysis") and hasattr(key, "threshold_fraction"):
            identity = {
                "symbol": str(key.symbol),
                "analysis": str(key.analysis),
                "threshold_fraction": float(key.threshold_fraction),
                "horizon_days": int(key.horizon_days),
                "signal_mode": key.signal_mode,
                "crossings_only": key.crossings_only,
            }
        elif hasattr(key, "volatility_window_days"):
            identity = {
                "symbol": str(key.symbol),
                "volatility_window_days": int(key.volatility_window_days),
                "minimum_prior_history_windows": int(key.minimum_prior_history_windows),
                "percentile_threshold_pct": float(key.percentile_threshold_pct),
                "forward_horizon_days": int(key.forward_horizon_days),
            }
        elif hasattr(key, "window_days"):
            identity = {
                "symbol": str(key.symbol),
                "window_days": int(key.window_days),
                "target_return_pct": float(key.target_return_pct),
                "forward_days": int(key.forward_days),
            }
        else:
            raise ValueError("unsupported research parameter identity")
        return token, identity

    @staticmethod
    def _expanded_research_row(row):
        result = dict(row)
        try:
            identity = json.loads(result.pop("parameter_identity_json"))
        except (KeyError, TypeError, json.JSONDecodeError):
            identity = {}
        result.update(identity)
        return result

    def research_annotation(self, key, app_id="spikescope"):
        token, identity = self._research_identity(key)
        aliases = [token]
        if app_id == "low-volatility" and getattr(key, "legacy_token", token) != token:
            aliases.append(key.legacy_token)
        with self.connection() as c:
            matches = []
            for alias in aliases:
                candidate = c.execute(
                    """SELECT * FROM research_app_annotation
                       WHERE app_id=? AND parameter_token=?""",
                    (app_id, alias),
                ).fetchone()
                if candidate is not None and json.loads(candidate["parameter_identity_json"]) == identity:
                    matches.append(candidate)
            if len(matches) > 1:
                raise ConcurrencyConflict("ambiguous legacy research identity; re-review the notes")
            if not matches:
                return None
            row = matches[0]
            result = self._expanded_research_row(row)
            result["tags"] = [
                item[0]
                for item in c.execute(
                    """SELECT tag FROM research_app_parameter_tag
                       WHERE app_id=? AND parameter_token=?
                       ORDER BY tag COLLATE NOCASE""",
                    (app_id, row["parameter_token"]),
                )
            ]
            result.pop("stored_parameter_token", None)
            return result

    def research_annotation_by_token(self, token, app_id):
        """Read an existing app-owned note even when its research row is absent."""
        with self.connection() as connection:
            row = connection.execute(
                "SELECT * FROM research_app_annotation WHERE app_id=? AND parameter_token=?",
                (app_id, token),
            ).fetchone()
            if row is None:
                return None
            result = self._expanded_research_row(row)
            if app_id == "crash-twap":
                try:
                    result["saved_parameter_identity"] = json.loads(row["parameter_identity_json"])
                except (TypeError, ValueError):
                    result["saved_parameter_identity"] = None
            result["tags"] = [
                item[0]
                for item in connection.execute(
                    """SELECT tag FROM research_app_parameter_tag
                   WHERE app_id=? AND parameter_token=? ORDER BY tag COLLATE NOCASE""",
                    (app_id, token),
                )
            ]
            return result

    def research_annotations(
        self, keys=None, state="", tag="", query="", page=1, page_size=50, app_id="spikescope"
    ):
        conditions, args = ["a.app_id=?"], [app_id]
        if keys is not None:
            if not keys:
                return [], 0, 1, 1
            tokens = []
            for key in keys:
                token = self._research_identity(key)[0]
                tokens.append(token)
                if app_id == "low-volatility" and getattr(key, "legacy_token", token) != token:
                    tokens.append(key.legacy_token)
            tokens = list(dict.fromkeys(tokens))
            conditions.append("a.parameter_token IN (" + ",".join("?" for _ in tokens) + ")")
            args.extend(tokens)
        if state:
            if state not in {"candidate", "reviewing", "shortlisted", "rejected"}:
                raise ValueError("invalid research state")
            conditions.append("a.state=?")
            args.append(state)
        if tag:
            conditions.append(
                """EXISTS(SELECT 1 FROM research_app_parameter_tag t
                   WHERE t.app_id=a.app_id
                     AND t.parameter_token=a.parameter_token
                     AND t.tag=? COLLATE NOCASE)"""
            )
            args.append(tag[:40])
        if query:
            escaped = query[:200].lower().replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
            conditions.append("(lower(a.symbol) LIKE ? ESCAPE '\\' OR lower(a.note) LIKE ? ESCAPE '\\')")
            args.extend(["%" + escaped + "%"] * 2)
        where = " WHERE " + " AND ".join(conditions)
        page_size = max(1, min(100, int(page_size)))
        page = max(1, int(page))
        with self.connection() as c:
            total = c.execute("SELECT count(*) FROM research_app_annotation a" + where, args).fetchone()[0]
            pages = max(1, (total + page_size - 1) // page_size)
            page = min(page, pages)
            raw_rows = c.execute(
                "SELECT a.* FROM research_app_annotation a"
                + where
                + " ORDER BY a.updated_at DESC,a.symbol,a.parameter_token LIMIT ? OFFSET ?",
                [*args, page_size, (page - 1) * page_size],
            ).fetchall()
            rows = []
            for raw in raw_rows:
                row = self._expanded_research_row(raw)
                if app_id == "crash-twap":
                    try:
                        row["saved_parameter_identity"] = json.loads(raw["parameter_identity_json"])
                    except (TypeError, ValueError):
                        row["saved_parameter_identity"] = None
                row["tags"] = [
                    item[0]
                    for item in c.execute(
                        """SELECT tag FROM research_app_parameter_tag
                       WHERE app_id=? AND parameter_token=?
                       ORDER BY tag COLLATE NOCASE""",
                        (app_id, raw["parameter_token"]),
                    )
                ]
                row.pop("stored_parameter_token", None)
                rows.append(row)
            return rows, total, page, pages

    def shortlisted_research_snapshot(self, connection=None, app_id="spikescope"):
        """Read the complete shortlist and its notes/tags in one SQLite snapshot."""
        return self.research_annotation_snapshot(connection, app_id, "shortlisted")

    def research_shortlist_reset_preview(self, *, app_id, connection=None):
        """Describe all saved Shortlisted rows, independently of artifact availability."""
        if connection is None:
            with self.connection() as current:
                return self.research_shortlist_reset_preview(app_id=app_id, connection=current)
        rows = connection.execute(
            """SELECT parameter_token,version FROM research_app_annotation
               WHERE app_id=? AND state='shortlisted' ORDER BY parameter_token""",
            (app_id,),
        ).fetchall()
        snapshot = hashlib.sha256(
            json.dumps(
                {
                    "mode": self.mode,
                    "app_id": app_id,
                    "annotations": [(row["parameter_token"], row["version"]) for row in rows],
                },
                sort_keys=True,
            ).encode()
        ).hexdigest()
        return {"count": len(rows), "snapshot_id": snapshot}

    def reset_research_shortlist(self, snapshot_id, *, app_id):
        """Atomically clear the previewed shortlist while preserving review content."""
        with self.connection(True) as connection:
            preview = self.research_shortlist_reset_preview(app_id=app_id, connection=connection)
            if preview["snapshot_id"] != snapshot_id:
                raise ConcurrencyConflict(
                    "The shortlist changed; refresh and confirm the reset again. No parameters were changed."
                )
            result = connection.execute(
                """UPDATE research_app_annotation
                   SET state='candidate',version=version+1,updated_at=?
                   WHERE app_id=? AND state='shortlisted'""",
                (self.clock().isoformat(), app_id),
            )
            return {"changed_count": result.rowcount}

    def research_annotation_snapshot(self, connection=None, app_id="spikescope", state=""):
        """Read all matching annotations and tags without pagination."""
        if connection is None:
            with self.connection() as current:
                current.execute("BEGIN")
                return self.research_annotation_snapshot(current, app_id, state)
        condition = " AND a.state=?" if state else ""
        args = (app_id, state) if state else (app_id,)
        rows = connection.execute(
            "SELECT a.* FROM research_app_annotation a WHERE a.app_id=?"
            + condition
            + " ORDER BY a.parameter_token",
            args,
        ).fetchall()
        tags = {}
        for row in connection.execute(
            """SELECT t.parameter_token,t.tag FROM research_app_parameter_tag t
               JOIN research_app_annotation a USING(app_id,parameter_token)
               WHERE a.app_id=?"""
            + condition
            + " ORDER BY t.parameter_token,t.tag COLLATE NOCASE",
            args,
        ):
            tags.setdefault(row["parameter_token"], []).append(row["tag"])
        snapshot = []
        for row in rows:
            item = dict(self._expanded_research_row(row), tags=tags.get(row["parameter_token"], []))
            if app_id in {"dip", "intraday-spike", "intraday-dip-spike-combined", "crash-twap"}:
                # Keep the saved JSON separate from the flattened display row:
                # a missing JSON field must not be filled by a SQLite column.
                try:
                    item["saved_parameter_identity"] = json.loads(row["parameter_identity_json"])
                except (TypeError, ValueError):
                    item["saved_parameter_identity"] = None
            snapshot.append(item)
        return snapshot

    def mark_missing_research_candidates(self, rows, tag, connection, app_id="spikescope"):
        """Update a validated group inside the caller's write transaction."""
        for row in rows:
            other_tags = [value for value in row["tags"] if value.casefold() != tag.casefold()]
            if len(other_tags) >= 20:
                raise ValueError(
                    f"{row['parameter_token']} already has 20 tags. Remove one in Edit and retry; no parameters were changed."
                )
        now = self.clock().isoformat()
        for row in rows:
            token = row.get("stored_parameter_token", row["parameter_token"])
            result = connection.execute(
                """UPDATE research_app_annotation SET state='candidate',version=version+1,updated_at=?
                   WHERE app_id=? AND parameter_token=? AND version=?""",
                (now, app_id, token, row["version"]),
            )
            if result.rowcount != 1:
                raise ConcurrencyConflict("Research annotations changed; refresh and try again.")
            connection.execute(
                """DELETE FROM research_app_parameter_tag
                   WHERE app_id=? AND parameter_token=? AND tag=? COLLATE NOCASE""",
                (app_id, token, tag),
            )
            connection.execute(
                "INSERT INTO research_app_parameter_tag VALUES(?,?,?)",
                (app_id, token, tag),
            )

    def research_annotation_keys(self, state="", tag="", app_id="spikescope"):
        conditions, args = ["a.app_id=?"], [app_id]
        if state:
            if state not in {"candidate", "reviewing", "shortlisted", "rejected"}:
                raise ValueError("invalid research state")
            conditions.append("a.state=?")
            args.append(state)
        if tag:
            conditions.append(
                """EXISTS(SELECT 1 FROM research_app_parameter_tag t
                   WHERE t.app_id=a.app_id AND t.parameter_token=a.parameter_token
                     AND t.tag=? COLLATE NOCASE)"""
            )
            args.append(tag[:40])
        where = " WHERE " + " AND ".join(conditions)
        with self.connection() as c:
            rows = c.execute(
                "SELECT parameter_identity_json FROM research_app_annotation a" + where,
                args,
            ).fetchall()
        identities = []
        for row in rows:
            identity = json.loads(row[0])
            if app_id == "spikescope":
                identities.append(
                    (
                        identity["symbol"],
                        identity["window_days"],
                        identity["target_return_pct"],
                        identity["forward_days"],
                    )
                )
            else:
                identities.append(identity)
        return identities

    def save_research_annotation(
        self,
        key,
        state,
        note,
        tags,
        expected_version,
        artifact_generated_at=None,
        methodology_version=None,
        app_id="spikescope",
        artifact_sweep_id=None,
        preserve_provenance=False,
        before_commit=None,
    ):
        if state not in {"candidate", "reviewing", "shortlisted", "rejected"}:
            raise ValueError("invalid research state; live approval is not available in this phase")
        note = str(note)
        if len(note) > 10_000:
            raise ValueError("research note is too long")
        clean_tags = []
        for raw in tags:
            value = " ".join(str(raw).strip().split())
            if value and value.casefold() not in {t.casefold() for t in clean_tags}:
                if len(value) > 40:
                    raise ValueError("research tags must be 40 characters or fewer")
                clean_tags.append(value)
        if len(clean_tags) > 20:
            raise ValueError("at most 20 research tags are allowed")
        token, identity = self._research_identity(key)
        now = self.clock().isoformat()
        body = json.dumps(identity, sort_keys=True, separators=(",", ":"), allow_nan=False)
        with self.connection(True) as c:
            old = c.execute(
                """SELECT * FROM research_app_annotation
                   WHERE app_id=? AND parameter_token=?""",
                (app_id, token),
            ).fetchone()
            if old is not None and json.loads(old["parameter_identity_json"]) != identity:
                raise ConcurrencyConflict("parameter token belongs to a different saved identity")
            if old is None and app_id == "low-volatility" and getattr(key, "legacy_token", token) != token:
                legacy = c.execute(
                    """SELECT *
                       FROM research_app_annotation WHERE app_id=? AND parameter_token=?""",
                    (app_id, key.legacy_token),
                ).fetchone()
                if legacy is not None and json.loads(legacy["parameter_identity_json"]) == identity:
                    old = legacy
                    token = key.legacy_token
            current = old["version"] if old else 0
            if int(expected_version) != current:
                raise ConcurrencyConflict("research annotation changed; reload before saving")
            if old and preserve_provenance:
                artifact_generated_at = old["artifact_generated_at"]
                methodology_version = old["methodology_version"]
                artifact_sweep_id = old["artifact_sweep_id"]
            version = current + 1
            if old:
                c.execute(
                    """UPDATE research_app_annotation
                       SET parameter_identity_json=?,symbol=?,state=?,note=?,version=?,
                           artifact_generated_at=?,methodology_version=?,updated_at=?,artifact_sweep_id=?
                       WHERE app_id=? AND parameter_token=?""",
                    (
                        body,
                        identity["symbol"],
                        state,
                        note,
                        version,
                        artifact_generated_at,
                        methodology_version,
                        now,
                        artifact_sweep_id,
                        app_id,
                        token,
                    ),
                )
            else:
                c.execute(
                    """INSERT INTO research_app_annotation
                       (app_id,parameter_token,parameter_identity_json,symbol,state,note,version,
                        artifact_generated_at,methodology_version,created_at,updated_at,artifact_sweep_id)
                       VALUES(?,?,?,?,?,?,?,?,?,?,?,?)""",
                    (
                        app_id,
                        token,
                        body,
                        identity["symbol"],
                        state,
                        note,
                        version,
                        artifact_generated_at,
                        methodology_version,
                        now,
                        now,
                        artifact_sweep_id,
                    ),
                )
            c.execute(
                """DELETE FROM research_app_parameter_tag
                   WHERE app_id=? AND parameter_token=?""",
                (app_id, token),
            )
            c.executemany(
                "INSERT INTO research_app_parameter_tag VALUES(?,?,?)",
                [(app_id, token, item) for item in clean_tags],
            )
            if before_commit:
                before_commit()
        return self.research_annotation(key, app_id)

    def shortlist_research_annotations(
        self,
        keys,
        artifact_generated_at=None,
        methodology_version=None,
        app_id="spikescope",
        refresh_generation=False,
        artifact_sweep_id=None,
        provenance_by_token=None,
        before_commit=None,
    ):
        """Atomically shortlist a frozen set, preserving notes and tags.

        Per-token provenance supports multi-configuration publications. Artifact
        checks run before commit so a replacement rolls back the entire write.
        Existing review provenance remains intact unless explicitly refreshed.
        """
        unique = []
        seen = set()
        for key in keys:
            token, identity = self._research_identity(key)
            if token not in seen:
                seen.add(token)
                unique.append((token, identity, key))
        now = self.clock().isoformat()
        created = updated = already_shortlisted = 0
        with self.connection(True) as c:
            for token, identity, key in unique:
                provenance = (provenance_by_token or {}).get(token, {})
                generated = provenance.get("artifact_generated_at", artifact_generated_at)
                methodology = provenance.get("methodology_version", methodology_version)
                sweep = provenance.get("artifact_sweep_id", artifact_sweep_id)
                old = c.execute(
                    """SELECT * FROM research_app_annotation
                       WHERE app_id=? AND parameter_token=?""",
                    (app_id, token),
                ).fetchone()
                if (
                    old is None
                    and app_id == "low-volatility"
                    and getattr(key, "legacy_token", token) != token
                ):
                    legacy = c.execute(
                        "SELECT * FROM research_app_annotation WHERE app_id=? AND parameter_token=?",
                        (app_id, key.legacy_token),
                    ).fetchone()
                    if legacy and json.loads(legacy["parameter_identity_json"]) == identity:
                        old, token = legacy, key.legacy_token
                if old and json.loads(old["parameter_identity_json"]) != identity:
                    raise ConcurrencyConflict("parameter token belongs to a different saved identity")
                if old is None:
                    body = json.dumps(identity, sort_keys=True, separators=(",", ":"), allow_nan=False)
                    c.execute(
                        """INSERT INTO research_app_annotation
                           (app_id,parameter_token,parameter_identity_json,symbol,state,note,version,
                            artifact_generated_at,methodology_version,created_at,updated_at,artifact_sweep_id)
                           VALUES(?,?,?,?,?,?,?,?,?,?,?,?)""",
                        (
                            app_id,
                            token,
                            body,
                            identity["symbol"],
                            "shortlisted",
                            "",
                            1,
                            generated,
                            methodology,
                            now,
                            now,
                            sweep,
                        ),
                    )
                    created += 1
                elif old["state"] == "shortlisted" and (
                    not refresh_generation
                    or (
                        old["artifact_generated_at"] == generated
                        and old["methodology_version"] == methodology
                        and old["artifact_sweep_id"] == sweep
                    )
                ):
                    already_shortlisted += 1
                else:
                    if refresh_generation:
                        c.execute(
                            """UPDATE research_app_annotation
                               SET state='shortlisted',version=version+1,updated_at=?,
                                   artifact_generated_at=?,methodology_version=?,artifact_sweep_id=?
                               WHERE app_id=? AND parameter_token=?""",
                            (now, generated, methodology, sweep, app_id, token),
                        )
                    else:
                        c.execute(
                            """UPDATE research_app_annotation
                               SET state='shortlisted',version=version+1,updated_at=?
                               WHERE app_id=? AND parameter_token=?""",
                            (now, app_id, token),
                        )
                    updated += 1
            if before_commit:
                before_commit()
        return {
            "matched_count": len(unique),
            "changed_count": created + updated,
            "created_count": created,
            "updated_count": updated,
            "already_shortlisted_count": already_shortlisted,
        }

    def saved_comparisons(self, app_id="spikescope"):
        with self.connection() as c:
            return [
                {**dict(row), "parameter_keys": json.loads(row["parameter_keys_json"])}
                for row in c.execute(
                    """SELECT * FROM research_app_saved_comparison
                           WHERE app_id=? ORDER BY updated_at DESC""",
                    (app_id,),
                )
            ]

    def save_comparison(self, comparison_id, name, parameter_keys, expected_version=0, app_id="spikescope"):
        if not comparison_id or len(comparison_id) > 100 or not name.strip() or len(name) > 120:
            raise ValueError("invalid saved comparison identity or name")
        if not 1 <= len(parameter_keys) <= 6:
            raise ValueError("saved comparisons require one to six parameter sets")
        now = self.clock().isoformat()
        body = json.dumps(parameter_keys, allow_nan=False)
        with self.connection(True) as c:
            old = c.execute(
                """SELECT version,created_at FROM research_app_saved_comparison
                   WHERE app_id=? AND id=?""",
                (app_id, comparison_id),
            ).fetchone()
            current = old["version"] if old else 0
            if int(expected_version) != current:
                raise ConcurrencyConflict("saved comparison changed; reload before saving")
            if old:
                c.execute(
                    """UPDATE research_app_saved_comparison
                       SET name=?,parameter_keys_json=?,version=?,updated_at=?
                       WHERE app_id=? AND id=?""",
                    (name.strip(), body, current + 1, now, app_id, comparison_id),
                )
            else:
                c.execute(
                    "INSERT INTO research_app_saved_comparison VALUES(?,?,?,?,?,?,?)",
                    (app_id, comparison_id, name.strip(), body, 1, now, now),
                )
        return next(item for item in self.saved_comparisons(app_id) if item["id"] == comparison_id)
