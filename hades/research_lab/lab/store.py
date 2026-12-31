"""Persistent catalog and user-owned research state, independent of Hades dashboard."""

from contextlib import contextmanager
from datetime import datetime, timezone
import json
from pathlib import Path
import shutil
import sqlite3
from uuid import uuid4

import duckdb

from core.study_catalog import STUDY_CATALOG
from . import accounting, artifacts
from .models import (DipImportSpec, LowVolatilityImportSpec, StudyImportSpec, ExperimentInput,
                     NoteInput, ShortlistInput, retired_definition)

SCHEMA = """
CREATE TABLE IF NOT EXISTS experiments (
 id TEXT PRIMARY KEY, name TEXT NOT NULL, hypothesis TEXT NOT NULL, status TEXT NOT NULL,
 spec_json TEXT NOT NULL, created_at TEXT NOT NULL, updated_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS runs (
 id TEXT PRIMARY KEY, experiment_id TEXT NOT NULL REFERENCES experiments(id),
 experiment_name TEXT NOT NULL, kind TEXT NOT NULL, state TEXT NOT NULL,
 spec_json TEXT NOT NULL, created_at TEXT NOT NULL, finished_at TEXT,
 origin TEXT NOT NULL, external_key TEXT UNIQUE, methodology TEXT, fingerprint TEXT,
 context_key TEXT, context_json TEXT, manifest_json TEXT, summary_json TEXT,
 artifact_path TEXT, source_path TEXT, error TEXT
);
CREATE TABLE IF NOT EXISTS results (
 run_id TEXT NOT NULL REFERENCES runs(id), parameter_id TEXT NOT NULL, match_key TEXT NOT NULL,
 benchmark TEXT NOT NULL, settings_json TEXT NOT NULL, metrics_json TEXT NOT NULL,
 mean_return REAL, median_return REAL, win_rate REAL, closed_trades INTEGER NOT NULL, worst_mae REAL,
 PRIMARY KEY(run_id,parameter_id), UNIQUE(run_id,match_key)
);
CREATE INDEX IF NOT EXISTS results_match ON results(match_key,run_id);
CREATE INDEX IF NOT EXISTS results_rank ON results(run_id,mean_return DESC);
CREATE TABLE IF NOT EXISTS shortlist (
 run_id TEXT NOT NULL, parameter_id TEXT NOT NULL, status TEXT NOT NULL, label TEXT NOT NULL,
 notes TEXT NOT NULL, created_at TEXT NOT NULL, updated_at TEXT NOT NULL,
 PRIMARY KEY(run_id,parameter_id), FOREIGN KEY(run_id,parameter_id) REFERENCES results(run_id,parameter_id)
);
CREATE TABLE IF NOT EXISTS notes (
 id TEXT PRIMARY KEY, title TEXT NOT NULL, body TEXT NOT NULL,
 experiment_id TEXT REFERENCES experiments(id), run_id TEXT REFERENCES runs(id),
 created_at TEXT NOT NULL, updated_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS deleted_runs (
 id TEXT PRIMARY KEY, external_key TEXT UNIQUE, deleted_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS runs_experiment ON runs(experiment_id,created_at DESC);
"""
# Keep the existing stop80 cache intact. Each additional fixed threshold has
# the same schema, independently materialized from the original evidence.
ADJUSTMENT_SCHEMA = """
CREATE TABLE IF NOT EXISTS {mode}_results (
 run_id TEXT NOT NULL, parameter_id TEXT NOT NULL, metrics_json TEXT NOT NULL,
 mean_return REAL, median_return REAL, win_rate REAL, worst_mae REAL,
 PRIMARY KEY(run_id,parameter_id), FOREIGN KEY(run_id,parameter_id) REFERENCES results(run_id,parameter_id)
);
CREATE TABLE IF NOT EXISTS {mode}_summaries (
 run_id TEXT PRIMARY KEY REFERENCES runs(id), summary_json TEXT NOT NULL
);
CREATE VIEW IF NOT EXISTS {mode}_result_index AS SELECT r.run_id,r.parameter_id,r.match_key,r.benchmark,
 r.settings_json,s.metrics_json,s.mean_return,s.median_return,s.win_rate,r.closed_trades,s.worst_mae
 FROM results r JOIN {mode}_results s USING(run_id,parameter_id);
"""
SCHEMA += "".join(ADJUSTMENT_SCHEMA.format(mode=mode) for mode in accounting.STOP_THRESHOLDS)
SORTS = {"mean": "mean_return", "median": "median_return", "win": "win_rate", "trades": "closed_trades", "mae": "worst_mae"}


class Conflict(ValueError):
    """Valid request that conflicts with persisted state."""


class Missing(ValueError):
    """Requested identity does not exist."""


def now() -> str:
    return datetime.now(timezone.utc).isoformat()


def decoded(row, fields):
    result = dict(row)
    for field in fields:
        if field in result:
            value = result.pop(field)
            result[field.removesuffix("_json")] = json.loads(value) if value is not None else None
    return result


def same_file_contents(source: Path, archive: Path) -> bool:
    """Check immutable archived bytes without loading a sweep into memory."""
    try:
        if source.stat().st_size != archive.stat().st_size:
            return False
        with source.open("rb") as current, archive.open("rb") as saved:
            while block := current.read(1024 * 1024):
                if block != saved.read(len(block)):
                    return False
            return not saved.read(1)
    except OSError:
        # An unavailable archive cannot establish a previous validation.
        return False


class Store:
    def __init__(self, root: Path):
        self.root = root.resolve()
        self.root.mkdir(parents=True, exist_ok=True)
        (self.root / "runs").mkdir(exist_ok=True)
        self.path = self.root / "catalog.sqlite3"
        with self.connect() as db:
            db.executescript(SCHEMA)

    @contextmanager
    def connect(self):
        db = sqlite3.connect(self.path, timeout=30)
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA foreign_keys=ON")
        db.execute("PRAGMA busy_timeout=30000")
        try:
            with db:
                yield db
        finally:
            db.close()

    def run_dir(self, run_id: str) -> Path:
        # All published IDs are system-generated, and no path can escape runs/.
        if not run_id or any(char not in "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-" for char in run_id):
            raise Missing("Unknown run")
        return self.root / "runs" / run_id

    @staticmethod
    def _experiment(row):
        value = decoded(row, ["spec_json"])
        spec = value["spec"]
        kind = spec["kind"]
        if kind in artifacts.IMPORTED_KINDS:
            value["runnable"] = False
            retired_source = (kind in (artifacts.low_volatility_artifacts.DIRECTIONAL_KINDS |
                                      {"dip", "volatility_spike", "volatility_spike_all_markets"})
                              or (kind == "dip_all_markets" and
                                  spec.get("parameter_grid", {}).get("analyses") == ["vol-threshold-short"]))
            value["retired_reason"] = (
                "This producer has been retired from Lab source discovery; archived results remain available."
                if retired_source else
                f"Run {artifacts.study_artifacts.SCRIPTS[kind]} externally and import its output."
                if kind in artifacts.study_artifacts.SCRIPTS else
                f"Run {STUDY_CATALOG['high-volatility-short'].producer} externally and import its output."
                if kind in artifacts.low_volatility_artifacts.SHORT_KINDS else
                f"Run {STUDY_CATALOG['low-volatility'].producer} externally and import its output."
                if kind in {"low_volatility", "low_volatility_all_markets"} else
                "Intraday dip/spike and volatility runs must be produced by the corresponding 02*.py script and imported into the Lab."
            )
            return value
        value["runnable"] = not retired_definition(value["spec"])
        value["retired_reason"] = None if value["runnable"] else (
            "This historical definition used a retired artifact replay. Edit it to choose a standalone policy and grid."
        )
        return value

    def get_experiment(self, experiment_id: str):
        with self.connect() as db:
            row = db.execute("SELECT * FROM experiments WHERE id=?", [experiment_id]).fetchone()
        if row is None:
            raise Missing("Experiment not found")
        return self._experiment(row)

    def experiments(self):
        with self.connect() as db:
            rows = db.execute("""SELECT e.*, (SELECT count(*) FROM runs r WHERE r.experiment_id=e.id) AS run_count,
                (SELECT id FROM runs r WHERE r.experiment_id=e.id AND state='complete' ORDER BY created_at DESC,id DESC LIMIT 1) AS latest_run_id
                FROM experiments e ORDER BY e.created_at DESC,e.name""").fetchall()
        return [self._experiment(row) for row in rows]

    def save_experiment(self, value: ExperimentInput, experiment_id=None):
        created = now()
        spec = artifacts.canonical(value.spec.model_dump(mode="json"))
        if isinstance(value.spec, (DipImportSpec, LowVolatilityImportSpec, StudyImportSpec)):
            if experiment_id is None:
                raise Conflict("Imported experiments are created by importing producer artifacts")
            existing = self.get_experiment(experiment_id)["spec"]
            if existing.get("kind") != value.spec.kind or type(value.spec).model_validate(existing) != value.spec:
                raise Conflict("The imported configuration cannot be edited")
            spec = artifacts.canonical(existing)
        elif experiment_id is not None and self.get_experiment(experiment_id)["spec"]["kind"] in artifacts.IMPORTED_KINDS:
            raise Conflict("The imported research family cannot be changed")
        with self.connect() as db:
            if experiment_id is None:
                experiment_id = uuid4().hex
                db.execute("INSERT INTO experiments VALUES(?,?,?,?,?,?,?)", [experiment_id, value.name, value.hypothesis,
                           value.status, spec, created, created])
            else:
                updated = db.execute("UPDATE experiments SET name=?,hypothesis=?,status=?,spec_json=?,updated_at=? WHERE id=?",
                                     [value.name, value.hypothesis, value.status, spec, created, experiment_id])
                if not updated.rowcount:
                    raise Missing("Experiment not found")
        return self.get_experiment(experiment_id)

    def get_run(self, run_id: str):
        with self.connect() as db:
            row = db.execute("SELECT * FROM runs WHERE id=?", [run_id]).fetchone()
        if row is None:
            raise Missing("Run not found")
        return decoded(row, ["spec_json", "manifest_json", "summary_json", "context_json"])

    def runs(self):
        with self.connect() as db:
            rows = db.execute("""SELECT id,experiment_id,experiment_name,kind,state,created_at,finished_at,origin,
                methodology,fingerprint,context_key,summary_json,error,source_path
                FROM runs ORDER BY created_at DESC,id DESC""").fetchall()
        return [decoded(row, ["summary_json"]) for row in rows]

    def ensure_stop80(self, run_id):
        return self.ensure_adjusted(run_id, accounting.STOP80)

    def ensure_adjusted(self, run_id, mode):
        """Build the derived index once from immutable trade evidence."""
        if accounting.stop_threshold(mode) is None:
            raise ValueError("Original accounting does not require an adjusted index")
        run = self._complete(run_id)
        if run["manifest"].get("has_trades") is False:
            raise Conflict(run["manifest"]["evidence_unavailable"])
        if artifacts.return_mode(run["manifest"]) != "simple":
            raise Conflict(f"The fixed {accounting.stop_label(mode)} loss accounting requires simple returns; select original accounting for log-mode runs")
        with self.connect() as db:
            cached = db.execute(f"SELECT summary_json FROM {mode}_summaries WHERE run_id=?", [run_id]).fetchone()
            if cached:
                return json.loads(cached[0])
            base = db.execute("SELECT parameter_id,metrics_json FROM results WHERE run_id=?", [run_id]).fetchall()
        kind = artifacts.storage_kind(run)
        adjusted = accounting.read_adjustments(self.artifact_path(run), kind, mode=mode)
        merged = []
        for row in base:
            original = json.loads(row["metrics_json"])
            adjustment = adjusted.get(row["parameter_id"], {})
            if original["closed_trades"] != adjustment.get("closed_observations", 0):
                raise Conflict("Archived trade count does not match the parameter metrics")
            merged.append((row["parameter_id"], accounting.merge_metrics(original, adjustment, kind)))
        summary = accounting.summarize([metrics for _, metrics in merged])
        with self.connect() as db:
            db.execute("BEGIN IMMEDIATE")
            cached = db.execute(f"SELECT summary_json FROM {mode}_summaries WHERE run_id=?", [run_id]).fetchone()
            if cached:
                return json.loads(cached[0])
            if not db.execute("SELECT 1 FROM runs WHERE id=? AND state='complete'", [run_id]).fetchone():
                raise Missing("Run was removed while calculating adjusted accounting")
            db.executemany(f"INSERT INTO {mode}_results VALUES(?,?,?,?,?,?,?)", [
                (run_id, param, artifacts.canonical(m), m["mean_return_pct"], m["median_return_pct"], m["win_rate_pct"], m["worst_mae_pct"])
                for param, m in merged])
            db.execute(f"INSERT INTO {mode}_summaries VALUES(?,?)", [run_id, artifacts.canonical(summary)])
        return summary

    def accounted_run(self, run_id, mode=accounting.ORIGINAL):
        run = self.get_run(run_id)
        run["accounting"] = mode
        if accounting.stop_threshold(mode) is not None and run["state"] == "complete":
            if run["manifest"].get("has_trades") is False:
                run["accounting_unavailable"] = run["manifest"]["evidence_unavailable"]
            elif artifacts.return_mode(run["manifest"]) != "simple":
                run["accounting_unavailable"] = f"Fixed {accounting.stop_label(mode)} loss accounting requires simple returns; original result shown."
            else:
                run["summary"] = self.ensure_adjusted(run_id, mode)
        return run

    def accounted_runs(self, mode=accounting.ORIGINAL):
        runs = self.runs()
        if accounting.stop_threshold(mode) is not None:
            for run in runs:
                if run["state"] == "complete":
                    detailed = self.accounted_run(run["id"], mode)
                    run["summary"] = detailed["summary"]
                    if detailed.get("accounting_unavailable"):
                        run["accounting_unavailable"] = detailed["accounting_unavailable"]
        return runs

    def accounting_relation(self, mode, run_ids):
        if accounting.stop_threshold(mode) is None:
            return "results"
        for run_id in run_ids:
            self.ensure_adjusted(run_id, mode)
        return f"{mode}_result_index"

    def artifact_path(self, run: dict) -> Path:
        if not run.get("artifact_path"):
            raise Conflict("Run has no complete artifact")
        expected = self.run_dir(run["id"]) / "results.duckdb"
        if (self.root / run["artifact_path"]).resolve() != expected.resolve():
            raise Conflict("Invalid archived artifact location")
        return expected

    @staticmethod
    def insert_results(db, run_id, artifact):
        db.executemany("INSERT INTO results VALUES(?,?,?,?,?,?,?,?,?,?,?)", [
            (run_id, row["parameter_id"], row["match_key"],
             row["settings"].get("symbol", "ALL_MARKETS") if artifact.kind in artifacts.IMPORTED_KINDS else row["settings"]["benchmark_symbol"],
             artifacts.canonical(row["settings"]), artifacts.canonical(row["metrics"]),
             row["metrics"]["mean_return_pct"], row["metrics"]["median_return_pct"], row["metrics"]["win_rate_pct"],
             row["metrics"]["closed_trades"], row["metrics"]["worst_mae_pct"])
            for row in artifact.rows
        ])

    def _completed_values(self, artifact, run_id):
        return (artifact.manifest["methodology_version"],
                None if artifact.kind in artifacts.IMPORTED_KINDS else artifacts.source_fingerprint(artifact.manifest),
                artifacts.digest(artifact.context), artifacts.canonical(artifact.context),
                artifacts.canonical(artifact.manifest), artifacts.canonical(artifact.summary),
                str(Path("runs") / run_id / "results.duckdb"))

    def import_artifact(self, source: Path, *, _original_source=None):
        if source.suffix.lower() == ".csv":
            from tempfile import TemporaryDirectory
            with TemporaryDirectory(prefix="csv-import-", dir=self.root) as temporary:
                assert Path(temporary).resolve().is_relative_to(self.root.resolve())
                snapshot = Path(temporary) / "results.duckdb"
                artifacts.spike_atr_artifacts.snapshot_csv(source, snapshot)
                return self.import_artifact(snapshot, _original_source=source)
        reported_source = _original_source or source
        # Identify the generation before scanning full trade/fill evidence.
        # Keep the source locked while checking whether a validated archive
        # already contains exactly these bytes.
        with duckdb.connect(str(source), read_only=True, config={"threads": 4}) as db:
            manifest = artifacts.read_manifest(db)
            external_key = artifacts.digest(manifest)
            if source.with_name(source.name + ".wal").exists():
                raise Conflict("Source is not checkpointed; retry after the producer finishes")
            with self.connect() as catalog:
                deleted = catalog.execute("SELECT id FROM deleted_runs WHERE external_key=?", [external_key]).fetchone()
                row = catalog.execute("SELECT id,artifact_path FROM runs WHERE external_key=?", [external_key]).fetchone()
            if deleted:
                return {"run_id": deleted["id"], "status": "deleted", "source": str(reported_source)}
            if row:
                # Dip already uses the generation receipt as its fast path.
                # TWAP archives additionally require byte-for-byte equality;
                # a changed file with the same manifest is still validated.
                if artifacts.artifact_kind(manifest) in {"dip", "spike_atr"} or same_file_contents(
                    source, self.artifact_path(dict(row))
                ):
                    return {"run_id": row["id"], "status": "existing", "source": str(reported_source)}
        artifact = artifacts.inspect_artifact(source)
        if artifact.external_key != external_key:
            raise Conflict("Source changed during inspection; retry after the producer finishes")
        if row:
            return {"run_id": row["id"], "status": "existing", "source": str(reported_source)}
        experiment_id, title, spec = artifacts.seed_experiment(artifact)
        run_id = "import-" + artifact.external_key[:24]
        directory = self.run_dir(run_id)
        directory.mkdir(exist_ok=True)
        destination = directory / "results.duckdb"
        staging = directory / "results.importing"
        # Hold a read-only database handle while copying; reject dirty files.
        try:
            with duckdb.connect(str(source), read_only=True, config={"threads": 4}) as locked:
                if artifacts.digest(artifacts.read_manifest(locked)) != artifact.external_key or source.with_name(source.name + ".wal").exists():
                    raise Conflict("Source was changed or is not checkpointed; retry after the producer finishes")
                shutil.copyfile(source, staging)
            with duckdb.connect(str(staging), read_only=True, config={"threads": 4}) as copied:
                if artifacts.digest(artifacts.read_manifest(copied)) != artifact.external_key:
                    raise Conflict("Archived manifest does not match source")
            staging.replace(destination)
            (directory / "manifest.json").write_text(json.dumps(artifact.manifest, indent=2, ensure_ascii=False), encoding="utf-8")
            (directory / "config.json").write_text(json.dumps(spec, indent=2, ensure_ascii=False), encoding="utf-8")
            created = artifact.manifest["generated_at_utc"]
            with self.connect() as db:
                db.execute("INSERT OR IGNORE INTO experiments VALUES(?,?,?,?,?,?,?)",
                           [experiment_id, title, "", "untested", artifacts.canonical(spec), now(), now()])
                db.execute("""INSERT INTO runs(id,experiment_id,experiment_name,kind,state,spec_json,created_at,finished_at,
                    origin,external_key,methodology,fingerprint,context_key,context_json,manifest_json,summary_json,
                    artifact_path,source_path) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                           [run_id, experiment_id, title, artifact.kind, "complete", artifacts.canonical(spec), created, created,
                            "imported", artifact.external_key, *self._completed_values(artifact, run_id), str(reported_source.resolve())])
                self.insert_results(db, run_id, artifact)
        finally:
            staging.unlink(missing_ok=True)
        return {"run_id": run_id, "status": "imported", "source": str(reported_source)}

    def import_existing(self, output_root=artifacts.OUTPUT_ROOT):
        results = []
        for path in artifacts.existing_sources(output_root):
            try:
                if not path.is_file():
                    raise FileNotFoundError(f"Source artifact not found: {path.name}")
                results.append(self.import_artifact(path))
            except (OSError, ValueError, KeyError, duckdb.Error, sqlite3.Error) as exc:
                results.append({"status": "failed", "source": str(path), "detail": str(exc)})
        return results

    def _checked_run_directory(self, run_id, *, staged=False):
        """Return only an exact, non-redirected child of the owned archive root."""
        original = self.run_dir(run_id)  # validates identity before path construction
        parent = self.root / (".deletion_staging" if staged else "runs")
        path = parent / original.name
        if parent.resolve() != parent or path.resolve() != path:
            raise Conflict("Run archive path is redirected; deletion was refused")
        if path.exists() and not path.is_dir():
            raise Conflict("Run archive path is not a directory; deletion was refused")
        return path

    def _deletion_impact(self, db, run):
        run_id = run["id"]
        active = db.execute("SELECT 1 FROM runs WHERE state IN ('queued','running') LIMIT 1").fetchone() is not None
        archive = self._checked_run_directory(run_id)
        return {
            "run_id": run_id, "experiment_name": run["experiment_name"], "state": run["state"],
            "parameter_count": db.execute("SELECT count(*) FROM results WHERE run_id=?", [run_id]).fetchone()[0],
            "shortlist_count": db.execute("SELECT count(*) FROM shortlist WHERE run_id=?", [run_id]).fetchone()[0],
            "note_count": db.execute("SELECT count(*) FROM notes WHERE run_id=?", [run_id]).fetchone()[0],
            "dependent_experiments": [], "archive_exists": archive.is_dir(),
            "can_delete": not active, "reason": "Wait for the active research run to finish before deleting archives." if active else None,
        }

    def deletion_impact(self, run_id):
        with self.connect() as db:
            run = db.execute("SELECT * FROM runs WHERE id=?", [run_id]).fetchone()
            if run is None:
                raise Missing("Run not found")
            return self._deletion_impact(db, run)

    def _purge_staged_archive(self, run_id):
        path = self._checked_run_directory(run_id, staged=True)
        if path.exists():
            shutil.rmtree(path)

    def purge_retired_studies(self):
        """Retire imported runs through the normal crash-recoverable archive deletion."""
        kinds = ('low_volume', 'low_volume_all_markets')
        with self.connect() as db:
            runs = db.execute("SELECT id FROM runs WHERE kind IN (?,?)", kinds).fetchall()
        for run in runs:
            self.delete_run(run['id'])
        with self.connect() as db:
            retired = "SELECT id FROM experiments WHERE json_extract(spec_json,'$.kind') IN (?,?)"
            db.execute(f"DELETE FROM notes WHERE experiment_id IN ({retired})", kinds)
            db.execute(f"DELETE FROM experiments WHERE id IN ({retired})", kinds)

    def delete_run(self, run_id):
        """Stage files, commit the catalog deletion, then purge only that archive.

        A crash/rollback before commit leaves a restorable staged directory;
        after commit the deletion record makes pending cleanup unambiguous.
        """
        archive = self._checked_run_directory(run_id)
        stage = self._checked_run_directory(run_id, staged=True)
        moved = False
        try:
            with self.connect() as db:
                db.execute("BEGIN IMMEDIATE")
                run = db.execute("SELECT * FROM runs WHERE id=?", [run_id]).fetchone()
                if run is None:
                    raise Missing("Run not found")
                impact = self._deletion_impact(db, run)
                if not impact["can_delete"]:
                    raise Conflict(impact["reason"])
                if stage.exists():
                    raise Conflict("A previous deletion is awaiting recovery; restart the Lab before retrying")
                if archive.exists():
                    stage.parent.mkdir(exist_ok=True)
                    try:
                        archive.rename(stage)
                    except OSError as exc:
                        raise Conflict("Archive is in use or cannot be moved; no run data was deleted") from exc
                    moved = True
                # Retain notes and experiments; a note that was linked only to
                # this run is now linked to its originating experiment instead.
                db.execute("UPDATE notes SET run_id=NULL,experiment_id=coalesce(experiment_id,?),updated_at=? WHERE run_id=?",
                           [run["experiment_id"], now(), run_id])
                db.execute("DELETE FROM shortlist WHERE run_id=?", [run_id])
                for mode in accounting.STOP_THRESHOLDS:
                    db.execute(f"DELETE FROM {mode}_results WHERE run_id=?", [run_id])
                    db.execute(f"DELETE FROM {mode}_summaries WHERE run_id=?", [run_id])
                db.execute("DELETE FROM results WHERE run_id=?", [run_id])
                db.execute("INSERT INTO deleted_runs VALUES(?,?,?)", [run_id, run["external_key"], now()])
                db.execute("DELETE FROM runs WHERE id=?", [run_id])
        except BaseException:
            if moved:
                try:
                    stage.rename(archive)
                except OSError as exc:
                    raise Conflict("Deletion was not committed; archive recovery is pending. Restart the Lab.") from exc
            raise
        try:
            self._purge_staged_archive(run_id)
        except (OSError, Conflict) as exc:
            return {**impact, "deleted": True, "cleanup_pending": True,
                    "cleanup_error": f"Catalog deleted; archive cleanup is pending until restart: {exc}"}
        return {**impact, "deleted": True, "cleanup_pending": False}

    def recover_deletions(self):
        """Recover only recognized staged run directories under the Lab's lock."""
        parent = self.root / ".deletion_staging"
        if not parent.is_dir():
            return []
        if parent.resolve() != parent:
            return ["Deletion staging directory is redirected; no recovery performed"]
        issues = []
        for path in parent.iterdir():
            try:
                stage = self._checked_run_directory(path.name, staged=True)
                archive = self._checked_run_directory(path.name)
                with self.connect() as db:
                    live = db.execute("SELECT 1 FROM runs WHERE id=?", [path.name]).fetchone()
                    deleted = db.execute("SELECT 1 FROM deleted_runs WHERE id=?", [path.name]).fetchone()
                if live and not deleted and not archive.exists():
                    stage.rename(archive)
                elif deleted and not live:
                    self._purge_staged_archive(path.name)
                else:
                    issues.append(f"Unrecognized staging directory left untouched: {path.name}")
            except (OSError, ValueError) as exc:
                issues.append(f"Deletion recovery for {path.name}: {exc}")
        return issues

    def reserve_run(self, experiment_id):
        experiment = self.get_experiment(experiment_id)
        if not experiment["runnable"]:
            raise Conflict(experiment["retired_reason"])
        value = ExperimentInput(name=experiment["name"], hypothesis=experiment["hypothesis"], status=experiment["status"], spec=experiment["spec"])
        run_id = uuid4().hex
        with self.connect() as db:
            db.execute("BEGIN IMMEDIATE")
            if db.execute("SELECT 1 FROM runs WHERE state IN ('queued','running') LIMIT 1").fetchone():
                raise Conflict("Another research run is active; wait for it to finish")
            db.execute("""INSERT INTO runs(id,experiment_id,experiment_name,kind,state,spec_json,created_at,origin)
                VALUES(?,?,?,?,?,?,?,?)""", [run_id, experiment_id, experiment["name"], value.spec.kind, "queued",
                                            artifacts.canonical(experiment["spec"]), now(), "lab"])
        return self.get_run(run_id)

    def mark_running(self, run_id):
        with self.connect() as db:
            db.execute("UPDATE runs SET state='running' WHERE id=? AND state='queued'", [run_id])

    def mark_failed(self, run_id, detail):
        with self.connect() as db:
            db.execute("UPDATE runs SET state='failed',error=?,finished_at=? WHERE id=? AND state IN ('queued','running')",
                       [str(detail)[:8000], now(), run_id])

    def interrupt_previous(self):
        with self.connect() as db:
            db.execute("UPDATE runs SET state='failed',error='Application stopped before completion; inspect the run log and rerun.',finished_at=? WHERE state IN ('queued','running')", [now()])

    def complete_run(self, run_id, artifact):
        run = self.get_run(run_id)
        if run["kind"] != artifact.kind:
            raise Conflict("Producer returned a different artifact family")
        with self.connect() as db:
            self.insert_results(db, run_id, artifact)
            changed = db.execute("""UPDATE runs SET state='complete',finished_at=?,external_key=?,methodology=?,fingerprint=?,context_key=?,
                context_json=?,manifest_json=?,summary_json=?,artifact_path=? WHERE id=? AND state='running'""",
                                 [now(), artifact.external_key, *self._completed_values(artifact, run_id), run_id])
            if changed.rowcount != 1:
                raise Conflict("Run is no longer active")

    def _complete(self, run_id):
        run = self.get_run(run_id)
        if run["state"] != "complete":
            raise Conflict("Run does not have completed results")
        return run

    def results(self, run_id, *, benchmark="", sort="mean", limit=50, offset=0, mode=accounting.ORIGINAL):
        self._complete(run_id)
        relation = self.accounting_relation(mode, [run_id])
        column = SORTS[sort]
        where, bindings = "run_id=?", [run_id]
        if benchmark:
            where += " AND benchmark=?"
            bindings.append(benchmark)
        with self.connect() as db:
            total = db.execute(f"SELECT count(*) FROM {relation} WHERE {where}", bindings).fetchone()[0]
            rows = db.execute(f"""SELECT r.*,CASE WHEN s.run_id IS NULL THEN 0 ELSE 1 END AS shortlisted
                FROM {relation} r LEFT JOIN shortlist s USING(run_id,parameter_id) WHERE {where}
                ORDER BY r.{column} IS NULL,r.{column} DESC,r.match_key LIMIT ? OFFSET ?""",
                              [*bindings, limit, offset]).fetchall()
        return {"total": total, "rows": [decoded(row, ["settings_json", "metrics_json"]) for row in rows]}

    def compare(self, run_ids, *, benchmark="", sort="mean", ranking="baseline", limit=50, offset=0, mode=accounting.ORIGINAL):
        if len(run_ids) < 2 or len(run_ids) > 8 or len(set(run_ids)) != len(run_ids):
            raise ValueError("Select 2–8 distinct runs")
        runs = [self._complete(run_id) for run_id in run_ids]
        if any(run["kind"] in artifacts.IMPORTED_KINDS for run in runs):
            return {"total": 0, "rows": [], "reason": "These imported sweeps do not publish source candle fingerprints; cross-run comparison is unavailable."}
        if len({run["context_key"] for run in runs}) != 1:
            return {"total": 0, "rows": [], "reason": "Different source fingerprints, dates, execution methodologies or research scope; no like-for-like comparison."}
        relation = self.accounting_relation(mode, run_ids)
        holders = ",".join("?" for _ in run_ids)
        conditions = f"run_id IN ({holders})"
        match_args = list(run_ids)
        if benchmark:
            conditions += " AND benchmark=?"
            match_args.append(benchmark)
        match_sql = f"SELECT match_key FROM {relation} WHERE {conditions} GROUP BY match_key HAVING count(*)=?"
        match_args.append(len(run_ids))
        column = SORTS[sort]
        rank_expr = f"(z.{column}-b.{column})" if ranking == "delta" else f"b.{column}"
        with self.connect() as db:
            total = db.execute(f"SELECT count(*) FROM ({match_sql})", match_args).fetchone()[0]
            keys = [r[0] for r in db.execute(f"""WITH matched AS ({match_sql})
                SELECT b.match_key FROM matched m JOIN {relation} b USING(match_key)
                JOIN {relation} z USING(match_key) WHERE b.run_id=? AND z.run_id=?
                ORDER BY {rank_expr} IS NULL,{rank_expr} DESC,b.match_key LIMIT ? OFFSET ?""",
                [*match_args, run_ids[0], run_ids[-1], limit, offset])]
            if not keys:
                return {"total": total, "rows": [], "reason": "No shared parameter combinations." if total == 0 else None}
            key_holders = ",".join("?" for _ in keys)
            selected = db.execute(f"""SELECT r.*,CASE WHEN s.run_id IS NULL THEN 0 ELSE 1 END AS shortlisted
                FROM {relation} r LEFT JOIN shortlist s USING(run_id,parameter_id)
                WHERE r.run_id IN ({holders}) AND r.match_key IN ({key_holders})""", [*run_ids, *keys]).fetchall()
        by_key = {}
        for row in selected:
            value = decoded(row, ["settings_json", "metrics_json"])
            item = by_key.setdefault(value["match_key"], {"match_key": value["match_key"], "settings": value["settings"], "values": {}})
            item["values"][value["run_id"]] = {"parameter_id": value["parameter_id"], "metrics": value["metrics"], "shortlisted": bool(value["shortlisted"])}
        return {"total": total, "rows": [by_key[key] for key in keys], "reason": None}

    def parameter(self, run_id, parameter_id, *, mode=accounting.ORIGINAL):
        self._complete(run_id)
        relation = self.accounting_relation(mode, [run_id])
        with self.connect() as db:
            row = db.execute(f"""SELECT r.*,CASE WHEN s.run_id IS NULL THEN 0 ELSE 1 END AS shortlisted
                FROM {relation} r LEFT JOIN shortlist s USING(run_id,parameter_id)
                WHERE run_id=? AND parameter_id=?""", [run_id, parameter_id]).fetchone()
        if row is None:
            raise Missing("Parameter result not found")
        return decoded(row, ["settings_json", "metrics_json"])

    def shortlist(self, *, mode=accounting.ORIGINAL):
        with self.connect() as db:
            rows = db.execute("""SELECT s.*,r.settings_json,r.metrics_json,n.experiment_name,n.methodology
                FROM shortlist s JOIN results r USING(run_id,parameter_id) JOIN runs n ON n.id=s.run_id
                ORDER BY s.updated_at DESC""").fetchall()
        result = [decoded(row, ["settings_json", "metrics_json"]) for row in rows]
        if accounting.stop_threshold(mode) is not None:
            for row in result:
                run = self.get_run(row["run_id"])
                if run["manifest"].get("has_trades") is False:
                    row["accounting_unavailable"] = run["manifest"]["evidence_unavailable"]
                    continue
                if artifacts.return_mode(run["manifest"]) != "simple":
                    row["accounting_unavailable"] = "Original log-mode results shown"
                    continue
                row["metrics"] = self.parameter(row["run_id"], row["parameter_id"], mode=mode)["metrics"]
        return result

    def save_shortlist(self, value: ShortlistInput, *, replace=False):
        self.parameter(value.run_id, value.parameter_id)
        stamp = now()
        with self.connect() as db:
            clause = ("DO UPDATE SET status=excluded.status,label=excluded.label,notes=excluded.notes,updated_at=excluded.updated_at"
                      if replace else "DO NOTHING")
            db.execute(f"INSERT INTO shortlist VALUES(?,?,?,?,?,?,?) ON CONFLICT(run_id,parameter_id) {clause}",
                       [value.run_id, value.parameter_id, value.status, value.label, value.notes, stamp, stamp])

    def remove_shortlist(self, run_id, parameter_id):
        with self.connect() as db:
            db.execute("DELETE FROM shortlist WHERE run_id=? AND parameter_id=?", [run_id, parameter_id])

    def notes(self):
        with self.connect() as db:
            return [dict(row) for row in db.execute("SELECT * FROM notes ORDER BY updated_at DESC,id")]

    def save_note(self, value: NoteInput, note_id=None):
        if value.experiment_id:
            self.get_experiment(value.experiment_id)
        if value.run_id:
            run = self.get_run(value.run_id)
            if value.experiment_id and run["experiment_id"] != value.experiment_id:
                raise Conflict("Selected run belongs to another experiment")
        stamp = now()
        with self.connect() as db:
            if note_id is None:
                note_id = uuid4().hex
                db.execute("INSERT INTO notes VALUES(?,?,?,?,?,?,?)", [note_id, value.title, value.body, value.experiment_id, value.run_id, stamp, stamp])
            elif not db.execute("UPDATE notes SET title=?,body=?,experiment_id=?,run_id=?,updated_at=? WHERE id=?",
                                [value.title, value.body, value.experiment_id, value.run_id, stamp, note_id]).rowcount:
                raise Missing("Note not found")
        return next(note for note in self.notes() if note["id"] == note_id)

    def remove_note(self, note_id):
        with self.connect() as db:
            if not db.execute("DELETE FROM notes WHERE id=?", [note_id]).rowcount:
                raise Missing("Note not found")
