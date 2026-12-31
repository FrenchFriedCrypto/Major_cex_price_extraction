"""Run trusted TWAP producers in an isolated per-run directory."""

import json
import os
from pathlib import Path
import subprocess
import sys
from threading import Event, Lock, Thread

import psutil
from pydantic import TypeAdapter

from core.study_catalog import STUDY_CATALOG
from . import artifacts
from .models import (CombinedSpec, DipImportSpec, LowVolatilityImportSpec, StudyImportSpec,
                     ExperimentSpec, SweepSpec, COMBINED_METHODS, COMBINED_POLICY_APPS)
from .store import Conflict, Store

SPEC_ADAPTER = TypeAdapter(ExperimentSpec)
COMBINED_PRODUCERS = {policy: STUDY_CATALOG[app].producer for policy, app in COMBINED_POLICY_APPS.items()}


def command_for(store: Store, run: dict, directory: Path):
    spec = SPEC_ADAPTER.validate_python(run["spec"])
    if isinstance(spec, (DipImportSpec, LowVolatilityImportSpec, StudyImportSpec)):
        raise Conflict("Imported studies must be run outside the Lab and imported")
    prefix = [sys.executable, "-u"]
    result = directory / "results.duckdb"
    if isinstance(spec, SweepSpec):
        script = STUDY_CATALOG[f"{spec.kind}-twap"].producer_path()
        config = directory / "producer_config.json"
        config.write_text(json.dumps(spec.producer_config(), indent=2, ensure_ascii=False), encoding="utf-8")
        command = [*prefix, str(script), "--config-file", str(config), "--workers", str(spec.workers),
                   "--artifact-path", str(result), "--output-dir", str(directory)]
    else:
        command = [*prefix, str(STUDY_CATALOG[spec.app_id].producer_path()),
                   *spec.producer_args(), "--artifact-path", str(result)]
    return command, result, spec


def check_producer_result(store, artifact, spec):
    if artifact.kind != spec.kind:
        raise Conflict("Producer returned the wrong research family")
    if (artifact.manifest["study_dates"]["start_date"] != spec.start_date.isoformat()
            or artifact.manifest["study_dates"]["end_date"] != spec.end_date.isoformat()):
        raise Conflict("Producer returned a different study period")
    if isinstance(spec, CombinedSpec):
        if artifact.manifest["methodology_version"] != COMBINED_METHODS[spec.app_id]:
            raise Conflict("Producer returned a different position policy")
        actual = artifacts.standalone_spec(artifact.manifest)
        for key, values in spec.producer_grid().items():
            if sorted(values) != sorted(actual.producer_grid()[key]):
                raise Conflict("Producer returned a different requested grid")
        if (sorted(spec.benchmark_symbols) != sorted(actual.benchmark_symbols)
                or sorted(spec.exclude_symbols) != sorted(actual.exclude_symbols)
                or spec.allow_overlapping_events != actual.allow_overlapping_events):
            raise Conflict("Producer returned a different research scope")



class JobManager:
    """One active producer per Lab, with persisted state and owned child cleanup."""

    def __init__(self, store: Store):
        self.store = store
        self.lock = Lock()
        self.stopping = Event()
        self.thread = None
        self.child = None

    def start(self, experiment_id):
        with self.lock:
            if self.stopping.is_set():
                raise Conflict("Research Lab is stopping")
            run = self.store.reserve_run(experiment_id)
            self.thread = Thread(target=self._run, args=(run,), daemon=True, name=f"twap-{run['id'][:8]}")
            try:
                self.thread.start()
            except RuntimeError as exc:
                self.store.mark_failed(run["id"], exc)
                raise
        return run

    def _run(self, run):
        run_id = run["id"]
        directory = self.store.run_dir(run_id)
        try:
            directory.mkdir(exist_ok=False)
            (directory / "config.json").write_text(json.dumps(run["spec"], indent=2, ensure_ascii=False), encoding="utf-8")
            command, output, spec = command_for(self.store, run, directory)
            self.store.mark_running(run_id)
            with (directory / "run.log").open("wb") as log:
                with self.lock:
                    if self.stopping.is_set():
                        raise Conflict("Run interrupted before producer started")
                    env = dict(os.environ, PYTHONIOENCODING="utf-8", PYTHONUNBUFFERED="1")
                    self.child = subprocess.Popen(command, cwd=artifacts.PROJECT_ROOT, env=env,
                                                  stdout=log, stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL,
                                                  creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
                    child = self.child
                code = child.wait()
                with self.lock:
                    self.child = None
            if self.stopping.is_set():
                raise Conflict("Run interrupted by Lab shutdown")
            if code:
                raise Conflict(f"Producer exited with code {code}. See run log for details.")
            if not output.is_file():
                raise Conflict("Producer did not produce a result artifact")
            artifact = artifacts.inspect_artifact(output)
            check_producer_result(self.store, artifact, spec)
            destination = directory / "results.duckdb"
            if output != destination:
                output.replace(destination)
            (directory / "manifest.json").write_text(json.dumps(artifact.manifest, indent=2, ensure_ascii=False), encoding="utf-8")
            self.store.complete_run(run_id, artifact)
        except Exception as exc:
            self.store.mark_failed(run_id, exc)
            if directory.is_dir():
                with (directory / "run.log").open("a", encoding="utf-8") as log:
                    log.write(f"\nLab: {exc}\n")

    def close(self):
        self.stopping.set()
        with self.lock:
            child = self.child
        if child is not None and child.poll() is None:
            try:
                parent = psutil.Process(child.pid)
                processes = parent.children(recursive=True) + [parent]
                for process in processes:
                    try:
                        process.terminate()
                    except psutil.NoSuchProcess:
                        pass
                _, alive = psutil.wait_procs(processes, timeout=5)
                for process in alive:
                    try:
                        process.kill()
                    except psutil.NoSuchProcess:
                        pass
            except psutil.NoSuchProcess:
                pass
            except psutil.AccessDenied:
                child.terminate()
        if self.thread is not None:
            self.thread.join(timeout=15)

    def log_tail(self, run_id, maximum=24000):
        self.store.get_run(run_id)
        path = self.store.run_dir(run_id) / "run.log"
        if not path.is_file():
            return ""
        with path.open("rb") as file:
            file.seek(0, os.SEEK_END)
            size = file.tell()
            file.seek(max(size - maximum, 0))
            text = file.read().decode("utf-8", errors="replace")
        return ("[Showing log tail]\n" if size > maximum else "") + text
