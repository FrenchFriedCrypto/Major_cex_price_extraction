"""One coordinator thread owns one bounded calculation child and all job results."""
import logging
import os
import subprocess
import sys
from datetime import datetime
from pathlib import Path
import threading
import time

from .contracts import AdapterResult
from core.study_catalog import LIVE_STUDIES
from .live_jobs import LiveIndicatorJob
from .registry import APP_ROOT
from .ownership import InstanceLock as InstanceLock  # preserve the existing public import

# Bypass Windows' venv redirector: exactly one calculation interpreter is owned.
ADAPTERS = {'synthetic_demo': [sys.executable, '-m', 'engine.demo']}


class Coordinator:
    """Own the single calculation slot shared by synthetic and live jobs."""

    def __init__(self, store, timeout=20, live_jobs=None, live_timeout=600,
                 live_command_builder=None, live_output_limit=32_000_000,
                 live_log_limit=512_000,
                 low_volatility_live_jobs=None,
                 low_volatility_command_builder=None, dip_live_jobs=None,
                 dip_command_builder=None, crash_twap_live_jobs=None,
                 crash_twap_command_builder=None, simulation=None, updater=None, combined_live_jobs=()):
        self.store = store
        self.timeout = timeout
        self.live_jobs = live_jobs
        self.live_services = {
            service.APP_ID: service for service in (live_jobs,
                                                   low_volatility_live_jobs, dip_live_jobs,
                                                   crash_twap_live_jobs, *combined_live_jobs)
            if service is not None
        }
        if self.live_services.keys() - LIVE_STUDIES.keys():
            raise ValueError('unsupported live-indicator application')
        self.live_timeout = max(1, min(float(live_timeout), 900))
        self.live_command_builder = live_command_builder or self._live_command
        self.low_volatility_command_builder = low_volatility_command_builder or self._live_command
        self.dip_command_builder = dip_command_builder or self._live_command
        self.crash_twap_command_builder = crash_twap_command_builder or self._live_command
        self.live_command_builders = {
            **dict.fromkeys(LIVE_STUDIES, self._live_command),
            'spikescope': self.live_command_builder,
            'low-volatility': self.low_volatility_command_builder,
            'dip': self.dip_command_builder,
            'crash-twap': self.crash_twap_command_builder,
        }
        self.live_output_limit = max(1_000_000, min(int(live_output_limit), 128_000_000))
        self.live_log_limit = max(16_000, min(int(live_log_limit), 4_000_000))
        self.stop_event = threading.Event()
        self.cancelled = set()
        self.guard = threading.Lock()
        self.child = None
        self.thread = None
        self.simulation, self.domain = simulation, None
        self.updater = updater
        if simulation is not None:
            simulation.coordinator = self

    def start(self):
        self.store.interrupt_abandoned()
        for service in self.live_services.values():
            service.interrupt_abandoned()
        if self.simulation and self.simulation.phase != 'ready':
            self.simulation.recover()
        if self.updater:
            self.updater.recover()
        self.thread = threading.Thread(target=self.loop, name='calculation-coordinator', daemon=False)
        self.thread.start()

    def cancel(self, run_id):
        run = self.store.run(run_id)
        if run.status in ('pending', 'running'):
            with self.guard:
                self.cancelled.add(('synthetic', run_id))
        return run

    def cancel_live(self, job_id, app_id='spikescope'):
        service = self.live_services.get(app_id)
        if service is None:
            raise ValueError('live-indicator jobs are not configured')
        job = service.job(job_id)
        if job.status in ('pending', 'running'):
            with self.guard:
                self.cancelled.add(('live', job_id))
        return job

    def is_cancelled(self, run_id, domain='synthetic'):
        with self.guard:
            return (domain, run_id) in self.cancelled

    def stop_child(self):
        if self.child and self.child.poll() is None:
            if self.child.stdin and not self.child.stdin.closed:
                self.child.stdin.close()
            self.child.terminate()
            try:
                self.child.wait(timeout=2)
            except subprocess.TimeoutExpired:
                self.child.kill()
                self.child.wait(timeout=2)

    def _next_live_job(self):
        if not self.live_services:
            return None
        # One global FIFO query keeps insertion order when two app submissions
        # share the same timestamp; ownership is checked before execution.
        app_ids = tuple(self.live_services)
        placeholders = ','.join('?' for _ in app_ids)
        with self.store.connection() as connection:
            row = connection.execute(
                f"SELECT body FROM live_indicator_jobs WHERE status='pending' "
                f"AND app_id IN ({placeholders}) ORDER BY requested_at,rowid LIMIT 1",
                app_ids,
            ).fetchone()
        if row is None:
            return None
        job = LiveIndicatorJob.model_validate_json(row[0])
        if job.app_id not in self.live_services:
            raise ValueError('pending live job belongs to an unconfigured application')
        return job

    def loop(self):
        while not self.stop_event.is_set():
            if self.updater:
                try:
                    self.updater.run_due(self)
                except Exception:
                    logging.exception('Market updater scheduler failed')
                if self.stop_event.is_set():
                    break
            if self.simulation:
                try:
                    self.simulation.cycle()
                except Exception:
                    logging.exception('Simulation work remains retryable; scheduler cycle failed')
                    self.simulation.request_discovery()
            synthetic = self.store.pending()
            live = self._next_live_job()
            choices = []
            if synthetic:
                choices.append((synthetic.requested_at, 0, 'synthetic', synthetic))
            if live:
                choices.append((live.requested_at, 1, 'live', live))
            simulated = self.simulation.pending() if self.simulation else None
            if simulated:
                choices.append((datetime.fromisoformat(simulated['requested_at']),2,'simulation',simulated))
            if not choices:
                if self.simulation:
                    self.simulation.wake.wait(5)
                    self.simulation.wake.clear()
                else:
                    self.stop_event.wait(5)
                continue
            _, _, domain, work = min(choices, key=lambda item: (item[0], item[1]))
            self.domain = domain
            if domain == 'simulation':
                try:
                    self.simulation.execute(work,self)
                except Exception as exc:
                    logging.exception('Simulation attempt failed')
                    self.stop_child()
                    self.simulation.failure(work['id'],str(exc))
                finally:
                    self.child, self.domain = None, None
                continue
            work_id = work.run_id if domain == 'synthetic' else work.job_id
            service = self.live_services[work.app_id] if domain == 'live' else None
            if self.is_cancelled(work_id, domain):
                if domain == 'synthetic':
                    self.store.transition(work_id, 'cancelled', 'Cancelled before calculation.')
                else:
                    service.transition(work_id, 'cancelled', 'Cancelled before calculation.')
                with self.guard:
                    self.cancelled.discard((domain, work_id))
                continue
            try:
                if domain == 'synthetic':
                    self.execute(work)
                else:
                    self.execute_live(work)
            except Exception as exc:
                logging.exception('%s calculation job failed', domain)
                self.stop_child()
                if domain == 'synthetic':
                    self.store.transition(work_id, 'failed', str(exc)[:2000])
                else:
                    service.transition(work_id, 'failed', str(exc)[:2000])
            finally:
                if self.child and self.child.stdin:
                    self.child.stdin.close()
                self.child = None
                self.domain = None
                with self.guard:
                    self.cancelled.discard((domain, work_id))
                if domain == 'live':
                    for stream in ('stdout', 'stderr'):
                        service.diagnostic_path(work_id, stream).unlink(missing_ok=True)
                    finished = service.job(work_id)
                    if finished.snapshot_path is None:
                        service.staging_path(work_id).unlink(missing_ok=True)

    def execute(self, run):
        self.store.transition(run.run_id, 'running')
        output = self.store.artifact(run.run_id + '.json')
        env = dict(os.environ)
        env.update(OMP_NUM_THREADS='1', OPENBLAS_NUM_THREADS='1', MKL_NUM_THREADS='1', NUMEXPR_NUM_THREADS='1', PYTHONUTF8='1')
        env['PYTHONPATH'] = str(APP_ROOT)
        flags = subprocess.CREATE_NO_WINDOW if os.name == 'nt' else 0
        with output.open('wb') as out:
            self.child = subprocess.Popen(ADAPTERS[run.request.adapter], cwd=APP_ROOT, env=env, stdin=subprocess.PIPE,
                stdout=out, stderr=subprocess.DEVNULL, creationflags=flags)
            self.child.stdin.write(run.request.model_dump_json().encode() + b'\n')
            self.child.stdin.flush()  # Keep pipe open: EOF is the child's parent-death signal.
            started = time.monotonic()
            limit = min(3, self.timeout) if run.request.scenario == 'timeout' else self.timeout
            while self.child.poll() is None:
                reason = None
                if self.stop_event.is_set():
                    reason = ('interrupted', 'Application shutdown; explicit retry required.')
                elif self.is_cancelled(run.run_id, 'synthetic'):
                    reason = ('cancelled', 'Cancelled by the user.')
                elif time.monotonic() - started > limit:
                    reason = ('failed', f'Demo calculation timed out after {limit:g} seconds.')
                elif output.stat().st_size > 4_000_000:
                    reason = ('failed', 'Adapter output exceeded 4 MB limit.')
                if reason:
                    self.stop_child()
                    self.store.transition(run.run_id, *reason)
                    return
                self.stop_event.wait(.1)
        if self.stop_event.is_set() or self.is_cancelled(run.run_id, 'synthetic'):
            self.store.transition(run.run_id, 'interrupted' if self.stop_event.is_set() else 'cancelled', 'Result discarded before publication.')
            return
        if self.child.returncode != 0:
            raise ValueError(f'Demo adapter exited with code {self.child.returncode}.')
        if output.stat().st_size > 4_000_000:
            raise ValueError('Adapter output exceeded 4 MB limit.')
        result = AdapterResult.model_validate_json(output.read_bytes())
        self.store.publish(run.run_id, result)

    @staticmethod
    def _live_command(job, staging_path, manifest_path, data_dir):
        study = LIVE_STUDIES.get(job.app_id)
        if study is None:
            raise ValueError('unsupported live-indicator application')
        return [
            sys.executable, *study.live_argv(),
            'live',
            '--shortlist', str(manifest_path.resolve()),
            '--output', str(staging_path.resolve()),
            '--data-dir', str(Path(data_dir).resolve()),
            '--request-id', job.job_id,
        ]

    @staticmethod
    def _bounded_log(path, limit=2000):
        if not path.is_file():
            return ''
        with path.open('rb') as source:
            source.seek(0, os.SEEK_END)
            size = source.tell()
            source.seek(max(0, size - limit), os.SEEK_SET)
            data = source.read(limit)
        return data[-limit:].decode('utf-8', errors='replace').strip()

    def execute_live(self, job):
        service = self.live_services.get(job.app_id)
        if service is None:
            raise ValueError('live-indicator jobs are not configured')
        job = service.job(job.job_id)
        staging = service.staging_path(job.job_id)
        stdout_path = service.diagnostic_path(job.job_id, 'stdout')
        stderr_path = service.diagnostic_path(job.job_id, 'stderr')
        for path in (staging, stdout_path, stderr_path):
            path.unlink(missing_ok=True)
        manifest_path = service.shortlists.version_path(job.shortlist_version)
        builder = self.live_command_builders[job.app_id]
        argv = list(builder(
            job, staging, manifest_path, service.candle_data_dir
        ))
        if not argv or not all(isinstance(value, str) and value for value in argv):
            raise ValueError('live evaluator command is invalid')
        env = dict(os.environ)
        env.update(OMP_NUM_THREADS='1', OPENBLAS_NUM_THREADS='1', MKL_NUM_THREADS='1', NUMEXPR_NUM_THREADS='1', PYTHONUTF8='1')
        env['PYTHONPATH'] = str(APP_ROOT)
        flags = subprocess.CREATE_NO_WINDOW if os.name == 'nt' else 0
        with stdout_path.open('wb') as stdout, stderr_path.open('wb') as stderr:
            self.child = subprocess.Popen(
                argv,
                cwd=APP_ROOT,
                env=env,
                stdin=subprocess.DEVNULL,
                stdout=stdout,
                stderr=stderr,
                creationflags=flags,
                shell=False,
            )
            service.transition(job.job_id, 'running')
            started = time.monotonic()
            while self.child.poll() is None:
                reason = None
                if self.stop_event.is_set():
                    reason = ('interrupted', 'Application shutdown; explicit retry required.')
                elif self.is_cancelled(job.job_id, 'live'):
                    reason = ('cancelled', 'Cancelled by the user.')
                elif time.monotonic() - started > self.live_timeout:
                    reason = ('failed', f'Live evaluation timed out after {self.live_timeout:g} seconds.')
                elif staging.is_file() and staging.stat().st_size > self.live_output_limit:
                    reason = ('failed', 'Live snapshot exceeded the output-size limit.')
                elif ((stdout_path.stat().st_size if stdout_path.exists() else 0)
                      + (stderr_path.stat().st_size if stderr_path.exists() else 0)
                      > self.live_log_limit):
                    reason = ('failed', 'Live evaluator diagnostics exceeded the output limit.')
                if reason:
                    self.stop_child()
                    service.transition(job.job_id, *reason)
                    return
                self.stop_event.wait(.1)

        if self.stop_event.is_set() or self.is_cancelled(job.job_id, 'live'):
            status = 'interrupted' if self.stop_event.is_set() else 'cancelled'
            service.transition(job.job_id, status, 'Result discarded before publication.')
            return
        if self.child.returncode != 0:
            detail = self._bounded_log(stderr_path)
            suffix = f': {detail}' if detail else ''
            raise ValueError(f'Live evaluator exited with code {self.child.returncode}{suffix}')
        if stdout_path.stat().st_size + stderr_path.stat().st_size > self.live_log_limit:
            raise ValueError('Live evaluator diagnostics exceeded the output limit.')
        if not staging.is_file():
            raise ValueError('Live evaluator did not produce a snapshot.')
        if staging.stat().st_size > self.live_output_limit:
            raise ValueError('Live snapshot exceeded the output-size limit.')
        snapshot = service.parse_snapshot(staging.read_bytes())
        with self.guard:
            if ('live', job.job_id) in self.cancelled:
                service.transition(job.job_id, 'cancelled', 'Result discarded before publication.')
                return
            service.publish(job.job_id, snapshot, staging)

    def stop(self):
        self.stop_event.set()
        if self.simulation:
            self.simulation.quiesce()
            self.simulation.wake.set()
        if self.thread:
            self.thread.join(timeout=6)
            if self.thread.is_alive():
                self.stop_child()
                self.thread.join(timeout=3)
            if self.thread.is_alive():
                if self.simulation:
                    self.simulation.phase = 'cleanup_unconfirmed'
                raise RuntimeError('Owned calculation cleanup is unconfirmed; runtime ownership is retained.')
        if self.child and self.child.poll() is None:
            self.stop_child()
        self.store.interrupt_abandoned()
        for service in self.live_services.values():
            service.interrupt_abandoned()
