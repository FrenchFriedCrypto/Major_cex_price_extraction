"""Service-owned startup and daily Binance data maintenance (not a financial operation)."""

from datetime import datetime, time, timedelta, timezone
import json
import logging
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time as monotonic_time
from zoneinfo import ZoneInfo

from .registry import REPO_ROOT
import lib_candle


LOCAL_ZONE = ZoneInfo("Asia/Kuala_Lumpur")
SCHEDULE = time(8, 10)
STATUS_KEY = "market_updater_v1"
SCRIPTS = {"perpetual": "00_futures_get_klines.py", "spot": "00_spot_get_klines.py"}
MAX_RUN_SECONDS = 23 * 3600
RESULT_PREFIX = "KLINE_UPDATE_RESULT "


def schedule_today(now):
    local = now.astimezone(LOCAL_ZONE)
    return datetime.combine(local.date(), SCHEDULE, LOCAL_ZONE).astimezone(timezone.utc)


def update_targets(sources, physical_roots):
    """Group the actual strategy bindings, including legacy physical aliases."""
    groups = {}
    markets_by_root = {}
    for app, source in sources.items():
        market = source["market_type"]
        root = Path(physical_roots[app]).resolve()
        if source["venue"] != "Binance" or market not in SCRIPTS:
            raise ValueError(f"Unsupported market source for {app}")
        if markets_by_root.setdefault(root, market) != market:
            raise ValueError(f"Spot and Futures cannot share a candle root: {root}")
        groups.setdefault((market, root), set()).add(source["source_timeframe"])
    return [
        {"market": "futures" if market == "perpetual" else "spot", "market_type": market,
         "data_root": str(root), "intervals": sorted(intervals,
             key=lib_candle.INTERVAL_SECONDS.__getitem__, reverse=True)}
        for (market, root), intervals in sorted(groups.items())
    ]


def legacy_low_volatility_sources(store):
    """Keep the original Spot source current for outstanding legacy positions."""
    with store.connection() as c:
        aliases = {json.loads(row["logical_source_json"])["declared_root"]: row["physical_root"]
                   for row in c.execute("SELECT logical_source_json,physical_root FROM sim_restore_alias WHERE app_id='low-volatility'")}
        bodies = c.execute("""SELECT DISTINCT s.body FROM sim_source_binding s
            JOIN sim_lot l ON l.source_binding_id=s.id JOIN sim_basket b ON b.id=l.basket_id
            JOIN sim_projection p ON p.lot_id=l.id
            WHERE b.app_id='low-volatility' AND p.position_state IN ('pending_entry','open')
              AND json_extract(s.body,'$.market_type')='spot'""").fetchall()
    sources, roots = {}, {}
    for index, row in enumerate(bodies):
        source = json.loads(row[0])
        key = f"legacy-low-volatility-{index}"
        sources[key] = source
        roots[key] = aliases.get(source["declared_root"], source["declared_root"])
    return sources, roots


class MarketUpdater:
    """Update once per service startup and claim the latest due daily slot durably.

    The coordinator is the sole execution owner. The existing Store lease
    excludes another coordinator for this runtime; the downloaders themselves
    own the shared physical dataset locks. No request handler runs a download.
    """

    def __init__(self, simulation, enabled):
        self.simulation = simulation
        self.store = simulation.store
        self.enabled = bool(enabled and self.store.mode == "real")
        self._startup_pending = self.enabled
        self.completed_at = None
        self.targets = []
        self.configuration_error = None
        try:
            legacy_sources, legacy_roots = legacy_low_volatility_sources(self.store)
            self.targets = update_targets({**simulation.sources, **legacy_sources},
                                          {**simulation.source_roots, **legacy_roots})
        except ValueError as exc:
            self.configuration_error = str(exc)

    @staticmethod
    def _read(connection):
        row = connection.execute("SELECT value FROM meta WHERE key=?", (STATUS_KEY,)).fetchone()
        return json.loads(row[0]) if row else {}

    @staticmethod
    def _save(connection, status):
        connection.execute(
            "INSERT INTO meta(key,value) VALUES(?,?) "
            "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            (STATUS_KEY, json.dumps(status, sort_keys=True)),
        )

    def recover(self):
        with self.store.connection(True) as connection:
            saved = self._read(connection)
            if saved.get("state") == "running":
                partial = any(item["state"] in ("successful", "partial") for item in saved.get("results", []))
                saved.update(state="partial" if partial else "failed",
                             last_error="Previous updater was interrupted; some candle writes may have committed.",
                             finished_at=self.simulation.now(), current_target=None)
            if self.enabled:
                saved.setdefault("eligible_from", schedule_today(self.store.clock()).isoformat())
            if saved:
                self._save(connection, saved)

    def _due(self, saved, now):
        today = schedule_today(now)
        latest = today if now >= today else today - timedelta(days=1)
        eligible = datetime.fromisoformat(saved.get("eligible_from", today.isoformat()))
        attempted = saved.get("scheduled_for")
        if latest >= eligible and (attempted is None or latest > datetime.fromisoformat(attempted)):
            return latest
        return None

    def status(self, connection):
        saved = self._read(connection)
        now = self.store.clock()
        today = schedule_today(now)
        due = self._due(saved, now)
        next_update = due or (today if now < today else today + timedelta(days=1))
        if saved.get("scheduled_for"):
            next_update = max(next_update, datetime.fromisoformat(saved["scheduled_for"]) + timedelta(days=1))
        return {
            "enabled": self.enabled,
            "state": saved.get("state", "idle") if self.enabled else "disabled",
            "last_state": saved.get("state"),
            "timezone": LOCAL_ZONE.key,
            "next_scheduled_update": next_update.isoformat() if self.enabled else None,
            "last_attempted_update": saved.get("last_attempted_update"),
            "last_successful_update": saved.get("last_successful_update"),
            "scheduled_for": saved.get("scheduled_for"),
            "finished_at": saved.get("finished_at"),
            "targets": self.targets,
            "current_target": saved.get("current_target") if self.enabled else None,
            "attempt_targets": saved.get("attempt_targets", []),
            "last_results": saved.get("results", []),
            "last_error": self.configuration_error or saved.get("last_error"),
        }

    def run_due(self, coordinator):
        if not self.enabled or coordinator.stop_event.is_set():
            return False
        with self.store.connection() as connection:
            saved = self._read(connection)
            if (saved.get("state") == "running" or
                    (not self._startup_pending and self._due(saved, self.store.clock()) is None)):
                return False
        with self.store.connection(True) as connection:
            saved = self._read(connection)
            now = self.store.clock()
            saved.setdefault("eligible_from", schedule_today(now).isoformat())
            slot = self._due(saved, now)
            if saved.get("state") == "running" or (slot is None and not self._startup_pending):
                return False
            # A startup update also satisfies an outstanding daily slot. Before
            # the daily time (or after today's claim), preserve the slot history.
            if slot is not None:
                saved["scheduled_for"] = slot.isoformat()
            saved.update(state="running",
                         last_attempted_update=now.isoformat(), finished_at=None,
                         last_error=None, results=[], current_target=None, attempt_targets=self.targets)
            self._save(connection, saved)
        self._startup_pending = False  # Consume only after the durable claim commits.
        try:
            if self.configuration_error or not self.targets:
                raise ValueError(self.configuration_error or "No market source targets configured")
            for target in self.targets:
                if coordinator.stop_event.is_set():
                    raise InterruptedError("Application shutdown interrupted the update.")
                saved["current_target"] = target
                with self.store.connection(True) as connection:
                    self._save(connection, saved)
                try:
                    result = self.download(target, coordinator)
                except Exception as exc:
                    logging.exception("Market updater failed for %s", target)
                    result = {"state": "failed", "error": str(exc)[:2000]}
                    if coordinator.child is not None:
                        self.simulation.phase = "cleanup_unconfirmed"
                        coordinator.stop_event.set()
                saved["results"].append({**target, **result})
                if result.get("error"):
                    saved["last_error"] = result["error"]
                saved["current_target"] = None
                with self.store.connection(True) as connection:
                    self._save(connection, saved)
                if coordinator.stop_event.is_set():
                    raise InterruptedError("Application shutdown interrupted the update.")
            states = [item["state"] for item in saved["results"]]
            saved["state"] = ("successful" if all(s == "successful" for s in states)
                              else "failed" if all(s == "failed" for s in states) else "partial")
            errors = [item["error"] for item in saved["results"] if item.get("error")]
            saved["last_error"] = errors[-1] if errors else None
        except Exception as exc:
            saved["state"] = ("partial" if any(item["state"] in ("successful", "partial")
                                               for item in saved["results"]) else "failed")
            saved["last_error"] = str(exc)[:2000]
        saved["finished_at"] = self.simulation.now()
        saved["current_target"] = None
        if saved["state"] == "successful":
            saved["last_successful_update"] = saved["finished_at"]
        with self.store.connection(True) as connection:
            self._save(connection, saved)
            # Only source waits are released by a new acquisition. Failed
            # calculations keep their independent retry/backoff schedules.
            released = connection.execute(
                "UPDATE sim_work SET next_due_at=NULL WHERE state='waiting_source' AND next_due_at IS NOT NULL"
            )
            if released.rowcount:
                self.store.simulation_changed(connection)
        # Partial and failed downloads can still have committed valid candles.
        # Workers validate every source and all financial permits.
        self.completed_at = datetime.fromisoformat(saved["finished_at"])
        self.simulation.request_discovery()
        return True

    @staticmethod
    def command(target):
        python = Path(sys.executable).resolve()
        script = REPO_ROOT / "data_extract" / SCRIPTS[target["market_type"]]
        if not python.is_file() or not script.is_file():
            raise RuntimeError("Updater interpreter or downloader is unavailable.")
        return [str(python), "-B", "-u", str(script), "--intervals", *target["intervals"],
                "--data-root", target["data_root"], "--all-symbols", "--owned"]

    def download(self, target, coordinator):
        with tempfile.TemporaryFile(mode="w+b") as diagnostics:
            child = subprocess.Popen(
                self.command(target), cwd=REPO_ROOT, shell=False,
                stdin=subprocess.PIPE, stdout=diagnostics, stderr=subprocess.STDOUT,
                env={**os.environ, "PYTHONUTF8": "1"},
                creationflags=subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0,
            )
            coordinator.child = child
            try:
                started = monotonic_time.monotonic()
                while child.poll() is None:
                    if coordinator.stop_event.wait(.1):
                        raise InterruptedError("Application shutdown interrupted the downloader.")
                    if self.simulation.wake.is_set():
                        # Stop only concerns financial work. Confirm its
                        # quiescence while this unrelated child owns the slot.
                        # Source discovery still waits for writer release.
                        self.simulation.wake.clear()
                        self.simulation.finish_stop()
                    if monotonic_time.monotonic() - started > MAX_RUN_SECONDS:
                        raise TimeoutError("Downloader exceeded the 23-hour runtime limit.")
                    if os.fstat(diagnostics.fileno()).st_size > 32_000_000:
                        raise ValueError("Downloader diagnostics exceeded 32 MB.")
                diagnostics.seek(max(0, diagnostics.seek(0, os.SEEK_END) - 16_384))
                tail = diagnostics.read().decode("utf-8", errors="replace")
                return self.result(child.returncode, tail)
            finally:
                # Closing the owner pipe interrupts the actual Python process,
                # including when Windows' venv launcher is its parent.
                child.stdin.close()
                try:
                    child.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    coordinator.stop_child()
                finally:
                    if child.poll() is not None:
                        coordinator.child = None

    @staticmethod
    def result(code, tail):
        """Require a final per-symbol completion report as well as exit status."""
        try:
            line = next(line for line in reversed(tail.splitlines()) if line.startswith(RESULT_PREFIX))
            report = json.loads(line[len(RESULT_PREFIX):])
            succeeded, failed, partial = report["succeeded"], report["failed"], report["partial"]
            if (type(succeeded) is not int or type(failed) is not int
                    or type(partial) is not int or not 0 <= partial <= failed
                    or succeeded < 0 or failed < 0 or succeeded + failed == 0):
                raise ValueError("Invalid symbol counts")
            if code == 0 and succeeded and not failed:
                return {"state": "successful", "succeeded": succeeded, "failed": failed, "error": None}
            if (code == 2 and (succeeded or partial) and failed) or (code == 1 and not (succeeded or partial) and failed):
                return {"state": "partial" if succeeded or partial else "failed", "succeeded": succeeded,
                        "failed": failed, "partial_symbols": partial, "error": str(report["last_error"])[:2000]}
        except (StopIteration, ValueError, TypeError, KeyError):
            pass
        return {"state": "failed", "error":
                f"Downloader exit {code}; complete update not confirmed. {tail[-1500:]}"}
