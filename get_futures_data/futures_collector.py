"""Python collector: discovery, native candle jobs, hot-store archive and maintenance.

Run only against the new data root. Production migration and VM acceptance
are not yet enabled; legacy jobs remain available.
"""

import argparse
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict
import importlib
import json
import logging
from pathlib import Path
import signal
import threading
from typing import Callable

from collector_config import load_config
from collector_state import Registry
from futures_common import interprocess_file_lock, pooled_http_session, utc_now_ms


LOG = logging.getLogger("futures-collector")
DEFAULT_CONFIG = Path(__file__).with_name("collector.toml")


def discover(exchange):
    module = importlib.import_module(f"01_futures_{exchange}")
    with pooled_http_session():
        return module.discover_markets()


class DiscoveryScheduler:
    """One inflight refresh per enabled exchange; durable retry and schedule state."""

    def __init__(self, config, registry, *, discover_fn=discover, clock=utc_now_ms):
        self.config = config
        self.registry = registry
        self.discover_fn: Callable = discover_fn
        self.clock = clock
        self.pending = {}

    def submit_due(self, executor):
        for exchange in self.config.exchanges:
            self.submit_exchange(exchange, executor.submit)

    def submit_exchange(self, exchange, submit):
        if exchange not in self.pending and self.registry.is_refresh_due(
            exchange, self.clock(), self.config
        ):
            self.pending[exchange] = submit(self.discover_fn, exchange)
            return True
        return False

    def harvest(self, *, stopping=False):
        results = {}
        for exchange, future in list(self.pending.items()):
            if not future.done():
                continue
            del self.pending[exchange]
            now_ms = self.clock()
            retry_ms = self.config.retry_seconds * 1000
            try:
                markets = future.result()
                result = self.registry.apply_snapshot(
                    exchange, markets, now_ms, retry_ms=retry_ms,
                    change_percent=self.config.max_universe_change_percent,
                )
            except Exception as exc:
                if stopping:
                    from futures_rate_limit import RequestCancelled
                    if isinstance(exc, RequestCancelled) or future.cancelled():
                        continue
                # API/validation failures must not modify the current market
                # snapshot; SQLite failures propagate if even recording fails.
                self.registry.record_failure(exchange, now_ms, retry_ms, str(exc))
                LOG.warning("market_refresh_failed exchange=%s error=%s", exchange, exc)
                results[exchange] = False
                continue
            if result.accepted:
                LOG.info("market_refresh_committed exchange=%s version=%s markets=%s",
                         exchange, result.version, len(markets))
            else:
                LOG.warning("market_refresh_deferred exchange=%s reason=%s", exchange, result.message)
            results[exchange] = result.accepted
        return results

    def run(self, *, once=False, stop=None, archive=None):
        stop = stop or threading.Event()
        results = {}
        if archive is not None:
            archive.publisher.recover(verify_all=True)
            archive.prune_due = True
        with ThreadPoolExecutor(max_workers=self.config.max_discovery_workers,
                                thread_name_prefix="discovery") as executor, \
                ThreadPoolExecutor(max_workers=1, thread_name_prefix="archive") as archive_executor:
            self.submit_due(executor)
            while self.pending or (archive is not None and archive.busy) or (not once and not stop.is_set()):
                results.update(self.harvest())
                if not once and not stop.is_set():
                    self.submit_due(executor)
                if archive is not None:
                    archive.tick(archive_executor, stopping=stop.is_set())
                if self.pending or (archive is not None and archive.busy) or (not once and not stop.is_set()):
                    # During shutdown drain existing tasks instead of spinning.
                    if stop.is_set():
                        threading.Event().wait(0.2)
                    else:
                        stop.wait(0.2 if once else 1.0)
        return results


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, default=DEFAULT_CONFIG)
    parser.add_argument("--data-directory", type=Path, help="override the new collector's data root")
    parser.add_argument("--request-timeout", type=int, default=120,
                        help="seconds to wait for a service-owned snapshot request")
    parser.add_argument("command", choices=(
        "check-config", "status", "refresh-once", "run-registry",
        "archive-status", "verify-snapshot", "publish-once", "compact-once",
        "prune-hot", "run-archive", "run-maintenance", "request-snapshot",
        "run-collector", "collector-status", "retirement-plan",
    ))
    args = parser.parse_args(argv)
    if not 1 <= args.request_timeout <= 3600:
        parser.error("--request-timeout must be between 1 and 3600 seconds")
    config = load_config(args.config, data_directory=args.data_directory)
    if args.command == "check-config":
        print(json.dumps(asdict(config), default=str, indent=2))
        return 0
    if args.command in {"status", "archive-status", "verify-snapshot", "collector-status", "retirement-plan"}:
        if not config.state_path.exists():
            print(json.dumps({"state": "not_initialized", "path": str(config.state_path)}))
            return 0
        with Registry(config.state_path, read_only=True) as registry:
            if args.command == "status":
                print(json.dumps(registry.status(config.exchanges), indent=2))
            elif args.command == "collector-status":
                from collector_health import collector_status
                registry.db.execute("BEGIN")
                try:
                    print(json.dumps(collector_status(config, registry), indent=2))
                finally:
                    registry.db.rollback()
            elif args.command == "retirement-plan":
                from collector_retirement import retirement_plan
                print(json.dumps(retirement_plan(config,registry,
                    min_age_days=config.retirement_min_age_days,
                    retain_recent=config.retirement_retain_recent),indent=2))
            else:
                from collector_archive import ArchivePublisher
                publisher = ArchivePublisher(config, registry)
                # A consistent SQLite read transaction avoids mixing catalog
                # generations if the service is publishing concurrently.
                registry.db.execute("BEGIN")
                try:
                    if args.command == "archive-status":
                        print(json.dumps(publisher.status(), indent=2))
                    elif registry.db.execute("PRAGMA user_version").fetchone()[0] < 2:
                        print(json.dumps({"state": "not_initialized"}))
                    else:
                        manifest = publisher.verify_current()
                        print(json.dumps({"state": "verified" if manifest else "not_initialized",
                                          "snapshot_id": manifest["snapshot_id"] if manifest else None}))
                finally:
                    registry.db.rollback()
        return 0
    if args.command == "request-snapshot":
        from collector_maintenance import request_snapshot
        response = request_snapshot(config, timeout_seconds=args.request_timeout)
        print(json.dumps(response, indent=2))
        return 0 if response["status"] == "published" else 1

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    stop = threading.Event()
    if threading.current_thread() is threading.main_thread():
        for sig in (signal.SIGINT, signal.SIGTERM):
            signal.signal(sig, lambda *_: stop.set())
    # The lock is OS-backed; a process crash releases it automatically.
    with interprocess_file_lock(config.state_path.with_suffix(".writer.lock"), timeout_seconds=0):
        with Registry(config.state_path) as registry:
            migration = registry.db.execute("SELECT status FROM migration_state WHERE singleton=1").fetchone()
            if migration is not None and migration["status"] != "activated":
                raise RuntimeError("This is an unactivated historical migration stage; verify/activate it first")
            if args.command in {"publish-once", "compact-once", "prune-hot"}:
                from collector_archive import ArchivePublisher
                publisher = ArchivePublisher(config, registry)
                now = utc_now_ms()
                if args.command != "prune-hot":
                    publisher.publish(now, force=args.command == "publish-once",
                                      consolidate=args.command == "compact-once")
                else:
                    publisher.recover()
                pruned = publisher.prune_retained(now)
                print(json.dumps({**publisher.status(), "evicted_hot_rows": pruned}, indent=2))
                return 0
            archive = None
            if args.command in {"run-archive", "run-maintenance"}:
                from collector_maintenance import ArchiveMaintenance
                archive = ArchiveMaintenance(config, registry)
                if args.command == "run-archive":
                    archive.run(stop)
                    return 0
            scheduler = DiscoveryScheduler(config, registry)
            if args.command == "run-collector":
                from collector_service import ContinuousCollector
                ContinuousCollector(config, registry, scheduler).run(stop)
                return 0
            from futures_rate_limit import configure_exchange_rate_limits
            configure_exchange_rate_limits(config.scheduling.rate_budgets)
            results = scheduler.run(once=args.command == "refresh-once", stop=stop, archive=archive)
            if args.command == "refresh-once":
                status = registry.status(config.exchanges)
                print(json.dumps(status, indent=2))
                return 0 if all(state["last_success_ms"] is not None and not state["last_error"]
                                for state in status.values()) else 1
            return 0 if all(results.values()) else 1


if __name__ == "__main__":
    raise SystemExit(main())
