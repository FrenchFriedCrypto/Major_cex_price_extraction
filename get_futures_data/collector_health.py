"""Read-only health report for the continuous collector and durable gap queue."""

import json
import math
import shutil

from collector_archive import ArchivePublisher
from collector_schedule import count_candles
from collector_state import history_availability
from futures_common import settled_candle_end_ms, utc_now_ms
from futures_rate_limit import RATE_LIMIT_STATE_DIR


def _rate_status(config, exchange, now):
    cap = config.scheduling.rate_budgets[exchange]
    window = 60 if exchange == "hyperliquid" else 1
    result = {"capacity": cap, "window_seconds": window, "used_weight": 0,
              "utilization": 0.0, "cooldown_seconds": 0.0}
    try:
        value = json.loads((RATE_LIMIT_STATE_DIR / f"{exchange}.json").read_text(encoding="utf-8"))
        seconds = now / 1000
        used = sum(int(event["weight"]) for event in value.get("events", ())
                   if 0 <= seconds - float(event["time"]) < window)
        blocked = max(0.0, float(value.get("blocked_until", 0)) - seconds)
        if not math.isfinite(blocked):
            raise ValueError("bad cooldown")
        result.update(used_weight=used, utilization=round(used / cap, 4), cooldown_seconds=blocked)
        if exchange == "bybit":
            last = float(value.get("last_throttle", -1))
            streak = int(value.get("throttle_streak", 0))
            result["throttle_streak"] = max(0, min(7, streak)) if 0 <= seconds - last < 120 else 0
    except FileNotFoundError:
        result["state"] = "not_observed"
    except (OSError, ValueError, TypeError, KeyError, OverflowError):
        result["state"] = "unreadable"
    return result


def _boundary_status(db, config, exchange, interval, now):
    """Older v4 databases may still lack the additive evidence table."""
    options = config.historical_boundary
    rows = []
    if options.applies(exchange, interval) and db.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='historical_boundaries'"
    ).fetchone():
        rows = db.execute(
            """SELECT h.* FROM historical_boundaries h JOIN markets m ON m.id=h.market_id
               WHERE m.exchange=? AND h.interval=? AND m.ended_ms IS NULL
               AND m.listing_ms IS NULL AND m.status='active'""", (exchange, interval)).fetchall()
    suspended = {r["market_id"]: r["boundary_ms"] for r in rows if r["suspended_ms"] is not None}
    observing = sum(r["next_probe_ms"] is None for r in rows)
    due = [r["next_probe_ms"] for r in rows if r["next_probe_ms"] is not None]
    return suspended, {
        "enabled": options.applies(exchange, interval),
        "observing_markets": observing, "probing_markets": len(rows) - observing - len(suspended),
        "suspended_markets": len(suspended), "suspended_ranges": 0, "suspended_candles": 0,
        "probes_due": sum(t <= now for t in due), "next_probe_ms": min(due, default=None),
        "probe_errors": sum(r["last_error"] is not None for r in rows),
    }


def collector_status(config, registry, *, now=None):
    now = utc_now_ms() if now is None else now
    db = registry.db
    version = db.execute("PRAGMA user_version").fetchone()[0]
    exchanges = registry.status(config.exchanges)
    base = {"schema_version": version, "now_ms": now, "exchanges": exchanges,
            "free_disk_mib": shutil.disk_usage(config.data_directory).free // (1024 ** 2),
            "archive": ArchivePublisher(config, registry).status()}
    if version < 3:
        base["collector"] = {"state": "not_initialized"}
        return base
    runtime = dict(db.execute("SELECT * FROM collector_runtime WHERE singleton=1").fetchone())
    runtime["inflight"] = json.loads(runtime.pop("inflight_json"))
    runtime["heartbeat_age_seconds"] = (max(0, (now - runtime["heartbeat_ms"]) / 1000)
                                        if runtime["heartbeat_ms"] is not None else None)
    runtime["state"] = ("not_started" if runtime["started_ms"] is None else
                        "stopped" if runtime["stopped_ms"] is not None else
                        "stale_heartbeat" if runtime["heartbeat_age_seconds"] is None
                        or runtime["heartbeat_age_seconds"] > 30 else "heartbeat_fresh")
    base["collector"] = runtime
    for exchange, report in exchanges.items():
        report["rate_budget"] = _rate_status(config, exchange, now)
        report["intervals"] = {}
        for interval in config.intervals:
            evidence = history_availability(db, exchange, interval, now)
            floor = evidence["floor_ms"] if evidence else None
            target = settled_candle_end_ms(interval, now,
                                           settlement_delay_ms=config.settlement_delay_seconds * 1000)
            active = db.execute(
                """SELECT s.* FROM candle_series s JOIN markets m ON m.id=s.market_id
                   WHERE m.exchange=? AND m.ended_ms IS NULL AND s.interval=?""",
                (exchange, interval)).fetchall()
            eligible = [s for s in active if s["planned_start_ms"] < target]
            lags = [max(0, (target - s["last_verified_end_ms"]) / 1000)
                    for s in eligible if s["last_verified_end_ms"] is not None]
            gaps = {
                status: {"ranges": 0, "candles": 0} for status in
                ("repair", "backfill", "unreachable", "inactive")
            }
            deferred = 0
            suspended, boundary = _boundary_status(db, config, exchange, interval, now)
            actionable = {kind: {"ranges": 0, "candles": 0} for kind in ("backfill", "repair")}
            retry_wait = {"ranges": 0, "candles": 0}
            pc_backed = {"ranges": 0, "candles": 0}
            availability_deferred = {"ranges": 0, "candles": 0}
            for gap in db.execute(
                """SELECT g.* FROM candle_gaps g JOIN markets m ON m.id=g.market_id
                   WHERE m.exchange=? AND g.interval=?""", (exchange, interval)):
                key = gap["kind"] if gap["status"] == "pending" else gap["status"]
                on_pc = "pc_backed" in gap.keys() and gap["pc_backed"]
                candles = count_candles(interval, gap["start_ms"], gap["end_ms"])
                if key == "backfill" and not on_pc and gap["end_ms"] <= suspended.get(gap["market_id"], -1):
                    boundary["suspended_ranges"] += 1
                    boundary["suspended_candles"] += candles
                    continue
                gaps[key]["ranges"] += 1
                gaps[key]["candles"] += candles
                if on_pc:
                    pc_backed["ranges"] += 1
                    pc_backed["candles"] += candles
                deferred += int(gap["status"] == "pending" and gap["next_attempt_ms"] > now)
                remaining = candles
                if floor is not None and gap["status"] == "pending" and gap["start_ms"] < floor:
                    excluded = count_candles(interval, gap["start_ms"], min(gap["end_ms"], floor))
                    availability_deferred["ranges"] += 1
                    availability_deferred["candles"] += excluded
                    remaining -= excluded
                if key in actionable and not on_pc and remaining > 0:
                    actionable[key]["ranges"] += 1
                    actionable[key]["candles"] += remaining
                    if gap["next_attempt_ms"] > now:
                        retry_wait["ranges"] += 1
                        retry_wait["candles"] += remaining
            report["intervals"][interval] = {
                "active_series": len(active), "eligible_series": len(eligible),
                "unscheduled_markets": max(0, report["markets"].get("active", 0)
                                           + report["markets"].get("suspect", 0) - len(active)),
                "settled_end_ms": target,
                "series_without_verified_candles": sum(s["last_verified_end_ms"] is None for s in eligible),
                "series_behind": sum((s["last_verified_end_ms"] or -1) < target for s in eligible),
                "max_candle_lag_seconds": max(lags, default=None),
                "mean_candle_lag_seconds": round(sum(lags) / len(lags), 1) if lags else None,
                "latest_verified_end_ms": max((s["last_verified_end_ms"] for s in eligible
                                                if s["last_verified_end_ms"] is not None), default=None),
                "earliest_verified_open_ms": min((s["first_verified_ms"] for s in eligible
                                                  if s["first_verified_ms"] is not None), default=None),
                "documented_reachable_start_ms": min((s["reachable_start_ms"] for s in eligible
                                                      if s["reachable_start_ms"] is not None), default=None),
                "last_success_ms": max((s["last_success_ms"] for s in active
                                        if s["last_success_ms"] is not None), default=None),
                "successful_jobs": sum(s["successful_jobs"] for s in active),
                "failed_jobs": sum(s["failed_jobs"] for s in active),
                "live_retries_deferred": sum(s["live_next_attempt_ms"] > now for s in active),
                "gap_ranges_deferred": deferred,
                "revision_checks_overdue": sum(s["revision_due_ms"] <= now and s["last_verified_end_ms"] is not None
                                               for s in eligible) if config.scheduling.revision_enabled else 0,
                "actionable_backfill": actionable["backfill"],
                "actionable_repair": actionable["repair"],
                "actionable_retry_wait": retry_wait,
                "history_availability": evidence,
                "availability_deferred": availability_deferred,
                "pc_archive_coverage_in_vm_gaps": pc_backed,
                "gaps": gaps,
            }
            if exchange == "bitget" and interval in ("5m", "4h"):
                report["intervals"][interval]["historical_boundary"] = boundary
    return base
