"""Validated configuration for the new Python collector (no import-time I/O)."""

from dataclasses import dataclass
from datetime import date, datetime, time, timezone
from pathlib import Path
import tomllib
from zoneinfo import ZoneInfo


# Only adapters in the first Python rollout are enabled here. Legacy launchers
# retain their original intervals until the separate collector passes acceptance.
NATIVE_INTERVALS = {
    "bybit": frozenset(("5m", "15m", "30m", "1h", "2h", "4h", "6h", "12h", "1d", "1w", "1M")),
    "mexc": frozenset(("5m", "15m", "30m", "1h", "4h", "8h", "1d", "1w", "1M")),
    "bitget": frozenset(("5m", "15m", "30m", "1h", "4h", "6h", "12h", "1d", "3d", "1w", "1M")),
    "hyperliquid": frozenset(("5m", "15m", "30m", "1h", "2h", "4h", "8h", "12h", "1d", "3d", "1w", "1M")),
}

DEFAULT_WORKERS = {"bybit": 4, "mexc": 3, "bitget": 3, "hyperliquid": 2}
MAX_RATE_BUDGETS = {"bybit": 8, "mexc": 8, "bitget": 8, "hyperliquid": 1020}
DEFAULT_RATE_BUDGETS = {**MAX_RATE_BUDGETS, "bybit": 4, "bitget": 4}
MAX_BATCH_CANDLES = {"bybit": 1000, "mexc": 2000, "bitget": 200, "hyperliquid": 5000}


def _integer(value, name, minimum, maximum):
    if type(value) is not int or not minimum <= value <= maximum:
        raise ValueError(f"{name} must be an integer in [{minimum}, {maximum}]")
    return value


def _strings(value, name):
    if not isinstance(value, list) or not value or any(
        not isinstance(item, str) or not item for item in value
    ) or len(set(value)) != len(value):
        raise ValueError(f"{name} must be a nonempty list of unique strings")
    return tuple(value)


def _clock(value, name):
    if not isinstance(value, str) or len(value) != 5 or value[2] != ":":
        raise ValueError(f"{name} must be HH:MM")
    return time.fromisoformat(value)


def _section(raw, key, allowed):
    section = raw.get(key, {})
    if not isinstance(section, dict) or set(section) - set(allowed):
        raise ValueError(f"unknown or invalid settings in [{key}]")
    return section


def _bool(value, name):
    if type(value) is not bool:
        raise ValueError(f"{name} must be true or false")
    return value


def _exchange_limits(value, name, defaults, maxima, minima=None):
    if not isinstance(value, dict) or set(value) - set(defaults):
        raise ValueError(f"{name} must contain only supported exchanges")
    return {
        exchange: _integer(value.get(exchange, default), f"{name}.{exchange}",
                           (minima or {}).get(exchange, 1), maxima[exchange])
        for exchange, default in defaults.items()
    }


@dataclass(frozen=True)
class SchedulingConfig:
    history_start_ms: int
    workers: dict[str, int]
    rate_budgets: dict[str, int]
    batch_candles: dict[str, int]
    poll_milliseconds: int
    live_window_candles: int
    four_hour_stagger_seconds: int
    four_hour_overdue_seconds: int
    five_minute_priority_burst: int
    background_worker_limit: int
    retry_base_seconds: int
    retry_max_seconds: int
    empty_retry_seconds: int
    historical_empty_retry_max_seconds: int
    terminal_retry_seconds: int
    revision_candles: int
    revision_cadence_seconds: int
    repair_enabled: bool
    backfill_enabled: bool
    revision_enabled: bool
    month_end_grace_seconds: int
    audit_enabled: bool
    audit_cadence_seconds: int
    audit_partitions_per_job: int
    audit_series_per_job: int
    stale_backfill_retry_seconds: int = 0


@dataclass(frozen=True)
class HistoricalBoundaryConfig:
    enabled: bool = False
    exchanges: tuple[str, ...] = ("bitget",)
    intervals: tuple[str, ...] = ("5m",)
    minimum_empty_attempts: int = 3
    minimum_observation_hours: int = 24
    probe_lookback_days: tuple[int, ...] = (1, 7, 30)
    probe_candles: int = 200
    revalidation_days: int = 30

    def applies(self, exchange, interval):
        return self.enabled and exchange in self.exchanges and interval in self.intervals


def _historical_boundary(raw):
    defaults = HistoricalBoundaryConfig()
    values = _section(raw, "historical_boundary", vars(defaults))
    exchanges = _strings(values.get("exchanges", ["bitget"]), "exchanges")
    intervals = _strings(values.get("intervals", ["5m"]), "intervals")
    if exchanges != ("bitget",) or not set(intervals) <= {"5m", "4h"}:
        raise ValueError("historical_boundary supports only Bitget 5m and 4h")
    days = values.get("probe_lookback_days", list(defaults.probe_lookback_days))
    if (not isinstance(days, list) or len(days) < 2
            or any(type(d) is not int or not 1 <= d <= 3650 for d in days)
            or days != sorted(set(days))):
        raise ValueError("probe_lookback_days must contain increasing positive day offsets")

    def number(name, maximum, minimum=1):
        return _integer(values.get(name, getattr(defaults, name)), name, minimum, maximum)

    return HistoricalBoundaryConfig(
        enabled=_bool(values.get("enabled", False), "historical_boundary.enabled"),
        exchanges=exchanges, intervals=intervals,
        minimum_empty_attempts=number("minimum_empty_attempts", 100, 2),
        minimum_observation_hours=number("minimum_observation_hours", 8760),
        probe_lookback_days=tuple(days),
        probe_candles=number("probe_candles", MAX_BATCH_CANDLES["bitget"]),
        revalidation_days=number("revalidation_days", 365),
    )


@dataclass(frozen=True)
class CollectorConfig:
    exchanges: tuple[str, ...]
    intervals: tuple[str, ...]
    data_directory: Path
    timezone: ZoneInfo
    refresh_time: time
    retry_seconds: int
    max_universe_change_percent: int
    max_discovery_workers: int
    settlement_delay_seconds: int
    daily_publication_time: time
    monthly_consolidation_time: time
    compression_level: int
    row_group_rows: int
    hot_5m_hours: int
    hot_4h_hours: int
    hot_other_hours: int
    max_file_rows: int
    archive_memory_mib: int
    archive_threads: int
    min_free_mib: int
    maintenance_poll_seconds: int
    retirement_min_age_days: int
    retirement_retain_recent: int
    scheduling: SchedulingConfig
    historical_boundary: HistoricalBoundaryConfig = HistoricalBoundaryConfig()

    @property
    def state_path(self) -> Path:
        return self.data_directory / "metadata" / "state.sqlite"


def load_config(path: Path, *, data_directory: Path | None = None) -> CollectorConfig:
    path = Path(path)
    with path.open("rb") as source:
        raw = tomllib.load(source)
    if set(raw) - {"collector", "market_discovery", "storage", "scheduling", "historical_boundary"}:
        raise ValueError("unknown configuration section")
    collector = _section(raw, "collector", (
        "exchanges", "intervals", "settlement_delay_seconds",
    ))
    discovery = _section(raw, "market_discovery", (
        "timezone", "refresh_time", "retry_seconds", "max_universe_change_percent",
        "max_workers",
    ))
    storage = _section(raw, "storage", (
        "data_directory", "daily_publication_time", "monthly_consolidation_time",
        "compression_level", "row_group_rows", "hot_5m_hours", "hot_4h_hours",
        "hot_other_hours", "max_file_rows", "archive_memory_mib", "archive_threads",
        "min_free_mib", "maintenance_poll_seconds", "retirement_min_age_days", "retirement_retain_recent",
    ))
    schedule = _section(raw, "scheduling", (
        "history_start_date", "workers", "rate_budgets", "batch_candles",
        "poll_milliseconds", "live_window_candles", "four_hour_stagger_seconds",
        "four_hour_overdue_seconds", "five_minute_priority_burst",
        "background_worker_limit", "retry_base_seconds", "retry_max_seconds",
        "empty_retry_seconds", "historical_empty_retry_max_seconds", "stale_backfill_retry_seconds",
        "terminal_retry_seconds", "revision_candles",
        "revision_cadence_seconds", "repair_enabled", "backfill_enabled",
        "revision_enabled", "month_end_grace_seconds", "audit_enabled",
        "audit_cadence_seconds", "audit_partitions_per_job", "audit_series_per_job",
    ))
    exchanges = _strings(collector.get("exchanges", ["bybit", "mexc", "bitget", "hyperliquid"]), "exchanges")
    intervals = _strings(collector.get("intervals", ["5m", "4h"]), "intervals")
    for exchange in exchanges:
        if exchange not in NATIVE_INTERVALS:
            raise ValueError(f"adapter not enabled in this Python rollout: {exchange}")
        unsupported = set(intervals) - NATIVE_INTERVALS[exchange]
        if unsupported:
            raise ValueError(f"{exchange} does not support {sorted(unsupported)}")
    root = data_directory if data_directory is not None else storage.get("data_directory")
    if not isinstance(root, (str, Path)) or not str(root).strip():
        raise ValueError("storage.data_directory is required")
    root = Path(root).expanduser()
    if not root.is_absolute():
        root = (Path.cwd() if data_directory is not None else path.resolve().parent) / root
    row_group_rows = _integer(storage.get("row_group_rows", 122880), "row_group_rows", 1, 1000000)
    max_file_rows = _integer(storage.get("max_file_rows", 4915200), "max_file_rows",
                             row_group_rows, 50000000)
    history_date = date.fromisoformat(schedule.get("history_start_date", "2023-01-01"))
    if history_date < date(1970, 1, 1):
        raise ValueError("history_start_date cannot precede the Unix epoch")
    history_start_ms = int(datetime.combine(history_date, time.min, timezone.utc).timestamp() * 1000)
    retry_base = _integer(schedule.get("retry_base_seconds", 5), "retry_base_seconds", 1, 3600)
    retry_max = _integer(schedule.get("retry_max_seconds", 3600), "retry_max_seconds", retry_base, 86400)
    scheduling = SchedulingConfig(
        history_start_ms,
        _exchange_limits(schedule.get("workers", {}), "workers", DEFAULT_WORKERS,
                         dict.fromkeys(DEFAULT_WORKERS, 16)),
        _exchange_limits(schedule.get("rate_budgets", {}), "rate_budgets",
                         DEFAULT_RATE_BUDGETS, MAX_RATE_BUDGETS, {"hyperliquid": 104}),
        _exchange_limits(schedule.get("batch_candles", {}), "batch_candles",
                         MAX_BATCH_CANDLES, MAX_BATCH_CANDLES),
        _integer(schedule.get("poll_milliseconds", 100), "poll_milliseconds", 10, 5000),
        _integer(schedule.get("live_window_candles", 2), "live_window_candles", 1, 20),
        _integer(schedule.get("four_hour_stagger_seconds", 900), "four_hour_stagger_seconds", 0, 3600),
        _integer(schedule.get("four_hour_overdue_seconds", 600), "four_hour_overdue_seconds", 0, 86400),
        _integer(schedule.get("five_minute_priority_burst", 20), "five_minute_priority_burst", 1, 1000),
        _integer(schedule.get("background_worker_limit", 3), "background_worker_limit", 1, 15),
        retry_base, retry_max,
        _integer(schedule.get("empty_retry_seconds", 1800), "empty_retry_seconds", retry_base, retry_max),
        _integer(schedule.get("historical_empty_retry_max_seconds", 86400),
                 "historical_empty_retry_max_seconds", retry_max, 604800),
        _integer(schedule.get("terminal_retry_seconds", 300), "terminal_retry_seconds", retry_base, retry_max),
        _integer(schedule.get("revision_candles", 12), "revision_candles", 1, 500),
        _integer(schedule.get("revision_cadence_seconds", 14400), "revision_cadence_seconds", 60, 604800),
        _bool(schedule.get("repair_enabled", True), "repair_enabled"),
        _bool(schedule.get("backfill_enabled", True), "backfill_enabled"),
        _bool(schedule.get("revision_enabled", True), "revision_enabled"),
        _integer(schedule.get("month_end_grace_seconds", 1800), "month_end_grace_seconds", 0, 86400),
        _bool(schedule.get("audit_enabled", True), "audit_enabled"),
        _integer(schedule.get("audit_cadence_seconds", 604800), "audit_cadence_seconds", 60, 2592000),
        _integer(schedule.get("audit_partitions_per_job", 8), "audit_partitions_per_job", 1, 1000),
        _integer(schedule.get("audit_series_per_job", 128), "audit_series_per_job", 1, 10000),
        _integer(schedule.get("stale_backfill_retry_seconds", 0), "stale_backfill_retry_seconds", 0, 604800),
    )
    return CollectorConfig(
        exchanges, intervals, root.resolve(),
        ZoneInfo(discovery.get("timezone", "Asia/Kuala_Lumpur")),
        _clock(discovery.get("refresh_time", "08:00"), "refresh_time"),
        _integer(discovery.get("retry_seconds", 300), "retry_seconds", 5, 86400),
        _integer(discovery.get("max_universe_change_percent", 20), "max_universe_change_percent", 1, 100),
        _integer(discovery.get("max_workers", 3), "max_workers", 1, 3),
        _integer(collector.get("settlement_delay_seconds", 30), "settlement_delay_seconds", 30, 3600),
        _clock(storage.get("daily_publication_time", "03:00"), "daily_publication_time"),
        _clock(storage.get("monthly_consolidation_time", "09:00"), "monthly_consolidation_time"),
        _integer(storage.get("compression_level", 3), "compression_level", 1, 22),
        row_group_rows,
        _integer(storage.get("hot_5m_hours", 48), "hot_5m_hours", 1, 8760),
        _integer(storage.get("hot_4h_hours", 168), "hot_4h_hours", 4, 8760),
        _integer(storage.get("hot_other_hours", 168), "hot_other_hours", 1, 8760),
        max_file_rows,
        _integer(storage.get("archive_memory_mib", 1024), "archive_memory_mib", 128, 65536),
        _integer(storage.get("archive_threads", 1), "archive_threads", 1, 16),
        _integer(storage.get("min_free_mib", 1024), "min_free_mib", 0, 1048576),
        _integer(storage.get("maintenance_poll_seconds", 30), "maintenance_poll_seconds", 1, 3600),
        _integer(storage.get("retirement_min_age_days", 7), "retirement_min_age_days", 1, 3650),
        _integer(storage.get("retirement_retain_recent", 2), "retirement_retain_recent", 1, 1000),
        scheduling, _historical_boundary(raw),
    )
