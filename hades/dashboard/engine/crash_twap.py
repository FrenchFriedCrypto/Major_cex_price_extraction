"""Read-only, bounded access to version 2 and 3 Crash TWAP research artifacts."""
from __future__ import annotations

import json
import hashlib
import itertools
import math
import os
import re
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from datetime import date, datetime, timezone
from pathlib import Path
from threading import Lock

import duckdb

from core.study_catalog import STUDY_CATALOG, OUTPUT_ROOT
from .research import ResearchUnavailable, rows_as_dicts
from .output_contracts import CrashTwapArtifactProvenance, CrashTwapParameterIdentity
from .crash_twap_identity import config_id as canonical_crash_config_id

APP_ID = "crash-twap"
METHODOLOGY_VERSION = "crash-twap-1"
STUDY = STUDY_CATALOG["crash-twap"]
DEFAULT_PATH = OUTPUT_ROOT / STUDY.filename
TOKEN = re.compile(r"^crash-twap-parameter-[0-9a-f]{16,64}$")
SYMBOL = re.compile(r"^[A-Z0-9]{2,24}$")
REQUIRED = {
    "artifact_metadata": {"schema_version", "methodology_version", "artifact_id", "generated_at_utc", "status", "evaluation_cutoff", "manifest_json"},
    "configurations": {"config_id", "open_entry_split_days", "open_entry_delay_days", "crash_threshold", "crash_window_days", "crash_day_volume_top_n", "retest_window_days", "post_signal_candidate_window_days"},
    "parameter_results": {"parameter_id", "config_id", "benchmark_symbol", "retest_tolerance", "breadth_threshold", "forward_window_days", "status", "event_count", "signal_count", "candidates_count", "filled_count", "returned_filled_count", "average_return_pct"},
    "parameter_metrics": {"parameter_id", "pending_count", "missing_exit_candle_count", "sample_stddev_return_pct", "min_completed_return_pct", "completion_rate"},
    "event_basket_metrics": {"parameter_id", "event_id", "complete_candidate_basket_return_pct", "return_completion_rate"},
    "crash_events": {"event_id", "benchmark_symbol", "crash_trigger_date"},
    "eligible_universe": {"universe_id", "event_id", "altcoin_symbol", "alt_crash_low"},
    "eligibility_rejections": {"universe_id", "event_id", "altcoin_symbol", "reason"},
    "retest_observations": {"retest_group_id", "universe_id", "altcoin_symbol", "first_retest_date", "window_complete"},
    "breadth_observations": {"breadth_id", "retest_group_id", "event_id", "signal_date", "denominator_count", "status"},
    "candidate_decisions": {"config_id", "breadth_id", "event_id", "signal_id", "altcoin_symbol", "fill_status", "skip_reason"},
    "event_summaries": {"parameter_id", "event_id", "status", "filled_count", "returned_filled_count"},
    "trades": {"trade_id", "parameter_id", "config_id", "symbol", "benchmark_symbol", "status", "outcome_status", "entry_date", "expected_exit_date", "strategy_return_pct", "gross_return_pct"},
    "fills": {"fill_id", "trade_id", "parameter_id", "fill_date", "price"},
    "issues": {"config_id", "stage", "skip_reason"},
    "source_coverage": {"symbol", "load_status", "valid_bar_count", "missing_day_count", "imputed_day_count"},
    "manifest": {"manifest_json"},
}
REQUIRED_V3 = {
    "eligibility_rejections": {"group_id", "logical_issue"},
    "eligibility_groups": {"group_id", "crash_window_days", "crash_threshold", "crash_day_volume_top_n"},
    "shared_eligibility_issues": {"group_id", "issue_ordinal", "stage", "crash_event_id", "skip_reason"},
    "config_eligibility_groups": {"config_id", "group_id"},
    "configuration_issues": {"config_id", "stage", "crash_event_id", "skip_reason"},
}
DIMENSIONS = {
    "benchmark": "p.benchmark_symbol", "split": "c.open_entry_split_days",
    "delay": "c.open_entry_delay_days", "crash_threshold": "c.crash_threshold",
    "crash_window": "c.crash_window_days", "top_n": "c.crash_day_volume_top_n",
    "retest_window": "c.retest_window_days", "admission_window": "c.post_signal_candidate_window_days",
    "tolerance": "p.retest_tolerance", "breadth": "p.breadth_threshold",
    "horizon": "p.forward_window_days",
}
NUMERIC = set(DIMENSIONS) - {"benchmark"}
RESULT_SORT = {"benchmark": "benchmark_symbol", "status": "status", "events": "event_count",
               "candidates": "candidates_count", "filled": "filled_count", "closed": "returned_filled_count",
               "mean": "average_return_pct", "median": "median_return_pct", "win_rate": "win_rate_pct",
               "horizon": "forward_window_days", "tolerance": "retest_tolerance", "breadth": "breadth_threshold"}
TRADE_SORT = {"entry": "entry_date", "exit": "expected_exit_date", "return": "strategy_return_pct",
              "symbol": "symbol", "outcome": "outcome_status"}
STATUSES = {"no_events", "no_eligible_universe", "no_signal", "no_candidates",
            "no_filled_entries", "no_completed_returns", "completed", "failed"}
OUTCOMES = {"closed", "pending_horizon", "missing_exit_candle"}


@dataclass(frozen=True)
class CrashTwapKey:
    parameter_id: str
    benchmark_symbol: str
    config_id: str
    open_entry_split_days: int
    open_entry_delay_days: int
    crash_threshold: float
    crash_window_days: int
    crash_day_volume_top_n: int
    retest_window_days: int
    post_signal_candidate_window_days: int
    retest_tolerance: float
    breadth_threshold: float
    forward_window_days: int

    @property
    def token(self):
        return self.parameter_id

    @property
    def symbol(self):
        """The shared annotation column represents the benchmark, never an altcoin."""
        return self.benchmark_symbol

    @classmethod
    def parse(cls, token):
        if not TOKEN.fullmatch(str(token)):
            raise ValueError("Invalid Crash TWAP parameter token")
        return token

    @classmethod
    def from_row(cls, row):
        return cls(*(row[name] for name in cls.__dataclass_fields__))


def saved_crash_key(row):
    """Validate the exact saved annotation identity without consulting an artifact."""
    identity = row.get("saved_parameter_identity")
    fields = set(CrashTwapKey.__dataclass_fields__)
    if not isinstance(identity, dict) or set(identity) != fields | {"symbol"}:
        raise ValueError("saved Crash TWAP identity is incomplete")
    for name in fields:
        value = identity[name]
        if name in {"parameter_id", "benchmark_symbol", "config_id"}:
            if not isinstance(value, str) or not value:
                raise ValueError(f"saved {name} is invalid")
        elif name in {"crash_threshold", "retest_tolerance", "breadth_threshold"}:
            if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value):
                raise ValueError(f"saved {name} is invalid")
        elif isinstance(value, bool) or not isinstance(value, int):
            raise ValueError(f"saved {name} is invalid")
    key = CrashTwapKey.from_row(identity)
    if (identity["symbol"] != key.symbol or row.get("symbol") != key.symbol
            or row.get("parameter_token") != key.token
            or not re.fullmatch(r"crash-twap-parameter-[0-9a-f]{20}", key.token)
            or key.config_id != canonical_crash_config_id(identity)):
        raise ValueError("saved Crash TWAP token, configuration, or benchmark disagrees with its identity")
    return key


def safe(value):
    if isinstance(value, (date, datetime)):
        return value.isoformat()
    if isinstance(value, float) and not math.isfinite(value):
        return None
    if isinstance(value, dict):
        return {key: safe(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [safe(item) for item in value]
    return value


def page_args(filters, cap=100):
    def integer(name, default, low, high):
        raw = filters.get(name, default)
        try:
            value = int(raw)
        except (TypeError, ValueError) as exc:
            raise ValueError(f"{name} must be an integer") from exc
        if not low <= value <= high:
            raise ValueError(f"{name} must be between {low} and {high}")
        return value
    return integer("page", 1, 1, 100000), integer("page_size", 25, 1, cap)


class CrashTwapRepository:
    def __init__(self, path=None):
        self.path = Path(path or os.environ.get(STUDY.environment) or DEFAULT_PATH).resolve()
        self._validated_marker = None
        self._metadata = None
        self._options_cache = None
        self._preview_hashes = ContextVar("crash_twap_preview_hashes", default=None)
        self._file_hash_cache = None
        self._file_hash_lock = Lock()

    @contextmanager
    def reuse_hashes_for_page_preview(self):
        """Reuse a digest only within one read-only page render."""
        token = self._preview_hashes.set({})
        try:
            yield
        finally:
            self._preview_hashes.reset(token)

    def marker(self):
        try:
            stat = self.path.stat()
        except OSError as exc:
            raise ResearchUnavailable(f"Crash TWAP artifact is missing or inaccessible: {self.path}: {exc}") from exc
        return stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns

    def file_state(self, with_hash=False):
        """Read artifact identity; hash bytes only for publication and missing review."""
        try:
            stat = self.path.stat()
            if not self.path.is_file():
                raise OSError("not a file")
        except OSError as exc:
            return {"available": False, "path": str(self.path), "error": str(exc)}
        marker = (stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns)
        state = {"available": True, "path": str(self.path), "size_bytes": stat.st_size,
                 "modified_ns": stat.st_mtime_ns,
                 "modified_at": datetime.fromtimestamp(stat.st_mtime, timezone.utc).isoformat()}
        if with_hash:
            preview_hashes = self._preview_hashes.get()
            cache_key = (str(self.path), marker)
            if preview_hashes is not None and cache_key in preview_hashes:
                state["sha256"] = preview_hashes[cache_key]
                return state
            with self._file_hash_lock:
                if self._file_hash_cache is not None and self._file_hash_cache[0] == cache_key:
                    state["sha256"] = self._file_hash_cache[1]
                    if preview_hashes is not None:
                        preview_hashes[cache_key] = state["sha256"]
                    return state
                try:
                    with self.path.open("rb") as source:
                        opened = os.fstat(source.fileno())
                        if (opened.st_dev, opened.st_ino, opened.st_size, opened.st_mtime_ns) != marker:
                            raise ResearchUnavailable("Crash TWAP artifact changed during hashing")
                        state["sha256"] = hashlib.file_digest(source, "sha256").hexdigest()
                    if self.marker() != marker:
                        raise ResearchUnavailable("Crash TWAP artifact changed during hashing")
                    if preview_hashes is not None:
                        preview_hashes[cache_key] = state["sha256"]
                    self._file_hash_cache = (cache_key, state["sha256"])
                except OSError as exc:
                    state["hash_error"] = str(exc)
        return state

    def parameter_key(self, token):
        """Read one effective parameter key without trade or event evidence."""
        return self.parameter_keys([token]).get(token)

    def parameter_keys(self, tokens):
        """Read exact effective keys in one joined query."""
        requested = list(tokens)
        for token in requested:
            CrashTwapKey.parse(token)
        with self.connection() as connection:
            if not requested:
                return {}
            rows = rows_as_dicts(connection.execute(
                "SELECT p.parameter_id,p.benchmark_symbol,p.config_id,"
                "c.open_entry_split_days,c.open_entry_delay_days,c.crash_threshold,"
                "c.crash_window_days,c.crash_day_volume_top_n,c.retest_window_days,"
                "c.post_signal_candidate_window_days,p.retest_tolerance,"
                "p.breadth_threshold,p.forward_window_days "
                "FROM parameter_results p JOIN configurations c USING(config_id) "
                "WHERE p.parameter_id IN (SELECT unnest(?::VARCHAR[]))", [requested]))
        return {row["parameter_id"]: CrashTwapKey.from_row(row) for row in rows}

    def existing_keys(self, tokens):
        """Return exact present identities without expanding result evidence."""
        return set(self.parameter_keys(tokens))

    def parameter_statuses(self, tokens):
        requested = list(tokens)
        for token in requested:
            CrashTwapKey.parse(token)
        with self.connection() as connection:
            if not requested:
                return {}
            return dict(connection.execute(
                "SELECT parameter_id,status FROM parameter_results "
                "WHERE parameter_id IN (SELECT unnest(?::VARCHAR[]))", [requested]).fetchall())

    @contextmanager
    def connection(self):
        before = self.marker()
        try:
            with duckdb.connect(str(self.path), read_only=True) as connection:
                if before != self._validated_marker:
                    self._metadata = self._validate(connection)
                    self._validated_marker = before
                    self._options_cache = None
                elif connection.execute("SELECT artifact_id FROM artifact_metadata LIMIT 1").fetchone()[0] != self._metadata["artifact_id"]:
                    self._validated_marker = None
                    self._metadata = self._validate(connection)
                    self._validated_marker = before
                    self._options_cache = None
                yield connection
                if before != self.marker():
                    self._validated_marker = None
                    raise ResearchUnavailable("Crash TWAP artifact changed during the request; reload")
        except (duckdb.Error, OSError) as exc:
            self._validated_marker = None
            raise ResearchUnavailable(f"Crash TWAP artifact cannot be read (locked, corrupt, or inaccessible): {exc}") from exc

    @contextmanager
    def stable_artifact(self):
        before = self.marker()
        yield
        if self.marker() != before:
            self._validated_marker = None
            raise ResearchUnavailable("Crash TWAP artifact changed during the request; reload")

    @staticmethod
    def _validate(c):
        names = {row[0] for row in c.execute("SHOW TABLES").fetchall()}
        for table, columns in REQUIRED.items():
            if table not in names:
                raise ResearchUnavailable(f"Crash TWAP schema incompatible: missing {table}; use a version 2 or 3 artifact")
            actual = {row[1] for row in c.execute(f"PRAGMA table_info('{table}')").fetchall()}
            if columns - actual:
                raise ResearchUnavailable(f"Crash TWAP schema incompatible: {table} missing {', '.join(sorted(columns - actual))}")
        for table, expected in {
            "artifact_metadata": {"schema_version":"BIGINT", "generated_at_utc":"TIMESTAMP WITH TIME ZONE", "evaluation_cutoff":"DATE"},
            "parameter_results": {"forward_window_days":"BIGINT", "retest_tolerance":"DOUBLE", "breadth_threshold":"DOUBLE", "average_return_pct":"DOUBLE"},
            "crash_events": {"crash_trigger_date":"DATE"},
            "trades": {"entry_date":"DATE", "expected_exit_date":"DATE", "strategy_return_pct":"DOUBLE"},
            "fills": {"fill_date":"DATE", "price":"DOUBLE"},
        }.items():
            actual = {row[1]:row[2].upper() for row in c.execute(f"PRAGMA table_info('{table}')").fetchall()}
            for field, kind in expected.items():
                if actual.get(field) != kind:
                    raise ResearchUnavailable(f"Crash TWAP schema incompatible: {table}.{field} must be {kind}")
        rows = rows_as_dicts(c.execute("SELECT * FROM artifact_metadata LIMIT 2"))
        if len(rows) != 1:
            raise ResearchUnavailable("Crash TWAP artifact requires one metadata row")
        meta = rows[0]
        if meta["schema_version"] not in {2, 3} or meta["methodology_version"] != METHODOLOGY_VERSION:
            raise ResearchUnavailable("Crash TWAP schema or methodology incompatible; use version 2 or 3")
        if meta["schema_version"] == 3:
            for table, columns in REQUIRED_V3.items():
                if table not in names:
                    raise ResearchUnavailable(f"Crash TWAP version 3 schema missing {table}")
                actual = {row[1] for row in c.execute(f"PRAGMA table_info('{table}')").fetchall()}
                if columns - actual:
                    raise ResearchUnavailable(f"Crash TWAP version 3 {table} missing {', '.join(sorted(columns - actual))}")
        if meta["status"] != "complete":
            raise ResearchUnavailable("Crash TWAP artifact is incomplete; use a completed producer run")
        try:
            manifest = json.loads(meta["manifest_json"])
            if not meta["artifact_id"] or not meta["source_fingerprint_sha256"] or not meta["evaluation_cutoff"]:
                raise ValueError("missing provenance")
            counts = manifest["table_counts"]
            grid = manifest["requested_grid"]
            settings = manifest["resolved_settings"]
            expected = int(manifest["counts"]["benchmark_parameter_results"])
            filtered = manifest.get("minimum_closed_trades") is not None
            if not grid or not settings or expected < 0 or (expected == 0 and not filtered):
                raise ValueError("invalid grid")
        except (KeyError, TypeError, ValueError, json.JSONDecodeError) as exc:
            raise ResearchUnavailable(f"Crash TWAP manifest incompatible: {exc}") from exc
        for table in REQUIRED.keys() - {"manifest", "artifact_metadata", "parameter_metrics", "event_basket_metrics"}:
            if table in counts and c.execute(f"SELECT count(*) FROM {table}").fetchone()[0] != counts[table]:
                raise ResearchUnavailable(f"Crash TWAP {table} count disagrees with manifest")
        if meta["schema_version"] == 3:
            for table in REQUIRED_V3:
                if table not in counts or c.execute(f"SELECT count(*) FROM {table}").fetchone()[0] != counts[table]:
                    raise ResearchUnavailable(f"Crash TWAP {table} count disagrees with manifest")
            issue_checks = {
                "eligibility links": "SELECT count(*) FROM configurations c LEFT JOIN config_eligibility_groups r USING(config_id) LEFT JOIN eligibility_groups g USING(group_id) WHERE (c.status='failed' AND r.config_id IS NOT NULL) OR (c.status!='failed' AND (r.config_id IS NULL OR g.group_id IS NULL OR g.crash_window_days IS DISTINCT FROM c.crash_window_days OR g.crash_threshold IS DISTINCT FROM c.crash_threshold OR g.crash_day_volume_top_n IS DISTINCT FROM c.crash_day_volume_top_n))",
                "shared eligibility issues": "SELECT count(*) FROM shared_eligibility_issues i LEFT JOIN eligibility_groups g USING(group_id) WHERE g.group_id IS NULL",
                "rejection groups": "SELECT count(*) FROM eligibility_rejections r LEFT JOIN eligibility_groups g USING(group_id) LEFT JOIN crash_events e ON r.event_id=e.event_id WHERE g.group_id IS NULL OR e.event_id IS NULL OR g.crash_window_days IS DISTINCT FROM e.crash_window_days OR abs(g.crash_threshold*100-e.crash_threshold_pct)>1e-8 OR r.altcoin_symbol IS NULL OR r.altcoin_symbol='' OR r.logical_issue IS NULL",
                "configuration issues": "SELECT count(*) FROM configuration_issues WHERE stage='eligible_universe' OR (crash_event_id IS NOT NULL AND crash_event_id!='' AND left(crash_event_id,length(config_id)+1)!=config_id||':')",
                "issue counts": "SELECT count(*) FROM configurations c LEFT JOIN (SELECT config_id,count(*) n FROM issues GROUP BY config_id) i USING(config_id) WHERE c.issue_count IS DISTINCT FROM coalesce(i.n,0)",
            }
            for label, sql in issue_checks.items():
                if c.execute(sql).fetchone()[0]:
                    raise ResearchUnavailable(f"Crash TWAP artifact failed {label}")
        if c.execute("SELECT count(*) FROM parameter_results").fetchone()[0] != expected:
            raise ResearchUnavailable("Crash TWAP parameter grid count disagrees with manifest")
        per_config = len(settings["benchmark_symbols"]) * len(settings["retest_tolerances"]) * len(settings["breadth_thresholds"]) * len(settings["forward_windows"])
        if filtered:
            minimum = manifest["minimum_closed_trades"]
            if c.execute("SELECT count(*) FROM parameter_results WHERE returned_filled_count IS NULL OR returned_filled_count<?", [minimum]).fetchone()[0]:
                raise ResearchUnavailable("Crash TWAP artifact contains parameters below its trade minimum")
        operator = "=" if filtered else "!="
        if c.execute(f"SELECT count(*) FROM configurations c LEFT JOIN (SELECT config_id,count(*) n FROM parameter_results GROUP BY config_id) p USING(config_id) WHERE coalesce(p.n,0){operator}?",
                     [0 if filtered else per_config]).fetchone()[0]:
            raise ResearchUnavailable("Crash TWAP parameter grid coverage is incomplete")
        checks = {
            "invalid parameters": "SELECT count(*) FROM parameter_results p LEFT JOIN configurations c USING(config_id) WHERE c.config_id IS NULL OR p.parameter_id IS NULL OR p.status NOT IN ('no_events','no_eligible_universe','no_signal','no_candidates','no_filled_entries','no_completed_returns','completed','failed') OR p.returned_filled_count>p.filled_count OR p.filled_count>p.candidates_count",
            "orphan event summaries": "SELECT count(*) FROM event_summaries e LEFT JOIN parameter_results p USING(parameter_id) LEFT JOIN crash_events x USING(event_id) WHERE p.parameter_id IS NULL OR x.event_id IS NULL OR e.config_id!=p.config_id OR e.benchmark_symbol!=p.benchmark_symbol",
            "orphan trades": "SELECT count(*) FROM trades t LEFT JOIN parameter_results p USING(parameter_id) WHERE p.parameter_id IS NULL OR t.config_id!=p.config_id OR t.benchmark_symbol!=p.benchmark_symbol OR t.outcome_status NOT IN ('closed','pending_horizon','missing_exit_candle') OR (t.outcome_status='closed') IS DISTINCT FROM (t.strategy_return_pct IS NOT NULL AND t.gross_return_pct IS NOT NULL AND t.exit_date IS NOT NULL)",
            "orphan fills": "SELECT count(*) FROM fills f LEFT JOIN trades t USING(trade_id) WHERE t.trade_id IS NULL OR f.parameter_id!=t.parameter_id OR f.config_id!=t.config_id",
            "result reconciliation": "SELECT count(*) FROM parameter_results p LEFT JOIN (SELECT parameter_id,count(*) n,count(*) FILTER (WHERE outcome_status='closed') closed FROM trades GROUP BY parameter_id) t USING(parameter_id) WHERE p.filled_count!=coalesce(t.n,0) OR p.returned_filled_count!=coalesce(t.closed,0)",
            "event reconciliation": "SELECT count(*) FROM parameter_results p LEFT JOIN (SELECT parameter_id,count(*) n FROM event_summaries GROUP BY parameter_id) e USING(parameter_id) WHERE p.event_count!=coalesce(e.n,0) AND p.status!='failed'",
            "duplicate trades": "SELECT count(*) FROM (SELECT trade_id FROM trades GROUP BY trade_id HAVING count(*)!=1)",
            "duplicate fills": "SELECT count(*) FROM (SELECT fill_id FROM fills GROUP BY fill_id HAVING count(*)!=1)",
            "fill reconciliation": "SELECT count(*) FROM trades t LEFT JOIN (SELECT trade_id,count(*) n FROM fills GROUP BY trade_id) f USING(trade_id) WHERE coalesce(f.n,0)!=t.entry_filled_days",
            "retest links": "SELECT count(*) FROM retest_observations r LEFT JOIN eligible_universe u ON u.universe_id=r.universe_id AND u.altcoin_symbol=r.altcoin_symbol WHERE u.altcoin_symbol IS NULL OR r.event_id!=u.event_id OR (r.retested IS DISTINCT FROM (r.first_retest_date IS NOT NULL))",
            "breadth links": "SELECT count(*) FROM breadth_observations b LEFT JOIN crash_events e USING(event_id) WHERE e.event_id IS NULL OR b.benchmark_symbol!=e.benchmark_symbol OR b.denominator_count<0 OR b.retested_count>b.denominator_count",
            "candidate links": "SELECT count(*) FROM candidate_decisions d LEFT JOIN breadth_observations b USING(breadth_id) LEFT JOIN retest_observations r ON r.retest_group_id=b.retest_group_id AND r.altcoin_symbol=d.altcoin_symbol WHERE b.breadth_id IS NULL OR r.altcoin_symbol IS NULL OR d.event_id!=b.event_id OR d.fill_status NOT IN ('filled','skipped')",
            "status rules": "SELECT count(*) FROM parameter_results WHERE (status='no_events' AND event_count!=0) OR (status='completed' AND returned_filled_count=0) OR (status='no_completed_returns' AND returned_filled_count!=0) OR (returned_filled_count=0 AND (average_return_pct IS NOT NULL OR median_return_pct IS NOT NULL OR win_rate_pct IS NOT NULL))",
            "metric reconciliation": "SELECT count(*) FROM parameter_results p LEFT JOIN (SELECT parameter_id,avg(strategy_return_pct) FILTER(WHERE outcome_status='closed') mean,median(strategy_return_pct) FILTER(WHERE outcome_status='closed') med,count(*) FILTER(WHERE outcome_status='closed' AND strategy_return_pct>0)*100.0/nullif(count(*) FILTER(WHERE outcome_status='closed'),0) win FROM trades GROUP BY parameter_id) t USING(parameter_id) WHERE (p.returned_filled_count>0 AND (abs(p.average_return_pct-t.mean)>1e-7 OR abs(p.median_return_pct-t.med)>1e-7 OR abs(p.win_rate_pct-t.win)>1e-7))",
        }
        for label, sql in checks.items():
            if c.execute(sql).fetchone()[0]:
                raise ResearchUnavailable(f"Crash TWAP artifact failed {label}; regenerate the artifact")
        generated = meta["generated_at_utc"]
        if isinstance(generated, str):
            generated = datetime.fromisoformat(generated.replace("Z", "+00:00"))
        if not isinstance(generated, datetime) or generated.tzinfo is None:
            raise ResearchUnavailable("Crash TWAP generated timestamp must be timezone aware")
        meta["generated_at_utc"] = generated.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")
        meta["manifest"] = manifest
        return safe(meta)

    def metadata(self):
        with self.connection():
            return dict(self._metadata)

    @staticmethod
    def _publication_identity(row, metadata):
        if row["config_id"] != canonical_crash_config_id(row):
            raise ValueError(f"{row['parameter_id']}: configuration ID does not match effective scalar settings")
        settings = metadata["manifest"]["resolved_settings"]
        fields = {
            "parameter_id": row["parameter_id"],
            "methodology_version": metadata["methodology_version"],
            "source_timeframe": metadata["manifest"]["source"]["timeframe"],
            "benchmark_symbol": row["benchmark_symbol"],
            **{name: row[name] for name in (
                "open_entry_split_days", "open_entry_delay_days", "crash_threshold",
                "crash_window_days", "crash_day_volume_top_n", "retest_window_days",
                "post_signal_candidate_window_days", "retest_tolerance",
                "breadth_threshold", "forward_window_days")},
            **{name: settings[name] for name in (
                "allow_overlapping_events", "fill_missing_prices", "return_mode",
                "basket_notional", "include_activation_date_in_open_entry")},
            "altcoins": sorted(set(settings["altcoins"])),
            "exclude_symbols": sorted(set(settings["exclude_symbols"])),
        }
        return CrashTwapParameterIdentity.model_validate(fields)

    def validate_publication_rows(self):
        """Check every artifact parameter ID without loading event or trade evidence."""
        with self.stable_artifact():
            with self.connection() as connection:
                metadata = dict(self._metadata)
                cursor = connection.execute(
                    "SELECT p.parameter_id,p.config_id,p.benchmark_symbol,p.retest_tolerance,"
                    "p.breadth_threshold,p.forward_window_days,"
                    "c.open_entry_split_days,c.open_entry_delay_days,c.crash_threshold,"
                    "c.crash_window_days,c.crash_day_volume_top_n,c.retest_window_days,"
                    "c.post_signal_candidate_window_days "
                    "FROM parameter_results p JOIN configurations c USING(config_id)")
                names = [column[0] for column in cursor.description]
                while batch := cursor.fetchmany(1000):
                    for values in batch:
                        self._publication_identity(dict(zip(names, values)), metadata)
        return True

    def publication_inputs(self, parameter_ids):
        """Read exact effective rows and immutable research provenance for a review.

        Scalar settings come from the evaluated configuration; the resolved
        universe and fixed policies come from the artifact's own manifest.
        This read-only method neither publishes nor evaluates anything.
        """
        tokens = list(parameter_ids)
        if not tokens or len(tokens) != len(set(tokens)) or len(tokens) > 10_000:
            raise ValueError("publication requires unique parameter IDs (maximum 10,000)")
        for token in tokens:
            CrashTwapKey.parse(token)
        with self.stable_artifact():
            with self.connection() as connection:
                rows = rows_as_dicts(connection.execute(
                    "SELECT p.*, c.open_entry_split_days, c.open_entry_delay_days, "
                    "c.crash_threshold, c.crash_window_days, c.crash_day_volume_top_n, "
                    "c.retest_window_days, c.post_signal_candidate_window_days "
                    "FROM parameter_results p JOIN configurations c USING(config_id) "
                    "WHERE p.parameter_id IN (SELECT unnest(?::VARCHAR[]))",
                    [tokens],
                ))
                metadata = dict(self._metadata)
            if len(rows) != len(tokens) or any(row["status"] == "failed" for row in rows):
                raise ValueError("selected Crash TWAP parameter is missing or failed")
            identities = {}
            for row in rows:
                identities[row["parameter_id"]] = self._publication_identity(row, metadata)
            state = self.file_state(with_hash=True)
            if not state.get("available") or not state.get("sha256"):
                raise ResearchUnavailable(state.get("hash_error") or state.get("error") or
                                          "Crash TWAP artifact cannot be hashed")
            provenance = CrashTwapArtifactProvenance.model_validate({
                "artifact_path": str(self.path),
                "artifact_sha256": state["sha256"],
                "artifact_schema_version": metadata["schema_version"],
                "artifact_id": metadata["artifact_id"],
                "generated_at": metadata["generated_at_utc"],
                "methodology_version": metadata["methodology_version"],
                "source": metadata["manifest"]["source"],
            })
            replay_start = date.fromisoformat(metadata["manifest"]["study_dates"]["start_date"])
        return [identities[token] for token in tokens], provenance, replay_start

    def options(self):
        with self.connection() as c:
            if self._options_cache is None:
                self._options_cache = {name: [row[0] for row in c.execute(f"SELECT DISTINCT {sql} FROM parameter_results p JOIN configurations c USING(config_id) ORDER BY 1").fetchall()]
                                       for name, sql in DIMENSIONS.items()}
            return {name:list(values) for name,values in self._options_cache.items()}

    @staticmethod
    def _where(filters, prefix="p"):
        clauses, args = [], []
        for name, sql in DIMENSIONS.items():
            raw = filters.get(name)
            if raw in (None, ""):
                continue
            if name == "benchmark":
                value = str(raw).upper()
                if not SYMBOL.fullmatch(value):
                    raise ValueError("invalid benchmark symbol")
            else:
                try:
                    value = float(raw)
                except (TypeError, ValueError) as exc:
                    raise ValueError(f"invalid {name}") from exc
                if not math.isfinite(value):
                    raise ValueError(f"invalid {name}")
                if name in {"split", "delay", "crash_window", "top_n", "retest_window", "admission_window", "horizon"}:
                    if not value.is_integer() or value < 0:
                        raise ValueError(f"invalid {name}")
                    value = int(value)
            clauses.append(f"{sql}=?")
            args.append(value)
        status = filters.get("status")
        if status:
            if status not in STATUSES:
                raise ValueError("invalid evaluation status")
            clauses.append("p.status=?"); args.append(status)
        outcome = filters.get("outcome")
        if outcome:
            if outcome not in OUTCOMES and outcome != "no_trades":
                raise ValueError("invalid outcome")
            clauses.append("NOT EXISTS(SELECT 1 FROM trades t WHERE t.parameter_id=p.parameter_id)" if outcome == "no_trades" else "EXISTS(SELECT 1 FROM trades t WHERE t.parameter_id=p.parameter_id AND t.outcome_status=?)")
            if outcome != "no_trades": args.append(outcome)
        for name, column in (("min_closed", "returned_filled_count"), ("min_mean", "average_return_pct"),
                             ("min_median", "median_return_pct"), ("min_worst", "min_completed_return_pct"),
                             ("min_events", "event_count")):
            if filters.get(name) not in (None, ""):
                try: value = float(filters[name])
                except (TypeError, ValueError) as exc: raise ValueError(f"invalid {name}") from exc
                if not math.isfinite(value) or (name in {"min_closed", "min_events"} and value < 0):
                    raise ValueError(f"invalid {name}")
                clauses.append(f"p.{column}>=?"); args.append(value)
        return clauses, args

    def _result_selection(self, filters, allowed_tokens, excluded_tokens):
        clauses, args = self._where(filters)
        if allowed_tokens is not None:
            clauses.append("p.parameter_id IN (SELECT unnest(?::VARCHAR[]))"); args.append(allowed_tokens)
        if excluded_tokens:
            clauses.append("p.parameter_id NOT IN (SELECT unnest(?::VARCHAR[]))"); args.append(excluded_tokens)
        sort = filters.get("sort", "benchmark")
        direction = filters.get("direction", "asc")
        if sort not in RESULT_SORT or direction not in {"asc", "desc"}:
            raise ValueError("invalid results sort")
        where = " WHERE " + " AND ".join(clauses) if clauses else ""
        source = " FROM parameter_metrics p JOIN configurations c USING(config_id)"
        return source + where, args, sort, direction

    def matching_result_keys(self, filters, allowed_tokens=None, excluded_tokens=None):
        page_args(filters)
        source, args, _, _ = self._result_selection(filters, allowed_tokens, excluded_tokens)
        with self.connection() as c:
            rows = rows_as_dicts(c.execute("SELECT p.*,c.open_entry_split_days,c.open_entry_delay_days,c.crash_threshold,c.crash_window_days,c.crash_day_volume_top_n,c.retest_window_days,c.post_signal_candidate_window_days" + source, args))
            metadata = dict(self._metadata)
        return [CrashTwapKey.from_row(row) for row in rows], metadata

    def results(self, filters=None, allowed_tokens=None, excluded_tokens=None, export_limit=None):
        filters = filters or {}
        page, size = page_args(filters, 10000 if export_limit else 100)
        if export_limit: page, size = 1, export_limit
        source, args, sort, direction = self._result_selection(filters, allowed_tokens, excluded_tokens)
        with self.connection() as c:
            total = c.execute("SELECT count(*)" + source, args).fetchone()[0]
            pages = max(1, (total + size - 1)//size)
            page = min(page, pages)
            rows = rows_as_dicts(c.execute("SELECT p.*, c.open_entry_split_days,c.open_entry_delay_days,c.crash_threshold,c.crash_window_days,c.crash_day_volume_top_n,c.retest_window_days,c.post_signal_candidate_window_days" + source + f" ORDER BY p.{RESULT_SORT[sort]} {direction.upper()} NULLS LAST, p.parameter_id LIMIT ? OFFSET ?", [*args, size, (page-1)*size]))
        for row in rows: row["key"] = CrashTwapKey.from_row(row)
        return {"rows": rows, "total": total, "page": page, "pages": pages, "page_size": size}

    def detail(self, token, event_page=1):
        CrashTwapKey.parse(token)
        try: event_page = int(event_page)
        except (TypeError, ValueError) as exc: raise ValueError("invalid event page") from exc
        if not 1 <= event_page <= 100000: raise ValueError("invalid event page")
        with self.connection() as c:
            rows = rows_as_dicts(c.execute("SELECT p.*,c.open_entry_split_days,c.open_entry_delay_days,c.crash_threshold,c.crash_window_days,c.crash_day_volume_top_n,c.retest_window_days,c.post_signal_candidate_window_days FROM parameter_metrics p JOIN configurations c USING(config_id) WHERE p.parameter_id=?", [token]))
            if not rows: return None
            row = rows[0]; row["key"] = CrashTwapKey.from_row(row)
            event_pages=max(1,(row["event_count"]+99)//100)
            event_page=min(event_page,event_pages)
            events = rows_as_dicts(c.execute("SELECT e.*,x.benchmark_crash_return_pct,x.benchmark_crash_window_start,x.benchmark_crash_window_end,b.breadth_id,b.retest_group_id,b.signal_date,b.window_complete,b.observed_end_date,b.requested_retest_end_date,b.denominator_count,b.retested_count,b.observed_breadth,b.status breadth_status FROM event_basket_metrics e JOIN crash_events x USING(event_id) LEFT JOIN breadth_observations b ON b.event_id=e.event_id AND b.retest_tolerance=? AND b.breadth_threshold=? AND b.admission_window_days=? WHERE e.parameter_id=? ORDER BY e.crash_trigger_date,e.event_id LIMIT 100 OFFSET ?", [row["retest_tolerance"],row["breadth_threshold"],row["post_signal_candidate_window_days"],token,(event_page-1)*100]))
            distribution = rows_as_dicts(c.execute("SELECT strategy_return_pct, gross_return_pct, entry_date, trade_id, symbol, outcome_status FROM trades WHERE parameter_id=? ORDER BY entry_date,trade_id LIMIT 500", [token]))
            histogram = rows_as_dicts(c.execute("SELECT floor(strategy_return_pct/5.0)*5.0 AS lower_pct,count(*) AS n FROM trades WHERE parameter_id=? AND outcome_status='closed' GROUP BY 1 ORDER BY 1 LIMIT 101", [token]))
            aggregate = rows_as_dicts(c.execute("SELECT count(*) n,count(*) FILTER(WHERE outcome_status='closed') closed,avg(strategy_return_pct) FILTER(WHERE outcome_status='closed') mean,median(strategy_return_pct) FILTER(WHERE outcome_status='closed') median,count(*) FILTER(WHERE outcome_status='closed' AND strategy_return_pct>0)*100.0/nullif(count(*) FILTER(WHERE outcome_status='closed'),0) win_rate FROM trades WHERE parameter_id=?", [token]))[0]
            issues = rows_as_dicts(c.execute("SELECT stage,skip_reason,altcoin_symbol,crash_trigger_date FROM issues WHERE config_id=? AND benchmark_symbol=? AND (retest_tolerance IS NULL OR retest_tolerance=?) AND (breadth_threshold IS NULL OR breadth_threshold=?) AND (forward_window_days IS NULL OR forward_window_days=?) ORDER BY crash_trigger_date,stage LIMIT 100", [row["config_id"],row["benchmark_symbol"],row["retest_tolerance"],row["breadth_threshold"],row["forward_window_days"]]))
        return {"summary": row, "events": events, "event_page":event_page,"event_pages":event_pages,
                "distribution": distribution, "histogram": histogram[:100],
                "histogram_truncated": len(histogram)>100, "aggregate": aggregate, "issues": issues,
                "distribution_truncated": row["filled_count"] > 500, "events_truncated": row["event_count"] > 100}

    def event_id_for_trade(self, token, trade_id):
        selected=self.trade(token,trade_id)
        if selected is None: return None
        with self.connection() as c:
            row=c.execute("SELECT event_id FROM event_summaries WHERE parameter_id=? AND crash_event_id=? LIMIT 1",
                          [token,selected["trade"]["crash_event_id"]]).fetchone()
        return row[0] if row else None

    def audit(self, token, event_id):
        detail = self.detail(token)
        if detail is None: return None
        with self.connection() as c:
            events = rows_as_dicts(c.execute("SELECT e.*,x.benchmark_crash_return_pct,x.benchmark_trigger_close,x.benchmark_crash_window_start,x.benchmark_crash_window_end,b.breadth_id,b.retest_group_id,b.signal_date,b.window_complete,b.observed_start_date,b.observed_end_date,b.requested_retest_end_date,b.denominator_count,b.retested_count,b.observed_breadth,b.status breadth_status FROM event_basket_metrics e JOIN crash_events x USING(event_id) LEFT JOIN breadth_observations b ON b.event_id=e.event_id AND b.retest_tolerance=? AND b.breadth_threshold=? AND b.admission_window_days=? WHERE e.parameter_id=? AND e.event_id=? LIMIT 1", [detail["summary"]["retest_tolerance"],detail["summary"]["breadth_threshold"],detail["summary"]["post_signal_candidate_window_days"],token,event_id]))
            if not events: raise ValueError("event is outside this parameter")
            event = events[0]
            members = rows_as_dicts(c.execute("SELECT u.*,r.first_retest_date,r.window_complete,r.observed_end_date FROM eligible_universe u LEFT JOIN retest_observations r ON r.universe_id=u.universe_id AND r.altcoin_symbol=u.altcoin_symbol AND r.retest_group_id=? WHERE u.event_id=? AND u.crash_day_volume_top_n=? ORDER BY u.crash_day_volume_rank,u.altcoin_symbol LIMIT 200", [event["retest_group_id"],event_id,detail["summary"]["crash_day_volume_top_n"]]))
            rejections = rows_as_dicts(c.execute("SELECT * FROM eligibility_rejections WHERE event_id=? ORDER BY reason,altcoin_symbol LIMIT 200", [event_id]))
            decisions = rows_as_dicts(c.execute("SELECT d.*,t.trade_id,t.outcome_status,t.expected_exit_date,t.exit_date,t.strategy_return_pct FROM candidate_decisions d LEFT JOIN trades t ON t.config_id=d.config_id AND t.signal_id=d.signal_id AND t.symbol=d.altcoin_symbol AND t.parameter_id=? WHERE d.config_id=? AND d.breadth_id=? ORDER BY d.altcoin_symbol LIMIT 200", [token,detail["summary"]["config_id"],event["breadth_id"]])) if event["breadth_id"] else []
            breadth = rows_as_dicts(c.execute("SELECT days.observed_day::DATE AS observed_day, count(r.altcoin_symbol) FILTER(WHERE r.first_retest_date<=days.observed_day) AS retested, ? AS denominator FROM generate_series(?::DATE, ?::DATE, INTERVAL 1 DAY) days(observed_day) LEFT JOIN retest_observations r ON r.retest_group_id=? GROUP BY days.observed_day ORDER BY days.observed_day LIMIT 367", [event["denominator_count"] or 0, event["observed_start_date"], event["observed_end_date"], event["retest_group_id"]])) if event["retest_group_id"] and event["observed_start_date"] and event["observed_end_date"] else []
        return {"event": event, "members": members, "rejections": rejections, "decisions": decisions,
                "breadth_timeline": breadth, "breadth_truncated": len(breadth)==367,
                "members_truncated": len(members)==200, "rejections_truncated": len(rejections)==200, "decisions_truncated": len(decisions)==200}

    def chart_symbol_evidence(self, token, event_id, symbol, retest_group_id, breadth_id):
        """Look up one authorized member independently of the bounded audit display."""
        CrashTwapKey.parse(token)
        if not SYMBOL.fullmatch(symbol):
            return None
        with self.connection() as c:
            rows = rows_as_dicts(c.execute("""
                SELECT u.*, r.first_retest_date, d.candidate_activation_date
                FROM event_summaries e
                JOIN parameter_results p ON p.parameter_id=e.parameter_id
                JOIN configurations cfg ON cfg.config_id=p.config_id
                JOIN eligible_universe u ON u.event_id=e.event_id
                    AND u.crash_day_volume_top_n=cfg.crash_day_volume_top_n
                    AND u.altcoin_symbol=?
                LEFT JOIN retest_observations r ON r.universe_id=u.universe_id
                    AND r.altcoin_symbol=u.altcoin_symbol AND r.retest_group_id=?
                LEFT JOIN candidate_decisions d ON d.config_id=p.config_id
                    AND d.breadth_id=? AND d.altcoin_symbol=u.altcoin_symbol
                WHERE e.parameter_id=? AND e.event_id=? LIMIT 1
            """, [symbol, retest_group_id, breadth_id, token, event_id]))
        return rows[0] if rows else None

    def trades(self, filters=None, export_limit=None):
        filters = filters or {}
        page,size = page_args(filters, 10000 if export_limit else 100)
        if export_limit: page,size=1,export_limit
        clauses,args=[],[]
        for name,column in (("parameter","t.parameter_id"),("benchmark","t.benchmark_symbol"),("symbol","t.symbol")):
            if filters.get(name):
                value=str(filters[name])
                if name == "parameter": CrashTwapKey.parse(value)
                elif not SYMBOL.fullmatch(value): raise ValueError(f"invalid {name}")
                clauses.append(f"{column}=?");args.append(value)
        if filters.get("outcome"):
            if filters["outcome"] not in OUTCOMES: raise ValueError("invalid outcome")
            clauses.append("t.outcome_status=?");args.append(filters["outcome"])
        for name,column in (("from","t.entry_date"),("to","t.entry_date")):
            if filters.get(name):
                try: value=date.fromisoformat(str(filters[name]))
                except ValueError as exc: raise ValueError(f"invalid {name} date") from exc
                clauses.append(f"{column}{'>=' if name=='from' else '<='}?");args.append(value)
        if filters.get("from") and filters.get("to") and filters["from"]>filters["to"]:
            raise ValueError("date range is reversed")
        sort=filters.get("sort","entry");direction=filters.get("direction","desc")
        if sort not in TRADE_SORT or direction not in {"asc","desc"}: raise ValueError("invalid trade sort")
        where=" WHERE "+" AND ".join(clauses) if clauses else ""
        with self.connection() as c:
            total=c.execute("SELECT count(*) FROM trades t"+where,args).fetchone()[0]
            pages=max(1,(total+size-1)//size);page=min(page,pages)
            rows=rows_as_dicts(c.execute("SELECT t.* FROM trades t"+where+f" ORDER BY t.{TRADE_SORT[sort]} {direction.upper()} NULLS LAST,t.trade_id LIMIT ? OFFSET ?",[*args,size,(page-1)*size]))
        return {"rows":rows,"total":total,"page":page,"pages":pages,"page_size":size}

    def trade(self, token, trade_id):
        CrashTwapKey.parse(token)
        if not re.fullmatch(r"[A-Za-z0-9_.:-]{1,160}",trade_id): raise ValueError("invalid trade ID")
        with self.connection() as c:
            rows=rows_as_dicts(c.execute("SELECT * FROM trades WHERE parameter_id=? AND trade_id=? LIMIT 1",[token,trade_id]))
            if not rows: return None
            fills=rows_as_dicts(c.execute("SELECT * FROM fills WHERE parameter_id=? AND trade_id=? ORDER BY fill_sequence,fill_id LIMIT 100",[token,trade_id]))
        return {"trade":rows[0],"fills":fills}

    def quality(self):
        with self.connection() as c:
            counts={table:c.execute(f"SELECT count(*) FROM {table}").fetchone()[0] for table in ("configurations","parameter_results","crash_events","event_summaries","trades","fills","issues","source_coverage")}
            counts["symbol_count"] = c.execute("SELECT count(DISTINCT symbol) FROM source_coverage WHERE load_status='loaded'").fetchone()[0]
            statuses=rows_as_dicts(c.execute("SELECT status,count(*) count FROM parameter_results GROUP BY status ORDER BY status"))
            outcomes=rows_as_dicts(c.execute("SELECT outcome_status,count(*) count FROM trades GROUP BY outcome_status ORDER BY outcome_status"))
            coverage=rows_as_dicts(c.execute("SELECT * FROM source_coverage ORDER BY CASE load_status WHEN 'failed' THEN 0 WHEN 'skipped' THEN 1 ELSE 2 END,symbol LIMIT 200"))
            issues=rows_as_dicts(c.execute("SELECT * FROM issues ORDER BY crash_trigger_date,stage LIMIT 200"))
            truncated=c.execute("SELECT count(*) FROM retest_observations WHERE NOT window_complete").fetchone()[0]
            fill_mismatch=c.execute("SELECT count(*) FROM trades t LEFT JOIN (SELECT trade_id,count(*) n FROM fills GROUP BY trade_id) f USING(trade_id) WHERE coalesce(f.n,0)!=t.entry_filled_days").fetchone()[0]
        return {"counts":counts,"statuses":statuses,"outcomes":outcomes,"coverage":coverage,"issues":issues,"truncated_windows":truncated,"fill_mismatch":fill_mismatch,"checks":"Schema, identities, relationships, manifest counts, and result/trade reconciliation passed"}

    def neighborhood(self, token, x, y):
        CrashTwapKey.parse(token)
        if x not in NUMERIC or y not in NUMERIC or x==y: raise ValueError("choose two different numeric axes")
        selected=self.detail(token)
        if selected is None: return None
        row=selected["summary"]
        fixed={name:row[{"benchmark":"benchmark_symbol","split":"open_entry_split_days","delay":"open_entry_delay_days","crash_threshold":"crash_threshold","crash_window":"crash_window_days","top_n":"crash_day_volume_top_n","retest_window":"retest_window_days","admission_window":"post_signal_candidate_window_days","tolerance":"retest_tolerance","breadth":"breadth_threshold","horizon":"forward_window_days"}[name]] for name in DIMENSIONS if name not in {x,y}}
        with self.connection() as c:
            clauses,args=self._where(fixed)
            where=" WHERE "+" AND ".join(clauses)
            evaluated=rows_as_dicts(c.execute(f"SELECT {DIMENSIONS[x]} x,{DIMENSIONS[y]} y,p.parameter_id,p.status,p.average_return_pct,p.returned_filled_count FROM parameter_results p JOIN configurations c USING(config_id)"+where+" ORDER BY x,y,p.parameter_id LIMIT 401",args))
        names={"split":"open_entry_split_days","delay":"open_entry_delay_days",
               "crash_threshold":"crash_threshold","crash_window":"crash_window_days",
               "top_n":"crash_day_volume_top_n","retest_window":"retest_window_days",
               "admission_window":"post_signal_candidate_window_days","tolerance":"retest_tolerances",
               "breadth":"breadth_thresholds","horizon":"forward_windows"}
        manifest=self.metadata()["manifest"]
        def axis_values(axis):
            source=manifest["requested_grid"] if axis not in {"tolerance","breadth","horizon"} else manifest["resolved_settings"]
            return sorted(source[names[axis]])
        observed={(item["x"],item["y"]):item for item in evaluated}
        grid=list(itertools.islice(itertools.product(axis_values(x),axis_values(y)),401))
        cells=[observed.get((a,b),{"x":a,"y":b,"parameter_id":None,"status":"unevaluated",
                                  "average_return_pct":None,"returned_filled_count":None}) for a,b in grid[:400]]
        return {"x":x,"y":y,"fixed":fixed,"cells":cells,"expected_cells":len(axis_values(x))*len(axis_values(y)),
                "evaluated_cells":len(evaluated),"truncated":len(grid)>400 or len(evaluated)>400,
                "basis":"One exact parameter per cell; mean completed candidate strategy return (%)"}
