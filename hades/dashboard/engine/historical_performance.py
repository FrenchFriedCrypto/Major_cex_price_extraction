"""Read-only historical returns for exact active publication identities.

This service never reads live evaluations. Successful reads are cached by the
file's identity so ordinary polling does not rescan research.
"""
from __future__ import annotations

import math
import threading
from collections import OrderedDict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from .crash_twap import CrashTwapRepository
from core.combined_twap_identity import APPS as COMBINED_APPS, Parameter as CombinedParameter
from .combined_twap_routes import CombinedRepository
from .research_artifact import validate_artifact
from core.research_trade_output import file_sha256
import duckdb
from .intraday_apps import INTRADAY_APPS
from .dip import DipRepository
from .low_volatility import LowVolatilityRepository
from .research import ResearchRepository, ResearchUnavailable, rows_as_dicts
from .study_contracts import STUDY_APPS, STUDY_5M_APPS
from .research_studies import StudyRepository


METRIC_DEFINITION_VERSION = 1
MAX_CACHED_PUBLICATIONS = 16
BATCH_SIZE = 200
FIELDS = {
    "spikescope": ("symbol", "window_days", "target_return_pct", "forward_days"),
    "low-volatility": ("symbol", "volatility_window_days", "minimum_prior_history_windows",
                       "percentile_threshold_pct", "forward_horizon_days"),
    "dip": ("symbol", "analysis", "threshold_fraction", "horizon_days", "signal_mode", "crossings_only"),
    "crash-twap": ("parameter_id",),
}
KINDS = {
    "spikescope": ("qualifying_trades", "gross_return_pct", "parameter_trade_id"),
    "low-volatility": ("parameter_trades", "gross_return_pct", "parameter_trade_id"),
    "dip": ("parameter_trades", "gross_return_pct", "parameter_trade_id"),
    "crash-twap": ("trades", "strategy_return_pct", "trade_id"),
}
REPOSITORIES = {
    "spikescope": ResearchRepository,
    "low-volatility": LowVolatilityRepository,
    "dip": DipRepository,
    "crash-twap": CrashTwapRepository,
}

for app in INTRADAY_APPS:
    FIELDS[app] = FIELDS["dip"]
    KINDS[app] = KINDS["dip"]
    REPOSITORIES[app] = DipRepository


class PublicationRace(RuntimeError):
    """The active publication changed while historical data was read."""


class IntegrityFailure(ResearchUnavailable):
    """The published source or its closed observations failed verification."""


def _marker(path: Path) -> tuple[int, int, int, int] | None:
    try:
        stat = path.stat()
        if not path.is_file():
            return None
        return stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns
    except OSError:
        return None


def _instant(value: Any) -> datetime:
    if isinstance(value, str):
        value = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if not isinstance(value, datetime) or value.tzinfo is None:
        raise IntegrityFailure("research generation time is missing or invalid")
    return value.astimezone(timezone.utc)


def _same_number(actual: Any, expected: Any) -> bool:
    if actual is None or expected is None:
        return actual is expected
    try:
        left, right = float(actual), float(expected)
    except (TypeError, ValueError, OverflowError):
        return False
    return (math.isfinite(left) and math.isfinite(right)
            and math.isclose(left, right, rel_tol=1e-9, abs_tol=1e-8))


def _requested(parameters, fields):
    """Use typed placeholders and null-safe identity comparisons, never tokens."""
    types = {"symbol": "VARCHAR", "analysis": "VARCHAR", "signal_mode": "VARCHAR",
             "crossings_only": "BOOLEAN", "parameter_id": "VARCHAR"}
    values = []
    args = []
    for index, parameter in enumerate(parameters):
        values.append("(" + ",".join(["?::BIGINT"] +
                      [f"?::{types.get(field, 'DOUBLE' if field in
                       {'target_return_pct', 'percentile_threshold_pct', 'threshold_fraction'} else 'BIGINT')}"
                       for field in fields]) + ")")
        args.extend([index, *(getattr(parameter, field) for field in fields)])
    columns = ",".join(("idx", *fields))
    return f"WITH requested({columns}) AS (VALUES {','.join(values)})", args


def _match(left: str, right: str, fields) -> str:
    return " AND ".join(f"{left}.{field} IS NOT DISTINCT FROM {right}.{field}" for field in fields)


def _source_details(app_id: str, metadata: dict) -> dict:
    if app_id == "crash-twap":
        source = metadata["manifest"]["source"]
        return {"source": source, "source_timeframe": source.get("timeframe"),
                "recorded_coverage": metadata["manifest"].get("study_dates"),
                "recorded_cutoff": metadata.get("evaluation_cutoff")}
    coverage_keys = ("history_start", "history_end", "symbols_requested", "symbols_successful",
                     "symbols_processed", "symbols_discovered", "symbols_in_scope")
    return {"source": metadata.get("source"), "source_timeframe": metadata.get("source_timeframe"),
            "recorded_coverage": {key: metadata[key] for key in coverage_keys if key in metadata},
            "recorded_cutoff": metadata.get("source_cutoff_utc", metadata.get("candle_cutoff_utc"))}


def _recorded_symbol_coverage(connection, app_id: str, manifest) -> list[dict] | None:
    table = {"low-volatility": "symbol_coverage",
             **dict.fromkeys(INTRADAY_APPS, "symbol_history_coverage"),
             "crash-twap": "source_coverage"}.get(app_id)
    if table is None:
        return None
    if app_id == "crash-twap":
        symbols = sorted({symbol for parameter in manifest.parameters
                          for symbol in (parameter.benchmark_symbol, *parameter.altcoins)})
    else:
        symbols = sorted({parameter.symbol for parameter in manifest.parameters})
    return rows_as_dicts(connection.execute(
        f"SELECT * FROM {table} WHERE symbol IN (SELECT unnest(?::VARCHAR[])) ORDER BY symbol",
        [symbols],
    ))


def _validate_metadata(app_id: str, metadata: dict, manifest) -> None:
    source = manifest.source_artifact
    schema = metadata.get("schema_version" if app_id == "crash-twap" else "storage_schema_version")
    if schema != source.artifact_schema_version:
        raise IntegrityFailure("published research schema differs from artifact")
    generated = metadata.get("generated_at_utc")
    if _instant(generated) != source.generated_at.astimezone(timezone.utc):
        raise IntegrityFailure("published research generation time differs from artifact")
    if app_id == "spikescope":
        if schema != 1 or metadata.get("source_timeframe") != "1d":
            raise IntegrityFailure("SpikeScope research schema or timeframe is incompatible")
    elif metadata.get("methodology_version") != manifest.methodology_version:
        raise IntegrityFailure("published research methodology differs from artifact")
    if app_id == "crash-twap":
        artifact_source = metadata["manifest"].get("source")
        published_source = source.source.model_dump(mode="json", exclude={"schema_version"})
        if (metadata.get("artifact_id") != source.artifact_id
                or artifact_source != published_source):
            raise IntegrityFailure("Crash TWAP artifact provenance differs from publication")


def _read_batch(connection, repository, app_id: str, parameters, metadata):
    fields = FIELDS[app_id]
    cte, args = _requested(parameters, fields)
    result_join = _match("k", "r", fields)
    if app_id == "spikescope":
        result_rows = connection.execute(
            cte + f" SELECT DISTINCT k.idx FROM requested k JOIN qualifying_trades r ON {result_join}", args
        ).fetchall()
        found = {row[0]: {} for row in result_rows}
    elif app_id == "crash-twap":
        query = (cte + " SELECT k.idx,r.*,c.open_entry_split_days,c.open_entry_delay_days,"
                 "c.crash_threshold,c.crash_window_days,c.crash_day_volume_top_n,"
                 "c.retest_window_days,c.post_signal_candidate_window_days,"
                 "m.min_completed_return_pct FROM requested k JOIN parameter_results r ON "
                 + result_join + " JOIN configurations c ON c.config_id=r.config_id "
                 "JOIN parameter_metrics m ON m.parameter_id=r.parameter_id")
        found = {row["idx"]: row for row in rows_as_dicts(connection.execute(query, args))}
        for index, row in found.items():
            try:
                identity = repository._publication_identity(row, metadata)
            except ValueError as exc:
                raise IntegrityFailure("Crash TWAP artifact has an invalid effective parameter") from exc
            if identity != parameters[index]:
                raise IntegrityFailure("Crash TWAP effective parameter differs from publication")
    else:
        found = {row["idx"]: row for row in rows_as_dicts(connection.execute(
            cte + f" SELECT k.idx,r.* FROM requested k JOIN parameter_results r ON {result_join}", args
        ))}
    table, returns, trade_id = KINDS[app_id]
    trade_join = ("k.parameter_id=t.parameter_id" if app_id in {*INTRADAY_APPS, "crash-twap"}
                  else _match("k", "t", fields))
    if app_id in INTRADAY_APPS:
        # The six-field key is resolved against parameter_results first.
        ids = [(index, row["parameter_id"]) for index, row in found.items()]
        if not ids:
            aggregates = {}
        else:
            value_sql = ",".join("(?::BIGINT,?::VARCHAR)" for _ in ids)
            cte = f"WITH requested(idx,parameter_id) AS (VALUES {value_sql})"
            args = [value for pair in ids for value in pair]
            aggregates = _aggregate(connection, cte, args, table, returns, trade_id, trade_join)
    else:
        aggregates = _aggregate(connection, cte, args, table, returns, trade_id, trade_join)
    result = []
    for index, parameter in enumerate(parameters):
        row = found.get(index)
        if row is None:
            result.append(_metric(parameter, "unavailable", "parameter identity is absent from published research"))
            continue
        if app_id == "crash-twap" and row["status"] == "failed":
            result.append(_metric(parameter, "unavailable", "published parameter evaluation failed"))
            continue
        agg = aggregates[index]
        count = int(agg["completed_count"])
        if agg["invalid_closed"]:
            result.append(_metric(parameter, "integrity_error", "closed research trades contain invalid returns"))
            continue
        stored = {
            "low-volatility": ("completed_count", "median_return_pct", "mean_return_pct", "worst_return_pct"),
            **dict.fromkeys(INTRADAY_APPS, ("closed_count", "median_return_pct", "mean_return_pct", "min_return_pct")),
            "crash-twap": ("returned_filled_count", "median_return_pct", "average_return_pct", "min_completed_return_pct"),
        }.get(app_id)
        if stored and (row[stored[0]] != count or any(
                not _same_number(row[field], agg[metric]) for field, metric in zip(
                    stored[1:], ("median_return_pct", "average_return_pct", "minimum_return_pct")))):
            result.append(_metric(parameter, "integrity_error", "stored and recalculated research metrics disagree"))
            continue
        result.append({"parameter": parameter.model_dump(mode="json"), "availability": "available",
                       "completed_count": count,
                       "median_return_pct": row[stored[1]] if stored else agg["median_return_pct"],
                       "average_return_pct": row[stored[2]] if stored else agg["average_return_pct"],
                       "minimum_return_pct": row[stored[3]] if stored else agg["minimum_return_pct"],
                       "return_mode": parameter.return_mode if app_id == "crash-twap" else "gross",
                       "error": None})
    return result


def _aggregate(connection, cte, args, table, returns, trade_id, join):
    closed = "t.outcome_status='closed'" if table == "trades" else "t.status='closed'"
    query = (cte + f" SELECT k.idx, count(t.{trade_id}) FILTER(WHERE {closed}) completed_count,"
             f"count(t.{trade_id}) FILTER(WHERE {closed} AND (t.{returns} IS NULL OR NOT isfinite(t.{returns}))) invalid_closed,"
             f"median(t.{returns}) FILTER(WHERE {closed} AND isfinite(t.{returns})) median_return_pct,"
             f"avg(t.{returns}) FILTER(WHERE {closed} AND isfinite(t.{returns})) average_return_pct,"
             f"min(t.{returns}) FILTER(WHERE {closed} AND isfinite(t.{returns})) minimum_return_pct"
             f" FROM requested k LEFT JOIN {table} t ON {join} GROUP BY k.idx")
    return {row["idx"]: row for row in rows_as_dicts(connection.execute(query, args))}


def _metric(parameter, availability, message):
    return {"parameter": parameter.model_dump(mode="json"), "availability": availability,
            "completed_count": None, "median_return_pct": None, "average_return_pct": None,
            "minimum_return_pct": None, "return_mode": getattr(parameter, "return_mode", "gross"),
            "error": message}


def _error_availability(error: Exception) -> str:
    if isinstance(error, IntegrityFailure):
        return "integrity_error"
    message = str(error).lower()
    if isinstance(error, ResearchUnavailable) and any(word in message for word in (
            "incompatible", "nonfinite", "disagree", "reconcil", "invalid",
            "artifact failed", "not complete", "schema")):
        return "integrity_error"
    return "unavailable"


class HistoricalPerformanceService:
    def __init__(self, mode: str, stores: dict):
        self.mode = mode
        self.stores = stores
        self._lock = threading.Lock()
        self._cache: OrderedDict[tuple, dict] = OrderedDict()

    def _source(self, app_id, manifest):
        archive = self.stores[app_id].artifact_path(manifest.source_artifact.artifact_sha256)
        if app_id in ("crash-twap",*COMBINED_APPS,*STUDY_APPS):
            return archive, "archived"
        if _marker(archive) is not None:
            return archive, "archived"
        return Path(manifest.source_artifact.artifact_path), "current"

    def revision(self, app_id: str):
        store = self.stores[app_id]
        manifest = store.active()
        if manifest is None:
            return {"mode": self.mode, "app_id": app_id, "publication_version": None,
                    "source_revision": None}
        # Routine live UI synchronization follows the explicit publication,
        # not file replacement or modification-time monitoring.
        revision = f'{manifest.shortlist_version}:{METRIC_DEFINITION_VERSION}'
        return {"mode": self.mode, "app_id": app_id,
                "publication_version": manifest.shortlist_version, "source_revision": revision}

    def metrics(self, app_id: str, expected_version: str):
        store = self.stores[app_id]
        pointer = store.pointer_fingerprint()
        manifest = store.active()
        if manifest is None or manifest.shortlist_version != expected_version:
            raise PublicationRace("active publication differs from expected version")
        path, kind = self._source(app_id, manifest)
        marker = _marker(path)
        revision = f'{manifest.shortlist_version}:{METRIC_DEFINITION_VERSION}'
        identities = tuple(parameter.key for parameter in manifest.parameters)
        key = (self.mode, app_id, str(path), kind, marker, manifest.source_artifact.artifact_sha256,
               METRIC_DEFINITION_VERSION, identities)
        with self._lock:
            cached = self._cache.get(key)
            if cached is not None:
                self._cache.move_to_end(key)
                payload = cached
            else:
                payload = self._load(app_id, manifest, path, kind, marker, revision)
                if payload["availability"] == "available":
                    self._cache[key] = payload
                    while len(self._cache) > MAX_CACHED_PUBLICATIONS:
                        self._cache.popitem(last=False)
        if (store.pointer_fingerprint() != pointer or store.active() != manifest
                or self._source(app_id, manifest) != (path, kind)
                or _marker(path) != marker):
            raise PublicationRace("publication or research source changed during request")
        return payload

    def metrics_for_manifest(self, app_id: str, manifest):
        """Read the exact publication embedded in a validated stored live run.

        Older runs remain eligible when their archived research bytes exist. The
        artifact metadata and methodology are checked by ``_load``; no active
        publication or different dataset is substituted.
        """
        if manifest.app_id != app_id:
            raise ValueError("research publication belongs to another application")
        path, kind = self._source(app_id, manifest)
        marker = _marker(path)
        revision = f'{manifest.shortlist_version}:{METRIC_DEFINITION_VERSION}'
        key = (self.mode, app_id, str(path), kind, marker,
               manifest.source_artifact.artifact_sha256, METRIC_DEFINITION_VERSION,
               tuple(parameter.key for parameter in manifest.parameters))
        with self._lock:
            payload = self._cache.get(key)
            if payload is None:
                payload = self._load(app_id, manifest, path, kind, marker, revision)
                if payload["availability"] == "available":
                    self._cache[key] = payload
                    while len(self._cache) > MAX_CACHED_PUBLICATIONS:
                        self._cache.popitem(last=False)
            else:
                self._cache.move_to_end(key)
        if _marker(path) != marker:
            raise PublicationRace("published research source changed during request")
        return payload

    def _load(self, app_id, manifest, path, kind, marker, revision):
        source = manifest.source_artifact
        provenance = {"publication_version": manifest.shortlist_version,
                      "source_sha256": source.artifact_sha256,
                      "generated_at": source.generated_at.isoformat(),
                      "artifact_source": kind, "artifact_schema_version": source.artifact_schema_version,
                      "methodology_version": manifest.methodology_version,
                      "source": None, "source_timeframe": None, "recorded_coverage": None,
                      "recorded_cutoff": None, "statistical_unit": "closed candidate trade" if app_id == "crash-twap" else "closed selected research trade",
                      "return_mode": "gross" if app_id != "crash-twap" else sorted({p.return_mode for p in manifest.parameters}),
                      "availability": "unavailable", "error": None}
        try:
            if marker is None:
                raise ResearchUnavailable("published research artifact is missing")
            if app_id in STUDY_APPS:
                repository = StudyRepository(app_id, path)
                parameters, observed_source = repository.publication_inputs(sorted({p.parameter_id for p in manifest.parameters}))
                if (parameters != manifest.parameters or observed_source.artifact_sha256 != source.artifact_sha256
                        or observed_source.generated_at != source.generated_at):
                    raise IntegrityFailure('Archived standalone artifact or selected identities mismatch')
                all_metrics = repository.historical_metrics(parameters)
                provenance.update(availability='available', source_timeframe='5m' if app_id in STUDY_5M_APPS else '1d',
                                  statistical_unit='closed candidate trade' if app_id=='spike-twap' else 'closed selected trade per published market')
                return dict(schema_version=1,mode=self.mode,app_id=app_id,publication_version=manifest.shortlist_version,
                            source_revision=revision,availability='available',provenance=provenance,metrics=all_metrics)
            if app_id in COMBINED_APPS:
                if file_sha256(path)!=source.artifact_sha256:
                    raise IntegrityFailure("Archived combined artifact hash mismatch")
                validate_artifact(path)
                repository=CombinedRepository(app_id,path)
                metadata=repository.metadata()
                if metadata["sweep_id"]!=source.sweep_id:
                    raise IntegrityFailure("Combined sweep identity mismatch")
                provenance.update(source=metadata["source_kind"],source_timeframe="1d",
                                  recorded_cutoff=metadata["cutoff_utc"].isoformat(),statistical_unit="closed candidate trade")
                all_metrics=[]
                for offset in range(0,len(manifest.parameters),BATCH_SIZE):
                    parameters=manifest.parameters[offset:offset+BATCH_SIZE]
                    placeholders=",".join("?" for _ in parameters)
                    rows=repository.read(f"SELECT parameter_id,parameters,status,closed_count,median_return_pct,mean_return_pct,worst_return_pct FROM parameter_results WHERE parameter_id IN ({placeholders})",[p.key for p in parameters])
                    found={row["parameter_id"]:row for row in rows}
                    for parameter in parameters:
                        row=found.get(parameter.key)
                        if row is None or row["status"]!="evaluated" or CombinedParameter.model_validate_json(row["parameters"])!=parameter:
                            raise IntegrityFailure("Combined parameter identity mismatch")
                        all_metrics.append(dict(parameter=parameter.model_dump(mode="json"),availability="available",
                            completed_count=row["closed_count"],median_return_pct=row["median_return_pct"],
                            average_return_pct=row["mean_return_pct"],minimum_return_pct=row["worst_return_pct"],
                            return_mode="gross",error=None))
                if _marker(path)!=marker:
                    raise IntegrityFailure("Combined artifact changed while reading")
                provenance["availability"]="available"
                return dict(schema_version=1,mode=self.mode,app_id=app_id,publication_version=manifest.shortlist_version,
                            source_revision=revision,availability="available",provenance=provenance,metrics=all_metrics)
            repository = (DipRepository(path, app_id=app_id) if app_id in INTRADAY_APPS
                          else REPOSITORIES[app_id](path))
            with repository.connection() as connection:
                if app_id == "spikescope":
                    repository._require_schema(connection)
                    metadata = repository.metadata(connection)
                elif app_id == "crash-twap":
                    metadata = dict(repository._metadata)
                else:
                    metadata = rows_as_dicts(connection.execute("SELECT * FROM sweep_metadata LIMIT 1"))[0]
                _validate_metadata(app_id, metadata, manifest)
                provenance.update(_source_details(app_id, metadata))
                coverage = _recorded_symbol_coverage(connection, app_id, manifest)
                if coverage is not None:
                    provenance["recorded_coverage"] = {
                        "summary": provenance["recorded_coverage"], "symbols": coverage}
                all_metrics = []
                for offset in range(0, len(manifest.parameters), BATCH_SIZE):
                    all_metrics.extend(_read_batch(connection, repository, app_id,
                                                    manifest.parameters[offset:offset+BATCH_SIZE], metadata))
            if _marker(path) != marker:
                raise IntegrityFailure("research artifact changed during metric read")
            availability = ("integrity_error" if any(item["availability"] == "integrity_error"
                                                   for item in all_metrics) else "available")
            provenance["availability"] = availability
            if availability == "integrity_error":
                provenance["error"] = "one or more published parameters failed metric integrity checks"
            return {"schema_version": 1, "mode": self.mode, "app_id": app_id,
                    "publication_version": manifest.shortlist_version, "source_revision": revision,
                    "availability": availability, "provenance": provenance, "metrics": all_metrics}
        except (ResearchUnavailable, OSError, ValueError, KeyError, IndexError, duckdb.Error) as exc:
            availability = _error_availability(exc)
            provenance.update(availability=availability, error=str(exc)[:500])
            return {"schema_version": 1, "mode": self.mode, "app_id": app_id,
                    "publication_version": manifest.shortlist_version, "source_revision": revision,
                    "availability": availability, "provenance": provenance,
                    "metrics": [_metric(p, availability, str(exc)[:500]) for p in manifest.parameters]}
