"""Read-only Low Volatility live projection over an immutable published shortlist."""
from __future__ import annotations

import json
import math
from datetime import date
from typing import Annotated, Literal
from urllib.parse import quote

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, JsonValue

from .contracts import Id
from .live_jobs import DashboardMode, LiveJobStatus
from .live_summary import (CandleDatabaseFreshness, FreshnessState,
                           LiveApplicationSummary)
from .low_volatility import LowVolatilityParameterKey
from .output_contracts import (CompletionStatus, LowVolatilityLiveEvaluationResult,
                               LowVolatilityParameterIdentity, ResultReasonCode,
                               Sha256, latest_completed_utc_daily_candle)
from .research import ResearchUnavailable

StateFilter = Literal["all", "actionable_buy", "buy", "historical_buy", "no_buy",
                      "unavailable", "not_evaluated"]
SortOrder = Literal["buy_desc", "symbol_asc", "window_asc", "unavailable_desc"]
ParameterState = Literal["BUY", "NO BUY", "UNAVAILABLE", "NOT EVALUATED"]
ResearchState = Literal["current", "missing", "unavailable"]


class ViewModel(BaseModel):
    model_config = ConfigDict(extra="forbid", allow_inf_nan=False, frozen=True)
    schema_version: Literal[1] = 1


class LowVolatilityFilters(ViewModel):
    query: Annotated[str, Field(max_length=80)] = ""
    state: StateFilter = "all"
    reason_code: ResultReasonCode | Literal["all"] = "all"
    volatility_window_days: int | None = Field(default=None, ge=2)
    minimum_prior_history_windows: int | None = Field(default=None, ge=1)
    percentile_threshold_pct: float | None = Field(default=None, ge=0, le=100)
    forward_horizon_days: int | None = Field(default=None, ge=1)
    sort: SortOrder = "buy_desc"
    page: int = Field(default=1, ge=1)
    page_size: int = Field(default=50, ge=1, le=100)

    @classmethod
    def parse(cls, *, query="", state="all", reason_code="all", window="", prior="",
              percentile="", horizon="", sort="buy_desc", page="1", page_size="50"):
        query = query.strip()
        if len(query) > 80:
            raise ValueError("market search must be at most 80 characters")

        def integer(value, label, minimum):
            if value == "":
                return None
            try:
                number = int(value)
            except (TypeError, ValueError) as exc:
                raise ValueError(f"{label} must be an integer at least {minimum}") from exc
            if str(number) != str(value) or number < minimum:
                raise ValueError(f"{label} must be an integer at least {minimum}")
            return number

        threshold = None
        if percentile != "":
            try:
                threshold = float(percentile)
            except (TypeError, ValueError) as exc:
                raise ValueError("percentile threshold must be a finite number in [0, 100]") from exc
            if not math.isfinite(threshold) or not 0 <= threshold <= 100:
                raise ValueError("percentile threshold must be a finite number in [0, 100]")
        return cls(query=query, state=state, reason_code=reason_code,
                   volatility_window_days=integer(window, "volatility window", 2),
                   minimum_prior_history_windows=integer(prior, "minimum prior history", 1),
                   percentile_threshold_pct=threshold,
                   forward_horizon_days=integer(horizon, "forward horizon", 1),
                   sort=sort, page=integer(page, "page", 1),
                   page_size=integer(page_size, "page size", 1))

    def query_items(self, *, include_page=True) -> list[tuple[str, str]]:
        values = {
            "q": self.query,
            "state": "" if self.state == "all" else self.state,
            "reason": "" if self.reason_code == "all" else self.reason_code,
            "window": "" if self.volatility_window_days is None else str(self.volatility_window_days),
            "prior": "" if self.minimum_prior_history_windows is None else str(self.minimum_prior_history_windows),
            "percentile": "" if self.percentile_threshold_pct is None else str(self.percentile_threshold_pct),
            "horizon": "" if self.forward_horizon_days is None else str(self.forward_horizon_days),
            "sort": "" if self.sort == "buy_desc" else self.sort,
            "page": str(self.page) if include_page and self.page != 1 else "",
            "page_size": str(self.page_size) if self.page_size != 50 else "",
        }
        return [(key, value) for key, value in values.items() if value]


class EvidenceField(ViewModel):
    key: str
    label: str
    display_value: str


class ParameterView(ViewModel):
    symbol: str
    volatility_window_days: int
    minimum_prior_history_windows: int
    percentile_threshold_pct: float
    forward_horizon_days: int
    token: str
    detail_href: str | None
    research_state: ResearchState
    raw_state: ParameterState
    state_label: str
    actionable: bool
    historical: bool
    reason_code: ResultReasonCode | None = None
    reason: str
    latest_completed_candle_date: date | None = None
    evidence: dict[str, JsonValue]
    evidence_fields: list[EvidenceField]
    evidence_json: str
    overlap_detail: str | None = None


class ShortlistMetadata(ViewModel):
    shortlist_version: Sha256
    methodology_version: str
    created_at: AwareDatetime
    parameter_count: int
    market_count: int
    source_artifact_sha256: Sha256
    source_artifact_schema_version: int
    source_artifact_generated_at: AwareDatetime


class SnapshotProvenance(ViewModel):
    job_id: Id
    snapshot_run_id: Id
    shortlist_version: Sha256
    methodology_version: str
    completion_status: CompletionStatus
    calculated_at: AwareDatetime
    evaluated_completed_candle_date: date
    expected_completed_candle_date: date
    freshness_state: FreshnessState
    is_active_shortlist_version: bool
    results_attached_to_active_rows: bool
    snapshot_href: str


class RecentJob(ViewModel):
    job_id: Id
    status: LiveJobStatus
    requested_at: AwareDatetime
    started_at: AwareDatetime | None = None
    ended_at: AwareDatetime | None = None
    duration_seconds: float | None = None
    shortlist_version: Sha256
    snapshot_completion_status: CompletionStatus | None = None
    promoted_as_current: bool
    is_current_snapshot: bool
    not_promoted_reason: str | None = None
    error: str | None = None
    snapshot_run_id: Id | None = None
    snapshot_href: str | None = None


class JobHistoryPage(ViewModel):
    page: int = Field(ge=1)
    page_size: int = Field(ge=1, le=50)
    total: int = Field(ge=0)
    pages: int = Field(ge=1)
    jobs: list[RecentJob]


class LowVolatilityLiveView(ViewModel):
    generated_at: AwareDatetime
    mode: DashboardMode
    app_id: Literal["low-volatility"] = "low-volatility"
    application: LiveApplicationSummary
    futures_source: CandleDatabaseFreshness
    active_shortlist: ShortlistMetadata | None = None
    current_snapshot: SnapshotProvenance | None = None
    freshness_state: FreshnessState
    research_source_state: ResearchState
    research_source_error: str | None = None
    expected_completed_candle_date: date
    evaluated_completed_candle_date: date | None = None
    total_shortlisted_parameter_count: int = Field(ge=0)
    total_shortlisted_market_count: int = Field(ge=0)
    actionable_buy_parameter_count: int = Field(ge=0)
    actionable_buy_market_count: int = Field(ge=0)
    raw_buy_parameter_count: int = Field(ge=0)
    no_buy_parameter_count: int = Field(ge=0)
    unavailable_parameter_count: int = Field(ge=0)
    not_evaluated_parameter_count: int = Field(ge=0)
    matching_parameter_count: int = Field(ge=0)
    matching_market_count: int = Field(ge=0)
    page: int = Field(ge=1)
    page_size: int = Field(ge=1, le=100)
    pages: int = Field(ge=1)
    filters: LowVolatilityFilters
    rows: list[ParameterView]
    recent_history: JobHistoryPage
    read_error: str | None = None


EVIDENCE_LABELS = (
    ("required_completed_candle_date", "Required completed UTC candle"),
    ("evaluated_candle_date", "Evaluated candle date"),
    ("evaluated_close_usdt", "Evaluated close · USDT"),
    ("annualized_realized_volatility_pct", "Current annualized realized volatility %"),
    ("volatility_window_start", "Volatility window starts"),
    ("volatility_window_end", "Volatility window ends"),
    ("valid_return_count", "Valid daily returns"),
    ("ranked_history_start", "Expanding history starts"),
    ("ranked_history_end", "Expanding history ends"),
    ("ranked_day_count", "Ranked history days"),
    ("prior_volatility_windows", "Prior volatility windows ranked"),
    ("minimum_prior_history_windows", "Required minimum prior history windows"),
    ("percentile_numerator", "Prior windows at or below current volatility"),
    ("volatility_history_percentile_pct", "Expanding-history percentile rank %"),
    ("percentile_threshold_pct", "Threshold %"),
    ("prior_median_volatility_pct", "Prior median volatility %"),
    ("volatility_vs_prior_median_pct", "Current vs prior median %"),
    ("volatility_vs_prior_median_unavailable_reason", "Prior median ratio unavailable reason"),
    ("raw_condition_met", "Raw low-volatility condition met"),
    ("selected_for_horizon", "Selected for this forward horizon"),
    ("overlap_suppressed", "Overlap suppressed"),
    ("blocking_selected_date", "Blocking selected event date"),
    ("blocked_until_date", "Blocked until date"),
    ("expected_exit_date", "Expected forward observation date"),
)
REASONS = ("triggered", "overlap_suppressed", "not_triggered", "missing_input",
           "stale_input", "evaluation_error")


def _display(value: JsonValue) -> str:
    if isinstance(value, bool):
        return "Yes" if value else "No"
    if value is None:
        return "Undefined / unavailable"
    if isinstance(value, float):
        return f"{value:,.10g}"
    if isinstance(value, (dict, list)):
        return json.dumps(value, sort_keys=True, ensure_ascii=False)
    return str(value)


def _evidence_fields(evidence: dict[str, JsonValue]) -> list[EvidenceField]:
    fields = [EvidenceField(key=key, label=label, display_value=_display(evidence[key]))
              for key, label in EVIDENCE_LABELS if key in evidence]
    known = {key for key, _ in EVIDENCE_LABELS}
    fields.extend(EvidenceField(key=key, label=key.replace("_", " ").capitalize(),
                                display_value=_display(evidence[key]))
                  for key in sorted(set(evidence) - known))
    return fields


def _parameter_view(parameter: LowVolatilityParameterIdentity,
                    result: LowVolatilityLiveEvaluationResult | None,
                    fresh: bool, research_state: ResearchState) -> ParameterView:
    token = LowVolatilityParameterKey(*parameter.key).token
    shared = dict(symbol=parameter.symbol,
                  volatility_window_days=parameter.volatility_window_days,
                  minimum_prior_history_windows=parameter.minimum_prior_history_windows,
                  percentile_threshold_pct=parameter.percentile_threshold_pct,
                  forward_horizon_days=parameter.forward_horizon_days,
                  token=token, research_state=research_state,
                  detail_href=(f"/research/low-volatility/detail/{quote(token, safe='')}"
                               if research_state == "current" else None))
    if result is None:
        return ParameterView(**shared, raw_state="NOT EVALUATED", state_label="Not evaluated",
                             actionable=False, historical=False,
                             reason="No complete evaluation is attached to this active shortlist version.",
                             evidence={}, evidence_fields=[], evidence_json="{}")
    actionable = fresh and result.state == "BUY"
    label = ("BUY · current indicator" if actionable else "BUY · historical / not actionable") if result.state == "BUY" else (
        result.state if fresh else f"{result.state} · historical")
    evidence = result.evidence
    overlap = None
    if result.reason_code == "overlap_suppressed":
        overlap = (f"Selected event {evidence.get('blocking_selected_date') or 'unknown'} "
                   f"blocks selection through {evidence.get('blocked_until_date') or 'unknown'}.")
    return ParameterView(**shared, raw_state=result.state, state_label=label,
                         actionable=actionable, historical=not fresh,
                         reason_code=result.reason_code, reason=result.reason,
                         latest_completed_candle_date=result.latest_completed_candle_date,
                         evidence=evidence, evidence_fields=_evidence_fields(evidence),
                         evidence_json=json.dumps(evidence, indent=2, sort_keys=True,
                                                  ensure_ascii=False), overlap_detail=overlap)


def _matches(row: ParameterView, filters: LowVolatilityFilters) -> bool:
    states = {"all": True, "actionable_buy": row.actionable,
              "buy": row.raw_state == "BUY",
              "historical_buy": row.raw_state == "BUY" and row.historical,
              "no_buy": row.raw_state == "NO BUY",
              "unavailable": row.raw_state == "UNAVAILABLE",
              "not_evaluated": row.raw_state == "NOT EVALUATED"}
    return (states[filters.state]
            and filters.query.casefold() in row.symbol.casefold()
            and (filters.reason_code == "all" or row.reason_code == filters.reason_code)
            and (filters.volatility_window_days is None or
                 row.volatility_window_days == filters.volatility_window_days)
            and (filters.minimum_prior_history_windows is None or
                 row.minimum_prior_history_windows == filters.minimum_prior_history_windows)
            and (filters.percentile_threshold_pct is None or
                 row.percentile_threshold_pct == filters.percentile_threshold_pct)
            and (filters.forward_horizon_days is None or
                 row.forward_horizon_days == filters.forward_horizon_days))


class LowVolatilityLiveViewService:
    def __init__(self, mode, shortlists, live_jobs, live_summary, repository, clock):
        self.mode, self.shortlists, self.live_jobs = mode, shortlists, live_jobs
        self.live_summary, self.repository, self.clock = live_summary, repository, clock

    def history(self, page=1, page_size=10) -> JobHistoryPage:
        jobs, total, page, pages = self.live_jobs.recent_jobs(page, page_size)
        try:
            current = self.live_jobs.current_snapshot()
            current_job_id = current[1]["job_id"] if current else None
        except (OSError, ValueError):
            current_job_id = None
        return JobHistoryPage(page=page, page_size=page_size, total=total, pages=pages,
                              jobs=[RecentJob(
                                  job_id=job.job_id, status=job.status,
                                  requested_at=job.requested_at,
                                  started_at=job.started_at, ended_at=job.ended_at,
                                  duration_seconds=job.duration_seconds,
                                  shortlist_version=job.shortlist_version,
                                  snapshot_completion_status=job.snapshot_completion_status,
                                  promoted_as_current=job.promoted_as_current,
                                  is_current_snapshot=job.job_id == current_job_id,
                                  not_promoted_reason=job.not_promoted_reason,
                                  error=job.error, snapshot_run_id=job.snapshot_run_id,
                                  snapshot_href=(f"/api/live/low-volatility/runs/{job.job_id}/snapshot"
                                                 if job.snapshot_path else None),
                              ) for job in jobs])

    def view(self, filters: LowVolatilityFilters | None = None, *, paginate=True) -> LowVolatilityLiveView:
        filters = filters or LowVolatilityFilters()
        application = self.live_summary.application("low-volatility")
        futures = self.live_summary.candle_database("low-volatility")
        errors = []
        if not application.provider_available:
            errors.append("Low Volatility stored state could not be read or validated.")
        try:
            active = self.shortlists.active()
        except (OSError, ValueError) as exc:
            active = None
            errors.append(f"Active shortlist could not be read: {str(exc)[:1200]}")
        try:
            stored = self.live_jobs.current_snapshot()
        except (OSError, ValueError) as exc:
            stored = None
            errors.append(f"Current snapshot could not be read: {str(exc)[:1200]}")
        snapshot, pointer = stored if stored else (None, None)
        attach = bool(active and snapshot and
                      snapshot.request.shortlist_version == active.shortlist_version and
                      application.freshness_state in {"fresh", "stale_candle"})
        fresh = bool(attach and application.freshness_state == "fresh")
        by_key = {result.parameter.key: result for result in snapshot.results} if attach else {}

        research_state: ResearchState = "current"
        research_error = None
        present = set()
        if active:
            try:
                keys = [LowVolatilityParameterKey(*item.key) for item in active.parameters]
                with self.repository.stable_artifact():
                    if self.repository.metadata()["methodology_version"] != active.methodology_version:
                        raise ResearchUnavailable("Published shortlist and current research artifact use different market methodologies.")
                    present = self.repository.existing_keys(keys, with_hash=False)
                if len(present) != len(keys):
                    research_state = "missing"
            except (ResearchUnavailable, OSError, ValueError) as exc:
                research_state = "unavailable"
                research_error = str(exc)[:1200]
        rows = []
        if active:
            rows = [_parameter_view(parameter, by_key.get(parameter.key), fresh,
                                    ("unavailable" if research_state == "unavailable" else
                                     "current" if LowVolatilityParameterKey(*parameter.key).token in present
                                     else "missing")) for parameter in active.parameters]
        buy_parameters = sum(row.actionable for row in rows)
        buy_markets = len({row.symbol for row in rows if row.actionable})
        if fresh and (buy_parameters != application.actionable_buy_parameter_count or
                      buy_markets != application.actionable_buy_market_count):
            errors.append("Current result counts disagree with the application summary; "
                          "active parameter results were withheld.")
            rows = [_parameter_view(parameter, None, False,
                                    "unavailable" if research_state == "unavailable" else
                                    "current" if LowVolatilityParameterKey(*parameter.key).token in present
                                    else "missing") for parameter in active.parameters]
            attach, fresh, buy_parameters, buy_markets = False, False, 0, 0
        matching = [row for row in rows if _matches(row, filters)]
        if filters.sort == "buy_desc":
            matching.sort(key=lambda row: (not row.actionable, row.raw_state != "BUY",
                                           row.raw_state == "UNAVAILABLE", row.symbol,
                                           row.volatility_window_days,
                                           row.minimum_prior_history_windows,
                                           row.percentile_threshold_pct,
                                           row.forward_horizon_days))
        elif filters.sort == "unavailable_desc":
            matching.sort(key=lambda row: (row.raw_state != "UNAVAILABLE", row.symbol,
                                           row.volatility_window_days, row.token))
        elif filters.sort == "window_asc":
            matching.sort(key=lambda row: (row.volatility_window_days,
                                           row.minimum_prior_history_windows,
                                           row.percentile_threshold_pct,
                                           row.forward_horizon_days, row.symbol))
        else:
            matching.sort(key=lambda row: (row.symbol, row.volatility_window_days,
                                           row.minimum_prior_history_windows,
                                           row.percentile_threshold_pct,
                                           row.forward_horizon_days))
        pages = max(1, (len(matching) + filters.page_size - 1) // filters.page_size)
        page_rows = (matching[(filters.page - 1) * filters.page_size:
                              filters.page * filters.page_size] if paginate else matching)
        provenance = None
        if snapshot and pointer:
            provenance = SnapshotProvenance(
                job_id=pointer["job_id"], snapshot_run_id=snapshot.run_id,
                shortlist_version=snapshot.request.shortlist_version,
                methodology_version=snapshot.methodology_version,
                completion_status=snapshot.completion_status,
                calculated_at=snapshot.calculated_at,
                evaluated_completed_candle_date=latest_completed_utc_daily_candle(snapshot.calculated_at),
                expected_completed_candle_date=application.expected_completed_candle_date,
                freshness_state=application.freshness_state,
                is_active_shortlist_version=bool(active and
                    active.shortlist_version == snapshot.request.shortlist_version),
                results_attached_to_active_rows=attach,
                snapshot_href=f"/api/live/low-volatility/runs/{pointer['job_id']}/snapshot",
            )
        return LowVolatilityLiveView(
            generated_at=self.clock(), mode=self.mode, application=application,
            futures_source=futures,
            active_shortlist=(ShortlistMetadata(
                shortlist_version=active.shortlist_version,
                methodology_version=active.methodology_version,
                created_at=active.created_at, parameter_count=len(active.parameters),
                market_count=len({item.symbol for item in active.parameters}),
                source_artifact_sha256=active.source_artifact.artifact_sha256,
                source_artifact_schema_version=active.source_artifact.artifact_schema_version,
                source_artifact_generated_at=active.source_artifact.generated_at,
            ) if active else None),
            current_snapshot=provenance, freshness_state=application.freshness_state,
            research_source_state=research_state, research_source_error=research_error,
            expected_completed_candle_date=application.expected_completed_candle_date,
            evaluated_completed_candle_date=(provenance.evaluated_completed_candle_date
                                              if provenance else None),
            total_shortlisted_parameter_count=len(rows),
            total_shortlisted_market_count=len({row.symbol for row in rows}),
            actionable_buy_parameter_count=buy_parameters,
            actionable_buy_market_count=buy_markets,
            raw_buy_parameter_count=sum(row.raw_state == "BUY" for row in rows),
            no_buy_parameter_count=sum(row.raw_state == "NO BUY" for row in rows),
            unavailable_parameter_count=sum(row.raw_state == "UNAVAILABLE" for row in rows),
            not_evaluated_parameter_count=sum(row.raw_state == "NOT EVALUATED" for row in rows),
            matching_parameter_count=len(matching),
            matching_market_count=len({row.symbol for row in matching}),
            page=filters.page, page_size=filters.page_size, pages=pages,
            filters=filters, rows=page_rows, recent_history=self.history(),
            read_error=" ".join(errors)[:2000] if errors else None,
        )

    def export_payload(self, filters: LowVolatilityFilters) -> dict:
        view = self.view(filters, paginate=False)
        rows = []
        for row in view.rows:
            rows.append({
                "mode": view.mode, "app_id": view.app_id,
                "active_shortlist_version": (view.active_shortlist.shortlist_version
                                             if view.active_shortlist else None),
                "active_shortlist_published_at": (view.active_shortlist.created_at.isoformat()
                                                  if view.active_shortlist else None),
                "methodology_version": (view.active_shortlist.methodology_version
                                        if view.active_shortlist else view.application.methodology_version),
                "source_artifact_sha256": (view.active_shortlist.source_artifact_sha256
                                           if view.active_shortlist else None),
                "source_artifact_schema_version": (view.active_shortlist.source_artifact_schema_version
                                                   if view.active_shortlist else None),
                "source_artifact_generated_at": (view.active_shortlist.source_artifact_generated_at.isoformat()
                                                 if view.active_shortlist else None),
                "snapshot_job_id": (view.current_snapshot.job_id if view.current_snapshot else None),
                "snapshot_run_id": (view.current_snapshot.snapshot_run_id
                                    if view.current_snapshot else None),
                "snapshot_shortlist_version": (view.current_snapshot.shortlist_version
                                               if view.current_snapshot else None),
                "snapshot_attached_to_active_rows": (view.current_snapshot.results_attached_to_active_rows
                                                     if view.current_snapshot else False),
                "generated_at": view.generated_at.isoformat(),
                "calculated_at": (view.current_snapshot.calculated_at.isoformat()
                                  if view.current_snapshot else None),
                "expected_completed_candle_date": view.expected_completed_candle_date.isoformat(),
                "evaluated_completed_candle_date": (row.latest_completed_candle_date.isoformat()
                                                    if row.latest_completed_candle_date else None),
                "freshness": view.freshness_state, "futures_source_state": view.futures_source.state,
                "futures_source_latest_candle_date": (view.futures_source.latest_candle_date.isoformat()
                                                   if view.futures_source.latest_candle_date else None),
                "symbol": row.symbol, "volatility_window_days": row.volatility_window_days,
                "minimum_prior_history_windows": row.minimum_prior_history_windows,
                "percentile_threshold_pct": row.percentile_threshold_pct,
                "forward_horizon_days": row.forward_horizon_days,
                "parameter_token": row.token, "research_state": row.research_state,
                "raw_state": row.raw_state, "actionable": row.actionable,
                "historical": row.historical, "reason_code": row.reason_code,
                "reason": row.reason, "evidence": row.evidence,
            })
        return {"schema_version": 2, "mode": view.mode, "app_id": view.app_id,
                "export_scope": "all exact parameters matching the filters; page is ignored",
                "active_shortlist_version": (view.active_shortlist.shortlist_version
                                             if view.active_shortlist else None),
                "generated_at": view.generated_at.isoformat(),
                "freshness": view.freshness_state, "futures_source_state": view.futures_source.state,
                "filters": dict(filters.query_items(include_page=False)),
                "total_shortlisted_parameters": view.total_shortlisted_parameter_count,
                "matching_parameters": len(rows), "rows": rows}
