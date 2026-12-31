"""Typed, read-only SpikeScope application projection for Phase 6.

The active published shortlist is the sole market/parameter universe. Stored
snapshot results are attached only when they belong to that exact version;
Phase 4 remains authoritative for snapshot validation and Phase 5 remains
authoritative for application freshness and actionable counts.
"""
from __future__ import annotations

import json
import math
from datetime import date
from typing import Annotated, Literal
from urllib.parse import quote

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, JsonValue

from .contracts import Id
from .live_jobs import DashboardMode, LiveIndicatorJob, LiveJobStatus
from .live_summary import FreshnessState, LiveApplicationSummary, OperationalState
from .output_contracts import (
    CompletionStatus,
    LiveEvaluationResult,
    LiveEvaluationSnapshot,
    MarketSymbol,
    PublishedShortlist,
    ResultReasonCode,
    Sha256,
    SpikeScopeParameterIdentity,
    latest_completed_utc_daily_candle,
)


RawParameterState = Literal["BUY", "NO BUY", "UNAVAILABLE", "NOT EVALUATED"]
MarketSignalState = Literal[
    "buy",
    "buy_with_gaps",
    "no_buy",
    "no_buy_with_gaps",
    "unavailable",
    "stale",
    "not_evaluated",
]
StateFilter = Literal[
    "all",
    "actionable_buy",
    "buy",
    "historical_buy",
    "no_buy",
    "unavailable",
    "not_evaluated",
]
SortOrder = Literal["buy_desc", "shortlist_desc", "unavailable_desc", "symbol_asc"]
BoundedText = Annotated[str, Field(min_length=1, max_length=2000)]


class ViewModel(BaseModel):
    model_config = ConfigDict(extra="forbid", allow_inf_nan=False, frozen=True)
    schema_version: Literal[1] = 1


class SpikeScopeFilters(ViewModel):
    query: Annotated[str, Field(max_length=80)] = ""
    state: StateFilter = "all"
    reason_code: ResultReasonCode | Literal["all"] = "all"
    window_days: int | None = Field(default=None, ge=1)
    target_return_pct: float | None = Field(default=None, gt=0)
    forward_days: int | None = Field(default=None, ge=1)
    sort: SortOrder = "buy_desc"

    @classmethod
    def parse(
        cls,
        *,
        query: str = "",
        state: str = "all",
        reason_code: str = "all",
        window_days: str = "",
        target_return_pct: str = "",
        forward_days: str = "",
        sort: str = "buy_desc",
    ) -> "SpikeScopeFilters":
        query = query.strip()
        if len(query) > 80:
            raise ValueError("market search must be at most 80 characters")

        def positive_int(value: str, label: str) -> int | None:
            if value == "":
                return None
            try:
                parsed = int(value)
            except (TypeError, ValueError) as exc:
                raise ValueError(f"{label} must be a positive integer") from exc
            if parsed < 1:
                raise ValueError(f"{label} must be a positive integer")
            return parsed

        target = None
        if target_return_pct != "":
            try:
                target = float(target_return_pct)
            except (TypeError, ValueError) as exc:
                raise ValueError("target threshold must be a positive number") from exc
            if not math.isfinite(target) or target <= 0:
                raise ValueError("target threshold must be a positive number")
        return cls(
            query=query,
            state=state,
            reason_code=reason_code,
            window_days=positive_int(window_days, "window"),
            target_return_pct=target,
            forward_days=positive_int(forward_days, "forward horizon"),
            sort=sort,
        )

    def query_items(self) -> list[tuple[str, str]]:
        items: list[tuple[str, str]] = []
        values = {
            "q": self.query,
            "state": "" if self.state == "all" else self.state,
            "reason": "" if self.reason_code == "all" else self.reason_code,
            "window": "" if self.window_days is None else str(self.window_days),
            "target": (
                "" if self.target_return_pct is None else f"{self.target_return_pct:g}"
            ),
            "horizon": "" if self.forward_days is None else str(self.forward_days),
            "sort": "" if self.sort == "buy_desc" else self.sort,
        }
        for key, value in values.items():
            if value:
                items.append((key, value))
        return items


class FilterOption(ViewModel):
    value: Annotated[str, Field(min_length=1, max_length=100)]
    label: Annotated[str, Field(min_length=1, max_length=120)]


class SpikeScopeFilterFacets(ViewModel):
    states: list[FilterOption]
    reason_codes: list[FilterOption]
    windows: list[int]
    target_thresholds: list[float]
    forward_horizons: list[int]


class SpikeScopeShortlistMetadata(ViewModel):
    shortlist_version: Sha256
    shortlist_version_short: Annotated[str, Field(min_length=12, max_length=12)]
    methodology_version: Annotated[str, Field(min_length=1, max_length=200)]
    created_at: AwareDatetime
    parameter_count: int = Field(ge=1)
    market_count: int = Field(ge=1)
    source_artifact_sha256: Sha256
    source_artifact_schema_version: int = Field(ge=1)
    source_artifact_generated_at: AwareDatetime


class SpikeScopeSnapshotProvenance(ViewModel):
    job_id: Id
    snapshot_run_id: Id
    shortlist_version: Sha256
    shortlist_version_short: Annotated[str, Field(min_length=12, max_length=12)]
    methodology_version: Annotated[str, Field(min_length=1, max_length=200)]
    completion_status: CompletionStatus
    calculated_at: AwareDatetime
    evaluated_completed_candle_date: date
    expected_completed_candle_date: date
    freshness_state: FreshnessState
    is_active_shortlist_version: bool
    results_attached_to_active_cards: bool
    snapshot_href: Annotated[str, Field(pattern=r"^/api/live/spikescope/runs/")]


class SpikeScopeEvidenceField(ViewModel):
    key: Annotated[str, Field(min_length=1, max_length=100)]
    label: Annotated[str, Field(min_length=1, max_length=160)]
    display_value: Annotated[str, Field(max_length=1000)]
    raw_value: JsonValue


class SpikeScopeParameterView(ViewModel):
    symbol: MarketSymbol
    window_days: int = Field(ge=1)
    target_return_pct: float = Field(gt=0)
    forward_days: int = Field(ge=1)
    token: Annotated[str, Field(min_length=1, max_length=160)]
    # Each token character can occupy four UTF-8 bytes, each encoded as %XX.
    encoded_token: Annotated[str, Field(min_length=1, max_length=160 * 12)]
    detail_href: Annotated[str, Field(pattern=r"^/research/spikescope/detail/")]
    trade_viewer_href: Annotated[
        str, Field(pattern=r"^/research/spikescope/trade-viewer/")
    ]
    raw_state: RawParameterState
    state_label: Annotated[str, Field(min_length=1, max_length=100)]
    actionable: bool
    historical: bool
    reason_code: ResultReasonCode | None = None
    reason: BoundedText
    latest_completed_candle_date: date | None = None
    evidence: dict[str, JsonValue]
    evidence_fields: list[SpikeScopeEvidenceField]
    evidence_json: Annotated[str, Field(max_length=20_000)]
    overlap_detail: BoundedText | None = None
    input_gap_detail: BoundedText | None = None


class SpikeScopeMarketCard(ViewModel):
    symbol: MarketSymbol
    signal_state: MarketSignalState
    signal_label: Annotated[str, Field(min_length=1, max_length=100)]
    operational_state: OperationalState
    operational_label: Annotated[str, Field(min_length=1, max_length=100)]
    freshness_state: FreshnessState
    freshness_label: Annotated[str, Field(min_length=1, max_length=100)]
    actionable_buy_parameter_count: int = Field(ge=0)
    raw_buy_parameter_count: int = Field(ge=0)
    shortlisted_parameter_count: int = Field(ge=1)
    matching_parameter_count: int = Field(ge=1)
    no_buy_parameter_count: int = Field(ge=0)
    unavailable_parameter_count: int = Field(ge=0)
    overlap_suppressed_parameter_count: int = Field(ge=0)
    not_triggered_parameter_count: int = Field(ge=0)
    not_evaluated_parameter_count: int = Field(ge=0)
    evaluated_completed_candle_date: date | None = None
    latest_close: float | None = None
    input_freshness_label: str
    windows: list[int]
    target_thresholds: list[float]
    forward_horizons: list[int]
    parameters: list[SpikeScopeParameterView]


class SpikeScopeRecentJob(ViewModel):
    job_id: Id
    status: LiveJobStatus
    outcome_label: Annotated[str, Field(min_length=1, max_length=120)]
    requested_at: AwareDatetime
    started_at: AwareDatetime | None = None
    ended_at: AwareDatetime | None = None
    duration_seconds: float | None = Field(default=None, ge=0)
    shortlist_version: Sha256
    shortlist_version_short: Annotated[str, Field(min_length=12, max_length=12)]
    snapshot_completion_status: CompletionStatus | None = None
    promoted_as_current: bool
    is_current_snapshot: bool
    not_promoted_reason: BoundedText | None = None
    error: BoundedText | None = None
    snapshot_run_id: Id | None = None
    snapshot_href: Annotated[str, Field(pattern=r"^/api/live/spikescope/runs/")] | None = None


class SpikeScopeJobHistoryPage(ViewModel):
    page: int = Field(ge=1)
    page_size: int = Field(ge=1, le=50)
    total: int = Field(ge=0)
    pages: int = Field(ge=1)
    jobs: list[SpikeScopeRecentJob]


class SpikeScopeLiveView(ViewModel):
    generated_at: AwareDatetime
    mode: DashboardMode
    app_id: Literal["spikescope"] = "spikescope"
    application: LiveApplicationSummary
    active_shortlist: SpikeScopeShortlistMetadata | None = None
    current_snapshot: SpikeScopeSnapshotProvenance | None = None
    freshness_state: FreshnessState
    evaluated_completed_candle_date: date | None = None
    expected_completed_candle_date: date
    total_shortlisted_parameter_count: int = Field(ge=0)
    total_shortlisted_market_count: int = Field(ge=0)
    actionable_buy_parameter_count: int = Field(ge=0)
    actionable_buy_market_count: int = Field(ge=0)
    raw_buy_parameter_count: int = Field(ge=0)
    no_buy_parameter_count: int = Field(ge=0)
    unavailable_parameter_count: int = Field(ge=0)
    overlap_suppressed_parameter_count: int = Field(ge=0)
    not_triggered_parameter_count: int = Field(ge=0)
    not_evaluated_parameter_count: int = Field(ge=0)
    matching_market_count: int = Field(ge=0)
    matching_parameter_count: int = Field(ge=0)
    filters: SpikeScopeFilters
    active_filter_labels: list[str]
    facets: SpikeScopeFilterFacets
    market_cards: list[SpikeScopeMarketCard]
    recent_history: SpikeScopeJobHistoryPage
    read_error: BoundedText | None = None


EVIDENCE_FIELDS: tuple[tuple[str, str, str], ...] = (
    ("latest_close", "Latest completed close", "number"),
    ("target_threshold_pct", "Target threshold", "percent"),
    ("evaluated_trigger_window_count", "Evaluated trigger windows", "integer"),
    ("pending_trigger_window_count", "Pending trigger windows", "integer"),
    ("first_hit_candidate_on_signal_date", "First-hit candidate on signal date", "boolean"),
    ("qualifying_start_window_count", "Qualifying start windows", "integer"),
    ("representative_start_date", "Representative start date", "text"),
    ("representative_start_close", "Representative start close", "number"),
    ("target_price", "Research target price", "number"),
    ("first_hit_close", "First-hit close", "number"),
    ("hit_selected", "First hit selected for this horizon", "boolean"),
    ("expected_forward_date", "Expected forward-observation date", "text"),
    ("forward_return_complete", "Forward return complete", "boolean"),
    ("blocking_selected_hit_date", "Earlier selected hit date", "text"),
    ("blocked_until_date", "Blocked until date", "text"),
    ("required_completed_candle_date", "Required completed candle date", "text"),
    ("available_completed_candles", "Available completed candles", "integer"),
    ("required_completed_candles", "Required completed candles", "integer"),
)
REASON_ORDER = (
    "triggered",
    "overlap_suppressed",
    "not_triggered",
    "missing_input",
    "stale_input",
    "evaluation_error",
)
STATE_OPTIONS = (
    ("actionable_buy", "Actionable BUY"),
    ("buy", "Raw BUY"),
    ("historical_buy", "Historical BUY"),
    ("no_buy", "NO BUY"),
    ("unavailable", "UNAVAILABLE"),
    ("not_evaluated", "Not evaluated"),
)


def _number(value: object) -> str:
    if isinstance(value, bool):
        return "Yes" if value else "No"
    if isinstance(value, int):
        return f"{value:,}"
    if isinstance(value, float):
        return f"{value:,.10g}"
    return str(value)


def _evidence_fields(evidence: dict[str, JsonValue]) -> list[SpikeScopeEvidenceField]:
    fields: list[SpikeScopeEvidenceField] = []
    for key, label, kind in EVIDENCE_FIELDS:
        if key not in evidence:
            continue
        value = evidence[key]
        if kind == "boolean" and isinstance(value, bool):
            display = "Yes" if value else "No"
        elif kind == "percent" and isinstance(value, (int, float)):
            display = f"{_number(value)}%"
        elif kind in {"number", "integer"} and isinstance(value, (int, float)):
            display = _number(value)
        elif isinstance(value, (dict, list)):
            display = json.dumps(value, sort_keys=True, ensure_ascii=False)
        elif value is None:
            display = "Null · explicitly stored"
        else:
            display = str(value)
        fields.append(
            SpikeScopeEvidenceField(
                key=key, label=label, display_value=display, raw_value=value
            )
        )
    known = {key for key, _, _ in EVIDENCE_FIELDS}
    for key in sorted(set(evidence) - known):
        value = evidence[key]
        display = (
            json.dumps(value, sort_keys=True, ensure_ascii=False)
            if isinstance(value, (dict, list))
            else "Null · explicitly stored" if value is None else _number(value)
        )
        fields.append(
            SpikeScopeEvidenceField(
                key=key,
                label=key.replace("_", " ").capitalize(),
                display_value=display,
                raw_value=value,
            )
        )
    return fields


def _token(parameter: SpikeScopeParameterIdentity) -> str:
    return (
        f"{parameter.symbol}|{parameter.window_days}|"
        f"{parameter.target_return_pct:g}|{parameter.forward_days}"
    )


def _parameter_view(
    parameter: SpikeScopeParameterIdentity,
    result: LiveEvaluationResult | None,
    *,
    snapshot_is_fresh: bool,
) -> SpikeScopeParameterView:
    token = _token(parameter)
    encoded = quote(token, safe="")
    if result is None:
        return SpikeScopeParameterView(
            symbol=parameter.symbol,
            window_days=parameter.window_days,
            target_return_pct=parameter.target_return_pct,
            forward_days=parameter.forward_days,
            token=token,
            encoded_token=encoded,
            detail_href=f"/research/spikescope/detail/{encoded}",
            trade_viewer_href=f"/research/spikescope/trade-viewer/{encoded}",
            raw_state="NOT EVALUATED",
            state_label="Not evaluated",
            actionable=False,
            historical=False,
            reason="No complete snapshot has been published for this active shortlist version.",
            evidence={},
            evidence_fields=[],
            evidence_json="{}",
        )
    actionable = snapshot_is_fresh and result.state == "BUY"
    historical = not snapshot_is_fresh
    state_label = {
        "BUY": "BUY · current indicator" if actionable else "BUY · historical / not actionable",
        "NO BUY": "NO BUY" if snapshot_is_fresh else "NO BUY · historical",
        "UNAVAILABLE": "UNAVAILABLE" if snapshot_is_fresh else "UNAVAILABLE · historical",
    }[result.state]
    overlap_detail = None
    if result.reason_code == "overlap_suppressed":
        earlier = result.evidence.get("blocking_selected_hit_date", "not stored")
        until = result.evidence.get("blocked_until_date", "not stored")
        overlap_detail = (
            f"Earlier selected hit: {earlier}. Blocked until: {until}. "
            f"Requested forward horizon: {parameter.forward_days} days."
        )
    input_gap_detail = None
    if result.reason_code in {"missing_input", "stale_input"}:
        parts = []
        if "required_completed_candle_date" in result.evidence:
            parts.append(
                f"Required completed candle: {result.evidence['required_completed_candle_date']}"
            )
        if result.latest_completed_candle_date:
            parts.append(f"Latest available completed candle: {result.latest_completed_candle_date}")
        if "required_completed_candles" in result.evidence:
            parts.append(f"Required history: {result.evidence['required_completed_candles']} candles")
        if "available_completed_candles" in result.evidence:
            parts.append(f"Available history: {result.evidence['available_completed_candles']} candles")
        input_gap_detail = ". ".join(parts) + ("." if parts else "") or None
    return SpikeScopeParameterView(
        symbol=parameter.symbol,
        window_days=parameter.window_days,
        target_return_pct=parameter.target_return_pct,
        forward_days=parameter.forward_days,
        token=token,
        encoded_token=encoded,
        detail_href=f"/research/spikescope/detail/{encoded}",
        trade_viewer_href=f"/research/spikescope/trade-viewer/{encoded}",
        raw_state=result.state,
        state_label=state_label,
        actionable=actionable,
        historical=historical,
        reason_code=result.reason_code,
        reason=result.reason,
        latest_completed_candle_date=result.latest_completed_candle_date,
        evidence=result.evidence,
        evidence_fields=_evidence_fields(result.evidence),
        evidence_json=json.dumps(
            result.evidence, indent=2, sort_keys=True, ensure_ascii=False
        ),
        overlap_detail=overlap_detail,
        input_gap_detail=input_gap_detail,
    )


def _parameter_sort(row: SpikeScopeParameterView) -> tuple:
    if row.actionable:
        rank = 0
    elif row.raw_state == "BUY":
        rank = 1
    elif row.reason_code == "overlap_suppressed":
        rank = 2
    elif row.raw_state == "NO BUY":
        rank = 3
    elif row.raw_state == "UNAVAILABLE":
        rank = 4
    else:
        rank = 5
    return rank, row.window_days, row.target_return_pct, row.forward_days


def _row_matches(row: SpikeScopeParameterView, filters: SpikeScopeFilters) -> bool:
    state_matches = {
        "all": True,
        "actionable_buy": row.actionable,
        "buy": row.raw_state == "BUY",
        "historical_buy": row.raw_state == "BUY" and row.historical,
        "no_buy": row.raw_state == "NO BUY",
        "unavailable": row.raw_state == "UNAVAILABLE",
        "not_evaluated": row.raw_state == "NOT EVALUATED",
    }[filters.state]
    return bool(
        state_matches
        and (filters.reason_code == "all" or row.reason_code == filters.reason_code)
        and (filters.window_days is None or row.window_days == filters.window_days)
        and (
            filters.target_return_pct is None
            or row.target_return_pct == filters.target_return_pct
        )
        and (filters.forward_days is None or row.forward_days == filters.forward_days)
    )


def _market_state(
    rows: list[SpikeScopeParameterView], freshness: FreshnessState
) -> tuple[MarketSignalState, str]:
    if all(row.raw_state == "NOT EVALUATED" for row in rows):
        return "not_evaluated", "Not evaluated"
    if freshness == "stale_candle":
        return "stale", "Stale · historical only"
    buys = sum(row.actionable for row in rows)
    unavailable = sum(row.raw_state == "UNAVAILABLE" for row in rows)
    if buys and unavailable:
        return "buy_with_gaps", "BUY · availability gaps"
    if buys:
        return "buy", "BUY"
    if unavailable == len(rows):
        return "unavailable", "Unavailable"
    if unavailable:
        return "no_buy_with_gaps", "No BUY · availability gaps"
    return "no_buy", "No BUY"


def _latest_close(rows: list[SpikeScopeParameterView]) -> float | None:
    values = set()
    for row in rows:
        value = row.evidence.get("latest_close")
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            return None
        try:
            number = float(value)
        except (OverflowError, ValueError):
            return None
        if not math.isfinite(number) or number < 0:
            return None
        values.add(number)
    return next(iter(values)) if len(values) == 1 else None


def _input_freshness(rows: list[SpikeScopeParameterView]) -> str:
    if all(row.raw_state == "NOT EVALUATED" for row in rows):
        return "Not evaluated"
    if any(row.reason_code in {"missing_input", "stale_input"} for row in rows):
        return "Input gaps · see parameters"
    dates = {row.latest_completed_candle_date for row in rows}
    if dates == {None}:
        return "No completed candle evidence"
    if None in dates:
        return "Missing dates · see parameters"
    return "Same completed candle" if len(dates) == 1 else "Mixed dates · see parameters"


def _job_outcome(job: LiveIndicatorJob) -> str:
    if job.status == "completed" and job.promoted_as_current:
        return "Completed · promoted as current"
    if job.status == "completed":
        return "Completed · not promoted"
    if job.status == "partial" and job.snapshot_path:
        return "Valid partial snapshot · not current"
    if job.status == "failed" and job.snapshot_path:
        return "Valid failed snapshot · not current"
    if job.status == "failed":
        return "Evaluation process failed"
    return job.status.capitalize()


class SpikeScopeLiveViewService:
    def __init__(self, mode, shortlists, live_jobs, live_summary, clock):
        self.mode = mode
        self.shortlists = shortlists
        self.live_jobs = live_jobs
        self.live_summary = live_summary
        self.clock = clock

    def _application(self) -> LiveApplicationSummary:
        return self.live_summary.application("spikescope")

    @staticmethod
    def _shortlist_metadata(
        manifest: PublishedShortlist,
    ) -> SpikeScopeShortlistMetadata:
        return SpikeScopeShortlistMetadata(
            shortlist_version=manifest.shortlist_version,
            shortlist_version_short=manifest.shortlist_version[:12],
            methodology_version=manifest.methodology_version,
            created_at=manifest.created_at,
            parameter_count=len(manifest.parameters),
            market_count=len({parameter.symbol for parameter in manifest.parameters}),
            source_artifact_sha256=manifest.source_artifact.artifact_sha256,
            source_artifact_schema_version=manifest.source_artifact.artifact_schema_version,
            source_artifact_generated_at=manifest.source_artifact.generated_at,
        )

    def history(self, page: int = 1, page_size: int = 10) -> SpikeScopeJobHistoryPage:
        jobs, total, page, pages = self.live_jobs.recent_jobs(page, page_size)
        try:
            current = self.live_jobs.current_snapshot()
            current_job_id = current[1]["job_id"] if current else None
        except (OSError, ValueError):
            current_job_id = None
        return SpikeScopeJobHistoryPage(
            page=page,
            page_size=page_size,
            total=total,
            pages=pages,
            jobs=[
                SpikeScopeRecentJob(
                    job_id=job.job_id,
                    status=job.status,
                    outcome_label=_job_outcome(job),
                    requested_at=job.requested_at,
                    started_at=job.started_at,
                    ended_at=job.ended_at,
                    duration_seconds=job.duration_seconds,
                    shortlist_version=job.shortlist_version,
                    shortlist_version_short=job.shortlist_version[:12],
                    snapshot_completion_status=job.snapshot_completion_status,
                    promoted_as_current=job.promoted_as_current,
                    is_current_snapshot=job.job_id == current_job_id,
                    not_promoted_reason=job.not_promoted_reason,
                    error=job.error,
                    snapshot_run_id=job.snapshot_run_id,
                    snapshot_href=(
                        f"/api/live/spikescope/runs/{job.job_id}/snapshot"
                        if job.snapshot_path
                        else None
                    ),
                )
                for job in jobs
            ],
        )

    def _snapshot_provenance(
        self,
        snapshot: LiveEvaluationSnapshot,
        pointer: dict,
        active: PublishedShortlist | None,
        application: LiveApplicationSummary,
        attach_results: bool,
    ) -> SpikeScopeSnapshotProvenance:
        return SpikeScopeSnapshotProvenance(
            job_id=pointer["job_id"],
            snapshot_run_id=snapshot.run_id,
            shortlist_version=snapshot.request.shortlist_version,
            shortlist_version_short=snapshot.request.shortlist_version[:12],
            methodology_version=snapshot.methodology_version,
            completion_status=snapshot.completion_status,
            calculated_at=snapshot.calculated_at,
            evaluated_completed_candle_date=latest_completed_utc_daily_candle(
                snapshot.calculated_at
            ),
            expected_completed_candle_date=application.expected_completed_candle_date,
            freshness_state=application.freshness_state,
            is_active_shortlist_version=bool(
                active
                and active.shortlist_version == snapshot.request.shortlist_version
            ),
            results_attached_to_active_cards=attach_results,
            snapshot_href=f"/api/live/spikescope/runs/{pointer['job_id']}/snapshot",
        )

    @staticmethod
    def _active_filter_labels(filters: SpikeScopeFilters) -> list[str]:
        labels = []
        if filters.query:
            labels.append(f"Market contains {filters.query}")
        if filters.state != "all":
            labels.append(dict(STATE_OPTIONS)[filters.state])
        if filters.reason_code != "all":
            labels.append(f"Reason: {filters.reason_code}")
        if filters.window_days is not None:
            labels.append(f"Window: {filters.window_days}d")
        if filters.target_return_pct is not None:
            labels.append(f"Target: {filters.target_return_pct:g}%")
        if filters.forward_days is not None:
            labels.append(f"Horizon: {filters.forward_days}d")
        if filters.sort != "buy_desc":
            labels.append(
                {
                    "shortlist_desc": "Sorted by shortlist size",
                    "unavailable_desc": "Sorted by unavailable count",
                    "symbol_asc": "Sorted by symbol",
                }[filters.sort]
            )
        return labels

    def view(self, filters: SpikeScopeFilters | None = None) -> SpikeScopeLiveView:
        filters = filters or SpikeScopeFilters()
        generated_at = self.clock()
        application = self._application()
        errors: list[str] = []
        if not application.provider_available:
            errors.append("SpikeScope stored state could not be read or validated.")

        try:
            active = self.shortlists.active()
        except (OSError, ValueError) as exc:
            active = None
            errors.append(f"Active shortlist could not be read: {str(exc)[:1200]}")

        stored: tuple[LiveEvaluationSnapshot, dict] | None
        try:
            stored = self.live_jobs.current_snapshot()
        except (OSError, ValueError) as exc:
            stored = None
            errors.append(f"Current snapshot could not be read: {str(exc)[:1200]}")

        snapshot = stored[0] if stored else None
        pointer = stored[1] if stored else None
        attach_results = bool(
            active
            and snapshot
            and snapshot.request.shortlist_version == active.shortlist_version
            and application.freshness_state in {"fresh", "stale_candle"}
        )
        result_by_key = (
            {result.parameter.key: result for result in snapshot.results}
            if attach_results and snapshot
            else {}
        )
        snapshot_is_fresh = attach_results and application.freshness_state == "fresh"

        rows_by_symbol: dict[str, list[SpikeScopeParameterView]] = {}
        if active:
            for parameter in active.parameters:
                rows_by_symbol.setdefault(parameter.symbol, []).append(
                    _parameter_view(
                        parameter,
                        result_by_key.get(parameter.key),
                        snapshot_is_fresh=snapshot_is_fresh,
                    )
                )
            for rows in rows_by_symbol.values():
                rows.sort(key=_parameter_sort)

        all_rows = [row for rows in rows_by_symbol.values() for row in rows]
        actionable_parameters = sum(row.actionable for row in all_rows)
        actionable_markets = len(
            {row.symbol for row in all_rows if row.actionable}
        )
        if snapshot_is_fresh and (
            actionable_parameters != application.actionable_buy_parameter_count
            or actionable_markets != application.actionable_buy_market_count
        ):
            errors.append(
                "Current snapshot counts did not agree with the Phase 5 application summary; "
                "active parameter results were withheld."
            )
            rows_by_symbol = {}
            for parameter in active.parameters if active else []:
                rows_by_symbol.setdefault(parameter.symbol, []).append(
                    _parameter_view(parameter, None, snapshot_is_fresh=False)
                )
            for rows in rows_by_symbol.values():
                rows.sort(key=_parameter_sort)
            all_rows = [row for rows in rows_by_symbol.values() for row in rows]
            attach_results = False
            actionable_parameters = 0
            actionable_markets = 0

        cards: list[SpikeScopeMarketCard] = []
        query = filters.query.casefold()
        for symbol, rows in rows_by_symbol.items():
            if query and query not in symbol.casefold():
                continue
            matching_rows = [row for row in rows if _row_matches(row, filters)]
            if not matching_rows:
                continue
            state, label = _market_state(rows, application.freshness_state)
            evaluated_dates = {
                row.latest_completed_candle_date
                for row in rows
            }
            cards.append(
                SpikeScopeMarketCard(
                    symbol=symbol,
                    signal_state=state,
                    signal_label=label,
                    operational_state=application.operational_state,
                    operational_label=application.operational_label,
                    freshness_state=application.freshness_state,
                    freshness_label=application.freshness_label,
                    actionable_buy_parameter_count=sum(row.actionable for row in rows),
                    raw_buy_parameter_count=sum(row.raw_state == "BUY" for row in rows),
                    shortlisted_parameter_count=len(rows),
                    matching_parameter_count=len(matching_rows),
                    no_buy_parameter_count=sum(row.raw_state == "NO BUY" for row in rows),
                    unavailable_parameter_count=sum(
                        row.raw_state == "UNAVAILABLE" for row in rows
                    ),
                    overlap_suppressed_parameter_count=sum(
                        row.reason_code == "overlap_suppressed" for row in rows
                    ),
                    not_triggered_parameter_count=sum(
                        row.reason_code == "not_triggered" for row in rows
                    ),
                    not_evaluated_parameter_count=sum(
                        row.raw_state == "NOT EVALUATED" for row in rows
                    ),
                    evaluated_completed_candle_date=(
                        next(iter(evaluated_dates)) if len(evaluated_dates) == 1 and None not in evaluated_dates else None
                    ),
                    latest_close=_latest_close(rows),
                    input_freshness_label=_input_freshness(rows),
                    windows=sorted({row.window_days for row in rows}),
                    target_thresholds=sorted(
                        {row.target_return_pct for row in rows}
                    ),
                    forward_horizons=sorted({row.forward_days for row in rows}),
                    parameters=matching_rows,
                )
            )
        sort_keys = {
            "buy_desc": lambda card: (
                -card.actionable_buy_parameter_count,
                -card.shortlisted_parameter_count,
                card.symbol,
            ),
            "shortlist_desc": lambda card: (
                -card.shortlisted_parameter_count,
                -card.actionable_buy_parameter_count,
                card.symbol,
            ),
            "unavailable_desc": lambda card: (
                -card.unavailable_parameter_count,
                -card.actionable_buy_parameter_count,
                -card.shortlisted_parameter_count,
                card.symbol,
            ),
            "symbol_asc": lambda card: (card.symbol,),
        }
        cards.sort(key=sort_keys[filters.sort])

        observed_reasons = {
            row.reason_code for row in all_rows if row.reason_code is not None
        }
        facets = SpikeScopeFilterFacets(
            states=[FilterOption(value=value, label=label) for value, label in STATE_OPTIONS],
            reason_codes=[
                FilterOption(value=value, label=value.replace("_", " ").title())
                for value in REASON_ORDER
                if value in observed_reasons
            ],
            windows=sorted({row.window_days for row in all_rows}),
            target_thresholds=sorted({row.target_return_pct for row in all_rows}),
            forward_horizons=sorted({row.forward_days for row in all_rows}),
        )
        provenance = (
            self._snapshot_provenance(
                snapshot, pointer, active, application, attach_results
            )
            if snapshot and pointer
            else None
        )
        return SpikeScopeLiveView(
            generated_at=generated_at,
            mode=self.mode,
            application=application,
            active_shortlist=self._shortlist_metadata(active) if active else None,
            current_snapshot=provenance,
            freshness_state=application.freshness_state,
            evaluated_completed_candle_date=(
                provenance.evaluated_completed_candle_date if provenance else None
            ),
            expected_completed_candle_date=application.expected_completed_candle_date,
            total_shortlisted_parameter_count=len(all_rows),
            total_shortlisted_market_count=len(rows_by_symbol),
            actionable_buy_parameter_count=actionable_parameters,
            actionable_buy_market_count=actionable_markets,
            raw_buy_parameter_count=sum(row.raw_state == "BUY" for row in all_rows),
            no_buy_parameter_count=sum(row.raw_state == "NO BUY" for row in all_rows),
            unavailable_parameter_count=sum(
                row.raw_state == "UNAVAILABLE" for row in all_rows
            ),
            overlap_suppressed_parameter_count=sum(
                row.reason_code == "overlap_suppressed" for row in all_rows
            ),
            not_triggered_parameter_count=sum(
                row.reason_code == "not_triggered" for row in all_rows
            ),
            not_evaluated_parameter_count=sum(
                row.raw_state == "NOT EVALUATED" for row in all_rows
            ),
            matching_market_count=len(cards),
            matching_parameter_count=sum(card.matching_parameter_count for card in cards),
            filters=filters,
            active_filter_labels=self._active_filter_labels(filters),
            facets=facets,
            market_cards=cards,
            recent_history=self.history(),
            read_error=" ".join(errors)[:2000] if errors else None,
        )

    def export_payload(self, filters: SpikeScopeFilters) -> dict:
        view = self.view(filters)
        rows = []
        for market in view.market_cards:
            for parameter in market.parameters:
                rows.append(
                    {
                        "mode": view.mode,
                        "app_id": view.app_id,
                        "active_shortlist_version": (
                            view.active_shortlist.shortlist_version
                            if view.active_shortlist
                            else None
                        ),
                        "methodology_version": (
                            view.active_shortlist.methodology_version
                            if view.active_shortlist
                            else view.application.methodology_version
                        ),
                        "generated_at": view.generated_at.isoformat(),
                        "calculated_at": (
                            view.current_snapshot.calculated_at.isoformat()
                            if view.current_snapshot
                            else None
                        ),
                        "evaluated_completed_candle_date": (
                            parameter.latest_completed_candle_date.isoformat()
                            if parameter.latest_completed_candle_date
                            else None
                        ),
                        "expected_completed_candle_date": view.expected_completed_candle_date.isoformat(),
                        "freshness": view.freshness_state,
                        "symbol": parameter.symbol,
                        "window_days": parameter.window_days,
                        "target_return_pct": parameter.target_return_pct,
                        "forward_days": parameter.forward_days,
                        "raw_state": parameter.raw_state,
                        "actionable": parameter.actionable,
                        "historical": parameter.historical,
                        "reason_code": parameter.reason_code,
                        "reason": parameter.reason,
                        "evidence": parameter.evidence,
                    }
                )
        return {
            "schema_version": 1,
            "mode": view.mode,
            "app_id": view.app_id,
            "active_shortlist_version": (
                view.active_shortlist.shortlist_version if view.active_shortlist else None
            ),
            "methodology_version": (
                view.active_shortlist.methodology_version
                if view.active_shortlist
                else view.application.methodology_version
            ),
            "generated_at": view.generated_at.isoformat(),
            "calculated_at": (
                view.current_snapshot.calculated_at.isoformat()
                if view.current_snapshot
                else None
            ),
            "evaluated_completed_candle_date": (
                view.evaluated_completed_candle_date.isoformat()
                if view.evaluated_completed_candle_date
                else None
            ),
            "expected_completed_candle_date": view.expected_completed_candle_date.isoformat(),
            "freshness": view.freshness_state,
            "filters": dict(filters.query_items()),
            "total_shortlisted_parameters": view.total_shortlisted_parameter_count,
            "matching_parameters": len(rows),
            "rows": rows,
        }
