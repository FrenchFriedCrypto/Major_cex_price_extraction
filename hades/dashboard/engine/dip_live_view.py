"""Read-only Dip live projection of an immutable six-field shortlist."""
from __future__ import annotations

import json
import math
from datetime import date
from decimal import Decimal
from typing import Annotated, Literal
from urllib.parse import quote, urlencode

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, JsonValue

from .contracts import Id
from .dip import DipParameterKey
from .live_jobs import DashboardMode, LiveIndicatorJob
from .live_summary import DipCandleDatabaseFreshness, FreshnessState, LiveApplicationSummary
from .output_contracts import (DipLiveEvaluationResult, DipParameterIdentity,
                               ResultReasonCode, Sha256,
                               latest_completed_utc_daily_candle)
from .research import ResearchUnavailable


StateFilter = Literal["all", "actionable_buy", "buy", "historical_buy",
                      "no_buy", "unavailable", "not_evaluated"]
SortOrder = Literal["buy_desc", "symbol_asc", "unavailable_desc"]
ParameterState = Literal["BUY", "NO BUY", "UNAVAILABLE", "NOT EVALUATED"]
ResearchState = Literal["current", "missing", "unavailable"]


class ViewModel(BaseModel):
    model_config = ConfigDict(extra="forbid", allow_inf_nan=False, frozen=True)
    schema_version: Literal[1] = 1


class DipLiveFilters(ViewModel):
    query: Annotated[str, Field(max_length=80)] = ""
    state: StateFilter = "all"
    reason_code: ResultReasonCode | Literal["all"] = "all"
    analysis: Literal["all", "intraday-drop", "vol-threshold"] = "all"
    threshold_fraction: float | None = Field(default=None, ge=0)
    horizon_days: int | None = Field(default=None, strict=True, ge=1)
    signal_mode: Literal["all", "none", "day-close", "intraday-max"] = "all"
    crossings_only: Literal["all", "none", "true", "false"] = "all"
    sort: SortOrder = "buy_desc"
    page: int = Field(default=1, strict=True, ge=1)
    page_size: int = Field(default=10, strict=True, ge=1, le=50)

    @classmethod
    def parse(cls, *, query="", state="all", reason_code="all", analysis="all",
              threshold_fraction="", horizon_days="", signal_mode="all",
              crossings_only="all", sort="buy_desc", page=1, page_size=10) -> "DipLiveFilters":
        query = query.strip()
        if len(query) > 80:
            raise ValueError("market search must be at most 80 characters")
        threshold = None
        if threshold_fraction != "":
            try:
                threshold = float(threshold_fraction)
            except (TypeError, ValueError) as exc:
                raise ValueError("threshold must be a finite nonnegative fraction") from exc
            if isinstance(threshold_fraction, bool) or not math.isfinite(threshold) or threshold < 0:
                raise ValueError("threshold must be a finite nonnegative fraction")
        horizon = None
        if horizon_days != "":
            try:
                horizon = int(horizon_days)
            except (TypeError, ValueError) as exc:
                raise ValueError("horizon must be a positive integer") from exc
            if isinstance(horizon_days, bool) or str(horizon) != str(horizon_days) or horizon < 1:
                raise ValueError("horizon must be a positive integer")
        return cls(query=query, state=state, reason_code=reason_code,
                   analysis=analysis, threshold_fraction=threshold,
                   horizon_days=horizon, signal_mode=signal_mode,
                   crossings_only=crossings_only, sort=sort, page=page, page_size=page_size)

    def query_items(self, *, include_page=True) -> list[tuple[str, str]]:
        values = {
            "q": self.query, "state": self.state, "reason": self.reason_code,
            "analysis": self.analysis,
            "threshold": "" if self.threshold_fraction is None else repr(self.threshold_fraction),
            "horizon": "" if self.horizon_days is None else str(self.horizon_days),
            "mode": self.signal_mode, "crossings": self.crossings_only,
            "sort": self.sort,
            "page": str(self.page) if include_page and self.page != 1 else "",
            "page_size": str(self.page_size) if include_page and self.page_size != 10 else "",
        }
        return [(key, value) for key, value in values.items() if value and value != "all"
                and not (key == "sort" and value == "buy_desc")]


class EvidenceField(ViewModel):
    key: str
    label: str
    value: str


class DipParameterView(ViewModel):
    symbol: str
    analysis: Literal["intraday-drop", "vol-threshold"]
    threshold_fraction: float
    threshold_percent: str
    horizon_days: int
    signal_mode: Literal["day-close", "intraday-max"] | None
    crossings_only: bool | None
    token: str
    results_href: str | None = None
    detail_href: str | None = None
    trade_viewer_href: str | None = None
    research_state: ResearchState
    raw_state: ParameterState
    state_label: str
    actionable: bool
    historical: bool
    reason_code: ResultReasonCode | None = None
    reason: str
    latest_completed_candle_date: date | None = None
    evidence: dict[str, JsonValue] = Field(default_factory=dict)
    evidence_fields: list[EvidenceField] = Field(default_factory=list)
    evidence_json: str = "{}"
    selection_status: str | None = None
    first_touch_bar_open_utc: str | None = None
    historical_threshold_entry_price: float | None = None
    blocker_event_date: str | None = None
    blocked_through_date: str | None = None


class DipMarketCard(ViewModel):
    symbol: str
    parameters: list[DipParameterView]
    shortlisted_parameter_count: int = Field(ge=1)
    matching_parameter_count: int = Field(ge=1)
    actionable_buy_parameter_count: int = Field(ge=0)
    raw_buy_parameter_count: int = Field(ge=0)
    no_buy_parameter_count: int = Field(ge=0)
    unavailable_parameter_count: int = Field(ge=0)
    not_evaluated_parameter_count: int = Field(ge=0)
    source_state: Literal["current", "partial", "stale", "absent", "unknown"]
    source_observed_bars: int | None = Field(default=None, ge=0)
    source_last_open_time: str | None = None
    common_evidence: dict[str, JsonValue] = Field(default_factory=dict)


class DipShortlistMetadata(ViewModel):
    shortlist_version: Sha256
    methodology_version: str
    created_at: AwareDatetime
    parameter_count: int = Field(ge=1)
    market_count: int = Field(ge=1)
    source_artifact_sha256: Sha256
    source_artifact_schema_version: int = Field(ge=1)
    source_artifact_generated_at: AwareDatetime


class DipSnapshotProvenance(ViewModel):
    job_id: Id
    run_id: Id
    shortlist_version: Sha256
    methodology_version: str
    calculated_at: AwareDatetime
    evaluated_completed_candle_date: date
    expected_completed_candle_date: date
    freshness_state: FreshnessState
    attached_to_active_parameters: bool
    snapshot_href: str


class DipLiveView(ViewModel):
    generated_at: AwareDatetime
    mode: DashboardMode
    app_id: Literal["dip"] = "dip"
    application: LiveApplicationSummary
    source: DipCandleDatabaseFreshness
    active_shortlist: DipShortlistMetadata | None = None
    current_snapshot: DipSnapshotProvenance | None = None
    freshness_state: FreshnessState
    expected_completed_candle_date: date
    evaluated_completed_candle_date: date | None = None
    research_source_state: ResearchState = "current"
    research_source_error: str | None = None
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
    page_size: int = Field(ge=1, le=50)
    pages: int = Field(ge=1)
    filters: DipLiveFilters
    active_filter_labels: list[str]
    market_cards: list[DipMarketCard]
    recent_jobs: list[LiveIndicatorJob]
    recent_job_total: int = Field(ge=0)
    read_error: str | None = None


EVIDENCE_LABELS = (
    ("evaluated_day", "Evaluated completed UTC day"),
    ("source_timeframe", "Source timeframe"),
    ("source_cutoff_utc", "5m source cutoff (UTC)"),
    ("required_day_bars", "Required aligned 5m bars"),
    ("observed_day_bars", "Observed 5m bars"),
    ("complete_day_count", "Complete UTC days in history"),
    ("day_open", "Completed-day open"), ("day_high", "Completed-day high"),
    ("day_low", "Completed-day low"), ("day_close", "Completed-day close"),
    ("daily_volatility_fraction", "Completed-day volatility fraction"),
    ("prior_raw_state", "Prior raw condition"),
    ("raw_threshold_above", "Volatility above threshold"),
    ("raw_condition", "Raw candidate condition"),
    ("selection_status", "Historical selection status"),
    ("first_touch_bar_open_utc", "Historical first-touch 5m bar open (UTC)"),
    ("first_touch_low", "Historical first-touch bar low"),
    ("historical_threshold_entry_price", "Historical threshold entry level"),
    ("expected_forward_date", "Historical forward date"),
    ("event_outcome_status", "Historical outcome status"),
    ("blocker_event_id", "Blocking selected event ID"),
    ("blocker_event_date", "Blocking selected event date"),
    ("blocked_through_date", "Blocked through date"),
)


def _display(value: JsonValue) -> str:
    if value is None:
        return "Unavailable"
    if isinstance(value, bool):
        return "True" if value else "False"
    if isinstance(value, (dict, list)):
        return json.dumps(value, ensure_ascii=False, sort_keys=True)
    return str(value)


def _parameter_view(parameter: DipParameterIdentity,
                    result: DipLiveEvaluationResult | None, fresh: bool,
                    research_state: ResearchState) -> DipParameterView:
    token = parameter.to_key().token
    href = quote(token, safe="")
    results_query = urlencode({
        "symbols": parameter.symbol, "analyses": parameter.analysis,
        "thresholds": repr(parameter.threshold_fraction),
        "horizons": str(parameter.horizon_days),
        "modes": parameter.signal_mode or "",
        "crossings": ("none" if parameter.crossings_only is None else
                      "true" if parameter.crossings_only else "false"),
    })
    evidence = result.evidence if result else {}
    fields = [EvidenceField(key=key, label=label, value=_display(evidence[key]))
              for key, label in EVIDENCE_LABELS if key in evidence]
    known = {key for key, _ in EVIDENCE_LABELS}
    fields.extend(EvidenceField(key=key, label=key.replace("_", " ").capitalize(),
                                value=_display(evidence[key]))
                  for key in sorted(set(evidence) - known))
    raw_state: ParameterState = result.state if result else "NOT EVALUATED"
    actionable = bool(fresh and result and result.state == "BUY")
    historical = bool(result and not fresh)
    label = ("BUY · selected completed-day event" if actionable else
             "BUY · historical only" if raw_state == "BUY" else
             f"{raw_state} · historical" if historical else
             raw_state.title() if raw_state == "NOT EVALUATED" else raw_state)
    return DipParameterView(
        symbol=parameter.symbol, analysis=parameter.analysis,
        threshold_fraction=parameter.threshold_fraction,
        threshold_percent=str(Decimal(repr(parameter.threshold_fraction)) * 100),
        horizon_days=parameter.horizon_days, signal_mode=parameter.signal_mode,
        crossings_only=parameter.crossings_only, token=token,
        results_href=(f"/research/dip/results?{results_query}"
                      if research_state == "current" else None),
        detail_href=(f"/research/dip/detail/{href}" if research_state == "current" else None),
        trade_viewer_href=(f"/research/dip/trade-viewer/{href}"
                           if research_state == "current" else None),
        research_state=research_state, raw_state=raw_state, state_label=label,
        actionable=actionable, historical=historical,
        reason_code=result.reason_code if result else None,
        reason=(result.reason if result else
                "No complete evaluation is attached to this active shortlist version."),
        latest_completed_candle_date=(result.latest_completed_candle_date if result else None),
        evidence=evidence, evidence_fields=fields,
        evidence_json=json.dumps(evidence, ensure_ascii=False, indent=2, sort_keys=True),
        selection_status=(str(evidence["selection_status"])
                          if evidence.get("selection_status") is not None else None),
        first_touch_bar_open_utc=(str(evidence["first_touch_bar_open_utc"])
                                  if evidence.get("first_touch_bar_open_utc") is not None else None),
        historical_threshold_entry_price=(
            float(evidence["historical_threshold_entry_price"])
            if isinstance(evidence.get("historical_threshold_entry_price"), (int, float))
            and not isinstance(evidence.get("historical_threshold_entry_price"), bool) else None),
        blocker_event_date=(str(evidence["blocker_event_date"])
                            if evidence.get("blocker_event_date") is not None else None),
        blocked_through_date=(str(evidence["blocked_through_date"])
                              if evidence.get("blocked_through_date") is not None else None),
    )


def _matches(row: DipParameterView, filters: DipLiveFilters) -> bool:
    state = {
        "all": True, "actionable_buy": row.actionable, "buy": row.raw_state == "BUY",
        "historical_buy": row.raw_state == "BUY" and row.historical,
        "no_buy": row.raw_state == "NO BUY", "unavailable": row.raw_state == "UNAVAILABLE",
        "not_evaluated": row.raw_state == "NOT EVALUATED",
    }[filters.state]
    return (state and (filters.reason_code == "all" or row.reason_code == filters.reason_code)
            and (filters.analysis == "all" or row.analysis == filters.analysis)
            and (filters.threshold_fraction is None or
                 row.threshold_fraction == filters.threshold_fraction)
            and (filters.horizon_days is None or row.horizon_days == filters.horizon_days)
            and (filters.signal_mode == "all" or
                 (row.signal_mode or "none") == filters.signal_mode)
            and (filters.crossings_only == "all" or
                 ("none" if row.crossings_only is None else
                  "true" if row.crossings_only else "false") == filters.crossings_only))


def _row_sort(row: DipParameterView):
    rank = (0 if row.actionable else 1 if row.raw_state == "BUY" else
            2 if row.reason_code == "overlap_suppressed" else
            3 if row.raw_state == "NO BUY" else
            4 if row.raw_state == "UNAVAILABLE" else 5)
    return (rank, row.analysis, row.threshold_fraction, row.horizon_days,
            row.signal_mode or "", str(row.crossings_only))


class DipLiveViewService:
    def __init__(self, mode, shortlists, live_jobs, live_summary, repository, clock):
        self.mode, self.shortlists, self.live_jobs = mode, shortlists, live_jobs
        self.live_summary, self.repository, self.clock = live_summary, repository, clock

    def history(self, page=1, page_size=10):
        return self.live_jobs.recent_jobs(page, page_size)

    def view(self, filters: DipLiveFilters | None = None, *, paginate=True) -> DipLiveView:
        filters = filters or DipLiveFilters()
        application = self.live_summary.application("dip")
        source = self.live_summary.candle_database("dip")
        errors = []
        if not application.provider_available:
            errors.append("Dip stored state could not be read or validated.")
        try:
            active = self.shortlists.active()
        except (OSError, ValueError) as exc:
            active = None
            errors.append(f"Active Dip shortlist could not be read: {str(exc)[:1200]}")
        try:
            stored = self.live_jobs.current_snapshot()
        except (OSError, ValueError) as exc:
            stored = None
            errors.append(f"Current Dip snapshot could not be read: {str(exc)[:1200]}")
        snapshot, pointer = stored if stored else (None, None)
        attach = bool(application.provider_available and active and snapshot and
                      snapshot.request.shortlist_version == active.shortlist_version and
                      application.freshness_state in {"fresh", "stale_candle"})
        fresh = bool(attach and application.freshness_state == "fresh")
        by_key = {result.parameter.key: result for result in snapshot.results} if attach else {}
        research_state: ResearchState = "current"
        research_error = None
        present: set[str] = set()
        if active:
            try:
                present = self.repository.existing_keys(
                    [DipParameterKey(*parameter.key) for parameter in active.parameters],
                    with_hash=False)
                if len(present) != len(active.parameters):
                    research_state = "missing"
            except (ResearchUnavailable, OSError, ValueError) as exc:
                research_state = "unavailable"
                research_error = str(exc)[:1200]
        rows_by_symbol: dict[str, list[DipParameterView]] = {}
        if active:
            for parameter in active.parameters:
                token = parameter.to_key().token
                row_state: ResearchState = ("unavailable" if research_state == "unavailable"
                                            else "current" if token in present else "missing")
                rows_by_symbol.setdefault(parameter.symbol, []).append(
                    _parameter_view(parameter, by_key.get(parameter.key), fresh, row_state))
        all_rows = [row for rows in rows_by_symbol.values() for row in rows]
        buy_parameters = sum(row.actionable for row in all_rows)
        buy_markets = len({row.symbol for row in all_rows if row.actionable})
        if fresh and (buy_parameters != application.actionable_buy_parameter_count or
                      buy_markets != application.actionable_buy_market_count):
            errors.append("Current Dip result counts disagree with the summary; "
                          "active-version results were withheld.")
            for symbol, rows in rows_by_symbol.items():
                rows_by_symbol[symbol] = [
                    _parameter_view(parameter, None, False, row.research_state)
                    for parameter, row in zip((item for item in active.parameters
                                               if item.symbol == symbol), rows)]
            all_rows = [row for rows in rows_by_symbol.values() for row in rows]
            attach, fresh, buy_parameters, buy_markets = False, False, 0, 0
        coverage = {row["symbol"]: row for row in source.symbol_coverage}
        cards = []
        for symbol, rows in rows_by_symbol.items():
            if filters.query.casefold() not in symbol.casefold():
                continue
            matching = [row for row in rows if _matches(row, filters)]
            if not matching:
                continue
            if filters.sort == "buy_desc":
                matching.sort(key=_row_sort)
            else:
                matching.sort(key=lambda row: (row.analysis, row.threshold_fraction,
                                               row.horizon_days, row.signal_mode or "",
                                               str(row.crossings_only)))
            source_row = coverage.get(symbol)
            coverage_accounted = (source.required_market_count is not None and
                                  source.required_market_count > 0 and
                                  sum((source.complete_market_count or 0,
                                       source.partial_market_count or 0,
                                       source.stale_market_count or 0,
                                       source.absent_market_count or 0)) ==
                                  source.required_market_count)
            source_state = (source_row["state"] if source_row else
                            "current" if source.state == "current" or
                            (coverage_accounted and source.omitted_symbol_count == 0)
                            else "unknown")
            cards.append(DipMarketCard(
                symbol=symbol, parameters=matching,
                shortlisted_parameter_count=len(rows), matching_parameter_count=len(matching),
                actionable_buy_parameter_count=sum(row.actionable for row in rows),
                raw_buy_parameter_count=sum(row.raw_state == "BUY" for row in rows),
                no_buy_parameter_count=sum(row.raw_state == "NO BUY" for row in rows),
                unavailable_parameter_count=sum(row.raw_state == "UNAVAILABLE" for row in rows),
                not_evaluated_parameter_count=sum(row.raw_state == "NOT EVALUATED" for row in rows),
                source_state=source_state,
                source_observed_bars=(int(source_row["observed_bars"]) if source_row else
                                      288 if source_state == "current" else None),
                source_last_open_time=(str(source_row["last_open_time"])
                                       if source_row and source_row["last_open_time"] else None),
                common_evidence={key: rows[0].evidence[key]
                                 for key in ("evaluated_day", "day_open", "day_high",
                                             "day_low", "day_close", "required_day_bars",
                                             "observed_day_bars")
                                 if rows and key in rows[0].evidence
                                 and rows[0].evidence[key] is not None
                                 and all(key in row.evidence and
                                         row.evidence[key] == rows[0].evidence[key]
                                         for row in rows)},
            ))
        if filters.sort == "buy_desc":
            cards.sort(key=lambda card: (-card.actionable_buy_parameter_count,
                                         -card.raw_buy_parameter_count, card.symbol))
        elif filters.sort == "unavailable_desc":
            cards.sort(key=lambda card: (-card.unavailable_parameter_count, card.symbol))
        else:
            cards.sort(key=lambda card: card.symbol)
        pages = max(1, math.ceil(len(cards) / filters.page_size))
        page = min(filters.page, pages)
        visible_cards = cards[(page - 1) * filters.page_size:page * filters.page_size] if paginate else cards
        labels = []
        if filters.query:
            labels.append(f"Symbol contains {filters.query}")
        for name, value in (("State", filters.state), ("Reason", filters.reason_code),
                            ("Analysis", filters.analysis), ("Mode", filters.signal_mode),
                            ("Crossings", filters.crossings_only)):
            if value != "all":
                labels.append(f"{name}: {value}")
        if filters.threshold_fraction is not None:
            labels.append(f"Threshold fraction: {filters.threshold_fraction!r}")
        if filters.horizon_days is not None:
            labels.append(f"Horizon: {filters.horizon_days}d")
        history, total, _, _ = self.history()
        provenance = None
        if snapshot and pointer:
            provenance = DipSnapshotProvenance(
                job_id=pointer["job_id"], run_id=snapshot.run_id,
                shortlist_version=snapshot.request.shortlist_version,
                methodology_version=snapshot.methodology_version,
                calculated_at=snapshot.calculated_at,
                evaluated_completed_candle_date=latest_completed_utc_daily_candle(snapshot.calculated_at),
                expected_completed_candle_date=application.expected_completed_candle_date,
                freshness_state=application.freshness_state,
                attached_to_active_parameters=attach,
                snapshot_href=f"/api/live/dip/runs/{pointer['job_id']}/snapshot",
            )
        return DipLiveView(
            generated_at=self.clock(), mode=self.mode, application=application, source=source,
            active_shortlist=(DipShortlistMetadata(
                shortlist_version=active.shortlist_version,
                methodology_version=active.methodology_version,
                created_at=active.created_at, parameter_count=len(active.parameters),
                market_count=len(rows_by_symbol),
                source_artifact_sha256=active.source_artifact.artifact_sha256,
                source_artifact_schema_version=active.source_artifact.artifact_schema_version,
                source_artifact_generated_at=active.source_artifact.generated_at,
            ) if active else None),
            current_snapshot=provenance, freshness_state=application.freshness_state,
            expected_completed_candle_date=application.expected_completed_candle_date,
            evaluated_completed_candle_date=(provenance.evaluated_completed_candle_date
                                              if provenance else None),
            research_source_state=research_state, research_source_error=research_error,
            total_shortlisted_parameter_count=len(all_rows),
            total_shortlisted_market_count=len(rows_by_symbol),
            actionable_buy_parameter_count=buy_parameters,
            actionable_buy_market_count=buy_markets,
            raw_buy_parameter_count=sum(row.raw_state == "BUY" for row in all_rows),
            no_buy_parameter_count=sum(row.raw_state == "NO BUY" for row in all_rows),
            unavailable_parameter_count=sum(row.raw_state == "UNAVAILABLE" for row in all_rows),
            not_evaluated_parameter_count=sum(row.raw_state == "NOT EVALUATED" for row in all_rows),
            matching_parameter_count=sum(card.matching_parameter_count for card in cards),
            matching_market_count=len(cards), filters=filters, active_filter_labels=labels,
            page=page, page_size=filters.page_size, pages=pages,
            market_cards=visible_cards, recent_jobs=history, recent_job_total=total,
            read_error=" ".join(errors)[:2000] if errors else None,
        )

    def export_payload(self, filters: DipLiveFilters) -> dict:
        view = self.view(filters, paginate=False)
        rows = []
        for card in view.market_cards:
            for row in card.parameters:
                rows.append({
                    "mode": view.mode, "app_id": "dip", "symbol": row.symbol,
                    "analysis": row.analysis, "threshold_fraction": row.threshold_fraction,
                    "threshold_percent": row.threshold_percent,
                    "horizon_days": row.horizon_days, "signal_mode": row.signal_mode,
                    "crossings_only": row.crossings_only, "parameter_token": row.token,
                    "active_shortlist_version": (view.active_shortlist.shortlist_version
                                                 if view.active_shortlist else None),
                    "methodology_version": (view.active_shortlist.methodology_version
                                            if view.active_shortlist else view.application.methodology_version),
                    "source_artifact_sha256": (view.active_shortlist.source_artifact_sha256
                                               if view.active_shortlist else None),
                    "source_artifact_generated_at": (
                        view.active_shortlist.source_artifact_generated_at.isoformat()
                        if view.active_shortlist else None),
                    "snapshot_job_id": (view.current_snapshot.job_id if view.current_snapshot else None),
                    "snapshot_run_id": (view.current_snapshot.run_id if view.current_snapshot else None),
                    "snapshot_shortlist_version": (view.current_snapshot.shortlist_version
                                                   if view.current_snapshot else None),
                    "snapshot_attached_to_active": (view.current_snapshot.attached_to_active_parameters
                                                    if view.current_snapshot else False),
                    "generated_at": view.generated_at.isoformat(),
                    "calculated_at": (view.current_snapshot.calculated_at.isoformat()
                                      if view.current_snapshot else None),
                    "expected_completed_candle_date": view.expected_completed_candle_date.isoformat(),
                    "evaluated_completed_candle_date": (
                        row.latest_completed_candle_date.isoformat()
                        if row.latest_completed_candle_date else None),
                    "freshness": view.freshness_state,
                    "source_timeframe": view.source.timeframe,
                    "source_state": card.source_state,
                    "source_observed_bars": card.source_observed_bars,
                    "research_state": row.research_state,
                    "raw_state": row.raw_state, "actionable": row.actionable,
                    "historical": row.historical, "reason_code": row.reason_code,
                    "reason": row.reason, "evidence": row.evidence,
                })
        limit = 10_000
        returned = rows[:limit]
        return {
            "schema_version": 1, "mode": view.mode, "app_id": "dip",
            "active_shortlist_version": (view.active_shortlist.shortlist_version
                                         if view.active_shortlist else None),
            "methodology_version": view.application.methodology_version,
            "generated_at": view.generated_at.isoformat(),
            "filters": dict(filters.query_items(include_page=False)),
            "total_shortlisted_parameters": view.total_shortlisted_parameter_count,
            "total_matching_parameters": len(rows), "returned_rows": len(returned),
            "export_limit": limit, "truncated": len(rows) > limit,
            "rows": returned,
        }
