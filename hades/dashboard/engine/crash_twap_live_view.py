"""Bounded, read-only projection of frozen Crash TWAP live decisions."""
from __future__ import annotations

import math
from datetime import date, timedelta
from typing import Literal
from urllib.parse import urlencode

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field

from .live_jobs import LiveIndicatorJob
from .live_summary import (CrashTwapCandleDatabaseFreshness, FreshnessState,
                           LiveApplicationSummary)
from .output_contracts import (CrashTwapCandidateEvidence, CrashTwapEventEvidence,
                               CrashTwapLiveEvaluationResult,
                               CrashTwapParameterIdentity)
from .research import ResearchUnavailable


StateFilter = Literal["all", "actionable_buy", "buy", "historical_buy", "no_buy",
                      "unavailable", "not_evaluated"]
ReasonFilter = Literal["all", "triggered", "not_triggered", "stale_input",
                       "missing_input", "evaluation_error"]


class ViewModel(BaseModel):
    model_config = ConfigDict(extra="forbid", allow_inf_nan=False, frozen=True)


class CrashTwapLiveFilters(ViewModel):
    query: str = Field(default="", max_length=80)
    state: StateFilter = "all"
    reason: ReasonFilter = "all"
    benchmark: str = Field(default="", max_length=40, pattern=r"^[A-Z0-9]*$")
    horizon: int | None = Field(default=None, strict=True, ge=1)
    sort: Literal["buy_desc", "benchmark_asc"] = "buy_desc"
    page: int = Field(default=1, strict=True, ge=1)
    page_size: int = Field(default=10, strict=True, ge=1, le=50)
    parameter: str = Field(default="", pattern=r"^(?:|crash-twap-parameter-[0-9a-f]{20})$")
    event: str = Field(default="", pattern=r"^(?:|crash-twap-event-[0-9a-f]{20})$")
    event_page: int = Field(default=1, strict=True, ge=1)
    candidate_page: int = Field(default=1, strict=True, ge=1)

    @classmethod
    def parse(cls, *, q="", state="all", reason="all", benchmark="", horizon="",
              sort="buy_desc", page="1", page_size="10", parameter="", event="",
              event_page="1", candidate_page="1"):
        def integer(value, label, optional=False):
            if optional and value == "":
                return None
            if not isinstance(value, str) or not value.isdecimal() or int(value) < 1:
                raise ValueError(f"{label} must be a positive integer")
            return int(value)
        return cls(query=q.strip(), state=state, reason=reason,
                   benchmark=benchmark.strip().upper(),
                   horizon=integer(horizon, "horizon", True), sort=sort,
                   page=integer(page, "page"), page_size=integer(page_size, "page size"),
                   parameter=parameter, event=event,
                   event_page=integer(event_page, "event page"),
                   candidate_page=integer(candidate_page, "candidate page"))

    def query_items(self, **changes) -> list[tuple[str, str]]:
        values = {"q": self.query, "state": self.state, "reason": self.reason,
                  "benchmark": self.benchmark,
                  "horizon": "" if self.horizon is None else str(self.horizon),
                  "sort": self.sort, "page": str(self.page), "page_size": str(self.page_size),
                  "parameter": self.parameter, "event": self.event,
                  "event_page": str(self.event_page), "candidate_page": str(self.candidate_page)}
        values.update({key: str(value) for key, value in changes.items()})
        return [(key, value) for key, value in values.items()
                if value and value != "all" and not (key in {"page", "event_page", "candidate_page"} and value == "1")
                and not (key == "sort" and value == "buy_desc")]

    def url(self, **changes) -> str:
        query = urlencode(self.query_items(**changes))
        return "/live/crash-twap" + ("?" + query if query else "")


class ParameterCard(ViewModel):
    parameter_id: str
    identity: CrashTwapParameterIdentity
    benchmark_symbol: str
    forward_window_days: int
    crash_window_days: int
    crash_threshold: float
    top_n: int
    retest_window_days: int
    post_signal_candidate_window_days: int
    retest_tolerance: float
    breadth_threshold: float
    delay_days: int
    split_days: int
    altcoin_count: int
    altcoins_preview: list[str]
    altcoins_omitted: int
    state: Literal["BUY", "NO BUY", "UNAVAILABLE", "NOT EVALUATED"]
    actionable: bool
    historical: bool
    reason_code: str | None = None
    reason: str
    target_open_date: date | None = None
    latest_completed_candle_date: date | None = None
    event_count: int = 0
    candidate_count: int = 0
    research_state: Literal["current", "missing", "unavailable"] = "unavailable"
    inspect_href: str


class EventCard(ViewModel):
    event_id: str
    benchmark_symbol: str
    crash_trigger_date: date
    signal_date: date | None
    denominator_count: int
    retested_count: int
    observed_breadth: float | None
    stage: str
    coverage: str
    new_breadth_signal: bool
    explanation: str
    candidate_count: int
    admission_end_date: date | None
    inspect_href: str


class CandidateCard(ViewModel):
    altcoin_symbol: str
    first_retest_date: date
    activation_date: date
    stage: str
    coverage: str
    new_candidate_activation: bool
    scheduled_count: int
    scheduled_start_date: date
    scheduled_end_date: date
    scheduled_slices: list[date]
    scheduled_omitted: int
    observed_slices: list[dict]
    observed_omitted: int
    target_open_date: date | None
    expected_exit_date: date
    explanation: str


class CrashTwapLiveView(ViewModel):
    generated_at: AwareDatetime
    mode: Literal["demo", "real"]
    app_id: Literal["crash-twap"] = "crash-twap"
    application: LiveApplicationSummary
    source: CrashTwapCandleDatabaseFreshness
    active_shortlist_version: str | None
    source_artifact_sha256: str | None
    source_artifact_generated_at: AwareDatetime | None
    replay_start_date: date | None
    current_snapshot: dict | None
    freshness_state: FreshnessState
    total_parameter_count: int
    total_benchmark_count: int
    total_candidate_market_count: int
    actionable_buy_parameter_count: int
    actionable_buy_market_count: int
    raw_buy_parameter_count: int
    no_buy_parameter_count: int
    unavailable_parameter_count: int
    not_evaluated_parameter_count: int
    matching_parameter_count: int
    matching_benchmark_count: int
    page: int
    page_size: int
    pages: int
    parameter_cards: list[ParameterCard]
    shared_scope: dict | None
    decision_policy: dict | None
    selected_parameter: ParameterCard | None
    selected_coverage: list[dict]
    coverage_total: int
    coverage_omitted: int
    event_cards: list[EventCard]
    event_total: int
    event_page: int
    event_pages: int
    selected_event: EventCard | None
    candidate_cards: list[CandidateCard]
    candidate_total: int
    candidate_page: int
    candidate_pages: int
    filters: CrashTwapLiveFilters
    recent_jobs: list[LiveIndicatorJob]
    recent_job_total: int
    research_source_state: Literal["current", "missing", "unavailable"]
    read_error: str | None = None


def _matches(card: ParameterCard, filters: CrashTwapLiveFilters,
             altcoins: list[str]) -> bool:
    state = {"all": True, "actionable_buy": card.actionable, "buy": card.state == "BUY",
             "historical_buy": card.state == "BUY" and card.historical,
             "no_buy": card.state == "NO BUY", "unavailable": card.state == "UNAVAILABLE",
             "not_evaluated": card.state == "NOT EVALUATED"}[filters.state]
    query = filters.query.casefold()
    return (state and (not query or query in card.parameter_id.casefold() or
                       query in card.benchmark_symbol.casefold() or
                       any(query in symbol.casefold() for symbol in altcoins))
            and (filters.reason == "all" or card.reason_code == filters.reason)
            and (not filters.benchmark or card.benchmark_symbol == filters.benchmark)
            and (filters.horizon is None or card.forward_window_days == filters.horizon))


def _card(parameter: CrashTwapParameterIdentity,
          result: CrashTwapLiveEvaluationResult | None, fresh: bool,
          research_state: str, filters: CrashTwapLiveFilters) -> ParameterCard:
    state = result.state if result else "NOT EVALUATED"
    return ParameterCard(
        parameter_id=parameter.parameter_id, identity=parameter,
        benchmark_symbol=parameter.benchmark_symbol,
        forward_window_days=parameter.forward_window_days,
        crash_window_days=parameter.crash_window_days,
        crash_threshold=parameter.crash_threshold,
        top_n=parameter.crash_day_volume_top_n,
        retest_window_days=parameter.retest_window_days,
        post_signal_candidate_window_days=parameter.post_signal_candidate_window_days,
        retest_tolerance=parameter.retest_tolerance,
        breadth_threshold=parameter.breadth_threshold,
        delay_days=parameter.open_entry_delay_days,
        split_days=parameter.open_entry_split_days,
        altcoin_count=len(parameter.altcoins),
        altcoins_preview=parameter.altcoins[:20],
        altcoins_omitted=max(0, len(parameter.altcoins) - 20),
        state=state, actionable=bool(fresh and result and result.state == "BUY"),
        historical=bool(result and not fresh),
        reason_code=result.reason_code if result else None,
        reason=(result.reason if result else
                "No complete snapshot is attached to this published parameter."),
        target_open_date=result.target_open_date if result else None,
        latest_completed_candle_date=result.latest_completed_candle_date if result else None,
        event_count=len(result.events) if result else 0,
        candidate_count=sum(len(event.candidates) for event in result.events) if result else 0,
        research_state=research_state,
        inspect_href=filters.url(parameter=parameter.parameter_id, event="",
                                 event_page=1, candidate_page=1),
    )


def _candidate(candidate: CrashTwapCandidateEvidence) -> CandidateCard:
    scheduled = candidate.scheduled_slices
    shown = scheduled[:30]
    if candidate.target_open_date and candidate.target_open_date not in shown:
        shown = [*shown[:29], candidate.target_open_date]
    return CandidateCard(
        altcoin_symbol=candidate.altcoin_symbol,
        first_retest_date=candidate.first_retest_date,
        activation_date=candidate.activation_date, stage=candidate.stage,
        coverage=candidate.coverage,
        new_candidate_activation=candidate.new_candidate_activation,
        scheduled_count=len(scheduled), scheduled_start_date=scheduled[0],
        scheduled_end_date=scheduled[-1], scheduled_slices=shown,
        scheduled_omitted=len(scheduled) - len(shown),
        observed_slices=[item.model_dump(mode="json") for item in candidate.observed_slices[:30]],
        observed_omitted=max(0, len(candidate.observed_slices) - 30),
        target_open_date=candidate.target_open_date,
        expected_exit_date=candidate.expected_exit_date,
        explanation=candidate.explanation,
    )


class CrashTwapLiveViewService:
    EVENT_PAGE_SIZE = 5
    CANDIDATE_PAGE_SIZE = 10
    EXPORT_LIMIT = 10_000

    def __init__(self, mode, shortlists, live_jobs, live_summary, source_health,
                 repository, clock):
        self.mode, self.shortlists, self.live_jobs = mode, shortlists, live_jobs
        self.live_summary, self.source_health = live_summary, source_health
        self.repository, self.clock = repository, clock

    def view(self, filters: CrashTwapLiveFilters | None = None) -> CrashTwapLiveView:
        filters = filters or CrashTwapLiveFilters()
        application = self.live_summary.application("crash-twap")
        source = CrashTwapCandleDatabaseFreshness.model_validate(
            self.live_summary.candle_database("crash-twap"))
        errors = []
        if not application.provider_available:
            errors.append("Crash TWAP stored state could not be validated.")
        try:
            active = self.shortlists.active()
        except (OSError, ValueError) as exc:
            active = None
            errors.append(f"Active publication could not be read: {exc}"[:1200])
        try:
            stored = self.live_jobs.current_snapshot()
        except (OSError, ValueError) as exc:
            stored = None
            errors.append(f"Current snapshot could not be read: {exc}"[:1200])
        snapshot, pointer = stored if stored else (None, None)
        attach = bool(active and snapshot and snapshot.completion_status == "complete" and
                      snapshot.request.shortlist_version == active.shortlist_version and
                      application.freshness_state in {"fresh", "stale_candle"})
        fresh = bool(attach and application.freshness_state == "fresh")
        by_id = {result.parameter.parameter_id: result for result in snapshot.results} if attach else {}
        present = set()
        research_state = "current"
        if active:
            try:
                present = self.repository.existing_keys([p.parameter_id for p in active.parameters])
                if len(present) != len(active.parameters):
                    research_state = "missing"
            except (ResearchUnavailable, OSError, ValueError) as exc:
                research_state = "unavailable"
                errors.append(f"Current research artifact unavailable: {exc}"[:1200])
        cards = [_card(p, by_id.get(p.parameter_id), fresh,
                       "unavailable" if research_state == "unavailable" else
                       "current" if p.parameter_id in present else "missing", filters)
                 for p in active.parameters] if active else []
        if fresh and (sum(card.actionable for card in cards) !=
                      application.actionable_buy_parameter_count):
            errors.append("Stored BUY counts disagree with the summary; current indicators were withheld.")
            fresh = False
            cards = [_card(p, by_id.get(p.parameter_id), False,
                           "unavailable" if research_state == "unavailable" else
                           "current" if p.parameter_id in present else "missing", filters)
                     for p in active.parameters]
        universe = {p.parameter_id: p.altcoins for p in active.parameters} if active else {}
        matching = [card for card in cards if _matches(card, filters,
                                                       universe[card.parameter_id])]
        if filters.sort == "buy_desc":
            priority = {"BUY": 0, "NO BUY": 1, "UNAVAILABLE": 2, "NOT EVALUATED": 3}
            matching.sort(key=lambda card: (0 if card.actionable else 1,
                                            priority[card.state], card.benchmark_symbol,
                                            card.parameter_id))
        else:
            matching.sort(key=lambda card: (card.benchmark_symbol, card.parameter_id))
        pages = max(1, math.ceil(len(matching) / filters.page_size))
        page = min(filters.page, pages)
        page_cards = matching[(page - 1) * filters.page_size:page * filters.page_size]
        scope_fields = ("altcoins", "exclude_symbols", "allow_overlapping_events",
                        "fill_missing_prices", "return_mode", "basket_notional",
                        "include_activation_date_in_open_entry", "methodology_version",
                        "source_timeframe")
        scopes = [{key: getattr(parameter, key) for key in scope_fields}
                  for parameter in active.parameters] if active else []
        shared_scope = scopes[0] if scopes and all(scope == scopes[0] for scope in scopes) else None
        if filters.parameter and filters.parameter not in {card.parameter_id for card in matching}:
            raise ValueError("selected parameter is outside the filtered active publication")
        selected = next((card for card in matching if card.parameter_id == filters.parameter),
                        page_cards[0] if page_cards else None)
        result = by_id.get(selected.parameter_id) if selected else None
        coverage = []
        coverage_total = 0
        if result:
            ordered = sorted(result.coverage, key=lambda item: (item.status == "complete", item.symbol))
            coverage_total = len(ordered)
            coverage = [item.model_dump(mode="json") for item in ordered[:100]]
        events = sorted(result.events, key=lambda item: (item.crash_trigger_date, item.event_id),
                        reverse=True) if result else []
        event_pages = max(1, math.ceil(len(events) / self.EVENT_PAGE_SIZE))
        event_page = min(filters.event_page, event_pages)
        event_slice = events[(event_page - 1) * self.EVENT_PAGE_SIZE:event_page * self.EVENT_PAGE_SIZE]
        if filters.event and filters.event not in {event.event_id for event in events}:
            raise ValueError("selected event is outside this exact parameter")
        selected_event = next((event for event in events if event.event_id == filters.event),
                              event_slice[0] if event_slice else None)
        event_cards = [self._event_card(item, selected, filters) for item in event_slice]
        selected_event_card = (self._event_card(selected_event, selected, filters)
                               if selected_event else None)
        candidates = sorted(selected_event.candidates, key=lambda item: item.altcoin_symbol) if selected_event else []
        candidate_pages = max(1, math.ceil(len(candidates) / self.CANDIDATE_PAGE_SIZE))
        candidate_page = min(filters.candidate_page, candidate_pages)
        candidate_cards = [_candidate(item) for item in candidates[
            (candidate_page - 1) * self.CANDIDATE_PAGE_SIZE:candidate_page * self.CANDIDATE_PAGE_SIZE]]
        recent, history_total, _, _ = self.live_jobs.recent_jobs()
        current = ({"job_id": pointer["job_id"], "run_id": snapshot.run_id,
                    "shortlist_version": snapshot.shortlist.shortlist_version,
                    "calculated_at": snapshot.calculated_at.isoformat(),
                    "cutoff_date": snapshot.cutoff_date.isoformat(),
                    "completion_status": snapshot.completion_status,
                    "attached": attach,
                    "snapshot_href": f"/api/live/crash-twap/runs/{pointer['job_id']}/snapshot"}
                   if snapshot and pointer else None)
        return CrashTwapLiveView(
            generated_at=self.clock(), mode=self.mode, application=application, source=source,
            active_shortlist_version=active.shortlist_version if active else None,
            source_artifact_sha256=active.source_artifact.artifact_sha256 if active else None,
            source_artifact_generated_at=active.source_artifact.generated_at if active else None,
            replay_start_date=active.replay_start_date if active else None,
            current_snapshot=current, freshness_state=application.freshness_state,
            total_parameter_count=len(cards),
            total_benchmark_count=len({card.benchmark_symbol for card in cards}),
            total_candidate_market_count=len({symbol for p in active.parameters for symbol in p.altcoins}) if active else 0,
            actionable_buy_parameter_count=sum(card.actionable for card in cards),
            actionable_buy_market_count=application.actionable_buy_market_count if fresh else 0,
            raw_buy_parameter_count=sum(card.state == "BUY" for card in cards),
            no_buy_parameter_count=sum(card.state == "NO BUY" for card in cards),
            unavailable_parameter_count=sum(card.state == "UNAVAILABLE" for card in cards),
            not_evaluated_parameter_count=sum(card.state == "NOT EVALUATED" for card in cards),
            matching_parameter_count=len(matching),
            matching_benchmark_count=len({card.benchmark_symbol for card in matching}),
            page=page, page_size=filters.page_size, pages=pages, parameter_cards=page_cards,
            shared_scope=shared_scope,
            decision_policy=active.decision_policy.model_dump(mode="json") if active else None,
            selected_parameter=selected, selected_coverage=coverage,
            coverage_total=coverage_total, coverage_omitted=coverage_total - len(coverage),
            event_cards=event_cards, event_total=len(events), event_page=event_page,
            event_pages=event_pages, selected_event=selected_event_card,
            candidate_cards=candidate_cards, candidate_total=len(candidates),
            candidate_page=candidate_page, candidate_pages=candidate_pages,
            filters=filters, recent_jobs=recent, recent_job_total=history_total,
            research_source_state=research_state,
            read_error=" ".join(errors)[:2000] if errors else None,
        )

    @staticmethod
    def _event_card(event: CrashTwapEventEvidence, parameter: ParameterCard,
                    filters: CrashTwapLiveFilters) -> EventCard:
        return EventCard(
            event_id=event.event_id, benchmark_symbol=event.benchmark_symbol,
            crash_trigger_date=event.crash_trigger_date, signal_date=event.signal_date,
            denominator_count=event.denominator_count,
            retested_count=event.retested_count, observed_breadth=event.observed_breadth,
            stage=event.stage, coverage=event.coverage,
            new_breadth_signal=event.new_breadth_signal,
            explanation=event.explanation, candidate_count=len(event.candidates),
            admission_end_date=(event.signal_date + timedelta(
                days=parameter.post_signal_candidate_window_days)
                if event.signal_date else None),
            inspect_href=filters.url(parameter=parameter.parameter_id, event=event.event_id,
                                     candidate_page=1),
        )

    def export_payload(self, filters: CrashTwapLiveFilters) -> dict:
        # Export all exact filtered identities, independently of the UI page.
        view = self.view(filters.model_copy(update={"page": 1, "page_size": 50,
                                             "parameter": "", "event": ""}))
        active = self.shortlists.active()
        if (active.shortlist_version if active else None) != view.active_shortlist_version:
            raise ValueError("Crash TWAP publication changed during export; reload the view")
        if active is None:
            matching = []
        else:
            snapshot = self.live_jobs.current_snapshot()
            current_job_id = snapshot[1]["job_id"] if snapshot else None
            displayed_job_id = view.current_snapshot["job_id"] if view.current_snapshot else None
            if current_job_id != displayed_job_id:
                raise ValueError("Crash TWAP snapshot changed during export; reload the view")
            attached = bool(snapshot and snapshot[0].completion_status == "complete" and
                            snapshot[0].shortlist.shortlist_version == active.shortlist_version and
                            view.freshness_state in {"fresh", "stale_candle"})
            by_id = {r.parameter.parameter_id: r for r in snapshot[0].results} if attached else {}
            matching = [_card(p, by_id.get(p.parameter_id), view.freshness_state == "fresh",
                              "unavailable", filters) for p in active.parameters]
            universe = {p.parameter_id: p.altcoins for p in active.parameters}
            matching = [card for card in matching if _matches(card, filters,
                                                               universe[card.parameter_id])]
        if filters.sort == "benchmark_asc":
            matching.sort(key=lambda card: (card.benchmark_symbol, card.parameter_id))
        else:
            matching.sort(key=lambda card: (not card.actionable, card.benchmark_symbol, card.parameter_id))
        rows = []
        identities = {parameter.parameter_id: parameter for parameter in active.parameters} if active else {}
        for card in matching[:self.EXPORT_LIMIT]:
            rows.append({
                "parameter_id": card.parameter_id, "benchmark_symbol": card.benchmark_symbol,
                "identity": identities[card.parameter_id].model_dump(mode="json"),
                "forward_window_days": card.forward_window_days,
                "crash_window_days": card.crash_window_days,
                "crash_threshold": card.crash_threshold, "top_n": card.top_n,
                "retest_tolerance": card.retest_tolerance,
                "breadth_threshold": card.breadth_threshold,
                "altcoin_count": card.altcoin_count,
                "state": card.state, "actionable": card.actionable,
                "reason_code": card.reason_code, "reason": card.reason,
                "target_open_date": card.target_open_date.isoformat() if card.target_open_date else None,
                "event_count": card.event_count, "candidate_count": card.candidate_count,
            })
        return {"schema_version": 1, "app_id": "crash-twap", "mode": self.mode,
                "active_shortlist_version": view.active_shortlist_version,
                "generated_at": view.generated_at.isoformat(),
                "filters": {key: value for key, value in filters.query_items()
                            if key in {"q", "state", "reason", "benchmark", "horizon", "sort"}},
                "total_matching_parameters": len(matching), "returned_rows": len(rows),
                "export_limit": self.EXPORT_LIMIT, "truncated": len(matching) > self.EXPORT_LIMIT,
                "pagination_scope": "all matching identities, independent of UI pages",
                "evidence_scope": "summary rows; download an immutable job snapshot for full event and candidate evidence",
                "rows": rows}
