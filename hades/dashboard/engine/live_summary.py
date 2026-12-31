"""Typed, registry-driven Live Trading summary read models.

The summary derives entirely from persisted Phase 4 state.  Providers may read
validated snapshots, but no method in this module submits or executes work.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from typing import Annotated, Callable, Literal

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field

from core.study_catalog import STUDY_CATALOG
from .contracts import Id
from core.combined_twap_identity import METHODOLOGY as COMBINED_METHODOLOGY
from .study_contracts import STUDY_METHODS
from .live_jobs import LiveIndicatorJob, LiveJobStatus
from .output_contracts import (SPIKESCOPE_METHODOLOGY_VERSION,
                               LOW_VOLATILITY_METHODOLOGY_VERSION, Sha256,
                               DIP_METHODOLOGY_VERSION,
                               CRASH_TWAP_METHODOLOGY_VERSION,
                               latest_completed_utc_daily_candle)


SignalState = Literal[
    "buy",
    "buy_with_gaps",
    "short", "short_with_gaps", "mixed",
    "no_buy",
    "no_buy_with_gaps",
    "unavailable",
    "stale",
    "not_evaluated",
    "not_configured",
]
OperationalState = Literal[
    "idle", "pending", "running", "partial", "failed", "cancelled", "interrupted"
]
FreshnessState = Literal[
    "fresh",
    "stale_candle",
    "inactive_version",
    "not_evaluated",
    "not_configured",
    "provider_error",
]
DatabaseFreshnessState = Literal["current", "partial", "stale", "unavailable"]
BoundedText = Annotated[str, Field(min_length=1, max_length=2000)]


class SummaryModel(BaseModel):
    model_config = ConfigDict(extra="forbid", allow_inf_nan=False, frozen=True)
    schema_version: Literal[1] = 1


class LiveRawCounts(SummaryModel):
    short_parameter_count:int=Field(default=0,ge=0)
    short_market_count:int=Field(default=0,ge=0)
    buy_parameter_count: int = Field(ge=0)
    buy_market_count: int = Field(ge=0)
    no_buy_count: int = Field(ge=0)
    unavailable_count: int = Field(ge=0)


class LiveJobSummary(SummaryModel):
    job_id: Id
    status: LiveJobStatus
    requested_at: AwareDatetime
    started_at: AwareDatetime | None = None
    ended_at: AwareDatetime | None = None
    detail: BoundedText | None = None

    @classmethod
    def from_job(cls, job: LiveIndicatorJob) -> "LiveJobSummary":
        return cls(
            job_id=job.job_id,
            status=job.status,
            requested_at=job.requested_at,
            started_at=job.started_at,
            ended_at=job.ended_at,
            detail=job.error or job.not_promoted_reason,
        )


class LiveApplicationSummary(SummaryModel):
    app_id: Id
    display_label: Annotated[str, Field(min_length=1, max_length=100)]
    application_href: Annotated[str, Field(pattern=r"^/live/[a-z0-9-]+$", max_length=200)]
    research_setup_href: Annotated[str, Field(pattern=r"^/research/", max_length=300)]
    refresh_endpoint: Annotated[str, Field(pattern=r"^/api/live/", max_length=300)]
    description: Annotated[str, Field(min_length=1, max_length=500)]
    methodology_version: Annotated[str, Field(min_length=1, max_length=200)]
    active_shortlist_exists: bool
    active_shortlist_version: Sha256 | None = None
    active_shortlist_version_short: Annotated[str, Field(max_length=16)] | None = None
    shortlisted_parameter_count: int = Field(ge=0)
    shortlisted_market_count: int = Field(ge=0)
    signal_state: SignalState
    signal_label: Annotated[str, Field(min_length=1, max_length=100)]
    signal_detail: BoundedText
    operational_state: OperationalState
    operational_label: Annotated[str, Field(min_length=1, max_length=100)]
    actionable_short_parameter_count: int = Field(default=0,ge=0)
    actionable_short_market_count: int = Field(default=0,ge=0)
    actionable_buy_parameter_count: int = Field(ge=0)
    actionable_buy_market_count: int = Field(ge=0)
    raw_historical_counts: LiveRawCounts
    unavailable_parameter_count: int = Field(ge=0)
    calculated_at: AwareDatetime | None = None
    evaluated_completed_candle_date: date | None = None
    expected_completed_candle_date: date
    freshness_state: FreshnessState
    freshness_label: Annotated[str, Field(min_length=1, max_length=100)]
    current_snapshot_job_id: Id | None = None
    active_job: LiveJobSummary | None = None
    latest_attempt: LiveJobSummary | None = None
    latest_attempt_warning: BoundedText | None = None
    can_refresh: bool
    refresh_unavailable_reason: BoundedText | None = None
    attention_required: bool
    provider_available: bool = True


class CandleDatabaseFreshness(SummaryModel):
    timeframe: Literal["1d"] = "1d"
    state: DatabaseFreshnessState
    latest_candle_date: date | None = None
    expected_candle_date: date
    warning_label: Annotated[str, Field(min_length=1, max_length=100)] | None = None
    warning_detail: BoundedText | None = None


class DipCandleDatabaseFreshness(CandleDatabaseFreshness):
    timeframe: Literal["5m"] = "5m"
    source_root: str | None = None
    required_market_count: int | None = Field(default=None, ge=0)
    complete_market_count: int | None = Field(default=None, ge=0)
    partial_market_count: int | None = Field(default=None, ge=0)
    stale_market_count: int | None = Field(default=None, ge=0)
    absent_market_count: int | None = Field(default=None, ge=0)
    symbol_coverage: list[dict[str, str | int | None]] = Field(default_factory=list, max_length=100)
    omitted_symbol_count: int = Field(default=0, ge=0)


class CrashTwapCandleDatabaseFreshness(CandleDatabaseFreshness):
    source_root: str
    required_symbol_count: int = Field(ge=0)
    benchmark_count: int = Field(ge=0)
    altcoin_count: int = Field(ge=0)
    complete_symbol_count: int = Field(ge=0)
    partial_symbol_count: int = Field(ge=0)
    stale_symbol_count: int = Field(ge=0)
    absent_symbol_count: int = Field(ge=0)
    symbol_coverage: list[dict[str, str | int | None]] = Field(default_factory=list, max_length=100)
    omitted_symbol_count: int = Field(default=0, ge=0)


class LiveTradingSummary(SummaryModel):
    generated_at: AwareDatetime
    expected_completed_candle_date: date
    candle_database: CandleDatabaseFreshness
    candle_databases: dict[str, CandleDatabaseFreshness | DipCandleDatabaseFreshness |
                           CrashTwapCandleDatabaseFreshness] = Field(default_factory=dict)
    registered_application_count: int = Field(ge=0)
    configured_application_count: int = Field(ge=0)
    fresh_application_count: int = Field(ge=0)
    buy_application_count: int = Field(ge=0)
    attention_application_count: int = Field(ge=0)
    actionable_short_parameter_count: int = Field(default=0,ge=0)
    actionable_short_market_count: int = Field(default=0,ge=0)
    actionable_buy_parameter_count: int = Field(ge=0)
    actionable_buy_market_count: int = Field(ge=0)
    current_unavailable_parameter_count: int = Field(ge=0)
    headline: Annotated[str, Field(min_length=1, max_length=300)]
    applications: list[LiveApplicationSummary]


@dataclass(frozen=True)
class ProvidedLiveApplication:
    summary: LiveApplicationSummary
    actionable_markets: frozenset[str]


@dataclass(frozen=True)
class LiveApplicationRegistration:
    app_id: str
    display_label: str
    application_href: str
    research_setup_href: str
    refresh_endpoint: str
    description: str
    methodology_version: str
    provider: Callable[[], ProvidedLiveApplication]


def _plural(count: int, singular: str, plural: str | None = None) -> str:
    return singular if count == 1 else (plural or singular + "s")


def _operational(active: LiveJobSummary | None, latest: LiveJobSummary | None):
    if active is not None:
        return active.status, active.status.capitalize()
    if latest and latest.status in {"partial", "failed", "cancelled", "interrupted"}:
        return latest.status, latest.status.capitalize()
    return "idle", "Idle"


def _signal(
    *,
    configured: bool,
    freshness: FreshnessState,
    raw: LiveRawCounts,
    actionable_buy_parameters: int,
    unavailable: int,
    evaluated_date: date | None,
) -> tuple[SignalState, str, str]:
    date_text = evaluated_date.isoformat() if evaluated_date else "no completed candle"
    if not configured:
        historical = (
            f" The previous stored snapshot had {raw.buy_parameter_count} BUY "
            f"{_plural(raw.buy_parameter_count, 'parameter')}, all excluded from current counts."
            if raw.buy_parameter_count
            else ""
        )
        return (
            "not_configured",
            "Not configured",
            "No active shortlist is published. Publish an exact reviewed shortlist before evaluating."
            + historical,
        )
    if freshness == "not_evaluated":
        return (
            "not_evaluated",
            "Not evaluated",
            "An active shortlist exists, but no complete current snapshot has been published.",
        )
    if freshness in {"stale_candle", "inactive_version"}:
        reason = (
            "the completed-candle date is stale"
            if freshness == "stale_candle"
            else "its shortlist version is no longer active"
        )
        if raw.buy_parameter_count:
            detail = (
                f"The previous stored snapshot had {raw.buy_parameter_count} BUY "
                f"{_plural(raw.buy_parameter_count, 'parameter')} for {date_text}, but {reason}; "
                "those historical BUY results are excluded from current counts."
            )
        else:
            detail = f"The stored snapshot for {date_text} is excluded because {reason}."
        return "stale", "Stale · excluded", detail
    if unavailable and unavailable == sum(
        (raw.buy_parameter_count, raw.no_buy_count, raw.unavailable_count)
    ):
        return (
            "unavailable",
            "Unavailable",
            f"All {unavailable} shortlisted {_plural(unavailable, 'parameter')} were unavailable for {date_text}.",
        )
    if actionable_buy_parameters and unavailable:
        return (
            "buy_with_gaps",
            "BUY · availability gaps",
            f"{actionable_buy_parameters} BUY {_plural(actionable_buy_parameters, 'parameter')} for {date_text}; {unavailable} unavailable.",
        )
    if actionable_buy_parameters:
        return (
            "buy",
            "BUY",
            f"{actionable_buy_parameters} BUY {_plural(actionable_buy_parameters, 'parameter')} for completed candle {date_text}.",
        )
    if unavailable:
        return (
            "no_buy_with_gaps",
            "No BUY · availability gaps",
            f"No BUY results for {date_text}; {unavailable} {_plural(unavailable, 'parameter')} unavailable.",
        )
    return "no_buy", "No BUY", f"The completed candle {date_text} was evaluated with no BUY results."


class SpikeScopeSummaryProvider:
    """Adapt the validated Phase 4 status/snapshot API into the summary model."""

    APP_ID = "spikescope"
    LABEL = STUDY_CATALOG[APP_ID].label
    HREF = "/live/spikescope"
    SETUP_HREF = "/research/spikescope/notes"
    REFRESH = "/api/live/spikescope/refresh"
    DESCRIPTION = "Daily first-close-hit indicator evaluated only for the active immutable shortlist."
    METHODOLOGY = SPIKESCOPE_METHODOLOGY_VERSION

    def __init__(self, live_jobs):
        self.live_jobs = live_jobs

    @staticmethod
    def buy_markets(snapshot) -> frozenset[str]:
        return frozenset(result.parameter.symbol for result in snapshot.results
                         if result.state == "BUY")

    def __call__(self) -> ProvidedLiveApplication:
        status = self.live_jobs.status()
        active_data = status["active_job"]
        latest_data = status["latest_attempt"]
        active = (
            LiveJobSummary.from_job(LiveIndicatorJob.model_validate(active_data))
            if active_data
            else None
        )
        latest = (
            LiveJobSummary.from_job(LiveIndicatorJob.model_validate(latest_data))
            if latest_data
            else None
        )
        current = status["current_snapshot"]
        configured = status["active_shortlist_version"] is not None
        if not configured:
            freshness: FreshnessState = "not_configured"
        elif current is None:
            freshness = "not_evaluated"
        else:
            freshness = current["freshness"]["state"]

        raw = LiveRawCounts.model_validate(
            current["raw_counts"]
            if current
            else {
                "buy_parameter_count": 0,
                "buy_market_count": 0,
                "no_buy_count": 0,
                "unavailable_count": 0,
            }
        )
        is_fresh = freshness == "fresh"
        actionable_parameters = (
            int(current["actionable_buy_parameter_count"]) if current and is_fresh else 0
        )
        actionable_market_count = (
            int(current["actionable_buy_market_count"]) if current and is_fresh else 0
        )
        unavailable = raw.unavailable_count if is_fresh else 0
        evaluated_date = (
            date.fromisoformat(current["evaluated_completed_candle_date"])
            if current
            else None
        )
        signal_state, signal_label, signal_detail = _signal(
            configured=configured,
            freshness=freshness,
            raw=raw,
            actionable_buy_parameters=actionable_parameters,
            unavailable=unavailable,
            evaluated_date=evaluated_date,
        )
        operational_state, operational_label = _operational(active, latest)
        latest_warning = None
        if latest and latest.status in {"partial", "failed", "cancelled", "interrupted"}:
            latest_warning = (
                f"Latest refresh {latest.status}: {latest.detail}"
                if latest.detail
                else f"Latest refresh ended {latest.status}."
            )
        elif latest and latest.detail:
            latest_warning = f"Latest refresh was not promoted: {latest.detail}."

        methodology_supported = status.get("active_methodology_supported", True)
        can_refresh = configured and active is None and methodology_supported
        refresh_reason = None
        if not configured:
            refresh_reason = f"Publish and activate a {self.LABEL} shortlist first."
        elif not methodology_supported:
            refresh_reason = "Legacy Spot shortlist is historical only. Review and publish a Futures shortlist before refreshing."
        elif active:
            refresh_reason = f"A {self.LABEL} refresh is already {active.status}."

        markets: frozenset[str] = frozenset()
        if is_fresh and actionable_market_count:
            stored = self.live_jobs.current_snapshot()
            if stored is None:
                raise ValueError("fresh status has no current snapshot")
            snapshot, _ = stored
            markets = self.buy_markets(snapshot)
            if len(markets) != actionable_market_count:
                raise ValueError("summary market identities disagree with Phase 4 status")

        attention = (
            signal_state
            in {
                "buy_with_gaps",
                "no_buy_with_gaps",
                "unavailable",
                "stale",
                "not_evaluated",
                "not_configured",
            }
            or operational_state in {"partial", "failed", "cancelled", "interrupted"}
        )
        summary = LiveApplicationSummary(
            app_id=self.APP_ID,
            display_label=self.LABEL,
            application_href=self.HREF,
            research_setup_href=self.SETUP_HREF,
            refresh_endpoint=self.REFRESH,
            description=self.DESCRIPTION,
            methodology_version=self.METHODOLOGY,
            active_shortlist_exists=configured,
            active_shortlist_version=status["active_shortlist_version"],
            active_shortlist_version_short=(
                status["active_shortlist_version"][:12]
                if status["active_shortlist_version"]
                else None
            ),
            shortlisted_parameter_count=status["active_shortlist_parameter_count"],
            shortlisted_market_count=status["active_shortlist_market_count"],
            signal_state=signal_state,
            signal_label=signal_label,
            signal_detail=signal_detail,
            operational_state=operational_state,
            operational_label=operational_label,
            actionable_buy_parameter_count=actionable_parameters,
            actionable_buy_market_count=actionable_market_count,
            raw_historical_counts=raw,
            unavailable_parameter_count=unavailable,
            calculated_at=(current["calculated_at"] if current else None),
            evaluated_completed_candle_date=evaluated_date,
            expected_completed_candle_date=date.fromisoformat(
                current["expected_completed_candle_date"]
                if current
                else latest_completed_utc_daily_candle(self.live_jobs.store.clock()).isoformat()
            ),
            freshness_state=freshness,
            freshness_label={
                "fresh": "Fresh · active version",
                "stale_candle": "Stale completed candle",
                "inactive_version": "Inactive shortlist version",
                "not_evaluated": "No current evaluation",
                "not_configured": "No active shortlist",
            }[freshness],
            current_snapshot_job_id=current["job_id"] if current else None,
            active_job=active,
            latest_attempt=latest,
            latest_attempt_warning=latest_warning,
            can_refresh=can_refresh,
            refresh_unavailable_reason=refresh_reason,
            attention_required=attention,
        )
        return ProvidedLiveApplication(summary=summary, actionable_markets=markets)


def spikescope_live_registry(live_jobs) -> tuple[LiveApplicationRegistration, ...]:
    return live_application_registry(live_jobs)


class LowVolatilitySummaryProvider(SpikeScopeSummaryProvider):
    APP_ID = "low-volatility"
    LABEL = STUDY_CATALOG[APP_ID].label
    HREF = "/live/low-volatility"
    SETUP_HREF = "/research/low-volatility/notes"
    REFRESH = "/api/live/low-volatility/refresh"
    DESCRIPTION = "Past-only daily volatility percentile indicator for the active immutable shortlist."
    METHODOLOGY = LOW_VOLATILITY_METHODOLOGY_VERSION


class DipSummaryProvider(SpikeScopeSummaryProvider):
    APP_ID = "dip"
    LABEL = STUDY_CATALOG[APP_ID].label
    HREF = "/live/dip"
    SETUP_HREF = "/research/dip/notes"
    REFRESH = "/api/live/dip/refresh"
    DESCRIPTION = "Completed UTC day first-touch indicator for the active immutable Dip shortlist."
    METHODOLOGY = DIP_METHODOLOGY_VERSION


class CrashTwapSummaryProvider(SpikeScopeSummaryProvider):
    APP_ID = "crash-twap"
    LABEL = STUDY_CATALOG[APP_ID].label
    HREF = "/live/crash-twap"
    SETUP_HREF = "/research/crash-twap/notes"
    REFRESH = "/api/live/crash-twap/refresh"
    DESCRIPTION = "Next-open-slice indicator for the active frozen Crash TWAP basket."
    METHODOLOGY = CRASH_TWAP_METHODOLOGY_VERSION

    @staticmethod
    def buy_markets(snapshot) -> frozenset[str]:
        return frozenset(candidate.altcoin_symbol
                         for result in snapshot.results if result.state == "BUY"
                         for event in result.events for candidate in event.candidates
                         if candidate.target_open_date == result.target_open_date)


class CombinedSummaryProvider(SpikeScopeSummaryProvider):
    def __init__(self,service,label):
        super().__init__(service)
        self.APP_ID=service.APP_ID
        self.LABEL=label
        self.HREF="/live/"+self.APP_ID
        self.SETUP_HREF="/research/"+self.APP_ID+"/notes"
        self.REFRESH="/api/live/"+self.APP_ID+"/refresh"
        self.DESCRIPTION="Combined TWAP next-open signals. Short entries are shown separately on the strategy Signals page."
        self.METHODOLOGY=COMBINED_METHODOLOGY[self.APP_ID]

    @staticmethod
    def buy_markets(snapshot):
        from datetime import timedelta
        return frozenset(c.symbol for r in snapshot.results if r.state=="LONG" for e in r.events if e.accepted
                         for c in e.candidates if r.cutoff_date+timedelta(days=1) in c.opens)

    def __call__(self):
        provided=super().__call__()
        snapshot=self.live_jobs.current_snapshot()
        if snapshot and provided.summary.freshness_state=="fresh":
            shorts=sum(r.state=="SHORT" for r in snapshot[0].results)
            if shorts:
                provided=ProvidedLiveApplication(summary=provided.summary.model_copy(update={
                    "signal_state":"mixed" if provided.summary.actionable_buy_parameter_count else "short_with_gaps" if provided.summary.unavailable_parameter_count else "short",
                    "actionable_short_parameter_count":shorts,
                    "actionable_short_market_count":snapshot[0].short_market_count,
                    "signal_label":f"{shorts} SHORT parameter(s)" if not provided.summary.actionable_buy_parameter_count else f"LONG / {shorts} SHORT",
                    "signal_detail":f"{shorts} short entry parameter(s); see strategy Signals for directions."}),
                    actionable_markets=provided.actionable_markets)
        return provided


class StudySummaryProvider(CombinedSummaryProvider):
    def __init__(self, service, label):
        SpikeScopeSummaryProvider.__init__(self, service)
        self.APP_ID, self.LABEL = service.APP_ID, label
        self.HREF = '/live/' + self.APP_ID
        self.SETUP_HREF = '/research/' + self.APP_ID + '/notes'
        self.REFRESH = '/api/live/' + self.APP_ID + '/refresh'
        self.DESCRIPTION = 'Completed-day research signals for the frozen published strategy-market identities; paper simulation only.'
        self.METHODOLOGY = STUDY_METHODS[self.APP_ID]

    @staticmethod
    def buy_markets(snapshot):
        return snapshot.markets('long')


class IntradayCombinedSummaryProvider(DipSummaryProvider):
    APP_ID = 'intraday-dip-spike-combined'
    LABEL = STUDY_CATALOG[APP_ID].label
    HREF = '/live/intraday-dip-spike-combined'
    SETUP_HREF = '/research/intraday-dip-spike-combined/notes'
    REFRESH = '/api/live/intraday-dip-spike-combined/refresh'
    DESCRIPTION = 'Completed UTC day earliest dip or spike first-touch signal with shared inclusive cooldown.'


def live_application_registry(spikescope_jobs, low_volatility_jobs=None,
                              dip_jobs=None, crash_twap_jobs=None, combined_jobs=(), study_jobs=(), intraday_combined_jobs=None):
    providers = [SpikeScopeSummaryProvider(spikescope_jobs)]
    for provider_type, service in (
        (LowVolatilitySummaryProvider, low_volatility_jobs),
        (DipSummaryProvider, dip_jobs),
        (CrashTwapSummaryProvider, crash_twap_jobs),
    ):
        if service is not None:
            providers.append(provider_type(service))
    providers.extend(CombinedSummaryProvider(service, label) for service, label in combined_jobs)
    providers.extend(StudySummaryProvider(service, label) for service, label in study_jobs)
    if intraday_combined_jobs is not None:
        providers.append(IntradayCombinedSummaryProvider(intraday_combined_jobs))

    return tuple(
        LiveApplicationRegistration(
            app_id=provider.APP_ID, display_label=provider.LABEL,
            application_href=provider.HREF, research_setup_href=provider.SETUP_HREF,
            refresh_endpoint=provider.REFRESH, description=provider.DESCRIPTION,
            methodology_version=provider.METHODOLOGY, provider=provider,
        )
        for provider in providers
    )


class LiveSummaryService:
    def __init__(self, registry, clock, candle_repository, candle_repositories=None):
        self.registry = tuple(registry)
        self.clock = clock
        self.candle_repository = candle_repository
        self.candle_repositories = candle_repositories or {"spikescope": candle_repository}

    @property
    def navigation_apps(self) -> dict[str, dict[str, str]]:
        return {
            item.app_id: {"label": item.display_label, "href": item.application_href}
            for item in self.registry
        }

    def _provider_failure(
        self, registration: LiveApplicationRegistration, exc: Exception, expected: date
    ) -> ProvidedLiveApplication:
        detail = str(exc).strip()[:1800] or exc.__class__.__name__
        summary = LiveApplicationSummary(
            app_id=registration.app_id,
            display_label=registration.display_label,
            application_href=registration.application_href,
            research_setup_href=registration.research_setup_href,
            refresh_endpoint=registration.refresh_endpoint,
            description=registration.description,
            methodology_version=registration.methodology_version,
            active_shortlist_exists=False,
            shortlisted_parameter_count=0,
            shortlisted_market_count=0,
            signal_state="unavailable",
            signal_label="Unavailable",
            signal_detail="Stored application state could not be read or validated.",
            operational_state="failed",
            operational_label="Provider failed",
            actionable_buy_parameter_count=0,
            actionable_buy_market_count=0,
            raw_historical_counts=LiveRawCounts(
                buy_parameter_count=0,
                buy_market_count=0,
                no_buy_count=0,
                unavailable_count=0,
            ),
            unavailable_parameter_count=0,
            expected_completed_candle_date=expected,
            freshness_state="provider_error",
            freshness_label="Provider unavailable",
            latest_attempt_warning=f"Summary provider failed: {detail}",
            can_refresh=False,
            refresh_unavailable_reason="Application state is unavailable; refresh is disabled.",
            attention_required=True,
            provider_available=False,
        )
        return ProvidedLiveApplication(summary=summary, actionable_markets=frozenset())

    def _candle_database_freshness(self, expected: date, repository=None) -> CandleDatabaseFreshness:
        repository = repository or self.candle_repository
        if hasattr(repository, "source_health"):
            health = repository.source_health(expected)
            model = (DipCandleDatabaseFreshness if health["timeframe"] == "5m" else
                     CrashTwapCandleDatabaseFreshness)
            return model.model_validate(health)
        try:
            latest = repository.latest_completed_daily_candle_date()
        except Exception:
            return CandleDatabaseFreshness(
                state="unavailable",
                expected_candle_date=expected,
                warning_label="Candle DuckDB freshness unavailable",
                warning_detail=(
                    "The completed 1d candle database could not be read. Verify the "
                    "candle store before relying on live indicator results."
                ),
            )
        if latest is None:
            return CandleDatabaseFreshness(
                state="unavailable",
                expected_candle_date=expected,
                warning_label="Candle DuckDB has no daily data",
                warning_detail=(
                    "The completed 1d candle database contains no candle dates. "
                    "Update the candle store before relying on live indicator results."
                ),
            )
        if latest != expected:
            return CandleDatabaseFreshness(
                state="stale",
                latest_candle_date=latest,
                expected_candle_date=expected,
                warning_label="Candle DuckDB is out of date",
                warning_detail=(
                    f"The latest stored completed 1d candle is {latest.isoformat()}; "
                    f"today's expected completed UTC candle is {expected.isoformat()}. "
                    "Update the candle store before relying on live indicator results."
                ),
            )
        return CandleDatabaseFreshness(
            state="current",
            latest_candle_date=latest,
            expected_candle_date=expected,
        )

    def _provide(self, registration, expected: date) -> ProvidedLiveApplication:
        try:
            item = registration.provider()
            if item.summary.app_id != registration.app_id:
                raise ValueError("provider returned another application identity")
            return item
        except Exception as exc:
            return self._provider_failure(registration, exc, expected)

    def application(self, app_id: str) -> LiveApplicationSummary:
        """Read one application's current state without checking other sources."""
        registration = next((item for item in self.registry if item.app_id == app_id), None)
        if registration is None:
            raise ValueError(f"{app_id} is not registered as a live application")
        expected = latest_completed_utc_daily_candle(self.clock())
        return self._provide(registration, expected).summary

    def candle_database(self, app_id: str) -> CandleDatabaseFreshness:
        """Check only the candle source displayed by the selected application."""
        expected = latest_completed_utc_daily_candle(self.clock())
        return self._candle_database_freshness(expected, self.candle_repositories[app_id])

    def summary(self) -> LiveTradingSummary:
        generated_at = self.clock()
        expected = latest_completed_utc_daily_candle(generated_at)
        candle_database = self._candle_database_freshness(expected)
        # The primary source is also registered for SpikeScope. Reuse checks
        # within this request only; the next read still checks current data.
        checked = {id(self.candle_repository): candle_database}
        candle_databases = {}
        for app_id, repository in self.candle_repositories.items():
            if id(repository) not in checked:
                checked[id(repository)] = self._candle_database_freshness(expected, repository)
            candle_databases[app_id] = checked[id(repository)]
        provided = [self._provide(registration, expected) for registration in self.registry]
        registry_order = {item.app_id: index for index, item in enumerate(self.registry)}
        provided.sort(
            key=lambda item: (
                -int(item.summary.actionable_buy_parameter_count > 0),
                -item.summary.actionable_buy_parameter_count,
                -item.summary.actionable_buy_market_count,
                registry_order.get(item.summary.app_id, len(registry_order)),
            )
        )
        applications = [item.summary for item in provided]
        markets = set().union(*(item.actionable_markets for item in provided)) if provided else set()
        buy_parameters = sum(item.actionable_buy_parameter_count for item in applications)
        buy_apps = sum(item.actionable_buy_parameter_count > 0 for item in applications)
        short_parameters=sum(item.actionable_short_parameter_count for item in applications)
        short_markets=sum(item.actionable_short_market_count for item in applications)
        headline = (
            f"{buy_parameters} BUYs across "
            f"{len(markets)} {_plural(len(markets), 'market')} from "
            f"{buy_apps} {_plural(buy_apps, 'application')}"
        )
        if short_parameters:
            headline += f"; {short_parameters} SHORT parameter(s)"
        return LiveTradingSummary(
            generated_at=generated_at,
            expected_completed_candle_date=expected,
            candle_database=candle_database,
            candle_databases=candle_databases,
            registered_application_count=len(applications),
            configured_application_count=sum(
                item.active_shortlist_exists for item in applications
            ),
            fresh_application_count=sum(
                item.freshness_state == "fresh" for item in applications
            ),
            buy_application_count=buy_apps,
            attention_application_count=sum(item.attention_required for item in applications),
            actionable_short_parameter_count=short_parameters,
            actionable_short_market_count=short_markets,
            actionable_buy_parameter_count=buy_parameters,
            actionable_buy_market_count=len(markets),
            current_unavailable_parameter_count=sum(
                item.unavailable_parameter_count for item in applications
            ),
            headline=headline,
            applications=applications,
        )
