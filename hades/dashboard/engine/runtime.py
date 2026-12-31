"""Assemble one mode-scoped set of dashboard services under its Store's ownership."""

from collections.abc import Callable, Mapping, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass
import logging
from logging.handlers import RotatingFileHandler
from pathlib import Path
from uuid import uuid4

from core.combined_twap_identity import APPS as COMBINED_APPS
from core.study_catalog import EXACT_ID_STUDIES, LIVE_STUDIES, STUDY_CATALOG

from .combined_twap_routes import CombinedRepository
from .crash_twap import CrashTwapRepository
from .crash_twap_live_view import CrashTwapLiveViewService
from .crash_twap_source_health import CrashTwapSourceHealth
from .db import Store
from .demo import seed
from .dip import DipRepository
from .dip_live_view import DipLiveViewService
from .dip_source_health import DipSourceHealth
from .historical_performance import HistoricalPerformanceService
from .jobs import Coordinator
from .live_jobs import LiveIndicatorJobs
from .live_summary import LiveApplicationRegistration, LiveSummaryService, live_application_registry
from .low_volatility import LowVolatilityRepository
from .low_volatility_live_view import LowVolatilityLiveViewService
from .market_updater import MarketUpdater
from .research import ResearchRepository
from .research_studies import StudyRepository
from .runtime_sources import resolve_candles
from .shortlists import ShortlistManifestStore
from .simulation import Simulation
from .simulation_reads import SimulationReads
from .spikescope_live_view import SpikeScopeLiveViewService
from .tracker import TrackerEditor, TrackerFlow, TrackerOverview, TrackerSettings

INTRADAY_COMBINED = "intraday-dip-spike-combined"
INTRADAY_VARIANTS = ("intraday-spike", INTRADAY_COMBINED)


@dataclass(frozen=True)
class RuntimeSettings:
    research_paths: Mapping[str, str | Path | None]
    candle_paths: Mapping[str, str | Path | None]
    command_builders: Mapping[str, Callable | None]
    live_timeout: float
    live_summary_registry: Sequence[LiveApplicationRegistration] | None
    start_jobs: bool
    automatic_updates: bool


@dataclass
class StudyServices:
    research: dict
    candles: dict
    shortlists: dict
    live_jobs: dict
    health: dict
    live_views: dict
    live_summary: LiveSummaryService
    historical_performance: HistoricalPerformanceService


@dataclass
class TrackerServices:
    settings: TrackerSettings
    flow: TrackerFlow
    editor: TrackerEditor
    overview: TrackerOverview


def _build_studies(store, settings):
    mode, clock = store.mode, store.clock
    paths = settings.research_paths
    research = {
        "spikescope": ResearchRepository(paths.get("spikescope")),
        "low-volatility": LowVolatilityRepository(paths.get("low-volatility")),
        "dip": DipRepository(paths.get("dip")),
        "crash-twap": CrashTwapRepository(paths.get("crash-twap")),
        **{app: DipRepository(paths.get(app), app_id=app) for app in INTRADAY_VARIANTS},
        **{app: CombinedRepository(app, paths.get(app)) for app in COMBINED_APPS},
        **{app: StudyRepository(app, paths.get(app)) for app in EXACT_ID_STUDIES},
    }
    candles = resolve_candles(store, settings.candle_paths)
    shortlists = {app: ShortlistManifestStore(store.root, mode, app, clock) for app in STUDY_CATALOG}
    live_jobs = {
        app: LiveIndicatorJobs(store, shortlists[app], candles[app].data_dir, app_id=app)
        for app in LIVE_STUDIES
    }
    health = {}
    # The public candle health report lists the pooled intraday study last.
    health_order = [app for app in LIVE_STUDIES if app != INTRADAY_COMBINED]
    for app in (*health_order, INTRADAY_COMBINED):
        study = LIVE_STUDIES[app]
        if study.timeframe == "5m":
            health[app] = DipSourceHealth(shortlists[app], candles[app].data_dir, label=study.label)
        elif app == "crash-twap":
            health[app] = CrashTwapSourceHealth(shortlists[app], candles[app].data_dir)
        else:
            health[app] = candles[app]

    registry = settings.live_summary_registry
    if registry is None:
        registry = live_application_registry(
            live_jobs["spikescope"], live_jobs["low-volatility"], live_jobs["dip"], live_jobs["crash-twap"],
            [(live_jobs[app], STUDY_CATALOG[app].label) for app in COMBINED_APPS],
            [(live_jobs[app], study.label) for app, study in EXACT_ID_STUDIES.items()],
            live_jobs[INTRADAY_COMBINED],
        )
    summary = LiveSummaryService(registry, clock, candles["spikescope"], health)
    views = {
        "spikescope": SpikeScopeLiveViewService(mode, shortlists["spikescope"], live_jobs["spikescope"], summary, clock),
        "low-volatility": LowVolatilityLiveViewService(
            mode, shortlists["low-volatility"], live_jobs["low-volatility"], summary, research["low-volatility"], clock),
        "dip": DipLiveViewService(mode, shortlists["dip"], live_jobs["dip"], summary, research["dip"], clock),
        "crash-twap": CrashTwapLiveViewService(
            mode, shortlists["crash-twap"], live_jobs["crash-twap"], summary, health["crash-twap"], research["crash-twap"], clock),
    }
    return StudyServices(
        research=research, candles=candles, shortlists=shortlists, live_jobs=live_jobs, health=health,
        live_views=views, live_summary=summary, historical_performance=HistoricalPerformanceService(mode, shortlists),
    )


@dataclass
class DashboardRuntime:
    store: Store
    session_id: str
    studies: StudyServices
    tracker: TrackerServices
    simulation: Simulation
    simulation_reads: SimulationReads
    market_updater: MarketUpdater
    jobs: Coordinator
    start_jobs: bool

    @asynccontextmanager
    async def lifespan(self, app):
        store, jobs = self.store, self.jobs
        handler = None
        try:
            store.ownership.check(store.root, store.mode)
            log_folder = store.root / store.mode / "logs"
            log_folder.mkdir(parents=True, exist_ok=True)
            handler = RotatingFileHandler(log_folder / "app.log", maxBytes=512_000, backupCount=3, encoding="utf-8")
            logging.getLogger().addHandler(handler)
            store.interrupt_abandoned()
            self.simulation.recover()
            self.simulation_reads.rebuild_missing_read_fields()
            self.simulation.trade_history.sync_due()
            if store.mode == "demo":
                seed(store)
            if self.start_jobs:
                jobs.start()
            yield
        finally:
            try:
                jobs.stop()
            finally:
                if handler is not None:
                    logging.getLogger().removeHandler(handler)
                    handler.close()
                if ((not jobs.thread or not jobs.thread.is_alive())
                        and (jobs.child is None or jobs.child.poll() is not None)):
                    store.close()

    def bind_state(self, state, csrf):
        """Expose the service names used by the launcher and existing app integrations."""
        studies = self.studies
        state.store, state.jobs, state.csrf = self.store, self.jobs, csrf
        state.runtime_session_id = self.session_id
        state.simulation, state.simulation_reads = self.simulation, self.simulation_reads
        state.market_updater = self.market_updater
        state.live_summary, state.historical_performance = studies.live_summary, studies.historical_performance
        state.research, state.candles = studies.research["spikescope"], studies.candles["spikescope"]
        state.shortlists, state.live_jobs = studies.shortlists["spikescope"], studies.live_jobs["spikescope"]
        state.spikescope_live_view = studies.live_views["spikescope"]
        for app in ("low-volatility", "dip", "crash-twap"):
            prefix = app.replace("-", "_")
            setattr(state, prefix + "_research", studies.research[app])
            setattr(state, prefix + "_shortlists", studies.shortlists[app])
            setattr(state, prefix + "_live_jobs", studies.live_jobs[app])
            setattr(state, prefix + "_live_view", studies.live_views[app])
        state.low_volatility_candles = studies.candles["low-volatility"]
        state.crash_twap_candles = studies.candles["crash-twap"]
        state.dip_source_health = studies.health["dip"]
        state.crash_twap_source_health = studies.health["crash-twap"]
        state.intraday_repositories = {app: studies.research[app] for app in INTRADAY_VARIANTS}
        state.intraday_shortlists = {app: studies.shortlists[app] for app in INTRADAY_VARIANTS}
        state.intraday_combined_live_jobs = studies.live_jobs[INTRADAY_COMBINED]
        state.combined_repositories = {app: studies.research[app] for app in COMBINED_APPS}
        state.combined_shortlists = {app: studies.shortlists[app] for app in COMBINED_APPS}
        state.combined_live_jobs = {app: studies.live_jobs[app] for app in COMBINED_APPS}
        state.study_shortlists = {app: studies.shortlists[app] for app in EXACT_ID_STUDIES}
        state.study_live_jobs = {app: studies.live_jobs[app] for app in EXACT_ID_STUDIES}
        state.tracker_settings, state.tracker_flow = self.tracker.settings, self.tracker.flow
        state.tracker_editor, state.tracker_overview = self.tracker.editor, self.tracker.overview


def build_runtime(store, settings):
    session_id = uuid4().hex
    studies = _build_studies(store, settings)
    simulation = Simulation(store, studies.shortlists, {app: repo.data_dir for app, repo in studies.candles.items()}, session_id)
    updater = MarketUpdater(simulation, settings.automatic_updates and settings.start_jobs)
    simulation.updater = updater
    reads = SimulationReads(simulation)
    services, builders = studies.live_jobs, settings.command_builders
    jobs = Coordinator(
        store, live_timeout=settings.live_timeout, live_jobs=services["spikescope"],
        live_command_builder=builders["spikescope"], low_volatility_live_jobs=services["low-volatility"],
        low_volatility_command_builder=builders["low-volatility"], dip_live_jobs=services["dip"],
        dip_command_builder=builders["dip"], crash_twap_live_jobs=services["crash-twap"],
        crash_twap_command_builder=builders["crash-twap"], simulation=simulation, updater=updater,
        combined_live_jobs=[services[app] for app in (*COMBINED_APPS, *EXACT_ID_STUDIES, INTRADAY_COMBINED)],
    )
    tracked = {app: services[app] for app, study in STUDY_CATALOG.items() if study.manual_track}
    registry = tuple(row for row in studies.live_summary.registry if row.app_id in tracked)
    tracker = TrackerServices(
        settings=TrackerSettings(store, registry), flow=TrackerFlow(store, registry, tracked, studies.historical_performance),
        editor=TrackerEditor(store, registry), overview=TrackerOverview(store, registry),
    )
    return DashboardRuntime(
        store=store, session_id=session_id, studies=studies, tracker=tracker, simulation=simulation,
        simulation_reads=reads, market_updater=updater, jobs=jobs, start_jobs=settings.start_jobs,
    )
