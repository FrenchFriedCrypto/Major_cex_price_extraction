"""Public factory and route registration for a single local Hades dashboard."""

import secrets

from fastapi import FastAPI
from fastapi.staticfiles import StaticFiles

from core.combined_twap_identity import APPS as COMBINED_APPS
from core.study_catalog import EXACT_ID_STUDIES, STUDY_CATALOG

from .combined_twap_routes import build_router as build_combined_router
from .crash_twap_routes import build_crash_twap_router
from .dashboard_http import DashboardPages, build_system_router, configure_http
from .dashboard_http import TEMPLATES as TEMPLATES, local_host as local_host, price_display as price_display
from .db import Store, utcnow
from .dip_routes import build_dip_router
from .legacy_routes import build_legacy_router
from .live_job_routes import build_live_job_router
from .low_volatility_routes import build_low_volatility_router
from .registry import APP_ROOT
from .research_routes import build_research_router
from .research_study_routes import build_study_router, build_study_signal_router
from .runtime import INTRADAY_COMBINED, INTRADAY_VARIANTS, RuntimeSettings, build_runtime
from .signals_routes import build_signals_router
from .simulation_routes import build_portfolio_router
from .tracker_routes import build_tracker_router


def create_app(mode, root=None, clock=utcnow, start_jobs=True, control_token=None, shutdown=None,
               research_path=None, candle_data_path=None, live_timeout=600,
               live_command_builder=None, live_summary_registry=None,
               low_volatility_research_path=None,
               dip_research_path=None,
               crash_twap_research_path=None,
               low_volatility_candle_data_path=None,
               low_volatility_command_builder=None,
               dip_candle_data_path=None, dip_command_builder=None,
               crash_twap_candle_data_path=None, crash_twap_command_builder=None,
               automatic_updates=False, combined_twap_research_path=None, combined_twap_long_short_research_path=None, combined_twap_candle_data_path=None,
               intraday_spike_research_path=None, intraday_combined_research_path=None,
               intraday_candle_data_paths=None, standalone_research_paths=None, standalone_candle_data_paths=None):
    store = Store(mode, root, clock)
    try:
        settings = RuntimeSettings(
            research_paths={
                "spikescope": research_path, "low-volatility": low_volatility_research_path,
                "dip": dip_research_path, "crash-twap": crash_twap_research_path,
                "combined-twap": combined_twap_research_path,
                "combined-twap-long-short": combined_twap_long_short_research_path,
                "intraday-spike": intraday_spike_research_path, INTRADAY_COMBINED: intraday_combined_research_path,
                **{app: (standalone_research_paths or {}).get(app) for app in EXACT_ID_STUDIES},
            },
            candle_paths={
                "spikescope": candle_data_path, "low-volatility": low_volatility_candle_data_path,
                "dip": dip_candle_data_path, "crash-twap": crash_twap_candle_data_path,
                **dict.fromkeys(COMBINED_APPS, combined_twap_candle_data_path),
                **{app: (intraday_candle_data_paths or {}).get(app) for app in INTRADAY_VARIANTS},
                **{app: (standalone_candle_data_paths or {}).get(app) for app in EXACT_ID_STUDIES},
            },
            command_builders={
                "spikescope": live_command_builder, "low-volatility": low_volatility_command_builder,
                "dip": dip_command_builder, "crash-twap": crash_twap_command_builder,
            },
            live_timeout=live_timeout, live_summary_registry=live_summary_registry,
            start_jobs=start_jobs, automatic_updates=automatic_updates,
        )
        runtime = build_runtime(store, settings)
        pages = DashboardPages(mode, secrets.token_urlsafe(32), runtime.studies.live_summary)
        app = FastAPI(
            title="Hades", description="Local research and live-trading dashboard for traceable strategy analysis and operational review.",
            lifespan=runtime.lifespan, docs_url=None, redoc_url=None, openapi_url=None,
        )
        runtime.bind_state(app.state, pages.csrf)
        configure_http(app, pages, control_token)
        _include_routes(app, runtime, pages, shutdown)
        return app
    except BaseException:
        store.close()
        raise


def _include_routes(app, runtime, pages, shutdown):
    studies, store, jobs = runtime.studies, runtime.store, runtime.jobs
    research, candles = studies.research, studies.candles
    shortlists, live = studies.shortlists, studies.live_jobs
    render, cookie, csrf = pages.render, pages.cookie_name, pages.csrf
    clock = store.clock

    app.mount("/static", StaticFiles(directory=APP_ROOT / "ui/static"), name="static")
    app.include_router(build_system_router(store, shutdown))
    for study in COMBINED_APPS:
        app.include_router(build_combined_router(store, research[study], shortlists[study],
                                                 live[study], jobs, render, cookie, csrf, candles[study]))
    for study in EXACT_ID_STUDIES:
        app.include_router(build_study_router(study, research[study], render, store, shortlists[study],
                                             live[study], jobs, cookie, csrf))
    app.include_router(build_study_signal_router(
        INTRADAY_COMBINED, STUDY_CATALOG[INTRADAY_COMBINED].label, render,
        shortlists[INTRADAY_COMBINED], live[INTRADAY_COMBINED], jobs, cookie, csrf,
    ))
    app.include_router(build_tracker_router(store, runtime.tracker, pages))
    app.include_router(build_signals_router(studies, pages))
    app.include_router(build_live_job_router(studies, jobs, clock))
    # The legacy /live/{view} alias must follow the concrete Tracker and Signals pages.
    app.include_router(build_legacy_router(store, jobs, pages))

    daily = candles["spikescope"]
    app.include_router(build_low_volatility_router(store, research["low-volatility"], render, cookie, csrf,
                                                  clock, shortlists["low-volatility"]))
    app.include_router(build_dip_router(store, research["dip"], daily, render, cookie, csrf, clock, shortlists["dip"]))
    for study in INTRADAY_VARIANTS:
        app.include_router(build_dip_router(store, research[study], candles[study], render, cookie,
                                           csrf, clock, shortlists[study]))
    app.include_router(build_crash_twap_router(store, research["crash-twap"], daily, render, cookie,
                                              clock, shortlists["crash-twap"]))
    app.include_router(build_research_router(store, research["spikescope"], daily, shortlists["spikescope"],
                                            render, cookie, csrf, clock))
    app.include_router(build_portfolio_router(runtime.simulation, runtime.simulation_reads, render, cookie, csrf))
