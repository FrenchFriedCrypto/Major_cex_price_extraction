"""Local-only API and research workspace. No dashboard imports or routes."""

from contextlib import asynccontextmanager, closing
from pathlib import Path
import secrets
from threading import Lock
from typing import Annotated, Literal

import duckdb
from fastapi import FastAPI, Query, Request
from fastapi.responses import HTMLResponse, JSONResponse, PlainTextResponse
from fastapi.staticfiles import StaticFiles
from starlette.middleware.trustedhost import TrustedHostMiddleware

from . import accounting, artifacts
from . import strategy_metrics
from .jobs import JobManager
from .models import ExperimentInput, NoteInput, ShortlistInput, SweepSpec, CombinedSpec
from .store import Conflict, Missing, Store

UI = artifacts.LAB_ROOT / "ui"
Sort = Literal["mean", "median", "win", "trades", "mae"]
AccountingMode = Annotated[accounting.Mode, Query(alias="accounting")]


def create_app(data_root=artifacts.DEFAULT_DATA_ROOT, *, output_root=artifacts.OUTPUT_ROOT):
    store = Store(Path(data_root))
    jobs = JobManager(store)
    import_lock = Lock()
    token = secrets.token_urlsafe(32)

    @asynccontextmanager
    async def lifespan(_app):
        store.purge_retired_studies()
        yield
        jobs.close()

    app = FastAPI(title="Hades Research Lab", lifespan=lifespan, docs_url=None, redoc_url=None, openapi_url=None)
    app.state.store, app.state.jobs = store, jobs
    app.add_middleware(TrustedHostMiddleware, allowed_hosts=["127.0.0.1", "localhost"])
    app.mount("/assets", StaticFiles(directory=UI), name="assets")

    @app.middleware("http")
    async def security(request: Request, call_next):
        if request.method in {"POST", "PUT", "PATCH", "DELETE"}:
            supplied = request.headers.get("X-Lab-Token", "")
            if not secrets.compare_digest(supplied.encode("utf-8"), token.encode("ascii")):
                return JSONResponse({"detail": "Missing or invalid local research token; reload the page."}, status_code=403)
            origin = request.headers.get("origin")
            if origin and origin != str(request.base_url).rstrip("/"):
                return JSONResponse({"detail": "Cross-origin research mutations are not allowed."}, status_code=403)
        response = await call_next(request)
        response.headers["X-Content-Type-Options"] = "nosniff"
        response.headers["Content-Security-Policy"] = "default-src 'self'; script-src 'self'; style-src 'self'; img-src 'self' data:; connect-src 'self'; base-uri 'none'; form-action 'self'; frame-ancestors 'none'"
        response.headers["Referrer-Policy"] = "no-referrer"
        if request.url.path.startswith("/api/") or request.url.path == "/":
            response.headers["Cache-Control"] = "no-store"
        return response

    @app.exception_handler(Missing)
    async def missing(_request, exc):
        return JSONResponse({"detail": str(exc)}, status_code=404)

    @app.exception_handler(Conflict)
    async def conflict(_request, exc):
        return JSONResponse({"detail": str(exc)}, status_code=409)

    @app.exception_handler(ValueError)
    async def invalid(_request, exc):
        return JSONResponse({"detail": str(exc)}, status_code=400)

    @app.exception_handler(duckdb.Error)
    async def artifact_error(_request, exc):
        return JSONResponse({"detail": f"Archived artifact unavailable: {exc}"}, status_code=409)

    @app.get("/", response_class=HTMLResponse)
    def home():
        return (UI / "index.html").read_text(encoding="utf-8").replace("__LAB_TOKEN__", token)

    @app.get("/api/bootstrap")
    def bootstrap(mode: AccountingMode = "original"):
        return {"experiments": store.experiments(), "runs": store.accounted_runs(mode),
                "shortlist_count": len(store.shortlist()), "notes_count": len(store.notes()),
                "defaults": {**{kind: SweepSpec(kind=kind).model_dump(mode="json") for kind in ("crash", "spike")},
                             "combined": CombinedSpec().model_dump(mode="json")}}

    @app.post("/api/import")
    def import_existing():
        if not import_lock.acquire(blocking=False):
            raise Conflict("Source import already running")
        try:
            return store.import_existing(Path(output_root))
        finally:
            import_lock.release()

    @app.get("/api/experiments")
    def experiments():
        return store.experiments()

    @app.post("/api/experiments", status_code=201)
    def create_experiment(value: ExperimentInput):
        return store.save_experiment(value)

    @app.put("/api/experiments/{experiment_id}")
    def edit_experiment(experiment_id: str, value: ExperimentInput):
        return store.save_experiment(value, experiment_id)

    @app.post("/api/experiments/{experiment_id}/run", status_code=202)
    def start_run(experiment_id: str):
        return jobs.start(experiment_id)

    @app.get("/api/runs")
    def runs(mode: AccountingMode = "original"):
        return store.accounted_runs(mode)

    @app.get("/api/runs/{run_id}")
    def run_detail(run_id: str, mode: AccountingMode = "original"):
        return store.accounted_run(run_id, mode)

    @app.get("/api/runs/{run_id}/deletion-impact")
    def deletion_impact(run_id: str):
        return store.deletion_impact(run_id)

    @app.delete("/api/runs/{run_id}")
    def delete_run(run_id: str):
        if not import_lock.acquire(blocking=False):
            raise Conflict("Wait for source import to finish before deleting runs")
        try:
            # Serialize with new job reservations as well as source imports.
            with jobs.lock:
                return store.delete_run(run_id)
        finally:
            import_lock.release()

    @app.get("/api/runs/{run_id}/log", response_class=PlainTextResponse)
    def run_log(run_id: str):
        return jobs.log_tail(run_id)

    @app.get("/api/runs/{run_id}/results")
    def results(run_id: str, benchmark: str = "", sort: Sort = "mean",
                limit: Annotated[int, Query(ge=1, le=100)] = 50, offset: Annotated[int, Query(ge=0)] = 0,
                mode: AccountingMode = "original"):
        return store.results(run_id, benchmark=benchmark, sort=sort, limit=limit, offset=offset, mode=mode)

    @app.get("/api/runs/{run_id}/strategy-metrics")
    def metrics(run_id: str, benchmark: str = "", sort: str = "mean_return_pct",
                descending: bool = True, min_closed: Annotated[int, Query(ge=0)] = 0,
                limit: Annotated[int, Query(ge=1, le=100)] = 50, offset: Annotated[int, Query(ge=0)] = 0,
                mode: AccountingMode = "original"):
        run = store.get_run(run_id)
        if run["state"] != "complete":
            raise Conflict("Run does not have completed results")
        if accounting.stop_threshold(mode) is not None:
            store.ensure_adjusted(run_id, mode)
        result = strategy_metrics.read_page(store.artifact_path(run), artifacts.storage_kind(run), benchmark=benchmark,
                                            sort=sort, descending=descending, min_closed=min_closed,
                                            limit=limit, offset=offset, mode=mode)
        with store.connect() as db:
            saved = {row[0] for row in db.execute("SELECT parameter_id FROM shortlist WHERE run_id=?", [run_id])}
        for row in result["rows"]:
            row["shortlisted"] = row["parameter_id"] in saved
        result["kind"] = run["kind"]
        result["methodology"] = run["methodology"]
        result["return_mode"] = artifacts.return_mode(run["manifest"])
        result["accounting"] = mode
        return result

    @app.get("/api/compare")
    def compare(run_ids: Annotated[list[str], Query(min_length=2, max_length=8)], benchmark: str = "", sort: Sort = "mean",
                ranking: Literal["baseline", "delta"] = "baseline", limit: Annotated[int, Query(ge=1, le=100)] = 50,
                offset: Annotated[int, Query(ge=0)] = 0, mode: AccountingMode = "original"):
        return store.compare(run_ids, benchmark=benchmark, sort=sort, ranking=ranking, limit=limit, offset=offset, mode=mode)

    @app.get("/api/runs/{run_id}/parameters/{parameter_id}")
    def parameter(run_id: str, parameter_id: str, mode: AccountingMode = "original"):
        result = store.parameter(run_id, parameter_id, mode=mode)
        run = store.get_run(run_id)
        if run["manifest"].get("has_trades") is False:
            result["equity"] = {"available": False, "reason": run["manifest"]["evidence_unavailable"]}
            return result
        result["equity"] = {
            **accounting.read_equity(store.artifact_path(run), artifacts.storage_kind(run), parameter_id, mode=mode),
            "return_mode": artifacts.return_mode(run["manifest"]),
        }
        return result

    @app.get("/api/runs/{run_id}/parameters/{parameter_id}/trades")
    def trades(run_id: str, parameter_id: str, limit: Annotated[int, Query(ge=1, le=100)] = 50,
               offset: Annotated[int, Query(ge=0)] = 0, mode: AccountingMode = "original"):
        param = store.parameter(run_id, parameter_id, mode=mode)
        run = store.get_run(run_id)
        if run["manifest"].get("has_trades") is False:
            return {"available": False, "reason": run["manifest"]["evidence_unavailable"], "total": None, "rows": []}
        path = store.artifact_path(run)
        table, key = accounting.trade_source(artifacts.storage_kind(run))
        with closing(duckdb.connect(str(path), read_only=True, config={"threads": 2})) as db:
            total = db.execute(f"SELECT count(*) FROM {table} WHERE {key}=?", [parameter_id]).fetchone()[0]
            stop = accounting.stop_condition(mode=mode)
            analysis = param["settings"].get("analysis")
            evidence_projection = ",t.trigger_type" if analysis == "intraday-dip-spike-combined" else ""
            if analysis == "vol-threshold-directional" or run["kind"] in artifacts.low_volatility_artifacts.DIRECTIONAL_KINDS:
                evidence_projection = ",t.reference_open_date,t.reference_open,t.entry_minus_reference_open"
            query = f"""SELECT symbol,position_side,entry_start_date,entry_date,exit_date,expected_exit_date,
                       outcome_status,{accounting.adjusted_value("strategy_return_pct", mode)} AS strategy_return_pct,
                       {accounting.adjusted_value("mae_pct", mode)} AS mae_pct,
                       coalesce({stop},false) AS stop_applied,t.strategy_return_pct AS original_return_pct,t.mae_pct AS original_mae_pct{evidence_projection}
                       FROM {table} t WHERE {key}=?
                       ORDER BY entry_date,symbol,trade_id LIMIT ? OFFSET ?"""
            rows = artifacts.rows_from_cursor(db.execute(query, [parameter_id, limit, offset]))
        return {"total": total, "rows": [{k: artifacts.finite(v) for k, v in row.items()} for row in rows]}

    @app.get("/api/shortlist")
    def shortlist(mode: AccountingMode = "original"):
        return store.shortlist(mode=mode)

    @app.post("/api/shortlist", status_code=201)
    def add_shortlist(value: ShortlistInput):
        store.save_shortlist(value)
        return {"saved": True}

    @app.put("/api/shortlist")
    def edit_shortlist(value: ShortlistInput):
        store.save_shortlist(value, replace=True)
        return {"saved": True}

    @app.delete("/api/shortlist/{run_id}/{parameter_id}")
    def remove_shortlist(run_id: str, parameter_id: str):
        store.remove_shortlist(run_id, parameter_id)
        return {"removed": True}

    @app.get("/api/notes")
    def notes():
        return store.notes()

    @app.post("/api/notes", status_code=201)
    def create_note(value: NoteInput):
        return store.save_note(value)

    @app.put("/api/notes/{note_id}")
    def edit_note(note_id: str, value: NoteInput):
        return store.save_note(value, note_id)

    @app.delete("/api/notes/{note_id}")
    def delete_note(note_id: str):
        store.remove_note(note_id)
        return {"removed": True}

    return app
