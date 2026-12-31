"""Bounded Research and Signals routes shared by the two combined strategies."""

from contextlib import closing
from datetime import datetime, timedelta, timezone
import hashlib
import json
from pathlib import Path

import duckdb
from fastapi import APIRouter, HTTPException, Request
from fastapi.responses import HTMLResponse, RedirectResponse
from pydantic import BaseModel, Field

from core.combined_twap_identity import METHODOLOGY, Parameter, output_path
from .combined_twap_contracts import CombinedShortlist, CombinedSource
from .db import ConcurrencyConflict
from .navigation import RESEARCH_APPS
from .research_artifact import validate_artifact
from .trade_viewer import CandleUnavailable, CandleRequestError


class Annotation(BaseModel):
    expected_version: int = Field(ge=0)
    sweep_id: str
    state: str
    note: str = ""
    tags: list[str] = Field(default_factory=list)


class Publish(BaseModel):
    sweep_id: str
    expected_pointer: str
    batch: str


class CombinedRepository:
    def __init__(self, app_id, path=None):
        self.app_id = app_id
        self.path = Path(path or output_path(app_id)).resolve()

    def read(self, query, parameters=()):
        with closing(duckdb.connect(str(self.path), read_only=True)) as db:
            cursor = db.execute(query, parameters)
            names = [c[0] for c in cursor.description]
            return [dict(zip(names, row)) for row in cursor.fetchall()]

    def metadata(self):
        if not self.path.is_file():
            raise FileNotFoundError(
                f"Run the standalone producer to create {self.path.name}"
            )
        rows = self.read("SELECT * FROM sweep_metadata")
        if (
            len(rows) != 1
            or rows[0]["app_id"] != self.app_id
            or rows[0]["methodology_version"] != METHODOLOGY[self.app_id]
            or rows[0]["contract_version"] != 1
            or rows[0]["source_kind"] != "binance-usdt-m-futures"
            or rows[0]["timeframe"] != "1d"
            or rows[0]["completion_status"] not in {"complete", "complete_with_issues"}
        ):
            raise ValueError("Unsupported or mismatched combined research artifact")
        return rows[0]

    def key(self, token):
        rows = self.read(
            "SELECT parameters,status FROM parameter_results WHERE parameter_id=?",
            [token],
        )
        if len(rows) != 1 or rows[0]["status"] != "evaluated":
            raise ValueError("Parameter not evaluated in current artifact")
        p = Parameter.model_validate_json(rows[0]["parameters"])
        if p.app_id != self.app_id or p.key != token:
            raise ValueError("Parameter identity mismatch")
        return p

    def results(
        self,
        minimum,
        page,
        sort="mean_return_pct",
        desc=True,
        benchmark="",
        direction="",
    ):
        allowed = {
            "mean_return_pct",
            "median_return_pct",
            "closed_count",
            "worst_return_pct",
            "win_rate_pct",
            "accepted_signals",
            "blocked_signals",
            "mean_basket_return_pct",
        }
        if sort not in allowed:
            raise ValueError("Invalid sort column")
        where = "closed_count >= ?"
        params = [minimum]
        if benchmark:
            where += " AND json_extract_string(parameters,'$.benchmark_symbol')=?"
            params.append(benchmark)
        if direction in {"crash", "spike"}:
            where += f" AND accepted_{direction}_signals>0"
        result = self.read(
            f"SELECT * FROM parameter_results WHERE {where} ORDER BY {sort} {'DESC' if desc else 'ASC'} NULLS LAST,parameter_id LIMIT 50 OFFSET ?",
            [*params, (page - 1) * 50],
        )
        for row in result:
            row["parameters"] = json.loads(row["parameters"])
        return result, self.read(
            f"SELECT count(*) AS n FROM parameter_results WHERE {where}", params
        )[0]["n"]

    def marker(self):
        if not self.path.is_file():
            raise FileNotFoundError(
                f"Run the standalone producer to create {self.path.name}"
            )
        info = self.path.stat()
        return (info.st_size, info.st_mtime_ns, info.st_ino)


def build_router(
    store,
    repository,
    shortlists,
    live_jobs,
    coordinator,
    render,
    cookie_name,
    csrf,
    candles,
):
    app_id = repository.app_id
    root = f"/research/{app_id}"
    api = f"/api/research/{app_id}"
    title = RESEARCH_APPS[app_id]["label"]
    router = APIRouter()

    def current(sweep_id):
        meta = repository.metadata()
        if meta["sweep_id"] != sweep_id:
            raise ConcurrencyConflict("Research artifact changed; reload before saving")
        return meta

    def preview(connection=None):
        meta = repository.metadata()
        rows = store.research_annotation_snapshot(
            connection=connection, app_id=app_id, state="shortlisted"
        )
        tokens = sorted((r["parameter_token"], r["version"]) for r in rows)
        parameters = [repository.key(token) for token, _ in tokens]
        version = hashlib.sha256(
            json.dumps([meta["sweep_id"], tokens], sort_keys=True).encode()
        ).hexdigest()
        return dict(
            sweep_id=meta["sweep_id"],
            batch=version,
            expected_pointer=shortlists.pointer_fingerprint(),
            count=len(parameters),
        ), parameters

    def html(view, context):
        content = render(
            "combined_twap.html",
            app_id=app_id,
            app_label=title,
            root=root,
            api=api,
            view=view,
            pages=RESEARCH_APPS[app_id]["pages"],
            **context,
        )
        response = HTMLResponse(content)
        response.set_cookie(cookie_name, csrf, httponly=True, samesite="strict")
        return response

    @router.get(root)
    def landing():
        return RedirectResponse(root + "/overview", status_code=303)

    @router.get(root + "/{view}")
    def page(
        view: str,
        request: Request,
        minimum: int = 100,
        page: int = 1,
        sort: str = "mean_return_pct",
        descending: bool = True,
        benchmark: str = "",
        direction: str = "",
        parameter: str = "",
        trade: str = "",
        compare: str = "",
    ):
        if view not in RESEARCH_APPS[app_id]["pages"] and view != "detail":
            raise HTTPException(404, "Unknown Research page")
        if minimum < 0 or page < 1 or page > 100000:
            raise HTTPException(422, "Invalid pagination/filter")
        ctx = dict(
            error=None,
            metadata=None,
            rows=[],
            minimum=minimum,
            page=page,
            total=0,
            sort=sort,
            descending=descending,
            benchmark=benchmark,
            direction=direction,
            parameter=parameter,
            trade=trade,
            compare=compare,
            annotation=None,
            saved=[],
            batch=None,
            publication=None,
            details=None,
            fills=[],
            signals=[],
        )
        if view == "compare":
            ctx["comparisons"] = store.saved_comparisons(app_id)
        if view == "notes":
            ctx["saved"] = store.research_annotations(
                app_id=app_id, page=page, page_size=50
            )[0]
            ctx["publication"] = shortlists.status()
        try:
            marker = repository.marker()
            ctx["metadata"] = repository.metadata()
            if view == "overview":
                ctx["details"] = repository.read(
                    "SELECT count(*) parameters, sum(closed_count) closed, sum(open_count) open, sum(accepted_signals) accepted, sum(blocked_signals) blocked FROM parameter_results"
                )[0]
                ctx["rows"] = repository.read(
                    "SELECT * FROM source_coverage ORDER BY symbol LIMIT 50"
                )
            elif view == "results":
                ctx["rows"], ctx["total"] = repository.results(
                    minimum, page, sort, descending, benchmark, direction
                )
            elif view == "compare":
                tokens = list(
                    dict.fromkeys(token for token in compare.split(",") if token)
                )
                if len(tokens) > 6:
                    raise ValueError("Compare at most six parameters")
                for token in tokens:
                    repository.key(token)
                    item = repository.read(
                        "SELECT * FROM parameter_results WHERE parameter_id=?", [token]
                    )[0]
                    item["parameters"] = json.loads(item["parameters"])
                    ctx["rows"].append(item)
            elif view == "trades":
                clause = " WHERE parameter_id=?" if parameter else ""
                args = [parameter] if parameter else []
                if parameter:
                    repository.key(parameter)
                ctx["rows"] = repository.read(
                    "SELECT * FROM parameter_trades"
                    + clause
                    + " ORDER BY entry_date DESC,trade_id LIMIT 50 OFFSET ?",
                    [*args, (page - 1) * 50],
                )
                ctx["total"] = repository.read(
                    "SELECT count(*) n FROM parameter_trades" + clause, args
                )[0]["n"]
                if trade:
                    ctx["fills"] = repository.read(
                        "SELECT * FROM fills WHERE trade_id=? ORDER BY fill_date,fill_role,fill_sequence",
                        [trade],
                    )
            elif view == "detail":
                key = repository.key(parameter)
                ctx["details"] = repository.read(
                    "SELECT * FROM parameter_results WHERE parameter_id=?", [parameter]
                )[0]
                ctx["details"]["parameters"] = key.model_dump(mode="json")
                ctx["annotation"] = store.research_annotation(key, app_id=app_id)
                ctx["signals"] = repository.read(
                    "SELECT * FROM signal_decisions WHERE parameter_id=? ORDER BY signal_date DESC LIMIT 100",
                    [parameter],
                )
            elif view == "notes":
                ctx["batch"], _ = preview()
            if repository.marker() != marker:
                raise ConcurrencyConflict("Research generation changed; reload")
        except (OSError, duckdb.Error, ValueError, ConcurrencyConflict) as exc:
            ctx["error"] = str(exc)
        return html(view, ctx)

    @router.get(root + "/detail/{token}")
    def detail(token: str):
        return RedirectResponse(root + "/detail?parameter=" + token, status_code=303)

    @router.get(root + "/trade-viewer/{token}")
    def viewer(token: str):
        return RedirectResponse(root + "/trades?parameter=" + token, status_code=303)

    @router.get(api + "/trades/{trade_id}/candles")
    def trade_candles(trade_id: str, sweep_id: str):
        try:
            meta = current(sweep_id)
            rows = repository.read(
                "SELECT symbol,first_entry_date,expected_exit_date FROM parameter_trades WHERE trade_id=?",
                [trade_id],
            )
            if len(rows) != 1:
                raise HTTPException(404, "Trade not found")
            row = rows[0]
            start = datetime.combine(
                row["first_entry_date"] - timedelta(days=5),
                datetime.min.time(),
                timezone.utc,
            )
            end = datetime.combine(
                min(
                    row["expected_exit_date"],
                    meta["cutoff_utc"].astimezone(timezone.utc).date(),
                )
                + timedelta(days=1),
                datetime.min.time(),
                timezone.utc,
            )
            settings = json.loads(meta["resolved_settings"])
            if (
                settings.get("data_dir")
                and Path(settings["data_dir"]).resolve() != candles.data_dir.resolve()
            ):
                raise ValueError("Configured chart source differs from research source")
            payload = candles.load(
                row["symbol"], "1d", int(start.timestamp()), int(end.timestamp())
            )
            if payload.get("actual_timeframe") != "1d":
                raise ValueError("Only the exact daily futures source is supported")
            return payload
        except ConcurrencyConflict as exc:
            raise HTTPException(409, str(exc)) from exc
        except (
            ValueError,
            OSError,
            CandleRequestError,
            CandleUnavailable,
            duckdb.Error,
        ) as exc:
            raise HTTPException(503, str(exc)) from exc

    @router.post(api + "/comparisons")
    def save_comparison(body: dict):
        from uuid import uuid4

        try:
            current(body["sweep_id"])
            tokens = list(dict.fromkeys(body["parameters"]))
            for token in tokens:
                repository.key(token)
            return store.save_comparison(
                uuid4().hex, body["name"], tokens, app_id=app_id
            )
        except (ValueError, KeyError, ConcurrencyConflict) as exc:
            raise HTTPException(422, str(exc)) from exc

    @router.get(api + "/results")
    def results(minimum: int = 100, page: int = 1):
        if minimum < 0 or not 1 <= page <= 100000:
            raise HTTPException(422, "Invalid filters")
        try:
            meta = repository.metadata()
            rows, total = repository.results(minimum, page)
            return dict(metadata=meta, rows=rows, total=total)
        except (OSError, duckdb.Error, ValueError) as exc:
            raise HTTPException(503, str(exc)) from exc

    @router.put(api + "/annotations/{token}")
    def annotation(token: str, body: Annotation):
        try:
            meta = current(body.sweep_id)
            key = repository.key(token)
            return store.save_research_annotation(
                key,
                body.state,
                body.note,
                body.tags,
                body.expected_version,
                artifact_generated_at=meta["generated_at_utc"].isoformat(),
                methodology_version=meta["methodology_version"],
                app_id=app_id,
                artifact_sweep_id=meta["sweep_id"],
                before_commit=lambda: current(body.sweep_id),
            )
        except ConcurrencyConflict as exc:
            raise HTTPException(409, str(exc)) from exc
        except (ValueError, OSError, duckdb.Error) as exc:
            raise HTTPException(422, str(exc)) from exc

    @router.get(api + "/shortlists/batch")
    def batch():
        try:
            return preview()[0]
        except (OSError, ValueError, duckdb.Error) as exc:
            raise HTTPException(409, str(exc)) from exc

    @router.post(api + "/shortlists/publish")
    def publish(body: Publish):
        try:
            expected, parameters = preview()
            if any(
                expected[k] != getattr(body, k)
                for k in ("batch", "sweep_id", "expected_pointer")
            ):
                raise ConcurrencyConflict("Review batch or active pointer changed")
            if not parameters:
                raise ValueError("Shortlist is empty")
            meta = current(body.sweep_id)
            marker = repository.marker()
            validate_artifact(repository.path)
            with repository.path.open("rb") as f:
                digest = hashlib.file_digest(f, "sha256").hexdigest()
            saved = shortlists.archive_artifact(repository.path, digest)
            with saved.open("rb") as f:
                if hashlib.file_digest(f, "sha256").hexdigest() != digest:
                    raise ConcurrencyConflict("Archived research hash differs")
            settings = json.loads(meta["resolved_settings"])
            source = CombinedSource(
                artifact_path=str(repository.path),
                artifact_sha256=digest,
                generated_at=meta["generated_at_utc"],
                sweep_id=meta["sweep_id"],
                source_fingerprint=settings["source_fingerprint"],
            )
            manifest = CombinedShortlist.publish(
                app_id, source, parameters, store.clock()
            )

            def guard():
                if repository.marker() != marker or preview(connection)[0] != expected:
                    raise ConcurrencyConflict(
                        "Research dataset or review batch changed"
                    )

            with store.connection(True) as connection:
                return shortlists.publish(
                    manifest,
                    expected_pointer=body.expected_pointer,
                    before_activate=guard,
                )
        except ConcurrencyConflict as exc:
            raise HTTPException(409, str(exc)) from exc
        except (ValueError, OSError, duckdb.Error) as exc:
            raise HTTPException(422, str(exc)) from exc

    @router.post(api + "/shortlists/deactivate")
    def deactivate(body: dict):
        try:
            return shortlists.deactivate(expected_pointer=body["expected_pointer"])
        except (KeyError, ValueError, ConcurrencyConflict) as exc:
            raise HTTPException(409, str(exc)) from exc

    @router.get(f"/live/{app_id}")
    def live():
        current = live_jobs.current_snapshot()
        status = live_jobs.status()
        response = HTMLResponse(
            render(
                "combined_twap_live.html",
                app_id=app_id,
                app_label=title,
                root=root,
                api=f"/api/live/{app_id}",
                status=status,
                snapshot=current[0] if current else None,
            )
        )
        response.set_cookie(cookie_name, csrf, httponly=True, samesite="strict")
        return response

    @router.get(f"/api/live/{app_id}/status")
    def live_status():
        return live_jobs.status()

    @router.post(f"/api/live/{app_id}/refresh")
    def refresh(body: dict):
        try:
            manifest = shortlists.active()
            if manifest is None:
                raise ValueError("No active shortlist")
            job, reused = live_jobs.submit(body["request_key"], manifest)
            return dict(
                job_id=job.job_id,
                status=job.status,
                shortlist_version=job.shortlist_version,
                deduplicated=reused,
            )
        except (ValueError, KeyError, ConcurrencyConflict) as exc:
            raise HTTPException(409, str(exc)) from exc

    @router.post(f"/api/live/{app_id}/cancel/{{job_id}}", status_code=202)
    @router.post(f"/api/live/{app_id}/runs/{{job_id}}/cancel", status_code=202)
    def cancel(job_id: str):
        try:
            job = coordinator.cancel_live(job_id, app_id)
            return {
                "job_id": job.job_id,
                "message": "Cancellation requested."
                if job.status in {"pending", "running"}
                else "Job already ended.",
            }
        except (KeyError, ValueError) as exc:
            raise HTTPException(404, str(exc)) from exc

    @router.get(f"/api/live/{app_id}/runs/{{job_id}}/snapshot")
    def snapshot(job_id: str):
        try:
            return live_jobs.snapshot_for_job(job_id)
        except (KeyError, ValueError, FileNotFoundError) as exc:
            raise HTTPException(404, str(exc)) from exc

    return router
