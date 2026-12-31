"""Research review, immutable publication and stored Signals routes."""

from fastapi import APIRouter, HTTPException, Query
from fastapi.responses import HTMLResponse, RedirectResponse, FileResponse
from hashlib import file_digest
from pydantic import BaseModel, ConfigDict, Field

from .navigation import RESEARCH_APPS
from .research import ResearchUnavailable
from .study_contracts import StudyShortlist, canonical_hash
from .db import ConcurrencyConflict


class PublishInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    parameters: list[str] = Field(min_length=1, max_length=100)
    batch: str = Field(pattern=r"^[0-9a-f]{64}$")
    expected_pointer: str = Field(pattern=r"^[0-9a-f]{64}$")


class PointerInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    expected_pointer: str = Field(pattern=r"^[0-9a-f]{64}$")


class RefreshInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    request_key: str = Field(min_length=1, max_length=160)


def build_study_router(
    app_id,
    repository,
    render,
    store,
    shortlists,
    live_jobs,
    coordinator,
    cookie_name,
    csrf,
):
    router = APIRouter()
    root = f"/research/{app_id}"
    api = f"/api/research/{app_id}"
    pages = RESEARCH_APPS[app_id]["pages"]

    def preview(tokens):
        parameters, source = repository.publication_inputs(tokens)
        summary = {
            "parameters": list(tokens),
            "source": source.model_dump(mode="json"),
            "identities": [p.model_dump(mode="json") for p in parameters],
            "expected_pointer": shortlists.pointer_fingerprint(),
        }
        summary["batch"] = canonical_hash(summary)
        return summary, parameters, source

    def selected_tokens(parameters):
        return tuple(
            dict.fromkeys(t.strip() for t in parameters.split(",") if t.strip())
        )

    def html_response(template, **context):
        response = HTMLResponse(render(template, **context))
        response.set_cookie(cookie_name, csrf, httponly=True, samesite="strict")
        return response

    def comparison(parameters):
        tokens = tuple(
            dict.fromkeys(
                token.strip() for token in parameters.split(",") if token.strip()
            )
        )
        if len(tokens) > 6 or any(len(token) > 200 for token in tokens):
            raise HTTPException(422, "Compare at most six exact parameter IDs")
        if not tokens:
            repository.overview()
            return {"total": 0, "rows": []}
        result = repository.results(tokens=tokens)
        found = {row["parameter_id"] for row in result["rows"]}
        result["missing_parameters"] = [token for token in tokens if token not in found]
        return result

    def read(view, page, minimum, parameter, parameters):
        if view == "overview":
            return repository.overview()
        if view == "results":
            return repository.results(page=page, minimum=minimum)
        if view == "trades":
            return repository.trades(page=page, parameter=parameter)
        if view == "notes":
            tokens = selected_tokens(parameters)
            return {
                "publication": shortlists.status(),
                "pointer": shortlists.pointer_fingerprint(),
                "preview": preview(tokens)[0] if tokens else None,
            }
        return comparison(parameters)

    @router.get(root)
    def landing():
        return RedirectResponse(pages["overview"]["href"], status_code=303)

    @router.get(root + "/{view}", response_class=HTMLResponse)
    def html(
        view: str,
        page: int = Query(1, ge=1, le=1_000_000),
        minimum: int = Query(0, ge=0),
        parameter: str = Query("", max_length=200),
        parameters: str = Query("", max_length=20100),
    ):
        if view not in pages:
            raise HTTPException(404, "Unsupported research page")
        try:
            payload = read(view, page, minimum, parameter, parameters)
            unavailable = None
        except (ResearchUnavailable, ValueError, OSError) as exc:
            payload, unavailable = None, str(exc)
        return html_response(
            "research_study.html",
            app_id=app_id,
            app_label=repository.study.label,
            root=root,
            api=api,
            pages=pages,
            view=view,
            producer=repository.study.producer,
            artifact_path=str(repository.path),
            payload=payload,
            unavailable=unavailable,
            minimum=minimum,
            parameter=parameter,
            parameters=parameters,
            publication=shortlists.status() if view == "notes" else None,
            pointer=shortlists.pointer_fingerprint() if view == "notes" else None,
        )

    @router.get(api + "/{view}")
    def data(
        view: str,
        page: int = Query(1, ge=1, le=1_000_000),
        minimum: int = Query(0, ge=0),
        parameter: str = Query("", max_length=200),
        parameters: str = Query("", max_length=20100),
    ):
        if view not in pages:
            raise HTTPException(404, "Unsupported research page")
        try:
            return read(view, page, minimum, parameter, parameters)
        except ResearchUnavailable as exc:
            raise HTTPException(503, str(exc)) from exc

    @router.get(api + "/shortlists/batch")
    def batch(parameters: str = Query(..., max_length=20100)):
        try:
            return preview(selected_tokens(parameters))[0]
        except (ResearchUnavailable, ValueError, OSError) as exc:
            raise HTTPException(409, str(exc)) from exc

    @router.post(api + "/shortlists/publish", status_code=201)
    def publish(body: PublishInput):
        try:
            marker = repository._marker()
            expected, parameters, source = preview(tuple(body.parameters))
            if (
                expected["batch"] != body.batch
                or expected["expected_pointer"] != body.expected_pointer
            ):
                raise ConcurrencyConflict(
                    "Research selection or active publication changed; preview again"
                )
            archived = shortlists.archive_artifact(
                repository.path, source.artifact_sha256
            )
            with archived.open("rb") as f:
                if file_digest(f, "sha256").hexdigest() != source.artifact_sha256:
                    raise ConcurrencyConflict(
                        "Archived artifact does not match reviewed source"
                    )
            manifest = StudyShortlist.publish(app_id, source, parameters, store.clock())

            def guard():
                if repository._marker() != marker:
                    raise ConcurrencyConflict(
                        "Research artifact changed; preview again"
                    )

            with store.connection(True):
                published = shortlists.publish(
                    manifest,
                    expected_pointer=body.expected_pointer,
                    review=expected,
                    before_activate=guard,
                )
            return {"manifest": published}
        except ConcurrencyConflict as exc:
            raise HTTPException(409, str(exc)) from exc
        except (ResearchUnavailable, ValueError, OSError) as exc:
            raise HTTPException(422, str(exc)) from exc

    @router.post(api + "/shortlists/deactivate")
    def deactivate(body: PointerInput):
        return shortlists.deactivate(expected_pointer=body.expected_pointer)

    @router.get(api + "/shortlists/versions/{version}")
    def version(version: str):
        try:
            return shortlists.manifest(version)
        except (ValueError, FileNotFoundError) as exc:
            raise HTTPException(404, str(exc)) from exc

    @router.get(api + "/shortlists/versions/{version}/artifact")
    def archive(version: str):
        manifest = version_manifest(version)
        path = shortlists.artifact_path(manifest.source_artifact.artifact_sha256)
        if not path.is_file():
            raise HTTPException(404, "Archived artifact is missing")
        return FileResponse(path, filename=path.name)

    @router.get(api + "/shortlists/versions/{version}/review")
    def review(version: str):
        version_manifest(version)
        path = shortlists.review_path(version)
        if not path.is_file():
            raise HTTPException(404, "Archived review is missing")
        return FileResponse(path, media_type="application/json")

    def version_manifest(version):
        try:
            return shortlists.manifest(version)
        except (ValueError, FileNotFoundError) as exc:
            raise HTTPException(404, str(exc)) from exc

    router.include_router(
        build_study_signal_router(
            app_id,
            repository.study.label,
            render,
            shortlists,
            live_jobs,
            coordinator,
            cookie_name,
            csrf,
        )
    )
    return router


def build_study_signal_router(
    app_id, label, render, shortlists, live_jobs, coordinator, cookie_name, csrf
):
    """Stored Signals view for newer apps without legacy manual tracking."""
    router = APIRouter()
    root = f"/research/{app_id}"
    live_api = f"/api/live/{app_id}"

    @router.get(f"/live/{app_id}", response_class=HTMLResponse)
    def live_page():
        current = live_jobs.current_snapshot()
        response = HTMLResponse(
            render(
                "research_study_live.html",
                app_id=app_id,
                app_label=label,
                api=live_api,
                root=root,
                status=live_jobs.status(),
                snapshot=current[0] if current else None,
            )
        )
        response.set_cookie(cookie_name, csrf, httponly=True, samesite="strict")
        return response

    @router.get(live_api + "/status")
    def live_status():
        return live_jobs.status()

    @router.post(live_api + "/refresh", status_code=202)
    def refresh(body: RefreshInput):
        try:
            manifest = shortlists.active()
            if manifest is None:
                raise ValueError("Publish a shortlist first")
            job, reused = live_jobs.submit(body.request_key, manifest)
            return {"job": job, "reused": reused}
        except ValueError as exc:
            raise HTTPException(409, str(exc)) from exc

    @router.get(live_api + "/runs/{job_id}")
    def run(job_id: str):
        try:
            return live_jobs.job(job_id)
        except ValueError as exc:
            raise HTTPException(404, str(exc)) from exc

    @router.get(live_api + "/runs/{job_id}/snapshot")
    def snapshot(job_id: str):
        try:
            return live_jobs.snapshot_for_job(job_id)
        except (ValueError, FileNotFoundError) as exc:
            raise HTTPException(404, str(exc)) from exc

    @router.get(live_api + "/snapshot/current")
    def current_snapshot():
        current = live_jobs.current_snapshot()
        if current is None:
            raise HTTPException(404, "No completed current snapshot")
        return current[0]

    @router.post(live_api + "/runs/{job_id}/cancel")
    def cancel(job_id: str):
        try:
            return coordinator.cancel_live(job_id, app_id)
        except ValueError as exc:
            raise HTTPException(404, str(exc)) from exc

    return router
