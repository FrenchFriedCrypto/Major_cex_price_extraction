"""Independent HTTP surface for the Low Volatility research application."""
from __future__ import annotations

import csv
import io
import json
import math
from datetime import datetime, timezone

from fastapi import APIRouter, HTTPException, Request
from fastapi.responses import FileResponse, HTMLResponse, RedirectResponse, Response

from .shortlist_reset import build_shortlist_reset_router
from .low_volatility import APP_ID, METHODOLOGY_VERSION, LowVolatilityParameterKey, _paging
from .low_volatility_batches import LowVolatilityBatchPublisher
from .missing_parameters import MissingParameterReviewer
from .navigation import LOW_VOLATILITY_API_ROOT, LOW_VOLATILITY_PAGES
from .research import ResearchUnavailable, ResultPage
from .research_routes import (AnnotationInput, ComparisonInput, MissingParametersInput,
                              ShortlistBatchInput, ShortlistDeactivateInput, escape_csv)
from .review import artifact_check
from .result_filters import default_results_redirect
from .shortlists import ShortlistManifestStore

TITLES = {key: value["label"] for key, value in LOW_VOLATILITY_PAGES.items()}
FILTERS = {"q", "symbol", "window", "prior", "percentile", "horizon", "min_completed",
           "min_mean", "min_median", "min_worst", "min_excess",
           "review_state", "tag", "sort", "direction", "page", "page_size",
           "status", "outcome", "entry_from", "entry_to", "exit_from", "exit_to",
           "expected_exit_from", "expected_exit_to", "return_min", "return_max",
           "exit_reason", "trade_id"}


def _json_safe(value):
    if isinstance(value, float) and not math.isfinite(value):
        return None
    if isinstance(value, dict):
        return {key: _json_safe(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_json_safe(item) for item in value]
    return value


def _utc(value):
    """Render stored instants in UTC; DuckDB may return the host's offset."""
    try:
        instant = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        if instant.tzinfo is None:
            return str(value)
        return instant.astimezone(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")
    except (TypeError, ValueError):
        return str(value)


def build_low_volatility_router(store, repository, render, cookie_name, csrf, clock,
                                shortlists: ShortlistManifestStore):
    router = APIRouter()
    router.include_router(build_shortlist_reset_router(store, "low-volatility"))
    batch_publisher = LowVolatilityBatchPublisher(store, repository, shortlists, clock)
    missing_reviewer = MissingParameterReviewer(
        store, repository, app_id=APP_ID, key_type=LowVolatilityParameterKey,
        methodology_version=METHODOLOGY_VERSION,
    )

    def filters(request):
        return {key: value for key, value in request.query_params.items() if key in FILTERS}

    def annotation_scope(query):
        if not query.get("review_state") and not query.get("tag"):
            return None, None
        if query.get("review_state") == "candidate" and not query.get("tag"):
            excluded = []
            for state in ("reviewing", "shortlisted", "rejected"):
                excluded.extend(LowVolatilityParameterKey(**item).token for item in
                    store.research_annotation_keys(state, app_id=APP_ID))
            return None, excluded
        identities = store.research_annotation_keys(query.get("review_state", ""),
            query.get("tag", ""), app_id=APP_ID)
        return [LowVolatilityParameterKey(**item).token for item in identities], None

    def annotations(rows):
        found = store.research_annotations(keys=[row["key"] for row in rows],
                                           page_size=100, app_id=APP_ID)[0]
        # Old shortened decimal tokens may differ from the current exact
        # token; annotation identity JSON retains the unrounded threshold.
        mapping = {LowVolatilityParameterKey.from_row(item).token: item for item in found}
        for row in rows:
            row["annotation"] = mapping.get(row["key"].token)

    def results_page(query, export_limit=None):
        if query.get("sort") != "review_status":
            return repository.result_page(query, *annotation_scope(query),
                                          limit_override=export_limit)
        requested_page, page_size = _paging(query, export_limit)
        if query.get("direction") not in (None, "", "asc", "desc"):
            raise ValueError("direction must be asc or desc")
        states = [query["review_state"]] if query.get("review_state") else [
            "candidate", "reviewing", "shortlisted", "rejected"]
        if query.get("direction") == "desc" and not query.get("review_state"):
            states.reverse()
        groups = []
        for state in states:
            state_query = {**query, "review_state": state, "sort": "symbol", "page": 1,
                           "page_size": 1}
            scope = annotation_scope(state_query)
            groups.append((state_query, scope, repository.result_page(state_query, *scope).total))
        total = sum(group[2] for group in groups)
        pages = max(1, (total+page_size-1)//page_size)
        page = min(requested_page, pages)
        first, last = (page-1)*page_size, page*page_size
        seen, rows = 0, []
        for state_query, scope, count in groups:
            local_first, local_last = max(0, first-seen), min(count, last-seen)
            if local_first < local_last:
                take = local_last-local_first
                rows.extend(repository.result_page(
                    {**state_query, "page_size": take}, *scope,
                    limit_override=take, offset_override=local_first).rows)
            seen += count
        return ResultPage(rows, total, page, pages, page_size)

    def review_status(row, metadata, tokens, unavailable=None):
        token = LowVolatilityParameterKey.from_row(row).token
        if metadata is None:
            return unavailable or "artifact_unavailable"
        if token not in tokens:
            return "identity_missing"
        if row.get("version") == 0 and row.get("artifact_generated_at") is None:
            return "current"
        if (row.get("artifact_generated_at") != metadata["generated_at_utc"]
                or row.get("methodology_version") != metadata["methodology_version"]
                or (row.get("artifact_sweep_id") is not None
                    and row["artifact_sweep_id"] != metadata.get("sweep_id"))):
            return "artifact_changed"
        return "current"

    def context_for(view, request, token=None):
        query = filters(request)
        context = {"view": view, "title": TITLES.get(view, "Parameter Detail"),
                   "pages": LOW_VOLATILITY_PAGES, "filters": query, "error": None,
                   "utc": _utc,
                   "pager_filters": {key: value for key, value in query.items() if key != "page"},
                   "options": {}, "metadata": None}
        try:
            with repository.stable_artifact():
                context["metadata"] = repository.metadata()
                context.update(_context_data(view, request, query, token, context))
        except (ResearchUnavailable, ValueError) as exc:
            context["error"] = str(exc)
            context["error_title"] = ("Artifact unavailable or incompatible"
                                      if isinstance(exc, ResearchUnavailable) else "Invalid research request")
            context["error_help"] = ("Choose a completed Low Volatility version 1 or 2 artifact through LOW_VOLATILITY_SWEEP_DB_PATH."
                                     if isinstance(exc, ResearchUnavailable) else "Revise or clear the filters and exact identities, then retry.")
            if view == "overview" and isinstance(exc, ResearchUnavailable):
                context["quality"] = repository.quality()
            if view == "notes" and isinstance(exc, ResearchUnavailable):
                context.update(_notes_data(query, None, repository.unavailable_status(exc)))
                context["artifact_error"] = str(exc)
                context["error"] = None
        return context

    def _notes_data(query, metadata, unavailable=None):
        rows, total, page, pages = store.research_annotations(
            state=query.get("review_state", ""), tag=query.get("tag", ""),
            page=query.get("page", 1), app_id=APP_ID)
        tokens = repository.present_tokens([LowVolatilityParameterKey.from_row(item) for item in rows]) if metadata is not None else set()
        for item in rows:
            item["parameter_token"] = LowVolatilityParameterKey.from_row(item).token
            item["artifact_status"] = review_status(item, metadata, tokens, unavailable)
        comparisons = store.saved_comparisons(APP_ID)
        for item in comparisons:
            item["resolved_tokens"] = []
            if metadata is None:
                item["identity_status"] = "Dataset unavailable; identity mapping unknown"
                continue
            try:
                keys = [repository.resolve_token(token) for token in item["parameter_keys"]]
                present = repository.existing_keys(keys)
                if any(key.token not in present for key in keys):
                    item["identity_status"] = "Identity missing from current artifact"
                else:
                    item["resolved_tokens"] = [key.token for key in keys]
                    item["identity_status"] = "current"
            except ValueError:
                item["identity_status"] = "Identity ambiguous or invalid; re-review required"
        return dict(notes=rows, total=total, notes_page=page, notes_pages=pages,
                    saved_comparisons=comparisons,
                    shortlist_batch=batch_publisher.preview_batch(),
                    shortlist_status=shortlists.status(),
                    missing_parameters=missing_reviewer.preview(),
                    shortlist_reset=store.research_shortlist_reset_preview(app_id=APP_ID))

    def _context_data(view, request, query, token, context):
        data = {}
        metadata = context["metadata"]
        if view in {"results", "trades", "compare"}:
            data["options"] = repository.filter_options()
        if view == "overview":
            data["quality"] = repository.quality()
            data["grid"] = json.loads(metadata["parameter_grid_json"])
            data["recent"] = store.research_annotations(page_size=6, app_id=APP_ID)[0]
            tokens = repository.present_tokens([LowVolatilityParameterKey.from_row(item) for item in data["recent"]])
            for item in data["recent"]:
                item["parameter_token"] = LowVolatilityParameterKey.from_row(item).token
                item["artifact_status"] = review_status(item, metadata, tokens)
        elif view == "results":
            data["page"] = results_page(query)
            annotations(data["page"].rows)
        elif view == "detail":
            key = LowVolatilityParameterKey.parse(token)
            data["detail"] = repository.result_detail(key)
            if data["detail"] is None:
                raise HTTPException(404, "parameter identity not found")
            data["annotation"] = store.research_annotation(key, APP_ID)
        elif view == "trades":
            data["page"] = repository.trade_page(query)
        elif view == "compare":
            tokens = list(dict.fromkeys(request.query_params.getlist("key")))
            if len(tokens) > 6:
                raise ValueError("compare supports at most six exact identities")
            keys = [repository.resolve_token(value) for value in tokens]
            data["comparisons"] = [item for item in (repository.result_detail(key) for key in keys) if item]
            data["saved_comparisons"] = store.saved_comparisons(APP_ID)
            focus_token = request.query_params.get("focus")
            focus = repository.resolve_token(focus_token) if focus_token else (keys[0] if keys else None)
            if focus is not None:
                data["focus_key"] = focus
                data["neighborhood"] = repository.neighborhood(
                    focus, request.query_params.get("fixed", "horizon"),
                    request.query_params.get("metric", "mean_return_pct"))
                data["cross_symbol"] = repository.cross_symbol(focus)
                if data["neighborhood"] is None or data["cross_symbol"] is None:
                    raise HTTPException(404, "parameter identity not found")
                x_axis, y_axis = data["neighborhood"]["axes"]
                x_values = sorted({cell[x_axis] for cell in data["neighborhood"]["cells"]})
                y_values = sorted({cell[y_axis] for cell in data["neighborhood"]["cells"]})
                lookup = {(cell[x_axis], cell[y_axis]): cell for cell in data["neighborhood"]["cells"]}
                data["neighborhood_matrix"] = {
                    "x_axis": x_axis, "y_axis": y_axis, "y_values": y_values,
                    "rows": [{"value": value, "cells": [lookup[(value, other)] for other in y_values]}
                             for value in x_values]}
            data["compare_fixed"] = request.query_params.get("fixed", "horizon")
            data["compare_metric"] = request.query_params.get("metric", "mean_return_pct")
        elif view == "notes":
            data.update(_notes_data(query, metadata))
        return data

    def html(view, request, token=None):
        context = context_for(view, request, token)
        response = HTMLResponse(render("low_volatility.html", **context))
        response.set_cookie(cookie_name, csrf, httponly=True, samesite="strict")
        return response

    @router.get("/research/low-volatility")
    def root():
        return RedirectResponse("/research/low-volatility/overview", status_code=307)

    @router.get("/research/low-volatility/detail/{token}", response_class=HTMLResponse)
    def detail(token: str, request: Request):
        return html("detail", request, token)

    @router.get("/research/low-volatility/trade-viewer/{token}", response_class=HTMLResponse)
    def viewer_page(token: str, request: Request):
        key = LowVolatilityParameterKey.parse(token)
        unavailable = None
        try:
            if repository.result_detail(key) is None:
                raise HTTPException(404, "parameter identity not found")
        except ResearchUnavailable as exc:
            unavailable = str(exc)
        response = HTMLResponse(render("low_volatility_trade_viewer.html", key=key,
            unavailable=unavailable, title="Trade Viewer", pages=LOW_VOLATILITY_PAGES))
        response.set_cookie(cookie_name, csrf, httponly=True, samesite="strict")
        return response

    @router.get("/research/low-volatility/{view}", response_class=HTMLResponse)
    def page(view: str, request: Request):
        if view not in TITLES:
            raise HTTPException(404)
        if view == "results":
            redirect = default_results_redirect(request)
            if redirect is not None:
                return redirect
        return html(view, request)

    @router.get(f"{LOW_VOLATILITY_API_ROOT}/results")
    def results(request: Request):
        try:
            with repository.stable_artifact():
                page = results_page(filters(request))
                annotations(page.rows)
                payload = {"total": page.total, "page": page.page,
                    "rows": [{**{k: v for k, v in row.items() if k != "key"},
                              "parameter_token": row["key"].token} for row in page.rows]}
            return payload
        except ResearchUnavailable as exc:
            raise HTTPException(503, str(exc)) from exc

    @router.get(f"{LOW_VOLATILITY_API_ROOT}/detail/{{token}}")
    def parameter_detail(token: str):
        try:
            detail = repository.result_detail(repository.resolve_token(token))
            if detail is None:
                raise HTTPException(404, "parameter identity not found")
            return detail
        except ResearchUnavailable as exc:
            raise HTTPException(503, str(exc)) from exc

    @router.get(f"{LOW_VOLATILITY_API_ROOT}/neighborhood/{{token}}")
    def neighborhood(token: str, fixed: str = "horizon", metric: str = "mean_return_pct"):
        try:
            with repository.stable_artifact():
                payload = repository.neighborhood(repository.resolve_token(token), fixed, metric)
            if payload is None:
                raise HTTPException(404, "parameter identity not found")
            return payload
        except ResearchUnavailable as exc:
            raise HTTPException(503, str(exc)) from exc

    @router.get(f"{LOW_VOLATILITY_API_ROOT}/cross-symbol/{{token}}")
    def cross_symbol(token: str):
        try:
            with repository.stable_artifact():
                payload = repository.cross_symbol(repository.resolve_token(token))
            if payload is None:
                raise HTTPException(404, "parameter identity not found")
            return payload
        except ResearchUnavailable as exc:
            raise HTTPException(503, str(exc)) from exc

    @router.get(f"{LOW_VOLATILITY_API_ROOT}/trades")
    def trades(request: Request):
        try:
            with repository.stable_artifact():
                page = repository.trade_page(filters(request))
            return {"total": page.total, "page": page.page, "page_size": page.page_size,
                    "rows": [{**{name: value for name, value in row.items() if name != "key"},
                              "parameter_token": row["key"].token} for row in page.rows]}
        except ResearchUnavailable as exc:
            raise HTTPException(503, str(exc)) from exc

    @router.get(f"{LOW_VOLATILITY_API_ROOT}/trade/{{parameter_trade_id}}")
    def trade_detail(parameter_trade_id: str):
        try:
            row = repository.trade_detail(parameter_trade_id)
            if row is None:
                raise HTTPException(404, "parameter trade not found")
            return {**{name: value for name, value in row.items() if name != "key"},
                    "parameter_token": row["key"].token}
        except ResearchUnavailable as exc:
            raise HTTPException(503, str(exc)) from exc

    @router.get(f"{LOW_VOLATILITY_API_ROOT}/quality")
    def quality():
        return repository.quality()

    @router.get(f"{LOW_VOLATILITY_API_ROOT}/trade-viewer/{{token}}")
    def viewer(token: str):
        try:
            payload = repository.viewer(LowVolatilityParameterKey.parse(token))
            if payload is None:
                raise HTTPException(404, "parameter identity not found")
            return payload
        except ResearchUnavailable as exc:
            raise HTTPException(503, str(exc)) from exc

    @router.get(f"{LOW_VOLATILITY_API_ROOT}/trade-viewer/{{token}}/candles")
    def candles(token: str, timeframe: str = "1d", start: str = "", end: str = ""):
        try:
            payload = repository.candles(LowVolatilityParameterKey.parse(token), start, end, timeframe)
            if payload is None:
                raise HTTPException(404, "parameter identity not found")
            return payload
        except ResearchUnavailable as exc:
            raise HTTPException(503, str(exc)) from exc

    @router.get(f"{LOW_VOLATILITY_API_ROOT}/annotation/{{token}}")
    def annotation(token: str):
        key = LowVolatilityParameterKey.parse(token)
        row = store.research_annotation(key, APP_ID) or {
            "app_id": APP_ID, "parameter_token": key.token, "state": "candidate",
            "note": "", "tags": [], "version": 0}
        try:
            with repository.stable_artifact():
                meta = repository.metadata()
                tokens = repository.present_tokens([key])
            row["artifact_status"] = review_status({**row, **{field: getattr(key, field) for field in (
                "symbol", "volatility_window_days", "minimum_prior_history_windows",
                "percentile_threshold_pct", "forward_horizon_days")}}, meta, tokens)
        except ResearchUnavailable as exc:
            row["artifact_status"] = repository.unavailable_status(exc)
        return row

    @router.post(f"{LOW_VOLATILITY_API_ROOT}/annotation/{{token}}")
    def save_annotation(token: str, body: AnnotationInput):
        key = LowVolatilityParameterKey.parse(token)
        saved = store.research_annotation(key, APP_ID)
        check = None
        try:
            check = artifact_check(repository.path)
            with repository.stable_artifact():
                exists = repository.result_detail(key) is not None
                metadata = repository.metadata() if exists else None
        except ResearchUnavailable as exc:
            if saved is None or repository.unavailable_status(exc) == "artifact_replaced":
                raise HTTPException(503, str(exc)) from exc
            metadata = None
            check = None
        if metadata is None and saved is None:
            raise HTTPException(404, "parameter identity not found")
        try:
            return store.save_research_annotation(key, body.state, body.note, body.tags,
                body.expected_version,
                metadata["generated_at_utc"] if metadata else saved["artifact_generated_at"],
                metadata["methodology_version"] if metadata else saved["methodology_version"],
                app_id=APP_ID, artifact_sweep_id=metadata.get("sweep_id") if metadata else saved.get("artifact_sweep_id"),
                preserve_provenance=body.preserve_provenance, before_commit=check)
        except ResearchUnavailable as exc:
            raise HTTPException(503, str(exc)) from exc

    @router.post(f"{LOW_VOLATILITY_API_ROOT}/annotations/shortlist-matching")
    def shortlist_matching(request: Request):
        query = filters(request)
        # Review sorting affects order, not the matching identity population.
        if query.get("sort") == "review_status":
            query["sort"] = "symbol"
        try:
            check = artifact_check(repository.path)
            with repository.stable_artifact():
                keys, metadata = repository.matching_result_keys(query, *annotation_scope(query))
            return store.shortlist_research_annotations(keys,
                artifact_generated_at=metadata["generated_at_utc"],
                methodology_version=metadata["methodology_version"], artifact_sweep_id=metadata.get("sweep_id"),
                app_id=APP_ID, before_commit=check)
        except ResearchUnavailable as exc:
            raise HTTPException(503, str(exc)) from exc

    @router.post(f"{LOW_VOLATILITY_API_ROOT}/comparison")
    def save_comparison(body: ComparisonInput):
        try:
            with repository.stable_artifact():
                keys = [repository.resolve_token(token) for token in body.parameter_keys]
                if any(repository.result_detail(key) is None for key in keys):
                    raise HTTPException(404, "parameter identity not found")
        except ResearchUnavailable as exc:
            raise HTTPException(503, str(exc)) from exc
        return store.save_comparison(body.comparison_id, body.name,
                                     [key.token for key in keys], body.expected_version, app_id=APP_ID)

    @router.get(f"{LOW_VOLATILITY_API_ROOT}/annotations/missing")
    def missing_parameters_preview():
        return missing_reviewer.preview()

    @router.post(f"{LOW_VOLATILITY_API_ROOT}/annotations/mark-missing")
    def mark_all_missing_parameters(body: MissingParametersInput):
        try:
            return missing_reviewer.apply(body.snapshot_id)
        except ResearchUnavailable as exc:
            raise HTTPException(503, str(exc)) from exc

    @router.get(f"{LOW_VOLATILITY_API_ROOT}/shortlists/batch")
    def shortlist_batch():
        return batch_publisher.preview_batch()

    @router.post(f"{LOW_VOLATILITY_API_ROOT}/shortlists/batch/publish", status_code=201)
    def publish_shortlist_batch(body: ShortlistBatchInput):
        try:
            manifest = batch_publisher.publish_batch(**body.model_dump())
            return {"manifest": manifest.model_dump(mode="json"), "active": True,
                    "message": f"Reviewed and published {len(manifest.parameters)} Low Volatility parameters. The previous snapshot is retained."}
        except ResearchUnavailable as exc:
            raise HTTPException(503, str(exc)) from exc
        except OSError as exc:
            raise HTTPException(503, "Could not save the research snapshot. The published snapshot was not replaced; check storage and retry.") from exc

    @router.post(f"{LOW_VOLATILITY_API_ROOT}/shortlists/deactivate")
    def deactivate_shortlist(body: ShortlistDeactivateInput):
        pointer = shortlists.deactivate(expected_pointer=body.expected_pointer)
        return {"active": False, "deactivated_at": pointer.updated_at,
                "message": "Active Low Volatility shortlist deactivated; version files retained."}

    @router.get(f"{LOW_VOLATILITY_API_ROOT}/shortlists/versions/{{shortlist_version}}/artifact")
    def shortlist_artifact(shortlist_version: str):
        try:
            manifest = shortlists.manifest(shortlist_version)
        except FileNotFoundError as exc:
            raise HTTPException(404, str(exc)) from exc
        path = shortlists.artifact_path(manifest.source_artifact.artifact_sha256)
        if not path.is_file():
            raise HTTPException(404, "This publication has no saved research dataset.")
        return FileResponse(path, filename=f"low-volatility-{shortlist_version[:12]}.duckdb",
                            media_type="application/octet-stream")

    @router.get(f"{LOW_VOLATILITY_API_ROOT}/shortlists/versions/{{shortlist_version}}/review")
    def shortlist_review(shortlist_version: str):
        try:
            manifest = shortlists.manifest(shortlist_version)
            review = json.loads(shortlists.review_path(shortlist_version).read_text(encoding="utf-8"))
        except FileNotFoundError as exc:
            raise HTTPException(404, "This publication has no saved batch review.") from exc
        except (OSError, json.JSONDecodeError) as exc:
            raise HTTPException(503, "Saved batch review could not be validated.") from exc
        try:
            batch_publisher.validate_receipt(manifest, review)
        except (ValueError, TypeError, KeyError) as exc:
            raise HTTPException(503, "Saved batch review failed its integrity check.") from exc
        return review

    @router.get(f"{LOW_VOLATILITY_API_ROOT}/shortlists/versions/{{shortlist_version}}")
    def shortlist_version(shortlist_version: str):
        try:
            return shortlists.manifest(shortlist_version).model_dump(mode="json")
        except FileNotFoundError as exc:
            raise HTTPException(404, str(exc)) from exc

    @router.get(f"{LOW_VOLATILITY_API_ROOT}/export/{{kind}}")
    def export(kind: str, request: Request, format: str = "csv"):
        if kind not in {"results", "trades"} or format not in {"csv", "json"}:
            raise ValueError("invalid export kind or format")
        query = filters(request)
        query["page"] = 1
        try:
            with repository.stable_artifact():
                metadata = repository.metadata()
                page = (results_page(query, export_limit=10000)
                        if kind == "results" else repository.trade_page(query, limit_override=10000))
        except ResearchUnavailable as exc:
            raise HTTPException(503, str(exc)) from exc
        rows = _json_safe([{**{key: value for key, value in row.items() if key not in {"key", "annotation"}},
                 "parameter_token": row["key"].token,
                 "artifact_sweep_id": metadata.get("sweep_id"),
                 "artifact_generated_at_utc": metadata["generated_at_utc"]} for row in page.rows])
        truncated = page.total > len(rows)
        provenance = {"artifact_path": str(repository.path),
                      "storage_schema_version": metadata["storage_schema_version"],
                      "methodology_version": metadata["methodology_version"],
                      "generated_at_utc": metadata["generated_at_utc"],
                      "sweep_id": metadata.get("sweep_id")}
        if format == "json":
            content = json.dumps(_json_safe({"schema_version": 1, "exported_at": clock().isoformat(),
                "total_matching": page.total, "exported_rows": len(rows),
                "truncated": truncated, "filters": query, "source_artifact": provenance,
                "rows": rows}), allow_nan=False, default=str)
            media = "application/json"
        else:
            output = io.StringIO(newline="")
            writer = csv.DictWriter(output, fieldnames=list(rows[0]) if rows else ["parameter_token"])
            writer.writeheader()
            for row in rows:
                writer.writerow({key: escape_csv(value) for key, value in row.items()})
            content, media = output.getvalue(), "text/csv"
        return Response(content, media_type=media, headers={
            "Content-Disposition": f'attachment; filename="low-volatility-{kind}.{format}"',
            "X-Export-Truncated": str(truncated).lower(), "X-Export-Limit": "10000",
            "X-Export-Total-Matching": str(page.total), "X-Exported-Rows": str(len(rows)),
            "X-Artifact-Sweep-Id": str(metadata.get("sweep_id") or "legacy-v1"),
            "X-Artifact-Generated-At": str(metadata["generated_at_utc"])})

    return router
