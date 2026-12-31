"""App-scoped HTTP interface for the dip research artifact."""
from __future__ import annotations

import csv
import io
import json
import math
from urllib.parse import urlencode

from fastapi import APIRouter, HTTPException, Request
from fastapi.responses import FileResponse, HTMLResponse, RedirectResponse, Response

from .shortlist_reset import build_shortlist_reset_router
from .dip import METHODOLOGY_VERSION, NUMERIC_FILTERS, DipParameterKey, DipRepository
from .dip_batches import DipBatchPublisher
from .missing_parameters import MissingParameterReviewer
from .navigation import research_pages
from .research import ResearchUnavailable
from .research_routes import (AnnotationInput, ComparisonInput, MissingParametersInput,
                              ShortlistBatchInput, ShortlistDeactivateInput, escape_csv)
from .review import artifact_check
from .result_filters import default_results_redirect
from .shortlists import ShortlistManifestStore
from .trade_viewer import CandleRepository, CandleUnavailable

CHART_METRICS = {"return_pct": "Return %", "rolling_mean_pct": "Trailing mean %",
                 "cumulative_pct": "Illustrative cumulative %", "drawdown_pct": "Illustrative drawdown %"}


def _plot_points(points, field, bounds, total):
    low, high = bounds
    if low is None:
        return ""
    span = high-low or 1.0

    def ordinate(value):
        if high == low:
            return 96.0
        # Halve the finite endpoints when subtraction would overflow.
        fraction = ((value/2-low/2)/(high/2-low/2) if not math.isfinite(span)
                    else (value-low)/span)
        return 168 - 144*fraction

    return " ".join(f"{24 + 672*(point['index']-1)/max(1,total-1):.2f},"
                    f"{ordinate(point[field]):.2f}"
                    for point in points if point[field] is not None)


def _prepare_charts(details):
    for detail in details:
        analytics = detail["analytics"]
        detail["chart_paths"] = {
            field: _plot_points(analytics["points"], field, analytics["bounds"][field],
                                analytics["total_points"]) for field in CHART_METRICS}
    overlays = {}
    for field in CHART_METRICS:
        ranges = [d["analytics"]["bounds"][field] for d in details]
        lows = [item[0] for item in ranges if item[0] is not None]
        highs = [item[1] for item in ranges if item[1] is not None]
        bounds = [min(lows), max(highs)] if lows else [None, None]
        overlays[field] = [_plot_points(d["analytics"]["points"], field, bounds,
                                        d["analytics"]["total_points"]) for d in details]
    return overlays


def build_dip_router(store, repository: DipRepository, candles: CandleRepository,
                     render, cookie_name: str, csrf: str, clock,
                     shortlists: ShortlistManifestStore):
    APP_ID = repository.app_id
    API_ROOT = f"/api/research/{APP_ID}"
    PAGE_ROOT = f"/research/{APP_ID}"
    DIP_PAGES = research_pages(APP_ID)
    base_render = render

    def render(template, **context):
        context.update(intraday_app_id=APP_ID, intraday_label=repository.label)
        return base_render(template, **context)

    router = APIRouter()
    router.include_router(build_shortlist_reset_router(store, APP_ID))
    batch_publisher = DipBatchPublisher(store, repository, shortlists, clock)
    missing_reviewer = MissingParameterReviewer(
        store, repository, app_id=APP_ID, key_type=DipParameterKey,
        methodology_version=METHODOLOGY_VERSION)

    def get_key(token: str) -> DipParameterKey:
        key = DipParameterKey.parse(token)
        if key.analysis not in repository.analyses:
            raise ValueError("parameter belongs to another intraday application")
        return key

    def require_parameter(key: DipParameterKey) -> None:
        if not repository.parameter_exists(key):
            raise HTTPException(404, "dip parameter not found")

    def annotation_keys(request: Request):
        state = request.query_params.get("review_state", "")
        tag = request.query_params.get("tag", "")
        if not state and not tag:
            return None, None
        if state == "candidate" and not tag:
            return None, [DipParameterKey(**identity)
                          for other in ("reviewing", "shortlisted", "rejected")
                          for identity in store.research_annotation_keys(other, app_id=APP_ID)]
        return [DipParameterKey(**identity) for identity in
                store.research_annotation_keys(state, tag, app_id=APP_ID)], None

    def annotate(rows):
        if not rows:
            return
        annotations = store.research_annotations(
            keys=[row["key"] for row in rows], page_size=100, app_id=APP_ID)[0]
        by_token = {item["parameter_token"]: item for item in annotations}
        for row in rows:
            row["annotation"] = by_token.get(row["key"].token)

    def review_sort_states():
        return [
            (DipParameterKey(**identity), state)
            for state in ("reviewing", "shortlisted", "rejected")
            for identity in store.research_annotation_keys(state, app_id=APP_ID)
        ]

    def result_page(query, request, review_states=None):
        if query.get("sort") == "review_state" and review_states is None:
            review_states = review_sort_states()
        return repository.result_page(
            query, *annotation_keys(request), review_states=review_states or ())

    def page_payload(view: str, request: Request):
        query = dict(request.query_params)
        if view == "overview":
            return repository.overview()
        if view == "results":
            result = result_page(query, request)
            annotate(result.rows)
            return result
        if view == "trades":
            token = request.query_params.get("token")
            key = get_key(token) if token else None
            if key:
                require_parameter(key)
            return repository.trade_page(query, key)
        if view == "compare":
            keys = [get_key(token) for token in request.query_params.getlist("key")]
            saved = store.saved_comparisons(APP_ID)
            try:
                details = repository.comparison(keys)
            except ResearchUnavailable as exc:
                return {"comparisons": [], "saved_comparisons": saved,
                        "artifact_error": str(exc)}
            heat_key = get_key(query["heat_key"]) if query.get("heat_key") else (keys[0] if keys else None)
            if heat_key is not None and heat_key not in keys:
                raise ValueError("heatmap identity must be in the comparison")
            metric = query.get("heat_metric", "mean")
            overlays = _prepare_charts(details)
            return {"comparisons": details, "chart_overlays": overlays,
                    "heatmap": repository.heatmap(heat_key, metric) if heat_key else None,
                    "cross_symbol": repository.cross_symbol(heat_key) if heat_key else None,
                    "distribution": repository.comparison_distributions(details),
                    "chart_metrics": CHART_METRICS,
                    "saved_comparisons": saved}
        if view == "notes":
            rows, total, page, pages = store.research_annotations(
                state=query.get("review_state", ""), tag=query.get("tag", ""),
                query=query.get("q", ""), page=query.get("page", 1),
                page_size=query.get("page_size", 25), app_id=APP_ID)
            batch = batch_publisher.preview_batch()
            missing = missing_reviewer.preview()
            current = repository.overview()
            generated = str(current["metadata"]["generated_at_utc"]) if current["available"] else None
            valid_keys = []
            for row in rows:
                try:
                    key = DipParameterKey.from_row(row)
                    if key.token != row["parameter_token"]:
                        raise ValueError("saved token differs from identity")
                    valid_keys.append(key)
                except (KeyError, TypeError, ValueError):
                    row["identity_invalid"] = True
            present = None
            if current["available"]:
                try:
                    present = repository.existing_keys(valid_keys)
                except ResearchUnavailable as exc:
                    current = {"available": False, "error": str(exc)}
                    generated = None
            for row in rows:
                row["stale"] = bool(generated and row["artifact_generated_at"] != generated)
                row["presence"] = ("unknown" if not current["available"] else
                                   "invalid" if row.get("identity_invalid") else
                                   "present" if row["parameter_token"] in present else "missing")
            return {"rows": rows, "total": total, "page": page, "pages": pages,
                    "artifact_generated_at": generated,
                    "artifact_error": current.get("error") if not current["available"] else None,
                    "shortlist_batch": batch, "missing_parameters": missing,
                    "shortlist_reset": store.research_shortlist_reset_preview(app_id=APP_ID),
                    "saved_comparisons": store.saved_comparisons(APP_ID)}
        raise HTTPException(404)

    @router.get(PAGE_ROOT)
    def root():
        return RedirectResponse(PAGE_ROOT + "/overview")

    @router.get(PAGE_ROOT + "/detail/{token}", response_class=HTMLResponse)
    def detail_page(token: str, request: Request):
        key = get_key(token)
        try:
            payload = repository.result_detail(key)
            if payload is None:
                raise HTTPException(404, "dip parameter not found")
            _prepare_charts([payload])
            decisions = repository.candidate_page(key, dict(request.query_params))
            trades = repository.trade_page({"page_size": 25, "sort": "entry", "direction": "desc"}, key)
            annotation = store.research_annotation(key, APP_ID)
            generated = str(repository.metadata()["generated_at_utc"])
            if annotation:
                annotation["stale"] = annotation["artifact_generated_at"] != generated
        except ResearchUnavailable as exc:
            raise HTTPException(503, str(exc)) from exc
        response = HTMLResponse(render("dip.html", title=key.label, view="detail",
                                       dip_pages=DIP_PAGES, payload=payload, unavailable=None,
                                       decision_page=decisions, trade_page=trades,
                                       annotation=annotation, filters=dict(request.query_params), options={},
                                       chart_metrics=CHART_METRICS,
                                       page_query=urlencode([(name, value) for name, value in
                                           request.query_params.multi_items() if name != "page"])))
        response.set_cookie(cookie_name, csrf, httponly=True, samesite="strict")
        return response

    @router.get(PAGE_ROOT + "/trade-viewer/{token}", response_class=HTMLResponse)
    def trade_viewer_page(token: str):
        key = get_key(token)
        unavailable, source_cutoff = None, None
        try:
            require_parameter(key)
            source_cutoff = repository.metadata()["source_cutoff_utc"]
        except ResearchUnavailable as exc:
            unavailable = str(exc)
        response = HTMLResponse(render("dip_trade_viewer.html", title=f"{key.label} Trade Viewer",
                                       key=key, dip_pages=DIP_PAGES, unavailable=unavailable,
                                       source_cutoff=source_cutoff))
        response.set_cookie(cookie_name, csrf, httponly=True, samesite="strict")
        return response

    @router.get(PAGE_ROOT + "/{view}", response_class=HTMLResponse)
    def page(view: str, request: Request):
        if view not in DIP_PAGES:
            raise HTTPException(404)
        if view == "results":
            redirect = default_results_redirect(request, worst="min_min", completed="min_closed")
            if redirect is not None:
                return redirect
        try:
            if view == "notes":
                with repository.reuse_hashes_for_page_preview():
                    payload = page_payload(view, request)
            else:
                payload = page_payload(view, request)
            options = {}
            if view in {"results", "trades", "compare"}:
                try:
                    options = repository.filter_options()
                except ResearchUnavailable as exc:
                    if view != "compare":
                        raise
                    payload["artifact_error"] = str(exc)
            unavailable, error_title = None, None
        except ResearchUnavailable as exc:
            payload, options, unavailable, error_title = None, {}, str(exc), "Dip data unavailable"
        except ValueError as exc:
            payload, options, unavailable, error_title = None, {}, str(exc), "Invalid Dip selection"
        response = HTMLResponse(render("dip.html", title=DIP_PAGES[view]["label"], view=view,
                                       dip_pages=DIP_PAGES, payload=payload, unavailable=unavailable,
                                       error_title=error_title,
                                       filters=dict(request.query_params), options=options, annotation=None,
                                       advanced_active=bool(request.query_params.get("max_mean")) or any(
                                           request.query_params.get(f"{bound}_{name}")
                                           for name in NUMERIC_FILTERS if name != "mean" for bound in ("min", "max")
                                           if (bound, name) not in {("min", "min"), ("min", "median")}),
                                       page_query=urlencode([(name, value) for name, value in
                                           request.query_params.multi_items() if name != "page"])))
        response.set_cookie(cookie_name, csrf, httponly=True, samesite="strict")
        return response

    @router.get(API_ROOT + "/section/{view}")
    def section(view: str, request: Request):
        try:
            return page_payload(view, request)
        except ResearchUnavailable as exc:
            raise HTTPException(503, str(exc)) from exc

    @router.get(API_ROOT + "/overview")
    def overview():
        return repository.overview()

    @router.get(API_ROOT + "/filters")
    def filters():
        try:
            return repository.filter_options()
        except ResearchUnavailable as exc:
            raise HTTPException(503, str(exc)) from exc

    @router.get(API_ROOT + "/results")
    def results(request: Request):
        try:
            return result_page(dict(request.query_params), request)
        except ResearchUnavailable as exc:
            raise HTTPException(503, str(exc)) from exc

    @router.get(API_ROOT + "/detail/{token}")
    def detail(token: str):
        try:
            result = repository.result_detail(get_key(token))
            if result is None:
                raise HTTPException(404, "dip parameter not found")
            return result
        except ResearchUnavailable as exc:
            raise HTTPException(503, str(exc)) from exc

    @router.get(API_ROOT + "/audit/{token}")
    def audit(token: str, selection_status: str = "", page: int = 1, page_size: int = 25):
        key = get_key(token)
        try:
            require_parameter(key)
            return repository.candidate_page(key, {"selection_status": selection_status,
                                                   "page": page, "page_size": page_size})
        except ResearchUnavailable as exc:
            raise HTTPException(503, str(exc)) from exc

    @router.get(API_ROOT + "/compare")
    def compare(request: Request):
        try:
            return repository.comparison([get_key(token) for token in request.query_params.getlist("key")])
        except ResearchUnavailable as exc:
            raise HTTPException(503, str(exc)) from exc

    @router.get(API_ROOT + "/heatmap/{token}")
    def heatmap(token: str, metric: str = "mean"):
        try:
            return repository.heatmap(get_key(token), metric)
        except ResearchUnavailable as exc:
            raise HTTPException(503, str(exc)) from exc

    @router.get(API_ROOT + "/cross-symbol/{token}")
    def cross_symbol(token: str):
        try:
            return repository.cross_symbol(get_key(token))
        except ResearchUnavailable as exc:
            raise HTTPException(503, str(exc)) from exc

    @router.get(API_ROOT + "/trades")
    def trades(request: Request):
        try:
            token = request.query_params.get("token")
            key = get_key(token) if token else None
            if key:
                require_parameter(key)
            return repository.trade_page(dict(request.query_params), key)
        except ResearchUnavailable as exc:
            raise HTTPException(503, str(exc)) from exc

    @router.get(API_ROOT + "/trade/{parameter_trade_id}")
    def trade(parameter_trade_id: str):
        try:
            row = repository.trade(parameter_trade_id)
            if row is None:
                raise HTTPException(404, "dip trade not found")
            return row
        except ResearchUnavailable as exc:
            raise HTTPException(503, str(exc)) from exc

    @router.get(API_ROOT + "/trade-viewer/{token}")
    def trade_viewer(token: str):
        try:
            key = get_key(token)
            result = repository.trade_viewer(key)
            if result is None:
                raise HTTPException(404, "dip parameter not found")
            result["available_candle_timeframes"] = candles.available_timeframes(key.symbol)
            return result
        except ResearchUnavailable as exc:
            raise HTTPException(503, str(exc)) from exc

    @router.get(API_ROOT + "/trade-viewer/{token}/candles")
    def chart(token: str, timeframe: str = "5m", start: str = "", end: str = ""):
        try:
            key = get_key(token)
            require_parameter(key)
            return candles.load(key.symbol, timeframe, int(start), int(end))
        except ResearchUnavailable as exc:
            raise HTTPException(503, str(exc)) from exc
        except CandleUnavailable as exc:
            raise HTTPException(404, str(exc)) from exc

    @router.get(API_ROOT + "/quality")
    def quality(page: int = 1, page_size: int = 25):
        try:
            return repository.quality(page, page_size)
        except ResearchUnavailable as exc:
            raise HTTPException(503, str(exc)) from exc

    @router.get(API_ROOT + "/export/{kind}")
    def export(kind: str, request: Request, format: str = "csv"):
        if kind not in {"results", "trades"} or format not in {"csv", "json"}:
            raise ValueError("invalid dip export")
        query = dict(request.query_params)
        query.pop("format", None)
        query["page_size"] = 100
        rows = []
        total = 0
        cap = 2000
        try:
            review_states = None
            if kind == "results" and query.get("sort") == "review_state":
                review_states = review_sort_states()
            token = query.get("token") if kind == "trades" else None
            key = get_key(token) if token else None
            if key:
                require_parameter(key)
            for page_number in range(1, cap // 100 + 1):
                query["page"] = page_number
                page = (result_page(query, request, review_states) if kind == "results"
                        else repository.trade_page(query, key))
                total = page.total
                rows.extend({**{name: value for name, value in row.items() if name not in {"key", "annotation"}},
                             "parameter_token": row["key"].token} for row in page.rows)
                if len(rows) >= total or not page.rows:
                    break
        except ResearchUnavailable as exc:
            raise HTTPException(503, str(exc)) from exc
        truncated = total > len(rows)
        headers = {"Content-Disposition": f'attachment; filename="{APP_ID}-{kind}.{format}"',
                   "X-Export-Truncated": str(truncated).lower(),
                   "X-Export-Total-Matching": str(total), "X-Export-Returned-Rows": str(len(rows))}
        if format == "json":
            return Response(json.dumps({"total_matching": total, "exported_rows": len(rows),
                                        "truncated": truncated, "rows": rows}, allow_nan=False),
                            media_type="application/json", headers=headers)
        output = io.StringIO(newline="")
        fields = list(rows[0]) if rows else ["parameter_id" if kind == "results" else "parameter_trade_id"]
        writer = csv.DictWriter(output, fieldnames=fields)
        writer.writeheader()
        writer.writerows({name: escape_csv(value) for name, value in row.items()} for row in rows)
        return Response(output.getvalue(), media_type="text/csv", headers=headers)

    @router.get(API_ROOT + "/annotation/{token}")
    def annotation(token: str):
        key = get_key(token)
        return store.research_annotation(key, APP_ID) or {
            "app_id": APP_ID, "parameter_token": key.token, "symbol": key.symbol,
            "state": "candidate", "note": "", "tags": [], "version": 0,
        }

    @router.post(API_ROOT + "/annotation/{token}")
    def save_annotation(token: str, body: AnnotationInput):
        key = get_key(token)
        saved = store.research_annotation(key, APP_ID)
        try:
            check = artifact_check(repository.path)
            exists = repository.parameter_exists(key)
            metadata = repository.metadata() if exists else None
        except ResearchUnavailable as exc:
            if saved is None:
                raise HTTPException(503, str(exc)) from exc
            check, metadata = None, None
        if metadata is None and saved is None:
            raise HTTPException(404, "dip parameter not found")
        try:
            return store.save_research_annotation(
                key, body.state, body.note, body.tags, body.expected_version,
                str(metadata["generated_at_utc"]) if metadata else saved["artifact_generated_at"],
                METHODOLOGY_VERSION if metadata else saved["methodology_version"],
                app_id=APP_ID, artifact_sweep_id=(metadata.get("sweep_id") if metadata else
                                                   saved.get("artifact_sweep_id")),
                preserve_provenance=body.preserve_provenance, before_commit=check)
        except ResearchUnavailable as exc:
            raise HTTPException(503, str(exc)) from exc

    @router.post(API_ROOT + "/annotations/shortlist-matching")
    def shortlist_matching(request: Request):
        try:
            check = artifact_check(repository.path)
            keys, metadata = repository.matching_result_keys(
                dict(request.query_params), *annotation_keys(request))
            return store.shortlist_research_annotations(keys,
                artifact_generated_at=str(metadata["generated_at_utc"]),
                methodology_version=METHODOLOGY_VERSION, app_id=APP_ID, before_commit=check)
        except ResearchUnavailable as exc:
            raise HTTPException(503, str(exc)) from exc

    @router.get(API_ROOT + "/comparisons")
    def comparisons():
        return store.saved_comparisons(APP_ID)

    @router.post(API_ROOT + "/comparison")
    def save_comparison(body: ComparisonInput):
        keys = [get_key(token) for token in body.parameter_keys]
        try:
            for key in keys:
                require_parameter(key)
        except ResearchUnavailable as exc:
            raise HTTPException(503, str(exc)) from exc
        return store.save_comparison(body.comparison_id, body.name,
                                     [key.token for key in keys], body.expected_version,
                                     app_id=APP_ID)

    @router.get(API_ROOT + "/annotations/missing")
    def missing_parameters_preview():
        return missing_reviewer.preview()

    @router.post(API_ROOT + "/annotations/mark-missing")
    def mark_all_missing_parameters(body: MissingParametersInput):
        try:
            return missing_reviewer.apply(body.snapshot_id)
        except ResearchUnavailable as exc:
            raise HTTPException(503, str(exc)) from exc

    @router.get(API_ROOT + "/shortlists/batch")
    def shortlist_batch():
        return batch_publisher.preview_batch()

    @router.post(API_ROOT + "/shortlists/batch/publish", status_code=201)
    def publish_shortlist_batch(body: ShortlistBatchInput):
        try:
            manifest = batch_publisher.publish_batch(**body.model_dump())
            return {"manifest": manifest.model_dump(mode="json"), "active": True,
                    "message": f"Reviewed and published {len(manifest.parameters)} {repository.label} parameters. The previous snapshot is retained."}
        except ResearchUnavailable as exc:
            raise HTTPException(503, str(exc)) from exc
        except OSError as exc:
            raise HTTPException(503, "Could not save the research snapshot. The published snapshot was not replaced; check storage and retry.") from exc

    @router.post(API_ROOT + "/shortlists/deactivate")
    def deactivate_shortlist(body: ShortlistDeactivateInput):
        pointer = shortlists.deactivate(expected_pointer=body.expected_pointer)
        return {"active": False, "deactivated_at": pointer.updated_at,
                "message": f"Active {repository.label} shortlist deactivated; version files retained."}

    @router.get(API_ROOT + "/shortlists/versions/{shortlist_version}/artifact")
    def shortlist_artifact(shortlist_version: str):
        try:
            manifest = shortlists.manifest(shortlist_version)
        except FileNotFoundError as exc:
            raise HTTPException(404, str(exc)) from exc
        path = shortlists.artifact_path(manifest.source_artifact.artifact_sha256)
        if not path.is_file():
            raise HTTPException(404, "This publication has no saved research dataset.")
        return FileResponse(path, filename=f"{APP_ID}-{shortlist_version[:12]}.duckdb",
                            media_type="application/octet-stream")

    @router.get(API_ROOT + "/shortlists/versions/{shortlist_version}/review")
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

    @router.get(API_ROOT + "/shortlists/versions/{shortlist_version}")
    def shortlist_version(shortlist_version: str):
        try:
            return shortlists.manifest(shortlist_version).model_dump(mode="json")
        except FileNotFoundError as exc:
            raise HTTPException(404, str(exc)) from exc

    return router
