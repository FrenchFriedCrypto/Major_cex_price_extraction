"""HTTP surface for the Research workspace."""
from __future__ import annotations

import csv
import io
import json
import math
from typing import Any

from fastapi import APIRouter, HTTPException, Request
from fastapi.responses import FileResponse, HTMLResponse, JSONResponse, RedirectResponse, Response
from pydantic import AwareDatetime, BaseModel, ConfigDict, Field

from .shortlist_reset import build_shortlist_reset_router
from .navigation import SPIKESCOPE_API_ROOT, SPIKESCOPE_PAGES, SPIKESCOPE_ROOT
from .missing_parameters import MissingParameterReviewer
from .research import ParameterKey, ResearchRepository, ResearchUnavailable
from .review import artifact_check
from .shortlists import ShortlistManifestStore, SpikeScopeShortlistPublisher
from .shortlist_batches import SpikeScopeBatchPublisher
from .trade_viewer import CandleRepository, CandleRequestError, CandleUnavailable

SPIKESCOPE_TITLES = {key: page["label"] for key, page in SPIKESCOPE_PAGES.items()}

NEIGHBORHOOD_FILTERS = (
    ("heat_window", "window_days", int),
    ("heat_target", "target_return_pct", float),
    ("heat_forward", "forward_days", int),
)


class ResearchInput(BaseModel):
    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)


class ShortlistDeactivateInput(ResearchInput):
    expected_pointer: str | None = Field(default=None, pattern=r"^[0-9a-f]{64}$")


class AnnotationInput(ResearchInput):
    state: str
    note: str = Field(default="", max_length=10_000)
    tags: list[str] = Field(default_factory=list, max_length=20)
    expected_version: int = Field(ge=0)
    artifact_generated_at: str | None = Field(default=None, max_length=100)
    methodology_version: str | None = Field(default=None, max_length=100)
    preserve_provenance: bool = False


class MissingParameterInput(ResearchInput):
    expected_version: int = Field(ge=1)


class MissingParametersInput(ResearchInput):
    snapshot_id: str = Field(pattern=r"^[0-9a-f]{64}$")


class ComparisonInput(ResearchInput):
    comparison_id: str = Field(min_length=1, max_length=100)
    name: str = Field(min_length=1, max_length=120)
    parameter_keys: list[str] = Field(min_length=1, max_length=6)
    expected_version: int = Field(default=0, ge=0)


class ShortlistSelectionInput(ResearchInput):
    parameter_keys: list[str] = Field(min_length=1, max_length=100)


class AnnotationVersionInput(ResearchInput):
    parameter_key: str = Field(min_length=1, max_length=200)
    version: int = Field(ge=1)


class ShortlistPublishInput(ShortlistSelectionInput):
    expected_artifact_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    expected_artifact_generated_at: AwareDatetime
    annotation_versions: list[AnnotationVersionInput] = Field(
        min_length=1, max_length=100
    )


class ShortlistBatchInput(ResearchInput):
    batch_id: str = Field(pattern=r"^[0-9a-f]{64}$")
    expected_pointer: str = Field(pattern=r"^[0-9a-f]{64}$")


def request_filters(request: Request) -> dict[str, Any]:
    allowed = {
        "q", "symbols", "windows", "targets", "forwards", "min_stored_mean", "min_median", "min_worst", "min_completed",
        "min_qualifying", "availability", "entry_from", "entry_to", "review_state", "tag", "sort",
        "direction", "page", "page_size", "status", "exit_from", "exit_to", "return_min", "return_max",
        "exit_reason", "trade_id", "shortlisted",
    }
    return {key: value for key, value in request.query_params.items() if key in allowed}


def neighborhood_selection(query_params, first: ParameterKey) -> tuple[str, str | None, int | float | None, dict[str, int | float | None]]:
    """Parse and canonicalize the three mutually exclusive heatmap filters.

    When conflicting specific values are supplied, the first allowlisted filter
    (Window, then Target, then Horizon) wins and the others are reset to All.
    An entirely absent filter group preserves the historical first-load Horizon.
    """
    symbol = str(query_params.get("heat_symbol", first.symbol))
    if not symbol or len(symbol) > 40:
        raise ValueError("invalid neighborhood symbol")
    explicit_group = any(query_name in query_params for query_name, _, _ in NEIGHBORHOOD_FILTERS)
    parsed: dict[str, int | float | None] = {}
    for query_name, dimension, cast in NEIGHBORHOOD_FILTERS:
        raw_value = query_params.get(query_name)
        if raw_value in (None, "", "all"):
            parsed[dimension] = None
            continue
        try:
            value = cast(raw_value)
            if cast is int and (float(raw_value) != value or value <= 0):
                raise ValueError
            if cast is float and not math.isfinite(value):
                raise ValueError
        except (TypeError, ValueError, OverflowError) as exc:
            raise ValueError(f"invalid {query_name} value") from exc
        parsed[dimension] = value

    if not explicit_group:
        fixed_dimension, fixed_value = "forward_days", first.forward_days
    else:
        selected = [(dimension, parsed[dimension]) for _, dimension, _ in NEIGHBORHOOD_FILTERS if parsed[dimension] is not None]
        fixed_dimension, fixed_value = selected[0] if selected else (None, None)
    canonical = {dimension: None for _, dimension, _ in NEIGHBORHOOD_FILTERS}
    if fixed_dimension is not None:
        canonical[fixed_dimension] = fixed_value
    return symbol, fixed_dimension, fixed_value, canonical


def escape_csv(value: Any) -> Any:
    if value is None:
        return ""
    text = str(value)
    return "'" + text if text.startswith(("=", "+", "-", "@", "\t", "\r")) else text


def chart_points(values: list[float | None], width=720, height=180) -> str:
    valid = [float(value) for value in values if value is not None]
    if not valid:
        return ""
    low, high = min(valid), max(valid)
    if high == low:
        high, low = high + 1, low - 1
    denominator = max(1, len(values) - 1)
    points = []
    for index, value in enumerate(values):
        if value is None:
            continue
        x = 12 + index * (width - 24) / denominator
        y = 12 + (high - float(value)) * (height - 24) / (high - low)
        points.append(f"{x:.1f},{y:.1f}")
    return " ".join(points)


def prepare_detail(detail: dict[str, Any]) -> dict[str, Any]:
    timeline = detail.get("timeline", [])
    returns = [float(point["gross_return_pct"]) for point in timeline if point.get("gross_return_pct") is not None]
    histogram = []
    distribution_min = distribution_max = None
    if returns:
        distribution_min, distribution_max = min(returns), max(returns)
        if distribution_min == distribution_max:
            histogram = [len(returns)]
        else:
            histogram = [0] * min(12, max(5, round(len(returns) ** .5)))
            width = (distribution_max - distribution_min) / len(histogram)
            for value in returns:
                index = min(len(histogram) - 1, int((value - distribution_min) / width))
                histogram[index] += 1
    detail["charts"] = {
        "returns": chart_points([p.get("gross_return_pct") for p in timeline]),
        "rolling": chart_points([p.get("rolling_mean_pct") for p in timeline]),
        "cumulative": chart_points([p.get("cumulative_pct") for p in timeline]),
        "drawdown": chart_points([p.get("drawdown_pct") for p in timeline]),
        "distribution": chart_points(histogram),
    }
    detail["distribution_min"] = distribution_min
    detail["distribution_max"] = distribution_max
    detail["distribution_bins"] = len(histogram)
    return detail


def annotation_map(store, rows):
    keys = [row["key"] for row in rows]
    annotations, _, _, _ = store.research_annotations(keys=keys, page_size=100)
    mapped = {
        ParameterKey(row["symbol"], row["window_days"], row["target_return_pct"], row["forward_days"]).token: row
        for row in annotations
    }
    for row in rows:
        row["annotation"] = mapped.get(row["key"].token)
    return mapped


def build_research_router(store, repository: ResearchRepository, candles: CandleRepository,
                          shortlists: ShortlistManifestStore, render, cookie_name: str,
                          csrf: str, clock):
    router = APIRouter()
    router.include_router(build_shortlist_reset_router(store, "spikescope"))
    shortlist_publisher = SpikeScopeShortlistPublisher(
        store, repository, shortlists, clock
    )
    batch_publisher = SpikeScopeBatchPublisher(store, repository, shortlists, clock)
    missing_reviewer = MissingParameterReviewer(store, repository)

    def matching_annotation_keys(filters: dict[str, Any]):
        if filters.get("review_state") or filters.get("tag"):
            return [
                ParameterKey(*values)
                for values in store.research_annotation_keys(
                    filters.get("review_state", ""), filters.get("tag", "")
                )
            ]
        return None

    def sorting_annotation_states(filters: dict[str, Any]):
        if filters.get("sort") != "review_state":
            return None
        return {
            ParameterKey(row["symbol"], row["window_days"],
                         row["target_return_pct"], row["forward_days"]): row["state"]
            for row in store.research_annotation_snapshot()
        }

    def compatibility_redirect(request: Request, target: str):
        query = request.url.query
        return RedirectResponse(f"{target}?{query}" if query else target, status_code=307)

    @router.get("/research", include_in_schema=False)
    def research_root():
        return RedirectResponse(SPIKESCOPE_ROOT, status_code=307)

    @router.get("/research/spikescope/detail/{token}", response_class=HTMLResponse)
    def detail_page(token: str):
        key = ParameterKey.parse(token)
        response = HTMLResponse(render("research.html", view="detail", spikescope_pages=SPIKESCOPE_PAGES,
            title=f"{key.symbol} parameter detail", options={}, detail_token=key.token))
        response.set_cookie(cookie_name, csrf, httponly=True, samesite="strict")
        return response

    @router.get("/research/spikescope/trade-viewer/{token}", response_class=HTMLResponse)
    def trade_viewer_page(token: str):
        key = ParameterKey.parse(token)
        unavailable = None
        try:
            if not repository.parameter_exists(key):
                raise HTTPException(404, "parameter set not found")
        except ResearchUnavailable as exc:
            unavailable = str(exc)
        response = HTMLResponse(render(
            "research_trade_viewer.html",
            spikescope_pages=SPIKESCOPE_PAGES,
            title=f"{key.symbol} Trade Viewer",
            key=key,
            unavailable=unavailable,
        ))
        response.set_cookie(cookie_name, csrf, httponly=True, samesite="strict")
        return response

    @router.get("/research/spikescope/{view}", response_class=HTMLResponse)
    def research_page(view: str):
        if view not in SPIKESCOPE_TITLES:
            raise HTTPException(404)
        try:
            options = repository.filter_options() if view in {"results", "trades", "compare"} else {}
        except ResearchUnavailable:
            options = {}
        response = HTMLResponse(render("research.html", view=view, spikescope_pages=SPIKESCOPE_PAGES,
            title=SPIKESCOPE_TITLES[view], options=options, detail_token=""))
        response.set_cookie(cookie_name, csrf, httponly=True, samesite="strict")
        return response

    @router.get(f"{SPIKESCOPE_API_ROOT}/section/{{view}}", response_class=HTMLResponse)
    def section(view: str, request: Request):
        filters = request_filters(request)
        context: dict[str, Any] = {"view": view, "now": clock().isoformat(), "error": None}
        try:
            if view == "overview":
                context["overview"] = repository.overview()
                context["annotations"] = store.research_annotations(page_size=6)[0]
            elif view == "results":
                constrained = matching_annotation_keys(filters)
                page = repository.result_page(filters, constrained, sorting_annotation_states(filters))
                annotation_map(store, page.rows)
                context.update(result_page=page, filters=filters)
            elif view == "detail":
                key = ParameterKey.parse(request.query_params.get("token", ""))
                detail = repository.result_detail(key)
                if not detail:
                    raise HTTPException(404)
                context["detail"] = prepare_detail(detail)
                context["annotation"] = store.research_annotation(key)
                context["metadata"] = repository.metadata()
            elif view == "trades":
                shortlist_keys = None
                if filters.get("shortlisted") == "true":
                    shortlist_keys = [ParameterKey(*values) for values in store.research_annotation_keys("shortlisted")]
                page = repository.trade_page(filters, shortlist_keys)
                context.update(trade_page=page, filters=filters)
            elif view == "compare":
                tokens = request.query_params.getlist("key")[:6]
                keys = [ParameterKey.parse(token) for token in tokens]
                comparisons = [prepare_detail(item) for item in repository.comparison(keys)]
                annotation_map(store, [item["summary"] for item in comparisons])
                context["comparisons"] = comparisons
                context["saved_comparisons"] = store.saved_comparisons()
                context["options"] = repository.filter_options()
                first = keys[0] if keys else repository.first_parameter_key()
                metric = request.query_params.get("metric", "mean")
                metric_spec = repository.NEIGHBORHOOD_METRICS.get(metric)
                if not metric_spec:
                    raise ValueError("invalid neighborhood metric")
                if first:
                    if keys:
                        symbol, fixed_dimension, fixed_value, canonical = neighborhood_selection(request.query_params, first)
                    else:
                        symbol = str(request.query_params.get("heat_symbol", first.symbol))
                        fixed_dimension, fixed_value = None, None
                        canonical = {dimension: None for _, dimension, _ in NEIGHBORHOOD_FILTERS}
                    if symbol not in context["options"]["symbols"]:
                        raise ValueError("invalid neighborhood symbol")
                    option_name = {"window_days": "windows", "target_return_pct": "targets", "forward_days": "forwards"}
                    if fixed_dimension is not None and fixed_value not in context["options"][option_name[fixed_dimension]]:
                        raise ValueError("invalid neighborhood fixed value")
                else:
                    symbol, fixed_dimension = "", None
                    canonical = {dimension: None for _, dimension, _ in NEIGHBORHOOD_FILTERS}
                if first and not keys:
                    neighborhood = repository.neighborhood(symbol, None, None, metric)
                elif fixed_dimension is None:
                    neighborhood = {
                        "symbol": symbol, "metric": metric, "metric_label": metric_spec[1],
                        "metric_suffix": metric_spec[2], "metric_digits": metric_spec[3],
                        "fixed_dimension": None, "fixed_value": None, "fixed_label": None,
                        "fixed_name": None, "fixed_value_suffix": "", "fixed_value_label": "",
                        "x_dimension": None, "x_label": None, "y_dimension": None, "y_label": None,
                        "cells": [],
                    }
                else:
                    neighborhood = repository.neighborhood(symbol, fixed_dimension, fixed_value, metric)
                neighborhood["filters"] = canonical
                neighborhood["all_parameters"] = not keys
                neighborhood["empty_all"] = bool(keys) and fixed_dimension is None
                values = [cell["metric_value"] for cell in neighborhood["cells"] if cell["metric_value"] is not None]
                low, high = (min(values), max(values)) if values else (0, 0)
                for cell in neighborhood["cells"]:
                    value = cell["metric_value"]
                    cell["heat_band"] = 0 if value is None or high == low else min(8, max(0, int((value-low)/(high-low)*8)))
                context["neighborhood"] = neighborhood
                cross_filters = None
                if first:
                    cross_filters = {}
                    for name, dimension, option, cast in (
                        ("cross_window", "window_days", "windows", int),
                        ("cross_target", "target_return_pct", "targets", float),
                        ("cross_forward", "forward_days", "forwards", int),
                    ):
                        raw = request.query_params.get(name)
                        try:
                            value = getattr(first, dimension) if raw is None else cast(raw)
                        except (TypeError, ValueError, OverflowError) as exc:
                            raise ValueError(f"invalid {name} value") from exc
                        if value not in context["options"][option]:
                            raise ValueError(f"invalid {name} value")
                        cross_filters[dimension] = value
                    context["cross_symbol"] = repository.cross_symbol(
                        cross_filters["window_days"], cross_filters["target_return_pct"], cross_filters["forward_days"]
                    )
                else:
                    context["cross_symbol"] = []
                context["cross_filters"] = cross_filters
            elif view == "notes":
                rows, total, page, pages = store.research_annotations(state=filters.get("review_state", ""), tag=filters.get("tag", ""), query=filters.get("q", ""), page=filters.get("page", 1), page_size=25)
                batch = batch_publisher.preview_batch()
                if batch['source_artifact']:
                    keys = [ParameterKey(row['symbol'], row['window_days'], row['target_return_pct'], row['forward_days']) for row in rows]
                    try:
                        present = repository.existing_keys(keys)
                        generation = repository.metadata().get('generated_at_utc')
                        for row, key in zip(rows, keys):
                            row['result_missing'] = key.token not in present
                            row['artifact_changed'] = bool(row.get('artifact_generated_at') and generation and row['artifact_generated_at'] != generation)
                    except ResearchUnavailable:
                        pass  # The batch panel still reports source availability.
                context.update(annotations=rows, total=total, page=page, pages=pages,
                    missing_parameters=missing_reviewer.preview(),
                    shortlist_reset=store.research_shortlist_reset_preview(app_id="spikescope"),
                    saved_comparisons=store.saved_comparisons(), shortlist_status=batch['shortlist_status'], shortlist_batch=batch)
            else:
                raise HTTPException(404)
        except ResearchUnavailable as exc:
            context["error"] = str(exc)
        return render("research_section.html", **context)

    @router.get(f"{SPIKESCOPE_API_ROOT}/trade/{{parameter_trade_id}}", response_class=HTMLResponse)
    def trade_detail(parameter_trade_id: str):
        try:
            trade = repository.trade(parameter_trade_id)
        except ResearchUnavailable as exc:
            return render("research_trade_detail.html", trade=None, error=str(exc))
        if not trade:
            raise HTTPException(404)
        return render("research_trade_detail.html", trade=trade, error=None)

    @router.get(f"{SPIKESCOPE_API_ROOT}/trade-viewer/{{token}}")
    def trade_viewer_data(token: str):
        key = ParameterKey.parse(token)
        try:
            payload = repository.trade_viewer(key)
            if payload is None:
                raise HTTPException(404, "parameter set not found")
            payload["available_candle_timeframes"] = candles.available_timeframes(key.symbol)
            if not payload["available_candle_timeframes"]:
                payload["data_quality"]["issues"].append(
                    f"No completed candle database currently covers {key.symbol}; transactions remain available."
                )
            return JSONResponse(payload)
        except ResearchUnavailable as exc:
            return JSONResponse({"error": str(exc)}, status_code=503)

    @router.get(f"{SPIKESCOPE_API_ROOT}/trade-viewer/{{token}}/candles")
    def trade_viewer_candles(token: str, timeframe: str = "1d", start: str = "", end: str = ""):
        key = ParameterKey.parse(token)
        try:
            if not repository.parameter_exists(key):
                raise HTTPException(404, "parameter set not found")
            try:
                start_epoch, end_epoch = int(start), int(end)
            except (TypeError, ValueError, OverflowError) as exc:
                raise CandleRequestError("Candle start and end must be Unix seconds.") from exc
            return JSONResponse(candles.load(key.symbol, timeframe, start_epoch, end_epoch))
        except ResearchUnavailable as exc:
            return JSONResponse({"error": str(exc)}, status_code=503)
        except CandleUnavailable as exc:
            return JSONResponse({"error": str(exc)}, status_code=404)

    @router.get(f"{SPIKESCOPE_API_ROOT}/annotation/{{token}}")
    def annotation(token: str):
        key = ParameterKey.parse(token)
        return store.research_annotation(key) or {"symbol": key.symbol, "window_days": key.window_days,
            "target_return_pct": key.target_return_pct, "forward_days": key.forward_days,
            "state": "candidate", "note": "", "tags": [], "version": 0}

    @router.post(f"{SPIKESCOPE_API_ROOT}/annotation/{{token}}")
    def save_annotation(token: str, body: AnnotationInput):
        key = ParameterKey.parse(token)
        generated_at = body.artifact_generated_at
        if generated_at is None:
            try:
                generated_at = repository.metadata().get("generated_at_utc")
            except ResearchUnavailable:
                generated_at = None
        return store.save_research_annotation(key, body.state, body.note, body.tags, body.expected_version,
            generated_at, body.methodology_version)

    @router.get(f"{SPIKESCOPE_API_ROOT}/annotations/missing")
    def missing_parameters_preview():
        return missing_reviewer.preview()

    @router.post(f"{SPIKESCOPE_API_ROOT}/annotations/mark-missing")
    def mark_all_missing_parameters(body: MissingParametersInput):
        try:
            return missing_reviewer.apply(body.snapshot_id)
        except ResearchUnavailable as exc:
            raise HTTPException(503, str(exc)) from exc

    @router.post(f"{SPIKESCOPE_API_ROOT}/annotation/{{token}}/mark-missing")
    def mark_missing_parameter(token: str, body: MissingParameterInput):
        key = ParameterKey.parse(token)
        current = store.research_annotation(key)
        if current is None:
            raise HTTPException(404, "Research annotation not found.")
        if current["version"] != body.expected_version:
            raise HTTPException(409, "Research annotation changed; refresh and try again.")
        tag = "Missing from current artifact"
        tags = [value for value in current["tags"] if value.casefold() != tag.casefold()]
        if len(tags) >= 20:
            raise HTTPException(400, "This parameter already has 20 tags. Remove one in Edit before adding the missing-artifact tag.")
        tags.append(tag)
        try:
            check = artifact_check(repository.path)
            if key.token in repository.existing_keys([key]):
                raise HTTPException(409, "This parameter is present in the current artifact; refresh the page.")
            saved = store.save_research_annotation(
                key, "candidate", current["note"], tags, body.expected_version,
                preserve_provenance=True, before_commit=check,
            )
        except ResearchUnavailable as exc:
            raise HTTPException(503, str(exc)) from exc
        return {"annotation": saved, "message": f"{key.token}: moved to Candidate and tagged {tag}."}

    @router.post(f"{SPIKESCOPE_API_ROOT}/annotations/shortlist-matching")
    def shortlist_matching_annotations(request: Request):
        filters = request_filters(request)
        try:
            keys, metadata = repository.matching_result_keys(
                filters, matching_annotation_keys(filters)
            )
        except ResearchUnavailable as exc:
            raise HTTPException(503, str(exc)) from exc
        result = store.shortlist_research_annotations(
            keys,
            artifact_generated_at=metadata.get("generated_at_utc"),
            methodology_version="spike-price-sweep",
        )
        if not result["matched_count"]:
            result["message"] = "No qualifying research results matched the current filters."
        elif not result["changed_count"]:
            result["message"] = (
                f"All {result['matched_count']} matching qualifying research results "
                "were already Shortlisted."
            )
        else:
            result["message"] = (
                f"Changed {result['changed_count']} of {result['matched_count']} matching "
                "qualifying research results to Shortlisted. Existing notes and tags were "
                "retained; no live shortlist was published."
            )
        return result

    @router.post(f"{SPIKESCOPE_API_ROOT}/comparison")
    def save_comparison(body: ComparisonInput):
        keys = [ParameterKey.parse(token).token for token in body.parameter_keys]
        return store.save_comparison(body.comparison_id, body.name, keys, body.expected_version)

    @router.get(f"{SPIKESCOPE_API_ROOT}/shortlists/batch")
    def shortlist_batch():
        return batch_publisher.preview_batch()

    @router.post(f"{SPIKESCOPE_API_ROOT}/shortlists/batch/publish", status_code=201)
    def publish_shortlist_batch(body: ShortlistBatchInput):
        try:
            manifest = batch_publisher.publish_batch(**body.model_dump())
            return {"manifest": manifest.model_dump(mode="json"), "active": True,
                    "message": f"Reviewed and published {len(manifest.parameters)} parameters. The previous snapshot is retained. Run SpikeScope live evaluation to generate current indicators."}
        except ResearchUnavailable as exc:
            raise HTTPException(503, str(exc)) from exc
        except OSError as exc:
            raise HTTPException(503, "Could not save the research snapshot. The published snapshot was not replaced; check storage and retry.") from exc

    @router.get(f"{SPIKESCOPE_API_ROOT}/shortlists/versions/{{shortlist_version}}/artifact")
    def shortlist_artifact(shortlist_version: str):
        try:
            manifest = shortlists.manifest(shortlist_version)
        except FileNotFoundError as exc:
            raise HTTPException(404, str(exc)) from exc
        path = shortlists.artifact_path(manifest.source_artifact.artifact_sha256)
        if not path.is_file():
            raise HTTPException(404, "This older publication has no saved research dataset.")
        return FileResponse(path, filename=f"spikescope-{shortlist_version[:12]}.duckdb", media_type="application/octet-stream")

    @router.get(f"{SPIKESCOPE_API_ROOT}/shortlists/versions/{{shortlist_version}}/review")
    def shortlist_review(shortlist_version: str):
        try:
            shortlists.manifest(shortlist_version)
            return json.loads(shortlists.review_path(shortlist_version).read_text(encoding="utf-8"))
        except FileNotFoundError as exc:
            raise HTTPException(404, "This publication has no saved batch review.") from exc

    @router.post(f"{SPIKESCOPE_API_ROOT}/shortlists/preview")
    def preview_shortlist(body: ShortlistSelectionInput):
        try:
            return shortlist_publisher.preview(body.parameter_keys)
        except ResearchUnavailable as exc:
            raise HTTPException(503, str(exc)) from exc

    @router.post(f"{SPIKESCOPE_API_ROOT}/shortlists/publish", status_code=201)
    def publish_shortlist(body: ShortlistPublishInput):
        try:
            manifest = shortlist_publisher.publish(
                body.parameter_keys,
                expected_artifact_sha256=body.expected_artifact_sha256,
                expected_artifact_generated_at=body.expected_artifact_generated_at,
                annotation_versions=[item.model_dump() for item in body.annotation_versions],
            )
            return {"manifest": manifest.model_dump(mode="json"), "active": True}
        except ResearchUnavailable as exc:
            raise HTTPException(503, str(exc)) from exc

    @router.post(f"{SPIKESCOPE_API_ROOT}/shortlists/deactivate")
    def deactivate_shortlist(body: ShortlistDeactivateInput | None = None):
        pointer = shortlists.deactivate(expected_pointer=body.expected_pointer if body else None)
        return {
            "active": False,
            "deactivated_at": pointer.updated_at,
            "message": "Active SpikeScope shortlist deactivated; version files retained.",
        }

    @router.get(f"{SPIKESCOPE_API_ROOT}/shortlists/versions/{{shortlist_version}}")
    def shortlist_version(shortlist_version: str):
        try:
            return shortlists.manifest(shortlist_version).model_dump(mode="json")
        except FileNotFoundError as exc:
            raise HTTPException(404, str(exc)) from exc

    @router.get(f"{SPIKESCOPE_API_ROOT}/export/{{kind}}")
    def export(kind: str, request: Request, format: str = "csv"):
        if kind not in {"results", "trades"} or format not in {"csv", "json"}:
            raise ValueError("export kind and format must be results or trades, and csv or json")
        filters = request_filters(request)
        maximum = 10_000
        if kind == "results":
            export_filters = {**filters, "page": 1, "page_size": 100}
            constrained = matching_annotation_keys(filters)
            annotation_states = sorting_annotation_states(filters)
            rows = []
            while len(rows) < maximum:
                page = repository.result_page(export_filters, constrained, annotation_states)
                rows.extend({**{name: value for name, value in row.items() if name != "key"},
                             "parameter_token": row["key"].token} for row in page.rows)
                if len(rows) >= min(page.total, maximum) or not page.rows:
                    break
                export_filters["page"] += 1
            rows = rows[:maximum]
        else:
            shortlist_keys = None
            if filters.get("shortlisted") == "true":
                shortlist_keys = [ParameterKey(*values) for values in
                                  store.research_annotation_keys("shortlisted")]
            page = repository.trade_page(filters, shortlist_keys, limit_override=maximum)
            rows = [{name: value for name, value in row.items() if name != "key"}
                    for row in page.rows]
        truncated = page.total > len(rows)
        if format == "json":
            data = json.dumps({"schema_version": 1, "source": str(repository.path), "exported_at": clock().isoformat(),
                "total_matching": page.total, "exported_rows": len(rows), "truncated": truncated, "rows": rows}, indent=2, allow_nan=False)
            media = "application/json"
        else:
            output = io.StringIO(newline="")
            fields = list(rows[0]) if rows else ["parameter_token" if kind == "results" else "parameter_trade_id"]
            writer = csv.DictWriter(output, fieldnames=fields)
            writer.writeheader()
            for row in rows:
                writer.writerow({key: escape_csv(value) for key, value in row.items()})
            data, media = output.getvalue(), "text/csv"
        return Response(data, media_type=media, headers={
            "Content-Disposition": f'attachment; filename="spike-sweep-{kind}.{format}"',
            "X-Export-Truncated": str(truncated).lower(), "X-Export-Limit": str(maximum),
            "X-Export-Total-Matching": str(page.total),
        })

    # Compatibility routes keep existing bookmarks and integrations working while
    # making SpikeScope's application namespace the sole generated URL surface.
    @router.get("/research/detail/{token}", include_in_schema=False)
    def legacy_detail_page(token: str, request: Request):
        return compatibility_redirect(request, f"/research/spikescope/detail/{token}")

    @router.get("/research/trade-viewer/{token}", include_in_schema=False)
    def legacy_trade_viewer_page(token: str, request: Request):
        return compatibility_redirect(request, f"/research/spikescope/trade-viewer/{token}")

    @router.get("/research/{view}", include_in_schema=False)
    def legacy_research_page(view: str, request: Request):
        if view not in SPIKESCOPE_TITLES:
            raise HTTPException(404)
        return compatibility_redirect(request, SPIKESCOPE_PAGES[view]["href"])

    @router.get("/api/research/section/{view}", include_in_schema=False)
    def legacy_section(view: str, request: Request):
        return compatibility_redirect(request, f"{SPIKESCOPE_API_ROOT}/section/{view}")

    @router.get("/api/research/trade/{parameter_trade_id}", include_in_schema=False)
    def legacy_trade_detail(parameter_trade_id: str, request: Request):
        return compatibility_redirect(request, f"{SPIKESCOPE_API_ROOT}/trade/{parameter_trade_id}")

    @router.get("/api/research/trade-viewer/{token}/candles", include_in_schema=False)
    def legacy_trade_viewer_candles(token: str, request: Request):
        return compatibility_redirect(request, f"{SPIKESCOPE_API_ROOT}/trade-viewer/{token}/candles")

    @router.get("/api/research/trade-viewer/{token}", include_in_schema=False)
    def legacy_trade_viewer_data(token: str, request: Request):
        return compatibility_redirect(request, f"{SPIKESCOPE_API_ROOT}/trade-viewer/{token}")

    @router.get("/api/research/annotation/{token}", include_in_schema=False)
    def legacy_annotation(token: str, request: Request):
        return compatibility_redirect(request, f"{SPIKESCOPE_API_ROOT}/annotation/{token}")

    @router.post("/api/research/annotation/{token}", include_in_schema=False)
    def legacy_save_annotation(token: str, request: Request):
        return compatibility_redirect(request, f"{SPIKESCOPE_API_ROOT}/annotation/{token}")

    @router.post("/api/research/comparison", include_in_schema=False)
    def legacy_save_comparison(request: Request):
        return compatibility_redirect(request, f"{SPIKESCOPE_API_ROOT}/comparison")

    @router.get("/api/research/export/trades", include_in_schema=False)
    def legacy_export_trades(request: Request):
        return compatibility_redirect(request, f"{SPIKESCOPE_API_ROOT}/export/trades")

    return router
