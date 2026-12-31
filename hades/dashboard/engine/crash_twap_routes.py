"""Crash TWAP research pages and app-scoped API; no producer execution."""
from __future__ import annotations

import csv
import io
import json
import math
from datetime import datetime, timezone
from pydantic import BaseModel, ConfigDict, Field

from fastapi import APIRouter, HTTPException, Request
from fastapi.responses import FileResponse, HTMLResponse, RedirectResponse, Response

from .shortlist_reset import build_shortlist_reset_router
from .crash_twap import APP_ID, CrashTwapKey, CrashTwapRepository, DIMENSIONS, METHODOLOGY_VERSION, safe, saved_crash_key
from .crash_twap_batches import CrashTwapBatchPublisher
from .missing_parameters import MissingParameterReviewer
from .navigation import CRASH_TWAP_PAGES
from .research import ResearchUnavailable
from .research_routes import (AnnotationInput, ComparisonInput, MissingParametersInput,
                              ShortlistBatchInput, ShortlistDeactivateInput, escape_csv)
from .trade_viewer import CandleRequestError, CandleUnavailable
from .review import artifact_check
from .result_filters import default_results_redirect
from .shortlists import ShortlistManifestStore

HTML_ROOT = "/research/crash-twap"
API_ROOT = "/api/research/crash-twap"
TITLES = {key: page["label"] for key, page in CRASH_TWAP_PAGES.items()}
RESULT_FILTERS = set(DIMENSIONS) | {"status", "outcome", "min_closed", "min_mean", "min_median", "min_worst", "min_events", "review_state", "tag", "sort", "direction", "page", "page_size"}
TRADE_FILTERS = {"parameter", "benchmark", "symbol", "outcome", "from", "to", "sort", "direction", "page", "page_size"}
KEY_FIELDS = set(CrashTwapKey.__dataclass_fields__)


class CrashAnnotationInput(AnnotationInput):
    expected_artifact_id: str = Field(min_length=1, max_length=120)


class CrashComparisonInput(ComparisonInput):
    expected_artifact_id: str = Field(min_length=1, max_length=120)


class CrashBulkInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    expected_artifact_id: str = Field(min_length=1, max_length=120)


def build_crash_twap_router(store, repository: CrashTwapRepository, candles, render,
                            cookie_name, clock, shortlists: ShortlistManifestStore):
    router = APIRouter()
    router.include_router(build_shortlist_reset_router(store, "crash-twap"))
    batch_publisher = CrashTwapBatchPublisher(store, repository, shortlists, clock)
    missing_reviewer = MissingParameterReviewer(
        store, repository, app_id=APP_ID, key_type=CrashTwapKey,
        methodology_version=METHODOLOGY_VERSION)

    def query(request, allowed):
        unknown = set(request.query_params) - allowed
        if unknown:
            raise ValueError("Unknown filter: " + ", ".join(sorted(unknown)))
        return dict(request.query_params)

    def key(token):
        CrashTwapKey.parse(token)
        found = repository.parameter_key(token)
        if found is None:
            raise HTTPException(404, "Crash TWAP parameter identity not found")
        return found

    def scope(filters):
        state = filters.get("review_state", "")
        tag = filters.get("tag", "")
        if not state and not tag:
            return None, None
        if state and state not in {"candidate", "reviewing", "shortlisted", "rejected"}:
            raise ValueError("invalid review state")
        if len(tag) > 40:
            raise ValueError("tag is too long")
        if state == "candidate" and not tag:
            excluded = [row["parameter_id"] for s in ("reviewing", "shortlisted", "rejected")
                        for row in store.research_annotation_keys(s, app_id=APP_ID)]
            return None, excluded
        identities = store.research_annotation_keys("" if state == "candidate" else state, tag, app_id=APP_ID)
        return [row["parameter_id"] for row in identities if state != "candidate" or
                (store.research_annotation(CrashTwapKey(**{name: row[name] for name in KEY_FIELDS}), APP_ID) or {}).get("state") == "candidate"], None

    def results(filters, limit=None):
        allowed, excluded = scope(filters)
        page = repository.results(filters, allowed, excluded, export_limit=limit)
        for row in page["rows"]:
            row["annotation"] = store.research_annotation(row["key"], APP_ID)
        return page

    def notes(filters, metadata=None, artifact_error=None):
        rows,total,page,pages = store.research_annotations(state=filters.get("review_state", ""),
            tag=filters.get("tag", ""), query=filters.get("q", ""), page=filters.get("page", 1),
            page_size=filters.get("page_size", 25), app_id=APP_ID)
        saved = {}
        for row in rows:
            try:
                identity = saved_crash_key(row)
                row["saved_key"] = identity
                saved[row["parameter_token"]] = identity
            except (KeyError, TypeError, ValueError):
                row["identity_invalid"] = True
        present = {}
        if metadata is not None and saved:
            try:
                present = repository.parameter_keys(list(saved))
            except ResearchUnavailable as exc:
                artifact_error = str(exc)
                metadata = None
        for row in rows:
            token = row["parameter_token"]
            row["artifact_status"] = (
                "invalid_identity" if row.get("identity_invalid") else
                "artifact_unavailable" if metadata is None else
                "verified_missing" if token not in present else
                "identity_changed" if present[token] != saved[token] else
                "older_review" if row.get("artifact_sweep_id") != metadata["artifact_id"] else
                "current")
        return {"rows":rows,"total":total,"page":page,"pages":pages,
                "artifact_error": artifact_error}

    def context(view, request, token=None):
        filters = dict(request.query_params)
        result = {"view": view, "title": TITLES.get(view, "Parameter Detail" if view=="detail" else "Trade Viewer"),
                  "pages": CRASH_TWAP_PAGES, "filters": filters, "return_query": request.query_params.get("return", ""),
                  "error": None, "metadata": None, "data": None, "options": {}, "saved": store.saved_comparisons(APP_ID),
                  "root": HTML_ROOT, "api_root": API_ROOT}
        if view == "notes":
            with repository.reuse_hashes_for_page_preview():
                try:
                    with repository.stable_artifact():
                        result["metadata"] = repository.metadata()
                except ResearchUnavailable as exc:
                    result["artifact_warning"] = str(exc)
                result["data"] = notes(filters, result["metadata"],
                                       result.get("artifact_warning"))
                if result["data"]["artifact_error"]:
                    result["artifact_warning"] = result["data"]["artifact_error"]
                result["shortlist_batch"] = batch_publisher.preview_batch()
                result["shortlist_status"] = result["shortlist_batch"]["shortlist_status"]
                result["missing_parameters"] = missing_reviewer.preview(
                    fast_if_no_missing=True)
                result["shortlist_reset"] = store.research_shortlist_reset_preview(app_id=APP_ID)
                result["live_handoff_available"] = any(
                    getattr(route, "path", None) == "/live/crash-twap"
                    for route in request.app.routes)
            return result
        try:
            with repository.stable_artifact():
                result["metadata"] = repository.metadata()
                if view == "overview":
                    result["data"] = repository.quality()
                elif view == "results":
                    result["data"] = results(query(request, RESULT_FILTERS))
                    result["options"] = repository.options()
                elif view == "trades":
                    result["data"] = repository.trades(query(request, TRADE_FILTERS))
                elif view == "detail":
                    result["data"] = repository.detail(token, request.query_params.get("event_page", 1))
                    if result["data"] is None: raise HTTPException(404, "parameter identity not found")
                    event_id = request.query_params.get("event", "")
                    if event_id: result["audit"] = repository.audit(token, event_id)
                elif view == "compare":
                    tokens = request.query_params.getlist("key")
                    if len(tokens)>6 or len(set(tokens))!=len(tokens): raise ValueError("compare accepts one to six distinct parameter identities")
                    result["data"] = [repository.detail(item) for item in tokens]
                    if any(item is None for item in result["data"]): raise HTTPException(404, "parameter identity not found")
                    if tokens and request.query_params.get("x") and request.query_params.get("y"):
                        result["neighborhood"] = repository.neighborhood(tokens[0], request.query_params["x"], request.query_params["y"])
                elif view == "trade-viewer":
                    result["data"] = repository.detail(token, request.query_params.get("event_page", 1))
                    if result["data"] is None: raise HTTPException(404, "parameter identity not found")
                    trade_id = request.query_params.get("trade")
                    if trade_id:
                        result["selected_trade"] = repository.trade(token, trade_id)
                        if result["selected_trade"] is None: raise HTTPException(404, "trade not found in parameter")
                    event_id = request.query_params.get("event")
                    if result.get("selected_trade"):
                        trade_event_id = repository.event_id_for_trade(token, trade_id)
                        if trade_event_id is None: raise HTTPException(404, "trade event not found")
                        if event_id and event_id != trade_event_id: raise ValueError("selected trade does not belong to selected event")
                        event_id = trade_event_id
                        result["selected_event_id"] = event_id
                    if event_id:
                        result["audit"] = repository.audit(token, event_id)
                        if event_id not in {item["event_id"] for item in result["data"]["events"]}:
                            result["data"]["events"].append(result["audit"]["event"])
                else: raise HTTPException(404)
        except (ResearchUnavailable, ValueError) as exc:
            result["error"] = str(exc)
            result["error_title"] = "Artifact unavailable or incompatible" if isinstance(exc, ResearchUnavailable) else "Invalid research request"
            result["error_help"] = "Select a completed version 2 or 3 artifact with CRASH_TWAP_SWEEP_DB_PATH and reload." if isinstance(exc, ResearchUnavailable) else "Clear or correct the filters and retry."
        return result

    def page(view, request, token=None):
        response = HTMLResponse(render("crash_twap.html", **context(view, request, token)))
        response.set_cookie(cookie_name, request.app.state.csrf, httponly=True, samesite="strict")
        return response

    @router.get(HTML_ROOT)
    def landing(request: Request):
        target = HTML_ROOT + "/overview"
        if request.url.query: target += "?" + request.url.query
        return RedirectResponse(target, status_code=307)

    @router.get(HTML_ROOT + "/detail/{token}")
    def detail_page(token: str, request: Request):
        CrashTwapKey.parse(token)
        return page("detail", request, token)

    @router.get(HTML_ROOT + "/trade-viewer/{token}")
    def viewer_page(token: str, request: Request):
        CrashTwapKey.parse(token)
        return page("trade-viewer", request, token)

    @router.get(HTML_ROOT + "/{view}")
    def primary(view: str, request: Request):
        if view not in CRASH_TWAP_PAGES: raise HTTPException(404)
        if view == "results":
            redirect = default_results_redirect(request, completed="min_closed")
            if redirect is not None:
                return redirect
        return page(view, request)

    @router.get(API_ROOT + "/results")
    def api_results(request: Request):
        try:
            with repository.stable_artifact(): return safe(results(query(request, RESULT_FILTERS)))
        except ResearchUnavailable as exc: raise HTTPException(503, str(exc)) from exc

    @router.get(API_ROOT + "/trades")
    def api_trades(request: Request):
        try:
            return safe(repository.trades(query(request, TRADE_FILTERS)))
        except ResearchUnavailable as exc: raise HTTPException(503, str(exc)) from exc

    @router.get(API_ROOT + "/detail/{token}")
    def api_detail(token: str):
        try:
            found = repository.detail(token)
            if found is None: raise HTTPException(404)
            return safe(found)
        except ResearchUnavailable as exc: raise HTTPException(503, str(exc)) from exc

    @router.get(API_ROOT + "/audit/{token}/{event_id}")
    def api_audit(token: str, event_id: str):
        try:
            found = repository.audit(token, event_id)
            if found is None: raise HTTPException(404)
            return safe(found)
        except ResearchUnavailable as exc: raise HTTPException(503, str(exc)) from exc

    @router.get(API_ROOT + "/trade-viewer/{token}")
    def api_viewer(token: str, trade: str = ""):
        try:
            with repository.stable_artifact():
                detail = repository.detail(token)
                if detail is None: raise HTTPException(404)
                selected = repository.trade(token, trade) if trade else None
                if trade and selected is None: raise HTTPException(404)
                return safe({"artifact_id": repository.metadata()["artifact_id"], "detail": detail,
                             "selected_trade": selected})
        except ResearchUnavailable as exc: raise HTTPException(503, str(exc)) from exc

    @router.get(API_ROOT + "/trade-viewer/{token}/candles")
    def viewer_candles(token: str, artifact_id: str, event: str, symbol: str, start: int, end: int, trade: str = ""):
        try:
            with repository.stable_artifact():
                metadata = repository.metadata()
                if artifact_id != metadata["artifact_id"]:
                    raise HTTPException(409, "Artifact generation changed; reload the viewer")
                evidence = repository.audit(token, event)
                if evidence is None: raise HTTPException(404)
                benchmark = evidence["event"]["benchmark_symbol"]
                member = None if symbol == benchmark else repository.chart_symbol_evidence(
                    token, event, symbol, evidence["event"]["retest_group_id"],
                    evidence["event"]["breadth_id"])
                if symbol != benchmark and member is None:
                    raise HTTPException(404, "symbol is outside this parameter event")
                selected = repository.trade(token, trade) if trade else None
                if trade and (selected is None or selected["trade"]["crash_event_id"] != evidence["event"]["crash_event_id"]):
                    raise HTTPException(404, "trade is outside this event")
                markers = [{"day": str(evidence["event"]["crash_trigger_date"]), "label": "Benchmark crash", "kind": "crash"}]
                if symbol != benchmark:
                    markers.append({"day": str(member["alt_crash_low_date"]), "label": "Altcoin crash low", "kind": "low"})
                    if member["first_retest_date"]: markers.append({"day": str(member["first_retest_date"]), "label": "First retest", "kind": "retest"})
                    if evidence["event"]["signal_date"]: markers.append({"day": str(evidence["event"]["signal_date"]), "label": "Breadth signal", "kind": "signal"})
                    if member["candidate_activation_date"]:
                        markers.append({"day": str(member["candidate_activation_date"]), "label": "Candidate activation", "kind": "activation"})
                    if selected and selected["trade"]["symbol"] == symbol:
                        for fill in selected["fills"]:
                            markers.append({"day": str(fill["fill_date"]), "label": f"{fill['fill_role']} slice {fill['fill_sequence']}", "kind": "fill"})
                        markers.append({"day": str(selected["trade"]["expected_exit_date"]), "label": "Expected exit", "kind": "expected"})
                        if selected["trade"]["outcome_status"] == "closed":
                            markers.append({"day": str(selected["trade"]["exit_date"]), "label": "Actual exit", "kind": "exit"})
                payload = candles.load(symbol, "1d", start, end)
                by_day = {datetime.fromtimestamp(item["time"], timezone.utc).date().isoformat():item
                          for item in payload["candles"]}
                differences = []
                def compare_price(day, field, expected, label):
                    if day is None or expected is None: return
                    observed = by_day.get(str(day))
                    if observed is None:
                        differences.append(f"Current candles lack {label} on {day}")
                    elif not math.isclose(observed[field], expected, rel_tol=1e-8, abs_tol=1e-8):
                        differences.append(f"Current {label} on {day} differs from stored research evidence")
                if symbol == benchmark:
                    compare_price(evidence["event"]["crash_trigger_date"], "close",
                                  evidence["event"].get("benchmark_trigger_close"), "benchmark trigger close")
                else:
                    compare_price(member["alt_crash_low_date"], "low", member["alt_crash_low"], "altcoin crash low")
                    if selected and selected["trade"]["symbol"] == symbol:
                        for fill in selected["fills"]:
                            compare_price(fill["fill_date"], "open", fill["price"], "entry slice open")
                        if selected["trade"]["outcome_status"] == "closed":
                            compare_price(selected["trade"]["exit_date"], "close", selected["trade"]["exit_price"], "exit close")
                return safe({**payload, "artifact_id": artifact_id, "source_fingerprint_sha256": metadata["source_fingerprint_sha256"],
                             "snapshot_match": "known_mismatch" if differences else "unverified",
                             "snapshot_differences": differences, "research_cutoff": metadata["evaluation_cutoff"],
                             "evidence": evidence, "markers": markers})
        except (CandleRequestError, CandleUnavailable) as exc:
            raise HTTPException(503 if isinstance(exc, CandleUnavailable) else 400, str(exc)) from exc
        except ResearchUnavailable as exc: raise HTTPException(503, str(exc)) from exc

    @router.get(API_ROOT + "/quality")
    def api_quality():
        try: return safe(repository.quality())
        except ResearchUnavailable as exc: raise HTTPException(503, str(exc)) from exc

    @router.get(API_ROOT + "/neighborhood/{token}")
    def neighborhood(token: str, x: str, y: str):
        try:
            found = repository.neighborhood(token, x, y)
            if found is None: raise HTTPException(404)
            return safe(found)
        except ResearchUnavailable as exc: raise HTTPException(503, str(exc)) from exc

    @router.get(API_ROOT + "/annotation/{token}")
    def annotation(token: str):
        CrashTwapKey.parse(token)
        saved = store.research_annotation_by_token(token, APP_ID)
        try:
            with repository.stable_artifact():
                meta = repository.metadata()
                selected = repository.parameter_key(token)
        except ResearchUnavailable as exc:
            if saved is None:
                raise HTTPException(503, str(exc)) from exc
            return {**saved, "artifact_status": "artifact_unavailable",
                    "current_artifact_id": None}
        if selected is None and saved is None:
            raise HTTPException(404, "Crash TWAP parameter identity not found")
        row = saved or {"app_id": APP_ID, "parameter_token": token,
                        "symbol": selected.symbol, "state": "candidate",
                        "note": "", "tags": [], "version": 0}
        row["artifact_status"] = ("verified_missing" if selected is None else
            "current" if not row.get("artifact_sweep_id") or
            row["artifact_sweep_id"] == meta["artifact_id"] else "artifact_changed")
        row["current_artifact_id"] = meta["artifact_id"]
        return row

    @router.post(API_ROOT + "/annotation/{token}")
    def save_annotation(token: str, body: CrashAnnotationInput):
        CrashTwapKey.parse(token)
        saved = store.research_annotation_by_token(token, APP_ID)
        try:
            check = artifact_check(repository.path)
            with repository.stable_artifact():
                meta = repository.metadata()
                selected = repository.parameter_key(token)
        except ResearchUnavailable as exc:
            if saved is None:
                raise HTTPException(503, str(exc)) from exc
            if body.expected_artifact_id != saved.get("artifact_sweep_id"):
                raise HTTPException(409, "Saved review provenance changed; reload the note")
            selected = saved_crash_key(saved)
            meta = None
            check = None
            was_missing = True
        else:
            if body.expected_artifact_id != meta["artifact_id"]:
                raise HTTPException(409, "Artifact generation changed; reload the review")
            was_missing = selected is None
            if was_missing:
                if saved is None:
                    raise HTTPException(404, "Crash TWAP parameter identity not found")
                selected = saved_crash_key(saved)
        preserve = body.preserve_provenance or was_missing
        return store.save_research_annotation(
            selected, body.state, body.note, body.tags, body.expected_version,
            str(meta["generated_at_utc"]) if meta else saved["artifact_generated_at"],
            METHODOLOGY_VERSION if meta else saved["methodology_version"],
            app_id=APP_ID, artifact_sweep_id=meta["artifact_id"] if meta else saved["artifact_sweep_id"],
            preserve_provenance=preserve, before_commit=check)

    @router.post(API_ROOT + "/annotations/shortlist-matching")
    def shortlist_matching(request: Request, body: CrashBulkInput):
        filters = query(request, RESULT_FILTERS)
        try:
            check = artifact_check(repository.path)
            with repository.stable_artifact():
                keys, meta = repository.matching_result_keys(filters, *scope(filters))
                if body.expected_artifact_id != meta["artifact_id"]:
                    raise HTTPException(409, "Artifact generation changed; reload results")
            return store.shortlist_research_annotations(keys,
                artifact_generated_at=str(meta["generated_at_utc"]),
                methodology_version=METHODOLOGY_VERSION, artifact_sweep_id=meta["artifact_id"],
                app_id=APP_ID, before_commit=check)
        except ResearchUnavailable as exc:
            raise HTTPException(503, str(exc)) from exc

    @router.get(API_ROOT + "/annotations/missing")
    def missing_parameters_preview():
        return missing_reviewer.preview()

    @router.post(API_ROOT + "/annotations/mark-missing")
    def mark_all_missing_parameters(body: MissingParametersInput):
        try:
            return missing_reviewer.apply(body.snapshot_id)
        except ResearchUnavailable as exc:
            raise HTTPException(503, str(exc)) from exc

    @router.get(API_ROOT + "/shortlists/status")
    def shortlist_status():
        return shortlists.status()

    @router.get(API_ROOT + "/shortlists/batch")
    def shortlist_batch():
        return batch_publisher.preview_batch()

    @router.post(API_ROOT + "/shortlists/batch/publish", status_code=201)
    def publish_shortlist_batch(body: ShortlistBatchInput):
        try:
            manifest = batch_publisher.publish_batch(**body.model_dump())
            return {"manifest": manifest.model_dump(mode="json"), "active": True,
                    "message": f"Reviewed and published {len(manifest.parameters)} Crash TWAP parameters. The previous snapshot is retained."}
        except ResearchUnavailable as exc:
            raise HTTPException(503, str(exc)) from exc
        except OSError as exc:
            raise HTTPException(503, "Could not save the research snapshot. The published snapshot was not replaced.") from exc

    @router.post(API_ROOT + "/shortlists/deactivate")
    def deactivate_shortlist(body: ShortlistDeactivateInput):
        pointer = shortlists.deactivate(expected_pointer=body.expected_pointer)
        return {"active": False, "deactivated_at": pointer.updated_at,
                "message": "Active Crash TWAP shortlist deactivated; version files retained."}

    @router.get(API_ROOT + "/shortlists/versions/{shortlist_version}/artifact")
    def shortlist_artifact(shortlist_version: str):
        try:
            manifest = shortlists.manifest(shortlist_version)
        except FileNotFoundError as exc:
            raise HTTPException(404, str(exc)) from exc
        path = shortlists.artifact_path(manifest.source_artifact.artifact_sha256)
        if not path.is_file():
            raise HTTPException(404, "This publication has no saved research dataset.")
        return FileResponse(path, filename=f"crash-twap-{shortlist_version[:12]}.duckdb",
                            media_type="application/octet-stream")

    @router.get(API_ROOT + "/shortlists/versions/{shortlist_version}/review")
    def shortlist_review(shortlist_version: str):
        try:
            manifest = shortlists.manifest(shortlist_version)
            path = shortlists.review_path(shortlist_version)
            if path.stat().st_size > 128 * 1024 * 1024:
                raise HTTPException(503, "Saved batch review exceeds the download limit.")
            review = json.loads(path.read_text(encoding="utf-8"))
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

    @router.post(API_ROOT + "/comparison")
    def save_comparison(body: CrashComparisonInput):
        try:
            with repository.stable_artifact():
                if body.expected_artifact_id != repository.metadata()["artifact_id"]:
                    raise HTTPException(409, "Artifact generation changed; reload the comparison")
                for token in body.parameter_keys: key(token)
                return store.save_comparison(body.comparison_id, body.name, body.parameter_keys,
                                             body.expected_version, app_id=APP_ID)
        except ResearchUnavailable as exc: raise HTTPException(503, str(exc)) from exc

    @router.get(API_ROOT + "/export/{kind}")
    def export(kind: str, request: Request, format: str = "csv"):
        if kind not in {"results", "trades"} or format not in {"csv", "json"}:
            raise ValueError("invalid export kind or format")
        filters = query(request, (RESULT_FILTERS if kind=="results" else TRADE_FILTERS) | {"format"})
        filters.pop("format", None)
        filters["page"] = 1
        try:
            with repository.stable_artifact():
                meta=repository.metadata()
                page=results(filters,10000) if kind=="results" else repository.trades(filters,10000)
                rows=safe([{k:v for k,v in row.items() if k not in {"key","annotation"}} for row in page["rows"]])
        except ResearchUnavailable as exc: raise HTTPException(503, str(exc)) from exc
        truncated=page["total"]>len(rows)
        provenance={key:meta[key] for key in ("artifact_id","generated_at_utc","methodology_version","schema_version","evaluation_cutoff","source_fingerprint_sha256")}
        payload={"schema_version":1,"units":"*_pct fields are percentage points; threshold/tolerance/breadth are fractions",
                 "source_artifact":provenance,"filters":filters,"total_matching":page["total"],
                 "exported_rows":len(rows),"truncated":truncated,"export_limit":10000,"rows":rows}
        if format=="json": content=json.dumps(payload,default=str,allow_nan=False);media="application/json"
        else:
            output=io.StringIO(newline="")
            output.write("# "+json.dumps({k:v for k,v in payload.items() if k!="rows"},default=str)+"\n")
            fields=list(rows[0]) if rows else ["parameter_id" if kind=="results" else "trade_id"]
            writer=csv.DictWriter(output,fieldnames=fields);writer.writeheader()
            for row in rows: writer.writerow({key:escape_csv(value) for key,value in row.items()})
            content=output.getvalue();media="text/csv"
        return Response(content,media_type=media,headers={"Content-Disposition":f'attachment; filename="crash-twap-{kind}.{format}"',
            "X-Export-Truncated":str(truncated).lower(),"X-Export-Total-Matching":str(page["total"]),
            "X-Export-Limit":"10000","X-Artifact-Id":meta["artifact_id"]})

    return router
