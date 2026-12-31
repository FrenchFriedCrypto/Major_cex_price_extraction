"""C6 Portfolio routes; legacy endpoints retain their existing contracts."""

import re
import sqlite3
from typing import Annotated, Literal

from fastapi import APIRouter, HTTPException, Request
from fastapi.responses import HTMLResponse, JSONResponse
from pydantic import BaseModel, ConfigDict, Field, StrictInt

from .contracts import Id
from .portfolio_exports import export_payload, export_response
from .portfolio_models import APP_IDS
from .simulation import SimulationConflict
from .simulation_reads import ExportLimit


class ControlInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    command: Literal["start", "pause", "resume", "stop"]
    portfolio_id: Annotated[str, Field(pattern=r"^[0-9a-f]{32}$")] | None
    control_request_key: Id
    expected_control_revision: Annotated[StrictInt, Field(ge=0)]


class SettingsInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    settings_request_key: Id
    expected_operational_revision: Annotated[StrictInt, Field(ge=0)]
    calculation_timeout_seconds: Annotated[StrictInt, Field(ge=1, le=900)]


def portfolio_error(
    code, message, status=422, *, retryable=False, current=None, fields=None
):
    return JSONResponse(
        {
            "error": {
                "code": code,
                "message": str(message)[:3000],
                "retryable": retryable,
                "field_errors": (fields or [])[:20],
                "current": current,
            }
        },
        status_code=status,
        headers={"Cache-Control": "no-store"},
    )


def build_portfolio_router(sim, reads, render, cookie_name, csrf):
    router = APIRouter()

    def current(kind=None):
        try:
            value = reads.read("settings" if kind == "settings" else "revision")
            result = dict(
                value["data"]["control"],
                state_revision=value["state_revision"],
                read_token=value["read_token"],
            )
            if kind == "settings":
                result.update(value["data"]["operational_settings"])
            return result
        except (ValueError, RuntimeError, sqlite3.Error):
            return None

    def run(callback, *, kind=None):
        try:
            result = callback()
            return (JSONResponse(result, headers={"Cache-Control": "no-store"})
                    if isinstance(result, dict) else result)
        except SimulationConflict as exc:
            return portfolio_error(exc.code, str(exc), 409, current=current(kind))
        except ExportLimit as exc:
            return portfolio_error("export_limit_exceeded", str(exc), 413,
                                   current={"total_matching": exc.count,
                                            "export_limit": 10_000})
        except LookupError as exc:
            return portfolio_error("not_found", str(exc), 404)
        except ValueError as exc:
            return portfolio_error("invalid_query", str(exc))
        except (sqlite3.Error, RuntimeError, OSError):
            return portfolio_error(
                "store_unavailable",
                "Local storage or runtime is temporarily unavailable; retry the same request.",
                503,
                retryable=True,
            )

    @router.get("/api/portfolio/positions/{lot_id}/export.json")
    def lot_export(lot_id: str, request: Request):
        def produce():
            if not re.fullmatch("[0-9a-f]{64}", lot_id):
                raise ValueError("Malformed lot identity")
            params = reads.validate_query("lot", request.query_params.multi_items())
            snapshot = reads.read("lot", params, lot_id)
            content, metadata = export_payload(snapshot, "lot", "json")
            return export_response(content, metadata, "lot", "json", suffix="-" + lot_id)
        return run(produce)

    @router.get("/api/portfolio/settings/export.json")
    def settings_export(request: Request):
        def produce():
            params = reads.validate_query("settings", request.query_params.multi_items())
            snapshot = reads.read("settings", params)
            content, metadata = export_payload(snapshot, "settings", "json")
            return export_response(content, metadata, "settings", "json")
        return run(produce)

    @router.get("/api/portfolio/export")
    def export(request: Request):
        def produce():
            pairs = list(request.query_params.multi_items())
            entity = [value for key, value in pairs if key == "entity"]
            formats = [value for key, value in pairs if key == "format"]
            if len(entity) != 1 or entity[0] not in ("positions", "activity"):
                raise ValueError("Exactly one valid export entity is required")
            if len(formats) != 1 or formats[0] not in ("csv", "json"):
                raise ValueError("Exactly one valid export format is required")
            params = reads.validate_query("export_" + entity[0],
                                          [(key, value) for key, value in pairs
                                           if key not in ("entity", "format")])
            snapshot = reads.read("export_" + entity[0], params)
            content, metadata = export_payload(snapshot, entity[0], formats[0])
            return export_response(content, metadata, entity[0], formats[0])
        return run(produce)

    @router.get("/api/portfolio/positions/{lot_id}")
    def detail(lot_id: str, request: Request):
        def read():
            if not re.fullmatch("[0-9a-f]{64}", lot_id):
                raise ValueError("Malformed lot identity")
            params = reads.validate_query("lot", request.query_params.multi_items())
            return reads.read("lot", params, lot_id)

        return run(read)

    @router.get("/api/portfolio/baskets/{basket_id}")
    def basket(basket_id: str, request: Request):
        def read():
            if not re.fullmatch("[0-9a-f]{64}", basket_id):
                raise ValueError("Malformed basket identity")
            params = reads.validate_query("lot", request.query_params.multi_items())
            params["basket_event_id"] = basket_id
            result = reads.read("positions", params)
            if not result["data"]["pagination"]["total_matching"]:
                raise LookupError("Basket not found in this mode.")
            result["data"] = {
                "basket_event_id": basket_id,
                "basket_member_count_total": result["data"]["pagination"][
                    "total_matching"
                ],
                "matching_lot_count": result["data"]["pagination"]["total_matching"],
                "summary": result["data"]["summary"],
                "members_url": "/portfolio/positions?basket_event_id=" + basket_id,
            }
            return result

        return run(read)

    @router.get("/api/portfolio/{view}")
    def get(
        view: Literal[
            "overview", "positions", "activity", "settings", "health", "revision"
        ],
        request: Request,
    ):
        return run(
            lambda: reads.read(
                view, reads.validate_query(view, request.query_params.multi_items())
            )
        )

    def mutation(kind, payload):
        receipt, replayed = getattr(sim, kind)(payload)
        if kind == "control":
            sim.finish_stop()
        now = reads.read("settings" if kind == "settings" else "revision")
        value = dict(
            now["data"]["control"],
            state_revision=now["state_revision"],
            read_token=now["read_token"],
        )
        if kind == "settings":
            value.update(now["data"]["operational_settings"])
        return dict(
            read_schema_version=1,
            mode=sim.store.mode,
            simulation_label="Simulation",
            receipt=receipt,
            replayed=replayed,
            current=value,
        )

    @router.post("/api/portfolio/control")
    def control(body: ControlInput):
        return run(lambda: mutation("control", body.model_dump()))

    @router.post("/api/portfolio/settings")
    def settings(body: SettingsInput):
        return run(lambda: mutation("settings", body.model_dump()), kind="settings")

    @router.get("/portfolio", response_class=HTMLResponse)
    @router.get("/portfolio/overview", response_class=HTMLResponse)
    @router.get("/portfolio/positions", response_class=HTMLResponse)
    @router.get("/portfolio/settings", response_class=HTMLResponse)
    @router.get("/portfolio/activity", response_class=HTMLResponse)
    @router.get("/portfolio/positions/{lot_id}", response_class=HTMLResponse)
    @router.get("/portfolio/baskets/{basket_id}", response_class=HTMLResponse)
    def page(request: Request, lot_id: str | None = None, basket_id: str | None = None):
        if lot_id and not re.fullmatch("[0-9a-f]{64}", lot_id):
            raise HTTPException(422, "Invalid position identity")
        if basket_id and not re.fullmatch("[0-9a-f]{64}", basket_id):
            raise HTTPException(422, "Invalid basket identity")
        page_view = ("lot" if lot_id else "basket" if basket_id else
                     "activity" if request.url.path == "/portfolio/activity" else
                     "settings" if request.url.path == "/portfolio/settings" else
                     "positions" if request.url.path == "/portfolio/positions" else "overview")
        try:
            reads.validate_query("lot" if page_view == "basket" else page_view,
                                 request.query_params.multi_items())
            if lot_id:
                reads.read("lot", {}, lot_id)
            if basket_id and not reads.read("positions", {"basket_event_id": basket_id,
                                                          "page_size": 1})["data"]["pagination"]["total_matching"]:
                raise LookupError("Basket not found in this mode.")
        except ValueError:
            raise HTTPException(422, "Invalid Portfolio query.")
        except LookupError:
            raise HTTPException(404, "Portfolio detail not found in this mode.")
        except (sqlite3.Error, RuntimeError):
            raise HTTPException(503, "Saved Portfolio data is temporarily unavailable.")
        response = HTMLResponse(
            render(
                "portfolio.html",
                title="Portfolio · Simulation",
                view="portfolio",
                portfolio_lot_id=lot_id or "",
                portfolio_basket_id=basket_id or "",
                portfolio_page=request.url.path,
                portfolio_view=page_view,
                simulation_app_ids=APP_IDS,
            )
        )
        response.set_cookie(cookie_name, csrf, httponly=True, samesite="strict")
        return response

    return router
