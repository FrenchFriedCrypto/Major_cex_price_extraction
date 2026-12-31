"""App-scoped reset of saved shortlist states, independent of research artifacts."""
from fastapi import APIRouter
from pydantic import BaseModel, ConfigDict, Field

from .navigation import RESEARCH_APPS


class ShortlistResetInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    snapshot_id: str = Field(pattern=r"^[0-9a-f]{64}$")


def build_shortlist_reset_router(store, app_id: str) -> APIRouter:
    router = APIRouter()
    path = f"/api/research/{app_id}/annotations/reset-shortlist"
    label = RESEARCH_APPS[app_id]["label"]

    @router.get(path)
    def preview():
        return store.research_shortlist_reset_preview(app_id=app_id)

    @router.post(path)
    def reset(body: ShortlistResetInput):
        result = store.reset_research_shortlist(body.snapshot_id, app_id=app_id)
        result["message"] = (
            f"Moved {result['changed_count']} shortlisted {label} parameters to Candidate. "
            "Notes, tags and review provenance were retained."
            " Published snapshots are unchanged."
            if result["changed_count"] else f"No shortlisted {label} parameters need resetting."
        )
        return result

    return router
