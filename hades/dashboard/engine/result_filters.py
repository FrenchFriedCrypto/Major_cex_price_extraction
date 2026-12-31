"""Default screening thresholds for research Strategy Results HTML pages."""
from urllib.parse import urlencode

from fastapi.responses import RedirectResponse


def default_results_redirect(request, *, mean="min_mean", worst="min_worst",
                             completed="min_completed", initial=()):
    """Put missing defaults in the URL so every result action uses the same filters.

    Explicit blank values disable individual filters; API callers remain opt-in.
    """
    params = list(request.query_params.multi_items())
    if not params:
        params.extend(initial)
    present = {key for key, _ in params}
    defaults = ((mean, "0"), ("min_median", "0"), (worst, "-20"), (completed, "5"))
    missing = [(key, value) for key, value in defaults if key not in present]
    if missing:
        return RedirectResponse(f"{request.url.path}?{urlencode(params + missing)}", status_code=307)
    return None
