"""Import paths and isolated fixtures for new dashboard implementation tests.

Importing this bootstrap does not construct a Store, app, or coordinator.
"""

from datetime import datetime, timezone
from pathlib import Path
import sys

import pytest


APP_ROOT = Path(__file__).resolve().parents[1]
HADES_ROOT = APP_ROOT.parent
REPO_ROOT = APP_ROOT.parents[2]

for import_root in (REPO_ROOT, HADES_ROOT, APP_ROOT):
    if str(import_root) not in sys.path:
        sys.path.insert(0, str(import_root))


def is_new_fixture_path(path):
    """Permit a fresh child of the app work area or the historical repo test root."""
    target = path.resolve()
    roots = (APP_ROOT / ".work", REPO_ROOT / ".tmp")
    return not target.exists() and any(root.resolve() in target.parents for root in roots)


@pytest.fixture
def fixed_clock():
    """Return a deterministic aware UTC clock suitable for Store/create_app."""
    instant = datetime(2026, 11, 25, 12, 30, tzinfo=timezone.utc)
    return lambda: instant


@pytest.fixture
def runtime_root(tmp_path):
    """Reserve a per-test runtime path without creating or opening a database."""
    return tmp_path / "runtime"
