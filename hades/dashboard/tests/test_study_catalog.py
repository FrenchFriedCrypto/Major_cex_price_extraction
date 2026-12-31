"""Phase 1 capability and process contracts for the registered dashboard studies."""

import os
from pathlib import Path
import subprocess
import sys
from types import SimpleNamespace
from typing import get_args

import pytest

from core.study_catalog import EXACT_ID_STUDIES, HADES_ROOT, LIVE_STUDIES, STUDY_CATALOG
from engine.jobs import Coordinator
from engine.navigation import RESEARCH_APPS
from engine.output_contracts import AppId
from engine.portfolio_models import IDENTITIES as PORTFOLIO_IDENTITIES
from engine.simulation_adapters import ADAPTERS
from engine.study_contracts import STUDY_METHODS, StudyAppId
from engine.tracker import IDENTITIES


# Preserve the public navigation order and the distinction between research and Signals.
MODULE = "engine.study_evaluator"
BINDINGS = (
    ("spikescope", "05_spike_price.py", "05_spike_price.py"),
    ("low-volatility", "03_low_volatile.py", "03_low_volatile.py"),
    ("dip", "02e_intraday_dip_all_markets.py", "core/dip_study.py"),
    ("crash-twap", "01_crash_twap.py", "01_crash_twap.py"),
    ("intraday-spike", None, None),
    ("intraday-dip-spike-combined", "02f_intraday_dip_spike_combined_all_markets.py", "core/dip_study.py"),
    ("combined-twap", "01b_combined_twap.py", "01b_combined_twap.py"),
    ("combined-twap-long-short", "01e_combined_twap_crash_long_spike_short.py", "01e_combined_twap_crash_long_spike_short.py"),
    ("spike-twap", "01a_spike_twap.py", MODULE),
    ("vol-threshold", "02z_vol_threshold_all_markets.py", MODULE),
    ("vol-threshold-directional", "02z_vol_threshold_directional_all_markets.py", MODULE),
    ("high-volatility-short", "03b_high_volotile_short.py", MODULE),
    ("spike-price-short", "05a_spike_price_short.py", MODULE),
)


def test_catalog_matches_navigation_and_persisted_contracts():
    assert list(RESEARCH_APPS) == list(STUDY_CATALOG) == [app for app, _, _ in BINDINGS]
    assert set(STUDY_CATALOG) == set(get_args(AppId)) == set(PORTFOLIO_IDENTITIES)
    assert {app: adapter.app_id for app, adapter in ADAPTERS.items()} == {app: app for app in PORTFOLIO_IDENTITIES}
    assert set(LIVE_STUDIES) == {app for app, _, live in BINDINGS if live}
    assert set(EXACT_ID_STUDIES) == set(get_args(StudyAppId)) == set(STUDY_METHODS)
    assert {app for app, study in STUDY_CATALOG.items() if study.manual_track} == set(IDENTITIES) == {
        "spikescope", "low-volatility", "dip", "crash-twap",
    }


@pytest.mark.parametrize("app,producer,live", BINDINGS)
def test_registered_command_resolves_from_any_working_directory(app, producer, live, tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    study = STUDY_CATALOG[app]
    job = SimpleNamespace(app_id=app, job_id="test-id")
    paths = Path("stage.json"), Path("shortlist.json"), Path("data")
    assert (HADES_ROOT / study.calculation).is_file()
    if producer is None:
        with pytest.raises(ValueError, match="no active research producer"):
            study.producer_path()
        with pytest.raises(ValueError, match="unsupported live-indicator"):
            Coordinator._live_command(job, *paths)
        return
    assert study.producer_path() == HADES_ROOT / producer
    assert study.producer_path().is_file()
    target = ["-m", MODULE] if live == MODULE else [str(HADES_ROOT / live)]
    argv = Coordinator._live_command(job, *paths)
    assert argv == [
        sys.executable, *target, "live", "--shortlist", str(tmp_path / "shortlist.json"),
        "--output", str(tmp_path / "stage.json"), "--data-dir", str(tmp_path / "data"), "--request-id", "test-id",
    ]
    dashboard = HADES_ROOT / "dashboard"
    help_run = subprocess.run(
        [sys.executable, *target, "live", "--help"], cwd=dashboard,
        env={**os.environ, "PYTHONPATH": str(dashboard)}, capture_output=True, text=True, timeout=30,
    )
    assert help_run.returncode == 0, help_run.stderr
    assert "--shortlist" in help_run.stdout


def test_arbitrary_app_cannot_select_an_executable(tmp_path):
    job = SimpleNamespace(app_id="../unregistered.py", job_id="test-id")
    with pytest.raises(ValueError, match="unsupported live-indicator"):
        Coordinator._live_command(job, tmp_path, tmp_path, tmp_path)


def test_catalog_and_navigation_import_without_web_or_research_dependencies(tmp_path):
    # Isolated mode and no site packages make accidental third-party dependencies observable.
    code = """import sys
sys.path.insert(0, sys.argv[1])
from engine.navigation import RESEARCH_APPS
from core.study_catalog import STUDY_CATALOG
assert list(RESEARCH_APPS) == list(STUDY_CATALOG)
assert not any(name.startswith(("research_lab", "engine.app", "dashboard.engine.app")) for name in sys.modules)
"""
    result = subprocess.run(
        [sys.executable, "-I", "-S", "-c", code, str(HADES_ROOT / "dashboard")],
        cwd=tmp_path, capture_output=True, text=True, timeout=10,
    )
    assert result.returncode == 0, result.stderr
