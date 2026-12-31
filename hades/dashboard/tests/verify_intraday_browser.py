"""Serve disposable native intraday artifacts for browser acceptance."""

import argparse
from datetime import datetime, timezone
from pathlib import Path
import subprocess

from conftest import is_new_fixture_path
from pytest import MonkeyPatch

from engine.app import create_app
from simulation_fixtures import owned_loopback
from test_intraday_dashboard_integration import STUDIES, artifact_fixture, write_market


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    root = parser.parse_args().root.resolve()
    if not is_new_fixture_path(root):
        raise ValueError("Use a fresh directory under dashboard/.work or .tmp")
    root.mkdir(parents=True)
    options = dict.fromkeys(("research_path", "low_volatility_research_path",
                             "dip_research_path", "crash_twap_research_path", "combined_twap_research_path",
                             "combined_twap_long_short_research_path"), root / "missing.duckdb")
    for app_id, script, path_arg in STUDIES:
        folder = root / app_id
        folder.mkdir()
        with MonkeyPatch.context() as patch:
            artifact, raw = artifact_fixture(folder, script, patch)
        options[path_arg] = artifact
    write_market(root / "market", raw)
    app = create_app("real", root=root / "runtime", start_jobs=False,
                     clock=lambda: datetime(2026, 1, 2, tzinfo=timezone.utc),
                     dip_candle_data_path=root / "market", candle_data_path=root / "market", **options)
    with owned_loopback(app) as client:
        subprocess.run(["node", str(Path(__file__).with_suffix(".js")), str(root), str(client.base_url.port)],
                       check=True, timeout=180)


if __name__ == "__main__":
    main()
