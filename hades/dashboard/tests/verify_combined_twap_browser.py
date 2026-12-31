"""Run a standalone browser smoke against a disposable combined strategy artifact."""

import argparse
from datetime import date, datetime
from pathlib import Path
import subprocess

from conftest import is_new_fixture_path  # bootstrap paths before engine imports
from core.combined_twap_core import Engine, publish
from engine.app import create_app
from simulation_fixtures import candles, owned_loopback
from test_combined_twap_standalone import fixture_frames, parameter


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    args = parser.parse_args()
    root = args.root.resolve()
    if not is_new_fixture_path(root):
        raise ValueError("Use a fresh fixture directory inside .tmp or dashboard/.work")
    root.mkdir(parents=True)
    p = parameter()
    artifact = root / "sweep.duckdb"
    frames = fixture_frames()
    publish(p.app_id, [p], Engine(frames, date(2024, 1, 16)), artifact)
    market = root / "market"
    for symbol, frame in frames.items():
        candles(
            market,
            symbol=symbol,
            first=datetime(2024, 1, 1),
            closes=frame.close.tolist(),
        )
    app = create_app(
        "real",
        root=root / "runtime",
        start_jobs=False,
        combined_twap_research_path=root / "missing.duckdb",
        combined_twap_long_short_research_path=artifact,
        candle_data_path=market,
        combined_twap_candle_data_path=market,
    )
    with owned_loopback(app) as client:
        port = client.base_url.port
        subprocess.run(
            ["node", str(Path(__file__).with_suffix(".js")), str(root), str(port)],
            check=True,
            timeout=180,
        )


if __name__ == "__main__":
    main()
