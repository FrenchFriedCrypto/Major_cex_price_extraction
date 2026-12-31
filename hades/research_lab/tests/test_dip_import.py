"""Lab integration using actual Dip producer artifacts, not a TWAP imitation."""

from contextlib import closing
from pathlib import Path
import shutil
import sys

import duckdb
import pandas as pd
import pytest
from fastapi.testclient import TestClient

LAB = Path(__file__).resolve().parents[1]
for root in (LAB, LAB.parent):
    if str(root) not in sys.path:
        sys.path.insert(0, str(root))

from lab.app import create_app  # noqa: E402
from lab.store import Store  # noqa: E402
from test_lab import request_headers  # noqa: E402


def test_dip_import_api_and_accounting(tmp_path, dip_source):
    store = Store(tmp_path / "lab")
    original_bytes = dip_source.read_bytes()
    imports = store.import_existing(dip_source.parent)
    assert all(r["source"] != str(dip_source) for r in imports)
    result = store.import_artifact(dip_source)  # Seed a historical archived run.
    assert result["status"] == "imported", result
    run_id = result["run_id"]
    assert store.import_artifact(dip_source)["status"] == "existing"
    run = store.get_run(run_id)
    assert run["kind"] == "dip" and run["fingerprint"] is None
    assert run["manifest"]["completion_status"] == "completed_with_skips"
    assert run["manifest"]["skipped_evaluations"] == 2
    assert run["summary"]["parameter_count"] == 2
    assert store.artifact_path(run).read_bytes() == original_bytes

    with TestClient(create_app(store.root, output_root=dip_source.parent), base_url="http://localhost") as client:
        headers = request_headers(client)
        refresh = client.post("/api/import", headers=headers)
        assert refresh.status_code == 200
        assert all(r["source"] != str(dip_source) for r in refresh.json())
        base = f"/api/runs/{run_id}"
        rows = client.get(f"{base}/results", params={"benchmark": "AAAUSDT"}).json()["rows"]
        assert len(rows) == 2
        assert client.get(f"{base}/results", params={"benchmark": "MISSINGUSDT"}).json()["total"] == 0
        dropped = next(row for row in rows if row["settings"]["analysis"] == "intraday-drop"
                       and row["settings"]["threshold_fraction"] == .05)
        assert dropped["settings"] == {"symbol": "AAAUSDT", "analysis": "intraday-drop",
                                       "threshold_fraction": .05, "horizon_days": 2,
                                       "signal_mode": None, "crossings_only": None}
        assert all(row["settings"]["crossings_only"] is None for row in rows)
        assert any(row["metrics"]["closed_trades"] == 0 and row["metrics"]["mean_return_pct"] is None for row in rows)
        parameter = dropped["parameter_id"]
        detail = f"{base}/parameters/{parameter}"
        original = client.get(detail).json()
        assert original["metrics"]["closed_trades"] == 1
        assert original["metrics"]["mean_return_pct"] == pytest.approx((12 / 9.5 - 1) * 100)
        assert client.post("/api/shortlist", headers=headers,
                           json={"run_id": run_id, "parameter_id": parameter}).status_code == 201
        for mode, threshold in (("original", None), ("stop80", -80), ("stop60", -60), ("stop40", -40)):
            response = client.get(f"{base}/strategy-metrics", params={"benchmark": "AAAUSDT", "accounting": mode})
            assert response.status_code == 200, response.text
            page = response.json()
            observed = next(row for row in page["rows"] if row["parameter_id"] == parameter)
            assert observed["metrics"]["signals"] == 5
            assert observed["metrics"]["filled_count"] == 2
            assert observed["metrics"]["blocked_signals"] == 3
            assert observed["metrics"]["pending_trades"] == 1
            if threshold is not None:
                stopped = client.get(detail, params={"accounting": mode}).json()
                assert stopped["metrics"]["mean_return_pct"] == observed["metrics"]["mean_return_pct"] == threshold
                assert stopped["metrics"]["stopped_trades"] == 1
                assert stopped["equity"]["points"][-1]["cumulative_return_pct"] == threshold
                trades = client.get(f"{detail}/trades", params={"accounting": mode}).json()
                assert trades["total"] == 2
                assert trades["rows"][0]["stop_applied"] is True
                assert trades["rows"][0]["strategy_return_pct"] == trades["rows"][0]["mae_pct"] == threshold
                assert trades["rows"][1]["outcome_status"] == "pending"
                assert trades["rows"][1]["stop_applied"] is False
                assert client.get("/api/shortlist", params={"accounting": mode}).json()[0]["metrics"]["mean_return_pct"] == threshold
        restored = client.get(detail).json()
        assert restored["metrics"] == original["metrics"] and restored["equity"] == original["equity"]
        experiment = client.get("/api/experiments").json()[0]
        assert not experiment["runnable"]
        assert client.post(f"/api/experiments/{experiment['id']}/run", headers=headers).status_code == 409
        edited = {"spec": experiment["spec"], "name": "Dip review", "hypothesis": "Record findings"}
        assert client.put(f"/api/experiments/{experiment['id']}", json=edited, headers=headers).status_code == 200
        assert client.post("/api/experiments", json=edited, headers=headers).status_code == 409

    # The next producer generation is a new immutable run under the same experiment.
    with closing(duckdb.connect(str(dip_source))) as db:
        db.execute("UPDATE sweep_metadata SET generated_at_utc=generated_at_utc+INTERVAL '1 day'")
    second = store.import_artifact(dip_source)["run_id"]
    assert second != run_id and store.get_run(second)["experiment_id"] == run["experiment_id"]
    assert "fingerprints" in store.compare([run_id, second])["reason"]
    assert store.artifact_path(run).read_bytes() == original_bytes


@pytest.mark.parametrize("change", [
    "UPDATE sweep_metadata SET completion_status='partial'",
    "UPDATE sweep_metadata SET storage_schema_version=2",
    "UPDATE sweep_metadata SET completed_evaluations=999",
    "UPDATE sweep_metadata SET parameter_grid_json='null'",
    "UPDATE parameter_results SET mae_count=999",
    "UPDATE parameter_trades SET position_side='short'",
    "UPDATE parameter_trades SET mae_pct=-150 WHERE status='closed'; "
    "UPDATE parameter_results SET mean_mae_pct=-150,worst_mae_pct=-150 WHERE mae_count>0",
    "DELETE FROM sweep_metadata",
])
def test_reject_invalid_dip_generation(tmp_path, dip_source, change):
    path = tmp_path / "bad.duckdb"
    shutil.copyfile(dip_source, path)
    with closing(duckdb.connect(str(path))) as db:
        db.execute(change)
    store = Store(tmp_path / "invalid")
    with pytest.raises(ValueError):
        store.import_artifact(path)
    assert store.runs() == []


def test_import_all_four_intraday_variants(tmp_path, monkeypatch):
    from core import dip_study
    producers = (
        ("intraday-drop", "intraday-dip", "long", 90.),
        ("intraday-drop-short", "intraday-dip-short", "short", 90.),
        ("intraday-spike", "intraday-spike-long", "long", 110.),
        ("intraday-spike-short", "intraday-spike-short", "short", 110.),
    )
    root = tmp_path / "intraday-output"
    raw = pd.DataFrame({
        "Open time": pd.date_range("2024-01-01", periods=5 * 288, freq="5min"),
        "Open": 100., "High": 105., "Low": 95., "Close": 100.,
    })
    # One closed trade followed by a pending trade in each producer. On the
    # first trade's path price rises above twice either short entry price.
    raw.loc[5, ["High", "Low"]] = [120., 80.]
    raw.loc[288 + 10, "High"] = 300.
    raw.loc[3 * 288 + 5, ["High", "Low"]] = [120., 80.]

    sources = {}
    for analysis, *_ in producers:
        sweep = dip_study.IntradaySweep(analysis)
        for key, value in {
            "OUTPUT_DIR": root, "SOURCE_CUTOFF_UTC": "2024-01-05T23:55:00Z",
            "THRESHOLDS": (.1,), "HORIZON_DAYS": (2,), "MAX_WORKERS": 1,
            "MIN_CLOSED_TRADES": 0,
        }.items():
            monkeypatch.setattr(sweep, key, value)
        monkeypatch.setattr(sweep, "select_source_symbols", lambda *_: (["AAAUSDT"], 1))
        monkeypatch.setattr(sweep, "iter_research_histories", lambda *_: (frame for frame in (raw,)))
        sweep.main()
        sources[analysis] = root / sweep.ARTIFACT_OUTPUT_FILENAME

    store = Store(tmp_path / "lab")
    assert all(r["source"] not in {str(path) for path in sources.values()} for r in store.import_existing(root))
    imports = {str(path): store.import_artifact(path) for path in sources.values()}
    assert len(store.runs()) == len(store.experiments()) == 4
    with TestClient(create_app(store.root, output_root=root), base_url="http://localhost") as client:
        for analysis, experiment, side, entry in producers:
            path = sources[analysis]
            receipt = imports[str(path)]
            assert receipt["status"] == "imported", receipt
            run_id = receipt["run_id"]
            run = store.get_run(run_id)
            assert run["experiment_id"] == experiment
            assert run["manifest"]["parameter_grid"]["analyses"] == [analysis]
            assert store.artifact_path(run).read_bytes() == path.read_bytes()
            assert store.import_artifact(path)["status"] == "existing"

            base = f"/api/runs/{run_id}"
            response = client.get(f"{base}/strategy-metrics", params={"benchmark": "AAAUSDT"})
            assert response.status_code == 200, response.text
            row, = response.json()["rows"]
            assert row["settings"]["analysis"] == analysis
            assert row["metrics"]["closed_trades"] == 1
            assert row["metrics"]["pending_trades"] == 1
            expected_return = (100 / entry - 1) * 100 * (-1 if side == "short" else 1)
            expected_mae = (1 - 300 / entry) * 100 if side == "short" else (80 / entry - 1) * 100
            assert row["metrics"]["mean_return_pct"] == pytest.approx(expected_return)
            assert row["metrics"]["worst_mae_pct"] == pytest.approx(expected_mae)

            detail = f"{base}/parameters/{row['parameter_id']}"
            trades = client.get(f"{detail}/trades").json()["rows"]
            assert [trade["position_side"] for trade in trades] == [side, side]
            assert trades[0]["strategy_return_pct"] == pytest.approx(expected_return)
            assert trades[0]["mae_pct"] == pytest.approx(expected_mae)
            assert trades[1]["outcome_status"] == "pending"
            if side == "short":
                assert expected_mae < -100  # Legitimate adverse excursion for a short.
                adjusted = client.get(detail, params={"accounting": "stop80"}).json()
                assert adjusted["metrics"]["mean_return_pct"] == -80
                assert adjusted["metrics"]["worst_mae_pct"] == -80
                assert adjusted["equity"]["points"][-1]["cumulative_return_pct"] == -80

    assert not any(receipt["source"] in imports for receipt in store.import_existing(root))
    assert len(store.runs()) == 4
