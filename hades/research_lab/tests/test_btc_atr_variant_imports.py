"""BTC ATR variants remain distinct across native evidence and Lab imports."""

from contextlib import closing
from pathlib import Path
import shutil
import sys

import duckdb
from fastapi.testclient import TestClient
import pytest

LAB = Path(__file__).resolve().parents[1]
for root in (LAB, LAB.parent):
    if str(root) not in sys.path:
        sys.path.insert(0, str(root))

from lab.app import create_app  # noqa: E402
from lab.models import ShortlistInput  # noqa: E402
from lab.store import Store  # noqa: E402


VARIANTS = [
    ("btc_atr_bottom_source", "btc_atr_alt_bottom", "bottom", "long"),
    ("btc_atr_short_source", "btc_atr_alt_short", "top", "short"),
    ("btc_atr_bottom_short_source", "btc_atr_alt_bottom_short", "bottom", "short"),
]


def test_all_atr_variants_coexist(
    tmp_path,
    btc_atr_source,
    btc_atr_bottom_source,
    btc_atr_short_source,
    btc_atr_bottom_short_source,
):
    paths = (
        btc_atr_source,
        btc_atr_bottom_source,
        btc_atr_short_source,
        btc_atr_bottom_short_source,
    )
    store = Store(tmp_path / "lab")
    identities = set()
    for source in paths:
        original = source.read_bytes()
        receipt = store.import_artifact(source)
        assert receipt["status"] == "imported"
        run = store.get_run(receipt["run_id"])
        assert store.artifact_path(run).read_bytes() == original
        rows = store.results(run["id"])["rows"]
        assert len(rows) == 8
        ids = {r["parameter_id"] for r in rows}
        assert not identities.intersection(ids)
        identities.update(ids)
        store.save_shortlist(
            ShortlistInput(
                run_id=run["id"],
                parameter_id=max(rows, key=lambda r: r["metrics"]["closed_trades"])[
                    "parameter_id"
                ],
            )
        )
    expected = {
        "btc_atr_alt",
        "btc_atr_alt_bottom",
        "btc_atr_alt_short",
        "btc_atr_alt_bottom_short",
    }
    assert {r["kind"] for r in store.runs()} == expected
    assert {e["spec"]["kind"] for e in store.experiments()} == expected
    for mode in ("original", "stop80", "stop60", "stop40"):
        assert len(store.shortlist(mode=mode)) == 4
    receipts = {r["source"]: r for r in store.import_existing(paths[0].parent)}
    assert all(receipts[str(source)]["status"] == "existing" for source in paths)
    assert len(store.runs()) == 4
    run_ids = [r["id"] for r in store.runs()]
    assert store.compare(run_ids)["total"] == 0
    removed = store.get_run(store.runs()[0]["id"])
    store.delete_run(removed["id"])
    assert store.import_artifact(Path(removed["source_path"]))["status"] == "deleted"
    assert len(store.runs()) == len(store.shortlist()) == 3


@pytest.mark.parametrize("fixture,kind,tail,side", VARIANTS)
@pytest.mark.parametrize(
    "mutation", ["tail", "side", "returns", "grid", "counts", "coverage"]
)
def test_atr_variant_rejects_inconsistent_evidence(
    tmp_path, request, fixture, kind, tail, side, mutation
):
    source = request.getfixturevalue(fixture)
    path = tmp_path / "invalid.duckdb"
    shutil.copyfile(source, path)
    changes = {
        "tail": "UPDATE parameter_results SET methodology_version='btc-atr-alt.raw-atr-rank-independent-horizons.v1'",
        "side": "UPDATE parameter_trades SET position_side='long'"
        if side == "short"
        else "UPDATE parameter_trades SET position_side='short'",
        "returns": "UPDATE parameter_trades SET gross_return_pct=999 WHERE status='closed'",
        "grid": "UPDATE sweep_metadata SET evaluated_grid_json='[]'",
        "counts": "UPDATE sweep_metadata SET table_counts_json='[]'",
        "coverage": "UPDATE sweep_metadata SET parameter_count=999",
    }
    with closing(duckdb.connect(str(path))) as db:
        db.execute(changes[mutation])
    store = Store(tmp_path / "lab")
    with pytest.raises(ValueError):
        store.import_artifact(path)
    assert store.runs() == []


@pytest.mark.parametrize("fixture,kind,tail,side", VARIANTS)
def test_atr_variant_preserves_empty_filtered_run(
    tmp_path, btc_atr_source_factory, fixture, kind, tail, side
):
    source = btc_atr_source_factory(tmp_path, tail, side, minimum_closed_trades=1000000)
    app = create_app(tmp_path / "lab")
    store = app.state.store
    run = store.get_run(store.import_artifact(source)["run_id"])
    assert run["kind"] == kind and run["summary"]["parameter_count"] == 0
    assert (
        run["manifest"]["generated_parameter_count"]
        == run["manifest"]["discarded_parameter_count"]
        == 8
    )
    assert run["manifest"]["minimum_closed_trades"] == 1000000
    with TestClient(app, base_url="http://localhost") as client:
        for mode in ("original", "stop80", "stop60", "stop40"):
            response = client.get(
                f"/api/runs/{run['id']}/strategy-metrics", params={"accounting": mode}
            )
            assert response.status_code == 200, response.text
            assert response.json()["total"] == 0 and response.json()["rows"] == []
            assert (
                client.get(
                    f"/api/runs/{run['id']}/results", params={"accounting": mode}
                ).json()["total"]
                == 0
            )
