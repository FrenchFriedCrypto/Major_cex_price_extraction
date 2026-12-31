"""Upgrade an existing Lab catalog, including archived and shortlisted results."""

import json
from pathlib import Path
import sys
from fastapi.testclient import TestClient

LAB = Path(__file__).resolve().parents[1]
if str(LAB) not in sys.path:
    sys.path.insert(0, str(LAB))

from lab.app import create_app
from lab.store import Store


def test_startup_removes_both_study_formats_and_only_their_results(tmp_path):
    store = Store(tmp_path)
    with store.connect() as db:
        for kind in ("low_volume", "low_volume_all_markets", "low_volatility"):
            spec = json.dumps({"kind": kind})
            db.execute("INSERT INTO experiments VALUES(?,?,'','draft',?,'day','day')", (kind, kind, spec))
            db.execute("""INSERT INTO runs(id,experiment_id,experiment_name,kind,state,spec_json,created_at,origin)
                VALUES(?,?,?,?,'complete',?,'day','import')""", (kind, kind, kind, kind, spec))
            db.execute("INSERT INTO results VALUES(?,'p','p','ALL','{}','{}',NULL,NULL,NULL,0,NULL)", (kind,))
            db.execute("INSERT INTO shortlist VALUES(?,'p','watch','','','day','day')", (kind,))
            db.execute("INSERT INTO notes VALUES(?,'note','body',NULL,?,'day','day')", (kind, kind))
            archive = store.run_dir(kind)
            archive.mkdir(parents=True)
            (archive / "evidence").write_text(kind)
    for _ in range(2):
        with TestClient(create_app(tmp_path), base_url="http://localhost"):
            with store.connect() as db:
                for table, owner in (("experiments","id"), ("runs","id"), ("results","run_id"),
                                     ("shortlist","run_id"), ("notes","run_id")):
                    assert [row[0] for row in db.execute(f"SELECT {owner} FROM {table}")] == ["low_volatility"]
                assert not db.execute("PRAGMA foreign_key_check").fetchall()
            assert [p.name for p in (tmp_path / "runs").iterdir()] == ["low_volatility"]
