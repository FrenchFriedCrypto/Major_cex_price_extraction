import hashlib
import json

import pytest

from pc_futures_history import retired_preservation_record


def test_retired_statistics_are_pinned_and_do_not_require_legacy_parquet(tmp_path):
    baseline="d"*32
    relative=f"legacy/metadata/retired-legacy-futures-{baseline}.json"
    path=tmp_path/relative;path.parent.mkdir(parents=True)
    record={"baseline_snapshot_id":baseline,"retired_path":"legacy/futures","permanently_deleted":True,
            "historical_preservation_statistics":{"bitget/1d":{"row_count":1,"rows_by_symbol":{"AAAUSDT":1}}}}
    content=json.dumps(record).encode();path.write_bytes(content)
    active={"legacy_preservation":{"preserved_rows":0,"metadata_files":[{"path":relative,
        "size_bytes":len(content),"sha256":hashlib.sha256(content).hexdigest()}]}}
    assert not (tmp_path/"legacy/futures").exists()
    assert retired_preservation_record(tmp_path,active,baseline)==record
    path.write_bytes(content.replace(b"AAAUSDT",b"BBBUSDT"))
    with pytest.raises(ValueError,match="statistics differ"):
        retired_preservation_record(tmp_path,active,baseline)
