"""Manual, isolated Store baseline; never uses a default runtime directory."""

import argparse
import json
from pathlib import Path
from time import perf_counter

from conftest import is_new_fixture_path
from engine.db import Store


def measure(root):
    root = root.resolve()
    if not is_new_fixture_path(root):
        raise ValueError('baseline requires a fresh directory under dashboard/.work')
    start = perf_counter()
    store = Store('demo', root)
    constructed = perf_counter() - start
    try:
        start = perf_counter()
        for _ in range(50):
            with store.connection() as con:
                assert con.execute("SELECT value FROM meta WHERE key='mode'").fetchone()[0] == 'demo'
        reads = perf_counter() - start
        start = perf_counter()
        for index in range(50):
            with store.connection(True) as con:
                con.execute('INSERT INTO meta VALUES(?,?)', (f'baseline-{index}', str(index)))
        writes = perf_counter() - start
        with store.connection() as con:
            assert con.execute("SELECT COUNT(*) FROM meta WHERE key LIKE 'baseline-%'").fetchone()[0] == 50
            version = con.execute('PRAGMA user_version').fetchone()[0]
        return dict(root=str(root), schema=version, construction_seconds=constructed,
                    read_count=50, read_seconds=reads, write_count=50, write_seconds=writes)
    finally:
        if hasattr(store, 'close'):
            store.close()


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--root', type=Path, required=True)
    print(json.dumps(measure(parser.parse_args().root)))
