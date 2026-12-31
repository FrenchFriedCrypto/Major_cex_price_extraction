from contextlib import closing
import hashlib
import json
import os
import sqlite3
import subprocess
import sys

import pytest
from starlette.testclient import TestClient

from engine.app import create_app
from engine.db import Store
from engine.ownership import RuntimeOwnership
from engine.portfolio import SimulationLedger
from engine.registry import APP_ROOT
from portfolio_fixtures import Clock, start


def test_guard_precedes_store_migrations_and_app_construction(tmp_path, monkeypatch):
    root = tmp_path / 'owned'
    with RuntimeOwnership(root, 'demo'):
        monkeypatch.setattr(Store, 'migrate', lambda self: pytest.fail('migrated without ownership'))
        with pytest.raises(RuntimeError, match='running dashboard'):
            Store('demo', root)
        with pytest.raises(RuntimeError, match='running dashboard'):
            create_app('demo', root=root, start_jobs=False)
        assert not (root / 'demo.sqlite3').exists()
        assert not (root / 'demo').exists()


def test_explicit_lease_reuse_and_construction_failure_release(tmp_path, monkeypatch):
    root = tmp_path / 'owned'
    owner = RuntimeOwnership(root, 'demo')
    first = Store('demo', root, ownership=owner)
    second = Store('demo', root, ownership=owner)
    owner.close()
    first.close()
    with pytest.raises(RuntimeError):
        Store('demo', root)
    second.close()
    with Store('demo', root):
        pass
    real_migrate = Store.migrate
    monkeypatch.setattr(Store, 'migrate', lambda self: (_ for _ in ()).throw(ValueError('injected migration failure')))
    with pytest.raises(ValueError, match='injected'):
        Store('demo', root)
    monkeypatch.setattr(Store, 'migrate', real_migrate)
    with Store('demo', root) as restored:
        restored.close()
        with pytest.raises(RuntimeError, match='ownership'):
            with restored.connection(True):
                pytest.fail('closed Store opened a writer')


def test_process_cannot_migrate_a_root_owned_by_another_process(tmp_path):
    root = tmp_path / 'owned'
    with Store('demo', root):
        code = "import sys;sys.path.insert(0,sys.argv[1]);from engine.db import Store;Store('demo',sys.argv[2])"
        child = subprocess.run([sys.executable, '-B', '-c', code, str(APP_ROOT), str(root)],
                               capture_output=True, text=True, timeout=10,
                               creationflags=subprocess.CREATE_NO_WINDOW if os.name == 'nt' else 0)
        assert child.returncode != 0
        assert 'running dashboard coordinator' in child.stderr


def test_wrong_mode_and_newer_schema_rejected_without_modifying_db(tmp_path):
    source = tmp_path / 'source'
    with Store('demo', source) as store:
        backup = store.backup()
    root = tmp_path / 'target'
    root.mkdir()
    target = root / 'app.sqlite3'
    target.write_bytes(backup.read_bytes())
    before = hashlib.sha256(target.read_bytes()).hexdigest()
    with pytest.raises(ValueError, match='mode mismatch'):
        Store('real', root)
    assert hashlib.sha256(target.read_bytes()).hexdigest() == before
    with closing(sqlite3.connect(target)) as c:
        c.execute("UPDATE meta SET value='real' WHERE key='mode'")
        c.execute('PRAGMA user_version=999')
        c.commit()
    with pytest.raises(ValueError, match='newer app'):
        Store('real', root)
    # Any failed construction releases its runtime lease.
    with RuntimeOwnership(root, 'real'):
        pass


def test_demo_real_mode_isolation_and_read_only_client_health(tmp_path):
    root = tmp_path / 'runtime'
    with Store('demo', root, Clock()) as demo, Store('real', root, Clock()) as real:
        demo_id = start(SimulationLedger(demo), tmp_path)['id']
        real_id = start(SimulationLedger(real), tmp_path)['id']
        assert demo_id != real_id
        assert demo.path != real.path
    # All research and candle paths are explicitly absent test-owned paths.
    missing = tmp_path / 'absent.duckdb'
    options = {name: missing for name in ('research_path', 'low_volatility_research_path', 'dip_research_path',
               'crash_twap_research_path')}
    options.update({name: tmp_path / 'no-candles' for name in ('candle_data_path',
                   'low_volatility_candle_data_path',
                   'dip_candle_data_path', 'crash_twap_candle_data_path')})
    app = create_app('real', root=root, clock=Clock(), start_jobs=False, **options)
    with TestClient(app, base_url='http://127.0.0.1') as client:
        with app.state.store.connection() as c:
            before = c.execute('SELECT state_revision FROM sim_state').fetchone()[0]
        response = client.get('/api/health')
        assert response.status_code == 200
        assert response.json()['mode'] == 'real'
        with app.state.store.connection() as c:
            assert c.execute('SELECT state_revision FROM sim_state').fetchone()[0] == before
        with pytest.raises(RuntimeError):
            Store('real', root)
    with Store('real', root):
        pass


def test_app_construction_failure_releases_early_lock(tmp_path, monkeypatch):
    from engine.research import ResearchRepository

    def fail_to_open(self, path):
        raise ValueError("injected repository failure")

    monkeypatch.setattr(ResearchRepository, "__init__", fail_to_open)
    with pytest.raises(ValueError, match='injected repository'):
        create_app('demo', root=tmp_path / 'runtime', start_jobs=False)
    with Store('demo', tmp_path / 'runtime'):
        pass


def test_lost_ownership_before_commit_rolls_back(tmp_path):
    with Store('demo', tmp_path / 'runtime') as store:
        with pytest.raises(RuntimeError, match='ownership'):
            with store.connection(True) as c:
                c.execute("INSERT INTO meta VALUES('uncommitted','x')")
                store.close()
                with pytest.raises(RuntimeError, match='running dashboard'):
                    Store('demo', tmp_path / 'runtime')
    with Store('demo', tmp_path / 'runtime') as reopened:
        with reopened.connection() as c:
            assert c.execute("SELECT value FROM meta WHERE key='uncommitted'").fetchone() is None


def test_schema_metadata_is_actual_migration_fingerprints(tmp_path):
    with Store('demo', tmp_path / 'runtime') as store:
        with store.connection() as c:
            metadata = json.loads(c.execute('SELECT body FROM sim_schema_metadata').fetchone()[0])
        assert metadata == Store.schema_metadata()
        assert metadata['migrations'][-1]['name'] == '017_retire_low_volume.sql'
