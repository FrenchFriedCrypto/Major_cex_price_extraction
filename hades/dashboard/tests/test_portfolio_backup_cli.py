"""The existing SQLite-only CLI delegates live writes to the actual owning server."""

import json
import socket
import sqlite3
import threading
import time

import pytest
import uvicorn

import launch
from engine.app import create_app
from engine.db import Store
from portfolio_fixtures import Clock


def test_backup_cli_offline_and_live_owned_server(tmp_path, monkeypatch):
    root = tmp_path / 'runtime'
    monkeypatch.setattr(launch, 'RUNTIME', root)
    offline = launch.backup('real')
    assert offline.is_file()
    absent = tmp_path / 'absent.duckdb'
    options = {name: absent for name in ('research_path', 'low_volatility_research_path', 'dip_research_path',
               'crash_twap_research_path')}
    options.update({name: tmp_path / 'no-candles' for name in ('candle_data_path',
                   'low_volatility_candle_data_path',
                   'dip_candle_data_path', 'crash_twap_candle_data_path')})
    app = create_app('real', root=root, clock=Clock(), start_jobs=False, **options)
    sock = socket.socket()
    sock.bind(('127.0.0.1', 0))
    sock.listen(128)
    port = sock.getsockname()[1]
    server = uvicorn.Server(uvicorn.Config(app, access_log=False, log_level='error', log_config=None))
    worker = threading.Thread(target=lambda: server.run(sockets=[sock]), daemon=True)
    worker.start()
    try:
        deadline = time.monotonic() + 10
        while not server.started and worker.is_alive() and time.monotonic() < deadline:
            time.sleep(0.01)
        assert server.started
        record = {'mode': 'real', 'port': port, 'runtime_session_id': app.state.runtime_session_id}
        launch.control_file('real').write_text(json.dumps(record))
        live = launch.backup('real')
        assert live != offline and live.is_file()
        connection = sqlite3.connect(live)
        try:
            assert connection.execute('PRAGMA integrity_check').fetchone()[0] == 'ok'
            assert connection.execute("SELECT value FROM meta WHERE key='mode'").fetchone()[0] == 'real'
            assert connection.execute('PRAGMA user_version').fetchone()[0] == 17
        finally:
            connection.close()
        record['runtime_session_id'] = 'stale-owner'
        launch.control_file('real').write_text(json.dumps(record))
        before = set((root / 'real/backups').iterdir())
        with pytest.raises(ValueError, match='mode mismatch'):
            launch.backup('real')
        assert set((root / 'real/backups').iterdir()) == before
    finally:
        server.should_exit = True
        worker.join(timeout=10)
        sock.close()
        app.state.store.close()
        assert not worker.is_alive()
    with Store('real', root):
        pass
