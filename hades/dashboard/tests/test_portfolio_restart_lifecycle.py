"""Durable simulator lifecycle recovery on ordinary restart."""

import pytest
from starlette.testclient import TestClient
from simulation_fixtures import Harness, isolated_app
from test_i10_adapter_acceptance import drain
from test_simulation_i10_integration import positions

@pytest.mark.parametrize('state', ['not_started', 'stopping', 'stopped'])
def test_restart_remaining_saved_lifecycle_intents(tmp_path, state):
    with Harness(tmp_path) as h:
        if state != 'not_started':
            assert h.command('start').status_code == 200
            if state == 'stopped':
                assert h.command('stop').status_code == 200
                h.sim.cycle()
            else:
                # Freeze the durable Stop command before its completion callback,
                # as can happen when the process exits between these commits.
                with h.sim.store.connection(True) as conn:
                    conn.execute("UPDATE sim_portfolio SET control_state='stopping'")
        clock = h.clock
    target = tmp_path / 'runtime'
    app = isolated_app(tmp_path, clock, runtime_root=target)
    with TestClient(app, base_url='http://127.0.0.1') as client:
        drain(app)
        control = client.get('/api/portfolio/revision').json()['data']['control']
        assert control['control_state'] == ('stopped' if state == 'stopping' else state)
        assert not positions(client)

