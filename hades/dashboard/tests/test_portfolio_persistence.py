import json
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from threading import Barrier

import pytest

from engine.db import Store
from engine.portfolio import SimulationLedger, activity_text_code
from engine.portfolio_accounting import AccountingError
from engine.portfolio_models import SimulationPolicy, leg_key
from engine.registry import APP_ROOT
from portfolio_fixtures import Clock, baselines, plan, start


def snapshot(store):
    with store.connection() as c:
        return {name: [tuple(r) for r in c.execute(f'SELECT * FROM {name} ORDER BY rowid')]
                for name in ('sim_lot', 'sim_plan', 'sim_leg', 'sim_work', 'sim_outcome', 'sim_receipt', 'sim_attempt', 'sim_fill',
                             'sim_fee', 'sim_funding', 'sim_projection', 'sim_state')}


def test_atomic_capture_two_fills_and_leg_checkpoints_once_revision(tmp_path):
    with Store('demo', tmp_path / 'runtime', Clock()) as store:
        ledger = SimulationLedger(store)
        start(ledger, tmp_path)
        before = snapshot(store)['sim_state'][0][1]
        with ledger.atomic():
            keys = ledger.create_plan(plan(tmp_path))
            lot = keys['lot_id']
            ledger.post_buy(leg_key(lot, 'buy', 0), '10')
            ledger.post_buy(leg_key(lot, 'buy', 1), '20')
            ledger.save_outcome(keys['work_key'], 'captured', {'lot_ids': [lot]})
            ledger.record_receipt('ingestion', 'initial', {'work_key': keys['work_key']}, {'lot_id': lot})
        after = snapshot(store)
        assert after['sim_state'][0][1] == before + 1
        assert len(after['sim_fill']) == len(after['sim_fee']) == len(after['sim_funding']) == 2
        assert [r[6] for r in after['sim_work'][:2]] == ['completed', 'completed']
        assert ledger.totals(lot)['acquired_quantity'] == '7.5'
        assert len(after['sim_outcome']) == len(after['sim_receipt']) == 1
        with store.connection() as c:
            messages = c.execute("""SELECT a.message_code,a.body,t.text FROM sim_activity a
                                  JOIN sim_activity_text t ON t.code=a.message_code
                                  WHERE a.kind='fill'""").fetchall()
            assert len(messages) == 2
            assert messages[0]['message_code'] == messages[1]['message_code']
            assert all('message' not in json.loads(row['body']) for row in messages)
            assert all(row['text'] == 'Original reference fill accepted with separately funded fee.'
                       for row in messages)


def test_failed_financial_writer_rolls_back_every_link_and_checkpoint(tmp_path):
    with Store('demo', tmp_path / 'runtime', Clock()) as store:
        ledger = SimulationLedger(store)
        start(ledger, tmp_path)
        prior = ledger.create_plan(plan(tmp_path, count=1, occurrence='prior'))['lot_id']
        ledger.post_buy(leg_key(prior, 'buy', 0), '10')
        before = snapshot(store)
        with store.connection(True) as c:
            c.execute("CREATE TRIGGER injected_fee_failure BEFORE INSERT ON sim_fee BEGIN SELECT RAISE(ABORT,'injected financial failure'); END")
        with pytest.raises(sqlite3.IntegrityError, match='injected financial failure'):
            with ledger.atomic():
                lot = ledger.create_plan(plan(tmp_path))['lot_id']
                ledger.post_buy(leg_key(lot, 'buy', 0), '10')
        assert snapshot(store) == before
        with store.connection(True) as c:
            c.execute('DROP TRIGGER injected_fee_failure')
        with ledger.atomic():
            lot = ledger.create_plan(plan(tmp_path))['lot_id']
            ledger.post_buy(leg_key(lot, 'buy', 0), '10')
        assert len(snapshot(store)['sim_fill']) == 2
        assert ledger.totals(prior)['total_funding_usdt'] == '100.1'


def test_projection_rebuild_and_sqlite_backup_need_no_sources_or_division(tmp_path, monkeypatch):
    root = tmp_path / 'runtime'
    with Store('demo', root, Clock()) as store:
        ledger = SimulationLedger(store)
        start(ledger, tmp_path)
        lot = ledger.create_plan(plan(tmp_path))['lot_id']
        ledger.post_buy(leg_key(lot, 'buy', 0), '10')
        ledger.post_buy(leg_key(lot, 'buy', 1), '20')
        ledger.reconcile_exit(lot, '16')
        with store.connection() as c:
            original = dict(c.execute('SELECT * FROM sim_projection WHERE lot_id=?', (lot,)).fetchone())
        backup = store.backup()
        # Backup captures all committed simulation rows even while the source uses WAL.
        target = sqlite3.connect(backup)
        try:
            assert target.execute('PRAGMA integrity_check').fetchone()[0] == 'ok'
            assert not target.execute('PRAGMA foreign_key_check').fetchall()
            assert target.execute('SELECT body FROM sim_projection WHERE lot_id=?', (lot,)).fetchone()[0] == original['body']
            assert target.execute('SELECT COUNT(*) FROM sim_fee').fetchone()[0] == 3
        finally:
            target.close()
        # Rebuild may derive informational effective entry from saved B/Q only.
        import engine.portfolio as module
        monkeypatch.setattr(module, 'fill_numbers', lambda *a, **k: pytest.fail('repriced a saved fill'))
        with store.connection(True) as c:
            c.execute('DELETE FROM sim_projection')
        assert ledger.rebuild_projections() == 1
        assert ledger.rebuild_projections() == 0
        with store.connection() as c:
            assert dict(c.execute('SELECT * FROM sim_projection WHERE lot_id=?', (lot,)).fetchone()) == original
            metadata = json.loads(c.execute('SELECT body FROM sim_schema_metadata').fetchone()[0])
            assert metadata['user_version'] == 17
            assert len(metadata['migrations']) == 17
            assert metadata['standalone_study_extension']['policy_version'] == 'standalone-paper.v1'
    with Store('demo', root, Clock()) as restarted:
        assert SimulationLedger(restarted).totals(lot)['net_realized_pnl_usdt'] == '19.78'


def old_database(root):
    root.mkdir()
    con = sqlite3.connect(root / 'demo.sqlite3')
    try:
        for index, path in enumerate(sorted((APP_ROOT / 'engine/migrations').glob('*.sql'))[:9], 1):
            con.executescript(path.read_text())
            con.execute(f'PRAGMA user_version={index}')
        con.execute("INSERT INTO meta VALUES('mode','demo')")
        for identity, amount in (('sized', '100'), ('reference-only', None)):
            con.execute('''INSERT INTO tracked_events
                (id,application_id,title,status,snapshot_json,snapshot_schema_version,buy_notional,
                 currency,notional_basis,settings_version,created_at,updated_at)
                VALUES(?,?,?,'active',?,1,?,?,?,?,?,?)''',
                        (identity, 'spikescope', identity, json.dumps({'legacy': identity}), amount,
                         'USDT' if amount else None, 'per_scheduled_buy_per_instrument' if amount else None,
                         1 if amount else None, '2026-11-01', '2026-11-01'))
        con.execute("INSERT INTO tracked_instruments VALUES('instrument','sized','AAAUSDT','spot','USDT','200',0)")
        con.execute("INSERT INTO tracked_steps VALUES('step','sized','instrument','buy','legacy installment','2026-11-02',NULL,'100','USDT','pending','','2026-11-01','2026-11-01',NULL)")
        con.execute("INSERT INTO research_app_annotation(app_id,parameter_token,parameter_identity_json,symbol,state,note,version,created_at,updated_at) VALUES('dip','saved','{}','AAAUSDT','shortlisted','keep notes',3,'2026-11-01','2026-11-01')")
        con.commit()
        saved = {name: con.execute(f'SELECT * FROM {name}').fetchall() for name in
                 ('tracked_events', 'tracked_instruments', 'tracked_steps', 'research_app_annotation')}
        return saved
    finally:
        con.close()


def test_v9_migration_preserves_legacy_null_and_per_installment_records(tmp_path):
    root = tmp_path / 'old'
    old = old_database(root)
    with Store('demo', root, Clock()) as store:
        with store.connection() as c:
            assert c.execute('PRAGMA user_version').fetchone()[0] == 17
            assert not c.execute('PRAGMA foreign_key_check').fetchall()
            assert c.execute('PRAGMA integrity_check').fetchone()[0] == 'ok'
            for table, rows in old.items():
                assert [tuple(r) for r in c.execute(f'SELECT * FROM {table}')] == rows
            assert c.execute('SELECT COUNT(*) FROM sim_fill').fetchone()[0] == 0
            with pytest.raises(sqlite3.IntegrityError, match='immutable'):
                c.execute("UPDATE tracked_events SET buy_notional='1' WHERE id='sized'")


def test_v12_activity_text_migration_preserves_all_display_evidence(tmp_path):
    from engine.simulation_reads import SimulationReads

    root = tmp_path / 'activity-v12'
    root.mkdir()
    entries = {
        'one': {'message': 'Repeated activity reason', 'reason': 'Missing candle Δ', 'state': 'waiting'},
        'two': {'message': 'Repeated activity reason', 'reason': 'Missing candle Δ', 'quantity': '1.20'},
        'three': {'message': 'Missing candle Δ', 'reason': None, 'extra': {'date': '2026-11-28'}},
        'four': {'state': 'legacy'},
    }
    with closing(sqlite3.connect(root / 'demo.sqlite3')) as c:
        for index, path in enumerate(sorted((APP_ROOT / 'engine/migrations').glob('*.sql'))[:12], 1):
            c.executescript(path.read_text())
            c.execute(f'PRAGMA user_version={index}')
        metadata = Store.schema_metadata()
        metadata.update(user_version=12, migrations=metadata['migrations'][:12])
        c.execute('INSERT INTO sim_schema_metadata VALUES(1,?)', (json.dumps(metadata),))
        c.execute("INSERT INTO meta VALUES('mode','demo')")
        c.executemany('INSERT INTO sim_activity VALUES(?,?,?,?,?,?,?,?,?,?,?)',
                      [(key, 'old:' + key, 'retry', None, None, None, None, None,
                        '2026-11-29T12:00:00+00:00', '2026-11-28', json.dumps(body))
                       for key, body in entries.items()])
        c.commit()
    with Store('demo', root, Clock()) as store:
        with store.connection(True) as c:
            assert c.execute('PRAGMA user_version').fetchone()[0] == 17
            assert not c.execute('PRAGMA foreign_key_check').fetchall()
            assert c.execute('PRAGMA integrity_check').fetchone()[0] == 'ok'
            assert c.execute('SELECT COUNT(*) FROM sim_activity_text').fetchone()[0] == 2
            first = c.execute("SELECT * FROM sim_activity WHERE id='one'").fetchone()
            second = c.execute("SELECT * FROM sim_activity WHERE id='two'").fetchone()
            assert first['message_code'] == second['message_code']
            assert first['reason_code'] == second['reason_code']
            assert json.loads(first['body']) == {'state': 'waiting'}
            assert activity_text_code(c, entries['one']['message']) == first['message_code']
            with pytest.raises(sqlite3.IntegrityError, match='immutable'):
                c.execute('UPDATE sim_activity_text SET text=? WHERE code=?', ('changed', first['message_code']))
            with pytest.raises(sqlite3.IntegrityError, match='FOREIGN KEY'):
                c.execute("UPDATE sim_activity SET reason_code=1000000 WHERE id='one'")
            result = SimulationReads._activity(c, {}, export=True)
            assert result['pagination']['total_matching'] == len(entries)
            for row in result['rows']:
                original = entries[row['id']]
                assert json.loads(row['body']) == original
                assert row['message'] == original.get('message')
                assert row['reason'] == original.get('reason')
                assert row['origin'] == 'old:' + row['id']
                assert row['reference_date'] == '2026-11-28'
                assert 'message_code' not in row and 'reason_code' not in row
    with Store('demo', root, Clock()) as reopened:
        with reopened.connection() as c:
            assert c.execute('SELECT COUNT(*) FROM sim_activity_text').fetchone()[0] == 2
            assert c.execute('SELECT COUNT(*) FROM sim_activity').fetchone()[0] == len(entries)


def test_plan_policy_source_and_foreign_keys_are_preserved(tmp_path):
    with Store('demo', tmp_path / 'runtime', Clock()) as store:
        ledger = SimulationLedger(store)
        portfolio = start(ledger, tmp_path)
        keys = ledger.create_plan(plan(tmp_path, count=1))
        assert len(portfolio['id']) == 32
        assert all(len(value) == 64 for value in keys.values())
        with store.connection(True) as c:
            for table in ('sim_plan', 'sim_source_binding', 'sim_basket'):
                with pytest.raises(sqlite3.IntegrityError, match='immutable'):
                    c.execute(f"UPDATE {table} SET body='{{}}'" if table != 'sim_basket' else "UPDATE sim_basket SET natural_json='{}'")
            with pytest.raises(sqlite3.IntegrityError):
                c.execute("UPDATE sim_lot SET source_binding_id='foreign'")
        with pytest.raises(ValueError):
            SimulationPolicy(transaction_fee_rate='0.01')
        assert SimulationPolicy().transaction_fee_rate == '0.001'


def test_capture_pause_saved_work_and_stop_barrier(tmp_path):
    with Store('demo', tmp_path / 'runtime', Clock()) as store:
        ledger = SimulationLedger(store)
        start(ledger, tmp_path)
        lot = ledger.create_plan(plan(tmp_path, count=1))['lot_id']
        with store.connection(True) as c:
            c.execute("UPDATE sim_portfolio SET control_state='paused'")
        ledger.post_buy(leg_key(lot, 'buy', 0), '10')
        with pytest.raises(ValueError, match='not permitted'):
            ledger.create_plan(plan(tmp_path, count=1, occurrence='new-crash'))
        with store.connection(True) as c:
            c.execute("UPDATE sim_portfolio SET control_state='stopped'")
        with pytest.raises(ValueError, match='not permitted'):
            ledger.reconcile_exit(lot, '16')
        assert ledger.totals(lot)['remaining_quantity'] == '10'


def test_attempt_revision_scope_and_financial_evidence(tmp_path):
    with Store('demo', tmp_path / 'runtime', Clock()) as store:
        ledger = SimulationLedger(store)
        start(ledger, tmp_path)
        lot = ledger.create_plan(plan(tmp_path))['lot_id']
        with store.connection() as c:
            work = c.execute('SELECT work_key FROM sim_work WHERE leg_id=?', (leg_key(lot, 'buy', 0),)).fetchone()[0]
        first = ledger.admit_attempt([work])
        with store.connection(True) as c:
            c.execute("INSERT INTO sim_operational_settings VALUES(2,17,'2026-12-05')")
            c.execute('UPDATE sim_portfolio SET operational_revision=2')
        second = ledger.admit_attempt([work])
        assert first != second
        with store.connection() as c:
            assert [tuple(r) for r in c.execute('SELECT timeout_seconds,operational_revision FROM sim_attempt ORDER BY rowid')] == [(600,1),(17,2)]
        ledger.post_buy(leg_key(lot, 'buy', 0), '10', attempt_id=first)
        with store.connection() as c:
            assert c.execute('SELECT attempt_id FROM sim_fill').fetchone()[0] == first
            assert not c.execute('SELECT 1 FROM sim_file_reference').fetchone()
            assert not c.execute('SELECT 1 FROM sim_attempt WHERE output_path IS NOT NULL').fetchone()


def test_caught_writer_failure_still_aborts_atomic_unit(tmp_path):
    with Store('demo', tmp_path / 'runtime', Clock()) as store:
        ledger = SimulationLedger(store)
        start(ledger, tmp_path)
        with pytest.raises(RuntimeError, match='failed operation'):
            with ledger.atomic():
                ledger.create_plan(plan(tmp_path))
                with pytest.raises(ValueError, match='source_identity_mismatch'):
                    original = plan(tmp_path)
                    p = original.model_copy(update={'source': original.source.model_copy(update={'declared_root': str(tmp_path / 'another')})})
                    ledger.create_plan(p)
        assert snapshot(store)['sim_lot'] == []


def test_concurrent_duplicate_buy_has_one_fill_fee_and_funding(tmp_path):
    with Store('demo', tmp_path / 'runtime', Clock()) as store:
        ledger = SimulationLedger(store)
        start(ledger, tmp_path)
        lot = ledger.create_plan(plan(tmp_path, count=1))['lot_id']
        gate = Barrier(2)

        def accept():
            gate.wait(timeout=5)
            return ledger.post_buy(leg_key(lot, 'buy', 0), '3')

        with ThreadPoolExecutor(max_workers=2) as pool:
            pending = [pool.submit(accept) for _ in range(2)]
            results = [future.result(timeout=10) for future in pending]
        assert results[0] == results[1]
        rows = snapshot(store)
        assert len(rows['sim_fill']) == len(rows['sim_fee']) == len(rows['sim_funding']) == 1


def test_outcome_receipt_replays_and_conflicts_leave_original(tmp_path):
    with Store('demo', tmp_path / 'runtime', Clock()) as store:
        ledger = SimulationLedger(store)
        start(ledger, tmp_path)
        keys = ledger.create_plan(plan(tmp_path))
        accepted = {'lot_ids': [keys['lot_id']]}
        ledger.save_outcome(keys['work_key'], 'captured', accepted)
        ledger.record_receipt('ingestion', 'request', {'work': keys['work_key']}, accepted)
        before = snapshot(store)
        assert ledger.save_outcome(keys['work_key'], 'captured', accepted) == accepted
        assert ledger.record_receipt('ingestion', 'request', {'work': keys['work_key']}, {'ignored': 'replay'}) == accepted
        with pytest.raises(AccountingError, match='duplicate_payload_conflict'):
            ledger.save_outcome(keys['work_key'], 'no_signal', {})
        with pytest.raises(AccountingError, match='duplicate_payload_conflict'):
            ledger.record_receipt('ingestion', 'request', {'work': 'changed'}, {})
        assert snapshot(store) == before


def test_failed_new_migration_rolls_back_and_releases_owner(tmp_path, monkeypatch):
    import engine.db as module
    root = tmp_path / 'old'
    old = old_database(root)
    fake_app = tmp_path / 'migration-fixture'
    folder = fake_app / 'engine/migrations'
    folder.mkdir(parents=True)
    for source in sorted((APP_ROOT / 'engine/migrations').glob('*.sql'))[:9]:
        (folder / source.name).write_bytes(source.read_bytes())
    (folder / '010_failure.sql').write_text('CREATE TABLE rolled_back(id TEXT); SELECT missing_function();')
    with monkeypatch.context() as scoped:
        scoped.setattr(module, 'APP_ROOT', fake_app)
        with pytest.raises(sqlite3.OperationalError, match='missing_function'):
            Store('demo', root)
    with closing(sqlite3.connect(root / 'demo.sqlite3')) as c:
        assert c.execute('PRAGMA user_version').fetchone()[0] == 9
        assert not c.execute("SELECT 1 FROM sqlite_master WHERE name='rolled_back'").fetchone()
        assert c.execute('SELECT * FROM tracked_events').fetchall() == old['tracked_events']
    with Store('demo', root):
        pass


def test_invalid_baselines_and_source_rebinding_are_rejected(tmp_path):
    with Store('demo', tmp_path / 'runtime', Clock()) as store:
        ledger = SimulationLedger(store)
        initial = baselines(tmp_path)
        del initial['dip']
        with pytest.raises(ValueError, match='application scope'):
            ledger.initialize(store.clock(), initial)
        initial = baselines(tmp_path)
        initial['dip']['source']['source_timeframe'] = '1d'
        with pytest.raises(ValueError):
            ledger.initialize(store.clock(), initial)
        start(ledger, tmp_path)
        initial = baselines(tmp_path)
        initial['crash-twap']['source']['declared_root'] = str(tmp_path / 'rebinding')
        with pytest.raises(ValueError, match='baseline mismatch'):
            ledger.initialize(store.clock(), initial)


def test_natural_keys_ignore_jobs_source_locations_and_activation_revisions(tmp_path):
    original = plan(tmp_path)
    keys = original.keys('1' * 32, 'demo')
    changed = original.model_copy(update={'provenance': {'job_id': 'another', 'publication_id': 'replacement'},
                                         'source': original.source.model_copy(update={'declared_root': str(tmp_path / 'relocated')})})
    revised = changed.keys('1' * 32, 'demo')
    assert keys['lot_id'] == revised['lot_id']
    assert keys['basket_event_id'] == revised['basket_event_id']
    assert keys['source_binding_id'] != revised['source_binding_id']
    assert original.keys('1' * 32, 'real')['lot_id'] != keys['lot_id']
    assert plan(tmp_path, count=3).keys('1' * 32, 'demo')['basket_event_id'] != keys['basket_event_id']


def test_canonical_accepted_rows_cannot_be_edited_or_deleted(tmp_path):
    with Store('demo', tmp_path / 'runtime', Clock()) as store:
        ledger = SimulationLedger(store)
        start(ledger, tmp_path)
        lot = ledger.create_plan(plan(tmp_path, count=1))['lot_id']
        ledger.post_buy(leg_key(lot, 'buy', 0), 0.1)
        with store.connection() as c:
            fill = json.loads(c.execute('SELECT body FROM sim_fill').fetchone()[0])
            assert fill['source_numeric_kind'] == 'float'
            assert fill['source_value_text'] == fill['execution_price'] == '0.1'
            for table in ('sim_fill', 'sim_fee', 'sim_funding', 'sim_plan'):
                with pytest.raises(sqlite3.IntegrityError, match='immutable'):
                    c.execute(f'DELETE FROM {table}')


def test_failed_exit_commit_preserves_prior_buys_and_unsealed_plan(tmp_path):
    with Store('demo', tmp_path / 'runtime', Clock()) as store:
        ledger = SimulationLedger(store)
        start(ledger, tmp_path)
        lot = ledger.create_plan(plan(tmp_path, count=3))['lot_id']
        ledger.post_buy(leg_key(lot, 'buy', 0), '10')
        before = snapshot(store)
        with store.connection(True) as c:
            c.execute("CREATE TRIGGER injected_sell_failure BEFORE INSERT ON sim_funding BEGIN SELECT RAISE(ABORT,'sale funding failure'); END")
        with pytest.raises(sqlite3.IntegrityError, match='sale funding failure'):
            ledger.reconcile_exit(lot, '16')
        assert snapshot(store) == before


def test_schema_fingerprints_allow_normal_future_migration_without_repricing(tmp_path, monkeypatch):
    import engine.db as module
    root = tmp_path / 'runtime'
    with Store('demo', root, Clock()) as store:
        ledger = SimulationLedger(store)
        start(ledger, tmp_path)
        lot = ledger.create_plan(plan(tmp_path, count=1))['lot_id']
        ledger.post_buy(leg_key(lot, 'buy', 0), '10')
        before = snapshot(store)
    fixture_app = tmp_path / 'future-migration-fixture'
    migrations = fixture_app / 'engine/migrations'
    migrations.mkdir(parents=True)
    for source in (APP_ROOT / 'engine/migrations').glob('*.sql'):
        (migrations / source.name).write_bytes(source.read_bytes())
    (migrations / '018_test_extension.sql').write_text('CREATE TABLE future_test_fixture(id TEXT PRIMARY KEY);')
    with monkeypatch.context() as scoped:
        scoped.setattr(module, 'APP_ROOT', fixture_app)
        with Store('demo', root, Clock()) as store:
            assert snapshot(store) == before
            with store.connection() as c:
                assert c.execute('PRAGMA user_version').fetchone()[0] == 18
                metadata = json.loads(c.execute('SELECT body FROM sim_schema_metadata').fetchone()[0])
                assert metadata['user_version'] == len(metadata['migrations']) == 18
        with Store('demo', root):
            pass


def test_changed_applied_migration_fingerprint_fails_before_writes(tmp_path):
    root = tmp_path / 'runtime'
    with Store('demo', root) as store:
        with store.connection(True) as c:
            value = json.loads(c.execute('SELECT body FROM sim_schema_metadata').fetchone()[0])
            value['migrations'][0]['sha256'] = '0' * 64
            c.execute('UPDATE sim_schema_metadata SET body=?', (json.dumps(value),))
    original = (root / 'demo.sqlite3').read_bytes()
    with pytest.raises(ValueError, match='fingerprint mismatch'):
        Store('demo', root)
    assert (root / 'demo.sqlite3').read_bytes() == original

def test_study_retirement_preserves_other_lots_and_replays(tmp_path, monkeypatch):
    import engine.db as module

    root = tmp_path / "runtime"
    old_app = tmp_path / "v16"
    migrations = old_app / "engine/migrations"
    migrations.mkdir(parents=True)
    for source in sorted((APP_ROOT / "engine/migrations").glob("*.sql"))[:16]:
        (migrations / source.name).write_bytes(source.read_bytes())

    with monkeypatch.context() as old:
        old.setattr(module, "APP_ROOT", old_app)
        with Store("demo", root, Clock()) as store:
            ledger = SimulationLedger(store)
            portfolio = start(ledger, tmp_path)
            with store.connection(True) as c:
                # Recreate a saved pre-retirement policy before capturing either lot.
                trigger = c.execute("SELECT sql FROM sqlite_master WHERE name='sim_portfolio_frozen'").fetchone()[0]
                c.execute("DROP TRIGGER sim_portfolio_frozen")
                c.execute("""UPDATE sim_portfolio SET
                    policy_json=json_insert(policy_json,'$.application_scope[#]','low-volume'),
                    baselines_json=json_set(baselines_json,'$."low-volume"',json('{}'))""")
                c.execute(trigger)
                c.execute("INSERT INTO sim_basket VALUES('retired-basket',?,'low-volume','{}')", (portfolio["id"],))
            kept = ledger.create_plan(plan(tmp_path, count=1))
            ledger.post_buy(leg_key(kept["lot_id"], "buy", 0), "10")
            before = ledger.totals(kept["lot_id"])
            # A prior ledger can have a shared source and study-owned fills and attempts.
            with store.connection(True) as c:
                c.execute("""INSERT INTO sim_lot
                    SELECT 'retired-lot',portfolio_id,'retired-basket',source_binding_id,
                    signal_reference_date,created_at,basis_revision FROM sim_lot WHERE id=?""", (kept["lot_id"],))
                c.execute("INSERT INTO sim_plan SELECT 'retired-plan','retired-lot',body FROM sim_plan WHERE lot_id=?", (kept["lot_id"],))
                c.execute("""INSERT INTO sim_leg SELECT 'retired-leg','retired-lot','retired-plan',side,sequence,
                    reference_json,reference_date,allocation_usdt,status,role FROM sim_leg WHERE lot_id=? AND side='buy'""", (kept["lot_id"],))
                c.execute("""INSERT INTO sim_attempt(id,portfolio_id,operational_revision,timeout_seconds,requested_at,
                    state,provenance_json,app_id) VALUES('retired-attempt',?,1,600,'2026-11-25','completed','{}','low-volume')""", (portfolio["id"],))
                c.execute("""INSERT INTO sim_fill SELECT 'retired-fill','retired-leg','retired-lot','retired-attempt',
                    immutable_payload_json,body,processed_at FROM sim_fill WHERE lot_id=?""", (kept["lot_id"],))
                c.execute("INSERT INTO sim_fee SELECT 'retired-fill',amount_usdt,raw_usdt,residual_usdt FROM sim_fee")
                c.execute("INSERT INTO sim_funding SELECT 'retired-fill',buy_notional_usdt,fee_usdt,short_entry_notional_usdt FROM sim_funding")
            for area in ("shortlists", "live"):
                folder = root / "demo" / area / "low-volume"
                folder.mkdir(parents=True)
                (folder / "evidence.json").write_text("{}")
    for _ in range(2):
        with Store("demo", root, Clock()) as store:
            ledger = SimulationLedger(store)
            assert ledger.create_plan(plan(tmp_path, count=1)) == kept
            assert ledger.totals(kept["lot_id"]) == before
            with store.connection() as c:
                assert not c.execute("PRAGMA foreign_key_check").fetchall()
                assert c.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
                for table in ("sim_basket", "sim_lot", "sim_fill", "sim_fee", "sim_funding", "sim_attempt"):
                    assert c.execute(f"SELECT count(*) FROM {table}").fetchone()[0] == 1
                with pytest.raises(sqlite3.IntegrityError):
                    c.execute("INSERT INTO sim_basket VALUES('invalid',?,'low-volume','{}')", (portfolio["id"],))
            for area in ("shortlists", "live"):
                assert not (root / "demo" / area / "low-volume").exists()
