from __future__ import annotations

import hashlib
import json
import shutil
import sqlite3
import threading
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

from pydantic import BaseModel

from .contracts import (
    ActionRecord,
    AdapterRequest,
    AdapterResult,
    ConfigVersion,
    DemoSettings,
    ManualFill,
    Position,
    RunRecord,
    Scope,
    Signal,
    StrategyMetadata,
    digest,
)
from .ownership import RuntimeOwnership
from .registry import APP_ROOT, inventory
from .research_annotations import ResearchAnnotations
from .storage_errors import ConcurrencyConflict as ConcurrencyConflict


def utcnow():
    return datetime.now(timezone.utc)


def encoded(value):
    return value.model_dump_json() if isinstance(value, BaseModel) else json.dumps(value, allow_nan=False)


class Store(ResearchAnnotations):
    def __init__(self, mode, root=None, clock=utcnow, *, ownership=None):
        if mode not in ('demo', 'real'):
            raise ValueError('explicit demo or real mode required')
        self.mode, self.clock = mode, clock
        self._writer = threading.local()
        self.simulation_guard = None
        self.simulation_projection = None
        self.simulation_trade_closed = None
        self.root = Path(root or APP_ROOT / 'data/runtime').resolve()
        if (self.root / '.incomplete').exists():
            raise ValueError('incomplete restored runtime cannot be opened')
        self.path = self.root / ('demo.sqlite3' if mode == 'demo' else 'app.sqlite3')
        self.artifacts = self.root / mode / 'artifacts'
        self.ownership = (ownership.retain(self.root, mode) if ownership is not None
                          else RuntimeOwnership(self.root, mode))
        try:
            # Reject a copied wrong-mode database before even WAL/migration writes.
            if self.path.exists():
                con = sqlite3.connect(self.path.as_uri() + '?mode=ro', uri=True)
                try:
                    applied = con.execute('PRAGMA user_version').fetchone()[0]
                    if applied > self.schema_metadata()['user_version']:
                        raise ValueError('database created by a newer app')
                    if con.execute("SELECT 1 FROM sqlite_master WHERE name='meta'").fetchone():
                        old = con.execute("SELECT value FROM meta WHERE key='mode'").fetchone()
                        if old and old[0] != mode:
                            raise ValueError('database mode mismatch')
                    if con.execute("SELECT 1 FROM sqlite_master WHERE name='sim_schema_metadata'").fetchone():
                        saved = con.execute('SELECT body FROM sim_schema_metadata WHERE id=1').fetchone()
                        if saved:
                            self.validate_schema_history(json.loads(saved[0]), self.schema_metadata(), applied)
                finally:
                    con.close()
            self.artifacts.mkdir(parents=True, exist_ok=True)
            self.migrate()
            # Retry file cleanup on reopen if a previous owner stopped after the SQL commit.
            if self.schema_metadata()['user_version'] >= 17:
                for area in ('shortlists', 'live'):
                    retired = self.root / self.mode / area / 'low-volume'
                    if retired.resolve() != retired:
                        raise ValueError(f'Redirected retired study directory: {retired}')
                    if retired.is_dir():
                        shutil.rmtree(retired)
        except BaseException:
            self.close()
            raise

    def close(self):
        self.ownership.close()

    def __enter__(self):
        self.ownership.check(self.root, self.mode)
        return self

    def __exit__(self, *exc):
        self.close()

    @contextmanager
    def connection(self, write=False):
        self.ownership.check(self.root, self.mode)
        active = getattr(self._writer, 'connection', None)
        if active is not None:
            try:
                yield active
            except BaseException:
                if write:
                    self._writer.failed = True
                raise
            return
        lease = self.ownership.retain(self.root, self.mode)
        con = None
        callbacks = []
        try:
            con = sqlite3.connect(self.path, timeout=5)
            con.row_factory = sqlite3.Row
            con.execute('PRAGMA foreign_keys=ON')
            con.execute('PRAGMA busy_timeout=5000')
            if write:
                con.execute('BEGIN IMMEDIATE')
                self.ownership.check(self.root, self.mode)
                self._writer.connection, self._writer.failed = con, False
                self._writer.callbacks, self._writer.sim_changed = callbacks, False
            yield con
            if write:
                if self._writer.failed:
                    raise RuntimeError('writer contains a failed nested operation')
                self.ownership.check(self.root, self.mode)
                con.commit()
        except BaseException:
            if con is not None:
                con.rollback()
            raise
        finally:
            if write:
                self._writer.connection = None
            if con is not None:
                con.close()
            lease.close()
        for callback in callbacks:
            callback()

    @property
    def current_writer(self):
        return getattr(self._writer, 'connection', None)

    def after_commit(self, callback):
        if self.current_writer is None:
            callback()
        else:
            self._writer.callbacks.append(callback)

    def simulation_changed(self, connection):
        if self.current_writer is not connection:
            raise RuntimeError('simulation revision requires the active Store writer')
        if not self._writer.sim_changed:
            connection.execute('UPDATE sim_state SET state_revision=state_revision+1 WHERE id=1')
            self._writer.sim_changed = True

    def migrate(self):
        with self.connection() as c:
            c.execute('PRAGMA journal_mode=WAL')
            version = c.execute('PRAGMA user_version').fetchone()[0]
            migrations = sorted((APP_ROOT / 'engine/migrations').glob('*.sql'))
            if version > len(migrations):
                raise ValueError('database created by a newer app')
            for index, path in enumerate(migrations, 1):
                if index > version:
                    # Version 8 rebuilds a referenced parent table to make copied
                    # sizing nullable. SQLite checks DROP TABLE before its rename;
                    # validate every foreign key before committing the replacement.
                    if index in (8, 14, 15, 16, 17):
                        c.execute('PRAGMA foreign_keys=OFF')
                    try:
                        c.executescript('BEGIN IMMEDIATE;\n' + path.read_text(encoding='utf-8-sig'))
                        violations = c.execute('PRAGMA foreign_key_check').fetchall()
                        if violations:
                            raise sqlite3.IntegrityError('migration left invalid foreign keys')
                        c.execute(f'PRAGMA user_version={index}')
                        c.commit()
                    except BaseException:
                        c.rollback()
                        raise
                    finally:
                        if index in (8, 14, 15, 16, 17):
                            c.execute('PRAGMA foreign_keys=ON')
        with self.connection(True) as c:
            self._migrate_legacy_research_state(c)
            old = c.execute("SELECT value FROM meta WHERE key='mode'").fetchone()
            if old and old[0] != self.mode:
                raise ValueError('database mode mismatch')
            c.execute("INSERT OR IGNORE INTO meta VALUES('mode',?)", (self.mode,))
            for m in inventory():
                c.execute('INSERT OR IGNORE INTO strategies VALUES(?,?)', (m.strategy_id, encoded(m)))
            schema = self.schema_metadata()
            body = json.dumps(schema, sort_keys=True, separators=(',', ':'))
            saved = c.execute('SELECT body FROM sim_schema_metadata WHERE id=1').fetchone()
            if saved:
                self.validate_schema_history(json.loads(saved[0]), schema, schema['user_version'])
                if saved[0] != body:
                    c.execute('UPDATE sim_schema_metadata SET body=? WHERE id=1', (body,))
            else:
                c.execute('INSERT INTO sim_schema_metadata VALUES(1,?)', (body,))

    @staticmethod
    def validate_schema_history(saved, current, applied):
        version = saved.get('user_version')
        if (type(version) is not int or not 10 <= version <= applied
                or saved.get('migrations') != current['migrations'][:version]
                or any(key not in current or value != current[key] for key, value in saved.items()
                       if key not in ('user_version', 'migrations'))):
            raise ValueError('simulation schema fingerprint mismatch')

    @staticmethod
    def schema_metadata():
        paths = sorted((APP_ROOT / 'engine/migrations').glob('*.sql'))
        return {'user_version': len(paths), 'migrations': [
            {'name': p.name, 'sha256': hashlib.sha256(p.read_bytes()).hexdigest()} for p in paths],
            'policy_version': 'sim-policy.v1', 'accounting_version': 'c1.decimal.v1',
            'plan_schema_versions': [1], 'legacy_tracker_snapshot_versions': [1],
                'combined_twap_extension': {'plan_schema_version': 2, 'policy_version': 'combined-paper.v1', 'accounting_version': 'c1.decimal.v2'},
            **({'standalone_study_extension': {'plan_schema_version': 2, 'policy_version': 'standalone-paper.v1',
                                              'accounting_version': 'c1.decimal.v2'}} if len(paths) >= 16 else {}),
            'contracts': {'C1': 'c1.decimal.v1', 'C2': 'c2.daily-close.v1',
                          'C3': 'c3.daily-progress.v1', 'C4': 'c4.capture-pause.v1',
                          'C5': 'c5.settings-policy.v1', 'C6': 'c6.portfolio-interfaces.v1',
                          'C7': 'c7.offline-bundle.v1', 'C8': 'c8.bounded-extensions.v1'}}

    @staticmethod
    def _migrate_legacy_research_state(connection):
        """Copy pre-app research state into the namespaced schema losslessly."""
        tables = {
            row[0]
            for row in connection.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            )
        }
        if not {
            'research_parameter_annotation',
            'research_app_annotation',
        }.issubset(tables):
            return
        annotations = connection.execute(
            'SELECT * FROM research_parameter_annotation'
        ).fetchall()
        for row in annotations:
            target = float(row['target_return_pct'])
            token = (
                f"{row['symbol']}|{int(row['window_days'])}|"
                f"{target:g}|{int(row['forward_days'])}"
            )
            identity = {
                'symbol': row['symbol'],
                'window_days': int(row['window_days']),
                'target_return_pct': target,
                'forward_days': int(row['forward_days']),
            }
            connection.execute(
                '''INSERT OR IGNORE INTO research_app_annotation
                   (app_id,parameter_token,parameter_identity_json,symbol,state,note,version,
                    artifact_generated_at,methodology_version,created_at,updated_at)
                   VALUES(?,?,?,?,?,?,?,?,?,?,?)''',
                (
                    'spikescope', token, json.dumps(identity, allow_nan=False),
                    row['symbol'], row['state'], row['note'], row['version'],
                    row['artifact_generated_at'], row['methodology_version'],
                    row['created_at'], row['updated_at'],
                ),
            )
        if 'research_parameter_tag' in tables:
            for row in connection.execute('SELECT * FROM research_parameter_tag'):
                target = float(row['target_return_pct'])
                token = (
                    f"{row['symbol']}|{int(row['window_days'])}|"
                    f"{target:g}|{int(row['forward_days'])}"
                )
                connection.execute(
                    '''INSERT OR IGNORE INTO research_app_parameter_tag
                       VALUES(?,?,?)''',
                    ('spikescope', token, row['tag']),
                )
        if {
            'research_saved_comparison',
            'research_app_saved_comparison',
        }.issubset(tables):
            connection.execute(
                '''INSERT OR IGNORE INTO research_app_saved_comparison
                   SELECT 'spikescope',id,name,parameter_keys_json,version,
                          created_at,updated_at
                   FROM research_saved_comparison'''
            )

    def demo_only(self):
        if self.mode != 'demo':
            raise ValueError('available only in synthetic demo mode')

    def artifact(self, name):
        path = (self.artifacts / name).resolve()
        if path.parent != self.artifacts.resolve() or not name or Path(name).name != name:
            raise ValueError('artifact must be a file directly inside this mode’s artifact directory')
        return path

    def backup(self):
        self.ownership.check(self.root, self.mode)
        folder = self.root / self.mode / 'backups'
        folder.mkdir(parents=True, exist_ok=True)
        path = folder / f'{self.mode}-{self.clock():%Y%m%dT%H%M%S}-{uuid4().hex[:8]}.sqlite3'
        with self.connection() as source:
            target = sqlite3.connect(path)
            try:
                source.backup(target)
            finally:
                target.close()
        return path

    def rows(self, table):
        if table not in {'strategies', 'configs', 'runs', 'signals', 'actions', 'audit', 'fills', 'openings'}:
            raise ValueError('unknown table')
        with self.connection() as c:
            return [json.loads(r[0]) for r in c.execute(f'SELECT body FROM {table}')]

    def configs(self):
        with self.connection() as c:
            return [ConfigVersion.model_validate_json(r[0]) for r in c.execute('SELECT c.body FROM configs c JOIN instances i ON i.active_config=c.id')]

    def active_runs(self):
        with self.connection() as c:
            return [json.loads(r[0]) for r in c.execute("SELECT body FROM runs WHERE status IN ('pending','running') ORDER BY requested_at,rowid")]

    def history_page(self, query='', status='', page=1, page_size=8):
        """Filter and paginate history in SQLite; never load every audit body for a page."""
        cte = """WITH history AS (
          SELECT id,'run' AS kind,requested_at AS at,status,body FROM runs
          UNION ALL SELECT id,'signal',json_extract(body,'$.computed_at'),json_extract(body,'$.intent'),body FROM signals
          UNION ALL SELECT id,'action',json_extract(body,'$.created_at'),json_extract(body,'$.state'),body FROM actions
          UNION ALL SELECT id,kind,created_at,'Recorded',body FROM audit
        ) """
        conditions, args = [], []
        if query:
            conditions.append("lower(body) LIKE ? ESCAPE '\\'")
            args.append('%'+query.lower().replace('\\','\\\\').replace('%','\\%').replace('_','\\_')+'%')
        if status:
            conditions.append('(status=? OR kind=?)')
            args.extend([status, status])
        where = ' WHERE '+' AND '.join(conditions) if conditions else ''
        with self.connection() as c:
            c.execute('BEGIN')
            total=c.execute(cte+'SELECT count(*) FROM history'+where,args).fetchone()[0]
            pages=max(1,(total+page_size-1)//page_size) if page_size else 1
            page=max(1,min(page,pages))
            sql=cte+'SELECT * FROM history'+where+' ORDER BY at DESC,id DESC'
            if page_size:
                sql += ' LIMIT ? OFFSET ?'
                args.extend([page_size, (page - 1) * page_size])
            rows=[{'id':r['id'],'kind':r['kind'],'at':r['at'],'status':r['status'],'detail':json.loads(r['body'])} for r in c.execute(sql,args)]
        return rows,total,page,pages

    def config(self, instance):
        return next((c for c in self.configs() if c.instance_id == instance), None)

    def save_config(self, instance, settings, expected_version=None):
        self.demo_only()
        settings = DemoSettings.model_validate(settings)
        with self.connection(True) as c:
            row = c.execute('SELECT c.body FROM configs c JOIN instances i ON i.active_config=c.id WHERE i.id=?', (instance,)).fetchone()
            if not row:
                raise ValueError('unknown demo instance')
            prev = ConfigVersion.model_validate_json(row[0])
            if expected_version is not None and prev.version != expected_version:
                raise ValueError('configuration changed; reload before saving')
            # Group IDs are semantic identities; changing their meaning requires a new ID.
            all_old = [ConfigVersion.model_validate(x) for x in self.rows('configs')]
            meanings = {g.id: g for cfg in all_old for g in cfg.settings.groups}
            if any(g.id in meanings and meanings[g.id] != g for g in settings.groups):
                raise ValueError('use a new group ID when changing timeframe/horizon')
            cfg = ConfigVersion(config_id=uuid4().hex, instance_id=instance, strategy_id=prev.strategy_id,
                                version=prev.version + 1, created_at=self.clock(), settings=settings, config_hash=digest(settings))
            c.execute('INSERT INTO configs VALUES(?,?,?,?,?,?)', (cfg.config_id, instance, cfg.strategy_id, cfg.version, cfg.config_hash, encoded(cfg)))
            c.execute('UPDATE instances SET active_config=? WHERE id=?', (cfg.config_id, instance))
            self.audit('configuration', instance, {'config_id': cfg.config_id, 'version': cfg.version}, c=c)
        return cfg

    def audit(self, kind, target, payload, key=None, c=None):
        self.demo_only()
        record = {'id': key or uuid4().hex, 'kind': kind, 'target': target, 'created_at': self.clock().isoformat(), **payload}
        def insert(con):
            con.execute('INSERT OR IGNORE INTO audit VALUES(?,?,?,?,?)', (record['id'], kind, target, record['created_at'], encoded(record)))
        if c is not None:
            insert(c)
        else:
            with self.connection(True) as con:
                if kind == 'acknowledgement' and not con.execute('SELECT 1 FROM actions WHERE id=?', (target,)).fetchone():
                    raise ValueError('unknown action')
                insert(con)
        return record

    def submit(self, instance, scenario, request_key, max_queue=4):
        self.demo_only()
        with self.connection(True) as c:
            existing = c.execute('SELECT body FROM runs WHERE request_key=?', (request_key,)).fetchone()
            if existing:
                old = RunRecord.model_validate_json(existing[0])
                if old.request.config.instance_id != instance or old.request.scenario != scenario:
                    raise ValueError('idempotency key already used for a different request')
                return old, True
            existing = c.execute("SELECT body FROM runs WHERE instance_id=? AND status IN ('pending','running')", (instance,)).fetchone()
            if existing:
                active = RunRecord.model_validate_json(existing[0])
                current = c.execute('SELECT active_config FROM instances WHERE id=?', (instance,)).fetchone()
                if (active.request.scenario == scenario and current
                        and active.request.config.config_id == current[0]):
                    return active, True
                raise ValueError('This instance has a different active run; wait for it to finish')
            synthetic_count = c.execute("SELECT count(*) FROM runs WHERE status IN ('pending','running')").fetchone()[0]
            live_count = c.execute("SELECT count(*) FROM live_indicator_jobs WHERE status IN ('pending','running')").fetchone()[0]
            simulation_count = c.execute("SELECT count(*) FROM sim_attempt WHERE state IN ('pending','running') AND request_json IS NOT NULL").fetchone()[0]
            if synthetic_count + live_count + simulation_count >= max_queue:
                raise ValueError('queue full; wait for an active job to finish')
            row = c.execute('SELECT c.body,s.body FROM instances i JOIN configs c ON c.id=i.active_config JOIN strategies s ON s.id=i.strategy_id WHERE i.id=?', (instance,)).fetchone()
            if not row:
                raise ValueError('no executable demo adapter for this source')
            cfg = ConfigVersion.model_validate_json(row[0])
            if not cfg.settings.enabled:
                raise ValueError('demo instance is disabled')
            m = StrategyMetadata.model_validate_json(row[1])
            req = AdapterRequest(run_id=uuid4().hex, scenario=scenario, requested_at=self.clock(), clock_mode='system' if self.clock is utcnow else 'fixed', config=cfg, family_id=m.family_id,
                scope=[Scope(instrument=i, group=g) for i in cfg.settings.symbols for g in cfg.settings.groups])
            run = RunRecord(run_id=req.run_id, request=req, requested_at=req.requested_at, status='pending')
            c.execute('INSERT INTO runs VALUES(?,?,?,?,?,?,?)', (run.run_id, instance, cfg.config_id, request_key, run.status, req.requested_at.isoformat(), encoded(run)))
        return run, False

    def run(self, run_id):
        with self.connection() as c:
            row = c.execute('SELECT body FROM runs WHERE id=?', (run_id,)).fetchone()
            if not row:
                raise ValueError('unknown run')
            return RunRecord.model_validate_json(row[0])

    def pending(self):
        with self.connection() as c:
            r = c.execute("SELECT body FROM runs WHERE status='pending' ORDER BY requested_at,rowid LIMIT 1").fetchone()
            return RunRecord.model_validate_json(r[0]) if r else None

    def _save_run(self, c, run):
        c.execute('UPDATE runs SET status=?,body=? WHERE id=?', (run.status, encoded(run), run.run_id))

    def transition(self, run_id, status, error=None):
        with self.connection(True) as c:
            row = c.execute('SELECT body FROM runs WHERE id=?', (run_id,)).fetchone()
            run = RunRecord.model_validate_json(row[0])
            if run.status not in ('pending', 'running'):
                return run
            now = self.clock()
            data = run.model_dump()
            data.update(status=status, error=error)
            if status == 'running':
                data['started_at'] = now
            else:
                data.update(ended_at=now, duration_seconds=max(0, (now - (run.started_at or run.requested_at)).total_seconds()))
            run = RunRecord.model_validate(data)
            self._save_run(c, run)
            if status in ('failed', 'interrupted', 'cancelled'):
                self._evaluation(c, run.request, status, run.request.scope)
            return run

    def interrupt_abandoned(self):
        for data in self.rows('runs'):
            if data['status'] in ('pending', 'running'):
                self.transition(data['run_id'], 'interrupted', 'Application stopped before completion. Explicit retry required.')

    def _evaluation(self, c, req, outcome, scope):
        for s in scope:
            c.execute('INSERT OR REPLACE INTO evaluations VALUES(?,?,?,?,?,?)',
                      (req.config.instance_id, req.config.config_id, s.key, req.run_id, outcome, encoded(s)))

    def publish(self, run_id, result):
        result = AdapterResult.model_validate(result)
        req = self.run(run_id).request
        if result.run_id != run_id or result.config_id != req.config.config_id or any(s not in req.scope for s in result.scope):
            raise ValueError('result does not match the requested scope/configuration')
        for s in result.signals:
            if s.config != req.config or s.family_id != req.family_id or s.methodology_version != 'synthetic-v1':
                raise ValueError('result provenance does not match request')
            if s.computed_at > self.clock() or s.computed_at < req.requested_at:
                raise ValueError('computation time must be within this run')
        with self.connection(True) as c:
            run = RunRecord.model_validate_json(c.execute('SELECT body FROM runs WHERE id=?', (run_id,)).fetchone()[0])
            if run.status not in ('running', 'pending'):
                return
            now = self.clock()
            run = RunRecord.model_validate({**run.model_dump(), 'status': 'failed' if result.outcome == 'error' else 'completed',
                'ended_at': now, 'duration_seconds': max(0, (now - (run.started_at or run.requested_at)).total_seconds()), 'error': result.error, 'result': result})
            for signal in result.signals:
                old = c.execute('SELECT body FROM signals WHERE id=?', (signal.event_id,)).fetchone()
                if old:
                    a, b = json.loads(old[0]), signal.model_dump(mode='json')
                    for field in ('run_id', 'computed_at'):
                        a.pop(field)
                        b.pop(field)
                    if a != b:
                        raise ValueError('same event ID has conflicting immutable content')
                c.execute('INSERT OR IGNORE INTO signals VALUES(?,?,?,?,?,?)', (signal.event_id, signal.instance_id, signal.config.config_id, signal.run_id, signal.scope.key, encoded(signal)))
                c.execute('INSERT OR IGNORE INTO run_signals VALUES(?,?)', (run_id, signal.event_id))
            self._evaluation(c, req, result.outcome, result.scope)
            # A result may evaluate a subset, but omitted requested scopes are explicitly unavailable.
            omitted = [s for s in req.scope if s not in result.scope]
            self._evaluation(c, req, 'partial', omitted)
            if result.complete and result.outcome == 'success':
                for s in result.scope:
                    c.execute('DELETE FROM current_signals WHERE instance_id=? AND config_id=? AND scope_key=?', (req.config.instance_id, req.config.config_id, s.key))
                for s in result.signals:
                    c.execute('INSERT OR IGNORE INTO current_signals VALUES(?,?,?,?)', (s.instance_id, s.config.config_id, s.scope.key, s.event_id))
            self._save_run(c, run)
            # Signals, scope replacement, run completion and immutable action records commit together.
            if result.complete and result.outcome == 'success':
                from .views import action_rows
                candidates = action_rows(self, c=c)
                for a in candidates:
                    record = ActionRecord.model_validate(a['record'])
                    inserted = c.execute('INSERT OR IGNORE INTO actions VALUES(?,?,?)', (record.action_id, a['instance_id'], encoded(record))).rowcount
                    if inserted:
                        for sid in record.signal_ids:
                            c.execute('INSERT INTO action_signals VALUES(?,?)', (record.action_id, sid))

    def evidence(self):
        with self.connection() as c:
            signals = [Signal.model_validate_json(r[0]) for r in c.execute('SELECT s.body FROM current_signals x JOIN signals s ON s.id=x.signal_id JOIN instances i ON i.id=x.instance_id AND i.active_config=x.config_id')]
            evaluations = {(r['instance_id'], r['scope_key']): dict(r) for r in c.execute('SELECT e.* FROM evaluations e JOIN instances i ON i.id=e.instance_id AND i.active_config=e.config_id')}
        return signals, evaluations

    def positions(self, c=None):
        def build(con):
            positions = {p.instrument.key: p for p in (Position.model_validate_json(r[0]) for r in con.execute('SELECT body FROM openings'))}
            fills = [ManualFill.model_validate_json(r[0]) for r in con.execute('SELECT body FROM fills')]
            corrected = {f.corrects_fill_id for f in fills if f.corrects_fill_id}
            active = sorted((f for f in fills if f.fill_id not in corrected), key=lambda x: (x.filled_at, x.recorded_at, x.fill_id))
            for f in active:
                old = positions.get(f.instrument.key)
                q = old.quantity_base if old else 0.0
                n = f.quantity.value
                if f.intent == 'exit_long' and (q <= 0 or n > q + 1e-9):
                    raise ValueError('exit_long exceeds recorded long position')
                if f.intent == 'exit_short' and (q >= 0 or n > -q + 1e-9):
                    raise ValueError('exit_short exceeds recorded short position')
                if f.intent == 'enter_long' and q < 0 or f.intent == 'enter_short' and q > 0:
                    raise ValueError('record the closing intent separately before the opposite entry')
                q += n if f.intent in ('enter_long', 'exit_short') else -n
                positions[f.instrument.key] = Position(instrument=f.instrument, quantity_base=q, known=True, updated_at=f.recorded_at, origin='manual_demo_ledger')
            return positions
        if c is not None:
            return build(c)
        with self.connection() as con:
            return build(con)

    def fill(self, fill):
        self.demo_only()
        f = ManualFill.model_validate(fill)
        with self.connection(True) as c:
            old = c.execute('SELECT body FROM fills WHERE id=?', (f.fill_id,)).fetchone()
            if old:
                if ManualFill.model_validate_json(old[0]) != f:
                    raise ValueError('fill id already used')
                return f
            if f.corrects_fill_id:
                row = c.execute('SELECT body FROM fills WHERE id=?', (f.corrects_fill_id,)).fetchone()
                if not row or ManualFill.model_validate_json(row[0]).instrument != f.instrument:
                    raise ValueError('correction must reference a fill for the same instrument')
            c.execute('INSERT INTO fills VALUES(?,?,?,?)', (f.fill_id, f.corrects_fill_id, f.instrument.key, encoded(f)))
            self.positions(c)  # Validate the entire corrected ledger before committing.
            self.audit('manual_fill_correction' if f.corrects_fill_id else 'manual_fill', f.fill_id, {'fill': f.model_dump(mode='json')}, c=c)
        return f

    def reset_demo(self):
        self.demo_only()
        with self.connection(True) as c:
            if (c.execute("SELECT 1 FROM runs WHERE status IN ('pending','running')").fetchone()
                    or c.execute("SELECT 1 FROM live_indicator_jobs WHERE status IN ('pending','running')").fetchone()):
                raise ValueError('cancel or finish jobs before resetting demo')
            for table in ('action_signals','actions','current_signals','evaluations','run_signals','signals','audit','fills','openings','runs','instances','configs'):
                c.execute(f'DELETE FROM {table}')
            c.execute("DELETE FROM strategies WHERE id LIKE 'demo-%'")
            c.execute("DELETE FROM meta WHERE key='seed_version'")
        from .demo import seed
        seed(self)
