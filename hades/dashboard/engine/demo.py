"""The only executable adapter. All prices/rules here are explicitly synthetic."""
import json
import sys
import time
import os
import threading
from datetime import timedelta

from .contracts import *
from .registry import APP_ROOT
from .db import encoded, utcnow

FIXTURES = json.loads((APP_ROOT / 'data/fixtures/scenarios.json').read_text())


def instrument(base, market='spot'):
    return Instrument(exchange='SYNTHETIC', market=market, base=base, quote='USDT', symbol=base + 'USDT')


def make_result(req: AdapterRequest, computed_at=None):
    spec = next(x for x in FIXTURES if 'demo-' + x['id'] == req.config.instance_id)
    if req.scenario == 'fail':
        return AdapterResult(run_id=req.run_id, config_id=req.config.config_id, outcome='error', complete=False,
                             scope=req.scope, error='Synthetic input service unavailable (deliberate fixture).')
    signals = []
    anchor = req.requested_at.replace(second=0, microsecond=0)
    observed = anchor - timedelta(minutes=5, days=2 if spec.get('stale') else 0)
    for scope in req.scope:
        for index in range(1, 4 if spec.get('twap') else 2):
            event_key = f'{int(anchor.timestamp())}-slice-{index}'
            params = Parameters()
            if spec.get('parameters'):
                params = Parameters(entry_condition='Synthetic demo limit entry; no exchange order', execution_time=anchor + timedelta(minutes=15),
                    size=Quantity(value=0.01, unit='base_units'), price=Quantity(value=60000, unit='quote_per_base'),
                    stop=Quantity(value=57000, unit='quote_per_base'), target=Quantity(value=66000, unit='quote_per_base'), planned_exit='Synthetic target or stop rule')
            twap = TwapSlice(parent_instruction_id=f'demo-twap-{int(anchor.timestamp())}', index=index, count=3,
                        scheduled_at=anchor + timedelta(hours=index), completion='pending') if spec.get('twap') else None
            identity = [req.config.instance_id, req.family_id, 'synthetic-v1', req.config.config_id, req.config.config_hash, scope.key, event_key]
            signals.append(Signal(event_id=digest(identity), source_event_key=event_key, strategy_id=req.config.strategy_id,
                instance_id=req.config.instance_id, family_id=req.family_id, run_id=req.run_id, methodology_version='synthetic-v1', config=req.config, scope=scope,
                observed_at=observed, data_at=observed - timedelta(minutes=1), computed_at=computed_at or req.requested_at,
                valid_from=observed, valid_until=observed + timedelta(hours=6), event_type='context' if spec.get('context') else 'trade',
                intent=spec['intent'], parameters=params, twap=twap,
                reason=f"Synthetic fixture: {spec['name']}. This is a demonstration of a supplied source intent; it does not describe current market conditions.",
                evidence='Generated entirely by the internal synthetic adapter. No research script, candle database or external data was used.',
                uncertainty='Synthetic example; no probability estimate.'))
    if req.scenario == 'empty' or spec.get('empty'):
        signals = []
    # Duplicate event fixture verifies database and count deduplication.
    if spec['id'] == 'trend' and signals:
        signals.append(signals[0])
    return AdapterResult(run_id=req.run_id, config_id=req.config.config_id,
        outcome='partial' if req.scenario == 'partial' else 'success', complete=req.scenario != 'partial',
        scope=req.scope, signals=signals, error='Synthetic partial input coverage' if req.scenario == 'partial' else None)


def seed(store):
    store.demo_only()
    with store.connection() as c:
        if c.execute("SELECT 1 FROM meta WHERE key='seed_version'").fetchone():
            return
    for spec in FIXTURES:
        sid = 'demo-' + spec['id']
        group = Group(id='long-90d' if spec.get('long') else 'swing-1d', timeframe='1d', horizon='90d' if spec.get('long') else '1d')
        settings = DemoSettings(symbols=[instrument(spec['symbol'], spec.get('market', 'spot'))], groups=[group], enabled=not spec.get('disabled'))
        cfg = ConfigVersion(config_id=sid + '-v1', instance_id=sid, strategy_id=sid, version=1, created_at=store.clock(), settings=settings, config_hash=digest(settings))
        m = StrategyMetadata(strategy_id=sid, family_id=spec['family'], name=spec['name'], source_path='internal:synthetic_demo', integration='synthetic',
                             methodology_version='synthetic-v1', configured_symbols=settings.symbols, description='Synthetic demonstration fixture; unrelated to live research output.')
        with store.connection(True) as c:
            c.execute('INSERT OR IGNORE INTO strategies VALUES(?,?)', (sid, encoded(m)))
            c.execute('INSERT OR IGNORE INTO configs VALUES(?,?,?,?,?,?)', (cfg.config_id, sid, sid, 1, cfg.config_hash, encoded(cfg)))
            c.execute('INSERT OR IGNORE INTO instances VALUES(?,?,?)', (sid, sid, cfg.config_id))
    with store.connection(True) as c:
        for base, quantity in [('BTC', 0), ('ETH', 0.4)]:
            pos = Position(instrument=instrument(base), quantity_base=quantity, known=True, updated_at=store.clock(), origin='synthetic_opening_balance')
            c.execute('INSERT OR IGNORE INTO openings VALUES(?,?)', (pos.instrument.key, encoded(pos)))
    for spec in FIXTURES:
        if spec.get('disabled'):
            continue
        run, _ = store.submit('demo-' + spec['id'], 'normal', 'seed-' + spec['id'])
        store.publish(run.run_id, make_result(run.request, computed_at=store.clock()))
        if spec.get('after'):
            run, _ = store.submit('demo-' + spec['id'], spec['after'], 'seed-after-' + spec['id'])
            store.publish(run.run_id, make_result(run.request, computed_at=store.clock()))
    with store.connection(True) as c:
        c.execute("INSERT OR IGNORE INTO meta VALUES('seed_version','1')")


def main():
    # Request on stdin, bounded JSON response on stdout. Never receives an executable path.
    req = AdapterRequest.model_validate_json(sys.stdin.buffer.readline(1_000_000))
    def parent_watchdog():
        os.read(sys.stdin.fileno(), 1)
        os._exit(3)  # Parent closed/died; this demo child must not outlive its owner.
    threading.Thread(target=parent_watchdog, daemon=True).start()
    if req.scenario in ('slow', 'timeout'):
        time.sleep(10 if req.scenario == 'slow' else 60)
    if req.scenario == 'malformed':
        print('{"this_is":"deliberately invalid output"}')
    else:
        print(make_result(req, computed_at=utcnow() if req.clock_mode=='system' else req.requested_at).model_dump_json())


if __name__ == '__main__':
    main()
