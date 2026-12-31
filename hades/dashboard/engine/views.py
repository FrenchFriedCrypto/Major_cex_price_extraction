"""Descriptive evidence, never a majority-vote action policy."""
import json
from collections import defaultdict

from .contracts import *
from .registry import APP_ROOT

POLICY = json.loads((APP_ROOT / 'data/config/demo_policy.json').read_text())
DIRECTIONAL = {'enter_long', 'exit_long', 'enter_short', 'exit_short'}


def read_state(store, c=None):
    if c is None:
        with store.connection() as con:
            con.execute('BEGIN')
            return read_state(store, con)
    configs = [ConfigVersion.model_validate_json(r[0]) for r in c.execute('SELECT c.body FROM configs c JOIN instances i ON i.active_config=c.id')]
    signals = [Signal.model_validate_json(r[0]) for r in c.execute('SELECT s.body FROM current_signals x JOIN signals s ON s.id=x.signal_id JOIN instances i ON i.id=x.instance_id AND i.active_config=x.config_id')]
    evaluations = {(r['instance_id'], r['scope_key']): dict(r) for r in c.execute('SELECT e.*,r.body AS run_body FROM evaluations e JOIN instances i ON i.id=e.instance_id AND i.active_config=e.config_id JOIN runs r ON r.id=e.run_id')}
    meta = {r[0]: StrategyMetadata.model_validate_json(r[1]) for r in c.execute('SELECT id,body FROM strategies')}
    return configs, signals, evaluations, meta, store.positions(c)


def availability(signal, configs, evaluations, now):
    cfg = configs.get(signal.instance_id)
    if not cfg or cfg.config_id != signal.config.config_id:
        return 'superseded'
    if not cfg.settings.enabled:
        return 'disabled'
    e = evaluations.get((signal.instance_id, signal.scope.key))
    if not e or e['outcome'] != 'success':
        return e['outcome'] if e else 'unavailable'
    if now < signal.valid_from:
        return 'not yet valid'
    if now >= signal.valid_until or (now - signal.data_at).total_seconds() > cfg.settings.freshness_seconds:
        return 'stale'
    return 'fresh'


def overlap_rows(store, intent='enter_long', group='', freshness='all', c=None):
    configs, signals, evaluations, meta, _ = read_state(store, c)
    cfgs = {x.instance_id: x for x in configs}
    buckets = defaultdict(lambda: {'scope': None, 'instances': {}, 'signals': []})
    for cfg in configs:
        for i in cfg.settings.symbols:
            for g in cfg.settings.groups:
                scope = Scope(instrument=i, group=g)
                if group and g.id != group:
                    continue
                b = buckets[scope.key]
                b['scope'] = scope
                e = evaluations.get((cfg.instance_id, scope.key))
                status = 'disabled' if not cfg.settings.enabled else e['outcome'] if e else 'unavailable'
                if status=='success' and e:
                    evaluated_at=RunRecord.model_validate_json(e['run_body']).ended_at
                    if evaluated_at is None or (store.clock()-evaluated_at).total_seconds()>cfg.settings.freshness_seconds:
                        status='stale'
                b['instances'][cfg.instance_id] = {'family': meta[cfg.strategy_id].family_id, 'status': status, 'signals': []}
    for s in signals:
        if s.scope.key not in buckets:
            continue
        availability_label = availability(s, cfgs, evaluations, store.clock())
        item = {**s.model_dump(mode='json'), 'availability': availability_label}
        b = buckets[s.scope.key]
        b['signals'].append(item)
        b['instances'][s.instance_id]['signals'].append(item)
    output = []
    for key, b in buckets.items():
        families = defaultdict(list)
        for instance, item in b['instances'].items():
            sigs = item['signals']
            # An empty successful scope is evaluated, but not an invented no_signal event.
            if item['status'] == 'success':
                item['status'] = 'fresh' if any(s['availability'] == 'fresh' for s in sigs) else 'stale' if sigs else 'empty'
            families[item['family']].append(item)
        categories = {k: [] for k in ('support', 'opposition', 'neutral', 'unavailable', 'conflicted', 'context')}
        unavailable_reasons = defaultdict(int)
        for family, instances in families.items():
            contributing = [s for i in instances for s in i['signals'] if s['availability'] == 'fresh']
            trade = [s for s in contributing if s['event_type'] == 'trade']
            intents = {s['intent'] for s in trade if s['intent'] in DIRECTIONAL}
            if len(intents) > 1:
                category = 'conflicted'
            elif intent in {s['intent'] for s in trade}:
                category = 'support'
            elif intents:
                category = 'opposition'
            elif trade or any(i['status'] == 'empty' for i in instances):
                category = 'neutral'
            elif contributing:
                category = 'context'
            else:
                category = 'unavailable'
            categories[category].append({'family': family, 'signals': contributing if category!='unavailable' else [s for i in instances for s in i['signals']], 'instances': instances})
            for i in instances:
                if i['status'] not in ('fresh', 'empty'):
                    unavailable_reasons[i['status']] += 1
        fresh_signals = [s for s in b['signals'] if s['availability'] == 'fresh' and s['event_type'] == 'trade']
        raw_support = len({s['instance_id'] for s in fresh_signals if s['intent'] == intent})
        if freshness != 'all' and not any(s['availability'] == freshness for s in b['signals']) and not any(i['status'] == freshness for i in b['instances'].values()):
            continue
        output.append({'id': digest(key), 'instrument': b['scope'].instrument.model_dump(mode='json'), 'group': b['scope'].group.model_dump(mode='json'),
            'instances': b['instances'], 'categories': categories, 'raw_support': raw_support, 'instance_count': len(b['instances']),
            'family_count': len(families), 'fresh_family_count': sum(len(categories[k]) for k in ('support','opposition','neutral','conflicted')),
            'unavailable_reasons': dict(unavailable_reasons), 'signals': b['signals']})
    return sorted(output, key=lambda x: (x['instrument']['symbol'], x['instrument']['market'], x['group']['id']))


def action_rows(store, c=None):
    configs, signals, evaluations, meta, positions = read_state(store, c)
    cfgs = {x.instance_id: x for x in configs}
    by_scope = defaultdict(set)
    for s in signals:
        if availability(s, cfgs, evaluations, store.clock()) == 'fresh' and s.event_type == 'trade' and s.intent in DIRECTIONAL:
            by_scope[s.scope.key].add(s.intent)
    parents = defaultdict(list)
    for s in signals:
        if s.event_type == 'trade' and s.intent in DIRECTIONAL:
            parents[(s.instance_id, s.config.config_id, s.scope.key, s.twap.parent_instruction_id if s.twap else s.event_id)].append(s)
    rows = []
    for key, children in parents.items():
        s = children[0]
        available = availability(s, cfgs, evaluations, store.clock())
        required = POLICY['exit_required'] if s.intent.startswith('exit') else POLICY['entry_required']
        missing = [f for f in required if getattr(s.parameters, f) is None] + s.missing_inputs
        pos = positions.get(s.scope.instrument.key)
        if not pos:
            missing.append('known position context')
        elif s.intent == 'exit_long' and pos.quantity_base <= 0 or s.intent == 'exit_short' and pos.quantity_base >= 0:
            missing.append('matching recorded holding')
        elif s.intent.startswith('enter') and pos.quantity_base != 0:
            missing.append('explicit repeat-entry / position rule')
        if pos and s.intent.startswith('exit') and s.parameters.size:
            size = s.parameters.size
            if size.unit != 'base_units' or size.value > abs(pos.quantity_base):
                missing.append('exit size consistent with recorded position')
        if available == 'stale':
            state, reason, next_action = 'Stale', 'Source data or validity window has expired.', 'Request a fresh demo evaluation.'
        elif available != 'fresh':
            state, reason, next_action = 'Unavailable', f'Latest scope status: {available}. Earlier evidence is retained.', 'Resolve the unavailable source and explicitly retry.'
        elif len(by_scope[s.scope.key]) > 1:
            state, reason, next_action = 'Conflict', 'Fresh comparable sources carry distinct trade intents; no aggregation policy resolves them.', 'Review each source intent and holding context.'
        elif missing:
            state, reason, next_action = 'Needs review', 'Required source parameters or position context are missing.', 'Supply the missing fields in a finalized methodology.'
        else:
            state, reason, next_action = 'Ready · demo', 'Complete, fresh synthetic source instruction with known demo position context.', 'Review; acknowledge separately from any manual demo fill.'
        comparable = [x for x in signals if x.scope.key==s.scope.key and x.event_type=='trade' and availability(x,cfgs,evaluations,store.clock())=='fresh']
        record = ActionRecord(action_id=digest(key), signal_ids=sorted({x.event_id for x in children+comparable}), created_at=s.computed_at,
            intent=s.intent, state=state, reason=reason, next_action=next_action, missing_fields=sorted(set(missing)))
        rows.append({'id': record.action_id, 'record': record.model_dump(mode='json'), 'instance_id': s.instance_id,
            'source': meta[s.strategy_id].name, 'instrument': s.scope.instrument.model_dump(mode='json'),
            'group': s.scope.group.model_dump(mode='json'), 'intent': s.intent, 'status': state, 'availability': available,
            'reason': reason, 'source_reason': s.reason, 'next_action': next_action, 'missing': record.missing_fields,
            'valid_from': s.valid_from.isoformat(), 'valid_until': s.valid_until.isoformat(), 'parameters': s.parameters.model_dump(mode='json'),
            'signals': [x.model_dump(mode='json') for x in children]})
        rows[-1]['comparison_signals'] = [x.model_dump(mode='json') for x in comparable]
        rows[-1]['support_sources'] = sorted({meta[x.strategy_id].name for x in comparable if x.intent==s.intent})
    order = {'Conflict':0, 'Ready · demo':1, 'Needs review':2, 'Unavailable':3, 'Stale':4}
    return sorted(rows, key=lambda r: (order[r['status']], r['instrument']['symbol'], r['source']))


def strategy_rows(store):
    cfgs = {c.strategy_id: c for c in store.configs()}
    runs = sorted(store.rows('runs'), key=lambda r:r['requested_at'], reverse=True)
    rows = []
    for m in store.rows('strategies'):
        cfg = cfgs.get(m['strategy_id'])
        history = [r for r in runs if r['request']['config']['strategy_id'] == m['strategy_id']]
        rows.append({**m, 'id': m['strategy_id'], 'status': 'Synthetic' if cfg else 'Disconnected',
            'config': cfg.model_dump(mode='json') if cfg else None, 'last_run': history[0] if history else None,
            'last_success': next((r for r in history if r['status']=='completed' and not r['error']), None),
            'last_error': next((r for r in history if r['error']), None)})
    return sorted(rows, key=lambda x:(x['integration'] != 'synthetic', x['name']))


def symbol_rows(store):
    configs, signals, _, _, positions = read_state(store)
    watched = {i.key:i for c in configs for i in c.settings.symbols}
    watched_keys = set(watched)
    traded = {ManualFill.model_validate(f).instrument.key for f in store.rows('fills')}
    for p in positions.values():
        watched[p.instrument.key] = p.instrument
    rows = []
    for key,i in watched.items():
        p = positions.get(key)
        rows.append({'id':key, 'instrument':i.model_dump(mode='json'), 'watched':key in watched_keys,
            'signalled':any(s.scope.instrument.key==key for s in signals), 'held': bool(p and p.quantity_base),
            'previously_traded':key in traded, 'position':p.model_dump(mode='json') if p else None,
            'status':'Held' if p and p.quantity_base else 'Known flat' if p else 'Unknown',
            'fills':[f for f in store.rows('fills') if ManualFill.model_validate(f).instrument.key==key]})
    return sorted(rows, key=lambda x:(x['instrument']['symbol'],x['instrument']['market']))


def history_rows(store):
    records = []
    for table, kind, idfield, timefield in [('runs','run','run_id','requested_at'),('signals','signal','event_id','computed_at'),('actions','action','action_id','created_at'),('audit','audit','id','created_at')]:
        for row in store.rows(table):
            records.append({'id':row[idfield], 'kind':row.get('kind',kind), 'at':row[timefield], 'status':row.get('status',row.get('state',row.get('intent','Recorded'))), 'detail':row})
    return sorted(records, key=lambda x:(x['at'],x['id']), reverse=True)


def filtered(rows, query='', status='', intent='', group=''):
    return [r for r in rows if (not query or query.casefold() in json.dumps(r).casefold())
        and (not status or r.get('status', r.get('kind'))==status or r.get('kind')==status)
        and (not intent or r.get('intent')==intent)
        and (not group or r.get('group',{}).get('id')==group)]
