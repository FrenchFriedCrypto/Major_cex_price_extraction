"""Explicit simulation persistence primitives. No producer, scheduler, or HTTP side effects."""

from datetime import datetime, timezone
from contextlib import contextmanager
from decimal import Decimal
import json
import threading
from uuid import uuid4

from .contracts import digest
from .portfolio_accounting import (
    AccountingError, Price, canonical, fill_numbers, leg_allocation, lot_totals, price_input,
)
from .portfolio_models import (
    APP_IDS, LEGACY_APP_IDS, STANDARD_APP_IDS, COMBINED_APPS, SIDE_APPS, FIVE_MINUTE_APPS, side_policy, IDENTITIES, MARKETS, PlanInput, SimulationPolicy, SourceDescriptor,
    fill_key, leg_key, strategy_work_key,
)


def encoded(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':'), allow_nan=False)


def activity_text_code(c, text):
    """Intern exact activity wording in the activity writer's transaction."""
    c.execute("INSERT INTO sim_activity_text(text) VALUES(?) ON CONFLICT(text) DO NOTHING", (text,))
    return c.execute("SELECT code FROM sim_activity_text WHERE text=?", (text,)).fetchone()[0]


def utc_text(value):
    if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
        raise ValueError('an aware UTC processing timestamp is required')
    return value.astimezone(timezone.utc).isoformat()


class SimulationLedger:
    def __init__(self, store):
        self.store = store
        self._local = threading.local()

    @contextmanager
    def atomic(self):
        """Compose capture/post/progress primitives in one short Store writer.

        Producer/source reads must finish before entering this unit of work.
        Even a caught nested writer failure prevents a partial outer commit.
        """
        if getattr(self._local, 'connection', None) is not None:
            raise RuntimeError('nested ledger.atomic is not supported')
        with self.store.connection(True) as c:
            self._local.connection, self._local.revised, self._local.failed = c, False, False
            try:
                yield self
                if self._local.failed:
                    raise RuntimeError('atomic simulation writer contains a failed operation')
            finally:
                self._local.connection = None

    @contextmanager
    def _write(self):
        if getattr(self._local, 'connection', None) is None:
            with self.atomic():
                yield self._local.connection
        else:
            try:
                self.store.ownership.check(self.store.root, self.store.mode)
                yield self._local.connection
            except BaseException:
                self._local.failed = True
                raise

    @contextmanager
    def _read(self):
        if getattr(self._local, 'connection', None) is not None:
            yield self._local.connection
        else:
            with self.store.connection() as c:
                yield c

    def _now(self):
        return utc_text(self.store.clock())

    def _revision(self, c):
        if not self._local.revised:
            self.store.simulation_changed(c)
            self._local.revised = True

    def _portfolio(self, c, *, capture=False, app=None):
        row = c.execute('SELECT * FROM sim_portfolio WHERE mode=?', (self.store.mode,)).fetchone()
        if row is None:
            raise ValueError('simulation has not started')
        if row['control_state'] not in (('running',) if capture else ('running', 'paused')):
            raise ValueError('simulation work is not permitted in the current control state')
        self.store.ownership.check(self.store.root, self.store.mode)
        if self.store.simulation_guard is not None:
            self.store.simulation_guard(c, capture=capture, app=app)
        return row

    def initialize(self, started_at, baselines):
        """Save the once-only foundation boundary explicitly; never called by GET/startup.

        I02 owns first Start/publication integration and all later membership changes.
        Each baseline freezes a source descriptor and producer-normalized memberships.
        """
        stamp = utc_text(started_at)
        if set(baselines) not in (set(APP_IDS), set(LEGACY_APP_IDS), set(STANDARD_APP_IDS), set(LEGACY_APP_IDS) | set(COMBINED_APPS), set(STANDARD_APP_IDS) | set(COMBINED_APPS)):
            raise ValueError('initial source/membership baselines must cover a supported legacy or current application scope')
        normalized = json.loads(encoded(baselines))
        for app_id, baseline in normalized.items():
            if set(baseline) != {'source', 'parameters', 'manifest_id'}:
                raise ValueError('baseline requires source, parameters, and manifest_id')
            baseline['parameters'] = [IDENTITIES[app_id].model_validate(p).model_dump(mode='json')
                                      for p in baseline['parameters']]
            source = SourceDescriptor.model_validate(baseline['source'])
            if source.market_type != MARKETS[app_id] or source.source_timeframe != ('5m' if app_id in FIVE_MINUTE_APPS else '1d'):
                raise ValueError('baseline source market/timeframe mismatch')
            baseline['source'] = source.model_dump(mode='json')
            if baseline['parameters'] and (not isinstance(baseline['manifest_id'], str) or not baseline['manifest_id']):
                raise ValueError('active baseline requires its publication identity')
            keys = [encoded(IDENTITIES[app_id].model_validate(p).key) for p in baseline['parameters']]
            if len(keys) != len(set(keys)):
                raise ValueError('duplicate baseline parameter identity')
        body = encoded(normalized)
        with self._write() as c:
            old = c.execute('SELECT * FROM sim_portfolio WHERE mode=?', (self.store.mode,)).fetchone()
            if old:
                if old['baselines_json'] != body:
                    raise ValueError('source or membership baseline mismatch')
                return dict(old)
            c.execute('INSERT OR IGNORE INTO sim_operational_settings VALUES(1,600,?)', (stamp,))
            portfolio_id = uuid4().hex
            c.execute('INSERT INTO sim_portfolio VALUES(?,?,?,?,?,?,?,1,1)', (
                portfolio_id, self.store.mode, SimulationPolicy().model_dump_json(), stamp,
                datetime.fromisoformat(stamp).date().isoformat(), body, 'running'))
            for app in normalized:
                c.execute('INSERT INTO sim_progress VALUES(?,?,?,NULL,NULL,?)',
                          (portfolio_id, app, 'app', '{}'))
            for app in SIDE_APPS:
                if app in normalized:
                    c.execute('INSERT INTO sim_app_policy VALUES(?,?,?)', (portfolio_id,app,encoded(side_policy(app))))
            self._revision(c)
            return dict(c.execute('SELECT * FROM sim_portfolio WHERE id=?', (portfolio_id,)).fetchone())

    def _validate_capture(self, c, plan):
        portfolio = self._portfolio(c, capture=True, app=plan.app_id)
        if plan.signal_reference_date.isoformat() < portfolio['first_eligible_strategy_day']:
            raise ValueError('occurrence predates the simulation start boundary')
        if plan.signal_reference_date >= datetime.fromisoformat(self._now()).date():
            raise ValueError('signal reference day is not complete')
        config = c.execute('SELECT manifest_json,source_json,projection_state FROM sim_app_config WHERE portfolio_id=? AND app_id=?',
                           (portfolio['id'], plan.app_id)).fetchone()
        if config:
            if config['projection_state'] != 'complete':
                raise ValueError('configuration_projection_pending')
            member = c.execute('SELECT first_day FROM sim_membership WHERE portfolio_id=? AND app_id=? AND parameter_key=? AND removed_at IS NULL',
                               (portfolio['id'], plan.app_id, encoded(plan.parameter_key))).fetchone()
            if member is None or plan.signal_reference_date.isoformat() < member[0]:
                raise ValueError('removed_before_capture')
            baseline = {'parameters': [plan.parameter], 'source': json.loads(config['source_json'])}
        else:
            baseline = json.loads(portfolio['baselines_json'])[plan.app_id]
        keys = [IDENTITIES[plan.app_id].model_validate(p).key for p in baseline['parameters']]
        if plan.parameter_key not in keys:
            raise ValueError('parameter is not in the saved active membership baseline')
        descriptor = plan.source.model_dump(mode='json', exclude={'symbol'})
        if descriptor != baseline['source']:
            raise ValueError('source_identity_mismatch')
        return portfolio

    @staticmethod
    def _economic_plan(body):
        return {key: value for key, value in body.items() if key != 'provenance'}

    def create_plan(self, plan):
        plan = PlanInput.model_validate(plan.model_dump(mode='json'))
        normalized = IDENTITIES[plan.app_id].model_validate(plan.parameter).model_dump(mode='json')
        plan = plan.model_copy(update={'parameter': normalized})
        with self._write() as c:
            portfolio = self._validate_capture(c, plan)
            keys = plan.keys(portfolio['id'], self.store.mode)
            keys['work_key'] = strategy_work_key(portfolio['id'], self.store.mode, plan.app_id,
                                                  plan.methodology_version, plan.parameter_key, plan.signal_reference_date)
            body = plan.model_dump(mode='json')
            body['allocations_usdt'] = [canonical(leg_allocation(len(plan.buys), i)) for i in range(len(plan.buys))]
            if plan.app_id in SIDE_APPS:
                body['policy'] = json.loads(c.execute('SELECT body FROM sim_app_policy WHERE portfolio_id=? AND app_id=?',(portfolio['id'],plan.app_id)).fetchone()[0])
            else:
                body.pop('position_side',None)
                body['policy'] = json.loads(portfolio['policy_json'])
            old = c.execute('SELECT body FROM sim_plan WHERE id=?', (keys['plan_id'],)).fetchone()
            if old:
                if self._economic_plan(json.loads(old[0])) != self._economic_plan(body):
                    raise AccountingError('duplicate_payload_conflict')
                return keys
            c.execute('INSERT OR IGNORE INTO sim_source_binding VALUES(?,?,?)',
                      (keys['source_binding_id'], portfolio['id'], plan.source.model_dump_json()))
            basket_occurrence = (dict(parent_event_id=plan.source_occurrence['parent_event_id'])
                                 if plan.app_id in ('crash-twap', 'spike-twap', *COMBINED_APPS) and 'parent_event_id' in plan.source_occurrence
                                 else plan.source_occurrence)
            natural = [plan.methodology_version, plan.parameter_key, basket_occurrence]
            c.execute('INSERT OR IGNORE INTO sim_basket VALUES(?,?,?,?)',
                      (keys['basket_event_id'], portfolio['id'], plan.app_id, encoded(natural)))
            c.execute('INSERT INTO sim_lot(id,portfolio_id,basket_id,source_binding_id,signal_reference_date,created_at) VALUES(?,?,?,?,?,?)',
                      (keys['lot_id'], portfolio['id'], keys['basket_event_id'], keys['source_binding_id'],
                       plan.signal_reference_date.isoformat(), self._now()))
            c.execute('INSERT INTO sim_plan VALUES(?,?,?)', (keys['plan_id'], keys['lot_id'], encoded(body)))
            entry_side,exit_side = ('buy','sell') if plan.position_side=='long' else ('sell','buy')
            for role, side, references in (('entry',entry_side, plan.buys), ('exit',exit_side, (plan.exit,))):
                for index, reference in enumerate(references):
                    leg = leg_key(keys['lot_id'], side, index)
                    c.execute('INSERT INTO sim_leg VALUES(?,?,?,?,?,?,?,?,?,?)', (
                        leg, keys['lot_id'], keys['plan_id'], side, index, reference.model_dump_json(),
                        reference.reference_date.isoformat(), body['allocations_usdt'][index] if role == 'entry' else None, 'planned', role))
                    work = digest(['sim-work-v1', portfolio['id'], self.store.mode, 'leg', leg])
                    c.execute('INSERT INTO sim_work(work_key,portfolio_id,kind,app_id,natural_json,leg_id,state,due_at) VALUES(?,?,?,?,?,?,?,?)',
                              (work, portfolio['id'], 'leg', plan.app_id, encoded({'leg_id': leg}), leg, 'pending',
                               reference.reference_date.isoformat()))
            c.execute('INSERT OR IGNORE INTO sim_work(work_key,portfolio_id,kind,app_id,natural_json,state,due_at) VALUES(?,?,?,?,?,?,?)',
                      (keys['work_key'], portfolio['id'], 'strategy', plan.app_id,
                       encoded([plan.parameter_key, plan.signal_reference_date.isoformat()]), 'pending', self._now()))
            # Capture can have further same-day candidates; complete-day outcome/frontier is owned by I02.
            self._project(c, keys['lot_id'])
            self._revision(c)
            return keys

    def admit_attempt(self, work_keys, provenance=None):
        if not work_keys or len(set(work_keys)) != len(work_keys):
            raise ValueError('attempt scope must be nonempty and unique')
        with self._write() as c:
            portfolio = self._portfolio(c)
            attempt = self._admit(c, portfolio, work_keys, provenance or {})
            self._revision(c)
            return attempt

    def save_outcome(self, work_key, disposition, body):
        """Accept one caller-validated terminal scope; contiguous frontiers belong to I02."""
        if disposition not in ('captured', 'no_signal', 'skipped_configuration'):
            raise ValueError('unavailable or failed work is not a terminal success')
        payload = encoded(body)
        with self._write() as c:
            old = c.execute('SELECT * FROM sim_outcome WHERE work_key=?', (work_key,)).fetchone()
            if old:
                if old['disposition'] != disposition or old['body'] != payload:
                    raise AccountingError('duplicate_payload_conflict')
                return json.loads(old['body'])
            work = c.execute('SELECT * FROM sim_work WHERE work_key=?', (work_key,)).fetchone()
            portfolio = self._portfolio(c, capture=disposition != 'skipped_configuration',
                                        app=work['app_id'] if work else None)
            if work is None or work['kind'] != 'strategy' or work['portfolio_id'] != portfolio['id']:
                raise ValueError('outcome must belong to this portfolio strategy scope')
            c.execute('INSERT INTO sim_outcome VALUES(?,?,?,?)', (work_key, disposition, payload, self._now()))
            c.execute("UPDATE sim_work SET state='completed',reason=?,result_json=? WHERE work_key=?", (disposition, payload, work_key))
            self._revision(c)
            return body

    def record_receipt(self, kind, request_key, payload, result):
        """Persist replay evidence inside the same atomic unit as its accepted change."""
        if kind not in ('control', 'settings', 'activation', 'ingestion') or not isinstance(request_key, str) or not 1 <= len(request_key) <= 160:
            raise ValueError('invalid receipt identity')
        frozen = encoded(payload)
        with self._write() as c:
            portfolio = c.execute('SELECT id FROM sim_portfolio WHERE mode=?', (self.store.mode,)).fetchone()
            if portfolio is None:
                raise ValueError('simulation has not started')
            old = c.execute('SELECT * FROM sim_receipt WHERE portfolio_id=? AND kind=? AND request_key=?', (portfolio[0], kind, request_key)).fetchone()
            if old:
                if old['payload_json'] != frozen:
                    raise AccountingError('duplicate_payload_conflict')
                return json.loads(old['result_json'])
            c.execute('INSERT INTO sim_receipt VALUES(?,?,?,?,?,?,?)',
                      (uuid4().hex, portfolio[0], kind, request_key, frozen, encoded(result), self._now()))
            self._revision(c)
            return result

    def _admit(self, c, portfolio, work_keys, provenance):
        settings = c.execute('SELECT * FROM sim_operational_settings WHERE revision=?',
                             (portfolio['operational_revision'],)).fetchone()
        for key in work_keys:
            row = c.execute('SELECT portfolio_id FROM sim_work WHERE work_key=?', (key,)).fetchone()
            if row is None or row[0] != portfolio['id']:
                raise ValueError('attempt contains foreign or unknown work')
        attempt = uuid4().hex
        c.execute('INSERT INTO sim_attempt(id,portfolio_id,operational_revision,timeout_seconds,requested_at,started_at,ended_at,state,provenance_json) VALUES(?,?,?,?,?,NULL,NULL,?,?)',
                  (attempt, portfolio['id'], settings['revision'], settings['calculation_timeout_seconds'],
                   self._now(), 'pending', encoded(provenance)))
        c.executemany('INSERT INTO sim_attempt_work VALUES(?,?)', [(attempt, key) for key in work_keys])
        return attempt

    def _leg(self, c, leg_id):
        row = c.execute('SELECT g.*,l.portfolio_id,l.source_binding_id,l.basket_id,b.app_id,s.body source_json FROM sim_leg g JOIN sim_lot l ON l.id=g.lot_id JOIN sim_basket b ON b.id=l.basket_id JOIN sim_source_binding s ON s.id=l.source_binding_id WHERE g.id=?',
                        (leg_id,)).fetchone()
        if row is None:
            raise ValueError('unknown simulation leg')
        return row

    def _due(self, leg):
        today = datetime.fromisoformat(self._now()).date().isoformat()
        phase = json.loads(leg['reference_json'])['phase']
        if leg['reference_date'] > today or (leg['reference_date'] == today and phase != 'open'):
            raise ValueError('reference is not eligible for execution yet')

    def post_buy(self, leg_id, raw_price, *, attempt_id=None):
        price = self._price(raw_price)
        with self._read() as c:
            leg = self._leg(c, leg_id)
            if leg['role'] != 'entry':
                raise ValueError('a buy leg is required')
            allocation = Decimal(leg['allocation_usdt'])
        # Calculation stays outside the short writer. A duplicate never redivides.
        payload = encoded({'leg_id': leg_id, 'execution_price': canonical(price.value)})
        with self._read() as c:
            old = c.execute('SELECT * FROM sim_fill WHERE leg_id=?', (leg_id,)).fetchone()
            if old:
                return self._duplicate(old, payload)
        numbers = fill_numbers(leg['side'], price, allocation=allocation, role='entry')
        with self._write() as c:
            portfolio = self._portfolio(c)
            leg = self._leg(c, leg_id)
            old = c.execute('SELECT * FROM sim_fill WHERE leg_id=?', (leg_id,)).fetchone()
            if old:
                return self._duplicate(old, payload)
            if leg['status'] != 'planned':
                raise ValueError('entry is sealed or already completed')
            self._due(leg)
            body = self._save_fill(c, portfolio, leg, price, numbers, payload, attempt_id)
            self._project(c, leg['lot_id'])
            self._revision(c)
            return body

    @staticmethod
    def _duplicate(old, payload):
        if old['immutable_payload_json'] != payload:
            raise AccountingError('duplicate_payload_conflict')
        return json.loads(old['body'])

    @staticmethod
    def _price(raw):
        if not isinstance(raw, Price):
            return price_input(raw)
        checked = price_input(raw.source_value_text)
        if raw.value != checked.value or raw.source_numeric_kind not in ('float', 'integer', 'decimal', 'string'):
            raise AccountingError('invalid_numeric')
        if raw.source_numeric_kind in ('float', 'integer'):
            origin = float if raw.source_numeric_kind == 'float' else int
            if price_input(origin(raw.source_value_text)).source_value_text != raw.source_value_text:
                raise AccountingError('invalid_numeric')
        return raw

    def _save_fill(self, c, portfolio, leg, price, numbers, payload, attempt_id):
        work = c.execute('SELECT work_key FROM sim_work WHERE leg_id=?', (leg['id'],)).fetchone()[0]
        if attempt_id is None:
            attempt_id = self._admit(c, portfolio, [work], {'operation': 'in_process_financial_acceptance'})
        if not c.execute('SELECT 1 FROM sim_attempt_work w JOIN sim_attempt a ON a.id=w.attempt_id WHERE w.attempt_id=? AND w.work_key=? AND a.portfolio_id=?',
                         (attempt_id, work, portfolio['id'])).fetchone():
            raise ValueError('attempt does not own this financial work')
        fill_id = fill_key(leg['id'])
        body = dict(numbers, fill_id=fill_id, leg_id=leg['id'], lot_id=leg['lot_id'],
                    plan_id=leg['plan_id'], source_binding_id=leg['source_binding_id'],
                    portfolio_id=portfolio['id'], mode=self.store.mode, side=leg['side'],
                    policy_version='sim-policy.v1', accounting_version='c1.decimal.v1',
                    reference=json.loads(leg['reference_json']), source_value_text=price.source_value_text,
                    source_numeric_kind=price.source_numeric_kind, attempt_id=attempt_id, processed_at=self._now())
        short_entry = numbers['volume_usdt'] if leg['role']=='entry' and leg['side']=='sell' else None
        if leg['app_id'] in SIDE_APPS:
            body.update(role=leg['role'], position_side='short' if (leg['role']=='entry') == (leg['side']=='sell') else 'long',
                        policy_version=side_policy(leg['app_id'])['policy_version'],accounting_version='c1.decimal.v2')
            if short_entry is not None:
                body['short_entry_notional_funding_usdt']=short_entry
        c.execute('INSERT INTO sim_fill VALUES(?,?,?,?,?,?,?)',
                  (fill_id, leg['id'], leg['lot_id'], attempt_id, payload, encoded(body), self._now()))
        c.execute('INSERT INTO sim_fee VALUES(?,?,?,?)',
                  (fill_id, numbers['fee_usdt'], numbers['raw_fee_usdt'], numbers['fee_residual_usdt']))
        c.execute('INSERT INTO sim_funding(fill_id,buy_notional_usdt,fee_usdt,short_entry_notional_usdt) VALUES(?,?,?,?)',
                  (fill_id, numbers['buy_notional_funding_usdt'], numbers['fee_funding_usdt'],short_entry))
        # Record the financial transition in the same atomic writer, including
        # immediate capture-day buys that never pass through saved-price work.
        activity = dict(state='filled', fill_id=fill_id, plan_id=leg['plan_id'],
                        leg_id=leg['id'], side=leg['side'],
                        reference_precision=body['reference']['precision'],
                        **{key: numbers[key] for key in ('quantity', 'execution_price', 'volume_usdt', 'fee_usdt')})
        if leg['app_id'] in SIDE_APPS:
            activity.update(role=leg['role'],position_side=body['position_side'])
        c.execute('''INSERT INTO sim_activity
                  (id,origin,kind,app_id,lot_id,basket_id,symbol,attempt_id,processed_at,reference_date,body,message_code)
                  VALUES(?,?,?,?,?,?,?,?,?,?,?,?)''',
                  (uuid4().hex, 'fill:' + leg['id'], 'fill', leg['app_id'], leg['lot_id'],
                   leg['basket_id'], json.loads(leg['source_json'])['symbol'], attempt_id,
                   body['processed_at'], leg['reference_date'], encoded(activity),
                   activity_text_code(c, 'Original reference fill accepted with separately funded fee.')))
        c.execute("UPDATE sim_leg SET status='filled' WHERE id=?", (leg['id'],))
        c.execute('UPDATE sim_lot SET basis_revision=basis_revision+1 WHERE id=?', (leg['lot_id'],))
        c.execute("UPDATE sim_work SET state='completed',reason=NULL,result_json=? WHERE work_key=?", (encoded({'fill_id': fill_id}), work))
        c.execute("UPDATE sim_attempt SET state='completed',ended_at=? WHERE id=?", (self._now(), attempt_id))
        return body

    def reconcile_exit(self, lot_id, raw_price=None, *, attempt_id=None):
        """Seal missing entries at the original exit, even when its price is absent.

        Caller resolves available earlier entries via post_buy in reference order
        before this boundary. Never accept a late entry after this transaction.
        """
        try:
            price = self._price(raw_price)
        except AccountingError as exc:
            price, missing_reason = None, exc.reason
        with self._write() as c:
            portfolio = self._portfolio(c)
            leg_id=c.execute("SELECT id FROM sim_leg WHERE lot_id=? AND role='exit'",(lot_id,)).fetchone()[0]
            leg = self._leg(c, leg_id)
            self._due(leg)
            old = c.execute('SELECT * FROM sim_fill WHERE leg_id=?', (leg['id'],)).fetchone()
            if old:
                if price is None:
                    return json.loads(old['body'])
                return self._duplicate(old, encoded({'leg_id': leg['id'], 'execution_price': canonical(price.value)}))
            changed = c.execute("UPDATE sim_leg SET status='unfilled_at_exit' WHERE lot_id=? AND role='entry' AND status='planned'", (lot_id,)).rowcount
            c.execute("UPDATE sim_work SET state='sealed',reason='unfilled_at_exit' WHERE leg_id IN (SELECT id FROM sim_leg WHERE lot_id=? AND status='unfilled_at_exit') AND state!='sealed'", (lot_id,))
            totals = self._totals(c, lot_id)
            work = c.execute('SELECT work_key,state,reason FROM sim_work WHERE leg_id=?', (leg['id'],)).fetchone()
            if Decimal(totals['remaining_quantity']) == 0:
                if leg['status'] != 'completed_no_exposure':
                    c.execute("UPDATE sim_leg SET status='completed_no_exposure' WHERE id=?", (leg['id'],))
                    c.execute("UPDATE sim_work SET state='completed_no_exposure',reason=NULL WHERE work_key=?", (work['work_key'],))
                    changed += 1
                result = None
            elif price is None:
                if work['state'] != 'waiting_source' or work['reason'] != missing_reason:
                    c.execute("UPDATE sim_work SET state='waiting_source',reason=? WHERE work_key=?", (missing_reason, work['work_key']))
                    changed += 1
                result = None
            else:
                numbers = fill_numbers(leg['side'], price, quantity=Decimal(totals['remaining_quantity']), role='exit')
                payload = encoded({'leg_id': leg['id'], 'execution_price': canonical(price.value)})
                result = self._save_fill(c, portfolio, leg, price, numbers, payload, attempt_id)
                changed += 1
            if changed:
                # Sealing an unfilled entry or waiting on an original exit
                # does not change acquired quantity/cost. Only _save_fill
                # advances the valuation basis when money actually moves.
                self._project(c, lot_id)
                self._revision(c)
            return result

    def _totals(self, c, lot_id, mark_price=None):
        rows = c.execute('SELECT f.body,e.amount_usdt,e.raw_usdt,e.residual_usdt,u.buy_notional_usdt,u.fee_usdt,u.short_entry_notional_usdt FROM sim_fill f LEFT JOIN sim_fee e ON e.fill_id=f.id LEFT JOIN sim_funding u ON u.fill_id=f.id WHERE f.lot_id=? ORDER BY f.leg_id', (lot_id,))
        fills = []
        for row in rows:
            fill = json.loads(row['body'])
            expected = (fill['fee_usdt'], fill['raw_fee_usdt'], fill['fee_residual_usdt'],
                        fill['buy_notional_funding_usdt'], fill['fee_funding_usdt'], fill.get('short_entry_notional_funding_usdt'))
            if tuple(row)[1:] != expected:
                raise AccountingError('numeric_invariant_failed')
            fills.append(fill)
        terminal = c.execute("SELECT 1 FROM sim_leg WHERE lot_id=? AND role='exit' AND status='completed_no_exposure'", (lot_id,)).fetchone()
        side=json.loads(c.execute('SELECT body FROM sim_plan WHERE lot_id=?',(lot_id,)).fetchone()[0]).get('position_side','long')
        return lot_totals(fills, terminal_no_exposure=bool(terminal), mark_price=mark_price, position_side=side)

    def _project(self, c, lot_id):
        body = self._totals(c, lot_id)
        counts = {r['status']: r['n'] for r in c.execute("SELECT status,COUNT(*) n FROM sim_leg WHERE lot_id=? AND role='entry' GROUP BY status", (lot_id,))}
        body.update(filled_buy_count=counts.get('filled', 0), pending_buy_count=counts.get('planned', 0),
                    sealed_buy_count=counts.get('unfilled_at_exit', 0), scheduled_buy_count=sum(counts.values()))
        saved = c.execute('SELECT * FROM sim_projection WHERE lot_id=?', (lot_id,)).fetchone()
        text = encoded(body)
        if saved and saved['body'] == text:
            return False
        c.execute('INSERT INTO sim_projection VALUES(?,?,?,?) ON CONFLICT(lot_id) DO UPDATE SET basis_revision=excluded.basis_revision,position_state=excluded.position_state,body=excluded.body',
                  (lot_id, c.execute('SELECT basis_revision FROM sim_lot WHERE id=?', (lot_id,)).fetchone()[0], body['position_state'], text))
        if self.store.simulation_projection is not None:
            self.store.simulation_projection(c,lot_id)
        if (body['position_state'] == 'closed'
                and (not saved or saved['position_state'] != 'closed')
                and self.store.simulation_trade_closed is not None):
            callback = self.store.simulation_trade_closed
            self.store.after_commit(lambda: callback(lot_id))
        return True

    def totals(self, lot_id, *, mark_price=None):
        # The numeric mark helper is not a C2 source/freshness/coverage assessment.
        mark = price_input(mark_price) if mark_price is not None else None
        with self._read() as c:
            if not c.execute('SELECT 1 FROM sim_lot WHERE id=?', (lot_id,)).fetchone():
                raise ValueError('unknown simulation lot')
            return self._totals(c, lot_id, mark)

    def rebuild_projections(self):
        with self._write() as c:
            changed = sum(self._project(c, row[0]) for row in c.execute('SELECT id FROM sim_lot ORDER BY id').fetchall())
            if changed:
                self._revision(c)
            return changed
