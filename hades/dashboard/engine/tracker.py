"""Mode-isolated tracker settings and exact stored-source capture."""

import hashlib
import json
import math
import re
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from decimal import localcontext
from uuid import uuid4

from .db import ConcurrencyConflict
from .historical_performance import METRIC_DEFINITION_VERSION
from .output_contracts import (
    CrashTwapParameterIdentity, DipParameterIdentity,
    LowVolatilityParameterIdentity, SpikeScopeParameterIdentity,
    LOW_VOLATILITY_SPOT_METHODOLOGY_VERSION,
)


NOTIONAL_BASIS = 'per_scheduled_buy_per_instrument'
CURRENCY = 'USDT'
KUALA_LUMPUR = timezone(timedelta(hours=8), 'Asia/Kuala_Lumpur')
LOCAL_DATETIME = re.compile(r'\d{4}-\d{2}-\d{2}T\d{2}:\d{2}(?::\d{2}(?:\.\d{1,6})?)?\Z')
LOCAL_TIME = re.compile(r'\d{2}:\d{2}(?::\d{2}(?:\.\d{1,6})?)?\Z')
SNAPSHOT_SCHEMA_VERSION = 1
IDENTITIES = {
    'spikescope': SpikeScopeParameterIdentity,
    'low-volatility': LowVolatilityParameterIdentity,
    'dip': DipParameterIdentity,
    'crash-twap': CrashTwapParameterIdentity,
}
MARKETS = {'spikescope': 'perpetual',
           'low-volatility': 'perpetual', 'dip': 'perpetual', 'crash-twap': 'perpetual'}


class PreviewChanged(ConcurrencyConflict):
    def __init__(self, preview):
        super().__init__('The source, research evidence, or configuration changed. Review the refreshed preview before saving.')
        self.preview = preview


def validate_buy_notional(raw: str) -> str:
    if not isinstance(raw, str) or not raw or len(raw) > 100:
        raise ValueError('Enter a positive, finite decimal amount in USDT.')
    try:
        value = Decimal(raw.strip())
    except InvalidOperation as exc:
        raise ValueError('Enter a positive, finite decimal amount in USDT.') from exc
    if not value.is_finite() or value <= 0:
        raise ValueError('Enter a positive, finite decimal amount in USDT.')
    return str(value)


class TrackerSettings:
    def __init__(self, store, registry):
        self.store = store
        self.registry = registry

    def rows(self):
        with self.store.connection() as connection:
            saved = {
                row['application_id']: dict(row)
                for row in connection.execute('SELECT * FROM tracker_settings')
            }
        return [
            {
                'application_id': app.app_id,
                'application_name': app.display_label,
                'buy_notional': None,
                'currency': CURRENCY,
                'notional_basis': NOTIONAL_BASIS,
                'version': 0,
                'updated_at': None,
                **saved.get(app.app_id, {}),
            }
            for app in self.registry
        ]

    def save(self, application_id: str, buy_notional: str, expected_version: int):
        if application_id not in {app.app_id for app in self.registry}:
            raise ValueError('Unknown live application.')
        if type(expected_version) is not int or expected_version < 0:
            raise ValueError('Invalid configuration version.')
        amount = validate_buy_notional(buy_notional)
        with self.store.connection(True) as connection:
            previous = connection.execute(
                'SELECT version FROM tracker_settings WHERE application_id=?',
                (application_id,),
            ).fetchone()
            version = previous['version'] if previous else 0
            if version != expected_version:
                raise ConcurrencyConflict(
                    'This configuration changed in another tab. Reload to review it before saving.'
                )
            updated_at = self.store.clock().isoformat()
            if previous:
                connection.execute(
                    '''UPDATE tracker_settings SET buy_notional=?, version=?, updated_at=?
                       WHERE application_id=?''',
                    (amount, version + 1, updated_at, application_id),
                )
            else:
                connection.execute(
                    '''INSERT INTO tracker_settings
                       (application_id,buy_notional,currency,notional_basis,version,updated_at)
                       VALUES(?,?,?,?,?,?)''',
                    (application_id, amount, CURRENCY, NOTIONAL_BASIS, 1, updated_at),
                )
        return {
            'application_id': application_id,
            'buy_notional': amount,
            'currency': CURRENCY,
            'notional_basis': NOTIONAL_BASIS,
            'version': version + 1,
            'updated_at': updated_at,
        }


def _decimal_total(amount: str, count: int) -> str:
    value = Decimal(amount)
    with localcontext() as context:
        context.prec = max(28, len(value.as_tuple().digits) + len(str(count)) + 5)
        return str(value * count)


def _valid_date(value):
    if not isinstance(value, str):
        return None
    try:
        return date.fromisoformat(value).isoformat()
    except ValueError:
        return None


def _local_instant(value: str, clock: datetime) -> str:
    """Interpret an entered wall time in Kuala Lumpur and preserve its precision."""
    if not isinstance(value, str) or not LOCAL_DATETIME.fullmatch(value):
        raise ValueError('Enter an actual date and time in Asia/Kuala_Lumpur.')
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError as exc:
        raise ValueError('Enter a valid actual date and time.') from exc
    if parsed.tzinfo is not None:
        raise ValueError('Enter the displayed Asia/Kuala_Lumpur local date and time.')
    instant = parsed.replace(tzinfo=KUALA_LUMPUR).astimezone(timezone.utc)
    if instant > clock.astimezone(timezone.utc):
        raise ValueError('Actual action time cannot be in the future.')
    return _iso_at_precision(instant, value.split('T')[1])


def _iso_at_precision(value: datetime, entered_time: str) -> str:
    entered_time = entered_time.split('+', 1)[0]
    if '.' in entered_time:
        digits = len(entered_time.split('.', 1)[1])
        if not 1 <= digits <= 6:
            raise ValueError('Time supports at most microsecond precision.')
        complete = value.isoformat(timespec='microseconds')
        before, tail = complete.split('.', 1)
        return before + '.' + tail[:digits] + tail[6:]
    return value.isoformat(timespec='seconds' if len(entered_time) >= 8 else 'minutes')


def _due_parts(local_date: str | None, local_time: str | None):
    if not local_date and not local_time:
        return None, None
    if not isinstance(local_date, str) or _valid_date(local_date) != local_date:
        raise ValueError('Enter a valid due date before a due time.')
    if not local_time:
        return local_date, None
    if not isinstance(local_time, str) or not LOCAL_TIME.fullmatch(local_time):
        raise ValueError('Enter a valid due time.')
    try:
        local = datetime.fromisoformat(f'{local_date}T{local_time}')
    except ValueError as exc:
        raise ValueError('Enter a valid due time.') from exc
    if local.tzinfo is not None:
        raise ValueError('Enter a Kuala Lumpur local due time.')
    utc = local.replace(tzinfo=KUALA_LUMPUR).astimezone(timezone.utc)
    full = _iso_at_precision(utc, local_time).split('T', 1)[1]
    return utc.date().isoformat(), full


def _due_display(day, clock_time):
    if not clock_time:
        return {'label': day or 'Date unspecified', 'local_date': day or '', 'local_time': ''}
    utc = datetime.fromisoformat(f'{day}T{clock_time}')
    if utc.tzinfo is None:
        utc = utc.replace(tzinfo=timezone.utc)
    local = utc.astimezone(KUALA_LUMPUR)
    local_iso = _iso_at_precision(local, clock_time)
    return {'label': local_iso.replace('T', ' ') + ' MYT',
            'local_date': local.date().isoformat(),
            'local_time': local_iso.split('T')[1].split('+')[0]}


def _actual_display(value):
    utc = datetime.fromisoformat(value)
    if utc.tzinfo is None:
        utc = utc.replace(tzinfo=timezone.utc)
    local = utc.astimezone(KUALA_LUMPUR)
    local_iso = _iso_at_precision(local, value.split('T')[1])
    return {'label': local_iso.replace('T', ' ') + ' MYT',
            'local_input': local_iso.split('+')[0]}


class TrackerFlow:
    def __init__(self, store, registry, jobs, historical):
        self.store = store
        self.registry = {app.app_id: app for app in registry}
        self.jobs = jobs
        self.historical = historical

    def _research(self, app_id, shortlist, identity):
        source = shortlist.source_artifact
        provenance = {
            'publication_version': shortlist.shortlist_version,
            'source_sha256': source.artifact_sha256,
            'generated_at': source.generated_at.isoformat(),
            'artifact_schema_version': source.artifact_schema_version,
            'methodology_version': shortlist.methodology_version,
            'metric_definition_version': METRIC_DEFINITION_VERSION,
            'statistical_unit': ('closed candidate trade' if app_id == 'crash-twap'
                                 else 'closed selected research trade'),
        }
        try:
            batch = self.historical.metrics_for_manifest(app_id, shortlist)
            metric = next(item for item in batch['metrics'] if item['parameter'] == identity)
            provenance.update({key: value for key, value in batch['provenance'].items()
                               if key in {'artifact_source', 'source_timeframe', 'recorded_cutoff',
                                          'source', 'return_mode', 'availability', 'error'}})
            return {'metric': metric, 'provenance': provenance}
        except (OSError, ValueError, RuntimeError, KeyError, StopIteration) as exc:
            return {'metric': {'availability': 'unavailable', 'completed_count': None,
                               'median_return_pct': None, 'average_return_pct': None,
                               'minimum_return_pct': None, 'error': str(exc)[:500]},
                    'provenance': {**provenance, 'availability': 'unavailable',
                                   'error': str(exc)[:500]}}

    def preview(self, app_id, job_id, parameter, event_id=None):
        if app_id not in self.registry:
            raise ValueError('Unknown live application.')
        if not isinstance(parameter, dict):
            raise ValueError('Complete parameter identity is required.')
        identity = IDENTITIES[app_id].model_validate(parameter)
        job = self.jobs[app_id].job(job_id)
        snapshot = self.jobs[app_id].snapshot_for_job(job_id)
        if snapshot.request.app_id != app_id or snapshot.run_id != job.snapshot_run_id:
            raise ValueError('Selected source job and snapshot differ.')
        result = next((item for item in snapshot.results if item.parameter == identity), None)
        if result is None:
            raise ValueError('Selected parameter is absent from this stored snapshot.')
        event = None
        if app_id == 'crash-twap':
            if event_id is not None:
                event = next((item for item in result.events if item.event_id == event_id), None)
                if event is None:
                    raise ValueError('Selected event is absent from this exact parameter result.')
        elif event_id is not None:
            raise ValueError('This application has no basket event identity.')

        identity_json = identity.model_dump(mode='json')
        with self.store.connection() as connection:
            row = connection.execute('SELECT * FROM tracker_settings WHERE application_id=?',
                                     (app_id,)).fetchone()
        setting = dict(row) if row else None
        amount = setting['buy_notional'] if setting else None
        market = ('spot' if app_id == 'low-volatility'
                  and snapshot.methodology_version == LOW_VOLATILITY_SPOT_METHODOLOGY_VERSION
                  else MARKETS[app_id])
        instruments = []
        steps = []
        if event is not None:
            for candidate in event.candidates:
                dates = [day.isoformat() for day in candidate.scheduled_slices]
                instruments.append({'symbol': candidate.altcoin_symbol, 'market_type': market,
                                    'quote_currency': CURRENCY, 'stage': candidate.stage,
                                    'coverage': candidate.coverage, 'scheduled_buy_dates': dates,
                                    'recommended_buy_total': _decimal_total(amount, len(dates)) if amount else None})
                index = len(instruments) - 1
                for day in dates:
                    steps.append({'instrument_index': index, 'type': 'buy',
                                  'instruction': f'Scheduled open buy of {candidate.altcoin_symbol}.',
                                  'due_date': day, 'due_time': None,
                                  'recommended_notional': amount, 'currency': CURRENCY if amount else None})
                steps.append({'instrument_index': index, 'type': 'review',
                              'instruction': f'Review {candidate.altcoin_symbol} at the research forward date; this is not an automatic sell.',
                              'due_date': candidate.expected_exit_date.isoformat(), 'due_time': None,
                              'recommended_notional': None, 'currency': None})
        elif app_id != 'crash-twap' and result.state == 'BUY':
            symbol = identity.symbol
            instruments.append({'symbol': symbol, 'market_type': market,
                                'quote_currency': CURRENCY, 'stage': 'proposed',
                                'coverage': 'stored result', 'scheduled_buy_dates': [None],
                                'recommended_buy_total': amount})
            steps.append({'instrument_index': 0, 'type': 'buy',
                          'instruction': f'One proposed buy of {symbol}; execution date was not provided.',
                          'due_date': None, 'due_time': None,
                          'recommended_notional': amount, 'currency': CURRENCY if amount else None})
            forward = _valid_date(result.evidence.get('expected_exit_date'))
            if forward:
                steps.append({'instrument_index': 0, 'type': 'review',
                              'instruction': f'Review {symbol} at the research forward date; this is not an automatic sell.',
                              'due_date': forward, 'due_time': None,
                              'recommended_notional': None, 'currency': None})
        buy_count = sum(step['type'] == 'buy' for step in steps)
        if buy_count and amount is None:
            # Preview remains readable; only creation is blocked until configured.
            sizing_status = 'configuration_required'
        else:
            sizing_status = 'ready'
        source = {
            'application_id': app_id, 'application_name': self.registry[app_id].display_label,
            'market_type': market, 'market_symbol': (result.benchmark_symbol if app_id == 'crash-twap'
                                                     else identity.symbol),
            'job_id': job_id, 'run_id': snapshot.run_id,
            'shortlist_version': snapshot.shortlist.shortlist_version,
            'shortlist_created_at': snapshot.shortlist.created_at.isoformat(),
            'source_artifact': snapshot.shortlist.source_artifact.model_dump(mode='json'),
            'methodology_version': snapshot.methodology_version,
            'calculated_at': snapshot.calculated_at.isoformat(),
            'completion_status': snapshot.completion_status,
            'event_id': event_id,
        }
        if app_id == 'crash-twap':
            source['decision_policy'] = snapshot.shortlist.decision_policy.model_dump(mode='json')
            source['replay_start_date'] = snapshot.shortlist.replay_start_date.isoformat()
        preview = {
            'snapshot_schema_version': SNAPSHOT_SCHEMA_VERSION,
            'source': source,
            'parameter': identity_json,
            'result': result.model_dump(mode='json'),
            'event': event.model_dump(mode='json') if event else None,
            'configuration': ({'buy_notional': amount, 'currency': setting['currency'],
                               'notional_basis': setting['notional_basis'],
                               'version': setting['version'], 'updated_at': setting['updated_at']}
                              if setting else None),
            'instruments': instruments, 'steps': steps,
            'scheduled_buy_count': buy_count,
            'recommended_total': _decimal_total(amount, buy_count) if amount and buy_count else None,
            'sizing_status': sizing_status,
            'historical': self._research(app_id, snapshot.shortlist, identity_json),
        }
        preview['default_title'] = (f"{source['application_name']} · {source['market_symbol']}"
                                    + (f" · {event.crash_trigger_date}" if event else ''))
        preview['preview_digest'] = hashlib.sha256(json.dumps(
            preview, sort_keys=True, ensure_ascii=False, separators=(',', ':'),
            allow_nan=False).encode('utf-8')).hexdigest()
        return preview

    def create(self, app_id, job_id, parameter, event_id, configuration_version,
               preview_digest, title='', notes=''):
        if not isinstance(title, str) or len(title) > 200 or not isinstance(notes, str) or len(notes) > 4000:
            raise ValueError('Title or notes exceed the allowed length.')
        if type(configuration_version) is not int or configuration_version < 0:
            raise ValueError('Invalid preview configuration version.')
        if not isinstance(preview_digest, str) or len(preview_digest) != 64:
            raise ValueError('Invalid preview token.')
        preview = self.preview(app_id, job_id, parameter, event_id)
        actual_version = preview['configuration']['version'] if preview['configuration'] else 0
        if actual_version != configuration_version or preview['preview_digest'] != preview_digest:
            raise PreviewChanged(preview)
        if preview['sizing_status'] != 'ready':
            raise ValueError('Configure this application’s buy notional before saving recommended buys.')
        saved_title = title.strip() or preview['default_title']
        if not saved_title:
            raise ValueError('Title is required.')
        record_id = uuid4().hex
        at = self.store.clock().isoformat()
        frozen = {key: value for key, value in preview.items()
                  if key not in {'preview_digest', 'default_title', 'sizing_status'}}
        frozen['captured_at'] = at
        config = preview['configuration']
        with self.store.connection(True) as connection:
            current = connection.execute('SELECT version,buy_notional FROM tracker_settings WHERE application_id=?',
                                         (app_id,)).fetchone()
            if ((current['version'] if current else 0) != actual_version or
                    (current['buy_notional'] if current else None) != (config['buy_notional'] if config else None)):
                raise ConcurrencyConflict('Configuration changed while saving; open a fresh preview.')
            connection.execute(
                '''INSERT INTO tracked_events
                   (id,application_id,title,status,snapshot_json,snapshot_schema_version,
                    buy_notional,currency,notional_basis,settings_version,source_job_id,
                    source_run_id,parameter_identity_json,event_identity_json,main_notes,
                    created_at,updated_at)
                   VALUES(?,?,?,'active',?,?,?,?,?,?,?,?,?,?,?,?,?)''',
                (record_id, app_id, saved_title, json.dumps(frozen, ensure_ascii=False, allow_nan=False),
                 SNAPSHOT_SCHEMA_VERSION, config['buy_notional'] if config else None,
                 config['currency'] if config else None,
                 config['notional_basis'] if config else None,
                 config['version'] if config else None, job_id, preview['source']['run_id'],
                 json.dumps(preview['parameter'], ensure_ascii=False, allow_nan=False),
                 json.dumps({'event_id': event_id}) if event_id else None,
                 notes.strip(), at, at),
            )
            instrument_ids = []
            for order, instrument in enumerate(preview['instruments']):
                instrument_id = uuid4().hex
                instrument_ids.append(instrument_id)
                connection.execute(
                    '''INSERT INTO tracked_instruments
                       (id,event_id,symbol,market_type,quote_currency,recommended_buy_total,display_order)
                       VALUES(?,?,?,?,?,?,?)''',
                    (instrument_id, record_id, instrument['symbol'], instrument['market_type'],
                     instrument['quote_currency'], instrument['recommended_buy_total'], order),
                )
            for step in preview['steps']:
                connection.execute(
                    '''INSERT INTO tracked_steps
                       (id,event_id,instrument_id,type,instruction,due_date,due_time,
                        recommended_notional,currency,status,created_at,updated_at)
                       VALUES(?,?,?,?,?,?,?,?,?,'pending',?,?)''',
                    (uuid4().hex, record_id, instrument_ids[step['instrument_index']],
                     step['type'], step['instruction'], step['due_date'], step['due_time'],
                     step['recommended_notional'], step['currency'], at, at),
                )
        return {'record_id': record_id, 'href': f'/live/track/{record_id}'}

    def list_records(self, page=1, page_size=20):
        with self.store.connection() as connection:
            total = connection.execute('SELECT count(*) FROM tracked_events').fetchone()[0]
            pages = max(1, math.ceil(total / page_size))
            page = min(page, pages)
            rows = [dict(row) for row in connection.execute(
                '''SELECT id,application_id,title,status,created_at,updated_at,completed_at
                   FROM tracked_events ORDER BY created_at DESC,rowid DESC LIMIT ? OFFSET ?''',
                (page_size, (page - 1) * page_size),
            )]
        return {'rows': rows, 'total': total, 'page': page, 'pages': pages}

    def record(self, record_id):
        with self.store.connection() as connection:
            connection.execute('BEGIN')  # Export and detail read one consistent record state.
            row = connection.execute('SELECT * FROM tracked_events WHERE id=?', (record_id,)).fetchone()
            if row is None:
                return None
            instruments = [dict(item) for item in connection.execute(
                'SELECT * FROM tracked_instruments WHERE event_id=? ORDER BY display_order', (record_id,))]
            steps = [dict(item) for item in connection.execute(
                '''SELECT * FROM tracked_steps WHERE event_id=?
                   ORDER BY CASE WHEN due_date IS NULL THEN 1 ELSE 0 END,due_date,due_time,rowid''',
                (record_id,))]
            actions = [dict(item) for item in connection.execute(
                '''SELECT * FROM tracked_actions WHERE event_id=? ORDER BY actual_at DESC,rowid DESC''',
                (record_id,))]
        result = dict(row)
        result['snapshot'] = json.loads(result.pop('snapshot_json'))
        buy_totals = {item['id']: Decimal(0) for item in instruments}
        sell_totals = {item['id']: Decimal(0) for item in instruments}
        symbols = {item['id']: item['symbol'] for item in instruments}
        for action in actions:
            action['instrument_symbol'] = symbols.get(action['instrument_id'])
            action['actual_display'] = _actual_display(action['actual_at'])
            if action['type'] in {'buy', 'sell'}:
                target = buy_totals if action['type'] == 'buy' else sell_totals
                target[action['instrument_id']] += Decimal(action['actual_notional'])
        for instrument in instruments:
            instrument['actual_buy_total'] = str(buy_totals[instrument['id']]) if buy_totals[instrument['id']] else None
            instrument['actual_sell_total'] = str(sell_totals[instrument['id']]) if sell_totals[instrument['id']] else None
        for step in steps:
            step['instrument_symbol'] = symbols.get(step['instrument_id'])
            step['due_display'] = _due_display(step['due_date'], step['due_time'])
        result['instruments'] = instruments
        result['steps'] = steps
        result['actions'] = actions
        result['actual_buy_total'] = str(sum(buy_totals.values())) if any(buy_totals.values()) else None
        result['actual_sell_total'] = str(sum(sell_totals.values())) if any(sell_totals.values()) else None
        return result


class TrackerOverview:
    """One card per saved event, with pending-step due state and batched totals."""

    _pending_cte = '''WITH pending AS (
        SELECT s.event_id,s.id,s.instrument_id,s.type,s.instruction,s.due_date,s.due_time,
               s.rowid AS source_order,
               CASE WHEN s.due_time IS NULL THEN s.due_date
                    ELSE date(s.due_date || 'T' || s.due_time, '+8 hours') END AS local_date,
               -- Canonical UTC key keeps minute, second, and fractional precision comparable.
               CASE WHEN s.due_time IS NOT NULL THEN
                    s.due_date || 'T' || substr(s.due_time,1,5) || ':' ||
                    CASE WHEN substr(s.due_time,6,1)=':' THEN substr(s.due_time,7,2) ELSE '00' END || '.' ||
                    CASE WHEN substr(s.due_time,9,1)='.' THEN
                        substr(substr(s.due_time,10,CASE WHEN instr(s.due_time,'+')>0
                            THEN instr(s.due_time,'+')-10 ELSE 6 END) || '000000',1,6)
                    ELSE '000000' END END AS utc_due
        FROM tracked_steps s WHERE s.status='pending'
    ), ranked AS (
        SELECT p.*,row_number() OVER (PARTITION BY p.event_id ORDER BY
            CASE WHEN (p.due_time IS NULL AND p.local_date < ?) OR
                      (p.due_time IS NOT NULL AND p.utc_due < ?) THEN 0
                 WHEN p.local_date IS NOT NULL THEN 1 ELSE 2 END,
            p.local_date,p.due_time IS NOT NULL,p.utc_due,p.source_order) AS due_rank
        FROM pending p
    ), progress AS (
        SELECT event_id,count(*) AS total_steps,
               sum(status='done') AS done_steps,sum(status='skipped') AS skipped_steps,
               sum(status='pending') AS pending_steps
        FROM tracked_steps GROUP BY event_id
    ), members AS (
        SELECT event_id,count(*) AS instrument_count,min(symbol) AS single_symbol
        FROM tracked_instruments GROUP BY event_id
    )'''

    def __init__(self, store, registry):
        self.store = store
        self.apps = {app.app_id: app.display_label for app in registry}

    def page(self, *, status='active', application_id='', search='', due='all',
             page=1, page_size=20):
        if status not in {'active', 'completed', 'all'}:
            raise ValueError('Choose Active, Completed, or All.')
        if application_id and application_id not in self.apps:
            raise ValueError('Unknown live application.')
        if due not in {'all', 'today', 'overdue', 'unscheduled'}:
            raise ValueError('Unknown due filter.')
        if type(page) is not int or page < 1 or not 1 <= page_size <= 50:
            raise ValueError('Invalid tracker page.')
        search = search.strip()
        if len(search) > 100:
            raise ValueError('Search cannot exceed 100 characters.')
        now = self.store.clock().astimezone(timezone.utc)
        today = now.astimezone(KUALA_LUMPUR).date().isoformat()
        utc_now = now.strftime('%Y-%m-%dT%H:%M:%S.%f')

        conditions, args = [], []
        if status != 'all':
            conditions.append('e.status=?')
            args.append(status)
        if application_id:
            conditions.append('e.application_id=?')
            args.append(application_id)
        if search:
            conditions.append('''(instr(lower(e.title),lower(?))>0 OR EXISTS (
                SELECT 1 FROM tracked_instruments si WHERE si.event_id=e.id
                AND instr(lower(si.symbol),lower(?))>0))''')
            args.extend((search, search))
        if due != 'all':
            conditions.append("e.status='active'")
            if due == 'unscheduled':
                conditions.append('NOT EXISTS (SELECT 1 FROM pending u WHERE u.event_id=e.id AND u.local_date IS NOT NULL)')
            elif due == 'overdue':
                conditions.append('''EXISTS (SELECT 1 FROM pending u WHERE u.event_id=e.id AND
                    ((u.due_time IS NULL AND u.local_date < ?) OR
                     (u.due_time IS NOT NULL AND u.utc_due < ?)))''')
                args.extend((today, utc_now))
            else:
                conditions.append('''EXISTS (SELECT 1 FROM pending u WHERE u.event_id=e.id AND
                    u.local_date=? AND (u.due_time IS NULL OR u.utc_due >= ?))''')
                args.extend((today, utc_now))
        where = ' WHERE ' + ' AND '.join(conditions) if conditions else ''
        base = ''' FROM tracked_events e
            LEFT JOIN ranked n ON n.event_id=e.id AND n.due_rank=1
            LEFT JOIN tracked_instruments ni ON ni.id=n.instrument_id
            LEFT JOIN progress p ON p.event_id=e.id
            LEFT JOIN members m ON m.event_id=e.id''' + where
        select = '''SELECT e.id,e.application_id,e.title,e.status,e.main_notes,e.created_at,
            e.completed_at,e.edit_version,json_extract(e.snapshot_json,'$.recommended_total') AS recommended_total,
            json_extract(e.snapshot_json,'$.event.crash_trigger_date') AS crash_trigger_date,
            coalesce(m.instrument_count,0) AS instrument_count,m.single_symbol,
            coalesce(p.total_steps,0) AS total_steps,coalesce(p.done_steps,0) AS done_steps,
            coalesce(p.skipped_steps,0) AS skipped_steps,coalesce(p.pending_steps,0) AS pending_steps,
            n.id AS next_step_id,n.type AS next_type,n.instruction AS next_instruction,
            n.due_date AS next_due_date,n.due_time AS next_due_time,
            n.local_date AS next_local_date,n.utc_due AS next_utc_due,
            ni.symbol AS next_symbol,
            CASE WHEN e.status='completed' THEN 3
                 WHEN n.id IS NULL OR n.local_date IS NULL THEN 2
                 WHEN n.due_time IS NULL AND n.local_date < ? THEN 0
                 WHEN n.due_time IS NOT NULL AND n.utc_due < ? THEN 0
                 ELSE 1 END AS due_priority'''
        with self.store.connection() as connection:
            connection.execute('BEGIN')  # Keep cards, actual totals, and counts on one read snapshot.
            total = connection.execute(self._pending_cte + ' SELECT count(*)' + base,
                                       [today, utc_now, *args]).fetchone()[0]
            pages = max(1, math.ceil(total / page_size))
            page = min(page, pages)
            rows = [dict(row) for row in connection.execute(
                self._pending_cte + ' ' + select + base +
                ''' ORDER BY due_priority,n.local_date,n.utc_due,
                    CASE WHEN e.status='completed' THEN e.completed_at END DESC,
                    e.created_at DESC,e.id DESC LIMIT ? OFFSET ?''',
                [today, utc_now, today, utc_now, *args, page_size, (page - 1) * page_size],
            )]
            totals = {}
            if rows:
                ids = [row['id'] for row in rows]
                placeholders = ','.join('?' for _ in ids)
                for action in connection.execute(
                    f'''SELECT event_id,actual_notional FROM tracked_actions
                        WHERE type='buy' AND event_id IN ({placeholders})''', ids,
                ):
                    totals[action['event_id']] = totals.get(action['event_id'], Decimal(0)) + Decimal(action['actual_notional'])
            summary = connection.execute(self._pending_cte + '''
                SELECT
                  (SELECT count(*) FROM tracked_events WHERE status='active') AS active_events,
                  (SELECT count(*) FROM tracked_events e WHERE e.status='active' AND
                    NOT EXISTS (SELECT 1 FROM pending p WHERE p.event_id=e.id AND p.local_date IS NOT NULL)) AS unscheduled_events,
                  (SELECT count(*) FROM pending p JOIN tracked_events e ON e.id=p.event_id
                    WHERE e.status='active' AND p.local_date=? AND
                    (p.due_time IS NULL OR p.utc_due>=?)) AS due_today_steps,
                  (SELECT count(*) FROM pending p JOIN tracked_events e ON e.id=p.event_id
                    WHERE e.status='active' AND ((p.due_time IS NULL AND p.local_date<?)
                    OR (p.due_time IS NOT NULL AND p.utc_due<?))) AS overdue_steps''',
                (today, utc_now, today, utc_now, today, utc_now)).fetchone()

        for row in rows:
            row['application_name'] = self.apps.get(row['application_id'], row['application_id'])
            row['tracked_date'] = datetime.fromisoformat(row['created_at']).astimezone(KUALA_LUMPUR).date().isoformat()
            row['actual_buy_total'] = str(totals[row['id']]) if row['id'] in totals else None
            row['notes_preview'] = ' '.join(row['main_notes'].split())[:160]
            if len(' '.join(row['main_notes'].split())) > 160:
                row['notes_preview'] += '…'
            if row['next_step_id']:
                row['next_due_label'] = _due_display(row['next_due_date'], row['next_due_time'])['label']
                row['due_state'] = ('completed' if row['status'] == 'completed' else
                                    'overdue' if row['due_priority'] == 0 else
                                    'undated' if row['next_local_date'] is None else
                                    'today' if row['next_local_date'] == today else 'upcoming')
            else:
                row['next_due_label'] = None
                row['due_state'] = 'no_pending'
        return {'rows': rows, 'total': total, 'page': page, 'pages': pages,
                'summary': dict(summary), 'today': today,
                'filters': {'status': status, 'application_id': application_id,
                            'search': search, 'due': due}}


class TrackerEditor:
    """Manual edits only. Frozen capture fields are never included in UPDATEs."""

    def __init__(self, store, registry):
        self.store = store
        self.apps = {app.app_id for app in registry}

    def _event(self, connection, record_id, expected_version):
        row = connection.execute('SELECT edit_version FROM tracked_events WHERE id=?',
                                 (record_id,)).fetchone()
        if row is None:
            raise ValueError('Tracked record was not found.')
        if type(expected_version) is not int or row['edit_version'] != expected_version:
            raise ConcurrencyConflict('This record changed in another tab. Reload before saving edits.')
        return row

    def _bump(self, connection, record_id, expected_version):
        connection.execute('UPDATE tracked_events SET edit_version=?,updated_at=? WHERE id=?',
                           (expected_version + 1, self.store.clock().isoformat(), record_id))
        return {'edit_version': expected_version + 1}

    def set_status(self, record_id, expected_version, status):
        if status not in {'active', 'completed'}:
            raise ValueError('Choose Active or Completed.')
        with self.store.connection(True) as connection:
            self._event(connection, record_id, expected_version)
            current = connection.execute(
                'SELECT status FROM tracked_events WHERE id=?', (record_id,)
            ).fetchone()['status']
            if current == status:
                raise ValueError('This record is already ' + status + '.')
            completed_at = self.store.clock().isoformat() if status == 'completed' else None
            connection.execute(
                'UPDATE tracked_events SET status=?,completed_at=? WHERE id=?',
                (status, completed_at, record_id),
            )
            return {**self._bump(connection, record_id, expected_version),
                    'status': status, 'completed_at': completed_at}

    def _instrument(self, connection, record_id, instrument_id, required=False):
        if not instrument_id:
            if required:
                raise ValueError('Select an instrument for a buy or sell action.')
            return None
        row = connection.execute('SELECT id FROM tracked_instruments WHERE event_id=? AND id=?',
                                 (record_id, instrument_id)).fetchone()
        if row is None:
            raise ValueError('Selected instrument does not belong to this record.')
        return row['id']

    def _step(self, connection, record_id, step_id, kind, instrument_id):
        if not step_id:
            return None
        row = connection.execute('SELECT id,type,instrument_id FROM tracked_steps WHERE event_id=? AND id=?',
                                 (record_id, step_id)).fetchone()
        if row is None:
            raise ValueError('Selected planned action does not belong to this record.')
        if row['type'] != kind or row['instrument_id'] != instrument_id:
            raise ValueError('Selected planned action must match the action type and instrument.')
        return row['id']

    def update_event(self, record_id, expected_version, title, notes):
        if not isinstance(title, str) or not title.strip() or len(title) > 200:
            raise ValueError('Enter a title of at most 200 characters.')
        if not isinstance(notes, str) or len(notes) > 4000:
            raise ValueError('Main notes cannot exceed 4,000 characters.')
        with self.store.connection(True) as connection:
            self._event(connection, record_id, expected_version)
            connection.execute('UPDATE tracked_events SET title=?,main_notes=? WHERE id=?',
                               (title.strip(), notes.strip(), record_id))
            return self._bump(connection, record_id, expected_version)

    def _step_fields(self, connection, record_id, body):
        kind = body['type']
        if kind not in {'buy', 'sell', 'review'}:
            raise ValueError('Choose buy, sell/exit, or review.')
        instrument_id = self._instrument(connection, record_id, body.get('instrument_id'),
                                         required=kind != 'review')
        instruction = body['instruction']
        notes = body.get('notes', '')
        if not isinstance(instruction, str) or not instruction.strip() or len(instruction) > 1000:
            raise ValueError('Enter an instruction of at most 1,000 characters.')
        if not isinstance(notes, str) or len(notes) > 4000:
            raise ValueError('Step notes cannot exceed 4,000 characters.')
        due_date, due_time = _due_parts(body.get('due_date'), body.get('due_time'))
        raw_amount = body.get('recommended_notional')
        if kind == 'review' and raw_amount not in (None, ''):
            raise ValueError('Review steps have no recommended notional.')
        amount = validate_buy_notional(raw_amount) if raw_amount not in (None, '') else None
        status = body.get('status', 'pending')
        if status not in {'pending', 'done', 'skipped'}:
            raise ValueError('Choose pending, done, or skipped.')
        completed_at = self.store.clock().isoformat() if status != 'pending' else None
        return (instrument_id, kind, instruction.strip(), due_date, due_time,
                amount, CURRENCY if amount else None, status, notes.strip(), completed_at)

    def save_step(self, record_id, expected_version, body, step_id=None):
        with self.store.connection(True) as connection:
            self._event(connection, record_id, expected_version)
            fields = self._step_fields(connection, record_id, body)
            at = self.store.clock().isoformat()
            if step_id:
                previous = connection.execute('SELECT status,completed_at FROM tracked_steps WHERE id=? AND event_id=?',
                                              (step_id, record_id)).fetchone()
                if previous is None:
                    raise ValueError('Planned action was not found in this record.')
                completed_at = (previous['completed_at'] if previous['status'] == fields[7]
                                else fields[9])
                connection.execute('''UPDATE tracked_steps SET
                    instrument_id=?,type=?,instruction=?,due_date=?,due_time=?,
                    recommended_notional=?,currency=?,status=?,notes=?,completed_at=?,updated_at=?
                    WHERE id=? AND event_id=?''',
                    (*fields[:9], completed_at, at, step_id, record_id))
            else:
                step_id = uuid4().hex
                connection.execute('''INSERT INTO tracked_steps
                    (id,event_id,instrument_id,type,instruction,due_date,due_time,
                     recommended_notional,currency,status,notes,completed_at,created_at,updated_at)
                    VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)''',
                    (step_id, record_id, *fields, at, at))
            return {**self._bump(connection, record_id, expected_version), 'step_id': step_id}

    def _action_fields(self, connection, record_id, kind, raw, actual_at, remarks):
        if kind not in {'buy', 'sell', 'review'}:
            raise ValueError('Choose buy, sell/exit, or review.')
        instrument_id = self._instrument(connection, record_id, raw.get('instrument_id'),
                                         required=kind != 'review')
        step_id = self._step(connection, record_id, raw.get('step_id'), kind, instrument_id)
        if not isinstance(remarks, str) or len(remarks) > 4000:
            raise ValueError('Remarks cannot exceed 4,000 characters.')
        amount = raw.get('actual_notional')
        if kind == 'review':
            if amount not in (None, ''):
                raise ValueError('Reviews have no actual notional.')
            amount = None
        else:
            amount = validate_buy_notional(amount)
        return (instrument_id, step_id, kind, amount, CURRENCY if amount else None,
                actual_at, remarks.strip())

    def add_actions(self, record_id, expected_version, kind, actual_local,
                    remarks, entries, mark_step_done=False):
        if not isinstance(entries, list) or not entries or len(entries) > 200:
            raise ValueError('Enter at least one action, up to 200 instrument rows.')
        if type(mark_step_done) is not bool:
            raise ValueError('Invalid step completion option.')
        at = self.store.clock().isoformat()
        actual_at = _local_instant(actual_local, self.store.clock())
        with self.store.connection(True) as connection:
            self._event(connection, record_id, expected_version)
            created = []
            completed_steps = 0
            for entry in entries:
                if not isinstance(entry, dict):
                    raise ValueError('Invalid action row.')
                if kind != 'review' and entry.get('actual_notional') in (None, ''):
                    continue
                fields = self._action_fields(connection, record_id, kind, entry,
                                             actual_at, remarks)
                action_id = uuid4().hex
                connection.execute('''INSERT INTO tracked_actions
                    (id,event_id,instrument_id,step_id,type,actual_notional,currency,
                     actual_at,remarks,recorded_at,updated_at)
                    VALUES(?,?,?,?,?,?,?,?,?,?,?)''',
                    (action_id, record_id, *fields, at, at))
                created.append(action_id)
                if mark_step_done and fields[1]:
                    connection.execute('''UPDATE tracked_steps SET
                        completed_at=CASE WHEN status='done' THEN completed_at ELSE ? END,
                        status='done',updated_at=? WHERE id=? AND event_id=?''',
                        (at, at, fields[1], record_id))
                    completed_steps += 1
            if not created:
                raise ValueError('Enter a positive actual amount for at least one instrument.')
            if mark_step_done and not completed_steps:
                raise ValueError('Select a related planned step to mark done.')
            return {**self._bump(connection, record_id, expected_version), 'action_ids': created}

    def correct_action(self, record_id, action_id, expected_version, kind,
                       actual_local, instrument_id, step_id, amount, remarks,
                       mark_step_done=False):
        actual_at = _local_instant(actual_local, self.store.clock())
        at = self.store.clock().isoformat()
        if type(mark_step_done) is not bool:
            raise ValueError('Invalid step completion option.')
        with self.store.connection(True) as connection:
            self._event(connection, record_id, expected_version)
            previous = connection.execute('SELECT id FROM tracked_actions WHERE event_id=? AND id=?',
                                          (record_id, action_id)).fetchone()
            if previous is None:
                raise ValueError('Recorded action was not found in this record.')
            fields = self._action_fields(connection, record_id, kind, {
                'instrument_id': instrument_id, 'step_id': step_id,
                'actual_notional': amount}, actual_at, remarks)
            connection.execute('''UPDATE tracked_actions SET instrument_id=?,step_id=?,type=?,
                actual_notional=?,currency=?,actual_at=?,remarks=?,updated_at=?
                WHERE event_id=? AND id=?''', (*fields, at, record_id, action_id))
            if mark_step_done and fields[1]:
                connection.execute('''UPDATE tracked_steps SET
                    completed_at=CASE WHEN status='done' THEN completed_at ELSE ? END,
                    status='done',updated_at=? WHERE id=? AND event_id=?''',
                    (at, at, fields[1], record_id))
            elif mark_step_done:
                raise ValueError('Select a related planned step to mark done.')
            return self._bump(connection, record_id, expected_version)

    def history(self, page=1, from_date=None, to_date=None, application_id=None,
                instrument=None, action_type=None, page_size=25):
        if type(page) is not int or page < 1:
            raise ValueError('Invalid history page.')
        if from_date and _valid_date(from_date) != from_date:
            raise ValueError('Invalid start date.')
        if to_date and _valid_date(to_date) != to_date:
            raise ValueError('Invalid end date.')
        if from_date and to_date and from_date > to_date:
            raise ValueError('Start date must be on or before end date.')
        if application_id and application_id not in self.apps:
            raise ValueError('Unknown live application.')
        if action_type and action_type not in {'buy', 'sell', 'review'}:
            raise ValueError('Unknown action type.')
        if instrument and (len(instrument) > 40 or not instrument.isalnum()):
            raise ValueError('Invalid instrument filter.')
        conditions, args = [], []
        if from_date:
            try:
                start = datetime.combine(date.fromisoformat(from_date), datetime.min.time(),
                                         KUALA_LUMPUR).astimezone(timezone.utc)
            except OverflowError as exc:
                raise ValueError('Date range is outside supported bounds.') from exc
            conditions.append('a.actual_at >= ?')
            args.append(start.strftime('%Y-%m-%dT%H:%M'))
        if to_date and to_date != date.max.isoformat():
            try:
                end = datetime.combine(date.fromisoformat(to_date) + timedelta(days=1),
                                       datetime.min.time(), KUALA_LUMPUR).astimezone(timezone.utc)
            except OverflowError as exc:
                raise ValueError('Date range is outside supported bounds.') from exc
            conditions.append('a.actual_at < ?')
            args.append(end.strftime('%Y-%m-%dT%H:%M'))
        if application_id:
            conditions.append('e.application_id=?')
            args.append(application_id)
        if instrument:
            conditions.append('i.symbol=?')
            args.append(instrument.upper())
        if action_type:
            conditions.append('a.type=?')
            args.append(action_type)
        where = ' WHERE ' + ' AND '.join(conditions) if conditions else ''
        joins = ''' FROM tracked_actions a JOIN tracked_events e ON e.id=a.event_id
                   LEFT JOIN tracked_instruments i ON i.id=a.instrument_id'''
        with self.store.connection() as connection:
            connection.execute('BEGIN')  # Count and selected rows must describe the same history.
            total = connection.execute('SELECT count(*)' + joins + where, args).fetchone()[0]
            pages = max(1, math.ceil(total / page_size))
            page = min(page, pages)
            rows = [dict(row) for row in connection.execute('''SELECT a.id,a.event_id,a.actual_at,
                a.type,a.actual_notional,a.currency,a.remarks,e.title,e.application_id,
                i.symbol AS instrument_symbol''' + joins + where +
                ' ORDER BY a.actual_at DESC,a.rowid DESC LIMIT ? OFFSET ?',
                [*args, page_size, (page - 1) * page_size])]
        for row in rows:
            row['actual_display'] = _actual_display(row['actual_at'])
        return {'rows': rows, 'total': total, 'page': page, 'pages': pages}
