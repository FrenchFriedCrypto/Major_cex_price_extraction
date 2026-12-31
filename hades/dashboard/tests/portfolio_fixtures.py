"""Small saved-plan fixtures; no producer invocation or market data reads."""

from datetime import date, datetime, timedelta, timezone

from engine.crash_twap_identity import parameter_id
from engine.portfolio_models import APP_IDS, MARKETS, FIVE_MINUTE_APPS, PlanInput, Reference, SourceBinding


ASSETS = ('AAAUSDT', 'BBBUSDT', 'CCCUSDT', 'DDDUSDT')


class Clock:
    def __init__(self):
        self.at = datetime(2026, 12, 5, 0, 5, tzinfo=timezone.utc)

    def __call__(self):
        return self.at


def crash_parameter(count):
    body = dict(methodology_version='crash-twap-1', source_timeframe='1d',
                benchmark_symbol='BTCUSDT', crash_window_days=1, crash_threshold=-0.1,
                crash_day_volume_top_n=4, retest_window_days=7, post_signal_candidate_window_days=7,
                open_entry_delay_days=1, open_entry_split_days=count, retest_tolerance=0.05,
                breadth_threshold=0.5, forward_window_days=7, altcoins=list(ASSETS),
                exclude_symbols=[], allow_overlapping_events=False, fill_missing_prices=False,
                return_mode='simple', basket_notional=100.0, include_activation_date_in_open_entry=False)
    return dict(body, parameter_id=parameter_id(body))


def binding(root, app_id='crash-twap', symbol='AAAUSDT'):
    return SourceBinding(venue='Binance', market_type=MARKETS[app_id], symbol=symbol,
                         declared_root=str((root / 'candles' / MARKETS[app_id]).resolve()),
                         source_timeframe='5m' if app_id in FIVE_MINUTE_APPS else '1d',
                         mark_derivation='complete_5m_day_close' if app_id in FIVE_MINUTE_APPS else 'native_daily_close')


def baselines(root):
    return {app: dict(source=binding(root, app).model_dump(mode='json', exclude={'symbol'}),
                      parameters=[crash_parameter(i) for i in (1, 2, 3)] if app == 'crash-twap' else [],
                      manifest_id='test-publication' if app == 'crash-twap' else None)
            for app in APP_IDS}


def plan(root, *, count=2, symbol='AAAUSDT', occurrence='crash-2026-11-20'):
    buys = tuple(Reference(reference_date=date(2026, 11, 25) + timedelta(days=i), phase='open')
                 for i in range(count))
    return PlanInput(app_id='crash-twap', methodology_version='crash-twap-1',
                     parameter=crash_parameter(count), source_occurrence={'parent_crash_event_id': occurrence},
                     signal_reference_date=date(2026, 11, 24), source=binding(root, symbol=symbol),
                     buys=buys, exit=Reference(reference_date=buys[-1].reference_date + timedelta(days=7), phase='close'),
                     provenance={'manifest_id': 'test-publication', 'job_id': 'initial'})


def start(ledger, root):
    return ledger.initialize(datetime(2026, 11, 24, 12, 30, tzinfo=timezone.utc), baselines(root))
