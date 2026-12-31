"""Versioned simulation inputs and deterministic natural identities (C3/C5/C6)."""

from datetime import date, timedelta
from pathlib import Path
from typing import Literal

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, field_validator, model_validator

from core.study_catalog import STUDY_CATALOG
from .intraday_apps import INTRADAY_APPS, validate_app_parameter
from .contracts import digest
from .output_contracts import (
    CrashTwapParameterIdentity, DipParameterIdentity,
    LowVolatilityParameterIdentity, SpikeScopeParameterIdentity,
    LOW_VOLATILITY_SPOT_METHODOLOGY_VERSION,
    AppId,
)
from .portfolio_accounting import ACCOUNTING_VERSION, ALLOCATION_BASIS
from core.combined_twap_identity import APPS as COMBINED_APPS, Parameter, METHODOLOGY as COMBINED_METHODOLOGY
from .study_contracts import STUDY_APPS, STUDY_METHODS, StudyParameter, StudyCandidate

SIDE_APPS = (*COMBINED_APPS, *STUDY_APPS)
FIVE_MINUTE_APPS = tuple(app for app, study in STUDY_CATALOG.items() if study.timeframe == "5m")


IDENTITIES = {'spikescope': SpikeScopeParameterIdentity,
              'low-volatility': LowVolatilityParameterIdentity, **dict.fromkeys(INTRADAY_APPS, DipParameterIdentity),
              'crash-twap': CrashTwapParameterIdentity, **dict.fromkeys(COMBINED_APPS, Parameter),
              **dict.fromkeys(STUDY_APPS, StudyParameter)}
MARKETS = {'spikescope': 'perpetual', 'low-volatility': 'perpetual',
           **dict.fromkeys(INTRADAY_APPS, 'perpetual'), 'crash-twap': 'perpetual', **dict.fromkeys(SIDE_APPS, 'perpetual')}
APP_IDS = tuple(IDENTITIES)
STANDARD_APP_IDS = tuple(app for app in APP_IDS if app not in SIDE_APPS)
LEGACY_APP_IDS = tuple(app for app in STANDARD_APP_IDS if app not in INTRADAY_APPS or app == 'dip')

def combined_policy():
    return dict(policy_version='combined-paper.v1', accounting_version='c1.decimal.v2', allocation_usdt_per_asset_signal='100', currency='USDT', capital_model='unlimited', transaction_fee_rate='0.001', slippage='0', other_costs='0', market_model='simple_price_exposure', mark_rule_version='c2.daily-close.v1')


def side_policy(app):
    policy = combined_policy()
    if app in STUDY_APPS:
        policy['policy_version'] = 'standalone-paper.v1'
    return policy


class FrozenModel(BaseModel):
    model_config = ConfigDict(extra='forbid', frozen=True, allow_inf_nan=False)


class SimulationPolicy(FrozenModel):
    policy_version: Literal['sim-policy.v1'] = 'sim-policy.v1'
    accounting_version: Literal['c1.decimal.v1'] = ACCOUNTING_VERSION
    allocation_basis: Literal['per_asset_per_signal_split_installments'] = ALLOCATION_BASIS
    allocation_usdt_per_asset_signal: Literal['100'] = '100'
    currency: Literal['USDT'] = 'USDT'
    capital_model: Literal['unlimited'] = 'unlimited'
    fee_funding: Literal['separate'] = 'separate'
    transaction_fee_rate: Literal['0.001'] = '0.001'
    slippage: Literal['0'] = '0'
    other_costs: Literal['0'] = '0'
    signal_selection: Literal['producer_selected_occurrences'] = 'producer_selected_occurrences'
    market_model: Literal['simple_price_exposure'] = 'simple_price_exposure'
    mark_rule_version: Literal['c2.daily-close.v1'] = 'c2.daily-close.v1'
    application_scope: tuple = STANDARD_APP_IDS

    @model_validator(mode='after')
    def fixed_apps(self):
        if self.application_scope not in (LEGACY_APP_IDS, STANDARD_APP_IDS):
            raise ValueError('unsupported simulation application scope')
        return self


class SourceDescriptor(FrozenModel):
    venue: str = Field(min_length=1, max_length=80)
    market_type: Literal['spot', 'perpetual']
    quote_currency: Literal['USDT'] = 'USDT'
    declared_root: str = Field(min_length=1, max_length=1000)
    source_timeframe: Literal['1d', '5m']
    mark_derivation: Literal['native_daily_close', 'complete_5m_day_close']

    @model_validator(mode='after')
    def source_identity(self):
        expected = 'complete_5m_day_close' if self.source_timeframe == '5m' else 'native_daily_close'
        if self.mark_derivation != expected:
            raise ValueError('source derivation mismatch')
        if not Path(self.declared_root).is_absolute():
            raise ValueError('source root must be an explicit absolute path')
        return self

    @field_validator('declared_root')
    @classmethod
    def canonical_root(cls, value):
        if not Path(value).is_absolute():
            raise ValueError('source root must be an explicit absolute path')
        return str(Path(value).resolve())


class SourceBinding(SourceDescriptor):
    symbol: str = Field(min_length=2, max_length=40)

    @model_validator(mode='after')
    def instrument(self):
        if (self.symbol != self.symbol.upper() or not self.symbol.isalnum()
                or not self.symbol.endswith('USDT') or self.symbol == 'USDT'):
            raise ValueError('invalid USDT instrument')
        return self

    @property
    def instrument_key(self):
        return (self.venue, self.market_type, self.symbol, self.quote_currency)


class Reference(FrozenModel):
    reference_date: date
    phase: Literal['open', 'close', 'threshold']
    precision: Literal['date', 'bar_open'] = 'date'
    bar_open_at: AwareDatetime | None = None

    @model_validator(mode='after')
    def precision_matches(self):
        if self.precision == 'date' and self.bar_open_at is not None:
            raise ValueError('date-only evidence cannot invent an execution instant')
        if self.precision == 'bar_open' and (self.bar_open_at is None
                or self.bar_open_at.utcoffset().total_seconds() != 0
                or self.bar_open_at.date() != self.reference_date):
            raise ValueError('bar reference must be on the reference day in UTC')
        return self


class PlanInput(FrozenModel):
    app_id: AppId
    methodology_version: str = Field(min_length=1, max_length=160)
    parameter: dict
    source_occurrence: dict = Field(min_length=1)
    signal_reference_date: date
    source: SourceBinding
    buys: tuple[Reference, ...] = Field(min_length=1, max_length=10_000)
    exit: Reference
    provenance: dict = Field(default_factory=dict)
    plan_schema_version: Literal[1, 2] = 1
    position_side: Literal['long','short'] = 'long'

    @model_validator(mode='after')
    def complete_plan(self):
        parameter = IDENTITIES[self.app_id].model_validate(self.parameter)
        validate_app_parameter(self.app_id, parameter)
        expected_market = ('spot' if self.app_id == 'low-volatility'
                           and self.methodology_version == LOW_VOLATILITY_SPOT_METHODOLOGY_VERSION
                           else MARKETS[self.app_id])
        if self.source.market_type != expected_market:
            raise ValueError('application/source market mismatch')
        timeframe = '5m' if self.app_id in FIVE_MINUTE_APPS else '1d'
        if self.source.source_timeframe != timeframe:
            raise ValueError('application/source timeframe mismatch')
        if self.app_id in COMBINED_APPS:
            if (self.plan_schema_version != 2 or parameter.app_id != self.app_id
                    or self.methodology_version != COMBINED_METHODOLOGY[self.app_id]
                    or self.source.symbol not in parameter.altcoins
                    or set(self.source_occurrence) != {'parent_event_id','candidate_symbol','direction'}
                    or self.source_occurrence['candidate_symbol'] != self.source.symbol
                    or self.source_occurrence['direction'] not in ('crash','spike')
                    or self.position_side != ('short' if self.app_id == COMBINED_APPS[1] and self.source_occurrence['direction']=='spike' else 'long')):
                raise ValueError('combined candidate/source/side mismatch')
        elif self.app_id in STUDY_APPS:
            candidate = StudyCandidate.model_validate(self.provenance.get('candidate'))
            candidate.validate_for(parameter, self.signal_reference_date)
            occurrence = ({'parent_event_id':candidate.event_id,'candidate_symbol':candidate.symbol}
                          if self.app_id=='spike-twap' else {'event_id':candidate.event_id,'event_date':self.signal_reference_date.isoformat()})
            phase = 'open' if self.app_id == 'spike-twap' else 'close'
            if (self.plan_schema_version != 2 or parameter.app_id != self.app_id
                    or self.methodology_version != STUDY_METHODS[self.app_id]
                    or self.source.symbol != candidate.symbol or self.position_side != candidate.position_side
                    or self.source_occurrence != occurrence or candidate.activation_date != self.signal_reference_date
                    or tuple(r.reference_date for r in self.buys) != candidate.entry_dates
                    or any(r.phase != phase or r.precision != 'date' for r in self.buys)
                    or self.exit.reference_date != candidate.exit_date):
                raise ValueError('standalone saved plan differs from selected candidate')
        elif self.position_side != 'long' or self.plan_schema_version != 1:
            raise ValueError('legacy plans must be long and version 1')
        if self.app_id == 'crash-twap':
            native = set(self.source_occurrence) == {'parent_event_id', 'candidate_symbol'}
            legacy = set(self.source_occurrence) == {'parent_crash_event_id'}
            if (self.source.symbol not in parameter.altcoins
                    or not (native or legacy)
                    or native and (self.source_occurrence['candidate_symbol'] != self.source.symbol
                                   or not isinstance(self.source_occurrence['parent_event_id'], str)
                                   or not self.source_occurrence['parent_event_id'].startswith('crash-twap-event-'))):
                raise ValueError('Crash candidate/source occurrence mismatch')
        elif self.app_id not in SIDE_APPS and parameter.symbol != self.source.symbol:
            raise ValueError('parameter/source instrument mismatch')
        dates = [r.reference_date for r in self.buys]
        if dates != sorted(dates) or self.exit.reference_date < dates[-1] or self.exit.phase != 'close':
            raise ValueError('invalid saved reference schedule')
        if self.app_id in COMBINED_APPS:
            expected=[self.signal_reference_date+timedelta(days=parameter.entry_delay_days+i) for i in range(parameter.entry_split_days)]
            if dates!=expected or any(r.phase!='open' for r in self.buys) or self.exit.reference_date!=expected[-1]+timedelta(days=parameter.horizon_days):
                raise ValueError('combined saved schedule differs from exact parameter')
        # Canonical JSON validation also rejects nonfinite/unserializable evidence.
        digest(self.model_dump(mode='json'))
        return self

    @property
    def parameter_key(self):
        return IDENTITIES[self.app_id].model_validate(self.parameter).key

    def keys(self, portfolio_id, mode):
        natural = [portfolio_id, mode, self.app_id, self.methodology_version,
                   self.parameter_key, self.source_occurrence]
        parent = (dict(parent_event_id=self.source_occurrence['parent_event_id'])
                  if self.app_id in ('crash-twap', 'spike-twap', *COMBINED_APPS) and 'parent_event_id' in self.source_occurrence
                  else self.source_occurrence)
        basket = digest(['sim-basket-v1', portfolio_id, mode, self.app_id,
                         self.methodology_version, self.parameter_key, parent])
        lot = digest(['sim-lot-v1', *natural, self.source.instrument_key])
        return {'basket_event_id': basket, 'lot_id': lot,
                'plan_id': digest(['sim-plan-v1', lot]),
                'source_binding_id': digest(['sim-source-v1', portfolio_id, self.source.model_dump(mode='json')])}


def leg_key(lot_id, side, sequence):
    return digest(['sim-leg-v1', lot_id, side, sequence])


def fill_key(leg_id):
    return digest(['sim-fill-v1', leg_id])


def strategy_work_key(portfolio_id, mode, app_id, methodology, parameter_key, day):
    return digest(['sim-work-v1', portfolio_id, mode, 'strategy', app_id,
                   methodology, parameter_key, day.isoformat()])
