"""Version 1 wire contracts shared by storage, coordinator and the demo child."""
from __future__ import annotations

import hashlib
import json
from datetime import datetime
from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field, AwareDatetime, model_validator

Intent = Literal['enter_long', 'exit_long', 'enter_short', 'exit_short', 'hold', 'watch', 'no_signal']
RunStatus = Literal['pending', 'running', 'completed', 'failed', 'cancelled', 'interrupted']
Id = Annotated[str, Field(min_length=1, max_length=160, pattern=r'^[A-Za-z0-9_.:-]+$')]


def digest(value) -> str:
    if isinstance(value, BaseModel):
        value = value.model_dump(mode='json')
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(',', ':'), allow_nan=False).encode()).hexdigest()


class Contract(BaseModel):
    model_config = ConfigDict(extra='forbid', allow_inf_nan=False, frozen=True)
    schema_version: Literal[1] = 1


class Instrument(Contract):
    exchange: Annotated[str, Field(pattern=r'^[A-Z0-9_-]{2,30}$')]
    market: Literal['spot', 'perpetual']
    base: Annotated[str, Field(pattern=r'^[A-Z0-9]{1,20}$')]
    quote: Annotated[str, Field(pattern=r'^[A-Z0-9]{1,20}$')]
    symbol: Annotated[str, Field(pattern=r'^[A-Z0-9]{2,40}$')]

    @model_validator(mode='after')
    def identity(self):
        if self.symbol != self.base + self.quote or self.base == self.quote:
            raise ValueError('symbol must equal base + quote, with distinct currencies')
        return self

    @property
    def key(self):
        return f'{self.exchange}:{self.market}:{self.symbol}:{self.quote}'


class Group(Contract):
    id: Id
    timeframe: Literal['5m', '15m', '1h', '1d']
    horizon: Literal['15m', '1d', '7d', '90d']


class StrategyMetadata(Contract):
    strategy_id: Id
    family_id: Id
    name: str
    source_path: str
    integration: Literal['disconnected', 'synthetic']
    methodology_version: str | None = None
    description: str
    configured_symbols: list[Instrument] | None = None


class DemoSettings(Contract):
    symbols: list[Instrument] = Field(min_length=1, max_length=30)
    groups: list[Group] = Field(min_length=1, max_length=8)
    freshness_seconds: int = Field(default=3600, ge=30, le=86400)
    enabled: bool = True

    @model_validator(mode='after')
    def unique(self):
        if len({x.key for x in self.symbols}) != len(self.symbols) or len({g.id for g in self.groups}) != len(self.groups):
            raise ValueError('duplicate symbols/groups')
        return self


class ConfigVersion(Contract):
    config_id: Id
    instance_id: Id
    strategy_id: Id
    version: int = Field(ge=1)
    created_at: AwareDatetime
    settings: DemoSettings
    config_hash: str

    @model_validator(mode='after')
    def hash_matches(self):
        if self.config_hash != digest(self.settings):
            raise ValueError('resolved configuration hash mismatch')
        return self


class Scope(Contract):
    instrument: Instrument
    group: Group

    @property
    def key(self):
        return self.instrument.key + '|' + self.group.id


class Quantity(Contract):
    value: float = Field(gt=0)
    unit: Literal['base_units', 'quote_currency', 'quote_per_base', 'percent']


class Parameters(Contract):
    entry_condition: str | None = None
    execution_time: AwareDatetime | None = None
    size: Quantity | None = None
    price: Quantity | None = None
    stop: Quantity | None = None
    target: Quantity | None = None
    planned_exit: str | None = None

    @model_validator(mode='after')
    def units(self):
        if self.size and self.size.unit not in ('base_units', 'quote_currency'):
            raise ValueError('size unit must be base_units or quote_currency')
        for field in ('price', 'stop', 'target'):
            q = getattr(self, field)
            if q and q.unit != 'quote_per_base':
                raise ValueError(f'{field} must use quote_per_base')
        return self


class TwapSlice(Contract):
    parent_instruction_id: Id
    index: int = Field(ge=1)
    count: int = Field(ge=1)
    scheduled_at: AwareDatetime
    completion: Literal['pending', 'recorded_complete', 'cancelled']

    @model_validator(mode='after')
    def bounds(self):
        if self.index > self.count:
            raise ValueError('slice index exceeds count')
        return self


class Signal(Contract):
    event_id: Id
    source_event_key: Id
    strategy_id: Id
    instance_id: Id
    family_id: Id
    run_id: Id
    methodology_version: Id
    config: ConfigVersion
    scope: Scope
    observed_at: AwareDatetime
    data_at: AwareDatetime
    computed_at: AwareDatetime
    valid_from: AwareDatetime
    valid_until: AwareDatetime
    event_type: Literal['trade', 'context'] = 'trade'
    intent: Intent
    reason: str = Field(min_length=1, max_length=8000)
    evidence: str
    missing_inputs: list[str] = Field(default_factory=list)
    uncertainty: str | None = None
    parameters: Parameters = Field(default_factory=Parameters)
    twap: TwapSlice | None = None

    def identity_payload(self):
        return [self.instance_id, self.family_id, self.methodology_version, self.config.config_id,
                self.config.config_hash, self.scope.key, self.source_event_key]

    @model_validator(mode='after')
    def consistency(self):
        if not self.valid_from < self.valid_until or self.observed_at > self.computed_at or self.data_at > self.computed_at:
            raise ValueError('inconsistent signal times')
        if self.valid_from < self.observed_at:
            raise ValueError('validity cannot precede observation')
        if self.parameters.execution_time and not self.valid_from <= self.parameters.execution_time < self.valid_until:
            raise ValueError('execution time must fall within the validity window')
        if self.twap and not self.valid_from <= self.twap.scheduled_at < self.valid_until:
            raise ValueError('slice schedule must fall within the validity window')
        if self.config.instance_id != self.instance_id or self.config.strategy_id != self.strategy_id:
            raise ValueError('signal/config identity mismatch')
        if self.event_id != digest(self.identity_payload()):
            raise ValueError('unstable event identity')
        if self.event_type == 'context' and self.intent not in ('watch', 'hold', 'no_signal'):
            raise ValueError('context cannot supply a trade instruction')
        return self


class AdapterRequest(Contract):
    run_id: Id
    adapter: Literal['synthetic_demo'] = 'synthetic_demo'
    scenario: Literal['normal', 'slow', 'fail', 'malformed', 'partial', 'empty', 'timeout'] = 'normal'
    requested_at: AwareDatetime
    clock_mode: Literal['system', 'fixed'] = 'fixed'
    config: ConfigVersion
    family_id: Id
    scope: list[Scope] = Field(min_length=1, max_length=240)

    @model_validator(mode='after')
    def configured_scope(self):
        allowed = {i.key + '|' + g.id: g for i in self.config.settings.symbols for g in self.config.settings.groups}
        if len({s.key for s in self.scope}) != len(self.scope):
            raise ValueError('duplicate evaluated scope')
        for s in self.scope:
            if s.key not in allowed or allowed[s.key] != s.group:
                raise ValueError('scope not declared by resolved configuration')
        return self


class AdapterResult(Contract):
    run_id: Id
    config_id: Id
    outcome: Literal['success', 'partial', 'error']
    complete: bool
    scope: list[Scope] = Field(min_length=1, max_length=240)
    signals: list[Signal] = Field(default_factory=list, max_length=2000)
    error: str | None = None

    @model_validator(mode='after')
    def consistent(self):
        if self.outcome != 'success' and self.complete:
            raise ValueError('only successful evaluations can be complete')
        if self.outcome == 'success' and not self.complete:
            raise ValueError('incomplete success must declare partial')
        if self.outcome == 'error' and (not self.error or self.signals):
            raise ValueError('errors require detail and cannot publish signals')
        if len({s.key for s in self.scope}) != len(self.scope):
            raise ValueError('duplicate scope')
        for s in self.signals:
            if s.run_id != self.run_id or s.config.config_id != self.config_id or s.scope not in self.scope:
                raise ValueError('signal outside result scope/run/config')
        return self


class ActionRecord(Contract):
    action_id: Id
    signal_ids: list[Id] = Field(min_length=1)
    policy_version: Literal['demo-source-v1'] = 'demo-source-v1'
    created_at: AwareDatetime
    intent: Intent
    state: Literal['Ready · demo', 'Needs review', 'Conflict', 'Stale', 'Unavailable', 'Context']
    reason: str
    next_action: str
    missing_fields: list[str]


class RunRecord(Contract):
    run_id: Id
    request: AdapterRequest
    status: RunStatus
    requested_at: AwareDatetime
    started_at: AwareDatetime | None = None
    ended_at: AwareDatetime | None = None
    duration_seconds: float | None = Field(default=None, ge=0)
    error: str | None = None
    result: AdapterResult | None = None

    @model_validator(mode='after')
    def lifecycle(self):
        if self.request.run_id != self.run_id or self.request.requested_at != self.requested_at:
            raise ValueError('run identity/time differs from request')
        if self.started_at and self.started_at < self.requested_at:
            raise ValueError('run cannot start before request')
        if self.ended_at and self.ended_at < (self.started_at or self.requested_at):
            raise ValueError('run cannot finish before it starts')
        if self.status in ('pending','running') and self.ended_at:
            raise ValueError('active run cannot have an end time')
        return self


class ManualFill(Contract):
    fill_id: Id
    instrument: Instrument
    intent: Literal['enter_long', 'exit_long', 'enter_short', 'exit_short']
    quantity: Quantity
    price: Quantity
    filled_at: AwareDatetime
    recorded_at: AwareDatetime
    note: str = Field(min_length=1, max_length=4000)
    corrects_fill_id: Id | None = None

    @model_validator(mode='after')
    def consistent(self):
        if self.quantity.unit != 'base_units' or self.price.unit != 'quote_per_base':
            raise ValueError('fill needs base_units quantity and quote_per_base price')
        if self.filled_at > self.recorded_at:
            raise ValueError('fill time cannot be in the future')
        if self.instrument.market == 'spot' and self.intent in ('enter_short', 'exit_short'):
            raise ValueError('demo spot ledger does not support short positions')
        return self


class Position(Contract):
    instrument: Instrument
    quantity_base: float
    unit: Literal['base_units'] = 'base_units'
    known: bool
    updated_at: AwareDatetime
    origin: Literal['synthetic_opening_balance', 'manual_demo_ledger']
