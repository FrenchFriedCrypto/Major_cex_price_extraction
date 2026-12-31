"""Request bodies for the dashboard's Signals, Tracker and legacy HTTP endpoints."""

from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, StrictInt, StrictStr

from .contracts import DemoSettings, Id, Instrument, Quantity


class Input(BaseModel):
    model_config = ConfigDict(extra='forbid', allow_inf_nan=False)


class EvaluationInput(Input):
    instance_id: Id
    scenario: Literal['normal','slow','fail','malformed','partial','empty','timeout'] = 'normal'
    request_key: Id


class LiveRefreshInput(Input):
    request_key: Id


class ConfigInput(Input):
    settings: DemoSettings
    expected_version: int


class TrackerConfigInput(Input):
    buy_notional: StrictStr
    expected_version: StrictInt


class TrackSourceInput(Input):
    app_id: Literal['spikescope', 'low-volatility', 'dip', 'crash-twap']
    job_id: Id
    parameter: dict
    event_id: str | None = None


class TrackCreateInput(TrackSourceInput):
    configuration_version: StrictInt
    preview_digest: StrictStr
    title: StrictStr = ''
    notes: StrictStr = ''


class TrackerEventEditInput(Input):
    expected_version: StrictInt
    title: StrictStr
    notes: StrictStr


class TrackerStatusInput(Input):
    expected_version: StrictInt
    status: Literal['active', 'completed']


class TrackerStepInput(Input):
    expected_version: StrictInt
    type: Literal['buy', 'sell', 'review']
    instrument_id: StrictStr | None = None
    instruction: StrictStr
    due_date: StrictStr | None = None
    due_time: StrictStr | None = None
    recommended_notional: StrictStr | None = None
    notes: StrictStr = ''
    status: Literal['pending', 'done', 'skipped'] = 'pending'


class TrackerActionEntryInput(Input):
    instrument_id: StrictStr | None = None
    step_id: StrictStr | None = None
    actual_notional: StrictStr | None = None


class TrackerActionsInput(Input):
    expected_version: StrictInt
    type: Literal['buy', 'sell', 'review']
    actual_local: StrictStr
    remarks: StrictStr = ''
    entries: list[TrackerActionEntryInput]
    mark_step_done: bool = False


class TrackerActionEditInput(Input):
    expected_version: StrictInt
    type: Literal['buy', 'sell', 'review']
    actual_local: StrictStr
    instrument_id: StrictStr | None = None
    step_id: StrictStr | None = None
    actual_notional: StrictStr | None = None
    remarks: StrictStr = ''
    mark_step_done: bool = False


class NoteInput(Input):
    target: str = Field(min_length=1, max_length=200)
    text: str = Field(min_length=1, max_length=4000)
    request_key: Id


class FillInput(Input):
    fill_id: Id
    instrument: Instrument
    intent: Literal['enter_long','exit_long','enter_short','exit_short']
    quantity: Quantity
    price: Quantity
    filled_at: str
    note: str
    corrects_fill_id: Id | None = None
