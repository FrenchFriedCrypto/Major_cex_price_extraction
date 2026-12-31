"""Dated simulation calculation boundary, independent of current live indicators."""

from datetime import date
import hashlib
import json
from typing import Literal

from pydantic import AwareDatetime, Field

from .portfolio_models import FrozenModel, SourceBinding, SourceDescriptor
from .combined_twap_contracts import CombinedResult
from .study_contracts import StudyParameter, StudyResult
from core.combined_twap_identity import Parameter
from .output_contracts import (
    LowVolatilityParameterIdentity, LowVolatilityLiveEvaluationResult,
    SpikeScopeParameterIdentity, LiveEvaluationResult,
    DipParameterIdentity, DipLiveEvaluationResult,
    CrashTwapParameterIdentity, CrashTwapLiveEvaluationResult,
    AppId,
)


def low_volatility_occurrence_id(symbol, day):
    parts = json.dumps([symbol, day.isoformat()], ensure_ascii=False,
                       sort_keys=True, separators=(",", ":")).encode("utf-8")
    return "low-volatility-event-" + hashlib.sha256(parts).hexdigest()[:20]


def spikescope_occurrence_id(symbol, day):
    """Canonical target-hit-event identity shared across forward horizons."""
    parts = json.dumps([symbol, day.isoformat()], ensure_ascii=False,
                       sort_keys=True, separators=(",", ":")).encode("utf-8")
    return "target-hit-event-" + hashlib.sha256(parts).hexdigest()[:20]


def dip_occurrence_id(parameter, day, trigger_type=None):
    """The producer's complete six-field buy-dip-event occurrence identity."""
    parts = [parameter.symbol, parameter.analysis, parameter.threshold_fraction,
             parameter.horizon_days, day.isoformat(), parameter.signal_mode,
             parameter.crossings_only]
    if parameter.analysis == "intraday-dip-spike-combined":
        if trigger_type not in ("dip", "spike"):
            raise ValueError("combined occurrence requires its selected trigger type")
        parts.append(trigger_type)
    payload = json.dumps(parts, ensure_ascii=False, sort_keys=True,
                         separators=(",", ":")).encode("utf-8")
    prefix = "spike" if parameter.analysis == "intraday-spike" else trigger_type or "dip"
    return f"buy-{prefix}-event-" + hashlib.sha256(payload).hexdigest()[:20]


class StrategyScope(FrozenModel):
    work_key: str = Field(pattern=r"^[0-9a-f]{64}$")
    membership_id: str
    day: date
    parameter: (LowVolatilityParameterIdentity
                | SpikeScopeParameterIdentity | DipParameterIdentity
                | CrashTwapParameterIdentity | Parameter | StudyParameter)
    source: SourceDescriptor
    replay_start_date: date | None = None
    prior_combined: CombinedResult | None = None


class PriceQuery(FrozenModel):
    key: str = Field(pattern=r"^[0-9a-f]{64}$")
    kind: Literal["leg", "mark"]
    source: SourceBinding
    reference_date: date | None = None
    phase: Literal["open", "close", "threshold"] = "close"
    minimum_date: date | None = None
    basis_revision: int = Field(ge=1)


class CalculationRequest(FrozenModel):
    schema_version: Literal[1] = 1
    attempt_id: str = Field(pattern=r"^[0-9a-f]{32}$")
    portfolio_id: str = Field(pattern=r"^[0-9a-f]{32}$")
    mode: Literal["demo", "real"]
    app_id: AppId
    requested_at: AwareDatetime
    assessment_at: AwareDatetime
    scopes: tuple[StrategyScope, ...] = Field(max_length=10_000)
    prices: tuple[PriceQuery, ...] = Field(max_length=2_000)
    source_locations: dict[str, str] = Field(default_factory=dict, max_length=100)


class StrategyAnswer(FrozenModel):
    work_key: str
    day: date
    result: (LowVolatilityLiveEvaluationResult
             | DipLiveEvaluationResult | CrashTwapLiveEvaluationResult
             | LiveEvaluationResult | CombinedResult | StudyResult)
    input_fingerprint_sha256: str | None = Field(default=None, pattern=r"^[0-9a-f]{64}$")
    source_occurrence_id: str | None = Field(
        default=None, pattern=r"^(?:low-volatility|target-hit|buy-dip|buy-spike)-event-[0-9a-f]{20}$"
    )


class PriceAnswer(FrozenModel):
    key: str
    kind: Literal["leg", "mark"]
    basis_revision: int
    source: SourceBinding
    reference_date: date | None = None
    price_text: str | None = None
    source_numeric_kind: Literal["float", "integer", "decimal", "string"] | None = None
    evaluation_state: Literal["ok", "error"]
    reason: str | None = Field(default=None, max_length=3000)


class CalculationResult(FrozenModel):
    schema_version: Literal[1] = 1
    attempt_id: str
    request_digest: str
    processed_at: AwareDatetime
    interpreter: str
    strategies: tuple[StrategyAnswer, ...]
    prices: tuple[PriceAnswer, ...]
