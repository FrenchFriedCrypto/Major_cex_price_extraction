"""Version 1 research-publication and live-indicator output contracts.

These models intentionally do not inherit from or translate to the executable
``Signal`` / ``AdapterResult`` models in :mod:`engine.contracts`.  A live
indicator result reports research-condition state; it is not an order, sizing
instruction, position change, or approved action.
"""
from __future__ import annotations

import hashlib
import json
from datetime import date, datetime, timedelta, timezone
from typing import Annotated, Literal, Sequence

from pydantic import (
    AfterValidator,
    AwareDatetime,
    BaseModel,
    ConfigDict,
    Field,
    JsonValue,
    StrictBool,
    TypeAdapter,
    field_validator,
    model_validator,
)
from .combined_twap_contracts import CombinedShortlist, CombinedSnapshot
from .study_contracts import StudyShortlist, StudySnapshot, STUDY_APPS
from .crash_twap_identity import (parameter_id as canonical_crash_twap_parameter_id,
                                 event_id as canonical_crash_twap_event_id)

from .dip_identity import DipParameterKey

from .intraday_apps import INTRADAY_APPS, validate_app_parameter

IntradayAppId = Literal["dip", "intraday-spike", "intraday-dip-spike-combined"]

AppId = Literal["spikescope", "low-volatility", "dip", "intraday-spike", "intraday-dip-spike-combined", "crash-twap", "combined-twap", "combined-twap-long-short", "spike-twap", "vol-threshold", "vol-threshold-directional", "high-volatility-short", "spike-price-short"]
SPIKESCOPE_METHODOLOGY_VERSION = "spikescope.daily-first-close-hit.v1"
DIP_METHODOLOGY_VERSION = "dip-sweep.completed-utc-day-first-touch.v2"
DIP_ARTIFACT_SCHEMA_VERSION = 3
LOW_VOLATILITY_SPOT_METHODOLOGY_VERSION = "past-only-percentile-independent-horizon-overlap-v1"
LOW_VOLATILITY_METHODOLOGY_VERSION = "past-only-percentile-independent-horizon-overlap-futures-v2"
LOW_VOLATILITY_SUPPORTED_HORIZONS = frozenset({15, 30, 45, 60, 90, 180, 360})
CRASH_TWAP_METHODOLOGY_VERSION = "crash-twap-1"
CRASH_TWAP_LIVE_POLICY_VERSION = "crash-twap.next-open-slice.v1"
Identifier = Annotated[
    str,
    Field(min_length=1, max_length=160, pattern=r"^[A-Za-z0-9_.:-]+$"),
]
MethodologyVersion = Annotated[
    str,
    Field(pattern=r"^spikescope\.[a-z0-9-]+\.v[1-9][0-9]*$"),
]
Sha256 = Annotated[str, Field(pattern=r"^[0-9a-f]{64}$")]


def _validate_market_symbol(value: str) -> str:
    # Preserve exact identities and match the candle store's canonical case.
    # Uncased letters (including Chinese) remain unchanged by upper().
    if not value.isalnum() or value != value.upper():
        raise ValueError("market symbols must use Unicode letters and digits in canonical uppercase")
    return value


MarketSymbol = Annotated[
    str, Field(min_length=2, max_length=40), AfterValidator(_validate_market_symbol)
]

IndicatorState = Literal["BUY", "NO BUY", "UNAVAILABLE"]
ResultReasonCode = Literal[
    "triggered",
    "not_triggered",
    "overlap_suppressed",
    "stale_input",
    "missing_input",
    "evaluation_error",
]
CompletionStatus = Literal["complete", "partial", "failed"]


class OutputContract(BaseModel):
    """Strict, immutable JSON wire-model base for application outputs."""

    model_config = ConfigDict(extra="forbid", allow_inf_nan=False, frozen=True)
    schema_version: Literal[1] = 1


class ResearchArtifactProvenance(OutputContract):
    """Immutable identity of the research artifact used for curation."""

    artifact_path: Annotated[str, Field(min_length=1, max_length=1000)]
    artifact_sha256: Sha256
    artifact_schema_version: int = Field(ge=1)
    generated_at: AwareDatetime


class SpikeScopeParameterIdentity(OutputContract):
    """The complete SpikeScope parameter identity.

    ``forward_days`` is part of identity even when multiple horizons refer to
    the same underlying price-hit event.
    """

    symbol: MarketSymbol
    window_days: int = Field(ge=1)
    target_return_pct: float = Field(gt=0)
    forward_days: int = Field(ge=1)

    @property
    def key(self) -> tuple[str, int, float, int]:
        return (
            self.symbol,
            self.window_days,
            self.target_return_pct,
            self.forward_days,
        )


LowVolatilitySymbol = MarketSymbol


class LowVolatilityParameterIdentity(OutputContract):
    """The exact five-field Low Volatility research parameter identity."""

    symbol: LowVolatilitySymbol
    volatility_window_days: int = Field(strict=True, ge=2)
    minimum_prior_history_windows: int = Field(strict=True, ge=1)
    percentile_threshold_pct: float = Field(ge=0, le=100)
    forward_horizon_days: int = Field(strict=True, ge=1)

    @field_validator("percentile_threshold_pct", mode="before")
    @classmethod
    def reject_boolean_threshold(cls, value: object) -> object:
        if isinstance(value, bool):
            raise ValueError("percentile threshold must be a finite number")
        return value

    @field_validator("percentile_threshold_pct")
    @classmethod
    def canonical_zero(cls, value: float) -> float:
        return 0.0 if value == 0 else value

    @property
    def key(self) -> tuple[str, int, int, float, int]:
        return (self.symbol, self.volatility_window_days,
                self.minimum_prior_history_windows, self.percentile_threshold_pct,
                self.forward_horizon_days)


def _validate_dip_symbol(value: str) -> str:
    if not (value.endswith("USDT") and value.isalnum() and value == value.upper()):
        raise ValueError("Dip symbols must be uppercase Unicode alphanumeric USDT markets")
    return value


DipSymbol = Annotated[
    str, Field(min_length=5, max_length=40), AfterValidator(_validate_dip_symbol)
]


class DipParameterIdentity(OutputContract):
    """The six-field Dip strategy identity, independent of sweep parameter_id."""

    symbol: DipSymbol
    analysis: Literal["intraday-drop", "vol-threshold", "intraday-spike", "intraday-dip-spike-combined"]
    threshold_fraction: float = Field(strict=True, ge=0)
    horizon_days: int = Field(strict=True, ge=1)
    signal_mode: Literal["day-close", "intraday-max"] | None
    crossings_only: StrictBool | None

    @field_validator("threshold_fraction", mode="before")
    @classmethod
    def reject_boolean_threshold(cls, value: object) -> object:
        if isinstance(value, bool):
            raise ValueError("Dip threshold must be a finite number")
        return value

    @field_validator("threshold_fraction")
    @classmethod
    def canonical_zero(cls, value: float) -> float:
        return 0.0 if value == 0 else value

    @model_validator(mode="after")
    def validate_identity(self) -> "DipParameterIdentity":
        self.to_key()  # Keep mode and nullability rules aligned with research keys.
        return self

    @property
    def key(self) -> tuple[str, str, float, int, str | None, bool | None]:
        return (self.symbol, self.analysis, self.threshold_fraction,
                self.horizon_days, self.signal_mode, self.crossings_only)

    def to_key(self) -> DipParameterKey:
        return DipParameterKey(*self.key)

    @classmethod
    def from_key(cls, key: DipParameterKey) -> "DipParameterIdentity":
        return cls(symbol=key.symbol, analysis=key.analysis,
                   threshold_fraction=key.threshold_fraction, horizon_days=key.horizon_days,
                   signal_mode=key.signal_mode, crossings_only=key.crossings_only)


def _utc_text(value: datetime) -> str:
    return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def _shortlist_version_payload(
    app_id: AppId,
    methodology_version: str,
    created_at: datetime,
    source_artifact: ResearchArtifactProvenance,
    parameters: Sequence[SpikeScopeParameterIdentity | LowVolatilityParameterIdentity | DipParameterIdentity],
) -> dict[str, JsonValue]:
    return {
        "schema_version": 1,
        "app_id": app_id,
        "methodology_version": methodology_version,
        "created_at": _utc_text(created_at),
        "source_artifact": source_artifact.model_dump(mode="json"),
        "parameters": [parameter.model_dump(mode="json") for parameter in parameters],
    }


def _shortlist_version(
    app_id: AppId,
    methodology_version: str,
    created_at: datetime,
    source_artifact: ResearchArtifactProvenance,
    parameters: Sequence[SpikeScopeParameterIdentity | LowVolatilityParameterIdentity | DipParameterIdentity],
) -> str:
    payload = _shortlist_version_payload(
        app_id, methodology_version, created_at, source_artifact, parameters
    )
    encoded = json.dumps(
        payload, sort_keys=True, separators=(",", ":"), allow_nan=False
    ).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


class PublishedShortlist(OutputContract):
    """A curated, immutable selection published independently of research rows."""

    app_id: Literal["spikescope"]
    methodology_version: MethodologyVersion
    shortlist_version: Sha256
    created_at: AwareDatetime
    source_artifact: ResearchArtifactProvenance
    parameters: list[SpikeScopeParameterIdentity] = Field(
        min_length=1, max_length=10_000
    )

    @classmethod
    def publish(
        cls,
        *,
        app_id: AppId,
        methodology_version: MethodologyVersion,
        created_at: datetime,
        source_artifact: ResearchArtifactProvenance,
        parameters: Sequence[SpikeScopeParameterIdentity],
    ) -> "PublishedShortlist":
        """Create a shortlist with its content-addressed immutable version."""

        parameter_list = list(parameters)
        return cls(
            app_id=app_id,
            shortlist_version=_shortlist_version(
                app_id,
                methodology_version,
                created_at,
                source_artifact,
                parameter_list,
            ),
            methodology_version=methodology_version,
            created_at=created_at,
            source_artifact=source_artifact,
            parameters=parameter_list,
        )

    @model_validator(mode="after")
    def validate_publication(self) -> "PublishedShortlist":
        keys = [parameter.key for parameter in self.parameters]
        if len(set(keys)) != len(keys):
            raise ValueError("published shortlist contains duplicate parameter identities")
        if self.source_artifact.generated_at > self.created_at:
            raise ValueError("shortlist cannot predate its source research artifact")
        expected = _shortlist_version(
            self.app_id,
            self.methodology_version,
            self.created_at,
            self.source_artifact,
            self.parameters,
        )
        if self.shortlist_version != expected:
            raise ValueError("shortlist version does not match its immutable contents")
        return self


class LiveEvaluationRequest(OutputContract):
    """Request to evaluate one immutable published shortlist."""

    request_id: Identifier
    app_id: Literal["spikescope"]
    shortlist_version: Sha256
    requested_at: AwareDatetime


class LiveEvaluationResult(OutputContract):
    """One condition result for one complete shortlisted parameter identity."""

    parameter: SpikeScopeParameterIdentity
    latest_completed_candle_date: date | None
    state: IndicatorState
    reason_code: ResultReasonCode
    reason: Annotated[str, Field(min_length=1, max_length=500)]
    evidence: dict[str, JsonValue] = Field(default_factory=dict)

    @model_validator(mode="after")
    def validate_state_reason(self) -> "LiveEvaluationResult":
        expected_codes = {
            "BUY": {"triggered"},
            "NO BUY": {"not_triggered", "overlap_suppressed"},
            "UNAVAILABLE": {
                "stale_input",
                "missing_input",
                "evaluation_error",
            },
        }
        if self.reason_code not in expected_codes[self.state]:
            raise ValueError("result state and reason code are inconsistent")
        if self.state != "UNAVAILABLE" and self.latest_completed_candle_date is None:
            raise ValueError("BUY and NO BUY require an evaluated completed candle")
        return self


def latest_completed_utc_daily_candle(at: datetime) -> date:
    """Return the UTC date of the latest completed daily candle at ``at``."""

    if at.tzinfo is None or at.utcoffset() is None:
        raise ValueError("daily candle cutoff requires a timezone-aware timestamp")
    return at.astimezone(timezone.utc).date() - timedelta(days=1)


class LiveEvaluationSnapshot(OutputContract):
    """Self-contained, exact-coverage result for one shortlist evaluation run."""

    run_id: Identifier
    request: LiveEvaluationRequest
    shortlist: PublishedShortlist
    methodology_version: MethodologyVersion
    calculated_at: AwareDatetime
    completion_status: CompletionStatus
    results: list[LiveEvaluationResult] = Field(min_length=1, max_length=10_000)

    @model_validator(mode="after")
    def validate_snapshot(self) -> "LiveEvaluationSnapshot":
        if self.request.app_id != self.shortlist.app_id:
            raise ValueError("request and shortlist app identities differ")
        if self.request.shortlist_version != self.shortlist.shortlist_version:
            raise ValueError("request and published shortlist versions differ")
        if self.methodology_version != self.shortlist.methodology_version:
            raise ValueError("snapshot and published shortlist methodologies differ")
        if self.request.requested_at < self.shortlist.created_at:
            raise ValueError("live evaluation request predates shortlist publication")
        if self.calculated_at < self.request.requested_at:
            raise ValueError("snapshot calculation predates its request")

        shortlist_keys = [parameter.key for parameter in self.shortlist.parameters]
        result_keys = [result.parameter.key for result in self.results]
        if len(set(result_keys)) != len(result_keys):
            raise ValueError("snapshot contains duplicate parameter results")
        if set(result_keys) != set(shortlist_keys):
            raise ValueError(
                "snapshot results must contain every shortlisted parameter exactly once"
            )

        expected_candle_date = latest_completed_utc_daily_candle(self.calculated_at)
        for result in self.results:
            candle_date = result.latest_completed_candle_date
            if candle_date is not None and candle_date > expected_candle_date:
                raise ValueError("result references a daily candle that is not complete")
            if result.state != "UNAVAILABLE" and candle_date != expected_candle_date:
                raise ValueError("BUY and NO BUY must evaluate the latest completed UTC candle")
            if result.reason_code == "stale_input":
                if candle_date is None or candle_date >= expected_candle_date:
                    raise ValueError("stale input requires an older completed candle date")
            elif candle_date is not None and candle_date < expected_candle_date:
                raise ValueError("an older completed candle must be reported as stale input")

        evaluation_errors = sum(
            result.reason_code == "evaluation_error" for result in self.results
        )
        if self.completion_status == "complete" and evaluation_errors:
            raise ValueError("a complete snapshot cannot contain evaluation errors")
        if self.completion_status == "partial" and not (
            0 < evaluation_errors < len(self.results)
        ):
            raise ValueError("a partial snapshot requires mixed evaluated/error results")
        if self.completion_status == "failed" and evaluation_errors != len(self.results):
            raise ValueError("a failed snapshot requires every result to be unavailable")
        return self

    @property
    def triggered_parameter_count(self) -> int:
        """Count BUY results by complete four-field parameter identity."""

        return sum(result.state == "BUY" for result in self.results)

    @property
    def triggered_market_count(self) -> int:
        """Count distinct symbols having at least one BUY parameter identity."""

        return len(
            {
                result.parameter.symbol
                for result in self.results
                if result.state == "BUY"
            }
        )


class LowVolatilityPublishedShortlist(PublishedShortlist):
    app_id: Literal["low-volatility"]
    methodology_version: Literal[LOW_VOLATILITY_METHODOLOGY_VERSION, LOW_VOLATILITY_SPOT_METHODOLOGY_VERSION]
    parameters: list[LowVolatilityParameterIdentity] = Field(min_length=1, max_length=10_000)

    @classmethod
    def publish(
        cls, *, app_id: Literal["low-volatility"],
        methodology_version: Literal[LOW_VOLATILITY_METHODOLOGY_VERSION, LOW_VOLATILITY_SPOT_METHODOLOGY_VERSION],
        created_at: datetime, source_artifact: ResearchArtifactProvenance,
        parameters: Sequence[LowVolatilityParameterIdentity],
    ) -> "LowVolatilityPublishedShortlist":
        return super().publish(
            app_id=app_id, methodology_version=methodology_version,
            created_at=created_at, source_artifact=source_artifact,
            parameters=parameters,
        )

    @model_validator(mode="after")
    def validate_supported_horizons(self) -> "LowVolatilityPublishedShortlist":
        if any(parameter.forward_horizon_days not in LOW_VOLATILITY_SUPPORTED_HORIZONS
               for parameter in self.parameters):
            raise ValueError("unsupported Low Volatility forward horizon")
        return self


class LowVolatilityLiveEvaluationRequest(LiveEvaluationRequest):
    app_id: Literal["low-volatility"]


class LowVolatilityLiveEvaluationResult(LiveEvaluationResult):
    parameter: LowVolatilityParameterIdentity

    @model_validator(mode="after")
    def validate_supported_horizon(self) -> "LowVolatilityLiveEvaluationResult":
        if self.parameter.forward_horizon_days not in LOW_VOLATILITY_SUPPORTED_HORIZONS:
            raise ValueError("unsupported Low Volatility forward horizon")
        return self


class LowVolatilityLiveEvaluationSnapshot(LiveEvaluationSnapshot):
    request: LowVolatilityLiveEvaluationRequest
    shortlist: LowVolatilityPublishedShortlist
    methodology_version: Literal[LOW_VOLATILITY_METHODOLOGY_VERSION, LOW_VOLATILITY_SPOT_METHODOLOGY_VERSION]
    results: list[LowVolatilityLiveEvaluationResult] = Field(min_length=1, max_length=10_000)


class DipPublishedShortlist(PublishedShortlist):
    app_id: IntradayAppId
    methodology_version: Literal[DIP_METHODOLOGY_VERSION]
    parameters: list[DipParameterIdentity] = Field(min_length=1, max_length=10_000)

    @classmethod
    def publish(
        cls, *, app_id: IntradayAppId,
        methodology_version: Literal[DIP_METHODOLOGY_VERSION],
        created_at: datetime, source_artifact: ResearchArtifactProvenance,
        parameters: Sequence[DipParameterIdentity],
    ) -> "DipPublishedShortlist":
        return super().publish(
            app_id=app_id, methodology_version=methodology_version,
            created_at=created_at, source_artifact=source_artifact,
            parameters=parameters,
        )

    @model_validator(mode="after")
    def validate_source_schema(self) -> "DipPublishedShortlist":
        for parameter in self.parameters:
            validate_app_parameter(self.app_id, parameter)
        if self.source_artifact.artifact_schema_version != DIP_ARTIFACT_SCHEMA_VERSION:
            raise ValueError("unsupported Dip research artifact schema version")
        return self


class DipLiveEvaluationRequest(LiveEvaluationRequest):
    app_id: IntradayAppId


class DipLiveEvaluationResult(LiveEvaluationResult):
    parameter: DipParameterIdentity


class DipLiveEvaluationSnapshot(LiveEvaluationSnapshot):
    request: DipLiveEvaluationRequest
    shortlist: DipPublishedShortlist
    methodology_version: Literal[DIP_METHODOLOGY_VERSION]
    results: list[DipLiveEvaluationResult] = Field(min_length=1, max_length=10_000)


def _validate_crash_twap_symbol(value: str) -> str:
    # The frozen candle universe includes Unicode markets and dated contracts.
    # Validate canonical spelling without rewriting identities or their hashes.
    if value != value.upper() or not all(part.isalnum() for part in value.split("_")):
        raise ValueError(
            "Crash TWAP symbols must use uppercase Unicode letters and digits "
            "with optional underscore-separated contract components"
        )
    return value


CrashTwapSymbol = Annotated[
    str, Field(min_length=2, max_length=40), AfterValidator(_validate_crash_twap_symbol)
]


class CrashTwapParameterIdentity(OutputContract):
    """Complete effective research parameter, including the frozen universe."""

    parameter_id: Annotated[str, Field(pattern=r"^crash-twap-parameter-[0-9a-f]{20}$")]
    methodology_version: Literal[CRASH_TWAP_METHODOLOGY_VERSION]
    source_timeframe: Literal["1d"]
    benchmark_symbol: CrashTwapSymbol
    crash_window_days: int = Field(strict=True, ge=1)
    crash_threshold: float = Field(strict=True, lt=0)
    crash_day_volume_top_n: int = Field(strict=True, ge=1)
    retest_window_days: int = Field(strict=True, ge=1)
    post_signal_candidate_window_days: int = Field(strict=True, ge=0)
    open_entry_delay_days: int = Field(strict=True, ge=1)
    open_entry_split_days: int = Field(strict=True, ge=1)
    retest_tolerance: float = Field(strict=True, ge=0, le=1)
    breadth_threshold: float = Field(strict=True, gt=0, le=1)
    forward_window_days: int = Field(strict=True, ge=1)
    altcoins: list[CrashTwapSymbol] = Field(min_length=1)
    exclude_symbols: list[CrashTwapSymbol]
    allow_overlapping_events: StrictBool
    fill_missing_prices: StrictBool
    return_mode: Literal["simple", "log"]
    basket_notional: float = Field(strict=True, gt=0)
    include_activation_date_in_open_entry: StrictBool

    @model_validator(mode="after")
    def validate_identity(self) -> "CrashTwapParameterIdentity":
        if self.return_mode == "simple" and self.crash_threshold < -1:
            raise ValueError("simple-return crash threshold must be at least -1")
        for name in ("altcoins", "exclude_symbols"):
            values = getattr(self, name)
            if values != sorted(set(values)) or "ALL" in values:
                raise ValueError(f"{name} must be a sorted, unique resolved symbol list")
        if self.benchmark_symbol in self.altcoins or set(self.altcoins) & set(self.exclude_symbols):
            raise ValueError("resolved altcoin universe cannot contain the benchmark or exclusions")
        if self.parameter_id != canonical_crash_twap_parameter_id(self.model_dump()):
            raise ValueError("parameter_id does not match canonical Crash TWAP identity")
        return self

    @property
    def key(self) -> str:
        return self.parameter_id


class CrashTwapResearchSource(OutputContract):
    """Research input provenance retained from the artifact manifest."""

    timeframe: Literal["1d"]
    data_dir: Annotated[str, Field(min_length=1, max_length=1000)]
    database_path: Annotated[str, Field(min_length=1, max_length=1000)]
    loaded_from_database: StrictBool
    symbols: list[CrashTwapSymbol] = Field(min_length=1)
    fingerprint_sha256: Sha256
    fingerprint_scope: Annotated[str, Field(min_length=1, max_length=1000)]

    @model_validator(mode="after")
    def validate_symbols(self) -> "CrashTwapResearchSource":
        if len(set(self.symbols)) != len(self.symbols):
            raise ValueError("source provenance contains duplicate symbols")
        return self


class CrashTwapArtifactProvenance(ResearchArtifactProvenance):
    artifact_id: Identifier
    methodology_version: Literal[CRASH_TWAP_METHODOLOGY_VERSION]
    source: CrashTwapResearchSource


class CrashTwapLiveDecisionPolicy(OutputContract):
    """Completed-day decision; uncertainty in a material dependency wins."""

    policy_version: Literal[CRASH_TWAP_LIVE_POLICY_VERSION]
    target_open_offset_days: Literal[1]
    missing_input_policy: Literal["conservative"]
    historical_evidence_policy: Literal["unbounded"]


class CrashTwapPublishedShortlist(OutputContract):
    app_id: Literal["crash-twap"]
    methodology_version: Literal[CRASH_TWAP_METHODOLOGY_VERSION]
    shortlist_version: Sha256
    created_at: AwareDatetime
    source_artifact: CrashTwapArtifactProvenance
    replay_start_date: date
    decision_policy: CrashTwapLiveDecisionPolicy
    parameters: list[CrashTwapParameterIdentity] = Field(min_length=1, max_length=10_000)

    @classmethod
    def publish(cls, *, created_at: datetime, source_artifact: CrashTwapArtifactProvenance,
                replay_start_date: date, decision_policy: CrashTwapLiveDecisionPolicy,
                parameters: Sequence[CrashTwapParameterIdentity],
                app_id: Literal["crash-twap"] = "crash-twap",
                methodology_version: Literal[CRASH_TWAP_METHODOLOGY_VERSION] = CRASH_TWAP_METHODOLOGY_VERSION,
                ) -> "CrashTwapPublishedShortlist":
        fields = dict(schema_version=1, app_id=app_id, methodology_version=methodology_version,
                      created_at=created_at, source_artifact=source_artifact,
                      replay_start_date=replay_start_date, decision_policy=decision_policy,
                      parameters=list(parameters))
        return cls(shortlist_version=_crash_twap_shortlist_version(fields), **fields)

    @model_validator(mode="after")
    def validate_publication(self) -> "CrashTwapPublishedShortlist":
        if self.source_artifact.artifact_schema_version not in {2, 3}:
            raise ValueError("unsupported Crash TWAP research artifact schema")
        if self.source_artifact.generated_at > self.created_at:
            raise ValueError("shortlist cannot predate its source research artifact")
        if self.replay_start_date > self.source_artifact.generated_at.astimezone(timezone.utc).date():
            raise ValueError("replay start cannot follow research artifact generation")
        if len({item.parameter_id for item in self.parameters}) != len(self.parameters):
            raise ValueError("published shortlist contains duplicate parameter identities")
        if any(item.methodology_version != self.methodology_version for item in self.parameters):
            raise ValueError("parameter methodology differs from publication")
        if any(item.benchmark_symbol not in self.source_artifact.source.symbols or
               not set(item.altcoins).issubset(self.source_artifact.source.symbols)
               for item in self.parameters):
            raise ValueError("parameter universe is absent from source provenance")
        if any(item.fill_missing_prices or item.include_activation_date_in_open_entry
               for item in self.parameters):
            raise ValueError("Crash TWAP live publication requires observed prices and delayed entry")
        if self.shortlist_version != _crash_twap_shortlist_version(self.model_dump(mode="json", exclude={"shortlist_version"})):
            raise ValueError("shortlist version does not match its immutable contents")
        return self


def _crash_twap_shortlist_version(fields: dict) -> str:
    payload = {}
    for name, value in fields.items():
        if isinstance(value, BaseModel):
            payload[name] = value.model_dump(mode="json")
        elif isinstance(value, list):
            payload[name] = [item.model_dump(mode="json") if isinstance(item, BaseModel) else item for item in value]
        elif isinstance(value, datetime):
            payload[name] = _utc_text(value)
        elif isinstance(value, date):
            payload[name] = value.isoformat()
        else:
            payload[name] = value
    # Normalize a parsed UTC timestamp exactly as the publication factory does.
    if isinstance(fields.get("created_at"), str):
        payload["created_at"] = _utc_text(datetime.fromisoformat(fields["created_at"].replace("Z", "+00:00")))
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":"),
                         ensure_ascii=False, allow_nan=False).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


class CrashTwapLiveEvaluationRequest(OutputContract):
    request_id: Identifier
    app_id: Literal["crash-twap"]
    shortlist_version: Sha256
    requested_at: AwareDatetime


class CrashTwapInputCoverage(OutputContract):
    symbol: CrashTwapSymbol
    status: Literal["complete", "ineligible", "missing", "failed", "stale"]
    last_completed_candle_date: date | None = None
    explanation: Annotated[str, Field(min_length=1, max_length=500)]


class CrashTwapObservedSlice(OutputContract):
    open_date: date
    open_price: float = Field(strict=True, gt=0)


class CrashTwapCandidateEvidence(OutputContract):
    event_id: Identifier
    altcoin_symbol: CrashTwapSymbol
    first_retest_date: date
    activation_date: date
    scheduled_slices: list[date] = Field(min_length=1)
    observed_slices: list[CrashTwapObservedSlice] = Field(default_factory=list)
    target_open_date: date | None = None
    expected_exit_date: date
    stage: Literal["scheduled", "entry_in_progress", "entry_complete", "missing_slice", "unavailable"]
    coverage: Literal["complete", "partial", "unavailable"]
    new_candidate_activation: StrictBool
    explanation: Annotated[str, Field(min_length=1, max_length=500)]

    @model_validator(mode="after")
    def validate_candidate(self) -> "CrashTwapCandidateEvidence":
        if len(set(self.scheduled_slices)) != len(self.scheduled_slices) or self.scheduled_slices != sorted(self.scheduled_slices):
            raise ValueError("scheduled entry slices must be unique and ordered")
        if len({item.open_date for item in self.observed_slices}) != len(self.observed_slices):
            raise ValueError("duplicate observed entry slice")
        if [item.open_date for item in self.observed_slices] != sorted(item.open_date for item in self.observed_slices):
            raise ValueError("observed entry slices must be ordered")
        if any(item.open_date not in self.scheduled_slices for item in self.observed_slices):
            raise ValueError("observed slice is outside the schedule")
        if self.target_open_date is not None and self.target_open_date not in self.scheduled_slices:
            raise ValueError("target open is outside the schedule")
        if self.activation_date < self.first_retest_date:
            raise ValueError("activation precedes first retest")
        return self


class CrashTwapEventEvidence(OutputContract):
    event_id: Annotated[str, Field(pattern=r"^crash-twap-event-[0-9a-f]{20}$")]
    benchmark_symbol: CrashTwapSymbol
    crash_trigger_date: date
    signal_date: date | None = None
    denominator_count: int = Field(strict=True, ge=0)
    retested_count: int = Field(strict=True, ge=0)
    observed_breadth: float | None = Field(default=None, ge=0, le=1)
    stage: Literal["crash_observed", "retest_pending", "breadth_signaled", "observation_complete", "unavailable"]
    coverage: Literal["complete", "partial", "unavailable"]
    new_breadth_signal: StrictBool
    explanation: Annotated[str, Field(min_length=1, max_length=500)]
    candidates: list[CrashTwapCandidateEvidence] = Field(default_factory=list)

    @model_validator(mode="after")
    def validate_event(self) -> "CrashTwapEventEvidence":
        if self.retested_count > self.denominator_count:
            raise ValueError("retested count exceeds fixed denominator")
        if self.denominator_count == 0 and self.observed_breadth not in (None, 0):
            raise ValueError("zero denominator cannot have positive breadth")
        if self.observed_breadth is not None and self.denominator_count:
            if abs(self.observed_breadth - self.retested_count / self.denominator_count) > 1e-12:
                raise ValueError("observed breadth disagrees with denominator")
        if self.signal_date is not None and self.signal_date <= self.crash_trigger_date:
            raise ValueError("breadth signal must follow the crash trigger")
        if self.signal_date is None and (self.new_breadth_signal or self.candidates):
            raise ValueError("candidate or new signal requires a breadth signal")
        if self.signal_date is None and self.stage == "breadth_signaled":
            raise ValueError("signaled stage requires a signal date")
        if self.signal_date is not None and self.stage in {"crash_observed", "retest_pending"}:
            raise ValueError("observed breadth signal conflicts with the event stage")
        if self.signal_date is not None and self.denominator_count == 0:
            raise ValueError("breadth signal requires a nonzero denominator")
        if len({(item.event_id, item.altcoin_symbol) for item in self.candidates}) != len(self.candidates):
            raise ValueError("duplicate candidate identity")
        if any(item.event_id != self.event_id for item in self.candidates):
            raise ValueError("candidate belongs to another crash event")
        return self


class CrashTwapLiveEvaluationResult(OutputContract):
    parameter: CrashTwapParameterIdentity
    benchmark_symbol: CrashTwapSymbol
    latest_completed_candle_date: date | None
    target_open_date: date
    state: IndicatorState
    reason_code: Literal["triggered", "not_triggered", "stale_input", "missing_input", "evaluation_error"]
    reason: Annotated[str, Field(min_length=1, max_length=500)]
    coverage: list[CrashTwapInputCoverage] = Field(default_factory=list)
    events: list[CrashTwapEventEvidence] = Field(default_factory=list)

    @model_validator(mode="after")
    def validate_result(self) -> "CrashTwapLiveEvaluationResult":
        if self.benchmark_symbol != self.parameter.benchmark_symbol:
            raise ValueError("result benchmark differs from parameter")
        allowed = {"BUY": {"triggered"}, "NO BUY": {"not_triggered"},
                   "UNAVAILABLE": {"stale_input", "missing_input", "evaluation_error"}}
        if self.reason_code not in allowed[self.state]:
            raise ValueError("result state and reason code are inconsistent")
        if len({item.symbol for item in self.coverage}) != len(self.coverage):
            raise ValueError("duplicate input coverage symbol")
        if any(item.symbol not in {self.benchmark_symbol, *self.parameter.altcoins} for item in self.coverage):
            raise ValueError("coverage symbol is outside the frozen universe")
        if len({item.event_id for item in self.events}) != len(self.events):
            raise ValueError("duplicate crash event identity")
        if any(item.benchmark_symbol != self.benchmark_symbol or
               any(candidate.altcoin_symbol not in self.parameter.altcoins for candidate in item.candidates)
               for item in self.events):
            raise ValueError("event or candidate is outside the parameter universe")
        return self


class CrashTwapLiveEvaluationSnapshot(OutputContract):
    run_id: Identifier
    request: CrashTwapLiveEvaluationRequest
    shortlist: CrashTwapPublishedShortlist
    methodology_version: Literal[CRASH_TWAP_METHODOLOGY_VERSION]
    calculated_at: AwareDatetime
    cutoff_date: date
    input_fingerprint_sha256: Sha256 | None = None
    completion_status: CompletionStatus
    results: list[CrashTwapLiveEvaluationResult] = Field(min_length=1, max_length=10_000)

    @model_validator(mode="after")
    def validate_snapshot(self) -> "CrashTwapLiveEvaluationSnapshot":
        if self.request.shortlist_version != self.shortlist.shortlist_version:
            raise ValueError("request and published shortlist versions differ")
        if self.request.requested_at < self.shortlist.created_at or self.calculated_at < self.request.requested_at:
            raise ValueError("live evaluation timestamps are out of order")
        if self.cutoff_date != latest_completed_utc_daily_candle(self.calculated_at):
            raise ValueError("cutoff is not the latest completed UTC daily candle")
        keys = [item.parameter.parameter_id for item in self.results]
        if len(set(keys)) != len(keys) or set(keys) != {item.parameter_id for item in self.shortlist.parameters}:
            raise ValueError("snapshot must contain every published parameter exactly once")
        published = {item.parameter_id: item for item in self.shortlist.parameters}
        errors = 0
        for result in self.results:
            if result.parameter != published[result.parameter.parameter_id]:
                raise ValueError("result parameter differs from published identity")
            if result.target_open_date != self.cutoff_date + timedelta(days=1):
                raise ValueError("target open must follow the completed UTC cutoff")
            day = result.latest_completed_candle_date
            if day is not None and day > self.cutoff_date:
                raise ValueError("result references an incomplete future candle")
            if result.state != "UNAVAILABLE" and day != self.cutoff_date:
                raise ValueError("available decision requires the current completed candle")
            if result.reason_code == "stale_input" and (day is None or day >= self.cutoff_date):
                raise ValueError("stale input requires an older candle")
            if result.reason_code != "stale_input" and day is not None and day < self.cutoff_date:
                raise ValueError("older input requires a stale-input reason")
            if result.reason_code == "evaluation_error":
                errors += 1
            coverage_by_symbol = {item.symbol: item for item in result.coverage}
            if any(item.last_completed_candle_date is not None and
                   item.last_completed_candle_date > self.cutoff_date
                   for item in result.coverage):
                raise ValueError("input coverage references a future daily candle")
            if result.reason_code != "evaluation_error" and result.benchmark_symbol not in coverage_by_symbol:
                raise ValueError("benchmark dependency coverage is required")
            benchmark_coverage = coverage_by_symbol.get(result.benchmark_symbol)
            if result.state != "UNAVAILABLE" and (benchmark_coverage.status != "complete" or
                    benchmark_coverage.last_completed_candle_date != self.cutoff_date):
                raise ValueError("available decision requires current benchmark coverage")
            if result.events and result.reason_code != "evaluation_error" and not set(result.parameter.altcoins).issubset(coverage_by_symbol):
                raise ValueError("event evaluation requires frozen-universe dependency coverage")
            uncertain = any(item.status in {"missing", "failed", "stale"} for item in result.coverage)
            uncertain |= any(event.coverage == "unavailable" or
                             any(candidate.coverage == "unavailable" for candidate in event.candidates)
                             for event in result.events)
            if uncertain and result.state != "UNAVAILABLE":
                raise ValueError("unresolved material input cannot yield a confident decision")
            missing_dependency = any(item.status in {"missing", "failed"} for item in result.coverage)
            missing_dependency |= any(event.coverage == "unavailable" or
                                      any(candidate.coverage == "unavailable" for candidate in event.candidates)
                                      for event in result.events)
            if result.reason_code == "missing_input" and not missing_dependency:
                raise ValueError("missing-input reason requires missing dependency evidence")
            if result.reason_code == "stale_input" and not any(
                    item.status == "stale" for item in result.coverage):
                raise ValueError("stale-input reason requires stale dependency evidence")
            target_candidates = 0
            for event in result.events:
                if event.crash_trigger_date < self.shortlist.replay_start_date or event.crash_trigger_date > self.cutoff_date:
                    raise ValueError("event trigger is outside replay and cutoff dates")
                if event.denominator_count > result.parameter.crash_day_volume_top_n:
                    raise ValueError("event denominator exceeds the published top-N limit")
                if event.event_id != canonical_crash_twap_event_id(result.benchmark_symbol,
                        event.crash_trigger_date, result.parameter.crash_window_days,
                        result.parameter.crash_threshold):
                    raise ValueError("crash event identity does not match canonical producer hashing")
                if event.signal_date is not None and event.signal_date > self.cutoff_date:
                    raise ValueError("future breadth signal")
                if event.signal_date is not None and event.signal_date > event.crash_trigger_date + timedelta(days=result.parameter.retest_window_days):
                    raise ValueError("breadth signal is outside the retest window")
                if event.new_breadth_signal != (event.signal_date == self.cutoff_date):
                    raise ValueError("new breadth signal flag disagrees with cutoff")
                for candidate in event.candidates:
                    if coverage_by_symbol.get(candidate.altcoin_symbol) is None or coverage_by_symbol[candidate.altcoin_symbol].status != "complete":
                        if result.state != "UNAVAILABLE":
                            raise ValueError("candidate requires complete source coverage")
                    if candidate.first_retest_date <= event.crash_trigger_date or candidate.first_retest_date > self.cutoff_date:
                        raise ValueError("candidate retest is outside known dates")
                    if candidate.first_retest_date > event.crash_trigger_date + timedelta(days=result.parameter.retest_window_days):
                        raise ValueError("candidate retest is outside the published window")
                    if candidate.first_retest_date > event.signal_date + timedelta(days=result.parameter.post_signal_candidate_window_days):
                        raise ValueError("candidate was admitted after the published window")
                    if candidate.activation_date != max(event.signal_date, candidate.first_retest_date):
                        raise ValueError("candidate activation does not follow signal and retest")
                    if candidate.new_candidate_activation != (candidate.activation_date == self.cutoff_date):
                        raise ValueError("new candidate activation flag disagrees with cutoff")
                    start = candidate.activation_date + timedelta(days=result.parameter.open_entry_delay_days)
                    expected = [start + timedelta(days=i) for i in range(result.parameter.open_entry_split_days)]
                    if candidate.scheduled_slices != expected:
                        raise ValueError("candidate entry schedule differs from parameter")
                    if candidate.expected_exit_date != expected[-1] + timedelta(days=result.parameter.forward_window_days):
                        raise ValueError("expected exit does not follow final slice")
                    if any(item.open_date > self.cutoff_date for item in candidate.observed_slices):
                        raise ValueError("future slice cannot have an observed open")
                    due = {day for day in expected if day <= self.cutoff_date}
                    observed = {item.open_date for item in candidate.observed_slices}
                    if due - observed:
                        if candidate.stage not in {"missing_slice", "unavailable"} or candidate.coverage != "unavailable" or result.state != "UNAVAILABLE":
                            raise ValueError("missing due slice must make the decision unavailable")
                    elif candidate.stage == "missing_slice":
                        raise ValueError("missing-slice stage has no missing due slice")
                    if not due and candidate.stage != "scheduled":
                        raise ValueError("future entry schedule must remain scheduled")
                    if due and due == set(expected) and observed == due and candidate.stage != "entry_complete":
                        raise ValueError("fully observed entry must be complete")
                    if due and due != set(expected) and observed == due and candidate.stage != "entry_in_progress":
                        raise ValueError("partially observed entry must be in progress")
                    if candidate.target_open_date is not None and candidate.target_open_date != result.target_open_date:
                        raise ValueError("candidate target open differs from run target")
                    if result.target_open_date in candidate.scheduled_slices:
                        if candidate.target_open_date != result.target_open_date:
                            raise ValueError("active candidate is missing its target open")
                        target_candidates += 1
                    elif candidate.target_open_date is not None:
                        raise ValueError("candidate target open is not scheduled tomorrow")
            if result.state == "BUY" and target_candidates == 0:
                raise ValueError("BUY requires a scheduled next-open candidate")
            if result.state == "NO BUY" and target_candidates:
                raise ValueError("NO BUY conflicts with a scheduled next-open candidate")
        if self.completion_status == "complete" and errors:
            raise ValueError("complete snapshot cannot contain evaluation errors")
        if self.completion_status == "partial" and not 0 < errors < len(self.results):
            raise ValueError("partial snapshot requires mixed evaluated and error results")
        if self.completion_status == "failed" and errors != len(self.results):
            raise ValueError("failed snapshot requires every parameter to error")
        return self

    @property
    def triggered_parameter_count(self) -> int:
        return sum(item.state == "BUY" for item in self.results)

    @property
    def triggered_market_count(self) -> int:
        return len({candidate.altcoin_symbol for result in self.results if result.state == "BUY"
                    for event in result.events for candidate in event.candidates
                    if candidate.target_open_date == result.target_open_date})


_published_shortlist_adapter = TypeAdapter(
    Annotated[PublishedShortlist | LowVolatilityPublishedShortlist | DipPublishedShortlist | CrashTwapPublishedShortlist | CombinedShortlist | StudyShortlist,
              Field(discriminator="app_id")]
)


def parse_published_shortlist(value: bytes | str | dict) -> PublishedShortlist | LowVolatilityPublishedShortlist | DipPublishedShortlist | CrashTwapPublishedShortlist:
    """Parse an app-owned publication without widening concrete contracts."""
    if isinstance(value, (bytes, str)):
        return _published_shortlist_adapter.validate_json(value)
    return _published_shortlist_adapter.validate_python(value)


def parse_live_snapshot(value: bytes | str | dict) -> LiveEvaluationSnapshot | LowVolatilityLiveEvaluationSnapshot | DipLiveEvaluationSnapshot | CrashTwapLiveEvaluationSnapshot:
    """Dispatch snapshot validation by the request app identity."""
    payload = json.loads(value) if isinstance(value, (bytes, str)) else value
    if not isinstance(payload, dict):
        raise ValueError("snapshot must be a JSON object")
    request = payload.get("request")
    app_id = request.get("app_id") if isinstance(request, dict) else None
    if app_id == "spikescope":
        return LiveEvaluationSnapshot.model_validate(payload)
    if app_id == "low-volatility":
        return LowVolatilityLiveEvaluationSnapshot.model_validate(payload)
    if app_id in INTRADAY_APPS:
        return DipLiveEvaluationSnapshot.model_validate(payload)
    if app_id == "crash-twap":
        return CrashTwapLiveEvaluationSnapshot.model_validate(payload)
    if app_id in ("combined-twap", "combined-twap-long-short"):
        return CombinedSnapshot.model_validate(payload)
    if app_id in STUDY_APPS:
        return StudySnapshot.model_validate(payload)
    raise ValueError("unsupported snapshot app identity")
