"""Immutable publication and dated signal contracts for standalone studies."""

from datetime import date, datetime, timedelta, timezone
from hashlib import sha256
import json
from typing import Literal

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, model_validator

from core.study_catalog import EXACT_ID_STUDIES
from .crash_twap_identity import parameter_id as twap_parameter_id, identity_number

StudyAppId = Literal[
    "spike-twap",
    "vol-threshold",
    "vol-threshold-directional",
    "high-volatility-short",
    "spike-price-short",
]
STUDY_METHODS = {
    "spike-twap": "spike-twap-1",
    "vol-threshold": "dip-sweep.completed-utc-day-first-touch.v2",
    "vol-threshold-directional": "dip-sweep.completed-utc-day-first-touch.v2",
    "high-volatility-short": "past-only-upper-percentile-independent-horizon-overlap-futures-short-v2",
    "spike-price-short": "spike-price.daily-first-close-hit.short.v1",
}
STUDY_APPS = tuple(EXACT_ID_STUDIES)
STUDY_5M_APPS = tuple(app for app, study in EXACT_ID_STUDIES.items() if study.timeframe == "5m")


def canonical_hash(value):
    return sha256(
        json.dumps(
            value,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
            allow_nan=False,
        ).encode()
    ).hexdigest()


def valid_symbol(value):
    return (
        value.isalnum()
        and value == value.upper()
        and value.endswith("USDT")
        and value != "USDT"
    )


class Wire(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, allow_inf_nan=False)


class SpikeTwapSettings(Wire):
    crash_window_days: int = Field(ge=1)
    crash_threshold: float = Field(gt=0)
    crash_day_volume_top_n: int = Field(ge=1)
    retest_window_days: int = Field(ge=1)
    post_signal_candidate_window_days: int = Field(ge=0)
    open_entry_delay_days: int = Field(ge=1)
    open_entry_split_days: int = Field(ge=1, le=3650)
    retest_tolerance: float = Field(ge=0, le=1)
    breadth_threshold: float = Field(gt=0, le=1)
    forward_window_days: int = Field(ge=1)
    altcoins: tuple[str, ...] = Field(min_length=1)
    exclude_symbols: tuple[str, ...]
    allow_overlapping_events: bool
    fill_missing_prices: Literal[False] = False
    return_mode: Literal["simple", "log"]
    basket_notional: float = Field(gt=0)
    include_activation_date_in_open_entry: Literal[False] = False
    replay_start_date: date


class ThresholdSettings(Wire):
    threshold_fraction: float = Field(gt=0)
    horizon_days: int = Field(ge=1)
    signal_mode: Literal["day-close", "intraday-max"]
    crossings_only: bool


class HighVolatilitySettings(Wire):
    volatility_window_days: int = Field(ge=2)
    minimum_prior_history_windows: int = Field(ge=1)
    percentile_threshold_pct: float = Field(ge=0, le=100)
    forward_horizon_days: int = Field(ge=1)


class PriceSpikeSettings(Wire):
    window_days: int = Field(ge=1)
    target_return_pct: float = Field(gt=0)
    forward_days: int = Field(ge=1)


class StudyParameter(Wire):
    app_id: StudyAppId
    parameter_id: str = Field(min_length=1, max_length=200)
    symbol: str = Field(min_length=2, max_length=40)
    settings: (
        SpikeTwapSettings
        | ThresholdSettings
        | HighVolatilitySettings
        | PriceSpikeSettings
    )

    @model_validator(mode="after")
    def identity(self):
        expected = {
            "spike-twap": SpikeTwapSettings,
            **dict.fromkeys(STUDY_5M_APPS, ThresholdSettings),
            "high-volatility-short": HighVolatilitySettings,
            "spike-price-short": PriceSpikeSettings,
        }
        if type(self.settings) is not expected[self.app_id] or not valid_symbol(
            self.symbol
        ):
            raise ValueError("study parameter settings or symbol mismatch")
        if self.app_id == "spike-twap":
            s = self.settings
            if (
                s.altcoins != tuple(sorted(set(s.altcoins)))
                or s.exclude_symbols != tuple(sorted(set(s.exclude_symbols)))
                or self.symbol in s.altcoins
                or set(s.altcoins) & set(s.exclude_symbols)
                or any(not valid_symbol(symbol) for symbol in s.altcoins)
            ):
                raise ValueError("invalid frozen Spike TWAP universe")
            expected_id = twap_parameter_id(
                dict(
                    s.model_dump(),
                    benchmark_symbol=self.symbol,
                    methodology_version=STUDY_METHODS[self.app_id],
                    source_timeframe="1d",
                )
            ).replace("crash-twap-", "spike-twap-", 1)
            if self.parameter_id != expected_id:
                raise ValueError("Spike TWAP parameter ID mismatch")
        return self

    @property
    def key(self):
        return canonical_hash(self.model_dump(mode="json"))

    @property
    def horizon(self):
        s = self.settings
        return (
            s.forward_window_days
            if isinstance(s, SpikeTwapSettings)
            else s.horizon_days
            if isinstance(s, ThresholdSettings)
            else s.forward_horizon_days
            if isinstance(s, HighVolatilitySettings)
            else s.forward_days
        )


class StudySource(Wire):
    artifact_path: str
    artifact_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    artifact_schema_version: int = Field(ge=1)
    generated_at: AwareDatetime


class StudyShortlist(Wire):
    schema_version: Literal[1] = 1
    app_id: StudyAppId
    methodology_version: str
    shortlist_version: str = Field(pattern=r"^[0-9a-f]{64}$")
    created_at: AwareDatetime
    source_artifact: StudySource
    parameters: tuple[StudyParameter, ...] = Field(min_length=1, max_length=10000)

    @staticmethod
    def version(fields):
        fields = dict(fields)
        fields["created_at"] = (
            datetime.fromisoformat(fields["created_at"])
            .astimezone(timezone.utc)
            .isoformat()
        )
        return canonical_hash(fields)

    @classmethod
    def publish(cls, app_id, source, parameters, created_at):
        fields = dict(
            schema_version=1,
            app_id=app_id,
            methodology_version=STUDY_METHODS[app_id],
            created_at=created_at.isoformat(),
            source_artifact=source.model_dump(mode="json"),
            parameters=[p.model_dump(mode="json") for p in parameters],
        )
        return cls.model_validate(dict(fields, shortlist_version=cls.version(fields)))

    @model_validator(mode="after")
    def valid(self):
        if (
            self.methodology_version != STUDY_METHODS[self.app_id]
            or self.created_at < self.source_artifact.generated_at
            or any(p.app_id != self.app_id for p in self.parameters)
            or len({p.key for p in self.parameters}) != len(self.parameters)
            or self.shortlist_version
            != self.version(self.model_dump(mode="json", exclude={"shortlist_version"}))
        ):
            raise ValueError("invalid standalone publication identity")
        return self


class StudyCandidate(Wire):
    event_id: str = Field(min_length=1, max_length=200)
    symbol: str
    position_side: Literal["long", "short"]
    activation_date: date
    entry_dates: tuple[date, ...] = Field(min_length=1, max_length=3650)
    exit_date: date
    entry_price: float | None = Field(default=None, gt=0)
    trigger_date: date | None = None
    reference_open: float | None = Field(default=None, gt=0)

    def validate_for(self, p, cutoff):
        twap = p.app_id == "spike-twap"
        if twap:
            s = p.settings
            event_id = (
                "spike-twap-event-"
                + canonical_hash(
                    [
                        STUDY_METHODS[p.app_id],
                        p.symbol,
                        self.trigger_date.isoformat(),
                        s.crash_window_days,
                        identity_number(s.crash_threshold),
                    ]
                )[:20]
                if self.trigger_date
                else None
            )
            expected = tuple(
                self.activation_date + timedelta(days=s.open_entry_delay_days + i)
                for i in range(s.open_entry_split_days)
            )
            valid = (
                self.symbol in s.altcoins
                and self.position_side == "long"
                and self.entry_price is None
                and self.trigger_date is not None
                and s.replay_start_date
                <= self.trigger_date
                < self.activation_date
                <= self.trigger_date + timedelta(days=s.retest_window_days)
                and self.event_id == event_id
                and self.reference_open is None
                and self.entry_dates == expected
            )
        else:
            expected_side = "short" if p.app_id.endswith("-short") else "long"
            if (
                p.app_id == "vol-threshold-directional"
                and self.reference_open is not None
                and self.entry_price is not None
            ):
                expected_side = (
                    "short" if self.reference_open > self.entry_price else "long"
                )
            valid = (
                self.symbol == p.symbol
                and self.position_side == expected_side
                and self.entry_price is not None
                and self.activation_date == cutoff
                and self.entry_dates == (cutoff,)
                and (self.reference_open is not None)
                == (p.app_id == "vol-threshold-directional")
                and self.trigger_date is None
                and self.event_id == canonical_hash([p.key, cutoff.isoformat()])
            )
        if (
            not valid
            or self.activation_date > cutoff
            or self.exit_date != self.entry_dates[-1] + timedelta(days=p.horizon)
        ):
            raise ValueError("standalone candidate identity, side or schedule mismatch")


class StudyResult(Wire):
    schema_version: Literal[1] = 1
    parameter: StudyParameter
    cutoff_date: date
    latest_completed_candle_date: date | None
    state: Literal["LONG", "SHORT", "NO SIGNAL", "UNAVAILABLE"]
    reason_code: Literal[
        "triggered", "not_triggered", "missing_input", "evaluation_error"
    ]
    reason: str = Field(min_length=1, max_length=500)
    candidates: tuple[StudyCandidate, ...] = ()
    input_fingerprint_sha256: str | None = Field(
        default=None, pattern=r"^[0-9a-f]{64}$"
    )

    @property
    def actionable(self):
        target = (
            self.cutoff_date + timedelta(days=1)
            if self.parameter.app_id == "spike-twap"
            else self.cutoff_date
        )
        return tuple(c for c in self.candidates if target in c.entry_dates)

    @model_validator(mode="after")
    def valid(self):
        if self.state == "UNAVAILABLE":
            if self.candidates or self.reason_code not in (
                "missing_input",
                "evaluation_error",
            ):
                raise ValueError("unavailable result cannot authorize capture")
        else:
            if self.latest_completed_candle_date != self.cutoff_date:
                raise ValueError("standalone result must use completed cutoff")
            if (
                self.parameter.app_id == "spike-twap"
                and self.input_fingerprint_sha256 is None
            ):
                raise ValueError(
                    "Spike TWAP result requires its frozen input fingerprint"
                )
            for c in self.candidates:
                c.validate_for(self.parameter, self.cutoff_date)
            if len({(c.event_id, c.symbol) for c in self.candidates}) != len(
                self.candidates
            ):
                raise ValueError("duplicate standalone candidate")
            sides = {c.position_side for c in self.actionable}
            state = (
                "LONG"
                if "long" in sides
                else "SHORT"
                if "short" in sides
                else "NO SIGNAL"
            )
            if self.state != state or self.reason_code != (
                "not_triggered" if not sides else "triggered"
            ):
                raise ValueError("standalone headline differs from candidate evidence")
        return self


class StudyRequest(Wire):
    app_id: StudyAppId
    request_id: str
    shortlist_version: str
    requested_at: AwareDatetime


class StudySnapshot(Wire):
    schema_version: Literal[1] = 1
    run_id: str
    request: StudyRequest
    shortlist: StudyShortlist
    methodology_version: str
    calculated_at: AwareDatetime
    cutoff_date: date
    completion_status: Literal["complete", "partial", "failed"]
    results: tuple[StudyResult, ...]

    @model_validator(mode="after")
    def valid(self):
        unavailable = sum(r.state == "UNAVAILABLE" for r in self.results)
        expected = (
            "failed"
            if unavailable == len(self.results)
            else "partial"
            if unavailable
            else "complete"
        )
        if (
            self.request.app_id != self.shortlist.app_id
            or self.request.shortlist_version != self.shortlist.shortlist_version
            or self.methodology_version != self.shortlist.methodology_version
            or not self.shortlist.created_at
            <= self.request.requested_at
            <= self.calculated_at
            or self.cutoff_date
            != self.calculated_at.astimezone(timezone.utc).date() - timedelta(days=1)
            or [r.parameter for r in self.results] != list(self.shortlist.parameters)
            or any(r.cutoff_date != self.cutoff_date for r in self.results)
            or self.completion_status != expected
        ):
            raise ValueError("standalone snapshot coverage or cutoff mismatch")
        return self

    @property
    def triggered_parameter_count(self):
        return sum(r.state == "LONG" for r in self.results)

    @property
    def short_parameter_count(self):
        return sum(r.state == "SHORT" for r in self.results)

    def markets(self, side):
        return frozenset(
            c.symbol
            for r in self.results
            for c in r.actionable
            if c.position_side == side
        )

    @property
    def triggered_market_count(self):
        return len(self.markets("long"))

    @property
    def short_market_count(self):
        return len(self.markets("short"))
