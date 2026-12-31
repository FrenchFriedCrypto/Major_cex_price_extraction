"""Validated editable research definitions; no arbitrary commands or paths."""

from datetime import date, datetime, timedelta, timezone
import math
from typing import Annotated, Literal

from pydantic import AfterValidator, BaseModel, ConfigDict, Field, model_validator

from core.combined_twap_identity import COMBINED_GRID, METHODOLOGY as COMBINED_METHODS  # noqa: F401


class Input(BaseModel):
    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)


PositiveDays = Annotated[int, Field(strict=True, ge=1, le=3650)]
NonnegativeDays = Annotated[int, Field(strict=True, ge=0, le=3650)]
PositiveFraction = Annotated[float, Field(strict=True, gt=0, le=1)]
Tolerance = Annotated[float, Field(strict=True, ge=0, le=1)]
Magnitude = Annotated[float, Field(strict=True, gt=0, le=100)]
def normalize_symbol(value: str) -> str:
    value = value.strip().upper()
    if not value or any(c.isspace() or not c.isprintable() or c in "/\\" for c in value):
        raise ValueError("Invalid Binance symbol")
    return value


Symbol = Annotated[str, Field(min_length=1, max_length=80), AfterValidator(normalize_symbol)]
ObjectId = Annotated[str, Field(pattern=r"^[a-zA-Z0-9_-]{1,100}$")]
ReviewStatus = Literal["untested", "investigating", "promising", "rejected"]

GRID_FIELDS = ("crash_window_days", "crash_threshold", "crash_day_volume_top_n",
               "retest_window_days", "post_signal_candidate_window_days",
               "open_entry_delay_days", "open_entry_split_days")
LIST_FIELDS = ("retest_tolerances", "breadth_thresholds", "forward_windows")


def yesterday() -> date:
    return datetime.now(timezone.utc).date() - timedelta(days=1)


class GridSpec(Input):
    start_date: date = date(2020, 1, 1)
    end_date: date = Field(default_factory=yesterday)
    benchmark_symbols: list[Symbol] = Field(default_factory=lambda: ["BTCUSDT", "ETHUSDT"], min_length=1, max_length=20)
    exclude_symbols: list[Symbol] = Field(default_factory=list, max_length=2000)
    crash_window_days_grid: list[PositiveDays] = Field(default_factory=lambda: [30, 60], min_length=1, max_length=30)
    crash_threshold_grid: list[Magnitude] = Field(default_factory=lambda: [.15, .25], min_length=1, max_length=30)
    crash_day_volume_top_n_grid: list[PositiveDays] = Field(default_factory=lambda: [10, 20, 50], min_length=1, max_length=30)
    retest_window_days_grid: list[PositiveDays] = Field(default_factory=lambda: [60, 90], min_length=1, max_length=30)
    post_signal_candidate_window_days_grid: list[NonnegativeDays] = Field(default_factory=lambda: [3, 7], min_length=1, max_length=30)
    open_entry_delay_days_grid: list[PositiveDays] = Field(default_factory=lambda: [1, 3], min_length=1, max_length=30)
    open_entry_split_days_grid: list[PositiveDays] = Field(default_factory=lambda: [1, 3, 7], min_length=1, max_length=30)
    retest_tolerances: list[Tolerance] = Field(default_factory=lambda: [.01, .02], min_length=1, max_length=30)
    breadth_thresholds: list[PositiveFraction] = Field(default_factory=lambda: [.6, .7], min_length=1, max_length=30)
    forward_windows: list[PositiveDays] = Field(default_factory=lambda: [60, 90], min_length=1, max_length=30)
    allow_overlapping_events: bool = False
    workers: int = Field(default=4, ge=1, le=20, strict=True)

    @model_validator(mode="before")
    @classmethod
    def discard_legacy_universe(cls, values):
        if isinstance(values, dict) and "altcoins" in values:
            values = {key: value for key, value in values.items() if key != "altcoins"}
        return values

    @model_validator(mode="after")
    def validate_grid(self):
        if self.end_date < self.start_date or self.end_date > yesterday():
            raise ValueError("Use a valid historical date range ending on or before yesterday UTC")
        if self.kind in {"crash", "combined"} and getattr(self, "return_mode", "simple") == "simple" and max(self.crash_threshold_grid) > 1:
            raise ValueError("Simple crash/combined thresholds are magnitudes between 0 and 1")
        lists = [*self.grid_values(), self.benchmark_symbols, self.exclude_symbols]
        if any(len(values) != len(set(values)) for values in lists):
            raise ValueError("Grid and symbol lists cannot contain duplicates")
        if math.prod(len(values) for values in self.grid_values()) * len(self.benchmark_symbols) > 50_000:
            raise ValueError("Grid exceeds 50,000 benchmark/parameter combinations; narrow it before running")
        return self

    def grid_values(self):
        return [getattr(self, key + "_grid") for key in GRID_FIELDS] + [getattr(self, key) for key in LIST_FIELDS]

class SweepSpec(GridSpec):
    kind: Literal["crash", "spike"]
    fill_missing_prices: bool = False
    return_mode: Literal["simple", "log"] = "simple"
    basket_notional: float = Field(default=10000, gt=0, le=1e12)

    def producer_config(self) -> dict:
        config = self.model_dump(mode="json", exclude={"kind", "workers"})
        if self.kind == "crash":
            config["crash_threshold_grid"] = [-v for v in config["crash_threshold_grid"]]
        return config


# Map Lab's common research grid to the standalone producer's neutral names.
COMBINED_POLICY_APPS = {"long_only": "combined-twap", "crash_long_spike_short": "combined-twap-long-short"}


class CombinedSpec(GridSpec):
    kind: Literal["combined"] = "combined"
    position_policy: Literal["long_only", "crash_long_spike_short"] = "long_only"
    crash_threshold_grid: list[PositiveFraction] = Field(default_factory=lambda: [.25, .35, .5], min_length=1, max_length=30)
    crash_day_volume_top_n_grid: list[PositiveDays] = Field(default_factory=lambda: [10, 20], min_length=1, max_length=30)
    retest_tolerances: list[Tolerance] = Field(default_factory=lambda: [.02, .05], min_length=1, max_length=30)
    breadth_thresholds: list[PositiveFraction] = Field(default_factory=lambda: [.6], min_length=1, max_length=30)
    workers: int = Field(default=1, ge=1, le=20, strict=True)

    @property
    def app_id(self):
        return COMBINED_POLICY_APPS[self.position_policy]

    def producer_grid(self):
        return {target: getattr(self, source) for source, target in COMBINED_GRID.items()}

    def producer_args(self):
        args = ["--start-date", self.start_date.isoformat(), "--end-date", self.end_date.isoformat(),
                "--benchmarks", ",".join(self.benchmark_symbols), "--exclude-symbols", ",".join(self.exclude_symbols),
                "--workers", str(self.workers)]
        for key, values in self.producer_grid().items():
            args.extend(["--" + key.replace("_", "-"), ",".join(map(str, values))])
        if self.allow_overlapping_events:
            args.append("--allow-overlapping-events")
        return args


def retired_definition(spec):
    """Historical replay definitions remain readable but are not executable."""
    return spec.get("kind") == "combined" and (
        "crash_run_id" in spec or "spike_run_id" in spec or "open_lookback_days" in spec
        or spec.get("position_policy") not in COMBINED_POLICY_APPS
    )


class DipImportSpec(Input):
    """Frozen producer configuration; Dip is imported, not scheduled by the Lab."""

    kind: Literal["dip", "dip_all_markets"] = "dip"
    parameter_grid: dict
    source_cutoff_utc: datetime
    universe_mode: Literal["all_symbols", "single_symbol"]
    symbols_in_scope: int = Field(ge=0, strict=True)


class LowVolatilityImportSpec(Input):
    """Frozen daily percentile study configuration, imported from its producer."""

    kind: Literal["low_volatility", "low_volatility_all_markets", "volatility_spike", "volatility_spike_all_markets",
                  "volatility_spike_short", "volatility_spike_short_all_markets",
                  "low_volatility_directional", "low_volatility_directional_all_markets",
                  "volatility_spike_directional", "volatility_spike_directional_all_markets"] = "low_volatility"
    parameter_grid: dict
    source_cutoff_utc: datetime
    universe: dict
    symbols_in_scope: int = Field(ge=0, strict=True)


class StudyImportSpec(Input):
    """Frozen price-spike and BTC ATR research reports."""

    kind: Literal["price_spike", "price_spike_all_markets", "price_spike_short", "price_spike_short_all_markets", "btc_atr_alt", "btc_atr_alt_bottom", "btc_atr_alt_short", "btc_atr_alt_bottom_short", "spike_atr"]
    parameter_grid: dict
    generated_at_utc: datetime
    provenance: dict


ExperimentSpec = Annotated[SweepSpec | CombinedSpec | DipImportSpec | LowVolatilityImportSpec | StudyImportSpec,
                           Field(discriminator="kind")]


class ExperimentInput(Input):
    name: str = Field(min_length=1, max_length=120)
    hypothesis: str = Field(default="", max_length=12000)
    status: ReviewStatus = "untested"
    spec: ExperimentSpec

    @model_validator(mode="after")
    def validate_name(self):
        self.name = self.name.strip()
        if not self.name:
            raise ValueError("Experiment name cannot be blank")
        return self


class ShortlistInput(Input):
    run_id: ObjectId
    parameter_id: str = Field(min_length=1, max_length=150)
    status: ReviewStatus = "promising"
    label: str = Field(default="", max_length=120)
    notes: str = Field(default="", max_length=12000)


class NoteInput(Input):
    title: str = Field(min_length=1, max_length=160)
    body: str = Field(default="", max_length=50000)
    experiment_id: ObjectId | None = None
    run_id: ObjectId | None = None

    @model_validator(mode="after")
    def validate_title(self):
        self.title = self.title.strip()
        if not self.title:
            raise ValueError("Note title cannot be blank")
        return self
