"""Stable identities shared by the standalone producers and Hades contracts."""

from datetime import date
from functools import lru_cache
from pathlib import Path

from pydantic import BaseModel, ConfigDict, Field, model_validator
from core.study_catalog import STUDY_CATALOG
from core.transaction_csv import stable_id

ROOT = Path(__file__).resolve().parents[3]
APPS = ("combined-twap", "combined-twap-long-short")
METHODOLOGY = {app: app + "-causal-scheduled-v1" for app in APPS}
COMBINED_GRID = {
    "crash_window_days_grid": "event_window_days",
    "crash_threshold_grid": "threshold",
    "crash_day_volume_top_n_grid": "volume_top_n",
    "retest_window_days_grid": "retest_window_days",
    "retest_tolerances": "retest_tolerance",
    "breadth_thresholds": "breadth_threshold",
    "post_signal_candidate_window_days_grid": "admission_days",
    "open_entry_delay_days_grid": "entry_delay_days",
    "open_entry_split_days_grid": "entry_split_days",
    "forward_windows": "horizon_days",
}
DATA_ROOT = ROOT / "Strategies/data"
OUTPUT_ROOT = ROOT / "regime research/output"


def output_path(app_id):
    if app_id not in APPS:
        raise KeyError(app_id)
    return OUTPUT_ROOT / STUDY_CATALOG[app_id].filename


class Parameter(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, allow_inf_nan=False)
    app_id: str
    benchmark_symbol: str
    altcoins: tuple[str, ...]
    replay_start_date: date
    event_window_days: int = Field(ge=1, le=3650, strict=True)
    threshold: float = Field(gt=0, le=1)
    volume_top_n: int = Field(ge=1, strict=True)
    retest_window_days: int = Field(ge=1, le=3650, strict=True)
    retest_tolerance: float = Field(ge=0, le=1)
    breadth_threshold: float = Field(gt=0, le=1)
    admission_days: int = Field(ge=0, le=3650, strict=True)
    entry_delay_days: int = Field(ge=1, le=3650, strict=True)
    entry_split_days: int = Field(ge=1, le=3650, strict=True)
    horizon_days: int = Field(ge=1, le=3650, strict=True)
    allow_overlapping_events: bool = False

    @model_validator(mode="after")
    def valid(self):
        if self.app_id not in APPS:
            raise ValueError("invalid combined strategy")
        if (
            not self.altcoins
            or tuple(sorted(set(self.altcoins))) != self.altcoins
            or self.benchmark_symbol in self.altcoins
        ):
            raise ValueError(
                "expected nonempty sorted unique universe excluding benchmark"
            )
        for symbol in (*self.altcoins, self.benchmark_symbol):
            if (
                not symbol.isalnum()
                or symbol != symbol.upper()
                or not symbol.endswith("USDT")
                or symbol == "USDT"
            ):
                raise ValueError("invalid USDT instrument")
        return self

    @property
    @lru_cache(maxsize=8192)
    def parameter_id(self):
        return stable_id(
            self.app_id + "-parameter",
            METHODOLOGY[self.app_id],
            self.model_dump(mode="json"),
        )

    @property
    def key(self):
        return self.parameter_id

    @property
    def token(self):
        return self.parameter_id

    @property
    def symbol(self):
        return self.benchmark_symbol
