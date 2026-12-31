"""Trusted bindings for the studies exposed by the Hades dashboard.

The mapping order is the Research navigation order. Reading it never opens an
artifact, searches the filesystem, or imports a producer or either web app.
"""

from dataclasses import KW_ONLY, dataclass
from importlib import import_module
from pathlib import Path
from types import MappingProxyType
from typing import Literal

HADES_ROOT = Path(__file__).resolve().parents[1]
OUTPUT_ROOT = HADES_ROOT.parent / "output"


@dataclass(frozen=True)
class ModuleEntryPoint:
    name: str


@dataclass(frozen=True)
class Study:
    label: str
    producer: str | None
    filename: str
    _: KW_ONLY
    live: str | ModuleEntryPoint | None
    calculation: str
    environment: str | None = None
    timeframe: Literal["1d", "5m"] = "1d"
    manual_track: bool = False

    def producer_path(self) -> Path:
        if self.producer is None:
            raise ValueError(f"{self.label} has no active research producer")
        return HADES_ROOT / self.producer

    def live_argv(self) -> list[str]:
        """Return the trusted script or module arguments after the interpreter."""
        if self.live is None:
            raise ValueError("unsupported live-indicator application")
        if isinstance(self.live, ModuleEntryPoint):
            return ["-m", self.live.name]
        return [str((HADES_ROOT / self.live).resolve())]

    def load_calculation(self):
        """Import the calculation implementation only inside an evaluation."""
        return import_module(self.calculation.removesuffix(".py").replace("/", "."))


@dataclass(frozen=True, kw_only=True)
class ExactIdStudy(Study):
    kinds: tuple[str, ...]
    analysis: str | None = None


SPIKE_PRICE = "05_spike_price.py"
SPIKE_PRICE_CORE = "core/spike_price.py"
LOW_VOLATILITY = "03_low_volatile.py"
CRASH_TWAP = "01_crash_twap.py"
COMBINED_LONG = "01b_combined_twap.py"
COMBINED_LONG_SHORT = "01e_combined_twap_crash_long_spike_short.py"
DIP_CORE = "core/dip_study.py"
COMBINED_CORE = "core/combined_twap_core.py"
SHARED_LIVE = ModuleEntryPoint("engine.study_evaluator")

STUDY_CATALOG = MappingProxyType({
    "spikescope": Study(
        "SpikeScope", SPIKE_PRICE, "spike_price_parameter_sweep_trades.duckdb",
        environment="SPIKE_SWEEP_DB_PATH", live=SPIKE_PRICE, calculation=SPIKE_PRICE_CORE, manual_track=True,
    ),
    "low-volatility": Study(
        "Low Volatility", LOW_VOLATILITY, "low_volatility_parameter_sweep.duckdb",
        environment="LOW_VOLATILITY_SWEEP_DB_PATH", live=LOW_VOLATILITY, calculation=LOW_VOLATILITY, manual_track=True,
    ),
    "dip": Study(
        "Dip", "02e_intraday_dip_all_markets.py", "intraday_drop_all_markets_parameter_sweep.duckdb",
        environment="DIP_SWEEP_DB_PATH", live=DIP_CORE, calculation=DIP_CORE, timeframe="5m", manual_track=True,
    ),
    "crash-twap": Study(
        "Crash TWAP", CRASH_TWAP, "crash_twap_parameter_sweep.duckdb",
        environment="CRASH_TWAP_SWEEP_DB_PATH", live=CRASH_TWAP, calculation=CRASH_TWAP, manual_track=True,
    ),
    "intraday-spike": Study(
        "Intraday Spike", None, "intraday_spike_parameter_sweep.duckdb",
        environment="INTRADAY_SPIKE_SWEEP_DB_PATH", live=None, calculation=DIP_CORE, timeframe="5m",
    ),
    "intraday-dip-spike-combined": Study(
        "Intraday Dip + Spike", "02f_intraday_dip_spike_combined_all_markets.py",
        "intraday_dip_spike_combined_all_markets_parameter_sweep.duckdb",
        environment="INTRADAY_DIP_SPIKE_COMBINED_SWEEP_DB_PATH", live=DIP_CORE, calculation=DIP_CORE, timeframe="5m",
    ),
    "combined-twap": Study(
        "Combined TWAP ? Long Only", COMBINED_LONG, "twap_combined/sweep.duckdb",
        live=COMBINED_LONG, calculation=COMBINED_CORE,
    ),
    "combined-twap-long-short": Study(
        "Combined TWAP ? Long/Short", COMBINED_LONG_SHORT, "twap_combined_long_short/sweep.duckdb",
        live=COMBINED_LONG_SHORT, calculation=COMBINED_CORE,
    ),
    "spike-twap": ExactIdStudy(
        "Spike TWAP", "01a_spike_twap.py", "spike_twap/spike_twap_parameter_sweep.duckdb",
        environment="SPIKE_TWAP_SWEEP_DB_PATH", live=SHARED_LIVE, calculation=CRASH_TWAP,
        kinds=("spike",),
    ),
    "vol-threshold": ExactIdStudy(
        "Volatility Threshold (Long)", "02z_vol_threshold_all_markets.py", "vol_threshold_all_markets_parameter_sweep.duckdb",
        environment="VOL_THRESHOLD_ALL_MARKETS_SWEEP_DB_PATH", live=SHARED_LIVE, calculation=DIP_CORE, timeframe="5m",
        kinds=("dip_all_markets",), analysis="vol-threshold",
    ),
    "vol-threshold-directional": ExactIdStudy(
        "Volatility Threshold (Directional)", "02z_vol_threshold_directional_all_markets.py",
        "vol_threshold_directional_all_markets_parameter_sweep.duckdb",
        environment="VOL_THRESHOLD_DIRECTIONAL_SWEEP_DB_PATH", live=SHARED_LIVE, calculation=DIP_CORE, timeframe="5m",
        kinds=("dip_all_markets",), analysis="vol-threshold-directional",
    ),
    "high-volatility-short": ExactIdStudy(
        "High Volatility (Short)", "03b_high_volotile_short.py", "volatility_spike_short_parameter_sweep.duckdb",
        environment="HIGH_VOLATILITY_SHORT_SWEEP_DB_PATH", live=SHARED_LIVE, calculation="core/volatility_study.py",
        kinds=("volatility_spike_short", "volatility_spike_short_all_markets"),
    ),
    "spike-price-short": ExactIdStudy(
        "Price Spike (Short)", "05a_spike_price_short.py", "spike_price_short/spike_price_short_parameter_sweep_trades.duckdb",
        environment="SPIKE_PRICE_SHORT_SWEEP_DB_PATH", live=SHARED_LIVE, calculation=SPIKE_PRICE_CORE,
        kinds=("price_spike_short", "price_spike_short_all_markets"),
    ),
})

EXACT_ID_STUDIES = MappingProxyType({
    app: study for app, study in STUDY_CATALOG.items() if isinstance(study, ExactIdStudy)
})
LIVE_STUDIES = MappingProxyType({app: study for app, study in STUDY_CATALOG.items() if study.live is not None})
