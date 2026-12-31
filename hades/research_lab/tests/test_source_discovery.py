"""Only outputs of active Hades studies are discovered for import."""

from pathlib import Path
import sys

LAB = Path(__file__).resolve().parents[1]
if str(LAB) not in sys.path:
    sys.path.insert(0, str(LAB))

from lab import artifacts  # noqa: E402


def test_discovery_excludes_retired_producers_even_when_outputs_exist(tmp_path):
    active = {
        "crash_twap_parameter_sweep.duckdb",
        "spike_twap/spike_twap_parameter_sweep.duckdb",
        "twap_combined/sweep.duckdb",
        "twap_combined_long_short/sweep.duckdb",
        "intraday_drop_all_markets_parameter_sweep.duckdb",
        "intraday_dip_spike_combined_all_markets_parameter_sweep.duckdb",
        "vol_threshold_all_markets_parameter_sweep.duckdb",
        "vol_threshold_directional_all_markets_parameter_sweep.duckdb",
        "low_volatility_parameter_sweep.duckdb",
        "volatility_spike_short_parameter_sweep.duckdb",
        "spike_price_parameter_sweep_trades.duckdb",
        "spike_price_short/spike_price_short_parameter_sweep_trades.duckdb",
        "btc_atr_alt_parameter_sweep.duckdb",
        "btc_atr_alt_bottom_parameter_sweep.duckdb",
        "btc_atr_alt_short_parameter_sweep.duckdb",
        "btc_atr_alt_bottom_short_parameter_sweep.duckdb",
        "all_btc_atr_adx_batch_horizon_results_20261206.csv",
    }
    retired = {
        "intraday_drop_parameter_sweep.duckdb",
        "intraday_drop_short_parameter_sweep.duckdb",
        "intraday_spike_parameter_sweep.duckdb",
        "intraday_spike_short_parameter_sweep.duckdb",
        "intraday_dip_spike_combined_parameter_sweep.duckdb",
        "intraday_dip_parameter_sweep.duckdb",
        "vol_threshold_parameter_sweep.duckdb",
        "vol_threshold_short_parameter_sweep.duckdb",
        "vol_threshold_directional_parameter_sweep.duckdb",
        "vol_threshold_short_all_markets_parameter_sweep.duckdb",
        "volatility_spike_parameter_sweep.duckdb",
        "low_volatility_directional_parameter_sweep.duckdb",
        "volatility_spike_directional_parameter_sweep.duckdb",
        "low_spot_volume_parameter_sweep_trades.duckdb",
    }
    for filename in active | retired:
        path = tmp_path / filename
        path.parent.mkdir(parents=True, exist_ok=True)
        path.touch()

    discovered = list(artifacts.existing_sources(tmp_path))
    assert {path.relative_to(tmp_path).as_posix() for path in discovered} == active
    assert len(discovered) == len(active)
