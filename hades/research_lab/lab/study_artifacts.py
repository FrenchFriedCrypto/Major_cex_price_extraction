"""Research Lab discovery and compatibility imports for study artifacts."""

from core.study_catalog import STUDY_CATALOG
from core.artifacts.study_artifacts import (  # noqa: F401 - compatibility exports
    METHODS, PRICE_KEYS, PRICE_GROUP_KEYS, PRICE_SHORT_KINDS, PRICE_GROUPED_KINDS, PRICE_KINDS,
    PRICE_GROUP_METRICS, ATR_BOTTOM_KINDS, ATR_SHORT_KINDS, ATR_KINDS, ATR_KEYS, ATR_METRICS,
    parameter_keys, parameter_id_sql, read_manifest, trade_query, metrics_query, validate,
)

FILENAMES = (
    STUDY_CATALOG["spikescope"].filename,
    "btc_atr_alt_parameter_sweep.duckdb",
    "btc_atr_alt_bottom_parameter_sweep.duckdb",
    "btc_atr_alt_short_parameter_sweep.duckdb",
    "btc_atr_alt_bottom_short_parameter_sweep.duckdb",
    STUDY_CATALOG["spike-price-short"].filename,
)
SCRIPTS = {
    "price_spike": STUDY_CATALOG["spikescope"].producer,
    "price_spike_all_markets": STUDY_CATALOG["spikescope"].producer,
    "price_spike_short": STUDY_CATALOG["spike-price-short"].producer,
    "price_spike_short_all_markets": STUDY_CATALOG["spike-price-short"].producer,
    "btc_atr_alt": "06_btc_alt_atr.py",
    "btc_atr_alt_bottom": "06a_btc_alt_atr_bottom.py",
    "btc_atr_alt_short": "06b_btc_alt_atr_short.py",
    "btc_atr_alt_bottom_short": "06c_btc_alt_atr_bottom_short.py",
    "spike_atr": "07_spike_atr.py",
}
TITLES = {
    "price_spike": "Price Spike",
    "price_spike_all_markets": "Price Spike · all markets",
    "price_spike_short": "Price Spike · short",
    "price_spike_short_all_markets": "Price Spike · short · all markets",
    "btc_atr_alt": "BTC ATR / Altcoins",
    "btc_atr_alt_bottom": "BTC ATR Bottom / Altcoins",
    "btc_atr_alt_short": "BTC ATR / Altcoins · short",
    "btc_atr_alt_bottom_short": "BTC ATR Bottom / Altcoins · short",
    "spike_atr": "BTC ATR + ADX",
}
