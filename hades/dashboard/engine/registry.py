"""Explicit, read-only inventory. No research imports, discovery or execution."""
from pathlib import Path
from core.study_catalog import STUDY_CATALOG
from .contracts import StrategyMetadata

APP_ROOT = Path(__file__).resolve().parents[1]
REPO_ROOT = APP_ROOT.parents[2]
SOURCES = [
    ('crash-one', 'crash-retest', 'Crash / one shot', '01_crash_one_shot.py', 'Crash-low retest entry study'),
    ('crash-twap', 'crash-retest', 'Crash / TWAP', "hades/" + STUDY_CATALOG["crash-twap"].producer, 'Related split-entry retest study'),
    ('dip', 'dip', 'Dip events', "hades/" + STUDY_CATALOG["dip"].producer, 'Intraday drop and separate volatility threshold research'),
    ('spike', 'spike', 'Spike study', '11_short_term_spike_price.py', 'Universe-dependent spike backtest'),
    ('vol-change', 'vol-change', 'Volatility change', "hades/" + STUDY_CATALOG["low-volatility"].producer, 'Volatility and forward-return study'),
    ('market-context', 'market-context', 'Market volatility', '13_market_iv_proxy_comparison.py', 'Context indicator; no trade mapping'),
    ('reversal', 'reversal', 'BTC reversal', '12_strategy_prediction_15m.py', 'Early excursion and reversal research'),
    ('atr-adx', 'atr-adx', 'ATR / ADX', '22_prediction_atr_adx.py', 'Next-candle direction research'),
    ('doubling', 'doubling', 'ETH doubling', "hades/" + STUDY_CATALOG["spikescope"].producer, 'Rolling event and forward-return research'),
]


def inventory():
    return [StrategyMetadata(strategy_id=sid, family_id=family, name=name,
                source_path='regime research/' + filename, integration='disconnected',
                description=description + '. Not connected / Methodology pending.')
            for sid, family, name, filename, description in SOURCES]
