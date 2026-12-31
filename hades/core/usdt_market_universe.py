"""Read the saved Spot/Futures USDT price-history universe for research runs."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Literal


RESEARCH_DIR = Path(__file__).resolve().parent
PROJECT_ROOT = RESEARCH_DIR.parents[2]
DEFAULT_PATH = RESEARCH_DIR / "usdt_price_history_markets.json"
DEFAULT_FUTURES_DATA_DIR = PROJECT_ROOT / "Strategies" / "data"
DEFAULT_SPOT_DATA_DIR = DEFAULT_FUTURES_DATA_DIR / "spot"
Market = Literal["spot", "futures"]


def uses_default_candle_root(data_dir: Path, market: Market) -> bool:
    expected = DEFAULT_SPOT_DATA_DIR if market == "spot" else DEFAULT_FUTURES_DATA_DIR
    return Path(data_dir).resolve() == expected.resolve()


def load_usdt_market_symbols(
    market: Market, interval: str, *, path: Path = DEFAULT_PATH
) -> list[str]:
    """Return saved symbols with history at ``interval``; never query DuckDB."""
    if market not in {"spot", "futures"}:
        raise ValueError(f"Unsupported market type: {market!r}")
    try:
        payload = json.loads(Path(path).read_text(encoding="utf-8"))
        if payload["schema_version"] != 1:
            raise ValueError("unsupported schema version")
        markets = payload["markets"][market]
        if not isinstance(markets, dict):
            raise ValueError("market section must be an object")
        symbols = []
        for symbol, intervals in markets.items():
            if (
                not isinstance(symbol, str) or len(symbol) <= 4
                or symbol != symbol.upper() or not symbol.endswith("USDT")
                or not isinstance(intervals, list)
                or any(not isinstance(value, str) for value in intervals)
            ):
                raise ValueError(f"invalid market entry: {symbol!r}")
            if interval in intervals:
                symbols.append(symbol)
        if not symbols:
            raise ValueError(f"no {market} USDT markets with {interval} history")
        return sorted(symbols)
    except (OSError, KeyError, TypeError, json.JSONDecodeError, ValueError) as exc:
        raise ValueError(
            f"Cannot use USDT price-history markets from {path}: {exc}. "
            'Refresh with python "regime research/hades/core/build_usdt_price_history_markets.py".'
        ) from exc
