import importlib
from pathlib import Path
import sys

COLLECTOR_DIR = Path(__file__).resolve().parents[1] / "get_futures_data"
if str(COLLECTOR_DIR) not in sys.path:
    sys.path.insert(0, str(COLLECTOR_DIR))

from collector_markets import DiscoveryError, hyperliquid_markets
from usdt_common import update_symbol_files


HOST = "https://api.hyperliquid.xyz"
INFO_ENDPOINT = "/info"
# Source: https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/info-endpoint
INFO_URL = HOST + INFO_ENDPOINT
CSV_FILENAME = "hyperliquid_symbols.csv"


def post_info(payload: dict) -> object | None:
    # Shared weighted IP budget with the continuous and legacy candle paths.
    return importlib.import_module("01_futures_hyperliquid").post_info(payload)


def get_symbols() -> None:
    try:
        markets = hyperliquid_markets(post_info({"type": "meta"}))
    except DiscoveryError as exc:
        print(exc)
        return

    symbols = [market.symbol for market in markets if not market.delisted]
    update_symbol_files(CSV_FILENAME, symbols, preserve_case=True, replace_source=True)


if __name__ == "__main__":
    get_symbols()
