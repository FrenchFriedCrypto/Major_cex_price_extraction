import sys
from pathlib import Path

# Use the same discovery parsers and cross-process request budget as the price collectors.
COLLECTOR_DIR = Path(__file__).resolve().parents[1] / "get_futures_data"
if str(COLLECTOR_DIR) not in sys.path:
    sys.path.insert(0, str(COLLECTOR_DIR))

from futures_common import request_json
from usdt_common import update_symbol_files, update_symbol_listing_metadata
from collector_markets import DiscoveryError, bybit_markets, fetch_bybit_instruments

HOST = "https://api.bybit.com"
INSTRUMENTS_ENDPOINT = "/v5/market/instruments-info"
INSTRUMENTS_URL = HOST + INSTRUMENTS_ENDPOINT
CSV_FILENAME = "bybit_symbols.csv"


def fetch_instruments() -> list[dict]:
    return fetch_bybit_instruments(request_json, INSTRUMENTS_URL)


def get_symbols() -> None:
    try:
        markets = bybit_markets(fetch_instruments())
    except DiscoveryError as exc:
        print(exc)
        return
    symbols = [market.symbol for market in markets if not market.delisted]
    update_symbol_files(CSV_FILENAME, symbols)
    update_symbol_listing_metadata(CSV_FILENAME, {
        market.symbol: market.listing_ms for market in markets
        if not market.delisted and market.listing_ms is not None
    })


if __name__ == "__main__":
    get_symbols()
