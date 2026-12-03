import sys
from pathlib import Path

# Use the same discovery parsers and cross-process request budget as the price collectors.
COLLECTOR_DIR = Path(__file__).resolve().parents[1] / "get_futures_data"
if str(COLLECTOR_DIR) not in sys.path:
    sys.path.insert(0, str(COLLECTOR_DIR))

from futures_common import request_json
from usdt_common import update_symbol_files, update_symbol_listing_metadata
from collector_markets import DiscoveryError, bitget_markets

HOST = "https://api.bitget.com"
CONTRACTS_ENDPOINT = "/api/v2/mix/market/contracts"
CONTRACTS_URL = HOST + CONTRACTS_ENDPOINT
CSV_FILENAME = "bitget_symbols.csv"


def get_symbols() -> None:
    try:
        markets = bitget_markets(request_json(CONTRACTS_URL, params={"productType": "USDT-FUTURES"}), strict=False)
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
