import time

from spot_common import Candle, parse_common_args, request_json, run_exchange


EXCHANGE = "bybit"
SYMBOLS_CSV = "bybit_symbols.csv"
HOST = "https://api.bybit.com"
KLINE_ENDPOINT = "/v5/market/kline"
# Source: https://bybit-exchange.github.io/docs/v5/market/kline
KLINE_URL = HOST + KLINE_ENDPOINT
INTERVALS = {
    "1m": "1",
    "5m": "5",
    "15m": "15",
    "1h": "60",
    "4h": "240",
    "12h": "720",
    "1d": "D",
}
PREFERRED_SYMBOLS = ("BTCUSDT", "ETHUSDT")
REQUEST_LIMIT = 1000
RATE_LIMIT_RETCODE = 10006
BYBIT_MAX_RATE_LIMIT_RETRIES = 8
BYBIT_RATE_LIMIT_RETRY_SLEEP_SECONDS = 1.0


def is_bybit_rate_limit_response(data: object) -> bool:
    return isinstance(data, dict) and data.get("retCode") == RATE_LIMIT_RETCODE


def request_bybit_kline(symbol: str, params: dict) -> object | None:
    data = None
    for attempt in range(1, BYBIT_MAX_RATE_LIMIT_RETRIES + 1):
        data = request_json(KLINE_URL, params=params)
        if not is_bybit_rate_limit_response(data):
            return data

        delay_seconds = BYBIT_RATE_LIMIT_RETRY_SLEEP_SECONDS * attempt
        if attempt < BYBIT_MAX_RATE_LIMIT_RETRIES:
            print(
                f"[RETRY] Bybit rate limit for {symbol}. Attempt "
                f"{attempt}/{BYBIT_MAX_RATE_LIMIT_RETRIES}; sleeping {delay_seconds:g}s."
            )
            time.sleep(delay_seconds)
        else:
            print(
                f"[ERROR] Bybit rate limit persisted for {symbol} "
                f"after {BYBIT_MAX_RATE_LIMIT_RETRIES} attempts."
            )

    return data


def fetch_candles(symbol: str, api_interval: str, start_ms: int, end_ms: int, limit: int) -> list[Candle]:
    params = {
        "category": "spot",
        "symbol": symbol,
        "interval": api_interval,
        "start": start_ms,
        "end": end_ms,
        "limit": min(limit, REQUEST_LIMIT),
    }
    data = request_bybit_kline(symbol, params)
    if not isinstance(data, dict):
        print(f"Unexpected Bybit response format for {symbol}: {data}")
        return []
    if data.get("retCode") != 0:
        print(f"Bybit API error for {symbol}: {data.get('retCode')} {data.get('retMsg')}")
        return []

    result = data.get("result", {})
    rows = result.get("list", []) if isinstance(result, dict) else []
    if not isinstance(rows, list):
        print(f"Unexpected Bybit candle format for {symbol}: {data}")
        return []

    candles: list[Candle] = []
    for item in rows:
        if not isinstance(item, list) or len(item) < 6:
            print(f"[WARN] Bad Bybit row for {symbol}: {item!r}")
            continue
        candles.append(Candle(int(item[0]), item[1], item[2], item[3], item[4], item[5]))
    return candles


def main() -> None:
    print(f"Now running {EXCHANGE}_get spot data script", flush=True)

    run_exchange(
        EXCHANGE,
        SYMBOLS_CSV,
        INTERVALS,
        fetch_candles,
        PREFERRED_SYMBOLS,
        REQUEST_LIMIT,
        parse_common_args(),
    )


if __name__ == "__main__":
    main()
