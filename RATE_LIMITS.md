# Public market-data request budgets

The collectors use at most **85% of the CCXT reference pacing rate**. The
remaining 15% is headroom, not a guarantee against exchange-side throttling.
CCXT's [rate-limit manual](https://github.com/ccxt/ccxt/wiki/Manual#rate-limit)
explains the base interval and endpoint-cost model.

For a request with base interval `b` and cost `c`, the target interval is
`b * c / 0.85`. For the futures collector's integer rolling-window budgets,
round down instead of up.

## Futures service (Python and Rust)

| Exchange | Reference | Buffered budget |
| --- | --- | --- |
| [Bybit](https://github.com/ccxt/ccxt/blob/master/ts/src/bybit.ts) | 20 ms × cost 5 = 10 requests/s | 8 requests/s |
| [MEXC](https://github.com/ccxt/ccxt/blob/master/ts/src/mexc.ts) | 50 ms × cost 2 = 10 requests/s | 8 requests/s |
| [Bitget](https://github.com/ccxt/ccxt/blob/master/ts/src/bitget.ts) | 50 ms × cost 1 = 20 requests/s; source also notes a 10/s aggregate limit | 8 requests/s (stricter existing shared-IP cap) |
| [Hyperliquid](https://github.com/ccxt/ccxt/blob/master/ts/src/hyperliquid.ts) | 1,200 weight/minute | 1,020 weight/minute |

MEXC contract discovery (cost 100) is separately limited to one request
every 5.883 seconds or longer. Hyperliquid retains its existing size-dependent
candle weight reservations and refunds, rather than replacing them with the
lower flat CCXT endpoint cost.

Both service TOMLs and their configuration validators enforce these ceilings.
The Bybit service defaults to 4 requests/s (250 ms between starts in Python), below
its 8 requests/s ceiling, following repeated API retCode 10006 responses.
This is a conservative operational starting point, not a guarantee against
throttling; monitor live lag and rate-limit retries before increasing it.
Python workers share a persistent adaptive cooldown for Bybit 10006 and HTTP
429 responses: repeated throttling escalates from 1 to up to 60 seconds
locally, decaying after two throttle-free minutes. Longer provider
`Retry-After` and `X-Bapi-Limit-Reset-Timestamp` delays take precedence,
and the ten-minute service IP-ban cooldown is unchanged.
Python spot/symbol Bybit and Bitget requests use the same on-disk limiter
as Python futures requests. Bitget's three Python service workers share
four requests/s (250 ms between starts); parallel background jobs do not
increase the request budget. Python and Rust collectors have separate state
directories; do not run both as independent collectors on the same IP.

## Legacy spot and reconciliation

The Python HTTP helpers reserve time before each attempt, including retries
and symbol discovery. Processes share a pacing history per market API.

| Market API | Reference candles/s | Buffered requests/s |
| --- | ---: | ---: |
| [Binance spot](https://github.com/ccxt/ccxt/blob/master/ts/src/binance.ts) | 50 | 42.5 |
| Binance futures (1,000 candles) | 4 | 3.4 |
| [Coinbase Exchange](https://github.com/ccxt/ccxt/blob/master/ts/src/coinbaseexchange.ts) | 10 | 8.5 |
| [Gate](https://github.com/ccxt/ccxt/blob/master/ts/src/gate.ts) | 20 | 17 |
| [Bitstamp](https://github.com/ccxt/ccxt/blob/master/ts/src/bitstamp.ts) | 13.33 | 11.33 |
| [HashKey](https://github.com/ccxt/ccxt/blob/master/ts/src/hashkey.ts) | 10 | 8.5 |
| [Kraken](https://github.com/ccxt/ccxt/blob/master/ts/src/kraken.ts) | 0.833 | 0.708 |
| [MEXC spot](https://github.com/ccxt/ccxt/blob/master/ts/src/mexc.ts) | 20 | 17 |
| [OKX historical candles](https://github.com/ccxt/ccxt/blob/master/ts/src/okx.ts) | 9.09 | 7.73 |
| [WEEX historical candles](https://github.com/ccxt/ccxt/wiki/weex) | 2 | 1.7 |
| [BitMart futures](https://developer-pro.bitmart.com/en/futuresv2/#rate-limit) | 6 | 5.1 |
| [CoinW futures](https://www.coinw.market/api-doc/en/futures-trading/market/get-k-line-of-an-instrument) | 10 | 8.5 |

BitMart and CoinW use official exchange endpoint limits where a full CCXT
source definition could not be verified. Binance futures candle costs depend
on request size: 1 through 99 candles, 2 through 499, 5 through 1,000, and
10 above 1,000. Discovery calls use their own higher costs where defined.

These are client-side ceilings; latency, workers, retries and exchange
cooldowns can make realized throughput lower. Deprecated collectors are
not production entrypoints. No live load testing is implied by these values.
