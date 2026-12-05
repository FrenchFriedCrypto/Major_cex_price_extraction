"""Shared market discovery adapters for the legacy and new collectors."""

from dataclasses import dataclass
from typing import Callable

from futures_common import coerce_epoch_ms


class DiscoveryError(ValueError):
    """The market response cannot be used as an authoritative snapshot."""


@dataclass(frozen=True)
class Market:
    native_id: str
    symbol: str
    listing_ms: int | None = None
    product: str = "perpetual"
    settlement: str = "USDT"
    delisted: bool = False
    raw_listing: object = None  # compatibility with the legacy CSV metadata writer
    opening_ms: int | None = None  # separate from the lifecycle identity timestamp


def _records(value, exchange):
    if not isinstance(value, list) or not value:
        raise DiscoveryError(f"{exchange}: missing or empty market list")
    if any(not isinstance(row, dict) for row in value):
        raise DiscoveryError(f"{exchange}: malformed market list")
    return value


def _fields(row, keys, exchange, strict):
    required = [key for key in keys if strict or key != "contractType"]
    if any(key not in row or row[key] is None for key in required):
        raise DiscoveryError(f"{exchange}: incomplete market record")
    if any(not isinstance(row[key], str) or not row[key].strip()
           for key in required if key != "state"):
        raise DiscoveryError(f"{exchange}: malformed market field")
    symbol = row.get("symbol")
    if not isinstance(symbol, str) or not symbol.strip():
        raise DiscoveryError(f"{exchange}: invalid symbol")
    return symbol


def _listing(value):
    try:
        result = coerce_epoch_ms(value)
    except (OverflowError, ValueError, TypeError):
        result = None
    if value not in (None, "", 0, "0", -1, "-1") and result is None:
        raise DiscoveryError("invalid instrument listing time")
    return result


def _unique(markets):
    seen_ids, seen_symbols = set(), set()
    for market in markets:
        if market.native_id in seen_ids or market.symbol in seen_symbols:
            raise DiscoveryError("duplicate instrument or symbol in market snapshot")
        seen_ids.add(market.native_id)
        seen_symbols.add(market.symbol)
    if not any(not market.delisted for market in markets):
        raise DiscoveryError("no eligible active perpetual futures in market snapshot")
    return markets


def fetch_bybit_instruments(request: Callable, url: str, page_limit=1000):
    instruments = []
    cursor = None
    seen_cursors = set()
    seen_symbols = set()
    # A repeated/nonadvancing cursor is not a valid complete snapshot.
    for _ in range(1000):
        params = {"category": "linear", "status": "Trading", "limit": page_limit}
        if cursor:
            params["cursor"] = cursor
        data = request(url, params=params)
        if not isinstance(data, dict) or data.get("retCode") != 0:
            raise DiscoveryError("Bybit instrument request failed")
        result = data.get("result")
        if not isinstance(result, dict) or result.get("category", "linear") != "linear":
            raise DiscoveryError("malformed Bybit instrument result")
        for row in _records(result.get("list"), "bybit"):
            symbol = _fields(row, (), "bybit", True)
            if symbol in seen_symbols:
                raise DiscoveryError("Bybit duplicate symbol across pages")
            seen_symbols.add(symbol)
            instruments.append(row)
        if "nextPageCursor" not in result:
            raise DiscoveryError("Bybit response lacks pagination cursor")
        cursor = result["nextPageCursor"]
        if cursor == "":
            return instruments
        if not isinstance(cursor, str) or cursor in seen_cursors:
            raise DiscoveryError("Bybit invalid or repeated pagination cursor")
        seen_cursors.add(cursor)
    raise DiscoveryError("Bybit pagination limit exceeded")


def bybit_markets(instruments, *, strict=True):
    markets = []
    for row in _records(instruments, "bybit"):
        symbol = _fields(row, ("quoteCoin", "settleCoin", "status", "contractType"), "bybit", strict)
        if not (symbol.endswith("USDT") and row.get("quoteCoin") == "USDT"
                and row.get("settleCoin") == "USDT"
                and row.get("contractType", "LinearPerpetual") == "LinearPerpetual"
                and row.get("status") == "Trading"):
            continue
        raw = row.get("launchTime")
        native = row.get("symbolId")
        if native is not None and (type(native) not in (str, int) or not str(native).strip()):
            raise DiscoveryError("Bybit invalid instrument identifier")
        markets.append(Market(str(native) if native is not None else symbol, symbol,
                              _listing(raw), raw_listing=raw))
    return _unique(markets)


def mexc_markets(payload, *, strict=True):
    if not isinstance(payload, dict) or payload.get("success") is not True:
        raise DiscoveryError("MEXC contract request failed")
    markets = []
    for row in _records(payload.get("data"), "mexc"):
        symbol = _fields(row, ("quoteCoin", "settleCoin", "state"), "mexc", strict)
        if not (symbol.endswith("_USDT") and row.get("quoteCoin") == "USDT"
                and row.get("settleCoin") == "USDT"):
            continue
        state = row.get("state")
        if strict and (type(state) is not int or state not in {0, 1, 2, 3, 4}):
            raise DiscoveryError("MEXC unknown contract state")
        if state not in {0, 1, 2, 3, 4} or (state == 4 and not strict):
            continue
        listing = _listing(row.get("createTime"))
        # An opening long after creation may be a relisting. Only use a
        # nearby, valid opening as a conservative initial-trading hint.
        try:
            opening = _listing(row.get("openingTime"))
        except DiscoveryError:
            opening = None
        if listing is None or opening is None or not 0 < opening - listing <= 86400000:
            opening = None
        markets.append(Market(symbol, symbol, listing, delisted=state in {1, 2, 3},
                              raw_listing=listing, opening_ms=opening))
    return _unique(markets)


def bitget_markets(payload, *, strict=True):
    if not isinstance(payload, dict) or payload.get("code") != "00000":
        raise DiscoveryError("Bitget contract request failed")
    markets = []
    for row in _records(payload.get("data"), "bitget"):
        symbol = _fields(row, ("quoteCoin", "symbolType", "symbolStatus"), "bitget", strict)
        if not (symbol.endswith("USDT") and row.get("quoteCoin") == "USDT"
                and row.get("symbolType") == "perpetual"):
            continue
        status = str(row.get("symbolStatus", "")).lower()
        if strict and status not in {"normal", "listed", "maintain", "limit_open", "restrictedapi", "off"}:
            raise DiscoveryError("Bitget unknown contract state")
        if not strict and status not in {"normal", "listed", "off"}:
            continue
        raw = row.get("launchTime")
        markets.append(Market(symbol, symbol, _listing(raw), delisted=status == "off",
                              raw_listing=raw))
    return _unique(markets)


def hyperliquid_markets(payload):
    """First (native) perp DEX only; identifiers are case-sensitive coin names."""
    if not isinstance(payload, dict):
        raise DiscoveryError("Hyperliquid metadata request failed")
    markets = []
    for row in _records(payload.get("universe"), "hyperliquid"):
        name = row.get("name")
        delisted = row.get("isDelisted", False)
        if (not isinstance(name, str) or not name.strip() or name.startswith("@")
                or "/" in name or ":" in name or type(delisted) is not bool
                or type(row.get("szDecimals")) is not int or row["szDecimals"] < 0):
            raise DiscoveryError("Hyperliquid malformed native perpetual metadata")
        # Native perp collateral/settlement is USDC, and coin is the REST
        # instrument identifier. Do not uppercase or add USDT suffixes.
        markets.append(Market(name, name, settlement="USDC", delisted=delisted))
    return _unique(markets)


def export_legacy_symbols(markets, filename, update_files, update_metadata):
    """Retain existing manual CSV entry points; never export invalid snapshots."""
    active = [market for market in markets if not market.delisted]
    update_files(filename, [market.symbol for market in active])
    update_metadata(filename, {market.symbol: market.raw_listing for market in active
                               if market.listing_ms is not None})
