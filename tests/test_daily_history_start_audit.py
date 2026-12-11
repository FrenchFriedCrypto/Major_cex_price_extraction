import json
from unittest.mock import Mock, call

import pytest
import requests

import audit_daily_history_starts as audit
from audit_daily_history_starts import DAY, classify, millis


MONTH = millis("2023-01-01T00:00:00Z")
ANCHOR = MONTH+2*DAY
PRICES = (10.,12.,9.,11.)
CANDLE = (*PRICES, 100.)


def verdict(*, ex="bybit", month=MONTH, anchor=ANCHOR, meta=None, bars=None, **kwargs):
    return classify(ex,"TEST",month,anchor,PRICES,None,meta or {},
                    bars or {},[],(set(),set()),**kwargs)


def test_matching_anchor_confirms_missing_and_midmonth_can_coexist():
    r=verdict(meta={"launchTime":MONTH+DAY+1000},bars={MONTH+DAY:CANDLE,ANCHOR:CANDLE})
    assert r["verdict"]=="mid-month start plus missing candles"
    assert r["confirmed_missing_utc"]=="2023-01-02"


def test_market_creation_needs_an_observed_trade():
    no_trade=verdict(ex="mexc",meta={"createTime":ANCHOR+1000},bars={ANCHOR:(*PRICES,0.)})
    assert no_trade["listing_evidence"]=="unknown"
    trade=verdict(ex="mexc",meta={"createTime":ANCHOR+1000},bars={ANCHOR:CANDLE})
    assert trade["verdict"]=="mid-month start explains prefix"


def test_reused_symbol_and_corrected_prices_are_not_assumed_to_be_same_candle():
    r=verdict(meta={"launchTime":ANCHOR+DAY},bars={MONTH:CANDLE,ANCHOR:CANDLE})
    assert r["confirmed_missing_days"]==0
    assert r["verdict"]=="identity or price evidence conflicts"
    r=verdict(bars={MONTH:CANDLE,ANCHOR:(2.,3.,1.,2.,100.)})
    assert r["confirmed_missing_days"]==0


def test_observed_history_boundary_is_distinct_from_documented_retention():
    r=verdict(edge=ANCHOR+90*DAY,scanned=True)
    assert r["verdict"]=="before observable symbol history; cause unknown"
    assert verdict(scanned=True)["verdict"]=="no symbol history served"
    assert verdict()["verdict"]=="inconclusive"


def test_intraday_trades_do_not_manufacture_a_daily_bar():
    r=verdict(bars={ANCHOR:CANDLE},intraday={MONTH:CANDLE})
    assert r["verdict"]=="trading confirmed by 4h; daily bar unavailable"
    assert r["confirmed_missing_days"]==0
    assert r["confirmed_traded_days_without_api_daily"]=="2023-01-01"


def test_pre_mainnet_observations_are_not_native_trading_evidence():
    a=millis("2021-08-01T00:00:00Z")
    r=verdict(ex="hyperliquid",month=a,anchor=a+40*DAY,bars={a+40*DAY:(*PRICES,0.)})
    assert r["verdict"]=="predates venue mainnet"


def response(payload, status=200, headers=None):
    result = requests.Response()
    result.status_code = status
    result.headers.update(headers or {})
    result._content = json.dumps(payload).encode()
    return result


@pytest.fixture
def public_api(monkeypatch):
    instances = []
    monkeypatch.setattr(audit.time, "sleep", Mock())
    monkeypatch.setattr(audit, "get_endpoint_rate_limiter", Mock(return_value=None))

    def create(exchange):
        limiter = Mock()
        limiter.register_throttle.side_effect = lambda delay: delay
        monkeypatch.setattr(audit, "get_exchange_rate_limiter", Mock(return_value=limiter))
        monkeypatch.setattr(audit.requests, "Session", Mock())
        api = audit.PublicAPI(exchange, ":memory:")
        api.cache.execute("""CREATE TABLE responses(request TEXT PRIMARY KEY,utc TEXT NOT NULL,
                           http INTEGER NOT NULL,ok INTEGER NOT NULL,sha256 TEXT NOT NULL,body BLOB NOT NULL)""")
        instances.append(api)
        return api

    yield create
    for api in instances:
        api.close()


def test_hyperliquid_reserves_full_weight_per_attempt_and_refunds_raw_count(public_api):
    api = public_api("hyperliquid")
    candles = [{}] * 61
    api.session.post.side_effect = [response({}, 429), response(candles)]
    payload = {"type": "candleSnapshot", "req": {"coin": "BTC"}}

    assert api.request(audit.HL, payload) == candles
    assert api.limiter.acquire.call_args_list == [
        call(audit.HYPERLIQUID_CANDLE_RESERVED_WEIGHT),
        call(audit.HYPERLIQUID_CANDLE_RESERVED_WEIGHT),
    ]
    api.limiter.acquire.return_value.refund_to.assert_called_once_with(
        audit.hyperliquid_candle_weight(len(candles)))
    assert api.request(audit.HL, payload) == candles
    assert api.limiter.acquire.call_count == 2
    assert api.session.post.call_count == 2


def test_hyperliquid_metadata_uses_base_weight(public_api):
    api = public_api("hyperliquid")
    api.session.post.return_value = response({"universe": []})
    api.request(audit.HL, {"type": "meta"})
    api.limiter.acquire.assert_called_once_with(audit.HYPERLIQUID_CANDLE_BASE_WEIGHT)
    api.limiter.acquire.return_value.refund_to.assert_not_called()


@pytest.mark.parametrize("status", [200, 429])
def test_bybit_throttle_honors_reset_header_even_on_final_failure(public_api, monkeypatch, status):
    api = public_api("bybit")
    monkeypatch.setattr(audit.time, "time", lambda: 100.0)
    api.session.get.return_value = response(
        {"retCode": 10006}, status,
        {"Retry-After": "0.5", "X-Bapi-Limit-Reset-Timestamp": "115000"})
    with pytest.raises(audit.ApiError):
        api.request(audit.BYBIT+"kline", {})
    assert api.limiter.acquire.call_args_list == [call(1)] * 3
    assert api.limiter.register_throttle.call_args_list == [call(15.0)] * 3
    assert audit.time.sleep.call_args_list == [call(15.0)] * 2


def test_bybit_forbidden_uses_engine_ip_cooldown(public_api):
    api = public_api("bybit")
    api.session.get.side_effect = [response({}, 403, {"Retry-After": "2"}),
                                   response({"retCode": 0})]
    api.request(audit.BYBIT+"kline", {})
    api.limiter.block_for.assert_called_once_with(audit.BYBIT_FORBIDDEN_COOLDOWN_SECONDS)
    audit.time.sleep.assert_called_once_with(audit.BYBIT_FORBIDDEN_COOLDOWN_SECONDS)


def test_mexc_contract_discovery_shares_endpoint_budget_and_cooldown(public_api):
    api = public_api("mexc")
    endpoint = Mock()
    audit.get_endpoint_rate_limiter.return_value = endpoint
    api.session.get.side_effect = [response({"code": 510, "success": False}, headers={"Retry-After": "7.5"}),
                                   response({"code": 0, "success": True, "data": []})]
    assert api.instruments() == {}
    audit.get_endpoint_rate_limiter.assert_called_once_with("https://contract.mexc.com/api/v1/contract/detail")
    assert endpoint.acquire.call_count == 2
    assert api.limiter.acquire.call_args_list == [call(1)] * 2
    endpoint.block_for.assert_called_once_with(7.5)
    api.limiter.register_throttle.assert_called_once_with(7.5)


def test_main_reads_validated_collector_budgets(monkeypatch, tmp_path):
    config = tmp_path/"collector.toml"
    config.write_text('[storage]\ndata_directory = "data"\n'
                      '[scheduling.rate_budgets]\nbybit = 3\nmexc = 5\nhyperliquid = 900\n',
                      encoding="utf-8")
    configure = Mock()
    monkeypatch.setattr(audit, "configure_exchange_rate_limits", configure)
    monkeypatch.setattr(audit, "cohort", Mock(return_value=("snapshot", {})))
    monkeypatch.setattr(audit, "report", Mock())
    monkeypatch.setattr(audit.sys, "argv", ["audit", "--config", str(config),
                                           "--output", str(tmp_path/"output")])
    audit.main()
    configure.assert_called_once_with({"bybit": 3, "mexc": 5, "bitget": 4, "hyperliquid": 900})
