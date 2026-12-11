import json
from collections import defaultdict

import pytest

from backfill_bitget_legacy_daily import DAY, compare, discardable, ms, parse_daily, plan


def test_parse_daily_uses_quote_currency_turnover_and_requires_it():
    start=ms("2019-07-09T16:00:00Z")
    body=json.dumps({"data":[[str(start),"10","12","9","11","2","22"]]}).encode()
    assert parse_daily(body,"1D",start,start+DAY)=={start:(10.,12.,9.,11.,22.,2.)}
    with pytest.raises(ValueError,match="quote-currency turnover"):
        parse_daily(json.dumps({"data":[[str(start),"10","12","9","11","2"]]}).encode(),"1D",start,start+DAY)
    with pytest.raises(ValueError,match="opening grid"):
        parse_daily(body,"1Dutc",start,start+DAY)


@pytest.mark.parametrize("legacy_volume,expected_status",[(22.,"verified_partial_start"),(44.,"ohlcv_mismatch")])
def test_monthly_verification_accepts_available_quote_discrepancy(legacy_volume,expected_status):
    start=ms("2019-07-01T16:00:00Z"); last=start+2*DAY; stop=last+DAY
    key=("TESTUSDT",start)
    from backfill_bitget_legacy_daily import iso
    wanted={key:{"calendar_end_exclusive_utc":iso(stop)}}
    old={key:dict(zip(("Open","High","Low","Close","Volume"),(10.,12.,9.,11.,legacy_volume)))}
    bars={"1D":defaultdict(dict,{"TESTUSDT":{last:(10.,12.,9.,11.,22.,2.)}}),
          "1Dutc":defaultdict(dict,{"TESTUSDT":{last//DAY*DAY:(10.,12.,9.,11.,22.,2.)}})}
    results=compare(wanted,old,bars,defaultdict(list))
    assert results[0]["status"]==expected_status and discardable(results[0])
    canonical,native,remove,retain=plan(results,bars)
    assert len(canonical)==len(native)==1 and remove=={key} and not retain
    assert native[0]["Volume"]==22. and native[0]["Base volume"]==2.


def test_missing_history_is_not_discardable():
    from backfill_bitget_legacy_daily import iso
    start=ms("2019-07-01T16:00:00Z");key=("TESTUSDT",start)
    wanted={key:{"calendar_end_exclusive_utc":iso(start+DAY)}}
    old={key:dict(zip(("Open","High","Low","Close","Volume"),(10.,12.,9.,11.,22.)))}
    bars={"1D":defaultdict(dict),"1Dutc":defaultdict(dict)}
    result=compare(wanted,old,bars,defaultdict(list))[0]
    assert result["status"]=="no_native_daily_history" and not discardable(result)
