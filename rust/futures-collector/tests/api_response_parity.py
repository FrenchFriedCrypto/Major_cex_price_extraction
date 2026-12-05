"""Public-response capture and offline Python/Rust adapter/failure comparison.

Capture is opt-in, limited, unauthenticated and never retries restricted
responses. All replay/transport failure injection is offline. No state roots,
credentials, actual legacy prices, or live collector are used.
"""
import argparse
from contextlib import redirect_stdout
from copy import deepcopy
from dataclasses import asdict
import importlib
from io import StringIO
import json
from pathlib import Path
import subprocess
import time
from unittest.mock import patch

import requests
from parity import CRATE, REPO, discovery
import futures_common as ref


def case(name, exchange, operation, now, payload=None, status=200, **extra):
    return dict(name=name,exchange=exchange,operation=operation,now_ms=now,status=status,
                body=json.dumps(payload,separators=(",",":")),**extra)


def synthetic_cases():
    fixture=json.loads((CRATE/"tests/fixtures/provider_replay.json").read_bytes())
    cases=[];now=1795996800000+4*3600000+30000
    for n,s in enumerate(fixture["steps"]):
        if s["op"]=="discover":
            cases.append(case(f"discovery-{s['exchange']}",s["exchange"],"discovery",s["now_ms"],pages=s["pages"]))
        if s["op"]=="candle":
            cases.append(case(f"fixture-candle-{n}",s["exchange"],"candle",s["now_ms"],s["payload"],
                **{k:s[k] for k in ("symbol","interval","start_ms","end_ms")}))
    for ex in ("bybit","mexc","bitget","hyperliquid"):
        for status in (400,401,403,404,418,429,500,503):
            cases.append(case(f"{ex}-HTTP-{status}",ex,"transport",now,{},status=status,retry_after="2.5" if status in (418,429,503) else None))
        cases.append(case(f"{ex}-transport-timeout",ex,"transport",now,status=None))
        malformed=case(f"{ex}-malformed-json",ex,"transport",now);malformed["body"]="{not json";cases.append(malformed)
        # Exercise transport classification through the actual candle adapter.
        base=next(c for c in cases if c["exchange"]==ex and c["operation"]=="candle" and c["interval"]=="5m")
        for status in (401,429,503,None):
            c=deepcopy(base);c.update(name=f"{ex}-candle-transport-{status}",status=status,body="{}");cases.append(c)
        def mutate(name,mutator):
            c=deepcopy(base);payload=json.loads(c["body"]);mutator(payload);c.update(name=f"{ex}-{name}",body=json.dumps(payload));cases.append(c)
        def rowlist(p):return p["result"]["list"] if ex=="bybit" else p["data"] if ex=="bitget" else p if ex=="hyperliquid" else None
        def alter_first(p,index,value):
            if ex=="mexc":p["data"][index][0]=value
            elif ex=="hyperliquid":p[0][index]=value
            else: rowlist(p)[0][index]=value
        def duplicate(p,conflict=False):
            if ex=="mexc":
                for k,a in p["data"].items():a.append(float(a[0])+1 if conflict and k=="amount" else a[0])
            else:
                r=deepcopy(rowlist(p)[0]);idx="v" if ex=="hyperliquid" else 6
                if conflict:r[idx]=str(float(r[idx])+1)
                rowlist(p).append(r)
        mutate("duplicate-identical",lambda p:duplicate(p));mutate("duplicate-conflict",lambda p:duplicate(p,True))
        mutate("nonfinite",lambda p:alter_first(p,"open" if ex=="mexc" else "o" if ex=="hyperliquid" else 1,"NaN"))
        mutate("negative-volume",lambda p:alter_first(p,"amount" if ex=="mexc" else "v" if ex=="hyperliquid" else 6,"-1"))
        mutate("off-grid",lambda p:alter_first(p,"time" if ex=="mexc" else "t" if ex=="hyperliquid" else 0,base["start_ms"]//1000+1 if ex=="mexc" else base["start_ms"]+1))
        if ex=="mexc":mutate("missing-amount",lambda p:p["data"].pop("amount"));mutate("mismatched-arrays",lambda p:p["data"]["high"].pop())
        elif ex in ("bybit","bitget"):mutate("missing-quote-turnover",lambda p:rowlist(p)[0].pop())
        else:mutate("wrong-symbol",lambda p:p[0].update(s="WRONG"));mutate("wrong-close-time",lambda p:p[0].update(T=base["start_ms"]))
    cases.append(case("Bybit-body-10006","bybit","transport",now,{"retCode":10006}))
    cases.append(case("Bybit-HTTP-date","bybit","transport",0,{},status=429,retry_after="Thu, 01 Jan 1970 00:00:12 GMT"))
    for name, mutate in [("repeated-cursor",lambda pages:pages[-1]["result"].update(nextPageCursor=pages[0]["result"]["nextPageCursor"])),
                         ("missing-cursor",lambda pages:pages[-1]["result"].pop("nextPageCursor")),
                         ("duplicate-page-symbol",lambda pages:pages[-1]["result"]["list"].append(pages[0]["result"]["list"][0]))]:
        c=deepcopy(next(c for c in cases if c["name"]=="discovery-bybit"));mutate(c["pages"]);c["name"]="bybit-"+name;cases.append(c)
    return cases


def transport(c):
    url={"bybit":"https://api.bybit.com/v5/market/kline","mexc":"https://contract.mexc.com/api/v1/contract/kline/BTC_USDT","bitget":"https://api.bitget.com/api/v2/mix/market/history-candles","hyperliquid":"https://api.hyperliquid.xyz/info"}[c["exchange"]]
    response=requests.Response();response.status_code=c["status"] or 500;response._content=c["body"].encode("utf8");response.url=url
    if c.get("retry_after") is not None:response.headers["Retry-After"]=c["retry_after"]
    class Limit:
        def __init__(self):self.cooldown=[]
        def acquire(self,*_a):return None
        def block_for(self,s):self.cooldown.append(s)
    lim=Limit();kwargs=dict(max_retries=1,use_inferred_rate_limiter=False,rate_limiter=lim,sleep_func=lambda _:None,wall_clock=lambda:c["now_ms"]/1000)
    with redirect_stdout(StringIO()),patch.object(ref,"service_request_active",return_value=True),patch.object(ref,"_request",side_effect=requests.Timeout("fixture") if c["status"] is None else None,return_value=response):
        result=ref.request_json_result(url,**kwargs)
    if c["exchange"]=="bybit" and result.succeeded and isinstance(result.value,dict) and result.value.get("retCode")==10006:
        module=importlib.import_module("01_futures_bybit")
        with redirect_stdout(StringIO()),patch.object(module,"request_json_outcome",return_value=result),patch.object(module,"service_request_active",return_value=True):
            result=module.request_bybit_kline("fixture",{},sleeper=lambda _:None,rate_limiter=lim)
    return result,lim.cooldown


def status(result):
    return "success" if result.succeeded else "retryable" if result.status.value=="retryable_failure" else "terminal"


def python_result(c):
    if c["operation"]=="discovery" and c.get("pages"):
        # Compare the shared wire model; Python-only opening hints are tested
        # separately in the production collector's discovery/coverage tests.
        try:return {"status":"success","markets":[{k:v for k,v in asdict(m).items() if k not in {"raw_listing","opening_ms"}} for m in discovery(c["exchange"],c["pages"])]}
        except Exception:return {"status":"terminal"}
    outcome,cool=transport(c)
    if c["operation"]=="transport":return dict(status=status(outcome),cooldown=max(cool,default=0))
    if c["operation"]=="discovery":
        if not outcome.succeeded:return {"status":status(outcome)}
        try:return {"status":"success","markets":[{k:v for k,v in asdict(m).items() if k not in {"raw_listing","opening_ms"}} for m in discovery(c["exchange"],[outcome.value])]}
        except Exception:return {"status":"terminal"}
    ex=c["exchange"];m=importlib.import_module(f"01_futures_{ex}")
    hook,val=("request_bybit_kline",outcome) if ex=="bybit" else ("post_info",outcome.value if outcome.succeeded else None) if ex=="hyperliquid" else ("request_json_outcome",outcome)
    with patch.object(m,hook,return_value=val):
        result=m.fetch_klines(c["symbol"],m.INTERVALS[c["interval"]],c["start_ms"],c["end_ms"],**({} if ex=="hyperliquid" else {"strict_volume":True}))
    if not result.succeeded:return {"status":status(result)}
    if not result.rows:return {"status":"empty"}
    try:
        assert c["end_ms"]<=ref.settled_candle_end_ms(c["interval"],c["now_ms"])
        rows=ref.validate_raw_kline_rows(result.rows,symbol=c["symbol"],interval=c["interval"],start_ms=c["start_ms"],end_ms=c["end_ms"],require_full_window=True)
    except Exception as exc:return {"status":"partial" if "incomplete" in str(exc) else "terminal"}
    return {"status":"success","rows":[dict(open_ms=ref.coerce_epoch_ms(r[0]),open=r[1],high=r[2],low=r[3],close=r[4],volume=r[5]) for r in rows]}


def capture():
    """At most three discovery pages and two tiny candle requests/exchange."""
    urls={"bybit":"https://api.bybit.com/v5/market/instruments-info","mexc":"https://contract.mexc.com/api/v1/contract/detail","bitget":"https://api.bitget.com/api/v2/mix/market/contracts","hyperliquid":"https://api.hyperliquid.xyz/info"}
    symbols={"bybit":"BTCUSDT","mexc":"BTC_USDT","bitget":"BTCUSDT","hyperliquid":"BTC"};cases=[];outcomes=[]
    def send(name,ex,op,url,params=None,body=None,**extra):
        try:
            r=requests.request("POST" if body is not None else "GET",url,params=params,json=body,timeout=12,allow_redirects=False)
            c=case(name,ex,op,int(time.time()*1000),status=r.status_code,**extra);c["body"]=r.text;c["retry_after"]=r.headers.get("Retry-After");outcomes.append(dict(name=name,http=r.status_code,bytes=len(r.content)));return c
        except requests.RequestException as exc:
            outcomes.append(dict(name=name,error=type(exc).__name__));return case(name,ex,op,int(time.time()*1000),status=None,**extra)
    for ex in urls:
        params={"category":"linear","status":"Trading","limit":1000} if ex=="bybit" else {"productType":"USDT-FUTURES"} if ex=="bitget" else None
        d=send(f"capture-{ex}-discovery",ex,"discovery",urls[ex],params,dict(type="meta") if ex=="hyperliquid" else None)
        # Do not work around geo restrictions or rate-limit responses.
        if d["status"] is None or d["status"] in (403,418,429,451):cases.append(d);continue
        restricted=False
        if ex=="bybit" and d["status"]==200:
            try:
                pages=[json.loads(d["body"])];cursor=pages[-1].get("result",{}).get("nextPageCursor")
                for index in range(2):
                    if not cursor:break
                    time.sleep(1);page=send(f"capture-bybit-page-{index+2}",ex,"discovery",urls[ex],{**params,"cursor":cursor});
                    if page["status"]!=200:
                        cases.append(page);restricted=True;break
                    pages.append(json.loads(page["body"]));cursor=pages[-1].get("result",{}).get("nextPageCursor")
                    if pages[-1].get("retCode")==10006:restricted=True;break
                d["pages"]=pages
            except (ValueError,TypeError,AttributeError):pass
        cases.append(d)
        if d["status"]!=200 or restricted:continue
        try:parsed=json.loads(d["body"])
        except ValueError:continue
        if ex=="bybit" and isinstance(parsed,dict) and parsed.get("retCode")==10006:continue
        m=importlib.import_module(f"01_futures_{ex}")
        for interval in ("5m","4h"):
            time.sleep(1);now=int(time.time()*1000);end=ref.settled_candle_end_ms(interval,now);start=end-ref.INTERVAL_MS[interval];s=symbols[ex];api=m.INTERVALS[interval]
            url,params,body=(m.KLINE_URL,{"category":"linear","symbol":s,"interval":api,"start":start,"end":end-1,"limit":1000},None) if ex=="bybit" else (f"{m.KLINE_URL}/{s}",{"interval":api,"start":start//1000,"end":(end-1)//1000},None) if ex=="mexc" else (m.KLINE_URL,{"symbol":s,"productType":"USDT-FUTURES","granularity":api,"startTime":str(start),"endTime":str(end),"limit":"200"},None) if ex=="bitget" else (urls[ex],None,{"type":"candleSnapshot","req":{"coin":s,"interval":api,"startTime":start,"endTime":end}})
            c=send(f"capture-{ex}-{interval}",ex,"candle",url,params,body,symbol=s,interval=interval,start_ms=start,end_ms=end);cases.append(c)
            if c["status"] is None or c["status"] in (403,418,429,451):break
            if ex=="bybit":
                try:parsed=json.loads(c["body"])
                except ValueError:break
                if isinstance(parsed,dict) and parsed.get("retCode")==10006:break
    return cases,outcomes


def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument("--binary",type=Path,required=True);p.add_argument("--output",type=Path,required=True)
    source=p.add_mutually_exclusive_group();source.add_argument("--capture",action="store_true");source.add_argument("--replay-fixture",type=Path,help="compare previously saved response bodies without network")
    args=p.parse_args();output=args.output.resolve();output.mkdir(parents=True,exist_ok=False)
    if args.replay_fixture:
        cases=json.loads(args.replay_fixture.read_bytes())["cases"]
        captured=[c for c in cases if c["name"].startswith("capture-")]
        synthetic_count=len(cases)-len(captured);observations=[]
    else:
        cases=synthetic_cases();synthetic_count=len(cases);captured,observations=capture() if args.capture else ([],[]);cases.extend(captured)
    fixture=output/"responses.json";fixture.write_text(json.dumps({"cases":cases},indent=2,ensure_ascii=False)+"\n",encoding="utf8")
    proc=subprocess.run([str(args.binary.resolve(strict=True)),"--config",str(CRATE/"tests/fixtures/config.toml"),"api-probe","--fixture",str(fixture)],check=True,capture_output=True,encoding="utf8");rust=json.loads(proc.stdout)["cases"];results=[];differences=[]
    assert len(rust)==len(cases)
    for c,r in zip(cases,rust):
        py=python_result(c);rs=r["result"];same=py["status"]==rs["status"] and all(py[k]==rs.get(k) for k in ("markets","rows") if k in py)
        if c["operation"]=="transport" and (c["status"] in (403,418,429) or c["name"]=="Bybit-body-10006") and py.get("cooldown",0):same=same and rs["cooldown_seconds"]+1e-9>=min(py["cooldown"],1 if c["name"]=="Bybit-body-10006" else py["cooldown"])
        item=dict(name=c["name"],python=py,rust=rs,matched=same);results.append(item)
        if not same:differences.append(c["name"])
    report=dict(status="passed" if not differences else "failed",synthetic_cases=synthetic_count,captured_cases=len(captured),observations=observations,matched=len(cases)-len(differences),differences=differences,results=results)
    (output/"report.json").write_text(json.dumps(report,indent=2,ensure_ascii=False)+"\n",encoding="utf8");print(json.dumps({k:v for k,v in report.items() if k!="results"},indent=2));assert not differences,differences


if __name__=="__main__":main()
