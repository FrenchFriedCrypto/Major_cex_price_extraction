"use strict";

// Exercise the real local UI with generated artifacts and a disposable profile.
const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const {spawn} = require("node:child_process");
const root = path.resolve(process.argv[2]), port = Number(process.argv[3]);
assert(fs.statSync(root).isDirectory() && Number.isInteger(port) && port > 1024);
const profile = path.join(root, "volatility-browser-profile");
assert(!fs.existsSync(profile)); fs.mkdirSync(profile);
const child = spawn(process.argv[4], ["--headless=new", `--user-data-dir=${profile}`, "--remote-debugging-port=0",
  "--remote-debugging-address=127.0.0.1", "--no-first-run", "--no-default-browser-check",
  "--disable-background-networking", "--window-size=1440,1000", "about:blank"], {windowsHide:true, stdio:"ignore"});
const pause = ms => new Promise(resolve=>setTimeout(resolve,ms));
async function until(fn,label){const end=Date.now()+15000;while(Date.now()<end){if(await fn())return;await pause(80);}throw Error(`Timed out: ${label}`);}
class CDP {
  constructor(url){this.ws=new WebSocket(url);this.id=0;this.pending=new Map();this.exceptions=[];this.ready=new Promise((res,rej)=>{this.ws.addEventListener("open",res,{once:true});this.ws.addEventListener("error",rej,{once:true});});this.ws.addEventListener("message",({data})=>{const m=JSON.parse(data);if(m.id){const p=this.pending.get(m.id);if(p){this.pending.delete(m.id);m.error?p.reject(Error(m.error.message)):p.resolve(m.result);}}else if(m.method==="Runtime.exceptionThrown")this.exceptions.push(m.params.exceptionDetails.text);});}
  async send(method,params={}){await this.ready;const id=++this.id;return new Promise((resolve,reject)=>{this.pending.set(id,{resolve,reject});this.ws.send(JSON.stringify({id,method,params}));});}
  async evaluate(expression){const r=await this.send("Runtime.evaluate",{expression,returnByValue:true,awaitPromise:true});if(r.exceptionDetails)throw Error(r.exceptionDetails.exception?.description||r.exceptionDetails.text);return r.result.value;}
  close(){this.ws.close();}
}
let cdp;
async function main(){
  const marker=path.join(profile,"DevToolsActivePort");await until(()=>fs.existsSync(marker),"Chrome startup");
  const debugPort=fs.readFileSync(marker,"utf8").split(/\r?\n/)[0];
  const tabs=await(await fetch(`http://127.0.0.1:${debugPort}/json/list`)).json();
  cdp=new CDP(tabs.find(t=>t.type==="page").webSocketDebuggerUrl);
  await cdp.send("Page.enable");await cdp.send("Runtime.enable");
  const ev=expression=>cdp.evaluate(expression);
  const text=str=>until(()=>ev(`document.body.innerText.includes(${JSON.stringify(str)})`),str);
  const click=async selector=>{await until(()=>ev(`!!document.querySelector(${JSON.stringify(selector)})`),selector);await ev(`document.querySelector(${JSON.stringify(selector)}).click()`);};
  const set=async(selector,value)=>{await ev(`(()=>{const el=document.querySelector(${JSON.stringify(selector)});el.value=${JSON.stringify(value)};el.dispatchEvent(new Event('change',{bubbles:true}));})()`);};
  const visit=view=>ev(`location.hash=${JSON.stringify('#'+view)}`);
  const snapshot=async name=>{const r=await cdp.send("Page.captureScreenshot",{format:"png",captureBeyondViewport:false});fs.writeFileSync(path.join(root,name),Buffer.from(r.data,"base64"));};
  await cdp.send("Page.navigate",{url:`http://127.0.0.1:${port}/`});
  const pooledDaily=["low_volatility_all_markets","low_volatility_directional_all_markets","volatility_spike_directional_all_markets","volatility_spike_all_markets","volatility_spike_short_all_markets"].includes(process.argv[5]);
  const directionalVolatility=["low_volatility_directional","low_volatility_directional_all_markets","volatility_spike_directional","volatility_spike_directional_all_markets"].includes(process.argv[5]);
  const shortVolatility=["volatility_spike_short","volatility_spike_short_all_markets"].includes(process.argv[5]);
  const highVolatility=["volatility_spike","volatility_spike_all_markets","volatility_spike_directional","volatility_spike_directional_all_markets"].includes(process.argv[5])||shortVolatility;
  const dailyVolatility=process.argv[5]==="low_volatility"||pooledDaily||highVolatility||directionalVolatility;
  const allMarkets=process.argv[5]==="all_markets";
  const additionalStudies=process.argv[5]==="additional_studies";
  const shortPrice=process.argv[5]==="price_spike_short_all_markets";
  const pooledPrice=process.argv[5]==="price_spike_all_markets"||shortPrice;
  const expectedRuns=dailyVolatility||pooledPrice?"1":allMarkets?"2":additionalStudies?"6":"3";
  const archived=directionalVolatility||(highVolatility&&!shortVolatility)||!process.argv[5];
  if(archived){
    await until(()=>ev(`document.querySelector('#nav-runs')?.textContent===${JSON.stringify(expectedRuns)}`),"previously archived runs");
  }else{
    await text("No completed runs.");
  }
  await click('[data-action="import"]');
  await until(()=>ev(`document.querySelector('#nav-runs').textContent===${JSON.stringify(expectedRuns)} && !document.querySelector('[data-action=import]').disabled`),"imported volatility runs");
  const runs=await ev("(async()=>{const runs=await(await fetch('/api/runs')).json();return Promise.all(runs.map(async r=>await(await fetch('/api/runs/'+r.id)).json()));})()");
  if(pooledPrice){
    const run=runs.find(r=>r.kind===(shortPrice?"price_spike_short_all_markets":"price_spike_all_markets"));assert(run);
    const script=shortPrice?"05a_spike_price_short.py":"05_spike_price.py";
    const prefix=shortPrice?"pooled-price-short":"pooled-price";
    await visit("experiments");await text(script);await text(shortPrice?"Price Spike · short · all markets":"Price Spike · all markets");
    await click(`[data-action="edit-experiment"][data-id="${run.experiment_id}"]`);
    await text(`Run ${script} externally`);
    await click('#editor [data-action="close-dialog"]');
    await visit("runs/"+run.id);await text("Coverage: 2 / 3 markets");
    assert(await ev("!document.querySelector('[data-filter=run-benchmark]')"));
    await click('[data-action="open-metrics"]');await text("24 matching parameter sets.");
    await text("Passes original return filters");await text("Fails original return filters or unavailable");
    assert(await ev("!document.querySelector('[data-filter=metrics-benchmark]')"));
    const param=await ev(`(async()=>{const data=await(await fetch('/api/runs/${run.id}/results')).json();return data.rows.find(r=>r.settings.window_days===3&&r.settings.target_return_pct===10&&r.settings.forward_days===2).parameter_id;})()`);
    await click(`[data-action="parameter-detail"][data-param="${param}"]`);await text("Trade evidence");
    await until(()=>ev("!!document.querySelector('.equity-line')"),"pooled price equity");
    await text("All markets · Price Spike");
    assert(await ev(`[...document.querySelectorAll('#dialog-body tbody tr')].every(r=>r.children[1].innerText==='${shortPrice?"short":"long"}')`));
    assert(await ev("!document.querySelector('#dialog-body').innerText.includes('undefined')"));
    if(shortPrice)assert(await ev("document.querySelector('#dialog-body .param-summary').innerText.includes('short')"));
    assert.deepEqual(await ev("[...new Set([...document.querySelectorAll('#dialog-body tbody tr')].map(r=>r.children[0].innerText))].sort()"),["AAAUSDT","BBBUSDT"]);
    await snapshot(prefix+"-desktop.png");
    await click('#editor [data-action="add-shortlist"]');await text("Saved");
    await cdp.send("Emulation.setDeviceMetricsOverride",{width:390,height:844,deviceScaleFactor:1,mobile:true});
    await until(()=>ev("innerWidth<=392"),"pooled price mobile");
    assert(await ev("document.documentElement.scrollWidth<=innerWidth+2"));
    assert(await ev("document.querySelector('#dialog-body .notice').scrollWidth<=document.querySelector('#dialog-body .notice').clientWidth"));
    await snapshot(prefix+"-mobile.png");
    await cdp.send("Emulation.clearDeviceMetricsOverride");
    await ev("document.querySelector('#editor [data-action=close-dialog]').focus()");
    assert(await ev("document.activeElement.matches('[data-action=close-dialog]')"));
    await cdp.send("Input.dispatchKeyEvent",{type:"keyDown",key:"Escape",code:"Escape",windowsVirtualKeyCode:27});
    await cdp.send("Input.dispatchKeyEvent",{type:"keyUp",key:"Escape",code:"Escape",windowsVirtualKeyCode:27});
    await until(()=>ev("!document.querySelector('#editor').open"),"pooled price keyboard close");
    await visit("shortlist");await text("1 saved results");
    await click('[data-action="import"]');
    await until(()=>ev("!document.querySelector('[data-action=import]').disabled"),"repeat pooled price import");
    assert.equal(await ev("document.querySelector('#nav-runs').textContent"),"1");
    assert.deepEqual(cdp.exceptions,[]);
    return;
  }
  if(additionalStudies){
    assert.deepEqual(runs.map(r=>r.kind).sort(),["btc_atr_alt","btc_atr_alt_bottom","btc_atr_alt_bottom_short","btc_atr_alt_short","price_spike","spike_atr"]);
    for(const [kind,script,title] of [["price_spike","05_spike_price.py","Price Spike"],["btc_atr_alt","06_btc_alt_atr.py","BTC ATR / Altcoins"],["btc_atr_alt_bottom","06a_btc_alt_atr_bottom.py","BTC ATR Bottom / Altcoins"],["btc_atr_alt_short","06b_btc_alt_atr_short.py","BTC ATR / Altcoins"],["btc_atr_alt_bottom_short","06c_btc_alt_atr_bottom_short.py","BTC ATR Bottom / Altcoins"],["spike_atr","07_spike_atr.py","BTC ATR + ADX"]]){
      const run=runs.find(r=>r.kind===kind);
      await visit("experiments");await text(script);
      await click(`[data-action="edit-experiment"][data-id="${run.experiment_id}"]`);
      await text(`Run ${script} externally`);
      await click('#editor [data-action="close-dialog"]');
      await visit("runs/"+run.id);
      if(kind==="spike_atr"){
        await text("Select Original accounting above.");
        await set('#accounting-mode',"original");
      }
      await text("Generated:");
      assert(await ev("document.querySelector('[data-action=add-compare]').disabled"));
      await click('[data-action="open-metrics"]');await text(`${run.summary.parameter_count} matching parameter sets.`);
      if(kind.startsWith("btc_atr_alt")){
        await text("BTC entry ATR %");await text("Aggregate ATR change %");
        if(kind.startsWith("btc_atr_alt_bottom"))await text("bottom 1 of");
        if(kind.endsWith("_short"))await text("Altcoins · short");
        assert(await ev("!document.querySelector('[data-filter=metrics-benchmark]')"));
      }else{
        await set('[data-filter="metrics-benchmark"]',"UNKNOWN");await text("No parameter sets meet these filters.");
        await set('[data-filter="metrics-benchmark"]',"AAAUSDT");
        await text(`${kind==="price_spike"?4:4} matching parameter sets.`);
      }
      const param=await ev(`(async()=>{const data=await(await fetch('/api/runs/${run.id}/results?benchmark=${kind.startsWith("btc_atr_alt")?"":"AAAUSDT"}')).json();return data.rows.sort((a,b)=>b.metrics.closed_trades-a.metrics.closed_trades)[0].parameter_id;})()`);
      await click(`[data-action="parameter-detail"][data-param="${param}"]`);await text("Trade evidence");
      assert(await ev("document.querySelector('#editor').open && !document.querySelector('#dialog-body').innerText.includes('undefined')"));
      if(kind==="spike_atr"){
        await text("This CSV contains summary statistics only");
        assert(await ev("!document.querySelector('.equity-line') && !document.querySelector('#dialog-body table')"));
      }else{
        await until(()=>ev("!!document.querySelector('.equity-line')"),"native study equity");
        assert(await ev(`[...document.querySelectorAll('#dialog-body tbody tr')].every(r=>r.children[1].innerText==='${kind.endsWith("_short")?"short":"long"}')`));
      }
      if(kind==="spike_atr")await snapshot("additional-studies-desktop.png");
      if(kind.startsWith("btc_atr_alt")&&kind!=="btc_atr_alt")await snapshot(kind+"-desktop.png");
      await click('#editor [data-action="add-shortlist"]');await text("Saved");
      await cdp.send("Emulation.setDeviceMetricsOverride",{width:390,height:844,deviceScaleFactor:1,mobile:true});
      await until(()=>ev("innerWidth<=392"),"study mobile viewport");
      assert(await ev("document.documentElement.scrollWidth<=innerWidth+2"));
      assert(await ev("document.querySelector('#dialog-body .notice').scrollWidth<=document.querySelector('#dialog-body .notice').clientWidth"));
      if(kind==="spike_atr")await snapshot("additional-studies-mobile.png");
      if(kind.startsWith("btc_atr_alt")&&kind!=="btc_atr_alt")await snapshot(kind+"-mobile.png");
      await cdp.send("Emulation.clearDeviceMetricsOverride");
      await ev("document.querySelector('#editor [data-action=close-dialog]').focus()");
      assert(await ev("document.activeElement.matches('[data-action=close-dialog]')"));
      await cdp.send("Input.dispatchKeyEvent",{type:"keyDown",key:"Escape",code:"Escape",windowsVirtualKeyCode:27});
      await cdp.send("Input.dispatchKeyEvent",{type:"keyUp",key:"Escape",code:"Escape",windowsVirtualKeyCode:27});
      await until(()=>ev("!document.querySelector('#editor').open"),"study keyboard close");
    }
    await visit("shortlist");await text("6 saved results");
    await click('[data-action="edit-shortlist"]');await text("Edit shortlisted result");
    assert(await ev("!document.querySelector('#dialog-body').innerText.includes('undefined')"));
    await click('#editor [data-action="close-dialog"]');
    await click('[data-action="import"]');
    await until(()=>ev("!document.querySelector('[data-action=import]').disabled"),"repeat study import");
    assert.equal(await ev("document.querySelector('#nav-runs').textContent"),"6");
    assert.deepEqual(cdp.exceptions,[]);
    console.log("Verified price-spike, BTC ATR and summary CSV imports, settings, metrics, equity availability, filters, shortlist, keyboard and mobile.");
    return;
  }
  if(allMarkets){
    assert(runs.every(r=>r.kind==="dip_all_markets"));
    for(const run of runs){
      const combined=run.spec.parameter_grid.analyses[0]==="intraday-dip-spike-combined";
      const script=combined?"02f_intraday_dip_spike_combined_all_markets.py":"02e_intraday_dip_all_markets.py";
      await visit("experiments");await text(script);await text("All markets pooled");
      await click(`[data-action="edit-experiment"][data-id="${run.experiment_id}"]`);
      await text("Intraday study configuration is frozen");
      assert(await ev(`document.querySelector('#dialog-body').innerText.includes(${JSON.stringify(script)})`));
      await click('#editor [data-action="close-dialog"]');
      await visit("runs/"+run.id);await text("Source cutoff:");await text("Coverage: 3 / 4 markets");
      assert(await ev("document.querySelector('[data-action=add-compare]').disabled"));
      assert(await ev("!document.querySelector('[data-filter=run-benchmark]')"));
      await click('[data-action="open-metrics"]');await text("4 matching parameter sets.");
      await text("Meets group minimum");await text("Below group minimum or unavailable");
      await text("Gross PnL USDT");
      assert(await ev("!document.querySelector('[data-filter=metrics-benchmark]')"));
      assert(await ev("document.querySelector('.strategy-metrics-table').innerText.includes('Yes') && document.querySelector('.strategy-metrics-table').innerText.includes('No')"));
      await click('[data-metrics-coverage]');await text("Markets in scope");await text("Markets skipped");
      const param=await ev(`(async()=>{const data=await(await fetch('/api/runs/${run.id}/results')).json();return data.rows.find(r=>r.settings.threshold_fraction===0.1&&r.settings.horizon_days===2).parameter_id;})()`);
      await click(`[data-action="parameter-detail"][data-param="${param}"]`);await text("Trade evidence");
      await until(()=>ev("document.querySelector('#editor').open && !!document.querySelector('.equity-line')"),"pooled equity");
      assert(await ev("document.querySelector('#dialog-body .param-summary').innerText.includes('All markets') && !document.querySelector('#dialog-body .param-summary').innerText.includes('undefined')"));
      assert.deepEqual(await ev("[...new Set([...document.querySelectorAll('#dialog-body tbody tr')].map(r=>r.children[0].innerText))].sort()"),["AAAUSDT","BBBUSDT"]);
      if(combined){await text("dip trigger");await text("spike trigger");await snapshot("all-markets-desktop.png");}
      await click('#editor [data-action="add-shortlist"]');await text("Saved");
      await cdp.send("Emulation.setDeviceMetricsOverride",{width:390,height:844,deviceScaleFactor:1,mobile:true});
      await until(()=>ev("innerWidth<=392"),"all-market mobile viewport");
      assert(await ev("document.documentElement.scrollWidth<=innerWidth+2"));
      assert(await ev("document.querySelector('.equity-chart svg').getBoundingClientRect().width<=document.querySelector('.equity-chart').clientWidth"));
      if(combined)await snapshot("all-markets-mobile.png");
      await cdp.send("Emulation.clearDeviceMetricsOverride");
      await ev("document.querySelector('#editor [data-action=close-dialog]').focus()");
      assert(await ev("document.activeElement.matches('[data-action=close-dialog]')"));
      await cdp.send("Input.dispatchKeyEvent",{type:"keyDown",key:"Escape",code:"Escape",windowsVirtualKeyCode:27});
      await cdp.send("Input.dispatchKeyEvent",{type:"keyUp",key:"Escape",code:"Escape",windowsVirtualKeyCode:27});
      await until(()=>ev("!document.querySelector('#editor').open"),"all-market keyboard close");
    }
    await visit("shortlist");await text("2 saved results");await text("Coverage: 3 / 4 markets");
    await click('[data-action="import"]');
    await until(()=>ev("!document.querySelector('[data-action=import]').disabled"),"repeat all-market import");
    assert.equal(await ev("document.querySelector('#nav-runs').textContent"),"2");
    assert.deepEqual(cdp.exceptions,[]);
    console.log("Verified all-market imports, pooled identities, coverage, minimums, PnL, equity, symbol/trigger evidence, shortlist, keyboard and mobile layout.");
    return;
  }
  if(dailyVolatility){
    const run=runs.find(r=>r.kind===process.argv[5]);assert(run);
    const script=shortVolatility?"03b_high_volotile_short.py":highVolatility||directionalVolatility?null:"03_low_volatile.py";
    const title=highVolatility?"High Volatility":"Low Volatility";
    const screenshotPrefix=directionalVolatility?(highVolatility?"high-volatility-directional":"low-volatility-directional"):shortVolatility?"high-volatility-short":highVolatility?"high-volatility":"low-volatility";
    await visit("experiments");await text(script||"retired from Lab source discovery");
    assert(await ev("document.querySelector('[data-action=run-experiment]').disabled"));
    await click(`[data-action="edit-experiment"][data-id="${run.experiment_id}"]`);
    await text(script?`Run ${script} externally`:"retired from Lab source discovery");
    await click('#editor [data-action="close-dialog"]');
    await visit("runs/"+run.id);await text("Source cutoff:");await text(highVolatility?"Top 15% (rank ≥ 85%)":"Bottom 100%");
    assert(await ev("document.querySelector('[data-action=add-compare]').disabled"));
    await click('[data-action="open-metrics"]');await text("Original baseline mean %");await text("Excess vs orig. baseline (pp)");
    assert(await ev("document.querySelector('.strategy-metrics-table').innerText.includes(' pp')"));
    if(pooledDaily){
      assert(await ev("!document.querySelector('[data-filter=metrics-benchmark]')"));
      await text("Coverage: 2 / 3 markets");await text("Meets group minimum");
      await text(`${run.summary.parameter_count} matching parameter sets.`);
    }else{
      assert(await ev("document.querySelector('[data-filter=metrics-benchmark]').closest('label').textContent.trim()==='Symbol'"));
      await set('[data-filter="metrics-benchmark"]',"SHORTUSDT");await text("No parameter sets meet these filters.");
      await set('[data-filter="metrics-benchmark"]',"AAAUSDT");await text("Original baseline mean %");
    }
    const horizon=Math.min(...run.spec.parameter_grid.forward_horizon_days);
    const param=await ev(`(async()=>{const data=await(await fetch('/api/runs/${run.id}/results')).json();return data.rows.find(r=>r.settings.volatility_window_days===2&&r.settings.percentile_threshold_pct===${highVolatility?85:100}&&r.settings.forward_horizon_days===${horizon}).parameter_id;})()`);
    await click(`[data-action="parameter-detail"][data-param="${param}"]`);await text("Trade evidence");
    await until(()=>ev("document.querySelector('#editor').open && !!document.querySelector('.equity-line')"),"low-volatility equity");
    assert(await ev("document.querySelector('#dialog-body .param-summary').innerText.includes('volatility window 2d')"));
    if(highVolatility){
      assert(await ev("document.querySelector('#dialog-body .param-summary').innerText.includes('High Volatility') && !document.querySelector('#dialog-body .param-summary').innerText.includes('Bottom')"));
    }
    if(directionalVolatility){
      assert.deepEqual(await ev("[...new Set([...document.querySelectorAll('#dialog-body tbody tr')].map(r=>r.children[1].innerText))].sort()"),["long","short"]);
      await text("Reference open (3d):");
      await text("Short if 3-day-ago open > signal close, otherwise long");
    }else assert(await ev(`[...document.querySelectorAll('#dialog-body tbody tr')].every(r=>r.children[1].innerText==='${shortVolatility?"short":"long"}')`));
    if(shortVolatility)assert(await ev("document.querySelector('#dialog-body .param-summary').innerText.includes('short')"));
    if(pooledDaily){
      assert(await ev("document.querySelector('#dialog-body .param-summary').innerText.includes('All markets')"));
      assert.deepEqual(await ev("[...new Set([...document.querySelectorAll('#dialog-body tbody tr')].map(r=>r.children[0].innerText))].sort()"),["AAAUSDT","BBBUSDT"]);
    }
    await text("immature");await snapshot(screenshotPrefix+"-desktop.png");
    await click('#editor [data-action="add-shortlist"]');await text("Saved");
    await cdp.send("Emulation.setDeviceMetricsOverride",{width:390,height:844,deviceScaleFactor:1,mobile:true});
    await until(()=>ev("innerWidth<=392"),"low-volatility mobile viewport");
    assert(await ev("document.documentElement.scrollWidth<=innerWidth+2"));
    assert(await ev("document.querySelector('#dialog-body .notice').scrollWidth<=document.querySelector('#dialog-body .notice').clientWidth"),"Long parameter ID wraps inside the mobile dialog");
    assert(await ev("document.querySelector('.equity-chart svg').getBoundingClientRect().width<=document.querySelector('.equity-chart').clientWidth"));
    await snapshot(screenshotPrefix+"-mobile.png");
    await cdp.send("Emulation.clearDeviceMetricsOverride");
    await ev("document.querySelector('#editor [data-action=close-dialog]').focus()");
    assert(await ev("document.activeElement.matches('[data-action=close-dialog]')"));
    await cdp.send("Input.dispatchKeyEvent",{type:"keyDown",key:"Escape",code:"Escape",windowsVirtualKeyCode:27});
    await cdp.send("Input.dispatchKeyEvent",{type:"keyUp",key:"Escape",code:"Escape",windowsVirtualKeyCode:27});
    await until(()=>ev("!document.querySelector('#editor').open"),"low-volatility keyboard close");
    await visit("shortlist");await text("1 saved results");await text(title);
    await click('[data-action="import"]');
    await until(()=>ev("!document.querySelector('[data-action=import]').disabled"),"repeat low-volatility import");
    assert.equal(await ev("document.querySelector('#nav-runs').textContent"),"1");
    assert.deepEqual(cdp.exceptions,[]);
    console.log("Verified low-volatility import, settings, baseline/excess metrics, filters, equity, trades, shortlist, keyboard and mobile layout.");
    return;
  }
  for(const analysis of ["vol-threshold","vol-threshold-short","vol-threshold-directional"]){
    const run=runs.find(r=>r.spec.parameter_grid.analyses[0]===analysis);assert(run,analysis);
    await visit("experiments");await text("retired from Lab source discovery");
    await click(`[data-action="edit-experiment"][data-id="${run.experiment_id}"]`);
    await text("Intraday study configuration is frozen");
    await text("retired from Lab source discovery");
    await click('#editor [data-action="close-dialog"]');
    await visit("metrics/"+run.id);await text("8 matching parameter sets.");
    await set('[data-filter="metrics-benchmark"]',"MISSINGUSDT");await text("No parameter sets meet these filters.");
    await set('[data-filter="metrics-benchmark"]',"AAAUSDT");await text("8 matching parameter sets.");
    const param=await ev(`(async()=>{const data=await(await fetch('/api/runs/${run.id}/results')).json();return data.rows.find(r=>r.settings.threshold_fraction===0.05&&r.settings.signal_mode==='day-close'&&!r.settings.crossings_only).parameter_id;})()`);
    await click(`[data-action="parameter-detail"][data-param="${param}"]`);await text("Trade evidence");
    await until(()=>ev("document.querySelector('#editor').open && !!document.querySelector('.equity-line')"),"volatility equity and trades");
    const sides=await ev("[...document.querySelectorAll('#dialog-body tbody tr')].map(r=>r.children[1].innerText.trim())");
    if(analysis==="vol-threshold-directional"){
      assert.deepEqual(sides,["short","long","long","short"]);
      assert(await ev("document.querySelector('#dialog-body .param-summary').innerText.includes('long / short')"));
      await text("Reference open (3d): 100");
      assert(await ev("document.querySelector('#dialog-body tbody tr').children[2].innerText.includes('2024-01-01')"));
      await snapshot("volatility-directional-desktop.png");
      await ev("document.querySelector('#editor').scrollTop=document.querySelector('#editor').scrollHeight");
      await snapshot("volatility-directional-trades-desktop.png");
      await ev("document.querySelector('#editor').scrollTop=0");
      await cdp.send("Emulation.setDeviceMetricsOverride",{width:390,height:844,deviceScaleFactor:1,mobile:true});
      await until(()=>ev("innerWidth<=392"),"mobile viewport");
      assert(await ev("document.documentElement.scrollWidth<=innerWidth+2"));
      assert(await ev("document.querySelector('.equity-chart svg').getBoundingClientRect().width<=document.querySelector('.equity-chart').clientWidth"));
      await snapshot("volatility-directional-mobile.png");
      await ev("document.querySelector('#editor').scrollTop=document.querySelector('#editor').scrollHeight");
      await snapshot("volatility-directional-trades-mobile.png");
      await cdp.send("Emulation.clearDeviceMetricsOverride");
    }else assert(sides.every(side=>side===(analysis.endsWith("-short")?"short":"long")));
    await ev("document.querySelector('#editor [data-action=close-dialog]').focus()");
    assert(await ev("document.activeElement.matches('[data-action=close-dialog]')"));
    await cdp.send("Input.dispatchKeyEvent",{type:"keyDown",key:"Escape",code:"Escape",windowsVirtualKeyCode:27});
    await cdp.send("Input.dispatchKeyEvent",{type:"keyUp",key:"Escape",code:"Escape",windowsVirtualKeyCode:27});
    await until(()=>ev("!document.querySelector('#editor').open"),"keyboard closes dialog");
  }
  await click('[data-action="import"]');
  await until(()=>ev("!document.querySelector('[data-action=import]').disabled"),"repeat import completes");
  assert.equal(await ev("document.querySelector('#nav-runs').textContent"),"3");
  assert.deepEqual(cdp.exceptions,[]);
  console.log("Verified volatility imports, producer guidance, metrics, directions, reference evidence, equity, keyboard and mobile layout.");
}
main().catch(e=>{console.error(e);process.exitCode=1;}).finally(()=>{if(cdp)cdp.close();child.kill();});
