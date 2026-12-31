"use strict";

// Disposable browser profile and loopback fixture only; never use a user's tab.
const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const {spawn} = require("node:child_process");
const root = path.resolve(process.argv[2]);
const port = Number(process.argv[3]);
const chrome = process.argv[4];
assert(fs.statSync(root).isDirectory() && Number.isInteger(port) && port > 1024);
const profile = path.join(root, "lab-browser-profile");
assert(!fs.existsSync(profile)); fs.mkdirSync(profile);
const child = spawn(chrome,["--headless=new",`--user-data-dir=${profile}`,"--remote-debugging-port=0",
  "--remote-debugging-address=127.0.0.1","--no-first-run","--no-default-browser-check","--disable-background-networking",
  "--window-size=1440,1000","about:blank"],{windowsHide:true,stdio:"ignore"});
const pause = ms => new Promise(resolve=>setTimeout(resolve,ms));
async function until(fn,label,timeout=15000){const end=Date.now()+timeout;while(Date.now()<end){if(await fn())return;await pause(80);}throw Error(`Timed out: ${label}`);}
class CDP{
  constructor(url){this.ws=new WebSocket(url);this.id=0;this.pending=new Map();this.exceptions=[];this.ready=new Promise((res,rej)=>{this.ws.addEventListener("open",res,{once:true});this.ws.addEventListener("error",rej,{once:true});});this.ws.addEventListener("message",({data})=>{const m=JSON.parse(data);if(m.id){const p=this.pending.get(m.id);if(p){this.pending.delete(m.id);m.error?p.reject(Error(m.error.message)):p.resolve(m.result);}}else if(m.method==="Runtime.exceptionThrown")this.exceptions.push(m.params.exceptionDetails.text);});}
  async send(method,params={}){await this.ready;const id=++this.id;return new Promise((resolve,reject)=>{this.pending.set(id,{resolve,reject});this.ws.send(JSON.stringify({id,method,params}));});}
  async evaluate(expression){const result=await this.send("Runtime.evaluate",{expression,returnByValue:true,awaitPromise:true});if(result.exceptionDetails)throw Error(result.exceptionDetails.exception?.description||result.exceptionDetails.text);return result.result.value;}
  close(){this.ws.close();}
}
let cdp;
async function main(){
  const marker=path.join(profile,"DevToolsActivePort");await until(()=>fs.existsSync(marker),"Chrome startup");
  const debuggingPort=fs.readFileSync(marker,"utf8").split(/\r?\n/)[0];
  const tabs=await(await fetch(`http://127.0.0.1:${debuggingPort}/json/list`)).json();
  cdp=new CDP(tabs.find(t=>t.type==="page").webSocketDebuggerUrl);
  await cdp.send("Page.enable");await cdp.send("Runtime.enable");
  const url=`http://127.0.0.1:${port}/`;
  const ev=expression=>cdp.evaluate(expression);
  const click=async selector=>{await until(()=>ev(`!!document.querySelector(${JSON.stringify(selector)})`),selector);await ev(`document.querySelector(${JSON.stringify(selector)}).click()`);};
  const text=async str=>until(()=>ev(`document.body.innerText.includes(${JSON.stringify(str)})`),str);
  const set=async(selector,value)=>{await until(()=>ev(`!!document.querySelector(${JSON.stringify(selector)})`),selector);await ev(`(()=>{const el=document.querySelector(${JSON.stringify(selector)});if(!el)throw Error('Missing input');el.value=${JSON.stringify(value)};el.dispatchEvent(new Event('change',{bubbles:true}));})()`);};
  const visit=async view=>{await ev(`location.hash=${JSON.stringify('#'+view)}`);};
  const snapshot=async name=>{const r=await cdp.send("Page.captureScreenshot",{format:"png",captureBeyondViewport:false});fs.writeFileSync(path.join(root,name),Buffer.from(r.data,"base64"));};
  await cdp.send("Page.navigate",{url});await text("Research overview");await text("Run performance matrix");
  await snapshot("desktop.png");
  await visit("metrics");await text("One observation per completed trade");await text("Stddev %");await text("Completion %");
  await until(()=>ev("document.querySelector('#accounting-mode')?.value==='stop80' && !!document.querySelector('[data-key=stopped_trades]')"),"default stop accounting");
  for (const [mode,label] of [["stop60","−60%"],["stop40","−40%"]]){
    await set('#accounting-mode',mode);
    await text(label+" stop accounting.");
    await until(()=>ev(`document.querySelector('[data-key=stopped_trades]')?.textContent.includes(${JSON.stringify(label)}) && !document.querySelector('#accounting-mode').disabled`),mode+" metrics");
  }
  const accountingReload=await ev("performance.timeOrigin");
  await cdp.send("Page.reload");
  await until(async()=>{try{return (await ev("performance.timeOrigin"))!==accountingReload && await ev("document.querySelector('#accounting-mode')?.value==='stop40' && document.querySelector('[data-key=stopped_trades]')?.textContent.includes('−40%')");}catch(_){return false;}},"persisted stop40 mode");
  await set('#accounting-mode',"original");
  await until(()=>ev("!!document.querySelector('.strategy-metrics-table') && !document.querySelector('[data-key=stopped_trades]')"),"original metrics");
  await set('#accounting-mode',"stop80");
  await until(()=>ev("!!document.querySelector('[data-key=stopped_trades]')"),"restored stop accounting");
  assert(await ev("document.querySelectorAll('.strategy-metrics-table tbody tr').length===2"));
  await click('[data-metrics-coverage]');await text("Missing exits");
  await click('[data-key="stddev_return_pct"]');await until(()=>ev("document.querySelector('[data-key=stddev_return_pct]')?.closest('th').getAttribute('aria-sort')==='descending'"),"metrics sort");
  await set('[data-filter="metrics-minClosed"]',"99999");await text("No parameter sets meet these filters.");
  await set('[data-filter="metrics-minClosed"]',"0");await until(()=>ev("document.querySelectorAll('.strategy-metrics-table tbody tr').length===2"),"metrics reset");
  await ev("document.querySelector('.strategy-metrics-scroll').scrollLeft=1200");
  assert(await ev("document.querySelector('.strategy-metrics-scroll').scrollLeft>0"));await snapshot("metrics-desktop.png");
  await visit("shortlist");await text("No shortlisted results");
  await visit("notes");await text("No notes yet");
  await visit("overview");await click('[data-action="compare-all"]');await text("2 matched parameter sets");
  await click('.compare-table [data-action="add-shortlist"]');await text("Parameter saved to shortlist");
  await click('.compare-table [data-action="parameter-detail"]');await text("Trade evidence");
  assert(await ev("document.querySelector('#editor').open"));
  assert(await ev("document.querySelector('#dialog-body .small-kpis').nextElementSibling.matches('.equity-chart')"),"Equity directly follows parameter summary metrics");
  assert(await ev("!!document.querySelector('.equity-chart svg[role=img] .equity-line')"),"Completed trades render an equity curve");
  assert(await ev("document.querySelector('.equity-chart').innerText.includes('Not compounded')"));
  await snapshot("parameter-equity-desktop.png");
  await cdp.send("Emulation.setDeviceMetricsOverride",{width:390,height:844,deviceScaleFactor:1,mobile:true});
  await until(()=>ev("innerWidth<=392"),"mobile viewport");
  assert(await ev("(()=>{const chart=document.querySelector('.equity-chart'),svg=chart.querySelector('svg');return svg.getBoundingClientRect().width<=chart.clientWidth && chart.getBoundingClientRect().right<=innerWidth;})()"),"Equity chart fits mobile dialog");
  await snapshot("parameter-equity-mobile.png");
  await cdp.send("Emulation.clearDeviceMetricsOverride");
  await cdp.send("Input.dispatchKeyEvent",{type:"keyDown",key:"Escape",code:"Escape",windowsVirtualKeyCode:27});
  await cdp.send("Input.dispatchKeyEvent",{type:"keyUp",key:"Escape",code:"Escape",windowsVirtualKeyCode:27});
  await until(()=>ev("!document.querySelector('#editor').open"),"keyboard closes detail dialog");
  await visit("shortlist");await text("1 saved results");await click('[data-action="edit-shortlist"]');
  await set('[name="label"]',"UI candidate");await set('[name="notes"]',"Verify tail risk");
  await click('#editor button[type="submit"]');await text("UI candidate");await text("Verify tail risk");
  await visit("notes");await click('[data-action="new-note"]');await set('[name="title"]',"Browser finding");await set('[name="body"]',"Observed the matched grid.");await click('#editor button[type="submit"]');await text("Browser finding");
  await click('[data-action="edit-note"]');await until(()=>ev("document.querySelector('#editor').open && document.querySelector('#dialog-title').textContent==='Edit research note'"),"note editor loaded");await set('[name="body"]',"Edited observation");await click('#editor button[type="submit"]');await text("Edited observation");
  await visit("experiments");await click('[data-action="new-experiment"]');await set('[name="name"]',"UI standalone experiment");await set('[name="hypothesis"]',"Repeat schedule without overlap");
  await set('#spec-kind',"combined");await set('[name="spec_json"]',await ev("(async()=>JSON.stringify((await (await fetch('/api/bootstrap')).json()).experiments.find(e=>e.spec.kind==='combined').spec))()"));await click('#editor button[value="save"]');await text("UI standalone experiment");
  await until(()=>ev("[...document.querySelectorAll('.experiment-card')].some(c=>c.innerText.includes('UI standalone experiment'))"),"saved experiment card");
  await ev("[...document.querySelectorAll('.experiment-card')].find(c=>c.innerText.includes('UI standalone experiment')).querySelector('[data-action=run-experiment]').click()");
  await text("Run history");await text("UI standalone experiment");
  await until(()=>ev("document.querySelector('#run-detail')?.innerText.includes('Configurations')"),"UI-triggered run completes",30000);
  assert(await ev("!document.querySelector('#run-history-content').hidden"));
  await click('[data-action="toggle-run-history"]');
  await until(()=>ev("document.querySelector('#run-history-content')?.hidden && document.querySelector('[data-action=toggle-run-history]')?.getAttribute('aria-expanded')==='false' && document.querySelector('#run-detail')?.innerText.includes('Configurations')"),"collapsed history preserves selected run detail after polling settles");
  await snapshot("run-history-collapsed.png");
  const beforeReload=await ev("performance.timeOrigin");
  await cdp.send("Page.reload");
  await until(async()=>{try{return await ev("performance.timeOrigin")!==beforeReload;}catch(_){return false;}},"new page document after reload");
  await text("Run history");await text("Configurations");
  assert(await ev("document.querySelector('#run-history-content').hidden"),"Run history collapse preference persists after reload");
  await ev("document.querySelector('[data-action=toggle-run-history]').focus()");
  assert(await ev("document.activeElement.matches('[data-action=toggle-run-history]')"));
  await cdp.send("Input.dispatchKeyEvent",{type:"keyDown",key:" ",code:"Space",text:" ",unmodifiedText:" ",windowsVirtualKeyCode:32,nativeVirtualKeyCode:32});
  await cdp.send("Input.dispatchKeyEvent",{type:"keyUp",key:" ",code:"Space",windowsVirtualKeyCode:32,nativeVirtualKeyCode:32});
  await until(()=>ev("!document.querySelector('#run-history-content').hidden && document.querySelector('[data-action=toggle-run-history]').getAttribute('aria-expanded')==='true'"),"keyboard expands run history");
  const createdRunId=await ev("location.hash.split('/')[1]");
  const deleteSelector=`[data-action="delete-run"][data-id="${createdRunId}"]`;
  await click(deleteSelector);await text("Permanent deletion");
  await click('#editor [data-action="close-dialog"]');
  assert(await ev(`!!document.querySelector(${JSON.stringify(deleteSelector)})`));
  await click(deleteSelector);await text("Delete run & archived data");
  await click('#editor button[type="submit"]');
  await until(()=>ev(`!document.querySelector(${JSON.stringify(deleteSelector)}) && !document.querySelector('#editor').open`),"confirmed run deletion");
  await text("Run and archived data deleted");
  await visit("experiments");await click('[data-action="new-experiment"]');await set('[name="name"]',"Invalid config");await set('#spec-kind',"crash");await set('[name="spec_json"]',"{bad");await click('#editor button[value="save"]');await text("Invalid JSON:");await click('#editor [data-action="close-dialog"]');
  const beforeFinalReload=await ev("performance.timeOrigin");
  await cdp.send("Page.reload");
  await until(async()=>{try{return await ev("performance.timeOrigin")!==beforeFinalReload;}catch(_){return false;}},"new document after final reload");
  await text("UI standalone experiment");await visit("notes");await text("Edited observation");
  await visit("overview");await click('[data-action="compare-all"]');await text("2 matched parameter sets");
  const dipId=await ev("(async()=> (await (await fetch('/api/runs')).json()).find(r=>r.kind==='dip').id)()");
  await visit("runs/"+dipId);await text("Source cutoff:");await text("intraday-drop");
  assert(await ev("document.querySelector('[data-action=add-compare]').disabled"));
  await set('[data-filter="run-benchmark"]',"MISSINGUSDT");await text("No results for this filter.");
  await set('[data-filter="run-benchmark"]',"AAAUSDT");await text("intraday-drop");
  await click('[data-action="open-metrics"]');await text("Candidate signals");await text("Selected trades");
  assert(await ev("document.querySelector('[data-filter=metrics-benchmark]').closest('label').textContent.trim()==='Symbol'"));
  assert(await ev("!document.querySelector('[data-key=candidates]')"));
  assert(await ev("!document.body.innerText.includes('crossings only:')"));
  await set('#accounting-mode',"stop40");await text("−40% stop accounting.");
  await until(()=>ev("!document.querySelector('#accounting-mode').disabled && document.querySelector('[data-key=stopped_trades]')?.textContent.includes('−40%')"),"Dip stop40 metrics");
  await snapshot("dip-metrics-desktop.png");
  await ev("[...document.querySelectorAll('.strategy-metrics-table tbody tr')].find(r=>r.innerText.includes('intraday-drop')&&r.innerText.includes('Threshold 5%')).querySelector('[data-action=parameter-detail]').click()");
  await text("Trade evidence");await text("Stopped −40% (assumed)");
  assert(await ev("document.querySelector('#editor').open && document.querySelector('#dialog-body .param-summary').innerText.includes('AAAUSDT')"));
  await click('#editor [data-action="close-dialog"]');
  await visit("experiments");await text("Intraday Dip");
  const dipCard="[...document.querySelectorAll('.experiment-card')].find(c=>c.innerText.includes('Intraday Dip'))";
  assert(await ev(`${dipCard}.querySelector('[data-action=run-experiment]').disabled`));
  await ev(`${dipCard}.querySelector('[data-action=edit-experiment]').click()`);
  await text("Intraday study configuration is frozen");
  await set('[name="hypothesis"]',"Dip browser review");await click('#editor button[type="submit"]');await text("Dip browser review");
  await visit("metrics/"+dipId);await text("Selected trades");
  await cdp.send("Emulation.setDeviceMetricsOverride",{width:390,height:844,deviceScaleFactor:1,mobile:true});
  await pause(250);await snapshot("dip-metrics-mobile.png");
  assert(await ev("innerWidth <= 392 && document.documentElement.scrollWidth <= innerWidth+2"),"Dip metrics fit the mobile viewport");
  await cdp.send("Emulation.clearDeviceMetricsOverride");
  await visit("overview");await click('[data-action="compare-all"]');await text("2 matched parameter sets");
  await cdp.send("Emulation.setDeviceMetricsOverride",{width:390,height:844,deviceScaleFactor:1,mobile:true});
  await pause(250);await snapshot("mobile.png");assert(await ev("innerWidth <= 392 && document.documentElement.scrollWidth <= innerWidth+2"),"Responsive layout stays within 390px viewport");
  assert.deepEqual(cdp.exceptions,[]);
  console.log("Verified browser: comparison, shortlist, edit notes, create/run experiment, invalid input, keyboard close, mobile layout.");
}
main().catch(e=>{console.error(e);process.exitCode=1;}).finally(()=>{if(cdp)cdp.close();child.kill();});
