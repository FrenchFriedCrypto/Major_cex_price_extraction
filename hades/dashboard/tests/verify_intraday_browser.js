"use strict";
// Disposable loopback browser acceptance; no attached user Chrome profile.
const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const {spawn} = require("node:child_process");
const root = path.resolve(process.argv[2]);
const port = Number(process.argv[3]);
const permitted = [path.resolve(__dirname, "../../../..", ".tmp"),path.resolve(__dirname,"../.work")];
assert(permitted.some(dir=>root.startsWith(dir + path.sep)) && Number.isInteger(port) && port > 1024 && port < 65536);
const profile = path.join(root, "intraday-test-chrome");
fs.mkdirSync(profile);
const child = spawn("C:\\Program Files\\Google\\Chrome\\Application\\chrome.exe",
  ["--headless=new", "--disable-background-networking", "--no-first-run", "--no-default-browser-check",
   "--remote-debugging-port=0", "--remote-debugging-address=127.0.0.1", "--user-data-dir=" + profile,
   "--window-size=1400,1000", "about:blank"], {windowsHide: true, stdio: "ignore"});
const sleep = ms => new Promise(resolve => setTimeout(resolve, ms));
async function wait(predicate, label) {
  const until = Date.now() + 20000;
  while (Date.now() < until) { try { if (await predicate()) return; } catch {} await sleep(100); }
  throw new Error("Timed out: " + label);
}
let ws, browser;
async function main() {
  const marker = path.join(profile,"DevToolsActivePort");
  await wait(() => fs.existsSync(marker), "owned Chrome startup");
  const [debugPort,browserPath] = fs.readFileSync(marker,"utf8").trim().split(/\r?\n/);
  browser = new WebSocket("ws://127.0.0.1:"+debugPort+browserPath);
  await new Promise((resolve,reject)=>{browser.addEventListener("open",resolve,{once:true});browser.addEventListener("error",reject,{once:true});});
  const targets = await (await fetch("http://127.0.0.1:" + debugPort + "/json/list")).json();
  const target = targets.find(item=>item.type==="page");
  ws = new WebSocket(target.webSocketDebuggerUrl);
  const pending = new Map(), errors = [];
  let seq=0;
  await new Promise((resolve,reject)=>{ws.addEventListener("open",resolve,{once:true});ws.addEventListener("error",reject,{once:true});});
  const call = (method,params={})=>new Promise((resolve,reject)=>{
    const id=++seq;
    const timer=setTimeout(()=>{pending.delete(id);reject(new Error("CDP timeout "+method));},15000);
    pending.set(id,{resolve,reject,timer});ws.send(JSON.stringify({id,method,params}));
  });
  ws.addEventListener("message",({data})=>{
    const msg=JSON.parse(data);
    if(msg.id&&pending.has(msg.id)){const p=pending.get(msg.id);pending.delete(msg.id);clearTimeout(p.timer);msg.error?p.reject(new Error(msg.error.message)):p.resolve(msg.result);}
    if(msg.method==="Runtime.exceptionThrown") errors.push(msg.params.exceptionDetails.text);
    if(msg.method==="Page.javascriptDialogOpening") call("Page.handleJavaScriptDialog",{accept:true});
  });
  const evaluate=async expression=>{
    const response=await call("Runtime.evaluate",{expression,returnByValue:true,awaitPromise:true});
    if(response.exceptionDetails)throw Error(response.exceptionDetails.text);
    return response.result.value;
  };
  const go=async route=>{
    const origin="http://127.0.0.1:"+port;
    const url=new URL(route,origin);
    assert.equal(url.origin,origin);
    await call("Page.navigate",{url:url.href});
    await wait(()=>evaluate("document.readyState==='complete' && location.pathname+location.search==="+JSON.stringify(url.pathname+url.search)),"load "+url.pathname+url.search);
  };
  await call("Runtime.enable");await call("Page.enable");
  for (const app of ["intraday-spike", "intraday-dip-spike-combined"]) {
    const rootPath="/research/"+app;
    await call("Emulation.setDeviceMetricsOverride",{width:1400,height:1000,deviceScaleFactor:1,mobile:false});
    await go(rootPath+"/results?min_closed=0&min_min=&min_mean=&min_median=");
    assert(await evaluate("document.querySelectorAll('.selectable-result').length===2"));
    await evaluate("Array.from(document.querySelectorAll('.selectable-result')).find(r=>r.dataset.key.includes('|0.1|')).focus();true");
    await call("Input.dispatchKeyEvent",{type:"keyDown",key:"Enter",code:"Enter",windowsVirtualKeyCode:13});
    await call("Input.dispatchKeyEvent",{type:"keyUp",key:"Enter",code:"Enter",windowsVirtualKeyCode:13});
    assert(await evaluate("Array.from(document.querySelectorAll('.selectable-result')).find(r=>r.dataset.key.includes('|0.1|')).getAttribute('aria-selected')==='true'"));
    const detail=await evaluate("Array.from(document.querySelectorAll('.selectable-result')).find(r=>r.dataset.key.includes('|0.1|')).querySelector('a').getAttribute('href')");
    await evaluate("document.querySelector('#dip-compare-selected').click();true");
    await wait(()=>evaluate("location.pathname==="+JSON.stringify(rootPath+"/compare")),"scoped comparison");
    await wait(()=>evaluate("document.readyState==='complete' && !!document.querySelector('#dip-compare-form')"),"comparison render");
    assert(await evaluate("!document.body.innerText.includes('another intraday')"));
    await go(detail);
    await evaluate("document.querySelector('.dip-review').click();true");
    await wait(()=>evaluate("document.querySelector('#dip-review-dialog').open"),"review dialog");
    assert(await evaluate("document.activeElement===document.querySelector('#dip-review-form select')"));
    await evaluate("document.querySelector('#dip-review-form select').value='shortlisted';document.querySelector('#dip-review-form textarea').value='Browser acceptance';document.querySelector('#dip-review-form button[type=submit]').click();true");
    await wait(()=>evaluate("!document.querySelector('#dip-review-dialog').open"),"review save");
    await go(rootPath+"/notes");
    assert(await evaluate("!!document.querySelector('#dip-publish-batch:not([disabled])')"));
    await evaluate("document.querySelector('#dip-publish-batch').click();true");
    await wait(()=>evaluate("document.querySelector('#dip-batch-dialog').open"),"publication review");
    await evaluate("document.querySelector('#dip-batch-form button[type=submit]').click();true");
    await wait(()=>evaluate("!!document.querySelector('#dip-deactivate')"),"published snapshot");
    await go(detail.replace('/detail/','/trade-viewer/'));
    await wait(()=>evaluate("!!document.querySelector('#viewer-chart canvas') && document.querySelector('#metric-trades').textContent==='3'"),"trade chart").catch(async error=>{
      console.log(await evaluate("JSON.stringify({url:location.href,text:document.body.innerText,metric:document.querySelector('#metric-trades')?.textContent,audit:document.documentElement.dataset.browserAudit})"));
      console.log(errors);throw error;
    });
    await call("Page.captureScreenshot",{format:"png"}).then(r=>fs.writeFileSync(path.join(root,app+"-desktop.png"),Buffer.from(r.data,"base64")));
    await call("Emulation.setDeviceMetricsOverride",{width:390,height:844,deviceScaleFactor:1,mobile:true});
    await go(rootPath+"/results?min_closed=0&min_min=&min_mean=&min_median=");
    assert(await evaluate("document.documentElement.scrollWidth<=window.innerWidth+2"));
    await call("Page.captureScreenshot",{format:"png"}).then(r=>fs.writeFileSync(path.join(root,app+"-phone.png"),Buffer.from(r.data,"base64")));
    await go(rootPath+"/results?symbols=NONEUSDT&min_closed=0&min_min=&min_mean=&min_median=");
    assert(await evaluate("!document.querySelector('.selectable-result')"));
  }
  await go('/research/dip/overview');
  assert(await evaluate("document.body.innerText.includes('Artifact unavailable')"));
  await go('/portfolio');
  assert(await evaluate("document.body.innerText.includes('Portfolio')"));
  assert.deepEqual(errors,[]);
  console.log("Intraday studies: research, keyboard comparison, review, publication, charts, mobile, empty and unavailable states passed");
}
main().catch(error=>{console.error(error);process.exitCode=1;}).finally(()=>{
  if(ws)ws.close(); if(browser?.readyState===WebSocket.OPEN){browser.send(JSON.stringify({id:1,method:"Browser.close"}));browser.close();} else {child.kill();}
});
