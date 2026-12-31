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
const profile = path.join(root, "combined-test-chrome");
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
    await call("Page.navigate",{url:"http://127.0.0.1:"+port+route});
    await wait(()=>evaluate("document.readyState==='complete' && location.pathname+location.search==="+JSON.stringify(route)),"load "+route);
  };
  await call("Runtime.enable");await call("Page.enable");
  const rootPath="/research/combined-twap-long-short";
  await go(rootPath+"/results");
  assert(await evaluate("document.body.innerText.includes('No matching parameters.')"));
  await go(rootPath+"/results?minimum=0");
  assert(await evaluate("document.querySelectorAll('tbody tr a').length>0"));
  const link=await evaluate("document.querySelector('tbody tr a').getAttribute('href')");
  await go(link);
  await evaluate("document.querySelector('#combined-annotation select').value='shortlisted';document.querySelector('#combined-annotation textarea').value='Browser regression';document.querySelector('#combined-annotation button').click();true");
  await wait(()=>evaluate("document.querySelector('#combined-annotation')?.dataset.version==='1'"),"review save");
  await go(rootPath+"/notes");
  assert(await evaluate("document.querySelector('#combined-publish') && !document.querySelector('#combined-publish').disabled"));
  await evaluate("document.querySelector('#combined-publish').click();true");
  await wait(()=>evaluate("document.body.innerText.includes('Active:')"),"publish");
  await go("/live/combined-twap-long-short");
  assert(await evaluate("!!document.querySelector('#combined-refresh')"));
  await go(rootPath+"/trades");
  const trade=await evaluate("Array.from(document.querySelectorAll('tbody a')).at(-1)?.getAttribute('href')");
  assert(trade);
  await go(rootPath+"/trades"+trade.split("#")[0]);
  await wait(()=>evaluate("!!document.querySelector('#combined-chart canvas')"),"chart");
  await call("Emulation.setDeviceMetricsOverride",{width:390,height:844,deviceScaleFactor:1,mobile:true});
  await go(rootPath+"/results?minimum=0");
  assert(await evaluate("document.documentElement.scrollWidth<=window.innerWidth+2"));
  await call("Input.dispatchKeyEvent",{type:"keyDown",key:"Tab",code:"Tab",windowsVirtualKeyCode:9});
  await call("Input.dispatchKeyEvent",{type:"keyUp",key:"Tab",code:"Tab",windowsVirtualKeyCode:9});
  assert(await evaluate("document.activeElement!==document.body"));
  await go("/research/combined-twap/overview");
  assert(await evaluate("document.body.innerText.includes('Run the standalone producer')"));
  assert.deepEqual(errors,[]);
  console.log("Combined Research, review, publication, Signals, chart, mobile and keyboard: passed");
}
main().catch(error=>{console.error(error);process.exitCode=1;}).finally(()=>{
  if(ws)ws.close(); if(browser?.readyState===WebSocket.OPEN){browser.send(JSON.stringify({id:1,method:"Browser.close"}));browser.close();} else {child.kill();}
});
