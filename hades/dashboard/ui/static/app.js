'use strict';
// Read-only local QA diagnostics. No telemetry is transmitted.
const browserAudit={errors:[],externalRequests:[],resourceCount:0};
function publishAudit(){document.documentElement.dataset.browserAudit=JSON.stringify(browserAudit)}
window.addEventListener('error',e=>{browserAudit.errors.push(e.message||'Resource load failed');publishAudit()});
window.addEventListener('unhandledrejection',e=>{browserAudit.errors.push(String(e.reason));publishAudit()});
window.addEventListener('securitypolicyviolation',e=>{browserAudit.errors.push('CSP: '+e.effectiveDirective+' '+e.blockedURI+' '+e.sourceFile+':'+e.lineNumber);publishAudit()});
new PerformanceObserver(list=>{for(const r of list.getEntries()){browserAudit.resourceCount++;const url=new URL(r.name,location.href);if(['http:','https:'].includes(url.protocol)&&url.origin!==location.origin)browserAudit.externalRequests.push(url.href)}publishAudit()}).observe({type:'resource',buffered:true});
publishAudit();
const view=document.body.dataset.view, mode=document.body.dataset.mode, section=document.querySelector('#section');
const csrf=document.querySelector('meta[name="csrf-token"]').content;
const stateKey=`hades:${mode}:${view}`;
let saved={};try{saved=JSON.parse(sessionStorage.getItem(stateKey)||'{}')}catch{}
let page=saved.page||1, busy=false, timer, failures=0, lastFetch=null;
const expanded=new Set(saved.expanded||[]);
const controls=['search','status','intent','group','freshness'];
for(const id of controls){const el=document.getElementById(id);if(el&&saved[id]!==undefined)el.value=saved[id]}
function persist(){const data={page,expanded:[...expanded]};for(const id of controls){const el=document.getElementById(id);if(el)data[id]=el.value}sessionStorage.setItem(stateKey,JSON.stringify(data))}
function params(){const p=new URLSearchParams({page:String(page)});for(const id of controls){const el=document.getElementById(id);if(el?.value)p.set(id==='search'?'q':id,el.value)}return p}
function toast(message){const el=document.querySelector('#toast');el.textContent=message;el.hidden=false;clearTimeout(el.timer);el.timer=setTimeout(()=>el.hidden=true,9000)}
function error(message){const el=document.querySelector('#error-banner');el.textContent=message;el.hidden=false;const dialog=document.querySelector('dialog[open]');if(dialog){let feedback=dialog.querySelector('.dialog-error');if(!feedback){feedback=document.createElement('div');feedback.className='error dialog-error';feedback.setAttribute('role','alert');dialog.prepend(feedback)}feedback.textContent=message}}
function schedule(){clearTimeout(timer);if(!document.hidden&&document.querySelector('#polling').checked)timer=setTimeout(()=>refresh(),Math.min(120000,15000*2**failures))}
function formatTimes(){for(const el of section.querySelectorAll('time')){const d=new Date(el.dateTime);if(!isNaN(d)) {el.textContent=new Intl.DateTimeFormat('en-GB',{timeZone:'Asia/Kuala_Lumpur',day:'2-digit',month:'short',hour:'2-digit',minute:'2-digit',second:'2-digit',hour12:false}).format(d);el.title=el.dateTime+' · displayed in Asia/Kuala_Lumpur'}}}
function freshness(){if(lastFetch){const seconds=Math.max(0,Math.floor((Date.now()-lastFetch)/1000));document.querySelector('#freshness-label').textContent=`Stored view updated ${seconds}s ago${document.hidden?' · paused':failures?' · retry backoff':''}`}}
function setExpanded(id,open){const row=[...section.querySelectorAll('[data-detail-row]')].find(r=>r.dataset.detailRow===id);if(!row)return;row.hidden=!open;for(const b of section.querySelectorAll('[data-detail]'))if(b.dataset.detail===id){b.setAttribute('aria-expanded',String(open));b.textContent=open?'−':'＋'}if(open)expanded.add(id);else expanded.delete(id);persist()}
async function refresh(force=false){
  if(busy||(!force&&document.hidden))return;
  if(!force&&(document.querySelector('dialog[open]')||section.contains(document.activeElement)&&['INPUT','TEXTAREA','SELECT'].includes(document.activeElement.tagName))){schedule();return}
  busy=true;section.setAttribute('aria-busy','true');document.querySelector('#refresh').disabled=true;
  const scroll={x:window.scrollX,y:window.scrollY,regions:[...section.querySelectorAll('.table-wrap,pre')].map(e=>[e.scrollLeft,e.scrollTop])};
  const disclosures=[...section.querySelectorAll('details')].map(e=>e.open);
  const requestParams=params().toString();
  try{const response=await fetch(`/api/section/${view}?${requestParams}`,{signal:AbortSignal.timeout(10000)});if(!response.ok)throw new Error(`Refresh failed (${response.status}). Saved data remains visible.`);const html=await response.text();
    if(requestParams!==params().toString())return;
    section.innerHTML=html;for(const id of expanded)setExpanded(id,true);formatTimes();htmx.process(section);
    for(const link of section.querySelectorAll('.export')){const p=params();p.delete('page');p.set('format',link.dataset.format);link.href=`/api/export/${view}?${p}`}
    [...section.querySelectorAll('details')].forEach((e,i)=>e.open=disclosures[i]||false);
    [...section.querySelectorAll('.table-wrap,pre')].forEach((e,i)=>{if(scroll.regions[i]){e.scrollLeft=scroll.regions[i][0];e.scrollTop=scroll.regions[i][1]}});
    window.scrollTo(scroll.x,scroll.y);lastFetch=Date.now();failures=0;document.querySelector('#error-banner').hidden=true;freshness();
  }catch(e){failures=Math.min(3,failures+1);error(e.message)}finally{busy=false;section.setAttribute('aria-busy','false');document.querySelector('#refresh').disabled=false;schedule();if(requestParams!==params().toString())refresh(true)}
}
async function post(path,data={}){const response=await fetch(path,{method:'POST',headers:{'Content-Type':'application/json','X-CSRF-Token':csrf},body:JSON.stringify(data),signal:AbortSignal.timeout(15000)});let result;try{result=await response.json()}catch{throw new Error(`Server returned ${response.status}`)}if(!response.ok)throw new Error(result.error||JSON.stringify(result.detail)||`Request failed (${response.status})`);return result}
async function perform(action){try{await action()}catch(e){error(e.message);toast(e.message)}}
document.querySelector('#refresh').addEventListener('click',()=>refresh(true));
let debounce;for(const id of controls){document.getElementById(id)?.addEventListener(id==='search'?'input':'change',()=>{page=1;persist();clearTimeout(debounce);debounce=setTimeout(()=>refresh(true),id==='search'?250:0)})}
document.querySelector('#polling').addEventListener('change',schedule);
document.addEventListener('visibilitychange',()=>{if(document.hidden)clearTimeout(timer);else{freshness();schedule()}});
setInterval(freshness,1000);
document.querySelector('#show-evaluation').addEventListener('click',()=>document.querySelector('#evaluation-dialog').showModal());
document.querySelectorAll('.close-dialog').forEach(b=>b.addEventListener('click',()=>b.closest('dialog').close()));
section.addEventListener('click',event=>{const b=event.target.closest('button');if(!b)return;
  if(b.dataset.detail)setExpanded(b.dataset.detail,!expanded.has(b.dataset.detail));
  if(b.dataset.open)setExpanded(b.dataset.open,true);
  if(b.dataset.page){page=Number(b.dataset.page);persist();refresh(true)}
  if(b.classList.contains('acknowledge'))perform(async()=>{b.disabled=true;await post('/api/ack/'+b.dataset.action);toast('Review acknowledged. No trade recorded; holdings unchanged.');await refresh(true)});
  if(b.classList.contains('cancel-job'))perform(async()=>{const r=await post('/api/cancel/'+b.dataset.run);toast(r.message);await refresh(true)});
  if(b.classList.contains('add-note')){const d=document.querySelector('#note-dialog');d.querySelector('[name=target]').value=b.dataset.target;d.showModal()}
  if(b.classList.contains('record-fill')){const d=document.querySelector('#fill-dialog');d.querySelector('form').reset();const i=JSON.parse(b.dataset.instrument);d.querySelector('.fill-instrument').textContent=`${i.symbol} · ${i.market} · synthetic`;d.querySelector('[name=instrument]').value=JSON.stringify(i);d.querySelector('[name=filled_at]').value=new Date().toISOString().slice(0,16);d.showModal()}
});
section.addEventListener('submit',event=>{const f=event.target;if(!f.matches('.config-form'))return;event.preventDefault();perform(async()=>{const data={settings:JSON.parse(f.elements.settings.value),expected_version:Number(f.dataset.version)};await post('/api/config/'+f.dataset.instance,data);toast('New demo configuration version saved. Evaluate it explicitly to produce current evidence.');await refresh(true)})});
function submitForm(id,handler){const f=document.getElementById(id);f.addEventListener('submit',event=>{event.preventDefault();const b=f.querySelector('[type=submit]')||f.querySelector('button.primary');b.disabled=true;perform(async()=>{try{await handler(f);f.closest('dialog').close();await refresh(true)}finally{b.disabled=false}})})}
submitForm('evaluation-form',async f=>{const r=await post('/api/evaluate',{instance_id:f.elements.instance_id.value,scenario:f.elements.scenario.value,request_key:crypto.randomUUID()});toast(`${r.deduplicated?'Existing active request':'Evaluation queued'} · ${r.run_id} · ${r.status}. Track it in History & runs.`)});
submitForm('note-form',async f=>{await post('/api/note',{target:f.elements.target.value,text:f.elements.text.value,request_key:crypto.randomUUID()});f.elements.text.value='';toast('Audit note saved.')});
submitForm('fill-form',async f=>{await post('/api/fill',{fill_id:crypto.randomUUID(),instrument:JSON.parse(f.elements.instrument.value),intent:f.elements.intent.value,quantity:{value:Number(f.elements.quantity.value),unit:'base_units'},price:{value:Number(f.elements.price.value),unit:'quote_per_base'},filled_at:new Date(f.elements.filled_at.value+'Z').toISOString(),note:f.elements.note.value,corrects_fill_id:f.elements.corrects_fill_id.value||null});toast('Manual demo fill recorded. The synthetic position ledger has been recalculated.')});
document.querySelector('#backup').addEventListener('click',()=>perform(async()=>{const r=await post('/api/backup');toast(r.message+' '+r.path)}));
document.querySelector('#reset')?.addEventListener('click',()=>document.querySelector('#reset-dialog').showModal());
document.querySelector('#confirm-reset').addEventListener('click',()=>perform(async()=>{await post('/api/backup');const r=await post('/api/reset-demo');document.querySelector('#reset-dialog').close();toast(r.message);expanded.clear();page=1;persist();await refresh(true)}));
document.body.addEventListener('htmx:responseError',()=>error('Could not load contributors. Try the count again.'));
refresh(true);
