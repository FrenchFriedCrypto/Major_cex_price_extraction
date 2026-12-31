'use strict';
const section=document.querySelector('#low-volatility-section');
const reload=document.querySelector('#low-volatility-reload');
const headingFreshness=document.querySelector('#low-volatility-heading-freshness');
const polling=document.querySelector('#low-volatility-polling');
const errorBanner=document.querySelector('#low-volatility-error');
const feedback=document.querySelector('#low-volatility-feedback');
const csrf=document.querySelector('meta[name="csrf-token"]').content;
const storageKey=`hades:live-low-volatility:filters:${document.body.dataset.mode}`;
const filterNames=['q','state','reason','window','prior','percentile','horizon','sort','page','page_size'];
let trackedJob=null, filterTimer;
const historical=LiveHistoricalPerformance.create(section,'low-volatility',document.body.dataset.mode);
function toast(message){const el=document.querySelector('#toast');el.textContent=message;el.hidden=false;clearTimeout(el.timer);el.timer=setTimeout(()=>el.hidden=true,9000);feedback.textContent=message}
function showError(message){errorBanner.textContent=message;errorBanner.hidden=false;feedback.textContent=message}
function activeJob(){return section.querySelector('.low-volatility-view')?.dataset.activeJobId||''}
function filterParams(){const source=new URLSearchParams(location.search),result=new URLSearchParams();for(const name of filterNames){const value=source.get(name);if(value)result.set(name,value)}return result}
function sectionEndpoint(){const params=filterParams();return '/api/live/low-volatility/section'+(params.size?`?${params}`:'')}
function updateExports(){const params=filterParams();for(const format of ['csv','json']){const output=new URLSearchParams(params);output.set('format',format);const link=document.querySelector(`#low-volatility-export-${format}`);if(link)link.href=`/api/live/low-volatility/export?${output}`}}
function formatTimes(){for(const el of section.querySelectorAll('time')){const value=new Date(el.dateTime);if(!isNaN(value)){el.textContent=new Intl.DateTimeFormat('en-GB',{timeZone:'Asia/Kuala_Lumpur',dateStyle:'medium',timeStyle:'medium'}).format(value);el.title=el.dateTime+' · displayed in Asia/Kuala_Lumpur'}}}
function syncHeadingFreshness(){const root=section.querySelector('.low-volatility-view');if(!root||!headingFreshness)return;const state=root.dataset.freshnessState,label=root.dataset.freshnessLabel;headingFreshness.className=`badge spikescope-state ${state}`;headingFreshness.textContent=label;headingFreshness.setAttribute('aria-label',`Freshness state: ${label}`)}
function terminalMessage(status){return {completed:'Low Volatility evaluation completed; stored active-shortlist results reloaded.',partial:'Low Volatility produced a partial historical snapshot; the prior current snapshot was retained.',failed:'Low Volatility evaluation failed; the prior current snapshot was retained.',cancelled:'Low Volatility evaluation was cancelled.',interrupted:'Low Volatility evaluation was interrupted and was not replayed.'}[status]||`Low Volatility evaluation ended ${status}.`}
function inspectTrackedJob(){if(!trackedJob)return;const root=section.querySelector('.low-volatility-view');if(!root)return;if(root.dataset.latestJobId===trackedJob&&['completed','partial','failed','cancelled','interrupted'].includes(root.dataset.latestJobStatus)){toast(terminalMessage(root.dataset.latestJobStatus));trackedJob=null}}
const refresh = createSignalRefresh({
  section, reload, polling, errorBanner, feedback,
  endpoint: sectionEndpoint, activeJob: activeJob,
  freshness: document.querySelector('#low-volatility-freshness'),
  afterRender() {
    formatTimes();
    updateExports();
    void historical.sync();
    syncHeadingFreshness();
    inspectTrackedJob();
  },
});
function applyForm(form){const values=new URLSearchParams(new FormData(form));for(const [key,value] of [...values]){if(!value||(key==='state'&&value==='all')||(key==='reason'&&value==='all')||(key==='sort'&&value==='buy_desc'))values.delete(key)}const query=values.toString();history.replaceState(null,'',location.pathname+(query?`?${query}`:''));if(query)sessionStorage.setItem(storageKey,query);else sessionStorage.removeItem(storageKey);updateExports();refresh(true)}
function resetFilters(){history.replaceState(null,'',location.pathname);sessionStorage.removeItem(storageKey);refresh(true)}
async function post(path,data={}){const response=await fetch(path,{method:'POST',credentials:'same-origin',headers:{'Content-Type':'application/json','X-CSRF-Token':csrf},body:JSON.stringify(data),signal:AbortSignal.timeout(15000)});let result;try{result=await response.json()}catch{throw new Error(`Server returned ${response.status}`)}if(!response.ok)throw new Error(result.error||result.detail||`Request failed (${response.status})`);return result}
window.addEventListener('popstate',()=>refresh(true));
section.addEventListener('submit',event=>{if(event.target.id!=='low-volatility-filters')return;event.preventDefault();applyForm(event.target)});
section.addEventListener('change',event=>{if(event.target.closest('#low-volatility-filters')&&event.target.matches('select'))applyForm(event.target.form)});
section.addEventListener('input',event=>{if(!event.target.matches('#low-volatility-filters input[name="q"]'))return;clearTimeout(filterTimer);filterTimer=setTimeout(()=>applyForm(event.target.form),300)});
section.addEventListener('click',async event=>{
  const reset=event.target.closest('#low-volatility-reset,.reset-filters-inline');
  if(reset){resetFilters();return}
  const run=event.target.closest('.run-low-volatility-evaluation');
  const cancel=event.target.closest('.cancel-low-volatility-evaluation');
  if(!run&&!cancel)return;
  const button=run||cancel;button.disabled=true;
  try{
    if(run){const result=await post(run.dataset.refreshEndpoint,{request_key:crypto.randomUUID()});trackedJob=result.job_id;toast(`Low Volatility evaluation ${result.deduplicated?'already active':'queued'} · ${result.status}.`)}
    else{const result=await post(cancel.dataset.cancelEndpoint,{});trackedJob=cancel.dataset.jobId;toast(result.message)}
    await refresh(true);
    (section.querySelector('.cancel-low-volatility-evaluation:not(:disabled),.run-low-volatility-evaluation:not(:disabled)')||reload).focus({preventScroll:true});
  }catch(error){showError(error.message);toast(error.message);button.disabled=false;button.focus({preventScroll:true})}
});
const saved=sessionStorage.getItem(storageKey);
if(!location.search&&saved){history.replaceState(null,'',`${location.pathname}?${saved}`);refresh(true)}
syncHeadingFreshness();formatTimes();updateExports();void historical.sync();


window.addEventListener('pagehide', () => clearTimeout(filterTimer));
