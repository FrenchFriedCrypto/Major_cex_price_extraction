'use strict';
const section=document.querySelector('#spikescope-section');
const reload=document.querySelector('#spikescope-reload');
const polling=document.querySelector('#spikescope-polling');
const errorBanner=document.querySelector('#spikescope-error');
const feedback=document.querySelector('#spikescope-feedback');
const csrf=document.querySelector('meta[name="csrf-token"]').content;
const historical=LiveHistoricalPerformance.create(section,'spikescope',document.body.dataset.mode);
const storageKey=`hades:live-spikescope:filters:${document.body.dataset.mode}`;
const filterNames=['q','state','reason','window','target','horizon','sort'];
let trackedJob=null, filterTimer;
function toast(message){const el=document.querySelector('#toast');el.textContent=message;el.hidden=false;clearTimeout(el.timer);el.timer=setTimeout(()=>el.hidden=true,9000);feedback.textContent=message}
function showError(message){errorBanner.textContent=message;errorBanner.hidden=false;feedback.textContent=message}
function activeJob(){return section.querySelector('.spikescope-view')?.dataset.activeJobId||''}
function filterParams(){const source=new URLSearchParams(location.search),result=new URLSearchParams();for(const name of filterNames){const value=source.get(name);if(value)result.set(name,value)}return result}
function sectionEndpoint(){const params=filterParams();return '/api/live/spikescope/section'+(params.size?`?${params}`:'')}
function updateExports(){const params=filterParams();for(const format of ['csv','json']){const output=new URLSearchParams(params);output.set('format',format);const link=document.querySelector(`#spikescope-export-${format}`);if(link)link.href=`/api/live/spikescope/export?${output}`}}
function formatTimes(){for(const el of section.querySelectorAll('time')){const value=new Date(el.dateTime);if(!isNaN(value)){el.textContent=new Intl.DateTimeFormat('en-GB',{timeZone:'Asia/Kuala_Lumpur',dateStyle:'medium',timeStyle:'medium'}).format(value);el.title=el.dateTime+' · displayed in Asia/Kuala_Lumpur'}}}
function terminalMessage(status){return {completed:'SpikeScope evaluation completed; stored active-shortlist results reloaded.',partial:'SpikeScope produced a partial historical snapshot; the prior current snapshot was retained.',failed:'SpikeScope evaluation failed; the prior current snapshot was retained.',cancelled:'SpikeScope evaluation was cancelled.',interrupted:'SpikeScope evaluation was interrupted and was not replayed.'}[status]||`SpikeScope evaluation ended ${status}.`}
function inspectTrackedJob(){if(!trackedJob)return;const root=section.querySelector('.spikescope-view');if(!root)return;if(root.dataset.latestJobId===trackedJob&&['completed','partial','failed','cancelled','interrupted'].includes(root.dataset.latestJobStatus)){toast(terminalMessage(root.dataset.latestJobStatus));trackedJob=null}}
const refresh = createSignalRefresh({
  section, reload, polling, errorBanner, feedback,
  endpoint: sectionEndpoint, activeJob: activeJob,
  freshness: document.querySelector('#spikescope-freshness'),
  afterRender() {
    formatTimes();
    updateExports();
    void historical.sync();
    inspectTrackedJob();
  },
});
function applyForm(form){const values=new URLSearchParams(new FormData(form));for(const [key,value] of [...values]){if(!value||(key==='state'&&value==='all')||(key==='reason'&&value==='all')||(key==='sort'&&value==='buy_desc'))values.delete(key)}const query=values.toString();history.replaceState(null,'',location.pathname+(query?`?${query}`:''));if(query)sessionStorage.setItem(storageKey,query);else sessionStorage.removeItem(storageKey);updateExports();refresh(true)}
function resetFilters(){history.replaceState(null,'',location.pathname);sessionStorage.removeItem(storageKey);refresh(true)}
async function post(path,data={}){const response=await fetch(path,{method:'POST',headers:{'Content-Type':'application/json','X-CSRF-Token':csrf},body:JSON.stringify(data),signal:AbortSignal.timeout(15000)});let result;try{result=await response.json()}catch{throw new Error(`Server returned ${response.status}`)}if(!response.ok)throw new Error(result.error||result.detail||`Request failed (${response.status})`);return result}
window.addEventListener('popstate',()=>refresh(true));
section.addEventListener('submit',event=>{if(event.target.id!=='spikescope-filters')return;event.preventDefault();applyForm(event.target)});
section.addEventListener('change',event=>{if(event.target.closest('#spikescope-filters')&&event.target.matches('select'))applyForm(event.target.form)});
section.addEventListener('input',event=>{if(!event.target.matches('#spikescope-filters input[name="q"]'))return;clearTimeout(filterTimer);filterTimer=setTimeout(()=>applyForm(event.target.form),300)});
section.addEventListener('click',async event=>{
  const reset=event.target.closest('#spikescope-reset,.reset-filters-inline');
  if(reset){resetFilters();return}
  const run=event.target.closest('.run-spikescope-evaluation');
  const cancel=event.target.closest('.cancel-spikescope-evaluation');
  if(!run&&!cancel)return;
  const button=run||cancel;button.disabled=true;
  try{
    if(run){const result=await post(run.dataset.refreshEndpoint,{request_key:crypto.randomUUID()});trackedJob=result.job_id;toast(`SpikeScope evaluation ${result.deduplicated?'already active':'queued'} · ${result.status}.`)}
    else{const result=await post(cancel.dataset.cancelEndpoint,{});trackedJob=cancel.dataset.jobId;toast(result.message)}
    await refresh(true);
  }catch(error){showError(error.message);toast(error.message);button.disabled=false}
});
const saved=sessionStorage.getItem(storageKey);
if(!location.search&&saved){history.replaceState(null,'',`${location.pathname}?${saved}`);refresh(true)}
formatTimes();updateExports();historical.sync();

window.addEventListener('pagehide', () => clearTimeout(filterTimer));
