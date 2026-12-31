'use strict';
const section=document.querySelector('#dip-section');
const reload=document.querySelector('#dip-reload');
const polling=document.querySelector('#dip-polling');
const errorBanner=document.querySelector('#dip-error');
const feedback=document.querySelector('#dip-feedback');
const csrf=document.querySelector('meta[name="csrf-token"]').content;
const filterNames=['q','state','reason','analysis','threshold','horizon','mode','crossings','sort','page','page_size'];
const storageKey=`hades:live-dip:filters:${document.body.dataset.mode}`;
let trackedJob=null, filterTimer;
const historical=LiveHistoricalPerformance.create(section,'dip',document.body.dataset.mode);
function toast(message){const el=document.querySelector('#toast');el.textContent=message;el.hidden=false;clearTimeout(el.timer);el.timer=setTimeout(()=>el.hidden=true,9000);feedback.textContent=message}
function showError(message){errorBanner.textContent=message;errorBanner.hidden=false;feedback.textContent=message}
function activeJob(){return section.querySelector('.dip-live-view')?.dataset.activeJobId||''}
function filterParams(includePage=true){const source=new URLSearchParams(location.search),result=new URLSearchParams();for(const name of filterNames){if(!includePage&&(name==='page'||name==='page_size'))continue;const value=source.get(name);if(value)result.set(name,value)}return result}
function sectionEndpoint(){const params=filterParams();return '/api/live/dip/section'+(params.size?`?${params}`:'')}
function updateExports(){const params=filterParams(false);for(const format of ['csv','json']){const output=new URLSearchParams(params);output.set('format',format);const link=document.querySelector(`#dip-export-${format}`);if(link)link.href=`/api/live/dip/export?${output}`}}
function formatTimes(){for(const el of section.querySelectorAll('time')){const value=new Date(el.dateTime);if(!isNaN(value)){el.textContent=new Intl.DateTimeFormat('en-GB',{timeZone:'Asia/Kuala_Lumpur',dateStyle:'medium',timeStyle:'medium'}).format(value);el.title=el.dateTime+' · displayed in Asia/Kuala_Lumpur'}}}
function terminalMessage(status){return {completed:'Dip evaluation completed; stored active-version results reloaded.',partial:'Dip produced a partial historical snapshot; the prior current snapshot was retained.',failed:'Dip evaluation failed; the prior current snapshot was retained.',cancelled:'Dip evaluation was cancelled.',interrupted:'Dip evaluation was interrupted and was not replayed.'}[status]||`Dip evaluation ended ${status}.`}
function inspectTrackedJob(){if(!trackedJob)return;const root=section.querySelector('.dip-live-view');if(!root)return;if(root.dataset.latestJobId===trackedJob&&['completed','partial','failed','cancelled','interrupted'].includes(root.dataset.latestJobStatus)){toast(terminalMessage(root.dataset.latestJobStatus));trackedJob=null}}
const refresh = createSignalRefresh({
  section, reload, polling, errorBanner, feedback,
  endpoint: sectionEndpoint, activeJob: activeJob,
  freshness: document.querySelector('#dip-freshness'),
  afterRender() {
    formatTimes();
    updateExports();
    void historical.sync();
    inspectTrackedJob();
  },
});
function applyForm(form){const values=new URLSearchParams(new FormData(form));for(const [key,value] of [...values]){if(!value||(key==='state'&&value==='all')||(key==='reason'&&value==='all')||(key==='analysis'&&value==='all')||(key==='mode'&&value==='all')||(key==='crossings'&&value==='all')||(key==='sort'&&value==='buy_desc'))values.delete(key)}const query=values.toString();history.replaceState(null,'',location.pathname+(query?`?${query}`:''));if(query)sessionStorage.setItem(storageKey,query);else sessionStorage.removeItem(storageKey);updateExports();refresh(true)}
function resetFilters(){history.replaceState(null,'',location.pathname);sessionStorage.removeItem(storageKey);refresh(true)}
async function post(path,data={}){const response=await fetch(path,{method:'POST',headers:{'Content-Type':'application/json','X-CSRF-Token':csrf},body:JSON.stringify(data),signal:AbortSignal.timeout(15000)});let result;try{result=await response.json()}catch{throw new Error(`Server returned ${response.status}`)}if(!response.ok)throw new Error(result.error||result.detail||`Request failed (${response.status})`);return result}
window.addEventListener('popstate',()=>refresh(true));
section.addEventListener('submit',event=>{if(event.target.id!=='dip-filters')return;event.preventDefault();applyForm(event.target)});
section.addEventListener('change',event=>{if(event.target.closest('#dip-filters')&&event.target.matches('select'))applyForm(event.target.form)});
section.addEventListener('input',event=>{if(!event.target.matches('#dip-filters input[name="q"]'))return;clearTimeout(filterTimer);filterTimer=setTimeout(()=>applyForm(event.target.form),300)});
section.addEventListener('click',async event=>{
  const page=event.target.closest('[data-market-page]');if(page){if(page.disabled)return;const params=filterParams();params.set('page',page.dataset.marketPage);history.replaceState(null,'',`${location.pathname}?${params}`);sessionStorage.setItem(storageKey,params.toString());await refresh(true);return}
  const reset=event.target.closest('#dip-reset,.reset-filters-inline');if(reset){resetFilters();return}
  const run=event.target.closest('.run-dip-evaluation'),cancel=event.target.closest('.cancel-dip-evaluation');if(!run&&!cancel)return;
  const button=run||cancel;button.disabled=true;
  try{if(run){const result=await post(run.dataset.refreshEndpoint,{request_key:crypto.randomUUID()});trackedJob=result.job_id;toast(`Dip evaluation ${result.deduplicated?'already active':'queued'} · ${result.status}.`)}else{const result=await post(cancel.dataset.cancelEndpoint,{});trackedJob=cancel.dataset.jobId;toast(result.message)}await refresh(true);(section.querySelector('.cancel-dip-evaluation:not(:disabled),.run-dip-evaluation:not(:disabled)')||reload).focus({preventScroll:true})}
  catch(error){showError(error.message);toast(error.message);button.disabled=false;button.focus({preventScroll:true})}
});
const saved=sessionStorage.getItem(storageKey);
if(!location.search&&saved){history.replaceState(null,'',`${location.pathname}?${saved}`);refresh(true)}
formatTimes();updateExports();void historical.sync();

window.addEventListener('pagehide', () => clearTimeout(filterTimer));
