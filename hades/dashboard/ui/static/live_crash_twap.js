'use strict';
const section=document.querySelector('#crash-section');
const reload=document.querySelector('#crash-reload');
const polling=document.querySelector('#crash-polling');
const errorBanner=document.querySelector('#crash-error');
const feedback=document.querySelector('#crash-feedback');
const csrf=document.querySelector('meta[name="csrf-token"]').content;
let trackedJob=null, writing=false;
const historical=LiveHistoricalPerformance.create(section,'crash-twap',document.body.dataset.mode);
function toast(message){const el=document.querySelector('#toast');el.textContent=message;el.hidden=false;clearTimeout(el.timer);el.timer=setTimeout(()=>el.hidden=true,9000);feedback.textContent=message}
function showError(message){errorBanner.textContent=message;errorBanner.hidden=false;feedback.textContent=message}
function activeJob(){return section.querySelector('.crash-live-view')?.dataset.activeJobId||''}
function sectionEndpoint(){return '/api/live/crash-twap/section'+location.search}
function updateExports(){const source=new URLSearchParams(location.search);for(const format of ['csv','json']){const params=new URLSearchParams();for(const key of ['q','state','reason','benchmark','horizon','sort']){if(source.get(key))params.set(key,source.get(key))}params.set('format',format);const link=document.querySelector(`#crash-export-${format}`);if(link)link.href=`/api/live/crash-twap/export?${params}`}}
function formatTimes(){for(const el of section.querySelectorAll('time')){const value=new Date(el.dateTime);if(!isNaN(value)){el.textContent=new Intl.DateTimeFormat('en-GB',{timeZone:'Asia/Kuala_Lumpur',dateStyle:'medium',timeStyle:'medium'}).format(value);el.title=el.dateTime+' · displayed in Asia/Kuala_Lumpur'}}}
function terminalMessage(status){return {completed:'Crash TWAP evaluation completed; stored state reloaded.',partial:'Partial snapshot retained in history; prior current snapshot preserved.',failed:'Evaluation failed; prior current snapshot preserved.',cancelled:'Evaluation cancelled.',interrupted:'Evaluation interrupted without automatic replay.'}[status]||`Evaluation ended ${status}.`}
function inspectTrackedJob(){if(!trackedJob)return;const root=section.querySelector('.crash-live-view');if(root?.dataset.latestJobId===trackedJob&&['completed','partial','failed','cancelled','interrupted'].includes(root.dataset.latestJobStatus)){toast(terminalMessage(root.dataset.latestJobStatus));trackedJob=null}}
const refresh = createSignalRefresh({
  section, reload, polling, errorBanner, feedback,
  endpoint: sectionEndpoint, activeJob: activeJob,
  freshness: document.querySelector('#crash-freshness'),
  afterRender() {
    formatTimes();
    updateExports();
    void historical.sync();
    inspectTrackedJob();
  },
});
async function post(path,data={}){const response=await fetch(path,{method:'POST',headers:{'Content-Type':'application/json','X-CSRF-Token':csrf},body:JSON.stringify(data),signal:AbortSignal.timeout(15000)});let result;try{result=await response.json()}catch{throw new Error(`Server returned ${response.status}`)}if(!response.ok)throw new Error(result.error||result.detail||`Request failed (${response.status})`);return result}
section.addEventListener('click',async event=>{
  const run=event.target.closest('.run-crash-evaluation'),cancel=event.target.closest('.cancel-crash-evaluation');if(!run&&!cancel||writing)return;
  writing=true;const button=run||cancel;button.disabled=true;
  try{if(run){const result=await post(run.dataset.refreshEndpoint,{request_key:crypto.randomUUID()});trackedJob=result.job_id;toast(`Crash TWAP evaluation ${result.deduplicated?'already active':'queued'} · ${result.status}.`)}else{const result=await post(cancel.dataset.cancelEndpoint,{});trackedJob=cancel.dataset.jobId;toast(result.message)}await refresh(true);(section.querySelector('.cancel-crash-evaluation:not(:disabled),.run-crash-evaluation:not(:disabled)')||reload).focus({preventScroll:true})}
  catch(error){showError(error.message);button.disabled=false;button.focus({preventScroll:true})}
  finally{writing=false}
});
formatTimes();updateExports();void historical.sync();
