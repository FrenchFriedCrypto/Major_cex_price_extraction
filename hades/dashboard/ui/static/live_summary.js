'use strict';
const section=document.querySelector('#live-summary-section');
const reload=document.querySelector('#summary-reload');
const polling=document.querySelector('#summary-polling');
const errorBanner=document.querySelector('#summary-error');
const feedback=document.querySelector('#live-feedback');
const csrf=document.querySelector('meta[name="csrf-token"]').content;
const appId=document.body.dataset.appId;
let trackedJob=null;
function toast(message){const el=document.querySelector('#toast');el.textContent=message;el.hidden=false;clearTimeout(el.timer);el.timer=setTimeout(()=>el.hidden=true,9000);feedback.textContent=message}
function showError(message){errorBanner.textContent=message;errorBanner.hidden=false;feedback.textContent=message}
function endpoint(){return '/api/live/summary/section'+(appId?`?app_id=${encodeURIComponent(appId)}`:'')}
function hasActiveJob(){return Boolean(section.querySelector('[data-active-job-id]:not([data-active-job-id=""])'))}
function formatTimes(){for(const el of section.querySelectorAll('time')){const value=new Date(el.dateTime);if(!isNaN(value)){el.textContent=new Intl.DateTimeFormat('en-GB',{timeZone:'Asia/Kuala_Lumpur',dateStyle:'medium',timeStyle:'medium'}).format(value);el.title=el.dateTime+' · displayed in Asia/Kuala_Lumpur'}}}
function terminalMessage(status){return {completed:'Live evaluation completed and stored summary reloaded.',partial:'Live evaluation completed partially; prior current snapshot was retained.',failed:'Live evaluation failed; prior current snapshot was retained.',cancelled:'Live evaluation was cancelled.',interrupted:'Live evaluation was interrupted and was not replayed.'}[status]||`Live evaluation ended ${status}.`}
function inspectTrackedJob(){if(!trackedJob)return;const card=section.querySelector(`[data-app-id="${CSS.escape(trackedJob.appId)}"]`);if(!card)return;const latestId=card.dataset.latestJobId,latestStatus=card.dataset.latestJobStatus;if(latestId===trackedJob.jobId&&['completed','partial','failed','cancelled','interrupted'].includes(latestStatus)){toast(terminalMessage(latestStatus));trackedJob=null}}
const refresh = createSignalRefresh({
  section, reload, polling, errorBanner, feedback,
  endpoint: endpoint, activeJob: hasActiveJob,
  freshness: document.querySelector('#summary-freshness'),
  afterRender() {
    formatTimes();
    inspectTrackedJob();
  },
});
async function post(path,data={}){const response=await fetch(path,{method:'POST',headers:{'Content-Type':'application/json','X-CSRF-Token':csrf},body:JSON.stringify(data),signal:AbortSignal.timeout(15000)});let result;try{result=await response.json()}catch{throw new Error(`Server returned ${response.status}`)}if(!response.ok)throw new Error(result.error||result.detail||`Request failed (${response.status})`);return result}
section.addEventListener('click',async event=>{
  const run=event.target.closest('.run-live-evaluation');
  const cancel=event.target.closest('.cancel-live-evaluation');
  if(!run&&!cancel)return;
  const button=run||cancel;button.disabled=true;
  try{
    if(run){const result=await post(run.dataset.refreshEndpoint,{request_key:crypto.randomUUID()});trackedJob={appId:run.closest('[data-app-id]').dataset.appId,jobId:result.job_id};toast(`${run.dataset.appLabel} evaluation ${result.deduplicated?'already active':'queued'} · ${result.status}.`)}
    else{const result=await post(cancel.dataset.cancelEndpoint,{});trackedJob={appId:cancel.closest('[data-app-id]').dataset.appId,jobId:cancel.dataset.jobId};toast(result.message)}
    await refresh(true);
  }catch(error){showError(error.message);toast(error.message);button.disabled=false}
});
formatTimes();
