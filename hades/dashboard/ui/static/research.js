'use strict';
const browserAudit={errors:[],externalRequests:[],resourceCount:0};
function publishAudit(){document.documentElement.dataset.browserAudit=JSON.stringify(browserAudit)}
window.addEventListener('error',event=>{browserAudit.errors.push(event.message||'Resource load failed');publishAudit()});
window.addEventListener('unhandledrejection',event=>{browserAudit.errors.push(String(event.reason));publishAudit()});
window.addEventListener('securitypolicyviolation',event=>{browserAudit.errors.push(`CSP: ${event.effectiveDirective} ${event.blockedURI}`);publishAudit()});
new PerformanceObserver(list=>{for(const resource of list.getEntries()){browserAudit.resourceCount++;const url=new URL(resource.name,location.href);if(['http:','https:'].includes(url.protocol)&&url.origin!==location.origin)browserAudit.externalRequests.push(url.href)}publishAudit()}).observe({type:'resource',buffered:true});
publishAudit();

const view=document.body.dataset.view, mode=document.body.dataset.mode, detailToken=document.body.dataset.detailToken;
const appId=document.body.dataset.researchApp||'spikescope',apiRoot=document.body.dataset.apiRoot||`/api/research/${appId}`,methodologyVersion=document.body.dataset.methodologyVersion||'spike-price-sweep';
const section=document.querySelector('#section'), csrf=document.querySelector('meta[name="csrf-token"]').content;
const stateKey=`hades:research:${mode}:${appId}:${view}`, compareKey=`hades:research:${appId}:comparison`;
const dimensionControlIds=['windows','targets','forwards'];
const controlIds=['q','symbols',...dimensionControlIds,'min_stored_mean','min_median','min_worst','min_completed','min_qualifying','availability','entry_from','entry_to','review_state','tag','status','exit_from','exit_to','return_min','return_max','exit_reason','trade_id','shortlisted','sort','direction'];
const heatParameterIds=['heat_window','heat_target','heat_forward'],heatControlIds=['heat_symbol',...heatParameterIds,'metric'];
const crossControlIds=appId==='spikescope'&&view==='compare'?['cross_window','cross_target','cross_forward']:[],analysisControlIds=[...heatControlIds,...crossControlIds];
let saved={};try{saved=JSON.parse(sessionStorage.getItem(stateKey)||'{}')}catch{}
// Older sessions automatically cached blank minimums before screening defaults existed.
// Keep nonblank custom values; after the migration, preserve deliberate blanks too.
if(view==='results'&&!saved.resultMinimumDefaults){for(const id of ['min_stored_mean','min_median','min_worst','min_completed'])if(saved[id]==='')delete saved[id];saved.page=1}
let page=Number(saved.page)||1,busy=false,lastFetch=null,publishingBatch=false,pendingBatch=null,markingMissing=false,deactivating=false,batchTrigger=null;
const initial=new URLSearchParams(location.search);
const headerSort=appId==='spikescope'&&['results','trades'].includes(view);
const headerSortKeys=new Set(view==='trades'?(['symbol','window','target','forward','entry','entry_price','expected_exit','status']):['symbol','window','target','forward','stored_mean','median','worst','best','stddev','win_rate']);
let currentSort={sort:view==='trades'?'entry':'stored_mean',direction:'desc'};
if(headerSort){const sort=initial.get('sort')||saved.sort,direction=initial.get('direction')||saved.direction;if(headerSortKeys.has(sort))currentSort.sort=sort;if(['asc','desc'].includes(direction))currentSort.direction=direction}
for(const id of controlIds){const element=document.getElementById(id);if(!element)continue;const value=initial.has(id)?initial.get(id):saved[id];if(value===undefined||value===null)continue;if(element.type==='checkbox')element.checked=value===true||value==='true';else element.value=value}
const owns=(object,key)=>Object.prototype.hasOwnProperty.call(object,key);
let heatState={},heatStateKnown=false;
for(const id of ['heat_symbol','metric',...crossControlIds]){if(initial.has(id))heatState[id]=initial.get(id);else if(owns(saved,id))heatState[id]=saved[id]}
const urlHasHeatGroup=heatParameterIds.some(id=>initial.has(id)),savedHasHeatGroup=heatParameterIds.some(id=>owns(saved,id));
if(urlHasHeatGroup||savedHasHeatGroup){const source=urlHasHeatGroup?initial:saved;heatStateKnown=true;for(const id of heatParameterIds)heatState[id]=urlHasHeatGroup?(source.get(id)||''):(source[id]||'')}
function normalizeHeatState(){const active=heatParameterIds.find(id=>heatState[id]);for(const id of heatParameterIds)heatState[id]=id===active?heatState[id]:''}
if(heatStateKnown)normalizeHeatState();
function selection(){try{const values=JSON.parse(localStorage.getItem(compareKey)||'[]');return Array.isArray(values)?values.slice(0,6):[]}catch{return[]}}
function saveSelection(values){localStorage.setItem(compareKey,JSON.stringify([...new Set(values)].slice(0,6)))}
const urlKeys=initial.getAll('key');if(urlKeys.length)saveSelection(urlKeys);
function captureHeatControls(){if(!document.getElementById('heat_symbol'))return false;for(const id of analysisControlIds){const element=document.getElementById(id);if(element)heatState[id]=element.value}if(view==='compare'&&!selection().length)for(const id of heatParameterIds)heatState[id]='';heatStateKnown=true;normalizeHeatState();return true}
function persist(){const data={page};if(view==='results')data.resultMinimumDefaults=true;for(const id of controlIds){const element=document.getElementById(id);if(element)data[id]=element.type==='checkbox'?element.checked:element.value}if(headerSort)Object.assign(data,currentSort);for(const id of analysisControlIds){if(view==='compare'&&!selection().length&&heatParameterIds.includes(id))continue;const element=document.getElementById(id);if(element)data[id]=element.value;else if(owns(heatState,id))data[id]=heatState[id]}sessionStorage.setItem(stateKey,JSON.stringify(data))}
function params(){const result=new URLSearchParams({page:String(page),page_size:'25'});for(const id of controlIds){const element=document.getElementById(id);if(!element)continue;const value=element.type==='checkbox'?(element.checked?'true':''):element.value;if(value)result.set(id,value)}if(headerSort){result.set('sort',currentSort.sort);result.set('direction',currentSort.direction)}for(const id of ['heat_symbol','metric',...crossControlIds]){const element=document.getElementById(id),value=element?.value??heatState[id];if(value)result.set(id,value)}if((heatStateKnown||document.getElementById(heatParameterIds[0]))&&(view!=='compare'||selection().length))for(const id of heatParameterIds){const element=document.getElementById(id);result.set(id,element?.value??heatState[id]??'')}if(view==='detail')result.set('token',detailToken);if(view==='compare'){for(const key of selection())result.append('key',key)}return result}
function replaceCompareUrl(){if(view!=='compare')return;const query=params();query.delete('page');query.delete('page_size');history.replaceState({},'',location.pathname+(query.size?'?'+query:''))}
function toast(message){const element=document.querySelector('#toast');element.textContent=message;element.hidden=false;clearTimeout(element.timer);element.timer=setTimeout(()=>element.hidden=true,7000)}
function showError(message){const element=document.querySelector('#error-banner');element.textContent=message;element.hidden=false}
function formatTimes(){for(const element of section.querySelectorAll('time')){const date=new Date(element.dateTime);if(!isNaN(date)){element.textContent=new Intl.DateTimeFormat('en-GB',{timeZone:'Asia/Kuala_Lumpur',year:'numeric',month:'short',day:'2-digit',hour:'2-digit',minute:'2-digit',hour12:false}).format(date);element.title=element.dateTime+' · displayed in Asia/Kuala_Lumpur'}}}
function freshness(){const label=document.querySelector('#freshness-label');if(label&&lastFetch){const seconds=Math.max(0,Math.floor((Date.now()-lastFetch)/1000));label.textContent=`updated ${seconds}s ago`}}
function syncComparisonUi(){const chosen=selection();for(const check of section.querySelectorAll('.compare-check'))check.checked=chosen.includes(check.value);for(const row of section.querySelectorAll('.selectable-result')){const selected=chosen.includes(row.dataset.key);row.classList.toggle('selected',selected);row.setAttribute('aria-selected',String(selected));row.setAttribute('aria-label',`${selected?'Deselect':'Select'} ${row.dataset.key} for comparison`)}const count=section.querySelector('.selected-count');if(count)count.textContent=chosen.length;const open=section.querySelector('.open-comparison');if(open)open.disabled=!chosen.length;const globalCount=document.querySelector('#compare-count');if(globalCount)globalCount.textContent=chosen.length}
function toggleResultSelection(row){const key=row.dataset.key,chosen=selection(),index=chosen.indexOf(key);if(index>=0)chosen.splice(index,1);else{if(chosen.length>=6)return toast('Compare at most six parameter sets.');chosen.push(key)}saveSelection(chosen);syncComparisonUi()}
function exportLinks(){for(const link of section.querySelectorAll('.export')){const query=params();query.delete('page');query.set('format',link.dataset.format);link.href=`${apiRoot}/export/${link.dataset.kind||'trades'}?${query}`}}
async function refresh(force=false){
  if(busy||publishingBatch||markingMissing||deactivating||(!force&&document.hidden))return;
  if(document.querySelector('dialog[open]'))return
  busy=true;section.setAttribute('aria-busy','true');const button=document.querySelector('#refresh');if(button)button.disabled=true;
  const requestParams=params().toString();
  try{
    const response=await fetch(`${apiRoot}/section/${view}?${requestParams}`,{signal:AbortSignal.timeout(20000)});if(!response.ok)throw new Error(`Research refresh failed (${response.status}).`);
    const html=await response.text(),notes=section.querySelector('#research-notes'),notesOpen=notes?.open,notesFocused=Boolean(notes)&&document.activeElement===notes.querySelector('summary'),detailsState=[...section.querySelectorAll('details[id]')].map(item=>[item.id,item.open]);
    section.innerHTML=html;
    for(const [id,open] of detailsState){const item=document.getElementById(id);if(item)item.open=open}
    const refreshedNotes=section.querySelector('#research-notes');
    if(refreshedNotes&&notesOpen!==undefined){refreshedNotes.open=notesOpen;if(notesFocused)refreshedNotes.querySelector('summary').focus({preventScroll:true})}
    const resolvedPage=section.querySelector('[data-results-page]');if(resolvedPage){page=Number(resolvedPage.dataset.resultsPage);persist()}formatTimes();htmx.process(section);syncComparisonUi();exportLinks();if(captureHeatControls()){persist();replaceCompareUrl()}lastFetch=Date.now();document.querySelector('#error-banner').hidden=true;freshness()
  }
  catch(error){showError(error.message)}
  finally{busy=false;section.setAttribute('aria-busy','false');if(button)button.disabled=false}
}
async function post(path,data,timeout=15000){const response=await fetch(path,{method:'POST',headers:{'Content-Type':'application/json','X-CSRF-Token':csrf},body:JSON.stringify(data),signal:AbortSignal.timeout(timeout)});let result;try{result=await response.json()}catch{throw new Error(`Server returned ${response.status}`)}if(!response.ok)throw new Error(result.error||JSON.stringify(result.detail)||`Request failed (${response.status})`);return result}
async function loadAnnotation(key){
  const response=await fetch(`${apiRoot}/annotation/`+encodeURIComponent(key));if(!response.ok)throw new Error('Could not load the research annotation.');const data=await response.json();
  return data;
}
async function editAnnotation(key){
  const data=await loadAnnotation(key);
  const dialog=document.querySelector('#annotation-dialog'),form=dialog.querySelector('form');form.reset();form.elements.key.value=key;form.elements.version.value=data.version;form.elements.state.value=data.state;form.elements.tags.value=(data.tags||[]).join(', ');form.elements.note.value=data.note||'';dialog.querySelector('.annotation-identity').textContent=key;dialog.showModal();
}
const researchStates=['candidate','reviewing','shortlisted','rejected'];
function setResearchStatusAppearance(select,state){select.classList.remove(...researchStates);select.classList.add(state)}
async function saveResearchStatus(select){
  const key=select.dataset.key,previous=select.dataset.currentState||'candidate',next=select.value;if(next===previous)return;
  select.disabled=true;select.setAttribute('aria-busy','true');toast('Saving research status…');
  try{
    const current=await loadAnnotation(key);
    const savedAnnotation=await post(`${apiRoot}/annotation/`+encodeURIComponent(key),{state:next,note:current.note||'',tags:current.tags||[],expected_version:Number(current.version),preserve_provenance:true,artifact_generated_at:current.artifact_generated_at||null,methodology_version:current.methodology_version||methodologyVersion});
    select.dataset.currentState=savedAnnotation.state;setResearchStatusAppearance(select,savedAnnotation.state);toast(`Research status saved as ${savedAnnotation.state}.`);await refresh(true);
  }catch(error){select.value=previous;setResearchStatusAppearance(select,previous);throw error}
  finally{select.disabled=false;select.removeAttribute('aria-busy')}
}
async function shortlistAllMatching(button){
  const count=Number(button.dataset.matchCount)||0;
  const resultKind='qualifying results';
  if(!count||!confirm(`Change the research status of all ${count} ${resultKind} matching the current filters to Shortlisted? Existing notes and tags will be retained. This does not publish or activate a live shortlist.`))return;
  button.disabled=true;button.setAttribute('aria-busy','true');
  try{
    const query=params();query.delete('page');query.delete('page_size');
    const result=await post(`${apiRoot}/annotations/shortlist-matching?`+query,{});
    toast(result.message);await refresh(true);
  }finally{button.disabled=false;button.removeAttribute('aria-busy')}
}
async function markAllMissingParameters(button){
  if(markingMissing||publishingBatch||busy||button.disabled)return;
  markingMissing=true;button.disabled=true;button.setAttribute('aria-busy','true');
  const label=button.textContent;button.textContent='Saving…';
  let result,error;
  try{result=await post(`${apiRoot}/annotations/mark-missing`,{snapshot_id:button.dataset.snapshotId},60000)}catch(failure){error=failure}
  finally{markingMissing=false;button.disabled=false;button.removeAttribute('aria-busy');button.textContent=label}
  await refresh(true);
  if(error){showError(error.message);toast(error.message)}else{toast(result.message)}
  const focus=section.querySelector('.mark-all-missing-candidates:not(:disabled),.publish-batch:not(:disabled)')||document.querySelector('#refresh');focus?.focus({preventScroll:true});
}
function openBatchConfirmation(button){
  if(publishingBatch||markingMissing||busy||button.disabled)return;
  batchTrigger=button;
  pendingBatch={batch_id:button.dataset.batchId,expected_pointer:button.dataset.pointer};
  document.querySelector('#batch-confirm-description').textContent=`Review all ${Number(button.dataset.count)} shortlisted parameters against the displayed research dataset and ${button.dataset.replacing==='true'?'replace the active snapshot':'publish the first active snapshot'}?`;
  document.querySelector('#batch-confirm-dialog').showModal();
}
async function publishShortlistBatch(){
  if(publishingBatch||!pendingBatch)return;
  const request=pendingBatch,button=section.querySelector('.publish-batch');pendingBatch=null;batchTrigger=null;
  document.querySelector('#batch-confirm-dialog').close();
  publishingBatch=true;button.disabled=true;button.setAttribute('aria-busy','true');
  const previousText=button.textContent;button.textContent='Validating and saving snapshot…';
  document.querySelector('#refresh').disabled=true;toast('Validating every parameter and saving the research snapshot…');
  let result,error;
  try{result=await post(`${apiRoot}/shortlists/batch/publish`,request,120000)}catch(failure){error=failure}
  finally{publishingBatch=false;button.disabled=false;button.removeAttribute('aria-busy');button.textContent=previousText}
  await refresh(true);
  if(error){showError(error.message);toast(error.message)}else{toast(result.message)}
  const focus=section.querySelector(error?'.publish-batch:not(:disabled),.batch-live-link':'.batch-live-link');focus?.focus();
}
async function deactivateShortlist(button){
  if(deactivating||publishingBatch||markingMissing||busy||button.disabled)return;
  if(!confirm('Deactivate the active shortlist in this dashboard mode? Immutable version files and reviews will be retained.')){button.focus({preventScroll:true});return}
  deactivating=true;button.disabled=true;button.setAttribute('aria-busy','true');
  let result,error;
  try{result=await post(`${apiRoot}/shortlists/deactivate`,{})}catch(failure){error=failure}
  finally{deactivating=false;button.disabled=false;button.removeAttribute('aria-busy')}
  await refresh(true);
  if(error){showError(error.message);toast(error.message)}else{toast(result.message)}
  (section.querySelector('.publish-batch:not(:disabled),.batch-live-link')||document.querySelector('#refresh'))?.focus({preventScroll:true});
}

function navigateComparison(){const query=new URLSearchParams();for(const key of selection())query.append('key',key);location.href=`/research/${appId}/compare?`+query}
async function perform(action){try{await action()}catch(error){showError(error.message);toast(error.message)}}
document.querySelector('#refresh')?.addEventListener('click',()=>refresh(true));
document.querySelector('#reset-result-filters')?.addEventListener('click',()=>{sessionStorage.removeItem(stateKey);location.assign(location.pathname)});
let debounce;for(const id of controlIds){const element=document.getElementById(id);element?.addEventListener(element.type==='search'||element.tagName==='INPUT'&&element.type==='text'?'input':'change',()=>{page=1;persist();clearTimeout(debounce);debounce=setTimeout(()=>refresh(true),element.tagName==='INPUT'?250:0)})}
setInterval(freshness,1000);
document.querySelectorAll('.close-dialog').forEach(button=>button.addEventListener('click',()=>button.closest('dialog').close()));
document.querySelector('#batch-confirm-dialog')?.addEventListener('close',()=>{if(batchTrigger){batchTrigger.focus({preventScroll:true});batchTrigger=null;pendingBatch=null}});
document.querySelector('#clear-comparison')?.addEventListener('click',()=>{saveSelection([]);replaceCompareUrl();refresh(true)});
document.querySelector('#save-comparison')?.addEventListener('click',()=>{if(!selection().length)return toast('Select at least one parameter set.');document.querySelector('#comparison-dialog').showModal()});
section.addEventListener('change',event=>{
  const heatControl=event.target.closest('select');
  if(heatControl&&analysisControlIds.includes(heatControl.id)){
    if(heatParameterIds.includes(heatControl.id)&&heatControl.value)for(const id of heatParameterIds){if(id!==heatControl.id)document.getElementById(id).value=''}
    captureHeatControls();page=1;persist();replaceCompareUrl();refresh(true);return;
  }
  const statusSelect=event.target.closest('.research-status-select');if(statusSelect){perform(()=>saveResearchStatus(statusSelect));return}
  const check=event.target.closest('.compare-check');if(!check)return;const chosen=selection();if(check.checked&&!chosen.includes(check.value)){if(chosen.length>=6){check.checked=false;return toast('Compare at most six parameter sets.')}chosen.push(check.value)}else if(!check.checked)chosen.splice(chosen.indexOf(check.value),1);saveSelection(chosen);syncComparisonUi()
});
section.addEventListener('click',event=>{const row=event.target.closest('.selectable-result');if(!row||event.target.closest('a,button,input,select,textarea,label,summary,.row-buttons,[contenteditable]'))return;toggleResultSelection(row)});
section.addEventListener('keydown',event=>{if(!event.target.matches('.selectable-result')||!['Enter',' '].includes(event.key))return;event.preventDefault();toggleResultSelection(event.target)});
section.addEventListener('click',event=>{const target=event.target.closest('button,.copyable');if(!target)return;
  if(headerSort&&target.classList.contains('result-sort')){if(busy)return;const sort=target.dataset.sort;if(!headerSortKeys.has(sort))return;currentSort={sort,direction:currentSort.sort===sort?(currentSort.direction==='asc'?'desc':'asc'):'asc'};page=1;persist();refresh(true);return}
  if(target.dataset.page){page=Number(target.dataset.page);persist();refresh(true)}
  if(target.classList.contains('open-comparison'))navigateComparison();
  if(target.classList.contains('bulk-shortlist-matching'))perform(()=>shortlistAllMatching(target));
  if(target.classList.contains('edit-annotation'))perform(()=>editAnnotation(target.dataset.key));
  if(target.classList.contains('mark-all-missing-candidates'))perform(()=>markAllMissingParameters(target));
  if(target.classList.contains('publish-batch'))openBatchConfirmation(target);
  if(target.classList.contains('deactivate-shortlist'))perform(()=>deactivateShortlist(target));
  if(target.classList.contains('compare-one')){const chosen=selection();if(!chosen.includes(target.dataset.key)){if(chosen.length>=6)return toast('Compare at most six parameter sets.');chosen.push(target.dataset.key);saveSelection(chosen)}toast('Added to comparison.')}
  if(target.classList.contains('remove-comparison')){saveSelection(selection().filter(key=>key!==target.dataset.key));replaceCompareUrl();refresh(true)}
  if(target.classList.contains('trade-expand')){const row=target.closest('tr').nextElementSibling;row.hidden=!row.hidden;target.setAttribute('aria-expanded',String(!row.hidden));target.textContent=row.hidden?'＋':'−'}
  if(target.classList.contains('copyable'))navigator.clipboard?.writeText(target.textContent).then(()=>toast('Copied identifier.'));
});
section.addEventListener('click',event=>{if(event.target.closest('.trade-viewer-link'))persist()});
document.querySelector('#annotation-form')?.addEventListener('submit',event=>{event.preventDefault();const form=event.target,button=form.querySelector('[type=submit]');button.disabled=true;perform(async()=>{try{await post(`${apiRoot}/annotation/`+encodeURIComponent(form.elements.key.value),{state:form.elements.state.value,note:form.elements.note.value,tags:form.elements.tags.value.split(',').map(value=>value.trim()).filter(Boolean),expected_version:Number(form.elements.version.value),artifact_generated_at:null,methodology_version:methodologyVersion});form.closest('dialog').close();toast('Research review saved. No live configuration was created.');await refresh(true)}finally{button.disabled=false}})});
document.querySelector('#comparison-form')?.addEventListener('submit',event=>{event.preventDefault();const form=event.target,button=form.querySelector('[type=submit]');button.disabled=true;perform(async()=>{try{await post(`${apiRoot}/comparison`,{comparison_id:crypto.randomUUID(),name:form.elements.name.value,parameter_keys:selection(),expected_version:0});form.closest('dialog').close();form.reset();toast('Comparison saved in this mode’s SQLite database.');await refresh(true)}finally{button.disabled=false}})});
if(view==='compare'&&!urlKeys.length&&selection().length)replaceCompareUrl();
refresh(true);

document.querySelector('#batch-confirm-form')?.addEventListener('submit',event=>{event.preventDefault();perform(publishShortlistBatch)});

document.addEventListener('shortlist-reset-requested',event=>{
  if(busy||publishingBatch||markingMissing||deactivating)event.preventDefault();
});
document.addEventListener('shortlist-reset-finished',event=>{
  event.preventDefault();
  perform(async()=>{
    await refresh(true);
    if(event.detail.error)showError(event.detail.message);
    toast(event.detail.message);
    (section.querySelector('.reset-shortlist:not(:disabled)')||document.querySelector('#refresh'))?.focus({preventScroll:true});
  });
});
