(async function () {
  'use strict';
  const A = FairValueAnalytics, $ = id => document.getElementById(id);
  const TEAL = '#177d67', GOLD = '#be8b36', RED = '#b85043', GREY = '#788b80';
  const escape = value => String(value ?? '').replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
  const number = (v, digits = 2) => A.finite(v) ? v.toLocaleString('en-US', {maximumFractionDigits: digits, minimumFractionDigits: digits}) : '—';
  const pct = v => A.finite(v) ? `${number(v)}%` : 'unavailable';
  const signedClass = v => !A.finite(v) ? '' : v >= 0 ? 'positive' : 'negative';
  const pretty = label => label === 'combined' && run ?
    (Object.keys(run.metadata.config.switches).filter(c=>run.metadata.config.switches[c]).join(' + ') || 'No enabled indicators') + ' (configured)' :
    label.startsWith('combo_') ? label.slice(6).replaceAll('_', ' + ') :
    ({combined:'Combined rule', same_estimator_dip:'Same-estimator dip',
    existing_low_volatility:'Existing low volatility', eligible_days:'Eligible-day control'}[label] ||
    label.replace('solo_', '').replace('without_', 'Without ').replace('neighbor_', 'Neighbor ').replace('_v', ' · v'));
  const candidateNames = {
    FV01:'Low volatility rank + limited drift; frozen median close.',
    FV02:'Stable range and half-window centers; frozen q20/q80 midpoint.',
    FV03:'Low true range; trimmed typical-price mean.',
    FV04:'Narrow band; EMA tracks consolidation, then freezes on failure.',
    FV05:'Stable-zone modal log-price bin; at least 20% occupancy.',
    FV06:'Refreshed zone reference; downward CUSUM alarm with drift 0.002.',
    FV07:'Short and 3× longer volatility windows must confirm and agree.',
    FV08:'Volatility median and modal price must agree; equal-weight reference.',
    FV09:'Frozen stable zone; first higher close within K days after a discount breach.',
  };
  let DATA, C, P, run, page = 0, selectedRows = [], busy = false, pending = false;
  function options(id, values, selected) {
    $(id).replaceChildren(...values.map(([value, label]) => {
      const option = document.createElement('option'); option.value = value; option.textContent = label; return option;
    }));
    if (selected !== undefined && values.some(v => String(v[0]) === String(selected))) $(id).value = selected;
  }
  function groupedOptions(id, groups, selected) {
    $(id).replaceChildren(...groups.map(g=>{
      const group=document.createElement('optgroup');group.label=g.title;
      for(const [value,label] of g.options){const option=document.createElement('option');option.value=value;option.textContent=label;group.append(option);}
      return group;
    }));
    if(groups.some(g=>g.options.some(([value])=>value===selected)))$(id).value=selected;
  }
  function filters() {
    return {horizon:Number($('horizon').value), scenario:$('scenario').value,
      scope:$('scope').value, symbol:$('symbol').value, label:$('study').value};
  }
  function scenarioLabel(parts) {
    const [cohort, exit, fee, slip] = parts;
    if (cohort === 'event') return 'Event study · close mark · no costs';
    return `${cohort === 'matched_entries' ? 'Matched entries' : 'One-position replay'} · ${exit} · ${fee}/${slip} bp`;
  }
  function plot(id, traces, layout = {}, empty = 'No completed outcomes for this selection.') {
    if (!traces.length) {
      Plotly.purge($(id)); $(id).replaceChildren();
      const message = document.createElement('div'); message.className = 'empty'; message.textContent = empty; $(id).append(message);
      return Promise.resolve();
    }
    $(id).querySelector('.empty')?.remove();
    return Plotly.react($(id), traces, {
      paper_bgcolor:'transparent', plot_bgcolor:'transparent',
      font:{family:'Segoe UI, Arial, sans-serif', size:11, color:'#53675e'},
      margin:{l:57, r:20, t:20, b:58}, autosize:true,
      xaxis:{gridcolor:'#e9ece4', zerolinecolor:'#a6b9a9', automargin:true},
      yaxis:{gridcolor:'#e9ece4', zerolinecolor:'#a6b9a9', automargin:true},
      legend:{orientation:'h', y:1.14, x:0}, hoverlabel:{font:{size:12}}, ...layout,
    }, {responsive:true, displaylogo:false, scrollZoom:false,
      modeBarButtonsToRemove:['lasso2d','select2d'], toImageButtonOptions:{format:'png', scale:2}});
  }
  function kpi(label, value, detail, sign) {
    return `<article class="kpi"><div class="label">${label}</div><div class="value ${signedClass(sign)}">${value}</div><div class="detail">${detail}</div></article>`;
  }
  function insight(title, content) {
    return `<article class="insight"><h3>${title}</h3><p>${content}</p></article>`;
  }
  function studyButton(label) {
    return `<button type="button" data-study="${escape(label)}">${escape(pretty(label))}</button>`;
  }
  function parameterText(parameters) {
    return Object.entries(parameters).map(([k,v]) => `${k}=${typeof v === 'number' ? number(v, Number.isInteger(v) ? 0 : 6) : v}`).join(' · ');
  }
  function candidateDescription(candidate) {
    if (candidate === 'FV05' && run.metadata.config.rules?.fv05_detector === 'occupancy_only') {
      return '30-day typical-price modal bin; at least 20% occupancy, no stable-zone requirement.';
    }
    return candidateNames[candidate];
  }
  function renderParameters(f) {
    const definition = run.definitions.find(d => d.label === f.label);
    const enabled = Object.keys(definition.switches).filter(c => definition.switches[c]);
    const role = definition.study_role === 'control' ? 'Control configuration; candidate switches do not imply majority voting for this control.' :
      `${enabled.length} enabled candidate(s); strict majority requires ${enabled.length ? Math.floor(enabled.length / 2) + 1 : 0} votes.`;
    $('selected-params').textContent = `${pretty(f.label)} · ${role} Unavailable voters remain in the denominator.`;
    $('params-body').innerHTML = Object.keys(definition.resolved_parameters).map(c => `<tr><td>${c}</td><td>${definition.study_role === 'control' ? 'Control input' : definition.switches[c] ? 'Enabled voter' : 'Disabled / solo diagnostic'} · v${definition.variants[c]}</td><td class="wrap">${escape(parameterText(definition.resolved_parameters[c]))}</td><td class="wrap">${candidateDescription(c)}</td></tr>`).join('');
  }
  function renderRun() {
    run = DATA.runs[Number($('run').value)];
    const meta = run.metadata, config = meta.config, enabled = Object.keys(config.switches).filter(c => config.switches[c]);
    groupedOptions('study', A.studyGroups(run.definitions, config), 'combined');
    options('horizon', (run.horizons || config.horizons).slice().sort((a,b)=>a-b).map(h => [h, `${h} days`]));
    const scenarios = A.scenarioOptions(config);
    const firstSimulation = scenarios.find(s => s[0] === 'matched_entries');
    options('scenario', scenarios.map(s => [JSON.stringify(s), scenarioLabel(s)]), JSON.stringify(firstSimulation || scenarios[0]));
    const years = [...new Set(run.outcomes.map(r => r[C.date].slice(0,4)))].sort();
    options('scope', [[A.FULL, 'Full sample · retrospective'], ['development','Development · purged'],
      ['validation','Validation · purged'], ['held_out','Held out · declared'], ...years.map(y => [y,`${y} · retrospective`])]);
    options('symbol', [['','All symbols'], ...run.coverage.map(r => [r.symbol,r.symbol])]);
    $('run-summary').innerHTML = `<strong>${run.is_default ? 'Default configuration' : 'Custom configuration — not the current defaults'}</strong><br>${enabled.join(' + ') || 'No enabled candidates'} · ${config.horizons.join(' / ')} days<br>${number(meta.symbols_processed,0)} symbols processed / ${number(meta.symbols_requested,0)} requested<br><span class="small">Candle cutoff: ${escape(meta.cutoff_utc)}<br>Run: ${escape(meta.generated_at_utc)}<br>${escape(meta.config_id)}</span>`;
    $('configuration').textContent = JSON.stringify(config,null,2);
    $('variant-key').innerHTML = '<table><thead><tr><th>Candidate</th><th>Variant</th><th>Exact parameters</th></tr></thead><tbody>' + run.parameter_grid.map(p => `<tr><td>${escape(p.candidate)}</td><td>v${p.variant}</td><td class="wrap">${escape(parameterText(p.parameters))}</td></tr>`).join('') + '</tbody></table>';
    $('provenance').textContent = `Source: ${typeof meta.source === 'object' ? JSON.stringify(meta.source) : meta.source}. Artifact: ${run.artifact}. HTML built: ${DATA.generated_at_utc}. Schema: ${meta.schema_version}.`;
    const coverage = run.coverage.reduce((a,c) => ({calendar:a.calendar+c.calendar_days, observed:a.observed+c.observed_days, valid:a.valid+c.valid_days}), {calendar:0, observed:0, valid:0});
    $('coverage').textContent = `${number(coverage.calendar,0)} calendar symbol-days; ${number(coverage.calendar - coverage.observed,0)} missing; ${number(coverage.observed - coverage.valid,0)} observed but invalid. ${meta.symbols_failed} symbols failed. Historical listing/delisting completeness is not established.`;
    $('limitations').replaceChildren(...run.limitations.map(text => {const li = document.createElement('li'); li.textContent = text; return li;}));
    $('cost-note').textContent = config.fee_bps.every(v=>v===0) && config.slippage_bps.every(v=>v===0) ?
      'This run assumes zero fees and zero slippage. Net simulated returns therefore do not model trading friction. Nonzero-cost robustness requires a separate run; changing the view cannot create it.' :
      'The cost selector shows only fee/slippage combinations actually evaluated in this run. Assumed costs are not reconstructed historical charges.';
    const candidates = Object.keys(run.metadata.config.switches);
    const z = candidates.map(a => candidates.map(b => {
      if(a===b) return null;
      const row = run.dependence.find(r => (r.candidate_a===a&&r.candidate_b===b)||(r.candidate_a===b&&r.candidate_b===a));
      return row?.either_yes ? row.both_yes / row.either_yes * 100 : null;
    }));
    plot('dependence', candidates.length > 1 ? [{type:'heatmap',x:candidates,y:candidates,z,zmin:0,zmax:100,
      colorscale:[[0,'#f0f3e8'],[1,TEAL]],hoverongaps:false,colorbar:{title:{text:'Overlap %'},thickness:10},
      hovertemplate:'%{y} / %{x}<br>Shared yes days: %{z:.1f}%<extra></extra>'}] : [],
      {margin:{l:50,r:40,t:10,b:45}}, 'A standalone candidate has no pairwise vote overlap.').catch(showError);
    page = 0;
    requestRender();
  }
  function renderLedger() {
    const sort = $('trade-sort').value;
    const rows = [...selectedRows].sort((a,b) => {
      if (sort === 'date') return b[C.date].localeCompare(a[C.date]) || a[C.symbol].localeCompare(b[C.symbol]);
      const av=a[C.return_pct], bv=b[C.return_pct];
      if(!A.finite(av)) return A.finite(bv) ? 1 : 0;
      if(!A.finite(bv)) return -1;
      return sort === 'best' ? bv-av : av-bv;
    });
    const pages = Math.max(1,Math.ceil(rows.length/25)); page = Math.min(page,pages-1);
    $('trades-body').innerHTML = rows.slice(page*25,(page+1)*25).map(r => `<tr><td>${escape(r[C.symbol])}</td><td>${escape(r[C.date])}</td><td>${escape(r[C.entry_date])||'—'}</td><td>${escape(r[C.exit_date])||'—'}</td><td>${escape(r[C.outcome_status])}</td><td class="${signedClass(r[C.return_pct])}">${number(r[C.return_pct])}</td><td>${r[C.excursions_complete] ? number(r[C.mae_pct]) : 'incomplete path'}</td><td>${escape(r[C.exit_reason])||'—'}</td></tr>`).join('') || '<tr><td colspan="8">No outcomes for this selection. No-fill attempts are not outcomes.</td></tr>';
    $('page-info').textContent = `Page ${page+1} / ${pages} · ${number(rows.length,0)} outcomes`;
    $('previous').disabled=page===0; $('next').disabled=page>=pages-1; $('export').disabled=!rows.length;
    $('ledger-note').textContent = 'All recorded outcomes for this selection. Unresolved rows have no realized return. CSV includes every filtered row and its trade ID.';
  }
  async function render() {
    const f=filters(), metric=$('metric').value, minimum=Number($('minimum').value);
    if(!Number.isInteger(minimum)||minimum<0){$('minimum').setCustomValidity('Enter a nonnegative whole number.');$('minimum').reportValidity();return;}
    $('minimum').setCustomValidity('');
    const rows=A.select(run.outcomes,{...f,label:null},C), stats=A.studyStats(rows,run.definitions,C);
    selectedRows=rows.filter(r=>r[C.label]===f.label);
    const s=stats.find(r=>r.label===f.label), scenario=JSON.parse(f.scenario);
    const filtered=stats.filter(r=>r.n>=minimum).sort((a,b)=>(b[metric]??-Infinity)-(a[metric]??-Infinity)||a.label.localeCompare(b.label));
    const period = f.scope===A.FULL ? 'Full-sample retrospective results.' : /^\d{4}$/.test(f.scope) ? 'Retrospective signal-year results.' : 'Declared chronological split; purged events are excluded.';
    $('scope-note').textContent = `${period} ${scenario[0]==='event' ? 'Gross close-to-close research marks, not executions.' : 'Net next-open simulations.'} One ${f.horizon}-day horizon and one exit/cost case at a time. ${scenario[0]==='one_position_replay' ? 'The replay blocks overlapping positions within each symbol.' : 'Symbols can overlap in time.'} These are event returns, not portfolio returns. No-fill decisions are excluded from the outcome ledger.`;
    $('selection-title').textContent=pretty(f.label);
    $('sample-badge').textContent=`${s.n<20?'SPARSE · ':''}${number(s.n,0)} CLOSED / ${number(s.symbols,0)} SYMBOLS`;
    $('kpis').innerHTML=kpi('Mean return',s.mean===null?'—':pct(s.mean),'Event-weighted',s.mean)+
      kpi('Median return',s.median===null?'—':pct(s.median),'Typical completed outcome',s.median)+
      kpi('Equal-symbol mean',s.equalSymbol===null?'—':pct(s.equalSymbol),'Each observed symbol has equal weight',s.equalSymbol)+
      kpi('Win rate',s.win===null?'—':pct(s.win),'Return strictly above zero')+
      kpi('Closed outcomes',number(s.n,0),`${number(s.unresolved,0)} unresolved; excluded from returns`)+
      kpi('Worst return',s.worst===null?'—':pct(s.worst),`5th percentile: ${pct(s.p05)}`,s.worst);
    $('insights').innerHTML=insight('Is the average carried by a tail?',s.n>1 ? `Mean ${pct(s.mean)} versus median ${pct(s.median)}. Excluding the single best completed event changes the mean to ${pct(s.withoutBest)}. This sensitivity check is descriptive.` : 'Too few completed outcomes to assess outlier sensitivity.')+
      insight('How broad is the pattern?',s.n ? `${s.positiveSymbols} of ${s.symbols} observed symbols have a positive mean. The largest symbol supplies ${pct(s.largestSymbolShare)} of completed events. Repeated events and shared market dates are dependent.` : 'No completed outcomes in this selection; unavailable results are not zero returns.')+
      insight('What needs another test?',`Compare year-by-year medians, parameter neighbors, and matched controls before choosing a hypothesis. ${run.metadata.config.neighbors ? 'One-at-a-time combined neighbors were included.' : 'Combined-rule neighbors were not run; solo variants do not test combined-parameter stability.'} ${s.n<20?'This sample has fewer than 20 completed outcomes.':''}`);
    const interval=run.intervals.find(r=>r.label===f.label&&r.horizon===f.horizon&&r.scope===f.scope&&JSON.stringify([r.cohort,r.exit_mode,r.fee_bps,r.slippage_bps])===f.scenario);
    $('uncertainty').textContent = f.symbol ? 'The saved joint-calendar-block interval covers all symbols; no interval is asserted for this single-symbol filter.' :
      interval&&A.finite(interval.ci_low_pct) ? `Saved 95% interval for the event-weighted mean: ${pct(interval.ci_low_pct)} to ${pct(interval.ci_high_pct)} (${interval.calendar_blocks} joint ${run.metadata.config.bootstrap_block_days}-day calendar blocks). Unadjusted for multiple comparisons.` :
        `Mean uncertainty unavailable${interval ? `: ${String(interval.uncertainty_reason).replaceAll('_',' ')}` : ' for this selection'}.`;
    renderParameters(f); renderLedger();
    $('study-count').textContent=`${filtered.length} of ${stats.length} attempted settings shown`;
    $('studies-body').innerHTML=filtered.map(r=>`<tr class="${r.label===f.label?'selected':''}"><td>${studyButton(r.label)}</td><td>${r.n}</td><td>${r.unresolved}</td><td>${r.symbols}</td><td class="${signedClass(r.mean)}">${number(r.mean)}</td><td class="${signedClass(r.median)}">${number(r.median)}</td><td>${number(r.equalSymbol)}</td><td>${number(r.win)}</td><td>${number(r.worst)}</td></tr>`).join('') || '<tr><td colspan="9">No study meets this minimum. Lower the minimum or change the filters.</td></tr>';
    const plots=[];
    plots.push(plot('distribution',s.n?[{type:'histogram',x:s.values,marker:{color:TEAL,line:{width:.5,color:'#fffefb'}},nbinsx:35,hovertemplate:'Return bin: %{x:.2f}%<br>Count: %{y}<extra></extra>'}]:[],
      {xaxis:{title:{text:'Return (%)'},gridcolor:'#e9ece4'},yaxis:{title:{text:'Completed outcomes'},gridcolor:'#e9ece4'},shapes:s.n?[{type:'line',x0:s.median,x1:s.median,y0:0,y1:1,yref:'paper',line:{color:GOLD,width:2,dash:'dash'}}]:[]}));
    const years=[...A.group(selectedRows,r=>r[C.date].slice(0,4))].sort().map(([year,rs])=>({year,...A.summarize(rs,C)}));
    plots.push(plot('years',years.some(y=>y.n)?['mean','median'].map((key,i)=>({type:'bar',name:key==='mean'?'Mean':'Median',x:years.map(y=>y.year),y:years.map(y=>y[key]),customdata:years.map(y=>y.n),marker:{color:i?GOLD:TEAL},hovertemplate:'%{x}<br>%{y:.2f}% · n=%{customdata}<extra>%{fullData.name}</extra>'})):[],{barmode:'group',xaxis:{type:'category',title:{text:'Signal year (UTC)'}},yaxis:{title:{text:'Return (%)'},gridcolor:'#e9ece4'}}));
    const controls=filtered.filter(r=>r.study_role!=='solo'&&A.finite(r[metric])).reverse();
    plots.push(plot('controls',controls.length?[{type:'bar',orientation:'h',x:controls.map(r=>r[metric]),y:controls.map(r=>pretty(r.label)),customdata:controls.map(r=>[r.n,r.label]),marker:{color:controls.map(r=>r.label===f.label?TEAL:r[metric]>=0?GREY:RED)},hovertemplate:'%{y}<br>%{x:.2f}% · n=%{customdata[0]}<extra></extra>'}]:[],{height:Math.max(300,controls.length*24+85),margin:{l:160,r:20,t:10,b:45},xaxis:{title:{text:`${$('metric').selectedOptions[0].text} (%)`},gridcolor:'#e9ece4'}}));
    const candidates=Object.keys(run.metadata.config.switches), cells=candidates.map(c=>[0,1,2,3].map(v=>stats.find(r=>r.label===`solo_${c}_v${v}`)));
    const z=cells.map(row=>row.map(r=>r&&r.n>=minimum?r[metric]:null));
    plots.push(plot('variants',z.flat().some(A.finite)?[{type:'heatmap',x:['v0','v1','v2','v3'],y:candidates,z,zmid:metric==='win'?50:0,colorscale:[[0,'#bc6153'],[.5,'#f4f1e4'],[1,TEAL]],customdata:cells.map(row=>row.map(r=>[r?.n||0,r?.label||''])),hoverongaps:false,colorbar:{thickness:10,title:{text:'%'}},hovertemplate:'%{y} · %{x}<br>%{z:.2f}% · n=%{customdata[0]}<extra></extra>'}]:[],{margin:{l:45,r:40,t:10,b:35},yaxis:{autorange:'reversed'}}));
    const selectedDefinition=run.definitions.find(d=>d.label===f.label);
    const soloControls=Object.entries(selectedDefinition.variants).map(([c,v])=>`solo_${c}_v${v}`);
    const matchedLabels=new Set([...soloControls,'same_estimator_dip','existing_low_volatility',
      'eligible_days',...run.definitions.filter(d=>d.study_role==='candidate_removal').map(d=>d.label)]);
    const matched=A.matchedComparisons(run.comparisons,f,P).filter(r=>A.finite(r.excess)&&matchedLabels.has(r.label)).sort((a,b)=>a.label.localeCompare(b.label));
    plots.push(plot('matched',matched.length?[{type:'bar',orientation:'h',x:matched.map(r=>r.excess),y:matched.map(r=>pretty(r.label)),customdata:matched.map(r=>[r.n,r.combinedN,r.controlN]),marker:{color:matched.map(r=>r.excess>=0?TEAL:RED)},hovertemplate:'%{y}<br>Selected study minus comparator: %{x:.2f} pp<br>Paired symbols: %{customdata[0]}<br>Completed selected / comparator: %{customdata[1]} / %{customdata[2]}<extra></extra>'}]:[],{margin:{l:145,r:25,t:10,b:45},xaxis:{title:{text:'Mean difference (percentage points)'},gridcolor:'#e9ece4'}},/^\d{4}$/.test(f.scope)?'The script saves matched comparisons for full sample and declared splits, not individual years.':'Select a multi-indicator study with completed matched comparisons. No paired samples for this selection.'));
    $('matched-note').textContent='Only symbols with completed outcomes on both sides enter each bar; symbol support can differ by control. Common eligibility does not require identical trade dates. A positive bar alone does not establish predictive value.';
    const symbols=[...A.group(s.completed,r=>r[C.symbol])].map(([symbol,rs])=>({symbol,...A.summarize(rs,C)})).sort((a,b)=>b.n-a.n||a.symbol.localeCompare(b.symbol)).slice(0,20).reverse();
    plots.push(plot('symbols',symbols.length?[{type:'bar',orientation:'h',x:symbols.map(r=>r.mean),y:symbols.map(r=>r.symbol),customdata:symbols.map(r=>[r.n,r.median]),marker:{color:symbols.map(r=>r.mean>=0?TEAL:RED)},hovertemplate:'%{y}<br>Mean %{x:.2f}% · median %{customdata[1]:.2f}%<br>n=%{customdata[0]}<extra></extra>'}]:[],{margin:{l:100,r:20,t:10,b:45},xaxis:{title:{text:'Mean return (%)'},gridcolor:'#e9ece4'},yaxis:{type:'category',tickfont:{size:9}}}));
    const excursions=s.completed.filter(r=>r[C.excursions_complete]&&A.finite(r[C.mae_pct]));
    plots.push(plot('excursions',excursions.length?[{type:'scattergl',mode:'markers',x:excursions.map(r=>r[C.mae_pct]),y:excursions.map(r=>r[C.return_pct]),text:excursions.map(r=>`${escape(r[C.symbol])} · ${r[C.date]}`),marker:{color:TEAL,opacity:.55,size:6},hovertemplate:'%{text}<br>MAE %{x:.2f}%<br>Return %{y:.2f}%<extra></extra>'}]:[],{xaxis:{title:{text:'Maximum adverse excursion (%)'},gridcolor:'#e9ece4'},yaxis:{title:{text:'Return (%)'},gridcolor:'#e9ece4'}}));
    await Promise.all(plots);
    for(const [id, handler] of [['variants',e=>{const label=e.points[0].customdata?.[1];if(label)chooseStudy(label);}],['symbols',e=>{$('symbol').value=e.points[0].y;page=0;requestRender();}]]){
      if($(id).removeAllListeners) $(id).removeAllListeners('plotly_click');
      if($(id).on) $(id).on('plotly_click',handler);
    }
    $('status').hidden=true;
  }
  function chooseStudy(label){$('study').value=label;page=0;requestRender();}
  function showError(error){$('status').hidden=false;$('status').className='status error';$('status').textContent=`The report could not render: ${error.message}. Rebuild the HTML with core/fair_value_report.py or open it in a current Edge/Chrome browser.`;}
  async function requestRender(){
    pending=true;if(busy)return;busy=true;
    try{while(pending){pending=false;await render();}}catch(error){showError(error);}finally{busy=false;}
  }
  try {
    if(typeof DecompressionStream==='undefined')throw new Error('This browser does not support offline gzip decoding');
    const bytes=Uint8Array.from(atob($('report-data').textContent.trim()),c=>c.charCodeAt(0));
    DATA=JSON.parse(await new Response(new Blob([bytes]).stream().pipeThrough(new DecompressionStream('gzip'))).text());
    $('report-data').remove();
    C=Object.fromEntries(DATA.outcome_columns.map((c,i)=>[c,i]));
    P=Object.fromEntries(DATA.comparison_columns.map((c,i)=>[c,i]));
    options('run',DATA.runs.map((r,i)=>[i,`${r.is_default?'Default':'Custom'} · ${r.metadata.config_id.slice(-8)}`]),Math.max(0,DATA.runs.findIndex(r=>r.is_default)));
    $('report').hidden=false;
    $('run').addEventListener('change',renderRun);
    for(const id of ['study','horizon','scenario','scope','symbol','metric'])$(id).addEventListener('change',()=>{page=0;requestRender();});
    $('minimum').addEventListener('input',()=>{page=0;requestRender();});
    $('reset').addEventListener('click',()=>{$('metric').value='median';$('minimum').value='5';renderRun();});
    $('studies-body').addEventListener('click',event=>{const target=event.target.closest('[data-study]');if(target)chooseStudy(target.dataset.study);});
    $('trade-sort').addEventListener('change',()=>{page=0;renderLedger();});
    $('previous').addEventListener('click',()=>{page--;renderLedger();});
    $('next').addEventListener('click',()=>{page++;renderLedger();});
    $('export').addEventListener('click',()=>{
      const f=filters();
      const header=['config_id','report_scope',...DATA.outcome_columns];
      const lines=[header,...selectedRows.map(r=>[run.metadata.config_id,f.scope,...r])].map(r=>r.map(A.csvCell).join(','));
      const url=URL.createObjectURL(new Blob(['\ufeff'+lines.join('\r\n')],{type:'text/csv;charset=utf-8'}));
      const link=document.createElement('a');link.href=url;link.download=`fair-value-${f.label}-${f.horizon}d.csv`;document.body.append(link);link.click();link.remove();setTimeout(()=>URL.revokeObjectURL(url),1000);
    });
    renderRun();
  }catch(error){showError(error);}
})();
