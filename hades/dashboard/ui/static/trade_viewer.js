'use strict';

const browserAudit={errors:[],externalRequests:[],resourceCount:0};
function publishAudit(){document.documentElement.dataset.browserAudit=JSON.stringify(browserAudit)}
window.addEventListener('error',event=>{browserAudit.errors.push(event.message||'Resource load failed');publishAudit()});
window.addEventListener('unhandledrejection',event=>{browserAudit.errors.push(String(event.reason));publishAudit()});
window.addEventListener('securitypolicyviolation',event=>{browserAudit.errors.push(`CSP: ${event.effectiveDirective} ${event.blockedURI}`);publishAudit()});
new PerformanceObserver(list=>{for(const resource of list.getEntries()){browserAudit.resourceCount++;const url=new URL(resource.name,location.href);if(['http:','https:'].includes(url.protocol)&&url.origin!==location.origin)browserAudit.externalRequests.push(url.href)}publishAudit()}).observe({type:'resource',buffered:true});
publishAudit();

if(document.body.dataset.viewerUnavailable!=='true'){
  const byId=id=>document.getElementById(id);
  const elements={
    timeframe:byId('viewer-timeframe'),fit:byId('viewer-fit-all'),reset:byId('viewer-reset'),state:byId('viewer-state'),
    notice:byId('viewer-notice'),chart:byId('viewer-chart'),overlay:byId('viewer-chart-overlay'),detail:byId('viewer-chart-detail'),
    heading:byId('viewer-chart-heading'),coverage:byId('viewer-coverage'),rows:byId('viewer-trade-rows'),
    empty:byId('viewer-table-empty'),tableNote:byId('viewer-table-note'),trades:byId('metric-trades'),
    closed:byId('metric-closed'),open:byId('metric-open'),markers:byId('metric-markers'),warnings:byId('metric-warnings'),
    rangeStart:byId('viewer-range-start'),rangeEnd:byId('viewer-range-end'),loadRange:byId('viewer-load-range'),
    fullRange:byId('viewer-full-range'),retry:byId('viewer-retry')
  };
  const token=document.body.dataset.parameterToken;
  const apiRoot=document.body.dataset.apiRoot||'/api/research/spikescope';
  const state={
    payload:null,transactions:[],candles:[],candleMeta:null,tradeById:new Map(),markerEvents:new Map(),
    selectedTradeId:null,sort:{key:'entryTime',direction:1},initialRange:null,dataToken:0,candleToken:0,
    dataAbort:null,candleAbort:null,chart:null,candleSeries:null,markerLayer:null,highlightLayer:null
  };
  const timeframeSeconds={'1m':60,'3m':180,'5m':300,'15m':900,'30m':1800,'1h':3600,'2h':7200,'4h':14400,'6h':21600,'8h':28800,'12h':43200,'1d':86400,'3d':259200,'1w':604800,'1M':2592000};

  function escapeHtml(value){return String(value??'').replace(/[&<>'"]/g,char=>({'&':'&amp;','<':'&lt;','>':'&gt;',"'":'&#39;','"':'&quot;'})[char])}
  function formatNumber(value,digits=8){if(value===null||value===undefined||!Number.isFinite(Number(value)))return '—';return Number(value).toLocaleString('en-US',{maximumFractionDigits:digits})}
  function formatUtc(epoch){if(!Number.isFinite(Number(epoch)))return '—';return new Date(Number(epoch)*1000).toISOString().replace('T',' ').replace('.000Z','Z')}
  function formatTradeTime(point){if(!point)return '—';return point.date_only?point.raw:formatUtc(point.epoch)}
  function trimDecimalZeros(value){const text=String(value??'').trim(),match=text.match(/^([+-]?\d+)(?:\.(\d*))?([eE][+-]?\d+)?$/);if(!match)return text;const fraction=(match[2]||'').replace(/0+$/,'');const whole=match[1].replace(/^-0$/,'0');return whole+(fraction?'.'+fraction:'')+(match[3]||'')}
  function formatPrice(point){if(!point)return '—';const raw=point.price_raw;if(raw!==null&&raw!==undefined&&raw!=='')return trimDecimalZeros(raw);return trimDecimalZeros(formatNumber(point.price,10))}
  function formatAxisTime(epoch){const intraday=state.candleMeta&&!/^\d+d$/.test(state.candleMeta.actual_timeframe)&&!['1w','1M'].includes(state.candleMeta.actual_timeframe);return new Intl.DateTimeFormat('en-GB',intraday?{timeZone:'UTC',year:'numeric',month:'short',day:'2-digit',hour:'2-digit',minute:'2-digit',hourCycle:'h23'}:{timeZone:'UTC',year:'numeric',month:'short',day:'2-digit'}).format(new Date(Number(epoch)*1000))}
  function setViewerState(label,kind='muted'){elements.state.textContent=label;elements.state.className=`badge ${kind}`}
  function showNotice(messages=[],kind='warn'){const values=(Array.isArray(messages)?messages:[messages]).filter(Boolean);elements.notice.hidden=!values.length;elements.notice.className=`viewer-notice ${kind}`;elements.notice.textContent=values.join(' · ')}
  function showOverlay(title,message,loading=false){elements.overlay.hidden=false;elements.overlay.innerHTML=`<div>${loading?'<img class="viewer-loading-mark" src="/static/icons/hades-logo.svg" width="36" height="36" alt=""><span class="viewer-spinner"></span>':''}<strong>${escapeHtml(title)}</strong><p>${escapeHtml(message)}</p></div>`}
  function hideOverlay(){elements.overlay.hidden=true}

  async function fetchJson(url,signal){
    const response=await fetch(url,{signal,cache:'no-store'});let payload;
    try{payload=await response.json()}catch{throw new Error(`Server returned ${response.status} without valid JSON.`)}
    if(!response.ok)throw new Error(payload.error||payload.detail||`Request failed (${response.status}).`);
    return payload;
  }

  function createChart(){
    if(!window.LightweightCharts)throw new Error('Pinned Lightweight Charts 5.2.1 failed to load.');
    state.chart=LightweightCharts.createChart(elements.chart,{
      autoSize:true,layout:{background:{type:LightweightCharts.ColorType.Solid,color:HadesCharts.color('viewer-canvas-bg')},textColor:HadesCharts.color('viewer-canvas-text'),attributionLogo:false,panes:{separatorColor:HadesCharts.color('canvas-border'),separatorHoverColor:HadesCharts.color('canvas-crosshair')}},
      grid:{vertLines:{color:HadesCharts.color('viewer-canvas-grid')},horzLines:{color:HadesCharts.color('viewer-canvas-grid')}},
      crosshair:{mode:LightweightCharts.CrosshairMode.Normal,vertLine:{color:HadesCharts.color('canvas-crosshair'),width:1,style:LightweightCharts.LineStyle.Dashed,labelBackgroundColor:HadesCharts.color('canvas-label-bg')},horzLine:{color:HadesCharts.color('canvas-crosshair'),width:1,style:LightweightCharts.LineStyle.Dashed,labelBackgroundColor:HadesCharts.color('canvas-label-bg')}},
      rightPriceScale:{borderColor:HadesCharts.color('canvas-border'),scaleMargins:{top:.12,bottom:.12}},
      timeScale:{borderColor:HadesCharts.color('canvas-border'),timeVisible:false,secondsVisible:false,rightOffset:6,barSpacing:7,minBarSpacing:.05,enableConflation:true},
      handleScroll:{mouseWheel:true,pressedMouseMove:true,horzTouchDrag:true,vertTouchDrag:false},handleScale:{axisPressedMouseMove:true,mouseWheel:true,pinch:true},
      localization:{locale:'en-US',timeFormatter:time=>typeof time==='number'?formatAxisTime(time):String(time)}
    });
    state.candleSeries=state.chart.addSeries(LightweightCharts.CandlestickSeries,{upColor:HadesCharts.color('chart-buy'),downColor:HadesCharts.color('chart-sell'),borderVisible:false,wickUpColor:HadesCharts.color('chart-buy'),wickDownColor:HadesCharts.color('chart-sell'),priceFormat:{type:'price',precision:6,minMove:.000001}});
    state.markerLayer=LightweightCharts.createSeriesMarkers(state.candleSeries,[],{autoScale:false});
    state.highlightLayer=LightweightCharts.createSeriesMarkers(state.candleSeries,[],{autoScale:false});
    state.chart.subscribeCrosshairMove(showCrosshair);
    HadesCharts.follow(state.chart, 'viewer', () => {
      state.candleSeries.applyOptions(HadesCharts.candles());
      // Recolor markers in place; theme changes must not select/pan a trade.
      for (const layer of [state.markerLayer, state.highlightLayer]) {
        layer.setMarkers(layer.markers().map(marker => ({...marker, color: HadesCharts.color(
          marker.text === 'SELECTED' ? 'chart-selected' : marker.shape === 'arrowUp' ? 'chart-buy' : 'chart-sell')})));
      }
    });
  }

  function clearChart(){
    state.candleSeries?.setData([]);state.markerLayer?.setMarkers([]);state.highlightLayer?.setMarkers([]);
    state.candles=[];state.candleMeta=null;state.markerEvents=new Map();state.initialRange=null;state.selectedTradeId=null;
    elements.detail.hidden=true;elements.coverage.textContent='No candle data loaded';elements.markers.textContent=state.payload?'0':'—';
  }

  function populateTimeframes(values){
    elements.timeframe.replaceChildren();
    const preferred=['dip','intraday-spike','intraday-dip-spike-combined'].includes(document.body.dataset.researchApp)?'5m':'1d';
    for(const value of values){const option=document.createElement('option');option.value=value;option.textContent=value;if(value===preferred)option.selected=true;elements.timeframe.appendChild(option)}
    elements.timeframe.disabled=!values.length;
    elements.fit.disabled=true;elements.reset.disabled=true;
  }

  function updateMetrics(){
    const summary=state.payload?.summary;
    elements.trades.textContent=summary?formatNumber(summary.selected_trades,0):'—';
    elements.closed.textContent=summary?formatNumber(summary.closed_trades,0):'—';
    elements.open.textContent=summary?formatNumber(summary.open_trades,0):'—';
    elements.markers.textContent=state.payload?'0':'—';
    const issueCount=(state.payload?.data_quality?.issues||[]).length+(state.payload?.data_quality?.missing_canonical_fields?.length?1:0)+(state.payload?.truncation?.truncated?1:0);
    elements.warnings.textContent=state.payload?formatNumber(issueCount,0):'—';
  }

  function warningMessages(){
    const messages=[...(state.payload?.data_quality?.issues||[])];
    const missing=state.payload?.data_quality?.missing_canonical_fields||[];
    if(missing.length)messages.push(`Artifact does not store ${missing.length} optional canonical field${missing.length===1?'':'s'}; unavailable values remain null`);
    const truncated=state.payload?.truncation;
    if(truncated?.truncated)messages.push(`Trade response limited to ${truncated.returned.toLocaleString()} of ${truncated.total.toLocaleString()} rows`);
    if(state.candleMeta?.aggregated)messages.push(`Candle request automatically coarsened from ${state.candleMeta.requested_timeframe} to ${state.candleMeta.actual_timeframe} to remain within ${state.candleMeta.max_candles.toLocaleString()} candles`);
    return messages;
  }

  function queryRange(){
    if(elements.rangeStart?.value||elements.rangeEnd?.value){
      if(!elements.rangeStart.value||!elements.rangeEnd.value)throw new Error('Choose both range dates.');
      const start=Date.parse(`${elements.rangeStart.value}T00:00:00Z`)/1000;
      const end=Date.parse(`${elements.rangeEnd.value}T23:59:59Z`)/1000;
      if(!Number.isFinite(start)||!Number.isFinite(end)||start>end)throw new Error('Choose a valid UTC date range with the start on or before the end.');
      return {start,end};
    }
    const times=[];for(const trade of state.transactions){if(trade.entry)times.push(trade.entry.epoch);if(trade.exit)times.push(trade.exit.epoch)}
    if(!times.length)return null;
    const minimum=Math.min(...times),maximum=Math.max(...times),span=Math.max(86400,maximum-minimum);
    const seconds=timeframeSeconds[elements.timeframe.value]||86400;
    const context=Math.max(7*86400,20*seconds,Math.min(90*86400,span*.08));
    return {start:Math.floor(minimum-context),end:Math.ceil(maximum+context+seconds)};
  }

  function updatePriceFormat(){
    let maximum=0;for(const candle of state.candles)maximum=Math.max(maximum,Math.abs(candle.open),Math.abs(candle.high),Math.abs(candle.low),Math.abs(candle.close));
    const precision=maximum>=100?2:maximum>=1?4:maximum>=.01?6:8;
    state.candleSeries.applyOptions({priceFormat:{type:'price',precision,minMove:10**-precision}});
  }
  function utcDate(epoch){return new Date(Number(epoch)*1000).toISOString().slice(0,10)}
  function binarySearchCandle(epoch){let low=0,high=state.candles.length;while(low<high){const middle=(low+high)>>1;if(state.candles[middle].time<=epoch)low=middle+1;else high=middle}return Math.max(0,low-1)}
  function anchorPoint(point,dateFirst){
    if(!point||!state.candles.length)return null;if(point.date_only){const exact=dateFirst.get(point.raw.slice(0,10));if(exact!==undefined)return exact;if(state.candleMeta?.aggregated){const prior=state.candles[binarySearchCandle(point.epoch)];return prior&&point.epoch>=prior.time&&point.epoch-prior.time<(state.candleMeta.bucket_days||1)*86400?prior.time:null}return null}
    const index=binarySearchCandle(point.epoch),prior=state.candles[index],next=state.candles[index+1];
    if(!prior)return next?.time??null;if(!next)return prior.time;return Math.abs(point.epoch-prior.time)<=Math.abs(next.time-point.epoch)?prior.time:next.time;
  }

  function installMarkers(){
    const dateFirst=new Map();for(const candle of state.candles){const day=utcDate(candle.time);if(!dateFirst.has(day))dateFirst.set(day,candle.time)}
    const markers=[],eventsByTime=new Map();
    for(const trade of state.transactions){for(const side of ['entry','exit']){const point=trade[side];if(!point||!['BUY','SELL'].includes(point.role))continue;const anchor=anchorPoint(point,dateFirst);point.chart_time=anchor;if(anchor===null)continue;const event={trade,side,point};if(!eventsByTime.has(anchor))eventsByTime.set(anchor,[]);eventsByTime.get(anchor).push(event);const buy=point.role==='BUY';markers.push({time:anchor,position:buy?'atPriceBottom':'atPriceTop',price:point.price,color:buy?HadesCharts.color('chart-buy'):HadesCharts.color('chart-sell'),shape:buy?'arrowUp':'arrowDown',text:`${point.role} ${formatNumber(point.price,6)}`,size:1.15})}}
    markers.sort((a,b)=>a.time-b.time);state.markerLayer.setMarkers(markers);state.highlightLayer.setMarkers([]);state.markerEvents=eventsByTime;return markers.length;
  }

  function eventDetailHtml(events,heading='Events on candle'){
    const shown=events.slice(0,8).map(({trade,point})=>{
      const pnl=trade.pnl!==null?`${formatNumber(trade.pnl,8)} (${trade.pnl_label||'stored P&L'})`:'—';
      const performance=trade.pnl_pct!==null?`${formatNumber(trade.pnl_pct,6)}% (${trade.performance_label||'stored return'})`:'—';
      const recorded=point.date_only?`${escapeHtml(point.raw)} (date only; anchored to ${state.candleMeta?.aggregated?'the containing UTC candle bucket':'this UTC day'})`:escapeHtml(formatUtc(point.epoch));
      return `<div class="viewer-detail-event"><span class="${point.role==='BUY'?'role-buy':'role-sell'}">${escapeHtml(point.role)}</span> · ${escapeHtml(trade.label)} · <strong>${escapeHtml(trade.symbol)}</strong><br>Recorded: ${recorded} · Price: <strong>${escapeHtml(formatPrice(point))}</strong><br>Trade: ${escapeHtml(trade.id)} · Position: ${escapeHtml(trade.direction||'Unavailable')} · ${escapeHtml(pnl)} · ${escapeHtml(performance)}</div>`;
    }).join('');
    const more=events.length>8?`<div class="viewer-detail-event">+ ${events.length-8} more events on this candle</div>`:'';
    return `<div class="viewer-detail-title">${escapeHtml(heading)}</div>${shown}${more}`;
  }

  function showCrosshair(param){
    if(!param?.time||!state.candles.length){if(!state.selectedTradeId)elements.detail.hidden=true;return}
    const time=Number(param.time),events=state.markerEvents.get(time);
    if(events?.length){elements.detail.innerHTML=eventDetailHtml(events);elements.detail.hidden=false;return}
    if(state.selectedTradeId)return;const candle=param.seriesData.get(state.candleSeries);if(!candle){elements.detail.hidden=true;return}
    elements.detail.innerHTML=`<div class="viewer-detail-title">${escapeHtml(formatUtc(time))}</div>O ${escapeHtml(formatNumber(candle.open,8))} · H ${escapeHtml(formatNumber(candle.high,8))} · L ${escapeHtml(formatNumber(candle.low,8))} · C ${escapeHtml(formatNumber(candle.close,8))}`;elements.detail.hidden=false;
  }

  function sortValue(trade,key){return {
    id:trade.id,entryTime:trade.entry?.epoch,entryPrice:trade.entry?.price,
    exitTime:trade.exit?.epoch,exitPrice:trade.exit?.price,
    quantity:trade.quantity,notional:trade.entry_notional,pnl:trade.pnl,pnlPct:trade.pnl_pct,
    status:trade.status,reason:trade.exit_reason
  }[key]}
  function compareTrades(a,b){
    const av=sortValue(a,state.sort.key),bv=sortValue(b,state.sort.key);let result=0;
    if(av===null||av===undefined)result=(bv===null||bv===undefined)?0:1;
    else if(bv===null||bv===undefined)result=-1;
    else if(typeof av==='number'&&typeof bv==='number')result=(av-bv)*state.sort.direction;
    else result=String(av).localeCompare(String(bv))*state.sort.direction;
    return result||String(a.id).localeCompare(String(b.id));
  }
  function outcomeCell(value,label,digits=8){return value===null||value===undefined?'—':`${escapeHtml(formatNumber(value,digits))}<span class="subline">${escapeHtml(label||'Stored measure')}</span>`}
  function renderTable(){
    elements.rows.replaceChildren();
    if(!state.transactions.length){elements.empty.hidden=false;elements.empty.textContent=state.payload?'No matching trades are stored for this exact parameter identity.':'Loading transactions…';elements.tableNote.textContent='No transactions to display.';return}
    elements.empty.hidden=true;const sorted=[...state.transactions].sort(compareTrades);
    for(const trade of sorted){
      const row=document.createElement('tr');row.dataset.tradeId=trade.id;if(trade.id===state.selectedTradeId)row.classList.add('selected');
      const pnlClass=trade.pnl>0?'positive':trade.pnl<0?'negative':'muted-text',returnClass=trade.pnl_pct>0?'positive':trade.pnl_pct<0?'negative':'muted-text';
      const openDetail=trade.status==='open'?(trade.expected_exit_date?`<span class="subline">Expected exit: ${escapeHtml(trade.expected_exit_date)} · ${escapeHtml(['immature','pending'].includes(trade.outcome_status)?'Pending horizon':['missing_exit_candle','missing_forward_candle'].includes(trade.outcome_status)?'Missing completed forward candle':'Outcome unavailable')}</span>`:'<span class="subline">Outcome unavailable</span>'):'';
      row.innerHTML=`<td>${escapeHtml(formatTradeTime(trade.entry))}</td><td>${escapeHtml(formatPrice(trade.entry))}</td><td class="${trade.exit?'':'muted-text'}">${escapeHtml(formatTradeTime(trade.exit))}</td><td>${escapeHtml(formatPrice(trade.exit))}</td><td>${escapeHtml(formatNumber(trade.quantity,12))}</td><td>${escapeHtml(formatNumber(trade.entry_notional,8))}</td><td class="${pnlClass}">${outcomeCell(trade.pnl,trade.pnl_label,8)}</td><td class="${returnClass}">${outcomeCell(trade.pnl_pct,trade.performance_label,6)}</td><td><span class="badge ${trade.status==='closed'?'good':'warn'}">${escapeHtml(trade.status||'Unavailable')}</span>${openDetail}</td><td>${escapeHtml(trade.exit_reason||'—')}</td><td><code>${escapeHtml(trade.id)}</code><span class="subline">${escapeHtml(trade.trade_id||'No trade_id')}</span></td>`;
      row.tabIndex=0;row.setAttribute('aria-label',`Focus trade ${trade.id} on chart`);
      row.addEventListener('click',()=>focusTrade(trade.id));
      row.addEventListener('keydown',event=>{if(event.key==='Enter'||event.key===' '){event.preventDefault();focusTrade(trade.id,true)}});
      elements.rows.appendChild(row);
    }
    const truncation=state.payload.truncation;
    elements.tableNote.textContent=truncation.truncated?`Showing the first ${truncation.returned.toLocaleString()} of ${truncation.total.toLocaleString()} exact-parameter transactions. Click a row to focus its markers.`:`${sorted.length.toLocaleString()} transaction${sorted.length===1?'':'s'} · click a row to focus its markers.`;
  }

  function focusTrade(tradeId,keyboard=false){
    const trade=state.tradeById.get(tradeId);if(!trade)return;state.selectedTradeId=tradeId;renderTable();
    if(keyboard)[...elements.rows.children].find(row=>row.dataset.tradeId===tradeId)?.focus();
    if(!state.candles.length||trade.entry?.chart_time===null||trade.entry?.chart_time===undefined)return;
    const points=[trade.entry,trade.exit].filter(point=>point?.chart_time!==null&&point?.chart_time!==undefined);state.highlightLayer.setMarkers(points.map(point=>({time:point.chart_time,position:'atPriceMiddle',price:point.price,color:HadesCharts.color('chart-selected'),shape:'circle',text:'SELECTED',size:2})).sort((a,b)=>a.time-b.time));
    const from=Math.min(...points.map(point=>point.chart_time)),to=Math.max(...points.map(point=>point.chart_time));
    const seconds=state.candleMeta.bucket_days?state.candleMeta.bucket_days*86400:timeframeSeconds[state.candleMeta.actual_timeframe]||86400,span=Math.max(to-from,seconds*12),context=Math.max(seconds*12,Math.min(span*.45,60*86400));
    state.chart.timeScale().setVisibleRange({from:from-context,to:to+context});state.candleSeries.priceScale().applyOptions({autoScale:true});
    elements.detail.innerHTML=eventDetailHtml(points.map(point=>({trade,side:point===trade.entry?'entry':'exit',point})),`Selected · ${trade.id}`);elements.detail.hidden=false;
    const chartCard=document.querySelector('.viewer-chart-card');chartCard.scrollIntoView({behavior:'smooth',block:'start'});
    if(keyboard){chartCard.tabIndex=-1;chartCard.focus({preventScroll:true})}
  }

  function resetView(){state.selectedTradeId=null;state.highlightLayer?.setMarkers([]);elements.detail.hidden=true;if(state.initialRange)state.chart.timeScale().setVisibleRange(state.initialRange);else state.chart.timeScale().fitContent();state.candleSeries?.priceScale().applyOptions({autoScale:true});renderTable()}

  async function loadCandles(){
    let range;
    try{range=queryRange()}catch(error){showNotice(error.message,'bad');return}
    state.candleToken+=1;const requestToken=state.candleToken;state.candleAbort?.abort();state.candleAbort=new AbortController();clearChart();renderTable();
    if(!range){showOverlay('No marker times','Stored trades do not contain valid entry times for candle alignment.');setViewerState('No marker times','warn');showNotice(warningMessages());return}
    if(elements.retry)elements.retry.hidden=true;
    const timeframe=elements.timeframe.value;showOverlay('Loading candles','Querying a bounded continuous window from the completed read-only candle store.',true);setViewerState('Loading candles','warn');
    const params=new URLSearchParams({timeframe,start:String(range.start),end:String(range.end)});
    try{
      const payload=await fetchJson(`${apiRoot}/trade-viewer/${encodeURIComponent(token)}/candles?${params}`,state.candleAbort.signal);if(requestToken!==state.candleToken)return;
      state.candleMeta=payload;state.candles=payload.candles||[];updatePriceFormat();state.candleSeries.setData(state.candles);
      const markerCount=installMarkers();state.chart.timeScale().applyOptions({timeVisible:!/^\d+d$/.test(payload.actual_timeframe)&&!['1w','1M'].includes(payload.actual_timeframe),secondsVisible:['1m','3m','5m','15m','30m'].includes(payload.actual_timeframe)});
      state.chart.timeScale().fitContent();state.initialRange=state.chart.timeScale().getVisibleRange();state.candleSeries.priceScale().applyOptions({autoScale:true});
      elements.markers.textContent=formatNumber(markerCount,0);elements.coverage.textContent=`${payload.symbol}@${payload.actual_timeframe} · ${formatUtc(payload.coverage.start)} → ${formatUtc(payload.coverage.end)} · ${payload.coverage.count.toLocaleString()} candles${payload.aggregated?' · automatically bounded from '+payload.requested_timeframe:''}`;
      elements.heading.textContent=`${payload.symbol} candlesticks`;elements.fit.disabled=false;elements.reset.disabled=false;hideOverlay();setViewerState('Ready','good');showNotice(warningMessages());
      if(location.hash.startsWith('#trade-')){try{const selected=decodeURIComponent(location.hash.slice(7));if(state.tradeById.has(selected))focusTrade(selected)}catch{}}
    }catch(error){if(error.name==='AbortError')return;showOverlay('Candle data unavailable',error.message);setViewerState('Transactions ready · chart unavailable','bad');elements.coverage.textContent='Transaction table remains available; no candle database was modified.';elements.fit.disabled=true;elements.reset.disabled=true;if(elements.retry)elements.retry.hidden=false;showNotice([...warningMessages(),error.message],'bad')}
  }

  async function loadTrades(){
    state.dataToken+=1;const requestToken=state.dataToken;state.dataAbort?.abort();state.dataAbort=new AbortController();showOverlay('Loading transactions','Reading this exact parameter identity from the research artifact.',true);setViewerState('Loading trades','warn');
    try{
      const payload=await fetchJson(`${apiRoot}/trade-viewer/${encodeURIComponent(token)}`,state.dataAbort.signal);if(requestToken!==state.dataToken)return;
      state.payload=payload;state.transactions=payload.transactions||[];state.tradeById=new Map(state.transactions.map(trade=>[trade.id,trade]));populateTimeframes(payload.available_candle_timeframes||[]);updateMetrics();renderTable();showNotice(warningMessages());
      if(elements.loadRange){elements.loadRange.disabled=false;elements.fullRange.disabled=false}
      if(elements.retry)elements.retry.hidden=true;
      if(!state.transactions.length){showOverlay('No matching trades','No transactions are stored for this exact parameter identity.');setViewerState('Empty','muted');return}
      if(!payload.available_candle_timeframes?.length){showOverlay('Candle data unavailable',`No completed candle database covers ${payload.parameter.symbol}. The transaction table remains available.`);setViewerState('Transactions ready · chart unavailable','bad');return}
      if(!state.chart){showOverlay('Chart library unavailable','Transaction table remains available.');setViewerState('Transactions ready · chart unavailable','bad');if(elements.retry)elements.retry.hidden=false;return}
      await loadCandles();
    }catch(error){if(error.name==='AbortError')return;setViewerState('Error','bad');showNotice(error.message,'bad');showOverlay('Trade data unavailable',error.message);elements.empty.hidden=false;elements.empty.textContent='Transactions could not be loaded.';elements.tableNote.textContent='Research data request failed.';if(elements.retry)elements.retry.hidden=false}
  }

  try{createChart()}catch(error){setViewerState('Chart unavailable','bad');showNotice(error.message,'bad');showOverlay('Chart library unavailable',error.message)}
  elements.timeframe.addEventListener('change',()=>state.chart&&loadCandles());
  elements.fit.addEventListener('click',()=>{if(state.candles.length){state.chart.timeScale().fitContent();state.candleSeries.priceScale().applyOptions({autoScale:true})}});
  elements.reset.addEventListener('click',resetView);
  elements.loadRange?.addEventListener('click',()=>state.chart&&loadCandles());
  elements.fullRange?.addEventListener('click',()=>{elements.rangeStart.value='';elements.rangeEnd.value='';if(state.chart)loadCandles()});
  elements.retry?.addEventListener('click',()=>{if(!state.chart){try{createChart()}catch(error){showNotice(error.message,'bad');return}}if(state.payload)loadCandles();else loadTrades()});
  document.querySelectorAll('[data-viewer-sort]').forEach(header=>{
    header.tabIndex=0;
    header.setAttribute('aria-label',`Sort by ${header.textContent.trim()}`);
    const sort=()=>{const key=header.dataset.viewerSort;if(state.sort.key===key)state.sort.direction*=-1;else state.sort={key,direction:['pnl','pnlPct','entryTime','exitTime'].includes(key)?-1:1};renderTable()};
    header.addEventListener('click',sort);
    header.addEventListener('keydown',event=>{if(event.key==='Enter'||event.key===' '){event.preventDefault();sort()}});
  });
  loadTrades();
}
