"use strict";

const $ = (selector, root = document) => root.querySelector(selector);
const workspace = $("#workspace"), dialog = $("#editor"), dialogBody = $("#dialog-body");
const token = $('meta[name="lab-token"]').content;
const PAGE = 25;
const RUN_HISTORY_PREFERENCE = "hades.researchLab.runHistoryCollapsed";
function runHistoryPreference() {
  try {return localStorage.getItem(RUN_HISTORY_PREFERENCE)==="true";} catch (_) {return false;}
}
const ACCOUNTING_PREFERENCE="hades.researchLab.accounting";
const accountingLabels={original:"Original",stop80:"−80%",stop60:"−60%",stop40:"−40%"};
function accountingPreference(){try{const saved=localStorage.getItem(ACCOUNTING_PREFERENCE);return Object.hasOwn(accountingLabels,saved)?saved:"stop80";}catch(_){return "stop80";}}
const state = {experiments: [], runs: [], defaults: {}, shortlistCount: 0, notesCount: 0,
  accounting:accountingPreference(),
  compareIds: [], compareOffset: 0, compareBenchmark: "", compareSort: "mean", compareRanking: "baseline",
  runOffset: 0, runBenchmark: "", runSort: "mean", runHistoryCollapsed:runHistoryPreference(), metricsOffset: 0, metricsBenchmark: "",
  metricsSort:"mean_return_pct", metricsDescending:"true", metricsMinClosed:"0", metricsCoverage:false, epoch: 0};
const standalonePolicies = {long_only: "Always long", crash_long_spike_short: "Crash long / Spike short"};
const policies = {long_only: "Always long", candle_direction: "Candle direction", reverse_candle: "Reverse candle direction", crash_long_spike_short: "Crash long / Spike short"};
const reviews = ["untested", "investigating", "promising", "rejected"];
const metricNames = {mean: "Mean return", median: "Median return", win: "Win rate", trades: "Closed trades", mae: "Worst MAE"};
const metricKeys = {mean: "mean_return_pct", median: "median_return_pct", win: "win_rate_pct", trades: "closed_trades", mae: "worst_mae_pct"};
const views = ["overview", "experiments", "runs", "metrics", "compare", "shortlist", "notes"];
const esc = value => String(value ?? "").replace(/[&<>"']/g, c => ({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"})[c]);
const number = value => value == null ? "—" : Number(value).toLocaleString(undefined, {maximumFractionDigits: 0});
const pct = (value, signed = false) => value == null || !Number.isFinite(Number(value)) ? "—" : `${signed && Number(value) > 0 ? "+" : ""}${Number(value).toFixed(2)}%`;
const signClass = value => value == null ? "muted-value" : value > 0 ? "positive" : value < 0 ? "negative" : "neutral";
const signed = value => `<span class="${signClass(value)}">${pct(value, true)}</span>`;
const dateTime = value => value ? new Date(value).toLocaleString(undefined, {year:"numeric",month:"short",day:"numeric",hour:"2-digit",minute:"2-digit"}) : "—";
const clone = value => JSON.parse(JSON.stringify(value));
const completeRuns = () => state.runs.filter(r => r.state === "complete");
const viewableRuns = () => completeRuns().filter(r=>!r.accounting_unavailable);
const shortVolatilityStudy = kind => ["volatility_spike_short","volatility_spike_short_all_markets"].includes(kind);
const highVolatilityStudy = kind => ["volatility_spike","volatility_spike_all_markets","volatility_spike_directional","volatility_spike_directional_all_markets"].includes(kind)||shortVolatilityStudy(kind);
const directionalVolatilityStudy = kind => ["low_volatility_directional","low_volatility_directional_all_markets","volatility_spike_directional","volatility_spike_directional_all_markets"].includes(kind);
const dailyVolatilityStudy = kind => ["low_volatility","low_volatility_all_markets"].includes(kind)||highVolatilityStudy(kind)||directionalVolatilityStudy(kind);
const dailyVolatilityScript = kind => shortVolatilityStudy(kind)?"03b_high_volotile_short.py":["low_volatility","low_volatility_all_markets"].includes(kind)?"03_low_volatile.py":null;
const retiredSourceGuidance = "This producer has been retired from Lab source discovery; archived results remain available.";
const studyScripts = {price_spike:"05_spike_price.py",price_spike_all_markets:"05_spike_price.py",price_spike_short:"05a_spike_price_short.py",price_spike_short_all_markets:"05a_spike_price_short.py",btc_atr_alt:"06_btc_alt_atr.py",btc_atr_alt_bottom:"06a_btc_alt_atr_bottom.py",btc_atr_alt_short:"06b_btc_alt_atr_short.py",btc_atr_alt_bottom_short:"06c_btc_alt_atr_bottom_short.py",spike_atr:"07_spike_atr.py"};
const studyTitles = {price_spike:"Price Spike",price_spike_all_markets:"Price Spike \u00b7 all markets",price_spike_short:"Price Spike \u00b7 short",price_spike_short_all_markets:"Price Spike \u00b7 short \u00b7 all markets",btc_atr_alt:"BTC ATR / Altcoins",btc_atr_alt_bottom:"BTC ATR Bottom / Altcoins",btc_atr_alt_short:"BTC ATR / Altcoins \u00b7 short",btc_atr_alt_bottom_short:"BTC ATR Bottom / Altcoins \u00b7 short",spike_atr:"BTC ATR + ADX"};
const pooledStudy = kind => ["dip_all_markets","price_spike_all_markets","price_spike_short_all_markets","low_volatility_all_markets","low_volatility_directional_all_markets","volatility_spike_all_markets","volatility_spike_short_all_markets","volatility_spike_directional_all_markets","btc_atr_alt","btc_atr_alt_bottom","btc_atr_alt_short","btc_atr_alt_bottom_short"].includes(kind);
const importedStudy = kind => dailyVolatilityStudy(kind) || Object.hasOwn(studyScripts,kind) || ["dip","dip_all_markets"].includes(kind);
const comparableRuns = () => viewableRuns().filter(r=>!importedStudy(r.kind));
const activeRun = () => state.runs.find(r => ["queued", "running"].includes(r.state));
const runById = id => state.runs.find(r => r.id === id);
const expById = id => state.experiments.find(e => e.id === id);
const status = value => `<span class="status ${esc(value)}">${esc(value)}</span>`;
const option = (value, label, selected) => `<option value="${esc(value)}"${value === selected ? " selected" : ""}>${esc(label)}</option>`;
const button = (action, label, data = {}, css = "secondary small", disabled = false) => `<button type="button" class="button ${css}" data-action="${action}" ${Object.entries(data).map(([k,v])=>`data-${k}="${esc(v)}"`).join(" ")}${disabled ? " disabled" : ""}>${esc(label)}</button>`;
const head = (title, subtitle, actions = "") => `<div class="page-head"><div><div class="eyebrow">Research workspace</div><h1>${esc(title)}</h1><p>${esc(subtitle)}</p></div><div class="headline-actions">${actions}</div></div>`;
const panel = (title, content, actions = "") => `<section class="panel"><div class="panel-head"><h2>${esc(title)}</h2>${actions}</div>${content}</section>`;
const empty = text => `<div class="empty">${esc(text)}</div>`;

async function api(path, {method = "GET", body} = {}) {
  if(method==="GET"&&["/bootstrap","/runs","/compare","/shortlist"].some(prefix=>path===prefix||path.startsWith(prefix+"?")||path.startsWith(prefix+"/")))path+=`${path.includes("?")?"&":"?"}accounting=${encodeURIComponent(state.accounting)}`;
  const options = {method, headers: {"X-Lab-Token": token}};
  if (body !== undefined) { options.headers["Content-Type"] = "application/json"; options.body = JSON.stringify(body); }
  const response = await fetch(`/api${path}`, options);
  if (!response.ok) {
    let message = `Request failed (${response.status})`;
    try {
      const detail = (await response.json()).detail;
      if (Array.isArray(detail)) message = detail.map(x => `${x.loc?.slice(1).join(".") || "Input"}: ${x.msg}`).join("\n");
      else if (detail) message = String(detail);
    } catch (_) { /* Non-JSON response has the HTTP status. */ }
    throw Error(message);
  }
  return response.headers.get("content-type")?.includes("json") ? response.json() : response.text();
}

let toastTimer;
function toast(message, error = false) {
  const el = $("#toast"); el.textContent = message; el.className = error ? "toast error" : "toast"; el.hidden = false;
  clearTimeout(toastTimer); toastTimer = setTimeout(() => el.hidden = true, error ? 8000 : 3500);
}
function setNav() {
  $("#accounting-mode").value=state.accounting;
  $("#nav-runs").textContent = state.runs.length;
  $("#nav-shortlist").textContent = state.shortlistCount;
  const current = route().view;
  document.querySelectorAll("[data-nav]").forEach(a => a.dataset.nav === current ? a.setAttribute("aria-current","page") : a.removeAttribute("aria-current"));
  const active = activeRun(), label = $("#live-status");
  label.textContent = active ? "Run in progress" : "Local · ready";
  label.className = `status ${active ? "running" : "complete"}`;
}
async function bootstrap() {
  const data = await api("/bootstrap");
  state.experiments = data.experiments; state.runs = data.runs; state.defaults = data.defaults;
  state.shortlistCount = data.shortlist_count; state.notesCount = data.notes_count;
  state.compareIds = state.compareIds.filter(id => runById(id)?.state === "complete"&&!runById(id)?.accounting_unavailable);
  setNav();
}
function route() {
  const [view, id] = location.hash.slice(1).split("/");
  return {view: views.includes(view) ? view : "overview", id};
}
function go(view, id = "") {
  const hash = `#${view}${id ? `/${id}` : ""}`;
  if (location.hash === hash) render(); else location.hash = hash;
}
function metricCard(label, value, hint) {return `<div class="metric-card"><span class="label">${esc(label)}</span><strong>${esc(value)}</strong><span class="hint">${esc(hint)}</span></div>`;}
function accountingNotice(){const label=accountingLabels[state.accounting];return state.accounting!=="original"?`<div class="accounting-note"><strong>${label} stop accounting.</strong> A completed trade with measured MAE ≤ ${label} is assigned a ${label} return and MAE. Original entry/exit schedules and basket reservations are unchanged; unmeasured and pending trades are not assumed stopped. Select Original to see uncapped results.</div>`:"";}
function metricsCells(metrics) {return `<td class="numeric">${signed(metrics.mean_return_pct)}</td><td class="numeric">${signed(metrics.median_return_pct)}</td><td class="numeric">${pct(metrics.win_rate_pct)}</td><td class="numeric">${number(metrics.closed_trades)}</td>${state.accounting!=="original"?`<td class="numeric">${number(metrics.stopped_trades)}</td>`:""}<td class="numeric">${signed(metrics.worst_mae_pct)}</td>`;}
function paramSummary(s, kind="combined") {
  if ("atr_top_pct" in s) return `<div class="param-summary"><b class="benchmark-tag">${s.symbol==="ALL"?"All markets":esc(s.symbol)} &middot; BTC ATR + ADX</b><span>ATR(${esc(s.atr_period)}) top ${esc(s.atr_top_pct)}% &middot; prior ${esc(s.atr_percentile_lookback)} bars</span><span>ADX(${esc(s.adx_period)}) &ge; ${esc(s.adx_high_min)} &middot; direction ${esc(s.direction_lookback_days)}d &middot; doji ${esc(s.doji_max_body_pct)}%</span><span>Hold <b>${esc(s.horizon_days)}d</b></span></div>`;
  if ("bottom_count" in s) return `<div class="param-summary"><b class="benchmark-tag">All markets &middot; ${esc(s.benchmark_symbol)} ATR Bottom / Altcoins &middot; ${s.position_side==="short"?"short":"long"}</b><span>Raw ATR(${esc(s.atr_period)}) bottom ${esc(s.bottom_count)} of ${esc(s.lookback_bars)} bars</span><span>Hold <b>${esc(s.horizon_bars)}d</b></span></div>`;
  if ("top_count" in s) return `<div class="param-summary"><b class="benchmark-tag">All markets &middot; ${esc(s.benchmark_symbol)} ATR / Altcoins &middot; ${s.position_side==="short"?"short":"long"}</b><span>Raw ATR(${esc(s.atr_period)}) rank &le; ${esc(s.top_count)} of ${esc(s.lookback_bars)} bars</span><span>Hold <b>${esc(s.horizon_bars)}d</b></span></div>`;
  if ("window_days" in s) return `<div class="param-summary"><b class="benchmark-tag">${s.grouping_scope==="all_markets"?"All markets":esc(s.symbol)} &middot; Price Spike &middot; ${s.position_side==="short"?"short":"long"}</b><span>First close hit &gt; ${esc(s.target_return_pct)}% in ${esc(s.window_days)}d</span><span>Hold <b>${esc(s.forward_days)}d</b></span></div>`;
  if ("volatility_window_days" in s) return `<div class="param-summary"><b class="benchmark-tag">${s.grouping_scope==="all_markets"?"All markets":esc(s.symbol)} &middot; ${highVolatilityStudy(s.study)?"High Volatility":"Low Volatility"} &middot; ${directionalVolatilityStudy(s.study)?"long / short":shortVolatilityStudy(s.study)?"short":"long"}</b><span>${highVolatilityStudy(s.study)?`Top ${esc(100-s.percentile_threshold_pct)}% (rank &ge; ${esc(s.percentile_threshold_pct)}%)`:`Bottom ${esc(s.percentile_threshold_pct)}%`} &middot; volatility window ${esc(s.volatility_window_days)}d</span><span>Prior windows ${esc(s.minimum_prior_history_windows)} &middot; hold <b>${esc(s.forward_horizon_days)}d</b></span>${directionalVolatilityStudy(s.study)?"<span>Short if 3-day-ago open &gt; signal close, otherwise long</span>":""}</div>`;
  if ("analysis" in s) return `<div class="param-summary"><b class="benchmark-tag">${s.grouping_scope==="all_markets"?"All markets":esc(s.symbol)} &middot; ${esc(s.analysis)} &middot; ${s.analysis==="vol-threshold-directional"?"long / short":s.analysis.endsWith("-short")?"short":"long"}</b><span>Threshold ${esc(s.threshold_fraction*100)}% &middot; hold <b>${esc(s.horizon_days)}d</b></span>${s.signal_mode? `<span>Signal ${esc(s.signal_mode)} &middot; crossings only: ${s.crossings_only?"yes":"no"}</span>`:""}</div>`;
  const thresholdSign=kind==="crash"?"−":kind==="spike"?"+":"±";
  return `<div class="param-summary"><b class="benchmark-tag">${esc(s.benchmark_symbol)} · ${thresholdSign}${esc(s.threshold_pct)}% / ${esc(s.event_window_days)}d</b><span>Top ${esc(s.volume_top_n)} · retest ${esc(s.retest_window_days)}d · tol ${pct(s.retest_tolerance*100)}</span><span>Breadth ${pct(s.breadth_threshold*100)} · admit ${esc(s.post_signal_candidate_window_days)}d</span><span>Delay ${esc(s.open_entry_delay_days)}d · TWAP ${esc(s.open_entry_split_days)}d · hold <b>${esc(s.forward_window_days)}d</b></span></div>`;
}
function shortlistBtn(runId, parameterId, saved) {return button("add-shortlist", saved ? "★ Saved" : "☆ Shortlist", {run:runId,param:parameterId}, saved ? "saved small" : "ghost small", saved);}
function detailBtn(runId, parameterId) {return button("parameter-detail", "Details", {run:runId,param:parameterId});}
function pager(total, offset, target) {return `<div class="pager"><span>${total ? `${number(offset+1)}–${number(Math.min(offset+PAGE,total))} of ${number(total)}` : "0 results"}</span><div class="row-actions">${button("page","Previous",{target,offset:Math.max(0,offset-PAGE)},"secondary small",offset===0)}${button("page","Next",{target,offset:offset+PAGE},"secondary small",offset+PAGE>=total)}</div></div>`;}

function overview() {
  const runs = completeRuns();
  const rows = runs.map(r=>`<tr><td><button class="text-link" data-action="open-run" data-id="${esc(r.id)}">${esc(r.experiment_name)}</button><div class="row-sub">${esc(r.kind)} · ${esc(dateTime(r.created_at))}${r.accounting_unavailable?' <span class="tiny">(original accounting)</span>':""}</div></td><td class="numeric">${number(r.summary.parameter_count)}</td><td class="numeric">${signed(r.summary.median_mean_return_pct)}</td><td class="numeric">${signed(r.summary.median_median_return_pct)}</td><td class="numeric">${pct(r.summary.median_win_rate_pct)}</td><td class="numeric">${signed(r.summary.best_mean_return_pct)}</td><td class="numeric">${signed(r.summary.median_worst_mae_pct)}</td>${state.accounting!=="original"?`<td class="numeric">${number(r.summary.stopped_trade_observations)}</td>`:""}</tr>`).join("");
  return head("Research overview", "Your private workspace for TWAP, intraday and daily volatility hypotheses, immutable backtest runs and parameter results.", button("new-experiment","+ New experiment",{},"primary"))+
    `<div class="metrics-grid">${metricCard("Experiments",number(state.experiments.length),"Editable definitions")}${metricCard("Archived runs",number(runs.length),"Completed and read-only")}${metricCard("Parameter results",number(runs.reduce((a,r)=>a+r.summary.parameter_count,0)),"Across archived runs")}${metricCard("Shortlisted results",number(state.shortlistCount),`${number(state.notesCount)} research notes`)}</div>`+
    `<div class="notice"><strong>Research guardrail</strong><span>Comparisons require the same candle fingerprint, dates, execution methodology family, scope and exact parameter settings. Standalone direction policies may differ. Cross-run matching is unavailable for imported studies. Their source and execution contracts differ from Lab-run TWAP sweeps. Raw artifacts are never edited.</span></div>`+
    panel("Run performance matrix",runs.length?`<div class="table-wrap"><table><thead><tr><th>Experiment / run</th><th class="numeric">Sets</th><th class="numeric">Median mean</th><th class="numeric">Median median</th><th class="numeric">Median win</th><th class="numeric">Best mean</th><th class="numeric">Median worst MAE</th>${state.accounting!=="original"?'<th class="numeric">Stopped observations</th>':""}</tr></thead><tbody>${rows}</tbody></table></div>`:empty("No completed runs. Import existing research results or create an experiment."),button("compare-all","Compare runs",{},"ghost",comparableRuns().length<2))+
    `<p class="tiny">Each aggregate is across parameter configurations, not a single portfolio. Uncapped short losses may exceed entry notional; margin and liquidation are not simulated.</p>`;
}

function retiredSpec(spec) { return spec.kind === "combined" && ("crash_run_id" in spec || "spike_run_id" in spec || "open_lookback_days" in spec || !(spec.position_policy in standalonePolicies)); }
function marketGroupCoverage(metrics) {return metrics.markets_in_scope==null?"":`<div class="row-sub">Coverage: ${number(metrics.markets_evaluated)} / ${number(metrics.markets_in_scope)} markets &middot; ${number(metrics.markets_skipped)} skipped</div><div class="row-sub">${metrics.minimum_mean_return_pct!=null?(metrics.eligible?"Passes original return filters":"Fails original return filters or unavailable"):`${metrics.eligible?"Meets group minimum":"Below group minimum or unavailable"} (${number(metrics.minimum_closed_trades)} closed trades)`}</div>`;}
function experimentSummary(spec) {
  if(Object.hasOwn(studyScripts,spec.kind))return `<div class="spec-line"><span class="pill">${studyTitles[spec.kind]} &middot; imported</span></div><p class="row-sub">Run ${studyScripts[spec.kind]} and use Import sources to add new results. The archived configuration is read-only.${spec.kind==="spike_atr"?" Summary CSV: select Original accounting to view results.":""}</p>`;
  if(dailyVolatilityStudy(spec.kind))return `<div class="spec-line"><span class="pill">${highVolatilityStudy(spec.kind)?"High Volatility":"Low Volatility"}${directionalVolatilityStudy(spec.kind)?" &middot; directional":shortVolatilityStudy(spec.kind)?" &middot; short":""} &middot; ${pooledStudy(spec.kind)?"all markets pooled":"symbol-level"} &middot; imported</span><span class="pill">${number(spec.symbols_in_scope)} symbols</span></div><p class="row-sub">${dailyVolatilityScript(spec.kind)?`Run ${dailyVolatilityScript(spec.kind)} and use Import sources to add new results.`:retiredSourceGuidance} The archived configuration is read-only.</p>`;
  if(["dip","dip_all_markets"].includes(spec.kind))return `<div class="spec-line"><span class="pill">${spec.kind==="dip_all_markets"?"All markets pooled":"Intraday study"} &middot; imported</span><span class="pill">${number(spec.symbols_in_scope)} symbols</span></div><p class="row-sub">${esc(intradayProducerGuidance(spec))} The archived configuration is read-only.</p>`;
  if (retiredSpec(spec)) return `<div class="spec-line"><span class="pill">Historical replay · retired</span><span class="pill">${esc(policies[spec.position_policy] || spec.position_policy)}</span></div><p class="row-sub">Edit this definition to choose a standalone policy and candle grid. Archived results remain available.</p>`;
  const fields = Object.entries(spec).filter(([k,v])=>k.endsWith("_grid")||["retest_tolerances","breadth_thresholds","forward_windows","benchmark_symbols"].includes(k)).map(([,v])=>v.length);
  const count = fields.reduce((a,v)=>a*v,1);
  return `<div class="spec-line"><span class="pill">${esc(spec.kind)} sweep</span>${spec.kind==="combined"?`<span class="pill">${esc(standalonePolicies[spec.position_policy])}</span>`:""}<span class="pill">${number(count)} combinations</span><span class="pill">${esc(spec.start_date)} → ${esc(spec.end_date)}</span></div>`;
}
function intradayProducerScripts(spec) {
  if(spec.kind==="dip_all_markets"){
    const scripts={"intraday-drop":"02e_intraday_dip_all_markets.py","intraday-dip-spike-combined":"02f_intraday_dip_spike_combined_all_markets.py","vol-threshold":"02z_vol_threshold_all_markets.py","vol-threshold-directional":"02z_vol_threshold_directional_all_markets.py"};
    return scripts[spec.parameter_grid?.analyses?.[0]]||"";
  }
  return "";
}
function intradayProducerGuidance(spec) {
  const scripts=intradayProducerScripts(spec);
  return scripts?`Run ${scripts} externally and use Import sources to add new results.`:retiredSourceGuidance;
}
function experiments() {
  return head("Experiments","Create a hypothesis, edit its parameters and run it without overwriting earlier research.",button("new-experiment","+ New experiment",{},"primary"))+
    (state.experiments.length?`<div class="grid-2">${state.experiments.map(e=>`<article class="experiment-card"><div class="card-top"><h2>${esc(e.name)}</h2>${status(e.status)}</div><div class="card-body">${experimentSummary(e.spec)}<p>${e.hypothesis?esc(e.hypothesis):"No hypothesis recorded. Edit the definition to document what you want to test."}</p></div><div class="card-footer"><span class="tiny">${number(e.run_count)} saved run${e.run_count===1?"":"s"}</span><div class="row-actions">${e.latest_run_id?button("open-run","Latest results",{id:e.latest_run_id}):""}${button("edit-experiment","Edit",{id:e.id})}${button("run-experiment","Run test",{id:e.id},"primary small",!!activeRun()||!e.runnable)}</div></div></article>`).join("")}</div>`:panel("No experiments",empty("Create your first experiment or import a Dip sweep.")));
}
function runList(selected) {
  const collapsed=state.runHistoryCollapsed;
  const label=collapsed?"Expand run history":"Collapse run history";
  return `<section class="panel run-history-panel${collapsed?" collapsed":""}"><div class="panel-head"><h2>Run history</h2><button type="button" class="run-history-toggle" data-action="toggle-run-history" aria-expanded="${!collapsed}" aria-controls="run-history-content" aria-label="${label}" title="${label}"><span aria-hidden="true"></span></button></div><div id="run-history-content"${collapsed?" hidden":""}>${state.runs.length?`<div class="table-wrap"><table><thead><tr><th>Experiment</th><th>Status</th><th>Created</th><th>Origin</th><th class="numeric">Sets</th><th>Action</th></tr></thead><tbody>${state.runs.map(r=>`<tr><td><button class="text-link" data-action="open-run" data-id="${esc(r.id)}">${esc(r.experiment_name)}</button><div class="row-sub">${esc(r.methodology||r.kind)}</div></td><td>${status(r.state)}</td><td class="nowrap">${esc(dateTime(r.created_at))}</td><td>${esc(r.origin)}</td><td class="numeric">${number(r.summary?.parameter_count)}</td><td><div class="row-actions">${button("open-run",r.id===selected?"Selected":"Open",{id:r.id},r.id===selected?"saved small":"secondary small")}${button("delete-run","Delete",{id:r.id},"danger small",!!activeRun())}</div></td></tr>`).join("")}</tbody></table></div>`:empty("No run history yet.")}</div></section>`;
}
function toggleRunHistory(button) {
  state.runHistoryCollapsed=!state.runHistoryCollapsed;
  const collapsed=state.runHistoryCollapsed,label=collapsed?"Expand run history":"Collapse run history";
  $("#run-history-content").hidden=collapsed;
  button.closest(".run-history-panel").classList.toggle("collapsed",collapsed);
  button.setAttribute("aria-expanded",String(!collapsed));
  button.setAttribute("aria-label",label);
  button.title=label;
  try {localStorage.setItem(RUN_HISTORY_PREFERENCE,String(collapsed));} catch (_) { /* Session state still works. */ }
}
function benchmarkField(value, target, kind) {if(pooledStudy(kind))return `<span class="tiny">All markets pooled</span>`;return `<label>${importedStudy(kind)?"Symbol":"Benchmark"}<input type="text" placeholder="All (e.g. BTCUSDT)" value="${esc(value)}" data-filter="${target}-benchmark"></label>`;}
function sortField(value, target) {return `<label>Rank by<select data-filter="${target}-sort">${Object.entries(metricNames).map(([key,name])=>option(key,name,value)).join("")}</select></label>`;}
function resultTable(result, runId) {
  return `<div class="table-wrap"><table><thead><tr><th>Parameter settings</th><th class="numeric">Mean</th><th class="numeric">Median</th><th class="numeric">Win</th><th class="numeric">Closed</th>${state.accounting!=="original"?'<th class="numeric">Stopped</th>':""}<th class="numeric">Worst MAE</th><th>Action</th></tr></thead><tbody>${result.rows.map(row=>`<tr><td>${paramSummary(row.settings)}${marketGroupCoverage(row.metrics)}</td>${metricsCells(row.metrics)}<td><div class="row-actions">${shortlistBtn(runId,row.parameter_id,row.shortlisted)}${detailBtn(runId,row.parameter_id)}</div></td></tr>`).join("")}</tbody></table></div>${result.rows.length?"":empty("No results for this filter.")}${pager(result.total,state.runOffset,"run")}`;
}
async function runs(id, epoch) {
  workspace.innerHTML = head("Runs","Browse immutable experiment executions, inspect the exact settings and follow a new run's log.")+runList(id)+`<div id="run-detail"></div>`;
  if (!id) return;
  const holder = $("#run-detail"); holder.innerHTML = panel("Loading run",empty("Reading archived run…"));
  const run = await api(`/runs/${encodeURIComponent(id)}`);
  if (epoch!==state.epoch) return;
  if (run.state !== "complete") {
    const log = await api(`/runs/${encodeURIComponent(id)}/log`); if(epoch!==state.epoch)return;
    holder.innerHTML = panel(run.experiment_name,`<div class="panel-body">${status(run.state)}${["running","queued"].includes(run.state)?'<div class="progress-bar" aria-label="Run in progress"></div>':""}${run.error?`<div class="notice warning">${esc(run.error)}</div>`:""}<h3>Producer log</h3><pre class="run-log">${esc(log||"Waiting for producer output…")}</pre><details><summary>Frozen experiment configuration</summary><pre class="details-json">${esc(JSON.stringify(run.spec,null,2))}</pre></details></div>`);
    return;
  }
  if(run.accounting_unavailable){holder.innerHTML=panel(run.experiment_name,empty(run.accounting_unavailable+" Select Original accounting above."));return;}
  const params = new URLSearchParams({benchmark:pooledStudy(run.kind)?"":state.runBenchmark,sort:state.runSort,limit:PAGE,offset:state.runOffset});
  const result = await api(`/runs/${encodeURIComponent(id)}/results?${params}`); if(epoch!==state.epoch)return;
  const manifest = run.manifest;
  const provenance=Object.hasOwn(studyScripts,run.kind)?`<p class="row-sub">Generated: ${esc(manifest.generated_at_utc)} &middot; ${esc(manifest.source_timeframe)} candles${manifest.candle_cutoff_date?` &middot; Candle cutoff: ${esc(manifest.candle_cutoff_date)}`:""}</p><p class="row-sub">${manifest.evidence_unavailable?esc(manifest.evidence_unavailable):"Cross-run comparison is unavailable for this imported study."}</p>`:importedStudy(run.kind)?`<p class="row-sub">Source cutoff: ${esc(manifest.source_cutoff_utc)} &middot; ${esc(manifest.source_timeframe)} candles &middot; ${esc(manifest.completion_status)} &middot; ${number(manifest.skipped_evaluations??manifest.skipped_evaluation_count)} skipped evaluations</p><p class="row-sub">Source candle fingerprint unavailable; cross-run comparison disabled.</p>`:`<p class="row-sub">Study: ${esc(manifest.study_dates.start_date)} &ndash; ${esc(manifest.study_dates.end_date)} &middot; ${esc(manifest.return_mode||manifest.resolved_settings?.return_mode)} returns &middot; ${esc(run.methodology)}</p><div class="row-sub mono">Fingerprint: ${esc(run.fingerprint)}</div>`;
  holder.innerHTML = panel(run.experiment_name,`<div class="panel-body"><div class="small-kpis"><div><span>Configurations</span><b>${number(run.summary.parameter_count)}</b></div><div><span>Median mean</span><b>${signed(run.summary.median_mean_return_pct)}</b></div><div><span>Median win</span><b>${pct(run.summary.median_win_rate_pct)}</b></div><div><span>Best mean</span><b>${signed(run.summary.best_mean_return_pct)}</b></div></div>${provenance}<details><summary>Provenance &amp; frozen definition</summary><p class="tiny">Archive: ${esc(run.artifact_path)}</p><pre class="details-json">${esc(JSON.stringify({configuration:run.spec,manifest},null,2))}</pre></details></div><div class="toolbar">${benchmarkField(state.runBenchmark,"run",run.kind)}${sortField(state.runSort,"run")}<div class="spacer"></div><span class="tiny">Before costs</span></div>${resultTable(result,id)}`,`<div class="row-actions">${button("open-metrics","Strategy metrics",{id},"primary small")}${button("add-compare","Add to comparison",{id},"ghost",importedStudy(run.kind))}</div>`);
}

function metricsValue(value, format) {if(format==="boolean")return value==null?"&mdash;":value?"Yes":"No";if(format==="amount")return value==null?"&mdash;":Number(value).toLocaleString(undefined,{minimumFractionDigits:2,maximumFractionDigits:2});if(format==="points")return `<span class="${signClass(value)}">${pct(value,true).replace(/%$/," pp")}</span>`;return format==="count"?number(value):format==="signed"?signed(value):pct(value);}
function metricsTable(result, runId) {
  const visible=result.columns.filter(column=>state.metricsCoverage||column.group==="strategy"||column.key===state.metricsSort);
  return `<div class="table-wrap strategy-metrics-scroll" tabindex="0" aria-label="Scrollable strategy metrics table"><table class="strategy-metrics-table"><thead><tr><th>Rank / parameter settings</th>${visible.map(c=>`<th class="numeric" ${c.key===state.metricsSort?`aria-sort="${state.metricsDescending==="true"?"descending":"ascending"}"`:""}><button class="metric-sort" data-action="metric-sort" data-key="${esc(c.key)}" title="Sort by ${esc(c.label)}">${esc(c.label)}${c.key===state.metricsSort?` ${state.metricsDescending==="true"?"▾":"▴"}`:""}</button></th>`).join("")}</tr></thead><tbody>${result.rows.map(row=>`<tr><td><span class="tiny">Rank ${number(row.rank)}</span>${paramSummary(row.settings,result.kind)}${marketGroupCoverage(row.metrics)}<div class="row-actions metrics-row-actions">${shortlistBtn(runId,row.parameter_id,row.shortlisted)}${detailBtn(runId,row.parameter_id)}</div></td>${visible.map(c=>`<td class="numeric">${metricsValue(row.metrics[c.key],c.format)}</td>`).join("")}</tr>`).join("")}</tbody></table></div>${result.rows.length?"":empty("No parameter sets meet these filters.")}${pager(result.total,state.metricsOffset,"metrics")}`;
}
async function strategyMetricsPage(id, epoch) {
  const run=runById(id)?.state==="complete"&&!runById(id).accounting_unavailable?runById(id):viewableRuns().find(r=>r.kind==="crash")||viewableRuns()[0];
  if(run&&state.metricsActiveRun!==run.id){state.metricsActiveRun=run.id;state.metricsOffset=0;state.metricsSort="mean_return_pct";state.metricsDescending="true";state.metricsBenchmark="";state.metricsMinClosed="0";state.metricsScroll=0;}
  else if($(".strategy-metrics-scroll"))state.metricsScroll=$(".strategy-metrics-scroll").scrollLeft;
  workspace.innerHTML=head("Strategy metrics","One observation per completed trade. Read the full parameter-level statistics directly from each archived DuckDB sweep.")+
    (run?`<section class="panel"><div class="toolbar"><label>Archived run<select id="metrics-run" data-metrics-run="true">${viewableRuns().map(r=>option(r.id,`${r.experiment_name} · ${dateTime(r.created_at)}`,run.id)).join("")}</select></label>${button("open-run","View run",{id:run.id},"ghost")}</div><div id="metrics-result">${empty("Reading complete metrics from the archived database…")}</div></section>`:panel("Strategy metrics",empty("Import or complete a research run to view its complete strategy metrics.")));
  if(!run)return;
  const url=new URLSearchParams({benchmark:pooledStudy(run.kind)?"":state.metricsBenchmark,sort:state.metricsSort,descending:state.metricsDescending,min_closed:state.metricsMinClosed,limit:PAGE,offset:state.metricsOffset});
  const result=await api(`/runs/${encodeURIComponent(run.id)}/strategy-metrics?${url}`);if(epoch!==state.epoch)return;
  const holder=$("#metrics-result");
  holder.innerHTML=`<div class="comparison-context"><b>${esc(run.experiment_name)}</b> · ${esc(result.return_mode)} returns before costs · ${number(result.total)} matching parameter sets. Scroll horizontally for all strategy metrics. Dashes indicate unavailable statistics.</div><div class="toolbar">${benchmarkField(state.metricsBenchmark,"metrics",run.kind)}<label>Minimum closed trades<input type="number" min="0" step="1" value="${esc(state.metricsMinClosed)}" data-filter="metrics-minClosed"></label><label>Rank by<select data-filter="metrics-sort">${result.columns.map(c=>option(c.key,c.label,state.metricsSort)).join("")}</select></label><label>Order<select data-filter="metrics-descending">${option("true","Highest first",state.metricsDescending)}${option("false","Lowest first",state.metricsDescending)}</select></label><label class="metrics-toggle"><input type="checkbox" data-metrics-coverage="true" ${state.metricsCoverage?"checked":""}> Coverage metrics</label></div>${metricsTable(result,run.id)}`;
  const scroll=$(".strategy-metrics-scroll",holder);if(scroll){scroll.scrollLeft=state.metricsScroll||0;scroll.addEventListener("scroll",()=>{state.metricsScroll=scroll.scrollLeft;},{passive:true});}
}

function compareChoices() {
  return `<div class="run-choice-list">${comparableRuns().map(r=>{const idx=state.compareIds.indexOf(r.id);return `<label class="run-choice"><input type="checkbox" data-compare-id="${esc(r.id)}" ${idx>=0?"checked":""}><div><div class="row-title">${esc(r.experiment_name)}</div><div class="row-sub">${esc(dateTime(r.created_at))} · ${number(r.summary.parameter_count)} sets</div>${idx>=0?`<span class="choice-num">${idx===0?"BASELINE":`#${idx+1}`}</span>`:""}</div></label>`;}).join("")||empty("No completed runs")}</div><div class="panel-body tiny">Select 2–8 runs. Selection order determines baseline and the last-run delta. Imported studies are excluded from cross-run matching because their source and execution contracts differ.</div>`;
}
function compareMetric(value, runId) {
  const m = value.metrics, primary = m[metricKeys[state.compareSort]];
  const primaryText = state.compareSort==="trades"?number(primary):state.compareSort==="win"?pct(primary):signed(primary);
  return `<div class="compare-cell"><span class="main-metric">${primaryText}</span><div class="sub-metric">Mean ${pct(m.mean_return_pct,true)} · Med ${pct(m.median_return_pct,true)}<br>Win ${pct(m.win_rate_pct)} · ${number(m.closed_trades)} closed<br>Worst MAE ${pct(m.worst_mae_pct,true)}${state.accounting!=="original"?` ? ${number(m.stopped_trades)} stopped`:""}</div><div class="row-actions">${shortlistBtn(runId,value.parameter_id,value.shortlisted)}${detailBtn(runId,value.parameter_id)}</div></div>`;
}
async function compare(epoch) {
  workspace.innerHTML = head("Compare matched parameters","Compare exact parameter settings across archived runs, with common source and date checks.")+
    `<div class="compare-layout">${panel("Select runs",compareChoices(),button("clear-compare","Clear"))}<div id="compare-results">${panel("Matched results",empty(state.compareIds.length<2?"Select at least two runs to compare.":"Matching parameter identities…"))}</div></div>`;
  if(state.compareIds.length<2)return;
  const query = new URLSearchParams({benchmark:state.compareBenchmark,sort:state.compareSort,ranking:state.compareRanking,limit:PAGE,offset:state.compareOffset});
  for(const id of state.compareIds)query.append("run_ids",id);
  const result=await api(`/compare?${query}`);if(epoch!==state.epoch)return;
  const labels=state.compareIds.map(id=>runById(id));
  const content = result.rows.length?`<div class="table-wrap"><table class="compare-table"><thead><tr><th>Matching settings</th>${labels.map((r,i)=>`<th>${esc(r.experiment_name)}<div class="row-sub">${i===0?"Baseline":`Run ${i+1}`}</div></th>`).join("")}<th class="numeric">Last − baseline</th></tr></thead><tbody>${result.rows.map(row=>{const first=row.values[state.compareIds[0]].metrics[metricKeys[state.compareSort]],last=row.values[state.compareIds.at(-1)].metrics[metricKeys[state.compareSort]],delta=first!=null&&last!=null?last-first:null;return `<tr><td>${paramSummary(row.settings)}</td>${state.compareIds.map(id=>`<td>${compareMetric(row.values[id],id)}</td>`).join("")}<td class="numeric">${state.compareSort==="trades"?number(delta):signed(delta)}</td></tr>`}).join("")}</tbody></table></div>`:empty(result.reason||"No matching results for this filter.");
  $("#compare-results").innerHTML = panel(`${number(result.total)} matched parameter sets`,`<div class="toolbar">${benchmarkField(state.compareBenchmark,"compare")}${sortField(state.compareSort,"compare")}<label>Rank using<select data-filter="compare-ranking">${option("baseline","Baseline value",state.compareRanking)}${option("delta","Last minus baseline",state.compareRanking)}</select></label></div><div class="comparison-context">${esc(labels[0].experiment_name)} is the baseline. Each row matches exact settings and verified source scope across all selected runs.</div>${content}${pager(result.total,state.compareOffset,"compare")}`);
}

async function shortlist(epoch) {
  const rows=await api("/shortlist");if(epoch!==state.epoch)return;
  workspace.innerHTML = head("Shortlist","Preserve interesting parameter sets with review status, labels and editable notes.",button("compare-all","Compare runs",{},"ghost"))+
    panel(`${number(rows.length)} saved results`,rows.length?`<div class="table-wrap"><table><thead><tr><th>Experiment / settings</th><th>Review</th><th class="numeric">Mean</th><th class="numeric">Median</th><th class="numeric">Win</th><th class="numeric">Closed</th>${state.accounting!=="original"?'<th class="numeric">Stopped</th>':""}<th class="numeric">Worst MAE</th><th>Action</th></tr></thead><tbody>${rows.map(s=>`<tr><td><div class="row-title">${esc(s.experiment_name)}</div>${s.accounting_unavailable?`<div class="row-sub">${esc(s.accounting_unavailable)}</div>`:""}${paramSummary(s.settings)}${marketGroupCoverage(s.metrics)}</td><td>${status(s.status)}<div class="row-title">${esc(s.label)}</div><div class="row-sub wrap">${esc(s.notes)}</div></td>${metricsCells(s.metrics)}<td><div class="row-actions">${button("edit-shortlist","Edit",{run:s.run_id,param:s.parameter_id})}${detailBtn(s.run_id,s.parameter_id)}${button("remove-shortlist","Remove",{run:s.run_id,param:s.parameter_id},"danger small")}</div></td></tr>`).join("")}</tbody></table></div>`:empty("No shortlisted results. Use ☆ Shortlist in Runs or Compare to save a parameter set."));
}

async function notes(epoch) {
  const entries=await api("/notes");if(epoch!==state.epoch)return;
  workspace.innerHTML = head("Research notes","Record findings, interpretation and the next hypothesis. Notes are separate from raw backtest data.",button("new-note","+ New note",{},"primary"))+
    (entries.length?`<div class="grid-2">${entries.map(n=>`<article class="note-card"><div class="card-top"><h2>${esc(n.title)}</h2><span class="tiny">${esc(dateTime(n.updated_at))}</span></div><div class="spec-line">${n.experiment_id?`<span class="pill">${esc(expById(n.experiment_id)?.name||"Experiment")}</span>`:""}${n.run_id?button("open-run","Linked run",{id:n.run_id},"ghost small"):""}${!n.experiment_id&&!n.run_id?'<span class="pill">General note</span>':""}</div><div class="body">${esc(n.body)}</div><div class="card-footer"><span class="tiny">Editable</span><div class="row-actions">${button("edit-note","Edit",{id:n.id})}${button("delete-note","Delete",{id:n.id},"danger small")}</div></div></article>`).join("")}</div>`:panel("Your research journal",empty("No notes yet. Add a note and optionally link it to an experiment or a run."),button("new-note","Add note",{},"primary small")));
}

async function render() {
  const epoch=++state.epoch;setNav();const {view,id}=route();
  try {
    if(view==="overview") workspace.innerHTML=overview();
    else if(view==="experiments") workspace.innerHTML=experiments();
    else if(view==="runs") await runs(id,epoch);
    else if(view==="metrics") await strategyMetricsPage(id,epoch);
    else if(view==="compare") await compare(epoch);
    else if(view==="shortlist") await shortlist(epoch);
    else if(view==="notes") await notes(epoch);
    if(epoch===state.epoch&&["overview","runs","metrics","compare","shortlist"].includes(view)&&state.accounting!=="original")$(".page-head",workspace)?.insertAdjacentHTML("afterend",accountingNotice());
  }catch(error){if(epoch===state.epoch)workspace.innerHTML=head("Unable to load workspace",error.message)+panel("Try again",`<div class="panel-body">${button("reload","Retry",{},"primary")}</div>`);}
}

function openDialog(title, html) {$("#dialog-title").textContent=title;dialogBody.innerHTML=html;if(!dialog.open)dialog.showModal();}
const formActions=(label,extra="")=>`<div class="form-error" role="alert" hidden></div><div class="form-actions"><button type="button" class="button secondary" data-action="close-dialog">Cancel</button>${extra}<button type="submit" value="save" class="button primary">${esc(label)}</button></div>`;
function setupForm(handler) {
  const form=$("form",dialogBody);
  form.addEventListener("submit",async event=>{
    event.preventDefault();const error=$(".form-error",form);error.hidden=true;
    const inputs=[...form.querySelectorAll('button[type="submit"]')];inputs.forEach(b=>b.disabled=true);
    try{await handler(new FormData(form),event.submitter?.value);dialog.close();await bootstrap();await render();}
    catch(exc){error.textContent=exc.message;error.hidden=false;}
    finally{inputs.forEach(b=>b.disabled=false);}
  });
}
async function deleteRunEditor(id) {
  const impact=await api(`/runs/${encodeURIComponent(id)}/deletion-impact`);
  const run=runById(id);
  if(!run)throw Error("Run not found");
  openDialog("Delete archived run",`<form><div class="notice warning"><strong>Permanent deletion</strong><span>${esc(impact.experiment_name)} · ${esc(dateTime(run.created_at))}<br>This removes only the selected Lab run and its archived files. Original producer outputs and other run archives are not changed.</span></div><div class="small-kpis"><div><span>Parameter results removed</span><b>${number(impact.parameter_count)}</b></div><div><span>Shortlist entries removed</span><b>${number(impact.shortlist_count)}</b></div><div><span>Research notes retained</span><b>${number(impact.note_count)}</b></div></div><p class="muted">Linked research notes will be retained and detached from this run. The experiment definition stays. Deleted artifact generations will not be imported again automatically.</p>${!impact.archive_exists?'<p class="tiny">No archive directory is currently present; the catalog record can still be removed.</p>':""}${!impact.can_delete?`<div class="notice warning">${esc(impact.reason)}</div>`:""}<div class="form-error" role="alert" hidden></div><div class="form-actions"><button type="button" class="button secondary" data-action="close-dialog">Cancel</button><button type="submit" class="button danger" ${impact.can_delete?"":"disabled"}>Delete run &amp; archived data</button></div></form>`);
  if(impact.can_delete)setupForm(async()=>{
    const result=await api(`/runs/${encodeURIComponent(id)}`,{method:"DELETE"});
    if(route().view==="runs"&&route().id===id){state.runOffset=0;go("runs");}
    toast(result.cleanup_pending?result.cleanup_error:"Run and archived data deleted",!!result.cleanup_pending);
  });
}
function experimentEditor(id) {
  if (!state.defaults.combined) throw Error("Wait for the workspace to finish loading.");
  const existing=id?expById(id):null;
  if(existing&&importedStudy(existing.spec.kind)){
    openDialog("Edit imported experiment",`<form><div class="notice">${Object.hasOwn(studyScripts,existing.spec.kind)?studyTitles[existing.spec.kind]:dailyVolatilityStudy(existing.spec.kind)?"Daily volatility":"Intraday study"} configuration is frozen by the producer. ${esc(Object.hasOwn(studyScripts,existing.spec.kind)?`Run ${studyScripts[existing.spec.kind]} externally to test new settings.`:dailyVolatilityStudy(existing.spec.kind)?(dailyVolatilityScript(existing.spec.kind)?`Run ${dailyVolatilityScript(existing.spec.kind)} externally to test new settings.`:retiredSourceGuidance):intradayProducerGuidance(existing.spec))}</div><label class="field">Experiment name<input name="name" required maxlength="120" value="${esc(existing.name)}"></label><label class="field">Research status<select name="status">${reviews.map(v=>option(v,v,existing.status)).join("")}</select></label><label class="field">Hypothesis / notes<textarea name="hypothesis" maxlength="12000" rows="6">${esc(existing.hypothesis)}</textarea></label><details><summary>Imported configuration</summary><pre class="details-json">${esc(JSON.stringify(existing.spec,null,2))}</pre></details>${formActions("Save experiment")}</form>`);
    setupForm(async data=>{
      await api(`/experiments/${existing.id}`,{method:"PUT",body:{name:data.get("name"),hypothesis:data.get("hypothesis"),status:data.get("status"),spec:existing.spec}});
      toast("Experiment saved. Previous runs were preserved.");
    });
    return;
  }
  const retired=existing && retiredSpec(existing.spec);
  const defaultSpec=()=>clone(state.defaults.combined);
  const spec=existing&&!retired?clone(existing.spec):defaultSpec();
  if(retired && existing.spec.position_policy in standalonePolicies) spec.position_policy=existing.spec.position_policy;
  openDialog(existing?"Edit experiment":"Create experiment",`<form>${retired?'<div class="notice warning"><strong>Retired replay definition</strong><span>Choose a standalone strategy and grid. Saving replaces only the experiment definition, never its archived results.</span></div>':""}<label class="field">Experiment name<input name="name" required maxlength="120" value="${esc(existing?.name||"")}" placeholder="e.g. Combined · 7-day momentum"></label><div class="form-grid"><label class="field">Research type<select name="kind" id="spec-kind">${[["crash","Crash sweep"],["spike","Spike sweep"],["combined","Combined standalone sweep"]].map(([v,l])=>option(v,l,spec.kind)).join("")}</select></label><label class="field">Research status<select name="status">${reviews.map(v=>option(v,v,existing?.status||"untested")).join("")}</select></label></div><label class="field">Hypothesis / notes<textarea name="hypothesis" maxlength="12000" rows="3" placeholder="What are you testing, and why?">${esc(existing?.hypothesis||"")}</textarea></label><div id="spec-editor"></div>${formActions("Save experiment",'<button type="submit" value="run" class="button secondary">Save &amp; run</button>')}</form>`);
  const renderSpec = current => {
    const el=$("#spec-editor"), grid=clone(current);
    delete grid.position_policy;
    const policy=current.kind==="combined"?`<label class="field">Position policy<select name="position_policy" id="policy">${Object.entries(standalonePolicies).map(([v,l])=>option(v,l,current.position_policy)).join("")}</select><small>The standalone producer reads completed futures candles and the current batch universe. No upstream sweeps needed.</small></label>`:"";
    el.innerHTML=policy+`<label class="field"><strong>Parameter grid (JSON)</strong><small>Edit dates, benchmark symbols, exclusions, threshold magnitudes, windows, tolerances and workers. The source candle root is fixed to the project store.${current.kind==="combined"?" Combined baskets never overlap; execution uses observed slices and simple returns.":""}</small><textarea class="config-editor" name="spec_json" required spellcheck="false">${esc(JSON.stringify(grid,null,2))}</textarea></label>`;
  };
  renderSpec(spec);$("#spec-kind").addEventListener("change",event=>renderSpec(clone(state.defaults[event.target.value])));
  setupForm(async(data,submitter)=>{
    let definition;
    try{definition=JSON.parse(data.get("spec_json"));}catch(error){throw Error(`Invalid JSON: ${error.message}`);}
    if(!definition||typeof definition!=="object"||Array.isArray(definition))throw Error("Parameter grid must be a JSON object.");
    definition.kind=data.get("kind");
    if(definition.kind==="combined")definition.position_policy=data.get("position_policy");
    if(submitter==="run"&&activeRun())throw Error("Another research run is active; save the definition and run later.");
    const saved=await api(existing?`/experiments/${existing.id}`:"/experiments",{method:existing?"PUT":"POST",body:{name:data.get("name"),hypothesis:data.get("hypothesis"),status:data.get("status"),spec:definition}});
    toast("Experiment saved. Previous runs were preserved.");
    if(submitter==="run"){
      try{const run=await api(`/experiments/${saved.id}/run`,{method:"POST"});toast("Research run started");state.runOffset=0;go("runs",run.id);}
      catch(error){toast(`Experiment saved, but the run could not start: ${error.message}`,true);go("experiments");}
    }else go("experiments");
  });
}
async function shortlistEditor(runId,paramId) {
  const rows=await api("/shortlist"),entry=rows.find(r=>r.run_id===runId&&r.parameter_id===paramId);if(!entry)throw Error("Shortlist entry is no longer available.");
  openDialog("Edit shortlisted result",`<form><div class="notice">${esc(entry.experiment_name)} · ${esc(entry.settings.grouping_scope==="all_markets"?"All markets":entry.settings.symbol||entry.settings.benchmark_symbol)} · ${esc(entry.settings.horizon_days??entry.settings.horizon_bars??entry.settings.forward_days??entry.settings.forward_horizon_days??entry.settings.forward_window_days)}d</div><label class="field">Label<input name="label" maxlength="120" value="${esc(entry.label)}" placeholder="Optional label"></label><label class="field">Review status<select name="status">${reviews.map(v=>option(v,v,entry.status)).join("")}</select></label><label class="field">Research notes<textarea name="notes" maxlength="12000" rows="6">${esc(entry.notes)}</textarea></label>${formActions("Save shortlist")}</form>`);
  setupForm(async data=>{await api("/shortlist",{method:"PUT",body:{run_id:runId,parameter_id:paramId,status:data.get("status"),label:data.get("label"),notes:data.get("notes")}});toast("Shortlist updated");});
}
async function noteEditor(id) {
  const existing=id?(await api("/notes")).find(n=>n.id===id):null;
  openDialog(existing?"Edit research note":"New research note",`<form><label class="field">Title<input name="title" maxlength="160" required value="${esc(existing?.title||"")}" placeholder="e.g. Spike shorts tail-risk observation"></label><div class="form-grid"><label class="field">Link experiment<select name="experiment_id" id="note-exp">${option("","General note",existing?.experiment_id||"")}${state.experiments.map(e=>option(e.id,e.name,existing?.experiment_id)).join("")}</select></label><label class="field">Link run<select name="run_id" id="note-run"></select></label></div><label class="field">Note<textarea name="body" maxlength="50000" rows="10" placeholder="Observations, interpretation, next test…">${esc(existing?.body||"")}</textarea></label>${formActions("Save note")}</form>`);
  const fillRuns=selected=>{const exp=$("#note-exp").value;$("#note-run").innerHTML=option("","No specific run",selected)+state.runs.filter(r=>!exp||r.experiment_id===exp).map(r=>option(r.id,`${r.experiment_name} · ${dateTime(r.created_at)}`,selected)).join("");};fillRuns(existing?.run_id||"");$("#note-exp").addEventListener("change",()=>fillRuns(""));
  setupForm(async data=>{await api(existing?`/notes/${existing.id}`:"/notes",{method:existing?"PUT":"POST",body:{title:data.get("title"),body:data.get("body"),experiment_id:data.get("experiment_id")||null,run_id:data.get("run_id")||null}});toast("Research note saved");go("notes");});
}
function equityChart(equity) {
  if(equity.available===false)return "";
  const {points,closed_trades,return_mode}=equity;
  const heading="<h3>Cumulative return (equity line)</h3>";
  if(!points.length)return `<figure class="equity-chart">${heading}${empty("No closed trades to chart.")}</figure>`;
  const final=points[points.length-1].cumulative_return_pct;
  const values=points.map(point=>point.cumulative_return_pct);
  const low=Math.min(...values),high=Math.max(...values);
  const min=low===high?low-1:low,max=low===high?high+1:high;
  const dates=points.map(point=>Date.parse(point.date));
  const start=dates[0],end=dates[dates.length-1];
  const left=116,right=600,top=16,bottom=186;
  const x=date=>left+(date-start)/(end-start||1)*(right-left);
  const y=value=>bottom-(value-min)/(max-min)*(bottom-top);
  const axisLabel=value=>`${value.toLocaleString(undefined,{maximumFractionDigits:Math.abs(value)<1?3:1})}%`;
  const grid=Array.from({length:5},(_,index)=>{
    const value=min+(max-min)*index/4,level=y(value);
    return `<line class="equity-grid" x1="${left}" x2="${right}" y1="${level}" y2="${level}"/><text x="${left-9}" y="${level+4}" text-anchor="end">${esc(axisLabel(value))}</text>`;
  }).join("");
  const path=points.map((point,index)=>index===0?`M${x(dates[index])} ${y(values[index])}`:`H${x(dates[index])} V${y(values[index])}`).join(" ");
  const datesLabels=`<text x="${left}" y="213">${esc(points[0].date)}</text>${end!==start?`<text x="${right}" y="213" text-anchor="end">${esc(points[points.length-1].date)}</text>`:""}`;
  const returns=return_mode==="log"?"log returns":"returns";
  return `<figure class="equity-chart"><div class="equity-heading">${heading}<strong>${signed(final)}</strong></div><div class="tiny">${number(closed_trades)} closed trades · by exit date</div><svg viewBox="0 0 616 225" role="img" aria-label="Cumulative closed-trade ${returns}: from 0% to ${esc(pct(final,true))}, across ${number(closed_trades)} trades"><g>${grid}<line class="equity-zero" x1="${left}" x2="${right}" y1="${y(0)}" y2="${y(0)}"/><path class="equity-line" d="${path}"/><circle class="equity-end" cx="${x(end)}" cy="${y(final)}" r="4"/>${datesLabels}</g></svg><figcaption class="tiny">Sum of closed-trade ${returns}, starting at 0% on the first completed trade's entry date. Not compounded; not a portfolio simulation.</figcaption></figure>`;
}
async function parameterDetail(runId,paramId) {
  const key=`/runs/${encodeURIComponent(runId)}/parameters/${encodeURIComponent(paramId)}`;
  openDialog("Parameter details",empty("Loading trade evidence…"));
  const [param,trades]=await Promise.all([api(key),api(`${key}/trades?limit=50`)]);if(!dialog.open)return;
  dialogBody.innerHTML=`<div class="notice wrap">${esc(runById(runId)?.experiment_name||"Run")} · ${esc(paramId)}</div>${paramSummary(param.settings)}${marketGroupCoverage(param.metrics)}<div class="small-kpis"><div><span>Mean</span><b>${signed(param.metrics.mean_return_pct)}</b></div><div><span>Median</span><b>${signed(param.metrics.median_return_pct)}</b></div><div><span>Win rate</span><b>${pct(param.metrics.win_rate_pct)}</b></div><div><span>Closed trades</span><b>${number(param.metrics.closed_trades)}</b></div></div>${equityChart(param.equity)}<div class="row-actions">${shortlistBtn(runId,paramId,param.shortlisted)}</div><details><summary>Full metrics</summary><pre class="details-json">${esc(JSON.stringify(param.metrics,null,2))}</pre></details>`+(trades.available===false?`<h3>Trade evidence</h3><div class="notice">${esc(trades.reason)}</div>`:`<h3>Trade evidence · first ${number(trades.rows.length)} of ${number(trades.total)}</h3><div class="table-wrap"><table><thead><tr><th>Symbol</th><th>Side</th><th>Entry</th><th>Expected exit</th><th>Outcome</th><th class="numeric">Return</th><th class="numeric">MAE</th></tr></thead><tbody>${trades.rows.map(t=>`<tr><td>${esc(t.symbol)}</td><td>${esc(t.position_side)}${t.trigger_type?`<div class="tiny">${esc(t.trigger_type)} trigger</div>`:""}</td><td class="nowrap">${esc(t.entry_date)}${t.quote_volume!=null?`<div class="tiny">Quote volume: ${esc(t.quote_volume)} ${esc(t.quote_volume_currency)}<br>Volume rank: ${pct(t.volume_percentile_rank_pct)}</div>`:""}${t.reference_open_date?`<div class="tiny">Reference open (3d): ${esc(t.reference_open)}<br>${esc(t.reference_open_date)}</div>`:""}</td><td>${esc(t.expected_exit_date)}</td><td>${t.stop_applied?`<span class="status rejected">Stopped ${accountingLabels[state.accounting]} (assumed)</span>`:esc(t.outcome_status)}</td><td class="numeric">${signed(t.strategy_return_pct)}${t.stop_applied?`<div class="tiny">Original ${pct(t.original_return_pct,true)}</div>`:""}</td><td class="numeric">${signed(t.mae_pct)}${t.stop_applied?`<div class="tiny">Original ${pct(t.original_mae_pct,true)}</div>`:""}</td></tr>`).join("")}</tbody></table></div>${!trades.rows.length?empty("No trade lifecycles this parameter."):""}`);
}

document.addEventListener("click",async event=>{
  const el=event.target.closest("[data-action]");if(!el||el.disabled)return;
  const {action,id,run,param,target,offset}=el.dataset;
  let disable=false;
  try{
    switch(action){
      case "import":{disable=true;el.disabled=true;toast("Checking and archiving research source artifacts…");const results=await api("/import",{method:"POST"});const failed=results.filter(r=>r.status==="failed"),deleted=results.filter(r=>r.status==="deleted").length;await bootstrap();await render();toast(failed.length?`${failed.length} source(s) unavailable: ${failed.map(r=>r.detail).join("; ")}`:`${results.filter(r=>r.status==="imported").length} new run(s) imported; previous archives retained.${deleted?` ${deleted} deleted generation(s) skipped.`:""}`,!!failed.length);break;}
      case "new-experiment": experimentEditor();break;
      case "edit-experiment": experimentEditor(id);break;
      case "run-experiment":{disable=true;el.disabled=true;const r=await api(`/experiments/${id}/run`,{method:"POST"});await bootstrap();state.runOffset=0;go("runs",r.id);toast("Research run queued");break;}
      case "open-run": state.runOffset=0;state.runBenchmark="";go("runs",id);break;
      case "delete-run": await deleteRunEditor(id);break;
      case "toggle-run-history": toggleRunHistory(el);break;
      case "open-metrics": state.metricsOffset=0;state.metricsBenchmark="";state.metricsSort="mean_return_pct";state.metricsDescending="true";state.metricsMinClosed="0";go("metrics",id);break;
      case "metric-sort": if(state.metricsSort===el.dataset.key)state.metricsDescending=state.metricsDescending==="true"?"false":"true";else{state.metricsSort=el.dataset.key;state.metricsDescending="true";}state.metricsOffset=0;await render();break;
      case "compare-all": {const runs=comparableRuns(), groups=new Map();for(const run of runs){const group=groups.get(run.context_key)||[];group.push(run.id);groups.set(run.context_key,group);}state.compareIds=([...groups.values()].find(g=>g.length>=2)||runs.map(r=>r.id)).slice(0,8);state.compareOffset=0;go("compare");break;}
      case "add-compare": if(!state.compareIds.includes(id)){if(state.compareIds.length===8)throw Error("Comparison supports up to eight runs.");state.compareIds.push(id);}state.compareOffset=0;go("compare");break;
      case "clear-compare": state.compareIds=[];state.compareOffset=0;await render();break;
      case "page": if(target==="run")state.runOffset=Number(offset);else if(target==="metrics")state.metricsOffset=Number(offset);else state.compareOffset=Number(offset);await render();break;
      case "add-shortlist": disable=true;el.disabled=true;await api("/shortlist",{method:"POST",body:{run_id:run,parameter_id:param}});await bootstrap();if(dialog.open){el.textContent="★ Saved";el.classList.add("saved");disable=false;}else await render();toast("Parameter saved to shortlist");break;
      case "edit-shortlist": await shortlistEditor(run,param);break;
      case "remove-shortlist": if(confirm("Remove this parameter from your shortlist? The original run remains archived.")){await api(`/shortlist/${encodeURIComponent(run)}/${encodeURIComponent(param)}`,{method:"DELETE"});await bootstrap();await render();toast("Removed from shortlist");}break;
      case "new-note": await noteEditor();break;
      case "edit-note": await noteEditor(id);break;
      case "delete-note": if(confirm("Delete this research note?")){await api(`/notes/${id}`,{method:"DELETE"});await bootstrap();await render();toast("Note deleted");}break;
      case "parameter-detail": await parameterDetail(run,param);break;
      case "close-dialog": dialog.close();break;
      case "reload": await bootstrap();await render();break;
    }
  }catch(error){toast(error.message,true);if(action==="parameter-detail"&&dialog.open)dialogBody.innerHTML=empty(error.message);}
  finally{if(disable&&el.isConnected)el.disabled=false;}
});
document.addEventListener("change",async event=>{
  const el=event.target;
  if(el.id==="accounting-mode"){const next=el.value;if(next===state.accounting)return;state.accounting=next;try{localStorage.setItem(ACCOUNTING_PREFERENCE,next);}catch(_){}state.runOffset=0;state.compareOffset=0;state.metricsOffset=0;state.metricsSort="mean_return_pct";el.disabled=true;try{await bootstrap();await render();}catch(error){toast(error.message,true);}finally{el.disabled=false;}return;}
  if(el.dataset.metricsRun){state.metricsOffset=0;state.metricsSort="mean_return_pct";state.metricsDescending="true";state.metricsBenchmark="";state.metricsMinClosed="0";go("metrics",el.value);}
  else if(el.dataset.metricsCoverage){state.metricsCoverage=el.checked;await render();}
  else if(el.dataset.compareId){const id=el.dataset.compareId;if(el.checked){if(state.compareIds.length>=8){el.checked=false;toast("Select at most eight runs",true);return;}state.compareIds.push(id);}else state.compareIds=state.compareIds.filter(v=>v!==id);state.compareOffset=0;await render();}
  else if(el.dataset.filter){const [view,field]=el.dataset.filter.split("-");const key=view+field[0].toUpperCase()+field.slice(1);state[key]=field==="benchmark"?el.value.trim().toUpperCase():field==="minClosed"?String(Math.max(0,Math.floor(Number(el.value)||0))):el.value;state[view+"Offset"]=0;await render();}
});
window.addEventListener("hashchange",()=>{render();workspace.scrollIntoView({block:"start"});});
dialog.addEventListener("close",()=>{if(route().view==="experiments"||route().view==="shortlist"||route().view==="notes")render();});

let polling=false;
setInterval(async()=>{if(polling||!activeRun())return;polling=true;try{const prior=activeRun();state.runs=await api("/runs");setNav();if(route().view==="runs"&&!dialog.open)await render();if(!activeRun()&&prior){await bootstrap();toast(runById(prior.id)?.state==="complete"?"Research run complete":"Research run finished with an error",runById(prior.id)?.state!=="complete");if(!dialog.open)await render();}}catch(error){toast(error.message,true);}finally{polling=false;}},3000);
(async()=>{try{await bootstrap();await render();}catch(error){workspace.innerHTML=head("Research Lab unavailable",error.message)+panel("Reconnect",`<div class="panel-body">${button("reload","Retry",{},"primary")}</div>`);}})();
