"use strict";

const $ = id => document.getElementById(id);
const labels = {ok: "Full fill", insufficient_depth: "Insufficient depth", invalid_size: "Invalid size", unavailable: "Unavailable"};
const state = {data: null, page: 1, sort: "mean_bps", direction: -1, request: 0, controller: null, timer: null};
const fmt = (value, digits = 2) => value === null || value === undefined || !Number.isFinite(Number(value)) ? "—" : Number(value).toLocaleString("en-US", {minimumFractionDigits: digits, maximumFractionDigits: digits});
const fmtBps = value => fmt(value, state.data.precision.slippage_bps);
const utc = (value, short = false) => value == null ? "—" : new Date(value).toISOString().replace("T", " ").slice(short ? 11 : 0, 19);
const sizeLabel = (mode, value) => mode === "reference_notional_usd" ? `$${fmt(value, Number(value) % 1 ? 2 : 0)}` : `${value} base units`;
const text = (id, value) => { $(id).textContent = value; };

function element(tag, content, className) {
  const node = document.createElement(tag);
  if (content !== undefined) node.textContent = content;
  if (className) node.className = className;
  return node;
}
function cell(row, content, className) {
  const td = element("td", undefined, className);
  if (content instanceof Node) td.append(content); else td.textContent = content;
  row.append(td);
}
function placeholder(target, message) { target.replaceChildren(element("div", message, "placeholder")); }
function emptyRow(target, columns, message) {
  const tr = element("tr"), td = element("td", message, "placeholder");
  td.colSpan = columns; tr.append(td); target.replaceChildren(tr);
}
function svgNode(tag, attributes = {}, content) {
  const node = document.createElementNS("http://www.w3.org/2000/svg", tag);
  for (const [key, value] of Object.entries(attributes)) node.setAttribute(key, String(value));
  if (content !== undefined) node.textContent = content;
  return node;
}

function renderTrend(data) {
  const target = $("trend"), points = data.trend;
  const values = points.flatMap(p => [p.buy, p.sell]).filter(v => v !== null);
  if (!values.length) { placeholder(target, "No full-fill slippage values in this selection."); return; }
  const svg = svgNode("svg", {viewBox: "0 0 670 225", role: "img", "aria-label": "Mean slippage in basis points over UTC time; buy in green, sell in amber"});
  const minimum = Math.min(0, ...values), maximum = Math.max(0, ...values);
  const pad = Math.max((maximum - minimum) * .1, .05), low = minimum - pad, high = maximum + pad;
  const start = points[0].time_ms, end = points.at(-1).time_ms;
  const x = time => end === start ? 352 : 55 + (time - start) / (end - start) * 585;
  const y = value => 182 - (value - low) / (high - low) * 163;
  for (let i = 0; i < 4; i++) {
    const value = low + (high - low) * i / 3, pos = y(value);
    svg.append(svgNode("line", {x1: 55, x2: 640, y1: pos, y2: pos, class: "grid"}), svgNode("text", {x: 46, y: pos + 4, "text-anchor": "end"}, fmt(value, 1)));
  }
  for (const side of ["buy", "sell"]) {
    let previous = null;
    for (const p of points) {
      if (p[side] === null) { previous = null; continue; }
      if (previous && p.time_ms - previous.time_ms <= data.bucket_ms) svg.append(svgNode("line", {x1: x(previous.time_ms), y1: y(previous[side]), x2: x(p.time_ms), y2: y(p[side]), class: `series-${side}`, "stroke-width": 2, "fill": "none"}));
      const dot = svgNode("circle", {cx: x(p.time_ms), cy: y(p[side]), r: 2.6, class: `series-${side}`});
      dot.append(svgNode("title", {}, `${utc(p.time_ms)} UTC · ${side}: ${fmtBps(p[side])} bps`)); svg.append(dot); previous = p;
    }
  }
  const times = start === end ? [start] : [start, (start + end) / 2, end];
  times.forEach((time, i) => svg.append(svgNode("text", {x: x(time), y: 211, "text-anchor": i === 0 && times.length > 1 ? "start" : i === 2 ? "end" : "middle"}, utc(time, true))));
  target.replaceChildren(svg);
}

function renderSizes(data) {
  const target = $("size-chart"); target.replaceChildren();
  if (!data.sizes.length) { placeholder(target, "No collected sizes in this selection."); return; }
  const values = data.sizes.flatMap(s => [s.buy_bps, s.sell_bps]).filter(v => v !== null);
  const lo = Math.min(0, ...values), hi = Math.max(0.01, ...values), x = v => 3 + (v - lo) / (hi - lo) * 200;
  for (const size of data.sizes) {
    const row = element("div", undefined, "size-row");
    row.append(element("div", sizeLabel(size.mode, size.size), "size-label"));
    const svg = svgNode("svg", {viewBox: "0 0 295 36", role: "img", "aria-label": `Buy ${fmtBps(size.buy_bps)} bps; sell ${fmtBps(size.sell_bps)} bps`});
    ["buy", "sell"].forEach((side, i) => {
      const value = size[`${side}_bps`], yy = i * 18;
      if (value !== null) svg.append(svgNode("rect", {x: Math.min(x(0), x(value)), y: yy + 2, width: Math.max(1, Math.abs(x(value) - x(0))), height: 9, rx: 2, fill: side === "buy" ? "#5edbc0" : "#edbb69", opacity: .85}));
      svg.append(svgNode("text", {x: 215, y: yy + 11}, fmtBps(value)));
    });
    row.append(svg); target.append(row);
  }
}

function renderMarkets() {
  const target = $("markets-body"), rows = [...state.data.markets];
  rows.sort((a, b) => {
    const av = a[state.sort], bv = b[state.sort];
    if (av == null && bv == null) return a.symbol.localeCompare(b.symbol);
    if (av == null) return 1; if (bv == null) return -1;
    return (typeof av === "string" ? av.localeCompare(bv) : av - bv) * state.direction || a.symbol.localeCompare(b.symbol);
  });
  target.replaceChildren();
  document.querySelectorAll("[data-sort]").forEach(button => button.parentElement.setAttribute("aria-sort", button.dataset.sort === state.sort ? (state.direction === 1 ? "ascending" : "descending") : "none"));
  if (!rows.length) { emptyRow(target, 9, "No markets match these filters."); return; }
  const fragment = document.createDocumentFragment();
  for (const market of rows) {
    const tr = element("tr"), link = element("button", market.symbol, "market-link");
    link.title = `Filter to ${market.symbol}`;
    link.addEventListener("click", () => { $("market").value = market.symbol; $("market-exact").value = "1"; filtersChanged(); $("market").focus(); });
    cell(tr, link); cell(tr, fmt(market.observations, 0), "numeric"); cell(tr, fmt(market.complete_pct, 1), "numeric");
    for (const key of ["mean_bps", "p95_bps", "buy_bps", "sell_bps"]) cell(tr, fmtBps(market[key]), "numeric");
    cell(tr, ["insufficient_depth", "invalid_size", "unavailable"].map(k => fmt(market.statuses[k], 0)).join(" / "), "numeric muted");
    cell(tr, utc(market.latest_ms, true), "muted"); fragment.append(tr);
  }
  target.append(fragment);
}

function renderObservations(data) {
  const target = $("observations-body"); target.replaceChildren();
  if (!data.observations.length) emptyRow(target, 10, "No observations match these filters.");
  for (const observation of data.observations) {
    const tr = element("tr");
    cell(tr, utc(observation.sample_time_ms)); cell(tr, observation.symbol);
    cell(tr, observation.side, observation.side); cell(tr, sizeLabel(observation.sizing_mode, observation.size_key));
    const status = element("span", labels[observation.status] || observation.status, `status ${observation.status}`);
    status.title = observation.reason || labels[observation.status]; cell(tr, status);
    cell(tr, fmtBps(observation.status === "ok" ? observation.slippage_bps : null), "numeric");
    const fill = observation.fill_ratio == null ? null : Number(observation.fill_ratio) * 100;
    cell(tr, observation.status === "insufficient_depth" && fill === 100 ? "<100" : fmt(fill, 1), "numeric");
    cell(tr, fmt(observation.book_age_ms, 0), "numeric"); cell(tr, observation.source ?? "—", "muted");
    const button = element("button", "Details", "details-button");
    button.setAttribute("aria-label", `Details for ${observation.symbol} ${observation.side} ${observation.size_key} at ${utc(observation.sample_time_ms)}`);
    button.addEventListener("click", () => {
      text("record-title", `${observation.symbol} · ${observation.side} · ${sizeLabel(observation.sizing_mode, observation.size_key)}`);
      const fields = $("record-fields"); fields.replaceChildren();
      for (const [key, value] of Object.entries(observation)) {
        if (key === "rowid") continue;
        fields.append(element("dt", key), element("dd", value == null ? "—" : String(value)));
      }
      $("record-dialog").showModal();
    });
    cell(tr, button); target.append(tr);
  }
  state.page = data.page;
  text("page-label", `Page ${data.page} of ${fmt(data.pages, 0)}`);
  $("previous").disabled = data.page <= 1; $("next").disabled = data.page >= data.pages;
}

function render(data) {
  const s = data.summary, scope = data.scope;
  const stale = scope.end_ms !== null && Date.now() - scope.end_ms > 120000;
  text("connection", scope.end_ms === null ? "Waiting for samples" : stale ? "No recent samples" : "Recent samples");
  $("connection").className = `connection ${stale ? "stale" : "fresh"}`;
  text("scope", `${scope.truncated ? "Limited to latest" : "Loaded"} ${fmt(scope.loaded_rows, 0)} observations · ${utc(scope.start_ms)} → ${utc(scope.end_ms)} UTC · Checked ${utc(scope.refreshed_ms, true)} UTC${scope.truncated ? " · Earlier history excluded" : ""}`);
  const universe = $("universe").value;
  const batchUnion = $("batch-union"), batchWindows = $("batch-windows");
  batchUnion.disabled = !data.options.batches_available;
  batchUnion.textContent = batchUnion.disabled ? "batches.db unavailable" : "All batches.db symbols";
  const windows = data.options.batch_windows ?? [];
  batchWindows.replaceChildren(...windows.map(window => new Option(
    `Batch ${window.id} (${window.start_date} to ${window.end_date})`, window.key
  )));
  batchWindows.hidden = !windows.length;
  $("universe").value = universe;
  const selected = $("size").value;
  $("size").replaceChildren(new Option("All collected sizes", ""), ...data.options.sizes.map(s => new Option(sizeLabel(s.mode, s.value), s.key)));
  $("size").value = selected;
  $("empty").hidden = s.observations > 0;
  text("empty", scope.loaded_rows ? "No observations match these filters. Reset the filters or choose a wider time window." : "The collector database is empty. New measurements will appear automatically after the collector commits a cycle.");
  text("observations", fmt(s.observations, 0)); text("market-count", `${fmt(s.markets, 0)} markets in selection`);
  text("fill-rate", s.complete_pct === null ? "—" : `${fmt(s.complete_pct, 1)}%`); text("full-count", `${fmt(s.statuses.ok, 0)} complete simulations`);
  text("mean", fmtBps(s.mean_bps)); text("median", `Median ${fmtBps(s.median_bps)} bps`);
  text("p95", fmtBps(s.p95_bps)); text("worst", `Worst ${fmtBps(s.worst_bps)} bps`);
  text("weighted", fmtBps(s.weighted_bps)); text("spread", fmt(s.mean_spread_bps, data.precision.spread_bps)); text("impact", `Depth impact ${fmt(s.mean_depth_bps, data.precision.depth_impact_bps)} bps`);
  text("market-badge", fmt(s.markets, 0)); text("trend-note", `Mean by side · ${data.bucket_ms / 60000} min buckets · UTC`);
  renderTrend(data); renderSizes(data); renderMarkets(); renderObservations(data);
  $("outcomes").replaceChildren(...Object.entries(labels).map(([key, label]) => {
    const item = element("div"); item.append(element("div", fmt(s.statuses[key], 0), `outcome-number ${key === "ok" ? "teal" : ""}`), element("div", label, "outcome-label")); return item;
  }));
  text("sources", Object.entries(data.sources).map(([key, value]) => `${key.replaceAll("_", " ")}: ${fmt(value, 0)}`).join(" · ") || "No source observations.");
  $("reasons").replaceChildren(...data.reasons.map(r => {
    const item = element("div", undefined, "reason"); item.append(element("span", r.reason.replaceAll("_", " ")), element("span", fmt(r.count, 0))); return item;
  }));
  if (!data.reasons.length) placeholder($("reasons"), scope.optimax_rows ? "OPTIMAX keeps outcomes without detailed reasons." : "No unsuccessful observations in this selection.");
  if (scope.optimax_rows) {
    $("scope").append(` · ${fmt(scope.optimax_rows, 0)} selected OPTIMAX observations have slippage and outcome only. Other metrics use detailed observations.`);
  }
  text("conversion-note", "USD conversion · " + (Object.entries(data.conversions).map(([key, value]) => `${key.replaceAll("_", " ")}: ${fmt(value, 0)}`).join(" · ") || "No metadata in selection."));
  $("export").disabled = !data.markets.length;
}

async function load() {
  clearTimeout(state.timer);
  const request = ++state.request;
  if (state.controller) state.controller.abort();
  const controller = new AbortController();
  state.controller = controller;
  const timeout = setTimeout(() => controller.abort(), 30000);
  $("refresh").disabled = true; $("main").setAttribute("aria-busy", "true");
  const query = new URLSearchParams(new FormData($("filters"))); query.set("page", state.page);
  if (!query.get("universe")) query.delete("universe");
  try {
    const response = await fetch(`/api/dashboard?${query}`, {signal: controller.signal});
    const data = await response.json();
    if (!response.ok) throw new Error(data.error || `Request failed (${response.status}).`);
    if (request !== state.request) return;
    state.data = data; $("error").hidden = true; render(data);
  } catch (error) {
    if (request !== state.request) return;
    text("error", `${error.name === "AbortError" ? "The dashboard request timed out. Try Refresh." : error.message}${state.data ? " Displayed results are from the last successful request; they may use earlier filters." : ""}`);
    $("error").hidden = false; text("connection", "Refresh failed"); $("connection").className = "connection stale";
    $("export").disabled = true;
  } finally {
    clearTimeout(timeout);
    if (request === state.request) {
      $("refresh").disabled = false; $("main").setAttribute("aria-busy", "false");
      if ($("auto").checked) state.timer = setTimeout(load, 15000);
    }
  }
}
function filtersChanged() { state.page = 1; load(); }
$("filters").addEventListener("submit", event => { event.preventDefault(); filtersChanged(); });
for (const id of ["universe", "minutes", "side", "size", "status"]) $(id).addEventListener("change", filtersChanged);
let searchTimer;
$("market").addEventListener("input", () => { $("market-exact").value = ""; clearTimeout(searchTimer); searchTimer = setTimeout(filtersChanged, 300); });
$("reset-filters").addEventListener("click", () => { clearTimeout(searchTimer); $("filters").reset(); filtersChanged(); });
$("refresh").addEventListener("click", load);
$("auto").addEventListener("change", () => { clearTimeout(state.timer); if ($("auto").checked) load(); });
$("previous").addEventListener("click", () => { state.page--; load(); });
$("next").addEventListener("click", () => { state.page++; load(); });
$("close-dialog").addEventListener("click", () => $("record-dialog").close());
document.querySelectorAll("[data-sort]").forEach(button => button.addEventListener("click", () => {
  const key = button.dataset.sort;
  state.direction = state.sort === key ? -state.direction : (key === "symbol" ? 1 : -1); state.sort = key;
  if (state.data) renderMarkets();
}));
$("export").addEventListener("click", () => {
  if (!state.data) return;
  const keys = ["symbol", "observations", "complete_pct", "mean_bps", "median_bps", "p95_bps", "worst_bps", "weighted_bps", "buy_bps", "sell_bps", "mean_cost_usd", "mean_spread_bps", "mean_depth_bps", "latest_ms"];
  const quote = v => `"${String(v ?? "").replaceAll('"', '""')}"`;
  const lines = [keys, ...state.data.markets.map(m => keys.map(k => m[k]))].map(row => row.map(quote).join(","));
  const url = URL.createObjectURL(new Blob([lines.join("\r\n")], {type: "text/csv;charset=utf-8"}));
  const a = element("a"); a.href = url; a.download = "slippage-markets.csv"; a.click();
  setTimeout(() => URL.revokeObjectURL(url), 1000);
});
load();
