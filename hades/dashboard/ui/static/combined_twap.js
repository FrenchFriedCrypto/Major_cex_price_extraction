(() => {
  "use strict";
  const api = document.body.dataset.apiRoot;
  const message = document.getElementById("combined-message");
  const activeJob = document.body.dataset.activeJob;
  if (activeJob) {
    const poll = async () => {
      try {
        const response = await fetch(api + "/status", {cache:"no-store"});
        if (!response.ok) throw new Error("Status unavailable");
        const status = await response.json();
        if (status.active_job?.job_id !== activeJob) { window.location.reload(); return; }
      } catch (error) {
        message.textContent = error.message;
      }
      window.setTimeout(poll, 2000);
    };
    window.setTimeout(poll, 2000);
  }
  async function send(path, method, body) {
    try {
      const response = await fetch(api + path, {method, headers: {"Content-Type": "application/json", "X-CSRF-Token": document.querySelector('meta[name="csrf-token"]').content}, body: JSON.stringify(body)});
      if (!response.ok) {
        const result = await response.json();
        throw new Error(typeof result.detail === "string" ? result.detail : JSON.stringify(result.detail));
      }
      window.location.reload();
    } catch (error) {
      message.textContent = error.message;
    }
  }
  const form = document.getElementById("combined-annotation");
  if (form) form.addEventListener("submit", event => {
    event.preventDefault();
    const data = new FormData(form);
    send("/annotations/" + encodeURIComponent(form.dataset.token), "PUT", {sweep_id: form.dataset.sweep, expected_version: Number(form.dataset.version), state: data.get("state"), note: data.get("note"), tags: data.get("tags").split(",").map(v=>v.trim()).filter(Boolean)});
  });
  const compare = document.getElementById("combined-save-compare");
  if (compare) compare.addEventListener("submit", event => {
    event.preventDefault();
    send("/comparisons","POST",{sweep_id:compare.dataset.sweep,parameters:compare.dataset.parameters.split(","),name:new FormData(compare).get("name")});
  });
  const chart = document.getElementById("combined-chart");
  if (chart) fetch(api + "/trades/" + encodeURIComponent(chart.dataset.trade) + "/candles?sweep_id=" + encodeURIComponent(chart.dataset.sweep))
    .then(async response => {
      const data = await response.json();
      if (!response.ok) throw new Error(data.detail || "Candles unavailable");
      if (!window.LightweightCharts) throw new Error("Chart library unavailable");
      const graph = LightweightCharts.createChart(chart, {autoSize:true});
      const series = graph.addSeries(LightweightCharts.CandlestickSeries);
      series.setData(data.candles);
      const markers = Array.from(document.querySelectorAll(".combined-fill"), row => ({
        time: Math.floor(Date.parse(row.dataset.date + "T00:00:00Z") / 1000),
        position: row.dataset.side === "buy" ? "belowBar" : "aboveBar",
        color: row.dataset.side === "buy" ? "#279e7a" : "#d44f63",
        shape: row.dataset.side === "buy" ? "arrowUp" : "arrowDown",
        text: row.dataset.role + " " + row.dataset.side
      })).sort((a,b)=>a.time-b.time);
      if (LightweightCharts.createSeriesMarkers) LightweightCharts.createSeriesMarkers(series, markers);
      graph.timeScale().fitContent();
    }).catch(error => { chart.textContent = error.message; });
  const publish = document.getElementById("combined-publish");
  if (publish) publish.addEventListener("click", () => {
    if (window.confirm("Publish this reviewed parameter batch for Signals and simulation?")) send("/shortlists/publish", "POST", {sweep_id: publish.dataset.sweep, batch: publish.dataset.batch, expected_pointer: publish.dataset.pointer});
  });
  const deactivate = document.getElementById("combined-deactivate");
  if (deactivate) deactivate.addEventListener("click", () => {
    if (window.confirm("Deactivate this shortlist? Existing lots retain their saved plans.")) send("/shortlists/deactivate", "POST", {expected_pointer: deactivate.dataset.pointer});
  });
  document.getElementById("combined-refresh")?.addEventListener("click", () => send("/refresh", "POST", {request_key: crypto.randomUUID()}));
  const cancel = document.getElementById("combined-cancel");
  if (cancel) cancel.addEventListener("click", () => send("/cancel/" + encodeURIComponent(cancel.dataset.job), "POST", {}));
})();
