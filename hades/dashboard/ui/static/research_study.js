"use strict";
(() => {
  const api = document.body.dataset.apiRoot;
  const csrf = document.querySelector('meta[name="csrf-token"]').content;
  const message = document.getElementById("study-message");
  async function post(path, body) {
    const response = await fetch(api + path, {method: "POST", headers: {"Content-Type": "application/json", "X-CSRF-Token": csrf}, body: JSON.stringify(body)});
    const data = await response.json();
    if (!response.ok) throw new Error(data.detail || data.error || "Request failed");
    return data;
  }
  function bind(id, action) {
    const button = document.getElementById(id);
    if (!button) return;
    button.addEventListener("click", async () => {
      button.disabled = true;
      try { await action(button); location.reload(); }
      catch (error) { message.textContent = error.message; button.disabled = false; }
    });
  }
  bind("study-publish", b => post("/shortlists/publish", {parameters: JSON.parse(b.dataset.parameters), batch: b.dataset.batch, expected_pointer: b.dataset.pointer}));
  bind("study-deactivate", b => post("/shortlists/deactivate", {expected_pointer: b.dataset.pointer}));
  bind("study-refresh", () => post("/refresh", {request_key: crypto.randomUUID()}));
  bind("study-cancel", b => post(`/runs/${encodeURIComponent(b.dataset.job)}/cancel`, {}));
  if (document.body.dataset.activeJob) {
    const poll = async () => {
      if (!document.hidden) {
        try {
          const response = await fetch(api + "/status");
          if (response.ok && !(await response.json()).active_job) { location.reload(); return; }
        } catch { /* next poll retries read-only status */ }
      }
      setTimeout(poll, 2000);
    };
    setTimeout(poll, 2000);
  }
})();
