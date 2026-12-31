"use strict";
(() => {
  const api = document.body.dataset.apiRoot || "/api/research/dip";
  const pageRoot = api.replace("/api/research/", "/research/");
  const noticeKey = `hades:${document.body.dataset.researchApp || "dip"}:notes-notice`;
  const csrf = document.querySelector('meta[name="csrf-token"]')?.content || "";
  const message = document.getElementById("dip-message");
  const reviewDialog = document.getElementById("dip-review-dialog");
  const reviewForm = document.getElementById("dip-review-form");
  const comparisonDialog = document.getElementById("dip-comparison-dialog");
  const comparisonForm = document.getElementById("dip-comparison-form");
  let reviewKey = "", reviewVersion = 0, returnFocus = null;
  try {
    const token = document.body.dataset.parameterToken;
    if (token && document.body.dataset.view === "detail") {
      sessionStorage.setItem(`dip-detail-query:${token}`, location.search);
    }
    if (token && document.body.dataset.view === "trade-viewer") {
      const detailQuery = sessionStorage.getItem(`dip-detail-query:${token}`) || "";
      document.querySelectorAll(".dip-detail-back").forEach(link => { link.href += detailQuery; });
    }
  } catch { /* The back link still opens unfiltered results when storage is unavailable. */ }
  document.querySelectorAll("[data-dip-chart-select]").forEach(select => {
    const charts = document.getElementById(select.getAttribute("aria-controls"));
    if (!charts) return;
    select.addEventListener("change", () => {
      charts.querySelectorAll("[data-chart-metric]").forEach(panel => {
        panel.hidden = panel.dataset.chartMetric !== select.value;
      });
    });
  });
  function notify(text, error = false) {
    message.textContent = text;
    message.hidden = false;
    message.classList.toggle("bad", error);
    message.setAttribute("role", error ? "alert" : "status");
  }
  async function readJson(url, options = {}) {
    const response = await fetch(url, {credentials: "same-origin", cache: "no-store", ...options});
    let body;
    try { body = await response.json(); }
    catch { throw new Error("The server returned invalid JSON."); }
    if (!response.ok) {
      const error = new Error(body.detail || body.error || `Request failed (${response.status}).`);
      error.status = response.status;
      throw error;
    }
    return body;
  }
  function postJson(path, body, timeout = 15000) {
    return readJson(`${api}${path}`, {
      method: "POST",
      headers: {"Content-Type": "application/json", "X-CSRF-Token": csrf},
      body: JSON.stringify(body),
      signal: AbortSignal.timeout(timeout)
    });
  }
  for (const form of document.querySelectorAll("[data-loading-form]")) {
    form.addEventListener("submit", () => notify("Loading filtered research…"));
  }
  document.querySelectorAll("[data-export]").forEach(link => {
    const query = new URLSearchParams(location.search);
    query.delete("page");
    query.delete("format");
    query.set("format", link.dataset.format);
    link.href = `${api}/export/${link.dataset.export}?${query}`;
  });
  function compare(keys) {
    if (keys.length < 1 || keys.length > 6) {
      notify("Choose one to six exact research parameter identities.", true);
      return;
    }
    const query = new URLSearchParams();
    keys.forEach(key => query.append("key", key));
    location.href = `${pageRoot}/compare?${query}`;
  }
  const comparisonKey = `hades:research:${document.body.dataset.researchApp || "dip"}:comparison`;
  let selectedKeys = [];
  try {
    const saved = JSON.parse(localStorage.getItem(comparisonKey) || "[]");
    if (Array.isArray(saved)) selectedKeys = [...new Set(saved.filter(key => typeof key === "string"))].slice(0, 6);
  } catch { /* Row selection still works when storage is unavailable. */ }
  function syncSelection() {
    document.querySelectorAll('.selectable-result').forEach(row => {
      const selected = selectedKeys.includes(row.dataset.key);
      row.classList.toggle('selected', selected);
      row.setAttribute('aria-selected', String(selected));
      row.setAttribute('aria-label', `${selected ? 'Deselect' : 'Select'} ${row.dataset.key} for comparison`);
    });
    const count = document.querySelector('.selected-count');
    if (count) count.textContent = selectedKeys.length;
    const button = document.getElementById('dip-compare-selected');
    if (button) button.disabled = !selectedKeys.length;
  }
  function toggleSelection(row) {
    const key = row.dataset.key;
    const index = selectedKeys.indexOf(key);
    if (index >= 0) selectedKeys.splice(index, 1);
    else {
      if (selectedKeys.length >= 6) return notify('Compare at most six parameter sets.', true);
      selectedKeys.push(key);
    }
    try { localStorage.setItem(comparisonKey, JSON.stringify(selectedKeys)); }
    catch { /* Keep the current-page selection in memory. */ }
    syncSelection();
  }
  const resultsTable = document.querySelector('body[data-view="results"] .research-table');
  resultsTable?.addEventListener('click', event => {
    const row = event.target.closest('.selectable-result');
    if (!row || event.target.closest('a,button,input,select,textarea,label,summary,.row-buttons,[contenteditable]')) return;
    toggleSelection(row);
  });
  resultsTable?.addEventListener('keydown', event => {
    if (!event.target.matches('.selectable-result') || !['Enter', ' '].includes(event.key)) return;
    event.preventDefault();
    toggleSelection(event.target);
  });
  syncSelection();
  document.getElementById("dip-compare-selected")?.addEventListener("click", () => {
    compare(selectedKeys);
  });
  document.getElementById("dip-compare-form")?.addEventListener("submit", event => {
    event.preventDefault();
    compare(event.currentTarget.elements.tokens.value.split(/[\s,]+/).map(token => token.trim()).filter(Boolean));
  });
  document.querySelectorAll(".dip-review").forEach(button => button.addEventListener("click", async () => {
    returnFocus = button;
    reviewKey = button.dataset.key;
    notify("Loading research review…");
    try {
      const item = await readJson(`${api}/annotation/${encodeURIComponent(reviewKey)}`);
      reviewVersion = item.version || 0;
      document.getElementById("dip-review-key").textContent = reviewKey;
      reviewForm.elements.state.value = item.state || "candidate";
      reviewForm.elements.tags.value = (item.tags || []).join(", ");
      reviewForm.elements.note.value = item.note || "";
      message.hidden = true;
      reviewDialog.showModal();
      reviewForm.elements.state.focus();
    } catch (error) { notify(error.message, true); }
  }));
  document.querySelectorAll(".dip-close").forEach(button => button.addEventListener("click", () => button.closest("dialog").close()));
  reviewDialog?.addEventListener("close", () => returnFocus?.focus());
  reviewForm?.addEventListener("submit", async event => {
    event.preventDefault();
    const submit = reviewForm.querySelector('[type="submit"]');
    submit.disabled = true;
    notify("Saving research review…");
    try {
      await readJson(`${api}/annotation/${encodeURIComponent(reviewKey)}`, {
        method: "POST",
        headers: {"Content-Type": "application/json", "X-CSRF-Token": csrf},
        body: JSON.stringify({
          state: reviewForm.elements.state.value,
          note: reviewForm.elements.note.value,
          tags: reviewForm.elements.tags.value.split(",").map(value => value.trim()).filter(Boolean),
          expected_version: reviewVersion
        })
      });
      reviewDialog.close();
      if (document.body.dataset.view === "notes") {
        try { sessionStorage.setItem(noticeKey, JSON.stringify({
          message: "research review saved; the entire shortlist preview has been refreshed.", error: false
        })); } catch { /* The page still refreshes when storage is unavailable. */ }
      }
      location.reload();
    } catch (error) { notify(error.message, true); }
    finally { submit.disabled = false; }
  });
  document.getElementById("dip-save-comparison")?.addEventListener("click", event => {
    returnFocus = event.currentTarget;
    comparisonDialog.showModal();
    comparisonForm.elements.name.focus();
  });
  comparisonDialog?.addEventListener("close", () => returnFocus?.focus());
  comparisonForm?.addEventListener("submit", async event => {
    event.preventDefault();
    const keys = new URLSearchParams(location.search).getAll("key");
    if (keys.length < 1 || keys.length > 6) { notify("Choose one to six research identities.", true); return; }
    const submit = comparisonForm.querySelector('[type="submit"]');
    submit.disabled = true;
    notify("Saving research comparison…");
    try {
      await readJson(`${api}/comparison`, {
        method: "POST",
        headers: {"Content-Type": "application/json", "X-CSRF-Token": csrf},
        body: JSON.stringify({
          comparison_id: crypto.randomUUID(),
          name: comparisonForm.elements.name.value,
          parameter_keys: keys,
          expected_version: 0
        })
      });
      comparisonDialog.close();
      location.reload();
    } catch (error) { notify(error.message, true); }
    finally { submit.disabled = false; }
  });
  if (document.body.dataset.view === "notes") {
    const batchButton = document.getElementById("dip-publish-batch");
    const batchDialog = document.getElementById("dip-batch-dialog");
    const missingButton = document.getElementById("dip-mark-missing");
    const missingDialog = document.getElementById("dip-missing-dialog");
    const deactivateButton = document.getElementById("dip-deactivate");
    const deactivateDialog = document.getElementById("dip-deactivate-dialog");
    let batchConfirmation = null, missingSnapshot = null, actionBusy = false;
    const focusAfter = new Map();
    try {
      const flash = JSON.parse(sessionStorage.getItem(noticeKey) || "null");
      sessionStorage.removeItem(noticeKey);
      if (flash) notify(flash.message, flash.error);
    } catch { /* Announcements remain optional if session storage is unavailable. */ }
    function reloadWithNotice(message, error = false) {
      if (message) {
        try { sessionStorage.setItem(noticeKey, JSON.stringify({message, error})); }
        catch { notify(message, error); }
      }
      location.reload();
    }
    function openDialog(dialog, trigger) {
      focusAfter.set(dialog, trigger);
      dialog.showModal();
      dialog.querySelector(".dip-close").focus();
    }
    for (const dialog of [batchDialog, missingDialog, deactivateDialog]) {
      dialog.addEventListener("close", () => {
        focusAfter.get(dialog)?.focus({preventScroll: true});
        focusAfter.delete(dialog);
        if (dialog === batchDialog) batchConfirmation = null;
        if (dialog === missingDialog) missingSnapshot = null;
      });
    }
    function refreshPreview(reason) {
      if (batchDialog.open) batchDialog.close();
      if (missingDialog.open) missingDialog.close();
      reloadWithNotice(reason, !!reason);
    }
    async function currentBatchMatches() {
      const current = await readJson(`${api}/shortlists/batch`, {
        signal: AbortSignal.timeout(20000)
      });
      return current.batch_id === batchConfirmation.batch_id &&
        current.expected_pointer === batchConfirmation.expected_pointer &&
        current.can_publish && current.source_artifact?.artifact_sha256 === batchConfirmation.source_sha;
    }
    batchButton?.addEventListener("click", () => {
      if (actionBusy || batchButton.disabled) return;
      batchConfirmation = {
        batch_id: batchButton.dataset.batchId,
        expected_pointer: batchButton.dataset.pointer,
        source_sha: batchButton.dataset.sourceSha
      };
      document.getElementById("dip-batch-dialog-description").textContent =
        `Review all ${batchButton.dataset.count} saved Shortlisted research identities across every note page and ${batchButton.dataset.replacing === "true" ? "replace the active snapshot" : "publish the first active snapshot"}? Visible filters do not limit this batch.`;
      document.getElementById("dip-confirm-count").textContent = `${batchButton.dataset.count} identities`;
      document.getElementById("dip-confirm-changes").textContent =
        `${batchButton.dataset.added} added · ${batchButton.dataset.removed} removed · ${batchButton.dataset.retained} retained`;
      document.getElementById("dip-confirm-generation").textContent = batchButton.dataset.generation;
      document.getElementById("dip-confirm-path").textContent = batchButton.dataset.sourcePath;
      document.getElementById("dip-confirm-source").textContent = batchButton.dataset.sourceSha;
      document.getElementById("dip-confirm-id").textContent = batchConfirmation.batch_id;
      document.getElementById("dip-confirm-pointer").textContent = batchConfirmation.expected_pointer;
      openDialog(batchDialog, batchButton);
    });
    document.getElementById("dip-batch-form")?.addEventListener("submit", async event => {
      event.preventDefault();
      if (actionBusy || !batchConfirmation) return;
      actionBusy = true;
      const submit = event.currentTarget.querySelector('[type="submit"]');
      submit.disabled = true;
      notify("Checking the displayed research batch…");
      try {
        if (!await currentBatchMatches()) {
          refreshPreview("The source, notes or active snapshot changed. Review the refreshed batch before confirming.");
          return;
        }
        const frozen = {batch_id: batchConfirmation.batch_id,
          expected_pointer: batchConfirmation.expected_pointer};
        notify("Validating and publishing the displayed research batch…");
        const result = await postJson("/shortlists/batch/publish", frozen, 120000);
        batchDialog.close();
        reloadWithNotice(result.message || "research snapshot published.");
      } catch (error) {
        if (error.status === 409) refreshPreview("The research batch changed. Review a fresh preview before publishing.");
        else notify(error.message, true);
      } finally { actionBusy = false; submit.disabled = false; }
    });
    missingButton?.addEventListener("click", () => {
      if (actionBusy || missingButton.disabled) return;
      missingSnapshot = missingButton.dataset.snapshotId;
      document.getElementById("dip-missing-dialog-description").textContent =
        `${missingButton.textContent.trim()} across every saved review state and page? Visible filters do not limit this action.`;
      openDialog(missingDialog, missingButton);
    });
    document.getElementById("dip-missing-form")?.addEventListener("submit", async event => {
      event.preventDefault();
      if (actionBusy || !missingSnapshot) return;
      actionBusy = true;
      const submit = event.currentTarget.querySelector('[type="submit"]');
      submit.disabled = true;
      notify("Checking all saved research notes and moving verified missing identities…");
      try {
        const result = await postJson("/annotations/mark-missing", {snapshot_id: missingSnapshot}, 60000);
        missingDialog.close();
        reloadWithNotice(result.message || "Missing research notes updated.");
      } catch (error) {
        if (error.status === 409) refreshPreview("Saved notes or the source changed. Review a fresh missing-parameter preview.");
        else notify(error.message, true);
      } finally { actionBusy = false; submit.disabled = false; }
    });
    deactivateButton?.addEventListener("click", () => {
      if (!actionBusy) openDialog(deactivateDialog, deactivateButton);
    });
    document.getElementById("dip-deactivate-form")?.addEventListener("submit", async event => {
      event.preventDefault();
      if (actionBusy) return;
      actionBusy = true;
      const submit = event.currentTarget.querySelector('[type="submit"]');
      submit.disabled = true;
      try {
        const result = await postJson("/shortlists/deactivate", {});
        deactivateDialog.close();
        reloadWithNotice(result.message || "research shortlist deactivated.");
      } catch (error) { notify(error.message, true); }
      finally { actionBusy = false; submit.disabled = false; }
    });
    document.getElementById("dip-refresh-batch")?.addEventListener("click", () => refreshPreview());
    document.addEventListener("visibilitychange", async () => {
      if (document.hidden || !batchDialog.open || !batchConfirmation || actionBusy) return;
      try {
        if (!await currentBatchMatches()) refreshPreview("The research batch changed while this page was hidden. Confirm the new preview.");
      } catch (error) { refreshPreview(`The research batch could not be checked: ${error.message}`); }
    });
  }
})();
