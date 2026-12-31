(() => {
  'use strict';
  const root = document.body.dataset.apiRoot;
  const csrf = document.querySelector('meta[name="csrf-token"]')?.content;
  const dialog = document.getElementById('ct-review-dialog');
  const form = document.getElementById('ct-review-form');
  const reviewStatus = document.getElementById('ct-review-status');
  const reviewSave = document.getElementById('ct-review-save');
  const reviewRetry = document.getElementById('ct-review-retry');
  const reviewClose = document.getElementById('ct-review-close');
  let selectedToken = '';
  let version = 0;
  let reviewedArtifactId = '';
  let reviewLoad = 0;
  let reviewAbort = null;
  let reviewReady = false;
  let reviewBusy = false;
  let reviewFocus = null;
  let preserveReviewDraft = false;
  let chartInstance = null;
  let stopChartTheme = null;
  let chartResizeObserver = null;
  const request = async (path, options = {}) => {
    const response = await fetch(root + path, {credentials: 'same-origin', cache: 'no-store', ...options});
    let body;
    try { body = await response.json(); }
    catch { throw new Error('The server returned invalid JSON.'); }
    if (!response.ok) {
      const error = new Error(body.detail || body.error || `Request failed (${response.status})`);
      error.status = response.status;
      throw error;
    }
    return body;
  };
  const writeHeaders = {'content-type': 'application/json', 'x-csrf-token': csrf};
  const noteMessage = document.getElementById('ct-notes-message');
  function notify(message, error = false) {
    if (!noteMessage) return;
    noteMessage.hidden = false;
    noteMessage.textContent = message;
    noteMessage.classList.toggle('error', error);
    noteMessage.setAttribute('role', error ? 'alert' : 'status');
  }
  function enableReview(ready) {
    reviewReady = ready;
    for (const field of [form.elements.state, form.elements.tags, form.elements.note]) field.disabled = !ready;
    reviewSave.disabled = !ready || reviewBusy;
  }
  async function loadReview(token, trigger, keepDraft = false) {
    if (reviewBusy) return;
    const draft = keepDraft ? {state: form.elements.state.value, tags: form.elements.tags.value,
      note: form.elements.note.value} : null;
    const sequence = ++reviewLoad;
    reviewAbort?.abort();
    reviewAbort = new AbortController();
    selectedToken = token;
    if (trigger) reviewFocus = trigger;
    if (!dialog.open) dialog.showModal();
    if (!keepDraft) {
      preserveReviewDraft = false;
      form.elements.state.value = 'candidate';
      form.elements.tags.value = '';
      form.elements.note.value = '';
    }
    version = 0;
    reviewedArtifactId = '';
    enableReview(false);
    reviewRetry.hidden = true;
    document.getElementById('ct-review-token').textContent = token;
    reviewStatus.textContent = `Loading saved review for ${token}…`;
    reviewClose.focus();
    try {
      const row = await request('/annotation/' + encodeURIComponent(token),
        {signal: reviewAbort.signal});
      if (sequence !== reviewLoad || selectedToken !== token || !dialog.open) return;
      const artifactId = row.current_artifact_id || row.artifact_sweep_id;
      if (!artifactId) throw new Error('This review has no usable artifact provenance. Reload the page.');
      version = row.version;
      reviewedArtifactId = artifactId;
      form.elements.state.value = draft ? draft.state : row.state;
      form.elements.tags.value = draft ? draft.tags : (row.tags || []).join(', ');
      form.elements.note.value = draft ? draft.note : (row.note || '');
      preserveReviewDraft = false;
      enableReview(true);
      reviewStatus.textContent = `${token} · ${String(row.artifact_status || 'unknown').replaceAll('_', ' ')}. ${draft ? 'Latest version loaded; your draft was retained. Review it before saving.' : 'Edit and save this review.'}`;
      form.elements.state.focus();
    } catch (error) {
      if (sequence !== reviewLoad || selectedToken !== token || !dialog.open || error.name === 'AbortError') return;
      reviewStatus.textContent = `Review could not load: ${error.message}`;
      reviewRetry.hidden = false;
      enableReview(false);
    }
  }
  document.addEventListener('click', event => {
    const button = event.target.closest('.ct-review[data-token]');
    if (button && !button.disabled) loadReview(button.dataset.token, button);
  });
  reviewRetry?.addEventListener('click', () => loadReview(selectedToken, null, preserveReviewDraft));
  reviewClose?.addEventListener('click', () => { if (!reviewBusy) dialog.close(); });
  dialog?.addEventListener('cancel', event => { if (reviewBusy) event.preventDefault(); });
  dialog?.addEventListener('close', () => {
    reviewLoad++;
    reviewAbort?.abort();
    selectedToken = '';
    preserveReviewDraft = false;
    enableReview(false);
    reviewFocus?.focus({preventScroll: true});
    reviewFocus = null;
  });
  form?.addEventListener('submit', async event => {
    event.preventDefault();
    if (!reviewReady || reviewBusy || !selectedToken) return;
    reviewBusy = true;
    reviewSave.disabled = true;
    reviewClose.disabled = true;
    reviewStatus.textContent = `Saving review for ${selectedToken}…`;
    try {
      const row = await request('/annotation/' + encodeURIComponent(selectedToken), {
        method: 'POST', headers: writeHeaders,
        body: JSON.stringify({state:form.elements.state.value,note:form.elements.note.value,
          tags:form.elements.tags.value.split(',').map(x => x.trim()).filter(Boolean),expected_version:version,
          expected_artifact_id:reviewedArtifactId})
      });
      version = row.version;
      const savedToken = selectedToken;
      dialog.close();
      reloadWithNotice('Review saved. The whole-batch preview has been refreshed.', false,
        savedToken, 'ct-notes-heading');
    } catch (error) {
      reviewStatus.textContent = `${error.message} Your entered note and tags are still here.${error.status === 409 ? ' Refresh the review version before saving.' : ''}`;
      if (error.status === 409) {
        preserveReviewDraft = true;
        reviewRetry.hidden = false;
      }
    } finally {
      reviewBusy = false;
      reviewClose.disabled = false;
      reviewSave.disabled = !reviewReady;
    }
  });
  function reloadWithNotice(message, error = false, token = '', focusId = 'ct-shortlist-heading') {
    try { sessionStorage.setItem('ct-notes-notice', JSON.stringify({message, error, token, focusId})); }
    catch { notify(message, error); }
    location.reload();
  }
  const compareTable = document.querySelector('.ct-result-table');
  if (compareTable) {
    const storageKey = 'hades:research:crash-twap:comparison';
    const compareButton = document.getElementById('ct-compare-selected');
    const compareMessage = document.getElementById('ct-compare-message');
    let selectedKeys = [];
    try {
      const saved = JSON.parse(localStorage.getItem(storageKey) || '[]');
      if (Array.isArray(saved)) {
        selectedKeys = [...new Set(saved.filter(key => typeof key === 'string' && key))].slice(0, 6);
      }
    } catch { /* Selection still works on this page when storage is unavailable. */ }
    function syncSelection() {
      for (const row of compareTable.querySelectorAll('.selectable-result')) {
        const selected = selectedKeys.includes(row.dataset.key);
        row.classList.toggle('selected', selected);
        row.setAttribute('aria-selected', String(selected));
        row.setAttribute('aria-label', `${selected ? 'Deselect' : 'Select'} ${row.dataset.key} for comparison`);
      }
      const count = document.querySelector('.ct-result-selection .selected-count');
      if (count) count.textContent = selectedKeys.length;
      if (compareButton) compareButton.disabled = !selectedKeys.length;
    }
    function toggleSelection(row) {
      const key = row.dataset.key;
      const index = selectedKeys.indexOf(key);
      if (index >= 0) selectedKeys.splice(index, 1);
      else {
        if (selectedKeys.length >= 6) {
          compareMessage.textContent = 'Compare at most six parameter sets.';
          compareMessage.hidden = false;
          return;
        }
        selectedKeys.push(key);
      }
      compareMessage.hidden = true;
      try { localStorage.setItem(storageKey, JSON.stringify(selectedKeys)); }
      catch { /* Keep the current-page selection in memory. */ }
      syncSelection();
    }
    compareTable.addEventListener('click', event => {
      const row = event.target.closest('.selectable-result');
      if (!row || event.target.closest('a,button,input,select,textarea,label,summary,[contenteditable]')) return;
      toggleSelection(row);
    });
    compareTable.addEventListener('keydown', event => {
      if (!event.target.matches('.selectable-result') || !['Enter', ' '].includes(event.key)) return;
      event.preventDefault();
      toggleSelection(event.target);
    });
    compareButton?.addEventListener('click', () => {
      if (!selectedKeys.length) return;
      const query = new URLSearchParams();
      selectedKeys.forEach(key => query.append('key', key));
      location.href = `${compareButton.dataset.compareUrl}?${query}`;
    });
    syncSelection();
  }
  document.getElementById('ct-save-comparison')?.addEventListener('submit', async event => {
    event.preventDefault();
    const tokens = new URLSearchParams(location.search).getAll('key');
    if (!tokens.length || tokens.length > 6) return;
    const name = event.currentTarget.elements.name.value.trim();
    if (!name) return;
    try {
      await request('/comparison', {method:'POST',headers:{'content-type':'application/json','origin':location.origin,'x-csrf-token':csrf},
        body:JSON.stringify({comparison_id:crypto.randomUUID(),name,parameter_keys:tokens,expected_version:0,
          expected_artifact_id:document.body.dataset.artifactId})});
      location.reload();
    } catch (error) { alert(error.message); }
  });
  if (document.body.dataset.view === 'notes') {
    const batchButton = document.getElementById('ct-publish-batch');
    const batchDialog = document.getElementById('ct-batch-dialog');
    const missingButton = document.getElementById('ct-mark-missing');
    const missingDialog = document.getElementById('ct-missing-dialog');
    const deactivateButton = document.getElementById('ct-deactivate');
    const deactivateDialog = document.getElementById('ct-deactivate-dialog');
    const focusAfter = new Map();
    let actionBusy = false;
    let batchConfirmation = null;
    let missingSnapshot = null;
    try {
      const flash = JSON.parse(sessionStorage.getItem('ct-notes-notice') || 'null');
      sessionStorage.removeItem('ct-notes-notice');
      if (flash) {
        notify(flash.message, flash.error);
        queueMicrotask(() => {
          const button = [...document.querySelectorAll('.ct-review[data-token]')]
            .find(item => item.dataset.token === flash.token && !item.disabled);
          (button || document.getElementById(flash.focusId || 'ct-shortlist-heading'))
            ?.focus({preventScroll: true});
        });
      }
    } catch { /* A missing session store does not block review. */ }
    function openDialog(target, trigger) {
      focusAfter.set(target, trigger);
      target.showModal();
      target.querySelector('.ct-dialog-cancel').focus();
    }
    for (const target of [batchDialog, missingDialog, deactivateDialog]) {
      target.addEventListener('cancel', event => { if (actionBusy) event.preventDefault(); });
      target.addEventListener('close', () => {
        focusAfter.get(target)?.focus({preventScroll: true});
        focusAfter.delete(target);
        if (target === batchDialog) batchConfirmation = null;
        if (target === missingDialog) missingSnapshot = null;
      });
    }
    document.querySelectorAll('.ct-dialog-cancel').forEach(button =>
      button.addEventListener('click', () => { if (!actionBusy) button.closest('dialog').close(); }));
    document.querySelectorAll('.ct-dialog-refresh').forEach(button =>
      button.addEventListener('click', () => { if (!actionBusy) reloadWithNotice('Batch preview refreshed. Review the displayed settings before confirming.'); }));
    document.getElementById('ct-refresh-batch')?.addEventListener('click', () =>
      reloadWithNotice('Batch preview refreshed. Review the displayed settings before confirming.'));
    batchButton?.addEventListener('click', () => {
      if (actionBusy || batchButton.disabled) return;
      batchConfirmation = {batch_id: batchButton.dataset.batchId,
        expected_pointer: batchButton.dataset.pointer};
      document.getElementById('ct-batch-description').textContent =
        `Review all ${batchButton.dataset.count} saved Shortlisted Crash TWAP parameters across every page and ${batchButton.dataset.replacing === 'true' ? 'replace the active snapshot' : 'publish the first active snapshot'}? The source below is the one displayed in the current preview.`;
      const facts = {
        'ct-confirm-count': `${batchButton.dataset.count} parameters`,
        'ct-confirm-diff': `${batchButton.dataset.added} added · ${batchButton.dataset.removed} removed · ${batchButton.dataset.retained} retained`,
        'ct-confirm-source-id': batchButton.dataset.sourceId,
        'ct-confirm-source-path': batchButton.dataset.sourcePath,
        'ct-confirm-generation': batchButton.dataset.sourceGeneration,
        'ct-confirm-sha': batchButton.dataset.sourceSha,
        'ct-confirm-batch-id': batchConfirmation.batch_id,
        'ct-confirm-pointer': batchConfirmation.expected_pointer
      };
      for (const [id, value] of Object.entries(facts)) document.getElementById(id).textContent = value;
      document.getElementById('ct-batch-error').hidden = true;
      batchDialog.querySelector('[type="submit"]').disabled = false;
      openDialog(batchDialog, batchButton);
    });
    document.getElementById('ct-batch-form')?.addEventListener('submit', async event => {
      event.preventDefault();
      if (actionBusy || !batchConfirmation) return;
      actionBusy = true;
      const frozen = {...batchConfirmation};
      batchConfirmation = null; // One POST per explicit confirmation.
      const submit = event.currentTarget.querySelector('[type="submit"]');
      submit.disabled = true;
      notify('Validating and publishing the displayed Crash TWAP batch…');
      try {
        const result = await request('/shortlists/batch/publish', {
          method: 'POST', headers: writeHeaders, body: JSON.stringify(frozen),
          signal: AbortSignal.timeout(120000)
        });
        reloadWithNotice(result.message || 'Crash TWAP snapshot published.');
      } catch (error) {
        if (error.status === 409) {
          reloadWithNotice('The batch, source, or active pointer changed. Review a fresh preview and confirm again.', true);
        } else {
          batchButton.disabled = true;
          const target = document.getElementById('ct-batch-error');
          target.textContent = `${error.message} No automatic retry was made. Refresh the preview before confirming again.`;
          target.hidden = false;
          notify('Publication could not be confirmed. Refresh the preview before trying again.', true);
        }
      } finally { actionBusy = false; }
    });
    missingButton?.addEventListener('click', () => {
      if (actionBusy || missingButton.disabled) return;
      missingSnapshot = missingButton.dataset.snapshotId;
      document.getElementById('ct-missing-description').textContent =
        `Move all ${missingButton.textContent.match(/\((\d+)\)/)?.[1] || 'verified'} missing saved parameters across every review state and page?`;
      document.getElementById('ct-missing-error').hidden = true;
      missingDialog.querySelector('[type="submit"]').disabled = false;
      openDialog(missingDialog, missingButton);
    });
    document.getElementById('ct-missing-form')?.addEventListener('submit', async event => {
      event.preventDefault();
      if (actionBusy || !missingSnapshot) return;
      actionBusy = true;
      const snapshot = missingSnapshot;
      missingSnapshot = null;
      event.currentTarget.querySelector('[type="submit"]').disabled = true;
      notify('Checking all saved Crash TWAP notes and applying verified missing cleanup…');
      try {
        const result = await request('/annotations/mark-missing', {
          method: 'POST', headers: writeHeaders, body: JSON.stringify({snapshot_id: snapshot}),
          signal: AbortSignal.timeout(60000)
        });
        reloadWithNotice(result.message || 'Missing notes updated.', false, '', 'ct-missing-heading');
      } catch (error) {
        if (error.status === 409) reloadWithNotice('Saved notes or the artifact changed. Review a fresh missing-parameter preview.', true, '', 'ct-missing-heading');
        else {
          missingButton.disabled = true;
          const target = document.getElementById('ct-missing-error');
          target.textContent = `${error.message} Refresh the preview before another confirmation.`;
          target.hidden = false;
          notify('Missing-parameter cleanup failed; no automatic retry was made.', true);
        }
      } finally { actionBusy = false; }
    });
    deactivateButton?.addEventListener('click', () => {
      if (!actionBusy) {
        document.getElementById('ct-deactivate-error').hidden = true;
        deactivateDialog.querySelector('[type="submit"]').disabled = false;
        openDialog(deactivateDialog, deactivateButton);
      }
    });
    document.getElementById('ct-deactivate-form')?.addEventListener('submit', async event => {
      event.preventDefault();
      if (actionBusy) return;
      actionBusy = true;
      event.currentTarget.querySelector('[type="submit"]').disabled = true;
      notify('Deactivating the active Crash TWAP shortlist…');
      try {
        const result = await request('/shortlists/deactivate', {
          method: 'POST', headers: writeHeaders, body: '{}', signal: AbortSignal.timeout(15000)
        });
        reloadWithNotice(result.message || 'Crash TWAP shortlist deactivated.');
      } catch (error) {
        deactivateButton.disabled = true;
        const target = document.getElementById('ct-deactivate-error');
        target.textContent = `${error.message} Refresh status before another attempt.`;
        target.hidden = false;
        notify('Deactivation could not be confirmed. Refresh status before trying again.', true);
      } finally { actionBusy = false; }
    });
  }
  const chartButton = document.getElementById('ct-load-chart');
  chartButton?.addEventListener('click', async () => {
    const message = document.getElementById('ct-chart-message');
    const symbol = document.getElementById('ct-chart-symbol').value;
    const start = Math.floor(Date.parse(chartButton.dataset.start + 'T00:00:00Z') / 1000) - 7*86400;
    const end = Math.floor(Date.parse(chartButton.dataset.end + 'T00:00:00Z') / 1000) + 86400;
    const params = new URLSearchParams({artifact_id:document.body.dataset.artifactId,event:chartButton.dataset.event,symbol,start,end,trade:chartButton.dataset.trade || ''});
    message.textContent = 'Loading local daily candles…';
    try {
      const payload = await request('/trade-viewer/' + encodeURIComponent(chartButton.dataset.token) + '/candles?' + params);
      if (payload.artifact_id !== document.body.dataset.artifactId) throw new Error('Artifact changed. Reload.');
      const container = document.getElementById('ct-chart');
      chartResizeObserver?.disconnect();
      stopChartTheme?.();
      chartInstance?.remove();
      container.replaceChildren();
      if (!window.LightweightCharts) throw new Error('Local chart library unavailable. Stored evidence remains below.');
      const chart = LightweightCharts.createChart(container,{width:container.clientWidth,height:350,
        ...HadesCharts.options('crash'),timeScale:{timeVisible:false}});
      chartInstance = chart;
      chartResizeObserver = new ResizeObserver(() => {
        if (container.clientWidth > 0) chart.applyOptions({width:container.clientWidth});
      });
      chartResizeObserver.observe(container);
      const series = chart.addCandlestickSeries ? chart.addCandlestickSeries() : chart.addSeries(LightweightCharts.CandlestickSeries);
      series.setData(payload.candles.map(c => ({time:new Date(c.time*1000).toISOString().slice(0,10),open:c.open,high:c.high,low:c.low,close:c.close})));
      const markerList = document.getElementById('ct-chart-markers');
      markerList.replaceChildren();
      for (const marker of payload.markers) {
        const item = document.createElement('li');
        item.textContent = `${marker.day}: ${marker.label}`;
        markerList.append(item);
      }
      let markerLayer = null;
      function updateMarkers() {
        if (!LightweightCharts.createSeriesMarkers) return;
        const colors = {crash:HadesCharts.color('chart-crash'),low:HadesCharts.color('chart-low'),retest:HadesCharts.color('chart-retest'),signal:HadesCharts.color('chart-signal'),activation:HadesCharts.color('chart-activation'),fill:HadesCharts.color('chart-fill'),expected:HadesCharts.color('chart-expected'),exit:HadesCharts.color('chart-exit')};
        const markers = payload.markers.filter(m => payload.candles.some(c => new Date(c.time*1000).toISOString().slice(0,10)===m.day))
          .sort((a,b) => a.day.localeCompare(b.day)).map(m => ({time:m.day,position:['low','retest','fill','exit'].includes(m.kind)?'belowBar':'aboveBar',color:colors[m.kind] || HadesCharts.color('on-strong'),shape:'circle',text:m.kind==='fill'?`S${m.label.split(' ').at(-1)}`:m.kind.slice(0,4)}));
        if (markerLayer) markerLayer.setMarkers(markers);
        else markerLayer = LightweightCharts.createSeriesMarkers(series, markers);
      }
      stopChartTheme = HadesCharts.follow(chart, 'crash', () => {series.applyOptions(HadesCharts.candles('crash')); updateMarkers();});
      chart.timeScale().fitContent();
      message.textContent = `${symbol}: ${payload.candles.length} ${payload.actual_timeframe} candles from current local store. ${payload.snapshot_match==='known_mismatch' ? payload.snapshot_differences.join('; ') : 'Research snapshot match unverified'}; cutoff ${payload.research_cutoff}.`;
    } catch (error) {message.textContent = error.message + ' Exact stored evidence remains below.';}
  });
})();
