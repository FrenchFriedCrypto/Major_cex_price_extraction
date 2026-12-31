'use strict';
(() => {
  const root = '/api/research/low-volatility';
  const csrf = document.querySelector('meta[name="csrf-token"]')?.content || '';
  const message = document.getElementById('lv-message');
  const reviewDialog = document.getElementById('lv-review-dialog');
  const reviewForm = document.getElementById('lv-review-form');
  const comparisonDialog = document.getElementById('lv-comparison-dialog');
  const comparisonForm = document.getElementById('lv-comparison-form');
  let currentKey = '', currentVersion = 0, lastTrigger = null, reviewRequest = 0;

  function notify(value, error = false) {
    if (!message) return;
    message.textContent = value;
    message.hidden = false;
    message.classList.toggle('error', error);
    message.setAttribute('role', error ? 'alert' : 'status');
  }
  async function json(url, options = {}) {
    const response = await fetch(url, {credentials: 'same-origin', ...options});
    let body;
    try { body = await response.json(); }
    catch { throw new Error(`Server returned ${response.status} without valid JSON.`); }
    if (!response.ok) {
      const error = new Error(body.detail || body.error || `Request failed (${response.status}).`);
      error.status = response.status;
      throw error;
    }
    return body;
  }
  for (const dialog of [reviewDialog, comparisonDialog]) dialog?.addEventListener('close', () => lastTrigger?.focus());

  document.querySelectorAll('.lv-review').forEach(button => button.addEventListener('click', async () => {
    const key = button.dataset.key;
    const request = ++reviewRequest;
    lastTrigger = button;
    button.disabled = true;
    try {
      const item = await json(`${root}/annotation/${encodeURIComponent(key)}`);
      if (request !== reviewRequest) return;
      currentKey = key;
      currentVersion = item.version || 0;
      document.getElementById('lv-review-key').textContent = currentKey;
      document.getElementById('lv-review-artifact').textContent = `Artifact context: ${(item.artifact_status || 'unavailable').replaceAll('_', ' ')}`;
      reviewForm.elements.state.value = item.state || 'candidate';
      reviewForm.elements.tags.value = (item.tags || []).join(', ');
      reviewForm.elements.note.value = item.note || '';
      reviewDialog.showModal();
      reviewForm.elements.state.focus();
    } catch (error) { if (request === reviewRequest) notify(error.message, true); }
    finally { button.disabled = false; }
  }));
  document.querySelector('.lv-close')?.addEventListener('click', () => reviewDialog.close());
  reviewForm?.addEventListener('submit', async event => {
    event.preventDefault();
    const submit = reviewForm.querySelector('[type="submit"]');
    submit.disabled = true;
    try {
      await json(`${root}/annotation/${encodeURIComponent(currentKey)}`, {
        method: 'POST', headers: {'Content-Type': 'application/json', 'X-CSRF-Token': csrf},
        body: JSON.stringify({state: reviewForm.elements.state.value, note: reviewForm.elements.note.value,
          tags: reviewForm.elements.tags.value.split(',').map(value => value.trim()).filter(Boolean),
          expected_version: currentVersion})});
      reviewDialog.close();
      location.reload();
    } catch (error) {
      notify(error.status === 409 ? 'Review changed in another session. Close and reopen this dialog, then retry.' : error.message, true);
      reviewForm.elements.state.focus();
    } finally { submit.disabled = false; }
  });

  function selectedTokens(values) { return [...new Set(values.map(value => value.trim()).filter(Boolean))]; }
  function compare(values) {
    const keys = selectedTokens(values);
    if (!keys.length || keys.length > 6) { notify('Choose one to six different exact identities.', true); return; }
    location.href = `/research/low-volatility/compare?${keys.map(key => `key=${encodeURIComponent(key)}`).join('&')}`;
  }
  document.getElementById('compare-selected')?.addEventListener('click', () => compare(
    [...document.querySelectorAll('.lv-compare:checked')].map(input => input.value)));
  document.getElementById('compare-form')?.addEventListener('submit', event => {
    event.preventDefault();
    compare(event.currentTarget.elements.tokens.value.split(/\s+/));
  });
  document.getElementById('save-comparison')?.addEventListener('click', event => {
    lastTrigger = event.currentTarget;
    comparisonForm.reset();
    comparisonDialog.showModal();
    comparisonForm.elements.name.focus();
  });
  document.querySelector('.lv-comparison-close')?.addEventListener('click', () => comparisonDialog.close());
  comparisonForm?.addEventListener('submit', async event => {
    event.preventDefault();
    const keys = selectedTokens(new URLSearchParams(location.search).getAll('key'));
    const submit = comparisonForm.querySelector('[type="submit"]');
    if (!keys.length || keys.length > 6) { notify('Choose one to six exact identities.', true); return; }
    submit.disabled = true;
    try {
      await json(`${root}/comparison`, {method: 'POST',
        headers: {'Content-Type': 'application/json', 'X-CSRF-Token': csrf},
        body: JSON.stringify({comparison_id: crypto.randomUUID(), name: comparisonForm.elements.name.value.trim(),
          parameter_keys: keys, expected_version: 0})});
      comparisonDialog.close();
      location.reload();
    } catch (error) { notify(error.message, true); comparisonForm.elements.name.focus(); }
    finally { submit.disabled = false; }
  });

  const feedbackKey = 'hades:low-volatility:' + document.body.dataset.mode + ':notes-feedback';
  const restored = sessionStorage.getItem(feedbackKey);
  if (restored) {
    sessionStorage.removeItem(feedbackKey);
    try {
      const feedback = JSON.parse(restored);
      notify(feedback.message, feedback.error);
      const target = document.querySelector(feedback.focus);
      (target && !target.disabled ? target : document.getElementById('lv-page-title'))
        ?.focus({preventScroll: true});
    } catch { /* A stale browser session must not interrupt review controls. */ }
  }
  const batchDialog = document.getElementById('lv-batch-dialog');
  const missingDialog = document.getElementById('lv-missing-dialog');
  const deactivateDialog = document.getElementById('lv-deactivate-dialog');
  const dialogTriggers = new Map();
  let mutationBusy = false;

  function openConfirmation(dialog, trigger) {
    if (mutationBusy || !dialog || trigger.disabled) return;
    dialogTriggers.set(dialog, trigger);
    dialog.showModal();
    dialog.querySelector('[autofocus]')?.focus();
  }
  for (const dialog of [batchDialog, missingDialog, deactivateDialog]) {
    dialog?.addEventListener('close', () => {
      const trigger = dialogTriggers.get(dialog);
      dialogTriggers.delete(dialog);
      if (trigger?.isConnected && !trigger.disabled) trigger.focus({preventScroll: true});
      else document.getElementById('lv-page-title')?.focus({preventScroll: true});
    });
  }
  document.getElementById('publish-batch')?.addEventListener('click', event => {
    const button = event.currentTarget;
    document.getElementById('lv-batch-description').textContent =
      'Review all ' + button.dataset.count + ' shortlisted parameters against the displayed research dataset and ' +
      (button.dataset.replacing === 'true' ? 'replace the active snapshot' : 'publish the first active snapshot') + '?';
    document.getElementById('lv-batch-provenance').textContent =
      'Batch fingerprint ' + button.dataset.batchId + '. Expected active pointer ' + button.dataset.pointer + '.';
    openConfirmation(batchDialog, button);
  });
  document.getElementById('lv-mark-missing')?.addEventListener('click', event => {
    const button = event.currentTarget;
    document.getElementById('lv-missing-description').textContent =
      'Move all ' + button.dataset.count + ' saved parameters missing from the validated current artifact to Candidate and add the Missing from current artifact tag? This checks every saved state and page.';
    openConfirmation(missingDialog, button);
  });
  document.getElementById('lv-deactivate-shortlist')?.addEventListener('click', event =>
    openConfirmation(deactivateDialog, event.currentTarget));
  document.querySelector('.lv-batch-close')?.addEventListener('click', () => batchDialog.close());
  document.querySelector('.lv-missing-close')?.addEventListener('click', () => missingDialog.close());
  document.querySelector('.lv-deactivate-close')?.addEventListener('click', () => deactivateDialog.close());

  function reloadWithFeedback(messageText, error, focus) {
    sessionStorage.setItem(feedbackKey, JSON.stringify({message: messageText, error, focus}));
    location.reload();
  }
  function busyControls() {
    mutationBusy = true;
    document.querySelectorAll('#publish-batch, #lv-mark-missing, #lv-deactivate-shortlist')
      .forEach(button => { button.disabled = true; button.setAttribute('aria-busy', 'true'); });
    document.querySelector('.lv-shortlist-snapshots')?.setAttribute('aria-busy', 'true');
  }
  async function postAction(path, payload, pendingMessage, kind) {
    if (mutationBusy) return;
    busyControls();
    notify(pendingMessage);
    try {
      const result = await json(root + path, {
        method: 'POST', headers: {'Content-Type': 'application/json', 'X-CSRF-Token': csrf},
        body: JSON.stringify(payload), signal: AbortSignal.timeout(120000)
      });
      reloadWithFeedback(result.message || 'Saved and confirmed by the server.', false,
        kind === 'publish' ? '.batch-live-link' : '#lv-page-title');
    } catch (error) {
      // A timed-out write may have committed. Read a fresh server preview before
      // any retry can be offered; the old fingerprint and pointer are never reused.
      try {
        const fresh = await json(root + '/shortlists/batch', {
          signal: AbortSignal.timeout(15000), cache: 'no-store'
        });
        if (kind === 'publish' && fresh.batch_id === payload.batch_id &&
            fresh.already_published && fresh.shortlist_status.active) {
          reloadWithFeedback('Publication is confirmed by the refreshed server batch. Run live evaluation separately.', false, '.batch-live-link');
        } else if (kind === 'deactivate' && !fresh.shortlist_status.active) {
          reloadWithFeedback('The server confirms that no shortlist is active. Saved history remains available.', false, '#lv-page-title');
        } else {
          reloadWithFeedback(error.message + ' The server batch and publication status have been refreshed. Review them before retrying.', true, '#publish-batch');
        }
      } catch {
        notify('The server could not confirm the result or reload batch status. Reload this page before retrying; this control remains disabled.', true);
        document.getElementById('lv-page-title')?.focus({preventScroll: true});
      }
    }
  }
  document.getElementById('lv-batch-form')?.addEventListener('submit', event => {
    event.preventDefault();
    if (mutationBusy) return;
    const button = document.getElementById('publish-batch');
    if (!button || button.disabled) return;
    const payload = {batch_id: button.dataset.batchId, expected_pointer: button.dataset.pointer};
    batchDialog.close();
    postAction('/shortlists/batch/publish', payload,
      'Validating the complete batch and saving its dataset and review receipt…', 'publish');
  });
  document.getElementById('lv-missing-form')?.addEventListener('submit', event => {
    event.preventDefault();
    if (mutationBusy) return;
    const button = document.getElementById('lv-mark-missing');
    if (!button || button.disabled) return;
    const payload = {snapshot_id: button.dataset.snapshotId};
    missingDialog.close();
    postAction('/annotations/mark-missing', payload,
      'Checking all saved parameters and updating missing reviews…', 'missing');
  });
  document.getElementById('lv-deactivate-form')?.addEventListener('submit', event => {
    event.preventDefault();
    if (mutationBusy) return;
    deactivateDialog.close();
    postAction('/shortlists/deactivate', {},
      'Clearing the active pointer while retaining version history…', 'deactivate');
  });
  document.querySelectorAll('.lv-export').forEach(link => {
    const query = new URLSearchParams(location.search);
    query.delete('page');
    query.set('format', link.dataset.format);
    link.href = `${root}/export/${link.dataset.kind}?${query}`;
  });

  async function renderDetailCharts() {
    const token = document.body.dataset.parameterToken;
    const status = document.getElementById('lv-chart-state');
    if (!token || !status) return;
    try {
      if (!window.LightweightCharts) throw new Error('The local chart library could not load.');
      const detail = await json(`${root}/detail/${encodeURIComponent(token)}`);
      const grouped = new Map();
      for (const event of detail.timeline || []) {
        if (!event.exit_date) continue;
        const day = event.exit_date.slice(0, 10);
        const group = grouped.get(day) || {date: day, returns: [], last: event};
        if (Number.isFinite(event.gross_return_pct)) group.returns.push(event.gross_return_pct);
        group.last = event;
        grouped.set(day, group);
      }
      const days = [...grouped.values()].sort((a, b) => a.date.localeCompare(b.date));
      const definitions = [
        ['lv-return-chart', 'canvas-return', group => group.returns.length ? group.returns.reduce((a,b) => a+b,0)/group.returns.length : null],
        ['lv-rolling-chart', 'canvas-rolling', group => group.last.rolling_mean_return_pct],
        ['lv-curve-chart', 'canvas-curve', group => group.last.hypothetical_compounded_return_pct],
        ['lv-drawdown-chart', 'canvas-drawdown', group => group.last.event_drawdown_pct]
      ];
      let rendered = 0;
      for (const [id, colorToken, pick] of definitions) {
        const container = document.getElementById(id);
        if (!container) continue;
        const points = days.map(group => ({time: group.date, value: pick(group)})).filter(point => Number.isFinite(point.value));
        if (!points.length) { container.textContent = 'No completed values available.'; continue; }
        const chart = LightweightCharts.createChart(container, {autoSize: true,
          ...HadesCharts.options('volatility'),
          localization: {locale: 'en-US'}});
        const series = chart.addSeries(LightweightCharts.LineSeries, {color: HadesCharts.color(colorToken), lineWidth: 2,
          priceFormat: {type: 'custom', formatter: value => `${value.toFixed(2)}%`, minMove: 0.01}});
        HadesCharts.follow(chart, 'volatility', () => series.applyOptions({color: HadesCharts.color(colorToken)}));
        series.setData(points);
        chart.timeScale().fitContent();
        rendered++;
      }
      status.textContent = rendered ? 'Charts loaded. If several events exit on one UTC day, the return point is their mean; other points use the last event of that day. The table preserves every event.' : 'No chartable completed outcomes. Event values remain in the table.';
    } catch (error) { status.textContent = `Charts unavailable: ${error.message} Event values remain in the table.`; }
  }
  renderDetailCharts();
})();
