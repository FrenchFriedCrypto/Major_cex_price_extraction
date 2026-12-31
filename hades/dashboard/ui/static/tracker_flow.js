'use strict';

const trackDialog = document.querySelector('#track-preview-dialog');
const trackContent = document.querySelector('#track-preview-content');
const trackFeedback = document.querySelector('#track-preview-feedback');
const trackForm = document.querySelector('#track-preview-form');
const trackSave = document.querySelector('#track-preview-save');
const trackSuccess = document.querySelector('#track-preview-success');
const trackCsrf = document.querySelector('meta[name="csrf-token"]').content;
let trackSource = null;
let trackPreview = null;

function trackMessage(message, error = false) {
  trackFeedback.textContent = message;
  trackFeedback.classList.toggle('error', error);
}

function trackElement(tag, text, className) {
  const element = document.createElement(tag);
  if (text !== undefined) element.textContent = String(text);
  if (className) element.className = className;
  return element;
}

function trackFact(parent, label, value) {
  const item = trackElement('div');
  item.append(trackElement('span', label), trackElement('strong', value ?? 'Unavailable'));
  parent.append(item);
}

function trackJsonDetails(parent, label, value, open = false) {
  const details = trackElement('details');
  details.open = open;
  details.append(trackElement('summary', label), trackElement('pre', JSON.stringify(value, null, 2)));
  parent.append(details);
}

function renderTrackPreview(preview, preserveInputs = false) {
  const oldTitle = preserveInputs ? trackForm.elements.title.value : '';
  const oldNotes = preserveInputs ? trackForm.elements.notes.value : '';
  trackPreview = preview;
  trackContent.replaceChildren();
  const facts = trackElement('div', undefined, 'track-preview-facts');
  trackFact(facts, 'Source', `${preview.source.application_name} · ${preview.source.market_symbol} · ${preview.source.market_type}`);
  trackFact(facts, 'Stored state', `${preview.result.state} · ${preview.result.reason_code}`);
  trackFact(facts, 'Job / run', `${preview.source.job_id} / ${preview.source.run_id}`);
  trackFact(facts, 'Shortlist / methodology', `${preview.source.shortlist_version} / ${preview.source.methodology_version}`);
  if (preview.source.event_id) trackFact(facts, 'Selected event', preview.source.event_id);
  trackFact(facts, 'Notional per scheduled buy of each instrument', preview.configuration ?
    `${preview.configuration.buy_notional} ${preview.configuration.currency}` : 'Unconfigured');
  trackFact(facts, 'Scheduled buys / recommended total', `${preview.scheduled_buy_count} / ${preview.recommended_total ?? 'Not applicable'} ${preview.configuration?.currency ?? ''}`);
  const metric = preview.historical.metric;
  trackFact(facts, `Published research · ${preview.historical.provenance.statistical_unit}`,
    metric.availability === 'available' ?
      `${metric.completed_count} completed · median ${metric.median_return_pct ?? 'Unavailable'}% · average ${metric.average_return_pct ?? 'Unavailable'}% · worst ${metric.minimum_return_pct ?? 'Unavailable'}%` :
      `Unavailable · ${metric.error || metric.availability}`);
  trackContent.append(facts);
  trackJsonDetails(trackContent, 'Exact parameter settings', preview.parameter, true);
  trackContent.append(trackElement('h3', `Suggested instruments · ${preview.instruments.length}`));
  if (!preview.instruments.length) trackContent.append(trackElement('p', 'No suggested buys or purchase plan for this reference result.'));
  for (const instrument of preview.instruments) {
    const item = trackElement('div', undefined, 'track-preview-instrument');
    item.append(trackElement('strong', `${instrument.symbol} · ${instrument.market_type} · ${instrument.stage}`));
    item.append(trackElement('p', `Scheduled buys: ${instrument.scheduled_buy_dates.length} · recommended total: ${instrument.recommended_buy_total ?? 'Unavailable'} ${instrument.quote_currency}`));
    item.append(trackElement('p', `Schedule: ${instrument.scheduled_buy_dates.map(day => day ?? 'Date unspecified').join(', ')}`));
    trackContent.append(item);
  }
  if (preview.steps.length) {
    const schedule = trackElement('details');
    schedule.append(trackElement('summary', `Initial buy and review steps · ${preview.steps.length}`));
    const steps = trackElement('ol');
    for (const step of preview.steps) {
      steps.append(trackElement('li', `${step.type.toUpperCase()} · ${step.instruction} · ${step.due_date ?? 'Date unspecified'}${step.due_time ? ` ${step.due_time}` : ''}${step.recommended_notional ? ` · ${step.recommended_notional} ${step.currency}` : ''}`));
    }
    schedule.append(steps);
    trackContent.append(schedule);
  }
  trackJsonDetails(trackContent, 'Original result and evidence', preview.result);
  if (preview.event) trackJsonDetails(trackContent, 'Complete selected event', preview.event);
  trackJsonDetails(trackContent, 'Historical dataset and metric provenance', preview.historical.provenance);
  if (preview.sizing_status !== 'ready') {
    const warning = trackElement('p', 'Configure a positive buy notional before saving these recommended purchase steps.');
    const link = trackElement('a', 'Open Tracker Configuration →');
    link.href = '/live/track/configuration';
    warning.append(' ', link);
    trackContent.append(warning);
  }
  trackForm.hidden = false;
  trackForm.elements.title.value = oldTitle;
  trackForm.elements.title.placeholder = preview.default_title;
  trackForm.elements.notes.value = oldNotes;
  trackSave.disabled = preview.sizing_status !== 'ready';
}

async function trackPost(url, body) {
  const response = await fetch(url, {method: 'POST',
    headers: {'Content-Type': 'application/json', 'X-CSRF-Token': trackCsrf},
    body: JSON.stringify(body), signal: AbortSignal.timeout(20000)});
  const data = await response.json();
  return {response, data};
}

document.addEventListener('click', async event => {
  const button = event.target.closest('.track-button');
  if (!button) return;
  try {
    trackSource = {app_id: button.dataset.trackApp, job_id: button.dataset.trackJob,
      parameter: JSON.parse(button.dataset.trackIdentity), event_id: button.dataset.trackEvent || null};
  } catch {
    return;
  }
  trackPreview = null;
  trackForm.hidden = true;
  trackSuccess.hidden = true;
  trackSuccess.replaceChildren();
  trackContent.replaceChildren();
  trackContent.setAttribute('aria-busy', 'true');
  trackMessage('Loading the exact stored snapshot…');
  trackDialog.showModal();
  try {
    const {response, data} = await trackPost('/api/live/track/preview', trackSource);
    if (!response.ok) throw new Error(data.error || data.detail || 'Preview unavailable.');
    renderTrackPreview(data);
    trackMessage('Review the source, membership, and amounts before saving.');
    trackForm.elements.title.focus();
  } catch (error) {
    trackMessage(error.message || 'Preview unavailable.', true);
  } finally {
    trackContent.setAttribute('aria-busy', 'false');
  }
});

document.querySelector('#track-preview-close').addEventListener('click', () => trackDialog.close());

trackForm.addEventListener('submit', async event => {
  event.preventDefault();
  if (!trackPreview || trackSave.disabled) return;
  trackSave.disabled = true;
  trackForm.setAttribute('aria-busy', 'true');
  trackMessage('Saving one independent tracked record…');
  try {
    const {response, data} = await trackPost('/api/live/track/records', {
      ...trackSource,
      configuration_version: trackPreview.configuration?.version ?? 0,
      preview_digest: trackPreview.preview_digest,
      title: trackForm.elements.title.value,
      notes: trackForm.elements.notes.value,
    });
    if (response.status === 409 && data.preview) {
      renderTrackPreview(data.preview, true);
      trackMessage(`${data.error} The amounts above are refreshed. Save again only after reviewing them.`, true);
      return;
    }
    if (!response.ok) {
      if (response.status >= 500) throw new Error('Save outcome is unknown. Check Tracked Records before deciding whether to submit again.');
      trackSave.disabled = false;
      trackMessage(data.error || data.detail || 'Could not save the tracked record.', true);
      return;
    }
    trackForm.hidden = true;
    trackSuccess.replaceChildren(trackElement('strong', 'Tracked record saved. '));
    const link = trackElement('a', 'View the saved record →');
    link.href = data.href;
    trackSuccess.append(link);
    trackSuccess.hidden = false;
    trackMessage('A new independent record was created.');
  } catch {
    trackMessage('Save outcome is unknown. Check Tracked Records before deciding whether to submit again.', true);
    const link = trackElement('a', 'Open Tracked Records →');
    link.href = '/live/track';
    trackFeedback.append(' ', link);
  } finally {
    trackForm.removeAttribute('aria-busy');
  }
});
