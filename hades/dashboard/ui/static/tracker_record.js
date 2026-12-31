'use strict';

const trackerPage = document.querySelector('main[data-record-id]');
const trackerRecordId = trackerPage.dataset.recordId;
const trackerCsrf = document.querySelector('meta[name="csrf-token"]').content;
const trackerResumeKey = `hades:track:resume:${trackerRecordId}`;

try {
  const resumed = JSON.parse(sessionStorage.getItem(trackerResumeKey) || 'null');
  sessionStorage.removeItem(trackerResumeKey);
  if (resumed) {
    requestAnimationFrame(() => {
      window.scrollTo(0, resumed.scrollY);
      const feedback = document.querySelector('#tracker-page-feedback');
      feedback.textContent = resumed.message;
      feedback.hidden = false;
      feedback.focus();
    });
  }
} catch { sessionStorage.removeItem(trackerResumeKey); }

function field(form, name) { return form.elements.namedItem(name); }
function value(form, name) { return field(form, name)?.value ?? ''; }
function optional(value) { return value.trim() || null; }

function payload(form) {
  const kind = form.dataset.kind;
  const version = Number(trackerPage.dataset.editVersion);
  if (kind === 'event') {
    return {expected_version: version, title: value(form, 'title'), notes: value(form, 'notes')};
  }
  if (kind === 'step') {
    return {expected_version: version, type: value(form, 'type'),
      instrument_id: optional(value(form, 'instrument_id')),
      due_date: optional(value(form, 'due_date')), due_time: optional(value(form, 'due_time')),
      instruction: value(form, 'instruction'),
      recommended_notional: optional(value(form, 'recommended_notional')),
      status: value(form, 'status'), notes: value(form, 'notes')};
  }
  if (kind === 'actions') {
    const type = value(form, 'type');
    const entries = type === 'review' ? [{
      instrument_id: optional(value(form, 'review_instrument_id')),
      step_id: optional(value(form, 'review_step_id')), actual_notional: null,
    }] : [...form.querySelectorAll('.tracked-action-row')].map(row => ({
      instrument_id: row.dataset.instrumentId,
      step_id: optional(row.querySelector('[name="step_id"]').value),
      actual_notional: optional(row.querySelector('[name="actual_notional"]').value),
    }));
    return {expected_version: version, type, actual_local: value(form, 'actual_local'),
      remarks: value(form, 'remarks'), entries,
      mark_step_done: field(form, 'mark_step_done').checked};
  }
  return {expected_version: version, type: value(form, 'type'),
    instrument_id: optional(value(form, 'instrument_id')),
    step_id: optional(value(form, 'step_id')),
    actual_notional: optional(value(form, 'actual_notional')),
    actual_local: value(form, 'actual_local'), remarks: value(form, 'remarks'),
    mark_step_done: field(form, 'mark_step_done').checked};
}

function endpoint(form) {
  const base = `/api/live/track/${encodeURIComponent(trackerRecordId)}`;
  if (form.dataset.kind === 'event') return {url: base, method: 'PATCH'};
  if (form.dataset.kind === 'step') return form.dataset.stepId ?
    {url: `${base}/steps/${encodeURIComponent(form.dataset.stepId)}`, method: 'PATCH'} :
    {url: `${base}/steps`, method: 'POST'};
  if (form.dataset.kind === 'actions') return {url: `${base}/actions`, method: 'POST'};
  return {url: `${base}/actions/${encodeURIComponent(form.dataset.actionId)}`, method: 'PATCH'};
}

function feedback(form, message, error) {
  const element = form.querySelector('.tracker-form-feedback');
  element.textContent = message;
  element.classList.toggle('is-error', error);
  element.setAttribute('role', error ? 'alert' : 'status');
  if (error) { element.tabIndex = -1; element.focus(); }
}

document.querySelectorAll('.tracker-edit-form').forEach(form => {
  form.addEventListener('submit', async event => {
    event.preventDefault();
    if (!form.reportValidity()) return;
    const button = form.querySelector('button[type="submit"]');
    button.disabled = true;
    form.setAttribute('aria-busy', 'true');
    feedback(form, 'Saving…', false);
    const {url, method} = endpoint(form);
    try {
      const response = await fetch(url, {method,
        headers: {'Content-Type': 'application/json', 'X-CSRF-Token': trackerCsrf},
        body: JSON.stringify(payload(form)), signal: AbortSignal.timeout(20000)});
      const result = await response.json();
      if (!response.ok) {
        const message = typeof result.error === 'string' ? result.error :
          typeof result.detail === 'string' ? result.detail :
          Array.isArray(result.detail) ? result.detail[0]?.msg : null;
        feedback(form, message || `Save failed (${response.status}).`, true);
        return;
      }
      sessionStorage.setItem(trackerResumeKey, JSON.stringify({scrollY: window.scrollY,
        message: 'Saved. The record and derived amounts are updated.'}));
      location.reload();
    } catch {
      feedback(form, 'Save outcome is uncertain. Review this record before submitting again.', true);
    } finally {
      button.disabled = false;
      form.removeAttribute('aria-busy');
    }
  });
});

const batchForm = document.querySelector('[data-kind="actions"]');
const batchType = field(batchForm, 'type');
const reviewInstrument = field(batchForm, 'review_instrument_id');
function syncBatchForm() {
  const review = batchType.value === 'review';
  batchForm.querySelector('[data-financial-only]').hidden = review;
  batchForm.querySelector('[data-review-only]').hidden = !review;
  for (const select of batchForm.querySelectorAll('.tracked-action-row [name="step_id"]')) {
    for (const option of select.options) {
      option.hidden = !!option.value && option.dataset.stepType !== batchType.value;
      option.disabled = option.hidden;
    }
    if (select.selectedOptions[0]?.disabled) select.value = '';
  }
  const reviewStep = field(batchForm, 'review_step_id');
  for (const option of reviewStep.options) {
    option.hidden = !!option.value && option.dataset.instrumentId !== reviewInstrument.value;
    option.disabled = option.hidden;
  }
  if (reviewStep.selectedOptions[0]?.disabled) reviewStep.value = '';
}
batchType.addEventListener('change', syncBatchForm);
reviewInstrument.addEventListener('change', syncBatchForm);
syncBatchForm();
