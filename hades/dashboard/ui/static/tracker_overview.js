'use strict';

const trackCsrf = document.querySelector('meta[name="csrf-token"]').content;
const overviewResumeKey = 'hades:track:overview:resume';
try {
  const previous = JSON.parse(sessionStorage.getItem(overviewResumeKey) || 'null');
  sessionStorage.removeItem(overviewResumeKey);
  if (previous) requestAnimationFrame(() => {
    window.scrollTo(0, previous.scrollY);
    const feedback = document.querySelector('#track-overview-feedback');
    feedback.textContent = previous.message;
    feedback.hidden = false;
    const card = document.querySelector(`[data-record-id="${CSS.escape(previous.recordId)}"]`);
    const target = card?.querySelector('.track-status-button') || document.querySelector('main h1');
    target?.focus();
  });
} catch { sessionStorage.removeItem(overviewResumeKey); }

document.querySelector('.track-card-list')?.addEventListener('click', async event => {
  const button = event.target.closest('.track-status-button');
  if (!button || button.disabled) return;
  const card = button.closest('.track-card');
  const feedback = card.querySelector('.track-status-feedback');
  button.disabled = true;
  feedback.textContent = button.dataset.status === 'completed' ? 'Marking completed…' : 'Reopening…';
  try {
    const response = await fetch(`/api/live/track/${encodeURIComponent(card.dataset.recordId)}/status`, {
      method: 'PATCH', credentials: 'same-origin',
      headers: {'Content-Type': 'application/json', 'X-CSRF-Token': trackCsrf},
      body: JSON.stringify({expected_version: Number(card.dataset.editVersion), status: button.dataset.status}),
    });
    const result = await response.json();
    if (!response.ok) throw new Error(result.error || 'Unable to change this record. Reload and try again.');
    sessionStorage.setItem(overviewResumeKey, JSON.stringify({scrollY: window.scrollY,
      recordId: card.dataset.recordId,
      message: button.dataset.status === 'completed' ?
        'Event marked completed. Find it under Completed or All.' :
        'Event reopened. Find it under Active or All.'}));
    window.location.reload();
  } catch (error) {
    feedback.textContent = error.message || 'The request outcome is uncertain. Reload before retrying.';
    feedback.classList.add('is-error');
    button.disabled = false;
    button.focus();
  }
});
