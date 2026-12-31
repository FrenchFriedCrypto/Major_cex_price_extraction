'use strict';

const trackerCsrf = document.querySelector('meta[name="csrf-token"]').content;
const trackerTimeFormat = new Intl.DateTimeFormat('en-GB', {
  timeZone: 'Asia/Kuala_Lumpur', day: '2-digit', month: 'short', year: 'numeric',
  hour: '2-digit', minute: '2-digit', second: '2-digit', hour12: false,
});

function formatTrackerTime(time) {
  const date = new Date(time.dateTime);
  if (!Number.isNaN(date.valueOf())) {
    time.textContent = trackerTimeFormat.format(date);
    time.title = `${time.dateTime} · displayed in Asia/Kuala_Lumpur`;
  }
}

document.querySelectorAll('.tracker-setting time').forEach(formatTrackerTime);

for (const form of document.querySelectorAll('.tracker-setting')) {
  const input = form.elements.buy_notional;
  const button = form.querySelector('button[type="submit"]');
  const feedback = form.querySelector('.tracker-feedback');

  function showFeedback(message, isError) {
    feedback.textContent = message;
    feedback.classList.toggle('is-error', isError);
    input.setAttribute('aria-invalid', String(isError));
  }

  input.addEventListener('input', () => showFeedback('', false));
  form.addEventListener('submit', async event => {
    event.preventDefault();
    const amount = input.value.trim();
    if (!amount) {
      showFeedback('Enter a positive, finite decimal amount in USDT.', true);
      input.focus();
      return;
    }
    button.disabled = true;
    form.setAttribute('aria-busy', 'true');
    showFeedback('Saving…', false);
    try {
      const response = await fetch(`/api/live/track/configuration/${encodeURIComponent(form.dataset.applicationId)}`, {
        method: 'POST',
        headers: {'Content-Type': 'application/json', 'X-CSRF-Token': trackerCsrf},
        body: JSON.stringify({buy_notional: amount, expected_version: Number(form.dataset.version)}),
        signal: AbortSignal.timeout(15000),
      });
      const result = await response.json();
      if (!response.ok) {
        const detail = typeof result.error === 'string' ? result.error :
          typeof result.detail === 'string' ? result.detail : 'Could not save this amount.';
        throw new Error(detail);
      }
      form.dataset.version = String(result.version);
      input.value = result.buy_notional;
      const updated = form.querySelector('.tracker-updated-value');
      updated.replaceChildren();
      const time = document.createElement('time');
      time.dateTime = result.updated_at;
      updated.append(time);
      formatTrackerTime(time);
      showFeedback('Saved.', false);
    } catch (error) {
      showFeedback(error.message || 'Could not save this amount.', true);
    } finally {
      button.disabled = false;
      form.removeAttribute('aria-busy');
    }
  });
}
