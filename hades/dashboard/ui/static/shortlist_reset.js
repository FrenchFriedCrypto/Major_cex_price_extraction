/* Shared confirmation for app-scoped saved shortlist resets. */
(() => {
  const dialog = document.querySelector('#shortlist-reset-dialog');
  if (!dialog) return;
  const form = dialog.querySelector('form');
  const submit = form.querySelector('[type="submit"]');
  const csrf = document.querySelector('meta[name="csrf-token"]').content;
  const noticeKey = `hades:shortlist-reset:${document.body.dataset.mode}:${document.body.dataset.researchApp}`;
  let trigger = null, pending = null, busy = false;

  function showNotice(message, error = false) {
    const feedback = document.querySelector('#shortlist-reset-feedback');
    if (!feedback) return;
    feedback.textContent = message;
    feedback.setAttribute('role', error ? 'alert' : 'status');
    feedback.hidden = false;
    feedback.focus({preventScroll: false});
  }
  try {
    const notice = JSON.parse(sessionStorage.getItem(noticeKey) || 'null');
    sessionStorage.removeItem(noticeKey);
    if (notice) showNotice(notice.message, notice.error);
  } catch { /* A storage restriction must not prevent resetting saved reviews. */ }

  document.addEventListener('click', event => {
    const button = event.target.closest('.reset-shortlist');
    if (!button || button.disabled || busy || document.querySelector('dialog[open], [aria-busy="true"]')) return;
    if (!document.dispatchEvent(new CustomEvent('shortlist-reset-requested', {cancelable: true}))) return;
    const count = Number(button.dataset.count) || 0;
    if (!count) return;
    trigger = button;
    pending = {appId: button.dataset.appId, snapshot_id: button.dataset.snapshotId};
    document.querySelector('#shortlist-reset-confirm-description').textContent =
      `Reset all ${count} shortlisted ${button.dataset.appLabel} parameters to Candidate, across every page and regardless of note filters?`;
    dialog.showModal();
  });
  dialog.querySelectorAll('.shortlist-reset-cancel').forEach(button => {
    button.addEventListener('click', () => { if (!busy) dialog.close(); });
  });
  dialog.addEventListener('cancel', event => { if (busy) event.preventDefault(); });
  dialog.addEventListener('close', () => {
    pending = null;
    trigger?.focus({preventScroll: true});
    trigger = null;
  });
  form.addEventListener('submit', async event => {
    event.preventDefault();
    if (busy || !pending) return;
    const request = pending;
    busy = true;
    form.setAttribute('aria-busy', 'true');
    form.querySelectorAll('button').forEach(button => { button.disabled = true; });
    submit.textContent = 'Resetting shortlist…';
    let message, error = false;
    try {
      const response = await fetch(`/api/research/${request.appId}/annotations/reset-shortlist`, {
        method: 'POST', headers: {'Content-Type': 'application/json', 'X-CSRF-Token': csrf},
        body: JSON.stringify({snapshot_id: request.snapshot_id}), signal: AbortSignal.timeout(60000)
      });
      let result;
      try { result = await response.json(); }
      catch { throw new Error(`Server returned ${response.status}. Refresh to check the current shortlist.`); }
      if (!response.ok) throw new Error(result.error || JSON.stringify(result.detail) || `Reset failed (${response.status}).`);
      message = result.message;
    } catch (failure) {
      error = true;
      message = failure.name === 'TimeoutError' || failure.name === 'TypeError'
        ? 'The reset could not be confirmed. Check the refreshed shortlist before trying again.' : failure.message;
    } finally {
      busy = false;
      form.removeAttribute('aria-busy');
      form.querySelectorAll('button').forEach(button => { button.disabled = false; });
      submit.textContent = 'Reset all to Candidate';
      dialog.close();
    }
    // Async research pages refresh their section; server-rendered pages retain the URL on reload.
    const completion = new CustomEvent('shortlist-reset-finished', {cancelable: true, detail: {message, error}});
    if (!document.dispatchEvent(completion)) return;
    try { sessionStorage.setItem(noticeKey, JSON.stringify({message, error})); }
    catch {
      showNotice(`${message} Reload this page to see the current shortlist.`, error);
      document.querySelector('.reset-shortlist').disabled = true;
      return;
    }
    location.reload();
  });
})();
