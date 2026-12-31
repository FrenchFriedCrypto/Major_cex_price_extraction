'use strict';
// Metadata review and return navigation for server-rendered research pages.
(() => {
  const {researchApp: app, mode, view, artifactId} = document.body.dataset;
  if (!app) return;
  const root = `/research/${app}`, api = `/api/research/${app}`;
  const stateKey = `results-review:${mode}:${app}`;
  const csrf = document.querySelector('meta[name="csrf-token"]')?.content || '';
  const message = document.getElementById('results-review-message');
  const bulk = document.querySelector('[data-result-shortlist]');
  const controls = [...document.querySelectorAll('[data-result-status], [data-result-shortlist]')];
  let busy = false;
  const read = key => { try { return sessionStorage.getItem(key); } catch { return null; } };
  const write = (key, value) => { try { sessionStorage.setItem(key, value); } catch { /* URL navigation still works. */ } };

  // Keep applied filters, sort and page in links as well as browser history.
  const query = new URLSearchParams(location.search);
  if (view === 'results') {
    if (query.has('page') && bulk) {
      query.set('page', bulk.dataset.resultsPage);
      history.replaceState(null, '', `${location.pathname}?${query}`);
    }
    write(stateKey, query.toString());
  }
  const previous = view === 'results' ? query.toString() : query.get('return') ?? read(stateKey) ?? '';
  for (const link of document.querySelectorAll('a[href]')) {
    const url = new URL(link.href, location.origin);
    if (url.origin !== location.origin) continue;
    if (view !== 'results' && url.pathname === `${root}/results`) url.search = previous;
    if (url.pathname.startsWith(`${root}/detail/`) || url.pathname.startsWith(`${root}/trade-viewer/`)) {
      url.searchParams.set('return', previous);
    }
    link.href = url.href;
  }
  function notify(text, error = false) {
    if (!message) return;
    message.textContent = text;
    message.hidden = false;
    message.classList.toggle('error', error);
    message.setAttribute('role', error ? 'alert' : 'status');
  }
  function focusControl(control) {
    control?.focus({preventScroll: true});
    control?.scrollIntoView({block: 'nearest', inline: 'nearest'});
  }
  function lock(value) {
    busy = value;
    for (const control of controls) {
      control.disabled = value || (control === bulk && !Number(bulk.dataset.matchCount));
      control.setAttribute('aria-busy', String(value));
    }
  }
  async function request(url, body) {
    const response = await fetch(url, {credentials: 'same-origin', cache: 'no-store',
      ...(body === undefined ? {} : {method: 'POST', headers: {
        'Content-Type': 'application/json', 'X-CSRF-Token': csrf}, body: JSON.stringify(body)})});
    const data = await response.json().catch(() => ({}));
    if (!response.ok) throw new Error(response.status === 409
      ? 'The review or artifact changed. Reload results before retrying.'
      : data.detail || data.error || `Review request failed (${response.status}).`);
    return data;
  }
  function provenance() {
    if (app === 'crash-twap') return {expected_artifact_id: artifactId};
    return {};
  }
  function refresh(text, token = '') {
    notify(text);
    write(`${stateKey}:flash`, JSON.stringify({text, token}));
    location.reload();
  }
  const flash = read(`${stateKey}:flash`);
  if (view === 'results' && flash) {
    write(`${stateKey}:flash`, '');
    try {
      const saved = JSON.parse(flash);
      notify(saved.text);
      const target = controls.find(item => item.dataset.key === saved.token) || bulk;
      focusControl(target && !target.disabled ? target : message);
    } catch { /* Ignore obsolete browser state. */ }
  }
  for (const select of document.querySelectorAll('[data-result-status]')) {
    select.addEventListener('change', async () => {
      const previousState = select.dataset.currentState, next = select.value;
      if (busy || previousState === next) return;
      lock(true);
      notify('Saving research status…');
      try {
        const url = `${api}/annotation/${encodeURIComponent(select.dataset.key)}`;
        const current = await request(url);
        await request(url, {state: next, note: current.note || '', tags: current.tags || [],
          expected_version: current.version, preserve_provenance: true, ...provenance()});
        refresh(`Research status saved as ${select.selectedOptions[0].textContent}.`, select.dataset.key);
      } catch (error) {
        select.value = previousState;
        notify(error.message, true);
        lock(false);
        focusControl(select);
      }
    });
  }
  bulk?.addEventListener('click', async () => {
    const count = Number(bulk.dataset.matchCount);
    if (busy || !count || !confirm(`Shortlist all ${count} results matching the applied filters across all pages? Existing notes and tags will be retained.`)) return;
    lock(true);
    notify(`Shortlisting ${count} matching results…`);
    try {
      const filters = new URLSearchParams(location.search);
      filters.delete('page'); filters.delete('page_size');
      const result = await request(`${api}/annotations/shortlist-matching?${filters}`, provenance());
      refresh(`${result.matched_count} matched: ${result.changed_count} changed, ${result.already_shortlisted_count} already shortlisted.`);
    } catch (error) {
      notify(error.message, true);
      lock(false);
      focusControl(bulk);
    }
  });
})();
