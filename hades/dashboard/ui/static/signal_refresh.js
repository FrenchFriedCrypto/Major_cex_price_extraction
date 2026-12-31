'use strict';

function captureSectionState(section) {
  const details = [...section.querySelectorAll('details[data-expand-key]')].map(item => ({
    key: item.dataset.expandKey, open: item.open, scroll: item.scrollTop,
    preScroll: item.querySelector('pre')?.scrollTop || 0,
  }));
  const active = document.activeElement;
  let focus = null;
  if (section.contains(active)) {
    const parent = active.closest('details[data-expand-key]');
    if (active.matches('.run-live-evaluation,.cancel-live-evaluation')) {
      focus = {kind: 'summary-job', app: active.closest('[data-app-id]').dataset.appId};
    } else if (active.id) focus = {kind: 'id', value: active.id};
    else if (active.tagName === 'SUMMARY' && parent) focus = {kind: 'summary', value: parent.dataset.expandKey};
    else if (active.tagName === 'A') focus = {kind: 'href', value: active.getAttribute('href')};
    else if (active.name) focus = {kind: 'name', value: active.name};
    else if (parent) focus = {kind: 'summary', value: parent.dataset.expandKey};
    else if (active.matches('button[type="submit"]')) focus = {kind: 'submit'};
    else if (active.matches('.run-spikescope-evaluation,.cancel-spikescope-evaluation,.run-low-volatility-evaluation,.cancel-low-volatility-evaluation,.run-dip-evaluation,.cancel-dip-evaluation,.run-crash-evaluation,.cancel-crash-evaluation')) focus = {kind: 'job'};
  }
  return {details, focus, historyScroll: section.querySelector('.recent-live-history')?.scrollTop || 0};
}
function restoreSectionState(section, saved) {
  for (const entry of saved.details) {
    const item = [...section.querySelectorAll('details[data-expand-key]')].find(candidate => candidate.dataset.expandKey === entry.key);
    if (!item) continue;
    item.open = entry.open;
    item.scrollTop = entry.scroll;
    const pre = item.querySelector('pre');
    if (pre) pre.scrollTop = entry.preScroll;
  }
  const history = section.querySelector('.recent-live-history');
  if (history) history.scrollTop = saved.historyScroll;
  const {focus} = saved;
  if (!focus) return;
  let target;
  if (focus.kind === 'id') target = document.getElementById(focus.value);
  else if (focus.kind === 'name') target = [...section.querySelectorAll('[name]')].find(item => item.name === focus.value);
  else if (focus.kind === 'summary') target = [...section.querySelectorAll('details[data-expand-key]')].find(item => item.dataset.expandKey === focus.value)?.querySelector('summary');
  else if (focus.kind === 'href') target = [...section.querySelectorAll('a[href]')].find(item => item.getAttribute('href') === focus.value);
  else if (focus.kind === 'summary-job') {
    const card = section.querySelector('[data-app-id="' + CSS.escape(focus.app) + '"]');
    target = card?.querySelector('button:not(:disabled)') || card?.querySelector('a.button-link');
  } else if (focus.kind === 'submit') target = section.querySelector('button[type="submit"]');
  else target = section.querySelector('.cancel-spikescope-evaluation:not(:disabled),.run-spikescope-evaluation:not(:disabled),.cancel-low-volatility-evaluation:not(:disabled),.run-low-volatility-evaluation:not(:disabled),.cancel-dip-evaluation:not(:disabled),.run-dip-evaluation:not(:disabled),.cancel-crash-evaluation:not(:disabled),.run-crash-evaluation:not(:disabled)');
  if ((!target || target.disabled) && focus.kind === 'id' && target?.hasAttribute('data-market-page')) {
    target = section.querySelector('[data-market-page]:not(:disabled)');
  }
  if (!target || target.disabled) target = section.querySelector('[name="q"],button[type="submit"]');
  if (target && !target.disabled) target.focus({preventScroll: true});
}

// Each Signals page owns its filters, markup and job actions. This controller
// owns the lifetime of reads and updates only the stored-result section.
function createSignalRefresh({section, reload, polling, errorBanner, feedback, endpoint,
                              activeJob, freshness, afterRender}) {
  let timer, ageTimer, request, failures = 0, lastRead = Date.now();
  function showAge() {
    const age = Math.max(0, Math.floor((Date.now() - lastRead) / 1000));
    const status = document.hidden || !polling.checked ? ' · polling paused' : failures ? ' · retry backoff' : '';
    freshness.textContent = `Stored results loaded ${age}s ago${status}`;
  }
  function schedule() {
    clearTimeout(timer);
    showAge();
    if (!document.hidden && polling.checked && !request) {
      timer = setTimeout(() => refresh(), Math.min(120000, (activeJob() ? 3000 : 30000) * 2 ** failures));
    }
  }
  async function refresh(force = false) {
    if (document.hidden || (!force && (request || !polling.checked))) return;
    if (!force && section.contains(document.activeElement) && document.activeElement.matches('input,select,textarea')) {
      schedule();
      return;
    }
    clearTimeout(timer);
    request?.abort();
    const current = new AbortController();
    request = current;
    const url = endpoint();
    section.setAttribute('aria-busy', 'true');
    reload.disabled = true;
    try {
      const response = await fetch(url, {credentials: 'same-origin', signal: AbortSignal.any([current.signal, AbortSignal.timeout(10000)])});
      if (!response.ok) throw new Error(`Stored results could not be loaded (HTTP ${response.status}).`);
      const html = await response.text();
      if (current.signal.aborted || url !== endpoint() || document.hidden) return;
      const saved = captureSectionState(section);
      const scroll = {left: window.scrollX, top: window.scrollY};
      section.innerHTML = html;
      restoreSectionState(section, saved);
      lastRead = Date.now();
      failures = 0;
      errorBanner.hidden = true;
      afterRender();
      window.scrollTo(scroll);
    } catch (error) {
      if (!current.signal.aborted) {
        failures = Math.min(8, failures + 1);
        errorBanner.textContent = feedback.textContent = error.message + ' Showing the last loaded results.';
        errorBanner.hidden = false;
      }
    } finally {
      if (request === current) {
        request = null;
        section.setAttribute('aria-busy', 'false');
        reload.disabled = false;
        schedule();
      }
    }
  }
  function suspend() {
    clearTimeout(timer);
    clearInterval(ageTimer);
    request?.abort();
  }
  function resume() {
    clearInterval(ageTimer);
    showAge();
    if (!document.hidden) ageTimer = setInterval(showAge, 1000);
    schedule();
  }
  reload.addEventListener('click', () => refresh(true));
  polling.addEventListener('change', schedule);
  document.addEventListener('visibilitychange', () => {
    if (document.hidden) suspend();
    else { resume(); if (polling.checked) void refresh(true); }
  });
  window.addEventListener('pagehide', suspend);
  window.addEventListener('pageshow', event => { if (event.persisted) resume(); });
  resume();
  return refresh;
}
