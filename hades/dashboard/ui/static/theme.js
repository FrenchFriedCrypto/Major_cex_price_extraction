'use strict';

// This same-origin, parser-blocking script runs in <head>, before styles or body.
// A missing/invalid preference follows the OS without persisting an implicit choice.
(() => {
  const key = 'hades-theme';
  const root = document.documentElement;
  const system = window.matchMedia('(prefers-color-scheme: dark)');
  const valid = value => value === 'light' || value === 'dark';
  let preference = null;
  try { const stored = localStorage.getItem(key); if (valid(stored)) preference = stored; } catch { /* Storage may be blocked. */ }

  function apply() {
    const theme = preference || (system.matches ? 'dark' : 'light');
    root.dataset.theme = theme;
    // The root selector in app.css also sets color-scheme for native controls.
    document.querySelector('meta[name="color-scheme"]').content = theme;
    document.querySelector('meta[name="theme-color"]').content = theme === 'dark' ? '#102729' : '#f5f7f5';
    for (const button of document.querySelectorAll('[data-theme-choice]')) {
      button.setAttribute('aria-pressed', String(button.dataset.themeChoice === theme));
    }
    window.dispatchEvent(new CustomEvent('hades:themechange', {detail: {theme}}));
  }

  apply();
  document.addEventListener('DOMContentLoaded', () => {
    for (const button of document.querySelectorAll('[data-theme-choice]')) {
      button.addEventListener('click', () => {
        preference = button.dataset.themeChoice;
        try { localStorage.setItem(key, preference); } catch { /* Keep the choice for this page. */ }
        apply();
      });
    }
    apply();
  });
  system.addEventListener('change', () => { if (!preference) apply(); });
  window.addEventListener('storage', event => {
    if (event.key !== key && event.key !== null) return;
    preference = valid(event.newValue) ? event.newValue : null;
    apply();
  });
  // Restore the current preference when returning from the browser's page cache.
  window.addEventListener('pageshow', () => {
    try { const stored = localStorage.getItem(key); preference = valid(stored) ? stored : null; } catch { /* Retain the in-memory choice. */ }
    apply();
  });
})();
