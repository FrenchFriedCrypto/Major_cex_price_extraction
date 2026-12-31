'use strict';

const liveFreshnessSection = document.querySelector('[data-live-freshness-section]');
const liveHeadingFreshness = document.querySelector('#live-heading-freshness');

if (liveFreshnessSection && liveHeadingFreshness) {
  function syncLiveHeadingFreshness() {
    const view = liveFreshnessSection.querySelector('[data-freshness-state][data-freshness-label]');
    if (!view) return;
    const {freshnessState: state, freshnessLabel: label} = view.dataset;
    liveHeadingFreshness.className = `badge spikescope-state ${state}`;
    liveHeadingFreshness.textContent = label;
    liveHeadingFreshness.setAttribute('aria-label', `Freshness state: ${label}`);
  }

  syncLiveHeadingFreshness();
  new MutationObserver(syncLiveHeadingFreshness).observe(liveFreshnessSection, {childList: true});
}
