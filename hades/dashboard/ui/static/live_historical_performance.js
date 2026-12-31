'use strict';

// Research reads are independent of live evaluation and never change signal counts.
const LiveHistoricalPerformance = (() => {
  const fields = ['completed_count', 'median_return_pct', 'average_return_pct', 'minimum_return_pct'];
  const cache = new Map();
  const identityFields = {
    spikescope: ['symbol', 'window_days', 'target_return_pct', 'forward_days'],
    'low-volatility': ['symbol', 'volatility_window_days', 'minimum_prior_history_windows',
      'percentile_threshold_pct', 'forward_horizon_days'],
    dip: ['symbol', 'analysis', 'threshold_fraction', 'horizon_days', 'signal_mode', 'crossings_only'],
    'crash-twap': ['parameter_id', 'methodology_version', 'source_timeframe', 'benchmark_symbol',
      'crash_window_days', 'crash_threshold', 'crash_day_volume_top_n', 'retest_window_days',
      'post_signal_candidate_window_days', 'open_entry_delay_days', 'open_entry_split_days',
      'retest_tolerance', 'breadth_threshold', 'forward_window_days', 'altcoins',
      'exclude_symbols', 'allow_overlapping_events', 'fill_missing_prices', 'return_mode',
      'basket_notional', 'include_activation_date_in_open_entry'],
  };
  function identityKey(appId, parameter) {
    const names = identityFields[appId];
    if (!names || parameter?.schema_version !== 1) return null;
    if (appId === 'crash-twap') {
      if (!/^crash-twap-parameter-[0-9a-f]{20}$/.test(parameter.parameter_id) ||
          !['simple', 'log'].includes(parameter.return_mode) ||
          !Array.isArray(parameter.altcoins) || !parameter.altcoins.length ||
          !Array.isArray(parameter.exclude_symbols) ||
          [parameter.altcoins, parameter.exclude_symbols].some(items => items.some(item => typeof item !== 'string' || !item)) ||
          ['allow_overlapping_events', 'fill_missing_prices', 'include_activation_date_in_open_entry'].some(name => typeof parameter[name] !== 'boolean') ||
          ['methodology_version', 'source_timeframe', 'benchmark_symbol'].some(name => typeof parameter[name] !== 'string' || !parameter[name]) ||
          names.slice(4, 14).some(name => typeof parameter[name] !== 'number' || !Number.isFinite(parameter[name])) ||
          typeof parameter.basket_notional !== 'number' || !Number.isFinite(parameter.basket_notional)) return null;
      return JSON.stringify(names.map(name => parameter[name]));
    }
    if (typeof parameter.symbol !== 'string' || !parameter.symbol) return null;
    const values = names.map(name => parameter[name]);
    if (appId === 'dip') {
      if (!['intraday-drop', 'vol-threshold'].includes(parameter.analysis) ||
          values.slice(2, 4).some(value => typeof value !== 'number' || !Number.isFinite(value)) ||
          !(parameter.signal_mode === null || ['day-close', 'intraday-max'].includes(parameter.signal_mode)) ||
          !(parameter.crossings_only === null || typeof parameter.crossings_only === 'boolean')) return null;
    } else if (values.slice(1).some(value => typeof value !== 'number' || !Number.isFinite(value))) return null;
    return JSON.stringify(values);
  }
  function rowIdentity(appId, row) {
    const d = row.dataset;
    if (appId === 'crash-twap') {
      try { return identityKey(appId, JSON.parse(d.historicalIdentity)); }
      catch { return null; }
    }
    const parameter = appId === 'spikescope'
      ? {schema_version: 1, symbol: d.symbol, window_days: Number(d.windowDays), target_return_pct: Number(d.targetReturnPct), forward_days: Number(d.forwardDays)}
        : appId === 'low-volatility'
          ? {schema_version: 1, symbol: d.symbol, volatility_window_days: Number(d.volatilityWindowDays), minimum_prior_history_windows: Number(d.minimumPriorHistoryWindows), percentile_threshold_pct: Number(d.percentileThresholdPct), forward_horizon_days: Number(d.forwardHorizonDays)}
          : {schema_version: 1, symbol: d.symbol, analysis: d.analysis,
            threshold_fraction: Number(d.thresholdFraction), horizon_days: Number(d.horizonDays),
            signal_mode: d.signalMode === 'null' ? null : d.signalMode,
            crossings_only: d.crossingsOnly === 'null' ? null : d.crossingsOnly === 'true' ? true : d.crossingsOnly === 'false' ? false : undefined};
    return identityKey(appId, parameter);
  }
  function percent(value) {
    return typeof value === 'number' && Number.isFinite(value)
      ? `${new Intl.NumberFormat('en-US', {minimumFractionDigits: 2, maximumFractionDigits: 2}).format(value)}%`
      : '—';
  }
  function setMetrics(row, metric, message) {
    for (const field of fields) {
      const cell = row.querySelector(`[data-metric="${field}"]`);
      if (cell) cell.textContent = metric && field === 'completed_count'
        ? new Intl.NumberFormat('en-US').format(metric.completed_count)
        : metric ? percent(metric[field]) : '—';
    }
    const status = row.querySelector('[data-metric-status]');
    if (status) status.textContent = message;
  }
  function setProvenance(panel, provenance) {
    const list = panel.querySelector('[data-historical-provenance]');
    if (!list) return;
    list.replaceChildren();
    for (const [key, value] of Object.entries(provenance || {})) {
      const item = document.createElement('div');
      const label = document.createElement('dt');
      const detail = document.createElement('dd');
      label.textContent = key.replaceAll('_', ' ');
      detail.textContent = value == null ? 'Unavailable' : typeof value === 'object' ? JSON.stringify(value) : String(value);
      item.append(label, detail);
      list.append(item);
    }
  }
  function create(section, appId, mode) {
    let sequence = 0;
    let activeKey = null;
    const base = `/api/live/${appId}/historical-performance`;
    function root() { return section.querySelector('.spikescope-view'); }
    function panel() { return section.querySelector('[data-historical-panel]'); }
    function rows() { return section.querySelectorAll('.live-parameter-block'); }
    function message(value, retry = false) {
      const target = panel();
      if (!target) return;
      target.querySelector('[data-historical-summary]').textContent = value;
      target.querySelector('[data-historical-retry]').hidden = !retry;
    }
    function failure(value) {
      message(value, true);
      for (const row of rows()) setMetrics(row, null, value);
    }
    function keepScroll(update, request) {
      if (typeof window === 'undefined') { update(); return; }
      const x = window.scrollX, y = window.scrollY;
      update();
      window.scrollTo(x, y);
      requestAnimationFrame(() => {
        if (request === sequence && window.scrollX === x) window.scrollTo(x, y);
      });
    }
    function show(payload) {
      const indexed = new Map();
      let localIntegrityError = false;
      for (const metric of payload.metrics) {
        const key = identityKey(appId, metric.parameter);
        if (!key || indexed.has(key)) throw new Error('Research metric identities failed validation.');
        indexed.set(key, metric);
      }
      for (const row of rows()) {
        const metric = indexed.get(rowIdentity(appId, row));
        if (!metric) { setMetrics(row, null, 'Published identity missing · integrity error'); localIntegrityError = true; continue; }
        if (metric.availability === 'integrity_error') {
          setMetrics(row, null, `Research integrity error${metric.error ? `: ${metric.error}` : ''}`);
          localIntegrityError = true;
        } else if (metric.availability !== 'available' || metric.completed_count == null) {
          setMetrics(row, null, `Research unavailable${metric.error ? `: ${metric.error}` : ''}`);
        } else if (!Number.isSafeInteger(metric.completed_count) || metric.completed_count < 0 ||
                   (appId === 'crash-twap'
                     ? metric.return_mode !== JSON.parse(row.dataset.historicalIdentity).return_mode
                     : metric.return_mode !== 'gross') ||
                   (metric.completed_count === 0 && fields.slice(1).some(field => metric[field] !== null)) ||
                   (metric.completed_count > 0 && fields.slice(1).some(field => typeof metric[field] !== 'number' || !Number.isFinite(metric[field])))) {
          setMetrics(row, null, 'Research metrics failed validation · integrity error');
          localIntegrityError = true;
        } else {
          setMetrics(row, metric, metric.completed_count === 0 ? 'No completed research trades' :
            appId === 'crash-twap' ? `Closed ${metric.return_mode} strategy returns · per candidate trade` : 'Closed gross returns');
        }
      }
      const provenance = payload.provenance || {};
      const generated = provenance.generated_at ? ` · source generated ${provenance.generated_at}` : '';
      const state = localIntegrityError ? 'Research integrity error' : payload.availability === 'available' ? appId === 'crash-twap' ? 'Closed candidate-trade strategy-return populations' : 'Closed gross-return populations' :
        payload.availability === 'integrity_error' ? 'Research integrity error' : 'Research unavailable';
      message(`${state}${generated}`, localIntegrityError || payload.availability !== 'available');
      setProvenance(panel(), provenance);
    }
    async function sync(retry = false) {
      const version = root()?.dataset.publicationVersion;
      const request = ++sequence;
      if (!version || !panel()) return;
      message('Loading published research…');
      try {
        const revisionResponse = await fetch(`${base}/revision`, {signal: AbortSignal.timeout(10000)});
        if (!revisionResponse.ok) throw new Error(`Research revision failed (${revisionResponse.status})`);
        const revision = await revisionResponse.json();
        if (request !== sequence || root()?.dataset.publicationVersion !== version) return;
        if (revision.app_id !== appId || revision.mode !== mode || revision.publication_version !== version || !revision.source_revision) {
          throw new Error('Publication changed; reload the stored view');
        }
        const key = JSON.stringify([mode, appId, version, revision.source_revision]);
        if (activeKey && activeKey !== key) cache.delete(activeKey);
        activeKey = key;
        if (retry) cache.delete(key);
        let payload = cache.get(key);
        if (!payload) {
          const response = await fetch(`${base}?expected_publication_version=${encodeURIComponent(version)}`, {signal: AbortSignal.timeout(20000)});
          if (!response.ok) throw new Error(response.status === 409 ? 'Publication changed; reload the stored view' : `Research metrics failed (${response.status})`);
          payload = await response.json();
          if (request !== sequence || root()?.dataset.publicationVersion !== version) return;
          if (payload.schema_version !== 1 || payload.mode !== mode || payload.app_id !== appId ||
              payload.publication_version !== version || payload.source_revision !== revision.source_revision || !Array.isArray(payload.metrics)) {
            throw new Error('Research response failed publication or source integrity validation');
          }
          if (payload.availability === 'available' && payload.metrics.every(item => item.availability === 'available')) cache.set(key, payload);
        }
        if (request === sequence && root()?.dataset.publicationVersion === version) keepScroll(() => show(payload), request);
      } catch (error) {
        if (request === sequence && root()?.dataset.publicationVersion === version) keepScroll(() => failure(error.message || 'Research unavailable'), request);
      }
    }
    section.addEventListener('click', event => {
      if (event.target.closest('[data-historical-retry]')) sync(true);
    });
    return {sync};
  }
  return {create, identityKey};
})();
if (typeof module !== 'undefined' && module.exports) module.exports = LiveHistoricalPerformance;
