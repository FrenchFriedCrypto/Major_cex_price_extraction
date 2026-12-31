(() => {
  'use strict';
  const $ = id => document.getElementById(id);
  const page = document.body.dataset.page;
  const csrf = document.querySelector('meta[name="csrf-token"]').content;
  const lotId = document.body.dataset.lotId;
  const basketId = document.body.dataset.basketId;
  const policy = globalThis.PortfolioPollPolicy;
  const expanded = new Set(), uncertain = new Map();
  let token, control, settings, pagination, active = false, failures = 0;
  let generation = 0, controller, timer, dirty = false, pageToken, loaded = false;
  let updaterTargetsKey, retryStatus = false, receiptNotice = '';

  const set = (id, value) => { if ($(id) && $(id).textContent !== value) $(id).textContent = value; };
  const feedback = value => set('portfolio-feedback', value);
  function renderTradeHistory(value) {
    set('portfolio-trade-history', value
      ? `Completed trade history: ${value.state}; ${value.pending_lots} pending trades.${value.error ? ' Will retry: ' + value.error : ''}`
      : 'Completed trade history status unavailable.');
  }
  function showFields(fields) {
    const box = $('portfolio-errors'); box.replaceChildren(); box.hidden = !fields?.length;
    if (!fields?.length) return;
    const title = document.createElement('p'); title.textContent = 'Review these fields:'; box.append(title);
    const list = document.createElement('ul');
    for (const item of fields.slice(0, 20)) {
      const li = document.createElement('li'), field = item.field?.split('.').at(-1);
      const target = field === 'calculation_timeout_seconds' ? $('portfolio-timeout')
        : /^[a-z_]+$/.test(field || '') ? document.querySelector(`[name="${field}"]`) : null;
      if (target?.id) { const link = document.createElement('a'); link.href = '#' + target.id; link.textContent = item.message; li.append(link); }
      else li.textContent = `${field || 'Input'}: ${item.message}`;
      list.append(li);
    }
    box.append(list);
  }
  const cell = (row, value, className = '') => {
    const td = document.createElement('td'); td.textContent = value ?? '—';
    if (className) td.className = className;
    row.append(td); return td;
  };
  const text = value => value == null ? 'Unavailable' : String(value);
  function money(value) {
    if (value == null) return 'Unavailable';
    let raw = String(value), sign = '';
    if (raw.startsWith('-')) { sign = '-'; raw = raw.slice(1); }
    const [whole, fraction = ''] = raw.split('.');
    const digits = fraction.padEnd(3, '0');
    if (BigInt(whole) === 0n && digits.slice(0, 2) === '00' && /[1-9]/.test(fraction)) return sign + '<0.01';
    let cents = BigInt(whole) * 100n + BigInt(digits.slice(0, 2));
    if (digits[2] > '5' || (digits[2] === '5' && (/[1-9]/.test(digits.slice(3)) || cents % 2n))) cents += 1n;
    return sign + (cents / 100n).toString().replace(/\B(?=(\d{3})+(?!\d))/g, ',') + '.' + (cents % 100n).toString().padStart(2, '0');
  }
  function localTime(value) {
    if (!value) return '—';
    const date = new Date(value);
    return Number.isNaN(date.valueOf()) ? value : new Intl.DateTimeFormat('en-GB', {
      timeZone: 'Asia/Kuala_Lumpur', year: 'numeric', month: 'short', day: '2-digit',
      hour: '2-digit', minute: '2-digit', hourCycle: 'h23',
    }).format(date) + ' UTC+08';
  }
  const targetTitle = target => `${target.market === 'futures' ? 'Futures' : 'Spot'} · ${target.intervals.join(', ')}`;
  const sameTarget = (a, b) => !!a && !!b && a.market === b.market && a.data_root === b.data_root &&
    a.intervals.join(',') === b.intervals.join(',');
  function updaterUnavailable() {
    const read = $('portfolio-updater-read');
    if (!read) return;
    const hasStatus = !$('portfolio-updater-details').hidden;
    if (!hasStatus) {
      $('portfolio-updater-state').dataset.state = 'unavailable';
      set('portfolio-updater-state', 'State: unavailable');
      set('portfolio-updater-current', 'Waiting for updater status.');
    }
    set('portfolio-updater-read', hasStatus ? 'Live status unavailable — showing the last reported status.' : 'Could not read the updater status.');
    read.hidden = false;
  }
  function renderUpdater(value) {
    if (!$('portfolio-updater')) return;
    if (!value) { updaterUnavailable(); return; }
    const { state, current_target: current } = value;
    const messages = {
      idle: 'Waiting for a market data update.',
      disabled: 'Automatic market data updates are disabled.',
      running: current ? `Currently updating: ${targetTitle(current)}` : 'Update running — preparing the next market.',
      successful: 'Latest market data update completed successfully.',
      partial: 'Latest update completed with some incomplete or failed downloads.',
      failed: 'Latest market data update failed.',
    };
    $('portfolio-updater-state').dataset.state = state;
    set('portfolio-updater-state', `State: ${state}`);
    set('portfolio-updater-current', messages[state] || 'Updater status unknown.');
    set('portfolio-updater-attempt', localTime(value.last_attempted_update));
    set('portfolio-updater-success', localTime(value.last_successful_update));
    set('portfolio-updater-next', localTime(value.next_scheduled_update));
    set('portfolio-updater-error', `Last error: ${value.last_error || 'None'}`);
    $('portfolio-updater-error').hidden = !value.last_error;
    $('portfolio-updater-read').hidden = true;
    $('portfolio-updater-details').hidden = false;
    const targets = state !== 'disabled' && value.attempt_targets?.length ? value.attempt_targets : value.targets || [];
    const key = JSON.stringify([state, current, targets, value.last_results]);
    if (key === updaterTargetsKey) return;
    updaterTargetsKey = key;
    const items = document.createDocumentFragment();
    for (const target of targets) {
      const result = (value.last_results || []).find(item => sameTarget(target, item));
      const targetState = state === 'disabled' ? 'disabled' : sameTarget(target, current) && state === 'running' ? 'running'
        : result?.state || (state === 'running' || state === 'idle' ? 'waiting' : 'not attempted');
      const labels = { running: 'Updating', waiting: 'Waiting', successful: 'Completed', partial: 'Partial', failed: 'Failed', disabled: 'Disabled', 'not attempted': 'Not attempted' };
      const item = document.createElement('li'), heading = document.createElement('div');
      heading.className = 'portfolio-updater-target-heading';
      const title = document.createElement('strong'), badge = document.createElement('span');
      title.textContent = `Binance ${targetTitle(target)}`;
      badge.className = 'portfolio-updater-badge'; badge.dataset.state = targetState;
      badge.textContent = labels[targetState] || targetState;
      heading.append(title, badge); item.append(heading);
      if (result && state !== 'disabled' && result.succeeded != null && result.failed != null) {
        const counts = document.createElement('small'); counts.className = 'portfolio-updater-root';
        counts.textContent = `${result.succeeded} successful symbol/timeframe updates · ${result.failed} failed${result.partial_symbols ? ` (${result.partial_symbols} partial)` : ''}`;
        item.append(counts);
      }
      const root = document.createElement('small'); root.className = 'muted portfolio-updater-root'; root.textContent = target.data_root;
      item.append(root); items.append(item);
    }
    if (!targets.length) { const item = document.createElement('li'); item.textContent = 'No configured data targets.'; items.append(item); }
    $('portfolio-updater-targets').replaceChildren(items);
  }
  function errorText(error) {
    return error.name === 'AbortError' ? 'Read timed out. Saved state remains visible; no command or financial outcome is inferred.' : error.message;
  }
  async function request(url, options = {}, signal) {
    const response = await fetch(url, { credentials: 'same-origin', ...options, signal });
    const body = await response.json();
    if (!response.ok) {
      const error = new Error(body.error?.message || 'Request failed.');
      error.status = response.status; error.code = body.error?.code;
      error.fields = body.error?.field_errors;
      throw error;
    }
    return body;
  }
  function path() {
    if (page === 'lot') return '/api/portfolio/positions/' + lotId;
    if (page === 'basket') return '/api/portfolio/baskets/' + basketId;
    return '/api/portfolio/' + page;
  }
  function query() {
    const q = new URLSearchParams(location.search);
    if (pageToken) { q.set('expected_read_token', pageToken); pageToken = null; }
    return q.toString();
  }
  function pageUrl() { const q = query(); return path() + (q ? '?' + q : ''); }
  function schedule() {
    clearTimeout(timer);
    const delay = policy.delay(active, failures, document.hidden);
    if (delay === null) return;
    timer = setTimeout(poll, delay);
  }
  function updateControl(value) {
    if (!value || !$('portfolio-control-state')) return;
    control = value;
    const state = value.state;
    const messages = {
      not_started: 'Simulation has not started. Start saves the first eligible UTC day.',
      running: 'Running. Saved work and new captures are permitted.',
      paused: 'Paused. Saved entries, exits and marks continue; Resume catches up new signals.',
      stopping: 'Stopping — owned cleanup is not yet confirmed.',
      stopped: 'Stopped. Start resumes saved work and unprocessed eligible days.',
    };
    set('portfolio-control-state', '· ' + (messages[state] || state) + ' Runtime: ' + value.runtime_phase + '.');
    set('portfolio-boundary', value.first_eligible_strategy_day
      ? 'Original first eligible UTC day: ' + value.first_eligible_strategy_day + '.'
      : 'First Start saves its UTC date. Earlier data supplies warm-up; that first day is evaluated after completion.');
    for (const button of document.querySelectorAll('[data-command]')) {
      const allowed = { start: ['not_started', 'stopped'], pause: ['running'], resume: ['paused'], stop: ['running', 'paused'] };
      const command = button.dataset.command;
      // A committed command can lose its acknowledgement. Its original key
      // remains replayable even if a later read already shows the new state.
      const canReplay = uncertain.has('control:' + command);
      button.disabled = button.dataset.pending === 'true' ||
        (!canReplay && (value.runtime_phase !== 'ready' || !allowed[command].includes(state)));
    }
  }
  function metric(fragment, label, value, primary = false) {
    const box = document.createElement('div'), title = document.createElement('dt'), amount = document.createElement('dd');
    if (primary) box.className = 'primary-metric';
    title.textContent = label; amount.textContent = value; box.append(title, amount); fragment.append(box);
  }
  function renderOverview(model, health) {
    updateControl(model.data.control);
    const scope = Object.entries(model.filters || {}).filter(([key]) => key !== 'expected_read_token');
    set('portfolio-scope', scope.length ? 'Filtered current lifetime scope: ' + scope.map(([key, value]) => `${key}=${value}`).join(', ') + '.' : 'Whole saved portfolio.');
    const s = model.data.summary, fragment = document.createDocumentFragment();
    metric(fragment, 'Realized net / total net · USDT', `${money(s.net_realized_pnl_usdt)} / ${money(s.total_net_pnl_usdt)}`, true);
    metric(fragment, 'Open entry notional / current exposure · USDT', `${money(s.remaining_buy_cost_usdt)} / ${money(s.marked_value_usdt)}`, true);
    metric(fragment, 'Signal events / independent lots', `${s.basket_event_count} / ${s.captured_lot_count}`);
    metric(fragment, 'Open / closed / completed without entry', `${s.open_exposure_lot_count} / ${s.closed_lot_count} / ${s.unfilled_lot_count}`);
    metric(fragment, 'Planned / executed entries · USDT', `${money(s.planned_buy_allocation_usdt)} / ${money(s.filled_buy_notional_usdt)}`);
    metric(fragment, 'Paid fees / cumulative funding · USDT', `${money(s.executed_fees_usdt)} / ${money(s.total_funding_usdt)}`);
    metric(fragment, 'Open mark coverage', `${s.current_valued_lot_count} current + ${s.stale_valued_lot_count} last-known / ${s.open_exposure_lot_count} open`);
    $('portfolio-metrics').replaceChildren(fragment); $('portfolio-metrics').setAttribute('aria-busy', 'false');
    const apps = document.createDocumentFragment();
    for (const item of model.data.app_attribution) {
      const li = document.createElement('li');
      li.textContent = `${item.app_id}: ${item.captured_lot_count} lots, ${item.open_exposure_lot_count} open; coverage ${item.valued_open_lot_count}/${item.open_exposure_lot_count}; net ${money(item.total_net_pnl_usdt)} USDT.`;
      apps.append(li);
    }
    $('portfolio-attribution-title').hidden = !apps.childElementCount;
    $('portfolio-apps').replaceChildren(apps);
    renderOverviewStatus(model, health);
  }
  function renderOverviewStatus(model, health) {
    const s = model.data.summary;
    if (health && health.read_token !== model.read_token) health = null;
    const noPublication = health?.data?.applications?.every(a => !a.active_shortlist_version);
    const message = !model.portfolio_id ? 'Simulation has not started. Start can proceed without a publication; publish parameters in Research for future signals.'
      : noPublication ? 'No published parameters. Publish a shortlist in Research. Existing saved lots continue their own work.'
      : s.captured_lot_count === 0 && health?.data?.applications?.some(a => a.last_success_day)
        ? 'No new signals in the completed days evaluated. Check unresolved source days separately.'
        : s.captured_lot_count === 0 ? 'No captured lots yet. Check publication, completed days and source health.'
        : s.valuation_state === 'partial' ? `Only ${s.valued_open_lot_count} of ${s.open_exposure_lot_count} open lots valued. Full totals are unavailable. Partial net is ${money(s.partial_net_pnl_usdt)} USDT; unpriced gross P&L is missing.`
        : s.valuation_state === 'stale' ? 'Last-known eligible daily closes are used; inspect each mark date.'
        : s.valuation_state === 'error' || s.valuation_state === 'unavailable' ? 'Some open prices are unavailable or failed validation. Known costs, fees and realized results remain visible.'
        : 'Saved results and mark coverage are shown as of this read.';
    set('portfolio-overview-state', message);
    if (health?.read_token === model.read_token) {
      set('portfolio-health', `${health.data.admitted_count} admitted calculations, ${health.data.pending_projection_count} pending publication projections.`);
      const issues = document.createDocumentFragment();
      for (const app of health.data.applications) {
        const li = document.createElement('li');
        const selectionLabel = {not_started: 'Not started', no_publication: 'No active publication', unavailable: 'Strategy input unavailable', selected: 'Last evaluation selected an occurrence', no_signal: 'Last evaluation had no selected signal', not_evaluated: 'No accepted evaluation yet'}[app.selection_state] || 'Selection status unavailable';
        li.textContent = `${app.app_id}: ${selectionLabel}; resolved through ${app.resolved_day || 'no UTC day'}; ${app.oldest_unresolved_day ? 'oldest unresolved ' + app.oldest_unresolved_day + '; ' : ''}${app.blocked_reason || 'no reported block'}.`;
        issues.append(li);
      }
      $('portfolio-issues').replaceChildren(issues);
    } else {
      set('portfolio-health', 'Waiting for matching source and queue details.');
      $('portfolio-issues').replaceChildren();
    }
  }
  function status(item) {
    if (item.position_state === 'unfilled') return 'Completed without entry';
    if (item.position_state === 'closed') return `Closed — exited acquired quantity${item.sealed_buy_count ? '; ' + item.sealed_buy_count + ' entry sealed' : ''}`;
    if (item.position_state === 'open') return `Open — ${item.filled_buy_count} of ${item.scheduled_buy_count} entries filled`;
    return 'Pending entry';
  }
  function renderPositions(data) {
    const focus = document.activeElement?.dataset?.lot;
    const focusButton = document.activeElement?.tagName === 'BUTTON';
    if (focus && !data.rows.some(row => row.lot_id === focus)) {
      feedback('New data is available. Finish with the focused row, then reload saved state.');
      $('portfolio-reload').hidden = false; return false;
    }
    const fragment = document.createDocumentFragment();
    for (const item of data.rows) {
      const row = document.createElement('tr'); row.dataset.lotRow = item.lot_id;
      const anchor = document.createElement('a'); anchor.href = '/portfolio/positions/' + item.lot_id;
      anchor.dataset.lot = item.lot_id; anchor.textContent = `${item.symbol} · ${item.app_id} · ${item.signal_reference_date}`;
      // Overlapping application/parameter lots can share the same symbol and
      // UTC signal date. Preserve the visible label while distinguishing the
      // individual link and disclosure for assistive technology.
      const accessibleLot = `${anchor.textContent} · lot ${item.lot_id.slice(0, 12)}`;
      anchor.setAttribute('aria-label', accessibleLot);
      cell(row, '').append(anchor); cell(row, status(item));
      cell(row, `${money(item.planned_buy_allocation_usdt)} / ${money(item.filled_buy_notional_usdt)}`, 'secondary-col');
      cell(row, `${item.remaining_quantity_display} / ${item.effective_entry_price_display}`, 'secondary-col');
      cell(row, `${item.mark_price ?? '—'} · ${item.price_state} · ${item.mark_reference_date || 'no eligible mark'}`, 'secondary-col');
      cell(row, `${money(item.total_net_pnl_usdt)} USDT · ${item.price_state}${item.evaluation_state === 'error' ? ' (last-known check error)' : ''}`);
      const next = item.next_step;
      const action = cell(row, next ? `${next.side} ${next.reference_date} · ${next.work_state || 'planned'}${next.reason ? ' · ' + next.reason : ''}` : 'No unresolved leg');
      const button = document.createElement('button'); button.type = 'button'; button.dataset.lot = item.lot_id;
      button.textContent = 'More values'; button.setAttribute('aria-controls', 'lot-more-' + item.lot_id);
      button.setAttribute('aria-label', `More values for ${accessibleLot}`);
      button.setAttribute('aria-expanded', String(expanded.has(item.lot_id)));
      action.append(document.createElement('br'), button);
      fragment.append(row);
      const details = document.createElement('tr'); details.id = 'lot-more-' + item.lot_id;
      details.className = 'portfolio-more'; details.hidden = !expanded.has(item.lot_id);
      const span = cell(details, `Original planned ${money(item.planned_buy_allocation_usdt)}; executed ${money(item.filled_buy_notional_usdt)}; pending ${money(item.pending_buy_allocation_usdt)}; sealed unspent ${money(item.sealed_unspent_allocation_usdt)}; remaining entry notional ${money(item.remaining_buy_cost_usdt)}; remaining quantity ${item.remaining_quantity_display}; effective entry ${item.effective_entry_price_display}; paid fees ${money(item.executed_fees_usdt)}; realized net ${money(item.net_realized_pnl_usdt)}; mark ${item.mark_price ?? '—'} · ${item.mark_reference_date || 'unavailable'} (${item.price_state}); ${item.valuation_reason || 'no valuation warning'}.`);
      span.colSpan = window.matchMedia('(max-width: 761px)').matches ? 4 : 7; fragment.append(details);
    }
    $('portfolio-rows').replaceChildren(fragment);
    if (focus) document.querySelector(`${focusButton ? 'button' : 'a'}[data-lot="${focus}"]`)?.focus({ preventScroll: true });
    $('portfolio-empty').hidden = data.rows.length > 0;
    const s = data.summary;
    set('portfolio-summary', `${s.basket_event_count} signal events, ${s.captured_lot_count} independent lots (${s.pending_entry_lot_count} pending entry, ${s.open_exposure_lot_count} open, ${s.closed_lot_count} closed, ${s.unfilled_lot_count} without entry). Executed entries ${money(s.filled_buy_notional_usdt)} USDT; paid fees ${money(s.executed_fees_usdt)} USDT. Realized net ${money(s.net_realized_pnl_usdt)} USDT; full net ${money(s.total_net_pnl_usdt)} USDT. Open coverage ${s.valued_open_lot_count}/${s.open_exposure_lot_count}.${s.partial_net_pnl_usdt !== null ? ' Partial net ' + money(s.partial_net_pnl_usdt) + ' USDT; unpriced gross P&L missing.' : ''}`);
    setPagination(data.pagination);
    const sort = new URLSearchParams(location.search).get('sort') || 'signal_date_desc';
    for (const th of document.querySelectorAll('[data-sort]')) th.setAttribute('aria-sort',
      th.dataset.sort === sort ? (sort === 'symbol_asc' ? 'ascending' : 'descending')
        : th.dataset.sort === 'symbol_asc' && sort === 'signal_date_desc' ? 'descending' : 'none');
    return true;
  }
  function renderActivity(data) {
    const fragment = document.createDocumentFragment();
    for (const item of data.rows) {
      const row = document.createElement('tr'), body = JSON.parse(item.body);
      cell(row, item.kind); const processed = cell(row, localTime(item.processed_at)); processed.title = item.processed_at;
      cell(row, item.reference_date || 'No single reference date');
      const scope = cell(row, '');
      if (item.lot_id) { const link = document.createElement('a'); link.href = '/portfolio/positions/' + item.lot_id; link.textContent = item.symbol || 'Position'; scope.append(link); }
      else scope.textContent = item.app_id || 'Portfolio-wide';
      cell(row, `${body.message || item.kind}${body.reason ? ' · ' + body.reason : ''}${item.kind === 'fill' && item.volume_usdt != null ? ` · ${item.side} ${item.quantity} at ${item.execution_price}; ${money(item.volume_usdt)} USDT, paid fee ${money(item.fee_usdt)} USDT` : ''}`);
      fragment.append(row);
    }
    $('portfolio-activity-rows').replaceChildren(fragment);
    $('portfolio-empty').hidden = data.rows.length > 0;
    set('portfolio-summary', `${data.pagination.total_matching} matching saved transitions. Dates use ${new URLSearchParams(location.search).get('date_basis') || 'processed'} UTC basis.`);
    setPagination(data.pagination);
  }
  function setPagination(value) {
    pagination = value;
    set('portfolio-pagination', `Page ${value.page} of ${value.pages}; ${value.total_matching} matching`);
    $('portfolio-previous').disabled = !value.has_previous;
    $('portfolio-next').disabled = !value.has_next;
  }
  function renderSettings(data) {
    updateControl(data.control); settings = data.operational;
    const input = $('portfolio-timeout');
    if (policy.replaceEditor(dirty, document.activeElement === input)) input.value = settings.calculation_timeout_seconds;
    set('portfolio-settings-state', `Current timeout ${settings.calculation_timeout_seconds} seconds · operational revision ${settings.operational_revision}${settings.persisted ? ' saved' : ' default until first edit'}.`);
    const sources = document.createDocumentFragment();
    for (const [app, source] of Object.entries(data.sources)) {
      const li = document.createElement('li'); li.textContent = `${app}: ${source.venue}, ${source.market_type}, ${source.source_timeframe}, ${source.declared_root}`; sources.append(li);
    }
    $('portfolio-sources').replaceChildren(sources);
    set('portfolio-cadence', `At most ${data.cadence.maximum_admitted_calculations} admitted calculations, one per app. Missing local source days are retried independently of updater execution.`);
    set('portfolio-backup', 'SQLite database only. Full Portfolio bundle creation and restoration are not supported.');
    const extensions = document.createDocumentFragment();
    for (const item of data.extensions) { const li = document.createElement('li'); li.textContent = `${item.label}. ${item.limitation}`; extensions.append(li); }
    $('portfolio-extensions').replaceChildren(extensions);
  }
  function renderLot(data) {
    const fields = {
      'Asset / application': `${data.symbol} · ${data.app_id}`, 'Signal date (UTC)': data.signal_reference_date,
      'Position state': status(data), 'Price state / mark (UTC)': `${data.mark_price ?? '—'} · ${data.price_state} · ${data.mark_reference_date || 'no eligible mark'}`,
      'Planned / executed entries (USDT)': `${money(data.planned_buy_allocation_usdt)} / ${money(data.filled_buy_notional_usdt)}`,
      'Pending / sealed allocation (USDT)': `${money(data.pending_buy_allocation_usdt)} / ${money(data.sealed_unspent_allocation_usdt)}`,
      'Remaining entry notional (USDT)': money(data.remaining_buy_cost_usdt), 'Acquired / remaining quantity': `${data.acquired_quantity} / ${data.remaining_quantity}`,
      'Effective entry price': text(data.effective_entry_price), 'Gross / net realized (USDT)': `${money(data.gross_realized_pnl_usdt)} / ${money(data.net_realized_pnl_usdt)}`,
      'Full net result (USDT)': money(data.total_net_pnl_usdt), 'Executed paid fees / funding (USDT)': `${money(data.executed_fees_usdt)} / ${money(data.total_funding_usdt)}`,
      'Next original step': data.next_step ? `${data.next_step.side} ${data.next_step.reference_date} · ${data.next_step.work_state || 'planned'} · ${data.next_step.reason || 'no block'}` : 'No unresolved leg',
      'Source check / last successful mark': `${data.source_checked_at || 'none'} / ${data.last_successful_valuation_at || 'none'}`,
      'Valuation reason': data.valuation_reason || 'No reported reason',
    };
    const fragment = document.createDocumentFragment();
    for (const [label, value] of Object.entries(fields)) { const dt = document.createElement('dt'), dd = document.createElement('dd'); dt.textContent = label; dd.textContent = value; fragment.append(dt, dd); }
    $('portfolio-detail-values').replaceChildren(fragment);
    $('portfolio-basket-link').href = data.basket_url; $('portfolio-activity-link').href = data.activity_url;
    const legs = document.createDocumentFragment();
    for (const item of data.legs) { const row = document.createElement('tr'), ref = JSON.parse(item.reference_json); cell(row, `${item.side} ${item.sequence}`); cell(row, `${ref.reference_date || item.reference_date || '—'} · ${ref.phase || 'date'}`); cell(row, item.allocation_usdt || 'All acquired quantity'); cell(row, item.status); legs.append(row); }
    $('portfolio-legs').replaceChildren(legs);
    const fills = document.createDocumentFragment();
    for (const fill of data.fills) { const p = document.createElement('p'); p.textContent = `${fill.side} ${fill.quantity} at ${fill.execution_price} · posted ${fill.volume_usdt} USDT · paid fee ${fill.fee_usdt} USDT · attempt ${fill.attempt_id || 'saved'}.`; fills.append(p); }
    if (!data.fills.length) { const p = document.createElement('p'); p.textContent = 'No executed fills.'; fills.append(p); }
    $('portfolio-fills').replaceChildren(fills);
    set('portfolio-evidence', JSON.stringify({ plan: data.plan, parameter: data.parameter, source: data.source, source_occurrence: data.source_occurrence, policy: data.policy, fills: data.fills }, null, 2));
  }
  function renderBasket(data) {
    set('portfolio-basket-summary', `${data.basket_member_count_total} total member lots, ${data.matching_lot_count} matching this view. Planned entry allocation ${money(data.summary.planned_buy_allocation_usdt)} USDT; current full net ${money(data.summary.total_net_pnl_usdt)} USDT. Each candidate is an independent position.`);
    $('portfolio-members-link').href = data.members_url;
  }
  async function load() {
    if (document.hidden) return;
    clearTimeout(timer);
    const mine = ++generation; controller?.abort(); controller = new AbortController();
    const signal = controller.signal, timeout = setTimeout(() => controller.abort(), 10000);
    let model, healthModel;
    const current = () => policy.apply(mine, generation, document.hidden);
    async function readPage() {
      model = await request(pageUrl(), {}, signal);
      if (!current()) return;
      const scroll = window.scrollY;
      if (page === 'overview') {
        if (healthModel && model.read_token !== healthModel.read_token) retryStatus = true;
        renderOverview(model, healthModel);
      }
      else if (page === 'positions' && !renderPositions(model.data)) return;
      else if (page === 'activity') renderActivity(model.data);
      else if (page === 'settings') renderSettings(model.data);
      else if (page === 'lot') renderLot(model.data);
      else if (page === 'basket') renderBasket(model.data);
      token = model.read_token; loaded = true; failures = 0;
      for (const button of document.querySelectorAll('[data-export]')) if (button.dataset.exporting !== 'true') button.disabled = false;
      showFields(null);
      set('portfolio-loaded-at', `Saved state read at ${localTime(model.assessment_at)}. Reload checks local saved state; it does not download candles.`);
      if ($('portfolio-reload').hidden) feedback(receiptNotice || 'Saved state loaded.');
      window.scrollTo({ top: scroll, behavior: 'auto' });
    }
    async function readStatus() {
      try {
        const result = await request(page === 'overview' ? '/api/portfolio/health' : '/api/portfolio/revision', {}, signal);
        if (!current()) return;
        healthModel = result;
        active = result.data.active_work;
        renderUpdater(result.data.market_updater);
        renderTradeHistory(result.data.completed_trade_history);
        retryStatus = page === 'overview' && model && model.read_token !== result.read_token;
        if (page === 'overview' && model) renderOverviewStatus(model, result);
      } catch (error) {
        if (!current()) return;
        retryStatus = true;
        updaterUnavailable();
        renderTradeHistory(null);
        set('portfolio-health', 'Work and source health unavailable. Reload to retry.');
        $('portfolio-reload').hidden = false;
      }
    }
    try {
      const [pageResult] = await Promise.allSettled([readPage(), readStatus()]);
      if (!current()) return;
      if (pageResult.status === 'rejected') throw pageResult.reason;
      if (retryStatus) {
        failures++;
        set('portfolio-health', 'Work and source health needs a fresh read. Reload to retry.');
        $('portfolio-reload').hidden = false;
      }
    } catch (error) {
      if (!policy.apply(mine, generation, document.hidden)) return;
      if (error.code === 'read_revision_conflict') {
        const q = policy.conflictQuery(location.search);
        history.replaceState(null, '', location.pathname + (q.size ? '?' + q : ''));
        pageToken = null; feedback('Portfolio changed; list refreshed with the same filters.');
        queueMicrotask(load); return;
      }
      failures++; feedback((loaded ? 'Saved state remains visible. ' : 'Saved state unavailable. ') + errorText(error));
      showFields(error.fields);
      $('portfolio-reload').hidden = false;
    } finally { clearTimeout(timeout); if (mine === generation) schedule(); }
  }
  async function poll() {
    if (document.hidden) return;
    const mine = ++generation; controller?.abort(); controller = new AbortController();
    const timeout = setTimeout(() => controller.abort(), 10000);
    try {
      const revision = await request('/api/portfolio/revision', {}, controller.signal);
      if (!policy.apply(mine, generation, document.hidden)) return;
      active = revision.data.active_work;
      renderUpdater(revision.data.market_updater);
      renderTradeHistory(revision.data.completed_trade_history);
      failures = 0;
      if (retryStatus || revision.read_token !== token) { queueMicrotask(load); return; }
    } catch (error) {
      if (!policy.apply(mine, generation, document.hidden)) return;
      updaterUnavailable(); renderTradeHistory(null); failures++; feedback('Saved state remains visible. ' + errorText(error)); $('portfolio-reload').hidden = false;
    } finally { clearTimeout(timeout); if (mine === generation) schedule(); }
  }
  async function mutate(kind, payload, button) {
    receiptNotice = '';
    const key = kind === 'control' ? 'control:' + payload.command : 'settings';
    const saved = uncertain.get(key) || payload; uncertain.set(key, saved);
    button.dataset.pending = 'true'; button.disabled = true;
    const abort = new AbortController(), timeout = setTimeout(() => abort.abort(), 10000);
    try {
      const result = await request('/api/portfolio/' + kind, { method: 'POST', headers: { 'Content-Type': 'application/json', 'X-CSRF-Token': csrf }, body: JSON.stringify(saved) }, abort.signal);
      uncertain.delete(key); if (kind === 'settings') dirty = false;
      receiptNotice = result.replayed ? 'Original receipt recovered.' : '';
      feedback(receiptNotice || 'Durable request acknowledged; cleanup may still be in progress.');
      await load();
    } catch (error) {
      if (error.status && error.status < 500) uncertain.delete(key);
      feedback(error.name === 'AbortError' || !error.status ? 'Acknowledgement uncertain. Check saved state or repeat the same command to recover its original receipt.' : error.message);
      showFields(error.fields);
      $('portfolio-reload').hidden = false;
    } finally { clearTimeout(timeout); button.dataset.pending = 'false'; button.disabled = false; if (control) updateControl(control); }
  }
  for (const button of document.querySelectorAll('[data-command]')) button.addEventListener('click', () => {
    if (!control) return;
    mutate('control', { command: button.dataset.command, portfolio_id: control.portfolio_id,
      expected_control_revision: control.control_revision, control_request_key: crypto.randomUUID() }, button);
  });
  const form = $('portfolio-filters');
  if (form) {
    for (const field of form.elements) if (field.name && !field.id) field.id = 'portfolio-filter-' + field.name;
    const syncForm = () => {
      const current = new URLSearchParams(location.search);
      for (const field of form.elements) if (field.name) field.value = current.get(field.name) || (field.name === 'sort' ? page === 'positions' ? 'signal_date_desc' : 'processed_desc' : field.name === 'date_basis' ? 'processed' : '');
      if ([...form.querySelectorAll('.portfolio-advanced [name]')].some(field => field.value)) form.querySelector('.portfolio-advanced').open = true;
    };
    syncForm();
    window.addEventListener('popstate', syncForm);
    form.addEventListener('submit', event => {
      event.preventDefault(); if (!form.reportValidity()) return;
      const q = new URLSearchParams();
      for (const [key, value] of new FormData(form)) if (value && !(key === 'date_basis' && value === 'processed') && !(key === 'sort' && value === (page === 'positions' ? 'signal_date_desc' : 'processed_desc'))) q.set(key, value);
      history.pushState(null, '', location.pathname + (q.size ? '?' + q : '')); pageToken = null; load();
    });
    $('portfolio-clear').addEventListener('click', () => { history.pushState(null, '', location.pathname); form.reset(); pageToken = null; load(); });
    for (const [id, delta] of [['portfolio-previous', -1], ['portfolio-next', 1]]) $(id).addEventListener('click', () => {
      if (!pagination) return;
      const q = new URLSearchParams(location.search); q.set('page', String(pagination.page + delta));
      history.pushState(null, '', location.pathname + '?' + q); pageToken = token; load();
    });
    $('portfolio-rows')?.addEventListener('click', event => {
      const button = event.target.closest('button[data-lot]'); if (!button) return;
      const id = button.dataset.lot; if (expanded.has(id)) expanded.delete(id); else expanded.add(id);
      button.setAttribute('aria-expanded', String(expanded.has(id)));
      $('lot-more-' + id).hidden = !expanded.has(id);
    });
  }
  const timeoutInput = $('portfolio-timeout');
  if (timeoutInput) {
    timeoutInput.addEventListener('input', () => { dirty = true; });
    $('portfolio-settings').addEventListener('submit', event => {
      event.preventDefault(); if (!settings || !$('portfolio-settings').reportValidity()) return;
      mutate('settings', { calculation_timeout_seconds: Number(timeoutInput.value),
        expected_operational_revision: settings.operational_revision, settings_request_key: crypto.randomUUID() }, event.submitter);
    });
  }
  for (const button of document.querySelectorAll('[data-export]')) button.addEventListener('click', async () => {
    button.dataset.exporting = 'true'; button.disabled = true;
    const format = button.dataset.export, q = new URLSearchParams(location.search);
    q.delete('page'); q.delete('page_size'); if (token) q.set('expected_read_token', token);
    let url;
    if (page === 'lot') url = '/api/portfolio/positions/' + lotId + '/export.json?' + q;
    else if (page === 'settings') url = '/api/portfolio/settings/export.json?' + q;
    else { q.set('entity', page); q.set('format', format); url = '/api/portfolio/export?' + q; }
    const abort = new AbortController(), timeout = setTimeout(() => abort.abort(), 30000);
    try {
      const response = await fetch(url, { credentials: 'same-origin', signal: abort.signal });
      if (!response.ok) { const body = await response.json(); throw new Error(body.error?.message || 'Export failed.'); }
      const blob = await response.blob(), href = URL.createObjectURL(blob);
      const name = response.headers.get('Content-Disposition')?.match(/filename="([^"]+)"/)?.[1] || `simulation-${page}.${format}`;
      const link = document.createElement('a'); link.href = href; link.download = name; link.click();
      setTimeout(() => URL.revokeObjectURL(href), 1000);
      feedback('Complete filtered export downloaded.');
    } catch (error) { feedback(errorText(error)); }
    finally { clearTimeout(timeout); button.dataset.exporting = 'false'; button.disabled = false; }
  });
  $('portfolio-reload').addEventListener('click', () => { receiptNotice = ''; $('portfolio-reload').hidden = true; load(); });
  document.addEventListener('visibilitychange', () => { clearTimeout(timer); if (document.hidden) { generation++; controller?.abort(); } else load(); });
  window.addEventListener('popstate', () => { pageToken = null; load(); });
  window.matchMedia('(max-width: 761px)').addEventListener('change', event => {
    document.querySelectorAll('.portfolio-more td').forEach(cell => { cell.colSpan = event.matches ? 4 : 7; });
  });
  load();
})();
