/* Pure report calculations. Node tests and the browser use the same contracts. */
(function (root) {
  'use strict';
  const FULL = 'full_sample_retrospective';
  const finite = value => typeof value === 'number' && Number.isFinite(value);
  const mean = values => values.length ? values.reduce((a, b) => a + b, 0) / values.length : null;
  function quantile(sorted, q) {
    if (!sorted.length) return null;
    const index = (sorted.length - 1) * q, lo = Math.floor(index), hi = Math.ceil(index);
    return sorted[lo] + (sorted[hi] - sorted[lo]) * (index - lo);
  }
  function group(rows, key) {
    const result = new Map();
    for (const row of rows) {
      const value = key(row);
      if (!result.has(value)) result.set(value, []);
      result.get(value).push(row);
    }
    return result;
  }
  function scopeMatches(row, scope, columns) {
    if (scope === FULL) return true;
    if (/^\d{4}$/.test(scope)) return row[columns.date].slice(0, 4) === scope;
    return row[columns.split] === scope && row[columns.purged] === false;
  }
  function scenario(row, columns) {
    return JSON.stringify(['cohort', 'exit_mode', 'fee_bps', 'slippage_bps'].map(k => row[columns[k]]));
  }
  function select(rows, filters, columns) {
    return rows.filter(row => row[columns.horizon] === filters.horizon &&
      scenario(row, columns) === filters.scenario && scopeMatches(row, filters.scope, columns) &&
      (!filters.symbol || row[columns.symbol] === filters.symbol) &&
      (!filters.label || row[columns.label] === filters.label));
  }
  function summarize(rows, columns) {
    const completed = rows.filter(r => r[columns.outcome_status] === 'closed' && finite(r[columns.return_pct]));
    const values = completed.map(r => r[columns.return_pct]).sort((a, b) => a - b);
    const symbolRows = group(completed, r => r[columns.symbol]);
    const symbolMeans = [...symbolRows.values()].map(rs => mean(rs.map(r => r[columns.return_pct])));
    const counts = [...symbolRows.values()].map(rs => rs.length);
    return {
      total: rows.length, n: values.length, unresolved: rows.length - values.length,
      mean: mean(values), median: quantile(values, .5), p05: quantile(values, .05),
      worst: values.length ? values[0] : null, best: values.length ? values[values.length - 1] : null,
      win: values.length ? 100 * values.filter(v => v > 0).length / values.length : null,
      equalSymbol: mean(symbolMeans), symbols: symbolRows.size,
      positiveSymbols: symbolMeans.filter(v => v > 0).length,
      largestSymbolShare: values.length ? 100 * Math.max(...counts) / values.length : null,
      withoutBest: values.length > 1 ? mean(values.slice(0, -1)) : null,
      values, completed,
    };
  }
  function studyStats(rows, definitions, columns) {
    const groups = group(rows, r => r[columns.label]);
    return definitions.map(d => ({...d, ...summarize(groups.get(d.label) || [], columns)}));
  }
  function studyGroups(definitions, config) {
    const active = d => Object.keys(d.switches).filter(c => d.switches[c]).sort();
    const subset = d => active(d).join(' + ');
    const soloLabel = d => {
      const c = active(d)[0], p = d.resolved_parameters[c];
      const params = [p.window + 'd', p.discount_pct + '% discount'];
      if (p.bin_fraction !== undefined) params.push((100*p.bin_fraction) + '% bins');
      if (p.uptick_days !== undefined) params.push(p.uptick_days + 'd uptick');
      if (p.alarm_h !== undefined) params.push((100*Math.expm1(p.alarm_h)).toFixed(0) + '% alarm');
      return c + ' alone | v' + d.variants[c] + ' (' + params.join(', ') + ')';
    };
    const title = d => {
      if (d.label === 'combined') return (subset(d) || 'No enabled indicators') + ' (configured rule)';
      if (d.study_role === 'solo') return soloLabel(d);
      if (d.study_role === 'candidate_removal') return (subset(d) || 'No enabled indicators') + ' (without ' + d.label.slice(8) + ')';
      if (d.study_role === 'neighbor') return (subset(d) || 'No enabled indicators') + ' | ' + d.label.replace('neighbor_', '').replace('_v',' v');
      if (d.study_role === 'combined') return subset(d);
      return ({eligible_days:'Eligible-day baseline', existing_low_volatility:'Existing low-volatility control',
        same_estimator_dip:'Simple discount control'}[d.label] || d.label);
    };
    // A configured rule or removal may already represent a subset. Present
    // exactly one canonical option for each tested subset, but retain every
    // duplicate diagnostic, solo variant and control as its own selectable study.
    const canonical = new Map();
    const priorities = {combined:0, solo:1, candidate_removal:2};
    const eligible = definitions.filter(d => d.study_role in priorities && active(d).length &&
      active(d).every(c => d.variants[c] === config.variants[c]));
    eligible.sort((a,b) => priorities[a.study_role]-priorities[b.study_role] ||
      Number(b.label === 'combined')-Number(a.label === 'combined') || a.label.localeCompare(b.label));
    for (const d of eligible) if (!canonical.has(subset(d))) canonical.set(subset(d),d);
    const core = [...canonical.values()].sort((a,b)=>active(a).length-active(b).length ||
      subset(a).localeCompare(subset(b)));
    const included = new Set(core.map(d=>d.label));
    const remaining = definitions.filter(d=>!included.has(d.label));
    const variants = remaining.filter(d=>d.study_role==='solo').sort((a,b)=>a.label.localeCompare(b.label));
    const others = remaining.filter(d=>d.study_role!=='solo').sort((a,b)=>a.label.localeCompare(b.label));
    return [
      {title:`Indicator subsets (${core.length})`, options:core.map(d=>[d.label,title(d)])},
      {title:`Additional solo variants (${variants.length})`, options:variants.map(d=>[d.label,title(d)])},
      {title:`Removals, neighbors and controls (${others.length})`, options:others.map(d=>[d.label,title(d)])},
    ].filter(g=>g.options.length);
  }
  function scenarioOptions(config) {
    const options = [['event', 'close_mark', null, null]];
    for (const exit of config.exit_modes) {
      for (const fee of config.fee_bps) for (const slip of config.slippage_bps) {
        options.push(['matched_entries', exit, fee, slip]);
      }
      const zero = config.fee_bps.length === 1 && config.fee_bps[0] === 0 &&
        config.slippage_bps.length === 1 && config.slippage_bps[0] === 0;
      options.push(['one_position_replay', exit, zero ? 0 : 10, zero ? 0 : 5]);
    }
    return options;
  }
  function matchedComparisons(rows, filters, columns) {
    const matching = rows.filter(r => r[columns.horizon] === filters.horizon &&
      scenario(r, columns) === filters.scenario && r[columns.scope] === filters.scope &&
      (columns.combined_label === undefined ? 'combined' : r[columns.combined_label]) === (filters.label || 'combined') &&
      (!filters.symbol || r[columns.symbol] === filters.symbol));
    return [...group(matching, r => r[columns.control])].map(([label, rs]) => {
      const pairs = rs.filter(r => finite(r[columns.control_excess_pp]));
      const baselines = rs.filter(r => finite(r[columns.eligible_day_excess_pp]));
      return {label, n: pairs.length,
        excess: mean(pairs.map(r => r[columns.control_excess_pp])),
        baselineN: baselines.length,
        baselineExcess: mean(baselines.map(r => r[columns.eligible_day_excess_pp])),
        combinedN: pairs.reduce((n, r) => n + r[columns.combined_completed], 0),
        controlN: pairs.reduce((n, r) => n + r[columns.control_completed], 0)};
    });
  }
  function csvCell(value) {
    if (value === null || value === undefined) return '';
    let text = String(value);
    // Protect strings, while preserving real signed numeric returns as numbers.
    if (typeof value === 'string' && /^[=+\-@\t\r\n]/.test(text)) text = "'" + text;
    return '"' + text.replaceAll('"', '""') + '"';
  }
  const api = {FULL, finite, mean, quantile, group, scopeMatches, scenario, select,
    summarize, studyStats, studyGroups, scenarioOptions, matchedComparisons, csvCell};
  if (typeof module !== 'undefined' && module.exports) module.exports = api;
  else root.FairValueAnalytics = api;
})(typeof globalThis !== 'undefined' ? globalThis : this);
