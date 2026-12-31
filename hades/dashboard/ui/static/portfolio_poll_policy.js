"use strict";

// Pure UI decisions shared by the browser controller and focused Node checks.
const PortfolioPollPolicy = Object.freeze({
  delay(active, failures, hidden) {
    if (hidden) return null;
    const base = active ? 3000 : 30000;
    return failures ? Math.min(120000, base * 2 ** Math.min(failures, 8)) : base;
  },
  apply(generation, current, hidden) {
    return !hidden && generation === current;
  },
  replaceEditor(dirty, focused) {
    return !dirty && !focused;
  },
  conflictQuery(search) {
    const params = new URLSearchParams(search);
    params.delete('page');
    params.delete('expected_read_token');
    return params;
  },
});

if (typeof module !== 'undefined' && module.exports) module.exports = PortfolioPollPolicy;
else globalThis.PortfolioPollPolicy = PortfolioPollPolicy;
