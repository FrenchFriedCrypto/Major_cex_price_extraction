'use strict';

// Canvas libraries need resolved colors; SVG/CSS charts use the same tokens
// directly. Update existing charts without refetching data or resetting zoom.
window.HadesCharts = (() => {
  const color = name => getComputedStyle(document.documentElement).getPropertyValue(`--${name}`).trim();
  function options(profile = 'viewer') {
    return {
      layout: {background: {type: 'solid', color: color(`${profile}-canvas-bg`)}, textColor: color(`${profile}-canvas-text`),
        ...(profile === 'crash' ? {} : {attributionLogo: false}),
        ...(profile === 'viewer' ? {panes: {separatorColor: color('canvas-border'), separatorHoverColor: color('canvas-separator-hover')}} : {})},
      grid: {vertLines: {color: color(`${profile}-canvas-grid`)}, horzLines: {color: color(`${profile}-canvas-grid`)}},
      timeScale: {borderColor: color(`${profile}-canvas-border`)}, rightPriceScale: {borderColor: color(`${profile}-canvas-border`)},
      crosshair: {vertLine: {color: color(`${profile}-crosshair`), labelBackgroundColor: color(`${profile}-label-bg`)},
        horzLine: {color: color(`${profile}-crosshair`), labelBackgroundColor: color(`${profile}-label-bg`)}},
    };
  }
  function candles(profile = 'viewer') {
    const buy = color(profile === 'crash' ? 'crash-candle-buy' : 'chart-buy');
    const sell = color(profile === 'crash' ? 'crash-candle-sell' : 'chart-sell');
    return {upColor: buy, downColor: sell, wickUpColor: buy, wickDownColor: sell, borderUpColor: buy, borderDownColor: sell};
  }
  function follow(chart, profile = 'viewer', updateSeries = () => {}) {
    const update = () => { chart.applyOptions(options(profile)); updateSeries(); };
    update();
    window.addEventListener('hades:themechange', update);
    return () => window.removeEventListener('hades:themechange', update);
  }
  return {color, options, candles, follow};
})();
