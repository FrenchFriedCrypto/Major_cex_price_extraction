"use strict";

// Standalone end-to-end test of the disposable loopback --matrix fixture.
// Uses installed Chrome with a brand-new profile and its native test protocol;
// does not attach to or change the user's browsing session.
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const { spawn } = require('node:child_process');
const sleep = ms => new Promise(resolve => setTimeout(resolve, ms));
const root = path.resolve(process.argv[2] || '');
const port = Number(process.argv[3]);
const permittedRoots = [path.resolve(__dirname, '../.work'), path.resolve(__dirname, '../../../../.tmp')];
assert(fs.existsSync(root) && permittedRoots.some(dir => fs.existsSync(dir) &&
  fs.realpathSync(root).startsWith(fs.realpathSync(dir) + path.sep)));
assert(Number.isInteger(port) && port > 1024 && port <= 65535);
const origin = `http://127.0.0.1:${port}`;
const updaterOnly = process.argv.includes('--updater-only');
const shortlistOnly = process.argv.includes('--shortlist-only');
const workspaceOnly = process.argv.includes('--workspace');
const deskOnly = process.argv.includes('--desk');
const chrome = process.argv.slice(4).find(arg => !['--updater-only', '--shortlist-only', '--desk', '--workspace'].includes(arg)) || 'C:\\Program Files\\Google\\Chrome\\Application\\chrome.exe';
const profile = path.join(root, 'owned-browser-profile');
assert(!fs.existsSync(profile));
fs.mkdirSync(profile);
const child = spawn(chrome, ['--headless=new', `--user-data-dir=${profile}`,
  '--remote-debugging-port=0', '--remote-debugging-address=127.0.0.1', '--no-first-run',
  '--no-default-browser-check', '--disable-background-networking', '--window-size=1280,1000', 'about:blank'],
{ windowsHide: true, stdio: 'ignore' });

async function until(predicate, label, timeout = 12000) {
  const end = Date.now() + timeout;
  while (Date.now() < end) {
    if (await predicate()) return;
    await sleep(70);
  }
  throw new Error(`Timed out: ${label}`);
}

class CDP {
  constructor(url) {
    this.ws = new WebSocket(url); this.id = 0; this.pending = new Map(); this.handlers = new Map();
    this.ready = new Promise((resolve, reject) => {
      this.ws.addEventListener('open', resolve, { once: true });
      this.ws.addEventListener('error', reject, { once: true });
    });
    this.ws.addEventListener('message', ({data}) => {
      const msg = JSON.parse(data);
      if (msg.id) {
        const p = this.pending.get(msg.id);
        if (p) { this.pending.delete(msg.id); clearTimeout(p.timer); msg.error ? p.reject(new Error(msg.error.message)) : p.resolve(msg.result); }
      } else for (const cb of this.handlers.get(msg.method) || []) cb(msg.params);
    });
  }
  async send(method, params = {}, timeout = 15000) {
    await this.ready;
    const id = ++this.id;
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => { this.pending.delete(id); reject(new Error(`CDP timeout ${method}`)); }, timeout);
      this.pending.set(id, {resolve, reject, timer});
      this.ws.send(JSON.stringify({id, method, params}));
    });
  }
  on(method, cb) { this.handlers.set(method, [...(this.handlers.get(method) || []), cb]); }
  close() { this.ws.close(); }
}

let browser, cdp;
async function main() {
  const devtools = path.join(profile, 'DevToolsActivePort');
  await until(() => fs.existsSync(devtools), 'fresh headless Chrome CDP port');
  const [debugPort, browserPath] = fs.readFileSync(devtools, 'utf8').trim().split(/\r?\n/);
  browser = new CDP(`ws://127.0.0.1:${debugPort}${browserPath}`);
  const targets = await (await fetch(`http://127.0.0.1:${debugPort}/json/list`)).json();
  const target = targets.find(t => t.type === 'page');
  assert(target);
  cdp = new CDP(target.webSocketDebuggerUrl);
  const evalPage = async expression => {
    const r = await cdp.send('Runtime.evaluate', {expression, awaitPromise: true, returnByValue: true}, 60000);
    if (r.exceptionDetails) throw new Error(r.exceptionDetails.exception?.description || r.exceptionDetails.text);
    return r.result.value;
  };
  const wait = (expression, label, timeout) => until(() => evalPage(expression), label, timeout);
  const text = id => evalPage(`document.getElementById(${JSON.stringify(id)})?.innerText || ''`);
  const click = selector => evalPage(`document.querySelector(${JSON.stringify(selector)}).click()`);
  const feedback = phrase => wait(`document.getElementById('portfolio-feedback')?.innerText.includes(${JSON.stringify(phrase)})`, phrase);
  const go = async (where, readyId) => {
    await cdp.send('Page.navigate', {url: origin + where});
    await wait(`location.pathname + location.search === ${JSON.stringify(where)} && document.readyState === 'complete' && document.getElementById('portfolio-loaded-at')?.innerText.includes('Saved state read at')`, `load ${where}`);
    if (readyId === 'portfolio-updater') await wait("!document.getElementById('portfolio-updater-details').hidden", 'independent updater response');
    if (readyId === 'portfolio-health') await wait("document.getElementById('portfolio-health').innerText.includes('admitted calculations')", 'matching health response');
    if (readyId) assert(await text(readyId));
  };
  if (workspaceOnly) {
    const errors = [];
    cdp.on('Runtime.exceptionThrown', e => errors.push(e.exceptionDetails.exception?.description || e.exceptionDetails.text));
    await cdp.send('Runtime.enable');
    const navigate = async route => {
      await cdp.send('Page.navigate', {url: origin + route});
      await wait(`location.pathname === ${JSON.stringify(route)} && document.readyState === 'complete'`, route);
    };
    await navigate('/portfolio');
    await click('.workspace-switch a[href="/research"]');
    await wait("location.pathname === '/research/spikescope/overview' && document.readyState === 'complete'", 'Research workspace landing');
    await navigate('/research/spikescope/results');
    assert.equal(await evalPage('document.querySelectorAll("a[href*=low-volume]").length'), 0);
    await click('#desk-destinations a[href="/research/dip/results"]');
    await wait("location.pathname === '/research/dip/results' && document.readyState === 'complete' && document.body.dataset.researchApp === 'dip'", 'equivalent Dip page');
    await click('[data-theme-choice=light]');
    for (const width of [1440, 390]) {
      await cdp.send('Emulation.setDeviceMetricsOverride', {width, height:900, deviceScaleFactor:1, mobile:false});
      await navigate('/signals');
      await wait("document.querySelector('#live-summary-section [data-expand-key] summary')", 'source facts');
      await click('#live-summary-section [data-expand-key] summary');
      await evalPage("document.querySelector('#live-summary-section [data-expand-key] summary').focus()");
      await evalPage("document.getElementById('summary-reload').click()");
      await wait("document.querySelector('#live-summary-section').getAttribute('aria-busy') === 'false'", 'summary refresh');
      assert.equal(await evalPage("document.querySelector('#live-summary-section [data-expand-key]').open"), true);
      assert.equal(await evalPage("document.activeElement.tagName"), 'SUMMARY');
      for (const app of ['spikescope','low-volatility','dip','crash-twap']) {
        await navigate('/live/' + app);
        const key = app === 'crash-twap' ? 'crash' : app;
        await click('#' + key + '-reload');
        await wait(`!document.querySelector('#${key}-reload').disabled && document.querySelector('#${key}-error').hidden`, app + ' stored refresh');
      }
      await navigate('/legacy');
      assert(await evalPage(`document.querySelector('a[href="/live/track/history"]') !== null`));
      if (width === 390) {
        await click('#desk-menu');
        assert.equal(await evalPage("document.querySelector('#desk-menu').getAttribute('aria-expanded')"), 'true');
        await cdp.send('Input.dispatchKeyEvent', {type:'keyDown',key:'Escape',code:'Escape',windowsVirtualKeyCode:27});
        assert(await evalPage("document.getElementById('desk-destinations').hidden && document.activeElement.id==='desk-menu'"));
      }
      const {data} = await cdp.send('Page.captureScreenshot', {format:'png'});
      fs.writeFileSync(path.join(root, 'legacy-light-' + width + '.png'), Buffer.from(data, 'base64'));
    }
    assert.deepEqual(errors, []);
    console.log('Workspace links, app tabs, four study refreshes, focus, disclosure and mobile Menu passed');
    return;
  }
  if (deskOnly) {
    const measures = [];
    const routes = [
      ['/portfolio', "document.querySelector('#portfolio-metrics[aria-busy=false]')"],
      ['/portfolio/positions', "document.querySelector('#portfolio-loaded-at')?.textContent.includes('read at')"],
      ['/signals', "document.querySelector('#live-summary-section')"],
      ['/live/dip', "document.querySelector('#dip-section')"],
      ['/research/spikescope/results?min_completed=0&min_worst=-100&min_stored_mean=-100&min_median=-100', "document.querySelector('#section table')"],
    ];
    for (const width of [1440, 390]) {
      await cdp.send('Emulation.setDeviceMetricsOverride', {width, height: 900, deviceScaleFactor: 1, mobile: false});
      for (const [route, ready] of routes) {
        for (const visit of ['first', 'repeat']) {
          await cdp.send('Page.navigate', {url: origin + route});
          await wait(`location.pathname + location.search === ${JSON.stringify(route)} && document.readyState === 'complete' && (${ready})`, route);
          measures.push(await evalPage(`(() => {
            const resources = performance.getEntriesByType('resource');
            const page = performance.getEntriesByType('navigation')[0];
            return {route: location.pathname, width: innerWidth, visit: '${visit}', ready_ms: performance.now(),
              requests: resources.length + 1, bytes: page.encodedBodySize + resources.reduce((n, r) => n + r.encodedBodySize, 0),
              overflow: document.documentElement.scrollWidth > innerWidth};
          })()`));
        }
        const {data} = await cdp.send('Page.captureScreenshot', {format: 'png'});
        fs.writeFileSync(path.join(root, route.split('?')[0].slice(1).replaceAll('/', '-') + '-' + width + '.png'), Buffer.from(data, 'base64'));
      }
    }
    fs.writeFileSync(path.join(root, 'desk.json'), JSON.stringify(measures, null, 2));
    assert(measures.every(m => !m.overflow), 'dashboard should fit the viewport');
    return;
  }
  const stage = async name => {
    const result = await evalPage(`(async () => {
      const response = await fetch('/__i10_fixture/' + ${JSON.stringify(name)}, {method:'POST',
        headers: {'X-CSRF-Token':document.querySelector('meta[name=csrf-token]').content}});
      return {status:response.status, body:await response.text()};
    })()`);
    assert.equal(result.status, 200, result.body);
    return JSON.parse(result.body);
  };
  const api = async endpoint => (await (await fetch(`${origin}/api/portfolio/${endpoint}`)).json()).data;
  const snap = async name => {
    const r = await cdp.send('Page.captureScreenshot', {format: 'png', captureBeyondViewport: false});
    fs.writeFileSync(path.join(root, name + '.png'), Buffer.from(r.data, 'base64'));
  };
  await cdp.send('Page.enable'); await cdp.send('Runtime.enable'); await cdp.send('Network.enable');
  await cdp.send('Accessibility.enable');
  // Observe actual browser scheduling without accelerating or replacing timers.
  await cdp.send('Page.addScriptToEvaluateOnNewDocument', {source: `(() => {
    const original = window.setTimeout; window.__i10Timers = [];
    window.setTimeout = function(fn, delay, ...args) {
      if ([3000, 6000, 10000, 30000, 60000, 120000].includes(delay)) {
        const record = {delay, scheduled: performance.now(), fired: null}; window.__i10Timers.push(record);
        return original.call(this, (...callArgs) => { record.fired = performance.now(); return fn(...callArgs); }, delay, ...args);
      }
      return original.call(this, fn, delay, ...args);
    };
  })()`});
  let rule = null, eventError = null;
  const requests = [], researchRequests = [];
  cdp.on('Network.requestWillBeSent', e => {
    if (e.request.url.startsWith(origin + '/api/portfolio/')) requests.push({url: e.request.url, method: e.request.method, at: Date.now()});
    if (e.request.url.startsWith(origin + '/api/research/')) researchRequests.push(e.request.url);
  });
  cdp.on('Fetch.requestPaused', e => {
    Promise.resolve().then(async () => {
      if (rule && await rule(e)) return;
      await cdp.send(e.responseStatusCode ? 'Fetch.continueResponse' : 'Fetch.continueRequest', {requestId: e.requestId});
    }).catch(error => { eventError = error; });
  });
  const assertNetwork = () => { if (eventError) throw eventError; };
  await cdp.send('Fetch.enable', {patterns: [{urlPattern: origin + '/api/portfolio/*', requestStage: 'Response'}]});
  async function verifyShortlist() {
    const base = '/api/research/spikescope';
    const batch = async () => (await fetch(origin + base + '/shortlists/batch')).json();
    const goResearch = async view => {
      const pathname = '/research/spikescope/' + view;
      // This deliberately tiny sweep has fewer observations than the default screen.
      const url = pathname + (view === 'results' ? '?min_completed=0&min_stored_mean=-100&min_median=-100&min_worst=-100' : '');
      await cdp.send('Page.navigate', {url: origin + url});
      await wait(`location.pathname + location.search === ${JSON.stringify(url)} && document.readyState === 'complete' && document.getElementById('freshness-label')?.innerText.includes('updated') && !document.getElementById('refresh').disabled`, `research ${view}`);
    };
    const waitForAction = async (condition, label) => {
      await wait(`!document.getElementById('error-banner').hidden || (${condition})`, label);
      assert.equal(await evalPage("document.getElementById('error-banner').hidden"), true, await text('error-banner'));
    };
    cdp.on('Page.javascriptDialogOpening', () => {
      cdp.send('Page.handleJavaScriptDialog', {accept: true}).catch(error => { eventError = error; });
    });
    await goResearch('results');
    await click('.bulk-shortlist-matching');
    await waitForAction("document.getElementById('toast').innerText.includes('Shortlisted') && !document.getElementById('refresh').disabled", 'shortlist research results');
    assert.equal((await batch()).count, 2);
    await goResearch('notes');
    await click('#publish-batch');
    await wait("document.getElementById('batch-confirm-dialog').open", 'confirmation dialog opened');
    await click('#batch-confirm-dialog .close-dialog');
    await wait("!document.getElementById('batch-confirm-dialog').open", 'cancel batch review');
    assert.equal((await batch()).shortlist_status.active, null);
    await click('#publish-batch');
    await click('#batch-confirm-form button[type=submit]');
    await waitForAction("document.getElementById('publish-batch')?.textContent.includes('already published')", 'publish and refresh notes');
    const published = await batch();
    assert.equal(published.shortlist_status.active.parameters.length, 2);
    assert.equal(published.already_published, true);
    await snap('spikescope-published');
    await click('.deactivate-shortlist');
    await waitForAction("!document.querySelector('.deactivate-shortlist') && !document.getElementById('publish-batch')?.disabled", 'deactivate and refresh notes');
    const deactivated = await batch();
    assert.equal(deactivated.shortlist_status.active, null);
    assert.equal(deactivated.shortlist_status.versions.length, 1);
    // A changed artifact invalidates an open confirmation; the action must
    // recover and leave the controls usable for a fresh review.
    await click('#publish-batch');
    await stage('remove-horizon');
    await click('#batch-confirm-form button[type=submit]');
    await wait("!document.getElementById('error-banner').hidden && !document.getElementById('refresh').disabled", 'stale batch rejected');
    assert.match(await text('error-banner'), /changed/i);
    assert.equal((await batch()).shortlist_status.active, null);
    await click('.mark-all-missing-candidates');
    await wait("document.getElementById('error-banner').hidden && document.querySelector('.mark-all-missing-candidates')?.disabled && !document.getElementById('publish-batch')?.disabled", 'missing identities cleaned and refreshed');
    const cleaned = await batch();
    assert.equal(cleaned.count, 1);
    const missing = await (await fetch(origin + base + '/annotation/' + encodeURIComponent('TESTUSDT|2|10|3'))).json();
    assert.equal(missing.state, 'candidate');
    assert(missing.tags.includes('Missing from current artifact'));
    await click('#publish-batch');
    await click('#batch-confirm-form button[type=submit]');
    await waitForAction("document.getElementById('publish-batch')?.textContent.includes('already published')", 'publish cleaned batch');
    assert.equal((await batch()).shortlist_status.active.parameters.length, 1);
    assert.equal((await batch()).shortlist_status.versions.length, 2);
    assertNetwork();
    console.log('SPIKESCOPE_SHORTLIST_BROWSER_PASS');
  }
  if (shortlistOnly) { await verifyShortlist(); return; }
  async function verifyUpdater() {
    await go('/portfolio', 'portfolio-updater');
    assert.match(await text('portfolio-updater-state'), /State: disabled/);
    assert.match(await text('portfolio-updater-targets'), /Disabled/);
    assert.equal(await evalPage("document.getElementById('portfolio-updater').getBoundingClientRect().top < innerHeight"), true);
    assert.equal(await evalPage("document.getElementById('portfolio-updater').compareDocumentPosition(document.getElementById('control-title')) & Node.DOCUMENT_POSITION_FOLLOWING"), 4);
    await stage('updater-running');
    await go('/portfolio', 'portfolio-updater');
    assert.match(await text('portfolio-updater-state'), /State: running/);
    assert.match(await text('portfolio-updater-current'), /Currently updating: Futures/);
    assert.match(await text('portfolio-updater-targets'), /Binance Futures.*Updating.*Binance Futures.*Waiting/s);
    assert.match(await text('portfolio-updater-attempt'), /UTC\+08/);
    assert.match(await text('portfolio-updater-next'), /08:10 UTC\+08/);
    await snap('updater-running-1280');
    // A portfolio read failure must not hide independent valid updater status.
    rule = async e => {
      if (!e.request.url.endsWith('/api/portfolio/overview')) return false;
      await cdp.send('Fetch.failRequest', {requestId:e.requestId, errorReason:'ConnectionClosed'});
      return true;
    };
    await cdp.send('Page.navigate', {url: origin + '/portfolio'});
    await feedback('Saved state unavailable');
    await wait("document.getElementById('portfolio-updater-state').innerText.includes('running')", 'updater independent of overview failure');
    rule = null;
    await go('/portfolio/settings', 'portfolio-updater');
    await evalPage("document.getElementById('portfolio-timeout').focus()");
    await stage('updater-next-running');
    await wait("document.getElementById('portfolio-updater-targets').innerText.includes('Completed')", 'background updater target poll', 12000);
    assert.match(await text('portfolio-updater-targets'), /Futures.*Completed.*12 successful symbol\/timeframe updates.*Futures.*Updating/s);
    assert.equal(await evalPage('document.activeElement.id'), 'portfolio-timeout');
    // A failed status read must explicitly label retained values as stale.
    rule = async e => {
      if (!e.request.url.endsWith('/api/portfolio/revision')) return false;
      await cdp.send('Fetch.failRequest', {requestId:e.requestId, errorReason:'ConnectionClosed'});
      return true;
    };
    await click('#portfolio-reload');
    await wait("!document.getElementById('portfolio-updater-read').hidden", 'stale updater status');
    assert.match(await text('portfolio-updater-read'), /last reported status/);
    assert.match(await text('portfolio-updater-current'), /Futures/);
    rule = null;
    await click('#portfolio-reload');
    await wait("document.getElementById('portfolio-updater-read').hidden", 'updater status recovered');
    await stage('updater-partial');
    await wait("document.getElementById('portfolio-updater-state').innerText.includes('partial')", 'background updater status poll', 12000);
    assert.match(await text('portfolio-updater-error'), /Fixture source lock unavailable/);
    assert.match(await text('portfolio-updater-targets'), /Futures.*Completed.*Futures.*Failed/s);
    await go('/portfolio', 'portfolio-updater');
    for (const width of [1280, 390]) {
      await cdp.send('Emulation.setDeviceMetricsOverride', {width, height:900, deviceScaleFactor:1, mobile:width < 800});
      await wait(`window.innerWidth <= ${width + 1}`, 'updater responsive layout');
      await evalPage("document.getElementById('updater-title').scrollIntoView()");
      assert.equal(await evalPage("document.getElementById('portfolio-updater').scrollWidth <= document.getElementById('portfolio-updater').clientWidth"), true);
      await snap('updater-partial-' + width);
    }
    await cdp.send('Emulation.clearDeviceMetricsOverride');
    await stage('updater-failed');
    await go('/portfolio', 'portfolio-updater');
    assert.match(await text('portfolio-updater-state'), /State: failed/);
    await stage('updater-successful');
    await go('/portfolio', 'portfolio-updater');
    assert.match(await text('portfolio-updater-state'), /State: successful/);
    assert.match(await text('portfolio-updater-success'), /UTC\+08/);
    assert.match(await text('portfolio-updater'), /Execution status is separate from actual candle freshness/);
    await click('[data-theme-choice=dark]');
    await wait("document.documentElement.dataset.theme === 'dark'", 'updater dark theme');
    await snap('updater-successful-dark');
    await click('[data-theme-choice=light]');
    await wait("document.documentElement.dataset.theme === 'light'", 'updater light theme');
    await snap('updater-successful-light');
    assertNetwork();
    console.log('Prominent updater status, independent reads, target progress, stale/read recovery, focus and responsive display passed');
  }
  if (updaterOnly) { await verifyUpdater(); console.log('UPDATER_BROWSER_PASS'); return; }
  for (const appId of ['spikescope']) {
    const where = `/research/${appId}/overview`;
    const start = researchRequests.length;
    await cdp.send('Page.navigate', {url: origin + where});
    await wait(`location.pathname === ${JSON.stringify(where)} && document.readyState === 'complete' && document.getElementById('freshness-label')?.innerText.includes('updated')`, `load ${appId} research`);
    assert.equal(await evalPage("document.getElementById('polling') === null"), true);
    assert.match(await text('refresh'), /Refresh/);
    const initial = researchRequests.slice(start);
    assert(initial.some(url => url.includes('/section/overview')));
    assert(initial.every(url => !url.includes('/fingerprint')));
    assert.equal(await evalPage('window.__i10Timers.some(t => t.delay === 30000)'), false);
    await wait("!document.getElementById('refresh').disabled", 'initial Research load completed');
    await evalPage("document.getElementById('refresh').focus()");
    assert.equal(await evalPage('document.activeElement.id'), 'refresh');
    await cdp.send('Input.dispatchKeyEvent', {type:'keyDown',key:'Enter',code:'Enter',windowsVirtualKeyCode:13,text:'\r',unmodifiedText:'\r'});
    await cdp.send('Input.dispatchKeyEvent', {type:'keyUp',key:'Enter',code:'Enter',windowsVirtualKeyCode:13});
    await until(() => researchRequests.length > start + initial.length, `manual ${appId} refresh`);
    await wait("!document.getElementById('refresh').disabled", 'manual refresh completed');
    assert(researchRequests.slice(start).every(url => !url.includes('/fingerprint')));
    await snap('manual-research-' + appId);
  }
  console.log('Research manual keyboard refresh and absence of dataset polling passed');
  let delayedHealth;
  rule = async event => {
    if (!event.request.url.endsWith('/api/portfolio/health')) return false;
    delayedHealth = event.requestId;
    return true;
  };
  await go('/portfolio', 'portfolio-control-state');
  await until(() => delayedHealth, 'held health response');
  assert.match(await text('portfolio-metrics'), /Signal events/);
  await cdp.send('Fetch.failRequest', {requestId:delayedHealth, errorReason:'ConnectionClosed'});
  await wait("!document.getElementById('portfolio-reload').hidden", 'health retry action');
  assert.match(await text('portfolio-metrics'), /Signal events/);
  rule = null;
  await go('/portfolio', 'portfolio-control-state');
  assert.match(await text('portfolio-control-state'), /has not started/);
  assert.equal(await evalPage("document.querySelector('[data-command=start]').disabled"), false);
  assert.equal(await evalPage("document.querySelector('[role=status]').getAttribute('aria-live')"), 'polite');
  let ax = (await cdp.send('Accessibility.getFullAXTree')).nodes;
  assert(ax.some(node=>node.role?.value==='link' && node.name?.value==='Skip to portfolio content'));
  assert(ax.some(node=>node.role?.value==='status' && node.properties?.some(p=>p.name==='live'&&p.value?.value==='polite')));
  await cdp.send('Input.dispatchKeyEvent', {type: 'keyDown', key: 'Tab', code: 'Tab', windowsVirtualKeyCode: 9});
  await cdp.send('Input.dispatchKeyEvent', {type: 'keyUp', key: 'Tab', code: 'Tab', windowsVirtualKeyCode: 9});
  assert.equal(await evalPage('document.activeElement.textContent.trim()'), 'Skip to portfolio content');
  await click('[data-command=start]');
  await wait("document.getElementById('portfolio-control-state').innerText.includes('Running.')", 'explicit Start');
  await wait("document.getElementById('portfolio-overview-state').innerText.includes('No published parameters')", 'matching health for started simulation');
  await stage('publish'); await stage('capture');
  await go('/portfolio/positions', 'portfolio-summary');
  const rows = (await api('positions')).rows;
  const apps = [...new Set(rows.map(r => r.app_id))].sort();
  assert.deepEqual(apps, ['crash-twap', 'dip', 'low-volatility', 'spikescope']);
  for (const app of apps) {
    await go(`/portfolio/positions?app_id=${app}`, 'portfolio-summary');
    assert.match(await text('portfolio-rows'), new RegExp(app));
    const row = rows.find(r => r.app_id === app);
    await go(`/portfolio/positions/${row.lot_id}`, 'portfolio-detail-values');
    assert.match(await text('portfolio-detail-values'), new RegExp(app));
    assert.match(await text('portfolio-legs'), /buy/);
    assert.match(await text('portfolio-legs'), /sell/);
    await click('#portfolio-detail details summary');
    assert.match(await text('portfolio-evidence'), /manifest_id/);
    await snap('selected-' + app);
  }
  console.log('Four actual selected lot/detail journeys passed');
  await stage('all-source-error');
  for (const application of apps.filter(a=>a!=='crash-twap')) {
    await go(`/portfolio/positions?app_id=${application}`,'portfolio-summary');
    assert.match(await text('portfolio-rows'), /last-known check error/);
    await snap('source-error-'+application);
  }
  await stage('all-source-recover');
  const recovered=(await api('positions')).rows;
  assert(recovered.filter(r=>r.position_state==='open').every(r=>r.evaluation_state==='ok'&&r.price_state==='current'));
  await go('/portfolio/positions', 'portfolio-summary');
  ax=(await cdp.send('Accessibility.getFullAXTree')).nodes;
  const descriptions=ax.filter(n=>n.role?.value==='button'&&n.name?.value?.startsWith('More values for')).map(n=>n.name.value);
  assert.equal(descriptions.length,rows.length);
  assert.equal(new Set(descriptions).size,rows.length);
  assert(ax.some(n=>n.role?.value==='columnheader'&&n.name?.value?.toLowerCase().includes('asset / app / signal')));
  assert(ax.some(n=>n.role?.value==='table'&&n.name?.value?.toLowerCase().includes('current saved lots')));
  for (const width of [390, 760, 1280]) {
    await cdp.send('Emulation.setDeviceMetricsOverride', {width, height: 900, deviceScaleFactor: 1, mobile: width < 800});
    await wait(`matchMedia('(max-width: 761px)').matches === ${width < 800} && [...document.querySelectorAll('.portfolio-more td')].every(cell => cell.colSpan === ${width < 800 ? 4 : 7})`, `responsive layout settled at ${width}`);
    assert(await evalPage('document.documentElement.scrollWidth <= innerWidth + 1'), `horizontal page overflow at ${width}`);
    if (width < 800) {
      await click('#portfolio-rows button');
      assert(await evalPage("document.querySelector('.portfolio-more:not([hidden])') !== null"));
      assert.equal(await evalPage("document.querySelector('.portfolio-more:not([hidden]) td').colSpan"),4);
      await evalPage("document.querySelector('#portfolio-rows tr').scrollIntoView({block:'start'})");
      await snap(`positions-${width}`);
      await click('#portfolio-rows button');
    }
  }
  await cdp.send('Emulation.clearDeviceMetricsOverride');
  await stage('queue');
  await go('/portfolio', 'portfolio-health');
  assert.match(await text('portfolio-health'), /1 admitted calculations/);
  await wait('window.__i10Timers.some(t => t.delay === 3000 && t.fired !== null)', 'actual active 3-second poll', 7000);
  // Real tab activation (not a fabricated visibilitychange event).
  const other = await browser.send('Target.createTarget', {url: 'about:blank'});
  await browser.send('Target.activateTarget', {targetId: other.targetId});
  await wait('document.hidden', 'backgrounded real browser tab');
  const hiddenCount = requests.length;
  await sleep(3800);
  assert.equal(requests.length, hiddenCount, 'hidden tab must not poll');
  await browser.send('Target.activateTarget', {targetId: target.id});
  await wait('!document.hidden', 'foreground browser tab');
  await until(() => requests.length > hiddenCount, 'immediate foreground reload');
  await browser.send('Target.closeTarget', {targetId: other.targetId});
  await feedback('Saved state loaded');
  assertNetwork();
  console.log('Active 3-second revision polling and real visibility pause/resume passed');

  // Drop the first real Pause response after the durable server commit.
  const bodies = [];
  rule = async e => {
    if (e.request.method !== 'POST' || !e.request.url.endsWith('/control')) return false;
    bodies.push(e.request.postData);
    if (bodies.length === 1) {
      await cdp.send('Fetch.failRequest', {requestId: e.requestId, errorReason: 'ConnectionClosed'});
      return true;
    }
    return false;
  };
  await click('[data-command=pause]');
  await feedback('Acknowledgement uncertain');
  assert.equal((await api('revision')).control.control_state, 'paused');
  await click('#portfolio-reload');
  await wait("document.getElementById('portfolio-control-state').innerText.includes('Paused.')", 'paused state read before receipt replay');
  assert.equal(await evalPage("document.querySelector('[data-command=pause]').disabled"), false);
  await click('[data-command=pause]');
  await feedback('Original receipt recovered');
  await wait("document.getElementById('portfolio-control-state').innerText.includes('Paused.')", 'recovered Pause receipt');
  assert.equal(bodies.length, 2); assert.equal(bodies[0], bodies[1]);
  rule = null; assertNetwork();
  await click('[data-command=resume]');
  await wait("document.getElementById('portfolio-control-state').innerText.includes('Running.')", 'Resume');
  await go('/portfolio/settings', 'portfolio-settings-state');
  assert.match(await text('portfolio-backup'), /SQLite database only/);
  assert.deepEqual((await api('settings')).backup, {kind:'sqlite_only',full_bundle:false});
  await evalPage("const el = document.getElementById('portfolio-timeout'); el.focus(); el.value = '45'; el.dispatchEvent(new Event('input', {bubbles:true}));");
  // A second legitimate client updates operational settings while the editor is dirty.
  const response = await evalPage(`(async () => {
      const current = (await (await fetch('/api/portfolio/settings')).json()).data.operational;
      return (await fetch('/api/portfolio/settings', {method:'POST', headers:{'Content-Type':'application/json','X-CSRF-Token':document.querySelector('meta[name=csrf-token]').content},
        body:JSON.stringify({calculation_timeout_seconds:55, expected_operational_revision:current.operational_revision,settings_request_key:crypto.randomUUID()})})).status;
    })()`);
  assert.equal(response,200);
  await click('#portfolio-settings button[type=submit]');
  await wait("!document.getElementById('portfolio-reload').hidden", 'settings conflict');
  assert.equal(await evalPage("document.getElementById('portfolio-timeout').value"),'45');
  await click('#portfolio-reload');
  await wait("document.getElementById('portfolio-settings-state').innerText.includes('55 seconds')", 'settings revision reload');
  assert.equal(await evalPage("document.getElementById('portfolio-timeout').value"),'45');
  await click('#portfolio-settings button[type=submit]');
  await wait("document.getElementById('portfolio-settings-state').innerText.includes('45 seconds')", 'saved dirty edit');
  // A controlled validation response exercises the actual accessible summary,
  // without changing the server's valid settings or bypassing HTML validation.
  await cdp.send('Fetch.enable', {patterns: [{urlPattern:origin+'/api/portfolio/settings',requestStage:'Request'},
    {urlPattern: origin+'/api/portfolio/*',requestStage:'Response'}]});
  rule = async e => {
    if (e.request.method !== 'POST' || !e.request.url.endsWith('/settings') || e.responseStatusCode) return false;
    await cdp.send('Fetch.fulfillRequest',{requestId:e.requestId,responseCode:422,
      responseHeaders:[{name:'Content-Type',value:'application/json'}],
      body:Buffer.from(JSON.stringify({error:{code:'invalid_body',message:'Review the timeout.',
        field_errors:[{field:'calculation_timeout_seconds',message:'Enter a whole number of seconds.'}]}})).toString('base64')});
    return true;
  };
  await click('#portfolio-settings button[type=submit]');
  await wait("!document.getElementById('portfolio-errors').hidden && document.querySelector('#portfolio-errors a')?.hash === '#portfolio-timeout'", 'accessible field error summary');
  assert.equal((await api('settings')).operational.calculation_timeout_seconds,45);
  await snap('field-error-summary');
  rule=null;
  await cdp.send('Fetch.enable', {patterns:[{urlPattern:origin+'/api/portfolio/*',requestStage:'Response'}]});
  console.log('Lost acknowledgement exact-key replay and concurrent settings conflict/dirty editor passed');

  // Delay an older real filtered response and submit a newer filter in the browser.
  await go('/portfolio/positions', 'portfolio-summary');
  let held = null;
  rule = async e => {
    if (e.request.url.includes('symbol=ABSENTUSDT')) { held = e.requestId; return true; }
    return false;
  };
  const filter = symbol => evalPage(`document.querySelector('[name=symbol]').value = ${JSON.stringify(symbol)}; document.getElementById('portfolio-filters').requestSubmit()`);
  await filter('ABSENTUSDT'); await until(() => held, 'old filtered response intercepted');
  await filter('TESTUSDT');
  await wait("document.getElementById('portfolio-rows').innerText.includes('TESTUSDT') && location.search.includes('TESTUSDT')", 'newer filtered view');
  try { await cdp.send('Fetch.continueResponse', {requestId: held}); } catch { /* browser already aborted old generation */ }
  rule = null; await sleep(250);
  assert.match(await text('portfolio-rows'), /TESTUSDT/);
  assert.equal(await evalPage("document.getElementById('portfolio-empty').hidden"),true);
  // Slow real response reaches the actual ten-second timeout, not fake timers.
  held = null;
  rule = async e => {
    if (e.request.url.includes('/positions?')) { held = e.requestId; return true; }
    return false;
  };
  await filter('TESTUSDT'); await until(() => held, 'slow response intercepted');
  await feedback('Read timed out');
  assert.match(await text('portfolio-rows'), /TESTUSDT/);
  assert(await evalPage('window.__i10Timers.some(t => t.delay === 10000 && t.fired - t.scheduled >= 9900)'));
  rule = null;
  try { await cdp.send('Fetch.continueResponse', {requestId: held}); } catch { }
  await click('#portfolio-reload');
  await feedback('Saved state loaded');
  await cdp.send('Page.navigate',{url:origin+'/portfolio/positions?app_id=dip&page=2&expected_read_token='+ '0'.repeat(64)});
  await wait("location.search === '?app_id=dip' && document.getElementById('portfolio-rows')?.innerText.includes('dip')", 'real stale-read conflict preserves filter');
  console.log('Old-response cancellation, newer generation and real ten-second abort passed');

  // Let the actual queued producer and maintenance work finish, then inspect
  // the native partial and closed states in this same running browser.
  await stage('hold');
  await go('/portfolio','portfolio-control-state');
  assert.match(await text('portfolio-control-state'),/Paused\./);
  assert.doesNotMatch(await text('portfolio-health'),/held outputs/);
  assert.equal((await api('health')).pending_ingestion_count, undefined);
  await snap('interrupted-native-output');
  await click('[data-command=resume]');
  await wait("document.getElementById('portfolio-control-state').innerText.includes('Running.')",'discarded result Resume');
  await stage('catchup');
  await go('/portfolio','portfolio-issues');
  assert.match(await text('portfolio-issues'),/no selected signal|input unavailable/);
  await stage('later');
  await go('/portfolio/positions', 'portfolio-summary');
  let after = (await api('positions')).rows;
  const partial = after.find(r => r.app_id === 'crash-twap' && r.symbol === 'AAAUSDT');
  assert.equal(partial.filled_buy_count,2);
  await go(`/portfolio/positions/${partial.lot_id}`, 'portfolio-detail-values');
  assert.match(await text('portfolio-detail-values'), /Open.*2 of 3 buys filled/);
  await stage('error');
  await go('/portfolio/positions','portfolio-summary');
  assert.match(await text('portfolio-rows'),/last-known check error/);
  await snap('source-check-error');
  await stage('source-recover');
  await stage('stale');
  await go('/portfolio/positions', 'portfolio-summary');
  after = (await api('positions')).rows;
  assert.equal(after.find(r => r.symbol === 'BBBUSDT').position_state,'unfilled');
  assert.match(await text('portfolio-rows'), /Completed without entry/);
  await go(`/portfolio/positions/${partial.lot_id}`, 'portfolio-detail-values');
  assert.match(await text('portfolio-detail-values'), /stale/);
  assert.match(await text('portfolio-detail-values'), /2026-12-08/);
  await snap('stale-original-exit');
  await go('/portfolio/positions?position_state=open', 'portfolio-summary');
  await evalPage(`document.querySelector('a[data-lot="${partial.lot_id}"]').focus()`);
  await stage('exit');
  // Automatic polling must not remove a currently focused row when it exits.
  await wait("document.getElementById('portfolio-feedback').innerText.includes('focused row')", 'focused row removal deferred', 35000);
  assert.equal(await evalPage('document.activeElement.dataset.lot'),partial.lot_id);
  assert(await evalPage('window.__i10Timers.some(t => t.delay === 30000 && t.fired - t.scheduled >= 29900)'));
  // Move focus intentionally before refreshing the now-empty open cohort.
  await evalPage("document.getElementById('portfolio-reload').focus(); document.getElementById('portfolio-reload').click()");
  await wait("!document.getElementById('portfolio-empty').hidden", 'completed open cohort');
  await go('/portfolio/positions?position_state=closed', 'portfolio-summary');
  after = (await api('positions?position_state=closed')).rows;
  assert.deepEqual([...new Set(after.map(r=>r.app_id))].sort(), apps);
  for (const app of apps) {
    const row = after.find(r=>r.app_id===app);
    await go(`/portfolio/positions/${row.lot_id}`, 'portfolio-detail-values');
    assert.match(await text('portfolio-detail-values'), /Closed/);
    assert.match(await text('portfolio-fills'), /sell/);
    await snap('closed-' + app);
  }
  await go('/portfolio', 'portfolio-health');
  await wait('window.__i10Timers.some(t => t.delay === 30000)', 'idle 30-second schedule');
  // Two actual HTTP failures leave the old page and schedule increasing retry intervals.
  rule = async e => {
    if (e.request.url.endsWith('/overview')) {
      await cdp.send('Fetch.failRequest', {requestId:e.requestId, errorReason:'ConnectionClosed'}); return true;
    }
    return false;
  };
  await evalPage("document.getElementById('portfolio-reload').click()");
  await wait('window.__i10Timers.some(t => t.delay === 60000)', '60-second failed idle schedule');
  await click('#portfolio-reload');
  await wait('window.__i10Timers.some(t => t.delay === 120000)', '120-second capped idle schedule');
  rule = null;
  await click('#portfolio-reload'); await feedback('Saved state loaded');
  await cdp.send('Network.emulateNetworkConditions',{offline:true,latency:0,downloadThroughput:-1,uploadThroughput:-1});
  await evalPage("document.getElementById('portfolio-reload').click()");
  await feedback('Saved state remains visible');
  assert.match(await text('portfolio-metrics'),/Signal events/);
  await cdp.send('Network.emulateNetworkConditions',{offline:false,latency:0,downloadThroughput:-1,uploadThroughput:-1});
  await click('#portfolio-reload'); await feedback('Saved state loaded');
  await click('[data-command=stop]');
  await wait("/Stopping|Stopped/.test(document.getElementById('portfolio-control-state').innerText)", 'durable Stop acknowledgement');
  await stage('tick');
  await go('/portfolio', 'portfolio-control-state');
  assert.match(await text('portfolio-control-state'), /Stopped\./);
  console.log('Closed four-study, partial/stale/unfilled, focus deferral and retry schedule passed');
  await verifyUpdater();
  assertNetwork();
  console.log('I10_BROWSER_MATRIX_PASS');
}

main().catch(error => { console.error(error); process.exitCode = 1; }).finally(async () => {
  if (browser) { try { await browser.send('Browser.close'); } catch { } }
  if (cdp) cdp.close(); if (browser) browser.close();
  await sleep(400);
  if (child.exitCode === null && !child.killed) child.kill();
});
