// Opt-in browser smoke test for the web UI: drives a real headless Chromium against a running lgd.
//   node tests/ui/browser.mjs http://127.0.0.1:PORT [firefox|webkit|chromium]
//   node tests/ui/browser.mjs --probe [firefox|webkit|chromium]   (can it run? 0 yes, 77 no, and why on stderr)
// Needs playwright-core, axe-core and a browser, none of them a dependency of the build: `make browser-deps` installs the
// versions pinned in tests/ui/browser/package-lock.json there, and LG_PLAYWRIGHT names another directory holding a
// node_modules instead. `make check-ui-browser` starts lgd itself. Every page is also checked against WCAG 2.2 AA with axe-core
// (docs/ACCESSIBILITY.md). Exits 0 on success, 77 when something it needs is missing (so callers can tell "skipped" from
// "failed"; with LG_REQUIRE_BROWSER=1 the callers fail instead). LG_NETDEMO_VIEW and LG_FSDEMO_VIEW, the demos' view page
// URLs, add those pages to the accessibility check.
import { createRequire } from 'node:module';
import { readFileSync } from 'node:fs';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import assert from 'node:assert/strict';

const probe = process.argv[2] === '--probe';
const base = (probe ? '' : process.argv[2] || 'http://127.0.0.1:8000').replace(/\/$/, '');
const kind = process.argv[3] || 'chromium';
const deps = process.env.LG_PLAYWRIGHT || fileURLToPath(new URL('./browser/', import.meta.url));
const req = createRequire(deps.replace(/\/?$/, '/'));
const missing = (what) => { console.error(what + ' (make browser-deps, or set LG_PLAYWRIGHT)'); process.exit(77); };
let pw, axeSource;
try { pw = req('playwright-core'); } catch (e) { missing('playwright-core not found in ' + deps); }
try { axeSource = readFileSync(req.resolve('axe-core/axe.min.js'), 'utf8'); } catch (e) { missing('axe-core not found in ' + deps); }
let browser;
try { browser = await pw[kind].launch({ headless: true }); } catch (e) {
  console.error('cannot start ' + kind + ': ' + String(e.message).split('\n')[0] +
    ' (fetch it, about 150 MB shared by every checkout: ' + process.execPath + ' ' + join(deps, 'node_modules/playwright-core/cli.js') + ' install ' + kind + ')');
  process.exit(77);
}
if (probe) { await browser.close(); process.exit(0); }

const api = async (method, path, body) => {
  const r = await fetch(base + path, { method, headers: { 'content-type': 'application/json' }, body: body === undefined ? undefined : JSON.stringify(body) });
  const t = await r.text();
  return t ? JSON.parse(t) : null;
};
const chain = (a, e, b) => [{ type: a[0], value: a[1] }, { type: e[0], value: e[1] }, { type: b[0], value: b[1], properties: { n: 1 } }];
// the URL of a claimed task, built from the identifiers in its header element (what the claim's Location names)
const taskPath = (t) => `/lg/adapter/${t.adapter}/${t.job}/${t.task}`;
const { job: id } = await api('POST', '/lg/manage/job', { config: { enabled: true } });
await api('POST', `/lg/manage/job/${id}/data`, { chains: [
  chain(['domain', 'origin'], ['address', '1'], ['address', 'mail']),
  chain(['domain', 'backup'], ['address', '2'], ['address', 'mail']),
  chain(['domain', 'cdn'], ['address', '3'], ['address', 'relay']),
] });

const until = async (f, ms = 8000) => {
  for (const t0 = Date.now(); !f(); await new Promise((r) => setTimeout(r, 20)))
    if (Date.now() - t0 > ms) throw new Error('timed out waiting for ' + f);
};

let failures = 0;
const step = async (name, fn) => {
  try { await fn(); console.log('ok   ' + name); } catch (e) { failures++; console.log('FAIL ' + name + ': ' + String(e.message).split('\n').slice(0, 3).join(' | ') + ' @' + (String(e.stack).match(/browser.mjs:(\d+)/) || [])[1]); }
};

const ctx = await browser.newContext({ viewport: { width: 1280, height: 800 }, colorScheme: 'light' });
const page = await ctx.newPage();
const problems = [];
page.on('console', (m) => { if ((m.type() === 'error' || m.type() === 'warning') && !/Failed to load resource/.test(m.text())) problems.push(m.text()); });
page.on('pageerror', (e) => problems.push('pageerror: ' + e.message));
const deltas = [], reqs = [];
page.on('request', (r) => {
  if (/\/delta\?/.test(r.url())) deltas.push(new URL(r.url()).searchParams.get('wait'));
  reqs.push(new URL(r.url()));
});
const since = (n, re) => reqs.slice(n).filter((u) => re.test(u.pathname));
const ui = (suffix) => `${base}/inspect/?debug${suffix || ''}`;
const admin = (suffix) => `${base}/admin/?debug${suffix || ''}`;
const audit = (suffix) => `${base}/audit/?debug${suffix || ''}`;
const status = () => page.textContent('#status');
// The page's resize handlers run in the frame after the viewport changes, so wait for it before reading any layout.
const resize = async (width, height) => {
  await page.setViewportSize({ width, height });
  await page.evaluate(() => new Promise((r) => requestAnimationFrame(() => requestAnimationFrame(r))));
};
const waitStatus = (re, timeout) => page.waitForFunction((src) => new RegExp(src).test(document.getElementById('status').textContent), re.source, { timeout: timeout || 8000 });

await step('loads a job and draws it', async () => {
  await page.goto(ui('#job=' + id));
  await waitStatus(/5 nodes, 3 edges/);
  await page.waitForFunction(() => !/laying out/.test(document.getElementById('perf').textContent) && window.__lgui.renderer.stats.drawn > 0);
  await page.waitForTimeout(300);
  const lit = await page.evaluate(() => {
    const c = document.getElementById('canvas'), d = c.getContext('2d').getImageData(0, 0, c.width, c.height).data;
    const bg = [d[0], d[1], d[2]];
    let n = 0;
    for (let i = 0; i < d.length; i += 4) if (Math.abs(d[i] - bg[0]) + Math.abs(d[i + 1] - bg[1]) + Math.abs(d[i + 2] - bg[2]) > 30) n++;
    return n;
  });
  assert.ok(lit > 50, 'canvas looks empty: ' + lit);
  assert.match(await page.textContent('#node-types'), /domain/);
  assert.match(await page.textContent('#job-info'), /Nodes\s*5/);
});

const nodeXY = (value) => page.evaluate((v) => {
  const { renderer } = window.__lgui, i = renderer.nodes.findIndex((n) => n.value === v);
  const r = document.getElementById('canvas').getBoundingClientRect(), vw = renderer.view;
  return [r.left + renderer.pos[2 * i] * vw.k + vw.x, r.top + renderer.pos[2 * i + 1] * vw.k + vw.y];
}, value);

await step('clicking a node selects it', async () => {
  await page.waitForTimeout(1500);
  await page.evaluate(() => window.__lgui.renderer.fit());
  await page.waitForTimeout(300);
  const [x, y] = await nodeXY('origin');
  await page.mouse.click(x, y);
  await page.waitForFunction(() => /origin/.test(document.getElementById('inspector').textContent));
  assert.match(await page.textContent('#inspector'), /node of type domain/);
  assert.match(await page.textContent('#inspector'), /connection/);
  assert.match(await page.textContent('#inspector'), /Changed.*Update txn/s);
  assert.match(await page.getAttribute('#inspector .kv dd', 'title'), /^\d{4}-\d\d-\d\dT[\d:.]+Z$/);
  assert.doesNotMatch(await page.textContent('#inspector'), /\$updateID|\$last_modified/);
});

await step('an LGQL query highlights matches and reports them', async () => {
  await page.fill('#lgql', `n(type='domain')->e()->n(type='address')`);
  await page.click('#lgql-run');
  await page.waitForFunction(() => /chains? matched/.test(document.getElementById('lgql-msg').textContent));
  assert.match(await page.textContent('#lgql-msg'), /3 chains matched/);
  assert.equal(await page.evaluate(() => window.__lgui.renderer.highlight.nodes.size), 5);
  await page.fill('#lgql', 'n(');
  await page.click('#lgql-run');
  await page.waitForFunction(() => document.getElementById('lgql-msg').className.includes('err'));
  await page.click('#lgql-clear');
  assert.equal(await page.evaluate(() => window.__lgui.renderer.highlight), null);
});

await step('query examples come from the job and run on a click', async () => {
  await page.click('#lgql-clear');
  await page.click('summary:has-text("Examples")');
  const ex = page.locator('#lgql-examples button');
  assert.equal(await ex.first().textContent(), "n(type='address')");
  await ex.first().click();
  await page.waitForFunction(() => /chains? matched/.test(document.getElementById('lgql-msg').textContent));
  assert.equal(await page.inputValue('#lgql'), "n(type='address')");
  await page.click('#lgql-clear');
});

await step('text filter and type checkboxes narrow the view', async () => {
  await page.fill('#filter-text', 'origin');
  await page.waitForFunction(() => window.__lgui.S.view.nodes.length === 1);
  await page.check('#filter-neighbors');
  await page.waitForFunction(() => window.__lgui.S.view.nodes.length === 2);
  await page.fill('#filter-text', '');
  await page.uncheck('#filter-neighbors');
  await page.waitForFunction(() => window.__lgui.S.view.nodes.length === 5);
  await page.uncheck('#node-types li:first-child input');
  await page.waitForFunction(() => window.__lgui.S.view.nodes.length < 5);
  await page.check('#node-types li:first-child input');
  await page.waitForFunction(() => window.__lgui.S.view.nodes.length === 5);
});

await step('from the keyboard alone, the nodes a filter or query found are listed and can be selected', async () => {
  await page.focus('#filter-text');
  await page.keyboard.type('origin');
  await page.waitForFunction(() => !document.getElementById('filter-matches').hidden && /^1 node shown$/.test(document.querySelector('#filter-matches summary').textContent));
  await page.keyboard.press('Tab');
  assert.equal(await page.evaluate(() => document.activeElement.parentElement.id), 'filter-matches');
  await page.keyboard.press('Enter');
  await page.keyboard.press('Tab');
  assert.equal(await page.evaluate(() => document.activeElement.textContent), 'domain: origin');
  await page.keyboard.press('Enter');
  await page.waitForFunction(() => /origin/.test(document.getElementById('inspector').textContent));
  assert.equal(await page.evaluate(() => window.__lgui.store.nodes.get(window.__lgui.S.selected.id).value), 'origin');
  await page.fill('#filter-text', '');
  await page.waitForFunction(() => document.getElementById('filter-matches').hidden);
  await page.fill('#lgql', `n(type='domain')->e()->n(type='address')`);
  await page.click('#lgql-run');
  await page.waitForFunction(() => !document.getElementById('lgql-matches').hidden && /^5 nodes matched$/.test(document.querySelector('#lgql-matches summary').textContent));
  assert.deepEqual(await page.$$eval('#lgql-matches li button', (b) => b.map((x) => x.textContent)),
    ['address: mail', 'address: relay', 'domain: backup', 'domain: cdn', 'domain: origin']);
  await page.click('#lgql-clear');
  await page.waitForFunction(() => document.getElementById('lgql-matches').hidden);
});

await step('keyboard zoom and fit on the canvas', async () => {
  await page.focus('#canvas');
  const k0 = await page.evaluate(() => window.__lgui.renderer.view.k);
  await page.keyboard.press('+');
  assert.ok((await page.evaluate(() => window.__lgui.renderer.view.k)) > k0);
  await page.keyboard.press('Escape');
  assert.match(await page.textContent('#inspector'), /Click a node/);
});

await step('[ and ] step through the history from anywhere, but not while typing, and can be turned off', async () => {
  await page.click('#lgql-clear');   // focus on a button: not a field
  const S = () => page.evaluate(() => ({ at: window.__lgui.S.at, latest: window.__lgui.S.latest }));
  const { latest } = await S();
  assert.ok(latest >= 2, 'needs two txns, has ' + latest);
  await page.keyboard.press('[');
  assert.equal((await S()).at, latest - 1);
  assert.match(await page.textContent('#announce'), new RegExp('txn ' + (latest - 1)));
  await page.keyboard.press(']');
  assert.equal((await S()).at, null);   // the end of the range is live
  await page.keyboard.press('Shift+BracketLeft');   // types {
  assert.equal((await S()).at, Math.max(1, latest - 10));
  await page.click('#at-last');
  await page.focus('#filter-text');
  await page.keyboard.press('[');
  assert.equal((await S()).at, null);
  assert.equal(await page.inputValue('#filter-text'), '[');
  await page.fill('#filter-text', '');
  // the switch, in the Keys panel; Escape closes the panel
  await page.click('#keys summary');
  await page.uncheck('#history-keys');
  assert.ok((await page.textContent('#keys-list')).includes('Fit the graph again'));
  await page.keyboard.press('Escape');
  assert.equal(await page.evaluate(() => document.getElementById('keys').open), false);
  await page.keyboard.press('[');
  assert.equal((await S()).at, null);
  await page.reload();
  await waitStatus(/\d+ nodes, \d+ edges/);
  assert.equal(await page.isChecked('#history-keys'), false);
  await page.click('#keys summary');
  await page.check('#history-keys');
  await page.click('#canvas', { position: { x: 5, y: 5 } });   // a click outside closes the panel
  assert.equal(await page.evaluate(() => document.getElementById('keys').open), false);
  await page.keyboard.press('[');
  assert.equal((await S()).at, (await S()).latest - 1);
  await page.click('#at-last');
});

await step('dragging a node moves it', async () => {
  await page.waitForFunction(() => { const r = window.__lgui.renderer, s = r.pos.join(), t = window.__lgSnap; window.__lgSnap = s; return s === t; }, null, { polling: 500, timeout: 15000 });
  await page.evaluate(() => window.__lgui.renderer.fit());
  await page.waitForTimeout(300);
  const [x, y] = await nodeXY('cdn');
  await page.mouse.move(x, y);
  await page.mouse.down();
  await page.mouse.move(x + 60, y + 40, { steps: 6 });
  await page.waitForTimeout(400);
  const [x2] = await nodeXY('cdn');
  await page.mouse.up();
  assert.ok(Math.abs(x2 - x) > 20, 'node did not follow the pointer');
});

await step('a second finger during a node drag releases the node', async () => {
  await page.evaluate(() => window.__lgui.renderer.fit());
  await page.waitForTimeout(300);
  const [x, y] = await nodeXY('origin');
  const sent = await page.evaluate(([x, y]) => {
    const { S } = window.__lgui, w = S.worker, orig = w.postMessage.bind(w), msgs = [];
    w.postMessage = (m, ...rest) => { msgs.push(m.type); return orig(m, ...rest); };
    const c = document.getElementById('canvas');
    const ev = (type, id, px, py) => c.dispatchEvent(new PointerEvent(type, { pointerId: id, pointerType: 'touch', clientX: px, clientY: py, bubbles: true }));
    ev('pointerdown', 1, x, y);
    ev('pointerdown', 2, x + 80, y + 80);
    const afterPinch = msgs.slice();
    ev('pointerup', 2, x + 80, y + 80);
    ev('pointerup', 1, x, y);
    w.postMessage = orig;
    return { afterPinch, all: msgs };
  }, [x, y]);
  assert.ok(sent.afterPinch.includes('release'), 'node stayed pinned: ' + sent.afterPinch.join());
  assert.equal(sent.all.filter((t) => t === 'release').length, 1, 'released more than once: ' + sent.all.join());
  assert.match(await page.textContent('#inspector'), /Click a node/, 'lifting the fingers selected a node');
});

await step('an answer that arrives after the query was cleared is dropped', async () => {
  await page.fill('#lgql', `n(type='domain')->e()->n(type='address')`);
  await page.click('#lgql-run');
  await page.click('#lgql-clear');
  await page.waitForTimeout(800);
  assert.equal(await page.evaluate(() => window.__lgui.renderer.highlight), null);
  assert.equal(await page.textContent('#lgql-msg'), '');
});

await step('live updates: a change shows up at once, from a request the server holds', async () => {
  assert.equal(await page.inputValue('#poll'), 'live');
  await page.waitForFunction(() => window.__lgui.S.poller.busy);
  await until(() => deltas.includes('true'));
  await api('POST', `/lg/manage/job/${id}/data`, { chains: [chain(['domain', 'dns'], ['address', '4'], ['address', 'tls'])] });
  await waitStatus(/7 nodes, 4 edges/, 3000);
  assert.equal(deltas[0], 'false', 'the first load is not held');
});

await step('timed polling asks for no wait (wait=false)', async () => {
  await page.selectOption('#poll', '2000');
  await until(() => deltas.length > 0 && deltas.at(-1) === 'false');
  const n = deltas.length;
  await until(() => deltas.length > n, 4000);
  assert.equal(deltas.at(-1), 'false');
  await page.selectOption('#poll', 'live');
  await until(() => deltas.at(-1) === 'true');
  await page.selectOption('#poll', '2000');
});

await step('the graph area keeps its size and place however long the status line is, and across an update', async () => {
  const geometry = () => page.evaluate(() => { const r = document.querySelector('.stage').getBoundingClientRect(); return [r.x, r.y, r.width, r.height].join(','); });
  const texts = ['Loading…', '1 nodes, 0 edges; updated 4:22:58 PM', 'Loading 100,000 nodes, 100,000 edges…', '100,000 nodes, 100,000 edges; updated 12:22:58 PM'];
  for (const w of [1500, 1280, 1100, 900, 700]) {
    await resize(w, 800);
    const seen = new Set();
    for (const t of texts) { await page.evaluate((x) => { document.getElementById('status').textContent = x; }, t); seen.add(await geometry()); }
    assert.equal(seen.size, 1, 'stage moved with the status text at width ' + w + ': ' + [...seen].join(' | '));
  }
  await resize(1280, 800);
  const before = await geometry();
  await api('POST', `/lg/manage/job/${id}/data`, { chains: [chain(['domain', 'edge'], ['address', '5'], ['address', 'spf'])] });
  await waitStatus(/9 nodes, 5 edges/, 9000);
  const after = await geometry();
  assert.equal(after, before, 'stage moved across an update: ' + before + ' -> ' + after);
});

await step('the details panel keeps its scroll position when an update changes the selection, and is left alone when it does not', async () => {
  const { job: id2 } = await api('POST', '/lg/manage/job', { config: { enabled: true } });
  const props = Object.fromEntries(Array.from({ length: 40 }, (_, i) => ['p' + String(i).padStart(2, '0'), 'value number ' + i + ' of a long list']));
  await api('POST', `/lg/manage/job/${id2}/data`, { nodes: [{ type: 'domain', value: 'smtp', ...props }, { type: 'domain', value: 'test' }] });
  await resize(1280, 420);
  await page.goto(ui('#job=' + id2));
  await page.reload();
  await waitStatus(/2 nodes, 0 edges/);
  await page.selectOption('#poll', '2000');
  await page.waitForFunction(() => { const r = window.__lgui.renderer, s = r.pos.join(), t = window.__lgSnap; window.__lgSnap = s; return s === t; }, null, { polling: 500, timeout: 15000 });
  await page.evaluate(() => window.__lgui.renderer.fit());
  await page.waitForTimeout(300);
  const [x, y] = await nodeXY('smtp');
  await page.mouse.click(x, y);
  await page.waitForFunction(() => /smtp/.test(document.getElementById('inspector').textContent));
  const updateID = () => page.textContent('#inspector .kv dd:nth-of-type(2)');
  const where = () => page.evaluate(() => ({ panel: document.querySelector('.panel.right').scrollTop, json: document.querySelector('#inspector pre.json:last-of-type').scrollTop, text: document.getElementById('inspector').textContent }));
  await page.evaluate(() => { document.querySelector('.panel.right').scrollTop = 120; document.querySelector('#inspector pre.json:last-of-type').scrollTop = 40; });
  const before = await where();
  const uid = await updateID();
  assert.ok(before.panel > 50 && before.json > 20, 'nothing to scroll: ' + JSON.stringify([before.panel, before.json]));
  await api('POST', `/lg/manage/job/${id2}/data`, { nodes: [{ type: 'domain', value: 'smtp', p01: 'changed' }] });
  await page.waitForFunction(() => /changed/.test(document.getElementById('inspector').textContent), null, { timeout: 9000 });
  const after = await where();
  assert.deepEqual([after.panel, after.json], [before.panel, before.json]);
  assert.notEqual(await updateID(), uid, 'the Update txn row did not follow the change');
  await page.evaluate(() => { window.__title = document.querySelector('#inspector .insp-title'); });
  await api('POST', `/lg/manage/job/${id2}/data`, { nodes: [{ type: 'domain', value: 'update' }] });
  await waitStatus(/3 nodes, 0 edges/, 9000);
  assert.ok(await page.evaluate(() => window.__title === document.querySelector('#inspector .insp-title')), 'an unrelated update rebuilt the selection');
  await resize(1280, 800);
});

await step('an unknown job gives a readable message', async () => {
  await page.goto(ui('#job=00000000-0000-7000-8000-000000000001'));
  await page.reload();
  await page.waitForFunction(() => /No such job/.test(document.getElementById('status').textContent), null, { timeout: 8000 });
});

await step('dark mode: toggle, persist, follow the system', async () => {
  await page.goto(ui());
  await page.click('#theme');
  assert.equal(await page.getAttribute('html', 'data-theme'), 'light');
  await page.click('#theme');
  assert.equal(await page.getAttribute('html', 'data-theme'), 'dark');
  const bg = await page.evaluate(() => getComputedStyle(document.body).backgroundColor);
  assert.notEqual(bg, 'rgb(255, 255, 255)');
  await page.reload();
  assert.equal(await page.getAttribute('html', 'data-theme'), 'dark', 'choice not persisted');
  await page.click('#theme');
  assert.equal(await page.getAttribute('html', 'data-theme'), null);
  await page.emulateMedia({ colorScheme: 'dark' });
  const bg2 = await page.evaluate(() => getComputedStyle(document.body).backgroundColor);
  assert.notEqual(bg2, 'rgb(255, 255, 255)');
});

await step('works with localStorage blocked', async () => {
  const c2 = await browser.newContext();
  await c2.addInitScript(() => { Object.defineProperty(window, 'localStorage', { get() { throw new DOMException('blocked', 'SecurityError'); } }); });
  const p2 = await c2.newPage();
  const errs = [];
  p2.on('pageerror', (e) => errs.push(e.message));
  await p2.goto(ui('#job=' + id));
  await p2.click('#theme');
  assert.deepEqual(errs, []);
  await c2.close();
});


await step('with no jobs the page says how to create one', async () => {
  await page.route('**/lg/job', (r) => r.request().url().includes('summary') ? r.continue() : r.fulfill({ status: 200, contentType: 'application/json', body: '[]' }));
  await page.goto(ui());
  await page.waitForSelector('#empty pre.cmd');
  assert.match(await page.textContent('#empty pre.cmd'), /curl -X POST http.*\/lg\/job/);
  await page.unroute('**/lg/job');
  await page.goto(ui('#job=' + id));
  await page.waitForFunction(() => /nodes, \d+ edges/.test(document.getElementById('status').textContent), null, { timeout: 8000 });
});

// ---- admin view
const shots = process.env.LG_SHOTS ? process.env.LG_SHOTS.replace(/\/?$/, '/') : '';
const shot = async (name) => { if (shots) await page.screenshot({ path: shots + name }); };
const workOnce = async (adapter) => {
  const r = await fetch(base + '/lg/adapter/' + adapter + '?timeout=0.05&wait=0', { method: 'POST' });
  if (r.status !== 200) return false;
  await fetch(base + r.headers.get('location'), { method: 'POST', headers: { 'content-type': 'application/json' }, body: '{}' });
  return true;
};
let busyJob;
await step('admin view: tiles, job table and adapter charts appear', async () => {
  for (const ad of ['UI_ALPHA', 'UI_BETA']) {
    const j = await api('POST', '/lg/manage/job', { config: { enabled: true }, adapters: { [ad]: { query: 'n()' } }, nodes: [{ type: 'a', value: '0' }] });
    if (ad === 'UI_ALPHA') busyJob = j.job;
    assert.ok(await workOnce(ad), 'no work claimed for ' + ad);
  }
  await page.emulateMedia({ colorScheme: 'light' });
  await page.goto(admin());
  await page.waitForFunction(() => /Updated/.test(document.getElementById('a-status').textContent), null, { timeout: 8000 });
  assert.equal(await page.locator('#canvas').count(), 0);
  assert.equal(await page.isVisible('#admin'), true);
  assert.match(await page.textContent('#tile-jobs'), /Jobs/);
  assert.notEqual((await page.textContent('#tile-bytes .tile-value')).trim(), 'n/a');
  assert.ok((await page.locator('#job-table tbody tr').count()) >= 3);
  assert.ok((await page.locator('#adapter-charts .card').count()) >= 2);
  assert.match(await page.textContent('#adapter-charts'), /UI_ALPHA/);
  const lit = await page.evaluate(() => {
    const c = document.querySelector('#adapter-charts canvas'), d = c.getContext('2d').getImageData(0, 0, c.width, c.height).data;
    let n = 0; for (let i = 3; i < d.length; i += 4) if (d[i] > 0) n++;
    return n;
  });
  assert.ok(lit > 100, 'adapter chart is blank: ' + lit);
  if (shots) {
    await page.selectOption('#a-poll', '2000');
    await page.waitForFunction(() => window.__lgui.admin.state.history.toArray().length >= 8, null, { timeout: 30000 });
    await page.selectOption('#a-poll', '5000');
  }
  await shot('s3-admin-light.png');
});

await step('admin view: a poll is two requests however many jobs there are', async () => {
  const seen = [];
  const on = (rq) => seen.push(new URL(rq.url()).pathname + new URL(rq.url()).search);
  page.on('request', on);
  await page.click('#a-now');
  await until(() => seen.filter((u) => u.includes('/lg/')).length >= 2);
  await page.waitForFunction(() => /Updated/.test(document.getElementById('a-status').textContent), null, { timeout: 8000 });
  await new Promise((r) => setTimeout(r, 300)); // a quiet spell: a poll that sent more than its share would show here
  page.off('request', on);
  const lg = seen.filter((u) => u.includes('/lg/'));
  assert.equal(lg.length, 2, lg.join(' '));
  assert.ok(lg.some((u) => u.endsWith('/lg/manage/usage') || u.includes('/lg/manage/usage?')), lg.join(' '));
  assert.ok(lg.some((u) => u.includes('/lg/job?') && u.includes('summary=true')), lg.join(' '));
});

await step('admin view: sorting by a column header and the id filter', async () => {
  await page.click('#job-table th button[data-key="id"]');
  const ids = await page.$$eval('#job-table tbody tr', (r) => r.map((x) => x.dataset.job));
  assert.deepEqual(ids, [...ids].sort());
  assert.equal(await page.getAttribute('#job-table th:first-child', 'aria-sort'), 'ascending');
  await page.click('#job-table th button[data-key="id"]');
  const ids2 = await page.$$eval('#job-table tbody tr', (r) => r.map((x) => x.dataset.job));
  assert.deepEqual(ids2, [...ids].reverse());
  await page.fill('#job-filter', busyJob);
  await page.waitForFunction((j) => document.querySelectorAll('#job-table tbody tr').length === 1, busyJob);
  await page.fill('#job-filter', '');
});

await step('admin view: pause stops polling, resume restarts, window switch refetches', async () => {
  await page.selectOption('#a-poll', '2000');
  await page.click('#a-pause');
  assert.match(await page.textContent('#a-status'), /paused/);
  const n0 = await page.evaluate(() => window.__lgui.admin.state.history.toArray().length);
  await page.waitForTimeout(2600);
  assert.equal(await page.evaluate(() => window.__lgui.admin.state.history.toArray().length), n0);
  await page.click('#a-pause');
  await page.waitForFunction((n) => window.__lgui.admin.state.history.toArray().length > n, n0, { timeout: 8000 });
  await page.selectOption('#a-window', 'hour');
  await page.waitForFunction(() => window.__lgui.admin.state.usage.series.window === 'hour', null, { timeout: 8000 });
  assert.equal(await page.evaluate(() => window.__lgui.admin.state.usage.series.buckets), 24);
  await page.selectOption('#a-window', 'minute');
});

await step('admin view: sparkline hover shows a tooltip', async () => {
  const box = await page.locator('#tile-jobs canvas').boundingBox();
  await page.mouse.move(box.x + box.width / 2, box.y + box.height / 2);
  await page.waitForFunction(() => !document.getElementById('tip').hidden && /Jobs/.test(document.getElementById('tip').textContent));
  await page.keyboard.press('Escape');   // dismissed without moving the pointer
  await page.waitForFunction(() => document.getElementById('tip').hidden);
  await page.mouse.move(box.x + box.width / 2 + 1, box.y + box.height / 2);
  await page.waitForFunction(() => !document.getElementById('tip').hidden);
  await page.mouse.move(5, 5);
  await page.waitForFunction(() => document.getElementById('tip').hidden);
});

await step('admin view: a chart steps through its points from the keyboard, announced, and Escape or leaving hides the tooltip', async () => {
  await page.focus('#tile-jobs canvas');
  await page.keyboard.press('ArrowLeft');
  await page.waitForFunction(() => !document.getElementById('tip').hidden && /Jobs/.test(document.getElementById('tip').textContent));
  assert.equal(await page.getAttribute('#tip', 'aria-live'), 'polite');
  await page.keyboard.press('Home');
  const first = await page.textContent('#tip .tip-head');
  await page.keyboard.press('End');
  assert.notEqual(await page.textContent('#tip .tip-head'), first);
  await page.keyboard.press('Escape');
  await page.waitForFunction(() => document.getElementById('tip').hidden);
  await page.keyboard.press('ArrowLeft');
  await page.waitForFunction(() => !document.getElementById('tip').hidden);
  await page.keyboard.press('Tab');
  await page.waitForFunction(() => document.getElementById('tip').hidden);
});

await step('admin view: dark mode', async () => {
  await page.evaluate(() => localStorage.setItem('lg-ui-theme', 'dark'));
  await page.reload();
  await page.waitForFunction(() => /Updated/.test(document.getElementById('a-status').textContent), null, { timeout: 8000 });
  assert.equal(await page.getAttribute('html', 'data-theme'), 'dark');
  const bg = await page.evaluate(() => getComputedStyle(document.querySelector('.tile')).backgroundColor);
  assert.notEqual(bg, 'rgb(245, 246, 248)');
  await page.waitForTimeout(300);
  await shot('s4-admin-dark.png');
  await page.evaluate(() => localStorage.removeItem('lg-ui-theme'));
});

let watchJob;
await step('admin view: clicking a job opens the watcher with task counts by state and adapter', async () => {
  watchJob = (await api('POST', '/lg/manage/job', { config: { enabled: true }, adapters: { UI_WATCH: { query: 'n()' } }, nodes: [{ type: 'a', value: '1' }] })).job;
  assert.equal((await fetch(base + '/lg/adapter/UI_WATCH?timeout=60', { method: 'POST' })).status, 200);
  await page.goto(admin());
  await page.waitForFunction((j) => document.querySelector('tr[data-job="' + j + '"]'), watchJob, { timeout: 8000 });
  await page.click('tr[data-job="' + watchJob + '"] td:nth-child(2)');
  await page.waitForFunction(() => /Updated/.test(document.getElementById('w-status').textContent), null, { timeout: 8000 });
  assert.equal(await page.isVisible('#overview'), false);
  assert.equal(await page.isVisible('#watch'), true);
  assert.equal(await page.textContent('#w-job'), watchJob);
  assert.ok((await page.evaluate(() => location.hash)).includes(watchJob));
  assert.equal((await page.textContent('#wtile-active .tile-value')).trim(), '1');
  assert.equal((await page.textContent('#wtile-retry .tile-value')).trim(), '0');
  assert.match(await page.textContent('#wtile-active .tile-sub'), /oldest claimed/);
  const row = await page.textContent('#w-adapters tr[data-adapter="UI_WATCH"]');
  assert.match(row, /UI_WATCH/);
  assert.doesNotMatch(row, /NaN|Invalid/);
  assert.equal((await page.textContent('#w-state')).trim(), 'Enabled');
  assert.match(await page.getAttribute('#w-inspect', 'href'), /\/inspect\/.*#job=/);
  const seen = [];
  const on = (rq) => seen.push(new URL(rq.url()).pathname);
  page.on('request', on);
  await page.click('#w-now');
  await until(() => seen.filter((u) => u.includes('/lg/')).length >= 8);
  await page.waitForFunction(() => /Updated/.test(document.getElementById('w-status').textContent), null, { timeout: 8000 });
  await new Promise((r) => setTimeout(r, 300)); // a quiet spell, as above
  page.off('request', on);
  assert.equal(seen.filter((u) => u.includes('/lg/')).length, 8, seen.join(' '));
  await page.click('#w-back');
  await page.waitForFunction(() => document.getElementById('overview').hidden === false && document.getElementById('watch').hidden, null, { timeout: 8000 });
  assert.equal(await page.evaluate(() => location.hash), '');
  await page.goBack();
  await page.waitForFunction(() => document.getElementById('watch').hidden === false, null, { timeout: 8000 });
});

await step('admin view: the watcher disables and enables the job, shows a user pause, and sets its priority', async () => {
  const cfg = async () => api('GET', `/lg/manage/job/${watchJob}/config`);
  await page.waitForFunction(() => /Updated/.test(document.getElementById('w-status').textContent) && !document.getElementById('w-toggle').disabled, null, { timeout: 8000 });
  await page.click('#w-toggle');
  await page.waitForFunction(() => document.getElementById('w-toggle').textContent === 'Enable job', null, { timeout: 8000 });
  assert.equal((await cfg()).enabled, false);
  assert.match(await page.textContent('#w-state'), /Disabled/);
  await page.click('#w-toggle');
  await page.waitForFunction(() => document.getElementById('w-toggle').textContent === 'Disable job', null, { timeout: 8000 });
  assert.equal((await cfg()).enabled, true);
  await api('POST', `/lg/job/${watchJob}/paused`, { paused: true });
  await page.waitForFunction(() => /paused by its user/.test(document.getElementById('w-state').textContent), null, { timeout: 8000 });
  await api('POST', `/lg/job/${watchJob}/paused`, { paused: false });
  await page.waitForFunction(() => document.getElementById('w-state').textContent.startsWith('Enabled') && !/paused/.test(document.getElementById('w-state').textContent), null, { timeout: 8000 });
  await page.fill('#w-prio', '7');
  await page.click('#w-setprio');
  for (let i = 0; i < 50 && (await cfg()).priority !== 7; i++) await new Promise((r) => setTimeout(r, 100));
  assert.equal((await cfg()).priority, 7);
  await page.fill('#w-prio', '300');
  await page.click('#w-setprio');
  assert.match(await page.textContent('#w-status'), /0 to 255/);
  assert.equal((await cfg()).priority, 7);
});

await step('admin view: a read-only header from the gateway disables the watcher controls, and lifting it restores them', async () => {
  const pat = '**/lg/job/*/status*';
  await page.route(pat, async (r) => { const resp = await r.fetch(); await r.fulfill({ response: resp, headers: { ...resp.headers(), 'x-lg-ui-read-only': 'true' } }); });
  await page.click('#w-now');
  await page.waitForFunction(() => document.getElementById('w-delete').disabled, null, { timeout: 8000 });
  for (const sel of ['#w-toggle', '#w-setprio', '#w-prio', '#w-delete']) assert.equal(await page.isDisabled(sel), true, sel);
  assert.match(await page.textContent('#w-state'), /read-only/);
  await page.unroute(pat);
  await page.click('#w-now');
  await page.waitForFunction(() => !document.getElementById('w-delete').disabled, null, { timeout: 8000 });
  assert.doesNotMatch(await page.textContent('#w-state'), /read-only/);
  assert.equal(await page.isDisabled('#w-prio'), false);
});

await step('admin view: deleting a job from the watcher asks first, then returns to the list', async () => {
  const exists = async () => (await fetch(base + `/lg/job/${watchJob}/status`)).status === 200;
  page.once('dialog', (d) => d.dismiss());
  await page.click('#w-delete');
  await new Promise((r) => setTimeout(r, 300)); // a quiet spell: a delete sent despite the dismissed dialog would land within it
  assert.equal(await exists(), true);
  assert.equal(await page.isVisible('#watch'), true);
  page.once('dialog', (d) => d.accept());
  await page.click('#w-delete');
  await page.waitForFunction(() => document.getElementById('overview').hidden === false, null, { timeout: 8000 });
  assert.equal(await exists(), false);
  await page.waitForFunction((j) => !document.querySelector('tr[data-job="' + j + '"]'), watchJob, { timeout: 8000 });
});

await step('admin view: a deleted job shows a message in the watcher', async () => {
  await page.goto(admin('#job=' + watchJob));
  await page.waitForFunction(() => /no longer exists/.test(document.getElementById('w-status').textContent), null, { timeout: 8000 });
});

await step('admin view: the inspect link opens the job in the inspect view; the header links go between the two pages', async () => {
  await page.goto(admin());
  await page.waitForFunction((j) => document.querySelector('tr[data-job="' + j + '"]'), busyJob, { timeout: 8000 });
  await page.click('tr[data-job="' + busyJob + '"] a.inspect-link');
  await page.waitForFunction(() => /nodes, \d+ edges/.test(document.getElementById('status').textContent), null, { timeout: 8000 });
  assert.equal(await page.inputValue('#job'), busyJob);
  assert.equal(await page.isVisible('#canvas'), true);
  assert.equal(await page.locator('#admin').count(), 0);
  assert.ok((await page.evaluate(() => location.hash)).includes(busyJob));
  await page.click('#admin-link');
  await page.waitForURL(/\/admin\//);
  assert.equal(await page.isVisible('#admin'), true);
  await page.click('#jobs-link');
  await page.waitForURL(/\/inspect\//);
  assert.equal(await page.isVisible('#canvas'), true);
  assert.equal(await page.getAttribute('.brand', 'draggable'), 'false');
  await page.click('.brand img');
  await page.waitForURL((u) => u.pathname === '/');
  assert.match(await page.textContent('body'), /Admin view/);
});

await step('admin view: a server error is shown and recovers', async () => {
  await page.goto(admin());
  await page.waitForFunction(() => /Updated/.test(document.getElementById('a-status').textContent), null, { timeout: 8000 });
  await page.route('**/lg/manage/usage*', (r) => r.fulfill({ status: 500, contentType: 'application/json', body: '{"error":"INTERNAL","message":"boom"}' }));
  await page.click('#a-now');
  await page.waitForFunction(() => document.getElementById('a-status').className.includes('err'), null, { timeout: 8000 });
  await page.unroute('**/lg/manage/usage*');
  await page.click('#a-now');
  await page.waitForFunction(() => !document.getElementById('a-status').className.includes('err'), null, { timeout: 8000 });
});

await step('the tasks panel lists flows by adapter and tasks with their query, length and time', async () => {
  const job = (await api('POST', '/lg/manage/job', { config: { enabled: true }, adapters: { lookup: { query: 'n(type=\'domain\')', limit: 1 } }, nodes: [{ type: 'domain', value: 'xmpp' }] })).job;
  await api('POST', `/lg/manage/job/${job}/adapters/lookup`, { query: 'n()', limit: 5 });
  await api('POST', `/lg/manage/job/${job}/adapters/lookup/inject`, {});
  await api('POST', '/lg/adapter/lookup', {});
  await page.goto('about:blank');
  await page.goto(ui('#job=' + job));
  await page.waitForFunction(() => /lookup \(2 queries\)/.test(document.getElementById('tasks').textContent), null, { timeout: 8000 });
  const row = await page.textContent('#tasks table.tasks tr:nth-child(2)');
  assert.match(row, /lookup/);
  assert.match(row, /n\(\)/);
  assert.doesNotMatch(row, /Invalid Date|NaN/);
});

// ---- audit view
// one job, three results: auditfoo (claimed as instance host-3) adds a node and deletes one, auditbar merges into existing data (changes nothing), auditfoo errors
const trail = await (async () => {
  const adapters = { auditfoo: { query: 'n()', limit: 1, autotask: false }, auditbar: { query: 'n()', limit: 1, autotask: false } };
  const job = (await api('POST', '/lg/manage/job', { adapters, nodes: [{ type: 'domain', value: 'seed' }, { type: 'domain', value: 'old' }] })).job;
  for (const a of ['auditfoo', 'auditbar']) await api('POST', `/lg/manage/job/${job}/adapters/${a}/inject`, { query: 'n()' });
  const foo = (await api('POST', '/lg/adapter/auditfoo?instance=host-3', {}))[0], bar = (await api('POST', '/lg/adapter/auditbar', {}))[0];
  await api('POST', taskPath(foo), { nodes: [{ type: 'domain', value: 'fresh' }, { type: 'domain', value: 'old', $delete: true }] });
  await api('POST', taskPath(bar), { nodes: [{ type: 'domain', value: 'seed' }] });
  await api('POST', taskPath(foo), { state: { done: 'error' }, details: { error: 'upstream said no', trace: ['at fetch (net.js:12)', 'at run (main.js:3)'] } });
  await api('POST', `/lg/manage/job/${job}/config?actor=ops&reason=${encodeURIComponent('busier now')}`, { priority: 7, team: 'red' });
  return { job, foo: foo.task };
})();
const auditRows = () => page.locator('#a-table tbody tr:not(.changes)');
const auditStatus = () => page.textContent('#a-status');

await step('audit view: a job in the hash lists every result, oldest first, with adapter, state and reason', async () => {
  await page.goto(audit('#job=' + trail.job));
  await page.waitForFunction(() => document.querySelectorAll('#a-table tbody tr').length === 3, null, { timeout: 8000 });
  assert.match(await auditStatus(), /3 results/);
  const text = await page.locator('#a-table tbody tr').allTextContents();
  assert.match(text[0], /auditfoo \(host-3\).*done/); // the instance its claim gave
  assert.match(text[1], /auditbar.*done.*no change/);
  assert.doesNotMatch(text[1], /\(host/);
  assert.match(text[2], /auditfoo.*done → error.*upstream said no/);
  assert.doesNotMatch(text.join(' '), /Invalid Date|NaN|undefined/);
  assert.equal(await page.inputValue('#a-job'), trail.job);
});

await step('audit view: a long or structured reason shows its first line and opens to the whole of it', async () => {
  const reason = auditRows().nth(2).locator('td.reason');
  assert.match(await reason.locator('summary').textContent(), /^\{"error":"upstream said no","trace":\[/);
  assert.equal(await reason.locator('pre').isVisible(), false);
  await reason.locator('summary').click();
  const whole = await reason.locator('pre').textContent();
  assert.deepEqual(JSON.parse(whole), { error: 'upstream said no', trace: ['at fetch (net.js:12)', 'at run (main.js:3)'] });
  await reason.locator('pre').focus();
  assert.equal(await page.evaluate(() => document.activeElement.tagName), 'PRE');
  await reason.locator('summary').click();
});

await step('audit view: Changes opens what a result wrote, and a result that changed nothing has no such button', async () => {
  const first = auditRows().nth(0);
  await first.locator('button.openbtn').click();
  await page.waitForFunction(() => document.querySelector('#a-table tr.changes li'), null, { timeout: 8000 });
  const lines = await page.locator('#a-table tr.changes li').allTextContents();
  assert.equal(lines.length, 2);
  assert.match(lines[0], /added node \d+\s+\{"type":"domain","value":"fresh"\}/);
  assert.match(lines[1], /deleted node \d+\s+\{"type":"domain","value":"old"\}/);
  assert.equal(await page.locator('#a-table tr.changes li.gone').count(), 1);
  assert.doesNotMatch(lines.join(' '), /seed/);
  assert.equal(await auditRows().nth(1).locator('button.openbtn').count(), 0);
  await first.locator('button.openbtn').click();
  assert.equal(await page.locator('#a-table tr.changes').count(), 0);
});

await step('audit view: settings changes list who changed what, and Details shows old and new', async () => {
  await page.waitForFunction(() => document.querySelectorAll('#c-table tbody tr').length === 2, null, { timeout: 8000 });
  assert.match(await page.textContent('#c-status'), /2 changes/);
  const rows = await page.locator('#c-table tbody tr').allTextContents();
  assert.match(rows[0], /not named.*enabled, adapters/);
  assert.match(rows[1], /ops.*busier now.*priority, config/);
  await page.locator('#c-table tbody tr').nth(1).locator('button.openbtn').click();
  const lines = await page.locator('#c-table tr.changes li').allTextContents();
  assert.deepEqual(lines, ['priority: (unset) → 7', 'config · team: (unset) → "red"']);
  assert.equal(await page.getAttribute('#c-table tbody tr:nth-child(2) button.openbtn', 'aria-expanded'), 'true');
  await page.locator('#c-table tbody tr').nth(1).locator('button.openbtn').click();
  assert.equal(await page.locator('#c-table tr.changes').count(), 0);
});

await step('audit view: clicking an adapter or a task narrows the list, and the hash follows', async () => {
  await auditRows().nth(1).locator('button.linkbtn').first().click();
  await page.waitForFunction(() => document.querySelectorAll('#a-table tbody tr').length === 1, null, { timeout: 8000 });
  assert.equal(await page.inputValue('#a-adapter'), 'auditbar');
  assert.match(await page.evaluate(() => location.hash), /adapter=auditbar/);
  await page.click('#a-clear');
  await page.waitForFunction(() => document.querySelectorAll('#a-table tbody tr').length === 3, null, { timeout: 8000 });
  await auditRows().nth(0).locator('td.mono button').click();
  await page.waitForFunction(() => document.querySelectorAll('#a-table tbody tr').length === 2, null, { timeout: 8000 });
  assert.equal(await page.inputValue('#a-task'), trail.foo);
  assert.equal(await page.evaluate(() => location.hash), '#job=' + trail.job + '&task=' + trail.foo);
});

await step('audit view: states, and a bad number is refused before any request', async () => {
  await page.click('#a-clear');
  await page.waitForFunction(() => document.querySelectorAll('#a-table tbody tr').length === 3, null, { timeout: 8000 });
  for (const st of ['active', 'retry', 'idle', 'void', 'done']) await page.uncheck('#a-state-' + st);
  await page.click('#a-show');
  await page.waitForFunction(() => document.querySelectorAll('#a-table tbody tr').length === 1, null, { timeout: 8000 });
  assert.match(await page.textContent('#a-table tbody'), /upstream said no/);
  await page.click('#a-clear');
  await page.waitForFunction(() => document.querySelectorAll('#a-table tbody tr').length === 3, null, { timeout: 8000 });
  const asked = [];
  const note = (r) => { if (/\/audit\?/.test(r.url())) asked.push(r.url()); };
  page.on('request', note);
  await page.fill('#a-txn', 'abc');
  await page.click('#a-show');
  await page.waitForFunction(() => document.getElementById('a-status').className.includes('err'));
  assert.match(await auditStatus(), /whole number/);
  page.off('request', note);
  assert.deepEqual(asked, []);
  await page.fill('#a-txn', '');
});

await step('audit view: a record in the hash finds the result that wrote it', async () => {
  const fresh = (await api('POST', `/lg/job/${trail.job}/query`, { query: "n(value='fresh')" }))[1][0];
  await page.goto('about:blank');
  await page.goto(audit('#job=' + trail.job + '&record=' + fresh.$ID));
  await page.waitForFunction(() => document.querySelectorAll('#a-table tbody tr').length === 1, null, { timeout: 8000 });
  assert.equal(await page.inputValue('#a-record'), String(fresh.$ID));
  const seed = (await api('POST', `/lg/job/${trail.job}/query`, { query: "n(value='seed')" }))[1][0];
  await page.goto('about:blank');
  await page.goto(audit('#job=' + trail.job + '&record=' + seed.$ID));
  await page.waitForFunction(() => document.getElementById('a-empty') && !document.getElementById('a-empty').hidden, null, { timeout: 8000 });   // seeded at creation: no result wrote it
});

await step('audit view: Load more continues after the last row without redrawing the ones shown', async () => {
  await page.route('**/audit?*', (r) => r.continue({ url: r.request().url().replace(/limit=\d+/, 'limit=2') }));
  await page.goto('about:blank');
  await page.goto(audit('#job=' + trail.job));
  await page.waitForFunction(() => document.querySelectorAll('#a-table tbody tr').length === 2, null, { timeout: 8000 });
  assert.equal(await page.isVisible('#a-more'), true);
  await auditRows().nth(0).locator('button.openbtn').click();
  await page.waitForFunction(() => document.querySelector('#a-table tr.changes li'), null, { timeout: 8000 });
  await page.click('#a-more');
  await page.waitForFunction(() => document.querySelectorAll('#a-table tbody tr:not(.changes)').length === 3, null, { timeout: 8000 });
  assert.equal(await page.isVisible('#a-more'), false);
  assert.equal(await page.locator('#a-table tr.changes').count(), 1);
  await page.unroute('**/audit?*');
});

await step('audit view: a job that does not exist says so', async () => {
  await page.goto('about:blank');
  await page.goto(audit('#job=00000000-0000-0000-0000-000000000000'));
  await page.waitForFunction(() => document.getElementById('a-status').className.includes('err'), null, { timeout: 8000 });
  assert.match(await auditStatus(), /No such job/);
});

await step('audit view: the inspector links a node to the result that wrote it', async () => {
  await page.goto('about:blank');
  await page.goto(ui('#job=' + trail.job));
  await waitStatus(/2 nodes, 0 edges/);
  await page.waitForTimeout(1500);
  await page.evaluate(() => window.__lgui.renderer.fit());
  await page.waitForTimeout(300);
  const [x, y] = await nodeXY('fresh');
  await page.mouse.click(x, y);
  await page.click('#inspector button:has-text("Record view")', { timeout: 8000 });
  await page.click('#record .rec-created a');
  await page.waitForURL(/\/audit\//);
  await page.waitForFunction(() => document.querySelectorAll('#a-table tbody tr').length === 1, null, { timeout: 8000 });
  assert.match(await page.textContent('#a-table tbody'), /auditfoo/);
  await page.click('#inspect-link');
  await page.waitForURL(/\/inspect\//);
  await page.goto('about:blank');
  await page.goto(audit('#job=' + trail.job));
  await page.click('#a-inspect');
  await page.waitForURL(/\/inspect\//);
  assert.ok((await page.evaluate(() => location.hash)).includes(trail.job));
});

await step('record view: a record\'s values, colored by the adapter that wrote each, filtered by writer, pinned to a txn, and on to the result', async () => {
  const adapters = { provfoo: { query: 'n()', limit: 1, autotask: false } };
  const job = (await api('POST', '/lg/manage/job', { adapters, nodes: [{ type: 'domain', value: 'trace', o: { a: 1, b: 2 } }] })).job;
  await api('POST', `/lg/manage/job/${job}/adapters/provfoo/inject`, { query: 'n()' });
  const t = (await api('POST', '/lg/adapter/provfoo?instance=host-7', {}))[0];
  await api('POST', taskPath(t), { nodes: [{ type: 'domain', value: 'trace', o: { b: 3 } }] });
  await page.goto('about:blank');
  await page.goto(ui('#job=' + job));
  await waitStatus(/1 nodes?, 0 edges/);
  await page.waitForTimeout(1500);
  await page.evaluate(() => window.__lgui.renderer.fit());
  await page.waitForTimeout(300);
  const [x, y] = await nodeXY('trace');
  await page.mouse.click(x, y);
  await page.click('#inspector button:has-text("Record view")', { timeout: 8000 });
  assert.match(await page.evaluate(() => location.hash), /&node=\d+&view=record$/);
  assert.equal(await page.getAttribute('#stage-view button[data-view=record]', 'aria-pressed'), 'true');
  assert.equal(await page.isVisible('#graph-tools'), false);
  const kids = '#record .rec > .rec-tree > li > .rec-tree > li';
  await page.waitForFunction((q) => document.querySelectorAll(q).length === 2, kids, { timeout: 8000 });
  assert.match(await page.textContent('#record .rec > .rec-tree > li > .rec-row'), /^▾o\{2\}/);
  const row = (key) => page.locator(kids + ' > .rec-row', { has: page.locator('.rec-key', { hasText: new RegExp('^' + key + '$') }) });
  assert.equal(await row('a').locator('.rec-val').textContent(), '1');
  assert.equal(await row('b').locator('.rec-val').textContent(), '3');
  assert.equal(await row('a').locator('.rec-by').textContent(), 'written directly');
  assert.equal(await row('b').locator('.rec-by').textContent(), 'provfoo (host-7)');
  // the color says who: gray for a direct write, the adapter's own hue for its
  const color = (key) => row(key).evaluate((e) => e.style.getPropertyValue('--c'));
  assert.equal(await color('a'), 'var(--muted)');
  assert.match(await color('b'), /^hsl\(/);
  // the node was written directly, not by a task result: its creation names the txn and says so, with nothing to link to
  assert.match(await page.textContent('#record .rec-created'), /^Created by txn \d+.*written directly$/);
  assert.equal(await page.locator('#record .rec-created a').count(), 0);
  // the legend: one entry per writer; choosing one dims what the others wrote
  assert.equal(await page.locator('#record .rec-who-btn').count(), 2);
  await page.click('#record .rec-who-btn:has-text("provfoo")');
  assert.match(await row('a').getAttribute('class'), /rec-dim/);
  assert.doesNotMatch(await row('b').getAttribute('class'), /rec-dim/);
  await page.click('#record .rec-who-btn:has-text("provfoo")');
  assert.equal(await page.locator('#record .rec-dim').count(), 0);
  // pinning to the txn of a value shows the record as it was then: b is the value it had before the task result, written directly
  const txnA = await row('a').getAttribute('data-txn');
  await row('a').hover();
  await row('a').locator('.rec-pin').click();
  await page.waitForFunction((n) => document.getElementById('at-num').value === n && /^2 values from 1 transaction as of txn/.test(document.querySelector('#record .rec-sum')?.textContent), txnA, { timeout: 8000 });
  assert.equal(await row('b').locator('.rec-val').textContent(), '2');
  assert.equal(await row('b').locator('.rec-by').textContent(), 'written directly');
  assert.match(await page.evaluate(() => location.hash), new RegExp('&txn=' + txnA + '&'));
  await page.click('#at-last');
  await page.waitForFunction((q) => document.querySelectorAll(q).length === 2, kids, { timeout: 8000 });
  // the txn of a task result links to it in the audit view
  await row('b').locator('.rec-chip a').click();
  await page.waitForURL(/\/audit\//);
  await page.waitForFunction(() => document.querySelectorAll('#a-table tbody tr').length === 1, null, { timeout: 8000 });
  assert.match(await page.textContent('#a-table tbody'), /provfoo/);
});

await step('time control: scrubbing back and forward by slider, buttons, number and wheel; a pinned txn stays put while the job grows; the end of the range is live', async () => {
  const job = (await api('POST', '/lg/manage/job', { config: { enabled: true }, nodes: [{ type: 'domain', value: 'w1' }] })).job;
  for (const v of ['w2', 'w3', 'w4']) await api('POST', `/lg/manage/job/${job}/data`, { nodes: [{ type: 'domain', value: v }] });
  const nodes = (n, at) => waitStatus(new RegExp('^' + n + ' nodes?, 0 edges' + (at === undefined ? '; updated' : ' as of txn ' + at + ';')), 8000);
  const at = () => page.evaluate(() => window.__lgui.S.at);
  const num = () => page.inputValue('#at-num');
  await page.goto('about:blank');
  await page.goto(ui('#job=' + job));
  await nodes(4);
  // live is the default: the control is there, rests at the end of the range, and the hash names no txn
  await page.waitForSelector('#timebar:not([hidden])');
  assert.equal(await at(), null);
  assert.equal(await page.isDisabled('#at-last'), true);
  const L = Number(await page.getAttribute('#at-range', 'max'));
  assert.ok(L >= 4, 'one txn per write at least');
  assert.equal(Number(await num()), L);
  assert.match(await page.textContent('#at-label'), /^live \(txn \d+\)/);
  assert.equal(await page.evaluate(() => location.hash), '#job=' + job);
  assert.equal(await page.isDisabled('#at-fwd'), true);
  // one step back pins the view one txn behind; the graph has one node fewer, and no request is held
  const n0 = reqs.length;
  await page.click('#at-back');
  await nodes(3, L - 1);
  assert.equal(await page.isDisabled('#at-last'), false);
  assert.equal(await at(), L - 1);
  assert.equal(await page.evaluate(() => location.hash), '#job=' + job + '&txn=' + (L - 1));
  assert.match(await page.textContent('#at-label'), new RegExp('^txn ' + (L - 1) + ' of ' + L + ' · .* \\(1 behind\\)'));
  const stops = (from) => since(from, /\/delta$/).filter((u) => u.searchParams.has('stop'));   // the probe for the job's end sends none
  assert.ok(stops(n0).length >= 1 && stops(n0).every((u) => u.searchParams.get('stop') === String(L - 1) && !u.searchParams.has('wait')), 'a pinned delta sends stop and no wait');
  assert.equal((await page.evaluate(() => window.__lgui.store.pos)), L);   // the copy was rewound in place: next txn not held is stop + 1
  // the slider goes anywhere in the range, and each move syncs: back to the first write of the four, then forward again
  const slide = (v) => page.evaluate((x) => { const r = document.getElementById('at-range'); r.value = String(x); r.dispatchEvent(new Event('input', { bubbles: true })); }, v);
  await slide(L - 3);
  await nodes(1, L - 3);
  await slide(L - 1);
  await nodes(3, L - 1);
  // the job grows while the view is pinned: the view stays, the range follows
  await api('POST', `/lg/manage/job/${job}/data`, { nodes: [{ type: 'domain', value: 'w5' }] });
  await page.click('#refresh');
  await page.waitForFunction((m) => Number(document.getElementById('at-range').max) > m, L, { timeout: 8000 });
  assert.equal(await at(), L - 1);
  assert.match(await status(), /^3 nodes, 0 edges as of txn/);
  // the number: Enter or leaving the field applies; clamped to 1..latest; anything but a whole number is refused and changes nothing
  const L2 = Number(await page.getAttribute('#at-range', 'max'));
  await page.fill('#at-num', 'abc');
  await page.press('#at-num', 'Enter');
  assert.equal(await at(), L - 1);
  assert.equal(Number(await num()), L - 1, 'the field goes back to the txn shown');
  await page.fill('#at-num', '1.5');
  await page.press('#at-num', 'Enter');
  assert.equal(await at(), L - 1);
  await page.fill('#at-num', String(L - 2));
  await page.press('#at-num', 'Enter');
  await nodes(2, L - 2);
  await page.fill('#at-num', '999999');
  await page.press('#at-num', 'Enter');
  await nodes(5);
  assert.equal(await at(), null, 'the latest txn is live, not a pin');
  assert.equal(await page.evaluate(() => location.hash), '#job=' + job);
  assert.equal(Number(await num()), L2);
  assert.equal(Number(await page.inputValue('#at-range')), L2);
  await page.fill('#at-num', '0');
  await page.press('#at-num', 'Enter');
  assert.equal(await at(), 1);
  await page.fill('#at-num', String(L - 3));
  await page.focus('#at-range');   // leaving the field applies it
  await nodes(1, L - 3);
  assert.equal(await page.inputValue('#at-range'), String(L - 3));
  // the wheel over the control steps (up forward, down back, Shift by ten), and a burst of wheel events syncs once, to where it ended
  const box = await page.locator('#timebar').boundingBox();
  await page.mouse.move(box.x + box.width / 2, box.y + box.height / 2);
  await page.mouse.wheel(0, -100);
  await nodes(2, L - 2);
  await page.waitForTimeout(150);   // past the wheel's gap
  await page.mouse.wheel(0, 100);
  await nodes(1, L - 3);
  await page.waitForTimeout(150);
  await page.evaluate(() => document.getElementById('timebar').dispatchEvent(new WheelEvent('wheel', { deltaY: -100, shiftKey: true, bubbles: true, cancelable: true })));
  await nodes(5);
  await page.waitForTimeout(150);
  const n1 = reqs.length;
  const burst = await page.evaluate(() => {
    const bar = document.getElementById('timebar'), out = [];
    for (let i = 0; i < 4; i++) { const ev = new WheelEvent('wheel', { deltaY: 100, bubbles: true, cancelable: true }); bar.dispatchEvent(ev); out.push(ev.defaultPrevented); }
    const off = new WheelEvent('wheel', { deltaY: 100, bubbles: true, cancelable: true });
    document.querySelector('.panel.left').dispatchEvent(off);
    return { over: out, off: off.defaultPrevented };
  });
  assert.deepEqual(burst, { over: [true, true, true, true], off: false }, 'the wheel is taken over the control only');
  // the first event of the burst steps and the rest, inside the gap, are eaten
  await page.waitForFunction((t) => Number(document.getElementById('at-num').value) === t, L2 - 1, { timeout: 8000 });
  await page.waitForTimeout(300);
  assert.equal(await at(), L2 - 1);
  assert.deepEqual([...new Set(stops(n1).map((u) => u.searchParams.get('stop')))], [String(L2 - 1)], 'a burst inside the gap makes one step');
  // a query and the hash follow the txn shown
  await page.fill('#lgql', "n(type='domain')");
  const n2 = reqs.length;
  await page.click('#lgql-run');
  await page.waitForFunction(() => /\d+ chains? matched/.test(document.getElementById('lgql-msg').textContent), null, { timeout: 8000 });
  assert.equal(since(n2, /\/query$/)[0].searchParams.get('stop'), String(L2 - 1));
  await page.click('#lgql-clear');
  // the last-position button: back to live, the hash loses its txn, and the next write shows at once
  await page.click('#at-last');
  await nodes(5);
  assert.equal(await at(), null);
  assert.equal(await page.evaluate(() => location.hash), '#job=' + job);
  // an address with a txn opens pinned there; one at or past the end is live
  await page.goto('about:blank');
  await page.goto(ui('#job=' + job + '&txn=' + (L - 2)));
  await nodes(2, L - 2);
  assert.equal(Number(await num()), L - 2);
  await page.goto('about:blank');
  await page.goto(ui('#job=' + job + '&txn=99999999'));
  await nodes(5);
  assert.equal(await page.evaluate(() => location.hash), '#job=' + job);
});

await step('colors: stepping back through a job, where types come and go, recolors nothing', async () => {
  const types = ['domain', 'address', 'netblock', 'asn', 'country', 'mac', 'service', 'cert'];
  const job = (await api('POST', '/lg/manage/job', { config: { enabled: true }, nodes: [{ type: types[0], value: 'v0' }] })).job;
  for (const [i, t] of types.slice(1).entries()) await api('POST', `/lg/manage/job/${job}/data`, { nodes: [{ type: t, value: 'v' + (i + 1) }] });
  const colors = () => page.evaluate(() => Object.fromEntries(window.__lgui.S.colors.nodeColors));
  await page.goto('about:blank');
  await page.goto(ui('#job=' + job));
  await waitStatus(new RegExp('^' + types.length + ' nodes, 0 edges; updated'));
  const live = await colors();
  assert.deepEqual(Object.keys(live).sort(), [...types].sort());
  for (let n = types.length - 1; n >= 1; n--) {
    await page.click('#at-back');
    await waitStatus(new RegExp('^' + n + ' nodes?, 0 edges as of txn'));
    const now = await colors();
    assert.equal(Object.keys(now).length, n);
    for (const [t, c] of Object.entries(now)) assert.equal(c, live[t], t + ' kept its color with ' + n + ' types shown');
  }
  await page.click('#at-last');
  await waitStatus(new RegExp('^' + types.length + ' nodes, 0 edges; updated'));
  assert.deepEqual(await colors(), live);
});

await step('record view: asks as of the txn shown, names the creation; the job meta has its own view; both are in the address and in history', async () => {
  const adapters = { provfoo: { query: 'n()', limit: 1, autotask: false } };
  const job = (await api('POST', '/lg/manage/job', { adapters, nodes: [{ type: 'domain', value: 'then', o: { a: 1 } }] })).job;
  await api('POST', `/lg/manage/job/${job}/meta`, { owner: 'ann', stage: { n: 1 } });
  await page.goto('about:blank');
  await page.goto(ui('#job=' + job));
  await waitStatus(/1 nodes?, 0 edges/);
  await page.waitForSelector('#timebar:not([hidden])');
  const before = Number(await page.inputValue('#at-num'));
  await api('POST', `/lg/manage/job/${job}/adapters/provfoo/inject`, { query: 'n()' });
  const t = (await api('POST', '/lg/adapter/provfoo?instance=host-9', {}))[0];
  await api('POST', taskPath(t), { nodes: [{ type: 'domain', value: 'then', o: { b: 2 } }] });
  await api('POST', `/lg/manage/job/${job}/meta`, { stage: { n: 2 } });
  await page.waitForFunction((b) => Number(document.getElementById('at-num').value) > b, before, { timeout: 8000 });
  // pinned before the result landed, the node has one value and the view says where the node itself came from
  await page.fill('#at-num', String(before));
  await page.press('#at-num', 'Enter');
  await page.waitForFunction(() => /as of txn/.test(document.getElementById('status').textContent), null, { timeout: 8000 });
  await page.waitForTimeout(1500);
  await page.evaluate(() => window.__lgui.renderer.fit());
  await page.waitForTimeout(300);
  const [x, y] = await nodeXY('then');
  await page.mouse.click(x, y);
  const n0 = reqs.length;
  await page.click('#inspector button:has-text("Record view")', { timeout: 8000 });
  await page.waitForFunction(() => /^1 value from 1 transaction as of txn/.test(document.querySelector('#record .rec-sum')?.textContent), null, { timeout: 8000 });
  assert.match(await page.textContent('#record .rec-created'), /^Created by txn \d+/);
  assert.doesNotMatch(await page.textContent('#record .rec-created'), /provfoo/);
  const asked = since(n0, /\/provenance$/)[0].searchParams;
  assert.equal(asked.get('stop'), String(before));
  assert.equal(asked.get('sample'), '50000');
  // live again: the record changed since, so it is read afresh, and shows both values and who set the second
  await page.click('#at-last');
  await page.waitForFunction(() => /^2 values from 2 transactions/.test(document.querySelector('#record .rec-sum')?.textContent), null, { timeout: 8000 });
  assert.equal(since(n0, /\/provenance$/).at(-1).searchParams.has('stop'), false);
  // the job's own meta: one tree for `meta`, opened to its keys, each with the txn that wrote it
  const m0 = reqs.length;
  await page.click('#stage-view button[data-view=meta]');
  const top = '#record .rec > .rec-tree > li';
  await page.waitForFunction((q) => document.querySelectorAll(q + ' > .rec-tree > li').length === 2, top, { timeout: 8000 });
  assert.equal(since(m0, /\/provenance$/)[0].searchParams.get('record'), '0');
  assert.match(await page.textContent(top + ' > .rec-row'), /^▾meta\{2\}/);
  const owner = page.locator(top + ' > .rec-tree > li > .rec-row', { has: page.locator('.rec-key', { hasText: /^owner$/ }) });
  assert.equal(await owner.locator('.rec-val').textContent(), '"ann"');
  assert.match(await owner.locator('.rec-chip').textContent(), /^txn \d+pin/);
  assert.equal(await page.locator('#record .rec-created').count(), 0);
  assert.match(await page.evaluate(() => location.hash), /&view=meta$/);
  // Back returns to the record view, and the address alone brings a view back after a reload
  await page.goBack();
  await page.waitForFunction(() => /&view=record$/.test(location.hash) && /Created by/.test(document.querySelector('#record')?.textContent), null, { timeout: 8000 });
  await page.goForward();
  await page.reload();
  await page.waitForFunction((q) => document.querySelectorAll(q + ' > .rec-tree > li').length === 2, top, { timeout: 8000 });
  assert.equal(await page.getAttribute('#stage-view button[data-view=meta]', 'aria-pressed'), 'true');
  // the graph is still there underneath, with its tools, when asked for
  await page.click('#stage-view button[data-view=graph]');
  assert.equal(await page.isVisible('#record'), false);
  assert.equal(await page.isVisible('#graph-tools'), true);
  assert.doesNotMatch(await page.evaluate(() => location.hash), /view=/);
});

await step('fit: a checkbox that follows the graph until the view is taken, and F takes it back', async () => {
  const job = (await api('POST', '/lg/manage/job', { config: { enabled: true }, nodes: [{ type: 'domain', value: 'f1' }, { type: 'domain', value: 'f2' }] })).job;
  await page.goto('about:blank');
  await page.goto(ui('#job=' + job));
  await waitStatus(/2 nodes, 0 edges/);
  await page.waitForFunction(() => !/laying out/.test(document.getElementById('perf').textContent));
  assert.equal(await page.isChecked('#fit'), true);
  const view = () => page.evaluate(() => ({ ...window.__lgui.renderer.view }));
  const v0 = await view();
  // a new node changes the extent, and the view follows it without being asked
  await api('POST', `/lg/manage/job/${job}/data`, { nodes: [{ type: 'domain', value: 'f3' }], edges: [{ type: 'e', $src: { type: 'domain', value: 'f1' }, $tgt: { type: 'domain', value: 'f3' } }] });
  await waitStatus(/3 nodes, 1 edges/, 8000);
  await page.waitForFunction(() => !/laying out/.test(document.getElementById('perf').textContent));
  await page.waitForTimeout(500);
  assert.notDeepEqual(await view(), v0);
  assert.equal(await page.isChecked('#fit'), true);
  // zooming (a button, the wheel) or panning clears it, and the view then stays
  await page.click('#zoom-in');
  assert.equal(await page.isChecked('#fit'), false);
  const v1 = await view();
  await api('POST', `/lg/manage/job/${job}/data`, { nodes: [{ type: 'domain', value: 'f4' }] });
  await waitStatus(/4 nodes/, 8000);
  await page.waitForTimeout(500);
  assert.deepEqual(await view(), v1, 'a view the reader took is not moved');
  // F, or the checkbox, fits again at once
  await page.focus('#canvas');
  await page.keyboard.press('f');
  assert.equal(await page.isChecked('#fit'), true);
  assert.notDeepEqual(await view(), v1);
  await page.mouse.move(400, 400);
  await page.mouse.wheel(0, -200);
  await page.waitForFunction(() => !document.getElementById('fit').checked, null, { timeout: 4000 });
  await page.check('#fit');
  assert.equal(await page.evaluate(() => window.__lgui.S.autoFit), true);
});

await step('time zone: local or UTC on every page, remembered across reloads', async () => {
  const ctx2 = await browser.newContext({ viewport: { width: 1280, height: 800 }, colorScheme: 'light', timezoneId: 'Asia/Kolkata' });
  const p = await ctx2.newPage();
  p.on('pageerror', (e) => problems.push('pageerror: ' + e.message));
  const rows = () => p.waitForFunction(() => document.querySelectorAll('#a-table tbody tr').length === 3, null, { timeout: 8000 });
  await p.goto(audit('#job=' + trail.job));
  await rows();
  const when = () => p.locator('#a-table tbody td.when').first();
  const iso = await when().getAttribute('title');
  assert.equal(await p.textContent('#zone'), 'Time: local');
  assert.doesNotMatch(await when().textContent(), /UTC/);
  // India is 5:30 ahead of the UTC that the title carries
  const clock = (zone) => new Date(iso).toLocaleTimeString('en-US', { timeZone: zone, hour: 'numeric', minute: '2-digit' }).replace(/ [AP]M$/, '');
  assert.ok((await when().textContent()).includes(clock('Asia/Kolkata')), clock('Asia/Kolkata'));
  await p.click('#zone');
  assert.equal(await p.textContent('#zone'), 'Time: UTC');
  assert.match(await when().textContent(), / UTC$/);
  assert.ok((await when().textContent()).includes(clock('UTC')), clock('UTC'));
  assert.match(await p.textContent('label[for=a-since]'), /\(UTC\)/);
  // a reload keeps the choice, and the other pages read it
  await p.reload();
  await rows();
  assert.equal(await p.textContent('#zone'), 'Time: UTC');
  assert.match(await when().textContent(), / UTC$/);
  await p.goto(ui('#job=' + trail.job));
  await p.waitForFunction(() => /\d nodes?, \d+ edges; updated/.test(document.getElementById('status').textContent), null, { timeout: 8000 });
  assert.equal(await p.textContent('#zone'), 'Time: UTC');
  assert.match(await p.textContent('#at-label'), /UTC/);
  await p.goto(admin());
  assert.equal(await p.textContent('#zone'), 'Time: UTC');
  await p.click('#zone');
  assert.equal(await p.textContent('#zone'), 'Time: local');
  assert.equal(await p.evaluate(() => localStorage.getItem('lg-ui-zone')), null);
  await ctx2.close();
});

await step('history: following a link in the right pane adds an entry, Back returns, and the address selects', async () => {
  await page.goto('about:blank');
  await page.goto(ui('#job=' + id));
  await page.waitForFunction(() => /\d nodes?, \d+ edges; updated/.test(document.getElementById('status').textContent) && window.__lgui.renderer.stats.drawn > 0, null, { timeout: 8000 });
  await page.waitForTimeout(1500);
  await page.evaluate(() => window.__lgui.renderer.fit());
  const [x, y] = await nodeXY('origin');
  await page.mouse.click(x, y);
  await page.waitForFunction(() => /node of type domain/.test(document.getElementById('inspector').textContent));
  const nodeId = await page.evaluate(() => window.__lgui.S.selected.id);
  assert.equal(await page.evaluate(() => location.hash), `#job=${id}&node=${nodeId}`);
  // follow the connection to the other node
  await page.click('#inspector .links button[title="Select this node"]');
  const next = await page.evaluate(() => window.__lgui.S.selected.id);
  assert.notEqual(next, nodeId);
  assert.equal(await page.evaluate(() => location.hash), `#job=${id}&node=${next}`);
  await page.goBack();
  await page.waitForFunction((n) => window.__lgui.S.selected && window.__lgui.S.selected.id === n, nodeId);
  assert.match(await page.textContent('#inspector'), /origin/);
  await page.goForward();
  await page.waitForFunction((n) => window.__lgui.S.selected && window.__lgui.S.selected.id === n, next);
  // Escape clears it, and that too is an entry
  await page.focus('#canvas');
  await page.keyboard.press('Escape');
  assert.equal(await page.evaluate(() => location.hash), '#job=' + id);
  await page.goBack();
  await page.waitForFunction((n) => window.__lgui.S.selected && window.__lgui.S.selected.id === n, next);
  // an address that names a record opens with it selected, and one that names a missing record drops it
  await page.goto('about:blank');
  await page.goto(ui(`#job=${id}&node=${nodeId}`));
  await page.waitForFunction((n) => window.__lgui.S.selected && window.__lgui.S.selected.id === n, nodeId, { timeout: 8000 });
  assert.match(await page.textContent('#inspector'), /origin/);
  await page.goto('about:blank');
  await page.goto(ui(`#job=${id}&node=999999`));
  await page.waitForFunction(() => /\d nodes?, \d+ edges; updated/.test(document.getElementById('status').textContent), null, { timeout: 8000 });
  await page.waitForFunction((j) => location.hash === '#job=' + j, id);
  assert.equal(await page.evaluate(() => window.__lgui.S.selected), null);
});

await step('connections: one row per neighbor, a lone edge inline, several behind an expander', async () => {
  const { job: id2 } = await api('POST', '/lg/manage/job', { config: { enabled: true } });
  await api('POST', `/lg/manage/job/${id2}/data`, { chains: [
    chain(['domain', 'a'], ['cname', 'x'], ['address', 'b']),
    chain(['domain', 'a'], ['mx', 'y'], ['address', 'b']),
    chain(['domain', 'a'], ['cname', 'z'], ['address', 'c']),
  ] });
  await page.goto('about:blank');
  await page.goto(ui('#job=' + id2));
  await waitStatus(/3 nodes?, 3 edges; updated/);
  const aId = await page.evaluate(() => [...window.__lgui.store.nodes.values()].find((n) => n.value === 'a').$ID);
  await page.evaluate((n) => { location.hash += '&node=' + n; }, aId);
  await page.waitForFunction(() => /3 connections/.test(document.getElementById('inspector').textContent));
  const rows = page.locator('#inspector .links > li');
  assert.equal(await rows.count(), 2, 'two neighbors, so two rows');
  assert.equal(await page.locator('#inspector details.multi').count(), 1);
  assert.equal(await page.locator('#inspector details.multi').evaluate((d) => d.open), false, 'closed until asked');
  assert.equal(await page.locator('#inspector .paths button:visible').count(), 0);
  await page.click('#inspector details.multi > summary');
  assert.equal(await page.locator('#inspector .paths button:visible').count(), 2);
  await page.click('#inspector .paths button[title="Select this edge"]');
  await page.waitForFunction(() => window.__lgui.S.selected && window.__lgui.S.selected.kind === 'edge');
  assert.match(await page.textContent('#inspector'), /edge of type/);
  await page.goBack();
  await page.waitForFunction((n) => window.__lgui.S.selected && window.__lgui.S.selected.id === n, aId);
  await page.click('#inspector .links > li:not(:has(details)) button[title="Select this edge"]');
  await page.waitForFunction(() => window.__lgui.S.selected && window.__lgui.S.selected.kind === 'edge');
});

await step('graph: edges between the same two nodes bow apart and each can be clicked; clicking again steps on', async () => {
  const { job: id3 } = await api('POST', '/lg/manage/job', { config: { enabled: true } });
  await api('POST', `/lg/manage/job/${id3}/data`, { chains: [
    chain(['domain', 'a'], ['cname', 'x'], ['address', 'b']),
    chain(['domain', 'a'], ['mx', 'y'], ['address', 'b']),
    chain(['address', 'b'], ['ptr', 'z'], ['domain', 'a']),
  ] });
  await page.goto('about:blank');
  await page.goto(ui('#job=' + id3));
  await waitStatus(/2 nodes?, 3 edges; updated/);
  await page.waitForFunction(() => /edges drawn$/.test(document.getElementById('perf').textContent), null, { timeout: 15000 });
  // each edge's curve at its middle, in page coordinates
  const middles = () => page.evaluate(() => {
    const r = window.__lgui.renderer, c = r.canvas.getBoundingClientRect(), v = r.view;
    return r.edges.map((e, j) => {
      const s = r.edgeIdx[2 * j], t = r.edgeIdx[2 * j + 1];
      const ax = r.pos[2 * s], ay = r.pos[2 * s + 1], bx = r.pos[2 * t], by = r.pos[2 * t + 1], b = r.bends[j];
      const cx = (ax + bx) / 2 - (by - ay) * b, cy = (ay + by) / 2 + (bx - ax) * b;
      const mx = 0.25 * ax + 0.5 * cx + 0.25 * bx, my = 0.25 * ay + 0.5 * cy + 0.25 * by;
      return { id: e.$ID, x: c.left + mx * v.k + v.x, y: c.top + my * v.k + v.y };
    });
  });
  const ms = await middles();
  assert.equal(ms.length, 3);
  assert.equal(new Set(ms.map((m) => Math.round(m.x) + ',' + Math.round(m.y))).size, 3, 'three curves, three places');
  for (const m of ms) {
    await page.mouse.click(m.x, m.y);
    await page.waitForFunction((id) => window.__lgui.S.selected && window.__lgui.S.selected.id === id, m.id);
  }
  // zoomed out, the two a->b curves come within one pointer's reach: a click takes the nearest, the next click the other
  const spot = await page.evaluate(() => {
    const r = window.__lgui.renderer, c = r.canvas.getBoundingClientRect();
    const [a, b] = [0, 1].map((i) => [r.pos[2 * i] * r.view.k + r.view.x, r.pos[2 * i + 1] * r.view.k + r.view.y]);
    const f = 40 / Math.hypot(b[0] - a[0], b[1] - a[1]), mx = (a[0] + b[0]) / 2, my = (a[1] + b[1]) / 2;
    r.setView({ k: r.view.k * f, x: mx - (mx - r.view.x) * f, y: my - (my - r.view.y) * f });
    for (let dx = -12; dx <= 12; dx++) for (let dy = -12; dy <= 12; dy++) {
      const hits = r.pickAll(mx + dx, my + dy);
      if (hits.length >= 2) return { x: c.left + mx + dx, y: c.top + my + dy, ids: hits.map((h) => h.entity.$ID) };
    }
    return null;
  });
  assert.ok(spot, 'somewhere two edges are within reach');
  await page.mouse.click(spot.x, spot.y);
  await page.waitForFunction((id) => window.__lgui.S.selected && window.__lgui.S.selected.id === id, spot.ids[0]);
  await page.mouse.click(spot.x, spot.y);
  await page.waitForFunction((id) => window.__lgui.S.selected && window.__lgui.S.selected.id === id, spot.ids[1]);
  await page.mouse.move(spot.x, spot.y + 1);
  await page.mouse.move(spot.x, spot.y);
  await page.waitForFunction(() => /here: click again for the next/.test(document.getElementById('perf').textContent));
});

await step('dividers: drag, arrow keys, arrow buttons and double-click resize the side panels, and the widths are kept', async () => {
  await page.goto('about:blank');
  await page.goto(ui('#job=' + id));
  await waitStatus(/\d nodes?, \d+ edges; updated/);
  const w = () => page.evaluate(() => ({ l: document.querySelector('.panel.left').getBoundingClientRect().width, r: document.querySelector('.panel.right').getBoundingClientRect().width }));
  const w0 = await w();
  assert.equal(Math.round(w0.l), 280);
  assert.equal(Math.round(w0.r), 340);
  const bar = await page.locator('.splitter.left').boundingBox();
  await page.mouse.move(bar.x + 2, bar.y + 100);
  await page.mouse.down();
  await page.mouse.move(bar.x + 102, bar.y + 100, { steps: 4 });
  await page.mouse.up();
  assert.equal(Math.round((await w()).l), 380);
  assert.equal(await page.getAttribute('.splitter.left', 'aria-valuenow'), '380');
  // the right one grows leftwards, by keyboard
  await page.focus('.splitter.right');
  await page.keyboard.press('ArrowLeft');
  assert.equal(Math.round((await w()).r), 356);
  await page.keyboard.press('Shift+ArrowRight');
  assert.equal(Math.round((await w()).r), 292);
  // the graph keeps its size in step: the canvas fills what is left
  const gap = await page.evaluate(() => { const c = document.getElementById('canvas').getBoundingClientRect(); return Math.round(window.innerWidth - c.width - 380 - 292); });
  assert.ok(Math.abs(gap) < 20, 'canvas gap ' + gap);
  // never past the minimum, nor so far that the graph disappears
  await page.focus('.splitter.left');
  await page.keyboard.press('End');
  assert.ok((await page.evaluate(() => document.getElementById('canvas').getBoundingClientRect().width)) >= 190);
  await page.keyboard.press('Home');
  assert.equal(Math.round((await w()).l), 160);
  // kept across a reload, and a double-click puts one back
  await page.reload();
  await waitStatus(/\d nodes?, \d+ edges; updated/);
  assert.equal(Math.round((await w()).l), 160);
  assert.equal(Math.round((await w()).r), 292);
  // the arrow buttons step by 64 px: the left divider moves left (narrower), the right one left (wider)
  await page.click('.gutter.left .nudge [data-key=ArrowLeft]');
  assert.equal(Math.round((await w()).l), 160);
  await page.click('.gutter.left .nudge [data-key=ArrowRight]');
  assert.equal(Math.round((await w()).l), 224);
  await page.click('.gutter.right .nudge [data-key=ArrowLeft]');
  assert.equal(Math.round((await w()).r), 356);
  assert.equal(await page.getAttribute('.splitter.right', 'aria-valuenow'), '356');
  await page.dblclick('.splitter.left', { position: { x: 2, y: 100 } });
  await page.dblclick('.splitter.right', { position: { x: 2, y: 100 } });
  assert.deepEqual([Math.round((await w()).l), Math.round((await w()).r)], [280, 340]);
  assert.equal(await page.evaluate(() => localStorage.getItem('lg-ui-panes')), null);
  // a narrow screen stacks the panels and has no dividers
  await resize(700, 800);
  assert.equal(await page.isVisible('.splitter.left'), false);
  assert.equal(await page.isVisible('.gutter.left .nudge button'), false);
  await resize(1280, 800);
});

await step('audit view: dark mode', async () => {
  await page.goto('about:blank');
  await page.goto(audit('#job=' + trail.job));
  await page.waitForFunction(() => document.querySelectorAll('#a-table tbody tr').length === 3, null, { timeout: 8000 });
  await page.emulateMedia({ colorScheme: 'dark' });
  const bg = await page.evaluate(() => getComputedStyle(document.body).backgroundColor);
  assert.notEqual(bg, 'rgb(255, 255, 255)');
  await page.emulateMedia({ colorScheme: 'light' });
});

// axe-core's WCAG 2.2 AA rules over the page as it stands: the violations, as "rule: target" lines
const axeViolations = async () => {
  await page.addScriptTag({ content: axeSource });
  const r = await page.evaluate(() => window.axe.run(document, { runOnly: { type: 'tag', values: ['wcag2a', 'wcag2aa', 'wcag21a', 'wcag21aa', 'wcag22aa'] } }));
  return r.violations.flatMap((v) => v.nodes.map((n) => v.id + ': ' + n.target.join(' ')));
};

await step('accessibility: no WCAG 2.2 AA violations axe can find, on every page and in both themes', async () => {
  const found = [];
  await page.evaluate(() => localStorage.removeItem('lg-ui-theme'));
  for (const scheme of ['light', 'dark']) {
    await page.emulateMedia({ colorScheme: scheme });
    const check = async (what) => { for (const v of await axeViolations()) found.push(scheme + ' ' + what + ' ' + v); };
    await page.goto(base + '/');
    await check('start');
    await page.goto(ui('#job=' + id));
    await waitStatus(/\d+ nodes, \d+ edges/);
    await page.fill('#filter-text', 'origin');
    await page.waitForFunction(() => !document.getElementById('filter-matches').hidden);
    await page.click('#filter-matches summary');
    await page.click('#filter-matches li button');
    await page.waitForFunction(() => /origin/.test(document.getElementById('inspector').textContent));
    await page.click('#keys summary');
    await check('inspect');
    await page.click('#keys summary');
    await page.goto(ui('#job=' + trail.job));
    await page.waitForFunction(() => !document.getElementById('stage-view').hidden);
    await page.click('#stage-view button[data-view=meta]');
    await page.waitForFunction(() => !document.getElementById('record').hidden && document.getElementById('record').textContent.length > 0);
    await check('inspect meta view');
    await page.goto(admin());
    await page.waitForFunction(() => document.querySelectorAll('#job-table tbody tr').length > 0);
    await check('admin');
    await page.goto(admin('#job=' + id));
    await page.waitForFunction(() => !document.getElementById('watch').hidden);
    await check('admin watcher');
    await page.goto(audit('#job=' + trail.job));
    await page.waitForFunction(() => document.querySelectorAll('#a-table tbody tr').length > 0);
    await page.click('#a-table tbody tr .openbtn');
    await page.waitForFunction(() => document.querySelectorAll('#c-table tbody tr').length > 0);
    await page.click('#c-table tbody tr .openbtn');
    await page.click('#a-table td.reason summary');
    await check('audit');
    // the network demo's view page, served by the demo next to its own lgd (tools/check_ui_browser.sh)
    if (process.env.LG_NETDEMO_VIEW) {
      await page.goto(process.env.LG_NETDEMO_VIEW);
      await page.waitForFunction(() => !document.getElementById('d-timeline').hidden && /^idle/.test(document.getElementById('d-status').textContent));
      await check('netdemo view');
    }
    // the file triage demo's view, with its tree browser opened a few levels: a collection, a folder, a file, its blob
    if (process.env.LG_FSDEMO_VIEW) {
      await page.goto(process.env.LG_FSDEMO_VIEW);
      await page.waitForFunction(() => !document.getElementById('d-timeline').hidden && /^idle/.test(document.getElementById('d-status').textContent)
        && document.querySelectorAll('[role=tree] [role=treeitem]').length > 1);
      // from the keyboard: Down moves to the first folder, Right opens it, Left closes it again
      const focused = () => page.evaluate(() => [document.activeElement.querySelector('.row')?.textContent, document.activeElement.getAttribute('aria-expanded')]);
      await page.focus('[role=tree] [role=treeitem][tabindex="0"]');
      await page.keyboard.press('ArrowDown');
      assert.deepEqual(await focused(), ['▸data/', 'false']);
      await page.keyboard.press('ArrowRight');
      await page.waitForFunction(() => document.activeElement.getAttribute('aria-expanded') === 'true');
      await page.keyboard.press('ArrowLeft');
      await page.waitForFunction(() => document.activeElement.getAttribute('aria-expanded') === 'false');
      for (const label of ['dist/', 'app.zip', 'content: zip']) {
        const item = page.locator('[role=treeitem] > .row', { hasText: label }).first();
        await item.click();
        await page.waitForFunction((l) => [...document.querySelectorAll('[role=treeitem][aria-expanded=true] > .row')].some((r) => r.textContent.includes(l)), label);
      }
      await check('fsdemo view');
    }
  }
  await page.emulateMedia({ colorScheme: 'light' });
  if (found.length) throw new Error(found.length + ' violation(s): ' + found.slice(0, 5).join(' | '));
});

await step('no console errors or warnings', async () => { assert.deepEqual(problems, []); });
if (problems.length) console.log(problems.join('\n'));

await browser.close();
console.log(failures ? failures + ' failed' : 'all passed');
process.exit(failures ? 1 : 0);
