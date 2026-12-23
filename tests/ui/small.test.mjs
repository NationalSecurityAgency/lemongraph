import test from 'node:test';
import assert from 'node:assert/strict';
import { hashString, typeHue, typeColor, hueColor, assignColors, StickyHues, hslToRgb, contrast, PANEL, MIN_CONTRAST } from '../../ui/colors.js';
import { readFileSync } from 'node:fs';
import { Grid, distToSegment, nearestEdge, edgesNear, edgeBends, control, distToQuad, loopRadius, loopCircle, loopAngle, arrowOnCurve, quadAt, BEND } from '../../ui/spatial.js';
import * as vp from '../../ui/viewport.js';
import { loadPref, savePref, effective, nextPref } from '../../ui/theme.js';
import { makeApi, scopeFromSearch, jobFromHash, hashParams, hashSelection, hashView, inspectHash, siteInterfaces, isReadOnly, ApiError } from '../../ui/api.js';

// the light and dark values of a custom property in style.css ("var(--is-light, DARK) var(--is-dark, LIGHT)") as [r, g, b]
const cssColor = (name) => {
  const m = new RegExp('--' + name + ': var\\(--is-light, #(\\w{6})\\) var\\(--is-dark, #(\\w{6})\\)').exec(readFileSync(new URL('../../ui/style.css', import.meta.url), 'utf8'));
  const rgb = (x) => [0, 2, 4].map((i) => parseInt(x.slice(i, i + 2), 16));
  return { dark: rgb(m[1]), light: rgb(m[2]) };
};

test('every group color has 4.5:1 against the panel, and at least that against the page and the canvas', () => {
  assert.deepEqual(cssColor('panel'), { light: [...PANEL.light], dark: [...PANEL.dark] });
  assert.deepEqual(hslToRgb(240, 68, 40), [33, 33, 171]);
  assert.equal(contrast([255, 255, 255], [0, 0, 0]), 21);
  const bgs = ['panel', 'bg', 'canvas'].map(cssColor);
  for (const theme of ['light', 'dark']) {
    for (let h = 0; h < 360; h++) {
      const [, hue, s, l] = /hsl\((\d+),(\d+)%,(\d+)%\)/.exec(hueColor(h, theme)).map(Number);
      assert.equal(hue, h);
      for (const bg of bgs) assert.ok(contrast(hslToRgb(h, s, l), bg[theme]) >= MIN_CONTRAST, theme + ' hue ' + h + ' at ' + l + '%');
    }
  }
  assert.equal(hueColor(240, 'light'), 'hsl(240,68%,40%)');   // a hue that passes keeps the base lightness
});

test('colors are stable, themed, and kept apart', () => {
  assert.equal(hashString('domain'), hashString('domain'));
  assert.notEqual(hashString('domain'), hashString('address'));
  assert.equal(typeColor('domain', 'light'), typeColor('domain', 'light'));
  assert.notEqual(typeColor('domain', 'light'), typeColor('domain', 'dark'));
  const h = typeHue('x');
  assert.ok(h >= 0 && h < 360);
  const types = ['domain', 'address', 'netblock', 'asn', 'country', 'mac', 'service', 'cert'];
  const a = assignColors(types, 'dark'), b = assignColors([...types].reverse(), 'dark');
  assert.deepEqual([...a], [...b]);
  const hues = [...a.values()].map((c) => +/hsl\((\d+)/.exec(c)[1]);
  assert.equal(new Set(hues).size, hues.length);
  const gap = 12;
  for (let i = 0; i < hues.length; i++) for (let j = i + 1; j < hues.length; j++) {
    const d = Math.abs(hues[i] - hues[j]);
    assert.ok(Math.min(d, 360 - d) >= gap, hues[i] + ' ' + hues[j]);
  }
  assert.equal(assignColors([], 'light').size, 0);
});

test('assignColors matches the quadratic reference and stays linear at 100k types', () => {
  const reference = (types) => {
    const list = [...types].sort();
    const gap = Math.min(40, 300 / (list.length + 1));
    const used = [], out = [];
    const near = (a, b) => { const d = Math.abs(a - b); return Math.min(d, 360 - d) < gap; };
    for (const t of list) {
      const h0 = Math.round(typeHue(t));
      let h = h0, tries = 0;
      while (tries < 12 && used.some((u) => near(u, h))) h = (h0 + 29 * ++tries) % 360;
      if (used.some((u) => near(u, h))) {
        let best = -1;
        for (let d = 0; d < 360; d++) {
          const c = (h0 + d) % 360;
          const m = Math.min(...used.map((u) => { const x = Math.abs(u - c); return Math.min(x, 360 - x); }));
          if (m > best) { best = m; h = c; }
        }
      }
      used.push(h);
      out.push([t, h % 360]);
    }
    return out;
  };
  for (const n of [1, 2, 8, 40, 150, 400, 700]) {
    const types = Array.from({ length: n }, (_, i) => 'type-' + i);
    const got = [...assignColors(types, 'light')].map(([t, c]) => [t, +/hsl\((\d+)/.exec(c)[1]]);
    assert.deepEqual(got, reference(types), 'n=' + n);
  }
  const big = Array.from({ length: 100000 }, (_, i) => 't' + i);
  const t0 = Date.now();
  const colors = assignColors(big, 'dark');
  assert.equal(colors.size, big.length);
  assert.ok(Date.now() - t0 < 5000, 'assignColors took ' + (Date.now() - t0) + ' ms');
  for (const c of colors.values()) { const h = +/hsl\((\d+)/.exec(c)[1]; assert.ok(h >= 0 && h < 360); }
});

test('grid finds the nearest node, honors radius, skips non-finite positions', () => {
  const g = new Grid(10);
  g.build(new Float32Array([0, 0, 50, 50, NaN, 3, -30, -30]), 4);
  assert.equal(g.nearest(1, 1, 5), 0);
  assert.equal(g.nearest(48, 52, 5), 1);
  assert.equal(g.nearest(-29, -31, 5), 3);
  assert.equal(g.nearest(25, 25, 5), -1);
  assert.equal(g.nearest(56, 50, 5), -1);
  assert.equal(g.nearest(56, 50, 5, (i) => (i === 1 ? 6 : 0)), 1);
  assert.equal(new Grid().nearest(0, 0, 5), -1);
});

test('segment distance and nearest edge', () => {
  assert.equal(distToSegment(5, 3, 0, 0, 10, 0), 3);
  assert.equal(distToSegment(-4, 3, 0, 0, 10, 0), 5);
  assert.equal(distToSegment(1, 1, 2, 2, 2, 2), Math.SQRT2);
  const pos = [0, 0, 10, 0, 0, 10];
  const idx = [0, 1, 0, 2];
  assert.equal(nearestEdge(pos, idx, 2, 5, 1, 2), 0);
  assert.equal(nearestEdge(pos, idx, 2, 1, 5, 2), 1);
  assert.equal(nearestEdge(pos, idx, 2, 50, 50, 2), -1);
  assert.equal(nearestEdge(pos, idx, 2, 5, 1, 2, 1), -1);
});

test('sticky hues: a group keeps its hue as others come and go; a set seen at once is order-free', () => {
  const all = ['domain', 'address', 'netblock', 'asn', 'country', 'mac'];
  const s = new StickyHues();
  s.add(['domain', 'address']);
  const first = s.toJSON();
  s.add(all);
  s.add(['domain']);                 // a step back in history: fewer groups, nothing moves
  for (const g of ['domain', 'address']) assert.equal(s.toJSON()[g], first[g]);
  assert.equal(s.add(['domain', 'mac']), false, 'nothing new');
  // all at once, in any order: the same hues as assignColors gives that set
  const a = new StickyHues(), b = new StickyHues();
  a.add(all); b.add([...all].reverse());
  assert.deepEqual(a.toJSON(), b.toJSON());
  assert.deepEqual([...a.colors(all, 'dark')], [...assignColors(all, 'dark')]);
  // a newcomer keeps clear of the hues already out
  const hs = Object.values(s.toJSON());
  for (let i = 0; i < hs.length; i++) for (let j = i + 1; j < hs.length; j++) assert.notEqual(hs[i], hs[j]);
});

test('every edge bows to the right of its direction; repeats bow further; loops grow', () => {
  // edges: a->b, b->a, a->b again, a->a, a->a again, b->c
  const idx = [0, 1, 1, 0, 0, 1, 0, 0, 0, 0, 1, 2];
  const b = edgeBends(idx, 6);
  assert.deepEqual([...b].map((x) => Math.round(x * 100) / 100), [BEND, BEND, 2 * BEND, 0, 1, BEND].map((x) => Math.round(x * 100) / 100));
  // a at (0,0), b at (10,0): which side of the line a-b each control point is on (the sign of its y)
  const side = (s, t, bend) => Math.sign(control(s[0], s[1], t[0], t[1], bend)[1]);
  const A = [0, 0], B = [10, 0];
  assert.equal(side(A, B, b[0]), 1);
  assert.equal(side(B, A, b[1]), -1);                       // b->a bows the other way
  assert.ok(control(0, 0, 10, 0, b[2])[1] > control(0, 0, 10, 0, b[0])[1]);   // the second a->b bows further out
  assert.ok(loopRadius(b[4]) > loopRadius(b[3]));
});

test('curve distance, and picking one of two edges between the same nodes', () => {
  const [cx, cy] = control(0, 0, 10, 0, BEND);
  const mid = [0.25 * 0 + 0.5 * cx + 0.25 * 10, 0.5 * cy];   // the curve at t = 1/2
  assert.ok(distToQuad(mid[0], mid[1], 0, 0, cx, cy, 10, 0) < 0.05);
  assert.ok(Math.abs(distToQuad(5, 0, 0, 0, cx, cy, 10, 0) - mid[1]) < 0.05);
  // a->b and b->a: straight they would be one line; drawn, each is on its own side
  const pos = [0, 0, 100, 0], idx = [0, 1, 1, 0], bends = edgeBends(idx, 2);
  assert.equal(nearestEdge(pos, idx, 2, 50, 10, 3, 0, bends), 0);
  assert.equal(nearestEdge(pos, idx, 2, 50, -10, 3, 0, bends), 1);
  assert.deepEqual(edgesNear(pos, idx, 2, 50, 0, 3), [0, 1]);            // straight, both are there: nearest first, then by index
  assert.deepEqual(edgesNear(pos, idx, 2, 50, 9, 25, 0, bends), [0, 1]);
  assert.deepEqual(edgesNear(pos, idx, 2, 50, -9, 25, 0, bends), [1, 0]);
  // a loop is hit on its circle as placed, not at its node; one not placed is not hit
  const lp = [0, 0], li = [0, 0], lb = edgeBends(li, 1), L = loopCircle(0, 0, 5, lb[0], 0), far = L[0] + L[2];
  assert.equal(nearestEdge(lp, li, 1, far, 0, 1, 0, lb, new Map([[0, L]])), 0);
  assert.equal(nearestEdge(lp, li, 1, L[0], 0, 1, 0, lb, new Map([[0, L]])), -1);
  assert.equal(nearestEdge(lp, li, 1, far, 0, 1, 0, lb, new Map()), -1);
});

test('a loop leaves and returns on the node\'s rim, outside it, and nests with the next', () => {
  const near = (a, b) => Math.abs(a - b) < 1e-9;
  for (const [r, angle] of [[3, 0], [9, 2], [9, -1]]) {
    const [cx, cy, R, a0, a1] = loopCircle(10, 20, r, 0, angle);
    const end = (a) => [cx + R * Math.cos(a), cy + R * Math.sin(a)];
    for (const a of [a0, a1]) { const [x, y] = end(a); assert.ok(near(Math.hypot(x - 10, y - 20), r)); }
    const [mx, my] = end((a0 + a1) / 2);   // the middle of the arc: furthest out, the way the loop points
    assert.ok(Math.hypot(mx - 10, my - 20) > r + R);
    assert.ok(near(Math.atan2(my - 20, mx - 10), Math.atan2(Math.sin(angle), Math.cos(angle))));
    const next = loopCircle(10, 20, r, 1, angle);
    assert.ok(next[2] > R && Math.hypot(next[0] - 10, next[1] - 20) > Math.hypot(cx - 10, cy - 20));
  }
});

test('loops point into the widest gap, and stay in theirs while it is about as wide', () => {
  const near = (a, b) => Math.abs(a - b) < 1e-9, P = Math.PI;
  assert.ok(near(loopAngle([0]), P));                        // only the label, to the right: the loop goes left
  assert.ok(near(loopAngle([0, P / 2]), 5 * P / 4));
  assert.ok(near(loopAngle([0, -P / 2]), 3 * P / 4));        // negative angles count the same
  // gaps of 0.9 pi (around 0.45 pi) and 1.1 pi (around 1.45 pi)
  const dirs = [0, 0.9 * P];
  assert.ok(near(loopAngle(dirs), 1.45 * P));
  assert.ok(near(loopAngle(dirs, 0.3 * P), 0.45 * P));        // its own gap is 0.82 of the widest: it stays
  assert.ok(near(loopAngle([0, 0.6 * P], 0.3 * P), 1.3 * P)); // 0.6 / 1.4 of it: it moves
});

test('an arrowhead\'s tip and the middle of its back are on the curve, the tip just off the target', () => {
  // distance to the curve, finer than distToQuad's 16 segments
  const off = (x, y, cx, cy) => {
    let best = Infinity, [x0, y0] = [0, 0];
    for (let i = 1; i <= 4000; i++) { const [x1, y1] = quadAt(0, 0, cx, cy, 60, 10, i / 4000); best = Math.min(best, distToSegment(x, y, x0, y0, x1, y1)); x0 = x1; y0 = y1; }
    return best;
  };
  for (const bend of [0, BEND, 3 * BEND]) {
    const [cx, cy] = control(0, 0, 60, 10, bend);
    const [hx, hy, bx, by] = arrowOnCurve(0, 0, cx, cy, 60, 10, 7, 3.5);
    assert.ok(off(hx, hy, cx, cy) < 1e-3);
    assert.ok(off(bx, by, cx, cy) < 1e-3);
    assert.ok(Math.abs(Math.hypot(hx - 60, hy - 10) - 7) < 1e-3);
    assert.ok(Math.abs(Math.hypot(hx - bx, hy - by) - 3.5) < 1e-3);
    assert.ok(Math.hypot(bx - 60, by - 10) > 7);             // the back is further from the target than the tip
  }
  assert.deepEqual(quadAt(0, 0, 5, 5, 10, 0, 0.5), [5, 2.5]);
  assert.equal(arrowOnCurve(0, 0, 0, 0, 8, 0, 7, 3.5), null);  // the nodes nearly touch: no room
});

test('grid lists every node within reach, nearest first', () => {
  const g = new Grid(10);
  g.build([0, 0, 3, 0, 1, 0, 40, 0], 4);
  assert.deepEqual(g.within(0.9, 0, 5), [2, 0, 1]);
  assert.deepEqual(g.within(100, 0, 5), []);
});

test('viewport conversions round-trip; zoom keeps the point under the cursor; clamps', () => {
  const v = { k: 2, x: 30, y: -10 };
  const [gx, gy] = vp.toGraph(v, 100, 50);
  assert.deepEqual(vp.toScreen(v, gx, gy), [100, 50]);
  const z = vp.zoomAt(v, 100, 50, 1.5);
  const [zx, zy] = vp.toGraph(z, 100, 50);
  assert.ok(Math.abs(zx - gx) < 1e-9 && Math.abs(zy - gy) < 1e-9);
  assert.equal(z.k, 3);
  assert.equal(vp.zoomAt(v, 0, 0, 1e9).k, vp.MAX_K);
  assert.equal(vp.zoomAt(v, 0, 0, 1e-9).k, vp.MIN_K);
});

test('bounds, fit and centerOn', () => {
  assert.equal(vp.bounds([], 0), null);
  assert.deepEqual(vp.bounds([0, 0, NaN, 5, 10, 20], 3), { x0: 0, y0: 0, x1: 10, y1: 20 });
  const f = vp.fit({ x0: 0, y0: 0, x1: 100, y1: 50 }, 300, 200, 50);
  assert.equal(f.k, 2);
  assert.deepEqual(vp.toScreen(f, 50, 25), [150, 100]);
  assert.equal(vp.fit({ x0: 1, y0: 1, x1: 1, y1: 1 }, 300, 200, 0).k, vp.MAX_K);
  assert.deepEqual(vp.fit(null, 300, 200), { k: 1, x: 150, y: 100 });
  const c = vp.centerOn({ k: 2, x: 0, y: 0 }, 10, 10, 200, 100);
  assert.deepEqual(vp.toScreen(c, 10, 10), [100, 50]);
});

function store(init, failing) {
  const m = new Map(Object.entries(init || {}));
  return {
    getItem(k) { if (failing) throw new Error('blocked'); return m.has(k) ? m.get(k) : null; },
    setItem(k, v) { if (failing) throw new Error('blocked'); m.set(k, v); },
    removeItem(k) { if (failing) throw new Error('blocked'); m.delete(k); },
    m,
  };
}

test('theme preference tolerates missing and blocked storage', () => {
  assert.equal(loadPref(store()), 'auto');
  assert.equal(loadPref(store({ 'lg-ui-theme': 'dark' })), 'dark');
  assert.equal(loadPref(store({ 'lg-ui-theme': 'pink' })), 'auto');
  assert.equal(loadPref(store({}, true)), 'auto');
  assert.equal(loadPref(null), 'auto');
  const s = store();
  assert.equal(savePref(s, 'light'), true);
  assert.equal(s.m.get('lg-ui-theme'), 'light');
  assert.equal(savePref(s, 'auto'), true);
  assert.equal(s.m.size, 0);
  assert.equal(savePref(store({}, true), 'dark'), false);
  assert.equal(savePref(null, 'dark'), false);
  assert.equal(effective('auto', true), 'dark');
  assert.equal(effective('auto', false), 'light');
  assert.equal(effective('light', true), 'light');
  assert.deepEqual(['auto', 'light', 'dark'].map(nextPref), ['light', 'dark', 'auto']);
});

function fakeFetch(handler) {
  const calls = [];
  const fn = async (url, opts) => {
    calls.push(url);
    const r = handler(url, opts);
    if (r instanceof Error) throw r;
    const status = r.status || 200;
    const text = typeof r.body === 'string' ? r.body : JSON.stringify(r.body === undefined ? null : r.body);
    return { ok: status < 400, status, headers: new Map(Object.entries(r.headers || {})), text: async () => text };
  };
  fn.calls = calls;
  return fn;
}

test('api builds relative urls with scope and skips empty parameters', async () => {
  const f = fakeFetch((u) => ({ body: u.includes('summary') ? [{ total: 1 }, { job: 'x' }] : u.includes('/query') ? [{ pos: 1 }, { end: { chains: 0 } }] : [{ a: 1 }] }));
  const api = makeApi({ base: '../', fetchImpl: f, scope: scopeFromSearch('?user=al%20ice&role=a&role=b&x=1') });
  await api.delta('j 1', { pos: 5, limit: 100 });
  assert.equal(f.calls[0], '../lg/job/j%201/delta?user=al%20ice&role=a&role=b&pos=5&limit=100&wait=false');
  await api.delta('j', { pos: 5, limit: 100, wait: true, stop: 3 });
  assert.equal(f.calls[1], '../lg/job/j/delta?user=al%20ice&role=a&role=b&pos=5&limit=100&stop=3');   // a request with a stop is not held
  await api.query('j', { query: 'a b', stop: 4 });
  assert.equal(f.calls[2], '../lg/job/j/query?user=al%20ice&role=a&role=b&query=a%20b&stop=4');
  await api.meta('j');
  assert.equal(f.calls[3], '../lg/job/j/meta?user=al%20ice&role=a&role=b');
  await api.listJobs();
  assert.equal(f.calls[4], '../lg/job?user=al%20ice&role=a&role=b');
  const sm = await api.jobSummaries({ limit: 200 });
  assert.equal(f.calls[5], '../lg/job?user=al%20ice&role=a&role=b&summary=true&limit=200');
  assert.deepEqual(sm, { jobs: [{ job: 'x' }], total: 1 });
  const f2 = fakeFetch(() => ({ body: [{ total: 7, more: true }, { job: 'x' }] }));
  assert.deepEqual(await makeApi({ base: '', fetchImpl: f2 }).jobSummaries({ limit: 1 }), { jobs: [{ job: 'x' }], total: 7 });
  assert.deepEqual(scopeFromSearch(''), []);
  assert.deepEqual(scopeFromSearch('?role=a&role=b'), [], 'a role without a user is not passed on: the API answers it with a 400');
});

test('api reads the header element of a query, a summary and a task list; errors become ApiError', async () => {
  const f = fakeFetch((u) => u.includes('/query') ? { body: u.includes('bad') ? [{ pos: 7 }, [1], { end: { chains: 1, error: 'LIMIT', message: 'budget' } }]
    : [{ pos: 7 }, [1], { end: { chains: 1, more: true } }] }
    : u.includes('/tasks') ? { body: [{ more: true, cursor: 't2' }, { task: 't1' }] }
    : u.includes('missing') ? { status: 404, body: { error: 'NOT_FOUND', message: 'no such job' } }
    : u.includes('cut') ? { body: '[[1,' }
    : u.includes('down') ? new Error('net') : { body: {} });
  const api = makeApi({ base: '', fetchImpl: f });
  assert.deepEqual(await api.query('j', { query: 'type="domain"', limit: 5 }), { chains: [[1]], more: true, pos: 7, error: null });
  assert.deepEqual(await api.query('j', { query: 'bad' }), { chains: [[1]], more: false, pos: 7, error: { code: 'LIMIT', message: 'budget' } });
  assert.deepEqual(await api.tasks('j', { limit: 3 }), { tasks: [{ task: 't1' }], more: true });
  await assert.rejects(api.status('missing'), (e) => e instanceof ApiError && e.status === 404 && e.code === 'NOT_FOUND' && /no such job/.test(e.message));
  await assert.rejects(api.status('cut'), (e) => e.code === 'BAD_JSON');
  await assert.rejects(api.status('down'), (e) => e.code === 'NETWORK');
});

test('api writes send JSON with the method asked for; tasks can be filtered by state', async () => {
  const f = fakeFetch((u, o) => (o.method === 'DELETE' ? { status: 204, body: '' } : { body: u.includes('/tasks') ? [{}] : { ok: true } }));
  const calls = [];
  const spy = async (u, o) => { calls.push([u, o]); return f(u, o); };
  const api = makeApi({ base: '../', fetchImpl: spy, scope: scopeFromSearch('?user=u') });
  await api.setConfig('j 1', { enabled: false });
  assert.equal(calls[0][0], '../lg/manage/job/j%201/config?user=u');
  assert.equal(calls[0][1].method, 'POST');
  assert.equal(calls[0][1].body, '{"enabled":false}');
  assert.equal(calls[0][1].headers['Content-Type'], 'application/json');
  await api.deleteJob('j');
  assert.equal(calls[1][0], '../lg/manage/job/j?user=u');
  assert.equal(calls[1][1].method, 'DELETE');
  assert.equal(calls[1][1].body, undefined);
  await api.config('j');
  assert.equal(calls[2][1].method, 'GET');
  assert.equal(calls[2][1].body, undefined);
  await api.tasks('j', { limit: 5, state: 'retry' });
  assert.equal(calls[3][0], '../lg/job/j/tasks?user=u&limit=5&state=retry');
  const bad = makeApi({ base: '', fetchImpl: fakeFetch(() => ({ status: 400, body: { error: 'BAD_REQUEST', message: 'priority out of range' } })) });
  await assert.rejects(bad.setConfig('j', { priority: 999 }), (e) => e instanceof ApiError && e.status === 400);
});

test('read-only flag from the gateway header, seen on every answer including errors', async () => {
  const h = (v) => new Map(v === undefined ? [] : [['x-lg-ui-read-only', v]]);
  assert.deepEqual(['true', 'TRUE', ' 1 '].map((v) => isReadOnly(h(v))), [true, true, true]);
  assert.deepEqual(['false', '0', '', 'yes'].map((v) => isReadOnly(h(v))), [false, false, false, false]);
  assert.equal(isReadOnly(h()), false);
  assert.equal(isReadOnly(null), false);
  const seen = [];
  const f = fakeFetch((u) => (u.includes('bad') ? { status: 404, body: { error: 'NOT_FOUND' }, headers: { 'x-lg-ui-read-only': 'true' } } : { body: {} }));
  const api = makeApi({ base: '', fetchImpl: f, onResponse: (hd) => seen.push(isReadOnly(hd)) });
  await api.status('ok');
  await assert.rejects(api.status('bad'));
  assert.deepEqual(seen, [false, true]);
});

test('job hash decodes, and a malformed escape is treated as no job', () => {
  assert.equal(jobFromHash('#job=a%20b'), 'a b');
  assert.equal(jobFromHash('#admin'), '');
  assert.equal(jobFromHash(''), '');
  assert.equal(jobFromHash('#job=%E0%A4%A'), '');
  assert.equal(jobFromHash('#job=%'), '');
  assert.equal(jobFromHash('#job=abc&record=7'), 'abc');
  assert.equal(jobFromHash('#record=7&job=abc'), 'abc');
});

test('hash parameters: pairs decoded, junk and bad escapes left out', () => {
  assert.deepEqual([...hashParams('#job=a&adapter=x%20y&record=7')], [['job', 'a'], ['adapter', 'x y'], ['record', '7']]);
  assert.deepEqual([...hashParams('#job=a&bad=%&=v&novalue&ok=1')], [['job', 'a'], ['ok', '1']]);
  assert.deepEqual([...hashParams('')], []);
});

test('audit: repeated filters, the header split off, rows kept in order', async () => {
  const seen = [];
  const f = fakeFetch((u) => { seen.push(u); return { body: [{ more: true, cursor: '2' }, { seq: 1 }, { seq: 2 }] }; });
  const api = makeApi({ base: '', fetchImpl: f, scope: scopeFromSearch('?user=u') });
  const got = await api.audit('j1', { adapter: ['A', 'B'], task: [], state: 'error', limit: 2, cursor: undefined, record: 5 });
  assert.deepEqual(got, { rows: [{ seq: 1 }, { seq: 2 }], more: true, cursor: '2' });
  assert.equal(seen[0], 'lg/job/j1/audit?user=u&adapter=A&adapter=B&state=error&limit=2&record=5');
  const last = await makeApi({ base: '', fetchImpl: fakeFetch(() => ({ body: [{}] })) }).audit('j1', {});
  assert.deepEqual(last, { rows: [], more: false, cursor: undefined });
});

test('writes: the range asked for, the raw answer back', async () => {
  const seen = [];
  const f = fakeFetch((u) => { seen.push(u); return { body: [{ pos: 7 }, { $txn: 4 }] }; });
  const got = await makeApi({ base: '', fetchImpl: f, scope: scopeFromSearch('?user=u') }).writes('j1', { pos: 4, end: 7, limit: 200 });
  assert.deepEqual(got, [{ pos: 7 }, { $txn: 4 }]);
  assert.equal(seen[0], 'lg/job/j1/writes?user=u&pos=4&end=7&limit=200');
});

test('siteInterfaces names the served pages, and is null when the landing page cannot say', async () => {
  const ok = async () => ({ ok: true, json: async () => ({ interfaces: [{ name: 'inspect' }, { name: 'docs' }] }) });
  assert.deepEqual(await siteInterfaces('http://x/', ok), ['inspect', 'docs']);
  assert.equal(await siteInterfaces('http://x/', async () => ({ ok: false })), null);
  assert.equal(await siteInterfaces('http://x/', async () => { throw new Error('down'); }), null);
  assert.equal(await siteInterfaces('http://x/', async () => ({ ok: true, json: async () => ({}) })), null);
});

test('easing a view: the zoom moves geometrically, the offset linearly, and a view within a hair of the target is the target', () => {
  const cur = { k: 1, x: 0, y: 10 }, to = { k: 4, x: 100, y: 30 };
  assert.deepEqual(vp.easeView(cur, to, 0.5), { k: 2, x: 50, y: 20 });
  assert.deepEqual(vp.easeView(cur, to, 0), cur);
  assert.deepEqual(vp.easeView(cur, to, 1), to);
  const near = { k: 4.001, x: 100.2, y: 29.9 };
  assert.equal(vp.easeView(near, to, 0.2), to);
});

test('the inspect address names the job, the txn pinned and the record selected', () => {
  assert.equal(inspectHash('', 5, { kind: 'node', id: 3 }), '');
  assert.equal(inspectHash('j 1', null, null), '#job=j%201');
  assert.equal(inspectHash('j', 7, null), '#job=j&txn=7');
  assert.equal(inspectHash('j', null, { kind: 'edge', id: 12 }), '#job=j&edge=12');
  assert.equal(inspectHash('j', 7, { kind: 'node', id: 3 }), '#job=j&txn=7&node=3');
});

test('the address names what the graph stage shows, and the graph is the default', () => {
  assert.equal(inspectHash('j', 7, { kind: 'node', id: 3 }, 'record'), '#job=j&txn=7&node=3&view=record');
  assert.equal(inspectHash('j', null, null, 'meta'), '#job=j&view=meta');
  assert.equal(inspectHash('j', null, null, 'graph'), '#job=j');
  const view = (h) => hashView(hashParams(h));
  assert.equal(view('#job=j&view=record'), 'record');
  assert.equal(view('#job=j&view=meta'), 'meta');
  for (const other of ['#job=j', '#job=j&view=graph', '#job=j&view=x', '#job=j&view=']) assert.equal(view(other), 'graph', other);
});

test('a provenance request carries the record, one path per target, the txn and how many atoms to list', async () => {
  const seen = [];
  const api = makeApi({ base: 'http://x/', fetchImpl: async (u) => { seen.push(u); return { ok: true, status: 200, headers: new Headers(), text: async () => '{}' }; } });
  await api.provenance('j', { record: 5, paths: [['a', 'b']], stop: 9, sample: 50000 });
  await api.provenance('j', { record: 0, paths: [] });
  assert.equal(seen[0], 'http://x/lg/job/j/provenance?record=5&path=' + encodeURIComponent('["a","b"]') + '&stop=9&sample=50000');
  assert.equal(seen[1], 'http://x/lg/job/j/provenance?record=0');
});

test('a record in the address is a node or edge ID that is a positive whole number', () => {
  const sel = (h) => hashSelection(hashParams(h));
  assert.deepEqual(sel('#job=j&node=3'), { kind: 'node', id: 3 });
  assert.deepEqual(sel('#job=j&txn=2&edge=12'), { kind: 'edge', id: 12 });
  for (const bad of ['#job=j', '#job=j&node=0', '#job=j&node=-1', '#job=j&node=1.5', '#job=j&node=x', '#job=j&edge=99999999999999999999']) assert.equal(sel(bad), null, bad);
});
