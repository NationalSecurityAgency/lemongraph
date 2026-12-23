import test from 'node:test';
import assert from 'node:assert/strict';
import { sampleFromJob } from '../../ui/watch.js';
import { Ring, TASK_STATES, tallyTasks, fmtCapped, fmtCount, isNil, cpuPercent, sampleFromUsage, ringToSeries, adapterOrder, niceMax, fmtBytes, fmtAge, jobRow, sortRows, nextSort, sum } from '../../ui/stats.js';

test('ring keeps only the newest cap samples', () => {
  const r = new Ring(3);
  assert.deepEqual(r.toArray(), []);
  for (let i = 1; i <= 5; i++) r.push(i);
  assert.deepEqual(r.toArray(), [3, 4, 5]);
  r.toArray().push(9);
  assert.deepEqual(r.toArray(), [3, 4, 5]);
  assert.equal(new Ring(0).cap, 1);
});

test('cpu percent from two samples; gaps and counter resets give null', () => {
  assert.equal(cpuPercent({ t: 0, cpu_us: 0 }, { t: 1000, cpu_us: 500000 }), 50);
  assert.equal(cpuPercent({ t: 0, cpu_us: 0 }, { t: 1000, cpu_us: 2000000 }), 200);
  assert.equal(cpuPercent(null, { t: 1, cpu_us: 1 }), null);
  assert.equal(cpuPercent({ t: 0, cpu_us: null }, { t: 1000, cpu_us: 1 }), null);
  assert.equal(cpuPercent({ t: 0, cpu_us: 5 }, { t: 1000, cpu_us: 1 }), null);
  assert.equal(cpuPercent({ t: 1000, cpu_us: 0 }, { t: 1000, cpu_us: 1 }), null);
});

const usage = (over) => Object.assign({
  time: '2026-11-19T10:00:00Z',
  storage: { jobs: 3, enabled: 2, bytes: 1000, free_bytes: 500, total_bytes: 2000 },
  host: { load: [1, 2, 3], mem_total: 8000, mem_available: 3000 },
  process: { processes: 2, rss_bytes: 4096, cpu_us: 1000000 },
  adapters: {}, series: { window: 'minute', step_seconds: 60, start: '2026-11-19T09:01:00Z', buckets: 60, adapters: {} },
}, over);

test('usage sample, with platform gaps left null', () => {
  const s = sampleFromUsage(usage(), 5000, { t: 4000, cpu_us: 500000 });
  assert.equal(s.jobs, 3); assert.equal(s.free, 500); assert.equal(s.load1, 1); assert.equal(s.memUsed, 5000); assert.equal(s.rss, 4096);
  assert.equal(s.cpu, 50);
  const n = sampleFromUsage(usage({ host: { load: null, mem_total: null, mem_available: null }, process: { processes: null, rss_bytes: null, cpu_us: null }, storage: { jobs: 0, enabled: 0, bytes: 0, free_bytes: null, total_bytes: null } }), 1, null);
  assert.equal(n.load1, null); assert.equal(n.memUsed, null); assert.equal(n.rss, null); assert.equal(n.cpu, null); assert.equal(n.free, null);
});

test('ring to series: bucket times, zero fill, unknown adapter', () => {
  const ser = { window: 'hour', step_seconds: 3600, start: '2026-11-18T10:00:00Z', buckets: 3, adapters: { a: { claims: [1, 0, 4], completions: [0, 2, 3] } } };
  const pts = ringToSeries(ser, 'a');
  assert.deepEqual(pts.map((p) => p.claims), [1, 0, 4]);
  assert.deepEqual(pts.map((p) => p.completions), [0, 2, 3]);
  assert.equal(pts[1].t - pts[0].t, 3600000);
  assert.equal(pts[0].t, Date.parse('2026-11-18T10:00:00Z'));
  assert.equal(sum(pts, 'claims'), 5);
  assert.deepEqual(ringToSeries(ser, 'nope').map((p) => p.claims), [0, 0, 0]);
  assert.deepEqual(ringToSeries(null, 'a'), []);
  assert.deepEqual(ringToSeries({ buckets: 0 }, 'a'), []);
});

test('adapters ordered busiest first, then by name', () => {
  const ser = { adapters: { b: { claims: [1], completions: [1] }, a: { claims: [1], completions: [1] }, c: { claims: [9], completions: [0] }, z: { claims: [], completions: [] } } };
  assert.deepEqual(adapterOrder(ser), ['c', 'a', 'b', 'z']);
  assert.deepEqual(adapterOrder(null), []);
});

test('nice axis maximum', () => {
  assert.equal(niceMax(0), 1);
  assert.equal(niceMax(0, 2), 2);
  assert.equal(niceMax(3), 5);
  assert.equal(niceMax(7), 10);
  assert.equal(niceMax(11), 20);
  assert.equal(niceMax(100), 100);
  assert.equal(niceMax(101), 200);
  assert.equal(niceMax(4500), 5000);
});

test('byte and age formatting', () => {
  assert.equal(fmtBytes(null), 'n/a');
  assert.equal(fmtBytes(0), '0 B');
  assert.equal(fmtBytes(1536), '1.5 KiB');
  assert.equal(fmtBytes(5 * 1024 * 1024 * 1024), '5.0 GiB');
  assert.equal(fmtAge(1000), 'now');
  assert.equal(fmtAge(30000), '30 s ago');
  assert.equal(fmtAge(10 * 60000), '10 min ago');
  assert.equal(fmtAge(5 * 3600000), '5 h ago');
  assert.equal(fmtAge(3 * 86400000), '3 d ago');
  assert.equal(fmtAge(-5), '');
});

const info = (job, nodes, edges, extra) => Object.assign({ job, created: '2026-11-19T09:00:00Z', modified: '2026-11-19T09:30:00Z', size: 4096, nodes, edges, boundary: 0, enabled: false, priority: 100 }, extra);

test('job rows: flags from the summary, change since last poll', () => {
  const a = jobRow(null, info('j1', 2, 1));
  assert.equal(a.priority, 100); assert.equal(a.enabled, false); assert.equal(a.change, null);
  const b = jobRow(a, info('j1', 5, 3, { priority: 7, enabled: true }));
  assert.equal(b.change, 5); assert.equal(b.priority, 7); assert.equal(b.enabled, true);
  const c = jobRow(b, info('j1', 5, 3, { priority: 7, enabled: true }));
  assert.equal(c.change, 0);
  const d = jobRow(c, info('j1', 1, 0));
  assert.equal(d.change, -7); assert.equal(d.priority, 100); assert.equal(d.enabled, false);
  assert.equal(a.modified, Date.parse('2026-11-19T09:30:00Z'));
});

test('sorting: numeric, string, boolean, nulls last, stable, both directions', () => {
  const rows = [
    { id: 'b', size: 10, change: null, enabled: true },
    { id: 'a', size: 30, change: 2, enabled: false },
    { id: 'c', size: 10, change: 5, enabled: true },
    { id: 'd', size: 20, change: null, enabled: false },
  ];
  assert.deepEqual(sortRows(rows, 'size', 'desc').map((r) => r.id), ['a', 'd', 'b', 'c']);
  assert.deepEqual(sortRows(rows, 'size', 'asc').map((r) => r.id), ['b', 'c', 'd', 'a']);
  assert.deepEqual(sortRows(rows, 'id', 'asc').map((r) => r.id), ['a', 'b', 'c', 'd']);
  assert.deepEqual(sortRows(rows, 'id', 'desc').map((r) => r.id), ['d', 'c', 'b', 'a']);
  assert.deepEqual(sortRows(rows, 'change', 'desc').map((r) => r.id), ['c', 'a', 'b', 'd']);
  assert.deepEqual(sortRows(rows, 'change', 'asc').map((r) => r.id), ['a', 'c', 'b', 'd']);
  assert.deepEqual(sortRows(rows, 'enabled', 'desc').map((r) => r.id), ['b', 'c', 'a', 'd']);
  assert.equal(rows[0].id, 'b');
});

test('sort header clicks', () => {
  assert.deepEqual(nextSort({ key: 'size', dir: 'desc' }, 'size'), { key: 'size', dir: 'asc' });
  assert.deepEqual(nextSort({ key: 'size', dir: 'asc' }, 'size'), { key: 'size', dir: 'desc' });
  assert.deepEqual(nextSort({ key: 'size', dir: 'asc' }, 'nodes'), { key: 'nodes', dir: 'desc' });
  assert.deepEqual(nextSort({ key: 'size', dir: 'desc' }, 'id'), { key: 'id', dir: 'asc' });
});

const task = (adapter, state, extra) => ({ task: 't', adapter, query: '', state, retries: 0, timestamp: 1000, timeout: 0, details: '', length: 1, ...extra });

test('task tally: counts per state, per-adapter rows, oldest active claim, most retries', () => {
  const t = tallyTasks({
    active: { tasks: [task('a', 'active', { timestamp: 500 }), task('a', 'active', { timestamp: 300 }), task('c', 'active', { timestamp: 900 })], more: false },
    retry: { tasks: [task('a', 'retry', { retries: 3 }), task('b', 'retry')], more: false },
    void: { tasks: [task('c', 'void')], more: false },
    error: { tasks: [], more: true },
  });
  assert.deepEqual(Object.fromEntries(TASK_STATES.map((s) => [s, t.counts[s].n])), { active: 3, retry: 2, idle: 0, void: 1, error: 0, done: 0 });
  assert.equal(t.counts.error.more, true);
  assert.equal(t.counts.done.more, false, 'a missing state counts as empty');
  assert.deepEqual(t.adapters.map((a) => a.adapter), ['a', 'b', 'c'], 'busiest first, ties by name');
  const a = t.adapters[0];
  assert.deepEqual([a.active, a.retry, a.void, a.error, a.done], [2, 1, 0, 0, 0]);
  assert.equal(a.oldestActive, 300);
  assert.equal(a.maxRetries, 3);
  assert.equal(t.adapters[1].oldestActive, null, 'no active task');
  assert.deepEqual(tallyTasks({}).adapters, []);
});

test('capped counts and the job sample', () => {
  assert.equal(fmtCapped(1000, true), '1,000+');
  assert.equal(fmtCapped(7, false), '7');
  const tally = tallyTasks({ active: { tasks: [task('a', 'active', { timestamp: 50 }), task('b', 'active', { timestamp: 20 })], more: false }, done: { tasks: [task('a', 'done')], more: true } });
  const s = sampleFromJob(1234, { nodes: 3, edges: 2, size: 4096, modified: '2026-01-01T00:00:00Z' }, tally);
  assert.deepEqual([s.t, s.nodes, s.edges, s.size, s.active, s.done, s.void], [1234, 3, 2, 4096, 2, 1, 0]);
  assert.equal(s.oldestActive, 20);
  assert.equal(s.more.done, true);
  assert.equal(s.more.active, false);
  assert.equal(s.modified, Date.parse('2026-01-01T00:00:00Z'));
});

test('fmtCount rounds to one decimal and isNil is true for null and undefined only', () => {
  assert.equal(fmtCount(3), '3');
  assert.equal(fmtCount(2.46), '2.5');
  assert.equal(fmtCount(0), '0');
  assert.equal(isNil(null), true);
  assert.equal(isNil(undefined), true);
  assert.equal(isNil(0), false);
  assert.equal(isNil(''), false);
  assert.equal(isNil(NaN), false);
});
