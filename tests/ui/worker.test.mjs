import test from 'node:test';
import assert from 'node:assert/strict';
import { boot, until } from './worker-harness.mjs';

test('worker lays out a graph, settles, and keeps positions on growth', async () => {
  const { self, out } = boot();
  self.onmessage({ data: { type: 'set', seq: 1, ids: ['a', 'b', 'c'], links: [0, 1, 1, 2] } });
  await until(() => out.some((m) => m.type === 'tick' && m.settled) || out.some((m) => m.type === 'error'));
  assert.deepEqual(out.filter((m) => m.type === 'error'), []);
  const last = out.filter((m) => m.type === 'tick').pop();
  assert.equal(last.seq, 1);
  assert.equal(last.pos.length, 6);
  assert.ok([...last.pos].every(Number.isFinite));
  const dist = (p, i, j) => Math.hypot(p[2 * i] - p[2 * j], p[2 * i + 1] - p[2 * j + 1]);
  assert.ok(dist(last.pos, 0, 1) < 200);

  out.length = 0;
  self.onmessage({ data: { type: 'set', seq: 2, ids: ['a', 'b', 'c', 'd'], links: [0, 1, 1, 2, 2, 3] } });
  const first = out[0];
  assert.equal(first.seq, 2);
  assert.equal(first.pos.length, 8);
  assert.ok(Math.hypot(first.pos[0] - last.pos[0], first.pos[1] - last.pos[1]) < 1e-3, 'existing nodes keep their place');
  assert.ok(dist(first.pos, 2, 3) < 40, 'a new node starts beside its neighbor');
  await until(() => out.some((m) => m.settled));
});

test('worker ignores unknown ids and reports errors', () => {
  const { self, out } = boot();
  self.onmessage({ data: { type: 'drag', id: 'nope', x: 1, y: 1 } });
  self.onmessage({ data: { type: 'release', id: 'nope' } });
  self.onmessage({ data: { type: 'reheat' } });
  self.onmessage({ data: { type: 'set', seq: 1, ids: ['a'], links: [0, 7] } });
  assert.ok(out.some((m) => m.type === 'error'));
});

test('worker rebuild that drops a dragged node does not leave the loop spinning', async () => {
  const { self, out } = boot();
  self.onmessage({ data: { type: 'set', seq: 1, ids: ['a', 'b'], links: [0, 1] } });
  await until(() => out.some((m) => m.settled));
  self.onmessage({ data: { type: 'drag', id: 'a', x: 50, y: 50 } });
  self.onmessage({ data: { type: 'set', seq: 2, ids: ['b', 'c'], links: [0, 1] } });
  out.length = 0;
  await until(() => out.some((m) => m.settled), 15000);
});
