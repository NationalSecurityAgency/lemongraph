import test from 'node:test';
import assert from 'node:assert/strict';
import { boot, until } from './worker-harness.mjs';

test('worker stays lively for a while after growth instead of snapping into place', async () => {
  const { self, out } = boot();
  self.onmessage({ data: { type: 'set', seq: 1, ids: ['a', 'b', 'c'], links: [0, 1, 1, 2] } });
  await until(() => out.some((m) => m.settled));
  out.length = 0;
  const t0 = Date.now();
  self.onmessage({ data: { type: 'set', seq: 2, ids: ['a', 'b', 'c', 'd', 'e'], links: [0, 1, 1, 2, 2, 3, 3, 4] } });
  await until(() => out.some((m) => m.settled));
  const grownMs = Date.now() - t0;
  assert.ok(grownMs >= 2500, 'settled after only ' + grownMs + ' ms');
  out.length = 0;
  const t1 = Date.now();
  self.onmessage({ data: { type: 'set', seq: 3, ids: ['a', 'b', 'c', 'd', 'e'], links: [0, 1, 1, 2, 2, 3, 3, 4] } });
  await until(() => out.some((m) => m.settled));
  assert.ok(Date.now() - t1 < grownMs - 500, 'an unchanged graph must not warm up again: ' + (Date.now() - t1) + ' ms against ' + grownMs);
});

test('worker: grabbing a node from a settled layout heats it at once instead of easing up', async () => {
  const { self, out } = boot();
  self.onmessage({ data: { type: 'set', seq: 1, ids: ['a', 'b'], links: [0, 1] } });
  await until(() => out.some((m) => m.settled));
  out.length = 0;
  self.onmessage({ data: { type: 'drag', id: 'a', x: 500, y: 400 } });
  await until(() => out.some((m) => m.type === 'tick'));
  const first = out.find((m) => m.type === 'tick').alpha;
  self.onmessage({ data: { type: 'release', id: 'a' } });
  assert.ok(first > 0.4, 'alpha was only ' + first + ' on the first tick of the grab');
});
