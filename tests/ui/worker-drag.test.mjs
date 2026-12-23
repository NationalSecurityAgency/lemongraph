import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import { boot, until } from './worker-harness.mjs';

test('worker drag pins a node until release, then settles', async () => {
  const { self, out } = boot();
  self.onmessage({ data: { type: 'set', seq: 1, ids: ['a', 'b'], links: [0, 1] } });
  await until(() => out.some((m) => m.settled));
  out.length = 0;
  self.onmessage({ data: { type: 'drag', id: 'a', x: 500, y: 400 } });
  await until(() => out.length > 3);
  const p = out[out.length - 1].pos;
  assert.ok(Math.abs(p[0] - 500) < 1e-3 && Math.abs(p[1] - 400) < 1e-3);
  assert.ok(out.every((m) => !m.settled), 'stays awake while dragged');
  const tr = Date.now();
  self.onmessage({ data: { type: 'release', id: 'a' } });
  await until(() => out.some((m) => m.settled), 15000);
  assert.ok(Date.now() - tr >= 1200, 'settled only ' + (Date.now() - tr) + ' ms after the release');
  out.length = 0;
  self.onmessage({ data: { type: 'reheat', alpha: 0.5 } });
  await until(() => out.some((m) => m.type === 'tick'));
});

// fixtures/hub-graph.json is the structure of the demo job (200 nodes, 545 links, ids anonymized; `hub` is the index of its
// best-connected node). On this graph a hot drag (alphaTarget 0.3) without the kernel's spin removal made the whole
// layout turn about a held hub at over 100 degrees a second; a plain star or a synthetic graph does not show it.
test('worker: holding a dragged hub does not spin the rest of the graph around it', async () => {
  const fx = JSON.parse(fs.readFileSync(new URL('./fixtures/hub-graph.json', import.meta.url), 'utf8'));
  const { self, out } = boot();
  const ids = Array.from({ length: fx.nodes }, (_, i) => 'n' + i), hub = fx.hub;
  self.onmessage({ data: { type: 'set', seq: 1, ids, links: fx.links } });
  await until(() => out.some((m) => m.settled), 60000);
  const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
  const last = out.filter((m) => m.type === 'tick').pop().pos;
  const hx = last[2 * hub], hy = last[2 * hub + 1];
  for (let s = 1; s <= 40; s++) { self.onmessage({ data: { type: 'drag', id: ids[hub], x: hx + 250 * s / 40, y: hy - 100 * s / 40 } }); await sleep(25); }
  out.length = 0;
  const t0 = Date.now();
  while (Date.now() - t0 < 1500) { self.onmessage({ data: { type: 'drag', id: ids[hub], x: hx + 250, y: hy - 100 } }); await sleep(25); }
  const ticks = out.filter((m) => m.type === 'tick');
  assert.ok(ticks.length > 10);
  // rotation of the other nodes as a body about the hub, between consecutive ticks, summed over the hold
  const rot = (a, b) => {
    let sn = 0, cs = 0;
    for (let i = 0; i < fx.nodes; i++) {
      if (i === hub) continue;
      const ax = a[2 * i] - a[2 * hub], ay = a[2 * i + 1] - a[2 * hub + 1], bx = b[2 * i] - b[2 * hub], by = b[2 * i + 1] - b[2 * hub + 1];
      sn += ax * by - ay * bx;
      cs += ax * bx + ay * by;
    }
    return Math.atan2(sn, cs);
  };
  let turn = 0;
  for (let i = 1; i < ticks.length; i++) turn += rot(ticks[i - 1].pos, ticks[i].pos);
  self.onmessage({ data: { type: 'release', id: ids[hub] } }); // before asserting, or a failure leaves the layout running and the process never exits
  assert.ok(Math.abs(turn) < Math.PI / 3, 'the graph turned ' + (turn * 180 / Math.PI).toFixed(0) + ' degrees about the held hub');
});
