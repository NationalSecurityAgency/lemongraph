import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import vm from 'node:vm';
import { fileURLToPath } from 'node:url';

const root = fileURLToPath(new URL('../../', import.meta.url));
const ctx = vm.createContext({ Math, Int32Array, Float64Array, Infinity, NaN });
vm.runInContext(fs.readFileSync(root + 'ui/force.js', 'utf8') + '\nthis.LgForce = LgForce;', ctx, { filename: 'force.js' });
const { Sim } = ctx.LgForce;

function spiral(n) {
  const x = new Float64Array(n), y = new Float64Array(n);
  for (let i = 0; i < n; i++) { const r = 10 * Math.sqrt(0.5 + i), th = i * 2.399963229728653; x[i] = r * Math.cos(th); y[i] = r * Math.sin(th); }
  return { x, y };
}

// The repulsion pass alone at alpha 1 (a tick would also remove spin): the velocities are the forces.
function repulsion(n, o) {
  const p = spiral(n);
  const sim = new Sim(n, [], { x: p.x, y: p.y, ...o });
  sim.summarize(sim.build());
  sim.repel(1);
  return { sim, p0: spiral(n) };
}

function exactRepulsion(p, s, dmax) {
  const n = p.x.length, out = new Float64Array(2 * n);
  for (let i = 0; i < n; i++) for (let j = 0; j < n; j++) {
    if (i === j) continue;
    const dx = p.x[j] - p.x[i], dy = p.y[j] - p.y[i];
    let l = dx * dx + dy * dy;
    if (l >= dmax * dmax) continue;
    if (l < 1) l = Math.sqrt(l);
    out[2 * i] += dx * s / l; out[2 * i + 1] += dy * s / l;
  }
  return out;
}

const relError = (sim, exact) => {
  let e = 0, t = 0;
  for (let i = 0; i < sim.n; i++) {
    e += (sim.vx[i] - exact[2 * i]) ** 2 + (sim.vy[i] - exact[2 * i + 1]) ** 2;
    t += exact[2 * i] ** 2 + exact[2 * i + 1] ** 2;
  }
  return Math.sqrt(e / t);
};

test('force: Barnes-Hut repulsion approaches the exact sum as theta shrinks', () => {
  const n = 1500, errs = [];
  for (const theta of [0.9, 0.5, 0.1]) {
    const { sim, p0 } = repulsion(n, { charge: -40, distanceMax: 600, theta });
    errs.push(relError(sim, exactRepulsion(p0, -40, 600)));
  }
  assert.ok(errs[0] < 0.1, 'theta 0.9 error ' + errs[0]);
  assert.ok(errs[1] < errs[0] && errs[2] < errs[1], 'errors ' + errs);
  assert.ok(errs[2] < 1e-2, 'theta 0.1 error ' + errs[2]);
});

test('force: a tick grows cell arrays that are too small and gives the same result', () => {
  const make = () => { const p = spiral(500); return new Sim(500, [], { x: p.x, y: p.y, charge: -40, theta: 0.5 }); };
  const ref = make(), grown = make();
  grown.alloc(8);
  ref.tick();
  grown.tick();
  assert.ok(grown.cap > 8);
  assert.deepEqual(grown.x, ref.x);
  assert.deepEqual(grown.y, ref.y);
});

test('force: nodes at the same spot push apart and stay finite', () => {
  const n = 40, x = new Float64Array(n), y = new Float64Array(n);
  x.fill(5); y.fill(-3);
  x[0] = 9; // one apart, the rest piled together
  const sim = new Sim(n, [0, 1, 2, 3], { x, y, charge: -30 });
  for (let i = 0; i < 100; i++) sim.tick();
  assert.ok([...sim.x, ...sim.y].every(Number.isFinite));
  const spread = new Set(Array.from(sim.x, (v, i) => v.toFixed(3) + ',' + sim.y[i].toFixed(3)));
  assert.ok(spread.size > n / 2, 'the pile did not come apart');
});

test('force: a lone link settles near its rest length', () => {
  const sim = new Sim(2, [0, 1], { x: Float64Array.of(0, 200), y: new Float64Array(2), charge: 0, gravity: 0, linkDistance: 30, alphaDecay: 0.01 });
  for (let i = 0; i < 600; i++) sim.tick();
  const d = Math.hypot(sim.x[0] - sim.x[1], sim.y[0] - sim.y[1]);
  assert.ok(Math.abs(d - 30) < 3, 'length ' + d);
});

test('force: a hub moves less than the leaves on its links', () => {
  const sim = new Sim(4, [0, 1, 0, 2, 0, 3], { x: Float64Array.of(0, 100, -100, 0), y: Float64Array.of(0, 0, 0, 100), charge: 0, gravity: 0 });
  sim.pull(1);
  assert.ok(Math.abs(sim.vx[1]) > 10 * Math.abs(sim.vx[0]), 'hub velocity ' + sim.vx[0] + ', leaf ' + sim.vx[1]);
  assert.ok(sim.vx[1] < 0, 'a leaf is pulled in');
});

test('force: pinned nodes stay put and free ones respond', () => {
  const sim = new Sim(3, [0, 1, 1, 2], { x: Float64Array.of(0, 50, 100), y: new Float64Array(3) });
  sim.fx[0] = 300; sim.fy[0] = 200;
  for (let i = 0; i < 20; i++) sim.tick();
  assert.equal(sim.x[0], 300);
  assert.equal(sim.y[0], 200);
  assert.equal(sim.vx[0], 0);
  assert.ok(sim.x[1] > 50, 'the neighbor follows');
});

test('force: spin removal takes a rigid rotation out of the velocities', () => {
  const n = 50, p = spiral(n), vx = new Float64Array(n), vy = new Float64Array(n);
  for (let i = 0; i < n; i++) { vx[i] = -p.y[i] * 0.05; vy[i] = p.x[i] * 0.05; }
  const sim = new Sim(n, [], { x: p.x, y: p.y, vx, vy, charge: 0, gravity: 0, velocityDecay: 0 });
  sim.removeSpin();
  let cx = 0, cy = 0, L = 0;
  for (let i = 0; i < n; i++) { cx += sim.x[i] / n; cy += sim.y[i] / n; }
  for (let i = 0; i < n; i++) L += (sim.x[i] - cx) * sim.vy[i] - (sim.y[i] - cy) * sim.vx[i];
  assert.ok(Math.abs(L) < 1e-6, 'angular momentum about the centroid ' + L);
});

test('force: alpha eases towards its target', () => {
  const sim = new Sim(1, [], { alpha: 1, alphaDecay: 0.1 });
  sim.alphaTarget = 0.5;
  for (let i = 0; i < 100; i++) sim.tick();
  assert.ok(Math.abs(sim.alpha - 0.5) < 1e-3);
});

test('force: an empty graph ticks', () => {
  const sim = new Sim(0, []);
  sim.tick();
  assert.ok(sim.alpha < 1);
});
