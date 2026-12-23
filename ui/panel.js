// What the admin overview (admin.js) and the single-job watcher (watch.js) share: the status line, the tile row, and the
// page-level wiring around a poller.
import { LineChart } from './charts.js';
import { h } from './dom.js';
import { fmtClock } from './clock.js';

// A function that writes `text` (red when `isErr`) into the status element `el`.
export function statusLine(el) {
  return (text, isErr) => {
    el.textContent = el.title = text;
    el.className = 'status' + (isErr ? ' err' : '');
  };
}

// One tile per entry of `tiles` ({id, label, fmt, meter?}) in `box`, with ids `prefix + id`. Returns id -> {chart, value, sub, meter}.
export function buildTiles(box, prefix, tiles, tip) {
  box.textContent = '';
  const out = new Map();
  for (const t of tiles) {
    const canvas = h('canvas', { class: 'spark', role: 'img', 'aria-label': t.label + ': recent history (arrow keys step through it)' });
    const x = {
      chart: new LineChart(canvas, { compact: true, tip, yFormat: t.fmt, xFormat: fmtClock }),
      value: h('div', { class: 'tile-value' }, 'n/a'),
      sub: h('div', { class: 'tile-sub' }),
      meter: null,
    };
    let meterEl = null;
    if (t.meter) { x.meter = h('div', { class: 'meter-fill' }); meterEl = h('div', { class: 'meter', role: 'presentation' }, x.meter); }
    out.set(t.id, x);
    box.append(h('div', { class: 'tile', id: prefix + t.id }, h('div', { class: 'tile-label' }, t.label), x.value, x.sub, meterEl, canvas));
  }
  return out;
}

// Plot the `key` member of each history sample on a tile's chart.
export function plotTile(x, label, samples, key) {
  x.chart.set({ times: samples.map((p) => p.t), series: [{ label, values: samples.map((p) => p[key]) }], partialLast: false });
}

// The charts redraw while the poller runs and `root` changes size.
export function wireLifecycle({ root, poller, redraw }) {
  const resized = () => { if (poller.running) redraw(); };
  if (window.ResizeObserver) new ResizeObserver(resized).observe(root); else window.addEventListener('resize', resized);
}
