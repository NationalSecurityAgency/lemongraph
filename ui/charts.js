// Small canvas line charts for the admin view: sparklines (compact) and the per-adapter throughput charts.
// Colors come from CSS custom properties on the canvas (--series-N, --border, --muted, --fg, --panel), so a theme change
// only needs draw() again. Thin 2px lines, a recessive grid, a crosshair with a shared tooltip on hover.
// From the keyboard a chart takes focus and Left/Right (Home/End) step through its points, the tooltip showing at the point
// and announced as a polite live region; Escape hides the tooltip under the pointer or the keyboard (WCAG 2.1.1, 1.4.13).
import { niceMax, isNil } from './stats.js';
import { fmtAxis, fmtDateTime } from './clock.js';

const FONT = '11px system-ui, -apple-system, "Segoe UI", Roboto, sans-serif';

export class LineChart {
  // opts: compact, yFormat(v), tip (element shared by all charts), xFormat(t)
  constructor(canvas, opts) {
    this.canvas = canvas;
    this.o = opts || {};
    this.data = { times: [], series: [], partialLast: false };
    this.hover = -1;
    this.geom = null;
    canvas.tabIndex = 0;
    canvas.addEventListener('mousemove', (ev) => this.onMove(ev));
    canvas.addEventListener('mouseleave', () => this.onLeave());
    // Escape reaches a chart under the pointer, which has no focus, through the document while the pointer is over it
    this.onEscape = (ev) => { if (ev.key === 'Escape') this.onLeave(); };
    canvas.addEventListener('mouseenter', () => document.addEventListener('keydown', this.onEscape));
    canvas.addEventListener('mouseleave', () => document.removeEventListener('keydown', this.onEscape));
    canvas.addEventListener('keydown', (ev) => this.onKey(ev));
    canvas.addEventListener('blur', () => this.onLeave());
    canvas.addEventListener('touchstart', (ev) => { if (ev.touches[0]) this.onMove(ev.touches[0]); }, { passive: true });
    canvas.addEventListener('touchend', () => this.onLeave());
    canvas.addEventListener('touchcancel', () => this.onLeave());
  }

  set(data) { this.data = data; this.draw(); }

  resize() {
    const c = this.canvas, r = c.getBoundingClientRect(), dpr = window.devicePixelRatio || 1;
    const w = Math.max(1, Math.floor(r.width)), h = Math.max(1, Math.floor(r.height));
    if (c.width !== Math.round(w * dpr) || c.height !== Math.round(h * dpr)) { c.width = Math.round(w * dpr); c.height = Math.round(h * dpr); }
    return { w, h, dpr };
  }

  draw() {
    const c = this.canvas, { w, h, dpr } = this.resize();
    if (!c.getContext) return;
    const g = c.getContext('2d');
    g.setTransform(dpr, 0, 0, dpr, 0, 0);
    g.clearRect(0, 0, w, h);
    const cs = getComputedStyle(c), v = (n) => cs.getPropertyValue(n).trim() || '#888';
    const compact = !!this.o.compact, { times, series } = this.data, n = times.length;
    const pad = compact ? { l: 3, r: 5, t: 4, b: 4 } : { l: 38, r: 10, t: 8, b: 20 };
    const pw = w - pad.l - pad.r, ph = h - pad.t - pad.b;
    this.geom = { pad, pw, ph, w, h };
    let lo = Infinity, hi = -Infinity;
    for (const s of series) for (const x of s.values) if (!isNil(x)) { if (x < lo) lo = x; if (x > hi) hi = x; }
    if (lo === Infinity) { lo = 0; hi = 1; }
    if (!compact) { lo = 0; hi = niceMax(hi, this.o.minMax || 1); } else if (hi - lo < 1e-9) { lo -= 1; hi += 1; } else { const m = (hi - lo) * 0.1; lo -= m; hi += m; }
    this.range = { lo, hi };
    const X = (i) => pad.l + (n > 1 ? pw * i / (n - 1) : pw / 2);
    const Y = (x) => pad.t + ph * (1 - (x - lo) / (hi - lo));
    this.X = X;
    g.font = FONT; g.textBaseline = 'middle';
    const fmt = this.o.yFormat || ((x) => String(x));
    if (!compact) {
      g.strokeStyle = v('--border'); g.lineWidth = 1; g.fillStyle = v('--muted'); g.textAlign = 'right';
      for (const f of [0, 0.5, 1]) {
        const yy = Math.round(Y(lo + (hi - lo) * f)) + 0.5;
        g.beginPath(); g.moveTo(pad.l, yy); g.lineTo(w - pad.r, yy); g.stroke();
        g.fillText(fmt(lo + (hi - lo) * f), pad.l - 5, yy);
      }
      if (n > 1) {
        const tf = this.o.xFormat || fmtAxis;
        g.textBaseline = 'alphabetic'; g.textAlign = 'left'; g.fillText(tf(times[0]), pad.l, h - 4);
        g.textAlign = 'right'; g.fillText(tf(times[n - 1]), w - pad.r, h - 4);
      }
    }
    g.lineWidth = 2; g.lineJoin = 'round'; g.lineCap = 'round';
    series.forEach((s, k) => {
      const col = v(s.color || '--series-' + (k + 1));
      g.strokeStyle = col; g.setLineDash(s.dash || []);
      let open = false;
      g.beginPath();
      const last = n - 1;
      for (let i = 0; i < n; i++) {
        const x = s.values[i];
        if (isNil(x)) { open = false; continue; }
        if (this.data.partialLast && i === last && open) break;    // the filling bucket is drawn dashed below
        if (open) g.lineTo(X(i), Y(x)); else { g.moveTo(X(i), Y(x)); open = true; }
      }
      g.stroke();
      if (this.data.partialLast && n > 1 && !isNil(s.values[last]) && !isNil(s.values[last - 1])) {
        g.setLineDash([2, 3]); g.beginPath(); g.moveTo(X(last - 1), Y(s.values[last - 1])); g.lineTo(X(last), Y(s.values[last])); g.stroke(); g.setLineDash([]);
      }
      if (compact && n) {
        for (let i = n - 1; i >= 0; i--) if (!isNil(s.values[i])) { this.dot(g, X(i), Y(s.values[i]), col, v('--panel'), 3); break; }
      }
    });
    if (this.hover >= 0 && this.hover < n) {
      const x = X(this.hover);
      g.strokeStyle = v('--muted'); g.lineWidth = 1; g.beginPath(); g.moveTo(Math.round(x) + 0.5, pad.t); g.lineTo(Math.round(x) + 0.5, pad.t + ph); g.stroke();
      series.forEach((s, k) => { const val = s.values[this.hover]; if (!isNil(val)) this.dot(g, x, Y(val), v(s.color || '--series-' + (k + 1)), v('--panel'), 4); });
    }
  }

  // marker with a 2px surface ring so overlapping marks stay separable
  dot(g, x, y, fill, ring, r) {
    g.beginPath(); g.arc(x, y, r + 2, 0, 2 * Math.PI); g.fillStyle = ring; g.fill();
    g.beginPath(); g.arc(x, y, r, 0, 2 * Math.PI); g.fillStyle = fill; g.fill();
  }

  indexAt(clientX) {
    const r = this.canvas.getBoundingClientRect(), n = this.data.times.length;
    if (!n || !this.geom) return -1;
    const { pad, pw } = this.geom;
    if (n === 1) return 0;
    const f = (clientX - r.left - pad.l) / pw;
    return Math.max(0, Math.min(n - 1, Math.round(f * (n - 1))));
  }

  onMove(ev) {
    const i = this.indexAt(ev.clientX);
    if (i < 0) return;
    if (this.o.tip) this.o.tip.removeAttribute('aria-live');
    this.show(i, ev.clientX, ev.clientY);
  }

  // Left/Right step a point, Home/End go to the ends; the tooltip shows at the point and is announced
  onKey(ev) {
    if (ev.key === 'Escape') { this.onLeave(); return; }
    const last = this.data.times.length - 1, at = this.hover;
    if (last < 0 || !this.geom) return;
    // the first arrow press shows the newest point
    const to = { Home: 0, End: last, ArrowLeft: at < 0 ? last : at - 1, ArrowRight: at < 0 ? last : at + 1 }[ev.key];
    if (to === undefined) return;
    ev.preventDefault();
    const i = Math.max(0, Math.min(last, to)), r = this.canvas.getBoundingClientRect();
    if (this.o.tip) this.o.tip.setAttribute('aria-live', 'polite');
    this.show(i, r.left + this.X(i), r.top + this.geom.pad.t);
  }

  // the crosshair at point i, and the tooltip near (x, y) in client coordinates
  show(i, x0, y0) {
    this.hover = i;
    this.draw();
    const tip = this.o.tip;
    if (!tip) return;
    const d = this.data, fmt = this.o.yFormat || String;
    const when = (this.o.xFormat || fmtDateTime)(d.times[i]);
    tip.textContent = '';
    const head = document.createElement('div');
    head.className = 'tip-head';
    head.textContent = when + (d.partialLast && i === d.times.length - 1 ? ' (still filling)' : '');
    tip.append(head);
    d.series.forEach((s, k) => {
      const val = s.values[i];
      const row = document.createElement('div');
      const sw = document.createElement('span');
      sw.className = 'tip-sw'; sw.style.background = getComputedStyle(this.canvas).getPropertyValue(s.color || '--series-' + (k + 1));
      row.append(sw, document.createTextNode((s.label ? s.label + ': ' : '') + (isNil(val) ? 'n/a' : fmt(val))));
      tip.append(row);
    });
    tip.hidden = false;
    const tw = tip.offsetWidth, th = tip.offsetHeight;
    let x = x0 + 14, y = y0 - th - 10;
    if (x + tw > window.innerWidth - 4) x = x0 - tw - 14;
    if (y < 4) y = y0 + 14;
    tip.style.left = Math.max(4, x) + 'px'; tip.style.top = y + 'px';
  }

  onLeave() {
    this.hover = -1;
    if (this.o.tip) this.o.tip.hidden = true;
    this.draw();
  }
}
