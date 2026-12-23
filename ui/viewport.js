// Pan/zoom arithmetic for the canvas. A view is {k, x, y}: screen = graph * k + (x, y). DOM-free.

export const MIN_K = 0.02;
export const MAX_K = 40;

export function toGraph(v, sx, sy) { return [(sx - v.x) / v.k, (sy - v.y) / v.k]; }
export function toScreen(v, gx, gy) { return [gx * v.k + v.x, gy * v.k + v.y]; }

// Zoom by `factor`, keeping the graph point under (sx, sy) fixed on screen.
export function zoomAt(v, sx, sy, factor) {
  const k = Math.min(MAX_K, Math.max(MIN_K, v.k * factor));
  const f = k / v.k;
  return { k, x: sx - (sx - v.x) * f, y: sy - (sy - v.y) * f };
}

export function bounds(pos, n) {
  let x0 = Infinity, y0 = Infinity, x1 = -Infinity, y1 = -Infinity;
  for (let i = 0; i < n; i++) {
    const x = pos[2 * i], y = pos[2 * i + 1];
    if (!isFinite(x) || !isFinite(y)) continue;
    if (x < x0) x0 = x;
    if (x > x1) x1 = x;
    if (y < y0) y0 = y;
    if (y > y1) y1 = y;
  }
  return x0 === Infinity ? null : { x0, y0, x1, y1 };
}

// View that shows `b` centered in a w x h screen with `pad` pixels around it.
export function fit(b, w, h, pad) {
  if (!b || w <= 0 || h <= 0) return { k: 1, x: w / 2, y: h / 2 };
  const p = pad === undefined ? 40 : pad;
  const gw = Math.max(b.x1 - b.x0, 1), gh = Math.max(b.y1 - b.y0, 1);
  const k = Math.min(MAX_K, Math.max(MIN_K, Math.min((w - 2 * p) / gw, (h - 2 * p) / gh)));
  return { k, x: w / 2 - ((b.x0 + b.x1) / 2) * k, y: h / 2 - ((b.y0 + b.y1) / 2) * k };
}

// Center the view on graph point (gx, gy), keeping the zoom.
export function centerOn(v, gx, gy, w, h) {
  return { k: v.k, x: w / 2 - gx * v.k, y: h / 2 - gy * v.k };
}

// `cur` moved the fraction `t` (0..1) of the way to `to`: the zoom geometrically, so a zoom out and a zoom in of the same size
// look alike, the offset linearly. Within a hair of `to` it is `to`.
export function easeView(cur, to, t) {
  if (Math.abs(Math.log(to.k / cur.k)) < 0.002 && Math.abs(to.x - cur.x) < 0.5 && Math.abs(to.y - cur.y) < 0.5) return to;
  return { k: cur.k * Math.pow(to.k / cur.k, t), x: cur.x + (to.x - cur.x) * t, y: cur.y + (to.y - cur.y) * t };
}
