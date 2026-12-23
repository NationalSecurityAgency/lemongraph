// Hit testing over node positions (a flat [x0,y0,x1,y1,...] array) with a uniform grid, so picking stays cheap
// for tens of thousands of nodes. Rebuilt when layout moves nodes; DOM-free.

export class Grid {
  constructor(cell) {
    this.cell = cell || 24;
    this.cells = new Map();
    this.pos = null;
    this.n = 0;
  }

  key(cx, cy) { return cx * 73856093 ^ cy * 19349663; }

  build(pos, n) {
    this.pos = pos;
    this.n = n;
    this.cells.clear();
    const c = this.cell;
    for (let i = 0; i < n; i++) {
      const x = pos[2 * i], y = pos[2 * i + 1];
      if (!(isFinite(x) && isFinite(y))) continue;
      const k = this.key(Math.floor(x / c), Math.floor(y / c));
      const b = this.cells.get(k);
      if (b) b.push(i); else this.cells.set(k, [i]);
    }
  }

  // Index of the node closest to (x, y) within radius r (graph units), or -1. `radius(i)` may give per-node radii.
  nearest(x, y, r, radius) {
    const all = this.within(x, y, r, radius);
    return all.length ? all[0] : -1;
  }

  // Every node within radius r of (x, y) (or within its own radius, when that is larger), nearest first.
  within(x, y, r, radius) {
    if (!this.pos) return [];
    const c = this.cell;
    const span = Math.ceil(Math.max(r, radius ? 12 : 0) / c);
    const cx = Math.floor(x / c), cy = Math.floor(y / c);
    const hits = [];
    for (let gx = cx - span; gx <= cx + span; gx++) {
      for (let gy = cy - span; gy <= cy + span; gy++) {
        const b = this.cells.get(this.key(gx, gy));
        if (!b) continue;
        for (const i of b) {
          const dx = this.pos[2 * i] - x, dy = this.pos[2 * i + 1] - y;
          const d = dx * dx + dy * dy;
          const lim = radius ? Math.max(r, radius(i)) : r;
          if (d <= lim * lim) hits.push([i, d]);
        }
      }
    }
    return hits.sort((a, b) => a[1] - b[1] || a[0] - b[0]).map((h) => h[0]);
  }
}

export function distToSegment(px, py, ax, ay, bx, by) {
  const dx = bx - ax, dy = by - ay;
  const l2 = dx * dx + dy * dy;
  let t = l2 ? ((px - ax) * dx + (py - ay) * dy) / l2 : 0;
  t = Math.max(0, Math.min(1, t));
  const x = ax + t * dx - px, y = ay + t * dy - py;
  return Math.sqrt(x * x + y * y);
}

// How edges are drawn: every edge bows a little to the right of its own direction, so a->b and b->a bow to opposite
// sides, and each further edge between the same ordered pair bows further out, so none hides another. The bend is the
// control point's offset from the midpoint as a fraction of the edge's length (the curve's own bow is half that). A
// loop (s === t) has instead its rank among the node's loops, which sets its size (loopRadius): a node's loops all
// leave and return at the same two points on its rim, LOOP_SPREAD either side of the loops' direction, and nest.
export const BEND = 0.2;
export const LOOP_SPREAD = 0.6;
export const loopRadius = (rank) => 6 + 4 * rank;

// A loop on the node at (x, y) with radius r, of the given rank, pointing at `angle`: [cx, cy, R, a0, a1], the circle
// it is part of and the arc drawn (from a0 to a1 clockwise on screen, the part outside the node).
export function loopCircle(x, y, r, rank, angle) {
  const R = loopRadius(rank), h = r * Math.sin(LOOP_SPREAD), d = r * Math.cos(LOOP_SPREAD) + Math.sqrt(R * R - h * h);
  const back = angle + Math.PI, w = Math.asin(h / R);   // seen from the loop's center: the node's, and the ends' offset
  return [x + d * Math.cos(angle), y + d * Math.sin(angle), R, back + w, back + 2 * Math.PI - w];
}

// Which way a node's loops point: the middle of the widest gap between `dirs`, the angles its other edges and its label
// leave at. While the gap `prev` (the angle last time) is in is not much narrower, the middle of that one instead, so a
// loop does not jump between gaps of about the same width as the layout moves.
export function loopAngle(dirs, prev) {
  const TAU = 2 * Math.PI, a = dirs.map((d) => ((d % TAU) + TAU) % TAU).sort((x, y) => x - y);
  let best = 0, bestW = -1, cur = 0, curW = -1;
  for (let i = 0; i < a.length; i++) {
    const w = (i + 1 < a.length ? a[i + 1] : a[0] + TAU) - a[i];
    if (w > bestW) { best = a[i] + w / 2; bestW = w; }
    if (Number.isFinite(prev) && (((prev - a[i]) % TAU) + TAU) % TAU <= w) { cur = a[i] + w / 2; curW = w; }
  }
  return (curW >= 0.8 * bestW ? cur : best) % TAU;
}

export function edgeBends(edgeIdx, nEdges) {
  const out = new Float32Array(nEdges), seen = new Map();
  for (let e = 0; e < nEdges; e++) {
    const s = edgeIdx[2 * e], t = edgeIdx[2 * e + 1], key = s * 4294967296 + t;
    const rank = seen.get(key) || 0;
    seen.set(key, rank + 1);
    out[e] = s === t ? rank : BEND * (1 + rank);
  }
  return out;
}

// The quadratic curve's control point for an edge from (ax, ay) to (bx, by) with the given bend.
export function control(ax, ay, bx, by, bend) {
  return [(ax + bx) / 2 - (by - ay) * bend, (ay + by) / 2 + (bx - ax) * bend];
}

// The point at t (0 to 1) along the quadratic curve from a through control point c to b.
export function quadAt(ax, ay, cx, cy, bx, by, t) {
  const u = 1 - t;
  return [u * u * ax + 2 * u * t * cx + t * t * bx, u * u * ay + 2 * u * t * cy + t * t * by];
}

// An arrowhead lying on the curve from a (control point c) to b: its tip where the curve comes within `gap` of b, and
// the middle of its back on the curve `len` before the tip. [tipX, tipY, backX, backY], or null when a and b are too
// close for one.
export function arrowOnCurve(ax, ay, cx, cy, bx, by, gap, len) {
  if (Math.hypot(bx - ax, by - ay) <= gap + len) return null;
  // the last t before `hi` at which the curve is still more than d from (fx, fy), by bisection
  const crossing = (hi, fx, fy, d) => {
    let lo = 0;
    for (let i = 0; i < 20; i++) {
      const m = (lo + hi) / 2, [x, y] = quadAt(ax, ay, cx, cy, bx, by, m);
      if (Math.hypot(x - fx, y - fy) > d) lo = m; else hi = m;
    }
    return lo;
  };
  const tTip = crossing(1, bx, by, gap), [tx, ty] = quadAt(ax, ay, cx, cy, bx, by, tTip);
  const [kx, ky] = quadAt(ax, ay, cx, cy, bx, by, crossing(tTip, tx, ty, len));
  return [tx, ty, kx, ky];
}

export function distToQuad(px, py, ax, ay, cx, cy, bx, by) {
  let best = Infinity, x0 = ax, y0 = ay;
  for (let i = 1; i <= 16; i++) {
    const t = i / 16, u = 1 - t;
    const x1 = u * u * ax + 2 * u * t * cx + t * t * bx, y1 = u * u * ay + 2 * u * t * cy + t * t * by;
    best = Math.min(best, distToSegment(px, py, x0, y0, x1, y1));
    x0 = x1; y0 = y1;
  }
  return best;
}

// Distance from (x, y) to edge e as drawn: straight without `bends`, else its curve, or its loop's circle from `loops`
// (a Map from edge to loopCircle; a loop not in it is not drawn, so never near).
export function edgeDistance(pos, edgeIdx, bends, e, x, y, loops) {
  const s = edgeIdx[2 * e], t = edgeIdx[2 * e + 1];
  const ax = pos[2 * s], ay = pos[2 * s + 1], bx = pos[2 * t], by = pos[2 * t + 1];
  if (!bends) return distToSegment(x, y, ax, ay, bx, by);
  if (s === t) { const L = loops && loops.get(e); return L ? Math.abs(Math.hypot(x - L[0], y - L[1]) - L[2]) : Infinity; }
  const [cx, cy] = control(ax, ay, bx, by, bends[e]);
  return distToQuad(x, y, ax, ay, cx, cy, bx, by);
}

// Every edge within r of (x, y), nearest first, among edges given as index pairs [s0,t0,s1,t1,...]. Linear: only
// used on click and hover over graphs already capped for rendering, and skipped above `maxEdges`.
export function edgesNear(pos, edgeIdx, nEdges, x, y, r, maxEdges, bends, loops) {
  if (nEdges > (maxEdges || 200000)) return [];
  const hits = [];
  for (let e = 0; e < nEdges; e++) {
    const d = edgeDistance(pos, edgeIdx, bends, e, x, y, loops);
    if (d < r) hits.push([e, d]);
  }
  return hits.sort((a, b) => a[1] - b[1] || a[0] - b[0]).map((h) => h[0]);
}

export function nearestEdge(pos, edgeIdx, nEdges, x, y, r, maxEdges, bends, loops) {
  const all = edgesNear(pos, edgeIdx, nEdges, x, y, r, maxEdges, bends, loops);
  return all.length ? all[0] : -1;
}
