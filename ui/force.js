/* Force layout kernel: Barnes-Hut many-body repulsion, link springs, gravity towards the origin and a spin remover, on
 * flat typed arrays. A classic script (loaded by the layout worker with importScripts, by tests through a vm context),
 * and DOM-free. State lives in arrays indexed by node, and the quadtree is an array of cells, so a tick allocates
 * nothing; that is what makes it several times faster than a tree of objects.
 *
 *   new LgForce.Sim(n, links, opts)    links: Int32Array/array [s0,t0,s1,t1,...] of node indices
 *     opts: x, y, vx, vy, fx, fy       Float64Arrays to adopt (fx/fy: NaN means free, a number pins the node)
 *           charge (-30)  theta (0.9)  distanceMin (1)  distanceMax (Infinity)   repulsion strength and its cutoffs
 *           linkDistance (30)  linkStrength (0.5)  gravity (0.02)
 *           alpha (1)  alphaDecay (0.015)  velocityDecay (0.4)
 *   sim.tick()                         one step; sim.alpha, sim.alphaTarget and sim.alphaMin are plain properties
 */
var LgForce = (function () {
  'use strict';

  class Sim {
    constructor(n, links, o) {
      o = o || {};
      this.n = n;
      this.links = links;
      this.x = o.x || new Float64Array(n);
      this.y = o.y || new Float64Array(n);
      this.vx = o.vx || new Float64Array(n);
      this.vy = o.vy || new Float64Array(n);
      this.fx = o.fx || new Float64Array(n).fill(NaN);
      this.fy = o.fy || new Float64Array(n).fill(NaN);
      this.charge = o.charge === undefined ? -30 : o.charge;
      this.theta2 = Math.pow(o.theta === undefined ? 0.9 : o.theta, 2);
      this.dmin2 = Math.pow(o.distanceMin === undefined ? 1 : o.distanceMin, 2);
      this.dmax2 = Math.pow(o.distanceMax === undefined ? Infinity : o.distanceMax, 2);
      this.linkDistance = o.linkDistance === undefined ? 30 : o.linkDistance;
      this.linkStrength = o.linkStrength === undefined ? 0.5 : o.linkStrength;
      this.gravity = o.gravity === undefined ? 0.02 : o.gravity;
      this.alpha = o.alpha === undefined ? 1 : o.alpha;
      this.alphaMin = 0.001;
      this.alphaTarget = 0;
      this.alphaDecay = o.alphaDecay === undefined ? 0.015 : o.alphaDecay;
      this.velocityKeep = 1 - (o.velocityDecay === undefined ? 0.4 : o.velocityDecay);
      this.seed = 1;

      // a link pulls its ends in inverse proportion to how many links each has, so a hub moves less than a leaf
      const m = links.length >> 1, deg = new Int32Array(n);
      for (let i = 0; i < links.length; i++) deg[links[i]]++;
      this.bias = new Float64Array(m);
      for (let k = 0; k < m; k++) this.bias[k] = deg[links[2 * k]] / (deg[links[2 * k]] + deg[links[2 * k + 1]]);

      this.order = new Int32Array(n);
      this.next = new Int32Array(n);
      this.stack = new Int32Array(1024);
      this.cap = 0;
      this.alloc(3 * n + 64);
    }

    alloc(cap) {
      this.cap = cap;
      this.child = new Int32Array(4 * cap);
      this.head = new Int32Array(cap);   // first node of a leaf's chain (nodes at the same spot share a leaf), -1 for an inner cell
      this.parent = new Int32Array(cap);
      this.count = new Int32Array(cap);
      this.cx = new Float64Array(cap);   // cell center
      this.cy = new Float64Array(cap);
      this.half = new Float64Array(cap); // half the cell's width
      this.mx = new Float64Array(cap);   // center of mass of the cell's nodes
      this.my = new Float64Array(cap);
    }

    jiggle() {
      this.seed = (Math.imul(this.seed, 1664525) + 1013904223) >>> 0;
      return (this.seed / 4294967296 - 0.5) * 1e-6;
    }

    // Inserts every node into a fresh quadtree. Returns the number of cells used, or -1 when the arrays are too small.
    build() {
      const n = this.n, x = this.x, y = this.y, cap = this.cap;
      const child = this.child, head = this.head, parent = this.parent, cx = this.cx, cy = this.cy, half = this.half, next = this.next;
      let x0 = Infinity, y0 = Infinity, x1 = -Infinity, y1 = -Infinity;
      for (let i = 0; i < n; i++) {
        const px = x[i], py = y[i];
        if (px < x0) x0 = px;
        if (px > x1) x1 = px;
        if (py < y0) y0 = py;
        if (py > y1) y1 = py;
      }
      cx[0] = (x0 + x1) / 2; cy[0] = (y0 + y1) / 2;
      half[0] = Math.max(x1 - x0, y1 - y0, 1e-6) / 2 * 1.000001;
      head[0] = -1; parent[0] = -1;
      child[0] = child[1] = child[2] = child[3] = -1;
      let nc = 1;
      for (let i = 0; i < n; i++) {
        const px = x[i], py = y[i];
        let c = 0;
        for (;;) {
          const q = (px >= cx[c] ? 1 : 0) | (py >= cy[c] ? 2 : 0);
          const d = child[4 * c + q];
          if (d < 0) {
            if (nc >= cap) return -1;
            const e = nc++, h = half[c] / 2;
            cx[e] = cx[c] + (q & 1 ? h : -h); cy[e] = cy[c] + (q & 2 ? h : -h); half[e] = h;
            head[e] = i; parent[e] = c; next[i] = -1;
            child[4 * e] = child[4 * e + 1] = child[4 * e + 2] = child[4 * e + 3] = -1;
            child[4 * c + q] = e;
            break;
          }
          const h0 = head[d];
          if (h0 < 0) { c = d; continue; }
          // same spot, or too small a cell to split further: share the leaf
          if ((x[h0] === px && y[h0] === py) || half[d] < 1e-9) { next[i] = h0; head[d] = i; break; }
          // split the leaf: its chain moves down into one child, then this node tries again from the new inner cell
          if (nc >= cap) return -1;
          head[d] = -1;
          const qq = (x[h0] >= cx[d] ? 1 : 0) | (y[h0] >= cy[d] ? 2 : 0);
          const e = nc++, h = half[d] / 2;
          cx[e] = cx[d] + (qq & 1 ? h : -h); cy[e] = cy[d] + (qq & 2 ? h : -h); half[e] = h;
          head[e] = h0; parent[e] = d;
          child[4 * e] = child[4 * e + 1] = child[4 * e + 2] = child[4 * e + 3] = -1;
          child[4 * d + qq] = e;
          c = d;
        }
      }
      return nc;
    }

    // Counts and centers of mass, children before parents (a child always has a higher index than its parent); then the
    // nodes in tree order, which keeps consecutive repulsion walks on the same cells and is worth about a fifth of a tick.
    summarize(nc) {
      const head = this.head, parent = this.parent, count = this.count, mx = this.mx, my = this.my, next = this.next, x = this.x, y = this.y;
      for (let c = 0; c < nc; c++) { count[c] = 0; mx[c] = 0; my[c] = 0; }
      for (let c = nc - 1; c >= 0; c--) {
        const h = head[c];
        if (h >= 0) {
          let k = 0, sx = 0, sy = 0;
          for (let j = h; j >= 0; j = next[j]) { k++; sx += x[j]; sy += y[j]; }
          count[c] = k; mx[c] = sx; my[c] = sy;
        }
        const k = count[c], p = parent[c];
        if (p >= 0) { count[p] += k; mx[p] += mx[c]; my[p] += my[c]; }
        if (k > 0) { mx[c] /= k; my[c] /= k; }
      }
      const child = this.child, order = this.order, stack = this.stack;
      let sp = 0, k = 0;
      stack[sp++] = 0;
      while (sp > 0) {
        const c = stack[--sp], h = head[c];
        if (h >= 0) { for (let j = h; j >= 0; j = next[j]) order[k++] = j; continue; }
        for (let q = 3; q >= 0; q--) { const e = child[4 * c + q]; if (e >= 0) stack[sp++] = e; }
      }
    }

    // Each node walks the tree from the root and takes a whole cell as one body when the cell is small enough for its
    // distance (width / distance < theta), the nodes of a leaf one by one otherwise.
    repel(alpha) {
      const n = this.n, x = this.x, y = this.y, vx = this.vx, vy = this.vy;
      const child = this.child, head = this.head, count = this.count, mx = this.mx, my = this.my, half = this.half, next = this.next;
      const stack = this.stack, order = this.order, theta2 = this.theta2, dmin2 = this.dmin2, dmax2 = this.dmax2, s = this.charge;
      for (let oi = 0; oi < n; oi++) {
        const i = order[oi], px = x[i], py = y[i];
        let ax = 0, ay = 0, sp = 0;
        stack[sp++] = 0;
        while (sp > 0) {
          const c = stack[--sp], k = count[c];
          if (k === 0) continue;
          let dx = mx[c] - px, dy = my[c] - py, l = dx * dx + dy * dy;
          const w = 2 * half[c];
          if (w * w < theta2 * l) {
            if (l < dmax2) {
              if (dx === 0) { dx = this.jiggle(); l += dx * dx; }
              if (dy === 0) { dy = this.jiggle(); l += dy * dy; }
              if (l < dmin2) l = Math.sqrt(dmin2 * l);
              const f = s * k * alpha / l;
              ax += dx * f; ay += dy * f;
            }
            continue;
          }
          const h = head[c];
          if (h < 0) {
            const b = 4 * c;
            let e;
            if ((e = child[b]) >= 0) stack[sp++] = e;
            if ((e = child[b + 1]) >= 0) stack[sp++] = e;
            if ((e = child[b + 2]) >= 0) stack[sp++] = e;
            if ((e = child[b + 3]) >= 0) stack[sp++] = e;
            continue;
          }
          if (l >= dmax2 || (h === i && next[h] < 0)) continue;
          if (dx === 0) { dx = this.jiggle(); l += dx * dx; }
          if (dy === 0) { dy = this.jiggle(); l += dy * dy; }
          if (l < dmin2) l = Math.sqrt(dmin2 * l);
          const f = s * alpha / l;
          for (let j = h; j >= 0; j = next[j]) if (j !== i) { ax += dx * f; ay += dy * f; }
        }
        vx[i] += ax; vy[i] += ay;
      }
    }

    pull(alpha) {
      const links = this.links, bias = this.bias, x = this.x, y = this.y, vx = this.vx, vy = this.vy;
      const m = links.length >> 1, dist = this.linkDistance, str = alpha * this.linkStrength;
      for (let k = 0; k < m; k++) {
        const s = links[2 * k], t = links[2 * k + 1];
        let dx = x[t] + vx[t] - x[s] - vx[s] || this.jiggle();
        let dy = y[t] + vy[t] - y[s] - vy[s] || this.jiggle();
        let l = Math.sqrt(dx * dx + dy * dy);
        l = (l - dist) / l * str;
        dx *= l; dy *= l;
        let b = bias[k];
        vx[t] -= dx * b; vy[t] -= dy * b;
        b = 1 - b;
        vx[s] += dx * b; vy[s] += dy * b;
      }
    }

    // Takes the free nodes' rigid rotation about their centroid out of the velocities. Repulsion from a held or
    // off-center node pushes the whole graph round like a pinwheel; this leaves local rearranging alone.
    removeSpin() {
      const n = this.n, x = this.x, y = this.y, vx = this.vx, vy = this.vy, fx = this.fx;
      let cx = 0, cy = 0, k = 0;
      for (let i = 0; i < n; i++) if (fx[i] !== fx[i]) { cx += x[i]; cy += y[i]; k++; }
      if (k < 2) return;
      cx /= k; cy /= k;
      let L = 0, I = 0;
      for (let i = 0; i < n; i++) {
        if (fx[i] === fx[i]) continue;
        const dx = x[i] - cx, dy = y[i] - cy;
        L += dx * vy[i] - dy * vx[i];
        I += dx * dx + dy * dy;
      }
      if (I < 1e-9) return;
      const w = L / I;
      for (let i = 0; i < n; i++) {
        if (fx[i] === fx[i]) continue;
        vx[i] += w * (y[i] - cy);
        vy[i] -= w * (x[i] - cx);
      }
    }

    tick() {
      this.alpha += (this.alphaTarget - this.alpha) * this.alphaDecay;
      const alpha = this.alpha, n = this.n;
      if (this.charge !== 0 && n > 0) {
        let nc = this.build();
        while (nc < 0) { this.alloc(this.cap * 2); nc = this.build(); }
        this.summarize(nc);
        this.repel(alpha);
      }
      this.pull(alpha);
      const g = this.gravity * alpha, x = this.x, y = this.y, vx = this.vx, vy = this.vy, fx = this.fx, fy = this.fy, keep = this.velocityKeep;
      for (let i = 0; i < n; i++) { vx[i] -= x[i] * g; vy[i] -= y[i] * g; }
      this.removeSpin();
      for (let i = 0; i < n; i++) {
        if (fx[i] !== fx[i]) { x[i] += vx[i] *= keep; y[i] += vy[i] *= keep; }
        else { x[i] = fx[i]; vx[i] = 0; y[i] = fy[i]; vy[i] = 0; }
      }
    }
  }

  return { Sim: Sim };
})();
