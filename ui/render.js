// Canvas 2D drawing of the graph. Batches paths by type and color so tens of thousands of nodes draw in a few
// milliseconds, and drops detail (arrowheads, labels, circles) when zoomed out. Layout positions come from the
// worker as a flat Float32Array in node order; this module never lays anything out itself.

import { Grid, edgesNear, edgeBends, control, loopCircle, loopAngle, arrowOnCurve } from './spatial.js';
import { groupKey, fieldText } from './fields.js';
import { isNil } from './stats.js';
import { fit as fitView, easeView, bounds, toGraph } from './viewport.js';

// An arrowhead's length and half its width, in graph units: small enough that many into one node stay apart.
const HEAD = 3.5, HEAD_HALF = 1.25;

export class Renderer {
  constructor(canvas) {
    this.canvas = canvas;
    this.ctx = canvas.getContext('2d');
    this.view = { k: 1, x: 0, y: 0 };
    this.w = 0; this.h = 0; this.dpr = 1;
    this.nodes = []; this.edges = [];
    this.index = new Map();
    this.pos = new Float32Array(0);
    this.edgeIdx = new Int32Array(0); this.edgeAt = new Map(); this.bends = new Float32Array(0);
    this.radius = new Float32Array(0);
    this.loopNodes = new Map();   // node with loops -> {loops: [edge], others: [edge]}
    this.loopAngles = new Map();  // node $ID -> the angle its loops point at, kept across frames and graph updates
    this.loops = new Map();       // loop edge -> loopCircle, as of the last frame
    this.nodeGroups = new Map();
    this.edgeGroups = new Map();
    this.palette = null;
    this.fields = { nodeGroup: 'type', nodeLabel: 'value', edgeGroup: 'type' };
    this.highlight = null;
    this.selected = null;
    this.hovered = null;
    this.grid = new Grid(24);
    this.gridDirty = true;
    this.gridAt = 0;
    this.raf = 0;
    this.stats = { drawn: 0, ms: 0 };
  }

  // palette: {bg, fg, muted, accent, edge, nodeColors: Map type->css, edgeColors: Map type->css}
  // Which fields group (color) and label what is drawn: {nodeGroup, nodeLabel, edgeGroup}; call setGraph after.
  setFields(f) { this.fields = f; }
  setPalette(p) { this.palette = p; this.invalidate(); }

  setGraph(nodes, edges) {
    this.nodes = nodes;
    this.edges = edges;
    const idx = this.index = new Map();
    nodes.forEach((n, i) => idx.set(n.$ID, i));
    const ne = edges.length;
    const ei = new Int32Array(2 * ne);
    const deg = new Float32Array(nodes.length);
    let m = 0;
    const kept = [];
    for (let i = 0; i < ne; i++) {
      const s = idx.get(edges[i].$srcID), t = idx.get(edges[i].$tgtID);
      if (s === undefined || t === undefined) continue;
      ei[2 * m] = s; ei[2 * m + 1] = t;
      deg[s]++; deg[t]++;
      kept.push(edges[i]);
      m++;
    }
    this.edges = kept;
    this.edgeAt = new Map(kept.map((e, i) => [e.$ID, i]));
    this.edgeIdx = ei.subarray(0, 2 * m);
    this.bends = edgeBends(this.edgeIdx, m);
    this.radius = new Float32Array(nodes.length);
    for (let i = 0; i < nodes.length; i++) this.radius[i] = 3 + Math.min(6, Math.sqrt(deg[i]) * 0.9);
    const ln = this.loopNodes = new Map();
    for (let j = 0; j < m; j++) {
      const s = ei[2 * j], t = ei[2 * j + 1];
      if (s !== t) continue;
      const g = ln.get(s);
      if (g) g.loops.push(j); else ln.set(s, { loops: [j], others: [] });
    }
    if (ln.size) {
      for (let j = 0; j < m; j++) {
        const s = ei[2 * j], t = ei[2 * j + 1];
        if (s === t) continue;
        if (ln.has(s)) ln.get(s).others.push(j);
        if (ln.has(t)) ln.get(t).others.push(j);
      }
    }
    for (const id of this.loopAngles.keys()) { const i = idx.get(id); if (i === undefined || !ln.has(i)) this.loopAngles.delete(id); }
    this.loops = new Map();
    this.nodeGroups = new Map();
    nodes.forEach((n, i) => { const k = groupKey(n, this.fields.nodeGroup), g = this.nodeGroups.get(k); if (g) g.push(i); else this.nodeGroups.set(k, [i]); });
    this.edgeGroups = new Map();
    kept.forEach((e, i) => { const k = groupKey(e, this.fields.edgeGroup), g = this.edgeGroups.get(k); if (g) g.push(i); else this.edgeGroups.set(k, [i]); });
    if (this.pos.length !== 2 * nodes.length) this.pos = new Float32Array(2 * nodes.length);
    this.gridDirty = true;
    this.invalidate();
  }

  setPositions(pos) {
    this.pos = pos;
    this.gridDirty = true;
    this.invalidate();
  }

  setHighlight(h) { this.highlight = h; this.invalidate(); }
  setSelected(kind, id) { this.selected = isNil(id) ? null : { kind, id }; this.invalidate(); }
  setHovered(kind, id) {
    const same = (!this.hovered && id == null) || (this.hovered && this.hovered.id === id && this.hovered.kind === kind);
    if (same) return;
    this.hovered = id == null ? null : { kind, id };
    this.invalidate();
  }

  resize(w, h, dpr) {
    this.w = w; this.h = h; this.dpr = dpr || 1;
    this.canvas.width = Math.max(1, Math.round(w * this.dpr));
    this.canvas.height = Math.max(1, Math.round(h * this.dpr));
    this.draw();   // resizing clears the canvas; drawing now, before the frame is shown, avoids a blank flash
  }

  // Shows the whole graph: at once, or, with `ease` (the fraction of the way to go), one step of a glide there
  fit(ease) {
    const to = fitView(bounds(this.pos, this.nodes.length), this.w, this.h, 40);
    this.view = ease ? easeView(this.view, to, ease) : to;
    this.invalidate();
  }
  setView(v) { this.view = v; this.invalidate(); }

  invalidate() {
    if (this.raf || !this.ctx) return;
    this.raf = requestAnimationFrame(() => { this.raf = 0; this.draw(); });
  }

  ensureGrid() {
    const now = Date.now();
    if (this.gridDirty && (now - this.gridAt > 120 || !this.grid.pos)) {
      this.grid.build(this.pos, this.nodes.length);
      this.gridDirty = false;
      this.gridAt = now;
    }
  }

  // Entities under the screen point, as [{kind:'node'|'edge', index, entity}], nearest first: the nodes there, or the
  // edges when there is no node (an edge runs into its nodes, so a click on a node never means its edges). Clicking the
  // same spot again steps through them.
  pickAll(sx, sy) {
    if (!this.nodes.length) return [];
    this.ensureGrid();
    const [gx, gy] = toGraph(this.view, sx, sy);
    const r = Math.min(8 / this.view.k, 24 * 60);
    const nodes = this.grid.within(gx, gy, r, (j) => this.radius[j]).map((i) => ({ kind: 'node', index: i, entity: this.nodes[i] }));
    if (nodes.length) return nodes;
    return edgesNear(this.pos, this.edgeIdx, this.edgeIdx.length / 2, gx, gy, 5 / this.view.k, 100000, this.bends, this.loops)
      .map((e) => ({ kind: 'edge', index: e, entity: this.edges[e] }));
  }

  // The entity under the screen point (the first of pickAll), or null.
  pick(sx, sy) { return this.pickAll(sx, sy)[0] || null; }

  // Points every node's loops into the widest gap between its other edges and its label (to the right), as placed now.
  placeLoops() {
    const pos = this.pos, ei = this.edgeIdx, out = this.loops;
    out.clear();
    for (const [i, g] of this.loopNodes) {
      const x = pos[2 * i], y = pos[2 * i + 1], dirs = [0];
      // the way each other edge leaves the node: towards its control point
      for (const j of g.others) {
        const s = ei[2 * j], t = ei[2 * j + 1];
        const [cx, cy] = control(pos[2 * s], pos[2 * s + 1], pos[2 * t], pos[2 * t + 1], this.bends[j]);
        dirs.push(Math.atan2(cy - y, cx - x));
      }
      const id = this.nodes[i].$ID, a = loopAngle(dirs, this.loopAngles.get(id));
      this.loopAngles.set(id, a);
      for (const j of g.loops) out.set(j, loopCircle(x, y, this.radius[i], this.bends[j], a));
    }
  }

  // Adds edge j to the current path as drawn: a curve bowing to the right of its direction, or a loop.
  edgePath(ctx, j) {
    const pos = this.pos, s = this.edgeIdx[2 * j], t = this.edgeIdx[2 * j + 1];
    const sx = pos[2 * s], sy = pos[2 * s + 1];
    if (s === t) {
      const L = this.loops.get(j);
      if (!L) return;
      ctx.moveTo(L[0] + L[2] * Math.cos(L[3]), L[1] + L[2] * Math.sin(L[3]));
      ctx.arc(L[0], L[1], L[2], L[3], L[4]);
      return;
    }
    const tx = pos[2 * t], ty = pos[2 * t + 1], [cx, cy] = control(sx, sy, tx, ty, this.bends[j]);
    ctx.moveTo(sx, sy);
    ctx.quadraticCurveTo(cx, cy, tx, ty);
  }

  nodePosition(id) {
    const i = this.index.get(id);
    return i === undefined ? null : [this.pos[2 * i], this.pos[2 * i + 1]];
  }

  draw() {
    const ctx = this.ctx, p = this.palette;
    if (!ctx || !p || !this.w) return;
    const t0 = performance.now();
    const { k, x, y } = this.view;
    const dpr = this.dpr;
    ctx.setTransform(1, 0, 0, 1, 0, 0);
    ctx.fillStyle = p.bg;
    ctx.fillRect(0, 0, this.canvas.width, this.canvas.height);
    ctx.setTransform(dpr * k, 0, 0, dpr * k, dpr * x, dpr * y);

    const pos = this.pos, n = this.nodes.length, ei = this.edgeIdx, ne = ei.length / 2;
    const hl = this.highlight;
    const x0 = -x / k, y0 = -y / k, x1 = (this.w - x) / k, y1 = (this.h - y) / k;
    const inView = (i) => { const px = pos[2 * i], py = pos[2 * i + 1]; return px >= x0 - 20 && px <= x1 + 20 && py >= y0 - 20 && py <= y1 + 20; };
    const lod = n > 8000 && k < 0.5;
    ctx.lineWidth = 1 / k;
    ctx.lineJoin = 'round';
    if (this.loopNodes.size) this.placeLoops();

    // an edge is highlighted when a chain holds it, or when both its ends are highlighted (anonymous edges are not returned)
    const edgeHot = (e) => hl.edges.has(e.$ID) || (hl.nodes.has(e.$srcID) && hl.nodes.has(e.$tgtID));
    // edges, one path per edge type
    const edgePass = (alpha, only) => {
      for (const [type, list] of this.edgeGroups) {
        ctx.beginPath();
        let any = false;
        for (const j of list) {
          if (only !== null && edgeHot(this.edges[j]) !== only) continue;
          const s = ei[2 * j], t = ei[2 * j + 1];
          if (s === t) {
            const L = this.loops.get(j);
            if (!L || L[0] + L[2] < x0 || L[0] - L[2] > x1 || L[1] + L[2] < y0 || L[1] - L[2] > y1) continue;
          } else {
            // the curve stays within the triangle of its ends and control point
            const sx = pos[2 * s], sy = pos[2 * s + 1], tx = pos[2 * t], ty = pos[2 * t + 1];
            const [cx, cy] = control(sx, sy, tx, ty, this.bends[j]);
            if (Math.max(sx, tx, cx) < x0 || Math.min(sx, tx, cx) > x1 || Math.max(sy, ty, cy) < y0 || Math.min(sy, ty, cy) > y1) continue;
          }
          this.edgePath(ctx, j);
          any = true;
        }
        if (any) {
          ctx.globalAlpha = alpha;
          ctx.strokeStyle = (p.edgeColors && p.edgeColors.get(type)) || p.edge;
          ctx.stroke();
        }
      }
    };
    if (hl) {
      edgePass(0.08, false);
      ctx.lineWidth = 2 / k;
      edgePass(0.9, true);
      ctx.lineWidth = 1 / k;
    } else {
      edgePass(lod ? 0.3 : 0.55, null);
    }

    // arrowheads only when they are big enough to read
    if (k > 1.6 && ne < 6000 && !hl) {
      ctx.globalAlpha = 0.8;
      for (const [type, list] of this.edgeGroups) {
        ctx.fillStyle = (p.edgeColors && p.edgeColors.get(type)) || p.edge;
        ctx.beginPath();
        for (const j of list) {
          const s = ei[2 * j], t = ei[2 * j + 1];
          if (s === t || !inView(t)) continue;
          // tip and the middle of the back both on the curve, the tip just off the target's rim
          const sx = pos[2 * s], sy = pos[2 * s + 1], tx = pos[2 * t], ty = pos[2 * t + 1];
          const [cx, cy] = control(sx, sy, tx, ty, this.bends[j]);
          const a = arrowOnCurve(sx, sy, cx, cy, tx, ty, this.radius[t] + 1, HEAD);
          if (!a) continue;
          const [hx, hy, bx, by] = a, d = Math.hypot(hx - bx, hy - by);
          if (d < 1e-6) continue;
          const px = (by - hy) / d * HEAD_HALF, py = (hx - bx) / d * HEAD_HALF;
          ctx.moveTo(hx, hy);
          ctx.lineTo(bx + px, by + py);
          ctx.lineTo(bx - px, by - py);
        }
        ctx.fill();
      }
    }

    // nodes, one path per node type (two passes when something is highlighted)
    let drawn = 0;
    const nodePass = (alpha, only) => {
      for (const [type, list] of this.nodeGroups) {
        ctx.beginPath();
        let any = false;
        for (const i of list) {
          if (only !== null && hl.nodes.has(this.nodes[i].$ID) !== only) continue;
          if (!inView(i)) continue;
          const px = pos[2 * i], py = pos[2 * i + 1];
          if (lod) ctx.rect(px - 1.5, py - 1.5, 3, 3);
          else { const r = this.radius[i]; ctx.moveTo(px + r, py); ctx.arc(px, py, r, 0, 6.283185307179586); }
          any = true;
          drawn++;
        }
        if (any) {
          ctx.globalAlpha = alpha;
          ctx.fillStyle = (p.nodeColors && p.nodeColors.get(type)) || p.fg;
          ctx.fill();
        }
      }
    };
    if (hl) { nodePass(0.12, false); nodePass(1, true); } else nodePass(1, null);
    ctx.globalAlpha = 1;

    // selection and hover rings
    const ring = (sel, color, width) => {
      if (!sel) return;
      ctx.strokeStyle = color;
      ctx.lineWidth = width / k;
      ctx.beginPath();
      if (sel.kind === 'node') {
        const i = this.index.get(sel.id);
        if (i === undefined) return;
        ctx.arc(pos[2 * i], pos[2 * i + 1], this.radius[i] + 3 / k, 0, 6.283185307179586);
      } else {
        const j = this.edgeAt.get(sel.id);
        if (j === undefined) return;
        this.edgePath(ctx, j);
      }
      ctx.stroke();
    };
    ring(this.hovered, p.muted, 1.5);
    ring(this.selected, p.accent, 2.5);

    // labels, only when there is room for them
    if (!lod && k > 0.9) {
      const fs = 11 / k;
      ctx.font = fs + 'px system-ui, -apple-system, "Segoe UI", sans-serif';
      ctx.textBaseline = 'middle';
      ctx.fillStyle = p.fg;
      let budget = 350;
      for (let i = 0; i < n && budget > 0; i++) {
        if (!inView(i)) continue;
        if (hl && !hl.nodes.has(this.nodes[i].$ID)) continue;
        if (k < 1.6 && !(hl || this.radius[i] > 6)) continue;
        let s = fieldText(this.nodes[i][this.fields.nodeLabel]);
        if (!s) continue;
        if (s.length > 32) s = s.slice(0, 31) + '…';
        ctx.fillText(s, pos[2 * i] + this.radius[i] + 2 / k, pos[2 * i + 1]);
        budget--;
      }
    }
    this.stats = { drawn, ms: performance.now() - t0 };
  }
}
