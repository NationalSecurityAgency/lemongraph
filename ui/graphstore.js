// Client-side copy of one job's graph, kept current from /lg/job/{id}/delta. DOM-free.
//
// A delta answer is [header, [flags, entity], ...]. flags: 1 node, 2 edge, 4 deleted, 0 the change to the job meta. The header has
// pos and more; pos is the next txn the server has not sent (opaque here: sent back as-is, 0 = from the start).
// Entities are the newest state of each object, so applying one is an upsert by ID.

import { groupKey, fieldText } from './fields.js';

export class GraphStore {
  constructor() { this.clear(); }

  clear() {
    this.nodes = new Map();
    this.edges = new Map();
    this.pos = 0;
    this.header = null;
    this.version = 0;
    this.nodeTypes = new Map();
    this.edgeTypes = new Map();
    this.groupBy = this.groupBy || { node: 'type', edge: 'type' };
    this._text = new Map();
    this._adj = null;
    this._adjVersion = -1;
  }

  // Group the legend, colors and hiding by another field (a key field or a property). The counts are rebuilt.
  setGroupBy(node, edge) {
    this.groupBy = { node, edge };
    this.nodeTypes = new Map();
    this.edgeTypes = new Map();
    for (const n of this.nodes.values()) this._count(this.nodeTypes, groupKey(n, node), 1);
    for (const e of this.edges.values()) this._count(this.edgeTypes, groupKey(e, edge), 1);
    this.version++;
  }

  _count(map, type, d) {
    const n = (map.get(type) || 0) + d;
    if (n > 0) map.set(type, n); else map.delete(type);
  }

  // Returns {changed, more}.
  apply(arr) {
    if (!Array.isArray(arr) || !arr.length || arr[0] === null || typeof arr[0] !== 'object' || Array.isArray(arr[0])) throw new Error('not a delta answer');
    const header = arr[0];
    let changed = false;
    for (let i = 1; i < arr.length; i++) {
      const item = arr[i];
      if (!Array.isArray(item) || item.length < 2) continue;
      const flags = item[0], ent = item[1];
      if (flags === 0) continue; // the meta change is not shown
      if (!ent || ent.$ID === undefined) continue;
      const isEdge = (flags & 2) !== 0;
      const map = isEdge ? this.edges : this.nodes;
      const types = isEdge ? this.edgeTypes : this.nodeTypes;
      const field = isEdge ? this.groupBy.edge : this.groupBy.node;
      const old = map.get(ent.$ID);
      this._text.delete(ent.$ID);
      if (flags & 4) {
        if (old) { map.delete(ent.$ID); this._count(types, groupKey(old, field), -1); changed = true; }
      } else {
        if (old) { const a = groupKey(old, field), b = groupKey(ent, field); if (a !== b) { this._count(types, a, -1); this._count(types, b, 1); } }
        else this._count(types, groupKey(ent, field), 1);
        map.set(ent.$ID, ent);
        changed = true;
      }
    }
    if (header.pos !== undefined) this.pos = header.pos;
    this.header = header;
    if (changed) this.version++;
    return { changed, more: !!header.more };
  }

  // Edges incident to a node, built on demand and rebuilt only after the graph changed.
  adjacency() {
    if (this._adj && this._adjVersion === this.version) return this._adj;
    const adj = new Map();
    const add = (n, e) => { const l = adj.get(n); if (l) l.push(e); else adj.set(n, [e]); };
    for (const e of this.edges.values()) {
      add(e.$srcID, e);
      if (e.$tgtID !== e.$srcID) add(e.$tgtID, e);
    }
    this._adj = adj;
    this._adjVersion = this.version;
    return adj;
  }

  // Each edge at a node: [{edge, id, node, out}], the far end's id and node (undefined if it is not loaded).
  neighbors(id) {
    const out = [];
    for (const e of this.adjacency().get(id) || []) {
      const fwd = e.$srcID === id;
      const far = fwd ? e.$tgtID : e.$srcID;
      out.push({ edge: e, id: far, node: this.nodes.get(far), out: fwd });
    }
    return out;
  }

  // The same, one entry per far node, in order of first appearance: [{id, node, links: [{edge, out}]}]. Only the first
  // `max` edges are grouped.
  neighborGroups(id, max = Infinity) {
    const by = new Map();
    for (const x of this.neighbors(id).slice(0, max)) {
      let g = by.get(x.id);
      if (!g) by.set(x.id, g = { id: x.id, node: x.node, links: [] });
      g.links.push({ edge: x.edge, out: x.out });
    }
    return [...by.values()];
  }

  searchText(ent) {
    let t = this._text.get(ent.$ID);
    if (t === undefined) {
      const parts = [];
      for (const k of Object.keys(ent)) if (k[0] !== '$') parts.push(fieldText(ent[k]));
      t = parts.join('\n').toLowerCase();
      this._text.set(ent.$ID, t);
    }
    return t;
  }
}

// Brings the copy to the graph as of txn target() (position target()+1), forward or back, by asking for deltas with that stop
// until the copy's pos is there; a rewind pages like a forward move, its pos going down. target() is read again after each page,
// so a caller that moves the target mid-way is followed rather than restarted. fetchDelta({pos, limit, stop}) -> delta answer.
// A page that leaves pos where it was ends the loop: the target is there, or past what the job holds. Returns {changed}.
export async function syncTo(store, fetchDelta, target, opts) {
  const o = opts || {};
  const limit = o.limit || 10000;
  const maxEntities = o.maxEntities || 2000000;
  let changed = false;
  for (;;) {
    const stop = target();
    if (store.pos === stop + 1) break;
    const before = store.pos;
    const r = store.apply(await fetchDelta({ pos: store.pos || undefined, limit, stop }));
    changed = changed || r.changed;
    if (o.onPage) o.onPage(store, r);
    if (store.nodes.size + store.edges.size > maxEntities) throw new Error('the job is larger than ' + maxEntities + ' objects; the UI stops loading it');
    if (store.pos === before) {
      if (r.more) throw new Error('the server did not advance the cursor');
      break;
    }
  }
  return { changed };
}

// Fetch pages until the server says there are no more. fetchDelta({pos, limit}) -> delta answer.
// Throws if the same cursor comes back while more is promised, or the copy outgrows maxEntities.
export async function syncAll(store, fetchDelta, opts) {
  const o = opts || {};
  const limit = o.limit || 10000;
  const maxEntities = o.maxEntities || 2000000;
  let changed = false, stuck = 0;
  for (;;) {
    const before = store.pos;
    const r = store.apply(await fetchDelta({ pos: store.pos || undefined, limit }));
    changed = changed || r.changed;
    if (o.onPage) o.onPage(store, r);
    if (store.nodes.size + store.edges.size > maxEntities) throw new Error('the job is larger than ' + maxEntities + ' objects; the UI stops loading it');
    if (!r.more) break;
    stuck = store.pos === before ? stuck + 1 : 0;
    if (stuck >= 2) throw new Error('the server did not advance the cursor');
  }
  return { changed };
}

// Which nodes and edges to show. filter: {hiddenNodeTypes:Set, hiddenEdgeTypes:Set, text:string, keepNeighbors:bool}.
// `pin` ids are kept when the cap trims the graph. Returns {nodes:[entity], edges:[entity], total, truncated}.
export function buildView(store, filter, cap, pin) {
  const f = filter || {};
  const hn = f.hiddenNodeTypes || new Set();
  const he = f.hiddenEdgeTypes || new Set();
  const text = (f.text || '').trim().toLowerCase();
  const ng = (n) => groupKey(n, store.groupBy.node), eg = (e) => groupKey(e, store.groupBy.edge);
  const keep = new Set();
  if (!text) {
    for (const n of store.nodes.values()) if (!hn.has(ng(n))) keep.add(n.$ID);
  } else {
    for (const n of store.nodes.values()) if (!hn.has(ng(n)) && store.searchText(n).includes(text)) keep.add(n.$ID);
    for (const e of store.edges.values()) {
      if (he.has(eg(e)) || !store.searchText(e).includes(text)) continue;
      for (const id of [e.$srcID, e.$tgtID]) {
        const n = store.nodes.get(id);
        if (n && !hn.has(ng(n))) keep.add(id);
      }
    }
    if (f.keepNeighbors) {
      const seeds = [...keep];
      const adj = store.adjacency();
      for (const id of seeds) {
        for (const e of adj.get(id) || []) {
          if (he.has(eg(e))) continue;
          const other = e.$srcID === id ? e.$tgtID : e.$srcID;
          const n = store.nodes.get(other);
          if (n && !hn.has(ng(n))) keep.add(other);
        }
      }
    }
  }
  const total = keep.size;
  let ids = keep;
  let truncated = false;
  if (cap && total > cap) {
    const deg = new Map();
    for (const e of store.edges.values()) {
      if (he.has(eg(e)) || !keep.has(e.$srcID) || !keep.has(e.$tgtID)) continue;
      deg.set(e.$srcID, (deg.get(e.$srcID) || 0) + 1);
      deg.set(e.$tgtID, (deg.get(e.$tgtID) || 0) + 1);
    }
    const order = [...keep].sort((a, b) => (deg.get(b) || 0) - (deg.get(a) || 0) || (a < b ? -1 : a > b ? 1 : 0));
    ids = new Set();
    for (const p of pin || []) if (keep.has(p)) ids.add(p);
    for (const id of order) { if (ids.size >= cap) break; ids.add(id); }
    truncated = true;
  }
  const nodes = [];
  for (const id of ids) nodes.push(store.nodes.get(id));
  const edges = [];
  for (const e of store.edges.values()) {
    if (!he.has(eg(e)) && ids.has(e.$srcID) && ids.has(e.$tgtID)) edges.push(e);
  }
  return { nodes, edges, total, truncated };
}
