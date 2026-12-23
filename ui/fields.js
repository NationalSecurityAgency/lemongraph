// Which fields label and group things in the UI: the job key schema, field text, grouping keys, and the saved
// per-job choice. DOM-free; the graph copy that uses these is in graphstore.js.
//
// A job's key schema ({nodes:[{name,type,nullable}], edges:[...]}, from GET /lg/job/{id}/status) names the fields that
// identify its nodes and edges; the default is type and value for both. Records carry key fields as ordinary members
// next to properties. The view labels an entity with one key field and groups (legend, color, hiding) by another
// field: a key field or, for nodes and edges alike, any property.

import { isNil } from './stats.js';
import { fmtDateTime } from './clock.js';

export const DEFAULT_KEYS = {
  nodes: [{ name: 'type', type: 'string', nullable: false }, { name: 'value', type: 'string', nullable: false }],
  edges: [{ name: 'type', type: 'string', nullable: false }, { name: 'value', type: 'string', nullable: true }],
};

const PREFIX = 'lg-ui-fields:';
const MAX_SCAN = 5000;
const MAX_NAMES = 50;

export function keyNames(keys, kind) {
  const list = keys && Array.isArray(keys[kind + 's']) ? keys[kind + 's'] : DEFAULT_KEYS[kind + 's'];
  const names = [];
  for (const f of list) if (f && typeof f.name === 'string' && !names.includes(f.name)) names.push(f.name);
  return names.length ? names : DEFAULT_KEYS[kind + 's'].map((f) => f.name);
}

// Group by the first key field, label by the last; one field does both. Under the default schema that is
// type and value.
export function defaultChoice(keys) {
  const n = keyNames(keys, 'node'), e = keyNames(keys, 'edge');
  return { nodeGroup: n[0], nodeLabel: n[n.length - 1], edgeGroup: e[0], edgeLabel: e[e.length - 1] };
}

// Text for a field value: null and absent show as '', strings as they are, anything else as JSON.
export function fieldText(v) {
  if (isNil(v)) return '';
  return typeof v === 'string' ? v : JSON.stringify(v);
}

// The legend/color key of an entity for a field. A null or absent value is its own group, '(null)'.
export function groupKey(ent, field) {
  const v = ent[field];
  if (isNil(v)) return '(null)';
  return typeof v === 'string' ? v : JSON.stringify(v);
}

// An entity's identity as one line: the first key field, then the rest of its key values joined by ' / ' (a null one is
// left out). Under the default schema a node reads `type: value` and an edge with no value just `type`.
export function keyText(ent, names) {
  const rest = [];
  for (let i = 1; i < names.length; i++) if (!isNil(ent[names[i]])) rest.push(fieldText(ent[names[i]]));
  return groupKey(ent, names[0]) + (rest.length ? ': ' + rest.join(' / ') : '');
}

// The nodes of `ids` that `nodes` (a Map by $ID) holds, as [{id, text}] by their key text (`names`), at most `max` of
// them; `total` counts them all. The inspector lists what a filter or query found this way, so a node can be reached
// from the keyboard without the canvas.
export function nodeList(nodes, ids, names, max) {
  const all = [];
  for (const id of ids) { const n = nodes.get(id); if (n) all.push({ id, text: keyText(n, names) }); }
  all.sort((a, b) => (a.text < b.text ? -1 : a.text > b.text ? 1 : a.id - b.id));
  return { items: all.slice(0, max), total: all.length };
}

// The generated fields of an entity worth showing next to its properties, as [label, text, raw] rows. Each is shown
// only when present; `raw` is the exact value for a tooltip.
export function systemFields(ent) {
  const rows = [];
  const lm = ent.$last_modified;
  if (typeof lm === 'string') {
    const d = new Date(lm);
    rows.push(['Changed', isNaN(d) ? lm : fmtDateTime(d), lm]);
  }
  if (ent.$updateID !== undefined) rows.push(['Update txn', String(ent.$updateID), String(ent.$updateID)]);
  if (ent.$depth !== undefined) rows.push(['Depth', String(ent.$depth), String(ent.$depth)]);
  if (ent.$cost !== undefined) rows.push(['Cost', String(ent.$cost), String(ent.$cost)]);
  return rows;
}

// The legend lists at most `cap` groups: the most populous (ties by name), shown in name order. `more` counts those left out.
export function legendTypes(counts, cap) {
  let names = [...counts.keys()];
  const more = Math.max(0, names.length - cap);
  if (more) names = names.sort((a, b) => counts.get(b) - counts.get(a) || (a < b ? -1 : a > b ? 1 : 0)).slice(0, cap);
  return { names: names.sort(), more };
}

// A query that selects the entities of the first group by name, for the example list: needs a bareword field and the string value of
// a real entity (a group key of '(null)' or of a number would not match as text).
export function exampleQuery(entities, field) {
  if (!/^[A-Za-z_][A-Za-z0-9_]*$/.test(field)) return null;
  let best = null, n = 0;
  for (const ent of entities) {
    if (n++ >= MAX_SCAN) break;
    const v = ent[field];
    if (typeof v === 'string' && v !== '' && !/['\\]/.test(v) && (best === null || v < best)) best = v;
  }
  return best === null ? null : 'n(' + field + "='" + best + "')";
}

// Property names worth offering for grouping: members that are neither `$`-names nor key fields, in the order first
// seen, then sorted. Looks at no more than MAX_SCAN entities and returns at most MAX_NAMES names.
export function propertyNames(entities, keyFields) {
  const skip = new Set(keyFields || []);
  const seen = new Set();
  let n = 0;
  for (const ent of entities) {
    if (n++ >= MAX_SCAN) break;
    for (const k of Object.keys(ent)) if (k[0] !== '$' && !skip.has(k)) seen.add(k);
    if (seen.size >= MAX_NAMES) break;
  }
  return [...seen].sort().slice(0, MAX_NAMES);
}

// A saved choice is trusted only where it names a field that can exist: labels must be key fields, group fields
// a key field or a plausible property name (a property is only known once the job's data has been loaded).
export function sanitizeChoice(c, keys) {
  const d = defaultChoice(keys);
  const out = Object.assign({}, d);
  if (!c || typeof c !== 'object') return out;
  const n = keyNames(keys, 'node'), e = keyNames(keys, 'edge');
  const prop = (s) => typeof s === 'string' && s.length > 0 && s.length <= 256 && s[0] !== '$';
  if (n.includes(c.nodeLabel)) out.nodeLabel = c.nodeLabel;
  if (e.includes(c.edgeLabel)) out.edgeLabel = c.edgeLabel;
  if (n.includes(c.nodeGroup) || prop(c.nodeGroup)) out.nodeGroup = c.nodeGroup;
  if (e.includes(c.edgeGroup) || prop(c.edgeGroup)) out.edgeGroup = c.edgeGroup;
  return out;
}

// Storage may be blocked, so every access is guarded and a choice then lasts for the page only. Only a choice that
// differs from the default is stored.
export function loadChoice(storage, job, keys) {
  try {
    const raw = storage && job ? storage.getItem(PREFIX + job) : null;
    return sanitizeChoice(raw ? JSON.parse(raw) : null, keys);
  } catch (e) { return defaultChoice(keys); }
}

export function saveChoice(storage, job, choice, keys) {
  try {
    if (!storage || !job) return false;
    const d = defaultChoice(keys);
    if (Object.keys(d).every((k) => d[k] === choice[k])) storage.removeItem(PREFIX + job);
    else storage.setItem(PREFIX + job, JSON.stringify(choice));
    return true;
  } catch (e) { return false; }
}
