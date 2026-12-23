// lg web UI: no build step. The inspect view (inspect.html): one job's graph (the admin view is admin.html and admin-app.js). All paths are
// relative so the page works behind a gateway that mounts lgd under a prefix; user/role in this page's own query string
// are passed on.

import { makeApi, scopeFromSearch, jobFromHash, hashParams, hashSelection, hashView, inspectHash, siteInterfaces, ApiError } from './api.js';
import { GraphStore, syncAll, syncTo, buildView } from './graphstore.js';
import { groupKey, keyText, nodeList, DEFAULT_KEYS, keyNames, defaultChoice, fieldText, propertyNames, legendTypes, exampleQuery, systemFields, sanitizeChoice, loadChoice, saveChoice } from './fields.js';
import { chainIds } from './lgql.js';
import { StickyHues } from './colors.js';
import { $, BASE, storage, wireTheme } from './page.js';
import { Renderer } from './render.js';
import { zoomAt, toGraph, centerOn } from './viewport.js';
import { wirePanes } from './splitter.js';
import { h } from './dom.js';
import { Poller, askAgain } from './poller.js';
import { fmtBytes } from './stats.js';
import { fmtDateTime, fmtClock, wireZoneButton, onZoneChange } from './clock.js';
import { RecordView } from './record-view.js';
import { ALL_ATOMS } from './record.js';
import { clampTxn, parseTxn, stepTxn, pinFor, wheelStep, wheelGate, hashTxn, labelText } from './timebar.js';
import { SHORTCUTS, historyStep, loadHistoryKeys, saveHistoryKeys } from './keys.js';

const api = makeApi({ base: BASE, scope: scopeFromSearch(location.search) });
const store = new GraphStore();
const canvas = $('canvas');
const renderer = new Renderer(canvas);

const S = {
  job: null, live: true, poller: new Poller({ run: update, ms: 5000, queue: false, onError: onPollError }),
  hiddenNodes: new Set(), hiddenEdges: new Set(), text: '', neighbors: false, cap: 30000,
  highlight: null, query: '', selected: null, shown: '', audit: false, stage: 'graph',
  at: null, latest: 0, stamp: '', drawn: -1, infoPos: -1, qabort: null, syncTimer: 0,
  view: { nodes: [], edges: [], total: 0, truncated: false },
  worker: null, seq: 0, ticks: 0, autoFit: true,
  statusFn: null, wantSel: null, theme: 'light', colors: null, qseq: 0,
  keys: DEFAULT_KEYS, choice: defaultChoice(DEFAULT_KEYS), propsKey: '', tasksAt: 0,
};

/* ---------------------------------------------------------------- theme */


// The open job's hues, per side and grouping field: a group keeps its color while the job is open, wherever its
// history is stepped to. Opening a job starts afresh.
let hues = new Map();

function hueSet(side, field) {
  const k = side + '\u0000' + field;
  let s = hues.get(k);
  if (!s) { s = new StickyHues(); hues.set(k, s); }
  return s;
}

function palette() {
  const cs = getComputedStyle(document.documentElement);
  const v = (n) => cs.getPropertyValue(n).trim();
  const nh = hueSet('node', S.choice.nodeGroup), eh = hueSet('edge', S.choice.edgeGroup);
  nh.add(store.nodeTypes.keys());
  eh.add(store.edgeTypes.keys());
  const nodeColors = nh.colors(store.nodeTypes.keys(), S.theme);
  const edgeColors = eh.colors(store.edgeTypes.keys(), S.theme);
  S.colors = { nodeColors, edgeColors };
  return { bg: v('--canvas'), fg: v('--fg'), muted: v('--muted'), accent: v('--accent'), edge: v('--edge'), nodeColors, edgeColors };
}

const applyTheme = wireTheme((theme) => {
  S.theme = theme;
  renderer.setPalette(palette());
  renderLegend();
  recordView.refresh();
});

/* ---------------------------------------------------------------- status line */

function status(text, isErr) {
  S.statusFn = null;
  const s = $('status');
  s.textContent = s.title = text;
  s.className = 'status' + (isErr ? ' err' : '');
}

// A status line that is drawn from state (the time in it follows the clock), so it can be drawn again.
function statusWith(f) {
  status(f());
  S.statusFn = f;
}

function empty(text) { $('empty').textContent = text || ''; }

// no jobs at all: say how to make one, with the command ready to copy
function emptyNoJobs() {
  const url = new URL('../lg/job', location.href).href;
  const cmd = `curl -X POST ${url} -H 'content-type: application/json' \\\n  -d '{"nodes":[{"type":"example","value":"1"}]}'`;
  const copy = h('button', { type: 'button', class: 'copy' }, 'Copy');
  copy.addEventListener('click', async () => {
    try { await navigator.clipboard.writeText(cmd); copy.textContent = 'Copied'; } catch (e) { copy.textContent = 'Select and copy'; }
  });
  $('empty').replaceChildren(
    h('p', {}, 'No jobs yet. Create one from a terminal:'),
    h('pre', { class: 'cmd' }, cmd),
    copy,
    h('p', { class: 'hint' }, 'Then press Refresh list and pick it. Everything else you can do is in the ', h('a', { href: '../docs/' }, 'API docs'), '.'),
  );
}

function describe(e) {
  if (e instanceof ApiError) {
    if (e.status === 404) return 'No such job (or you may not open it).';
    if (e.status === 0) return 'Cannot reach the server.';
    return e.message + (e.status ? ' (HTTP ' + e.status + ')' : '');
  }
  return String(e && e.message || e);
}

/* ---------------------------------------------------------------- layout worker */

// Fitting waits for a few layout ticks (the first positions are scattered), then glides after the graph as it settles, a
// fraction of the remaining way per tick, and lands exactly when the layout is settled.
const FIT_AFTER = 6;
const FIT_EASE = 0.2;

function startWorker() {
  if (S.worker) return true;
  try {
    S.worker = new Worker('../ui/layout-worker.js');
  } catch (e) {
    status('This browser cannot start the layout worker: ' + describe(e), true);
    return false;
  }
  S.worker.onmessage = (ev) => {
    const m = ev.data;
    if (m.type === 'error') { status('Layout error: ' + m.message, true); return; }
    if (m.type !== 'tick' || m.seq !== S.seq) return;
    renderer.setPositions(m.pos);
    S.ticks++;
    if (S.autoFit && S.ticks >= FIT_AFTER) renderer.fit(S.ticks === FIT_AFTER || m.settled ? 0 : FIT_EASE);
    $('perf').textContent = S.view.nodes.length + ' nodes, ' + renderer.edges.length + ' edges drawn' + (m.settled ? '' : ' (laying out)');
  };
  S.worker.onerror = (ev) => { status('Layout worker failed' + (ev && ev.message ? ': ' + ev.message : ''), true); };
  return true;
}

function sendGraph() {
  if (!startWorker()) return;
  const { nodes, edges } = renderer;
  const ids = nodes.map((n) => n.$ID);
  const links = new Array(edges.length * 2);
  for (let i = 0; i < edges.length; i++) {
    links[2 * i] = renderer.index.get(edges[i].$srcID);
    links[2 * i + 1] = renderer.index.get(edges[i].$tgtID);
  }
  S.seq++;
  S.worker.postMessage({ type: 'set', seq: S.seq, ids, links });
}

/* ---------------------------------------------------------------- view */

const MATCH_CAP = 100;   // nodes listed under the filter or the query

// What the text filter leaves drawn and what the query matched, as lists of buttons that select a node: the keyboard's way
// into the graph, and a text form of what the canvas shows. A list holding focus is left alone, so an update never takes it away.
function renderMatches() {
  const fill = (el, ids, what) => {
    el.hidden = !ids;
    if (!ids) return;
    const ul = el.querySelector('ul');
    if (ul.contains(document.activeElement)) return;
    const { items, total } = nodeList(store.nodes, ids, keyNames(S.keys, 'node'), MATCH_CAP);
    el.querySelector('summary').textContent = total.toLocaleString() + ' node' + (total === 1 ? '' : 's') + ' ' + what + (total > items.length ? ' (the first ' + items.length + ' listed)' : '');
    ul.replaceChildren(...items.map((it) => h('li', {}, h('button', { type: 'button', title: 'Select this node', onclick: () => select('node', it.id) }, it.text))));
  };
  fill($('filter-matches'), S.text.trim() && S.view ? S.view.nodes.map((n) => n.$ID) : null, 'shown');
  fill($('lgql-matches'), S.highlight ? S.highlight.nodes : null, 'matched');
}

function filter() { return { hiddenNodeTypes: S.hiddenNodes, hiddenEdgeTypes: S.hiddenEdges, text: S.text, keepNeighbors: S.neighbors }; }

function refreshView() {
  S.drawn = store.version;
  const pin = new Set();
  if (S.selected && S.selected.kind === 'node') pin.add(S.selected.id);
  if (S.highlight) for (const id of S.highlight.nodes) pin.add(id);
  S.view = buildView(store, filter(), S.cap, pin);
  renderer.setPalette(palette());
  renderer.setGraph(S.view.nodes, S.view.edges);
  sendGraph();
  $('cap-msg').textContent = S.view.truncated ? 'Showing ' + S.view.nodes.length.toLocaleString() + ' of ' + S.view.total.toLocaleString() + ' nodes (the best connected); filter to narrow down.' : '';
  $('cap-msg').className = 'msg' + (S.view.truncated ? ' warn' : '');
  renderLegend();
  const pk = store.nodes.size + ':' + store.edges.size;
  if (pk !== S.propsKey) { S.propsKey = pk; renderDisplay(); }
  renderMatches();
  empty(store.nodes.size === 0 && S.job ? 'This job has no graph data yet.' : (S.view.nodes.length === 0 && store.nodes.size ? 'Everything is filtered out.' : ''));
  renderSelection();
}

function applyChoice(save) {
  store.setGroupBy(S.choice.nodeGroup, S.choice.edgeGroup);
  renderer.setFields(S.choice);
  S.hiddenNodes.clear(); S.hiddenEdges.clear();
  if (save && S.job) saveChoice(storage(), S.job, S.choice, S.keys);
  renderDisplay();
  refreshView();
}

function renderDisplay() {
  const fill = (id, kind, key, labelOnly) => {
    const sel = $(id);
    const keyFields = keyNames(S.keys, kind);
    const props = labelOnly ? [] : propertyNames(kind === 'node' ? store.nodes.values() : store.edges.values(), keyFields);
    const names = [...keyFields, ...props.filter((p) => !keyFields.includes(p))];
    if (!names.includes(S.choice[key])) names.push(S.choice[key]);
    sel.textContent = '';
    for (const n of names) sel.append(h('option', { value: n }, keyFields.includes(n) ? n + ' (key)' : n));
    sel.value = S.choice[key];
  };
  const active = document.activeElement;
  for (const [id, kind, key, lo] of [['f-node-label', 'node', 'nodeLabel', true], ['f-node-group', 'node', 'nodeGroup', false], ['f-edge-label', 'edge', 'edgeLabel', true], ['f-edge-group', 'edge', 'edgeGroup', false]]) {
    if (active === $(id)) continue;
    fill(id, kind, key, lo);
  }
}

const LEGEND_CAP = 500;   // rows per legend list; a job with more groups lists the most populous

// Colors come from the palette() that last ran, which refreshView() and applyTheme() do before they get here.
function renderLegend() {
  const fill = (ul, counts, hidden, colors, edge) => {
    ul.textContent = '';
    const { names, more } = legendTypes(counts, LEGEND_CAP);
    for (const t of names) {
      const cb = h('input', { type: 'checkbox' });
      cb.checked = !hidden.has(t);
      cb.addEventListener('change', () => { if (cb.checked) hidden.delete(t); else hidden.add(t); refreshView(); });
      const sw = h('span', { class: 'sw' + (edge ? ' edge' : '') });
      sw.style.background = colors.get(t) || 'gray';
      ul.append(h('li', {}, h('label', {}, cb, sw, h('span', { class: 'name', title: t }, t || '(empty)'), h('span', { class: 'n' }, counts.get(t).toLocaleString()))));
    }
    if (more) ul.append(h('li', { class: 'hint' }, '+ ' + more.toLocaleString() + ' more not listed'));
    if (!counts.size) ul.append(h('li', { class: 'hint' }, 'none'));
  };
  // counts change on every poll; rebuilding the lists is cheap, but keep focus on a checkbox being used
  const active = document.activeElement;
  if (active && active.closest && active.closest('.legend')) return;
  $('node-types-h').textContent = 'Nodes by ' + S.choice.nodeGroup;
  $('edge-types-h').textContent = 'Edges by ' + S.choice.edgeGroup;
  fill($('node-types'), store.nodeTypes, S.hiddenNodes, S.colors.nodeColors, false);
  fill($('edge-types'), store.edgeTypes, S.hiddenEdges, S.colors.edgeColors, true);
  renderExamples();
}

// starting points for the query box, from what this job actually has; a click fills the box and runs it. The box's placeholder is
// the job's own example, or empty: the UI shows no vocabulary of its own
function renderExamples() {
  const first = exampleQuery(store.nodes.values(), S.choice.nodeGroup);
  $('lgql').placeholder = first || '';
  const list = [];
  if (first) list.push(first);
  list.push('n()->n()', 'n()->n()->n()');
  $('lgql-examples').replaceChildren(...list.map((q) => {
    const b = h('button', { type: 'button', class: 'link mono', title: 'Run this query' }, q);
    b.addEventListener('click', () => { $('lgql').value = q; runQuery(); });
    return h('li', {}, b);
  }));
}

/* ---------------------------------------------------------------- inspector */

const fmtTime = (sec) => fmtDateTime(sec * 1000);

// Selecting a record is a step in the browser's history (`how` 'push'), so Back returns to the one before; 'none' is for a
// selection the address already names.
function select(kind, id, how = 'push') {
  S.selected = id === null ? null : { kind, id };
  S.wantSel = null;
  renderer.setSelected(kind, id);
  renderSelection();
  renderRecord();
  if (how !== 'none') setHash(S.job, how === 'push');
}

// Put freshly built content in a box of the right-hand panel. Identical markup leaves the old content alone. Otherwise,
// when `keep` is set, what the reader did to the old content carries over: the panel's scroll position, inner
// scrollers and opened or closed sections (matched by order).
function swapContent(box, next, keep) {
  if (box.innerHTML === next.innerHTML) return;
  const panel = box.closest('.panel');
  const scrollers = (el) => [...el.querySelectorAll('.json, .links')];
  const open = [...box.querySelectorAll('details')].map((d) => d.open);
  const pos = scrollers(box).map((e) => [e.scrollTop, e.scrollLeft]);
  const top = panel ? panel.scrollTop : 0;
  box.replaceChildren(...next.childNodes);
  if (!keep) return;
  box.querySelectorAll('details').forEach((d, i) => { if (i < open.length) d.open = open[i]; });
  scrollers(box).forEach((e, i) => { if (i < pos.length) { e.scrollTop = pos[i][0]; e.scrollLeft = pos[i][1]; } });
  if (panel) panel.scrollTop = top;
}

function renderSelection() {
  const next = h('div');
  fillSelection(next);
  const key = S.selected ? S.selected.kind + ':' + S.selected.id : '';
  swapContent($('inspector'), next, key === S.shown);
  S.shown = key;
}

// The selected record's name and what it is, as the inspector and the record view head it.
function selectionLines(sel, ent) {
  const gf = sel.kind === 'node' ? S.choice.nodeGroup : S.choice.edgeGroup;
  const lf = sel.kind === 'node' ? S.choice.nodeLabel : S.choice.edgeLabel;
  return [fieldText(ent[lf]) || '(empty)', (sel.kind === 'node' ? 'node' : 'edge') + ' of ' + gf + ' ' + groupKey(ent, gf) + ', ID ' + ent.$ID];
}

function fillSelection(box) {
  const sel = S.selected;
  const ent = sel && (sel.kind === 'node' ? store.nodes.get(sel.id) : store.edges.get(sel.id));
  if (!ent) {
    if (sel) { S.selected = null; renderer.setSelected(null, null); setHash(S.job); }
    box.append(h('p', { class: 'hint' }, 'Click a node or an edge.'));
    return;
  }
  const rest = {};
  const keyFields = keyNames(S.keys, sel.kind);
  for (const k of Object.keys(ent)) if (!k.startsWith('$') && !keyFields.includes(k)) rest[k] = ent[k];
  const [title, type] = selectionLines(sel, ent);
  box.append(h('div', { class: 'insp-title' }, title), h('div', { class: 'insp-type' }, type));
  const sys = systemFields(ent);
  if (sys.length) {
    const dl = h('dl', { class: 'kv' });
    for (const [k, v, raw] of sys) dl.append(h('dt', {}, k), h('dd', { title: raw }, v));
    box.append(dl);
  }
  const gf = sel.kind === 'node' ? S.choice.nodeGroup : S.choice.edgeGroup;
  const lf = sel.kind === 'node' ? S.choice.nodeLabel : S.choice.edgeLabel;
  const keyLines = keyFields.filter((k) => k !== lf && k !== gf);
  if (keyLines.length) box.append(h('pre', { class: 'json' }, keyLines.map((k) => k + ': ' + (ent[k] == null ? 'null' : JSON.stringify(ent[k]))).join('\n')));
  if (Object.keys(rest).length) box.append(h('pre', { class: 'json' }, JSON.stringify(rest, null, 2)));
  const nodeKeys = keyNames(S.keys, 'node'), edgeKeys = keyNames(S.keys, 'edge');
  const nodeBtn = (n) => h('button', { type: 'button', title: 'Select this node', onclick: () => select('node', n.$ID) }, keyText(n, nodeKeys));
  if (sel.kind === 'edge') {
    const ends = h('ul', { class: 'links' });
    for (const [label, id] of [['from', ent.$srcID], ['to', ent.$tgtID]]) {
      const n = store.nodes.get(id);
      ends.append(n ? h('li', {}, label + ' ', nodeBtn(n)) : h('li', { class: 'hint' }, label + ' node ' + id + ' (not loaded)'));
    }
    box.append(ends);
  } else {
    const nb = store.neighbors(ent.$ID).length, shown = store.neighborGroups(ent.$ID, 100);
    if (nb) {
      const edgeBtn = (x) => h('button', { type: 'button', title: 'Select this edge', onclick: () => select('edge', x.edge.$ID) }, (x.out ? '→ ' : '← ') + keyText(x.edge, edgeKeys));
      const ul = h('ul', { class: 'links' });
      for (const g of shown) {
        const far = g.node ? nodeBtn(g.node) : h('span', { class: 'hint' }, 'node ' + g.id + ' (not loaded)');
        if (g.links.length === 1) { ul.append(h('li', {}, far, ' ', edgeBtn(g.links[0]))); continue; }
        const paths = h('ul', { class: 'paths' });
        for (const x of g.links) paths.append(h('li', {}, edgeBtn(x)));
        ul.append(h('li', {}, h('details', { class: 'multi' }, h('summary', {}, far, ' ', h('span', { class: 'hint' }, g.links.length + ' edges')), paths)));
      }
      const cut = nb > shown.reduce((n, g) => n + g.links.length, 0);
      box.append(h('details', { open: '' }, h('summary', {}, nb + ' connection' + (nb === 1 ? '' : 's') + (cut ? ' (first 100)' : '')), ul));
    }
  }
  if (S.audit && S.job) {
    box.append(stageLink('Record view', 'record', 'Every value of this record with the transaction and adapter that wrote it'));
  }
  if (sel.kind === 'node' && !renderer.index.has(ent.$ID)) box.append(h('p', { class: 'msg warn' }, 'Not drawn: filtered out or over the node cap.'));
}

// A line with a button that moves the graph stage to another view.
const stageLink = (title, view, hint) =>
  h('p', { class: 'insp-audit' }, h('button', { type: 'button', class: 'linkbtn', title: hint, onclick: () => setStage(view) }, title + ' →'));

const auditLink = (q) => '../audit/' + location.search + '#job=' + encodeURIComponent(S.job) + '&' + q;

/* ---------------------------------------------------------------- record view */

const recordView = new RecordView($('record'), {
  fetch: (record, at) => api.provenance(S.job, { record, paths: [], stop: at === null ? undefined : at, sample: ALL_ATOMS }),
  theme: () => S.theme,
  pin: (txn) => setAt(txn),
  audit: (txn) => auditLink('txn=' + txn),
  describe,
});

// What the stage shows: the graph unless the audit page is served (the record view reads the provenance route) and another view is asked for.
const stageView = () => (S.audit && S.job ? S.stage : 'graph');

// Moves the stage to another view; going back through history comes here too, with `how` 'none'.
function setStage(view, how = 'push') {
  if (view === S.stage) return;
  S.stage = view;
  renderStage();
  if (how !== 'none') setHash(S.job, how === 'push');
}

function renderStage() {
  const view = stageView();
  $('stage-view').hidden = !(S.audit && S.job);
  for (const b of $('stage-view').querySelectorAll('button')) b.setAttribute('aria-pressed', String(b.dataset.view === view));
  $('graph-tools').hidden = view !== 'graph';
  $('record').hidden = view === 'graph';
  renderRecord();
}

// The record view shows what the stage was asked for, as of the txn the time control shows, and is drawn again when either changes.
function renderRecord() {
  const view = stageView();
  if (view === 'graph') { recordView.hide(); return; }
  const at = S.at, shown = shownTxn();
  if (view === 'meta') { recordView.show({ key: 'meta', record: 0, title: 'Job meta', sub: S.job, at, shown, version: store.pos }); return; }
  const sel = S.selected, ent = sel && (sel.kind === 'node' ? store.nodes.get(sel.id) : store.edges.get(sel.id));
  if (!ent) { recordView.none('Select a node or an edge in the graph view, and its values show here.'); return; }
  const [title, sub] = selectionLines(sel, ent);
  recordView.show({ key: sel.kind + ':' + sel.id, record: ent.$ID, title, sub, at, shown, version: ent.$updateID });
}

// The job panel's way into the meta view: hidden unless the audit page is served.
function renderMetaLink() {
  const box = $('job-prov');
  box.textContent = '';
  if (S.job && S.audit) box.append(stageLink('Meta view', 'meta', 'The job\'s meta, value by value, with the transaction and adapter that wrote each'));
}

function renderJobInfo() {
  const dl = $('job-info');
  dl.textContent = '';
  S.infoPos = store.pos;
  renderMetaLink();
  if (!S.job) return;
  const hd = store.header || {};
  const rows = [['ID', S.job], ['Nodes', store.nodes.size.toLocaleString()], ['Edges', store.edges.size.toLocaleString()]];
  if (hd.size !== undefined) rows.push(['File size', fmtBytes(hd.size)]);
  if (hd.enabled !== undefined) rows.push(['Enabled', String(hd.enabled)]);
  if (hd.priority !== undefined) rows.push(['Priority', String(hd.priority)]);
  rows.push(['Next txn', String(store.pos)]);
  if (hd.created) rows.push(['Created', fmtDateTime(hd.created)]);
  for (const [k, v] of rows) dl.append(h('dt', {}, k), h('dd', {}, v));
}

/* ---------------------------------------------------------------- LGQL highlight */

const QUERY_LIMIT = 1000;   // chains a highlight asks for: an answer is otherwise every match

async function runQuery() {
  const text = $('lgql').value.trim();
  const msg = $('lgql-msg');
  S.query = text;
  const seq = ++S.qseq;   // a later run, or a clear, makes this one's answer stale
  if (S.qabort) S.qabort.abort();
  const abort = S.qabort = new AbortController();
  if (!text) { S.highlight = null; renderer.setHighlight(null); msg.textContent = ''; msg.className = 'msg'; renderMatches(); return; }
  if (!S.job) { msg.textContent = 'Pick a job first.'; msg.className = 'msg err'; return; }
  const job = S.job;
  try {
    const r = await api.query(job, { query: text, limit: QUERY_LIMIT, stop: S.at === null ? undefined : S.at }, { signal: abort.signal });
    if (job !== S.job || seq !== S.qseq) return;
    S.highlight = chainIds(r.chains);
    renderer.setHighlight(S.highlight);
    msg.textContent = r.chains.length + ' chain' + (r.chains.length === 1 ? '' : 's') + ' matched'
      + (r.error ? ' before the query stopped (' + r.error.code + ': ' + r.error.message + '); refine the query'
        : r.more ? ' (more exist: only the first are shown; refine the query)' : '') + '.';
    msg.className = 'msg' + (r.more || r.error ? ' warn' : '');
    if (S.highlight.nodes.size && [...S.highlight.nodes].some((id) => !renderer.index.has(id) && store.nodes.has(id))) refreshView();
    else renderMatches();
  } catch (e) {
    if ((e && e.name === 'AbortError') || job !== S.job || seq !== S.qseq) return;
    S.highlight = null;
    renderer.setHighlight(null);
    renderMatches();
    msg.textContent = describe(e);
    msg.className = 'msg err';
  }
}

/* ---------------------------------------------------------------- tasks */

async function loadTasks() {
  const box = $('tasks');
  const gen = S.poller.gen;
  if (!S.job) return;
  try {
    const sig = { signal: S.poller.signal };
    const [t, flows] = await Promise.all([api.tasks(S.job, { limit: 50 }, sig), api.adapters(S.job, sig).catch(() => ({}))]);
    if (gen !== S.poller.gen) return;
    const next = h('div');
    const names = Object.keys(flows || {}).filter((n) => !n.startsWith('$')); // $updateID, $last_modified
    if (names.length) {
      const ul = h('ul', { class: 'links' });
      for (const n of names) {
        const a = flows[n] || {}, f = a.flows || {};
        const queries = Object.keys(f);
        const off = queries.length && queries.every((q) => f[q].enabled === false);
        const label = n + (queries.length > 1 ? ' (' + queries.length + ' queries)' : '') + (off ? ' (disabled)' : '');
        ul.append(h('li', {}, h('details', {}, h('summary', {}, label), h('pre', { class: 'json' }, JSON.stringify(a, null, 2)))));
      }
      next.append(h('div', { class: 'hint' }, names.length + ' flow' + (names.length === 1 ? '' : 's')), ul);
    } else {
      next.append(h('p', { class: 'hint' }, 'No flows configured.'));
    }
    if (!t.tasks.length) { next.append(h('p', { class: 'hint' }, 'No tasks.')); swapContent(box, next, true); return; }
    const table = h('table', { class: 'tasks' }, h('tr', {}, h('th', {}, 'task'), h('th', {}, 'adapter'), h('th', {}, 'state'), h('th', {}, 'query'), h('th', {}, 'length'), h('th', {}, 'updated')));
    for (const k of t.tasks) {
      table.append(h('tr', { title: k.details == null ? '' : typeof k.details === 'string' ? k.details : JSON.stringify(k.details) }, h('td', {}, k.task), h('td', {}, k.adapter), h('td', {}, k.state), h('td', {}, k.query), h('td', {}, k.length), h('td', {}, fmtTime(k.timestamp))));
    }
    next.append(table);
    if (t.more) next.append(h('p', { class: 'hint' }, 'More tasks exist; showing the first 50.'));
    swapContent(box, next, true);
  } catch (e) {
    if ((e && e.name === 'AbortError') || gen !== S.poller.gen) return;
    box.textContent = '';
    box.append(h('p', { class: 'msg err' }, describe(e)));
  }
}

/* ---------------------------------------------------------------- loading and polling */

// Tracking the latest txn in live mode asks the server to hold each automatic delta request until the job changes (or its
// limit, 15 s by default), so news arrives at once and an idle job costs one request per wait. A manual or first run is
// answered at once. Pinned to a txn, a run moves the copy there (back or forward, page by page) and asks where the job's end
// is, so the control's range grows as the job does; nothing is held.
async function update(ctx, initial) {
  const job = S.job, began = Date.now();
  let pinned = S.at !== null, retryAfter = null, asked = false, r;
  const onPage = (st) => { if (!ctx.stale()) status('Loading ' + st.nodes.size.toLocaleString() + ' nodes, ' + st.edges.size.toLocaleString() + ' edges…'); };
  if (pinned) {
    await probeLatest(job, ctx);
    if (ctx.stale()) return;
    if (S.latest >= 1 && S.at >= S.latest) { S.at = null; pinned = false; setHash(job); }
  }
  const held = S.live && ctx.auto && !pinned;
  if (pinned) {
    r = await syncTo(store, (p) => api.delta(job, p, { signal: ctx.signal }), () => S.at === null ? S.latest : S.at, { limit: 10000, onPage });
  } else {
    r = await syncAll(store, (p) => {
      const wait = held && !asked;
      asked = true;
      return api.delta(job, { ...p, wait }, { signal: ctx.signal, onHeaders: (hd) => { if (wait) retryAfter = hd.get('retry-after'); } });
    }, { limit: 10000, onPage });
    S.latest = Math.max(0, store.pos - 1);
  }
  if (ctx.stale()) return;
  S.stamp = (store.header && store.header.stamp) || '';
  if (r.changed || initial || store.version !== S.drawn) {
    refreshView();
    if (S.query) runQuery();
  }
  if (S.wantSel) {
    const w = S.wantSel;
    S.wantSel = null;
    if ((w.kind === 'node' ? store.nodes : store.edges).has(w.id)) select(w.kind, w.id, 'none');
    else setHash(S.job);
  }
  if (r.changed || initial || store.pos !== S.infoPos) renderJobInfo();
  renderTime();
  renderRecord();
  const updated = Date.now();
  statusWith(() => store.nodes.size.toLocaleString() + ' nodes, ' + store.edges.size.toLocaleString() + ' edges' + (S.at === null ? '' : ' as of txn ' + S.at) + '; updated ' + fmtClock(updated));
  if (initial || Date.now() - S.tasksAt >= 10000) { S.tasksAt = Date.now(); loadTasks(); }
  if (S.live && !pinned) return askAgain({ ms: Date.now() - began, waited: held, empty: !r.changed, retryAfter });
}

// Where the job ends: a delta from a position no job reaches answers no items and the next txn id.
async function probeLatest(job, ctx) {
  const a = await api.delta(job, { pos: Number.MAX_SAFE_INTEGER, limit: 1 }, { signal: ctx.signal });
  const pos = a && a[0] && a[0].pos;
  if (Number.isSafeInteger(pos) && pos >= 1) S.latest = pos - 1;
}

/* ---------------------------------------------------------------- time */

// The txn the views show: the pinned one, or the latest while tracking.
const shownTxn = () => (S.at === null ? S.latest : S.at);

// Pins the views at txn `at` (clamped to the job's range), or lets them follow the latest (null); asking for the latest txn is
// asking for that, since the end of the range is live. The copy follows at once: moves in quick succession are merged, and the one
// that ran last wins.
function setAt(at) {
  at = pinFor(at, S.latest);
  if (at !== S.at) {
    S.at = at;
    setHash(S.job);
    queueSync();
  }
  renderTime();
}

// One step or one wheel notch: from the txn shown, never into a pin when it does not move.
function stepAt(by) {
  const to = stepTxn(shownTxn(), by, S.latest);
  if (to !== shownTxn()) setAt(to);
}

function queueSync() {
  if (S.syncTimer) return;
  S.syncTimer = setTimeout(() => { S.syncTimer = 0; S.poller.reload(); }, 16);
}

function renderTime() {
  const bar = $('timebar');
  bar.hidden = !S.job;
  if (!S.job) return;
  const shown = shownTxn(), on = S.latest >= 1, synced = store.pos === shown + 1;
  const range = $('at-range');
  range.max = String(Math.max(1, S.latest));
  range.value = String(on ? clampTxn(shown, S.latest) : 1);
  if (document.activeElement !== $('at-num')) $('at-num').value = on ? String(shown) : '';
  for (const id of ['at-range', 'at-num']) $(id).disabled = !on;
  $('at-first').disabled = !on || shown <= 1;
  $('at-back').disabled = !on || shown <= 1;
  $('at-fwd').disabled = !on || shown >= S.latest;
  $('at-last').disabled = !on || S.at === null;
  bar.classList.toggle('live', S.at === null);
  const text = on ? labelText(S.at, S.latest, synced && S.stamp ? fmtDateTime(S.stamp) : '') : 'no transactions yet';
  $('at-label').textContent = $('at-label').title = text;
}

function onPollError(e, initial) {
  status(describe(e) + (S.poller.retrying ? ' Retrying…' : ''), true);
  if (initial) empty(describe(e));
}

async function openJob(id, at = null, sel = null, stage = 'graph') {
  id = (id || '').trim();
  if (id) S.poller.start(); else S.poller.stop();
  const gen = S.poller.gen;
  S.tasksAt = 0;
  store.clear();
  S.job = id || null;
  hues = new Map();
  S.keys = DEFAULT_KEYS;
  S.choice = defaultChoice(DEFAULT_KEYS);
  S.propsKey = '';
  S.highlight = null;
  S.qseq++;
  renderer.setHighlight(null);
  S.hiddenNodes.clear(); S.hiddenEdges.clear();
  S.selected = null;
  S.wantSel = id ? sel : null;
  S.stage = id ? stage : 'graph';
  S.at = id ? at : null;
  S.latest = 0;
  S.stamp = '';
  if (S.qabort) S.qabort.abort();
  renderer.setSelected(null, null);
  setAutoFit(true, false); S.ticks = 0;
  $('tasks').textContent = '';
  $('tasks').append(h('p', { class: 'hint' }, id ? 'Loading…' : 'No job selected.'));
  renderJobInfo();
  renderTime();
  renderStage();
  if (!id) { refreshView(); empty('Pick a job to see its graph.'); status(''); setHash(''); return; }
  setHash(id);
  empty('Loading…');
  try {
    const info = await api.status(id, { signal: S.poller.signal });
    if (gen !== S.poller.gen) return;
    if (info && info.keys) S.keys = info.keys;
  } catch (e) { /* fall back to the default schema; update() reports real errors */ }
  if (gen !== S.poller.gen) return;
  S.choice = loadChoice(storage(), id, S.keys);
  store.setGroupBy(S.choice.nodeGroup, S.choice.edgeGroup);
  renderer.setFields(S.choice);
  renderDisplay();
  status('Loading…');
  await S.poller.refresh(true);
}

// The address follows the job, the txn pinned and the record selected. It replaces the current history entry, or adds one when
// `push` is set.
function setHash(id, push = false) {
  const want = inspectHash(id, S.at, S.selected || S.wantSel, S.stage);
  if (location.hash !== want) history[push ? 'pushState' : 'replaceState'](null, '', location.pathname + location.search + want);
}

async function loadJobList() {
  const dl = $('jobs');
  try {
    const ids = await api.listJobs();
    dl.textContent = '';
    const shown = ids.slice(-2000).reverse();
    for (const id of shown) dl.append(h('option', { value: id }));
    if (!S.job) status(ids.length + ' job' + (ids.length === 1 ? '' : 's') + (ids.length > shown.length ? ' (newest ' + shown.length + ' listed; paste an id for others)' : ''));
    if (!S.job && !ids.length) emptyNoJobs();
    else if (!S.job) empty('Pick a job to see its graph.');
  } catch (e) {
    status('Cannot list jobs: ' + describe(e), true);
  }
}

/* ---------------------------------------------------------------- canvas input */

function fitSize() {
  const r = canvas.getBoundingClientRect();
  renderer.resize(Math.max(1, Math.floor(r.width)), Math.max(1, Math.floor(r.height)), window.devicePixelRatio || 1);
  if (S.autoFit && S.ticks) renderer.fit();
}

// Fitting follows the graph until the reader takes the view: any pan or zoom clears it, and checking it again fits at once.
function setAutoFit(on, now = true) {
  S.autoFit = on;
  $('fit').checked = on;
  if (on && now) renderer.fit();
}

const panned = () => { if (S.autoFit) setAutoFit(false); };

function wireCanvas() {
  const pointers = new Map();
  let mode = null, start = null, drag = null, pinch = 0, moved = 0;
  const at = (ev) => { const r = canvas.getBoundingClientRect(); return [ev.clientX - r.left, ev.clientY - r.top]; };

  canvas.addEventListener('pointerdown', (ev) => {
    canvas.focus({ preventScroll: true });
    try { canvas.setPointerCapture(ev.pointerId); } catch (e) { /* not every browser captures touch */ }
    const [x, y] = at(ev);
    pointers.set(ev.pointerId, [x, y]);
    moved = 0;
    if (pointers.size === 2) {
      const [a, b] = [...pointers.values()];
      pinch = Math.hypot(a[0] - b[0], a[1] - b[1]);
      if (mode === 'node' && S.worker) S.worker.postMessage({ type: 'release', id: drag });
      mode = 'pinch';
      start = null;   // lifting the fingers afterwards is no click
      return;
    }
    const hits = renderer.pickAll(x, y), hit = hits[0] || null;
    start = { x, y, view: renderer.view, hit, hits };
    if (hit && hit.kind === 'node') { mode = 'node'; drag = hit.entity.$ID; }
    else { mode = 'pan'; canvas.classList.add('dragging'); }
  });

  canvas.addEventListener('pointermove', (ev) => {
    const [x, y] = at(ev);
    if (!pointers.has(ev.pointerId)) {
      if (ev.pointerType === 'mouse' || ev.pointerType === 'pen') hover(x, y);
      return;
    }
    pointers.set(ev.pointerId, [x, y]);
    if (mode === 'pinch' && pointers.size >= 2) {
      const [a, b] = [...pointers.values()];
      const d = Math.hypot(a[0] - b[0], a[1] - b[1]);
      if (pinch > 0) { renderer.setView(zoomAt(renderer.view, (a[0] + b[0]) / 2, (a[1] + b[1]) / 2, d / pinch)); panned(); }
      pinch = d;
      return;
    }
    if (!start) return;
    moved = Math.max(moved, Math.hypot(x - start.x, y - start.y));
    if (mode === 'node' && moved > 3 && S.worker) {
      const [gx, gy] = toGraph(renderer.view, x, y);
      S.worker.postMessage({ type: 'drag', id: drag, x: gx, y: gy });
    } else if (mode === 'pan') {
      renderer.setView({ k: start.view.k, x: start.view.x + x - start.x, y: start.view.y + y - start.y });
      panned();
    }
  });

  const end = (ev) => {
    if (!pointers.has(ev.pointerId)) return;
    pointers.delete(ev.pointerId);
    canvas.classList.remove('dragging');
    if (mode === 'node' && S.worker) S.worker.postMessage({ type: 'release', id: drag });
    if (ev.type === 'pointerup' && moved <= 3 && start && pointers.size === 0) {
      const hit = nextHit(start.hits);
      if (hit) select(hit.kind, hit.entity.$ID); else select(null, null);
    }
    if (pointers.size < 2) pinch = 0;
    if (!pointers.size) { mode = null; start = null; drag = null; }
  };
  canvas.addEventListener('pointerup', end);
  canvas.addEventListener('pointercancel', end);

  canvas.addEventListener('dblclick', (ev) => {
    const [x, y] = at(ev);
    const hit = renderer.pick(x, y);
    if (hit && hit.kind === 'node') {
      const p = renderer.nodePosition(hit.entity.$ID);
      const k = Math.max(renderer.view.k, 2.5);
      renderer.setView(centerOn({ k, x: 0, y: 0 }, p[0], p[1], renderer.w, renderer.h));
      panned();
    }
  });

  canvas.addEventListener('wheel', (ev) => {
    ev.preventDefault();
    const [x, y] = at(ev);
    const unit = ev.deltaMode === 1 ? 16 : ev.deltaMode === 2 ? 400 : 1;
    renderer.setView(zoomAt(renderer.view, x, y, Math.exp(-ev.deltaY * unit * 0.0015)));
    panned();
  }, { passive: false });

  canvas.addEventListener('pointerleave', () => { renderer.setHovered(null, null); canvas.classList.remove('pointing'); });

  canvas.addEventListener('keydown', (ev) => {
    const v = renderer.view;
    const step = 48;
    let handled = true;
    switch (ev.key) {
      case 'ArrowLeft': renderer.setView({ k: v.k, x: v.x + step, y: v.y }); break;
      case 'ArrowRight': renderer.setView({ k: v.k, x: v.x - step, y: v.y }); break;
      case 'ArrowUp': renderer.setView({ k: v.k, x: v.x, y: v.y + step }); break;
      case 'ArrowDown': renderer.setView({ k: v.k, x: v.x, y: v.y - step }); break;
      case '+': case '=': renderer.setView(zoomAt(v, renderer.w / 2, renderer.h / 2, 1.25)); break;
      case '-': case '_': renderer.setView(zoomAt(v, renderer.w / 2, renderer.h / 2, 0.8)); break;
      case 'f': case 'F': setAutoFit(true); return ev.preventDefault();
      case 'Escape': select(null, null); break;
      default: handled = false;
    }
    if (handled) { ev.preventDefault(); if (ev.key !== 'Escape') panned(); }
  });

  // What a click on these hits selects: the first, or, when the selection is among them, the one after it, so clicking
  // the same spot again steps through edges drawn close together (and nodes on top of each other).
  function nextHit(hits) {
    const sel = S.selected, i = sel ? hits.findIndex((h) => h.kind === sel.kind && h.entity.$ID === sel.id) : -1;
    return hits.length ? hits[(i + 1) % hits.length] : null;
  }

  function hover(x, y) {
    const hits = renderer.pickAll(x, y), hit = hits[0] || null;
    renderer.setHovered(hit ? hit.kind : null, hit ? hit.entity.$ID : null);
    canvas.classList.toggle('pointing', !!hit);
    if (!hit) return;
    const node = hit.kind === 'node';
    const label = fieldText(hit.entity[node ? S.choice.nodeLabel : S.choice.edgeLabel]);
    $('perf').textContent = hit.kind + ' ' + groupKey(hit.entity, node ? S.choice.nodeGroup : S.choice.edgeGroup) + (label ? ': ' + label : '') +
      (hits.length > 1 ? ' (' + hits.length + ' here: click again for the next)' : '');
  }
}

/* ---------------------------------------------------------------- wiring */

function wire() {
  wireZoneButton($('zone'), storage());
  wirePanes(document.querySelector('.layout'), storage());
  onZoneChange(() => {
    renderSelection();
    recordView.refresh();
    renderJobInfo();
    renderTime();
    if (S.statusFn) statusWith(S.statusFn);
    if (S.job) loadTasks();
  });

  const job = $('job');
  job.addEventListener('change', () => openJob(job.value));
  job.addEventListener('keydown', (ev) => { if (ev.key === 'Enter') openJob(job.value); });
  $('reload-jobs').addEventListener('click', loadJobList);
  $('refresh').addEventListener('click', () => S.poller.reload());
  $('poll').addEventListener('change', () => {
    const live = $('poll').value === 'live';
    const crossed = live !== S.live;
    S.live = live;
    S.poller.every(live ? 5000 : Number($('poll').value));
    if (crossed) S.poller.reload();
  });

  let timer = 0;
  $('filter-text').addEventListener('input', (ev) => { clearTimeout(timer); timer = setTimeout(() => { S.text = ev.target.value; refreshView(); }, 200); });
  $('filter-neighbors').addEventListener('change', (ev) => { S.neighbors = ev.target.checked; refreshView(); });
  for (const [id, key] of [['f-node-label', 'nodeLabel'], ['f-node-group', 'nodeGroup'], ['f-edge-label', 'edgeLabel'], ['f-edge-group', 'edgeGroup']]) {
    $(id).addEventListener('change', (ev) => { S.choice = sanitizeChoice({ ...S.choice, [key]: ev.target.value }, S.keys); applyChoice(true); });
  }
  $('cap').addEventListener('change', (ev) => { S.cap = Number(ev.target.value); refreshView(); });
  $('lgql-run').addEventListener('click', runQuery);
  $('lgql-clear').addEventListener('click', () => { $('lgql').value = ''; runQuery(); });
  $('lgql').addEventListener('keydown', (ev) => { if (ev.key === 'Enter' && (ev.ctrlKey || ev.metaKey)) { ev.preventDefault(); runQuery(); } });
  $('fit').addEventListener('change', (ev) => setAutoFit(ev.target.checked));
  $('zoom-in').addEventListener('click', () => { renderer.setView(zoomAt(renderer.view, renderer.w / 2, renderer.h / 2, 1.4)); panned(); });
  $('zoom-out').addEventListener('click', () => { renderer.setView(zoomAt(renderer.view, renderer.w / 2, renderer.h / 2, 1 / 1.4)); panned(); });
  $('relayout').addEventListener('click', () => { if (S.worker) S.worker.postMessage({ type: 'reheat', alpha: 0.8 }); });

  wireTime();
  wireKeys();
  for (const b of $('stage-view').querySelectorAll('button')) b.addEventListener('click', () => setStage(b.dataset.view));

  // Back and Forward (or an edited address): the job, the txn and the selection are whatever the address names
  window.addEventListener('hashchange', () => {
    const p = hashParams(location.hash), id = jobFromHash(location.hash), at = hashTxn(p.get('txn')), sel = hashSelection(p), view = hashView(p);
    if (id !== (S.job || '')) { $('job').value = id; openJob(id, at, sel, view); return; }
    if (!S.job) return;
    const cur = S.selected;
    if ((sel ? sel.kind + sel.id : '') !== (cur ? cur.kind + cur.id : '')) select(sel ? sel.kind : null, sel ? sel.id : null, 'none');
    if (at !== S.at) setAt(at);
    setStage(view, 'none');
  });

  if (window.ResizeObserver) new ResizeObserver(fitSize).observe(canvas); else window.addEventListener('resize', fitSize);
  wireCanvas();
}

// The Keys panel: the shortcut list and the switch for the page-wide history keys, which step like the step buttons and say
// where they went to a screen reader (the time label itself is not live, so live updates do not chatter).
function wireKeys() {
  let on = loadHistoryKeys(storage());
  const box = $('history-keys'), panel = $('keys');
  box.checked = on;
  box.addEventListener('change', () => { on = box.checked; saveHistoryKeys(storage(), on); });
  $('keys-list').replaceChildren(...SHORTCUTS.map(([k, what, where]) => h('tr', {}, h('td', {}, k), h('td', {}, what), h('td', {}, where))));
  panel.addEventListener('keydown', (ev) => { if (ev.key === 'Escape' && panel.open) { panel.open = false; panel.querySelector('summary').focus(); } });
  document.addEventListener('click', (ev) => { if (panel.open && !panel.contains(ev.target)) panel.open = false; });
  document.addEventListener('keydown', (ev) => {
    if (!on || !S.job || S.latest < 1) return;
    const by = historyStep(ev);
    if (!by) return;
    ev.preventDefault();
    stepAt(by);
    $('announce').textContent = $('at-label').textContent;
  });
}

function wireTime() {
  $('at-first').addEventListener('click', () => setAt(1));
  $('at-back').addEventListener('click', () => stepAt(-1));
  $('at-fwd').addEventListener('click', () => stepAt(1));
  $('at-last').addEventListener('click', () => setAt(null));
  $('at-range').addEventListener('input', (ev) => setAt(Number(ev.target.value)));
  const num = $('at-num');
  const applyNum = () => {
    if (num.value.trim() !== String(shownTxn())) {
      const n = parseTxn(num.value, S.latest);
      if (n !== null) setAt(n);
    }
    num.value = String(shownTxn());
  };
  num.addEventListener('keydown', (ev) => { if (ev.key === 'Enter') applyNum(); });
  num.addEventListener('blur', applyNum);
  // The wheel over the control steps the txn; elsewhere it scrolls as it always did
  const mayStep = wheelGate();
  $('timebar').addEventListener('wheel', (ev) => {
    const by = wheelStep(ev);
    if (!S.job || S.latest < 1 || !by) return;
    ev.preventDefault();
    if (mayStep(performance.now())) stepAt(by);
  }, { passive: false });
}

function init() {
  $('admin-link').href = '../admin/' + location.search;
  siteInterfaces(BASE).then((names) => {
    if (!names) return;
    if (!names.includes('admin')) $('admin-link').hidden = true;
    if (names.includes('audit')) { S.audit = true; renderSelection(); renderMetaLink(); renderStage(); }
  });
  wire();
  applyTheme();
  fitSize();
  loadJobList();
  const id = jobFromHash(location.hash);
  if (id) { const p = hashParams(location.hash); $('job').value = id; openJob(id, hashTxn(p.get('txn')), hashSelection(p), hashView(p)); } else { renderJobInfo(); empty('Pick a job to see its graph.'); }
}

// ?debug exposes internals for the browser smoke test (tests/ui/browser.mjs); it changes nothing else
if (new URLSearchParams(location.search).has('debug')) window.__lgui = { S, store, renderer };

init();
