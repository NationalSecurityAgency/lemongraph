// Audit view: which task and adapter wrote what into a job, and when (GET /lg/job/{id}/audit). The pure helpers up top
// are tested without a DOM; createAudit draws the filter form, the result table and the change list of a row.
import { h } from './dom.js';
import { fmtDateTime, fmtClock, parseWall, getZone, onZoneChange } from './clock.js';
import { statusLine } from './panel.js';
import { fmtDuration } from './stats.js';

export const PAGE = 100;        // rows asked for per request
const WRITES_PAGE = 200; // records shown at a time when a row is opened
export const STATES = ['active', 'retry', 'idle', 'void', 'done', 'error'];

const num = (s) => (/^[0-9]+$/.test(s) ? Number(s) : NaN);
const words = (s) => String(s || '').split(/[\s,]+/).filter(Boolean);

// The filter form's fields ({adapter, task, states, since, until, txn, record}; all strings, since and until as
// datetime-local text, read in `zone`: the clock in use unless given) as the API's query (since and until become after and
// before), or {error}. A txn or record must be a
// positive whole number.
export function auditQuery(f, zone) {
  const q = {};
  const adapters = words(f.adapter), tasks = words(f.task);
  if (adapters.length) q.adapter = adapters;
  if (tasks.length) q.task = tasks;
  if (f.states && f.states.length && f.states.length < STATES.length) q.state = f.states;
  for (const [k, p] of [['since', 'after'], ['until', 'before']]) {
    if (!f[k]) continue;
    const ms = parseWall(f[k], zone);
    if (Number.isNaN(ms)) return { error: 'The ' + k + ' time is not a date and time.' };
    q[p] = ms / 1000;
  }
  for (const k of ['txn', 'record']) {
    const v = String(f[k] || '').trim();
    if (!v) continue;
    if (!(num(v) >= 1)) return { error: 'The ' + k + ' must be a whole number above 0.' };
    q[k] = v;
  }
  return { query: q };
}

// What the page hash carries into the form: #job=ID&txn=N, #job=ID&record=N, task, adapter. Anything else is ignored.
export function filtersFromHash(params) {
  const f = {};
  for (const k of ['adapter', 'task', 'txn', 'record']) if (params.get(k)) f[k] = params.get(k);
  return f;
}

export function hashFor(job, f) {
  const parts = ['job=' + encodeURIComponent(job)];
  for (const k of ['adapter', 'task', 'txn', 'record']) if (f[k] && String(f[k]).trim()) parts.push(k + '=' + encodeURIComponent(String(f[k]).trim()));
  return '#' + parts.join('&');
}

// The txn ids a result logged, as text: [pos_before, pos_after) is empty when it changed nothing.
export function txnText(r) {
  const n = r.pos_after - r.pos_before;
  if (n <= 0) return 'none';
  return n === 1 ? String(r.pos_before) : r.pos_before + '–' + (r.pos_after - 1);
}

// Claim to result, in seconds; null when the task was never claimed (a result posted to a task nobody claimed).
export function tookSeconds(r) {
  return r.claimed > 0 && r.timestamp >= r.claimed ? r.timestamp - r.claimed : null;
}

// A writes answer ([header, record...], GET /lg/job/{id}/writes) as list items, and whether it reached the end of the range
// asked for (it does not when the page ran out first). Each record is one log entry: a node or edge added or deleted (a node's
// deletion is followed by the edges that went with it), or a property set or deleted.
export function changesOf(data) {
  const [header, ...records] = data;
  const items = [];
  for (const e of records) {
    const rest = {};
    for (const k of Object.keys(e)) if (!k.startsWith('$')) rest[k] = e[k];
    items.push({ op: e.$op, kind: e.$kind, id: e.$ID, src: e.$srcID, tgt: e.$tgtID, txn: e.$txn, on: e.$on, path: e.$path, value: e.$value, cascade: e.$cascade, fields: rest });
  }
  return { items, complete: !header.more, pos: header.pos };
}

const cut = (t) => (t.length > 160 ? t.slice(0, 157) + '…' : t);

export function changeText(c) {
  if (c.kind === 'prop') {
    const where = c.on + ' ' + c.id + ' ' + c.path.join('.');
    return c.op === 'delete' ? 'removed ' + where + ' (was ' + cut(JSON.stringify(c.value)) + ')' : 'set ' + where + ' = ' + cut(JSON.stringify(c.value));
  }
  const ends = c.kind === 'edge' ? ' ' + c.src + ' → ' + c.tgt : '';
  const body = JSON.stringify(c.fields);
  const why = c.cascade ? ' (went with node ' + c.cascade + ')' : '';
  return (c.op === 'delete' ? 'deleted ' : 'added ') + c.kind + ' ' + c.id + ends + why + (body === '{}' ? '' : '  ' + cut(body));
}

// How deep a settings change row compares a setting member by member, as the server does (core/change.c): roles and config
// per user or key; adapters per adapter, per member of it, per flow and per flow setting; the others whole.
const SETTING_DEPTH = { roles: 1, enabled: 0, priority: 0, paused: 0, config: 1, adapters: 4 };
// The server lists an object member by member, so each member is itself a non-empty object; a pair {old, new} has a side
// that is absent, not an object, or {}. That tells them apart even for a member named old or new.
const isFull = (v) => v !== null && typeof v === 'object' && !Array.isArray(v) && Object.keys(v).length > 0;
const isPair = (v) => {
  const ks = Object.keys(v);
  return ks.length > 0 && ks.every((k) => k === 'old' || k === 'new') && ks.some((k) => !isFull(v[k]));
};

// A change row's `changes` as one line per value that changed: {path: [setting, member, ...], old, new}, old or new absent when
// the value was not there before or after. The settings come in the order the server gives them.
export function settingLines(changes) {
  const out = [];
  const walk = (node, path, depth) => {
    if (depth === 0 || isPair(node)) {
      const line = { path };
      if ('old' in node) line.old = node.old;
      if ('new' in node) line.new = node.new;
      out.push(line);
      return;
    }
    for (const k of Object.keys(node)) walk(node[k], path.concat(k), depth - 1);
  };
  for (const k of Object.keys(changes || {})) walk(changes[k], [k], k in SETTING_DEPTH ? SETTING_DEPTH[k] : 0);
  return out;
}

const shown = (l, k) => (k in l ? cut(JSON.stringify(l[k])) : '(unset)');

export function settingText(l) {
  return l.path.join(' · ') + ': ' + shown(l, 'old') + ' → ' + shown(l, 'new');
}

export function createAudit({ api, root, inspectHref, onJob }) {
  const $ = (id) => root.querySelector('#' + id);
  const status = statusLine($('a-status'));
  const A = { job: '', query: {}, cursor: undefined, more: false, rows: [], drawn: 0, abort: null, gen: 0, opened: new Map() };
  // the settings changes of the same job: unfiltered (the form's filters are about task results), paged the same way
  const C = { job: '', cursor: undefined, more: false, rows: [], drawn: 0, abort: null, gen: 0 };
  const cstatus = statusLine($('c-status'));

  const fields = () => ({
    adapter: $('a-adapter').value, task: $('a-task').value, since: $('a-since').value, until: $('a-until').value,
    txn: $('a-txn').value, record: $('a-record').value, states: STATES.filter((s) => $('a-state-' + s).checked),
  });

  function setFields(f) {
    $('a-adapter').value = f.adapter || '';
    $('a-task').value = f.task || '';
    $('a-since').value = f.since || '';
    $('a-until').value = f.until || '';
    $('a-txn').value = f.txn || '';
    $('a-record').value = f.record || '';
    for (const s of STATES) $('a-state-' + s).checked = !f.states || f.states.includes(s);
  }

  async function loadJobs() {
    try {
      const ids = await api.listJobs();
      const list = $('a-jobs');
      list.textContent = '';
      for (const id of ids.slice(0, 500)) list.append(h('option', { value: id }));
    } catch (e) { /* the box still takes an id typed in */ }
  }

  function fail(e) {
    if (e && e.name === 'AbortError') return;
    status(e && e.status === 404 ? 'No such job, or you may not open it.' : (e && e.message) || String(e), true);
  }

  // Reads a page; `more` continues the current listing, otherwise it starts again from the oldest row.
  async function load(more) {
    if (!A.job) return;
    if (A.abort) A.abort.abort();
    const abort = A.abort = new AbortController(), gen = ++A.gen;
    status('Loading…');
    try {
      const r = await api.audit(A.job, Object.assign({}, A.query, { limit: PAGE, cursor: more ? A.cursor : undefined }), { signal: abort.signal });
      if (gen !== A.gen) return;
      if (!more) { A.rows = []; A.drawn = 0; A.opened.clear(); $('a-table').textContent = ''; }
      A.rows.push(...r.rows);
      A.more = r.more;
      A.cursor = r.cursor;
      render();
      status(A.rows.length + ' result' + (A.rows.length === 1 ? '' : 's') + (A.more ? ', more to load' : '') + ' · ' + fmtClock(Date.now()));
    } catch (e) { if (gen === A.gen) fail(e); }
  }

  // Reads a page of settings changes, as load does results. A gateway that keeps the manage route from this page's caller
  // answers 404 or 403; the section then says it is not available and the rest of the page is unaffected.
  async function loadChanges(more) {
    if (!A.job) return;
    if (C.abort) C.abort.abort();
    const abort = C.abort = new AbortController(), gen = ++C.gen;
    cstatus('Loading…');
    try {
      const r = await api.changes(A.job, { limit: PAGE, cursor: more ? C.cursor : undefined }, { signal: abort.signal });
      if (gen !== C.gen) return;
      if (!more) { C.rows = []; C.drawn = 0; $('c-table').textContent = ''; }
      C.rows.push(...r.rows);
      C.more = r.more;
      C.cursor = r.cursor;
      renderChanges();
      cstatus(C.rows.length + ' change' + (C.rows.length === 1 ? '' : 's') + (C.more ? ', more to load' : ''));
    } catch (e) {
      if (gen !== C.gen || (e && e.name === 'AbortError')) return;
      if (!more) { C.rows = []; C.drawn = 0; $('c-table').textContent = ''; $('c-more').hidden = true; $('c-empty').hidden = true; }
      cstatus(e && (e.status === 404 || e.status === 403) ? 'Settings changes are not available to this page.' : (e && e.message) || String(e), true);
    }
  }

  function toggleSetting(r, tr) {
    const btn = tr.querySelector('.openbtn'), next = tr.nextSibling;
    if (next && next.classList && next.classList.contains('changes')) { next.remove(); btn.setAttribute('aria-expanded', 'false'); return; }
    const ul = h('ul', { class: 'changelist mono' }, ...settingLines(r.changes).map((l) => h('li', { class: 'new' in l ? '' : 'gone' }, settingText(l))));
    tr.after(h('tr', { class: 'changes', 'data-txn': r.txn }, h('td', { colspan: 6 }, ul)));
    btn.setAttribute('aria-expanded', 'true');
  }

  function settingRowOf(r) {
    const when = new Date(r.timestamp * 1000);
    const tr = h('tr', { 'data-txn': r.txn },
      h('td', { class: 'when', 'data-ts': r.timestamp, title: when.toISOString() }, fmtDateTime(when)),
      h('td', { class: 'num mono' }, String(r.txn)),
      h('td', { class: r.actor ? '' : 'hint' }, r.actor || 'not named', ...(r.roles && r.roles.length ? [h('span', { class: 'hint' }, ' as ' + r.roles.join(', '))] : [])),
      h('td', { class: 'reason', title: r.reason || '' }, r.reason || ''),
      h('td', {}, Object.keys(r.changes || {}).join(', ')),
      h('td', {}, h('button', { type: 'button', class: 'openbtn', 'aria-expanded': 'false', title: 'The old and new values', onclick: () => toggleSetting(r, tr) }, 'Details')));
    return tr;
  }

  function renderChanges() {
    const table = $('c-table');
    $('c-empty').hidden = C.rows.length > 0;
    if (C.rows.length && !table.firstChild) {
      table.append(h('thead', {}, h('tr', {}, ...['When', 'Txn', 'Actor', 'Reason', 'Changed', ''].map((t, i) => h('th', { class: i === 1 ? 'num' : '' }, t)))), h('tbody'));
    }
    const body = table.querySelector('tbody');
    for (const r of C.rows.slice(C.drawn)) body.append(settingRowOf(r));
    C.drawn = C.rows.length;
    $('c-more').hidden = !C.more;
  }

  function start(job, f) {
    const { query, error } = auditQuery(f);
    if (error) { status(error, true); return; }
    A.job = job;
    A.query = query;
    $('a-job').value = job;
    setFields(f);
    if (onJob) onJob(job, f);
    const fresh = job !== C.job;
    C.job = job;
    load(false);
    if (fresh) loadChanges(false);
  }

  // A filter cell clicked in the table sets that field and reads again.
  function filterBy(key, value) {
    $('a-' + key).value = value;
    $('a-form').requestSubmit();
  }

  function pick(key, text, full, cls) {
    return h('td', { class: cls || '' }, h('button', { type: 'button', class: 'linkbtn', title: 'Only ' + key + ' ' + full, onclick: () => filterBy(key, full) }, text));
  }

  // the adapter, a filter as pick makes it, then the instance its claim gave (as the record view writes it)
  function adapterCell(r) {
    const td = pick('adapter', r.adapter, r.adapter);
    if (r.instance) td.append(' ', h('span', { class: 'hint', title: 'the instance the claim gave' }, '(' + r.instance + ')'));
    return td;
  }

  async function toggle(r, tr) {
    const key = r.seq;
    const open = A.opened.get(key);
    if (open) { open.row.remove(); A.opened.delete(key); tr.querySelector('.openbtn').setAttribute('aria-expanded', 'false'); return; }
    const cell = h('td', { colspan: 9 }, h('span', { class: 'hint' }, 'Loading…'));
    const row = h('tr', { class: 'changes', 'data-seq': key }, cell);
    tr.after(row);
    A.opened.set(key, { row });
    tr.querySelector('.openbtn').setAttribute('aria-expanded', 'true');
    try {
      await showChanges(r, cell);
    } catch (e) {
      cell.textContent = '';
      cell.append(h('span', { class: 'msg err' }, (e && e.message) || String(e)));
    }
  }

  // The records of the result's txn range, WRITES_PAGE at a time: a further page is read when the one in hand is shown out.
  async function showChanges(r, cell) {
    const ul = h('ul', { class: 'changelist mono' }), more = h('button', { type: 'button', class: 'linkbtn' }, 'Show more');
    const S = { items: [], shown: 0, pos: r.pos_before, complete: false };
    const fill = async () => {
      if (S.shown >= S.items.length && !S.complete) {
        const c = changesOf(await api.writes(A.job, { pos: S.pos, end: r.pos_after, limit: WRITES_PAGE }));
        S.items.push(...c.items);
        S.pos = c.pos;
        S.complete = c.complete;
      }
      for (const x of S.items.slice(S.shown, S.shown + WRITES_PAGE)) ul.append(h('li', { class: x.op === 'delete' ? 'gone' : '' }, changeText(x)));
      S.shown = Math.min(S.items.length, S.shown + WRITES_PAGE);
      more.hidden = S.complete && S.shown >= S.items.length;
    };
    more.addEventListener('click', () => fill().catch((e) => cell.append(h('span', { class: 'msg err' }, (e && e.message) || String(e)))));
    await fill();
    cell.textContent = '';
    if (!S.items.length) cell.append(h('span', { class: 'hint' }, 'The result logged no entries.'));
    cell.append(ul, more);
  }

  // A result's reason, which may be any JSON value of up to 64 KiB (a stack trace): a short one-line text as it is, wrapped
  // rather than cut; anything longer as its first line, which opens to the whole text in a scrollable block that takes the
  // keyboard focus to scroll
  function reasonCell(d) {
    if (d === undefined || d === null) return h('td', { class: 'reason' });
    const text = typeof d === 'string' ? d : JSON.stringify(d, null, 2);
    const first = typeof d === 'string' ? text.split('\n', 1)[0] : JSON.stringify(d);
    if (text.length <= 120 && !text.includes('\n')) return h('td', { class: 'reason' }, text);
    return h('td', { class: 'reason' }, h('details', {},
      h('summary', {}, first.length > 120 ? first.slice(0, 120) + '…' : first),
      h('pre', { class: 'json', tabindex: '0', 'aria-label': 'the whole reason' }, text)));
  }

  function rowOf(r) {
    const took = tookSeconds(r), when = new Date(r.timestamp * 1000);
    const tr = h('tr', { 'data-seq': r.seq },
      h('td', { class: 'when', 'data-ts': r.timestamp, title: when.toISOString() }, fmtDateTime(when)),
      adapterCell(r),
      pick('task', r.task.slice(-8), r.task, 'mono'),
      h('td', {}, r.from === r.state ? r.state : r.from + ' → ' + r.state),
      h('td', { class: 'num', title: 'times the task was handed out again before this result' }, String(r.retries)),
      h('td', { class: 'num', title: 'from the claim to this result' }, took === null ? '' : fmtDuration(took)),
      h('td', { class: 'mono' }, txnText(r)),
      reasonCell(r.details),
      h('td', {}));
    if (r.pos_after > r.pos_before) tr.lastChild.append(h('button', { type: 'button', class: 'openbtn', 'aria-expanded': 'false', title: 'What this result wrote', onclick: () => toggle(r, tr) }, 'Changes'));
    else tr.lastChild.append(h('span', { class: 'hint', title: 'It merged into existing data or changed only the task' }, 'no change'));
    return tr;
  }

  // Draws the rows not drawn yet, so a further page leaves the rows already opened as they are.
  function render() {
    const table = $('a-table');
    $('a-empty').hidden = A.rows.length > 0;
    if (A.rows.length && !table.firstChild) {
      table.append(h('thead', {}, h('tr', {}, ...['When', 'Adapter', 'Task', 'State', 'Tries', 'Took', 'Txns', 'Reason', ''].map((t, i) => h('th', { class: i === 4 || i === 5 ? 'num' : '' }, t)))), h('tbody'));
    }
    const body = table.querySelector('tbody');
    for (const r of A.rows.slice(A.drawn)) body.append(rowOf(r));
    A.drawn = A.rows.length;
    $('a-more').hidden = !A.more;
    $('a-inspect').href = inspectHref(A.job);
  }

  // The times shown follow the clock; the From and Until fields are read in it, and say so when it is UTC.
  const tagZone = () => document.querySelectorAll('.zonetag').forEach((e) => { e.textContent = getZone() === 'utc' ? ' (UTC)' : ''; });
  onZoneChange(() => {
    tagZone();
    for (const td of root.querySelectorAll('#a-table td.when, #c-table td.when')) td.textContent = fmtDateTime(Number(td.dataset.ts) * 1000);
  });
  tagZone();

  $('a-form').addEventListener('submit', (ev) => {
    ev.preventDefault();
    const job = $('a-job').value.trim();
    if (!job) { status('Pick a job first.', true); return; }
    start(job, fields());
  });
  $('a-clear').addEventListener('click', () => {
    setFields({});
    if ($('a-job').value.trim()) $('a-form').requestSubmit();
  });
  $('a-more').addEventListener('click', () => load(true));
  $('a-refresh').addEventListener('click', () => { load(false); loadChanges(false); });
  $('c-more').addEventListener('click', () => loadChanges(true));

  return { state: A, changes: C, start, loadJobs, stop() { A.gen++; C.gen++; if (A.abort) A.abort.abort(); if (C.abort) C.abort.abort(); } };
}
