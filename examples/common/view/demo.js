// The demos' view page shell: a header, a history track of the job's results, and panels of LGQL queries that re-run as
// the job stood at the track's position. A demo's page supplies its panels and calls startDemo(); this module builds
// everything else. It runs on the demo's view server, which proxies lgd's /lg routes and its UI modules under /ui/, so
// the shell uses the inspector's own DOM builder, theme toggle and color computation.
import { h } from '../../ui/dom.js';
import { wireTheme } from '../../ui/page.js';
import { StickyHues } from '../../ui/colors.js';

export { h };
const $ = (id) => document.getElementById(id);

// ---- helpers for panel renderers

export const when = (iso) => (iso || '').replace('T', ' ').slice(0, 16);
export const count = (xs) => xs.reduce((m, x) => (m[x] = (m[x] || 0) + 1, m), {});
export function group(chains, key, item) {
  const out = {};
  for (const c of chains) { const k = key(c); (out[k] = out[k] || { first: c, items: [] }).items.push(item(c)); }
  return out;
}
export const span = (text, cls) => h('span', { class: cls }, text);
export const mono = (text) => span(text, 'mono');
export function table(head, rows, caption) {
  if (!rows.length) return span('nothing yet', 'none');
  const cell = (v) => (v instanceof Node ? v : String(v));
  return h('table', null, caption ? h('caption', { class: 'sr-only' }, caption) : null,
    h('thead', null, h('tr', null, ...head.map((x) => h('th', { scope: 'col' }, x)))),
    h('tbody', null, ...rows.map((r) => h('tr', null, ...r.map((v) => h('td', null, cell(v)))))));
}

export async function api(path) {
  const r = await fetch(path);
  if (!r.ok) throw new Error(path + ': HTTP ' + r.status);
  return r.json();
}
// The chains of an LGQL query over a job, as of transaction `stop` (0: now).
export const query = async (job, q, stop) =>
  (await api(`/lg/job/${job}/query?limit=5000&query=${encodeURIComponent(q)}` + (stop ? `&stop=${stop}` : ''))).slice(1, -1);   // less the header and the trailer

// ---- the shell

// Every result an adapter gave is one row of the job's audit trail, with the transactions it wrote (pos_before up to
// pos_after); the job as it stood after a result is a query with stop=pos_after-1. The job's creation is transaction 1.
// A result that wrote nothing (a retry, an error) is a hollow tick where it happened.
const T = { cfg: null, job: null, rows: [], cursor: null, latest: 1, pos: null, hidden: new Set(), playing: null, theme: 'light' };
const hues = new StickyHues();
let opts, bodies, pending = null, rendering = false, created;

const stopOf = (r) => (r.pos_after > r.pos_before ? r.pos_after : r.pos_before) - 1;
const at = () => T.pos ?? T.latest;
const allStops = () => [created, ...T.rows];
const stops = () => allStops().filter((r) => !T.hidden.has(r.adapter));
function colors() {
  const names = new Set(allStops().map((r) => r.adapter));
  hues.add(names);
  return hues.colors(names, T.theme);
}

async function loadAudit() {
  for (;;) {
    const page = await api(`/lg/job/${T.job}/audit?limit=1000` + (T.cursor ? `&cursor=${T.cursor}` : ''));
    for (const r of page.slice(1)) { T.rows.push(r); T.cursor = r.seq; }
    if (!page[0].more) break;
  }
  T.latest = Math.max(T.latest, (await api(`/lg/job/${T.job}/query?limit=1&query=${encodeURIComponent('meta()')}`))[0].pos - 1);
}

function drawTimeline() {
  const range = $('d-pos'), max = Math.max(T.latest, 1), now = at(), col = colors();
  range.max = max; range.value = now;
  const x = (p) => (max > 1 ? (p - 1) / (max - 1) * 100 : 0) + '%';
  const cur = stops().filter((r) => stopOf(r) <= now).pop();
  $('d-track').replaceChildren(...allStops().map((r) => {
    const wrote = r.pos_after > r.pos_before;
    const t = h('span', { class: 'tick' + (wrote ? '' : ' hollow') + (T.hidden.has(r.adapter) ? ' off' : '') + (r === cur ? ' at' : ''),
      title: `${r.adapter}: ${r.state}${r.retries ? ' (retry ' + r.retries + ')' : ''}${r.details ? ' – ' + r.details : ''}${wrote ? '' : ' (wrote nothing)'}` });
    t.style.left = x(stopOf(r)); t.style.background = col.get(r.adapter); t.style.borderColor = col.get(r.adapter);
    t.onclick = () => goTo(stopOf(r));
    return t;
  }));
  $('d-where').textContent = (T.pos === null ? 'live: ' : '') + `after transaction ${now} of ${max}` +
    (cur ? ` – ${cur.adapter} ${cur.state}${cur.details ? ': ' + cur.details : ''}` : '');
  $('d-live').setAttribute('aria-pressed', String(T.pos === null));
  $('d-inspect').href = `${T.cfg.lgd}/inspect/#job=${encodeURIComponent(T.job)}` + (T.pos === null ? '' : `&txn=${now}`);
  $('d-audit').href = `${T.cfg.lgd}/audit/#job=${encodeURIComponent(T.job)}`;
  // one toggle per adapter, kept across redraws so a focused one keeps its focus
  for (const a of col.keys()) {
    let l = [...$('d-legend').children].find((b) => b.dataset.adapter === a);
    if (!l) {
      l = h('button', { type: 'button', 'data-adapter': a, title: "Show or hide this adapter's results on the timeline" }, h('i'), a);
      l.onclick = () => { T.hidden.has(a) ? T.hidden.delete(a) : T.hidden.add(a); drawTimeline(); };
      $('d-legend').append(l);
    }
    l.firstChild.style.background = col.get(a);
    l.setAttribute('aria-pressed', String(!T.hidden.has(a)));
  }
}

function goTo(p, live = false) {
  T.pos = live ? null : Math.min(Math.max(1, p), T.latest);
  drawTimeline();
  clearTimeout(pending);
  pending = setTimeout(renderPanels, 80);
}

function step(dir) {
  const now = at(), ps = [...new Set(stops().map(stopOf))].sort((a, b) => a - b);
  const next = dir > 0 ? ps.find((p) => p > now) : ps.reverse().find((p) => p < now);
  if (next !== undefined) goTo(next);
}

function tasksPanel(body) {
  const now = at(), rows = T.rows.filter((r) => stopOf(r) <= now);
  const odd = rows.filter((r) => r.retries || r.state !== 'done' || r.details);
  const states = count(rows.map((r) => r.state));
  body.replaceChildren(span(rows.length ? Object.entries(states).map(([s, n]) => n + ' ' + s).join(', ') + ' ' : '', 'mono'),
    table(['adapter', 'state', 'retries', 'details'], odd.map((r) => [r.adapter, span(r.state, r.state === 'error' ? 'warn' : ''), r.retries, r.details || ''])));
}

async function renderPanels() {
  if (rendering) { pending = setTimeout(renderPanels, 80); return; }
  rendering = true;
  try {
    const stop = T.pos ?? 0, job = T.job;
    const ctx = opts.context ? await opts.context(job, stop) : {};
    for (const [i, p] of opts.panels.entries()) {
      if (p.update) await p.update(bodies[i], { job, stop, ctx });
      else bodies[i].replaceChildren(p.render(await query(job, p.query, stop), ctx));
    }
    tasksPanel(bodies[bodies.length - 1]);
  } catch (e) {
    status(String(e), true);
  } finally {
    rendering = false;
  }
}

function play() {
  if (T.playing) { clearInterval(T.playing); T.playing = null; $('d-play').textContent = '▶ play'; return; }
  $('d-play').textContent = '❚❚ pause';
  if (T.pos === null || T.pos >= T.latest) goTo(1);
  T.playing = setInterval(() => {
    const before = at();
    step(1);
    if (at() === before) { clearInterval(T.playing); T.playing = null; $('d-play').textContent = '▶ play'; goTo(0, true); }
  }, 350);
}

// The live region says only what changed state (working, idle, an error), not every poll.
function status(text, err) {
  const s = $('d-status');
  if (s.textContent !== text) s.textContent = text;
  s.classList.toggle('err', !!err);
}

function panel(p) {
  const body = h('div');
  $('d-panels').append(h('section', { class: 'dpanel' + (p.wide ? ' wide' : ''), 'aria-label': p.title },
    h('h2', null, p.title), h('p', null, p.note), p.query ? h('code', { class: 'q' }, p.query) : null, body));
  return body;
}

function selectJob(job) {
  if (job === T.job) return;
  if (T.playing) play();
  Object.assign(T, { job, rows: [], cursor: null, latest: 1, pos: null });
  for (const b of bodies) b.replaceChildren();
}

function jobPicker(jobs) {
  const sel = $('d-job');
  const have = [...sel.options].map((o) => o.value).join('\n'), want = jobs.map((j) => j.job).join('\n');
  if (have !== want) sel.replaceChildren(...jobs.map((j) => h('option', { value: j.job }, j.label)));
  sel.value = T.job;
}

// opts: { title, panels: [{ title, note, query, render(chains, ctx) } | { title, note, query?, update(body, {job, stop, ctx}) }],
//   context(job, stop) (optional: what every renderer gets as ctx), tasksNote, created (what transaction 1 was) }.
// The view server's /view/config says which lgd, and which job (`job`) or jobs (`jobs`: [{job, label}], with a picker).
export async function startDemo(o) {
  opts = o;
  created = { adapter: 'created', state: 'done', details: o.created || 'the job', pos_before: 1, pos_after: 2, seq: 0 };
  document.title = o.title;
  document.body.append(
    h('header', { class: 'bar' },
      h('h1', null, o.title),
      h('span', { id: 'd-label' }, 'waiting for the job…'),
      h('span', { class: 'field', id: 'd-jobfield', hidden: '' }, h('label', { for: 'd-job' }, o.jobLabel || 'Job'), h('select', { id: 'd-job' })),
      // not draggable: Chrome can turn a click on a draggable link into a link drag that swallows the click
      h('a', { id: 'd-inspect', draggable: 'false', hidden: '' }, 'open the graph in the inspector'),
      h('a', { id: 'd-audit', draggable: 'false', hidden: '' }, 'who wrote what (audit)'),
      h('span', { id: 'd-status', role: 'status' }),
      h('span', { id: 'd-updated' }),
      h('button', { type: 'button', id: 'theme', class: 'theme', title: 'Color scheme: follow system, light, dark' }, 'Theme: auto')),
    h('div', { id: 'd-timeline', hidden: '' },
      h('div', { id: 'd-controls' },
        h('button', { id: 'd-play', type: 'button', title: 'Replay the run, one result at a time' }, '▶ play'),
        h('button', { id: 'd-live', type: 'button', 'aria-pressed': 'true', title: 'Follow new data as it arrives' }, 'live'),
        h('span', { id: 'd-where' })),
      h('div', { id: 'd-track', 'aria-hidden': 'true' }),
      h('input', { id: 'd-pos', type: 'range', min: '1', max: '1', value: '1',
        'aria-label': 'Job history: the transaction the panels show the job after (arrow keys step between results)' }),
      h('div', { id: 'd-legend' })),
    h('main', { id: 'd-panels' }));
  wireTheme((theme) => { T.theme = theme; if (T.job) drawTimeline(); })();
  bodies = [...o.panels.map(panel), panel({ title: 'Tasks that needed a second look', query: 'GET /lg/job/{job}/audit', note: o.tasksNote || '' })];

  for (;;) {
    T.cfg = await api('/view/config');
    if (T.cfg.job || (T.cfg.jobs && T.cfg.jobs.length)) break;
    await new Promise((r) => setTimeout(r, 500));
  }
  selectJob(T.cfg.job || T.cfg.jobs[0].job);
  $('d-label').textContent = T.cfg.label || '';
  for (const id of ['d-inspect', 'd-audit']) $(id).hidden = false;
  $('d-timeline').hidden = false;
  $('d-job').addEventListener('change', (e) => { selectJob(e.target.value); refresh(); });
  $('d-pos').addEventListener('input', (e) => { if (T.playing) play(); goTo(Number(e.target.value), Number(e.target.value) >= T.latest); });
  $('d-pos').addEventListener('keydown', (e) => {
    if (['ArrowLeft', 'ArrowRight', 'ArrowUp', 'ArrowDown'].includes(e.key)) { e.preventDefault(); step(e.key === 'ArrowRight' || e.key === 'ArrowUp' ? 1 : -1); }
  });
  $('d-live').onclick = () => goTo(0, true);
  $('d-play').onclick = play;

  let busy = false;
  async function refresh() {
    try {
      if (T.cfg.jobs) {
        T.cfg = await api('/view/config');
        $('d-jobfield').hidden = false;
        jobPicker(T.cfg.jobs);
      }
      const job = T.job, before = T.latest;
      await loadAudit();
      if (job !== T.job) return;
      const working = (await api(`/lg/job/${T.job}/tasks?limit=1000&state=active&state=retry`)).length > 1;
      drawTimeline();
      if (T.pos === null && (T.latest !== before || !bodies[0].childNodes.length)) await renderPanels();
      status(working ? 'adapters working…' : 'idle');
      $('d-updated').textContent = 'updated ' + new Date().toLocaleTimeString();
    } catch (e) {
      status(String(e), true);
    }
  }
  for (;;) {
    if (!busy) { busy = true; await refresh(); busy = false; }
    await new Promise((r) => setTimeout(r, 2000));
  }
}
