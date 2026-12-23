// Admin view: instance totals, host and process stats with short sparkline history, per-adapter throughput, and a
// top-like job table. Each poll is two requests: /lg/manage/usage and the job list with summaries (the newest JOB_CAP jobs);
// it keeps a bounded history in memory only.
import { LineChart } from './charts.js';
import { h } from './dom.js';
import { Poller } from './poller.js';
import { fmtAxis, fmtDateTime, fmtClock } from './clock.js';
import { statusLine, buildTiles, plotTile, wireLifecycle } from './panel.js';
import { Ring, sampleFromUsage, ringToSeries, adapterOrder, sum, isNil, fmtBytes, fmtAge, fmtNum, fmtCount, jobRow, sortRows, nextSort } from './stats.js';

const HISTORY = 240;       // samples kept per metric (20 minutes at 5 s)
const JOB_CAP = 200;       // jobs whose summary is fetched each poll (the last in ID order)
const ADAPTER_CARDS = 24;  // adapter charts drawn; the table lists every adapter

const pct = (v) => v.toFixed(v < 10 ? 1 : 0) + '%';

// label, value text, subtext, history key and axis format of each tile
const TILES = [
  { id: 'jobs', label: 'Jobs', key: 'jobs', fmt: fmtNum, value: (s) => fmtNum(s.jobs), sub: (s) => fmtNum(s.enabled) + ' enabled' },
  { id: 'bytes', label: 'Graph storage', key: 'bytes', fmt: fmtBytes, value: (s) => fmtBytes(s.bytes), sub: (s, u) => 'allocated by job files' + (u.storage.total_bytes ? ', ' + pct(100 * s.bytes / u.storage.total_bytes) + ' of the disk' : '') },
  { id: 'free', label: 'Disk free', key: 'free', fmt: fmtBytes, value: (s) => fmtBytes(s.free), sub: (s, u) => (u.storage.total_bytes ? 'of ' + fmtBytes(u.storage.total_bytes) : 'filesystem size unknown'), meter: (s, u) => (u.storage.total_bytes && s.free !== null ? 1 - s.free / u.storage.total_bytes : null) },
  { id: 'load', label: 'Load (1 min)', key: 'load1', fmt: (v) => v.toFixed(2), value: (s) => (s.load1 === null ? 'n/a' : s.load1.toFixed(2)), sub: (s, u) => (u.host.load ? '5 min ' + u.host.load[1].toFixed(2) + ', 15 min ' + u.host.load[2].toFixed(2) : 'not reported here') },
  { id: 'mem', label: 'Memory in use', key: 'memUsed', fmt: fmtBytes, value: (s) => fmtBytes(s.memUsed), sub: (s, u) => (u.host.mem_total ? 'of ' + fmtBytes(u.host.mem_total) + ', ' + fmtBytes(u.host.mem_available) + ' available' : 'not reported here'), meter: (s, u) => (u.host.mem_total && s.memUsed !== null ? s.memUsed / u.host.mem_total : null) },
  { id: 'rss', label: 'lgd memory (RSS)', key: 'rss', fmt: fmtBytes, value: (s) => fmtBytes(s.rss), sub: (s, u) => (u.process.processes ? fmtNum(u.process.processes) + ' process' + (u.process.processes === 1 ? '' : 'es') : 'not reported here') },
  { id: 'cpu', label: 'lgd CPU', key: 'cpu', fmt: pct, value: (s) => (s.cpu === null ? 'n/a' : pct(s.cpu)), sub: () => 'of one core, since last update' },
];

export function createAdmin({ api, root, onOpenJob, inspectHref }) {
  const $ = (id) => root.querySelector('#' + id);
  const tip = document.getElementById('tip');
  const A = {
    poller: new Poller({ run: update, ms: 5000, onError: (e) => status((e && e.message ? e.message : String(e)) + (A.poller.retrying ? ' Retrying…' : ''), true) }),
    window: 'minute', history: new Ring(HISTORY), prevCpu: null, usage: null, rows: new Map(), listed: 0,
    sort: { key: 'modified', dir: 'desc' }, filter: '', tiles: new Map(), cards: new Map(),
  };

  /* ------------------------------------------------------------ tiles */

  function renderTiles() {
    const u = A.usage;
    if (!u) return;
    const samples = A.history.toArray(), s = samples[samples.length - 1];
    for (const t of TILES) {
      const x = A.tiles.get(t.id);
      const v = s[t.key];
      x.value.textContent = isNil(v) ? 'n/a' : t.value(s);
      x.sub.textContent = t.sub(s, u);
      if (x.meter) { const m = t.meter(s, u); x.meter.style.width = m === null ? '0%' : Math.max(0, Math.min(100, m * 100)).toFixed(1) + '%'; }
      plotTile(x, t.label, samples, t.key);
    }
  }

  /* ------------------------------------------------------------ adapters */

  function renderAdapters() {
    const u = A.usage, box = $('adapter-charts'), ser = u.series;
    const names = adapterOrder(ser);
    const shown = names.slice(0, ADAPTER_CARDS);
    for (const [name, card] of A.cards) if (!shown.includes(name)) { card.el.remove(); A.cards.delete(name); }
    const unit = ser.window === 'hour' ? 'hour' : 'minute';
    for (const name of shown) {
      let card = A.cards.get(name);
      if (!card) {
        const canvas = h('canvas', { class: 'chart', role: 'img' });
        card = { canvas, totals: h('div', { class: 'card-sub' }), title: h('div', { class: 'card-title' }, name) };
        card.chart = new LineChart(canvas, { tip, yFormat: fmtCount, minMax: 2, xFormat: fmtAxis });
        card.el = h('div', { class: 'card' }, card.title, card.totals, canvas);
        A.cards.set(name, card);
      }
      box.append(card.el);   // appending an existing node moves it, which keeps the busiest first
      const pts = ringToSeries(ser, name);
      const claims = sum(pts, 'claims'), done = sum(pts, 'completions');
      card.totals.textContent = fmtNum(claims) + (claims === 1 ? ' claim, ' : ' claims, ') + fmtNum(done) + (done === 1 ? ' completion' : ' completions') + ' in the last ' + (unit === 'hour' ? '24 hours' : 'hour');
      card.canvas.setAttribute('aria-label', name + ': ' + claims + ' claims and ' + done + ' completions per ' + unit);
      card.chart.set({ times: pts.map((p) => p.t), series: [{ label: 'claims', values: pts.map((p) => p.claims), color: '--series-1' }, { label: 'completions', values: pts.map((p) => p.completions), color: '--series-2', dash: [7, 4] }], partialLast: true });
    }
    const legend = $('adapter-legend');
    legend.hidden = !names.length;
    const table = $('adapter-table');
    table.textContent = '';
    if (names.length) {
      table.append(h('thead', {}, h('tr', {}, h('th', {}, 'Adapter'), h('th', { class: 'num' }, 'Claims'), h('th', { class: 'num' }, 'Completions'))));
      const body = h('tbody');
      for (const n of names) {
        const a = u.adapters[n] || {};
        body.append(h('tr', {}, h('td', {}, n), h('td', { class: 'num' }, fmtNum(a.claims)), h('td', { class: 'num' }, fmtNum(a.completions))));
      }
      table.append(body);
    }
    $('adapter-empty').hidden = names.length > 0;
    const notes = [];
    if (names.length > shown.length) notes.push('Charts for the busiest ' + shown.length + ' of ' + names.length + ' adapters; the table lists all.');
    $('adapter-note').textContent = notes.join(' ');
  }

  /* ------------------------------------------------------------ jobs */

  const HEADS = [
    ['id', 'Job'], ['size', 'Size'], ['nodes', 'Nodes'], ['edges', 'Edges'], ['priority', 'Priority'], ['enabled', 'Enabled'],
    ['change', 'Change'], ['modified', 'Modified'],
  ];   // then a column of links to the inspect view

  function renderJobHead() {
    const tr = h('tr');
    for (const [key, label] of HEADS) {
      const on = A.sort.key === key;
      const th = h('th', { class: key === 'id' || key === 'enabled' ? '' : 'num', 'aria-sort': on ? (A.sort.dir === 'asc' ? 'ascending' : 'descending') : 'none' });
      th.append(h('button', { type: 'button', class: 'sortbtn', 'data-key': key, title: 'Sort by ' + label.toLowerCase(), onclick: () => { A.sort = nextSort(A.sort, key); renderJobs(); } }, label + (on ? (A.sort.dir === 'asc' ? ' ▲' : ' ▼') : '')));
      tr.append(th);
    }
    tr.append(h('th', {}, ''));
    $('job-table').tHead && $('job-table').tHead.remove();
    $('job-table').append(h('thead', {}, tr));
  }

  function renderJobs() {
    const now = Date.now();
    let rows = [...A.rows.values()];
    const f = A.filter.trim().toLowerCase();
    if (f) rows = rows.filter((r) => r.id.toLowerCase().includes(f));
    rows = sortRows(rows, A.sort.key, A.sort.dir);
    renderJobHead();
    const old = $('job-table').tBodies[0];
    if (old) old.remove();
    const body = h('tbody');
    for (const r of rows) {
      const hot = r.change !== null && r.change !== 0;
      const tr = h('tr', { class: 'jobrow' + (hot ? ' hot' : '') + (r.enabled ? '' : ' off'), 'data-job': r.id },
        h('td', { class: 'mono' }, h('a', { href: '#job=' + encodeURIComponent(r.id), onclick: (ev) => { ev.preventDefault(); onOpenJob(r.id); } }, r.id)),
        h('td', { class: 'num' }, fmtBytes(r.size)),
        h('td', { class: 'num' }, fmtNum(r.nodes)),
        h('td', { class: 'num' }, fmtNum(r.edges)),
        h('td', { class: 'num' }, String(r.priority)),
        h('td', {}, r.enabled ? 'yes' : 'no'),
        h('td', { class: 'num' }, r.change === null ? '' : (r.change > 0 ? '+' : '') + fmtNum(r.change)),
        h('td', { class: 'num', title: fmtDateTime(r.modified) }, fmtAge(now - r.modified)),
        h('td', {}, h('a', { class: 'inspect-link', href: inspectHref(r.id), title: "Inspect this job's graph" }, 'Inspect')));
      tr.addEventListener('click', (ev) => { if (ev.target.tagName !== 'A') onOpenJob(r.id); });
      body.append(tr);
    }
    $('job-table').append(body);
    const total = A.listed;
    let note = total + ' job' + (total === 1 ? '' : 's');
    if (total > A.rows.size) note += '; details for the newest ' + A.rows.size;
    if (f) note += '; ' + rows.length + ' match';
    $('job-note').textContent = note + '.';
    $('job-empty').hidden = rows.length > 0;
  }

  async function refreshJobs({ signal, stale }) {
    const { jobs, total } = await api.jobSummaries({ limit: JOB_CAP }, { signal });
    if (stale()) return;
    A.listed = total;
    const next = new Map();
    for (const info of jobs) next.set(info.job, jobRow(A.rows.get(info.job), info));
    A.rows = next;
    renderJobs();
  }

  /* ------------------------------------------------------------ polling */

  const statusEl = $('a-status');
  const status = statusLine(statusEl);

  async function update(ctx) {
    const u = await api.usage({ window: A.window }, { signal: ctx.signal });
    if (ctx.stale()) return;
    const t = Date.now(), s = sampleFromUsage(u, t, A.prevCpu);
    A.prevCpu = s.cpuRaw;
    A.history.push(s);
    A.usage = u;
    renderTiles();
    renderAdapters();
    await refreshJobs(ctx);
    if (ctx.stale()) return;
    status('Updated ' + fmtClock(Date.now()) + (A.poller.paused ? ' (paused)' : ''));
  }

  function setPaused(p) {
    $('a-pause').textContent = p ? 'Resume' : 'Pause';
    $('a-pause').setAttribute('aria-pressed', String(p));
    if (p) { A.poller.pause(); status(statusEl.textContent.replace(/ \(paused\)$/, '') + ' (paused)'); } else A.poller.resume();
  }

  function wire() {
    $('a-poll').addEventListener('change', () => A.poller.every(Number($('a-poll').value)));
    $('a-pause').addEventListener('click', () => setPaused(!A.poller.paused));
    $('a-now').addEventListener('click', () => A.poller.refresh());
    $('a-window').addEventListener('change', () => { A.window = $('a-window').value; A.poller.refresh(); });
    $('job-filter').addEventListener('input', (ev) => { A.filter = ev.target.value; renderJobs(); });
    wireLifecycle({ root, poller: A.poller, redraw });
  }

  function redraw() {
    for (const t of A.tiles.values()) t.chart.draw();
    for (const c of A.cards.values()) c.chart.draw();
  }

  A.tiles = buildTiles($('tiles'), 'tile-', TILES, tip);
  renderJobHead();
  wire();

  return {
    state: A,
    start() {
      if (A.poller.running) return;
      A.poller.start();
      status('Loading…');
      A.poller.refresh();
    },
    stop() {
      if (!A.poller.running) return;
      A.poller.stop();
      if (tip) tip.hidden = true;
    },
    refresh() { A.poller.refresh(); },
    redraw,
  };
}
