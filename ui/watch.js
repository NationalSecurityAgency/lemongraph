// Admin view, single-job watcher: task counts by state with short history, a per-adapter breakdown, and the job's
// controls (pause/resume, priority, delete). Each poll is eight requests: status, config and the task headers of each
// state, capped at TASK_CAP so a huge job stays cheap. History is kept in memory only.
import { h } from './dom.js';
import { Poller } from './poller.js';
import { fmtClock } from './clock.js';
import { statusLine, buildTiles, plotTile, wireLifecycle } from './panel.js';
import { Ring, TASK_STATES, tallyTasks, fmtBytes, fmtAge, fmtNum, fmtCount, fmtCapped } from './stats.js';

const WATCH_HISTORY = 240;  // samples kept per metric
const TASK_CAP = 1000;      // task headers fetched per state each poll

// id (also the history key), label, axis format, value text and subtext of each tile
const TILES = [
  { id: 'active', label: 'Active', fmt: fmtCount, value: (s) => fmtCapped(s.active, s.more.active), sub: (s, now) => (s.oldestActive === null ? 'none claimed' : 'oldest claimed ' + fmtAge(now - s.oldestActive * 1000)) },
  { id: 'retry', label: 'Retry', fmt: fmtCount, value: (s) => fmtCapped(s.retry, s.more.retry), sub: () => 'waiting to be tried again' },
  { id: 'idle', label: 'Idle', fmt: fmtCount, value: (s) => fmtCapped(s.idle, s.more.idle), sub: () => 'parked, not handed out' },
  { id: 'void', label: 'Void', fmt: fmtCount, value: (s) => fmtCapped(s.void, s.more.void), sub: () => 'set aside' },
  { id: 'error', label: 'Error', fmt: fmtCount, value: (s) => fmtCapped(s.error, s.more.error), sub: () => 'gave up' },
  { id: 'done', label: 'Done', fmt: fmtCount, value: (s) => fmtCapped(s.done, s.more.done), sub: () => 'finished' },
  { id: 'nodes', label: 'Nodes', fmt: fmtNum, value: (s) => fmtNum(s.nodes), sub: (s, now) => 'modified ' + fmtAge(now - s.modified) },
  { id: 'edges', label: 'Edges', fmt: fmtNum, value: (s) => fmtNum(s.edges), sub: () => '' },
  { id: 'size', label: 'Graph storage', fmt: fmtBytes, value: (s) => fmtBytes(s.size), sub: () => 'allocated by the job file' },
];

// One poll reduced to the numbers the history tracks; `oldestActive` is the oldest claim over all adapters.
export function sampleFromJob(t, info, tally) {
  const s = { t, nodes: info.nodes, edges: info.edges, size: info.size, modified: Date.parse(info.modified), more: {}, oldestActive: null };
  for (const st of TASK_STATES) { s[st] = tally.counts[st].n; s.more[st] = tally.counts[st].more; }
  for (const a of tally.adapters) if (a.oldestActive !== null && (s.oldestActive === null || a.oldestActive < s.oldestActive)) s.oldestActive = a.oldestActive;
  return s;
}

export function createWatch({ api, root, inspectHref, onDeleted }) {
  const $ = (id) => root.querySelector('#' + id);
  const tip = document.getElementById('tip');
  const W = {
    job: '', poller: new Poller({ run: update, ms: 5000, onError: onPollError }),
    history: new Ring(WATCH_HISTORY), cfg: null, tiles: null, acting: false, readOnly: false,
  };

  // The controls work once the job's config is known, and never while the gateway says the UI is read-only.
  function setActions() {
    const off = !W.cfg || W.readOnly || W.acting;
    for (const b of root.querySelectorAll('.actions button')) b.disabled = off;
    $('w-prio').disabled = !W.cfg || W.readOnly;
  }

  const statusEl = $('w-status');
  const status = statusLine(statusEl);

  function renderTiles(tally) {
    const samples = W.history.toArray(), cur = samples[samples.length - 1], now = Date.now();
    for (const t of TILES) {
      const x = W.tiles.get(t.id);
      x.value.textContent = t.value(cur);
      x.sub.textContent = t.sub(cur, now);
      plotTile(x, t.label, samples, t.id);
    }
    const table = $('w-adapters');
    table.textContent = '';
    if (tally.adapters.length) {
      table.append(h('thead', {}, h('tr', {}, h('th', {}, 'Adapter'), ...TASK_STATES.map((s) => h('th', { class: 'num' }, s[0].toUpperCase() + s.slice(1))), h('th', { class: 'num' }, 'Oldest active'), h('th', { class: 'num' }, 'Most retries'))));
      const body = h('tbody');
      for (const a of tally.adapters) {
        body.append(h('tr', { 'data-adapter': a.adapter }, h('td', {}, a.adapter), ...TASK_STATES.map((s) => h('td', { class: 'num' }, fmtNum(a[s]))),
          h('td', { class: 'num' }, a.oldestActive === null ? '' : fmtAge(now - a.oldestActive * 1000)), h('td', { class: 'num' }, String(a.maxRetries))));
      }
      table.append(body);
    }
    $('w-empty').hidden = tally.adapters.length > 0;
    const capped = TASK_STATES.filter((s) => tally.counts[s].more);
    $('w-note').textContent = capped.length ? 'At most ' + fmtNum(TASK_CAP) + ' tasks are read per state (' + capped.join(', ') + ' hit that); the counts and the adapter rows are of the tasks read.' : '';
  }

  function renderConfig() {
    const c = W.cfg;
    const state = !c.enabled ? 'Disabled: adapters get no work from this job'
      : c.paused ? 'Enabled, but paused by its user: adapters get no work from this job' : 'Enabled';
    $('w-state').textContent = state + (W.readOnly ? ' (read-only)' : '');
    $('w-toggle').textContent = c.enabled ? 'Disable job' : 'Enable job';
    setActions();
    if (document.activeElement !== $('w-prio')) $('w-prio').value = String(c.priority);
  }

  async function update(ctx) {
    const { signal } = ctx, id = W.job;
    const [info, cfg, ...lists] = await Promise.all([api.status(id, { signal }), api.config(id, { signal }), ...TASK_STATES.map((st) => api.tasks(id, { limit: TASK_CAP, state: st }, { signal }))]);
    if (ctx.stale()) return;
    const tally = tallyTasks(Object.fromEntries(TASK_STATES.map((st, i) => [st, lists[i]])));
    W.cfg = { enabled: cfg.enabled !== false, paused: cfg.paused === true, priority: cfg.priority === undefined ? 100 : cfg.priority };
    W.history.push(sampleFromJob(Date.now(), info, tally));
    renderConfig();
    renderTiles(tally);
    status('Updated ' + fmtClock(Date.now()) + (W.poller.paused ? ' (updates paused)' : ''));
  }

  // A job deleted elsewhere is not a failure to retry: stop updating and say so.
  function onPollError(e) {
    if (e && e.status === 404) {
      setPaused(true);
      status('This job no longer exists.', true);
      return false;
    }
    status((e && e.message ? e.message : String(e)) + (W.poller.retrying ? ' Retrying…' : ''), true);
  }

  function setPaused(p) {
    $('w-pause').textContent = p ? 'Resume updates' : 'Pause updates';
    $('w-pause').setAttribute('aria-pressed', String(p));
    if (p) { W.poller.pause(); status(statusEl.textContent.replace(/ \(updates paused\)$/, '') + ' (updates paused)'); } else W.poller.resume();
  }

  // Run a write, then reload. The buttons stay off while it is in flight so a double click cannot send twice. `fn`
  // returns 'leave' when the page is about to move on (the job is gone), which skips the reload.
  async function act(what, fn) {
    if (W.acting || !W.poller.running || W.readOnly) return;
    W.acting = true;
    setActions();
    try {
      if (await fn() === 'leave') return;
      await W.poller.reload();   // a poll still in flight may have read before the write, so it is dropped
    } catch (e) {
      status(what + ' failed: ' + (e && e.message ? e.message : String(e)), true);
    } finally {
      W.acting = false;
      setActions();
    }
  }

  function wire() {
    $('w-poll').addEventListener('change', () => W.poller.every(Number($('w-poll').value)));
    $('w-pause').addEventListener('click', () => setPaused(!W.poller.paused));
    $('w-now').addEventListener('click', () => W.poller.refresh());
    $('w-toggle').addEventListener('click', () => {
      if (!W.cfg) return;
      const id = W.job, enable = !W.cfg.enabled;
      act(enable ? 'Enable' : 'Disable', () => api.setConfig(id, { enabled: enable }));
    });
    const setPriority = () => {
      const raw = $('w-prio').value.trim(), v = Number(raw);
      if (raw === '' || !Number.isInteger(v) || v < 0 || v > 255) { status('Priority is a whole number from 0 to 255.', true); return; }
      const id = W.job;
      act('Set priority', () => api.setConfig(id, { priority: v }));
    };
    $('w-setprio').addEventListener('click', setPriority);
    $('w-prio').addEventListener('keydown', (ev) => { if (ev.key === 'Enter') setPriority(); });
    $('w-delete').addEventListener('click', () => {
      const id = W.job;
      if (!window.confirm('Delete job ' + id + '? Its graph and tasks are removed, and this cannot be undone.')) return;
      act('Delete', async () => { await api.deleteJob(id); onDeleted(id); return 'leave'; });
    });
    wireLifecycle({ root, poller: W.poller, redraw });
  }

  function redraw() { for (const t of W.tiles.values()) t.chart.draw(); }

  W.tiles = buildTiles($('w-tiles'), 'wtile-', TILES, tip);
  wire();

  return {
    state: W,
    // Called with each answer's read-only flag; a change shows at once rather than at the next poll.
    setReadOnly(ro) {
      if (ro === W.readOnly) return;
      W.readOnly = ro;
      if (W.cfg) renderConfig(); else setActions();
    },
    start(id) {
      if (W.poller.running) this.stop();
      W.job = id;
      W.poller.start();
      W.poller.paused = false;
      W.cfg = null;
      W.history = new Ring(WATCH_HISTORY);
      W.poller.ms = Number($('w-poll').value);
      $('w-pause').textContent = 'Pause updates';
      $('w-pause').setAttribute('aria-pressed', 'false');
      $('w-job').textContent = id;
      $('w-inspect').href = inspectHref(id);
      $('w-state').textContent = '';
      setActions();
      status('Loading…');
      W.poller.refresh();
    },
    stop() {
      if (!W.poller.running) return;
      W.poller.stop();
      if (tip) tip.hidden = true;
    },
    refresh() { W.poller.refresh(); },
    redraw,
  };
}
