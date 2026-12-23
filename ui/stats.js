// Pure logic for the admin view: bounded history, series conversion, sorting, formatting. No DOM, no fetch.

export const isNil = (v) => v === null || v === undefined;

// Fixed-capacity history; the oldest sample is dropped when full.
export class Ring {
  constructor(cap) { this.cap = Math.max(1, cap | 0); this.buf = []; }
  push(v) { this.buf.push(v); if (this.buf.length > this.cap) this.buf.shift(); }
  toArray() { return this.buf.slice(); }
}

// CPU use of the lgd process tree, as a percentage of one core, from two usage samples {t (ms), cpu_us}. null when either
// is missing or the counter went backwards (a reaped child can make the total dip).
export function cpuPercent(prev, cur) {
  if (!prev || !cur || isNil(prev.cpu_us) || isNil(cur.cpu_us)) return null;
  const dt = cur.t - prev.t, dc = cur.cpu_us - prev.cpu_us;
  if (!(dt > 0) || dc < 0) return null;
  return (dc / 1000) / dt * 100;
}

// One usage response reduced to the numbers the history tracks. Platform gaps stay null.
export function sampleFromUsage(u, t, prevCpu) {
  const s = u.storage || {}, host = u.host || {}, p = u.process || {};
  const cur = { t, cpu_us: p.cpu_us === undefined ? null : p.cpu_us };
  return {
    t,
    cpuRaw: cur,
    jobs: s.jobs, enabled: s.enabled, bytes: s.bytes,
    free: s.free_bytes === undefined ? null : s.free_bytes,
    load1: host.load ? host.load[0] : null,
    memUsed: !isNil(host.mem_total) && !isNil(host.mem_available) ? host.mem_total - host.mem_available : null,
    rss: p.rss_bytes === undefined ? null : p.rss_bytes,
    cpu: cpuPercent(prevCpu, cur),
  };
}

// usage.series -> [{t (ms), claims, completions}] for one adapter, oldest first. The last bucket is still filling.
export function ringToSeries(series, adapter) {
  if (!series || !series.buckets) return [];
  const a = (series.adapters && series.adapters[adapter]) || {};
  const t0 = Date.parse(series.start), step = series.step_seconds * 1000;
  const out = [];
  for (let i = 0; i < series.buckets; i++) {
    out.push({ t: t0 + i * step, claims: (a.claims && a.claims[i]) || 0, completions: (a.completions && a.completions[i]) || 0 });
  }
  return out;
}

export function sum(a, key) { let n = 0; for (const x of a) n += x[key]; return n; }

// Adapter names ordered busiest first (claims + completions over the window), then by name.
export function adapterOrder(series) {
  const names = Object.keys((series && series.adapters) || {});
  const busy = (n) => { const a = series.adapters[n]; return (a.claims || []).reduce((x, y) => x + y, 0) + (a.completions || []).reduce((x, y) => x + y, 0); };
  return names.map((n) => [n, busy(n)]).sort((x, y) => y[1] - x[1] || (x[0] < y[0] ? -1 : x[0] > y[0] ? 1 : 0)).map((x) => x[0]);
}

// Round a maximum up to 1, 2, 5 times a power of ten, at least `min`, so integer counts get clean axis labels.
export function niceMax(v, min) {
  const lo = min === undefined ? 1 : min;
  if (!(v > lo)) return lo;
  const e = Math.pow(10, Math.floor(Math.log10(v)));
  for (const m of [1, 2, 5, 10]) if (v <= m * e) return m * e;
  return 10 * e;
}

export function fmtBytes(n) {
  if (isNil(n)) return 'n/a';
  const u = ['B', 'KiB', 'MiB', 'GiB', 'TiB', 'PiB'];
  let i = 0, v = n;
  while (v >= 1024 && i < u.length - 1) { v /= 1024; i++; }
  return (i ? v.toFixed(v >= 100 ? 0 : 1) : String(v)) + ' ' + u[i];
}

export function fmtAge(ms) {
  if (!(ms >= 0)) return '';
  const s = Math.floor(ms / 1000);
  if (s < 5) return 'now';
  if (s < 90) return s + ' s ago';
  const m = Math.floor(s / 60);
  if (m < 90) return m + ' min ago';
  const h = Math.floor(m / 60);
  if (h < 48) return h + ' h ago';
  return Math.floor(h / 24) + ' d ago';
}

// A span of seconds as the two biggest units that matter: "850 ms", "4.2 s", "3 min 5 s", "2 h 10 min". '' when unknown.
export function fmtDuration(sec) {
  if (!(sec >= 0)) return '';
  if (sec < 1) return Math.round(sec * 1000) + ' ms';
  if (sec < 10) return sec.toFixed(1) + ' s';
  const s = Math.round(sec);
  if (s < 60) return s + ' s';
  const m = Math.floor(s / 60);
  if (m < 60) return m + ' min' + (s % 60 ? ' ' + (s % 60) + ' s' : '');
  const hr = Math.floor(m / 60);
  if (hr < 48) return hr + ' h' + (m % 60 ? ' ' + (m % 60) + ' min' : '');
  return Math.floor(hr / 24) + ' d' + (hr % 24 ? ' ' + (hr % 24) + ' h' : '');
}

export function fmtNum(n) { return isNil(n) ? 'n/a' : Number(n).toLocaleString(); }

// A rate or average to one decimal place, without a trailing .0.
export function fmtCount(v) { return String(Math.round(v * 10) / 10); }

// Row for the job table from a /status answer and (optional) the job's config. `prev` is last poll's row; `change` is
// the nodes+edges added (negative: removed) since then, null on the first sight of a job.
export function jobRow(prev, info) {
  const objs = info.nodes + info.edges;
  return {
    id: info.job, size: info.size, nodes: info.nodes, edges: info.edges,
    modified: Date.parse(info.modified),
    priority: info.priority, enabled: info.enabled, objs,
    change: prev ? objs - prev.objs : null,
  };
}

// Stable sort of job rows; null/undefined always last whatever the direction.
export function sortRows(rows, key, dir) {
  const sign = dir === 'asc' ? 1 : -1;
  const val = (r) => { const v = r[key]; return typeof v === 'boolean' ? (v ? 1 : 0) : v; };
  return rows.map((r, i) => [r, i]).sort((a, b) => {
    const x = val(a[0]), y = val(b[0]);
    const nx = isNil(x) || Number.isNaN(x), ny = isNil(y) || Number.isNaN(y);
    if (nx || ny) return nx && ny ? a[1] - b[1] : nx ? 1 : -1;
    if (x < y) return -sign;
    if (x > y) return sign;
    return a[1] - b[1];
  }).map((p) => p[0]);
}

// Next sort state when a column header is clicked: same column flips direction, a new one starts descending
// (biggest or newest first), except the id which starts ascending.
export function nextSort(cur, key) {
  if (cur.key === key) return { key, dir: cur.dir === 'asc' ? 'desc' : 'asc' };
  return { key, dir: key === 'id' ? 'asc' : 'desc' };
}

export const TASK_STATES = ['active', 'retry', 'idle', 'void', 'error', 'done'];

// Count text for a capped listing: "1,000+" when the cap cut it off.
export function fmtCapped(n, more) { return fmtNum(n) + (more ? '+' : ''); }

// Per-state task lists ({state: {tasks, more}}) -> {counts: {state: {n, more}}, adapters: [...]}. Each adapter row has
// the count per state, `oldestActive` (the oldest state-change time of its active tasks, epoch seconds; null when it has
// none) and `maxRetries`. Busiest adapters (active + retry) first, then by name.
export function tallyTasks(lists) {
  const counts = {}, by = new Map();
  for (const st of TASK_STATES) {
    const l = lists[st] || { tasks: [], more: false };
    counts[st] = { n: l.tasks.length, more: !!l.more };
    for (const k of l.tasks) {
      let a = by.get(k.adapter);
      if (!a) {
        a = { adapter: k.adapter, oldestActive: null, maxRetries: 0 };
        for (const s of TASK_STATES) a[s] = 0;
        by.set(k.adapter, a);
      }
      a[st]++;
      if (k.retries > a.maxRetries) a.maxRetries = k.retries;
      if (st === 'active' && (a.oldestActive === null || k.timestamp < a.oldestActive)) a.oldestActive = k.timestamp;
    }
  }
  const load = (a) => a.active + a.retry;
  const adapters = [...by.values()].sort((x, y) => load(y) - load(x) || (x.adapter < y.adapter ? -1 : x.adapter > y.adapter ? 1 : 0));
  return { counts, adapters };
}
