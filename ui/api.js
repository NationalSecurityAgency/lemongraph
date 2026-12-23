// Thin client for the lg HTTP API. No DOM access; fetch is injected so tests can fake it.

export class ApiError extends Error {
  constructor(status, name, message) {
    super(message || name || ('HTTP ' + status));
    this.name = 'ApiError';
    this.status = status;
    this.code = name || '';
  }
}

// The page hash as a Map of name=value pairs: #job=ID, or #job=ID&record=7 where a page takes more. A pair whose
// value is not valid percent-encoding is left out.
export function hashParams(hash) {
  const out = new Map();
  for (const pair of String(hash || '').replace(/^#/, '').split('&')) {
    const i = pair.indexOf('=');
    if (i <= 0) continue;
    try { out.set(decodeURIComponent(pair.slice(0, i)), decodeURIComponent(pair.slice(i + 1))); } catch (e) { /* skipped */ }
  }
  return out;
}

export function jobFromHash(hash) {
  return hashParams(hash).get('job') || '';
}

// The inspect view's address for a job: #job=ID, with &txn=N for a view pinned at a txn, &node=ID or &edge=ID for the
// selected record and &view=record or &view=meta when the graph stage shows that instead of the graph. No job, no hash.
export function inspectHash(job, at, sel, view) {
  if (!job) return '';
  return '#job=' + encodeURIComponent(job) + (at == null ? '' : '&txn=' + at) + (sel ? '&' + sel.kind + '=' + sel.id : '') + (view && view !== 'graph' ? '&view=' + view : '');
}

// What the graph stage shows ('graph', 'record' or 'meta'): the view an address names, graph when it names none.
export function hashView(params) {
  const v = params.get('view');
  return v === 'record' || v === 'meta' ? v : 'graph';
}

// The record an address selects ({kind: 'node' | 'edge', id}), or null: the first of node and edge that holds a positive whole number.
export function hashSelection(params) {
  for (const kind of ['node', 'edge']) {
    const v = params.get(kind);
    if (v && /^[1-9][0-9]*$/.test(v) && Number.isSafeInteger(Number(v))) return { kind, id: Number(v) };
  }
  return null;
}

// user and role are passed through from the page's own query string, so the UI can be opened scoped
// (e.g. /inspect/?user=alice&role=ops) behind a gateway that supplies them. The API refuses a role without a user, so
// a role alone is not passed on.
export function scopeFromSearch(search) {
  const src = new URLSearchParams(search || '');
  const out = [];
  const user = src.get('user');
  if (!user) return out;
  out.push(['user', user]);
  for (const r of src.getAll('role')) out.push(['role', r]);
  return out;
}

// Names of the pages this server serves (the landing page's JSON), or null when that cannot be told: a gateway may
// hide the landing page, and then a link stays rather than vanishing.
export async function siteInterfaces(base, fetchImpl) {
  const doFetch = fetchImpl || ((...a) => fetch(...a));
  try {
    const r = await doFetch(base, { headers: { Accept: 'application/json' } });
    if (!r.ok) return null;
    const j = await r.json();
    return Array.isArray(j.interfaces) ? j.interfaces.map((i) => i.name) : null;
  } catch (e) { return null; }
}

// A gateway marks the UI read-only by adding `X-LG-UI-Read-Only: true` (or 1) to responses. This only hides the UI's
// controls; the gateway has to refuse the writes too.
export function isReadOnly(headers) {
  const v = headers && headers.get('x-lg-ui-read-only');
  return v !== null && v !== undefined && /^\s*(true|1)\s*$/i.test(v);
}

// onResponse(headers) is called for every answer, errors included, so the page can follow what the gateway says now.
export function makeApi({ base, fetchImpl, scope, onResponse }) {
  const doFetch = fetchImpl || ((...a) => fetch(...a));
  const fixed = scope || [];

  function url(path, query) {
    const parts = [];
    for (const [k, v] of fixed) parts.push(encodeURIComponent(k) + '=' + encodeURIComponent(v));
    for (const k of Object.keys(query || {})) {
      const v = query[k];
      if (v === undefined || v === null || v === '') continue;
      for (const x of Array.isArray(v) ? v : [v]) parts.push(encodeURIComponent(k) + '=' + encodeURIComponent(String(x)));
    }
    return base + path + (parts.length ? '?' + parts.join('&') : '');
  }

  async function request(method, path, query, opts, body) {
    let res;
    const init = { method, headers: { Accept: 'application/json' }, signal: opts && opts.signal, cache: 'no-store' };
    if (body !== undefined) { init.headers['Content-Type'] = 'application/json'; init.body = JSON.stringify(body); }
    try {
      res = await doFetch(url(path, query), init);
    } catch (e) {
      if (e && e.name === 'AbortError') throw e;
      throw new ApiError(0, 'NETWORK', 'cannot reach the server');
    }
    if (onResponse) onResponse(res.headers);
    if (opts && opts.onHeaders) opts.onHeaders(res.headers);
    let data = null;
    const text = await res.text();
    if (text) {
      try { data = JSON.parse(text); } catch (e) {
        // A streamed answer (a query, an export) can be cut off; anything else that is not JSON is a protocol error.
        throw new ApiError(res.status, 'BAD_JSON', 'the server sent an incomplete or invalid answer');
      }
    }
    if (!res.ok) throw new ApiError(res.status, data && data.error, data && data.message);
    return { status: res.status, headers: res.headers, data };
  }

  const get = (path, query, opts) => request('GET', path, query, opts);

  const job = (id) => 'lg/job/' + encodeURIComponent(id);
  const manage = (id) => 'lg/manage/job/' + encodeURIComponent(id);   // the middleware-only routes of a job
  return {
    url,
    async listJobs(opts) { return (await get('lg/job', {}, opts)).data; },
    async jobSummaries({ limit }, opts) {
      const r = await get('lg/job', { summary: 'true', limit }, opts);
      const [header, ...jobs] = r.data;   // the first element is the header: total, and more when the list was cut
      return { jobs, total: header.total };
    },
    async status(id, opts) { return (await get(job(id) + '/status', {}, opts)).data; },
    // wait: true holds the request on the server until there is news (or its limit); otherwise it answers at once (the
    // server's own default would hold it a few seconds), see docs/ADAPTERS.md; opts.onHeaders sees Retry-After.
    // stop: the graph as of that txn (a pos at or before it moves forward to it, a pos past it back to it); a request with a
    // stop is never held, so none sends wait.
    async delta(id, { pos, limit, wait, stop }, opts) {
      const q = stop ? { pos, limit, stop } : { pos, limit, wait: wait ? 'true' : 'false' };
      return (await get(job(id) + '/delta', q, opts)).data;
    },
    // the job meta object, as it is now
    async meta(id, opts) { return (await get(job(id) + '/meta', {}, opts)).data; },
    // stop: as of that txn (absent = now)
    // an adhoc query: the chains (every match, or the first limit), more when the limit cut them, and the error (code and
    // message) that ended the answer early, else null
    async query(id, { query, filter, limit, stop }, opts) {
      const r = await get(job(id) + '/query', { query, filter, limit, stop }, opts);
      const header = r.data[0], end = r.data[r.data.length - 1].end;   // a header record first, a trailer last
      const chains = r.data.slice(1, -1);
      return { chains, more: !!end.more, pos: header.pos, error: end.error ? { code: end.error, message: end.message } : null };
    },
    async tasks(id, { limit, state }, opts) {
      const r = await get(job(id) + '/tasks', { limit, state }, opts);
      const [header, ...tasks] = r.data;   // the first element is the header: more and cursor, when a page was cut
      return { tasks, more: !!header.more };
    },
    // query: limit, cursor, state, adapter and task (arrays repeat), after, before (seconds), txn, record; rows are oldest first
    async audit(id, query, opts) {
      const r = await get(job(id) + '/audit', query, opts);
      const [header, ...rows] = r.data;   // the first element is the header: more and cursor, when a page was cut
      return { rows, more: !!header.more, cursor: header.cursor };
    },
    // what the txns [pos, end) wrote, entry by entry (end 0 = the end): the raw answer, [{pos, more}, record, ...]; header.pos resumes a page cut at a txn boundary
    async writes(id, { pos, end, limit }, opts) { return (await get(job(id) + '/writes', { pos, end, limit }, opts)).data; },
    // the txns behind property values of a node or edge: paths are arrays [property, member, ..., last member or set entry]
    // (absent = every property of the record); record 0 is the job's own meta (paths start with "meta"); stop = as of that txn
    // (0 or absent = now). The answer has one target per path, and `created` for a node or edge.
    // sample: atoms listed per txn (default 8; 50000 lists them all)
    async provenance(id, { record, paths, stop, sample }, opts) {
      return (await get(job(id) + '/provenance', { record, path: paths && paths.map((p) => JSON.stringify(p)), stop, sample }, opts)).data;
    },
    async adapters(id, opts) { return (await get(job(id) + '/adapters', {}, opts)).data; },
    // who changed the job's settings: query limit, cursor, key, actor and actor_role (arrays repeat), after, before; rows are oldest first
    async changes(id, query, opts) {
      const r = await get(manage(id) + '/changes', query, opts);
      const [header, ...rows] = r.data;   // the first element is the header: more and cursor, when a page was cut
      return { rows, more: !!header.more, cursor: header.cursor };
    },
    async config(id, opts) { return (await get(manage(id) + '/config', {}, opts)).data; },
    async setConfig(id, patch, opts) { return (await request('POST', manage(id) + '/config', {}, opts, patch)).data; },
    async deleteJob(id, opts) { await request('DELETE', manage(id), {}, opts); },
    async usage(query, opts) { return (await get('lg/manage/usage', query, opts)).data; },
  };
}
