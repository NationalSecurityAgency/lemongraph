// lg audit view: the trail of results written into one job. A separate page from the inspect and admin views; it shares
// the modules but not the graph code. Paths are relative (this page is at ../audit/), and user/role in the page's own
// query string are passed on. The hash is #job=ID, optionally with adapter, task, txn or record to start filtered.

import { makeApi, scopeFromSearch, siteInterfaces, hashParams, jobFromHash } from './api.js';
import { $, BASE, storage, wireTheme } from './page.js';
import { wireZoneButton } from './clock.js';
import { createAudit, filtersFromHash, hashFor } from './audit.js';

wireZoneButton($('zone'), storage());
const api = makeApi({ base: BASE, scope: scopeFromSearch(location.search) });
const inspectHref = (id) => '../inspect/' + location.search + (id ? '#job=' + encodeURIComponent(id) : '');
const audit = createAudit({
  api, root: $('audit'), inspectHref,
  onJob: (job, f) => {
    const want = hashFor(job, f);
    if (location.hash !== want) history.replaceState(null, '', location.pathname + location.search + want);
  },
});
const applyTheme = wireTheme(() => {});

function route() {
  const id = jobFromHash(location.hash);
  if (id) audit.start(id, filtersFromHash(hashParams(location.hash)));
}

$('inspect-link').href = inspectHref('');
$('admin-link').href = '../admin/' + location.search;
siteInterfaces(BASE).then((names) => {
  if (!names) return;
  if (!names.includes('inspect')) { $('inspect-link').hidden = true; $('a-inspect').hidden = true; }
  if (!names.includes('admin')) $('admin-link').hidden = true;
});
applyTheme();
window.addEventListener('hashchange', route);
audit.loadJobs();
route();

// ?debug exposes internals for the browser smoke test (tests/ui/browser.mjs); it changes nothing else
if (new URLSearchParams(location.search).has('debug')) window.__lgui = { audit };
