// lg admin view: instance activity, like top. A separate page from the inspect view; it shares the modules but not the
// graph code. Paths are relative (this page is at ../admin/), and user/role in the page's own query string are passed on.

import { makeApi, scopeFromSearch, siteInterfaces, jobFromHash, isReadOnly } from './api.js';
import { $, BASE, storage, wireTheme } from './page.js';
import { wireZoneButton, onZoneChange } from './clock.js';
import { createAdmin } from './admin.js';
import { createWatch } from './watch.js';

let watch;
const api = makeApi({ base: BASE, scope: scopeFromSearch(location.search), onResponse: (hd) => { if (watch) watch.setReadOnly(isReadOnly(hd)); } });
const inspectHref = (id) => '../inspect/' + location.search + '#job=' + encodeURIComponent(id);
const admin = createAdmin({ api, root: $('overview'), onOpenJob: (id) => { location.hash = '#job=' + encodeURIComponent(id); }, inspectHref });
watch = createWatch({ api, root: $('watch'), inspectHref, onDeleted: () => { location.hash = ''; } });
wireZoneButton($('zone'), storage());
onZoneChange(() => { admin.redraw(); watch.redraw(); });

const applyTheme = wireTheme(() => { admin.redraw(); watch.redraw(); });

// #job=ID shows the watcher for that job, anything else the overview
function route() {
  const id = jobFromHash(location.hash);
  $('overview').hidden = !!id;
  $('watch').hidden = !id;
  if (id) { admin.stop(); watch.start(id); } else { watch.stop(); admin.start(); }
}

$('jobs-link').href = '../inspect/' + location.search;
siteInterfaces(BASE).then((names) => { if (names && !names.includes('inspect')) $('jobs-link').hidden = true; });
applyTheme();
window.addEventListener('hashchange', route);
route();

// ?debug exposes internals for the browser smoke test (tests/ui/browser.mjs); it changes nothing else
if (new URLSearchParams(location.search).has('debug')) window.__lgui = { admin, watch };
