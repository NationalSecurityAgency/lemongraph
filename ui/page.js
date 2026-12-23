// Setup the inspect, admin and audit pages share: the page's own element lookup, a guarded localStorage handle, the URL of
// the server root (every page lives one directory below it), and the light/dark button.

import { loadPref, savePref, effective, nextPref } from './theme.js';

export const $ = (id) => document.getElementById(id);
export const BASE = new URL('../', location.href).href;
export function storage() { try { return window.localStorage; } catch (e) { return null; } }

// Wires #theme. onApply(theme) runs with the effective 'light' or 'dark' after each change, including a system change while
// the preference is 'auto'. Returns the function that applies the current preference (call it once at start).
export function wireTheme(onApply) {
  const mql = window.matchMedia ? window.matchMedia('(prefers-color-scheme: dark)') : null;
  let pref = loadPref(storage());
  const apply = () => {
    if (pref === 'auto') document.documentElement.removeAttribute('data-theme');
    else document.documentElement.setAttribute('data-theme', pref);
    $('theme').textContent = 'Theme: ' + pref;
    onApply(effective(pref, mql && mql.matches));
  };
  $('theme').addEventListener('click', () => {
    pref = nextPref(pref);
    savePref(storage(), pref);
    apply();
  });
  if (mql && mql.addEventListener) mql.addEventListener('change', () => { if (pref === 'auto') apply(); });
  return apply;
}
