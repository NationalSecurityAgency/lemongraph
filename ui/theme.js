// Light/dark preference. 'auto' follows prefers-color-scheme. Storage may be blocked (private mode, cookies
// off), so every access is guarded and the choice then lasts for the page only.

const KEY = 'lg-ui-theme';

export function loadPref(storage) {
  try {
    const v = storage && storage.getItem(KEY);
    return v === 'light' || v === 'dark' ? v : 'auto';
  } catch (e) { return 'auto'; }
}

export function savePref(storage, pref) {
  try {
    if (!storage) return false;
    if (pref === 'auto') storage.removeItem(KEY); else storage.setItem(KEY, pref);
    return true;
  } catch (e) { return false; }
}

export function effective(pref, prefersDark) {
  return pref === 'light' || pref === 'dark' ? pref : (prefersDark ? 'dark' : 'light');
}

export function nextPref(pref) {
  return pref === 'auto' ? 'light' : pref === 'light' ? 'dark' : 'auto';
}
