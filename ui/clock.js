// Which clock the pages show times in: the browser's own zone ('local') or UTC. The API's times are always UTC; this only
// changes how they are drawn. The choice is kept in storage (which may be blocked, so every access is guarded) and shared by
// the inspect, audit and admin pages.

const KEY = 'lg-ui-zone';

const ZONES = ['local', 'utc'];

export function loadZone(storage) {
  try { return storage && storage.getItem(KEY) === 'utc' ? 'utc' : 'local'; } catch (e) { return 'local'; }
}

export function saveZone(storage, zone) {
  try {
    if (!storage) return false;
    if (zone === 'local') storage.removeItem(KEY); else storage.setItem(KEY, zone);
    return true;
  } catch (e) { return false; }
}

export const nextZone = (zone) => (zone === 'utc' ? 'local' : 'utc');

export const zoneLabel = (zone) => (zone === 'utc' ? 'UTC' : 'local');

// The zone the formatters below use when not told one, and who to tell when it changes.
let current = 'local';
const listeners = [];

export const getZone = () => current;

export function setZone(zone) {
  zone = zone === 'utc' ? 'utc' : 'local';
  if (zone === current) return;
  current = zone;
  for (const f of listeners) f(zone);
}

export function onZoneChange(f) { listeners.push(f); }

const toDate = (t) => (t instanceof Date ? t : new Date(t));
const opts = (zone) => (zone === 'utc' ? { timeZone: 'UTC' } : {});
const tag = (zone) => (zone === 'utc' ? ' UTC' : '');

// A date and time, with " UTC" after it in UTC so it is never mistaken for local. `t` is a Date, epoch milliseconds or an
// ISO string; anything that is not a time comes back as it was given.
export function fmtDateTime(t, zone = current) {
  const d = toDate(t);
  return Number.isNaN(d.getTime()) ? String(t) : d.toLocaleString([], opts(zone)) + tag(zone);
}

// A time of day, the same way.
export function fmtClock(t, zone = current) {
  const d = toDate(t);
  return Number.isNaN(d.getTime()) ? String(t) : d.toLocaleTimeString([], opts(zone)) + tag(zone);
}

// A time of day for a chart's axis: hours and minutes, no zone tag (the tooltip carries it).
export function fmtAxis(t, zone = current) {
  return toDate(t).toLocaleTimeString([], { hour: '2-digit', minute: '2-digit', ...opts(zone) });
}

// The text of a datetime-local field ("2026-12-03T10:00", no zone) as epoch milliseconds in the zone shown; NaN when it is
// not a date and time.
export function parseWall(text, zone = current) {
  const s = String(text);
  return new Date(zone === 'utc' && !/(Z|[+-]\d\d:?\d\d)$/.test(s) ? s + 'Z' : s).getTime();
}

// The header button that switches the clock: it shows the zone in use, and a click saves the other one and tells the page
// (through onZoneChange). The stored choice is read now, before the page draws any time.
export function wireZoneButton(button, storage) {
  const show = (zone) => { button.textContent = 'Time: ' + zoneLabel(zone); };
  setZone(loadZone(storage));
  show(current);
  onZoneChange(show);
  button.addEventListener('click', () => {
    const zone = nextZone(current);
    saveZone(storage, zone);
    setZone(zone);
  });
}
