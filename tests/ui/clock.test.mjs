import test from 'node:test';
import assert from 'node:assert/strict';
import { loadZone, saveZone, nextZone, zoneLabel, fmtDateTime, fmtClock, fmtAxis, parseWall, getZone, setZone, onZoneChange } from '../../ui/clock.js';

const mem = () => { const m = new Map(); return { m, getItem: (k) => (m.has(k) ? m.get(k) : null), setItem: (k, v) => m.set(k, v), removeItem: (k) => m.delete(k) }; };

test('the zone is local unless UTC was chosen, and local is stored as nothing', () => {
  const st = mem();
  assert.equal(loadZone(st), 'local');
  assert.equal(saveZone(st, 'utc'), true);
  assert.equal(loadZone(st), 'utc');
  saveZone(st, 'local');
  assert.equal(st.m.size, 0);
  assert.equal(loadZone(null), 'local');
  assert.equal(saveZone(null, 'utc'), false);
  assert.equal(loadZone({ getItem() { throw new Error('blocked'); } }), 'local');
  assert.equal(saveZone({ setItem() { throw new Error('blocked'); } }, 'utc'), false);
});

test('the button cycles between the two and names the one in use', () => {
  assert.equal(nextZone('local'), 'utc');
  assert.equal(nextZone('utc'), 'local');
  assert.deepEqual(['local', 'utc'].map(zoneLabel), ['local', 'UTC']);
});

test('UTC times are written in UTC with the zone named; local ones are the browser\'s own', () => {
  const t = Date.UTC(2026, 11, 4, 23, 5, 9);
  assert.match(fmtDateTime(t, 'utc'), /23:05:09|11:05:09 PM/);
  assert.match(fmtDateTime(t, 'utc'), / UTC$/);
  assert.match(fmtClock(new Date(t), 'utc'), / UTC$/);
  assert.equal(fmtDateTime(t, 'local'), new Date(t).toLocaleString([]));
  assert.equal(fmtDateTime('2026-12-04T23:05:09Z', 'utc'), fmtDateTime(t, 'utc'), 'an ISO string is a time too');
  assert.doesNotMatch(fmtAxis(t, 'utc'), /UTC/);
  assert.equal(fmtDateTime('not a time', 'utc'), 'not a time');
});

test('a datetime-local text is read in the zone shown', () => {
  assert.equal(parseWall('2026-12-03T10:00', 'utc'), Date.UTC(2026, 11, 3, 10, 0));
  assert.equal(parseWall('2026-12-03T10:00', 'local'), new Date(2026, 11, 3, 10, 0).getTime());
  assert.equal(parseWall('2026-12-03T10:00:15Z', 'local'), Date.UTC(2026, 11, 3, 10, 0, 15), 'a text that names its own zone keeps it');
  assert.ok(Number.isNaN(parseWall('yesterday', 'utc')));
});

test('changing the zone tells the listeners once, and not when it did not change', () => {
  const seen = [];
  onZoneChange((z) => seen.push(z));
  setZone('utc'); setZone('utc'); setZone('local'); setZone('nonsense');
  assert.deepEqual(seen, ['utc', 'local']);
  assert.equal(getZone(), 'local');
});
