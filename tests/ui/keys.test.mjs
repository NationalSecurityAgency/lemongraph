import test from 'node:test';
import assert from 'node:assert/strict';
import { SHORTCUTS, editable, historyStep, loadHistoryKeys, saveHistoryKeys } from '../../ui/keys.js';
import { BIG_STEP } from '../../ui/timebar.js';

const el = (tagName, extra) => ({ tagName, ...extra });
const ev = (key, extra) => ({ key, target: el('BODY'), ctrlKey: false, altKey: false, metaKey: false, defaultPrevented: false, ...extra });
const mem = () => { const m = new Map(); return { getItem: (k) => (m.has(k) ? m.get(k) : null), setItem: (k, v) => m.set(k, String(v)), removeItem: (k) => m.delete(k), m }; };

test('brackets step one transaction, braces (Shift) ten', () => {
  assert.deepEqual(['[', ']', '{', '}'].map((k) => historyStep(ev(k))), [-1, 1, -BIG_STEP, BIG_STEP]);
  assert.equal(historyStep(ev('a')), 0);
  assert.equal(historyStep(ev('ArrowLeft')), 0);
});

test('history keys stand down for fields, combinations and handled events', () => {
  for (const t of [el('INPUT', { type: 'text' }), el('INPUT', { type: 'search' }), el('INPUT', { type: 'number' }), el('INPUT', {}), el('TEXTAREA'), el('SELECT'), el('DIV', { isContentEditable: true })]) {
    assert.equal(historyStep(ev(']', { target: t })), 0, JSON.stringify(t));
  }
  for (const t of [el('INPUT', { type: 'checkbox' }), el('INPUT', { type: 'range' }), el('BUTTON'), el('CANVAS'), null]) {
    assert.equal(historyStep(ev(']', { target: t })), 1, JSON.stringify(t));
  }
  assert.equal(historyStep(ev(']', { ctrlKey: true })), 0);
  assert.equal(historyStep(ev(']', { metaKey: true })), 0);
  assert.equal(historyStep(ev(']', { altKey: true })), 0);
  assert.equal(historyStep(ev(']', { ctrlKey: true, altKey: true })), 1);   // AltGr on a layout that types brackets with it
  assert.equal(historyStep(ev(']', { defaultPrevented: true })), 0);
  assert.equal(editable(undefined), false);
});

test('the switch is on by default, remembered off, and survives blocked storage', () => {
  const s = mem();
  assert.equal(loadHistoryKeys(s), true);
  assert.equal(saveHistoryKeys(s, false), true);
  assert.equal(loadHistoryKeys(s), false);
  saveHistoryKeys(s, true);
  assert.equal(s.m.size, 0);
  const blocked = { getItem() { throw new Error('blocked'); }, setItem() { throw new Error('blocked'); }, removeItem() { throw new Error('blocked'); } };
  assert.equal(loadHistoryKeys(blocked), true);
  assert.equal(saveHistoryKeys(blocked, false), false);
  assert.equal(saveHistoryKeys(null, false), false);
});

test('every shortcut is listed with what it does and where', () => {
  assert.ok(SHORTCUTS.length >= 6);
  for (const row of SHORTCUTS) assert.ok(row.length === 3 && row.every((x) => typeof x === 'string' && x));
});
