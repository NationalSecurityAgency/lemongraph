import test from 'node:test';
import assert from 'node:assert/strict';
import { PANE_DEFAULT, PANE_MIN, STAGE_MIN, paneMax, clampPane, loadPanes, savePanes, keyWidth } from '../../ui/splitter.js';

const mem = () => { const m = new Map(); return { m, getItem: (k) => (m.has(k) ? m.get(k) : null), setItem: (k, v) => m.set(k, v), removeItem: (k) => m.delete(k) }; };

test('a pane keeps its minimum and leaves the graph its minimum', () => {
  assert.equal(clampPane(10, 340, 1400), PANE_MIN);
  assert.equal(clampPane(5000, 340, 1400), paneMax(1400, 340));
  assert.equal(1400 - paneMax(1400, 340) - 340 >= STAGE_MIN, true);
  assert.equal(clampPane(300.4, 340, 1400), 300);
  assert.equal(clampPane(NaN, 340, 1400), PANE_MIN);
  assert.equal(clampPane(Infinity, 340, 1400), paneMax(1400, 340));
  assert.equal(paneMax(300, 340), PANE_MIN);
});

test('widths round-trip through storage, and the defaults are stored as nothing', () => {
  const st = mem();
  assert.deepEqual(loadPanes(st), PANE_DEFAULT);
  assert.equal(savePanes(st, { left: 300, right: 400 }), true);
  assert.deepEqual(loadPanes(st), { left: 300, right: 400 });
  savePanes(st, { ...PANE_DEFAULT });
  assert.equal(st.m.size, 0);
  assert.equal(savePanes(null, { left: 300, right: 400 }), false);
});

test('damaged stored widths fall back to the defaults', () => {
  const st = mem();
  for (const bad of ['nope', '{"left":5,"right":"x"}', 'null', '{"left":300}']) {
    st.setItem('lg-ui-panes', bad);
    const got = loadPanes(st);
    assert.equal(got.left === 300 || got.left === PANE_DEFAULT.left, true);
    assert.equal(got.right, PANE_DEFAULT.right);
  }
  assert.deepEqual(loadPanes(null), PANE_DEFAULT);
  assert.equal(loadPanes({ getItem() { throw new Error('blocked'); } }).left, PANE_DEFAULT.left);
});

test('arrow keys move the divider, whichever side the pane is on', () => {
  assert.equal(keyWidth('ArrowRight', 280, 1, false), 296);
  assert.equal(keyWidth('ArrowLeft', 280, 1, false), 264);
  assert.equal(keyWidth('ArrowRight', 340, -1, false), 324);
  assert.equal(keyWidth('ArrowLeft', 340, -1, true), 404);
  assert.equal(keyWidth('Home', 340, -1, false), PANE_MIN);
  assert.equal(keyWidth('End', 340, -1, false), Infinity);
  assert.equal(keyWidth('a', 340, -1, false), null);
});
