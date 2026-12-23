import test from 'node:test';
import assert from 'node:assert/strict';
import { BIG_STEP, WHEEL_GAP_MS, clampTxn, parseTxn, stepTxn, wheelStep, wheelGate, hashTxn, pinFor, labelText } from '../../ui/timebar.js';

test('a txn is kept within 1 and the latest', () => {
  assert.equal(clampTxn(5, 9), 5);
  assert.equal(clampTxn(0, 9), 1);
  assert.equal(clampTxn(-4, 9), 1);
  assert.equal(clampTxn(12, 9), 9);
  assert.equal(clampTxn(3.9, 9), 3);
  assert.equal(clampTxn(NaN, 9), 1);
  assert.equal(clampTxn(Infinity, 9), 1);
  assert.equal(clampTxn(4, 0), 1);
});

test('the number input takes whole numbers, clamped, and nothing else', () => {
  assert.equal(parseTxn('7', 9), 7);
  assert.equal(parseTxn(' 7 ', 9), 7);
  assert.equal(parseTxn('+7', 9), 7);
  assert.equal(parseTxn('0', 9), 1);
  assert.equal(parseTxn('99', 9), 9);
  for (const bad of ['', '  ', 'x', '1.5', '1e2', '-3', '0x10', '1 2', '٣']) assert.equal(parseTxn(bad, 9), null, JSON.stringify(bad));
});

test('stepping moves by the given amount and stops at either end', () => {
  assert.equal(stepTxn(5, 1, 9), 6);
  assert.equal(stepTxn(5, -1, 9), 4);
  assert.equal(stepTxn(1, -1, 9), 1);
  assert.equal(stepTxn(9, 1, 9), 9);
  assert.equal(stepTxn(5, BIG_STEP, 9), 9);
  assert.equal(stepTxn(5, -BIG_STEP, 9), 1);
});

test('the wheel goes forward up and back down, one txn a notch and BIG_STEP with shift', () => {
  assert.equal(wheelStep({ deltaY: -100 }), 1);
  assert.equal(wheelStep({ deltaY: 100 }), -1);
  assert.equal(wheelStep({ deltaY: -3 }), 1);
  assert.equal(wheelStep({ deltaY: -100, shiftKey: true }), BIG_STEP);
  assert.equal(wheelStep({ deltaY: 100, shiftKey: true }), -BIG_STEP);
  assert.equal(wheelStep({ deltaY: 0 }), 0);
  assert.equal(wheelStep({}), 0);
});

test('the wheel steps on its first event and eats the ones inside the gap after it', () => {
  const gate = wheelGate();
  assert.equal(WHEEL_GAP_MS, 100);
  assert.equal(gate(1000), true);
  assert.equal(gate(1001), false);
  assert.equal(gate(1099), false);
  assert.equal(gate(1100), true);
  assert.equal(gate(1150), false);
  assert.equal(gate(5000), true);
  assert.equal(wheelGate(50)(0), true);
});

test('a txn in the address is a positive whole number or nothing', () => {
  assert.equal(hashTxn('12'), 12);
  assert.equal(hashTxn('1'), 1);
  for (const bad of [null, undefined, '', '0', '-1', '1.5', 'x', '99999999999999999999']) assert.equal(hashTxn(bad), null, String(bad));
});

test('asking for the latest txn or beyond is live, anything earlier is a pin within the range', () => {
  assert.equal(pinFor(null, 9), null);
  assert.equal(pinFor(9, 9), null);
  assert.equal(pinFor(99, 9), null);
  assert.equal(pinFor(4, 9), 4);
  assert.equal(pinFor(0, 9), 1);
  assert.equal(pinFor(4, 0), 4, 'until the latest is known a txn stands as asked');
});

test('the label says where the views are and when that was', () => {
  assert.equal(labelText(null, 0, ''), 'live');
  assert.equal(labelText(null, 9, ''), 'live (txn 9)');
  assert.equal(labelText(null, 9, '2026-12-04 10:11:12 UTC'), 'live (txn 9) · 2026-12-04 10:11:12 UTC');
  assert.equal(labelText(4, 9, '12/4/2026, 10:11:12 AM'), 'txn 4 of 9 · 12/4/2026, 10:11:12 AM (5 behind)');
  assert.equal(labelText(9, 9, ''), 'txn 9 of 9');
});
