// The inspector's time control: which transaction of a job the views show. Pure helpers; the control itself lives in
// inspect-app.js. A txn is an integer from 1 to the latest; `at` null means live: the views follow the latest, which is where
// the control rests at the end of its range.

// Most txns one wheel notch or arrow press moves, with shift held.
export const BIG_STEP = 10;

// `n` as a txn in 1..latest (rounded down, NaN and below 1 become 1).
export function clampTxn(n, latest) {
  const top = Math.max(1, latest | 0);
  if (!Number.isFinite(n)) return 1;
  return Math.min(top, Math.max(1, Math.floor(n)));
}

// What the number input holds, as a txn: a whole number from 1 to latest (clamped), or null for anything else (empty, a
// fraction, an exponent, text), which leaves the state as it was.
export function parseTxn(text, latest) {
  const s = String(text).trim();
  if (!/^[+]?\d+$/.test(s)) return null;
  return clampTxn(Number(s), latest);
}

// The txn `by` steps from `cur`, kept within 1..latest.
export const stepTxn = (cur, by, latest) => clampTxn(cur + by, latest);

// The step a wheel event asks for: deltaY above zero (down/away) goes back in time, below zero forward. One txn per notch,
// BIG_STEP with shift. 0 for no movement. A pixel-mode trackpad sends many small deltas, so the step follows only the sign.
export function wheelStep(ev) {
  const dy = ev.deltaY || 0;
  if (dy === 0) return 0;
  return (dy > 0 ? -1 : 1) * (ev.shiftKey ? BIG_STEP : 1);
}

// How often the wheel may step: the first event of a spin takes effect at once, and the ones that follow within this many
// milliseconds of it are eaten, so a trackpad's stream of events moves at a pace the graph can be watched at (10 steps a second).
export const WHEEL_GAP_MS = 100;

// A gate for the wheel: gate(now) is true for an event that may step (and starts the gap), false for one inside the gap.
export function wheelGate(gapMs = WHEEL_GAP_MS) {
  let last = -Infinity;
  return (now) => {
    if (now - last < gapMs) return false;
    last = now;
    return true;
  };
}

// The txn a "txn=" hash value names, or null when it is absent or not a positive whole number.
export function hashTxn(text) {
  if (text == null || !/^\d+$/.test(text)) return null;
  const n = Number(text);
  return n >= 1 && Number.isSafeInteger(n) ? n : null;
}

// The pin that asking for `at` makes: null (live) for the latest txn or beyond, else the txn itself, within 1..latest. Until
// the latest is known (below 1) a txn stands as asked.
export function pinFor(at, latest) {
  if (at == null || !(latest >= 1)) return at;
  const n = clampTxn(at, latest);
  return n >= latest ? null : n;
}

// What the label beside the control says: where the views are and, when known, when that was (`when`, already written out in
// the zone the page shows).
export function labelText(at, latest, whenText) {
  const when = whenText ? ' · ' + whenText : '';
  if (at == null) return 'live' + (latest ? ' (txn ' + latest + ')' : '') + when;
  return 'txn ' + at + ' of ' + latest + when + (at >= latest ? '' : ' (' + (latest - at) + ' behind)');
}
