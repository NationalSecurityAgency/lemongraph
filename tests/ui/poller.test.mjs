import test from 'node:test';
import assert from 'node:assert/strict';

const listeners = [];
globalThis.document = { hidden: false, addEventListener: (type, fn) => { if (type === 'visibilitychange') listeners.push(fn); } };
const { Poller, askAgain } = await import('../../ui/poller.js');

const tick = () => new Promise((r) => setImmediate(r));

// A run that stays in flight until the test settles it.
function gate() {
  const runs = [];
  const run = (ctx, arg) => new Promise((resolve, reject) => { runs.push({ ctx, arg, resolve, reject }); });
  return { runs, run };
}

function make(opts = {}) {
  const g = gate();
  const errors = [];
  const p = new Poller({ run: g.run, ms: 1000, onError: (e, arg) => { errors.push([e, arg]); return opts.onError ? opts.onError(e) : undefined; }, ...opts });
  return { p, errors, ...g };
}

test('refresh does nothing until start, and again after stop', async () => {
  const { p, runs } = make();
  await p.refresh();
  assert.equal(runs.length, 0);
  p.start();
  p.refresh();
  assert.equal(runs.length, 1);
  p.stop();
  await p.refresh();
  assert.equal(runs.length, 1);
});

test('runs never overlap; a refresh asked for mid-flight runs once more afterwards', async (t) => {
  t.mock.timers.enable({ apis: ['setTimeout'] });
  const { p, runs } = make();
  p.start();
  const first = p.refresh();
  p.refresh();
  p.refresh();
  assert.equal(runs.length, 1, 'no second run while the first is in flight');
  runs[0].resolve();
  await first;
  assert.equal(runs.length, 2, 'the asks in between collapse into one more run');
  runs[1].resolve();
  await tick();
  assert.equal(runs.length, 2);
});

test('with queue off a refresh mid-flight is dropped', async (t) => {
  t.mock.timers.enable({ apis: ['setTimeout'] });
  const { p, runs } = make({ queue: false });
  p.start();
  const first = p.refresh();
  p.refresh();
  runs[0].resolve();
  await first;
  assert.equal(runs.length, 1);
});

test('the argument reaches run and onError', async () => {
  const { p, runs, errors } = make();
  p.start();
  const done = p.refresh('initial');
  assert.equal(runs[0].arg, 'initial');
  const boom = new Error('boom');
  runs[0].reject(boom);
  await done;
  assert.deepEqual(errors, [[boom, 'initial']]);
});

test('a run that finishes after stop, start or reload is stale and changes nothing', async (t) => {
  t.mock.timers.enable({ apis: ['setTimeout'] });
  for (const move of ['stop', 'start', 'reload']) {
    const { p, runs, errors } = make();
    p.start();
    p.failures = 2;
    const old = p.refresh();
    const ctx = runs[0].ctx;
    assert.equal(ctx.stale(), false);
    p[move]();
    assert.equal(ctx.stale(), true, move);
    assert.equal(ctx.signal.aborted, true, move);
    if (move === 'reload') runs[1].resolve();
    runs[0].reject(new Error('late'));
    await old;
    assert.deepEqual(errors, [], move + ': a stale failure is not reported');
    assert.equal(p.failures, move === 'stop' ? 2 : 0, move);
    p.stop();
  }
});

test('a stale success neither resets the failure count nor schedules', async (t) => {
  t.mock.timers.enable({ apis: ['setTimeout'] });
  const { p, runs } = make();
  p.start();
  p.failures = 3;
  const old = p.refresh();
  p.stop();
  runs[0].resolve();
  await old;
  assert.equal(p.failures, 3);
  assert.equal(p.timer, 0);
});

test('reload drops the run in flight and starts a fresh one at once', async (t) => {
  t.mock.timers.enable({ apis: ['setTimeout'] });
  const { p, runs } = make();
  p.start();
  p.refresh();
  const again = p.reload();
  assert.equal(runs.length, 2);
  assert.equal(runs[0].ctx.stale(), true);
  assert.equal(runs[1].ctx.stale(), false);
  assert.notEqual(runs[0].ctx.signal, runs[1].ctx.signal);
  runs[1].resolve();
  await again;
  assert.equal(p.busy, false);
});

test('an AbortError is not a failure; any other error is counted and reported', async (t) => {
  t.mock.timers.enable({ apis: ['setTimeout'] });
  const { p, runs, errors } = make();
  p.start();
  let done = p.refresh();
  runs[0].reject(Object.assign(new Error('aborted'), { name: 'AbortError' }));
  await done;
  assert.equal(p.failures, 0);
  assert.equal(errors.length, 0);
  done = p.refresh();
  runs[1].reject(new Error('down'));
  await done;
  assert.equal(p.failures, 1);
  assert.equal(errors.length, 1);
  assert.equal(p.busy, false, 'a failed run still frees the loop');
});

test('onError returning false leaves the failure uncounted', async (t) => {
  t.mock.timers.enable({ apis: ['setTimeout'] });
  const { p, runs } = make({ onError: () => false });
  p.start();
  const done = p.refresh();
  runs[0].reject(new Error('gone'));
  await done;
  assert.equal(p.failures, 0);
});

test('success schedules the next run after ms', async (t) => {
  t.mock.timers.enable({ apis: ['setTimeout'] });
  const { p, runs } = make({ ms: 5000 });
  p.start();
  const done = p.refresh();
  runs[0].resolve();
  await done;
  t.mock.timers.tick(4999);
  assert.equal(runs.length, 1);
  t.mock.timers.tick(1);
  assert.equal(runs.length, 2);
});

test('each failure doubles the wait up to four doublings, and never beyond a minute', async (t) => {
  t.mock.timers.enable({ apis: ['setTimeout'] });
  for (const [ms, waits] of [[1000, [2000, 4000, 8000, 16000, 16000]], [5000, [10000, 20000, 40000, 60000, 60000]]]) {
    const { p, runs } = make({ ms });
    p.start();
    p.refresh();
    for (const [n, wait] of waits.entries()) {
      runs[n].reject(new Error('down'));   // each timer-started run fails too, so the count keeps rising
      await tick();
      t.mock.timers.tick(wait - 1);
      assert.equal(runs.length, n + 1, `ms ${ms}: not before ${wait}`);
      t.mock.timers.tick(1);
      assert.equal(runs.length, n + 2, `ms ${ms}: at ${wait}`);
    }
    p.stop();
  }
});

test('a success after failures resets the backoff', async (t) => {
  t.mock.timers.enable({ apis: ['setTimeout'] });
  const { p, runs } = make({ ms: 1000 });
  p.start();
  let done = p.refresh();
  runs[0].reject(new Error('x'));
  await done;
  assert.equal(p.failures, 1);
  t.mock.timers.tick(2000);
  assert.equal(runs.length, 2);
  runs[1].resolve();
  await tick();
  assert.equal(p.failures, 0);
  t.mock.timers.tick(1000);
  assert.equal(runs.length, 3, 'back to the plain interval');
});

test('ms 0 never schedules; every() applies a new interval at once', async (t) => {
  t.mock.timers.enable({ apis: ['setTimeout'] });
  const { p, runs } = make({ ms: 0 });
  p.start();
  const done = p.refresh();
  runs[0].resolve();
  await done;
  t.mock.timers.tick(100000);
  assert.equal(runs.length, 1);
  p.every(2000);
  t.mock.timers.tick(2000);
  assert.equal(runs.length, 2);
  runs[1].resolve();
  await tick();
  p.every(0);
  t.mock.timers.tick(100000);
  assert.equal(runs.length, 2);
});

test('pause stops the timer, resume runs at once; stop clears the timer', async (t) => {
  t.mock.timers.enable({ apis: ['setTimeout'] });
  const { p, runs } = make();
  p.start();
  let done = p.refresh();
  runs[0].resolve();
  await done;
  p.pause();
  t.mock.timers.tick(10000);
  assert.equal(runs.length, 1);
  p.resume();
  assert.equal(runs.length, 2);
  runs[1].resolve();
  await tick();
  assert.notEqual(p.timer, 0);
  p.stop();
  assert.equal(p.timer, 0);
  t.mock.timers.tick(10000);
  assert.equal(runs.length, 2);
});

test('a hidden page skips the timer and keeps waiting; showing it refreshes at once', async (t) => {
  t.mock.timers.enable({ apis: ['setTimeout'] });
  const { p, runs } = make();
  p.start();
  const done = p.refresh();
  runs[0].resolve();
  await done;
  document.hidden = true;
  t.mock.timers.tick(1000);
  t.mock.timers.tick(1000);
  assert.equal(runs.length, 1, 'no run while hidden');
  assert.notEqual(p.timer, 0, 'still waiting');
  document.hidden = false;
  for (const fn of listeners) fn();
  assert.equal(runs.length, 2);
  runs[1].resolve();
  await tick();
  p.pause();
  for (const fn of listeners) fn();
  assert.equal(runs.length, 2, 'a paused poller stays paused');
  p.resume();
  p.stop();
});

test('a run that returns a number sets the wait before the next run; any other result uses ms', async (t) => {
  t.mock.timers.enable({ apis: ['setTimeout'] });
  const { p, runs } = make({ ms: 5000 });
  p.start();
  let done = p.refresh();
  runs[0].resolve(0);
  await done;
  t.mock.timers.tick(0);
  assert.equal(runs.length, 2, 'zero asks again at once');
  runs[1].resolve(1500);
  await tick();
  t.mock.timers.tick(1499);
  assert.equal(runs.length, 2);
  t.mock.timers.tick(1);
  assert.equal(runs.length, 3);
  runs[2].resolve();
  await tick();
  t.mock.timers.tick(4999);
  assert.equal(runs.length, 3, 'no number: back to ms');
  t.mock.timers.tick(1);
  assert.equal(runs.length, 4);
});

test('a failure ignores the number and backs off; ctx.auto tells timer runs from asked ones', async (t) => {
  t.mock.timers.enable({ apis: ['setTimeout'] });
  const { p, runs } = make({ ms: 1000 });
  p.start();
  p.refresh();
  assert.equal(runs[0].ctx.auto, false);
  runs[0].reject(new Error('down'));
  await tick();
  t.mock.timers.tick(1999);
  assert.equal(runs.length, 1);
  t.mock.timers.tick(1);
  assert.equal(runs.length, 2);
  assert.equal(runs[1].ctx.auto, true);
  runs[1].resolve(0);
  await tick();
  t.mock.timers.tick(0);
  assert.equal(runs.length, 3, 'success: the number applies again');
  p.stop();
});

test('a hidden page does not spin on a zero wait', async (t) => {
  t.mock.timers.enable({ apis: ['setTimeout'] });
  const { p, runs } = make({ ms: 5000 });
  p.start();
  const done = p.refresh();
  runs[0].resolve(0);
  await done;
  document.hidden = true;
  t.mock.timers.tick(0);
  assert.equal(runs.length, 1);
  t.mock.timers.tick(4999);
  assert.equal(runs.length, 1, 'rearmed at ms, not at zero');
  document.hidden = false;
  p.stop();
});

test('askAgain: re-ask at once after a full wait, honor Retry-After, slow down when not held, take data once a second', () => {
  const r = () => 0.5;
  assert.equal(askAgain({ ms: 15000, waited: true, empty: true, retryAfter: null }, r), 0);
  assert.equal(askAgain({ ms: 3000, waited: true, empty: true, retryAfter: null }, r), 0, 'a shorter wait is still a held one');
  assert.equal(askAgain({ ms: 2, waited: true, empty: true, retryAfter: null }, r), 1500, 'came back at once: not held');
  assert.equal(askAgain({ ms: 2, waited: false, empty: true, retryAfter: null }, r), 0, 'a manual run did not ask to be held');
  assert.equal(askAgain({ ms: 200, waited: true, empty: true, retryAfter: '3' }, r), 3500);
  assert.equal(askAgain({ ms: 200, waited: true, empty: true, retryAfter: 'soon' }, r), 1500, 'an unreadable header is ignored');
  assert.equal(askAgain({ ms: 200, waited: true, empty: true, retryAfter: '9999' }, r), 60500, 'capped');
  assert.equal(askAgain({ ms: 100, waited: true, empty: false, retryAfter: null }, r), 900);
  assert.equal(askAgain({ ms: 4000, waited: true, empty: false, retryAfter: null }, r), 0);
});
