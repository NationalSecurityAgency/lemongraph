// The one polling loop the pages share. `run(ctx, arg)` does one refresh and throws on failure; ctx.signal aborts its
// requests and ctx.stale() turns true once stop(), start() or reload() has moved on, so a late answer is dropped
// instead of drawn. Runs never overlap: a refresh asked for mid-flight runs once more afterwards (`queue`, the default)
// or is dropped (`queue: false`). Failures back off exponentially up to a minute; a hidden page skips its timer and
// refreshes when it is shown again. `onError(e, arg)` reports a failure and may return false to leave it uncounted.
// A run may return a number of milliseconds: the wait before the next run, in place of `ms` (a held long poll is its own
// pacing, see askAgain). ctx.auto is true when the timer started the run, false when refresh() or reload() did.
export class Poller {
  constructor({ run, ms, queue = true, onError = () => {} }) {
    Object.assign(this, { run, ms, queue, onError, running: false, paused: false, busy: false, dirty: false, failures: 0, gen: 0, abort: null, timer: 0, next: undefined });
    if (typeof document !== 'undefined') {
      document.addEventListener('visibilitychange', () => {
        if (this.running && !this.paused && !document.hidden && this.ms) { this.#clear(); this.refresh(); }
      });
    }
  }

  get signal() { return this.abort ? this.abort.signal : undefined; }
  get retrying() { return !!this.ms && !this.paused; }

  // Arms the loop and drops everything in flight; the caller then calls refresh() when it is ready for the first run.
  start() {
    this.#invalidate();
    this.abort = new AbortController();
    this.running = true;
    this.failures = 0;
    this.next = undefined;
  }

  stop() {
    if (!this.running) return;
    this.running = false;
    this.#invalidate();
  }

  // Run now. Returns the run's promise, or a resolved one when nothing started.
  refresh(arg) {
    if (!this.running) return Promise.resolve();
    if (this.busy) {
      if (this.queue) this.dirty = true;
      return Promise.resolve();
    }
    return this.#go(arg);
  }

  // Read again now, dropping a run in flight (its answer may predate a write the caller just made).
  reload(arg) {
    if (!this.running) return Promise.resolve();
    this.gen++;
    this.abort.abort();
    this.abort = new AbortController();
    this.busy = false;
    return this.refresh(arg);
  }

  // A new interval takes effect at once; 0 stops the timer.
  every(ms) { this.ms = ms; this.#arm(); }

  pause() { this.paused = true; this.#clear(); }

  resume() { this.paused = false; this.refresh(); }

  async #go(arg, auto = false) {
    this.busy = true;
    this.dirty = false;
    this.next = undefined;
    const gen = this.gen, stale = () => gen !== this.gen;
    try {
      const next = await this.run({ signal: this.abort.signal, stale, auto }, arg);
      if (!stale()) { this.failures = 0; if (typeof next === 'number') this.next = next; }
    } catch (e) {
      if (stale() || (e && e.name === 'AbortError')) return;
      if (this.onError(e, arg) !== false) this.failures++;
    } finally {
      if (!stale()) {
        this.busy = false;
        if (this.dirty) this.refresh(); else this.#arm();
      }
    }
  }

  #arm() {
    this.#clear();
    if (!this.running || this.paused || !this.ms) return;
    const backoff = Math.min(60000, this.ms * Math.pow(2, Math.min(this.failures, 4)));
    const delay = this.failures || this.next === undefined ? backoff : this.next;
    this.timer = setTimeout(() => {
      if (document.hidden) { this.next = undefined; this.#arm(); } else if (!this.busy) this.#go(undefined, true);
    }, delay);
  }

  #clear() { clearTimeout(this.timer); this.timer = 0; }

  #invalidate() {
    this.gen++;
    if (this.abort) this.abort.abort();
    this.#clear();
    this.busy = false;
    this.dirty = false;
  }
}

// How long to wait before asking again, after a request that may have been held on the server (a long poll). `ms` is
// how long the run took, `waited` whether it asked the server to hold, `empty` whether it brought nothing new, and
// `retryAfter` the Retry-After header (seconds) or null. An answer that came after a full wait needs no more pacing; a
// shed or shutting-down server says how long to leave it alone; an empty answer that came back at once was not held
// (waiting off, an old server, a gateway), so poll slowly instead of spinning. New data is taken at most once a second.
export function askAgain({ ms, waited, empty, retryAfter }, rand = Math.random) {
  const ra = retryAfter === null || retryAfter === undefined || retryAfter === '' ? NaN : Number(retryAfter);
  if (Number.isFinite(ra) && ra >= 0) return Math.min(60, ra) * 1000 + rand() * 1000;
  if (empty) return waited && ms < 1000 ? 1000 + rand() * 1000 : 0;
  return Math.max(0, 1000 - ms);
}
