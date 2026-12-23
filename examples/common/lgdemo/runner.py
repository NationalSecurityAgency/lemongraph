"""The adapter loop: claim, work (touching the task when the work is long), report.

A demo describes its adapters as a dict of name -> Adapter. An adapter function is fn(ctx, record, job): `ctx` is the
demo's own state (netdemo's world, fsdemo's store), `record` the last node of a claimed record, and `job` the Job below.
It returns ordinary lg ingest data ({"chains": [...], "nodes": [...]}), or raises Retry for a transient failure (the
task goes back to `retry` and is claimed again) or Fail for one that will not get better (the task ends in `error`)."""
import threading
import time


class Retry(Exception):
    pass


class Fail(Exception):
    pass


class Adapter:
    """flow: the flow settings ({"query": ...}); lease: the claim timeout in seconds; fn: the adapter function;
    workers: how many threads claim for it at once; config, meta: the job config and meta keys each task carries."""

    def __init__(self, flow, lease, fn, workers=1, config=(), meta=()):
        self.flow, self.lease, self.fn, self.workers = flow, lease, fn, workers
        self.config, self.meta = tuple(config), tuple(meta)


class Job:
    """What an adapter function gets besides its context and the record: the task header, and work(seconds), which
    stands for slow work and renews the task's lease while it runs, at a third of the lease. Real work that takes long
    calls keepalive() as it goes instead."""

    def __init__(self, lg, task, location, lease, scan_time):
        self.lg, self.task, self.location, self.lease, self.scan_time = lg, task, location, lease, scan_time
        self.config, self.meta = task.get("config", {}), task.get("meta", {})
        self.touches = 0
        self.last = time.monotonic()

    def keepalive(self):
        """Touch the task when a third of the lease has passed since the claim or the last touch."""
        now = time.monotonic()
        if now - self.last >= self.lease / 3:
            self.lg.touch(self.location)
            self.touches += 1
            self.last = now

    def work(self, seconds):
        end = time.monotonic() + seconds
        while True:
            self.keepalive()
            now = time.monotonic()
            if now >= end:
                return
            time.sleep(min(end - now, 0.05))


def merge(results):
    out = {"chains": [], "nodes": []}
    for r in results:
        for k in out:
            out[k] += r.get(k, [])
    return {k: v for k, v in out.items() if v}


def work_one(lg, ctx, adapters, name, scan_time=0.4, slow=0.0):
    """Claim one task for `name`, do it and report it; False when there was nothing to claim. `slow` holds every
    answer back that many seconds, so the graph can be watched growing."""
    a = adapters[name]
    claimed = lg.claim(name, timeout=a.lease, config=a.config, meta=a.meta)
    if claimed is None:
        return False
    task, records, location = claimed
    job = Job(lg, task, location, a.lease, scan_time)
    t0 = time.monotonic()
    try:
        body = merge(a.fn(ctx, rec[-1], job) for rec in records)
        if job.touches:
            body["details"] = "%d record%s in %.1fs on a %gs lease, touched %d time%s" % (
                len(records), "" if len(records) == 1 else "s", time.monotonic() - t0, a.lease, job.touches, "" if job.touches == 1 else "s")
        time.sleep(slow)
        lg.report(location, body)
    except Retry as e:
        lg.report(location, {"state": "retry", "details": str(e)})
    except Fail as e:
        lg.report(location, {"state": "error", "details": str(e)})
    return True


def drain(lg, ctx, adapters, name, scan_time=0.4, slow=0.0):
    """Work `name` until it has nothing to claim, with its number of workers. Returns the number of tasks done."""
    n = adapters[name].workers
    if n <= 1:
        done = 0
        while work_one(lg, ctx, adapters, name, scan_time, slow):
            done += 1
        return done
    counts, errors = [0] * n, []

    def worker(i):
        try:
            while work_one(lg, ctx, adapters, name, scan_time, slow):
                counts[i] += 1
        except Exception as e:   # re-raised below, in the caller's thread
            errors.append(e)

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(n)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    if errors:
        raise errors[0]
    return sum(counts)


def run_until_idle(lg, ctx, adapters, names=None, scan_time=0.4, slow=0.0):
    """Round-robin over the adapters until none finds anything to claim. Returns the number of tasks done."""
    names = names or list(adapters)
    done = 0
    while True:
        progressed = 0
        for name in names:
            progressed += drain(lg, ctx, adapters, name, scan_time, slow)
        done += progressed
        if not progressed:
            return done
