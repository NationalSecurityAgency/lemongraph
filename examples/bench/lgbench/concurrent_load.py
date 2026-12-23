"""Several clients at once. lgd forks a process per connection, so readers do not share a process or a lock, and writers
to one job queue behind its single write transaction; this measures what that costs."""
import random
import time

from . import graph
from .client import encode, job_status, need, new_job, pct, run_parallel, say, timed_posts

WRITE_BATCH = 100  # nodes per write request: about what an adapter reports back


def reader(lg, job, nodes, secs, seed):
    rng, lat, end = random.Random(seed), [], time.perf_counter()
    end += secs
    while time.perf_counter() < end:
        i = rng.randrange(nodes)
        t = time.perf_counter()
        st, _, data = lg.call("GET", "/lg/job/%s/query" % job, params={"query": "n(type='n', value='%d')" % i})
        lat.append((time.perf_counter() - t) * 1000)
        need(st == 200 and len(data) == 3, "reader: HTTP %s, %s results for node %d" % (st, len(data) - 2, i))   # header, the match, trailer
    return {"lat": lat, "secs": secs}


def writer(lg, job, tag, secs):
    lat, posted, end, k = [], 0, time.perf_counter() + secs, 0
    while time.perf_counter() < end:
        body = encode({"nodes": [{"type": "w", "value": "%s-%d" % (tag, k * WRITE_BATCH + j)} for j in range(WRITE_BATCH)]})
        k += 1
        t = time.perf_counter()
        st, _, data = lg.call("POST", "/lg/manage/job/" + job, body)
        lat.append((time.perf_counter() - t) * 1000)
        need(st == 200, "writer: HTTP %s %s" % (st, data))
        posted += WRITE_BATCH
    return {"lat": lat, "secs": secs, "posted": posted}


def summarize(rs):
    lat = [x for r in rs for x in r["lat"]]
    secs = max(r["secs"] for r in rs)
    return {"requests": len(lat), "per_s": len(lat) / secs, "p50_ms": pct(lat, 50), "p95_ms": pct(lat, 95),
            "posted": sum(r.get("posted", 0) for r in rs)}


def run(srv, a, res):
    n, c, secs = a.nodes, a.clients, a.secs
    res["workload"] = {"nodes": n, "clients": c, "secs": secs, "write_batch": WRITE_BATCH, "shape": "nodes only"}
    say("workload %d nodes in the shared job, %d clients, %.1f s a step, writes of %d nodes", n, c, secs, WRITE_BATCH)
    lg = srv.client()
    job = new_job(lg)
    timed_posts(lg, job, graph.node_bodies(a))
    expect = n
    out = res["steps"] = {}

    def step(name, jobs):
        rs = run_parallel(srv.sock, jobs)
        rd = [r for r, (f, _) in zip(rs, jobs) if f is reader]
        wr = [r for r, (f, _) in zip(rs, jobs) if f is writer]
        out[name] = {"readers": summarize(rd) if rd else None, "writers": summarize(wr) if wr else None}
        return out[name]

    def readers(k):
        return [(reader, {"job": job, "nodes": n, "secs": secs, "seed": a.seed + i}) for i in range(k)]

    def writers(name, jobs):
        return [(writer, {"job": j, "tag": "%s%d" % (name, i), "secs": secs}) for i, j in enumerate(jobs)]

    s = step("readers_1", readers(1))
    say("readers   1 alone:      %7.0f lookups/s   p50 %.2f ms  p95 %.2f ms", s["readers"]["per_s"], s["readers"]["p50_ms"], s["readers"]["p95_ms"])
    base = s["readers"]["per_s"]
    s = step("readers_n", readers(c))
    say("readers   %d alone:      %7.0f lookups/s   p50 %.2f ms  p95 %.2f ms   (%.1fx one reader)", c, s["readers"]["per_s"],
        s["readers"]["p50_ms"], s["readers"]["p95_ms"], s["readers"]["per_s"] / base)
    s = step("writer_1", writers("a", [job]))
    expect += s["writers"]["posted"]
    say("writer    1 alone:      %7.0f nodes/s     batch of %d: p50 %.1f ms  p95 %.1f ms", s["writers"]["per_s"] * WRITE_BATCH, WRITE_BATCH,
        s["writers"]["p50_ms"], s["writers"]["p95_ms"])
    s = step("readers_and_writer", readers(c) + writers("b", [job]))
    expect += s["writers"]["posted"]
    say("mixed     %d readers + 1 writer on one job: readers %.0f lookups/s  p50 %.2f ms  p95 %.2f ms; writer %.0f nodes/s  p50 %.1f ms  p95 %.1f ms",
        c, s["readers"]["per_s"], s["readers"]["p50_ms"], s["readers"]["p95_ms"], s["writers"]["per_s"] * WRITE_BATCH,
        s["writers"]["p50_ms"], s["writers"]["p95_ms"])
    need(job_status(lg, job)["nodes"] == expect, "the shared job holds %s nodes, expected %d" % (job_status(lg, job)["nodes"], expect))

    separate = [new_job(lg) for _ in range(c)]
    s = step("writers_separate", writers("c", separate))
    got = sum(job_status(lg, j)["nodes"] for j in separate)
    need(got == s["writers"]["posted"], "the %d jobs hold %d nodes, expected %d" % (c, got, s["writers"]["posted"]))
    say("writers   %d, %d jobs:      %7.0f nodes/s     batch p50 %.1f ms  p95 %.1f ms", c, c, s["writers"]["per_s"] * WRITE_BATCH,
        s["writers"]["p50_ms"], s["writers"]["p95_ms"])
    one = new_job(lg)
    s = step("writers_same_job", writers("d", [one] * c))
    need(job_status(lg, one)["nodes"] == s["writers"]["posted"], "the shared writers' job holds %s nodes, expected %d" % (job_status(lg, one)["nodes"], s["writers"]["posted"]))
    say("writers   %d, one job:      %7.0f nodes/s     batch p50 %.1f ms  p95 %.1f ms", c, s["writers"]["per_s"] * WRITE_BATCH,
        s["writers"]["p50_ms"], s["writers"]["p95_ms"])
