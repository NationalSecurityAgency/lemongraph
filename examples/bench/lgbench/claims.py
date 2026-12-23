"""The adapter loop on many small jobs: create jobs that each carry a flow, then claim a task, report a result node per
record and finish it, until nothing is left; once with one adapter process and once with several."""
import time

from .client import encode, need, new_job, pct, run_parallel, say

ADAPTER = "bench"
TASK_RECORDS = 100


def create_jobs(lg, count, nodes, tag):
    lat, ids = [], []
    for j in range(count):
        body = {"adapters": {ADAPTER: {"query": "n(type='n')", "limit": TASK_RECORDS}},
                "nodes": [{"type": "n", "value": "%s-%d-%d" % (tag, j, i)} for i in range(nodes)]}
        t = time.perf_counter()
        ids.append(new_job(lg, body))
        lat.append((time.perf_counter() - t) * 1000)
    return ids, lat


def drain(lg):
    """Claim, report a node per record, finish; until a claim answers 204. Returns the times and counts."""
    claim, report, tasks, records, t0 = [], [], 0, 0, time.perf_counter()
    while True:
        t = time.perf_counter()
        st, resp, data = lg.call("POST", "/lg/adapter/" + ADAPTER + "?wait=0")
        claim.append((time.perf_counter() - t) * 1000)
        if st == 204:
            break
        need(st == 200, "claim: HTTP %s %s" % (st, data))
        task, recs = data[0], data[1:]
        body = encode({"nodes": [{"type": "r", "value": "%s-%d" % (task["task"], i)} for i in range(len(recs))], "state": "done"})
        t = time.perf_counter()
        st, _, r = lg.call("POST", resp.getheader("Location"), body)
        report.append((time.perf_counter() - t) * 1000)
        need(st == 200, "report: HTTP %s %s" % (st, r))
        tasks += 1
        records += len(recs)
    return {"claim": claim[:-1], "report": report, "tasks": tasks, "records": records,
            "secs": time.perf_counter() - t0}


def line(what, d):
    say("%-28s %6d tasks, %6d records in %6.2f s: %6.0f tasks/s; claim p50 %.2f ms p95 %.2f ms; report p50 %.2f ms p95 %.2f ms",
        what, d["tasks"], d["records"], d["secs"], d["tasks"] / d["secs"], d["claim_ms_p50"], d["claim_ms_p95"],
        d["report_ms_p50"], d["report_ms_p95"])


def totals(rs):
    claim, report = [x for r in rs for x in r["claim"]], [x for r in rs for x in r["report"]]
    return {"tasks": sum(r["tasks"] for r in rs), "records": sum(r["records"] for r in rs), "secs": max(r["secs"] for r in rs),
            "claim_ms_p50": pct(claim, 50), "claim_ms_p95": pct(claim, 95),
            "report_ms_p50": pct(report, 50), "report_ms_p95": pct(report, 95)}


def run(srv, a, res):
    jobs, nodes, c = a.jobs, a.job_nodes, a.clients
    want_tasks = jobs * -(-nodes // TASK_RECORDS)
    res["workload"] = {"jobs": jobs, "nodes_per_job": nodes, "task_records": TASK_RECORDS, "clients": c}
    say("workload %d jobs of %d nodes, one flow each (tasks of %d records, so %d tasks); a result node is reported per record",
        jobs, nodes, TASK_RECORDS, want_tasks)
    lg = srv.client()

    ids, lat = create_jobs(lg, jobs, nodes, "a")
    res["create"] = {"jobs": jobs, "per_s": jobs / (sum(lat) / 1000), "p50_ms": pct(lat, 50), "p95_ms": pct(lat, 95)}
    say("create   %d jobs with a flow and %d nodes each: %.0f jobs/s; p50 %.1f ms, p95 %.1f ms", jobs, nodes, res["create"]["per_s"],
        res["create"]["p50_ms"], res["create"]["p95_ms"])

    d = drain(lg)
    need(d["tasks"] == want_tasks and d["records"] == jobs * nodes, "drained %d tasks, %d records; expected %d, %d" % (d["tasks"], d["records"], want_tasks, jobs * nodes))
    res["one_adapter"] = totals([d])
    line("1 adapter process:", res["one_adapter"])

    empty = []
    for _ in range(200 if not a.smoke else 5):
        t = time.perf_counter()
        st, _, _ = lg.call("POST", "/lg/adapter/" + ADAPTER + "?wait=0")
        empty.append((time.perf_counter() - t) * 1000)
        need(st == 204, "a drained instance still hands out a task (HTTP %s)" % st)
    res["empty_claim"] = {"jobs": jobs, "p50_ms": pct(empty, 50), "p95_ms": pct(empty, 95)}
    say("empty    a claim that finds nothing, %d jobs: p50 %.2f ms, p95 %.2f ms", jobs, pct(empty, 50), pct(empty, 95))

    create_jobs(lg, jobs, nodes, "b")
    tot = totals(run_parallel(srv.sock, [(drain, {})] * c))
    need(tot["tasks"] == want_tasks and tot["records"] == jobs * nodes, "%d adapters drained %d tasks, %d records; expected %d, %d" % (c, tot["tasks"], tot["records"], want_tasks, jobs * nodes))
    res["adapters"] = tot
    line("%d adapter processes:" % c, tot)
