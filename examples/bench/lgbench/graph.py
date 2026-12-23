"""One generated graph: ingest, size on disk, query speed, restart, dump and restore, then an update pass."""
import random
import time
import uuid

from .client import Refused, encode, job_status, need, new_job, pct, refusing, repeat, say, timed_posts

SHAPES = ("chain", "random", "hub")


def hosts(n):
    return max(n // 8, 1)


def node(i, n, props):
    d = {"type": "n", "value": str(i)}
    if props:
        d.update(k=i, host="h%d.example.com" % (i % hosts(n)), tag="t%d" % (i % 50))
    return d


def targets(a, i, rng):
    n = a.nodes
    if a.shape == "chain":
        return [i + 1] if i + 1 < n else []
    if a.shape == "hub":  # nodes 0..hubs-1 are the hubs; every other node has one edge to its hub
        return [i % a.hubs] if i >= a.hubs else []
    ts = set()
    while len(ts) < min(a.degree, n - 1):
        t = rng.randrange(n)
        if t != i:
            ts.add(t)
    return sorted(ts)


def expected_counts(a):
    n = a.nodes
    if a.shape == "chain":
        return n, n - 1
    if a.shape == "hub":
        return n, n - a.hubs
    return n, n * min(a.degree, n - 1)


def node_bodies(a):
    for s in range(0, a.nodes, a.batch):
        ns = [node(i, a.nodes, a.props == "mixed") for i in range(s, min(a.nodes, s + a.batch))]
        yield len(ns), 0, encode({"nodes": ns})


def edge_bodies(a):
    """The out-edges of each run of --batch nodes, posted once every node exists."""
    rng = random.Random(a.seed)
    for s in range(0, a.nodes, a.batch):
        es = [{"type": "e", "$src": {"type": "n", "value": str(i)}, "$tgt": {"type": "n", "value": str(t)}}
              for i in range(s, min(a.nodes, s + a.batch)) for t in targets(a, i, rng)]
        yield 0, len(es), encode({"edges": es})


def queries(a):
    """(name, LGQL, expected result count or None, extra parameters)"""
    n, mid, h = a.nodes, a.nodes // 2, hosts(a.nodes)
    hno = mid % h
    host_hits = (n - hno + h - 1) // h
    nid = "n(type='n', value='%d')" % mid
    out = "->e(type='e')->n()"
    qs = [
        ("key lookup", nid, 1, {}),
        ("key lookup, miss", "n(type='n', value='nope')", 0, {}),
        ("type scan, first 1000", "n(type='n')", min(1000, n), {"limit": 1000}),
    ]
    if a.shape == "hub":
        h0 = len(range(a.hubs, n, a.hubs))  # edges into hub 0
        hub = "n(type='n', value='0')<-e(type='e')<-n()"
        qs += [
            ("leaf to its hub, 1 hop", nid + out, 1, {}),
            ("hub's neighbors, first 1000", hub, min(1000, h0), {"limit": 1000}),
            ("hub's neighbors, all %d" % h0, hub, h0, {}),
        ]
    else:
        deg = 1 if a.shape == "chain" else min(a.degree, n - 1)
        qs += [("1 hop", nid + out, deg, {}),
               ("2 hops", nid + out + out, 1 if a.shape == "chain" else None, {})]
    if a.props == "mixed":
        qs += [
            ("property = (1 hit, scan)", "n(k=%d)" % mid, 1, {}),
            ("property = (~8 hits, scan)", "n(host='h%d.example.com')" % hno, host_hits, {}),
            ("property = (n/50 hits, first 1000)", "n(tag='t7')", min(1000, len(range(7, n, 50))), {"limit": 1000}),
            ("property regex (scan)", "n(host~/^h%d\\.example/)" % hno, host_hits, {}),
        ]
    return qs


def run_queries(lg, job, a, res):
    res["queries"] = []
    for name, text, want, extra in queries(a) + [("delta, first page", None, None, {})]:
        if text is None:
            fn = lambda: lg.call("GET", "/lg/job/%s/delta" % job, params={"limit": 1000})
        else:
            fn = lambda text=text, extra=extra: lg.call("GET", "/lg/job/%s/query" % job, params=dict(extra, query=text))
        try:
            ms, (code, r, data) = repeat(refusing(fn), a.query_secs, 1 if a.smoke else 5)
        except Refused as e:
            need(not a.smoke, "%s: refused: %s" % (name, e))
            res["queries"].append({"name": name, "query": text, "refused": str(e)})
            say("query    %-36s refused: %s", name, e)
            continue
        need(code == 200, "%s: HTTP %s %s" % (name, code, data))
        if text is None:  # a delta page: a header element, then the items
            got, more = len(data) - 1, r.getheader("X-LG-More") == "true"
        else:             # a query answer: a header record, the chains, a trailer
            end = data[-1]["end"]
            need("error" not in end, "%s: the answer ended early: %s" % (name, end))
            got, more = end["chains"], bool(end.get("more"))
        need(want is None or got == want, "%s: %d results, expected %s" % (name, got, want))
        res["queries"].append({"name": name, "query": text, "p50_ms": pct(ms, 50), "p95_ms": pct(ms, 95), "runs": len(ms),
                               "results": got, "more": more})
        say("query    %-36s p50 %9.2f ms  p95 %9.2f ms  %5d results%s  (%d runs)",
            name, pct(ms, 50), pct(ms, 95), got, "+" if more else "", len(ms))


def run_restart(srv, job, a, res):
    """Stop and start lgd on the same directory. The page cache stays warm, so this is a cold process, not a cold disk."""
    ready = srv.restart()
    lg = srv.client()
    first = {}
    for name, q, want in (("key lookup", "n(type='n', value='%d')" % (a.nodes // 2), 1),
                          ("type scan", "n(type='n')", min(1000, a.nodes))):
        t = time.perf_counter()
        st, _, data = lg.call("GET", "/lg/job/%s/query" % job, params={"query": q, "limit": 1000})
        first[name] = (time.perf_counter() - t) * 1000
        got = len(data) - 2  # less the header and the trailer
        need(st == 200 and got == want, "restart: %s: HTTP %s, %s results" % (name, st, got))
    res["restart"] = {"ready_s": ready, "first_key_lookup_ms": first["key lookup"], "first_type_scan_ms": first["type scan"]}
    say("restart  lgd answers after %.2f s; the first key lookup takes %.2f ms, the first type scan page %.2f ms (page cache warm)",
        ready, first["key lookup"], first["type scan"])
    return lg


def run(srv, a, res):
    want_nodes, want_edges = expected_counts(a)
    res["workload"] = {k: getattr(a, k) for k in ("shape", "nodes", "degree", "hubs", "props", "batch", "seed")}
    say("workload %s, %d nodes, %d edges, props %s, batch %d", a.shape, want_nodes, want_edges, a.props, a.batch)
    lg = srv.client()
    job = new_job(lg)
    ing_n = timed_posts(lg, job, node_bodies(a))
    st = job_status(lg, job)
    need(st["nodes"] == want_nodes and st["edges"] == 0, "after the nodes the job holds %s nodes, %s edges" % (st["nodes"], st["edges"]))
    size_nodes = st["size"]
    ing_e = timed_posts(lg, job, edge_bodies(a))
    st = job_status(lg, job)
    need(st["nodes"] == want_nodes and st["edges"] == want_edges,
         "job holds %s nodes, %s edges; expected %d, %d" % (st["nodes"], st["edges"], want_nodes, want_edges))
    size_full = st["size"]
    total = (want_nodes + want_edges) / (ing_n["seconds"] + ing_e["seconds"])
    res["ingest"] = {"nodes": ing_n, "edges": ing_e, "entities_per_s": total}
    for kind, r in (("nodes", ing_n), ("edges", ing_e)):
        say("ingest   %9d %-5s %8.0f/s (%.2f s); a batch of %d takes p50 %.1f ms, p95 %.1f ms",
            r[kind], kind, r["entities_per_s"], r["seconds"], a.batch, r["batch_ms_p50"], r["batch_ms_p95"])
    say("ingest   both: %.0f entities/s", total)
    res["size"] = {"nodes_bytes": size_nodes, "full_bytes": size_full, "bytes_per_node": size_nodes / want_nodes,
                   "bytes_per_edge": (size_full - size_nodes) / want_edges}
    say("size     %.1f MB: %.0f bytes per node (with properties), %.0f per edge (added to existing nodes)",
        size_full / 1e6, res["size"]["bytes_per_node"], res["size"]["bytes_per_edge"])

    run_queries(lg, job, a, res)
    lg = run_restart(srv, job, a, res)

    t = time.perf_counter()
    st, _, doc = lg.call("GET", "/lg/manage/job/%s/dump" % job, raw=True)
    dump_s = time.perf_counter() - t
    need(st == 200, "dump: HTTP %s" % st)
    rid = str(uuid.uuid4())
    t = time.perf_counter()
    st, _, r = lg.call("PUT", "/lg/manage/job/%s/restore" % rid, doc)
    restore_s = time.perf_counter() - t
    need(st in (200, 201), "restore: HTTP %s %s" % (st, r))
    back = job_status(lg, rid)
    need(back["nodes"] == want_nodes and back["edges"] == want_edges, "restored job differs: %s nodes, %s edges" % (back["nodes"], back["edges"]))
    res["dump"] = {"bytes": len(doc), "dump_seconds": dump_s, "restore_seconds": restore_s, "restored_bytes": back["size"],
                   "restore_entities_per_s": (want_nodes + want_edges) / restore_s}
    say("dump     %.1f MB in %.2f s (%.0f MB/s); restore %.2f s (%.0f entities/s); the restored job takes %.1f MB",
        len(doc) / 1e6, dump_s, len(doc) / 1e6 / dump_s, restore_s, res["dump"]["restore_entities_per_s"], back["size"] / 1e6)
    lg.call("DELETE", "/lg/manage/job/" + rid)
    del doc

    def updates():
        for s in range(0, a.nodes, a.batch):
            ns = [{"type": "n", "value": str(i), "k": i + a.nodes} for i in range(s, min(a.nodes, s + a.batch))]
            yield len(ns), 0, encode({"nodes": ns})
    upd = timed_posts(lg, job, updates())
    grown = job_status(lg, job)["size"]
    res["update"] = dict(upd, size_bytes=grown, growth_per_node=(grown - size_full) / want_nodes)
    say("update   rewrite one property on %d nodes: %.0f nodes/s; the job grows by %.0f bytes per node",
        upd["nodes"], upd["entities_per_s"], res["update"]["growth_per_node"])
