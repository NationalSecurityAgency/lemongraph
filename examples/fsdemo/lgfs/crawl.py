"""The graph a collection should end up with, worked out in memory with the same adapter functions and the same flows
(adapters.FLOWS), and the graph lgd has, read back with LGQL: the test compares the two. lg's part is everything
between: every match a task, `$depth` worked out from `$cost` (GRAPH.md), every result merged, nothing lost or doubled.

Each submission is replayed in turn (what submit wrote, and the directory as it stood then), and worked to a standstill
before the next. A node matches a flow once, and again whenever a property the flow watches changes (`k=*`). Depth is a
shortest path over edges with a `$cost`, in either direction, from the nodes written with `$depth` 0 (the collection's
submission node). A flow with a depth bound takes a node once its depth is below the bound."""
import heapq

from lgdemo.runner import Fail, Retry

from .adapters import ADAPTERS, FLOWS


class _Job:
    def __init__(self, config, source, store):
        self.task = {"retries": 0}
        self.config, self.meta = config, {"source": source, "store": store}

    def keepalive(self):
        pass


def _key(el):
    return (el["type"], el["value"])


def expected(ctx, submissions, store, config, skip=()):
    """({(type, value)}, {(src, type, value, tgt)}) of a collection. `submissions`: [(the body submit wrote, the
    directory to read the files from)] in order; `store`: the output directory; `config`: the job config the adapters
    see. Adapters in `skip` are left out."""
    props, edges, cost, zero = {}, set(), {}, set()

    def merge(key, el):
        p = props.setdefault(key, {})
        for k, v in el.items():
            if k in ("type", "value", "$ID", "$cost"):
                continue
            if k == "$depth":
                zero.add(key)
            elif isinstance(v, list) and isinstance(p.get(k), list):
                p[k] = sorted(set(p[k]) | set(v), key=str)
            else:
                p[k] = v

    def apply(result, ids):
        for chain in result.get("chains", []):
            keys = [ids[el["$ID"]] if "$ID" in el else _key(el) for el in chain[::2]]
            for key, el in zip(keys, chain[::2]):
                merge(key, el)
            for i, e in enumerate(chain[1::2]):
                k = (keys[i], e["type"], e.get("value"), keys[i + 1])
                edges.add(k)
                if "$cost" in e:
                    cost[k] = e["$cost"]
        for n in result.get("nodes", []):
            key = ids[n["$ID"]] if "$ID" in n else _key(n)
            for k in n.get("$delete", ()):
                props.get(key, {}).pop(k, None)
            merge(key, {k: v for k, v in n.items() if k != "$delete"})

    def depths():
        adj = {}
        for (s, _t, _v, d), c in cost.items():
            adj.setdefault(s, []).append((d, c))
            adj.setdefault(d, []).append((s, c))
        dist = {k: 0 for k in zero}
        heap = [(0, k) for k in zero]
        while heap:
            dd, k = heapq.heappop(heap)
            if dd > dist.get(k, dd):
                continue
            for n, c in adj.get(k, ()):
                if dd + c < dist.get(n, float("inf")):
                    dist[n] = dd + c
                    heapq.heappush(heap, (dd + c, n))
        return dist

    done = set()
    for body, source in submissions:
        apply(body, {})
        job = _Job(config, source, store)
        while True:
            dist = depths()
            work = sorted((a, key, tuple(str(props[key].get(w)) for w in on.watch)) for key in props for a, on in FLOWS.items()
                          if a not in skip and on.match(key[0], props[key], dist.get(key)))
            work = [w for w in work if w not in done]
            if not work:
                break
            for w in work:
                done.add(w)
                a, key, _ = w
                rec = dict(props[key], type=key[0], value=key[1], **{"$ID": 0})
                try:
                    apply(ADAPTERS[a].fn(ctx, rec, job), {0: key})
                except (Fail, Retry):
                    pass
    return set(props), edges


def graph(lg, job):
    """The job's graph as ({(type, value)}, {(src, type, value, tgt)}), entities named by (type, value)."""
    nodes = {c[0]["$ID"]: _key(c[0]) for c in lg.query(job, "n()")}
    edges = {(nodes[c[0]["$srcID"]], c[0]["type"], c[0].get("value"), nodes[c[0]["$tgtID"]]) for c in lg.query(job, "e()")}
    return set(nodes.values()), edges
