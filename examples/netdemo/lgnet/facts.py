"""What the demo shows, read back from lgd with LGQL, and what the world says it should be (the ground truth the test
compares against). Also the operator's step: which addresses to scan."""
from .adapters import ADAPTERS, Fail, Retry


def home_asn(world):
    return "AS%d" % next(b["asn"] for b in world.blocks if b["key"] == "org0")


def to_scan(lg, job, world, done):
    """The operator scans only what the first organization owns: the addresses its own AS announces."""
    q = "n(type='ip')->e(type='in')->n(type='netblock')->e(type='announced_by')->n(type='asn',value='%s')" % home_asn(world)
    return sorted({c[0]["value"] for c in lg.query(job, q)} - done)


def operate(lg, job, world, run):
    """Run the adapters to a standstill, then scan what is in scope and has not been scanned, until nothing is left.
    Returns the addresses scanned."""
    done = set()
    run()
    while True:
        ips = to_scan(lg, job, world, done)
        if not ips:
            return done
        lg.inject(job, "scanner", "1(value=[%s])" % ",".join("'%s'" % ip for ip in ips))
        done |= set(ips)
        run()


def graph(lg, job):
    """The job's graph as ({(type, value)}, {(src, type, tgt)}) with entities named by (type, value)."""
    nodes = {c[0]["$ID"]: (c[0]["type"], c[0]["value"]) for c in lg.query(job, "n()")}
    edges = {(nodes[c[0]["$srcID"]], c[0]["type"], nodes[c[0]["$tgtID"]]) for c in lg.query(job, "e()")}
    return set(nodes.values()), edges


class _Job:
    def __init__(self, retries):
        self.task = {"retries": retries}
        self.scan_time = 0

    def work(self, seconds):
        pass


def expected(world):
    """The same crawl done in memory with the same adapter functions and the same operator rule: the graph lgd must end
    up with. lg's part is everything between: every match a task, every result merged, nothing lost or doubled."""
    nodes, edges, seen = set(), set(), set()
    todo = [("domain", s) for s in world.seeds]
    nodes |= set(todo)
    props = {}
    scanned = set()

    def flows(key):
        t, v = key
        for name, a in ADAPTERS.items():
            if name == "scanner":
                continue
            fn, q = a.fn, a.flow["query"]
            if q == "n(type='%s')" % t or (t == "service" and q.startswith("n(type='service'") and props.get(key, {}).get("tls")):
                yield fn

    def apply(key, result):
        for chain in result.get("chains", []):
            prev = key if "$ID" in chain[0] else (chain[0]["type"], chain[0]["value"])
            if prev not in nodes:
                nodes.add(prev)
                todo.append(prev)
            for i in range(1, len(chain), 2):
                e, n = chain[i], chain[i + 1]
                k = (n["type"], n["value"])
                props.setdefault(k, {}).update({p: x for p, x in n.items() if p not in ("type", "value", "sources")})
                edges.add((prev, e["type"], k))
                if k not in nodes:
                    nodes.add(k)
                    todo.append(k)
                prev = k

    def call(fn, key):
        node = {"$ID": None, "type": key[0], "value": key[1]}
        for retries in range(3):
            try:
                return fn(world, node, _Job(retries))
            except Retry:
                continue
            except Fail:
                return {}
        return {}

    while True:
        while todo:
            key = todo.pop()
            for fn in flows(key):
                apply(key, call(fn, key))
        owned = sorted(v for (t, v) in nodes if t == "ip" and v not in scanned and (world.block_of(v) or {}).get("key") == "org0")
        if not owned:
            return nodes, edges
        for ip in owned:
            scanned.add(ip)
            apply(("ip", ip), call(ADAPTERS["scanner"].fn, ("ip", ip)))


def shared(edges, etype, min_in=2):
    """Targets reached by `etype` edges from at least min_in sources."""
    by = {}
    for s, t, d in edges:
        if t == etype:
            by.setdefault(d, set()).add(s)
    return {d: sorted(v for _, v in srcs) for d, srcs in by.items() if len(srcs) >= min_in}


def fanout(edges, etype, min_out=2):
    by = {}
    for s, t, d in edges:
        if t == etype:
            by.setdefault(s, set()).add(d)
    return {s: sorted(v for _, v in ds) for s, ds in by.items() if len(ds) >= min_out}
