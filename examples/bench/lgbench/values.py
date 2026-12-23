"""One large property, written again and again. A property is one merged value per (owner, key); the log records a splice
when a large object or array changes in a small region and the whole value when it does not, so the three cases cost
very differently (docs/OPERATIONS.md, "Property churn")."""
import random
import uuid

from .client import encode, job_status, need, new_job, pct, repeat, say, timed_posts

NODE = {"type": "v", "value": "big"}
ID_LEN = 36


def uid(rng):
    return str(uuid.UUID(int=rng.getrandbits(128), version=4))


def set_case(m, writes, rng):
    base = [uid(rng) for _ in range(m)]
    return "ids", base, [[uid(rng)] for _ in range(writes)], lambda v: len(v) == m + writes


def object_case(m, writes, rng):
    base = {"m%08d" % i: uid(rng) for i in range(m)}
    edits = [{"m%08d" % rng.randrange(m): uid(rng)} for _ in range(writes)]
    return "doc", base, edits, lambda v: len(v) == m


def string_case(m, writes, rng):
    """Random text: a whole value is stored once per distinct content, so a repeating pattern would measure the dedupe."""
    n = m * ID_LEN
    return "blob", rng.randbytes(n // 2).hex(), [rng.randbytes(n // 2).hex() for _ in range(writes)], lambda v: len(v) == n


CASES = (("set", "add one member to a set", set_case), ("object", "change one member of an object", object_case),
         ("string", "replace a string", string_case))


def run_case(lg, name, what, make, m, writes, seed, res):
    prop, base, edits, valid = make(m, writes, random.Random(seed))
    job = new_job(lg)
    first = timed_posts(lg, job, [(1, 0, encode({"nodes": [dict(NODE, **{prop: base})]}))])
    post = lambda es: timed_posts(lg, job, ((1, 0, encode({"nodes": [dict(NODE, **{prop: e})]})) for e in es))
    half = max(1, writes // 2)
    post(edits[:half])
    size0 = job_status(lg, job)["size"]  # growth is counted over the second half: the first one pays for LMDB's spare pages
    upd = post(edits[half:])
    size1 = job_status(lg, job)["size"]
    q = lambda: lg.call("GET", "/lg/job/%s/query" % job, params={"query": "n(type='v', value='big')"})
    ms, (code, _, data) = repeat(q, 0, 5)
    need(code == 200 and len(data) == 3 and valid(data[1][0][prop]), "%s: the stored value is not what was written" % name)
    r = {"what": what, "members": m, "bytes": len(encode(base)), "first_write_ms": first["seconds"] * 1000, "writes": writes,
         "write_ms_p50": upd["batch_ms_p50"], "write_ms_p95": upd["batch_ms_p95"], "growth_per_write": (size1 - size0) / (writes - half),
         "read_ms_p50": pct(ms, 50), "size_bytes": size1}
    res["cases"].append(dict(r, case=name))
    say("%-7s %7d members, %5.2f MB: first write %.0f ms; %s: p50 %.1f ms, p95 %.1f ms, job grows %.0f bytes per write; read %.1f ms",
        name, m, r["bytes"] / 1e6, r["first_write_ms"], what, r["write_ms_p50"], r["write_ms_p95"], r["growth_per_write"], r["read_ms_p50"])


def run(srv, a, res):
    res["workload"] = {"members": a.members, "writes": a.writes}
    res["cases"] = []
    say("workload one node, one large property, %d writes per case; sets, objects and strings of %s members (%d bytes each)",
        a.writes, ",".join(map(str, a.members)), ID_LEN)
    lg = srv.client()
    for m in a.members:
        for name, what, make in CASES:
            run_case(lg, name, what, make, m, a.writes, a.seed, res)
