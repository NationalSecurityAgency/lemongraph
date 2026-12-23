"""The demo's adapters. Each takes the last node of a claimed record and returns ordinary lg ingest data; every byte it
reads comes from the store or (the hasher only) from the submitted collection.

A flow is written once, as On(type, **tests), which gives both its LGQL query and the predicate the in-memory crawl
(crawl.py) uses, so the two cannot drift apart."""
import math
import os
import re
import time

from lgdemo.runner import Adapter, Fail, Retry

from . import external, formats
from .magic import HEAD, MIME, detect
from .store import Store, TooBig
from .tree import MAX_DEPTH, E, blob_node, build, iso


class Ctx:
    """What every adapter shares: the limits, and the hasher's read rate (bytes per second, None for as fast as it
    goes). Each task works in its collection's output directory (`meta.store`, from submit): for_job() gives the
    context of one task, with that directory's store and a scratch folder in it for tools that must extract to disk."""

    def __init__(self, limits, read_rate=None):
        self.limits, self.read_rate = limits, read_rate
        self.after_read = None   # a test's hook: runs between reading a file and checking it did not change
        self._stores = {}

    def for_job(self, job):
        out = job.meta["store"]
        store = self._stores.get(out) or self._stores.setdefault(out, Store(out))
        return JobCtx(self, store, os.path.join(out, "scratch"))


class JobCtx:
    def __init__(self, ctx, store, scratch):
        self.limits, self.read_rate, self.after_read = ctx.limits, ctx.read_rate, ctx.after_read
        self.store, self.scratch = store, scratch
        os.makedirs(scratch, exist_ok=True)


class On:
    """A flow: nodes of `type` whose properties pass `tests` (a value, or a list of values), and with `depth`, whose
    `$depth` is below it. `watch` names properties tested change-aware (`k=*`, LGQL.md "Streaming"): a node matches
    again whenever one of them changes."""

    def __init__(self, type_, depth=None, watch=(), **tests):
        self.type, self.depth, self.watch, self.tests = type_, depth, tuple(watch), tests

    def query(self):
        lit = lambda v: "'%s'" % v if isinstance(v, str) else ("true" if v is True else str(v))  # noqa: E731
        parts = ["type='%s'" % self.type] + ["%s=%s" % (k, "[%s]" % ",".join(map(lit, v)) if isinstance(v, (list, tuple)) else lit(v))
                                             for k, v in self.tests.items()]
        if self.depth is not None:
            parts.append("$depth<%d" % self.depth)
        parts += ["%s=*" % k for k in self.watch]
        return "n(%s)" % ",".join(parts)

    def match(self, type_, props, depth):
        if type_ != self.type or (self.depth is not None and (depth is None or depth >= self.depth)):
            return False
        return all(props.get(k) in (v if isinstance(v, (list, tuple)) else (v,)) for k, v in self.tests.items())


def ref(node):
    return {"$ID": node["$ID"]}


# ---- hashing what was submitted

def hash_file(ctx, rec, job):
    """Reads a submitted file where it is (under the job's `meta.source`), once, into the store, with md5, sha1 and
    sha256 in the same pass. A file that changes while it is read goes back as retry; one that is gone, or is no longer
    a regular file, is an error. The content edge carries the size and mtime of the version read: a file submitted again
    after a change gets a second edge, and the one whose mtime is the entry's is the current one."""
    path = rec["value"][rec["value"].index(":/", 3) + 1:]
    full = os.path.join(job.meta["source"], path.lstrip("/"))
    try:
        fd = os.open(full, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0))
    except OSError as e:
        raise Fail("cannot open %s: %s" % (path, e.strerror))
    t0 = time.monotonic()

    def every(n):
        job.keepalive()
        if ctx.read_rate:
            ahead = n / ctx.read_rate - (time.monotonic() - t0)
            if ahead > 0:
                time.sleep(ahead)

    with os.fdopen(fd, "rb") as f:
        before = os.fstat(f.fileno())
        if not os.path.stat.S_ISREG(before.st_mode):
            raise Fail("%s is no longer a regular file" % path)
        h = ctx.store.put(f, every=every)
        if ctx.after_read:
            ctx.after_read(full)
        after = os.stat(full, follow_symlinks=False)
    if (after.st_ino, after.st_size, after.st_mtime_ns) != (before.st_ino, before.st_size, before.st_mtime_ns) or h["size"] != before.st_size:
        raise Retry("%s changed while it was read" % path)
    return {"chains": [[ref(rec), E("content", 0, size=before.st_size, mtime=iso(before.st_mtime)), blob_node(h, "hash")]]}


# ---- what a blob is

def magic(ctx, rec, job):
    m = detect(ctx.store.head(rec["value"], HEAD))
    return {"nodes": [{"$ID": rec["$ID"], "magic": m, "mime": MIME[m], "sources": ["magic"]}]}


def entropy(ctx, rec, job):
    """Shannon entropy of the first MiB, in bits per byte: near 8 is compressed, encrypted or random."""
    b = ctx.store.head(rec["value"], 1 << 20)
    if not b:
        return {}
    counts = [0] * 256
    for x in b:
        counts[x] += 1
    h = -sum(c / len(b) * math.log2(c / len(b)) for c in counts if c)
    return {"nodes": [{"$ID": rec["$ID"], "entropy": round(h, 3)}]}


RULES = {
    "aws-access-key": (re.compile(rb"\b(?:AKIA|ASIA)[0-9A-Z]{16}\b"), "something shaped like an AWS access key id"),
    "private-key": (re.compile(rb"-----BEGIN (?:[A-Z]+ )?PRIVATE KEY-----"), "a PEM private key header"),
    "canary": (re.compile(rb"LGDEMO-CANARY-[0-9a-f]{8}"), "a canary string planted to be found"),
}


def rules(ctx, rec, job):
    with ctx.store.open(rec["value"]) as f:
        data = f.read(8 << 20)
    out = []
    for name, (rx, desc) in RULES.items():
        offsets = [m.start() for m in rx.finditer(data)][:100]
        if offsets:
            out.append([ref(rec), {"type": "matches", "offsets": offsets}, {"type": "rule", "value": name, "description": desc}])
    return {"chains": out}


def hashset(ctx, rec, job):
    """Known-good and known-bad hashes, from the job's config (`hashset`: {"good": [...], "bad": [...]}). The list can
    change; the operator re-runs the blobs through this adapter when it does."""
    hs = job.config.get("hashset", {})
    for verdict in ("bad", "good"):
        if rec["value"] in hs.get(verdict, ()):
            return {"nodes": [{"$ID": rec["$ID"], "known": verdict}]}
    return {}


# ---- unpacking and converting

def unpacker(name, members):
    def fn(ctx, rec, job):
        sha = rec["value"]
        size = ctx.store.size(sha)
        declared, ms = members(ctx, sha)
        if declared:
            ctx.limits.check_ratio(declared, size)    # what the container says, before a byte is read
        return {"chains": build(ctx, name, sha, ref(rec), ms, 1, size=size, job=job)}
    fn.__name__ = name
    return fn


def converter(name, stream):
    def fn(ctx, rec, job):
        sha = rec["value"]
        size = ctx.store.size(sha)
        cap = min(ctx.limits.out, ctx.limits.ratio * max(size, 1024))
        try:
            src, props = stream(ctx, sha)
            with src:
                h = ctx.store.put(src, limit=cap, every=lambda n: job.keepalive())
        except TooBig:
            raise Fail("expansion ratio over %d: more than %d bytes out of %d" % (ctx.limits.ratio, cap, size))
        except formats.DECODE_ERRORS as e:
            raise Fail("%s: %s" % (name, e or type(e).__name__))
        return {"chains": [[ref(rec), E("derived", 1, value=name, **props), blob_node(h, name)]]}
    fn.__name__ = name
    return fn


def pdftotext(ctx, rec, job):
    text = external.pdftotext_bytes(ctx, rec["value"])
    if not text.strip():
        return {}
    import io
    h = ctx.store.put(io.BytesIO(text))
    return {"chains": [[ref(rec), E("derived", 1, value="pdftotext"), blob_node(h, "pdftotext")]]}


def tsk(ctx, rec, job):
    """A disk image: a volume per partition mmls finds, and the tree of each file system in it; or a bare file system."""
    sha = rec["value"]
    size = ctx.store.size(sha)
    if rec.get("magic") == "ext":
        declared, ms = external.tsk_members(ctx, sha, 0)
        return {"chains": build(ctx, "tsk", sha, ref(rec), ms, 1, size=size, job=job)}
    chains = []
    for idx, start, length, desc in external.volumes(ctx, sha):
        if desc.startswith("Unallocated"):
            continue
        fs = external.fs_type(ctx, sha, start)
        vol = {"type": "volume", "value": "%s:p%d" % (sha, idx), "offset": start * 512, "length": length * 512,
               "description": desc, "sources": ["tsk"]}
        if fs:
            vol["fs"] = fs
        chains.append([ref(rec), E("partition", 0, value=str(idx)), vol])
        if fs:
            _, ms = external.tsk_members(ctx, sha, start)
            chains += build(ctx, "tsk", "%s:p%d" % (sha, idx), {"type": "volume", "value": vol["value"]}, ms, 1, size=length * 512, job=job)
    return {"chains": chains}


def blobs(*magics):
    return On("blob", depth=MAX_DEPTH, magic=list(magics))


# name -> (flow, records per task, lease in seconds, function, extra Adapter settings), in the order the demo's loop
# visits them. The hasher reads one file per task, so its four workers share the work.
SPEC = {
    "hash": (On("entry", kind="file", origin="input", watch=("size", "mtime")), 1, 2, hash_file, {"workers": 4, "meta": ("source",)}),
    "magic": (On("blob"), 20, 30, magic, {}),
    "entropy": (On("blob"), 20, 30, entropy, {}),
    "hashset": (On("blob"), 50, 30, hashset, {"config": ("hashset",)}),
    "rules": (On("blob", magic=["text", "eml"]), 10, 30, rules, {}),
    "zip": (blobs("zip"), 1, 30, unpacker("zip", formats.zip_members), {}),
    "tar": (blobs("tar"), 1, 30, unpacker("tar", formats.tar_members), {}),
    "ar": (blobs("ar"), 1, 30, unpacker("ar", formats.ar_members), {}),
    "cpio": (blobs("cpio"), 1, 30, unpacker("cpio", formats.cpio_members), {}),
    "mime": (blobs("eml"), 1, 30, unpacker("mime", formats.mime_members), {}),
    "gzip": (blobs("gzip"), 1, 30, converter("gzip", formats.gzip_stream), {}),
    "bzip2": (blobs("bzip2"), 1, 30, converter("bzip2", formats.bzip2_stream), {}),
    "xz": (blobs("xz"), 1, 30, converter("xz", formats.xz_stream), {}),
    "zstd": (blobs("zstd"), 1, 30, converter("zstd", formats.zstd_stream), {}),
    "base64": (blobs("base64"), 1, 30, converter("base64", formats.base64_stream), {}),
    "sevenzip": (blobs("7z", "iso"), 1, 60, unpacker("sevenzip", external.sevenzip_members), {}),
    "tsk": (blobs("mbr", "ext"), 1, 60, tsk, {}),
    "pdftotext": (blobs("pdf"), 1, 30, pdftotext, {}),
}


def _missing():
    gone = external.missing()
    if not formats._zstd:
        gone["zstd"] = ["Python 3.14's compression.zstd"]
    return gone


def _in_job(fn):
    """fn, given its task's context (the collection's store) instead of the shared one."""
    def run(ctx, rec, job):
        return fn(ctx.for_job(job), rec, job)
    run.__name__ = fn.__name__
    return run


MISSING = _missing()    # adapter -> the tools it needs that are not installed; those adapters are left out
FLOWS = {name: spec[0] for name, spec in SPEC.items() if name not in MISSING}
# every task carries its collection's output directory (meta.store); the hasher also reads the collection (meta.source)
ADAPTERS = {name: Adapter({"query": on.query(), "limit": limit}, lease, _in_job(fn), **dict(kw, meta=kw.get("meta", ()) + ("store",)))
            for name, (on, limit, lease, fn, kw) in SPEC.items() if name not in MISSING}
