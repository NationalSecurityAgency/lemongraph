"""A collection is a directory tree, read where it is, and an output directory, where everything that comes out of it
lands (a content-addressed store: OUT/ab/<sha256>). Submitting one makes it a job of its own; submitting the same
directory again (the same absolute path) adds what changed to that job, whose meta says where its output goes.

The first submission creates the job staged (disabled, with its flows), writes the tree, and enables it. A later one
walks the tree again and writes what changed in one write: new entries, entries whose size or mtime changed (the
hasher's flow watches both, so those files are hashed again) and `gone` on entries that are no longer there (an entry
that comes back loses it). Nothing is removed from the graph. An unchanged directory writes nothing.

The tree is walked without following links: links, devices and other special files become entries that say what they
are, and only regular files are ever read, by the hasher, from `meta.source`. Keep a collection still until it has been
hashed: a file that changes while it is read goes back as retry, one that is gone by then ends in error. The adapters
write only under `meta.store`."""
import os
import stat
import time

from .tree import Limits, Member, build, iso

APP = "fsdemo"
ACTOR = "fsdemo submit"


def _kind(mode):
    for test, kind in ((stat.S_ISREG, "file"), (stat.S_ISDIR, "dir"), (stat.S_ISLNK, "symlink"), (stat.S_ISCHR, "device"),
                       (stat.S_ISBLK, "device"), (stat.S_ISFIFO, "fifo"), (stat.S_ISSOCK, "socket")):
        if test(mode):
            return kind
    return "other"


def members(root):
    """The tree at `root` as members, in path order. Nothing is opened."""
    for d, dirs, files in os.walk(root):
        dirs.sort()
        for n in sorted(dirs) + sorted(files):
            full = os.path.join(d, n)
            st = os.lstat(full)
            kind = _kind(st.st_mode)
            yield Member(os.path.relpath(full, root), kind, size=st.st_size if kind == "file" else None,
                         target=os.readlink(full) if kind == "symlink" else None,
                         mtime=st.st_mtime, mode=stat.S_IMODE(st.st_mode))


class _TreeCtx:
    limits = Limits(members=1 << 20)
    store = None


def chains(root, name):
    """The chains of a collection's tree: submission -[root]-> entry "/" -> ... with every entry `origin: input`."""
    head = {"type": "submission", "value": name, "$depth": 0}
    return build(_TreeCtx, "submit", "in:" + name, head, members(root), 0, origin="input")


def find(lg, source):
    """(job, meta) of the collection at `source` (an absolute path), or (None, None)."""
    for s in lg.job_summaries(meta=("app", "source", "store")):
        meta = s.get("meta", {})
        if meta.get("app") == APP and meta.get("source") == source:
            return s["job"], meta
    return None, None


def _within(a, b):
    """True when path a is b or under it."""
    return a == b or a.startswith(b.rstrip(os.sep) + os.sep)


def _state(el):
    return (el.get("size"), el.get("mtime"))


def submit(lg, src, out, flows, config=None, name=None, priority=None):
    """Submits the directory `src`: a new job, whose derived files go to `out`, or what changed in the job it already
    has, whose output directory is the one it was given then (`out` may be None, or must name the same one). Returns
    (job, the body written or None when nothing changed, {"new", "changed", "gone", "back"} counts). ValueError when
    src is not a directory, when a new collection has no `out`, when the two overlap (the next walk would take the
    derived files for input), or when `out` is not the output directory src was submitted with before."""
    source = os.path.realpath(src)
    if not os.path.isdir(source):
        raise ValueError("%s is not a directory" % src)
    job, meta = find(lg, source)
    if job is None and out is None:
        raise ValueError("%s is a new collection: give the output directory" % src)
    store = os.path.realpath(out) if out is not None else meta["store"]
    if job is not None and meta.get("store") != store:
        raise ValueError("%s was submitted with the output directory %s; submit it with that one, or without one" % (src, meta.get("store")))
    if _within(store, source) or _within(source, store):
        raise ValueError("the output directory %s and the collection %s must not be inside one another" % (store, src))
    os.makedirs(store, exist_ok=True)
    if job is None:
        name = name or os.path.basename(source)
        job = lg.create_job({"meta": {"app": APP, "collection": name, "source": source, "store": store},
                             "config": dict(config or {}, enabled=False, priority=priority or 100), "adapters": flows},
                            actor=ACTOR, reason="collection %s staged" % name)
        have = {}
    else:
        name = lg.query(job, "n(type='submission')")[0][0]["value"]
        have = {c[0]["value"]: c[0] for c in lg.query(job, "n(type='entry',origin='input')")}
    tree = chains(source, name)
    walked = {el["value"]: el for ch in tree for el in ch[::2] if el.get("type") == "entry" and "kind" in el}
    counts = {"new": 0, "changed": 0, "gone": 0, "back": 0}
    nodes = []
    for value, el in walked.items():
        old = have.get(value)
        if old is None:
            counts["new"] += 1
        else:
            if el["kind"] == "file" and _state(el) != _state(old):
                counts["changed"] += 1
            if old.get("gone"):
                counts["back"] += 1
                nodes.append({"type": "entry", "value": value, "$delete": ["gone"]})
    now = iso(time.time())
    for value, old in have.items():
        if value not in walked and not old.get("gone"):
            counts["gone"] += 1
            nodes.append({"type": "entry", "value": value, "gone": now})
    first = not have
    if not first and not any(counts.values()):
        return job, None, counts
    body = {"chains": tree, "nodes": nodes} if nodes else {"chains": tree}
    if first:
        lg.write(job, body)
        lg.configure(job, {"enabled": True}, actor=ACTOR, reason="collection %s is in: %d entries" % (name, counts["new"]))
    else:
        lg.write(job, body)
        # a settings change of its own, so the job's change list says who submitted again, when, and what that found
        lg.configure(job, {"submissions": {"last": now, "new": counts["new"], "changed": counts["changed"], "gone": counts["gone"]}},
                     actor=ACTOR, reason="resubmitted: %d new, %d changed, %d gone, %d back" % (counts["new"], counts["changed"], counts["gone"], counts["back"]))
    return job, body, counts
