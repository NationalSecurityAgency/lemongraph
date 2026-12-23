"""From a list of members to a tree in the graph. Every unpacker (zip, tar, ar, cpio, email, 7z, a file system image)
and submit (a collection, read in place) lists members the same way, and this module makes the same graph of them:

  container -[root]-> entry "/" -[child name]-> entry ... ; a file entry -[content]-> blob (its bytes, in the store)

An entry's value is "<container>:<path>", where the container is a blob's sha256, "<sha256>:p<N>" for partition N of a
disk image, or "in:<collection>" for the submitted tree. The path is normalized: a member's raw name is kept as `name`
and what was odd about it goes in `issues` (a set): it climbed out of the tree (traversal), was absolute, came twice
(duplicate-name: the second gets "#2" in its value), differed from another only in case (case-collision), was a link
pointing out of the tree (link-escapes), or was not UTF-8 (undecodable-name).

Edges carry `$cost`, so lg works out each node's `$depth` (GRAPH.md): 1 for each layer of unpacking (`root` from a blob)
or conversion (`derived`), 0 for everything else. The unpackers' flows only take blobs with `$depth<8`."""
import posixpath
import time

from lgdemo.runner import Fail


KINDS = ("file", "dir", "symlink", "hardlink", "device", "fifo", "socket", "other")
MAX_DEPTH = 8


class Limits:
    """What one container may unpack to: members, bytes out, bytes out per byte in, seconds an external tool may run."""

    def __init__(self, members=5000, out=64 << 20, ratio=200, seconds=60):
        self.members, self.out, self.ratio, self.seconds = members, out, ratio, seconds

    def check_ratio(self, total, size):
        if total > self.ratio * max(size, 1024):
            raise Fail("expansion ratio over %d: %d bytes out of %d" % (self.ratio, total, size))


class Member:
    """One member as an unpacker lists it. `opener` returns a binary stream of a regular file's bytes (None for anything
    else, which is never read); `size` is the size the container declares, if it does; `meta` holds mode, mtime (epoch
    seconds), uid, gid, deleted, whatever the format has."""

    def __init__(self, raw, kind, opener=None, size=None, target=None, **meta):
        assert kind in KINDS, kind
        self.raw, self.kind, self.opener, self.size, self.target, self.meta = raw, kind, opener, size, target, meta


def clean_name(raw):
    """A name as text lg will take (UTF-8), and whether it had to be changed to get there."""
    if isinstance(raw, bytes):
        raw = raw.decode("utf-8", "surrogateescape")
    try:
        raw.encode("utf-8")
        return raw, False
    except UnicodeEncodeError:
        return raw.encode("utf-8", "surrogateescape").decode("utf-8", "backslashreplace"), True


def normalize(raw):
    """(path from the tree's root, issues): '.' and empty parts dropped, '..' applied but never above the root."""
    issues = set()
    if raw.startswith("/"):
        issues.add("absolute")
    parts = []
    for p in raw.split("/"):
        if p in ("", "."):
            continue
        if p == "..":
            if parts:
                parts.pop()
            else:
                issues.add("traversal")
            continue
        parts.append(p)
    return "/" + "/".join(parts), issues


def escapes(path, target):
    """True when a link at `path` pointing at `target` leads out of the tree."""
    if target.startswith("/"):
        return True
    depth = path.count("/") - 1   # the link's directory, below the root
    for p in target.split("/"):
        if p == "..":
            depth -= 1
            if depth < 0:
                return True
        elif p not in ("", "."):
            depth += 1
    return False


def ext_of(name):
    base = name.rsplit("/", 1)[-1]
    stem, dot, ext = base.rpartition(".")
    return ext.lower() if dot and stem and ext else None


def iso(t):
    """Epoch seconds as ISO 8601 UTC, with microseconds when there is a fraction (a file system's mtime)."""
    if t is None:
        return None
    s = time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(t))
    frac = round((t - int(t)) * 1e6) if t != int(t) else 0
    return s + (".%06dZ" % frac if frac else "Z")


def E(type_, cost, value=None, **props):
    d = {"type": type_, "$cost": cost}
    if value is not None:
        d["value"] = value
    d.update(props)
    return d


def blob_node(h, src):
    return {"type": "blob", "value": h["sha256"], "sha1": h["sha1"], "md5": h["md5"], "size": h["size"], "sources": [src]}


def entry_key(cid, path):
    return {"type": "entry", "value": "%s:%s" % (cid, path)}


def build(ctx, src, cid, head, members, cost, size=None, job=None, origin=None):
    """The chains of a tree: `head` is the element the root hangs from (a `{"$ID"}` reference to the container blob, or a
    node), `members` an iterable of Member, `cost` the `$cost` of the root edge. `size` is the container's size, for
    the expansion ratio. Raises Fail past ctx.limits. Regular files are copied into ctx.store as they are listed."""
    lim = ctx.limits
    nodes, order, lower = {}, [], {}
    total = 0

    def add(path, props):
        key = path
        n = 2
        while key in nodes:      # a duplicate name: both are marked, the later one gets a suffix
            nodes[path].setdefault("issues", set()).add("duplicate-name")
            props.setdefault("issues", set()).add("duplicate-name")
            key = "%s#%d" % (path, n)
            n += 1
        nodes[key] = props
        order.append(key)
        lo = path.lower()
        other = lower.setdefault(lo, path)
        if other != path:
            nodes[other].setdefault("issues", set()).add("case-collision")
            props.setdefault("issues", set()).add("case-collision")
        return key

    add("/", dict({"kind": "dir", "name": "", "path": "/", "implied": True}, **({"origin": origin} if origin else {})))
    content = {}
    for i, m in enumerate(members):
        if i >= lim.members:
            raise Fail("more than %d members" % lim.members)
        if job:
            job.keepalive()
        raw, bad = clean_name(m.raw)
        path, issues = normalize(raw)
        if bad:
            issues.add("undecodable-name")
        if path == "/":
            if m.kind == "dir":
                nodes["/"].pop("implied", None)
                continue
            path = "/(unnamed)"
        props = {"kind": m.kind, "name": raw, "path": path}
        for k, v in m.meta.items():
            if v is not None and v is not False:
                props[k] = iso(v) if k == "mtime" else v
        if m.size is not None:
            props["size"] = m.size
        if m.target is not None:
            target, _ = clean_name(m.target)
            props["target"] = target
            if m.kind == "symlink" and escapes(path, target):
                issues.add("link-escapes")
        if issues:
            props["issues"] = issues
        ext = ext_of(path) if m.kind == "file" else None
        if ext:
            props["ext"] = ext
        if origin:
            props["origin"] = origin
        # parents the container did not list are made, marked implied
        parent = posixpath.dirname(path)
        missing = []
        while parent not in nodes:
            missing.append(parent)
            parent = posixpath.dirname(parent)
        for p in reversed(missing):
            add(p, {"kind": "dir", "name": p.rsplit("/", 1)[-1], "path": p, "implied": True})
        if m.kind == "dir" and path in nodes and nodes[path].get("implied"):
            nodes[path] = dict(props)     # listed after a member under it: no longer implied
            continue
        key = add(path, props)
        if m.kind == "file" and m.opener:
            with m.opener() as f:
                h = ctx.store.put(f, limit=lim.out - total, every=(lambda n: job.keepalive()) if job else None)
            total += h["size"]
            if size is not None:
                lim.check_ratio(total, size)
            props["size"] = h["size"]
            content[key] = h
    if size is not None:
        lim.check_ratio(total, size)

    def node(key):
        props = dict(nodes[key])
        if "issues" in props:
            props["issues"] = sorted(props["issues"])
        props.update(entry_key(cid, key))
        props["sources"] = [src]
        return props

    chains = [[head, E("root", cost), node("/")]]
    for key in order[1:]:
        path = nodes[key]["path"]
        parent = posixpath.dirname(path)
        chains.append([entry_key(cid, parent), E("child", 0, value=path.rsplit("/", 1)[-1]), node(key)])
        if key in content:
            chains.append([entry_key(cid, key), E("content", 0), blob_node(content[key], src)])
    return chains

