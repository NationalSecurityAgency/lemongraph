"""What the demo shows, read back from lgd with LGQL: where a blob was found, what disagrees, what was flagged."""
from .collection import APP
from .tree import MAX_DEPTH

# magics an extension is expected to have; a name whose extension says otherwise is worth a look
EXPECT = {"zip": {"zip"}, "docx": {"zip"}, "jar": {"zip"}, "tar": {"tar"}, "gz": {"gzip"}, "tgz": {"gzip"}, "bz2": {"bzip2"},
          "xz": {"xz"}, "zst": {"zstd"}, "7z": {"7z"}, "deb": {"ar"}, "a": {"ar"}, "cpio": {"cpio"}, "iso": {"iso"},
          "img": {"mbr", "ext", "iso"}, "pdf": {"pdf"}, "eml": {"eml"}, "b64": {"base64"},
          "txt": {"text", "base64", "empty"}, "md": {"text"}, "py": {"text"}, "ini": {"text"}, "sh": {"text"}}

CONTAINERS = ("zip", "tar", "ar", "cpio", "eml", "gzip", "bzip2", "xz", "zstd", "base64", "7z", "iso", "mbr", "ext", "pdf")


def where(lg, job, sha, _seen=None):
    """The ways to reach blob `sha` from the collection, each a list of steps ("/path", "(gzip)", ...), shortest first."""
    seen = _seen or set()
    if sha in seen:
        return []
    seen = seen | {sha}
    out = []
    for c in lg.query(job, "n(type='entry')->e(type='content')->n(type='blob',value='%s')" % sha):
        container, path = split(c[0]["value"])
        if container.startswith("in:"):
            out.append([path])
        else:
            sha_, _, part = container.partition(":")
            out += [p + (["(partition %s)" % part[1:]] if part else []) + [path] for p in where(lg, job, sha_, seen)]
    for c in lg.query(job, "n(type='blob')->e(type='derived')->n(type='blob',value='%s')" % sha):
        step = "(%s%s)" % (c[1]["value"], " " + c[1]["name"] if c[1].get("name") else "")
        out += [p + [step] for p in where(lg, job, c[0]["value"], seen)]
    return sorted(out, key=len)


def locate(lg, job, entry):
    """The shortest way to an entry: the steps to its container, then its own path."""
    container, path = split(entry)
    if container.startswith("in:"):
        return [path]
    sha, _, part = container.partition(":")
    outer = where(lg, job, sha)
    return (outer[0] if outer else [sha[:12]]) + (["(partition %s)" % part[1:]] if part else []) + [path]


def split(entry):
    """An entry's value as (container, path): "in:<collection>", "<sha256>" or "<sha256>:p<N>", and the path."""
    i = entry.index(":/", 3)
    return entry[:i], entry[i + 1:]


def show(path):
    return " > ".join(path)


def mismatches(lg, job):
    """(entry path, extension, magic) of names whose extension does not fit their blob."""
    out = []
    for c in lg.query(job, "n(type='entry',kind='file')->e(type='content')->n(type='blob')"):
        ext, m = c[0].get("ext"), c[2].get("magic")
        if ext in EXPECT and m and m not in EXPECT[ext]:
            out.append((c[0]["value"], ext, m))
    return sorted(out)


def converged(lg, job):
    """sha -> the entries holding it, for blobs found in more than one place."""
    by = {}
    for c in lg.query(job, "n(type='entry')->e(type='content')->n(type='blob')"):
        by.setdefault(c[2]["value"], []).append(c[0]["value"])
    return {k: sorted(v) for k, v in by.items() if len(v) > 1}


def issues(lg, job):
    return sorted((c[0]["value"], tuple(c[0]["issues"]), c[0].get("target")) for c in lg.query(job, "n(type='entry')") if c[0].get("issues"))


def too_deep(lg, job):
    """Containers left packed because they are nested MAX_DEPTH deep or more."""
    q = "n(type='blob',$depth>=%d,magic=[%s])" % (MAX_DEPTH, ",".join("'%s'" % m for m in CONTAINERS))
    return sorted((c[0]["value"], c[0]["magic"], c[0]["$depth"]) for c in lg.query(job, q))


def gone(lg, job):
    """(path, since) of submitted entries a later submission no longer found."""
    return sorted((c[0]["path"], c[0]["gone"]) for c in lg.query(job, "n(type='entry',origin='input')") if c[0].get("gone"))


def versions(lg, job):
    """path -> [(mtime, sha256, current)] for submitted files read more than once with different content."""
    by = {}
    for c in lg.query(job, "n(type='entry',origin='input',kind='file')->e(type='content')->n(type='blob')"):
        by.setdefault(c[0]["path"], []).append((c[1].get("mtime"), c[2]["value"], c[1].get("mtime") == c[0].get("mtime")))
    return {p: sorted(v, key=lambda x: str(x[0])) for p, v in by.items() if len(v) > 1}


def everywhere(lg, chain):
    """One query over every collection's job: {job: chains}."""
    return lg.query_jobs("meta(app='%s'):%s" % (APP, chain))
