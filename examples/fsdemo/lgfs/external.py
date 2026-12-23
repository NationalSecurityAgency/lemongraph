"""Unpackers and converters that run an installed tool: 7-Zip (7z archives, ISO 9660/Joliet/UDF images and the many other
formats it reads), the Sleuth Kit (partition tables and file systems, deleted files included) and poppler's pdftotext.
Each is optional: missing() names the tools that are not installed, and the demo leaves their adapters out."""
import os
import re
import shutil
import subprocess
import tempfile
import calendar
import time

from lgdemo.runner import Fail

from .tree import Member

TOOLS = {"sevenzip": ("7z",), "tsk": ("mmls", "fls", "icat", "fsstat"), "pdftotext": ("pdftotext",)}


def missing():
    """adapter -> the tools it needs that are not on PATH, for the adapters that cannot run here."""
    out = {}
    for adapter, tools in TOOLS.items():
        gone = [t for t in tools if not shutil.which(t)]
        if gone:
            out[adapter] = gone
    return out


def run(ctx, argv, **kw):
    try:
        return subprocess.run(argv, capture_output=True, timeout=ctx.limits.seconds, check=True, **kw).stdout
    except subprocess.TimeoutExpired:
        raise Fail("%s ran longer than %ds" % (argv[0], ctx.limits.seconds))
    except subprocess.CalledProcessError as e:
        lines = (e.stderr or e.stdout or b"").decode("utf-8", "replace").strip().splitlines()
        raise Fail("%s failed: %s" % (argv[0], lines[-1] if lines else "exit %d" % e.returncode))


# ---- 7-Zip

def _slt(out):
    """7z l -slt -ba: blocks of "Key = value" lines, one per member."""
    items, cur = [], {}
    for line in out.decode("utf-8", "replace").splitlines():
        if not line.strip():
            if cur:
                items.append(cur)
            cur = {}
        elif " = " in line:
            k, v = line.split(" = ", 1)
            cur[k] = v
    if cur:
        items.append(cur)
    return [i for i in items if "Path" in i]


def sevenzip_members(ctx, sha):
    """The listing gives the sizes the archive declares, checked before anything is extracted; then 7z extracts into a
    private directory, whose files are taken into the store, links and all, without following any."""
    path = ctx.store.path(sha)
    listed = _slt(run(ctx, ["7z", "l", "-slt", "-ba", "-p-", path]))
    declared = sum(int(i.get("Size") or 0) for i in listed)
    mtimes = {i["Path"]: i.get("Modified", "") for i in listed}

    def members():
        tmp = tempfile.mkdtemp(dir=ctx.scratch, prefix="7z-")
        try:
            run(ctx, ["7z", "x", "-y", "-p-", "-bd", "-o" + tmp, path])
            for d, dirs, files in os.walk(tmp):
                dirs.sort()
                for n in sorted(dirs) + sorted(files):
                    full = os.path.join(d, n)
                    rel = os.path.relpath(full, tmp)
                    st = os.lstat(full)
                    m = re.match(r"(\d{4})-(\d\d)-(\d\d) (\d\d):(\d\d):(\d\d)", mtimes.get(rel, ""))
                    meta = {"mtime": calendar.timegm(tuple(int(x) for x in m.groups())) if m else None}
                    if os.path.islink(full):
                        yield Member(rel, "symlink", target=os.readlink(full), **meta)
                    elif os.path.isdir(full):
                        yield Member(rel, "dir", **meta)
                    elif os.path.isfile(full):
                        yield Member(rel, "file", opener=lambda f=full: open(f, "rb"), size=st.st_size, **meta)
                    else:
                        yield Member(rel, "other", **meta)
        finally:
            shutil.rmtree(tmp, ignore_errors=True)
    return declared, members()


# ---- the Sleuth Kit

_MMLS = re.compile(r"^\d+:\s+(\d+):(\d+)\s+(\d+)\s+(\d+)\s+(\d+)\s+(.*)$")
_FLS = re.compile(r"^([-a-zA-Z])/([-a-zA-Z]) (\* )?(\d+)(?:-\d+-\d+)?(?:\(realloc\))?:\t(.*)$")
_FLS_KIND = {"r": "file", "d": "dir", "l": "symlink", "c": "device", "b": "device", "p": "fifo", "h": "socket", "s": "socket"}


def volumes(ctx, sha):
    """The partitions mmls finds, as (index, start sector, sectors, description); none for a bare file system."""
    try:
        out = subprocess.run(["mmls", ctx.store.path(sha)], capture_output=True, timeout=ctx.limits.seconds).stdout
    except subprocess.TimeoutExpired:
        raise Fail("mmls ran longer than %ds" % ctx.limits.seconds)
    vols = []
    for line in out.decode("utf-8", "replace").splitlines():
        m = _MMLS.match(line.strip())
        if m:
            vols.append((len(vols) + 1, int(m.group(3)), int(m.group(5)), m.group(6).strip()))
    return vols


def fs_type(ctx, sha, offset):
    out = subprocess.run(["fsstat", "-o", str(offset), ctx.store.path(sha)], capture_output=True, timeout=ctx.limits.seconds).stdout
    m = re.search(rb"File System Type: (\S+)", out)
    return m.group(1).decode().lower() if m else None


def tsk_members(ctx, sha, offset):
    """Every entry fls lists in the file system at `offset` (sectors), deleted ones too; icat reads their bytes."""
    path = ctx.store.path(sha)
    listing = run(ctx, ["fls", "-r", "-p", "-l", "-o", str(offset), path]).decode("utf-8", "replace")
    out = []
    for line in listing.splitlines():
        m = _FLS.match(line)
        if not m:
            continue
        name_t, meta_t, deleted, inode, rest = m.groups()
        cols = rest.split("\t")
        name = cols[0]
        if name.startswith("$Orphan") or name.rsplit("/", 1)[-1] in (".", ".."):
            continue
        kind = _FLS_KIND.get(meta_t if meta_t != "-" else name_t, "other")
        mt = re.match(r"(\d{4})-(\d\d)-(\d\d) (\d\d):(\d\d):(\d\d)", cols[1]) if len(cols) > 1 else None
        meta = {"mtime": calendar.timegm(tuple(int(x) for x in mt.groups())) if mt and mt.group(1) != "0000" else None,
                "inode": int(inode), "deleted": bool(deleted)}
        if len(cols) >= 8:
            meta["uid"], meta["gid"] = int(cols[6]), int(cols[7])
        size = int(cols[5]) if len(cols) >= 6 and cols[5].isdigit() else None
        argv = ["icat", "-o", str(offset), path, inode]
        if kind == "file":
            out.append(Member(name, kind, opener=lambda a=argv: _Piped(ctx, a), size=size, **meta))
        elif kind == "symlink":
            out.append(Member(name, kind, target=run(ctx, argv).decode("utf-8", "replace"), **meta))
        else:
            out.append(Member(name, kind, **meta))
    return sum(m.size or 0 for m in out if m.kind == "file"), out


class _Piped:
    """A tool's stdout as a stream, for the store to read as it runs (an icat of a large file is never held whole)."""

    def __init__(self, ctx, argv):
        self.ctx = ctx
        self.p = subprocess.Popen(argv, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
        self.deadline = time.monotonic() + ctx.limits.seconds

    def read(self, n):
        if time.monotonic() > self.deadline:
            raise Fail("icat ran longer than %ds" % self.ctx.limits.seconds)
        return self.p.stdout.read(n)

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.p.stdout.close()
        self.p.kill()
        self.p.wait()


# ---- poppler

def pdftotext_bytes(ctx, sha):
    return run(ctx, ["pdftotext", "-q", "-enc", "UTF-8", ctx.store.path(sha), "-"])
