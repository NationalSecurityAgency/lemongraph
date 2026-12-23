"""The demo's input, made up from one seed: two collections of files, each a directory tree, holding every container
the demo reads and every oddity it is built to find. The same seed always gives the same bytes. Only the 7z archive
and the disk image need tools (7z; mke2fs and debugfs); without them those two files are left out, and missing() says so.

Everything is small (kilobytes) but for one 2 MiB file of random bytes, which takes the hasher long enough to renew its
lease, and the zip bomb, 16 MiB of zeros that compress to some 16 KiB."""
import base64
import bz2
import email.message
import email.policy
import gzip
import hashlib
import io
import lzma
import os
import random
import shutil
import struct
import subprocess
import tarfile
import tempfile
import time
import warnings
import zipfile

from . import iso9660

try:
    from compression import zstd as _zstd
except ImportError:
    _zstd = None

T0 = 1700000000   # 2023-11-14, every mtime counts from here
AWS_EXAMPLE_KEY = "AKIAIOSFODNN7EXAMPLE"   # the access key id AWS documents as an example; never a real one
WORDS = ("alpha bravo charlie delta echo foxtrot golf hotel india juliet kilo lima mike november oscar papa quebec "
         "romeo sierra tango uniform victor whiskey xray yankee zulu ledger graph flow adapter task lease audit").split()


class Link:
    def __init__(self, target):
        self.target = target

    def __eq__(self, other):
        return isinstance(other, Link) and other.target == self.target

    def __hash__(self):
        return hash(self.target)


# ---- container writers (deterministic: fixed times, no owner names)

def zip_of(members, mtime=T0):
    """members: [(name, bytes | None for a directory | Link)] in order, duplicates allowed."""
    buf = io.BytesIO()
    dt = time.gmtime(mtime)[:6]
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")   # a duplicate name is on purpose
        with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as z:
            for name, data in members:
                zi = zipfile.ZipInfo(name, dt)
                if data is None:
                    zi.external_attr = (0o40755 << 16) | 0x10
                    z.writestr(zi, b"")
                elif isinstance(data, Link):
                    zi.external_attr = 0o120777 << 16
                    z.writestr(zi, data.target)
                else:
                    zi.external_attr = 0o100644 << 16
                    zi.compress_type = zipfile.ZIP_DEFLATED
                    z.writestr(zi, data)
    return buf.getvalue()


def tar_of(members, mtime=T0):
    """members: [(name, bytes | None | Link | ("chr", major, minor) | ("hardlink", target))]."""
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w", format=tarfile.GNU_FORMAT) as t:
        for name, data in members:
            ti = tarfile.TarInfo(name)
            ti.mtime, ti.uid, ti.gid, ti.uname, ti.gname = mtime, 0, 0, "", ""
            if data is None:
                ti.type, ti.mode = tarfile.DIRTYPE, 0o755
                t.addfile(ti)
            elif isinstance(data, Link):
                ti.type, ti.linkname, ti.mode = tarfile.SYMTYPE, data.target, 0o777
                t.addfile(ti)
            elif isinstance(data, tuple) and data[0] == "chr":
                ti.type, ti.devmajor, ti.devminor, ti.mode = tarfile.CHRTYPE, data[1], data[2], 0o600
                t.addfile(ti)
            elif isinstance(data, tuple) and data[0] == "hardlink":
                ti.type, ti.linkname, ti.mode = tarfile.LNKTYPE, data[1], 0o644
                t.addfile(ti)
            else:
                ti.size, ti.mode = len(data), 0o644
                t.addfile(ti, io.BytesIO(data))
    return buf.getvalue()


def gzip_of(data, name=None):
    buf = io.BytesIO()
    with gzip.GzipFile(filename=name or "", mode="wb", fileobj=buf, mtime=0) as g:
        g.write(data)
    return buf.getvalue()


def ar_of(members, mtime=T0):
    out = b"!<arch>\n"
    for name, data in members:
        out += b"%-16s%-12d%-6d%-6d%-8o%-10d`\n" % (name.encode(), mtime, 0, 0, 0o100644, len(data)) + data + (b"\n" if len(data) % 2 else b"")
    return out


def cpio_of(members, mtime=T0):
    """newc: members [(name, bytes | None | Link)]."""
    out, ino = b"", 1
    for name, data in members + [("TRAILER!!!", b"")]:
        if data is None:
            mode, body = 0o40755, b""
        elif isinstance(data, Link):
            mode, body = 0o120777, data.target.encode()
        else:
            mode, body = (0o100644 if name != "TRAILER!!!" else 0), data
        nb = name.encode() + b"\0"
        h = b"070701" + b"".join(b"%08X" % v for v in (ino if name != "TRAILER!!!" else 0, mode, 0, 0, 1, mtime, len(body), 0, 0, 0, 0, len(nb), 0))
        out += h + nb
        out += b"\0" * (-len(out) % 4) + body
        out += b"\0" * (-len(out) % 4)
        ino += 1
    return out


def pdf_of(lines):
    """A one-page PDF showing `lines` in Helvetica: the smallest file pdftotext reads."""
    text = "BT /F1 11 Tf 72 720 Td 14 TL " + " ".join("(%s) '" % l.replace("\\", "\\\\").replace("(", "\\(").replace(")", "\\)") for l in lines) + " ET"
    objs = [b"<< /Type /Catalog /Pages 2 0 R >>", b"<< /Type /Pages /Kids [3 0 R] /Count 1 >>",
            b"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] /Contents 4 0 R /Resources << /Font << /F1 5 0 R >> >> >>",
            b"<< /Length %d >>\nstream\n%s\nendstream" % (len(text), text.encode("latin-1")),
            b"<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>"]
    out, offs = b"%PDF-1.4\n", []
    for i, o in enumerate(objs):
        offs.append(len(out))
        out += b"%d 0 obj\n%s\nendobj\n" % (i + 1, o)
    xref = len(out)
    out += b"xref\n0 %d\n0000000000 65535 f \n" % (len(objs) + 1) + b"".join(b"%010d 00000 n \n" % o for o in offs)
    out += b"trailer\n<< /Size %d /Root 1 0 R >>\nstartxref\n%d\n%%%%EOF\n" % (len(objs) + 1, xref)
    return out


def eml_of(subject, body, attachments=(), sender="ops@acme.example", to="triage@lab.example"):
    m = email.message.EmailMessage(policy=email.policy.SMTP)
    m["From"], m["To"], m["Subject"] = sender, to, subject
    m["Date"] = "Tue, 14 Nov 2023 22:13:20 +0000"
    m["Message-ID"] = "<%s@acme.example>" % subject.lower().replace(" ", ".")
    m.set_content(body, cte="quoted-printable")
    for name, data in attachments:
        m.add_attachment(data, maintype="application", subtype="zip" if name.endswith(".zip") else "octet-stream", filename=name)
    if attachments:
        m.set_boundary("lgdemo-" + subject.lower().replace(" ", "-"))   # else it is random
    return m.as_bytes()


def ext_image_of(files, workdir):
    """An MBR disk image holding one ext2 partition with `files`, of which the last is then deleted (ext2 keeps a deleted
    file's blocks, so it can still be read back). None when mke2fs or debugfs is missing."""
    if not (shutil.which("mke2fs") and shutil.which("debugfs")):
        return None
    src = os.path.join(workdir, "ext-src")
    for name, data in files:
        p = os.path.join(src, name)
        os.makedirs(os.path.dirname(p), exist_ok=True)
        with open(p, "wb") as f:
            f.write(data)
    for d, dirs, fs in os.walk(src):
        for n in dirs + fs:
            os.utime(os.path.join(d, n), (T0, T0))
    os.utime(src, (T0, T0))
    img = os.path.join(workdir, "fs.img")
    env = dict(os.environ, E2FSPROGS_FAKE_TIME=str(T0))
    uuid = "6c67646d-6f00-4000-8000-000000000001"
    subprocess.run(["mke2fs", "-q", "-F", "-t", "ext2", "-b", "1024", "-U", uuid, "-E", "hash_seed=" + uuid, "-d", src, img, "2048"],
                   check=True, env=env, capture_output=True)
    # mke2fs -d copies each file's ctime (and a directory's atime) from the source, the time it was written here, which
    # utime cannot set, and its owner, whoever ran this: pin every inode's times to T0 and its owner to root, then
    # delete the last file (dtime from E2FSPROGS_FAKE_TIME)
    paths = ["/", "/lost+found"] + ["/" + os.path.relpath(os.path.join(d, n), src) for d, dirs, fs in os.walk(src) for n in dirs + fs]
    cmds = ["sif %s %s %s" % (p, field, value) for p in sorted(paths)
            for field, value in (("atime", "@%d" % T0), ("ctime", "@%d" % T0), ("mtime", "@%d" % T0), ("uid", 0), ("gid", 0))]
    script = os.path.join(workdir, "debugfs.cmd")
    with open(script, "w") as f:
        f.write("\n".join(cmds + ["rm /" + files[-1][0]]) + "\n")
    out = subprocess.run(["debugfs", "-w", "-f", script, img], check=True, env=env, capture_output=True, text=True)
    if "error" in out.stderr.lower() or "invalid" in out.stderr.lower():
        raise RuntimeError("debugfs: " + out.stderr)
    with open(img, "rb") as f:
        fs = f.read()
    mbr = bytearray(512)
    mbr[446:462] = struct.pack("<B3sB3sII", 0, b"\0\0\0", 0x83, b"\0\0\0", 2048, len(fs) // 512)
    mbr[510:512] = b"\x55\xaa"
    return bytes(mbr) + b"\0" * (512 * 2047) + fs


def sevenzip_of(files, workdir):
    if not shutil.which("7z"):
        return None
    src = os.path.join(workdir, "7z-src")
    for name, data in files:
        p = os.path.join(src, name)
        os.makedirs(os.path.dirname(p), exist_ok=True)
        with open(p, "wb") as f:
            f.write(data)
    for d, dirs, fs in os.walk(src):
        for n in dirs + fs:
            os.utime(os.path.join(d, n), (T0, T0))
    out = os.path.join(workdir, "a.7z")
    subprocess.run(["7z", "a", "-bd", "-y", "-mtm=on", "-mtc=off", "-mta=off", out, "."], cwd=src, check=True, capture_output=True)
    with open(out, "rb") as f:
        return f.read()


def missing():
    """The generated files left out here, with the tool each needs."""
    out = {}
    if not shutil.which("7z"):
        out["acme-release/media/archive.7z"] = "7z"
    if not (shutil.which("mke2fs") and shutil.which("debugfs")):
        out["acme-release/images/disk.img"] = "mke2fs and debugfs"
    if not _zstd:
        out["acme-release/data/metrics.zst"] = "Python 3.14's compression.zstd"
    return out


class Corpus:
    """collections: {name: {relative path: bytes | Link}}; bad: the hashes on the known-bad list from the start; later:
    the hash the operator adds to it after the run; priority: the collections that jump the queue."""

    def __init__(self, seed):
        self.seed = seed
        r = random.Random(seed)
        words = lambda n: " ".join(r.choice(WORDS) for _ in range(n))  # noqa: E731
        para = lambda n=6: "\n".join(words(r.randint(6, 12)) for _ in range(n)) + "\n"  # noqa: E731
        canary = "LGDEMO-CANARY-%08x" % r.getrandbits(32)
        self.canary = canary
        core = ("core library %d\n" % seed + para(8)).encode()     # in both collections, three containers deep in one
        dropper = ("not really malware, seed %d\n" % seed + para(3)).encode()   # known bad from the start
        self.core, self.dropper = core, dropper

        vendor = tar_of([("vendor/", None), ("vendor/LICENSE", b"MIT License\n" + para(4).encode()), ("vendor/notes.txt", para().encode())])
        docx = zip_of([("[Content_Types].xml", b'<?xml version="1.0"?><Types/>'), ("word/document.xml", ("<w:document>%s</w:document>" % words(30)).encode())])
        app = [("app/", None), ("app/bin/run.sh", b"#!/bin/sh\nexec ./app \"$@\"\n"), ("app/lib/core.txt", core),
               ("app/lib/vendor.tar.gz", gzip_of(vendor)), ("app/docs/guide.docx", docx)]
        app_tar = tar_of(app)
        settings = ("[aws]\nregion = xa-north-1\naccess_key_id = %s\n" % AWS_EXAMPLE_KEY).encode()
        deb = ar_of([("debian-binary", b"2.0\n"),
                     ("control.tar.xz", lzma.compress(tar_of([("./control", b"Package: acme\nVersion: 1.0\n")]))),
                     ("data.tar.xz", lzma.compress(tar_of([("./usr/", None), ("./usr/share/acme/core.txt", core), ("./usr/bin/acme", b"#!/bin/sh\n")])))])
        initrd = cpio_of([("etc", None), ("etc/fstab", b"# none\n"), ("init", b"#!/bin/sh\nexec /bin/sh\n"), ("bin", None), ("bin/sh", Link("busybox"))])
        disc = iso9660.write({"Release Notes for Acme 1.0.txt": para().encode(), "install/Setup Guide.txt": para().encode(),
                              "install/scripts/post-install.sh": b"#!/bin/sh\necho done\n"}, "ACME_1_0", T0)
        acme = {
            "README.md": ("# Acme %d\n\n" % seed + para()).encode(),
            "src/main.py": b"print('acme')\n",
            "src/util.py": ("# " + words(8) + "\n").encode(),
            "src/config/settings.ini": settings,
            "dist/app.zip": zip_of(app),
            "dist/app.tar.bz2": bz2.compress(app_tar),
            "dist/app.tar.xz": lzma.compress(app_tar),
            "dist/readme.txt.gz": gzip_of(para().encode(), name="readme.txt"),
            "pkg/acme_1.0_all.deb": deb,
            "pkg/initrd.cpio": initrd,
            "docs/manual.pdf": pdf_of(["Acme 1.0 manual", words(8), "support code " + canary]),
            "media/disc.iso": disc,
            "extras/report.txt": zip_of([("inner/notes.txt", para().encode())]),   # a zip under a .txt name
            "latest": Link("dist/app.zip"),
        }
        if _zstd:
            acme["data/metrics.zst"] = _zstd.compress(("\n".join("%d,%d" % (i, r.randint(0, 999)) for i in range(400)) + "\n").encode())

        payload = tar_of([("tools/", None), ("tools/dropper.txt", dropper)])
        invoice = zip_of([("invoice/", None), ("invoice/core.txt", core), ("invoice/payload.tar.gz", gzip_of(payload, name="payload.tar"))])
        nest = b"the innermost file, level 10\n"
        for level in range(10, 0, -1):
            nest = zip_of([("level-%d.txt" % level, ("level %d of the nest\n" % level).encode()), ("next.zip" if level < 10 else "end.txt", nest)])
        odd = tar_of([("odd/", None), ("odd/README", b"upper\n"), ("odd/readme", b"lower\n"), ("../../escape.txt", b"climbed out\n"),
                      ("/tmp/absolute.txt", b"absolute\n"), ("odd/up", Link("../../../etc/passwd")), ("odd/ok-link", Link("README")),
                      ("odd/tty", ("chr", 4, 1)), ("odd/hard", ("hardlink", "odd/README")), ("odd/dup.txt", b"first\n"), ("odd/dup.txt", b"second\n")])
        mailbox = {
            "inbox/msg-0001.eml": eml_of("Invoice 0001", "Please find the invoice attached.\nRef: %s\n" % canary, [("invoice.zip", invoice)]),
            "inbox/msg-0002.eml": eml_of("Key rotation", "The old key, for the record:\n-----BEGIN RSA PRIVATE KEY-----\n(redacted)\n-----END RSA PRIVATE KEY-----\n"),
            "attachments/blob.b64": base64.encodebytes(tar_of([("b64/hello.txt", b"hello from base64\n")])),
            "quarantine/bomb.zip": zip_of([("zeros.bin", b"\0" * (16 << 20))]),
            "quarantine/broken.gz": gzip_of(para(40).encode())[:200],
            "quarantine/nest.zip": nest,
            "quarantine/odd.tar": odd,
            "quarantine/dupes.zip": zip_of([("a.txt", b"one\n"), ("a.txt", b"two\n"), ("Notes.TXT", b"x\n"), ("notes.txt", b"y\n")]),
            "big/capture.bin": r.randbytes(2 << 20),
        }
        self.collections = {"acme-release": acme, "mailbox": mailbox}
        # what changes in a collection before it is submitted again: a file added (a hotfix archive), one changed, one deleted
        self.changed = "acme-release"
        self.changes = {"dist/hotfix.zip": zip_of([("hotfix/patch.txt", ("hotfix for seed %d\n" % seed + para(3)).encode())]),
                        "README.md": ("# Acme %d, revised\n\n" % seed + para()).encode(), "src/util.py": None}
        self.priority = {"mailbox": 150}
        self.bad = [hashlib.sha256(dropper).hexdigest()]
        self.later = hashlib.sha256(core).hexdigest()
        self._tooled = False

    def add_tool_files(self, workdir):
        """The two files made with tools, where the tools are installed."""
        if self._tooled:
            return
        self._tooled = True
        acme = self.collections["acme-release"]
        a7 = sevenzip_of([("archive/readme.txt", b"inside a 7z\n"), ("archive/data/core.txt", self.core)], workdir)
        if a7:
            acme["media/archive.7z"] = a7
        img = ext_image_of([("etc/hostname", b"acme-build\n"), ("home/builder/notes.txt", b"build notes\n"),
                            ("home/builder/deleted-secret.txt", ("removed, but still on disk: %s\n" % self.canary).encode())], workdir)
        if img:
            acme["images/disk.img"] = img

    def apply_changes(self, dest):
        """Changes the collection written at dest (that of `changed`) where it is."""
        _apply(self.changes, dest)

    def write(self, name, dest):
        """Writes collection `name` as a directory tree at dest (which must not exist), every mtime fixed."""
        for rel, data in sorted(self.collections[name].items()):
            p = os.path.join(dest, rel)
            os.makedirs(os.path.dirname(p), exist_ok=True)
            if isinstance(data, Link):
                os.symlink(data.target, p)
            else:
                with open(p, "wb") as f:
                    f.write(data)
                os.utime(p, (T0, T0))
        for d, dirs, _ in os.walk(dest):
            for n in dirs:
                os.utime(os.path.join(d, n), (T0, T0))
        os.utime(dest, (T0, T0))


def _apply(changes, dest):
    t = T0 + 86400    # a day later
    for rel, data in sorted(changes.items()):
        p = os.path.join(dest, rel)
        if data is None:
            os.unlink(p)
            continue
        os.makedirs(os.path.dirname(p), exist_ok=True)
        with open(p, "wb") as f:
            f.write(data)
        os.utime(p, (t, t))


def build(seed, workdir=None):
    """The corpus of `seed` with the tool-made files added (made in a scratch directory under workdir)."""
    c = Corpus(seed)
    tmp = tempfile.mkdtemp(dir=workdir, prefix="corpus-")
    try:
        c.add_tool_files(tmp)
    finally:
        shutil.rmtree(tmp, ignore_errors=True)
    return c
