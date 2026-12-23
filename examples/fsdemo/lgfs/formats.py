"""The containers and encodings the demo understands with the standard library alone. An unpacker lists a blob's
members (tree.Member) for tree.build; a converter decodes a single stream into one new blob.

Every reader works on the stored copy and never writes anywhere but the store. Errors that say the data is broken or
hostile become Fail, so the task ends in `error` with the reason in its details."""
import base64
import binascii
import bz2
import calendar
import email
import email.policy
import gzip
import io
import lzma
import mimetypes
import stat
import struct
import tarfile
import zipfile
import zlib

from lgdemo.runner import Fail

from .tree import Member

try:
    from compression import zstd as _zstd   # Python 3.14+
except ImportError:
    _zstd = None


def _kind(mode):
    for test, kind in ((stat.S_ISREG, "file"), (stat.S_ISDIR, "dir"), (stat.S_ISLNK, "symlink"), (stat.S_ISCHR, "device"),
                       (stat.S_ISBLK, "device"), (stat.S_ISFIFO, "fifo"), (stat.S_ISSOCK, "socket")):
        if test(mode):
            return kind
    return "other"


# ---- unpackers: (ctx, sha256) -> (declared bytes out or None, iterable of Member)

def zip_members(ctx, sha):
    try:
        zf = zipfile.ZipFile(ctx.store.path(sha))
        infos = zf.infolist()
    except (zipfile.BadZipFile, OSError) as e:
        raise Fail("not a readable zip: %s" % e)

    def members():
        with zf:
            for zi in infos:
                mode = zi.external_attr >> 16
                meta = {"mtime": calendar.timegm(zi.date_time + (0, 0, 0)), "mode": stat.S_IMODE(mode) or None}
                if zi.flag_bits & 1:
                    yield Member(zi.filename, "file", size=zi.file_size, encrypted=True, **meta)
                elif stat.S_ISLNK(mode):
                    yield Member(zi.filename, "symlink", target=zf.read(zi).decode("utf-8", "replace"), **meta)
                elif zi.is_dir():
                    yield Member(zi.filename, "dir", **meta)
                else:
                    yield Member(zi.filename, "file", opener=lambda zi=zi: _zip_open(zf, zi), size=zi.file_size, **meta)
    return sum(zi.file_size for zi in infos), members()


def _zip_open(zf, zi):
    try:
        return zf.open(zi)
    except (zipfile.BadZipFile, NotImplementedError, zlib.error) as e:
        raise Fail("zip member %r: %s" % (zi.filename, e))


def tar_members(ctx, sha):
    try:
        tf = tarfile.open(ctx.store.path(sha), "r:")
        infos = tf.getmembers()
    except (tarfile.TarError, OSError) as e:
        raise Fail("not a readable tar: %s" % e)

    def members():
        with tf:
            for ti in infos:
                meta = {"mtime": ti.mtime, "mode": ti.mode, "uid": ti.uid, "gid": ti.gid}
                if ti.isreg():
                    yield Member(ti.name, "file", opener=lambda ti=ti: tf.extractfile(ti), size=ti.size, **meta)
                elif ti.isdir():
                    yield Member(ti.name, "dir", **meta)
                elif ti.issym():
                    yield Member(ti.name, "symlink", target=ti.linkname, **meta)
                elif ti.islnk():
                    yield Member(ti.name, "hardlink", target=ti.linkname, **meta)
                elif ti.ischr() or ti.isblk():
                    yield Member(ti.name, "device", major=ti.devmajor, minor=ti.devminor, **meta)
                elif ti.isfifo():
                    yield Member(ti.name, "fifo", **meta)
                else:
                    yield Member(ti.name, "other", **meta)
    return sum(ti.size for ti in infos if ti.isreg()), members()


def ar_members(ctx, sha):
    """Unix ar (a .deb is one): 60-byte headers; GNU long names in a "//" member, BSD ones inline after "#1/"."""
    with ctx.store.open(sha) as f:
        data = f.read()
    if not data.startswith(b"!<arch>\n"):
        raise Fail("not an ar archive")
    out, longnames, off = [], b"", 8
    while off + 60 <= len(data):
        h = data[off:off + 60]
        if h[58:60] != b"`\n":
            raise Fail("ar header at %d is damaged" % off)
        name, size = h[:16].rstrip(b" "), int(h[48:58].strip() or 0)
        mtime, mode = int(h[16:28].strip() or 0), int(h[40:48].strip() or b"0", 8)
        body = data[off + 60:off + 60 + size]
        if len(body) < size:
            raise Fail("ar member at %d is cut short" % off)
        off += 60 + size + (size & 1)
        if name == b"//":
            longnames = body
            continue
        if name in (b"/", b"/SYM64/"):
            continue
        if name.startswith(b"#1/"):
            n = int(name[3:])
            name, body = body[:n].rstrip(b"\0"), body[n:]
        elif name.startswith(b"/") and name[1:].isdigit():
            i = int(name[1:])
            name = longnames[i:longnames.index(b"/\n", i)]
        elif name.endswith(b"/"):
            name = name[:-1]
        out.append(Member(name, "file", opener=lambda b=body: io.BytesIO(b), size=len(body), mtime=mtime, mode=stat.S_IMODE(mode)))
    return sum(m.size for m in out), out


def cpio_members(ctx, sha):
    """cpio "newc" (070701) and "crc" (070702): 110-byte ASCII headers, names and data padded to 4 bytes."""
    with ctx.store.open(sha) as f:
        data = f.read()
    out, off = [], 0
    while True:
        h = data[off:off + 110]
        if len(h) < 110 or h[:5] != b"07070":
            raise Fail("cpio header at %d is damaged" % off)
        fields = [int(h[6 + 8 * i:14 + 8 * i], 16) for i in range(13)]
        mode, uid, gid, mtime, size, namesize = fields[1], fields[2], fields[3], fields[5], fields[6], fields[11]
        name = data[off + 110:off + 110 + namesize].rstrip(b"\0")
        off = (off + 110 + namesize + 3) & ~3
        body = data[off:off + size]
        off = (off + size + 3) & ~3
        if name == b"TRAILER!!!":
            break
        if len(body) < size:
            raise Fail("cpio member %r is cut short" % name)
        kind = _kind(mode)
        meta = {"mtime": mtime, "mode": stat.S_IMODE(mode), "uid": uid, "gid": gid}
        if kind == "symlink":
            out.append(Member(name, kind, target=body.decode("utf-8", "replace"), **meta))
        elif kind == "file":
            out.append(Member(name, kind, opener=lambda b=body: io.BytesIO(b), size=size, **meta))
        else:
            out.append(Member(name, kind, **meta))
    return sum(m.size or 0 for m in out), out


def mime_members(ctx, sha):
    """An email: each leaf part is a member, named by its filename or part-N with an extension from its type."""
    with ctx.store.open(sha) as f:
        msg = email.message_from_binary_file(f, policy=email.policy.default)
    out = []
    for i, part in enumerate(p for p in msg.walk() if not p.is_multipart()):
        ctype = part.get_content_type()
        name = part.get_filename() or "part-%d%s" % (i + 1, mimetypes.guess_extension(ctype) or ".bin")
        try:
            body = part.get_payload(decode=True) or b""
        except (ValueError, binascii.Error) as e:
            raise Fail("part %d does not decode: %s" % (i + 1, e))
        out.append(Member(name, "file", opener=lambda b=body: io.BytesIO(b), size=len(body), content_type=ctype))
    return sum(m.size for m in out), out


# ---- converters: (ctx, sha256) -> (an opened stream of the decoded bytes, edge properties)

def gzip_name(head):
    """The original file name a gzip header may carry (FNAME), else None."""
    if len(head) < 10 or head[:2] != b"\x1f\x8b" or not head[3] & 0x08:
        return None
    off = 10
    if head[3] & 0x04:   # FEXTRA
        off += 2 + struct.unpack("<H", head[10:12])[0]
    end = head.find(b"\0", off)
    return head[off:end].decode("latin-1") if end > off else None


def gzip_stream(ctx, sha):
    name = gzip_name(ctx.store.head(sha, 4096))
    return gzip.open(ctx.store.path(sha), "rb"), ({"name": name} if name else {})


def bzip2_stream(ctx, sha):
    return bz2.open(ctx.store.path(sha), "rb"), {}


def xz_stream(ctx, sha):
    return lzma.open(ctx.store.path(sha), "rb"), {}


def zstd_stream(ctx, sha):
    return _zstd.open(ctx.store.path(sha), "rb"), {}


def base64_stream(ctx, sha):
    with ctx.store.open(sha) as f:
        text = b"".join(f.read().split())
    try:
        return io.BytesIO(base64.b64decode(text, validate=True)), {}
    except binascii.Error as e:
        raise Fail("not base64: %s" % e)


# errors a decoder raises on bad input, as opposed to a bug
DECODE_ERRORS = (EOFError, OSError, zlib.error, lzma.LZMAError, ValueError) + ((_zstd.ZstdError,) if _zstd else ())
