"""A small ISO 9660 writer with Joliet names, so the demo's generated input can hold a disc image without an authoring
tool. It writes what readers need and nothing more: a primary volume with 8.3 names, a Joliet volume with the real
names (up to 64 characters), both trees sharing the file data. A directory must fit in one 2048-byte sector, which the
demo's small trees do.

  image = write({"docs/Read me first.txt": b"...", "src/a.c": b"..."}, "DEMO", mtime)"""
import re
import struct
import time

SECTOR = 2048


def both16(n):
    return struct.pack("<H", n) + struct.pack(">H", n)


def both32(n):
    return struct.pack("<I", n) + struct.pack(">I", n)


def _date7(t):
    g = time.gmtime(t)
    return bytes([g.tm_year - 1900, g.tm_mon, g.tm_mday, g.tm_hour, g.tm_min, g.tm_sec, 0])


def _date17(t):
    return time.strftime("%Y%m%d%H%M%S", time.gmtime(t)).encode() + b"00\x00"


class _Dir:
    def __init__(self, name, parent):
        self.name, self.parent, self.dirs, self.files = name, parent, {}, {}
        self.num, self.sector, self.names = 0, {}, {}


def _tree(files):
    root = _Dir("", None)
    for path, data in sorted(files.items()):
        *dirs, base = path.split("/")
        d = root
        for p in dirs:
            d = d.dirs.setdefault(p, _Dir(p, d))
        d.files[base] = data
    return root


def _walk(root):
    """Directories breadth first, children in name order: the path table's order."""
    out, todo = [], [root]
    while todo:
        d = todo.pop(0)
        out.append(d)
        todo += [d.dirs[k] for k in sorted(d.dirs)]
    return out


def _short(name, is_dir, taken):
    """An 8.3 d-character name, unique in its directory."""
    up = re.sub(r"[^A-Z0-9_.]", "_", name.upper())
    stem, _, ext = (up, "", "") if is_dir else up.rpartition(".") if "." in up else (up, "", "")
    stem, ext = stem.replace(".", "_")[:8] or "_", ext[:3]
    n, cand = 1, stem
    while (cand, ext) in taken:
        suffix = "~%d" % n
        cand, n = stem[:8 - len(suffix)] + suffix, n + 1
    taken.add((cand, ext))
    return cand if is_dir else "%s.%s;1" % (cand, ext)


def _record(ident, sector, size, is_dir, t):
    n = len(ident)
    rec = struct.pack("<BB", 33 + n + (1 - n % 2), 0) + both32(sector) + both32(size) + _date7(t) + bytes([2 if is_dir else 0, 0, 0]) + both16(1) + bytes([n]) + ident
    return rec + (b"\0" if n % 2 == 0 else b"")


def write(files, volume, t):
    root = _tree(files)
    dirs = _walk(root)
    for i, d in enumerate(dirs):
        d.num = i + 1
    joliet = lambda s: s.encode("utf-16-be")  # noqa: E731
    # names per tree: (primary identifier, Joliet identifier) of each child
    for d in dirs:
        taken = set()
        d.names = {("d", k): (_short(k, True, taken).encode(), joliet(k[:64])) for k in sorted(d.dirs)}
        d.names.update({("f", k): (_short(k, False, taken).encode(), joliet(k[:62] + ";1")) for k in sorted(d.files)})

    def path_table(which, big):
        out = b""
        for d in dirs:
            ident = b"\0" if d.parent is None else d.parent.names[("d", d.name)][which]
            loc = d.sector[which]
            out += struct.pack("<BB", len(ident), 0) + struct.pack(">I" if big else "<I", loc) + struct.pack(">H" if big else "<H", d.parent.num if d.parent else 1) + ident
            out += b"\0" if len(ident) % 2 else b""
        return out

    # layout: system area, PVD, SVD, terminator, four path tables, the primary then Joliet directories, then the files
    sector = 23
    for which in (0, 1):
        for d in dirs:
            d.sector[which] = sector
            sector += 1
    data_at = {}
    for d in dirs:
        for k in sorted(d.files):
            data_at[(d.num, k)] = sector
            sector += max(1, -(-len(d.files[k]) // SECTOR))
    total = sector

    def dir_extent(d, which):
        parent = d.parent or d
        out = _record(b"\0", d.sector[which], SECTOR, True, t) + _record(b"\1", parent.sector[which], SECTOR, True, t)
        for (kind, k), idents in sorted(d.names.items(), key=lambda x: x[1][which]):
            if kind == "d":
                out += _record(idents[which], d.dirs[k].sector[which], SECTOR, True, t)
            else:
                out += _record(idents[which], data_at[(d.num, k)], len(d.files[k]), False, t)
        if len(out) > SECTOR:
            raise ValueError("directory %r does not fit in one sector" % d.name)
        return out.ljust(SECTOR, b"\0")

    def descriptor(kind, which):
        tables = [path_table(which, False), path_table(which, True)]
        def pad(s, n):   # a text field: UCS-2 padded with UCS-2 spaces in the Joliet descriptor, ASCII spaces in the primary
            return (s.encode("utf-16-be") + b"\0 " * n)[:n] if which else s.encode().ljust(n, b" ")
        vd = bytes([kind]) + b"CD001\x01\0" + pad("", 32) + pad(volume, 32) + b"\0" * 8 + both32(total)
        vd += (b"%/E" if which else b"").ljust(32, b"\0")
        vd += both16(1) + both16(1) + both16(SECTOR) + both32(len(tables[0]))
        vd += struct.pack("<II", 19 + 2 * which, 0) + struct.pack(">II", 20 + 2 * which, 0)
        vd += _record(b"\0", root.sector[which], SECTOR, True, t)
        vd += pad("", 128) * 4 + pad("", 37) * 3 + _date17(t) * 2 + b"0" * 16 + b"\0" + _date17(t) + b"\x01\0"
        return vd.ljust(SECTOR, b"\0"), tables

    pvd, ptab = descriptor(1, 0)
    svd, jtab = descriptor(2, 1)
    out = bytearray(b"\0" * SECTOR * 16)
    out += pvd + svd + (b"\xffCD001\x01").ljust(SECTOR, b"\0")
    for tab in ptab + jtab:
        if len(tab) > SECTOR:
            raise ValueError("path table does not fit in one sector")
        out += tab.ljust(SECTOR, b"\0")
    for which in (0, 1):
        for d in dirs:
            out += dir_extent(d, which)
    for d in dirs:
        for k in sorted(d.files):
            b = d.files[k]
            out += b + b"\0" * (max(1, -(-len(b) // SECTOR)) * SECTOR - len(b))
    assert len(out) == total * SECTOR
    return bytes(out)
