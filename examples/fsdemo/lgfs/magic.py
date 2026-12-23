"""What a blob is, from its bytes alone: a table of signatures at fixed offsets, then a few heuristics (an email, base64,
text). The extension is a property of a name, not of the bytes, so it is not looked at here; the graph has both, and a
name whose extension disagrees with its blob's magic is one query away."""
import re
import struct

HEAD = 0x8800   # enough for every signature below (ISO 9660's is at 0x8001)

MIME = {
    "zip": "application/zip", "tar": "application/x-tar", "gzip": "application/gzip", "bzip2": "application/x-bzip2",
    "xz": "application/x-xz", "zstd": "application/zstd", "7z": "application/x-7z-compressed", "ar": "application/x-archive",
    "cpio": "application/x-cpio", "iso": "application/x-iso9660-image", "ext": "application/x-ext-image",
    "mbr": "application/x-disk-image", "pdf": "application/pdf", "eml": "message/rfc822", "base64": "text/plain",
    "text": "text/plain", "empty": "application/x-empty", "binary": "application/octet-stream",
}

_B64 = re.compile(rb"^[A-Za-z0-9+/\r\n]+={0,2}\s*$")
_HEADER = re.compile(rb"^[A-Za-z][A-Za-z0-9-]*: ")


def _mbr(b):
    """An MBR: the 0x55AA signature and a partition table whose entries are empty or plausible. A FAT boot sector has
    the signature too, so a jump instruction at the start says it is not one."""
    if len(b) < 512 or b[510:512] != b"\x55\xaa" or b[0] in (0xEB, 0xE9):
        return False
    parts = [b[446 + 16 * i:462 + 16 * i] for i in range(4)]
    used = [p for p in parts if p[4] != 0]
    return bool(used) and all(p[0] in (0, 0x80) and struct.unpack("<I", p[12:16])[0] > 0 for p in used)


def _text(b):
    try:
        s = b.decode("utf-8")
    except UnicodeDecodeError as e:
        if e.start < len(b) - 4:   # a character cut by the end of the head is fine
            return False
        s = b[:e.start].decode("utf-8")
    return all(c.isprintable() or c in "\t\r\n\f" for c in s)


def detect(b):
    """The magic name of a blob from its first HEAD bytes."""
    if not b:
        return "empty"
    if b.startswith(b"PK\x03\x04") or b.startswith(b"PK\x05\x06"):
        return "zip"
    if b.startswith(b"\x1f\x8b"):
        return "gzip"
    if b.startswith(b"BZh") and b[3:4].isdigit():
        return "bzip2"
    if b.startswith(b"\xfd7zXZ\x00"):
        return "xz"
    if b.startswith(b"\x28\xb5\x2f\xfd"):
        return "zstd"
    if b.startswith(b"7z\xbc\xaf\x27\x1c"):
        return "7z"
    if b.startswith(b"!<arch>\n"):
        return "ar"
    if b.startswith(b"070701") or b.startswith(b"070702"):
        return "cpio"
    if b.startswith(b"%PDF-"):
        return "pdf"
    if b[257:262] == b"ustar":
        return "tar"
    if b[0x8001:0x8006] == b"CD001":
        return "iso"
    if b[0x438:0x43A] == b"\x53\xef":
        return "ext"
    if _mbr(b):
        return "mbr"
    if not _text(b):
        return "binary"
    lines = b.split(b"\n", 20)
    if sum(1 for l in lines[:10] if _HEADER.match(l)) >= 3 and re.search(rb"(?im)^(from|message-id|mime-version):", b):
        return "eml"
    whole = len(b) < HEAD   # else the head may end anywhere in the text
    if len(b) >= 64 and _B64.match(b) and (not whole or len(b"".join(b.split())) % 4 == 0):
        return "base64"
    return "text"
