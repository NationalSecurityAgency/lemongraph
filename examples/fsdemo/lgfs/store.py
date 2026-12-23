"""The content-addressed store every byte goes through: OUT/ab/abcdef... by sha256, in a collection's output directory.

Nothing is ever written under a name taken from an archive or a file system image, so a member called ../../x, an
absolute path, a link or a device cannot reach outside the store: they are recorded in the graph, never followed."""
import hashlib
import os
import tempfile

from lgdemo.runner import Fail

CHUNK = 1 << 16


class TooBig(Fail):
    pass


class Store:
    def __init__(self, root):
        self.root = root
        os.makedirs(root, exist_ok=True)

    def path(self, sha256):
        return os.path.join(self.root, sha256[:2], sha256)

    def open(self, sha256):
        return open(self.path(sha256), "rb")

    def head(self, sha256, n):
        with self.open(sha256) as f:
            return f.read(n)

    def size(self, sha256):
        return os.path.getsize(self.path(sha256))

    def put(self, stream, limit=None, every=None):
        """Copies a binary stream into the store, hashing md5, sha1 and sha256 in the same pass. Returns
        {"sha256", "sha1", "md5", "size"}. `limit` caps the bytes taken (TooBig beyond it); `every(n)` is called after
        each chunk with the bytes so far (a lease touch, a throttle)."""
        hs = [hashlib.md5(), hashlib.sha1(), hashlib.sha256()]
        fd, tmp = tempfile.mkstemp(dir=self.root, prefix=".in-")
        n = 0
        try:
            with os.fdopen(fd, "wb") as out:
                while True:
                    b = stream.read(CHUNK)
                    if not b:
                        break
                    n += len(b)
                    if limit is not None and n > limit:
                        raise TooBig("more than %d bytes out" % limit)
                    for h in hs:
                        h.update(b)
                    out.write(b)
                    if every:
                        every(n)
            md5, sha1, sha256 = (h.hexdigest() for h in hs)
            dest = self.path(sha256)
            os.makedirs(os.path.dirname(dest), exist_ok=True)
            os.replace(tmp, dest)   # the same bytes again replace themselves
            tmp = None
            return {"sha256": sha256, "sha1": sha1, "md5": md5, "size": n}
        finally:
            if tmp:
                os.unlink(tmp)

    def put_bytes(self, data):
        import io
        return self.put(io.BytesIO(data))
