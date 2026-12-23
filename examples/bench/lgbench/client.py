"""The scratch server, a small HTTP client for it, and the helpers every scenario shares."""
import http.client
import json
import math
import multiprocessing
import os
import shutil
import socket
import subprocess
import tempfile
import time
from urllib.parse import quote


def need(ok, msg):
    if not ok:
        raise SystemExit("bench: " + msg)


def say(fmt, *args):
    print(fmt % args if args else fmt, flush=True)


def pct(xs, p):
    xs = sorted(xs)
    return xs[max(0, math.ceil(len(xs) * p / 100) - 1)]


def encode(body):
    return json.dumps(body, separators=(",", ":")).encode()


class UnixConnection(http.client.HTTPConnection):
    def __init__(self, path, timeout):
        super().__init__("localhost", timeout=timeout)
        self.path = path

    def connect(self):
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.sock.settimeout(self.timeout)
        self.sock.connect(self.path)


class Lg:
    """One keep-alive connection. Not shared between processes: each worker opens its own."""

    def __init__(self, sock):
        self.conn = UnixConnection(sock, 600)

    def call(self, method, path, body=None, params=None, raw=False):
        headers = {}
        if body is not None:
            if not isinstance(body, bytes):
                body = encode(body)
            headers["Content-Type"] = "application/json"
        if params:
            path += "?" + "&".join("%s=%s" % (k, quote(str(v), safe="")) for k, v in params.items())
        self.conn.request(method, path, body=body, headers=headers)
        r = self.conn.getresponse()
        data = r.read()
        if not raw and data and "json" in r.getheader("content-type", ""):
            data = json.loads(data)
        return r.status, r, data

    def ok(self, method, path, body=None, params=None, what=None):
        st, r, data = self.call(method, path, body, params)
        need(st in (200, 201, 204), "%s: HTTP %s %s" % (what or path, st, data))
        return r, data


class Server:
    """A scratch lgd on a unix socket in a fresh directory under `scratch`; the directory goes when the block ends."""

    def __init__(self, lgd, scratch, extra, key=False):
        self.lgd, self.scratch, self.extra, self.key = lgd, scratch, list(extra), key
        self.dir = self.proc = None

    def __enter__(self):
        os.makedirs(self.scratch, exist_ok=True)
        self.dir = tempfile.mkdtemp(prefix="lg-bench-", dir=self.scratch)
        os.mkdir(self.dir + "/data")
        self.sock = self.dir + "/sock"
        if self.key:
            fd = os.open(self.dir + "/key", os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
            with os.fdopen(fd, "wb") as fh:
                fh.write(os.urandom(32))
            self.extra += ["--key-file", self.dir + "/key"]
        self.start()
        return self

    def client(self):
        return Lg(self.sock)

    def start(self):
        """Start lgd and wait until it answers; returns the seconds that took."""
        t0 = time.perf_counter()
        log = open(self.dir + "/lgd.log", "a")
        # The CLI parses this as unsigned long: one byte under 4 GiB also fits 32-bit builds.
        self.proc = subprocess.Popen([self.lgd, "--listen", "unix:" + self.sock, "--dir", self.dir + "/data",
                                      "--max-restore", str((1 << 32) - 1)] + self.extra, stdout=log, stderr=log)
        while self.proc.poll() is None:
            try:
                if self.client().call("GET", "/lg/status")[0] == 200:
                    return time.perf_counter() - t0
            except OSError:
                time.sleep(0.01)
        tail = open(self.dir + "/lgd.log").read()[-2000:]
        self.__exit__()
        raise SystemExit("bench: lgd did not start\n" + tail)

    def stop(self):
        if self.proc:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=30)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait()
            self.proc = None

    def restart(self):
        self.stop()
        if os.path.exists(self.sock):
            os.unlink(self.sock)
        return self.start()

    def __exit__(self, *exc):
        self.stop()
        if self.dir:
            shutil.rmtree(self.dir, ignore_errors=True)


def new_job(lg, body=None):
    _, r = lg.ok("POST", "/lg/manage/job", body if body is not None else {}, what="create job")
    return r["job"]


def job_status(lg, job):
    return lg.ok("GET", "/lg/job/%s/status" % job, what="status")[1]


def timed_posts(lg, job, bodies):
    """POST each (nodes, edges, body) to the job and time every request; returns the totals and batch percentiles."""
    lat, nodes, edges = [], 0, 0
    for nn, ne, body in bodies:
        t = time.perf_counter()
        lg.ok("POST", "/lg/manage/job/" + job, body, what="ingest")
        lat.append((time.perf_counter() - t) * 1000)
        nodes += nn
        edges += ne
    secs = sum(lat) / 1000
    return {"nodes": nodes, "edges": edges, "seconds": secs, "entities_per_s": (nodes + edges) / secs,
            "batch_ms_p50": pct(lat, 50), "batch_ms_p95": pct(lat, 95)}


class Refused(Exception):
    pass


def refusing(fn):
    """Wrap a request so that the server's work budget (422 LIMIT) raises Refused: a full scan may legitimately hit it."""
    def run():
        out = fn()
        if out[0] == 422 and isinstance(out[2], dict) and out[2].get("error") == "LIMIT":
            raise Refused(out[2].get("message", "LIMIT"))
        return out
    return run


def repeat(fn, secs, min_reps):
    """Run fn once to warm up, then at least min_reps times and for at least `secs`; returns the times in ms and the last answer."""
    fn()
    ms, out, t0 = [], None, time.perf_counter()
    while len(ms) < min_reps or (time.perf_counter() - t0 < secs and len(ms) < 1000):
        t = time.perf_counter()
        out = fn()
        ms.append((time.perf_counter() - t) * 1000)
    return ms, out


def _worker(fn, sock, kwargs, barrier, q, idx):
    try:
        lg = Lg(sock)
        barrier.wait()
        q.put((idx, True, fn(lg, **kwargs)))
    except BaseException as e:  # reported to the parent, which fails the run
        try:
            barrier.abort()
        except Exception:
            pass
        q.put((idx, False, "%s: %s" % (type(e).__name__, e)))


def run_parallel(sock, jobs):
    """Run [(fn, kwargs), ...] at once, each in its own process with its own connection, released together;
    fn(lg, **kwargs) returns its result. Returns the results in order."""
    ctx = multiprocessing.get_context("fork")
    barrier, q = ctx.Barrier(len(jobs)), ctx.Queue()
    procs = [ctx.Process(target=_worker, args=(fn, sock, kw, barrier, q, i)) for i, (fn, kw) in enumerate(jobs)]
    for p in procs:
        p.start()
    got = [q.get() for _ in procs]
    for p in procs:
        p.join()
    for _, good, res in got:
        need(good, "worker failed: %s" % res)
    return [res for _, _, res in sorted(got, key=lambda g: g[0])]
