"""The lgd routes the demos use, over the standard library, and a scratch lgd to run them against."""
import json
import os
import shutil
import socket
import subprocess
import time
import urllib.error
import urllib.parse
import urllib.request


# the repo these demos are in: its builds are preferred to an lgd on PATH
ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))


def find_lgd(lgd):
    """The lgd binary to start. A path is taken as it is. A bare name is the newer of the repo's build-lto/ and build/
    binaries of that name (both come from the same tree, so the newer one is the more recent code), else the one on PATH."""
    if os.sep in lgd:
        return lgd
    built = [p for p in (os.path.join(ROOT, d, lgd) for d in ("build-lto", "build")) if os.access(p, os.X_OK)]
    found = max(built, key=os.path.getmtime) if built else shutil.which(lgd)
    if not found:
        raise SystemExit("%s not found in build-lto/, build/ or on PATH: run `make` in the repo root" % lgd)
    return found


def start_lgd(lgd, datadir):
    """Start lgd on a free local port; returns (process, base URL) once it answers. The port is bound here and handed
    over open (--listen fd:N), so nothing can take it in between. `lgd` is a path or a name (find_lgd)."""
    lgd = find_lgd(lgd)
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        s.listen(128)
        port = s.getsockname()[1]
        proc = subprocess.Popen([lgd, "--dir", datadir, "--listen", "fd:%d" % s.fileno()], pass_fds=[s.fileno()],
                                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    url = "http://127.0.0.1:%d" % port
    for _ in range(100):
        try:
            urllib.request.urlopen(url + "/lg/status", timeout=1).read()
            return proc, url
        except OSError:
            time.sleep(0.1)
    proc.terminate()
    proc.wait()
    raise SystemExit("lgd did not start")


class HTTPError(Exception):
    def __init__(self, status, url, body=b""):
        super().__init__("HTTP %s for %s: %s" % (status, url, body[:200]))
        self.status = status


def _who(actor, reason):
    """The query string naming who made a settings write and why (both optional)."""
    q = urllib.parse.urlencode([(k, v) for k, v in (("actor", actor), ("reason", reason)) if v])
    return "?" + q if q else ""


class LG:
    """`agent` is the User-Agent the demo identifies itself with."""

    def __init__(self, base, agent="lg-demo/0.1"):
        self.base = base.rstrip("/")
        self.agent = agent

    def _req(self, method, path, body=None):
        data = None if body is None else json.dumps(body).encode()
        req = urllib.request.Request(self.base + path, data=data, method=method,
                                     headers={"User-Agent": self.agent, "Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=60) as r:
                raw = r.read()
                return r.status, (json.loads(raw) if raw else None), r.headers
        except urllib.error.HTTPError as e:
            raise HTTPError(e.code, self.base + path, e.read()) from None

    def claim(self, adapter, timeout, wait=0, config=(), meta=()):
        """(task header, records, location), or None when there is nothing to claim. `config` and `meta` name the job
        config and meta keys to copy into the task."""
        extra = "".join("&config=" + urllib.parse.quote(k) for k in config) + "".join("&meta=" + urllib.parse.quote(k) for k in meta)
        status, body, hdrs = self._req("POST", "/lg/adapter/%s?timeout=%g&wait=%d%s" % (urllib.parse.quote(adapter), timeout, wait, extra))
        if status == 204 or not body:
            return None
        return body[0], body[1:], hdrs["Location"]

    def report(self, location, body):
        return self._req("POST", location, body)[1]

    def touch(self, location):
        """Renew the task's lease; the answer is the task header."""
        return self._req("POST", location + "/touch")[1]

    def create_job(self, body, actor=None, reason=None):
        return self._req("POST", "/lg/manage/job" + _who(actor, reason), body)[1]["job"]

    def write(self, job, body, actor=None, reason=None):
        """Add data (and meta, config) to a job: POST /lg/manage/job/{job}."""
        return self._req("POST", "/lg/manage/job/%s%s" % (job, _who(actor, reason)), body)[1]

    def configure(self, job, body, actor=None, reason=None):
        """Merge into the job's config (enabled, priority, and the demo's own keys), recorded with who and why."""
        return self._req("POST", "/lg/manage/job/%s/config%s" % (job, _who(actor, reason)), body)[1]

    def changes(self, job):
        """Every row of the job's settings changes: who changed what, when and why."""
        out, cursor = [], None
        while True:
            page = self._req("GET", "/lg/manage/job/%s/changes?limit=1000" % job + ("&cursor=%s" % cursor if cursor else ""))[1]
            out += page[1:]
            cursor = page[0].get("cursor") if page[0].get("more") else None
            if not cursor:
                return out

    def job_summaries(self, meta=()):
        """A summary of every job (GET /lg/job?summary=true), each with the named `meta` keys it has."""
        out, cursor = [], None
        keys = "".join("&meta=" + urllib.parse.quote(k) for k in meta)
        while True:
            page = self._req("GET", "/lg/job?summary=true&limit=1000" + keys + ("&cursor=" + urllib.parse.quote(cursor) if cursor else ""))[1]
            out += page[1:]
            cursor = page[0].get("cursor") if page[0].get("more") else None
            if not cursor:
                return out

    def query_jobs(self, query):
        """One query over every job: {job: chains} for the jobs with a match (GET /lg/job/query, all pages)."""
        out, cursor, job = {}, None, None
        while True:
            path = "/lg/job/query?limit=100000&query=%s" % urllib.parse.quote(query) + ("&cursor=" + urllib.parse.quote(cursor) if cursor else "")
            page = self._req("GET", path)[1]
            for item in page[1:]:
                if isinstance(item, dict):
                    job = item["job"]
                    out.setdefault(job, [])
                else:
                    out[job].append(item)
            cursor = page[0].get("cursor") if page[0].get("more") else None
            if not cursor:
                return out

    def delta(self, job, pos, wait=0):
        """One page of what changed from transaction `pos` on: (header, items). The header's `pos` is the next cursor."""
        page = self._req("GET", "/lg/job/%s/delta?pos=%d&wait=%g" % (job, pos, wait))[1]
        return page[0], page[1:]

    def inject(self, job, adapter, filter_):
        return self._req("POST", "/lg/manage/job/%s/adapters/%s/inject" % (job, adapter), {"filter": filter_})[1]

    def query(self, job, query):
        """Every chain of an LGQL query: the arrays between the answer's header record and its trailer."""
        path = "/lg/job/%s/query?query=%s" % (job, urllib.parse.quote(query))
        answer = self._req("GET", path)[1]
        end = answer[-1]["end"]
        if "error" in end:   # ended early, after the first byte (the budget, say)
            raise HTTPError(200, self.base + path, json.dumps(end).encode())
        return answer[1:-1]

    def tasks(self, job):
        out, cursor = [], None
        while True:
            path = "/lg/job/%s/tasks?limit=1000" % job + ("&cursor=" + urllib.parse.quote(cursor) if cursor else "")
            page = self._req("GET", path)[1]
            out += page[1:]
            cursor = page[0].get("cursor") if page[0].get("more") else None
            if not cursor:
                return out
