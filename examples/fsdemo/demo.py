#!/usr/bin/env python3
"""The lg file triage demo: collections of files are hashed, typed and unpacked recursively by lg adapters, entirely
offline. A collection is a directory, read where it is; each is a job of its own.

The demo makes two collections from --seed (lgfs/corpus.py), submits them the way submit.py does, and works them to the
end. Then it adds a hash to the known-bad list and re-runs the blobs through the hash-set adapter; changes a collection
(a file added, one changed, one deleted) and submits it again; and prints what the graph shows.

  python3 examples/fsdemo/demo.py                        # needs an lgd (see --lgd); prints what the graph shows
  python3 examples/fsdemo/demo.py --open --slow 0.2      # the view page in your browser while it runs, then until Ctrl-C
  python3 examples/fsdemo/demo.py --serve                # and keep working what submit.py submits, until Ctrl-C
  python3 examples/fsdemo/demo.py --keep                 # leave lgd, the collections and their output, to explore afterwards
"""
import argparse
import os
import shutil
import signal
import sys
import tempfile
import threading
import time
import webbrowser

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path[:0] = [HERE, os.path.join(os.path.dirname(HERE), "common")]
from lgdemo.client import LG, find_lgd, start_lgd  # noqa: E402
from lgdemo.runner import run_until_idle  # noqa: E402
from lgdemo.server import serve  # noqa: E402
from lgfs import collection, corpus, facts  # noqa: E402
from lgfs.adapters import ADAPTERS, MISSING, Ctx  # noqa: E402
from lgfs.tree import Limits  # noqa: E402

OPERATOR = "fsdemo operator"


FLOWS = {n: a.flow for n, a in ADAPTERS.items()}


class Demo:
    """The collections, their output directories and their jobs, and the steps of a run."""

    def __init__(self, lg, root, seed, slow=0.0, read_rate=None, notice=print, view=None):
        """`view`: the view server's config, whose `jobs` list follows the demo's jobs."""
        self.lg, self.root, self.seed, self.slow, self.notice, self.view = lg, root, seed, slow, notice, view
        self.dirs, self.outs = os.path.join(root, "collections"), os.path.join(root, "out")
        os.makedirs(os.path.join(root, "scratch"), exist_ok=True)
        self.ctx = Ctx(Limits(), read_rate)
        self.corpus = corpus.build(seed, os.path.join(root, "scratch"))
        self.jobs = {}          # collection -> job, in submission order
        self.submissions = {}   # collection -> [(the body submit wrote, the directory)], for the test's crawl

    def out(self, name):
        """Where collection `name`'s derived files land."""
        return os.path.join(self.outs, name)

    def submit(self, name):
        src = os.path.join(self.dirs, name)
        # the output directory the first time only: a later submission goes where the job's meta says
        job, body, counts = collection.submit(self.lg, src, None if name in self.jobs else self.out(name), FLOWS, {"hashset": {"bad": self.corpus.bad}},
                                              priority=self.corpus.priority.get(name))
        if body:
            self.submissions.setdefault(name, []).append((body, src))
        new = name not in self.jobs
        self.jobs[name] = job
        self.notice("collection %-14s job %s: %s" % (name, job, ", ".join("%d %s" % (n, k) for k, n in counts.items() if n) or "no change"))
        if new:
            self.notice("  read from %s\n  output in %s" % (src, self.out(name)))
        if new and self.view is not None:
            self.view["jobs"].append({"job": job, "label": name})
        return counts

    def deliver(self):
        """Writes the generated collections and submits them, the second while the first is still waiting to be worked:
        its higher priority takes it first."""
        for name in self.corpus.collections:
            self.corpus.write(name, os.path.join(self.dirs, name))
            self.submit(name)
            time.sleep(self.slow)

    def work(self):
        return run_until_idle(self.lg, self.ctx, ADAPTERS, slow=self.slow)

    def rerun(self):
        """The known-bad list grows by one hash (a file that turned out to be bad): every collection's job gets it, with
        who and why, and its blobs are run through the hash-set adapter again. Nothing is unpacked twice."""
        for name, job in self.jobs.items():
            self.lg.configure(job, {"hashset": {"bad": [self.corpus.later]}}, actor=OPERATOR, reason="a hash reported bad after the run")
            self.lg.inject(job, "hashset", "")
        return self.work()

    def change(self):
        """A collection changes where it is (a file added, one changed, one deleted) and is submitted again: only what is
        new or changed is hashed, and the deleted file's entry is marked gone."""
        name = self.corpus.changed
        self.corpus.apply_changes(os.path.join(self.dirs, name))
        self.submit(name)
        return self.work()

    def refresh_view(self):
        """Every fsdemo job lgd has, for the view's picker: collections submit.py added appear too."""
        if self.view is None:
            return
        have = {j["job"] for j in self.view["jobs"]}
        for s in self.lg.job_summaries(meta=("app", "collection")):
            m = s.get("meta", {})
            if m.get("app") == collection.APP and s["job"] not in have:
                self.view["jobs"].append({"job": s["job"], "label": m.get("collection", s["job"])})
                self.jobs.setdefault(m.get("collection", s["job"]), s["job"])


def follow(lg, jobs, stop, out=print):
    """Prints findings as they land, from each job's change feed (GET /lg/job/{job}/delta)."""
    pos, rules = {}, {}
    while not stop():
        for name, job in list(jobs.items()):
            try:
                head, items = lg.delta(job, pos.get(job, 0), wait=0)
            except Exception:
                continue
            pos[job] = head.get("pos", pos.get(job, 0))
            for flags, ent in items:
                if not flags & 1 or flags & 4:
                    continue
                if ent.get("type") == "entry" and ent.get("issues"):
                    out("  %-12s %s: %s" % (name, ", ".join(ent["issues"]), ent.get("name") or ent.get("path")))
                elif ent.get("type") == "blob" and ent.get("known") == "bad":
                    out("  %-12s known bad: %s" % (name, ent["value"][:16]))
                elif ent.get("type") == "rule" and (job, ent["value"]) not in rules:
                    rules[(job, ent["value"])] = True
                    out("  %-12s rule %s matched" % (name, ent["value"]))
        time.sleep(0.3)


def report(lg, demo):
    for name, job in demo.jobs.items():
        by = {}
        for c in lg.query(job, "n()"):
            by[c[0]["type"]] = by.get(c[0]["type"], 0) + 1
        print("\n== %s (job %s): %s" % (name, job, ", ".join("%d %s" % (n, t) for t, n in sorted(by.items()))))
        print("containers unpacked:")
        for c in lg.query(job, "n(type='blob')->e(type=['root','partition'])->n()"):
            loc = facts.where(lg, job, c[0]["value"])
            print("  %-6s %s" % (c[0]["magic"], facts.show(loc[0]) if loc else c[0]["value"][:16]))
        print("found in more than one place:")
        for sha, entries in sorted(facts.converged(lg, job).items()):
            print("  %s" % sha[:12])
            for e in entries:
                print("    " + facts.show(facts.locate(lg, job, e)))
        print("extension and content disagree:")
        for entry, ext, m in facts.mismatches(lg, job):
            print("  %s: .%s but %s" % (facts.show(facts.locate(lg, job, entry)), ext, m))
        print("odd names and links:")
        for entry, iss, target in facts.issues(lg, job):
            print("  %s: %s%s" % (facts.show(facts.locate(lg, job, entry)), ", ".join(iss), " -> " + target if target else ""))
        print("left packed, nested too deep:")
        for sha, m, d in facts.too_deep(lg, job):
            print("  %s %s at depth %d" % (m, sha[:12], d))
        print("rule matches:")
        for c in lg.query(job, "n(type='blob')->e(type='matches')->n(type='rule')"):
            loc = facts.where(lg, job, c[0]["value"])
            print("  %-15s %s" % (c[2]["value"], facts.show(loc[0]) if loc else c[0]["value"][:16]))
        print("submitted again: gone since, and files read in more than one version:")
        for path, since in facts.gone(lg, job):
            print("  %s gone since %s" % (path, since))
        for path, vs in sorted(facts.versions(lg, job).items()):
            print("  %s: %s" % (path, ", then ".join("%s (%s)%s" % (sha[:12], m, " current" if cur else "") for m, sha, cur in vs)))
        print("tasks that did not simply succeed:")
        for t in lg.tasks(job):
            if t["retries"] or t["state"] != "done" or t["details"]:
                print("  %-9s %-5s retries=%d %s" % (t["adapter"], t["state"], t["retries"], t["details"] or ""))
        print("settings changes:")
        for ch in lg.changes(job):
            print("  txn %-4d %-15s %-35s %s" % (ch["txn"], ch.get("actor", "-"), ch.get("reason", "-"), ", ".join(ch["changes"])))
    print("\nknown-bad content, across every collection (one query over all jobs):")
    names = {j: n for n, j in demo.jobs.items()}
    for job, chains in facts.everywhere(lg, "n(type='blob',known='bad')").items():
        for c in chains:
            for loc in facts.where(lg, job, c[0]["value"]):
                print("  %-12s %s" % (names.get(job, job), facts.show(loc)))


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--seed", type=int, default=1, help="the collections to generate (default 1)")
    ap.add_argument("--lgd", default="lgd", help="the lgd to start: a path, or a name the newer of build-lto/NAME and build/NAME, else NAME on PATH (default lgd)")
    ap.add_argument("--lg", help="use this running lgd instead of starting one")
    ap.add_argument("--keep", action="store_true", help="leave the started lgd, the collections and their output at the end")
    ap.add_argument("--serve", action="store_true", help="serve the view page; after the run, keep serving it and working what submit.py submits, until Ctrl-C")
    ap.add_argument("--open", action="store_true", help="--serve, and open the view page in the default browser")
    ap.add_argument("--port", type=int, default=0, help="the view page's port with --serve (default: any free one)")
    ap.add_argument("--slow", type=float, default=0.0, metavar="S", help="hold every adapter answer back S seconds, to watch the graph grow")
    ap.add_argument("--read-rate", type=float, metavar="B", help="read submitted files at most B bytes a second (the hasher then renews its lease)")
    a = ap.parse_args()
    a.serve = a.serve or a.open
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(1))   # so a terminated run still stops its lgd
    if MISSING:
        print("left out (tools not installed): " + "; ".join("%s needs %s" % (k, ", ".join(v)) for k, v in sorted(MISSING.items())))
    proc = None
    root = tempfile.mkdtemp(prefix="lg-fsdemo-")
    url = a.lg
    stop = threading.Event()
    try:
        if not url:
            lgd = find_lgd(a.lgd)
            print("lgd:", lgd)
            os.makedirs(os.path.join(root, "lgd"))
            proc, url = start_lgd(lgd, os.path.join(root, "lgd"))
        lg = LG(url, "lg-fsdemo/0.1")
        config = {"lgd": url, "jobs": [], "label": "seed %d" % a.seed, "expect": {k: sorted(v) for k, v in facts.EXPECT.items()}}
        demo = Demo(lg, root, a.seed, a.slow, a.read_rate, view=config)
        if a.serve:
            _srv, view = serve(url, config, os.path.join(HERE, "view.html"), a.port)
            print("view:      %s/view/" % view, flush=True)
            print("inspector: %s/inspect/" % url, flush=True)
            if a.open:
                webbrowser.open(view + "/view/")
        threading.Thread(target=follow, args=(lg, demo.jobs, stop.is_set), daemon=True).start()
        demo.deliver()
        print("worked %d tasks" % demo.work())
        print("re-run after the known-bad list grew: %d tasks" % demo.rerun())
        print("after %s changed and was submitted again: %d tasks" % (demo.corpus.changed, demo.change()))
        time.sleep(0.5)    # the follower's last round
        report(lg, demo)
        if a.serve:
            print("\nserving the view and working submitted collections until Ctrl-C (python3 examples/fsdemo/submit.py IN OUT --lg %s)" % url, flush=True)
            try:
                while True:
                    demo.refresh_view()
                    demo.work()
                    time.sleep(0.5)
            except KeyboardInterrupt:
                pass
        if a.keep:
            if proc:
                print("lgd (pid %d) keeps running on %s, its data in %s" % (proc.pid, url, os.path.join(root, "lgd")))
            print("the collections are in %s, their output in %s" % (demo.dirs, demo.outs))
            proc = root = None
    finally:
        stop.set()
        if proc:
            proc.terminate()
            proc.wait()
        if root and not a.keep:
            shutil.rmtree(root, ignore_errors=True)


if __name__ == "__main__":
    main()
