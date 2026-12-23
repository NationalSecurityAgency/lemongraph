#!/usr/bin/env python3
"""End-to-end check of the file triage demo, run by `make check-fsdemo`: one seed always gives the same collections;
each collection's graph in lgd is exactly the one the same crawl gives in memory, over two submissions; the oddities
the demo is built to find are found; limits end tasks in error with the reason; the re-run flags a hash without
unpacking anything again; submitting again hashes only what is new or changed; the adapters cannot reach the network;
the view server answers.

  python3 examples/fsdemo/test_fsdemo.py [--lgd build/lgd]
  python3 examples/fsdemo/test_fsdemo.py --probe     # prints what this machine leaves out, nothing when nothing
"""
import argparse
import ast
import json
import os
import shutil
import sys
import tempfile
import time
import unittest
import urllib.error
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
COMMON = os.path.join(os.path.dirname(HERE), "common")
sys.path[:0] = [HERE, COMMON]
from demo import Demo  # noqa: E402
from lgdemo.client import LG, start_lgd  # noqa: E402
from lgdemo.runner import Fail, Retry  # noqa: E402
from lgdemo.server import serve  # noqa: E402
from lgfs import collection, corpus, crawl, facts  # noqa: E402
from lgfs.adapters import MISSING, Ctx, hash_file  # noqa: E402
from lgfs.magic import HEAD, detect  # noqa: E402
from lgfs.store import Store  # noqa: E402
from lgfs.tree import MAX_DEPTH, Limits, escapes, normalize  # noqa: E402

LGD = os.path.join(HERE, "..", "..", "build", "lgd")
NETWORK_MODULES = {"urllib", "http", "socket", "ssl", "ftplib", "smtplib", "requests"}
SCRATCH = None   # where the tests make their directories (default: the system's temporary directory)


def imports(path):
    with open(path) as f:
        tree = ast.parse(f.read())
    out = set()
    for n in ast.walk(tree):
        if isinstance(n, ast.Import):
            out |= {a.name.split(".")[0] for a in n.names}
        elif isinstance(n, ast.ImportFrom) and n.level == 0:
            out.add(n.module.split(".")[0])
    return out


class FakeJob:
    def __init__(self, source=None, store=None):
        self.task, self.config, self.meta = {"retries": 0}, {}, {"source": source, "store": store}

    def keepalive(self):
        pass


class Offline(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(dir=SCRATCH, prefix="lg-fsdemo-test-")

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_one_seed_one_corpus(self):
        a = corpus.build(1, self.tmp)
        time.sleep(1.1)     # a second later: a tool that stamps the time it ran would show here every time, not now and then
        b, c = corpus.build(1, self.tmp), corpus.build(2, self.tmp)
        self.assertTrue(a.collections == b.collections)     # not assertEqual: a difference would print megabytes
        self.assertFalse(a.collections == c.collections)

    def test_magic_of_every_generated_file(self):
        want = {"README.md": "text", "dist/app.zip": "zip", "dist/app.tar.bz2": "bzip2", "dist/app.tar.xz": "xz",
                "dist/readme.txt.gz": "gzip", "pkg/acme_1.0_all.deb": "ar", "pkg/initrd.cpio": "cpio", "docs/manual.pdf": "pdf",
                "media/disc.iso": "iso", "extras/report.txt": "zip", "data/metrics.zst": "zstd", "media/archive.7z": "7z",
                "images/disk.img": "mbr", "inbox/msg-0001.eml": "eml", "attachments/blob.b64": "base64", "quarantine/odd.tar": "tar",
                "big/capture.bin": "binary", "quarantine/broken.gz": "gzip"}
        c = corpus.build(1, self.tmp)
        files = {k: v for coll in c.collections.values() for k, v in coll.items() if not isinstance(v, corpus.Link)}
        for path, m in want.items():
            if path in files:
                self.assertEqual(detect(files[path][:HEAD]), m, path)
            else:
                self.assertIn("acme-release/" + path, corpus.missing())   # left out only for want of a tool

    def test_names(self):
        self.assertEqual(normalize("../../etc/x"), ("/etc/x", {"traversal"}))
        self.assertEqual(normalize("/abs/y"), ("/abs/y", {"absolute"}))
        self.assertEqual(normalize("a/./b/../c"), ("/a/c", set()))
        self.assertTrue(escapes("/a/l", "../../x"))
        self.assertFalse(escapes("/a/l", "../x"))
        self.assertTrue(escapes("/l", "/etc"))

    def test_adapters_cannot_reach_the_network(self):
        paths = [os.path.join(HERE, "lgfs", n) for n in os.listdir(os.path.join(HERE, "lgfs")) if n.endswith(".py")]
        for path in paths + [os.path.join(COMMON, "lgdemo", "runner.py")]:
            self.assertFalse(imports(path) & NETWORK_MODULES, path)

    def test_hasher_retries_a_file_that_changes_while_read(self):
        src = os.path.join(self.tmp, "c")
        os.makedirs(src)
        p = os.path.join(src, "f")
        with open(p, "wb") as f:
            f.write(b"before")
        ctx, job = Ctx(Limits()), FakeJob(src, os.path.join(self.tmp, "out"))
        rec = {"$ID": 1, "type": "entry", "value": "in:c:/f"}
        self.assertEqual(hash_file(ctx.for_job(job), rec, job)["chains"][0][2]["size"], 6)

        def change(path):
            with open(path, "ab") as f:
                f.write(b" and after")
        ctx.after_read = change
        with self.assertRaises(Retry):
            hash_file(ctx.for_job(job), rec, job)
        ctx.after_read = None
        os.unlink(p)
        with self.assertRaises(Fail):
            hash_file(ctx.for_job(job), rec, job)


class Run(unittest.TestCase):
    """One run of the demo, on a scratch lgd."""

    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.mkdtemp(dir=SCRATCH, prefix="lg-fsdemo-test-")
        os.makedirs(os.path.join(cls.tmp, "lgd"))
        cls.proc, cls.url = start_lgd(LGD, os.path.join(cls.tmp, "lgd"))
        cls.lg = LG(cls.url)
        # 1 MiB a second: the 2 MiB capture takes the hasher two seconds, past its two-second lease
        cls.demo = Demo(cls.lg, cls.tmp, 1, read_rate=1 << 20, notice=lambda *_: None)
        cls.demo.deliver()
        cls.demo.work()
        cls.before = {name: cls.counts(job) for name, job in cls.demo.jobs.items()}
        cls.demo.rerun()
        cls.rerun = {name: cls.counts(job) for name, job in cls.demo.jobs.items()}
        # the collection as it was first submitted, for the crawl to read the first submission's files from
        cls.snapshot = os.path.join(cls.tmp, "snapshot")
        shutil.copytree(os.path.join(cls.demo.dirs, cls.demo.corpus.changed), cls.snapshot, symlinks=True)
        cls.demo.change()
        cls.acme, cls.mail = cls.demo.jobs["acme-release"], cls.demo.jobs["mailbox"]

    @classmethod
    def counts(cls, job):
        out = {}
        for t in cls.lg.tasks(job):
            out[t["adapter"]] = out.get(t["adapter"], 0) + 1
        return out

    @classmethod
    def tearDownClass(cls):
        cls.proc.terminate()
        cls.proc.wait()
        shutil.rmtree(cls.tmp, ignore_errors=True)

    def test_graph_is_the_crawl(self):
        for name, job in self.demo.jobs.items():
            subs = self.demo.submissions[name]
            if name == self.demo.corpus.changed:
                self.assertEqual(len(subs), 2)
                subs = [(subs[0][0], self.snapshot), subs[1]]
            # the crawl writes to a store of its own, so it cannot pass for want of what the adapters wrote
            store = os.path.join(self.tmp, "crawl", name)
            self.assertEqual(crawl.graph(self.lg, job), crawl.expected(self.demo.ctx, subs, store, {"hashset": {"bad": self.demo.corpus.bad}}), name)

    def test_tasks_done_but_the_two_that_cannot_be(self):
        errors = sorted((t["adapter"], t["details"]) for job in self.demo.jobs.values() for t in self.lg.tasks(job) if t["state"] != "done")
        self.assertEqual(len(errors), 2, errors)
        self.assertEqual(errors[0][0], "gzip")
        self.assertIn("end-of-stream", errors[0][1])        # the truncated gzip
        self.assertEqual(errors[1][0], "zip")
        self.assertIn("expansion ratio", errors[1][1])      # the bomb, refused before a byte was read

    def test_collections_are_staged_then_enabled_with_who_and_why(self):
        for name, job in self.demo.jobs.items():
            rows = self.lg.changes(job)
            want = ["fsdemo submit", "fsdemo submit", "fsdemo operator"] + (["fsdemo submit"] if name == self.demo.corpus.changed else [])
            self.assertEqual([r["actor"] for r in rows], want, name)
            self.assertEqual(rows[1]["changes"]["enabled"], {"old": False, "new": True})

    def test_submitting_again_hashes_only_what_is_new_or_changed(self):
        name, job = self.demo.corpus.changed, self.acme
        self.assertEqual(self.counts(job)["hash"], self.rerun[name]["hash"] + 2)    # dist/hotfix.zip and README.md
        self.assertGreater(self.counts(job)["zip"], self.rerun[name]["zip"])        # and what came out of the new file
        self.assertEqual([p for p, _ in facts.gone(self.lg, job)], ["/src/util.py"])
        vs = facts.versions(self.lg, job)
        self.assertEqual(list(vs), ["/README.md"])
        self.assertEqual([cur for _, _, cur in vs["/README.md"]], [False, True])
        self.assertIn("1 new, 1 changed, 1 gone", self.lg.changes(job)[-1]["reason"])
        # the same directory, unchanged: the same job, nothing written
        # (demo.change() submitted again without the output directory: the hotfix's blobs went to the job's own)
        hotfix = self.lg.query(job, "n(type='entry',value='in:%s:/dist/hotfix.zip')->e(type='content')->n(type='blob')" % name)
        self.assertTrue(os.path.exists(Store(self.demo.out(name)).path(hotfix[0][2]["value"])))
        # the same directory, unchanged, with its output directory named or not: the same job, nothing written
        for out in (self.demo.out(name), None):
            again = collection.submit(self.lg, os.path.join(self.demo.dirs, name), out, {}, {})
            self.assertEqual(again, (job, None, {"new": 0, "changed": 0, "gone": 0, "back": 0}))

    def test_each_collection_has_its_own_output(self):
        for name, job in self.demo.jobs.items():
            meta = collection.find(self.lg, os.path.realpath(os.path.join(self.demo.dirs, name)))[1]
            self.assertEqual(meta["store"], os.path.realpath(self.demo.out(name)))
            blobs = {c[0]["value"] for c in self.lg.query(job, "n(type='blob')")}
            stores = {n: Store(self.demo.out(n)) for n in self.demo.jobs}
            self.assertTrue(all(os.path.exists(stores[name].path(b)) for b in blobs), name)
            other = [n for n in self.demo.jobs if n != name][0]
            only_here = blobs - {c[0]["value"] for c in self.lg.query(self.demo.jobs[other], "n(type='blob')")}
            self.assertTrue(only_here)
            self.assertFalse([b for b in only_here if os.path.exists(stores[other].path(b))], name)

    def test_submit_refuses_another_or_an_overlapping_output(self):
        name = self.demo.corpus.changed
        src = os.path.join(self.demo.dirs, name)
        fresh = os.path.join(self.tmp, "fresh")
        os.makedirs(fresh)
        with self.assertRaisesRegex(ValueError, "new collection: give the output directory"):
            collection.submit(self.lg, fresh, None, {}, {})
        with self.assertRaisesRegex(ValueError, "submitted with the output directory"):
            collection.submit(self.lg, src, os.path.join(self.tmp, "elsewhere"), {}, {})
        self.assertFalse(os.path.exists(os.path.join(self.tmp, "elsewhere")))
        for out in (os.path.join(fresh, "out"), self.tmp):
            with self.assertRaisesRegex(ValueError, "inside one another"):
                collection.submit(self.lg, fresh, out, {}, {})
        self.assertFalse(os.path.exists(os.path.join(fresh, "out")))
        self.assertEqual(len(self.lg.job_summaries()), len(self.demo.jobs))

    def test_higher_priority_collection_goes_first(self):
        first = {name: self.lg._req("GET", "/lg/job/%s/claims?limit=1" % job)[1][1]["timestamp"] for name, job in self.demo.jobs.items()}
        self.assertLess(first["mailbox"], first["acme-release"])

    def test_odd_names_and_links(self):
        got = {(facts.split(e)[1], iss) for e, iss, _ in facts.issues(self.lg, self.mail)}
        self.assertEqual(got, {("/a.txt", ("duplicate-name",)), ("/a.txt#2", ("duplicate-name",)), ("/Notes.TXT", ("case-collision",)),
                               ("/notes.txt", ("case-collision",)), ("/odd/README", ("case-collision",)), ("/odd/readme", ("case-collision",)),
                               ("/escape.txt", ("traversal",)), ("/tmp/absolute.txt", ("absolute",)), ("/odd/up", ("link-escapes",)),
                               ("/odd/dup.txt", ("duplicate-name",)), ("/odd/dup.txt#2", ("duplicate-name",))})
        kinds = {c[0]["path"]: c[0]["kind"] for c in self.lg.query(self.mail, "n(type='entry',kind=['device','hardlink','symlink'])")}
        self.assertEqual(kinds, {"/odd/tty": "device", "/odd/hard": "hardlink", "/odd/up": "symlink", "/odd/ok-link": "symlink"})
        # the submitted link is an entry, not followed
        self.assertEqual(self.lg.query(self.acme, "n(type='entry',value='in:acme-release:/latest')")[0][0]["target"], "dist/app.zip")

    def test_extension_and_content_disagree(self):
        self.assertEqual([(facts.split(e)[1], x, m) for e, x, m in facts.mismatches(self.lg, self.acme)], [("/extras/report.txt", "txt", "zip")])

    def test_nesting_stops_at_the_depth_bound(self):
        deep = facts.too_deep(self.lg, self.mail)
        self.assertEqual([(m, d) for _, m, d in deep], [("zip", MAX_DEPTH)])
        self.assertEqual(self.lg.query(self.mail, "n(type='blob',$depth>=%d)->e(type='root')->n()" % MAX_DEPTH), [])
        self.assertTrue(self.lg.query(self.mail, "n(type='blob',$depth=%d)->e(type='root')->n()" % (MAX_DEPTH - 1)))

    def test_same_content_converges_across_containers_and_collections(self):
        core = self.demo.corpus.later
        places = [facts.show(p) for p in facts.where(self.lg, self.acme, core)]
        self.assertIn("/dist/app.zip > /app/lib/core.txt", places)
        self.assertIn("/pkg/acme_1.0_all.deb > /data.tar.xz > (xz) > /usr/share/acme/core.txt", places)
        self.assertEqual(set(facts.everywhere(self.lg, "n(type='blob',value='%s')" % core)), {self.acme, self.mail})

    def test_rerun_flags_the_new_hash_without_unpacking_again(self):
        for name, job in self.demo.jobs.items():
            bad = {c[0]["value"] for c in self.lg.query(job, "n(type='blob',known='bad')")}
            self.assertIn(self.demo.corpus.later, bad, name)
            after = self.rerun[name]
            self.assertEqual({k: v for k, v in after.items() if k != "hashset"}, {k: v for k, v in self.before[name].items() if k != "hashset"})
            self.assertGreater(after["hashset"], self.before[name]["hashset"])
        where = facts.where(self.lg, self.mail, self.demo.corpus.bad[0])
        self.assertEqual(facts.show(where[0]), "/inbox/msg-0001.eml > /invoice.zip > /invoice/payload.tar.gz > (gzip payload.tar) > /tools/dropper.txt")

    def test_rules(self):
        hits = {(c[2]["value"], facts.show(facts.where(self.lg, job, c[0]["value"])[0]))
                for job in self.demo.jobs.values() for c in self.lg.query(job, "n(type='blob')->e(type='matches')->n(type='rule')")}
        self.assertIn(("aws-access-key", "/src/config/settings.ini"), hits)
        self.assertIn(("private-key", "/inbox/msg-0002.eml > /part-1.txt"), hits)
        if "pdftotext" not in MISSING:
            self.assertIn(("canary", "/docs/manual.pdf > (pdftotext)"), hits)

    def test_hasher_renews_its_lease(self):
        big = [t for t in self.lg.tasks(self.mail) if t["adapter"] == "hash" and "touched" in (t["details"] or "")]
        self.assertTrue(big)

    def test_disk_image(self):
        if "tsk" in MISSING or "acme-release/images/disk.img" in corpus.missing():
            self.skipTest("needs the Sleuth Kit, mke2fs and debugfs")
        vols = self.lg.query(self.acme, "n(type='blob',magic='mbr')->e(type='partition')->n(type='volume')")
        self.assertEqual([c[2]["fs"] for c in vols], ["ext2"])
        gone = self.lg.query(self.acme, "n(type='entry',deleted=true)->e(type='content')->n(type='blob')")
        self.assertEqual([c[0]["path"] for c in gone], ["/home/builder/deleted-secret.txt"])
        with Store(self.demo.out("acme-release")).open(gone[0][2]["value"]) as f:
            self.assertIn(self.demo.corpus.canary.encode(), f.read())     # deleted, and read back all the same

    def test_disc_and_7z(self):
        if "sevenzip" in MISSING:
            self.skipTest("needs 7z")
        names = {c[4]["path"] for c in self.lg.query(self.acme, "n(type='blob',magic='iso')->e(type='root')->n()->e(type='child')->n()")}
        self.assertIn("/Release Notes for Acme 1.0.txt", names)   # the Joliet name, not the 8.3 one

    def test_view_server(self):
        config = {"lgd": self.url, "jobs": [{"job": j, "label": n} for n, j in self.demo.jobs.items()], "label": "seed 1"}
        srv, base = serve(self.url, config, os.path.join(HERE, "view.html"))
        try:
            page = urllib.request.urlopen(base + "/view/").read().decode()
            self.assertIn("lg file triage demo", page)
            self.assertIn('from "./common/demo.js"', page)
            self.assertEqual(len(json.loads(urllib.request.urlopen(base + "/view/config").read())["jobs"]), 2)
            q = urllib.request.urlopen(base + "/lg/job/%s/query?query=n(type%%3D'submission')" % self.acme).read()
            self.assertEqual(json.loads(q)[1][0]["value"], "acme-release")   # after the header record
            with self.assertRaises(urllib.error.HTTPError) as e:
                urllib.request.urlopen(urllib.request.Request(base + "/lg/manage/job", data=b"{}", method="POST"))
            self.assertEqual(e.exception.code, 405)
            e.exception.close()
        finally:
            srv.shutdown()
            srv.server_close()


def probe():
    """What this machine leaves out of the demo, as one line for make verify's summary (nothing when nothing)."""
    left = ["%s (%s)" % (k, ", ".join(v)) for k, v in sorted(MISSING.items())] + ["%s (%s)" % (k, v) for k, v in sorted(corpus.missing().items())]
    if left:
        print("fsdemo leaves out: " + "; ".join(left))


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--lgd", default=LGD)
    ap.add_argument("--probe", action="store_true")
    a, rest = ap.parse_known_args()
    if a.probe:
        probe()
        sys.exit(0)
    LGD = a.lgd
    SCRATCH = os.environ.get("TMPDIR")
    unittest.main(argv=[sys.argv[0]] + rest)
