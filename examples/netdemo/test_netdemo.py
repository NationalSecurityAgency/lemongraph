#!/usr/bin/env python3
"""End-to-end check of the network demo, run by `make check-netdemo`: the world is the same for the same seed; the graph
lgd ends up with is exactly the one the same crawl gives in memory, and the same on a second run; the facts the demo
is built to show are there; the adapters cannot reach the network; the view server answers.

  python3 examples/netdemo/test_netdemo.py [--lgd build/lgd]
"""
import argparse
import ast
import ipaddress
import json
import os
import re
import shutil
import sys
import tempfile
import unittest
import urllib.error
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
COMMON = os.path.join(os.path.dirname(HERE), "common")
sys.path[:0] = [HERE, COMMON]
from demo import run  # noqa: E402
from lgdemo.client import LG, start_lgd  # noqa: E402
from lgdemo.server import serve  # noqa: E402
from lgnet import facts  # noqa: E402
from lgnet.adapters import ADAPTERS  # noqa: E402
from lgnet.world import World  # noqa: E402

LGD = os.path.join(HERE, "..", "..", "build", "lgd")
NETWORK_MODULES = {"urllib", "http", "socket", "ssl", "ftplib", "smtplib", "requests"}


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


class World_(unittest.TestCase):
    def test_one_seed_one_world(self):
        dump = lambda seed: json.dumps(World(seed).dump(), sort_keys=True)  # noqa: E731
        self.assertEqual(dump(1), dump(1))
        self.assertNotEqual(dump(1), dump(2))

    def test_only_documentation_names_and_numbers(self):
        # every string in the whole world (keys and values of what --dump writes), for any seed: whatever looks like an
        # address, network, MAC or domain name must be one reserved for documentation (or the private LAN), so a field
        # added later is covered without being named here
        nets = [ipaddress.ip_network(n) for n in ("192.0.2.0/24", "198.51.100.0/24", "203.0.113.0/24", "10.20.30.0/24")]
        ip_re = re.compile(r"(?<![\d.])\d{1,3}(?:\.\d{1,3}){3}(?:/\d{1,2})?(?![\d.])")
        mac_re = re.compile(r"(?<![0-9a-f:])[0-9a-f]{2}(?::[0-9a-f]{2}){5}(?![0-9a-f:])", re.I)
        name_re = re.compile(r"^(?:\*\.)?[a-z0-9-]+(?:\.[a-z0-9-]+)*\.[a-z][a-z-]*$")

        def walk(v, key=None):
            if isinstance(v, dict):
                for k, x in v.items():
                    yield from walk(k)
                    yield from walk(x, k)
            elif isinstance(v, (list, tuple, set)):
                for x in v:
                    yield from walk(x, key)
            else:
                yield key, v

        for seed in range(1, 21):
            w = World(seed)
            seen = {"ip": 0, "mac": 0, "name": 0, "asn": 0, "country": 0}
            for key, v in walk(w.dump()):
                if key == "asn":
                    self.assertTrue(64496 <= v <= 64511, (seed, v))   # RFC 5398
                    seen["asn"] += 1
                if key in ("registry", "geoip"):
                    self.assertRegex(v, "^X[A-H]$")   # ISO 3166 user-assigned
                    seen["country"] += 1
                if not isinstance(v, str):
                    continue
                for ip in ip_re.findall(v):
                    net = ipaddress.ip_network(ip, strict=False)
                    self.assertTrue(any(net.subnet_of(n) for n in nets), (seed, v))   # RFC 5737, the LAN RFC 1918
                    seen["ip"] += 1
                for mac in mac_re.findall(v):
                    self.assertTrue(mac.lower().startswith("00:00:5e:00:53:"), (seed, v))   # RFC 7042
                    seen["mac"] += 1
                if name_re.match(v):
                    self.assertTrue(v.endswith((".example", ".test")), (seed, v))   # RFC 2606, RFC 6761
                    seen["name"] += 1
            # the patterns found what they are for, so a change of format cannot make this pass on nothing
            self.assertTrue(all(seen.values()), (seed, seen))

    def test_any_seed_makes_a_whole_world(self):
        for seed in range(1, 21):
            w = World(seed)
            nodes, edges = facts.expected(w)
            self.assertIn(w.spoofer, facts.fanout(edges, "arp")[("ip", w.gateway)], seed)
            self.assertTrue(any(t == "listens" for _, t, _ in edges), seed)
            self.assertTrue(w.flaky and w.broken <= {v for t, v in nodes if t == "domain"}, seed)

    def test_adapters_cannot_reach_the_network(self):
        for path in [os.path.join(HERE, "lgnet", n) for n in ("adapters.py", "world.py", "facts.py")] + [os.path.join(COMMON, "lgdemo", "runner.py")]:
            self.assertFalse(imports(path) & NETWORK_MODULES, path)


class Demo(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.mkdtemp(prefix="lg-netdemo-test-")
        cls.proc, cls.url = start_lgd(LGD, cls.tmp)
        cls.lg = LG(cls.url)
        cls.world = World(1)
        cls.job, cls.scanned = run(cls.lg, cls.world)
        cls.nodes, cls.edges = facts.graph(cls.lg, cls.job)
        cls.tasks = cls.lg.tasks(cls.job)

    @classmethod
    def tearDownClass(cls):
        cls.proc.terminate()
        cls.proc.wait()
        shutil.rmtree(cls.tmp, ignore_errors=True)

    def test_graph_is_the_crawl(self):
        nodes, edges = facts.expected(self.world)
        self.assertEqual(self.nodes, nodes)
        self.assertEqual(self.edges, edges)

    def test_same_seed_same_graph(self):
        job, _ = run(self.lg, World(1))
        self.assertEqual(facts.graph(self.lg, job), (self.nodes, self.edges))

    def test_every_task_finished(self):
        self.assertTrue(self.tasks)
        self.assertEqual({t["state"] for t in self.tasks} - {"done", "error"}, set())

    def test_spoofed_gateway(self):
        w = self.world
        macs = set(facts.fanout(self.edges, "arp")[("ip", w.gateway)])
        self.assertEqual(len(macs), 2)
        self.assertIn(w.spoofer, macs)
        leased = {s[1] for s, t, _ in self.edges if t == "leased"}
        self.assertNotIn(w.spoofer, leased)
        seen = {(c[0]["value"], c[2]["value"]): c[1] for c in self.lg.query(self.job, "n(type='ip')->e(type='arp')->n(type='mac')")}
        self.assertEqual(seen[(w.gateway, w.spoofer)]["sensors"], ["sensor-b"])

    def test_devices_converge(self):
        w = self.world
        leased = facts.fanout(self.edges, "leased", 1)
        self.assertEqual({mac: sorted(l["ip"] for l in ls) for mac, ls in w.leases.items()},
                         {mac: ips for (_, mac), ips in leased.items()})
        self.assertTrue(any(len(ips) >= 2 for ips in leased.values()))

    def test_retry_then_done_and_error(self):
        by = {}
        for t in self.tasks:
            if t["adapter"] == "resolver" and (t["retries"] or t["state"] == "error"):
                by[t["state"]] = t
        self.assertEqual((by["done"]["retries"], by["done"]["details"]), (1, "SERVFAIL for %s (transient)" % sorted(self.world.flaky)[0]))
        self.assertIn(sorted(self.world.broken)[0], by["error"]["details"])

    def test_scanner_renews_its_lease(self):
        scans = [t for t in self.tasks if t["adapter"] == "scanner"]
        self.assertTrue(scans)
        self.assertTrue(all(t["state"] == "done" and t["retries"] == 0 for t in scans), scans)
        big = max(scans, key=lambda t: t["length"])
        self.assertGreater(big["timestamp"] - big["claimed"], big["timeout"])   # took longer than the lease
        self.assertRegex(big["details"], r"touched [1-9]")

    def test_two_sources_for_a_country_both_kept(self):
        got = {c[0]["value"]: c[0]["country"] for c in self.lg.query(self.job, "n(type='netblock')")}
        want = {b["cidr"]: {"registry": b["registry"], "geoip": b["geoip"]} for b in self.world.blocks if b["cidr"] in got}
        self.assertEqual(got, want)
        cdn = next(b["cidr"] for b in self.world.blocks if b["key"] == "cdn")
        self.assertNotEqual(got[cdn]["registry"], got[cdn]["geoip"])
        names = {c[0]["value"]: c[0]["name"] for c in self.lg.query(self.job, "n(type='country')")}
        self.assertTrue(all(code.startswith("X") and code != "XK" for code in names))

    def test_scans_only_what_is_in_scope(self):
        self.assertTrue(self.scanned)
        home = next(b for b in self.world.blocks if b["key"] == "org0")["cidr"]
        self.assertTrue(all(self.world.block_of(ip)["cidr"] == home for ip in self.scanned))
        hosts = {s[1] for s, t, _ in self.edges if t == "listens"}
        self.assertEqual(hosts, set(self.scanned) & set(self.world.services))

    def test_certificates_reveal_names(self):
        via_certs = {d[1] for _, t, d in self.edges if t == "san"}
        dns_only = {d[1] for _, t, d in self.edges if t in ("cname", "mx", "ns", "ptr")} | set(self.world.seeds)
        self.assertTrue(via_certs - dns_only)    # staging hosts and the sister brand

    def test_view_server(self):
        config = {"lgd": self.url, "seed": 1, "job": self.job}
        srv, base = serve(self.url, config, os.path.join(HERE, "view.html"))
        try:
            page = urllib.request.urlopen(base + "/view/").read().decode()
            self.assertIn("lg network demo", page)
            shell = urllib.request.urlopen(base + "/view/common/demo.js").read().decode()
            self.assertIn("'d-pos'", shell)            # the history slider
            # the shell imports lgd's own UI modules, through the view server's proxy
            for mod in re.findall(r"from '\.\./\.\./ui/([\w-]+\.js)'", shell):
                self.assertEqual(urllib.request.urlopen(base + "/ui/" + mod).status, 200, mod)
            with self.assertRaises(urllib.error.HTTPError) as e:
                urllib.request.urlopen(base + "/view/common/../../lgdemo/server.py")
            self.assertEqual(e.exception.code, 404)
            e.exception.close()
            audit = json.loads(urllib.request.urlopen(base + "/lg/job/%s/audit?limit=1000" % self.job).read())
            self.assertEqual({r["adapter"] for r in audit[1:]}, set(ADAPTERS))   # every adapter has stops on the timeline
            self.assertEqual(json.loads(urllib.request.urlopen(base + "/view/config").read())["job"], self.job)
            # Chrome turned a click on a draggable link into a link drag; the header links must stay plain clicks
            links = re.findall(r"h\('a', \{[^}]*\}", shell)
            self.assertTrue(links)
            for link in links:
                self.assertIn("draggable: 'false'", link)
            q = urllib.request.urlopen(base + "/lg/job/%s/query?query=n(type%%3D'mac')" % self.job).read()
            self.assertEqual(len(json.loads(q)) - 2, len([n for n in self.nodes if n[0] == "mac"]))   # less the header and the trailer
            with self.assertRaises(urllib.error.HTTPError) as e:
                urllib.request.urlopen(urllib.request.Request(base + "/lg/manage/job", data=b"{}", method="POST"))
            self.assertEqual(e.exception.code, 405)
            e.exception.close()
        finally:
            srv.shutdown()
            srv.server_close()


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--lgd", default=LGD)
    a, rest = ap.parse_known_args()
    LGD = a.lgd
    unittest.main(argv=[sys.argv[0]] + rest)
