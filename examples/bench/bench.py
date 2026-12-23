#!/usr/bin/env python3
"""Reproducible lgd workloads: size on disk, ingest rate, query speed, concurrency, property churn, adapter claim rate.
Stdlib only; needs a built lgd (`make bench` builds it with LTO and runs this; the report names the build). Each run starts a
scratch lgd on a unix socket, runs one scenario, prints a line per result and removes everything.

  python3 examples/bench/bench.py                                 # scenario graph: chain, 100000 nodes
  python3 examples/bench/bench.py --shape random --degree 4 -n 1000000 --json out.json
  python3 examples/bench/bench.py --shape hub --hubs 10           # a few nodes with very many edges
  python3 examples/bench/bench.py --scenario concurrent           # readers, writers, one job and many
  python3 examples/bench/bench.py --scenario values               # growing and rewriting one large property
  python3 examples/bench/bench.py --scenario claims               # the adapter loop: claim, work, report
  python3 examples/bench/bench.py --smoke                         # small and quick: answers checked, no timing claims
  python3 examples/bench/bench.py --cipher openssl                # encrypted at rest; any scenario takes it

Scenarios (details in docs/PERFORMANCE.md):
  graph       ingest (all nodes, then all edges, each timed), size per node and edge, queries (p50/p95 over repeated
              runs), a restart of lgd, dump and restore, an update pass (one property rewritten on every node)
  concurrent  key lookups from several readers alone and next to a writer; one writer, several writers on separate
              jobs, several writers on one job
  values      one large property as a set, an object and a string: time per write and bytes per write as it grows
  claims      many small jobs with a flow each; create rate, claim and report rate for one adapter and for several,
              and the cost of a claim that finds nothing
Client-side generation and JSON encoding are not timed. The server's answers are checked against counts that follow
from the data, so a run also fails on a wrong answer. Any lgd option can be set in the environment (LGD_SYNC=none, ...);
--sync and --cipher are shortcuts. --cipher makes a random key in the scratch directory and runs lgd encrypted: builtin is
the cipher linked into lgd, openssl and sodium are the plugins `make crypto-plugins` builds next to it, and anything else
is the path of a plugin (see docs/PERFORMANCE.md#encryption).
"""
import argparse
import json
import os
import platform
import subprocess
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from lgbench import claims, concurrent_load, graph, values  # noqa: E402
from lgbench.client import Server, need, say  # noqa: E402

SCENARIOS = {"graph": graph.run, "concurrent": concurrent_load.run, "values": values.run, "claims": claims.run}


def usable_cpus():
    try:
        return len(os.sched_getaffinity(0))
    except AttributeError:
        return os.cpu_count() or 1


def env_stamp(a):
    def run(*cmd):
        try:
            return subprocess.run(cmd, capture_output=True, text=True, timeout=10).stdout.strip()
        except (OSError, subprocess.SubprocessError):
            return ""
    cpu = ""
    try:
        cpu = next(l.split(":", 1)[1].strip() for l in open("/proc/cpuinfo") if l.startswith("model name"))
    except (OSError, StopIteration):
        cpu = (run("sysctl", "-n", "machdep.cpu.brand_string") if sys.platform == "darwin" else "") or platform.processor()
    rev = run("git", "-C", ROOT, "rev-parse", "--short", "HEAD") or "unknown"
    if run("git", "-C", ROOT, "status", "--porcelain"):
        rev += "-dirty"
    return {"lgd": run(a.lgd, "--version"), "git": rev, "cpu": "%s, %d usable" % (cpu, usable_cpus()),
            "fs": (run("stat", "-f", "-c", "%T", a.scratch) if sys.platform.startswith("linux") else "") or "unknown", "sync": a.sync or os.environ.get("LGD_SYNC", "lazy (default)"),
            "cipher": cipher_label(a)}


def cipher_label(a):
    if a.cipher:
        return a.cipher + (" (%s)" % a.crypto_options if a.crypto_options else "")
    if os.environ.get("LGD_KEY_FILE") or os.environ.get("LGD_KEY_FD"):
        return "from the environment: %s" % (os.environ.get("LGD_CRYPTO_MODULE") or "builtin")
    return "none (plain files)"


def cipher_args(a):
    if not a.cipher:
        return []
    mod = a.cipher
    if mod in ("openssl", "sodium"):
        mod = os.path.join(os.path.dirname(os.path.abspath(a.lgd)), "cipher", mod + ".so")
        need(os.path.exists(mod), "%s not found: run `make crypto-plugins` (it needs the library's headers)" % mod)
    else:
        need(mod == "builtin" or os.path.exists(mod), "--cipher: %s is not builtin, openssl, sodium or a plugin file" % mod)
    return ["--crypto-module", mod] + (["--crypto-options", a.crypto_options] if a.crypto_options else [])


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--scenario", choices=sorted(SCENARIOS), default="graph")
    ap.add_argument("--lgd", default=os.path.join(ROOT, "build", "lgd"))
    ap.add_argument("--sync", help="lgd --sync mode (default: lgd's own)")
    ap.add_argument("--cipher", metavar="NAME|PATH", help="encrypt at rest with a random key: builtin, openssl, sodium or a plugin path (default: plain files)")
    ap.add_argument("--crypto-options", metavar="TEXT", help="options for the plugin, as its documentation gives them (needs --cipher)")
    ap.add_argument("--scratch", default="~/tmp", help="where the scratch data directory goes (default ~/tmp)")
    ap.add_argument("--json", metavar="FILE", help="also write the results as JSON")
    ap.add_argument("--smoke", action="store_true", help="small and quick: every size and duration cut down, answers still checked")
    ap.add_argument("--seed", type=int, default=1)
    g = ap.add_argument_group("graph (and the shared job of concurrent)")
    g.add_argument("-n", "--nodes", type=int, default=100000)
    g.add_argument("--shape", choices=graph.SHAPES, default="chain",
                   help="chain: i -> i+1; random: --degree out-edges to random nodes; hub: every node links to one of --hubs hubs")
    g.add_argument("--degree", type=int, default=4, help="out-edges per node for --shape random (default 4)")
    g.add_argument("--hubs", type=int, default=10, help="hub nodes for --shape hub (default 10)")
    g.add_argument("--props", choices=("mixed", "none"), default="mixed", help="mixed: k (number), host (n/8 values), tag (50 values) on every node")
    g.add_argument("--batch", type=int, default=1000, help="nodes per ingest request (default 1000)")
    g.add_argument("--query-secs", type=float, default=1.0, help="repeat each query for at least this long (default 1)")
    c = ap.add_argument_group("concurrent")
    c.add_argument("--clients", type=int, default=min(4, usable_cpus()), help="readers, and writers, at once (default: 4 or the CPUs)")
    c.add_argument("--secs", type=float, default=5.0, help="how long each step runs (default 5)")
    v = ap.add_argument_group("values")
    v.add_argument("--members", default="10000", help="comma list: members of the set and the object, and the string is 36 bytes each (default 10000)")
    v.add_argument("--writes", type=int, default=1000, help="writes per case (default 1000)")
    k = ap.add_argument_group("claims")
    k.add_argument("--jobs", type=int, default=100, help="jobs to create and drain (default 100)")
    k.add_argument("--job-nodes", type=int, default=1000, help="nodes per job; a task holds 100 of them (default 1000)")
    a = ap.parse_args()
    if a.smoke:
        a.nodes, a.query_secs, a.secs, a.members, a.writes, a.jobs, a.job_nodes, a.clients = 2000, 0, 0.3, "500", 20, 8, 200, 2
    need(a.cipher or not a.crypto_options, "--crypto-options needs --cipher")
    a.scratch = os.path.expanduser(a.scratch)
    a.members = [int(m) for m in a.members.split(",")]
    need(a.nodes >= 100 and a.batch >= 1 and a.degree >= 1 and 1 <= a.hubs <= a.nodes // 2, "need --nodes >= 100, --batch >= 1, --degree >= 1, 1 <= --hubs <= nodes/2")
    need(a.clients >= 1 and a.jobs >= 1 and a.job_nodes >= 100 and a.writes >= 1 and min(a.members) >= 100, "need --clients, --jobs, --writes >= 1, --job-nodes and --members >= 100")
    need(os.path.exists(a.lgd), "%s not found: run `make release` for numbers worth quoting" % a.lgd)
    res = {"scenario": a.scenario, "env": env_stamp(a)}
    for key, val in res["env"].items():
        say("%-8s %s", key, val)

    with Server(a.lgd, a.scratch, (["--sync", a.sync] if a.sync else []) + cipher_args(a), key=bool(a.cipher)) as srv:
        SCENARIOS[a.scenario](srv, a, res)

    if a.json:
        with open(a.json, "w") as fh:
            json.dump(res, fh, indent=1)
    say("done")


if __name__ == "__main__":
    sys.exit(main())
