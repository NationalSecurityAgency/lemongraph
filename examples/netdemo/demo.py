#!/usr/bin/env python3
"""The lg network demo: seven adapters map a synthetic network from three seed names, entirely offline.

Everything the adapters know comes from a world generated from --seed (lgnet/world.py): DNS, netblocks and AS
numbers, certificates, port scans, an office LAN's DHCP leases and ARP sightings. The same seed always gives the same
world and the same graph.

  python3 examples/netdemo/demo.py                  # needs an lgd (see --lgd); prints what the graph shows
  python3 examples/netdemo/demo.py --open --slow 0.3    # the same, opened in your browser before the adapters start
  python3 examples/netdemo/demo.py --serve --slow 0.3   # the view page (and the inspector) while it runs; Ctrl-C ends it
  python3 examples/netdemo/demo.py --keep           # leave lgd running at the end
  python3 examples/netdemo/demo.py --seed 7         # another world
  python3 examples/netdemo/demo.py --dump world.json   # write the world out and stop
"""
import argparse
import json
import os
import shutil
import signal
import sys
import tempfile
import time
import webbrowser

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path[:0] = [HERE, os.path.join(os.path.dirname(HERE), "common")]
from lgdemo.client import LG, find_lgd, start_lgd  # noqa: E402
from lgdemo.runner import run_until_idle  # noqa: E402
from lgdemo.server import serve  # noqa: E402
from lgnet import facts  # noqa: E402
from lgnet.adapters import ADAPTERS  # noqa: E402
from lgnet.world import World  # noqa: E402


def create(lg, world):
    return lg.create_job({
        "nodes": [{"type": "domain", "value": s, "sources": ["seed"]} for s in world.seeds],
        "adapters": {name: a.flow for name, a in ADAPTERS.items()},
        "meta": {"name": "netdemo", "seed": world.seed},
    })


def run(lg, world, scan_time=0.4, slow=0.0, on_job=None):
    """Create the job and work it to the end; returns (job, the addresses scanned). on_job(job) is called once the job
    exists, before any work."""
    job = create(lg, world)
    if on_job:
        on_job(job)
    scanned = facts.operate(lg, job, world, lambda: run_until_idle(lg, world, ADAPTERS, scan_time=scan_time, slow=slow))
    return job, scanned


def report(lg, job, world, scanned):
    nodes, edges = facts.graph(lg, job)
    by = {}
    for t, _v in nodes:
        by[t] = by.get(t, 0) + 1
    print("graph: %d nodes (%s), %d edges" % (len(nodes), ", ".join("%d %s" % (n, t) for t, n in sorted(by.items())), len(edges)))
    print("\nshared infrastructure (one address, name server or mail exchanger behind several names):")
    for etype in ("resolves_to", "cname", "ns", "mx"):
        for (_, target), names in sorted(facts.shared(edges, etype).items()):
            print("  %-11s %-28s %s" % (etype, target, ", ".join(names)))
    print("\ndevices (one MAC, several leased addresses):")
    names = {s[1]: d[1] for s, t, d in edges if t == "hostname"}
    for (_, mac), ips in sorted(facts.fanout(edges, "leased").items()):
        print("  %s %-34s %s" % (mac, names.get(mac, "?"), ", ".join(ips)))
    print("\naddress conflicts (one address, several MACs in ARP):")
    seen = {(c[0]["value"], c[2]["value"]): c[1] for c in lg.query(job, "n(type='ip')->e(type='arp')->n(type='mac')")}
    for (_, ip), macs in sorted(facts.fanout(edges, "arp").items()):
        print("  " + ip)
        for m in macs:
            s = seen[(ip, m)]
            print("    %s %-16s %s .. %s, %s" % (m, "(DHCP lease)" if m in names else "(no DHCP lease)", s["first_seen"], s["last_seen"],
                                                 " and ".join(s["sensors"])))
    print("\nwhere the blocks are (registered in / located in, by geolocation):")
    names = {c[0]["value"]: c[0]["name"] for c in lg.query(job, "n(type='country')")}
    for c in lg.query(job, "n(type='netblock')->e(type='announced_by')->n(type='asn')"):
        co = c[0].get("country", {})
        reg, geo = names.get(co.get("registry"), "?"), names.get(co.get("geoip"), "?")
        print("  %-18s %-20s %-11s %s%s" % (c[0]["value"], c[2]["name"], reg, geo, "" if reg == geo else "   <- the sources disagree"))
    print("\nscanned (in scope: %s): %s" % (facts.home_asn(world), ", ".join(sorted(scanned))))
    print("software:")
    for (_, sw), svcs in sorted(facts.shared(edges, "runs", 1).items()):
        print("  %-22s %s" % (sw, ", ".join(svcs)))
    print("\ntasks that did not simply succeed:")
    for t in lg.tasks(job):
        if t["retries"] or t["state"] != "done" or t["details"]:
            print("  %-8s %-5s retries=%d %s" % (t["adapter"], t["state"], t["retries"], t["details"] or ""))


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--seed", type=int, default=1, help="the world to generate (default 1)")
    ap.add_argument("--lgd", default="lgd", help="the lgd to start: a path, or a name the newer of build-lto/NAME and build/NAME, else NAME on PATH (default lgd)")
    ap.add_argument("--lg", help="use this running lgd instead of starting one")
    ap.add_argument("--keep", action="store_true", help="leave the started lgd running at the end")
    ap.add_argument("--serve", action="store_true", help="serve the view page, and keep serving after the run until Ctrl-C")
    ap.add_argument("--open", action="store_true", help="--serve, and open the view page in the default browser")
    ap.add_argument("--port", type=int, default=0, help="the view page's port with --serve (default: any free one)")
    ap.add_argument("--slow", type=float, default=0.0, metavar="S", help="hold every adapter answer back S seconds, to watch the graph grow")
    ap.add_argument("--scan-time", type=float, default=0.4, metavar="S", help="seconds each scanned host takes (default 0.4)")
    ap.add_argument("--dump", metavar="FILE", help="write the generated world as JSON and stop")
    a = ap.parse_args()
    a.serve = a.serve or a.open
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(1))   # so a terminated run still stops its lgd
    world = World(a.seed)
    if a.dump:
        with open(a.dump, "w") as f:
            json.dump(world.dump(), f, indent=1, sort_keys=True)
        return
    proc = tmp = None
    url = a.lg
    if not url:
        tmp = tempfile.mkdtemp(prefix="lg-netdemo-")
        lgd = find_lgd(a.lgd)
        print("lgd:", lgd)
        proc, url = start_lgd(lgd, tmp)
    try:
        lg = LG(url, "lg-netdemo/0.1")
        config = {"lgd": url, "seed": a.seed, "job": None, "label": None}
        if a.serve:
            _srv, view = serve(url, config, os.path.join(HERE, "view.html"), a.port)
            print("view:      %s/view/" % view, flush=True)
            if a.open:
                webbrowser.open(view + "/view/")

        def on_job(job):
            config["job"], config["label"] = job, "job %s · seed %d" % (job, a.seed)
            print("inspector: %s/inspect/#job=%s" % (url, job), flush=True)

        job, scanned = run(lg, world, a.scan_time, a.slow, on_job)
        print()
        report(lg, job, world, scanned)
        if a.serve:
            print("\nserving the view until Ctrl-C", flush=True)
            try:
                while True:
                    time.sleep(3600)
            except KeyboardInterrupt:
                pass
        elif proc and a.keep:
            print("lgd (pid %d) keeps running on %s, data in %s" % (proc.pid, url, tmp))
            proc = tmp = None
    finally:
        if proc:
            proc.terminate()
            proc.wait()
        if tmp:
            shutil.rmtree(tmp, ignore_errors=True)


if __name__ == "__main__":
    main()
