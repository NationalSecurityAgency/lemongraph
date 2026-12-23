"""The demo adapters. Each looks the claimed node up in the World and returns ordinary lg ingest data.

Every node and edge an adapter writes carries `sources: [<adapter>]`; lg merges arrays as sets, so whatever several
adapters say ends up with the union. An adapter raises Retry for a transient failure (the task goes back to `retry` and
is claimed again) and Fail for one that will not get better (the task ends in `error`)."""
from lgdemo.runner import Adapter, Fail, Retry

from .world import COUNTRIES, iso


def N(type_, value, src, **props):
    d = {"type": type_, "value": value, "sources": [src]}
    d.update(props)
    return d


def E(type_, src, **props):
    d = {"type": type_, "sources": [src]}
    d.update(props)
    return d


def ref(node):
    return {"$ID": node["$ID"]}


def resolver(w, node, job):
    name = node["value"]
    if name in w.broken:
        raise Fail("SERVFAIL: no name server for %s answers" % name)
    if name in w.flaky and job.task["retries"] == 0:
        raise Retry("SERVFAIL for %s (transient)" % name)
    src = "resolver"
    out = [[ref(node), E("resolves_to", src), N("ip", ip, src)] for ip in w.a.get(name, [])]
    if name in w.cname:
        out.append([ref(node), E("cname", src), N("domain", w.cname[name], src)])
    out += [[ref(node), E("mx", src), N("domain", m, src)] for m in w.mx.get(name, [])]
    out += [[ref(node), E("ns", src), N("domain", n, src)] for n in w.ns.get(name, [])]
    return {"chains": out}


def reverse(w, node, job):
    name = w.ptr.get(node["value"])
    return {"chains": [[ref(node), E("ptr", "reverse"), N("domain", name, "reverse")]] if name else []}


def country(code, src):
    return N("country", code, src, name=COUNTRIES[code])


def netblock(w, node, job):
    """What the registry says: the block an address is in, the AS announcing it, and the country it is registered in."""
    b = w.block_of(node["value"])
    if not b:
        return {}
    src = "netblock"
    block = N("netblock", b["cidr"], src, country={"registry": b["registry"]})
    return {"chains": [[ref(node), E("in", src), block, E("announced_by", src), N("asn", "AS%d" % b["asn"], src, name=b["owner"])],
                       [block, E("registered_in", src), country(b["registry"], src)]]}


def geoip(w, node, job):
    """What a geolocation database says: the country the block's addresses are in. It writes its own key of `country`,
    so lg merges it beside the registry's and a disagreement stays visible."""
    b = next((b for b in w.blocks if b["cidr"] == node["value"]), None)
    if not b:
        return {}
    src = "geoip"
    return {"chains": [[ref(node), E("located_in", src), country(b["geoip"], src)]],
            "nodes": [{"$ID": node["$ID"], "country": {"geoip": b["geoip"]}, "sources": [src]}]}


def arp(w, node, job):
    src = "arp"
    return {"chains": [[ref(node), E("arp", src, sensors=s["sensors"], first_seen=iso(s["first_seen"]), last_seen=iso(s["last_seen"])),
                        N("mac", mac, src)] for mac, s in sorted(w.arp.get(node["value"], {}).items())]}


def sweep(w, node, job):
    """Reverse DNS over a whole netblock: every address in it that has a name."""
    b = next((b for b in w.blocks if b["cidr"] == node["value"]), None)
    if not b:
        return {}
    src = "sweep"
    return {"chains": [[ref(node), E("contains", src), N("ip", ip, src), E("ptr", src), N("domain", w.ptr[ip], src)]
                       for ip in sorted(w.ptr) if w.block_of(ip) is b]}


def dhcp(w, node, job):
    """The DHCP server's lease table. Asked about the server (the gateway), it answers with every lease; asked about any
    other address, with the leases of that address and the way to the server."""
    ip, src = node["value"], "dhcp"
    out = []
    for mac, leases in sorted(w.leases.items()):
        for l in leases:
            if ip in (w.gateway, l["ip"]):
                dev = N("mac", mac, src, vendor_class=w.vendor[mac])
                out.append([dev, E("leased", src, start=iso(l["start"]), end=iso(l["end"])), N("ip", l["ip"], src),
                            E("gateway", src), N("ip", w.gateway, src)])
                out.append([dev, E("hostname", src), N("domain", w.hostnames[mac], src)])
    return {"chains": out}


def scanner(w, node, job):
    """Slow on purpose: each host takes job.scan_time seconds, longer in all than the lease, so the scanner touches its
    task (renews the lease) as it goes, as any adapter with long work must."""
    ip, src = node["value"], "scanner"
    job.work(job.scan_time)
    out = []
    for s in w.services.get(ip, []):
        svc = N("service", "%s:%d/%s" % (ip, s["port"], s["proto"]), src, port=s["port"], proto=s["proto"], kind=s["kind"],
                tls=s["tls"], banner="%s %s" % (s["product"], s["version"]))
        out.append([ref(node), E("listens", src), svc, E("runs", src),
                    N("software", "%s %s" % (s["product"], s["version"]), src, product=s["product"], version=s["version"])])
    return {"chains": out}


def certs(w, node, job):
    ip, rest = node["value"].rsplit(":", 1)
    c = w.certs.get((ip, int(rest.split("/")[0])))
    if not c:
        return {}
    src = "certs"
    cert = N("cert", c["sha256"], src, subject=c["subject"], issuer=c["issuer"])
    return {"chains": [[ref(node), E("presents", src), cert, E("san", src), N("domain", n, src)] for n in c["san"]]}


# The scanner's flow makes no tasks by itself (autotask false): scanning is active, so an operator decides what to scan
# and injects it.
ADAPTERS = {
    "resolver": Adapter({"query": "n(type='domain')", "limit": 1}, 30, resolver),
    "reverse": Adapter({"query": "n(type='ip')"}, 30, reverse),
    "netblock": Adapter({"query": "n(type='ip')"}, 30, netblock),
    "arp": Adapter({"query": "n(type='ip')"}, 30, arp),
    "sweep": Adapter({"query": "n(type='netblock')"}, 30, sweep),
    "geoip": Adapter({"query": "n(type='netblock')"}, 30, geoip),
    "dhcp": Adapter({"query": "n(type='ip')"}, 30, dhcp),
    "scanner": Adapter({"query": "n(type='ip')", "autotask": False}, 1, scanner),
    "certs": Adapter({"query": "n(type='service',tls=true)"}, 30, certs),
}
