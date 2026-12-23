"""The demo's whole world, generated from one seed: the same seed always gives the same world, byte for byte.

Everything uses names and numbers reserved for documentation, so nothing here is anyone's real network:
  * domains under .example (RFC 2606) and .test (RFC 6761)
  * public addresses in 192.0.2.0/24, 198.51.100.0/24 and 203.0.113.0/24 (RFC 5737); the LAN is 10.20.30.0/24
  * AS numbers 64496-64511 (RFC 5398)
  * country codes XA-XH, from ISO 3166's user-assigned range (never a real country), named after countries in
    public-domain fiction
  * MAC addresses 00:00:5e:00:53:00-ff (RFC 7042)

What is in it, and what it is there to show:
  * a few organizations, each with a domain served from its own /26 (a reverse-DNS sweep of the block finds its other hosts), mail and name servers at shared providers, and a web
    site behind a shared CDN: domains converge on shared addresses, name servers and mail exchangers
  * PTR records, netblocks and their AS: an address leads back to names and on to who announces it
  * two sources for where a block is: the country it is registered in and the country a geolocation database places
    it in, which disagree for the CDN (and sometimes one more block)
  * certificates on TLS services whose subject alternative names list hosts (and one sister brand domain per
    organization) that DNS alone never mentions: scanning a host leads to new domains
  * port scans: services and the software they run
  * the first organization's office LAN: the gateway's DHCP lease table (a device keeps its MAC while its address
    changes, so it converges on one node) and ARP sightings from two sensors, including a MAC with no lease claiming the gateway's address
  * one name whose lookup fails once and then works (a retry) and one whose server never answers (an error)
"""
import hashlib
import ipaddress
import json
import random

PUBLIC = ["192.0.2.0/24", "198.51.100.0/24", "203.0.113.0/24"]
LAN = "10.20.30.0/24"
ASN0 = 64496
COUNTRIES = {"XA": "Ruritania", "XB": "Graustark", "XC": "Lilliput", "XD": "Blefuscu", "XE": "Brobdingnag",
             "XF": "Laputa", "XG": "Erewhon", "XH": "Utopia"}
EPOCH = 1767571200          # 2026-01-05T00:00:00Z: the start of the week the leases and sightings cover
WEEK = 7 * 86400

SYLLABLES = ["ka", "lo", "mi", "ra", "ven", "tor", "sa", "bel", "nor", "di", "an", "quo", "fen", "ri", "mar", "zu",
             "pel", "ost", "ga", "ly"]
SOFTWARE = {
    "http": [("nginx", ["1.24.0", "1.26.2"]), ("Apache httpd", ["2.4.58", "2.4.62"])],
    "ssh": [("OpenSSH", ["8.9p1", "9.6p1"])],
    "smtp": [("Postfix", ["3.8.6"]), ("Exim", ["4.97"])],
    "imaps": [("Dovecot", ["2.3.21"])],
    "vpn": [("OpenVPN", ["2.6.9"])],
    "git": [("Gitea", ["1.21.4", "1.22.0"])],
    "api": [("Envoy", ["1.29.1"])],
    "dns": [("BIND", ["9.18.24"]), ("Knot DNS", ["3.3.4"])],
}
DEVICES = [("laptop", "MSFT 5.0"), ("laptop", "MSFT 5.0"), ("laptop", "dhcpcd-10.0.6"), ("phone", "android-dhcp-14"),
           ("phone", "android-dhcp-14"), ("printer", "HP LaserJet"), ("desk", "MSFT 5.0"), ("desk", "MSFT 5.0"),
           ("camera", "udhcp 1.36.1"), ("nas", "dhcpcd-10.0.6")]


def iso(t):
    import time
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(t))


class World:
    def __init__(self, seed=1, orgs=4):
        self.seed = seed
        rng = random.Random(seed)
        self.a = {}          # name -> [address]
        self.cname = {}      # name -> name
        self.mx = {}         # name -> [name]
        self.ns = {}         # name -> [name]
        self.ptr = {}        # address -> name
        self.flaky = set()   # names whose first lookup fails (SERVFAIL), then works
        self.broken = set()  # names whose server never answers
        self.blocks = []     # {"cidr", "asn", "owner"}
        self.asns = {}       # asn -> name
        self.services = {}   # address -> [{"port", "proto", "kind", "product", "version", "tls"}]
        self.certs = {}      # (address, port) -> {"sha256", "subject", "issuer", "san": [names]}
        self.leases = {}     # mac -> [{"ip", "start", "end"}]
        self.hostnames = {}  # mac -> name
        self.vendor = {}     # mac -> DHCP vendor class
        self.arp = {}        # address -> {mac: {"sensors": [..], "first_seen", "last_seen"}}
        self.gateway = None
        self.spoofer = None
        self.orgs = []

        names = set()

        def word():
            while True:
                w = "".join(rng.choice(SYLLABLES) for _ in range(rng.randint(2, 3)))
                if w not in names:
                    names.add(w)
                    return w

        # address space: every public /24 cut into four /26s, each its own AS
        blocks = [b for net in PUBLIC for b in ipaddress.ip_network(net).subnets(new_prefix=26)]
        cdn, mail, hosting = word(), word(), word()
        owners = [("%s CDN" % cdn.title(), "cdn"), ("%s Mail" % mail.title(), "mail"),
                  ("%s Hosting" % hosting.title(), "hosting")]
        for i in range(orgs):
            owners.append((None, "org%d" % i))
        pools = {}
        for i, (block, (owner, key)) in enumerate(zip(blocks, owners)):
            asn = ASN0 + i
            pools[key] = [str(h) for h in block.hosts()]
            rng.shuffle(pools[key])
            home = rng.choice(sorted(COUNTRIES))
            # the CDN's addresses are registered at home and served from elsewhere; now and then another block is too
            away = rng.choice(sorted(set(COUNTRIES) - {home})) if key == "cdn" or rng.random() < 0.15 else home
            self.blocks.append({"cidr": str(block), "asn": asn, "owner": owner, "key": key, "registry": home, "geoip": away})

        def take(key):
            return pools[key].pop()

        def svc(addr, kind, port, tls=False):
            product, versions = rng.choice(SOFTWARE[kind])
            self.services.setdefault(addr, []).append({"port": port, "proto": "tcp", "kind": kind, "product": product,
                                                       "version": rng.choice(versions), "tls": tls})

        # the providers
        cdn_dom, mail_dom, host_dom = "%s.example" % cdn, "%s.example" % mail, "%s.example" % hosting
        edges = [take("cdn") for _ in range(4)]
        for e in edges:
            self.ptr[e] = "edge-%s.%s" % (e.replace(".", "-"), cdn_dom)
            svc(e, "http", 80)
            svc(e, "http", 443, tls=True)
        mxs = ["mx%d.%s" % (i, mail_dom) for i in (1, 2)]
        for m in mxs:
            ip = take("mail")
            self.a[m] = [ip]
            self.ptr[ip] = m
            svc(ip, "smtp", 25)
        nss = ["ns%d.%s" % (i, host_dom) for i in (1, 2, 3)]
        for n in nss[:2]:
            ip = take("hosting")
            self.a[n] = [ip]
            self.ptr[ip] = n
            svc(ip, "dns", 53)
        self.broken.add(nss[2])  # ns3 is listed by some zones but never answers
        cdn_cert_san = []

        for i in range(orgs):
            name = word()
            dom, brand = "%s.example" % name, "%s-labs.test" % name
            key = "org%d" % i
            block = next(b for b in self.blocks if b["key"] == key)
            block["owner"] = "%s Inc" % name.title()
            org = {"name": name, "domain": dom, "brand": brand, "hosts": {}}
            self.orgs.append(org)
            # the web site: www is the CDN's
            self.cname["www." + dom] = "%s.cdn.%s" % (name, cdn_dom)
            self.a["%s.cdn.%s" % (name, cdn_dom)] = sorted(rng.sample(edges, 2))
            cdn_cert_san += ["www." + dom]
            self.mx[dom] = mxs if i % 2 == 0 else ["mail." + dom]
            self.ns[dom] = nss[:2] + ([nss[2]] if i == 1 else [])
            # the apex is the organization's own web server, in its own block
            ip = take(key)
            self.a[dom] = [ip]
            self.a["web1." + dom] = [ip]
            self.ptr[ip] = "web1." + dom
            org["hosts"][dom] = ip
            svc(ip, "http", 80)
            svc(ip, "http", 443, tls=True)
            self.certs[(ip, 443)] = self._cert(dom, [dom, "www." + dom, "web1." + dom], "%s Issuing CA" % hosting.title())
            roles = [("vpn", "vpn", 443, True), ("git", "git", 443, True), ("api", "api", 443, True)]
            if i % 2:
                roles.append(("mail", "smtp", 25, False))
            for host, kind, port, tls in roles:
                ip = take(key)
                fq = "%s.%s" % (host, dom)
                self.a[fq] = [ip]
                org["hosts"][fq] = ip
                self.ptr[ip] = ("gw1.%s" % dom) if host == "vpn" else fq
                svc(ip, kind, port, tls)
                if kind in ("git", "vpn"):
                    svc(ip, "ssh", 22)
                if tls:
                    # the certificate names more than DNS does: a staging host, and the sister brand on the api host
                    san = [fq] + (["staging.%s" % dom] if host == "git" else []) + (["api." + brand] if host == "api" else [])
                    self.certs[(ip, port)] = self._cert(fq, san, "%s Issuing CA" % hosting.title())
            # what only the certificates reveal
            ip = take(key)
            self.a["staging." + dom] = [ip]
            org["hosts"]["staging." + dom] = ip
            svc(ip, "http", 443, tls=True)
            self.certs[(ip, 443)] = self._cert("staging." + dom, ["staging." + dom], "%s Issuing CA" % hosting.title())
            self.a["api." + brand] = [org["hosts"]["api." + dom]]
            if i == 1:
                self.flaky.add("api." + dom)
        for e in edges:
            self.certs[(e, 443)] = self._cert("*.cdn." + cdn_dom, sorted(cdn_cert_san), "%s Issuing CA" % cdn.title())

        # the first organization's office LAN
        home = self.orgs[0]
        corp = "corp.%s.test" % home["name"]
        home["corp"] = corp
        lan = [str(h) for h in ipaddress.ip_network(LAN).hosts()]
        self.gateway = lan[0]
        free = lan[19:199]   # the DHCP pool, .20 to .199
        rng.shuffle(free)
        macs = ["00:00:5e:00:53:%02x" % n for n in range(256)]
        rng.shuffle(macs)
        gw_mac = macs.pop()
        self.a["gw." + corp] = [self.gateway]
        self.ptr[self.gateway] = "gw." + corp
        sensors = ["sensor-a", "sensor-b"]
        self._sight(self.gateway, gw_mac, sensors, EPOCH, EPOCH + WEEK)
        counts = {}
        for kind, vendor in DEVICES:
            mac = macs.pop()
            counts[kind] = counts.get(kind, 0) + 1
            host = "%s-%d.%s" % (kind, counts[kind], corp)
            self.hostnames[mac] = host
            self.vendor[mac] = vendor
            n = 1 if kind in ("printer", "nas", "camera") else rng.randint(2, 3)
            cuts = sorted(rng.sample(range(EPOCH + 3600, EPOCH + WEEK - 3600, 3600), n - 1))
            spans = list(zip([EPOCH] + cuts, cuts + [EPOCH + WEEK]))
            self.leases[mac] = []
            for start, end in spans:
                ip = free.pop()
                self.leases[mac].append({"ip": ip, "start": start, "end": end})
                seen = sensors if rng.random() < 0.5 else [rng.choice(sensors)]
                self._sight(ip, mac, seen, start + rng.randint(0, 600), end - rng.randint(0, 600))
            last = self.leases[mac][-1]["ip"]
            self.a[host] = [last]
            self.ptr[last] = host
        # the file server is a NAS with a fixed name in DNS too
        nas = next(m for m, h in self.hostnames.items() if h.startswith("nas-"))
        self.cname["files." + corp] = self.hostnames[nas]
        # a MAC with no lease answers for the gateway for a while: ARP spoofing, as one sensor saw it
        self.spoofer = macs.pop()
        t = EPOCH + rng.randint(2, 5) * 86400
        self._sight(self.gateway, self.spoofer, ["sensor-b"], t, t + 1800)
        self.seeds = [self.orgs[0]["domain"], self.orgs[1]["domain"], "files." + corp]

    @staticmethod
    def _cert(subject, san, issuer):
        fp = hashlib.sha256(json.dumps([subject, san, issuer]).encode()).hexdigest()
        return {"sha256": fp, "subject": subject, "issuer": issuer, "san": san}

    def _sight(self, ip, mac, sensors, first, last):
        s = self.arp.setdefault(ip, {}).setdefault(mac, {"sensors": [], "first_seen": first, "last_seen": last})
        s["sensors"] = sorted(set(s["sensors"]) | set(sensors))
        s["first_seen"], s["last_seen"] = min(s["first_seen"], first), max(s["last_seen"], last)

    def block_of(self, ip):
        a = ipaddress.ip_address(ip)
        return next((b for b in self.blocks if a in ipaddress.ip_network(b["cidr"])), None)

    def dump(self):
        """Everything, as one JSON-able object (tuple keys spelled ip:port)."""
        d = {k: v for k, v in vars(self).items() if not k.startswith("_")}
        d["certs"] = {"%s:%d" % k: v for k, v in sorted(self.certs.items())}
        for k in ("flaky", "broken"):
            d[k] = sorted(d[k])
        return d
