# Network demo

> If you only read this: run `python3 examples/netdemo/demo.py --open --slow 0.3` (after `make`) and watch nine adapters map a made-up network from three seed names. Nothing touches the real network, and the same `--seed` always gives the same network and the same graph.

The demo generates a small synthetic internet and office LAN from one seed ([lgnet/world.py](lgnet/world.py)). Each adapter looks things up in it the way a real recon or enrichment tool would ask DNS, a scanner or a DHCP server, and posts what it found as graph data ([ADAPTERS.md](../../docs/ADAPTERS.md)). lg turns every new match of a flow into a task, so findings lead to more lookups until nothing new turns up. Everything uses names and numbers reserved for documentation: `.example` and `.test` domains, 192.0.2.0/24, 198.51.100.0/24 and 203.0.113.0/24, AS 64496 to 64511, MACs 00:00:5e:00:53:xx, and country codes XA to XH from ISO 3166's user-assigned range, named after countries in public-domain fiction (Ruritania, Graustark, Lilliput, Blefuscu, Brobdingnag, Laputa, Erewhon, Utopia).

## Running it

```
make check-netdemo                                      # from the repo root: the end-to-end test, about 5 s
python3 examples/netdemo/demo.py                        # needs an lgd (see below); prints what the graph shows
python3 examples/netdemo/demo.py --open --slow 0.3      # the view page in your browser while it runs, then until Ctrl-C
python3 examples/netdemo/demo.py --serve --slow 0.3     # the same, without opening a browser (prints the links)
python3 examples/netdemo/demo.py --seed 7               # another network
python3 examples/netdemo/demo.py --keep                 # leave lgd running at the end, to explore the job
python3 examples/netdemo/demo.py --dump world.json      # write the generated network out and stop
```

Which lgd it starts: `--lgd` names one. A path is used as it is; a bare name (the default, `lgd`) is the newer of the repo's `build-lto/lgd` and `build/lgd` (`make release`, `make`), else the `lgd` on `PATH`. The demo prints the one it started.

With `--serve`, the demo prints two links: its own view page (`/view/`, a dashboard with one LGQL query per panel) and lgd's inspector (`/inspect/#job=...`) for the same job, where the graph itself can be explored. The view page links to the inspector and to the audit page too. `--slow S` holds every adapter answer back S seconds, so the graph can be watched growing.

Across the top of the view is the job's history. Each tick is one result an adapter gave, colored by adapter, from the job's audit trail (`GET /lg/job/{job}/audit`). A hollow tick is a result that wrote no data, such as the retry and the error. Move the slider, click a tick, or step with the arrow keys, and every panel re-runs its query as the job stood then (`?stop=N` on the query). The tasks panel is rebuilt from the audit rows up to that point, and the inspector link opens the same moment (`#job=...&txn=N`). Play replays the run result by result, live follows new data, and the legend hides an adapter's ticks.

## The adapters

| Adapter | Flow query | Looks up |
| --- | --- | --- |
| `resolver` | `n(type='domain')` | A, CNAME, MX and NS records |
| `reverse` | `n(type='ip')` | the address's PTR name |
| `netblock` | `n(type='ip')` | the netblock, the AS announcing it and the country it is registered in |
| `sweep` | `n(type='netblock')` | reverse DNS over the whole block, which finds hosts no name points at |
| `geoip` | `n(type='netblock')` | the country a geolocation database places the block in |
| `arp` | `n(type='ip')` | the MACs two LAN sensors saw answering for the address, and when |
| `dhcp` | `n(type='ip')` | the gateway's lease table: MAC, hostname and vendor class of each device |
| `scanner` | `n(type='ip')`, `autotask: false` | open ports and the software behind them |
| `certs` | `n(type='service',tls=true)` | the certificate on a TLS service and the names it lists |

The scanner makes no tasks by itself. Scanning is active, so an operator picks what to scan and injects it (`POST /lg/manage/job/{job}/adapters/scanner/inject`). Here the operator is `demo.py`: after each pass it injects the addresses announced by the first organization's own AS that have not been scanned yet, until there are none.

## What it shows

- **Expansion.** Three seed names become about a hundred nodes. Scanning leads to certificates, certificates name hosts DNS never mentions (a staging host, a sister brand's domain), the resolver resolves them, and those addresses are scanned in turn.
- **Convergence.** Domains share name servers and addresses. On the LAN, a laptop that held three addresses in a week is one `mac` node with three `leased` edges.
- **Sources that disagree.** The registry (`netblock`) and a geolocation database (`geoip`) both say where a block is, each under its own key of the block's `country` object (`{"registry": "XA", "geoip": "XC"}`). lg merges objects key by key, so neither overwrites the other: the CDN's block is registered in one country and served from another, and the graph shows both.
- **An anomaly to find.** The gateway's address was answered for by two MACs: the router's, seen all week by both sensors, and one with no DHCP lease, seen by one sensor for half an hour. That is ARP spoofing, and one query finds it: `n(type='ip')->e(type='arp')->n(type='mac')`, grouped by address.
- **The task protocol.**
  - A lookup that fails with a transient SERVFAIL goes back as `retry` and succeeds when claimed again.
  - A name server that never answers ends in `error`, with the reason in `details`.
  - The scanner's task takes longer than its one-second lease, so the scanner touches the task as it works (`POST <location>/touch`). The task is never handed out twice.

Some queries to try in the inspector:

```
n(type='domain')->e(type='ns')->n(type='domain')
n(type='mac')->e(type='leased')->n(type='ip')
n(type='netblock')->e(type='located_in')->n(type='country',name='Lilliput')
n(type='service',tls=true)->e(type='presents')->n(type='cert')->e(type='san')->n(type='domain')
n(type='software',product='OpenSSH')<-e(type='runs')<-n(type='service')<-e(type='listens')<-n(type='ip')
```

## Files

- `demo.py` starts lgd (or uses `--lg URL`), creates the job, runs the adapters and the operator's scans, and prints the report. With `--serve`, it also runs the view server.
- `lgnet/world.py` generates the network from the seed; `lgnet/adapters.py` holds the adapters and their flows; `lgnet/facts.py` holds the operator step, the report's grouping and the in-memory crawl the test compares against; `view.html` is the view page's panels.
- [`../common/`](../common) is shared with the [file triage demo](../fsdemo/README.md): `lgdemo/client.py` is the lg client, `lgdemo/runner.py` the claim, work and report loop (with the lease touch), `lgdemo/server.py` the view server, and `view/demo.js` the view page's shell (the history track and the panels), built on lgd's own UI modules, which the view server passes through from lgd.
- `test_netdemo.py` is what `make check-netdemo` runs. It checks that a seed always gives the same network, that the graph in lgd is exactly what the same crawl gives in memory, and that the facts above are there.
