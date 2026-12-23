# Performance

What lgd costs in disk, ingest time and query time, how it behaves under concurrent clients, large property values and
the adapter loop, and how to reproduce each number. The harness is
[`examples/bench/bench.py`](../examples/bench/bench.py): stdlib Python, one scenario per run, one scratch `lgd` on a unix
socket that it starts and removes.

```
make bench                                                    # graph scenario: chain, 100,000 nodes
make bench BENCH_ARGS="--shape hub --hubs 10"                 # a few nodes with very many edges
make bench BENCH_ARGS="--scenario concurrent"                 # readers and writers, one job and several
make bench BENCH_ARGS="--scenario values --members 1000,10000"  # one large property written again and again
make bench BENCH_ARGS="--scenario claims"                     # many small jobs, the adapter loop
make bench BENCH_ARGS="--shape random --degree 4 -n 1000000"  # 1M nodes, 4M edges (several minutes)
make check-bench                                                    # every scenario, small, part of `make verify`
```

Run it on the hardware you would deploy on: a build and a few minutes give numbers that mean more than the reference figures
below. Quote numbers only from a release (LTO) build; the first lines of the report name the build, `git` revision, CPU and
filesystem. `--smoke` checks the answers and makes no timing claim. Any `lgd` option can be set in the environment
(`LGD_SYNC=none`, `LGD_QUERY_BUDGET=...`); `--sync` is a shortcut. `--json FILE` writes the results as JSON.

The default run is 100,000 nodes on purpose: that is the most the inspector can draw ([UI.md](UI.md): a cap of 2,000 to
100,000 nodes, 30,000 by default), so a default job is one a person can open and look at. Larger runs are scale points,
not the baseline; the inspector stops loading a job above 2,000,000 objects.

Client-side generation and JSON encoding are not timed. The server's answers are checked against counts that follow from
the data, so a run fails on a wrong answer, not only on a slow one.

## What is measured

### graph

| Phase | What it does | Reported |
| --- | --- | --- |
| ingest | Posts all nodes (three properties each), then all edges, in batches of `--batch` (default 1000) | entities per second per pass, and the p50/p95 time of one batch |
| size | Job file length after each pass | bytes per node, per edge, and in total |
| queries | Each query repeated for at least `--query-secs` | p50/p95 per query, results per run, number of runs |
| restart | Stops `lgd` and starts it on the same directory | time until it answers; the first key lookup and the first type scan page |
| dump, restore | `GET /dump`, then `PUT /restore` of it | MB/s, entities/s, size of the restored job |
| update | Rewrites one property on every node, in batches | nodes per second, and the job's growth per node |

**Shapes.** `chain` links node *i* to node *i*+1. `random` gives every node `--degree` out-edges to random nodes. `hub`
links every node to one of `--hubs` hub nodes, so each hub has about *n*/`--hubs` incoming edges and a hub query walks a
very wide fan-in. Properties (`--props mixed`): `k` (a number, unique), `host` (about *n*/8 distinct values) and `tag` (50
distinct values), so a property query can be chosen to return one hit, a few, or *n*/50.

**Queries** (LGQL, see [LGQL.md](LGQL.md)): a key lookup that hits and one that misses, the first 1,000 of a type scan,
one and two hops from a key (the hub shape instead walks from a leaf to its hub, and from a hub to its first 1,000 neighbors and
to all of its neighbors), property equality with one hit, about eight hits and *n*/50 hits (a property that is not a
key is a scan), a property regex, and the first page of `delta`.

A query that exceeds the work budget (100,000,000 examined entities and regex steps by default, `--query-budget`) is
reported as `refused`, not timed. A scan costs about a microsecond per entity, so the budget is a minute or two of CPU:
it stops a runaway query, not a deliberate scan of a large job.

### concurrent

`lgd` forks a process per connection, so readers share no process and no lock, and writers to one job queue behind its
single write transaction. Steps, each `--secs` long (default 5) with `--clients` clients (default 4): one reader doing
random key lookups; all readers; one writer posting 100-node batches; all readers next to a writer on the same job;
writers on separate jobs; writers on one job. Reported: requests and nodes per second, p50/p95 per request. The final
node counts of the jobs are checked.

### values

One node with one large property, written again and again: a **set** (an array of ids, one more id per write), an
**object** (one member changed per write) and a **string** (replaced per write), each of `--members` ids of 36 bytes
(default 10,000; a comma list runs several sizes), `--writes` writes per case (default 1000). The content is random, so
neither the storage nor LMDB can fold repeated writes together (a string of one repeated character plateaus in size and
measures nothing). Reported: the first write, p50/p95 per write, the job's growth per write over the second half of the
run, a read of the node, and the job size at the end. See [OPERATIONS.md](OPERATIONS.md#property-churn-what-rewriting-a-large-value-costs)
for why the three behave differently.

### claims

Many small jobs, each carrying a flow (`{"adapters": {"bench": {"query": ..., "limit": 100}}}`) with `--job-nodes` nodes
(default 1,000 in each of `--jobs` jobs, default 100), so the instance holds 1,000 tasks of 100 records. An adapter claims
a task, reports one result node per record and finishes it, until a claim answers 204. Reported: job creation rate; claim
and report rate for one adapter process, and for `--clients` adapter processes at once; and the cost of a claim that
finds nothing in an instance with all those jobs.

## Reading the numbers

- **Size is the file length**, which counts pages LMDB has freed by copy-on-write and not reused yet. The split between
  the node pass and the edge pass therefore drifts with scale (the node-only figure falls from 404 to 324 bytes between
  100,000 and 1,000,000 nodes while the node-plus-edge total stays near 400 to 410); read the totals, and treat the split
  as approximate.
- **Growth per write is lumpy.** The `values` growth figure is a file-length difference. LMDB takes fresh pages for a
  large value's new copy and reuses freed ones later, so a set or an object that grows by a few hundred bytes of log per
  write can show zero over one stretch and a whole value's worth over the next. Use it for whole-value rewrites (the
  string case, where it is one value per write) and read the job size at the end for the others.
- **Queries are warm**: they repeat on a job that was just written, so the page cache is hot. Each timing includes the
  HTTP round trip on a unix socket with keep-alive. The restart step starts a new process on a warm page cache: it
  measures process start and the first touch of the mapped file, not a cold disk.
- **Run-to-run noise** is the first thing to measure on a new machine: run the same scenario three times. On a shared or
  virtual host it also moves with what the neighbors are doing, so repeat a surprising number at another time of day
  before believing it.
- A restored job is the same size as the original: dump is log-faithful, and restore replays it.

## Reference figures

These give a sense of scale; they are not a promise, and **your own run is the number that counts**. They were taken on
2026-12-02 with an LTO release build of `lgd` (the report's `git` line names the revision), on an Intel Xeon
Platinum 8488C in a virtual machine on a shared host (8 logical CPUs visible, `nproc` 4; ext4; unix
socket; default `--sync lazy`). The host's other tenants are unknown, so treat the figures as possibly pessimistic and
variable; dedicated hardware may be faster. The graph runs used one client and 1,000-node batches. Repeat runs on this box
differed by 10 to 15% for ingest and under 5% for size, which does not include whatever the neighbors were doing. The figures are rounded on purpose: this box gives no resource guarantees, so read them for scale and shape (flat, linear, a factor of two), not as targets. The harness above is how to get numbers for your own hardware.

| What | Figure |
| --- | --- |
| Size on disk | Roughly 400 bytes for a node with three properties and one edge, and about 100 for each further edge. 100,000 nodes and edges: about 40 MB; 1,000,000: about 400 MB |
| Ingest | Tens of thousands of nodes per second and over 100,000 edges per second at 100,000 nodes, somewhat less at a million. A 1,000-node batch takes a few tens of ms |
| Key lookup, one hop | A fraction of a ms, the same at 100,000 and 1,000,000 nodes; two hops on a degree-4 random graph about 1 ms |
| Type scan, delta | The first 1,000 (a query `limit`, a delta page): a few ms |
| Property scan, regex | Linear: about 1 ms per 1,000 nodes (about 0.1 s at 100,000, about 1 s at 1,000,000) |
| Hub (10 hubs) | A leaf to its hub, a fraction of a ms; a hub's first 1,000 neighbors about 10 ms; walking all of them about 15 microseconds each |
| Dump, restore | Dump tens of MB/s; restore on the order of 100,000 entities/s |
| Restart | `lgd` answers in about 10 ms at any size, and the first lookup is quick (page cache warm) |
| Concurrent clients | Readers scale with the number of clients (about 2 to 3 times one for four). One writer: tens of thousands of nodes/s. Writers on separate jobs add up; on one job they share. Readers next to a writer lose a third or more, and the writer about half |
| Large property values | A write to a set or object costs about 1 to 2 ms per MB of value, and replacing a string grows the job by one whole value per write; figures in [OPERATIONS.md](OPERATIONS.md#property-churn-what-rewriting-a-large-value-costs) |
| Adapter loop | Claim and report each about 1 ms for a 100-record task, so hundreds of tasks/s for one adapter; creating a job with a flow takes a few ms, and a claim that finds nothing a small fraction of a ms |

What holds on any hardware, because it follows from the design:

- Keyed access (lookup, hop, type or delta page) does not depend on the size of the job. Anything that scans (a property
  that is not a key, a regex) is linear in it, so seed such a query from a key, put the value in a key, or set a `limit`.
- A query that returns everything is as large as its answer: a hub with 100,000 neighbors costs 1.5 s however fast the
  machine, so page it.
- Edges to a few hubs are no slower to ingest or to look up than a chain; the cost is in reading a hub's whole fan-in.
- Readers share nothing and scale with the CPUs. Writers to one job queue behind its single write transaction; writers
  to different jobs do not.
- A property that changes in small regions (a set that gains a member, an object that changes one) costs time in
  proportion to its size and a small log record. A string that is replaced whole logs the whole value each time, so keep
  such a value small or make it an object ([OPERATIONS.md](OPERATIONS.md#property-churn-what-rewriting-a-large-value-costs)).

## Encryption

[Encryption at rest](OPERATIONS.md#encryption-at-rest) costs throughput on both sides of a page: LMDB stops reading pages straight from the page cache and decrypts each into private memory, and every page written is encrypted and tagged. The file size does not change (a few bytes per page for the tag). To measure your own, give the harness a cipher: it makes a random key in its scratch directory and starts `lgd` encrypted. Any scenario takes it, and the report names the cipher:

```
make bench BENCH_ARGS="--cipher builtin"               # the cipher linked into lgd
make LTO=1 crypto-plugins
make bench BENCH_ARGS="--cipher openssl"               # or sodium, or the path of a plugin
make bench BENCH_ARGS="--cipher openssl --crypto-options cipher=chacha20-poly1305"
```

The graph scenario (chain, 100,000 nodes, batches of 1,000, lazy sync), same box and conditions as the figures above; figures are rounded:

| | Plain | OpenSSL (AES-256-GCM) | libsodium (XChaCha20-Poly1305) | Monocypher, the default (XChaCha20-Poly1305) |
| --- | --- | --- | --- | --- |
| Ingest, nodes/s | 60,000 | 40,000 | 35,000 | 23,000 |
| Ingest, edges/s | 130,000 | 60,000 | 50,000 | 38,000 |
| Rewrite a property, nodes/s | 80,000 | 46,000 | 35,000 | 21,000 |
| Key lookup, p50 | 0.2 ms | 0.3 ms | 0.4 ms | 0.6 ms |
| One hop, p50 | 0.2 ms | 0.5 ms | 0.6 ms | 1 ms |
| Property regex scan, p50 | 130 ms | 220 ms | 270 ms | 270 ms |
| Restore, entities/s | 165,000 | 133,000 | 95,000 | 60,000 |

As a rule of thumb, against plain files: OpenSSL takes about 1.5 to 2 times as long for writes and for point reads (a key lookup, one hop) and about 1.7 times for a scan; libsodium about 2 to 3 times for writes and reads and about 2 for a scan; Monocypher about 3 to 4 times for writes and point reads and about 2 for a scan. Most of the loss comes from the machinery encryption requires, not from the cipher: LMDB maps pages in chunks and copies each page it reads into private memory. A cipher that only copies the page and stores a zero tag ran within about 5 to 15% of OpenSSL on every measure above. XChaCha20 was slower than AES on this CPU (AES-NI), and Monocypher, portable C without SIMD, about a third slower again than libsodium. It is the default because it needs nothing installed; on x86 and arm64 with AES support, load the OpenSSL plugin when throughput matters. Run-to-run noise on this shared host is as large as the smaller of these gaps, so read the table as an order of magnitude.

## Not measured

- Dedicated hardware: every figure above comes from one shared virtual machine.
- Encryption other than on the graph scenario's 100,000-node chain.
- Batch size: `--batch` is a flag, so a sweep is a shell loop, but none is reported here.
- Cold cache, and filesystems other than ext4.
- Many jobs at once (thousands) and the cost of listing them; the claims run holds 100.
- Adapters that report edges or large result properties; the claims run reports one small node per record.
- Fan-in and fan-out above the 100,000-neighbor hub, and walks of more than two hops on dense graphs.
- Long-running mixed load: hours of writes with readers, and the file growth that follows.
