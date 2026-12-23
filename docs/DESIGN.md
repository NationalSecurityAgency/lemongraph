# Design

What lg is for, what it is not, and the choices that follow. How it is built is in [ARCHITECTURE.md](ARCHITECTURE.md).

## Purpose

The loop is the one in the [README](../README.md): flows turn new graph data into tasks, adapters post results
back, and those results make more tasks. Seen from outside it is a streaming, graph-based pub/sub: a write is a
publish, a flow is a subscription, an adapter is a subscriber. It is not a general-purpose graph database. The graph
is the shared working state of one job, and everything else exists to make that loop fast, bounded and observable.

A flow can follow new graph matches automatically, or wait for a caller to choose which matches become work for
its adapter. With `autotask: false`, it makes no tasks from the stream; a caller uses inject
(`POST /lg/manage/job/{job}/adapters/{adapter}/inject`) to feed it selected matches from the graph. That caller can
be a person, the middleware or another service. An adapter that enriches records might run on every new match, while
one that opens tickets or acts on another system might be fed only chosen matches. Inject can also send a match through
an adapter again when its answer may have changed. Staged jobs let the middleware prepare work before enabling it;
disabled flows hold their work, and the visible `error` task state and bulk task updates let callers inspect and
redirect work afterward ([ADAPTERS.md](ADAPTERS.md)).

## Goals

- **Performance.** C and LMDB, one file per job, write-time indexes, linear-time regex, a forked process per
  connection. Measurements live in [PERFORMANCE.md](PERFORMANCE.md) and [OPERATIONS.md](OPERATIONS.md), not here.
- **A core without HTTP.** The core is a library with no HTTP in it, which keeps it testable on its own ([INTERNALS.md](INTERNALS.md)); `lgd` is its only supported client.
- **Self-contained deployment.** One C99 binary and a data directory, with LMDB, JSON handling, and compression built in.
- **A documented JSON API with interactive docs.** `docs/openapi.json` is the contract; `/docs/` serves it
  ([API.md](API.md)).
- **A users/roles seam.** Jobs carry `{user: [roles]}` and every route accepts `user`/`role`, so a gateway can scope
  access without lg owning authentication ([SECURITY.md](SECURITY.md)).
- **Bounded resources.** Request bodies, JSON depth, query size, regex size, per-query work and the usage history are
  all capped by construction ([OPERATIONS.md](OPERATIONS.md)).

## Non-goals

- **Clustering and sharding.** Deferred; a job is one file on one host.
- **Authentication and TLS.** lg trusts its caller. Put it behind a gateway, or on a unix socket with
  `--allow-uid`/`--allow-gid`. See [SECURITY.md](SECURITY.md).
- **A general query engine.** LGQL finds chains of nodes and edges. It has no aggregation, joins across jobs, or
  write clauses ([LGQL.md](LGQL.md)).
- **32-bit support.** Not verified for now.
- **Long-term storage.** lg is a system for automation, not an archive. Before the first release, format changes may refuse older job files without migrating them; data can be re-derived from the initial input. Dump/restore moves or copies jobs between compatible builds, not across incompatible versions. Whether future released versions will support job upgrades is undecided.
- **Compatibility with lg-lite.** The rewrite does not read lg-lite job files or msgpack, keep its old routes as aliases, or provide an importer or compatibility shim ([MIGRATING.md](MIGRATING.md)).
- **A `403 Forbidden`.** A job the caller may not open is a 404, the same as a job that does not exist, so a caller cannot probe for ids. Clients cannot tell "denied" from "missing".
- **Arrays of containers.** An array holds only scalars ([GRAPH.md](GRAPH.md#property-values-sets-not-lists)); a list of objects is an object keyed by a stable id, or separate nodes.
- **Incremental dump, or an offline tool for a closed data directory.** A dump is a full snapshot of one job; a backup is a loop over `GET /lg/job` plus dump. Both are deferred.
- **More than one server per directory.** One server per data directory is the only tested layout.
- **End-user adapter management.** Adapter flows are configured by the middleware tier, not by the people whose jobs
  they run on ([ADAPTERS.md](ADAPTERS.md)).

## Principles

- **The middleware owns job lifetime and adapter configuration.** lg never expires or deletes a job on its own, and
  clients delete jobs explicitly.
- **One read transaction per thread.** An LMDB rule that the library design follows rather than hides
  ([INTERNALS.md](INTERNALS.md#threading)).
- **All responses are JSON**, errors included. The exceptions are the landing page, the Swagger assets and the
  favicon.
- **No deprecated aliases.** A route or parameter that is replaced is removed and listed in
  [MIGRATING.md](MIGRATING.md).
- **Docs come from one source.** Routes, parameters and audiences are generated from `docs/openapi.json`; the rest is
  short prose that links to them. `make check` fails when a generated region is stale ([CONTRIBUTING.md](CONTRIBUTING.md#docs)).

## Deliberate trade-offs

- **Lazy durability by default.** Writes are not synced on commit; a helper process flushes a job after a quiet
  period (`--sync-delay`, default 5 s, at most `--sync-max`, 15 s). A crash can lose the last few seconds of writes,
  and on filesystems that reorder writes can damage a file. `--sync commit` syncs every commit. See
  [OPERATIONS.md](OPERATIONS.md).
- **OFD locks for macOS LMDB.** Stock macOS LMDB uses named POSIX semaphores. If a forked worker dies while
  holding one, other processes can remain blocked while another process still has the environment open. Retiring
  the master's other workers to reset the semaphore interrupts healthy requests and cannot close an independent
  LMDB client. LMDB's SysV alternative was rejected too: on macOS, `ftok` keys for distinct jobs can collide,
  while `IPC_PRIVATE` can leave semaphore sets behind after every holder dies ([KNOWN_GAPS.md](KNOWN_GAPS.md#platforms)).
  We instead put open-file-description (OFD) byte locks on each environment's existing `-lock` file: the kernel
  releases a dead worker's locks, and shared owner-death markers let LMDB repair without evicting other openers.
  The job format stays the same, but the lock-file signature differs from stock macOS LMDB
  ([OPERATIONS.md](OPERATIONS.md#macos-worker-crashes)). We expect binaries built against a newer SDK with a macOS
  10.12 or later deployment target to use this backend: the OFD `fcntl` commands existed in 10.12's private
  headers, and the backend probes runtime support when opening an environment. That expectation is not a runtime
  test on 10.12; a deployment-target load command alone proves nothing ([CONTRIBUTING.md](CONTRIBUTING.md#build)).
- **LTO is opt-in.** The default build is faster to compile; `make release` turns LTO on, in its own `build-lto/` directory.
- **Roles merge by union; removing is `$delete`.** A merge cannot say "remove" (the arrays are sets, and a union only
  grows), so a config body's `$delete` list names what to take away (`["roles", "alice", "reader"]`, `["roles", "alice"]`),
  the same verb that removes from meta, nodes and edges. It runs after the body's other writes, in the same transaction, and a
  member the body both sets and deletes is refused. Nothing caches authorization: it is checked each time a request opens the
  job, so a removal applies to the next open while an already-open request finishes on its snapshot.
- **A property is one blob; a write logs only what changed.** A container value (object or scalar array) grows by
  merging, and a whole-value log record per write would make the log quadratic in the value's size. So each (owner, key) holds one merged jsb blob, the log records
  a byte splice against the previous version when the change is small (one record of as many regions as the write
  changed, found element by element: a record per region would make each a version of its own, with its own header,
  its own place in the checkpoint count and its own rewrite of the current value), and the current value is kept whole in a
  derived table so merging never walks the log. The alternative, one record per member, was rejected for the read cost
  of reassembling a value and because it multiplies index entries. The price: a whole value is logged again every 4096
  splices (or sooner), so the log still grows with value size times writes over 4096, and every write copies the whole
  current value ([FORMAT.md](FORMAT.md#property-records-and-splices), [KNOWN_GAPS.md](KNOWN_GAPS.md)).
- **Why checkpoints, and why a long interval.** Splices alone would make an as-of read replay a value's whole history
  (seconds for very large values). A whole-value record every 4096 splices bounds that replay at the cost of
  storage: shrinking the interval makes the file larger, and only as-of reads, not current reads or writes, pay for a
  long interval. The measurements are in
  [OPERATIONS.md](OPERATIONS.md#property-churn-what-rewriting-a-large-value-costs).
- **Why scalar sets, and no property tree.** Arrays are sets of scalars so a merge is a union that repeats harmlessly,
  and every stored array is sorted and duplicate-free so the writer can join a small sorted batch with the stored
  array and the splice stays small. Breaking nested values into one property per path was measured and rejected: it
  wins only for indexing or querying inside a value, and costs records, index entries and whole-value read time
  everywhere else ([GRAPH.md](GRAPH.md#property-values-sets-not-lists)).
