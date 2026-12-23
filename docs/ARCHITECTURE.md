# Architecture

How lg is built. Why it is built that way is in [DESIGN.md](DESIGN.md).

## Architecture goals, and where they hold

Each line says what the code does today.

- **liblg works without HTTP.** Holds. `core/` builds into `build/liblg-core.a` with no dependency on `server/`,
  `glue/`, and it bundles LMDB, jsb and miniz; `lgd` and the tests use it
  directly. It is internal: nothing of it is installed, and its API carries no stability promise ([INTERNALS.md](INTERNALS.md)).
- **The request and native APIs have no callbacks.** Holds for `lg_req*` (start, read chunks, free), for
  `core/store.h` (transaction handles and iterators: you call, it never calls you), for the LGQL matcher
  (`lg_ql_open*`, `lg_ql_next`, `lg_ql_close`) and for every sequence below it: `lg_job_list_*`, `lg_work_*`,
  `lg_flow_*`, `lg_index_rows_*` and `lg_index_tp_*` are all open/next/close, and a new job is a handle
  (`lg_job_new`, `lg_job_graph`, then `lg_job_publish` or `lg_job_discard`). It does *not* hold for the hooks:
  `lg_set_log` (a level per subsystem, `lg_set_log_levels`), `lg_set_clock`, `lg_set_sync_hook` and the allocator are hooks.
- **No hidden global state.** Holds, and `make check-globals` (part of `make check`) verifies it: it compiles every
  first-party source and fails on any `.data`/`.bss`/TLS symbol not on the allowlist in `tools/check_globals.sh`.
  State lives in an `lg_t` (one per server child or test) or in the caller's own structs; tuning such as the
  ingest pre-index threshold is a parameter (`lg_ingest_tuned`). Allowed: constant tables, `g_stop` (signal flag in
  `server/http.c`), `sd` (`lgd`'s own application state), and the fault-injection counter that exists only in
  `LG_FAULT_INJECT` builds. `lg_t` itself is not thread-safe.
- **A pluggable allocator.** Partly. Memory handed to callers and the request layer's own buffers go through it, and
  must be freed with `lg_mem_free`. The rest inside the core, scratch and working state alike (`lg_jbuf_t` buffers, the
  state of a streaming query), is plain libc `malloc`, and LMDB, miniz and the HTTP server use libc.
- **Allocation failure is an error.** Holds in the core: out-of-memory comes back as `LG_E_NOMEM` (`lg_req` returns NULL
  only when it cannot even make the request object). `tests/core/alloc.c` sweeps failures through the request paths.
- **One error currency.** Holds above the storage engine: every call returns `LG_OK` or an `lg_err_t`; errno values and
  the engine's codes stay inside `lg.c`, `db*.c`, the context and `hash.c` (`lg_random`), where each is translated at the call that
  produced it. The detail text lives on the `lg_t`, the sticky failure on the txn. `make check-errno` greps the layers
  above for stray raw codes.
- **Bounded by construction.** Holds: body size, JSON depth, LGQL query/regex size, the per-query work budget
  (`LG_QUERY_BUDGET`, 100,000,000 entities) and wall-clock deadline (`LG_QUERY_DEADLINE_MS`, 5 minutes, reader waits excluded) and the usage rings (60 minute slots, 24 hour slots per adapter) are
  fixed or configurable caps. Not bounded: a full-stream query, dump or large usage answer holds a read snapshot for as
  long as the client takes to read it ([KNOWN_GAPS.md](KNOWN_GAPS.md)). The adapters with throughput counters are
  the ones active in the last 24 hours: a counter write sweeps out an expired neighbor row, so the rows, and the
  streamed `/lg/manage/usage` answer, follow the active adapters rather than every one that ever claimed.
- **Single sources of truth.** Holds: `docs/openapi.json` for HTTP (the C route and parameter tables are tested against
  it), the job file's log for graph state, and `.index.db` as a cache that is thrown away and rebuilt when missing,
  corrupt or the wrong version.
- **C plus libc.** Holds. Bundled in `third_party/`: LMDB, jsb, xxhash, miniz (deflate, through `core/zc.c`: HTTP's
  gzip and deflate encodings, both ways, and stored details), Monocypher (the
  default cipher, linked into `lgd` through `crypto/monocypher.c`) and swagger-ui (served at `/docs/`, stored gzipped).
  The core uses pthread mutexes and condition variables for its database handles, and starts no threads.

## Layers

A layer depends only on the layers before it in this list (and `syncd` only on `core/`).

1. **liblg core** (`core/`): [`lg.c`](../core/lg.c) (the graph: log and indexes) over `db.c` (transactions, cursors and iterators)
   and the storage seam beneath it: `db_be.h` (transactions and ordered tables) and `db_ns.h` (the namespace of database files),
   both implemented by one linked-in backend, `db_lmdb.c` and `db_ns.c`, one LMDB file per database. Beside them `lg_ctx.c` (context),
   `lg_error.c` (error currency), `crypto.c` (encryption at rest, with the ciphers in `crypto/`).
   Around the graph: `ingest.c` (writes), `derive.c` (`$depth`/`$cost`), `merge.c`, `splice.c` (splice regions: finding, encoding, applying), `value.c`, `valcmp.c`, `keys.c` and
   `hash.c` (values, keys, identity), `prov.c` (which txns wrote a property value), [`lgql*.c`](../core/lgql.c) and `regex.c` (queries), `delta.c` (change feeds),
   `flow.c` (adapter ids, flows, the record buffer), `task.c` and `task_ops.c` (tasks: store, work walk, reads, inject; claim, post, finish, update), `audit.c` (the report and claim logs), `detail.c` (task and result details, stored once per distinct value, deflated through `zc.c`), `change.c` (the settings change rows, written as a txn's log segment closes), `names.c` (short strings by number, per kind) with the table helpers in `tbl.h`, `job.c` (job files), `index.c` (global job
   index), `dump.c`, `export.c`, `import.c`, `clone.c`, `usage.c`, `osal.c` (the OS abstraction layer: one call for what differs between operating systems).
2. **Native API** (`core/store.[ch]`): jobs, graph writes, flows, claim and finish as typed C calls, for a process that
   embeds liblg and drives jobs itself. It is where the policy that a bare transaction lacks lives, once: the access
   check, retry on map growth, index upkeep, completion counters and sync notices. Inside one job the caller holds a
   transaction handle (`lg_store_begin` ... `lg_store_commit`) and with its txn the whole graph API, so nothing is
   shuffled through JSON; enumerations are iterators. There are no callbacks: a callback cannot be left early, resumed or
   composed with the caller's own loop, and the retry on a full file is the one thing a handle cannot hide (the write
   has to be redone), so it is a documented loop rather than a promise that user code may run twice. The same rule
   shapes waiting for work (`wait.c`, long polling): a handle the caller polls between its own sleeps, which reads
   the storage's change stamp and takes a read-only look only when it moved, so core owns no sleep and no timer.
3. **Request API** (`core/req.[ch]`): `lg_req(lg, op, args, body)`, one function for every operation, as a thin layer
   over the native one: it parses the jsb body, calls `lg_store_*`, and renders the jsb answer. What it adds is the
   request-shaped policy, so `lgd` and the tests that call it get the HTTP API's behavior without a server in between:
   argument validation (ids, keys, bulk limits), the masking of denied jobs as `no such job`, and the id/task/location
   a request produced (`lg_req_job`, `lg_req_task`, `lg_req_location`).
4. **Generic forking server** (`server/http.[ch]`): HTTP/1.1 keep-alive, HTTP/1.0 close, limits, CORS; knows nothing about lg.
5. **HTTP/JSON glue and `lgd`** (`glue/`, `lgd/`): routes, parameter tables, JSON to jsb conversion with spooling,
   error mapping, compression; `lgd` is the command line. The glue is a transport shim: a declarative route table
   (op, body kind, reply kind, header flags, binder) plus per-route parameter tables turn a request into
   `lg_args_t` and a jsb body, call `lg_req`, and map the answer to a response. It holds no graph or job policy, but it
   does own what is specific to a connection: clamping `wait=` to `--max-wait` and holding an empty claim or delta
   until the core's wait handle says something changed (retrying `lg_req` while `lg_req_idle` says the answer was
   empty), `Retry-After` on a shed or shut-down hold and on a refused connection, and the one-time setup of an `lg_t`
   (`lg_set_*` for logging, query limits, the sync hook and the cipher, then `lg_index_boot`).
6. **syncd** (`syncd/`): the debounced flush helper.

The layering holds by `grep` over the `#include "..."` lines and by the compiler's include paths: `core/` includes nothing from
`server/`, `glue/` or `syncd/`, which are not on its path (only `core/` and jsb are; of the core files, only `db_lmdb.c` sees LMDB,
behind the `db_be.h` seam, and only `hash.c` sees xxhash); `server/` includes only `core/ascii.h` and `core/osal.h` (the OS abstraction layer, implemented in `osal.c`) from `core/`; `syncd/`, `glue/` and `lgd/` include only the `WEB_HDRS` headers of `core/` (`make check-layers` compiles them, and `server/`, against that set alone); `glue/` is where the two meet.

## Module map

| Directory | Contents |
| --- | --- |
| [`core/`](../core) | liblg: [graph](GRAPH.md), [LGQL](LGQL.md), [jobs](JOBS.md), [format](FORMAT.md), native and request APIs |
| [`server/`](../server) | generic HTTP server |
| [`glue/`](../glue) | routes and JSON glue |
| [`lgd/`](../lgd) | the daemon: options, the cipher loader |
| [`syncd/`](../syncd) | background flusher |
| [`crypto/`](../crypto) | cipher plugins for encryption at rest: Monocypher (linked in by default), OpenSSL, libsodium |
| [`ui/`](../ui) | the web UI ([UI.md](UI.md)): vanilla ES modules, no build step, embedded into `lgd` and served at `/inspect/`, `/admin/`, `/audit/` and `/ui/`; also `lemon.png`, the favicon (`/favicon.ico`), which `lgd` embeds even with `UI=0` |
| [`examples/`](../examples) | the network and file triage demos, the code they share (`examples/common/`), and the benchmark workloads |
| [`tests/`](../tests) | `core/` C tests, `http/` black-box tests, `server/`, `glue/`, `syncd/`, `ui/` (node tests and a browser smoke test) |
| [`third_party/`](../third_party) | lmdb, xxhash, jsb, monocypher, swagger-ui |
| [`docs/`](.) | these pages; [`openapi.json`](openapi.json) is the source of the API reference |
| [`tools/`](../tools) | doc generator, link checker, the layering and global-state checks, the asset embedder |

## Concurrency model

- `lgd` **forks a child per connection**. Each child is single-threaded and has its own `lg_t`; children share nothing
  but files.
- **One read transaction per thread.** LMDB's default thread-local reader slots apply (the library does not set
  `MDB_NOTLS`), so a thread has at most one read transaction on a job, and write transactions nest.
- **Single writer per job.** LMDB allows one write transaction per file at a time; a second writer waits. Jobs are
  separate files, so writers to different jobs do not contend. Because a check made inside the write transaction cannot race another writer, `if_pos` and `$updateID` preconditions ([GRAPH.md](GRAPH.md#conditional-updates)) are true compare-and-swap, with no lock of their own. The reader-slot count is `lg_graph_opts_t.max_readers`.
- **No threads in the core.** A query keeps its read snapshot, the matcher's iterator and its seen cache open in the
  request, and each `lg_req_read` that runs dry renders the next chunk on the caller's thread. The snapshot is the
  caller thread's one read transaction until the last chunk is read or the request is freed.
- **Debounced sync.** With `--sync lazy`, writers do not sync. They tell the sync hook, and a helper process
  (`syncd`) flushes each job after `--sync-delay` of quiet or `--sync-max` after its first unflushed write.
  The helper uses `--sync-threads` workers (default 8), each with its own `lg_t`.
- **The index** is shared by all children through its own LMDB file; its totals and rotation state are updated in the
  same transaction as each row. A helper process forked at startup builds or reconciles it once, in batches (one
  write transaction per batch, under a file lock so only one process builds); until it is complete, requests scan.

## Data flow

**Ingest** (`POST /lg/manage/job/{job}`): the glue parses JSON into a jsb body, spooling to a temp file past `--spool-at`.
`lg_req(LG_OP_JOB_POST)` calls `lg_store_begin` for a write handle (it opens the job file and begins the write transaction), and `lg_ingest` applies the body
all-or-nothing in a nested transaction. Writes create no tasks: a claim reads the flow's query forward from its saved position (`lg_task_claim_prep` on a read transaction, then `lg_task_claim` fills a task from that read, transaction by transaction until the task is full, buffering what the last transaction yielded beyond the flow `limit` for the next claim). Commit runs the derive pass (`$depth`/`$cost`) before it finishes. On map-full the job is grown and the request redone, up to 8 times. Then the
index row is refreshed with the job's new size, and the sync hook is told.

**Property write** (`lg_graph_set`, inside any write transaction): the stored value is read in place from `propval` (or the
`scalar` table for a whole-value version), merged with the new one by `core/merge.c`, and compared byte for byte. An
equal result writes nothing. Otherwise `core/splice.c` finds the regions that differ, element by element, and they
are logged as one splice record when they are much smaller than the value, or the whole value is logged; the new current value replaces the old in `propval`. Nothing on this path
follows a chain of records. Reads at an older point (`asof`, dump, as-of queries) walk back to the nearest whole
value and apply the splices after it, at most 4095. Why this shape, and its cost, is in [DESIGN.md](DESIGN.md);
the record layout is in [FORMAT.md](FORMAT.md#property-records-and-splices).

**Claim** (`POST /lg/adapter/{adapter}`, `LG_OP_ADAPTER_CLAIM`): read the adapter's queue in the index, the running
jobs whose row shows work for it that is ready now (lg-lite's per-adapter priority queue: the jobs with no work for it
are not read at all); serve the highest priority level that has any, starting after the job last claimed at that
level (rotation is stored in the index). Each candidate is checked by peeking into the job, because a row can be
stale; if it is wrong, the row is refreshed and the next candidate tried. The same peek reads the flow's stream ahead
(`lg_task_claim_prep`), so for the first job with a claimable task a short write transaction builds the task from that read
(reading only what committed since), marks it active with its timeout, and the answer is the task and its records; a read
that another claim overtook is done again. The index records
the rotation and the claim count in one transaction.
