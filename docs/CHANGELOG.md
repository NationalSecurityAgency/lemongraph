# Changelog

This is a bulk changelog from the lg-lite branch. Each line points at the page that holds the detail. For what moved relative to the Python lg-lite, and what to do about it, start with [MIGRATING.md](MIGRATING.md).

## Initial public release

A ground-up rewrite of LemonGraph's lg-lite as a C server (`lgd`) on an internal core library (`liblg`), replacing the Python implementation. It keeps the lg-lite model (adapters as independent processes, a graph per job, data-driven tasking) and changes most of the surface.

### HTTP API

- One JSON API with every route under `/lg`; `GET` is read-only (claiming is `POST`); no msgpack. An OpenAPI description at `/openapi.json` and Swagger UI at `/docs/` are served with it ([API.md](API.md)).
- `POST /lg/adapter/{adapter}/{job}/{task}/touch` restarts an active task's timeout and nothing else (no body needed, optional `timeout`, no audit row), answering the task header; posting `{"state": ["active"]}` to the task still works, and like a touch records no audit row unless it carries graph data or `details` or changes the state.
- Identifiers are named for what they identify, the same in bodies, query parameters, path templates and headers: `job`, `task` and `adapter` (`X-LG-Job` on a create); `id` is left for node and edge IDs. URLs are only in headers (`Location`); a body carries the identifiers a client needs to build one (a task's `adapter`, `job` and `task`).
- Routes grouped by caller for path-based gating: `/lg/job/…` (users), `/lg/manage/…` (middleware), `/lg/adapter/…` (adapters).
- Strict, uniform parameters (unknown names are 400, the query string wins over the body) and JSON errors that say what to do next.
- gzip and deflate in both directions; CORS only with `--cors-origin`.
- Long poll, on by default, for the adapter claim and for delta (`wait=SECONDS`, `--max-wait`); a held request counts as idle when the pool sheds ([ADAPTERS.md](ADAPTERS.md#claim), [OPERATIONS.md](OPERATIONS.md)).
- Connections: a pool of forked children that evicts the idle one when full, with a periodic warning in the log; unix sockets with uid/gid allow-lists. HTTP/1.0 requests get an HTTP/1.0 response and close after it ([DEPLOYING.md](DEPLOYING.md#listening)).
- Access: users and roles, taken away with a config `$delete`; a `user` or `role` is 1 to 1024 bytes of text without control characters, in requests and in the roles map; no authentication or TLS in lgd ([SECURITY.md](SECURITY.md), [DEPLOYING.md](DEPLOYING.md)).
- Settings changes: every transaction that changes a job setting (roles, `enabled`, `priority`, `paused`, `config`, adapters) leaves a row with who made it (a scoped write's `user`, else the `actor` an unscoped write gave), the requested roles that user holds, and the `reason` it gave; `GET /lg/manage/job/{job}/changes` lists them with old and new values side by side, and dump, restore and clone carry them ([AUDIT.md](AUDIT.md#settings-changes)).

### Jobs and data

- A key schema per job (`keys`) defines node and edge identity; the default is `type` and `value` ([GRAPH.md](GRAPH.md), [FORMAT.md](FORMAT.md#key-schema)).
- `meta` (free-form) and `config` (middleware-owned: roles, `enabled`, `priority`) are separate; flows and tasks live inside the job file, so they travel with a dump or restore.
- A user pause (`POST /lg/job/{job}/paused`) beside the operator's `enabled`.
- Job list: `summary` (each job's status, paged back from the newest with `cursor`, with the `meta` keys asked for), and `modified_after`/`modified_before` beside lg-lite's `created_after`/`created_before`, and roles in the index so a user's jobs are listed without opening each one. Job reads (status, summaries, the whole job) carry the `pos` a conditional write takes, and the status carries `enabled`, `paused` and `priority`. The adapter backlog (`GET /lg/adapter`, or `/lg/adapter/{adapter}`) gives each flow query's `ready` jobs and `active` tasks.
- Staged jobs with a recorded `boundary`; clone by initial input or by query ([JOBS.md](JOBS.md)).
- Log-faithful dump and restore; selective `lg-export` of what a query selects, and import of it into an existing job, atomically ([FORMAT.md](FORMAT.md)).
- `$delete` on nodes, edges, properties and set entries, and on members and set entries of the job meta and config; `if_pos` and `$updateID` preconditions (on an entity, the meta or the config) for atomic read-modify-write, answered 409 `CONFLICT` on a miss; every position a client sees is a transaction id ([GRAPH.md](GRAPH.md)).
- Property values: arrays are sets of scalars, stored sorted; a large value that changes a little logs a byte splice of the regions that changed, not the whole value; every name lg generates starts with `$` ([GRAPH.md](GRAPH.md), [FORMAT.md](FORMAT.md)).

### Flows, tasks and adapters

- lg-lite's flow and task model is kept (batching by `limit` with a buffer, time-based task ids, writable flow `pos`, `autotask`, task `retries`, the task list and bulk update, inject by query); new is a paged task list, a bulk update that works in chunks and is split by caller (a user retries or voids, the operator updates and deletes), and an adapter's task fetch ([ADAPTERS.md](ADAPTERS.md), [JOBS.md](JOBS.md)).
- Claiming is priority-aware and fair across jobs, from a rebuildable index that keeps lg-lite's per-adapter job queue, so a claim reads only the jobs with work for its adapter ([ARCHITECTURE.md](ARCHITECTURE.md)).
- A task carries only the `meta` and `config` keys the adapter names, the meta as of the task's newest record and the config as it is when handed out, each with the `$updateID` it was read at ([ADAPTERS.md](ADAPTERS.md#getting-per-job-settings-meta-and-config)).
- A task record shows its nodes and edges as of the end of the transaction it matched in, as lg-lite's did, and keeps that position through the buffer, re-reads and retries, so what a job's tasks contain does not depend on adapter timing ([ADAPTERS.md](ADAPTERS.md#tasks-batch-matches)).
- A task's `details` may be any JSON value up to 64 KiB, as in lg-lite (a structured error, a stack trace), and the audit row keeps them whole. A task is stored as adjacent rows under the task id's 16 bytes: a small header that claims, touches and results rewrite, and its records written once. Details, the task's and the audit row's alike, are kept once per distinct value in a table of their own and deflated when long, so a stack trace that a task and its audit row share, or that many results repeat, is stored once. An audit row names the claim its result answers instead of repeating the task, adapter, retries and claim time, so a typical row is about a dozen bytes ([FORMAT.md](FORMAT.md#tables), [AUDIT.md](AUDIT.md#how-it-is-kept-and-what-it-costs)).
- Flows catch up as lg-lite's did: a write that a caught-up flow finds no match in moves its position past it, so the flow and its job are not ready for an adapter until a write matches ([JOBS.md](JOBS.md)).
- Open tasks go out in the order they become claimable: a retry first, then lapsed tasks in the order their timeouts ran out, as lg-lite's retry index had it; a claim stops at the first task that is not yet due ([ADAPTERS.md](ADAPTERS.md)).

### Queries and delta

- A job query streams its whole answer, one record per line as export does: a header (`pos`, and `meta` for a kept gate), the chains, and a trailer with the chain count, `more` when `limit` cut it, or the error that ended it after the first byte. There is no paging: the budget and deadline cover the whole answer, a client may stop reading whenever it likes, and `--query-max-time` bounds how long an answer stays open; `limit` has no default ([LGQL.md](LGQL.md#answers)).
- A streaming query (`start`) reads its window one transaction at a time, each as of its own end, as lg-lite did and as a flow does, so its answers do not depend on when a client polls, and writes a checkpoint after each transaction to resume from. Chains come in search order, not sorted, each once: a match holding several changed entities is reported from the first only, and a chain that leaves out an element telling two matches apart (an edge between its nodes) is returned once, ad hoc or streaming, through a fixed-size cache ([LGQL.md](LGQL.md#reading-a-stream)).
- `GET|POST /lg/job/query` runs a query across jobs, paged by job ([LGQL.md](LGQL.md#querying-many-jobs)).
- Set markers for array members (`?` some member, `!` none, `@` the whole set, with subset and superset); typed key fields, with adjacency seeks on edge keys; `$updateID` and `$last_modified` are queryable, and a lower bound narrows the search to the part of the log that touched them; the `meta()` gate on a job's meta (`meta(owner='ann'):n(...)`), which returns the meta in the answer header; `!key` tests that a property is absent, and `@key = []` that it is the empty array. A chain must keep at least one element: one that hides them all (`@n()`) is a parse error.
- A linear-time regex engine, a work budget, a deadline and size caps; a query is validated when a flow is configured.
- A streaming query (a flow's, or `start`) ignores changes to properties its tests never name, so its cost follows the changes it can see, not every write to the job ([LGQL.md](LGQL.md#streaming)).
- `GET` or `POST /lg/job/{job}/delta` with transaction-id cursors; read-only. `stop` bounds it at a transaction, or takes a reader back to an earlier one, and the header's `stamp` says when the state it holds was committed ([GRAPH.md](GRAPH.md#model)). A change to the job meta travels as a diff (`[0, {"meta": <merge body>, "remove": [<paths>]}]`), so a large meta costs a reader only what changed.

### Audit and provenance

- One row for every result a task is given (task, adapter and the instance of the claim it answers, state change, attempts, timing, txn range and the reason given), read with `GET /lg/job/{job}/audit`, and `GET /lg/job/{job}/writes` for what a txn range added, set and deleted ([AUDIT.md](AUDIT.md#the-audit-trail)).
- `config.audit: false`, given when a job is created, keeps no audit trail or claim log for it; it cannot change afterwards, and dump, restore and clone keep it. Settings changes are recorded either way ([AUDIT.md](AUDIT.md#a-job-without-an-audit-trail)).
- One row for every claim that hands out a task, with an optional `instance` string the adapter sends to name its process (1 to 255 bytes; each job keeps every distinct one), read with `GET /lg/job/{job}/claims`; adapter names may be 255 bytes ([AUDIT.md](AUDIT.md#the-claim-log)).
- `GET /lg/job/{job}/provenance` names the transactions behind property values, nested members or set entries (several paths per request, or every property of the record), now or as of a transaction, each with the task result, adapter and adapter instance that logged it. Each answer also names the transaction that created the node or edge, and `record=0` traces the job's own `meta` ([AUDIT.md](AUDIT.md#tracing-a-value)).

### Web UI and observability

- A web UI with an inspect view at `/inspect/`, an admin view at `/admin/` and an audit view at `/audit/` ([UI.md](UI.md)).
- The inspect view's Record and Meta views fill the graph stage with a tree of the record's values (or the job's meta), colored by the adapter that wrote each, filterable by writer and pinnable to the transaction behind a value (`sample=N` on the provenance route lists up to N values per transaction).
- A time control moves every inspect view to any transaction of a job, by slider, number, step buttons, the wheel or the `[` and `]` keys, or tracks the latest; the graph is moved live in place, so scrubbing shows it change.
- `GET /lg/manage/usage` for disk, host, process and adapter throughput, streamed, listing the adapters active in the last 24 hours ([OPERATIONS.md](OPERATIONS.md)).

### Storage and the core

- The bundled LMDB 1.0 line, with optional encryption at rest (`--key-file`, Monocypher linked in, other ciphers as plugins) and no index over property values ([OPERATIONS.md](OPERATIONS.md), [GRAPH.md](GRAPH.md)).
- An owner index makes a node's or edge's `$updateID` and `$last_modified` one seek, however many properties it has ([FORMAT.md](FORMAT.md#tables)).
- The job index keys its rows by 16-byte packed job ids and keeps per-adapter rows (claim rotation, throughput) and its own bookkeeping in tables of their own ([FORMAT.md](FORMAT.md#the-index-file)).
- Nothing to install beyond a C compiler and libc: compression is the vendored miniz (`core/zc.c`), so `lgd` no longer needs a system zlib, and HTTP's gzip and deflate encodings are always available ([ARCHITECTURE.md](ARCHITECTURE.md)).
- `liblg`, the engine without HTTP, as a static library that `lgd` links, with a native API and a request API (internal: not installed, no stability promise); `lg_graph_set_json` and its variants store the canonical form ([INTERNALS.md](INTERNALS.md)).

### Tests, examples and docs

- C tests, a black-box HTTP suite whose every response is checked against the OpenAPI spec, UI tests, sanitizer builds and benchmarks ([CONTRIBUTING.md](CONTRIBUTING.md)).
- `examples/netdemo/` (an offline network demo generated from one seed: DNS, netblocks, certificates, port scans, DHCP and ARP, with a view page; `make check-netdemo`), `examples/fsdemo/` (offline file triage: collections hashed into a content-addressed store, typed and unpacked recursively into trees, one job per collection, with a tree browser; `make check-fsdemo`; [examples/fsdemo/README.md](../examples/fsdemo/README.md)) and `examples/bench/bench.py` (`make bench`) ([examples/netdemo/README.md](../examples/netdemo/README.md), [PERFORMANCE.md](PERFORMANCE.md)).
- Reference pages generated from the spec and kept in step with it ([CONTRIBUTING.md](CONTRIBUTING.md#docs)).
- `make deps-update` checks all six vendored upstream pins and previews an exact version or commit before applying a verified update; normal builds stay offline ([third_party/README.md](../third_party/README.md#updating)).
- `make deps-audit` gathers OSV and upstream advisory links for the pinned vendors for a manual release review; it makes no claim of complete coverage ([third_party/README.md](../third_party/README.md#advisory-review)).

## The Python lg-lite (3.x)

The history of the project this replaces is in the old repository's `CHANGELOG.md`, on its `lg-lite` branch; the last entry is 3.4.2 (2023-02-15). It is not copied here because most of it describes code that no longer exists.
