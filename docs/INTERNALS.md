# The native layer (liblg)

> If you only read this: `core/` is the library `lgd` is built on, and this page says how to call it as `lgd` and the tests do. It is not a supported embedding API: nothing is installed, there is no shared library, no stable ABI and no promise that a name or signature survives the next change. A program that wants a job store should run `lgd` and use the [HTTP API](API.md). [The call sequence](#the-call-sequence-native) is a good place to start; [ARCHITECTURE.md](ARCHITECTURE.md) shows how the layers fit.

liblg is the whole job store, query engine and task state machine without HTTP. `lgd` is its only supported client.

## Build

```sh
make build/liblg-core.a
```

`liblg-core.a` is a static archive: the core plus the bundled LMDB and jsb, linked with `-pthread`. `lgd` links it, and the C tests link a test build of it (`liblg-core-test.a`); a new test in `tests/core/` needs only its name in `CORE_TESTS` in the Makefile. On macOS the Makefile applies the [OpenLDAP-licensed OFD backend patch](../patches/lmdb-macos-ofd.patch) to a generated copy of `third_party/lmdb/mdb.c` before compiling each lane; it never edits the vendor source.

Names are prefixed: functions and types are `lg_*` (the graph API is `lg_graph_*`), macros are `LG_*`. The archive also holds the storage layer's unprefixed internals (`db_*`, `txn_*`, LMDB's `mdb_*`). The web layer (`glue/`, `syncd/`, `lgd/`, `server/`) may include only the headers listed in `WEB_HDRS` in the Makefile; `make check-layers` enforces it.

Include `store.h` for the native API, `req.h` for the request API, `value.h` to convert between JSON text and jsb, `lg.h`
for the graph and `lg_ctx.h` for the context. They pull in the rest. `make release` builds the LTO variant of everything.

## Two ways in

Both are the same code underneath: `lgd` uses the request API, and the tests use both.

- **The native API** (`core/store.h`) takes C arguments and hands you the job's transaction. No JSON, no request
  objects, no callbacks.
- **The request API** (`core/req.h`) takes the HTTP API's documents as jsb and answers the same way, so `lgd`'s glue only
  moves those documents ([API.md](API.md)) between HTTP and the core.

## The call sequence (native)

1. `lg_t *lg = lg_new();` One context per process (or per forked child). It holds the clock, log, allocator, last-error
   detail, the job directory and a cache slot for the job index. There are no other globals.
2. `lg_set_dir(lg, dir)`: the job directory. The string is not copied, so you own it and keep it valid for the life of the context
   (until `lg_free` or a later `lg_set_dir`); it is used as given at every call, so pass an absolute path if the process may `chdir`. Each job is one file there, `<job>.db`, and the job index is `.index.db` (see [JOBS.md](JOBS.md)).
3. Fill an `lg_store_t { lg, opts, creds, sync }`. The struct is plain data: copy it, change `creds` per caller.
4. Call the job functions: `lg_store_create`, `_clone`, `_restore`, `_import`, `_delete`, and for adapters
   `lg_store_claim`. They return `LG_OK` or an `lg_err_t`, with the detail on the context (`lg_last_error`); `LG_E_NOT_FOUND` is a
   missing job, or one these creds may not open (the same by design). Enumerations (`lg_store_list`, `_delete_where`,
   `_work`) are iterators: open one, call `lg_store_next_id` (or `_next_work`) until it returns NULL, check
   `lg_store_iter_error`, close it. A `delete_where` iterator deletes as it steps, one job per step.
5. For everything inside one job, call `lg_store_begin(st, id, LG_STORE_READ or LG_STORE_WRITE, &tx)`, work on
   `lg_store_graph(tx)`, and end the handle with `lg_store_commit(tx)` or `lg_store_abort(tx, err)`. With the txn the
   whole of `lg.h` applies (`LG_RDONLY` is its read-only flag for `lg_graph_txn_begin`):
   `lg_graph_node_resolve` / `lg_graph_edge_resolve` turn primary-key data into a node or edge, `lg_graph_node_set_json`,
   `lg_graph_node_get` and `lg_graph_node_unset` manipulate its properties (property names starting with `$` are the server's
   own: setting or unsetting one is refused with `LG_E_RESERVED_KEY`), the iterators walk the graph, `lgql.h` queries it,
   and `flow.h` / `ingest.h` give the flow, task and job-setting calls (`lg_flow_set`, `lg_task_info`, `lg_job_set`,
   `lg_job_meta_merge`, `lg_job_config_merge`, ...). Nodes, edges and properties you are handed are heap objects: `lg_mem_free` them.
6. When finished, `lg_free(lg)`.

Prefer these entry points to opening a job yourself: they add what a bare `lg_graph_txn_begin` does not (the access check,
a retry with a larger map when the file fills up, the job index that claim and work depend on, the completion counters,
the sync notices).

**Positions are transaction ids.** Two kinds of id exist, both `uint64_t`: a log id (`lg_logid_t`) names a record (a node, an edge, a property version) and is its identity, so `lg_node_t.id`, an edge's endpoints and `lg_graph_node(txn, id)` take one; a transaction id (`lg_txnid_t`) names a write, 1, 2, ... in commit order, and is the only kind of position any call takes or returns, so a caller never sees half a write. `asof` arguments (`lg_graph_nodes(txn, asof)`, `lg_graph_node_get`, ...) show the graph as it was before that transaction began; 0, or one past the newest, is the present. A cursor is the first transaction not yet seen, and `lg_graph_txn_next_id` is the one a caught-up reader holds; a range `[from, to)` is half-open. Only commits that log something take an id (claiming a task or advancing a flow does not), and `lg_graph_txn_split` ends one early. What an open write transaction has written is not a transaction yet: `lg_graph_txn_next_id` stays at the one it will finish as, so streams and flows read only whole transactions and the open one is picked up once it ends (queries inside it still see it). `lg_graph_log_txnid(txn, id)` is the bridge from a record you hold to the transaction that wrote it.

**Conditional writes.** Inside a write transaction `lg_graph_txn_next_id` is a compare-and-swap token: a read reports it (`lg_req_pos` after a query, or the `pos` in the answer's header element), and a later writer begins its write transaction, compares it with the value it read and aborts if they differ (the HTTP API's `if_pos`; the request API takes `lg_args_t.if_pos` and answers `LG_E_CONFLICT`). For one entity, `lg_graph_entry_update_id` plays the same part, and `lg_ingest` honors a `$updateID` in a record. See [GRAPH.md](GRAPH.md#conditional-updates).

**A write is a loop.** When the job file fills, `lg_store_commit` (or `lg_store_abort(tx, err)` with the error a graph
call gave, `LG_E_AGAIN`) grows the map and returns `LG_E_AGAIN` instead of a result: the handle is still yours with
a fresh transaction, and you write again. So write the body so it can start over (state kept outside
the graph is reset on entry), and call it from the loop shown in `store.h`. After a few
attempts, or at the size cap, the error is `LG_E_FULL`. A read handle has no such loop.

**Handles.** A handle holds the job file (a write handle its writer lock) until it ends, so end it on every path. Hold
one per job file at a time, and no more than one per thread for a job another handle in the process has open (LMDB allows
an environment once per process). A read handle's `lg_store_info` gives the job's times, size and counts.

**Claiming.** `lg_store_claim` returns the job and task (`task[0] == 0`: nothing claimable, not an error) and its
claim is committed. To read what was claimed, open a read handle on `got.job` and use `lg_task_info` /
`lg_task_record`, or set `recs` in `lg_store_claim_t` to get the records rendered as jsb. To finish, open a write
handle, call `lg_store_finish(tx, task, state, details)` and write the result into the graph with the same handle
before committing: the state change and the result land together or not at all.

**Waiting for work.** To hold a request open until a delta or a claim has something to answer, open a handle with
`lg_wait_delta` or `lg_wait_claim` and call `lg_wait_poll` between your own sleeps (about every 100 ms; the request API
has the same pair as `lg_req_wait`). A poll is a memory read of the storage's change stamp, plus a read-only look when
the stamp moved or about a second has passed; nothing is written and core owns no timer. When it says yes, close the
handle and make the real call, which may still find nothing. `lg_store_claimable` is the same test without a handle. A
delta handle holds the job file open, so close it before the real call.

The request API follows. Its bodies are the documents the HTTP API takes; [ADAPTERS.md](ADAPTERS.md) describes the flow
and task model.

## The call sequence (requests)

1. `lg_new()` and `lg_set_dir()` as above.
2. Make requests with `lg_req(lg, op, &args, body, len)`. `args` names the job, task, adapter and so on; `body`
   is a jsb document (convert JSON with `lg_value_encode`) or NULL. The operations are listed in `core/req.h`.
3. Read the answer, free the request, and when finished `lg_free(lg)`.

## The request API has no callbacks

```c
lg_req_t *r = lg_req(lg, op, &args, body, len);  /* NULL only when out of memory */
lg_err_t st = lg_req_status(r);                  /* a failed request is still an object */
while((n = lg_req_read(r, buf, sizeof buf)) > 0) /* copy the answer out in pieces */
    ...
/* n == 0: end of the answer.  n < 0: a streamed answer failed midway */
lg_req_free(r);
```

For a small answer, `lg_req_json(r, &len)` does the drain and the conversion in one call: the whole answer as a
NUL-terminated JSON string, released with `lg_mem_free`.

Side results come from accessors, not callbacks: `lg_req_job` (the ID of a created, cloned or restored job; for a claim,
the claimed task's job), `lg_req_task` (the claimed task, `""` when nothing was claimable), `lg_req_location` (the
path the HTTP API would give for either), `lg_req_priority`, `lg_req_more` (a page was cut short), `lg_req_total`,
`lg_req_pos` and `lg_req_cursor` (resume points for delta and streaming queries). A failed request answers
nothing, `lg_req_read` returns 0, and the detail (message, and for LGQL the byte offset) is on the context:
`lg_last_error(lg, &msg)`, `lg_last_error_offset`.

**Streaming answers.** Small answers are built in memory. Three are produced as you read them, under one read
transaction that is held until `lg_req_free`: a query with `args.all` set (every match, no chain limit) and
`LG_OP_JOB_DUMP` and `LG_OP_JOB_EXPORT` (the selective export, `core/export.h`; it also runs its query before returning, so a bad or over-budget query is a clean error status). The first piece is ready when `lg_req` returns, so an early failure is still a clean error status;
after that, `lg_req_read` returns -1 if the stream fails, and the document you have is truncated. While such a request
is open, a slow reader pins old pages and the job file can grow; do not touch the same job file from this process in
the meantime.

## Errors

Everything above the storage engine speaks one currency, `lg_err_t` (`lg_err_name` gives a code's stable name). No errno
value, storage-engine code or operating-system code is exposed: a missing job, record or file is `LG_E_NOT_FOUND`, a full
disk or per-job size cap `LG_E_FULL`, malformed stored data `LG_E_CORRUPT`. Errors reach you three ways:

- **Return values.** A function that can fail returns `LG_OK` (0) or the `lg_err_t`. `lg_graph_open` and
  `lg_graph_txn_begin` hand their result back through an out parameter. A function that returns a pointer returns NULL;
  NULL is also the normal answer for "not there", so ask why with `lg_graph_txn_error` (a failure recorded on the txn,
  zero for a plain miss) and, for a call that was refused without touching the txn (a bad argument, a reserved key),
  `lg_graph_txn_last_error`.
- **The sticky transaction error.** The graph calls that write or read through a txn record the first failure on it
  (`lg_graph_txn_error`); a txn with a recorded failure refuses to commit.
- **Detail on the context.** `lg_last_error(lg, &msg)` gives the code and message (and `lg_last_error_offset` the input
  offset of a parse error) of the last failure on that `lg_t`; the message may be empty when the code says it all.

`LG_E_AGAIN` is the one code that asks you to act: the job's map is full, so abort the transaction, call
`lg_graph_grow`, and redo the whole request. The store functions do this for you (see "A write is a loop"). At the
per-job size cap `lg_graph_grow` reports `LG_E_FULL`.

Mapping errors to a transport's status codes (HTTP, for `lgd`) is the glue's job, not the library's.

| Code | HTTP | Meaning |
| --- | --- | --- |
| `LG_E_PARSE`, `LG_E_BAD_ARG`, `LG_E_RESERVED_KEY` | 400 | malformed body or arguments (PARSE has an offset) |
| `LG_E_NOT_FOUND`, `LG_E_FORBIDDEN` | 404 | missing, or denied to this user: the two are indistinguishable by design |
| `LG_E_EXISTS`, `LG_E_CONFLICT` | 409 | the job id is taken; a conditional write whose `if_pos` or `$updateID` no longer holds |
| `LG_E_TOO_LARGE` | 413 | body or value over a limit |
| `LG_E_LIMIT`, `LG_E_DIVERGED`, `LG_E_VERSION`, `LG_E_SCHEMA` | 422 | query limit or work budget, restore that does not replay, unknown format version, import whose key schema differs from the job's |
| `LG_E_BUSY`, `LG_E_AGAIN`, `LG_E_NOMEM`, `LG_E_READERS_FULL` | 503 | try again later |
| `LG_E_TIMEOUT` | 504 | |
| `LG_E_FULL` | 507 | the per-job size cap |
| `LG_E_CORRUPT`, `LG_E_INTERNAL`, `LG_E_IO` | 500 | |
| `LG_E_CRYPTO` | 500 | a file's encryption does not match the context's: plain files with a cipher set, encrypted files with none, the wrong key or cipher, or a page that fails its tag. Not corruption: nothing is deleted or rebuilt |

## Transactions, key schemas and job creation

A transaction you begin yourself (`lg_graph_txn_begin`) ends exactly once, with `lg_graph_txn_commit` or `lg_graph_txn_abort`, and both free it: commit frees it whether it succeeds or fails, so never touch it afterwards. A transaction that has recorded a failure (`lg_graph_txn_error`) refuses to commit: the commit rolls back and returns that error, so check each call's result or check once before committing. Close iterators first. A nested transaction (a `parent` at begin) commits into its parent, which is what makes a write that fails halfway undoable without losing the work before it. Only the outermost commit reaches the file, runs the derived properties (`lg_graph_txn_derive`) and takes a transaction id. To make a write conditional on the job's position (HTTP's `if_pos`, [GRAPH.md](GRAPH.md#conditional-updates)), compare `lg_graph_txn_next_id` inside the write transaction before writing.

A job's key schema (`keys.h`) fixes which fields identify a node or an edge, and is chosen when the job is created (the `keys` argument of `lg_store_create`, or `lg_graph_opts_t.keys`; the default is `type` and `value`) and kept for good. `lg_keys_parse` turns the API's object form into the compact form the options take and `lg_keys_to_value` turns it back; `lg_keys_valid`, `lg_keys_equal` and `lg_keys_iter` / `lg_keys_next` check and walk a compact schema.

`lg_store_create` is the usual way to make a job. To make one with your own setup (seed the graph before anyone can see it), `job.h` has the pieces: `lg_job_new` builds the job under a hidden name, `lg_job_graph` gives its graph for any number of transactions, and `lg_job_publish` makes it visible (`LG_E_EXISTS` if the ID was taken meanwhile) or `lg_job_discard` throws it away. `lg_job_open` opens an existing job, checking the caller's `lg_creds_t` first; a missing job and a denied one look the same (`LG_E_NOT_FOUND`). IDs are UUIDs: `lg_job_new_id` makes a time-ordered one, and `lg_job_id_normalize` accepts either case and returns the lowercase form the files use. The job flags are set at creation, stored in meta `flags` and cannot be changed afterwards: `LG_JOB_NO_DEPTH` (1) turns the depth pass off ([GRAPH.md](GRAPH.md#depth-and-cost)), and `LG_JOB_NO_AUDIT` (2), which a create body's `config.audit: false` sets, keeps no audit or claim rows ([AUDIT.md](AUDIT.md#a-job-without-an-audit-trail)). A dump carries them in its header, so a restore and a clone keep them.

## Writing properties through the graph API

Code that uses `lg.h` directly should write properties with `lg_graph_set_json`, `lg_graph_node_set_json` and `lg_graph_edge_set_json`. Properties belong to the job (the graph), a node or an edge, never to another property: there is no setter for one, and a restore refuses a dump that names a property as an owner. They store the canonical form the matcher relies on (arrays sorted and duplicate-free, a container in an array refused with `LG_E_BAD_ARG`; see [GRAPH.md](GRAPH.md)). The raw byte setters (`lg_graph_set` and friends) store exactly what they are given; use them only with values you have already normalized, or LGQL set markers (`@`, `*`) can give wrong answers. Sanitizer and `LG_DEBUG` builds abort on a violation.

## Reading a node's edges by type

`lg_graph_node_edges_dir_keys` reads just the edges of a node whose first key field equals any of a list of values,
using the adjacency seek ([GRAPH.md](GRAPH.md#adjacency)). To read many nodes with the same list, resolve it once with
`lg_graph_edge_first_ids` and pass the result to `lg_graph_node_edges_dir_ids` for each node (the ids must outlive the
iterator).

## Threading

- A context (`lg_t`) is not thread-safe; use one per thread or serialize access.
- LMDB's rules apply: **one read transaction per thread**, and **one writer per job file at a time** (a second writer
  waits). Writers to different jobs do not contend. Several processes may use the same directory; the reader-slot
  count (`lg_graph_opts_t.max_readers`, 126 by default) is shared by all of them and is fixed by whoever creates the lock
  file first.
- A request opens and closes the job inside its call, and the native API holds it for the life of a handle. A job file must be open once per process: if two threads work on the same job, the host serializes them. The library
  starts no threads. An `args.all` query keeps its read snapshot open on the thread that made the request until its last
  chunk is read or the request is freed, so that thread cannot begin another read transaction on the job meanwhile. The
  request's arguments are only read before the first chunk is produced.
- `lgd` avoids threads in the request path by forking per connection. If you fork, do not reuse a context's open job
  index across the fork: the child abandons it and reopens on first use.

## Allocator hook and out-of-memory

`lg_set_allocator(lg, &(lg_allocator_t){ alloc, realloc, free, ud })` before first use. Memory the library hands you
(`lg_value_encode`/`decode` output, `lg_mem_alloc`, graph records) must be released with `lg_mem_free`, never `free`;
`lg_mem_live` reports outstanding blocks and must reach zero before `lg_free`. Scratch memory inside the core,
LMDB and miniz use libc and are not routed through the hook. Allocation failure is reported, not fatal: `lg_req` returns
NULL when it cannot even build the request, otherwise the status is `LG_E_NOMEM`. `tests/core/alloc.c` exercises the
failure paths.

## Sync modes

`lg_args_t.opts` (`lg_graph_opts_t`; `lg_store_t.opts` for the native API) sets the durability of every job it opens:

- `LG_SYNC_COMMIT` (zero, the default): LMDB syncs on every commit.
- `LG_SYNC_LAZY`: commits are not synced. Install `lg_set_sync_hook` to hear `LG_SYNC_DIRTY` / `LG_SYNC_FORGET` for job
  ids, and call `lg_job_sync(lg, id)` yourself after a quiet period. `lg_job_sync` opens no LMDB environment, so it
  is safe from another thread or process. `lgd` forwards the notifications to the `syncd` helper, which does exactly this.
  The all-zero UUID (`LG_SYNC_INDEX_ID`) names the index file.
- `LG_SYNC_NONE`: never flushed.

Setting `args.sync` (`lg_store_t.sync`) flushes the written job before the request answers, whatever the mode. A crash under LAZY or NONE
can lose recent writes. See [OPERATIONS.md](OPERATIONS.md) for the daemon's flags.

## Job files, the index, and limits

Job files and `.index.db` are described in [JOBS.md](JOBS.md), their keys in [FORMAT.md](FORMAT.md#the-index-file).

- `lg_job_list_open`/`_next`/`_close` enumerate ids; `lg_job_path` gives the file path.
- A delete's rename waits, under an exclusive `flock` on the file, for opens in progress: an open holds a shared one
  while LMDB, which opens by name, opens the file. `lg_job_sweep(lg, min_age_sec, &removed)` removes tombstones left by
  a crash between rename and unlink.
- The index is a rebuildable cache; if you write job files around the library (copy, restore), it learns of them on
  `lg_index_sync` or its next refresh. A host that wants no request to pay for the first build runs `lg_index_boot`
  (`store.h`) once at startup, in a process of its own. `lg_index_get` caches one index handle per `lg_t` and abandons
  it in a forked child; `lg_index_rr_get` and `lg_index_claimed` read and move the claim rotation.

Limits you will meet:

- `LG_QUERY_LIMIT` (1000 chains by default, `args.limit` to change) and `LG_QUERY_BUDGET` (100,000,000 entities examined
  per query, a `LG_E_LIMIT` when exhausted; `lg_set_query_budget` changes it for one context; `lg_set_query_deadline` does the same for the wall-clock deadline, default `LG_QUERY_DEADLINE_MS`). LGQL's own size limits are in [LGQL.md](LGQL.md).
- `lg_graph_opts_t.max_size`: per-job file cap, `LG_E_FULL` beyond it. The map is grown automatically in steps of
  `pad_size` (1 GiB of headroom by default).
- Keys are at most `DB_KEY_MAX` (1970) bytes on every host, encrypted or not.
- Body and JSON depth caps are the server's; a direct caller (a test) passes bodies it has already parsed with whatever
  limits it chose (`jsb` documents are trusted).

## Encrypting files

`lg_set_crypto(lg, cipher, secret, secret_len)` (`crypto.h`), before first use, makes every file the context opens or creates encrypted; `NULL` turns it off. The secret is copied, at least `LG_CRYPTO_MIN_SECRET` (16) bytes, and wiped by `lg_free`. A cipher is an `lg_crypto_t`: `derive` makes one key per file from the secret and the file's random 32-byte salt (`LG_CRYPTO_SALT`, which `liblg` keeps in the file), extract-then-expand like HKDF, and `crypt` encrypts or decrypts one page with a 16-byte tag and a nonce made from the page number and transaction id. `crypto/openssl.c`, `crypto/sodium.c` and `crypto/monocypher.c` are complete examples, and each exports the `lg_crypto_open` entry that `lgd` loads from a shared object (`--crypto-module`). Salts are created and read for you, for jobs, the index and graphs opened directly (`lg_graph_open`) alike. Files, not directories, are all or nothing: `lg_crypto_probe(lg, opts)` (`crypto.h`) checks a directory against the context before anything is created in it, and returns `LG_E_CRYPTO` on a mismatch. What it protects and what it leaves in the clear is in [OPERATIONS.md](OPERATIONS.md#encryption-at-rest).

## Users and roles without HTTP

Set `args.creds` (`lg_store_t.creds`) to an `lg_creds_t { user, ulen, roles, rlens, nroles }`. A job keeps `{user: [roles]}` in its config. User and role names are 1 to 1024 bytes (`LG_USER_MAX`, `LG_ROLE_MAX`) of text without control characters, and cannot contain `:` (`lg_graph_roles_valid`, config writes and clone `roles` refuse anything else; `lg_req` holds `creds` to the same rule, so every stored name is one a request can send); the HTTP clone form `roles=user:role` relies on the `:` rule.
A named user is allowed when they hold at least one role on the job, or, when `nroles` is nonzero, any one of the roles
named; a job with no roles is therefore closed to every named user. Denied and missing both answer `LG_E_NOT_FOUND`. Listing and bulk delete only consider jobs the caller may
open. Claims and work discovery are system-level and take no `creds` (`lg_req` refuses them, `LG_E_BAD_ARG`), as the adapter routes are unscoped. Leave `creds` NULL for unscoped (system) access. See [SECURITY.md](SECURITY.md).

## On-disk format version

An open of a job file with a different or missing format version fails with `LG_E_VERSION`; a wrong-version index is just rebuilt. See [FORMAT.md](FORMAT.md#format-version).
