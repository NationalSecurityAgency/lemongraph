# Operations

> If you only read this: run `lgd`; it keeps one file per job in its data directory, restarts safely at any time, and needs no recovery step. Back up a job with its dump route, watch `/lg/manage/usage`, and give it a disk with room for long-lived readers. Every option is also an `LGD_*` environment variable. The rest is the detail, in the order you are likely to need it. Going deeper: [DEPLOYING.md](DEPLOYING.md) for exposure and users.

Care and feeding of a running `lgd`. For exposure and access control see [DEPLOYING.md](DEPLOYING.md) and [SECURITY.md](SECURITY.md).

## What is on disk

Everything lives under `--dir`:

```
<dir>/<uuid>.db            one LMDB file per job: graph, log, flows, tasks
<dir>/<uuid>.db-lock       LMDB's reader table for that job
<dir>/.index.db            derived cache over all jobs (+ .index.db-lock)
<dir>/.index.lock          held by the one process rebuilding the index
<dir>/.del.*  <dir>/.tmp.* short-lived: tombstones of jobs being deleted, files being built by restore
```

- A job file is the whole job: the graph, flows and tasks travel with it. Nothing about a job lives anywhere else, so deleting a job is renaming its file to a tombstone and unlinking it (processes holding the file keep working), and a job's history is its file.
- A file whose format version differs from the binary's is refused with `VERSION` (422), never opened half-way ([FORMAT.md](FORMAT.md#format-version)).
- Page size follows the host (a new file gets pages as large as the OS page, and keeps that size wherever it is opened), but key limits do not: lg holds every host and both modes to the smallest, so a key or duplicate value over 1970 bytes fails with `TOO_LARGE` everywhere, and a dump from one host restores on another. Raw LMDB job files use the build's native page-number width and byte order; do not assume a 32-bit and a 64-bit build can open the same file. Use dump/restore to move between architectures. Only Linux and macOS have been exercised ([KNOWN_GAPS.md](KNOWN_GAPS.md)).
- Do not copy a live job file with `cp`; an LMDB file read while it is being written can be torn. Use dump.
- Job files do not shrink. LMDB reuses freed pages, but a job that once grew keeps its size until it is dumped, deleted and re-restored (restore builds the file fresh, so it carries no free pages).

## macOS worker crashes

On macOS, lgd builds LMDB with an OFD (open-file-description) byte-lock backend. Its reader-table and writer locks live on the existing `-lock` file, not in named POSIX or SysV semaphore objects. The kernel releases a dead worker's lock when its last descriptor closes. The next holder detects the shared owner-death marker and lets LMDB repair its reader table and transaction position; surviving holders of the job or index need not be retired. Compatible independent lgd processes can use the same directory. A crash while the lock-file inode is still in use needs no master or startup cleanup, and a closed job leaves no semaphore to reclaim. As with other LMDB backends, **never delete a `-lock` file while an environment is open**; deleting it after all openers close is safe.

The macOS build applies the [OpenLDAP-licensed OFD patch](../patches/lmdb-macos-ofd.patch) to a generated copy of vendored LMDB and compiles it with [its helper](../patches/lmdb_ofd.h). The vendored source and job data format are unchanged, but the *lock-file signature* differs from stock macOS LMDB: every process that opens a job or the index while lgd runs must use this backend. Stop all old LMDB clients before switching builds; an exclusive opener reinitializes the lock file after the old clients close, whereas a concurrent client built for another backend is refused. A named semaphore left orphaned by an older POSIX-semaphore build is not used by the OFD backend; a clean old-build shutdown removes it, otherwise it lasts until an explicit cleanup or reboot. New OFD builds create no semaphore objects. The lock file is not a job backup. Syncd never opens LMDB environments; it flushes data files only. See [KNOWN_GAPS.md](KNOWN_GAPS.md#platforms) for macOS 15 testing status.

## The index

`.index.db` is a cache: per-job rows (created, modified, enabled, priority, size, adapters with open tasks, users and their roles), the claim rotation per adapter and priority, running totals for `/lg/manage/usage`, and the throughput rings. It is what makes job lists, claim ordering and the usage endpoint cheap.

- It is safe to delete at any time, with or without lgd running. A missing, corrupt or old-version index is rebuilt by scanning the job files; if it cannot be opened at all, requests scan the directory instead (slower, still correct, claims lose the rotation and take the lowest job id within a priority).
- At startup lgd forks a helper that makes one pass over the job directory and exits: it builds the index if it was not complete, and otherwise checks it against the files, dropping the rows of jobs that are gone and re-reading jobs that changed behind lgd's back. Its rows go in batches of 64, one short write transaction each, so it never keeps writers waiting. lgd serves requests meanwhile: with a complete index they use it, without one they scan the job directory, and only one process builds at a time (a lock on `.index.lock`; a second helper or a request that finds it taken does not wait). It builds the index off the request path, which is why it is a process of its own: an index kept in memory by a request child would be rebuilt by each one.
- A rebuild resets the rotation (jobs take turns again from the start) and the usage rings; the storage totals are recomputed from the rows.
- Jobs added or removed behind lgd's back are noticed within about 5 seconds. Changes to an existing job made behind its back may not show in list filters until the job is next written.
- The index is flushed by the same helper as the jobs; see Durability.

## Encryption at rest

`lgd` can encrypt every job file and the index. Nothing is encrypted unless you give it a key. A cipher (XChaCha20-Poly1305 from the vendored Monocypher) is linked into `lgd`, so a key is all it takes; for more speed a plugin loads another library's cipher. The secret comes from a file or a descriptor.

```
lgd --key-file /etc/lg/key                                                # the linked-in cipher
LGD_KEY_FILE=/etc/lg/key lgd                                              # the same, from the environment
lgd --crypto-module build/cipher/openssl.so --key-file /etc/lg/key        # AES-256-GCM, faster with AES instructions
lgd --crypto-module build/cipher/sodium.so  --key-fd 3 3< /etc/lg/key     # XChaCha20-Poly1305 from libsodium
```

- **Or encrypt the volume.** Where the threat is a stolen disk or volume snapshot, encrypting the filesystem under `--dir` (dm-crypt/LUKS, fscrypt, ZFS native encryption) is the cheaper answer and needs nothing from `lgd`: the page cache holds plain pages, so reads run at plain speed and only writing pays, in the kernel with hardware AES. It covers everything else in the directory too. Choose `lgd`'s own encryption when the job files leave the machine as files (a copied directory or a backup stays encrypted), or when no volume encryption is available. The two stack, but there is little gained by it. Use a filesystem lg already runs on ([KNOWN_GAPS.md](KNOWN_GAPS.md)): a block-level layer under ext4 or XFS is the safe choice, and stacked or FUSE encrypting filesystems are untested here.
- **Ciphers.** The default build links Monocypher (portable C, no system library, and the slowest of the three). `--crypto-module builtin` names it, and a key without `--crypto-module` uses it. `make crypto-plugins` builds `build/cipher/openssl.so` (OpenSSL 3, `cipher=aes-256-gcm` by default or `cipher=chacha20-poly1305`) and `build/cipher/sodium.so` (libsodium), for whichever library headers are installed; `--crypto-module PATH` loads one instead of the built-in. Cost against plain files runs from about 1.5 times (OpenSSL) to about 4 times (Monocypher) for writes and point reads; figures and how to measure yours are in [PERFORMANCE.md](PERFORMANCE.md#encryption). The libsodium and Monocypher ciphers make the same keys and pages, so either reads files written by the other. `make ENCRYPT=openssl` (or `sodium`) links that one in as the built-in instead, and `make ENCRYPT=none` leaves encryption out of `lgd` (plugins still load). `--crypto-options TEXT` is one string handed to the plugin and checked before `lgd` forks anything (`cipher=chacha20-poly1305,label=prod`); `label=` is mixed into every key, so two deployments sharing a secret still get unrelated keys. A plugin is native code run with lgd's privileges: load only one you built.
- **The secret** is key material, not a password: use 32 random bytes, `head -c 32 /dev/urandom > /etc/lg/key && chmod 600 /etc/lg/key`, or `openssl rand -hex 32 > /etc/lg/key` for text.
  - **Format.** Raw bytes, used exactly as they stand: nothing is decoded, so a hex or base64 file is read as its text. It is 16 to 4096 bytes, and exactly one trailing `\n` is removed (so `echo`, or an editor that ends the file with a newline, works; a second newline or a `\r` is kept as part of the secret).
  - **Why random.** The keys are derived from it with HKDF or BLAKE2b, which are fast, not with a slow password hash, so a passphrase someone chose can be guessed offline against a stolen file.
  - **Where it comes from.** Only `--key-file` or `--key-fd`, never the environment, where a child process, `/proc` or a crash report would show it. A file readable by group or others is warned about.
  - **In memory.** `lgd` keeps it for its life, for the children it forks, and marks itself non-dumpable (Linux; FreeBSD turns off tracing, other systems set the core file limit to 0), so **an encrypted `lgd` leaves no core files**: debug it on a plain directory.
  - **One key per file.** Every file gets its own key, derived from the secret and a random salt kept in the clear inside the file, so no two files share a key and nothing depends on a file's name: it can be renamed, moved or copied to another directory and still opens. The on-disk layout is in [FORMAT.md](FORMAT.md#encrypted-files).
- **All or nothing.** A directory is encrypted wholly or not at all, with one key and cipher. At startup `lgd` opens the index, or the first job, and refuses to start on a mismatch (`the job directory is encrypted: give --key-file or --key-fd, and --crypto-module unless the built-in cipher is the one used`, or `...is not encrypted with this key and cipher`), so it never creates a file in the wrong mode. Only that sample is checked: a file of another mode in the directory fails when it is opened, as `CRYPTO` (500). A wrong key is never read as corruption: the index is not deleted or rebuilt. To change the mode or the key, dump the jobs and restore them into a new directory under the new setting; there is no in-place conversion.
- **What is protected.** The contents of every page: keys, values, the log, flows, tasks. Each page carries a 16-byte tag over its contents and its position, so a page moved or altered is detected (`CRYPTO`). What is not: the two meta pages and each page's header (page number, transaction id), the file's length, its name, and when it changed. The dump route answers in plain JSON, as it always does, and the tag is why the longest key is 1970 bytes whether or not a directory is encrypted.
- **Copies.** A restored job is a new file with a new salt, even under the same id. Two live copies of one file that are both written to afterwards share a salt and so repeat each other's (page, transaction) nonces: use a dump and restore to fork a job, not a file copy. A single very large transaction that spills pages and writes them again repeats nonces within one file too. The salt is not secret, and altering it makes every page fail its tag (`CRYPTO`).
- **Not available when encrypted.** The raw file snapshot used by tests (`lg_graph_snapshot_to_fd`) returns `ENOTSUP`, because copying a page would repeat its nonce. Dump is the backup.
- **Cost.** Encryption turns on LMDB's chunked mapping (`MDB_REMAP_CHUNKS`; also used for plain 32-bit opens to avoid reserving a whole job map), which decrypts into private memory instead of reading the page cache. The file map still has its page-count ceiling, so `--max-job-size` and the automatic growth of the map work as before. Throughput: see [PERFORMANCE.md](PERFORMANCE.md#encryption).

## Watching it: `/lg/status` and `/lg/manage/usage`

- `GET /lg/status`: name and limits. Use it as a liveness probe.
- `GET /lg/manage/usage` (its cost does not grow with the jobs; unscoped, `middleware` tier):
  - `storage`: job count, enabled count, allocated bytes of all job files, and free and total bytes of the filesystem holding `--dir`.
  - `host`: load averages, memory total and available. `process`: the `lgd` master, its flush helper and its connection children (count, resident bytes, CPU microseconds). Fields the platform cannot supply are `null`: process and memory figures are read on Linux, macOS, FreeBSD, OpenBSD and NetBSD (see [KNOWN_GAPS.md](KNOWN_GAPS.md) for how far each is tested), disk figures need `statvfs`.
  - Per adapter: `claims` and `completions` counters, and with `series`, fixed-size rings of per-minute (60 buckets) or per-hour (24 buckets) counts, selected with `window=minute|hour`, narrowed with `adapter=` and `after=`. Every adapter that claimed or completed anything in the last 24 hours is listed, in both maps; one idle for longer is left out, as its buckets have all expired, and its row in the index is deleted by a later counter write. The answer is streamed and grows by about 600 bytes per adapter listed, so narrow it with `adapter=` if you have very many.
- The counters and rings are advisory. They live in the index, so deleting the index resets them, and they carry no unbounded history by design. If you want long-term graphs, scrape `/lg/manage/usage` into your own metrics system.

## The clock

Every time lg records is UTC, in microseconds, read from the host clock as the write happens: each transaction's stamp (which `$last_modified` and the audit views read), a report's and a claim's times, a job's `created` and `modified`, and the time in a generated id. Task timeouts run on it too: a claim stores the time it expires, and the task is re-issued once the clock passes it. The host clock has to be stable for the audit log to mean anything, and for tasks to expire when they should. Run time synchronization (NTP or chrony) on every host that runs `lgd`, and let it slew the clock rather than step it.

Order never depends on the clock: log ids, txn ids and report and claim sequences rise in commit order, and an audit trail is read by them. What the clock decides is the "when" beside each of them, and lg does not repair it. A clock that steps back gives later transactions earlier stamps, so "what happened before this time" can disagree with the log, and ids made after the step no longer sort in creation order. Only a job's `modified` is held from going backwards. A clock that jumps forward expires tasks early, so a task is re-issued while its first adapter is still working on it; one that steps back keeps an expired task from being re-issued until the clock catches up. A restore keeps the stamps it was given, so a dump carries a wrong time as faithfully as a right one.

## Durability and sync modes

| `--sync` | Behavior |
|---|---|
| `lazy` (default) | Writes commit without a sync. A helper process (`syncd`) flushes each job with `fdatasync` after `--sync-delay` ms without writes (default 5000), and no later than `--sync-max` ms after its first unflushed write (default 15000), using `--sync-threads` threads (default 8). A response does not wait for the flush. A flush that fails (disk error, full disk) is logged and tried again every `--sync-delay` ms, up to 5 tries; after that the job is left until its next write queues it. |
| `commit` | LMDB syncs on every commit. Slowest, no window of loss. |
| `none` | lgd never syncs. For disposable data and benchmarks. |

- A request header `X-lg-sync: 1` flushes the job before the response completes, in any mode. Use it for the few writes that must survive a crash.
- After a power loss or kernel crash, `lazy` and `none` can lose the most recent writes (seconds under lazy) and, on filesystems that reorder writes, damage a job file. Opening a damaged job answers `CORRUPT` (500) or `VERSION` (422); it does not crash the server. Jobs are cheap to rebuild from their initial input (clone it, or re-ingest it), which is the design's answer to loss; if that is not good enough for your data, run `--sync commit`.
- A process crash (`SIGKILL`, OOM) loses nothing that was committed: the OS still has the pages. Only the loss of the machine matters.

## Backups: dump and restore

Dump/restore is for moving or copying a job's current content between compatible builds, not for archiving across format versions: a document from an incompatible version is refused, and the data is re-derived instead.

`GET /lg/manage/job/<job>/dump` streams one JSON document that reproduces the job's log exactly (record ids, transaction ids, derived records, timestamps) plus flows, tasks, and the boundary. It is one read transaction, so it is a consistent snapshot. `PUT /lg/manage/job/<job>/restore` builds a job from such a document and publishes it only if the replay agrees with the document (`DIVERGED` otherwise); a bad or truncated document leaves nothing behind.

```sh
curl -s $LG/lg/manage/job/$JOB/dump | gzip > $JOB.json.gz
gunzip -c $JOB.json.gz | curl -s -X PUT $LG/lg/manage/job/$JOB/restore --data-binary @-
```

Notes:

- Restore fails with 409 if the id exists; delete it first or restore under another id. `restamp=true` sets `created` and `modified` to now.
- Delta cursors from the original stay valid on a restore (same positions).
- A dump does not depend on the host or on how the job file is laid out, so it moves a job between machines and between builds that share the dump version. It exposes the roles map, so it is a `middleware` route.
- `--max-restore` (default 1 GiB of JSON text) limits a restore.
- For a large estate, loop over `GET /lg/job` and dump each job; there is no one-call "back up everything" and no incremental dump yet ([KNOWN_GAPS.md](KNOWN_GAPS.md)).

## Export and import

`GET /lg/job/<job>/export?query=...` writes the entities a query selects as one JSON array, a record per line (format: [FORMAT.md](FORMAT.md#selective-export-document-lg-export)), with the job's key schema in the first record. It is for analysis and hand-off, not backup: it carries current values only, no history, and cannot be restored (it can be imported, below). Options: `filter`, `stop` (as of a transaction id, inclusive), `include`/`exclude` (repeat the parameter; they also govern an edge's client-set `$cost`), `keep_depth`, `endpoints` (add the endpoint nodes of returned edges). `query` may be repeated; the selections are unioned. The queries are bounded together by `--query-budget`, and the server keeps 8 bytes per selected entity.

```sh
curl -s "$LG/lg/job/$JOB/export?query=n(type='host')->e()->n()&exclude=raw" > hosts.json
```

### Importing an export

`POST /lg/manage/job/<job>/import` with an export as the body loads it into an existing job with the same key schema (422 `SCHEMA` otherwise): `curl -s --data-binary @hosts.json "$LG/lg/manage/job/$JOB/import"` answers `{"nodes":N,"edges":M}`. Entities merge by key with what the job holds and derive recomputes the rest ([FORMAT.md](FORMAT.md#importing-an-export)). It is all-or-nothing: a malformed or truncated document, or one too big for the job's map, changes nothing. The body is limited by `--max-restore`, and the route needs the same access as `/data`; like restore it can carry a lot, so a middleware author should decide who may call it.

## Choosing a key schema

A job's key schema ([FORMAT.md](FORMAT.md#key-schema); how identities resolve is in [GRAPH.md](GRAPH.md#model)) is chosen at creation and cannot change. Identity lookups (ingest resolving a node or edge) use the full field list and are indexed whatever its length. Listing by a prefix of the leading fields is indexed too. A condition on a later field alone has no index and is a scan of the job's nodes or edges, so put the field you most often fix first, as in an SQL composite index. Prefer few fields: each adds a stored string id to every node or edge, to its identity index and to the log. Numbers have no precision cap, so a very long digit string is a very long key; keep them to the precision you mean. Walking from a node along edges is indexed by the edge schema's first field only: an `=` test on it reads just those edges, a test on any other edge field reads all of the node's edges and filters, so a hub with many edges costs its degree ([GRAPH.md](GRAPH.md#adjacency)).

lg validates UTF-8 but does not normalize Unicode. If equivalent spellings should identify the same entity, choose a normalization form (usually NFC), enforce it across the middleware and adapters before they write, and use the same convention in queries ([GRAPH.md](GRAPH.md#text-is-stored-as-received)).

## Disk growth and long reads

LMDB is copy-on-write. A long read transaction pins the pages as of its start, so writers cannot reuse them, and the job file grows while a slow reader drains. Three request types hold a read transaction for the whole response: `GET /lg/manage/job/<job>/dump`, an export, and a query. A large one is for fast consumers. Do not start them from clients you do not trust or on slow links; have the middleware pin a `limit` on queries (see SECURITY.md), and `--query-max-time` (an hour) bounds how long a query answer can stay open. If a job file has grown for this reason, dump and re-restore it to compact it.

Each connection child holds at most the transactions of its current request, and connections idle out after `--idle` seconds (30).

## Property churn: what rewriting a large value costs

A property value is one merged document per (owner, key), and every change is a new version in the job's log. Some churn is fine; this is what it costs.

- **Whole values would not scale.** Logging the whole value on every write would make a set of 100,000 36-byte ids, grown one id per write, log about 185 GB, because each version repeats the whole value.
- **Splices keep the log small.** When a write changes a large object or array (at least 256 bytes) in a few small places, the log records only the replaced byte ranges, in one record, about 65 bytes per write on that set. The current value is kept whole in a derived table (`propval`), so current reads and writes never walk the log.
- **Checkpoints are the storage cost.** An old version is rebuilt by taking a whole-value record and applying the splices after it. Without periodic whole values, an as-of read would replay the entire chain: 0.4 to 1.9 seconds at 100,000 to 1,000,000 members. So the writer logs a whole value (a checkpoint) every 4096 splices, and also sooner when the splices since the last whole value total the value's own size, which matters for small values. Whole values are the bulk of the file, so the interval trades storage against old-version read time.
- **The interval is fixed at 4096.** Measured on the 100,000-id set (one id per write) and on 1,000,000 members:

| Interval | File, 100k set | Old-version read, worst, 100k | Old-version read, worst, 1M (warm to cold) |
|---|---|---|---|
| 256 | about 800 MB | about 0.5 ms | about 15 to 20 ms |
| 1024 | about 230 MB | about 2 ms | about 20 ms |
| 4096 | about 100 MB | about 30 ms | about 45 to 60 ms |

Write time does not depend on the interval; each write merges against the whole current value, so it grows with the value's size: about 1 to 2 ms per MB. Adding one id to a set takes a few ms at 100,000 ids (3.9 MB) and tens of ms at 1,000,000 (39 MB); replacing a string of the same size takes tens of ms and a few hundred. These are ballpark figures from `make bench BENCH_ARGS="--scenario values"` on the shared virtual machine described in [PERFORMANCE.md](PERFORMANCE.md#reference-figures); run it on your own hardware for numbers you can rely on.

Guidance for adapter suites that rewrite a large value repeatedly: prefer adding to a set or changing a few members over replacing the document (replacing logs a whole value each time); expect disk use to grow with value size times writes divided by 4096; and keep as-of reads of such properties off hot paths. Only as-of reads (a query with `stop`) replay splices; current reads do not.

## Shutdown and restart

- `SIGTERM` or `SIGINT` on the master: stop accepting, let in-flight requests finish for about 5 seconds, then stop the remaining children. The flush helper drains its queue (jobs and index) before exiting. Streaming responses in progress at the deadline are cut; clients see a truncated JSON array and must check that it parses to its end. `SIGINT` is what Ctrl-C sends, so a foreground lgd leaves the same way. `SIGQUIT` is not handled: the process stops at once and, where core files are enabled, dumps one.
- Restart is safe at any time; there is no recovery step. Claimed tasks whose timeouts expired during the outage become claimable again; adapters need no special handling.
- Run one `lgd` per `--dir`; two servers on one directory have not been tested.

## Flags

`lgd` on its own serves on `127.0.0.1:8000` and keeps jobs in `./lg-data`, which it creates if missing, mode 0770 narrowed by the umask (a directory you name with `--dir` must already exist). Everything else is an option (`lgd --help` is authoritative; its grouping differs from the table below, which is the one place the options are documented: the other pages link here). A few have a short form: `-d` dir, `-l` listen, `-s` sync, `-L` log, `-c` conns, `-V` version, `-h` help.

There is no config file. Every option that takes a value can instead be set in the environment, as `LGD_` and the long name in capitals with dashes as underscores (`LGD_DIR`, `LGD_SYNC_DELAY`, `LGD_CORS_ORIGIN`). The command line wins over the environment, which wins over the default; an empty variable counts as unset. The repeatable options (`--allow-uid`, `--allow-gid`, `--cors-origin`) take a comma separated list there. A switch such as `--compress` takes a value, `on` or `off` (also `true`, `false`, `1`, `0`), so it reads the same on the command line and in the environment, and its default is stated rather than implied by a `--no-` name. A bad value fails at startup and names where it came from (`bad value for LGD_CONNS: many`).

| Flag | Meaning |
|---|---|
| `--dir DIR` | job directory; must exist if you name it. Default `./lg-data`, created if missing. Once startup has bound the listener, `lgd` changes into it; a relative `unix:` path is bound before that, and a relative `TMPDIR` is made absolute, so both keep the meaning you gave them |
| `--listen SPEC` | `host:port`, `[v6]:port`, `unix:/path` or `fd:N`; default `127.0.0.1:8000` |
| `--socket-mode MODE`, `--allow-uid UID`, `--allow-gid GID` | unix socket file permissions (set at creation; without it the umask decides) and peer allow lists (repeatable) |
| `--max-body BYTES` | request body limit, default 64 MiB |
| `--max-restore BYTES` | restore limit, default 1 GiB |
| `--max-requests N` | requests one connection serves before it is closed; default 1000, `0` for no limit |
| `--max-job-size BYTES` | largest a job file may grow; a write past it is 507 `FULL`. Default: no limit |
| `--max-depth N` | JSON nesting, default 64, at most 128 |
| `--spool-at BYTES` | request bodies bigger than this many jsb bytes spool to a temp file, in `$TMPDIR` (`/tmp` if unset); default 65536 |
| `--query-budget N` | entities one query answer may examine before it stops with `LIMIT` (422, or the answer's error trailer once it has begun); default 100000000 |
| `--query-deadline MS` | wall-clock milliseconds of matcher time one query answer may use before `LIMIT` (422, or the answer's error trailer once it has begun); default 300000. Waiting on a slow reader does not count |
| `--query-max-time MS` | wall-clock milliseconds one query answer may stay open, waits on a slow reader included, before it ends with a `LIMIT` error trailer, or, when the server is waiting for the reader to take part of the answer, the connection is cut; default 3600000 (an hour) |
| `--idle S`, `--header-timeout S` | keep-alive idle and read stall, 30 (at least 1; `0` means 1); first byte to full headers, 10 |
| `--conns N` | simultaneous connections, default 256 |
| `--max-wait S` | longest a long poll (`wait=` on a delta or an adapter claim) is held, default 15, at most 3600; `0` turns waiting off. A request that does not say holds for 5 seconds, or this if lower. Reported as `limits.max_wait` in `GET /lg/status` |
| `--compress on\|off` | gzip/deflate for responses and request bodies; default on. The size floor and level are [build settings](#build-settings) |
| `--cors-origin O`, `--cors-credentials on\|off` | CORS, off by default; credentials default off (not with `*`) |
| `--sync MODE`, `--sync-delay MS`, `--sync-max MS`, `--sync-threads N` | durability, above |
| `--serve LIST` | the built-in pages to serve, comma separated: `inspect` (`/inspect/`, see [UI.md](UI.md)), `admin` (`/admin/`), `audit` (`/audit/`), `docs` (`/openapi.json` and `/docs/`); `all` (default) or `none`. Only those listed are served, so `--serve docs` turns the three views off. With `none`, `/` is a 404 too |
| `--crypto-module PATH`, `--crypto-options TEXT`, `--key-file PATH`, `--key-fd N` | encryption at rest, [above](#encryption-at-rest): the cipher (the linked-in one unless a plugin is named), its options, and where the secret is read from |
| `--log SPEC` | what to log, to stderr; see [Logging](#logging). `error`, `warn` (default), `info` or `debug` for everything, or `SUBSYSTEM=LEVEL` for one (`http`, `sync`, `index`, `db`), comma separated: `--log info,sync=warn,index=debug` |
| `--version`, `--help` | print the build configuration (`lto=on\|off`), or the option list, and exit |
| `--print-routes`, `--print-params` | print the route table or parameter tables and exit (used by the tests and doc generation) |

### Build settings

A few limits are compile-time defaults, not options; nobody tunes them per deployment, and a builder can change one with `make CFLAGS="-O2 -g -DHTTP_MAX_URL=16384"` (`CFLAGS` replaces the default `-O2 -g`). `GET /lg/status` reports the values in effect under `limits`.

| Macro | Default | Meaning |
|---|---|---|
| `HTTP_MAX_HEADER_BYTES` | 16384 | request line plus headers; over it 431 |
| `HTTP_MAX_HEADERS` | 100 | header fields in one request; over it 431 |
| `HTTP_MAX_URL` | 8192 | request target; over it 414 |
| `HTTP_COMPRESS_MIN` | 256 | responses of a known length under this many bytes are not compressed |
| `HTTP_COMPRESS_LEVEL` | -1 | deflate level 1 to 9, or -1 for the default (6) |
| `HTTP_CORS_MAX_AGE` | 0 | seconds a browser may cache a CORS preflight; `Access-Control-Max-Age` is sent only above 0 |

### Connections and long polling

The process model: one master accepts connections and forks a child per connection (HTTP/1.1 keep-alive, up to 1000 requests each), plus the flush helper and, at startup, an index helper (see The index). At the connection cap, new connections get `503` with `Retry-After: 1`, and the master asks one child to leave so a retry finds a slot. It picks the child that has been idle the longest, a keep-alive client waiting between requests or a long poll (`wait=`) holding for news, and only when none is idle the oldest connection, which finishes its request first. A burst of refusals asks for more: one child per connection turned away in the last second, at most an eighth of `--conns`, and only idle ones beyond the first. While that keeps happening the master logs a `warn` line about every 10 seconds (`http`: how many were turned away and how many asked to leave, idle or busy); many busy evictions mean `--conns` is too low for the load.

Long polling: a delta or an adapter claim that has nothing to answer holds its connection (for its `wait=SECONDS`, 5 seconds when it does not say, `wait=0` answers at once), in its child process, until something changes, the wait (capped by `--max-wait`) runs out, the client hangs up, or the master asks the child to leave. The child checks for change about ten times a second, reading a counter in the job file's (or the job index's) shared meta page, and takes a read-only look only when the counter moved and at least once a second as a backstop, so a held request costs close to nothing and holds no read transaction while it sleeps. It then runs the request once and answers it. A held request in the pool pressure order counts as idle, the one waiting longest first; if the wait was cut short by that or by shutdown and the answer is empty, it carries `Retry-After: 3` (and `Connection: close`). Size `--conns` for the waiters, and see the access line: its elapsed time includes the wait.

### Logging

One line per message on stderr: `2026-11-23T12:00:00.123Z info  http[4242]: GET /lg/job -> 200 1.2 ms` (UTC time, level, subsystem, the pid of the process that wrote it, message). `--log` sets a level per subsystem; a message shows when its level is at or below its subsystem's, and `SPEC` is applied left to right, so `warn,http=info` is `warn` everywhere but `http`. Every request is handled in a forked child, so the pid tells one connection's lines from another's.

| Subsystem | `error` | `warn` | `info` | `debug` |
|---|---|---|---|---|
| `http` | the cause of every 5xx (the response carries only the name and message), and its request line | a request the server could not read (`unreadable request -> 400`); a response cut off mid-stream; a limit reached ([below](#limit-reports)) | `starting on ..., jobs in ...`; one line per request: method, path without the query string, status, milliseconds | the cause of every 4xx |
| `sync` | the helper failing to read its pipe or out of memory | a failed flush (and whether it will be retried or given up); the helper restarting after it died; a worker unable to tell it of a write | the helper's start and stop, with counts | each job file flushed |
| `index` | an index sync that failed | the index unusable and rebuilt, or unavailable (requests then scan the directory) | the startup pass (`job index synced`, with the jobs seen, stale rows dropped and time taken), and a refresh that found jobs added or removed outside lgd | a job file left out because it cannot be read |
| `db` | an allocator block leaked at shutdown | stale reader slots that could not be cleared | stale reader slots cleared; a job file's map grown | |

### Limit reports

A request that hits a limit gets its 4xx or 5xx as before, and the server also logs one `warn` line that says which limit, and what to change: the client's behavior, or the limit.

```
2026-12-02T12:00:00.123Z warn  http[4242]: limit reached: GET /lg/job/ab12/query -> 422: query budget (100000000 entities examined): client: seed the query from a key, narrow it, or stream a shorter window; operator: raise --query-budget
```

Reported: the query budget and deadline (`--query-budget`, `--query-deadline`) when they end a query before its answer begins, the request body, restore, header, header count and URL sizes (`--max-body`, `--max-restore`, and the [build settings](#build-settings) for header and URL size), the read timeouts (`--header-timeout`, `--idle`), JSON nesting (`--max-depth`), a job file at `--max-job-size` or a full disk, and the fixed limits of the engine and the query language (a key or value too long, a query too deep), which name what to simplify and have no flag. A client that keeps hitting the same limit is logged once per 10 seconds per connection, with a count of the ones skipped. A limit that ends a query answer after it has begun (the budget, the deadline, `--query-max-time`) is told to the client in the answer's trailer, not logged; only a reader too slow to take the answer within `--query-max-time`, whose connection is cut with no trailer, is logged. Paging a result is not a limit and is not reported.

The default level is `warn` so that these lines appear without being asked for; `--log error` silences them, and `--log http=info` adds the access line.

The startup pass runs in the helper, so its `job index synced` line carries the helper's pid and shows the cost of the pass, which requests do not wait for.

## Version and compatibility policy

Nothing is released yet; the policy below is what the code does today. lg is a clean break from lg-lite job files and wire formats ([MIGRATING.md](MIGRATING.md)); before the first release there is no compatibility promise for earlier lg builds or clients. No job upgrade path exists today. Whether future released versions will support upgrades in place is undecided.

- **Job file format**: one integer, checked exactly on open; a different value is `VERSION` ([FORMAT.md](FORMAT.md#format-version)).
- **Dump document**: carries `"format":"lg-dump"` and a `version` ([FORMAT.md](FORMAT.md#dump--restore-document)). Restore accepts the build's own version only; any other is `VERSION`.
- **Index**: carries its own version; an old index is rebuilt, never migrated.
- **HTTP API**: `docs/openapi.json` is the contract and is checked against the running server in `make check-http`; `/lg/...` paths are not versioned in the URL yet. Additive changes (new routes, new response members) are not announced as breaking; clients must ignore unknown response members.
