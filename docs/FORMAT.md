# Formats and versions

On-disk and interchange formats. What the records mean is in [GRAPH.md](GRAPH.md); job files are in [JOBS.md](JOBS.md); HTTP schemas are in [API.md](API.md).

## Format version

- A job file carries `LG_FORMAT_VERSION` (`core/lg.c`) in its meta table, key `version`, as a varint.
- Opening a job checks it. Only a brand-new, empty graph is stamped with the current version. Any other mismatch, including a missing sub-database, is refused as `DB_VERSION_MISMATCH`, reported as `LG_E_VERSION` (HTTP 422). There is no upgrade path today: dump/restore (below) copies a job between compatible builds, and data from an incompatible version must be re-derived. The policy for upgrading jobs between future released versions is undecided ([DESIGN.md](DESIGN.md)).
- The version must change whenever any of these change: record encodings, table layout, the hash function or its seeding (`core/hash.h`, pinned by `tests/core/hash.c`), the varint codec, or the value ordering in `core/valcmp.h`.

## Encrypted files

With a cipher set (`--crypto-module`) a job file or the index is encrypted page by page with LMDB's encryption hook: the page bodies are enciphered and carry a 16-byte tag over the body and the page's number and transaction id; the two meta pages, each page header and the file length stay in the clear. The file's key comes from the secret and a random 32-byte salt stored in the clear at byte 1024 of page 0, past the meta struct that LMDB maintains; a file is created, given its salt and synced, before its first encrypted commit. A test (`tests/core/crypto.c`) pins that location, so an LMDB upgrade that starts to use the space fails the build's tests instead of corrupting files. The format version does not change: a plain and an encrypted file with the same content are different byte strings, told apart only by opening (`MDB_ENV_ENCRYPTION`, reported as `LG_E_CRYPTO`), which is why a directory is all one or all the other. See [OPERATIONS.md](OPERATIONS.md#encryption-at-rest).

On 32-bit builds the plugin's 16-byte page nonce zero-extends LMDB's two 32-bit IDs to little-endian 64-bit fields; existing 64-bit builds keep their original nonce bytes. Raw LMDB files are not promised to move between 32- and 64-bit builds (or byte orders): LMDB stores native-width page and transaction IDs. Use the host-independent job dump/restore format instead; a dump exposes plaintext even when its source job is encrypted.

## Tables

The sub-databases of the job's LMDB file (`core/lg.c`). The log is authoritative and everything else is derived from it; what the records mean is in [GRAPH.md](GRAPH.md).

| Table | Key | Value | Notes |
|---|---|---|---|
| `scalar` | strID | bytes | Interned strings. Append-only. |
| `scalar_idx` | seeded XXH3-64 of bytes | strIDs | Dupsort. Every hit is confirmed by comparing full bytes. The seed is the per-job `hashseed`. |
| `log` | varint logID | entry | The authoritative record. Everything else is derived from it. |
| `node_idx` | `[f1..fk, logID]` | | Node lookup by identity (`f` are the key fields' string ids; 0 is null). |
| `edge_idx` | `[f1..fk, src, tgt, logID]` | | Edge lookup by identity. |
| `prop_idx` | `[pid, key, logID]` | | Properties of one owner. |
| `owner_idx` | `[owner, logID]` | | Property changes (a version, or the deletion of a property) of a node, an edge or the job (owner 0): the first record of each owner in each transaction, leaving out an owner created in that transaction. Together with the entity's own record and its `next` (its deletion, or the deletion of the node an edge hangs on), the newest entry before a position gives the owner's `$updateID` there: one seek, however many properties it has. Ingest of new entities adds nothing; an update adds one entry per entity per transaction. |
| `srcnode_idx`, `tgtnode_idx` | node / first key field / edge | | Adjacency, both directions. Ordered by the edge's first key field, so the embedding API can list a node's edges of one first-field value by seek (`lg_graph_node_edges_dir_keys`); see [Adjacency](GRAPH.md#adjacency). |
| `propval` | logID of the current splice version | splice count, splice bytes since the last whole value, whole jsb value | The materialized current value of a property that is stored as splices; see [Property records and splices](#property-records-and-splices). |
| `flow` | the adapter's `names` id, flow id (varints) | varints `pos`, buffer sequence, buffered count, timeout (ms), limit, flags (enabled 1, autotask 2, current 4), start, rev (the `$adapters` `$updateID` its settings last changed in), query length; the query, then the filter (the rest) | One row per flow: its progress, and a copy of its settings in `$adapters` written in the same transaction, so a claim need not parse the property. The adapter's flows share a key prefix, whatever the length of its name. See [JOBS.md](JOBS.md). |
| `task` | task id (16 bytes), row type (1 byte) | type 0, the header: varints state, details (their `detail` id; 0: none), timeout (ms), the adapter's `names` id, retries, updated and claimed (microseconds), the `claim` row of that claim (0: none), `adapters_rev`, record count, query length; the query (the rest). Type 1, the records: varints record width (ids per record, the same for every record: what the flow's query keeps), each record's position, then each record's ids | Two rows per task, side by side under the id. The header is what a claim, touch, result or update rewrites, so it is kept small, and the details it names live in `detail`; the records are written once, when the task is made. Sharing the id keeps a task in one place: a new task's rows usually land in one leaf page. A record's position is the transaction id it is rendered as of: the state before it, the end of the transaction the record matched in (or was injected in). The task's `meta` keys are read as of the newest one. See [JOBS.md](JOBS.md). |
| `report` | sequence (varint, ascending from 1) | varints pos before, pos after less pos before, state before × 6 + state after (plus 36 when the row keeps its own retries), the details the result gave (their `detail` id; 0: none), the `claim` row the result answers (0: none); then, with a claim, the stamp less the claim time (a signed number: 0, −1, 1, −2, … as 0, 1, 2, 3, …) and, when kept, the retries; else varints stamp, claimed, retries, the adapter's id and the task id (16 bytes) | One row per result a task was given: the audit trail. A result names the claim of its attempt when the task's header names one that still matches it (task, adapter and claim time), and takes those from it, and the retries too unless an update changed them since the claim. See [AUDIT.md](AUDIT.md). |
| `detail` | id (native-endian 64-bit integer, ascending from 1) | an encoding byte, then 0: the jsb value as it is; 1: its length (varint) and its raw deflate (RFC 1951) | The details results and tasks give (any JSON value, at most 64 KiB), each distinct value stored once: a task and the audit row of the result that set its details share one, as do results that repeat a reason. A value of 128 bytes or more is deflated when that makes it smaller, so a value always encodes to the same bytes. Append-only: a value outlives the rows that named it, which keeps writes cheap and costs at most one copy of each distinct value. |
| `detail_idx` | seeded XXH3-64 of the stored bytes | ids | Dupsort, as `scalar_idx`: finds a value's id when it is given again. |
| `names` | kind (1 byte), id (`uic` varint, ascending from 1 within the kind) | the string | Short strings a row refers to by number, one id space per kind: kind 1 adapter names, kind 2 the instance strings claims gave, kind 3 the actors settings writes named (a scoped write's user, or the `actor` an unscoped one gave), kind 4 the roles they were made under. Numbered in the order they first appear (an adapter's name gets its id when a flow is configured for it, a task is injected for it or one is restored; a claim or read of an unknown name makes none) and never reused, up to 1024 bytes each (adapter names and instance strings are held to 255), so a row or a key holds a small number, one byte for the first 127, in place of the text. The `flow`, `open` and `queue` keys and the task header hold the adapter this way, so no key grows with the length of a name and walking a whole table visits the adapters in the order their names first appeared. Dump and restore carry the strings; ids are the job file's own. |
| `names_idx` | kind (1 byte), the string | id | The same strings looked up by text, which finds an existing id or the next to hand out. |
| `claim` | sequence (varint, ascending from 1) | varints claimed (microseconds), timeout (ms), retries, the adapter's and the instance's `names` ids (0: none); the task id (16 bytes) | One row per claim that handed out a task: the claim log. Rows are never removed, and a task's deletion leaves them. See [AUDIT.md](AUDIT.md). |
| `change` | txn id (varint) | varints flags (the settings the txn changed: `$roles` 1, `$enabled` 2, `$priority` 4, `$paused` 8, `$config` 16, `$adapters` 32) the actor's `names` id (0: none), the number of roles and their `names` ids (distinct, at most 64); the reason (the rest; empty: none) | One row per transaction that changed a job setting, written as its log segment closes, so every such transaction has one whichever path wrote it, and one that changed nothing has none. What changed is not stored: a listing reads the settings as of the transaction and the one after it. Rows are never removed. See [AUDIT.md](AUDIT.md#settings-changes). |
| `open` | the adapter's `names` id (varint), ready time (varint, microseconds; 0 when retry, `INT64_MAX` for never), task id (16 bytes) | the task's query | The tasks that are still open (active or retry; a task in any other state has no entry), in the order they become claimable, as lg-lite's retry index kept them: a claim reads from the start and stops at the first task that is not yet due, so it never visits active, unexpired tasks. Feeds the index row's adapter list. |
| `queue` | flow key (adapter id, flow id), then a sequence number (varint) | the record's position, then its ids (varints) | A flow's buffered matches, oldest first; the position as in `task`. |
| `txnlog` | `[txnID, start, count]` | `[node_count, edge_count, stamp_us]` | Ordered by `magic_txnlog_cmp`. |
| `meta` | ASCII name | value | `version`, `created`, `modified`, `flags` (the job flags, fixed at creation: 1 no depth pass, 2 no audit or claim rows) and `boundary` (varints), `hashseed` (8 random bytes), `keys` (text). |

Graph-level properties (owner id 0) are `meta` and the six reserved `$roles`, `$enabled`, `$priority`, `$paused`, `$config` and `$adapters`; see [Reserved graph properties](#reserved-graph-properties).

Log ids and the index keys use the varint encoding from `core/uic.h`, whose byte order matches numeric order ([below](#varint-key-encoding)).

Log entry types are `LG_GRAPH_DELETION` 0, `LG_GRAPH_NODE` 1, `LG_GRAPH_EDGE` 2, `LG_GRAPH_PROP` 3 and `LG_GRAPH_SPLICE` 4; a deletion's `next` points at its target.

Each `txnlog` row is one outermost commit that logged anything, so a log range maps back to the transaction that wrote it and the time it stamped. Txn ids are 1, 2, ... in commit order, with no gaps. A commit that only touched the flow, task and queue tables, and a nested commit or abort, takes no id. `lg_graph_txn_split` ends a transaction early; the segments of one commit share a stamp.

## Key schema

A job's key schema lists the named, typed fields that make up a node's identity and an edge's identity (an edge's also includes its source and target). It is fixed when the job is created and kept in meta key `keys` as a compact jsb value that can be walked without parsing JSON: `[[node fields],[edge fields]]`, each field a jsb string whose first byte is the type code (`s` string, `n` number, `b` boolean) and the rest the field name. Upper case means the field may be null, lower case that it may not. The default is `[["stype","svalue"],["stype","Svalue"]]`: nodes are identified by `type` and `value`, edges by `type` and a nullable `value`. Each list has 1 to 8 fields; names match `[A-Za-z][A-Za-z0-9_]*`, are at most 64 characters, unique within a list, and cannot start with `$`: every name lg generates starts with `$`, so a key field can never collide with one. Opening an existing job always uses the stored schema; a schema supplied to the open that differs from it is ignored with a logged warning.

The API and dump header carry the readable form (`KeySchema` in `docs/openapi.json`): `{"nodes":[{"name","type","nullable"}],"edges":[...]}`; a missing list is that list's default (`nullable` defaults to false on nodes and true on edges), and `{}` is the default schema. A dump header must have `keys`.

### Identity records

With `k` fields in a list, a node log record is `rectype, next, f1..fk` and an edge's is `rectype, next, f1..fk, src, tgt`; each field is a string id (below). `node_idx` is `[f1..fk, logID]`, `edge_idx` is `[f1..fk, src, tgt, logID]`, and the adjacency tables carry `[node, f1, logID]`. Under the default schema this is exactly the `(type, value)` layout.

- **A field is a jsb document, interned like any string.** String fields are stored as a string document, booleans as `true` or `false`, numbers in a canonical spelling. String id 0 is never allocated and means null: every reader treats `lg_graph_string(0)` as null, so a null field costs no storage.
- **Numbers are identified by value, exactly.** The canonical spelling has no leading or trailing zeros, uses plain notation when the decimal point lies in (-6, 21] and scientific otherwise, and writes every zero (`0`, `-0`, `0e5`) as `0`. `1`, `1.0` and `1e0` are therefore the same key, as are `100` and `1e2`. There is no precision cap (digits are kept as written); the only refused number is one whose exponent has more than 18 digits (`core/valcmp.c`, `lg_value_canon_number`). The canonical form is what is stored, so a node's number field reads back in it.
- **Identity values are validated in the core**, per field: a string field must be a string, a boolean field `true` or `false`, a number field a number; null is allowed only on a nullable field. A refusal is `LG_E_BAD_ARG` and does not poison the transaction.
- **Field order matters**: a prefix of the leading fields is indexed, a later field alone is not ([Choosing a key schema](OPERATIONS.md#choosing-a-key-schema)).
- **Under the default schema** node `type` and `value` and edge `type` and `value` are strings. An edge given no `value` has a null value, which is distinct from an explicit `""`; it is rendered as JSON `null`.

Dump ops follow the schema: `["n",f1..fk]` and `["e",src,tgt,f1..fk]`, a null field as JSON `null` ([below](#dump--restore-document)).

## Reserved graph properties

The job settings are graph-level properties (owner id 0) in the log, under six reserved names. The middleware owns them all but `$paused`, the user's own pause:

| Property | Value |
|---|---|
| `$roles` | `{"<user>": ["<role>", ...]}`, the access map (validated on write) |
| `$enabled` | `true` or `false` |
| `$priority` | integer 0-255 |
| `$paused` | `true` or `false`; unset reads `false` |
| `$config` | the free-form settings object; writes merge |
| `$adapters` | `{"<adapter>": {"query": "<current>", "flows": {"<query>": {filter, limit, timeout, enabled, autotask, start}}}}`, written from the flow records ([JOBS.md](JOBS.md#flows-and-tasks)), never merged |

User `meta` stays an ordinary graph property named `meta`.

- **Writing them.** A name that starts with `$` cannot be written by a client (`LG_E_RESERVED_KEY`, HTTP 400 where a body reaches it). Only these six can be written, and only through the internal setter in `core/graph_sys.h` that the settings paths use (`POST /lg/manage/job`, `/config`, `/adapters` and `POST /lg/job/{job}/paused`, `lg_graph_roles_set`) and that restore uses for a `["p",0,"$roles",...]` record. A restore carrying any other `$` property name, or a `$` property on a node, edge or property, is `LG_E_BAD_ARG`.
- **`$` names in bodies.** A `$` member name below the top level of a `meta` or `config` body is ordinary user data under that member's key and never reaches these properties. At the top level such names are lg's: `$updateID`, `$delete` and `$last_modified` (but no `$delete` for `$adapters`, whose flows are never removed); any other is `LG_E_RESERVED_KEY` ([GRAPH.md](GRAPH.md#reserved-names-and-id)).
- **History and queries.** Because they live in the log, every change is kept in log order and in the dump, so "who held which role at log position N" can be answered from the job file; no API exposes that history to clients. No query exposes them: a node or edge query can neither name nor match a `$` key (LGQL treats every `$` name as a virtual field), and the `meta()` gate of a job query ([LGQL](LGQL.md#the-meta-gate-meta)) shows only `meta`, with the meta's own `$updateID`, which a change to these does not move.

## Property records and splices

A property version is one log record, in one of two kinds (record type `LG_GRAPH_PROP`, `0x3`, or `LG_GRAPH_SPLICE`, `0x4`). Fields are `uic` varints ([below](#varint-key-encoding)).

| Kind | Fields | When |
|---|---|---|
| whole value | `LG_GRAPH_PROP, next, pid, key, val` | the key's first write, a small value, a type change, a checkpoint. `val` is a string id in the immutable `scalar` table. |
| splice | `LG_GRAPH_SPLICE, next, pid, key, parent`, then regions `gap, len, plen, payload` to the end of the record | the stored value changed in a few places. `parent` is the log id of the previous version of this (owner, key); the new value is the parent's value with each region's `len` bytes replaced by its `plen`-byte `payload`. A region starts `gap` bytes past the end of the one before (past the start of the value, for the first), so the offsets stay small and the regions come in order. There is no region count: regions follow one another until the record ends. Every region changes something (`len` or `plen` is nonzero), every region after the first has a nonzero `gap`, and none reaches the value's last byte (the document end), so a list of regions has one encoding. |

A value is always one jsb blob per (owner, key), already merged when it is written ([GRAPH.md](GRAPH.md)); a splice describes the difference between the merged value and the previous one, so replaying the records reproduces the stored bytes exactly. The writer finds the regions element by element (`core/splice.c`): arrays are walked as the sorted sets they are and objects member by member in their stored order (a merge keeps the old members in place and appends new ones, so the order members were first written in), descending into a member whose value changed, so a write that adds a few members to a large set or changes a few keys of a large object is one record of a few small regions. Regions closer than 8 bytes are joined into one. The writer picks a splice only when both values are the same container type (object or array) and at least 256 bytes, the payload of its regions plus 24 bytes per region is at most a quarter of the value, it needs at most 256 regions, and the chain since the last whole value has fewer than 4096 splices and fewer cumulative payload bytes than the value is long. Otherwise it writes a whole value, which also starts a new chain: that bounds the work to rebuild any version to one whole value plus fewer than 4096 splices. The count cap is kept alongside the byte rule because a byte-only rule would let replay length grow with the value's size; 4096 balances storage against old-version read time ([KNOWN_GAPS.md](KNOWN_GAPS.md)). Writing a value equal to the current one writes nothing.

The current value of every spliced (owner, key) is also kept whole in the `propval` table, keyed by the log id of the current version, so reading or merging the current value never walks the log. Older versions (`asof`, dump) are rebuilt from the nearest whole value and the splices after it. `propval` is derived from the log: nothing in it is authoritative, and an entry exists only for the live head of a chain of splices.

## The index file

`.index.db` is a cache ([JOBS.md](JOBS.md#the-index)) with three tables. `jobs` holds one row per job, keyed by its 16-byte packed id, and nothing else. `adapter` holds per-adapter rows: `t<adapter>` (throughput rings; each write of one deletes the next `t` row, or the first after the last, when all its hour buckets have expired, so idle adapters do not keep rows), `r<priority byte><adapter>` (the packed id of the job last claimed at that priority) and the adapter's job queue, `q<adapter>\0<255 - priority><packed job id>` with the soonest ready time of the adapter's work in that job (a varint), one for each running job whose row lists work for the adapter; it is written and removed with the row, and a claim reads it highest priority first. `info` holds the index's own rows: `tot` (totals), `sync` (when it was last reconciled with the directory) and `meta`. A file is given its `meta` row before it is put in place, so one without it is from another layout and is replaced. The `meta` value is the bytes `"LGIX"` plus a version byte and a complete flag; the numbers, like a job file's, are varints. A different version is not an error: the index is discarded and rebuilt from the job files. Bump the byte when row layout changes.

## jsb (property values and bodies)

Property values and request bodies are stored as jsb, a compact JSON binary form from `third_party/jsb` (its README is the authority; this is a summary). A document is a token stream ending in `0xff`:

| Byte | Token |
|---|---|
| `f5` / `fd` | object start / end |
| `f6` / `fe` | array start / end |
| `f7` `f8` `f9` | null, false, true |
| `fa` | number, then its text |
| `fb` | string, then raw UTF-8 |
| `fc` | object key, then raw UTF-8 |
| `ff` | end of document |

Scalar text is stored raw, with no escaping: valid UTF-8 never holds a byte from `f5` up, so a marker always ends the text before it.

Numbers are kept as their original text, with a numeric comparison helper (this is what `valcmp` uses). Object key order is preserved and keys are not de-duplicated. An optional `jsb_analyze` index can accompany a document.

## Varint key encoding

`core/uic.h` encodes unsigned 64-bit integers in 1 to 9 bytes, big-endian, with the number of extra bytes given by the count of leading one bits in the first byte. Two properties matter:

- `memcmp` order of the encodings equals numeric order, so encoded ids work directly as LMDB keys.
- No encoding is a prefix of another, so concatenated keys such as `[type, val, logID]` compare field by field.

`tests/core/uic.c` pins the byte layout against a reference encoder.

Every number lg stores is such a varint, in keys and values alike, with two exceptions: the hash seed and the scalar checksums, which are random or hash bits that a varint would not shorten. A record is a run of varints and length-prefixed strings in a fixed order, not a C struct, so a file does not depend on the host's byte order or a compiler's padding, and small numbers (most ids, counts, lengths, states) take one or two bytes. Reading is checked (`core/vint.h`): a varint that runs past its record or is not the shortest encoding of its number makes the record corrupt, so stored bytes have one reading.

## Dump / restore document

`GET /lg/manage/job/{job}/dump` streams one JSON array; `PUT /lg/manage/job/{job}/restore` restores it as a new job. Schemas: `DumpDoc`, `DumpHeader`, `DumpElement` in [openapi.json](openapi.json); the writer is `core/dump.h`.

```
[ header,
  ["x", stamp_us, [ops...]],  one per transaction, in log order; stamp_us is its commit time, microseconds, nonzero
  ["g", {txn, flags, actor, roles, reason}], change rows, in transaction order; actor, roles and reason are optional
  ["f", name, {query, filter, limit, timeout_ms, enabled, autotask, current, pos, start, rev}],     flows, one per (adapter, query)
  ["q", name, query, [ids...], pos],  one per buffered record of the flow (name, query), in queue order; pos as a task record's
  ["k", {task, adapter, query, state, retries, timeout_ms, updated, claimed, claim, adapters_rev, details, ids, pos}],   tasks; claim optional, details any JSON value (null: none), ids one array of ids per record, all as long, pos each record's position
  ["c", {seq, task, adapter, instance, retries, timeout_ms, claimed}],   claim rows, in sequence order; instance is optional
  ["r", {seq, task, adapter, from, state, retries, pos_before, pos_after, stamp, claimed, claim, details}],   report rows, in sequence order; claim optional
  ["end", {txns, ops, changes, flows, queued, tasks, reports, claims}] ]
```

- **Header**: `{"format":"lg-dump","version":N,"job","created","modified","flags","keys","nodes","edges","end","boundary"}`. `version` is the dump document's own number (`LG_DUMP_VERSION` in `core/dump.h`), separate from the job file's format version. Times are microseconds; `end` is the next log id (a record count, the one position here that is not a transaction id); `nodes`/`edges` are live counts.
- **Stamp.** Each `x` carries the time its transaction was committed, because `$last_modified` is read from it; a restore reuses it, so times survive. A transaction that was split into several log segments carries the same stamp on each.
- **Ops** inside a transaction: `["n",f1..fk]`, `["e",src,tgt,f1..fk]` (the key fields of the job's schema, `type` and `value` by default; `null` for a null field), `["p",owner,key,val]`, `["sp",owner,key,parent,[[gap,len,"base64"],...]]`, `["d",target]`. Entity properties may use the keys `$depth` and `$cost`; any other `$` key on an entity is rejected. The owner of a `p` or `sp` is the record id of a live node or edge (a property never owns properties; any other record as the owner is `LG_E_BAD_ARG`), or 0 for the job itself (`meta`, and the reserved `$roles`, `$enabled`, `$priority`, `$paused`, `$config`, `$adapters`). Record ids are implicit and consecutive starting at 1, so the document reproduces the log exactly, including derived records and deletions. Transaction ids are implicit too: the n-th `x` is transaction n.
- **Whole and spliced values.** `p` carries the whole stored value (JSON). `sp` is a property version the job stores as a splice (see the property storage above): `parent` is the log id of the current version of the same owner and key, and each region is the record's own (see the property storage above): `gap` and `len` select bytes of that version's stored encoding (never the final document-end byte), and the base64 payload (standard alphabet, padded, canonical) replaces them. Restore writes `p` records whole and `sp` records as splices exactly as given, so the restored log has the same record kinds, and a restored job has the same history record for record. Checkpoints are the whole-value `p` records the writer already logged.
- **Validation.** The restored value must be a stored value: arrays hold scalars only, sorted by the value order with no repeats, and no object repeats a key (`LG_E_BAD_ARG`). A splice must name the current version of the same owner and key as its parent, have at least one region, each changing something and every one after the first with a gap, lie inside that value, keep the chain within the writer's bounds (fewer than 4096 splices and fewer payload bytes than the whole value since the last whole value), and rebuild to a valid stored value (`LG_E_BAD_ARG`). A splice on an owner that is not live is `LG_E_DIVERGED`.
- The header's `boundary` is a transaction id: the one after the job's initial input (0: never enabled). Restore carries it over and requires it to be one past a transaction of the document, 2 to the transaction count + 1 (`BAD_ARG` otherwise). A flow's `pos` is a transaction id as well. `lg_dump_open_initial` writes the dump of the transactions before the boundary, without flows or tasks; clone uses it.
- **Reports.** An `r` is one audit row ([AUDIT.md](AUDIT.md#the-audit-trail)): `seq` counts up from 1 through the document with no gap, the txn range `[pos_before, pos_after)` lies inside it (`pos_after` at most the transaction count + 1) and neither end falls from one row to the next (a lookup by transaction bisects on them), and `from` and `state` are task state names. A row stands alone: its task may be gone. `claimed` and `stamp` are microseconds, `claimed` 0 when the task was never claimed. `details` is the reason the result gave, optional: absent (or null), or any JSON value of at most 64 KiB. `claim`, optional, is the `seq` of the claim the result answers: that `c` comes earlier in the document and must have the row's task, adapter and `claimed` (its retries may differ: an update can change them after the claim). What a result sent is not part of it, only what it logged and why.
- **Claims.** A `c` is one claim log row ([AUDIT.md](AUDIT.md#the-claim-log)): `seq` counts up from 1 through the document with no gap, `task` is a task id, and `retries` and `timeout_ms` are what the task held when it was handed out (`timeout_ms` 0: it never expires). `claimed` is microseconds. A document whose header `flags` include 2 (no audit) has no `r` or `c` elements; one that has them is refused. `instance` is optional: absent, or a string of 1 to 255 bytes of text without control characters. A row stands alone: its task may be gone. A task's `claim` is the `seq` of the claim that last handed it out; a result names it only when it still matches, so a restore takes it as given.
- **Changes.** A `g` is one change row ([AUDIT.md](AUDIT.md#settings-changes)): `txn` rises through the document, `flags` are the row's setting bits (1 to 63), `actor` (1 to 1024 bytes) and `reason` (1 to 256 bytes) are optional text without control characters, and `roles` an optional array of 1 to 64 distinct such strings (1 to 1024 bytes each). Replaying the log writes every row again, with its flags and no actor, roles or reason; each `g` must name a row the replay made, with the same flags, and gives it its actor, roles and reason. A row the replay made that no `g` lists, or a `g` the replay did not make, is `LG_E_DIVERGED`, so the rows of a restored job are always its log's. An initial dump carries the rows of the transactions it holds.
- The job's **hash seed is never dumped**; the restoring job picks its own.
- **Restore** replays with `LG_GRAPH_TXN_RESTORE`, one top-level transaction per `x`, so transaction ids and ranges reproduce along with record ids. If the record ids, the transaction count or the change rows do not line up with the replay it fails with `LG_E_DIVERGED`. Other errors: `LG_E_EXISTS` (id taken), `LG_E_BAD_ARG` (malformed document), `LG_E_VERSION` (a dump version other than the one this build writes, and any selective export, see below). Resource failures (`LG_E_NOMEM`, `LG_E_FULL`, `LG_E_BUSY`, `LG_E_READERS_FULL`, `LG_E_INTERNAL`) pass through unchanged. Failure leaves no job behind.
- The dump holds one read transaction for its whole duration; if the stream fails after the first byte the array is left truncated, so a client must check that it parsed to the closing bracket. See [SECURITY.md](SECURITY.md) for access scoping.

## Selective export document (lg-export)

`GET` or `POST /lg/job/{job}/export` streams a query-selected part of a job as `application/json`: one JSON array with a fixed layout, so a client can also read it line by line. It is a copy of current values, not a backup: no history, no ids, no flows or tasks, and it cannot be restored (`PUT .../restore` answers 422 `VERSION`); [import](#importing-an-export) loads it into an existing job. Schemas: `ExportHeader`, `ExportNode`, `ExportEdge` in [openapi.json](openapi.json); the writer is `core/export.h`.

```
[
{"format":"lg-export","version":N,"job","keys","query":[...],"filter","stop","include","exclude","keep_depth","endpoints","nodes","edges"},
{"t":"n","i":0,"key":{<field>:value,...},"props":{...}},                  nodes, in ascending id order
{"t":"e","i":0,"src":NODE_I,"tgt":NODE_I,"key":{...},"props":{...}},       edges; src and tgt are node `i` values
{"t":"end","nodes":N,"edges":M}                                          trailer, the last record: no comma
]
```

- **Layout.** The body is a valid JSON array, written with `[` alone on the first line, one record per line, a comma after every record but the last, and `]` alone on the last line (records contain no raw newline). A client can therefore (a) recognize the lone opening bracket, (b) take each line inside it as a record after trimming the trailing comma, and (c) stop after the lone closing bracket, or simply parse the whole body as JSON.
- **Header**: `version` is the export document's own number (`LG_EXPORT_VERSION` in `core/export.h`), apart from the dump's; an import refuses any other with `LG_E_VERSION`. The job's key schema (`keys`, as job info reports it) and the request that produced the export (`query` is the array of queries given, in order; `filter`, `stop`, `include`, `exclude` are `null` when not given; `endpoints` is a boolean). `nodes` and `edges` are the counts the stream will carry. The trailer repeats them; a stream with no trailer record and closing bracket was cut short and must be discarded.
- **Selection.** Only what the queries return is exported. Every entity a query keeps in any match is selected, once however many matches or queries contain it, and an `@`-suppressed element never appears. An edge is exported only if both its endpoints are selected nodes, so `src`/`tgt` always resolve; a node-only query therefore exports no edges and an edge-only one (`@n()->e()`) exports nothing. To get edges, return them with their ends (`n(..)->e(..)->n(..)`), or set `endpoints`: then the endpoints of every returned edge are added to the nodes and no returned edge is dropped (nodes the queries returned stay, and a node-only query is unchanged). Several `query` values are unioned before the edge rule is applied, so nodes from one query and edges from another combine, and one work budget covers all of them. `filter` is applied to each query, before selection.
- **Entities.** `key` holds the key fields by the schema's names (`null` for a null field). `props` holds each property's current value, as of `stop` when given. Ids never appear, so an export does not depend on the source job's `$ID`s; edges name their endpoints by node index. System (`$`) properties are dropped, except an edge's `$cost` (client-supplied, so `include` and `exclude` apply to it like a user property), and a node's `$depth` when `keep_depth` is set.
- **Property filters.** `include` (a whitelist of exact top-level property names) and `exclude` apply to the properties after selection, to whole values: a nested object or a set is kept or dropped as one value, never partly, and there are no paths or wildcards. Include is applied first, then exclude; `include` given but empty keeps no properties. Key fields are never filtered.
- **Streaming.** The queries run under the work budget (`--query-budget`) before the response starts, so a bad or too-big query is a clean 4xx. The server then holds only the selected ids (8 bytes per entity) and writes the records under one read transaction, so memory does not grow with property size.

### Importing an export

`POST /lg/manage/job/{job}/import` reads an `lg-export` (the body is the export verbatim: one JSON array) into an existing job as ordinary client writes. Nothing of the source survives but values: every node and edge gets a fresh id in the target and derive recomputes the rest. Implementation: `core/import.h`.

- **Schema.** The header's `keys` must equal the target's key schema field for field (name, type, nullability, order); otherwise 422 `SCHEMA`, kept apart from 400 `BAD_ARG` because the document is well formed, just for another job. A dump document or any other format or version is 422 `VERSION`; a version that is not a number, or a header that repeats `format`, `version`, `keys`, `nodes` or `edges`, is 400 `BAD_ARG`. There is no field mapping or rename; export from a job with the same schema.
- **Merge.** An entity whose key already exists in the target is the same entity: the document's properties are set over its own (a property the document does not carry is left alone, nothing is deleted), so importing the same document twice changes nothing the second time. `$depth` on nodes, `$cost` on edges are written as the client values they were in the export, under the usual validation (non-negative numbers); any other `$`-prefixed property name is rejected.
- **Validation.** The body must be one JSON array (400 `PARSE` otherwise). Each record must be a well-formed `n`/`e` document with key values that fit the schema's types and nullability, no repeated property, edge `src`/`tgt` indexes that name an earlier node line, and the `end` trailer with counts equal to the header's and to the lines read, with nothing after it. Failures are 400 `BAD_ARG` naming the line, counting the opening bracket as line 1, so with the export's layout it is the line of the file.
- **Atomic, in pieces.** The body is read whole first (into memory, or into a temporary file once it is big; limited by `--max-restore`), because nothing is applied until all of it is known good. A first pass then validates the whole document, key types and `$depth`/`$cost` included, and writes nothing, so a document that is wrong is rejected with the job unchanged. The second pass applies every record in one write transaction: a failure after the first pass (a full disk or map, a job at its size cap, a property array holding an object) leaves the job as it was, and a full map grows and redoes the import. About every 1 MiB of records (`LG_IMPORT_CHUNK`) the log gets a transaction boundary, so the job's flows and streaming queries, which read the log one transaction at a time, see a large import as a series of pieces instead of one enormous transaction. Readers see the import only once it has committed, all of it.
