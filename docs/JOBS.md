# Jobs

> If you only read this: a job is one file in the data directory, with one graph and a set of flows. It starts enabled unless created staged; everything up to enabling it is its initial input. Tasks come from flows when an adapter claims. This page is for people building middleware around `lgd`; adapter authors need only [ADAPTERS.md](ADAPTERS.md).

The job collection layer: how a directory of graphs is managed (`core/job.[ch]`, `core/index.[ch]`, `core/flow.h`). Graph internals are in [GRAPH.md](GRAPH.md); HTTP routes in [API.md](API.md); operating a data directory in [OPERATIONS.md](OPERATIONS.md); access rules in [SECURITY.md](SECURITY.md).

## Job files

- One job is one file, `<dir>/<job>.db`, plus LMDB's `-lock` file.
- **Ids** are canonical lowercase UUIDs; either case is accepted. Generated ids are UUIDv7 (RFC 9562: a 48-bit millisecond timestamp from the lgd host's clock, a 12-bit counter, then random bits), so they sort in creation order. Task ids are made the same way.
- **Create** builds the file under a hidden temporary name and publishes it with `link(2)`, so a job never appears half-built and an existing id yields `LG_E_EXISTS`.
- **Delete** renames the file to a tombstone and then unlinks it; leftovers from a crash in between are swept later. An open that races a delete (or a create under the same id) gets the job or not-found, never another file or an empty one made in passing ([INTERNALS.md](INTERNALS.md#job-files-the-index-and-limits) has the locking).
- A job that is missing and one the caller may not see both report not-found (HTTP 404).
- **created / modified** live in the job's meta table ([GRAPH.md](GRAPH.md)); `modified` is in microseconds and is bumped by writes, including task touches.
- The key schema (`keys`, [FORMAT.md](FORMAT.md#key-schema)) is fixed for the life of the job.

## The index

`<dir>/.index.db` is a **disposable cache** so listing, totals and claiming do not open every job.

- **Rows**: id => created, modified, enabled, priority (0-255, default 100, higher claimed first), cached allocated size, the adapters that have work (open task or flow backlog) with their flow queries and when that work is first claimable (now, or the soonest timeout of its leased tasks), and the access map (which user holds which role). The access map lets a scoped list or bulk delete preselect a user's jobs without opening every job; the job's own `$roles` stays the authority, so each candidate is still opened to confirm.
- Updates are monotonic on `modified`: a stale writer cannot move a row backwards.
- **Totals** (jobs, enabled, bytes) change in the same transaction as the row that caused them.
- **Throughput**: per-adapter rings of 60 minute slots and 24 hour slots; one row per adapter, any number of adapters (names up to 255 bytes).
- **Rotation**: per `(adapter, priority)`, the job last claimed, so claims round-robin among jobs at the same priority.
- **Rebuild**: a missing, corrupt, wrong-version or incomplete index is rebuilt by scanning the directory. Job files copied in or edited by another process are not seen until the index next refreshes them.

The keys are listed in [FORMAT.md](FORMAT.md#the-index-file); the calls in [INTERNALS.md](INTERNALS.md#job-files-the-index-and-limits).

## Staging, the boundary, clone

- A job is **staged** until `config.enabled` is true: adapters get no tasks from it. A job made by `POST /lg/manage/job` starts enabled unless its body says `config.enabled: false`; `enabled` is false when unset, which is how a clone leaves a job. A restore keeps the dumped `enabled` flag, so a restored enabled job can be claimed at once, and an import leaves the job's flag as it is.
- Everything up to and including the first write that sets `enabled` true (all of it, however many transactions it was split into) is the job's **initial input**. Its end is stored once as the `boundary` (a transaction id, the one after it, in job info) and never moves, whether the job is later disabled or re-enabled. A create body with data that enables the job (the default) makes that one transaction the boundary; stage it with `enabled: false` to load more data before enabling. There are no seeds: set `$depth` to 0 on the nodes to start from.
- **Clone** (`POST /lg/manage/job/{job}/clone`) needs read access to the source; an optional `job` names the copy. The copy is staged unless `enabled` is true, and it copies users and roles unless `roles` is false (a scoped caller then loses access to the copy). `roles` may also replace the copied roles in either mode: repeated `roles=user:role` pairs in the query string (a user's pairs accumulate; a pair has exactly one `:`), or an object `{user: [role, ...]}` in the JSON body, validated like the config `roles`. A boolean does not mix with pairs, `roles` in both the query string and the body is 400, and invalid roles are 400 with no job created. User and role names cannot contain `:`, here or in the config `roles`. Adapter config and flows are copied; adapter progress (claims, bookmarks, counters, delta positions) is not, so each copied flow starts at `pos` 1 and works the copied data from the beginning once the copy is enabled.
  - `mode=initial` (default): the dump truncated at the boundary, restored into a new job, so it carries the same boundary. A job that was never enabled has no boundary: everything so far is its initial input, so the whole current log is copied and the copy has no boundary either.
  - `mode=query`: the entities a `query` selects (with `filter`, `stop`, `include`, `exclude`, `keep_depth`, `endpoints`, as in export; `query` may be repeated), imported into a new job whose boundary is its own once it is enabled. A JSON body may add `keys` to restate the copy's key schema: the same field names per list as the source, with order, type and nullability free to change; entities that do not fit fail the clone.
  - A failed clone leaves no file behind: a query clone is built in a temporary graph that is published only on success.
- A job's **position** (`pos`) is a plain transaction id: the first transaction not yet seen, so `0` and `1` start from the beginning and a caught-up client holds the next id to come. It advances only when a commit logs something. There is no epoch: a job recreated under the same id is not detectable by position. To copy a job's whole current content, use dump/restore ([FORMAT.md](FORMAT.md)).

## Flows and tasks

A **flow** is a standing LGQL query attached to a job for one adapter. A claim reads it forward and turns new matches into a **task** the adapter works. How an adapter claims, reports and keeps a task alive is in [ADAPTERS.md](ADAPTERS.md#claim); this section is what the job itself keeps.

An adapter's configuration is `{"query": CURRENT, "flows": {QUERY: settings}}`, and all adapters' together are the job's reserved graph property `$adapters` ([FORMAT.md](FORMAT.md#reserved-graph-properties)). Keeping it in the graph gives it what meta and config have: an `$updateID` for a conditional write, a history in the log, and a place in dumps, clones and exports. A flow's settings:

| Field | Meaning |
|---|---|
| `filter` | further LGQL trailer items applied to future stream matches; changing it keeps the flow's buffer and position |
| `limit` | most records (matches) in one task; 0 or absent is 200 |
| `timeout` | seconds before an unreported task expires, when a claim does not ask for another; 0 means never |
| `enabled` | a disabled flow hands out nothing in this job, not even its open tasks |
| `autotask` | with false the flow makes no tasks from the graph by itself; its buffer (injected records included) and open tasks are still served |
| `start` | where the flow was made or last rewound to (read-only; a write rewinds with `pos`) |

A read (`GET /lg/job/{job}/adapters[/{adapter}]`) adds each flow's progress under `status`: `pos` (the first transaction the flow has not read yet, below), `qlen` (its buffer), `tasks` and `active`. Progress is not part of `$adapters`: claims move it without a configuration change, so it sits apart, and a read posted back (`POST /lg/manage/job/{job}/adapters[/{name}]`) ignores it and changes nothing. Posting a stale `$updateID` is a 409.

Each flow keeps the `$updateID` its settings last changed in, which every task built from it records as `adapters_rev`: which configuration made the task. A configuration write is all or nothing, and one that changes nothing writes nothing.

**Current and retired flows.**
- An adapter has several flows, keyed by query, and `query` names the current one. Setting `query` to a new query makes a new flow that takes the settings the write leaves out from the current one, and its position too, and becomes current; the old one is retired (`autotask` false) but keeps its buffer and open tasks so they drain. A task records the query of its flow, so an adapter can handle old and new work differently. With `"drain": false` the retired flow is abandoned instead: its buffer is dropped and its waiting (retry and idle) tasks become void, while active ones finish.
- Setting `query` to a retired flow's makes it current again. It keeps its own settings but takes `autotask` and the position from the flow it replaces, as a new flow does, so it makes tasks again from where the adapter had got to. Flows are never deleted.
- Settings beside `query` apply to the current flow, after any change of query (lg-lite's `{"query": Q, "limit": N}` reads the same). `flows` adjusts existing flows in place, retired ones included, without making one current.

**Position.**
- `pos` in a write rewinds a flow, with the lg-lite rules: 1 or more is an absolute transaction id (clamped to now), less than 1 counts transactions back from now (0 is now, 1 or a large negative number is the beginning). When that moves the flow it drops the flow's buffer (a `pos` that resolves to where the flow already is keeps it), and it is recorded as `start`.
- A filter change leaves `pos` and queued records alone: buffered matches from the old filter still drain, and transactions already read are not replayed. Injected records stay in the buffer too.
- "Now" is the transaction the configuring write is part of, so a job created with its adapters and nodes in one request streams those nodes. An adapter's first flow starts from now. A configuration write that changes something is itself a transaction (it writes `$adapters`), so a later relative position counts it.

**Making tasks.**
- Writes do not create tasks; a claim does. It reads the flow's query forward from `pos` (unless `autotask` is false) and fills a task, stopping at the end of the transaction that fills it, where `pos` rests. Matches of that transaction beyond the task's `limit` wait in the flow's buffer (the `queue` table), which later claims drain before reading further.
- **Catch-up.** A flow that has read everything (an enabled one with `autotask`, its `pos` on the transaction a write is closing) reads that transaction as the write commits, as lg-lite did; when it holds no match, `pos` moves past it. So a write the flow does not care about leaves it caught up, and it shows stream to read (in `active` and the backlog's `ready`) only once a write has matched it. A flow that is behind is left for the next claim. Catching up only saves a claim a read, so it never fails the write: a flow it cannot decide on (its query does not compile, or the read runs out of query budget) keeps its `pos`, and the next claim reads that transaction.
- Injecting by hand (`POST /lg/manage/job/{job}/adapters/{adapter}/inject`, see [ADAPTERS.md](ADAPTERS.md)) pushes records onto the flow's buffer regardless of `pos`, `enabled` and `autotask`; it needs an existing flow, because a flow's query is what gives records meaning. Its records show the graph as the inject read it, as a streamed record shows the end of its transaction.

**Tasks.**
- **Work** means tasks that may still be issued: `active` and `retry`. Idle, void, done and error tasks never count. The flow's `tasks` count uses this meaning. The flow's `active` flag and the backlog's `ready` (`GET /lg/adapter`) count only work a claim could take now, in an enabled job and flow: a retry task, an active task whose timeout has passed, buffered records or stream still to read (for a caught-up flow, a write it matched: see catch-up above), but not a task still leased to an adapter. The backlog's `active` counts the tasks out with adapters, expired or not.
- A task has an id, adapter, the `query` of its flow, state, `retries` (how often it was handed out again), timeout, `details` (any JSON value) and its records (the matched ids, one list per match). Task ids are UUIDv7, made the same way as job ids, so they sort by creation time; the job file keys tasks by the id's 16 bytes. The header and the records are separate, adjacent rows of the `task` table ([FORMAT.md](FORMAT.md#tables)): claims, touches and results rewrite only the small header, and the records are written once. The details live in the job's table of details, which keeps each distinct value once (the audit row of the result that gave them names the same one), and the header names them.
- `claimed` is when the task was last handed out. Only a claim sets it: `updated` moves with any touch or result, and a client can set it, so it is no record of when work started.
- States are active, done, error, retry, idle and void. An idle task is parked: no claim hands it out and no timeout expires it, until a result or a bulk update moves it on; a void task is set aside. The `open` table records the tasks that are still open (active or retry); that set feeds the index row's adapter list, so a task in any other state is no work for an adapter.
- A claim gives the adapter a **lease** on the task: `timeout` seconds (from the claim, else the flow) to report or renew it, after which the task can be claimed again. A touch (`POST /lg/adapter/<adapter>/<job>/<task>/touch`) or a keepalive post (`{"state": ["active"]}`) renews the lease; a `timeout` of 0 (claim, flow or task) means it never runs out.
- A result is an ingest-style body plus `state`, `details`, `touch` and `timeout`; the reporting rules are in [ADAPTERS.md](ADAPTERS.md#report) and the header fields in [API.md](API.md).

**Audit trail and claim log.** Every result a task is given adds a row to the job's audit trail, and every claim that hands out a task a row to its claim log, each in the transaction it records; rows are never removed and outlive their task. With the log itself they answer which result, adapter and process wrote any value ([AUDIT.md](AUDIT.md)). Changes to the job's settings, flows included, leave change rows of their own, with the actor and reason the write gave ([AUDIT.md](AUDIT.md#settings-changes)).

**Claim choice.** `POST /lg/adapter/{adapter}` picks among running jobs (enabled and not paused) with work for that adapter at the highest claimable priority, reading only those jobs (the index keeps a queue per adapter), rotates after the last claimed job, and re-checks the job before writing (a stale index row is refreshed and the next candidate tried). The flow is in [ARCHITECTURE.md](ARCHITECTURE.md).

## Retrying, voiding and deleting tasks

`GET /lg/job/<job>/tasks` lists tasks selected by `state`, `adapter`, `task` and `id`. The routes that act on such a selection are split by caller, so a gateway can allow each separately; the operator's `/lg/manage` routes can do everything:

- `POST /lg/job/<job>/tasks` is the user's: the same selectors in its body plus an `update` that is `{"state": "retry"}` (hand them out again) or `{"state": "void"}` (set them aside). It never takes an `active` task, which an adapter holds.
- `POST /lg/manage/job/<job>/tasks` is the operator's: the same body, with any `update` (`state`, `touch`, `timeout`, `details`, `retry`), active tasks included.
- `DELETE /lg/manage/job/<job>/tasks` deletes tasks, selected by `state`, `adapter`, `task` and `id` in the query (`DELETE /lg/manage/job/<job>/tasks/<task>` deletes one). Deleting is the operator's alone: an adapter finishes its tasks and a user retries or voids them, and a site that keeps its task history refuses `DELETE` there at the gateway.

Each takes at most `limit` tasks (default 1000) after `cursor` and answers with those tasks as they were before the change, in the task list's shape, so a client sees what it changed; `more` in the header says more remain. An update that moves the tasks out of the selection (from `error` to `retry`, say) is sent again as is until `more` is gone; any other follows `cursor`. Send a bulk update without `update` first to preview: that only lists.

```sh
# send every failed task round again
curl -s -X POST $LG/lg/job/$JOB/tasks -H 'content-type: application/json' \
  -d '{"state": "error", "update": {"state": "retry"}}'
# see which waiting tasks of one adapter there are, without changing anything
curl -s -X POST $LG/lg/job/$JOB/tasks -H 'content-type: application/json' \
  -d '{"state": "retry", "adapter": "blocker"}'
# the operator drops them
curl -s -X DELETE "$LG/lg/manage/job/$JOB/tasks?state=retry&adapter=blocker"
```

## Config, meta, roles

Job-level settings, separate from flows and tasks. The middleware controls `config` and roles; adapters may update `meta` through task results.

- **Config** (`GET/POST /lg/manage/job/{job}/config`): `enabled` (boolean), `priority` (integer 0-255), `paused` (boolean), `audit` (boolean, set only when the job is created: false keeps no audit trail or claim log, [AUDIT.md](AUDIT.md#a-job-without-an-audit-trail)) and `roles`. POST merges, and a top-level `$delete` list takes roles away and removes settings ([GRAPH.md](GRAPH.md#deleting-through-a-write)); invalid types are 400. A read carries the config's own `$updateID` and `$last_modified`, and a body's `$updateID` is a precondition ([GRAPH.md](GRAPH.md#conditional-updates)). Changes update the index row. They are stored as the reserved graph properties `$roles`, `$enabled`, `$priority`, `$paused` and `$config` ([FORMAT.md](FORMAT.md#reserved-graph-properties)). A write may say who made it and why (`actor`, `reason`); each change is listed by `GET /lg/manage/job/{job}/changes` ([AUDIT.md](AUDIT.md#settings-changes)).
- **Enabled and paused.** `enabled` is the operator's switch, set by the middleware; `paused` is the user's, set with `POST /lg/job/{job}/paused` (`{"paused": true}`; the middleware can set it in the config too). A job hands out work only when it is enabled and not paused: claims skip it, and the backlog and the flows' `active` leave it out. Writes, queries and task reports go on either way, and a task already out can still be reported. A clone starts unpaused.
- **Roles**: `{user: [role, ...]}`, each user and role 1 to 1024 bytes of text without control characters or `:`. A named user needs at least one role on the job; a job with no roles is closed to named users. Because the config view contains the roles map, keep it away from untrusted clients.
- **Meta** (`GET /lg/job/{job}/meta`, `POST /lg/manage/job/{job}/meta`): free-form object; POST merges, and a top-level `$delete` list removes members and set entries ([GRAPH.md](GRAPH.md#deleting-through-a-write)). A read carries the meta's own `$updateID` and `$last_modified`, and a body's `$updateID` is a precondition. Job GET carries it whole, and the delta carries its changes: `[0, {"meta": <merge body>, "remove": [<paths>]}]`, what turns the meta the reader holds into the meta as of the answer, so a large meta costs a reader only what changed. Not the same thing as the `meta` table in the file ([FORMAT.md](FORMAT.md#tables)).
- **A job query's `meta()` gate** matches and returns the `meta` above as the meta route serves it, with its `$updateID` and `$last_modified`, and none of the `config`, which stays behind the config routes. Its `$updateID` is the meta's own, so a config change does not move it, and a meta write can hold it as a precondition ([LGQL](LGQL.md#the-meta-gate-meta), [GRAPH.md](GRAPH.md#conditional-updates)). Task results may write `meta` with graph data, but not `config` or adapter flows.
