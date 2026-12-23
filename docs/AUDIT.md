# Audit: who wrote what

> If you only read this: every task result leaves an audit row (task, adapter, states, the transactions it wrote, its reason), and every claim leaves a claim-log row, which can name the adapter process. `writes` shows what those transactions wrote, and `provenance` traces any property value back to the transaction, result and process behind it. All four are read-only `/lg/job` routes, and the [audit view](UI.md#audit-view) is built on them. Changes to the job's own settings (roles, `enabled`, `priority`, `paused`, `config`, adapters) leave a change row with the `actor` and `reason` the write gave, listed by the manage route `changes`.

When automation did something you did not want, these answer "which adapter wrote this, when, and from which process?":

| Route | Answers |
|---|---|
| `GET /lg/job/{job}/audit` | Which results a task was given: one row per result. |
| `GET /lg/job/{job}/writes` | What a range of transactions wrote, entry by entry. |
| `GET /lg/job/{job}/claims` | Which claims handed out a task, and to which process. |
| `GET /lg/job/{job}/provenance` | Which transactions, and so which results, a property value comes from. |
| `GET /lg/manage/job/{job}/changes` | Who changed the job's settings, when, why, and from what to what. |

Parameters and answer shapes are in [API.md](API.md).

## The audit trail

Every result a task is given adds one row, in the same transaction as the result, so a row exists exactly when its result does. A row holds:

- the task, and the adapter that claimed it, with the `instance` that claim gave (when it gave one);
- the task's state before and after;
- when the attempt was claimed and when the result was written;
- `retries`: how many times the task had been handed out again;
- the range of transactions the result logged: `pos_before` up to, not including, `pos_after`;
- the `details` the result gave as its reason, whole: any JSON value up to 64 KiB, a stack trace included (absent when it gave none). The task keeps only its latest `details` and loses them when it is deleted, so the row is where a reason stays. The row names them by id in a table of details the job keeps once per distinct value, shared with the task, and deflated when long ([FORMAT.md](FORMAT.md#tables)), so a reason that many results repeat, such as the same stack trace, is stored once.

An empty range (`pos_before` equal to `pos_after`) means the result changed nothing: a merge that found nothing new, or a result of state and details only. That is the case an auditor most wants to see, which is why every result gets a row, `error` and partial `active` ones included. A touch (`POST …/touch`) is no result and adds no row, and neither does a keepalive post: one with no graph data and no `details` that leaves the state as it was, such as `{"state": ["active"]}`. Rows are listed oldest first and outlive their task.

```sh
# everything one adapter reported in the last day, errors only
curl -s "$LG/lg/job/$JOB/audit?adapter=blocker&state=error&after=$(( $(date +%s) - 86400 ))"
# which result wrote this txn (a `$updateID`), or this node (a `$ID`)?
curl -s "$LG/lg/job/$JOB/audit?txn=42"
curl -s "$LG/lg/job/$JOB/audit?record=1187"
```

`adapter` and `task` may repeat. `after` and `before` take epoch seconds or ISO 8601 and select `[after, before)`. `limit` and `cursor` page as the task list does (`cursor` is the last row's `seq`).

Two limits on what the trail proves:

- The adapter is the name in the claim and is not authenticated further, so the trail is evidence of what the system did, not proof of who sent it.
- A timeout or an attempt that never reports leaves no row of its own; the next result shows it as a higher `retries`.

## What a result wrote

What a result wrote is in the job's own log. `GET /lg/job/{job}/writes?pos=<pos_before>&end=<pos_after>` lists it entry by entry, as adds, property sets and deletions (a deleted node's edges and a deleted property's old value included), each with the transaction it belongs to. Deleted and replaced data stay in the log, so a result is shown as it wrote, whatever has changed since.

```sh
# what the result at txn 42 wrote, deletions included (pos and end come from its audit row)
curl -s "$LG/lg/job/$JOB/writes?pos=42&end=43"
```

## The claim log

Every claim that hands out a task adds one row, in the transaction of the claim: `seq`, the task, the adapter, `instance` when the adapter sent one, `retries`, when it was handed out (`timestamp`) and the `timeout` it was given. A claim that finds nothing writes no row. A task that was handed out but whose answer never reached the adapter keeps its row and goes back to `retry`, so its next claim counts as handed out again; that is no result, so it adds no audit row. Rows are never removed and outlive their task.

The audit row of a result and the claim row of the same attempt share the task and the `retries`. That join is how a result is traced to the adapter process that ran it.

`GET /lg/job/{job}/claims` takes `adapter`, `task`, `instance`, `after`, `before`, `limit` and `cursor`, as the audit route does.

```sh
# which processes claimed this task, and how often
curl -s "$LG/lg/job/$JOB/claims?task=$TASK"
# everything one process claimed
curl -s "$LG/lg/job/$JOB/claims?instance=host-7:4242"
```

### Naming the process

An adapter sends `instance` on its claim (`POST /lg/adapter/NAME?instance=host-7:4242`) and the claim log records it, so a result that went wrong can be traced to a host or a process, not just to an adapter name. An instance is 1 to 255 bytes of text without control characters. It is logged, and never checked or used to choose work.

Each job keeps one copy of every distinct instance string it was given, for as long as the job lives. So pick something stable for one process (a host name, a pid, a container or pod name) and send the same string on every claim. A value that changes per claim (a counter, a timestamp, a random id) would add one string to the job per claim. An adapter that sends no `instance` loses only this detail.

## Tracing a value

`GET /lg/job/{job}/provenance?record=ID&path=...` answers "where did this come from?" for a node's or edge's properties, or for something inside them: a property, a member of an object, or an entry of a set.

- **Path.** A JSON array (URL-encoded): the property, then the object members to descend through, and last a member name or a set entry; the same naming as a `$delete` path. Text that does not start with `[` is a property name as it stands.
- **Several targets.** `path` may repeat, and the targets are answered in the order given. Leaving it out asks about every property of the record, in the order the job first saw their names, as a first step to browsing. At most 256 targets (more is 413), and one bad path refuses the request.
- **The answer.** Each target in `targets` lists the transactions that contribute to what it holds now, oldest first; `stop=TXN` asks what it held as of a transaction, and a record made after it is not found (404). Each transaction comes with how many of the target's leaf values it wrote and a sample of them: the first 8 in key order, or up to `sample=N` (`sample=50000` lists all, each with its path and value, which is how a view colors every value in a record by its writer). When a task result logged the transaction, `report` is its audit row, with the `adapter` and the claim's `instance`. A transaction no task wrote (a client write, the job's creation) has no `report`.
- **Who made it.** `created` is the transaction that made the node or edge itself, with its time and `report`. It names who instantiated the record even when every property was later rewritten by someone else.
- **The job's meta.** Record 0 is the graph, and its `meta` is traced like a property (`record=0&path=meta`, or `record=0` alone; owner `graph`, no `created`). Any other path there is a 400, since the graph's other properties are settings and roles.

```sh
# which transactions wrote the members of this set, and which adapter instance sent each?
curl -s -G "$LG/lg/job/$JOB/provenance" --data-urlencode record=1187 --data-urlencode 'path=["tags"]'
# the same, one member, as the job stood at txn 40
curl -s -G "$LG/lg/job/$JOB/provenance" --data-urlencode record=1187 --data-urlencode 'path=["tags","red"]' -d stop=40
# every property of the record at once, then two members of one of them
curl -s -G "$LG/lg/job/$JOB/provenance" -d record=1187
curl -s -G "$LG/lg/job/$JOB/provenance" -d record=1187 --data-urlencode 'path=["o","a"]' --data-urlencode 'path=["o","b"]'
```

How a leaf value is credited:

- To the transaction that began the unbroken stretch of versions in which it has been there unchanged. A write that repeats what was there contributes nothing (`1` and `1.0` are equal); a value removed and written again is credited to the later write; deleting the property starts everything over.
- What a transaction removed shows only as the absence of that transaction.
- Only the last 4096 versions of the property are read. When a value is older than that, `truncated` is true and it is credited to the oldest version read.
- A target that is not there is not an error: `exists` is false and `ended` names the transaction that took it away.

## Settings changes

The job's settings are what the middleware and its users set rather than adapters: the roles, `enabled`, `priority`, `paused`, the free-form `config` and the adapter configuration. Every transaction that changes one of them leaves one row, in the same transaction, whichever route made it: a create, a post of the whole job, `/config`, `/adapters`, a user's pause, a clone. A row exists exactly when such a change does, so a write that changes nothing (posting a setting's current value) leaves none, and a request that is split into several transactions leaves one per transaction that changed a setting.

A write says who made it and why with two query parameters, which every route that can change a setting takes:

- `actor`: 1 to 1024 bytes of text without control characters. A scoped request's `user` is always the actor, and `actor` is ignored, so a user's pause names the user with no change to the client and a caller cannot put someone else's name on its own write. `actor` is for an unscoped caller (trusted middleware, a worker, admin tooling) to name who it writes for. Like an adapter's `instance`, it is recorded, never checked.
- `reason`: 1 to 256 bytes of text without control characters, refused when longer rather than cut.

A scoped write also records its roles: those of the request's `role` parameters the user holds, in the order the request named them, each once. They are read before the write, so a write that takes a role away from its own user still records it, and a role the user does not hold, which the request may name alongside one it does, is left out. A request that names no role, or an unscoped one, records none. A clone records the roles its user holds on the source job.

`GET /lg/manage/job/{job}/changes` lists the rows in transaction order: `txn`, `timestamp`, `actor`, `roles` and `reason` when given, and `changes`, a member per setting the transaction changed, with what changed in it. A changed value is `{"old": ..., "new": ...}`, `old` absent when the setting was unset before and `new` when the transaction unset it. Roles and config list only the users or keys that changed; adapters list the adapters, then the members of each (`query`, `flows`), then the flows, then each flow's settings, so retiring a flow reads as its `autotask` going from true to false. Down to those levels an object is listed member by member even when it was added or removed whole, so a pair always has a side that is absent, not an object, or `{}`, and a member that happens to be named `old` or `new` is never mistaken for one. It takes `key` (repeatable: `roles`, `enabled`, `priority`, `paused`, `config`, `adapters`), `actor` (repeatable), `actor_role` (repeatable: rows that recorded any of them; `role` is the request's own scope), `after`, `before`, `limit` and `cursor` (the last row's `txn`), as the audit route does.

```sh
# who changed the roles, and why
curl -s "$LG/lg/manage/job/$JOB/changes?key=roles"
# a change with its reason, on behalf of a person
curl -s -X POST "$LG/lg/manage/job/$JOB/config?actor=alice&reason=TICKET-12" -d '{"priority": 50}'
```

It is a manage route because a row shows every user's roles, as `GET /lg/manage/job/{job}/config` does. A row's `txn` is the settings' `$updateID` after the change; a task's `adapters_rev` is the `txn` of the change its flow's settings last came from ([JOBS.md](JOBS.md#flows-and-tasks)), so a task can be traced to the configuration change, actor and reason behind it. Dump and restore carry the rows, an initial clone keeps those of the transactions it copies, and a clone adds a row, with the clone request's actor and reason, for the settings it takes from its source.

## A job without an audit trail

A job made with `config.audit: false` keeps no audit trail and no claim log: results and claims write no rows, and `GET /lg/job/{job}/audit` and `/claims` list nothing. It is for jobs where those rows cost more than they are worth, such as bulk processing whose results are checked some other way. Everything else works as before, settings changes included: their rows are kept whatever the switch says, because they record who changed a job's access and configuration.

```sh
curl -s -X POST "$LG/lg/manage/job" -H 'Content-Type: application/json' \
  -d '{"config": {"audit": false}, "adapters": {"A": {"query": "n()"}}}'
```

The switch is set when the job is created and never changes, so a job's trail is either whole or absent: no gap in it can be explained away by a switch flipped for a while. A config write may repeat the value (so a config read can be posted back), but one that changes it, or names it in `$delete`, is refused with 400. `GET /lg/manage/job/{job}/config` shows it as `audit`, true by default. A dump carries it in its header's `flags`, so a restore keeps it, and both kinds of clone keep it too. Provenance in such a job still names the transactions behind a value, but none has a `report`, and its answer says `"audit": false` so a reader can tell that apart from a direct write; the inspector names those writers *not recorded*.

## How it is kept, and what it costs

- **Rows are small and numbered in order.** A row names its adapter, and a claim row its instance, by a small number from the job's `names` table: each string is stored once, the first time it appears (an adapter name is at most 255 bytes). A result that answers a claim names the claim row instead of repeating its task, adapter, retries and claim time (it keeps its own retries only when an update changed them after the claim), and keeps its time as an offset from the claim's, so it costs about a dozen bytes; a result on a task that was never claimed keeps those itself. The tables are `report` and `claim` in [FORMAT.md](FORMAT.md#tables).
- **Finding a row.** A job's audit rows rise in sequence and in position, so finding the result that wrote a transaction or a record is a bisection, with no index kept. A time window, an adapter or a task is a scan of the small rows, because a clock is not guaranteed to be steady (keep it so: [The clock](OPERATIONS.md#the-clock)).
- **Settings changes are mostly not stored.** A change row is the transaction id, which settings it changed (one byte), the actor and the roles by their `names` ids and the reason; the old and new values are read from the log when the row is listed, so a listing costs two reads of each setting the row names. Filtering by setting, actor or role reads only the rows. The table is `change` in [FORMAT.md](FORMAT.md#tables).
- **Provenance is not stored.** It is read from the property's versions in the log, newest first, each rebuilt whole (a splice version included), and joined with the audit and claim tables: a transaction maps to the result whose range holds it, and the result to the claim it names. The cost grows with the versions read and the size of the target, not with the job.
