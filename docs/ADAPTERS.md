# Writing adapters

> If you only read this: an adapter loops on three calls. **Claim** a task (`POST /lg/adapter/NAME`: the server hands you the next waiting task and its records, on a lease of `timeout` seconds) or get 204 when there is none (the server holds an empty claim for a few seconds first, so a loop of claims is not a busy loop); do the work, touching the task (`POST <location>/touch`) to renew the lease if it is slow; **report** the results as a graph update and finish the task. Normally a task is handed out once. An expired lease, an explicit retry, or an undelivered claim can cause it to be handed out again, so be idempotent. The sections below add the details; the checklist at the end is the quick review. Going deeper: [LGQL.md](LGQL.md) for what a flow query can match, [JOBS.md](JOBS.md) for flows and tasks.

An adapter is an independent process that does one kind of work for any job: resolve a domain, check a record, enrich an entity. It needs no knowledge of jobs, users or the graph beyond the records it is handed. It talks to `lgd` over HTTP using only the `system` routes (see [SECURITY.md](SECURITY.md)); the walk-through with real output is in [QUICKSTART.md](QUICKSTART.md).

The whole protocol is a loop:

```
loop:
    claim   POST /lg/adapter/<adapter>               -> 204 (nothing to do, ask again) or a task
    work    (periodically POST <location>/touch to renew the task's lease)
    report  POST <location>                          -> graph data and a state
            (the claim's Location: /lg/adapter/<adapter>/<job>/<task>)
```

## Claim

To claim a task is to ask the server for one: it picks a job with work for your adapter name, hands you the task (the matches of one of the job's flows for that name, packed into records), marks it active and gives you a **lease** on it: `timeout` seconds to report or renew. You then do the work and report, or the lease runs out and the task can be claimed again.

`POST /lg/adapter/<adapter>`, with these optional parameters in the query string or as the same names in a JSON body (`{"wait": N, "meta": [...], ...}`); the query string wins over the body:

| Parameter | Meaning |
|---|---|
| `wait` | Seconds to hold an empty claim (long poll), or `true` for as long as the server allows. Default 5; `0` or `false` answers at once. |
| `timeout` | The task's timeout in seconds, instead of the flow's. `0` means it never expires. |
| `instance` | A string that names this adapter process (a host name, a pid, a container id), 1 to 255 bytes of text without control characters; anything else is a 400. It is logged with the claim ([AUDIT.md](AUDIT.md#naming-the-process)) and affects nothing else. |
| `meta`, `config` (repeatable) | Keys of the job's `meta` or `config` to copy into the task (see below). |
| `query` (repeatable) | Claim only tasks whose flow has one of these queries, which is how an adapter drains a retired query on its own. |
| `ignore` (repeatable) | Task ids not to hand out. |
| `job` (repeatable) | Claim only from these jobs, tried in the order given without the job index. |
| `limit` | The most records in a task the claim builds, buffered and streamed alike, instead of the flow's `limit`; at most 100000, as a flow's own. |

**The answer**

- `204 No Content` means no job has claimable work for this adapter name (within the `wait`).
- `200` answers one JSON array: `[task, record, record, ...]`. `task` is the task header, followed by N *records*, each a list of nodes and edges in query order (one chain per match):

  ```
  {"task": id, "adapter", "query", "state": "active", "retries": N, "timestamp": seconds, "timeout": seconds,
   "claimed": seconds, "details": null, "length": N, "adapters_rev": N, "job": job id, "priority": N,
   "meta": {...}, "config": {...}}
  ```

  `timestamp` is the last update as epoch seconds, `claimed` when the task was last handed out (absent until it has been), `timeout` its length in seconds with 0 meaning it never expires, `query` the query of the flow the task came from, and `adapters_rev` the version of the adapter configuration that made it.
- The `Location` header is the URL of the task. Use it for keepalives and results (deleting tasks is the operator's, [JOBS.md](JOBS.md#retrying-voiding-and-deleting-tasks)). The header element carries the parts of that URL (`adapter`, `job` and `task`: `/lg/adapter/{adapter}/{job}/{task}`) and the job's priority as `priority` (a claim also sends the `X-LG-Priority` header; a GET of the task carries the header element too), so an adapter never has to parse headers to know which job a task came from. The task list has `length`, `timestamp` and the rest, but not `job`, `priority`, `meta` or `config`.

**Waiting**

- With nothing to hand out, the server holds the request until work appears, the wait runs out, or the server needs the connection back, then answers once as usual (a task, or `204`). Without `wait` that is 5 seconds, so a plain claim is already a long poll, and `true` holds for the cap. The server caps it at `--max-wait` (15 s by default; `limits.max_wait` in `GET /lg/status`, 0 when waiting is off, and then every claim answers at once) and clamps larger values rather than refusing them. A held claim is never answered with a task the client has already hung up on.
- Re-asking: after an empty answer to a full-length wait, ask again at once, because the wait was the pause. If the `204` carries `Retry-After` (the server cut the wait short for connection pressure or shutdown), sleep that many seconds, with jitter, first. If an empty answer comes back in under about a second without `Retry-After`, nothing was held (you asked for `wait=0`, waiting is off, a proxy answered), so sleep a second or two with jitter, and back off further while idle.
- A held request holds a connection and a server process, so keep the read timeout of your HTTP client, and any proxy or gateway idle timeout in front of `lgd`, above the longest wait you ask for (more than 5 s for the default, more than the cap for `wait=true`, which is 15 s unless `--max-wait` says otherwise).

**The timeout**

- The claim gives the task a `timeout` in seconds: the claim's own `timeout`, else the `timeout` of the job's flow for that adapter (60 s unless the flow sets one). The flow is read at claim time, so changing it affects the next claim.
- If the adapter neither reports nor renews the lease before it runs out, the task becomes claimable again and any adapter with that name may get it.
- A `timeout` of 0 (on the claim, or in the flow) means the task never expires: it stays active until the adapter reports it, so use it for long jobs and keep a way to find stuck tasks (the task list shows `timestamp`).

### Getting per-job settings: `meta` and `config`

The server never sends a job's whole `meta` or `config` with a task. The adapter names the keys it wants:

```
POST /lg/adapter/resolver?meta=resolver&meta=shared&config=limits
```

Each named key that exists in the job is copied into the task's `meta` or `config` object. Missing keys are left out (no error, no null). `config.roles` is never copied. Each object starts with the `$updateID` of the version it was read from, as a meta or config read does ([JOBS.md](JOBS.md)).

The two are read at different times. `meta` describes the job's data, so it is read as of the task's newest record (see [Tasks batch matches](#tasks-batch-matches)): a meta write after the transactions a task matched in does not change what that task carries, however late it is claimed, read again or retried. The records of one task can come from several transactions, and they all share the newest one's meta. `config` steers the adapter (tokens, limits), so it is read as it is when the task is handed out or fetched, and its `$updateID` says which version that was. The server does not interpret the key names; the middleware that creates jobs chooses them, so a convention such as one key per adapter (`meta.resolver`, `meta.scanner`) plus a few shared keys works well. A deployment that does not want adapters to choose their own keys can have its gateway pin them (`?meta=resolver`; see "Pinning and suppressing parameters" in SECURITY.md).

## Work, and renewing the lease

If the work can outlast the lease, you must renew it: a task whose lease runs out becomes claimable again and is handed out a second time. Touch the task, a `POST` to its location plus `/touch`, and the lease starts over at the task's `timeout`:

```sh
curl -s -X POST $LG$LOCATION/touch
# the claim's Location: /lg/adapter/<adapter>/<job>/<task>
```

Do that from a timer at less than half the timeout. No body is needed; `{"timeout": N}` changes the lease's length (seconds; `0` or `null`: never expires). The answer is the task header, whose `timeout` is how long the task now has. A touch changes nothing else and writes no audit row. A task that is no longer active refuses the touch with 400 (`current task state 'retry' not in allowed: active`): stop working on it.

To report progress as well, post `{"state": ["active"], "details": "..."}` to the task itself: the list says the task must be active and keeps it so. That post renews the lease too, and with `details` it is a result, so it records an audit row. Always send that body: a post with no body is a 400, and `{}` means `done`.

An adapter that restarts mid-task can read its task again with `GET /lg/adapter/<adapter>/<job>/<task>`: the claim's answer, with the claim's `meta` and `config` key lists.

## Report

`POST` to the task's location (`/lg/adapter/<adapter>/<job>/<task>`) takes job `meta` and ordinary graph data (`chains`, `nodes`, `edges`, see [API.md](API.md)) plus:

- `state`: `done` (default), `error`, `retry`, `idle`, `void` or `active`. Left out, the state is `done`: a body of `{}`, or of results alone, finishes the task, as in lg-lite. A post with no body at all is a 400 and changes nothing, so a request that lost its body (a keepalive, say) cannot finish a task by accident; one that sends the wrong body can, so a keepalive always sends `{"state": ["active"]}`. A plain string allows a task that is `active` or `idle`, so reporting a task that is already `done` is refused. A list (`["active", "retry"]`) names the states the task must be in and leaves its state as it is; the rest of the post (graph data, `details`, `touch`, `timeout`) still applies. An object (`{"active": "retry", "idle": "done"}`) moves each named current state to its target. A task in a state the post does not allow is refused with 400 `current task state 'x' not in allowed: a, b`, and nothing in the post is written.
- `details`: any JSON value, shown on the task: a message, or something structured such as `{"error": "...", "retryable": false, "trace": [...]}`; use it for the reason when the state is not `done`. At most 64 KiB (a larger value is a 400, so trim a long trace to its head and tail). Left out, the details stay as they are; `null` clears them. The audit row keeps them too, whole ([AUDIT.md](AUDIT.md#the-audit-trail)).
- `touch`: true (default) makes now the task's update time and restarts its timeout; false leaves the update time alone; a number is an epoch-seconds timestamp to use instead, so a time far ahead keeps a long-running task from expiring.
- `timeout`: the task's timeout in seconds from its update time; 0 or null means it never expires.

| State | Use it for |
|---|---|
| `done` | The work finished (including "nothing to add": post `{}`). |
| `error` | The work failed and an immediate automatic retry will not help. The task stays visible with its `details` for review or a later manual retry. |
| `retry` | A transient failure. The task is claimable again right away. |
| `void` | Set it aside: it is no longer work and is kept until deleted. |
| `active` | Put it back to being worked on; its timeout restarts. |
| `idle` | Park it: maybe later. An idle task is never handed out and never expires, so it stays until a result or a [bulk update](JOBS.md#retrying-voiding-and-deleting-tasks) moves it (to `retry`, say, to have it claimed again); it still accepts a result. |

`meta` merges into the job metadata in the same transaction as the result, with the same `$updateID` precondition and `$delete` rules as [a meta write](JOBS.md#config-meta-roles). Adapters should write only keys they own; `config` (roles and job settings) and adapter flows cannot be changed by a task result.

The graph data, meta and the state change are one transaction. Data posted with a task can create new matches for any flow in the job; their tasks are made when an adapter claims them (see [JOBS.md](JOBS.md)), so the task list does not show them right after the post.

### Write only your fields

`nodes` and `edges` each take a list of records. To enrich an existing node or edge, use its `$ID` from the task and send only the properties your adapter intends to write. An edge named by `$ID` needs no endpoints. Do not copy the whole record you received: it is a snapshot that may be stale, and writing an old scalar value can overwrite a newer one. Where possible, give each adapter ownership of distinct fields. Include `$updateID` only when you want a [conditional write](#read-modify-write), not just because it came with the task record.

For example, if the task supplied node `$ID` 5 and edge `$ID` 9, one result can update both and create a new node and edge:

```json
{
  "nodes": [
    {"$ID": 5, "registrar": "Example Registrar"},
    {"type": "domain", "value": "mail.example.com"}
  ],
  "edges": [
    {"$ID": 9, "confidence": 0.9},
    {"$src": {"$ID": 5}, "$tgt": {"type": "domain", "value": "mail.example.com"}, "type": "mx"}
  ]
}
```

New nodes have no `$ID`: supply the job's full node key (by default non-null `type` and `value`). New edges need `$src` and `$tgt` plus the full edge key (by default `type`, with `value` optional and null when absent). Existing endpoints may be named by `$ID`, as in the example.

lg accepts valid UTF-8 but does not normalize Unicode. Follow the deployment's chosen text convention (usually NFC) when writing fields, especially keys: different spellings of the same text can create separate entities or miss queries ([GRAPH.md](GRAPH.md#text-is-stored-as-received)).

### Chains

A chain is a list that alternates node and edge, starting and ending with a node: `[node, edge, node, edge, node]`. An element is either an object that describes an entity (`{"type": "domain", "value": "example.com", "registrar": "Example Registrar"}`; the same `type` and `value` always mean the same entity) or a reference to one that exists (`{"$ID": 3}`; the records you were handed carry `$ID`s). A `$ID` together with the full key must agree (else 400). Extra keys are properties to write, so omit those your adapter does not intend to change. Other `$`-prefixed property names are rejected (`RESERVED_KEY`); `$depth` (nodes) and `$cost` (edges) must be non-negative numbers; generated read-only names such as `$last_modified`, `$neighbors` and `$edge_count` are ignored. `$updateID` is a precondition, not a property (see [Read-modify-write](#read-modify-write)). Properties merge as described in [GRAPH.md](GRAPH.md#property-values-sets-not-lists).

`nodes` and `edges` take lists of the same objects without the chain structure. An edge named by key needs `$src` and `$tgt`; an edge named by `$ID` needs neither. An existing endpoint can be given by `$ID` in its `$src` or `$tgt` object (the `$srcID` and `$tgtID` you were handed name those nodes).

### Deleting

In `nodes` and `edges` (not in a chain), a record with `"$delete": true` and only its identity (`$ID` and/or the key fields; an edge names its endpoints with `$src` and `$tgt`) deletes that node or edge, and a node takes its edges with it. A target that is already gone is skipped, and so is a key that cannot name one (a value of the wrong type), and an `$ID` that names something deleted; an `$ID` that never named anything is a 400. A list value of `$delete` removes properties instead (see [GRAPH.md](GRAPH.md)). Deletions apply after the rest of the post, edges first, so one post can delete a node and its edge together. They are part of the same transaction as the data and the state change. A record that writes by `$ID` to a node or edge another client has deleted is dropped (a write by key creates it again), and the answer says so: `{"pos": P, "skipped": N}` instead of `{"pos": P}`; the rest of the post applies (see [GRAPH.md](GRAPH.md)).

### Idempotence

Posting the same results does not duplicate entities: an entity with the same key is the same entity, and properties merge. A repeated write of a stale scalar can still overwrite a newer value from another adapter, so send only fields this adapter owns (see [Write only your fields](#write-only-your-fields)). A result posted to a task that is already `done` is refused by the state guard (a list or object `state` can allow it). Delivery is at-least-once: a timeout that expired means two adapters may do the same work. The data of both is accepted, but the first report that sets `done` settles the task: a second plain `state` report finds it no longer `active` or `idle` and is a 400 that writes nothing, unless it names the states it allows with a list or an object. Adapters should therefore be safe to run twice for the same record, and reports should be deterministic where they can be.

A task that does not exist (never created, or deleted) answers 404.

### Read-modify-write

Idempotent merging covers results that do not depend on what is already stored. When a result does (a counter, a status that only moves forward, "take this record if nobody else has"), post it with a precondition and retry on conflict: read the entity, compute, and post only the computed fields with its `$ID` and the `$updateID` you read. To create only if absent, use the new entity's key fields and `$updateID: 0` instead of `$ID`. On `409 CONFLICT`, read again. Nothing is written on a conflict, and the task state does not change, so the adapter can retry the same post. `if_pos` on `POST /lg/manage/job/{job}` does the same for the whole job, from the `pos` in the header element of a query answer (or of an earlier write's answer); a task result takes only the `$updateID` form. See [Conditional updates](GRAPH.md#conditional-updates).

## Tasks batch matches

A task never holds more than the flow's `limit` records (default 200, at most 100000). A claim creates its task on the spot: it takes records from the flow's buffer first, then reads the flow's query forward, one transaction at a time, until the task is full or the graph is exhausted. A transaction is never split across the reading: it is matched as it stood when it committed, and whatever it yields beyond the limit goes into the buffer for the next claim, which drains the buffer before reading further. A record shows its nodes and edges as they stood at the end of the transaction it matched in, not as they are when it is claimed: the task keeps that position for each record (and the buffer for each buffered one), so a record says the same whenever it is claimed, read again or handed out after a retry, and what a job's tasks contain does not depend on how fast its adapters run. An injected record shows the state the inject read. A large graph is handed out in full batches and a trickle makes small tasks rather than waiting to fill one. One result report covers the whole task. Set `limit: 1` for one task per match. Inject writes its records straight into the flow's buffer, so claims pack them by the same `limit`, ahead of the stream.

To build a task, a claim first scans the flow in a read transaction, so job writes can continue while it reads. It then opens a short write transaction to save the task, checking any transactions committed in the meantime. If another claim advanced the same flow during the scan, this claim discards its stale read for that flow and tries again. After two such retries, it scans inside the write transaction instead.

`--query-budget` and `--query-deadline` do not bound this scan: a limit that tripped on one transaction would trip again on the next claim, so the flow could never move past it. The scan is normally cheap because it searches only what each transaction touched. A transaction that touches a node with many edges can still make the search walk them all. The claim holds every match from that transaction in memory before buffering any beyond the task's `limit`, so it can be slow to answer even while the job's other writes continue. Keep flow queries narrow, and avoid flows whose matches fan out through high-degree nodes ([KNOWN_GAPS.md](KNOWN_GAPS.md#tasks-and-adapters)).

## Flows, priority and fairness

- **Flows are per job and keyed by adapter and query.** The middleware configures them (the `adapters` member of a job, or `POST /lg/manage/job/<job>/adapters`; the fields, and the rules for replacing and rewinding a flow, are in [JOBS.md](JOBS.md#flows-and-tasks)). What matters to an adapter: no task exists until one claims, and each task carries the `query` of its flow and `adapters_rev`, the version of the configuration that made it. When the middleware replaces an adapter's query, the old flow is retired: it makes no new tasks but keeps its buffer and open tasks, which drain through ordinary claims, retired flows first (unless the middleware abandons it with `drain: false`, which voids its waiting tasks). An adapter can handle old and new work differently by reading the task's `query`, or drain the old queue on its own with the claim's `query` parameter.
- **Claim order.** A claim looks across all jobs. It serves the highest `config.priority` (0-255, default 100) that has claimable work for this adapter, and jobs at the same priority take turns, so one large job cannot starve the rest. The turn order survives restarts. Within the chosen job, tasks that already exist come first: a `retry` before anything else, then tasks whose timeout expired, the longest lapsed first, then new tasks built from the flows' buffers (injected records, matches left over from a full task) and then their streams, retired flows before the current one.
- **Disabled jobs** (`config.enabled` false) are never claimed. Active tasks can still be reported.
- A flow can itself be disabled (`enabled: false` in its config); it then hands out nothing for that adapter in the job (open tasks, such as an expired timeout, wait too, and so do injected records in its buffer), and keeps its position and buffered matches until it is enabled again. A disabled job behaves the same way. An adapter with no flow in the job is not held back by other flows.

## Injecting work explicitly

`POST /lg/manage/job/<job>/adapters/<adapter>/inject` runs a flow's query on demand and pushes selected matches from the job's graph into its buffer, for the adapter to claim in the ordinary way. A person, the middleware or another service can trigger it. Two reasons to:

- A flow need not run on its own. An adapter that acts on another system (opens a ticket, blocks an address) may be better run on selected matches than on every new one. Set `autotask: false` on its flow, which stays configured but makes no tasks from the stream, and inject the matches you choose. The job's other flows keep running by themselves.
- An adapter's answer can change over time, so data it has already seen sometimes needs another pass.

Inject is a manage route, scoped and needing write access like the other job writes, because it makes work: the middleware decides whether a user may start a run. It needs a flow for the adapter in the job, because a flow's query is what gives records meaning (404 otherwise). It takes `query` and `filter`, in the query string or a JSON object body (the query string wins), and runs the flow's query over the graph as it stands now, in one write transaction, and pushes every match onto the flow's buffer, each once as the query route returns it (a chain that leaves out an element telling two matches apart is pushed once). It answers `{"chains": N}`, the number of records pushed. `query` picks the flow (else the current one) and does not change it; the flow's own `filter` is not applied, since it limits what the flow makes by itself and injection is the caller's choice; a non-empty `filter` narrows this run: it is LGQL trailer items appended to the flow's query, so `1($ID=9)` picks the matches that start at node 9 and `2(value='x')` tests the second element written in the query (positions skip the anonymous edge of `n()->n()`; see [LGQL.md](LGQL.md)). The flow's `pos`, `enabled` and `autotask` are ignored and its position is left alone.

Injected records sit in the flow's buffer (its `qlen`) until an adapter claims them: the claim packs up to the flow's `limit` of them into a task, then goes on with the stream as usual. They are served before the flow's stream, and wait while the flow or the job is disabled. A staged job accepts them. Nothing removes duplicates: injecting the same chain twice runs the adapter twice, so the adapter's idempotence matters here as everywhere.

A worked example: a job whose `blocker` adapter must never run by itself.

```sh
# create the job; $JOB is the id it answers
curl -s -X POST $LG/lg/manage/job -H 'content-type: application/json' -d '{
  "nodes": [{"type": "host", "value": "10.0.0.5"}, {"type": "host", "value": "10.0.0.9"}],
  "adapters": {"blocker": {"query": "n(type='"'"'host'"'"')", "autotask": false}}
}'
curl -si -X POST "$LG/lg/adapter/blocker?wait=0" | head -1      # 204: the flow makes no tasks
curl -s -X POST $LG/lg/manage/job/$JOB/adapters/blocker/inject -H 'content-type: application/json' \
  -d '{"filter": "1(value=\"10.0.0.5\")"}'                       # select one host for this run
curl -s -X POST "$LG/lg/adapter/blocker?wait=0"                 # the claim builds a task from it
```

```
{"chains":1}
[{"task":"01a2525e-e112-75af-a8f3-4458b59ba0fa","adapter":"blocker","query":"n(type='host')","adapters_rev":1,"state":"active","retries":0,"timestamp":1796678279.442990,"claimed":1796678279.442990,"timeout":60.000000,"details":null,"length":1,"job":"01a2525e-e0f8-760c-8076-781d33c52003","priority":100},[{"$ID":3,"type":"host","value":"10.0.0.5","$updateID":1,"$last_modified":"2026-12-07T21:17:59.417928Z"}]]
```

The claim returned a task with the one host in it. Posting `{"state": "error"}` or `{}` to the task reports it as for any other task.

Users can retry or void non-active tasks with the client bulk route; operators can also update active tasks and delete tasks with the manage routes ([JOBS.md](JOBS.md#retrying-voiding-and-deleting-tasks)).

## Tracing what an adapter wrote

Every result leaves an audit row naming the task, the adapter, the states before and after and the transactions it wrote, and every claim leaves a row in the claim log. `GET /lg/job/<job>/audit`, `/writes`, `/claims` and `/provenance` read them back, down to which result, and which adapter process, wrote one value. All of it is in [AUDIT.md](AUDIT.md).

What an adapter does about it: send a stable `instance` on its claims (a host name, a pid, a pod name; the same string every time, [not one per claim](AUDIT.md#naming-the-process)), so a bad result can be traced to the process that sent it, and give a reason in `details` when it reports `error`, since the audit row is where that reason is kept.

## Giving up on a task

A task header carries `retries`: how many times the task was handed out again, after a `retry` post, an expired timeout or a claim whose answer never reached the adapter (releasing that undelivered claim makes the task `retry`, so its next claim bumps `retries`). A task's first handout (including one built from buffered records) does not count. There is no backoff, only the `timeout` as the delay. An adapter that finds `retries` too high gives up by posting `state: error` with a `details` reason. A user can later retry the errored task through `POST /lg/job/<job>/tasks`; an operator can do the same through the manage route ([JOBS.md](JOBS.md#retrying-voiding-and-deleting-tasks)).

## Sending data elsewhere

An adapter does not have to write back to the graph. The records it is handed are ordinary data, so an adapter can as easily push them to another system (a SIEM, a message queue, a file) as enrich them. Report `done` once the data has been handed off, and make the hand-off idempotent, since an expired timeout reissues the task. To feed a downstream consumer continuously, give it its own flow and adapter rather than polling the job.

## Well-behaved checklist

- Claim with the default wait (or `wait=true`), and pause on a 204 that came back without having waited (or carried `Retry-After`); treat 5xx (`BUSY`, `READERS_FULL`, `NOMEM`) as "try again later" with backoff. `FULL` (507) means the disk is full.
- Pick `timeout` for the slowest normal case, and touch the task (`POST <location>/touch`) at less than half the timeout for longer work.
- Always report: `done`, or `error` with `details`. A task that is never reported is reissued when its lease runs out, which is the right outcome for a crash but wasteful for a failure you saw.
- Ask for the `meta`/`config` keys you need and nothing else.
- Be idempotent; expect duplicates. Update existing entities by `$ID` with only the fields your adapter owns; create new ones by key.
- Do not poll for work with a tight loop (let the claim wait), and do not poll `GET /lg/job/...` to find tasks; the claim already picks the job.
- Do not rely on the order tasks arrive in, and do not assume one adapter process is the only one with its name.
- Do not post to a job outside what a task gave you unless you mean to; adapters are unscoped and can reach every job.
- Do not read large query answers or dumps slowly from an adapter; the read pins database pages while it lasts (see [OPERATIONS.md](OPERATIONS.md)).
