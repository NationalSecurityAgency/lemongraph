# Quickstart

> If you only read this: `build/lgd` starts a server; `POST /lg/manage/job` creates a job; an adapter claims work with `POST /lg/adapter/NAME`, posts what it found, and finishes. Everything below is that loop with `curl`. When you want more, [ADAPTERS.md](ADAPTERS.md) covers writing an adapter and [LGQL.md](LGQL.md) the query language.

This walks the loop lg exists for, with `curl`: a job is created and enabled, an adapter claims work, posts results that create new data, and that data creates more work. Every command below was run against a real `build/lgd`, and the test suite replays them to keep it so; the output is pasted from that run (IDs and timestamps differ on yours; `...` marks output cut short here).

## Start a server

```sh
make build/lgd
build/lgd &
export LG=http://127.0.0.1:8000
```

With no options `lgd` serves on `127.0.0.1:8000` and keeps its jobs, one file each, in `./lg-data`. That default directory is created if missing (mode 0770 narrowed by the umask); a directory you name with `--dir` must already exist. Use `--dir` and `--listen` to change either. The server has no authentication; see [SECURITY.md](SECURITY.md) before it goes anywhere but localhost.

## 1. Create a job

A job is a graph plus a set of *flows*. A flow pairs an adapter name with an [LGQL](LGQL.md) query: every match of the query becomes a record in a task for that adapter (a task holds up to the flow's `limit` records). A job starts enabled; create it with `"config": {"enabled": false}` to stage it instead, and adapters get nothing from it until it is enabled. Everything up to and including the transaction that enables it is the job's *initial input*, fixed as its `boundary`; a clone copies exactly that. Setting `$depth` to 0 on the nodes to start from is how a caller marks them as sources.

```sh
curl -si -X POST $LG/lg/manage/job -H 'content-type: application/json' -d '{
  "nodes": [{"type": "domain", "value": "example.com", "$depth": 0}],
  "adapters": {"resolver": {"query": "n(type='"'"'domain'"'"')"}},
  "meta": {"name": "demo", "resolver": {"max_answers": 3}},
  "config": {"enabled": true, "priority": 150}
}'
```

```
HTTP/1.1 201 Created
Location: /lg/job/01a2525c-4efe-7585-880d-493f16d2cec6
X-LG-Job: 01a2525c-4efe-7585-880d-493f16d2cec6
Cache-Control: no-store

{"job":"01a2525c-4efe-7585-880d-493f16d2cec6"}
```

```sh
export JOB=01a2525c-4efe-7585-880d-493f16d2cec6   # use the id you got
```

Two things to notice:

- In LGQL a node's `type` and `value` are its key fields, addressed by those names under the default schema (a job with a custom schema uses its own field names).
- `meta` is free-form job data. `config` is for the middleware: `enabled`, `priority` (0-255, default 100) and `roles` have meaning to lgd; anything else you put there is yours.

## 2. See what work exists

```sh
curl -s $LG/lg/adapter
curl -s $LG/lg/job/$JOB/tasks
```

```
{"resolver":{"n(type='domain')":{"ready":1,"active":0}}}
[{}]
```

`GET /lg/adapter` is the backlog, for sizing adapter farms: for each adapter and flow query, `ready` is the number of running jobs (enabled and not paused) with work a claim could take now, and `active` the number of tasks out with adapters (a leased task counts as `ready` again only once its timeout passes). A flow whose query has not yet been read through the whole graph counts. A task list always starts with a header element (empty here; it carries `more` and `cursor` when the list is paged), and there are no tasks after it yet: a task is made when an adapter claims, from the next matches of the flow's query. Nothing polls the graph, and an adapter that is waiting for a claim is answered the moment work appears instead of on its next poll.

## 3. Claim a task as the adapter

To *claim* a task is to ask lgd for one: it hands out a waiting task, marks it active and starts its lease (`timeout` seconds to report or renew). A claim that finds nothing is held for up to 5 seconds (long polling; see [ADAPTERS.md](ADAPTERS.md#claim)) in case work arrives, so the examples below that expect an empty answer add `wait=0` to get it at once.

```sh
curl -si -X POST "$LG/lg/adapter/resolver?meta=resolver&timeout=60"
```

```
HTTP/1.1 200 OK
Location: /lg/adapter/resolver/01a2525c-4efe-7585-880d-493f16d2cec6/01a2525c-4f0f-7453-8ece-adc773be1701
X-LG-Priority: 150
Cache-Control: no-store

[{"task":"01a2525c-4f0f-7453-8ece-adc773be1701","adapter":"resolver","query":"n(type='domain')","adapters_rev":1,"state":"active","retries":0,"timestamp":1796678110.991777,"claimed":1796678110.991777,"timeout":60.000000,"details":null,"length":1,"job":"01a2525c-4efe-7585-880d-493f16d2cec6","priority":150,"meta":{"$updateID":1,"resolver":{"max_answers":3}}},[{"$ID":5,"type":"domain","value":"example.com","$depth":0,"$updateID":1,"$last_modified":"2026-12-07T21:15:10.975099Z"}]]
```

The answer is a JSON array: the task header, then the records (here a list of one chain holding one node; `$updateID` is the entity's version, used for conditional writes). `meta=resolver` asked for the job's `meta.resolver` key and nothing else; the server never sends a whole `meta` or `config`. The claim gave the task a timeout of 60 seconds. With no work, the answer is `204 No Content`.

Touch the task to renew its lease while you work (without it, a task that outlasts its lease is handed out again):

```sh
curl -s -X POST $LG/lg/adapter/resolver/$JOB/01a2525c-4f0f-7453-8ece-adc773be1701/touch
```

## 4. Post results

A result is ordinary graph data (`chains`, `nodes`, `edges`) plus an optional `state` (default `done`). Chains are lists of alternating node, edge, node; `{"$ID": 5}` refers to the node that already exists.

```sh
curl -s -X POST $LG/lg/adapter/resolver/$JOB/01a2525c-4f0f-7453-8ece-adc773be1701 -H 'content-type: application/json' -d '{
  "chains": [
    [{"$ID": 5}, {"type": "resolves_to"}, {"type": "ip", "value": "192.0.2.10"}],
    [{"$ID": 5}, {"type": "mx"},          {"type": "domain", "value": "mail.example.com"}]
  ]
}'
curl -s $LG/lg/job/$JOB/tasks
```

```
{"pos":3}
[{},{"task":"01a2525c-4f0f-7453-8ece-adc773be1701","adapter":"resolver","query":"n(type='domain')","adapters_rev":1,"state":"done","retries":0,"timestamp":1796678111.019551,"claimed":1796678110.991777,"timeout":60.000000,"details":null,"length":1}]
```

The new `mail.example.com` node matches the flow's query. It waits in the graph until the next claim reads it into a task. That is the loop: results become data, data becomes tasks. A second claim returns it:

```sh
curl -s -X POST "$LG/lg/adapter/resolver?meta=resolver"
```

```
[{"task":"01a2525c-4f34-73c9-9882-cb3c498365a5",...},[{"$ID":9,"type":"domain","value":"mail.example.com",...}]]
```

Posting `{}` finishes it without adding anything (a write answers with `pos`, the next transaction id, which does not move when nothing changed), and a further claim finds nothing:

```sh
curl -s -X POST $LG/lg/adapter/resolver/$JOB/01a2525c-4f34-73c9-9882-cb3c498365a5 -H 'content-type: application/json' -d '{}'
curl -si -X POST "$LG/lg/adapter/resolver?wait=0" | head -1
```

```
{"pos":3}
HTTP/1.1 204 No Content
```

The job has converged: no flow has work left.

## 5. Failure

An adapter reports failure by posting a state, with a reason. To have a task to fail, this step first hands one to the `resolver` adapter by hand (inject). The route runs the adapter's flow query over the whole graph, narrowed by `filter` (here to the match that starts at node 9), pushes the matches onto the flow's buffer, and answers `{"chains": n}`, the number pushed. The next claim packs the buffered records into one task. Without a filter it pushes every match. Why and how to do this on purpose is in [Injecting work explicitly](ADAPTERS.md#injecting-work-explicitly).

```sh
curl -s -X POST $LG/lg/manage/job/$JOB/adapters/resolver/inject -H 'content-type: application/json' -d '{"filter":"1($ID=9)"}'
curl -s -X POST "$LG/lg/adapter/resolver?wait=0"
```

```
{"chains":1}
[{"task":"01a2525c-4f58-7446-ad6c-9b563ce0e91b","adapter":"resolver","query":"n(type='domain')","adapters_rev":1,"state":"active","retries":0,"timestamp":1796678111.064220,"claimed":1796678111.064220,"timeout":60.000000,"details":null,"length":1,"job":"01a2525c-4efe-7585-880d-493f16d2cec6","priority":150},[{"$ID":9,"type":"domain","value":"mail.example.com","$updateID":2,"$last_modified":"2026-12-07T21:15:11.019610Z"}]]
```

```sh
curl -s -X POST $LG/lg/adapter/resolver/$JOB/01a2525c-4f58-7446-ad6c-9b563ce0e91b -H 'content-type: application/json' \
  -d '{"state":"error","details":"upstream timed out"}'
curl -s $LG/lg/job/$JOB/tasks/01a2525c-4f58-7446-ad6c-9b563ce0e91b
```

```
{"pos":3}
[{"task":"01a2525c-4f58-7446-ad6c-9b563ce0e91b","adapter":"resolver","query":"n(type='domain')","adapters_rev":1,"state":"error","retries":0,"timestamp":1796678111.085356,"claimed":1796678111.064220,"timeout":60.000000,"details":"upstream timed out","length":1,"job":"01a2525c-4efe-7585-880d-493f16d2cec6","priority":150},[{"$ID":9,...}]]
```

The task stays visible in state `error` with its `details`, and `POST /lg/job/$JOB/tasks` can send it round again; see [Giving up on a task](ADAPTERS.md#giving-up-on-a-task).

## 6. Watch the graph change

```sh
curl -s "$LG/lg/job/$JOB/delta?pos=0"
```

```
[{"job":"01a2525c-4efe-7585-880d-493f16d2cec6","pos":3,"size":155648,"nodes":3,"edges":2,"enabled":true,"paused":false,"priority":150,"created":"2026-12-07T21:15:10.974698Z","stamp":"2026-12-07T21:15:11.019610Z"},[0,{"meta":{...,"name":"demo","resolver":{"max_answers":3}},"remove":[]}],[1,{"$ID":5,"type":"domain","value":"example.com",...}],[1,{"$ID":7,"type":"ip","value":"192.0.2.10",...}],[1,{"$ID":9,"type":"domain","value":"mail.example.com",...}],[2,{"$ID":8,"type":"resolves_to","value":null,"$srcID":5,"$tgtID":7,...}],[2,{"$ID":10,"type":"mx","value":null,"$srcID":5,"$tgtID":9,...}]]
```

(Properties are abbreviated with `...`.) The first element is a header carrying the cursor `pos`, a transaction id: the next one to come, here 3 because the job has had two (its creation and the posted result). Next comes the change to the job's `meta` (`[0, {"meta": ..., "remove": [...]}]`; a first read gets all of it). Each later element is `[flags, entity]` with flag 1 for a node, 2 for an edge and 4 for deleted. Poll again with `?pos=<the pos you were given>` to receive only what changed; a poll with nothing new returns just the header. Details are in [API.md](API.md).

## 7. Query

```sh
curl -s -G $LG/lg/job/$JOB/query --data-urlencode "query=n(type='domain')->e()->n(type='ip')"
```

```
[
{"pos":3},
[{"$ID":5,"type":"domain","value":"example.com",...},{"$ID":8,"type":"resolves_to","value":null,"$srcID":5,"$tgtID":7,...},{"$ID":7,"type":"ip","value":"192.0.2.10",...}],
{"end":{"chains":1}}
]
```

The answer is streamed one record per line. The first is a header: `pos` says which state the answer reflects (the next transaction id). Each array after it is a match, a chain of entities. The last record is the trailer: how many chains there were, and `more` when `limit` cut the answer off. See [LGQL.md](LGQL.md) for the language and [its Answers section](LGQL.md#answers) for reading an answer as it arrives.

## 8. Priority, disabling, dump

```sh
curl -s -X POST $LG/lg/manage/job/$JOB/config -H 'content-type: application/json' -d '{"enabled": false}'
curl -si -X POST "$LG/lg/adapter/resolver?wait=0" | head -1     # 204: disabled jobs are never claimed
curl -s -X POST $LG/lg/manage/job/$JOB/config -H 'content-type: application/json' -d '{"enabled": true}'
```

Claims serve the highest `priority` that has claimable work, and jobs at one level take turns. `enabled` must be a boolean and `priority` an integer 0-255; anything else is a 400.

Dump writes the whole job, log order and all, as one JSON document. Restore creates a job from it under the id you name:

```sh
curl -s $LG/lg/manage/job/$JOB/dump > job.json
curl -s -X PUT $LG/lg/manage/job/01a1f5b5-0000-7000-8000-000000000001/restore --data-binary @job.json
```

```
{"job":"01a1f5b5-0000-7000-8000-000000000001"}
```

## Where next

- Writing an adapter: [ADAPTERS.md](ADAPTERS.md)
- Putting lgd behind your own service: [DEPLOYING.md](DEPLOYING.md)
- Every route and parameter: [API.md](API.md)
- Moving from lemongraph (the Python lg-lite): [MIGRATING.md](MIGRATING.md)
