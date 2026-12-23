#ifndef LG_REQ_H
#define LG_REQ_H

#include <stddef.h>
#include <sys/types.h>

#include "flow.h"
#include "job.h"
#include "lg_ctx.h"
#include "lg.h"
#include "store.h"

/*
 * Request API: the one surface a front end (lgd's HTTP glue) and embedders drive. A request takes a complete jsb document (or none),
 * runs to completion, and leaves its answer as a jsb document the caller pulls with lg_req_read. No callbacks.
 *
 *   LG_OP_JOB_CREATE  body: a creation body (see ingest.h; empty = {}). Answer {"job": "<uuid>"}.
 *                     args: id (optional, else generated), opts. The job starts enabled unless the body's
 *                     config says "enabled": false (then it is staged until a txn sets $enabled); the txn that enables
 *                     it ends the initial input (the boundary, see clone.h).
 *   LG_OP_JOB_POST    body: an ingest body. Answer {"pos": P[, "skipped": n]}: P is the position the write leaves (usable as the next if_pos), n counts records that named a deleted node or edge by $ID and were dropped (ingest.h). args: id, creds, opts.
 *   LG_OP_JOB_CLONE   no body (clone.h). args: id (the source), creds, new_id (optional ID of the copy), clone_query (query
 *                     mode; else the initial input), query/filter/stop/include/exclude/keep_depth (query mode), no_roles,
 *                     clone_enabled. Answer {"job": ...}. roles_jsb/roles_len replace the copied roles (BAD_ARG when invalid);
 *                     keys_jsb/keys_len (query mode) give the copy a different key schema, API form (clone.h).
 *   LG_OP_JOB_DELETE  args: id, creds (access is checked first). Answer {}.
 *   LG_OP_JOB_LIST    args: creds (optional: only jobs the caller may open), enabled (LG_ENABLED_*), `when` filters
 *                     (created/modified since/until: [since, until)). Answer [id, ...] in
 *                     ID order. The job index preselects the candidates (by the filters and the caller's roles); each one that
 *                     remains is still opened to confirm, so a listing costs one open per job it returns.
 *                     With `summary`: the answer is instead [{total[,more,cursor]}, summary, ...], a summary being the job's
 *                     LG_OP_JOB_INFO answer without `keys`, for the newest `limit` (0 or over LG_LIST_SUMMARY_MAX means LG_LIST_SUMMARY_MAX)
 *                     of those ids that come before args.cursor (a job ID, exclusive; all of them without one; BAD_ARG when not
 *                     a job ID), in ID order, each read once in its own read txn (a job that vanishes meanwhile is left out). The
 *                     header's total is how many jobs the listing holds, on every page; `more` says older ones were cut, and
 *                     `cursor` (the first id of the page) asks for them (lg_req_total, lg_req_more and lg_req_cursor mirror them).
 *                     args.meta_keys as for LG_OP_JOB_INFO. One request instead of a status call per job. Without `summary`,
 *                     cursor and meta_keys are BAD_ARG.
 *
 *   LG_OP_JOB_DELTA   no body. args: id, creds (read-only), pos (a txn id; 0/1 = from the start), limit
 *                     (objects, 0 = default), stop (a txn id, inclusive; 0 = none: go no further than that txn, or back to it, see lg_delta),
 *                     Answer: a jsb array, a header {id,pos,size,nodes,edges,enabled,paused,priority (stored values; default false/false/100),
 *                     created,stamp[,more]} followed by the items of lg_delta (delta.h). header.pos is the cursor
 *                     to send next; header.stamp the commit time of txn pos-1 (absent when pos is 1), so a reader knows the time
 *                     of the state it holds. size/nodes/edges describe the job now, not the state at pos.
 *
 *   LG_OP_JOB_DATA    body: chains/nodes/edges only (lg_ingest_data); anything else is BAD_ARG. Answer as LG_OP_JOB_POST. The write path for callers that must not reach meta, config or adapters.
 *   LG_OP_JOB_META_GET / LG_OP_JOB_META_POST       no body / body: {key: value}. The job "meta" object (merged on write).
 *   LG_OP_JOB_SETTINGS_GET / LG_OP_JOB_SETTINGS_POST  the job "config" object: {enabled, priority, paused, roles, <settings>}
 *                     (composed view on read, see ingest.h; validated and merged on write). Writes answer {pos} (as LG_OP_JOB_POST).
 *   LG_OP_JOB_PAUSED_POST  body: exactly {"paused": bool}, else BAD_ARG. The user's pause: a paused job hands out no work, whatever
 *                     enabled says. Answer as LG_OP_JOB_POST.
 *
 *   LG_OP_JOB_INFO    no body. args: id, creds (read-only), meta_keys. Answer {id,created,modified,size,nodes,edges,boundary,pos,
 *                     enabled,paused,priority[,meta],keys} (times ISO 8601 UTC; pos the job's next txn id, as a query's header gives
 *                     it; meta, when meta_keys is set, holds those of the keys the job's meta has).
 *   LG_OP_JOB_GET     args: id, creds. Answer {id,created,modified,size,pos,keys,meta,nodes:[...],edges:[...]} (never the config): the whole graph
 *                     in memory, items in the delta shape ({ID,type,value,<props>}, edges add srcID/tgtID). A reader of
 *                     big graphs should page with LG_OP_JOB_DELTA instead.
 *
 * Failures never produce an answer: lg_req_status gives the lg_err_t and the lg_t keeps the detail. A job the caller may
 * not open and one that does not exist are the same NOT_FOUND "no such job"; a missing task or adapter inside a job the
 * caller can open says "no such task" / "no such adapter". Bad bodies are BAD_ARG. A write that hits the map limit is retried after growing the map.
 *   LG_OP_JOB_DELETE_BULK  no body. args: creds (only jobs the caller may open), `when` filters (at least one),
 *                     limit (0 = no limit), dry_run. Deletes (or with dry_run only lists) the matching jobs. Answer
 *                     {deleted:[ids], count, more}: `more` when matches beyond `limit` remain.
 *
 * Flows and tasks (see flow.h); args.id is the job where it applies:
 *   LG_OP_ADAPTERS_GET  no body. Answer $adapters with progress: {"$updateID", "$last_modified", ADAPTER: {"query": CURRENT,
 *                     "flows": {QUERY: {filter, limit, timeout, enabled, autotask, start, "status": {pos, qlen, tasks, active}}}}, ...}.
 *   LG_OP_ADAPTERS_POST body: {"$updateID"?, ADAPTER: config, ...} (see flow.h). args: if_pos. Answer {"pos": N} as
 *                     LG_OP_JOB_POST. All or nothing; BAD_ARG for a bad body or config, CONFLICT for a stale $updateID.
 *   LG_OP_ADAPTER_GET   no body. args: adapter. Answer {"$updateID", "$last_modified", "query", "flows"} for that adapter (none: NOT_FOUND).
 *   LG_OP_ADAPTER_POST  body: one adapter's config, with "$updateID" (the whole property's) if wanted. args: adapter, if_pos.
 *                     Answer as LG_OP_ADAPTERS_POST.
 *   LG_OP_TASK_LIST    no body. args: cursor (task ID), limit, states (a subset of active, done, error, retry, idle, void; none =
 *                     any; unknown name BAD_ARG), task_adapters, task_queries, task_tids, task_ids, task_data.
 *                     Answer [{[more,cursor]}, task, ...]; `more` says more matching tasks remain and `cursor` is the last task
 *                     listed, to pass back as `cursor` (lg_req_more and lg_req_cursor mirror them).
 *   LG_OP_AUDIT        no body. args: cursor (a report sequence number), limit, state (as LG_OP_TASK_LIST: the task's state after the result),
 *                     task_adapters, task_tids, since_us / until_us (> 0: results written in [since, until)), txn (> 0: the result that logged
 *                     this txn), record (> 0: the result that logged this node, edge or property); see flow_int.h lg_report_list. Answer
 *                     [{[more,cursor]}, report, ...] as LG_OP_TASK_LIST does, `cursor` being the last sequence number listed. BAD_ARG for
 *                     a bad state or a `cursor` that is not a number.
 *   LG_OP_CLAIMS       no body. args: cursor (a claim sequence number), limit, task_adapters, task_tids, claim_instance, since_us / until_us (> 0:
 *                     the task was handed out in [since, until)); see flow_int.h lg_claimlog_list. Answer as LG_OP_AUDIT does. BAD_ARG for a `cursor` that
 *                     is not a number.
 *   LG_OP_CHANGES      no body. args: cursor (a txn id), limit, change_keys, change_actors, change_roles, since_us / until_us (> 0: the txn was stamped in
 *                     [since, until)); see change.h lg_change_list. Answer as LG_OP_AUDIT does, `cursor` being the last txn listed. BAD_ARG for an
 *                     unknown key or a `cursor` that is not a number.
 *   LG_OP_JOB_WRITES   no body. args: id, creds (read-only), pos (first txn; 0 = the beginning), to (end of the txn range, exclusive; 0 = the
 *                     end), limit (records; 0 = LG_WRITES_LIMIT). The job log read entry by entry (delta.h lg_writes): what each txn added, set
 *                     and deleted, in log order, so a deletion is told apart from a record a later txn replaced. Answer [{pos[,more]}, record, ...];
 *                     `pos` is the first txn not yet delivered (pass it back as `pos`), `more` says txns remain before `to`.
 *   LG_OP_PROVENANCE   no body. args: id, creds (read-only), record (the node or edge; 0 is the graph itself, of which only `meta` is traced), paths (NULL-terminated targets, each a property name or the JSON text
 *                     of an array: the property, then object members, last a member name or set entry, see prov.h; NULL = every property of the record),
 *                     stop (as of that txn, inclusive; 0 = now), sample (atoms listed per txn; 0 = LG_PROV_SAMPLE, LG_PROV_ATOMS or more lists them all). Which txns wrote what each target holds: {record, owner ("node"|"edge"|"graph"), [created: {txn, stamp, [report]},] [stop,]
 *                     targets: [{path, exists, [truncated,] [ended,] atoms, txns: [{txn, stamp, atoms, sample: [{path, value | member | empty}, ...],
 *                     [report]}]}]}, one per path in the order given. `ended` is the txn that took a value that is not there away, `truncated` says the history
 *                     read ended before every atom's origin; `report` is the row of the task result that logged the txn (lg_report_of_txns), absent when none
 *                     did. `created` is the txn that made the node or edge (a record that no longer exists, or not yet as of `stop`, still names it); the graph has none.
 *                     BAD_ARG for a path that is not such a name or array (or, for the graph, not under `meta`), NOT_FOUND for no such node or edge, TOO_LARGE for a value of more than
 *                     LG_PROV_ATOMS atoms or more than LG_PROV_TARGETS targets.
 *   LG_OP_TASK_GET     no body. args: task. Answer the task header followed by its records, as a claim answers (missing task: NOT_FOUND).
 *                     With adapter (the adapter's route) the task must be that adapter's (another's is NOT_FOUND), and meta_keys and
 *                     config_keys add those members to the header, as on a claim.
 *   LG_OP_TASK_POST    body: a result body (graph members plus state/details/touch/timeout). args: adapter, task (the adapter's own:
 *                     another adapter's task is NOT_FOUND, as with TASK_DELETE). Answer as LG_OP_JOB_POST (the result's records). The
 *                     keepalive is a post of {"state": ["active"]}: the state stays, and touch (default true) restarts the timeout.
 *                     A task whose state the result's "state" does not allow is BAD_ARG ("current task state 'x' not in allowed: ...").
 *   LG_OP_TASK_TOUCH   body: none, or {"timeout": secs|null}. args: adapter, task (the adapter's own, as TASK_POST). An active
 *                     task's timeout starts over (lg_task_touch); nothing else changes and no audit row is written. Answer
 *                     the task header with its job. A task that is not active is BAD_ARG, as a keepalive post refuses it.
 *   LG_OP_TASK_UPDATE  body: {state, adapter, task, id (selectors), data, limit, cursor, update: {state, touch, timeout, details,
 *                     retry}}. Takes at most `limit` matching tasks after `cursor` (default LG_TASK_LIST_LIMIT) and answers as
 *                     LG_OP_TASK_LIST: each as it was before the update, then (more, cursor) when matches remain. Without `update` it
 *                     only lists (a read). It does not delete (update.state "delete" is BAD_ARG): that is LG_OP_TASK_DELETE_MANY.
 *                     With task_user the update may only be {"state": "retry"} or {"state": "void"}, and active tasks are left out.
 *   LG_OP_TASK_DELETE  args: task (any adapter's). Answer {}.
 *   LG_OP_TASK_DELETE_MANY  no body. args: states, task_adapters, task_queries, task_tids, task_ids, task_data, limit, cursor (selectors and paging as
 *                     LG_OP_TASK_LIST). Deletes at most `limit` matching tasks after `cursor` and answers as LG_OP_TASK_LIST, each as it was.
 *   (LG_OP_WORK, LG_OP_USAGE and LG_OP_ADAPTER_CLAIM are not scoped: creds is LG_E_BAD_ARG.)
 *   LG_OP_JOB_INJECT  no body. args: adapter, query (the flow; default the current one), filter (narrows it). Runs the flow's query
 *                     over the whole graph and pushes every match onto the flow's buffer; answer {chains} matched; NOT_FOUND without a flow.
 *   LG_OP_ADAPTER_CLAIM   no body. args: adapter, timeout_us (0 = the job's flow timeout, else 60 s; LG_TIMEOUT_NONE = never expires),
 *                     claim_queries / claim_ignore / claim_jobs / claim_limit (see lg_args_t). Looks across all the jobs.
 *                     Answer [task, [entity, ...]]; lg_req_job / lg_req_task name the claim, lg_req_location is the task's path, lg_req_priority the job's priority;
 *                     the task header has location, uuid (the job) and priority. args.meta_keys / config_keys add
 *                     "meta" / "config" members to the task object: the listed keys of the job's meta / config settings
 *                     (missing keys omitted; roles never copied). When nothing is
 *                     claimable the answer is empty and lg_req_task is "" (not an error).
 *   LG_OP_WORK        no body. args: adapter (optional). Answer {adapter: {flow query: {"ready": jobs, "active": tasks}}}, or
 *                     with an adapter just its {flow query: {...}}: per flow query, how many enabled jobs have work a claim could
 *                     take now and how many tasks are active (handed out, not finished) in enabled jobs; a query with neither
 *                     is left out (tasks of an adapter with no flow report the query "").
 *   LG_OP_JOB_QUERY   body (optional): {"query": "...", "filter": "...", "limit": N, "start": T, "end": T, "stop": T};
 *                     args.query/filter/limit/pos/end/stop are used for whatever the body leaves out. Runs an LGQL query
 *                     (lgql.h) against the job (read-only) and streams the whole answer, read with lg_req_read: a sequence
 *                     of documents, one per record (as export), which the front end frames as one JSON array, a record per
 *                     line. The records: a header {pos[,meta]}; the chains, each an array holding one entity per kept
 *                     (non-"@") element, in chain order, in the delta shape ({ID,type,value,<props>}, edges add
 *                     srcID/tgtID); in streaming mode a checkpoint {pos} after each txn read; and a trailer
 *                     {"end":{"chains":N[,"more":true][,"error":CODE,"message":"..."]}}. `limit` (0 = none) stops an adhoc
 *                     answer after that many chains, and a streaming one at the first checkpoint at or past it; the trailer
 *                     then says more. A failure before the first piece is handed out is the request's error (PARSE with the
 *                     byte offset on the lg_t, LIMIT for query limits and the budget, BAD_ARG for a missing query); after
 *                     it, the trailer names it and the answer still ends whole. The work budget (LG_QUERY_BUDGET) and the
 *                     deadline (LG_QUERY_DEADLINE_MS, a slow reader's waits not counted) cover the whole answer, and
 *                     lg_query_max_time bounds how long it stays open, waits included: checked as each piece is made (an
 *                     error trailer), and by the server while it writes one (lg_req_time_left; the connection is cut). The
 *                     job's read txn is held until the trailer or lg_req_free.
 *                     The query may begin with a gate on the job's meta, `meta(tests)` or `meta(tests):chain`:
 *                     the chain runs only if the tests hold (else the answer has no chains), and the header gains
 *                     "meta": the meta with its $updateID and $last_modified (see lg_job_meta_view), as of `stop` when given.
 *                     `@meta(tests):chain` gates without returning the meta. A gate alone is fine. Not in streaming mode (BAD_ARG).
 *                     Adhoc mode: as of txn args.stop (inclusive; 0 = the latest state). Streaming mode (args.stream): the
 *                     txns from args.pos (0 or 1 = from the beginning) up to args.end (exclusive; 0 = the next txn to come)
 *                     one at a time, as a flow reads them: each one's matches that it made new or changed (whole-match
 *                     novelty), rendered as of its end; a reader resumes from the last checkpoint. args.stop with stream,
 *                     args.end without it, or an end below the start are BAD_ARG.
 *                     lg_req_pos is the header's pos: the first txn an adhoc answer does not reflect (the job's next txn
 *                     id, or stop+1 when as of an older txn stop), to hand back as args.if_pos on a write to apply it only
 *                     if the job has not moved since (see lg_args_t); or where a stream's window ends.
 *
 *   LG_OP_JOB_DUMP  no body. args: id, creds (read-only). Answer: the log-faithful dump document (core/dump.h), streamed:
 *                     the first piece is ready when the request returns (so an early failure is a clean error status), the rest is
 *                     produced as lg_req_read drains it, holding one read txn on the job until the request is freed. lg_req_read
 *                     returns -1 if it fails midway. Do not touch the same job file from this process meanwhile.
 *   LG_OP_JOB_EXPORT no body. args: id, creds (read-only), query or queries (required), filter, stop (as of that txn, inclusive; 0 = latest),
 *                     include / exclude (property names), keep_depth, endpoints. Answer: the selective export (export.h), a sequence of jsb
 *                     documents, one per record (a front end frames them, lgd as one JSON array), streamed like the dump: the query
 *                     runs under the work budget before the request returns (so a bad query or an over-budget one is a clean
 *                     error status), the records are produced
 *                     as lg_req_read drains them under one read txn. Not restorable (restore answers VERSION). lg_req_read
 *                     returns -1 if it fails midway.
 *   LG_OP_JOB_IMPORT  body: an lg-export, one jsb array of its records (import.h). args: id (an EXISTING job), creds
 *                     (write access, like a post). The entities are written as ordinary client writes (new ids, merge by the
 *                     normal rules, derive recomputes), then flows are scanned. Answer {"nodes": N, "edges": M} (records applied).
 *                     All-or-nothing in one write transaction. BAD_ARG: empty, malformed or truncated array (no end trailer);
 *                     RESERVED_KEY: a '$' property other than $depth, $cost; SCHEMA (422): the header's keys differ from
 *                     the job's; VERSION (422): not an lg-export of LG_EXPORT_VERSION (an lg-dump included); NOT_FOUND for a missing or
 *                     denied job; LIMIT/TOO_LARGE/FULL when the write does not fit.
 *   LG_OP_JOB_RESTORE  body: a dump document. args: id (the NEW job's id; none: generated), opts, restamp (created and
 *                     modified become now; default keeps the dumped times). Answer {"job": ...}. EXISTS if the id is taken;
 *                     BAD_ARG for a malformed document; DIVERGED if the log does not replay to the recorded ids; VERSION for an
 *                     any dump version but the current one. Failure leaves no job.
 *   LG_OP_USAGE       no body. args: adapter (optional: only that adapter's counters), hourly (0: per-minute buckets for the
 *                     last hour; 1: per-hour buckets for the last day), since_us (> 0: drop buckets that ended before it), root_pid
 *                     (the process whose tree is measured; 0 = this process). Not scoped to a user. Answer {time, storage:{jobs,
 *                     enabled, bytes, free_bytes, total_bytes}, host:{load, mem_total, mem_available}, process:{processes, rss_bytes,
 *                     cpu_us}, adapters:{name:{claims, completions}}, series:{window, step_seconds, start, buckets, dropped,
 *                     adapters:{name:{claims:[...], completions:[...]}}}}. storage comes from running totals kept in the job index
 *                     (O(1)); the counters are per adapter, bucketed by lg_now, kept in the job index and cover claims and
 *                     tasks entering done or error. A figure the platform cannot give is null; without a usable index the storage
 *                     figures are summed from the jobs and the counters are empty.
 *   LG_OP_JOBS_QUERY  body (optional): {"query": "...", "filter": "...", "limit": N}; args.query/filter/limit fill in what the body
 *                     leaves out. Runs one adhoc LGQL query (as LG_OP_JOB_QUERY, at each job's latest state) over every job
 *                     LG_OP_JOB_LIST would list for the same args (creds, enabled, `when` filters), in ID order, after args.cursor (a
 *                     job ID, exclusive; BAD_ARG when not one). Answer: an array whose first element is a header {jobs[,more][,cursor]}
 *                     (jobs: how many jobs this page searched; lg_req_more and lg_req_cursor mirror the rest), then for each searched
 *                     job with a match an object {job, pos[, more]} (pos as a query's header gives it) followed by that job's chains
 *                     as LG_OP_JOB_QUERY renders them. Jobs without a match are left out. With a gate (meta(), see LG_OP_JOB_QUERY) a job
 *                     whose gate holds is a match: its marker gains "meta" (unless the gate is "@meta") even with no chain, and
 *                     a gate alone counts one toward `limit` per job that holds. `limit` (0 = LG_QUERY_LIMIT) caps the
 *                     chains of the whole answer, and one request runs under one work budget and deadline. A page ends before a job
 *                     that would not fit in what is left of the limit, or when the budget or deadline runs out after at least one
 *                     job was searched: `more` is set and `cursor` names the last job searched, to pass back to continue (when the
 *                     candidates just ran out of room the next page may be empty). The first job of a page is never held back: if
 *                     its matches exceed `limit` they are cut and its marker says `more` (page that job alone with LG_OP_JOB_QUERY).
 *                     A job that vanishes or stops being openable meanwhile is skipped; any other failure (a query that does not
 *                     parse, one that alone exceeds the budget) fails the request. No `all`, stream or stop modes.
 * `adapters` members in creation and post bodies configure flows; tasks are created after every write.
 */
#define LG_JOB_PATH_FMT "/lg/job/%s" /* a job's URL path: the Location of a created job */

typedef enum {
	LG_OP_JOB_CREATE, LG_OP_JOB_POST, LG_OP_JOB_CLONE, LG_OP_JOB_DELETE, LG_OP_JOB_LIST,
	LG_OP_JOB_DELTA, LG_OP_JOB_INFO, LG_OP_JOB_GET,
	LG_OP_JOB_DELETE_BULK, LG_OP_JOB_QUERY,
	LG_OP_ADAPTERS_GET, LG_OP_TASK_LIST, LG_OP_TASK_GET, LG_OP_TASK_POST, LG_OP_TASK_TOUCH, LG_OP_TASK_UPDATE, LG_OP_TASK_DELETE, LG_OP_TASK_DELETE_MANY,
	LG_OP_JOB_INJECT, LG_OP_ADAPTER_CLAIM, LG_OP_WORK,
	LG_OP_ADAPTERS_POST, LG_OP_ADAPTER_GET, LG_OP_ADAPTER_POST,
	LG_OP_JOB_DATA, LG_OP_JOB_META_GET, LG_OP_JOB_META_POST, LG_OP_JOB_SETTINGS_GET, LG_OP_JOB_SETTINGS_POST,
	LG_OP_JOB_DUMP, LG_OP_JOB_RESTORE, LG_OP_USAGE, LG_OP_JOB_EXPORT, LG_OP_JOB_IMPORT, LG_OP_JOBS_QUERY,
	LG_OP_AUDIT, LG_OP_JOB_WRITES, LG_OP_CLAIMS, LG_OP_PROVENANCE, LG_OP_JOB_PAUSED_POST, LG_OP_CHANGES,
} lg_op_t;

#define LG_LIST_SUMMARY_MAX 1000 /* LG_OP_JOB_LIST summary: most jobs in one answer */

#define LG_QUERY_LIMIT  1000 /* default chains per cross-job query page */
#define LG_QUERY_BUDGET 100000000 /* entities one query may examine */
#define LG_QUERY_DEADLINE_MS 300000 /* wall-clock milliseconds one query may run, not counting time spent waiting for a slow reader */
#define LG_QUERY_MAX_TIME_MS 3600000 /* wall-clock milliseconds one query answer may stay open, a slow reader's waits included */

typedef struct {
	const char *id;
	const char *new_id;
	const lg_creds_t *creds;
	const lg_graph_opts_t *opts;
	uint64_t pos;
	size_t limit;
	int enabled; /* LG_OP_JOB_LIST, LG_OP_JOBS_QUERY filter */
	int summary; /* LG_OP_JOB_LIST: answer with per-job summaries (see above) */
	unsigned when_mask; /* LG_WHEN_*: which of `when` are set (LG_OP_JOB_DELETE_BULK, LG_OP_JOB_LIST, LG_OP_JOBS_QUERY); times are microseconds since the epoch */
	int64_t when[4];
	int dry_run;
	int restamp; /* LG_OP_JOB_RESTORE: created and modified become now */
	int sync; /* flush each written job to disk before answering (X-lg-sync), whatever the job's sync mode */
	const char *adapter, *task, *cursor, *query, *filter; /* query: LG_OP_JOB_INJECT: the flow to inject into (default the current one), filter: what narrows it */
	const char *const *task_adapters, *const *task_tids, *const *task_ids, *const *states; /* LG_OP_TASK_LIST, LG_OP_AUDIT (not task_ids): NULL-terminated selectors (adapter names, task IDs, node/edge IDs as decimal strings, state names); NULL = any */
	const char *const *task_queries; /* LG_OP_TASK_LIST, LG_OP_TASK_DELETE_MANY: NULL-terminated flow queries the tasks were made from; NULL = any */
	int task_data; /* LG_OP_TASK_LIST: 0 records for an id selection only, 1 always, 2 never (LG_TASK_DATA_*) */
	int task_user; /* LG_OP_TASK_UPDATE: the user's route, which only moves tasks to retry or void and never takes an active one */
	int64_t timeout_us;
	const char *const *claim_queries, *const *claim_ignore, *const *claim_jobs; /* LG_OP_ADAPTER_CLAIM: NULL-terminated; only these flow queries / not these task IDs / only these jobs, in this order (no index) */
	uint32_t claim_limit; /* LG_OP_ADAPTER_CLAIM: records for a task built from a flow, instead of the flow's limit; 0 = the flow's;
	                         at most LG_FLOW_LIMIT_MAX (more is LG_E_BAD_ARG) */
	const char *claim_instance; /* LG_OP_ADAPTER_CLAIM: NULL, or a string naming the adapter process (1 to LG_INSTANCE_MAX bytes of text, else BAD_ARG), logged with the claim; LG_OP_CLAIMS: select the claims that gave it */
	int stream; /* LG_OP_JOB_QUERY: streaming mode (see above); pos is the first txn to read, 0 = from the beginning */
	const char *const *meta_keys, *const *config_keys; /* LG_OP_ADAPTER_CLAIM: NULL-terminated keys to copy into the task;
	                                                      meta_keys also LG_OP_JOB_INFO, LG_OP_JOB_LIST */
	int hourly; /* LG_OP_USAGE: hour buckets */
	int64_t since_us; /* LG_OP_USAGE: microseconds since the epoch; LG_OP_AUDIT: lower bound (0 = none) */
	int64_t until_us; /* LG_OP_AUDIT: exclusive upper bound, microseconds since the epoch (0 = none) */
	uint64_t to; /* LG_OP_JOB_WRITES: the end of the txn range, exclusive (0 = the end of the log) */
	uint64_t txn, record; /* LG_OP_AUDIT: the txn / the node, edge or property id whose result is wanted (0 = any); LG_OP_PROVENANCE: record is the node or edge */
	const char *const *paths; /* LG_OP_PROVENANCE: NULL-terminated targets, each JSON text of a path array (the property, then object members, last a member or set entry) or else a property name; NULL = every property of the record */
	pid_t root_pid; /* LG_OP_USAGE: root of the process tree to measure */
	const char *const *include, *const *exclude; /* LG_OP_JOB_EXPORT: NULL-terminated property names; NULL = not given */
	int keep_depth, endpoints; /* LG_OP_JOB_EXPORT / CLONE: keep $depth on nodes; add the endpoints of kept edges to the selection */
	const char *const *queries; /* LG_OP_JOB_EXPORT / CLONE (query mode): NULL-terminated queries, unioned; when NULL, `query` is the only one */
	const uint8_t *keys_jsb; size_t keys_len; /* LG_OP_JOB_CLONE, query mode: the copy's key schema as a jsb object (no document end), same field names as the source's */
	const uint8_t *roles_jsb; size_t roles_len; /* LG_OP_JOB_CLONE: replacement roles {user: [role, ...]} as a jsb object (no document end); replaces the copied roles */
	int clone_query, no_roles, clone_enabled; /* LG_OP_JOB_CLONE: query mode (else initial), leave the roles out, start enabled (query, filter, stop, include, exclude, keep_depth select in query mode) */
	const char *const *change_keys, *const *change_actors, *const *change_roles; /* LG_OP_CHANGES: NULL-terminated setting names (roles, enabled, priority, paused, config, adapters; another is BAD_ARG), actors and roles the write was made under; NULL = any */
	const char *actor, *reason; /* the writes that may change settings (LG_OP_JOB_CREATE, _POST, _CLONE, _SETTINGS_POST, _PAUSED_POST, LG_OP_ADAPTERS_POST, LG_OP_ADAPTER_POST): NULL, or who the write says made it and why, 1 to LG_CHANGE_ACTOR_MAX / LG_CHANGE_REASON_MAX bytes of text without control characters (else BAD_ARG), kept in the change row of each txn that changes a setting (change.h); a scoped user is the actor, and actor is used only without one. */
	uint64_t if_pos; /* the writes to a job's data, meta or config (LG_OP_JOB_POST, _DATA, _META_POST, _SETTINGS_POST): apply only if no txn has committed since this position (lg_graph_txn_next_id as a read gave it); else LG_E_CONFLICT. 0 = unconditional */
	size_t sample; /* LG_OP_PROVENANCE: atoms listed for each contributing txn; 0 = LG_PROV_SAMPLE, LG_PROV_ATOMS or more lists them all */
	uint64_t end, stop; /* LG_OP_PROVENANCE, LG_OP_JOB_DELTA, LG_OP_JOB_QUERY (and LG_OP_JOB_EXPORT's as-of txn): `end` ends a stream's window (a txn id, exclusive); `stop` runs an adhoc query as of a txn (inclusive), or bounds a LG_OP_JOB_DELTA there */
} lg_args_t;

typedef struct lg_req lg_req_t;

// NULL only when out of memory; otherwise always an object, even for a failed request
lg_req_t *lg_req(lg_t *lg, lg_op_t op, const lg_args_t *args, const void *jsb, size_t len);
/* Long polling (store.h, "waiting for work"): a handle for LG_OP_JOB_DELTA (args id, creds, opts, pos) or LG_OP_ADAPTER_CLAIM
 * (creds, opts, adapter, claim_queries, claim_ignore, claim_jobs, claim_limit) that says when running the request is
 * worth it. Any other op is LG_E_BAD_ARG. Close the handle before lg_req; args and what they point to must outlive it. */
lg_err_t lg_req_wait(lg_t *lg, lg_op_t op, const lg_args_t *args, lg_wait_t **out);
lg_err_t lg_req_status(const lg_req_t *req);
// job create/clone/restore: the new job's ID; claim: the claimed task's job; "" otherwise
const char *lg_req_job(const lg_req_t *req);
// claim: the claimed task's ID; "" for none (nothing claimable is not an error) and for other requests
const char *lg_req_task(const lg_req_t *req);
// the path of lg_req_job (LG_JOB_PATH_FMT), or for a claim of the claimed task (lg_task_path); "" otherwise
const char *lg_req_location(const lg_req_t *req);
// claim: the claimed job's priority; -1 for no claim or another request
int lg_req_priority(const lg_req_t *req);
// task list, cross-job query: more remain beyond the page
int lg_req_more(const lg_req_t *req);
// delta or claim: 1 when the answer carries nothing new (no txns, no task); what a long poll that timed out answers
int lg_req_idle(const lg_req_t *req);
// job list with summary: how many jobs the caller sees (the answer holds the last LG_LIST_SUMMARY_MAX at most)
size_t lg_req_total(const lg_req_t *req);
// query, delta: the header's pos (see the op)
uint64_t lg_req_pos(const lg_req_t *req);
// single-job query: the milliseconds left before --query-max-time ends it (0 once it has run out), for the server to bound
// the writing of each piece by, since the answer can only check it between pieces; -1 for other requests (no bound)
int64_t lg_req_time_left(const lg_req_t *req);
// a list's or the cross-job query's page cursor to hand back as args.cursor; "" unless more
const char *lg_req_cursor(const lg_req_t *req);
// the whole answer as a NUL-terminated JSON string from the context's allocator (lg_mem_free), for small answers: it is
// held in memory (use lg_req_read for a big one) and holds one document (not export: a sequence of records). *len (optional) is its
// length. NULL for a failed request or on out of memory
char *lg_req_json(lg_req_t *req, size_t *len);
// copies up to len bytes of the jsb answer; 0 at the end (and for a failed request); -1 when a streamed answer fails midway
ssize_t lg_req_read(lg_req_t *req, void *buf, size_t len);
void lg_req_free(lg_req_t *req);

#endif
