#ifndef LG_FLOW_INT_H
#define LG_FLOW_INT_H

/* Not installed: the flow and task state's dump and restore, for the job dump and import (dump.c, flow.c, task.c, audit.c), plus the walks the store builds on. */

#include "flow.h"
#include "graph_int.h"

/* Catch-up as a write closes transaction id: the caught-up flows that find no match in it move past it (flow.c). */
lg_err_t lg_flows_ffwd(lg_graph_txn_t txn, lg_txnid_t id);

/* Completions made by a write, per adapter: a task entering done or error from another state. Optional (NULL = not
 * wanted); more than LG_TALLY_MAX adapters in one write are not counted. The caller zeroes it before each attempt. */
#define LG_TALLY_MAX 8
typedef struct { struct { char adapter[LG_ADAPTER_NAME_MAX + 1]; uint32_t n; } v[LG_TALLY_MAX]; size_t n; } lg_tally_t;
/* An adapter's result for its task tid: adapter (NULL: any) must be the task's, else LG_E_NOT_FOUND. skipped (optional): how
 * many records of the result were dropped for naming a deleted node or edge by $ID (see ingest.h) */
lg_err_t lg_task_post_tally(lg_graph_txn_t txn, const char *tid, const char *adapter, const void *body, size_t len, int64_t now,
                            lg_tally_t *tally, size_t *skipped, char *why, size_t whyn);
/* Whether a bulk update body carries `update`, so applying it needs a write transaction (a malformed body: 0, and the call refuses it). */
int lg_task_update_wanted(const void *body, size_t len);
/* The bulk update: body {state, adapter, task, id (selectors), data, limit, cursor, update: {state, touch, timeout, details, retry}}.
 * At most `limit` (0 or absent: LG_TASK_LIST_LIMIT) matching tasks after the task ID `cursor`, in ID order, are each written to out
 * (when not NULL) as lg_task_list does, as they were before the update, then updated; without `update` nothing is written, so a read
 * txn will do. *count: the tasks taken; *more (optional): another match follows; last (optional, LG_TASK_ID_LEN + 1): the last
 * one's ID, the cursor to continue after. A bulk update does not delete: update.state "delete" is LG_E_BAD_ARG. With `user` (a job's
 * user rather than its operator) the update may only be {"state": "retry"} or {"state": "void"} (else LG_E_BAD_ARG), and it never
 * takes an active task, which is an adapter's. */
lg_err_t lg_task_update_tally(lg_graph_txn_t txn, const void *body, size_t len, int user, int64_t now, size_t *count, lg_tally_t *tally,
                              lg_jbuf_t *out, int *more, char *last);
/* Native finish: moves an active or idle task to `to` (any state), sets its details to that string when not NULL
 * and touches it. A task in any other state is refused (LG_E_BAD_ARG, nothing written). Graph results are written with the graph
 * API in the same txn (store.h lg_store_finish does both atomically in a write handle). LG_E_NOT_FOUND: no such task. */
lg_err_t lg_task_finish(lg_graph_txn_t txn, const char *tid, lg_task_state_t to, const char *details, int64_t now, lg_tally_t *tally);
/* A claim whose answer never reached the adapter, taken back: an active task goes back to retry. It is no result, so unlike
 * lg_task_finish it writes no audit row; the claim log keeps the claim's row (docs/AUDIT.md). LG_E_BAD_ARG for a task in
 * any other state, LG_E_NOT_FOUND for none. */
lg_err_t lg_task_release(lg_graph_txn_t txn, const char *tid, int64_t now, lg_tally_t *tally);

/* Dump / restore of the flow and task state (read txn / the job's write txn; see dump.h). Elements are complete jsb arrays
 * ["f", name, {query,filter,limit,timeout_ms,enabled,autotask,current,pos,start,rev}] (one per flow, in creation order), ["q", name,
 * query, [ID, ...], pos] (one buffered record of that flow, and the position it is rendered as of) and
 * ["k", {task,adapter,query,state,retries,timeout_ms,updated,claimed,adapters_rev,details,ids,pos}] (pos: each record's), appended back to back. lg_task_dump and
 * lg_queue_dump emit at most `limit` elements after `after` (NULL / empty = from the start), report the last key they
 * wrote and whether more remain. Restore takes the inner value, validates it (LG_E_BAD_ARG: bad member, a duplicate flow or second current one, a bad
 * query, a buffered record of an unknown flow, a flow pos or start outside [1, the txn count + 1], a rev past the txn count, a log ID outside [1, end), a record position outside [1, the txn count + 1]) and stores it as is: no stream is read, nothing
 * is renumbered; buffered records take the next sequence, so they must arrive in order, after their flow. */
#define LG_AID_MAX 5 /* the longest encoding of an adapter id */
#define LG_QUEUE_KEY_MAX (LG_AID_MAX + 9 + 9) /* adapter id, fid and sequence, varints (vint.h) */
lg_err_t lg_flow_dump(lg_graph_txn_t txn, lg_jbuf_t *out, size_t *count);
lg_err_t lg_queue_dump(lg_graph_txn_t txn, const uint8_t *after, size_t alen, size_t limit, lg_jbuf_t *out, size_t *count,
                  uint8_t last[LG_QUEUE_KEY_MAX], size_t *llen, int *more);
lg_err_t lg_task_dump(lg_graph_txn_t txn, const char *after, size_t limit, lg_jbuf_t *out, size_t *count, char last[LG_TASK_ID_LEN + 1], int *more);
/* ["r", {seq,task,adapter,from,state,retries,pos_before,pos_after,stamp,claimed}] is one report row (the audit trail, see audit.c). lg_report_dump
 * emits at most `limit` after the sequence `after` (0 = from the start) and reports the last sequence it wrote. Restore takes the rows in
 * ascending sequence, after the tasks, and refuses a txn range beyond the txn count + 1. */
lg_err_t lg_report_dump(lg_graph_txn_t txn, uint64_t after, size_t limit, lg_jbuf_t *out, size_t *count, uint64_t *last, int *more);
lg_err_t lg_report_restore(lg_graph_txn_t txn, const uint8_t *obj, size_t on);
/* ["c", {seq,task,adapter,instance,retries,timeout_ms,claimed}] is one claim row (instance is left out when the claim gave none); dump and restore as the report
 * rows, and they follow them. */
lg_err_t lg_claimlog_dump(lg_graph_txn_t txn, uint64_t after, size_t limit, lg_jbuf_t *out, size_t *count, uint64_t *last, int *more);
lg_err_t lg_claimlog_restore(lg_graph_txn_t txn, const uint8_t *obj, size_t on);
lg_err_t lg_flow_restore(lg_graph_txn_t txn, const char *name, size_t nlen, const uint8_t *obj, size_t on);
lg_err_t lg_queue_restore(lg_graph_txn_t txn, const char *name, size_t nlen, const char *query, size_t qn, const uint8_t *arr, size_t an,
                          lg_txnid_t pos, uint64_t end);
lg_err_t lg_task_restore(lg_graph_txn_t txn, const uint8_t *obj, size_t on, uint64_t end);


/* read txn ok: opens a walk over the (adapter, query) pairs that have work, in name then query order, each once: a flow
 * that lg_task_has_open would say yes for, and the query of each open task whose flow is enabled ("" when it has no
 * flow). The pairs are read when it opens, so the txn is not needed afterwards. lg_work_next gives the next pair (1; the
 * strings live until the close) or 0 at the end; lg_work_close(NULL) is fine. *ready is when a claim could first take
 * the pair's work, on the lg clock: 0 for a pending flow or a task waiting to retry, else the soonest timeout of its active
 * tasks (INT64_MAX when none of them expires). Time alone does not change it, only a write does. *active is how many of
 * the pair's tasks are active (handed out and not finished, expired or not). */
typedef struct lg_work lg_work_t;
lg_err_t lg_work_open(lg_graph_txn_t txn, lg_work_t **out);
int lg_work_next(lg_work_t *w, const char **adapter, const char **query, int64_t *ready, uint32_t *active);
void lg_work_close(lg_work_t *w);
void lg_tally_add(lg_tally_t *t, const char *adapter, uint32_t n);

#define LG_TASK_LIST_LIMIT 1000     /* default page */
#define LG_REPORT_LIST_LIMIT 1000   /* default page of lg_report_list */
#define LG_TASK_DETAILS_MAX 65536   /* bytes of a task's details, and of a result's in its audit row (the jsb value, about their JSON length) */
/* obj: a jsb object {NAME: config, ...} (no document end; its top-level '$' names are skipped: ingest checks them); applies each
 * adapter's config (see flow.h; LG_E_BAD_ARG on any bad one, with the reason on lg), then sets $adapters to what the flows say */
lg_err_t lg_flow_config(lg_graph_txn_t txn, const uint8_t *obj, size_t n);
/* $adapters' $updateID as of asof (0: never written) */
lg_txnid_t lg_job_adapters_update_id(lg_graph_txn_t txn, lg_txnid_t asof);
/* read txn ok: appends {"$updateID": N, "$last_modified": T, NAME: {"query": CURRENT, "flows": {QUERY: {filter, limit,
 * timeout, enabled, autotask, start, "status": {pos, qlen, tasks, active}}}}, ...}: $adapters with each flow's progress (qlen
 * the buffered records, tasks the open tasks, active whether the job and the flow are enabled and a claim could take work at
 * `now`: a retry, an active task whose timeout has passed, buffered records, stream to read). Posted back it changes nothing. */
lg_err_t lg_flow_config_get(lg_graph_txn_t txn, int64_t now, lg_jbuf_t *out);
/* read txn ok: appends {NAME: {query, filter, limit, timeout, enabled, autotask, "pos": 1}, ...}, each adapter's current flow
 * reading from the start: what clone overlays to give a new job the same configuration (the retired flows only drain tasks,
 * and a clone copies none) */
lg_err_t lg_flow_overlay(lg_graph_txn_t txn, lg_jbuf_t *out);
/* One flow's settings and progress, as lg_flow_config_get reports them. */
typedef struct {
	const char *adapter, *query, *filter; /* filter "" when none */
	uint32_t limit, timeout_ms;
	uint64_t pos, buffered, tasks;        /* buffered records; open tasks; active as lg_flow_config_get's, at the open's `now` */
	uint64_t start;                       /* where the flow was made or last rewound to */
	int enabled, autotask, current, active;
} lg_flow_info_t;
/* read txn ok: opens a walk over the flows of the adapter (NULL: of all adapters), by adapter then creation order. LG_E_NOT_FOUND
 * when a named adapter has no flow. The flows are read when it opens, so the txn is not needed afterwards.
 * lg_flow_next returns the next flow, NULL at the end; it and its strings live until the close. lg_flow_close(NULL) is fine. */
typedef struct lg_flow_iter lg_flow_iter_t;
lg_err_t lg_flow_open(lg_graph_txn_t txn, const char *adapter, int64_t now, lg_flow_iter_t **out);
const lg_flow_info_t *lg_flow_next(lg_flow_iter_t *fi);
void lg_flow_close(lg_flow_iter_t *fi);
/* read txn ok: 1 if a claim for the adapter may find work: an open task (an active one that has not expired counts; not one whose flow is
 * disabled), or an enabled flow with buffered records or, with autotask, a stream that has grown past its bookmark (so it can
 * say yes and find nothing) */
int lg_task_has_open(lg_graph_txn_t txn, const char *adapter);
/* 1 when s is an instance string a claim may give: 1 to LG_INSTANCE_MAX bytes of UTF-8 without control characters. */
int lg_instance_valid(const char *s);
/* Where a task came from, for the claim and task GET answers: the job holding it (an adapter need not parse the Location
 * header) and the job's priority (-1: leave it out; a claim gives it). adapter (NULL: any) is the caller's on an adapter
 * route, which sees only its own tasks: another adapter's task is LG_E_NOT_FOUND. */
typedef struct { const char *job; int priority; const char *adapter; } lg_task_ctx_t;
/* read txn ok: one task header as a jsb object, the old status: {task, adapter, query, state, retries, timestamp (epoch
 * seconds), claimed (epoch seconds, only once the task has been handed out), timeout (seconds; 0 = never expires), details (null when unset), length (the record count)}; with ctx (may be
 * NULL) it adds job and, when ctx's priority is not -1, priority. newest (may be NULL): the newest of the records' positions,
 * what the task's meta is read as of */
lg_err_t lg_task_json(lg_graph_txn_t txn, const char *tid, const lg_task_ctx_t *ctx, lg_jbuf_t *out, lg_txnid_t *newest);
/* read txn ok: the claim shape: the header object followed by the task's records, as back-to-back jsb documents */
lg_err_t lg_task_get(lg_graph_txn_t txn, const char *tid, const lg_task_ctx_t *ctx, lg_jbuf_t *out);
/* The task's records alone, as lg_task_get renders them after the header: one array of entity objects per record. */
lg_err_t lg_task_records(lg_graph_txn_t txn, const char *tid, lg_jbuf_t *out);
/* state names (NULL-terminated list) -> bitmask of lg_task_state_t (1 << state); NULL or an empty list is 0 (any); LG_E_BAD_ARG on an unknown name */
lg_err_t lg_task_state_mask(const char *const *names, unsigned *mask);
/* Which tasks a list or bulk update takes; each criterion is optional (0 / NULL = any) and all given ones must hold. A list that
 * is given but empty (adapters, queries or tasks holding only the terminator, ids with nids 0) holds for no task. */
typedef struct {
	unsigned state_mask;          /* 1 << lg_task_state_t */
	const char *const *adapters;  /* NULL-terminated */
	const char *const *queries;   /* the flow queries the tasks were made from, NULL-terminated */
	const char *const *tasks;     /* task IDs, NULL-terminated */
	const uint64_t *ids;          /* NULL: any; else tasks with a record holding one of these node/edge IDs */
	size_t nids;
} lg_task_sel_t;
#define LG_TASK_DATA_AUTO 0 /* records only for an id selection, and only the matching ones */
#define LG_TASK_DATA_ON 1   /* all records of every listed task */
#define LG_TASK_DATA_OFF 2  /* header only */
/* read txn ok: tasks in ID order after `after` (NULL = from the start), at most limit (0 = default), as back-to-back
 * objects; only those matching sel (NULL = all); with records (see LG_TASK_DATA_*) each object has a "chains" array;
 * *more is set when more matching tasks remain; last (NULL, or LG_TASK_ID_LEN + 1 bytes) receives the ID of the last
 * task listed, "" when none: the `after` that continues the listing */
lg_err_t lg_task_list(lg_graph_txn_t txn, const char *after, size_t limit, const lg_task_sel_t *sel, int data, lg_jbuf_t *out, size_t *count, int *more, char *last);
/* The bulk delete: as the bulk update, paged the same way, with the selection given as sel; each task taken is listed to out (when
 * not NULL, as lg_task_list does, `data` as there) and deleted. */
lg_err_t lg_task_delete_many(lg_graph_txn_t txn, const lg_task_sel_t *sel, const char *after, size_t limit, int data, lg_jbuf_t *out,
                             size_t *count, int *more, char *last);
/* The audit trail (docs/JOBS.md): one row per result a task was given, written in the transaction of the result and kept after
 * the task is deleted. Which rows a listing takes; each criterion is optional (0 / NULL = any) and all given ones must hold.
 * A list that is given but empty (adapters or tasks holding only the terminator) holds for no row. */
typedef struct {
	unsigned state_mask;          /* the task's state after the result, 1 << lg_task_state_t */
	const char *const *adapters;  /* NULL-terminated */
	const char *const *tasks;     /* task IDs, NULL-terminated */
	int64_t since_us, until_us;   /* the result was written in [since, until), microseconds since the epoch */
	uint64_t txn;                 /* the result logged this txn (a row's txns are pos_before up to pos_after) */
	uint64_t record;              /* the result logged this node, edge or property: the row of the txn that wrote its log entry */
} lg_report_sel_t;
/* read txn ok: report rows in sequence order after `after` (0 = from the start), at most limit (0 = default), as back-to-back
 * objects {seq, task, adapter, from, state, retries, timestamp, claimed (absent: never claimed), pos_before, pos_after, details
 * (absent: the result gave none; any JSON value)};
 * *more is set when more matching rows remain; *last is the sequence of the last row listed, 0 when none: the `after` that
 * continues the listing. Only a `txn` or `record` selection is found by bisection; the other filters scan the rows. */
lg_err_t lg_report_list(lg_graph_txn_t txn, uint64_t after, size_t limit, const lg_report_sel_t *sel, lg_jbuf_t *out, size_t *count, int *more, uint64_t *last);
/* The claim log: one row per claim that handed out a task, written in the transaction of the claim and kept after the task is
 * deleted. Which rows a listing takes; each criterion is optional (0 / NULL = any) and all given ones must hold. A list that
 * is given but empty holds for no row. */
#define LG_CLAIMLOG_LIST_LIMIT 1000 /* default page of lg_claimlog_list */
typedef struct {
	const char *const *adapters; /* NULL-terminated */
	const char *const *tasks;    /* task IDs, NULL-terminated */
	const char *instance;        /* the instance string the claim gave */
	int64_t since_us, until_us;  /* the task was handed out in [since, until), microseconds since the epoch */
} lg_claimlog_sel_t;
/* read txn ok: claim rows in sequence order after `after` (0 = from the start), at most limit (0 = default), as back-to-back
 * objects {seq, task, adapter, instance (absent: the claim gave none), retries (the times the task had been handed out
 * again), timestamp, timeout (seconds; 0 = it never expires)}; *more and *last as lg_report_list. */
lg_err_t lg_claimlog_list(lg_graph_txn_t txn, uint64_t after, size_t limit, const lg_claimlog_sel_t *sel, lg_jbuf_t *out, size_t *count, int *more, uint64_t *last);
/* read txn ok: for each of the n txn ids, in the order given, the report row that logged it, appended to out as one value each: the
 * object lg_report_list gives plus "instance" (the instance string of the claim the result answers; absent when it gave none), or
 * null when no result logged that txn (it was written by something else, or its row is gone). Costs a bisection per txn and one
 * scan of the claim log, however many txns. */
lg_err_t lg_report_of_txns(lg_graph_txn_t txn, const lg_txnid_t *txns, size_t n, lg_jbuf_t *out);
/* Applies a result body: the graph members go through lg_ingest (a record that names a deleted node or edge by $ID is dropped, not refused); "state", "details", "touch" and "timeout" update the task.
 * "state" (default "done") is a string, the target state, taken from an active or idle task; an array, the
 * states the task may be in (it stays as it is); or an object {from: to}. A task in another state is refused before anything
 * is written: LG_E_BAD_ARG with `why` (may be NULL; whyn bytes) saying "current task state 'x' not in allowed: a, b". "details"
 * is left alone when absent and cleared by null. "touch" (default true) is a bool or an epoch-seconds timestamp that
 * becomes the task's last-update time, so its timeout runs from there (false or 0: no touch). */
lg_err_t lg_task_post(lg_graph_txn_t txn, const char *tid, const void *body, size_t len, int64_t now, char *why, size_t whyn);
/* The lease of an active task starts over: its last-update time becomes now, and its timeout becomes the body's "timeout"
 * (seconds, null or 0 = never expires) when given. body (len 0 = none) is a JSON object whose only member may be "timeout".
 * Nothing else changes, and no audit row is written: a touch is no result. A task that is not active is LG_E_BAD_ARG with
 * `why` (may be NULL) "current task state 'x' not in allowed: active". out gets the task header (with ctx: job, priority). */
lg_err_t lg_task_touch(lg_graph_txn_t txn, const char *tid, const lg_task_ctx_t *ctx, const void *body, size_t len, int64_t now,
                       lg_jbuf_t *out, char *why, size_t whyn);
lg_err_t lg_task_delete(lg_graph_txn_t txn, const char *tid);
/* body {"state": "x" | ["x", ...], "adapter": "a" | [...], "task": "tid" | [...], "id": N | [...] (selectors, all optional,
 * default any; an empty list selects no task), "update": {"state": "active"|"retry"|"idle"|"done"|"error"|"void", "touch": bool | epoch seconds (as in a result), "timeout": secs|null,
 * "details": any JSON value (at most LG_TASK_DETAILS_MAX bytes) | null, "retry": true (count one more) | N (set the count)}}; update
 * needs at least one member */
lg_err_t lg_task_update(lg_graph_txn_t txn, const void *body, size_t len, int64_t now, size_t *count);
/* Runs the flow's query (the adapter's current flow when `query` is NULL) and `filter` (if not NULL or "") over the whole
 * graph and pushes each match onto the flow's buffer, whatever the flow's pos, enabled and autotask say, and without
 * moving pos. The flow's stored filter is not applied: it limits what the flow makes by itself, and an injection is a
 * person's choice. *count is the number of matches. LG_E_NOT_FOUND: no such flow. */
lg_err_t lg_task_inject_flow(lg_graph_txn_t txn, lg_ql_budget_t *budget, const char *adapter, const char *query, const char *filter, size_t *count);

#endif
