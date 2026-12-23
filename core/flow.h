#ifndef LG_FLOW_H
#define LG_FLOW_H

#include <stddef.h>
#include <stdint.h>

#include "jbuf.h"
#include "lg.h"
#include "lgql.h"

/*
 * Flows and tasks, kept in the job's own tables (so they go with the job).
 *
 * A flow is one (adapter, query) of a job. An adapter's configuration is {"query": CURRENT, "flows": {QUERY: {filter, limit,
 * timeout, enabled, autotask, start}}}, all adapters' together the job's graph property $adapters (with an $updateID and a
 * history, as meta and config); lg_flow_config takes {NAME: config, ...}. An adapter has one current flow, the one its `query`
 * names, and keeps every flow it had: setting `query` to another makes that flow current (a new one takes the settings the
 * write leaves out from the old current flow) and it reads the stream from where the old one had got to; the old one is
 * retired (autotask off) and its buffer and tasks drain, or with "drain": false its buffer is dropped and its waiting tasks
 * voided. A retired flow made current again keeps its settings but takes autotask and the position from the flow it
 * replaces. Settings on the adapter's object apply to the current flow (lg-lite's {"query": Q, "limit": N} reads so); under
 * "flows" they adjust any existing flow in place. An adapter's first flow reads from now: the txn the configuring write is
 * part of, so data written later in the same request (a job created with its nodes and adapters) is streamed. Each flow's
 * bookmark `pos` is the first txn the stream of matches has not been read from yet; writing `pos` rewinds it, by the old
 * lg-lite rules: >= 1 is an absolute txn id (clamped to now), < 1 counts txns back from now (0 = now, 1 or a large negative
 * = the beginning), and `start` records where. A rewind that moves `pos` drops the flow's buffer (a `pos` that resolves
 * to where the flow already is keeps it). A new filter leaves queued records and `pos` alone; only later stream matches use
 * it. `autotask` (default true)
 * lets the stream generate tasks; with false the flow generates none by itself, but its buffer, open tasks and injected
 * tasks are still served. `limit` (default LG_FLOW_LIMIT_DEFAULT, at most LG_FLOW_LIMIT_MAX) is the most records a task
 * holds. Flows are never deleted.
 *
 * Tasks are built when claimed, not when the data arrives. A claim takes up to `limit` records for the new task: the
 * flow's buffered records first, oldest first, and if the task is still short, the matches since the bookmark (a match
 * counts as new when it does not hold at the old snapshot). The stream is read transaction by transaction and stops at
 * the boundary once the task is full; the matches beyond the limit in the last transaction read go into the buffer for
 * the flow's next tasks and the bookmark moves to that boundary. Nothing is read from the stream while the buffer alone
 * fills a task. Each transaction is its own stream read (matches come in ID order, so one read over a range could not stop
 * at a boundary), which makes catching up over many transactions that match little cost a read per transaction.
 *
 * A task is {adapter, query (the flow's when it was made), adapters_rev (the $adapters $updateID in which that flow's settings
 * as the task was built were last changed), state, retries, records: [[ID, ...], ...], details, timeout}; `retries` counts how often the task was
 * handed out again (a retry, or an expired timeout), so an adapter can give up on it. States: active (claimed; it expires
 * after the claim's timeout (default: the flow's timeout, which starts at 60 s) and the task is then claimable again; a timeout of 0 never expires), retry (waiting to be handed out again), done, error, void (set aside), and idle (parked: never handed out and never expires, until something moves it on; a result is still taken
 * from it). Active and retry are "open"; the others are not, so they are no work for an adapter. Task IDs are UUIDv7 from the same generator as job IDs (the context's, so a burst sorts in the order made), and checked against the job's
 * tasks so a new one never replaces an existing task; unique across jobs for all practical purposes.
 *
 * All functions take the job's write txn unless noted. Return LG_OK or an lg_err_t (LG_E_BAD_ARG: bad argument,
 * LG_E_NOT_FOUND: no such task; storage errors are sticky on txn).
 */

typedef enum { LG_TASK_ACTIVE, LG_TASK_DONE, LG_TASK_ERROR, LG_TASK_RETRY, LG_TASK_IDLE, LG_TASK_VOID } lg_task_state_t;

#define LG_TASK_ID_LEN 36
#define LG_TASK_PATH_MAX 1024 /* room for lg_task_path: /lg/adapter/, a 255-byte name percent-encoded, a job id and a task id */
#define LG_TASK_TIMEOUT_US 60000000 /* default timeout */
#define LG_TIMEOUT_NONE (-1)          /* timeout_us: the task never expires */
#define LG_FLOW_LIMIT_DEFAULT 200   /* records per task */
#define LG_FLOW_LIMIT_MAX 100000

/* read txn ok: appends one adapter's configuration as a jsb object, {"$updateID", "$last_modified", "query": CURRENT,
 * "flows": {QUERY: {settings, "status": {...}}}} (its entry in lg_flow_config_get, with `active` at `now`); LG_E_NOT_FOUND
 * when the adapter has no flow */
lg_err_t lg_flow_get(lg_graph_txn_t txn, const char *name, int64_t now, lg_jbuf_t *out);

/* Native flow config, for embedders that hold the txn (see store.h) and want no jsb. */
#define LG_FLOW_SET_FILTER   1u
#define LG_FLOW_SET_LIMIT    2u
#define LG_FLOW_SET_TIMEOUT  4u
#define LG_FLOW_SET_ENABLED  8u
#define LG_FLOW_SET_AUTOTASK 16u
#define LG_FLOW_SET_POS      32u
#define LG_FLOW_SET_DRAIN    64u
/* An adapter config as {"query": query, <the fields set>}: `set` says which of the fields below apply to the current flow
 * (after the change of query, when query names another flow), the rest are kept or inherited as described above (so a
 * zeroed struct plus a query is a valid config). query NULL keeps the current flow, which must exist (an adapter's first
 * config needs a query: LG_E_BAD_ARG). filter NULL or "" clears the filter. timeout_ms 0 never expires; above 4e9 (the
 * 4e6 seconds a config takes) is LG_E_BAD_ARG. pos rewinds by the
 * lg-lite rules (>= 1 an absolute txn id, < 1 relative to now). drain 0 abandons the flow a new query retires. */
typedef struct {
	unsigned set;
	const char *query, *filter;
	uint32_t limit, timeout_ms;
	int enabled, autotask, drain;
	int64_t pos;
} lg_flow_cfg_t;
/* write txn: applies one adapter config and updates $adapters; LG_E_BAD_ARG for a bad one, or an adapter name starting
 * with '$' (nothing stored: the whole config is checked before anything is written) */
lg_err_t lg_flow_set(lg_graph_txn_t txn, const char *adapter, const lg_flow_cfg_t *cfg);

/* What a claim is limited to; each part is optional (0 = any). Open tasks of other queries, and the ids in `ignore`, are
 * left alone; only flows of the listed queries build tasks; `limit` (at most LG_FLOW_LIMIT_MAX, else LG_E_BAD_ARG) replaces
 * the flow's for the task built, buffered records and stream alike. */
typedef struct {
	const char *const *queries;
	size_t nqueries;
	const char *const *ignore;
	size_t nignore;
	uint32_t limit;
	const char *instance; /* NULL, or the instance string the claim gives (1 to LG_INSTANCE_MAX bytes of UTF-8 without control characters, else LG_E_BAD_ARG): it is logged with the claim, nothing selects by it */
} lg_claim_sel_t;

/* a claim's read of one job ahead of its write (lg_task_claim_prep) */
typedef struct lg_claim_prep lg_claim_prep_t;

/* Claims the first claimable open task of the adapter (in the order they became claimable: a retry first, then active ones
 * whose timeout lapsed, the longest lapsed first; whatever its query, unless its flow is disabled), else builds one from a
 * flow (see above; the retired flows before the current one): *found = 1, tid and the task's records appended to `recs` as
 * back-to-back jsb arrays of objects, one array per record, each as of its position (the end of the txn it matched in). *found = 0 when nothing
 * is claimable. recs may be NULL: the records are then not rendered (read them with lg_task_info). The task's timeout is timeout_us when > 0, none (it never expires) for LG_TIMEOUT_NONE, else the task's flow's
 * `timeout` (as configured now; 0 there is none too), else LG_TASK_TIMEOUT_US; keepalive extends by the same amount. sel
 * may be NULL.
 *
 * prep (may be NULL) is lg_task_claim_prep's read of the same job: the flow it read is built from it, so the claim's write txn,
 * which every other write to the job waits on, reads only the txns committed since. When that flow has moved on in between
 * (another claim built from it), the claim writes nothing for it, *found = 0 and lg_claim_prep_stale(prep) says so: read again,
 * or claim with NULL, which reads the stream in the write txn. */
lg_err_t lg_task_claim(lg_graph_txn_t txn, const char *adapter, const lg_claim_sel_t *sel, int64_t now, int64_t timeout_us,
                  lg_claim_prep_t *prep, char tid[LG_TASK_ID_LEN + 1], lg_jbuf_t *recs, int *found);

/* Read txn ok: the reading a claim with the same arguments would do in its write txn, done here instead (see lg_task_claim).
 * It decides as the claim does: nothing to read (*out NULL) when an open task or a flow's buffer will serve the claim, else
 * the stream of the flow that will, from its bookmark, whole txns, until they hold the records its task needs. Not bounded by
 * the query budget: a limit that tripped would trip on every claim, and the flow could never move past that txn. */
lg_err_t lg_task_claim_prep(lg_graph_txn_t txn, const char *adapter, const lg_claim_sel_t *sel, int64_t now, lg_claim_prep_t **out);
int lg_claim_prep_stale(const lg_claim_prep_t *prep);
void lg_claim_prep_free(lg_claim_prep_t *prep);

/* read txn ok: 1 if lg_task_claim with the same arguments would find a task now, decided with the very tests the claim
 * uses and without writing: an open task that is waiting to retry or active with its timeout passed, or an enabled
 * flow with buffered records or (autotask) a stream past its bookmark. May say yes where the claim then builds nothing;
 * never says no where it would. */
int lg_task_claimable(lg_graph_txn_t txn, const char *adapter, const lg_claim_sel_t *sel, int64_t now);

/* A task read natively: the header fields and its records, no jsb but the details. Records hold log IDs of nodes and edges, to read with
 * lg_graph_entry / lg_graph_node / lg_graph_edge and lg_graph_node_get (graph txn API) in the same txn. The strings stay valid until
 * lg_task_info_free. */
typedef struct {
	const char *adapter, *query;
	const uint8_t *details; /* the details as a jsb document (any JSON value, then JSB_DOC_END), details_len bytes; NULL when unset */
	size_t details_len;
	lg_task_state_t state;
	uint32_t retries, timeout_ms, nrecords; /* timeout_ms 0: the task never expires */
	uint64_t nids;
	int64_t updated_us; /* an active task with a timeout expires at updated_us plus that timeout */
	int64_t claimed_us; /* when the task was last handed out (0: never); only a claim sets it */
	uint64_t adapters_rev; /* the $adapters $updateID in which the settings its flow had when it was built were last changed */
	void *priv;
} lg_task_info_t;
/* read txn ok: LG_E_NOT_FOUND for an unknown task; on success free with lg_task_info_free */
lg_err_t lg_task_info(lg_graph_txn_t txn, const char *tid, lg_task_info_t *out);
/* record i (< nrecords): its entity IDs, valid until the info is freed, and (pos not NULL) the position it is rendered as of:
 * the state before that txn, the end of the one it matched or was injected in. LG_E_BAD_ARG past the end */
lg_err_t lg_task_record(const lg_task_info_t *info, uint32_t i, const uint64_t **ids, size_t *n, lg_txnid_t *pos);
void lg_task_info_free(lg_task_info_t *info);

/* A task's URL path, where its adapter reports on it: /lg/adapter/NAME/JOB/TASK, with the name percent-encoded (all but
 * A-Z a-z 0-9 - . _ ~). It is the claim's Location header. out holds LG_TASK_PATH_MAX. */
void lg_task_path(char out[LG_TASK_PATH_MAX], const char *adapter, const char *job, const char *tid);

#endif
