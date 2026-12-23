#ifndef LG_STORE_H
#define LG_STORE_H

#include <stddef.h>
#include <stdint.h>

#include "clone.h"
#include "flow.h"
#include "job.h"
#include "lg_ctx.h"
#include "lg.h"

/*
 * The native API: jobs, graphs, flows and tasks as C calls, for a process that embeds liblg and drives jobs itself.
 * lg_req (req.h) is the same thing with jsb bodies and answers, and is built on these functions; nothing here goes
 * through JSON or a request object, and nothing takes a callback.
 *
 * Three shapes. The job calls (create, clone, restore, import, delete, claim) are typed functions. Enumerations (jobs,
 * jobs to delete, work) are iterators: open, step with a next call until it returns NULL, close. Everything inside one
 * job goes through a transaction handle (lg_store_begin ... lg_store_commit): with its txn the whole graph API of
 * lg.h applies (lg_graph_node_resolve / lg_graph_edge_resolve turn primary-key data into a node or edge,
 * lg_graph_node_set_json / lg_graph_node_get / lg_graph_node_unset manipulate its properties, lg_graph_nodes / lg_graph_node_edges walk
 * the graph, lgql.h queries it) along with the flow and task calls of flow.h (lg_flow_set, lg_flow_open, lg_task_info,
 * lg_task_inject, ...) and the job settings of ingest.h (lg_job_set, lg_job_meta_merge). Use these entry points rather
 * than opening a job yourself: they apply what a bare lg_graph_txn_begin does not, namely the access check, the job
 * index (which claim and work depend on), the completion counters, the sync hooks and the answer to a full file.
 *
 * The jobs live in the directory set on the lg_t (lg_set_dir, lg_ctx.h), which every call here uses.
 *
 * Calls return LG_OK or an lg_err_t, the detail recorded on the lg_t (lg_last_error). A job that does not exist and one the
 * creds may not open are the same LG_E_NOT_FOUND "no such job"; a missing task or adapter inside an open job is
 * LG_E_NOT_FOUND with its own detail ("no such task").
 *
 * Threads: one lg_t per thread, one write txn per job file at a time, and a job file must be opened once per process:
 * LMDB does not allow the same environment twice in a process, so a second thread working on a job another thread has
 * open needs the host to serialize them, and a thread holds one handle per job file at a time. The lg_store_t, its creds
 * and opts must outlive every handle and iterator made from it.
 */

typedef struct {
	lg_t *lg;
	const lg_graph_opts_t *opts;   /* may be NULL */
	const lg_creds_t *creds;    /* NULL: the caller may open every job */
	int sync;                   /* flush each written job to disk before the call returns, whatever the job's sync mode */
} lg_store_t;

/* A job's size and counts, read with the job */
typedef struct {
	int64_t created, modified; /* microseconds since the epoch */
	uint64_t size, nodes, edges;
	lg_txnid_t boundary; /* the txn after the one that first enabled the job (0 = not yet) */
} lg_store_info_t;

/* ---- inside one job: transaction handles ---- */

typedef struct lg_store_txn lg_store_txn_t;

#define LG_STORE_READ  0
#define LG_STORE_WRITE 1

/* Opens the job (the access check applies) and begins a txn: a snapshot for LG_STORE_READ, the job's one write txn for
 * LG_STORE_WRITE. Every handle ends in lg_store_commit or lg_store_abort; an open one holds the job file (a write handle
 * its writer lock). */
lg_err_t lg_store_begin(const lg_store_t *st, const char *id, int mode, lg_store_txn_t **tx);

/* The txn: all of lg.h, flow.h and ingest.h work on it, and txn errors stay sticky on it. After
 * LG_E_AGAIN it is a new txn; do not keep the old pointer. */
lg_graph_txn_t lg_store_graph(lg_store_txn_t *tx);

/* The job's times, size and counts, taken when a read handle began (zeros for a write handle) */
const lg_store_info_t *lg_store_info(const lg_store_txn_t *tx);

/* Ends a read handle (the same as lg_store_abort(tx, 0) apart from reporting a sticky txn error). For a write handle it
 * commits the txn, then updates the job index and fires the sync hooks (the job is flushed with st->sync), and returns LG_OK
 * or the failure; the handle is gone either way.
 *
 * When the file is full the txn is rolled back, the map is grown and LG_E_AGAIN returned instead: the handle stays,
 * with a fresh txn, and the caller redoes its whole write. The cap on growth ends it with LG_E_FULL. */
lg_err_t lg_store_commit(lg_store_txn_t *tx);

/* Rolls the txn back and ends the handle, returning err. Pass the error that made you give up (LG_OK for none): a write
 * that failed with LG_E_AGAIN is answered like a full file at commit, with LG_E_AGAIN again. So a write is
 *
 *     lg_store_txn_t *tx;
 *     lg_err_t r = lg_store_begin(&st, id, LG_STORE_WRITE, &tx);
 *     while(!r){
 *         r = write_things(lg_store_graph(tx));
 *         r = r ? lg_store_abort(tx, r) : lg_store_commit(tx);
 *         if(r != LG_E_AGAIN)
 *             break;
 *         r = LG_OK;
 *     }
 *
 * and write_things must start over each time it runs (state it keeps outside the graph is reset on entry). */
lg_err_t lg_store_abort(lg_store_txn_t *tx, lg_err_t err);

/* Ends a task inside a write handle: moving an active or idle
 * task to `to` (any state). Write the result into the graph with the same handle before committing;
 * both land together. A task that is not in a state that can be finished is refused with LG_E_BAD_ARG; an unknown task is LG_E_NOT_FOUND
 * "no such task". Give up the handle (lg_store_abort) when this fails. */
lg_err_t lg_store_finish(lg_store_txn_t *tx, const char *task, lg_task_state_t to, const char *details);

/* ---- jobs ---- */

/* A full pass over the directory under the build lock, for a process of its own to run once at startup so that no
 * request pays for it: the index is built if it was not complete, and checked against the job files if it was (rows
 * dropped for jobs that are gone, rows re-read for jobs changed while nothing was noting them). Rows go in BATCH to a
 * txn, so writers are never kept waiting for long, and requests meanwhile use the index when it was complete, else
 * scan. LG_OK, LG_E_BUSY when another process is already building it, or the storage error. */
lg_err_t lg_index_boot(lg_t *lg, const lg_graph_opts_t *opts);

/* Creates a job under id (NULL: a generated one), with the key schema keys (the compact form of lg_keys_parse; NULL: the
 * default schema) and the LG_JOB_* flags job_flags, which are fixed from then on. The job is staged: it serves no tasks until a write sets it enabled (lg_job_set; a post to a job
 * made with lg_ingest's create flag does). Its first data is then an ordinary write. idout (optional, LG_JOB_ID_MAX + 1
 * bytes) gets the ID. LG_E_EXISTS if the id is taken. */
lg_err_t lg_store_create(const lg_store_t *st, const char *id, const void *keys, size_t keys_len, unsigned job_flags, char *idout);
/* A copy of job `src` (see clone.h); new_id NULL generates one */
lg_err_t lg_store_clone(const lg_store_t *st, const char *src, const lg_clone_opts_t *opts, const char *new_id, char *idout);
/* A job rebuilt from a dump document (see dump.h) under id (NULL: generated); restamp sets created/modified to now */
lg_err_t lg_store_restore(const lg_store_t *st, const char *id, const void *dump, size_t len, int restamp, char *idout);
/* Applies an export document (see import.h) to an existing job as one write, growing the file as it needs; nodes and
 * edges (either may be NULL) get the number of records applied */
lg_err_t lg_store_import(const lg_store_t *st, const char *id, const void *doc, size_t len, uint64_t *nodes, uint64_t *edges);
/* the access check, then the delete; LG_E_NOT_FOUND when there is no such job for these creds */
lg_err_t lg_store_delete(const lg_store_t *st, const char *id);

/* ---- enumerations ---- */

typedef struct lg_store_iter lg_store_iter_t;

#define LG_ENABLED_ANY      0
#define LG_ENABLED_ONLY     1 /* jobs whose graph property "enabled" is not false */
#define LG_ENABLED_DISABLED 2 /* ... only those where it is false */

#define LG_WHEN_CREATED_AFTER 1u /* [after, before): windows that meet tile time with no gap or overlap */
#define LG_WHEN_CREATED_BEFORE 2u
#define LG_WHEN_MODIFIED_AFTER 4u
#define LG_WHEN_MODIFIED_BEFORE 8u

/* What a listing takes; all parts optional. when[] holds microseconds since the epoch, in the order of the LG_WHEN_* bits;
 * when_mask says which are set. */
typedef struct {
	int enabled; /* LG_ENABLED_* */
	unsigned when_mask;
	int64_t when[4];
} lg_store_filter_t;

/* The jobs the creds may open that pass the filter (NULL: all), in ID order, one per lg_store_next_id. The set is fixed
 * when the iterator opens; a job that vanishes or stops passing the filter before it is reached is skipped, and a
 * filtered or scoped listing opens each candidate as it steps. */
lg_err_t lg_store_list(const lg_store_t *st, const lg_store_filter_t *filter, lg_store_iter_t **it);

/* Deletes the jobs that pass the filter (it must hold at least one created/modified bound, else LG_E_BAD_ARG) and that the
 * creds may open, at most `limit` of them (0 = no limit): each lg_store_next_id deletes one and returns its ID. With
 * dry_run it only reports them. The index only preselects: each job's own times decide. After the end,
 * lg_store_delete_more says matches beyond the limit remain. */
lg_err_t lg_store_delete_where(const lg_store_t *st, const lg_store_filter_t *filter, size_t limit, int dry_run, lg_store_iter_t **it);
/* 1 once a delete_where iterator has stepped past the end and found a match beyond its limit */
int lg_store_delete_more(const lg_store_iter_t *it);

typedef struct {
	const char *adapter;
	const char *query; /* the flow query; "" for an adapter with open tasks but no flow */
	size_t ready;      /* enabled jobs with work for it that a claim could take now */
	uint64_t active;   /* its active tasks in enabled jobs: handed out and not finished */
} lg_store_work_t;

/* For each adapter flow query that has work or active tasks in an enabled job (of `adapter` only, unless NULL), in adapter
 * then query order, counted when the iterator opens. Not scoped: st's creds are not used, since adapters see every job. */
lg_err_t lg_store_work(const lg_store_t *st, const char *adapter, lg_store_iter_t **it);

/* The next job ID of a list or delete_where iterator, or NULL at the end or on failure (see lg_store_iter_error). Valid
 * until the iterator closes. */
const char *lg_store_next_id(lg_store_iter_t *it);
/* The next row of a work iterator, or NULL at the end or on failure. Valid until the iterator closes. */
const lg_store_work_t *lg_store_next_work(lg_store_iter_t *it);
/* LG_OK unless a step failed (the detail is on the lg_t); the iterator then yields nothing more */
lg_err_t lg_store_iter_error(const lg_store_iter_t *it);
/* Releases the iterator (NULL is fine) */
void lg_store_iter_close(lg_store_iter_t *it);

/* ---- adapters ---- */

/* What a claim looks for; only `adapter` is required. */
typedef struct {
	const char *adapter;
	const char *const *queries; /* NULL-terminated: only tasks and flows of these queries */
	const char *const *ignore;  /* NULL-terminated task IDs to leave alone */
	const char *const *jobs;    /* NULL-terminated job IDs: only these, in this order, without the index */
	uint32_t limit;             /* records for a task built from a flow, replacing the flow's; 0 = the flow's; at most LG_FLOW_LIMIT_MAX */
	int64_t timeout_us;           /* lg_task_claim: > 0 this long, LG_TIMEOUT_NONE never expires, 0 the flow's timeout (else 60 s) */
	lg_jbuf_t *recs;               /* optional output: the records rendered as jsb (lg_task_claim), as of the claim; release it with lg_jbuf_free */
	const char *instance;          /* optional: names the adapter process claiming (1 to LG_INSTANCE_MAX bytes of UTF-8 without control characters, else LG_E_BAD_ARG); logged with the claim */
} lg_store_claim_t;

typedef struct {
	char job[LG_JOB_ID_MAX + 1];  /* "" when nothing was claimable (not an error) */
	char task[LG_TASK_ID_LEN + 1];
	int priority;                 /* the job's */
} lg_store_claimed_t;

/* Claims a task for the adapter from the highest-priority level that has claimable work. Within a level jobs take turns:
 * the scan resumes after the job last claimed at that level (kept in the index, so it holds across calls and processes)
 * and wraps, so no job at a level is starved and a priority or enabled change applies from the next claim. Without a
 * usable index the order is priority, then job ID. Disabled jobs and flows serve nothing. One job failing to commit does not
 * stop the rest; its error is returned only when no other job yields a task. The claim is committed; read the task with a
 * read handle on out->job (lg_task_info, lg_task_record, lg_task_json), or take its records from c->recs. Not scoped: st's
 * creds are not used, since adapters see every job (as lg_store_work). */
lg_err_t lg_store_claim(const lg_store_t *st, const lg_store_claim_t *c, lg_store_claimed_t *out);

/* Whether lg_store_claim with the same arguments would hand out a task now, looked at read-only (it writes nothing, and
 * does not move the index): *ready is 1 for yes. Decided with the same tests the claim uses, but it may say yes where the
 * claim then finds nothing (a flow whose stream has grown without a match), never no where the claim would find one. Only
 * c->adapter, queries, ignore, jobs and limit are read. */
lg_err_t lg_store_claimable(const lg_store_t *st, const lg_store_claim_t *c, int *ready);

/* ---- waiting for work (long polling) ---- */

/* A handle that says when a delta or a claim has something to answer, for a caller that holds a request open meanwhile.
 * Core owns no sleep and no callback: the caller sleeps however it likes and calls lg_wait_poll between sleeps, about
 * every 100 ms. A poll costs a memory read (the storage's change stamp) unless that moved or about a second passed since the
 * last real look, which is a read-only transaction or two; it never writes. Waiting is only a hint: when lg_wait_poll says
 * yes, run the real operation (it may still find nothing, and then the caller waits again or answers empty).
 *
 * Rules for the caller: the lg_store_t (with its creds and opts) and every string and array of a claim must outlive the
 * handle (they are borrowed, not copied). A delta handle holds the job file open, so close the handle before the real
 * operation, which opens it again (a job file must be opened once per process, see above). Do not use the lg_t for anything
 * else while a handle is open: it shares the index with it. */
typedef struct lg_wait lg_wait_t;

/* Waits for txns at or after pos on a job (as lg_delta takes them). Fails like opening the job (LG_E_NOT_FOUND "no such job"
 * for a job that is missing or not the creds'): then there is nothing to wait on and the caller runs the operation, which
 * reports it. */
lg_err_t lg_wait_delta(const lg_store_t *st, const char *id, lg_txnid_t pos, lg_wait_t **out);
/* Waits for lg_store_claim with c (see lg_store_claimable for what it decides on). Only the selecting fields are read. */
lg_err_t lg_wait_claim(const lg_store_t *st, const lg_store_claim_t *c, lg_wait_t **out);
/* 1 when the operation has something to answer (a delta: new txns, or a position past the end; a claim: lg_store_claimable
 * says yes), also when the check itself failed so that the operation can report why. 0: keep waiting. The first call
 * always looks. */
int lg_wait_poll(lg_wait_t *w);
void lg_wait_close(lg_wait_t *w); /* NULL is fine */

#endif
