#ifndef LG_INDEX_H
#define LG_INDEX_H

#include <stddef.h>
#include <stdint.h>

#include "graph_int.h"
#include "job.h"
#include "lg.h"

/*
 * Global job index: a disposable cache in "<dir>/.index.db" (its own LMDB file, opened unsynced) that answers "which
 * jobs might have X" without opening every job. It is never the source of truth: the job files are, and a job's own
 * contents are always what a request finally acts on.
 *
 * One row per job: created, modified (microseconds), enabled, priority, the adapters that have work (with their flow queries)
 * and the access map (which users hold which roles). Rows are
 * written by the request layer after every write to a job (create, post, task writes, claim) and dropped when a
 * job is deleted. Updates are monotonic: a row is replaced only by one with an equal or later `modified`, so a slow
 * scan can never overwrite a newer live write.
 *
 * Staleness is repaired, not prevented:
 *  - A missing, unreadable, corrupt, wrong-version or never-completed index file is thrown away and rebuilt by a scan of
 *    the job directory, by whichever process opens it first (lg_index_open does this transparently) or by a process
 *    dedicated to it at startup (lg_index_boot). Only one process builds at a time; the others scan meanwhile.
 *  - A row that proved wrong when its job was looked at is refreshed (lg_index_note) by the request that noticed.
 *  - Jobs written or copied around the library (rsync, restore, embedders that use lg_graph_* directly) are not seen until
 *    something notes them or lg_index_sync runs; call it periodically as a safety net.
 * Any failure of the index is a reason to fall back to scanning the directory, never to fail a request: lg_index_open
 * returns NULL and the callers scan.
 */

typedef struct lg_index lg_index_t;

typedef struct {
	int64_t created, modified;
	int enabled;
	int paused;   /* the user's pause: a job hands out work when enabled and not paused */
	int priority; /* 0..255, 100 unless set; higher is claimed first */
	uint64_t size; /* the job file's allocated size when the row was written (what lg_index_totals adds up) */
	const char *adapters; /* adapters with work: ready time (8 bytes), active tasks (4 bytes), name NUL, flow query NUL ("" if none), back to back; walk with lg_index_row_next */
	size_t alen;
	const char *access; /* user NUL role NUL, back to back, one pair per role held; walk with lg_index_row_access_next */
	size_t acclen;
} lg_index_row_t;

/* NULL if the index cannot be used (the caller scans instead). An incomplete index (a new or never-finished file) is
 * built first by a full pass, unless another process is already building it: the index then comes back not ready, and
 * lg_index_get answers NULL for it until the builder finishes. */
lg_index_t *lg_index_open(lg_t *lg, const lg_graph_opts_t *opts);
/* 1 when the index covers the directory (a build has completed, here or in another process). Not ready: row updates
 * are fine (lg_index_note and friends; the build does not overwrite a newer row) but select, totals and the rotation
 * state are not to be trusted */
int lg_index_ready(lg_index_t *ix);
/* a cheap change stamp (a memory read, no transaction): a different value than before means a row write may have landed
 * in between, from any process; equal means none did. See lg_graph_stamp. */
lg_err_t lg_index_stamp(lg_index_t *ix, uint64_t *stamp);
void lg_index_close(lg_index_t *ix);

/* full reconcile with the directory: add or refresh every job, drop rows whose file is gone */
lg_err_t lg_index_sync(lg_index_t *ix);
/* cheap reconcile of which jobs exist (adds rows for new files, drops rows for gone ones; no row of an existing job is
 * re-read). Runs at most once per max_age_us across all processes sharing the index (time kept in the index, from the
 * lg clock - never file mtimes); max_age_us 0 forces it. */
lg_err_t lg_index_refresh(lg_index_t *ix, int64_t max_age_us);

/* The index for lg's directory cached in lg (one per context), for reading: NULL until it is ready. Reopened when the file was replaced or deleted underneath, abandoned
 * (not closed) in a forked child, and NULL when it cannot be used - the caller then scans. Not for use across threads. */
lg_index_t *lg_index_get(lg_t *lg, const lg_graph_opts_t *opts);
/* the same for a caller that only writes rows (a job was written, created or deleted): the index also while it is
 * not ready, so what happens during a build is not missed */
lg_index_t *lg_index_get_for_update(lg_t *lg, const lg_graph_opts_t *opts);

/* re-reads one job (readonly, no access check) and updates its row; a job that is gone loses its row */
lg_err_t lg_index_note(lg_index_t *ix, const char *id);
/* same, from an open graph with no txn of this thread active; force replaces the row regardless of `modified` (a job
 * just created under an id that may have had one) */
lg_err_t lg_index_note_graph(lg_index_t *ix, const char *id, lg_graph_t g, int force);
lg_err_t lg_index_drop(lg_index_t *ix, const char *id);

typedef char lg_index_id_t[LG_JOB_ID_MAX + 1];

/* The rows in ID order. The walk holds a read txn on the index until it is closed, so nothing between open and close may
 * use the index (or begin another read txn on this thread). lg_index_rows_next returns 1 with the id and row of the next
 * row (both valid until the next call or the close), 0 at the end, -1 on an error (lg_index_rows_error). */
typedef struct lg_index_rows lg_index_rows_t;
lg_err_t lg_index_rows_open(lg_index_t *ix, lg_index_rows_t **out);
int lg_index_rows_next(lg_index_rows_t *it, const char **id, const lg_index_row_t **row);
lg_err_t lg_index_rows_error(const lg_index_rows_t *it);
void lg_index_rows_close(lg_index_rows_t *it);

/* The adapter's job queue (lg-lite's per-adapter priority queue): the running jobs whose row says the adapter may have
 * work there, highest priority first and in ID order within a level, each with the soonest ready time of that work. A
 * claim reads these instead of every row. want_row: also look up each job's row (*row, for a claim that names queries).
 * The walk holds a read txn like lg_index_rows_open. lg_index_queue_next returns 1, 0 at the end, -1 on an error. */
typedef struct lg_index_queue lg_index_queue_t;
lg_err_t lg_index_queue_open(lg_index_t *ix, const char *adapter, int want_row, lg_index_queue_t **out);
int lg_index_queue_next(lg_index_queue_t *it, const char **id, int *priority, int64_t *ready, const lg_index_row_t **row);
lg_err_t lg_index_queue_error(const lg_index_queue_t *it);
void lg_index_queue_close(lg_index_queue_t *it);

/* Claim rotation: the id of the job last claimed for adapter at a priority level ("" if none). It is recorded by the
 * claim path and kept in the index file so it survives across requests and processes; losing it only restarts the
 * rotation. */
lg_err_t lg_index_rr_get(lg_index_t *ix, const char *adapter, int priority, char *id /* LG_JOB_ID_MAX + 1 */);

/*
 * Running totals: jobs, enabled jobs and allocated bytes, kept under a reserved key in the same txn as every row
 * upsert and delete (the delta of the row's cached size), so reading them is O(1). They follow the index, not the
 * files: a job file edited behind the library's back is reconciled when its row is refreshed, and a rebuild or
 * lg_index_sync recomputes them from the rows. lg_index_totals_scan sums the rows directly (a consistency check).
 */
typedef struct { uint64_t jobs, enabled, bytes; } lg_index_totals_t;
lg_err_t lg_index_totals(lg_index_t *ix, lg_index_totals_t *out);
lg_err_t lg_index_totals_scan(lg_index_t *ix, lg_index_totals_t *out);

/*
 * Throughput counters: per adapter, claims and completions in two fixed-size rings kept in the index file (per-minute
 * for the last LG_TP_MINUTES minutes, per-hour for the last LG_TP_HOURS hours), bucketed by lg_now. Any number of
 * adapters is tracked: one index row each (name up to LG_TP_NAME_MAX bytes; longer names are not
 * counted), and each counter write deletes one neighboring row whose buckets have all expired, so the rows track the
 * adapters active in the last LG_TP_HOURS hours rather than every adapter that ever counted. Counters are advisory (a bucket is reset when its slot is reused); losing the index loses them.
 *  - lg_index_pend queues a count (kind LG_TP_*) that rides on the next row write of this handle (lg_index_note_graph),
 *    so it costs no txn of its own; LG_E_FULL when too many are queued (that count is dropped).
 *  - lg_index_claimed records a claim with the rotation state, one txn.
 */
#define LG_TP_MINUTES 60
#define LG_TP_HOURS 24
#define LG_TP_NAME_MAX LG_ADAPTER_NAME_MAX
enum { LG_TP_CLAIM = 0, LG_TP_DONE = 1 };
lg_err_t lg_index_pend(lg_index_t *ix, const char *adapter, int kind, uint32_t n);
lg_err_t lg_index_claimed(lg_index_t *ix, const char *adapter, int priority, const char *id);

typedef struct {
	char name[LG_TP_NAME_MAX + 1];
	uint32_t claims[LG_TP_MINUTES], done[LG_TP_MINUTES]; /* oldest bucket first; only the first nbuckets are used */
	uint64_t claims_total, done_total;
} lg_index_tp_ad_t;

typedef struct {
	int64_t start_us, step_us; /* start of the oldest bucket; bucket width */
	size_t nbuckets;
} lg_index_tp_win_t;

/* The adapters that counted anything in the last LG_TP_HOURS hours, in name order, one at a time (an adapter idle for longer
 * is left out, as if it had never counted: its buckets have all expired). Like the rows, the walk holds a read txn on the
 * index until it is closed. adapter NULL = all (a named one must outlive the walk); hourly picks the hour ring; since_us > 0
 * drops buckets that ended before it. *win is filled by the open. lg_index_tp_next returns 1 with the next adapter (valid
 * until the next call or the close), 0 at the end, -1 on an error (lg_index_tp_error). lg_index_tp_rewind starts the walk
 * again on the same txn, so a second pass sees the same adapters and counts (after an error it stays at the end). */
typedef struct lg_index_tp lg_index_tp_t;
lg_err_t lg_index_tp_open(lg_index_t *ix, const char *adapter, int hourly, int64_t since_us, lg_index_tp_win_t *win, lg_index_tp_t **out);
int lg_index_tp_next(lg_index_tp_t *it, const lg_index_tp_ad_t **ad);
void lg_index_tp_rewind(lg_index_tp_t *it);
lg_err_t lg_index_tp_error(const lg_index_tp_t *it);
void lg_index_tp_close(lg_index_tp_t *it);

/* next (user, role) pair of the row's access map; *off starts at 0; returns 0 at the end */
int lg_index_row_access_next(const lg_index_row_t *row, size_t *off, const char **user, const char **role);
/* whether the row says creds may open the job: the rule of lg_graph_access (no user: yes; with roles requested the user must
 * hold one of them, else any role). The row is a cache: a job opened for real is the final word. */
int lg_index_row_may_open(const lg_index_row_t *row, const lg_creds_t *creds);
/* next (adapter, query) entry of the row, when a claim could first take its work (lg_work_next's ready: 0 now, else
 * the soonest timeout of its active tasks, INT64_MAX never) and how many of its tasks are active; *off starts at 0;
 * returns 0 at the end */
int lg_index_row_next(const lg_index_row_t *row, size_t *off, const char **adapter, const char **query, int64_t *ready, uint32_t *active);
/* the row lists work for the adapter and query that is ready at `now` (an active task whose timeout has not passed is not) */
int lg_index_row_has_query(const lg_index_row_t *row, const char *adapter, const char *query, int64_t now);

#endif
