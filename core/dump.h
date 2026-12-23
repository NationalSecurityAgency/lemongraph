#ifndef LG_DUMP_H
#define LG_DUMP_H

#include <stddef.h>
#include <stdint.h>

#include "jwalk.h"
#include "job.h"
#include "stringify.h"

/* The dump document's version, in its header. A bare integer literal: tests splice LG_DUMP_VERSION_STR into documents. */
#define LG_DUMP_VERSION 1
#define LG_DUMP_VERSION_STR LG_STR(LG_DUMP_VERSION)

/*
 * Log-faithful job dump and restore ("lg-dump" version LG_DUMP_VERSION; layout in docs/FORMAT.md). The dump is one JSON array (here: one
 * jsb array, produced in chunks) that restores into a new job with identical log IDs, transaction boundaries and stamps, derived
 * properties, boundary, flows, their buffers and tasks (task IDs stay valid), and the same record kinds: a property version stored
 * as a splice is dumped as the splice. Nothing is renumbered: a restore that does not replay to the IDs it claims is
 * refused. The per-job hash seed is not dumped (string IDs are internal and may differ).
 *
 *   header   {"format":"lg-dump","version":LG_DUMP_VERSION,"job","created","modified","flags","keys","nodes","edges","end","boundary"}
 *            created/modified are microseconds since the Unix epoch; flags are the job's LG_JOB_* switches; keys is the
 *            job's key schema in its API form ({"nodes":[{"name","type","nullable"}...],"edges":[...]}); end is the
 *            next log ID (so the log holds IDs 1..end-1); nodes/edges are the live counts; boundary is the txn id after
 *            the job's initial input (lg_graph_txn_boundary; 0 = the job was never enabled) and must be one of the document's
 *            transactions (txn ids are 1, 2, ... in "x" order).
 *   ["x",stamp,[op,...]]   one element per transaction, in order; stamp is the transaction's time in microseconds since the
 *            Unix epoch (what a node's or edge's last change reads as `$last_modified`). An op is one log record, its ID implicit (the first record of
 *            the first transaction is 1, then consecutive): ["n",type,val], ["e",src,tgt,type,val], ["p",owner,key,val]
 *            (owner is a record ID, 0 = the job; val is the whole stored value), ["sp",owner,key,parent,[[gap,len,"base64"],...]]
 *            (a splice: the value of record `parent`, the current version of the same owner and key, with each region's
 *            len bytes, gap bytes past the end of the one before, replaced by its decoded payload; splice.h), ["d",target]. type, val and the property value are the
 *            stored JSON values; key is a string.
 *   ["f",name,{query,filter,limit,timeout_ms,enabled,autotask,current,pos,start,rev}]   one per flow (an adapter has one per query)
 *   ["q",name,query,[ID,...],pos]   one per record in a flow's buffer, oldest first (the matches beyond what claimed tasks took)
 *   ["k",{task,adapter,query,state,retries,timeout_ms,updated,claimed,adapters_rev,details,ids,pos}]   one per task (ids: each
 *       record's IDs; details: any JSON value or null; pos: each record's position)
 *   ["r",{seq,task,adapter,from,state,retries,pos_before,pos_after,stamp,claimed,details}]   one per report row, ascending seq (the
 *       audit trail; details optional, any JSON value)
 *   ["c",{seq,task,adapter,instance,retries,timeout_ms,claimed}]   one per claim row, ascending seq; instance is left out when the claim gave none
 *   ["end",{"txns","ops","flows","queued","tasks","reports","claims"}]   trailer; the counts must match what was read
 *
 * Restore validates what it stores: array values are sorted, repeat-free and scalars only, spliced results are
 * re-checked, and a splice must continue the same owner and key (BAD_ARG); a log that does not replay is DIVERGED.
 * Dump holds one read transaction for the whole stream (a slow reader pins old pages, as with a full-stream query).
 */

typedef struct lg_dump lg_dump_t;

/* Opens the job read-only (creds as for lg_job_open: denied and missing are both LG_E_NOT_FOUND) and snapshots it. LG_OK or the error. */
lg_err_t lg_dump_open(lg_t *lg, const char *id, const lg_graph_opts_t *opts, const lg_creds_t *creds,
                   lg_dump_t **out);
/* Appends the next piece of the answer (a prefix of one jsb document, the last piece ends it). On LG_OK, *more is 1 when
 * it appended something and 0 once the document is complete; on failure the dump is finished and *more is 0. */
lg_err_t lg_dump_next(lg_dump_t *e, lg_jbuf_t *out, int *more);
/* The same, truncated at the job's boundary: the initial input only (txns [1, boundary), then no flows and no tasks;
 * the header's end is where those txns end in the log). A never-enabled job has no boundary: its whole current log is the
 * initial input. */
lg_err_t lg_dump_open_initial(lg_t *lg, const char *id, const lg_graph_opts_t *opts, const lg_creds_t *creds,
                         lg_dump_t **out);
void lg_dump_free(lg_dump_t *e); /* aborts the transaction and closes the job; NULL is fine */

/* Builds a new job `id` (NULL generates one) from one dump document (jsb, ending in the document marker). With
 * restamp the new job's created and modified are now; otherwise both are kept from the dump. LG_OK, or: LG_E_BAD_ARG for a
 * malformed or inconsistent dump (detail on lg), LG_E_VERSION for any other format version (including an lg-export selection),
 * LG_E_EXISTS if the id is taken, LG_E_DIVERGED if the log does not replay to the recorded IDs and counts, or the usual
 * storage errors (LG_E_FULL at the per-job cap). Failure leaves no job behind. */
lg_err_t lg_job_restore(lg_t *lg, const char *id, const lg_graph_opts_t *opts, const void *doc, size_t len,
                        int restamp, char *idout);

/* lg_job_restore with `finish` run on the built job after its log is replayed and before it is synced and published; its
 * error (or LG_OK) is the restore's, and the job is discarded on error. */
typedef lg_err_t (*lg_restore_finish_t)(lg_graph_t g, void *ud);
lg_err_t lg_job_restore_with(lg_t *lg, const char *id, const lg_graph_opts_t *opts, const void *doc, size_t len,
                             int restamp, lg_restore_finish_t finish, void *ud, char *idout);

#endif
