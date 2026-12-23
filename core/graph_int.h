#ifndef LG_GRAPH_INT_H
#define LG_GRAPH_INT_H

/* Not installed: the graph layer's on-disk record format, job restore, the log-position view of txn ids and test hooks.
 * Core and the tests include this next to lg.h; embedders have no use for it. */

#include "db.h"
#include "jbuf.h"
#include "lg.h"

// the value as malloc'd JSON (lg_mem_free), or NULL (the cause is lg_graph_txn_last_error)
char *lg_graph_prop_json(lg_graph_txn_t txn, lg_prop_t *p, size_t *len);
/* stored value (a prop's val string ID) back to malloc'd JSON; NULL with last error LG_E_CORRUPT if the stored bytes are not valid jsb */
char *lg_graph_string_json(lg_graph_txn_t txn, lg_strid_t id, size_t *len);
// the job file's descriptor
int lg_graph_fd(lg_graph_t g);
// job timestamps read inside an open txn (lg_graph_times needs a txn-free thread)
lg_err_t lg_graph_txn_times(lg_graph_txn_t txn, int64_t *created, int64_t *modified);
// how ingest reports a write of $enabled, for the initial-input boundary (lg_graph_txn_boundary)
void lg_graph_txn_note_enabled(lg_graph_txn_t txn, int on);
// reads one key from many entities by its string id (from lg_graph_string_lookup, never 0), naming it once instead of hashing and looking it up each time
lg_prop_t *lg_graph_node_get_strid(lg_graph_txn_t txn, lg_node_t *node, lg_strid_t key, lg_txnid_t asof);
lg_prop_t *lg_graph_edge_get_strid(lg_graph_txn_t txn, lg_edge_t *edge, lg_strid_t key, lg_txnid_t asof);
// The earliest txn (before asof) whose stamp satisfies pred, or 0 in *first when none does; reads the txnlog in order,
// so it costs the number of txns scanned, not of records. Stamps need not be monotonic. Returns LG_OK or a storage error.
lg_err_t lg_graph_txn_stamp_first(lg_graph_txn_t txn, lg_txnid_t asof, int (*pred)(int64_t stamp_us, void *ud), void *ud, lg_txnid_t *first);
// lg_graph_roles_revoke on one complete jsb document
lg_err_t lg_graph_roles_revoke_jsb(lg_graph_txn_t txn, const void *jsb, size_t len);

// Records an argument error as the txn's last one without poisoning it (what a refused argument gets); returns c
lg_err_t lg_graph_txn_arg(lg_graph_txn_t txn, lg_err_t c);

// LG_OK when `obj` (a jsb object value) is acceptable as config roles {user: spelling}, else LG_E_BAD_ARG
lg_err_t lg_roles_validate(const void *obj, size_t len);
// meta.roles {user: spelling} -> the stored form {user: [role, ...]}; out gets the value without a document end
lg_err_t lg_roles_normalize(lg_jbuf_t *out, const uint8_t *v, size_t vn);

#define LG_GRAPH_SPLICE   0x4 // on-disk only: a property version stored as a byte splice of its parent; lg_graph_entry reports it as LG_GRAPH_PROP

// The fields of a splice-kind property record (lg_prop_t.val == LG_VAL_SPLICE): the value of the version logged at `parent`
// with the regions (rn bytes at regs, encoded as splice.h describes) applied; regs is valid until the next write on the txn.
typedef struct { lg_logid_t pid; lg_strid_t key; lg_logid_t parent; const uint8_t *regs; size_t rn; } lg_splice_t;
// LG_OK, LG_E_NOT_FOUND if there is no such record, LG_E_BAD_ARG if id is not a splice record, or a storage error
lg_err_t lg_graph_prop_splice(lg_graph_txn_t txn, lg_logid_t id, lg_splice_t *sp);
// Job restore only (LG_GRAPH_TXN_RESTORE): logs one splice record exactly as given (regions encoded as splice.h describes).
// parent must be the current version of (owner, key); the regions must be well formed and lie inside it; the rebuilt value
// must be a valid stored value (sorted duplicate-free scalar arrays, no repeated keys) and the chain no longer than the
// writer allows. NULL with last error LG_E_BAD_ARG and *why set for those; other errors as the other writers.
lg_prop_t *lg_graph_prop_restore_splice(lg_graph_txn_t txn, lg_logid_t owner, const void *key, size_t klen, lg_logid_t parent, const uint8_t *regs,
                                 size_t rn, const char **why);

/* Flag for lg_graph_txn_begin (top-level write txns; nested ones inherit): a restore txn skips the derived-property
 * pass and leaves the job's `modified` time alone, so a replay of the log reproduces it exactly. Used by job restore. */
#define LG_GRAPH_TXN_RESTORE 0x40000000u
/* Restore txns only: the stamp (microseconds since the epoch) the txn is recorded with, as the dump carried it. */
lg_err_t lg_graph_txn_restore_stamp(lg_graph_txn_t txn, int64_t stamp_us);
/* Sets both timestamps (job restore only). LG_E_BAD_ARG (non-sticky) if modified < created. */
lg_err_t lg_graph_txn_restore_times(lg_graph_txn_t txn, int64_t created, int64_t modified);
/* Job restore only: stores the boundary read from a dump header (0 stores nothing). */
lg_err_t lg_graph_txn_restore_boundary(lg_graph_txn_t txn, lg_txnid_t end);

/* Test-only flag for lg_graph_txn_begin (top-level write txns; nested ones inherit): the raw property setters do not assert that the
 * values they store are canonical arrays (see lg_graph_set_json). For tests of defensive behavior; never set in production. */
#define LG_GRAPH_TXN_NONCANONICAL 0x20000000u

// test hook: replace the string-intern hash (NULL restores XXH3-64) so tests can force collisions; call right after open
void lg_graph_set_hash_for_test(lg_graph_t g, uint64_t (*fn)(const void *data, size_t len, uint64_t seed));

// The redo step after LG_E_AGAIN on a graph: lg_err_grow (lg_error_int.h) for g's map.
lg_err_t lg_graph_regrow(lg_graph_t g, int *tries);
// Runs step until it stops reporting LG_E_AGAIN (the map is full), growing the map between tries; the step redoes its whole
// transaction. Returns step's last result, or the grow's error (LG_E_FULL at the cap or after LG_GROW_TRIES grows).
lg_err_t lg_graph_redo(lg_graph_t g, lg_err_t (*step)(void *ud), void *ud);

/* The string id the value v (not null) of key field `field` of nodes (edges 0) or edges is stored as, read-only: 0 in *id
 * when no node or edge has ever had it. LG_E_BAD_ARG (non-sticky) when the field cannot hold it. */
lg_err_t lg_graph_key_strid(lg_graph_txn_t txn, int edges, size_t field, const lg_keyval_t *v, lg_strid_t *id);

// The log id of the first record of txn `asof`, which is where "as of asof" ends in the log; 0 is the present (asof 0, past the
// newest txn, or the open write txn's pending id with nothing pending). Never fails: on a read error it gives 0 with the error on
// the txn. Everything position-like a caller holds is a txn id; this is for the layers that walk the log itself.
lg_logid_t lg_graph_asof_log(lg_graph_txn_t txn, lg_txnid_t asof);
// The log range [*start, *end) of txn t (end for the open write txn's pending id is the log's end so far). LG_E_NOT_FOUND if there
// is no such txn.
/* Details store (core/detail.c encodes the values): an append-only table of byte strings, each distinct one stored once
 * and named by an id from 1. put interns data (write txns only; LG_OK and *id, else the txn's failure); get returns the
 * stored bytes (valid for the txn) and their length, or NULL with a failure recorded on txn (an id that was never handed
 * out is corruption). */
lg_err_t lg_graph_detail_put(lg_graph_txn_t txn, const void *data, size_t len, uint64_t *id);
const void *lg_graph_detail_get(lg_graph_txn_t txn, uint64_t id, size_t *len);
lg_err_t lg_graph_txn_log_range(lg_graph_txn_t txn, lg_txnid_t t, lg_logid_t *start, lg_logid_t *end);
// How many txns exist counting the open write txn's work as one (lg_graph_txn_next_id - 1 in a read txn, or in a write txn that has
// logged nothing since its last split). For the layers that look at the whole write txn, such as the live view a query takes.
lg_txnid_t lg_graph_txn_count(lg_graph_txn_t txn);
// The id the next log record gets (one past the last).
lg_logid_t lg_graph_log_next_id(lg_graph_txn_t txn);

// consistent copy of the whole graph written to fd (blocking, same process, no helper thread)
lg_err_t lg_graph_snapshot_to_fd(lg_graph_t g, int fd, int compact);

/* the longest adapter name, in bytes: it keys flows, open tasks, throughput counters and the job's adapter names */
#define LG_ADAPTER_NAME_MAX 255
#define LG_JOB_FLAGS_ALL        3u
// the size of the graph's storage in bytes (the file's size)
lg_err_t lg_graph_size(lg_graph_t g, size_t *size);
// A cheap change stamp for the graph's storage, a memory read that opens no transaction: two calls that return different
// values mean something committed in between (from any process). Equal values mean nothing did. The converse is "maybe":
// it can also move for work that left no change. Not a txn id; use lg_graph_txn_next_id for those.
lg_err_t lg_graph_stamp(lg_graph_t g, uint64_t *stamp);
// job timestamps, microseconds since the Unix epoch (UTC, from the lg_t clock); modified only moves forward
// and is updated inside every write commit.
lg_err_t lg_graph_times(lg_graph_t g, int64_t *created, int64_t *modified);
/* The job's initial-input boundary: the txn after the first write txn that set $enabled true (derive's records
 * included), so the initial input is what the graph holds as of *end. 0 until then. Set once by the outermost
 * commit and never moved. */
lg_err_t lg_graph_txn_boundary(lg_graph_txn_t txn, lg_txnid_t *end);
// Where the graph will stand once the open write txn commits: next_id, plus one when the txn has logged something (equal to
// lg_graph_txn_next_id on a read txn and on a write txn that has written nothing). The position a writer reports back, so the
// next conditional write can apply only if nothing else committed since. 0 on failure.
lg_txnid_t lg_graph_txn_end_id(lg_graph_txn_t txn);
// nodes/edges whose leading fields equal k[0..nk), 1 <= nk <= the schema's field count (a seek on the key index). Later
// fields have no index; filter them while reading.
lg_graph_iter_t lg_graph_nodes_prefix(lg_graph_txn_t txn, const lg_keyval_t *k, size_t nk, lg_txnid_t asof);
lg_graph_iter_t lg_graph_edges_prefix(lg_graph_txn_t txn, const lg_keyval_t *k, size_t nk, lg_txnid_t asof);
// the edges of a node just before log entry `before` (nonzero) was written, in either direction: those created and not yet deleted by then, even inside the same txn
lg_graph_iter_t lg_graph_node_edges_before(lg_graph_txn_t txn, lg_node_t *node, lg_logid_t before);
// The log ids of every version of the property `key` (a string id) of the owner `pid` logged before asof, oldest first: the live
// one, the ones later versions or a deletion replaced, and the ones a deleted owner took with it. lg_graph_prop reads one (its
// `next` says what ended it). *ids is malloc'd (lg_mem_free), NULL when *n is 0.
lg_err_t lg_graph_prop_versions(lg_graph_txn_t txn, lg_logid_t pid, lg_strid_t key, lg_txnid_t asof, lg_logid_t **ids, size_t *n);
lg_err_t lg_graph_string_lookup(lg_graph_txn_t txn, lg_strid_t *id, void const *data, const size_t len);
lg_err_t lg_graph_string_resolve(lg_graph_txn_t txn, lg_strid_t *id, void const *data, const size_t len);
// Whether user (NULL: unscoped, always) may open the job: with roles, the user holds one of them; without, any role. held
// (NULL, or nroles bytes) gets 1 for each requested role the user holds. LG_OK, LG_E_FORBIDDEN, or a read error.
lg_err_t lg_graph_access(lg_graph_txn_t txn, const void *user, size_t ulen, const void *const *roles, const size_t *rlens, size_t nroles,
                         unsigned char *held);
/* the LG_JOB_* switches this job was created with */
lg_err_t lg_graph_job_flags(lg_graph_txn_t txn, unsigned *flags);
/* the parsed fields of the nodes (edges = 0) or edges list: returns the count, *fl points at the graph's own array (valid for the life of the graph) */
size_t lg_graph_key_fields(lg_graph_txn_t txn, int edges, const lg_keyfield_t **fl);

#endif
