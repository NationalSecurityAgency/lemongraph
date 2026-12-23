#ifndef LG_H
#define LG_H

#include<inttypes.h>
#include<sys/types.h>

#include"lg_ctx.h"
#include"lg_error.h"
#include"keys.h"

// Flag for lg_graph_txn_begin and lg_graph_open: read only.
#define LG_RDONLY   0x0020000

/* the longest instance string a claim may give (docs/ADAPTERS.md): it names the adapter process that took the task and is kept once per job */
#define LG_INSTANCE_MAX 255

// log entry types
#define LG_GRAPH_DELETION 0x0
#define LG_GRAPH_NODE     0x1
#define LG_GRAPH_EDGE     0x2
#define LG_GRAPH_PROP     0x3

// edge directions
#define LG_GRAPH_DIR_IN   0x1
#define LG_GRAPH_DIR_OUT  0x2
#define LG_GRAPH_DIR_BOTH 0x3

/* Two kinds of id, both uint64_t. A lg_logid_t names a record in the append-only log (a node, edge, property version or
 * deletion) and is the identity of everything the graph holds. A lg_txnid_t names a write transaction: 1, 2, ... in commit
 * order, one per outermost commit that logged anything (lg_graph_txn_split ends one early). Every position an API takes or
 * returns is a txn id, so a caller can only ever see whole transactions. "As of T" (`asof`) shows the graph as it was
 * before txn T began; 0, and any T past the newest txn, is the present (inside a write txn, its unfinished work is hidden as of
 * lg_graph_txn_next_id and shown as of anything later). A cursor is the first txn not yet seen
 * (lg_graph_txn_next_id once caught up); a range [from, to) is half-open. */
typedef uint64_t lg_logid_t;
typedef uint64_t lg_txnid_t;
typedef uint64_t lg_strid_t;

typedef struct lg_graph_t * lg_graph_t;
typedef struct lg_graph_txn_t * lg_graph_txn_t;
typedef struct lg_graph_iter_t * lg_graph_iter_t;

typedef struct lg_entry_t lg_entry_t;
typedef struct lg_node_t lg_node_t;
typedef struct lg_edge_t lg_edge_t;
typedef struct lg_prop_t lg_prop_t;
// For deletions, the 'next' field points to the top-level entry that was the target of the delete.
// A deletion may cascade to several children, so `next` is not free to point at a later entry.
// `next` is a logID, like `id`: a record that has one was replaced or deleted by that record, in txn lg_graph_log_txnid(next).

struct lg_entry_t{
	lg_logid_t id;
	uint8_t is_new:1;
	uint8_t rectype:7;
	lg_logid_t next;
};

// A node's or edge's identity fields: key[i] is the string ID of field i of the job's key schema (core/keys.h); 0 is null.
// Nodes and edges read back from the graph carry as many as the schema lists for them (lg_graph_key_count); the first
// two are what the default schema calls type and value.
struct lg_node_t {
	lg_logid_t id;
	uint8_t is_new:1;
	uint8_t rectype:7;
	lg_logid_t next;
	lg_strid_t key[];
};

struct lg_edge_t {
	lg_logid_t id;
	uint8_t is_new:1;
	uint8_t rectype:7;
	lg_logid_t next;
	lg_logid_t src;
	lg_logid_t tgt;
	lg_strid_t key[];
};

struct lg_prop_t {
	lg_logid_t id;
	uint8_t is_new:1;
	uint8_t rectype:7;
	lg_logid_t next;
	lg_logid_t pid;
	lg_strid_t key;
	lg_strid_t val;
};


// lg_prop_t.val of a version stored as a splice: it has no scalar-table value, read it with lg_graph_prop_value
#define LG_VAL_SPLICE ((lg_strid_t)-1)

// A property's value bytes (a jsb document, trailing JSB_DOC_END included). p is NULL, n 0 for an unset value.
// p stays valid until the next write on the txn (or, if own is set, until lg_graph_pv_free).
typedef struct { const uint8_t *p; size_t n; void *own; } lg_pv_t;
// LG_OK, else the error (also recorded against the txn). Current values are read in place; an older version of a
// spliced property is rebuilt from its checkpoint, so as-of reads cost a bounded number of splices.
lg_err_t lg_graph_prop_value(lg_graph_txn_t txn, lg_prop_t *p, lg_pv_t *pv);
void lg_graph_pv_free(lg_pv_t *pv);

// zero fields select defaults: 1 GiB of map headroom beyond the file, no size cap, LMDB reader default
typedef struct {
	size_t pad_size; // map is kept at least this far ahead of the file; multiple of the page size
	size_t max_size; // per-job cap on the map (and so the file); 0 = unlimited
	unsigned int job_flags; // LG_JOB_* switches, honored only when the graph is created
	const void *keys;       // the key schema in compact form (core/keys.h), honored only when the graph is created; NULL = default.
	                        // An existing graph keeps its stored schema; a supplied one that differs logs a warning.
	size_t keys_len;
	unsigned int sync;      // LG_SYNC_*: how commits reach the disk
	unsigned int max_readers; // reader slots (one per concurrent read txn across all processes); 0 = LMDB default (126).
	                          // Fixed in the lock file by whichever process creates it; later openers' values are ignored.
	unsigned int mode;        // permission bits of a newly created file (before the umask); 0 = 0660
} lg_graph_opts_t;

// Open flags (zero: read-write, the graph must exist). LG_RDONLY is shared with the txn flags.
#define LG_OPEN_CREATE 0x1u // create the graph if it does not exist
#define LG_OPEN_EXCL   0x2u // with CREATE: fail with LG_E_EXISTS if it does exist

// Durability of write transactions. COMMIT (the default) has LMDB sync on every commit. LAZY and NONE open the job
// unsynced; LAZY is for hosts that flush afterwards (lg_job_sync), NONE never flushes. A crash can then
// lose recent transactions, and on filesystems that reorder writes, damage the file.
#define LG_SYNC_COMMIT 0u
#define LG_SYNC_LAZY   1u
#define LG_SYNC_NONE   2u

// Per-job switches, fixed at creation (zero keeps the default: depth/cost propagation on)
#define LG_JOB_NO_DEPTH         1u // no depth/cost propagation
#define LG_JOB_NO_AUDIT         2u // no audit or claim log rows (config.audit false); settings changes are still recorded

// opts may be NULL. On failure *out is NULL and lg's last error (lg_last_error) says why: LG_E_NOT_FOUND (no such graph),
// LG_E_EXISTS (LG_OPEN_EXCL), LG_E_VERSION (written by another format version), LG_E_CORRUPT, LG_E_BAD_ARG, ...
lg_err_t lg_graph_open(lg_t *lg, const char *path, unsigned int flags, const lg_graph_opts_t *opts, lg_graph_t *out);
// After a txn fails with LG_E_AGAIN (the map is full): abort it, call this, then redo the whole request. Returns LG_OK
// when the map grew, LG_E_FULL at the per-job cap, LG_E_BUSY if txns are still open.
lg_err_t lg_graph_grow(lg_graph_t g);
// *out is the new txn, or NULL on failure (LG_E_NOMEM, LG_E_READERS_FULL, LG_E_AGAIN, ...)
lg_err_t lg_graph_txn_begin(lg_graph_t g, lg_graph_txn_t parent, unsigned int flags, lg_graph_txn_t *out);
// First failure recorded against the txn (LG_OK if none); a txn with a recorded failure refuses to commit. Only storage
// and corruption failures are recorded this way; a refused argument is not (see lg_graph_txn_last_error).
lg_err_t lg_graph_txn_error(lg_graph_txn_t txn);
// The latest failure of any kind, argument errors included (LG_OK if none yet). It is what to read after a call that returns
// NULL or a count of 0: LG_E_NOT_FOUND-like misses leave it alone, a refused argument sets it, and it is only meaningful
// straight after a failure.
lg_err_t lg_graph_txn_last_error(lg_graph_txn_t txn);
lg_graph_t lg_graph_txn_graph(lg_graph_txn_t txn);
lg_t *lg_graph_lg(lg_graph_t g); // the context it was opened with (may be NULL)
/* Derived properties (depth/cost, see derive.h, per the job's LG_JOB_* flags) for everything written
 * since the last call. Run automatically by the outermost write commit; callable earlier to read the results. */
lg_err_t lg_graph_txn_derive(lg_graph_txn_t txn);
lg_err_t lg_graph_txn_commit(lg_graph_txn_t txn);
// frees the txn; close any iterators first
void lg_graph_txn_abort(lg_graph_txn_t txn);
void lg_graph_close(lg_graph_t g);

// fetch entities by logID
lg_entry_t *lg_graph_entry(lg_graph_txn_t txn, const lg_logid_t id);
lg_prop_t *lg_graph_prop(lg_graph_txn_t txn, const lg_logid_t id);
lg_node_t *lg_graph_node(lg_graph_txn_t txn, const lg_logid_t id);
lg_edge_t *lg_graph_edge(lg_graph_txn_t txn, const lg_logid_t id);

// The txn of the last change to an entry as of asof: its own record, a deletion, or any change to a property of it
// (a property deletion included). 0 on failure. This is the `$updateID` clients see. Entries changed in one txn share it.
lg_txnid_t lg_graph_update_id(lg_graph_txn_t txn, lg_txnid_t asof);
lg_txnid_t lg_graph_entry_update_id(lg_graph_txn_t txn, lg_entry_t *e, lg_txnid_t asof);
lg_txnid_t lg_graph_node_update_id(lg_graph_txn_t txn, lg_node_t *n, lg_txnid_t asof);
lg_txnid_t lg_graph_edge_update_id(lg_graph_txn_t txn, lg_edge_t *e, lg_txnid_t asof);
lg_txnid_t lg_graph_prop_update_id(lg_graph_txn_t txn, lg_prop_t *p, lg_txnid_t asof);

// The id the next txn will get: one past the newest finished txn, so 1 on an empty graph, and the position of a reader who has
// seen everything. What an open write txn has logged is not a txn yet (it becomes the txn with this id at commit, or when
// lg_graph_txn_split ends it), so a cursor taken inside one never passes work that is still being written. 0 on failure.
lg_txnid_t lg_graph_txn_next_id(lg_graph_txn_t txn);
// The txn that logged record id (the open write txn's pending id for an entry it has written); 0 if id was never logged.
lg_txnid_t lg_graph_log_txnid(lg_graph_txn_t txn, lg_logid_t id);

/* Ends the log segment written so far at this point inside an open outermost write txn: after the commit, readers see
 * the entries before and after as separate transactions, though they commit together or not at all.
 * Runs the derived-property pass first, so each segment carries its own derived records. A no-op when nothing was
 * logged since the last boundary. LG_E_BAD_ARG on a read or nested txn. */
lg_err_t lg_graph_txn_split(lg_graph_txn_t txn);
// Microseconds since the epoch at which txn t was stamped (0: no such txn). For the open write txn's pending id it is the
// stamp the txn will commit with. A txn split in two keeps one stamp.
int64_t lg_graph_txn_stamp(lg_graph_txn_t txn, lg_txnid_t t);
// The stamp of the last change to a node or edge as of asof: its own record, a deletion, or any change to a property of
// it, a property deletion included. This is the `$last_modified` clients see (`$updateID` is the txn
// lg_graph_entry_update_id gives). 0 on failure.
int64_t lg_graph_entry_stamp(lg_graph_txn_t txn, lg_entry_t *e, lg_txnid_t asof);
// A stamp as text, `YYYY-MM-DDTHH:MM:SS.ffffffZ`: UTC, fixed width, so strcmp orders stamps by time. out holds LG_STAMP_TEXT. Returns the length, or 0 (out empty) for a time whose text would not fit: a year outside 0000-9999.
#define LG_STAMP_TEXT 28
size_t lg_graph_stamp_text(int64_t stamp_us, char out[LG_STAMP_TEXT]);

// get properties: they belong to the job (the graph), a node or an edge, never to another property
lg_prop_t *lg_graph_get(lg_graph_txn_t txn, const void *key, size_t klen, lg_txnid_t asof);
lg_prop_t *lg_graph_node_get(lg_graph_txn_t txn, lg_node_t *node, const void *key, size_t klen, lg_txnid_t asof);
lg_prop_t *lg_graph_edge_get(lg_graph_txn_t txn, lg_edge_t *edge, const void *key, size_t klen, lg_txnid_t asof);

// set properties
lg_prop_t *lg_graph_set(lg_graph_txn_t txn, const void *key, size_t klen, const void *val, size_t vlen);
lg_prop_t *lg_graph_node_set(lg_graph_txn_t txn, lg_node_t *node, const void *key, size_t klen, const void *val, size_t vlen);
lg_prop_t *lg_graph_edge_set(lg_graph_txn_t txn, lg_edge_t *edge, const void *key, size_t klen, const void *val, size_t vlen);

/* Same, with the value given as one JSON document (any type), stored as jsb binary. Arrays are canonicalized exactly as a
 * request's merge does it: sorted by the value order, duplicates dropped, at any depth inside objects (a repeated object key
 * keeps its last value). Failures are argument errors that do not poison the txn: malformed JSON returns NULL with
 * lg_graph_txn_last_error LG_E_BAD_ARG; an array holding an object or array returns NULL with LG_E_BAD_ARG and the detail
 * "arrays may hold only scalars: <path>" on the lg (lg_last_error), as every other entry point refuses it. This is what makes
 * the stored-array invariant (docs/GRAPH.md) hold for embedders; LGQL's set markers rely on it.
 * The raw setters above store the bytes as given and trust the caller: a value that is a jsb array or object must already be
 * canonical (lg_value_check_stored). Sanitizer and LG_DEBUG builds abort if it is not, so a violation fails loudly in a test
 * build; release builds do not check. */
lg_prop_t *lg_graph_set_json(lg_graph_txn_t txn, const void *key, size_t klen, const void *json, size_t jlen);
lg_prop_t *lg_graph_node_set_json(lg_graph_txn_t txn, lg_node_t *node, const void *key, size_t klen, const void *json, size_t jlen);
lg_prop_t *lg_graph_edge_set_json(lg_graph_txn_t txn, lg_edge_t *edge, const void *key, size_t klen, const void *json, size_t jlen);

// unset properties. Like a write, an unset of a key starting with '$' is refused (last error LG_E_RESERVED_KEY, nothing is unset); a name that is not there is left alone.
void lg_graph_unset(lg_graph_txn_t txn, const void *key, size_t klen);
void lg_graph_node_unset(lg_graph_txn_t txn, lg_node_t *e, const void *key, size_t klen);
void lg_graph_edge_unset(lg_graph_txn_t txn, lg_edge_t *e, const void *key, size_t klen);

/*
 * Identity values. A key field's value is a jsb document (scalar text then the document byte, as the scalar table keeps
 * it); p == NULL is null, allowed only where the schema says the field is nullable. A string field must be a string
 * document and a boolean field the document for true or false. A number field takes any well-formed number and is
 * stored in canonical spelling (lg_value_canon_number), so 1, 1.0 and 1e0 name the same node. A value of the wrong kind
 * is LG_E_BAD_ARG (non-sticky), as is a count other than the schema lists.
 */
typedef struct { const void *p; size_t n; } lg_keyval_t;

// how many key fields nodes (edges = 0) or edges (edges = 1) have in this job
size_t lg_graph_key_count(lg_graph_txn_t txn, int edges);

// query node/edge: k[0..nk) are all the fields of the schema list, in order. An edge also matches on src and tgt.
lg_node_t *lg_graph_node_lookup(lg_graph_txn_t txn, const lg_keyval_t *k, size_t nk, lg_txnid_t asof);
lg_edge_t *lg_graph_edge_lookup(lg_graph_txn_t txn, lg_node_t *src, lg_node_t *tgt, const lg_keyval_t *k, size_t nk, lg_txnid_t asof);

// resolve node/edge
lg_node_t *lg_graph_node_resolve(lg_graph_txn_t txn, const lg_keyval_t *k, size_t nk);
lg_edge_t *lg_graph_edge_resolve(lg_graph_txn_t txn, lg_node_t *src, lg_node_t *tgt, const lg_keyval_t *k, size_t nk);

// count nodes/edges
size_t lg_graph_nodes_count(lg_graph_txn_t txn, lg_txnid_t asof);
size_t lg_graph_edges_count(lg_graph_txn_t txn, lg_txnid_t asof);

// delete any type of graph entity
lg_logid_t lg_graph_delete(lg_graph_txn_t txn, lg_entry_t *e);

// Iterators: close them before aborting or committing the txn
lg_graph_iter_t lg_graph_nodes(lg_graph_txn_t txn, lg_txnid_t asof);
lg_graph_iter_t lg_graph_edges(lg_graph_txn_t txn, lg_txnid_t asof);
lg_graph_iter_t lg_graph_node_edges_in(lg_graph_txn_t txn, lg_node_t *node, lg_txnid_t asof);
lg_graph_iter_t lg_graph_node_edges_out(lg_graph_txn_t txn, lg_node_t *node, lg_txnid_t asof);
lg_graph_iter_t lg_graph_node_edges(lg_graph_txn_t txn, lg_node_t *node, lg_txnid_t asof);
lg_graph_iter_t lg_graph_node_edges_dir(lg_graph_txn_t txn, lg_node_t *node, unsigned int direction, lg_txnid_t asof);
// the edges of a node whose first key field equals any of the nk values (each a document of that field's kind, or
// {NULL, 0} for null), in the order of a full adjacency read. NULL with no txn error means none match.
lg_graph_iter_t lg_graph_node_edges_dir_keys(lg_graph_txn_t txn, lg_node_t *node, unsigned int direction, const lg_keyval_t *k, size_t nk, lg_txnid_t asof);
size_t lg_graph_edge_first_ids(lg_graph_txn_t txn, const lg_keyval_t *k, size_t nk, lg_strid_t *ids);
lg_graph_iter_t lg_graph_node_edges_dir_ids(lg_graph_txn_t txn, lg_node_t *node, unsigned int direction, const lg_strid_t *ids, size_t n, lg_txnid_t asof);
lg_graph_iter_t lg_graph_props(lg_graph_txn_t txn, lg_txnid_t asof);
lg_graph_iter_t lg_graph_node_props(lg_graph_txn_t txn, lg_node_t *node, lg_txnid_t asof);
lg_graph_iter_t lg_graph_edge_props(lg_graph_txn_t txn, lg_edge_t *edge, lg_txnid_t asof);
lg_entry_t *lg_graph_iter_next(lg_graph_iter_t iter);
void lg_graph_iter_close(lg_graph_iter_t iter);

char *lg_graph_string(lg_graph_txn_t txn, lg_strid_t id, size_t *len);



/*
 * Access roles. The job keeps a graph-level property "roles": {"<user>": ["<role>", ...]}.
 * lg_graph_roles_set validates the shape (LG_E_BAD_ARG, non-sticky) and stores it as jsb with each user's roles sorted and without duplicates.
 * A job store open with creds (lg_job_open, job.h) checks the user against them: LG_E_FORBIDDEN is answered as not found
 * so existence is not leaked. No creds user is an unscoped caller and always allowed. With no roles requested the user must
 * hold at least one role; otherwise the user must hold any one of the requested roles.
 */
lg_err_t lg_graph_roles_set(lg_graph_txn_t txn, const void *json, size_t len);
/*
 * lg_graph_roles_revoke takes roles away: {"<user>": ["<role>", ...] | null}. A listed role is removed from that user,
 * null removes every role of the user, and a user left with no role is dropped from the map. A user or role the job
 * does not have is skipped, so a revocation can be repeated. LG_E_BAD_ARG (non-sticky) on a bad shape. It reads and writes
 * the roles inside the transaction, so it cannot lose a grant made by another writer. Access is checked when a job is
 * opened, so a handle that is already open keeps working; the next open by the user fails.
 */
lg_err_t lg_graph_roles_revoke(lg_graph_txn_t txn, const void *json, size_t len);
/* 1 if jsb (one complete document, trailing 0xff) has the roles shape */
int lg_graph_roles_valid(const void *jsb, size_t len);

/* the key schema this job was created with, in compact form (core/keys.h); *p stays valid until the txn ends */
lg_err_t lg_graph_keys(lg_graph_txn_t txn, const void **p, size_t *n);

#endif
