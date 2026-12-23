#ifndef LG_LGQL_INT_H
#define LG_LGQL_INT_H

#include "jsb.h"
#include "keys.h"
#include "lgql.h"
#include "regex.h"

/* compiled form shared by the compiler (lgql.c) and the matcher (lgql_match.c) */

/* operators, listed in evaluation order (cheap first) */
enum { LQ_ANY, LQ_EXISTS, LQ_ABSENT, LQ_TYPE, LQ_NTYPE, LQ_EQ, LQ_NE, LQ_LT, LQ_LE, LQ_GT, LQ_GE, LQ_RE, LQ_NRE };

/* set markers on a test's key (lq_test_t.mark): 0 is none */
enum { LQ_MK_ANY = 1, LQ_MK_NONE, LQ_MK_SET };

/* link from element i to element i+1: the arrow points from i toward i+1 */
enum { LQ_OUT = 1, LQ_IN = 2, LQ_BOTH = 3 };

/* virtual fields ($name); 0 is "not virtual" */
enum {
	VF_ID = 1, VF_SRCID, VF_TGTID, VF_LAST_MODIFIED, VF_UPDATEID,
	VF_EDGE_COUNT, VF_INBOUND_COUNT, VF_OUTBOUND_COUNT, VF_NEIGHBOR_COUNT,
	VF_EDGEIDS, VF_INBOUNDIDS, VF_OUTBOUNDIDS, VF_NEIGHBORIDS, VF_NEIGHBORS
};

/* lq_elem_t.is_edge of an element that is not a chain element: the gate meta() (tests resolve against the job's meta, see
 * lg_job_meta_view), and the throwaway element of a trailer item no element names (any virtual field parses) */
#define LQ_META (-2)
#define LQ_ANYELEM (-1)

/* a scalar as a jsb document: type byte, text, terminating 0xff */
typedef struct { uint8_t *p; size_t n; } lq_val_t;
typedef struct { char *k; size_t n; } lq_key_t;

typedef struct {
	int op, vf, mark; // mark: LQ_MK_*, the test is on the members of an array property; vf: virtual field named by path[0], else 0
	int kf;     // 1 + the index of the key field path[0] names on this element kind, else 0 ($neighbors: the node key field path[1] names)
	lq_key_t *path;
	size_t np;
	lq_val_t *vals; // EQ/NE: the set (on a key field, only literals the field can hold); LT..GE: exactly one
	size_t nv;      // @ (LQ_MK_SET): vals are sorted by the value order, and set is the array they make (type bytes and text, no terminators)
	uint8_t *set;
	size_t nset;
	unsigned mask; // TYPE/NTYPE: bit (type byte - JSB_OBJ)
	lg_re_t **re;  // RE/NRE: the alternatives
	size_t nre;
} lq_test_t;

typedef struct {
	int is_edge, keep, uniq, dir; // dir: link to the next element
	lq_test_t *t;
	size_t nt;
	int rank;
	size_t rank2;
	int ti_id;                 // index of the "$ID =" test, or -1
	int ti_key[LG_KEYS_MAX];   // per key field: index of an "=" test with a literal the field can hold, or -1
	size_t nlead;              // leading key fields with such a test (the seek prefix)
} lq_elem_t;

struct lg_lgql {
	lq_elem_t *e;
	size_t n, best;
	size_t nkeep;
	lq_elem_t meta;                             // the gate meta(): its tests only, valid when has_meta
	int has_meta, meta_keep;
	int cannot_match, uses_nbr;
	uint8_t *keys;                              // the job's key schema, compact form (core/keys.h)
	size_t keys_n;
	size_t nkf[2];                              // key fields of nodes [0] and edges [1]
};

// lg_ql_open without the log-range seed for $updateID and $last_modified bounds: a full scan (for tests and benchmarks)
lg_err_t lg_ql_open_plain(lg_graph_txn_t txn, const lg_ql_t *q, lg_txnid_t asof, lg_ql_budget_t *budget, lg_ql_iter_t **out);

#define LQ_TYPEBIT(b) (1u << ((b) - JSB_OBJ))

/* Like lg_ql_compile, for a query of one job's graph: the query may start with a gate meta(...) (see the grammar). The gate
 * is evaluated by lg_ql_meta, and a chain is searched only if it holds. Adapters' queries (flows) use lg_ql_compile, which
 * refuses meta(). */
lg_err_t lg_ql_compile_job(lg_t *lg, const char *query, const char *filter, const lg_ql_limits_t *limits, lg_graph_txn_t txn, lg_ql_t **out);
int lg_ql_has_meta(const lg_ql_t *q);            // does the query have a gate
int lg_ql_meta_kept(const lg_ql_t *q);           // does it return the meta (a gate without "@")
size_t lg_ql_nkeep(const lg_ql_t *q);            // kept (not "@") elements: at least 1
/* A match's projection: the ids of its kept elements, in order, written to out (room for lg_ql_nkeep). Their number. */
size_t lg_ql_project(const lg_ql_t *q, const uint64_t *ids, uint64_t *out);
int lg_ql_kept(const lg_ql_t *q, size_t i);      // is element i kept
int lg_ql_is_edge(const lg_ql_t *q, size_t i);   // is element i an edge
int lg_ql_cannot_match(const lg_ql_t *q);
/* The gate, as of txn `asof` (0 = the latest state; the same meaning as in lg_ql_open): *ok is 1 when the query has no gate or
 * its tests hold on the job's meta as clients read it (lg_job_meta_view: $updateID and $last_modified among its keys), else 0.
 * When it holds and the gate is kept (lg_ql_meta_kept) and rec is not NULL, that object is appended to rec as one jsb object
 * value (no document end). Each test counts one step against budget (may be NULL).
 * Returns LG_OK, LG_E_LIMIT (budget or deadline), LG_E_NOMEM or a storage error. */
lg_err_t lg_ql_meta(lg_graph_txn_t txn, const lg_ql_t *q, lg_txnid_t asof, lg_ql_budget_t *budget, int *ok, lg_jbuf_t *rec);
/* Every match containing at least one of the given nodes or edges (record IDs; each list sorted and unique) at an element
 * position that can hold it (a match is returned once per such position), at the state before txn `asof` (0 = the
 * latest state). */
lg_err_t lg_ql_open_scan(lg_graph_txn_t txn, const lg_ql_t *q, lg_txnid_t asof, const uint64_t *nodes, size_t nn,
                      const uint64_t *edges, size_t ne, lg_ql_budget_t *budget, lg_ql_iter_t **out);
/* *holds = 1 if the entities (one per element) all existed before txn `pos` (a position: 0 and 1 precede everything, so
 * 0) and satisfy their tests there, else 0. The links between them are not re-walked (an entity's endpoints never
 * change). Returns LG_OK or an error (LG_E_NOMEM, storage); *holds is 0 on error. */
lg_err_t lg_ql_holds(lg_graph_txn_t txn, const lg_ql_t *q, lg_txnid_t pos, const uint64_t *ids, int *holds);
/* Streaming mode: the matches, as of the state before txn `to`, that are new or changed since the state before txn
 * `from`: a match that did not hold then, or whose "=*" tests now see a different value. The range is the txns
 * [from, to); 0 and 1 for `from` mean "from the start", so everything matches; 0 for `to` means the end
 * (lg_graph_txn_next_id), and so does a `to` past it: the read goes as far as there is, and *next says how far. A transaction is
 * therefore never seen half-applied.
 * Matches come in search order (from each node and edge the range touched), each found once: a match holding several
 * touched entities is kept only from the first element position that holds one. *next (optional) receives `to` as
 * resolved, the position to resume from. Opening charges the budget a step per log record of the range, so a long run of
 * transactions with nothing the query reads still meets the budget and deadline. A caller that stops reading early has a
 * partial stream: it must not resume from *next. Storage errors are sticky on txn. */
lg_err_t lg_ql_open_stream(lg_graph_txn_t txn, const lg_ql_t *q, lg_txnid_t from, lg_txnid_t to, lg_ql_budget_t *budget,
                        lg_txnid_t *next, lg_ql_iter_t **out);
/* records the match's kept ids in s: 1 when they are new, 0 when s holds them already, -1 out of memory (or a query with
 * another number of kept elements than the cache was first used with) */
int lg_ql_seen_add(lg_ql_seen_t *s, const lg_ql_t *q, const uint64_t *ids);

#endif
