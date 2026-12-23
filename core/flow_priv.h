#ifndef LG_FLOW_PRIV_H
#define LG_FLOW_PRIV_H

/* Not installed: what flow.c, task.c, task_ops.c and audit.c share. flow.c is the base (adapter ids, flow records and
 * config, the record buffer, the value parsers); task.c builds on it (task records, the work walk, reads, listing, task
 * dump and restore), then audit.c (the report and claim logs) and task_ops.c (claim, post, finish, update, touch, delete,
 * which write them). */

#include "vint.h"
#include "flow.h"
#include "flow_int.h"
#include "graph_int.h"
#include "lgql.h"
#include "lgutil.h"
#include "static_assert.h"

#define NSTATES 6

#define NAME_MAX_LEN LG_ADAPTER_NAME_MAX

// only an active or retry task has an open entry: no claim, work count or timeout ever looks at a task in another state (idle is parked, void is set aside)
static inline int is_open(unsigned st){ return st == LG_TASK_ACTIVE || st == LG_TASK_RETRY; }

static inline lg_t *txn_lg(lg_graph_txn_t txn){ return lg_graph_lg(lg_graph_txn_graph(txn)); }

/* ---------------------------------------------------------------- flow records */

/*
 * A flow is one (adapter, query). Its record is keyed by the adapter's id (see flow.c) and the flow's `fid` (a varint; unique
 * within the adapter, handed out in creation order), so an adapter's flows sit together and a long query never has to
 * fit in a key. One of an adapter's flows is current: the one its config names as its query (see flow.c).
 */
/* in memory only: a record is stored as varints (flow_put, flow_decode), and the fid is the key's */
typedef struct {
	uint64_t fid;
	uint64_t pos;  /* the first txn the stream has not been read from yet */
	uint64_t qseq; /* the sequence the next buffered record gets */
	uint64_t nq;   /* records in the buffer */
	uint32_t timeout_ms, limit, qlen, flen;
	uint64_t start; /* where the flow was made or last rewound to */
	uint64_t rev;   /* the $adapters $updateID its settings last changed in (what a task built from it records) */
	uint8_t enabled, autotask; /* autotask: the stream past `pos` makes tasks; buffered records and injected tasks are served either way */
	uint8_t current;           /* the adapter's query: the flow a new query takes its settings and position from; at most one per adapter */
} flow_hdr_t;

typedef struct {
	uint32_t aid;
	char *name;
	flow_hdr_t h;
	flow_hdr_t was;               /* h as loaded: a config write compares to see which settings changed */
	uint8_t dirty, fresh, refilter, clear; /* config write: to store; made by it; its filter changed; its position moved, so drop buffer */
	char *query, *filter; /* NUL terminated copies */
	lg_ql_t *lq;
} flow_t;

typedef struct { flow_t *v; size_t n; } flows_t;

#define FKEY_MAX (LG_AID_MAX + VINT_MAX)

// the longest timeout (4e6 s, about 46 days) in ms, so an expiry time (a microsecond count) stays far from overflowing
#define TIMEOUT_MS_MAX 4000000000u

#define OPEN_NEVER INT64_MAX
/*
 * An open entry is keyed by the adapter id, the time from which the task may be handed out (a varint) and the task's
 * 16-byte id, so an adapter's open tasks come in the order they become claimable; its value is the task's query.
 * open_entry splits one whose adapter id takes the first pl bytes of the key: 0 when it is not one.
 */
static inline int open_entry(const void *key, size_t kn, size_t pl, const void *data, size_t dn, int64_t *ready,
                             const uint8_t **tid, const char **query, size_t *qn){
	const uint8_t *p = (const uint8_t *)key + pl, *end = (const uint8_t *)key + kn;
	uint64_t x;
	if(kn < pl || !vint_get(&p, end, &x) || x > INT64_MAX || end - p != 16)
		return 0;
	if(ready)
		*ready = (int64_t)x;
	if(tid)
		*tid = p;
	*query = data;
	*qn = dn;
	return 1;
}

/* ---------------------------------------------------------------- tasks */

/*
 * A task is two adjacent rows of the task table, keyed by its 16-byte id and a row type (task_store, task_decode). The
 * header changes with every claim, touch and result, so it holds only the small fields: varints and the query. The details
 * (any JSON value an adapter attached) are in the detail table (core/detail.h), shared with the audit row of the result that
 * gave them, and the header names them by id. The records are written once, when the task is made. Sharing the id prefix
 * keeps a task in one place: one tree, usually one leaf page.
 */
#define TASK_KEY_LEN 16      /* the id; a row's key is that and the row type */
#define TASK_ROW_KEY_LEN 17
enum { TASK_ROW_HDR, TASK_ROW_REC };

typedef struct {
	uint8_t state;
	uint64_t detail; /* the details' id in the detail table, 0 for none (task_store sets it from details) */
	uint32_t timeout_ms, nrec, width, nids, aid, qlen, retries; /* retries: times the task was handed out again */
	                                                            /* width: IDs per record, the same for each; nids = nrec * width */
	int64_t updated;
	int64_t claimed; /* when the task was last handed out: set by the claim only, so unlike `updated` no client can move it */
	uint64_t claim;  /* that claim's row in the claim log (0: none), which the audit row of a result names */
	uint64_t rev;    /* adapters_rev: the $adapters $updateID its flow's settings were last changed in when the task was built */
} task_hdr_t;

/* a task holds nrec records of h.width IDs each: record i is ids[i * width ...] rendered as of pos[i], the state before that
 * txn: the end of the one the record matched in (or was injected in), so what a record says does not depend on when it is
 * claimed. ids and pos are only there when the task was loaded with its records (or built). */
typedef struct {
	task_hdr_t h;
	char *adapter, *query;  /* NUL terminated copies; adapter is the name of h.aid; query is the flow's when the task was made */
	uint8_t *details;       /* a jsb document (the value, then JSB_DOC_END), dn bytes; NULL when there are none */
	size_t dn;
	uint64_t *ids;
	lg_txnid_t *pos;
	size_t idcap, poscap;
	unsigned recs : 1;       /* ids and pos hold the records */
	unsigned recs_dirty : 1; /* task_store writes the records row */
	unsigned det_dirty : 1;  /* task_store sets h.detail from details */
	unsigned in_open : 1;    /* the open index has an entry for the task as stored, ready at open_at */
	int64_t open_at;
} task_t;

/* the newest of the records' positions, what the task's meta is read as of (0 for a task with no records) */
static inline lg_txnid_t task_newest(const task_t *t){
	lg_txnid_t m = 0;
	for(uint32_t i = 0; i < t->h.nrec; i++)
		if(t->pos[i] > m)
			m = t->pos[i];
	return m;
}

#define OKEY_MAX (LG_AID_MAX + VINT_MAX + TASK_KEY_LEN)

static inline int terminal(unsigned st){ return st == LG_TASK_DONE || st == LG_TASK_ERROR; }

extern const char *const STATE_NAME[NSTATES]; /* defined in task.c */
lg_err_t state_by_text(const void *s, size_t n, unsigned *out); // the state named by the n bytes at s: LG_E_BAD_ARG for none

/* flow.c */
size_t aid_put(uint8_t *buf, uint32_t aid);
size_t aid_get(const uint8_t *key, size_t kn, uint32_t *aid);
lg_err_t adapter_find(lg_graph_txn_t txn, const char *name, size_t n, uint32_t *aid);
lg_err_t adapter_make(lg_graph_txn_t txn, const char *name, size_t n, uint32_t *aid);
const char *adapter_name(lg_graph_txn_t txn, uint32_t id, size_t *n);
lg_err_t adapter_copy(lg_graph_txn_t txn, uint32_t aid, char **out);
size_t flow_key(uint32_t aid, uint64_t fid, uint8_t *buf);
void flow_free(flow_t *f);
void flows_free(flows_t *fs);
lg_err_t flow_decode(lg_graph_txn_t txn, flow_t *f, const void *key, size_t kn, const void *data, size_t dlen);
lg_err_t flow_put(lg_graph_txn_t txn, uint32_t aid, const flow_hdr_t *h, const char *query, const char *filter);
lg_err_t flows_load(lg_graph_txn_t txn, uint32_t aid, flows_t *fs);
flow_t *flows_find_n(const flows_t *fs, const char *query, size_t n);
int flow_serves(const flow_t *f);
flow_t *flows_current(const flows_t *fs);
flow_t *flows_select(const flows_t *fs, const char *query);
uint32_t us_to_ms(int64_t us);
lg_err_t secs_to_ms(double s, uint32_t *ms);
lg_err_t parse_num(const uint8_t *v, size_t n, double *out);
lg_err_t str_copy(const uint8_t *v, size_t n, char **out);
int flow_pending(lg_graph_txn_t txn, const flow_t *f);
int queue_seq(const uint8_t *key, size_t kn, size_t pl, uint64_t *seq);
size_t ids_put(uint8_t *p, const uint64_t *ids, size_t n);
lg_err_t ids_get(const uint8_t *p, size_t dn, uint64_t **ids, size_t *n);
/* a buffered record's row: its position (as task_t.pos), then its ids */
lg_err_t queue_push(lg_graph_txn_t txn, flow_t *f, const uint64_t *ids, size_t n, lg_txnid_t pos);
lg_err_t queue_get(const uint8_t *p, size_t dn, lg_txnid_t *pos, uint64_t **ids, size_t *n);
void queue_del(lg_graph_txn_t txn, uint32_t aid, uint64_t fid, const uint64_t *seqs, size_t n);
int in_list(const char *const *l, const char *s, size_t n);
lg_err_t top_object(const void *body, size_t len, const uint8_t **obj, size_t *on);
lg_err_t id_list(const uint8_t *v, size_t vn, uint64_t **out, size_t *n);
lg_err_t num_i64(const uint8_t *v, size_t n, int64_t *out);
lg_err_t num_u64(const uint8_t *v, size_t n, uint64_t *out, uint64_t max);

/* task.c */
lg_err_t task_new_id(lg_graph_txn_t txn, int64_t now, char tid[LG_TASK_ID_LEN + 1]);
void task_free(task_t *t);
/* the key of a task id: 1 when tid is one (a canonical UUID), else 0 */
int task_key(const char *tid, uint8_t k[TASK_KEY_LEN]);
/* a task from its header row (key and data, from the task table), with its details and, when recs, its records */
lg_err_t task_decode(lg_graph_txn_t txn, task_t *t, const void *key, size_t kn, const void *data, size_t dlen, int recs);
/* LG_E_NOT_FOUND for an id that is not one */
lg_err_t task_load(lg_graph_txn_t txn, const char *tid, task_t *t, int recs);
/* task_load for a caller that must be the task's adapter (adapter NULL: any): another adapter's task is LG_E_NOT_FOUND, as
 * the adapter routes answer for it */
lg_err_t task_load_for(lg_graph_txn_t txn, const char *tid, const char *adapter, task_t *t, int recs);
/* sets the details to the jsb value v (vn bytes, no document end), or clears them (v NULL) */
lg_err_t task_set_details(task_t *t, const uint8_t *v, size_t vn);
/* whether a selection or listing with `data` (LG_TASK_DATA_*) reads the tasks' records */
int sel_recs(const lg_task_sel_t *s, int data);
/* opens the task table in id order, after `after` when it is given (LG_E_BAD_ARG when it is not a task id), and task_tid gives
 * each row's id, 0 for the `after` row itself (skip) and for a key that is not a task id */
lg_err_t tasks_open(lg_graph_txn_t txn, struct iter_t *it, const char *after, uint8_t ak[TASK_KEY_LEN], int *skip);
int task_tid(const void *key, size_t kn, const uint8_t ak[TASK_KEY_LEN], int skip, char tid[LG_TASK_ID_LEN + 1]);
/* deletes the task's rows and its open entry */
void task_remove(lg_graph_txn_t txn, const char *tid, const task_t *t);
size_t open_key(uint32_t aid, int64_t ready, const char *tid, uint8_t *buf);
lg_err_t task_store(lg_graph_txn_t txn, const char *tid, task_t *t);
/* One flow's stream read ahead by lg_task_claim_prep on a read txn: txns [from, to) of the flow `fid` as it stood (its `rev`),
 * of a graph whose next txn was `end`; each match's kept IDs (ids[off .. off + n)) and the position it is rendered as of. */
typedef struct { lg_txnid_t pos; uint32_t off, n; } prep_match_t;
typedef struct {
	uint32_t aid;
	uint64_t fid, rev;
	lg_txnid_t from, to, end;
	uint64_t *ids;
	size_t nids, cap_ids;
	prep_match_t *m;
	size_t nm, cap_m;
} prep_flow_t;
struct lg_claim_prep {
	prep_flow_t *v;
	size_t n;
	int stale; /* a flow had moved on by the claim's write: read again */
};
/* The read ahead for f: whole txns from its bookmark until they hold the records a task of `limit` still needs after the
 * buffer, or the graph ends */
lg_err_t flow_prep(lg_graph_txn_t txn, flow_t *f, uint32_t limit, prep_flow_t *pf);
/* pf (NULL: none) is f's read ahead: the claim replays it instead of reading the stream, and reads in its write txn only the
 * txns committed after it. *stale = 1 (nothing written) when f is no longer where pf was read from. */
lg_err_t flow_build(lg_graph_txn_t txn, flow_t *f, uint32_t limit, int64_t now, const prep_flow_t *pf, task_t *t, int *found,
                    int *stale);
lg_err_t render_records(lg_graph_txn_t txn, const task_t *t, lg_jbuf_t *recs);
/* the task header element of t (with ctx: its job and priority), a closed object */
void task_head(lg_jbuf_t *out, const char *tid, const lg_task_ctx_t *ctx, const task_t *t);
int sel_match(const lg_task_sel_t *s, const char *tid, const task_t *t);
lg_err_t list_item(lg_graph_txn_t txn, const char *tid, const task_t *t, const lg_task_sel_t *sel, int data, lg_jbuf_t *out);

/* audit.c */
lg_err_t report_put(lg_graph_txn_t txn, const char *tid, const task_t *t, unsigned from, uint64_t before, uint64_t after, int64_t now, const uint8_t *details, size_t dn);
lg_err_t claim_put(lg_graph_txn_t txn, const char *tid, const task_t *t, const char *instance, uint64_t *seq); // *seq: the row

/* task_ops.c */
lg_err_t tasks_void_flow(lg_graph_txn_t txn, const char *adapter, const char *query);

#endif
