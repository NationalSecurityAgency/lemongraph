#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <stdio.h>
#include <string.h>
#include <unistd.h>

#include "change.h"
#include "dump.h"
#include "graph_int.h"
#include "flow_int.h"
#include "graph_sys.h"
#include "keys.h"
#include "lgutil.h"
#include "lg_error.h"
#include "lg_ctx_int.h"
#include "lg_error_int.h"
#include "merge.h"
#include "osal.h"
#include "splice.h"
#include "vint.h"

#define CHUNK       (64 * 1024)
#define TASK_PAGE   64
#define TAIL_BATCH  4096

/* ---------------------------------------------------------------- small jsb writers */

static void w_tag(lg_jbuf_t *b, const char *tag){
	lg_jbuf_byte(b, JSB_ARR);
	lg_w_str(b, tag, strlen(tag));
}

/* ---------------------------------------------------------------- base64 (payloads of splice records) */

static const char B64[] = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

static void w_b64(lg_jbuf_t *b, const uint8_t *p, size_t n){
	lg_jbuf_byte(b, JSB_STR);
	for(size_t i = 0; i < n; i += 3){
		uint32_t x = (uint32_t)p[i] << 16 | (i + 1 < n ? (uint32_t)p[i + 1] << 8 : 0) | (i + 2 < n ? p[i + 2] : 0);
		char q[4] = { B64[x >> 18], B64[x >> 12 & 63], i + 1 < n ? B64[x >> 6 & 63] : '=', i + 2 < n ? B64[x & 63] : '=' };
		lg_jbuf_add(b, q, 4);
	}
}

// standard alphabet, padded, canonical (the unused bits are zero). Appends to out; LG_OK or LG_E_BAD_ARG
static lg_err_t b64_decode(const uint8_t *s, size_t n, lg_jbuf_t *out){
	if(n % 4)
		return LG_E_BAD_ARG;
	for(size_t i = 0; i < n; i += 4){
		uint32_t x = 0;
		int pad = 0;
		for(int j = 0; j < 4; j++){
			const char *c = memchr(B64, s[i + j], 64);
			if(c && !pad){
				x = x << 6 | (uint32_t)(c - B64);
			}else if(s[i + j] == '=' && j >= 2 && i + 4 == n){
				pad++;
				x <<= 6;
			}else{
				return LG_E_BAD_ARG;
			}
		}
		if((pad == 2 && (x & 0xffff)) || (pad == 1 && (x & 0xff)))
			return LG_E_BAD_ARG;
		uint8_t q[3] = { (uint8_t)(x >> 16), (uint8_t)(x >> 8), (uint8_t)x };
		lg_jbuf_add(out, q, 3 - (size_t)pad);
	}
	return LG_OK;
}

/* ---------------------------------------------------------------- dump */

enum { X_HEAD, X_TXNS, X_CHANGES, X_FLOWS, X_QUEUE, X_TASKS, X_CLAIMS, X_REPORTS, X_END, X_DONE }; // a report names a claim

struct lg_dump {
	lg_t *lg;
	lg_graph_t g;
	lg_graph_txn_t txn;
	int phase, started;
	char id[LG_JOB_ID_MAX + 1];
	uint64_t nodes, edges, end;
	int64_t created, modified;
	unsigned flags;
	lg_jbuf_t keys; /* the key schema, API form */
	lg_logid_t cur, tend; /* next log ID to emit; end of the open transaction element (0 = none open) */
	lg_txnid_t boundary; /* the txn after the one that enabled the job (0 = never) */
	uint64_t ntxns, nops, nchanges, nflows, nqueued, ntasks, nreports, nclaims;
	uint64_t gafter, rafter, cafter; /* the last change txn / report / claim sequence written */
	int initial; /* a copy of the initial input only: the log up to the boundary, no flows, no tasks */
	char after[LG_TASK_ID_LEN + 1];
	uint8_t qafter[LG_QUEUE_KEY_MAX]; /* the last buffered record written, by key */
	size_t qafter_n;
	int more;
};

static lg_err_t stored_key(lg_graph_txn_t txn, lg_jbuf_t *b, lg_strid_t id){
	size_t n;
	const uint8_t *v = (const uint8_t *)lg_graph_string(txn, id, &n);
	if(!v)
		return lg_graph_txn_error(txn) ? lg_graph_txn_error(txn) : LG_E_CORRUPT;
	for(size_t i = 0; i < n; i++)
		if(v[i] >= JSB_OBJ)
			return LG_E_CORRUPT;
	lg_w_str(b, v, n);
	return LG_OK;
}

static lg_err_t dump_open(lg_t *lg, const char *id, const lg_graph_opts_t *opts, const lg_creds_t *creds,
                     int initial, lg_dump_t **out){
	*out = NULL;
	lg_dump_t *e = lg_mem_calloc(lg, sizeof *e);
	if(!e)
		return LG_E_NOMEM;
	e->lg = lg;
	e->initial = initial;
	lg_err_t r = lg_job_open(lg, id, LG_RDONLY, opts, creds, &e->g);
	if(r){
		lg_mem_free(e);
		return r;
	}
	lg_job_id_normalize(id, e->id);
	if((r = lg_graph_txn_begin(e->g, NULL, LG_RDONLY, &e->txn)))
		goto fail;
	if((r = lg_graph_txn_times(e->txn, &e->created, &e->modified)) ||
	   (r = lg_graph_job_flags(e->txn, &e->flags)) || (r = lg_graph_txn_boundary(e->txn, &e->boundary)))
		goto fail;
	const void *kc;
	size_t kn;
	if((r = lg_graph_keys(e->txn, &kc, &kn)) || (r = lg_keys_to_value(kc, kn, &e->keys)))
		goto fail;
	// the header's `end` is a log position: the count a restore checks its replay against
	e->end = lg_graph_log_next_id(e->txn);
	if(initial){
		if(e->boundary > lg_graph_txn_next_id(e->txn)){ // a boundary past the next transaction cannot be real
			r = LG_E_CORRUPT;
			goto fail;
		}
		const lg_logid_t cut = lg_graph_asof_log(e->txn, e->boundary); // 0: the boundary is the present
		if(cut)
			e->end = cut;
	}
	e->nodes = lg_graph_nodes_count(e->txn, initial ? e->boundary : 0);
	e->edges = lg_graph_edges_count(e->txn, initial ? e->boundary : 0);
	if((r = lg_graph_txn_error(e->txn)))
		goto fail;
	if(e->end < 1){
		r = LG_E_CORRUPT;
		goto fail;
	}
	e->cur = 1;
	e->phase = X_HEAD;
	*out = e;
	return LG_OK;
fail:
	lg_err_note(lg, r, "dump job");
	lg_dump_free(e);
	return r;
}

lg_err_t lg_dump_open(lg_t *lg, const char *id, const lg_graph_opts_t *opts, const lg_creds_t *creds,
                        lg_dump_t **out){
	return dump_open(lg, id, opts, creds, 0, out);
}

lg_err_t lg_dump_open_initial(lg_t *lg, const char *id, const lg_graph_opts_t *opts, const lg_creds_t *creds,
                         lg_dump_t **out){
	return dump_open(lg, id, opts, creds, 1, out);
}

void lg_dump_free(lg_dump_t *e){
	if(!e)
		return;
	if(e->txn)
		lg_graph_txn_abort(e->txn);
	if(e->g)
		lg_graph_close(e->g);
	free(e->keys.p);
	lg_mem_free(e);
}

static void head(lg_dump_t *e, lg_jbuf_t *b){
	lg_jbuf_byte(b, JSB_ARR);
	lg_jbuf_byte(b, JSB_OBJ);
	lg_w_key(b, "format");
	lg_w_str(b, "lg-dump", 7);
	lg_w_key(b, "version");
	lg_w_u64(b, LG_DUMP_VERSION);
	lg_w_key(b, "job");
	lg_w_str(b, e->id, strlen(e->id));
	lg_w_key(b, "created");
	lg_w_u64(b, (uint64_t)e->created);
	lg_w_key(b, "modified");
	lg_w_u64(b, (uint64_t)e->modified);
	lg_w_key(b, "flags");
	lg_w_u64(b, e->flags);
	lg_w_key(b, "keys");
	lg_jbuf_add(b, e->keys.p, e->keys.n);
	lg_w_key(b, "nodes");
	lg_w_u64(b, e->nodes);
	lg_w_key(b, "edges");
	lg_w_u64(b, e->edges);
	lg_w_key(b, "end");
	lg_w_u64(b, e->end);
	lg_w_key(b, "boundary");
	lg_w_u64(b, e->boundary);
	lg_jbuf_byte(b, JSB_OBJ_END);
}

static lg_err_t one_op(lg_dump_t *e, lg_jbuf_t *b){
	lg_graph_txn_t txn = e->txn;
	lg_entry_t *ent = lg_graph_entry(txn, e->cur);
	if(!ent)
		return lg_graph_txn_error(txn) ? lg_graph_txn_error(txn) : LG_E_CORRUPT;
	lg_err_t r = LG_OK;
	switch(ent->rectype){
	case LG_GRAPH_NODE: {
		lg_node_t *n = (lg_node_t *)ent;
		w_tag(b, "n");
		for(size_t i = 0, nk = lg_graph_key_count(txn, 0); !r && i < nk; i++)
			r = stored(txn, b, n->key[i]);
		break;
	}
	case LG_GRAPH_EDGE: {
		lg_edge_t *d = (lg_edge_t *)ent;
		w_tag(b, "e");
		lg_w_u64(b, d->src);
		lg_w_u64(b, d->tgt);
		for(size_t i = 0, nk = lg_graph_key_count(txn, 1); !r && i < nk; i++)
			r = stored(txn, b, d->key[i]);
		break;
	}
	case LG_GRAPH_PROP: {
		lg_prop_t *p = (lg_prop_t *)ent;
		if(LG_VAL_SPLICE == p->val){
			lg_splice_t sp = { 0 };
			w_tag(b, "sp");
			lg_w_u64(b, p->pid);
			if(!(r = stored_key(txn, b, p->key)) && !(r = lg_graph_prop_splice(txn, p->id, &sp))){
				lg_w_u64(b, sp.parent);
				lg_jbuf_byte(b, JSB_ARR);
				const uint8_t *q = sp.regs;
				lg_splice_region_t g;
				int m;
				while((m = lg_splice_next(&q, sp.regs + sp.rn, &g)) > 0){
					lg_jbuf_byte(b, JSB_ARR);
					lg_w_u64(b, g.gap);
					lg_w_u64(b, g.len);
					w_b64(b, g.pay, g.plen);
					lg_jbuf_byte(b, JSB_ARR_END);
				}
				lg_jbuf_byte(b, JSB_ARR_END);
				if(m < 0)
					r = LG_E_CORRUPT;
			}
			break;
		}
		w_tag(b, "p");
		lg_w_u64(b, p->pid);
		if(!(r = stored_key(txn, b, p->key)))
			r = stored_prop(txn, b, p);
		break;
	}
	case LG_GRAPH_DELETION:
		w_tag(b, "d");
		lg_w_u64(b, ent->next);
		break;
	default:
		r = LG_E_CORRUPT;
	}
	lg_mem_free(ent);
	lg_jbuf_byte(b, JSB_ARR_END);
	return r;
}

static lg_err_t step_txns(lg_dump_t *e, lg_jbuf_t *b, size_t start){
	if(e->cur >= e->end){
		e->phase = X_CHANGES;
		return LG_OK;
	}
	if(!e->tend){
		lg_logid_t start, t;
		lg_err_t r = lg_graph_txn_log_range(e->txn, e->ntxns + 1, &start, &t);
		if(r)
			return r;
		if(start != e->cur || t <= start || t > e->end)
			return LG_E_CORRUPT;
		int64_t stamp = lg_graph_txn_stamp(e->txn, e->ntxns + 1);
		if(stamp <= 0)
			return lg_graph_txn_error(e->txn) ? lg_graph_txn_error(e->txn) : LG_E_CORRUPT;
		e->tend = t;
		w_tag(b, "x");
		lg_w_u64(b, (uint64_t)stamp);
		lg_jbuf_byte(b, JSB_ARR);
		e->ntxns++;
	}
	while(e->cur < e->tend && b->n - start < CHUNK){
		lg_err_t r = one_op(e, b);
		if(r)
			return r;
		e->cur++;
		e->nops++;
	}
	if(e->cur == e->tend){
		lg_jbuf_byte(b, JSB_ARR_END);
		lg_jbuf_byte(b, JSB_ARR_END);
		e->tend = 0;
	}
	return LG_OK;
}

static lg_err_t step_flows(lg_dump_t *e, lg_jbuf_t *b){
	size_t n;
	lg_err_t r = lg_flow_dump(e->txn, b, &n);
	e->nflows = n;
	e->phase = X_QUEUE;
	return r;
}

static lg_err_t step_queue(lg_dump_t *e, lg_jbuf_t *b){
	size_t n, ln = e->qafter_n;
	uint8_t last[LG_QUEUE_KEY_MAX];
	lg_err_t r = lg_queue_dump(e->txn, e->qafter, e->qafter_n, TASK_PAGE, b, &n, last, &ln, &e->more);
	if(r)
		return r;
	e->nqueued += n;
	if(n){
		memcpy(e->qafter, last, ln);
		e->qafter_n = ln;
	}
	if(!e->more)
		e->phase = X_TASKS;
	return LG_OK;
}

static lg_err_t step_tasks(lg_dump_t *e, lg_jbuf_t *b){
	size_t n;
	char last[LG_TASK_ID_LEN + 1];
	lg_err_t r = lg_task_dump(e->txn, e->after[0] ? e->after : NULL, TASK_PAGE, b, &n, last, &e->more);
	if(r)
		return r;
	e->ntasks += n;
	if(n)
		memcpy(e->after, last, sizeof last);
	if(!e->more)
		e->phase = X_CLAIMS;
	return LG_OK;
}

// the change rows of the txns dumped (an initial copy's log ends at its boundary, and so do its rows)
static lg_err_t step_changes(lg_dump_t *e, lg_jbuf_t *b){
	size_t n;
	lg_err_t r = lg_change_dump(e->txn, e->gafter, e->ntxns, TASK_PAGE, b, &n, &e->gafter, &e->more);
	if(r)
		return r;
	e->nchanges += n;
	if(!e->more)
		e->phase = e->initial ? X_END : X_FLOWS;
	return LG_OK;
}

static lg_err_t step_reports(lg_dump_t *e, lg_jbuf_t *b){
	size_t n;
	lg_err_t r = lg_report_dump(e->txn, e->rafter, TASK_PAGE, b, &n, &e->rafter, &e->more);
	if(r)
		return r;
	e->nreports += n;
	if(!e->more)
		e->phase = X_END;
	return LG_OK;
}

static lg_err_t step_claims(lg_dump_t *e, lg_jbuf_t *b){
	size_t n;
	lg_err_t r = lg_claimlog_dump(e->txn, e->cafter, TASK_PAGE, b, &n, &e->cafter, &e->more);
	if(r)
		return r;
	e->nclaims += n;
	if(!e->more)
		e->phase = X_REPORTS;
	return LG_OK;
}

static void trailer(lg_dump_t *e, lg_jbuf_t *b){
	w_tag(b, "end");
	lg_jbuf_byte(b, JSB_OBJ);
	lg_w_key(b, "txns");
	lg_w_u64(b, e->ntxns);
	lg_w_key(b, "ops");
	lg_w_u64(b, e->nops);
	lg_w_key(b, "changes");
	lg_w_u64(b, e->nchanges);
	lg_w_key(b, "flows");
	lg_w_u64(b, e->nflows);
	lg_w_key(b, "queued");
	lg_w_u64(b, e->nqueued);
	lg_w_key(b, "tasks");
	lg_w_u64(b, e->ntasks);
	lg_w_key(b, "reports");
	lg_w_u64(b, e->nreports);
	lg_w_key(b, "claims");
	lg_w_u64(b, e->nclaims);
	lg_jbuf_byte(b, JSB_OBJ_END);
	lg_jbuf_byte(b, JSB_ARR_END);
	lg_jbuf_byte(b, JSB_ARR_END);
	lg_jbuf_byte(b, JSB_DOC_END);
}

lg_err_t lg_dump_next(lg_dump_t *e, lg_jbuf_t *b, int *more){
	*more = 0;
	if(e->phase == X_DONE)
		return LG_OK;
	size_t start = b->n;
	lg_err_t r = LG_OK;
	while(!r && e->phase != X_DONE && b->n - start < CHUNK){
		switch(e->phase){
		case X_HEAD:
			head(e, b);
			e->phase = X_TXNS;
			break;
		case X_TXNS:  r = step_txns(e, b, start); break;
		case X_CHANGES: r = step_changes(e, b); break;
		case X_FLOWS: r = step_flows(e, b); break;
		case X_QUEUE: r = step_queue(e, b); break;
		case X_TASKS: r = step_tasks(e, b); break;
		case X_REPORTS: r = step_reports(e, b); break;
		case X_CLAIMS: r = step_claims(e, b); break;
		case X_END:
			trailer(e, b);
			e->phase = X_DONE;
			break;
		}
		if(!r && b->err)
			r = LG_E_NOMEM;
	}
	if(r){
		lg_err_note(e->lg, r, "dump job");
		e->phase = X_DONE;
		return r;
	}
	*more = 1;
	return LG_OK;
}

/* ---------------------------------------------------------------- restore */

typedef struct { uint64_t txns, ops, changes, flows, queued, tasks, reports, claims, glast; } cnt_t; /* glast: the txn of the last change row restored */

typedef struct {
	lg_t *lg;
	const uint8_t *doc;
	size_t len;
	int restamp;
	unsigned dsync;
	unsigned flags;
	lg_jbuf_t keys; /* the key schema, compact form */
	uint64_t nodes, edges, end; /* end: the log position the replay must reach */
	lg_txnid_t boundary;
	int64_t created, modified;
	lg_jw_t w;     /* cursor: the next element */
	cnt_t c;
	uint64_t next; /* log ID the next replayed record must get */
	int phase;  /* 1 change rows, 2 flows, 3 buffered records, 4 tasks, 5 reports, 6 claims seen so far */
	lg_jbuf_t sc[LG_KEYS_MAX];
} imp_t;

#define BAD(im, fmt, ...) (lg_set_error((im)->lg, LG_E_BAD_ARG, "restore: " fmt, ##__VA_ARGS__), LG_E_BAD_ARG)

static int resource(lg_err_t r){
	switch(r){
	case LG_E_NOMEM: case LG_E_FULL: case LG_E_BUSY: case LG_E_READERS_FULL: case LG_E_INTERNAL: case LG_E_AGAIN:
		return 1;
	default:
		return 0;
	}
}

// r: the error behind it (0: none), kept when it is a resource error, so a read that failed is not taken for a log that differs
static lg_err_t diverged(imp_t *im, lg_err_t r, const char *what, uint64_t txn, uint64_t op){
	if(!r || r == LG_E_BAD_ARG || r == LG_E_RESERVED_KEY || !resource(r))
		r = LG_E_DIVERGED;
	lg_set_error(im->lg, r, "restore: %s (txn %" PRIu64 ", op %" PRIu64 ")%s", what, txn, op,
	             r == LG_E_DIVERGED ? ": the log does not replay to the recorded ids" : "");
	return r;
}

static lg_err_t get_u64(lg_jw_t *w, uint64_t max, uint64_t *out){
	const uint8_t *v;
	size_t n;
	return lg_jw_value(w, &v, &n) ? u64_parse(v, n, max, out) : LG_E_BAD_ARG;
}

static lg_err_t at_end(lg_jw_t *w){
	if(w->p >= w->end || *w->p != JSB_ARR_END)
		return LG_E_BAD_ARG;
	w->p++;
	return LG_OK;
}

/* at an element: consumes its opening and tag */
static lg_err_t elem_open(lg_jw_t *w, const uint8_t **tag, size_t *tn){
	if(w->p >= w->end || *w->p != JSB_ARR)
		return LG_E_BAD_ARG;
	w->p++;
	if(!lg_jw_value(w, tag, tn) || *tn < 1 || (*tag)[0] != JSB_STR)
		return LG_E_BAD_ARG;
	return LG_OK;
}

// the nk identity values of a node or edge op, in schema order; JSON null is a null field. LG_E_BAD_ARG if the op is
// malformed (no detail recorded), LG_E_NOMEM, else LG_OK
static lg_err_t op_keys(imp_t *im, lg_jw_t *w, size_t nk, lg_keyval_t *kv){
	for(size_t i = 0; i < nk; i++){
		const uint8_t *a;
		size_t an;
		if(!lg_jw_value(w, &a, &an))
			return LG_E_BAD_ARG;
		if(a[0] == JSB_NULL){
			kv[i] = (lg_keyval_t){ NULL, 0 };
			continue;
		}
		if(slice_doc(&im->sc[i], a, an))
			return LG_E_NOMEM;
		kv[i] = (lg_keyval_t){ im->sc[i].p, im->sc[i].n };
	}
	return LG_OK;
}

static lg_err_t parse_header(imp_t *im){
	if(im->len >= 3 && im->doc[im->len - 1] == JSB_DOC_END && im->doc[0] == JSB_OBJ){
		// the header line of a selective export (export.h)
		lg_jw_t h = { im->doc + 1, im->doc + im->len - 2, NULL };
		const uint8_t *k, *v;
		size_t kn, vn;
		while(lg_jw_member(&h, &k, &kn, &v, &vn) > 0)
			if(KEY_IS(k, kn, "format") && str_is(v, vn, "lg-export")){
				lg_set_error(im->lg, LG_E_VERSION, "restore: this is an lg-export selection, not an lg-dump (a selection has no history and cannot be restored)");
				return LG_E_VERSION;
			}
		return BAD(im, "not an lg-dump document");
	}
	if(im->len < 3 || im->doc[im->len - 1] != JSB_DOC_END || im->doc[0] != JSB_ARR)
		return BAD(im, "not an lg-dump document");
	lg_jw_t w = { im->doc + 1, im->doc + im->len - 1, NULL };
	if(w.p >= w.end || *w.p != JSB_OBJ)
		return BAD(im, "missing header");
	const uint8_t *hv;
	size_t hn;
	if(!lg_jw_value(&w, &hv, &hn))
		return BAD(im, "malformed header");
	lg_jw_t h = { hv + 1, hv + hn, NULL };
	const uint8_t *k, *v;
	size_t kn, vn;
	int m, seen = 0, ok = 0;
	uint64_t x = 0;
	while((m = lg_jw_member(&h, &k, &kn, &v, &vn)) > 0){
		int bit = 0;
		lg_err_t r = LG_OK;
		if(KEY_IS(k, kn, "format")){
			bit = 1;
			if(str_is(v, vn, "lg-export")){
				lg_set_error(im->lg, LG_E_VERSION, "restore: this is an lg-export selection, not an lg-dump (a selection has no history and cannot be restored)");
				return LG_E_VERSION;
			}
			ok = str_is(v, vn, "lg-dump");
		}else if(KEY_IS(k, kn, "version")){
			bit = 2;
			if(v[0] != JSB_NUM)
				return BAD(im, "bad header version");
			if(u64_parse(v, vn, UINT32_MAX, &x) || x != LG_DUMP_VERSION){ // any other number: not one this build reads
				lg_set_error(im->lg, LG_E_VERSION, "restore: unsupported dump version %.*s (this build reads %d)", (int)(vn - 1), (const char *)v + 1, LG_DUMP_VERSION);
				return LG_E_VERSION;
			}
		}else if(KEY_IS(k, kn, "job")){
			bit = 4;
			r = v[0] == JSB_STR ? LG_OK : LG_E_BAD_ARG;
		}else if(KEY_IS(k, kn, "created")){
			bit = 16;
			r = u64_parse(v, vn, INT64_MAX, &x);
			im->created = (int64_t)x;
		}else if(KEY_IS(k, kn, "modified")){
			bit = 32;
			r = u64_parse(v, vn, INT64_MAX, &x);
			im->modified = (int64_t)x;
		}else if(KEY_IS(k, kn, "flags")){
			bit = 64;
			r = u64_parse(v, vn, LG_JOB_FLAGS_ALL, &x);
			im->flags = (unsigned)x;
		}else if(KEY_IS(k, kn, "keys")){
			bit = 1024;
			char why[160];
			r = lg_keys_parse(v, vn, &im->keys, why, sizeof why);
			if(r == LG_E_BAD_ARG)
				return BAD(im, "header keys: %s", why);
			if(r)
				return lg_err_note(im->lg, r, "restore: header keys");
		}else if(KEY_IS(k, kn, "nodes")){
			bit = 128;
			r = u64_parse(v, vn, UINT64_MAX, &im->nodes);
		}else if(KEY_IS(k, kn, "edges")){
			bit = 256;
			r = u64_parse(v, vn, UINT64_MAX, &im->edges);
		}else if(KEY_IS(k, kn, "end")){
			bit = 512;
			r = u64_parse(v, vn, UINT64_MAX, &im->end);
			if(!r && !im->end)
				r = LG_E_BAD_ARG;
		}else if(KEY_IS(k, kn, "boundary")){
			bit = 2048;
			r = u64_parse(v, vn, INT64_MAX, &im->boundary);
		}else{
			return BAD(im, "unknown header member");
		}
		if(r || (seen & bit))
			return BAD(im, "bad header member");
		seen |= bit;
	}
	if(m < 0 || seen != 4087 || !ok || im->modified < im->created)
		return BAD(im, "bad or incomplete header");
	im->w = w;
	return LG_OK;
}

static lg_err_t resolve_fail(imp_t *im, lg_graph_txn_t txn, const char *what, uint64_t op){
	lg_err_t r = lg_graph_txn_error(txn);
	if(!r)
		r = lg_graph_txn_last_error(txn);
	return diverged(im, r, what, im->c.txns + 1, op);
}

static lg_entry_t *live_entry(lg_graph_txn_t txn, uint64_t id){
	lg_entry_t *e = lg_graph_entry(txn, id);
	if(e && e->next){
		lg_mem_free(e);
		return NULL;
	}
	return e;
}

// key = value on the node or edge own (NULL: the graph itself; the caller refuses any other owner), through the setter
// that owns the key's kind
static lg_prop_t *restore_set(lg_graph_txn_t txn, lg_entry_t *own, const void *k, size_t kn, const void *v, size_t vn){
	if(!own)
		return lg_graph_sys_key(k, kn) ? lg_graph_sys_set(txn, k, kn, v, vn) : lg_graph_set(txn, k, kn, v, vn);
	if(lg_graph_sys_entity_key(k, kn))
		return lg_graph_sys_entity_set(txn, own, k, kn, v, vn);
	switch(own->rectype){
	case LG_GRAPH_NODE: return lg_graph_node_set(txn, (lg_node_t *)own, k, kn, v, vn);
	case LG_GRAPH_EDGE: return lg_graph_edge_set(txn, (lg_edge_t *)own, k, kn, v, vn);
	default: return NULL; // the caller lets only a node or an edge own a property
	}
}

// a splice op's regions, [[gap, len, payload], ...] with the payload in base64, encoded as the record holds them in
// im->sc[0] (splice.h; lg_graph_prop_restore_splice checks them against the parent)
static lg_err_t splice_regions(imp_t *im, lg_jw_t *w, uint64_t opn){
	im->sc[0].n = 0;
	if(w->p >= w->end || *w->p++ != JSB_ARR)
		return BAD(im, "malformed splice op (txn %" PRIu64 ", op %" PRIu64 ")", im->c.txns + 1, opn);
	while(w->p < w->end && *w->p != JSB_ARR_END){
		uint64_t gap, len;
		const uint8_t *s;
		size_t sn;
		if(*w->p++ != JSB_ARR || get_u64(w, UINT64_MAX, &gap) || get_u64(w, UINT64_MAX, &len) || !lg_jw_value(w, &s, &sn) || s[0] != JSB_STR || at_end(w))
			return BAD(im, "malformed splice region (txn %" PRIu64 ", op %" PRIu64 ")", im->c.txns + 1, opn);
		im->sc[1].n = 0;
		if(b64_decode(s + 1, sn - 1, &im->sc[1]))
			return BAD(im, "splice payload is not canonical base64 (txn %" PRIu64 ", op %" PRIu64 ")", im->c.txns + 1, opn);
		uint8_t h[3 * VINT_MAX];
		lg_jbuf_add(&im->sc[0], h, lg_splice_put_head(h, gap, len, im->sc[1].n));
		lg_jbuf_add(&im->sc[0], im->sc[1].p, im->sc[1].n);
	}
	if(at_end(w))
		return BAD(im, "malformed splice op (txn %" PRIu64 ", op %" PRIu64 ")", im->c.txns + 1, opn);
	return im->sc[0].err || im->sc[1].err ? LG_E_NOMEM : LG_OK;
}

static lg_err_t apply_op(imp_t *im, lg_graph_txn_t txn, lg_jw_t *w, uint64_t opn){
	const uint8_t *tag, *a, *b;
	size_t tn, an, bn;
	if(elem_open(w, &tag, &tn))
		return BAD(im, "malformed op (txn %" PRIu64 ", op %" PRIu64 ")", im->c.txns + 1, opn);
	char t = tn == 2 ? (char)tag[1] : str_is(tag, tn, "sp") ? 'S' : 0;
	uint64_t id, id2;
	lg_err_t r = LG_OK;
	switch(t){
	case 'n': {
		lg_keyval_t kv[LG_KEYS_MAX];
		const size_t nk = lg_graph_key_count(txn, 0);
		if((r = op_keys(im, w, nk, kv)))
			return r == LG_E_BAD_ARG ? BAD(im, "malformed node op (txn %" PRIu64 ", op %" PRIu64 ")", im->c.txns + 1, opn) : r;
		lg_node_t *n = lg_graph_node_resolve(txn, kv, nk);
		if(!n)
			return resolve_fail(im, txn, "node", opn);
		if(!n->is_new || n->id != im->next)
			r = diverged(im, 0, "node", im->c.txns + 1, opn);
		lg_mem_free(n);
		break;
	}
	case 'e': {
		lg_keyval_t kv[LG_KEYS_MAX];
		const size_t nk = lg_graph_key_count(txn, 1);
		if(get_u64(w, UINT64_MAX, &id) || get_u64(w, UINT64_MAX, &id2) || (r = op_keys(im, w, nk, kv)))
			return r && r != LG_E_BAD_ARG ? r : BAD(im, "malformed edge op (txn %" PRIu64 ", op %" PRIu64 ")", im->c.txns + 1, opn);
		lg_node_t *s = id ? lg_graph_node(txn, id) : NULL, *d = id2 ? lg_graph_node(txn, id2) : NULL;
		if(!s || !d || s->next || d->next){
			r = diverged(im, lg_graph_txn_error(txn), "edge endpoint is not a live node", im->c.txns + 1, opn);
		}else{
			lg_edge_t *ed = lg_graph_edge_resolve(txn, s, d, kv, nk);
			if(!ed){
				r = resolve_fail(im, txn, "edge", opn);
			}else{
				if(!ed->is_new || ed->id != im->next)
					r = diverged(im, 0, "edge", im->c.txns + 1, opn);
				lg_mem_free(ed);
			}
		}
		lg_mem_free(s);
		lg_mem_free(d);
		break;
	}
	case 'p': {
		if(get_u64(w, UINT64_MAX, &id) || !lg_jw_value(w, &a, &an) || a[0] != JSB_STR || !lg_jw_value(w, &b, &bn))
			return BAD(im, "malformed property op (txn %" PRIu64 ", op %" PRIu64 ")", im->c.txns + 1, opn);
		if(an > 1 && a[1] == '$' && !(id ? lg_graph_sys_entity_key(a + 1, an - 1) : lg_graph_sys_key(a + 1, an - 1)))
			return BAD(im, "reserved property key (txn %" PRIu64 ", op %" PRIu64 ")", im->c.txns + 1, opn);
		lg_entry_t *own = id ? live_entry(txn, id) : NULL;
		lg_jbuf_t *vd = &im->sc[1];
		if(slice_doc(vd, b, bn)){
			r = LG_E_NOMEM;
		}else if(vd->n < 2 || lg_value_check_stored(vd->p, vd->n - 1)){
			r = BAD(im, "property value is malformed, or holds an unsorted or repeating array, a container in an array, or a repeated key (txn %" PRIu64 ", op %" PRIu64 ")", im->c.txns + 1, opn);
		}else if(id && !own){
			r = diverged(im, lg_graph_txn_error(txn), "property owner is not live", im->c.txns + 1, opn);
		}else if(own && own->rectype != LG_GRAPH_NODE && own->rectype != LG_GRAPH_EDGE){
			r = BAD(im, "property owner is not a node or an edge (txn %" PRIu64 ", op %" PRIu64 ")", im->c.txns + 1, opn);
		}else{
			lg_prop_t *p = restore_set(txn, own, a + 1, an - 1, vd->p, vd->n);
			if(!p){
				r = resolve_fail(im, txn, "property", opn);
			}else{
				if(!p->is_new || p->id != im->next)
					r = diverged(im, 0, "property", im->c.txns + 1, opn);
				lg_mem_free(p);
			}
		}
		lg_mem_free(own);
		break;
	}
	case 'S': {
		uint64_t parent;
		if(get_u64(w, UINT64_MAX, &id) || !lg_jw_value(w, &a, &an) || a[0] != JSB_STR || get_u64(w, UINT64_MAX, &parent))
			return BAD(im, "malformed splice op (txn %" PRIu64 ", op %" PRIu64 ")", im->c.txns + 1, opn);
		if(an > 1 && a[1] == '$' && !(id ? lg_graph_sys_entity_key(a + 1, an - 1) : lg_graph_sys_key(a + 1, an - 1)))
			return BAD(im, "reserved property key (txn %" PRIu64 ", op %" PRIu64 ")", im->c.txns + 1, opn);
		if((r = splice_regions(im, w, opn)))
			return r;
		lg_entry_t *own = id ? live_entry(txn, id) : NULL;
		if(id && !own){
			r = diverged(im, lg_graph_txn_error(txn), "property owner is not live", im->c.txns + 1, opn);
		}else if(own && own->rectype != LG_GRAPH_NODE && own->rectype != LG_GRAPH_EDGE){
			r = BAD(im, "property owner is not a node or an edge (txn %" PRIu64 ", op %" PRIu64 ")", im->c.txns + 1, opn);
		}else{
			const char *why = NULL;
			lg_prop_t *p = lg_graph_prop_restore_splice(txn, id, (void *)(a + 1), an - 1, parent, im->sc[0].p, im->sc[0].n, &why);
			if(!p){
				if(why)
					r = BAD(im, "%s (txn %" PRIu64 ", op %" PRIu64 ")", why, im->c.txns + 1, opn);
				else
					r = resolve_fail(im, txn, "splice", opn);
			}else{
				if(!p->is_new || p->id != im->next)
					r = diverged(im, 0, "splice", im->c.txns + 1, opn);
				lg_mem_free(p);
			}
		}
		lg_mem_free(own);
		break;
	}
	case 'd': {
		if(get_u64(w, UINT64_MAX, &id))
			return BAD(im, "malformed deletion op (txn %" PRIu64 ", op %" PRIu64 ")", im->c.txns + 1, opn);
		lg_entry_t *tg = id ? live_entry(txn, id) : NULL;
		if(!tg || tg->rectype == LG_GRAPH_DELETION){
			r = diverged(im, lg_graph_txn_error(txn), "deletion target is not live", im->c.txns + 1, opn);
		}else{
			lg_logid_t dl = lg_graph_delete(txn, tg);
			if(!dl)
				r = resolve_fail(im, txn, "deletion", opn);
			else if(dl != im->next)
				r = diverged(im, 0, "deletion", im->c.txns + 1, opn);
		}
		lg_mem_free(tg);
		break;
	}
	default:
		return BAD(im, "unknown op '%.*s' (txn %" PRIu64 ", op %" PRIu64 ")", (int)(tn - 1), (const char *)tag + 1, im->c.txns + 1, opn);
	}
	if(!r && at_end(w))
		r = BAD(im, "malformed op (txn %" PRIu64 ", op %" PRIu64 ")", im->c.txns + 1, opn);
	if(!r)
		im->next++;
	return r;
}

/* one "x" element = one transaction; the cursor is at the element */
static lg_err_t replay_x(imp_t *im, lg_graph_t g){
	lg_jw_t w = im->w;
	const uint8_t *tag;
	size_t tn;
	uint64_t stamp;
	if(elem_open(&w, &tag, &tn) || !str_is(tag, tn, "x") || get_u64(&w, INT64_MAX, &stamp) || !stamp || w.p >= w.end || *w.p != JSB_ARR)
		return BAD(im, "malformed transaction element");
	w.p++;
	lg_graph_txn_t txn;
	lg_err_t r = lg_graph_txn_begin(g, NULL, LG_GRAPH_TXN_RESTORE, &txn);
	if(r)
		return lg_err_note(im->lg, r, "restore: begin transaction");
	r = lg_graph_txn_restore_stamp(txn, (int64_t)stamp);
	uint64_t nops = 0;
	while(!r && w.p < w.end && *w.p != JSB_ARR_END){
		r = apply_op(im, txn, &w, nops + 1);
		if(!r)
			nops++;
	}
	if(!r && !nops)
		r = BAD(im, "transaction %" PRIu64 " is empty or truncated", im->c.txns + 1);
	if(!r && (at_end(&w) || at_end(&w)))
		r = BAD(im, "malformed transaction element");
	if(!r)
		r = lg_graph_txn_error(txn);
	if(!r && lg_graph_log_next_id(txn) != im->next)
		r = diverged(im, 0, "log position", im->c.txns + 1, nops);
	if(r){
		lg_graph_txn_abort(txn);
		return r;
	}
	if((r = lg_graph_txn_commit(txn))){
		if(!resource(r))
			r = diverged(im, r, "commit", im->c.txns + 1, nops);
		else
			lg_err_note(im->lg, r, "restore: commit transaction");
		return r;
	}
	im->c.txns++;
	im->c.ops += nops;
	im->w = w;
	return LG_OK;
}

static lg_err_t trailer_check(imp_t *im, lg_jw_t *w){
	const uint8_t *ov;
	size_t on;
	if(w->p >= w->end || *w->p != JSB_OBJ || !lg_jw_value(w, &ov, &on))
		return BAD(im, "malformed trailer");
	lg_jw_t o = { ov + 1, ov + on, NULL };
	const uint8_t *k, *v;
	size_t kn, vn;
	int m, seen = 0;
	uint64_t x = 0;
	static const char *const names[] = { "txns", "ops", "changes", "flows", "queued", "tasks", "reports", "claims" };
	const uint64_t want[] = { im->c.txns, im->c.ops, im->c.changes, im->c.flows, im->c.queued, im->c.tasks, im->c.reports, im->c.claims };
	enum { NAMES = sizeof names / sizeof *names };
	while((m = lg_jw_member(&o, &k, &kn, &v, &vn)) > 0){
		int i;
		for(i = 0; i < NAMES; i++)
			if(kn == strlen(names[i]) && !memcmp(k, names[i], kn))
				break;
		if(i == NAMES || (seen & (1 << i)) || u64_parse(v, vn, UINT64_MAX, &x))
			return BAD(im, "bad trailer member");
		if(x != want[i]){
			lg_set_error(im->lg, LG_E_BAD_ARG, "restore: trailer says %" PRIu64 " %s, the document holds %" PRIu64
			             " (truncated or edited)", x, names[i], want[i]);
			return LG_E_BAD_ARG;
		}
		seen |= 1 << i;
	}
	if(m < 0 || seen != (1 << NAMES) - 1)
		return BAD(im, "bad or incomplete trailer");
	return LG_OK;
}

/* flows, tasks and the closing bookkeeping; runs up to TAIL_BATCH elements in the open txn */
static lg_err_t tail_batch(imp_t *im, lg_graph_txn_t txn, int *done){
	lg_jw_t *w = &im->w;
	for(size_t n = 0; n < TAIL_BATCH; n++){
		const uint8_t *tag, *a, *b;
		size_t tn, an, bn;
		if(elem_open(w, &tag, &tn))
			return BAD(im, "malformed or truncated document (no trailer)");
		lg_err_t r = LG_OK;
		if(str_is(tag, tn, "g")){
			if(im->phase > 1 || !lg_jw_value(w, &a, &an))
				return BAD(im, "bad change element");
			im->phase = 1;
			if((r = lg_change_restore(txn, a, an, &im->c.glast))){
				if(r == LG_E_BAD_ARG)
					return BAD(im, "bad change element %" PRIu64, im->c.changes + 1);
				if(r == LG_E_DIVERGED)
					return diverged(im, 0, "change row", im->c.txns, 0);
				return lg_err_note(im->lg, r, "restore: restore change row");
			}
			im->c.changes++;
		}else if(str_is(tag, tn, "f")){
			if(im->phase > 2 || !lg_jw_value(w, &a, &an) || a[0] != JSB_STR || !lg_jw_value(w, &b, &bn))
				return BAD(im, "bad flow element");
			im->phase = 2;
			if((r = lg_flow_restore(txn, (const char *)a + 1, an - 1, b, bn))){
				if(r == LG_E_BAD_ARG)
					return BAD(im, "bad flow element %" PRIu64, im->c.flows + 1);
				return lg_err_note(im->lg, r, "restore: restore flow");
			}
			im->c.flows++;
		}else if(str_is(tag, tn, "q")){
			const uint8_t *c;
			size_t cn;
			uint64_t pos;
			if(im->phase > 3 || !lg_jw_value(w, &a, &an) || a[0] != JSB_STR || !lg_jw_value(w, &b, &bn) || b[0] != JSB_STR ||
			   !lg_jw_value(w, &c, &cn) || get_u64(w, UINT64_MAX >> 1, &pos))
				return BAD(im, "bad buffered record element");
			im->phase = 3;
			if((r = lg_queue_restore(txn, (const char *)a + 1, an - 1, (const char *)b + 1, bn - 1, c, cn, pos, im->end))){
				if(r == LG_E_BAD_ARG)
					return BAD(im, "bad buffered record element %" PRIu64, im->c.queued + 1);
				return lg_err_note(im->lg, r, "restore: restore buffered record");
			}
			im->c.queued++;
		}else if(str_is(tag, tn, "k")){
			if(im->phase > 4 || !lg_jw_value(w, &a, &an))
				return BAD(im, "bad task element");
			im->phase = 4;
			if((r = lg_task_restore(txn, a, an, im->end))){
				if(r == LG_E_BAD_ARG)
					return BAD(im, "bad task element %" PRIu64, im->c.tasks + 1);
				return lg_err_note(im->lg, r, "restore: restore task");
			}
			im->c.tasks++;
		}else if(str_is(tag, tn, "r")){
			if(im->phase > 6 || !lg_jw_value(w, &a, &an))
				return BAD(im, "bad report element");
			im->phase = 6;
			if((r = lg_report_restore(txn, a, an))){
				if(r == LG_E_BAD_ARG)
					return BAD(im, "bad report element %" PRIu64, im->c.reports + 1);
				return lg_err_note(im->lg, r, "restore: restore report");
			}
			im->c.reports++;
		}else if(str_is(tag, tn, "c")){
			if(im->phase > 5 || !lg_jw_value(w, &a, &an))
				return BAD(im, "bad claim element");
			im->phase = 5;
			if((r = lg_claimlog_restore(txn, a, an))){
				if(r == LG_E_BAD_ARG)
					return BAD(im, "bad claim element %" PRIu64, im->c.claims + 1);
				return lg_err_note(im->lg, r, "restore: restore claim");
			}
			im->c.claims++;
		}else if(str_is(tag, tn, "end")){
			if((r = trailer_check(im, w)))
				return r;
			uint64_t rows;
			if((r = lg_change_count(txn, &rows)))
				return lg_err_note(im->lg, r, "restore: count change rows");
			if(rows != im->c.changes)
				return diverged(im, 0, "the replayed log has change rows the document does not list", im->c.txns, 0);
			if(im->next != im->end || lg_graph_log_next_id(txn) != im->end)
				return diverged(im, 0, "end position differs from the header", im->c.txns, 0);
			if(lg_graph_nodes_count(txn, 0) != im->nodes || lg_graph_edges_count(txn, 0) != im->edges)
				return diverged(im, 0, "node/edge counts differ from the header", im->c.txns, 0);
			if(lg_graph_txn_count(txn) != im->c.txns)
				return diverged(im, 0, "txn count differs from the replay", im->c.txns, 0);
			if(im->boundary && (im->boundary < 2 || im->boundary > im->c.txns + 1))
				return BAD(im, "the boundary %" PRIu64 " is not a transaction of the document", im->boundary);
			if((r = lg_graph_txn_restore_boundary(txn, im->boundary)))
				return diverged(im, r, "boundary", im->c.txns, 0);
			int64_t c = im->created, m = im->modified;
			if(im->restamp)
				c = m = lg_now(im->lg);
			if((r = lg_graph_txn_restore_times(txn, c, m)))
				return diverged(im, r, "metadata", im->c.txns, 0);
			if(at_end(w) || at_end(w) || w->p != w->end)
				return BAD(im, "malformed or truncated document");
			*done = 1;
			return LG_OK;
		}else{
			return BAD(im, "unexpected element '%.*s' (elements must run x, g, f, q, k, r, c, end)", (int)(tn - 1), (const char *)tag + 1);
		}
		if(at_end(w))
			return BAD(im, "malformed element");
	}
	return LG_OK;
}

// a redoable step starts from the cursor and counters saved before its first try
typedef struct { imp_t *im; lg_graph_t g; lg_jw_t w; cnt_t c; int phase; uint64_t next; int done; } redo_t;

static redo_t redo_save(imp_t *im, lg_graph_t g){
	return (redo_t){ im, g, im->w, im->c, im->phase, im->next, 0 };
}

static void redo_rewind(const redo_t *rd){
	rd->im->w = rd->w;
	rd->im->c = rd->c;
	rd->im->phase = rd->phase;
	rd->im->next = rd->next;
}

static lg_err_t tail_attempt(void *ud){
	redo_t *rd = ud;
	imp_t *im = rd->im;
	redo_rewind(rd);
	rd->done = 0;
	lg_graph_txn_t txn;
	lg_err_t r = lg_graph_txn_begin(rd->g, NULL, LG_GRAPH_TXN_RESTORE, &txn);
	if(r)
		return lg_err_note(im->lg, r, "restore: begin transaction");
	r = tail_batch(im, txn, &rd->done);
	if(!r)
		r = lg_graph_txn_error(txn);
	if(r){
		lg_graph_txn_abort(txn);
		return r;
	}
	return (r = lg_graph_txn_commit(txn)) ? lg_err_note(im->lg, r, "restore: commit transaction") : LG_OK;
}

static lg_err_t run_tail(imp_t *im, lg_graph_t g){
	for(;;){
		redo_t rd = redo_save(im, g);
		lg_err_t r = lg_graph_redo(g, tail_attempt, &rd);
		if(r || rd.done)
			return r;
	}
}

static lg_err_t replay_attempt(void *ud){
	redo_t *rd = ud;
	redo_rewind(rd);
	return replay_x(rd->im, rd->g);
}

static lg_err_t build_restore(lg_graph_t g, imp_t *im, lg_restore_finish_t finish, void *ud){
	im->next = 1;
	for(;;){
		if(im->w.p >= im->w.end)
			return BAD(im, "malformed or truncated document (no trailer)");
		lg_jw_t peek = im->w;
		const uint8_t *tag;
		size_t tn;
		if(elem_open(&peek, &tag, &tn))
			return BAD(im, "malformed or truncated document");
		if(!str_is(tag, tn, "x"))
			break;
		redo_t rd = redo_save(im, g);
		lg_err_t r = lg_graph_redo(g, replay_attempt, &rd);
		if(r)
			return r;
	}
	lg_err_t r = run_tail(im, g);
	if(!r && finish)
		r = finish(g, ud);
	if(!r && im->dsync == LG_SYNC_COMMIT && lg_graph_fd(g) >= 0 && OSAL_FDATASYNC(lg_graph_fd(g)))
		r = lg_err_raise(im->lg, errno ? errno : EIO, "restore: sync job");
	return r;
}

lg_err_t lg_job_restore_with(lg_t *lg, const char *id, const lg_graph_opts_t *opts, const void *doc, size_t len,
                             int restamp, lg_restore_finish_t finish, void *ud, char *idout){
	imp_t im = { .lg = lg, .doc = doc, .len = len, .restamp = restamp };
	lg_err_t r;
	if(id && (r = lg_job_id_check(lg, id)))
		return r;
	if((r = parse_header(&im))){
		free(im.keys.p);
		return r;
	}
	lg_graph_opts_t o = { 0 };
	if(opts)
		o = *opts;
	im.dsync = o.sync;
	o.sync = LG_SYNC_NONE; /* flushed once at the end instead of per transaction */
	o.job_flags = im.flags;
	o.keys = im.keys.p;
	o.keys_len = im.keys.n;
	lg_job_new_t *nj;
	if(!(r = lg_job_new(lg, id, &o, &nj))){
		if((r = build_restore(lg_job_graph(nj), &im, finish, ud)))
			lg_job_discard(nj);
		else
			r = lg_job_publish(nj, idout);
	}
	free(im.keys.p);
	for(size_t i = 0; i < LG_KEYS_MAX; i++)
		free(im.sc[i].p);
	return r;
}

lg_err_t lg_job_restore(lg_t *lg, const char *id, const lg_graph_opts_t *opts, const void *doc, size_t len,
                        int restamp, char *idout){
	return lg_job_restore_with(lg, id, opts, doc, len, restamp, NULL, NULL, idout);
}
