#define _GNU_SOURCE
#include <stdlib.h>
#include <string.h>

#include "lgql_int.h"
#include "lg_ctx_int.h"
#include "flow_priv.h"
#include "delta.h"
#include "detail.h"
#include "job.h"
#include "static_assert.h"
#include "tbl.h"

const char *const STATE_NAME[NSTATES] = { "active", "done", "error", "retry", "idle", "void" };

lg_err_t state_by_text(const void *s, size_t n, unsigned *out){
	for(unsigned i = 0; i < NSTATES; i++)
		if(strlen(STATE_NAME[i]) == n && !memcmp(STATE_NAME[i], s, n)){
			*out = i;
			return LG_OK;
		}
	return LG_E_BAD_ARG;
}

int task_key(const char *tid, uint8_t k[TASK_KEY_LEN]){
	return tid && lg_job_id_valid(tid) && !lg_job_id_pack(tid, k);
}

// the key of one of the rows of the task with id key `id` (its first TASK_KEY_LEN bytes)
static const uint8_t *row_key(uint8_t k[TASK_ROW_KEY_LEN], const void *id, unsigned type){
	memmove(k, id, TASK_KEY_LEN);
	k[TASK_KEY_LEN] = (uint8_t)type;
	return k;
}

// A fresh task id from the context's UUIDv7 generator (the one job ids come from, so a burst sorts in creation order), checked
// against the job's tasks so a new one never replaces one that arrived another way (a restore, another process). The check
// and the store that follows are in one write txn, so nothing can take the id in between. A failed read is recorded on the txn.
lg_err_t task_new_id(lg_graph_txn_t txn, int64_t now, char tid[LG_TASK_ID_LEN + 1]){
	lg_uuid7_gen_t *g = lg_uuid7_gen(txn_lg(txn));
	for(int tries = 0; tries < 8; tries++){
		lg_err_t r = lg_uuid7_next(g, now, tid);
		if(r)
			return r;
		uint8_t k[TASK_ROW_KEY_LEN];
		size_t dl;
		if(!task_key(tid, k))
			return tfail(txn, LG_E_INTERNAL);
		if(!tget(txn, LG_GRAPH_TBL_TASK, row_key(k, k, TASK_ROW_HDR), sizeof k, &dl))
			return ((txn_t)txn)->err;
	}
	return tfail(txn, LG_E_INTERNAL);
}

void task_free(task_t *t){
	free(t->adapter);
	free(t->query);
	free(t->details);
	free(t->ids);
	free(t->pos);
	*t = (task_t){ 0 };
}

// a task with no records yet; the adapter name and query are copied
static lg_err_t task_init(task_t *t, uint32_t aid, const char *adapter, const char *query, uint32_t timeout_ms, uint64_t rev, int64_t now){
	*t = (task_t){ .h = { .state = LG_TASK_ACTIVE, .timeout_ms = timeout_ms, .aid = aid, .updated = now, .rev = rev }, .recs = 1 };
	t->adapter = strdup(adapter);
	t->query = strdup(query);
	if(!t->adapter || !t->query){
		task_free(t);
		return LG_E_NOMEM;
	}
	return LG_OK;
}

// appends a record: its ids, rendered as of pos. Every record of a task is as wide as the first: LG_E_BAD_ARG for one that is not
static lg_err_t task_add(task_t *t, const void *ids, size_t n, lg_txnid_t pos){
	if(!n || n > LG_QL_MAX_ELEMS || (t->h.nrec && n != t->h.width))
		return LG_E_BAD_ARG;
	lg_txnid_t *at = lg_grow(t->pos, &t->poscap, t->h.nrec + 1, sizeof *at, 16);
	if(!at)
		return LG_E_NOMEM;
	t->pos = at;
	uint64_t *x = lg_grow(t->ids, &t->idcap, t->h.nids + n, sizeof *x, 64);
	if(!x)
		return LG_E_NOMEM;
	t->ids = x;
	memcpy(t->ids + t->h.nids, ids, n * sizeof *t->ids);
	t->pos[t->h.nrec++] = pos;
	t->h.width = (uint32_t)n;
	t->h.nids += (uint32_t)n;
	t->recs = t->recs_dirty = 1;
	return LG_OK;
}

lg_err_t task_set_details(task_t *t, const uint8_t *v, size_t vn){
	uint8_t *d = NULL;
	if(v){
		if(vn > LG_TASK_DETAILS_MAX)
			return LG_E_BAD_ARG;
		if(!vn || !(d = malloc(vn + 1)))
			return vn ? LG_E_NOMEM : LG_E_BAD_ARG;
		memcpy(d, v, vn);
		d[vn] = JSB_DOC_END;
	}
	free(t->details);
	t->details = d;
	t->dn = d ? vn + 1 : 0;
	t->det_dirty = 1;
	return LG_OK;
}

// the records row of the task with id key `id`: the width, each record's position, then each record's ids, all varints
static lg_err_t recs_decode(lg_graph_txn_t txn, task_t *t, const uint8_t *id){
	uint8_t k[TASK_ROW_KEY_LEN];
	size_t dn;
	const uint8_t *p = tget(txn, LG_GRAPH_TBL_TASK, row_key(k, id, TASK_ROW_REC), sizeof k, &dn), *end = p + dn;
	if(!p)
		return sterr(txn, LG_E_CORRUPT);
	if(!vint_get32(&p, end, &t->h.width) || (t->h.nrec && (!t->h.width || t->h.width > LG_QL_MAX_ELEMS)) ||
	   (uint64_t)t->h.nrec * (t->h.width + 1) > (size_t)(end - p))
		return LG_E_CORRUPT;
	t->h.nids = t->h.nrec * t->h.width;
	t->idcap = t->h.nids ? t->h.nids : 1;
	t->poscap = t->h.nrec ? t->h.nrec : 1;
	if(!(t->pos = malloc(t->poscap * sizeof *t->pos)) || !(t->ids = malloc(t->idcap * sizeof *t->ids)))
		return LG_E_NOMEM;
	for(uint32_t i = 0; i < t->h.nrec; i++)
		if(!vint_get(&p, end, &t->pos[i]) || !t->pos[i])
			return LG_E_CORRUPT;
	for(uint32_t i = 0; i < t->h.nids; i++)
		if(!vint_get(&p, end, &t->ids[i]))
			return LG_E_CORRUPT;
	t->recs = 1;
	return p == end ? LG_OK : LG_E_CORRUPT;
}

static int64_t open_ready(const task_t *t);

lg_err_t task_decode(lg_graph_txn_t txn, task_t *t, const void *key, size_t kn, const void *data, size_t dlen, int recs){
	*t = (task_t){ 0 };
	// state, detail id, timeout_ms, adapter id, retries, updated, claimed, claim, adapters_rev, record count, query length, the query:
	// all varints but the query (the times are stored as unsigned)
	const uint8_t *p = data, *end = p + dlen;
	uint64_t st, up, cl;
	if(kn != TASK_ROW_KEY_LEN || ((const uint8_t *)key)[TASK_KEY_LEN] != TASK_ROW_HDR ||
	   !vint_get(&p, end, &st) || st >= NSTATES || !vint_get(&p, end, &t->h.detail) ||
	   !vint_get32(&p, end, &t->h.timeout_ms) || !vint_get32(&p, end, &t->h.aid) || !vint_get32(&p, end, &t->h.retries) ||
	   !vint_get(&p, end, &up) || !vint_get(&p, end, &cl) || !vint_get(&p, end, &t->h.claim) || !vint_get(&p, end, &t->h.rev) || !vint_get32(&p, end, &t->h.nrec) ||
	   !vint_get32(&p, end, &t->h.qlen) || t->h.qlen != (size_t)(end - p)){
		*t = (task_t){ 0 };
		return LG_E_CORRUPT;
	}
	t->h.state = (uint8_t)st;
	t->h.updated = (int64_t)up;
	t->h.claimed = (int64_t)cl;
	if((t->in_open = is_open(t->h.state)))
		t->open_at = open_ready(t);
	lg_err_t r = adapter_copy(txn, t->h.aid, &t->adapter);
	if(r){
		*t = (task_t){ 0 };
		return r;
	}
	if(!(t->query = strndup((const char *)p, t->h.qlen)))
		r = LG_E_NOMEM;
	if(!r && t->h.detail)
		r = lg_detail_load(txn, t->h.detail, 1, &t->details, &t->dn);
	if(!r && recs)
		r = recs_decode(txn, t, key);
	if(r)
		task_free(t);
	return r;
}

lg_err_t task_load(lg_graph_txn_t txn, const char *tid, task_t *t, int recs){
	uint8_t k[TASK_ROW_KEY_LEN];
	size_t dl;
	void *d = task_key(tid, k) ? tget(txn, LG_GRAPH_TBL_TASK, row_key(k, k, TASK_ROW_HDR), sizeof k, &dl) : NULL;
	if(!d){
		*t = (task_t){ 0 };
		return lg_graph_txn_error(txn) ? lg_graph_txn_error(txn) : LG_E_NOT_FOUND;
	}
	return task_decode(txn, t, k, sizeof k, d, dl, recs);
}

lg_err_t task_load_for(lg_graph_txn_t txn, const char *tid, const char *adapter, task_t *t, int recs){
	lg_err_t r = task_load(txn, tid, t, recs);
	if(!r && adapter && strcmp(t->adapter, adapter)){
		task_free(t);
		*t = (task_t){ 0 };
		r = LG_E_NOT_FOUND;
	}
	return r;
}

size_t open_key(uint32_t aid, int64_t ready, const char *tid, uint8_t *buf){
	size_t n = aid_put(buf, aid);
	n += vint_put(buf + n, (uint64_t)ready);
	task_key(tid, buf + n);
	return n + TASK_KEY_LEN;
}

/*
 * When an open task may be handed out (open_entry): 0 while it is waiting to retry, so a retry goes first; the end of
 * its timeout while it is active, so lapsed ones follow in the order they lapsed; OPEN_NEVER when it has no timeout (or
 * one too far off to reach). A claim reads them in that order and stops at the first that is not yet due.
 */
static int64_t open_ready(const task_t *t){
	if(t->h.state != LG_TASK_ACTIVE)
		return 0;
	int64_t span = (int64_t)t->h.timeout_ms * 1000;
	return t->h.timeout_ms && t->h.updated <= INT64_MAX - span ? t->h.updated + span : OPEN_NEVER;
}

// writes the records row of the task with id key `id`
static lg_err_t recs_store(lg_graph_txn_t txn, const uint8_t *id, const task_t *t){
	uint8_t k[TASK_ROW_KEY_LEN];
	uint8_t *buf = malloc((1 + (size_t)t->h.nrec + t->h.nids) * VINT_MAX);
	if(!buf)
		return LG_E_NOMEM;
	size_t n = vint_put(buf, t->h.width);
	for(uint32_t i = 0; i < t->h.nrec; i++)
		n += vint_put(buf + n, t->pos[i]);
	n += ids_put(buf + n, t->ids, t->h.nids);
	int ok = tput(txn, LG_GRAPH_TBL_TASK, row_key(k, id, TASK_ROW_REC), sizeof k, buf, n);
	free(buf);
	return ok ? LG_OK : sterr(txn, LG_E_INTERNAL);
}

// writes the header and keeps the open index in step with its state; the records only when they changed, and the details
// (into the detail table, the header naming them) only when they were set
lg_err_t task_store(lg_graph_txn_t txn, const char *tid, task_t *t){
	uint8_t k[TASK_ROW_KEY_LEN];
	if(!task_key(tid, k))
		return LG_E_BAD_ARG;
	size_t qlen = strlen(t->query);
	task_hdr_t *h = &t->h;
	if(t->det_dirty){
		h->detail = 0;
		lg_err_t r = t->details ? lg_detail_store(txn, t->details, t->dn - 1, &h->detail) : LG_OK;
		if(r)
			return r;
		t->det_dirty = 0;
	}
	uint8_t *buf = malloc(12 * VINT_MAX + qlen);
	if(!buf)
		return LG_E_NOMEM;
	size_t n = vint_put(buf, h->state);
	n += vint_put(buf + n, h->detail);
	n += vint_put(buf + n, h->timeout_ms);
	n += vint_put(buf + n, h->aid);
	n += vint_put(buf + n, h->retries);
	n += vint_put(buf + n, (uint64_t)h->updated);
	n += vint_put(buf + n, (uint64_t)h->claimed);
	n += vint_put(buf + n, h->claim);
	n += vint_put(buf + n, h->rev);
	n += vint_put(buf + n, h->nrec);
	n += vint_put(buf + n, qlen);
	memcpy(buf + n, t->query, qlen);
	n += qlen;
	int ok = tput(txn, LG_GRAPH_TBL_TASK, row_key(k, k, TASK_ROW_HDR), sizeof k, buf, n);
	free(buf);
	if(!ok)
		return sterr(txn, LG_E_INTERNAL);
	if(t->recs_dirty){
		lg_err_t r = recs_store(txn, k, t);
		if(r)
			return r;
		t->recs_dirty = 0;
	}
	// the entry moves when the ready time does: the old one goes, keyed as it was stored
	uint8_t ok_[OKEY_MAX];
	const int open = is_open(t->h.state);
	const int64_t at = open ? open_ready(t) : 0;
	if(t->in_open && (!open || at != t->open_at))
		tdel(txn, LG_GRAPH_TBL_OPEN, ok_, open_key(t->h.aid, t->open_at, tid, ok_));
	if(open && !(t->in_open && at == t->open_at) && !tput(txn, LG_GRAPH_TBL_OPEN, ok_, open_key(t->h.aid, at, tid, ok_), t->query, qlen))
		return sterr(txn, LG_E_INTERNAL);
	t->in_open = (unsigned)open;
	t->open_at = at;
	return sterr(txn, LG_OK);
}

void task_remove(lg_graph_txn_t txn, const char *tid, const task_t *t){
	uint8_t k[TASK_ROW_KEY_LEN], ok_[OKEY_MAX];
	if(!task_key(tid, k))
		return;
	if(t->in_open)
		tdel(txn, LG_GRAPH_TBL_OPEN, ok_, open_key(t->h.aid, t->open_at, tid, ok_));
	for(unsigned type = TASK_ROW_HDR; type <= TASK_ROW_REC; type++)
		tdel(txn, LG_GRAPH_TBL_TASK, row_key(k, k, type), sizeof k);
}

// moves up to `room` of the oldest buffered records into t
static lg_err_t queue_pop(lg_graph_txn_t txn, flow_t *f, task_t *t, size_t room){
	if(!room || !f->h.nq)
		return LG_OK;
	uint8_t pfx[FKEY_MAX];
	size_t pl = flow_key(f->aid, f->h.fid, pfx);
	tbl_iter_t it;
	lg_err_t r = tbl_iter_open(txn, &it, LG_GRAPH_TBL_QUEUE, pfx, pl);
	if(r)
		return r;
	uint64_t *seqs = NULL;
	size_t ns = 0, cap = 0;
	void *key, *data;
	size_t kn, dn;
	while(!r && ns < room && tbl_iter_next(&it, &key, &kn, &data, &dn)){
		uint64_t seq, *ids = NULL;
		size_t nids = 0;
		lg_txnid_t pos;
		if(!queue_seq(key, kn, pl, &seq)){
			r = LG_E_CORRUPT;
		}else{
			uint64_t *x = lg_grow(seqs, &cap, ns + 1, sizeof *x, 64);
			if(!x)
				r = LG_E_NOMEM;
			else
				seqs = x;
		}
		if(!r && !(r = queue_get(data, dn, &pos, &ids, &nids)) && (r = task_add(t, ids, nids, pos)) == LG_E_BAD_ARG)
			r = LG_E_CORRUPT; // a buffered record as wide as the flow's query, like every other
		if(!r)
			seqs[ns++] = seq;
		free(ids);
	}
	tbl_iter_close(&it);
	if(!r){
		queue_del(txn, f->aid, f->h.fid, seqs, ns);
		f->h.nq -= ns < f->h.nq ? ns : f->h.nq;
		r = lg_graph_txn_error(txn);
	}
	free(seqs);
	return r;
}

/* ---------------------------------------------------------------- tasks from flows and inject */

// pos: the matches' position; seen: the repeats suppressed within one txn; ahead: where a read ahead collects them instead
typedef struct { task_t *t; lg_graph_txn_t txn; flow_t *f; uint32_t limit; lg_txnid_t pos; lg_ql_seen_t *seen; prep_flow_t *ahead; } fill_t;

// a record goes into the task while it has room, else into the buffer
static lg_err_t fill_put(fill_t *x, const uint64_t *kept, size_t nk, lg_txnid_t pos){
	return x->t->h.nrec < x->limit ? task_add(x->t, kept, nk, pos) : queue_push(x->txn, x->f, kept, nk, pos);
}

// one more match of a read ahead
static lg_err_t prep_add(prep_flow_t *pf, const uint64_t *kept, size_t nk, lg_txnid_t pos){
	uint64_t *ids = lg_grow(pf->ids, &pf->cap_ids, pf->nids + nk, sizeof *ids, 256);
	if(!ids)
		return LG_E_NOMEM;
	pf->ids = ids;
	prep_match_t *m = lg_grow(pf->m, &pf->cap_m, pf->nm + 1, sizeof *m, 64);
	if(!m)
		return LG_E_NOMEM;
	pf->m = m;
	memcpy(ids + pf->nids, kept, nk * sizeof *kept);
	m[pf->nm++] = (prep_match_t){ pos, (uint32_t)pf->nids, (uint32_t)nk };
	pf->nids += nk;
	return LG_OK;
}

static lg_err_t fill_match(fill_t *x, const uint64_t *m){
	uint64_t kept[LG_QL_MAX_ELEMS];
	const size_t nk = lg_ql_project(x->f->lq, m, kept);
	return x->ahead ? prep_add(x->ahead, kept, nk, x->pos) : fill_put(x, kept, nk, x->pos);
}

// every match of the stream over txns [from, to) goes through fill_match
static lg_err_t fill_stream(lg_graph_txn_t txn, fill_t *x, lg_txnid_t from, lg_txnid_t to){
	if(!x->seen && !(x->seen = lg_ql_seen_new(LG_QL_SEEN_IDS)))
		return LG_E_NOMEM;
	lg_ql_seen_clear(x->seen);
	lg_ql_iter_t *it;
	lg_err_t r = lg_ql_open_stream(txn, x->f->lq, from, to, NULL, NULL, &it);
	if(r)
		return r;
	lg_ql_dedupe(it, x->seen);
	uint64_t m[LG_QL_MAX_ELEMS];
	int more = 0;
	while(!r && (more = lg_ql_next(it, m)) > 0)
		r = fill_match(x, m);
	if(!r && more < 0)
		r = lg_ql_iter_error(it);
	lg_ql_close(it);
	return r;
}

lg_err_t flow_prep(lg_graph_txn_t txn, flow_t *f, uint32_t limit, prep_flow_t *pf){
	if(!limit)
		limit = f->h.limit;
	const size_t need = limit - (f->h.nq < limit ? f->h.nq : limit);
	pf->aid = f->aid;
	pf->fid = f->h.fid;
	pf->rev = f->h.rev;
	pf->from = pf->to = f->h.pos;
	pf->end = lg_graph_txn_next_id(txn);
	lg_err_t r = lg_ql_compile(txn_lg(txn), f->query, f->filter[0] ? f->filter : NULL, NULL, txn, &f->lq);
	fill_t x = { NULL, txn, f, limit, 0, NULL, pf };
	while(!r && pf->nm < need && pf->to < pf->end){
		x.pos = pf->to + 1;
		r = fill_stream(txn, &x, pf->to, pf->to + 1);
		if(!r)
			r = lg_graph_txn_error(txn);
		if(!r)
			pf->to++;
	}
	lg_ql_seen_free(x.seen);
	return r;
}

/*
 * The next task of a flow, built when an adapter claims it: up to `limit` records (the flow's, unless the claim names
 * one), the buffered ones first; if it is still short the stream is read on from the bookmark one transaction at a
 * time, each as of its own commit, until the task is full. What the last transaction read yields beyond the limit goes
 * into the buffer, and the bookmark rests on that transaction's boundary. *found = 0 when there was nothing for a task.
 * One stream per transaction because a stream's matches come in search order, not commit order: a single stream over
 * the range could not stop at a transaction boundary. Catching up over many sparse transactions therefore costs one stream open each.
 */
lg_err_t flow_build(lg_graph_txn_t txn, flow_t *f, uint32_t limit, int64_t now, const prep_flow_t *pf, task_t *t, int *found,
                    int *stale){
	*found = 0;
	if(!limit)
		limit = f->h.limit;
	const lg_txnid_t next = lg_graph_txn_next_id(txn);
	int stream = f->h.autotask && f->h.pos < next;
	if(pf && stream && (pf->fid != f->h.fid || pf->rev != f->h.rev || pf->from != f->h.pos)){
		*stale = 1; // another claim (or a config) moved the flow since it was read: nothing written, read again
		return LG_OK;
	}
	lg_err_t r = LG_OK;
	if(f->h.enabled && (f->h.nq || stream)){
		r = task_init(t, f->aid, f->name, f->query, f->h.timeout_ms, f->h.rev, now);
		if(!r)
			r = queue_pop(txn, f, t, limit);
		if(!r && t->h.nrec < limit && stream){
			fill_t x = { t, txn, f, limit, 0, NULL, NULL };
			lg_txnid_t pos = f->h.pos;
			if(pf){ // what was read ahead, txn by txn, as the loop below would read it
				for(size_t i = 0; !r && t->h.nrec < limit && pos < pf->to; pos++)
					for(; !r && i < pf->nm && pf->m[i].pos == pos + 1; i++)
						r = fill_put(&x, pf->ids + pf->m[i].off, pf->m[i].n, pf->m[i].pos);
				// the read ahead stopped short of its snapshot's end for want of room, which a smaller buffer since leaves
				// over: the claim can be partial, but an empty one with stream left would wrongly say there is nothing
				if(!r && !t->h.nrec && pos < pf->end){
					*stale = 1;
					task_free(t);
					return LG_OK;
				}
			}
			if(!r && (!pf || pos >= pf->end)) // without a read ahead, or past its snapshot: txns committed since
				r = lg_ql_compile(txn_lg(txn), f->query, f->filter[0] ? f->filter : NULL, NULL, txn, &f->lq);
			while(!r && t->h.nrec < limit && pos < next && (!pf || pos >= pf->end)){
				x.pos = pos + 1; // what the stream reads txn pos as of: its end, which is what its records show
				r = fill_stream(txn, &x, pos, pos + 1);
				if(!r)
					r = lg_graph_txn_error(txn);
				if(!r)
					pos++;
			}
			lg_ql_seen_free(x.seen);
			f->h.pos = pos;
		}
		if(!r)
			r = flow_put(txn, f->aid, &f->h, f->query, f->filter);
		*found = !r && t->h.nrec;
		if(!*found)
			task_free(t);
	}
	return r;
}

/* ---------------------------------------------------------------- queries */

int lg_task_has_open(lg_graph_txn_t txn, const char *adapter){
	flows_t fs;
	uint32_t aid;
	int found = 0;
	if(!adapter_find(txn, adapter, strlen(adapter), &aid) && !flows_load(txn, aid, &fs)){
		uint8_t pfx[LG_AID_MAX];
		size_t pl = aid_put(pfx, aid);
		tbl_iter_t it;
		if(aid && !tbl_iter_open(txn, &it, LG_GRAPH_TBL_OPEN, pfx, pl)){
			void *key, *data;
			size_t kn, dn;
			const char *q;
			size_t qn;
			while(!found && tbl_iter_next(&it, &key, &kn, &data, &dn))
				found = open_entry(key, kn, pl, data, dn, NULL, NULL, &q, &qn) && flow_serves(flows_find_n(&fs, q, qn));
			tbl_iter_close(&it);
		}
		for(size_t i = 0; !found && i < fs.n; i++)
			found = flow_pending(txn, &fs.v[i]);
		flows_free(&fs);
	}
	return found;
}

typedef struct { char *name, *query; int64_t ready; uint32_t active; } work_t;
typedef struct { work_t *v; size_t n, cap; } names_t;

// adds (adapter, query) ready at `ready` with `active` active tasks, unless the adapter's latest entries have it already,
// which then keep the sooner time and add the count
static lg_err_t names_add(names_t *a, const char *s, size_t n, const char *q, size_t qn, int64_t ready, uint32_t active){
	for(size_t i = a->n; i > 0; i--){
		work_t *w = &a->v[i - 1];
		if(strlen(w->name) != n || memcmp(w->name, s, n))
			break;
		if(strlen(w->query) == qn && !memcmp(w->query, q, qn)){
			if(ready < w->ready)
				w->ready = ready;
			w->active += active;
			return LG_OK;
		}
	}
	work_t *x = lg_grow(a->v, &a->cap, a->n + 1, sizeof *x, 16);
	if(!x)
		return LG_E_NOMEM;
	a->v = x;
	char *c = strndup(s, n), *cq = strndup(q, qn);
	if(!c || !cq){
		free(c);
		free(cq);
		return LG_E_NOMEM;
	}
	a->v[a->n++] = (work_t){ c, cq, ready, active };
	return LG_OK;
}

static void names_free(names_t *a){
	for(size_t i = 0; i < a->n; i++){
		free(a->v[i].name);
		free(a->v[i].query);
	}
	free(a->v);
}

struct lg_work {
	work_t *v;
	size_t n, i;
};

static int cmp_names(const void *x, const void *y){
	const work_t *a = x, *b = y;
	int c = strcmp(a->name, b->name);
	return c ? c : strcmp(a->query, b->query);
}

lg_err_t lg_work_open(lg_graph_txn_t txn, lg_work_t **out){
	*out = NULL;
	tbl_iter_t it;
	lg_err_t r = tbl_iter_open(txn, &it, LG_GRAPH_TBL_OPEN, NULL, 0);
	if(r)
		return r;
	names_t nm = { 0 };
	flows_t fs = { 0 };
	uint32_t cur = 0;
	char name[NAME_MAX_LEN + 1];
	size_t an = 0;
	void *key, *data;
	size_t kn, dn;
	while(!r && tbl_iter_next(&it, &key, &kn, &data, &dn)){
		uint32_t aid;
		size_t il = aid_get(key, kn, &aid);
		if(!il){
			r = LG_E_CORRUPT;
			break;
		}
		if(aid != cur){ // the open tasks of an adapter come together
			flows_free(&fs);
			cur = aid;
			const char *s = adapter_name(txn, aid, &an);
			if(!s || an > NAME_MAX_LEN){
				r = lg_graph_txn_error(txn) ? lg_graph_txn_error(txn) : LG_E_CORRUPT;
				break;
			}
			memcpy(name, s, an);
			r = flows_load(txn, aid, &fs);
		}
		const char *q;
		size_t qn;
		int64_t ready;
		if(r)
			break;
		if(!open_entry(key, kn, il, data, dn, &ready, NULL, &q, &qn))
			r = LG_E_CORRUPT;
		else if(flow_serves(flows_find_n(&fs, q, qn)))
			r = names_add(&nm, name, an, q, qn, ready, ready != 0); // 0: retry; any other time is an active task's
	}
	tbl_iter_close(&it);
	flows_free(&fs);
	int flows_open = !r && !(r = tbl_iter_open(txn, &it, LG_GRAPH_TBL_FLOW, NULL, 0));
	while(flows_open && !r && tbl_iter_next(&it, &key, &kn, &data, &dn)){
		flow_t f;
		if((r = flow_decode(txn, &f, key, kn, data, dn)))
			break;
		if(flow_pending(txn, &f))
			r = names_add(&nm, f.name, strlen(f.name), f.query, f.h.qlen, 0, 0);
		flow_free(&f);
	}
	if(flows_open)
		tbl_iter_close(&it);
	if(nm.n){
		qsort(nm.v, nm.n, sizeof *nm.v, cmp_names);
		size_t k = 1; // the flows added after the open tasks can repeat a pair: one entry, the sooner time, the counts added
		for(size_t i = 1; i < nm.n; i++){
			if(cmp_names(&nm.v[i], &nm.v[k - 1])){
				nm.v[k++] = nm.v[i];
			}else{
				if(nm.v[i].ready < nm.v[k - 1].ready)
					nm.v[k - 1].ready = nm.v[i].ready;
				nm.v[k - 1].active += nm.v[i].active;
				free(nm.v[i].name);
				free(nm.v[i].query);
			}
		}
		nm.n = k;
	}
	if(!r)
		r = lg_graph_txn_error(txn);
	lg_work_t *w = r ? NULL : malloc(sizeof *w);
	if(!r && !w)
		r = LG_E_NOMEM;
	if(r){
		names_free(&nm);
		return r;
	}
	*w = (lg_work_t){ nm.v, nm.n, 0 };
	*out = w;
	return LG_OK;
}

int lg_work_next(lg_work_t *w, const char **adapter, const char **query, int64_t *ready, uint32_t *active){
	if(w->i == w->n)
		return 0;
	const work_t *x = &w->v[w->i++];
	*adapter = x->name;
	*query = x->query;
	*ready = x->ready;
	*active = x->active;
	return 1;
}

void lg_work_close(lg_work_t *w){
	if(!w)
		return;
	names_t nm = { w->v, w->n, w->n };
	names_free(&nm);
	free(w);
}

STATIC_ASSERT(sizeof "/lg/adapter///" + 3 * LG_ADAPTER_NAME_MAX + LG_JOB_ID_MAX + LG_TASK_ID_LEN <= LG_TASK_PATH_MAX, "task path room");

void lg_task_path(char out[LG_TASK_PATH_MAX], const char *adapter, const char *job, const char *tid){
	static const char hex[] = "0123456789ABCDEF";
	size_t n = (size_t)snprintf(out, LG_TASK_PATH_MAX, "/lg/adapter/");
	for(const unsigned char *p = (const unsigned char *)adapter; *p && n + 4 < LG_TASK_PATH_MAX; p++){
		if((*p >= 'A' && *p <= 'Z') || (*p >= 'a' && *p <= 'z') || (*p >= '0' && *p <= '9') || strchr("-._~", *p)){
			out[n++] = (char)*p;
		}else{
			out[n++] = '%';
			out[n++] = hex[*p >> 4];
			out[n++] = hex[*p & 15];
		}
	}
	snprintf(out + n, LG_TASK_PATH_MAX - n, "/%s/%s", job, tid);
}

// the task's members without the closing brace: the old status object (timestamp and timeout in seconds; timeout 0 = never
// expires; details, any JSON value, null when unset), then with ctx the claim members
static void task_head_open(lg_jbuf_t *out, const char *tid, const lg_task_ctx_t *ctx, const task_t *t){
	lg_jbuf_byte(out, JSB_OBJ);
	lg_w_key(out, "task");
	lg_w_str(out, tid, LG_TASK_ID_LEN);
	lg_w_key(out, "adapter");
	lg_w_str(out, t->adapter, strlen(t->adapter));
	lg_w_key(out, "query");
	lg_w_str(out, t->query, t->h.qlen);
	lg_w_key(out, "adapters_rev");
	lg_w_u64(out, t->h.rev);
	lg_w_key(out, "state");
	lg_w_str(out, STATE_NAME[t->h.state], strlen(STATE_NAME[t->h.state]));
	lg_w_key(out, "retries");
	lg_w_u64(out, t->h.retries);
	lg_w_key(out, "timestamp");
	lg_w_f64(out, (double)t->h.updated / 1e6);
	if(t->h.claimed){
		lg_w_key(out, "claimed");
		lg_w_f64(out, (double)t->h.claimed / 1e6);
	}
	lg_w_key(out, "timeout");
	lg_w_f64(out, (double)t->h.timeout_ms / 1e3);
	lg_w_key(out, "details");
	if(t->details)
		lg_jbuf_add(out, t->details, t->dn - 1);
	else
		lg_jbuf_byte(out, JSB_NULL);
	lg_w_key(out, "length");
	lg_w_u64(out, t->h.nrec);
	if(ctx){
		lg_w_key(out, "job");
		lg_w_str(out, ctx->job, strlen(ctx->job));
		if(ctx->priority >= 0){
			lg_w_key(out, "priority");
			lg_w_u64(out, (uint64_t)ctx->priority);
		}
	}
}

void task_head(lg_jbuf_t *out, const char *tid, const lg_task_ctx_t *ctx, const task_t *t){
	task_head_open(out, tid, ctx, t);
	lg_jbuf_byte(out, JSB_OBJ_END);
}

// record i of t, as an array of rendered entities
static lg_err_t render_record(lg_graph_txn_t txn, const task_t *t, uint32_t i, lg_jbuf_t *out){
	lg_err_t r = LG_OK;
	const uint64_t *ids = t->ids + (size_t)i * t->h.width;
	lg_jbuf_byte(out, JSB_ARR);
	for(uint32_t j = 0; !r && j < t->h.width; j++)
		r = lg_render_object(txn, ids[j], t->pos[i], out);
	lg_jbuf_byte(out, JSB_ARR_END);
	return r;
}

lg_err_t render_records(lg_graph_txn_t txn, const task_t *t, lg_jbuf_t *recs){
	lg_err_t r = t->recs ? LG_OK : LG_E_INTERNAL;
	for(uint32_t i = 0; !r && i < t->h.nrec; i++)
		r = render_record(txn, t, i, recs);
	return r;
}

lg_err_t lg_task_json(lg_graph_txn_t txn, const char *tid, const lg_task_ctx_t *ctx, lg_jbuf_t *out, lg_txnid_t *newest){
	lg_err_t r;
	task_t t;
	if(!(r = task_load_for(txn, tid, ctx ? ctx->adapter : NULL, &t, newest != NULL))){
		task_head(out, tid, ctx, &t);
		if(newest)
			*newest = task_newest(&t);
		task_free(&t);
	}
	return r ? r : out->err ? LG_E_NOMEM : LG_OK;
}

lg_err_t lg_task_get(lg_graph_txn_t txn, const char *tid, const lg_task_ctx_t *ctx, lg_jbuf_t *out){
	lg_err_t r;
	task_t t;
	if(!(r = task_load_for(txn, tid, ctx ? ctx->adapter : NULL, &t, 1))){
		lg_jbuf_byte(out, JSB_ARR);
		task_head(out, tid, ctx, &t);
		r = render_records(txn, &t, out);
		lg_jbuf_byte(out, JSB_ARR_END);
		task_free(&t);
	}
	return r ? r : out->err ? LG_E_NOMEM : LG_OK;
}

lg_err_t lg_task_records(lg_graph_txn_t txn, const char *tid, lg_jbuf_t *out){
	lg_err_t r;
	task_t t;
	if(!(r = task_load(txn, tid, &t, 1))){
		r = render_records(txn, &t, out);
		task_free(&t);
	}
	return r ? r : out->err ? LG_E_NOMEM : LG_OK;
}

lg_err_t lg_task_info(lg_graph_txn_t txn, const char *tid, lg_task_info_t *out){
	*out = (lg_task_info_t){ 0 };
	lg_err_t r;
	task_t *t = calloc(1, sizeof *t);
	if(!t){
		return LG_E_NOMEM;
	}
	if((r = task_load(txn, tid, t, 1))){
		free(t);
	}else{
		*out = (lg_task_info_t){ t->adapter, t->query, t->details, t->dn, (lg_task_state_t)t->h.state,
		                         t->h.retries, t->h.timeout_ms, t->h.nrec, t->h.nids, t->h.updated, t->h.claimed, t->h.rev, t };
	}
	return r;
}

lg_err_t lg_task_record(const lg_task_info_t *info, uint32_t i, const uint64_t **ids, size_t *n, lg_txnid_t *pos){
	const task_t *t = info->priv;
	if(!t || i >= t->h.nrec)
		return LG_E_BAD_ARG;
	*ids = t->ids + (size_t)i * t->h.width;
	*n = t->h.width;
	if(pos)
		*pos = t->pos[i];
	return LG_OK;
}

void lg_task_info_free(lg_task_info_t *info){
	task_t *t = info->priv;
	if(t){
		task_free(t);
		free(t);
	}
	*info = (lg_task_info_t){ 0 };
}

lg_err_t lg_task_state_mask(const char *const *names, unsigned *mask){
	*mask = 0;
	for(; names && *names; names++){
		unsigned i;
		for(i = 0; i < NSTATES; i++)
			if(!strcmp(STATE_NAME[i], *names))
				break;
		if(i == NSTATES)
			return LG_E_BAD_ARG;
		*mask |= 1u << i;
	}
	return LG_OK;
}

// 1 if record i of t holds one of ids
static int ids_in_record(const task_t *t, uint32_t i, const uint64_t *ids, size_t nids){
	const uint64_t *rec = t->ids + (size_t)i * t->h.width;
	for(uint32_t j = 0; j < t->h.width; j++)
		for(size_t x = 0; x < nids; x++)
			if(rec[j] == ids[x])
				return 1;
	return 0;
}

int sel_match(const lg_task_sel_t *s, const char *tid, const task_t *t){
	if(!s)
		return 1;
	if(s->state_mask && !(s->state_mask & (1u << t->h.state)))
		return 0;
	if(s->adapters && !in_list(s->adapters, t->adapter, strlen(t->adapter)))
		return 0;
	if(s->queries && !in_list(s->queries, t->query, t->h.qlen))
		return 0;
	if(s->tasks && !in_list(s->tasks, tid, LG_TASK_ID_LEN))
		return 0;
	if(s->ids){
		for(uint32_t i = 0; i < t->h.nrec; i++)
			if(ids_in_record(t, i, s->ids, s->nids))
				return 1;
		return 0;
	}
	return 1;
}

int sel_recs(const lg_task_sel_t *s, int data){
	return (s && s->ids) || data == LG_TASK_DATA_ON;
}

lg_err_t tasks_open(lg_graph_txn_t txn, tbl_iter_t *it, const char *after, uint8_t ak[TASK_KEY_LEN], int *skip){
	*skip = after && *after;
	if(*skip && !task_key(after, ak))
		return LG_E_BAD_ARG;
	lg_err_t r = tbl_iter_open(txn, it, LG_GRAPH_TBL_TASK, NULL, 0);
	if(!r && *skip)
		tbl_iter_seek(it, ak, TASK_KEY_LEN);
	return r;
}

int task_tid(const void *key, size_t kn, const uint8_t ak[TASK_KEY_LEN], int skip, char tid[LG_TASK_ID_LEN + 1]){
	if(kn != TASK_ROW_KEY_LEN || ((const uint8_t *)key)[TASK_KEY_LEN] != TASK_ROW_HDR || (skip && !memcmp(key, ak, TASK_KEY_LEN)))
		return 0;
	lg_job_id_unpack(key, tid);
	return 1;
}

// one listed task: its header and, per `data`, its chains. With an id filter and no say the chains are the records that hold
// the ids; data on: all; data off: none
lg_err_t list_item(lg_graph_txn_t txn, const char *tid, const task_t *t, const lg_task_sel_t *sel, int data, lg_jbuf_t *out){
	int ids = sel && sel->ids;
	int chains = data == LG_TASK_DATA_ON || (data == LG_TASK_DATA_AUTO && ids);
	lg_err_t r = LG_OK;
	task_head_open(out, tid, NULL, t);
	if(chains){
		lg_w_key(out, "chains");
		lg_jbuf_byte(out, JSB_ARR);
		for(uint32_t i = 0; !r && i < t->h.nrec; i++)
			if(data == LG_TASK_DATA_ON || ids_in_record(t, i, sel->ids, sel->nids))
				r = render_record(txn, t, i, out);
		lg_jbuf_byte(out, JSB_ARR_END);
	}
	lg_jbuf_byte(out, JSB_OBJ_END);
	return r;
}

lg_err_t lg_task_list(lg_graph_txn_t txn, const char *after, size_t limit, const lg_task_sel_t *sel, int data, lg_jbuf_t *out, size_t *count, int *more, char *last){
	tbl_iter_t it;
	uint8_t ak[TASK_KEY_LEN];
	int skip;
	lg_err_t r = tasks_open(txn, &it, after, ak, &skip);
	if(r)
		return r;
	if(!limit)
		limit = LG_TASK_LIST_LIMIT;
	*count = 0;
	*more = 0;
	if(last)
		*last = 0;
	const int recs = sel_recs(sel, data);
	void *key, *dat;
	size_t kn, dn;
	while(!r && tbl_iter_next(&it, &key, &kn, &dat, &dn)){
		task_t t;
		char tid[LG_TASK_ID_LEN + 1];
		if(!task_tid(key, kn, ak, skip, tid))
			continue;
		if((r = task_decode(txn, &t, key, kn, dat, dn, recs)))
			break;
		if(!sel_match(sel, tid, &t)){
			task_free(&t);
			continue;
		}
		if(*count == limit){
			task_free(&t);
			*more = 1;
			break;
		}
		r = list_item(txn, tid, &t, sel, data, out);
		task_free(&t);
		(*count)++;
		if(last)
			memcpy(last, tid, sizeof tid);
	}
	tbl_iter_close(&it);
	if(!r)
		r = lg_graph_txn_error(txn);
	return r ? r : out->err ? LG_E_NOMEM : LG_OK;
}

// the flow an inject names: that query's, or the current one without one (NULL when the adapter has none); LG_E_NOT_FOUND for a query with no flow
static lg_err_t inject_select(lg_graph_txn_t txn, uint32_t aid, const char *query, flows_t *fs, flow_t **f){
	lg_err_t r = flows_load(txn, aid, fs);
	if(r)
		return r;
	*f = flows_select(fs, query);
	if(query && !*f){
		flows_free(fs);
		return LG_E_NOT_FOUND;
	}
	return LG_OK;
}

typedef struct { lg_graph_txn_t txn; flow_t *f; const lg_ql_t *q; size_t matches; lg_txnid_t pos; } inject_t;

static lg_err_t inject_match(inject_t *x, const uint64_t *m){
	uint64_t kept[LG_QL_MAX_ELEMS];
	const size_t nk = lg_ql_project(x->q, m, kept);
	x->matches++;
	return queue_push(x->txn, x->f, kept, nk, x->pos);
}

lg_err_t lg_task_inject_flow(lg_graph_txn_t txn, lg_ql_budget_t *budget, const char *adapter, const char *query, const char *filter, size_t *count){
	*count = 0;
	flows_t fs;
	flow_t *f;
	uint32_t aid;
	lg_err_t r = adapter_find(txn, adapter, strlen(adapter), &aid);
	if(!r)
		r = inject_select(txn, aid, query, &fs, &f);
	if(r)
		return r;
	if(!f){
		flows_free(&fs);
		return lg_graph_txn_error(txn) ? lg_graph_txn_error(txn) : LG_E_NOT_FOUND;
	}
	if(filter && !*filter)
		filter = NULL;
	r = lg_ql_compile(txn_lg(txn), f->query, filter, NULL, txn, &f->lq);
	if(!r){
		// the records show the state the query reads: the end of this txn when it has written something; a txn that has not
		// does not become one, so then the state before it (pending + 1 would show the next txn's writes)
		inject_t x = { txn, f, f->lq, 0, lg_graph_txn_end_id(txn) };
		lg_ql_iter_t *it = NULL;
		lg_ql_seen_t *seen = lg_ql_seen_new(LG_QL_SEEN_IDS); // the records the query route would answer, each once
		r = seen ? lg_ql_open(txn, f->lq, 0, budget, &it) : LG_E_NOMEM;
		if(!r)
			lg_ql_dedupe(it, seen);
		uint64_t m[LG_QL_MAX_ELEMS];
		int more = 0;
		while(!r && (more = lg_ql_next(it, m)) > 0)
			r = inject_match(&x, m);
		if(!r && more < 0)
			r = lg_ql_iter_error(it);
		lg_ql_close(it);
		lg_ql_seen_free(seen);
		if(!r && x.matches)
			r = flow_put(txn, f->aid, &f->h, f->query, f->filter);
		*count = x.matches;
	}
	flows_free(&fs);
	return r ? r : lg_graph_txn_error(txn);
}

/* ---------------------------------------------------------------- dump / restore (see dump.h) */

lg_err_t lg_task_dump(lg_graph_txn_t txn, const char *after, size_t limit, lg_jbuf_t *out, size_t *count, char last[LG_TASK_ID_LEN + 1], int *more){
	*count = 0;
	*more = 0;
	tbl_iter_t it;
	uint8_t ak[TASK_KEY_LEN];
	int skip;
	lg_err_t r = tasks_open(txn, &it, after, ak, &skip);
	if(r)
		return r;
	void *key, *data;
	size_t kn, dn;
	while(!r && tbl_iter_next(&it, &key, &kn, &data, &dn)){
		char tid[LG_TASK_ID_LEN + 1];
		if(kn != TASK_ROW_KEY_LEN || ((const uint8_t *)key)[TASK_KEY_LEN] > TASK_ROW_REC){
			r = LG_E_CORRUPT;
			break;
		}
		if(!task_tid(key, kn, ak, skip, tid))
			continue; // the task's other rows, or the one dumped last
		if(*count == limit){
			*more = 1;
			break;
		}
		task_t t;
		if((r = task_decode(txn, &t, key, kn, data, dn, 1)))
			break;
		memcpy(last, tid, sizeof tid);
		lg_jbuf_byte(out, JSB_ARR);
		lg_w_str(out, "k", 1);
		lg_jbuf_byte(out, JSB_OBJ);
		lg_w_key(out, "task");
		lg_w_str(out, tid, LG_TASK_ID_LEN);
		lg_w_key(out, "adapter");
		lg_w_str(out, t.adapter, strlen(t.adapter));
		lg_w_key(out, "query");
		lg_w_str(out, t.query, t.h.qlen);
		lg_w_key(out, "state");
		lg_w_str(out, STATE_NAME[t.h.state], strlen(STATE_NAME[t.h.state]));
		lg_w_key(out, "timeout_ms");
		lg_w_u64(out, t.h.timeout_ms);
		lg_w_key(out, "retries");
		lg_w_u64(out, t.h.retries);
		lg_w_key(out, "updated");
		lg_w_i64(out, t.h.updated);
		lg_w_key(out, "claimed");
		lg_w_i64(out, t.h.claimed);
		if(t.h.claim){
			lg_w_key(out, "claim");
			lg_w_u64(out, t.h.claim);
		}
		lg_w_key(out, "adapters_rev");
		lg_w_u64(out, t.h.rev);
		lg_w_key(out, "details");
		if(t.details)
			lg_jbuf_add(out, t.details, t.dn - 1);
		else
			lg_jbuf_byte(out, JSB_NULL);
		lg_w_key(out, "ids");
		lg_jbuf_byte(out, JSB_ARR);
		for(uint32_t i = 0, at = 0; i < t.h.nrec; i++){
			lg_jbuf_byte(out, JSB_ARR);
			for(uint32_t j = 0; j < t.h.width; j++)
				lg_w_u64(out, t.ids[at++]);
			lg_jbuf_byte(out, JSB_ARR_END);
		}
		lg_jbuf_byte(out, JSB_ARR_END);
		lg_w_key(out, "pos");
		lg_jbuf_byte(out, JSB_ARR);
		for(uint32_t i = 0; i < t.h.nrec; i++)
			lg_w_u64(out, t.pos[i]);
		lg_jbuf_byte(out, JSB_ARR_END);
		lg_jbuf_byte(out, JSB_OBJ_END);
		lg_jbuf_byte(out, JSB_ARR_END);
		task_free(&t);
		(*count)++;
	}
	tbl_iter_close(&it);
	return r ? r : lg_graph_txn_error(txn) ? lg_graph_txn_error(txn) : out->err ? LG_E_NOMEM : LG_OK;
}

lg_err_t lg_task_restore(lg_graph_txn_t txn, const uint8_t *obj, size_t on, uint64_t end){
	if(on < 2 || obj[0] != JSB_OBJ)
		return LG_E_BAD_ARG;
	char *tid = NULL, *adapter = NULL, *query = NULL, *state = NULL;
	task_t t = { 0 };
	task_hdr_t h = { 0 };
	h.state = 0xff;
	lg_err_t err = LG_OK;
	int seen = 0;
	lg_jw_t w = { obj + 1, obj + on, NULL };
	const uint8_t *key, *v, *posv = NULL;
	size_t kn, vn, posn = 0;
	int m;
	uint64_t x = 0;
	while(!err && (m = lg_jw_member(&w, &key, &kn, &v, &vn)) > 0){
		// each member once (a repeat falls through to the refusal); the first five are required
		if(KEY_IS(key, kn, "pos") && !(seen & 32)){ // read once the records are
			posv = v;
			posn = vn;
			seen |= 32;
		}else if(KEY_IS(key, kn, "task") && !(seen & 1)){
			err = str_copy(v, vn, &tid);
			seen |= 1;
		}else if(KEY_IS(key, kn, "adapter") && !(seen & 2)){
			err = str_copy(v, vn, &adapter);
			seen |= 2;
		}else if(KEY_IS(key, kn, "query") && !(seen & 16)){
			err = str_copy(v, vn, &query);
			seen |= 16;
		}else if(KEY_IS(key, kn, "state") && !(seen & 4)){
			err = str_copy(v, vn, &state);
			seen |= 4;
		}else if(KEY_IS(key, kn, "timeout_ms") && !(seen & 64)){
			err = num_u64(v, vn, &x, TIMEOUT_MS_MAX);
			h.timeout_ms = (uint32_t)x;
			seen |= 64;
		}else if(KEY_IS(key, kn, "retries") && !(seen & 128)){
			err = num_u64(v, vn, &x, UINT32_MAX);
			h.retries = (uint32_t)x;
			seen |= 128;
		}else if(KEY_IS(key, kn, "updated") && !(seen & 256)){ // times are never negative: a lease's end is keyed unsigned
			err = num_u64(v, vn, &x, INT64_MAX);
			h.updated = (int64_t)x;
			seen |= 256;
		}else if(KEY_IS(key, kn, "claimed") && !(seen & 512)){
			err = num_u64(v, vn, &x, INT64_MAX);
			h.claimed = (int64_t)x;
			seen |= 512;
		}else if(KEY_IS(key, kn, "claim") && !(seen & 4096)){ // its claim row; checked when a result names it
			err = num_u64(v, vn, &h.claim, UINT64_MAX >> 1);
			seen |= 4096;
		}else if(KEY_IS(key, kn, "adapters_rev") && !(seen & 1024)){
			err = num_u64(v, vn, &h.rev, UINT64_MAX >> 1);
			seen |= 1024;
		}else if(KEY_IS(key, kn, "details") && !(seen & 2048)){
			err = task_set_details(&t, v[0] == JSB_NULL ? NULL : v, vn); // any value; null: none
			seen |= 2048;
		}else if(KEY_IS(key, kn, "ids") && !(seen & 8)){
			if(v[0] != JSB_ARR){
				err = LG_E_BAD_ARG;
				break;
			}
			lg_jw_t recs = { v + 1, v + vn, NULL };
			while(!err && recs.p < recs.end && *recs.p != JSB_ARR_END){
				const uint8_t *rec;
				size_t rn;
				uint64_t ids[LG_QL_MAX_ELEMS];
				size_t ni = 0;
				if(!lg_jw_value(&recs, &rec, &rn) || rec[0] != JSB_ARR){
					err = LG_E_BAD_ARG;
					break;
				}
				lg_jw_t a = { rec + 1, rec + rn, NULL };
				while(!err && a.p < a.end && *a.p != JSB_ARR_END){
					const uint8_t *e;
					size_t en;
					if(!lg_jw_value(&a, &e, &en) || en < 2 || ni == LG_QL_MAX_ELEMS){
						err = LG_E_BAD_ARG;
						break;
					}
					err = num_u64(e, en, &x, UINT64_MAX >> 1);
					if(!err && (x < 1 || x >= end))
						err = LG_E_BAD_ARG;
					if(err)
						break;
					ids[ni++] = x;
				}
				if(!err && !ni)
					err = LG_E_BAD_ARG;
				if(!err)
					err = task_add(&t, ids, ni, 1); // the position comes from "pos"; a record of another width is refused
			}
			seen |= 8;
		}else{
			err = LG_E_BAD_ARG;
		}
	}
	// each record's position, one per record, in [1, the txn count + 1]
	if(!err && (!posv || posv[0] != JSB_ARR))
		err = LG_E_BAD_ARG;
	if(!err){
		lg_jw_t a = { posv + 1, posv + posn, NULL };
		uint32_t i = 0;
		while(!err && a.p < a.end && *a.p != JSB_ARR_END){
			const uint8_t *e;
			size_t en;
			if(!lg_jw_value(&a, &e, &en) || i >= t.h.nrec || (err = num_u64(e, en, &x, UINT64_MAX >> 1)) || x < 1 || x > lg_graph_txn_count(txn) + 1)
				err = err ? err : LG_E_BAD_ARG;
			else
				t.pos[i++] = x;
		}
		if(!err && i != t.h.nrec)
			err = LG_E_BAD_ARG;
	}
	if(!err && (m < 0 || (seen & 31) != 31 || !t.h.nrec || h.rev >= end || !lg_job_id_valid(tid) || strlen(adapter) == 0 || strlen(adapter) > NAME_MAX_LEN))
		err = LG_E_BAD_ARG;
	unsigned st;
	if(!err && !(err = state_by_text(state, strlen(state), &st)))
		h.state = (uint8_t)st;
	if(!err){
		uint8_t k[TASK_ROW_KEY_LEN];
		size_t dl;
		task_key(tid, k);
		if(tget(txn, LG_GRAPH_TBL_TASK, row_key(k, k, TASK_ROW_HDR), sizeof k, &dl)){
			err = LG_E_BAD_ARG; // duplicate task id
		}else{
			t.h.state = h.state;
			t.h.timeout_ms = h.timeout_ms;
			t.h.retries = h.retries;
			t.h.updated = h.updated;
			t.h.claimed = h.claimed;
			t.h.claim = h.claim;
			t.h.rev = h.rev;
			err = adapter_make(txn, adapter, strlen(adapter), &t.h.aid);
			t.adapter = adapter;
			t.query = query;
			if(!err)
				err = task_store(txn, tid, &t);
			t.adapter = t.query = NULL;
		}
	}
	free(tid);
	free(adapter);
	free(query);
	free(state);
	task_free(&t);
	return err ? err : lg_graph_txn_error(txn);
}
