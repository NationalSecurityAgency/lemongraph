#define _GNU_SOURCE
#include <inttypes.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "delta.h"
#include "graph_int.h"
#include "ingest.h"
#include "jwalk.h"
#include "lg_error.h"
#include "lg_error_int.h"
#include "keys.h"
#include "lgutil.h"
#include "lgql_int.h"
#include "valcmp.h"

#define SEEK_MAX_VALUES 16 // a longer list of stored values is filtered while reading: each value is a seek on every node visited

typedef struct { uint64_t *p; size_t n, cap; } u64v;

typedef struct {
	int valid;
	uint64_t id;
	u64v all, in, out, nbr;
} nstat_t;

// an "=" or "!=" test on a key field, resolved to the string ids its literals are stored as (key fields are interned, numbers
// in canonical spelling), so a check compares ids instead of reading the value back
typedef struct {
	lg_strid_t *ids; // the literals some entity has had as this field's value, sorted (a literal never stored can equal none)
	size_t n;
	unsigned char on, null; // on: resolved; null: a null literal, which a null field (id 0) equals
} kset_t;

typedef struct {
	lg_graph_txn_t txn;
	const lg_ql_t *q;
	lg_txnid_t asof;    // the state read: what the graph held before this txn (0 = now)
	lg_logid_t before;  // asof as a log position (0 = now), for deciding what was live
	lg_ql_budget_t *bud;
	size_t n, root;
	uint64_t *ids;
	lg_entry_t **ent;
	uint8_t *have;
	size_t *order;
	lg_jbuf_t vb;
	lg_jbuf_t mb; // an array member's scalar with a document terminator, for the tests of a set marker
	lg_jbuf_t tb; // a nested member's slice with a document terminator, so it compares like a top-level value
	lg_pv_t pv; // backs the value resolve() last returned, when it had to be rebuilt
	const uint8_t *mrec; // the job's meta (a document) that tests of the gate resolve against
	size_t mrec_n;
	nstat_t st;
	lg_strid_t **fid; // per edge element: the identities its first key field must equal (adjacency seek), resolved once; else NULL
	size_t *nfid;
	lg_strid_t **kid; // per element, per test: the string id of the property key path[0] names, 0 for a test that names none or a name never stored
	kset_t **ks;      // per element, per test: the key-field "=" and "!=" tests, resolved (else off)
	int none;         // some test names a property key that is not stored: nothing can match
} M;

static int live_at(const lg_entry_t *e, lg_logid_t b){
	if(!b)
		return !e->next;
	return e->id < b && !(e->next && e->next < b);
}

void lg_ql_budget_init(lg_ql_budget_t *b, lg_t *lg){
	uint64_t ms = lg_query_deadline(lg);
	if(ms > (uint64_t)INT64_MAX / 4000)
		ms = (uint64_t)INT64_MAX / 4000;
	*b = (lg_ql_budget_t){ lg_query_budget(lg), 0, lg_mono(lg) + (int64_t)ms * 1000, 0, lg };
}

static lg_err_t deadline_passed(lg_ql_budget_t *b){
	b->next_check = b->used + LG_QL_CLOCK_STEPS;
	if(lg_mono(b->lg) <= b->deadline)
		return 0;
	lg_set_error(b->lg, LG_E_LIMIT, "query deadline exceeded (%" PRIu64 " ms; --query-deadline)", lg_query_deadline(b->lg));
	return LG_E_LIMIT;
}

static lg_err_t over_budget(lg_ql_budget_t *b){
	lg_set_error(b->lg, LG_E_LIMIT, "query budget exceeded (%" PRIu64 " entities; --query-budget)", b->max);
	return LG_E_LIMIT;
}

// n steps of the budget (one entity looked at, or a stream's log records at once); the deadline is checked every
// LG_QL_CLOCK_STEPS
static lg_err_t spend(lg_ql_budget_t *b, uint64_t n){
	if(!b)
		return 0;
	b->used += n;
	if(b->max && b->used > b->max)
		return over_budget(b);
	return b->deadline && b->used >= b->next_check ? deadline_passed(b) : 0;
}

static lg_err_t tick(M *m){
	return spend(m->bud, 1);
}

static lg_err_t v_add(u64v *v, uint64_t x){
	uint64_t *p = lg_grow(v->p, &v->cap, v->n + 1, sizeof *p, 16);
	if(!p)
		return LG_E_NOMEM;
	v->p = p;
	v->p[v->n++] = x;
	return 0;
}

static void st_clear(nstat_t *s){
	free(s->all.p); free(s->in.p); free(s->out.p); free(s->nbr.p);
	*s = (nstat_t){ 0 };
}

static lg_err_t st_load(M *m, const struct lg_node_t *n){
	nstat_t *s = &m->st;
	if(s->valid && s->id == n->id)
		return 0;
	st_clear(s);
	s->id = n->id;
	for(int pass = 0; pass < 2; pass++){
		unsigned dir = pass ? LG_GRAPH_DIR_OUT : LG_GRAPH_DIR_IN;
		lg_graph_iter_t it = lg_graph_node_edges_dir(m->txn, (lg_node_t *)n, dir, m->asof);
		if(!it)
			return lg_graph_txn_error(m->txn);
		lg_entry_t *e;
		int r = 0;
		while(!r && (e = lg_graph_iter_next(it))){
			lg_edge_t *ed = (lg_edge_t *)e;
			if((r = tick(m)))
				;
			else if(live_at(e, m->before)){
				if(pass == 0){
					r = v_add(&s->in, e->id);
					if(!r) r = v_add(&s->all, e->id);
					if(!r && ed->src != n->id) r = v_add(&s->nbr, ed->src); // a loop: never its own neighbor
				}else{
					r = v_add(&s->out, e->id);
					if(!r && ed->src != ed->tgt) r = v_add(&s->all, e->id);
					if(!r && ed->tgt != n->id) r = v_add(&s->nbr, ed->tgt);
				}
			}
			lg_mem_free(e);
		}
		lg_graph_iter_close(it);
		if(r){
			st_clear(s);
			return r;
		}
	}
	s->nbr.n = u64_uniq(s->nbr.p, s->nbr.n);
	s->valid = 1;
	return lg_graph_txn_error(m->txn);
}

static void vb_num(lg_jbuf_t *b, uint64_t x){
	char t[24];
	int n = snprintf(t, sizeof t, "%llu", (unsigned long long)x);
	lg_jbuf_byte(b, JSB_NUM);
	lg_jbuf_add(b, t, (size_t)n);
}

static void vb_ids(lg_jbuf_t *b, const u64v *v){
	lg_jbuf_byte(b, JSB_ARR);
	for(size_t i = 0; i < v->n; i++)
		vb_num(b, v->p[i]);
	lg_jbuf_byte(b, JSB_ARR_END);
}

// $neighbors: { field: { value: count } } over the neighbor nodes; just the field the test names when it names one
static lg_err_t vb_neighbors(M *m, const lq_test_t *t){
	size_t nf = m->q->nkf[0], f0 = 0, f1 = nf;
	if(t->kf){
		f0 = (size_t)t->kf - 1;
		f1 = f0 + 1;
	}
	u64v tc[LG_KEYS_MAX] = { { 0 } }; // per field: one string ID per neighbor, sorted and run-counted at the end
	int r = 0;
	for(size_t i = 0; !r && i < m->st.nbr.n; i++){
		if((r = tick(m)))
			break;
		lg_node_t *nb = lg_graph_node(m->txn, m->st.nbr.p[i]);
		if(!nb){
			r = lg_graph_txn_error(m->txn);
			continue;
		}
		for(size_t f = f0; !r && f < f1; f++)
			if(nb->key[f])
				r = v_add(&tc[f], nb->key[f]);
		lg_mem_free(nb);
	}
	lg_keyit_t it;
	lg_keyfield_t kf;
	lg_keys_iter(&it, m->q->keys, m->q->keys_n, 0);
	lg_jbuf_byte(&m->vb, JSB_OBJ);
	for(size_t f = 0; f < f1 && lg_keys_next(&it, &kf); f++){
		if(r || f < f0)
			continue;
		lg_jbuf_byte(&m->vb, JSB_KEY);
		lg_jbuf_add(&m->vb, kf.name, kf.nlen);
		lg_jbuf_byte(&m->vb, JSB_OBJ);
		if(tc[f].n)
			qsort(tc[f].p, tc[f].n, sizeof *tc[f].p, u64_cmp);
		for(size_t i = 0, run; i < tc[f].n; i += run){
			for(run = 1; i + run < tc[f].n && tc[f].p[i + run] == tc[f].p[i]; run++);
			size_t len;
			const uint8_t *s = (const uint8_t *)lg_graph_string(m->txn, tc[f].p[i], &len);
			if(!s || len < 2)
				continue;
			lg_jbuf_byte(&m->vb, JSB_KEY);
			if(s[0] == JSB_TRUE)
				lg_jbuf_add(&m->vb, "true", 4);
			else if(s[0] == JSB_FALSE)
				lg_jbuf_add(&m->vb, "false", 5);
			else
				lg_jbuf_add(&m->vb, s + 1, len - 2);
			vb_num(&m->vb, run);
		}
		lg_jbuf_byte(&m->vb, JSB_OBJ_END);
	}
	lg_jbuf_byte(&m->vb, JSB_OBJ_END);
	for(size_t f = 0; f < nf; f++)
		free(tc[f].p);
	return r;
}

// the value of a key field as a jsb document; a null (strID 0) is JSON null
static lg_err_t key_val(M *m, size_t idx, lg_entry_t *e, const uint8_t **v, size_t *n){
	const lg_strid_t *key = e->rectype == LG_GRAPH_EDGE ? ((lg_edge_t *)e)->key : ((lg_node_t *)e)->key;
	if(key[idx]){
		size_t len;
		*v = (const uint8_t *)lg_graph_string(m->txn, key[idx], &len);
		*n = *v ? len : 0;
		return *v ? 0 : lg_graph_txn_error(m->txn);
	}
	m->vb.n = 0;
	m->vb.err = 0;
	lg_jbuf_byte(&m->vb, JSB_NULL);
	lg_jbuf_byte(&m->vb, JSB_DOC_END);
	if(m->vb.err)
		return LG_E_NOMEM;
	*v = m->vb.p;
	*n = m->vb.n;
	return 0;
}

// value of a virtual field as a jsb document
static lg_err_t virtual_val(M *m, const lq_test_t *t, lg_entry_t *e, const uint8_t **v, size_t *n){
	int vf = t->vf;
	lg_edge_t *ed = (lg_edge_t *)e;
	m->vb.n = 0;
	m->vb.err = 0;
	switch(vf){
	case VF_ID: vb_num(&m->vb, e->id); break;
	case VF_SRCID: vb_num(&m->vb, ed->src); break;
	case VF_TGTID: vb_num(&m->vb, ed->tgt); break;
	case VF_UPDATEID: {
		lg_txnid_t t = lg_graph_entry_update_id(m->txn, e, m->asof);
		if(!t)
			return lg_graph_txn_error(m->txn) ? lg_graph_txn_error(m->txn) : LG_E_CORRUPT;
		vb_num(&m->vb, t);
		break;
	}
	case VF_LAST_MODIFIED: {
		char text[LG_STAMP_TEXT];
		int64_t us = lg_graph_entry_stamp(m->txn, e, m->asof);
		size_t tn = us ? lg_graph_stamp_text(us, text) : 0;
		if(!tn)
			return lg_graph_txn_error(m->txn) ? lg_graph_txn_error(m->txn) : LG_E_CORRUPT;
		lg_jbuf_byte(&m->vb, JSB_STR);
		lg_jbuf_add(&m->vb, text, tn);
		break;
	}
	default: {
		int r = st_load(m, (const struct lg_node_t *)e);
		if(r)
			return r;
		switch(vf){
		case VF_EDGE_COUNT: vb_num(&m->vb, m->st.all.n); break;
		case VF_INBOUND_COUNT: vb_num(&m->vb, m->st.in.n); break;
		case VF_OUTBOUND_COUNT: vb_num(&m->vb, m->st.out.n); break;
		case VF_NEIGHBOR_COUNT: vb_num(&m->vb, m->st.nbr.n); break;
		case VF_EDGEIDS: vb_ids(&m->vb, &m->st.all); break;
		case VF_INBOUNDIDS: vb_ids(&m->vb, &m->st.in); break;
		case VF_OUTBOUNDIDS: vb_ids(&m->vb, &m->st.out); break;
		case VF_NEIGHBORIDS: vb_ids(&m->vb, &m->st.nbr); break;
		case VF_NEIGHBORS:
			if((r = vb_neighbors(m, t)))
				return r;
			break;
		}
	}
	}
	lg_jbuf_byte(&m->vb, JSB_DOC_END);
	if(m->vb.err)
		return LG_E_NOMEM;
	*v = m->vb.p;
	*n = m->vb.n;
	return 0;
}

// resolves the test's path; the value slice runs from its type byte, and the byte after it is a terminator. is_edge is LQ_META
// for a test of the gate: the path then starts in the meta and e is unused
static lg_err_t resolve(M *m, const lq_test_t *t, lg_strid_t kid, int is_edge, lg_entry_t *e, const uint8_t **v, size_t *n, int *found){
	const uint8_t *base = NULL;
	size_t blen = 0;
	const int gate = is_edge == LQ_META;
	*found = 0;
	if(gate){
		base = m->mrec;
		blen = m->mrec_n;
	}else if(t->vf){
		int r = virtual_val(m, t, e, &base, &blen);
		if(r)
			return r;
	}else if(t->kf){
		int r = key_val(m, (size_t)t->kf - 1, e, &base, &blen);
		if(r)
			return r;
	}else{
		if(!kid)
			return 0; // no entity has a property of a name that was never stored
		lg_prop_t *p = is_edge ? lg_graph_edge_get_strid(m->txn, (lg_edge_t *)e, kid, m->asof)
		                   : lg_graph_node_get_strid(m->txn, (lg_node_t *)e, kid, m->asof);
		if(!p)
			return lg_graph_txn_error(m->txn);
		lg_graph_pv_free(&m->pv);
		lg_err_t pr = lg_graph_prop_value(m->txn, p, &m->pv);
		lg_mem_free(p);
		if(pr || !m->pv.p)
			return pr ? pr : lg_graph_txn_error(m->txn);
		base = m->pv.p;
		blen = m->pv.n;
	}
	const uint8_t *sp = base, *end = base + blen;
	size_t sn;
	lg_jw_t c = { base, end, NULL };
	if(!lg_jw_skip(&c, 0))
		return 0;
	sn = (size_t)(c.p - sp);
	for(size_t i = gate ? 0 : 1; i < t->np; i++){
		if(sp[0] != JSB_OBJ)
			return 0;
		lg_jw_t w = { sp + 1, sp + sn, NULL };
		for(;;){
			const uint8_t *k, *val;
			size_t kn, vn;
			if(lg_jw_member(&w, &k, &kn, &val, &vn) <= 0)
				return 0;
			if(kn == t->path[i].n && !memcmp(k, t->path[i].k, kn)){
				sp = val;
				sn = vn;
				break;
			}
		}
	}
	if(gate || t->np > 1){
		m->tb.n = 0;
		m->tb.err = 0;
		lg_jbuf_add(&m->tb, sp, sn);
		lg_jbuf_byte(&m->tb, JSB_DOC_END);
		if(m->tb.err)
			return LG_E_NOMEM;
		*v = m->tb.p;
		*n = sn;
		*found = 1;
		return 0;
	}
	if(sp + sn >= end)
		return 0;
	*v = sp;
	*n = sn;
	*found = 1;
	return 0;
}

static int is_scalar(uint8_t b){ return b != JSB_OBJ && b != JSB_ARR; }

// one test of a value (v[n] is a terminator): the whole property, or one member of an array under a set marker
static lg_err_t value_ok(M *m, const lq_test_t *t, const uint8_t *v, size_t n, int *ok){
	*ok = 0;
	switch(t->op){
	case LQ_ANY:
	case LQ_EXISTS:
		*ok = 1;
		break;
	case LQ_TYPE:
	case LQ_NTYPE: {
		int in = v[0] >= JSB_OBJ && (t->mask & LQ_TYPEBIT(v[0]));
		*ok = t->op == LQ_TYPE ? in : !in;
		break;
	}
	case LQ_EQ:
	case LQ_NE: {
		int eq = 0;
		if(is_scalar(v[0]))
			for(size_t i = 0; !eq && i < t->nv; i++)
				eq = lg_value_equiv(v, n + 1, t->vals[i].p, t->vals[i].n);
		*ok = t->op == LQ_EQ ? eq : !eq;
		break;
	}
	case LQ_RE:
	case LQ_NRE: {
		int hit = 0;
		if(v[0] == JSB_STR){
			for(size_t i = 0; !hit && i < t->nre; i++){
				lg_err_t s = lg_re_search(t->re[i], v + 1, n - 1, m->bud ? &m->bud->used : NULL, m->bud ? m->bud->max : 0, &hit);
				if(s == LG_E_BAD_ARG)
					hit = 0;
				else if(s)
					return LG_E_LIMIT == s ? over_budget(m->bud) : s;
			}
		}
		*ok = t->op == LQ_RE ? hit : !hit;
		break;
	}
	default: {
		const lq_val_t *lit = &t->vals[0];
		if(v[0] != lit->p[0] || (v[0] != JSB_NUM && v[0] != JSB_STR))
			break;
		int c = lg_value_ncmp(v, n + 1, lit->p, lit->n);
		*ok = t->op == LQ_LT ? c < 0 : t->op == LQ_LE ? c <= 0 : t->op == LQ_GT ? c > 0 : c >= 0;
	}
	}
	return 0;
}

// copy a scalar member (v[n] must be a terminator for the value compares)
static lg_err_t member(M *m, const uint8_t **mv, size_t *mn){
	if(!is_scalar((*mv)[0]))
		return 0;
	m->mb.n = 0;
	m->mb.err = 0;
	lg_jbuf_add(&m->mb, *mv, *mn);
	lg_jbuf_byte(&m->mb, JSB_DOC_END);
	if(m->mb.err)
		return LG_E_NOMEM;
	*mv = m->mb.p;
	return 0;
}

// does some member of the array v pass test t
static lg_err_t any_member(M *m, const lq_test_t *t, const uint8_t *v, size_t n, int *any){
	lg_jw_t w = { v + 1, v + n - 1, NULL };
	*any = 0;
	while(!*any && w.p < w.end){
		const uint8_t *mv;
		size_t mn;
		if(!lg_jw_value(&w, &mv, &mn))
			break;
		int r = member(m, &mv, &mn);
		if(!r)
			r = value_ok(m, t, mv, mn, any);
		if(r)
			return r;
	}
	return 0;
}

// @=: the stored array has exactly the members of the (sorted, deduped) literals
static lg_err_t set_equal(M *m, const lq_test_t *t, const uint8_t *v, size_t n, int *eq){
	*eq = 0;
	if(n == t->nset && !memcmp(v, t->set, n)){
		*eq = 1;
		return 0;
	}
	lg_jw_t w = { v + 1, v + n - 1, NULL };
	size_t i = 0;
	while(w.p < w.end){
		const uint8_t *mv;
		size_t mn;
		if(!lg_jw_value(&w, &mv, &mn))
			break;
		if(i >= t->nv || !is_scalar(mv[0]))
			return 0;
		int r = member(m, &mv, &mn);
		if(r)
			return r;
		if(lg_value_ncmp(mv, mn + 1, t->vals[i].p, t->vals[i].n))
			return 0;
		i++;
	}
	*eq = i == t->nv;
	return 0;
}

// @ <, <=, >=, >: the stored array against the literals as sets, in one walk over the two sorted sequences
static lg_err_t set_relate(M *m, const lq_test_t *t, const uint8_t *v, size_t n, int *ok){
	lg_jw_t w = { v + 1, v + n - 1, NULL };
	size_t i = 0, hit = 0, extra = 0;
	*ok = 0;
	while(w.p < w.end){
		const uint8_t *mv;
		size_t mn;
		if(!lg_jw_value(&w, &mv, &mn))
			break;
		if(!is_scalar(mv[0])){
			extra++;
			continue;
		}
		int r = member(m, &mv, &mn), c = 1;
		if(r)
			return r;
		while(i < t->nv && (c = lg_value_ncmp(mv, mn + 1, t->vals[i].p, t->vals[i].n)) > 0)
			i++;
		if(i < t->nv && !c){
			hit++;
			i++;
		}else
			extra++;
	}
	switch(t->op){
	case LQ_LE: *ok = !extra; break;
	case LQ_LT: *ok = !extra && hit < t->nv; break;
	case LQ_GE: *ok = hit == t->nv; break;
	default: *ok = hit == t->nv && extra; break;
	}
	return 0;
}

// a test under a set marker: only an array can hold
static lg_err_t set_ok(M *m, const lq_test_t *t, const uint8_t *v, size_t n, int *ok){
	int any = 0, r = 0;
	*ok = 0;
	if(v[0] != JSB_ARR)
		return 0;
	switch(t->mark){
	case LQ_MK_SET:
		if(t->op >= LQ_LT && t->op <= LQ_GE)
			return set_relate(m, t, v, n, ok);
		if((r = set_equal(m, t, v, n, &any)))
			return r;
		*ok = t->op == LQ_EQ ? any : !any;
		return 0;
	}
	if(t->op == LQ_ANY || t->op == LQ_EXISTS)
		any = n > 2;
	else if((r = any_member(m, t, v, n, &any)))
		return r;
	*ok = t->mark == LQ_MK_ANY ? any : !any;
	return 0;
}

static lg_err_t test_ok(M *m, const lq_test_t *t, lg_strid_t kid, int is_edge, lg_entry_t *e, int *ok){
	const uint8_t *v;
	size_t n;
	int found;
	*ok = 0;
	int r = resolve(m, t, kid, is_edge, e, &v, &n, &found);
	if(!r && t->op == LQ_ABSENT)
		*ok = !found;
	if(r || !found || t->op == LQ_ABSENT)
		return r;
	return t->mark ? set_ok(m, t, v, n, ok) : value_ok(m, t, v, n, ok);
}

static int kset_ok(const kset_t *s, const lq_test_t *t, const lg_entry_t *e);

static lg_err_t check(M *m, size_t ei, lg_entry_t *e, int *ok){
	const lq_elem_t *el = &m->q->e[ei];
	int r = tick(m);
	*ok = 0;
	if(r)
		return r;
	if(!live_at(e, m->before))
		return 0;
	for(size_t i = 0; i < el->nt; i++){
		int good;
		if(m->ks && m->ks[ei][i].on)
			good = kset_ok(&m->ks[ei][i], &el->t[i], e);
		else if((r = test_ok(m, &el->t[i], m->kid[ei][i], el->is_edge, e, &good)))
			return r;
		if(!good)
			return 0;
	}
	*ok = 1;
	return 0;
}

/* ---------------------------------------------------------------- search */

/*
 * The search is a depth-first walk over the chain: level 0 takes the root element from a source (rsrc_t, below), and
 * level k >= 1 takes the element order[k-1], taken from the neighbors of an element already assigned. lvl_t is one
 * level's generator, so the walk can stop at a complete match and resume on the next call.
 */
typedef struct {
	lg_graph_iter_t it;     // edge levels: the open pass; NULL between passes
	size_t pos, anchor;  // the element this level fills, and the assigned neighbor it is found from
	int d;               // edge levels: the direction as seen from the anchor
	int pass, cur;       // edge levels: the next pass to open (0 inbound, 1 outbound), and the one that is open
	uint64_t nid[2];     // node levels: the candidates, from the anchor edge's ends
	size_t ni, i;
	int has;             // a candidate of this level is assigned, at element apos
	size_t apos;
} lvl_t;

// takes ownership of e; *ok = 1 leaves it assigned at pos
static lg_err_t take(M *m, size_t pos, lg_entry_t *e, int *ok){
	const lq_elem_t *el = &m->q->e[pos];
	int r = check(m, pos, e, ok);
	if(!r && *ok && el->uniq){
		for(size_t j = 0; j < m->n; j++){
			if(m->have[j] && m->q->e[j].uniq && m->ids[j] == e->id){
				*ok = 0;
				break;
			}
		}
	}
	if(r || !*ok){
		lg_mem_free(e);
		*ok = 0;
		return r;
	}
	m->ids[pos] = e->id;
	m->ent[pos] = e;
	m->have[pos] = 1;
	return 0;
}

static void release(M *m, size_t pos){
	m->have[pos] = 0;
	lg_mem_free(m->ent[pos]);
	m->ent[pos] = NULL;
}

static unsigned flag_of(int d){ return d == LQ_OUT ? LG_GRAPH_DIR_OUT : d == LQ_IN ? LG_GRAPH_DIR_IN : LG_GRAPH_DIR_BOTH; }

// the order the other elements are filled in, outward from the root
static void set_root(M *m, size_t pos){
	size_t k = 0;
	m->root = pos;
	for(size_t i = pos + 1; i < m->n; i++)
		m->order[k++] = i;
	for(size_t i = pos; i-- > 0;)
		m->order[k++] = i;
}

// level k >= 1: its element is order[k - 1], found from its assigned neighbor
static void lvl_open(M *m, lvl_t *lv, size_t k){
	size_t pos = m->order[k - 1];
	size_t anchor = pos > m->root ? pos - 1 : pos + 1;
	const lq_elem_t *t = &m->q->e[pos];
	int anchor_first = anchor < pos;
	int d = anchor_first ? m->q->e[anchor].dir : t->dir;
	*lv = (lvl_t){ .pos = pos, .anchor = anchor };
	if(t->is_edge){
		lv->d = anchor_first ? d : (d == LQ_OUT ? LQ_IN : d == LQ_IN ? LQ_OUT : d);
		return;
	}
	lg_edge_t *ed = (lg_edge_t *)m->ent[anchor];
	int want_tgt = anchor_first ? d == LQ_OUT : d == LQ_IN;
	// The node on the edge's other side, once assigned, fixes this one: the edge's opposite end (the same node for a
	// loop), if the link's direction allows it. Without this an undirected link would offer the far node again, which
	// only the uniqueness check of lower-case elements turns away.
	size_t far = anchor_first ? anchor - 1 : anchor + 1;
	if((anchor_first ? anchor > 0 : far < m->n) && m->have[far]){
		uint64_t o = ed->src == m->ids[far] ? ed->tgt : ed->src;
		if(d == LQ_BOTH || o == (want_tgt ? ed->tgt : ed->src))
			lv->nid[lv->ni++] = o;
	}else if(d == LQ_BOTH){
		lv->nid[lv->ni++] = ed->src;
		if(ed->tgt != ed->src)
			lv->nid[lv->ni++] = ed->tgt;
	}else
		lv->nid[lv->ni++] = want_tgt ? ed->tgt : ed->src;
}

static void lvl_close(lvl_t *lv){
	if(lv->it)
		lg_graph_iter_close(lv->it);
	lv->it = NULL;
}

// the next candidate of a level >= 1 (owned by the caller), or *e = NULL when it has no more
static lg_err_t lvl_next(M *m, lvl_t *lv, lg_entry_t **e){
	*e = NULL;
	if(!m->q->e[lv->pos].is_edge){
		while(lv->i < lv->ni){
			lg_node_t *n = lg_graph_node(m->txn, lv->nid[lv->i++]);
			if(n){
				*e = (lg_entry_t *)n;
				return 0;
			}
			int r = lg_graph_txn_error(m->txn);
			if(r)
				return r;
		}
		return 0;
	}
	lg_node_t *n = (lg_node_t *)m->ent[lv->anchor];
	for(;;){
		if(!lv->it){
			if(lv->pass >= 2)
				return lg_graph_txn_error(m->txn);
			unsigned want = lv->pass ? LG_GRAPH_DIR_OUT : LG_GRAPH_DIR_IN;
			lv->cur = lv->pass++;
			if(!(flag_of(lv->d) & want))
				continue;
			lv->it = m->fid[lv->pos] ? lg_graph_node_edges_dir_ids(m->txn, n, want, m->fid[lv->pos], m->nfid[lv->pos], m->asof)
			                         : lg_graph_node_edges_dir(m->txn, n, want, m->asof);
			if(!lv->it){
				int r = lg_graph_txn_error(m->txn);
				if(r)
					return r;
			}
			continue;
		}
		lg_entry_t *x = lg_graph_iter_next(lv->it);
		if(!x){
			lvl_close(lv);
			continue;
		}
		lg_edge_t *ed = (lg_edge_t *)x;
		if(lv->cur && lv->d == LQ_BOTH && ed->src == ed->tgt){
			lg_mem_free(x); // a loop was already offered while walking the inbound edges
			continue;
		}
		*e = x;
		return 0;
	}
}

static void m_asof(M *m, lg_txnid_t asof){
	m->asof = asof;
	m->before = lg_graph_asof_log(m->txn, asof);
}

// A matcher for check()/resolve() alone: no search state, so it is cheap to make once and reuse for many candidates.
static M m_bare(lg_graph_txn_t txn, const lg_ql_t *q){
	return (M){ .txn = txn, .q = q, .n = q->n };
}

// the entity with this id, or NULL (an error is then on the txn)
static lg_entry_t *fetch(M *m, int is_edge, uint64_t id){
	return is_edge ? (lg_entry_t *)lg_graph_edge(m->txn, id) : (lg_entry_t *)lg_graph_node(m->txn, id);
}

// a literal test value as a key field: null is the absent field
static lg_keyval_t keyval_of(const lq_val_t *v){
	return v->p[0] == JSB_NULL ? (lg_keyval_t){ NULL, 0 } : (lg_keyval_t){ v->p, v->n };
}

// Looks up the property key each test names, once, so checking an entity does not hash and search the name again. The
// lookup is read-only: a name the job never stored stays unstored, and its test gets id 0, which no entity can satisfy
// (every operator fails on a missing property), so m->none is set for the caller to skip the search; only "!key" (absent)
// holds on a missing property, and for every entity then, so it does not set it.
static lg_err_t m_kset(M *m, size_t i, size_t j){
	const lq_elem_t *el = &m->q->e[i];
	const lq_test_t *t = &el->t[j];
	if((LQ_EQ != t->op && LQ_NE != t->op) || t->mark || t->np != 1)
		return LG_OK;
	const size_t f = (size_t)t->kf - 1;
	kset_t *s = &m->ks[i][j];
	s->ids = malloc((t->nv ? t->nv : 1) * sizeof *s->ids);
	if(!s->ids)
		return LG_E_NOMEM;
	for(size_t k = 0; k < t->nv; k++){
		const lq_val_t *v = &t->vals[k];
		if(JSB_NULL == v->p[0]){
			s->null = 1;
			continue;
		}
		lg_keyval_t kv = keyval_of(v);
		lg_strid_t id;
		lg_err_t r = lg_graph_key_strid(m->txn, el->is_edge, f, &kv, &id);
		if(LG_E_BAD_ARG == r) // a spelling the field refuses: it equals no entity's value
			continue;
		if(r)
			return r;
		if(id)
			s->ids[s->n++] = id;
	}
	s->n = u64_uniq(s->ids, s->n);
	s->on = 1;
	return LG_OK;
}

// does the resolved key-field test hold on e
static int kset_ok(const kset_t *s, const lq_test_t *t, const lg_entry_t *e){
	const lg_strid_t *key = e->rectype == LG_GRAPH_EDGE ? ((const lg_edge_t *)e)->key : ((const lg_node_t *)e)->key;
	const lg_strid_t id = key[t->kf - 1];
	const int eq = id ? u64_find(s->ids, s->n, id, NULL) : s->null;
	return LQ_EQ == t->op ? eq : !eq;
}

static lg_err_t m_keys(M *m){
	const lg_ql_t *q = m->q;
	m->kid = calloc(q->n ? q->n : 1, sizeof *m->kid);
	m->ks = calloc(q->n ? q->n : 1, sizeof *m->ks);
	if(!m->kid || !m->ks)
		return LG_E_NOMEM;
	for(size_t i = 0; i < q->n; i++){
		const lq_elem_t *el = &q->e[i];
		m->kid[i] = calloc(el->nt ? el->nt : 1, sizeof **m->kid);
		m->ks[i] = calloc(el->nt ? el->nt : 1, sizeof **m->ks);
		if(!m->kid[i] || !m->ks[i])
			return LG_E_NOMEM;
		for(size_t j = 0; j < el->nt; j++){
			const lq_test_t *t = &el->t[j];
			if(t->kf && !t->vf){
				lg_err_t r = m_kset(m, i, j);
				if(r)
					return r;
			}
			if(t->vf || t->kf)
				continue;
			lg_err_t r = lg_graph_string_lookup(m->txn, &m->kid[i][j], t->path[0].k, t->path[0].n);
			if(LG_E_NOT_FOUND == r){
				m->kid[i][j] = 0;
				m->none |= t->op != LQ_ABSENT;
			}else if(r)
				return r;
		}
	}
	return 0;
}

static lg_err_t m_init(M *m, lg_graph_txn_t txn, const lg_ql_t *q, lg_txnid_t asof, lg_ql_budget_t *bud){
	*m = m_bare(txn, q);
	m->bud = bud;
	m_asof(m, asof);
	m->ids = calloc(q->n, sizeof *m->ids);
	m->ent = calloc(q->n, sizeof *m->ent);
	m->have = calloc(q->n, 1);
	m->order = calloc(q->n, sizeof *m->order);
	m->fid = calloc(q->n, sizeof *m->fid);
	m->nfid = calloc(q->n, sizeof *m->nfid);
	if(!m->ids || !m->ent || !m->have || !m->order || !m->fid || !m->nfid)
		return LG_E_NOMEM;
	for(size_t i = 0; i < q->n; i++){
		const lq_elem_t *el = &q->e[i];
		if(!el->is_edge || el->ti_key[0] < 0)
			continue;
		const lq_test_t *t = &el->t[el->ti_key[0]]; // ti_key names a test with values
		lg_keyval_t *k = malloc(t->nv * sizeof *k);
		lg_strid_t *ids = malloc(t->nv * sizeof *ids);
		if(!k || !ids){
			free(k);
			free(ids);
			return LG_E_NOMEM;
		}
		for(size_t j = 0; j < t->nv; j++)
			k[j] = keyval_of(&t->vals[j]);
		size_t u = lg_graph_edge_first_ids(txn, k, t->nv, ids);
		free(k);
		int err = lg_graph_txn_error(txn);
		if(err || u > SEEK_MAX_VALUES){
			free(ids);
			if(err)
				return err;
			continue;
		}
		m->fid[i] = ids;
		m->nfid[i] = u;
	}
	return m_keys(m);
}

static void m_free(M *m){
	free(m->ids); free(m->ent); free(m->have); free(m->order);
	if(m->kid)
		for(size_t i = 0; i < m->n; i++)
			free(m->kid[i]);
	free(m->kid);
	if(m->ks)
		for(size_t i = 0; i < m->n; i++){
			for(size_t j = 0; m->ks[i] && j < m->q->e[i].nt; j++)
				free(m->ks[i][j].ids);
			free(m->ks[i]);
		}
	free(m->ks);
	if(m->fid)
		for(size_t i = 0; i < m->n; i++)
			free(m->fid[i]);
	free(m->fid); free(m->nfid);
	free(m->vb.p);
	free(m->tb.p);
	free(m->mb.p);
	lg_graph_pv_free(&m->pv);
	st_clear(&m->st);
}

lg_err_t lg_ql_meta(lg_graph_txn_t txn, const lg_ql_t *q, lg_txnid_t asof, lg_ql_budget_t *budget, int *ok, lg_jbuf_t *rec){
	*ok = 1;
	if(!q->has_meta)
		return LG_OK;
	const int keep = rec && q->meta_keep;
	const lq_elem_t *g = &q->meta;
	if(!g->nt && !keep)
		return LG_OK;
	lg_jbuf_t b = { 0 };
	lg_err_t r = lg_job_meta_view(txn, asof, &b);
	if(!r){
		lg_jbuf_byte(&b, JSB_DOC_END);
		r = b.err ? LG_E_NOMEM : LG_OK;
	}
	M m = m_bare(txn, q);
	m.bud = budget;
	m.mrec = b.p;
	m.mrec_n = b.n;
	for(size_t i = 0; !r && *ok && i < g->nt; i++){
		if(!(r = tick(&m)))
			r = test_ok(&m, &g->t[i], 0, LQ_META, NULL, ok);
	}
	if(r)
		*ok = 0;
	if(!r && *ok && keep){
		lg_jbuf_add(rec, b.p, b.n - 1);
		r = rec->err ? LG_E_NOMEM : LG_OK;
	}
	m_free(&m);
	free(b.p);
	return r;
}

/* ---------------------------------------------------------------- root sources */

// Where level 0 gets its entities (each with the element position it is tried at). A seed is the adhoc search's: the
// best-ranked element, from the id tests, the leading key fields or every entity. A scan is the given nodes and edges at
// every position that can hold them, then the extra nodes (ends) at every node position. Each (position, entity) pair is
// a seed at most once: the lists are sorted and unique, and ends holds none of nodes.
typedef struct {
	int scan, done;
	// seed
	size_t vi;           // id tests: the next value
	int init, more;      // key seeds: started; combinations left
	size_t ix[LG_KEYS_MAX]; // key seeds: the value of each leading field's test in this combination
	lg_graph_iter_t it;
	// scan
	const uint64_t *nodes, *edges, *ends;
	size_t nn, ne, nends;
	int phase;           // 0 nodes, 1 edges, 2 ends, 3 done
	size_t a, k;
	// stamp seed: the ids of the kind the element at spos holds that were touched in the log range its $updateID or
	// $last_modified lower bound leaves
	int stamp;
	size_t spos;
	uint64_t *sids;
	size_t sn, sk;
} rsrc_t;

static void rs_free(rsrc_t *s){
	if(s->it)
		lg_graph_iter_close(s->it);
	s->it = NULL;
	free(s->sids);
	s->sids = NULL;
}

// 1: v names the entity id *id (any spelling of the integer: 1, 1.0, 1e0); 0: it names no id; -1: out of memory
static int id_of(const lq_val_t *v, uint64_t *id){
	if(v->p[0] != JSB_NUM)
		return 0;
	uint8_t stack[128], *c = v->n + 40 <= sizeof stack ? stack : malloc(v->n + 40);
	if(!c)
		return -1;
	size_t cn = lg_value_canon_number(v->p, v->n, c);
	uint64_t x = 0;
	int ok = cn > 2;
	for(size_t i = 1; ok && i < cn - 1; i++){
		ok = c[i] >= '0' && c[i] <= '9' && x <= (UINT64_MAX - 9) / 10;
		x = x * 10 + (uint64_t)(c[i] - '0');
	}
	if(c != stack)
		free(c);
	*id = x;
	return ok;
}

// seeds from the leading key fields that have "=" tests: one exact lookup (nodes, all fields) or one prefix seek for
// each combination of the tests' values
static lg_err_t rs_key(M *m, rsrc_t *s, size_t pos, lg_entry_t **out){
	const lq_elem_t *el = &m->q->e[pos];
	size_t nl = el->nlead, nf = m->q->nkf[el->is_edge];
	if(!s->init){
		s->init = 1;
		s->more = 1;
	}
	for(;;){
		if(s->it){
			lg_entry_t *x = lg_graph_iter_next(s->it);
			if(x){
				*out = x;
				return 0;
			}
			lg_graph_iter_close(s->it);
			s->it = NULL;
		}
		if(!s->more)
			return 0;
		lg_keyval_t k[LG_KEYS_MAX];
		for(size_t i = 0; i < nl; i++)
			k[i] = keyval_of(&el->t[el->ti_key[i]].vals[s->ix[i]]);
		size_t i = nl;
		while(i && ++s->ix[i - 1] == el->t[el->ti_key[i - 1]].nv)
			s->ix[--i] = 0;
		s->more = i != 0;
		if(!el->is_edge && nl == nf){
			lg_node_t *n = lg_graph_node_lookup(m->txn, k, nl, m->asof);
			if(n){
				*out = (lg_entry_t *)n;
				return 0;
			}
		}else
			s->it = el->is_edge ? lg_graph_edges_prefix(m->txn, k, nl, m->asof) : lg_graph_nodes_prefix(m->txn, k, nl, m->asof);
		int r = lg_graph_txn_error(m->txn);
		if(r)
			return r;
	}
}

static lg_err_t rs_seed(M *m, rsrc_t *s, size_t *pos, lg_entry_t **out){
	const lg_ql_t *q = m->q;
	const lq_elem_t *el = &q->e[q->best];
	if(s->stamp){
		const int edge = q->e[s->spos].is_edge;
		*pos = s->spos;
		while(s->sk < s->sn){
			uint64_t id = s->sids[s->sk++];
			lg_entry_t *e = fetch(m, edge, id);
			if(e){
				*out = e;
				return 0;
			}
			int r = lg_graph_txn_error(m->txn);
			if(r)
				return r;
		}
		return 0;
	}
	*pos = q->best;
	if(el->ti_id >= 0){
		const lq_test_t *t = &el->t[el->ti_id];
		while(s->vi < t->nv){
			uint64_t id;
			int ok = id_of(&t->vals[s->vi++], &id);
			if(ok < 0)
				return LG_E_NOMEM;
			if(!ok)
				continue;
			lg_entry_t *e = fetch(m, el->is_edge, id);
			if(e){
				*out = e;
				return 0;
			}
			int r = lg_graph_txn_error(m->txn);
			if(r)
				return r;
		}
		return 0;
	}
	if(el->nlead)
		return rs_key(m, s, q->best, out);
	if(!s->init){
		s->init = 1;
		s->it = el->is_edge ? lg_graph_edges(m->txn, m->asof) : lg_graph_nodes(m->txn, m->asof);
		if(!s->it)
			return lg_graph_txn_error(m->txn);
	}
	if(s->it){
		lg_entry_t *e = lg_graph_iter_next(s->it);
		if(e){
			*out = e;
			return 0;
		}
		lg_graph_iter_close(s->it);
		s->it = NULL;
	}
	return 0;
}

static lg_err_t rs_scan(M *m, rsrc_t *s, size_t *pos, lg_entry_t **out){
	const lg_ql_t *q = m->q;
	for(; s->phase < 3; s->phase++, s->a = s->k = 0){
		const int want_edge = 1 == s->phase;
		const uint64_t *ids = 0 == s->phase ? s->nodes : want_edge ? s->edges : s->ends;
		const size_t cnt = 0 == s->phase ? s->nn : want_edge ? s->ne : s->nends;
		while(s->a < q->n){
			if(q->e[s->a].is_edge != want_edge || s->k >= cnt){
				s->a++;
				s->k = 0;
				continue;
			}
			lg_entry_t *e = fetch(m, want_edge, ids[s->k++]);
			*pos = s->a;
			if(e){
				*out = e;
				return 0;
			}
			int r = lg_graph_txn_error(m->txn);
			if(r)
				return r;
		}
	}
	return 0;
}

// is id a seed of the scan at element position a
static int rs_seeds(const rsrc_t *s, const lg_ql_t *q, size_t a, uint64_t id){
	if(q->e[a].is_edge)
		return u64_find(s->edges, s->ne, id, NULL);
	return u64_find(s->nodes, s->nn, id, NULL) || u64_find(s->ends, s->nends, id, NULL);
}

// the next root entity (owned by the caller) and the element position to try it at; *out = NULL at the end
static lg_err_t rs_next(M *m, rsrc_t *s, size_t *pos, lg_entry_t **out){
	*out = NULL;
	if(s->done)
		return 0;
	int r = s->scan ? rs_scan(m, s, pos, out) : rs_seed(m, s, pos, out);
	if(r || !*out)
		s->done = 1;
	return r;
}

static lg_err_t holds_with(M *m, lg_txnid_t asof, const uint64_t *ids, int *holds){
	const lg_ql_t *q = m->q;
	m_asof(m, asof);
	st_clear(&m->st);
	int r = 0, ok = 1;
	for(size_t i = 0; !r && ok && i < q->n; i++){
		lg_entry_t *e = fetch(m, q->e[i].is_edge, ids[i]);
		if(!e){
			ok = 0;
			r = lg_graph_txn_error(m->txn);
			break;
		}
		r = check(m, i, e, &ok);
		lg_mem_free(e);
	}
	*holds = !r && ok;
	return r;
}

// 1 if an "=*" test on any element resolves to a different value as of `to` (0 = now) than it did as of `from`
static lg_err_t changed_with(M *m, lg_txnid_t from, lg_txnid_t to, const uint64_t *ids, int *changed){
	const lg_ql_t *q = m->q;
	int r = 0, diff = 0;
	for(size_t i = 0; !r && !diff && i < q->n; i++){
		const lq_elem_t *el = &q->e[i];
		size_t k;
		for(k = 0; k < el->nt && el->t[k].op != LQ_ANY; k++)
			;
		if(k == el->nt)
			continue;
		lg_entry_t *e = fetch(m, el->is_edge, ids[i]);
		if(!e){
			r = lg_graph_txn_error(m->txn);
			break;
		}
		for(; !r && !diff && k < el->nt; k++){
			const lq_test_t *t = &el->t[k];
			if(t->op != LQ_ANY)
				continue;
			const uint8_t *v;
			size_t n;
			int now, was;
			m_asof(m, to);
			st_clear(&m->st);
			if((r = resolve(m, t, m->kid[i][k], el->is_edge, e, &v, &n, &now)) || !now)
				continue;
			uint8_t *cur = malloc(n ? n : 1);
			if(!cur){
				r = LG_E_NOMEM;
				break;
			}
			memcpy(cur, v, n);
			size_t cn = n;
			m_asof(m, from);
			st_clear(&m->st);
			if(!(r = resolve(m, t, m->kid[i][k], el->is_edge, e, &v, &n, &was)))
				diff = !was || n != cn || memcmp(v, cur, n);
			free(cur);
		}
		lg_mem_free(e);
	}
	*changed = !r && diff;
	return r;
}

lg_err_t lg_ql_holds(lg_graph_txn_t txn, const lg_ql_t *q, lg_txnid_t pos, const uint64_t *ids, int *holds){
	*holds = 0;
	if(q->cannot_match || pos <= 1)
		return 0;
	M m = m_bare(txn, q);
	int r = m_keys(&m);
	if(!r && !m.none)
		r = holds_with(&m, pos, ids, holds);
	m_free(&m);
	return r;
}

/* ---------------------------------------------------------------- iterators */

struct lg_ql_iter {
	M m;
	int stream;          // a stream iterator filters its scan (sc); the others search
	int err, done;
	// search
	lvl_t *lv;           // one per chain element
	size_t lvl;          // the level being filled
	int root_set;
	rsrc_t rs;
	// stream
	lg_ql_iter_t *sc;    // the search from what from..to touched, as of `to`; its matches are filtered for novelty
	uint64_t *tnodes, *tedges, *tends; // what it searches from
	lg_txnid_t from, to;
	lg_ql_seen_t *seen;  // lg_ql_dedupe: the caller's memory of the kept ids returned (not owned)
};

/* ---------------------------------------------------------------- seen: a CLOCK cache of returned chains */

/*
 * lg_ql_dedupe's memory: the kept ids of the matches returned, in one block allocated at the first insert and never grown,
 * holding max_ids / k entries of k ids (k: the query's kept elements). Links are slot indexes; a bucket's head holds its
 * first slot plus one, so 0 is an empty bucket and the block comes zeroed from calloc: the OS supplies zero pages as the
 * buckets are first used, so a small answer touches little of it. An entry is in the hash chain of its bucket; a hit sets
 * its referenced bit; a miss takes a free slot, else the clock hand's: an entry with its bit set loses the bit and is passed
 * over once, so a chain that keeps repeating stays. Duplicates of a chain come close together (siblings of one search
 * step), so a bounded window catches them; one evicted before its repeat turns up is returned again.
 */
#define NIL UINT32_MAX // the end of a bucket's chain

struct lg_ql_seen {
	size_t max_ids;
	size_t k;               // ids per entry, from the first insert
	uint32_t cap, n, hand;  // entries the block holds, in use, the clock hand
	uint32_t mask;          // buckets - 1
	void *block;
	uint64_t *ids;          // cap entries of k ids
	uint32_t *next;         // per entry: the next in its bucket (NIL: none)
	uint32_t *head;         // per bucket: its first entry plus one (0: none)
	uint8_t *ref;           // per entry: the referenced bit
};

lg_ql_seen_t *lg_ql_seen_new(size_t max_ids){
	lg_ql_seen_t *s = calloc(1, sizeof *s);
	if(s)
		s->max_ids = max_ids ? max_ids : 1;
	return s;
}

void lg_ql_seen_free(lg_ql_seen_t *s){
	if(s){
		free(s->block);
		free(s);
	}
}

static uint64_t tuple_hash(const uint64_t *v, size_t n){
	uint64_t h = 0x9e3779b97f4a7c15u;
	for(size_t i = 0; i < n; i++){
		h ^= v[i] + 0x9e3779b97f4a7c15u + (h << 6) + (h >> 2);
		h *= 0xff51afd7ed558ccdu;
	}
	return h ^ (h >> 33);
}

static uint32_t seen_bucket(const lg_ql_seen_t *s, const uint64_t *key){
	return (uint32_t)tuple_hash(key, s->k) & s->mask;
}

static int seen_init(lg_ql_seen_t *s, size_t k){
	size_t cap = s->max_ids / k;
	if(!cap)
		cap = 1;
	if(cap > NIL - 1)
		cap = NIL - 1;
	size_t nb = 1;
	while(nb < cap)
		nb <<= 1;
	const size_t ids = cap * k * sizeof(uint64_t), next = cap * sizeof(uint32_t), head = nb * sizeof(uint32_t);
	uint8_t *b = calloc(1, ids + next + head + cap);
	if(!b)
		return -1;
	s->block = b;
	s->ids = (uint64_t *)b;
	s->next = (uint32_t *)(b + ids);
	s->head = (uint32_t *)(b + ids + next);
	s->ref = b + ids + next + head;
	s->k = k;
	s->cap = (uint32_t)cap;
	s->mask = (uint32_t)(nb - 1);
	s->n = s->hand = 0;
	return 0;
}

// forgets every entry, in time proportional to the entries in use
void lg_ql_seen_clear(lg_ql_seen_t *s){
	if(!s || !s->block)
		return;
	for(uint32_t i = 0; i < s->n; i++){
		s->head[seen_bucket(s, s->ids + (size_t)i * s->k)] = 0;
		s->ref[i] = 0;
	}
	s->n = s->hand = 0;
}

// the slot for a new entry: a free one, else the clock hand's victim, taken out of its bucket
static uint32_t seen_slot(lg_ql_seen_t *s){
	if(s->n < s->cap)
		return s->n++;
	for(;; s->hand = s->hand + 1 == s->cap ? 0 : s->hand + 1){
		if(s->ref[s->hand]){
			s->ref[s->hand] = 0;
			continue;
		}
		const uint32_t v = s->hand;
		s->hand = s->hand + 1 == s->cap ? 0 : s->hand + 1;
		uint32_t *at = &s->head[seen_bucket(s, s->ids + (size_t)v * s->k)];
		if(*at == v + 1){
			*at = s->next[v] == NIL ? 0 : s->next[v] + 1;
			return v;
		}
		for(at = &s->next[*at - 1]; *at != v; at = &s->next[*at])
			;
		*at = s->next[v];
		return v;
	}
}

int lg_ql_seen_add(lg_ql_seen_t *s, const lg_ql_t *q, const uint64_t *ids){
	uint64_t key[LG_QL_MAX_ELEMS];
	const size_t k = lg_ql_project(q, ids, key);
	if(!s->block && seen_init(s, k))
		return -1;
	if(k != s->k)
		return -1; // one cache serves one query
	const uint32_t b = seen_bucket(s, key);
	for(uint32_t e = s->head[b] ? s->head[b] - 1 : NIL; e != NIL; e = s->next[e])
		if(!memcmp(s->ids + (size_t)e * k, key, k * sizeof *key)){
			s->ref[e] = 1;
			return 0;
		}
	const uint32_t e = seen_slot(s);
	memcpy(s->ids + (size_t)e * k, key, k * sizeof *key);
	s->ref[e] = 0;
	s->next[e] = s->head[b] ? s->head[b] - 1 : NIL;
	s->head[b] = e + 1;
	return 1;
}


// every entity still held and every cursor still open
static void it_unwind(lg_ql_iter_t *it){
	M *m = &it->m;
	if(it->lv)
		for(size_t i = 0; i < m->n; i++){
			if(it->lv[i].has)
				release(m, it->lv[i].apos);
			it->lv[i].has = 0;
			lvl_close(&it->lv[i]);
		}
	rs_free(&it->rs);
}

static int it_fail(lg_ql_iter_t *it, int r){
	it->err = r;
	it_unwind(it);
	return -1;
}

static int search_next(lg_ql_iter_t *it, uint64_t *ids){
	M *m = &it->m;
	for(;;){
		lvl_t *lv = &it->lv[it->lvl];
		if(lv->has){
			release(m, lv->apos);
			lv->has = 0;
		}
		lg_entry_t *e = NULL;
		size_t pos = 0;
		int r;
		if(!it->lvl){
			r = rs_next(m, &it->rs, &pos, &e);
			if(!r && e && (!it->root_set || pos != m->root)){
				set_root(m, pos);
				it->root_set = 1;
			}
		}else{
			r = lvl_next(m, lv, &e);
			pos = lv->pos;
		}
		if(r)
			return it_fail(it, r);
		if(!e){
			if(!it->lvl)
				return 0;
			it->lvl--;
			continue;
		}
		int ok;
		if((r = take(m, pos, e, &ok)))
			return it_fail(it, r);
		if(!ok)
			continue;
		lv->has = 1;
		lv->apos = pos;
		if(it->lvl + 1 == m->n){
			memcpy(ids, m->ids, m->n * sizeof *ids);
			return 1;
		}
		it->lvl++;
		lvl_open(m, &it->lv[it->lvl], it->lvl);
	}
}

// the next match of the search from what the range touched that is new or changed: it did not hold before `from`, or
// an "=*" test now sees another value
// A match holding several touched entities is found once from each; it is kept only from the first position that holds
// one, so it is decided on once and reported once.
static int stream_next(lg_ql_iter_t *it, uint64_t *ids){
	int more;
	const lg_ql_iter_t *sc = it->sc;
	while((more = lg_ql_next(it->sc, ids)) > 0){
		int first = 1;
		for(size_t b = 0; first && b < sc->m.root; b++)
			first = !rs_seeds(&sc->rs, it->m.q, b, ids[b]);
		if(!first)
			continue;
		int holds = 0, changed = 0, r = 0;
		if(it->from > 1 && !(r = holds_with(&it->m, it->from, ids, &holds)) && holds)
			r = changed_with(&it->m, it->from, it->to, ids, &changed);
		if(r)
			return it_fail(it, r);
		if(!holds || changed)
			return 1;
	}
	return more < 0 ? it_fail(it, lg_ql_iter_error(it->sc)) : 0;
}

int lg_ql_next(lg_ql_iter_t *it, uint64_t *ids){
	if(it->err)
		return -1;
	if(it->done)
		return 0;
	int r;
	for(;;){
		r = it->stream ? stream_next(it, ids) : search_next(it, ids);
		if(r <= 0 || !it->seen)
			break;
		int fresh = lg_ql_seen_add(it->seen, it->m.q, ids);
		if(fresh < 0)
			return it_fail(it, LG_E_NOMEM);
		if(fresh)
			break;
	}
	if(r)
		return r;
	it->done = 1;
	it_unwind(it);
	int e = lg_graph_txn_error(it->m.txn);
	return e ? it_fail(it, e) : 0;
}

lg_err_t lg_ql_iter_error(const lg_ql_iter_t *it){ return it->err; }

void lg_ql_close(lg_ql_iter_t *it){
	if(!it)
		return;
	it_unwind(it);
	lg_ql_close(it->sc);
	free(it->tnodes);
	free(it->tedges);
	free(it->tends);
	free(it->lv);
	m_free(&it->m);
	free(it);
}

static lg_err_t it_open(lg_graph_txn_t txn, const lg_ql_t *q, lg_txnid_t asof, lg_ql_budget_t *budget, lg_ql_iter_t **out){
	*out = NULL;
	if(!q->n)
		return LG_E_BAD_ARG;
	lg_ql_iter_t *it = calloc(1, sizeof *it);
	if(!it)
		return LG_E_NOMEM;
	int r = m_init(&it->m, txn, q, asof, budget);
	it->lv = calloc(q->n, sizeof *it->lv);
	if(!r && !it->lv)
		r = LG_E_NOMEM;
	if(r){
		lg_ql_close(it);
		return r;
	}
	it->done = q->cannot_match || it->m.none;
	*out = it;
	return 0;
}

/* ---------------------------------------------------------------- stamp seeds */

// Every entity whose last change as of `asof` is in txn T or later was touched by a record at or after the start of T,
// so a lower bound on $updateID (a txn id), or on $last_modified (the first txn whose stamp meets it), bounds the range
// of log records that can hold a match. The candidates are checked like any seed: only the order of the matches can
// differ from a full scan.

#define STAMP_SEED_RATIO 3 // seed from the log when its range is under a third of the entities a scan would read (measured break-even: about 0.5 for a scan, 0.7 for a key-prefix scan; a record costs about 1.6 times an entity)

static int stamp_pred(int64_t us, void *ud){
	const lq_test_t *t = ud;
	char text[LG_STAMP_TEXT];
	uint8_t b[LG_STAMP_TEXT + 2];
	size_t n = lg_graph_stamp_text(us, text);
	if(!n)
		return 0;
	b[0] = JSB_STR;
	memcpy(b + 1, text, n);
	b[n + 1] = 0xff;
	for(size_t i = 0; i < t->nv; i++){
		const lq_val_t *l = &t->vals[i];
		if(l->p[0] != JSB_STR)
			continue;
		int c = lg_value_ncmp(b, n + 2, l->p, l->n);
		if(t->op == LQ_GT ? c > 0 : t->op == LQ_GE ? c >= 0 : c == 0)
			return 1;
	}
	return 0;
}

// where txn t begins in the log; UINT64_MAX when no txn has that id yet (so nothing can have changed in it). The write txn's own
// unfinished work counts: a query sees it.
static uint64_t txn_floor(lg_graph_txn_t txn, lg_txnid_t t, lg_err_t *err){
	lg_logid_t start, end;
	if(t < 1)
		t = 1;
	if(t > lg_graph_txn_count(txn))
		return UINT64_MAX;
	if((*err = lg_graph_txn_log_range(txn, t, &start, &end)))
		return UINT64_MAX;
	return start;
}

// 1 with *x set to a log position (UINT64_MAX: nothing can match) when the test bounds the log range from below; 0 when it does not
static int stamp_floor(lg_graph_txn_t txn, lg_txnid_t asof, const lq_test_t *t, uint64_t *x, lg_err_t *err){
	if(t->mark || t->np != 1 || (t->op != LQ_GT && t->op != LQ_GE && t->op != LQ_EQ))
		return 0;
	if(t->vf == VF_UPDATEID){
		uint64_t v, lo = UINT64_MAX;
		for(size_t i = 0; i < t->nv; i++){
			const int got = id_of(&t->vals[i], &v);
			if(got < 0){
				*err = LG_E_NOMEM;
				return 0;
			}
			if(!got){
				if(t->op == LQ_EQ && t->vals[i].p[0] != JSB_NUM)
					continue; // never equal to a number
				return 0;
			}
			if(t->op == LQ_GT){
				if(v == UINT64_MAX)
					continue;
				v++;
			}
			if(v < lo)
				lo = v;
		}
		*x = lo == UINT64_MAX ? lo : txn_floor(txn, lo, err);
		return !*err;
	}
	if(t->vf == VF_LAST_MODIFIED){
		lg_txnid_t first;
		if((*err = lg_graph_txn_stamp_first(txn, asof, stamp_pred, (void *)t, &first)))
			return 0;
		*x = first ? txn_floor(txn, first, err) : UINT64_MAX;
		return !*err;
	}
	return 0;
}

static lg_err_t stamp_plan(lg_ql_iter_t *it){
	M *m = &it->m;
	const lg_ql_t *q = m->q;
	if(q->cannot_match || m->none || q->e[q->best].rank <= 3)
		return 0;
	size_t pick = 0;
	uint64_t px = 0;
	int have = 0;
	lg_err_t err = LG_OK;
	for(size_t i = 0; !err && i < q->n; i++){
		uint64_t ex = 0;
		int any = 0;
		for(size_t j = 0; !err && j < q->e[i].nt; j++){
			uint64_t x;
			if(stamp_floor(m->txn, m->asof, &q->e[i].t[j], &x, &err) && (!any || x > ex)){
				ex = x;
				any = 1;
			}
		}
		if(any && (!have || ex > px)){
			pick = i;
			px = ex;
			have = 1;
		}
	}
	if(err)
		return err;
	if(!have)
		return 0;
	const lg_logid_t end = m->before ? m->before : lg_graph_log_next_id(m->txn);
	uint64_t range = px >= end ? 0 : end - px;
	size_t all = q->e[q->best].is_edge ? lg_graph_edges_count(m->txn, m->asof) : lg_graph_nodes_count(m->txn, m->asof);
	if((err = lg_graph_txn_error(m->txn)))
		return err;
	if(range > all / STAMP_SEED_RATIO)
		return 0;
	uint64_t *nodes = NULL, *edges = NULL;
	size_t nn = 0, ne = 0;
	if(range && (err = lg_touched(m->txn, px, end, &nodes, &nn, &edges, &ne)))
		return err;
	rsrc_t *s = &it->rs;
	s->stamp = 1;
	s->spos = pick;
	if(q->e[pick].is_edge){
		s->sids = edges;
		s->sn = ne;
		free(nodes);
	}else{
		s->sids = nodes;
		s->sn = nn;
		free(edges);
	}
	return 0;
}

lg_err_t lg_ql_open_plain(lg_graph_txn_t txn, const lg_ql_t *q, lg_txnid_t asof, lg_ql_budget_t *budget, lg_ql_iter_t **out){
	return it_open(txn, q, asof, budget, out);
}

lg_err_t lg_ql_open(lg_graph_txn_t txn, const lg_ql_t *q, lg_txnid_t asof, lg_ql_budget_t *budget, lg_ql_iter_t **out){
	int r = it_open(txn, q, asof, budget, out);
	if(!r && (r = stamp_plan(*out))){
		lg_ql_close(*out);
		*out = NULL;
	}
	return r;
}

void lg_ql_dedupe(lg_ql_iter_t *it, lg_ql_seen_t *seen){
	it->seen = lg_ql_nkeep(it->m.q) < lg_ql_len(it->m.q) ? seen : NULL; // keeping every element, no two matches look alike
}

lg_err_t lg_ql_open_scan(lg_graph_txn_t txn, const lg_ql_t *q, lg_txnid_t asof, const uint64_t *nodes, size_t nn,
                      const uint64_t *edges, size_t ne, lg_ql_budget_t *budget, lg_ql_iter_t **out){
	int r = it_open(txn, q, asof, budget, out);
	if(!r){
		(*out)->rs.scan = 1;
		(*out)->rs.nodes = nodes;
		(*out)->rs.nn = nn;
		(*out)->rs.edges = edges;
		(*out)->rs.ne = ne;
	}
	return r;
}

/* The property keys a stream's candidates depend on, sorted and without repeats, from m's resolved names: *keys NULL (every
 * key) when a test reads $updateID or $last_modified. A name never stored resolves to 0 and needs no key: nothing in the
 * range can be a record of it. */
static lg_err_t stream_keys(const lg_ql_t *q, const M *m, lg_strid_t **keys, size_t *nk){
	size_t n = 0;
	*keys = NULL;
	*nk = 0;
	for(size_t i = 0; i < q->n; i++)
		for(size_t j = 0; j < q->e[i].nt; j++){
			const int vf = q->e[i].t[j].vf;
			if(VF_UPDATEID == vf || VF_LAST_MODIFIED == vf)
				return LG_OK;
			n++;
		}
	lg_strid_t *k = malloc((n ? n : 1) * sizeof *k);
	if(!k)
		return LG_E_NOMEM;
	n = 0;
	for(size_t i = 0; i < q->n; i++)
		for(size_t j = 0; j < q->e[i].nt; j++)
			if(m->kid[i][j])
				k[n++] = m->kid[i][j];
	*keys = k;
	*nk = u64_uniq(k, n);
	return LG_OK;
}

// The ends of the touched edges that are not touched nodes themselves, sorted and unique: neighbor-derived fields
// ($edge_count and friends) change at both ends of a new or removed edge.
static lg_err_t edge_ends(lg_graph_txn_t txn, const uint64_t *nodes, size_t nn, const uint64_t *edges, size_t ne, uint64_t **out,
                          size_t *n){
	*out = NULL;
	*n = 0;
	if(!ne)
		return LG_OK;
	uint64_t *v = malloc(2 * ne * sizeof *v);
	if(!v)
		return LG_E_NOMEM;
	size_t k = 0;
	for(size_t i = 0; i < ne; i++){
		lg_edge_t *e = lg_graph_edge(txn, edges[i]);
		if(!e){
			lg_err_t r = lg_graph_txn_error(txn);
			if(r){
				free(v);
				return r;
			}
			continue;
		}
		v[k++] = e->src;
		v[k++] = e->tgt;
		lg_mem_free(e);
	}
	k = u64_uniq(v, k);
	size_t w = 0;
	for(size_t i = 0; i < k; i++)
		if(!u64_find(nodes, nn, v[i], NULL))
			v[w++] = v[i];
	*out = v;
	*n = w;
	return LG_OK;
}

lg_err_t lg_ql_open_stream(lg_graph_txn_t txn, const lg_ql_t *q, lg_txnid_t from, lg_txnid_t to, lg_ql_budget_t *budget,
                        lg_txnid_t *next, lg_ql_iter_t **out){
	*out = NULL;
	if(!q->n)
		return LG_E_BAD_ARG;
	const lg_txnid_t end = lg_graph_txn_next_id(txn);
	if(!to || to > end)
		to = end;
	if(from < 1) // txn ids start at 1: from 0 is from the start, and on a job with none there is nothing to read
		from = 1;
	if(next)
		*next = to;
	lg_ql_iter_t *it = calloc(1, sizeof *it);
	if(!it)
		return LG_E_NOMEM;
	it->m = m_bare(txn, q);
	it->m.bud = budget; // the novelty checks spend it too
	it->stream = 1;
	it->from = from;
	it->to = to;
	int r = q->cannot_match || from >= to ? 0 : m_keys(&it->m);
	if(r){
		lg_ql_close(it);
		return r;
	}
	if(q->cannot_match || from >= to || it->m.none){
		it->done = 1;
		*out = it;
		return 0;
	}
	// the candidates: every match containing something the transactions from..to touched, each as of `to`. Only a change to a
	// property some test reads can change whether a match holds or what an "=*" test sees, so other properties' records are
	// skipped, unless a test reads $updateID or $last_modified, which every change moves.
	uint64_t *nodes = NULL, *edges = NULL;
	size_t nn = 0, ne = 0;
	lg_strid_t *keys = NULL;
	size_t nk = 0;
	r = stream_keys(q, &it->m, &keys, &nk);
	lg_logid_t first = 0, last = 0, tend;
	if(!r && !(r = lg_graph_txn_log_range(txn, from, &first, &tend)) && !(r = lg_graph_txn_log_range(txn, to - 1, &tend, &last)) &&
	   !(r = spend(budget, last > first ? last - first : 0)))
		r = lg_touched_keys(txn, first, last, keys, nk, &nodes, &nn, &edges, &ne);
	free(keys);
	it->tnodes = nodes; // the search reads them as it goes
	it->tedges = edges;
	uint64_t *ends = NULL;
	size_t nends = 0;
	if(!r && q->uses_nbr)
		r = edge_ends(txn, nodes, nn, edges, ne, &ends, &nends);
	it->tends = ends;
	if(!r && !(r = lg_ql_open_scan(txn, q, to, nodes, nn, edges, ne, budget, &it->sc))){
		it->sc->rs.ends = ends;
		it->sc->rs.nends = nends;
	}
	if(r){
		lg_ql_close(it);
		return r;
	}
	*out = it;
	return 0;
}

