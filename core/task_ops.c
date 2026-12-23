#define _GNU_SOURCE
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "flow_priv.h"
#include "delta.h"
#include "ingest.h"
#include "job.h"
#include "jwrite.h"
#include "tbl.h"

/* ---------------------------------------------------------------- claim and updates */

static int in_array(const char *const *v, size_t n, const char *s, size_t sn){
	for(size_t i = 0; i < n; i++)
		if(strlen(v[i]) == sn && !memcmp(v[i], s, sn))
			return 1;
	return 0;
}

// whether the open entry (task id, ready time, flow query) is one this claim may take now
static int open_takeable(const flows_t *fs, const lg_claim_sel_t *sel, int64_t now, const char *id, int64_t ready, const char *q, size_t qn){
	return ready <= now && flow_serves(flows_find_n(fs, q, qn)) &&
	       !(sel && ((sel->nqueries && !in_array(sel->queries, sel->nqueries, q, qn)) ||
	                 in_array(sel->ignore, sel->nignore, id, LG_TASK_ID_LEN)));
}

// whether this claim lets the flow build a task
static int flow_wanted(const flow_t *f, const lg_claim_sel_t *sel){
	return !(sel && sel->nqueries && !in_array(sel->queries, sel->nqueries, f->query, f->h.qlen));
}

/*
 * Order inside a job: open tasks in the order they became claimable (a retry first, then active ones whose timeout expired,
 * the longest lapsed first), skipping the ignored
 * ids, the queries the claim did not ask for and tasks whose flow is disabled; then new tasks from flows, the retired
 * ones first and the current one last. A task is served by whatever flow its query names now; a task whose query has no
 * flow is served too.
 */
// the read ahead of flow f in prep, NULL when there is none
static const prep_flow_t *prep_of(const lg_claim_prep_t *prep, const flow_t *f){
	for(size_t i = 0; prep && i < prep->n; i++)
		if(prep->v[i].aid == f->aid && prep->v[i].fid == f->h.fid)
			return &prep->v[i];
	return NULL;
}

lg_err_t lg_task_claim(lg_graph_txn_t txn, const char *adapter, const lg_claim_sel_t *sel, int64_t now, int64_t timeout_us,
                  lg_claim_prep_t *prep, char tid[LG_TASK_ID_LEN + 1], lg_jbuf_t *recs, int *found){
	*found = 0;
	size_t al = strlen(adapter);
	if(!al || al > NAME_MAX_LEN || (sel && sel->instance && !lg_instance_valid(sel->instance)))
		return LG_E_BAD_ARG;
	if(sel && sel->limit > LG_FLOW_LIMIT_MAX){ // a task never holds more than a flow's limit could make it
		lg_set_error(txn_lg(txn), LG_E_BAD_ARG, "a claim's limit is at most %u records", (unsigned)LG_FLOW_LIMIT_MAX);
		return LG_E_BAD_ARG;
	}
	flows_t fs;
	uint32_t aid;
	lg_err_t r = adapter_find(txn, adapter, al, &aid);
	if(!r)
		r = flows_load(txn, aid, &fs);
	if(r)
		return r;
	uint8_t pfx[LG_AID_MAX];
	size_t pl = aid_put(pfx, aid);
	tbl_iter_t it;
	int it_open = aid && !(r = tbl_iter_open(txn, &it, LG_GRAPH_TBL_OPEN, pfx, pl));
	task_t t = { 0 };
	const flow_t *served = NULL;
	void *key, *data;
	size_t kn, dn;
	char cand[LG_TASK_ID_LEN + 1];
	int reissue = 0;
	while(it_open && !r && !*found && tbl_iter_next(&it, &key, &kn, &data, &dn)){
		int64_t ready;
		const uint8_t *tk;
		const char *q;
		size_t qn;
		if(!open_entry(key, kn, pl, data, dn, &ready, &tk, &q, &qn)){
			r = LG_E_CORRUPT;
			break;
		}
		if(ready > now)
			break; // in ready order: none after it is due either
		lg_job_id_unpack(tk, cand);
		if(!open_takeable(&fs, sel, now, cand, ready, q, qn))
			continue;
		const flow_t *f = flows_find_n(&fs, q, qn);
		if((r = task_load(txn, cand, &t, recs != NULL)))
			break;
		*found = 1;
		reissue = 1;
		served = f;
	}
	if(it_open)
		tbl_iter_close(&it);
	int stale = 0;
	for(int pass = 0; !r && !*found && !stale && pass < 2; pass++)
		for(size_t i = 0; !r && !*found && !stale && i < fs.n; i++){
			flow_t *f = &fs.v[i];
			if(!!f->h.current != pass || !flow_wanted(f, sel))
				continue;
			const prep_flow_t *pf = prep_of(prep, f);
			if(prep && !pf && f->h.enabled && f->h.autotask && f->h.pos < lg_graph_txn_next_id(txn) &&
			   f->h.nq < (sel && sel->limit ? sel->limit : f->h.limit)){
				stale = 1; // a stream the read ahead did not expect to read: read again rather than here
				break;
			}
			r = flow_build(txn, f, sel ? sel->limit : 0, now, pf, &t, found, &stale);
			if(!r && *found){
				served = f;
				r = task_new_id(txn, now, cand);
			}
		}
	if(prep)
		prep->stale = stale;
	if(!r && *found){
		memcpy(tid, cand, sizeof cand);
		t.h.retries += reissue && t.h.retries < UINT32_MAX; // saturates, as a bulk retry does
		t.h.state = LG_TASK_ACTIVE;
		t.h.timeout_ms = timeout_us < 0 ? 0 : timeout_us ? us_to_ms(timeout_us) : served ? served->h.timeout_ms : us_to_ms(LG_TASK_TIMEOUT_US);
		t.h.updated = t.h.claimed = now;
		r = claim_put(txn, tid, &t, sel ? sel->instance : NULL, &t.h.claim);
		if(!r)
			r = task_store(txn, tid, &t);
		if(!r && recs)
			r = render_records(txn, &t, recs);
	}
	task_free(&t);
	flows_free(&fs);
	if(!r)
		r = lg_graph_txn_error(txn);
	return r ? r : recs && recs->err ? LG_E_NOMEM : LG_OK;
}

static void prep_flow_free(prep_flow_t *pf){
	free(pf->ids);
	free(pf->m);
}

void lg_claim_prep_free(lg_claim_prep_t *prep){
	if(!prep)
		return;
	for(size_t i = 0; i < prep->n; i++)
		prep_flow_free(&prep->v[i]);
	free(prep->v);
	free(prep);
}

int lg_claim_prep_stale(const lg_claim_prep_t *prep){
	return prep && prep->stale;
}

// whether the adapter (aid) has an open task a claim may take at `now`
static int open_takeable_any(lg_graph_txn_t txn, uint32_t aid, const flows_t *fs, const lg_claim_sel_t *sel, int64_t now){
	uint8_t pfx[LG_AID_MAX];
	size_t pl = aid_put(pfx, aid);
	tbl_iter_t it;
	int found = 0;
	if(aid && !tbl_iter_open(txn, &it, LG_GRAPH_TBL_OPEN, pfx, pl)){
		void *key, *data;
		size_t kn, dn;
		while(!found && tbl_iter_next(&it, &key, &kn, &data, &dn)){
			int64_t ready;
			const uint8_t *tk;
			const char *q;
			size_t qn;
			char id[LG_TASK_ID_LEN + 1];
			if(!open_entry(key, kn, pl, data, dn, &ready, &tk, &q, &qn))
				continue;
			if(ready > now)
				break;
			lg_job_id_unpack(tk, id);
			found = open_takeable(fs, sel, now, id, ready, q, qn);
		}
		tbl_iter_close(&it);
	}
	return found;
}

/* Mirrors lg_task_claim's choice: an open task, else the flows in its order. A flow serves the claim when its buffer has
 * records or its stream yields some; one that has neither is passed over (the claim moves its bookmark to the end), so its
 * read is kept too and the next flow is read. */
lg_err_t lg_task_claim_prep(lg_graph_txn_t txn, const char *adapter, const lg_claim_sel_t *sel, int64_t now, lg_claim_prep_t **out){
	*out = NULL;
	size_t al = strlen(adapter);
	if(!al || al > NAME_MAX_LEN)
		return LG_E_BAD_ARG;
	lg_claim_prep_t *p = calloc(1, sizeof *p);
	if(!p)
		return LG_E_NOMEM;
	flows_t fs;
	uint32_t aid;
	lg_err_t r = adapter_find(txn, adapter, al, &aid);
	if(!r)
		r = flows_load(txn, aid, &fs);
	if(r){
		free(p);
		return r;
	}
	int served = !aid || open_takeable_any(txn, aid, &fs, sel, now);
	const lg_txnid_t next = lg_graph_txn_next_id(txn);
	size_t cap = 0;
	for(int pass = 0; !r && !served && pass < 2; pass++)
		for(size_t i = 0; !r && !served && i < fs.n; i++){
			flow_t *f = &fs.v[i];
			if(!!f->h.current != pass || !flow_wanted(f, sel) || !f->h.enabled)
				continue;
			const uint32_t limit = sel && sel->limit ? sel->limit : f->h.limit;
			if(f->h.nq >= limit || !f->h.autotask || f->h.pos >= next){
				served = f->h.nq > 0;
				continue;
			}
			prep_flow_t *v = lg_grow(p->v, &cap, p->n + 1, sizeof *v, 4);
			if(!v){
				r = LG_E_NOMEM;
				break;
			}
			p->v = v;
			prep_flow_t *pf = &p->v[p->n++];
			*pf = (prep_flow_t){ 0 };
			r = flow_prep(txn, f, limit, pf);
			served = f->h.nq || pf->nm;
		}
	flows_free(&fs);
	if(!r)
		r = lg_graph_txn_error(txn);
	if(r)
		lg_claim_prep_free(p);
	else
		*out = p;
	return r;
}

// The read-only twin of lg_task_claim: the same tests, nothing written. A flow with buffered records or a grown stream
// counts although a build may find nothing: over-approximating, never under, and only for a flow that is behind (a
// caught-up one moves past a write it finds nothing in, lg_flows_ffwd)
int lg_task_claimable(lg_graph_txn_t txn, const char *adapter, const lg_claim_sel_t *sel, int64_t now){
	size_t al = strlen(adapter);
	if(!al || al > NAME_MAX_LEN)
		return 0;
	flows_t fs;
	uint32_t aid;
	if(adapter_find(txn, adapter, al, &aid) || !aid || flows_load(txn, aid, &fs))
		return 0;
	int found = open_takeable_any(txn, aid, &fs, sel, now);
	for(size_t i = 0; !found && i < fs.n; i++)
		found = flow_wanted(&fs.v[i], sel) && flow_pending(txn, &fs.v[i]);
	flows_free(&fs);
	return found;
}

static lg_err_t state_by_name(const uint8_t *s, size_t n, unsigned *out){
	return n < 1 || s[0] != JSB_STR ? LG_E_BAD_ARG : state_by_text(s + 1, n - 1, out);
}

void lg_tally_add(lg_tally_t *t, const char *adapter, uint32_t n){
	if(!t)
		return;
	for(size_t i = 0; i < t->n; i++)
		if(!strcmp(t->v[i].adapter, adapter)){
			t->v[i].n += n;
			return;
		}
	if(t->n == LG_TALLY_MAX || strlen(adapter) > NAME_MAX_LEN)
		return;
	snprintf(t->v[t->n].adapter, sizeof t->v[0].adapter, "%s", adapter);
	t->v[t->n++].n = n;
}

// a task timeout in seconds as milliseconds; 0 and null both mean the task never expires
static lg_err_t parse_timeout_ms(const uint8_t *x, size_t xn, uint32_t *ms){
	double d;
	if(x[0] == JSB_NULL){
		*ms = 0;
		return LG_OK;
	}
	lg_err_t r = parse_num(x, xn, &d);
	return r ? r : secs_to_ms(d, ms);
}

lg_err_t lg_task_post(lg_graph_txn_t txn, const char *tid, const void *body, size_t len, int64_t now, char *why, size_t whyn){
	return lg_task_post_tally(txn, tid, NULL, body, len, now, NULL, NULL, why, whyn);
}

// A result's "state": which current states it takes and what each becomes (NSTATES: stays as it is)
typedef struct { unsigned allowed; unsigned to[NSTATES]; } guard_t;

static void guard_one(guard_t *g, unsigned from, unsigned to){
	g->allowed |= 1u << from;
	g->to[from] = to;
}

// a state name: the target taken from an active or idle task; an array: the allowed current states, no change; an object
// {from: to}
static lg_err_t guard_parse(guard_t *g, const uint8_t *v, size_t vn){
	unsigned st;
	*g = (guard_t){ 0 };
	if(v[0] == JSB_STR){
		if(state_by_name(v, vn, &st))
			return LG_E_BAD_ARG;
		guard_one(g, LG_TASK_ACTIVE, st);
		guard_one(g, LG_TASK_IDLE, st);
	}else if(v[0] == JSB_ARR){
		lg_jw_t a = { v + 1, v + vn, NULL };
		const uint8_t *e;
		size_t en;
		while(a.p < a.end && *a.p != JSB_ARR_END){
			if(!lg_jw_value(&a, &e, &en) || state_by_name(e, en, &st))
				return LG_E_BAD_ARG;
			guard_one(g, st, NSTATES);
		}
	}else if(v[0] == JSB_OBJ){
		lg_jw_t o = { v + 1, v + vn, NULL };
		const uint8_t *k, *x;
		size_t kn, xn;
		int m;
		unsigned from;
		while((m = lg_jw_member(&o, &k, &kn, &x, &xn)) > 0){
			if(state_by_text(k, kn, &from) || state_by_name(x, xn, &st))
				return LG_E_BAD_ARG;
			guard_one(g, from, st == from ? NSTATES : st);
		}
		if(m < 0)
			return LG_E_BAD_ARG;
	}else{
		return LG_E_BAD_ARG;
	}
	return g->allowed ? LG_OK : LG_E_BAD_ARG;
}

static void guard_refuse(const guard_t *g, unsigned cur, char *why, size_t whyn){
	if(!why || !whyn)
		return;
	int n = snprintf(why, whyn, "current task state '%s' not in allowed:", STATE_NAME[cur]);
	const char *sep = " ";
	for(unsigned i = 0; i < NSTATES; i++)
		if((g->allowed & (1u << i)) && n > 0 && (size_t)n < whyn){
			n += snprintf(why + n, whyn - (size_t)n, "%s%s", sep, STATE_NAME[i]);
			sep = ", ";
		}
}

// a touch: true is now (*at 0), false or 0 none, else epoch seconds
static lg_err_t parse_touch(const uint8_t *x, size_t xn, int *on, int64_t *at){
	*at = 0;
	if(x[0] == JSB_TRUE || x[0] == JSB_FALSE){
		*on = x[0] == JSB_TRUE;
		return LG_OK;
	}
	double d;
	if(parse_num(x, xn, &d) || d < 0 || d > 1e12)
		return LG_E_BAD_ARG;
	*on = d > 0;
	*at = (int64_t)(d * 1e6);
	return LG_OK;
}

// what a result (or a native finish) does to the task; the graph members of a result are applied by lg_ingest_task first
typedef struct {
	guard_t g;
	const uint8_t *details; /* a jsb value, dn bytes; NULL clears them (with details_set) */
	size_t dn;
	int details_set, touch, timeout_set;
	const char *adapter; // the reporting adapter, whose task it must be (NULL: any)
	int release; // the server takes back a claim it could not deliver: no result, so no audit row
	int graph; // the body has members besides state, details, touch and timeout (graph data, even if it changes nothing)
	int64_t touch_at;
	uint32_t timeout_ms;
	const void *body; // NULL: no graph members
	size_t blen;
} fin_t;

static lg_err_t task_finish_g(lg_graph_txn_t txn, const char *tid, const fin_t *f, int64_t now, lg_tally_t *tally, size_t *skipped, char *why, size_t whyn){
	task_t t;
	lg_err_t r = task_load_for(txn, tid, f->adapter, &t, 0);
	if(r)
		return r;
	if(!(f->g.allowed & (1u << t.h.state))){
		guard_refuse(&f->g, t.h.state, why, whyn);
		task_free(&t);
		return LG_E_BAD_ARG;
	}
	const unsigned from = t.h.state;
	const uint64_t before = lg_graph_txn_next_id(txn);
	r = f->body ? lg_ingest_task(txn, f->body, f->blen, skipped) : LG_OK;
	if(!r && f->details_set)
		r = task_set_details(&t, f->details, f->dn);
	if(!r){
		int was = terminal(t.h.state);
		if(f->g.to[t.h.state] != NSTATES)
			t.h.state = (uint8_t)f->g.to[t.h.state];
		if(f->timeout_set)
			t.h.timeout_ms = f->timeout_ms;
		if(f->touch)
			t.h.updated = f->touch_at ? f->touch_at : now;
		r = task_store(txn, tid, &t);
		// a keepalive (no graph data, no details, the state kept) is no result: like a touch, it writes no audit row
		const int keepalive = !f->graph && !f->details_set && t.h.state == from;
		if(!r && !keepalive && !f->release)
			r = report_put(txn, tid, &t, from, before, lg_graph_txn_end_id(txn), now, f->details_set ? t.details : NULL, f->details_set ? t.dn : 0);
		if(!r && !was && terminal(t.h.state))
			lg_tally_add(tally, t.adapter, 1);
	}
	task_free(&t);
	return r ? r : lg_graph_txn_error(txn);
}

lg_err_t lg_task_post_tally(lg_graph_txn_t txn, const char *tid, const char *adapter, const void *body, size_t len, int64_t now,
                            lg_tally_t *tally, size_t *skipped, char *why, size_t whyn){
	if(why && whyn)
		*why = 0;
	const uint8_t *obj;
	size_t on;
	lg_err_t r = top_object(body, len, &obj, &on);
	if(r)
		return r;
	fin_t f = { .touch = 1, .body = body, .blen = len, .adapter = adapter };
	guard_one(&f.g, LG_TASK_ACTIVE, LG_TASK_DONE);
	guard_one(&f.g, LG_TASK_IDLE, LG_TASK_DONE);
	lg_jw_t w = { obj + 1, obj + on, NULL };
	const uint8_t *key, *v;
	size_t kn, vn;
	int m;
	while(!r && (m = lg_jw_member(&w, &key, &kn, &v, &vn)) > 0){
		if(KEY_IS(key, kn, "state")){
			r = guard_parse(&f.g, v, vn);
		}else if(KEY_IS(key, kn, "details")){ // any JSON value; null clears them
			f.details_set = 1;
			f.details = v[0] == JSB_NULL ? NULL : v;
			f.dn = vn;
			if(vn > LG_TASK_DETAILS_MAX){
				if(why && whyn)
					snprintf(why, whyn, "details are at most %d bytes: trim a long trace to its head and tail", LG_TASK_DETAILS_MAX);
				return LG_E_BAD_ARG;
			}
		}else if(KEY_IS(key, kn, "touch")){
			r = parse_touch(v, vn, &f.touch, &f.touch_at);
		}else if(KEY_IS(key, kn, "timeout")){
			f.timeout_set = 1;
			r = parse_timeout_ms(v, vn, &f.timeout_ms);
		}else{
			f.graph = 1;
		}
	}
	if(r || m < 0)
		return LG_E_BAD_ARG;
	return task_finish_g(txn, tid, &f, now, tally, skipped, why, whyn);
}

lg_err_t lg_task_touch(lg_graph_txn_t txn, const char *tid, const lg_task_ctx_t *ctx, const void *body, size_t len, int64_t now,
                       lg_jbuf_t *out, char *why, size_t whyn){
	if(why && whyn)
		*why = 0;
	int timeout_set = 0;
	uint32_t timeout_ms = 0;
	if(len){
		const uint8_t *obj, *key, *v;
		size_t on, kn, vn;
		if(top_object(body, len, &obj, &on))
			return LG_E_BAD_ARG;
		lg_jw_t w = { obj + 1, obj + on, NULL };
		int m;
		while((m = lg_jw_member(&w, &key, &kn, &v, &vn)) > 0){
			if(!KEY_IS(key, kn, "timeout") || timeout_set || parse_timeout_ms(v, vn, &timeout_ms)){
				if(why && whyn)
					snprintf(why, whyn, "a touch takes only \"timeout\" (seconds, or null)");
				return LG_E_BAD_ARG;
			}
			timeout_set = 1;
		}
		if(m < 0)
			return LG_E_BAD_ARG;
	}
	task_t t;
	lg_err_t r = task_load_for(txn, tid, ctx ? ctx->adapter : NULL, &t, 0);
	if(r)
		return r;
	if(t.h.state != LG_TASK_ACTIVE){
		guard_t g = { 0 };
		guard_one(&g, LG_TASK_ACTIVE, NSTATES);
		guard_refuse(&g, t.h.state, why, whyn);
		task_free(&t);
		return LG_E_BAD_ARG;
	}
	if(timeout_set)
		t.h.timeout_ms = timeout_ms;
	t.h.updated = now;
	r = task_store(txn, tid, &t);
	if(!r){
		task_head(out, tid, ctx, &t);
		r = out->err ? LG_E_NOMEM : lg_graph_txn_error(txn);
	}
	task_free(&t);
	return r;
}

lg_err_t lg_task_finish(lg_graph_txn_t txn, const char *tid, lg_task_state_t to, const char *details, int64_t now, lg_tally_t *tally){
	if((unsigned)to >= NSTATES)
		return LG_E_BAD_ARG;
	fin_t f = { .touch = 1 };
	guard_one(&f.g, LG_TASK_ACTIVE, (unsigned)to);
	guard_one(&f.g, LG_TASK_IDLE, (unsigned)to);
	lg_jbuf_t b = { 0 };
	if(details){ // as a JSON string
		lg_w_str(&b, details, strlen(details));
		if(b.err){
			free(b.p);
			return LG_E_NOMEM;
		}
		f.details_set = 1;
		f.details = b.p;
		f.dn = b.n;
	}
	lg_err_t r = task_finish_g(txn, tid, &f, now, tally, NULL, NULL, 0);
	free(b.p);
	return r;
}

lg_err_t lg_task_release(lg_graph_txn_t txn, const char *tid, int64_t now, lg_tally_t *tally){
	fin_t f = { .touch = 1, .release = 1 };
	guard_one(&f.g, LG_TASK_ACTIVE, LG_TASK_RETRY);
	return task_finish_g(txn, tid, &f, now, tally, NULL, NULL, 0);
}

lg_err_t lg_task_delete(lg_graph_txn_t txn, const char *tid){
	lg_err_t r;
	task_t t;
	if(!(r = task_load(txn, tid, &t, 0))){
		task_remove(txn, tid, &t);
		task_free(&t);
	}
	return r ? r : lg_graph_txn_error(txn);
}

lg_err_t lg_task_update(lg_graph_txn_t txn, const void *body, size_t len, int64_t now, size_t *count){
	return lg_task_update_tally(txn, body, len, 0, now, count, NULL, NULL, NULL, NULL);
}

static void str_list_free(char **l){
	for(char **p = l; p && *p; p++)
		free(*p);
	free(l);
}

// a string or an array of strings -> NULL-terminated heap list
static lg_err_t str_list(const uint8_t *v, size_t vn, char ***out){
	size_t cnt = 0;
	if(v[0] == JSB_STR){
		cnt = 1;
	}else if(v[0] == JSB_ARR){
		lg_jw_t c = { v + 1, v + vn, NULL };
		const uint8_t *e;
		size_t en;
		while(c.p < c.end && *c.p != JSB_ARR_END){
			if(!lg_jw_value(&c, &e, &en))
				return LG_E_BAD_ARG;
			cnt++;
		}
	}else{
		return LG_E_BAD_ARG;
	}
	char **l = calloc(cnt + 1, sizeof *l);
	if(!l)
		return LG_E_NOMEM;
	lg_jw_t c = { v + 1, v + vn, NULL };
	for(size_t i = 0; i < cnt; i++){
		const uint8_t *e = v;
		size_t en = vn;
		if(v[0] == JSB_ARR && !lg_jw_value(&c, &e, &en)){
			str_list_free(l);
			return LG_E_BAD_ARG;
		}
		if(e[0] != JSB_STR || memchr(e + 1, 0, en - 1)){
			str_list_free(l);
			return LG_E_BAD_ARG;
		}
		if(!(l[i] = strndup((const char *)e + 1, en - 1))){
			str_list_free(l);
			return LG_E_NOMEM;
		}
	}
	*out = l;
	return LG_OK;
}

// what an update does to each selected task
typedef struct {
	int state_set;
	unsigned to; /* NSTATES: delete */
	int touch_set, touch, timeout_set, details_set, retry_set, retry_inc;
	int64_t touch_at;
	uint32_t timeout_ms, retry;
	const uint8_t *details; /* a jsb value in the request, dn bytes; NULL clears them (with details_set) */
	size_t dn;
} upd_t;

static lg_err_t upd_parse(lg_t *lg, const uint8_t *v, size_t vn, upd_t *u){
	if(v[0] != JSB_OBJ)
		return LG_E_BAD_ARG;
	lg_jw_t w = { v + 1, v + vn, NULL };
	const uint8_t *k, *x;
	size_t kn, xn;
	int m;
	lg_err_t r = LG_OK;
	while(!r && (m = lg_jw_member(&w, &k, &kn, &x, &xn)) > 0){
		uint64_t n;
		if(KEY_IS(k, kn, "state")){
			u->state_set = 1;
			if(x[0] == JSB_STR && ((xn == 7 && !memcmp(x + 1, "delete", 6)) || (xn == 8 && !memcmp(x + 1, "deleted", 7)))){
				lg_set_error(lg, LG_E_BAD_ARG, "a bulk update does not delete: deleting tasks is the operator's DELETE /lg/manage/job/{job}/tasks");
				return LG_E_BAD_ARG;
			}
			r = state_by_name(x, xn, &u->to);
		}else if(KEY_IS(k, kn, "touch")){
			u->touch_set = 1;
			r = parse_touch(x, xn, &u->touch, &u->touch_at);
		}else if(KEY_IS(k, kn, "timeout")){
			u->timeout_set = 1;
			r = parse_timeout_ms(x, xn, &u->timeout_ms);
		}else if(KEY_IS(k, kn, "details")){ // any JSON value; null clears them
			u->details_set = 1;
			u->details = x[0] == JSB_NULL ? NULL : x;
			u->dn = xn;
			if(xn > LG_TASK_DETAILS_MAX){
				lg_set_error(lg, LG_E_BAD_ARG, "details are at most %d bytes", LG_TASK_DETAILS_MAX);
				return LG_E_BAD_ARG;
			}
		}else if(KEY_IS(k, kn, "retry")){
			u->retry_set = 1;
			if(x[0] == JSB_TRUE || x[0] == JSB_FALSE){
				u->retry_inc = x[0] == JSB_TRUE;
				u->retry_set = u->retry_inc;
			}else if(!(r = num_u64(x, xn, &n, UINT32_MAX))){
				u->retry = (uint32_t)n;
			}
		}else{
			r = LG_E_BAD_ARG;
		}
	}
	return r || m < 0 ? (r ? r : LG_E_BAD_ARG) : LG_OK;
}

int lg_task_update_wanted(const void *body, size_t len){
	const uint8_t *obj;
	size_t on;
	if(top_object(body, len, &obj, &on))
		return 0;
	lg_jw_t w = { obj + 1, obj + on, NULL };
	const uint8_t *key, *v;
	size_t kn, vn;
	int m;
	while((m = lg_jw_member(&w, &key, &kn, &v, &vn)) > 0)
		if(KEY_IS(key, kn, "update"))
			return 1;
	return 0;
}

// The tasks a bulk operation takes: at most `limit` (0: LG_TASK_LIST_LIMIT) that `sel` matches, in ID order after `after`; each is
// listed to out (when not NULL) as it was, then updated by u, or deleted with `del`, or left alone with neither. *more: another
// match follows; last: the ID of the last one taken. The IDs are gathered first: the table must not change under its iterator.
static lg_err_t bulk(lg_graph_txn_t txn, const lg_task_sel_t *sel, const char *after, size_t limit, int chains, const upd_t *u, int del,
                     int64_t now, lg_tally_t *tally, lg_jbuf_t *out, size_t *count, int *more, char *last){
	*count = 0;
	if(more)
		*more = 0;
	if(last)
		*last = 0;
	if(!limit)
		limit = LG_TASK_LIST_LIMIT;
	char (*sids)[LG_TASK_ID_LEN + 1] = NULL;
	size_t n = 0, cap = 0;
	tbl_iter_t it;
	uint8_t ak[TASK_KEY_LEN];
	int skip;
	const int recs = sel_recs(sel, chains);
	lg_err_t r = tasks_open(txn, &it, after, ak, &skip);
	int it_open = !r;
	void *kk, *data;
	size_t kkn, dn;
	while(it_open && !r && tbl_iter_next(&it, &kk, &kkn, &data, &dn)){
		char tid[LG_TASK_ID_LEN + 1];
		if(!task_tid(kk, kkn, ak, skip, tid))
			continue;
		task_t t;
		if((r = task_decode(txn, &t, kk, kkn, data, dn, recs)))
			break; // a damaged task is not skipped: the caller would count an update that never reached it
		int hit = sel_match(sel, tid, &t);
		task_free(&t);
		if(!hit)
			continue;
		if(n == limit){
			if(more)
				*more = 1;
			break;
		}
		void *x = lg_grow(sids, &cap, n + 1, sizeof *sids, 16);
		if(!x){
			r = LG_E_NOMEM;
			break;
		}
		sids = x;
		memcpy(sids[n++], tid, sizeof tid);
	}
	if(it_open)
		tbl_iter_close(&it);
	for(size_t i = 0; !r && i < n; i++){
		task_t t;
		if((r = task_load(txn, sids[i], &t, recs)))
			break;
		if(out && (r = list_item(txn, sids[i], &t, sel, chains, out))){
			task_free(&t);
			break;
		}
		if(del){
			task_free(&t);
			r = lg_task_delete(txn, sids[i]);
			continue;
		}
		if(!u){
			task_free(&t);
			continue;
		}
		int was = terminal(t.h.state);
		if(u->state_set)
			t.h.state = (uint8_t)u->to;
		if(u->retry_set)
			t.h.retries = u->retry_inc ? (t.h.retries < UINT32_MAX ? t.h.retries + 1 : t.h.retries) : u->retry;
		if(u->timeout_set)
			t.h.timeout_ms = u->timeout_ms;
		if(u->touch)
			t.h.updated = u->touch_at ? u->touch_at : now;
		if(u->details_set)
			r = task_set_details(&t, u->details, u->dn);
		if(!r)
			r = task_store(txn, sids[i], &t);
		if(!r && !was && terminal(t.h.state))
			lg_tally_add(tally, t.adapter, 1);
		task_free(&t);
	}
	if(!r && n && last)
		memcpy(last, sids[n - 1], LG_TASK_ID_LEN + 1);
	free(sids);
	*count = n;
	if(!r)
		r = lg_graph_txn_error(txn);
	return r ? r : out && out->err ? LG_E_NOMEM : LG_OK;
}

// voids the adapter's waiting (retry and idle) tasks of `query`: a flow abandoned with drain false; its active tasks finish
lg_err_t tasks_void_flow(lg_graph_txn_t txn, const char *adapter, const char *query){
	const char *ad[] = { adapter, NULL }, *q[] = { query, NULL };
	lg_task_sel_t sel = { .state_mask = 1u << LG_TASK_RETRY | 1u << LG_TASK_IDLE, .adapters = ad, .queries = q };
	upd_t u = { .state_set = 1, .to = LG_TASK_VOID };
	size_t n;
	int more = 0;
	lg_err_t r;
	do // a voided task no longer matches, so each page starts over
		r = bulk(txn, &sel, NULL, 0, LG_TASK_DATA_OFF, &u, 0, 0, NULL, NULL, &n, &more, NULL);
	while(!r && more);
	return r;
}

lg_err_t lg_task_delete_many(lg_graph_txn_t txn, const lg_task_sel_t *sel, const char *after, size_t limit, int data, lg_jbuf_t *out,
                             size_t *count, int *more, char *last){
	return bulk(txn, sel, after, limit, data, NULL, 1, 0, NULL, out, count, more, last);
}

lg_err_t lg_task_update_tally(lg_graph_txn_t txn, const void *body, size_t len, int user, int64_t now, size_t *count, lg_tally_t *tally,
                              lg_jbuf_t *out, int *more, char *last){
	*count = 0;
	const uint8_t *obj;
	size_t on;
	lg_err_t r = top_object(body, len, &obj, &on);
	if(r)
		return r;
	lg_task_sel_t sel = { 0 };
	upd_t u = { 0 };
	char **adapters = NULL, **queries = NULL, **tasks = NULL, *after = NULL;
	uint64_t *ids = NULL, limit = 0;
	int have_update = 0, chains = LG_TASK_DATA_AUTO;
	lg_jw_t w = { obj + 1, obj + on, NULL };
	const uint8_t *key, *v;
	size_t kn, vn;
	int m;
	while(!r && (m = lg_jw_member(&w, &key, &kn, &v, &vn)) > 0){
		if(KEY_IS(key, kn, "state")){
			sel.state_mask = 0;
			unsigned st;
			if(v[0] == JSB_STR){
				if(!(r = state_by_name(v, vn, &st)))
					sel.state_mask = 1u << st;
			}else if(v[0] == JSB_ARR){
				lg_jw_t a = { v + 1, v + vn, NULL };
				const uint8_t *e;
				size_t en;
				while(!r && a.p < a.end && *a.p != JSB_ARR_END && lg_jw_value(&a, &e, &en))
					if(!(r = state_by_name(e, en, &st)))
						sel.state_mask |= 1u << st;
				if(!r && !sel.state_mask)
					r = LG_E_BAD_ARG;
			}else
				r = LG_E_BAD_ARG;
		}else if(KEY_IS(key, kn, "adapter")){
			str_list_free(adapters);
			adapters = NULL;
			r = str_list(v, vn, &adapters);
		}else if(KEY_IS(key, kn, "query")){
			str_list_free(queries);
			queries = NULL;
			r = str_list(v, vn, &queries);
		}else if(KEY_IS(key, kn, "task")){
			str_list_free(tasks);
			tasks = NULL;
			r = str_list(v, vn, &tasks);
		}else if(KEY_IS(key, kn, "id")){
			free(ids);
			ids = NULL;
			r = id_list(v, vn, &ids, &sel.nids);
		}else if(KEY_IS(key, kn, "data")){
			if(v[0] != JSB_TRUE && v[0] != JSB_FALSE)
				r = LG_E_BAD_ARG;
			else
				chains = v[0] == JSB_TRUE ? LG_TASK_DATA_ON : LG_TASK_DATA_OFF;
		}else if(KEY_IS(key, kn, "limit")){
			r = num_u64(v, vn, &limit, UINT32_MAX);
		}else if(KEY_IS(key, kn, "cursor")){
			r = str_copy(v, vn, &after);
		}else if(KEY_IS(key, kn, "update")){
			have_update = 1;
			r = upd_parse(lg_graph_lg(lg_graph_txn_graph(txn)), v, vn, &u);
		}else{
			r = LG_E_BAD_ARG;
		}
	}
	if(!r && (m < 0 || (have_update && !(u.state_set || u.touch_set || u.timeout_set || u.details_set || u.retry_set))))
		r = LG_E_BAD_ARG;
	if(!r && user && have_update && (!u.state_set || u.touch_set || u.timeout_set || u.details_set || u.retry_set ||
	                                 (u.to != LG_TASK_RETRY && u.to != LG_TASK_VOID))){
		lg_set_error(lg_graph_lg(lg_graph_txn_graph(txn)), LG_E_BAD_ARG,
			"a user's bulk update is {\"state\": \"retry\"} or {\"state\": \"void\"}; the rest is POST /lg/manage/job/{id}/tasks");
		r = LG_E_BAD_ARG;
	}
	int none = 0;
	if(user && have_update){ // an active task is an adapter's: a user's update leaves it alone
		sel.state_mask = (sel.state_mask ? sel.state_mask : ~0u) & ~(1u << LG_TASK_ACTIVE);
		none = !sel.state_mask; // it asked for active tasks alone (an empty mask would select every state)
	}
	sel.adapters = (const char *const *)adapters;
	sel.queries = (const char *const *)queries;
	sel.tasks = (const char *const *)tasks;
	sel.ids = ids;
	if(!r && none){
		if(more)
			*more = 0;
		if(last)
			*last = 0;
	}else if(!r)
		r = bulk(txn, &sel, after, (size_t)limit, chains, have_update ? &u : NULL, 0, now, tally, out, count, more, last);
	str_list_free(adapters);
	str_list_free(queries);
	str_list_free(tasks);
	free(ids);
	free(after);
	return r;
}
