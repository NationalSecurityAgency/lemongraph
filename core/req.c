#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>

#include "delta.h"
#include "dump.h"
#include "flow_int.h"
#include "graph_sys.h"
#include "change.h"
#include "clone.h"
#include "export.h"
#include "index.h"
#include "import.h"
#include "ingest.h"
#include "jwalk.h"
#include "keys.h"
#include "lg_ctx_int.h"
#include "lg_error_int.h"
#include "lgql_int.h"
#include "lgutil.h"
#include "prov.h"
#include "regex.h"
#include "req.h"
#include "static_assert.h"
#include "store_int.h"
#include "usage.h"
#include "value.h"

// a long answer produced a chunk at a time by next (as lg_dump_next: *more is 1 when it appended something, 0 at the end)
typedef struct {
	void *src;
	lg_err_t (*next)(void *src, lg_jbuf_t *out, int *more);
	void (*close)(void *src);
	int dead; // a read failed; the rest of the answer is lost
} stream_t;

struct lg_req {
	lg_t *lg;
	lg_err_t status;
	uint8_t *out;
	size_t n, pos;
	char job[LG_JOB_ID_MAX + 1]; /* create, clone, restore: the new job; claim: the claimed task's job; else "" */
	char task[LG_TASK_ID_LEN + 1]; /* claim: the claimed task; else "" */
	char location[LG_TASK_PATH_MAX]; /* path of that job, or of the claimed task; else "" */
	int more;
	int idle; /* delta: no txns in the answer; claim: no task */
	int priority; /* claim: the claimed job's priority; -1 otherwise */
	size_t total;
	uint64_t spos;
	int64_t until; /* a single-job query: when its answer must be written by (lg_mono; 0: no bound) */
	char *cursor;
	int inner_missing; /* a task/adapter read that came back NOT_FOUND from inside an opened job */
	stream_t stream; /* dump, export, a single-job query: feeds lg_req_read */
};

static const uint8_t EMPTY_BODY[] = { JSB_OBJ, JSB_OBJ_END, JSB_DOC_END };

// answers are blocks from the context's allocator
static lg_err_t answer_bytes(lg_req_t *req, const void *p, size_t n){
	uint8_t *q = lg_mem_alloc(req->lg, n ? n : 1);
	if(!q)
		return LG_E_NOMEM;
	if(n)
		memcpy(q, p, n);
	req->out = q;
	req->n = n;
	return LG_OK;
}

// builders work in jbuf (libc) and hand the result over here; p is released
static lg_err_t adopt(lg_req_t *req, uint8_t *p, size_t n){
	lg_err_t r = answer_bytes(req, p, n);
	free(p);
	return r;
}

// b holds one complete value: it gets its document end and becomes the answer; b is released either way
static lg_err_t seal(lg_req_t *req, lg_jbuf_t *b){
	lg_jbuf_byte(b, JSB_DOC_END);
	if(b->err){
		lg_jbuf_free(b);
		return LG_E_NOMEM;
	}
	uint8_t *p = b->p;
	size_t n = b->n;
	*b = (lg_jbuf_t){ 0 };
	return adopt(req, p, n);
}

// the first element of an answer that is a paged array: a number the list stands at (key, "" for none: `pos` of a query,
// `total` of a job summary) and the page cursor (more, after) when there is one
static void page_head(lg_jbuf_t *out, const char *key, uint64_t v, int more, const char *after){
	lg_jbuf_byte(out, JSB_OBJ);
	if(*key){
		lg_w_key(out, key);
		lg_w_u64(out, v);
	}
	if(more){
		lg_w_key(out, "more");
		lg_w_bool(out, 1);
	}
	if(after){
		lg_w_key(out, "cursor");
		lg_w_cstr(out, after);
	}
	lg_jbuf_byte(out, JSB_OBJ_END);
}

// an answer that is a paged array: [page_head, items...]; more and the cursor (when more) go to lg_req_more and
// lg_req_cursor too. items is released.
static lg_err_t paged_answer(lg_req_t *req, const char *key, uint64_t v, lg_jbuf_t *items, int more, const char *cursor){
	lg_jbuf_t b = { 0 };
	lg_err_t r = items->err ? LG_E_NOMEM : LG_OK;
	req->more = more;
	if(!r && more && cursor && !(req->cursor = strdup(cursor)))
		r = LG_E_NOMEM;
	if(!r){
		lg_jbuf_byte(&b, JSB_ARR);
		page_head(&b, key, v, more, more ? cursor : NULL);
		lg_jbuf_add(&b, items->p, items->n);
		lg_jbuf_byte(&b, JSB_ARR_END);
	}
	lg_jbuf_free(items);
	return r ? r : seal(req, &b);
}

static lg_err_t answer_empty(lg_req_t *req){
	return answer_bytes(req, EMPTY_BODY, sizeof EMPTY_BODY);
}

// the answer to a write of records: {"pos": n} (the position the job stands at after it, 0 for none: {}) and, when some named a
// deleted node or edge by $ID and were dropped, "skipped": n
static lg_err_t answer_written(lg_req_t *req, uint64_t pos, size_t skipped){
	if(!pos && !skipped)
		return answer_empty(req);
	lg_jbuf_t b = { 0 };
	lg_jbuf_byte(&b, JSB_OBJ);
	if(pos){
		lg_w_key(&b, "pos");
		lg_w_u64(&b, pos);
	}
	if(skipped){
		lg_w_key(&b, "skipped");
		lg_w_u64(&b, skipped);
	}
	lg_jbuf_byte(&b, JSB_OBJ_END);
	return seal(req, &b);
}

static lg_err_t answer_id(lg_req_t *req, const char *id){
	snprintf(req->job, sizeof req->job, "%s", id);
	snprintf(req->location, sizeof req->location, LG_JOB_PATH_FMT, id);
	lg_jbuf_t b = { 0 };
	lg_jbuf_byte(&b, JSB_OBJ);
	lg_w_key(&b, "job");
	lg_w_cstr(&b, id);
	lg_jbuf_byte(&b, JSB_OBJ_END);
	return seal(req, &b);
}

static lg_err_t dump_next(void *d, lg_jbuf_t *out, int *more){ return lg_dump_next(d, out, more); }
static void dump_close(void *d){ lg_dump_free(d); }
static lg_err_t export_next(void *x, lg_jbuf_t *out, int *more){ return lg_export_next(x, out, more); }
static void export_close(void *x){ lg_export_free(x); }

// takes over src: the first chunk is the answer now, so a failure before any output is a clean error, and the rest is
// pulled by lg_req_read. On failure src is closed
static lg_err_t stream_start(lg_req_t *req, void *src, lg_err_t (*next)(void *, lg_jbuf_t *, int *), void (*close)(void *)){
	lg_jbuf_t b = { 0 };
	int more;
	lg_err_t r = next(src, &b, &more);
	if(r)
		free(b.p);
	else
		r = adopt(req, b.p, b.n);
	if(r){
		close(src);
		return r;
	}
	req->stream = (stream_t){ src, next, close, 0 };
	return LG_OK;
}

// the next chunk replaces the answer: 1, 0 at the end, -1 once a read has failed
static int stream_take(lg_req_t *req){
	stream_t *s = &req->stream;
	lg_jbuf_t b = { 0 };
	int more = 0;
	if(s->dead)
		return -1;
	lg_err_t r = s->next(s->src, &b, &more);
	if(r || !more){
		free(b.p);
		s->dead = r != LG_OK;
		return r ? -1 : 0;
	}
	lg_mem_free(req->out);
	req->out = NULL;
	req->n = req->pos = 0;
	if(adopt(req, b.p, b.n)){
		s->dead = 1;
		return -1;
	}
	return 1;
}

static slice_t body_of(const void *jsb, size_t len){
	return len ? (slice_t){ jsb, len } : (slice_t){ EMPTY_BODY, sizeof EMPTY_BODY };
}

// ---- post / create ----

/* who a settings write says made it, under which roles, and why (the change row of each txn it logs; change.h): the scoped
 * user, else the actor given (an unscoped caller names who it writes for); the roles the request named that the user holds
 * when the write begins (who_set). The txn borrows w until commit, and w.roles points into the struct: it stays put. */
typedef struct {
	lg_change_who_t w;
	const lg_creds_t *creds;
	const char *roles[LG_CHANGE_ROLES_MAX];
	size_t rlens[LG_CHANGE_ROLES_MAX];
} who_t;

STATIC_ASSERT(LG_USER_MAX == LG_CHANGE_ACTOR_MAX, "any user can be an actor, and an actor is a user's name or stands in for one");

// refuses a user, role, actor or reason that is not text a change row may hold (lg_req, before any op runs)
static lg_err_t who_check(lg_t *lg, const lg_args_t *a){
	if(a->creds && a->creds->user && !lg_text_valid(a->creds->user, a->creds->ulen, LG_USER_MAX))
		return lg_err_note(lg, LG_E_BAD_ARG, "user: 1 to 1024 bytes of text without control characters");
	if(a->creds && a->creds->nroles > LG_CHANGE_ROLES_MAX)
		return lg_err_note(lg, LG_E_BAD_ARG, "role: at most 64 of them");
	for(size_t i = 0; a->creds && i < a->creds->nroles; i++)
		if(!lg_text_valid(a->creds->roles[i], a->creds->rlens[i], LG_ROLE_MAX))
			return lg_err_note(lg, LG_E_BAD_ARG, "role: 1 to 1024 bytes of text without control characters");
	if(a->actor && !lg_text_valid(a->actor, strlen(a->actor), LG_CHANGE_ACTOR_MAX))
		return lg_err_note(lg, LG_E_BAD_ARG, "actor: 1 to 1024 bytes of text without control characters");
	if(a->reason && !lg_text_valid(a->reason, strlen(a->reason), LG_CHANGE_REASON_MAX))
		return lg_err_note(lg, LG_E_BAD_ARG, "reason: 1 to 256 bytes of text without control characters");
	return LG_OK;
}

static void who_of(const lg_args_t *a, who_t *w){
	*w = (who_t){ 0 };
	if(a->creds && a->creds->user){ // checked by who_check
		w->w.actor = a->creds->user;
		w->w.an = a->creds->ulen;
		w->creds = a->creds;
	}else if(a->actor){
		w->w.actor = a->actor;
		w->w.an = strlen(a->actor);
	}
	if(a->reason){
		w->w.reason = a->reason;
		w->w.rn = strlen(a->reason);
	}
}

// w.roles: the roles the creds named that the user holds (once each, in the order named). A job with no such role leaves
// none, as a new job does before its roles are written; a read failure is the error.
static lg_err_t who_roles(lg_graph_txn_t txn, who_t *w){
	const lg_creds_t *c = w->creds;
	unsigned char held[LG_CHANGE_ROLES_MAX];
	w->w.nroles = 0;
	if(!c || !c->nroles)
		return LG_OK;
	lg_err_t r = lg_graph_access(txn, c->user, c->ulen, c->roles, c->rlens, c->nroles, held);
	if(r && r != LG_E_FORBIDDEN)
		return r;
	for(size_t i = 0; i < c->nroles; i++){
		if(!held[i])
			continue;
		size_t k = 0;
		while(k < w->w.nroles && !(w->rlens[k] == c->rlens[i] && !memcmp(w->roles[k], c->roles[i], c->rlens[i])))
			k++;
		if(k == w->w.nroles){
			w->roles[k] = c->roles[i];
			w->rlens[k] = c->rlens[i];
			w->w.nroles++;
		}
	}
	w->w.roles = w->roles;
	w->w.rlens = w->rlens;
	return LG_OK;
}

// who_roles against another job than the one written (a clone's source), opened with the creds; nothing without roles
static lg_err_t who_roles_of_job(lg_t *lg, const char *id, const lg_graph_opts_t *opts, who_t *w){
	if(!w->creds || !w->creds->nroles)
		return LG_OK;
	lg_graph_t g;
	lg_graph_txn_t txn;
	lg_err_t r = lg_job_open(lg, id, LG_RDONLY, opts, w->creds, &g);
	if(r)
		return r;
	if(!(r = lg_graph_txn_begin(g, NULL, LG_RDONLY, &txn))){
		r = who_roles(txn, w);
		lg_graph_txn_abort(txn);
	}
	lg_graph_close(g);
	return r;
}

static lg_err_t who_set(lg_graph_txn_t txn, who_t *w){
	lg_err_t r = who_roles(txn, w);
	if(!r)
		lg_graph_txn_set_who(txn, &w->w);
	return r;
}

typedef struct { slice_t body; who_t who; } create_t;

// the create body's optional "keys" member in compact form, appended to out (nothing for none). A body that is not
// well formed is left for lg_ingest to refuse. BAD_ARG (detail on lg) for a schema that is invalid or not runnable
static lg_err_t body_keys(lg_t *lg, slice_t body, lg_jbuf_t *out){
	const uint8_t *obj, *v;
	size_t on, vn;
	if(!lg_jw_object(body.p, body.n, &obj, &on) || !lg_jw_find(obj, "keys", 4, &v, &vn))
		return LG_OK;
	char why[160];
	lg_err_t r = lg_keys_parse(v, vn, out, why, sizeof why);
	if(r == LG_E_BAD_ARG)
		lg_set_error(lg, LG_E_BAD_ARG, "keys: %s", why);
	return r;
}

// the job flags a create body asks for: config.audit false is LG_JOB_NO_AUDIT (any other value is left to the creating
// post, which checks it)
static unsigned body_job_flags(slice_t body){
	const uint8_t *obj, *cfg, *v;
	size_t on, cn, vn;
	if(!lg_jw_object(body.p, body.n, &obj, &on) || !lg_jw_find(obj, "config", 6, &cfg, &cn) || cfg[0] != JSB_OBJ ||
	   !lg_jw_find(cfg, "audit", 5, &v, &vn))
		return 0;
	return v[0] == JSB_FALSE ? LG_JOB_NO_AUDIT : 0;
}

static lg_err_t init_create(lg_graph_txn_t txn, lg_tally_t *tally, void *ud){
	(void)tally;
	create_t *cr = ud;
	const slice_t *body = &cr->body;
	lg_err_t r = who_set(txn, &cr->who);
	return r ? r : lg_ingest(txn, body->p, body->n, 1, NULL);
}

static lg_store_t store_of(lg_t *lg, const lg_args_t *a){
	return (lg_store_t){ lg, a->opts, a->creds, a->sync };
}

// fn(txn, ud) in a read handle on the job; info (may be NULL) gets the job's times, size and counts
static lg_err_t read_job_of(const lg_store_t *st, const char *id, lg_store_info_t *info, lg_err_t (*fn)(lg_graph_txn_t, void *), void *ud){
	lg_store_txn_t *tx;
	lg_err_t r = lg_store_begin(st, id, LG_STORE_READ, &tx);
	if(r)
		return r;
	if(info)
		*info = *lg_store_info(tx);
	r = fn ? fn(lg_store_graph(tx), ud) : LG_OK;
	return r ? lg_store_abort(tx, r) : lg_store_commit(tx);
}

static lg_err_t read_job(lg_t *lg, const lg_args_t *a, lg_store_info_t *info, lg_err_t (*fn)(lg_graph_txn_t, void *), void *ud){
	lg_store_t st = store_of(lg, a);
	return read_job_of(&st, a->id, info, fn, ud);
}

static void filter_of(const lg_args_t *a, lg_store_filter_t *f){
	f->enabled = a->enabled;
	f->when_mask = a->when_mask;
	memcpy(f->when, a->when, sizeof f->when);
}

typedef enum { POST_FULL, POST_DATA, POST_META, POST_CONFIG, POST_ADAPTERS, POST_ADAPTER } post_kind_t;
typedef struct { slice_t body; post_kind_t kind; const char *adapter; size_t skipped; uint64_t if_pos, pos; who_t who; } post_t;

static lg_err_t do_post(lg_graph_txn_t txn, lg_tally_t *tally, void *ud){
	(void)tally;
	post_t *p = ud;
	// a compare-and-swap: the write txn is the only writer, so the position cannot move between this check and the commit
	const lg_txnid_t pos = lg_graph_txn_next_id(txn);
	if(p->if_pos && pos != p->if_pos){
		lg_set_error(lg_graph_lg(lg_graph_txn_graph(txn)), LG_E_CONFLICT, "job moved: position is %" PRIu64 ", expected %" PRIu64, (uint64_t)pos, p->if_pos);
		return LG_E_CONFLICT;
	}
	lg_err_t r = who_set(txn, &p->who);
	if(r)
		return r;
	switch(p->kind){
	case POST_DATA: r = lg_ingest_data(txn, p->body.p, p->body.n, &p->skipped); break;
	case POST_META: r = lg_job_meta_merge(txn, p->body.p, p->body.n); break;
	case POST_CONFIG: r = lg_job_config_merge(txn, p->body.p, p->body.n); break;
	case POST_ADAPTERS: r = lg_job_adapters_merge(txn, NULL, p->body.p, p->body.n); break;
	case POST_ADAPTER: r = lg_job_adapters_merge(txn, p->adapter, p->body.p, p->body.n); break;
	default: r = lg_ingest(txn, p->body.p, p->body.n, 0, &p->skipped); break;
	}
	p->pos = lg_graph_txn_end_id(txn);
	return r;
}

// ---- bulk delete ----

// the job IDs an iterator yields, as an array appended to out; *count gets how many
static lg_err_t emit_ids(lg_store_iter_t *it, lg_jbuf_t *out, size_t *count){
	const char *id;
	*count = 0;
	lg_jbuf_byte(out, JSB_ARR);
	while((id = lg_store_next_id(it))){
		(*count)++;
		lg_w_cstr(out, id);
	}
	lg_jbuf_byte(out, JSB_ARR_END);
	return lg_store_iter_error(it) ? lg_store_iter_error(it) : out->err ? LG_E_NOMEM : LG_OK;
}

static lg_err_t do_bulk_delete(lg_t *lg, const lg_args_t *a, lg_req_t *req){
	if(!a->when_mask)
		return lg_err_note(lg, LG_E_BAD_ARG, "bulk delete needs a created/modified filter");
	lg_store_t st = store_of(lg, a);
	lg_store_filter_t f;
	filter_of(a, &f);
	lg_jbuf_t j = { 0 };
	size_t gone;
	lg_store_iter_t *it;
	lg_err_t r = lg_store_delete_where(&st, &f, a->limit, a->dry_run, &it);
	if(!r){
		lg_jbuf_byte(&j, JSB_OBJ);
		lg_w_key(&j, "deleted");
		r = emit_ids(it, &j, &gone); // the walk deletes as it goes
		if(!r){
			lg_w_key(&j, "count");
			lg_w_u64(&j, gone);
			lg_w_key(&j, "more");
			lg_w_bool(&j, lg_store_delete_more(it));
			lg_jbuf_byte(&j, JSB_OBJ_END);
			r = seal(req, &j);
		}
		lg_store_iter_close(it);
	}
	if(r && r != LG_E_NOMEM)
		lg_err_note(lg, r, "bulk delete");
	lg_jbuf_free(&j);
	return r;
}

// ---- waiting ----

lg_err_t lg_req_wait(lg_t *lg, lg_op_t op, const lg_args_t *a, lg_wait_t **out){
	lg_store_t st = store_of(lg, a);
	*out = NULL;
	if(op == LG_OP_JOB_DELTA)
		return a->id ? lg_wait_delta(&st, a->id, a->pos, out) : LG_E_BAD_ARG;
	if(op == LG_OP_ADAPTER_CLAIM){
		lg_store_claim_t sc = { a->adapter, a->claim_queries, a->claim_ignore, a->claim_jobs, a->claim_limit, a->timeout_us, NULL, a->claim_instance };
		return lg_wait_claim(&st, &sc, out);
	}
	return LG_E_BAD_ARG;
}

// ---- delta ----

typedef struct { const lg_args_t *a; lg_jbuf_t items; uint64_t next; int more, enabled, priority; int64_t stamp; int paused; } delta_t;

static lg_err_t fetch_delta(lg_graph_txn_t txn, void *ud){
	delta_t *d = ud;
	const lg_args_t *a = d->a;
	lg_err_t r = lg_delta(txn, a->pos, a->stop, a->limit, LG_DELTA_WITH_META,
	                 &d->items, &d->next, &d->more);
	if(r)
		return r;
	d->stamp = d->next > 1 ? lg_graph_txn_stamp(txn, d->next - 1) : 0;
	lg_job_settings_t js;
	r = lg_job_settings_get(txn, &js);
	d->enabled = js.enabled;
	d->priority = (int)js.priority;
	d->paused = js.paused;
	return r;
}

static lg_err_t do_delta(lg_t *lg, const lg_args_t *a, lg_req_t *req){
	delta_t d = { a, { 0 }, 0, 0, 0, 100, 0, 0 };
	lg_store_info_t info;
	lg_err_t r = read_job(lg, a, &info, fetch_delta, &d);
	if(!r){
		lg_jbuf_t out = { 0 };
		lg_jbuf_byte(&out, JSB_ARR);
		lg_jbuf_byte(&out, JSB_OBJ);
		lg_w_key(&out, "job");
		lg_w_cstr(&out, a->id);
		lg_w_key(&out, "pos");
		lg_w_u64(&out, d.next);
		lg_w_key(&out, "size");
		lg_w_u64(&out, info.size);
		lg_w_key(&out, "nodes");
		lg_w_u64(&out, info.nodes);
		lg_w_key(&out, "edges");
		lg_w_u64(&out, info.edges);
		lg_w_key(&out, "enabled");
		lg_w_bool(&out, d.enabled);
		lg_w_key(&out, "paused");
		lg_w_bool(&out, d.paused);
		lg_w_key(&out, "priority");
		lg_w_u64(&out, (uint64_t)d.priority);
		lg_w_key(&out, "created");
		lg_w_stamp(&out, info.created);
		if(d.stamp){
			lg_w_key(&out, "stamp");
			lg_w_stamp(&out, d.stamp);
		}
		if(d.more){
			lg_w_key(&out, "more");
			lg_w_bool(&out, 1);
		}
		lg_jbuf_byte(&out, JSB_OBJ_END);
		lg_jbuf_add(&out, d.items.p, d.items.n);
		lg_jbuf_byte(&out, JSB_ARR_END);
		r = d.items.err ? LG_E_NOMEM : seal(req, &out);
		req->idle = !d.items.n;
		lg_jbuf_free(&out);
	}
	free(d.items.p);
	return r;
}

// ---- writes ----

typedef struct { const lg_args_t *a; lg_jbuf_t items; uint64_t next; int more; } writes_t;

static lg_err_t fetch_writes(lg_graph_txn_t txn, void *ud){
	writes_t *w = ud;
	return lg_writes(txn, w->a->pos, w->a->to, w->a->limit, &w->items, &w->next, &w->more);
}

static lg_err_t do_writes(lg_t *lg, const lg_args_t *a, lg_req_t *req){
	writes_t w = { a, { 0 }, 0, 0 };
	lg_err_t r = read_job(lg, a, NULL, fetch_writes, &w);
	if(r){
		lg_jbuf_free(&w.items);
		return r;
	}
	return paged_answer(req, "pos", w.next, &w.items, w.more, NULL);
}

// ---- provenance ----

typedef struct { // what one target's read found
	lg_txnid_t *ids; // the contributing txns, ascending
	size_t *atoms, *sample_end; // per txn: atoms it contributes, where its sample ends in `samples`
	size_t n, cap;
	lg_jbuf_t samples, txns; // the samples back to back; the answer's txn objects
} prov_t;

typedef struct { // the request: the targets answered so far
	lg_t *lg;
	const lg_args_t *a;
	lg_txnid_t asof;
	int owner;
	int unaudited; // the job keeps no audit rows (config.audit false): no txn has a report, whoever wrote it
	size_t ntargets;
	lg_jbuf_t targets; // the answer's target objects
	lg_jbuf_t created; // the txn object of the record's creation (empty for the graph)
} prov_req_t;

static void prov_reset(prov_t *p){
	free(p->ids);
	free(p->atoms);
	free(p->sample_end);
	free(p->samples.p);
	free(p->txns.p);
	*p = (prov_t){ 0 };
}

static lg_err_t prov_emit(void *ud, lg_txnid_t txn, size_t natoms, const lg_jbuf_t *sample){
	prov_t *p = ud;
	if(p->n == p->cap){
		size_t c = p->cap ? p->cap * 2 : 16;
		lg_txnid_t *i = realloc(p->ids, c * sizeof *i);
		if(!i)
			return LG_E_NOMEM;
		p->ids = i;
		size_t *a = realloc(p->atoms, c * sizeof *a);
		if(!a)
			return LG_E_NOMEM;
		p->atoms = a;
		size_t *e = realloc(p->sample_end, c * sizeof *e);
		if(!e)
			return LG_E_NOMEM;
		p->sample_end = e;
		p->cap = c;
	}
	lg_jbuf_add(&p->samples, sample->p, sample->n);
	p->ids[p->n] = txn;
	p->atoms[p->n] = natoms;
	p->sample_end[p->n++] = p->samples.n;
	return p->samples.err ? LG_E_NOMEM : LG_OK;
}

// the txn objects of one target: its contributing txns with their stamps, samples and the report that logged each
static lg_err_t prov_txns(lg_graph_txn_t txn, prov_t *p){
	if(!p->n)
		return LG_OK;
	lg_jbuf_t reports = { 0 };
	lg_err_t r = lg_report_of_txns(txn, p->ids, p->n, &reports);
	if(r){
		free(reports.p);
		return r;
	}
	lg_jw_t w = { reports.p, reports.p + reports.n, NULL };
	size_t from = 0;
	for(size_t i = 0; i < p->n && !r; i++){
		const uint8_t *rep;
		size_t rn;
		if(!lg_jw_value(&w, &rep, &rn)){
			r = LG_E_CORRUPT;
			break;
		}
		lg_jbuf_t *b = &p->txns;
		lg_jbuf_byte(b, JSB_OBJ);
		lg_w_key(b, "txn");
		lg_w_u64(b, p->ids[i]);
		lg_w_key(b, "stamp");
		lg_w_stamp(b, lg_graph_txn_stamp(txn, p->ids[i]));
		lg_w_key(b, "atoms");
		lg_w_u64(b, p->atoms[i]);
		lg_w_key(b, "sample");
		lg_jbuf_byte(b, JSB_ARR);
		lg_jbuf_add(b, p->samples.p + from, p->sample_end[i] - from);
		lg_jbuf_byte(b, JSB_ARR_END);
		from = p->sample_end[i];
		if(rep[0] != JSB_NULL){
			lg_w_key(b, "report");
			lg_jbuf_add(b, rep, rn);
		}
		lg_jbuf_byte(b, JSB_OBJ_END);
	}
	free(reports.p);
	return r ? r : p->txns.err ? LG_E_NOMEM : LG_OK;
}

// reads one target (a path document) and appends its object to the answer's targets
static lg_err_t prov_target(lg_graph_txn_t txn, prov_req_t *q, const uint8_t *doc, size_t dn){
	if(q->ntargets == LG_PROV_TARGETS)
		return LG_E_TOO_LARGE;
	prov_t p = { 0 };
	lg_prov_info_t info;
	lg_err_t r = lg_prov(txn, q->a->record, doc, dn, q->asof, q->a->sample, prov_emit, &p, &info);
	if(!r)
		r = prov_txns(txn, &p);
	if(!r){
		lg_jbuf_t *o = &q->targets;
		lg_jbuf_byte(o, JSB_OBJ);
		lg_w_key(o, "path");
		r = stored_doc(o, doc, dn);
		lg_w_key(o, "exists");
		lg_w_bool(o, info.exists);
		if(info.truncated){
			lg_w_key(o, "truncated");
			lg_w_bool(o, 1);
		}
		if(info.ended){
			lg_w_key(o, "ended");
			lg_w_u64(o, info.ended);
		}
		lg_w_key(o, "atoms");
		lg_w_u64(o, info.atoms);
		lg_w_key(o, "txns");
		lg_jbuf_byte(o, JSB_ARR);
		lg_jbuf_add(o, p.txns.p, p.txns.n);
		lg_jbuf_byte(o, JSB_ARR_END);
		lg_jbuf_byte(o, JSB_OBJ_END);
		q->ntargets++;
		if(!r && o->err)
			r = LG_E_NOMEM;
	}
	prov_reset(&p);
	return r;
}

// a property name as a path of one: the document ["name"]
static lg_err_t prov_name(lg_graph_txn_t txn, prov_req_t *q, const char *name, size_t n){
	lg_jbuf_t b = { 0 };
	lg_jbuf_byte(&b, JSB_ARR);
	lg_w_str(&b, name, n);
	lg_jbuf_byte(&b, JSB_ARR_END);
	lg_jbuf_byte(&b, JSB_DOC_END);
	lg_err_t r = b.err ? LG_E_NOMEM : prov_target(txn, q, b.p, b.n);
	lg_jbuf_free(&b);
	return r;
}

// one `path` argument: JSON text of an array, or anything else as a property name
static lg_err_t prov_arg(lg_graph_txn_t txn, prov_req_t *q, const char *s){
	if(s[0] != '[')
		return prov_name(txn, q, s, strlen(s));
	uint8_t *doc;
	size_t dn;
	lg_err_t r = lg_value_encode(q->lg, s, strlen(s), &doc, &dn);
	if(r)
		return r == LG_E_NOMEM ? r : LG_E_BAD_ARG;
	r = prov_target(txn, q, doc, dn);
	lg_mem_free(doc);
	return r;
}

// the txn that made a node or edge, as one txn object (its stamp and the report that logged it)
static lg_err_t prov_created(lg_graph_txn_t txn, prov_req_t *q){
	const lg_txnid_t t = lg_graph_log_txnid(txn, q->a->record);
	if(!t)
		return lg_graph_txn_error(txn) ? lg_graph_txn_error(txn) : LG_E_CORRUPT;
	lg_jbuf_t reports = { 0 };
	lg_err_t r = lg_report_of_txns(txn, &t, 1, &reports);
	if(r || !reports.n){
		free(reports.p);
		return r ? r : LG_E_CORRUPT;
	}
	const uint8_t *rep;
	size_t rn;
	lg_jw_t w = { reports.p, reports.p + reports.n, NULL };
	if(!lg_jw_value(&w, &rep, &rn))
		r = LG_E_CORRUPT;
	if(!r){
		lg_jbuf_t *b = &q->created;
		lg_jbuf_byte(b, JSB_OBJ);
		lg_w_key(b, "txn");
		lg_w_u64(b, t);
		lg_w_key(b, "stamp");
		lg_w_stamp(b, lg_graph_txn_stamp(txn, t));
		if(rep[0] != JSB_NULL){
			lg_w_key(b, "report");
			lg_jbuf_add(b, rep, rn);
		}
		lg_jbuf_byte(b, JSB_OBJ_END);
		r = b->err ? LG_E_NOMEM : LG_OK;
	}
	free(reports.p);
	return r;
}

static lg_err_t fetch_prov(lg_graph_txn_t txn, void *ud){
	prov_req_t *q = ud;
	const lg_args_t *a = q->a;
	q->asof = a->stop ? a->stop + 1 : 0;
	unsigned flags = 0;
	lg_err_t r = lg_graph_job_flags(txn, &flags);
	if(r)
		return r;
	q->unaudited = (flags & LG_JOB_NO_AUDIT) != 0;
	lg_jbuf_t names = { 0 };
	r = lg_prov_props(txn, a->record, q->asof, a->paths ? NULL : &names, &q->owner);
	if(!r && q->owner != LG_PROV_GRAPH)
		r = prov_created(txn, q);
	for(size_t i = 0; !r && a->paths && a->paths[i]; i++)
		r = prov_arg(txn, q, a->paths[i]);
	if(names.n){
		lg_jw_t w = { names.p, names.p + names.n, NULL };
		const uint8_t *e;
		size_t en;
		while(!r && lg_jw_value(&w, &e, &en))
			r = prov_name(txn, q, (const char *)e + 1, en - 1);
	}
	free(names.p);
	return r;
}

static lg_err_t do_provenance(lg_t *lg, const lg_args_t *a, lg_req_t *req){
	prov_req_t q = { .lg = lg, .a = a };
	lg_err_t r = read_job(lg, a, NULL, fetch_prov, &q);
	if(!r){
		lg_jbuf_t out = { 0 };
		lg_jbuf_byte(&out, JSB_OBJ);
		lg_w_key(&out, "record");
		lg_w_u64(&out, a->record);
		lg_w_key(&out, "owner");
		lg_w_cstr(&out, q.owner == LG_GRAPH_EDGE ? "edge" : q.owner == LG_PROV_GRAPH ? "graph" : "node");
		if(q.created.n){
			lg_w_key(&out, "created");
			lg_jbuf_add(&out, q.created.p, q.created.n);
		}
		if(a->stop){
			lg_w_key(&out, "stop");
			lg_w_u64(&out, a->stop);
		}
		if(q.unaudited){
			lg_w_key(&out, "audit");
			lg_w_bool(&out, 0);
		}
		lg_w_key(&out, "targets");
		lg_jbuf_byte(&out, JSB_ARR);
		lg_jbuf_add(&out, q.targets.p, q.targets.n);
		lg_jbuf_byte(&out, JSB_ARR_END);
		lg_jbuf_byte(&out, JSB_OBJ_END);
		r = out.err ? LG_E_NOMEM : seal(req, &out);
		lg_jbuf_free(&out);
	}
	free(q.targets.p);
	free(q.created.p);
	return r;
}

// ---- info / get ----

// answer prefix: an object holding the summary fields, left open (no closing marker) so members can be appended
static void info_head(lg_jbuf_t *out, const char *id, const lg_store_info_t *i, int counts){
	lg_jbuf_byte(out, JSB_OBJ);
	lg_w_key(out, "job");
	lg_w_cstr(out, id);
	lg_w_key(out, "created");
	lg_w_stamp(out, i->created);
	lg_w_key(out, "modified");
	lg_w_stamp(out, i->modified);
	lg_w_key(out, "size");
	lg_w_u64(out, i->size);
	if(counts){
		lg_w_key(out, "nodes");
		lg_w_u64(out, i->nodes);
		lg_w_key(out, "edges");
		lg_w_u64(out, i->edges);
		lg_w_key(out, "boundary");
		lg_w_u64(out, i->boundary);
	}
}

static void member(lg_jbuf_t *out, const char *key, const uint8_t *v, size_t n){
	lg_w_key(out, key);
	lg_jbuf_add(out, v, n);
}

// closes the object being built in out and answers with it
static lg_err_t finish(lg_req_t *req, lg_jbuf_t *out){
	lg_jbuf_byte(out, JSB_OBJ_END);
	return seal(req, out);
}

// the listed keys of obj (a jsb object from lg), as an object appended to out, after "$updateID": *rev when rev is not NULL;
// skip_roles leaves out "roles"
static void mux_members(lg_jbuf_t *out, const uint8_t *obj, const char *const *keys, int skip_roles, const lg_txnid_t *rev){
	lg_jbuf_byte(out, JSB_OBJ);
	if(rev){
		lg_w_key(out, "$updateID");
		lg_w_u64(out, *rev);
	}
	for(; *keys; keys++){
		size_t kl = strlen(*keys);
		const uint8_t *v;
		size_t vn;
		if(skip_roles && KEY_IS(*keys, kl, "roles"))
			continue;
		if(lg_jw_find(obj, *keys, kl, &v, &vn)){
			lg_w_keyn(out, *keys, kl);
			lg_jbuf_add(out, v, vn);
		}
	}
	lg_jbuf_byte(out, JSB_OBJ_END);
}

// the members a job status has beyond info_head (see LG_OP_JOB_INFO): pos, enabled, paused, priority and, when meta_keys
// is not NULL, "meta" with those of its keys the job's meta has
static lg_err_t status_members(lg_graph_txn_t txn, const char *const *meta_keys, lg_jbuf_t *out){
	lg_job_settings_t js;
	lg_err_t r = lg_job_settings_get(txn, &js);
	if(r)
		return r;
	lg_w_key(out, "pos");
	lg_w_u64(out, lg_graph_txn_next_id(txn));
	lg_w_key(out, "enabled");
	lg_w_bool(out, js.enabled);
	lg_w_key(out, "paused");
	lg_w_bool(out, js.paused);
	lg_w_key(out, "priority");
	lg_w_u64(out, js.priority);
	if(meta_keys){
		lg_jbuf_t view = { 0 };
		r = lg_job_meta_get(txn, 0, &view);
		if(!r){
			lg_w_key(out, "meta");
			mux_members(out, view.p, meta_keys, 0, NULL);
		}
		free(view.p);
	}
	return r ? r : out->err ? LG_E_NOMEM : LG_OK;
}

// what a job read gathers in its read txn: the key schema, then the status members (extra, a status) or the pos and the
// content (a whole job)
typedef struct { lg_jbuf_t nodes, edges, meta, keys, extra; const char *const *meta_keys; } content_t;

static lg_err_t fetch_keys(lg_graph_txn_t txn, void *ud){
	content_t *c = ud;
	const void *kc;
	size_t kn;
	lg_err_t r = lg_graph_keys(txn, &kc, &kn);
	return r ? r : lg_keys_to_value(kc, kn, &c->keys);
}

static lg_err_t fetch_status(lg_graph_txn_t txn, void *ud){
	content_t *c = ud;
	lg_err_t r = fetch_keys(txn, ud);
	return r ? r : status_members(txn, c->meta_keys, &c->extra);
}

static lg_err_t fetch_content(lg_graph_txn_t txn, void *ud){
	content_t *c = ud;
	lg_jbuf_t items = { 0 };
	uint64_t next = 0;
	int more = 0;
	lg_err_t r = fetch_keys(txn, ud);
	if(!r){
		lg_w_key(&c->extra, "pos");
		lg_w_u64(&c->extra, lg_graph_txn_next_id(txn));
	}
	if(!r)
		r = lg_delta(txn, 0, 0, (size_t)-1 >> 1, 0, &items, &next, &more);
	if(!r)
		r = lg_job_meta_view(txn, 0, &c->meta);
	if(!r && items.n){
		lg_jw_t w = { items.p, items.p + items.n, NULL };
		const uint8_t *it;
		size_t n;
		while(!r && w.p < w.end){
			if(!lg_jw_value(&w, &it, &n) || n < 5 || it[0] != JSB_ARR || it[1] != JSB_NUM){
				r = LG_E_CORRUPT;
			}else if(it[2] == '0'){
				continue;
			}else{
				lg_jbuf_t *to = (it[2] - '0') & LG_DELTA_EDGE ? &c->edges : &c->nodes;
				if((it[2] - '0') & LG_DELTA_DELETED)
					continue;
				lg_jbuf_add(to, it + 3, n - 4);
			}
		}
	}
	free(items.p);
	return r ? r : (c->nodes.err || c->edges.err || c->meta.err || c->extra.err) ? LG_E_NOMEM : LG_OK;
}

static void array_member(lg_jbuf_t *out, const char *key, const lg_jbuf_t *items){
	// items are back-to-back values; wrap in an array
	lg_w_key(out, key);
	lg_jbuf_byte(out, JSB_ARR);
	lg_jbuf_add(out, items->p, items->n);
	lg_jbuf_byte(out, JSB_ARR_END);
}

static lg_err_t do_info(lg_t *lg, const lg_args_t *a, lg_req_t *req, int content){
	lg_store_info_t info = { 0 };
	content_t c = { .meta_keys = a->meta_keys };
	lg_err_t r = read_job(lg, a, &info, content ? fetch_content : fetch_status, &c);
	if(!r){
		lg_jbuf_t out = { 0 };
		info_head(&out, a->id, &info, !content);
		lg_jbuf_add(&out, c.extra.p, c.extra.n);
		member(&out, "keys", c.keys.p, c.keys.n);
		if(content){
			member(&out, "meta", c.meta.p, c.meta.n);
			array_member(&out, "nodes", &c.nodes);
			array_member(&out, "edges", &c.edges);
		}
		r = finish(req, &out);
		lg_jbuf_free(&out);
	}
	free(c.nodes.p);
	free(c.edges.p);
	free(c.meta.p);
	free(c.keys.p);
	free(c.extra.p);
	return r;
}

// ---- adhoc query ----

typedef struct {
	char *query, *filter;
	uint64_t limit;
} qspec_t;

// *dst = a copy of the jsb string v (a previous value is freed); BAD_ARG for anything else or a string with a NUL in it
static lg_err_t str_member(const uint8_t *v, size_t vn, char **dst){
	if(v[0] != JSB_STR || memchr(v + 1, 0, vn - 1))
		return LG_E_BAD_ARG;
	char *c = strndup((const char *)v + 1, vn - 1);
	if(!c)
		return LG_E_NOMEM;
	free(*dst);
	*dst = c;
	return LG_OK;
}

static lg_err_t parse_qspec(slice_t body, const lg_args_t *a, qspec_t *q){
	*q = (qspec_t){ 0 };
	q->limit = a->limit;
	if(a->query && !(q->query = strdup(a->query)))
		return LG_E_NOMEM;
	if(a->filter && !(q->filter = strdup(a->filter)))
		return LG_E_NOMEM;
	const uint8_t *obj, *k, *v;
	size_t on, kn, vn;
	if(!lg_jw_object(body.p, body.n, &obj, &on))
		return LG_E_BAD_ARG;
	lg_jw_t w = { obj + 1, obj + on, NULL };
	int r;
	lg_err_t err = LG_OK;
	while(!err && (r = lg_jw_member(&w, &k, &kn, &v, &vn)) > 0){
		char **to = KEY_IS(k, kn, "query") ? &q->query : KEY_IS(k, kn, "filter") ? &q->filter : NULL;
		if(to){
			err = str_member(v, vn, to);
		}else if(KEY_IS(k, kn, "limit")){
			err = u64_parse(v, vn, UINT64_MAX, &q->limit);
		}
	}
	return err ? err : r < 0 ? LG_E_BAD_ARG : LG_OK;
}

typedef struct {
	const lg_ql_t *q;
	lg_graph_txn_t txn;
	size_t limit, count;
	int more;
	int docs;     // each chain is a record of its own (a document), not an element of an enclosing array
	lg_jbuf_t out;
	size_t chunk; // a pull stream's chunk size: query_chain halts once this much is rendered (0: no chunks)
	lg_txnid_t asof; // the state the chains were matched in, which they are rendered as of (0: the latest)
	enum { HALT_NONE, HALT_LIMIT, HALT_CHUNK } halt; // why drain stopped before the matcher ran dry; not an error
} qrun_t;

#define QUERY_CHUNK (64 * 1024)

static lg_err_t query_chain(qrun_t *c, const uint64_t *ids, size_t len){
	if(c->count >= c->limit){
		c->more = 1;
		c->halt = HALT_LIMIT;
		return LG_OK;
	}
	const size_t mark = c->out.n;
	lg_jbuf_byte(&c->out, JSB_ARR);
	lg_err_t r = LG_OK;
	for(size_t i = 0; !r && i < len; i++)
		if(lg_ql_kept(c->q, i))
			r = lg_render_object(c->txn, ids[i], c->asof, &c->out);
	if(r){ // drop the part of the chain rendered, so what follows (an error trailer) comes after whole records
		c->out.n = mark;
		return r;
	}
	c->count++;
	lg_jbuf_byte(&c->out, JSB_ARR_END);
	if(c->docs)
		lg_jbuf_byte(&c->out, JSB_DOC_END);
	if(!c->out.err && c->chunk && c->out.n >= c->chunk)
		c->halt = HALT_CHUNK;
	return c->out.err ? LG_E_NOMEM : LG_OK;
}

// every match of it goes through query_chain, until it ends or query_chain halts it (c->halt: the limit, a full chunk)
static lg_err_t drain(qrun_t *c, lg_ql_iter_t *it){
	size_t w = lg_ql_len(c->q);
	uint64_t ids[LG_QL_MAX_ELEMS];
	int more = 0;
	lg_err_t r = LG_OK;
	c->halt = HALT_NONE;
	if(!it) // no chain to run: the query is a gate alone, or its gate did not hold
		return LG_OK;
	while(!r && !c->halt && (more = lg_ql_next(it, ids)) > 0)
		r = query_chain(c, ids, w);
	return r || c->halt || more >= 0 ? r : lg_ql_iter_error(it);
}

// a seen cache for a query whose answer stops after `limit` chains (0: none): no larger than they need
static lg_ql_seen_t *seen_for(const lg_ql_t *q, uint64_t limit){
	size_t ids = LG_QL_SEEN_IDS, k = lg_ql_nkeep(q);
	if(limit && k && limit < ids / k)
		ids = (size_t)limit * k;
	return lg_ql_seen_new(ids);
}

// the first txn an adhoc answer does not reflect: the next one, or stop+1 when it is as of an older txn stop
static uint64_t as_of_pos(lg_graph_txn_t txn, uint64_t stop){
	lg_txnid_t next = lg_graph_txn_next_id(txn);
	return stop && stop < next ? stop + 1 : next;
}

// adds the job's meta from a kept gate to the header object that ends out (see page_head), if there is one
static void head_meta(lg_jbuf_t *out, const lg_jbuf_t *rec){
	if(!rec->n || out->err || out->n < 2 || out->p[out->n - 1] != JSB_OBJ_END)
		return;
	out->n--;
	lg_w_key(out, "meta");
	lg_jbuf_add(out, rec->p, rec->n);
	lg_jbuf_byte(out, JSB_OBJ_END);
}

// a query's gate against the job's meta as of asof: *chains says whether its chain is to run (it has one, and the gate holds);
// the meta, when it is returned, goes to *rec
static lg_err_t run_gate(lg_graph_txn_t txn, const lg_ql_t *q, lg_txnid_t asof, lg_ql_budget_t *bud, lg_jbuf_t *rec, int *chains){
	int ok;
	lg_err_t r = lg_ql_meta(txn, q, asof, bud, &ok, rec);
	*chains = !r && ok && lg_ql_len(q);
	return r;
}

// ---- single-job query: a stream of records ----
/*
 * The answer is a sequence of documents, which the front end frames as one JSON array with a record per line (as export):
 * the header {"pos":P[,"meta":{...}]}; the chains, each an array; in a streaming query, a checkpoint {"pos":T} after each
 * transaction read; and the trailer {"end":{"chains":N[,"more":true][,"error":"CODE","message":"..."]}}.
 *
 * An adhoc query runs as of a position (args.stop). A streaming query reads its window [start, end) one transaction at a
 * time, as a flow does (flow_build): each transaction's matches are those it made new or changed, matched and rendered as
 * of its own end, so a match that held only for a while is seen and a chain is reported again by each later transaction
 * that changes it. A client that stops reading resumes with start = the last checkpoint. `limit` stops an adhoc answer
 * after that many chains, and a streaming one at the first checkpoint at or past it; the trailer then says more.
 *
 * The request keeps the job's read handle, the matcher and its seen cache, and each lg_req_read that runs dry renders the
 * next chunk (about QUERY_CHUNK bytes), so memory stays bounded and a slow reader slows the matcher. A failure before the
 * first chunk is handed out is the request's error (a clean status); after it, the trailer names it and the answer still
 * ends whole. The step budget and deadline cover the whole answer, not counting the reader's waits; --query-max-time
 * bounds how long it stays open, waits included. The handle is released with the trailer, on an error or in lg_req_free.
 */
struct qs {
	lg_t *lg;
	lg_store_txn_t *tx;
	lg_graph_txn_t txn;
	lg_ql_t *q;
	lg_ql_iter_t *it;
	lg_ql_seen_t *seen;
	lg_ql_budget_t bud;
	qrun_t c;
	lg_jbuf_t meta;  // the job's meta, when the query's gate holds and keeps it
	uint64_t pos;    // the header's: the first txn an adhoc answer does not reflect, or where a stream's window ends
	uint64_t limit;  // a stream's: checked at checkpoints (0: none)
	int stream, chains, sent, done;
	lg_txnid_t t;    // a stream: the txn being read
	int64_t opened, t0, max_us; // when it opened and when the last chunk was handed out (lg_mono); --query-max-time
};

static void qs_close(void *p){
	struct qs *s = p;
	if(!s)
		return;
	lg_ql_close(s->it);
	lg_ql_seen_free(s->seen);
	lg_ql_free(s->q);
	if(s->tx)
		lg_store_abort(s->tx, 0);
	free(s->c.out.p);
	free(s->meta.p);
	free(s);
}

// a record of its own: {"pos":v}
static void qs_pos(lg_jbuf_t *out, uint64_t v){
	page_head(out, "pos", v, 0, NULL);
}

// the trailer, then the job is released: r is what ended the answer early (LG_OK: nothing)
static void qs_end(struct qs *s, lg_err_t r){
	lg_jbuf_t *o = &s->c.out;
	lg_jbuf_byte(o, JSB_OBJ);
	lg_w_key(o, "end");
	lg_jbuf_byte(o, JSB_OBJ);
	lg_w_key(o, "chains");
	lg_w_u64(o, s->c.count);
	if(s->c.more && !r){
		lg_w_key(o, "more");
		lg_w_bool(o, 1);
	}
	if(r){
		const char *m = NULL;
		lg_last_error(s->lg, &m);
		lg_w_key(o, "error");
		lg_w_cstr(o, lg_err_name(r));
		lg_w_key(o, "message");
		lg_w_cstr(o, m && *m ? m : lg_err_name(r));
	}
	lg_jbuf_byte(o, JSB_OBJ_END);
	lg_jbuf_byte(o, JSB_OBJ_END);
	lg_jbuf_byte(o, JSB_DOC_END);
	lg_ql_close(s->it);
	s->it = NULL;
	lg_store_txn_t *tx = s->tx;
	s->tx = NULL;
	(void)lg_store_abort(tx, 0); // read-only: nothing to keep
	s->done = 1;
}

// the next piece of a stream: matches until a chunk is full, the transaction ends (a checkpoint) or the window does
static lg_err_t qs_stream(struct qs *s){
	qrun_t *c = &s->c;
	if(!s->it){
		lg_ql_seen_clear(s->seen);
		c->asof = s->t + 1;
		lg_err_t r = lg_ql_open_stream(s->txn, s->q, s->t, s->t + 1, &s->bud, NULL, &s->it);
		if(r)
			return r;
		lg_ql_dedupe(s->it, s->seen);
	}
	lg_err_t r = drain(c, s->it);
	if(r || c->halt == HALT_CHUNK)
		return r;
	lg_ql_close(s->it);
	s->it = NULL;
	qs_pos(&c->out, ++s->t);
	lg_jbuf_byte(&c->out, JSB_DOC_END);
	if(s->limit && c->count >= s->limit && s->t < s->pos)
		c->more = 1;
	return LG_OK;
}

static lg_err_t qs_next(void *p, lg_jbuf_t *out, int *more){
	struct qs *s = p;
	qrun_t *c = &s->c;
	*more = 0;
	if(s->done)
		return LG_OK;
	const int64_t now = lg_mono(s->lg);
	if(s->t0 && s->bud.deadline)
		s->bud.deadline += now - s->t0; // the reader's wait is not charged
	lg_err_t r = LG_OK;
	if(s->max_us && now - s->opened > s->max_us){
		lg_set_error(s->lg, LG_E_LIMIT, "query open longer than %" PRId64 " ms (--query-max-time)", s->max_us / 1000);
		r = LG_E_LIMIT;
	}
	while(!r && !s->done && c->out.n < QUERY_CHUNK){
		if(!s->stream){
			r = drain(c, s->it);
			if(!r && c->halt != HALT_CHUNK)
				qs_end(s, LG_OK);
		}else if(c->more || s->t >= s->pos){
			qs_end(s, LG_OK);
		}else{
			r = qs_stream(s);
		}
	}
	if(r && !s->sent)
		return r; // nothing is out yet: a clean error
	if(r)
		qs_end(s, r);
	if(c->out.err)
		return LG_E_NOMEM;
	*out = c->out;
	c->out = (lg_jbuf_t){ 0 };
	s->sent = 1;
	s->t0 = lg_mono(s->lg);
	*more = 1;
	return LG_OK;
}

static lg_err_t qs_open(lg_t *lg, const lg_args_t *a, const qspec_t *qs, struct qs **out){
	*out = NULL;
	struct qs *s = calloc(1, sizeof *s);
	if(!s)
		return LG_E_NOMEM;
	s->lg = lg;
	s->opened = lg_mono(lg);
	s->max_us = (int64_t)lg_query_max_time(lg) * 1000;
	lg_store_t st = store_of(lg, a);
	lg_err_t r = lg_store_begin(&st, a->id, LG_STORE_READ, &s->tx);
	s->txn = r ? NULL : lg_store_graph(s->tx);
	if(!r)
		r = lg_ql_compile_job(lg, qs->query, qs->filter, NULL, s->txn, &s->q);
	if(!r && a->stream && lg_ql_has_meta(s->q)){
		lg_set_error(lg, LG_E_BAD_ARG, "meta() cannot be used in a streaming query (start)");
		r = LG_E_BAD_ARG;
	}
	if(!r && !(s->seen = seen_for(s->q, a->stream ? 0 : qs->limit))) // a stream's limit is checked between txns, not in one
		r = LG_E_NOMEM;
	if(!r){
		lg_ql_budget_init(&s->bud, lg);
		s->c = (qrun_t){ .q = s->q, .txn = s->txn, .limit = (size_t)-1, .docs = 1, .chunk = QUERY_CHUNK };
		if(a->stream){
			const lg_txnid_t next = lg_graph_txn_next_id(s->txn);
			s->stream = 1;
			s->limit = qs->limit;
			s->t = a->pos ? a->pos : 1;
			s->pos = a->end && a->end < next ? a->end : next;
			if(s->t > s->pos) // a start past the end is clamped back: nothing to read
				s->t = s->pos;
		}else{
			const lg_txnid_t asof = as_of_pos(s->txn, a->stop);
			int chains;
			if(qs->limit)
				s->c.limit = (size_t)qs->limit;
			s->c.asof = asof;
			s->pos = asof;
			if(!(r = run_gate(s->txn, s->q, asof, &s->bud, &s->meta, &chains)) && chains && !(r = lg_ql_open(s->txn, s->q, asof, &s->bud, &s->it)))
				lg_ql_dedupe(s->it, s->seen);
		}
	}
	if(!r){ // the header
		qs_pos(&s->c.out, s->pos);
		head_meta(&s->c.out, &s->meta);
		lg_jbuf_byte(&s->c.out, JSB_DOC_END);
	}
	if(r){
		qs_close(s);
		return r;
	}
	*out = s;
	return LG_OK;
}

static lg_err_t do_query(lg_t *lg, const lg_args_t *a, slice_t body, lg_req_t *req){
	qspec_t s;
	lg_err_t r = parse_qspec(body, a, &s);
	if(!r && (!s.query || !*s.query))
		r = LG_E_BAD_ARG;
	if(!r && ((!a->stream && a->end) || (a->stream && a->stop) || (a->stream && a->end && a->end < a->pos)))
		r = LG_E_BAD_ARG;
	struct qs *q = NULL;
	if(!r && !(r = qs_open(lg, a, &s, &q))){
		req->spos = q->pos;
		req->until = q->max_us ? q->opened + q->max_us : 0;
		r = stream_start(req, q, qs_next, qs_close);
	}
	free(s.query);
	free(s.filter);
	return r;
}

// ---- flows and tasks ----

typedef struct { const lg_args_t *a; lg_jbuf_t out; int more; int missing; int list; char last[LG_TASK_ID_LEN + 1]; int64_t now; } tread_t; // last: the task, or for an audit the decimal sequence, that continues the list

// ends the answer document of a task read
static lg_err_t fetch_done(tread_t *t, lg_err_t r){
	lg_jbuf_byte(&t->out, JSB_DOC_END);
	return r ? r : t->out.err ? LG_E_NOMEM : LG_OK;
}

static lg_err_t fetch_adapters(lg_graph_txn_t txn, void *ud){
	tread_t *t = ud;
	return fetch_done(t, lg_flow_config_get(txn, t->now, &t->out));
}

static lg_err_t fetch_adapter(lg_graph_txn_t txn, void *ud){
	tread_t *t = ud;
	if(!t->a->adapter)
		return LG_E_BAD_ARG;
	lg_err_t r = lg_flow_get(txn, t->a->adapter, t->now, &t->out);
	t->missing = r == LG_E_NOT_FOUND;
	return fetch_done(t, r);
}

static lg_err_t fetch_meta(lg_graph_txn_t txn, void *ud){
	tread_t *t = ud;
	return fetch_done(t, lg_job_meta_view(txn, 0, &t->out));
}

static lg_err_t fetch_settings(lg_graph_txn_t txn, void *ud){
	tread_t *t = ud;
	return fetch_done(t, lg_job_config_view(txn, 0, &t->out));
}

static lg_err_t mux_keys(lg_graph_txn_t txn, const lg_args_t *a, lg_txnid_t meta_asof, lg_jbuf_t *out);

static lg_err_t fetch_task(lg_graph_txn_t txn, void *ud){
	tread_t *t = ud;
	if(!t->a->task)
		return LG_E_BAD_ARG;
	char job[LG_JOB_ID_MAX + 1];
	if(!t->a->id || lg_job_id_normalize(t->a->id, job))
		return LG_E_BAD_ARG;
	lg_job_settings_t js;
	lg_err_t r = lg_job_settings_get(txn, &js);
	if(r)
		return fetch_done(t, r);
	lg_task_ctx_t ctx = { job, (int)js.priority, t->a->adapter }; // on the adapter's route, its own task only
	if(t->a->meta_keys || t->a->config_keys){ // as a claim answers: the header with the asked keys, then the records
		lg_txnid_t newest = 0;
		lg_jbuf_byte(&t->out, JSB_ARR);
		r = lg_task_json(txn, t->a->task, &ctx, &t->out, &newest);
		if(!r)
			r = mux_keys(txn, t->a, newest, &t->out);
		if(!r)
			r = lg_task_records(txn, t->a->task, &t->out);
		lg_jbuf_byte(&t->out, JSB_ARR_END);
	}else{
		r = lg_task_get(txn, t->a->task, &ctx, &t->out);
	}
	t->missing = r == LG_E_NOT_FOUND;
	return fetch_done(t, r);
}

// a decimal id: digits only (strtoull alone would take leading space and a sign), and in range
static int dec_u64(const char *s, uint64_t *v){
	if(*s < '0' || *s > '9')
		return -1;
	char *end;
	errno = 0;
	unsigned long long x = strtoull(s, &end, 10);
	if(*end || errno)
		return -1;
	*v = x;
	return 0;
}

// the state mask and node/edge IDs of a task selection from args (adapters and tasks are the caller's); *ids is the caller's to free
static lg_err_t task_sel_of(const lg_args_t *a, lg_task_sel_t *sel, uint64_t **ids){
	*ids = NULL;
	if(lg_task_state_mask(a->states, &sel->state_mask))
		return LG_E_BAD_ARG;
	size_t nids = 0;
	for(const char *const *s = a->task_ids; s && *s; s++)
		nids++;
	if(nids && !(*ids = malloc(nids * sizeof **ids)))
		return LG_E_NOMEM;
	for(size_t i = 0; i < nids; i++){
		if(dec_u64(a->task_ids[i], &(*ids)[i])){
			free(*ids);
			*ids = NULL;
			return LG_E_BAD_ARG;
		}
	}
	sel->ids = *ids;
	sel->nids = nids;
	return LG_OK;
}

// ends a list read, whose items do_task_read puts after a page header
static lg_err_t list_done(tread_t *t, lg_err_t r){
	t->list = 1;
	return r ? r : t->out.err ? LG_E_NOMEM : LG_OK;
}

// a list numbered by sequence (audit, claims, changes): the cursor is the decimal number the page starts after ("" or
// none: the start)
static lg_err_t seq_cursor(const lg_args_t *a, uint64_t *after){
	*after = 0;
	return a->cursor && *a->cursor && dec_u64(a->cursor, after) ? LG_E_BAD_ARG : LG_OK;
}

// ends a list numbered by sequence: last continues it
static lg_err_t seq_done(tread_t *t, lg_err_t r, uint64_t last){
	snprintf(t->last, sizeof t->last, "%llu", (unsigned long long)last);
	return list_done(t, r);
}

static lg_err_t fetch_tasks(lg_graph_txn_t txn, void *ud){
	tread_t *t = ud;
	size_t count;
	lg_task_sel_t sel = { .adapters = t->a->task_adapters, .queries = t->a->task_queries, .tasks = t->a->task_tids };
	uint64_t *ids = NULL;
	lg_err_t r = task_sel_of(t->a, &sel, &ids);
	if(!r)
		r = lg_task_list(txn, t->a->cursor, t->a->limit, &sel, t->a->task_data, &t->out, &count, &t->more, t->last);
	free(ids);
	return list_done(t, r);
}

static lg_err_t fetch_audit(lg_graph_txn_t txn, void *ud){
	tread_t *t = ud;
	const lg_args_t *a = t->a;
	lg_report_sel_t sel = { .adapters = a->task_adapters, .tasks = a->task_tids, .since_us = a->since_us, .until_us = a->until_us,
	                        .txn = a->txn, .record = a->record };
	if(lg_task_state_mask(a->states, &sel.state_mask))
		return LG_E_BAD_ARG;
	uint64_t after, last = 0;
	size_t count;
	if(seq_cursor(a, &after))
		return LG_E_BAD_ARG;
	lg_err_t r = lg_report_list(txn, after, a->limit, &sel, &t->out, &count, &t->more, &last);
	return seq_done(t, r, last);
}

static lg_err_t fetch_claims(lg_graph_txn_t txn, void *ud){
	tread_t *t = ud;
	const lg_args_t *a = t->a;
	lg_claimlog_sel_t sel = { .adapters = a->task_adapters, .tasks = a->task_tids, .instance = a->claim_instance, .since_us = a->since_us,
	                          .until_us = a->until_us };
	uint64_t after, last = 0;
	size_t count;
	if(seq_cursor(a, &after))
		return LG_E_BAD_ARG;
	lg_err_t r = lg_claimlog_list(txn, after, a->limit, &sel, &t->out, &count, &t->more, &last);
	return seq_done(t, r, last);
}

static lg_err_t fetch_changes(lg_graph_txn_t txn, void *ud){
	tread_t *t = ud;
	const lg_args_t *a = t->a;
	lg_change_sel_t sel = { .actors = a->change_actors, .roles = a->change_roles, .since_us = a->since_us, .until_us = a->until_us };
	for(const char *const *k = a->change_keys; k && *k; k++){
		unsigned f = lg_change_key_flag(*k, strlen(*k));
		if(!f)
			return LG_E_BAD_ARG;
		sel.keys |= f;
	}
	uint64_t after, last = 0;
	size_t count;
	if(seq_cursor(a, &after))
		return LG_E_BAD_ARG;
	lg_err_t r = lg_change_list(txn, after, a->limit, &sel, &t->out, &count, &t->more, &last);
	return seq_done(t, r, last);
}

static lg_err_t (*task_reader(lg_op_t op))(lg_graph_txn_t, void *){
	switch(op){
	case LG_OP_JOB_META_GET: return fetch_meta;
	case LG_OP_JOB_SETTINGS_GET: return fetch_settings;
	case LG_OP_ADAPTERS_GET: return fetch_adapters;
	case LG_OP_ADAPTER_GET: return fetch_adapter;
	case LG_OP_TASK_LIST: return fetch_tasks;
	case LG_OP_AUDIT: return fetch_audit;
	case LG_OP_CLAIMS: return fetch_claims;
	case LG_OP_CHANGES: return fetch_changes;
	default: return fetch_task;
	}
}

static const char *task_read_note(lg_op_t op, lg_err_t r, int missing){
	if(op == LG_OP_TASK_LIST && r == LG_E_BAD_ARG)
		return "bad task filter: state is one of active, done, error, retry, idle, void; id is a number";
	if(op == LG_OP_AUDIT && r == LG_E_BAD_ARG)
		return "bad audit filter: state is one of active, done, error, retry, idle, void; cursor is a report sequence number";
	if(op == LG_OP_CLAIMS && r == LG_E_BAD_ARG)
		return "bad claims filter: cursor is a claim sequence number";
	if(op == LG_OP_CHANGES && r == LG_E_BAD_ARG)
		return "bad changes filter: key is one of roles, enabled, priority, paused, config, adapters; cursor is a txn id";
	if(r == LG_E_NOT_FOUND && missing)
		return op == LG_OP_ADAPTER_GET ? "no such adapter" : "no such task";
	return "read tasks";
}

static lg_err_t do_task_read(lg_t *lg, const lg_args_t *a, lg_req_t *req, lg_err_t (*fn)(lg_graph_txn_t, void *)){
	lg_store_info_t info;
	tread_t t = { .a = a, .now = lg_now(lg) };
	lg_err_t r = read_job(lg, a, &info, fn, &t);
	req->inner_missing = t.missing;
	if(r){
		lg_jbuf_free(&t.out);
		return r;
	}
	return t.list ? paged_answer(req, "", 0, &t.out, t.more, t.last) : adopt(req, t.out.p, t.out.n);
}

typedef struct { lg_op_t op; const lg_args_t *a; slice_t body; lg_t *lg; size_t count, skipped; uint64_t pos; int missing, more; char why[160], last[LG_TASK_ID_LEN + 1]; lg_jbuf_t out; } twrite_t; // out: the tasks a bulk update or delete took

static lg_err_t do_task_write_op(lg_graph_txn_t txn, twrite_t *w, lg_tally_t *tally){
	int64_t now = lg_now(w->lg);
	w->count = 0;
	w->skipped = 0;
	w->pos = 0;
	*w->why = 0;
	lg_jbuf_free(&w->out);
	// an adapter reports on (and touches) its own tasks: another adapter's task is not found under its name
	if((w->op == LG_OP_TASK_POST || w->op == LG_OP_TASK_TOUCH) && (!w->a->task || !w->a->adapter))
		return LG_E_BAD_ARG;
	switch(w->op){
	case LG_OP_TASK_POST: {
		lg_err_t r = lg_task_post_tally(txn, w->a->task, w->a->adapter, w->body.p, w->body.n, now, tally, &w->skipped, w->why, sizeof w->why);
		w->pos = lg_graph_txn_end_id(txn);
		return r;
	}
	case LG_OP_TASK_TOUCH: {
		lg_task_ctx_t ctx = { w->a->id, -1, w->a->adapter };
		return lg_task_touch(txn, w->a->task, &ctx, w->body.p, w->body.n, now, &w->out, w->why, sizeof w->why);
	}
	case LG_OP_TASK_UPDATE: return lg_task_update_tally(txn, w->body.p, w->body.n, w->a->task_user, now, &w->count, tally, &w->out, &w->more, w->last);
	case LG_OP_TASK_DELETE_MANY: {
		lg_task_sel_t sel = { .adapters = w->a->task_adapters, .queries = w->a->task_queries, .tasks = w->a->task_tids };
		uint64_t *ids = NULL;
		lg_err_t r = task_sel_of(w->a, &sel, &ids);
		if(!r)
			r = lg_task_delete_many(txn, &sel, w->a->cursor, w->a->limit, w->a->task_data, &w->out, &w->count, &w->more, w->last);
		free(ids);
		return r;
	}
	case LG_OP_TASK_DELETE: return w->a->task ? lg_task_delete(txn, w->a->task) : LG_E_BAD_ARG;
	case LG_OP_JOB_INJECT: {
		if(!w->a->adapter)
			return LG_E_BAD_ARG;
		lg_ql_budget_t budget;
		lg_ql_budget_init(&budget, w->lg);
		return lg_task_inject_flow(txn, &budget, w->a->adapter, w->a->query, w->a->filter, &w->count);
	}
	default: return LG_E_BAD_ARG;
	}
}

static lg_err_t do_task_write(lg_graph_txn_t txn, lg_tally_t *tally, void *ud){
	twrite_t *w = ud;
	lg_err_t r = do_task_write_op(txn, w, tally);
	w->missing = r == LG_E_NOT_FOUND;
	return r;
}

typedef struct { char **v; size_t n, cap; lg_err_t err; } strs_t;

static lg_err_t strs_add(strs_t *s, const char *x){
	char **v = lg_grow(s->v, &s->cap, s->n + 1, sizeof *v, 16);
	if(!v)
		return s->err = LG_E_NOMEM;
	s->v = v;
	if(!(s->v[s->n] = strdup(x)))
		return s->err = LG_E_NOMEM;
	s->n++;
	return LG_OK;
}

static void strs_free(strs_t *s){
	for(size_t i = 0; i < s->n; i++)
		free(s->v[i]);
	free(s->v);
}

// every job ID of a list iterator, in strs; the iterator is closed
static lg_err_t collect_ids(lg_store_iter_t *it, strs_t *out){
	const char *id;
	while(!out->err && (id = lg_store_next_id(it)))
		strs_add(out, id);
	lg_err_t r = lg_store_iter_error(it) ? lg_store_iter_error(it) : out->err;
	lg_store_iter_close(it);
	return r;
}

// a summary's status members (see status_members), for read_job_of
static lg_err_t fetch_summary(lg_graph_txn_t txn, void *ud){
	content_t *c = ud;
	return status_members(txn, c->meta_keys, &c->extra);
}

// list answer with a summary per job; see LG_OP_JOB_LIST
static lg_err_t do_summary(lg_t *lg, const lg_args_t *a, lg_req_t *req){
	lg_store_t st = store_of(lg, a);
	lg_store_filter_t f;
	filter_of(a, &f);
	strs_t ids = { 0 };
	lg_store_iter_t *it;
	char before[LG_JOB_ID_MAX + 1];
	if(a->cursor && lg_job_id_normalize(a->cursor, before)){
		lg_set_error(lg, LG_E_BAD_ARG, "cursor: not a job ID");
		return LG_E_BAD_ARG;
	}
	lg_err_t r = lg_store_list(&st, &f, &it);
	if(!r)
		r = collect_ids(it, &ids);
	// the page: the newest `cap` of the ids before the cursor (all of them without one)
	size_t end = ids.n;
	while(a->cursor && end > 0 && strcmp(ids.v[end - 1], before) >= 0)
		end--;
	size_t cap = a->limit && a->limit < LG_LIST_SUMMARY_MAX ? a->limit : LG_LIST_SUMMARY_MAX;
	size_t from = end > cap ? end - cap : 0;
	lg_jbuf_t b = { 0 };
	for(size_t i = from; !r && i < end; i++){
		lg_store_info_t info = { 0 };
		content_t c = { .meta_keys = a->meta_keys };
		if(!read_job_of(&st, ids.v[i], &info, fetch_summary, &c)){ // else gone or unreadable since the listing
			info_head(&b, ids.v[i], &info, 1);
			lg_jbuf_add(&b, c.extra.p, c.extra.n);
			lg_jbuf_byte(&b, JSB_OBJ_END);
		}
		free(c.extra.p);
	}
	req->total = ids.n;
	if(!r)
		r = paged_answer(req, "total", ids.n, &b, from > 0, from > 0 ? ids.v[from] : NULL);
	lg_jbuf_free(&b);
	strs_free(&ids);
	return r;
}

// ---- bulk query across jobs ----

typedef struct {
	const qspec_t *s;
	lg_t *lg;
	lg_ql_budget_t *bud;
	size_t room; // chains this job may add
	lg_jbuf_t out; // the job's chains
	size_t count;
	size_t weight; // what the job adds to the answer's total: its chains, or 1 for a gate alone that held
	lg_jbuf_t meta; // the job's meta, when the query's gate holds and keeps it
	int more; // the job has matches beyond `room`
	uint64_t pos;
} bulkq_t;

static lg_err_t fetch_bulkq(lg_graph_txn_t txn, void *ud){
	bulkq_t *t = ud;
	lg_ql_t *q;
	lg_err_t r = lg_ql_compile_job(t->lg, t->s->query, t->s->filter, NULL, txn, &q);
	if(r)
		return r;
	qrun_t c = { .q = q, .txn = txn, .limit = t->room };
	lg_ql_iter_t *it = NULL;
	lg_ql_seen_t *seen = NULL;
	int chains;
	t->pos = as_of_pos(txn, 0);
	if(!(r = run_gate(txn, q, 0, t->bud, &t->meta, &chains)) && chains && !(r = lg_ql_open(txn, q, 0, t->bud, &it))){
		if((seen = seen_for(q, t->room)))
			lg_ql_dedupe(it, seen);
		else
			r = LG_E_NOMEM;
	}
	if(!r)
		r = drain(&c, it);
	lg_ql_close(it);
	lg_ql_seen_free(seen);
	const int gate_alone = !lg_ql_len(q);
	lg_ql_free(q);
	if(!r && (c.out.err || t->meta.err))
		r = LG_E_NOMEM;
	if(r){
		free(c.out.p);
		free(t->meta.p);
		t->meta = (lg_jbuf_t){ 0 };
		return r;
	}
	t->out = c.out;
	t->count = c.count;
	t->weight = gate_alone && t->meta.n ? 1 : c.count;
	t->more = c.more;
	return LG_OK;
}

// the job marker that precedes a job's chains in a bulk query answer
static void bulkq_marker(lg_jbuf_t *out, const char *job, const bulkq_t *t){
	lg_jbuf_byte(out, JSB_OBJ);
	lg_w_key(out, "job");
	lg_w_cstr(out, job);
	lg_w_key(out, "pos");
	lg_w_u64(out, t->pos);
	if(t->more){
		lg_w_key(out, "more");
		lg_w_bool(out, 1);
	}
	if(t->meta.n){
		lg_w_key(out, "meta");
		lg_jbuf_add(out, t->meta.p, t->meta.n);
	}
	lg_jbuf_byte(out, JSB_OBJ_END);
}

static lg_err_t do_jobs_query(lg_t *lg, const lg_args_t *a, slice_t body, lg_req_t *req){
	qspec_t s;
	char after[LG_JOB_ID_MAX + 1];
	lg_err_t r = parse_qspec(body, a, &s);
	if(!r && (!s.query || !*s.query || (a->cursor && lg_job_id_normalize(a->cursor, after))))
		r = LG_E_BAD_ARG;
	strs_t ids = { 0 };
	lg_store_t st = store_of(lg, a);
	if(!r){
		lg_store_filter_t f;
		lg_store_iter_t *it;
		filter_of(a, &f);
		if(!(r = lg_store_list(&st, &f, &it)))
			r = collect_ids(it, &ids);
	}
	size_t next = 0, searched = 0, total = 0;
	const size_t limit = s.limit ? (size_t)s.limit : LG_QUERY_LIMIT;
	int more = 0;
	lg_jbuf_t groups = { 0 };
	lg_ql_budget_t bud;
	lg_ql_budget_init(&bud, lg);
	while(!r && a->cursor && next < ids.n && strcmp(ids.v[next], after) <= 0)
		next++;
	const size_t first = next;
	for(; !r && next < ids.n; next++){
		if(total >= limit){
			more = 1;
			break;
		}
		bulkq_t t = { .s = &s, .lg = lg, .bud = &bud, .room = limit - total };
		lg_err_t jr = read_job_of(&st, ids.v[next], NULL, fetch_bulkq, &t);
		if(jr == LG_E_NOT_FOUND || jr == LG_E_FORBIDDEN){ // gone, or no longer the caller's, since the listing
			free(t.out.p);
			free(t.meta.p);
			continue;
		}
		if((jr == LG_E_LIMIT && next > first) || (!jr && t.more && total)){
			free(t.out.p);
			free(t.meta.p);
			more = 1;
			break;
		}
		if(jr){
			free(t.out.p);
			free(t.meta.p);
			r = jr;
			break;
		}
		searched++;
		if(t.count || t.meta.n){
			bulkq_marker(&groups, ids.v[next], &t);
			lg_jbuf_add(&groups, t.out.p, t.out.n);
			total += t.weight;
		}
		free(t.out.p);
		free(t.meta.p);
	}
	if(!r && groups.err)
		r = LG_E_NOMEM;
	if(!r)
		r = paged_answer(req, "jobs", searched, &groups, more, more ? ids.v[next - 1] : NULL);
	free(groups.p);
	strs_free(&ids);
	free(s.query);
	free(s.filter);
	return r;
}

// adds "meta" / "config" members to the task object that ends `out`, each with the $updateID it was read at: the meta as of
// meta_asof (the task's newest record, so it is as repeatable as the records, give or take the older ones), the config as
// it is now (it steers the adapter rather than describing the data)
static lg_err_t mux_keys(lg_graph_txn_t txn, const lg_args_t *a, lg_txnid_t meta_asof, lg_jbuf_t *out){
	if(out->err || out->n < 2 || out->p[out->n - 1] != JSB_OBJ_END)
		return LG_E_CORRUPT;
	out->n--;
	lg_err_t r = LG_OK;
	for(int pass = 0; !r && pass < 2; pass++){
		const char *const *keys = pass ? a->config_keys : a->meta_keys;
		if(!keys)
			continue;
		lg_jbuf_t view = { 0 };
		lg_txnid_t rev = pass ? lg_job_config_update_id(txn, 0) : lg_job_meta_update_id(txn, meta_asof);
		r = lg_graph_txn_error(txn);
		if(!r)
			r = pass ? lg_job_config_get(txn, 0, &view) : lg_job_meta_get(txn, meta_asof, &view);
		if(!r){
			lg_w_key(out, pass ? "config" : "meta");
			mux_members(out, view.p, keys, pass, &rev);
		}
		free(view.p);
	}
	lg_jbuf_byte(out, JSB_OBJ_END);
	return r ? r : out->err ? LG_E_NOMEM : LG_OK;
}

typedef struct { const lg_args_t *a; const lg_store_claimed_t *got; lg_jbuf_t out, recs; } claimout_t;

// the claim's answer, read from the claimed job: [task header, records...]
static lg_err_t claim_answer(lg_graph_txn_t txn, void *ud){
	claimout_t *c = ud;
	const char *job = c->got->job, *tid = c->got->task;
	lg_task_ctx_t ctx = { job, c->got->priority, NULL };
	lg_txnid_t newest = 0;
	lg_jbuf_byte(&c->out, JSB_ARR);
	lg_err_t r = lg_task_json(txn, tid, &ctx, &c->out, &newest);
	if(!r && (c->a->meta_keys || c->a->config_keys))
		r = mux_keys(txn, c->a, newest, &c->out);
	lg_jbuf_add(&c->out, c->recs.p, c->recs.n);
	lg_jbuf_byte(&c->out, JSB_ARR_END);
	lg_jbuf_byte(&c->out, JSB_DOC_END);
	return r ? r : c->out.err ? LG_E_NOMEM : LG_OK;
}

typedef struct { lg_t *lg; const char *task; } release_t;

static lg_err_t release_claimed(lg_graph_txn_t txn, lg_tally_t *tally, void *ud){
	const release_t *k = ud;
	return lg_task_release(txn, k->task, lg_now(k->lg), tally);
}

static lg_err_t do_claim(lg_t *lg, const lg_args_t *a, lg_req_t *req){
	lg_store_t st = store_of(lg, a);
	lg_store_claimed_t got;
	claimout_t c = { a, &got, { 0 }, { 0 } };
	lg_store_claim_t sc = { a->adapter, a->claim_queries, a->claim_ignore, a->claim_jobs, a->claim_limit, a->timeout_us, &c.recs, a->claim_instance };
	lg_err_t r = lg_store_claim(&st, &sc, &got);
	if(!r && *got.task){
		r = read_job_of(&st, got.job, NULL, claim_answer, &c);
		if(r){ // the caller never sees the task: put it back rather than leave it active until its timeout (never, for LG_TIMEOUT_NONE)
			release_t rel = { lg, got.task };
			lg_store_write(&st, got.job, release_claimed, &rel);
		}
	}
	if(!r && *got.task){
		snprintf(req->job, sizeof req->job, "%s", got.job);
		snprintf(req->task, sizeof req->task, "%s", got.task);
		lg_task_path(req->location, a->adapter, got.job, got.task);
		req->priority = got.priority;
		r = adopt(req, c.out.p, c.out.n);
		c.out.p = NULL;
	}
	req->idle = !r && !*got.task;
	free(c.out.p);
	free(c.recs.p);
	return r;
}

typedef struct { lg_jbuf_t out; char prev[256]; int any, one; } workout_t; // one: a single adapter's object, not keyed by name

static lg_err_t work_emit(const lg_store_work_t *row, workout_t *w){
	const char *adapter = row->adapter;
	if(!w->one && (!w->any || strcmp(w->prev, adapter))){
		if(w->any)
			lg_jbuf_byte(&w->out, JSB_OBJ_END);
		lg_w_key(&w->out, adapter);
		lg_jbuf_byte(&w->out, JSB_OBJ);
		snprintf(w->prev, sizeof w->prev, "%s", adapter);
		w->any = 1;
	}
	lg_w_key(&w->out, row->query);
	lg_jbuf_byte(&w->out, JSB_OBJ);
	lg_w_key(&w->out, "ready");
	lg_w_u64(&w->out, row->ready);
	lg_w_key(&w->out, "active");
	lg_w_u64(&w->out, row->active);
	lg_jbuf_byte(&w->out, JSB_OBJ_END);
	return w->out.err ? LG_E_NOMEM : LG_OK;
}

static lg_err_t do_work(lg_t *lg, const lg_args_t *a, lg_req_t *req){
	lg_store_t st = store_of(lg, a);
	workout_t w = { { 0 }, "", 0, a->adapter != NULL };
	lg_jbuf_byte(&w.out, JSB_OBJ);
	lg_store_iter_t *it;
	lg_err_t r = lg_store_work(&st, a->adapter, &it);
	if(!r){
		const lg_store_work_t *row;
		while(!r && (row = lg_store_next_work(it)))
			r = work_emit(row, &w);
		lg_store_iter_close(it);
	}
	if(!r){
		if(w.any && !w.one)
			lg_jbuf_byte(&w.out, JSB_OBJ_END);
		lg_jbuf_byte(&w.out, JSB_OBJ_END);
		r = seal(req, &w.out);
	}
	lg_jbuf_free(&w.out);
	return r;
}

// ---- usage ----

static lg_err_t fetch_job_settings(lg_graph_txn_t txn, void *ud){
	return lg_job_settings_get(txn, ud);
}

// no usable index: add the jobs up directly (counters are kept only in the index); not scoped to a user
static lg_err_t usage_scan(lg_t *lg, const lg_args_t *a, lg_index_totals_t *t){
	lg_store_t st = store_of(lg, a);
	st.creds = NULL;
	*t = (lg_index_totals_t){ 0 };
	lg_store_iter_t *it;
	lg_err_t r = lg_store_list(&st, NULL, &it);
	const char *id;
	while(!r && (id = lg_store_next_id(it))){
		lg_job_settings_t js = { 0 };
		lg_store_info_t info;
		if(read_job_of(&st, id, &info, fetch_job_settings, &js))
			continue;
		t->jobs++;
		t->enabled += js.enabled != 0;
		t->bytes += info.size;
	}
	if(it){
		r = r ? r : lg_store_iter_error(it);
		lg_store_iter_close(it);
	}
	return r;
}

static void w_nullable_u64(lg_jbuf_t *b, int have, uint64_t v){
	if(have)
		lg_w_u64(b, v);
	else
		lg_w_null(b);
}

// "key": value members, and "key": { ... opened (close it with JSB_OBJ_END)
static void m_u64(lg_jbuf_t *b, const char *k, uint64_t v){
	lg_w_key(b, k);
	lg_w_u64(b, v);
}

static void m_nullable_u64(lg_jbuf_t *b, const char *k, int have, uint64_t v){
	lg_w_key(b, k);
	w_nullable_u64(b, have, v);
}

static void m_open(lg_jbuf_t *b, const char *k){
	lg_w_key(b, k);
	lg_jbuf_byte(b, JSB_OBJ);
}

static void w_load(lg_jbuf_t *b, double v){
	char t[32];
	int n = snprintf(t, sizeof t, "%.2f", v);
	lg_jbuf_byte(b, JSB_NUM);
	lg_jbuf_add(b, t, (size_t)n);
}

static void w_series(lg_jbuf_t *b, const uint32_t *v, size_t n){
	lg_jbuf_byte(b, JSB_ARR);
	for(size_t i = 0; i < n; i++)
		lg_w_u64(b, v[i]);
	lg_jbuf_byte(b, JSB_ARR_END);
}

// the answer's head: everything before the first adapter's totals, ending inside the open "adapters" map
static void usage_head(lg_jbuf_t *b, lg_t *lg, const lg_index_totals_t *tot, const lg_usage_host_t *h){
	lg_jbuf_byte(b, JSB_OBJ);
	lg_w_key(b, "time");
	lg_w_stamp(b, lg_now(lg));
	m_open(b, "storage");
	m_u64(b, "jobs", tot->jobs);
	m_u64(b, "enabled", tot->enabled);
	m_u64(b, "bytes", tot->bytes);
	m_nullable_u64(b, "free_bytes", h->have_fs, h->fs_free);
	m_nullable_u64(b, "total_bytes", h->have_fs, h->fs_total);
	lg_jbuf_byte(b, JSB_OBJ_END);
	m_open(b, "host");
	lg_w_key(b, "load");
	if(h->have_load){
		lg_jbuf_byte(b, JSB_ARR);
		for(int i = 0; i < 3; i++)
			w_load(b, h->load[i]);
		lg_jbuf_byte(b, JSB_ARR_END);
	}else{
		lg_w_null(b);
	}
	m_nullable_u64(b, "mem_total", h->have_mem, h->mem_total);
	m_nullable_u64(b, "mem_available", h->have_mem, h->mem_available);
	lg_jbuf_byte(b, JSB_OBJ_END);
	m_open(b, "process");
	m_nullable_u64(b, "processes", h->have_proc, h->procs);
	m_nullable_u64(b, "rss_bytes", h->have_proc, h->rss_bytes);
	m_nullable_u64(b, "cpu_us", h->have_proc, h->cpu_us);
	lg_jbuf_byte(b, JSB_OBJ_END);
	m_open(b, "adapters");
}

// between the two maps: closes the totals and opens the series' "adapters" map
static void usage_mid(lg_jbuf_t *b, int hourly, const lg_index_tp_win_t *win){
	lg_jbuf_byte(b, JSB_OBJ_END);
	m_open(b, "series");
	lg_w_key(b, "window");
	lg_w_cstr(b, hourly ? "hour" : "minute");
	m_u64(b, "step_seconds", (uint64_t)(win->step_us / 1000000));
	lg_w_key(b, "start");
	lg_w_stamp(b, win->start_us);
	m_u64(b, "buckets", win->nbuckets);
	m_open(b, "adapters");
}

static void usage_sums(lg_jbuf_t *b, const lg_index_tp_ad_t *ad){
	m_open(b, ad->name);
	m_u64(b, "claims", ad->claims_total);
	m_u64(b, "completions", ad->done_total);
	lg_jbuf_byte(b, JSB_OBJ_END);
}

static void usage_series(lg_jbuf_t *b, const lg_index_tp_win_t *win, const lg_index_tp_ad_t *ad){
	m_open(b, ad->name);
	lg_w_key(b, "claims");
	w_series(b, ad->claims, win->nbuckets);
	lg_w_key(b, "completions");
	w_series(b, ad->done, win->nbuckets);
	lg_jbuf_byte(b, JSB_OBJ_END);
}

/* The answer as a stream: the head, the adapters' totals, the series' head, the adapters' series, the end. Each adapter
 * is in both maps, so the index's adapters are walked twice, on one read txn so that both passes see the same ones; the
 * txn is let go as soon as the second pass ends, so an answer that fits in one chunk never holds it while the client
 * reads. Without an index (tp NULL) both maps are empty. */
enum { US_SUMS, US_SERIES, US_DONE };
typedef struct {
	lg_index_tp_t *tp;
	lg_index_tp_win_t win;
	lg_jbuf_t out; // the head, written at the open
	char *adapter; // the walk's filter, which must outlive it
	int hourly, phase;
} usage_src_t;

static void usage_close(void *p){
	usage_src_t *u = p;
	lg_index_tp_close(u->tp);
	lg_jbuf_free(&u->out);
	free(u->adapter);
	free(u);
}

static lg_err_t usage_next(void *p, lg_jbuf_t *out, int *more){
	usage_src_t *u = p;
	*more = 0;
	if(u->phase == US_DONE)
		return LG_OK;
	lg_jbuf_t *b = &u->out;
	lg_err_t r = LG_OK;
	while(!r && u->phase != US_DONE && b->n < QUERY_CHUNK){
		const lg_index_tp_ad_t *ad;
		const int got = u->tp ? lg_index_tp_next(u->tp, &ad) : 0;
		if(got > 0){
			if(u->phase == US_SUMS)
				usage_sums(b, ad);
			else
				usage_series(b, &u->win, ad);
		}else if(got < 0){
			r = lg_index_tp_error(u->tp);
		}else if(u->phase == US_SUMS){
			usage_mid(b, u->hourly, &u->win);
			if(u->tp)
				lg_index_tp_rewind(u->tp);
			u->phase = US_SERIES;
		}else{
			lg_jbuf_byte(b, JSB_OBJ_END); // series.adapters
			lg_jbuf_byte(b, JSB_OBJ_END); // series
			lg_jbuf_byte(b, JSB_OBJ_END); // the answer
			lg_jbuf_byte(b, JSB_DOC_END);
			lg_index_tp_close(u->tp);
			u->tp = NULL;
			u->phase = US_DONE;
		}
	}
	if(!r && b->err)
		r = LG_E_NOMEM;
	if(r){
		u->phase = US_DONE; // after the first chunk the answer is cut short, like any stream that fails
		return r;
	}
	*out = *b;
	*b = (lg_jbuf_t){ 0 };
	*more = 1;
	return LG_OK;
}

static lg_err_t do_usage(lg_t *lg, const lg_args_t *a, lg_req_t *req){
	lg_index_t *ix = lg_index_get(lg, a->opts);
	lg_index_totals_t tot = { 0 };
	usage_src_t *u = calloc(1, sizeof *u);
	if(!u)
		return LG_E_NOMEM;
	u->hourly = a->hourly;
	lg_err_t r = LG_OK;
	if(a->adapter && !(u->adapter = strdup(a->adapter))){
		r = LG_E_NOMEM;
	}else if(ix){
		r = lg_index_totals(ix, &tot);
		if(!r)
			r = lg_index_tp_open(ix, u->adapter, a->hourly, a->since_us, &u->win, &u->tp);
	}else{
		r = usage_scan(lg, a, &tot);
		u->win.step_us = a->hourly ? 3600000000 : 60000000;
		u->win.start_us = lg_now(lg) / u->win.step_us * u->win.step_us;
		u->win.nbuckets = 1;
	}
	if(r){
		usage_close(u);
		return r;
	}
	lg_usage_host_t h;
	lg_usage_host(lg_get_dir(lg), a->root_pid, &h);
	usage_head(&u->out, lg, &tot, &h);
	return stream_start(req, u, usage_next, usage_close);
}

// the job named by args.id is the one the operation works on (the others list, create, or work across jobs, and a restore
// may leave the new job's id to be generated)
static int op_names_job(lg_op_t op){
	switch(op){
	case LG_OP_JOB_CREATE: case LG_OP_JOB_LIST: case LG_OP_JOB_DELETE_BULK: case LG_OP_JOB_RESTORE:
	case LG_OP_ADAPTER_CLAIM: case LG_OP_WORK: case LG_OP_USAGE: case LG_OP_JOBS_QUERY:
		return 0;
	default:
		return 1;
	}
}

// the cross-job system operations: adapters are system processes and see every job, so these take no credentials
static int op_unscoped(lg_op_t op){
	return op == LG_OP_WORK || op == LG_OP_USAGE || op == LG_OP_ADAPTER_CLAIM;
}

// a write of a body through do_post
static lg_err_t post_body(lg_t *lg, const lg_args_t *a, slice_t body, post_kind_t kind, lg_req_t *req){
	post_t p = { .body = body, .kind = kind, .adapter = a->adapter, .if_pos = a->if_pos };
	who_of(a, &p.who);
	lg_store_t st = store_of(lg, a);
	lg_err_t r = lg_store_write(&st, a->id, do_post, &p);
	return r ? r : answer_written(req, p.pos, p.skipped);
}

static lg_err_t op_create(lg_t *lg, const lg_args_t *a, slice_t body, lg_req_t *req){
	char id[LG_JOB_ID_MAX + 1];
	create_t cr = { .body = body };
	who_of(a, &cr.who);
	lg_jbuf_t kc = { 0 };
	lg_err_t r = body_keys(lg, body, &kc);
	if(r){
		free(kc.p);
		return r;
	}
	lg_store_t st = store_of(lg, a);
	r = lg_store_create(&st, a->id, kc.p, kc.n, body_job_flags(body), id);
	free(kc.p);
	if(!r){
		// the job is staged until its creating post lands; the roles that post sets are what give the creator access, so
		// it is written unscoped, and a post that fails takes the job with it
		st.creds = NULL;
		if((r = lg_store_write(&st, id, init_create, &cr)))
			lg_store_delete(&st, id);
	}
	if(!r)
		return answer_id(req, id);
	return lg_err_note(lg, r, "create job");
}

// the pause body: exactly {"paused": true|false}
static int paused_only(slice_t b){
	size_t n = b.n;
	if(n && b.p[n - 1] == JSB_DOC_END)
		n--;
	if(n < 2 || b.p[0] != JSB_OBJ)
		return 0;
	lg_jw_t w = { b.p + 1, b.p + n, NULL };
	const uint8_t *k, *v;
	size_t kn, vn;
	int m, seen = 0;
	while((m = lg_jw_member(&w, &k, &kn, &v, &vn)) > 0)
		if(seen++ || kn != 6 || memcmp(k, "paused", 6) || (v[0] != JSB_TRUE && v[0] != JSB_FALSE))
			return 0;
	return m == 0 && seen == 1;
}

static lg_err_t op_post(lg_t *lg, lg_op_t op, const lg_args_t *a, slice_t body, lg_req_t *req){
	switch(op){
	case LG_OP_JOB_PAUSED_POST:
		if(!paused_only(body))
			return lg_err_note(lg, LG_E_BAD_ARG, "the body is {\"paused\": true} or {\"paused\": false}");
		return lg_err_note(lg, post_body(lg, a, body, POST_CONFIG, req), "pause");
	case LG_OP_JOB_DATA:
		return lg_err_note(lg, post_body(lg, a, body, POST_DATA, req), "bad data body: only chains, nodes and edges are accepted");
	case LG_OP_JOB_META_POST:
		return lg_err_note(lg, post_body(lg, a, body, POST_META, req), "bad meta");
	case LG_OP_ADAPTERS_POST:
		return lg_err_note(lg, post_body(lg, a, body, POST_ADAPTERS, req), "bad adapter config");
	case LG_OP_ADAPTER_POST:
		return a->adapter ? lg_err_note(lg, post_body(lg, a, body, POST_ADAPTER, req), "bad adapter config") : LG_E_BAD_ARG;
	case LG_OP_JOB_SETTINGS_POST:
		return lg_err_note(lg, post_body(lg, a, body, POST_CONFIG, req),
		                   "bad config: enabled must be a boolean, priority an integer 0-255, roles {user: [role, ...]}");
	default:
		return lg_err_note(lg, post_body(lg, a, body, POST_FULL, req), "post body");
	}
}

static lg_err_t op_import(lg_t *lg, const lg_args_t *a, slice_t body, size_t len, lg_req_t *req){
	if(!len)
		return lg_err_note(lg, LG_E_BAD_ARG, "import needs an lg-export document as the body");
	uint64_t nodes = 0, edges = 0;
	lg_store_t st = store_of(lg, a);
	lg_err_t r = lg_store_import(&st, a->id, body.p, body.n, &nodes, &edges);
	if(r)
		return lg_err_note(lg, r, r == LG_E_BAD_ARG ? "import: an entity is invalid (key values must fit the schema's types and nullability)" : "import");
	lg_jbuf_t b = { 0 };
	lg_jbuf_byte(&b, JSB_OBJ);
	lg_w_key(&b, "nodes");
	lg_w_u64(&b, nodes);
	lg_w_key(&b, "edges");
	lg_w_u64(&b, edges);
	lg_jbuf_byte(&b, JSB_OBJ_END);
	return seal(req, &b);
}

static lg_err_t op_clone(lg_t *lg, const lg_args_t *a, lg_req_t *req){
	char id[LG_JOB_ID_MAX + 1];
	const char *const one[2] = { a->query, NULL };
	lg_clone_opts_t c = { a->clone_query ? LG_CLONE_QUERY : LG_CLONE_INITIAL, a->queries ? a->queries : one, a->filter,
	                      a->stop, a->include, a->exclude, a->keep_depth, a->endpoints, a->no_roles, a->clone_enabled,
	                      a->keys_jsb, a->keys_len, a->roles_jsb, a->roles_len, NULL };
	who_t w;
	who_of(a, &w);
	c.who = &w.w;
	lg_err_t r;
	if(c.mode == LG_CLONE_QUERY && (r = lg_export_queries_check(lg, c.queries)))
		return r;
	lg_store_t st = store_of(lg, a);
	if((r = who_roles_of_job(lg, a->id, st.opts, &w))) // the copy's row names the roles held on the source
		return lg_err_note(lg, r, "clone job");
	if(!(r = lg_store_clone(&st, a->id, &c, a->new_id, id)))
		return answer_id(req, id);
	return lg_err_note(lg, r, "clone job");
}

static lg_err_t op_delete(lg_t *lg, const lg_args_t *a, lg_req_t *req){
	lg_store_t st = store_of(lg, a);
	lg_err_t r = lg_store_delete(&st, a->id);
	return r ? lg_err_note(lg, r, "delete job") : answer_empty(req);
}

static lg_err_t op_list(lg_t *lg, const lg_args_t *a, lg_req_t *req){
	if(a->summary)
		return lg_err_note(lg, do_summary(lg, a, req), "list jobs");
	if(a->cursor || a->meta_keys){
		lg_set_error(lg, LG_E_BAD_ARG, "%s needs summary", a->cursor ? "cursor" : "meta");
		return LG_E_BAD_ARG;
	}
	lg_jbuf_t j = { 0 };
	lg_store_t st = store_of(lg, a);
	lg_store_filter_t f;
	filter_of(a, &f);
	lg_store_iter_t *it;
	lg_err_t r = lg_store_list(&st, &f, &it);
	if(!r){
		size_t n;
		r = emit_ids(it, &j, &n);
		lg_store_iter_close(it);
	}
	if(!r)
		r = seal(req, &j);
	lg_err_note(lg, r, "list jobs");
	lg_jbuf_free(&j);
	return r;
}

static lg_err_t op_dump(lg_t *lg, const lg_args_t *a, lg_req_t *req){
	lg_dump_t *d;
	lg_err_t r = lg_dump_open(lg, a->id, a->opts, a->creds, &d);
	return r ? r : stream_start(req, d, dump_next, dump_close);
}

static lg_err_t op_export(lg_t *lg, const lg_args_t *a, lg_req_t *req){
	const char *const one[2] = { a->query, NULL };
	lg_export_opts_t xo = { a->queries ? a->queries : one, a->filter, a->stop, a->include, a->exclude, a->keep_depth, a->endpoints };
	lg_export_t *x;
	lg_err_t r = lg_export_open(lg, a->id, a->opts, a->creds, &xo, &x);
	return r ? lg_err_note(lg, r, "export") : stream_start(req, x, export_next, export_close);
}

static lg_err_t op_restore(lg_t *lg, const lg_args_t *a, slice_t body, lg_req_t *req){
	char id[LG_JOB_ID_MAX + 1];
	lg_store_t st = store_of(lg, a);
	lg_err_t r = lg_store_restore(&st, a->id, body.p, body.n, a->restamp, id);
	return r ? lg_err_note(lg, r, "restore job") : answer_id(req, id);
}

static lg_err_t op_provenance(lg_t *lg, const lg_args_t *a, lg_req_t *req){
	lg_err_t r = do_provenance(lg, a, req);
	return lg_err_note(lg, r, r == LG_E_BAD_ARG ? "bad provenance path: give a property name, or a JSON array: a property, then object members, ending in a member name or set entry (for example [\"tags\", \"red\"]); the graph (record 0) has only meta" :
	                          r == LG_E_NOT_FOUND ? "no such node or edge (record 0 is the graph itself)" : r == LG_E_TOO_LARGE ? "a value (or the number of targets) is too large to trace" : "provenance");
}

// a write to a job's adapter config, a task or an inject
static lg_err_t op_task_write(lg_t *lg, lg_op_t op, const lg_args_t *a, slice_t body, lg_req_t *req){
	twrite_t w = { .op = op, .a = a, .body = body, .lg = lg };
	lg_store_t st = store_of(lg, a);
	lg_err_t r = lg_store_write(&st, a->id, do_task_write, &w);
	if(r){
		lg_jbuf_free(&w.out);
		req->inner_missing = w.missing;
		return lg_err_note(lg, r, r == LG_E_NOT_FOUND && w.missing ? (op == LG_OP_JOB_INJECT ? "no such adapter" : "no such task") : w.why[0] ? w.why : "task write");
	}
	if(op == LG_OP_TASK_UPDATE || op == LG_OP_TASK_DELETE_MANY)
		return paged_answer(req, "", 0, &w.out, w.more, w.last);
	if(op == LG_OP_TASK_TOUCH)
		return seal(req, &w.out);
	if(op != LG_OP_JOB_INJECT)
		return answer_written(req, w.pos, w.skipped);
	lg_jbuf_t b = { 0 };
	lg_jbuf_byte(&b, JSB_OBJ);
	lg_w_key(&b, "chains");
	lg_w_u64(&b, w.count);
	lg_jbuf_byte(&b, JSB_OBJ_END);
	return seal(req, &b);
}

typedef struct { slice_t body; int user; lg_jbuf_t out; int more; char last[LG_TASK_ID_LEN + 1]; } tlist_t;

static lg_err_t fetch_update_list(lg_graph_txn_t txn, void *ud){
	tlist_t *t = ud;
	size_t count;
	return lg_task_update_tally(txn, t->body.p, t->body.n, t->user, 0, &count, NULL, &t->out, &t->more, t->last);
}

// a bulk update without `update` only lists, in a read transaction
static lg_err_t op_task_update(lg_t *lg, const lg_args_t *a, slice_t body, lg_req_t *req){
	if(lg_task_update_wanted(body.p, body.n))
		return op_task_write(lg, LG_OP_TASK_UPDATE, a, body, req);
	tlist_t t = { .body = body, .user = a->task_user };
	lg_err_t r = read_job(lg, a, NULL, fetch_update_list, &t);
	if(r){
		lg_jbuf_free(&t.out);
		return lg_err_note(lg, r, r == LG_E_BAD_ARG ? "bad task selection: state is one of active, done, error, retry, idle, void; id is a number" : "read tasks");
	}
	return paged_answer(req, "", 0, &t.out, t.more, t.last);
}

lg_req_t *lg_req(lg_t *lg, lg_op_t op, const lg_args_t *a, const void *jsb, size_t len){
	lg_req_t *req = lg_mem_calloc(lg, sizeof *req);
	if(!req)
		return NULL;
	req->lg = lg;
	req->priority = -1;
	slice_t body = body_of(jsb, len);
	lg_err_t r = LG_OK;
	lg_err_clear(lg);
	if(!a || !lg_get_dir(lg)){
		r = lg_err_note(lg, LG_E_BAD_ARG, "missing job directory");
	}else if(op_names_job(op) && !a->id){
		r = lg_err_note(lg, LG_E_BAD_ARG, "missing job id");
	}else if(op_unscoped(op) && a->creds){
		r = lg_err_note(lg, LG_E_BAD_ARG, "this operation is not scoped: no user or role");
	}else if((r = who_check(lg, a))){
		// the note is set
	}else switch(op){
	case LG_OP_JOB_CREATE:          r = op_create(lg, a, body, req); break;
	case LG_OP_JOB_POST:
	case LG_OP_JOB_DATA:
	case LG_OP_JOB_META_POST:
	case LG_OP_JOB_SETTINGS_POST:
	case LG_OP_ADAPTERS_POST:
	case LG_OP_ADAPTER_POST:
	case LG_OP_JOB_PAUSED_POST:     r = op_post(lg, op, a, body, req); break;
	case LG_OP_JOB_IMPORT:          r = op_import(lg, a, body, len, req); break;
	case LG_OP_JOB_CLONE:           r = op_clone(lg, a, req); break;
	case LG_OP_JOB_DELETE:          r = op_delete(lg, a, req); break;
	case LG_OP_JOB_LIST:            r = op_list(lg, a, req); break;
	case LG_OP_JOB_DELETE_BULK:     r = do_bulk_delete(lg, a, req); break;
	case LG_OP_JOB_DELTA:           r = lg_err_note(lg, do_delta(lg, a, req), "delta"); break;
	case LG_OP_JOB_INFO:
	case LG_OP_JOB_GET:             r = lg_err_note(lg, do_info(lg, a, req, op == LG_OP_JOB_GET), "read job"); break;
	case LG_OP_JOB_DUMP:            r = op_dump(lg, a, req); break;
	case LG_OP_JOB_EXPORT:          r = op_export(lg, a, req); break;
	case LG_OP_JOB_RESTORE:         r = op_restore(lg, a, body, req); break;
	case LG_OP_JOB_WRITES:          r = lg_err_note(lg, do_writes(lg, a, req), "writes"); break;
	case LG_OP_PROVENANCE:          r = op_provenance(lg, a, req); break;
	case LG_OP_JOB_QUERY: {
		r = do_query(lg, a, body, req);
		r = lg_err_note(lg, r, r == LG_E_BAD_ARG ? "bad query request: give query=LGQL (for example n()); limit must be a number; end needs start and is not before it, and stop excludes start" : "query");
		break;
	}
	case LG_OP_JOBS_QUERY: {
		r = do_jobs_query(lg, a, body, req);
		r = lg_err_note(lg, r, r == LG_E_BAD_ARG ? "bad query request: give query=LGQL (for example n()); limit must be a number and cursor a job ID" : "query jobs");
		break;
	}
	case LG_OP_JOB_META_GET:
	case LG_OP_JOB_SETTINGS_GET:
	case LG_OP_ADAPTERS_GET:
	case LG_OP_ADAPTER_GET:
	case LG_OP_TASK_LIST:
	case LG_OP_AUDIT:
	case LG_OP_CLAIMS:
	case LG_OP_CHANGES:
	case LG_OP_TASK_GET:
		r = do_task_read(lg, a, req, task_reader(op));
		r = lg_err_note(lg, r, task_read_note(op, r, req->inner_missing));
		break;
	case LG_OP_TASK_POST:
	case LG_OP_TASK_TOUCH:
	case LG_OP_TASK_DELETE:
	case LG_OP_TASK_DELETE_MANY:
	case LG_OP_JOB_INJECT:      r = op_task_write(lg, op, a, body, req); break;
	case LG_OP_TASK_UPDATE:         r = op_task_update(lg, a, body, req); break;
	case LG_OP_ADAPTER_CLAIM:       r = lg_err_note(lg, do_claim(lg, a, req), "claim"); break;
	case LG_OP_WORK:                r = lg_err_note(lg, do_work(lg, a, req), "work"); break;
	case LG_OP_USAGE:               r = lg_err_note(lg, do_usage(lg, a, req), "usage"); break;
	default:
		r = lg_err_note(lg, LG_E_BAD_ARG, "unknown operation");
	}
	if(r && !req->status)
		req->status = r;
	// a job the caller may not open and one that does not exist are the same answer; only a missing task or adapter
	// inside a job the caller can open keeps its own message
	if(req->status == LG_E_FORBIDDEN || (req->status == LG_E_NOT_FOUND && !req->inner_missing)){
		req->status = LG_E_NOT_FOUND;
		lg_set_error(lg, LG_E_NOT_FOUND, "no such job");
	}
	return req;
}

lg_err_t lg_req_status(const lg_req_t *req){ return req->status; }
const char *lg_req_job(const lg_req_t *req){ return req->job; }
const char *lg_req_task(const lg_req_t *req){ return req->task; }
const char *lg_req_location(const lg_req_t *req){ return req->location; }
int lg_req_priority(const lg_req_t *req){ return req->priority; }
int lg_req_more(const lg_req_t *req){ return req->more; }
int lg_req_idle(const lg_req_t *req){ return req->idle; }
size_t lg_req_total(const lg_req_t *req){ return req->total; }
uint64_t lg_req_pos(const lg_req_t *req){ return req->spos; }

int64_t lg_req_time_left(const lg_req_t *req){
	if(!req->until)
		return -1;
	int64_t left = req->until - lg_mono(req->lg);
	return left > 0 ? left / 1000 : 0;
}
const char *lg_req_cursor(const lg_req_t *req){ return req->cursor ? req->cursor : ""; }

char *lg_req_json(lg_req_t *req, size_t *len){
	uint8_t *bin = NULL;
	size_t got = 0, cap = 0;
	for(;;){
		if(cap - got < 512){
			size_t c = cap ? cap * 2 : 1024;
			uint8_t *p = lg_mem_realloc(req->lg, bin, c);
			if(!p){
				lg_mem_free(bin);
				return NULL;
			}
			bin = p;
			cap = c;
		}
		ssize_t k = lg_req_read(req, bin + got, cap - got);
		if(k <= 0){
			if(k < 0)
				got = 0;
			break;
		}
		got += (size_t)k;
	}
	char *out = NULL;
	size_t n = 0;
	lg_err_t r = got ? lg_value_decode(req->lg, bin, got, &out, &n) : LG_E_BAD_ARG;
	lg_mem_free(bin);
	if(r)
		return NULL;
	char *z = lg_mem_realloc(req->lg, out, n + 1);
	if(!z){
		lg_mem_free(out);
		return NULL;
	}
	z[n] = 0;
	if(len)
		*len = n;
	return z;
}

ssize_t lg_req_read(lg_req_t *req, void *buf, size_t len){
	size_t n = req->n - req->pos;
	if(!n && req->stream.next){
		int k = stream_take(req);
		if(k <= 0)
			return k;
		n = req->n;
	}
	if(n > len)
		n = len;
	if(n)
		memcpy(buf, req->out + req->pos, n);
	req->pos += n;
	return (ssize_t)n;
}

void lg_req_free(lg_req_t *req){
	if(req){
		if(req->stream.close)
			req->stream.close(req->stream.src);
		lg_mem_free(req->out);
		free(req->cursor);
		lg_mem_free(req);
	}
}
