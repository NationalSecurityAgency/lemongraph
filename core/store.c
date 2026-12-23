#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "dump.h"
#include "flow_int.h"
#include "job.h"
#include "db.h"
#include "graph_int.h"
#include "index.h"
#include "import.h"
#include "lg_ctx_int.h"
#include "lg_error_int.h"
#include "ingest.h"
#include "store_int.h"

// a job that does not exist and one the creds may not open look the same
static lg_err_t no_such_job(const lg_store_t *st, lg_err_t r){
	if(LG_E_NOT_FOUND != r && LG_E_FORBIDDEN != r)
		return r;
	lg_set_error(st->lg, LG_E_NOT_FOUND, "no such job");
	return LG_E_NOT_FOUND;
}

static lg_err_t open_job(const lg_store_t *st, const char *id, unsigned int flags, lg_graph_t *g){
	return no_such_job(st, lg_job_open(st->lg, id, flags, st->opts, st->creds, g));
}

static int scoped(const lg_store_t *st){ return st->creds && st->creds->user; }

// ---- job index (see index.h): a cache that is only ever a shortcut ----

// a job was just created under an id that may have had a stale row
static void index_fresh(const lg_store_t *st, const char *id){
	lg_index_t *ix = lg_index_get_for_update(st->lg, st->opts);
	if(ix){
		lg_index_drop(ix, id);
		lg_index_note(ix, id);
	}
}

// a written job is reported dirty to the host's flush hook; with st->sync it is flushed before the call returns
static lg_err_t durable(const lg_store_t *st, const char *id){
	char canon[LG_JOB_ID_MAX + 1];
	if(!lg_job_id_normalize(id, canon))
		lg_sync_note(st->lg, LG_SYNC_DIRTY, canon);
	return st->sync ? lg_job_sync(st->lg, id) : LG_OK;
}

static void index_forget(const lg_store_t *st, const char *id){
	char canon[LG_JOB_ID_MAX + 1];
	if(!lg_job_id_normalize(id, canon))
		lg_sync_note(st->lg, LG_SYNC_FORGET, canon);
	lg_index_t *ix = lg_index_get_for_update(st->lg, st->opts);
	if(ix)
		lg_index_drop(ix, id);
}

static int job_present(const lg_store_t *st, const char *id){
	return lg_job_exists(st->lg, id);
}

// an index row for a job whose file is gone (removed behind the index's back) is dropped when noticed
static int job_file_exists(const lg_store_t *st, const char *id){
	if(job_present(st, id))
		return 1;
	lg_index_t *ix = lg_index_get_for_update(st->lg, st->opts);
	if(ix)
		lg_index_drop(ix, id);
	return 0;
}

// ---- inside one job: transaction handles ----

struct lg_store_txn {
	lg_store_t st;
	char id[LG_JOB_ID_MAX + 1];
	lg_graph_t g;
	lg_graph_txn_t txn;
	int mode, tries;
	lg_store_info_t info;
	lg_tally_t tally;
};

static void txn_release(lg_store_txn_t *tx){
	if(tx->txn)
		lg_graph_txn_abort(tx->txn);
	lg_graph_close(tx->g);
	free(tx);
}

lg_err_t lg_store_begin(const lg_store_t *st, const char *id, int mode, lg_store_txn_t **out){
	*out = NULL;
	lg_store_txn_t *tx = calloc(1, sizeof *tx);
	if(!tx)
		return LG_E_NOMEM;
	tx->st = *st;
	tx->mode = mode;
	lg_err_t r = lg_job_id_normalize(id, tx->id) ? no_such_job(st, LG_E_NOT_FOUND) : LG_OK;
	const int rd = mode == LG_STORE_READ;
	if(!r)
		r = open_job(st, tx->id, rd ? LG_RDONLY : 0, &tx->g);
	if(r){
		free(tx);
		return r;
	}
	// before the read txn: LMDB allows one read txn per thread
	if(rd && (r = lg_graph_times(tx->g, &tx->info.created, &tx->info.modified))){
		txn_release(tx);
		return r;
	}
	if((r = lg_graph_txn_begin(tx->g, NULL, rd ? LG_RDONLY : 0, &tx->txn))){
		txn_release(tx);
		return r;
	}
	if(rd){
		size_t size;
		tx->info.size = lg_graph_size(tx->g, &size) ? 0 : size;
		r = lg_graph_txn_boundary(tx->txn, &tx->info.boundary);
		tx->info.nodes = lg_graph_nodes_count(tx->txn, 0);
		tx->info.edges = lg_graph_edges_count(tx->txn, 0);
		if(r){
			txn_release(tx);
			return r;
		}
	}
	*out = tx;
	return LG_OK;
}

lg_graph_txn_t lg_store_graph(lg_store_txn_t *tx){ return tx->txn; }

const lg_store_info_t *lg_store_info(const lg_store_txn_t *tx){ return &tx->info; }

lg_tally_t *lg_store_tally(lg_store_txn_t *tx){ return &tx->tally; }

// the file filled up: another try on a larger map (LG_E_AGAIN), or LG_E_FULL at the cap
static lg_err_t regrow(lg_store_txn_t *tx){
	lg_err_t r = lg_graph_regrow(tx->g, &tx->tries);
	if(r){
		txn_release(tx);
		return r;
	}
	tx->tally = (lg_tally_t){ 0 };
	r = lg_graph_txn_begin(tx->g, NULL, 0, &tx->txn);
	if(r){
		txn_release(tx);
		return r;
	}
	return LG_E_AGAIN;
}

lg_err_t lg_store_abort(lg_store_txn_t *tx, lg_err_t err){
	if(tx->txn){
		lg_graph_txn_abort(tx->txn);
		tx->txn = NULL;
	}
	if(err == LG_E_AGAIN && tx->mode == LG_STORE_WRITE)
		return regrow(tx);
	txn_release(tx);
	return err;
}

// the job index learns what a write did: completions ride on the row write, one index txn for both
static void index_written(const lg_store_t *st, const char *id, lg_graph_t g, const lg_tally_t *tally){
	lg_index_t *ix = lg_index_get_for_update(st->lg, st->opts);
	if(!ix)
		return;
	for(size_t i = 0; tally && i < tally->n; i++)
		lg_index_pend(ix, tally->v[i].adapter, LG_TP_DONE, tally->v[i].n);
	lg_index_note_graph(ix, id, g, 0);
}

// *committed: the write is in the graph even when the result is an error (the flush that follows it failed)
static lg_err_t commit_x(lg_store_txn_t *tx, int *committed){
	*committed = 0;
	lg_err_t r = lg_graph_txn_error(tx->txn);
	if(r || tx->mode == LG_STORE_READ)
		return lg_store_abort(tx, r);
	r = lg_graph_txn_commit(tx->txn);
	tx->txn = NULL;
	if(r)
		return lg_store_abort(tx, r);
	*committed = 1;
	index_written(&tx->st, tx->id, tx->g, &tx->tally);
	lg_store_t st = tx->st;
	char id[LG_JOB_ID_MAX + 1];
	memcpy(id, tx->id, sizeof id);
	txn_release(tx);
	return durable(&st, id);
}

lg_err_t lg_store_commit(lg_store_txn_t *tx){
	int committed;
	return commit_x(tx, &committed);
}

lg_err_t lg_store_finish(lg_store_txn_t *tx, const char *task, lg_task_state_t to, const char *details){
	lg_err_t r = lg_task_finish(tx->txn, task, to, details, lg_now(tx->st.lg), &tx->tally);
	if(r == LG_E_NOT_FOUND)
		lg_set_error(tx->st.lg, LG_E_NOT_FOUND, "no such task");
	else if(r == LG_E_BAD_ARG)
		lg_set_error(tx->st.lg, LG_E_BAD_ARG, "task is not in a state that can be finished");
	return r;
}

static lg_err_t write_x(const lg_store_t *st, const char *id, lg_err_t (*fn)(lg_graph_txn_t, lg_tally_t *, void *), void *ud, int *committed){
	lg_store_txn_t *tx;
	*committed = 0;
	lg_err_t r = lg_store_begin(st, id, LG_STORE_WRITE, &tx);
	while(!r){
		r = fn(lg_store_graph(tx), lg_store_tally(tx), ud);
		r = r ? lg_store_abort(tx, r) : commit_x(tx, committed);
		if(r != LG_E_AGAIN || *committed)
			break;
		r = LG_OK;
	}
	return r;
}

lg_err_t lg_store_write(const lg_store_t *st, const char *id, lg_err_t (*fn)(lg_graph_txn_t, lg_tally_t *, void *), void *ud){
	int committed;
	return write_x(st, id, fn, ud, &committed);
}

// ---- jobs ----

static lg_err_t finish_new(const lg_store_t *st, const char *id, char *idout){
	index_fresh(st, id);
	lg_err_t r = durable(st, id);
	if(!r && idout)
		memcpy(idout, id, LG_JOB_ID_MAX + 1);
	return r;
}

lg_err_t lg_store_create(const lg_store_t *st, const char *id, const void *keys, size_t keys_len, unsigned job_flags, char *idout){
	char made[LG_JOB_ID_MAX + 1];
	lg_graph_opts_t o = { 0 };
	if(st->opts)
		o = *st->opts;
	o.keys = keys;
	o.keys_len = keys_len;
	o.job_flags = job_flags;
	lg_job_new_t *nj;
	lg_err_t r = lg_job_new(st->lg, id, &o, &nj);
	if(!r)
		r = lg_job_publish(nj, made);
	return r ? r : finish_new(st, made, idout);
}

lg_err_t lg_store_clone(const lg_store_t *st, const char *src, const lg_clone_opts_t *opts, const char *new_id, char *idout){
	char made[LG_JOB_ID_MAX + 1];
	lg_err_t r = no_such_job(st, lg_job_clone(st->lg, src, st->creds, opts, st->opts, new_id, made));
	return r ? r : finish_new(st, made, idout);
}

lg_err_t lg_store_restore(const lg_store_t *st, const char *id, const void *dump, size_t len, int restamp, char *idout){
	char made[LG_JOB_ID_MAX + 1];
	lg_err_t r = lg_job_restore(st->lg, id, st->opts, dump, len, restamp, made);
	return r ? r : finish_new(st, made, idout);
}

lg_err_t lg_store_import(const lg_store_t *st, const char *id, const void *doc, size_t len, uint64_t *nodes, uint64_t *edges){
	lg_graph_t g;
	lg_err_t r = open_job(st, id, 0, &g);
	if(r)
		return r;
	r = lg_import(g, doc, len, NULL, nodes, edges); // it grows the file itself
	char canon[LG_JOB_ID_MAX + 1];
	if(!r && !lg_job_id_normalize(id, canon))
		index_written(st, canon, g, NULL);
	lg_graph_close(g);
	return r ? r : durable(st, id);
}

lg_err_t lg_store_delete(const lg_store_t *st, const char *id){
	lg_graph_t g;
	lg_err_t r = open_job(st, id, LG_RDONLY, &g);
	if(r)
		return r;
	lg_graph_close(g);
	r = no_such_job(st, lg_job_delete(st->lg, id));
	if(!r)
		index_forget(st, id);
	return r;
}

// the created / modified filters (since inclusive, until exclusive), against a job's times
static int when_ok(const lg_store_filter_t *f, int64_t c, int64_t m){
	unsigned w = f->when_mask;
	return !(((w & LG_WHEN_CREATED_AFTER) && !(c >= f->when[0])) || ((w & LG_WHEN_CREATED_BEFORE) && !(c < f->when[1])) ||
	         ((w & LG_WHEN_MODIFIED_AFTER) && !(m >= f->when[2])) || ((w & LG_WHEN_MODIFIED_BEFORE) && !(m < f->when[3])));
}

static int filtered(const lg_store_filter_t *f){ return f && (f->enabled || f->when_mask); }

// does the caller see this job (access, enabled and date filters)? Jobs that cannot be opened are left out.
static int visible(const lg_store_t *st, const lg_store_filter_t *f, const char *id){
	lg_graph_t g;
	if(lg_job_open(st->lg, id, LG_RDONLY, st->opts, st->creds, &g))
		return 0;
	int ok = 1;
	if(f && f->when_mask){
		int64_t c, m;
		ok = !lg_graph_times(g, &c, &m) && when_ok(f, c, m);
	}
	if(ok && f && f->enabled){
		lg_graph_txn_t txn;
		if(lg_graph_txn_begin(g, NULL, LG_RDONLY, &txn)){
			ok = 0;
		}else{
			lg_job_settings_t js;
			ok = !lg_job_settings_get(txn, &js);
			if(ok)
				ok = f->enabled == LG_ENABLED_ONLY ? js.enabled : !js.enabled;
			lg_graph_txn_abort(txn);
		}
	}
	lg_graph_close(g);
	return ok;
}

// ---- enumerations ----

static int row_list_match(const lg_store_t *st, const lg_store_filter_t *f, const lg_index_row_t *row){
	if(!lg_index_row_may_open(row, st->creds))
		return 0;
	if(f->enabled && (f->enabled == LG_ENABLED_ONLY ? !row->enabled : row->enabled))
		return 0;
	return !f->when_mask || when_ok(f, row->created, row->modified);
}

// Room for one more element of an array of n used and *cap allocated (v is NULL at first); the array to keep, NULL when out of memory.
static void *room_for_one(void *v, size_t *cap, size_t n, size_t elt, size_t first){
	if(n < *cap)
		return v;
	size_t grown = *cap ? *cap * 2 : first;
	void *x = realloc(v, grown * elt);
	if(x)
		*cap = grown;
	return x;
}

typedef struct { lg_index_id_t *v; size_t n, cap; } idbuf_t;

static lg_err_t idbuf_add(idbuf_t *b, const char *id){
	void *x = room_for_one(b->v, &b->cap, b->n, sizeof *b->v, 64);
	if(!x)
		return LG_E_NOMEM;
	b->v = x;
	snprintf(b->v[b->n++], sizeof *b->v, "%s", id);
	return LG_OK;
}

typedef struct { char *adapter, *query; size_t ready; uint64_t active; } wcount_t; // per (adapter, flow query) over enabled jobs: jobs with work ready, active tasks
typedef struct { wcount_t *v; size_t n, cap; int64_t now; const char *only; lg_err_t err; } wcounts_t; // now: work ready later is not ready; only: one adapter, or NULL

enum { IT_LIST, IT_DELETE, IT_WORK };
enum { CHECK_NONE, CHECK_VISIBLE, CHECK_FILE }; // what a candidate id still has to pass when the iterator reaches it

struct lg_store_iter {
	lg_store_t st;
	lg_store_filter_t f;
	int kind, check, done, more, dry_run;
	lg_err_t err;
	lg_index_id_t *ids; // the candidates, fixed when the iterator opened
	size_t n, i, limit, matched;
	wcount_t *wc;       // IT_WORK: the sorted rows
	lg_store_work_t row;
};

static lg_store_iter_t *iter_new(const lg_store_t *st, const lg_store_filter_t *f, int kind){
	lg_store_iter_t *it = calloc(1, sizeof *it);
	if(it){
		it->st = *st;
		if(f)
			it->f = *f;
		it->kind = kind;
	}
	return it;
}

// the index preselects (the caller's access too, from the rows' access maps); a scoped caller's access (and the filters) is
// re-checked against the jobs themselves, an unscoped listing trusts the index rows
static lg_err_t collect_ids(lg_store_iter_t *it){
	const lg_store_t *st = &it->st;
	lg_index_t *ix = filtered(&it->f) || scoped(st) ? lg_index_get(st->lg, st->opts) : NULL;
	idbuf_t b = { 0 };
	lg_err_t r = LG_OK;
	if(ix){
		it->check = scoped(st) || it->kind == IT_DELETE ? CHECK_VISIBLE : CHECK_FILE; // a delete trusts the job's own times, not the index's
		lg_index_rows_t *rows;
		const char *id;
		const lg_index_row_t *row;
		int more = 0;
		if(!(r = lg_index_rows_open(ix, &rows))){
			while(!r && (more = lg_index_rows_next(rows, &id, &row)) > 0)
				r = row_list_match(st, &it->f, row) ? idbuf_add(&b, id) : LG_OK;
			if(!r && more < 0)
				r = lg_index_rows_error(rows);
			lg_index_rows_close(rows);
		}
	}else{
		it->check = scoped(st) || filtered(&it->f) ? CHECK_VISIBLE : CHECK_NONE;
		lg_job_list_t *jl;
		if(!(r = lg_job_list_open(st->lg, &jl))){
			for(const char *id; !r && (id = lg_job_list_next(jl));)
				r = idbuf_add(&b, id);
			lg_job_list_close(jl);
		}
	}
	if(r){
		free(b.v);
		return r;
	}
	it->ids = b.v;
	it->n = b.n;
	return LG_OK;
}

static const char *step_ids(lg_store_iter_t *it){
	while(!it->err && it->i < it->n){
		const char *id = it->ids[it->i++];
		if(it->check == CHECK_VISIBLE ? visible(&it->st, &it->f, id) : it->check == CHECK_FILE ? job_file_exists(&it->st, id) : 1)
			return id;
	}
	return NULL;
}

lg_err_t lg_store_list(const lg_store_t *st, const lg_store_filter_t *f, lg_store_iter_t **out){
	lg_store_iter_t *it = *out = iter_new(st, f, IT_LIST);
	if(!it)
		return LG_E_NOMEM;
	lg_err_t r = collect_ids(it);
	if(r){
		lg_store_iter_close(it);
		*out = NULL;
	}
	return r;
}

lg_err_t lg_store_delete_where(const lg_store_t *st, const lg_store_filter_t *f, size_t limit, int dry_run, lg_store_iter_t **out){
	*out = NULL;
	if(!f || !f->when_mask){
		lg_set_error(st->lg, LG_E_BAD_ARG, "bulk delete needs a created/modified filter");
		return LG_E_BAD_ARG;
	}
	lg_store_filter_t when = { 0, f->when_mask, { f->when[0], f->when[1], f->when[2], f->when[3] } };
	lg_store_iter_t *it = iter_new(st, &when, IT_DELETE);
	if(!it)
		return LG_E_NOMEM;
	it->limit = limit;
	it->dry_run = dry_run;
	lg_err_t r = collect_ids(it);
	if(r)
		lg_store_iter_close(it);
	else
		*out = it;
	return r;
}

static const char *step_delete(lg_store_iter_t *it){
	const char *id;
	while(!it->done && (id = step_ids(it))){
		if(it->limit && it->matched >= it->limit){
			it->more = 1; // one past the limit is enough to know there is more
			break;
		}
		if(!it->dry_run){
			lg_err_t r = lg_store_delete(&it->st, id);
			if(r == LG_E_NOT_FOUND) // someone else got there first
				continue;
			if(r){
				it->err = r;
				break;
			}
		}
		it->matched++;
		return id;
	}
	it->done = 1;
	return NULL;
}

int lg_store_delete_more(const lg_store_iter_t *it){ return it->more; }

const char *lg_store_next_id(lg_store_iter_t *it){
	return it->kind == IT_DELETE ? step_delete(it) : it->kind == IT_LIST ? step_ids(it) : NULL;
}

const lg_store_work_t *lg_store_next_work(lg_store_iter_t *it){
	if(it->kind != IT_WORK || it->i >= it->n)
		return NULL;
	const wcount_t *w = &it->wc[it->i++];
	it->row = (lg_store_work_t){ w->adapter, w->query, w->ready, w->active };
	return &it->row;
}

lg_err_t lg_store_iter_error(const lg_store_iter_t *it){ return it->err; }

// ---- adapters ----

// read-only look at one job: fn(txn, ud); jobs that cannot be opened count as "nothing there" (LG_OK, fn not called)
static lg_err_t peek_job(const lg_store_t *st, const char *id, lg_err_t (*fn)(lg_graph_txn_t, void *), void *ud){
	lg_graph_t g;
	if(lg_job_open(st->lg, id, LG_RDONLY, st->opts, st->creds, &g))
		return LG_OK;
	lg_graph_txn_t txn;
	lg_err_t r = LG_OK;
	if(LG_OK == lg_graph_txn_begin(g, NULL, LG_RDONLY, &txn)){
		r = fn(txn, ud);
		lg_graph_txn_abort(txn);
	}
	lg_graph_close(g);
	return r;
}

static size_t count_strs(const char *const *v){
	size_t n = 0;
	while(v && v[n])
		n++;
	return n;
}

typedef struct {
	const lg_store_t *st;
	const lg_store_claim_t *c;
	char tid[LG_TASK_ID_LEN + 1];
	int found, priority;
	lg_claim_prep_t *prep; /* the read ahead of this job, NULL to read in the write txn */
	int stale;             /* the read ahead was overtaken: nothing claimed, read again */
} claim_t;

static void recs_reset(const lg_store_claim_t *c){
	if(c->recs){
		free(c->recs->p);
		*c->recs = (lg_jbuf_t){ 0 };
	}
}

static lg_err_t claim_txn(lg_graph_txn_t txn, lg_tally_t *tally, void *ud){
	(void)tally;
	claim_t *k = ud;
	const lg_store_claim_t *c = k->c;
	k->found = 0;
	recs_reset(c);
	lg_job_settings_t js;
	lg_err_t r = lg_job_settings_get(txn, &js);
	if(r || !lg_job_runs(&js))
		return r; // disabled since it was looked at: nothing to claim here
	lg_claim_sel_t sel = { c->queries, count_strs(c->queries), c->ignore, count_strs(c->ignore), c->limit, c->instance };
	r = lg_task_claim(txn, c->adapter, &sel, lg_now(k->st->lg), c->timeout_us, k->prep, k->tid, c->recs, &k->found);
	if(!r && k->found){
		k->priority = (int)js.priority;
	}
	k->stale = !r && lg_claim_prep_stale(k->prep);
	return r;
}

typedef struct { char id[LG_JOB_ID_MAX + 1]; int pri; } cand_t;
typedef struct { cand_t *v; size_t n, cap; const char *adapter; const char *const *queries; int64_t now; lg_err_t err; } cands_t;

static lg_err_t cands_add(cands_t *c, const char *id, int pri){
	void *x = room_for_one(c->v, &c->cap, c->n, sizeof *c->v, 64);
	if(!x)
		return c->err = LG_E_NOMEM;
	c->v = x;
	snprintf(c->v[c->n].id, sizeof c->v[c->n].id, "%s", id);
	c->v[c->n++].pri = pri;
	return LG_OK;
}

// whether a queued job's row has work for the adapter, now, under one of the queries the claim names
static int row_claimable(const cands_t *c, const lg_index_row_t *row){
	for(const char *const *q = c->queries; *q; q++)
		if(lg_index_row_has_query(row, c->adapter, *q, c->now))
			return 1;
	return 0;
}

// highest priority first, job ID order within a level
static int cmp_cand(const void *x, const void *y){
	const cand_t *a = x, *b = y;
	return a->pri != b->pri ? (b->pri > a->pri) - (b->pri < a->pri) : strcmp(a->id, b->id);
}

/* pri1: 0 when the job is disabled or has nothing open for the adapter, else its priority + 1. With c, a job that has
 * something also gets the claim's read ahead (prep; NULL when it could not be made, and the claim reads for itself). */
typedef struct { const char *adapter; int pri1; const lg_store_claim_t *c; int64_t now; lg_claim_prep_t *prep; } peek_t;

static lg_err_t peek_claimable(lg_graph_txn_t txn, void *ud){
	peek_t *k = ud;
	lg_job_settings_t js;
	k->pri1 = 0;
	if(lg_job_settings_get(txn, &js) || !lg_job_runs(&js) || !lg_task_has_open(txn, k->adapter))
		return LG_OK;
	k->pri1 = (int)js.priority + 1;
	if(k->c){
		const lg_store_claim_t *c = k->c;
		lg_claim_sel_t sel = { c->queries, count_strs(c->queries), c->ignore, count_strs(c->ignore), c->limit, NULL };
		if(lg_task_claim_prep(txn, c->adapter, &sel, k->now, &k->prep))
			k->prep = NULL;
	}
	return LG_OK;
}

/* How many times a claim reads a job ahead of its write before it gives up on reading ahead there and reads in the write
 * txn: a read is overtaken only when another claim built from the same flow in between, which also moved the work along */
#define CLAIM_READS 2

// the jobs a claim may try: the listed ones, else those whose index row (or, with no usable index, whose own look) says
// there is open work for the adapter. Selects nothing: the caller orders and probes them.
static lg_err_t claim_cands(const lg_store_t *st, const lg_store_claim_t *c, lg_index_t *ix, cands_t *cs){
	lg_err_t r = LG_OK;
	if(c->jobs){
		for(const char *const *u = c->jobs; !r && *u; u++){
			char id[LG_JOB_ID_MAX + 1];
			if(!lg_job_id_normalize(*u, id))
				r = cands_add(cs, id, 0);
		}
	}else if(ix){
		// the adapter's queue: only the jobs that may have work for it, not every row
		const int by_query = c->queries && *c->queries;
		lg_index_queue_t *q;
		const char *id;
		const lg_index_row_t *row = NULL;
		int pri, more = 0;
		int64_t ready;
		if(!(r = lg_index_queue_open(ix, c->adapter, by_query, &q))){
			while(!cs->err && (more = lg_index_queue_next(q, &id, &pri, &ready, &row)) > 0)
				if(by_query ? row_claimable(cs, row) : ready <= cs->now)
					cands_add(cs, id, pri);
			if(more < 0)
				r = lg_index_queue_error(q);
			lg_index_queue_close(q);
		}
		if(r == LG_E_BAD_ARG)
			r = LG_OK; // an adapter name no queue can hold has no work
	}else{
		lg_job_list_t *jl;
		if(!(r = lg_job_list_open(st->lg, &jl))){
			for(const char *id; !r && (id = lg_job_list_next(jl));){
				peek_t pk = { c->adapter, 0, NULL, 0, NULL };
				peek_job(st, id, peek_claimable, &pk);
				r = pk.pri1 > 0 ? cands_add(cs, id, pk.pri1 - 1) : LG_OK;
			}
			lg_job_list_close(jl);
		}
	}
	return r ? r : cs->err;
}

lg_err_t lg_store_claim(const lg_store_t *st, const lg_store_claim_t *c, lg_store_claimed_t *out){
	lg_store_t un = *st;
	un.creds = NULL; // adapters see every job
	st = &un;
	*out = (lg_store_claimed_t){ { 0 }, { 0 }, -1 };
	if(!c->adapter){
		lg_set_error(st->lg, LG_E_BAD_ARG, "claim needs an adapter");
		return LG_E_BAD_ARG;
	}
	if(c->instance && !lg_instance_valid(c->instance)){
		lg_set_error(st->lg, LG_E_BAD_ARG, "bad instance: 1 to %d bytes of text without control characters", LG_INSTANCE_MAX);
		return LG_E_BAD_ARG;
	}
	cands_t cs = { 0 };
	cs.adapter = c->adapter;
	cs.queries = c->queries;
	cs.now = lg_now(st->lg);
	lg_index_t *ix = c->jobs ? NULL : lg_index_get(st->lg, st->opts);
	lg_err_t r = claim_cands(st, c, ix, &cs);
	if(!r && cs.n && !c->jobs)
		qsort(cs.v, cs.n, sizeof *cs.v, cmp_cand);
	claim_t k = { st, c, "", 0, -1, NULL, 0 };
	lg_err_t skipped = LG_OK;
	for(size_t lo = 0, hi; !r && !k.found && lo < cs.n; lo = hi){
		for(hi = lo; hi < cs.n && (c->jobs ? hi == lo : cs.v[hi].pri == cs.v[lo].pri); hi++)
			;
		const size_t m = hi - lo;
		size_t start = 0;
		if(ix){
			char last[LG_JOB_ID_MAX + 1];
			if(!lg_index_rr_get(ix, c->adapter, cs.v[lo].pri, last))
				while(start < m && strcmp(cs.v[lo + start].id, last) <= 0)
					start++;
			if(start == m)
				start = 0;
		}
		for(size_t i = 0; !r && !k.found && i < m; i++){
			const cand_t *j = &cs.v[lo + (start + i) % m];
			int committed = 0, gone = 0;
			lg_err_t jr = LG_OK;
			// the reading a claim does is done on a read txn first, so the job's writers do not wait on it (lg_task_claim)
			for(int read = 0; read <= CLAIM_READS; read++){
				peek_t pk = { c->adapter, 0, read < CLAIM_READS ? c : NULL, lg_now(st->lg), NULL };
				peek_job(st, j->id, peek_claimable, &pk);
				if(!c->jobs && pk.pri1 != j->pri + 1){
					lg_claim_prep_free(pk.prep);
					gone = 1;
					break;
				}
				k.prep = pk.prep;
				jr = write_x(st, j->id, claim_txn, &k, &committed);
				lg_claim_prep_free(k.prep);
				k.prep = NULL;
				if(jr || !k.stale)
					break;
			}
			if(gone){
				if(ix)
					lg_index_note(ix, j->id); // the row promised work that is not there: refresh (or drop) it
				continue;
			}
			if(jr && committed && k.found){
				// the claim is in the graph: reporting it as failed would leave a claimed task nobody was told about
				lg_logf(st->lg, LG_SUB_DB, LG_LOG_WARN, "claim on %s is committed but its flush failed: %s", j->id, lg_err_name(jr));
				jr = LG_OK;
			}
			if(jr == LG_E_NOMEM){
				r = jr;
			}else if(jr){
				k.found = 0; // a claim that failed to commit is not a claim
				if(jr != LG_E_NOT_FOUND && !skipped)
					skipped = jr; // one bad job must not stop claims from the rest; reported if nothing else is found
			}
			if(!r && k.found){
				snprintf(out->job, sizeof out->job, "%s", j->id);
				snprintf(out->task, sizeof out->task, "%s", k.tid);
				out->priority = k.priority;
				if(ix)
					lg_index_claimed(ix, c->adapter, j->pri, j->id); // rotation and the claim count, one index txn
			}
		}
	}
	if(r || !k.found)
		recs_reset(c);
	if(!r && !k.found)
		r = skipped;
	free(cs.v);
	return r;
}

typedef struct { const lg_store_claim_t *c; int64_t now; int ready; } probe_t;

static lg_err_t probe_job(lg_graph_txn_t txn, void *ud){
	probe_t *p = ud;
	lg_job_settings_t js;
	if(lg_job_settings_get(txn, &js) || !lg_job_runs(&js))
		return LG_OK;
	const lg_store_claim_t *c = p->c;
	lg_claim_sel_t sel = { c->queries, count_strs(c->queries), c->ignore, count_strs(c->ignore), c->limit, NULL };
	p->ready = lg_task_claimable(txn, c->adapter, &sel, p->now);
	return LG_OK;
}

lg_err_t lg_store_claimable(const lg_store_t *st, const lg_store_claim_t *c, int *ready){
	lg_store_t un = *st;
	un.creds = NULL; // as lg_store_claim
	st = &un;
	*ready = 0;
	if(!c->adapter){
		lg_set_error(st->lg, LG_E_BAD_ARG, "claim needs an adapter");
		return LG_E_BAD_ARG;
	}
	cands_t cs = { 0 };
	cs.adapter = c->adapter;
	cs.queries = c->queries;
	cs.now = lg_now(st->lg);
	lg_err_t r = claim_cands(st, c, c->jobs ? NULL : lg_index_get(st->lg, st->opts), &cs);
	probe_t p = { c, cs.now, 0 };
	for(size_t i = 0; !r && !p.ready && i < cs.n; i++)
		peek_job(st, cs.v[i].id, probe_job, &p);
	free(cs.v);
	*ready = p.ready;
	return r;
}

// ---- work ----

static lg_err_t work_item(wcounts_t *w, const char *adapter, const char *query, int64_t ready, uint32_t active){
	if(w->only && strcmp(adapter, w->only))
		return LG_OK;
	const size_t now = ready <= w->now;
	for(size_t i = 0; i < w->n; i++){
		if(!strcmp(w->v[i].adapter, adapter) && !strcmp(w->v[i].query, query)){
			w->v[i].ready += now;
			w->v[i].active += active;
			return LG_OK;
		}
	}
	void *x = room_for_one(w->v, &w->cap, w->n, sizeof *w->v, 16);
	if(!x)
		return w->err = LG_E_NOMEM;
	w->v = x;
	char *ad = strdup(adapter), *q = strdup(query);
	if(!ad || !q){
		free(ad);
		free(q);
		return w->err = LG_E_NOMEM;
	}
	w->v[w->n++] = (wcount_t){ ad, q, now, active };
	return LG_OK;
}

static lg_err_t collect_work(lg_graph_txn_t txn, void *ud){
	lg_job_settings_t js;
	lg_err_t r = lg_job_settings_get(txn, &js);
	if(r || !lg_job_runs(&js))
		return r;
	lg_work_t *w;
	if((r = lg_work_open(txn, &w)))
		return r;
	const char *adapter, *query;
	int64_t ready;
	uint32_t active;
	while(!r && lg_work_next(w, &adapter, &query, &ready, &active))
		r = work_item(ud, adapter, query, ready, active);
	lg_work_close(w);
	return r;
}

static int cmp_work(const void *x, const void *y){
	const wcount_t *a = x, *b = y;
	int r = strcmp(a->adapter, b->adapter);
	return r ? r : strcmp(a->query, b->query);
}

// [id NUL][alen][entries] of each enabled row with work, read off the index before any job file is looked at
static void row_work(lg_jbuf_t *recs, const char *id, const lg_index_row_t *row){
	if(!row->enabled || row->paused || !row->alen)
		return;
	lg_jbuf_add(recs, id, LG_JOB_ID_MAX + 1);
	lg_jbuf_add(recs, &row->alen, sizeof row->alen);
	lg_jbuf_add(recs, row->adapters, row->alen);
}

lg_err_t lg_store_work(const lg_store_t *st_in, const char *adapter, lg_store_iter_t **out){
	*out = NULL;
	lg_store_t st = *st_in;
	st.creds = NULL; // adapters see every job
	lg_store_iter_t *it = iter_new(&st, NULL, IT_WORK);
	if(!it)
		return LG_E_NOMEM;
	wcounts_t wc = { 0 };
	wc.now = lg_now(st.lg);
	wc.only = adapter;
	lg_err_t r = LG_OK;
	lg_index_t *ix = lg_index_get(st.lg, st.opts);
	if(ix){
		lg_jbuf_t recs = { 0 };
		lg_index_rows_t *rs;
		if(!(r = lg_index_rows_open(ix, &rs))){
			const char *rid;
			const lg_index_row_t *row;
			int more = 0;
			while((more = lg_index_rows_next(rs, &rid, &row)) > 0)
				row_work(&recs, rid, row);
			if(more < 0)
				r = lg_index_rows_error(rs);
			lg_index_rows_close(rs);
		}
		for(size_t off = 0; !r && off < recs.n && !wc.err;){
			const char *rid = (const char *)recs.p + off;
			size_t alen;
			memcpy(&alen, recs.p + off + LG_JOB_ID_MAX + 1, sizeof alen);
			lg_index_row_t row = { .adapters = (const char *)recs.p + off + LG_JOB_ID_MAX + 1 + sizeof alen, .alen = alen };
			off += LG_JOB_ID_MAX + 1 + sizeof alen + alen;
			const char *ad, *q;
			int64_t ready;
			uint32_t active;
			if(job_file_exists(&st, rid))
				for(size_t i = 0; lg_index_row_next(&row, &i, &ad, &q, &ready, &active);)
					work_item(&wc, ad, q, ready, active);
		}
		if(!r)
			r = recs.err || wc.err ? LG_E_NOMEM : LG_OK;
		free(recs.p);
	}else{
		lg_job_list_t *jl;
		if(!(r = lg_job_list_open(st.lg, &jl))){
			for(const char *id; !r && (id = lg_job_list_next(jl));)
				r = peek_job(&st, id, collect_work, &wc);
			lg_job_list_close(jl);
		}
	}
	if(!r)
		r = wc.err;
	if(r){
		it->wc = wc.v;
		it->n = wc.n;
		lg_store_iter_close(it);
		return r;
	}
	if(wc.n)
		qsort(wc.v, wc.n, sizeof *wc.v, cmp_work);
	it->wc = wc.v;
	it->n = wc.n;
	*out = it;
	return LG_OK;
}

void lg_store_iter_close(lg_store_iter_t *it){
	if(!it)
		return;
	if(it->kind == IT_WORK){
		for(size_t i = 0; i < it->n; i++){
			free(it->wc[i].adapter);
			free(it->wc[i].query);
		}
		free(it->wc);
	}else{
		free(it->ids);
	}
	free(it);
}
