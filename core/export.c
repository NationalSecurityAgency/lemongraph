#include <fcntl.h>
#include <inttypes.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "export.h"
#include "db.h"
#include "keys.h"
#include "lg_error.h"
#include "lg_ctx_int.h"
#include "lg_error_int.h"
#include "lgql_int.h"
#include "lgutil.h"

#define CHUNK (64 * 1024)

enum { P_HEAD, P_NODES, P_EDGES, P_END, P_DONE };

struct lg_export {
	lg_t *lg;
	lg_graph_t g;
	lg_graph_txn_t txn;
	lg_txnid_t asof;
	int keep_depth, has_inc, has_exc;
	char **inc, **exc;
	size_t ninc, nexc;
	ids_t nodes, edges;
	lg_jbuf_t head;
	int phase;
	size_t cur;
};

static void w_list(lg_jbuf_t *b, const char *const *l){
	if(!l){
		lg_jbuf_byte(b, JSB_NULL);
		return;
	}
	lg_jbuf_byte(b, JSB_ARR);
	for(; *l; l++)
		lg_w_str(b, *l, strlen(*l));
	lg_jbuf_byte(b, JSB_ARR_END);
}

static lg_err_t copy_list(const char *const *l, char ***out, size_t *n){
	size_t k = 0;
	if(!l)
		return LG_OK;
	while(l[k])
		k++;
	char **c = calloc(k + 1, sizeof *c);
	if(!c)
		return LG_E_NOMEM;
	for(size_t i = 0; i < k; i++)
		if(!(c[i] = strdup(l[i]))){
			for(size_t j = 0; j < i; j++)
				free(c[j]);
			free(c);
			return LG_E_NOMEM;
		}
	*out = c;
	*n = k;
	return LG_OK;
}

static void free_list(char **l, size_t n){
	for(size_t i = 0; i < n; i++)
		free(l[i]);
	free(l);
}

// the kept entities of every match of q
static lg_err_t collect(lg_graph_txn_t txn, const lg_ql_t *q, lg_txnid_t asof, lg_ql_budget_t *budget, ids_t *nodes, ids_t *edges){
	lg_ql_iter_t *it;
	lg_err_t r = lg_ql_open(txn, q, asof, budget, &it);
	if(r)
		return r;
	size_t w = lg_ql_len(q);
	uint64_t ids[LG_QL_MAX_ELEMS];
	int more = 0;
	while(!r && (more = lg_ql_next(it, ids)) > 0){
		for(size_t i = 0; i < w; i++)
			if(lg_ql_kept(q, i))
				ids_add(lg_ql_is_edge(q, i) ? edges : nodes, ids[i]);
		if(nodes->err || edges->err)
			r = LG_E_NOMEM;
	}
	if(!r && more < 0)
		r = lg_ql_iter_error(it);
	lg_ql_close(it);
	return r;
}

static lg_err_t select_all(lg_export_t *e, const lg_export_opts_t *x, lg_t *lg){
	size_t nq = 0;
	while(x->queries[nq])
		nq++;
	lg_ql_t **qs = calloc(nq, sizeof *qs);
	if(!qs)
		return LG_E_NOMEM;
	lg_err_t r = LG_OK;
	for(size_t i = 0; !r && i < nq; i++)
		r = lg_ql_compile(lg, x->queries[i], x->filter, NULL, e->txn, &qs[i]);
	lg_ql_budget_t budget;
	lg_ql_budget_init(&budget, lg);
	for(size_t i = 0; !r && i < nq; i++){
		r = collect(e->txn, qs[i], e->asof, &budget, &e->nodes, &e->edges);
		if(!r)
			r = lg_graph_txn_error(e->txn);
	}
	for(size_t i = 0; i < nq; i++)
		lg_ql_free(qs[i]);
	free(qs);
	if(r)
		return r;
	ids_compact(&e->nodes);
	ids_compact(&e->edges);
	size_t o = 0;
	for(size_t i = 0; i < e->edges.n; i++){
		lg_edge_t *d = lg_graph_edge(e->txn, e->edges.p[i]);
		if(!d)
			return lg_graph_txn_error(e->txn) ? lg_graph_txn_error(e->txn) : LG_E_CORRUPT;
		int keep = 1;
		if(x->endpoints){
			ids_add(&e->nodes, d->src);
			ids_add(&e->nodes, d->tgt);
		}else{
			// an edge stays only with both endpoints selected by the queries
			keep = ids_has(&e->nodes, d->src, NULL) && ids_has(&e->nodes, d->tgt, NULL);
		}
		lg_mem_free(d);
		if(keep)
			e->edges.p[o++] = e->edges.p[i];
	}
	e->edges.n = o;
	if(e->nodes.err)
		return e->nodes.err;
	if(x->endpoints)
		ids_compact(&e->nodes);
	return LG_OK;
}

static lg_err_t build_head(lg_export_t *e, const lg_export_opts_t *x, const char *id){
	lg_jbuf_t *b = &e->head;
	const void *kc;
	size_t kn;
	lg_err_t r = lg_graph_keys(e->txn, &kc, &kn);
	if(r)
		return r;
	lg_jbuf_byte(b, JSB_OBJ);
	lg_w_key(b, "format");
	lg_w_str(b, "lg-export", 9);
	lg_w_key(b, "version");
	lg_w_u64(b, LG_EXPORT_VERSION);
	lg_w_key(b, "job");
	lg_w_str(b, id, strlen(id));
	lg_w_key(b, "keys");
	if((r = lg_keys_to_value(kc, kn, b)))
		return r;
	lg_w_key(b, "query");
	w_list(b, x->queries);
	lg_w_key(b, "filter");
	if(x->filter && *x->filter)
		lg_w_str(b, x->filter, strlen(x->filter));
	else
		lg_jbuf_byte(b, JSB_NULL);
	lg_w_key(b, "stop");
	if(x->stop)
		lg_w_u64(b, x->stop);
	else
		lg_jbuf_byte(b, JSB_NULL);
	lg_w_key(b, "include");
	w_list(b, x->include);
	lg_w_key(b, "exclude");
	w_list(b, x->exclude);
	lg_w_key(b, "keep_depth");
	lg_jbuf_byte(b, x->keep_depth ? JSB_TRUE : JSB_FALSE);
	lg_w_key(b, "endpoints");
	lg_jbuf_byte(b, x->endpoints ? JSB_TRUE : JSB_FALSE);
	lg_w_key(b, "nodes");
	lg_w_u64(b, e->nodes.n);
	lg_w_key(b, "edges");
	lg_w_u64(b, e->edges.n);
	lg_jbuf_byte(b, JSB_OBJ_END);
	lg_jbuf_byte(b, JSB_DOC_END);
	return b->err ? LG_E_NOMEM : LG_OK;
}

lg_err_t lg_export_queries_check(lg_t *lg, const char *const *queries){
	if(!queries || !queries[0]){
		lg_set_error(lg, LG_E_BAD_ARG, "a query selection needs at least one query");
		return LG_E_BAD_ARG;
	}
	for(size_t i = 0; queries[i]; i++)
		if(!*queries[i]){
			lg_set_error(lg, LG_E_BAD_ARG, "a query is empty");
			return LG_E_BAD_ARG;
		}
	return LG_OK;
}

lg_err_t lg_export_open(lg_t *lg, const char *id, const lg_graph_opts_t *opts, const lg_creds_t *creds,
                   const lg_export_opts_t *x, lg_export_t **out){
	*out = NULL;
	lg_err_t r = x ? lg_export_queries_check(lg, x->queries) : LG_E_BAD_ARG;
	if(r)
		return r;
	lg_export_t *e = lg_mem_calloc(lg, sizeof *e);
	if(!e)
		return LG_E_NOMEM;
	e->lg = lg;
	e->asof = x->stop ? x->stop + 1 : 0;
	e->keep_depth = x->keep_depth;
	e->has_inc = x->include != NULL;
	e->has_exc = x->exclude != NULL;
	r = copy_list(x->include, &e->inc, &e->ninc);
	if(!r)
		r = copy_list(x->exclude, &e->exc, &e->nexc);
	if(!r)
		r = lg_job_open(lg, id, LG_RDONLY, opts, creds, &e->g);
	if(r)
		goto fail;
	if((r = lg_graph_txn_begin(e->g, NULL, LG_RDONLY, &e->txn)))
		goto fail;
	char norm[LG_JOB_ID_MAX + 1];
	lg_job_id_normalize(id, norm);
	if((r = select_all(e, x, lg)) || (r = build_head(e, x, norm)))
		goto fail;
	e->phase = P_HEAD;
	*out = e;
	return LG_OK;
fail:
	lg_err_note(lg, r, "export job");
	lg_export_free(e);
	return r;
}

void lg_export_free(lg_export_t *e){
	if(!e)
		return;
	if(e->txn)
		lg_graph_txn_abort(e->txn);
	if(e->g)
		lg_graph_close(e->g);
	free_list(e->inc, e->ninc);
	free_list(e->exc, e->nexc);
	free(e->nodes.p);
	free(e->edges.p);
	free(e->head.p);
	lg_mem_free(e);
}

/* ---------------------------------------------------------------- lines */

// the identity fields as an object
static lg_err_t add_key_obj(lg_graph_txn_t txn, lg_jbuf_t *b, int edges, const lg_strid_t *ids){
	lg_jbuf_byte(b, JSB_OBJ);
	lg_err_t r = add_keys(txn, b, edges, ids);
	lg_jbuf_byte(b, JSB_OBJ_END);
	return r;
}

static int in_list(char **l, size_t n, const char *k, size_t kn){
	for(size_t i = 0; i < n; i++)
		if(strlen(l[i]) == kn && !memcmp(l[i], k, kn))
			return 1;
	return 0;
}

static int keep_prop(const lg_export_t *e, int edge, const char *k, size_t kn){
	const int cost = edge && kn == 5 && !memcmp(k, "$cost", 5);
	if(kn && k[0] == '$' && !cost) // every other '$' name is generated; only $depth of a node is kept, on request
		return !edge && e->keep_depth && kn == 6 && !memcmp(k, "$depth", 6);
	if(e->has_inc && !in_list(e->inc, e->ninc, k, kn))
		return 0;
	return !(e->has_exc && in_list(e->exc, e->nexc, k, kn));
}

static lg_err_t add_props(lg_export_t *e, lg_jbuf_t *b, int edge, lg_graph_iter_t it){
	lg_graph_txn_t txn = e->txn;
	if(!it)
		return lg_graph_txn_error(txn) ? lg_graph_txn_error(txn) : LG_E_NOMEM;
	lg_err_t r = LG_OK;
	lg_entry_t *ent;
	lg_jbuf_byte(b, JSB_OBJ);
	while(!r && (ent = lg_graph_iter_next(it))){
		size_t kn;
		const char *k = lg_graph_string(txn, ((lg_prop_t *)ent)->key, &kn);
		if(!k){
			r = lg_graph_txn_error(txn) ? lg_graph_txn_error(txn) : LG_E_CORRUPT;
		}else if(keep_prop(e, edge, k, kn)){
			lg_w_keyn(b, k, kn);
			r = stored_prop(txn, b, (lg_prop_t *)ent);
		}
		lg_mem_free(ent);
	}
	lg_graph_iter_close(it);
	lg_jbuf_byte(b, JSB_OBJ_END);
	return r ? r : lg_graph_txn_error(txn);
}

static void line_head(lg_jbuf_t *b, const char *t, size_t i){
	lg_jbuf_byte(b, JSB_OBJ);
	lg_w_key(b, "t");
	lg_w_str(b, t, 1);
	lg_w_key(b, "i");
	lg_w_u64(b, i);
}

static lg_err_t node_line(lg_export_t *e, lg_jbuf_t *b, size_t i){
	lg_node_t *n = lg_graph_node(e->txn, e->nodes.p[i]);
	if(!n)
		return lg_graph_txn_error(e->txn) ? lg_graph_txn_error(e->txn) : LG_E_CORRUPT;
	line_head(b, "n", i);
	lg_w_key(b, "key");
	lg_err_t r = add_key_obj(e->txn, b, 0, n->key);
	lg_w_key(b, "props");
	if(!r)
		r = add_props(e, b, 0, lg_graph_node_props(e->txn, n, e->asof));
	lg_jbuf_byte(b, JSB_OBJ_END);
	lg_jbuf_byte(b, JSB_DOC_END);
	lg_mem_free(n);
	return r;
}

static lg_err_t edge_line(lg_export_t *e, lg_jbuf_t *b, size_t i){
	lg_edge_t *d = lg_graph_edge(e->txn, e->edges.p[i]);
	if(!d)
		return lg_graph_txn_error(e->txn) ? lg_graph_txn_error(e->txn) : LG_E_CORRUPT;
	size_t s, t;
	if(!ids_has(&e->nodes, d->src, &s) || !ids_has(&e->nodes, d->tgt, &t)){
		lg_mem_free(d);
		return LG_E_CORRUPT;
	}
	line_head(b, "e", i);
	lg_w_key(b, "src");
	lg_w_u64(b, s);
	lg_w_key(b, "tgt");
	lg_w_u64(b, t);
	lg_w_key(b, "key");
	lg_err_t r = add_key_obj(e->txn, b, 1, d->key);
	lg_w_key(b, "props");
	if(!r)
		r = add_props(e, b, 1, lg_graph_edge_props(e->txn, d, e->asof));
	lg_jbuf_byte(b, JSB_OBJ_END);
	lg_jbuf_byte(b, JSB_DOC_END);
	lg_mem_free(d);
	return r;
}

lg_err_t lg_export_next(lg_export_t *e, lg_jbuf_t *b, int *more){
	*more = 0;
	if(e->phase == P_DONE)
		return LG_OK;
	size_t start = b->n;
	lg_err_t r = LG_OK;
	while(!r && e->phase != P_DONE && b->n - start < CHUNK){
		switch(e->phase){
		case P_HEAD:
			lg_jbuf_add(b, e->head.p, e->head.n);
			e->phase = P_NODES;
			break;
		case P_NODES:
			if(e->cur < e->nodes.n){
				r = node_line(e, b, e->cur++);
			}else{
				e->cur = 0;
				e->phase = P_EDGES;
			}
			break;
		case P_EDGES:
			if(e->cur < e->edges.n){
				r = edge_line(e, b, e->cur++);
			}else{
				e->phase = P_END;
			}
			break;
		case P_END:
			lg_jbuf_byte(b, JSB_OBJ);
			lg_w_key(b, "t");
			lg_w_str(b, "end", 3);
			lg_w_key(b, "nodes");
			lg_w_u64(b, e->nodes.n);
			lg_w_key(b, "edges");
			lg_w_u64(b, e->edges.n);
			lg_jbuf_byte(b, JSB_OBJ_END);
			lg_jbuf_byte(b, JSB_DOC_END);
			e->phase = P_DONE;
			break;
		}
		if(!r && b->err)
			r = LG_E_NOMEM;
	}
	if(r){
		lg_err_note(e->lg, r, "export job");
		e->phase = P_DONE;
		return r;
	}
	*more = 1;
	return LG_OK;
}
