#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "delta.h"
#include "graph_int.h"
#include "ingest.h"
#include "jsb.h"
#include "keys.h"
#include "lgutil.h"
#include "merge.h"

typedef struct {
	lg_graph_txn_t txn;
	ids_t nodes, edges;
	int meta;
	const lg_strid_t *keys; // the property keys that count, sorted; NULL: every key
	size_t nk;
} scan_t;

// does a change to property `key` count
static int key_counts(const scan_t *s, lg_strid_t key){
	if(!s->keys)
		return 1;
	size_t lo = 0, hi = s->nk;
	while(lo < hi){
		size_t mid = lo + (hi - lo) / 2;
		if(s->keys[mid] < key)
			lo = mid + 1;
		else
			hi = mid;
	}
	return lo < s->nk && s->keys[lo] == key;
}

#define MAX_DEPTH 256

// marks the node/edge/graph that owns an entry touched by a property change
static lg_err_t touch_owner(scan_t *s, lg_entry_t *e){
	for(int depth = 0; depth < MAX_DEPTH; depth++){
		switch(e->rectype){
		case LG_GRAPH_NODE: ids_add(&s->nodes, e->id); lg_mem_free(e); return LG_OK;
		case LG_GRAPH_EDGE: ids_add(&s->edges, e->id); lg_mem_free(e); return LG_OK;
		case LG_GRAPH_PROP: {
			lg_logid_t pid = ((lg_prop_t *)e)->pid;
			lg_mem_free(e);
			if(!pid){
				s->meta = 1;
				return LG_OK;
			}
			e = lg_graph_entry(s->txn, pid);
			if(!e)
				return lg_graph_txn_error(s->txn) ? lg_graph_txn_error(s->txn) : LG_E_CORRUPT;
			break;
		}
		default:
			lg_mem_free(e);
			return LG_E_CORRUPT;
		}
	}
	lg_mem_free(e);
	return LG_E_CORRUPT;
}

static lg_err_t scan_entry(scan_t *s, lg_logid_t id){
	lg_entry_t *e = lg_graph_entry(s->txn, id);
	if(!e)
		return lg_graph_txn_error(s->txn) ? lg_graph_txn_error(s->txn) : LG_E_CORRUPT;
	switch(e->rectype){
	case LG_GRAPH_NODE:
		ids_add(&s->nodes, id);
		lg_mem_free(e);
		return LG_OK;
	case LG_GRAPH_EDGE:
		ids_add(&s->edges, id);
		ids_add(&s->nodes, ((lg_edge_t *)e)->src);
		ids_add(&s->nodes, ((lg_edge_t *)e)->tgt);
		lg_mem_free(e);
		return LG_OK;
	case LG_GRAPH_PROP:
		if(!key_counts(s, ((lg_prop_t *)e)->key)){
			lg_mem_free(e); // the owner is not looked up
			return LG_OK;
		}
		return touch_owner(s, e);
	case LG_GRAPH_DELETION: {
		lg_entry_t *t = lg_graph_entry(s->txn, e->next);
		lg_mem_free(e);
		if(!t)
			return lg_graph_txn_error(s->txn) ? lg_graph_txn_error(s->txn) : LG_E_CORRUPT;
		if(t->rectype == LG_GRAPH_NODE){
			ids_add(&s->nodes, t->id);
			// the edges the node had just before the deletion record, those made earlier in its own txn included
			lg_graph_iter_t it = lg_graph_node_edges_before(s->txn, (lg_node_t *)t, id);
			if(!it){
				lg_mem_free(t);
				return lg_graph_txn_error(s->txn) ? lg_graph_txn_error(s->txn) : LG_E_NOMEM;
			}
			lg_entry_t *c;
			while((c = lg_graph_iter_next(it))){
				if(c->next == id)
					ids_add(&s->edges, c->id);
				lg_mem_free(c);
			}
			lg_graph_iter_close(it);
			lg_mem_free(t);
			return lg_graph_txn_error(s->txn);
		}
		if(t->rectype == LG_GRAPH_EDGE){
			ids_add(&s->edges, t->id);
			lg_mem_free(t);
			return LG_OK;
		}
		if(t->rectype == LG_GRAPH_PROP && !key_counts(s, ((lg_prop_t *)t)->key)){
			lg_mem_free(t);
			return LG_OK;
		}
		return touch_owner(s, t);
	}
	}
	lg_mem_free(e);
	return LG_E_CORRUPT;
}

// ---- output ----

static lg_err_t add_props(lg_graph_txn_t txn, lg_jbuf_t *b, lg_graph_iter_t it){
	if(!it)
		return lg_graph_txn_error(txn) ? lg_graph_txn_error(txn) : LG_E_NOMEM;
	lg_err_t r = LG_OK;
	lg_entry_t *e;
	while(!r && (e = lg_graph_iter_next(it))){
		size_t kn;
		const char *k = lg_graph_string(txn, ((lg_prop_t *)e)->key, &kn);
		if(!k)
			r = lg_graph_txn_error(txn) ? lg_graph_txn_error(txn) : LG_E_CORRUPT;
		else{
			lg_w_keyn(b, k, kn);
			r = stored_prop(txn, b, (lg_prop_t *)e);
		}
		lg_mem_free(e);
	}
	lg_graph_iter_close(it);
	return r ? r : lg_graph_txn_error(txn);
}

// the state a delta reads: txn `asof` is where it ends, `before` the log position that is (the end of the last txn scanned).
// Going forward `start` is where the range began, and ids from `start` were created inside it. Going back (`rewind`) `before`
// is where the state being returned to ends and `top` is where the state the reader holds ends: ids from `before` did not
// exist in the state being returned to
typedef struct {
	lg_txnid_t asof;
	lg_logid_t start, before, top;
	int rewind;
} span_t;

// whether a touched node or edge (log id, and `next`, the entry that deleted it or 0) is gone in the state a delta ends at, and
// whether the reader never held it, so there is nothing to say about it
static void fate(const span_t *sp, lg_logid_t id, lg_logid_t next, int *deleted, int *skip){
	const int gone = next && next < sp->before;
	if(sp->rewind){
		*deleted = gone || id >= sp->before;
		*skip = id >= sp->before && next && next < sp->top;
	}else{
		*deleted = gone;
		*skip = gone && id >= sp->start;
	}
}

// one node as an object at txn `asof` (0 = latest); a deleted one is only its $ID and key
static lg_err_t put_node(lg_graph_txn_t txn, lg_jbuf_t *b, lg_node_t *n, lg_logid_t id, lg_txnid_t asof, int deleted){
	lg_jbuf_byte(b, JSB_OBJ);
	lg_w_keyn(b, "$ID", 3);
	lg_w_u64(b, id);
	lg_err_t r = add_keys(txn, b, 0, n->key);
	if(!r && !deleted){
		r = add_props(txn, b, lg_graph_node_props(txn, n, asof));
		if(!r)
			r = add_stamp(txn, b, (lg_entry_t *)n, asof);
	}
	lg_jbuf_byte(b, JSB_OBJ_END);
	return r;
}

// one edge as an object, as put_node; a deleted one is only its $ID
static lg_err_t put_edge(lg_graph_txn_t txn, lg_jbuf_t *b, lg_edge_t *e, lg_logid_t id, lg_txnid_t asof, int deleted){
	lg_err_t r = LG_OK;
	lg_jbuf_byte(b, JSB_OBJ);
	lg_w_keyn(b, "$ID", 3);
	lg_w_u64(b, id);
	if(!deleted){
		r = add_keys(txn, b, 1, e->key);
		lg_w_keyn(b, "$srcID", 6);
		lg_w_u64(b, e->src);
		lg_w_keyn(b, "$tgtID", 6);
		lg_w_u64(b, e->tgt);
		if(!r)
			r = add_props(txn, b, lg_graph_edge_props(txn, e, asof));
		if(!r)
			r = add_stamp(txn, b, (lg_entry_t *)e, asof);
	}
	lg_jbuf_byte(b, JSB_OBJ_END);
	return r;
}

static lg_err_t emit_node(lg_graph_txn_t txn, lg_jbuf_t *b, lg_logid_t id, const span_t *sp){
	lg_node_t *n = lg_graph_node(txn, id);
	if(!n)
		return lg_graph_txn_error(txn) ? lg_graph_txn_error(txn) : LG_E_CORRUPT;
	int deleted, skip;
	fate(sp, id, n->next, &deleted, &skip);
	lg_err_t r = LG_OK;
	if(!skip){
		lg_jbuf_byte(b, JSB_ARR);
		lg_w_u64(b, LG_DELTA_NODE | (deleted ? LG_DELTA_DELETED : 0));
		r = put_node(txn, b, n, id, sp->asof, deleted);
		lg_jbuf_byte(b, JSB_ARR_END);
	}
	lg_mem_free(n);
	return r;
}

static lg_err_t emit_edge(lg_graph_txn_t txn, lg_jbuf_t *b, lg_logid_t id, const span_t *sp){
	lg_edge_t *e = lg_graph_edge(txn, id);
	if(!e)
		return lg_graph_txn_error(txn) ? lg_graph_txn_error(txn) : LG_E_CORRUPT;
	int deleted, skip;
	fate(sp, id, e->next, &deleted, &skip);
	lg_err_t r = LG_OK;
	if(!skip){
		lg_jbuf_byte(b, JSB_ARR);
		lg_w_u64(b, LG_DELTA_EDGE | (deleted ? LG_DELTA_DELETED : 0));
		r = put_edge(txn, b, e, id, sp->asof, deleted);
		lg_jbuf_byte(b, JSB_ARR_END);
	}
	lg_mem_free(e);
	return r;
}

// [0, {"meta": <merge body>, "remove": [<paths>]}]: what turns the meta view (lg_job_meta_view) as of `from` into the one as of
// `to`, either way in time: the diff of the stored meta, with the new "$updateID" and "$last_modified" in the body (or
// "$last_modified" removed, going back to before the first meta). Nothing when the meta's version is the same (a change to the
// config alone, or none at all)
static lg_err_t meta_item(lg_graph_txn_t txn, lg_txnid_t from, lg_txnid_t to, lg_jbuf_t *items){
	const lg_txnid_t tf = lg_job_meta_update_id(txn, from), tt = lg_job_meta_update_id(txn, to);
	if(tf == tt)
		return lg_graph_txn_error(txn);
	lg_jbuf_t a = { 0 }, b = { 0 }, set = { 0 }, rm = { 0 };
	lg_err_t r = lg_job_meta_get(txn, from, &a);
	if(!r)
		r = lg_job_meta_get(txn, to, &b);
	if(!r)
		r = lg_value_diff(a.p, a.n, b.p, b.n, &set, &rm);
	if(!r && !tt){
		lg_jbuf_byte(&rm, JSB_ARR);
		lg_w_str(&rm, "$last_modified", 14);
		lg_jbuf_byte(&rm, JSB_ARR_END);
	}
	if(!r && !(r = set.err || rm.err ? LG_E_NOMEM : LG_OK)){
		lg_jbuf_byte(items, JSB_ARR);
		lg_w_u64(items, 0);
		lg_jbuf_byte(items, JSB_OBJ);
		lg_w_keyn(items, "meta", 4);
		lg_jbuf_byte(items, JSB_OBJ);
		lg_w_keyn(items, "$updateID", 9);
		lg_w_u64(items, tt);
		if(tt){
			lg_w_keyn(items, "$last_modified", 14);
			lg_w_stamp(items, lg_graph_txn_stamp(txn, tt));
		}
		lg_jbuf_add(items, set.p + 1, set.n - 2); // the diff's members
		lg_jbuf_byte(items, JSB_OBJ_END);
		lg_w_keyn(items, "remove", 6);
		lg_jbuf_byte(items, JSB_ARR);
		lg_jbuf_add(items, rm.p, rm.n);
		lg_jbuf_byte(items, JSB_ARR_END);
		lg_jbuf_byte(items, JSB_OBJ_END);
		lg_jbuf_byte(items, JSB_ARR_END);
	}
	lg_jbuf_free(&a);
	lg_jbuf_free(&b);
	lg_jbuf_free(&set);
	lg_jbuf_free(&rm);
	return r;
}

lg_err_t lg_delta(lg_graph_txn_t txn, lg_txnid_t pos, lg_txnid_t stop, size_t limit, unsigned with, lg_jbuf_t *items, lg_txnid_t *next_pos, int *more){
	scan_t s = { .txn = txn };
	const lg_txnid_t latest = lg_graph_txn_next_id(txn);
	lg_txnid_t first = pos < 1 ? 1 : pos, end = latest;
	if(first > latest)
		first = latest;
	if(stop && stop < end - 1)
		end = stop + 1;
	const int rewind = end < first;
	lg_err_t r = lg_graph_txn_error(txn);
	span_t sp = { .asof = first, .rewind = rewind };
	if(!limit)
		limit = LG_DELTA_LIMIT;
	*more = 0;
	if(!r && first == end){
		*next_pos = end;
		return LG_OK;
	}
	while(!r && (rewind ? sp.asof > end : sp.asof < end)){
		lg_logid_t from, to;
		const lg_txnid_t t = rewind ? sp.asof - 1 : sp.asof; // the txn this round reads
		if((r = lg_graph_txn_log_range(txn, t, &from, &to)))
			break;
		if(sp.asof == first){
			sp.start = from;
			sp.top = to;
		}
		for(lg_logid_t id = from; !r && id < to; id++)
			r = scan_entry(&s, id);
		sp.asof = rewind ? t : t + 1;
		sp.before = rewind ? from : to;
		if(r || s.nodes.err || s.edges.err)
			break;
		if(s.nodes.n + s.edges.n >= limit){
			ids_compact(&s.nodes);
			ids_compact(&s.edges);
			if(s.nodes.n + s.edges.n >= limit)
				break;
		}
	}
	if(!r)
		r = s.nodes.err ? s.nodes.err : s.edges.err;
	if(!r){
		*next_pos = sp.asof;
		*more = rewind ? sp.asof > end : sp.asof < end;
		ids_compact(&s.nodes);
		ids_compact(&s.edges);
		if(s.meta && (with & LG_DELTA_WITH_META))
			r = meta_item(txn, first, sp.asof, items);
		for(size_t i = 0; !r && i < s.nodes.n; i++)
			r = emit_node(txn, items, s.nodes.p[i], &sp);
		for(size_t i = 0; !r && i < s.edges.n; i++)
			r = emit_edge(txn, items, s.edges.p[i], &sp);
		if(!r && items->err)
			r = LG_E_NOMEM;
	}
	free(s.nodes.p);
	free(s.edges.p);
	return r;
}

// ---- writes: the log entry by entry ----

typedef struct { lg_graph_txn_t txn; lg_jbuf_t *b; lg_txnid_t at; size_t n; } writes_t;

static void rec_open(writes_t *w, const char *op, const char *kind){
	lg_jbuf_byte(w->b, JSB_OBJ);
	lg_w_key(w->b, "$txn");
	lg_w_u64(w->b, w->at);
	lg_w_key(w->b, "$op");
	lg_w_cstr(w->b, op);
	lg_w_key(w->b, "$kind");
	lg_w_cstr(w->b, kind);
	w->n++;
}

static lg_err_t rec_node(writes_t *w, const char *op, lg_node_t *n){
	rec_open(w, op, "node");
	lg_w_key(w->b, "$ID");
	lg_w_u64(w->b, n->id);
	lg_err_t r = add_keys(w->txn, w->b, 0, n->key);
	lg_jbuf_byte(w->b, JSB_OBJ_END);
	return r;
}

static lg_err_t rec_edge(writes_t *w, const char *op, lg_edge_t *e, lg_logid_t cascade){
	rec_open(w, op, "edge");
	lg_w_key(w->b, "$ID");
	lg_w_u64(w->b, e->id);
	lg_w_key(w->b, "$srcID");
	lg_w_u64(w->b, e->src);
	lg_w_key(w->b, "$tgtID");
	lg_w_u64(w->b, e->tgt);
	if(cascade){
		lg_w_key(w->b, "$cascade");
		lg_w_u64(w->b, cascade);
	}
	lg_err_t r = add_keys(w->txn, w->b, 1, e->key);
	lg_jbuf_byte(w->b, JSB_OBJ_END);
	return r;
}

// one property version: the node or edge it belongs to, its path from there (outermost key first) and its value
// (graph-level properties, which hold the access roles and settings, are not listed)
static lg_err_t rec_prop(writes_t *w, const char *op, lg_prop_t *p){
	lg_strid_t path[MAX_DEPTH];
	size_t np = 0;
	lg_entry_t *owner = NULL;
	lg_prop_t *cur = p;
	lg_err_t r = LG_OK;
	while(!r && !owner){
		if(np == MAX_DEPTH){
			r = LG_E_CORRUPT;
			break;
		}
		path[np++] = cur->key;
		if(!cur->pid)
			break;
		lg_entry_t *up = lg_graph_entry(w->txn, cur->pid);
		if(cur != p)
			lg_mem_free(cur);
		if(!up){
			r = lg_graph_txn_error(w->txn) ? lg_graph_txn_error(w->txn) : LG_E_CORRUPT;
			cur = NULL;
			break;
		}
		if(up->rectype == LG_GRAPH_NODE || up->rectype == LG_GRAPH_EDGE){
			owner = up;
			cur = NULL;
		}else if(up->rectype == LG_GRAPH_PROP)
			cur = (lg_prop_t *)up;
		else{
			lg_mem_free(up);
			cur = NULL;
			r = LG_E_CORRUPT;
		}
	}
	if(!r && owner){
		rec_open(w, op, "prop");
		lg_w_key(w->b, "$ID");
		lg_w_u64(w->b, owner->id);
		lg_w_key(w->b, "$on");
		lg_w_cstr(w->b, owner->rectype == LG_GRAPH_NODE ? "node" : "edge");
		lg_w_key(w->b, "$path");
		lg_jbuf_byte(w->b, JSB_ARR);
		for(size_t i = np; !r && i-- > 0;){
			size_t kn;
			const char *k = lg_graph_string(w->txn, path[i], &kn);
			if(!k)
				r = lg_graph_txn_error(w->txn) ? lg_graph_txn_error(w->txn) : LG_E_CORRUPT;
			else
				lg_w_str(w->b, k, kn);
		}
		lg_jbuf_byte(w->b, JSB_ARR_END);
		lg_w_key(w->b, "$value");
		if(!r)
			r = stored_prop(w->txn, w->b, p);
		lg_jbuf_byte(w->b, JSB_OBJ_END);
	}
	if(cur && cur != p)
		lg_mem_free(cur);
	lg_mem_free(owner);
	return r;
}

static lg_err_t write_deletion(writes_t *w, lg_logid_t id, lg_entry_t *del){
	lg_entry_t *t = lg_graph_entry(w->txn, del->next);
	if(!t)
		return lg_graph_txn_error(w->txn) ? lg_graph_txn_error(w->txn) : LG_E_CORRUPT;
	lg_err_t r;
	switch(t->rectype){
	case LG_GRAPH_NODE: {
		r = rec_node(w, "delete", (lg_node_t *)t);
		// the edges the node had when it was deleted, those the same txn made included
		lg_graph_iter_t it = r ? NULL : lg_graph_node_edges_before(w->txn, (lg_node_t *)t, id);
		if(!r && !it){
			r = lg_graph_txn_error(w->txn) ? lg_graph_txn_error(w->txn) : LG_E_NOMEM;
			break;
		}
		lg_entry_t *c;
		while(it && !r && (c = lg_graph_iter_next(it))){
			if(c->next == id)
				r = rec_edge(w, "delete", (lg_edge_t *)c, t->id);
			lg_mem_free(c);
		}
		if(it)
			lg_graph_iter_close(it);
		if(!r)
			r = lg_graph_txn_error(w->txn);
		break;
	}
	case LG_GRAPH_EDGE:
		r = rec_edge(w, "delete", (lg_edge_t *)t, 0);
		break;
	case LG_GRAPH_PROP:
		r = rec_prop(w, "delete", (lg_prop_t *)t);
		break;
	default:
		r = LG_E_CORRUPT;
	}
	lg_mem_free(t);
	return r;
}

static lg_err_t write_entry(writes_t *w, lg_logid_t id){
	lg_entry_t *e = lg_graph_entry(w->txn, id);
	if(!e)
		return lg_graph_txn_error(w->txn) ? lg_graph_txn_error(w->txn) : LG_E_CORRUPT;
	lg_err_t r;
	switch(e->rectype){
	case LG_GRAPH_NODE: r = rec_node(w, "add", (lg_node_t *)e); break;
	case LG_GRAPH_EDGE: r = rec_edge(w, "add", (lg_edge_t *)e, 0); break;
	case LG_GRAPH_PROP: r = rec_prop(w, "set", (lg_prop_t *)e); break;
	case LG_GRAPH_DELETION: r = write_deletion(w, id, e); break;
	default: r = LG_E_CORRUPT;
	}
	lg_mem_free(e);
	return r;
}

lg_err_t lg_writes(lg_graph_txn_t txn, lg_txnid_t pos, lg_txnid_t to, size_t limit, lg_jbuf_t *items, lg_txnid_t *next_pos, int *more){
	writes_t w = { .txn = txn, .b = items };
	const lg_txnid_t end = lg_graph_txn_next_id(txn), stop = to && to < end ? to : end;
	lg_txnid_t t = pos < 1 ? 1 : pos;
	lg_err_t r = lg_graph_txn_error(txn);
	if(!limit)
		limit = LG_WRITES_LIMIT;
	while(!r && t < stop && w.n < limit){
		lg_logid_t from, upto;
		if((r = lg_graph_txn_log_range(txn, t, &from, &upto)))
			break;
		w.at = t;
		for(lg_logid_t id = from; !r && id < upto; id++)
			r = write_entry(&w, id);
		t++;
	}
	if(!r && items->err)
		r = LG_E_NOMEM;
	*next_pos = t < stop ? t : stop;
	*more = t < stop;
	return r;
}

lg_err_t lg_touched(lg_graph_txn_t txn, uint64_t from, uint64_t to, uint64_t **nodes, size_t *nn, uint64_t **edges, size_t *ne){
	return lg_touched_keys(txn, from, to, NULL, 0, nodes, nn, edges, ne);
}

lg_err_t lg_touched_keys(lg_graph_txn_t txn, uint64_t from, uint64_t to, const lg_strid_t *keys, size_t nk, uint64_t **nodes, size_t *nn,
                         uint64_t **edges, size_t *ne){
	scan_t s = { .txn = txn, .keys = keys, .nk = nk };
	lg_logid_t end = lg_graph_log_next_id(txn);
	if(to && to < end)
		end = to;
	lg_err_t r = lg_graph_txn_error(txn);
	for(lg_logid_t id = from < 1 ? 1 : from; !r && id < end; id++)
		r = scan_entry(&s, id);
	if(!r)
		r = s.nodes.err ? s.nodes.err : s.edges.err;
	if(r){
		free(s.nodes.p);
		free(s.edges.p);
		return r;
	}
	ids_compact(&s.nodes);
	ids_compact(&s.edges);
	*nodes = s.nodes.p;
	*nn = s.nodes.n;
	*edges = s.edges.p;
	*ne = s.edges.n;
	return LG_OK;
}

lg_err_t lg_render_object(lg_graph_txn_t txn, lg_logid_t id, lg_txnid_t asof, lg_jbuf_t *b){
	lg_entry_t *e = lg_graph_entry(txn, id);
	if(!e)
		return lg_graph_txn_error(txn) ? lg_graph_txn_error(txn) : LG_E_NOT_FOUND;
	lg_err_t r;
	if(e->rectype == LG_GRAPH_NODE)
		r = put_node(txn, b, (lg_node_t *)e, id, asof, 0);
	else if(e->rectype == LG_GRAPH_EDGE)
		r = put_edge(txn, b, (lg_edge_t *)e, id, asof, 0);
	else
		r = LG_E_NOT_FOUND;
	lg_mem_free(e);
	return r ? r : b->err ? LG_E_NOMEM : LG_OK;
}
