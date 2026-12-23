#include <inttypes.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "flow_int.h"
#include "lg_error_int.h"
#include "graph_int.h"
#include "graph_sys.h"
#include "ingest.h"
#include "jwalk.h"
#include "keys.h"
#include "lgutil.h"
#include "merge.h"

/* bodies at least this big get their values >= M bytes indexed (N size_t slots) before ingest; tunable */
#ifndef LG_INGEST_ANALYZE_MIN
#define LG_INGEST_ANALYZE_MIN 65536
#endif
#ifndef LG_INGEST_ANALYZE_M
#define LG_INGEST_ANALYZE_M 512
#endif
#define LG_INGEST_ANALYZE_N 8192

typedef struct { slice_t *p; size_t n, cap; } slices_t;

// private result: a record's $ID names a node or edge that has been deleted. The record is dropped and counted (see skip),
// never reported as an error: an adapter may well be working on records that went away after its claim.
#define GONE ((lg_err_t)LG_E__COUNT)

/* what a body may hold: a job write all of lg_ingest's members, a data write (lg_ingest_data) only chains, nodes and edges, and
 * a task result meta and graph data plus the task's own state, details, touch and timeout, which it skips */
typedef enum { FORM_JOB, FORM_DATA, FORM_TASK } form_t;

typedef struct {
	lg_graph_txn_t txn;
	lg_txnid_t base; /* the txn this body will become: a "$updateID" precondition compares against the graph as of before it */
	int enabled_set; /* the body's config gave "enabled" */
	form_t form;
	size_t skipped; /* records dropped because their $ID names a deleted node or edge */
	size_t analyze_min;
	lg_jw_t doc; /* whole document, carrying the index when ingest built one */
	lg_jw_ix_t ix;
	slices_t del_edges, del_nodes; /* the "$delete": true records of edges and nodes, applied after the writes */
} ctx_t;

static int any_of(const char *k, size_t n, const char *const *names){
	for(; *names; names++)
		if(n == strlen(*names) && !memcmp(k, *names, n))
			return 1;
	return 0;
}

// '$' names an incoming record may carry: $ID (addresses an existing entity) and the edge endpoints are identity input;
// $updateID is a precondition (see precond); $delete is a verb (see item and delete_props); $depth and $cost are
// client-writable; the other lg-generated names (stored derived properties and the lazy read-only fields) are ignored, so a
// record read back from lg can be posted again. Any other '$' name in a record is refused (LG_E_RESERVED_KEY).
static const char *const NODE_RESERVED[] = { "$ID", "$updateID", "$last_modified", "$edge_count", "$inbound_count", "$outbound_count",
	"$neighbor_count", "$edgeIDs", "$inboundIDs", "$outboundIDs", "$neighborIDs", "$neighbors", NULL };
static const char *const EDGE_RESERVED[] = { "$ID", "$src", "$tgt", "$srcID", "$tgtID", "$updateID", "$last_modified", NULL };

typedef enum { OWNER_GRAPH, OWNER_SYS, OWNER_NODE, OWNER_EDGE } owner_t; // OWNER_SYS: graph-level, the four reserved "$" keys

static lg_prop_t *prop_get(ctx_t *c, owner_t o, void *owner, const char *k, size_t kn){
	switch(o){
	case OWNER_GRAPH: case OWNER_SYS: return lg_graph_get(c->txn, (void *)k, kn, 0);
	case OWNER_NODE:  return lg_graph_node_get(c->txn, owner, (void *)k, kn, 0);
	default:          return lg_graph_edge_get(c->txn, owner, (void *)k, kn, 0);
	}
}

static lg_prop_t *prop_set(ctx_t *c, owner_t o, void *owner, const char *k, size_t kn, uint8_t *v, size_t vn){
	switch(o){
	case OWNER_GRAPH: return lg_graph_set(c->txn, (void *)k, kn, v, vn);
	case OWNER_SYS:   return lg_graph_sys_set(c->txn, (void *)k, kn, v, vn);
	case OWNER_NODE:
		return lg_graph_sys_entity_key(k, kn) ? lg_graph_sys_entity_set(c->txn, owner, (void *)k, kn, v, vn) : lg_graph_node_set(c->txn, owner, (void *)k, kn, v, vn);
	default:
		return lg_graph_sys_entity_key(k, kn) ? lg_graph_sys_entity_set(c->txn, owner, (void *)k, kn, v, vn) : lg_graph_edge_set(c->txn, owner, (void *)k, kn, v, vn);
	}
}

// a pointer-returning call came back NULL: the transaction's sticky error, else (when the NULL is a failure, dflt != LG_OK)
// the argument failure it recorded. With dflt LG_OK the NULL may be a plain miss, which leaves last_error alone, so a
// stale one must not be read as its cause.
static lg_err_t why(ctx_t *c, lg_err_t dflt){
	lg_err_t e = lg_graph_txn_error(c->txn);
	if(!e && dflt)
		e = lg_graph_txn_last_error(c->txn);
	return e ? e : dflt;
}

// merge `val` into the property's current value
static lg_err_t put(ctx_t *c, owner_t o, void *owner, const uint8_t *k, size_t kn, slice_t val){
	lg_jbuf_t add = { 0 };
	uint8_t *merged = NULL;
	size_t mlen = 0;
	lg_err_t r = slice_doc(&add, val.p, val.n);
	if(!r){
		lg_prop_t *cur = prop_get(c, o, owner, (const char *)k, kn);
		if(!cur)
			r = lg_graph_txn_error(c->txn); // a miss leaves no error

		if(!r){
			lg_pv_t oldv = { NULL, 0, NULL };
			if(cur)
				r = lg_graph_prop_value(c->txn, cur, &oldv);
			if(!r)
			{
				const uint8_t *old = oldv.p;
				const size_t olen = oldv.n;
				char name[64]; // path prefix for the error detail; the "$" of a reserved key is not shown
				const uint8_t *nk = o == OWNER_SYS ? k + 1 : k;
				size_t nn = o == OWNER_SYS ? kn - 1 : kn;
				snprintf(name, sizeof name, "%.*s", (int)nn, (const char *)nk);
				r = lg_value_merge_key(lg_graph_lg(lg_graph_txn_graph(c->txn)), name, old, olen, add.p, add.n, &merged, &mlen);
			}
			lg_graph_pv_free(&oldv);
			lg_mem_free(cur);
		}
		if(!r){
			lg_prop_t *p = prop_set(c, o, owner, (const char *)k, kn, merged, mlen);
			if(p)
				lg_mem_free(p);
			else
				r = why(c, LG_E_INTERNAL);
		}
	}
	free(add.p);
	lg_mem_free(merged);
	return r;
}

typedef struct {
	slice_t id, src, tgt, del;
	uint64_t uid;
	int has_id, has_src, has_tgt, has_del, has_uid;
	slice_t kv[LG_KEYS_MAX]; // the identity fields, by schema position
	int has_k[LG_KEYS_MAX];
} fields_t;

static lg_err_t bad_record(const ctx_t *c, const char *what);

static lg_err_t scan_fields(const ctx_t *c, slice_t obj, int edges, fields_t *f, const lg_keyfield_t *fl, size_t nk){
	memset(f, 0, sizeof *f);
	if(obj.p[0] != JSB_OBJ)
		return bad_record(c, edges ? "an edge record must be an object" : "a node record must be an object");
	lg_jw_t w = lg_jw_sub(&c->doc, obj.p + 1, obj.p + obj.n);
	const uint8_t *k, *v;
	size_t kn, vn;
	int r;
	while((r = lg_jw_member(&w, &k, &kn, &v, &vn)) > 0){
		slice_t s = { v, vn };
		if(KEY_IS(k, kn, "$ID")){ f->id = s; f->has_id = 1; continue; }
		if(KEY_IS(k, kn, "$delete")){ f->del = s; f->has_del = 1; continue; }
		if(KEY_IS(k, kn, "$updateID")){
			if(u64_parse(v, vn, UINT64_MAX, &f->uid)){
				lg_set_error(lg_graph_lg(lg_graph_txn_graph(c->txn)), LG_E_BAD_ARG, "$updateID is not a valid ID");
				return LG_E_BAD_ARG;
			}
			f->has_uid = 1;
			continue;
		}
		if(edges){
			if(KEY_IS(k, kn, "$src")){ f->src = s; f->has_src = 1; continue; }
			if(KEY_IS(k, kn, "$tgt")){ f->tgt = s; f->has_tgt = 1; continue; }
		}
		for(size_t i = 0; i < nk; i++){
			if(kn == fl[i].nlen && !memcmp(k, fl[i].name, kn)){
				f->kv[i] = s;
				f->has_k[i] = 1;
				break;
			}
		}
	}
	return r < 0 ? LG_E_BAD_ARG : 0;
}

// the identity values for resolve: absent or JSON null is null, allowed only for a nullable field. Each value's type is
// checked against the schema here, with a message, so a write, a lookup, a deletion and a precondition refuse it alike (the
// core's own check is the backstop).
static lg_err_t key_vals(ctx_t *c, const fields_t *f, int edges, const lg_keyfield_t *fl, size_t nk, lg_jbuf_t *bufs, lg_keyval_t *kv){
	for(size_t i = 0; i < nk; i++){
		char what[160];
		const int nm = (int)(fl[i].nlen < 64 ? fl[i].nlen : 64);
		if(!f->has_k[i] || f->kv[i].p[0] == JSB_NULL){
			if(!fl[i].nullable){
				snprintf(what, sizeof what, "%s record needs its key field \"%.*s\" (or an $ID)", edges ? "an edge" : "a node", nm,
				         (const char *)fl[i].name);
				return bad_record(c, what);
			}
			kv[i] = (lg_keyval_t){ NULL, 0 };
			continue;
		}
		const uint8_t t = f->kv[i].p[0];
		if(fl[i].code == 's' ? t != JSB_STR : fl[i].code == 'b' ? t != JSB_TRUE && t != JSB_FALSE : t != JSB_NUM){
			snprintf(what, sizeof what, "key field \"%.*s\" must be %s%s", nm, (const char *)fl[i].name,
			         fl[i].code == 's' ? "a string" : fl[i].code == 'b' ? "true or false" : "a number", fl[i].nullable ? " or null" : "");
			return bad_record(c, what);
		}
		lg_err_t r = slice_doc(&bufs[i], f->kv[i].p, f->kv[i].n);
		if(r)
			return r;
		kv[i] = (lg_keyval_t){ bufs[i].p, bufs[i].n };
	}
	return LG_OK;
}

static lg_err_t bad_record(const ctx_t *c, const char *what){
	lg_set_error(lg_graph_lg(lg_graph_txn_graph(c->txn)), LG_E_BAD_ARG, "%s", what);
	return LG_E_BAD_ARG;
}

// a record dropped for naming a deleted entity by $ID counts for the sender; anything else passes through
static lg_err_t skip(ctx_t *c, lg_err_t r){
	if(r != GONE)
		return r;
	c->skipped++;
	return LG_OK;
}

// Removes what one entry of a "$delete" list names from the record's owner. An entry is a property name, or a path: an array
// whose first element is the property, then object members to descend through, and last either a member of an object or an entry of
// a set. Something not there is left alone. `path` is the content of the entry's array (a bare name is its own one-element path).
static lg_err_t remove_path(ctx_t *c, owner_t o, void *owner, const uint8_t *path, const uint8_t *end){
	lg_jw_t w = { path, end, NULL };
	slice_t name;
	if(!lg_jw_value(&w, &name.p, &name.n))
		return LG_E_BAD_ARG;
	const char *k = (const char *)name.p + 1;
	const size_t kn = name.n - 1;
	if(w.p >= w.end){
		if(o == OWNER_NODE)
			lg_graph_node_unset(c->txn, owner, k, kn);
		else
			lg_graph_edge_unset(c->txn, owner, k, kn);
		return LG_OK;
	}
	lg_prop_t *cur = prop_get(c, o, owner, k, kn);
	if(!cur)
		return lg_graph_txn_error(c->txn); // a miss leaves no error
	lg_pv_t oldv = { NULL, 0, NULL };
	uint8_t *res = NULL;
	size_t rn = 0;
	lg_err_t r = lg_graph_prop_value(c->txn, cur, &oldv);
	if(!r)
		r = lg_value_remove(lg_graph_lg(lg_graph_txn_graph(c->txn)), oldv.p, oldv.n, w.p, (size_t)(w.end - w.p), &res, &rn);
	lg_graph_pv_free(&oldv);
	lg_mem_free(cur);
	if(!r && res){
		lg_prop_t *p = prop_set(c, o, owner, k, kn, res, rn);
		if(p)
			lg_mem_free(p);
		else
			r = why(c, LG_E_INTERNAL);
	}
	lg_mem_free(res);
	return r;
}

// One entry of a "$delete" list, checked: a name, or a path whose first element is a name, then member names, and last a
// member name or a set entry. *path/*pend is what lg_value_remove takes (a bare name is its own one-element path), *name the first
// element's slice.
static lg_err_t delete_entry(ctx_t *c, slice_t s, const uint8_t **path, const uint8_t **pend, slice_t *name){
	static const char shape[] = "$delete: a list holds property names and paths: [\"name\", [\"name\", \"member\", ..., entry]]";
	*path = s.p;
	*pend = s.p + s.n;
	if(s.p[0] == JSB_ARR){
		*path = s.p + 1;
		*pend = s.p + s.n - 1;
	}else if(s.p[0] != JSB_STR){
		return bad_record(c, shape);
	}
	lg_jw_t e = { *path, *pend, NULL };
	if(*path == *pend || !lg_jw_value(&e, &name->p, &name->n) || name->p[0] != JSB_STR)
		return bad_record(c, shape);
	while(e.p < e.end){ // all but the last element name object members; the last is a member or a set entry
		slice_t x;
		if(!lg_jw_value(&e, &x.p, &x.n) || x.p[0] == JSB_ARR || x.p[0] == JSB_OBJ || (e.p < e.end && x.p[0] != JSB_STR))
			return bad_record(c, shape);
	}
	return LG_OK;
}

// "$delete": [entry, ...] removes properties of the record's owner. It runs after the record's own writes, so a property the
// record also sets is refused: JSON members have no order to say which wins. `members` walks the record's members; a '$' name or
// a key field is no property to remove.
static lg_err_t delete_props(ctx_t *c, owner_t o, void *owner, slice_t list, lg_jw_t members, const lg_keyfield_t *fl, size_t nfl){
	lg_jw_t w = lg_jw_sub(&c->doc, list.p + 1, list.p + list.n);
	lg_err_t r = LG_OK;
	while(!r && w.p < w.end && *w.p != JSB_ARR_END){
		slice_t s, name;
		const uint8_t *path, *pend;
		if(!lg_jw_value(&w, &s.p, &s.n))
			return LG_E_BAD_ARG;
		if((r = delete_entry(c, s, &path, &pend, &name)))
			return r;
		const char *k = (const char *)name.p + 1;
		const size_t kn = name.n - 1;
		if(kn && *k == '$'){
			lg_set_error(lg_graph_lg(lg_graph_txn_graph(c->txn)), LG_E_RESERVED_KEY, "$delete: property \"%.*s\" is reserved", (int)kn, k);
			return LG_E_RESERVED_KEY;
		}
		for(size_t i = 0; i < nfl; i++)
			if(kn == fl[i].nlen && !memcmp(k, fl[i].name, kn))
				return bad_record(c, "$delete names a key field, which is no property");
		lg_jw_t m = members;
		const uint8_t *mk, *mv;
		size_t mkn, mvn;
		while(lg_jw_member(&m, &mk, &mkn, &mv, &mvn) > 0)
			if(mkn == kn && !memcmp(mk, k, kn))
				return bad_record(c, "a property is both set and named in $delete");
		r = remove_path(c, o, owner, path, pend);
	}
	return r ? r : lg_graph_txn_error(c->txn);
}

static lg_err_t props(ctx_t *c, owner_t o, void *owner, slice_t obj){
	const char *const *reserved = o == OWNER_NODE ? NODE_RESERVED : EDGE_RESERVED;
	const lg_keyfield_t *fl;
	const size_t nfl = lg_graph_key_fields(c->txn, o == OWNER_EDGE, &fl);
	lg_jbuf_t uniq = { 0 };
	if(lg_obj_dedupe_top(&uniq, obj.p, obj.n)){ // a key repeated in the record: the last value wins, not a merge
		free(uniq.p);
		return LG_E_NOMEM;
	}
	if(uniq.n)
		obj = (slice_t){ uniq.p, uniq.n };
	// a deduped copy is not the document the index describes, so it is walked without one
	lg_jw_t w = uniq.n ? (lg_jw_t){ obj.p + 1, obj.p + obj.n, NULL } : lg_jw_sub(&c->doc, obj.p + 1, obj.p + obj.n);
	const lg_jw_t first = w;
	slice_t del = { 0 };
	const uint8_t *k, *v;
	size_t kn, vn;
	int r;
	lg_err_t err = LG_OK;
	while(!err && (r = lg_jw_member(&w, &k, &kn, &v, &vn)) > 0){
		if(any_of((const char *)k, kn, reserved))
			continue;
		if(KEY_IS(k, kn, "$delete")){
			if(v[0] == JSB_ARR)
				del = (slice_t){ v, vn };
			else if(v[0] != JSB_FALSE)
				err = bad_record(c, v[0] == JSB_TRUE ? "$delete: true applies to a record of nodes or edges, not to a chain or a $src/$tgt" : "$delete must be true, false or a list of properties to remove");
			continue;
		}
		if(KEY_IS(k, kn, "$depth") || KEY_IS(k, kn, "$cost")){
			const int depth = KEY_IS(k, kn, "$depth");
			if(depth != (o == OWNER_NODE)){
				err = bad_record(c, depth ? "$depth belongs on nodes, not edges" : "$cost belongs on edges, not nodes");
				continue;
			}
			if(!lg_json_non_negative(v, vn)){
				err = bad_record(c, depth ? "$depth must be a non-negative number" : "$cost must be a non-negative number");
				continue;
			}
			err = put(c, o, owner, k, kn, (slice_t){ v, vn });
			continue;
		}
		size_t i = 0;
		while(i < nfl && !(kn == fl[i].nlen && !memcmp(k, fl[i].name, kn)))
			i++;
		if(i < nfl)
			continue;
		if(kn && k[0] == '$'){
			lg_set_error(lg_graph_lg(lg_graph_txn_graph(c->txn)), LG_E_RESERVED_KEY,
			             "property \"%.*s\" is reserved: a name starting with $ belongs to lg", (int)kn, (const char *)k);
			err = LG_E_RESERVED_KEY;
			continue;
		}
		err = put(c, o, owner, k, kn, (slice_t){ v, vn });
	}
	if(!err && r < 0)
		err = LG_E_BAD_ARG;
	if(!err && del.p)
		err = delete_props(c, o, owner, del, first, fl, nfl);
	free(uniq.p);
	return err;
}

// the live entity of the given kind that $ID names; GONE when it names one that has been deleted. An ID that names no
// entity of that kind at all is an error: it can only be a mistake.
static lg_err_t live(ctx_t *c, slice_t id, int rectype, lg_entry_t **out){
	lg_logid_t n;
	if(u64_parse(id.p, id.n, UINT64_MAX, &n) || !n)
		return bad_record(c, "$ID is not a valid ID");
	lg_entry_t *e = lg_graph_entry(c->txn, n);
	if(!e){
		if(lg_graph_txn_error(c->txn))
			return lg_graph_txn_error(c->txn);
		return bad_record(c, rectype == LG_GRAPH_NODE ? "$ID names no such node" : "$ID names no such edge");
	}
	if(e->rectype != rectype){
		lg_mem_free(e);
		return bad_record(c, rectype == LG_GRAPH_NODE ? "$ID names no such node" : "$ID names no such edge");
	}
	if(e->next){
		lg_mem_free(e);
		return GONE;
	}
	*out = e;
	return LG_OK;
}

// $ID given along with identity fields: they must name that same entity
static lg_err_t agree(ctx_t *c, const fields_t *f, const lg_keyfield_t *fl, size_t nk, int edges, lg_entry_t *e){
	int any = 0;
	for(size_t i = 0; i < nk; i++)
		any |= f->has_k[i];
	if(!any)
		return LG_OK;
	lg_jbuf_t bufs[LG_KEYS_MAX] = { { 0 } };
	lg_keyval_t kv[LG_KEYS_MAX];
	for(size_t i = 0; i < nk; i++)
		if(!fl[i].nullable && (!f->has_k[i] || f->kv[i].p[0] == JSB_NULL))
			return bad_record(c, "$ID given with an incomplete set of key fields");
	lg_err_t r = key_vals(c, f, edges, fl, nk, bufs, kv);
	if(!r){
		lg_entry_t *found;
		if(!edges)
			found = (lg_entry_t *)lg_graph_node_lookup(c->txn, kv, nk, 0);
		else{
			lg_node_t *s = (lg_node_t *)lg_graph_entry(c->txn, ((lg_edge_t *)e)->src), *t = (lg_node_t *)lg_graph_entry(c->txn, ((lg_edge_t *)e)->tgt);
			found = (lg_entry_t *)(s && t ? lg_graph_edge_lookup(c->txn, s, t, kv, nk, 0) : NULL);
			lg_mem_free(s);
			lg_mem_free(t);
		}
		if(!found || found->id != e->id)
			r = bad_record(c, "$ID does not match the key fields given");
		lg_mem_free(found);
	}
	for(size_t i = 0; i < nk; i++)
		free(bufs[i].p);
	return r;
}

// the live node a record names. With create, a key that names none writes one; without, *out is NULL for a key that
// names none (never written, or deleted). An $ID that names no live node is an error either way.
static lg_err_t find_node(ctx_t *c, const fields_t *f, int create, lg_node_t **out){
	const lg_keyfield_t *fl;
	const size_t nk = lg_graph_key_fields(c->txn, 0, &fl);
	lg_node_t *n = NULL;
	lg_err_t r;
	*out = NULL;
	if(f->has_id){
		if((r = live(c, f->id, LG_GRAPH_NODE, (lg_entry_t **)&n)))
			return r;
		if((r = agree(c, f, fl, nk, 0, (lg_entry_t *)n))){
			lg_mem_free(n);
			return r;
		}
	}else{
		lg_jbuf_t bufs[LG_KEYS_MAX] = { { 0 } };
		lg_keyval_t kv[LG_KEYS_MAX];
		r = key_vals(c, f, 0, fl, nk, bufs, kv);
		if(!r){
			n = create ? lg_graph_node_resolve(c->txn, kv, nk) : lg_graph_node_lookup(c->txn, kv, nk, 0);
			if(!n)
				r = why(c, create ? LG_E_INTERNAL : LG_OK);
		}
		for(size_t i = 0; i < nk; i++)
			free(bufs[i].p);
		if(r)
			return r;
	}
	*out = n;
	return LG_OK;
}

static lg_err_t do_node(ctx_t *c, slice_t obj, lg_node_t **out);

// How an edge's endpoints are met. FIND_CREATE writes them if need be; FIND_ONLY only looks (NULL when one names no live node)
// and takes an endpoint to be identity only, as the record of a deletion does; FIND_PEEK only looks and lets the endpoint
// record carry properties, as a record that is about to write does.
typedef enum { FIND_ONLY, FIND_CREATE, FIND_PEEK } find_t;

static lg_err_t endpoint(ctx_t *c, int given, slice_t obj, find_t mode, lg_node_t **out);

// An edge named by $ID, with endpoints given as well (the caller's src and tgt, a chain's neighbors, else the record's $src and
// $tgt): they are met as mode says, as for an edge named by key, and must be the edge's own.
static lg_err_t id_ends(ctx_t *c, const fields_t *f, const lg_edge_t *e, lg_node_t *src, lg_node_t *tgt, find_t mode){
	lg_err_t r = LG_OK;
	for(int i = 0; !r && i < 2; i++){
		lg_node_t *n = i ? tgt : src, *own = NULL;
		const int given = n || (i ? f->has_tgt : f->has_src);
		if(!given)
			continue;
		if(!n){
			r = endpoint(c, 1, i ? f->tgt : f->src, mode, &own);
			if(r == GONE) // a deleted node is no live edge's endpoint
				r = LG_OK;
			n = own;
		}
		if(!r && (!n || n->id != (i ? e->tgt : e->src)))
			r = bad_record(c, i ? "$ID names an edge whose target is not the one given" : "$ID names an edge whose source is not the one given");
		lg_mem_free(own);
	}
	return r;
}

// the live edge a record names; *out as for find_node, NULL for a miss unless mode is FIND_CREATE. An edge named by key needs its
// endpoints: the caller's src and tgt (a chain's neighbors), else the record's $src and $tgt.
static lg_err_t find_edge(ctx_t *c, const fields_t *f, lg_node_t *src, lg_node_t *tgt, find_t mode, lg_edge_t **out){
	const int create = mode == FIND_CREATE;
	const lg_keyfield_t *fl;
	const size_t nk = lg_graph_key_fields(c->txn, 1, &fl);
	lg_jbuf_t bufs[LG_KEYS_MAX] = { { 0 } };
	lg_keyval_t kv[LG_KEYS_MAX];
	lg_node_t *own_src = NULL, *own_tgt = NULL;
	lg_edge_t *e = NULL;
	lg_err_t r;
	*out = NULL;
	if(f->has_id){
		if((r = live(c, f->id, LG_GRAPH_EDGE, (lg_entry_t **)&e)))
			return r;
		if((r = agree(c, f, fl, nk, 1, (lg_entry_t *)e)) || (r = id_ends(c, f, e, src, tgt, mode))){
			lg_mem_free(e);
			return r;
		}
		*out = e;
		return LG_OK;
	}
	if((r = key_vals(c, f, 1, fl, nk, bufs, kv)))
		goto done;
	if(!src && (r = endpoint(c, f->has_src, f->src, mode, &own_src)))
		goto done;
	if(!tgt && (r = endpoint(c, f->has_tgt, f->tgt, mode, &own_tgt)))
		goto done;
	if(!src)
		src = own_src;
	if(!tgt)
		tgt = own_tgt;
	if(create){
		if(!(e = lg_graph_edge_resolve(c->txn, src, tgt, kv, nk)))
			r = why(c, LG_E_INTERNAL);
	}else if(src && tgt && !(e = lg_graph_edge_lookup(c->txn, src, tgt, kv, nk, 0))){
		r = why(c, LG_OK);
	}
	*out = e;
done:
	for(size_t i = 0; i < nk; i++)
		free(bufs[i].p);
	lg_mem_free(own_src);
	lg_mem_free(own_tgt);
	return r;
}

// A record's "$updateID" says the entity is to be written only if it is as the sender read it: N >= 1 means it must exist, live,
// with that $updateID, and 0 that it must not exist (a create that fails if the key is taken). Anything else is LG_E_CONFLICT,
// which fails the whole body, so a reader that reads, changes and writes back loses to a writer that got in between and can read again.
// It is judged against the graph as of before this body (c->base), not what earlier records of the body have written, so a body
// may name an entity twice; and an entity the body itself created did not exist then. A record naming a deleted entity is a
// conflict here, where without a precondition it is dropped.
static lg_err_t precond(ctx_t *c, const fields_t *f, int edge, lg_node_t *src, lg_node_t *tgt){
	if(!f->has_uid)
		return LG_OK;
	lg_t *lg = lg_graph_lg(lg_graph_txn_graph(c->txn));
	const char *what = edge ? "edge" : "node";
	lg_entry_t *e = NULL;
	lg_err_t r;
	if(f->has_id){
		if(!f->uid)
			return bad_record(c, "$updateID 0 means the record is new, and cannot go with an $ID");
		r = live(c, f->id, edge ? LG_GRAPH_EDGE : LG_GRAPH_NODE, &e);
	}else if(edge){
		r = find_edge(c, f, src, tgt, FIND_PEEK, (lg_edge_t **)&e);
	}else{
		r = find_node(c, f, 0, (lg_node_t **)&e);
	}
	if(r && r != GONE)
		return r;
	if(e && lg_graph_log_txnid(c->txn, e->id) >= c->base){
		lg_mem_free(e);
		e = NULL;
	}
	lg_txnid_t cur = e ? lg_graph_entry_update_id(c->txn, e, c->base) : 0;
	lg_mem_free(e);
	if(e && !cur)
		return why(c, LG_E_INTERNAL);
	if(!f->uid && !e)
		return LG_OK;
	if(!f->uid)
		lg_set_error(lg, LG_E_CONFLICT, "$updateID 0: the %s exists (its $updateID is %" PRIu64 ")", what, (uint64_t)cur);
	else if(!e)
		lg_set_error(lg, LG_E_CONFLICT, "$updateID %" PRIu64 ": no such live %s", f->uid, what);
	else if(cur == f->uid)
		return LG_OK;
	else
		lg_set_error(lg, LG_E_CONFLICT, "$updateID %" PRIu64 ": the %s has changed (its $updateID is now %" PRIu64 ")", f->uid, what, (uint64_t)cur);
	return LG_E_CONFLICT;
}

// an edge whose own $updateID guards it cannot be written: its endpoint `which` names a deleted node
static lg_err_t gone_end(ctx_t *c, const fields_t *edge, const char *which){
	lg_set_error(lg_graph_lg(lg_graph_txn_graph(c->txn)), LG_E_CONFLICT, "$updateID %" PRIu64 ": the edge's %s names a deleted node",
	             edge->uid, which);
	return LG_E_CONFLICT;
}

// GONE when the record's $ID names a deleted entity, or with `ends` when an edge without an $ID has a $src or $tgt that does. Asked
// before the record writes anything, so a skipped record leaves nothing half written. Both ends are looked at whatever their
// order: a malformed one or a failed precondition is an error even when the other is gone, and a gone end under the edge's own
// $updateID is a conflict, not a drop.
static lg_err_t refers_gone(ctx_t *c, const fields_t *f, int edge, int ends){
	if(f->has_id){
		lg_entry_t *e = NULL;
		lg_err_t r = live(c, f->id, edge ? LG_GRAPH_EDGE : LG_GRAPH_NODE, &e);
		lg_mem_free(e);
		return r == GONE && f->has_uid ? precond(c, f, edge, NULL, NULL) : r;
	}
	const lg_keyfield_t *fl;
	const size_t nk = lg_graph_key_fields(c->txn, 0, &fl);
	const slice_t end[2] = { f->src, f->tgt };
	const int given[2] = { f->has_src, f->has_tgt };
	lg_err_t r = LG_OK;
	int gone = -1;
	for(int i = 0; ends && !r && i < 2; i++){
		fields_t nf;
		lg_err_t x = given[i] ? scan_fields(c, end[i], 0, &nf, fl, nk) : LG_OK;
		if(given[i] && !x)
			x = refers_gone(c, &nf, 0, 0);
		if(x == GONE){
			if(gone < 0)
				gone = i;
		}else
			r = x;
	}
	if(r || gone < 0)
		return r;
	return f->has_uid ? gone_end(c, f, gone ? "$tgt" : "$src") : GONE;
}

static lg_err_t write_node(ctx_t *c, slice_t obj, const fields_t *f, lg_node_t **out){
	lg_node_t *n;
	lg_err_t r = precond(c, f, 0, NULL, NULL);
	if(!r)
		r = find_node(c, f, 1, &n);
	if(r)
		return r;
	if((r = props(c, OWNER_NODE, n, obj))){
		lg_mem_free(n);
		return r;
	}
	*out = n;
	return LG_OK;
}

static lg_err_t do_node(ctx_t *c, slice_t obj, lg_node_t **out){
	fields_t f;
	const lg_keyfield_t *fl;
	const size_t nk = lg_graph_key_fields(c->txn, 0, &fl);
	lg_err_t r = scan_fields(c, obj, 0, &f, fl, nk);
	return r ? r : write_node(c, obj, &f, out);
}

static lg_err_t write_edge(ctx_t *c, slice_t obj, const fields_t *f, lg_node_t *src, lg_node_t *tgt){
	lg_edge_t *e;
	lg_err_t r = precond(c, f, 1, src, tgt);
	if(!r)
		r = find_edge(c, f, src, tgt, FIND_CREATE, &e);
	if(r)
		return r;
	r = props(c, OWNER_EDGE, e, obj);
	lg_mem_free(e);
	return r;
}

static lg_err_t do_edge(ctx_t *c, slice_t obj, lg_node_t *src, lg_node_t *tgt){
	fields_t f;
	const lg_keyfield_t *fl;
	const size_t nk = lg_graph_key_fields(c->txn, 1, &fl);
	lg_err_t r = scan_fields(c, obj, 1, &f, fl, nk);
	return r ? r : write_edge(c, obj, &f, src, tgt);
}

// A record to delete names its target and carries nothing else: $ID, the key fields, an edge's $src and $tgt, and the virtual
// names a read adds ($updateID among them, a precondition). A property, $depth and $cost included, is refused: a record read
// back carries one, so it is posted as a deletion with its identity alone.
static lg_err_t identity_only(ctx_t *c, slice_t obj, int edges){
	const lg_keyfield_t *fl;
	const size_t nk = lg_graph_key_fields(c->txn, edges, &fl);
	lg_jw_t w = lg_jw_sub(&c->doc, obj.p + 1, obj.p + obj.n);
	const uint8_t *k, *v;
	size_t kn, vn;
	int r;
	while((r = lg_jw_member(&w, &k, &kn, &v, &vn)) > 0){
		if(KEY_IS(k, kn, "$delete") || any_of((const char *)k, kn, edges ? EDGE_RESERVED : NODE_RESERVED))
			continue;
		size_t i = 0;
		while(i < nk && !(kn == fl[i].nlen && !memcmp(k, fl[i].name, kn)))
			i++;
		if(i == nk){
			char what[128];
			snprintf(what, sizeof what, "a record to delete may name its target only, not set \"%.*s\"", (int)(kn < 64 ? kn : 64), (const char *)k);
			return bad_record(c, what);
		}
	}
	return r < 0 ? LG_E_BAD_ARG : LG_OK;
}

static lg_err_t endpoint(ctx_t *c, int given, slice_t obj, find_t mode, lg_node_t **out){
	*out = NULL;
	if(!given)
		return bad_record(c, "an edge named by its key needs $src and $tgt (or, in a chain, its neighboring nodes)");
	if(mode == FIND_CREATE)
		return do_node(c, obj, out);
	fields_t f;
	const lg_keyfield_t *fl;
	const size_t nk = lg_graph_key_fields(c->txn, 0, &fl);
	lg_err_t r = scan_fields(c, obj, 0, &f, fl, nk);
	if(!r && mode == FIND_ONLY){
		if(f.has_del)
			r = bad_record(c, "$delete belongs on the edge record, not on its $src or $tgt");
		if(!r)
			r = identity_only(c, obj, 0);
		if(!r)
			r = precond(c, &f, 0, NULL, NULL);
	}
	return r ? r : find_node(c, &f, 0, out);
}

static lg_err_t delete_node(ctx_t *c, slice_t obj){
	fields_t f;
	const lg_keyfield_t *fl;
	const size_t nk = lg_graph_key_fields(c->txn, 0, &fl);
	lg_node_t *n = NULL;
	lg_err_t r = scan_fields(c, obj, 0, &f, fl, nk);
	if(!r)
		r = identity_only(c, obj, 0);
	if(!r)
		r = precond(c, &f, 0, NULL, NULL);
	if(!r)
		r = find_node(c, &f, 0, &n);
	if(r || !n)
		return r;
	r = lg_graph_delete(c->txn, (lg_entry_t *)n) ? LG_OK : why(c, LG_E_INTERNAL);
	lg_mem_free(n);
	return r;
}

static lg_err_t delete_edge(ctx_t *c, slice_t obj){
	fields_t f;
	const lg_keyfield_t *fl;
	const size_t nk = lg_graph_key_fields(c->txn, 1, &fl);
	lg_edge_t *e = NULL;
	lg_err_t r = scan_fields(c, obj, 1, &f, fl, nk);
	if(!r)
		r = identity_only(c, obj, 1);
	if(!r)
		r = precond(c, &f, 1, NULL, NULL);
	if(!r)
		r = find_edge(c, &f, NULL, NULL, FIND_ONLY, &e);
	if(r || !e)
		return r;
	r = lg_graph_delete(c->txn, (lg_entry_t *)e) ? LG_OK : why(c, LG_E_INTERNAL);
	lg_mem_free(e);
	return r;
}

static lg_err_t each(const char *what, slice_t arr, lg_err_t (*fn)(ctx_t *, slice_t), ctx_t *c){
	if(arr.p[0] != JSB_ARR){
		char msg[64];
		snprintf(msg, sizeof msg, "%s must be an array", what);
		return bad_record(c, msg);
	}
	lg_jw_t w = lg_jw_sub(&c->doc, arr.p + 1, arr.p + arr.n);
	lg_err_t r = LG_OK;
	while(!r && w.p < w.end && *w.p != JSB_ARR_END){
		slice_t s;
		if(!lg_jw_value(&w, &s.p, &s.n))
			return LG_E_BAD_ARG;
		r = fn(c, s);
	}
	return r;
}

static lg_err_t defer(slices_t *q, slice_t s){
	if(q->n == q->cap){
		const size_t cap = q->cap ? q->cap * 2 : 16;
		slice_t *p = realloc(q->p, cap * sizeof *p);
		if(!p)
			return LG_E_NOMEM;
		q->p = p;
		q->cap = cap;
	}
	q->p[q->n++] = s;
	return LG_OK;
}

// "$delete": true marks a record of nodes or edges as a deletion, applied once everything else in the body is written (see
// run_deletes); false is no deletion at all. Elsewhere (chains, $src, $tgt) a true $delete is refused by props.
static lg_err_t node_item(ctx_t *c, slice_t s){
	fields_t f;
	const lg_keyfield_t *fl;
	const size_t nk = lg_graph_key_fields(c->txn, 0, &fl);
	lg_err_t r = scan_fields(c, s, 0, &f, fl, nk);
	if(r)
		return r;
	if(f.has_del && f.del.p[0] == JSB_TRUE)
		return defer(&c->del_nodes, s);
	lg_node_t *n;
	if((r = write_node(c, s, &f, &n)))
		return skip(c, r);
	lg_mem_free(n);
	return LG_OK;
}

static lg_err_t edge_item(ctx_t *c, slice_t s){
	fields_t f;
	const lg_keyfield_t *fl;
	const size_t nk = lg_graph_key_fields(c->txn, 1, &fl);
	lg_err_t r = scan_fields(c, s, 1, &f, fl, nk);
	if(r)
		return r;
	if(f.has_del && f.del.p[0] == JSB_TRUE)
		return defer(&c->del_edges, s);
	if((r = refers_gone(c, &f, 1, 1)))
		return skip(c, r);
	return write_edge(c, s, &f, NULL, NULL);
}

// Edges first, so a body that deletes a node and its edges finds each edge still live.
static lg_err_t run_deletes(ctx_t *c){
	lg_err_t r = LG_OK;
	for(size_t i = 0; !r && i < c->del_edges.n; i++)
		r = skip(c, delete_edge(c, c->del_edges.p[i]));
	for(size_t i = 0; !r && i < c->del_nodes.n; i++)
		r = skip(c, delete_node(c, c->del_nodes.p[i]));
	return r;
}

// ---- meta and config: their top-level '$' names ----

// The top-level '$' names of a meta or config body belong to lg, as a record's do: "$updateID" is a precondition on the bag's
// own version, "$delete" a list of what to remove, "$last_modified" is dropped so a view read back can be posted again, and
// any other is refused, which keeps every such name free for lg. A '$' name deeper down is the caller's data.
typedef struct { slice_t del; uint64_t uid; int has_uid, any; } dollars_t;

static int is_dollar(const uint8_t *k, size_t kn){ return kn && *k == '$'; }

static lg_err_t dollars(ctx_t *c, const char *what, slice_t obj, dollars_t *d){
	*d = (dollars_t){ { NULL, 0 }, 0, 0, 0 };
	lg_jw_t w = lg_jw_sub(&c->doc, obj.p + 1, obj.p + obj.n);
	const uint8_t *k, *v;
	size_t kn, vn;
	int got;
	while((got = lg_jw_member(&w, &k, &kn, &v, &vn)) > 0){
		if(!is_dollar(k, kn))
			continue;
		d->any = 1;
		if(KEY_IS(k, kn, "$delete")){
			if(v[0] != JSB_ARR){
				lg_set_error(lg_graph_lg(lg_graph_txn_graph(c->txn)), LG_E_BAD_ARG, "%s $delete: a list of member names and paths", what);
				return LG_E_BAD_ARG;
			}
			d->del = (slice_t){ v, vn };
		}else if(KEY_IS(k, kn, "$updateID")){
			if(u64_parse(v, vn, UINT64_MAX, &d->uid)){
				lg_set_error(lg_graph_lg(lg_graph_txn_graph(c->txn)), LG_E_BAD_ARG, "%s $updateID is not a valid ID", what);
				return LG_E_BAD_ARG;
			}
			d->has_uid = 1;
		}else if(!KEY_IS(k, kn, "$last_modified")){
			lg_set_error(lg_graph_lg(lg_graph_txn_graph(c->txn)), LG_E_RESERVED_KEY,
				"%s member \"%.*s\" is reserved: a top-level name starting with $ belongs to lg ($updateID, $delete, $last_modified)", what, (int)kn, (const char *)k);
			return LG_E_RESERVED_KEY;
		}
	}
	return got < 0 ? LG_E_BAD_ARG : LG_OK;
}

// "$updateID" as a precondition: `cur` is the bag's own $updateID as of before the body (0: never written)
static lg_err_t version_check(ctx_t *c, const char *what, lg_txnid_t cur, const dollars_t *d){
	if(!d->has_uid)
		return LG_OK;
	if(!cur && lg_graph_txn_error(c->txn))
		return lg_graph_txn_error(c->txn);
	if(cur == d->uid)
		return LG_OK;
	lg_set_error(lg_graph_lg(lg_graph_txn_graph(c->txn)), LG_E_CONFLICT, "$updateID %" PRIu64 ": the job %s has changed (its $updateID is now %" PRIu64 ")", d->uid, what, (uint64_t)cur);
	return LG_E_CONFLICT;
}

// A "$delete" list of a meta or config body, checked before anything is written: each entry's shape, no member the body also
// sets (as on a node or edge, JSON members have no order to say which wins), and with `switches`, none of the config's
// switches, which always hold a value
static lg_err_t delete_check(ctx_t *c, slice_t list, slice_t body, int switches){
	lg_jw_t w = lg_jw_sub(&c->doc, list.p + 1, list.p + list.n);
	while(w.p < w.end && *w.p != JSB_ARR_END){
		slice_t s, name;
		const uint8_t *path, *pend;
		if(!lg_jw_value(&w, &s.p, &s.n))
			return LG_E_BAD_ARG;
		lg_err_t r = delete_entry(c, s, &path, &pend, &name);
		if(r)
			return r;
		const uint8_t *k = name.p + 1, *mk, *mv;
		const size_t kn = name.n - 1;
		if(switches && (KEY_IS(k, kn, "enabled") || KEY_IS(k, kn, "priority") || KEY_IS(k, kn, "paused")))
			return bad_record(c, "$delete cannot take enabled, priority or paused: they always hold a value, so set them instead");
		if(switches && KEY_IS(k, kn, "audit"))
			return bad_record(c, "$delete cannot take audit: it is fixed when the job is created");
		size_t mkn, mvn;
		lg_jw_t m = lg_jw_sub(&c->doc, body.p + 1, body.p + body.n);
		while(lg_jw_member(&m, &mk, &mkn, &mv, &mvn) > 0)
			if(mkn == kn && !memcmp(mk, k, kn))
				return bad_record(c, "a member is both set and named in $delete");
	}
	return LG_OK;
}

// The entries of a checked "$delete" list removed from the stored object (owner o, key) in order and written back once; what is
// not there is left alone, and an emptied container stays. With `skip_roles`, entries under "roles" are left to roles_delete.
static lg_err_t remove_from(ctx_t *c, slice_t list, owner_t o, const char *key, size_t keyn, int skip_roles){
	lg_prop_t *cur = prop_get(c, o, NULL, key, keyn);
	if(!cur)
		return lg_graph_txn_error(c->txn); // nothing stored: nothing to remove
	lg_pv_t v = { NULL, 0, NULL };
	lg_err_t r = lg_graph_prop_value(c->txn, cur, &v);
	lg_mem_free(cur);
	uint8_t *doc = NULL; // lg_mem: the value with the entries so far removed
	const uint8_t *p = v.p;
	size_t n = v.n;
	lg_jw_t w = lg_jw_sub(&c->doc, list.p + 1, list.p + list.n);
	while(!r && w.p < w.end && *w.p != JSB_ARR_END){
		slice_t s, name;
		const uint8_t *path, *pend;
		if(!lg_jw_value(&w, &s.p, &s.n) || (r = delete_entry(c, s, &path, &pend, &name)))
			break;
		if(skip_roles && KEY_IS(name.p + 1, name.n - 1, "roles"))
			continue;
		uint8_t *res = NULL;
		size_t rn = 0;
		r = lg_value_remove(lg_graph_lg(lg_graph_txn_graph(c->txn)), p, n, path, (size_t)(pend - path), &res, &rn);
		if(!r && res){
			lg_mem_free(doc);
			doc = res;
			p = res;
			n = rn;
		}
	}
	if(!r && doc){
		lg_prop_t *sp = prop_set(c, o, NULL, key, keyn, doc, n);
		if(sp)
			lg_mem_free(sp);
		else
			r = why(c, LG_E_INTERNAL);
	}
	lg_mem_free(doc);
	lg_graph_pv_free(&v);
	return r ? r : lg_graph_txn_error(c->txn);
}

// one revoke of the roles map: {user: null} (every role) or {user: [role]}, through the code that keeps the job index in step
static lg_err_t revoke_one(ctx_t *c, const uint8_t *user, size_t un, const uint8_t *role, size_t rn){
	lg_jbuf_t b = { 0 };
	lg_jbuf_byte(&b, JSB_OBJ);
	lg_jbuf_byte(&b, JSB_KEY);
	lg_jbuf_add(&b, user, un);
	if(role){
		lg_jbuf_byte(&b, JSB_ARR);
		lg_w_str(&b, role, rn);
		lg_jbuf_byte(&b, JSB_ARR_END);
	}else
		lg_jbuf_byte(&b, JSB_NULL);
	lg_jbuf_byte(&b, JSB_OBJ_END);
	lg_jbuf_byte(&b, JSB_DOC_END);
	lg_err_t r = b.err ? LG_E_NOMEM : lg_graph_roles_revoke_jsb(c->txn, b.p, b.n);
	free(b.p);
	return r;
}

// The "roles" entries of a checked config "$delete" list: ["roles", user, role] takes one role, ["roles", user] all of a user's,
// ["roles"] everyone's. A path that goes deeper, or names a user or role that is not a string, names nothing.
static lg_err_t roles_delete(ctx_t *c, slice_t list){
	lg_jw_t w = lg_jw_sub(&c->doc, list.p + 1, list.p + list.n);
	lg_err_t r = LG_OK;
	while(!r && w.p < w.end && *w.p != JSB_ARR_END){
		slice_t s, name, user = { NULL, 0 }, role = { NULL, 0 };
		const uint8_t *path, *pend;
		if(!lg_jw_value(&w, &s.p, &s.n) || (r = delete_entry(c, s, &path, &pend, &name)))
			break;
		if(!KEY_IS(name.p + 1, name.n - 1, "roles"))
			continue;
		lg_jw_t e = { name.p + name.n, pend, NULL };
		if(e.p < e.end && !lg_jw_value(&e, &user.p, &user.n))
			return LG_E_BAD_ARG;
		if(e.p < e.end && !lg_jw_value(&e, &role.p, &role.n))
			return LG_E_BAD_ARG;
		if(e.p < e.end || (user.p && user.p[0] != JSB_STR) || (role.p && role.p[0] != JSB_STR))
			continue;
		if(user.p){
			r = revoke_one(c, user.p + 1, user.n - 1, role.p ? role.p + 1 : NULL, role.p ? role.n - 1 : 0);
			continue;
		}
		lg_prop_t *cur = lg_graph_get(c->txn, LG_GRAPH_SYS_ROLES, sizeof(LG_GRAPH_SYS_ROLES) - 1, 0);
		if(!cur){
			r = lg_graph_txn_error(c->txn);
			continue;
		}
		lg_pv_t v = { NULL, 0, NULL };
		r = lg_graph_prop_value(c->txn, cur, &v);
		lg_mem_free(cur);
		if(!r && v.p && v.n > 1 && v.p[0] == JSB_OBJ){
			lg_jw_t m = { v.p + 1, v.p + v.n, NULL };
			const uint8_t *k, *mv;
			size_t kn, mvn;
			while(!r && lg_jw_member(&m, &k, &kn, &mv, &mvn) > 0)
				r = revoke_one(c, k, kn, NULL, 0);
		}
		lg_graph_pv_free(&v);
	}
	return r;
}

// {"meta": {...}}: merged into the graph property "meta"; then its "$delete" list removes from it
static lg_err_t meta(ctx_t *c, slice_t obj){
	if(obj.p[0] != JSB_OBJ)
		return bad_record(c, "meta must be an object");
	dollars_t d;
	lg_err_t r = dollars(c, "meta", obj, &d);
	if(!r)
		r = version_check(c, "meta", d.has_uid ? lg_job_meta_update_id(c->txn, c->base) : 0, &d);
	if(!r && d.del.p)
		r = delete_check(c, d.del, obj, 0);
	if(r || !d.any)
		return r ? r : put(c, OWNER_GRAPH, NULL, (const uint8_t *)"meta", 4, obj);
	lg_jbuf_t set = { 0 }; // the body less its '$' names
	lg_jbuf_byte(&set, JSB_OBJ);
	lg_jw_t w = lg_jw_sub(&c->doc, obj.p + 1, obj.p + obj.n);
	const uint8_t *k, *v;
	size_t kn, vn;
	while(lg_jw_member(&w, &k, &kn, &v, &vn) > 0)
		if(!is_dollar(k, kn)){
			lg_jbuf_byte(&set, JSB_KEY);
			lg_jbuf_add(&set, k, kn);
			lg_jbuf_add(&set, v, vn);
		}
	lg_jbuf_byte(&set, JSB_OBJ_END);
	r = set.err ? LG_E_NOMEM : LG_OK;
	if(!r && set.n > 2)
		r = put(c, OWNER_GRAPH, NULL, (const uint8_t *)"meta", 4, (slice_t){ set.p, set.n });
	if(!r && d.del.p)
		r = remove_from(c, d.del, OWNER_GRAPH, "meta", 4, 0);
	free(set.p);
	return r;
}

// {"adapters": {NAME: config, ...}}: the flows' configuration (flow.c), which keeps the graph property $adapters. Its '$'
// names are as meta's, but for "$delete": flows are never removed.
static lg_err_t adapters_member(ctx_t *c, slice_t obj){
	if(obj.p[0] != JSB_OBJ)
		return bad_record(c, "adapters must be an object");
	dollars_t d;
	lg_err_t r = dollars(c, "adapters", obj, &d);
	if(!r && d.del.p){
		lg_set_error(lg_graph_lg(lg_graph_txn_graph(c->txn)), LG_E_BAD_ARG,
			"adapters take no $delete: flows are never removed (setting an adapter's query to another retires its flow)");
		r = LG_E_BAD_ARG;
	}
	if(!r)
		r = version_check(c, "adapters", d.has_uid ? lg_job_adapters_update_id(c->txn, c->base) : 0, &d);
	return r ? r : lg_flow_config(c->txn, obj.p, obj.n);
}

static int priority_valid(slice_t v){
	if(v.p[0] != JSB_NUM || v.n < 2 || v.n > 4)
		return 0;
	unsigned x = 0;
	for(size_t i = 1; i < v.n; i++){
		if(v.p[i] < '0' || v.p[i] > '9')
			return 0;
		x = x * 10 + (unsigned)(v.p[i] - '0');
	}
	return x <= 255 && (v.n == 2 || v.p[1] != '0');
}

// {"config": {roles, enabled, priority, paused, <settings>}}: roles/enabled/priority/paused are validated and kept as their own
// graph properties ($roles, $enabled, $priority, $paused); everything else is merged into the graph property "$config". Its
// '$' names are as meta's: a "$delete" list then takes roles away (through the roles code, which keeps the job index in step)
// and removes settings.
static lg_err_t config(ctx_t *c, slice_t obj){
	if(obj.p[0] != JSB_OBJ)
		return bad_record(c, "config must be an object");
	dollars_t d;
	lg_err_t err = dollars(c, "config", obj, &d);
	if(!err)
		err = version_check(c, "config", d.has_uid ? lg_job_config_update_id(c->txn, c->base) : 0, &d);
	if(!err && d.del.p)
		err = delete_check(c, d.del, obj, 1);
	if(err)
		return err;
	lg_jbuf_t uniq = { 0 };
	if(lg_obj_dedupe_top(&uniq, obj.p, obj.n)){ // a key repeated in the body: the last value wins, roles included
		free(uniq.p);
		return LG_E_NOMEM;
	}
	slice_t body = uniq.n ? (slice_t){ uniq.p, uniq.n } : obj;
	lg_jw_t w = { body.p + 1, body.p + body.n, NULL };
	const uint8_t *k, *v;
	size_t kn, vn;
	int r;
	lg_jbuf_t rest = { 0 };
	lg_jbuf_byte(&rest, JSB_OBJ);
	while(!err && (r = lg_jw_member(&w, &k, &kn, &v, &vn)) > 0){
		slice_t val = { v, vn };
		if(is_dollar(k, kn)){
			continue;
		}else if(KEY_IS(k, kn, "roles")){
			lg_jbuf_t norm = { 0 };
			if(!(err = lg_roles_normalize(&norm, v, vn))){
				lg_jbuf_byte(&norm, JSB_DOC_END);
				if(norm.err)
					err = LG_E_NOMEM;
				else if(!lg_graph_roles_valid(norm.p, norm.n))
					err = bad_record(c, "config roles: not a valid roles object");
				else
					err = put(c, OWNER_SYS, NULL, (const uint8_t *)LG_GRAPH_SYS_ROLES, sizeof(LG_GRAPH_SYS_ROLES) - 1, (slice_t){ norm.p, norm.n - 1 });
			}
			free(norm.p);
			if(err == LG_E_BAD_ARG && !lg_err_has_detail(lg_graph_lg(lg_graph_txn_graph(c->txn)), err))
				err = bad_record(c, "config roles: an object of user: [role, ...]");
		}else if(KEY_IS(k, kn, "enabled")){
			err = v[0] == JSB_TRUE || v[0] == JSB_FALSE ? put(c, OWNER_SYS, NULL, (const uint8_t *)LG_GRAPH_SYS_ENABLED, sizeof(LG_GRAPH_SYS_ENABLED) - 1, val) : bad_record(c, "config enabled must be true or false");
			if(!err){
				c->enabled_set = 1;
				lg_graph_txn_note_enabled(c->txn, v[0] == JSB_TRUE);
			}
		}else if(KEY_IS(k, kn, "paused")){
			err = v[0] == JSB_TRUE || v[0] == JSB_FALSE ? put(c, OWNER_SYS, NULL, (const uint8_t *)LG_GRAPH_SYS_PAUSED, sizeof(LG_GRAPH_SYS_PAUSED) - 1, val) : bad_record(c, "config paused must be true or false");
		}else if(KEY_IS(k, kn, "audit")){ // fixed when the job is created (its job flags): saying it again is fine, changing it is not
			unsigned f = 0;
			if(v[0] != JSB_TRUE && v[0] != JSB_FALSE)
				err = bad_record(c, "config audit must be true or false");
			else if(!(err = lg_graph_job_flags(c->txn, &f)) && (v[0] == JSB_TRUE) != !(f & LG_JOB_NO_AUDIT))
				err = bad_record(c, "config audit is set when the job is created and cannot change");
		}else if(KEY_IS(k, kn, "priority")){
			err = priority_valid(val) ? put(c, OWNER_SYS, NULL, (const uint8_t *)LG_GRAPH_SYS_PRIORITY, sizeof(LG_GRAPH_SYS_PRIORITY) - 1, val) : bad_record(c, "config priority must be an integer from 0 to 255");
		}else{
			lg_jbuf_byte(&rest, JSB_KEY);
			lg_jbuf_add(&rest, k, kn);
			lg_jbuf_add(&rest, v, vn);
		}
	}
	if(!err && r < 0)
		err = LG_E_BAD_ARG;
	if(!err && rest.err) // checked apart from the length: a failed first byte leaves rest empty
		err = LG_E_NOMEM;
	if(!err && rest.n > 1){
		lg_jbuf_byte(&rest, JSB_OBJ_END);
		err = rest.err ? LG_E_NOMEM : put(c, OWNER_SYS, NULL, (const uint8_t *)LG_GRAPH_SYS_CONFIG, sizeof(LG_GRAPH_SYS_CONFIG) - 1, (slice_t){ rest.p, rest.n });
	}
	if(!err && d.del.p)
		err = roles_delete(c, d.del);
	if(!err && d.del.p)
		err = remove_from(c, d.del, OWNER_SYS, LG_GRAPH_SYS_CONFIG, sizeof(LG_GRAPH_SYS_CONFIG) - 1, 1);
	free(rest.p);
	free(uniq.p);
	return err;
}

static lg_err_t chain(ctx_t *c, slice_t s){
	static const char shape[] = "a chain is an array of a node, then an edge and a node any number of times";
	if(s.p[0] != JSB_ARR)
		return bad_record(c, shape);
	size_t cap = 0, n = 0;
	lg_jw_t w = lg_jw_sub(&c->doc, s.p + 1, s.p + s.n);
	slice_t tmp;
	while(w.p < w.end && *w.p != JSB_ARR_END){
		if(!lg_jw_value(&w, &tmp.p, &tmp.n))
			return LG_E_BAD_ARG;
		cap++;
	}
	if(!cap || cap % 2 == 0)
		return bad_record(c, shape);
	slice_t *items = malloc(cap * sizeof *items);
	lg_node_t **nodes = calloc(cap / 2 + 1, sizeof *nodes);
	lg_err_t r = LG_OK;
	if(!items || !nodes){
		free(items);
		free(nodes);
		return LG_E_NOMEM;
	}
	w = lg_jw_sub(&c->doc, s.p + 1, s.p + s.n);
	while(n < cap && lg_jw_value(&w, &items[n].p, &items[n].n))
		n++;
	// A chain naming a deleted $ID is dropped whole, before anything of it is written. Every item is looked at first, so a
	// malformed item or a failed precondition is an error wherever it stands, and a deleted node next to an edge that has its
	// own $updateID is a conflict.
	int gone = 0, prev_gone = 0;
	const fields_t *prev_edge = NULL;
	fields_t ef[2];
	for(size_t i = 0; !r && i < cap; i++){
		fields_t nf, *f = i & 1 ? &ef[(i / 2) & 1] : &nf;
		const lg_keyfield_t *fl;
		const size_t nk = lg_graph_key_fields(c->txn, i & 1, &fl);
		lg_err_t x = scan_fields(c, items[i], (int)(i & 1), f, fl, nk);
		if(!x)
			x = refers_gone(c, f, (int)(i & 1), 0);
		const int g = x == GONE;
		if(!g)
			r = x;
		else
			gone = 1;
		if(!r && i & 1){ // an edge: the node before it was looked at, the one after it is next
			if(prev_gone && f->has_uid)
				r = gone_end(c, f, "source (the node before it)");
			prev_edge = f;
		}else if(!r && g && prev_edge && prev_edge->has_uid)
			r = gone_end(c, prev_edge, "target (the node after it)");
		if(!(i & 1))
			prev_gone = g;
	}
	if(!r && gone)
		c->skipped++;
	for(size_t i = 0; !r && !gone && i < cap; i += 2)
		r = do_node(c, items[i], &nodes[i / 2]);
	for(size_t i = 1; !r && !gone && i < cap; i += 2)
		r = do_edge(c, items[i], nodes[i / 2], nodes[i / 2 + 1]);
	for(size_t i = 0; i <= cap / 2; i++)
		lg_mem_free(nodes[i]);
	free(nodes);
	free(items);
	return r;
}

static lg_err_t ingest_body(ctx_t *c, slice_t body, int create_flag);

static lg_err_t ingest(ctx_t *c, const uint8_t *doc, size_t len, int create_flag){
	slice_t body;
	if(!lg_jw_object(doc, len, &body.p, &body.n))
		return bad_record(c, "the body must be an object");

	/* the pass above proved the document well formed, so jsb_analyze may index its big values: later passes then
	 * skip them by size instead of rescanning (about 20-35% off ingest of fat values; pointless for small bodies) */
	size_t *idx = NULL;
	c->doc = (lg_jw_t){ doc, doc + len - 1, NULL };
	if(len >= c->analyze_min && (idx = malloc(LG_INGEST_ANALYZE_N * sizeof *idx))){
		if(jsb_analyze(doc, 0, idx, LG_INGEST_ANALYZE_N, LG_INGEST_ANALYZE_M) != JSB_ERROR){
			c->ix = (lg_jw_ix_t){ doc, idx };
			c->doc.ix = &c->ix;
		}
	}
	int rc = ingest_body(c, body, create_flag);
	free(idx);
	free(c->del_edges.p);
	free(c->del_nodes.p);
	return rc;
}

static lg_err_t ingest_body(ctx_t *c, slice_t body, int create_flag){
	slice_t adapters = { 0 }, metas = { 0 }, configs = { 0 }, chains = { 0 }, nodes = { 0 }, edges = { 0 };
	lg_jw_t w = lg_jw_sub(&c->doc, body.p + 1, body.p + body.n);
	const uint8_t *k, *v;
	size_t kn, vn;
	int r;
	while((r = lg_jw_member(&w, &k, &kn, &v, &vn)) > 0){
		slice_t s = { v, vn };
		if(c->form == FORM_TASK &&
		   (KEY_IS(k, kn, "state") || KEY_IS(k, kn, "details") || KEY_IS(k, kn, "touch") || KEY_IS(k, kn, "timeout")))
			continue;
		if(c->form != FORM_JOB && !(c->form == FORM_TASK && KEY_IS(k, kn, "meta")) &&
		   !KEY_IS(k, kn, "chains") && !KEY_IS(k, kn, "nodes") && !KEY_IS(k, kn, "edges"))
			return bad_record(c, c->form == FORM_TASK ?
			                  "unknown member in a task result (allowed: state, details, touch, timeout, meta, chains, nodes, edges)" :
			                  "unknown member in a data write (allowed: chains, nodes, edges)");
		if(KEY_IS(k, kn, "meta")) metas = s;
		else if(KEY_IS(k, kn, "config")) configs = s;
		else if(KEY_IS(k, kn, "adapters")) adapters = s;
		else if(KEY_IS(k, kn, "chains")) chains = s;
		else if(KEY_IS(k, kn, "nodes")) nodes = s;
		else if(KEY_IS(k, kn, "edges")) edges = s;
		else if(KEY_IS(k, kn, "keys")){ // the schema is read when the job is created
			if(!create_flag)
				return bad_record(c, "\"keys\" is accepted only when the job is created");
		}
		else return bad_record(c, "unknown member (allowed: meta, config, adapters, chains, nodes, edges, keys)");
	}
	if(r < 0)
		return LG_E_BAD_ARG;

	lg_err_t e = LG_OK;
	if(metas.p)
		e = meta(c, metas);
	if(!e && configs.p)
		e = config(c, configs);
	if(!e && create_flag && !c->enabled_set){ // a new job starts enabled unless its config says otherwise
		static const uint8_t yes[] = { JSB_TRUE };
		e = put(c, OWNER_SYS, NULL, (const uint8_t *)LG_GRAPH_SYS_ENABLED, sizeof(LG_GRAPH_SYS_ENABLED) - 1, (slice_t){ yes, 1 });
		if(!e)
			lg_graph_txn_note_enabled(c->txn, 1);
	}
	if(!e && adapters.p)
		e = adapters_member(c, adapters);
	if(!e && chains.p)
		e = each("chains", chains, chain, c);
	if(!e && nodes.p)
		e = each("nodes", nodes, node_item, c);
	if(!e && edges.p)
		e = each("edges", edges, edge_item, c);
	return e ? e : run_deletes(c);
}

lg_err_t lg_ingest(lg_graph_txn_t txn, const void *doc, size_t len, int create_flag, size_t *skipped){
	return lg_ingest_tuned(txn, doc, len, create_flag, LG_INGEST_ANALYZE_MIN, skipped);
}

static lg_err_t ingest_nested(lg_graph_txn_t txn, const void *doc, size_t len, int create_flag, size_t analyze_min, form_t form, size_t *skipped){
	lg_graph_txn_t sub;
	if(skipped)
		*skipped = 0;
	lg_err_t r = lg_graph_txn_begin(lg_graph_txn_graph(txn), txn, 0, &sub);
	if(r)
		return r;
	ctx_t c = { .txn = sub, .base = lg_graph_txn_next_id(sub), .analyze_min = analyze_min, .form = form };
	r = ingest(&c, doc, len, create_flag);
	if(!r && lg_graph_txn_error(sub))
		r = lg_graph_txn_error(sub);
	if(r){
		lg_graph_txn_abort(sub);
		return r;
	}
	r = lg_graph_txn_commit(sub);
	if(!r && skipped)
		*skipped = c.skipped;
	return r;
}

lg_err_t lg_ingest_tuned(lg_graph_txn_t txn, const void *doc, size_t len, int create_flag, size_t analyze_min, size_t *skipped){
	return ingest_nested(txn, doc, len, create_flag, analyze_min, FORM_JOB, skipped);
}

lg_err_t lg_ingest_task(lg_graph_txn_t txn, const void *doc, size_t len, size_t *skipped){
	return ingest_nested(txn, doc, len, 0, LG_INGEST_ANALYZE_MIN, FORM_TASK, skipped);
}

lg_err_t lg_ingest_data(lg_graph_txn_t txn, const void *doc, size_t len, size_t *skipped){
	return ingest_nested(txn, doc, len, 0, LG_INGEST_ANALYZE_MIN, FORM_DATA, skipped);
}

// the stored value of a graph property as a jsb value (no document end); *have = 0 when unset
// `keep` holds whatever the value points into; the caller releases it with lg_graph_pv_free (each call releases the last)
static lg_err_t stored_object(lg_graph_txn_t txn, const char *key, lg_txnid_t asof, const uint8_t **p, size_t *n, lg_pv_t *keep){
	*p = NULL;
	*n = 0;
	lg_graph_pv_free(keep);
	lg_prop_t *pr = lg_graph_get(txn, (void *)key, strlen(key), asof);
	if(!pr)
		return lg_graph_txn_error(txn); // a miss leaves no error
	lg_err_t r = lg_graph_prop_value(txn, pr, keep);
	lg_mem_free(pr);
	if(r || !keep->p || keep->n < 2){
		lg_graph_pv_free(keep);
		return r ? r : LG_E_CORRUPT;
	}
	*p = keep->p;
	*n = keep->n - 1;
	return LG_OK;
}

static void copy_members(lg_jbuf_t *out, const uint8_t *obj, size_t n){
	lg_jw_t w = { obj + 1, obj + n, NULL };
	const uint8_t *k, *v;
	size_t kn, vn;
	while(lg_jw_member(&w, &k, &kn, &v, &vn) > 0){
		lg_jbuf_byte(out, JSB_KEY);
		lg_jbuf_add(out, k, kn);
		lg_jbuf_add(out, v, vn);
	}
}

lg_err_t lg_job_meta_get(lg_graph_txn_t txn, lg_txnid_t asof, lg_jbuf_t *out){
	const uint8_t *p;
	size_t n;
	lg_pv_t keep = { NULL, 0, NULL };
	lg_err_t r = stored_object(txn, "meta", asof, &p, &n, &keep);
	if(r)
		return r;
	if(p){
		lg_jbuf_add(out, p, n);
	}else{
		lg_jbuf_byte(out, JSB_OBJ);
		lg_jbuf_byte(out, JSB_OBJ_END);
	}
	lg_graph_pv_free(&keep);
	return out->err ? LG_E_NOMEM : 0;
}

lg_txnid_t lg_job_meta_update_id(lg_graph_txn_t txn, lg_txnid_t asof){
	lg_prop_t *p = lg_graph_get(txn, "meta", 4, asof);
	if(!p)
		return 0;
	const lg_txnid_t t = lg_graph_prop_update_id(txn, p, asof);
	lg_mem_free(p);
	return t;
}

lg_err_t lg_job_meta_view(lg_graph_txn_t txn, lg_txnid_t asof, lg_jbuf_t *out){
	const lg_txnid_t t = lg_job_meta_update_id(txn, asof);
	if(!t && lg_graph_txn_error(txn))
		return lg_graph_txn_error(txn);
	lg_jbuf_t raw = { 0 };
	lg_err_t r = lg_job_meta_get(txn, asof, &raw);
	if(!r){
		lg_jbuf_byte(out, JSB_OBJ);
		lg_w_keyn(out, "$updateID", 9);
		lg_w_u64(out, t);
		if(t){
			lg_w_keyn(out, "$last_modified", 14);
			lg_w_stamp(out, lg_graph_txn_stamp(txn, t));
		}
		copy_members(out, raw.p, raw.n);
		lg_jbuf_byte(out, JSB_OBJ_END);
	}
	lg_jbuf_free(&raw);
	return r ? r : out->err ? LG_E_NOMEM : LG_OK;
}

lg_txnid_t lg_job_config_update_id(lg_graph_txn_t txn, lg_txnid_t asof){
	static const char *const keys[] = { LG_GRAPH_SYS_ROLES, LG_GRAPH_SYS_ENABLED, LG_GRAPH_SYS_PRIORITY, LG_GRAPH_SYS_PAUSED, LG_GRAPH_SYS_CONFIG };
	lg_txnid_t best = 0;
	for(size_t i = 0; i < sizeof keys / sizeof *keys; i++){
		lg_prop_t *p = lg_graph_get(txn, keys[i], strlen(keys[i]), asof);
		if(!p){
			if(lg_graph_txn_error(txn))
				return 0;
			continue;
		}
		const lg_txnid_t t = lg_graph_prop_update_id(txn, p, asof);
		lg_mem_free(p);
		if(t > best)
			best = t;
	}
	return best;
}

lg_err_t lg_job_config_view(lg_graph_txn_t txn, lg_txnid_t asof, lg_jbuf_t *out){
	const lg_txnid_t t = lg_job_config_update_id(txn, asof);
	if(!t && lg_graph_txn_error(txn))
		return lg_graph_txn_error(txn);
	lg_jbuf_t raw = { 0 };
	lg_err_t r = lg_job_config_get(txn, asof, &raw);
	if(!r){
		lg_jbuf_byte(out, JSB_OBJ);
		lg_w_keyn(out, "$updateID", 9);
		lg_w_u64(out, t);
		if(t){
			lg_w_keyn(out, "$last_modified", 14);
			lg_w_stamp(out, lg_graph_txn_stamp(txn, t));
		}
		copy_members(out, raw.p, raw.n);
		lg_jbuf_byte(out, JSB_OBJ_END);
	}
	lg_jbuf_free(&raw);
	return r ? r : out->err ? LG_E_NOMEM : LG_OK;
}

lg_err_t lg_job_config_get(lg_graph_txn_t txn, lg_txnid_t asof, lg_jbuf_t *out){
	const uint8_t *p;
	size_t n;
	lg_pv_t keep = { NULL, 0, NULL };
	lg_err_t r = stored_object(txn, LG_GRAPH_SYS_ENABLED, asof, &p, &n, &keep);
	lg_jbuf_byte(out, JSB_OBJ);
	lg_jbuf_byte(out, JSB_KEY);
	lg_jbuf_add(out, "enabled", 7);
	lg_jbuf_byte(out, !r && p && p[0] == JSB_TRUE ? JSB_TRUE : JSB_FALSE);
	if(!r)
		r = stored_object(txn, LG_GRAPH_SYS_PRIORITY, asof, &p, &n, &keep);
	lg_jbuf_byte(out, JSB_KEY);
	lg_jbuf_add(out, "priority", 8);
	if(!r && p && p[0] == JSB_NUM){
		lg_jbuf_add(out, p, n);
	}else{
		lg_jbuf_byte(out, JSB_NUM);
		lg_jbuf_add(out, "100", 3);
	}
	if(!r)
		r = stored_object(txn, LG_GRAPH_SYS_PAUSED, asof, &p, &n, &keep);
	lg_jbuf_byte(out, JSB_KEY);
	lg_jbuf_add(out, "paused", 6);
	lg_jbuf_byte(out, !r && p && p[0] == JSB_TRUE ? JSB_TRUE : JSB_FALSE);
	unsigned flags = 0;
	if(!r)
		r = lg_graph_job_flags(txn, &flags);
	lg_jbuf_byte(out, JSB_KEY);
	lg_jbuf_add(out, "audit", 5);
	lg_jbuf_byte(out, flags & LG_JOB_NO_AUDIT ? JSB_FALSE : JSB_TRUE);
	if(!r)
		r = stored_object(txn, LG_GRAPH_SYS_ROLES, asof, &p, &n, &keep);
	if(!r && p){
		lg_jbuf_byte(out, JSB_KEY);
		lg_jbuf_add(out, "roles", 5);
		lg_jbuf_add(out, p, n);
	}
	if(!r)
		r = stored_object(txn, LG_GRAPH_SYS_CONFIG, asof, &p, &n, &keep);
	if(!r && p)
		copy_members(out, p, n);
	lg_jbuf_byte(out, JSB_OBJ_END);
	lg_graph_pv_free(&keep);
	return r ? r : out->err ? LG_E_NOMEM : 0;
}

lg_err_t lg_job_settings_get(lg_graph_txn_t txn, lg_job_settings_t *s){
	const uint8_t *p;
	size_t n;
	lg_pv_t keep = { NULL, 0, NULL };
	s->set = LG_JOB_SET_ENABLED | LG_JOB_SET_PRIORITY | LG_JOB_SET_PAUSED;
	s->priority = 100;
	s->paused = 0;
	lg_err_t r = stored_object(txn, LG_GRAPH_SYS_ENABLED, 0, &p, &n, &keep);
	if(!r){
		s->enabled = p && p[0] == JSB_TRUE; /* an unset $enabled is false: the job is staged */
		lg_graph_pv_free(&keep);
		r = stored_object(txn, LG_GRAPH_SYS_PRIORITY, 0, &p, &n, &keep);
	}
	if(!r && p && p[0] == JSB_NUM){
		unsigned x = 0;
		for(size_t i = 1; i < n; i++)
			x = x * 10 + (unsigned)(p[i] - '0');
		s->priority = x;
	}
	lg_graph_pv_free(&keep);
	if(!r){
		r = stored_object(txn, LG_GRAPH_SYS_PAUSED, 0, &p, &n, &keep);
		s->paused = !r && p && p[0] == JSB_TRUE;
		lg_graph_pv_free(&keep);
	}
	return r;
}

lg_err_t lg_job_access_flat(lg_graph_txn_t txn, lg_jbuf_t *out){
	const uint8_t *p;
	size_t n;
	lg_pv_t keep = { NULL, 0, NULL };
	lg_err_t r = stored_object(txn, LG_GRAPH_SYS_ROLES, 0, &p, &n, &keep);
	if(!r && p && p[0] == JSB_OBJ){
		lg_jw_t w = { p + 1, p + n, NULL };
		const uint8_t *user, *v;
		size_t un, vn;
		int m;
		while((m = lg_jw_member(&w, &user, &un, &v, &vn)) > 0){
			if(v[0] != JSB_ARR || memchr(user, 0, un))
				continue;
			lg_jw_t a = { v + 1, v + vn, NULL };
			while(a.p < a.end && a.p[0] == JSB_STR){
				a.p++;
				const size_t rn = lg_jw_text(&a);
				if(!memchr(a.p, 0, rn)){
					lg_jbuf_add(out, user, un);
					lg_jbuf_byte(out, 0);
					lg_jbuf_add(out, a.p, rn);
					lg_jbuf_byte(out, 0);
				}
				a.p += rn;
			}
		}
		if(m < 0)
			r = LG_E_CORRUPT;
	}
	lg_graph_pv_free(&keep);
	return r ? r : out->err ? LG_E_NOMEM : LG_OK;
}

static lg_err_t ingest_wrapped(lg_graph_txn_t txn, lg_jbuf_t *b){
	lg_jbuf_byte(b, JSB_OBJ_END);
	lg_jbuf_byte(b, JSB_DOC_END);
	lg_err_t r = b->err ? LG_E_NOMEM : lg_ingest(txn, b->p, b->n, 0, NULL);
	free(b->p);
	return r;
}

lg_err_t lg_job_set(lg_graph_txn_t txn, const lg_job_settings_t *s){
	if(!s || !(s->set & (LG_JOB_SET_ENABLED | LG_JOB_SET_PRIORITY | LG_JOB_SET_PAUSED)))
		return LG_E_BAD_ARG;
	lg_jbuf_t b = { 0 };
	lg_jbuf_byte(&b, JSB_OBJ);
	lg_w_key(&b, "config");
	lg_jbuf_byte(&b, JSB_OBJ);
	if(s->set & LG_JOB_SET_ENABLED){
		lg_w_key(&b, "enabled");
		lg_w_bool(&b, s->enabled);
	}
	if(s->set & LG_JOB_SET_PRIORITY){
		lg_w_key(&b, "priority");
		lg_w_u64(&b, s->priority);
	}
	if(s->set & LG_JOB_SET_PAUSED){
		lg_w_key(&b, "paused");
		lg_w_bool(&b, s->paused);
	}
	lg_jbuf_byte(&b, JSB_OBJ_END);
	return ingest_wrapped(txn, &b);
}

// {"<member>": obj} posted as a body
static lg_err_t merge_member(lg_graph_txn_t txn, const char *member, const void *obj, size_t len){
	if(len < 2 || *(const uint8_t *)obj != JSB_OBJ)
		return LG_E_BAD_ARG;
	if(((const uint8_t *)obj)[len - 1] == JSB_DOC_END)
		len--;
	lg_jbuf_t b = { 0 };
	lg_jbuf_byte(&b, JSB_OBJ);
	lg_w_key(&b, member);
	lg_jbuf_add(&b, obj, len);
	return ingest_wrapped(txn, &b);
}

lg_err_t lg_job_meta_merge(lg_graph_txn_t txn, const void *obj, size_t len){
	return merge_member(txn, "meta", obj, len);
}

lg_err_t lg_job_config_merge(lg_graph_txn_t txn, const void *obj, size_t len){
	return merge_member(txn, "config", obj, len);
}

lg_err_t lg_job_adapters_merge(lg_graph_txn_t txn, const char *name, const void *obj, size_t len){
	if(!name)
		return merge_member(txn, "adapters", obj, len);
	const uint8_t *o = obj;
	if(len < 2 || *o != JSB_OBJ || !*name)
		return LG_E_BAD_ARG;
	if(o[len - 1] == JSB_DOC_END)
		len--;
	// {"adapters": {<the body's '$' names>, NAME: <the rest of the body>}}: $updateID is the whole property's, as in a read
	lg_jbuf_t b = { 0 };
	lg_jbuf_byte(&b, JSB_OBJ);
	lg_w_key(&b, "adapters");
	lg_jbuf_byte(&b, JSB_OBJ);
	for(int dollar = 1; dollar >= 0; dollar--){
		if(!dollar){
			lg_w_key(&b, name);
			lg_jbuf_byte(&b, JSB_OBJ);
		}
		lg_jw_t w = { o + 1, o + len, NULL };
		const uint8_t *k, *v;
		size_t kn, vn;
		int m;
		while((m = lg_jw_member(&w, &k, &kn, &v, &vn)) > 0)
			if(is_dollar(k, kn) == dollar){
				lg_jbuf_byte(&b, JSB_KEY);
				lg_jbuf_add(&b, k, kn);
				lg_jbuf_add(&b, v, vn);
			}
		if(m < 0){
			free(b.p);
			return LG_E_BAD_ARG;
		}
	}
	lg_jbuf_byte(&b, JSB_OBJ_END);
	lg_jbuf_byte(&b, JSB_OBJ_END);
	return ingest_wrapped(txn, &b);
}
