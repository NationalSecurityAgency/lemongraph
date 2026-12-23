#include <fcntl.h>
#include <stdlib.h>
#include <string.h>

#include "clone.h"
#include "db.h"
#include "graph_int.h"
#include "dump.h"
#include "export.h"
#include "flow_int.h"
#include "graph_sys.h"
#include "import.h"
#include "ingest.h"
#include "keys.h"
#include "lg_error.h"
#include "lg_error_int.h"

static void put_key(lg_jbuf_t *b, const char *k){
	lg_jbuf_byte(b, JSB_KEY);
	lg_jbuf_add(b, k, strlen(k));
}

// config view (enabled, priority, paused, roles, settings) -> the config body member: enabled is the option, roles optional, and
// the copy is not paused (a pause is the source's user's)
static lg_err_t config_member(lg_jbuf_t *out, const uint8_t *view, size_t vn, const lg_clone_opts_t *c){
	lg_jbuf_byte(out, JSB_OBJ);
	lg_jw_t w = { view + 1, view + vn, NULL };
	const uint8_t *k, *v;
	size_t kn, n;
	int r;
	while((r = lg_jw_member(&w, &k, &kn, &v, &n)) > 0){
		if((kn == 7 && !memcmp(k, "enabled", 7)) || (kn == 6 && !memcmp(k, "paused", 6)) || ((c->no_roles || c->roles) && kn == 5 && !memcmp(k, "roles", 5)))
			continue;
		lg_jbuf_byte(out, JSB_KEY);
		lg_jbuf_add(out, k, kn);
		lg_jbuf_add(out, v, n);
	}
	if(c->roles){
		put_key(out, "roles");
		lg_jbuf_add(out, c->roles, c->roles_len);
	}
	put_key(out, "enabled");
	lg_jbuf_byte(out, c->enabled ? JSB_TRUE : JSB_FALSE);
	lg_jbuf_byte(out, JSB_OBJ_END);
	return r < 0 ? LG_E_BAD_ARG : out->err ? LG_E_NOMEM : LG_OK;
}

// what both modes apply to the new job after its data is in: {"meta", "config", "adapters"} as a document
static lg_err_t overlay(lg_graph_txn_t txn, const lg_clone_opts_t *c, lg_jbuf_t *doc, lg_jbuf_t *keys){
	lg_jbuf_t meta = { 0 }, cfg = { 0 }, flows = { 0 }, member = { 0 };
	const void *kc;
	size_t kn;
	lg_err_t r = lg_job_meta_get(txn, 0, &meta);
	if(!r)
		r = lg_job_config_get(txn, 0, &cfg);
	if(!r)
		r = lg_flow_overlay(txn, &flows);
	if(!r)
		r = config_member(&member, cfg.p, cfg.n, c);
	if(!r && keys && !(r = lg_graph_keys(txn, &kc, &kn)))
		lg_jbuf_add(keys, kc, kn);
	if(!r){
		lg_jbuf_byte(doc, JSB_OBJ);
		put_key(doc, "meta");
		lg_jbuf_add(doc, meta.p, meta.n);
		put_key(doc, "config");
		lg_jbuf_add(doc, member.p, member.n);
		put_key(doc, "adapters");
		lg_jbuf_add(doc, flows.p, flows.n);
		lg_jbuf_byte(doc, JSB_OBJ_END);
		lg_jbuf_byte(doc, JSB_DOC_END);
		if(doc->err || (keys && keys->err))
			r = LG_E_NOMEM;
	}
	free(meta.p);
	free(cfg.p);
	free(flows.p);
	free(member.p);
	return r;
}

static lg_err_t apply_overlay(lg_graph_txn_t txn, const lg_jbuf_t *doc, int fresh){
	if(!fresh){ // restored state: drop what came with the dump, the source's current values replace it
		lg_graph_unset(txn, (void *)"meta", 4);
		lg_graph_sys_unset(txn, LG_GRAPH_SYS_ROLES, sizeof(LG_GRAPH_SYS_ROLES) - 1);
		lg_graph_sys_unset(txn, LG_GRAPH_SYS_CONFIG, sizeof(LG_GRAPH_SYS_CONFIG) - 1);
		lg_graph_sys_unset(txn, LG_GRAPH_SYS_ADAPTERS, sizeof(LG_GRAPH_SYS_ADAPTERS) - 1); // the log's; the copy has no flow records yet
	}
	return lg_ingest(txn, doc->p, doc->n, 0, NULL);
}

static lg_err_t commit_overlay(lg_graph_t g, const lg_jbuf_t *doc, int fresh, const lg_clone_opts_t *c);

typedef struct { const lg_jbuf_t *doc; const lg_jbuf_t *export; int any_schema; const lg_clone_opts_t *c; } query_t;

// the selection goes in chunk by chunk (import.h), then the overlay; the file is only published when all of it is in
static lg_err_t build_query(lg_graph_t g, const query_t *q){
	lg_import_opts_t io = { 0, q->any_schema };
	uint64_t nodes, edges;
	lg_err_t r = lg_import(g, q->export->p, q->export->n, &io, &nodes, &edges);
	return r ? r : commit_overlay(g, q->doc, 1, q->c);
}

// the drained export (an opening array byte, then records each ending in 0xff, which no jsb text contains) as the one
// array document lg_import takes
static lg_err_t seal_array(lg_jbuf_t *b){
	uint8_t *w = b->p + 1, *r = w, *end = b->p + b->n, *ff;
	while(r < end && (ff = memchr(r, JSB_DOC_END, (size_t)(end - r)))){
		memmove(w, r, (size_t)(ff - r));
		w += ff - r;
		r = ff + 1;
	}
	b->n = (size_t)(w - b->p);
	lg_jbuf_byte(b, JSB_ARR_END);
	lg_jbuf_byte(b, JSB_DOC_END);
	return b->err ? LG_E_NOMEM : LG_OK;
}

static lg_err_t drain(lg_err_t (*next)(void *, lg_jbuf_t *, int *), void *e, lg_jbuf_t *out){
	lg_err_t r = LG_OK;
	int more = 1;
	while(!r && more)
		r = next(e, out, &more);
	return r ? r : out->err ? LG_E_NOMEM : LG_OK;
}

static lg_err_t export_next(void *e, lg_jbuf_t *out, int *more){ return lg_export_next(e, out, more); }
static lg_err_t dump_next(void *e, lg_jbuf_t *out, int *more){ return lg_dump_next(e, out, more); }

// reads the source's overlay (and schema) under a read txn
// the overlay of the source, and (flags not NULL) its LG_JOB_* flags, which a copy keeps
static lg_err_t read_source(lg_t *lg, const char *src_id, const lg_creds_t *creds, const lg_graph_opts_t *opts,
                       const lg_clone_opts_t *c, lg_jbuf_t *doc, lg_jbuf_t *keys, unsigned *flags){
	lg_graph_t g;
	lg_err_t r = lg_job_open(lg, src_id, LG_RDONLY, opts, creds, &g);
	if(r)
		return r;
	lg_graph_txn_t txn;
	if((r = lg_graph_txn_begin(g, NULL, LG_RDONLY, &txn))){
		lg_err_note(lg, r, "clone: read the source");
	}else{
		r = flags ? lg_graph_job_flags(txn, flags) : LG_OK;
		if(!r)
			r = overlay(txn, c, doc, keys);
		lg_graph_txn_abort(txn);
	}
	lg_graph_close(g);
	return r;
}

// the overlay in one txn on an open graph, redone with a larger map when the file fills up
typedef struct { lg_graph_t g; const lg_jbuf_t *doc; int fresh; const lg_clone_opts_t *c; } overlay_t;

static lg_err_t overlay_attempt(void *ud){
	overlay_t *o = ud;
	lg_graph_txn_t txn;
	lg_err_t r = lg_graph_txn_begin(o->g, NULL, 0, &txn);
	if(r)
		return r;
	const lg_clone_opts_t *c = o->c;
	lg_graph_txn_set_who(txn, c->who);
	r = apply_overlay(txn, o->doc, o->fresh);
	if(!r)
		r = lg_graph_txn_error(txn);
	if(r){
		lg_graph_txn_abort(txn);
		return r;
	}
	return lg_graph_txn_commit(txn);
}

static lg_err_t commit_overlay(lg_graph_t g, const lg_jbuf_t *doc, int fresh, const lg_clone_opts_t *c){
	overlay_t o = { g, doc, fresh, c };
	return lg_graph_redo(g, overlay_attempt, &o);
}

// the replayed log is in; the source's current overlay replaces what came with it, before the job is published
typedef struct { const lg_jbuf_t *doc; const lg_clone_opts_t *c; } restored_t;

static lg_err_t restored_overlay(lg_graph_t g, void *ud){
	const restored_t *ro = ud;
	return commit_overlay(g, ro->doc, 0, ro->c);
}

// the override's field names must be the source's (no mapping: the selection's key tuples are carried as they are), per list;
// order, types and nullability may differ. Output: the override in compact form
static lg_err_t override_keys(lg_t *lg, const lg_clone_opts_t *c, const lg_jbuf_t *src, lg_jbuf_t *out){
	char why[160];
	lg_err_t r = lg_keys_parse(c->keys, c->keys_len, out, why, sizeof why);
	if(r == LG_E_BAD_ARG){
		lg_set_error(lg, LG_E_BAD_ARG, "keys: %s", why);
		return LG_E_BAD_ARG;
	}
	if(r)
		return r;
	for(int edges = 0; edges < 2; edges++){
		lg_keyit_t a, b;
		lg_keyfield_t f, g;
		size_t na = 0, nb = 0;
		lg_keys_iter(&a, src->p, src->n, edges);
		lg_keys_iter(&b, out->p, out->n, edges);
		while(lg_keys_next(&a, &f))
			na++;
		while(lg_keys_next(&b, &g)){
			nb++;
			int found = 0;
			lg_keys_iter(&a, src->p, src->n, edges);
			while(!found && lg_keys_next(&a, &f))
				found = f.nlen == g.nlen && !memcmp(f.name, g.name, g.nlen);
			if(!found){
				lg_set_error(lg, LG_E_BAD_ARG, "keys: a clone cannot add or rename key fields (%s field \"%.*s\" is not in the source's schema)",
				             edges ? "edge" : "node", (int)g.nlen, (const char *)g.name);
				return LG_E_BAD_ARG;
			}
		}
		if(na != nb){
			lg_set_error(lg, LG_E_BAD_ARG, "keys: a clone cannot drop key fields (the source's %s schema has %zu, the override %zu)",
			             edges ? "edge" : "node", na, nb);
			return LG_E_BAD_ARG;
		}
	}
	return LG_OK;
}

lg_err_t lg_job_clone(lg_t *lg, const char *src_id, const lg_creds_t *creds, const lg_clone_opts_t *c,
                      const lg_graph_opts_t *opts, const char *id, char *idout){
	lg_jbuf_t doc = { 0 }, keys = { 0 }, data = { 0 }, ovr = { 0 };
	char fin[LG_JOB_ID_MAX + 1];
	lg_err_t r;
	if(id && (r = lg_job_id_check(lg, id)))
		return r;
	if(c->mode == LG_CLONE_QUERY && (!c->queries || !c->queries[0] || !*c->queries[0])){
		lg_set_error(lg, LG_E_BAD_ARG, "a query clone needs at least one non-empty query");
		return LG_E_BAD_ARG;
	}
	if(c->keys && c->mode != LG_CLONE_QUERY){
		lg_set_error(lg, LG_E_BAD_ARG, "keys: only a query clone can change the key schema (an initial clone replays the source's log)");
		return LG_E_BAD_ARG;
	}
	if(c->roles && ((r = lg_roles_validate(c->roles, c->roles_len)))){
		if(r == LG_E_BAD_ARG)
			lg_set_error(lg, r, "bad roles: expected {user: [role, ...]}");
		return r;
	}
	if(c->mode == LG_CLONE_INITIAL){
		lg_dump_t *d;
		if((r = lg_dump_open_initial(lg, src_id, opts, creds, &d)))
			return r;
		r = drain(dump_next, d, &data);
		lg_dump_free(d);
		if(!r)
			r = read_source(lg, src_id, creds, opts, c, &doc, NULL, NULL); // the dump carries the flags
		restored_t ro = { &doc, c };
		if(!r)
			r = lg_job_restore_with(lg, id, opts, data.p, data.n, 1, restored_overlay, &ro, fin);
	}else{
		lg_export_opts_t x = { .queries = c->queries, .filter = c->filter, .stop = c->stop, .include = c->include,
		                       .exclude = c->exclude, .keep_depth = c->keep_depth, .endpoints = c->endpoints };
		lg_export_t *e;
		unsigned flags = 0;
		r = read_source(lg, src_id, creds, opts, c, &doc, &keys, &flags);
		if(!r && c->keys)
			r = override_keys(lg, c, &keys, &ovr);
		if(!r && !(r = lg_export_open(lg, src_id, opts, creds, &x, &e))){
			lg_jbuf_byte(&data, JSB_ARR);
			r = drain(export_next, e, &data);
			if(!r)
				r = seal_array(&data);
			lg_export_free(e);
		}
		if(!r){
			query_t q = { &doc, &data, c->keys != NULL, c };
			lg_graph_opts_t o = { 0 };
			if(opts)
				o = *opts;
			o.keys = ovr.n ? ovr.p : keys.p;
			o.keys_len = ovr.n ? ovr.n : keys.n;
			o.job_flags = flags;
			lg_job_new_t *nj;
			if(!(r = lg_job_new(lg, id, &o, &nj))){
				if((r = build_query(lg_job_graph(nj), &q)))
					lg_job_discard(nj);
				else
					r = lg_job_publish(nj, fin);
			}
		}
	}
	if(!r && idout)
		memcpy(idout, fin, sizeof fin);
	free(doc.p);
	free(keys.p);
	free(ovr.p);
	free(data.p);
	return r;
}
