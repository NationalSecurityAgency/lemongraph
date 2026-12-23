#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "db.h"
#include "export.h"
#include "graph_int.h"
#include "import.h"
#include "ingest.h"
#include "jwalk.h"
#include "keys.h"
#include "lg_error.h"
#include "lg_error_int.h"
#include "lgutil.h"
#include "merge.h"

typedef struct {
	lg_graph_t g;
	lg_graph_txn_t txn;               // the one write txn the second pass applies everything in
	lg_t *lg;
	const void *kc;                // the job's key schema: stable for the life of the graph, so usable outside any txn
	size_t kcn, nk[2];
	const lg_keyfield_t *kf[2];
	size_t chunk;
	int any_schema, dry;           // dry: the validation pass, which writes nothing
	const uint8_t *docs, *p, *end;
	size_t line;
	uint64_t want_nodes, want_edges, nodes, edges, done_nodes, done_edges;
	slice_t *nkey; // node key objects by index: edge records name their endpoints with them
	size_t ncap;
	lg_jbuf_t batch;  // the open ingest body: {"nodes"|"edges":[ records ... (closed on flush)
	size_t items, dstart, ds[2], de[2];  // lines in the open document, where it starts, the closed documents of the chunk
	int on_edges, nd;
	uint64_t pend[2];                    // node and edge lines in the closed documents, not yet committed
} imp_t;

static lg_err_t bad(imp_t *im, const char *fmt, ...) __attribute__((format(printf, 2, 3)));
static lg_err_t bad(imp_t *im, const char *fmt, ...){
	char msg[200];
	va_list ap;
	va_start(ap, fmt);
	vsnprintf(msg, sizeof msg, fmt, ap);
	va_end(ap);
	if(im->line)
		lg_set_error(im->lg, LG_E_BAD_ARG, "import: line %zu: %s", im->line, msg);
	else
		lg_set_error(im->lg, LG_E_BAD_ARG, "import: %s", msg);
	return LG_E_BAD_ARG;
}

// the next record of the input array: 1 got one, 0 at the array's close, -1 malformed or cut short
static int next_doc(imp_t *im, slice_t *v){
	if(im->p >= im->end)
		return -1;
	if(*im->p == JSB_ARR_END)
		return 0;
	lg_jw_t w = { im->p, im->end, NULL };
	if(!lg_jw_value(&w, &v->p, &v->n))
		return -1;
	im->p = w.p;
	im->line++;
	return 1;
}

static void add_inner(lg_jbuf_t *b, slice_t obj){ lg_jbuf_add(b, obj.p + 1, obj.n - 2); }

// The pending chunk is up to two closed ingest documents (nodes, then edges) and the open one being filled, all in `batch`;
// the closed ones are applied together, and the log segment ends there (lg_graph_txn_split).
static lg_err_t start_batch(imp_t *im, int edges){
	im->dstart = im->batch.n;
	lg_jbuf_byte(&im->batch, JSB_OBJ);
	lg_w_key(&im->batch, edges ? "edges" : "nodes");
	lg_jbuf_byte(&im->batch, JSB_ARR);
	im->items = 0;
	im->on_edges = edges;
	return im->batch.err ? LG_E_NOMEM : LG_OK;
}

static lg_err_t close_batch(imp_t *im){
	if(!im->items){
		im->batch.n = im->dstart;
		return LG_OK;
	}
	lg_jbuf_byte(&im->batch, JSB_ARR_END);
	lg_jbuf_byte(&im->batch, JSB_OBJ_END);
	lg_jbuf_byte(&im->batch, JSB_DOC_END);
	if(im->batch.err)
		return LG_E_NOMEM;
	im->ds[im->nd] = im->dstart;
	im->de[im->nd++] = im->batch.n;
	im->pend[im->on_edges] += im->items;
	im->items = 0;
	return LG_OK;
}

// the closed documents into the import's transaction, then a transaction boundary in the log
static lg_err_t apply(imp_t *im){
	lg_err_t r = LG_OK;
	for(int i = 0; !r && i < im->nd; i++)
		r = lg_ingest_data(im->txn, im->batch.p + im->ds[i], im->de[i] - im->ds[i], NULL);
	if(!r)
		r = lg_graph_txn_error(im->txn);
	if(!r)
		r = lg_graph_txn_split(im->txn);
	return r;
}

// ends the chunk (the open document is closed first) and starts the next one on the same side
static lg_err_t flush(imp_t *im){
	int edges = im->on_edges;
	lg_err_t r = LG_OK;
	if(im->dry){
		im->items = 0;
		im->batch.n = 0;
		im->nd = 0;
		return start_batch(im, edges);
	}
	if(!(r = close_batch(im)) && im->nd && !(r = apply(im))){
		im->done_nodes += im->pend[0];
		im->done_edges += im->pend[1];
	}
	im->pend[0] = im->pend[1] = 0;
	im->nd = 0;
	im->batch.n = 0;
	return r ? r : start_batch(im, edges);
}

static lg_err_t header(imp_t *im, slice_t h){
	slice_t fmt = { 0 }, ver = { 0 }, keys = { 0 }, nodes = { 0 }, edges = { 0 };
	if(h.p[0] != JSB_OBJ)
		return bad(im, "the first element must be the lg-export header object");
	lg_jw_t w = { h.p + 1, h.p + h.n, NULL };
	const uint8_t *k, *v;
	size_t kn, vn;
	slice_t again = { 0 }; // the first member given twice: reported once the format is known to be ours
	int r;
	while((r = lg_jw_member(&w, &k, &kn, &v, &vn)) > 0){
		// the members import reads; the rest of the header describes the request that made the export
		slice_t *to = KEY_IS(k, kn, "format") ? &fmt : KEY_IS(k, kn, "version") ? &ver : KEY_IS(k, kn, "keys") ? &keys :
		              KEY_IS(k, kn, "nodes") ? &nodes : KEY_IS(k, kn, "edges") ? &edges : NULL;
		if(to && to->p && !again.p)
			again = (slice_t){ k, kn };
		else if(to)
			*to = (slice_t){ v, vn };
	}
	if(r < 0)
		return bad(im, "malformed header");
	if(fmt.p && str_is(fmt.p, fmt.n, "lg-dump")){
		lg_set_error(im->lg, LG_E_VERSION, "import: this is an lg-dump, not an lg-export (restore it instead)");
		return LG_E_VERSION;
	}
	if(!fmt.p || !str_is(fmt.p, fmt.n, "lg-export")){
		lg_set_error(im->lg, LG_E_VERSION, "import: not an lg-export document");
		return LG_E_VERSION;
	}
	if(again.p)
		return bad(im, "repeated header member '%.*s'", (int)again.n, (const char *)again.p);
	uint64_t version;
	if(!ver.p || ver.p[0] != JSB_NUM)
		return bad(im, "bad header version");
	if(u64_parse(ver.p, ver.n, UINT32_MAX, &version) || version != LG_EXPORT_VERSION){ // any other number: not one this build reads
		lg_set_error(im->lg, LG_E_VERSION, "import: unsupported lg-export version %.*s (this build reads %d)", (int)(ver.n - 1), (const char *)ver.p + 1, LG_EXPORT_VERSION);
		return LG_E_VERSION;
	}
	if(!keys.p || keys.p[0] != JSB_OBJ || !nodes.p || !edges.p || u64_parse(nodes.p, nodes.n, UINT64_MAX, &im->want_nodes) || u64_parse(edges.p, edges.n, UINT64_MAX, &im->want_edges))
		return bad(im, "the header needs keys, nodes and edges");
	lg_jbuf_t mine = { 0 };
	char why[96];
	lg_err_t kr = lg_keys_parse(keys.p, keys.n, &mine, why, sizeof why);
	if(kr){
		free(mine.p);
		return kr == LG_E_BAD_ARG ? bad(im, "header keys: %s", why) : kr;
	}
	int same = im->any_schema || (im->kcn == mine.n && !memcmp(im->kc, mine.p, mine.n));
	free(mine.p);
	if(!same){
		lg_set_error(im->lg, LG_E_SCHEMA, "import: the document's key schema does not match the job's (names, types, nullability and order must be identical)");
		return LG_E_SCHEMA;
	}
	return LG_OK;
}

typedef struct { slice_t t, i, src, tgt, key, props, nodes, edges; } line_t;

static lg_err_t scan_line(imp_t *im, slice_t l, line_t *o, int *kind){
	memset(o, 0, sizeof *o);
	if(l.p[0] != JSB_OBJ)
		return bad(im, "a line must be an object");
	lg_jw_t w = { l.p + 1, l.p + l.n, NULL };
	const uint8_t *k, *v;
	size_t kn, vn;
	int r;
	while((r = lg_jw_member(&w, &k, &kn, &v, &vn)) > 0){
		slice_t s = { v, vn }, *to = NULL;
		if(KEY_IS(k, kn, "t")) to = &o->t;
		else if(KEY_IS(k, kn, "i")) to = &o->i;
		else if(KEY_IS(k, kn, "src")) to = &o->src;
		else if(KEY_IS(k, kn, "tgt")) to = &o->tgt;
		else if(KEY_IS(k, kn, "key")) to = &o->key;
		else if(KEY_IS(k, kn, "props")) to = &o->props;
		else if(KEY_IS(k, kn, "nodes")) to = &o->nodes;
		else if(KEY_IS(k, kn, "edges")) to = &o->edges;
		else
			return bad(im, "unknown member \"%.*s\"", (int)kn, (const char *)k);
		if(to->p)
			return bad(im, "duplicate member \"%.*s\"", (int)kn, (const char *)k);
		*to = s;
	}
	if(r < 0)
		return bad(im, "malformed line");
	if(!o->t.p)
		return bad(im, "missing \"t\"");
	*kind = str_is(o->t.p, o->t.n, "n") ? 'n' : str_is(o->t.p, o->t.n, "e") ? 'e' : str_is(o->t.p, o->t.n, "end") ? 'z' : 0;
	if(!*kind)
		return bad(im, "unknown line type");
	return LG_OK;
}

static int key_fits(const lg_keyfield_t *f, const uint8_t *v){
	if(v[0] == JSB_NULL)
		return f->nullable;
	return f->code == 's' ? v[0] == JSB_STR : f->code == 'n' ? v[0] == JSB_NUM : v[0] == JSB_TRUE || v[0] == JSB_FALSE;
}

// the key object must name exactly the schema's fields, each once
static lg_err_t check_key(imp_t *im, slice_t key, int edges){
	if(!key.p || key.p[0] != JSB_OBJ)
		return bad(im, "missing \"key\" object");
	const lg_keyfield_t *fl = im->kf[edges != 0];
	size_t nk = im->nk[edges != 0], got = 0;
	unsigned seen = 0;
	lg_jw_t w = { key.p + 1, key.p + key.n, NULL };
	const uint8_t *k, *v;
	size_t kn, vn;
	int r;
	while((r = lg_jw_member(&w, &k, &kn, &v, &vn)) > 0){
		size_t i = 0;
		while(i < nk && !(kn == fl[i].nlen && !memcmp(k, fl[i].name, kn)))
			i++;
		if(i == nk)
			return bad(im, "key member \"%.*s\" is not a key field of this job", (int)kn, (const char *)k);
		if(seen & (1u << i))
			return bad(im, "key field \"%.*s\" repeats", (int)kn, (const char *)k);
		if(!key_fits(&fl[i], v))
			return bad(im, "key field \"%.*s\" must be a %s%s", (int)kn, (const char *)k,
			           fl[i].code == 's' ? "string" : fl[i].code == 'n' ? "number" : "boolean", fl[i].nullable ? " or null" : "");
		seen |= 1u << i;
		got++;
	}
	if(r < 0)
		return bad(im, "malformed key");
	if(got != nk)
		return bad(im, "key must give all %zu key fields", nk);
	return LG_OK;
}

static lg_err_t check_props(imp_t *im, slice_t props, int edges){
	if(!props.p || props.p[0] != JSB_OBJ)
		return bad(im, "missing \"props\" object");
	const lg_keyfield_t *fl = im->kf[edges != 0];
	size_t nk = im->nk[edges != 0];
	lg_jbuf_t uniq = { 0 };
	lg_err_t dup = lg_obj_dedupe_top(&uniq, props.p, props.n);
	int has = uniq.n != 0;
	free(uniq.p);
	if(dup)
		return dup;
	if(has)
		return bad(im, "a property name repeats");
	lg_jw_t w = { props.p + 1, props.p + props.n, NULL };
	const uint8_t *k, *v;
	size_t kn, vn;
	int r;
	while((r = lg_jw_member(&w, &k, &kn, &v, &vn)) > 0){
		if(kn && k[0] == '$'){
			if(KEY_IS(k, kn, "$depth") || KEY_IS(k, kn, "$cost")){
				if(KEY_IS(k, kn, "$depth") == edges)
					return bad(im, KEY_IS(k, kn, "$depth") ? "$depth belongs on nodes, not edges" : "$cost belongs on edges, not nodes");
				if(!lg_json_non_negative(v, vn))
					return bad(im, "%s must be a non-negative number", KEY_IS(k, kn, "$depth") ? "$depth" : "$cost");
				continue;
			}
			lg_set_error(im->lg, LG_E_RESERVED_KEY, "import: line %zu: property \"%.*s\" is reserved", im->line, (int)kn, (const char *)k);
			return LG_E_RESERVED_KEY;
		}
		for(size_t i = 0; i < nk; i++)
			if(kn == fl[i].nlen && !memcmp(k, fl[i].name, kn))
				return bad(im, "property \"%.*s\" collides with a key field", (int)kn, (const char *)k);
	}
	return r < 0 ? bad(im, "malformed props") : LG_OK;
}

static lg_err_t line_index(imp_t *im, const line_t *l, uint64_t expect){
	uint64_t i;
	if(!l->i.p || u64_parse(l->i.p, l->i.n, UINT64_MAX, &i) || i != expect)
		return bad(im, "index must be %llu", (unsigned long long)expect);
	return LG_OK;
}

static lg_err_t node_line(imp_t *im, const line_t *l){
	lg_err_t r = line_index(im, l, im->nodes);
	if(!r && (l->src.p || l->tgt.p))
		r = bad(im, "a node line has no src or tgt");
	if(!r && im->nodes >= im->want_nodes)
		r = bad(im, "more nodes than the header declares");
	if(!r)
		r = check_key(im, l->key, 0);
	if(!r)
		r = check_props(im, l->props, 0);
	if(r)
		return r;
	if(im->nodes == im->ncap){
		size_t cap = im->ncap ? im->ncap * 2 : 1024;
		slice_t *p = realloc(im->nkey, cap * sizeof *p);
		if(!p)
			return LG_E_NOMEM;
		im->nkey = p;
		im->ncap = cap;
	}
	im->nkey[im->nodes++] = l->key;
	im->items++;
	if(im->dry)
		return LG_OK;
	lg_jbuf_byte(&im->batch, JSB_OBJ);
	add_inner(&im->batch, l->key);
	add_inner(&im->batch, l->props);
	lg_jbuf_byte(&im->batch, JSB_OBJ_END);
	return im->batch.err ? LG_E_NOMEM : LG_OK;
}

static lg_err_t endpoint(imp_t *im, slice_t v, const char *name, slice_t *out){
	uint64_t i;
	if(!v.p || u64_parse(v.p, v.n, UINT64_MAX, &i) || i >= im->nodes)
		return bad(im, "%s must index a node line", name);
	*out = im->nkey[i];
	return LG_OK;
}

static lg_err_t edge_line(imp_t *im, const line_t *l){
	slice_t s, t;
	lg_err_t r = line_index(im, l, im->edges);
	if(!r && im->edges >= im->want_edges)
		r = bad(im, "more edges than the header declares");
	if(!r)
		r = endpoint(im, l->src, "src", &s);
	if(!r)
		r = endpoint(im, l->tgt, "tgt", &t);
	if(!r)
		r = check_key(im, l->key, 1);
	if(!r)
		r = check_props(im, l->props, 1);
	if(r)
		return r;
	im->edges++;
	im->items++;
	if(im->dry)
		return LG_OK;
	lg_jbuf_byte(&im->batch, JSB_OBJ);
	add_inner(&im->batch, l->key);
	lg_w_key(&im->batch, "$src");
	lg_jbuf_add(&im->batch, s.p, s.n);
	lg_w_key(&im->batch, "$tgt");
	lg_jbuf_add(&im->batch, t.p, t.n);
	add_inner(&im->batch, l->props);
	lg_jbuf_byte(&im->batch, JSB_OBJ_END);
	return im->batch.err ? LG_E_NOMEM : LG_OK;
}

static lg_err_t run(imp_t *im){
	slice_t d;
	if(im->p >= im->end)
		return bad(im, "empty document");
	if(*im->p != JSB_ARR)
		return bad(im, "an lg-export is one JSON array");
	im->p++;
	im->line = 1; // the opening bracket is the first line, so a record's number is its line in the document
	int k = next_doc(im, &d);
	if(k <= 0)
		return k ? bad(im, "malformed or truncated document") : bad(im, "the array is empty");
	lg_err_t r = header(im, d);
	if(!r)
		r = start_batch(im, 0);
	for(;;){
		if(r)
			return r;
		if(im->batch.n >= im->chunk && (r = flush(im)))
			return r;
		k = next_doc(im, &d);
		if(k < 0)
			return bad(im, "malformed or truncated document");
		if(!k)
			return bad(im, "truncated: the end trailer is missing");
		line_t l;
		int kind;
		if((r = scan_line(im, d, &l, &kind)))
			return r;
		if(kind != 'z' && (l.nodes.p || l.edges.p))
			return bad(im, "unknown member \"%s\"", l.nodes.p ? "nodes" : "edges");
		if(kind == 'n'){
			if(im->on_edges)
				return bad(im, "a node line after an edge line");
			r = node_line(im, &l);
		}else if(kind == 'e'){
			if(!im->on_edges){
				if(im->nodes != im->want_nodes)
					return bad(im, "fewer nodes than the header declares");
				if(im->dry){
					im->items = 0;
					im->batch.n = 0;
				}else if((r = close_batch(im))){
					return r;
				}
				if((r = start_batch(im, 1)))
					return r;
			}
			r = edge_line(im, &l);
		}else{
			uint64_t n, e;
			if(!l.nodes.p || !l.edges.p || u64_parse(l.nodes.p, l.nodes.n, UINT64_MAX, &n) || u64_parse(l.edges.p, l.edges.n, UINT64_MAX, &e) || l.i.p || l.src.p || l.tgt.p || l.key.p || l.props.p)
				return bad(im, "malformed end trailer");
			if(n != im->nodes || e != im->edges || n != im->want_nodes || e != im->want_edges)
				return bad(im, "counts disagree (header %llu/%llu, found %llu/%llu, trailer %llu/%llu)",
				           (unsigned long long)im->want_nodes, (unsigned long long)im->want_edges,
				           (unsigned long long)im->nodes, (unsigned long long)im->edges, (unsigned long long)n, (unsigned long long)e);
			if(next_doc(im, &d))
				return bad(im, "data after the end trailer");
			if(im->end - im->p != 2 || im->p[1] != JSB_DOC_END)
				return bad(im, "malformed or truncated document");
			return flush(im);
		}
	}
}

static void restart(imp_t *im, int dry){
	im->dry = dry;
	im->p = im->docs;
	im->line = 0;
	im->nodes = im->edges = im->want_nodes = im->want_edges = im->done_nodes = im->done_edges = 0;
	im->items = im->dstart = 0;
	im->on_edges = im->nd = 0;
	im->pend[0] = im->pend[1] = 0;
	im->batch.n = 0;
}

static lg_err_t write_all(void *ud){
	imp_t *im = ud;
	restart(im, 0);
	lg_err_t r = lg_graph_txn_begin(im->g, NULL, 0, &im->txn);
	if(r)
		return r;
	r = run(im);
	if(r){
		lg_graph_txn_abort(im->txn);
		return r;
	}
	return lg_graph_txn_commit(im->txn);
}

lg_err_t lg_import(lg_graph_t g, const void *doc, size_t len, const lg_import_opts_t *o, uint64_t *nodes, uint64_t *edges){
	imp_t im = { .g = g, .lg = lg_graph_lg(g), .docs = doc, .end = (const uint8_t *)doc + len,
	             .chunk = o && o->chunk ? o->chunk : LG_IMPORT_CHUNK, .any_schema = o && o->any_schema };
	lg_graph_txn_t t;
	lg_err_t r = lg_graph_txn_begin(g, NULL, LG_RDONLY, &t);
	if(r)
		return r;
	r = lg_graph_keys(t, &im.kc, &im.kcn);
	im.nk[0] = lg_graph_key_fields(t, 0, &im.kf[0]);
	im.nk[1] = lg_graph_key_fields(t, 1, &im.kf[1]);
	lg_graph_txn_abort(t);
	if(!r){
		restart(&im, 1); // the whole document is checked before the first chunk is written
		r = run(&im);
	}
	// everything goes in one transaction, so it lands whole or not at all; a full map grows and redoes it
	if(!r)
		r = lg_graph_redo(g, write_all, &im);
	if(r)
		im.done_nodes = im.done_edges = 0;
	free(im.nkey);
	free(im.batch.p);
	if(nodes)
		*nodes = im.done_nodes;
	if(edges)
		*edges = im.done_edges;
	return r;
}
