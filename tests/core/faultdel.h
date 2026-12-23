/*
 * Deletes under fault injection (included by fault.c, which owns the driver).
 *
 * Every del-* scenario starts from one committed graph with history (hub node with a self loop, props, a prop on a prop, a
 * property with a splice chain, edge props, an earlier deletion) and runs one write txn full of deletes. The state is compared
 * as a snapshot: every log record, the present and every past as-of view (node/edge/prop iterators, adjacency, key-index seeks,
 * lgql matches), cross-checked against each other. An unfaulted run gives the two expected snapshots (before and after); a
 * failed txn must leave the first exactly, a successful one the second. A second pass runs each trial in-process on one handle:
 * after the failure (grow first if the map was "full") the same txn is redone and must give the unfaulted result, and a
 * reopen must show it too.
 */
#include <stdarg.h>

#define SNAP_MAX (1u << 18)

typedef struct { char *b; size_t n; int bad; } sn_t;

static char snap_want[2][SNAP_MAX]; /* expected snapshot before and after the txn, filled from the unfaulted run */

static void sn_add(sn_t *s, const char *fmt, ...){
	va_list ap;
	va_start(ap, fmt);
	int n = vsnprintf(s->b + s->n, SNAP_MAX - s->n, fmt, ap);
	va_end(ap);
	if(n < 0 || (size_t)n >= SNAP_MAX - s->n){
		fprintf(stderr, "snapshot buffer full\n");
		exit(2);
	}
	s->n += (size_t)n;
}

static void sn_bad(sn_t *s, const char *what, lg_txnid_t asof){
	sn_add(s, "INCONSISTENT as of %llu: %s\n", (unsigned long long)asof, what);
	s->bad = 1;
}

static int cmp_u64(const void *a, const void *b){
	uint64_t x = *(const uint64_t *)a, y = *(const uint64_t *)b;
	return x < y ? -1 : x > y;
}

#define SNAP_IDS 64

typedef struct { uint64_t v[SNAP_IDS]; size_t n; } ids_t;

/* closes the iterator; a NULL one is an empty list unless the txn failed */
static void ids_of(lg_graph_txn_t txn, lg_graph_iter_t it, ids_t *out, sn_t *s, lg_txnid_t asof, const char *what){
	lg_entry_t *e;
	out->n = 0;
	if(!it){
		if(lg_graph_txn_error(txn))
			sn_bad(s, what, asof);
		return;
	}
	while((e = lg_graph_iter_next(it))){
		if(out->n == SNAP_IDS){ fprintf(stderr, "snapshot id list full\n"); exit(2); }
		out->v[out->n++] = e->id;
		lg_mem_free(e);
	}
	lg_graph_iter_close(it);
}

static void ids_print(sn_t *s, const char *label, ids_t *l){
	sn_add(s, "  %s:", label);
	for(size_t i = 0; i < l->n; i++)
		sn_add(s, " %llu", (unsigned long long)l->v[i]);
	sn_add(s, "\n");
}

static int ids_has(const ids_t *l, uint64_t id){
	for(size_t i = 0; i < l->n; i++)
		if(l->v[i] == id)
			return 1;
	return 0;
}

static int ids_same_set(const ids_t *a, const ids_t *b){
	ids_t x = *a, y = *b;
	if(x.n != y.n)
		return 0;
	qsort(x.v, x.n, sizeof *x.v, cmp_u64);
	qsort(y.v, y.n, sizeof *y.v, cmp_u64);
	return !memcmp(x.v, y.v, x.n * sizeof *x.v);
}

/* a key field or property key for the snapshot: a key field is a jsb document, a property key is plain text */
static void sn_str(sn_t *s, lg_graph_txn_t txn, lg_strid_t id, int doc){
	size_t n = 0;
	char *p = id ? lg_graph_string(txn, id, &n) : NULL;
	if(!p || (doc && n < 2))
		sn_add(s, " ~");
	else
		sn_add(s, " %.*s", (int)(doc ? n - 2 : n), p + (doc ? 1 : 0));
}

static void sn_value(sn_t *s, lg_graph_txn_t txn, lg_prop_t *p){
	size_t n = 0;
	char *j = lg_graph_prop_json(txn, p, &n);
	if(j)
		sn_add(s, " = %.*s", (int)n, j);
	else
		sn_add(s, " = ?");
	lg_mem_free(j);
}

/* 1 if the node's (or edge's) first key field is the string `type` */
static int key0_is(lg_graph_txn_t txn, lg_strid_t id, const char *type){
	uint8_t buf[32];
	lg_keyval_t k = t_idk(buf, sizeof buf, type, strlen(type));
	size_t n = 0;
	char *p = lg_graph_string(txn, id, &n);
	return p && n == k.n && !memcmp(p, k.p, n);
}

static void snap_props(lg_graph_txn_t txn, sn_t *s, lg_txnid_t asof, const char *label, lg_graph_iter_t it){
	lg_entry_t *e;
	if(!it){
		if(lg_graph_txn_error(txn))
			sn_bad(s, label, asof);
		return;
	}
	while((e = lg_graph_iter_next(it))){
		lg_prop_t *p = (lg_prop_t *)e;
		sn_add(s, "  %s prop %llu", label, (unsigned long long)p->id);
		sn_str(s, txn, p->key, 0);
		sn_value(s, txn, p);
		sn_add(s, "\n");
		lg_mem_free(e);
	}
	lg_graph_iter_close(it);
}

static const struct { const char *type, *value; } SNAP_NAMES[] = {
	{ "t", "X" }, { "t", "A" }, { "t", "B" }, { "u", "C" }, { "t", "D" }, { "t", "N" },
};

/* one lgql query as of `asof`: the sorted tuples are printed; for a one-element chain the ids are also returned */
static void snap_ql(lg_graph_txn_t txn, sn_t *s, lg_txnid_t asof, const char *query, ids_t *single){
	char lines[SNAP_IDS][64];
	size_t nl = 0;
	lg_ql_t *q = NULL;
	lg_ql_iter_t *it = NULL;
	lg_ql_budget_t bud = { 0 };
	uint64_t ids[LG_QL_MAX_ELEMS];
	int r;
	if(single)
		single->n = 0;
	if(lg_ql_compile(NULL, query, NULL, NULL, NULL, &q) || lg_ql_open(txn, q, asof, &bud, &it)){
		lg_ql_free(q);
		sn_bad(s, query, asof);
		return;
	}
	size_t w = lg_ql_len(q);
	while((r = lg_ql_next(it, ids)) > 0){
		if(nl == SNAP_IDS){ fprintf(stderr, "snapshot lgql list full\n"); exit(2); }
		size_t at = 0;
		for(size_t i = 0; i < w; i++)
			at += (size_t)snprintf(lines[nl] + at, sizeof lines[nl] - at, "%s%llu", i ? "," : "", (unsigned long long)ids[i]);
		if(single && w == 1)
			single->v[single->n++] = ids[0];
		nl++;
	}
	if(r < 0)
		sn_bad(s, query, asof);
	lg_ql_close(it);
	lg_ql_free(q);
	for(size_t i = 1; i < nl; i++)
		for(size_t j = i; j > 0 && strcmp(lines[j - 1], lines[j]) > 0; j--){
			char t[64];
			memcpy(t, lines[j], sizeof t); memcpy(lines[j], lines[j - 1], sizeof t); memcpy(lines[j - 1], t, sizeof t);
		}
	sn_add(s, "  ql %s:", query);
	for(size_t i = 0; i < nl; i++)
		sn_add(s, " %s", lines[i]);
	sn_add(s, "\n");
}

/* the graph as of one txn, every index read against the plain scans */
static void snap_view(lg_graph_txn_t txn, sn_t *s, lg_txnid_t asof){
	ids_t nodes, edges, l, l2;
	sn_add(s, "as of %llu\n", (unsigned long long)asof);
	ids_of(txn, lg_graph_nodes(txn, asof), &nodes, s, asof, "nodes");
	ids_of(txn, lg_graph_edges(txn, asof), &edges, s, asof, "edges");
	ids_print(s, "nodes", &nodes);
	ids_print(s, "edges", &edges);
	if(lg_graph_nodes_count(txn, asof) != nodes.n)
		sn_bad(s, "nodes_count differs from the node scan", asof);
	if(lg_graph_edges_count(txn, asof) != edges.n)
		sn_bad(s, "edges_count differs from the edge scan", asof);

	/* adjacency: each edge is in the out list of its source and the in list of its target, and has live ends */
	size_t outsum = 0, insum = 0;
	for(size_t i = 0; i < nodes.n; i++){
		lg_node_t *n = (lg_node_t *)lg_graph_entry(txn, nodes.v[i]);
		if(!n){ sn_bad(s, "live node unreadable", asof); continue; }
		ids_of(txn, lg_graph_node_edges_out(txn, n, asof), &l, s, asof, "edges_out");
		for(size_t j = 0; j < l.n; j++){
			lg_edge_t *e = (lg_edge_t *)lg_graph_entry(txn, l.v[j]);
			if(!e || e->src != n->id || !ids_has(&edges, e->id) || !ids_has(&nodes, e->tgt))
				sn_bad(s, "out-edge not a live edge of the node, or a dangling end", asof);
			lg_mem_free(e);
		}
		outsum += l.n;
		sn_add(s, " node %llu", (unsigned long long)n->id);
		for(size_t k = 0; k < 2; k++)
			sn_str(s, txn, n->key[k], 1);
		sn_add(s, "\n");
		ids_print(s, "out", &l);
		ids_of(txn, lg_graph_node_edges_in(txn, n, asof), &l, s, asof, "edges_in");
		for(size_t j = 0; j < l.n; j++){
			lg_edge_t *e = (lg_edge_t *)lg_graph_entry(txn, l.v[j]);
			if(!e || e->tgt != n->id || !ids_has(&edges, e->id) || !ids_has(&nodes, e->src))
				sn_bad(s, "in-edge not a live edge of the node, or a dangling end", asof);
			lg_mem_free(e);
		}
		insum += l.n;
		ids_print(s, "in", &l);
		ids_of(txn, lg_graph_node_edges(txn, n, asof), &l2, s, asof, "edges_both");
		ids_print(s, "both", &l2);
		snap_props(txn, s, asof, "node", lg_graph_node_props(txn, n, asof));
		lg_mem_free(n);
	}
	if(outsum != edges.n || insum != edges.n)
		sn_bad(s, "adjacency does not cover the edge scan", asof);
	for(size_t i = 0; i < edges.n; i++){
		lg_edge_t *e = (lg_edge_t *)lg_graph_entry(txn, edges.v[i]);
		if(!e){ sn_bad(s, "live edge unreadable", asof); continue; }
		sn_add(s, " edge %llu %llu->%llu", (unsigned long long)e->id, (unsigned long long)e->src, (unsigned long long)e->tgt);
		for(size_t k = 0; k < 2; k++)
			sn_str(s, txn, e->key[k], 1);
		sn_add(s, "\n");
		snap_props(txn, s, asof, "edge", lg_graph_edge_props(txn, e, asof));
		lg_mem_free(e);
	}
	snap_props(txn, s, asof, "graph", lg_graph_props(txn, asof));

	/* the key index: a one-field seek is the scan filtered on that field; a two-field seek and a lookup find exactly the live node */
	static const char *const ntypes[] = { "t", "u" }, *const etypes[] = { "e", "f", "x" };
	for(size_t t = 0; t < 2; t++){
		uint8_t b[32];
		lg_keyval_t k = t_idk(b, sizeof b, ntypes[t], strlen(ntypes[t]));
		ids_of(txn, lg_graph_nodes_prefix(txn, &k, 1, asof), &l, s, asof, "nodes_prefix");
		l2.n = 0;
		for(size_t i = 0; i < nodes.n; i++){
			lg_node_t *n = (lg_node_t *)lg_graph_entry(txn, nodes.v[i]);
			if(n && key0_is(txn, n->key[0], ntypes[t]))
				l2.v[l2.n++] = n->id;
			lg_mem_free(n);
		}
		if(!ids_same_set(&l, &l2))
			sn_bad(s, "nodes_prefix(type) differs from the filtered node scan", asof);
	}
	for(size_t t = 0; t < sizeof etypes / sizeof *etypes; t++){
		uint8_t b[32];
		lg_keyval_t k = t_idk(b, sizeof b, etypes[t], strlen(etypes[t]));
		ids_of(txn, lg_graph_edges_prefix(txn, &k, 1, asof), &l, s, asof, "edges_prefix");
		l2.n = 0;
		for(size_t i = 0; i < edges.n; i++){
			lg_edge_t *e = (lg_edge_t *)lg_graph_entry(txn, edges.v[i]);
			if(e && key0_is(txn, e->key[0], etypes[t]))
				l2.v[l2.n++] = e->id;
			lg_mem_free(e);
		}
		if(!ids_same_set(&l, &l2))
			sn_bad(s, "edges_prefix(type) differs from the filtered edge scan", asof);
	}
	for(size_t i = 0; i < sizeof SNAP_NAMES / sizeof *SNAP_NAMES; i++){
		uint8_t b0[32], b1[32];
		lg_keyval_t k[2] = { t_idk(b0, sizeof b0, SNAP_NAMES[i].type, strlen(SNAP_NAMES[i].type)),
		                     t_idk(b1, sizeof b1, SNAP_NAMES[i].value, strlen(SNAP_NAMES[i].value)) };
		lg_node_t *n = lg_graph_node_lookup(txn, k, 2, asof);
		ids_of(txn, lg_graph_nodes_prefix(txn, k, 2, asof), &l, s, asof, "nodes_prefix2");
		if(n ? (l.n != 1 || l.v[0] != n->id || !ids_has(&nodes, n->id)) : l.n != 0)
			sn_bad(s, "node_lookup and the two-field seek disagree, or find a node the scan does not", asof);
		sn_add(s, " name %s/%s -> %llu\n", SNAP_NAMES[i].type, SNAP_NAMES[i].value, n ? (unsigned long long)n->id : 0ull);
		lg_mem_free(n);
	}

	/* lgql reads the same indexes: n() and e() are the scans, n(k=*) the nodes that have a live property k */
	snap_ql(txn, s, asof, "n()", &l);
	if(!ids_same_set(&l, &nodes))
		sn_bad(s, "lgql n() differs from the node scan", asof);
	snap_ql(txn, s, asof, "e()", &l);
	if(!ids_same_set(&l, &edges))
		sn_bad(s, "lgql e() differs from the edge scan", asof);
	snap_ql(txn, s, asof, "n(type='t')", &l);
	snap_ql(txn, s, asof, "n(k=*)", &l);
	l2.n = 0;
	for(size_t i = 0; i < nodes.n; i++){
		lg_node_t *n = (lg_node_t *)lg_graph_entry(txn, nodes.v[i]);
		lg_prop_t *p = n ? lg_graph_node_get(txn, n, "k", 1, asof) : NULL;
		if(p)
			l2.v[l2.n++] = n->id;
		lg_mem_free(p); lg_mem_free(n);
	}
	if(!ids_same_set(&l, &l2))
		sn_bad(s, "lgql n(k=*) differs from the property scan", asof);
	snap_ql(txn, s, asof, "n()->n()", NULL);
	snap_ql(txn, s, asof, "n()<-e(type='e')-n()", NULL);
	snap_ql(txn, s, asof, "e(type='f')", NULL);
}

static void snap_txn(lg_graph_txn_t txn, sn_t *s){
	lg_txnid_t next = lg_graph_txn_next_id(txn);
	lg_logid_t logs = lg_graph_log_next_id(txn);
	sn_add(s, "next txn %llu, next log id %llu\n", (unsigned long long)next, (unsigned long long)logs);
	for(lg_logid_t id = 1; id < logs; id++){
		lg_entry_t *e = lg_graph_entry(txn, id);
		if(!e){ sn_bad(s, "log record unreadable", 0); continue; }
		sn_add(s, "log %llu txn %llu type %d next %llu", (unsigned long long)id, (unsigned long long)lg_graph_log_txnid(txn, id),
		       e->rectype, (unsigned long long)e->next);
		if(LG_GRAPH_NODE == e->rectype || LG_GRAPH_EDGE == e->rectype){
			if(LG_GRAPH_EDGE == e->rectype)
				sn_add(s, " %llu->%llu", (unsigned long long)((lg_edge_t *)e)->src, (unsigned long long)((lg_edge_t *)e)->tgt);
			for(size_t k = 0; k < 2; k++)
				sn_str(s, txn, LG_GRAPH_NODE == e->rectype ? ((lg_node_t *)e)->key[k] : ((lg_edge_t *)e)->key[k], 1);
		}else if(LG_GRAPH_PROP == e->rectype){
			lg_prop_t *p = (lg_prop_t *)e;
			sn_add(s, " parent %llu", (unsigned long long)p->pid);
			sn_str(s, txn, p->key, 0);
			if(LG_VAL_SPLICE == p->val)
				sn_add(s, " splice");
			sn_value(s, txn, p);
		}
		sn_add(s, "\n");
		lg_mem_free(e);
	}
	for(lg_txnid_t t = 0; t < next; t++)
		snap_view(txn, s, t);
	if(lg_graph_txn_error(txn))
		sn_bad(s, "the read txn recorded an error", 0);
}

/* the snapshot of an open graph (no txn open on it); 0 on success, -1 if the read txn could not start */
static int snap_graph(lg_graph_t g, char *out, int *consistent){
	*consistent = 0;
	lg_graph_txn_t txn = t_begin(g, NULL, DB_RDONLY);
	if(!txn)
		return -1;
	sn_t s = { out, 0, 0 };
	out[0] = 0;
	snap_txn(txn, &s);
	lg_graph_txn_abort(txn);
	*consistent = !s.bad;
	return 0;
}

static int snap_path(const char *path, char *out, int *consistent){
	*consistent = 0;
	lg_graph_t g = t_open(NULL, path, LG_RDONLY, NULL);
	if(!g)
		return -1;
	int r = snap_graph(g, out, consistent);
	lg_graph_close(g);
	return r;
}

/* the expected snapshots come from the unfaulted dry run: before = after prepare, after = after the scenario */
static void snap_expect(int which, const char *path){
	int ok = 0;
	if(snap_path(path, snap_want[which], &ok) || !ok){
		fprintf(stderr, "unfaulted snapshot %d is %s\n%s", which, "inconsistent or unreadable", snap_want[which]);
		exit(2);
	}
}

/* 0 = the state before the txn, 1 = after it, -1 = anything else (or inconsistent) */
static int snap_observe(const char *path){
	static char got[SNAP_MAX];
	int ok;
	if(snap_path(path, got, &ok) || !ok)
		return -1;
	if(!strcmp(got, snap_want[0]))
		return 0;
	return !strcmp(got, snap_want[1]) ? 1 : -1;
}

/* ---- the committed graph the deletes run on ---- */

typedef struct { void *p[32]; int n; } hold_t;

static void *hold(hold_t *h, void *p){
	if(p){
		if(h->n == 32) abort();
		h->p[h->n++] = p;
	}
	return p;
}

static void hold_free(hold_t *h){
	while(h->n)
		lg_mem_free(h->p[--h->n]);
}

#define NEED(x) do{ if(!(x)){ if(verbose) fprintf(stderr, "step failed line %d\n", __LINE__); return 0; } }while(0)

static lg_node_t *dnode(lg_graph_txn_t txn, hold_t *h, const char *t, const char *v){
	return hold(h, t_node_lookup(txn, t, 1, v, 1, 0));
}

static lg_edge_t *dedge(lg_graph_txn_t txn, hold_t *h, lg_node_t *s, lg_node_t *d, const char *t, const char *v){
	return s && d ? hold(h, t_edge_lookup(txn, s, d, t, 1, v, 1, 0)) : NULL; /* an injected failure of an earlier lookup */
}

static lg_node_t *nres(lg_graph_txn_t txn, hold_t *h, const char *t, const char *v){
	return hold(h, t_node_resolve(txn, t, 1, v, 1));
}

static lg_edge_t *eres(lg_graph_txn_t txn, hold_t *h, lg_node_t *s, lg_node_t *d, const char *t, const char *v){
	return hold(h, t_edge_resolve(txn, s, d, t, 1, v, 1));
}

static lg_prop_t *nset(lg_graph_txn_t txn, hold_t *h, lg_node_t *n, const char *k, const char *json){
	return hold(h, lg_graph_node_set_json(txn, n, k, strlen(k), json, strlen(json)));
}

static lg_prop_t *nset_doc(lg_graph_txn_t txn, hold_t *h, lg_node_t *n, int variant){
	char *j = doc_json(variant);
	return nset(txn, h, n, "doc", j);
}

#define PNEED(x) do{ if(!(x)) return -1; }while(0)

/* three committed txns: the graph, then a property chain and an earlier deletion */
static int dprep_txns(lg_graph_t g){
	hold_t h = { { 0 }, 0 };
	lg_graph_txn_t txn = t_begin(g, NULL, 0);
	if(!txn) return -1;
	lg_node_t *a, *b, *c, *d;
	PNEED(nres(txn, &h, "t", "X"));
	PNEED(a = nres(txn, &h, "t", "A"));
	PNEED(b = nres(txn, &h, "t", "B"));
	PNEED(c = nres(txn, &h, "u", "C"));
	PNEED(d = nres(txn, &h, "t", "D"));
	PNEED(eres(txn, &h, a, b, "e", "1"));
	PNEED(eres(txn, &h, a, c, "e", "2"));
	PNEED(eres(txn, &h, c, a, "f", "3"));
	PNEED(eres(txn, &h, b, d, "e", "4"));
	PNEED(eres(txn, &h, a, a, "e", "5"));
	PNEED(eres(txn, &h, c, d, "x", "6"));
	PNEED(nset(txn, &h, a, "k", "\"v\""));
	PNEED(hold(&h, lg_graph_edge_set_json(txn, dedge(txn, &h, a, b, "e", "1"), "p", 1, "1", 1)));
	PNEED(hold(&h, lg_graph_set_json(txn, "g", 1, "1", 1)));
	PNEED(nset(txn, &h, b, "old", "1"));
	PNEED(nset_doc(txn, &h, a, 0));
	hold_free(&h);
	if(lg_graph_txn_commit(txn)) return -1;

	PNEED(txn = t_begin(g, NULL, 0));
	PNEED(a = dnode(txn, &h, "t", "A"));
	PNEED(b = dnode(txn, &h, "t", "B"));
	PNEED(nset_doc(txn, &h, a, 1));
	lg_graph_node_unset(txn, b, "old", 3);
	PNEED(lg_graph_delete(txn, (lg_entry_t *)dedge(txn, &h, dnode(txn, &h, "u", "C"), dnode(txn, &h, "t", "D"), "x", "6")));
	PNEED(!lg_graph_txn_error(txn));
	hold_free(&h);
	if(lg_graph_txn_commit(txn)) return -1;

	PNEED(txn = t_begin(g, NULL, 0));
	PNEED(a = dnode(txn, &h, "t", "A"));
	PNEED(nset_doc(txn, &h, a, 2));
	PNEED(hold(&h, lg_graph_edge_set_json(txn, dedge(txn, &h, a, dnode(txn, &h, "t", "B"), "e", "1"), "p", 1, "2", 1)));
	lg_prop_t *doc = hold(&h, lg_graph_node_get(txn, a, "doc", 3, 0));
	PNEED(doc && LG_VAL_SPLICE == doc->val); /* the chain really is splices */
	hold_free(&h);
	return lg_graph_txn_commit(txn) ? -1 : 0;
}

static int dprep(const char *path){
	lg_graph_opts_t o = { .sync = LG_SYNC_NONE }; /* setup, not under test; a crash of this process would only lose the trial */
	lg_graph_t g = t_open(NULL, path, LG_OPEN_CREATE, &o);
	if(!g) return -1;
	int r = dprep_txns(g);
	lg_graph_close(g);
	return r;
}

/* the last failure of the scenario txn (a begin, a step, or the commit), for the redo pass */
static lg_err_t del_err;

static int del_run(lg_graph_t g, int (*body)(lg_graph_txn_t, hold_t *)){
	hold_t h = { { 0 }, 0 };
	lg_graph_txn_t txn = NULL;
	del_err = lg_graph_txn_begin(g, NULL, 0, &txn);
	if(del_err)
		return CLEAN_FAIL;
	if(!body(txn, &h)){
		del_err = lg_graph_txn_error(txn);
		if(!del_err)
			del_err = lg_graph_txn_last_error(txn);
		hold_free(&h);
		lg_graph_txn_abort(txn);
		return CLEAN_FAIL;
	}
	hold_free(&h);
	del_err = lg_graph_txn_commit(txn);
	return del_err ? CLEAN_FAIL : 0;
}

#define DEL_BODY(name) static int body_##name(lg_graph_txn_t txn, hold_t *h)
#define DEL_RUN(name) static int run_##name(lg_graph_t g){ return del_run(g, body_##name); }
/* a NULL target is a lookup that an injected fault failed */
static int del_ok(lg_graph_txn_t txn, lg_entry_t *e){
	return e && lg_graph_delete(txn, e) && !lg_graph_txn_error(txn);
}
#define DEL(txn, x) del_ok(txn, (lg_entry_t *)(x))

/* a hub: three kinds of edges, a self loop, props, a prop on a prop, a splice chain; the cascade takes all of it */
DEL_BODY(node){
	lg_node_t *a;
	NEED(a = dnode(txn, h, "t", "A"));
	NEED(DEL(txn, a));
	return 1;
}
DEL_RUN(node)

/* edges alone: one with props, the self loop, one that ends at a node with other edges */
DEL_BODY(edge){
	lg_node_t *a, *b, *c, *d;
	NEED(a = dnode(txn, h, "t", "A"));
	NEED(b = dnode(txn, h, "t", "B"));
	NEED(c = dnode(txn, h, "u", "C"));
	NEED(d = dnode(txn, h, "t", "D"));
	NEED(DEL(txn, dedge(txn, h, a, b, "e", "1")));
	NEED(DEL(txn, dedge(txn, h, a, a, "e", "5")));
	NEED(DEL(txn, dedge(txn, h, b, d, "e", "4")));
	NEED(DEL(txn, dedge(txn, h, c, a, "f", "3")));
	return 1;
}
DEL_RUN(edge)

/* every kind of target in one txn: a node, a property that has a child property, a graph-level property, an edge */
DEL_BODY(mixed){
	lg_node_t *a, *b, *d;
	NEED(a = dnode(txn, h, "t", "A"));
	NEED(b = dnode(txn, h, "t", "B"));
	NEED(d = dnode(txn, h, "t", "D"));
	NEED(DEL(txn, hold(h, lg_graph_node_get(txn, a, "k", 1, 0))));
	NEED(DEL(txn, hold(h, lg_graph_get(txn, "g", 1, 0))));
	NEED(DEL(txn, dedge(txn, h, b, d, "e", "4")));
	NEED(DEL(txn, dnode(txn, h, "u", "C")));
	return 1;
}
DEL_RUN(mixed)

/* deleting again what is gone: the cascade's victims and a node already deleted in this txn are refused without poisoning the txn.
 * Under a fault a refusal can also be the fault itself; what must never happen is a second deletion taking effect. */
DEL_BODY(twice){
	lg_node_t *a, *b;
	lg_edge_t *e;
	NEED(a = dnode(txn, h, "t", "A"));
	NEED(b = dnode(txn, h, "t", "B"));
	NEED(e = dedge(txn, h, a, b, "e", "1"));
	NEED(DEL(txn, b));
	/* a repeated delete that goes through is left for the commit and the comparison to judge */
	if(lg_graph_delete(txn, (lg_entry_t *)b))
		return 1;
	NEED(LG_E_NOT_FOUND == lg_graph_txn_last_error(txn) || lg_graph_txn_error(txn));
	if(lg_graph_delete(txn, (lg_entry_t *)e))
		return 1;
	NEED(LG_E_NOT_FOUND == lg_graph_txn_last_error(txn) || lg_graph_txn_error(txn));
	if(!lg_graph_txn_error(txn))
		NEED(DEL(txn, dnode(txn, h, "t", "D")));
	return 1;
}
DEL_RUN(twice)

/* delete, then make the same names again in the txn (new records, same keys) */
DEL_BODY(recreate){
	lg_node_t *a, *a2, *b;
	NEED(a = dnode(txn, h, "t", "A"));
	NEED(b = dnode(txn, h, "t", "B"));
	NEED(DEL(txn, a));
	NEED(a2 = nres(txn, h, "t", "A"));
	NEED(a2->id != a->id);
	NEED(nset(txn, h, a2, "k", "\"n\""));
	NEED(eres(txn, h, a2, b, "e", "1"));
	NEED(!lg_graph_txn_error(txn));
	return 1;
}
DEL_RUN(recreate)

/* records made in the same txn deleted again in it, alongside a committed one, with a new splice chain on the way */
DEL_BODY(new){
	lg_node_t *n, *b;
	lg_edge_t *e;
	NEED(b = dnode(txn, h, "t", "B"));
	NEED(n = nres(txn, h, "t", "N"));
	NEED(e = eres(txn, h, n, b, "e", "9"));
	NEED(nset(txn, h, n, "k", "\"v\""));
	NEED(nset_doc(txn, h, n, 0));
	NEED(nset_doc(txn, h, n, 1));
	NEED(hold(h, lg_graph_edge_set_json(txn, e, "p", 1, "1", 1)));
	NEED(DEL(txn, e));
	NEED(DEL(txn, n));
	NEED(DEL(txn, dnode(txn, h, "t", "D")));
	return 1;
}
DEL_RUN(new)

/* more splices on a committed chain (the second replaces the first's materialized value), delete the property, set it afresh, then
 * delete the node that holds it */
DEL_BODY(splice){
	lg_node_t *a;
	lg_prop_t *doc;
	NEED(a = dnode(txn, h, "t", "A"));
	NEED(nset_doc(txn, h, a, 3));
	NEED(nset_doc(txn, h, a, 4));
	NEED(doc = hold(h, lg_graph_node_get(txn, a, "doc", 3, 0)));
	NEED(DEL(txn, doc));
	NEED(nset_doc(txn, h, a, 1));
	NEED(DEL(txn, a));
	return 1;
}
DEL_RUN(splice)

/* nested txns: a delete in the parent, a child that deletes the hub and is aborted, a child that deletes and commits, then more
 * in the parent. Any failed step abandons the whole thing (the child first). */
DEL_BODY(child){
	lg_node_t *a, *b, *c;
	lg_edge_t *e;
	lg_graph_txn_t ch = NULL;
	NEED(a = dnode(txn, h, "t", "A"));
	NEED(b = dnode(txn, h, "t", "B"));
	NEED(c = dnode(txn, h, "u", "C"));
	NEED(e = dedge(txn, h, b, dnode(txn, h, "t", "D"), "e", "4"));
	NEED(DEL(txn, e));

	NEED(!lg_graph_txn_begin(lg_graph_txn_graph(txn), txn, 0, &ch));
	if(!DEL(ch, a)){ lg_graph_txn_abort(ch); return 0; }
	lg_graph_txn_abort(ch);
	NEED(!lg_graph_txn_error(txn));

	NEED(!lg_graph_txn_begin(lg_graph_txn_graph(txn), txn, 0, &ch));
	if(!DEL(ch, c)){ lg_graph_txn_abort(ch); return 0; }
	NEED(!lg_graph_txn_commit(ch)); /* a failed commit has ended the child already */
	NEED(!lg_graph_txn_error(txn));

	NEED(DEL(txn, b));
	NEED(hold(h, lg_graph_set_json(txn, "z", 1, "1", 1)));
	return 1;
}
DEL_RUN(child)

/* a failed child delete must not leak past the child's abort: the child deletes and fails (aborted), the parent still commits its own */
DEL_BODY(child_undo){
	lg_node_t *a, *d;
	lg_graph_txn_t ch = NULL;
	NEED(a = dnode(txn, h, "t", "A"));
	NEED(d = dnode(txn, h, "t", "D"));
	NEED(!lg_graph_txn_begin(lg_graph_txn_graph(txn), txn, 0, &ch));
	if(!DEL(ch, a) || !DEL(ch, d)){ lg_graph_txn_abort(ch); return 0; }
	const int refused = !lg_graph_delete(ch, (lg_entry_t *)d) && LG_E_NOT_FOUND == lg_graph_txn_last_error(ch) && !lg_graph_txn_error(ch);
	lg_graph_txn_abort(ch);
	NEED(refused);
	NEED(DEL(txn, d));
	return 1;
}
DEL_RUN(child_undo)

/* ---- the in-process pass: fail, check, (grow,) redo, compare with the unfaulted result ---- */

struct redo_tally { int clean, done, again, bad; };

static int redo_trial(const struct scen *sc, const char *dir, unsigned long n, int err, struct redo_tally *t, char *what, size_t whatlen){
	static char got[SNAP_MAX];
	char path[512];
	int ok;
	snprintf(path, sizeof path, "%s/g.db", dir);
	if(sc->prepare(path)){ snprintf(what, whatlen, "prepare failed"); return 0; }
	lg_graph_t g = t_open(NULL, path, 0, NULL);
	if(!g){ snprintf(what, whatlen, "open failed"); return 0; }
	fflush(stderr);
	int saved = dup(2), quiet = open("/dev/null", O_WRONLY); /* the injector logs each hit; here nobody reads it */
	if(saved < 0 || quiet < 0 || dup2(quiet, 2) < 0){ snprintf(what, whatlen, "cannot silence stderr"); return 0; }
	close(quiet);
	db_fi_arm(n, err);
	int r = sc->run(g);
	db_fi_disarm();
	dup2(saved, 2);
	close(saved);
	if(r && CLEAN_FAIL != r){ snprintf(what, whatlen, "run returned %d", r); lg_graph_close(g); return 0; }
	if(snap_graph(g, got, &ok) || !ok || strcmp(got, snap_want[r ? 0 : 1])){
		snprintf(what, whatlen, "%s: this handle sees a state that is %s", r ? "after the failed txn" : "after the txn that survived the fault", ok ? "wrong" : "inconsistent");
		lg_graph_close(g);
		return 0;
	}
	if(r){
		t->clean++;
		if(LG_E_AGAIN == del_err){
			t->again++;
			lg_err_t ge = lg_graph_grow(g);
			if(ge){ snprintf(what, whatlen, "grow after AGAIN gave %s", lg_err_name(ge)); lg_graph_close(g); return 0; }
		}
		if(sc->run(g)){ snprintf(what, whatlen, "the redo failed: %s", lg_err_name(del_err)); lg_graph_close(g); return 0; }
		if(snap_graph(g, got, &ok) || !ok || strcmp(got, snap_want[1])){
			snprintf(what, whatlen, "the redo gave a different result from the unfaulted run");
			lg_graph_close(g);
			return 0;
		}
	}else{
		t->done++;
	}
	lg_graph_close(g);
	if(snap_path(path, got, &ok) || !ok || strcmp(got, snap_want[1])){
		snprintf(what, whatlen, "the reopened graph differs from the unfaulted result");
		return 0;
	}
	return 1;
}
