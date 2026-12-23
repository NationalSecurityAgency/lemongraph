/* Fuzz target: an LGQL query, from its text through the compiler (core/lgql_parse.c) to the matcher (core/lgql_match.c),
 * on a small graph built over several transactions (SEED below), as of every position in its history. The first input byte
 * picks how the rest is read:
 *   bit 0  lg_ql_compile_job (a job's query: a meta() gate allowed) instead of lg_ql_compile (a flow's)
 *   bit 1  tight compile limits (TIGHT), so that each LIMIT refusal is within reach
 * The rest is the query; a NUL in it ends the query and starts the filter (trailer items, as lgd's filter parameter).
 * Checks:
 *   - a refusal is PARSE or LIMIT, says why, and gives an offset inside the text (query and filter);
 *   - as of each position, the indexed search (lg_ql_open) and the full scan (lg_ql_open_plain) find the same matches;
 *   - every match holds where it was found (lg_ql_holds), its ids are nodes and edges where the chain says, and each edge
 *     element joins the node elements beside it;
 *   - the whole stream (lg_ql_open_stream from the start) finds what the latest ad hoc search does, and so does a scan seeded
 *     with every id (lg_ql_open_scan), once each element position is folded away;
 *   - the stream of each single txn holds there, and has every match that holds after the txn and did not before it;
 *   - the gate (lg_ql_meta) evaluates at every position.
 * Every run has a step budget (STEPS); one that runs out is not compared. The store is unlinked as soon as it is open.
 * LG_FUZZ_VERBOSE=1 in the environment prints each input's outcome and the match counts. */
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "graph_int.h"
#include "ingest.h"
#include "jbuf.h"
#include "json.h"
#include "lg.h"
#include "lg_ctx.h"
#include "lg_error_int.h"
#include "lgql.h"
#include "lgql_int.h"
#include "tmphelp.h"

int LLVMFuzzerTestOneInput(const uint8_t *data, size_t n);

/* One write per entry, so each is a txn of its own (txn i + 1). Between them: values of every kind, a nested object, sets,
 * a non-ASCII string, parallel edges, a reverse edge, a self-loop, a changed value, deleted and re-created nodes, an edge
 * deleted by its key, and a meta that changes. */
static const char SEED1[] =
	"{\"chains\":[[{\"type\":\"t\",\"value\":\"a\",\"n\":1,\"tags\":[\"x\",\"y\"],\"o\":{\"k\":{\"z\":[1,2]}}},"
	"{\"type\":\"e\",\"value\":\"1\",\"w\":0.5},{\"type\":\"t\",\"value\":\"b\",\"n\":2.5,\"s\":\"h\\u00e9llo\"},"
	"{\"type\":\"f\"},{\"type\":\"u\",\"value\":\"3\",\"ok\":true}]],"
	"\"nodes\":[{\"type\":\"u\",\"value\":\"gone\",\"tags\":[]}],\"meta\":{\"title\":\"seed\",\"n\":1}}";
static const char SEED2[] =
	"{\"chains\":[[{\"type\":\"t\",\"value\":\"a\"},{\"type\":\"e\",\"value\":\"2\"},{\"type\":\"t\",\"value\":\"b\",\"n\":3}],"
	"[{\"type\":\"t\",\"value\":\"b\"},{\"type\":\"e\"},{\"type\":\"t\",\"value\":\"a\",\"tags\":[\"z\"]}],"
	"[{\"type\":\"u\",\"value\":\"3\"},{\"type\":\"loop\"},{\"type\":\"u\",\"value\":\"3\"}],"
	"[{\"type\":\"u\",\"value\":\"gone\"},{\"type\":\"f\"},{\"type\":\"t\",\"value\":\"a\"}]],\"meta\":{\"n\":2,\"set\":[1,\"a\"]}}";
static const char SEED3[] =
	"{\"nodes\":[{\"type\":\"u\",\"value\":\"gone\",\"$delete\":true},{\"type\":\"t\",\"value\":\"c\",\"n\":-1,\"o\":{\"k\":1}}],"
	"\"edges\":[{\"type\":\"e\",\"value\":\"1\",\"$src\":{\"type\":\"t\",\"value\":\"a\"},\"$tgt\":{\"type\":\"t\",\"value\":\"b\"},"
	"\"$delete\":true}]}";
static const char SEED4[] =
	"{\"chains\":[[{\"type\":\"u\",\"value\":\"gone\",\"back\":1},{\"type\":\"e\",\"value\":null},{\"type\":\"t\",\"value\":\"c\",\"n\":0}]],"
	"\"nodes\":[{\"type\":\"t\",\"value\":\"b\",\"s\":\"bye\",\"$delete\":[\"n\"]}],\"meta\":{\"title\":\"later\"}}";
static const char *const SEED[] = { SEED1, SEED2, SEED3, SEED4 };
#define NSEED (sizeof SEED / sizeof SEED[0])

#define STEPS   20000 /* the step budget of each run */
#define MATCHES 4096  /* matches kept from each run; a run that finds more is not compared */

static const lg_ql_limits_t TIGHT = { 256, 6, 3, 4, 3, 8, 64 };

static const char UNSAID[] = "(no reason given)";

typedef struct {
	lg_t *lg;
	lg_graph_t g;
	int verbose;
} store_t;

static void fail(lg_t *lg, const char *what, lg_err_t rc){
	const char *m = "";
	if(lg)
		lg_last_error(lg, &m);
	fprintf(stderr, "fuzz lgql: %s (%s: %s)\n", what, lg_err_name(rc), m);
	abort();
}

typedef struct { const char *p; size_t n, off; } src_t;

static ssize_t rd(void *ud, void *buf, size_t len){
	src_t *s = ud;
	size_t k = s->n - s->off;
	if(k > len)
		k = len;
	memcpy(buf, s->p + s->off, k);
	s->off += k;
	return (ssize_t)k;
}

static void seed(store_t *s, const char *json){
	json_body_t b;
	json_err_t e;
	src_t src = { json, strlen(json), 0 };
	if(json_body_read(&b, rd, &src, 64, (size_t)1 << 20, &e) || !b.len)
		fail(NULL, "the seed does not read", LG_E_PARSE);
	lg_graph_txn_t t = NULL;
	lg_err_t rc = lg_graph_txn_begin(s->g, NULL, 0, &t);
	if(!rc)
		rc = lg_ingest(t, b.data, b.len, json == SEED[0], NULL);
	if(!rc)
		rc = lg_graph_txn_commit(t);
	else if(t)
		lg_graph_txn_abort(t);
	if(rc)
		fail(s->lg, "the seed is refused", rc);
	json_body_free(&b);
}

/* one store for the process: libFuzzer's entry point takes no context */
static store_t *store(void){
	static store_t s;
	if(s.g)
		return &s;
	const char *tmp = getenv("TMPDIR");
	char dir[4096], path[4200];
	snprintf(dir, sizeof dir, "%s/lg-fuzz-lgql-XXXXXX", tmp && *tmp ? tmp : "/tmp");
	t_tmpdir(dir);
	snprintf(path, sizeof path, "%s/g.db", dir);
	const char *v = getenv("LG_FUZZ_VERBOSE");
	s.verbose = v && *v && strcmp(v, "0");
	s.lg = lg_new();
	if(!s.lg)
		fail(NULL, "lg_new", LG_E_NOMEM);
	lg_err_t rc = lg_graph_open(s.lg, path, LG_OPEN_CREATE, NULL, &s.g);
	if(rc)
		fail(s.lg, "cannot open the store", rc);
	t_rm_all(dir);
	for(size_t i = 0; i < NSEED; i++)
		seed(&s, SEED[i]);
	return &s;
}

/* a run's matches: n tuples of k ids each, sorted when the run is done */
typedef struct {
	uint64_t *v;
	size_t n, k;
	int cut; /* the budget ran out or there were more than MATCHES: not comparable */
} set_t;

static size_t K; /* the tuple width qsort compares: set for the one sort under way */

static int tup_cmp(const void *a, const void *b){
	const uint64_t *x = a, *y = b;
	for(size_t i = 0; i < K; i++)
		if(x[i] != y[i])
			return x[i] < y[i] ? -1 : 1;
	return 0;
}

static void set_sort(set_t *s, int uniq){
	K = s->k;
	if(s->n)
		qsort(s->v, s->n, s->k * sizeof *s->v, tup_cmp);
	if(!uniq || !s->n)
		return;
	size_t w = 1;
	for(size_t r = 1; r < s->n; r++)
		if(tup_cmp(s->v + (w - 1) * s->k, s->v + r * s->k))
			memmove(s->v + w++ * s->k, s->v + r * s->k, s->k * sizeof *s->v);
	s->n = w;
}

static int set_has(const set_t *s, const uint64_t *ids){
	K = s->k;
	return s->n && bsearch(ids, s->v, s->n, s->k * sizeof *s->v, tup_cmp) != NULL;
}

static int set_eq(const set_t *a, const set_t *b){
	return a->n == b->n && (!a->n || !memcmp(a->v, b->v, a->n * a->k * sizeof *a->v));
}

static void set_free(set_t *s){
	free(s->v);
	*s = (set_t){ 0 };
}

/* reads it to the end into s (sorted); the iterator's error, LIMIT, is s->cut and not a failure */
static void drain(store_t *st, lg_ql_iter_t *it, const lg_ql_t *q, set_t *s){
	const size_t k = lg_ql_len(q);
	*s = (set_t){ calloc(MATCHES * k, sizeof *s->v), 0, k, 0 };
	if(!s->v)
		fail(NULL, "out of memory", LG_E_NOMEM);
	int r;
	while((r = lg_ql_next(it, s->v + s->n * k)) > 0)
		if(++s->n == MATCHES){
			s->cut = 1;
			break;
		}
	if(r < 0){
		if(lg_ql_iter_error(it) != LG_E_LIMIT)
			fail(st->lg, "a search fails", lg_ql_iter_error(it));
		s->cut = 1;
	}
	lg_ql_close(it);
	set_sort(s, 0);
}

static lg_ql_budget_t budget(store_t *s){
	return (lg_ql_budget_t){ STEPS, 0, 0, 0, s->lg };
}

/* an open that fails is out of budget or broken */
static int opened(store_t *s, lg_err_t rc, lg_ql_iter_t *it, set_t *out, const lg_ql_t *q){
	if(rc == LG_E_LIMIT){
		if(it)
			fail(s->lg, "a failed open leaves an iterator", rc);
		*out = (set_t){ NULL, 0, lg_ql_len(q), 1 };
		return 0;
	}
	if(rc || !it)
		fail(s->lg, "a search does not open", rc);
	return 1;
}

static void adhoc(store_t *s, lg_graph_txn_t t, const lg_ql_t *q, lg_txnid_t asof, int plain, set_t *out){
	lg_ql_budget_t b = budget(s);
	lg_ql_iter_t *it = NULL;
	lg_err_t rc = plain ? lg_ql_open_plain(t, q, asof, &b, &it) : lg_ql_open(t, q, asof, &b, &it);
	if(opened(s, rc, it, out, q))
		drain(s, it, q, out);
}

static void stream(store_t *s, lg_graph_txn_t t, const lg_ql_t *q, lg_txnid_t from, lg_txnid_t to, set_t *out){
	lg_ql_budget_t b = budget(s);
	lg_ql_iter_t *it = NULL;
	lg_txnid_t next = 0;
	lg_err_t rc = lg_ql_open_stream(t, q, from, to, &b, &next, &it);
	if(opened(s, rc, it, out, q)){
		drain(s, it, q, out);
		if(next != (to && to < lg_graph_txn_next_id(t) ? to : lg_graph_txn_next_id(t)))
			fail(s->lg, "a stream resolves its end wrongly", LG_E_INTERNAL);
	}
}

/* each match is one entity of the right kind per element, alive and passing its tests at pos, with every edge element
 * joining the node elements beside it */
static void check_matches(store_t *s, lg_graph_txn_t t, const lg_ql_t *q, lg_txnid_t pos, const set_t *m){
	const size_t k = m->k;
	for(size_t i = 0; i < m->n; i++){
		const uint64_t *ids = m->v + i * k;
		int holds = 0;
		lg_err_t rc = lg_ql_holds(t, q, pos, ids, &holds);
		if(rc)
			fail(s->lg, "a match cannot be checked", rc);
		if(!holds)
			fail(s->lg, "a match does not hold where it was found", LG_E_INTERNAL);
		for(size_t j = 0; j < k; j++){
			if(!lg_ql_is_edge(q, j))
				continue;
			if((j && lg_ql_is_edge(q, j - 1)) || (j + 1 < k && lg_ql_is_edge(q, j + 1)))
				fail(s->lg, "two edge elements side by side", LG_E_INTERNAL);
			lg_edge_t *e = lg_graph_edge(t, ids[j]);
			if(!e)
				fail(s->lg, "an edge element is not an edge", lg_graph_txn_error(t));
			const uint64_t a = j ? ids[j - 1] : 0, b = j + 1 < k ? ids[j + 1] : 0;
			int ok = (!a || a == e->src || a == e->tgt) && (!b || b == e->src || b == e->tgt);
			if(a && b)
				ok = ok && ((a == e->src && b == e->tgt) || (a == e->tgt && b == e->src));
			lg_mem_free(e);
			if(!ok)
				fail(s->lg, "an edge element does not join its neighbors", LG_E_INTERNAL);
		}
	}
}

/* every node and edge id the store has ever had, for a scan seeded with all of them */
static void all_ids(store_t *s, lg_graph_txn_t t, uint64_t **v, size_t *n, int edges){
	*v = NULL;
	*n = 0;
	size_t cap = 0;
	const lg_graph_iter_t it = edges ? lg_graph_edges(t, 0) : lg_graph_nodes(t, 0);
	lg_entry_t *e;
	while(it && (e = lg_graph_iter_next(it))){
		if(*n == cap && !(*v = realloc(*v, (cap = cap ? cap * 2 : 64) * sizeof **v)))
			fail(NULL, "out of memory", LG_E_NOMEM);
		(*v)[(*n)++] = e->id;
		lg_mem_free(e);
	}
	if(it)
		lg_graph_iter_close(it);
	else if(lg_graph_txn_error(t))
		fail(s->lg, "cannot list the ids", lg_graph_txn_error(t));
}

static int u64_cmp(const void *a, const void *b){
	const uint64_t x = *(const uint64_t *)a, y = *(const uint64_t *)b;
	return x < y ? -1 : x > y;
}

static void check_scan(store_t *s, lg_graph_txn_t t, const lg_ql_t *q, const set_t *latest){
	uint64_t *nodes, *edges;
	size_t nn, ne;
	all_ids(s, t, &nodes, &nn, 0);
	all_ids(s, t, &edges, &ne, 1);
	qsort(nodes, nn, sizeof *nodes, u64_cmp);
	qsort(edges, ne, sizeof *edges, u64_cmp);
	lg_ql_budget_t b = budget(s);
	lg_ql_iter_t *it = NULL;
	set_t sc;
	lg_err_t rc = lg_ql_open_scan(t, q, 0, nodes, nn, edges, ne, &b, &it);
	if(opened(s, rc, it, &sc, q)){
		drain(s, it, q, &sc);
		set_sort(&sc, 1);
	}
	set_t u = { latest->n ? malloc(latest->n * latest->k * sizeof *u.v) : NULL, latest->n, latest->k, 0 };
	if(latest->n){
		if(!u.v)
			fail(NULL, "out of memory", LG_E_NOMEM);
		memcpy(u.v, latest->v, latest->n * latest->k * sizeof *u.v);
	}
	set_sort(&u, 1);
	if(!sc.cut && !set_eq(&sc, &u))
		fail(s->lg, "a scan seeded with every id differs from the search", LG_E_INTERNAL);
	set_free(&u);
	set_free(&sc);
	free(nodes);
	free(edges);
}

static void run(store_t *s, lg_graph_txn_t t, const lg_ql_t *q){
	if(!lg_ql_len(q)){ // a gate alone: no chain to open
		lg_ql_iter_t *it = NULL;
		if(lg_ql_open(t, q, 0, NULL, &it) != LG_E_BAD_ARG || it)
			fail(s->lg, "a gate alone opens", LG_E_INTERNAL);
		return;
	}
	const lg_txnid_t end = lg_graph_txn_next_id(t);
	set_t *at = calloc(end + 1, sizeof *at); // at[p]: the search as of p (state before txn p); at[0] the latest
	if(!at)
		fail(NULL, "out of memory", LG_E_NOMEM);
	size_t total = 0;
	for(lg_txnid_t p = 0; p <= end; p++){
		if(p == 1)
			continue; // the same as 2 and everything before it: nothing
		set_t plain;
		adhoc(s, t, q, p, 0, &at[p]);
		adhoc(s, t, q, p, 1, &plain);
		if(!at[p].cut && !plain.cut && !set_eq(&at[p], &plain))
			fail(s->lg, "the indexed search and the full scan differ", LG_E_INTERNAL);
		set_free(&plain);
		check_matches(s, t, q, p ? p : end, &at[p]);
		total += at[p].n;
	}
	if(!at[0].cut && !at[end].cut && !set_eq(&at[0], &at[end]))
		fail(s->lg, "as of the end differs from the latest", LG_E_INTERNAL);
	set_t all;
	stream(s, t, q, 0, 0, &all);
	if(!all.cut && !at[0].cut && !set_eq(&all, &at[0]))
		fail(s->lg, "the whole stream differs from the search", LG_E_INTERNAL);
	set_free(&all);
	if(!at[0].cut)
		check_scan(s, t, q, &at[0]);
	for(lg_txnid_t p = 1; p < end; p++){ // txn p: from the state before it to the state after
		set_t one;
		stream(s, t, q, p, p + 1, &one);
		if(!one.cut){
			check_matches(s, t, q, p + 1, &one);
			const set_t *after = &at[p + 1];
			for(size_t i = 0; !after->cut && i < after->n; i++){
				const uint64_t *ids = after->v + i * after->k;
				int before = 0;
				if(p > 1 && lg_ql_holds(t, q, p, ids, &before))
					fail(s->lg, "a match cannot be checked", lg_graph_txn_error(t));
				if(!before && !set_has(&one, ids))
					fail(s->lg, "a stream misses a match its txn made", LG_E_INTERNAL);
			}
		}
		set_free(&one);
	}
	if(s->verbose)
		fprintf(stderr, "OK len=%zu kept=%zu latest=%zu%s total=%zu\n", lg_ql_len(q), lg_ql_nkeep(q), at[0].n,
		        at[0].cut ? "+" : "", total);
	for(lg_txnid_t p = 0; p <= end; p++)
		set_free(&at[p]);
	free(at);
}

static void gate(store_t *s, lg_graph_txn_t t, const lg_ql_t *q){
	for(lg_txnid_t p = 0; p <= lg_graph_txn_next_id(t); p++){
		lg_jbuf_t rec = { 0 };
		lg_ql_budget_t b = budget(s);
		int ok = -1;
		lg_err_t rc = lg_ql_meta(t, q, p, &b, &ok, &rec);
		if(rc && rc != LG_E_LIMIT)
			fail(s->lg, "the gate fails", rc);
		if(!rc && ok != 0 && ok != 1)
			fail(s->lg, "the gate says neither yes nor no", LG_E_INTERNAL);
		if(!rc && ok && lg_ql_has_meta(q) && lg_ql_meta_kept(q) && !rec.n)
			fail(s->lg, "a kept gate that holds gives no meta", LG_E_INTERNAL);
		lg_jbuf_free(&rec);
	}
}

int LLVMFuzzerTestOneInput(const uint8_t *data, size_t n){
	if(!n || n > 65536)
		return 0;
	const unsigned mode = data[0];
	char *text = malloc(n + 1); // the query, a NUL, the filter (empty when the input has no NUL), a NUL
	if(!text)
		return 0;
	memcpy(text, data + 1, n - 1);
	text[n - 1] = text[n] = 0;
	const char *filter = memchr(text, 0, n - 1) ? text + strlen(text) + 1 : NULL;
	store_t *s = store();
	lg_graph_txn_t t = NULL;
	lg_err_t rc = lg_graph_txn_begin(s->g, NULL, LG_RDONLY, &t);
	if(rc)
		fail(s->lg, "cannot begin a read", rc);
	lg_set_error(s->lg, LG_E_INTERNAL, "%s", UNSAID); // what the last input left must not pass for this one's reason
	lg_ql_t *q = NULL;
	const lg_ql_limits_t *lim = mode & 2 ? &TIGHT : NULL;
	rc = mode & 1 ? lg_ql_compile_job(s->lg, text, filter, lim, t, &q) : lg_ql_compile(s->lg, text, filter, lim, t, &q);
	if(rc){
		const char *m = "";
		if(s->verbose){
			uint64_t off = 0;
			lg_last_error(s->lg, &m);
			lg_last_error_offset(s->lg, &off);
			fprintf(stderr, "%s at %llu: %s\n", lg_err_name(rc), (unsigned long long)off, m);
		}
		if(rc != LG_E_PARSE && rc != LG_E_LIMIT)
			fail(s->lg, "a refusal that is not one of the compiler's", rc);
		if(q)
			fail(s->lg, "a refusal that compiles", rc);
		if(lg_last_error(s->lg, &m) != rc || !*m || !strcmp(m, UNSAID))
			fail(s->lg, "a refusal that does not say why", rc);
		uint64_t off = 0;
		if(lg_last_error_offset(s->lg, &off) && off > n)
			fail(s->lg, "a refusal at an offset past the text", rc);
	}else{
		if(!q)
			fail(s->lg, "a compile that gives no query", rc);
		if(lg_ql_len(q) && (!lg_ql_nkeep(q) || lg_ql_nkeep(q) > lg_ql_len(q)))
			fail(s->lg, "a chain that keeps no element, or more than it has", rc);
		if(lg_ql_len(q) > (lim ? lim->max_elems : LG_QL_MAX_ELEMS))
			fail(s->lg, "a chain past the element limit", rc);
		if(lg_ql_has_meta(q) && !(mode & 1))
			fail(s->lg, "a flow's query with a gate", rc);
		gate(s, t, q);
		run(s, t, q);
		lg_ql_free(q);
	}
	if(lg_graph_txn_error(t))
		fail(s->lg, "the read txn is broken", lg_graph_txn_error(t));
	lg_graph_txn_abort(t);
	free(text);
	return 0;
}
