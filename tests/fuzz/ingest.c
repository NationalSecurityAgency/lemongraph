/* Fuzz target: a job write's body, from JSON text through the glue's reader (as lgd reads a request body) to the ingest
 * (core/ingest.c) and the merges and splices under it. The first input byte picks the entry point, the rest is the body:
 *   bits 0-1  lg_ingest (a write), lg_ingest with create_flag (a creation), lg_ingest_data, lg_ingest_task
 *   bit 2     pre-index every value (analyze_min 0), else lgd's threshold; lg_ingest only
 * Each body runs in a write txn on one store per process, aborted afterwards, so every input meets the same graph (SEED below;
 * corpus/ingest names its ids). Checks:
 *   - a refusal is one of ingest's codes, says why (a message beside the code), writes nothing and leaves the txn usable;
 *   - a body that was taken reads back (every node and edge, the meta and config views), and taking it a second time is not
 *     refused for its shape: only a precondition ($updateID) may fail then.
 * The store is unlinked as soon as it is open, so nothing is left behind however the process ends. LG_FUZZ_VERBOSE=1 in the
 * environment prints each input's outcome, to check that a seed reaches what its name says. */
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
#include "tmphelp.h"

int LLVMFuzzerTestOneInput(const uint8_t *data, size_t n);

/* log ids (LG_FUZZ_VERBOSE lists them): nodes a 4, b 6, c 7, dead 12 and dead2 13 (both deleted by KILL); edges a->b 9 and
 * b->c 11, of type "e". seed_big then adds large values to the meta and to node a (below). */
static const char SEED[] =
	"{\"chains\":[[{\"type\":\"t\",\"value\":\"a\",\"tags\":[\"x\",1]},{\"type\":\"e\",\"w\":1},"
	"{\"type\":\"t\",\"value\":\"b\"},{\"type\":\"e\"},{\"type\":\"t\",\"value\":\"c\",\"o\":{\"k\":{\"m\":[1,2]}}}]],"
	"\"nodes\":[{\"type\":\"t\",\"value\":\"dead\"},{\"type\":\"t\",\"value\":\"dead2\"}],"
	"\"meta\":{\"title\":\"seed\",\"set\":[0,1,\"a\"],\"obj\":{\"x\":1,\"y\":[true]}},"
	"\"config\":{\"setting\":{\"on\":[\"a\",\"b\"]}}}";
static const char KILL[] =
	"{\"nodes\":[{\"type\":\"t\",\"value\":\"dead\",\"$delete\":true},{\"type\":\"t\",\"value\":\"dead2\",\"$delete\":true}]}";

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
	fprintf(stderr, "fuzz ingest: %s (%s: %s)\n", what, lg_err_name(rc), m);
	abort();
}

typedef struct { const uint8_t *p; size_t n, off; } src_t;

static ssize_t rd(void *ud, void *buf, size_t len){
	src_t *s = ud;
	size_t k = s->n - s->off;
	if(k > len)
		k = len;
	memcpy(buf, s->p + s->off, k);
	s->off += k;
	return (ssize_t)k;
}

/* JSON text to a jsb document, as lgd reads a body (its default nesting limit); 0 when the reader refuses it */
static int read_body(const uint8_t *p, size_t n, json_body_t *b){
	src_t s = { p, n, 0 };
	json_err_t e;
	if(json_body_read(b, rd, &s, 64, (size_t)1 << 20, &e))
		return 0;
	if(!b->len){
		json_body_free(b);
		return 0;
	}
	return 1;
}

static lg_err_t run(lg_graph_txn_t t, unsigned mode, const json_body_t *b, size_t *skipped){
	switch(mode & 3){
	case 0: return lg_ingest_tuned(t, b->data, b->len, 0, mode & 4 ? 0 : 65536, skipped);
	case 1: return lg_ingest_tuned(t, b->data, b->len, 1, mode & 4 ? 0 : 65536, skipped);
	case 2: return lg_ingest_data(t, b->data, b->len, skipped);
	default: return lg_ingest_task(t, b->data, b->len, skipped);
	}
}

static void seed(store_t *s, const char *json){
	json_body_t b;
	if(!read_body((const uint8_t *)json, strlen(json), &b))
		fail(NULL, "the seed does not read", LG_E_PARSE);
	lg_graph_txn_t t = NULL;
	lg_err_t rc = lg_graph_txn_begin(s->g, NULL, 0, &t);
	if(!rc)
		rc = lg_ingest(t, b.data, b.len, json == SEED, NULL);
	if(!rc)
		rc = lg_graph_txn_commit(t);
	else if(t)
		lg_graph_txn_abort(t);
	if(rc)
		fail(s->lg, "the seed is refused", rc);
	json_body_free(&b);
}

/* the seeded graph's ids, deleted ones included, for writing seeds that name them */
static void list_seed(store_t *s){
	lg_graph_txn_t t = NULL;
	if(lg_graph_txn_begin(s->g, NULL, LG_RDONLY, &t))
		return;
	for(int i = 0; i < 2; i++){
		const lg_graph_iter_t it = i ? lg_graph_edges(t, 2) : lg_graph_nodes(t, 2);
		lg_entry_t *e;
		while(it && (e = lg_graph_iter_next(it))){
			if(i)
				fprintf(stderr, "seed edge %llu: %llu -> %llu\n", (unsigned long long)e->id,
				        (unsigned long long)((lg_edge_t *)e)->src, (unsigned long long)((lg_edge_t *)e)->tgt);
			else
				fprintf(stderr, "seed node %llu\n", (unsigned long long)e->id);
			lg_mem_free(e);
		}
		if(it)
			lg_graph_iter_close(it);
	}
	lg_graph_txn_abort(t);
}

/* values large enough that a change to them is written as a splice (docs/FORMAT.md): the meta's "big", a set of the strings
 * m000, m002, ... m198 and the numbers 0, 2, ... 198, and node a's "wide", an object k00 ... k59, each {"x": [i, "i"]}. The odd
 * ones are left for an input to add. */
static void seed_big(store_t *s){
	char json[8192];
	size_t n = (size_t)snprintf(json, sizeof json, "{\"meta\":{\"big\":[");
	for(int i = 0; i < 200; i += 2)
		n += (size_t)snprintf(json + n, sizeof json - n, "\"m%03d\",%d,", i, i);
	n += (size_t)snprintf(json + n, sizeof json - n, "\"m\"]},\"nodes\":[{\"type\":\"t\",\"value\":\"a\",\"wide\":{");
	for(int i = 0; i < 60; i++)
		n += (size_t)snprintf(json + n, sizeof json - n, "%s\"k%02d\":{\"x\":[%d,\"%d\"]}", i ? "," : "", i, i, i);
	n += (size_t)snprintf(json + n, sizeof json - n, "}}]}");
	if(n >= sizeof json)
		fail(NULL, "the big seed does not fit", LG_E_LIMIT);
	seed(s, json);
}

/* one store for the process: libFuzzer's entry point takes no context */
static store_t *store(void){
	static store_t s;
	if(s.g)
		return &s;
	const char *tmp = getenv("TMPDIR");
	char dir[4096], path[4200];
	snprintf(dir, sizeof dir, "%s/lg-fuzz-ingest-XXXXXX", tmp && *tmp ? tmp : "/tmp");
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
	seed(&s, SEED);
	seed(&s, KILL);
	seed_big(&s);
	if(s.verbose)
		list_seed(&s);
	return &s;
}

/* every node and edge with its version, and the meta and config views: what was written reads back */
static void read_back(lg_t *lg, lg_graph_txn_t t){
	const lg_graph_iter_t its[2] = { lg_graph_nodes(t, 0), lg_graph_edges(t, 0) };
	for(int i = 0; i < 2; i++){
		if(!its[i]){
			if(lg_graph_txn_error(t))
				fail(lg, "cannot list what was written", lg_graph_txn_error(t));
			continue;
		}
		lg_entry_t *e;
		while((e = lg_graph_iter_next(its[i]))){
			if(!lg_graph_entry_update_id(t, e, 0))
				fail(lg, "an entry without a version", lg_graph_txn_error(t));
			lg_mem_free(e);
		}
		lg_graph_iter_close(its[i]);
	}
	lg_jbuf_t v = { 0 };
	lg_err_t rc = lg_job_meta_view(t, 0, &v);
	if(!rc){
		v.n = 0;
		rc = lg_job_config_view(t, 0, &v);
	}
	lg_jbuf_free(&v);
	if(rc || lg_graph_txn_error(t))
		fail(lg, "the meta or config does not read back", rc ? rc : lg_graph_txn_error(t));
}

int LLVMFuzzerTestOneInput(const uint8_t *data, size_t n){
	if(!n)
		return 0;
	json_body_t b;
	if(!read_body(data + 1, n - 1, &b))
		return 0;
	store_t *s = store();
	const unsigned mode = data[0];
	lg_graph_txn_t t = NULL;
	lg_err_t rc = lg_graph_txn_begin(s->g, NULL, 0, &t);
	if(rc)
		fail(s->lg, "cannot begin a write", rc);
	const lg_logid_t before = lg_graph_log_next_id(t);
	lg_set_error(s->lg, LG_E_INTERNAL, "%s", UNSAID); // what the last input left must not pass for this one's reason
	size_t skipped = 1;
	rc = run(t, mode, &b, &skipped);
	if(s->verbose){
		const char *m = "";
		if(rc)
			lg_last_error(s->lg, &m);
		fprintf(stderr, "%s skipped=%zu %s\n", lg_err_name(rc), rc ? 0 : skipped, m);
	}
	if(rc){
		const char *m = "";
		if(rc != LG_E_BAD_ARG && rc != LG_E_RESERVED_KEY && rc != LG_E_CONFLICT && rc != LG_E_LIMIT)
			fail(s->lg, "a refusal that is not one of ingest's", rc);
		if(lg_last_error(s->lg, &m) != rc || !*m || !strcmp(m, UNSAID))
			fail(s->lg, "a refusal that does not say why", rc);
		if(skipped)
			fail(s->lg, "a refusal that counts skipped records", rc);
		if(lg_graph_txn_error(t) || lg_graph_log_next_id(t) != before)
			fail(s->lg, "a refusal that wrote something or broke the txn", rc);
	}else{
		read_back(s->lg, t);
		rc = run(t, mode, &b, NULL);
		if(rc && rc != LG_E_CONFLICT)
			fail(s->lg, "a body taken once is refused the second time", rc);
		read_back(s->lg, t);
	}
	lg_graph_txn_abort(t);
	json_body_free(&b);
	return 0;
}
