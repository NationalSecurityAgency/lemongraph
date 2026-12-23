/* selective export: selection, key fields, properties, as-of, budget, restore refusal, streaming pieces. */
#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "export.h"
#include "job.h"
#include "opnhelp.h"
#include "req.h"
#include "value.h"
#include "check.h"
#include "tmphelp.h"
#include "jobhelp.h"
#include "jsonhelp.h"


static lg_t *lg;
static char dir[] = "/tmp/lg-export-XXXXXX";
static int64_t clk = 1700000000LL * 1000000;
static int64_t tick(void *ud){ (void)ud; clk += 1000000; return clk; }

static lg_err_t run(lg_op_t op, const lg_args_t *a, const void *body, size_t blen, buf_t *out, size_t piece){
	return t_run(lg, op, a, body, blen, out, piece, NULL);
}

static void post_json(lg_op_t op, const lg_args_t *a, const char *json){
	buf_t b = t_jdoc(json);
	CHECK(LG_OK == run(op, a, b.p, b.n, NULL, 64));
	lg_mem_free(b.p);
}

/* the export's documents, as JSON text, one per slot */
typedef struct { char *doc[64]; int n; } lines_t;

static void split(buf_t b, lines_t *l){
	size_t i = 0, s = 0;
	l->n = 0;
	for(; i < b.n; i++){
		if(b.p[i] != 0xff)
			continue;
		size_t jn;
		CHECK(l->n < 64);
		CHECK(0 == lg_value_decode(NULL, b.p + s, i + 1 - s, &l->doc[l->n++], &jn));
		s = i + 1;
	}
	CHECK(s == b.n);
}

static void lines_free(lines_t *l){
	for(int i = 0; i < l->n; i++)
		lg_mem_free(l->doc[i]);
	l->n = 0;
}

static int has(const char *h, const char *n){ return !!strstr(h, n); }

static int count_with(const lines_t *l, const char *needle){
	int c = 0;
	for(int i = 0; i < l->n; i++)
		c += has(l->doc[i], needle);
	return c;
}

static lg_err_t export_with(const lg_args_t *a, lines_t *l, size_t piece){
	buf_t b = { 0 };
	lg_err_t st = run(LG_OP_JOB_EXPORT, a, NULL, 0, &b, piece);
	if(st == LG_OK){
		split(b, l);
		free(b.p);
	}else{
		free(b.p);
		l->n = 0;
	}
	return st;
}

#define ID_A "11111111-1111-4111-8111-111111111111"
#define ID_B "22222222-2222-4222-8222-222222222222"
#define ID_C "33333333-3333-4333-8333-333333333333"

int main(void){
	t_tmpdir(dir);
	lg = lg_new();
	CHECK(!lg_set_dir(lg, dir));
	lg_set_clock(lg, tick, NULL);
	lg_args_t a = { .id = ID_A };

	/* a -link-> b -link-> c, plus an edge of another type a -other-> c; props of every shape */
	post_json(LG_OP_JOB_CREATE, &a,
		"{\"nodes\":[{\"type\":\"host\",\"value\":\"a\",\"$depth\":0,\"color\":\"red\",\"size\":5,\"obj\":{\"x\":[1,2],\"y\":{\"z\":null}},\"tags\":[\"p\",\"q\"]},"
		"{\"type\":\"host\",\"value\":\"b\",\"$depth\":0,\"color\":\"blue\"},{\"type\":\"user\",\"value\":\"c\",\"$depth\":0,\"color\":\"red\"}],"
		"\"edges\":[{\"type\":\"link\",\"value\":\"1\",\"$src\":{\"type\":\"host\",\"value\":\"a\"},\"$tgt\":{\"type\":\"host\",\"value\":\"b\"},\"w\":2,\"note\":\"n\",\"$cost\":2.5},"
		"{\"type\":\"link\",\"value\":\"2\",\"$src\":{\"type\":\"host\",\"value\":\"b\"},\"$tgt\":{\"type\":\"user\",\"value\":\"c\"}},"
		"{\"type\":\"other\",\"value\":\"3\",\"$src\":{\"type\":\"host\",\"value\":\"a\"},\"$tgt\":{\"type\":\"user\",\"value\":\"c\"}}]}");

	/* everything under the query n() and e(): header, 3 nodes, 3 edges, trailer */
	lines_t l;
	lg_args_t x = { .id = ID_A, .query = "n()->e()->n()" };
	CHECK(LG_OK == export_with(&x, &l, 1 << 16));
	CHECK(l.n == 1 + 3 + 3 + 1);
	CHECK(has(l.doc[0], "\"format\":\"lg-export\"") && has(l.doc[0], "\"version\":" LG_EXPORT_VERSION_STR));
	CHECK(has(l.doc[0], "\"query\":[\"n()->e()->n()\"]") && has(l.doc[0], "\"filter\":null") && has(l.doc[0], "\"stop\":null"));
	CHECK(has(l.doc[0], "\"keys\":") && has(l.doc[0], "\"type\"") && has(l.doc[0], ID_A));
	CHECK(has(l.doc[0], "\"nodes\":3") && has(l.doc[0], "\"edges\":3") && has(l.doc[0], "\"keep_depth\":false") && has(l.doc[0], "\"endpoints\":false"));
	CHECK(has(l.doc[l.n - 1], "\"t\":\"end\"") && has(l.doc[l.n - 1], "\"nodes\":3") && has(l.doc[l.n - 1], "\"edges\":3"));
	CHECK(count_with(&l, "\"t\":\"n\"") == 3 && count_with(&l, "\"t\":\"e\"") == 3);
	/* key fields by schema name, props current, system fields and ids absent */
	CHECK(count_with(&l, "\"key\":{\"type\":\"host\",\"value\":\"a\"}") == 1);
	CHECK(count_with(&l, "\"color\":\"red\"") == 2 && count_with(&l, "\"size\":5") == 1);
	CHECK(count_with(&l, "\"obj\":{\"x\":[1,2],\"y\":{\"z\":null}}") == 1);
	CHECK(count_with(&l, "\"tags\":[\"p\",\"q\"]") == 1);
	CHECK(count_with(&l, "$ID") == 0 && count_with(&l, "$depth") == 0 && count_with(&l, "$type") == 0);
	CHECK(count_with(&l, "\"$cost\":2.5") == 1 && count_with(&l, "$cost") == 1); /* client-set $cost is kept, only on that edge */
	CHECK(count_with(&l, "\"w\":2") == 1 && count_with(&l, "\"src\":") == 3);
	lines_free(&l);

	/* the same document in tiny pieces */
	lines_t l2;
	CHECK(LG_OK == export_with(&x, &l, 1 << 16));
	CHECK(LG_OK == export_with(&x, &l2, 5));
	CHECK(l.n == l2.n);
	for(int i = 0; i < l.n; i++)
		CHECK(!strcmp(l.doc[i], l2.doc[i]));
	lines_free(&l);
	lines_free(&l2);

	/* a node-only query keeps no edges; the endpoint rule: only edges whose both ends were selected */
	lg_args_t xn = { .id = ID_A, .query = "n(type='host')" };
	CHECK(LG_OK == export_with(&xn, &l, 1 << 16));
	CHECK(count_with(&l, "\"t\":\"n\"") == 2 && count_with(&l, "\"t\":\"e\"") == 0);
	CHECK(has(l.doc[l.n - 1], "\"edges\":0"));
	lines_free(&l);
	/* closed world: only what the queries return. n(host)->e(link) keeps hosts a, b and links a-b, b-c; b-c lacks its end c */
	lg_args_t xe = { .id = ID_A, .query = "n(type='host')->e(type='link')" };
	CHECK(LG_OK == export_with(&xe, &l, 1 << 16));
	CHECK(count_with(&l, "\"t\":\"n\"") == 2 && count_with(&l, "\"t\":\"e\"") == 1);
	CHECK(has(l.doc[0], "\"nodes\":2") && has(l.doc[0], "\"edges\":1"));
	for(int i = 0; i < l.n; i++)
		if(has(l.doc[i], "\"t\":\"e\""))
			CHECK(has(l.doc[i], "\"src\":") && has(l.doc[i], "\"tgt\":"));
	lines_free(&l);
	/* the same with endpoints: c comes along so b-c stays */
	xe.endpoints = 1;
	CHECK(LG_OK == export_with(&xe, &l, 1 << 16));
	CHECK(count_with(&l, "\"t\":\"n\"") == 3 && count_with(&l, "\"t\":\"e\"") == 2);
	CHECK(has(l.doc[0], "\"endpoints\":true"));
	CHECK(has(l.doc[l.n - 1], "\"nodes\":3") && has(l.doc[l.n - 1], "\"edges\":2"));
	lines_free(&l);
	/* n()->e() with no trailing node: all three edges are kept but only the sources a, b are; just a-b qualifies */
	lg_args_t xo = { .id = ID_A, .query = "n()->e()" };
	CHECK(LG_OK == export_with(&xo, &l, 1 << 16));
	CHECK(count_with(&l, "\"t\":\"n\"") == 2 && count_with(&l, "\"t\":\"e\"") == 1);
	lines_free(&l);
	xo.endpoints = 1;
	CHECK(LG_OK == export_with(&xo, &l, 1 << 16));
	CHECK(count_with(&l, "\"t\":\"n\"") == 3 && count_with(&l, "\"t\":\"e\"") == 3);
	lines_free(&l);
	/* an edge-only query (@ leaves the nodes out): no nodes, so no edges; with endpoints the edges and their ends */
	lg_args_t xl = { .id = ID_A, .query = "@n()->e(type='link')" };
	CHECK(LG_OK == export_with(&xl, &l, 1 << 16));
	CHECK(count_with(&l, "\"t\":\"n\"") == 0 && count_with(&l, "\"t\":\"e\"") == 0);
	lines_free(&l);
	xl.endpoints = 1;
	CHECK(LG_OK == export_with(&xl, &l, 1 << 16));
	CHECK(count_with(&l, "\"t\":\"n\"") == 3 && count_with(&l, "\"t\":\"e\"") == 2);
	CHECK(count_with(&l, "\"src\":0") + count_with(&l, "\"src\":1") == 2); /* indexes name node lines */
	lines_free(&l);

	/* several queries are unioned once: hosts from one, users from another, the links from a third; an entity matched twice is one */
	{
		const char *hu[] = { "n(type='host')", "n(type='user')", NULL };
		lg_args_t xm = { .id = ID_A, .queries = hu };
		CHECK(LG_OK == export_with(&xm, &l, 1 << 16));
		CHECK(count_with(&l, "\"t\":\"n\"") == 3 && count_with(&l, "\"t\":\"e\"") == 0);
		CHECK(has(l.doc[0], "\"query\":[\"n(type='host')\",\"n(type='user')\"]"));
		lines_free(&l);
		/* nodes from one query, edges from the other: the edge rule applies to the union, so all three nodes let both links in */
		const char *ne[] = { "n()", "@n()->e(type='link')", "n(type='host')", NULL };
		xm.queries = ne;
		CHECK(LG_OK == export_with(&xm, &l, 1 << 16));
		CHECK(count_with(&l, "\"t\":\"n\"") == 3 && count_with(&l, "\"t\":\"e\"") == 2);
		lines_free(&l);
		/* the filter applies to every query */
		xm.queries = hu;
		xm.filter = "1(color='red')";
		CHECK(LG_OK == export_with(&xm, &l, 1 << 16));
		CHECK(count_with(&l, "\"t\":\"n\"") == 2);
		lines_free(&l);
		/* a bad or empty member fails the whole request, whichever position */
		const char *badq[] = { "n()", "n(", NULL }, *emptyq[] = { "n()", "", NULL }, *noq[] = { NULL };
		lg_args_t xb = { .id = ID_A, .queries = badq };
		CHECK(LG_E_PARSE == export_with(&xb, &l, 64));
		xb.queries = emptyq;
		CHECK(LG_E_BAD_ARG == export_with(&xb, &l, 64));
		xb.queries = noq;
		CHECK(LG_E_BAD_ARG == export_with(&xb, &l, 64));
	}

	/* include / exclude / keep_depth */
	const char *inc[] = { "color", NULL }, *exc[] = { "obj", "tags", NULL }, *none[] = { NULL };
	lg_args_t xi = { .id = ID_A, .query = "n()->e()->n()", .include = inc };
	CHECK(LG_OK == export_with(&xi, &l, 1 << 16));
	CHECK(count_with(&l, "\"color\"") == 4 && count_with(&l, "\"size\"") == 0 && count_with(&l, "\"w\"") == 0);
	CHECK(count_with(&l, "\"key\":{\"type\":\"host\"") >= 2); /* key fields are never filtered */
	CHECK(has(l.doc[0], "\"include\":[\"color\"]"));
	lines_free(&l);
	lg_args_t xx = { .id = ID_A, .query = "n()->e()->n()", .exclude = exc, .keep_depth = 1 };
	CHECK(LG_OK == export_with(&xx, &l, 1 << 16));
	CHECK(count_with(&l, "\"obj\":") == 0 && count_with(&l, "\"tags\":") == 0 && count_with(&l, "\"size\":5") == 1);
	CHECK(count_with(&l, "\"$depth\"") == 3);
	CHECK(count_with(&l, "\"$cost\":2.5") == 1);
	for(int i = 0; i < l.n; i++)
		if(has(l.doc[i], "\"t\":\"e\""))
			CHECK(!has(l.doc[i], "$depth"));
	lines_free(&l);
	lg_args_t xz = { .id = ID_A, .query = "n()->e()->n()", .include = none };
	CHECK(LG_OK == export_with(&xz, &l, 1 << 16));
	CHECK(count_with(&l, "\"color\"") == 0 && count_with(&l, "\"w\"") == 0);
	lines_free(&l);
	const char *exc2[] = { "$cost", NULL };
	lg_args_t xc = { .id = ID_A, .query = "n()->e()->n()", .exclude = exc2 };
	CHECK(LG_OK == export_with(&xc, &l, 1 << 16));
	CHECK(count_with(&l, "$cost") == 1 && has(l.doc[0], "$cost") && count_with(&l, "\"w\":2") == 1); /* only the header echoes it */
	lines_free(&l);

	/* as-of: later changes are not seen */
	lg_args_t full = { .id = ID_A, .query = "n(type='host',value='b')" };
	CHECK(LG_OK == export_with(&full, &l, 1 << 16));
	CHECK(count_with(&l, "\"color\":\"blue\"") == 1);
	lines_free(&l);
	post_json(LG_OP_JOB_POST, &a, "{\"nodes\":[{\"type\":\"host\",\"value\":\"b\",\"color\":\"green\"}]}");
	CHECK(LG_OK == export_with(&full, &l, 1 << 16));
	CHECK(count_with(&l, "\"color\":\"green\"") == 1);
	lines_free(&l);
	{
		/* stop is a txn id, inclusive: txn 1 is the create (several records), txn 2 the post that made b green */
		CHECK(t_next_txn(lg, ID_A) == 3);
		lg_args_t asof = full;
		asof.stop = 1;
		lg_err_t st = export_with(&asof, &l, 1 << 16);
		CHECK(st == LG_OK && count_with(&l, "\"color\":\"blue\"") == 1 && count_with(&l, "\"color\":\"green\"") == 0);
		CHECK(has(l.doc[0], "\"stop\":1"));
		lines_free(&l);
		asof.stop = 2;
		CHECK(LG_OK == export_with(&asof, &l, 1 << 16) && count_with(&l, "\"color\":\"green\"") == 1 && has(l.doc[0], "\"stop\":2"));
		lines_free(&l);
		lg_args_t every = x;
		every.stop = 1;
		CHECK(LG_OK == export_with(&every, &l, 1 << 16) && l.n == 1 + 3 + 3 + 1); /* the whole create, not its first record */
		lines_free(&l);
	}

	/* bad requests are clean statuses with no output */
	lg_args_t bad = { .id = ID_A, .query = "n(" };
	CHECK(LG_E_PARSE == export_with(&bad, &l, 64));
	lg_args_t noq = { .id = ID_A };
	CHECK(LG_E_BAD_ARG == export_with(&noq, &l, 64));
	lg_args_t miss = { .id = ID_B, .query = "n()" };
	CHECK(LG_E_NOT_FOUND == export_with(&miss, &l, 64));

	/* a restore of an export is refused as a version mismatch */
	{
		lg_args_t xa = { .id = ID_A, .query = "n()" };
		buf_t b;
		CHECK(LG_OK == run(LG_OP_JOB_EXPORT, &xa, NULL, 0, &b, 1 << 16));
		lg_args_t r = { .id = ID_C };
		/* the first document alone, as the HTTP layer hands it over */
		size_t i = 0;
		while(b.p[i] != 0xff)
			i++;
		CHECK(LG_E_VERSION == run(LG_OP_JOB_RESTORE, &r, b.p, i + 1, NULL, 64));
		CHECK(LG_E_NOT_FOUND == run(LG_OP_JOB_DUMP, &r, NULL, 0, NULL, 64));
		free(b.p);
	}

	/* a custom key schema: names are the key fields, null fields come out as null */
	{
		lg_args_t k = { .id = ID_B };
		post_json(LG_OP_JOB_CREATE, &k,
			"{\"keys\":{\"nodes\":[{\"name\":\"name\",\"type\":\"string\"},{\"name\":\"ver\",\"type\":\"number\",\"nullable\":true}],"
			"\"edges\":[{\"name\":\"kind\",\"type\":\"string\"}]},"
			"\"nodes\":[{\"name\":\"a\",\"ver\":1,\"p\":1},{\"name\":\"b\"}],"
			"\"edges\":[{\"$src\":{\"name\":\"a\",\"ver\":1},\"$tgt\":{\"name\":\"b\"},\"kind\":\"k\"}]}");
		lg_args_t kx = { .id = ID_B, .query = "n(name='a')->e(kind='k')->n(name='b')" };
		CHECK(LG_OK == export_with(&kx, &l, 1 << 16));
		CHECK(l.n == 1 + 2 + 1 + 1);
		CHECK(has(l.doc[0], "\"name\"") && has(l.doc[0], "\"nullable\":true"));
		CHECK(count_with(&l, "\"key\":{\"name\":\"a\",\"ver\":1}") == 1);
		CHECK(count_with(&l, "\"key\":{\"name\":\"b\",\"ver\":null}") == 1);
		CHECK(count_with(&l, "\"key\":{\"kind\":\"k\"}") == 1);
		CHECK(count_with(&l, "\"type\"") == 1); /* only the header's schema mentions "type" */
		lines_free(&l);
	}

	/* the work budget fails the request before any output, and one budget covers all the queries */
	{
		lg_set_query_budget(lg, 2);
		lg_args_t big = { .id = ID_A, .query = "n()->e()->n()" };
		CHECK(LG_E_LIMIT == export_with(&big, &l, 64));
		const char *one[] = { "n()->e()->n()", NULL }, *two[] = { "n()->e()->n()", "n()->e()->n()", NULL };
		lg_args_t b1 = { .id = ID_A, .queries = one }, b2 = { .id = ID_A, .queries = two };
		uint64_t need = 1;
		for(;; need++){
			CHECK(need < 10000);
			lg_set_query_budget(lg, need);
			if(LG_OK == export_with(&b1, &l, 1 << 16)){
				lines_free(&l);
				break;
			}
		}
		CHECK(LG_E_LIMIT == export_with(&b2, &l, 64));
		lg_set_query_budget(lg, need * 2);
		CHECK(LG_OK == export_with(&b2, &l, 1 << 16));
		CHECK(l.n == 1 + 3 + 3 + 1);
		lines_free(&l);
		lg_set_query_budget(lg, 0);
	}

	lg_free(lg);
	t_rmtree(dir);
	return 0;
}
