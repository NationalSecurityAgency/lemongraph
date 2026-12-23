/* LGQL edge tests that fix the edge's first key field with "=" are served by the adjacency index (seek) instead of reading
 * every edge of the node. Each query is compared, chain by chain and in order, with the same query written as a "!=" over
 * every other value, which cannot seek: for default, renamed, numeric-first, nullable-first and boolean-first edge schemas,
 * all three directions, value lists, values never stored, wrong-kind literals, and an as-of position. */
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "job.h"
#include "lg_error.h"
#include "opnhelp.h"
#include "req.h"
#include "value.h"
#include "check.h"
#include "tmphelp.h"
#include "jsonhelp.h"


static lg_t *lg;
static char dir[] = "/tmp/lg-lgqladj-XXXXXX";
static char out[1 << 18];

static lg_err_t run(lg_op_t op, const lg_args_t *a, const char *json){
	return t_call(lg, op, a, json, out, sizeof out);
}

typedef struct {
	const char *name;
	const char *keys;     /* the create body's "keys" member, "" for the default schema */
	int custom_nodes;     /* nodes keyed by "name" rather than type/value */
	const char *f, *g;    /* the edge key fields, in order */
	const char *fv[5];    /* the first field's values (JSON literals) */
	size_t nfv;
	const char *gv[2];    /* the second field's values */
	const char *miss;     /* a value of the right kind that is never stored */
	const char *wrong;    /* a literal of a kind the field cannot hold */
	const char *alt;      /* the first value spelled differently (numbers), or NULL */
} kase_t;

static const kase_t CASES[] = {
	{ "default", "", 0, "type", "value", { "'a'", "'b'", "'c'", "'d'" }, 4, { "'x'", "null" }, "'zzz'", "1", NULL },
	{ "string-nullable-first",
	  "\"keys\":{\"nodes\":[{\"name\":\"name\",\"type\":\"string\"}],\"edges\":[{\"name\":\"v\",\"type\":\"string\",\"nullable\":true},{\"name\":\"cls\",\"type\":\"string\"}]},",
	  1, "v", "cls", { "'a'", "'b'", "null", "'c'" }, 4, { "'x'", "'y'" }, "'zzz'", "true", NULL },
	{ "number-nullable-first",
	  "\"keys\":{\"nodes\":[{\"name\":\"name\",\"type\":\"string\"}],\"edges\":[{\"name\":\"w\",\"type\":\"number\",\"nullable\":true},{\"name\":\"kind\",\"type\":\"string\"}]},",
	  1, "w", "kind", { "1", "2.5", "null", "100" }, 4, { "'x'", "'y'" }, "777", "'1'", "1.0" },
	{ "boolean-first",
	  "\"keys\":{\"nodes\":[{\"name\":\"name\",\"type\":\"string\"}],\"edges\":[{\"name\":\"flag\",\"type\":\"boolean\"},{\"name\":\"kind\",\"type\":\"string\"}]},",
	  1, "flag", "kind", { "true", "false" }, 2, { "'x'", "'y'" }, NULL, "1", NULL },
	{ "boolean-nullable-first",
	  "\"keys\":{\"nodes\":[{\"name\":\"name\",\"type\":\"string\"}],\"edges\":[{\"name\":\"flag\",\"type\":\"boolean\",\"nullable\":true},{\"name\":\"kind\",\"type\":\"string\"}]},",
	  1, "flag", "kind", { "true", "false", "null" }, 3, { "'x'", "'y'" }, NULL, "'true'", NULL },
};

#define PEERS 24

static void node_json(const kase_t *c, char *buf, size_t n, const char *name){
	if(c->custom_nodes)
		snprintf(buf, n, "{\"name\":\"%s\"}", name);
	else
		snprintf(buf, n, "{\"type\":\"n\",\"value\":\"%s\"}", name);
}

/* the table writes string literals with single quotes (valid in a query); JSON wants double ones */
static void jl(const char *s, char *d){
	while((*d++ = *s++ == '\'' ? '"' : s[-1]))
		;
}

static size_t add_edge(const kase_t *c, char *buf, size_t pos, size_t cap, const char *s, const char *t, size_t fi, size_t gi){
	char sj[96], tj[96];
	node_json(c, sj, sizeof sj, s);
	node_json(c, tj, sizeof tj, t);
	char fl[32], gl[32];
	jl(c->fv[fi], fl);
	jl(c->gv[gi], gl);
	return pos + (size_t)snprintf(buf + pos, cap - pos, "%s{\"$src\":%s,\"$tgt\":%s,\"%s\":%s,\"%s\":%s}", pos ? "," : "", sj, tj,
	                              c->f, fl, c->g, gl);
}

/* peers [lo, hi): a mix of first-field values in both directions, parallel edges differing in the second field, loops */
static void ingest(const kase_t *c, const lg_args_t *g, size_t lo, size_t hi){
	static char body[1 << 18];
	size_t pos = (size_t)snprintf(body, sizeof body, "{\"edges\":[");
	size_t first = pos;
	char *b = body + first;
	size_t bp = 0, cap = sizeof body - first - 8;
	for(size_t i = lo; i < hi; i++){
		char p[32];
		snprintf(p, sizeof p, "p%zu", i);
		for(size_t j = 0; j < c->nfv; j++){
			if((i + j) % 3 == 0)
				continue;
			bp = add_edge(c, b, bp, cap, "hub", p, j, i % 2);
			if((i + j) % 4 == 0)
				bp = add_edge(c, b, bp, cap, p, "hub", j, (i + 1) % 2);
			if((i + j) % 5 == 0)
				bp = add_edge(c, b, bp, cap, "hub", p, j, (i + 1) % 2);
			if((i + j) % 7 == 0)
				bp = add_edge(c, b, bp, cap, "hub", "hub", j, i % 2);
		}
	}
	memcpy(b + bp, "]}", 3);
	CHECK(LG_OK == run(LG_OP_JOB_DATA, g, body));
}

/* the txn id of the job's last txn: stop is an inclusive txn id */
static uint64_t last_txn(const char *id){
	lg_graph_t g;
	CHECK(LG_OK == lg_job_open(lg, id, LG_RDONLY, NULL, NULL, &g));
	lg_graph_txn_t t = t_begin(g, NULL, LG_RDONLY);
	CHECK(t);
	uint64_t n = lg_graph_txn_next_id(t) - 1;
	lg_graph_txn_abort(t);
	lg_graph_close(g);
	return n;
}

static size_t nchains(const char *o){
	return t_chains(o);
}

static char *query(lg_args_t *g, const char *q, uint64_t stop, lg_err_t *st){
	static char res[1 << 18];
	static char body[4096];
	snprintf(body, sizeof body, "{\"query\":\"%s\",\"limit\":100000}", q);
	g->stop = stop;
	*st = run(LG_OP_JOB_QUERY, g, body);
	g->stop = 0;
	snprintf(res, sizeof res, "%s", out);
	return res;
}

/* the edge test for "first field in these values"; ne: the same set written as "!=" over every other stored value */
static void edge_test(const kase_t *c, char *buf, size_t n, const size_t *sel, size_t nsel, int ne){
	size_t u = 0;
	buf[0] = 0;
	for(size_t j = 0; j < c->nfv; j++){
		int in = 0;
		for(size_t k = 0; k < nsel; k++)
			in |= sel[k] == j;
		if(in != ne)
			u += (size_t)snprintf(buf + u, n - u, "%s%s", u ? "," : "", c->fv[j]);
	}
}

static void compare(const kase_t *c, lg_args_t *g, const char *hub, const char *dirs, const size_t *sel, size_t nsel, uint64_t stop, size_t *count){
	char seek[512], filt[512], tf[256], tg[256], q1[1024], q2[1024];
	lg_err_t s1, s2;
	edge_test(c, tf, sizeof tf, sel, nsel, 0);
	edge_test(c, tg, sizeof tg, sel, nsel, 1);
	/* nsel of all values: the "!=" form is an empty list, which matches nothing: use the unrestricted edge there */
	snprintf(seek, sizeof seek, "%s=%s%s%s", c->f, nsel > 1 ? "[" : "", tf, nsel > 1 ? "]" : "");
	if(nsel == c->nfv)
		filt[0] = 0;
	else
		snprintf(filt, sizeof filt, "%s!=[%s]", c->f, tg);
	static const char *const D[3][2] = { { "-", "-" }, { "->", "->" }, { "<-", "<-" } };
	int d = !strcmp(dirs, "out") ? 1 : !strcmp(dirs, "in") ? 2 : 0;
	snprintf(q1, sizeof q1, "n(%s)%se(%s)%sn()", hub, D[d][0], seek, D[d][1]);
	snprintf(q2, sizeof q2, "n(%s)%se(%s)%sn()", hub, D[d][0], filt, D[d][1]);
	char *r1 = strdup(query(g, q1, stop, &s1));
	char *r2 = query(g, q2, stop, &s2);
	if(s1 != LG_OK || s2 != LG_OK || strcmp(r1, r2)){
		fprintf(stderr, "%s: seek [%s] (%s) differs from filter [%s] (%s)\n  seek:   %.600s\n  filter: %.600s\n", c->name, q1,
		        lg_err_name(s1), q2, lg_err_name(s2), r1, r2);
		exit(1);
	}
	if(count)
		*count = nchains(r1);
	free(r1);
}

int main(void){
	t_tmpdir(dir);
	lg = lg_new();
	CHECK(!lg_set_dir(lg, dir));
	lg_args_t a = { 0 };
	for(size_t ci = 0; ci < sizeof CASES / sizeof *CASES; ci++){
		const kase_t *c = &CASES[ci];
		char id[LG_JOB_ID_MAX + 1], create[1024], hub[64];
		snprintf(create, sizeof create, "{%s\"nodes\":[%s]}", c->keys,
		         c->custom_nodes ? "{\"name\":\"hub\"}" : "{\"type\":\"n\",\"value\":\"hub\"}");
		CHECK(LG_OK == run(LG_OP_JOB_CREATE, &a, create));
		t_id_of(out, id);
		lg_args_t g = { .id = id };
		snprintf(hub, sizeof hub, c->custom_nodes ? "name='hub'" : "type='n', value='hub'");

		ingest(c, &g, 0, PEERS / 2);
		/* the txn of the first half: the as-of position that sees only it (the create is txn 1) */
		const uint64_t mid = last_txn(id);
		CHECK(mid > 1);
		ingest(c, &g, PEERS / 2, PEERS);

		static const char *const DIRS[] = { "both", "out", "in" };
		for(size_t d = 0; d < 3; d++){
			for(size_t j = 0; j < c->nfv; j++){
				size_t sel[1] = { j }, n_now, n_mid;
				compare(c, &g, hub, DIRS[d], sel, 1, 0, &n_now);
				compare(c, &g, hub, DIRS[d], sel, 1, mid, &n_mid);
				if(!(n_now > 0 && n_mid > 0 && n_mid < n_now)){ fprintf(stderr, "%s dir %s value %zu: now %zu mid %zu (stop %llu)\n", c->name, DIRS[d], j, n_now, n_mid, (unsigned long long)mid); exit(1); }
			}
			size_t pair[2] = { 0, c->nfv - 1 }, all[5] = { 0, 1, 2, 3, 4 }, rest[4] = { 1, 2, 3 };
			compare(c, &g, hub, DIRS[d], pair, 2, 0, NULL);
			compare(c, &g, hub, DIRS[d], pair, 2, mid, NULL);
			compare(c, &g, hub, DIRS[d], all, c->nfv, 0, NULL);
			if(c->nfv > 2)
				compare(c, &g, hub, DIRS[d], rest, c->nfv - 1, 0, NULL);
		}

		/* a value in the list twice is one edge once; spelling does not matter */
		{
			char q[512], qd[512];
			lg_err_t s1, s2;
			snprintf(q, sizeof q, "n(%s)->e(%s=%s)->n()", hub, c->f, c->fv[0]);
			snprintf(qd, sizeof qd, "n(%s)->e(%s=[%s,%s,%s])->n()", hub, c->f, c->fv[0], c->fv[0], c->alt ? c->alt : c->fv[0]);
			char *r1 = strdup(query(&g, q, 0, &s1));
			char *r2 = query(&g, qd, 0, &s2);
			CHECK(s1 == LG_OK && s2 == LG_OK && !strcmp(r1, r2) && nchains(r1) > 0);
			free(r1);
		}
		/* a list over the seek cap (more stored values than it) is filtered and agrees with seeking in two halves; a long list
		 * of mostly never-stored values still seeks and agrees with the one stored value */
		if(ci == 0){
			static char body[1 << 14], lo[256], hi[256], all[1024];
			size_t bp = (size_t)snprintf(body, sizeof body, "{\"edges\":[");
			size_t lp = 0, hp = 0;
			for(int i = 0; i < 20; i++){
				bp += (size_t)snprintf(body + bp, sizeof body - bp, "%s{\"$src\":{\"type\":\"n\",\"value\":\"hub\"},\"$tgt\":{\"type\":\"n\",\"value\":\"p%d\"},\"type\":\"x%d\",\"value\":\"x\"}", i ? "," : "", i % 5, i);
				if(i < 10)
					lp += (size_t)snprintf(lo + lp, sizeof lo - lp, "%s'x%d'", lp ? "," : "", i);
				else
					hp += (size_t)snprintf(hi + hp, sizeof hi - hp, "%s'x%d'", hp ? "," : "", i);
			}
			memcpy(body + bp, "]}", 3);
			CHECK(LG_OK == run(LG_OP_JOB_DATA, &g, body));
			lg_err_t st;
			char q[2048];
			snprintf(all, sizeof all, "%s,%s,'a','b','c','d'", lo, hi);
			snprintf(q, sizeof q, "n(%s)-e(type=[%s])-n()", hub, all);
			char *big = strdup(query(&g, q, 0, &st));
			CHECK(st == LG_OK);
			snprintf(q, sizeof q, "n(%s)-e(type=[%s,'a','b','c','d'])-n()", hub, lo);
			char *a1 = strdup(query(&g, q, 0, &st));
			CHECK(st == LG_OK);
			snprintf(q, sizeof q, "n(%s)-e(type=[%s])-n()", hub, hi);
			char *a2 = strdup(query(&g, q, 0, &st));
			CHECK(st == LG_OK);
			CHECK(nchains(a2) > 0);
			CHECK(nchains(big) == nchains(a1) + nchains(a2));
			free(big);
			free(a1);
			free(a2);
			size_t mp = (size_t)snprintf(all, sizeof all, "'a'");
			for(int i = 0; i < 40; i++)
				mp += (size_t)snprintf(all + mp, sizeof all - mp, ",'never%d'", i);
			snprintf(q, sizeof q, "n(%s)-e(type=[%s])-n()", hub, all);
			char *r1 = strdup(query(&g, q, 0, &st));
			CHECK(st == LG_OK);
			snprintf(q, sizeof q, "n(%s)-e(type='a')-n()", hub);
			CHECK(!strcmp(r1, query(&g, q, 0, &st)) && nchains(r1) > 0);
			free(r1);
		}
		/* a value never stored, and literals the field cannot hold, match nothing */
		{
			lg_err_t st;
			char q[512];
			if(c->miss){
				snprintf(q, sizeof q, "n(%s)-e(%s=%s)-n()", hub, c->f, c->miss);
				CHECK(t_chains(query(&g, q, 0, &st)) == 0 && st == LG_OK);
				snprintf(q, sizeof q, "n(%s)-e(%s=[%s,%s])-n()", hub, c->f, c->miss, c->fv[0]);
				char *r1 = strdup(query(&g, q, 0, &st));
				CHECK(st == LG_OK);
				snprintf(q, sizeof q, "n(%s)-e(%s=%s)-n()", hub, c->f, c->fv[0]);
				CHECK(!strcmp(r1, query(&g, q, 0, &st)));
				free(r1);
			}
			snprintf(q, sizeof q, "n(%s)-e(%s=%s)-n()", hub, c->f, c->wrong);
			CHECK(t_chains(query(&g, q, 0, &st)) == 0 && st == LG_OK);
			snprintf(q, sizeof q, "n(%s)-e(%s=[%s,%s])-n()", hub, c->f, c->wrong, c->fv[0]);
			char *r1 = strdup(query(&g, q, 0, &st));
			CHECK(st == LG_OK);
			snprintf(q, sizeof q, "n(%s)-e(%s=%s)-n()", hub, c->f, c->fv[0]);
			CHECK(!strcmp(r1, query(&g, q, 0, &st)));
			free(r1);
		}
		/* a second field alongside the first still filters */
		{
			lg_err_t st;
			char q[512];
			snprintf(q, sizeof q, "n(%s)-e(%s=%s, %s=%s)-n()", hub, c->f, c->fv[0], c->g, c->gv[0]);
			char *r1 = strdup(query(&g, q, 0, &st));
			CHECK(st == LG_OK);
			snprintf(q, sizeof q, "n(%s)-e(%s=%s)-n()", hub, c->f, c->fv[0]);
			char *r2 = query(&g, q, 0, &st);
			CHECK(nchains(r1) > 0 && nchains(r1) < nchains(r2));
			free(r1);
		}
		CHECK(LG_OK == run(LG_OP_JOB_DELETE, &g, NULL));
		printf("lgqladj: %s ok\n", c->name);
	}
	printf("lgqladj: ok\n");
	t_rmtree(dir);
	return 0;
}
