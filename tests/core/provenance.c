/* property provenance: which txns contribute to a value, a nested member or a set entry, now and as of a txn. */
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "graph_int.h"
#include "db.h"
#include "idhelp.h"
#include "ingest.h"
#include "job.h"
#include "jsb.h"
#include "lg.h"
#include "prov.h"
#include "value.h"
#include "jobhelp.h"

#include "opnhelp.h"
#include "check.h"
#include "tmphelp.h"
#include "jsonhelp.h"
#include "jwalk.h"

static lg_t *lg;
static char dir[] = "/tmp/lg-provenance-XXXXXX";
static char id[LG_JOB_ID_MAX + 1];
static lg_graph_t g;
static lg_graph_txn_t t;
static int64_t clock_us = 1700000000000000LL;
static int64_t fake_clock(void *ud){ (void)ud; return clock_us; }

static void begin(void){
	clock_us += 1000000;
	const lg_graph_opts_t o = { .sync = LG_SYNC_NONE }; // the window test makes thousands of commits
	CHECK(0 == lg_job_open(lg, id, 0, &o, NULL, &g));
	t = t_begin(g, NULL, 0);
	CHECK(t);
}

// commits and returns the id of the txn that was written
static lg_txnid_t commit(void){
	CHECK(0 == lg_graph_txn_commit(t));
	lg_graph_close(g);
	lg_graph_t rg;
	CHECK(0 == lg_job_open(lg, id, LG_RDONLY, NULL, NULL, &rg));
	lg_graph_txn_t rt = t_begin(rg, NULL, DB_RDONLY);
	const lg_txnid_t e = lg_graph_txn_next_id(rt);
	lg_graph_txn_abort(rt);
	lg_graph_close(rg);
	return e - 1;
}

static lg_txnid_t post(const char *json){
	begin();
	CHECK(0 == t_ingest(t, json, 0));
	return commit();
}

static lg_txnid_t meta(const char *json){
	begin();
	buf_t m = t_jdoc(json);
	CHECK(0 == lg_job_meta_merge(t, m.p, m.n));
	lg_mem_free(m.p);
	return commit();
}

// the txn that created a record
static lg_txnid_t created(lg_logid_t r){
	lg_graph_t rg;
	CHECK(0 == lg_job_open(lg, id, LG_RDONLY, NULL, NULL, &rg));
	lg_graph_txn_t rt = t_begin(rg, NULL, DB_RDONLY);
	const lg_txnid_t c = lg_graph_log_txnid(rt, r);
	lg_graph_txn_abort(rt);
	lg_graph_close(rg);
	return c;
}

static lg_logid_t node_id(const char *value){
	char q[64];
	snprintf(q, sizeof q, "\"%s\"", value);
	buf_t x = t_jdoc("\"t\""), y = t_jdoc(q);
	lg_graph_t rg;
	CHECK(0 == lg_job_open(lg, id, LG_RDONLY, NULL, NULL, &rg));
	lg_graph_txn_t rt = t_begin(rg, NULL, DB_RDONLY);
	lg_node_t *n = t_node_lookup(rt, x.p, x.n, y.p, y.n, 0);
	CHECK(n);
	const lg_logid_t r = ((lg_entry_t *)n)->id;
	lg_mem_free(n);
	lg_graph_txn_abort(rt);
	lg_graph_close(rg);
	lg_mem_free(x.p);
	lg_mem_free(y.p);
	return r;
}

static char got[32768];
typedef struct { size_t at; } sink_t;

static lg_err_t emit(void *ud, lg_txnid_t txn, size_t natoms, const lg_jbuf_t *sample){
	sink_t *s = ud;
	lg_jbuf_t doc = { 0 };
	lg_jbuf_byte(&doc, JSB_ARR);
	lg_jbuf_add(&doc, sample->p, sample->n);
	lg_jbuf_byte(&doc, JSB_ARR_END);
	lg_jbuf_byte(&doc, JSB_DOC_END);
	CHECK(!doc.err);
	char *j;
	size_t jn;
	CHECK(0 == lg_value_decode(NULL, doc.p, doc.n, &j, &jn));
	lg_jbuf_free(&doc);
	CHECK(s->at + jn + 64 < sizeof got);
	s->at += (size_t)snprintf(got + s->at, sizeof got - s->at, "%llu:%zu:%.*s;", (unsigned long long)txn, natoms, (int)jn, j);
	lg_mem_free(j);
	return LG_OK;
}

static lg_prov_info_t info;
static size_t sample_cap; // atoms listed per txn; 0 = the default

// the contributions to the value at path in owner as of asof, as "txn:atoms:sample;..."; *err gets the status
static const char *prov(lg_logid_t owner, const char *path, lg_txnid_t asof, lg_err_t *err){
	buf_t p = t_jdoc(path);
	lg_graph_t rg;
	CHECK(0 == lg_job_open(lg, id, LG_RDONLY, NULL, NULL, &rg));
	lg_graph_txn_t rt = t_begin(rg, NULL, DB_RDONLY);
	sink_t s = { 0 };
	got[0] = 0;
	const lg_err_t r = lg_prov(rt, owner, p.p, p.n, asof, sample_cap, emit, &s, &info);
	if(err)
		*err = r;
	else
		CHECK(r == LG_OK);
	lg_graph_txn_abort(rt);
	lg_graph_close(rg);
	lg_mem_free(p.p);
	return got;
}

// the names of the properties of a record as of asof, comma separated; *rc is lg_prov_props' answer
static const char *props(lg_logid_t owner, lg_txnid_t asof, lg_err_t *rc){
	static char out[256];
	lg_graph_t rg;
	CHECK(0 == lg_job_open(lg, id, LG_RDONLY, NULL, NULL, &rg));
	lg_graph_txn_t rt = t_begin(rg, NULL, DB_RDONLY);
	lg_jbuf_t names = { 0 };
	int kind = 0;
	*rc = lg_prov_props(rt, owner, asof, &names, &kind);
	CHECK(*rc || kind == LG_GRAPH_NODE || kind == LG_GRAPH_EDGE || kind == LG_PROV_GRAPH);
	out[0] = 0;
	if(names.n){
		lg_jw_t w = { names.p, names.p + names.n, NULL };
		const uint8_t *e;
		size_t en;
		while(lg_jw_value(&w, &e, &en))
			snprintf(out + strlen(out), sizeof out - strlen(out), "%s%.*s", out[0] ? "," : "", (int)en - 1, (const char *)e + 1);
	}
	lg_jbuf_free(&names);
	lg_graph_txn_abort(rt);
	lg_graph_close(rg);
	return out;
}

#define PROV(owner, path, asof) prov(owner, path, asof, NULL)

static const char *fmt(const char *f, ...) __attribute__((format(printf, 1, 2)));
static const char *fmt(const char *f, ...){
	static char b[4096];
	va_list ap;
	va_start(ap, f);
	vsnprintf(b, sizeof b, f, ap);
	va_end(ap);
	return b;
}

#define U(x) ((unsigned long long)(x))

int main(void){
	t_tmpdir(dir);
	lg = lg_new();
	CHECK(!lg_set_dir(lg, dir));
	lg_set_clock(lg, fake_clock, NULL);
	CHECK(0 == t_job_create(lg, NULL, NULL, NULL, NULL, id));

	const lg_txnid_t t1 = post("{\"nodes\":[{\"type\":\"t\",\"value\":\"a\",\"o\":{\"x\":1,\"y\":2,\"tags\":[\"a\",\"b\"]},\"s\":\"v1\"}]}");
	const lg_txnid_t t2 = post("{\"nodes\":[{\"type\":\"t\",\"value\":\"a\",\"o\":{\"x\":1.0,\"z\":3}}]}");
	const lg_txnid_t t3 = post("{\"nodes\":[{\"type\":\"t\",\"value\":\"a\",\"o\":{\"x\":5,\"tags\":[\"c\",\"a\"]}}]}");
	CHECK(t1 < t2 && t2 < t3);
	const lg_logid_t a = node_id("a");

	/* the whole value: an atom belongs to the txn that wrote it. x was rewritten with an equal number in t2 (no change), and
	 * changed in t3; tag a was written again in t3 */
	CHECK_STR(PROV(a, "[\"o\"]", 0), fmt("%llu:3:[{\"path\":[\"y\"],\"value\":2},{\"path\":[\"tags\"],\"member\":\"a\"},{\"path\":[\"tags\"],\"member\":\"b\"}];"
	          "%llu:1:[{\"path\":[\"z\"],\"value\":3}];%llu:2:[{\"path\":[\"x\"],\"value\":5},{\"path\":[\"tags\"],\"member\":\"c\"}];", U(t1), U(t2), U(t3)));
	CHECK(info.exists && !info.truncated && info.owner == LG_GRAPH_NODE && info.atoms == 6);
	/* a nested set, a member of it, a nested scalar, a top-level scalar */
	CHECK_STR(PROV(a, "[\"o\",\"tags\"]", 0), fmt("%llu:2:[{\"path\":[],\"member\":\"a\"},{\"path\":[],\"member\":\"b\"}];%llu:1:[{\"path\":[],\"member\":\"c\"}];", U(t1), U(t3)));
	CHECK_STR(PROV(a, "[\"o\",\"tags\",\"a\"]", 0), fmt("%llu:1:[{\"path\":[],\"member\":\"a\"}];", U(t1)));
	CHECK_STR(PROV(a, "[\"o\",\"tags\",\"c\"]", 0), fmt("%llu:1:[{\"path\":[],\"member\":\"c\"}];", U(t3)));
	CHECK_STR(PROV(a, "[\"o\",\"x\"]", 0), fmt("%llu:1:[{\"path\":[],\"value\":5}];", U(t3)));
	CHECK_STR(PROV(a, "[\"s\"]", 0), fmt("%llu:1:[{\"path\":[],\"value\":\"v1\"}];", U(t1)));
	/* as of an earlier txn: the state before it began */
	CHECK_STR(PROV(a, "[\"o\"]", t3), fmt("%llu:4:[{\"path\":[\"x\"],\"value\":1},{\"path\":[\"y\"],\"value\":2},{\"path\":[\"tags\"],\"member\":\"a\"},{\"path\":[\"tags\"],\"member\":\"b\"}];"
	          "%llu:1:[{\"path\":[\"z\"],\"value\":3}];", U(t1), U(t2)));
	CHECK_STR(PROV(a, "[\"o\",\"x\"]", t3), fmt("%llu:1:[{\"path\":[],\"value\":1}];", U(t1)));
	CHECK_STR(PROV(a, "[\"o\",\"tags\"]", t3), fmt("%llu:2:[{\"path\":[],\"member\":\"a\"},{\"path\":[],\"member\":\"b\"}];", U(t1)));
	CHECK_STR(PROV(a, "[\"o\",\"z\"]", t2), "");
	CHECK(!info.exists && !info.ended);
	{ // before the txn that made it there was no such record
		lg_err_t rc;
		prov(a, "[\"o\"]", t1, &rc);
		CHECK(rc == LG_E_NOT_FOUND);
		CHECK_STR(props(a, t1, &rc), "");
		CHECK(rc == LG_E_NOT_FOUND);
		CHECK_STR(props(a, t1 + 1, &rc), "o,s");
		CHECK(rc == LG_OK);
	}
	/* nothing there */
	CHECK_STR(PROV(a, "[\"o\",\"nope\"]", 0), "");
	CHECK(!info.exists && info.owner == LG_GRAPH_NODE);
	CHECK_STR(PROV(a, "[\"o\",\"tags\",\"zzz\"]", 0), "");
	CHECK_STR(PROV(a, "[\"o\",\"x\",\"deeper\"]", 0), "");
	CHECK_STR(PROV(a, "[\"never set\"]", 0), "");
	CHECK(!info.exists);

	/* a property deleted and written again: the runs start over, and the deletion is where an earlier question ends */
	const lg_txnid_t t4 = post("{\"nodes\":[{\"type\":\"t\",\"value\":\"a\",\"$delete\":[\"o\"]}]}");
	CHECK_STR(PROV(a, "[\"o\",\"x\"]", 0), "");
	CHECK(!info.exists && info.ended == t4);
	CHECK_STR(PROV(a, "[\"o\",\"x\"]", t4), fmt("%llu:1:[{\"path\":[],\"value\":5}];", U(t3)));
	const lg_txnid_t t5 = post("{\"nodes\":[{\"type\":\"t\",\"value\":\"a\",\"o\":{\"x\":5,\"w\":[1,2]}}]}");
	CHECK_STR(PROV(a, "[\"o\"]", 0), fmt("%llu:3:[{\"path\":[\"w\"],\"member\":1},{\"path\":[\"w\"],\"member\":2},{\"path\":[\"x\"],\"value\":5}];", U(t5)));
	CHECK_STR(PROV(a, "[\"o\",\"x\"]", 0), fmt("%llu:1:[{\"path\":[],\"value\":5}];", U(t5)));
	CHECK_STR(PROV(a, "[\"o\",\"x\"]", t5), "");
	CHECK(info.ended == t4);
	CHECK_STR(PROV(a, "[\"o\",\"x\"]", t4), fmt("%llu:1:[{\"path\":[],\"value\":5}];", U(t3)));
	/* numbers in a set are one member whatever the spelling */
	CHECK_STR(PROV(a, "[\"o\",\"w\",1.0]", 0), fmt("%llu:1:[{\"path\":[],\"member\":1}];", U(t5)));
	/* a member removed by $delete and put back: the later write */
	const lg_txnid_t t6 = post("{\"nodes\":[{\"type\":\"t\",\"value\":\"a\",\"$delete\":[[\"o\",\"w\",1]]}]}");
	CHECK_STR(PROV(a, "[\"o\",\"w\"]", 0), fmt("%llu:1:[{\"path\":[],\"member\":2}];", U(t5)));
	const lg_txnid_t t7 = post("{\"nodes\":[{\"type\":\"t\",\"value\":\"a\",\"o\":{\"w\":[1]}}]}");
	CHECK_STR(PROV(a, "[\"o\",\"w\"]", 0), fmt("%llu:1:[{\"path\":[],\"member\":2}];%llu:1:[{\"path\":[],\"member\":1}];", U(t5), U(t7)));
	CHECK_STR(PROV(a, "[\"o\",\"w\"]", t7), fmt("%llu:1:[{\"path\":[],\"member\":2}];", U(t5)));
	(void)t6;

	/* a big object kept as splices: a change to one member is that member's txn, the rest keep the txn that wrote them */
	{
		char big[8192], *w = big;
		w += snprintf(w, sizeof big - (size_t)(w - big), "{\"nodes\":[{\"type\":\"t\",\"value\":\"b\",\"big\":{");
		for(int i = 0; i < 300; i++)
			w += snprintf(w, sizeof big - (size_t)(w - big), "%s\"k%03d\":0", i ? "," : "", i);
		strcpy(w, "}}]}");
		const lg_txnid_t b1 = post(big);
		const lg_txnid_t b2 = post("{\"nodes\":[{\"type\":\"t\",\"value\":\"b\",\"big\":{\"k007\":1}}]}");
		const lg_txnid_t b3 = post("{\"nodes\":[{\"type\":\"t\",\"value\":\"b\",\"big\":{\"k150\":2,\"zz\":[\"q\"]}}]}");
		const lg_logid_t b = node_id("b");
		CHECK_STR(PROV(b, "[\"big\",\"k007\"]", 0), fmt("%llu:1:[{\"path\":[],\"value\":1}];", U(b2)));
		CHECK_STR(PROV(b, "[\"big\",\"k008\"]", 0), fmt("%llu:1:[{\"path\":[],\"value\":0}];", U(b1)));
		CHECK_STR(PROV(b, "[\"big\",\"k150\"]", 0), fmt("%llu:1:[{\"path\":[],\"value\":2}];", U(b3)));
		CHECK_STR(PROV(b, "[\"big\",\"k150\"]", b3), fmt("%llu:1:[{\"path\":[],\"value\":0}];", U(b1)));
		CHECK_STR(PROV(b, "[\"big\",\"zz\",\"q\"]", 0), fmt("%llu:1:[{\"path\":[],\"member\":\"q\"}];", U(b3)));
		const char *r = PROV(b, "[\"big\"]", 0);
		CHECK(info.atoms == 301 && info.exists);
		CHECK(!strncmp(r, fmt("%llu:298:", U(b1)), strlen(fmt("%llu:298:", U(b1)))));
		CHECK(strstr(r, fmt(";%llu:1:", U(b2))) && strstr(r, fmt(";%llu:2:", U(b3))));
		{ /* the atoms listed per txn: eight by default, as many as asked, all of them at LG_PROV_ATOMS */
			const char *key = "\"path\"";
			const size_t want[] = { 0, 3, 298, LG_PROV_ATOMS };
			const size_t listed[] = { LG_PROV_SAMPLE, 3, 298, 298 };
			for(size_t i = 0; i < 4; i++){
				sample_cap = want[i];
				const char *s = PROV(b, "[\"big\"]", 0), *end = strchr(s, ';');
				size_t n = 0;
				for(const char *q = s; (q = strstr(q, key)) && q < end; q++)
					n++;
				CHECK(n == listed[i]);
				CHECK(info.atoms == 301);
			}
			sample_cap = 0;
		}
		{ /* the later versions really are splices */
			lg_graph_t rg;
			CHECK(0 == lg_job_open(lg, id, LG_RDONLY, NULL, NULL, &rg));
			lg_graph_txn_t rt = t_begin(rg, NULL, DB_RDONLY);
			lg_strid_t k;
			lg_logid_t *v;
			size_t nv, splices = 0;
			CHECK(0 == lg_graph_string_lookup(rt, &k, "big", 3));
			CHECK(0 == lg_graph_prop_versions(rt, b, k, 0, &v, &nv));
			CHECK(nv == 3);
			for(size_t i = 0; i < nv; i++){
				lg_entry_t *e = lg_graph_entry(rt, v[i]);
				CHECK(e);
				splices += ((lg_prop_t *)e)->val == LG_VAL_SPLICE;
				lg_mem_free(e);
			}
			CHECK(splices >= 1);
			lg_mem_free(v);
			lg_graph_txn_abort(rt);
			lg_graph_close(rg);
		}
	}

	/* an edge's properties, and an owner that is deleted */
	const lg_txnid_t e1 = post("{\"edges\":[{\"type\":\"e\",\"$src\":{\"type\":\"t\",\"value\":\"a\"},\"$tgt\":{\"type\":\"t\",\"value\":\"c\"},\"p\":{\"m\":1}}]}");
	lg_logid_t eid;
	{
		lg_graph_t rg;
		CHECK(0 == lg_job_open(lg, id, LG_RDONLY, NULL, NULL, &rg));
		lg_graph_txn_t rt = t_begin(rg, NULL, DB_RDONLY);
		lg_node_t *n = NULL;
		lg_graph_iter_t it = lg_graph_edges(rt, 0);
		CHECK(it);
		lg_entry_t *e = lg_graph_iter_next(it);
		CHECK(e);
		eid = e->id;
		lg_mem_free(e);
		(void)n;
		lg_graph_iter_close(it);
		lg_graph_txn_abort(rt);
		lg_graph_close(rg);
	}
	CHECK_STR(PROV(eid, "[\"p\",\"m\"]", 0), fmt("%llu:1:[{\"path\":[],\"value\":1}];", U(e1)));
	CHECK(info.owner == LG_GRAPH_EDGE);
	lg_err_t err;
	begin();
	{
		buf_t x = t_jdoc("\"t\""), y = t_jdoc("\"c\"");
		lg_node_t *n = t_node_lookup(t, x.p, x.n, y.p, y.n, 0);
		CHECK(n && lg_graph_delete(t, (lg_entry_t *)n));
		lg_mem_free(n);
		lg_mem_free(x.p);
		lg_mem_free(y.p);
	}
	const lg_txnid_t d1 = commit();
	CHECK_STR(PROV(eid, "[\"p\",\"m\"]", 0), "");
	CHECK(!info.exists && info.ended == d1);
	CHECK_STR(PROV(eid, "[\"p\",\"m\"]", d1), fmt("%llu:1:[{\"path\":[],\"value\":1}];", U(e1)));
	CHECK(info.exists);

	/* a window of LG_PROV_VERSIONS versions: an atom that outlives it is credited to the txn of the oldest version read */
	{
		lg_txnid_t first = 0, tx = 0;
		char doc[160];
		for(int i = 0; i < LG_PROV_VERSIONS + 4; i++){
			snprintf(doc, sizeof doc, "{\"nodes\":[{\"type\":\"t\",\"value\":\"w\",\"o\":{\"keep\":1,\"n\":%d}}]}", i);
			tx = post(doc);
			if(!first)
				first = tx;
		}
		const lg_logid_t w = node_id("w");
		const lg_txnid_t oldest = tx - (LG_PROV_VERSIONS - 1);
		CHECK_STR(PROV(w, "[\"o\",\"keep\"]", 0), fmt("%llu:1:[{\"path\":[],\"value\":1}];", U(oldest)));
		CHECK(info.exists && info.truncated);
		CHECK_STR(PROV(w, "[\"o\",\"keep\"]", oldest + 1), fmt("%llu:1:[{\"path\":[],\"value\":1}];", U(first)));
		CHECK(info.exists && !info.truncated);
		CHECK_STR(PROV(w, "[\"o\",\"n\"]", 0), fmt("%llu:1:[{\"path\":[],\"value\":%d}];", U(tx), LG_PROV_VERSIONS + 3));
		CHECK(!info.truncated);
	}

	/* the properties of a record */
	{
		lg_err_t rc;
		CHECK_STR(props(node_id("w"), 0, &rc), "o");
		CHECK(rc == LG_OK);
		CHECK_STR(props(eid, d1, &rc), "p");
		CHECK(rc == LG_OK);
		CHECK_STR(props(eid, 0, &rc), "");   // the endpoint is deleted
		CHECK(rc == LG_OK);
		CHECK_STR(props(99999, 0, &rc), "");
		CHECK(rc == LG_E_NOT_FOUND);
	}

	/* the record a node was created in is not the txn of any value: a rewrite does not move it */
	CHECK(created(a) == t1);
	CHECK(created(node_id("w")) > t5);

	/* the graph (owner 0): only meta, written through the meta route */
	{
		lg_err_t rc;
		CHECK_STR(props(0, 0, &rc), "");   // no meta yet
		CHECK(rc == LG_OK);
		CHECK_STR(PROV(0, "[\"meta\"]", 0), "");
		CHECK(!info.exists && info.owner == LG_PROV_GRAPH);
		const lg_txnid_t m1 = meta("{\"owner\":\"ann\",\"stage\":{\"n\":1}}");
		const lg_txnid_t m2 = meta("{\"stage\":{\"n\":2}}");
		CHECK(m1 < m2);
		CHECK_STR(props(0, 0, &rc), "meta");
		CHECK(rc == LG_OK);
		CHECK_STR(props(0, m1, &rc), "");
		CHECK_STR(PROV(0, "[\"meta\"]", 0), fmt("%llu:1:[{\"path\":[\"owner\"],\"value\":\"ann\"}];%llu:1:[{\"path\":[\"stage\",\"n\"],\"value\":2}];", U(m1), U(m2)));
		CHECK(info.exists && info.owner == LG_PROV_GRAPH && info.atoms == 2);
		CHECK_STR(PROV(0, "[\"meta\",\"stage\",\"n\"]", 0), fmt("%llu:1:[{\"path\":[],\"value\":2}];", U(m2)));
		CHECK_STR(PROV(0, "[\"meta\",\"stage\",\"n\"]", m2), fmt("%llu:1:[{\"path\":[],\"value\":1}];", U(m1)));
		CHECK_STR(PROV(0, "[\"meta\"]", m1), "");
		CHECK(!info.exists);
		/* what is not meta is not traced */
		prov(0, "[\"$config\"]", 0, &rc);
		CHECK(rc == LG_E_BAD_ARG);
		prov(0, "[\"o\"]", 0, &rc);
		CHECK(rc == LG_E_BAD_ARG);
	}

	/* bad requests */
	prov(a, "[]", 0, &err);
	CHECK(err == LG_E_BAD_ARG);
	prov(a, "{\"o\":1}", 0, &err);
	CHECK(err == LG_E_BAD_ARG);
	prov(a, "[1]", 0, &err);
	CHECK(err == LG_E_BAD_ARG);
	prov(a, "[\"o\",1,\"x\"]", 0, &err);
	CHECK(err == LG_E_BAD_ARG);
	prov(a, "[\"o\",[\"x\"]]", 0, &err);
	CHECK(err == LG_E_BAD_ARG);
	prov(a, "[\"o\",{\"x\":1}]", 0, &err);
	CHECK(err == LG_E_BAD_ARG);
	prov(a, "\"o\"", 0, &err);
	CHECK(err == LG_E_BAD_ARG);
	prov(99999, "[\"o\"]", 0, &err);
	CHECK(err == LG_E_NOT_FOUND);

	lg_free(lg);
	t_rmtree(dir);
	puts("provenance ok");
	return 0;
}
