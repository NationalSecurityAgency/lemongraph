/* Custom key schemas: identity over k typed fields (string/number/boolean, nullable or not), at the graph layer and through
 * requests (ingest, render, dump, restore, clone), and the canonical number form against lg_value_equiv. */
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "graph_int.h"
#include "jsb.h"
#include "keys.h"
#include "lg.h"
#include "lg_error.h"
#include "req.h"
#include "valcmp.h"
#include "value.h"

#include "opnhelp.h"
#include "check.h"
#include "tmphelp.h"
#include "jsonhelp.h"

static lg_t *lg;
static char dir[] = "/tmp/lg-identity-XXXXXX";

static const char SCHEMA[] =
	"{\"nodes\":[{\"name\":\"name\",\"type\":\"string\"},{\"name\":\"ver\",\"type\":\"number\",\"nullable\":true},"
	"{\"name\":\"ok\",\"type\":\"boolean\",\"nullable\":true}],"
	"\"edges\":[{\"name\":\"kind\",\"type\":\"string\",\"nullable\":false},{\"name\":\"w\",\"type\":\"number\"},{\"name\":\"flag\",\"type\":\"boolean\"}]}";

/* ---- field documents ---- */
typedef struct { uint8_t b[512]; lg_keyval_t v; } fv_t;

static lg_keyval_t S(fv_t *f, const char *s){
	size_t n = strlen(s);
	f->b[0] = JSB_STR;
	memcpy(f->b + 1, s, n);
	f->b[n + 1] = JSB_DOC_END;
	return f->v = (lg_keyval_t){ f->b, n + 2 };
}
static lg_keyval_t N(fv_t *f, const char *s){
	size_t n = strlen(s);
	CHECK(n < 500);
	f->b[0] = JSB_NUM;
	memcpy(f->b + 1, s, n);
	f->b[n + 1] = JSB_DOC_END;
	return f->v = (lg_keyval_t){ f->b, n + 2 };
}
static lg_keyval_t B(fv_t *f, int t){
	f->b[0] = t ? JSB_TRUE : JSB_FALSE;
	f->b[1] = JSB_DOC_END;
	return f->v = (lg_keyval_t){ f->b, 2 };
}
static const lg_keyval_t NUL = { NULL, 0 };

static void parse_schema(lg_jbuf_t *c){
	uint8_t *d;
	size_t dn;
	char why[200];
	CHECK(0 == lg_value_encode(NULL, SCHEMA, strlen(SCHEMA), &d, &dn));
	CHECK(0 == lg_keys_parse(d, dn - 1, c, why, sizeof why));
	lg_mem_free(d);
}

static lg_logid_t nid(lg_graph_txn_t t, lg_keyval_t a, lg_keyval_t b, lg_keyval_t c){
	lg_keyval_t k[3] = { a, b, c };
	lg_node_t *n = lg_graph_node_resolve(t, k, 3);
	CHECK(n);
	lg_logid_t id = n->id;
	lg_mem_free(n);
	return id;
}

static lg_logid_t eid(lg_graph_txn_t t, lg_logid_t s, lg_logid_t d, lg_keyval_t a, lg_keyval_t b, lg_keyval_t c){
	lg_keyval_t k[3] = { a, b, c };
	lg_node_t *sn = (lg_node_t *)lg_graph_entry(t, s), *dn = (lg_node_t *)lg_graph_entry(t, d);
	CHECK(sn && dn);
	lg_edge_t *e = lg_graph_edge_resolve(t, sn, dn, k, 3);
	CHECK(e);
	lg_logid_t id = e->id;
	lg_mem_free(e);
	lg_mem_free(sn);
	lg_mem_free(dn);
	return id;
}

static size_t count_iter(lg_graph_iter_t it){
	size_t n = 0;
	lg_entry_t *e;
	if(!it) /* a value never stored cannot match: no iterator */
		return 0;
	while((e = lg_graph_iter_next(it))){
		n++;
		lg_mem_free(e);
	}
	lg_graph_iter_close(it);
	return n;
}

static void test_graph(void){
	char path[256];
	snprintf(path, sizeof path, "%s/g.db", dir);
	lg_jbuf_t c = { 0 };
	parse_schema(&c);
	lg_graph_opts_t o = { .keys = c.p, .keys_len = c.n };
	lg_graph_t g = t_open(NULL, path, LG_OPEN_CREATE, &o);
	CHECK(g);
	lg_graph_txn_t t = t_begin(g, NULL, 0);
	CHECK(t && lg_graph_key_count(t, 0) == 3 && lg_graph_key_count(t, 1) == 3);
	fv_t a, b, c1, c2, c3, ex;
	lg_keyval_t host = S(&a, "host");

	/* numbers: value decides identity, not spelling */
	lg_logid_t one = nid(t, host, N(&b, "1"), NUL);
	CHECK(one == nid(t, host, N(&b, "1.0"), NUL));
	CHECK(one == nid(t, host, N(&b, "1e0"), NUL));
	CHECK(one == nid(t, host, N(&b, "0.1e1"), NUL));
	CHECK(one == nid(t, host, N(&b, "10e-1"), NUL));
	CHECK(one == nid(t, host, N(&b, "1.000"), NUL));
	lg_logid_t two = nid(t, host, N(&b, "2"), NUL);
	CHECK(two != one);
	lg_logid_t h = nid(t, host, N(&b, "100"), NUL);
	CHECK(h == nid(t, host, N(&b, "1e2"), NUL) && h == nid(t, host, N(&b, "1.00E+2"), NUL));
	lg_logid_t zero = nid(t, host, N(&b, "0"), NUL);
	CHECK(zero == nid(t, host, N(&b, "-0"), NUL) && zero == nid(t, host, N(&b, "0.0"), NUL) && zero == nid(t, host, N(&b, "0e5"), NUL));
	CHECK(nid(t, host, N(&b, "-1"), NUL) != one);
	lg_logid_t big = nid(t, host, N(&b, "12345678901234567890123456789"), NUL);
	CHECK(big == nid(t, host, N(&b, "1.2345678901234567890123456789e28"), NUL));
	CHECK(big != nid(t, host, N(&b, "12345678901234567890123456788"), NUL));
	CHECK(big != nid(t, host, N(&b, "1234567890123456789012345678.9"), NUL));
	lg_logid_t small = nid(t, host, N(&b, "0.000000000000000000001"), NUL);
	CHECK(small == nid(t, host, N(&b, "1e-21"), NUL) && small != zero);

	/* null is its own value, distinct from every present one; booleans too */
	lg_logid_t nn = nid(t, host, NUL, NUL);
	CHECK(nn != zero && nn != one && nn == nid(t, host, NUL, NUL));
	lg_logid_t bt = nid(t, host, NUL, B(&c1, 1)), bf = nid(t, host, NUL, B(&c2, 0));
	CHECK(bt != bf && bt != nn && bf != nn);
	CHECK(bt == nid(t, host, NUL, B(&c3, 1)));
	CHECK(bt != nid(t, S(&b, "hosu"), NUL, B(&c3, 1)));

	/* lookup finds what resolve made, and nothing else */
	{
		lg_keyval_t k[3] = { host, N(&b, "2.0"), NUL };
		lg_node_t *n = lg_graph_node_lookup(t, k, 3, 0);
		CHECK(n && n->id == two);
		CHECK(n->key[0] && n->key[1] && !n->key[2]);
		size_t l;
		char *s = lg_graph_string(t, n->key[1], &l);
		CHECK(s && l == 3 && (uint8_t)s[0] == JSB_NUM && s[1] == '2');
		CHECK(NULL == lg_graph_string(t, n->key[2], &l));
		lg_mem_free(n);
		k[1] = N(&b, "3");
		CHECK(NULL == lg_graph_node_lookup(t, k, 3, 0));
	}

	/* validation: a bad field is BAD_ARG and leaves the txn usable */
	{
		lg_keyval_t k[3] = { NUL, NUL, NUL };
		CHECK(NULL == lg_graph_node_resolve(t, k, 3) && LG_E_BAD_ARG == lg_graph_txn_last_error(t));
		k[0] = host;
		k[1] = S(&b, "text");
		CHECK(NULL == lg_graph_node_resolve(t, k, 3) && LG_E_BAD_ARG == lg_graph_txn_last_error(t));
		k[1] = N(&b, "1");
		k[2] = N(&c1, "1");
		CHECK(NULL == lg_graph_node_resolve(t, k, 3) && LG_E_BAD_ARG == lg_graph_txn_last_error(t));
		k[2] = NUL;
		k[0] = N(&c2, "5");
		CHECK(NULL == lg_graph_node_resolve(t, k, 3) && LG_E_BAD_ARG == lg_graph_txn_last_error(t));
		k[0] = host;
		CHECK(NULL == lg_graph_node_resolve(t, k, 2) && LG_E_BAD_ARG == lg_graph_txn_last_error(t));
		CHECK(NULL == lg_graph_node_resolve(t, k, 4) && LG_E_BAD_ARG == lg_graph_txn_last_error(t));
		fv_t bad;
		k[1] = N(&bad, "1.5.2");
		CHECK(NULL == lg_graph_node_resolve(t, k, 3) && LG_E_BAD_ARG == lg_graph_txn_last_error(t));
		k[1] = N(&bad, "1e1234567890123456789");
		CHECK(NULL == lg_graph_node_resolve(t, k, 3) && LG_E_BAD_ARG == lg_graph_txn_last_error(t));
		CHECK(0 == lg_graph_txn_error(t));
	}

	/* edges: 3 fields (kind not null; w, flag nullable), identity = fields + src + tgt */
	lg_logid_t x = nid(t, S(&ex, "x"), NUL, NUL), y = nid(t, S(&ex, "y"), NUL, NUL), z = nid(t, S(&ex, "z"), NUL, NUL);
	fv_t k1, k2, k3;
	lg_logid_t e1 = eid(t, x, y, S(&k1, "link"), N(&k2, "7"), B(&k3, 1));
	CHECK(e1 == eid(t, x, y, S(&k1, "link"), N(&k2, "7.0"), B(&k3, 1)));
	CHECK(e1 != eid(t, y, x, S(&k1, "link"), N(&k2, "7"), B(&k3, 1)));
	CHECK(e1 != eid(t, x, z, S(&k1, "link"), N(&k2, "7"), B(&k3, 1)));
	CHECK(e1 != eid(t, x, y, S(&k1, "link"), N(&k2, "8"), B(&k3, 1)));
	CHECK(e1 != eid(t, x, y, S(&k1, "link"), N(&k2, "7"), B(&k3, 0)));
	CHECK(e1 != eid(t, x, y, S(&k1, "link"), N(&k2, "7"), NUL));
	CHECK(e1 != eid(t, x, y, S(&k1, "lonk"), N(&k2, "7"), B(&k3, 1)));
	lg_logid_t e2 = eid(t, x, y, S(&k1, "link"), NUL, NUL);
	CHECK(e2 != e1 && e2 == eid(t, x, y, S(&k1, "link"), NUL, NUL));
	{
		lg_keyval_t k[3] = { S(&k1, "link"), N(&k2, "7"), B(&k3, 1) };
		lg_node_t *sn = (lg_node_t *)lg_graph_entry(t, x), *dn = (lg_node_t *)lg_graph_entry(t, y), *zn = (lg_node_t *)lg_graph_entry(t, z);
		lg_edge_t *e = lg_graph_edge_lookup(t, sn, dn, k, 3, 0);
		CHECK(e && e->id == e1 && e->src == x && e->tgt == y && e->key[0] && e->key[1] && e->key[2]);
		lg_mem_free(e);
		CHECK(NULL == lg_graph_edge_lookup(t, zn, sn, k, 3, 0));
		lg_mem_free(zn);
		lg_mem_free(sn);
		lg_mem_free(dn);
		k[0] = NUL; /* kind is not nullable */
		sn = (lg_node_t *)lg_graph_entry(t, x);
		dn = (lg_node_t *)lg_graph_entry(t, y);
		CHECK(NULL == lg_graph_edge_resolve(t, sn, dn, k, 3) && LG_E_BAD_ARG == lg_graph_txn_last_error(t));
		lg_mem_free(sn);
		lg_mem_free(dn);
	}

	/* prefix iterators: leading fields only; non-leading fields are by scan, not index */
	{
		lg_keyval_t k[3] = { host, N(&b, "1e0"), NUL };
		{ size_t cnt = count_iter(lg_graph_nodes_prefix(t, k, 1, 0)); if(cnt != 12) fprintf(stderr, "cnt=%zu\n", cnt); CHECK(cnt == 12); }
		CHECK(count_iter(lg_graph_nodes_prefix(t, k, 2, 0)) == 1);
		k[0] = S(&ex, "nohost");
		CHECK(count_iter(lg_graph_nodes_prefix(t, k, 1, 0)) == 0);
		k[0] = S(&k1, "link");
		k[1] = N(&k2, "7");
		CHECK(count_iter(lg_graph_edges_prefix(t, k, 1, 0)) == 7);
		CHECK(count_iter(lg_graph_edges_prefix(t, k, 2, 0)) == 5);
	}
	CHECK(0 == lg_graph_txn_error(t));
	CHECK(0 == lg_graph_txn_commit(t));
	lg_graph_close(g);

	/* everything is still there after reopen, and the schema comes from the file */
	g = t_open(NULL, path, 0, NULL);
	CHECK(g);
	t = t_begin(g, NULL, 0);
	CHECK(t && lg_graph_key_count(t, 0) == 3);
	CHECK(one == nid(t, host, N(&b, "1e0"), NUL));
	lg_graph_txn_abort(t);
	lg_graph_close(g);
	free(c.p);
}

/* ---- requests ---- */
static char out[1 << 16];

static lg_err_t run(lg_op_t op, const lg_args_t *a, const char *json){
	return t_call(lg, op, a, json, out, sizeof out);
}

/* the node and edge arrays of a GET answer: what a copy must reproduce */
static char *lg_graph_part(void){
	char *p = strstr(out, "\"nodes\":[{\"$ID\"");
	if(!p)
		fprintf(stderr, "no nodes in: %s\n", out);
	CHECK(p);
	char *r = strdup(p), *m;
	while((m = strstr(r, ",\"$last_modified\":\""))){ /* stamps differ between a job and its replayed clone */
		char *e = strchr(m + 19, '"');
		CHECK(e);
		memmove(m, e + 1, strlen(e + 1) + 1);
	}
	return r;
}

static void test_requests(void){
	lg_args_t a = { 0 };
	char body[1024], id[LG_JOB_ID_MAX + 1];
	snprintf(body, sizeof body,
	         "{\"keys\":%s,\"config\":{\"enabled\":true},\"nodes\":[{\"name\":\"a\",\"ver\":1.0,\"ok\":true,\"size\":5},{\"name\":\"a\",\"ver\":1,\"ok\":true,\"color\":\"red\"},{\"name\":\"b\"}],"
	         "\"edges\":[{\"$src\":{\"name\":\"a\",\"ver\":1,\"ok\":true},\"$tgt\":{\"name\":\"b\"},\"kind\":\"k\",\"w\":2,\"flag\":false,\"rank\":3},"
	         "{\"$src\":{\"name\":\"a\",\"ver\":1e0,\"ok\":true},\"$tgt\":{\"name\":\"b\"},\"kind\":\"k\",\"w\":2.00,\"flag\":false,\"rank\":4},"
	         "{\"$src\":{\"name\":\"a\",\"ver\":1,\"ok\":true},\"$tgt\":{\"name\":\"b\"},\"kind\":\"k\"}]}", SCHEMA);
	CHECK(LG_OK == run(LG_OP_JOB_CREATE, &a, body));
	t_id_of(out, id);
	lg_args_t g = { .id = id };
	CHECK(LG_OK == run(LG_OP_JOB_INFO, &g, NULL));
	CHECK(strstr(out, "\"nodes\":2") && strstr(out, "\"edges\":2"));

	/* the answer names the job's own fields, with null where a field is null */
	CHECK(LG_OK == run(LG_OP_JOB_GET, &g, NULL));
	CHECK(strstr(out, "\"name\":\"a\"") && strstr(out, "\"ver\":1") && strstr(out, "\"ok\":true"));
	CHECK(strstr(out, "\"ver\":null") && strstr(out, "\"ok\":null"));
	CHECK(strstr(out, "\"kind\":\"k\"") && strstr(out, "\"w\":2") && strstr(out, "\"flag\":false") && strstr(out, "\"w\":null"));
	CHECK(strstr(out, "\"size\":5") && strstr(out, "\"color\":\"red\"") && strstr(out, "\"rank\":4"));
	char *want = lg_graph_part();
	CHECK(!strstr(want, "\"type\":") && !strstr(want, "\"value\":"));

	/* wrong field kinds or a missing non-nullable field refuse the whole body, and change nothing */
	static const char *const bad[] = {
		"{\"nodes\":[{\"name\":7}]}",
		"{\"nodes\":[{\"ver\":1}]}",
		"{\"nodes\":[{\"name\":\"q\",\"ver\":\"1\"}]}",
		"{\"nodes\":[{\"name\":\"q\",\"ok\":1}]}",
		"{\"nodes\":[{\"name\":\"q\",\"ver\":1e99999999999999999999}]}",
		"{\"nodes\":[{\"type\":\"t\",\"value\":\"v\"}]}",
		"{\"edges\":[{\"$src\":{\"name\":\"a\"},\"$tgt\":{\"name\":\"b\"},\"kind\":null}]}",
		"{\"edges\":[{\"$src\":{\"name\":\"a\"},\"$tgt\":{\"name\":\"b\"},\"kind\":\"k\",\"w\":\"2\"}]}",
	};
	for(size_t i = 0; i < sizeof bad / sizeof *bad; i++){
		lg_err_t st = run(LG_OP_JOB_POST, &g, bad[i]);
		if(st != LG_E_BAD_ARG){
			fprintf(stderr, "bad[%zu] %s: %s %s\n", i, bad[i], lg_err_name(st), out);
			exit(1);
		}
	}
	CHECK(LG_OK == run(LG_OP_JOB_GET, &g, NULL));
	char *now = lg_graph_part();
	CHECK(!strcmp(want, now));
	free(now);

	/* delta carries the same fields */
	CHECK(LG_OK == run(LG_OP_JOB_DELTA, &g, NULL));
	CHECK(strstr(out, "\"name\":\"a\"") && strstr(out, "\"kind\":\"k\"") && !strstr(out, "\"type\":"));

	/* LGQL addresses the fields by name */
	CHECK(LG_OK == run(LG_OP_JOB_QUERY, &g, "{\"query\":\"n(name='a', ver=1)->e(kind='k')->n(name='b')\",\"limit\":10}"));
	CHECK(strstr(out, "\"kind\":\"k\""));

	/* clone, and dump followed by restore, reproduce the graph exactly */
	char id2[LG_JOB_ID_MAX + 1];
	CHECK(LG_OK == run(LG_OP_JOB_CLONE, &g, "{}"));
	t_id_of(out, id2);
	lg_args_t g2 = { .id = id2 };
	CHECK(LG_OK == run(LG_OP_JOB_GET, &g2, NULL));
	now = lg_graph_part();
	CHECK(!strcmp(want, now));
	free(now);
	CHECK(LG_OK == run(LG_OP_JOB_INFO, &g2, NULL));
	CHECK(strstr(out, "\"name\":\"ver\"") && strstr(out, "\"nullable\":true"));

	CHECK(LG_OK == run(LG_OP_JOB_DUMP, &g, NULL));
	CHECK(strstr(out, "\"keys\":{") && strstr(out, "[\"n\",\"a\",1,true]") && strstr(out, "[\"n\",\"b\",null,null]"));
	CHECK(strstr(out, "\"e\"") && strstr(out, "\"k\",2,false"));
	{
		char *doc = strdup(out);
		lg_args_t r = { .id = "66666666-6666-4666-8666-666666666666" };
		CHECK(LG_OK == run(LG_OP_JOB_RESTORE, &r, doc));
		free(doc);
		CHECK(LG_OK == run(LG_OP_JOB_GET, &r, NULL));
		now = lg_graph_part();
		if(strcmp(want, now))
			fprintf(stderr, "restore differs:\n%s\n%s\n", want, now);
		CHECK(!strcmp(want, now));
		free(now);
		/* the restored job keeps going with the same identities: re-posting matches, adds nothing */
		CHECK(LG_OK == run(LG_OP_JOB_POST, &r, "{\"nodes\":[{\"name\":\"a\",\"ver\":1.0,\"ok\":true}]}"));
		CHECK(LG_OK == run(LG_OP_JOB_INFO, &r, NULL));
		CHECK(strstr(out, "\"nodes\":2"));
	}
	free(want);

	/* a dump with the wrong number of fields in an op is refused */
	CHECK(LG_OK == run(LG_OP_JOB_DUMP, &g, NULL));
	{
		char *doc = strdup(out), *p = strstr(doc, "[\"n\",\"b\",null,null]");
		CHECK(p);
		memcpy(p, "[\"n\",\"b\",null     ]", 19);
		lg_args_t r = { .id = "77777777-7777-4777-8777-777777777777" };
		CHECK(LG_OK != run(LG_OP_JOB_RESTORE, &r, doc));
		free(doc);
	}
}

/* ---- canonical form against lg_value_equiv ---- */
static uint64_t rs = 0x9e3779b97f4a7c15ULL;
static uint64_t rnd(void){
	rs ^= rs << 13;
	rs ^= rs >> 7;
	rs ^= rs << 17;
	return rs;
}

/* spell 0.ds * 10^e in a random style */
static size_t spell(uint8_t *out, int neg, const char *ds, int nd, long e){
	size_t o = 0;
	out[o++] = JSB_NUM;
	if(neg)
		out[o++] = '-';
	int style = (int)(rnd() % 4), extra0 = (int)(rnd() % 4);
	if(e > 60 || e < -60)
		style = 1;
	if(e >= nd && style != 1){
		memcpy(out + o, ds, (size_t)nd);
		o += (size_t)nd;
		for(long i = 0; i < e - nd; i++)
			out[o++] = '0';
		if(style == 3 && extra0){
			out[o++] = '.';
			for(int i = 0; i < extra0; i++)
				out[o++] = '0';
		}
	}else if(e <= 0 && style != 1){
		out[o++] = '0';
		out[o++] = '.';
		for(long i = 0; i < -e; i++)
			out[o++] = '0';
		memcpy(out + o, ds, (size_t)nd);
		o += (size_t)nd;
		for(int i = 0; i < extra0; i++)
			out[o++] = '0';
	}else if(e > 0 && e < nd && style != 1){
		memcpy(out + o, ds, (size_t)e);
		o += (size_t)e;
		out[o++] = '.';
		memcpy(out + o, ds + e, (size_t)(nd - e));
		o += (size_t)(nd - e);
		for(int i = 0; i < extra0; i++)
			out[o++] = '0';
	}else{
		out[o++] = (uint8_t)ds[0];
		if(nd > 1 || extra0){
			out[o++] = '.';
			memcpy(out + o, ds + 1, (size_t)(nd - 1));
			o += (size_t)(nd - 1);
			for(int i = 0; i < extra0; i++)
				out[o++] = '0';
		}
		long x = e - 1;
		out[o++] = (rnd() & 1) ? 'e' : 'E';
		if(x < 0){
			out[o++] = '-';
			x = -x;
		}else if(rnd() & 1)
			out[o++] = '+';
		o += (size_t)snprintf((char *)out + o, 24, "%ld", x); /* a long is at most 20 characters */
	}
	out[o++] = JSB_DOC_END;
	return o;
}

static int same_canon(const uint8_t *a, size_t al, const uint8_t *b, size_t bl){
	uint8_t ca[256], cb[256];
	size_t x = lg_value_canon_number(a, al, ca), y = lg_value_canon_number(b, bl, cb);
	CHECK(x && y);
	return x == y && !memcmp(ca, cb, x);
}

static void test_canon(void){
	for(long it = 0; it < 300000; it++){
		char ds[40], ds2[40];
		int nd = 1 + (int)(rnd() % 30);
		ds[0] = (char)('1' + rnd() % 9);
		for(int i = 1; i < nd; i++)
			ds[i] = (char)('0' + rnd() % 10);
		if(rnd() % 4 == 0)
			for(int i = nd / 2 > 0 ? nd / 2 : 1; i < nd; i++)
				ds[i] = '0';
		long e = (long)(rnd() % 80) - 40;
		if(rnd() % 50 == 0)
			e = (long)(rnd() % 2000000) - 1000000;
		int neg = (int)(rnd() & 1);
		uint8_t a[200], b[200], c[200];
		int nd2 = nd;
		while(nd2 > 1 && ds[nd2 - 1] == '0')
			nd2--;
		size_t al = spell(a, neg, ds, nd, e), bl = spell(b, neg, ds, nd2, e);
		CHECK(same_canon(a, al, b, bl) && lg_value_equiv(a, al, b, bl));
		memcpy(ds2, ds, (size_t)nd);
		long e2 = e;
		int neg2 = neg, pos = (int)(rnd() % (uint64_t)nd);
		switch(rnd() % 3){
		case 0:
			ds2[pos] = (char)('0' + (ds2[pos] - '0' + 1 + rnd() % 9) % 10);
			if(pos == 0 && ds2[0] == '0')
				ds2[0] = '1';
			break;
		case 1: e2 = e + 1; break;
		default: neg2 = !neg;
		}
		size_t cl = spell(c, neg2, ds2, nd, e2);
		int ceq = same_canon(a, al, c, cl), eq = lg_value_equiv(a, al, c, cl);
		if(ceq != eq){
			fprintf(stderr, "canon/equiv disagree: %.*s vs %.*s canon=%d equiv=%d\n", (int)al - 2, a + 1, (int)cl - 2, c + 1, ceq, eq);
			exit(1);
		}
	}
	/* zero in every spelling */
	static const char *const z[] = { "0", "-0", "0.0", "0e5", "-0.000E-3", "0.00" };
	uint8_t z0[32], zi[32];
	size_t n0 = (size_t)snprintf((char *)z0, sizeof z0, "%c%s%c", JSB_NUM, z[0], JSB_DOC_END);
	for(size_t i = 1; i < 6; i++){
		size_t n = (size_t)snprintf((char *)zi, sizeof zi, "%c%s%c", JSB_NUM, z[i], JSB_DOC_END);
		CHECK(same_canon(z0, n0, zi, n));
	}
	/* beyond double precision: 25 digits apart by one in the last */
	uint8_t x[64], y[64];
	size_t xn = (size_t)snprintf((char *)x, sizeof x, "%c1234567890123456789012345%c", JSB_NUM, JSB_DOC_END);
	size_t yn = (size_t)snprintf((char *)y, sizeof y, "%c1234567890123456789012346%c", JSB_NUM, JSB_DOC_END);
	CHECK(!same_canon(x, xn, y, yn));
	/* not a number, or an exponent of more than 18 digits */
	uint8_t o[300];
	uint8_t bad[] = { JSB_NUM, '1', 'x', JSB_DOC_END };
	CHECK(0 == lg_value_canon_number(bad, sizeof bad, o));
	uint8_t huge[] = { JSB_NUM, '1', 'e', '1', '2', '3', '4', '5', '6', '7', '8', '9', '0', '1', '2', '3', '4', '5', '6', '7', '8', '9', '0', JSB_DOC_END };
	CHECK(0 == lg_value_canon_number(huge, sizeof huge, o));
	/* the exponent limit applies to a zero mantissa too */
	uint8_t zhuge[sizeof huge];
	memcpy(zhuge, huge, sizeof huge);
	zhuge[1] = '0';
	CHECK(0 == lg_value_canon_number(zhuge, sizeof zhuge, o));
}

int main(void){
	t_tmpdir(dir);
	lg = lg_new();
	CHECK(!lg_set_dir(lg, dir));
	test_graph();
	test_requests();
	test_canon();
	printf("identity: ok\n");
	t_rmtree(dir);
	return 0;
}
