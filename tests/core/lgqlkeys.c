/* LGQL under custom key schemas: key fields addressed by their own names, separate node and edge schemas, typed
 * comparison (string, number, boolean, null), exact numeric equality, parse-time cannot-match, prefix seeding over
 * leading fields (with cross products) against scans on non-leading ones, and $neighbors. */
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "lg_error.h"
#include "req.h"
#include "value.h"
#include "check.h"
#include "tmphelp.h"
#include "jsonhelp.h"


static lg_t *lg;
static char dir[] = "/tmp/lg-lgqlkeys-XXXXXX";

/* ---- requests ---- */
static char out[1 << 16];

static lg_err_t run(lg_op_t op, const lg_args_t *a, const char *json){
	return t_call(lg, op, a, json, out, sizeof out);
}

/* the chains of a query, as sorted ';' separated lists of the key fields' "name" values joined by '|' */
static const char *chains(const lg_args_t *g, const char *query){
	static char res[8192];
	char body[1024];
	snprintf(body, sizeof body, "{\"query\":\"%s\",\"limit\":1000}", query);
	lg_err_t st = run(LG_OP_JOB_QUERY, g, body);
	if(st != LG_OK){
		snprintf(res, sizeof res, "ERR %s", lg_err_name(st));
		return res;
	}
	return out;
}

#define EXPECT_N(g, q, n) do{ const char *o_ = chains(g, q); size_t c_ = t_chains(o_); \
	if(strncmp(o_, "ERR", 3) && c_ != (n)){ fprintf(stderr, "%s:%d: [%s] got %zu chains want %d: %s\n", __FILE__, __LINE__, q, c_, (int)(n), o_); exit(1); } \
	if(!strncmp(o_, "ERR", 3)){ fprintf(stderr, "%s:%d: [%s] failed: %s\n", __FILE__, __LINE__, q, o_); exit(1); } }while(0)

int main(void){
	t_tmpdir(dir);
	lg = lg_new();
	CHECK(!lg_set_dir(lg, dir));
	lg_args_t a = { 0 };
	char id[LG_JOB_ID_MAX + 1];
	CHECK(LG_OK == run(LG_OP_JOB_CREATE, &a,
	    "{\"keys\":{\"nodes\":[{\"name\":\"name\",\"type\":\"string\"},{\"name\":\"ver\",\"type\":\"number\",\"nullable\":true},"
	    "{\"name\":\"ok\",\"type\":\"boolean\",\"nullable\":true}],"
	    "\"edges\":[{\"name\":\"kind\",\"type\":\"string\"},{\"name\":\"w\",\"type\":\"number\",\"nullable\":true}]},"
	    "\"nodes\":[{\"name\":\"a\",\"ver\":1,\"ok\":true,\"color\":\"red\"},{\"name\":\"a\",\"ver\":2,\"ok\":false},"
	    "{\"name\":\"a\",\"ver\":1.5,\"ok\":true},{\"name\":\"b\",\"ver\":1,\"ok\":true},{\"name\":\"b\"},{\"name\":\"c\",\"ver\":3,\"ok\":false}],"
	    "\"edges\":[{\"$src\":{\"name\":\"a\",\"ver\":1,\"ok\":true},\"$tgt\":{\"name\":\"b\"},\"kind\":\"k\",\"w\":2},"
	    "{\"$src\":{\"name\":\"a\",\"ver\":2,\"ok\":false},\"$tgt\":{\"name\":\"b\"},\"kind\":\"k\"},"
	    "{\"$src\":{\"name\":\"b\"},\"$tgt\":{\"name\":\"c\",\"ver\":3,\"ok\":false},\"kind\":\"m\",\"w\":2.5}]}"));
	t_id_of(out, id);
	lg_args_t g = { .id = id };

	/* nodes: 6, edges: 3.  Key fields by name, leading prefixes and full identities */
	EXPECT_N(&g, "n()", 6);
	EXPECT_N(&g, "n(name='a')", 3);
	EXPECT_N(&g, "n(name=['a','c'])", 4);
	EXPECT_N(&g, "n(name='a', ver=1)", 1);
	EXPECT_N(&g, "n(name='a', ver=[1,2], ok=[true,false])", 2);
	EXPECT_N(&g, "n(name='a', ver=1, ok=true)", 1);
	EXPECT_N(&g, "n(name=['a','b'], ver=[1,3,null], ok=[true,null])", 3);
	/* numbers compare exactly, whatever the spelling */
	EXPECT_N(&g, "n(name='a', ver=1.0)", 1);
	EXPECT_N(&g, "n(name='a', ver=1e0)", 1);
	EXPECT_N(&g, "n(name='a', ver=10e-1)", 1);
	EXPECT_N(&g, "n(name='a', ver=1.5)", 1);
	EXPECT_N(&g, "n(ver>1, ver<3)", 2);
	EXPECT_N(&g, "n(ver>=1)", 5);
	EXPECT_N(&g, "n(ver!=1)", 4);
	/* non-leading fields by scan, and null */
	EXPECT_N(&g, "n(ver=1)", 2);
	EXPECT_N(&g, "n(ok=true)", 3);
	EXPECT_N(&g, "n(ok=false)", 2);
	EXPECT_N(&g, "n(ver=null)", 1);
	EXPECT_N(&g, "n(ok=null)", 1);
	EXPECT_N(&g, "n(ver!=null)", 5);
	EXPECT_N(&g, "n(name='b', ver=null)", 1);
	EXPECT_N(&g, "n(ver:number)", 5);
	EXPECT_N(&g, "n(ok:boolean)", 5);
	EXPECT_N(&g, "n(name~/^[ab]$/, ok=true)", 3);
	/* a field with a name of its own; properties still resolve by their names */
	EXPECT_N(&g, "n(color='red')", 1);
	EXPECT_N(&g, "n(name='a', color='red')", 1);
	/* the default schema's names mean properties here: nothing has them */
	EXPECT_N(&g, "n(type='a')", 0);
	EXPECT_N(&g, "n(value='a')", 0);
	/* type-impossible comparisons never match, and compile */
	EXPECT_N(&g, "n(name=1)", 0);
	EXPECT_N(&g, "n(name=true)", 0);
	EXPECT_N(&g, "n(name=null)", 0);
	EXPECT_N(&g, "n(ver='1')", 0);
	EXPECT_N(&g, "n(ver=true)", 0);
	EXPECT_N(&g, "n(ok=1)", 0);
	EXPECT_N(&g, "n(ok='true')", 0);
	EXPECT_N(&g, "n(ver~/1/)", 0);
	EXPECT_N(&g, "n(name:number)", 0);
	EXPECT_N(&g, "n(name>5)", 0);
	EXPECT_N(&g, "n(name.sub=1)", 0);
	EXPECT_N(&g, "n(name=[1,2,'a'])", 3);
	/* nodes and edges have their own schemas: the same name can be different fields, and a field of one is not the other's */
	EXPECT_N(&g, "e()", 3);
	EXPECT_N(&g, "e(kind='k')", 2);
	EXPECT_N(&g, "e(kind='k', w=2)", 1);
	EXPECT_N(&g, "e(kind='k', w=null)", 1);
	EXPECT_N(&g, "e(w=2.50)", 1);
	EXPECT_N(&g, "e(w>=2)", 2);
	EXPECT_N(&g, "e(name='a')", 0);
	EXPECT_N(&g, "n(kind='k')", 0);
	EXPECT_N(&g, "n(name='a')->e(kind='k')->n(name='b')", 2);
	EXPECT_N(&g, "n(name='a', ok=true)->e(w=2)->n(name='b')", 1);
	EXPECT_N(&g, "N(name='b', ver=null)->e(kind='m')->N(name='c')", 1);
	/* filter and the same checks in a filter */
	{
		lg_err_t st = run(LG_OP_JOB_QUERY, &g, "{\"query\":\"n()->e()->n()\",\"filter\":\"1(name='a'), 3(name='b')\"}");
		CHECK(st == LG_OK && strstr(out, "[{"));
	}
	/* the virtual fields that remain */
	EXPECT_N(&g, "n($edge_count=3)", 1);
	EXPECT_N(&g, "n($ID>0)", 6);
	/* $neighbors.<field>.<value> counts neighbors by one of the node's key fields */
	EXPECT_N(&g, "n(name='b', ver=null)", 1);
	EXPECT_N(&g, "n($neighbors.name.a=2)", 1);
	EXPECT_N(&g, "n($neighbors.name.b=1, name='a')", 2);
	EXPECT_N(&g, "n($neighbors.ok.true=1)", 1);
	EXPECT_N(&g, "n($neighbors.ver.'2'=1)", 1);
	EXPECT_N(&g, "n($neighbors.nosuch.x=1)", 0);
	EXPECT_N(&g, "n($neighbors.name.zzz>0)", 0);
	/* a hub with many neighbors, nearly all of them distinct values: counted in one pass, not by insertion into a sorted list */
	{
		enum { LEAVES = 20000 };
		size_t cap = 160 + LEAVES * 200, n = 0;
		char *body = malloc(cap), hub[LG_JOB_ID_MAX + 1];
		CHECK(body);
		n += (size_t)snprintf(body + n, cap - n, "{\"nodes\":[{\"type\":\"hub\",\"value\":\"h\"}");
		for(int i = 0; i < LEAVES; i++)
			n += (size_t)snprintf(body + n, cap - n, ",{\"type\":\"t%d\",\"value\":\"%d\"}", i % 2, i);
		n += (size_t)snprintf(body + n, cap - n, "],\"edges\":[");
		for(int i = 0; i < LEAVES; i++)
			n += (size_t)snprintf(body + n, cap - n, "%s{\"type\":\"e\",\"$src\":{\"type\":\"hub\",\"value\":\"h\"},\"$tgt\":{\"type\":\"t%d\",\"value\":\"%d\"}}",
			                      i ? "," : "", i % 2, i);
		snprintf(body + n, cap - n, "]}");
		CHECK(LG_OK == run(LG_OP_JOB_CREATE, &a, body));
		free(body);
		t_id_of(out, hub);
		lg_args_t h = { .id = hub };
		EXPECT_N(&h, "n(type='hub', $neighbors.type.t0=10000, $neighbors.type.t1=10000)", 1);
		EXPECT_N(&h, "n(type='hub', $neighbors.value.'12345'=1)", 1);
		EXPECT_N(&h, "n(type='hub', $neighbors.value.'12345'=2)", 0);
		EXPECT_N(&h, "n(type='hub', $neighbors.value.'20000'>0)", 0);
	}
	/* the old virtual fields are gone: a parse error, no alias */
	{
		static const char *const gone[] = { "n($type='a')", "n($value='a')", "n($typeID=1)", "n($valueID=1)", "n($neighbor_types.a=1)" };
		for(size_t i = 0; i < sizeof gone / sizeof *gone; i++){
			char body[128];
			snprintf(body, sizeof body, "{\"query\":\"%s\"}", gone[i]);
			CHECK(LG_E_PARSE == run(LG_OP_JOB_QUERY, &g, body) || (fprintf(stderr, "[%s] still parses\n", gone[i]), 0));
		}
	}

	/* a key-field test chained to an edge test */
	EXPECT_N(&g, "n(name='a')->e(w=2)", 1);

	CHECK(LG_OK == run(LG_OP_JOB_DELETE, &g, NULL));

	/* a second job with only a number leading, and a boolean-only edge schema */
	CHECK(LG_OK == run(LG_OP_JOB_CREATE, &a,
	    "{\"keys\":{\"nodes\":[{\"name\":\"id\",\"type\":\"number\"},{\"name\":\"tag\",\"type\":\"string\",\"nullable\":true}],"
	    "\"edges\":[{\"name\":\"on\",\"type\":\"boolean\"}]},"
	    "\"nodes\":[{\"id\":1,\"tag\":\"x\"},{\"id\":1.0,\"tag\":\"y\"},{\"id\":2},{\"id\":1e2,\"tag\":\"x\"},{\"id\":0.1},{\"id\":-3}],"
	    "\"edges\":[{\"$src\":{\"id\":1,\"tag\":\"x\"},\"$tgt\":{\"id\":2},\"on\":true},{\"$src\":{\"id\":2},\"$tgt\":{\"id\":100,\"tag\":\"x\"},\"on\":false}]}"));
	t_id_of(out, id);
	EXPECT_N(&g, "n()", 6);
	EXPECT_N(&g, "n(id=1)", 2);
	EXPECT_N(&g, "n(id=[1,2,100])", 4);
	EXPECT_N(&g, "n(id=100.0)", 1);
	EXPECT_N(&g, "n(id=1e2, tag='x')", 1);
	EXPECT_N(&g, "n(id=0.10)", 1);
	EXPECT_N(&g, "n(id=-3)", 1);
	EXPECT_N(&g, "n(id=[1,1.0,1e0])", 2);
	EXPECT_N(&g, "n(id<1)", 2);
	EXPECT_N(&g, "n(tag='x')", 2);
	EXPECT_N(&g, "n(tag=null)", 3);
	EXPECT_N(&g, "n(id=1, tag=null)", 0);
	EXPECT_N(&g, "n(tag=['x',null], id=[2,100])", 2);
	EXPECT_N(&g, "e(on=true)", 1);
	EXPECT_N(&g, "e(on=false)", 1);
	EXPECT_N(&g, "e(on=null)", 0);
	EXPECT_N(&g, "e(on=1)", 0);
	EXPECT_N(&g, "e(on:boolean)", 2);
	EXPECT_N(&g, "n(id=1)->e(on=true)->n(id=2)", 1);
	EXPECT_N(&g, "n(id='1')", 0);
	CHECK(LG_OK == run(LG_OP_JOB_DELETE, &g, NULL));

	printf("lgqlkeys: ok\n");
	t_rmtree(dir);
	return 0;
}
