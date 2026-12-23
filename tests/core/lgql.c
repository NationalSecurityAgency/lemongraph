/* LGQL: parser tables, matcher on a small graph, limits, malformed-input fuzz. */
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#include "graph_int.h"
#include "jsb.h"
#include "idhelp.h"
#include "lg.h"
#include "db.h"
#include "graph_sys.h"
#include "valcmp.h"
#include "lg_error.h"
#include "ingest.h"
#include "lgql_int.h"
#include "value.h"

#include "opnhelp.h"
#include "check.h"
#include "tmphelp.h"

static lg_err_t cc(const char *q, const char *f, lg_ql_t **out){ return lg_ql_compile(NULL, q, f, NULL, NULL, out); }

/* ok: a query that compiles; bad: fails with a PARSE error at byte offset off */
static void ok(const char *q){
	lg_ql_t *x;
	lg_t *lg = lg_new();
	lg_err_t r = lg_ql_compile(lg, q, NULL, NULL, NULL, &x);
	if(r){
		uint64_t pos = 0;
		const char *m = NULL;
		lg_last_error(lg, &m);
		lg_last_error_offset(lg, &pos);
		fprintf(stderr, "[%s] rejected: %s at %llu\n", q, m, (unsigned long long)pos);
		exit(1);
	}
	lg_ql_free(x);
	lg_free(lg);
}

static void bad(const char *q, const char *f, uint64_t off){
	lg_ql_t *x = NULL;
	lg_t *lg = lg_new();
	lg_err_t r = lg_ql_compile(lg, q, f, NULL, NULL, &x);
	uint64_t pos = 0;
	if(LG_E_PARSE != r){
		fprintf(stderr, "[%s] expected a PARSE error, got %d\n", q, r);
		exit(1);
	}
	const char *m = NULL;
	lg_last_error(lg, &m);
	if(!lg_last_error_offset(lg, &pos) || pos != off){
		fprintf(stderr, "[%s] offset %llu want %llu (%s)\n", q, (unsigned long long)pos, (unsigned long long)off, m);
		exit(1);
	}
	lg_free(lg);
}

static void test_parser(void){
	static const char *const good[] = {
		"n()", "N()", "e()", "n(type='foo')", "n(a.b.c=1, \"x y\"!=[1,2,'z'])", "n(a<5, b>=.5, c<=-1.5e3, d>'s')",
		"n(a:string, b!:[number,array], c=*, d!=null, e=true, f=[false,None])",
		"n()->n()", "n()<-n()", "n()-n()", "n()->e()->n()<-e()-n()", "e()->e()", "@n()->n()", "n:a,b()->n:c()",
		"n:a()->n:B(), a(x=1), B(y=2), 2(y=2)", "n() , 1(x)", "n()->n(),1(x),2(y)", "n($ID=5)", "e($srcID=1, $tgtID>2)",
		"n($neighbors.type.foo>1, $edgeIDs)", "n(a=[])", "n(  a  =  1  )", "n(a=1,)", "n('a\\'b'=\"c\\\"d\")",
		"n(a=5., b=-.5, c=1e5, d=0, e=0.5, f=-0)",
		"n(a~/x/)", "n(a!~/x/)", "n(a ~ /x/i)", "n(a~//)", "n(a~[])", "n(a!~[])", "n(a~[/x/, /y/m,/z/s ])",
		"n(a~/a\\/b/, b~/[(]/x, c!~/^\\d{2,3}$/)", "n(a~/(?:a|b)*?c+/imsx)", "n(a~/a/,b)", "n(value~/^x/)",
		"n(?a)", "n(!a)", "n(?a=1)", "n(!a=1)", "n(?a=[1,'x'])", "n(!a!=[1,2])", "n(?a<5)", "n(!a>='s')", "n(?a:[string,number])",
		"n(!a!:string)", "n(?a~/x/)", "n(!a!~[/x/,/y/])", "n(?a=*)", "n(?a.b.c=1)", "n(?'a b'=1)", "n(?a, !b, c=1)",
		"n(?a=true, !a=null)", "e(?a=1)->n(!b)", "n(a=*)", "n(a = *, ?b)",
		"n(@a<=[1,2])", "n(@a<[1])", "n(@a>=1)", "n(@a>['x',1,'x'])", "n(@a <= [ 3 , 1 ], @b >= null)", "n(@a<=[true])",
		"n(@a=[])", "n(@a!=[])", "n(@a<[])", "n(@a<=[])", "n(@a>=[])", "n(@a>[])", "n(!a.b)", "n(!'a b', !$depth)", "e(!a)->n(!a)",
	};
	for(size_t i = 0; i < sizeof good / sizeof *good; i++)
		ok(good[i]);
	bad("", NULL, 0);
	bad("x()", NULL, 0);
	bad("n(", NULL, 2);
	bad("n(a=)", NULL, 4);
	bad("n(a=1", NULL, 5);
	bad("n(a=1 b=2)", NULL, 6);
	bad("n(a~'x')", NULL, 4);
	bad("n(a!~'x')", NULL, 5);
	bad("n(a~)", NULL, 4);
	bad("n(a~1)", NULL, 4);
	bad("n(a~/x)", NULL, 4);
	bad("n(a~/(/)", NULL, 5);
	bad("n(a~/a)/)", NULL, 6);
	bad("n(a~/(?=a)/)", NULL, 5);
	bad("n(a~/(a)\\1/)", NULL, 8);
	bad("n(a~/a/z)", NULL, 7);
	bad("n(a~[/a/ /b/])", NULL, 9);
	bad("n(a~[/a/,[/b/]])", NULL, 9);
	bad("n(a~[/a/", NULL, 8);
	bad("n(a!~/*/)", NULL, 6);
	bad("n(a=017)", NULL, 4);
	bad("n(a=0x1f)", NULL, 4);
	bad("n(a=1.2.3)", NULL, 4);
	bad("n(a=1e)", NULL, 4);
	bad("n(a='x)", NULL, 4);
	bad("n(a='\\n')", NULL, 5);
	bad("n(a=foo)", NULL, 4);
	bad("n(a:foo)", NULL, 4);
	bad("n(a<[1])", NULL, 4);
	bad("n(a<true)", NULL, 4);
	bad("n(a=[[1]])", NULL, 5);
	bad("n($bogus)", NULL, 2);
	bad("n($roles)", NULL, 2);
	bad("n($config=1)", NULL, 2);
	bad("n($edge_count)->e($edge_count)->n()", NULL, 18);
	bad("n($srcID=1)", NULL, 2);
	bad("n()->", NULL, 5);
	bad("n()=n()", NULL, 3);
	bad("n() n()", NULL, 4);
	bad("n:1()", NULL, 2);
	bad("n:A()", NULL, 5);
	bad("n(), 3(x)", NULL, 5);
	bad("n(), Foo(x)", NULL, 5);
	bad("n(a.=1)", NULL, 4);
	bad("n('a\xff'=1)", NULL, 4);
	bad("n(a=1)", "1(b='\xc3')", 12);

	/* set markers: & and * are not markers; bare @ and some operators are errors */
	bad("n(*a)", NULL, 2);
	bad("n(@a)", NULL, 4);
	bad("n(a=1, *b)", NULL, 7);
	bad("n(&a=1)", NULL, 2);
	bad("n(*)", NULL, 2);
	bad("n(a=*, *)", NULL, 7);
	bad("n(a=1)", "1(*b)", 9);
	bad("n(*a=['x','y'])", NULL, 2);
	bad("n(*a~[/x/,/y/])", NULL, 2);
	bad("n(*type=1)", NULL, 2);
	bad("n(@a=*)", NULL, 4);
	bad("n(@a~'x')", NULL, 4);
	bad("n(@a!~'x')", NULL, 4);
	bad("n(@a:s)", NULL, 4);
	bad("n(@a!:s)", NULL, 4);
	bad("n(@a>)", NULL, 5);
	bad("n(@a<[[1]])", NULL, 6);
	bad("n(?a>[1])", NULL, 5);
	bad("n(@$ID=1)", NULL, 2);
	/* "!key" alone is absence, and needs a property */
	bad("n(!type)", NULL, 2);
	bad("e(x, !value)", NULL, 5);
	bad("n(!$ID)", NULL, 2);
	bad("n(!$neighbors.type.a)", NULL, 2);
	/* an empty list under a marker, whatever the operator */
	bad("n(?a=[])", NULL, 5);
	bad("n(!a=[])", NULL, 5);
	bad("n(?a!=[])", NULL, 6);
	bad("n(!a!=[])", NULL, 6);
	bad("n(?a:[])", NULL, 5);
	bad("n(!a!:[])", NULL, 6);
	bad("n(?a~[])", NULL, 5);
	bad("n(!a!~[])", NULL, 6);
	/* the marker is part of the key token */
	bad("n(? a=1)", NULL, 3);
	bad("n(?)", NULL, 3);
	bad("n(!)", NULL, 3);
	bad("n(?, a=1)", NULL, 3);
	bad("n(??a)", NULL, 3);
	bad("n(?!a)", NULL, 3);
	/* a marker needs a property: not a key field (default schema: type, value) or a $ field */
	bad("n(?type)", NULL, 2);
	bad("n(!value=1)", NULL, 2);
	bad("n(?$ID)", NULL, 2);
	bad("n(!$neighbors.type.host)", NULL, 2);
	bad("e(?$srcID=1)", NULL, 2);
	bad("n(a=1)", "1(?type='x')", 9);
}

typedef struct { char out[4096]; size_t n; lg_graph_txn_t txn; const lg_ql_t *q; } coll_t;

/* one match rendered as value/type texts joined with '|' */
static void collect(coll_t *c, const uint64_t *ids, size_t len){
	char line[256] = "";
	for(size_t i = 0; i < len; i++){
		lg_strid_t s;
		if(lg_ql_is_edge(c->q, i)){
			lg_edge_t *e = lg_graph_edge(c->txn, ids[i]);
			CHECK(e);
			s = e->key[0];
			lg_mem_free(e);
		}else{
			lg_node_t *n = lg_graph_node(c->txn, ids[i]);
			CHECK(n);
			s = n->key[1];
			lg_mem_free(n);
		}
		size_t l;
		char *t = lg_graph_string(c->txn, s, &l);
		CHECK(t && l >= 2);
		size_t u = strlen(line);
		snprintf(line + u, sizeof line - u, "%s%.*s", i ? "|" : "", (int)(l - 2), t + 1);
	}
	c->n += snprintf(c->out + c->n, sizeof c->out - c->n, "%s;", line);
}

/* collect every match from an iterator and close it; returns the error code, 0 when it ran dry */
static lg_err_t drain(coll_t *c, lg_ql_iter_t *it){
	uint64_t ids[LG_QL_MAX_ELEMS];
	int r;
	while((r = lg_ql_next(it, ids)) > 0)
		collect(c, ids, lg_ql_len(c->q));
	lg_err_t err = r < 0 ? lg_ql_iter_error(it) : LG_OK;
	lg_ql_close(it);
	return err;
}

static lg_err_t run_all(coll_t *c, lg_txnid_t asof, lg_ql_budget_t *bud){
	lg_ql_iter_t *it;
	lg_err_t r = lg_ql_open(c->txn, c->q, asof, bud, &it);
	return r ? r : drain(c, it);
}

static int cmpstr(const void *a, const void *b){ return strcmp(*(char *const *)a, *(char *const *)b); }

/* sorted, ';' separated matches */
static const char *run(lg_graph_txn_t txn, const char *query, const char *filter, lg_txnid_t asof){
	static char res[4096];
	lg_ql_t *q;
	const lg_ql_limits_t lim = { .max_number = 2048 };
	if(lg_ql_compile(NULL, query, filter, &lim, NULL, &q)){ fprintf(stderr, "compile failed: [%.120s]\n", query); exit(1); }
	coll_t c = { .txn = txn, .q = q };
	lg_ql_budget_t bud = { .max = 0 };
	CHECK(0 == run_all(&c, asof, &bud));
	lg_ql_free(q);
	char *items[256];
	size_t n = 0;
	for(char *p = strtok(c.out, ";"); p; p = strtok(NULL, ";"))
		items[n++] = p;
	qsort(items, n, sizeof *items, cmpstr);
	res[0] = 0;
	for(size_t i = 0; i < n; i++)
		strcat(strcat(res, items[i]), ";");
	return res;
}


/* type and value strings are stored in doc form: type byte, text, 0xff */
static lg_node_t *N(lg_graph_txn_t t, const char *type, const char *val, const char *props){
	char tb[64], vb[64];
	size_t tn = t_str_doc(tb, type), vn = t_str_doc(vb, val);
	lg_node_t *n = t_node_resolve(t, tb, tn, vb, vn);
	CHECK(n);
	for(const char *p = props; p && *p;){
		const char *eq = strchr(p, '='), *end = strchr(p, ';');
		CHECK(eq && end);
		lg_prop_t *pr = lg_graph_node_set_json(t, n, (void *)p, (size_t)(eq - p), eq + 1, (size_t)(end - eq - 1));
		CHECK(pr);
		lg_mem_free(pr);
		p = end + 1;
	}
	return n;
}

static lg_edge_t *E(lg_graph_txn_t t, lg_node_t *a, lg_node_t *b, const char *type, const char *props){
	char tb[64], vb[2];
	size_t tn = t_str_doc(tb, type), vn = t_str_doc(vb, "");
	lg_edge_t *e = t_edge_resolve(t, a, b, tb, tn, vb, vn);
	CHECK(e);
	for(const char *p = props; p && *p;){
		const char *eq = strchr(p, '='), *end = strchr(p, ';');
		lg_prop_t *pr = lg_graph_edge_set_json(t, e, (void *)p, (size_t)(eq - p), eq + 1, (size_t)(end - eq - 1));
		CHECK(pr);
		lg_mem_free(pr);
		p = end + 1;
	}
	return e;
}

static void test_matcher(const char *dir){
	char path[256];
	snprintf(path, sizeof path, "%s/g", dir);
	lg_graph_t g = t_open(NULL, path, LG_OPEN_CREATE, NULL);
	CHECK(g);
	lg_graph_txn_t t = t_begin(g, NULL, 0);
	CHECK(t);
	lg_node_t *a = N(t, "foo", "a", "n=1;color=\"red\";o={\"k\":{\"z\":5}};tags=[1,2];");
	lg_node_t *b = N(t, "foo", "b", "n=2;");
	lg_node_t *c = N(t, "bar", "c", "n=\"3\";");
	lg_node_t *d = N(t, "foo", "d", "");
	lg_mem_free(E(t, a, b, "x", "w=1;"));
	lg_mem_free(E(t, b, c, "y", "w=9;"));
	lg_mem_free(E(t, c, a, "x", "w=2.0;"));
	lg_mem_free(E(t, a, a, "loop", ""));
	CHECK(0 == lg_graph_txn_commit(t));
	lg_txnid_t snap; /* the one txn so far wrote a dozen records: its id is 1, and nothing else is */
	t = t_begin(g, NULL, 0);
	snap = lg_graph_txn_next_id(t);
	CHECK(snap == 2);
	CHECK(0 == lg_graph_txn_commit(t));
	lg_mem_free(a); lg_mem_free(b); lg_mem_free(c); lg_mem_free(d);

	t = t_begin(g, NULL, 0);
	CHECK_STR(run(t, "n()", NULL, 0), "a;b;c;d;");
	CHECK_STR(run(t, "n(type='foo')", NULL, 0), "a;b;d;");
	CHECK_STR(run(t, "n(type='foo', value='b')", NULL, 0), "b;");
	CHECK_STR(run(t, "n(value=['a','c'])", NULL, 0), "a;c;");
	CHECK_STR(run(t, "n(n=1)", NULL, 0), "a;");
	CHECK_STR(run(t, "n(n=1.0)", NULL, 0), "a;");
	CHECK_STR(run(t, "n(n='3')", NULL, 0), "c;");
	CHECK_STR(run(t, "n(n=3)", NULL, 0), "");
	CHECK_STR(run(t, "n(n>=2)", NULL, 0), "b;");
	CHECK_STR(run(t, "n(n>'1')", NULL, 0), "c;");
	CHECK_STR(run(t, "n(n!=1)", NULL, 0), "b;c;");
	CHECK_STR(run(t, "n(n)", NULL, 0), "a;b;c;");
	CHECK_STR(run(t, "n(n:number)", NULL, 0), "a;b;");
	CHECK_STR(run(t, "n(n!:number)", NULL, 0), "c;");
	CHECK_STR(run(t, "n(o.k.z=5)", NULL, 0), "a;");
	CHECK_STR(run(t, "n(o.k:object, o:object)", NULL, 0), "a;");
	CHECK_STR(run(t, "n(o.q)", NULL, 0), "");
	CHECK_STR(run(t, "n(color=*)", NULL, 0), "a;");
	CHECK_STR(run(t, "n(n=[1,2], n!=2)", NULL, 0), "a;");
	CHECK_STR(run(t, "n(n=[])", NULL, 0), "");
	/* regular expressions: search semantics, strings only */
	CHECK_STR(run(t, "n(value~/^[ab]$/)", NULL, 0), "a;b;");
	CHECK_STR(run(t, "n(value~/B/)", NULL, 0), "");
	CHECK_STR(run(t, "n(value~/B/i)", NULL, 0), "b;");
	CHECK_STR(run(t, "n(type~/o+/)", NULL, 0), "a;b;d;");
	CHECK_STR(run(t, "n(type!~/o+/)", NULL, 0), "c;");
	CHECK_STR(run(t, "n(color~/^R/i)", NULL, 0), "a;");
	CHECK_STR(run(t, "n(color~/^R/)", NULL, 0), "");
	CHECK_STR(run(t, "n(color!~/^R/)", NULL, 0), "a;");
	CHECK_STR(run(t, "n(color!~/^g/)", NULL, 0), "a;");
	CHECK_STR(run(t, "n(n~/3/)", NULL, 0), "c;");
	CHECK_STR(run(t, "n(n~//)", NULL, 0), "c;");
	CHECK_STR(run(t, "n(n!~/3/)", NULL, 0), "a;b;");
	CHECK_STR(run(t, "n(o~/./)", NULL, 0), "");
	CHECK_STR(run(t, "n(o!~/./)", NULL, 0), "a;");
	CHECK_STR(run(t, "n(tags~/1/)", NULL, 0), "");
	CHECK_STR(run(t, "n($ID~/1/)", NULL, 0), "");
	/* an id test seeds the walk straight from the ids it names */
	CHECK_STR(run(t, "n($ID=1)", NULL, 0), "a;");
	CHECK_STR(run(t, "n($ID=[1,'x',999999])", NULL, 0), "a;");
	/* any spelling of the integer names the id, as the unseeded range tests do */
	CHECK_STR(run(t, "n($ID=1.0)", NULL, 0), "a;");
	CHECK_STR(run(t, "n($ID=1e0)", NULL, 0), "a;");
	CHECK_STR(run(t, "n($ID=10e-1)", NULL, 0), "a;");
	CHECK_STR(run(t, "n($ID=0.1e1)", NULL, 0), "a;");
	CHECK_STR(run(t, "n($ID=[1e0,1e3])", NULL, 0), "a;");
	CHECK_STR(run(t, "n($ID>=1e0, $ID<=1e0)", NULL, 0), "a;");
	CHECK_STR(run(t, "n($ID=1e3)", NULL, 0), "");
	CHECK_STR(run(t, "n($ID=1.5)", NULL, 0), "");
	CHECK_STR(run(t, "n($ID=-1)", NULL, 0), "");
	CHECK_STR(run(t, "n($ID=1e30)", NULL, 0), "");
	{
		char q[300] = "n($ID=1.";
		size_t n = strlen(q);
		memset(q + n, '0', 200);
		strcpy(q + n + 200, ")"); /* a spelling longer than the seed's stack buffer */
		CHECK_STR(run(t, q, NULL, 0), "a;");
	}
	CHECK_STR(run(t, "n($ID='x')", NULL, 0), "");
	CHECK_STR(run(t, "n($ID=999999)", NULL, 0), "");
	CHECK_STR(run(t, "e($ID=999999)", NULL, 0), "");
	CHECK_STR(run(t, "n($ID<=1)", NULL, 0), "a;");
	CHECK_STR(run(t, "n($ID>=1, $ID<2)", NULL, 0), "a;");
	CHECK_STR(run(t, "n($updateID>=18446744073709551615)", NULL, 0), "");
	CHECK_STR(run(t, "n($updateID>18446744073709551615)", NULL, 0), "");
	CHECK_STR(run(t, "n($updateID='x')", NULL, 0), "");
	CHECK_STR(run(t, "n($updateID=[1,'x'])", NULL, 0), "a;b;c;d;");
	CHECK_STR(run(t, "n(value~[/^a/, /^c/])", NULL, 0), "a;c;");
	CHECK_STR(run(t, "n(value!~[/^a/, /^c/])", NULL, 0), "b;d;");
	CHECK_STR(run(t, "n(value~/a/, value~/b/)", NULL, 0), "");
	CHECK_STR(run(t, "n(value~/b/, n=2)", NULL, 0), "b;");
	CHECK_STR(run(t, "n(value~[])", NULL, 0), "");
	CHECK_STR(run(t, "n(value!~[])", NULL, 0), "a;b;c;d;");
	CHECK_STR(run(t, "e(type~/^x$/)", NULL, 0), "x;x;");
	CHECK_STR(run(t, "N(value~/a/)->e(type!~/x/)->N()", NULL, 0), "a|loop|a;");
	CHECK_STR(run(t, "n()->n()", "1(value~/^[ab]$/), 2(value~/^[bc]$/)", 0), "a|x|b;b|y|c;");
	CHECK_STR(run(t, "n($edge_count=3)", NULL, 0), "a;");
	CHECK_STR(run(t, "n($edge_count=0)", NULL, 0), "d;");
	CHECK_STR(run(t, "n($inbound_count=2, $outbound_count=2)", NULL, 0), "a;");
	/* a's loop is one of its 3 edges, in and out both, and it is not its own neighbor: b and c are its two */
	CHECK_STR(run(t, "n($neighbor_count=2)", NULL, 0), "a;b;c;");
	CHECK_STR(run(t, "n(value='a', $edge_count=3, $inbound_count=2, $outbound_count=2, $neighbor_count=2)", NULL, 0), "a;");
	CHECK_STR(run(t, "n(value='a', $neighbors.type.foo=1)", NULL, 0), "a;"); /* b; a itself would make 2 */
	CHECK_STR(run(t, "n($neighbors.type.bar=1)", NULL, 0), "a;b;");
	/* the ID lists are arrays, empty for a node without edges */
	CHECK_STR(run(t, "n($edgeIDs:array, $inboundIDs:array, $outboundIDs:array, $neighborIDs:array)", NULL, 0), "a;b;c;d;");
	CHECK_STR(run(t, "n($edgeIDs!:array)", NULL, 0), "");
	CHECK_STR(run(t, "e(type='x')", NULL, 0), "x;x;");
	/* literals a key field cannot hold are dropped when the query is compiled: they equal no entity's value. A node's
	 * type and value are non-null strings, an edge's value may be null */
	CHECK_STR(run(t, "n(value=['a',1,true,null])", NULL, 0), "a;");
	CHECK_STR(run(t, "n(value!=[1,'a',null])", NULL, 0), "b;c;d;");
	CHECK_STR(run(t, "n(value!=[1])", NULL, 0), "a;b;c;d;");
	CHECK_STR(run(t, "n(type=[2,'bar'], value=[false,'c'])", NULL, 0), "c;"); /* the exact lookup on every key field */
	CHECK_STR(run(t, "e(type=[2,'x',false])", NULL, 0), "x;x;");               /* the seek on the first field */
	CHECK_STR(run(t, "N()-e(type=[2,'y'])-N()", NULL, 0), "b|y|c;c|y|b;");
	CHECK_STR(run(t, "e(value=['',null,1])", NULL, 0), "loop;x;x;y;"); /* these edges' value is '' */
	CHECK_STR(run(t, "e(value=[null,1])", NULL, 0), "");
	CHECK_STR(run(t, "e(value!=[null,1])", NULL, 0), "loop;x;x;y;");
	CHECK_STR(run(t, "e(w<5)", NULL, 0), "x;x;");
	CHECK_STR(run(t, "e(w=2)", NULL, 0), "x;");
	/* chains */
	CHECK_STR(run(t, "n()->e()->n()", NULL, 0), "a|x|b;b|y|c;c|x|a;"
	       /* lower case n is unique: no match uses a node twice */);
	CHECK_STR(run(t, "n()<-e()-n()", NULL, 0), "a|x|c;b|x|a;c|y|b;");
	CHECK_STR(run(t, "n(value='a')-e()-n()", NULL, 0), "a|x|b;a|x|c;");
	CHECK_STR(run(t, "n()->n()", NULL, 0), "a|x|b;b|y|c;c|x|a;");
	CHECK_STR(run(t, "n()->@e()->n()", NULL, 0), "a|x|b;b|y|c;c|x|a;");
	{
		lg_ql_t *h;
		CHECK(0 == cc("n()->@e()->n()", NULL, &h));
		CHECK(lg_ql_len(h) == 3 && lg_ql_nkeep(h) == 2 && lg_ql_kept(h, 0) && !lg_ql_kept(h, 1));
		lg_ql_free(h);
	}
	CHECK_STR(run(t, "n()->e()->n()->e()->n()", NULL, 0),
	       "a|x|b|y|c;b|y|c|x|a;c|x|a|x|b;");
	CHECK_STR(run(t, "N()->e()->N()", NULL, 0), "a|loop|a;a|x|b;b|y|c;c|x|a;");
	CHECK_STR(run(t, "N()->e()->N()->e()->N()", NULL, 0),
	       "a|loop|a|x|b;a|x|b|y|c;b|y|c|x|a;c|x|a|loop|a;c|x|a|x|b;");
	/* an undirected link: once one end of the edge is assigned the other is its opposite end, upper case or not (an
	 * edge does not join a node to itself unless it is a loop), whichever element the search starts from */
	CHECK_STR(run(t, "N()-e()-N()", NULL, 0), "a|loop|a;a|x|b;a|x|c;b|x|a;b|y|c;c|x|a;c|y|b;");
	CHECK_STR(run(t, "N()-E()-N()", NULL, 0), "a|loop|a;a|x|b;a|x|c;b|x|a;b|y|c;c|x|a;c|y|b;");
	CHECK_STR(run(t, "N()-e(type='y')-N()", NULL, 0), "b|y|c;c|y|b;");
	CHECK_STR(run(t, "N(value='b')-e()-N()", NULL, 0), "b|x|a;b|y|c;");
	CHECK_STR(run(t, "N()-e()-N(value='b')", NULL, 0), "a|x|b;c|y|b;");
	/* mixed: the far node must still be the end the arrow names */
	CHECK_STR(run(t, "N()-e()->N()", NULL, 0), "a|loop|a;a|x|b;b|y|c;c|x|a;");
	CHECK_STR(run(t, "N()-e(type='y')->N()", NULL, 0), "b|y|c;");
	CHECK_STR(run(t, "N()<-e(type='y')-N()", NULL, 0), "c|y|b;");
	CHECK_STR(run(t, "n()-e()-n()", NULL, 0), "a|x|b;a|x|c;b|x|a;b|y|c;c|x|a;c|y|b;");
	/* trailer and aliases */
	CHECK_STR(run(t, "n:x()->n:y()", "x(type='foo'), y(n>1)", 0), "a|x|b;");
	CHECK_STR(run(t, "n()->n()", "1(n=1), 2(n=2)", 0), "a|x|b;");
	CHECK_STR(run(t, "n:s,t()->n()", "s(n=1), t(type='foo')", 0), "a|x|b;");
	/* a required alias shared by several elements is satisfied by one trailer entry */
	CHECK_STR(run(t, "n:A()->e()->n:A()", "A(type='foo')", 0), "a|x|b;");
	/* snapshots */
	CHECK_STR(run(t, "n()", NULL, 1), "");
	CHECK_STR(run(t, "n()", NULL, snap), "a;b;c;d;");
	{
		/* a property key the job never stored ends the query before any entity is read, and in a write txn the lookup
		 * stores nothing; a stored key searches as usual */
		lg_strid_t sid;
		lg_ql_t *nq;
		lg_ql_budget_t u = { .max = 0 };
		CHECK(LG_E_NOT_FOUND == lg_graph_string_lookup(t, &sid, "nokey", 5));
		CHECK(0 == cc("n(nokey=1)->e()->n()", NULL, &nq));
		coll_t c0 = { .txn = t, .q = nq };
		CHECK(0 == run_all(&c0, 0, &u));
		CHECK(!c0.n && !u.used);
		CHECK(LG_E_NOT_FOUND == lg_graph_string_lookup(t, &sid, "nokey", 5));
		lg_ql_free(nq);
		CHECK(0 == cc("n(n=999)", NULL, &nq));
		c0 = (coll_t){ .txn = t, .q = nq };
		u = (lg_ql_budget_t){ .max = 0 };
		CHECK(0 == run_all(&c0, 0, &u));
		CHECK(!c0.n && u.used > 0);
		lg_ql_free(nq);
	}
	lg_graph_txn_abort(t);

	/* deletion and snapshot */
	t = t_begin(g, NULL, 0);
	lg_node_t *dn = t_node_lookup(t, "\xfb" "foo\xff", 5, "\xfb" "d\xff", 3, 0);
	CHECK(dn);
	lg_graph_delete(t, (lg_entry_t *)dn);
	lg_mem_free(dn);
	CHECK(0 == lg_graph_txn_commit(t));
	t = t_begin(g, NULL, DB_RDONLY);
	CHECK_STR(run(t, "n(type='foo')", NULL, 0), "a;b;");
	CHECK_STR(run(t, "n(type='foo')", NULL, snap), "a;b;d;");

	/* cannot match, budget, scan, holds */
	lg_ql_t *q;
	CHECK(0 == cc("n(a=[])->n()", NULL, &q));
	CHECK(lg_ql_cannot_match(q));
	lg_ql_free(q);
	CHECK(0 == cc("n(value~[])", NULL, &q));
	CHECK(lg_ql_cannot_match(q));
	lg_ql_free(q);
	CHECK(0 == cc("n(value!~[])", NULL, &q));
	CHECK(!lg_ql_cannot_match(q));
	lg_ql_free(q);
	CHECK(0 == cc("n(value=[1,true,null])", NULL, &q)); /* nothing the field can hold */
	CHECK(lg_ql_cannot_match(q));
	lg_ql_free(q);
	CHECK(0 == cc("n(value=[1,'a'])", NULL, &q));
	CHECK(!lg_ql_cannot_match(q));
	lg_ql_free(q);
	CHECK(0 == cc("n(value!=[1,true,null])", NULL, &q)); /* holds on every node */
	CHECK(!lg_ql_cannot_match(q));
	lg_ql_free(q);
	{
		/* regex steps are charged to the budget */
		CHECK(0 == cc("n(value~/zzzz/)", NULL, &q));
		lg_ql_budget_t u = { .max = 0 }, tiny = { .max = 8 };
		coll_t c0 = { .txn = t, .q = q };
		CHECK(0 == run_all(&c0, 0, &u));
		CHECK(u.used >= 4 + 4 * 2);
		CHECK(LG_E_LIMIT == run_all(&c0, 0, &tiny));
		lg_ql_free(q);
		CHECK(0 == cc("n(value~/(a*)*b/)", NULL, &q));
		u = (lg_ql_budget_t){ .max = 3 };
		c0.q = q;
		CHECK(LG_E_LIMIT == run_all(&c0, 0, &u));
		lg_ql_free(q);
	}
	CHECK(0 == cc("n()->e()->n()", NULL, &q));
	lg_ql_budget_t bud = { .max = 5 };
	coll_t cl = { .txn = t, .q = q };
	CHECK(LG_E_LIMIT == run_all(&cl, 0, &bud));
	{
		/* the budget names itself on the context, so a caller can tell it from the deadline */
		lg_t *bl = lg_new();
		lg_set_query_budget(bl, 5);
		lg_ql_budget_t b2;
		lg_ql_budget_init(&b2, bl);
		const char *m = NULL;
		CHECK(LG_E_LIMIT == run_all(&cl, 0, &b2));
		CHECK(LG_E_LIMIT == lg_last_error(bl, &m) && strstr(m, "budget"));
		lg_free(bl);
	}
	lg_ql_free(q);
	CHECK(0 == cc("n(type='foo')", NULL, &q));
	CHECK(lg_ql_len(q) == 1 && lg_ql_nkeep(q) == 1);
	lg_node_t *bn = t_node_lookup(t, "\xfb" "foo\xff", 5, "\xfb" "b\xff", 3, 0);
	uint64_t id = bn->id;
	lg_mem_free(bn);
	lg_node_t *dn2 = t_node_lookup(t, "\xfb" "foo\xff", 5, "\xfb" "d\xff", 3, snap); /* d, deleted by txn 2 */
	CHECK(dn2);
	uint64_t did = dn2->id;
	lg_mem_free(dn2);
	int holds = 0;
	const lg_txnid_t now = lg_graph_txn_next_id(t);
	CHECK(now == 3);
	CHECK(0 == lg_ql_holds(t, q, now, &id, &holds) && holds);
	CHECK(0 == lg_ql_holds(t, q, snap, &id, &holds) && holds);
	CHECK(0 == lg_ql_holds(t, q, 1, &id, &holds) && !holds); /* before everything */
	CHECK(0 == lg_ql_holds(t, q, 0, &id, &holds) && !holds);
	CHECK(0 == lg_ql_holds(t, q, now, &did, &holds) && !holds); /* deleted by then */
	CHECK(0 == lg_ql_holds(t, q, now + 5, &did, &holds) && !holds);
	CHECK(0 == lg_ql_holds(t, q, snap, &did, &holds) && holds); /* still there before the deleting txn */
	{
		lg_ql_t *nq;
		CHECK(0 == cc("n(nokey)", NULL, &nq)); /* a key the job never stored holds for nothing */
		CHECK(0 == lg_ql_holds(t, nq, now, &id, &holds) && !holds);
		lg_ql_free(nq);
	}
	cl = (coll_t){ .txn = t, .q = q };
	lg_ql_iter_t *sit;
	CHECK(0 == lg_ql_open_scan(t, q, 0, &id, 1, NULL, 0, NULL, &sit));
	CHECK(0 == drain(&cl, sit));
	CHECK_STR(cl.out, "b;");
	lg_ql_free(q);
	lg_graph_txn_abort(t);
	lg_graph_close(g);
}

/* property tests match by type and numeric value whatever the spelling, and by the value's age */
static void test_prop_values(const char *dir){
	char path[256], big[700], props[900];
	snprintf(path, sizeof path, "%s/gvi", dir);
	lg_graph_t g = t_open(NULL, path, LG_OPEN_CREATE, NULL);
	CHECK(g);
	lg_graph_txn_t t = t_begin(g, NULL, 0);
	CHECK(t);
	memset(big, 'q', sizeof big - 1);
	big[sizeof big - 1] = 0;
	snprintf(props, sizeof props, "v=\"%s\";", big);
	const char *vals[] = { "1", "1.0", "1e0", "-2", "3.5", "100", "\"1\"", "\"a\"", "\"b\"", "\"\"", "true", "null",
	                       "{\"k\":1}", "[1,2]", "0", "-0" };
	lg_node_t *prev = NULL;
	char name[16], pr[64];
	for(size_t i = 0; i < sizeof vals / sizeof *vals; i++){
		snprintf(name, sizeof name, "n%02zu", i);
		snprintf(pr, sizeof pr, "v=%s;", vals[i]);
		lg_node_t *n = N(t, "t", name, pr);
		if(prev){
			snprintf(pr, sizeof pr, "w=%zu;v=%s;", i, vals[i]);
			lg_mem_free(E(t, prev, n, "e", pr));
			lg_mem_free(prev);
		}
		prev = n;
	}
	lg_mem_free(prev);
	lg_mem_free(N(t, "t", "big", props));
	lg_mem_free(N(t, "u", "other", "v=1;"));
	CHECK(0 == lg_graph_txn_commit(t));
	t = t_begin(g, NULL, 0);
	lg_txnid_t snap = lg_graph_txn_next_id(t); /* the first txn holds all of the above: far more records than its id */
	CHECK(snap == 2 && lg_graph_log_next_id(t) > 40);
	CHECK(0 == lg_graph_txn_commit(t));

	t = t_begin(g, NULL, 0);
	CHECK_STR(run(t, "n(v=1)", NULL, 0), "n00;n01;n02;other;");
	CHECK_STR(run(t, "n(v=1.0)", NULL, 0), "n00;n01;n02;other;");
	CHECK_STR(run(t, "n(v='1')", NULL, 0), "n06;");
	CHECK_STR(run(t, "n(type='t', v=1)", NULL, 0), "n00;n01;n02;");
	CHECK_STR(run(t, "n(v=[1,'a'])", NULL, 0), "n00;n01;n02;n07;other;");
	CHECK_STR(run(t, "n(v=0)", NULL, 0), "n14;n15;");
	CHECK_STR(run(t, "n(v>1)", NULL, 0), "n04;n05;");
	CHECK_STR(run(t, "n(v>=1)", NULL, 0), "n00;n01;n02;n04;n05;other;");
	CHECK_STR(run(t, "n(v<1)", NULL, 0), "n03;n14;n15;");
	CHECK_STR(run(t, "n(v<='a')", NULL, 0), "n06;n07;n09;");
	CHECK_STR(run(t, "n(v>'a')", NULL, 0), "big;n08;");
	CHECK_STR(run(t, "n(v=true)", NULL, 0), "n10;");
	CHECK_STR(run(t, "n(v=null)", NULL, 0), "n11;");
	CHECK_STR(run(t, "n(v='')", NULL, 0), "n09;");
	snprintf(props, sizeof props, "n(v='%s')", big);
	CHECK_STR(run(t, props, NULL, 0), "big;");
	CHECK_STR(run(t, "n(v=1)->e()->n()", NULL, 0), "n00|e|n01;n01|e|n02;n02|e|n03;");
	CHECK_STR(run(t, "n()->e(w=2)->n()", NULL, 0), "n01|e|n02;");
	CHECK_STR(run(t, "n()->e(v=1)->n(v=1)", NULL, 0), "n00|e|n01;n01|e|n02;");
	CHECK_STR(run(t, "n(v=1)->e(w>1)->n(v>=1)", NULL, 0), "n01|e|n02;");
	CHECK_STR(run(t, "n(v=3.5)<-e(v=3.5)-n()", NULL, 0), "n04|e|n03;");

	/* later changes: an overwritten value, an unset one, a deleted node, and the snapshot before all of them */
	lg_graph_txn_abort(t);
	t = t_begin(g, NULL, 0);
	{
		char tb[8], vb[8];
		size_t tn = t_str_doc(tb, "t"), vn = t_str_doc(vb, "n00");
		lg_node_t *n = t_node_lookup(t, tb, tn, vb, vn, 0);
		CHECK(n);
		lg_mem_free(lg_graph_node_set_json(t, n, "v", 1, "\"moved\"", 7));
		vn = t_str_doc(vb, "n04");
		lg_node_t *m = t_node_lookup(t, tb, tn, vb, vn, 0);
		CHECK(m);
		lg_graph_delete(t, (lg_entry_t *)m);
		lg_mem_free(n);
		lg_mem_free(m);
	}
	CHECK(0 == lg_graph_txn_commit(t));
	t = t_begin(g, NULL, 0);
	CHECK_STR(run(t, "n(v=1)", NULL, 0), "n01;n02;other;");
	CHECK_STR(run(t, "n(v='moved')", NULL, 0), "n00;");
	CHECK_STR(run(t, "n(v=3.5)", NULL, 0), "");
	CHECK_STR(run(t, "n()->e(v=3.5)->n()", NULL, 0), "");
	CHECK_STR(run(t, "n(v>=1)", NULL, 0), "n01;n02;n05;other;");
	CHECK_STR(run(t, "n(v=1)", NULL, snap), "n00;n01;n02;other;");
	CHECK_STR(run(t, "n(v=3.5)", NULL, snap), "n04;");
	CHECK_STR(run(t, "n()->e(v=3.5)->n()", NULL, snap), "n03|e|n04;");
	CHECK_STR(run(t, "n(v>'a')", NULL, snap), "big;n08;");
	CHECK_STR(run(t, "n(v>'a')", NULL, 0), "big;n00;n08;");
	lg_graph_txn_abort(t);
	lg_graph_close(g);
}

/* a member inside an object compares like a top-level value, whatever follows it in the document */
static void test_nested(const char *dir){
	char path[256];
	snprintf(path, sizeof path, "%s/gnest", dir);
	lg_graph_t g = t_open(NULL, path, LG_OPEN_CREATE, NULL);
	CHECK(g);
	lg_graph_txn_t t = t_begin(g, NULL, 0);
	CHECK(t);
	lg_mem_free(N(t, "t", "a", "v={\"s\":\"listed\",\"n\":5,\"b\":true,\"z\":null,\"o\":{\"s\":\"deep\"}};"));
	lg_mem_free(N(t, "t", "b", "v={\"s\":\"clean\",\"n\":7,\"b\":false,\"z\":1,\"after\":1};"));
	lg_mem_free(N(t, "t", "c", "v={\"s\":\"listedx\",\"o\":{\"s\":\"deep\",\"t\":\"x\"}};"));
	lg_mem_free(N(t, "t", "d", "v=\"listed\";"));
	lg_mem_free(N(t, "t", "g", "arr=[\"phishdb\",\"x\"];"));
	lg_node_t *a = N(t, "t", "e", "");
	lg_node_t *b = N(t, "t", "f", "");
	lg_mem_free(E(t, a, b, "x", "w={\"s\":\"listed\",\"b\":true};"));
	lg_mem_free(a);
	lg_mem_free(b);
	CHECK(0 == lg_graph_txn_commit(t));
	t = t_begin(g, NULL, 0);
	CHECK_STR(run(t, "n(v.s='listed')", NULL, 0), "a;");
	CHECK_STR(run(t, "n(v.s='clean')", NULL, 0), "b;");
	CHECK_STR(run(t, "n(v.s='listedx')", NULL, 0), "c;");
	CHECK_STR(run(t, "n(v.s=['clean','listedx'])", NULL, 0), "b;c;");
	CHECK_STR(run(t, "n(v.s!='listed')", NULL, 0), "b;c;");
	CHECK_STR(run(t, "n(v.s='')", NULL, 0), "");
	CHECK_STR(run(t, "n(v.s>='listed')", NULL, 0), "a;c;");
	CHECK_STR(run(t, "n(v.s<='listed')", NULL, 0), "a;b;");
	CHECK_STR(run(t, "n(v.s>'listed')", NULL, 0), "c;");
	CHECK_STR(run(t, "n(v.s<'listed')", NULL, 0), "b;");
	CHECK_STR(run(t, "n(v.s~/^listed$/)", NULL, 0), "a;");
	CHECK_STR(run(t, "n(v.n=5)", NULL, 0), "a;");
	CHECK_STR(run(t, "n(v.n<=5)", NULL, 0), "a;");
	CHECK_STR(run(t, "n(v.b=true)", NULL, 0), "a;");
	CHECK_STR(run(t, "n(v.b=false)", NULL, 0), "b;");
	CHECK_STR(run(t, "n(v.z=null)", NULL, 0), "a;");
	CHECK_STR(run(t, "n(v.o.s='deep')", NULL, 0), "a;c;");
	CHECK_STR(run(t, "n(v.o.t='x')", NULL, 0), "c;");
	CHECK_STR(run(t, "n(v.s='listed', v.b=true, v.o.s='deep')", NULL, 0), "a;");
	CHECK_STR(run(t, "n(v='listed')", NULL, 0), "d;");
	/* an array compares as a whole value: it never equals a scalar, and no member is tested */
	CHECK_STR(run(t, "n(arr='phishdb')", NULL, 0), "");
	CHECK_STR(run(t, "n(arr=['phishdb','x'])", NULL, 0), "");
	CHECK_STR(run(t, "n(arr~/phish/)", NULL, 0), "");
	CHECK_STR(run(t, "n(arr>'a')", NULL, 0), "");
	CHECK_STR(run(t, "n(arr!='phishdb')", NULL, 0), "g;");
	CHECK_STR(run(t, "n(arr:array)", NULL, 0), "g;");
	CHECK_STR(run(t, "n(v.s='listed')->e(w.s='listed', w.b=true)->n()", NULL, 0), "");
	CHECK_STR(run(t, "n()->e(w.s='listed', w.b=true)->n()", NULL, 0), "e|x|f;");
	lg_graph_txn_abort(t);
	lg_graph_close(g);
}

/* the reserved graph-level "$" properties never match a node or edge query */
static int64_t clock_us;
static int64_t fake_clock(void *ud){ (void)ud; return clock_us; }

/* the seen cache (lg_ql_dedupe): a fixed block of max_ids / k entries keyed by the kept ids, forgetting by CLOCK: in the order
 * they came, except that an entry repeated since the hand last passed is passed over once */
static void test_seen_cache(void){
	lg_ql_t *q1, *q2;
	CHECK(0 == cc("n()", NULL, &q1));
	CHECK(0 == cc("n()->n()", NULL, &q2)); /* n, an anonymous edge (not kept), n */
	CHECK(lg_ql_len(q2) == 3);
	uint64_t id[1];
#define ADD(s, v) (id[0] = (v), lg_ql_seen_add((s), q1, id))
	lg_ql_seen_t *s = lg_ql_seen_new(4);
	CHECK(s);
	for(uint64_t v = 1; v <= 4; v++)
		CHECK(ADD(s, v) == 1);
	CHECK(ADD(s, 2) == 0 && ADD(s, 4) == 0);   /* hits: 2 and 4 are referenced */
	CHECK(ADD(s, 5) == 1);                     /* full: the hand takes 1, the oldest, unreferenced */
	CHECK(ADD(s, 1) == 1);                     /* 1 was forgotten; the hand passes over 2 (clearing its bit) and takes 3 */
	CHECK(ADD(s, 2) == 0 && ADD(s, 5) == 0);   /* both kept */
	CHECK(ADD(s, 3) == 1);                     /* 3 was forgotten; the hand passes over 4, 5 and 2, all referenced, and takes 1 */
	CHECK(ADD(s, 4) == 0 && ADD(s, 1) == 1);   /* 1 was taken; the hand passes over 4 again and takes 5 */
	CHECK(ADD(s, 5) == 1 && ADD(s, 3) == 0);   /* 5 was taken, and now 2 */
	CHECK(ADD(s, 2) == 1);
	{ /* one cache serves one query: a chain of another width is refused */
		const uint64_t ids[3] = { 1, 9, 2 };
		CHECK(lg_ql_seen_add(s, q2, ids) < 0);
	}
	lg_ql_seen_clear(s);                       /* forgets everything, and fills from empty again */
	for(uint64_t v = 1; v <= 4; v++)
		CHECK(ADD(s, v) == 1);
	CHECK(ADD(s, 4) == 0 && ADD(s, 1) == 0);
	lg_ql_seen_free(s);
	/* unreferenced entries go in the order they came: of 1000 ids, the last 64 are held, through many shared buckets */
	s = lg_ql_seen_new(64);
	CHECK(s);
	for(uint64_t v = 0; v < 1000; v++)
		CHECK(ADD(s, v * 7919) == 1);
	for(uint64_t v = 1000 - 64; v < 1000; v++)
		CHECK(ADD(s, v * 7919) == 0);
	CHECK(ADD(s, (1000 - 65) * 7919) == 1);
	lg_ql_seen_free(s);
#undef ADD
	/* k = 2 of 3 elements: chains that differ only in the edge left out are one; max_ids 5 holds two entries */
	s = lg_ql_seen_new(5);
	CHECK(s);
	const uint64_t ab1[3] = { 1, 100, 2 }, ab2[3] = { 1, 101, 2 }, ba[3] = { 2, 100, 1 }, cd[3] = { 3, 0, 4 };
	CHECK(lg_ql_seen_add(s, q2, ab1) == 1 && lg_ql_seen_add(s, q2, ab2) == 0 && lg_ql_seen_add(s, q2, ba) == 1);
	CHECK(lg_ql_seen_add(s, q2, cd) == 1 && lg_ql_seen_add(s, q2, ab1) == 0 && lg_ql_seen_add(s, q2, ba) == 1);
	lg_ql_seen_free(s);
	lg_ql_seen_clear(NULL);
	lg_ql_seen_free(NULL);
	lg_ql_free(q1);
	lg_ql_free(q2);
}

/* $last_modified is the time of the txn that last changed the item, as a string whose strcmp order is time order */
static void test_last_modified(const char *dir){
	char path[256];
	snprintf(path, sizeof path, "%s/glm", dir);
	lg_t *lg = lg_new();
	lg_set_clock(lg, fake_clock, NULL);
	lg_graph_t g = t_open(lg, path, LG_OPEN_CREATE, NULL);
	CHECK(g);
	clock_us = 1700000001000000LL; /* 2023-11-14T22:13:21Z */
	lg_graph_txn_t t = t_begin(g, NULL, 0);
	lg_node_t *a = N(t, "t", "a", "k=1;"), *b = N(t, "t", "b", "");
	lg_mem_free(E(t, a, b, "x", ""));
	CHECK(0 == lg_graph_txn_commit(t));
	clock_us = 1700000009000000LL; /* 22:13:29 */
	t = t_begin(g, NULL, 0);
	lg_txnid_t before = lg_graph_txn_next_id(t); /* the second txn */
	CHECK(before == 2);
	lg_mem_free(N(t, "t", "c", ""));
	lg_prop_t *p = lg_graph_node_set_json(t, a, "k", 1, "2", 1);
	CHECK(p);
	lg_mem_free(p);
	CHECK(0 == lg_graph_txn_commit(t));
	lg_mem_free(a); lg_mem_free(b);

	t = t_begin(g, NULL, DB_RDONLY);
	CHECK_STR(run(t, "n($last_modified>'2023-11-14T22:13:25Z')", NULL, 0), "a;c;");
	CHECK_STR(run(t, "n($last_modified<'2023-11-14T22:13:25Z')", NULL, 0), "b;");
	CHECK_STR(run(t, "n($last_modified='2023-11-14T22:13:21.000000Z')", NULL, 0), "b;");
	CHECK_STR(run(t, "n($last_modified:string)", NULL, 0), "a;b;c;");
	CHECK_STR(run(t, "n()->e($last_modified<'2023-11-14T22:13:25Z')->n()", NULL, 0), "a|x|b;"); /* the edge predates the property update */
	/* as of before the second txn, a's last change was the first */
	CHECK_STR(run(t, "n($last_modified>'2023-11-14T22:13:25Z')", NULL, before), "");
	CHECK_STR(run(t, "n($last_modified<'2023-11-14T22:13:25Z')", NULL, before), "a;b;");
	char ge[64], lt[64], both[128];
	snprintf(ge, sizeof ge, "n($updateID>=%llu)", (unsigned long long)before);
	snprintf(lt, sizeof lt, "n($updateID<%llu)", (unsigned long long)before);
	snprintf(both, sizeof both, "n($updateID<%llu, $last_modified<'2023-11-14T22:13:25Z')", (unsigned long long)before);
	/* $updateID is the txn of the last change, under the same as-of rule: the property update (and the new node) are in
	 * the second txn, so as of `before` it reads the first for everything */
	CHECK_STR(run(t, ge, NULL, 0), "a;c;");
	CHECK_STR(run(t, lt, NULL, 0), "b;");
	CHECK_STR(run(t, "n($updateID=2)", NULL, 0), "a;c;");
	CHECK_STR(run(t, "n($updateID=1)", NULL, 0), "b;");
	CHECK_STR(run(t, "n($updateID=1)", NULL, before), "a;b;");
	CHECK_STR(run(t, "n($updateID=3)", NULL, 0), "");
	CHECK_STR(run(t, "e($updateID=1)", NULL, 0), "x;");
	CHECK_STR(run(t, ge, NULL, before), "");
	CHECK_STR(run(t, both, NULL, before), "a;b;");
	CHECK_STR(run(t, "n($updateID:number)", NULL, 0), "a;b;c;");
	lg_graph_txn_abort(t);
	lg_graph_close(g);
	lg_free(lg);
}

static void test_sys_props(const char *dir){
	char path[256];
	snprintf(path, sizeof path, "%s/gsys", dir);
	lg_graph_t g = t_open(NULL, path, LG_OPEN_CREATE, NULL);
	CHECK(g);
	lg_graph_txn_t t = t_begin(g, NULL, 0);
	CHECK(t);
	lg_mem_free(N(t, "t", "a", "roles=1;config=1;enabled=true;"));
	lg_mem_free(N(t, "t", "b", "v=2;"));
	CHECK(0 == lg_graph_roles_set(t, "{\"u\":[\"r\"]}", 11));
	{
		uint8_t one[16], tr[16];
		size_t n1 = jsb(one, sizeof one, "1", 1, JSB_EOF, (size_t)-1), nt = jsb(tr, sizeof tr, "true", 4, JSB_EOF, (size_t)-1);
		CHECK(n1 != JSB_ERROR && nt != JSB_ERROR);
		lg_mem_free(lg_graph_sys_set(t, LG_GRAPH_SYS_CONFIG, 7, one, n1));
		lg_mem_free(lg_graph_sys_set(t, LG_GRAPH_SYS_ENABLED, 8, tr, nt));
		lg_mem_free(lg_graph_sys_set(t, LG_GRAPH_SYS_PRIORITY, 9, one, n1));
	}
	CHECK(0 == lg_graph_txn_commit(t));
	t = t_begin(g, NULL, 0);
	CHECK_STR(run(t, "n(roles=1)", NULL, 0), "a;");
	CHECK_STR(run(t, "n(config=1)", NULL, 0), "a;");
	CHECK_STR(run(t, "n(enabled=true)", NULL, 0), "a;");
	CHECK_STR(run(t, "n(priority=1)", NULL, 0), "");
	{ /* quoting does not help: any '$' key is a virtual field, and an unknown one is a parse error */
		const char *q[] = { "n('$roles'=*)", "n('$config'=1)", "n('$priority'=1)", "n('$enabled'=true)", "e($roles)" };
		for(size_t i = 0; i < sizeof q / sizeof *q; i++){
			lg_ql_t *x = NULL;
			CHECK(LG_E_PARSE == cc(q[i], NULL, &x));
		}
	}
	lg_graph_txn_abort(t);
	lg_graph_close(g);
}

/* values and literals of any length: long spellings of 1, long strings, shared-prefix URLs, in every query form */
static void test_prop_values_long(const char *dir){
	char path[256], zeros[701], q[2048], props[2048], q2[4096];
	snprintf(path, sizeof path, "%s/gvl", dir);
	lg_graph_t g = t_open(NULL, path, LG_OPEN_CREATE, NULL);
	CHECK(g);
	lg_graph_txn_t t = t_begin(g, NULL, 0);
	CHECK(t);
	memset(zeros, '0', 600);
	zeros[600] = 0;
	char one[1400], one_e[1400], one_hi[1400], tiny[1400], bigs_a[1400], bigs_b[1400], bigs[700];
	snprintf(one, sizeof one, "1.%s", zeros);
	snprintf(one_e, sizeof one_e, "1.%se0", zeros);
	snprintf(one_hi, sizeof one_hi, "1.%s1", zeros);
	snprintf(tiny, sizeof tiny, "0.%s1e600", zeros);
	memset(bigs, 'x', 600);
	bigs[600] = 0;
	snprintf(bigs_a, sizeof bigs_a, "%sa", bigs);
	snprintf(bigs_b, sizeof bigs_b, "%sb", bigs);
	const char *pre = "http://example.com/a/very/long/shared/prefix/";
	struct { const char *name; char val[1410]; } items[] = {
		{ "s1", "1" }, { "s1f", "1.0" }, { "l1", "" }, { "l1e", "" }, { "l1hi", "" }, { "two", "2" }, { "tiny", "" },
		{ "u1", "" }, { "u2", "" }, { "u10", "" }, { "ua", "" }, { "xa", "" }, { "xb", "" }, { "x", "" }, { "neg", "-1" },
	};
	snprintf(items[2].val, sizeof items[2].val, "%s", one);
	snprintf(items[3].val, sizeof items[3].val, "%s", one_e);
	snprintf(items[4].val, sizeof items[4].val, "%s", one_hi);
	snprintf(items[6].val, sizeof items[6].val, "%s", tiny);
	snprintf(items[7].val, sizeof items[7].val, "\"%s1\"", pre);
	snprintf(items[8].val, sizeof items[8].val, "\"%s2\"", pre);
	snprintf(items[9].val, sizeof items[9].val, "\"%s10\"", pre);
	snprintf(items[10].val, sizeof items[10].val, "\"%sa\"", pre);
	snprintf(items[11].val, sizeof items[11].val, "\"%s\"", bigs_a);
	snprintf(items[12].val, sizeof items[12].val, "\"%s\"", bigs_b);
	snprintf(items[13].val, sizeof items[13].val, "\"%s\"", bigs);
	for(size_t i = 0; i < sizeof items / sizeof *items; i++){
		snprintf(props, sizeof props, "v=%s;", items[i].val);
		lg_mem_free(N(t, "t", items[i].name, props));
	}
	CHECK(0 == lg_graph_txn_commit(t));
	t = t_begin(g, NULL, 0);

	CHECK_STR(run(t, "n(v=1)", NULL, 0), "l1;l1e;s1;s1f;");
	snprintf(q, sizeof q, "n(v=%s)", one);
	CHECK_STR(run(t, q, NULL, 0), "l1;l1e;s1;s1f;");
	snprintf(q, sizeof q, "n(v=%s)", one_e);
	CHECK_STR(run(t, q, NULL, 0), "l1;l1e;s1;s1f;");
	snprintf(q, sizeof q, "n(v=%s)", one_hi);
	CHECK_STR(run(t, q, NULL, 0), "l1hi;");
	snprintf(q, sizeof q, "n(v=%s)", tiny);
	CHECK_STR(run(t, q, NULL, 0), "tiny;");
	CHECK_STR(run(t, "n(v=1e0)", NULL, 0), "l1;l1e;s1;s1f;");
	CHECK_STR(run(t, "n(v=[2,'nothing'])", NULL, 0), "two;");
	snprintf(q, sizeof q, "n(v='%s')", bigs_a);
	CHECK_STR(run(t, q, NULL, 0), "xa;");
	snprintf(q, sizeof q, "n(v='%s')", bigs);
	CHECK_STR(run(t, q, NULL, 0), "x;");
	snprintf(q, sizeof q, "n(v='%s2')", pre);
	CHECK_STR(run(t, q, NULL, 0), "u2;");
	snprintf(q, sizeof q, "n(v='%s3')", pre);
	CHECK_STR(run(t, q, NULL, 0), "");
	snprintf(q, sizeof q, "n(v=[1,'%s10'])", pre);
	CHECK_STR(run(t, q, NULL, 0), "l1;l1e;s1;s1f;u10;");
	CHECK_STR(run(t, "n(v=3)", NULL, 0), "");
	/* ranges, seeded from the index, agree with the scan whatever the length */
	CHECK_STR(run(t, "n(v>1)", NULL, 0), "l1hi;two;");
	CHECK_STR(run(t, "n(v>=1)", NULL, 0), "l1;l1e;l1hi;s1;s1f;two;");
	CHECK_STR(run(t, "n(v<1)", NULL, 0), "neg;tiny;");
	CHECK_STR(run(t, "n(v<=1)", NULL, 0), "l1;l1e;neg;s1;s1f;tiny;");
	snprintf(q, sizeof q, "n(v>%s)", one);
	CHECK_STR(run(t, q, NULL, 0), "l1hi;two;");
	snprintf(q, sizeof q, "n(v<=%s)", one_hi);
	CHECK_STR(run(t, q, NULL, 0), "l1;l1e;l1hi;neg;s1;s1f;tiny;");
	snprintf(q, sizeof q, "n(v>'%s1')", pre);
	CHECK_STR(run(t, q, NULL, 0), "u10;u2;ua;x;xa;xb;");
	snprintf(q, sizeof q, "n(v>='%s1')", pre);
	CHECK_STR(run(t, q, NULL, 0), "u1;u10;u2;ua;x;xa;xb;");
	snprintf(q, sizeof q, "n(v<'%s2')", pre);
	CHECK_STR(run(t, q, NULL, 0), "u1;u10;");
	snprintf(q, sizeof q, "n(v<='%s2')", pre);
	CHECK_STR(run(t, q, NULL, 0), "u1;u10;u2;");
	snprintf(q, sizeof q, "n(v>'%s')", bigs);
	CHECK_STR(run(t, q, NULL, 0), "xa;xb;");
	snprintf(q, sizeof q, "n(v<'%s')", bigs_b);
	CHECK_STR(run(t, q, NULL, 0), "u1;u10;u2;ua;x;xa;");
	snprintf(q2, sizeof q2, "n(v>='%s', v<'%s')", bigs_a, bigs_b);
	CHECK_STR(run(t, q2, NULL, 0), "xa;");
	CHECK_STR(run(t, "n(v>1, v<2)", NULL, 0), "l1hi;");
	CHECK_STR(run(t, "n(v>=1, v<=1)", NULL, 0), "l1;l1e;s1;s1f;");
	CHECK_STR(run(t, "n(v>1, v<=1)", NULL, 0), "");
	CHECK_STR(run(t, "n(v>=2, v<=1)", NULL, 0), "");
	CHECK_STR(run(t, "n(v<2, v>=1)", NULL, 0), "l1;l1e;l1hi;s1;s1f;");
	CHECK_STR(run(t, "n(v>-5, v<0.5)", NULL, 0), "neg;tiny;");
	snprintf(q2, sizeof q2, "n(v>'%s1', v<'%s2')", pre, pre);
	CHECK_STR(run(t, q2, NULL, 0), "u10;");
	snprintf(q2, sizeof q2, "n(v>=1, v<'%s')", bigs);
	CHECK_STR(run(t, q2, NULL, 0), "");
	lg_graph_txn_abort(t);
	lg_graph_close(g);
}

static void test_limits(void){
	lg_ql_limits_t l = { .max_query = 24, .max_elems = 3, .max_list = 2, .max_tests = 3, .max_path = 2, .max_number = 4 };
	static const char *const over[] = {
		"n(aaaaaaaaaaaaaaaaaaaa=1)", "n()->n()->n()", "n(a=[1,2,3])", "n(a,b,c,d)", "n(a.b.c)", "n(a=12345)",
	};
	for(size_t i = 0; i < sizeof over / sizeof *over; i++){
		lg_ql_t *q;
		lg_err_t r = lg_ql_compile(NULL, over[i], NULL, &l, NULL, &q);
		if(LG_E_LIMIT != r){
			fprintf(stderr, "[%s] expected LIMIT, got %d\n", over[i], r);
			exit(1);
		}
	}
	lg_ql_t *q;
	CHECK(0 == lg_ql_compile(NULL, "n(a=[1,2], b.c, d=1234)", NULL, &l, NULL, &q));
	lg_ql_free(q);
	{
		/* a limit cannot raise max_elems past LG_QL_MAX_ELEMS: fixed-size tuple buffers depend on it */
		char chain[LG_QL_MAX_ELEMS * 8 + 8] = "n()";
		for(int i = 0; i < LG_QL_MAX_ELEMS / 2; i++)
			strcat(chain, "->n()");
		lg_ql_limits_t big = { .max_elems = 10 * LG_QL_MAX_ELEMS };
		CHECK(LG_E_LIMIT == lg_ql_compile(NULL, chain, NULL, &big, NULL, &q));
	}
	{
		static const char *const re_over[] = {
			"n(a~/a{2000}/)", "n(a~/(a{1000}){1000}/)", "n(a~/((((((((((((((((((((((((((((((((((a))))))))))))))))))))))))))))))))))/)",
			"n(a~/x{15}/,b~/y{15}/,c~/z{15}/)", "n(a~[/x/,/y/,/z/])",
		};
		lg_ql_limits_t rl = { .max_regex = 40, .max_list = 2 };
		for(size_t i = 0; i < sizeof re_over / sizeof *re_over; i++){
			lg_err_t r = lg_ql_compile(NULL, re_over[i], NULL, &rl, NULL, &q);
			if(LG_E_LIMIT != r){
				fprintf(stderr, "[%s] expected LIMIT, got %d\n", re_over[i], r);
				exit(1);
			}
		}
		char big[2048];
		memset(big, 'a', sizeof big);
		memcpy(big, "n(a~/", 5);
		memcpy(big + 1100, "/)", 3);
		CHECK(LG_E_LIMIT == lg_ql_compile(NULL, big, NULL, NULL, NULL, &q));
		CHECK(0 == lg_ql_compile(NULL, "n(a~/a{30}/)", NULL, &rl, NULL, &q));
		lg_ql_free(q);
	}
	CHECK(0 == lg_ql_compile(NULL, "n()->n()", NULL, &l, NULL, &q));
	lg_ql_free(q);
}

/* a write txn applying one JSON ingest body */
static void post(lg_graph_t g, const char *json, int create){
	uint8_t *b;
	size_t n;
	CHECK(0 == lg_value_encode(NULL, json, strlen(json), &b, &n));
	lg_graph_txn_t t = t_begin(g, NULL, 0);
	CHECK(t);
	CHECK(0 == lg_ingest(t, b, n, create, NULL));
	CHECK(0 == lg_graph_txn_commit(t));
	lg_mem_free(b);
}

/* the gate of query: *ok, and the record it returns as JSON text ("" when none) */
static const char *gate(lg_graph_txn_t t, const char *query, lg_txnid_t asof, int *ok){
	static char out[2048];
	lg_ql_t *q;
	CHECK(0 == lg_ql_compile_job(NULL, query, NULL, NULL, NULL, &q));
	lg_ql_budget_t bud = { .max = 0 };
	lg_jbuf_t rec = { 0 };
	CHECK(0 == lg_ql_meta(t, q, asof, &bud, ok, &rec));
	out[0] = 0;
	if(rec.n){
		lg_jbuf_byte(&rec, JSB_DOC_END);
		char *j;
		size_t n;
		CHECK(!rec.err && 0 == lg_value_decode(NULL, rec.p, rec.n, &j, &n) && n < sizeof out);
		memcpy(out, j, n);
		out[n] = 0;
		lg_mem_free(j);
	}
	free(rec.p);
	lg_ql_free(q);
	return out;
}

/* the matches of a job query's chain, as run() renders them */
static const char *run_job(lg_graph_txn_t t, const char *query){
	static char out[sizeof((coll_t *)0)->out];
	lg_ql_t *q;
	CHECK(0 == lg_ql_compile_job(NULL, query, NULL, NULL, NULL, &q));
	coll_t c = { .txn = t, .q = q };
	lg_ql_budget_t bud = { .max = 0 };
	CHECK(0 == run_all(&c, 0, &bud));
	lg_ql_free(q);
	snprintf(out, sizeof out, "%s", c.out);
	return out;
}

static void test_gate(const char *dir){
	char path[256];
	lg_ql_t *x = NULL;
	/* meta() is for job queries only, and says so; the forms it may take */
	bad("meta()", NULL, 0);
	bad("@meta(a):n()", NULL, 1);
	/* a chain keeps at least one element: every chain of one that keeps none would be empty */
	bad("@n()", NULL, 0);
	bad("@n()-@e()-@n()", NULL, 0);
	bad("@n()->@n()", NULL, 0);
	ok("@n()->n()");
	{
		lg_t *lg = lg_new();
		const char *m = NULL;
		CHECK(LG_E_PARSE == lg_ql_compile(lg, "meta(a):n()", NULL, NULL, NULL, &x));
		lg_last_error(lg, &m);
		CHECK(m && strstr(m, "a flow's query is a chain only"));
		lg_free(lg);
	}
	const char *good[] = { "meta()", "meta(a=1)", "@meta():n()", "meta(a=1):n()->n()", "@meta(a):e()", " meta(a)" };
	for(size_t i = 0; i < sizeof good / sizeof *good; i++){
		CHECK_MSG(0 == lg_ql_compile_job(NULL, good[i], NULL, NULL, NULL, &x), good[i]);
		lg_ql_free(x);
	}
	const char *refused[] = { "@meta()", "@@meta()", "meta():", "meta() n()", "meta():meta()", "n():meta()", "meta(), n()",
		"meta($ID=1):n()", "meta(@x)", "meta(a=1", "meta()->n()", "meta", "meta n()", "mets()", "META()", "Meta(a)", "g()", "g(a):n()", "m(a)" };
	for(size_t i = 0; i < sizeof refused / sizeof *refused; i++)
		CHECK_MSG(LG_E_PARSE == lg_ql_compile_job(NULL, refused[i], NULL, NULL, NULL, &x), refused[i]);
	CHECK(0 == lg_ql_compile_job(NULL, "meta(a=1):n()", NULL, NULL, NULL, &x));
	CHECK(lg_ql_has_meta(x) && lg_ql_meta_kept(x) && lg_ql_len(x) == 1);
	lg_ql_free(x);
	CHECK(0 == lg_ql_compile_job(NULL, "@meta(a=1):n()", NULL, NULL, NULL, &x));
	CHECK(lg_ql_has_meta(x) && !lg_ql_meta_kept(x));
	lg_ql_free(x);
	CHECK(0 == lg_ql_compile_job(NULL, "n()", NULL, NULL, NULL, &x));
	CHECK(!lg_ql_has_meta(x) && !lg_ql_meta_kept(x));
	lg_ql_free(x);
	{ /* a gate alone has no chain, and cannot be opened; a failed open leaves no iterator, so closing it is safe */
		lg_ql_iter_t *it = (lg_ql_iter_t *)&x;
		lg_ql_budget_t bud = { .max = 0 };
		CHECK(0 == lg_ql_compile_job(NULL, "meta()", NULL, NULL, NULL, &x));
		CHECK(lg_ql_len(x) == 0);
		CHECK(LG_E_BAD_ARG == lg_ql_open(NULL, x, 0, &bud, &it) && !it);
		it = (lg_ql_iter_t *)&x;
		CHECK(LG_E_BAD_ARG == lg_ql_open_stream(NULL, x, 1, 2, &bud, NULL, &it) && !it);
		lg_ql_close(it);
		lg_ql_free(x);
	}

	snprintf(path, sizeof path, "%s/gate", dir);
	lg_graph_t g = t_open(NULL, path, LG_OPEN_CREATE, NULL);
	CHECK(g);
	post(g, "{\"meta\":{\"owner\":\"ann\",\"n\":{\"k\":1}},\"config\":{\"priority\":7,\"roles\":{\"u\":[\"r\"]}},\"nodes\":[{\"type\":\"t\",\"value\":\"a\"}]}", 1);
	post(g, "{\"meta\":{\"owner\":\"zed\"}}", 0);
	lg_graph_txn_t t = t_begin(g, NULL, DB_RDONLY);
	int ok;
	/* the meta as the meta route serves it: $updateID and $last_modified first, then its own keys */
	const char *rec = gate(t, "meta()", 0, &ok);
	static const char head[] = "{\"$updateID\":2,\"$last_modified\":\"";
	CHECK(ok && !strncmp(rec, head, sizeof head - 1) && strstr(rec, ",\"owner\":\"zed\",\"n\":{\"k\":1}}"));
	/* the middleware-owned settings are not part of it */
	CHECK(!strstr(rec, "config") && !strstr(rec, "roles") && !strstr(rec, "priority") && !strstr(rec, "enabled") && !strstr(rec, "\"meta\""));
	CHECK_STR(gate(t, "@meta():n()", 0, &ok), "");
	CHECK(ok);
	CHECK_STR(gate(t, "n()", 0, &ok), "");
	CHECK(ok);
	/* tests are the matcher's: dotted paths, markers, operators, lists, the $ fields */
	const char *holds[] = { "meta(owner='zed')", "meta(n.k=1, owner)", "meta(owner=['x','zed'])", "meta(n)", "meta(n:object)",
		"meta($updateID=2)", "meta($updateID>=1, $updateID<3)", "meta($last_modified:string)", "meta(owner~/^z/)", "meta(owner!=['a','b'])",
		"meta('owner'='zed')", "meta(!nope)", "meta(!n.x)", "meta(!owner.x)" };
	for(size_t i = 0; i < sizeof holds / sizeof *holds; i++){
		gate(t, holds[i], 0, &ok);
		CHECK_MSG(ok, holds[i]);
	}
	/* the meta's keys are not prefixed, and the config is not reachable under any name */
	const char *fails[] = { "meta(owner='ann')", "meta($updateID=1)", "meta(meta.owner='zed')", "meta(meta)", "meta(config.priority=7)",
		"meta(priority=7)", "meta(roles.u)", "meta(enabled=true)", "meta(nope)", "meta(n.k=2)", "meta(!owner)", "meta(!n.k)" };
	for(size_t i = 0; i < sizeof fails / sizeof *fails; i++){
		CHECK_STR(gate(t, fails[i], 0, &ok), "");
		CHECK_MSG(!ok, fails[i]);
	}
	/* a failed gate returns no record, kept or not */
	CHECK_STR(gate(t, "meta(owner='ann'):n()", 0, &ok), "");
	CHECK(!ok);
	/* as of the first txn (asof = its id + 1) the meta is what it was then */
	rec = gate(t, "meta()", 2, &ok);
	CHECK(ok && strstr(rec, "\"$updateID\":1") && strstr(rec, "\"owner\":\"ann\""));
	gate(t, "meta(owner='ann')", 2, &ok);
	CHECK(ok);
	gate(t, "meta(owner='zed')", 2, &ok);
	CHECK(!ok);
	/* the chain of a job query runs as before */
	CHECK_STR(run_job(t, "meta(owner='zed'):n()"), "a;");
	/* absence: a name the job never stored is absent everywhere, so it must not short-circuit the search to nothing */
	CHECK_STR(run_job(t, "n(!never_stored)"), "a;");
	CHECK_STR(run_job(t, "n(never_stored)"), "");
	CHECK_STR(run_job(t, "n(!never_stored, never_stored)"), "");
	lg_graph_txn_abort(t);

	/* a job whose meta was never written: $updateID 0, no $last_modified, no keys */
	snprintf(path, sizeof path, "%s/gate0", dir);
	lg_graph_t g0 = t_open(NULL, path, LG_OPEN_CREATE, NULL);
	CHECK(g0);
	t = t_begin(g0, NULL, 0);
	lg_mem_free(N(t, "t", "a", ""));
	CHECK(0 == lg_graph_txn_commit(t));
	t = t_begin(g0, NULL, DB_RDONLY);
	rec = gate(t, "meta()", 0, &ok);
	CHECK_STR(rec, "{\"$updateID\":0}");
	CHECK(ok);
	gate(t, "meta($last_modified)", 0, &ok);
	CHECK(!ok);
	lg_graph_txn_abort(t);
	lg_graph_close(g0);
	lg_graph_close(g);
}

static void test_fuzz(void){
	static const char *const toks[] = {
		"n", "N", "e", "E", "@", "(", ")", "->", "<-", "-", ",", ":", "!:", "=", "!=", "<", "<=", ">", ">=", "~", "[", "]",
		"a", "b.c", "type", "$edge_count", "$neighbors", "$neighbors.type.foo", "'x'", "\"y\"", "1", "-1.5e3", ".5", "5.", "true", "null", "!~", "/x/", "/a|b/i", "/[a-z]+/", "/(/", "/\\//", "/", "/x/ms",
		"*", " ", "string", "number", "1(", "x(", "\xc3", "\xff", "\\", "'", "0x1", "017",
	};
	size_t nt = sizeof toks / sizeof *toks;
	unsigned seed = 12345;
	char buf[512];
	lg_t *flg = lg_new();
	for(int i = 0; i < 200000; i++){
		size_t n = 0;
		int k = 1 + rand_r(&seed) % 14;
		while(k--){
			const char *t = toks[rand_r(&seed) % nt];
			size_t l = strlen(t);
			if(n + l < sizeof buf)
				memcpy(buf + n, t, l), n += l;
		}
		buf[n] = 0;
		lg_ql_t *q = NULL;
		lg_err_t r = lg_ql_compile(flg, buf, (i & 7) ? NULL : "1(a=1)", NULL, NULL, &q);
		if(r){
			CHECK(r == LG_E_NOMEM || r == LG_E_PARSE || r == LG_E_LIMIT);
			if(r != LG_E_NOMEM){
				uint64_t pos;
				CHECK(lg_last_error_offset(flg, &pos));
				CHECK(pos <= n + 8);
			}
		}else
			lg_ql_free(q);
	}
	lg_free(flg);
	/* truncations of a valid query must never crash or succeed past a hard error */
	const char *v = "n:a,b(type='foo', x.y=[1,'z'], q!:[number,array])->@e(w<=5)-n(c=*), a(k!=null), 2(z)";
	for(size_t i = 0; i <= strlen(v); i++){
		memcpy(buf, v, i);
		buf[i] = 0;
		lg_ql_t *q = NULL;
		if(0 == cc(buf, NULL, &q))
			lg_ql_free(q);
	}
}

int main(void){
	char dir[] = "/tmp/lg-lgql-XXXXXX";
	t_tmpdir(dir);
	test_parser();
	test_limits();
	test_matcher(dir);
	test_prop_values(dir);
	test_nested(dir);
	test_sys_props(dir);
	test_last_modified(dir);
	test_seen_cache();
	test_gate(dir);
	test_prop_values_long(dir);
	test_fuzz();
	t_rmtree(dir);
	puts("lgql ok");
	return 0;
}
