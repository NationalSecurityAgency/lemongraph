/* property merge and job-body ingest. */
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#include "graph_int.h"
#include "ingest.h"
#include "jsb.h"
#include "idhelp.h"
#include "lg.h"
#include "lg_ctx.h"
#include "merge.h"
#include "value.h"

#include "opnhelp.h"
#include "check.h"
#include "tmphelp.h"

static char *enc_free;
static const char *merged(const char *old, const char *add){
	static char out[512];
	uint8_t *o = NULL, *a = NULL, *m;
	size_t on = 0, an, mn, jn;
	if(old)
		CHECK(0 == lg_value_encode(NULL, old, strlen(old), &o, &on));
	CHECK(0 == lg_value_encode(NULL, add, strlen(add), &a, &an));
	CHECK(0 == lg_value_merge(NULL, o, on, a, an, &m, &mn));
	char *json;
	CHECK(0 == lg_value_decode(NULL, m, mn, &json, &jn));
	CHECK(jn < sizeof out);
	memcpy(out, json, jn);
	out[jn] = 0;
	lg_mem_free(json); lg_mem_free(m); lg_mem_free(o); lg_mem_free(a);
	return out;
}

static lg_t *g_lg;

static int msg_has(const char *needle){
	const char *m = "";
	lg_last_error(g_lg, &m);
	return !!strstr(m, needle);
}

static lg_err_t ingest_min(lg_graph_txn_t t, const char *json, int create, size_t min){
	uint8_t *b;
	size_t n;
	lg_err_t er_ = lg_value_encode(NULL, json, strlen(json), &b, &n); if(er_){ fprintf(stderr, "encode rc=%d len=%zu: %.300s\n", er_, strlen(json), json); exit(1); }
	lg_err_t r = lg_ingest_tuned(t, b, n, create, min, NULL);
	lg_mem_free(b);
	return r;
}

/* an ingest that also says how many records were dropped for naming a deleted entity by $ID */
static lg_err_t ingest_n(lg_graph_txn_t t, const char *json, size_t *skipped){
	uint8_t *b;
	size_t n;
	CHECK(0 == lg_value_encode(NULL, json, strlen(json), &b, &n));
	lg_err_t r = lg_ingest_tuned(t, b, n, 0, 65536, skipped);
	lg_mem_free(b);
	return r;
}

static lg_err_t ingest(lg_graph_txn_t t, const char *json, int create){
	return ingest_min(t, json, create, 65536);
}

static lg_err_t ingest_data(lg_graph_txn_t t, const char *json){
	uint8_t *b;
	size_t n;
	CHECK(0 == lg_value_encode(NULL, json, strlen(json), &b, &n));
	lg_err_t r = lg_ingest_data(t, b, n, NULL);
	lg_mem_free(b);
	return r;
}

static const char *render(lg_graph_txn_t t, lg_prop_t *p){
	static char out[512];
	if(!p)
		return "-";
	size_t vlen, jn;
	char *v = lg_graph_string(t, p->val, &vlen), *json;
	CHECK(v);
	CHECK(0 == lg_value_decode(NULL, v, vlen, &json, &jn));
	memcpy(out, json, jn);
	out[jn] = 0;
	lg_mem_free(json);
	lg_mem_free(p);
	return out;
}

static lg_node_t *node(lg_graph_txn_t t, const char *type, const char *value){
	uint8_t tb[64], vb[64];
	uint8_t *x, *y;
	size_t xn, yn;
	CHECK(0 == lg_value_encode(NULL, type, strlen(type), &x, &xn));
	CHECK(0 == lg_value_encode(NULL, value, strlen(value), &y, &yn));
	memcpy(tb, x, xn); memcpy(vb, y, yn);
	lg_mem_free(x); lg_mem_free(y);
	return t_node_lookup(t, tb, xn, vb, yn, 0);
}

static const char *np(lg_graph_txn_t t, lg_node_t *n, const char *k){
	CHECK(n);
	return render(t, lg_graph_node_get(t, n, (void *)k, strlen(k), 0));
}

static lg_edge_t *edge_of(lg_graph_txn_t t, lg_node_t *src, lg_node_t *tgt, const char *type){
	uint8_t *tb;
	size_t tn;
	CHECK(0 == lg_value_encode(NULL, type, strlen(type), &tb, &tn));
	lg_keyval_t kv[2] = { { tb, tn }, { NULL, 0 } };
	lg_edge_t *e = lg_graph_edge_lookup(t, src, tgt, kv, 2, 0);
	lg_mem_free(tb);
	return e;
}

typedef struct { lg_err_t rc; size_t nodes, edges; lg_logid_t next; char val[256]; } outcome_t;

static outcome_t run_one(const char *json, size_t min){
	char dir[] = "/tmp/lg-ingest-XXXXXX", path[256];
	outcome_t o = { 0, 0, 0, 0, "" };
	t_tmpdir(dir);
	snprintf(path, sizeof path, "%s/g.db", dir);
	lg_graph_t g = t_open(g_lg, path, LG_OPEN_CREATE, NULL);
	CHECK(g);
	lg_graph_txn_t t = t_begin(g, NULL, 0);
	CHECK(t);
	o.rc = ingest_min(t, json, 1, min);
	o.nodes = lg_graph_nodes_count(t, 0);
	o.edges = lg_graph_edges_count(t, 0);
	o.next = lg_graph_log_next_id(t);
	lg_node_t *n = node(t, "\"big\"", "\"v1\"");
	if(n){
		lg_prop_t *p = lg_graph_node_get(t, n, (void *)"blob", 4, 0);
		CHECK(p);
		size_t vlen;
		const unsigned char *v = (const unsigned char *)lg_graph_string(t, p->val, &vlen);
		unsigned long long h = 1469598103934665603ULL;
		for(size_t i = 0; i < vlen; i++) h = (h ^ v[i]) * 1099511628211ULL;
		snprintf(o.val, sizeof o.val, "%zu:%llx", vlen, h);
		lg_mem_free(p); lg_mem_free(n);
	}
	lg_graph_txn_abort(t);
	lg_graph_close(g);
	t_rmtree(dir);
	return o;
}

static char *mkdoc(size_t blob, int dup, int depth, int bad){
	size_t cap = blob * 3 + 4096 + (size_t)depth * 8;
	char *d = malloc(cap), *w = d;
	CHECK(d);
	w += snprintf(w, cap - (size_t)(w - d), "{\"nodes\":[{\"type\":\"big\",\"value\":\"v1\",\"blob\":");
	for(int i = 0; i < depth; i++) w += snprintf(w, cap - (size_t)(w - d), "{\"d\":");
	w += snprintf(w, cap - (size_t)(w - d), "{");
	size_t start = (size_t)(w - d);
	for(int i = 0; (size_t)(w - d) - start < blob; i++){
		w += snprintf(w, cap - (size_t)(w - d), "%s\"r%d\":{\"k%d\":\"%d\",\"a\":[1,2],\"z\":null%s}", i ? "," : "", i, i % 7, i,
			dup ? ",\"k0\":\"dup\",\"k0\":\"dup2\"" : "");
	}
	w += snprintf(w, cap - (size_t)(w - d), "}");
	for(int i = 0; i < depth; i++) w += snprintf(w, cap - (size_t)(w - d), "}");
	w += snprintf(w, cap - (size_t)(w - d), "},{\"type\":\"big\",\"value\":\"v2\"}],\"edges\":[{\"type\":\"e\",\"$src\":{\"type\":\"big\",\"value\":\"v1\"},\"$tgt\":{\"type\":\"big\",\"value\":\"v2\"}}%s]}",
		bad ? ",{\"type\":\"e\"}" : "");
	return d;
}

static void differential(void){
	static const size_t sizes[] = { 100, 1000, 20000, 65000, 65400, 65500, 70000, 300000 };
	for(size_t i = 0; i < sizeof sizes / sizeof *sizes; i++)
		for(int dup = 0; dup < 2; dup++)
			for(int depth = 0; depth < 3; depth++){
				int dp = depth == 2 ? 40 : depth;
				char *d = mkdoc(sizes[i], dup, dp, 0);
				outcome_t off = run_one(d, (size_t)-1), on = run_one(d, 0);
				if(off.rc != on.rc || off.nodes != on.nodes || off.edges != on.edges || off.next != on.next || strcmp(off.val, on.val)){
					fprintf(stderr, "differential mismatch: size=%zu dup=%d depth=%d rc %d/%d nodes %zu/%zu edges %zu/%zu next %llu/%llu\n",
						sizes[i], dup, dp, off.rc, on.rc, off.nodes, on.nodes, off.edges, on.edges,
						(unsigned long long)off.next, (unsigned long long)on.next);
					exit(1);
				}
				CHECK(off.rc == 0 && off.nodes == 2 && off.edges == 1);
				free(d);
			}
	/* malformed shapes behave the same with and without the index */
	char *bad = mkdoc(70000, 0, 1, 1);
	outcome_t off = run_one(bad, (size_t)-1), on = run_one(bad, 0);
	CHECK(off.rc == on.rc && off.rc != 0);
	CHECK(off.nodes == on.nodes && off.next == on.next);
	free(bad);
}

static lg_err_t post_commit(lg_graph_t g, const char *json){
	lg_graph_txn_t t = t_begin(g, NULL, 0);
	CHECK(t);
	lg_err_t r = ingest(t, json, 0);
	if(r){
		lg_graph_txn_abort(t);
		return r;
	}
	CHECK(0 == lg_graph_txn_commit(t));
	return LG_OK;
}

static unsigned long long uid_of(lg_graph_t g, const char *type, const char *value){
	lg_graph_txn_t t = t_begin(g, NULL, DB_RDONLY);
	CHECK(t);
	lg_node_t *n = node(t, type, value);
	CHECK(n);
	unsigned long long u = lg_graph_node_update_id(t, n, 0);
	lg_mem_free(n);
	lg_graph_txn_abort(t);
	return u;
}

static const char *prop_of(lg_graph_t g, const char *type, const char *value, const char *k){
	static char out[256];
	lg_graph_txn_t t = t_begin(g, NULL, DB_RDONLY);
	CHECK(t);
	lg_node_t *n = node(t, type, value);
	snprintf(out, sizeof out, "%s", n ? np(t, n, k) : "-");
	lg_mem_free(n);
	lg_graph_txn_abort(t);
	return out;
}

/* a record's $updateID is a precondition judged against the graph as of before the body, and a failed one rolls the body back */
static void test_update_id(void){
	char dir[] = "/tmp/lg-ingest-XXXXXX", path[256], buf[512];
	t_tmpdir(dir);
	snprintf(path, sizeof path, "%s/g.db", dir);
	lg_graph_t g = t_open(g_lg, path, LG_OPEN_CREATE, NULL);
	CHECK(g);
	CHECK(0 == post_commit(g, "{\"nodes\":[{\"type\":\"u\",\"value\":\"a\",\"n\":1},{\"type\":\"u\",\"value\":\"b\",\"n\":1}]}"));
	CHECK(uid_of(g, "\"u\"", "\"a\"") == 1);

	/* a match applies; the node moves to the new txn, and a second writer holding the old $updateID loses */
	CHECK(0 == post_commit(g, "{\"nodes\":[{\"type\":\"u\",\"value\":\"a\",\"$updateID\":1,\"n\":2}]}"));
	CHECK_STR(prop_of(g, "\"u\"", "\"a\"", "n"), "2");
	CHECK(uid_of(g, "\"u\"", "\"a\"") == 2 && uid_of(g, "\"u\"", "\"b\"") == 1);
	CHECK(LG_E_CONFLICT == post_commit(g, "{\"nodes\":[{\"type\":\"u\",\"value\":\"a\",\"$updateID\":1,\"n\":3}]}"));
	CHECK(msg_has("has changed") && msg_has("is now 2"));
	CHECK_STR(prop_of(g, "\"u\"", "\"a\"", "n"), "2");

	/* the same node by $ID, and an unrelated node's change does not matter */
	lg_graph_txn_t t = t_begin(g, NULL, DB_RDONLY);
	lg_node_t *a = node(t, "\"u\"", "\"a\"");
	CHECK(a);
	const unsigned long long aid = a->id;
	lg_mem_free(a);
	lg_graph_txn_abort(t);
	CHECK(0 == post_commit(g, "{\"nodes\":[{\"type\":\"u\",\"value\":\"b\",\"n\":9}]}"));
	snprintf(buf, sizeof buf, "{\"nodes\":[{\"$ID\":%llu,\"$updateID\":2,\"n\":4}]}", aid);
	CHECK(0 == post_commit(g, buf));
	snprintf(buf, sizeof buf, "{\"nodes\":[{\"$ID\":%llu,\"$updateID\":2,\"n\":5}]}", aid);
	CHECK(LG_E_CONFLICT == post_commit(g, buf));
	CHECK_STR(prop_of(g, "\"u\"", "\"a\"", "n"), "4");

	/* nothing of a body survives a failed precondition, whichever record fails and whatever comes before it */
	CHECK(LG_E_CONFLICT == post_commit(g, "{\"nodes\":[{\"type\":\"u\",\"value\":\"fresh\"},{\"type\":\"u\",\"value\":\"b\",\"$updateID\":1,\"n\":0}]}"));
	t = t_begin(g, NULL, DB_RDONLY);
	CHECK(!node(t, "\"u\"", "\"fresh\""));
	lg_graph_txn_abort(t);
	CHECK_STR(prop_of(g, "\"u\"", "\"b\"", "n"), "9");

	/* a body may name an entity twice: the precondition is against the graph before the body, not what the body wrote */
	const unsigned long long bu = uid_of(g, "\"u\"", "\"b\"");
	snprintf(buf, sizeof buf, "{\"nodes\":[{\"type\":\"u\",\"value\":\"b\",\"$updateID\":%llu,\"n\":10},{\"type\":\"u\",\"value\":\"b\",\"$updateID\":%llu,\"m\":1}]}", bu, bu);
	CHECK(0 == post_commit(g, buf));
	CHECK_STR(prop_of(g, "\"u\"", "\"b\"", "n"), "10");

	/* 0 is create-if-absent */
	CHECK(0 == post_commit(g, "{\"nodes\":[{\"type\":\"u\",\"value\":\"c\",\"$updateID\":0,\"n\":1}]}"));
	CHECK_STR(prop_of(g, "\"u\"", "\"c\"", "n"), "1");
	CHECK(LG_E_CONFLICT == post_commit(g, "{\"nodes\":[{\"type\":\"u\",\"value\":\"c\",\"$updateID\":0,\"n\":2}]}"));
	CHECK(msg_has("the node exists"));
	CHECK_STR(prop_of(g, "\"u\"", "\"c\"", "n"), "1");
	/* a body that creates a node and then names it with 0 is fine: it did not exist before the body */
	CHECK(0 == post_commit(g, "{\"nodes\":[{\"type\":\"u\",\"value\":\"d\",\"n\":1},{\"type\":\"u\",\"value\":\"d\",\"$updateID\":0,\"m\":1}]}"));
	/* a nonzero $updateID on a node that does not exist, or with an $ID and 0, or a malformed one, is refused */
	CHECK(LG_E_CONFLICT == post_commit(g, "{\"nodes\":[{\"type\":\"u\",\"value\":\"nope\",\"$updateID\":3}]}"));
	CHECK(msg_has("no such live node"));
	t = t_begin(g, NULL, DB_RDONLY);
	CHECK(!node(t, "\"u\"", "\"nope\""));
	lg_graph_txn_abort(t);
	snprintf(buf, sizeof buf, "{\"nodes\":[{\"$ID\":%llu,\"$updateID\":0}]}", aid);
	CHECK(LG_E_BAD_ARG == post_commit(g, buf));
	CHECK(LG_E_BAD_ARG == post_commit(g, "{\"nodes\":[{\"type\":\"u\",\"value\":\"a\",\"$updateID\":\"2\"}]}"));
	CHECK(LG_E_BAD_ARG == post_commit(g, "{\"nodes\":[{\"type\":\"u\",\"value\":\"a\",\"$updateID\":-1}]}"));
	/* a key of the wrong type is refused on every path, a delete's included; a key never written is skipped */
	CHECK(LG_E_BAD_ARG == post_commit(g, "{\"nodes\":[{\"type\":\"u\",\"value\":5,\"$delete\":true}]}"));
	CHECK(msg_has("key field \"value\" must be a string"));
	CHECK(LG_OK == post_commit(g, "{\"nodes\":[{\"type\":\"u\",\"value\":\"never\",\"$delete\":true}]}"));

	/* a deleted node is a conflict, where without a precondition a write by $ID is dropped and a write by key makes it anew */
	CHECK(0 == post_commit(g, "{\"nodes\":[{\"type\":\"u\",\"value\":\"c\",\"$delete\":true}]}"));
	CHECK(LG_E_CONFLICT == post_commit(g, "{\"nodes\":[{\"type\":\"u\",\"value\":\"c\",\"$updateID\":4,\"n\":3}]}"));
	CHECK(0 == post_commit(g, "{\"nodes\":[{\"type\":\"u\",\"value\":\"c\",\"$updateID\":0,\"n\":3}]}"));
	t = t_begin(g, NULL, DB_RDONLY);
	lg_node_t *c = node(t, "\"u\"", "\"c\"");
	CHECK(c);
	const unsigned long long cid = c->id;
	lg_mem_free(c);
	lg_graph_txn_abort(t);
	CHECK(0 == post_commit(g, "{\"nodes\":[{\"type\":\"u\",\"value\":\"c\",\"$delete\":true}]}"));
	snprintf(buf, sizeof buf, "{\"nodes\":[{\"$ID\":%llu,\"$updateID\":9,\"n\":4}]}", cid);
	CHECK(LG_E_CONFLICT == post_commit(g, buf));
	snprintf(buf, sizeof buf, "{\"nodes\":[{\"$ID\":%llu,\"n\":4}]}", cid);
	CHECK(0 == post_commit(g, buf)); /* no precondition: dropped */

	/* $delete honors it: a stale one deletes nothing, a current one deletes */
	const unsigned long long cu = uid_of(g, "\"u\"", "\"b\"");
	snprintf(buf, sizeof buf, "{\"nodes\":[{\"type\":\"u\",\"value\":\"b\",\"$updateID\":%llu,\"$delete\":true}]}", cu + 1);
	CHECK(LG_E_CONFLICT == post_commit(g, buf));
	CHECK_STR(prop_of(g, "\"u\"", "\"b\"", "n"), "10");
	snprintf(buf, sizeof buf, "{\"nodes\":[{\"type\":\"u\",\"value\":\"b\",\"$updateID\":%llu,\"$delete\":true}]}", cu);
	CHECK(0 == post_commit(g, buf));
	CHECK_STR(prop_of(g, "\"u\"", "\"b\"", "n"), "-");

	/* edges: by key and by $ID, in a chain, and through an endpoint; an edge creation does not change its endpoints */
	CHECK(0 == post_commit(g, "{\"chains\":[[{\"type\":\"u\",\"value\":\"p\"},{\"type\":\"ul\",\"w\":1},{\"type\":\"u\",\"value\":\"q\"}]]}"));
	t = t_begin(g, NULL, DB_RDONLY);
	lg_node_t *p = node(t, "\"u\"", "\"p\""), *q = node(t, "\"u\"", "\"q\"");
	lg_edge_t *pq = edge_of(t, p, q, "\"ul\"");
	CHECK(p && q && pq);
	const unsigned long long eu = lg_graph_edge_update_id(t, pq, 0), eid = pq->id, pu = lg_graph_node_update_id(t, p, 0);
	lg_mem_free(p); lg_mem_free(q); lg_mem_free(pq);
	lg_graph_txn_abort(t);
	CHECK(eu == pu);
#define EDGE(u, extra) "{\"edges\":[{\"type\":\"ul\",\"$updateID\":%s,\"$src\":{\"type\":\"u\",\"value\":\"p\",\"x\":1},\"$tgt\":{\"type\":\"u\",\"value\":\"q\"}" extra "}]}"
	char u[32];
	snprintf(u, sizeof u, "%llu", eu + 1);
	snprintf(buf, sizeof buf, EDGE("%s", ",\"w\":2"), u);
	CHECK(LG_E_CONFLICT == post_commit(g, buf));
	CHECK(msg_has("the edge has changed"));
	snprintf(u, sizeof u, "%llu", eu);
	snprintf(buf, sizeof buf, EDGE("%s", ",\"w\":2"), u); /* the endpoint $src carries a property: still fine */
	CHECK(0 == post_commit(g, buf));
	CHECK(LG_E_CONFLICT == post_commit(g, buf)); /* the edge has moved on */
	snprintf(buf, sizeof buf, "{\"edges\":[{\"$ID\":%llu,\"$updateID\":%llu,\"w\":3}]}", eid, eu);
	CHECK(LG_E_CONFLICT == post_commit(g, buf));
	t = t_begin(g, NULL, DB_RDONLY);
	p = node(t, "\"u\"", "\"p\""); q = node(t, "\"u\"", "\"q\"");
	pq = edge_of(t, p, q, "\"ul\"");
	const unsigned long long eu2 = lg_graph_edge_update_id(t, pq, 0);
	lg_mem_free(p); lg_mem_free(q); lg_mem_free(pq);
	lg_graph_txn_abort(t);
	CHECK(eu2 > eu);
	snprintf(buf, sizeof buf, "{\"edges\":[{\"$ID\":%llu,\"$updateID\":%llu,\"w\":3}]}", eid, eu2);
	CHECK(0 == post_commit(g, buf));
	/* in a chain, the node and the edge each carry their own; the endpoint property of the posts above moved p on */
	const unsigned long long pu2 = uid_of(g, "\"u\"", "\"p\"");
	CHECK(pu2 > pu);
	snprintf(buf, sizeof buf, "{\"chains\":[[{\"type\":\"u\",\"value\":\"p\",\"$updateID\":%llu},{\"type\":\"ul\",\"w\":4},{\"type\":\"u\",\"value\":\"z\"}]]}", pu2 + 1);
	CHECK(LG_E_CONFLICT == post_commit(g, buf));
	snprintf(buf, sizeof buf, "{\"chains\":[[{\"type\":\"u\",\"value\":\"p\",\"$updateID\":%llu},{\"type\":\"ul\",\"w\":4},{\"type\":\"u\",\"value\":\"z\"}]]}", pu2);
	CHECK(0 == post_commit(g, buf));
	/* a $delete of an edge honors it too */
	snprintf(buf, sizeof buf, "{\"edges\":[{\"$ID\":%llu,\"$updateID\":%llu,\"$delete\":true}]}", eid, eu);
	CHECK(LG_E_CONFLICT == post_commit(g, buf));
	/* a node that does not exist by key, as an endpoint, is a conflict */
	CHECK(LG_E_CONFLICT == post_commit(g, "{\"edges\":[{\"type\":\"ul\",\"$src\":{\"type\":\"u\",\"value\":\"p\"},\"$tgt\":{\"type\":\"u\",\"value\":\"z2\",\"$updateID\":5}}]}"));
	t = t_begin(g, NULL, DB_RDONLY);
	CHECK(!node(t, "\"u\"", "\"z2\""));
	lg_graph_txn_abort(t);
	lg_graph_close(g);
	t_rmtree(dir);
}

/* the meta's own version, the $updateID the meta route and a query's meta() gate show (lg_job_meta_view) */
static unsigned long long graph_uid(lg_graph_t g){
	lg_graph_txn_t t = t_begin(g, NULL, DB_RDONLY);
	CHECK(t);
	const lg_txnid_t u = lg_job_meta_update_id(t, 0);
	CHECK(!lg_graph_txn_error(t));
	lg_graph_txn_abort(t);
	return (unsigned long long)u;
}

/* a meta body's $updateID is a precondition on the meta's own version, judged before the body, rolling the whole body back;
 * the config does not move it, and the other top-level '$' names in meta are lg's */
static void test_graph_update_id(void){
	char dir[] = "/tmp/lg-ingest-XXXXXX", path[256], buf[256];
	t_tmpdir(dir);
	snprintf(path, sizeof path, "%s/g.db", dir);
	lg_graph_t g = t_open(g_lg, path, LG_OPEN_CREATE, NULL);
	CHECK(g);
	CHECK(graph_uid(g) == 0);
	CHECK(0 == post_commit(g, "{\"meta\":{\"$updateID\":0,\"n\":1}}")); /* never written: 0 matches */
	const unsigned long long u1 = graph_uid(g);
	CHECK(u1 == 1);
	CHECK(LG_E_CONFLICT == post_commit(g, "{\"meta\":{\"$updateID\":0,\"n\":2}}"));
	CHECK(msg_has("the job meta has changed") && msg_has("is now 1"));
	/* node, edge and config writes do not move it; a meta write that changes nothing does not either */
	CHECK(0 == post_commit(g, "{\"nodes\":[{\"type\":\"u\",\"value\":\"a\"}],\"config\":{\"priority\":9,\"enabled\":false}}"));
	CHECK(0 == post_commit(g, "{\"meta\":{\"n\":1}}"));
	CHECK(graph_uid(g) == u1);
	snprintf(buf, sizeof buf, "{\"nodes\":[{\"type\":\"u\",\"value\":\"b\"}],\"meta\":{\"$updateID\":%llu,\"$last_modified\":\"x\",\"n\":2}}", u1);
	CHECK(0 == post_commit(g, buf)); /* $last_modified, as read back, is dropped */
	const unsigned long long u2 = graph_uid(g);
	CHECK(u2 > u1);
	/* a stale one writes nothing of the body, nodes included */
	snprintf(buf, sizeof buf, "{\"nodes\":[{\"type\":\"u\",\"value\":\"c\"}],\"meta\":{\"$updateID\":%llu,\"n\":3}}", u1);
	CHECK(LG_E_CONFLICT == post_commit(g, buf));
	CHECK(graph_uid(g) == u2);
	lg_graph_txn_t t = t_begin(g, NULL, DB_RDONLY);
	CHECK(!node(t, "\"u\"", "\"c\""));
	lg_jbuf_t m = { 0 };
	CHECK(0 == lg_job_meta_get(t, 0, &m)); /* the stored meta holds no '$' name */
	lg_jbuf_byte(&m, JSB_DOC_END);
	char *mj;
	size_t mn;
	CHECK(!m.err && 0 == lg_value_decode(NULL, m.p, m.n, &mj, &mn));
	CHECK(!strcmp(mj, "{\"n\":2}"));
	lg_mem_free(mj);
	free(m.p);
	lg_graph_txn_abort(t);
	/* malformed, reserved, and no longer a job-body member */
	CHECK(LG_E_BAD_ARG == post_commit(g, "{\"meta\":{\"$updateID\":\"1\",\"x\":1}}"));
	CHECK(LG_E_BAD_ARG == post_commit(g, "{\"meta\":{\"$updateID\":-1,\"x\":1}}"));
	CHECK(LG_E_BAD_ARG == post_commit(g, "{\"meta\":{\"$updateID\":1.5,\"x\":1}}"));
	CHECK(LG_E_RESERVED_KEY == post_commit(g, "{\"meta\":{\"$owner\":\"ann\"}}"));
	CHECK(0 == post_commit(g, "{\"meta\":{\"o\":{\"$owner\":\"ann\"}}}")); /* deeper down it is data */
	snprintf(buf, sizeof buf, "{\"$updateID\":%llu,\"meta\":{\"x\":1}}", graph_uid(g));
	CHECK(LG_E_BAD_ARG == post_commit(g, buf));
	lg_graph_close(g);
	t_rmtree(dir);
}

int main(void){
	g_lg = lg_new();
	CHECK(g_lg);
	differential();
	test_update_id();
	test_graph_update_id();
	/* merge */
	CHECK_STR(merged(NULL, "{\"a\":1}"), "{\"a\":1}");
	CHECK_STR(merged("{\"a\":1,\"b\":{\"x\":1}}", "{\"b\":{\"y\":2},\"c\":3}"), "{\"a\":1,\"b\":{\"x\":1,\"y\":2},\"c\":3}");
	CHECK_STR(merged("{\"a\":1}", "{\"a\":{\"z\":1}}"), "{\"a\":{\"z\":1}}");
	CHECK_STR(merged("{\"a\":{\"z\":1}}", "{\"a\":2}"), "{\"a\":2}");
	CHECK_STR(merged("[\"a\",\"b\"]", "[\"c\",\"a\"]"), "[\"a\",\"b\",\"c\"]");
	CHECK_STR(merged(NULL, "[\"b\",\"a\",\"b\"]"), "[\"a\",\"b\"]");
	CHECK_STR(merged("[2,10]", "[1,2.0]"), "[1,2,10]");
	CHECK_STR(merged("[1]", "[\"a\"]"), "[1,\"a\"]");
	CHECK_STR(merged("[true,\"z\"]", "[null,2,1.0,\"a\",false]"), "[null,false,true,1.0,2,\"a\",\"z\"]");
	CHECK_STR(merged("[1,2]", "[true]"), "[true,1,2]");
	CHECK_STR(merged("[true]", "[false,true]"), "[false,true]");
	CHECK_STR(merged("[null]", "[null,null]"), "[null]");
	CHECK_STR(merged("[null]", "[1]"), "[null,1]");
	CHECK_STR(merged("\"x\"", "[\"b\"]"), "[\"b\"]");
	CHECK_STR(merged("[\"a\"]", "\"s\""), "\"s\"");
	CHECK_STR(merged("{\"k\":[\"b\"]}", "{\"k\":[\"a\"]}"), "{\"k\":[\"a\",\"b\"]}");
	CHECK_STR(merged(NULL, "[]"), "[]");
	CHECK_STR(merged("[\"a\"]", "[]"), "[\"a\"]");
	CHECK_STR(merged(NULL, "null"), "null");
	{
		uint8_t *m;
		size_t mn;
		CHECK(LG_E_BAD_ARG == lg_value_merge(NULL, NULL, 0, "\xfa" "1", 2, &m, &mn));
	}

	char dir[] = "/tmp/lg-ingest-XXXXXX", path[256];
	t_tmpdir(dir);
	snprintf(path, sizeof path, "%s/g.db", dir);
	lg_graph_t g = t_open(g_lg, path, LG_OPEN_CREATE, NULL);
	CHECK(g);
	lg_graph_txn_t t = t_begin(g, NULL, 0);
	CHECK(t);

	/* creation body */
	CHECK(0 == ingest(t, "{\"meta\":{\"title\":\"x\",\"tags\":[\"b\"]},\"nodes\":[{\"type\":\"foo\",\"value\":\"a\",\"color\":\"red\"}]}", 1));
	CHECK(0 == lg_graph_txn_commit(t));

	t = t_begin(g, NULL, 0);
	CHECK(t);
	CHECK_STR(render(t, lg_graph_get(t, "meta", 4, 0)), "{\"title\":\"x\",\"tags\":[\"b\"]}");
	CHECK_STR(render(t, lg_graph_get(t, "title", 5, 0)), "-");
	lg_node_t *a = node(t, "\"foo\"", "\"a\"");
	CHECK_STR(np(t, a, "color"), "\"red\"");

	/* merge into existing: meta and node properties; $depth is client-settable, other names stay properties */
	CHECK(0 == ingest(t, "{\"meta\":{\"tags\":[\"a\"]},\"nodes\":[{\"type\":\"foo\",\"value\":\"a\",\"color\":\"blue\","
	                     "\"$depth\":7,\"seed\":1,\"depth\":2,\"edge_count\":3,\"opts\":{\"x\":1}}]}", 0));
	CHECK_STR(render(t, lg_graph_get(t, "meta", 4, 0)), "{\"title\":\"x\",\"tags\":[\"a\",\"b\"]}");
	CHECK_STR(np(t, a, "color"), "\"blue\"");
	CHECK_STR(np(t, a, "$depth"), "7");
	CHECK_STR(np(t, a, "seed"), "1");
	CHECK_STR(np(t, a, "depth"), "2");
	CHECK_STR(np(t, a, "edge_count"), "3");
	/* lazy read-only fields are ignored, so a record read from lg can be posted back */
	CHECK(0 == ingest(t, "{\"nodes\":[{\"type\":\"foo\",\"value\":\"a\",\"$edge_count\":3,\"$neighbors\":{},\"$inbound_count\":1}]}", 0));
	CHECK_STR(np(t, a, "$edge_count"), "-");
	/* $depth is node-only and $cost edge-only, and both must be non-negative numbers: anything else is refused (BAD_ARG) */
	CHECK(LG_E_BAD_ARG == ingest(t, "{\"nodes\":[{\"type\":\"foo\",\"value\":\"a\",\"$depth\":-1}]}", 0));
	CHECK(msg_has("$depth must be a non-negative number"));
	CHECK(LG_E_BAD_ARG == ingest(t, "{\"nodes\":[{\"type\":\"foo\",\"value\":\"a\",\"$depth\":\"3\"}]}", 0));
	CHECK(LG_E_BAD_ARG == ingest(t, "{\"nodes\":[{\"type\":\"foo\",\"value\":\"a\",\"$depth\":null}]}", 0));
	CHECK(LG_E_BAD_ARG == ingest(t, "{\"nodes\":[{\"type\":\"foo\",\"value\":\"a\",\"$depth\":[1]}]}", 0));
	CHECK(LG_E_BAD_ARG == ingest(t, "{\"nodes\":[{\"type\":\"foo\",\"value\":\"a\",\"$cost\":1}]}", 0));
	CHECK(msg_has("$cost belongs on edges"));
	CHECK(LG_E_BAD_ARG == ingest(t, "{\"edges\":[{\"type\":\"foo\",\"$depth\":1,\"$src\":{\"type\":\"foo\",\"value\":\"a\"},\"$tgt\":{\"type\":\"foo\",\"value\":\"a\"}}]}", 0));
	CHECK(LG_E_BAD_ARG == ingest(t, "{\"edges\":[{\"type\":\"foo\",\"$cost\":-0.5,\"$src\":{\"type\":\"foo\",\"value\":\"a\"},\"$tgt\":{\"type\":\"foo\",\"value\":\"a\"}}]}", 0));
	CHECK(LG_E_BAD_ARG == ingest(t, "{\"edges\":[{\"type\":\"foo\",\"$cost\":\"cheap\",\"$src\":{\"type\":\"foo\",\"value\":\"a\"},\"$tgt\":{\"type\":\"foo\",\"value\":\"a\"}}]}", 0));
	/* a body member that means nothing is refused rather than dropped, and nothing in the body is applied */
	CHECK(LG_E_BAD_ARG == ingest(t, "{\"nodes\":[{\"type\":\"foo\",\"value\":\"unk\"}],\"node\":[]}", 0));
	CHECK(LG_E_BAD_ARG == ingest(t, "{\"nodes\":[],\"state\":\"done\"}", 0));
	CHECK(msg_has("unknown member"));
	CHECK(0 == lg_graph_txn_error(t));
	CHECK_STR(np(t, a, "$depth"), "7");
	/* $last_modified is system-managed: ignored on input */
	CHECK(0 == ingest(t, "{\"nodes\":[{\"type\":\"foo\",\"value\":\"a\",\"$last_modified\":\"x\"}]}", 0));
	CHECK(strcmp(np(t, a, "$last_modified"), "\"x\""));
	/* any other $ name is refused, and nothing is written */
	CHECK(LG_E_RESERVED_KEY == ingest(t, "{\"nodes\":[{\"type\":\"foo\",\"value\":\"a\",\"$secret\":1}]}", 0));
	CHECK(msg_has("property \"$secret\" is reserved"));
	CHECK(LG_E_BAD_ARG == ingest(t, "[1]", 0));
	CHECK(msg_has("the body must be an object"));
	CHECK(LG_E_BAD_ARG == ingest(t, "{\"adapters\":5}", 0));
	CHECK(msg_has("adapters must be an object"));
	CHECK(0 == lg_graph_txn_error(t));
	CHECK(0 == ingest(t, "{\"nodes\":[{\"type\":\"foo\",\"value\":\"a\",\"opts\":{\"y\":2}}]}", 0));
	CHECK_STR(np(t, a, "opts"), "{\"x\":1,\"y\":2}");

	/* the Test_Depth flow through the ingest path */
	CHECK(0 == ingest(t, "{\"nodes\":[{\"type\":\"foo\",\"value\":\"foo\"},{\"type\":\"foo\",\"value\":\"bar\"},{\"type\":\"foo\",\"value\":\"baz\"}],"
	                     "\"edges\":[{\"type\":\"foo\",\"$cost\":1,\"$src\":{\"type\":\"foo\",\"value\":\"foo\"},\"$tgt\":{\"type\":\"foo\",\"value\":\"bar\"}},"
	                     "{\"type\":\"foo\",\"$cost\":2,\"$src\":{\"type\":\"foo\",\"value\":\"bar\"},\"$tgt\":{\"type\":\"foo\",\"value\":\"baz\"}}]}", 0));
	CHECK(0 == lg_graph_txn_derive(t));
	lg_node_t *foo = node(t, "\"foo\"", "\"foo\""), *bar = node(t, "\"foo\"", "\"bar\""), *baz = node(t, "\"foo\"", "\"baz\"");
	CHECK_STR(np(t, foo, "$depth"), "-");
	CHECK(0 == ingest(t, "{\"nodes\":[{\"type\":\"foo\",\"value\":\"foo\",\"$depth\":0}]}", 0));
	CHECK(0 == lg_graph_txn_derive(t));
	CHECK_STR(np(t, foo, "$depth"), "0");
	CHECK_STR(np(t, bar, "$depth"), "1");
	CHECK_STR(np(t, baz, "$depth"), "3");

	/* roles in meta must have the roles shape */
	CHECK(LG_E_BAD_ARG == ingest(t, "{\"config\":{\"roles\":[1]}}", 0));
	CHECK(LG_E_BAD_ARG == ingest(t, "{\"config\":{\"roles\":{\"bob\":5}}}", 0));
	CHECK(LG_E_BAD_ARG == ingest(t, "{\"config\":{\"roles\":{\"bob\":{\"r\":1}}}}", 0));
	CHECK(LG_E_BAD_ARG == ingest(t, "{\"config\":{\"roles\":\"bob\"}}", 0));
	CHECK(LG_E_BAD_ARG == ingest(t, "{\"config\":{\"roles\":{\"bob\":[1]}}}", 0));
	CHECK(0 == lg_graph_txn_error(t));
	CHECK(0 == ingest(t, "{\"config\":{\"roles\":{\"bob\":[\"r\"]}}}", 0));
	CHECK_STR(render(t, lg_graph_get(t, "$roles", 6, 0)), "{\"bob\":[\"r\"]}");
	/* the other spellings are stored as arrays */
	CHECK(0 == ingest(t, "{\"config\":{\"roles\":{\"a\":\"reader  writer\",\"b\":{\"reader\":true,\"writer\":false},\"c\":\"\",\"d\":[]}}}", 0));
	CHECK_STR(render(t, lg_graph_get(t, "$roles", 6, 0)), "{\"bob\":[\"r\"],\"a\":[\"reader\",\"writer\"],\"b\":[\"reader\"],\"c\":[],\"d\":[]}");

	/* config: roles/enabled/priority are validated and kept apart from the free-form settings and from meta */
	CHECK(LG_E_BAD_ARG == ingest(t, "{\"config\":{\"enabled\":\"no\"}}", 0));
	CHECK(LG_E_BAD_ARG == ingest(t, "{\"config\":{\"priority\":256}}", 0));
	CHECK(LG_E_BAD_ARG == ingest(t, "{\"config\":{\"priority\":-1}}", 0));
	CHECK(LG_E_BAD_ARG == ingest(t, "{\"config\":{\"priority\":1.5}}", 0));
	CHECK(LG_E_BAD_ARG == ingest(t, "{\"config\":[1]}", 0));
	CHECK(LG_E_BAD_ARG == ingest(t, "{\"meta\":[1]}", 0));
	CHECK(0 == lg_graph_txn_error(t));
	CHECK(0 == ingest(t, "{\"config\":{\"enabled\":false,\"priority\":7,\"thresh\":{\"a\":1},\"roles\":{\"z\":[\"r\"]}},\"meta\":{\"enabled\":\"meta-side\"}}", 0));
	CHECK(0 == ingest(t, "{\"config\":{\"thresh\":{\"b\":2}}}", 0));
	CHECK_STR(render(t, lg_graph_get(t, "$config", 7, 0)), "{\"thresh\":{\"a\":1,\"b\":2}}");
	CHECK_STR(render(t, lg_graph_get(t, "$enabled", 8, 0)), "false");
	CHECK_STR(render(t, lg_graph_get(t, "$priority", 9, 0)), "7");
	{
		lg_jbuf_t v = { 0 };
		CHECK(0 == lg_job_config_get(t, 0, &v));
		lg_jbuf_byte(&v, JSB_DOC_END);
		char *json;
		size_t jn;
		CHECK(0 == lg_value_decode(NULL, v.p, v.n, &json, &jn));
		CHECK(jn == strlen("{\"enabled\":false,\"priority\":7,\"paused\":false,\"audit\":true,\"roles\":{\"bob\":[\"r\"],\"a\":[\"reader\",\"writer\"],\"b\":[\"reader\"],\"c\":[],\"d\":[],\"z\":[\"r\"]},\"thresh\":{\"a\":1,\"b\":2}}")
		      && !memcmp(json, "{\"enabled\":false,\"priority\":7,\"paused\":false,\"audit\":true,\"roles\":{\"bob\":[\"r\"],\"a\":[\"reader\",\"writer\"],\"b\":[\"reader\"],\"c\":[],\"d\":[],\"z\":[\"r\"]},\"thresh\":{\"a\":1,\"b\":2}}", jn));
		lg_mem_free(json);
		free(v.p);
		lg_job_settings_t js;
		CHECK(0 == lg_job_settings_get(t, &js));
		CHECK(js.enabled == 0 && js.priority == 7);
	}

	/* '$' member names below the top level of meta and config are ordinary user data: they never reach the reserved graph
	 * properties; a top-level '$' name in either is lg's, and one it does not know is refused */
	{
		const char *roles_before = render(t, lg_graph_get(t, "$roles", 6, 0));
		char keep[512];
		snprintf(keep, sizeof keep, "%s", roles_before);
		CHECK(LG_E_RESERVED_KEY == ingest(t, "{\"meta\":{\"$roles\":{\"evil\":[\"admin\"]}}}", 0));
		CHECK(LG_E_RESERVED_KEY == ingest(t, "{\"config\":{\"$priority\":0}}", 0));
		CHECK(0 == ingest(t, "{\"meta\":{\"o\":{\"$roles\":{\"evil\":[\"admin\"]},\"$enabled\":false}},\"config\":{\"k\":{\"$priority\":0,\"$roles\":1}}}", 0));
		CHECK_STR(render(t, lg_graph_get(t, "$roles", 6, 0)), keep);
		CHECK_STR(render(t, lg_graph_get(t, "$enabled", 8, 0)), "false");
		CHECK_STR(render(t, lg_graph_get(t, "$priority", 9, 0)), "7");
		lg_jbuf_t v = { 0 };
		CHECK(0 == lg_job_meta_get(t, 0, &v));
		lg_jbuf_byte(&v, JSB_DOC_END);
		char *json;
		size_t jn;
		CHECK(0 == lg_value_decode(NULL, v.p, v.n, &json, &jn));
		CHECK(strstr(json, "evil") && !strstr(json, "bob") && !strstr(json, "priority"));
		lg_mem_free(json);
		free(v.p);
	}

	/* data-only: chains, nodes and edges and nothing else */
	CHECK(LG_E_BAD_ARG == ingest_data(t, "{\"meta\":{\"x\":1}}"));
	CHECK(msg_has("unknown member in a data write"));
	CHECK(LG_E_BAD_ARG == ingest_data(t, "{\"config\":{\"enabled\":true}}"));
	CHECK(LG_E_BAD_ARG == ingest_data(t, "{\"adapters\":{}}"));
	CHECK(LG_E_BAD_ARG == ingest_data(t, "{\"seed\":true,\"nodes\":[]}"));
	CHECK(LG_E_BAD_ARG == ingest_data(t, "{\"create\":true}"));
	/* "create" is no body member in any form, and "keys" belongs to creation only */
	CHECK(LG_E_BAD_ARG == ingest(t, "{\"create\":true}", 0));
	CHECK(LG_E_BAD_ARG == ingest(t, "{\"create\":true}", 1));
	CHECK(LG_E_BAD_ARG == ingest(t, "{\"keys\":{}}", 0));
	CHECK(0 == lg_graph_txn_error(t));
	CHECK(0 == ingest_data(t, "{\"nodes\":[{\"type\":\"foo\",\"value\":\"datum\",\"k\":1}]}"));
	{
		lg_node_t *dn = node(t, "\"foo\"", "\"datum\"");
		CHECK_STR(np(t, dn, "k"), "1");
		lg_mem_free(dn);
	}

	/* by ID */
	{
		lg_node_t *byid = node(t, "\"foo\"", "\"bar\"");
		char body[128];
		snprintf(body, sizeof body, "{\"nodes\":[{\"$ID\":%llu,\"note\":\"hi\"}]}", (unsigned long long)byid->id);
		CHECK(0 == ingest(t, body, 0));
		CHECK_STR(np(t, bar, "note"), "\"hi\"");
		CHECK(LG_E_BAD_ARG == ingest(t, "{\"nodes\":[{\"$ID\":12345678,\"note\":\"hi\"}]}", 0));
		lg_mem_free(byid);
	}

	/* chains */
	CHECK(0 == ingest(t, "{\"chains\":[[{\"type\":\"c\",\"value\":\"1\"},{\"type\":\"link\",\"w\":5},{\"type\":\"c\",\"value\":\"2\"},{\"type\":\"link\"},{\"type\":\"c\",\"value\":\"3\"}]]}", 0));
	lg_node_t *c1 = node(t, "\"c\"", "\"1\""), *c2 = node(t, "\"c\"", "\"2\""), *c3 = node(t, "\"c\"", "\"3\"");
	CHECK(c1 && c2 && c3);
	CHECK(2 == lg_graph_edges_count(t, 0) - 2);
	{
		lg_graph_iter_t it = lg_graph_node_edges_out(t, c1, 0);
		lg_entry_t *e = lg_graph_iter_next(it);
		CHECK(e && ((lg_edge_t *)e)->tgt == c2->id);
		lg_mem_free(e);
		CHECK(!lg_graph_iter_next(it));
		lg_graph_iter_close(it);
	}
	/* the default schema's node value is a string: a number is rejected */
	CHECK(LG_E_BAD_ARG == ingest(t, "{\"nodes\":[{\"type\":\"c\",\"value\":1}]}", 0));

	/* shape errors are atomic: nothing from a rejected body survives */
	size_t nodes_before = lg_graph_nodes_count(t, 0);
	CHECK(LG_E_BAD_ARG == ingest(t, "{\"nodes\":[{\"type\":\"q\",\"value\":\"ok\"},{\"type\":\"q\"}]}", 0));
	CHECK(LG_E_BAD_ARG == ingest(t, "{\"chains\":[[{\"type\":\"q\",\"value\":\"x\"},{\"type\":\"l\"}]]}", 0));
	CHECK(LG_E_BAD_ARG == ingest(t, "{\"nodes\":{}}", 0));
	CHECK(LG_E_BAD_ARG == ingest(t, "[1]", 0));
	CHECK(LG_E_BAD_ARG == ingest(t, "{\"edges\":[{\"type\":\"l\",\"$src\":{\"type\":\"q\",\"value\":\"s\"}}]}", 0));
	CHECK(lg_graph_nodes_count(t, 0) == nodes_before);
	CHECK(0 == lg_graph_txn_error(t));

	/* $ID addresses an existing entity: alone, or with the key fields it must agree with */
	{
		char buf[512];
		lg_node_t *q = node(t, "\"foo\"", "\"bar\"");
		CHECK(q);
		snprintf(buf, sizeof buf, "{\"nodes\":[{\"$ID\":%llu,\"note\":\"by id\"}]}", (unsigned long long)q->id);
		CHECK(0 == ingest(t, buf, 0));
		CHECK_STR(np(t, q, "note"), "\"by id\"");
		snprintf(buf, sizeof buf, "{\"nodes\":[{\"$ID\":%llu,\"type\":\"foo\",\"value\":\"bar\",\"note\":\"both\"}]}", (unsigned long long)q->id);
		CHECK(0 == ingest(t, buf, 0));
		CHECK_STR(np(t, q, "note"), "\"both\"");
		snprintf(buf, sizeof buf, "{\"nodes\":[{\"$ID\":%llu,\"type\":\"foo\",\"value\":\"baz\",\"note\":\"bad\"}]}", (unsigned long long)q->id);
		CHECK(LG_E_BAD_ARG == ingest(t, buf, 0));
		snprintf(buf, sizeof buf, "{\"nodes\":[{\"$ID\":%llu,\"type\":\"foo\",\"note\":\"partial\"}]}", (unsigned long long)q->id);
		CHECK(LG_E_BAD_ARG == ingest(t, buf, 0));
		CHECK(LG_E_BAD_ARG == ingest(t, "{\"nodes\":[{\"$ID\":999999,\"note\":\"x\"}]}", 0));
		CHECK(msg_has("$ID names no such node"));
		CHECK(LG_E_BAD_ARG == ingest(t, "{\"nodes\":[{\"$ID\":\"zz\",\"note\":\"x\"}]}", 0));
		/* an ID past 2^64 does not wrap onto a live one (2^64 + id would read as id), nor does a number that is not a plain integer */
		CHECK(q->id < 384);
		snprintf(buf, sizeof buf, "{\"nodes\":[{\"$ID\":18446744073709551%03llu,\"note\":\"wrapped\"}]}", (unsigned long long)(616 + q->id));
		CHECK(LG_E_BAD_ARG == ingest(t, buf, 0));
		CHECK(msg_has("$ID is not a valid ID"));
		snprintf(buf, sizeof buf, "{\"nodes\":[{\"$ID\":%llu.0,\"note\":\"x\"}]}", (unsigned long long)q->id);
		CHECK(LG_E_BAD_ARG == ingest(t, buf, 0));
		CHECK_STR(np(t, q, "note"), "\"both\"");
		CHECK(LG_E_BAD_ARG == ingest(t, "{\"nodes\":[{\"type\":\"foo\",\"note\":\"partial key, no $ID\"}]}", 0));
		/* a node ID is no edge ID */
		snprintf(buf, sizeof buf, "{\"edges\":[{\"$ID\":%llu,\"note\":\"x\"}]}", (unsigned long long)q->id);
		CHECK(LG_E_BAD_ARG == ingest(t, buf, 0));
		/* an edge by $ID, alone and with its key and endpoints */
		uint8_t *ek;
		size_t ekn;
		CHECK(0 == lg_value_encode(NULL, "\"foo\"", 5, &ek, &ekn));
		lg_keyval_t kv[2] = { { ek, ekn }, { NULL, 0 } };
		lg_edge_t *ed = lg_graph_edge_lookup(t, foo, bar, kv, 2, 0);
		CHECK(ed);
		snprintf(buf, sizeof buf, "{\"edges\":[{\"$ID\":%llu,\"note\":\"edge by id\"}]}", (unsigned long long)ed->id);
		CHECK(0 == ingest(t, buf, 0));
		CHECK(0 == strcmp(render(t, lg_graph_edge_get(t, ed, "note", 4, 0)), "\"edge by id\""));
		snprintf(buf, sizeof buf, "{\"edges\":[{\"$ID\":%llu,\"type\":\"foo\",\"note\":\"edge both\"}]}", (unsigned long long)ed->id);
		CHECK(0 == ingest(t, buf, 0));
		snprintf(buf, sizeof buf, "{\"edges\":[{\"$ID\":%llu,\"type\":\"other\",\"note\":\"bad\"}]}", (unsigned long long)ed->id);
		CHECK(LG_E_BAD_ARG == ingest(t, buf, 0));
		lg_mem_free(ek);
		lg_mem_free(ed);
		lg_mem_free(q);
	}
	/* key field names are ordinary: a schema field called ID or depth is fine, see keys */

	/* the body member "seed" is unknown and the $seed property is reserved */
	CHECK(LG_E_BAD_ARG == ingest(t, "{\"seed\":true,\"nodes\":[{\"type\":\"z\",\"value\":\"s\"}]}", 0));
	CHECK(0 == lg_graph_txn_error(t));
	CHECK(LG_E_RESERVED_KEY == ingest(t, "{\"nodes\":[{\"type\":\"z\",\"value\":\"s\",\"$seed\":true}]}", 0));
	CHECK(0 == lg_graph_txn_error(t));

	/* "$delete": [names] removes properties of a node or an edge, by key or by $ID, in any record that writes them */
	{
		CHECK(0 == ingest(t, "{\"chains\":[[{\"type\":\"u\",\"value\":\"a\",\"p\":1,\"q\":2,\"r\":3},{\"type\":\"ul\",\"w\":5,\"x\":6},{\"type\":\"u\",\"value\":\"b\"}]]}", 0));
		lg_node_t *ua = node(t, "\"u\"", "\"a\""), *ub = node(t, "\"u\"", "\"b\"");
		lg_edge_t *ue = edge_of(t, ua, ub, "\"ul\"");
		CHECK(ua && ub && ue);
		CHECK(0 == ingest(t, "{\"nodes\":[{\"type\":\"u\",\"value\":\"a\",\"$delete\":[\"p\",\"q\",\"never set\"],\"r\":4}]}", 0));
		CHECK_STR(np(t, ua, "p"), "-");
		CHECK_STR(np(t, ua, "q"), "-");
		CHECK_STR(np(t, ua, "r"), "4");
		CHECK(0 == ingest(t, "{\"edges\":[{\"type\":\"ul\",\"$src\":{\"type\":\"u\",\"value\":\"a\"},\"$tgt\":{\"type\":\"u\",\"value\":\"b\"},\"$delete\":[\"x\"]}]}", 0));
		CHECK_STR(render(t, lg_graph_edge_get(t, ue, "x", 1, 0)), "-");
		CHECK_STR(render(t, lg_graph_edge_get(t, ue, "w", 1, 0)), "5");
		/* a chain's records take it too, and an empty list changes nothing */
		CHECK(0 == ingest(t, "{\"chains\":[[{\"type\":\"u\",\"value\":\"a\",\"$delete\":[\"r\"]},{\"type\":\"ul\",\"$delete\":[]},{\"type\":\"u\",\"value\":\"b\"}]]}", 0));
		CHECK_STR(np(t, ua, "r"), "-");
		CHECK_STR(render(t, lg_graph_edge_get(t, ue, "w", 1, 0)), "5");
		/* refused: not an array, not names, lg's own names, key fields, a name the record also sets; nothing is applied */
		CHECK(0 == ingest(t, "{\"nodes\":[{\"type\":\"u\",\"value\":\"a\",\"keep\":1}]}", 0));
		CHECK(LG_E_BAD_ARG == ingest(t, "{\"nodes\":[{\"type\":\"u\",\"value\":\"a\",\"$delete\":\"keep\"}]}", 0));
		CHECK(LG_E_BAD_ARG == ingest(t, "{\"nodes\":[{\"type\":\"u\",\"value\":\"a\",\"$delete\":[1]}]}", 0));
		CHECK(LG_E_RESERVED_KEY == ingest(t, "{\"nodes\":[{\"type\":\"u\",\"value\":\"a\",\"$delete\":[\"keep\",\"$depth\"]}]}", 0));
		CHECK(LG_E_BAD_ARG == ingest(t, "{\"nodes\":[{\"type\":\"u\",\"value\":\"a\",\"$delete\":[\"type\"]}]}", 0));
		CHECK(msg_has("key field"));
		CHECK(LG_E_BAD_ARG == ingest(t, "{\"nodes\":[{\"type\":\"u\",\"value\":\"a\",\"keep\":2,\"$delete\":[\"keep\"]}]}", 0));
		CHECK(msg_has("both set and named"));
		CHECK_STR(np(t, ua, "keep"), "1");
		CHECK(0 == lg_graph_txn_error(t));

		/* a path removes an object member at any depth, or an entry of a set when its last element is one; what is not there is left alone */
		CHECK(0 == ingest(t, "{\"nodes\":[{\"type\":\"u\",\"value\":\"a\",\"cfg\":{\"a\":{\"x\":1,\"y\":2},\"z\":[1,2,\"s\",null,true]},\"tags\":[\"a\",\"b\",\"c\"]}]}", 0));
		CHECK_STR(np(t, ua, "cfg"), "{\"a\":{\"x\":1,\"y\":2},\"z\":[null,true,1,2,\"s\"]}");
		CHECK(0 == ingest(t, "{\"nodes\":[{\"type\":\"u\",\"value\":\"a\",\"$delete\":[[\"cfg\",\"a\",\"x\"],[\"tags\",\"b\"]]}]}", 0));
		CHECK_STR(np(t, ua, "cfg"), "{\"a\":{\"y\":2},\"z\":[null,true,1,2,\"s\"]}");
		CHECK_STR(np(t, ua, "tags"), "[\"a\",\"c\"]");
		CHECK(0 == ingest(t, "{\"nodes\":[{\"type\":\"u\",\"value\":\"a\",\"$delete\":[[\"cfg\",\"z\",2.0],[\"cfg\",\"z\",null],[\"cfg\",\"z\",true],[\"cfg\",\"z\",\"s\"]]}]}", 0));
		CHECK_STR(np(t, ua, "cfg"), "{\"a\":{\"y\":2},\"z\":[1]}");
		CHECK(0 == ingest(t, "{\"nodes\":[{\"type\":\"u\",\"value\":\"a\",\"$delete\":[[\"cfg\",\"nope\",\"x\"],[\"cfg\",\"a\",\"x\",\"deeper\"],[\"cfg\",\"z\",\"1\"],[\"cfg\",\"z\",\"a\"],"
		                     "[\"tags\",\"zzz\"],[\"tags\",5],[\"tags\",\"a\",\"c\"],[\"never\",\"x\"],[\"r\"]]}]}", 0));
		CHECK_STR(np(t, ua, "cfg"), "{\"a\":{\"y\":2},\"z\":[1]}");
		CHECK_STR(np(t, ua, "tags"), "[\"a\",\"c\"]");
		/* an emptied container stays; a bare name or a one-element path removes the whole property */
		CHECK(0 == ingest(t, "{\"nodes\":[{\"type\":\"u\",\"value\":\"a\",\"$delete\":[[\"cfg\",\"a\",\"y\"],[\"cfg\",\"z\",1],[\"tags\",\"a\"],[\"tags\",\"c\"]]}]}", 0));
		CHECK_STR(np(t, ua, "cfg"), "{\"a\":{},\"z\":[]}");
		CHECK_STR(np(t, ua, "tags"), "[]");
		CHECK(0 == ingest(t, "{\"nodes\":[{\"type\":\"u\",\"value\":\"a\",\"$delete\":[[\"cfg\"],\"tags\"]}]}", 0));
		CHECK_STR(np(t, ua, "cfg"), "-");
		CHECK_STR(np(t, ua, "tags"), "-");
		/* only a property's own name is policed: '$' inside a value, as a member name or a set entry, is data and can be removed */
		CHECK(0 == ingest(t, "{\"nodes\":[{\"type\":\"u\",\"value\":\"a\",\"dl\":{\"$x\":1,\"y\":{\"$z\":[\"$s\"]}}}]}", 0));
		CHECK_STR(np(t, ua, "dl"), "{\"$x\":1,\"y\":{\"$z\":[\"$s\"]}}");
		CHECK(0 == ingest(t, "{\"nodes\":[{\"type\":\"u\",\"value\":\"a\",\"$delete\":[[\"dl\",\"$x\"],[\"dl\",\"y\",\"$z\",\"$s\"]]}]}", 0));
		CHECK_STR(np(t, ua, "dl"), "{\"y\":{\"$z\":[]}}");
		CHECK(0 == ingest(t, "{\"nodes\":[{\"type\":\"u\",\"value\":\"a\",\"$delete\":[\"dl\"]}]}", 0));
		/* edges take paths too */
		CHECK(0 == ingest(t, "{\"edges\":[{\"type\":\"ul\",\"$src\":{\"type\":\"u\",\"value\":\"a\"},\"$tgt\":{\"type\":\"u\",\"value\":\"b\"},\"o\":{\"m\":1,\"n\":2}}]}", 0));
		CHECK(0 == ingest(t, "{\"edges\":[{\"type\":\"ul\",\"$src\":{\"type\":\"u\",\"value\":\"a\"},\"$tgt\":{\"type\":\"u\",\"value\":\"b\"},\"$delete\":[[\"o\",\"m\"]]}]}", 0));
		CHECK_STR(render(t, lg_graph_edge_get(t, ue, "o", 1, 0)), "{\"n\":2}");
		/* refused: a bad path, a path into a key field or a lg name, one whose property the record also sets; nothing is applied */
		CHECK(0 == ingest(t, "{\"nodes\":[{\"type\":\"u\",\"value\":\"a\",\"cfg\":{\"k\":1}}]}", 0));
		CHECK(LG_E_BAD_ARG == ingest(t, "{\"nodes\":[{\"type\":\"u\",\"value\":\"a\",\"$delete\":[[\"cfg\",\"k\"],[]]}]}", 0));
		CHECK(LG_E_BAD_ARG == ingest(t, "{\"nodes\":[{\"type\":\"u\",\"value\":\"a\",\"$delete\":[[\"cfg\",\"k\"],[1,\"k\"]]}]}", 0));
		CHECK(LG_E_BAD_ARG == ingest(t, "{\"nodes\":[{\"type\":\"u\",\"value\":\"a\",\"$delete\":[[\"cfg\",1,\"k\"]]}]}", 0));
		CHECK(LG_E_BAD_ARG == ingest(t, "{\"nodes\":[{\"type\":\"u\",\"value\":\"a\",\"$delete\":[[\"cfg\",[\"k\"]]]}]}", 0));
		CHECK(LG_E_BAD_ARG == ingest(t, "{\"nodes\":[{\"type\":\"u\",\"value\":\"a\",\"$delete\":[[\"cfg\",{}]]}]}", 0));
		CHECK(LG_E_BAD_ARG == ingest(t, "{\"nodes\":[{\"type\":\"u\",\"value\":\"a\",\"$delete\":[[\"type\",\"x\"]]}]}", 0));
		CHECK(LG_E_BAD_ARG == ingest(t, "{\"nodes\":[{\"type\":\"u\",\"value\":\"a\",\"cfg\":{\"j\":1},\"$delete\":[[\"cfg\",\"k\"]]}]}", 0));
		CHECK(LG_E_RESERVED_KEY == ingest(t, "{\"nodes\":[{\"type\":\"u\",\"value\":\"a\",\"$delete\":[[\"cfg\",\"k\"],[\"$depth\",\"x\"]]}]}", 0));
		CHECK_STR(np(t, ua, "cfg"), "{\"k\":1}");
		CHECK(0 == lg_graph_txn_error(t));
		lg_mem_free(ue); lg_mem_free(ub); lg_mem_free(ua);
	}

	/* "$delete": true deletes the node or edge a record of nodes or edges names; a node takes its edges with it */
	{
		char buf[512];
		CHECK(0 == ingest(t, "{\"chains\":[[{\"type\":\"d\",\"value\":\"a\",\"p\":1},{\"type\":\"dl\"},{\"type\":\"d\",\"value\":\"b\"},{\"type\":\"dl\"},{\"type\":\"d\",\"value\":\"c\"}]]}", 0));
		lg_node_t *da = node(t, "\"d\"", "\"a\""), *db = node(t, "\"d\"", "\"b\""), *dc = node(t, "\"d\"", "\"c\"");
		lg_edge_t *ab = edge_of(t, da, db, "\"dl\""), *bc = edge_of(t, db, dc, "\"dl\"");
		CHECK(da && db && dc && ab && bc);
		const size_t nodes0 = lg_graph_nodes_count(t, 0), edges0 = lg_graph_edges_count(t, 0);

		/* an edge by key, naming its endpoints by key; a key or an edge that names nothing is no error and creates nothing */
		CHECK(0 == ingest(t, "{\"edges\":[{\"type\":\"dl\",\"$src\":{\"type\":\"d\",\"value\":\"a\"},\"$tgt\":{\"type\":\"d\",\"value\":\"b\"},\"$delete\":true}]}", 0));
		lg_edge_t *gone = edge_of(t, da, db, "\"dl\"");
		CHECK(!gone);
		CHECK(lg_graph_edges_count(t, 0) == edges0 - 1 && lg_graph_nodes_count(t, 0) == nodes0);
		CHECK(0 == ingest(t, "{\"edges\":[{\"type\":\"dl\",\"$src\":{\"type\":\"d\",\"value\":\"a\"},\"$tgt\":{\"type\":\"d\",\"value\":\"b\"},\"$delete\":true},"
		                     "{\"type\":\"dl\",\"$src\":{\"type\":\"d\",\"value\":\"nobody\"},\"$tgt\":{\"type\":\"d\",\"value\":\"b\"},\"$delete\":true}],"
		                     "\"nodes\":[{\"type\":\"d\",\"value\":\"nope\",\"$delete\":true}]}", 0));
		CHECK(lg_graph_edges_count(t, 0) == edges0 - 1 && lg_graph_nodes_count(t, 0) == nodes0);
		CHECK(!node(t, "\"d\"", "\"nope\"") && !node(t, "\"d\"", "\"nobody\""));

		/* a node by key takes its edges and properties; naming it again creates a new, empty one */
		CHECK(0 == ingest(t, "{\"nodes\":[{\"type\":\"d\",\"value\":\"c\",\"$delete\":true}]}", 0));
		CHECK(!node(t, "\"d\"", "\"c\"") && !edge_of(t, db, dc, "\"dl\""));
		CHECK(lg_graph_edges_count(t, 0) == edges0 - 2 && lg_graph_nodes_count(t, 0) == nodes0 - 1);
		CHECK(0 == ingest(t, "{\"nodes\":[{\"type\":\"d\",\"value\":\"c\"}]}", 0));
		lg_node_t *dc2 = node(t, "\"d\"", "\"c\"");
		CHECK(dc2 && dc2->id != dc->id);
		CHECK_STR(np(t, dc2, "p"), "-");

		/* by $ID, which may come with the key fields; one body can delete a node and its edge, whatever the order */
		CHECK(0 == ingest(t, "{\"edges\":[{\"type\":\"dl2\",\"$src\":{\"type\":\"d\",\"value\":\"b\"},\"$tgt\":{\"type\":\"d\",\"value\":\"c\"}}]}", 0));
		lg_edge_t *be = edge_of(t, db, dc2, "\"dl2\"");
		CHECK(be);
		snprintf(buf, sizeof buf, "{\"nodes\":[{\"$ID\":%llu,\"type\":\"d\",\"value\":\"b\",\"$delete\":true}],\"edges\":[{\"$ID\":%llu,\"$delete\":true}]}",
		         (unsigned long long)db->id, (unsigned long long)be->id);
		CHECK(0 == ingest(t, buf, 0));
		CHECK(!node(t, "\"d\"", "\"b\"") && !edge_of(t, db, dc2, "\"dl2\""));
		/* an $ID of something deleted is dropped and counted, so repeating a delete by $ID is safe */
		size_t sk = 99;
		CHECK(0 == ingest_n(t, buf, &sk) && 2 == sk);

		/* deletions apply after the body's writes, so a record cannot be undone by one that follows it */
		CHECK(0 == ingest(t, "{\"nodes\":[{\"type\":\"d\",\"value\":\"w1\",\"k\":1},{\"type\":\"d\",\"value\":\"w1\",\"$delete\":true},"
		                     "{\"type\":\"d\",\"value\":\"w2\",\"$delete\":true},{\"type\":\"d\",\"value\":\"w2\",\"k\":1}]}", 0));
		CHECK(!node(t, "\"d\"", "\"w1\"") && !node(t, "\"d\"", "\"w2\""));

		/* "$delete": false is no deletion; a record read back from lg carries names that are ignored */
		CHECK(0 == ingest(t, "{\"nodes\":[{\"type\":\"d\",\"value\":\"keep\",\"$delete\":false,\"k\":1}]}", 0));
		lg_node_t *keep = node(t, "\"d\"", "\"keep\"");
		CHECK_STR(np(t, keep, "k"), "1");
		snprintf(buf, sizeof buf, "{\"nodes\":[{\"$ID\":%llu,\"$last_modified\":\"x\",\"$edge_count\":0,\"type\":\"d\",\"value\":\"keep\",\"$delete\":true}]}",
		         (unsigned long long)keep->id);
		CHECK(0 == ingest(t, buf, 0));
		CHECK(!node(t, "\"d\"", "\"keep\""));

		/* refused, and nothing of the body survives: more than the target, a $delete that is no boolean, a $delete inside a
		 * chain or an endpoint, a key that disagrees with its $ID, an unknown $ID */
		CHECK(0 == ingest(t, "{\"nodes\":[{\"type\":\"d\",\"value\":\"x\",\"k\":1}]}", 0));
		lg_node_t *dx = node(t, "\"d\"", "\"x\"");
		CHECK(dx);
		const size_t nodes1 = lg_graph_nodes_count(t, 0);
		CHECK(LG_E_BAD_ARG == ingest(t, "{\"nodes\":[{\"type\":\"d\",\"value\":\"fresh\"},{\"type\":\"d\",\"value\":\"x\",\"k\":2,\"$delete\":true}]}", 0));
		CHECK(msg_has("may name its target only"));
		CHECK(LG_E_BAD_ARG == ingest(t, "{\"nodes\":[{\"type\":\"d\",\"value\":\"x\",\"$delete\":\"yes\"}]}", 0));
		CHECK(msg_has("true, false or a list"));
		CHECK(LG_E_BAD_ARG == ingest(t, "{\"nodes\":[{\"type\":\"d\",\"value\":\"x\",\"$delete\":1}]}", 0));
		CHECK(LG_E_BAD_ARG == ingest(t, "{\"chains\":[[{\"type\":\"d\",\"value\":\"x\",\"$delete\":true}]]}", 0));
		CHECK(msg_has("not to a chain"));
		CHECK(LG_E_BAD_ARG == ingest(t, "{\"edges\":[{\"type\":\"dl\",\"$src\":{\"type\":\"d\",\"value\":\"x\",\"$delete\":true},\"$tgt\":{\"type\":\"d\",\"value\":\"x\"}}]}", 0));
		CHECK(LG_E_BAD_ARG == ingest(t, "{\"edges\":[{\"type\":\"dl\",\"$src\":{\"type\":\"d\",\"value\":\"x\",\"$delete\":true},\"$tgt\":{\"type\":\"d\",\"value\":\"x\"},\"$delete\":true}]}", 0));
		CHECK(msg_has("not on its $src"));
		CHECK(LG_E_BAD_ARG == ingest(t, "{\"edges\":[{\"type\":\"dl\",\"$src\":{\"type\":\"d\",\"value\":\"x\",\"k\":1},\"$tgt\":{\"type\":\"d\",\"value\":\"x\"},\"$delete\":true}]}", 0));
		CHECK(LG_E_BAD_ARG == ingest(t, "{\"edges\":[{\"type\":\"dl\",\"$delete\":true}]}", 0));
		snprintf(buf, sizeof buf, "{\"nodes\":[{\"$ID\":%llu,\"type\":\"d\",\"value\":\"other\",\"$delete\":true}]}", (unsigned long long)dx->id);
		CHECK(LG_E_BAD_ARG == ingest(t, buf, 0));
		CHECK(LG_E_BAD_ARG == ingest(t, "{\"nodes\":[{\"type\":\"d\",\"value\":\"fresh\"},{\"$ID\":99999999,\"$delete\":true}]}", 0));
		CHECK(lg_graph_nodes_count(t, 0) == nodes1 && !node(t, "\"d\"", "\"fresh\""));
		CHECK_STR(np(t, dx, "k"), "1");
		CHECK(0 == lg_graph_txn_error(t));
		lg_mem_free(dx); lg_mem_free(keep); lg_mem_free(be); lg_mem_free(dc2); lg_mem_free(bc); lg_mem_free(ab);
		lg_mem_free(dc); lg_mem_free(db); lg_mem_free(da);
	}
	/* a record that names a deleted node or edge by $ID is dropped whole and counted; a key writes it anew */
	{
		char buf[512];
		size_t sk;
		CHECK(0 == ingest(t, "{\"chains\":[[{\"type\":\"x\",\"value\":\"p\"},{\"type\":\"xl\"},{\"type\":\"x\",\"value\":\"q\"},{\"type\":\"xl\"},{\"type\":\"x\",\"value\":\"r\"}]]}", 0));
		lg_node_t *xp = node(t, "\"x\"", "\"p\""), *xq = node(t, "\"x\"", "\"q\"");
		lg_edge_t *pq = edge_of(t, xp, xq, "\"xl\"");
		CHECK(xp && xq && pq);
		const uint64_t qid = xq->id, eid = pq->id;
		CHECK(0 == ingest(t, "{\"nodes\":[{\"type\":\"x\",\"value\":\"q\",\"$delete\":true}]}", 0));
		const size_t nodes0 = lg_graph_nodes_count(t, 0), edges0 = lg_graph_edges_count(t, 0);
#define SKIPPED(n, ...) do{ snprintf(buf, sizeof buf, __VA_ARGS__); sk = 99; CHECK(0 == ingest_n(t, buf, &sk) && (n) == sk); }while(0)
		/* by $ID alone, with its key fields, or with a property list to remove: nothing is written, nothing comes back */
		SKIPPED(1, "{\"nodes\":[{\"$ID\":%llu,\"k\":1}]}", (unsigned long long)qid);
		SKIPPED(1, "{\"nodes\":[{\"$ID\":%llu,\"type\":\"x\",\"value\":\"q\",\"k\":1}]}", (unsigned long long)qid);
		SKIPPED(1, "{\"nodes\":[{\"$ID\":%llu,\"$delete\":[\"k\"]}]}", (unsigned long long)qid);
		/* the edge the node's deletion took with it */
		SKIPPED(1, "{\"edges\":[{\"$ID\":%llu,\"w\":1}]}", (unsigned long long)eid);
		CHECK(!node(t, "\"x\"", "\"q\"") && lg_graph_nodes_count(t, 0) == nodes0 && lg_graph_edges_count(t, 0) == edges0);
		/* the rest of the body still applies */
		SKIPPED(1, "{\"nodes\":[{\"$ID\":%llu,\"k\":1},{\"type\":\"x\",\"value\":\"fresh\"}]}", (unsigned long long)qid);
		lg_node_t *fresh = node(t, "\"x\"", "\"fresh\"");
		CHECK(fresh);
		lg_mem_free(fresh);
		/* a chain, or an edge whose $src or $tgt names one, is dropped before any of it is written */
		SKIPPED(1, "{\"chains\":[[{\"type\":\"x\",\"value\":\"c1\"},{\"type\":\"xl\"},{\"$ID\":%llu}]]}", (unsigned long long)qid);
		SKIPPED(1, "{\"chains\":[[{\"$ID\":%llu},{\"type\":\"xl\"},{\"type\":\"x\",\"value\":\"c2\"}]]}", (unsigned long long)qid);
		SKIPPED(1, "{\"edges\":[{\"type\":\"xl\",\"$src\":{\"$ID\":%llu},\"$tgt\":{\"type\":\"x\",\"value\":\"t1\"}}]}", (unsigned long long)qid);
		SKIPPED(1, "{\"edges\":[{\"type\":\"xl\",\"$src\":{\"type\":\"x\",\"value\":\"t2\"},\"$tgt\":{\"$ID\":%llu}}]}", (unsigned long long)qid);
		CHECK(!node(t, "\"x\"", "\"c1\"") && !node(t, "\"x\"", "\"c2\"") && !node(t, "\"x\"", "\"t1\"") && !node(t, "\"x\"", "\"t2\""));
		SKIPPED(0, "{\"nodes\":[{\"type\":\"x\",\"value\":\"fresh\"}]}");
		/* by key it is simply written again, as a new node without the old properties */
		SKIPPED(0, "{\"nodes\":[{\"type\":\"x\",\"value\":\"q\"}]}");
		lg_node_t *xq2 = node(t, "\"x\"", "\"q\"");
		CHECK(xq2 && xq2->id != qid);
		/* the old $ID stays dropped; the new one works */
		SKIPPED(1, "{\"nodes\":[{\"$ID\":%llu,\"k\":1}]}", (unsigned long long)qid);
		SKIPPED(0, "{\"nodes\":[{\"$ID\":%llu,\"k\":1}]}", (unsigned long long)xq2->id);
		CHECK_STR(np(t, xq2, "k"), "1");
		/* only an ID that never named a node (or edge) of that kind is an error: a live edge as a node, a deleted edge as a node, a stranger */
		CHECK(0 == ingest(t, "{\"chains\":[[{\"type\":\"x\",\"value\":\"p\"},{\"type\":\"xl\"},{\"type\":\"x\",\"value\":\"r\"}]]}", 0));
		lg_node_t *xr = node(t, "\"x\"", "\"r\"");
		lg_edge_t *pr = edge_of(t, xp, xr, "\"xl\"");
		CHECK(xr && pr);
		snprintf(buf, sizeof buf, "{\"nodes\":[{\"$ID\":%llu,\"k\":1}]}", (unsigned long long)pr->id);
		CHECK(LG_E_BAD_ARG == ingest(t, buf, 0));
		snprintf(buf, sizeof buf, "{\"nodes\":[{\"$ID\":%llu,\"k\":1}]}", (unsigned long long)eid);
		CHECK(LG_E_BAD_ARG == ingest(t, buf, 0));
		snprintf(buf, sizeof buf, "{\"edges\":[{\"$ID\":%llu,\"k\":1}]}", (unsigned long long)qid);
		CHECK(LG_E_BAD_ARG == ingest(t, buf, 0));
		CHECK(LG_E_BAD_ARG == ingest(t, "{\"nodes\":[{\"$ID\":99999999,\"k\":1}]}", 0));
		CHECK(msg_has("no such node"));
		/* a failed body reports nothing */
		sk = 99;
		CHECK(LG_E_BAD_ARG == ingest_n(t, "{\"nodes\":[{\"$ID\":99999999}]}", &sk) && 0 == sk);
#undef SKIPPED
		lg_mem_free(pr); lg_mem_free(xr); lg_mem_free(xq2); lg_mem_free(pq); lg_mem_free(xq); lg_mem_free(xp);
	}
	CHECK(0 == lg_graph_txn_commit(t));
	lg_mem_free(a); lg_mem_free(foo); lg_mem_free(bar); lg_mem_free(baz); lg_mem_free(c1); lg_mem_free(c2); lg_mem_free(c3);

	lg_graph_close(g);
	t_rmtree(dir);
	(void)enc_free;
	lg_free(g_lg);
	puts("ok");
	return 0;
}
