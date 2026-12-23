/* derived properties: depth/cost propagation and the per-job switch; the time of last change is the txn stamp. */
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#include "graph_int.h"
#include "graph_sys.h"
#include "jsb.h"
#include "idhelp.h"
#include "lg.h"
#include "db.h"

#include "opnhelp.h"
#include "check.h"
#include "tmphelp.h"

static int64_t clock_us = 1700000000123456LL; // 2023-11-14T22:13:20.123456Z
static int64_t fake_clock(void *ud){ (void)ud; return clock_us; }

static size_t J(uint8_t *b, size_t cap, const char *json){
	size_t n = jsb(b, cap, json, strlen(json), JSB_EOF, (size_t)-1);
	CHECK(n != JSB_ERROR);
	return n;
}

static lg_node_t *N(lg_graph_txn_t t, const char *name){
	lg_node_t *n = t_node_resolve(t, "t", 1, (void *)name, strlen(name));
	CHECK(n);
	return n;
}

static lg_edge_t *E(lg_graph_txn_t t, lg_node_t *s, lg_node_t *d, const char *name){
	lg_edge_t *e = t_edge_resolve(t, s, d, "t", 1, (void *)name, strlen(name));
	CHECK(e);
	return e;
}

static void setn(lg_graph_txn_t t, lg_node_t *n, const char *k, const char *json){
	uint8_t b[128];
	size_t l = J(b, sizeof b, json);
	lg_prop_t *p = lg_graph_sys_entity_key(k, strlen(k)) ? lg_graph_sys_entity_set(t, (lg_entry_t *)n, (void *)k, strlen(k), b, l)
	                                              : lg_graph_node_set(t, n, (void *)k, strlen(k), b, l);
	CHECK(p);
	lg_mem_free(p);
}

static void sete(lg_graph_txn_t t, lg_edge_t *e, const char *k, const char *json){
	uint8_t b[128];
	size_t l = J(b, sizeof b, json);
	lg_prop_t *p = lg_graph_sys_entity_key(k, strlen(k)) ? lg_graph_sys_entity_set(t, (lg_entry_t *)e, (void *)k, strlen(k), b, l)
	                                              : lg_graph_edge_set(t, e, (void *)k, strlen(k), b, l);
	CHECK(p);
	lg_mem_free(p);
}

static const char *render(lg_graph_txn_t t, lg_prop_t *p){
	static char out[256];
	if(!p)
		return "-";
	size_t vlen;
	char *v = lg_graph_string(t, p->val, &vlen);
	CHECK(v);
	size_t n = jsb(out, sizeof out - 1, v, vlen, JSB_REVERSE | JSB_EOF, (size_t)-1);
	CHECK(n != JSB_ERROR);
	out[n] = 0;
	lg_mem_free(p);
	return out;
}

static const char *getn(lg_graph_txn_t t, lg_node_t *n, const char *k){ return render(t, lg_graph_node_get(t, n, (void *)k, strlen(k), 0)); }

// the time of an entry's last change, as text
static const char *lm(lg_graph_txn_t t, lg_entry_t *e){
	static char out[LG_STAMP_TEXT];
	int64_t us = lg_graph_entry_stamp(t, e, 0);
	CHECK(us && lg_graph_stamp_text(us, out));
	return out;
}

static lg_graph_t open_graph(lg_t *lg, const char *path, unsigned flags){
	lg_graph_opts_t o = { .job_flags = flags };
	lg_graph_t g = t_open(lg, path, LG_OPEN_CREATE, &o);
	CHECK(g);
	return g;
}

int main(void){
	char dir[] = "/tmp/lg-derive-XXXXXX", path[256];
	t_tmpdir(dir);
	lg_t *lg = lg_new();
	lg_set_clock(lg, fake_clock, NULL);

	/* the Test_Depth scenario */
	snprintf(path, sizeof path, "%s/a.db", dir);
	lg_graph_t g = open_graph(lg, path, 0);
	lg_graph_txn_t t = t_begin(g, NULL, 0);
	CHECK(t);
	lg_node_t *n0 = N(t, "n0"), *n1 = N(t, "n1"), *n2 = N(t, "n2");
	lg_edge_t *e0 = E(t, n0, n1, "e0"), *e1 = E(t, n1, n2, "e1");
	sete(t, e0, "$cost", "1");
	sete(t, e1, "$cost", "2");
	CHECK(0 == lg_graph_txn_commit(t));

	t = t_begin(g, NULL, 0);
	CHECK(t);
	CHECK_STR(getn(t, n0, "$depth"), "-");
	CHECK_STR(getn(t, n1, "$depth"), "-");
	CHECK_STR(lm(t, (lg_entry_t *)n0), "2023-11-14T22:13:20.123456Z");
	CHECK_STR(lm(t, (lg_entry_t *)e0), "2023-11-14T22:13:20.123456Z");
	clock_us += 5000000;
	setn(t, n0, "$depth", "0");
	CHECK(0 == lg_graph_txn_commit(t));

	t = t_begin(g, NULL, DB_RDONLY);
	CHECK(t);
	CHECK_STR(getn(t, n0, "$depth"), "0");
	CHECK_STR(getn(t, n1, "$depth"), "1");
	CHECK_STR(getn(t, n2, "$depth"), "3");
	CHECK_STR(lm(t, (lg_entry_t *)n0), "2023-11-14T22:13:25.123456Z");
	CHECK_STR(lm(t, (lg_entry_t *)n2), "2023-11-14T22:13:25.123456Z"); /* depth was derived onto it */
	CHECK_STR(lm(t, (lg_entry_t *)e0), "2023-11-14T22:13:20.123456Z");
	/* the derived depths are records of the seed's own txn (the second), not of a txn of their own */
	CHECK(lg_graph_node_update_id(t, n0, 0) == 2);
	CHECK(lg_graph_node_update_id(t, n1, 0) == 2);
	CHECK(lg_graph_node_update_id(t, n2, 0) == 2);
	CHECK(lg_graph_edge_update_id(t, e0, 0) == 1);
	CHECK(lg_graph_txn_next_id(t) == 3);
	lg_graph_txn_abort(t);

	/* shortcut edge lowers depths; non-number, negative and higher costs are ignored */
	clock_us += 1000000;
	t = t_begin(g, NULL, 0);
	CHECK(t);
	lg_edge_t *e2 = E(t, n0, n2, "e2");
	sete(t, e2, "$cost", "1.5");
	lg_edge_t *e3 = E(t, n0, n1, "e3");
	sete(t, e3, "$cost", "\"cheap\"");
	lg_edge_t *e4 = E(t, n0, n1, "e4");
	sete(t, e4, "$cost", "-5");
	lg_edge_t *e5 = E(t, n0, n1, "e5");
	sete(t, e5, "$cost", "9");
	CHECK(0 == lg_graph_txn_commit(t));
	t = t_begin(g, NULL, DB_RDONLY);
	CHECK(t);
	CHECK_STR(getn(t, n1, "$depth"), "1");
	CHECK_STR(getn(t, n2, "$depth"), "1.5");
	lg_graph_txn_abort(t);

	/* lowering a cost cascades; raising it does not raise depths back */
	t = t_begin(g, NULL, 0);
	CHECK(t);
	sete(t, e2, "$cost", "0.25");
	CHECK(0 == lg_graph_txn_commit(t));
	t = t_begin(g, NULL, 0);
	CHECK(t);
	CHECK_STR(getn(t, n2, "$depth"), "0.25");
	sete(t, e2, "$cost", "50");
	CHECK(0 == lg_graph_txn_commit(t));
	t = t_begin(g, NULL, DB_RDONLY);
	CHECK(t);
	CHECK_STR(getn(t, n2, "$depth"), "0.25");
	lg_graph_txn_abort(t);

	/* a cycle of zero-cost edges terminates; later seed far from the first still gets depth 0 */
	t = t_begin(g, NULL, 0);
	CHECK(t);
	lg_node_t *a = N(t, "a"), *b = N(t, "b");
	lg_edge_t *ab = E(t, a, b, "ab"), *ba = E(t, b, a, "ba");
	sete(t, ab, "$cost", "0");
	sete(t, ba, "$cost", "0");
	setn(t, a, "$depth", "0"); /* triggers on presence, as the Python did */
	CHECK(0 == lg_graph_txn_commit(t));
	t = t_begin(g, NULL, DB_RDONLY);
	CHECK(t);
	CHECK_STR(getn(t, a, "$depth"), "0");
	CHECK_STR(getn(t, b, "$depth"), "0");
	lg_graph_txn_abort(t);

	/* an edge without a cost carries no depth (no implicit cost); a client-set depth propagates, is overwritable, and
	 * propagation only ever lowers a neighbor */
	t = t_begin(g, NULL, 0);
	CHECK(t);
	lg_node_t *p = N(t, "p"), *q = N(t, "q"), *r = N(t, "r");
	lg_edge_t *pq = E(t, p, q, "pq"), *qr = E(t, q, r, "qr");
	sete(t, qr, "$cost", "1");
	setn(t, p, "$depth", "5");
	CHECK(0 == lg_graph_txn_commit(t));
	t = t_begin(g, NULL, 0);
	CHECK(t);
	CHECK_STR(getn(t, q, "$depth"), "-");
	setn(t, q, "$depth", "2");
	CHECK(0 == lg_graph_txn_commit(t));
	t = t_begin(g, NULL, 0);
	CHECK(t);
	CHECK_STR(getn(t, r, "$depth"), "3");
	setn(t, q, "$depth", "10");
	CHECK(0 == lg_graph_txn_commit(t));
	t = t_begin(g, NULL, 0);
	CHECK(t);
	CHECK_STR(getn(t, q, "$depth"), "10");
	CHECK_STR(getn(t, r, "$depth"), "3");
	setn(t, q, "$depth", "1");
	CHECK(0 == lg_graph_txn_commit(t));
	t = t_begin(g, NULL, DB_RDONLY);
	CHECK(t);
	CHECK_STR(getn(t, r, "$depth"), "2");
	CHECK_STR(getn(t, p, "$depth"), "5");
	lg_graph_txn_abort(t);

	/* no changes, no new versions: a rewrite of the same seed adds nothing to the log, so it takes no txn id either */
	t = t_begin(g, NULL, 0);
	CHECK(t);
	lg_logid_t before = lg_graph_log_next_id(t);
	lg_txnid_t next = lg_graph_txn_next_id(t);
	setn(t, a, "$depth", "0");
	CHECK(0 == lg_graph_txn_derive(t));
	CHECK(lg_graph_log_next_id(t) == before);
	CHECK(0 == lg_graph_txn_commit(t));
	t = t_begin(g, NULL, DB_RDONLY);
	CHECK(t);
	CHECK(lg_graph_txn_next_id(t) == next);
	lg_graph_txn_abort(t);

	/* an aborted txn leaves nothing behind */
	t = t_begin(g, NULL, 0);
	CHECK(t);
	lg_node_t *z = N(t, "z");
	setn(t, z, "$depth", "0");
	CHECK(0 == lg_graph_txn_derive(t));
	CHECK_STR(getn(t, z, "$depth"), "0");
	lg_graph_txn_abort(t);
	t = t_begin(g, NULL, DB_RDONLY);
	CHECK(t);
	CHECK(!t_node_lookup(t, "t", 1, "z", 1, 0));
	lg_graph_txn_abort(t);

	/* nested commits defer to the outermost commit */
	t = t_begin(g, NULL, 0);
	CHECK(t);
	lg_graph_txn_t sub = t_begin(g, t, 0);
	CHECK(sub);
	lg_node_t *c = N(sub, "c");
	setn(sub, c, "$depth", "0");
	CHECK(0 == lg_graph_txn_commit(sub));
	CHECK(0 == lg_graph_txn_commit(t));
	t = t_begin(g, NULL, DB_RDONLY);
	CHECK(t);
	CHECK(0 == strcmp(getn(t, c, "$depth"), "0"));
	CHECK_STR(lm(t, (lg_entry_t *)c), "2023-11-14T22:13:26.123456Z");
	lg_graph_txn_abort(t);
	lg_mem_free(n0); lg_mem_free(n1); lg_mem_free(n2); lg_mem_free(e0); lg_mem_free(e1); lg_mem_free(e2); lg_mem_free(e3); lg_mem_free(e4); lg_mem_free(e5);
	lg_mem_free(p); lg_mem_free(q); lg_mem_free(r); lg_mem_free(pq); lg_mem_free(qr);
	lg_mem_free(a); lg_mem_free(b); lg_mem_free(ab); lg_mem_free(ba); lg_mem_free(c); lg_mem_free(z);

	/* a cost written on an edge whose target is already shallower lowers the source, not the target */
	t = t_begin(g, NULL, 0);
	CHECK(t);
	lg_node_t *ls = N(t, "ls"), *lt = N(t, "lt");
	lg_edge_t *lst = E(t, ls, lt, "lst");
	setn(t, lt, "$depth", "0");
	setn(t, ls, "$depth", "7");
	CHECK(0 == lg_graph_txn_commit(t));
	t = t_begin(g, NULL, 0);
	CHECK(t);
	sete(t, lst, "$cost", "2");
	CHECK(0 == lg_graph_txn_commit(t));
	t = t_begin(g, NULL, DB_RDONLY);
	CHECK(t);
	CHECK_STR(getn(t, lt, "$depth"), "0");
	CHECK_STR(getn(t, ls, "$depth"), "2");
	lg_graph_txn_abort(t);
	lg_mem_free(ls); lg_mem_free(lt); lg_mem_free(lst);
	lg_graph_close(g);

	/* switches */
	snprintf(path, sizeof path, "%s/nd.db", dir);
	g = open_graph(lg, path, LG_JOB_NO_DEPTH);
	t = t_begin(g, NULL, 0);
	CHECK(t);
	lg_node_t *x = N(t, "x"), *xy = N(t, "xy");
	lg_edge_t *xe = E(t, x, xy, "xe");
	setn(t, x, "$depth", "0");
	CHECK(0 == lg_graph_txn_commit(t));
	t = t_begin(g, NULL, DB_RDONLY);
	CHECK(t);
	CHECK_STR(getn(t, x, "$depth"), "0");
	CHECK_STR(getn(t, xy, "$depth"), "-");
	CHECK_STR(lm(t, (lg_entry_t *)x), "2023-11-14T22:13:26.123456Z");
	CHECK(LG_E_BAD_ARG == lg_graph_txn_derive(t));
	lg_graph_txn_abort(t);
	lg_mem_free(x); lg_mem_free(xy); lg_mem_free(xe);
	lg_graph_close(g);

	/* depths that are not binary-exact are written in the shortest spelling that reads back as the same double */
	snprintf(path, sizeof path, "%s/fp.db", dir);
	g = open_graph(lg, path, 0);
	t = t_begin(g, NULL, 0);
	CHECK(t);
	lg_node_t *f0 = N(t, "f0"), *f1 = N(t, "f1"), *f2 = N(t, "f2");
	lg_edge_t *f01 = E(t, f0, f1, "f01"), *f12 = E(t, f1, f2, "f12");
	sete(t, f01, "$cost", "0.1");
	sete(t, f12, "$cost", "0.2");
	setn(t, f0, "$depth", "0");
	CHECK(0 == lg_graph_txn_commit(t));
	t = t_begin(g, NULL, DB_RDONLY);
	CHECK(t);
	CHECK_STR(getn(t, f1, "$depth"), "0.1");
	CHECK_STR(getn(t, f2, "$depth"), "0.30000000000000004");
	lg_graph_txn_abort(t);
	lg_mem_free(f0); lg_mem_free(f1); lg_mem_free(f2); lg_mem_free(f01); lg_mem_free(f12);
	lg_graph_close(g);

	/* a depth plus a cost past the largest double is that double, so the node still gets a depth; a cost spelled in more than
	 * 63 characters is a number like any other */
	snprintf(path, sizeof path, "%s/big.db", dir);
	g = open_graph(lg, path, 0);
	t = t_begin(g, NULL, 0);
	CHECK(t);
	lg_node_t *b0 = N(t, "b0"), *b1 = N(t, "b1"), *b2 = N(t, "b2");
	lg_edge_t *b01 = E(t, b0, b1, "b01"), *b12 = E(t, b1, b2, "b12");
	sete(t, b01, "$cost", "1e308");
	sete(t, b12, "$cost", "0.00000000000000000000000000000000000000000000000000000000000000000000001");
	setn(t, b0, "$depth", "1e308");
	CHECK(0 == lg_graph_txn_commit(t));
	t = t_begin(g, NULL, DB_RDONLY);
	CHECK(t);
	CHECK_STR(getn(t, b1, "$depth"), "1.7976931348623157e+308");
	CHECK_STR(getn(t, b2, "$depth"), "1.7976931348623157e+308");
	lg_graph_txn_abort(t);
	lg_mem_free(b0); lg_mem_free(b1); lg_mem_free(b2); lg_mem_free(b01); lg_mem_free(b12);
	lg_graph_close(g);

	/* an unreadable depth stops the pass at once: nothing is written after the failed read */
	snprintf(path, sizeof path, "%s/bad.db", dir);
	g = open_graph(lg, path, 0);
	t = t_begin(g, NULL, 0);
	CHECK(t);
	lg_node_t *s = N(t, "s"), *u = N(t, "u");
	lg_edge_t *su = E(t, s, u, "su");
	sete(t, su, "$cost", "1");
	setn(t, s, "$depth", "0");
	lg_prop_t *empty = lg_graph_sys_entity_set(t, (lg_entry_t *)u, LG_GRAPH_SYS_DEPTH, sizeof LG_GRAPH_SYS_DEPTH - 1, NULL, 0);
	CHECK(empty);
	lg_mem_free(empty);
	lg_logid_t written = lg_graph_log_next_id(t);
	CHECK(LG_E_CORRUPT == lg_graph_txn_derive(t));
	CHECK(lg_graph_log_next_id(t) == written);
	lg_graph_txn_abort(t);
	lg_mem_free(s); lg_mem_free(u); lg_mem_free(su);
	lg_graph_close(g);

	lg_free(lg);
	t_rmtree(dir);
	puts("ok");
	return 0;
}
