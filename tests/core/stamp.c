/* txn stamps: the txnlog carries each write txn's time, so the last change to a node or edge resolves to a time without
 * a stored property (this is what `$last_modified` reads as). Fixtures write several records per txn, so a record's log
 * id never doubles as its txn id. */
#include <errno.h>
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

#include "opnhelp.h"
#include "check.h"
#include "tmphelp.h"
#define STAMP(t, e, want) do{ int64_t g_ = lg_graph_entry_stamp((t), (lg_entry_t *)(e), 0); if(g_ != (want)){ fprintf(stderr, "%s:%d: stamp %lld want %lld\n", __FILE__, __LINE__, (long long)g_, (long long)(want)); exit(1); } }while(0)

static int64_t clock_us;
static int64_t fake_clock(void *ud){ (void)ud; return clock_us; }

static lg_node_t *N(lg_graph_txn_t t, const char *name){
	lg_node_t *n = t_node_resolve(t, "t", 1, (void *)name, strlen(name));
	CHECK(n);
	return n;
}

static void setn(lg_graph_txn_t t, lg_node_t *n, const char *k, const char *json){
	uint8_t b[128];
	size_t l = jsb(b, sizeof b, json, strlen(json), JSB_EOF, (size_t)-1);
	CHECK(l != JSB_ERROR);
	lg_prop_t *p = lg_graph_node_set(t, n, (void *)k, strlen(k), b, l);
	CHECK(p);
	lg_mem_free(p);
}

static int at_least(int64_t us, void *ud){ return us >= *(int64_t *)ud; }

static void run(lg_t *lg, const char *path, unsigned flags){
	lg_graph_opts_t o = { .job_flags = flags };
	lg_graph_t g = t_open(lg, path, LG_OPEN_CREATE, &o);
	CHECK(g);
	const int64_t T1 = 1700000001000000LL, T2 = T1 + 5000000, T3 = T2 + 5000000, T4 = T3 + 5000000, T5 = T4 + 5000000, T7 = T5 + 9000000;

	clock_us = T1;
	lg_graph_txn_t t = t_begin(g, NULL, 0);
	CHECK(t);
	lg_node_t *a = N(t, "a"), *b = N(t, "b");
	setn(t, a, "x", "1");
	lg_logid_t ida = a->id, idb = b->id;
	CHECK(ida == 1 && idb == 2); /* the property is record 3 of txn 1 */
	CHECK(lg_graph_entry_update_id(t, (lg_entry_t *)a, 0) == 1); /* the open txn's pending id */
	CHECK(lg_graph_txn_stamp(t, 1) == T1);
	STAMP(t, a, T1); /* an entry the open txn wrote carries the stamp it will commit with */
	CHECK(0 == lg_graph_txn_commit(t));

	clock_us = T2;
	t = t_begin(g, NULL, 0);
	CHECK(t);
	setn(t, b, "y", "2");
	CHECK(0 == lg_graph_txn_commit(t));

	t = t_begin(g, NULL, DB_RDONLY);
	CHECK(t);
	STAMP(t, a, T1);
	STAMP(t, b, T2);
	CHECK(lg_graph_txn_stamp(t, 1) == T1);
	CHECK(lg_graph_txn_stamp(t, 2) == T2);
	CHECK(0 == lg_graph_txn_stamp(t, 0));
	CHECK(0 == lg_graph_txn_stamp(t, lg_graph_txn_next_id(t)));
	CHECK(lg_graph_log_next_id(t) == 5 && lg_graph_txn_next_id(t) == 3);
	lg_graph_txn_abort(t);

	/* deleting a property is a change to its node */
	clock_us = T3;
	t = t_begin(g, NULL, 0);
	CHECK(t);
	lg_prop_t *p = lg_graph_node_get(t, a, "x", 1, 0);
	CHECK(p);
	lg_logid_t xid = p->id;
	lg_txnid_t before_del = lg_graph_txn_next_id(t); /* the deleting txn's own id: as of it, the delete is not yet seen */
	CHECK(before_del == 3);
	CHECK(lg_graph_delete(t, (lg_entry_t *)p));
	lg_mem_free(p);
	CHECK(0 == lg_graph_txn_commit(t));

	/* as of before the delete the property was still live: it is the node's last change, not the node's creation */
	t = t_begin(g, NULL, DB_RDONLY);
	CHECK(t);
	CHECK(lg_graph_entry_update_id(t, (lg_entry_t *)a, before_del) == lg_graph_log_txnid(t, xid) && xid > ida);
	CHECK(lg_graph_entry_update_id(t, (lg_entry_t *)a, before_del) == 1);
	CHECK(lg_graph_entry_update_id(t, (lg_entry_t *)a, 0) == 3);
	CHECK(lg_graph_entry_update_id(t, (lg_entry_t *)b, 0) == 2);
	CHECK(lg_graph_entry_stamp(t, (lg_entry_t *)a, before_del) == T1);
	lg_graph_txn_abort(t);
	t = t_begin(g, NULL, DB_RDONLY);
	CHECK(t);
	STAMP(t, a, T3);
	STAMP(t, b, T2);
	lg_graph_txn_abort(t);

	/* a split txn keeps one stamp across its segments, and the open segment reads like a closed one */
	clock_us = T4;
	t = t_begin(g, NULL, 0);
	CHECK(t);
	setn(t, a, "z", "3");
	CHECK(0 == lg_graph_txn_split(t));
	clock_us = T5;
	setn(t, b, "w", "4");
	STAMP(t, a, T4);
	STAMP(t, b, T4);
	CHECK(0 == lg_graph_txn_commit(t));
	t = t_begin(g, NULL, DB_RDONLY);
	CHECK(t);
	STAMP(t, a, T4);
	STAMP(t, b, T4);
	CHECK(lg_graph_txn_stamp(t, 4) == T4 && lg_graph_txn_stamp(t, 5) == T4);
	CHECK(lg_graph_entry_update_id(t, (lg_entry_t *)a, 0) == 4 && lg_graph_entry_update_id(t, (lg_entry_t *)b, 0) == 5);
	lg_graph_txn_abort(t);

	/* deleting the node itself */
	clock_us = T7;
	t = t_begin(g, NULL, 0);
	CHECK(t);
	CHECK(lg_graph_delete(t, (lg_entry_t *)b));
	CHECK(0 == lg_graph_txn_commit(t));
	t = t_begin(g, NULL, DB_RDONLY);
	CHECK(t);
	lg_entry_t *gone = lg_graph_entry(t, idb);
	CHECK(gone);
	STAMP(t, gone, T7);
	lg_mem_free(gone);
	lg_entry_t *live = lg_graph_entry(t, ida);
	CHECK(live);
	STAMP(t, live, T4);
	lg_mem_free(live);
	/* the txnlog carries the stamps in txn order: 1 and 2, the delete, the split pair, the node delete */
	const int64_t want[] = { T1, T2, T3, T4, T4, T7 };
	for(lg_txnid_t k = 1; k <= 6; k++)
		CHECK(lg_graph_txn_stamp(t, k) == want[k - 1]);
	CHECK(lg_graph_txn_next_id(t) == 7);
	/* the first txn whose stamp qualifies, among those before asof */
	struct { int64_t at; lg_txnid_t asof, first; } cases[] = {
		{ T1, 0, 1 }, { T2, 0, 2 }, { T3, 0, 3 }, { T4, 0, 4 }, { T5, 0, 6 }, { T7, 0, 6 }, { T7 + 1, 0, 0 },
		{ T4, 4, 0 }, { T4, 5, 4 }, { T4, 6, 4 }, { T4, 7, 4 }, { T4, 99, 4 }, { T7, 6, 0 }, { T2, 2, 0 }, { T2, 3, 2 }, { T1, 1, 0 },
	};
	for(size_t i = 0; i < sizeof cases / sizeof *cases; i++){
		lg_txnid_t first = 99;
		CHECK(0 == lg_graph_txn_stamp_first(t, cases[i].asof, at_least, &cases[i].at, &first));
		if(first != cases[i].first){
			fprintf(stderr, "%s:%d: stamp_first case %zu: %llu want %llu\n", __FILE__, __LINE__, i, (unsigned long long)first, (unsigned long long)cases[i].first);
			exit(1);
		}
	}
	lg_graph_txn_abort(t);

	lg_mem_free(a);
	lg_mem_free(b);
	lg_graph_close(g);
}

static void text(void){
	char t[LG_STAMP_TEXT], u[LG_STAMP_TEXT];
	CHECK(27 == lg_graph_stamp_text(1700000000123456LL, t));
	CHECK(!strcmp(t, "2023-11-14T22:13:20.123456Z"));
	CHECK(27 == lg_graph_stamp_text(0, t));
	CHECK(!strcmp(t, "1970-01-01T00:00:00.000000Z"));
	CHECK(27 == lg_graph_stamp_text(253402300799999999LL, t)); /* 9999-12-31T23:59:59.999999Z */
	/* fixed width and UTC, so text order is time order */
	int64_t at[] = { 1, 999999, 1000000, 59999999, 60000000, 86399999999LL, 86400000000LL, 951782400000000LL, 951868800000000LL, 1700000000123456LL, 1700000000123457LL, 4102444800000000LL };
	for(size_t i = 1; i < sizeof at / sizeof *at; i++){
		lg_graph_stamp_text(at[i - 1], t);
		lg_graph_stamp_text(at[i], u);
		CHECK(strcmp(t, u) < 0);
	}
}

static void asof(lg_t *lg, const char *path){
	lg_graph_opts_t o = { 0 };
	lg_graph_t g = t_open(lg, path, LG_OPEN_CREATE, &o);
	CHECK(g);
	clock_us = 1700000001000000LL;
	lg_graph_txn_t t = t_begin(g, NULL, 0);
	lg_node_t *a = N(t, "a"), *b = N(t, "b"), *c = N(t, "c");
	CHECK(0 == lg_graph_txn_commit(t));
	clock_us = 1700000009000000LL;
	t = t_begin(g, NULL, 0);
	lg_txnid_t before = lg_graph_txn_next_id(t);
	CHECK(before == 2);
	setn(t, a, "k", "1");
	setn(t, b, "k", "1");
	CHECK(0 == lg_graph_txn_commit(t));
	t = t_begin(g, NULL, DB_RDONLY);
	STAMP(t, a, 1700000009000000LL);
	CHECK(1700000001000000LL == lg_graph_entry_stamp(t, (lg_entry_t *)a, before)); /* before the property was set */
	CHECK(1700000009000000LL == lg_graph_entry_stamp(t, (lg_entry_t *)a, 0));
	CHECK(1700000009000000LL == lg_graph_entry_stamp(t, (lg_entry_t *)a, before + 1)); /* and as of the next txn, which is the present */
	CHECK(1700000009000000LL == lg_graph_entry_stamp(t, (lg_entry_t *)b, before + 7));
	CHECK(1700000001000000LL == lg_graph_entry_stamp(t, (lg_entry_t *)c, 0));
	lg_graph_txn_abort(t);
	lg_mem_free(a);
	lg_mem_free(b);
	lg_mem_free(c);
	lg_graph_close(g);
}

int main(void){
	char dir[] = "/tmp/lg-stamp-XXXXXX", path[256];
	t_tmpdir(dir);
	lg_t *lg = lg_new();
	lg_set_clock(lg, fake_clock, NULL);
	snprintf(path, sizeof path, "%s/a.db", dir);
	run(lg, path, 0);
	/* and they do not depend on the depth pass */
	snprintf(path, sizeof path, "%s/nl.db", dir);
	run(lg, path, LG_JOB_NO_DEPTH);
	text();
	snprintf(path, sizeof path, "%s/asof.db", dir);
	asof(lg, path);
	t_rmtree(dir);
	lg_free(lg);
	return 0;
}
