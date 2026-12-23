/* txn ids as positions: the txnlog is the map between records (log ids) and the txns every position names. Records are
 * written several to a txn, so a log id never equals the txn id that holds it. */
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#include "db.h"
#include "delta.h"
#include "graph_int.h"
#include "idhelp.h"
#include "jsb.h"
#include "lg.h"
#include "lgql_int.h"
#include "opnhelp.h"
#include "check.h"
#include "tmphelp.h"


static int64_t clock_us;
static int64_t fake_clock(void *ud){ (void)ud; return clock_us; }

#define MAXTXN 16
#define MAXLOG 64
// per txn: the log range it wrote and the stamp it carries; nodes[k] is the live node count after txn k
static struct { lg_logid_t start, end; int64_t stamp; size_t nodes, edges; } T[MAXTXN];
static unsigned ntxn;

static lg_node_t *N(lg_graph_txn_t t, const char *name){
	lg_node_t *n = t_node_resolve(t, "t", 1, (void *)name, strlen(name));
	CHECK(n);
	return n;
}

static void setn(lg_graph_txn_t t, lg_node_t *n, const char *k, const char *json){
	lg_prop_t *p = lg_graph_node_set_json(t, n, (void *)k, strlen(k), json, strlen(json));
	CHECK(p);
	lg_mem_free(p);
}

static lg_graph_txn_t rd(lg_graph_t g){
	lg_graph_txn_t t = t_begin(g, NULL, DB_RDONLY);
	CHECK(t);
	return t;
}

// opens a write txn at the clock `at`; seg() notes where a log segment ends, done() commits
static lg_graph_txn_t wr(lg_graph_t g, int64_t at){
	clock_us = at;
	lg_graph_txn_t t = t_begin(g, NULL, 0);
	CHECK(t);
	return t;
}

static void seg(lg_graph_txn_t t, int64_t stamp){
	CHECK(ntxn + 1 < MAXTXN);
	ntxn++;
	T[ntxn].start = ntxn == 1 ? 1 : T[ntxn - 1].end;
	T[ntxn].end = lg_graph_log_next_id(t);
	T[ntxn].stamp = stamp;
	CHECK(T[ntxn].end > T[ntxn].start);
}

static size_t count_nodes(lg_graph_txn_t t, lg_txnid_t asof){
	lg_graph_iter_t it = lg_graph_nodes(t, asof);
	size_t n = 0;
	lg_entry_t *e;
	while(it && (e = lg_graph_iter_next(it))){
		lg_mem_free(e);
		n++;
	}
	lg_graph_iter_close(it);
	return n;
}

static size_t matches(lg_graph_txn_t t, lg_ql_iter_t *it){
	uint64_t ids[LG_QL_MAX_ELEMS];
	size_t n = 0;
	while(lg_ql_next(it, ids))
		n++;
	CHECK(0 == lg_ql_iter_error(it));
	(void)t;
	lg_ql_close(it);
	return n;
}

static void empty(lg_t *lg, const char *path){
	lg_graph_opts_t o = { 0 };
	lg_graph_t g = t_open(lg, path, LG_OPEN_CREATE, &o);
	CHECK(g);
	lg_graph_txn_t t = rd(g);
	CHECK_EQ(lg_graph_txn_next_id(t), 1);
	for(lg_txnid_t p = 0; p < 4; p++)
		CHECK_EQ(lg_graph_asof_log(t, p), 0);
	lg_logid_t s, e;
	CHECK(LG_E_NOT_FOUND == lg_graph_txn_log_range(t, 1, &s, &e));
	CHECK_EQ(lg_graph_log_txnid(t, 1), 0);
	CHECK_EQ(lg_graph_txn_stamp(t, 1), 0);
	CHECK_EQ(lg_graph_nodes_count(t, 0), 0);
	lg_graph_txn_abort(t);
	t = wr(g, 1);
	CHECK_EQ(lg_graph_txn_next_id(t), 1);
	CHECK(0 == lg_graph_txn_commit(t));
	lg_graph_close(g);
}

// the shape every other check reads: five txns of several records each, one of them a split pair's second half
static lg_graph_t build(lg_t *lg, const char *path){
	lg_graph_opts_t o = { 0 };
	lg_graph_t g = t_open(lg, path, LG_OPEN_CREATE, &o);
	CHECK(g);
	const int64_t base = 1700000000000000LL, sec = 1000000;

	// txn 1: three nodes, an edge, two properties
	lg_graph_txn_t t = wr(g, base + sec);
	lg_node_t *a = N(t, "a"), *b = N(t, "b"), *c = N(t, "c");
	lg_edge_t *ab = t_edge_resolve(t, a, b, "t", 1, "e", 1);
	CHECK(ab);
	setn(t, a, "x", "1");
	setn(t, b, "x", "1");
	seg(t, base + sec);
	T[1].nodes = 3;
	T[1].edges = 1;
	CHECK(0 == lg_graph_txn_commit(t));

	// a commit that logs nothing consumes no txn id
	t = wr(g, base + 2 * sec);
	CHECK(0 == lg_graph_txn_commit(t));
	t = rd(g);
	CHECK_EQ(lg_graph_txn_next_id(t), 2);
	lg_graph_txn_abort(t);

	// txn 2: two nodes touched, one deleted
	t = wr(g, base + 3 * sec);
	setn(t, a, "y", "2");
	setn(t, b, "x", "3");
	CHECK(lg_graph_delete(t, (lg_entry_t *)c));
	seg(t, base + 3 * sec);
	T[2].nodes = 2;
	T[2].edges = 1;
	CHECK(0 == lg_graph_txn_commit(t));

	// txn 3: a node and a graph property
	t = wr(g, base + 4 * sec);
	lg_node_t *d = N(t, "d");
	lg_prop_t *gp = lg_graph_set_json(t, "g", 1, "1", 1);
	CHECK(gp);
	lg_mem_free(gp);
	seg(t, base + 4 * sec);
	T[3].nodes = 3;
	T[3].edges = 1;
	CHECK(0 == lg_graph_txn_commit(t));

	// txns 4 and 5: one outer txn split in two, one stamp
	t = wr(g, base + 5 * sec);
	lg_node_t *e = N(t, "e");
	setn(t, e, "x", "1");
	CHECK(0 == lg_graph_txn_split(t));
	seg(t, base + 5 * sec);
	T[4].nodes = 4;
	T[4].edges = 1;
	clock_us = base + 9 * sec;
	lg_node_t *f = N(t, "f");
	setn(t, f, "x", "1");
	seg(t, base + 5 * sec);
	T[5].nodes = 5;
	T[5].edges = 1;
	CHECK(0 == lg_graph_txn_commit(t));

	lg_mem_free(a);
	lg_mem_free(b);
	lg_mem_free(c);
	lg_mem_free(d);
	lg_mem_free(e);
	lg_mem_free(f);
	lg_mem_free(ab);
	CHECK(ntxn == 5);
	return g;
}

static void mapping(lg_graph_t g){
	lg_graph_txn_t t = rd(g);
	CHECK_EQ(lg_graph_txn_next_id(t), ntxn + 1);
	CHECK_EQ(lg_graph_log_next_id(t), T[ntxn].end);
	CHECK(T[2].start > 2); // log ids and txn ids differ, or a mix-up would pass

	// the comparator by txn id: the first row, the last, a txn that does not exist
	lg_logid_t s, e;
	CHECK(0 == lg_graph_txn_log_range(t, 1, &s, &e));
	CHECK_EQ(s, 1);
	CHECK_EQ(e, T[1].end);
	CHECK(0 == lg_graph_txn_log_range(t, ntxn, &s, &e));
	CHECK_EQ(s, T[ntxn].start);
	CHECK_EQ(e, T[ntxn].end);
	CHECK(LG_E_NOT_FOUND == lg_graph_txn_log_range(t, ntxn + 1, &s, &e));
	CHECK(LG_E_NOT_FOUND == lg_graph_txn_log_range(t, 0, &s, &e));
	CHECK(LG_E_NOT_FOUND == lg_graph_txn_log_range(t, 1000, &s, &e));
	CHECK(0 == lg_graph_txn_error(t));

	// every record maps to its txn, visited out of order so the one-row memo is exercised
	for(lg_logid_t id = T[ntxn].end - 1; id >= 1; id--){
		lg_txnid_t want = 0;
		for(unsigned k = 1; k <= ntxn; k++)
			if(id >= T[k].start && id < T[k].end)
				want = k;
		CHECK_EQ(lg_graph_log_txnid(t, id), want);
		if(id % 3 == 0)
			CHECK_EQ(lg_graph_txn_stamp(t, (id * 7) % ntxn + 1), (unsigned long long)T[(id * 7) % ntxn + 1].stamp);
	}
	CHECK_EQ(lg_graph_log_txnid(t, 0), 0);
	CHECK_EQ(lg_graph_log_txnid(t, T[ntxn].end), 0);
	CHECK_EQ(lg_graph_log_txnid(t, T[ntxn].end + 100), 0);
	CHECK(0 == lg_graph_txn_error(t));

	// stamps: a split txn keeps one; none for a txn that does not exist
	for(unsigned k = 1; k <= ntxn; k++)
		CHECK_EQ(lg_graph_txn_stamp(t, k), (unsigned long long)T[k].stamp);
	CHECK_EQ(T[4].stamp, T[5].stamp);
	CHECK_EQ(lg_graph_txn_stamp(t, 0), 0);
	CHECK_EQ(lg_graph_txn_stamp(t, ntxn + 1), 0);

	// the resolver: 0 and anything from the next id on are the present, the rest the start of that txn's records
	for(lg_txnid_t p = 0; p <= ntxn + 3; p++){
		lg_logid_t want = p >= 1 && p <= ntxn ? T[p].start : 0;
		CHECK_EQ(lg_graph_asof_log(t, p), want);
		// and the counts and iterators follow it
		size_t nodes = p == 0 || p > ntxn ? T[ntxn].nodes : p == 1 ? 0 : T[p - 1].nodes;
		CHECK_EQ(lg_graph_nodes_count(t, p), nodes);
		CHECK_EQ(count_nodes(t, p), nodes);
		size_t edges = p == 0 || p > ntxn ? T[ntxn].edges : p == 1 ? 0 : T[p - 1].edges;
		CHECK_EQ(lg_graph_edges_count(t, p), edges);
	}
	CHECK(0 == lg_graph_txn_error(t));

	// lookups are as of a txn: d came in txn 3
	for(lg_txnid_t p = 0; p <= ntxn + 2; p++){
		lg_node_t *d = t_node_lookup(t, "t", 1, "d", 1, p);
		CHECK(!!d == (p == 0 || p > 3));
		lg_mem_free(d);
		lg_node_t *c = t_node_lookup(t, "t", 1, "c", 1, p);
		CHECK(!!c == (p == 2)); // created in txn 1, deleted in txn 2: only the state before txn 2 holds it
		lg_mem_free(c);
	}
	CHECK(0 == lg_graph_txn_error(t));
	lg_graph_txn_abort(t);
}

static void updates(lg_graph_t g){
	lg_graph_txn_t t = rd(g);
	lg_node_t *a = t_node_lookup(t, "t", 1, "a", 1, 0), *b = t_node_lookup(t, "t", 1, "b", 1, 0), *d = t_node_lookup(t, "t", 1, "d", 1, 0);
	CHECK(a && b && d);
	// a and b were last changed in txn 2 by different records: they tie on the txn, never on the record
	CHECK_EQ(lg_graph_node_update_id(t, a, 0), 2);
	CHECK_EQ(lg_graph_node_update_id(t, b, 0), 2);
	CHECK_EQ(lg_graph_node_update_id(t, d, 0), 3);
	CHECK(lg_graph_log_next_id(t) > 6);
	// as of txn 2 neither had been touched since the first
	CHECK_EQ(lg_graph_node_update_id(t, a, 2), 1);
	CHECK_EQ(lg_graph_node_update_id(t, b, 2), 1);
	CHECK_EQ(lg_graph_entry_stamp(t, (lg_entry_t *)a, 0), (unsigned long long)T[2].stamp);
	CHECK_EQ(lg_graph_entry_stamp(t, (lg_entry_t *)a, 2), (unsigned long long)T[1].stamp);
	// the graph's own properties: set in txn 3, so nothing earlier knows of it
	CHECK_EQ(lg_graph_update_id(t, 0), 3);
	CHECK_EQ(lg_graph_update_id(t, 4), 3);
	CHECK_EQ(lg_graph_update_id(t, 3), 0);
	// the deleted node's last change is its deletion
	lg_node_t *c = t_node_lookup(t, "t", 1, "c", 1, 2);
	CHECK(c);
	CHECK_EQ(lg_graph_node_update_id(t, c, 0), 2);
	lg_mem_free(c);
	lg_mem_free(a);
	lg_mem_free(b);
	lg_mem_free(d);
	CHECK(0 == lg_graph_txn_error(t));
	lg_graph_txn_abort(t);
}

/* The owner index keeps one entry per owner per log segment: a second change to an owner in the same segment adds none.
 * An aborted nested txn takes its entries with it, so the parent must not count on them; a split starts a new segment. */
static void owner_segments(lg_t *lg, const char *path){
	lg_graph_t g = t_open(lg, path, LG_OPEN_CREATE, NULL);
	CHECK(g);
	lg_graph_txn_t t = t_begin(g, NULL, 0);
	CHECK(t);
	lg_node_t *a = N(t, "a"), *b = N(t, "b");
	CHECK(0 == lg_graph_txn_commit(t)); // txn 1
	// txn 2: a child writes b and aborts; the parent then writes b itself, after a
	t = t_begin(g, NULL, 0);
	CHECK(t);
	setn(t, a, "k", "1");
	lg_graph_txn_t c = t_begin(g, t, 0);
	CHECK(c);
	setn(c, b, "k", "1");
	lg_graph_txn_abort(c);
	setn(t, b, "k", "2");
	// a child that commits hands its entries back: b again, then a child writing b once more
	c = t_begin(g, t, 0);
	CHECK(c);
	setn(c, a, "j", "1");
	CHECK(0 == lg_graph_txn_commit(c));
	setn(t, a, "j", "2");
	CHECK(0 == lg_graph_txn_commit(t));
	// txn 3 and 4: one txn split in two, a written in both segments
	t = t_begin(g, NULL, 0);
	CHECK(t);
	setn(t, a, "k", "3");
	CHECK(0 == lg_graph_txn_split(t));
	setn(t, a, "k", "4");
	CHECK(0 == lg_graph_txn_commit(t));
	t = rd(g);
	CHECK_EQ(lg_graph_node_update_id(t, b, 0), 2);
	CHECK_EQ(lg_graph_node_update_id(t, b, 2), 1);
	CHECK_EQ(lg_graph_node_update_id(t, a, 0), 4);
	CHECK_EQ(lg_graph_node_update_id(t, a, 4), 3);
	CHECK_EQ(lg_graph_node_update_id(t, a, 3), 2);
	CHECK(0 == lg_graph_txn_error(t));
	lg_graph_txn_abort(t);
	lg_mem_free(a);
	lg_mem_free(b);
	lg_graph_close(g);
}

typedef struct { int64_t at; } stamp_ud;
static int at_least(int64_t us, void *ud){ return us >= ((stamp_ud *)ud)->at; }

static void firsts(lg_graph_t g){
	lg_graph_txn_t t = rd(g);
	lg_txnid_t first;
	stamp_ud u = { T[3].stamp };
	CHECK(0 == lg_graph_txn_stamp_first(t, 0, at_least, &u, &first));
	CHECK_EQ(first, 3);
	CHECK(0 == lg_graph_txn_stamp_first(t, 3, at_least, &u, &first)); // as of txn 3: txns 1 and 2 only
	CHECK_EQ(first, 0);
	CHECK(0 == lg_graph_txn_stamp_first(t, 4, at_least, &u, &first));
	CHECK_EQ(first, 3);
	u.at = T[ntxn].stamp + 1;
	CHECK(0 == lg_graph_txn_stamp_first(t, 0, at_least, &u, &first));
	CHECK_EQ(first, 0);
	lg_graph_txn_abort(t);
}

static void tail(lg_t *lg, lg_graph_t g){
	(void)lg;
	const int64_t at = 1700000100000000LL;
	const lg_txnid_t n = ntxn;
	lg_graph_txn_t ro = rd(g);
	CHECK_EQ(lg_graph_txn_count(ro), n);
	lg_graph_txn_abort(ro);
	lg_graph_txn_t t = wr(g, at);
	CHECK_EQ(lg_graph_txn_next_id(t), n + 1);
	CHECK_EQ(lg_graph_txn_count(t), n);
	CHECK_EQ(lg_graph_asof_log(t, n + 1), 0); // nothing pending: as of the next txn is the present
	lg_logid_t s, e;
	CHECK(LG_E_NOT_FOUND == lg_graph_txn_log_range(t, n + 1, &s, &e));

	lg_node_t *x = N(t, "x");
	const lg_logid_t first = x->id;
	setn(t, x, "k", "1");
	// the open txn's unsplit work is not a txn yet: a cursor taken here is still before it, and only the txn count includes it
	CHECK_EQ(lg_graph_txn_next_id(t), n + 1);
	CHECK_EQ(lg_graph_txn_count(t), n + 1);
	CHECK_EQ(lg_graph_log_txnid(t, first), n + 1);
	CHECK_EQ(lg_graph_node_update_id(t, x, 0), n + 1);
	CHECK_EQ(lg_graph_txn_stamp(t, n + 1), (unsigned long long)at);
	CHECK_EQ(lg_graph_entry_stamp(t, (lg_entry_t *)x, 0), (unsigned long long)at);
	CHECK_EQ(lg_graph_txn_stamp(t, n + 2), 0);
	CHECK(0 == lg_graph_txn_log_range(t, n + 1, &s, &e));
	CHECK_EQ(s, first);
	CHECK_EQ(e, lg_graph_log_next_id(t));
	CHECK(LG_E_NOT_FOUND == lg_graph_txn_log_range(t, n + 2, &s, &e));
	CHECK_EQ(lg_graph_asof_log(t, n + 1), first);
	CHECK_EQ(lg_graph_asof_log(t, n + 2), 0);
	// as of the pending txn the tail is hidden, as of anything later (or 0) it shows
	CHECK_EQ(lg_graph_nodes_count(t, n + 1), T[n].nodes);
	CHECK_EQ(lg_graph_nodes_count(t, n + 2), T[n].nodes + 1);
	CHECK_EQ(lg_graph_nodes_count(t, 0), T[n].nodes + 1);
	CHECK_EQ(count_nodes(t, n + 1), T[n].nodes);
	CHECK_EQ(count_nodes(t, n + 2), T[n].nodes + 1);
	lg_node_t *h = t_node_lookup(t, "t", 1, "x", 1, n + 1);
	CHECK(!h && !lg_graph_txn_error(t));
	h = t_node_lookup(t, "t", 1, "x", 1, n + 2);
	CHECK(h);
	lg_mem_free(h);

	// an aborted nested txn consumes no id
	lg_graph_txn_t child = t_begin(g, t, 0);
	CHECK(child);
	lg_node_t *z = N(child, "z");
	CHECK_EQ(lg_graph_txn_next_id(child), n + 1);
	CHECK_EQ(lg_graph_txn_count(child), n + 1);
	lg_graph_txn_abort(child);
	lg_mem_free(z);
	CHECK_EQ(lg_graph_txn_next_id(t), n + 1);
	CHECK_EQ(lg_graph_txn_count(t), n + 1);

	// a split closes the segment: it becomes a txn, and the next records are one more
	CHECK(0 == lg_graph_txn_split(t));
	CHECK_EQ(lg_graph_txn_next_id(t), n + 2);
	CHECK_EQ(lg_graph_txn_count(t), n + 1);
	CHECK_EQ(lg_graph_log_txnid(t, first), n + 1);
	CHECK_EQ(lg_graph_asof_log(t, n + 1), first);
	CHECK_EQ(lg_graph_asof_log(t, n + 2), 0);
	lg_node_t *y = N(t, "y");
	const lg_logid_t second = y->id;
	CHECK_EQ(lg_graph_txn_next_id(t), n + 2);
	CHECK_EQ(lg_graph_txn_count(t), n + 2);
	CHECK_EQ(lg_graph_log_txnid(t, second), n + 2);
	CHECK_EQ(lg_graph_asof_log(t, n + 2), second);
	CHECK_EQ(lg_graph_txn_stamp(t, n + 1), (unsigned long long)at);
	CHECK_EQ(lg_graph_txn_stamp(t, n + 2), (unsigned long long)at);
	CHECK_EQ(lg_graph_nodes_count(t, n + 2), T[n].nodes + 1);
	CHECK(0 == lg_graph_txn_error(t));
	T[n + 2].end = lg_graph_log_next_id(t);
	CHECK(0 == lg_graph_txn_commit(t));
	lg_mem_free(x);
	lg_mem_free(y);

	t = rd(g);
	CHECK_EQ(lg_graph_txn_next_id(t), n + 3);
	CHECK_EQ(lg_graph_log_txnid(t, first), n + 1);
	CHECK_EQ(lg_graph_log_txnid(t, second), n + 2);
	CHECK(0 == lg_graph_txn_log_range(t, n + 2, &s, &e));
	CHECK_EQ(s, second);
	CHECK_EQ(lg_graph_asof_log(t, n + 2), second);
	CHECK_EQ(lg_graph_asof_log(t, n + 3), 0);
	lg_graph_txn_abort(t);
	ntxn += 2;
	T[n + 1] = (typeof(T[0])){ first, second, at, T[n].nodes + 1, T[n].edges };
	T[n + 2] = (typeof(T[0])){ second, T[n + 2].end, at, T[n].nodes + 2, T[n].edges };
}

static void streams(lg_graph_t g, lg_txnid_t n){
	lg_graph_txn_t t = rd(g);
	lg_ql_t *q;
	CHECK(0 == lg_ql_compile(NULL, "n()", NULL, NULL, NULL, &q));
	lg_txnid_t next = 0;
	lg_ql_iter_t *it;

	// the whole stream, and where to resume
	CHECK(0 == lg_ql_open_stream(t, q, 0, 0, NULL, &next, &it));
	CHECK_EQ(next, n + 1);
	CHECK_EQ(matches(t, it), T[5].nodes + 2);
	CHECK(0 == lg_ql_open_stream(t, q, 1, n + 1, NULL, &next, &it));
	CHECK_EQ(next, n + 1);
	CHECK_EQ(matches(t, it), T[5].nodes + 2);
	// from the txn that wrote d up to just before the next one: only d
	CHECK(0 == lg_ql_open_stream(t, q, 3, 4, NULL, &next, &it));
	CHECK_EQ(next, 4);
	CHECK_EQ(matches(t, it), 1);
	// a caught-up cursor has nothing
	CHECK(0 == lg_ql_open_stream(t, q, n + 1, 0, NULL, &next, &it));
	CHECK_EQ(next, n + 1);
	CHECK_EQ(matches(t, it), 0);
	CHECK(0 == lg_ql_open_stream(t, q, n + 5, 0, NULL, &next, &it));
	CHECK_EQ(matches(t, it), 0);
	// a range that ends past the txns there are, like an as-of past them, goes as far as there is, and next says how far
	CHECK(0 == lg_ql_open_stream(t, q, 1, n + 2, NULL, &next, &it));
	CHECK_EQ(next, n + 1);
	CHECK_EQ(matches(t, it), T[5].nodes + 2);
	CHECK(0 == lg_ql_open(t, q, n + 9, NULL, &it));
	CHECK_EQ(matches(t, it), T[5].nodes + 2);
	CHECK(0 == lg_ql_open(t, q, 3, NULL, &it)); // before txn 3: a and b (c was deleted in txn 2)
	CHECK_EQ(matches(t, it), 2);
	CHECK(0 == lg_ql_open(t, q, 2, NULL, &it)); // before txn 2: a, b, c
	CHECK_EQ(matches(t, it), 3);
	CHECK(0 == lg_graph_txn_error(t));
	lg_ql_free(q);

	// the delta cursor is a txn id as well: a small limit still ends on a txn
	lg_txnid_t pos = 0, last = 0;
	for(int more = 1, rounds = 0; more; rounds++){
		lg_jbuf_t items = { 0 };
		CHECK(rounds < 20);
		CHECK(0 == lg_delta(t, pos, 0, 1, 0, &items, &next, &more));
		CHECK(!items.err && items.n);
		CHECK(next > last && next <= n + 1);
		CHECK(more == (next < n + 1));
		last = pos = next;
		free(items.p);
	}
	CHECK_EQ(pos, n + 1);
	for(lg_txnid_t p = n + 1; p <= n + 9; p += 4){
		lg_jbuf_t items = { 0 };
		int more = 1;
		CHECK(0 == lg_delta(t, p, 0, 0, 0, &items, &next, &more));
		CHECK_EQ(items.n, 0);
		CHECK_EQ(next, n + 1);
		CHECK(!more);
		free(items.p);
	}
	lg_graph_txn_abort(t);
}

int main(void){
	char dir[] = "/tmp/lg-txnpos-XXXXXX", path[256];
	t_tmpdir(dir);
	lg_t *lg = lg_new();
	lg_set_clock(lg, fake_clock, NULL);
	snprintf(path, sizeof path, "%s/empty.db", dir);
	empty(lg, path);
	snprintf(path, sizeof path, "%s/a.db", dir);
	lg_graph_t g = build(lg, path);
	mapping(g);
	updates(g);
	firsts(g);
	tail(lg, g);
	mapping(g);
	streams(g, ntxn);
	lg_graph_close(g);
	snprintf(path, sizeof path, "%s/owners.db", dir);
	owner_segments(lg, path);
	t_rmtree(dir);
	lg_free(lg);
	return 0;
}
