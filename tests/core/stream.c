/* LGQL streaming mode: the incremental result equals the full-rescan difference over random mutation sequences. The stream
 * runs over txns [from, to), the txn ids the txnlog numbers; a txn writes several records, so these never equal log ids. */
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
#include "lgql_int.h"

#include "opnhelp.h"
#include "check.h"
#include "tmphelp.h"

typedef struct { char *s; size_t n, cap; } sbuf_t;

static void add_tuple(sbuf_t *b, const uint64_t *ids, size_t len){
	char t[32 * 8];
	int k = 0;
	for(size_t i = 0; i < len; i++)
		k += snprintf(t + k, sizeof t - (size_t)k, "%llu,", (unsigned long long)ids[i]);
	if(b->n + (size_t)k + 2 > b->cap){
		b->cap = (b->cap + (size_t)k + 2) * 2;
		b->s = realloc(b->s, b->cap);
		CHECK(b->s);
	}
	memcpy(b->s + b->n, t, (size_t)k);
	b->n += (size_t)k;
	b->s[b->n++] = ';';
	b->s[b->n] = 0;
}

static int drain(sbuf_t *b, const lg_ql_t *q, lg_ql_iter_t *it){
	uint64_t ids[LG_QL_MAX_ELEMS];
	int r;
	while((r = lg_ql_next(it, ids)) > 0)
		add_tuple(b, ids, lg_ql_len(q));
	int err = r < 0 ? lg_ql_iter_error(it) : 0;
	lg_ql_close(it);
	return err;
}

static int run_at(lg_graph_txn_t t, const lg_ql_t *q, lg_txnid_t asof, sbuf_t *b){
	lg_ql_iter_t *it;
	int r = lg_ql_open(t, q, asof, NULL, &it);
	return r ? r : drain(b, q, it);
}

static int cmpstr(const void *a, const void *b){ return strcmp(*(char *const *)a, *(char *const *)b); }

/* sorted set of ';' terminated tuples */
static char **split(const sbuf_t *b, size_t *n, char **keep){
	char *copy = strdup(b->s ? b->s : "");
	*keep = copy;
	char **v = calloc(strlen(copy) + 2, sizeof *v);
	*n = 0;
	for(char *p = strtok(copy, ";"); p; p = strtok(NULL, ";"))
		v[(*n)++] = p;
	qsort(v, *n, sizeof *v, cmpstr);
	return v;
}

static int has(char **v, size_t n, const char *s){
	for(size_t i = 0; i < n; i++)
		if(!strcmp(v[i], s))
			return 1;
	return 0;
}

static void setp(lg_graph_txn_t t, lg_entry_t *e, int is_edge, const char *k, int val){
	char v[16];
	int n = snprintf(v, sizeof v, "%d", val);
	lg_prop_t *p = is_edge ? lg_graph_edge_set_json(t, (lg_edge_t *)e, (void *)k, strlen(k), v, (size_t)n)
	                   : lg_graph_node_set_json(t, (lg_node_t *)e, (void *)k, strlen(k), v, (size_t)n);
	CHECK(p);
	lg_mem_free(p);
}

/* value of the "v" property of a node as of txn `asof` (0 = latest), as text; "-" if none */
static const char *pv(lg_graph_txn_t t, uint64_t id, lg_txnid_t asof){
	static char out[64];
	lg_node_t *n = lg_graph_node(t, id);
	CHECK(n);
	lg_prop_t *p = lg_graph_node_get(t, n, "v", 1, asof);
	lg_mem_free(n);
	if(!p)
		return "-";
	size_t l;
	char *s = lg_graph_string(t, p->val, &l);
	CHECK(s && l < sizeof out);
	memcpy(out, s, l);
	out[l] = 0;
	lg_mem_free(p);
	return out;
}

static const char *const QUERIES[] = {
	"n(type='foo')", "n(v>2)", "n()->e()->n()", "n(type='foo')-n()", "n($edge_count>1)", "n(v)->e(w>1)->n()",
	"N()->e()->N()", "n($neighbor_count=2)->n()", "e(w=1)", "n(v=*)", "n(v=*)->e()->n()", "n(type='bar', v<3)<-e()-n()", "n($edge_count<2)", "n($neighbor_count=1)->e()->n()",
	"n($updateID=*)", "n(type='foo', $updateID=*)", "n($last_modified=*)", "e($updateID=*)", "e($last_modified=*)",
	"n($updateID>10)", "n($last_modified>'2023-11-14T22:14:00Z')",
};

/* every txn gets its own stamp, so $last_modified differs exactly when the last change moved to another txn */
static int64_t clock_us = 1700000000000000LL;
static int64_t tick(void *ud){ (void)ud; return clock_us += 1000000; }

static size_t touched_reported; /* matches the stream gave only because an "=*" test saw a change in an unchanged match */

/* the txn of the last change to a node or edge, as of `asof` */
static lg_txnid_t upd(lg_graph_txn_t t, int is_edge, uint64_t id, lg_txnid_t asof){
	lg_entry_t *e = is_edge ? (lg_entry_t *)lg_graph_edge(t, id) : (lg_entry_t *)lg_graph_node(t, id);
	CHECK(e);
	lg_txnid_t u = lg_graph_entry_update_id(t, e, asof);
	lg_mem_free(e);
	return u;
}

/* $updateID against a walk of the whole log: the newest record before asof's position that changed the entity (its own
 * record, a property version, a deletion of it, of a property, or of the node an edge hangs on), for every node and edge
 * that existed then */
static void updates_check(lg_graph_t g, lg_txnid_t asof, const uint64_t *nodes, size_t nn, const uint64_t *edges, size_t ne){
	lg_graph_txn_t t = t_begin(g, NULL, DB_RDONLY);
	CHECK(t);
	lg_logid_t before = lg_graph_asof_log(t, asof);
	if(!before)
		before = lg_graph_log_next_id(t);
	lg_logid_t *newest = calloc(before, sizeof *newest);
	CHECK(newest);
	for(lg_logid_t id = 1; id < before; id++){
		lg_entry_t *e = lg_graph_entry(t, id);
		CHECK(e);
		lg_logid_t owner = id;
		if(LG_GRAPH_DELETION == e->rectype){
			lg_entry_t *x = lg_graph_entry(t, e->next);
			CHECK(x);
			owner = LG_GRAPH_PROP == x->rectype ? ((lg_prop_t *)x)->pid : x->id;
			lg_mem_free(x);
		}else if(LG_GRAPH_PROP == e->rectype)
			owner = ((lg_prop_t *)e)->pid;
		else if(e->next && e->next < before && e->next > newest[id])
			newest[id] = e->next; // a deletion of a node takes its edges: the edge's next names the node's deletion record
		lg_mem_free(e);
		CHECK(owner < before);
		if(id > newest[owner])
			newest[owner] = id;
	}
	for(int edge = 0; edge < 2; edge++)
		for(size_t i = 0; i < (edge ? ne : nn); i++){
			const uint64_t id = edge ? edges[i] : nodes[i];
			if(id >= before)
				continue;
			CHECK_EQ(upd(t, edge, id, asof), lg_graph_log_txnid(t, newest[id]));
		}
	CHECK_EQ(lg_graph_update_id(t, asof), newest[0] ? lg_graph_log_txnid(t, newest[0]) : 0);
	free(newest);
	lg_graph_txn_abort(t);
}

/* the stream over [from, to) against two adhoc runs, one at each end (to == 0: the latest state) */
static void round_check(lg_graph_t g, lg_txnid_t from, lg_txnid_t to, const char *qs){
	lg_graph_txn_t t = t_begin(g, NULL, DB_RDONLY);
	CHECK(t);
	lg_ql_t *q;
	CHECK(0 == lg_ql_compile(NULL, qs, NULL, NULL, NULL, &q));
	sbuf_t before = { 0 }, now = { 0 }, got = { 0 };
	CHECK(0 == run_at(t, q, from, &before));
	CHECK(0 == run_at(t, q, to, &now));
	lg_txnid_t next = 0;
	lg_ql_iter_t *it;
	CHECK(0 == lg_ql_open_stream(t, q, from, to, NULL, &next, &it));
	CHECK(0 == drain(&got, q, it));
	CHECK(next == (to ? to : lg_graph_txn_next_id(t)));
	size_t nb, nn, ng;
	char *kb, *kn, *kg;
	char **vb = split(&before, &nb, &kb), **vn = split(&now, &nn, &kn), **vg = split(&got, &ng, &kg);
	int star = strstr(qs, "v=*") != NULL, ustar = strstr(qs, "$updateID=*") || strstr(qs, "$last_modified=*");
	int is_edge = qs[0] == 'e';
	size_t want = 0;
	for(size_t i = 0; i < nn; i++){
		int fresh = !has(vb, nb, vn[i]);
		int changed = 0;
		if(!fresh && ustar){
			uint64_t id = strtoull(vn[i], NULL, 10);
			changed = upd(t, is_edge, id, from) != upd(t, is_edge, id, to);
			touched_reported += (size_t)changed;
		}else if(!fresh && star){
			uint64_t id = strtoull(vn[i], NULL, 10);
			char was[64];
			snprintf(was, sizeof was, "%s", pv(t, id, from));
			changed = strcmp(was, pv(t, id, to)) != 0;
		}
		int expect = fresh || changed;
		want += (size_t)expect;
		if(expect != has(vg, ng, vn[i])){
			fprintf(stderr, "[%s] from=%llu to=%llu match %s expected=%d\n", qs, (unsigned long long)from, (unsigned long long)to, vn[i], expect);
			exit(1);
		}
	}
	size_t uniq = 0;
	for(size_t i = 0; i < ng; i++)
		uniq += !i || strcmp(vg[i], vg[i - 1]);
	CHECK(ng == want && uniq == ng);
	free(vb); free(vn); free(vg); free(kb); free(kn); free(kg);
	free(before.s); free(now.s); free(got.s);
	lg_ql_free(q);
	lg_graph_txn_abort(t);
}

int main(void){
	char dir[] = "/tmp/lg-stream-XXXXXX";
	t_tmpdir(dir);
	char path[256];
	snprintf(path, sizeof path, "%s/g", dir);
	lg_t *lg = lg_new();
	lg_set_clock(lg, tick, NULL);
	lg_graph_t g = t_open(lg, path, LG_OPEN_CREATE, NULL);
	CHECK(g);
	/* a job with no transactions yet: a stream from 0 (or 1) is empty, not an error */
	for(lg_txnid_t from = 0; from <= 1; from++){
		lg_graph_txn_t t = t_begin(g, NULL, DB_RDONLY);
		lg_ql_t *q;
		CHECK(0 == lg_ql_compile(NULL, "n()", NULL, NULL, NULL, &q));
		lg_txnid_t next = 0;
		lg_ql_iter_t *it;
		sbuf_t got = { 0 };
		CHECK(0 == lg_ql_open_stream(t, q, from, 0, NULL, &next, &it));
		CHECK(0 == drain(&got, q, it) && !got.n && next == 1);
		free(got.s);
		lg_ql_free(q);
		lg_graph_txn_abort(t);
	}
	unsigned seed = 12345;
	uint64_t nodes[512], edges[1024];
	size_t nn = 0, ne = 0, serial = 0;
	size_t checks = 0;
	lg_txnid_t starts[60];

	for(int round = 0; round < 60; round++){
		lg_graph_txn_t t = t_begin(g, NULL, 0);
		CHECK(t);
		lg_txnid_t from = lg_graph_txn_next_id(t);
		starts[round] = from;
		int ops = 1 + rand_r(&seed) % 6;
		for(int o = 0; o < ops; o++){
			int op = rand_r(&seed) % 10;
			if(nn < 3)
				op = 0;
			if(op == 0 && nn < 500){
				char tb[16], vb[32];
				size_t tn = t_str_doc(tb, rand_r(&seed) % 2 ? "foo" : "bar");
				char val[24];
				snprintf(val, sizeof val, "n%zu", serial++);
				size_t vn = t_str_doc(vb, val);
				lg_node_t *n = t_node_resolve(t, tb, tn, vb, vn);
				CHECK(n);
				if(rand_r(&seed) % 4)
					setp(t, (lg_entry_t *)n, 0, "v", rand_r(&seed) % 5);
				nodes[nn++] = n->id;
				lg_mem_free(n);
			}else if(op == 1 && ne < 1000){
				lg_node_t *a = lg_graph_node(t, nodes[rand_r(&seed) % nn]), *b = lg_graph_node(t, nodes[rand_r(&seed) % nn]);
				CHECK(a && b);
				if(!a->next && !b->next){
					char tb[16], vb[4];
					size_t tn = t_str_doc(tb, "x"), vn = t_str_doc(vb, "");
					lg_edge_t *e = t_edge_resolve(t, a, b, tb, tn, vb, vn);
					CHECK(e);
					if(rand_r(&seed) % 2)
						setp(t, (lg_entry_t *)e, 1, "w", rand_r(&seed) % 3);
					edges[ne++] = e->id;
					lg_mem_free(e);
				}
				lg_mem_free(a); lg_mem_free(b);
			}else if(op == 2 || op == 3){
				lg_node_t *n = lg_graph_node(t, nodes[rand_r(&seed) % nn]);
				CHECK(n);
				if(!n->next)
					setp(t, (lg_entry_t *)n, 0, "v", rand_r(&seed) % 5);
				lg_mem_free(n);
			}else if(op == 4){
				lg_node_t *n = lg_graph_node(t, nodes[rand_r(&seed) % nn]);
				CHECK(n);
				if(!n->next)
					lg_graph_delete(t, (lg_entry_t *)n);
				lg_mem_free(n);
			}else if(op == 5 && ne){
				lg_edge_t *e = lg_graph_edge(t, edges[rand_r(&seed) % ne]);
				CHECK(e);
				if(!e->next)
					lg_graph_delete(t, (lg_entry_t *)e);
				lg_mem_free(e);
			}else if(op == 6 && ne){
				lg_edge_t *e = lg_graph_edge(t, edges[rand_r(&seed) % ne]);
				CHECK(e);
				if(!e->next)
					setp(t, (lg_entry_t *)e, 1, "w", rand_r(&seed) % 3);
				lg_mem_free(e);
			}else if(op == 7 || (op == 8 && !ne)){
				/* "u" is tested by no query but the $updateID and $last_modified ones: a stream skips its records */
				lg_node_t *n = lg_graph_node(t, nodes[rand_r(&seed) % nn]);
				CHECK(n);
				if(!n->next)
					setp(t, (lg_entry_t *)n, 0, "u", rand_r(&seed) % 5);
				lg_mem_free(n);
			}else if(op == 8){
				lg_edge_t *e = lg_graph_edge(t, edges[rand_r(&seed) % ne]);
				CHECK(e);
				if(!e->next)
					setp(t, (lg_entry_t *)e, 1, "u", rand_r(&seed) % 3);
				lg_mem_free(e);
			}else if(op == 9){
				/* a property deletion, of a tested key or not */
				lg_node_t *n = lg_graph_node(t, nodes[rand_r(&seed) % nn]);
				CHECK(n);
				if(!n->next)
					lg_graph_node_unset(t, n, rand_r(&seed) % 2 ? "v" : "u", 1);
				lg_mem_free(n);
			}
		}
		CHECK(0 == lg_graph_txn_error(t));
		CHECK(0 == lg_graph_txn_commit(t));
		updates_check(g, 0, nodes, nn, edges, ne);
		if(round >= 3)
			updates_check(g, starts[round - 2], nodes, nn, edges, ne);
		for(size_t i = 0; i < sizeof QUERIES / sizeof *QUERIES; i++){
			round_check(g, from, 0, QUERIES[i]);
			checks++;
			if(round % 10 == 9)
				round_check(g, 1, 0, QUERIES[i]);
			/* the same stream bounded at txn boundaries: one earlier txn alone, and a span of three */
			if(round >= 3){
				round_check(g, starts[round - 2], starts[round - 1], QUERIES[i]);
				round_check(g, starts[round - 3], starts[round], QUERIES[i]);
				checks += 2;
			}
		}
	}

	/* the ends of the range: 0 and 1 both start at the beginning, a position at or past the end yields nothing, a range
	 * that ends past the txns there are reads as far as they go (as does an as-of past them), and a stream over
	 * budget reports it */
	{
		lg_graph_txn_t t = t_begin(g, NULL, DB_RDONLY);
		lg_ql_t *q;
		CHECK(0 == lg_ql_compile(NULL, "n()", NULL, NULL, NULL, &q));
		sbuf_t got = { 0 }, all = { 0 }, first = { 0 }, clamped = { 0 }, now = { 0 }, past = { 0 };
		lg_txnid_t next, end = lg_graph_txn_next_id(t);
		CHECK(end > 30 && lg_graph_log_next_id(t) > 2 * end);
		lg_ql_iter_t *it;
		CHECK(0 == lg_ql_open_stream(t, q, 0, 0, NULL, &next, &it));
		CHECK(0 == drain(&all, q, it) && next == end && all.n);
		CHECK(0 == lg_ql_open_stream(t, q, 1, end, NULL, &next, &it));
		CHECK(0 == drain(&first, q, it) && next == end);
		CHECK(all.n == first.n && !memcmp(all.s, first.s, all.n));
		CHECK(0 == run_at(t, q, 0, &now));
		CHECK(0 == run_at(t, q, end + 9, &past));
		CHECK(now.n == past.n && now.n && !memcmp(now.s, past.s, now.n));
		for(lg_txnid_t from = end; from <= end + 5; from += 5){
			next = 0;
			CHECK(0 == lg_ql_open_stream(t, q, from, 0, NULL, &next, &it));
			CHECK(0 == drain(&got, q, it));
			CHECK(!got.n && next == end);
		}
		/* an end past the txns there are reads up to the last one, and *next says so */
		next = 0;
		CHECK(0 == lg_ql_open_stream(t, q, 1, end + 1, NULL, &next, &it));
		CHECK(0 == drain(&clamped, q, it));
		CHECK(next == end && all.n == clamped.n && !memcmp(all.s, clamped.s, all.n));
		next = 0;
		CHECK(0 == lg_ql_open_stream(t, q, end, end + 9, NULL, &next, &it));
		CHECK(0 == drain(&got, q, it));
		CHECK(!got.n && next == end);
		lg_ql_budget_t bud = { .max = 1 };
		int r = lg_ql_open_stream(t, q, 1, 0, &bud, NULL, &it);
		if(!r)
			r = drain(&got, q, it);
		CHECK(r != 0);
		lg_ql_free(q);
		free(got.s); free(all.s); free(first.s); free(clamped.s); free(now.s); free(past.s);
		lg_graph_txn_abort(t);
	}
	/* a property key first stored by a later txn: the stream over the txns before it finds nothing without searching, and
	 * the next stream, which looks the key up afresh in its own snapshot, finds the node */
	{
		lg_graph_txn_t t = t_begin(g, NULL, DB_RDONLY);
		lg_ql_t *q;
		CHECK(0 == lg_ql_compile(NULL, "n(late=1)", NULL, NULL, NULL, &q));
		lg_strid_t sid;
		CHECK(LG_E_NOT_FOUND == lg_graph_string_lookup(t, &sid, "late", 4));
		sbuf_t got = { 0 };
		lg_txnid_t next = 0;
		lg_ql_iter_t *it;
		lg_ql_budget_t bud = { .max = 0 };
		CHECK(0 == lg_ql_open_stream(t, q, 1, 0, &bud, &next, &it));
		CHECK(0 == drain(&got, q, it) && !got.n && !bud.used && next == lg_graph_txn_next_id(t));
		const lg_txnid_t resume = next;
		lg_graph_txn_abort(t);

		t = t_begin(g, NULL, 0);
		char tb[16], vb[16];
		size_t tn = t_str_doc(tb, "foo"), vn = t_str_doc(vb, "late-node");
		lg_node_t *n = t_node_resolve(t, tb, tn, vb, vn);
		CHECK(n);
		setp(t, (lg_entry_t *)n, 0, "late", 1);
		const uint64_t id = n->id;
		lg_mem_free(n);
		CHECK(0 == lg_graph_txn_commit(t));

		t = t_begin(g, NULL, DB_RDONLY);
		CHECK(0 == lg_ql_open_stream(t, q, resume, 0, NULL, &next, &it));
		CHECK(0 == drain(&got, q, it));
		char want[32];
		snprintf(want, sizeof want, "%llu,;", (unsigned long long)id);
		CHECK(got.s && !strcmp(got.s, want));
		lg_graph_txn_abort(t);
		lg_ql_free(q);
		free(got.s);
	}
	lg_graph_close(g);
	lg_free(lg);
	CHECK(touched_reported > 100); /* the "=*" tests on $updateID and $last_modified did report unchanged-looking matches */
	t_rmtree(dir);
	printf("ok (%zu checks)\n", checks);
	return 0;
}
