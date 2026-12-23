/* Queries with a lower bound on $updateID or $last_modified seed from the log range the bound leaves. Over random mutation
 * histories (property and entity deletes, re-creation, split txns, a clock that stands still and runs backwards) every
 * such query answers exactly like the plain scan, at the latest state and as of earlier txns. The txns hold many records,
 * so a bound that is a txn id is never also a log id by accident. */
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
#include "lgql.h"
#include "lgql_int.h"

#include "opnhelp.h"
#include "check.h"
#include "tmphelp.h"

static int64_t clock_us = 1700000000000000LL;
static unsigned clk_seed = 99;
static int64_t tick(void *ud){
	(void)ud;
	switch(rand_r(&clk_seed) % 8){
	case 0: break;                                              /* two txns in one microsecond */
	case 1: clock_us -= 1 + rand_r(&clk_seed) % 3000000; break; /* the clock stepped back */
	default: clock_us += 1 + rand_r(&clk_seed) % 2000000;
	}
	return clock_us;
}

typedef struct { char *s; size_t n, cap; } sbuf_t;

static void add_tuple(sbuf_t *b, const uint64_t *ids, size_t len){
	char t[32 * 8];
	int k = 0;
	for(size_t i = 0; i < len; i++)
		k += snprintf(t + k, sizeof t - (size_t)k, "%020llu,", (unsigned long long)ids[i]);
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

static int cmpstr(const void *a, const void *b){ return strcmp(*(char *const *)a, *(char *const *)b); }

/* the matches as a sorted list of tuples, duplicates kept; the steps the matcher took */
static int run(lg_graph_txn_t t, const lg_ql_t *q, lg_txnid_t asof, int plain, lg_ql_budget_t *bud, char ***v, size_t *n, char **keep){
	lg_ql_iter_t *it;
	int r = plain ? lg_ql_open_plain(t, q, asof, bud, &it) : lg_ql_open(t, q, asof, bud, &it);
	if(r)
		return r;
	sbuf_t b = { 0 };
	uint64_t ids[LG_QL_MAX_ELEMS];
	while((r = lg_ql_next(it, ids)) > 0)
		add_tuple(&b, ids, lg_ql_len(q));
	int err = r < 0 ? lg_ql_iter_error(it) : 0;
	lg_ql_close(it);
	char *copy = strdup(b.s ? b.s : "");
	free(b.s);
	*keep = copy;
	*v = calloc(strlen(copy) + 2, sizeof **v);
	*n = 0;
	for(char *p = strtok(copy, ";"); p; p = strtok(NULL, ";"))
		(*v)[(*n)++] = p;
	qsort(*v, *n, sizeof **v, cmpstr);
	return err;
}

static size_t seeded, compared, nonempty;

static void same(lg_graph_txn_t t, const char *qs, lg_txnid_t asof){
	lg_ql_t *q;
	CHECK(0 == lg_ql_compile(NULL, qs, NULL, NULL, NULL, &q));
	char **va, **vp, *ka, *kp;
	size_t na, np;
	lg_ql_budget_t ba = { 0 }, bp = { 0 };
	CHECK(0 == run(t, q, asof, 0, &ba, &va, &na, &ka));
	CHECK(0 == run(t, q, asof, 1, &bp, &vp, &np, &kp));
	if(na != np){
		fprintf(stderr, "[%s] asof=%llu: %zu matches seeded, %zu by scan\n", qs, (unsigned long long)asof, na, np);
		exit(1);
	}
	for(size_t i = 0; i < na; i++)
		if(strcmp(va[i], vp[i])){
			fprintf(stderr, "[%s] asof=%llu: match %s differs from %s\n", qs, (unsigned long long)asof, va[i], vp[i]);
			exit(1);
		}
	CHECK(ba.used <= bp.used);
	seeded += ba.used < bp.used;
	nonempty += np > 0;
	compared++;
	free(va); free(vp); free(ka); free(kp);
	lg_ql_free(q);
}

static void setp(lg_graph_txn_t t, lg_entry_t *e, int is_edge, const char *k, int val){
	char v[16];
	int n = snprintf(v, sizeof v, "%d", val);
	lg_prop_t *p = is_edge ? lg_graph_edge_set_json(t, (lg_edge_t *)e, (void *)k, strlen(k), v, (size_t)n)
	                   : lg_graph_node_set_json(t, (lg_node_t *)e, (void *)k, strlen(k), v, (size_t)n);
	CHECK(p);
	lg_mem_free(p);
}

static void delprop(lg_graph_txn_t t, lg_entry_t *e, int is_edge, const char *k){
	lg_prop_t *p = is_edge ? lg_graph_edge_get(t, (lg_edge_t *)e, (void *)k, strlen(k), 0) : lg_graph_node_get(t, (lg_node_t *)e, (void *)k, strlen(k), 0);
	if(p){
		CHECK(lg_graph_delete(t, (lg_entry_t *)p));
		lg_mem_free(p);
	}
}

/* a bound: mostly near the newest txn (a narrow range), sometimes anywhere */
static lg_txnid_t pick_txn(unsigned *seed, lg_txnid_t next){
	if(rand_r(seed) % 3){
		lg_txnid_t back = rand_r(seed) % (next / 10 + 2);
		return back < next - 1 ? next - 1 - back : 1;
	}
	return 1 + rand_r(seed) % (next - 1);
}

/* `$updateID >= x` selects exactly the live nodes that lg_graph_node_update_id puts at txn x or later: the one place the
 * meaning of the number is checked against the library rather than against the other way of running the query */
static void by_update_id(lg_graph_txn_t t, lg_txnid_t x){
	char qs[64];
	snprintf(qs, sizeof qs, "n($updateID>=%llu)", (unsigned long long)x);
	lg_ql_t *q;
	CHECK(0 == lg_ql_compile(NULL, qs, NULL, NULL, NULL, &q));
	char **v, *k;
	size_t got;
	CHECK(0 == run(t, q, 0, 0, NULL, &v, &got, &k));
	free(v); free(k);
	lg_ql_free(q);
	size_t want = 0;
	lg_graph_iter_t it = lg_graph_nodes(t, 0);
	CHECK(it);
	lg_entry_t *e;
	while((e = lg_graph_iter_next(it))){
		lg_txnid_t u = lg_graph_entry_update_id(t, e, 0);
		CHECK(u >= 1 && u < lg_graph_txn_next_id(t));
		want += u >= x;
		lg_mem_free(e);
	}
	lg_graph_iter_close(it);
	CHECK(lg_graph_txn_error(t) == 0);
	if(got != want){
		fprintf(stderr, "[%s]: %zu matches, %zu nodes with an update txn of %llu or later\n", qs, got, want, (unsigned long long)x);
		exit(1);
	}
}

static const char *const NODEQ[] = {
	"n($updateID>=@X)", "n($updateID>@X)", "n($updateID=@X)", "n(type='foo', $updateID>=@X)",
	"n($updateID>=@X, $updateID<@Y)", "n($updateID>=@X, v>1)", "n($updateID=[@X,@Y])",
	"n($updateID>@X)->e()->n()", "n()->e()->n($updateID>=@X)", "n($updateID>=@X)-n($updateID>=@Y)",
	"n(type='foo')->e()->n(type='bar', $updateID>=@X)", "n($updateID>=@X, $last_modified>'@T')",
	"n($last_modified>'@T')", "n($last_modified>='@T')", "n($last_modified='@T')", "n($last_modified>'@T', $last_modified<'@U')",
	"n(type='foo', $last_modified>='@T')", "n($last_modified>'@T')->e()->n()", "n()->e()->n($last_modified>='@T', v)",
	"n($updateID>=1.5)", "n($updateID>='a')", "n($updateID>=@X.0)", "n($last_modified>5)", "n($last_modified>'')", "n($last_modified>'9999')",
	"n($updateID>=@X, $edge_count>1)", "n($updateID>=@X)->e(w>0)->n()",
	"e($updateID>=@X)", "e($updateID>@X)", "e($last_modified>='@T')", "e($last_modified>'@T')->n()", "e($updateID>=@X, w=1)",
	"n()<-e($updateID>=@X)-n()", "n($updateID=0)", "n($updateID>=0)", "n($updateID>99999999999)",
};

/* @X, @Y, @T and @U in a template become the four arguments */
static void fill(char *out, size_t cap, const char *tpl, const char *x, const char *y, const char *t, const char *u){
	size_t n = 0;
	for(; *tpl && n + 40 < cap; tpl++){
		const char *a = NULL;
		if(*tpl == '@')
			a = tpl[1] == 'X' ? x : tpl[1] == 'Y' ? y : tpl[1] == 'T' ? t : u;
		if(!a){
			out[n++] = *tpl;
			continue;
		}
		tpl++;
		n += (size_t)snprintf(out + n, cap - n, "%s", a);
	}
	out[n] = 0;
}

int main(void){
	char dir[] = "/tmp/lg-stampseek-XXXXXX";
	t_tmpdir(dir);
	char path[256];
	snprintf(path, sizeof path, "%s/g", dir);
	lg_t *lg = lg_new();
	lg_set_clock(lg, tick, NULL);
	lg_graph_t g = t_open(lg, path, LG_OPEN_CREATE, NULL);
	CHECK(g);
	unsigned seed = 4242;
	uint64_t nodes[1024], edges[2048];
	size_t nn = 0, ne = 0, serial = 0;

	for(int round = 0; round < 70; round++){
		lg_graph_txn_t t = t_begin(g, NULL, 0);
		CHECK(t);
		int ops = 1 + rand_r(&seed) % (round < 10 ? 250 : 6);
		for(int o = 0; o < ops; o++){
			int op = rand_r(&seed) % 9;
			if(nn < 3)
				op = 0;
			if(op == 0 && nn < 1000){
				char tb[16], vb[32], val[24];
				size_t tn = t_str_doc(tb, rand_r(&seed) % 2 ? "foo" : "bar");
				snprintf(val, sizeof val, "n%zu", rand_r(&seed) % 4 ? serial++ : serial / 2);
				size_t vn = t_str_doc(vb, val);
				lg_node_t *n = t_node_resolve(t, tb, tn, vb, vn); /* an existing name is a re-touch or a re-creation */
				CHECK(n);
				if(rand_r(&seed) % 4)
					setp(t, (lg_entry_t *)n, 0, "v", rand_r(&seed) % 5);
				int known = 0;
				for(size_t i = 0; i < nn; i++)
					known |= nodes[i] == n->id;
				if(!known)
					nodes[nn++] = n->id;
				lg_mem_free(n);
			}else if(op == 1 && ne < 2000){
				lg_node_t *a = lg_graph_node(t, nodes[rand_r(&seed) % nn]), *b = lg_graph_node(t, nodes[rand_r(&seed) % nn]);
				CHECK(a && b);
				if(!a->next && !b->next){
					char tb[16], vb[4];
					size_t tn = t_str_doc(tb, "x"), vn = t_str_doc(vb, "");
					lg_edge_t *e = t_edge_resolve(t, a, b, tb, tn, vb, vn);
					CHECK(e);
					if(rand_r(&seed) % 2)
						setp(t, (lg_entry_t *)e, 1, "w", rand_r(&seed) % 3);
					int known = 0;
					for(size_t i = 0; i < ne; i++)
						known |= edges[i] == e->id;
					if(!known)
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
			}else if(op == 7){
				lg_node_t *n = lg_graph_node(t, nodes[rand_r(&seed) % nn]);
				CHECK(n);
				if(!n->next)
					delprop(t, (lg_entry_t *)n, 0, "v");
				lg_mem_free(n);
			}else if(op == 8 && rand_r(&seed) % 3 == 0){
				CHECK(0 == lg_graph_txn_split(t));
			}
		}
		CHECK(0 == lg_graph_txn_error(t));
		CHECK(0 == lg_graph_txn_commit(t));
		if(round % 3 && round < 60)
			continue;

		t = t_begin(g, NULL, DB_RDONLY);
		CHECK(t);
		lg_txnid_t next = lg_graph_txn_next_id(t);
		CHECK(next > 1 && lg_graph_log_next_id(t) > 2 * next); /* several records per txn, so the two numbering schemes differ */
		for(lg_txnid_t x = 1; x < next; x += 1 + next / 7)
			by_update_id(t, x);
		by_update_id(t, next - 1);
		by_update_id(t, next);
		for(size_t i = 0; i < sizeof NODEQ / sizeof *NODEQ; i++){
			for(int rep = 0; rep < 3; rep++){
				lg_txnid_t x = pick_txn(&seed, next), y = pick_txn(&seed, next);
				if(y < x){
					lg_txnid_t tmp = x;
					x = y;
					y = tmp;
				}
				char ts[LG_STAMP_TEXT], us[LG_STAMP_TEXT], qs[512];
				int64_t a = lg_graph_txn_stamp(t, x), b = lg_graph_txn_stamp(t, y);
				CHECK(a && b);
				/* a stamp itself, one microsecond either side of it, or a coarse prefix */
				lg_graph_stamp_text(a + (rand_r(&seed) % 3) - 1, ts);
				lg_graph_stamp_text(b, us);
				if(rand_r(&seed) % 6 == 0)
					ts[13] = 0;
				char xs[24], ys[24];
				snprintf(xs, sizeof xs, "%llu", (unsigned long long)x);
				snprintf(ys, sizeof ys, "%llu", (unsigned long long)y);
				fill(qs, sizeof qs, NODEQ[i], xs, ys, ts, us);
				same(t, qs, 0);
				same(t, qs, 1 + rand_r(&seed) % (next + 1)); /* as of an earlier txn, or the present */
			}
		}
		lg_graph_txn_abort(t);
	}

	/* the seed is what makes a narrow query cheap: it fits a budget the scan blows */
	{
		lg_graph_txn_t t = t_begin(g, NULL, DB_RDONLY);
		CHECK(t);
		lg_txnid_t next = lg_graph_txn_next_id(t);
		char qs[64];
		snprintf(qs, sizeof qs, "n($updateID>=%llu)", (unsigned long long)(next - 2));
		lg_ql_t *q;
		CHECK(0 == lg_ql_compile(NULL, qs, NULL, NULL, NULL, &q));
		char **v, *k;
		size_t n;
		lg_ql_budget_t b1 = { .max = 40 }, b2 = { .max = 40 };
		CHECK(0 == run(t, q, 0, 0, &b1, &v, &n, &k));
		free(v); free(k);
		CHECK(run(t, q, 0, 1, &b2, &v, &n, &k) != 0);
		free(v); free(k);
		lg_ql_free(q);
		lg_graph_txn_abort(t);
	}

	lg_graph_close(g);
	lg_free(lg);
	t_rmtree(dir);
	CHECK(seeded > compared / 8 && nonempty > compared / 4);
	printf("ok (%zu queries, %zu seeded from the log, %zu with matches)\n", compared, seeded, nonempty);
	return 0;
}
