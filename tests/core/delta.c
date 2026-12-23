/* delta op: change sets between txn positions; record ids ($ID) are log ids and differ from the txn ids around them. */
#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#include "graph_int.h"
#include "delta.h"
#include "ingest.h"
#include "job.h"
#include "jsb.h"
#include "idhelp.h"
#include "lg.h"
#include "db.h"
#include "value.h"
#include "jobhelp.h"

#include "opnhelp.h"
#include "check.h"
#include "tmphelp.h"
#include "jsonhelp.h"

static lg_t *lg;
static char dir[] = "/tmp/lg-delta-XXXXXX";
static char id[LG_JOB_ID_MAX + 1];
static lg_graph_t g;
static lg_graph_txn_t t;

static int64_t clock_us = 1700000000000000LL;
static int64_t fake_clock(void *ud){ (void)ud; return clock_us; }

static void enc(const char *json, uint8_t **b, size_t *n){ CHECK(0 == lg_value_encode(NULL, json, strlen(json), b, n)); }

static void begin(void){
	clock_us += 1000000; /* one second per write txn */
	CHECK(0 == lg_job_open(lg, id, 0, NULL, NULL, &g));
	t = t_begin(g, NULL, 0);
	CHECK(t);
}
static void commit(void){
	CHECK(0 == lg_graph_txn_commit(t));
	lg_graph_close(g);
}

static uint64_t job_stamp(void){
	lg_graph_t r;
	uint64_t s = 0;
	CHECK(0 == lg_job_open(lg, id, LG_RDONLY, NULL, NULL, &r));
	CHECK(0 == lg_graph_stamp(r, &s));
	lg_graph_close(r);
	return s;
}

static void post(const char *json){
	CHECK(0 == t_ingest(t, json, 0));
}

static lg_node_t *node(const char *type, const char *value, int create){
	uint8_t *x, *y;
	size_t xn, yn;
	char q[64];
	enc(type, &x, &xn);
	snprintf(q, sizeof q, "\"%s\"", value);
	enc(q, &y, &yn);
	lg_node_t *n = create ? t_node_resolve(t, x, xn, y, yn) : t_node_lookup(t, x, xn, y, yn, 0);
	lg_mem_free(x); lg_mem_free(y);
	CHECK(n);
	return n;
}

// takes ownership of n
static void set(lg_node_t *n, const char *key, const char *json){
	lg_prop_t *p = lg_graph_node_set_json(t, n, (void *)key, strlen(key), json, strlen(json));
	CHECK(p);
	lg_mem_free(p);
	lg_mem_free(n);
}

// runs lg_delta in a fresh read txn; returns items as a JSON array
static char out[16384], raw[16384]; /* out has the $last_modified stamps stripped; raw keeps them */
static lg_txnid_t last_next;
static int last_more;
static unsigned with;
static const char *delta_to(lg_txnid_t pos, lg_txnid_t stop, size_t limit){
	lg_graph_t rg;
	CHECK(0 == lg_job_open(lg, id, LG_RDONLY, NULL, NULL, &rg));
	lg_graph_txn_t rt = t_begin(rg, NULL, DB_RDONLY);
	CHECK(rt);
	lg_jbuf_t items = { 0 };
	CHECK(0 == lg_delta(rt, pos, stop, limit, with, &items, &last_next, &last_more));
	lg_graph_txn_abort(rt);
	lg_graph_close(rg);
	lg_jbuf_t doc = { 0 };
	lg_jbuf_byte(&doc, JSB_ARR);
	lg_jbuf_add(&doc, items.p, items.n);
	lg_jbuf_byte(&doc, JSB_ARR_END);
	lg_jbuf_byte(&doc, JSB_DOC_END);
	CHECK(!doc.err && !items.err);
	char *j;
	size_t jn;
	CHECK(0 == lg_value_decode(NULL, doc.p, doc.n, &j, &jn));
	CHECK(jn < sizeof out);
	memcpy(raw, j, jn);
	raw[jn] = 0;
	lg_mem_free(j);
	{
		static const char U[] = ",\"$updateID\":", K[] = ",\"$last_modified\":\"";
		char *w = out;
		for(const char *r = raw; *r; ){
			if(!strncmp(r, U, sizeof U - 1)){
				r += sizeof U - 1;
				while(*r >= '0' && *r <= '9')
					r++;
			}else if(!strncmp(r, K, sizeof K - 1)){
				CHECK(strlen(r) >= sizeof K - 1 + 28 && r[sizeof K - 1 + 27] == '"');
				r += sizeof K - 1 + 28;
			}else
				*w++ = *r++;
		}
		*w = 0;
	}
	free(items.p);
	free(doc.p);
	return out;
}

static const char *delta(lg_txnid_t pos, size_t limit){ return delta_to(pos, 0, limit); }

static lg_txnid_t end_pos(void){
	lg_graph_t rg;
	CHECK(0 == lg_job_open(lg, id, LG_RDONLY, NULL, NULL, &rg));
	lg_graph_txn_t rt = t_begin(rg, NULL, DB_RDONLY);
	lg_txnid_t e = lg_graph_txn_next_id(rt);
	lg_graph_txn_abort(rt);
	lg_graph_close(rg);
	return e;
}

static const char *EDGE_AB = "{\"edges\":[{\"type\":\"e\",\"$src\":{\"type\":\"t\",\"value\":\"a\"},\"$tgt\":{\"type\":\"t\",\"value\":\"b\"}}]}";

static void del(lg_node_t *n){ CHECK(lg_graph_delete(t, (lg_entry_t *)n)); lg_mem_free(n); }

// an edge of type "e" from the node a to the node b, both already there
static void edge_between(const char *a, const char *b){
	uint8_t *et;
	size_t etn;
	enc("\"e\"", &et, &etn);
	lg_node_t *x = node("\"t\"", a, 0), *y = node("\"t\"", b, 0);
	lg_edge_t *e = t_edge_resolve(t, x, y, et, etn, NULL, 0);
	CHECK(e && e->is_new);
	lg_mem_free(e); lg_mem_free(x); lg_mem_free(y); lg_mem_free(et);
}

/* a node deletion takes its edges with it, whatever else the txn holds. Edges that predate the range come back as deletions,
 * edges born and cut inside it are left out (one is created by the very txn that deletes its node), and each range gives the
 * same answer however many txns it spans. Record ids and txn ids differ throughout: three txns, eleven records. */
static void cascade(void){
	CHECK(0 == t_job_create(lg, NULL, NULL, NULL, NULL, id)); /* a job of its own: the record ids below are exact */
	begin(); /* txn 1: p=1 q=2 r=3, edges p>q=4 q>r=5 */
	post("{\"nodes\":[{\"type\":\"t\",\"value\":\"p\"},{\"type\":\"t\",\"value\":\"q\"},{\"type\":\"t\",\"value\":\"r\"}],"
	     "\"edges\":[{\"type\":\"e\",\"$src\":{\"type\":\"t\",\"value\":\"p\"},\"$tgt\":{\"type\":\"t\",\"value\":\"q\"}},"
	     "{\"type\":\"e\",\"$src\":{\"type\":\"t\",\"value\":\"q\"},\"$tgt\":{\"type\":\"t\",\"value\":\"r\"}}]}");
	commit();
	begin(); /* txn 2: s=6, edge q>s=7, r.k=8, edge r>p=9, then q is deleted (record 10) */
	lg_mem_free(node("\"t\"", "s", 1));
	edge_between("q", "s");
	set(node("\"t\"", "r", 0), "k", "1");
	edge_between("r", "p");
	del(node("\"t\"", "q", 0));
	commit();
	CHECK(end_pos() == 3);

	const char *P = "[1,{\"$ID\":1,\"type\":\"t\",\"value\":\"p\"}]", *S = "[1,{\"$ID\":6,\"type\":\"t\",\"value\":\"s\"}]",
	           *R = "[1,{\"$ID\":3,\"type\":\"t\",\"value\":\"r\",\"k\":1}]", *Q_DEL = "[5,{\"$ID\":2,\"type\":\"t\",\"value\":\"q\"}]",
	           *E4 = "[2,{\"$ID\":9,\"type\":\"e\",\"value\":null,\"$srcID\":3,\"$tgtID\":1}]";
	char want[1024];
	/* from the start q and its three edges never existed as far as the range shows; edge 7 died with the txn that made it */
	snprintf(want, sizeof want, "[%s,%s,%s,%s]", P, R, S, E4);
	CHECK_STR(delta(0, 0), want);
	CHECK_STR(delta(1, 0), want);
	/* from txn 2: q and edges 4, 5 existed before it; edge 7 is born and cut inside it, so only the survivors and the deletions */
	snprintf(want, sizeof want, "[%s,%s,%s,%s,[6,{\"$ID\":4}],[6,{\"$ID\":5}],%s]", P, Q_DEL, R, S, E4);
	CHECK_STR(delta(2, 0), want);
	CHECK(last_next == 3 && !last_more);

	begin(); /* txn 3: r is deleted (record 11); edge 5 went with q, edge 9 goes now */
	del(node("\"t\"", "r", 0));
	commit();
	CHECK(end_pos() == 4);
	snprintf(want, sizeof want, "[%s,%s]", P, S);
	CHECK_STR(delta(0, 0), want);
	/* r and edge 9 were born in the range [1, 4) and die in it: gone; across [2, 4) r predates it, edge 9 does not */
	snprintf(want, sizeof want, "[%s,%s,[5,{\"$ID\":3,\"type\":\"t\",\"value\":\"r\"}],%s,[6,{\"$ID\":4}],[6,{\"$ID\":5}]]", P, Q_DEL, S);
	CHECK_STR(delta(2, 0), want);
	/* the last txn alone: r goes, and with it only the edge it still had (5 was already gone) */
	CHECK_STR(delta(3, 0), "[[5,{\"$ID\":3,\"type\":\"t\",\"value\":\"r\"}],[6,{\"$ID\":9}]]");
	CHECK_STR(delta(4, 0), "[]");

	/* going back: from pos 4 (the state after txn 3) the txns are undone newest first and the items are the state reached.
	 * One txn back, r and edge 9 return; q's edges stay gone */
	snprintf(want, sizeof want, "[%s,%s]", R, E4);
	CHECK_STR(delta_to(4, 2, 0), want);
	CHECK(last_next == 3 && !last_more);
	/* two back: p, q and r as txn 1 left them (r has no k yet), edges 4 and 5 are there, s is gone, and edges 7 and 9 were never held */
	CHECK_STR(delta_to(4, 1, 0),
	          "[[1,{\"$ID\":1,\"type\":\"t\",\"value\":\"p\"}],[1,{\"$ID\":2,\"type\":\"t\",\"value\":\"q\"}],"
	          "[1,{\"$ID\":3,\"type\":\"t\",\"value\":\"r\"}],[5,{\"$ID\":6,\"type\":\"t\",\"value\":\"s\"}],"
	          "[2,{\"$ID\":4,\"type\":\"e\",\"value\":null,\"$srcID\":1,\"$tgtID\":2}],"
	          "[2,{\"$ID\":5,\"type\":\"e\",\"value\":null,\"$srcID\":2,\"$tgtID\":3}]]");
	CHECK(last_next == 2 && !last_more);
	/* a bound is a txn id, inclusive: forward it stops after that txn, and at or past the end it is no bound */
	char all[sizeof out], back[sizeof out];

	CHECK_STR(delta_to(1, 1, 0), /* what txn 1 made: the rewind above, less the deletion of what it did not */
	          "[[1,{\"$ID\":1,\"type\":\"t\",\"value\":\"p\"}],[1,{\"$ID\":2,\"type\":\"t\",\"value\":\"q\"}],"
	          "[1,{\"$ID\":3,\"type\":\"t\",\"value\":\"r\"}],"
	          "[2,{\"$ID\":4,\"type\":\"e\",\"value\":null,\"$srcID\":1,\"$tgtID\":2}],"
	          "[2,{\"$ID\":5,\"type\":\"e\",\"value\":null,\"$srcID\":2,\"$tgtID\":3}]]");
	CHECK(last_next == 2 && !last_more);
	strcpy(all, delta(1, 0));
	CHECK_STR(delta_to(1, 3, 0), all);
	CHECK(last_next == 4 && !last_more);
	CHECK_STR(delta_to(1, 99, 0), all);
	/* a pos at the bound has nothing to say; going back from the end of the log works the same, however far past it pos is */
	CHECK_STR(delta_to(3, 2, 0), "[]");
	CHECK(last_next == 3 && !last_more);
	strcpy(back, delta_to(4, 2, 0));
	CHECK_STR(delta_to(9, 2, 0), back);
	/* a small limit still ends on a txn: one txn back at a time */
	delta_to(4, 1, 1);
	CHECK(last_next == 3 && last_more);
	delta_to(last_next, 1, 1);
	CHECK(last_next == 2 && !last_more);
}

// runs lg_writes in a fresh read txn over [pos, to); returns the records as a JSON array
static const char *writes(lg_txnid_t pos, lg_txnid_t to, size_t limit){
	lg_graph_t rg;
	CHECK(0 == lg_job_open(lg, id, LG_RDONLY, NULL, NULL, &rg));
	lg_graph_txn_t rt = t_begin(rg, NULL, DB_RDONLY);
	CHECK(rt);
	lg_jbuf_t items = { 0 };
	CHECK(0 == lg_writes(rt, pos, to, limit, &items, &last_next, &last_more));
	lg_graph_txn_abort(rt);
	lg_graph_close(rg);
	lg_jbuf_t doc = { 0 };
	lg_jbuf_byte(&doc, JSB_ARR);
	lg_jbuf_add(&doc, items.p, items.n);
	lg_jbuf_byte(&doc, JSB_ARR_END);
	lg_jbuf_byte(&doc, JSB_DOC_END);
	CHECK(!doc.err && !items.err);
	char *j;
	size_t jn;
	CHECK(0 == lg_value_decode(NULL, doc.p, doc.n, &j, &jn));
	CHECK(jn < sizeof out);
	memcpy(out, j, jn);
	out[jn] = 0;
	lg_mem_free(j);
	free(items.p);
	free(doc.p);
	return out;
}

/* the log read entry by entry: what delta calls gone (q, its edges, a replaced value) is named in the txn that did it. Continues
 * the job cascade() left: txns 1 to 3, records 1 to 11. */
static void history(void){
	const char *N_P = "{\"$txn\":1,\"$op\":\"add\",\"$kind\":\"node\",\"$ID\":1,\"type\":\"t\",\"value\":\"p\"}",
	           *N_Q = "{\"$txn\":1,\"$op\":\"add\",\"$kind\":\"node\",\"$ID\":2,\"type\":\"t\",\"value\":\"q\"}",
	           *N_R = "{\"$txn\":1,\"$op\":\"add\",\"$kind\":\"node\",\"$ID\":3,\"type\":\"t\",\"value\":\"r\"}",
	           *E_4 = "{\"$txn\":1,\"$op\":\"add\",\"$kind\":\"edge\",\"$ID\":4,\"$srcID\":1,\"$tgtID\":2,\"type\":\"e\",\"value\":null}",
	           *E_5 = "{\"$txn\":1,\"$op\":\"add\",\"$kind\":\"edge\",\"$ID\":5,\"$srcID\":2,\"$tgtID\":3,\"type\":\"e\",\"value\":null}";
	char want[2048];
	snprintf(want, sizeof want, "[%s,%s,%s,%s,%s]", N_P, N_Q, N_R, E_4, E_5);
	CHECK_STR(writes(1, 2, 0), want);
	CHECK_STR(writes(0, 2, 0), want);

	/* txn 2: the node s, its edge from q, r.k, the edge r>p, then q goes with the edges it still has: 4, 5 and 7 (born in this txn) */
	CHECK_STR(writes(2, 3, 0),
	    "[{\"$txn\":2,\"$op\":\"add\",\"$kind\":\"node\",\"$ID\":6,\"type\":\"t\",\"value\":\"s\"},"
	    "{\"$txn\":2,\"$op\":\"add\",\"$kind\":\"edge\",\"$ID\":7,\"$srcID\":2,\"$tgtID\":6,\"type\":\"e\",\"value\":null},"
	    "{\"$txn\":2,\"$op\":\"set\",\"$kind\":\"prop\",\"$ID\":3,\"$on\":\"node\",\"$path\":[\"k\"],\"$value\":1},"
	    "{\"$txn\":2,\"$op\":\"add\",\"$kind\":\"edge\",\"$ID\":9,\"$srcID\":3,\"$tgtID\":1,\"type\":\"e\",\"value\":null},"
	    "{\"$txn\":2,\"$op\":\"delete\",\"$kind\":\"node\",\"$ID\":2,\"type\":\"t\",\"value\":\"q\"},"
	    "{\"$txn\":2,\"$op\":\"delete\",\"$kind\":\"edge\",\"$ID\":4,\"$srcID\":1,\"$tgtID\":2,\"$cascade\":2,\"type\":\"e\",\"value\":null},"
	    "{\"$txn\":2,\"$op\":\"delete\",\"$kind\":\"edge\",\"$ID\":5,\"$srcID\":2,\"$tgtID\":3,\"$cascade\":2,\"type\":\"e\",\"value\":null},"
	    "{\"$txn\":2,\"$op\":\"delete\",\"$kind\":\"edge\",\"$ID\":7,\"$srcID\":2,\"$tgtID\":6,\"$cascade\":2,\"type\":\"e\",\"value\":null}]");
	CHECK(last_next == 3 && !last_more);

	/* txn 3: r goes with the one edge it still had; 5 went with q */
	CHECK_STR(writes(3, 0, 0),
	    "[{\"$txn\":3,\"$op\":\"delete\",\"$kind\":\"node\",\"$ID\":3,\"type\":\"t\",\"value\":\"r\"},"
	    "{\"$txn\":3,\"$op\":\"delete\",\"$kind\":\"edge\",\"$ID\":9,\"$srcID\":3,\"$tgtID\":1,\"$cascade\":3,\"type\":\"e\",\"value\":null}]");
	CHECK(last_next == 4 && !last_more);
	CHECK_STR(writes(4, 0, 0), "[]");
	CHECK(last_next == 4 && !last_more);

	/* a limit stops at a txn boundary: the first txn is read whole, and the answer says where to resume */
	CHECK(strlen(writes(1, 0, 1)) == strlen(want));
	CHECK(last_next == 2 && last_more);
	writes(1, 0, 6); /* txn 1 holds five records: under the limit, so txn 2 is read too */
	CHECK(last_next == 3 && last_more);
	writes(1, 3, 0); /* the bound is exclusive */
	CHECK(last_next == 3 && !last_more);
	writes(1, 2, 1); /* a bound the first txn already meets */
	CHECK(last_next == 2 && !last_more);
	writes(1, 100, 0); /* a bound past the end is the end */
	CHECK(last_next == 4 && !last_more);

	/* a value replaced and then unset: each write shows what it wrote, the unset what it took away */
	begin(); /* txn 4 */
	set(node("\"t\"", "s", 0), "k", "1");
	commit();
	begin(); /* txn 5 */
	set(node("\"t\"", "s", 0), "k", "{\"a\":[2]}");
	commit();
	begin(); /* txn 6 */
	{
		lg_node_t *n = node("\"t\"", "s", 0);
		lg_graph_node_unset(t, n, "k", 1);
		lg_mem_free(n);
	}
	commit();
	CHECK_STR(writes(4, 0, 0),
	    "[{\"$txn\":4,\"$op\":\"set\",\"$kind\":\"prop\",\"$ID\":6,\"$on\":\"node\",\"$path\":[\"k\"],\"$value\":1},"
	    "{\"$txn\":5,\"$op\":\"set\",\"$kind\":\"prop\",\"$ID\":6,\"$on\":\"node\",\"$path\":[\"k\"],\"$value\":{\"a\":[2]}},"
	    "{\"$txn\":6,\"$op\":\"delete\",\"$kind\":\"prop\",\"$ID\":6,\"$on\":\"node\",\"$path\":[\"k\"],\"$value\":{\"a\":[2]}}]");
}

int main(void){
	t_tmpdir(dir);
	lg = lg_new();
	CHECK(!lg_set_dir(lg, dir));
	lg_set_clock(lg, fake_clock, NULL);
	CHECK(0 == t_job_create(lg, NULL, NULL, NULL, NULL, id));

	/* empty log: nothing, cursor at the end */
	CHECK_STR(delta(0, 0), "[]");
	CHECK(last_next == 1 && !last_more);
	CHECK_STR(delta(1, 0), "[]");

	begin();
	post("{\"nodes\":[{\"type\":\"t\",\"value\":\"a\",\"$depth\":0},{\"type\":\"t\",\"value\":\"b\",\"$depth\":0}]}");
	post(EDGE_AB);
	commit();
	lg_txnid_t pA = end_pos();
	begin();
	set(node("\"t\"", "a", 0), "color", "\"red\"");
	commit();
	lg_txnid_t pB = end_pos();
	begin();
	set(node("\"t\"", "a", 0), "color", "\"blue\"");
	post("{\"meta\":{\"title\":\"x\"},\"edges\":[{\"type\":\"e\",\"$src\":{\"type\":\"t\",\"value\":\"b\"},\"$tgt\":{\"type\":\"t\",\"value\":\"c\"}}]}");
	commit();
	lg_txnid_t pC = end_pos();
	begin();
	lg_node_t *z = node("\"t\"", "z", 1);
	lg_mem_free(z);
	commit();
	lg_txnid_t pD = end_pos();
	begin();
	del(node("\"t\"", "z", 0));
	commit();
	lg_txnid_t pE = end_pos();
	begin();
	del(node("\"t\"", "b", 0));
	commit();
	lg_txnid_t pF = end_pos();
	/* six txns; the first wrote five records and the third six, so none of these is the log id it follows */
	CHECK(pA == 2 && pB == 3 && pC == 4 && pD == 5 && pE == 6 && pF == 7);

	/* whole history: z, b and their edges were created and deleted inside the range, so only survivors remain;
	 * graph props come first and nodes carry the derived props from their own txn */
	const char *FULL = "[[1,{\"$ID\":1,\"type\":\"t\",\"value\":\"a\",\"$depth\":0,\"color\":\"blue\"}],"
	                   "[1,{\"$ID\":9,\"type\":\"t\",\"value\":\"c\"}]]";
	CHECK_STR(delta(0, 0), FULL);
	CHECK(last_next == pF && !last_more);
	CHECK_STR(delta(1, 0), FULL);
	/* every live node and edge carries the time of its last change as a virtual $last_modified, strcmp-ordered:
	 * a took its color and c was created in txn 3, b and its edge are from txn 1; $updateID is that txn */
	CHECK(strstr(raw, "\"color\":\"blue\",\"$updateID\":3,\"$last_modified\":\"2023-11-14T22:13:23.000000Z\""));
	CHECK(strstr(raw, "\"value\":\"c\",\"$updateID\":3,\"$last_modified\":\"2023-11-14T22:13:23.000000Z\""));
	/* the meta item is opt-in for lg_delta (the HTTP delta always asks): a first read gets the whole meta as the body */
	with = LG_DELTA_WITH_META;
	CHECK(strstr(delta(0, 0), "[[0,{\"meta\":{\"$updateID\":3,\"title\":\"x\"},\"remove\":[]}],[1,{\"$ID\":1,") == out);
	with = 0;

	/* from after txn A: b and edge 5 existed before, so they come as deletions (edges with just an ID); the new
	 * edge 12 died in range and is omitted; a property update arrives on its owner once, as the latest value */
	const char *FROM_A = "[[1,{\"$ID\":1,\"type\":\"t\",\"value\":\"a\",\"$depth\":0,\"color\":\"blue\"}],"
	                     "[5,{\"$ID\":3,\"type\":\"t\",\"value\":\"b\"}],[1,{\"$ID\":9,\"type\":\"t\",\"value\":\"c\"}],[6,{\"$ID\":5}]]";
	CHECK_STR(delta(pA, 0), FROM_A);
	CHECK_STR(delta(pB, 0), FROM_A);

	/* a single txn: a new edge brings its endpoints along */
	CHECK_STR(delta(pB, 1),
	       "[[1,{\"$ID\":1,\"type\":\"t\",\"value\":\"a\",\"$depth\":0,\"color\":\"blue\"}],"
	       "[1,{\"$ID\":3,\"type\":\"t\",\"value\":\"b\",\"$depth\":0}],[1,{\"$ID\":9,\"type\":\"t\",\"value\":\"c\"}],"
	       "[2,{\"$ID\":10,\"type\":\"e\",\"value\":null,\"$srcID\":3,\"$tgtID\":9}]]");
	CHECK(last_next == pC && last_more);
	CHECK(strstr(raw, "\"value\":\"b\",\"$depth\":0,\"$updateID\":1,\"$last_modified\":\"2023-11-14T22:13:21.000000Z\""));
	CHECK(strstr(raw, "\"$srcID\":3,\"$tgtID\":9,\"$updateID\":3,\"$last_modified\":\"2023-11-14T22:13:23.000000Z\""));
	/* deletions carry no stamp */
	delta(pC, 0);
	CHECK(!strstr(raw, "last_modified"));

	/* deleting a node lists its cascaded edges; z (created in D) is deleted in E */
	CHECK_STR(delta(pC, 0), "[[5,{\"$ID\":3,\"type\":\"t\",\"value\":\"b\"}],[6,{\"$ID\":5}],[6,{\"$ID\":10}]]");
	CHECK_STR(delta(pD, 0), "[[5,{\"$ID\":3,\"type\":\"t\",\"value\":\"b\"}],[5,{\"$ID\":11,\"type\":\"t\",\"value\":\"z\"}],[6,{\"$ID\":5}],[6,{\"$ID\":10}]]");
	CHECK_STR(delta(pE, 0), "[[5,{\"$ID\":3,\"type\":\"t\",\"value\":\"b\"}],[6,{\"$ID\":5}],[6,{\"$ID\":10}]]");

	/* at or past the end: nothing, cursor is the end */
	CHECK_STR(delta(pF, 0), "[]");
	CHECK(last_next == pF && !last_more);
	CHECK_STR(delta(pF + 50, 0), "[]");
	CHECK(last_next == pF && !last_more);

	/* the budget counts distinct objects and pages end on txn boundaries; the pages together reach the end state */
	delta(0, 4);
	CHECK(last_next == pC && last_more);
	{
		static char all[8192];
		lg_txnid_t pos = 0;
		int pages = 0;
		do{
			strcat(all, delta(pos, 1));
			CHECK(last_next > pos);
			/* a page never shows a change from beyond the txn it ends on: every $updateID is before the cursor */
			for(const char *u = raw; (u = strstr(u, "\"$updateID\":")); ){
				u += 12;
				CHECK((lg_txnid_t)strtoull(u, NULL, 10) < last_next);
			}
			pos = last_next;
			pages++;
		}while(last_more);
		CHECK(pos == pF && pages == 6);
		CHECK(strstr(all, "\"color\":\"red\"") && strstr(all, "\"color\":\"blue\""));
		CHECK(strstr(all, "[1,{\"$ID\":9,\"type\":\"t\",\"value\":\"c\"}]"));
		CHECK(strstr(all, "[6,{\"$ID\":10}]"));
	}

	/* unsetting a property is a change to its owner, which comes back without it */
	begin();
	lg_node_t *a = node("\"t\"", "a", 0);
	lg_prop_t *color = lg_graph_node_get(t, a, "color", 5, 0);
	CHECK(color);
	lg_graph_node_unset(t, a, "color", 5);
	lg_mem_free(lg_graph_set_json(t, "note", 4, "1", 1)); /* a graph property: no node's change, one record (the ids below count it) */
	lg_mem_free(color); lg_mem_free(a);
	commit();
	lg_txnid_t pG = end_pos();
	CHECK_STR(delta(pF, 0), "[[1,{\"$ID\":1,\"type\":\"t\",\"value\":\"a\",\"$depth\":0}]]");
	CHECK(last_next == pG);

	/* a node deletion is one log record; it takes the node's incident edges and the properties of both with it. The
	 * same identities created again are new records with none of the old properties. */
	begin();
	post("{\"nodes\":[{\"type\":\"t\",\"value\":\"p\",\"k\":1},{\"type\":\"t\",\"value\":\"q\"}],"
	     "\"edges\":[{\"type\":\"e\",\"$src\":{\"type\":\"t\",\"value\":\"p\"},\"$tgt\":{\"type\":\"t\",\"value\":\"q\"},\"w\":2}]}");
	commit();
	begin();
	{
		uint8_t *et;
		size_t etn;
		enc("\"e\"", &et, &etn);
		lg_node_t *p = node("\"t\"", "p", 0), *q = node("\"t\"", "q", 0);
		lg_edge_t *pq = t_edge_lookup(t, p, q, et, etn, NULL, 0, 0);
		CHECK(pq);
		lg_prop_t *pk = lg_graph_node_get(t, p, "k", 1, 0), *pw = lg_graph_edge_get(t, pq, "w", 1, 0);
		CHECK(pk && pw);
		size_t edges_before = lg_graph_edges_count(t, 0);
		CHECK(lg_graph_delete(t, (lg_entry_t *)p));
		CHECK(lg_graph_edges_count(t, 0) == edges_before - 1);
		{
			uint8_t *x, *y;
			size_t xn, yn;
			enc("\"t\"", &x, &xn);
			enc("\"p\"", &y, &yn);
			CHECK(!t_node_lookup(t, x, xn, y, yn, 0));
			lg_mem_free(x); lg_mem_free(y);
		}
		CHECK(!t_edge_lookup(t, p, q, et, etn, NULL, 0, 0));
		lg_mem_free(pk); lg_mem_free(pw); lg_mem_free(pq); lg_mem_free(p); lg_mem_free(q); lg_mem_free(et);
	}
	commit();
	begin();
	{
		uint8_t *et;
		size_t etn;
		enc("\"e\"", &et, &etn);
		lg_node_t *p = node("\"t\"", "p", 1), *q = node("\"t\"", "q", 0);
		CHECK(p->is_new);
		CHECK(!lg_graph_node_get(t, p, "k", 1, 0));
		lg_edge_t *pq = t_edge_resolve(t, p, q, et, etn, NULL, 0);
		CHECK(pq && pq->is_new && !lg_graph_edge_get(t, pq, "w", 1, 0));
		lg_mem_free(pq); lg_mem_free(p); lg_mem_free(q); lg_mem_free(et);
	}
	commit();

	#define NOWBODY "[1,{\"$ID\":1,\"type\":\"t\",\"value\":\"a\",\"$depth\":0}],[1,{\"$ID\":9,\"type\":\"t\",\"value\":\"c\"}],[1,{\"$ID\":18,\"type\":\"t\",\"value\":\"q\"}],[1,{\"$ID\":22,\"type\":\"t\",\"value\":\"p\"}],[2,{\"$ID\":23,\"type\":\"e\",\"value\":null,\"$srcID\":22,\"$tgtID\":18}]]"
	#define NOW "[" NOWBODY
	/* graph-level changes alone are a meta item */
	begin();
	post("{\"meta\":{\"title\":\"y\"}}");
	commit();
	CHECK_STR(delta(0, 0), NOW);
	with = LG_DELTA_WITH_META;
	CHECK_STR(delta(0, 0), "[[0,{\"meta\":{\"$updateID\":11,\"title\":\"y\"},\"remove\":[]}]," NOWBODY);

	/* the meta item is a diff from the reader's position: only what changed, with the new entries of a set; going back,
	 * what the undone txns added is listed for removal; a change to the config alone is no item */
	{
		begin();
		post("{\"meta\":{\"tags\":[\"a\",\"b\"],\"o\":{\"x\":1,\"y\":{\"z\":1}},\"s\":{\"k\":1}}}");
		commit();
		delta(0, 0);
		const lg_txnid_t p1 = last_next;
		begin();
		post("{\"meta\":{\"tags\":[\"c\",\"a\"],\"o\":{\"x\":1,\"y\":{\"w\":2}},\"n\":5,\"s\":\"flat\"}}");
		commit();
		char want[512];
		snprintf(want, sizeof want, "[[0,{\"meta\":{\"$updateID\":%llu,\"tags\":[\"c\"],\"o\":{\"y\":{\"w\":2}},\"s\":\"flat\",\"n\":5},\"remove\":[]}]]", (unsigned long long)p1);
		CHECK_STR(delta(p1, 0), want);
		const lg_txnid_t p2 = last_next;
		snprintf(want, sizeof want, "[[0,{\"meta\":{\"$updateID\":%llu,\"s\":{\"k\":1}},\"remove\":[[\"tags\",\"c\"],[\"o\",\"y\",\"w\"],[\"n\"]]}]]", (unsigned long long)p1 - 1);
		CHECK_STR(delta_to(p2, p1 - 1, 0), want);
		begin();
		post("{\"config\":{\"priority\":7}}");
		commit();
		CHECK_STR(delta(p2, 0), "[]");
		begin();
		post("{\"meta\":{\"n\":6}}");
		commit();
		snprintf(want, sizeof want, "[[0,{\"meta\":{\"$updateID\":%llu,\"n\":6},\"remove\":[]}]]", (unsigned long long)p2 + 1);
		CHECK_STR(delta(p2, 0), want); /* the config's txn p2 did not move it */
		delta(0, 0);
		const lg_txnid_t p3 = last_next;
		begin();
		post("{\"meta\":{\"tags\":[\"a\"],\"o\":{\"x\":1}}}"); /* nothing new: the txn changes no value */
		commit();
		CHECK_STR(delta(p3, 0), "[]");
	}

	/* a node deletion takes only its own incident edges out of the live counts, and a self-loop counts once */
	begin();
	post("{\"nodes\":[{\"type\":\"t\",\"value\":\"x\"},{\"type\":\"t\",\"value\":\"y\"},{\"type\":\"t\",\"value\":\"z\"}],"
	     "\"edges\":[{\"type\":\"e\",\"$src\":{\"type\":\"t\",\"value\":\"x\"},\"$tgt\":{\"type\":\"t\",\"value\":\"y\"}},"
	     "{\"type\":\"e\",\"$src\":{\"type\":\"t\",\"value\":\"y\"},\"$tgt\":{\"type\":\"t\",\"value\":\"z\"}},"
	     "{\"type\":\"e\",\"$src\":{\"type\":\"t\",\"value\":\"z\"},\"$tgt\":{\"type\":\"t\",\"value\":\"z\"}},"
	     "{\"type\":\"e\",\"$src\":{\"type\":\"t\",\"value\":\"x\"},\"$tgt\":{\"type\":\"t\",\"value\":\"z\"}}]}");
	commit();
	begin();
	{
		size_t nodes = lg_graph_nodes_count(t, 0), edges = lg_graph_edges_count(t, 0);
		lg_node_t *z = node("\"t\"", "z", 0);
		CHECK(lg_graph_delete(t, (lg_entry_t *)z));
		lg_mem_free(z);
		CHECK(lg_graph_nodes_count(t, 0) == nodes - 1);
		CHECK(lg_graph_edges_count(t, 0) == edges - 3);
	}
	commit();

	cascade();
	history();

	/* the change stamp holds still across reads and moves when a write commits */
	{
		uint64_t s0 = job_stamp(), s1;
		CHECK(s0 && job_stamp() == s0);
		CHECK(delta(0, 0));
		CHECK(job_stamp() == s0);
		begin();
		post("{\"nodes\":[{\"type\":\"t\",\"value\":\"stamp\",\"$depth\":0}]}");
		commit();
		s1 = job_stamp();
		CHECK(s1 != s0);
		begin();
		del(node("\"t\"", "stamp", 0));
		commit();
		CHECK(job_stamp() != s1);
	}

	/* a transaction time past the years the stamp text can show is refused, not rendered into a short buffer */
	clock_us = INT64_MAX - 2000000; /* begin() adds a second */
	begin();
	post("{\"nodes\":[{\"type\":\"t\",\"value\":\"late\"}]}");
	commit();
	{
		lg_graph_t rg;
		CHECK(0 == lg_job_open(lg, id, LG_RDONLY, NULL, NULL, &rg));
		lg_graph_txn_t rt = t_begin(rg, NULL, DB_RDONLY);
		CHECK(rt);
		lg_jbuf_t items = { 0 };
		lg_txnid_t next;
		int more;
		CHECK(LG_E_CORRUPT == lg_delta(rt, 0, 0, 0, 0, &items, &next, &more));
		free(items.p);
		lg_graph_txn_abort(rt);
		lg_graph_close(rg);
	}

	lg_free(lg);
	t_rmtree(dir);
	puts("ok");
	return 0;
}
