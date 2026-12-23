/* a job whose history holds deletes (cascades, property unsets, a node that comes back, an edge removed alone) before and
 * after its boundary: dump, restore and clone must agree with the source, at every position and for both kinds of clone. */
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "idhelp.h"
#include "job.h"
#include "req.h"
#include "value.h"

#include "opnhelp.h"
#include "check.h"
#include "tmphelp.h"
#include "jobhelp.h"
#include "jsonhelp.h"

static lg_t *lg;
static char dir[] = "/tmp/lg-deletetrip-XXXXXX";
static int64_t clk = 1700000000LL * 1000000;
static int64_t tick(void *ud){ (void)ud; clk += 1000000; return clk; }

static lg_err_t run(lg_op_t op, const lg_args_t *a, const void *body, size_t blen, buf_t *out){
	return t_run(lg, op, a, body, blen, out, 4096, NULL);
}

static lg_err_t post_json(lg_op_t op, const lg_args_t *a, const char *json){
	buf_t b = t_jdoc(json);
	lg_err_t st = run(op, a, b.p, b.n, NULL);
	lg_mem_free(b.p);
	return st;
}

static char *json_of(buf_t b){
	return t_json_of(b.p, b.n);
}

static unsigned long long info(const char *id, const char *key){
	lg_args_t a = { .id = id };
	buf_t b;
	CHECK(LG_OK == run(LG_OP_JOB_INFO, &a, NULL, 0, &b));
	char *j = json_of(b), pat[32];
	snprintf(pat, sizeof pat, "\"%s\":", key);
	const char *p = strstr(j, pat);
	CHECK(p);
	unsigned long long v = strtoull(p + strlen(pat), NULL, 10);
	lg_mem_free(j);
	free(b.p);
	return v;
}

static void new_id(const buf_t *ans, char *id){
	char *j = json_of(*ans);
	CHECK(!strncmp(j, "{\"job\":\"", 8));
	memcpy(id, j + 8, LG_JOB_ID_MAX);
	id[LG_JOB_ID_MAX] = 0;
	lg_mem_free(j);
}

static void clone_of(const char *src, const lg_args_t *opts, char *id){
	lg_args_t a = *opts;
	a.id = src;
	buf_t ans;
	CHECK(LG_OK == run(LG_OP_JOB_CLONE, &a, NULL, 0, &ans));
	new_id(&ans, id);
	free(ans.p);
}

/* dump the job and restore the document under a new id */
static void restore_of(const char *src, char *id){
	lg_args_t a = { .id = src };
	buf_t doc, ans;
	CHECK(LG_OK == run(LG_OP_JOB_DUMP, &a, NULL, 0, &doc));
	lg_args_t r = { 0 };
	CHECK(LG_OK == run(LG_OP_JOB_RESTORE, &r, doc.p, doc.n, &ans));
	new_id(&ans, id);
	free(ans.p);
	free(doc.p);
}

static lg_node_t *node(lg_graph_txn_t t, const char *val){
	lg_node_t *n = t_node_lookup(t, "t", 1, val, strlen(val), 0);
	CHECK(n);
	return n;
}

static void drop(lg_graph_txn_t t, lg_node_t *n){
	CHECK(lg_graph_delete(t, (lg_entry_t *)n));
	lg_mem_free(n);
}

static lg_node_t *make(lg_graph_txn_t t, const char *val){
	lg_node_t *n = t_node_resolve(t, "t", 1, val, strlen(val));
	CHECK(n && n->is_new);
	return n;
}

static const char *const queries[] = { "n()", "e()", "n()-e()-n()", "n(k>0)", "n(type='t', value='c')" };

/* the text of a read with the stamps blanked: a clone is stamped when it is made, a restore keeps the source's */
static char *unstamped(buf_t b){
	char *j = json_of(b), *p = j;
	while((p = strstr(p, "\"$last_modified\":\""))){
		p += 18;
		while(*p && *p != '"')
			*p++ = '#';
	}
	return j;
}

/* the same read of two jobs, at every txn position from lo to upto, gives the same answer (the stamps too when `stamped`);
 * returns how many reads had matches */
static size_t same_reads(const char *x, const char *y, uint64_t lo, uint64_t upto, int stamped){
	size_t hits = 0;
	for(size_t i = 0; i < sizeof queries / sizeof *queries; i++)
		for(uint64_t stop = lo; stop <= upto; stop++){
			lg_args_t qa = { .id = x, .query = queries[i], .stop = stop, .limit = 1000 }, qb = qa;
			qb.id = y;
			buf_t ra, rb;
			CHECK(LG_OK == run(LG_OP_JOB_QUERY, &qa, NULL, 0, &ra) && LG_OK == run(LG_OP_JOB_QUERY, &qb, NULL, 0, &rb));
			if(stamped)
				CHECK(ra.n == rb.n && !memcmp(ra.p, rb.p, ra.n));
			char *ja = unstamped(ra), *jb = unstamped(rb);
			CHECK(!strcmp(ja, jb));
			hits += ra.n > 16;
			lg_mem_free(ja);
			lg_mem_free(jb);
			free(ra.p);
			free(rb.p);
		}
	return hits;
}

static void build(const char *id){
	lg_graph_t g;
	CHECK(0 == lg_job_open(lg, id, 0, NULL, NULL, &g));
	const uint8_t one[] = { JSB_NUM, '1', JSB_DOC_END }, two[] = { JSB_NUM, '2', JSB_DOC_END }, txt[] = { JSB_STR, 'x', JSB_DOC_END };

	/* before the boundary: a node with edges goes (cascade), a property goes, and a node of the same key returns */
	lg_graph_txn_t t = t_begin_write(g);
	lg_node_t *a = node(t, "a"), *b = node(t, "b"), *c = node(t, "c"), *d = make(t, "d");
	lg_edge_t *cd = t_edge_resolve(t, c, d, "t", 1, "", 0);
	CHECK(cd);
	lg_mem_free(cd);
	lg_mem_free(lg_graph_node_set(t, a, "k", 1, one, sizeof one));
	lg_mem_free(lg_graph_node_set(t, c, "k", 1, two, sizeof two));
	CHECK(0 == lg_graph_txn_commit(t));
	t = t_begin_write(g);
	lg_node_t *a2 = node(t, "a"), *c2 = node(t, "c");
	lg_graph_node_unset(t, a2, "k", 1);
	drop(t, c2); /* takes the edges b-c and c-d... */
	lg_mem_free(a2);
	CHECK(0 == lg_graph_txn_commit(t));
	t = t_begin_write(g);
	lg_node_t *c3 = make(t, "c"); /* ...and comes back as another node */
	lg_mem_free(lg_graph_node_set(t, c3, "k", 1, two, sizeof two));
	lg_mem_free(c3);
	CHECK(0 == lg_graph_txn_commit(t));
	lg_mem_free(a); lg_mem_free(b); lg_mem_free(c); lg_mem_free(d);
	lg_graph_close(g);

	lg_args_t s = { .id = id };
	CHECK(LG_OK == post_json(LG_OP_JOB_SETTINGS_POST, &s, "{\"enabled\":true}"));
	CHECK(info(id, "boundary") > 3);

	/* after it: an edge alone, a node with edges and properties, a node made and deleted within one txn, a change of a
	 * property that is then deleted, the second return of a key */
	CHECK(0 == lg_job_open(lg, id, 0, NULL, NULL, &g));
	t = t_begin_write(g);
	lg_node_t *e1 = make(t, "e"), *f1 = make(t, "f"), *b1 = node(t, "b"), *d1 = node(t, "d");
	lg_edge_t *ed = t_edge_resolve(t, e1, f1, "t", 1, "", 0), *eb = t_edge_resolve(t, b1, e1, "t", 1, "", 0), *ef = t_edge_resolve(t, f1, d1, "t", 1, "", 0);
	CHECK(ed && eb && ef);
	lg_mem_free(lg_graph_edge_set(t, ed, "w", 1, two, sizeof two));
	lg_mem_free(lg_graph_node_set(t, e1, "k", 1, two, sizeof two));
	lg_mem_free(lg_graph_node_set(t, f1, "k", 1, one, sizeof one));
	CHECK(0 == lg_graph_txn_commit(t));
	t = t_begin_write(g);
	lg_node_t *e2 = node(t, "e"), *g1 = make(t, "g");
	lg_mem_free(lg_graph_node_set(t, e2, "k", 1, txt, sizeof txt)); /* a value of another type, then gone */
	drop(t, g1);
	CHECK(0 == lg_graph_txn_commit(t));
	t = t_begin_write(g);
	lg_node_t *f3 = node(t, "f");
	lg_edge_t *gone = t_edge_lookup(t, e2, f3, "t", 1, "", 0, 0);
	CHECK(gone && lg_graph_delete(t, (lg_entry_t *)gone)); /* the edge alone */
	lg_mem_free(gone);
	lg_mem_free(f3);
	lg_graph_node_unset(t, e2, "k", 1);
	CHECK(0 == lg_graph_txn_commit(t));
	t = t_begin_write(g);
	drop(t, node(t, "f")); /* with its property and its remaining edge */
	CHECK(0 == lg_graph_txn_commit(t));
	t = t_begin_write(g);
	lg_node_t *f2 = make(t, "f");
	lg_mem_free(lg_graph_node_set(t, f2, "k", 1, two, sizeof two));
	lg_mem_free(f2);
	CHECK(0 == lg_graph_txn_commit(t));
	lg_mem_free(e1); lg_mem_free(f1); lg_mem_free(b1); lg_mem_free(d1); lg_mem_free(e2);
	lg_mem_free(ed); lg_mem_free(eb); lg_mem_free(ef);
	lg_graph_close(g);
}

/* the matches of a query as of a txn */
static size_t matches(const char *id, const char *query, uint64_t stop){
	lg_args_t a = { .id = id, .query = query, .stop = stop, .limit = 1000 };
	buf_t b;
	CHECK(LG_OK == run(LG_OP_JOB_QUERY, &a, NULL, 0, &b));
	char *j = json_of(b);
	size_t n = 0;
	for(const char *p = j; (p = strstr(p, "\"$ID\":")); p++)
		n++;
	lg_mem_free(j);
	free(b.p);
	return n;
}

int main(void){
	t_tmpdir(dir);
	lg = lg_new();
	CHECK(!lg_set_dir(lg, dir));
	lg_set_clock(lg, tick, NULL);
	lg_args_t s = { 0 };
	char src[LG_JOB_ID_MAX + 1], rst[LG_JOB_ID_MAX + 1], rst2[LG_JOB_ID_MAX + 1], ci[LG_JOB_ID_MAX + 1], cr[LG_JOB_ID_MAX + 1];
	buf_t ans;
	{
		const char *body = "{\"config\":{\"enabled\":false},\"nodes\":[{\"type\":\"t\",\"value\":\"a\"},{\"type\":\"t\",\"value\":\"b\"},{\"type\":\"t\",\"value\":\"c\"}],"
		                   "\"chains\":[[{\"type\":\"t\",\"value\":\"a\"},{\"type\":\"t\"},{\"type\":\"t\",\"value\":\"b\"}],"
		                   "[{\"type\":\"t\",\"value\":\"b\"},{\"type\":\"t\"},{\"type\":\"t\",\"value\":\"c\"}]]}";
		uint8_t *b;
		size_t n;
		CHECK(0 == lg_value_encode(NULL, body, strlen(body), &b, &n));
		CHECK(LG_OK == run(LG_OP_JOB_CREATE, &s, b, n, &ans));
		lg_mem_free(b);
		new_id(&ans, src);
		free(ans.p);
	}
	build(src);
	const uint64_t next = t_next_txn(lg, src), boundary = info(src, "boundary");
	CHECK(next > 8 && boundary > 3 && boundary < next - 4);

	/* dump -> restore: the same job at every position */
	restore_of(src, rst);
	CHECK(t_next_txn(lg, rst) == next && info(rst, "boundary") == boundary);
	CHECK(info(rst, "nodes") == info(src, "nodes") && info(rst, "edges") == info(src, "edges"));
	CHECK(same_reads(src, rst, 0, next, 1) > 10);
	CHECK(matches(src, "n()", 0) == info(src, "nodes") && matches(src, "e()", 0) == info(src, "edges"));
	CHECK(matches(src, "n()", boundary - 1) != matches(src, "n()", 0) && matches(src, "e()", boundary - 1) != matches(src, "e()", 0)); /* the history is not a plain growth */

	/* the initial clone is the log before the boundary, deletes included: it reads as the source did there, and clones
	 * of the source and of its restore agree */
	lg_args_t init = { 0 };
	clone_of(src, &init, ci);
	clone_of(rst, &init, cr);
	CHECK(info(ci, "boundary") == boundary && t_next_txn(lg, ci) == boundary + 1);
	CHECK(info(ci, "nodes") == info(cr, "nodes") && info(ci, "edges") == info(cr, "edges") && info(ci, "nodes") == matches(src, "n()", boundary - 1));
	CHECK(same_reads(ci, cr, 0, boundary + 1, 0) > 5);
	CHECK(same_reads(src, ci, 1, boundary - 1, 0) > 5);

	/* a query clone as of each txn holds what the source held then, deletes applied; the restore clones identically */
	for(uint64_t stop = 1; stop < next; stop++){
		lg_args_t q = { .clone_query = 1, .query = "n()", .stop = stop, .endpoints = 1 };
		char qa[LG_JOB_ID_MAX + 1], qb[LG_JOB_ID_MAX + 1];
		clone_of(src, &q, qa);
		clone_of(rst, &q, qb);
		CHECK(info(qa, "nodes") == matches(src, "n()", stop) && info(qa, "nodes") == info(qb, "nodes"));
		CHECK(info(qa, "edges") == info(qb, "edges") && same_reads(qa, qb, 0, t_next_txn(lg, qa), 0) > 0);
	}
	{
		lg_args_t q = { .clone_query = 1, .query = "n()-e()-n()", .endpoints = 1 };
		char qa[LG_JOB_ID_MAX + 1], qb[LG_JOB_ID_MAX + 1];
		clone_of(src, &q, qa);
		clone_of(rst, &q, qb);
		CHECK(info(qa, "edges") > 0 && info(qa, "edges") == info(src, "edges") && info(qa, "nodes") == info(qb, "nodes"));
		CHECK(same_reads(qa, qb, 0, t_next_txn(lg, qa), 0) > 0);
	}

	/* and the copy of a copy: a dump of the initial clone restores to the same reads */
	restore_of(ci, rst2);
	CHECK(t_next_txn(lg, rst2) == boundary + 1 && info(rst2, "boundary") == boundary);
	CHECK(same_reads(ci, rst2, 0, boundary + 1, 1) > 5);

	lg_free(lg);
	t_rmtree(dir);
	puts("ok");
	return 0;
}
