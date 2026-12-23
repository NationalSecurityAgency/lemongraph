/* log-faithful dump/restore: round trips (splice records included), tampered and truncated documents, crafted rejections, replay divergence. */
#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "dump.h"
#include "graph_int.h"
#include "idhelp.h"
#include "job.h"
#include "req.h"
#include "value.h"

#include "opnhelp.h"
#include "check.h"
#include "tmphelp.h"
#include "jsonhelp.h"

static lg_t *lg;
static char dir[] = "/tmp/lg-dump-XXXXXX";
static int64_t clk = 1700000000LL * 1000000;
static int64_t tick(void *ud){ (void)ud; clk += 1000000; return clk; }

static lg_err_t post_json(lg_op_t op, const lg_args_t *a, const char *json){
	buf_t b = t_jdoc(json);
	lg_err_t st = t_run(lg, op, a, b.p, b.n, NULL, 64, NULL);
	lg_mem_free(b.p);
	return st;
}

static int count_jobs_listed(void){
	lg_args_t a = { 0 };
	buf_t b;
	CHECK(LG_OK == t_run(lg, LG_OP_JOB_LIST, &a, NULL, 0, &b, 4096, NULL));
	char *j;
	size_t jn;
	CHECK(0 == lg_value_decode(NULL, b.p, b.n, &j, &jn));
	int n = 0;
	for(size_t i = 0; i < jn; i++)
		n += j[i] == '"';
	lg_mem_free(j);
	free(b.p);
	return n / 2;
}

static void dump_to(const char *id, buf_t *out, size_t piece){
	lg_args_t a = { .id = id };
	ssize_t rd;
	CHECK(LG_OK == t_run(lg, LG_OP_JOB_DUMP, &a, NULL, 0, out, piece, &rd));
	CHECK(rd == 0 && out->n > 8 && out->p[out->n - 1] == 0xff);
}

static lg_err_t restore_as(const char *id, const void *doc, size_t n, int restamp){
	lg_args_t a = { .id = id, .restamp = restamp };
	return t_run(lg, LG_OP_JOB_RESTORE, &a, doc, n, NULL, 64, NULL);
}

static void json_of(buf_t b, char **j){
	size_t jn;
	CHECK(0 == lg_value_decode(NULL, b.p, b.n, j, &jn));
}

#define ID_A "11111111-1111-4111-8111-111111111111"
#define ID_B "22222222-2222-4222-8222-222222222222"
#define ID_C "33333333-3333-4333-8333-333333333333"
#define ID_D "44444444-4444-4444-8444-444444444444"

static void b64enc(const uint8_t *p, size_t n, char *out){
	static const char A[] = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
	size_t i = 0;
	for(; i + 2 < n; i += 3){
		uint32_t v = p[i] << 16 | p[i + 1] << 8 | p[i + 2];
		*out++ = A[v >> 18]; *out++ = A[v >> 12 & 63]; *out++ = A[v >> 6 & 63]; *out++ = A[v & 63];
	}
	if(n - i == 1){
		uint32_t v = p[i] << 16;
		*out++ = A[v >> 18]; *out++ = A[v >> 12 & 63]; *out++ = '='; *out++ = '=';
	}else if(n - i == 2){
		uint32_t v = p[i] << 16 | p[i + 1] << 8;
		*out++ = A[v >> 18]; *out++ = A[v >> 12 & 63]; *out++ = A[v >> 6 & 63]; *out++ = '=';
	}
	*out = 0;
}

/* the splice that turns old into new, by common prefix and suffix, as the dump writes it */
typedef struct { size_t off, len; char b64[512]; } diff_t;
static diff_t diff_of(const char *oldj, const char *newj){
	buf_t a = t_jdoc(oldj), b = t_jdoc(newj);
	diff_t d = { 0 };
	size_t lim = a.n < b.n ? a.n : b.n, suf = 0;
	while(d.off < lim && a.p[d.off] == b.p[d.off]) d.off++;
	lim -= d.off;
	while(suf < lim && a.p[a.n - 1 - suf] == b.p[b.n - 1 - suf]) suf++;
	d.len = a.n - d.off - suf;
	b64enc(b.p + d.off, b.n - d.off - suf, d.b64);
	lg_mem_free(a.p); lg_mem_free(b.p);
	return d;
}

/* a document of two transactions' worth of ops: a whole value, an unrelated whole value, then one splice record built from
 * the given pieces */
/* a document whose fourth op splices "big" (old) with the regions given as the dump writes them */
static lg_err_t splice_doc_r(const char *oldj, const char *owner, const char *key, const char *parent, const char *regions){
	static char doc[4096];
	snprintf(doc, sizeof doc,
	         "[{\"format\":\"lg-dump\",\"version\":" LG_DUMP_VERSION_STR ",\"job\":\"x\",\"created\":5,\"modified\":9,\"flags\":0,\"keys\":{},\"nodes\":1,\"edges\":0,\"end\":5,\"boundary\":0},"
	         "[\"x\",1700000000000000,[[\"n\",\"t\",\"a\"],[\"p\",0,\"big\",%s],[\"p\",0,\"o\",[1,2]],[\"sp\",%s,\"%s\",%s,%s]]],"
	         "[\"end\",{\"txns\":1,\"ops\":4,\"changes\":0,\"flows\":0,\"queued\":0,\"tasks\":0,\"reports\":0,\"claims\":0}]]",
	         oldj, owner, key, parent, regions);
	buf_t d = t_jdoc(doc);
	lg_err_t st = restore_as(ID_D, d.p, d.n, 0);
	lg_mem_free(d.p);
	if(st == LG_OK)
		CHECK(LG_OK == t_run(lg, LG_OP_JOB_DELETE, &(lg_args_t){ .id = ID_D }, NULL, 0, NULL, 64, NULL));
	return st;
}

/* the same with one region: off is its gap, from the start of the value */
static lg_err_t splice_doc(const char *oldj, const char *owner, const char *key, const char *parent, const char *off, const char *len, const char *b64){
	char regions[1024];
	snprintf(regions, sizeof regions, "[[%s,%s,%s]]", off, len, b64);
	return splice_doc_r(oldj, owner, key, parent, regions);
}

static void build_data(const char *id){
	lg_graph_t g;
	CHECK(0 == lg_job_open(lg, id, 0, NULL, NULL, &g));
	buf_t t = t_jdoc("\"host\""), t2 = t_jdoc("\"link\""), a = t_jdoc("\"a.example\""), b = t_jdoc("\"b.example\""), c = t_jdoc("\"caf\\u00e9 \\\"deep\\\"\"");
	buf_t v1 = t_jdoc("1"), v2 = t_jdoc("[2,3]"), v3 = t_jdoc("\"txt\""), ev = t_jdoc("\"\"");
	lg_graph_txn_t tx = t_begin_write(g);
	lg_node_t *na = t_node_resolve(tx, t.p, t.n, a.p, a.n);
	lg_node_t *nb = t_node_resolve(tx, t.p, t.n, b.p, b.n);
	lg_node_t *nc = t_node_resolve(tx, t.p, t.n, c.p, c.n);
	CHECK(na && nb && nc);
	lg_edge_t *e = t_edge_resolve(tx, na, nb, t2.p, t2.n, ev.p, ev.n);
	CHECK(e);
	lg_edge_t *e2 = t_edge_resolve(tx, nb, nc, t2.p, t2.n, v3.p, v3.n);
	CHECK(e2);
	lg_prop_t *p1 = lg_graph_node_set(tx, na, "k", 1, v1.p, v1.n);
	CHECK(p1);
	lg_prop_t *pp = lg_graph_edge_set(tx, e2, "meta", 4, v3.p, v3.n);
	CHECK(pp);
	lg_mem_free(lg_graph_edge_set(tx, e, "w", 1, v2.p, v2.n));
	lg_mem_free(lg_graph_set(tx, "jobprop", 7, v3.p, v3.n));
	CHECK(0 == lg_graph_txn_commit(tx));

	tx = t_begin_write(g);
	lg_mem_free(lg_graph_node_set(tx, na, "k", 1, v2.p, v2.n)); /* update */
	lg_mem_free(lg_graph_node_set(tx, nb, "n", 1, v1.p, v1.n));
	lg_graph_node_unset(tx, nb, "n", 1); /* a deletion of a property */
	CHECK(lg_graph_delete(tx, (lg_entry_t *)nc)); /* cascades to e2 */
	CHECK(0 == lg_graph_txn_commit(tx));

	tx = t_begin_write(g);
	lg_node_t *nd = t_node_resolve(tx, t.p, t.n, c.p, c.n); /* same value again, new id */
	CHECK(nd && nd->is_new);
	lg_mem_free(nd);
	CHECK(0 == lg_graph_txn_commit(tx));

	/* a large container edited a few bytes at a time is stored as splices, on the graph, a node and an edge; the dump carries the
	 * splice records themselves, so the restore reproduces the same log record for record */
	for(int v = 0; v < 4; v++){
		char big[1024], *x = big;
		*x++ = '[';
		for(int i = 0; i < 40; i++)
			x += snprintf(x, sizeof big - (size_t)(x - big), "%s\"element-%02d-%c\"", i ? "," : "", i, 'a' + (i == 11 ? v : 0));
		*x++ = ']';
		*x = 0;
		buf_t bd = t_jdoc(big);
		tx = t_begin_write(g);
		lg_mem_free(lg_graph_set(tx, "bigdoc", 6, bd.p, bd.n));
		lg_mem_free(lg_graph_node_set(tx, na, "big", 3, bd.p, bd.n));
		CHECK(0 == lg_graph_txn_commit(tx));
		lg_mem_free(bd.p);
	}
	/* longer chains: a 20-byte field changes per version, so the writer checkpoints every few dozen splices */
	for(int v = 0; v < 150; v++){
		char big[1400], *x = big;
		*x++ = '[';
		for(int i = 0; i < 40; i++){
			if(i)
				*x++ = ',';
			if(i == 11){
				x += snprintf(x, sizeof big - (size_t)(x - big), "\"element-11-");
				for(int j = 0; j < 20; j++)
					*x++ = (char)('a' + (v * 7 + j * 13) % 26);
				*x++ = '"';
			}else{
				x += snprintf(x, sizeof big - (size_t)(x - big), "\"element-%02d-a\"", i);
			}
		}
		*x++ = ']';
		*x = 0;
		buf_t bd = t_jdoc(big);
		tx = t_begin_write(g);
		lg_mem_free(lg_graph_edge_set(tx, e, "ebig", 4, bd.p, bd.n));
		lg_mem_free(lg_graph_node_set(tx, na, "nbig", 4, bd.p, bd.n));
		lg_mem_free(lg_graph_set(tx, "gbig", 4, bd.p, bd.n));
		CHECK(0 == lg_graph_txn_commit(tx));
		lg_mem_free(bd.p);
	}
	{
		tx = t_begin_write(g);
		lg_prop_t *bp = lg_graph_get(tx, "bigdoc", 6, 0), *bq = lg_graph_node_get(tx, na, "big", 3, 0);
		CHECK(bp && bq && bp->val == LG_VAL_SPLICE && bq->val == LG_VAL_SPLICE);
		lg_mem_free(bp); lg_mem_free(bq);
		lg_graph_txn_abort(tx);
	}

	lg_mem_free(na); lg_mem_free(nb); lg_mem_free(nc); lg_mem_free(e); lg_mem_free(e2); lg_mem_free(p1); lg_mem_free(pp);
	lg_graph_close(g);
	for(buf_t *x = (buf_t[]){ t, t2, a, b, c, v1, v2, v3, ev }, *end = x + 9; x < end; x++)
		lg_mem_free(x->p);
}

static void same_modulo_id(buf_t x, const char *idx, buf_t y, const char *idy){
	CHECK(x.n == y.n);
	buf_t c = { malloc(x.n), x.n };
	memcpy(c.p, x.p, x.n);
	uint8_t *at = memmem(c.p, c.n, idx, LG_JOB_ID_MAX);
	CHECK(at);
	memcpy(at, idy, LG_JOB_ID_MAX);
	if(memcmp(c.p, y.p, y.n)){
		size_t i = 0;
		while(c.p[i] == y.p[i])
			i++;
		{ char *j1, *j2; json_of(x, &j1); json_of(y, &j2); fprintf(stderr, "%.200s\n%.200s\n", j1, j2); }
		fprintf(stderr, "first diff at %zu of %zu: %02x vs %02x\n", i, y.n, c.p[i], y.p[i]);
		exit(1);
	}
	free(c.p);
}

static int contains(buf_t b, const char *s){
	return !!memmem(b.p, b.n, s, strlen(s));
}

static void header_nums(buf_t b, int64_t *created, int64_t *modified){
	char *j;
	json_of(b, &j);
	const char *p = strstr(j, "\"created\":");
	CHECK(p);
	*created = strtoll(p + 10, NULL, 10);
	p = strstr(j, "\"modified\":");
	CHECK(p);
	*modified = strtoll(p + 11, NULL, 10);
	lg_mem_free(j);
}

int main(void){
	/* the documents below splice in LG_DUMP_VERSION_STR: the macro must be a bare integer literal (no suffix, no parentheses) */
	CHECK(strlen(LG_DUMP_VERSION_STR) > 0 && strspn(LG_DUMP_VERSION_STR, "0123456789") == strlen(LG_DUMP_VERSION_STR) && strtoul(LG_DUMP_VERSION_STR, NULL, 10) == LG_DUMP_VERSION);
	t_tmpdir(dir);
	lg = lg_new();
	CHECK(!lg_set_dir(lg, dir));
	lg_set_clock(lg, tick, NULL);
	lg_args_t a = { .id = ID_A };

	/* a job with flows, tasks, meta, an enabling settings txn (the boundary), then raw graph history */
	CHECK(LG_OK == post_json(LG_OP_JOB_CREATE, &a, "{\"adapters\":{\"A\":{\"query\":\"n()\",\"limit\":1},\"B\":{\"query\":\"e()\",\"limit\":5,\"timeout\":9}},\"nodes\":[{\"type\":\"t\",\"value\":\"a\",\"$depth\":0},{\"type\":\"t\",\"value\":\"b\"}]}"));
	CHECK(LG_OK == post_json(LG_OP_JOB_META_POST, &a, "{\"title\":\"t\"}"));
	CHECK(LG_OK == post_json(LG_OP_JOB_SETTINGS_POST, &a, "{\"roles\":{\"alice\":[\"r\"]},\"enabled\":true,\"priority\":7,\"thresh\":{\"a\":1}}"));
	CHECK(LG_OK == post_json(LG_OP_JOB_POST, &a, "{\"nodes\":[{\"type\":\"t\",\"value\":\"c\",\"p\":1}]}"));
	build_data(ID_A);
	{ /* work one task: an active task's timeout must survive too */
		lg_args_t c = { .adapter = "A", .timeout_us = 5000000 };
		CHECK(LG_OK == t_run(lg, LG_OP_ADAPTER_CLAIM, &c, NULL, 0, NULL, 64, NULL));
	}
	{ /* finish one for B: the claim time and the result land in a report row */
		lg_args_t c = { .adapter = "B", .timeout_us = 5000000 };
		lg_req_t *r = lg_req(lg, LG_OP_ADAPTER_CLAIM, &c, NULL, 0);
		CHECK(r && LG_OK == lg_req_status(r) && *lg_req_task(r));
		lg_args_t p = { .id = lg_req_job(r), .adapter = "B", .task = lg_req_task(r) };
		CHECK(LG_OK == post_json(LG_OP_TASK_POST, &p, "{\"nodes\":[{\"type\":\"t\",\"value\":\"fromB\"}],\"state\":\"done\"}"));
		lg_req_free(r);
	}

	{ /* a second query for A retires the first, which keeps its buffer and open task: both flows ride in the dump */
		lg_args_t c = { .id = ID_A, .adapter = "A" };
		CHECK(LG_OK == post_json(LG_OP_ADAPTER_POST, &c, "{\"query\":\"n(type='t')\"}"));
	}

	/* a dump, in small and large pieces, is the same document */
	buf_t xa, xa2;
	dump_to(ID_A, &xa, 7);
	dump_to(ID_A, &xa2, 1 << 20);
	CHECK(xa.n == xa2.n && !memcmp(xa.p, xa2.p, xa.n));
	free(xa2.p);
	{
		char *j;
		json_of(xa, &j);
		CHECK(strstr(j, "[\"r\",{\"seq\":1,") && strstr(j, "\"adapter\":\"B\"") && strstr(j, "\"state\":\"done\""));
		CHECK(strstr(strstr(j, "[\"r\",{\"seq\":1,"), ",\"claim\":2}")); /* the row names the claim it answers (A was claimed first) */
		CHECK(strstr(j, "[\"c\",{\"seq\":1,") < strstr(j, "[\"r\",{\"seq\":1,")); /* which comes first */
		lg_mem_free(j);
	}
	CHECK(contains(xa, "depth") && !contains(xa, "last_modified")); /* derived depth is in the log; the time is the txn stamp */
	/* the middleware settings ride in the log as the four reserved graph properties, and nothing under the old names */
	CHECK(contains(xa, "$roles") && contains(xa, "$enabled") && contains(xa, "$priority") && contains(xa, "$config"));
	CHECK(!contains(xa, "\xfb" "roles") && !contains(xa, "\xfb" "config") && !contains(xa, "\xfb" "enabled"));
	int64_t created, modified;
	header_nums(xa, &created, &modified);
	CHECK(modified >= created);

	/* an unknown or denied job is NOT_FOUND with nothing to read */
	{
		lg_args_t m = { .id = ID_B };
		CHECK(LG_E_NOT_FOUND == t_run(lg, LG_OP_JOB_DUMP, &m, NULL, 0, NULL, 64, NULL));
	}

	/* round trip: identical document, ids, positions, tasks, flows */
	CHECK(LG_OK == restore_as(ID_B, xa.p, xa.n, 0));
	buf_t xb;
	dump_to(ID_B, &xb, 4096);
	same_modulo_id(xa, ID_A, xb, ID_B);
	lg_txnid_t bnext = 0;
	{ /* positions are txn ids, and a restore keeps all of them: the txn count, every txn's stamp, the boundary, where each flow sits */
		lg_graph_t ga, gb;
		CHECK(LG_OK == lg_job_open(lg, ID_A, LG_RDONLY, NULL, NULL, &ga) && LG_OK == lg_job_open(lg, ID_B, LG_RDONLY, NULL, NULL, &gb));
		lg_graph_txn_t ta = t_begin(ga, NULL, LG_RDONLY), tb = t_begin(gb, NULL, LG_RDONLY);
		CHECK(ta && tb);
		const lg_txnid_t n = bnext = lg_graph_txn_next_id(ta);
		CHECK(n > 4 && n == lg_graph_txn_next_id(tb));
		CHECK(lg_graph_log_next_id(ta) > n + 4 && lg_graph_log_next_id(ta) == lg_graph_log_next_id(tb)); /* txns hold several records: log ids are not txn ids */
		for(lg_txnid_t x = 1; x < n; x++)
			CHECK(lg_graph_txn_stamp(ta, x) && lg_graph_txn_stamp(ta, x) == lg_graph_txn_stamp(tb, x));
		lg_txnid_t boa = 0, bob = 0;
		CHECK(0 == lg_graph_txn_boundary(ta, &boa) && 0 == lg_graph_txn_boundary(tb, &bob));
		CHECK(boa >= 2 && boa <= n && boa == bob); /* the txn after the one that enabled the job */
		char *j;
		json_of(xb, &j);
		size_t nflow = 0;
		for(const char *f = j; (f = strstr(f, "[\"f\",")); f++){
			unsigned long long fp;
			const char *pp = strstr(f, "\"pos\":");
			CHECK(pp && 1 == sscanf(pp + 6, "%llu", &fp));
			CHECK(fp >= 1 && fp <= n);
			nflow++;
		}
		CHECK(nflow == 3); /* A twice (the retired query keeps its flow), and B */
		lg_mem_free(j);
		lg_graph_txn_abort(ta);
		lg_graph_txn_abort(tb);
		lg_graph_close(ga);
		lg_graph_close(gb);
	}
	{
		char *j;
		json_of(xa, &j);
		CHECK(strstr(j, "[\"sp\",") && strstr(j, "\"ebig\"") && strstr(j, "\"nbig\"") && strstr(j, "\"gbig\""));
		/* flow A filled a task with the first match (records are arrays of ids) and buffered the other match of that txn, one element each */
		/* both of A's flows are there, the retired one first with its buffer, the current one marked */
		const char *f1 = strstr(j, "[\"f\",\"A\",{\"query\":\"n()\""), *f2 = strstr(j, "[\"f\",\"A\",{\"query\":\"n(type='t')\"");
		CHECK(f1 && f2 && f1 < f2 && strstr(f2, "\"current\":true") && strstr(f1, "\"current\":false") && strstr(f1, "\"current\":false") < f2);
		CHECK(strstr(j, "\"ids\":[[") && strstr(j, "[\"q\",\"A\",\"n()\",[") && !strstr(j, "\"tail\""));
		lg_mem_free(j);
	}
	{
		lg_args_t la = { .id = ID_A }, lb = { .id = ID_B };
		buf_t ta, tb, da, db;
		CHECK(LG_OK == t_run(lg, LG_OP_TASK_LIST, &la, NULL, 0, &ta, 4096, NULL) && LG_OK == t_run(lg, LG_OP_TASK_LIST, &lb, NULL, 0, &tb, 4096, NULL));
		CHECK(ta.n == tb.n && ta.n > 8 && !memcmp(ta.p, tb.p, ta.n));
		CHECK(LG_OK == t_run(lg, LG_OP_ADAPTERS_GET, &la, NULL, 0, &da, 4096, NULL) && LG_OK == t_run(lg, LG_OP_ADAPTERS_GET, &lb, NULL, 0, &db, 4096, NULL));
		CHECK(da.n == db.n && !memcmp(da.p, db.p, da.n));
		free(ta.p); free(tb.p); free(da.p); free(db.p);
		la.limit = lb.limit = 100000;
		CHECK(LG_OK == t_run(lg, LG_OP_JOB_DELTA, &la, NULL, 0, &da, 4096, NULL) && LG_OK == t_run(lg, LG_OP_JOB_DELTA, &lb, NULL, 0, &db, 4096, NULL));
		{ /* the first element is job info (file size differs); the data after it must match */
			char *ja, *jb;
			json_of(da, &ja);
			json_of(db, &jb);
			const char *pa = strstr(ja, "},["), *pb = strstr(jb, "},[");
			CHECK(pa && pb && !strcmp(pa, pb));
			lg_mem_free(ja);
			lg_mem_free(jb);
		}
		free(da.p); free(db.p);
		lb.pos = 1000000; /* far past the end: nothing new, and the cursor is the end (the next txn id) */
		CHECK(LG_OK == t_run(lg, LG_OP_JOB_DELTA, &lb, NULL, 0, &db, 4096, NULL));
		char *j;
		json_of(db, &j);
		CHECK(!strstr(j, "\"reset\"") && !strstr(j, "\"epoch\""));
		{
			char want[32];
			snprintf(want, sizeof want, "\"pos\":%llu,", (unsigned long long)bnext);
			CHECK(strstr(j, want));
		}
		lg_mem_free(j);
		free(db.p);
		{ /* logically identical: the full read (past the id, times and file size), meta, settings, and queries now and as of earlier txns */
			lg_args_t ga = { .id = ID_A }, gb = ga;
			gb.id = ID_B;
			buf_t ra, rb;
			CHECK(LG_OK == t_run(lg, LG_OP_JOB_GET, &ga, NULL, 0, &ra, 4096, NULL) && LG_OK == t_run(lg, LG_OP_JOB_GET, &gb, NULL, 0, &rb, 4096, NULL));
			char *ja, *jb;
			json_of(ra, &ja);
			json_of(rb, &jb);
			const char *pa = strstr(ja, "\"meta\""), *pb = strstr(jb, "\"meta\"");
			CHECK(pa && pb && !strcmp(pa, pb) && strstr(pa, "\"nodes\":["));
			lg_mem_free(ja);
			lg_mem_free(jb);
			free(ra.p);
			free(rb.p);
			static const lg_op_t reads[] = { LG_OP_JOB_META_GET, LG_OP_JOB_SETTINGS_GET };
			for(size_t i = 0; i < 2; i++){
				CHECK(LG_OK == t_run(lg, reads[i], &ga, NULL, 0, &ra, 4096, NULL) && LG_OK == t_run(lg, reads[i], &gb, NULL, 0, &rb, 4096, NULL));
				CHECK(ra.n > 2 && ra.n == rb.n && !memcmp(ra.p, rb.p, ra.n));
				free(ra.p);
				free(rb.p);
			}
			static const char *const queries[] = { "n()", "e()", "n()-e()-n()", "n($depth>=0)" };
			for(size_t i = 0; i < sizeof queries / sizeof *queries; i++)
				for(uint64_t stop = 0; stop < bnext; stop += 2){
					lg_args_t qa = { .id = ID_A, .query = queries[i], .stop = stop, .limit = 1000 }, qb = qa;
					qb.id = ID_B;
					CHECK(LG_OK == t_run(lg, LG_OP_JOB_QUERY, &qa, NULL, 0, &ra, 4096, NULL) && LG_OK == t_run(lg, LG_OP_JOB_QUERY, &qb, NULL, 0, &rb, 4096, NULL));
					CHECK(ra.n == rb.n && !memcmp(ra.p, rb.p, ra.n) && (stop || ra.n > 16));
					free(ra.p);
					free(rb.p);
				}
		}
		/* the restored job is live: it takes writes, and new IDs continue the log */
		lg_args_t pb = { .id = ID_B };
		CHECK(LG_OK == post_json(LG_OP_JOB_POST, &pb, "{\"nodes\":[{\"type\":\"t\",\"value\":\"zz\"}]}"));
	}

	/* restoring over an existing id is EXISTS and leaves everything alone */
	{
		int files = t_count_files(dir);
		CHECK(LG_E_EXISTS == restore_as(ID_B, xa.p, xa.n, 0));
		CHECK(LG_E_EXISTS == restore_as(ID_A, xa.p, xa.n, 0));
		CHECK(t_count_files(dir) == files);
	}

	/* restamp: both times are now; the log is otherwise identical */
	{
		CHECK(LG_OK == restore_as(ID_C, xa.p, xa.n, 1));
		buf_t xc;
		dump_to(ID_C, &xc, 4096);
		int64_t c2, m2;
		header_nums(xc, &c2, &m2);
		CHECK(c2 == m2 && c2 > modified);
		CHECK(xc.n == xa.n);
		size_t diff = 0;
		for(size_t i = 0; i < xa.n; i++)
			diff += xa.p[i] != xc.p[i];
		CHECK(diff > 0 && diff < 80); /* the id and the two timestamps */
		free(xc.p);
	}

	/* no id asked for: one is generated and answered, and the job is the same */
	{
		lg_args_t m = { 0 };
		buf_t ans;
		CHECK(LG_OK == t_run(lg, LG_OP_JOB_RESTORE, &m, xa.p, xa.n, &ans, 64, NULL));
		char *j;
		json_of(ans, &j);
		CHECK(!strncmp(j, "{\"job\":\"", 8) && strlen(j) == 8 + LG_JOB_ID_MAX + 2);
		char gen[LG_JOB_ID_MAX + 1];
		memcpy(gen, j + 8, LG_JOB_ID_MAX);
		gen[LG_JOB_ID_MAX] = 0;
		lg_mem_free(j);
		free(ans.p);
		buf_t xg;
		dump_to(gen, &xg, 4096);
		same_modulo_id(xa, ID_A, xg, gen);
		free(xg.p);
		m.id = gen;
		CHECK(LG_OK == t_run(lg, LG_OP_JOB_DELETE, &m, NULL, 0, NULL, 64, NULL));
	}

	/* truncated and corrupted documents fail cleanly and leave no job and no stray file */
	{
		int files = t_count_files(dir), jobs = count_jobs_listed();
		size_t step = xa.n / 150 ? xa.n / 150 : 1;
		for(size_t cut = 0; cut < xa.n; cut += (cut < 64 ? 1 : step)){
			CHECK(LG_OK != restore_as(ID_D, xa.p, cut, 0));
			buf_t t = { malloc(cut + 1), cut + 1 };
			memcpy(t.p, xa.p, cut);
			t.p[cut] = 0xff;
			CHECK(cut + 1 == xa.n || LG_OK != restore_as(ID_D, t.p, t.n, 0));
			free(t.p);
		}
		buf_t m = { malloc(xa.n), xa.n };
		memcpy(m.p, xa.p, xa.n);
		for(size_t i = 0; i < xa.n; i += step){
			uint8_t keep = m.p[i];
			m.p[i] = keep == 0xfb ? 0xfa : 0xfb; /* flip string/number type bytes, or hit text */
			lg_err_t st = restore_as(ID_D, m.p, m.n, 0);
			if(st == LG_OK){ /* a harmless edit (text inside a value): still must equal in shape */
				CHECK(LG_OK == t_run(lg, LG_OP_JOB_DELETE, &(lg_args_t){ .id = ID_D }, NULL, 0, NULL, 64, NULL));
			}
			m.p[i] = keep;
		}
		free(m.p);
		CHECK(t_count_files(dir) == files && count_jobs_listed() == jobs);
	}
	free(xb.p);

	/* handcrafted documents */
	{
		int files = t_count_files(dir);
#define H(extra) "{\"format\":\"lg-dump\",\"version\":" LG_DUMP_VERSION_STR ",\"job\":\"x\",\"created\":5,\"modified\":9,\"flags\":0,\"keys\":{}," extra ",\"boundary\":0}"
#define DOC(hdr, ...) "[" hdr "," __VA_ARGS__ "]"
		/* a minimal valid one: node, edge, prop, graph prop, deletion */
		const char *ok =
			DOC(H("\"nodes\":1,\"edges\":1,\"end\":7"),
			    "[\"x\",1700000000000000,[[\"n\",\"t\",\"a\"],[\"n\",\"t\",\"b\"],[\"e\",1,2,\"e\",\"\"],[\"p\",1,\"k\",1],[\"p\",0,\"g\",true],[\"d\",4]]],"
			    "[\"end\",{\"txns\":1,\"ops\":6,\"changes\":0,\"flows\":0,\"queued\":0,\"tasks\":0,\"reports\":0,\"claims\":0}]");
		/* deleting prop 4 leaves nodes=2 edges=1; end 7 */
		const char *good = ok;
		buf_t d = t_jdoc(good);
		/* nodes/edges must be the header's: 2 nodes + 1 edge are live, the header says nodes 1 */
		CHECK(LG_E_DIVERGED == restore_as(ID_D, d.p, d.n, 0));
		lg_mem_free(d.p);
		d = t_jdoc(DOC(H("\"nodes\":2,\"edges\":1,\"end\":7"),
		             "[\"x\",1700000000000000,[[\"n\",\"t\",\"a\"],[\"n\",\"t\",\"b\"],[\"e\",1,2,\"e\",\"\"],[\"p\",1,\"k\",1],[\"p\",0,\"g\",true],[\"d\",4]]],"
		             "[\"end\",{\"txns\":1,\"ops\":6,\"changes\":0,\"flows\":0,\"queued\":0,\"tasks\":0,\"reports\":0,\"claims\":0}]"));
		CHECK(LG_OK == restore_as(ID_D, d.p, d.n, 0));
		lg_mem_free(d.p);
		CHECK(LG_OK == t_run(lg, LG_OP_JOB_DELETE, &(lg_args_t){ .id = ID_D }, NULL, 0, NULL, 64, NULL));

		/* each txn keeps its own stamp across a restore: $last_modified reads it back, not the restore time */
		d = t_jdoc(DOC(H("\"nodes\":2,\"edges\":0,\"end\":3"),
		             "[\"x\",1700000001000000,[[\"n\",\"t\",\"a\"]]],[\"x\",1700000009500000,[[\"n\",\"t\",\"b\"]]],"
		             "[\"end\",{\"txns\":2,\"ops\":2,\"changes\":0,\"flows\":0,\"queued\":0,\"tasks\":0,\"reports\":0,\"claims\":0}]"));
		CHECK(LG_OK == restore_as(ID_D, d.p, d.n, 0));
		lg_mem_free(d.p);
		{
			lg_args_t la = { .id = ID_D, .limit = 1000 };
			buf_t dd;
			CHECK(LG_OK == t_run(lg, LG_OP_JOB_DELTA, &la, NULL, 0, &dd, 4096, NULL));
			char *j;
			json_of(dd, &j);
			CHECK(strstr(j, "\"value\":\"a\",\"$updateID\":1,\"$last_modified\":\"2023-11-14T22:13:21.000000Z\""));
			CHECK(strstr(j, "\"value\":\"b\",\"$updateID\":2,\"$last_modified\":\"2023-11-14T22:13:29.500000Z\""));
			lg_mem_free(j);
			free(dd.p);
		}
		CHECK(LG_OK == t_run(lg, LG_OP_JOB_DELETE, &(lg_args_t){ .id = ID_D }, NULL, 0, NULL, 64, NULL));

		/* the four reserved graph properties restore through the internal path and read back as settings; the change row the
		 * replay makes for their txn must be the one the document lists, which gives it its actor and reason */
#define SETTINGS_X "[\"x\",1700000000000000,[[\"p\",0,\"$roles\",{\"u\":[\"r\"]}],[\"p\",0,\"$enabled\",false],[\"p\",0,\"$priority\",7],[\"p\",0,\"$config\",{\"a\":1}]]],"
#define SETTINGS_END(n) "[\"end\",{\"txns\":1,\"ops\":4,\"changes\":" #n ",\"flows\":0,\"queued\":0,\"tasks\":0,\"reports\":0,\"claims\":0}]"
		{
			static const struct { const char *g; int n; lg_err_t want; const char *what; } bad[] = {
				{ "", 0, LG_E_DIVERGED, "no change row" },
				{ "[\"g\",{\"txn\":1,\"flags\":7}],", 1, LG_E_DIVERGED, "other flags" },
				{ "[\"g\",{\"txn\":2,\"flags\":23}],", 1, LG_E_DIVERGED, "a txn that changed nothing" },
				{ "[\"g\",{\"txn\":1,\"flags\":23}],[\"g\",{\"txn\":1,\"flags\":23}],", 2, LG_E_BAD_ARG, "the same row twice" },
				{ "[\"g\",{\"txn\":1,\"flags\":64}],", 1, LG_E_BAD_ARG, "an unknown flag" },
				{ "[\"g\",{\"txn\":1,\"flags\":23,\"actor\":\"\"}],", 1, LG_E_BAD_ARG, "an empty actor" },
				{ "[\"g\",{\"txn\":1,\"flags\":23,\"reason\":\"a\\nb\"}],", 1, LG_E_BAD_ARG, "a control character" },
				{ "[\"g\",{\"txn\":1}],", 1, LG_E_BAD_ARG, "no flags" },
			};
			for(size_t i = 0; i < sizeof bad / sizeof *bad; i++){
				char doc[1024];
				char end[256];
				snprintf(end, sizeof end, "[\"end\",{\"txns\":1,\"ops\":4,\"changes\":%d,\"flows\":0,\"queued\":0,\"tasks\":0,\"reports\":0,\"claims\":0}]", bad[i].n);
				snprintf(doc, sizeof doc, "[%s,%s%s%s]", H("\"nodes\":0,\"edges\":0,\"end\":5"), SETTINGS_X, bad[i].g, end);
				d = t_jdoc(doc);
				lg_err_t got = restore_as(ID_D, d.p, d.n, 0);
				if(got != bad[i].want)
					fprintf(stderr, "change row case '%s': got %d\n", bad[i].what, (int)got);
				CHECK(got == bad[i].want);
				lg_mem_free(d.p);
			}
			CHECK(t_count_files(dir) == files);
		}
		d = t_jdoc(DOC(H("\"nodes\":0,\"edges\":0,\"end\":5"), SETTINGS_X
		             "[\"g\",{\"txn\":1,\"flags\":23,\"actor\":\"ops\",\"reason\":\"set up\"}]," SETTINGS_END(1)));
		CHECK(LG_OK == restore_as(ID_D, d.p, d.n, 0));
		lg_mem_free(d.p);
		{
			lg_args_t la = { .id = ID_D };
			buf_t cg;
			CHECK(LG_OK == t_run(lg, LG_OP_CHANGES, &la, NULL, 0, &cg, 4096, NULL));
			char *j;
			json_of(cg, &j);
			CHECK(strstr(j, "{\"txn\":1,\"timestamp\":1700000000.000000,\"actor\":\"ops\",\"reason\":\"set up\",\"changes\":{\"roles\":{\"u\":{\"new\":[\"r\"]}},"
			                "\"enabled\":{\"new\":false},\"priority\":{\"new\":7},\"config\":{\"a\":{\"new\":1}}}}"));
			lg_mem_free(j);
			free(cg.p);
		}
#undef SETTINGS_X
#undef SETTINGS_END
		{
			lg_args_t la = { .id = ID_D };
			buf_t cg;
			CHECK(LG_OK == t_run(lg, LG_OP_JOB_SETTINGS_GET, &la, NULL, 0, &cg, 4096, NULL));
			char *j;
			json_of(cg, &j);
			CHECK(strstr(j, "\"enabled\":false") && strstr(j, "\"priority\":7") && strstr(j, "\"roles\":{\"u\":[\"r\"]}") && strstr(j, "\"a\":1"));
			lg_mem_free(j);
			free(cg.p);
		}
		CHECK(LG_OK == t_run(lg, LG_OP_JOB_DELETE, &(lg_args_t){ .id = ID_D }, NULL, 0, NULL, 64, NULL));

		d = t_jdoc(DOC(H("\"nodes\":0,\"edges\":0,\"end\":3"),
		             "[\"x\",1700000000000000,[[\"p\",0,\"g\",[null,false,true,1,2.5,\"a\",\"b\"]],[\"p\",0,\"h\",{\"k\":[1,2],\"j\":{\"z\":[]}}]]],"
		             "[\"end\",{\"txns\":1,\"ops\":2,\"changes\":0,\"flows\":0,\"queued\":0,\"tasks\":0,\"reports\":0,\"claims\":0}]"));
		CHECK(LG_OK == restore_as(ID_D, d.p, d.n, 0));
		lg_mem_free(d.p);
		CHECK(LG_OK == t_run(lg, LG_OP_JOB_DELETE, &(lg_args_t){ .id = ID_D }, NULL, 0, NULL, 64, NULL));

		/* splice records: ids are 1 node, 2 big, 3 o, 4 the splice; the splice must continue big (id 2) and nothing else */
		{
			const char *old = "[10,20,30,40]";
			diff_t ok1 = diff_of(old, "[10,20,25,30,40]"), srt = diff_of(old, "[10,30,20,40]"), dup = diff_of(old, "[10,20,20,40]"),
			       cont = diff_of(old, "[10,[1],30,40]");
			char q[600], off[32], len[32], bigoff[32];
			snprintf(off, sizeof off, "%zu", ok1.off);
			snprintf(len, sizeof len, "%zu", ok1.len);
			snprintf(bigoff, sizeof bigoff, "%llu", 1ULL << 40);
#define Q(s) (snprintf(q, sizeof q, "\"%s\"", s), q)
			CHECK(LG_OK == splice_doc(old, "0", "big", "2", off, len, Q(ok1.b64)));
			CHECK(LG_E_BAD_ARG == splice_doc(old, "0", "big", "3", off, len, Q(ok1.b64))); /* parent of another chain */
			CHECK(LG_E_BAD_ARG == splice_doc(old, "0", "big", "9", off, len, Q(ok1.b64))); /* parent not in the log */
			CHECK(LG_E_BAD_ARG == splice_doc(old, "0", "big", "4", off, len, Q(ok1.b64))); /* parent is the record itself */
			CHECK(LG_E_BAD_ARG == splice_doc(old, "0", "o", "2", off, len, Q(ok1.b64)));   /* chain of big, key of o */
			CHECK(LG_E_BAD_ARG == splice_doc(old, "0", "nope", "2", off, len, Q(ok1.b64)));
			CHECK(LG_E_DIVERGED == splice_doc(old, "7", "big", "2", off, len, Q(ok1.b64)));
			CHECK(LG_E_BAD_ARG == splice_doc(old, "0", "$x", "2", off, len, Q(ok1.b64)));
			CHECK(LG_E_BAD_ARG == splice_doc(old, "0", "big", "2", bigoff, len, Q(ok1.b64)));
			CHECK(LG_E_BAD_ARG == splice_doc(old, "0", "big", "2", "18446744073709551615", len, Q(ok1.b64)));
			CHECK(LG_E_BAD_ARG == splice_doc(old, "0", "big", "2", off, "18446744073709551615", Q(ok1.b64)));
			CHECK(LG_E_BAD_ARG == splice_doc(old, "0", "big", "2", off, "1000", Q(ok1.b64)));
			CHECK(LG_E_BAD_ARG == splice_doc(old, "0", "big", "2", "-1", len, Q(ok1.b64)));
			CHECK(LG_E_BAD_ARG == splice_doc(old, "0", "big", "2", "1.5", len, Q(ok1.b64)));
			CHECK(LG_E_BAD_ARG == splice_doc(old, "0", "big", "2", off, len, "\"!!!!\""));
			CHECK(LG_E_BAD_ARG == splice_doc(old, "0", "big", "2", off, len, "\"QUJD=\""));  /* bad padding */
			CHECK(LG_E_BAD_ARG == splice_doc(old, "0", "big", "2", off, len, "\"QR==\""));   /* stray bits */
			CHECK(LG_E_BAD_ARG == splice_doc(old, "0", "big", "2", off, len, "17"));         /* not a string */
			CHECK(LG_E_BAD_ARG == splice_doc(old, "0", "big", "2", "0", "1", "\"\""));          /* drops the first byte: malformed result */
			char so[32], sl[32], co[32], cl[32], xo[32], xl[32];
			snprintf(so, sizeof so, "%zu", srt.off); snprintf(sl, sizeof sl, "%zu", srt.len);
			snprintf(co, sizeof co, "%zu", cont.off); snprintf(cl, sizeof cl, "%zu", cont.len);
			snprintf(xo, sizeof xo, "%zu", dup.off); snprintf(xl, sizeof xl, "%zu", dup.len);
			CHECK(LG_E_BAD_ARG == splice_doc(old, "0", "big", "2", so, sl, Q(srt.b64)));    /* unsorted result */
			CHECK(LG_E_BAD_ARG == splice_doc(old, "0", "big", "2", xo, xl, Q(dup.b64)));    /* repeated element */
			CHECK(LG_E_BAD_ARG == splice_doc(old, "0", "big", "2", co, cl, Q(cont.b64)));   /* container in an array */
			/* a missing field */
			CHECK(LG_E_BAD_ARG == splice_doc(old, "0", "big", "2", off, len, "null"));
			/* several regions: [10,20,30,40] to [5,10,20,30,40,50], two inserts; out of order, overlapping or empty lists are refused */
			{
				buf_t a = t_jdoc(old), b2 = t_jdoc("[5,10,20,30,40,50]"), five = t_jdoc("[5]"), fifty = t_jdoc("[50]");
				char p5[16], p50[16], ok[256], r[256];
				b64enc(five.p + 1, five.n - 3, p5);   /* the element alone: no brackets, no document end */
				b64enc(fifty.p + 1, fifty.n - 3, p50);
				const size_t at = a.n - 2;            /* before the array's closing marker */
				snprintf(ok, sizeof ok, "[[1,0,\"%s\"],[%zu,0,\"%s\"]]", p5, at - 1, p50);
				CHECK(LG_OK == splice_doc_r(old, "0", "big", "2", ok));
				snprintf(r, sizeof r, "[[1,0,\"%s\"],[0,0,\"%s\"]]", p5, p50);
				CHECK(LG_E_BAD_ARG == splice_doc_r(old, "0", "big", "2", r));   /* second region without a gap */
				snprintf(r, sizeof r, "[[1,0,\"\"]]");
				CHECK(LG_E_BAD_ARG == splice_doc_r(old, "0", "big", "2", r));   /* a region that changes nothing */
				CHECK(LG_E_BAD_ARG == splice_doc_r(old, "0", "big", "2", "[]")); /* no region */
				snprintf(r, sizeof r, "[[%zu,1,\"\"]]", a.n - 1);
				CHECK(LG_E_BAD_ARG == splice_doc_r(old, "0", "big", "2", r));   /* the document end */
				CHECK(LG_E_BAD_ARG == splice_doc_r(old, "0", "big", "2", "[[1,0]]"));
				CHECK(LG_E_BAD_ARG == splice_doc_r(old, "0", "big", "2", "[[1,0,\"\",4]]"));
				CHECK(LG_E_BAD_ARG == splice_doc_r(old, "0", "big", "2", "{}"));
				(void)b2;
				lg_mem_free(a.p); lg_mem_free(b2.p); lg_mem_free(five.p); lg_mem_free(fifty.p);
			}
#undef Q
		}

		struct { const char *json; lg_err_t want; const char *why; } bad[] = {
			{ DOC(H("\"nodes\":2,\"edges\":0,\"end\":3"), "[\"x\",1700000000000000,[[\"n\",\"t\",\"a\"],[\"n\",\"t\",\"a\"]]],[\"end\",{\"txns\":1,\"ops\":2,\"changes\":0,\"flows\":0,\"queued\":0,\"tasks\":0,\"reports\":0,\"claims\":0}]"), LG_E_DIVERGED, "duplicate node" },
			{ DOC(H("\"nodes\":1,\"edges\":1,\"end\":3"), "[\"x\",1700000000000000,[[\"n\",\"t\",\"a\"],[\"e\",1,9,\"e\",\"\"]]],[\"end\",{\"txns\":1,\"ops\":2,\"changes\":0,\"flows\":0,\"queued\":0,\"tasks\":0,\"reports\":0,\"claims\":0}]"), LG_E_DIVERGED, "edge to nothing" },
			{ DOC(H("\"nodes\":0,\"edges\":0,\"end\":2"), "[\"x\",1700000000000000,[[\"p\",0,\"g\",[3,1,2]]]],[\"end\",{\"txns\":1,\"ops\":1,\"changes\":0,\"flows\":0,\"queued\":0,\"tasks\":0,\"reports\":0,\"claims\":0}]"), LG_E_BAD_ARG, "unsorted array" },
			{ DOC(H("\"nodes\":0,\"edges\":0,\"end\":2"), "[\"x\",1700000000000000,[[\"p\",0,\"g\",[1,1]]]],[\"end\",{\"txns\":1,\"ops\":1,\"changes\":0,\"flows\":0,\"queued\":0,\"tasks\":0,\"reports\":0,\"claims\":0}]"), LG_E_BAD_ARG, "repeated element" },
			{ DOC(H("\"nodes\":0,\"edges\":0,\"end\":2"), "[\"x\",1700000000000000,[[\"p\",0,\"g\",[1,1.0]]]],[\"end\",{\"txns\":1,\"ops\":1,\"changes\":0,\"flows\":0,\"queued\":0,\"tasks\":0,\"reports\":0,\"claims\":0}]"), LG_E_BAD_ARG, "numerically equal elements" },
			{ DOC(H("\"nodes\":0,\"edges\":0,\"end\":2"), "[\"x\",1700000000000000,[[\"p\",0,\"g\",[\"b\",\"a\"]]]],[\"end\",{\"txns\":1,\"ops\":1,\"changes\":0,\"flows\":0,\"queued\":0,\"tasks\":0,\"reports\":0,\"claims\":0}]"), LG_E_BAD_ARG, "unsorted strings" },
			{ DOC(H("\"nodes\":0,\"edges\":0,\"end\":2"), "[\"x\",1700000000000000,[[\"p\",0,\"g\",[\"a\",1]]]],[\"end\",{\"txns\":1,\"ops\":1,\"changes\":0,\"flows\":0,\"queued\":0,\"tasks\":0,\"reports\":0,\"claims\":0}]"), LG_E_BAD_ARG, "string before number" },
			{ DOC(H("\"nodes\":0,\"edges\":0,\"end\":2"), "[\"x\",1700000000000000,[[\"p\",0,\"g\",{\"a\":{\"b\":[2,1]}}]]],[\"end\",{\"txns\":1,\"ops\":1,\"changes\":0,\"flows\":0,\"queued\":0,\"tasks\":0,\"reports\":0,\"claims\":0}]"), LG_E_BAD_ARG, "nested unsorted array" },
			{ DOC(H("\"nodes\":0,\"edges\":0,\"end\":2"), "[\"x\",1700000000000000,[[\"p\",0,\"g\",[[1]]]]],[\"end\",{\"txns\":1,\"ops\":1,\"changes\":0,\"flows\":0,\"queued\":0,\"tasks\":0,\"reports\":0,\"claims\":0}]"), LG_E_BAD_ARG, "container in an array" },
			{ DOC(H("\"nodes\":0,\"edges\":0,\"end\":2"), "[\"x\",1700000000000000,[[\"p\",0,\"g\",{\"a\":1,\"a\":2}]]],[\"end\",{\"txns\":1,\"ops\":1,\"changes\":0,\"flows\":0,\"queued\":0,\"tasks\":0,\"reports\":0,\"claims\":0}]"), LG_E_BAD_ARG, "repeated key" },
			{ DOC(H("\"nodes\":0,\"edges\":0,\"end\":2"), "[\"x\",1700000000000000,[[\"p\",0,\"$other\",1]]],[\"end\",{\"txns\":1,\"ops\":1,\"changes\":0,\"flows\":0,\"queued\":0,\"tasks\":0,\"reports\":0,\"claims\":0}]"), LG_E_BAD_ARG, "unknown reserved key" },
			{ DOC(H("\"nodes\":0,\"edges\":0,\"end\":2"), "[\"x\",1700000000000000,[[\"p\",0,\"$\",1]]],[\"end\",{\"txns\":1,\"ops\":1,\"changes\":0,\"flows\":0,\"queued\":0,\"tasks\":0,\"reports\":0,\"claims\":0}]"), LG_E_BAD_ARG, "bare dollar key" },
			{ DOC(H("\"nodes\":1,\"edges\":0,\"end\":3"), "[\"x\",1700000000000000,[[\"n\",\"t\",\"a\"],[\"p\",1,\"$roles\",{}]]],[\"end\",{\"txns\":1,\"ops\":2,\"changes\":0,\"flows\":0,\"queued\":0,\"tasks\":0,\"reports\":0,\"claims\":0}]"), LG_E_BAD_ARG, "reserved key on a node" },
			{ DOC(H("\"nodes\":1,\"edges\":0,\"end\":3"), "[\"x\",1700000000000000,[[\"n\",\"t\",\"a\"],[\"p\",1,\"$other\",{}]]],[\"end\",{\"txns\":1,\"ops\":2,\"changes\":0,\"flows\":0,\"queued\":0,\"tasks\":0,\"reports\":0,\"claims\":0}]"), LG_E_BAD_ARG, "unknown $ key on a node" },
			{ DOC(H("\"nodes\":1,\"edges\":0,\"end\":3"), "[\"x\",1700000000000000,[[\"n\",\"t\",\"a\"],[\"p\",0,\"$depth\",1]]],[\"end\",{\"txns\":1,\"ops\":2,\"changes\":0,\"flows\":0,\"queued\":0,\"tasks\":0,\"reports\":0,\"claims\":0}]"), LG_E_BAD_ARG, "entity key on the graph" },
			{ DOC(H("\"nodes\":1,\"edges\":0,\"end\":3"), "[\"x\",1700000000000000,[[\"n\",\"t\",\"a\"],[\"p\",7,\"k\",1]]],[\"end\",{\"txns\":1,\"ops\":2,\"changes\":0,\"flows\":0,\"queued\":0,\"tasks\":0,\"reports\":0,\"claims\":0}]"), LG_E_DIVERGED, "prop on nothing" },
			{ DOC(H("\"nodes\":1,\"edges\":0,\"end\":3"), "[\"x\",1700000000000000,[[\"n\",\"t\",\"a\"],[\"d\",9]]],[\"end\",{\"txns\":1,\"ops\":2,\"changes\":0,\"flows\":0,\"queued\":0,\"tasks\":0,\"reports\":0,\"claims\":0}]"), LG_E_DIVERGED, "delete nothing" },
			{ DOC(H("\"nodes\":1,\"edges\":0,\"end\":3"), "[\"x\",1700000000000000,[[\"n\",\"t\",\"a\"],[\"p\",1,\"k\",1],[\"p\",1,\"k\",1]]],[\"end\",{\"txns\":1,\"ops\":3,\"changes\":0,\"flows\":0,\"queued\":0,\"tasks\":0,\"reports\":0,\"claims\":0}]"), LG_E_DIVERGED, "no-op update" },
			/* the boundary is a txn id: the one after the enabling txn, so 2 .. txns+1; a document of one txn has 2 and nothing else */
			{ "[{\"format\":\"lg-dump\",\"version\":" LG_DUMP_VERSION_STR ",\"job\":\"x\",\"created\":5,\"modified\":9,\"flags\":0,\"keys\":{},\"nodes\":1,\"edges\":0,\"end\":3,\"boundary\":18446744073709551615},[\"x\",1700000000000000,[[\"n\",\"t\",\"a\"],[\"p\",1,\"k\",1]]],[\"end\",{\"txns\":1,\"ops\":2,\"changes\":0,\"flows\":0,\"queued\":0,\"tasks\":0,\"reports\":0,\"claims\":0}]]", LG_E_BAD_ARG, "boundary out of range" },
			{ DOC(H("\"nodes\":1,\"edges\":0,\"end\":4"), "[\"x\",1700000000000000,[[\"n\",\"t\",\"a\"]]],[\"end\",{\"txns\":1,\"ops\":1,\"changes\":0,\"flows\":0,\"queued\":0,\"tasks\":0,\"reports\":0,\"claims\":0}]"), LG_E_DIVERGED, "end differs from the log" },
			{ DOC(H("\"nodes\":1,\"edges\":0,\"end\":2"), "[\"x\",1700000000000000,[[\"n\",\"t\",\"a\"]]],[\"end\",{\"txns\":2,\"ops\":1,\"changes\":0,\"flows\":0,\"queued\":0,\"tasks\":0,\"reports\":0,\"claims\":0}]"), LG_E_BAD_ARG, "trailer count" },
			{ DOC(H("\"nodes\":1,\"edges\":0,\"end\":2"), "[\"x\",1700000000000000,[[\"n\",\"t\",\"a\"]]]"), LG_E_BAD_ARG, "no trailer" },
			{ DOC(H("\"nodes\":1,\"edges\":0,\"end\":2"), "[\"x\",[[\"n\",\"t\",\"a\"]]],[\"end\",{\"txns\":1,\"ops\":1,\"changes\":0,\"flows\":0,\"queued\":0,\"tasks\":0,\"reports\":0,\"claims\":0}]"), LG_E_BAD_ARG, "txn without a stamp" },
			{ DOC(H("\"nodes\":1,\"edges\":0,\"end\":2"), "[\"x\",0,[[\"n\",\"t\",\"a\"]]],[\"end\",{\"txns\":1,\"ops\":1,\"changes\":0,\"flows\":0,\"queued\":0,\"tasks\":0,\"reports\":0,\"claims\":0}]"), LG_E_BAD_ARG, "zero stamp" },
			{ DOC(H("\"nodes\":1,\"edges\":0,\"end\":2"), "[\"x\",-5,[[\"n\",\"t\",\"a\"]]],[\"end\",{\"txns\":1,\"ops\":1,\"changes\":0,\"flows\":0,\"queued\":0,\"tasks\":0,\"reports\":0,\"claims\":0}]"), LG_E_BAD_ARG, "negative stamp" },
			{ DOC(H("\"nodes\":1,\"edges\":0,\"end\":2"), "[\"x\",\"2023\",[[\"n\",\"t\",\"a\"]]],[\"end\",{\"txns\":1,\"ops\":1,\"changes\":0,\"flows\":0,\"queued\":0,\"tasks\":0,\"reports\":0,\"claims\":0}]"), LG_E_BAD_ARG, "stamp not a number" },
			{ DOC(H("\"nodes\":0,\"edges\":0,\"end\":1"), "[\"x\",1700000000000000,[]],[\"end\",{\"txns\":1,\"ops\":0,\"changes\":0,\"flows\":0,\"queued\":0,\"tasks\":0,\"reports\":0,\"claims\":0}]"), LG_E_BAD_ARG, "empty txn" },
			{ DOC(H("\"nodes\":1,\"edges\":0,\"end\":2"), "[\"x\",1700000000000000,[[\"n\",\"t\",\"a\"]]],[\"s\",{}],[\"x\",1700000000000000,[[\"n\",\"t\",\"b\"]]],[\"end\",{\"txns\":2,\"ops\":2,\"changes\":0,\"flows\":0,\"queued\":0,\"tasks\":0,\"reports\":0,\"claims\":0}]"), LG_E_BAD_ARG, "out of order" },
			{ DOC(H("\"nodes\":1,\"edges\":0,\"end\":2"), "[\"x\",1700000000000000,[[\"z\",\"t\",\"a\"]]],[\"end\",{\"txns\":1,\"ops\":1,\"changes\":0,\"flows\":0,\"queued\":0,\"tasks\":0,\"reports\":0,\"claims\":0}]"), LG_E_BAD_ARG, "unknown op" },
			{ DOC(H("\"nodes\":1,\"edges\":0,\"end\":2"), "[\"x\",1700000000000000,[[\"n\",\"t\",\"a\"]]],[\"k\",{\"task\":\"00000000-0000-7000-8000-000000000001\",\"adapter\":\"A\",\"state\":\"queued\",\"ids\":[5]}],[\"end\",{\"txns\":1,\"ops\":1,\"changes\":0,\"flows\":0,\"queued\":0,\"tasks\":1}]"), LG_E_BAD_ARG, "task id outside the log" },
			{ DOC(H("\"nodes\":1,\"edges\":0,\"end\":2"), "[\"x\",1700000000000000,[[\"n\",\"t\",\"a\"]]],[\"f\",\"A\",{\"query\":\"n(\",\"pos\":1}],[\"end\",{\"txns\":1,\"ops\":1,\"changes\":0,\"flows\":1,\"queued\":0,\"tasks\":0,\"reports\":0,\"claims\":0}]"), LG_E_BAD_ARG, "bad flow query" },
			{ DOC(H("\"nodes\":1,\"edges\":0,\"end\":2"), "[\"x\",1700000000000000,[[\"n\",\"t\",\"a\"]]],[\"k\",{\"task\":\"00000000-0000-7000-8000-000000000001\",\"adapter\":\"A\",\"state\":\"queued\",\"ids\":[[1],[]]}],[\"end\",{\"txns\":1,\"ops\":1,\"changes\":0,\"flows\":0,\"queued\":0,\"tasks\":1}]"), LG_E_BAD_ARG, "empty task record" },
			{ DOC(H("\"nodes\":1,\"edges\":0,\"end\":2"), "[\"x\",1700000000000000,[[\"n\",\"t\",\"a\"]]],[\"k\",{\"task\":\"00000000-0000-7000-8000-000000000001\",\"adapter\":\"A\",\"state\":\"queued\",\"ids\":[]}],[\"end\",{\"txns\":1,\"ops\":1,\"changes\":0,\"flows\":0,\"queued\":0,\"tasks\":1}]"), LG_E_BAD_ARG, "task without records" },
			/* a flow's pos is a txn id of the document: 1 .. txns+1 (here txns = 1) */
			{ DOC(H("\"nodes\":1,\"edges\":0,\"end\":2"), "[\"x\",1700000000000000,[[\"n\",\"t\",\"a\"]]],[\"f\",\"A\",{\"query\":\"n()\",\"pos\":1,\"limit\":0}],[\"end\",{\"txns\":1,\"ops\":1,\"changes\":0,\"flows\":1,\"queued\":0,\"tasks\":0,\"reports\":0,\"claims\":0}]"), LG_E_BAD_ARG, "flow limit 0" },
			{ DOC(H("\"nodes\":1,\"edges\":0,\"end\":2"), "[\"x\",1700000000000000,[[\"n\",\"t\",\"a\"]]],[\"q\",\"A\",\"n()\",[1]],[\"end\",{\"txns\":1,\"ops\":1,\"changes\":0,\"flows\":0,\"queued\":1,\"tasks\":0,\"reports\":0,\"claims\":0}]"), LG_E_BAD_ARG, "buffered record of a missing flow" },
			{ DOC(H("\"nodes\":1,\"edges\":0,\"end\":2"), "[\"x\",1700000000000000,[[\"n\",\"t\",\"a\"]]],[\"f\",\"A\",{\"query\":\"n()\",\"pos\":1}],[\"q\",\"A\",\"n()\",[5]],[\"end\",{\"txns\":1,\"ops\":1,\"changes\":0,\"flows\":1,\"queued\":1,\"tasks\":0,\"reports\":0,\"claims\":0}]"), LG_E_BAD_ARG, "buffered record outside the log" },
			{ DOC(H("\"nodes\":1,\"edges\":0,\"end\":2"), "[\"x\",1700000000000000,[[\"n\",\"t\",\"a\"]]],[\"f\",\"A\",{\"query\":\"n()\",\"pos\":1}],[\"q\",\"A\",\"n()\",[]],[\"end\",{\"txns\":1,\"ops\":1,\"changes\":0,\"flows\":1,\"queued\":1,\"tasks\":0,\"reports\":0,\"claims\":0}]"), LG_E_BAD_ARG, "empty buffered record" },
			{ DOC(H("\"nodes\":1,\"edges\":0,\"end\":2"), "[\"x\",1700000000000000,[[\"n\",\"t\",\"a\"]]],[\"f\",\"A\",{\"query\":\"n()\",\"pos\":1}],[\"q\",\"A\",\"n()\",[1]],[\"end\",{\"txns\":1,\"ops\":1,\"changes\":0,\"flows\":1,\"queued\":0,\"tasks\":0,\"reports\":0,\"claims\":0}]"), LG_E_BAD_ARG, "trailer queued count" },
			{ DOC(H("\"nodes\":1,\"edges\":0,\"end\":2"), "[\"x\",1700000000000000,[[\"n\",\"t\",\"a\"]]],[\"f\",\"A\",{\"query\":\"n()\",\"pos\":1}],[\"k\",{\"task\":\"nope\",\"adapter\":\"A\",\"state\":\"queued\",\"ids\":[[1]]}],[\"end\",{\"txns\":1,\"ops\":1,\"changes\":0,\"flows\":1,\"queued\":0,\"tasks\":1}]"), LG_E_BAD_ARG, "task id not a uuid" },
			{ "[{\"format\":\"lg-dump\",\"version\":" LG_DUMP_VERSION_STR ",\"job\":\"x\",\"created\":5,\"modified\":9,\"flags\":0,\"keys\":{},\"nodes\":0,\"edges\":0,\"end\":1,\"boundary\":0,\"extra\":1},[\"end\",{\"txns\":0,\"ops\":0,\"changes\":0,\"flows\":0,\"queued\":0,\"tasks\":0,\"reports\":0,\"claims\":0}]]", LG_E_BAD_ARG, "unknown header member" },
			{ "[{\"format\":\"lg-dump\",\"version\":\"nine\",\"job\":\"x\",\"created\":5,\"modified\":9,\"flags\":0,\"keys\":{},\"nodes\":0,\"edges\":0,\"end\":1,\"boundary\":0},[\"end\",{\"txns\":0,\"ops\":0,\"changes\":0,\"flows\":0,\"queued\":0,\"tasks\":0,\"reports\":0,\"claims\":0}]]", LG_E_BAD_ARG, "version not a number" },
			{ "[{\"format\":\"lg-dump\",\"version\":" LG_DUMP_VERSION_STR ",\"version\":" LG_DUMP_VERSION_STR ",\"job\":\"x\",\"created\":5,\"modified\":9,\"flags\":0,\"keys\":{},\"nodes\":0,\"edges\":0,\"end\":1,\"boundary\":0},[\"end\",{\"txns\":0,\"ops\":0,\"changes\":0,\"flows\":0,\"queued\":0,\"tasks\":0,\"reports\":0,\"claims\":0}]]", LG_E_BAD_ARG, "repeated header member" },
			{ "[[],[\"end\",{\"txns\":0,\"ops\":0,\"changes\":0,\"flows\":0,\"queued\":0,\"tasks\":0,\"reports\":0,\"claims\":0}]]", LG_E_BAD_ARG, "header not an object" },
			{ DOC(H("\"nodes\":1,\"edges\":0,\"end\":2"), "[\"x\",1700000000000000,[[\"n\",\"t\",\"a\"]]],[\"end\",{\"txns\":1,\"ops\":1,\"changes\":0,\"flows\":0,\"queued\":0,\"bogus\":1}]"), LG_E_BAD_ARG, "unknown trailer member" },
			{ DOC(H("\"nodes\":1,\"edges\":0,\"end\":2"), "[\"x\",1700000000000000,[[\"n\",\"t\",\"a\"]]],[\"end\",{\"txns\":1,\"txns\":1,\"ops\":1,\"changes\":0,\"flows\":0,\"queued\":0,\"tasks\":0,\"reports\":0,\"claims\":0}]"), LG_E_BAD_ARG, "repeated trailer member" },
			{ DOC(H("\"nodes\":1,\"edges\":0,\"end\":2"), "[\"x\",1700000000000000,[[\"n\",\"t\",\"a\"]]],[\"end\",{\"txns\":1,\"ops\":1,\"changes\":0,\"flows\":0,\"queued\":0}]"), LG_E_BAD_ARG, "incomplete trailer" },
			{ DOC(H("\"nodes\":1,\"edges\":0,\"end\":2"), "[\"x\",1700000000000000,[[\"n\",\"t\",\"a\"]]],[\"q\",5],[\"end\",{\"txns\":1,\"ops\":1,\"changes\":0,\"flows\":0,\"queued\":0,\"tasks\":0,\"reports\":0,\"claims\":0}]"), LG_E_BAD_ARG, "unexpected element" },
			{ DOC(H("\"nodes\":1,\"edges\":0,\"end\":2"), "[\"x\",1700000000000000,[[\"n\",\"t\",\"a\"]]],[\"k\",5],[\"end\",{\"txns\":1,\"ops\":1,\"changes\":0,\"flows\":0,\"queued\":0,\"tasks\":1}]"), LG_E_BAD_ARG, "task element not an object" },
			{ DOC(H("\"nodes\":1,\"edges\":0,\"end\":2"), "[\"x\",1700000000000000,[[\"n\",\"t\",\"a\"]]],[\"f\",\"A\",5],[\"end\",{\"txns\":1,\"ops\":1,\"changes\":0,\"flows\":1,\"queued\":0,\"tasks\":0,\"reports\":0,\"claims\":0}]"), LG_E_BAD_ARG, "flow element not an object" },
			{ DOC(H("\"nodes\":1,\"edges\":0,\"end\":3"), "[\"x\",1700000000000000,[[\"n\",\"t\",\"a\"],[\"d\",1],[\"d\",1]]],[\"end\",{\"txns\":1,\"ops\":3,\"changes\":0,\"flows\":0,\"queued\":0,\"tasks\":0,\"reports\":0,\"claims\":0}]"), LG_E_DIVERGED, "delete what is already deleted" },
			{ DOC(H("\"nodes\":1,\"edges\":0,\"end\":3"), "[\"x\",1700000000000000,[[\"n\",\"t\",\"a\"],[\"d\",1],[\"p\",2,\"k\",1]]],[\"end\",{\"txns\":1,\"ops\":3,\"changes\":0,\"flows\":0,\"queued\":0,\"tasks\":0,\"reports\":0,\"claims\":0}]"), LG_E_DIVERGED, "property on a deletion record" },
			{ DOC(H("\"nodes\":1,\"edges\":0,\"end\":4"), "[\"x\",1700000000000000,[[\"n\",\"t\",\"a\"],[\"p\",1,\"k\",1],[\"p\",2,\"m\",1]]],[\"end\",{\"txns\":1,\"ops\":3,\"changes\":0,\"flows\":0,\"queued\":0,\"tasks\":0,\"reports\":0,\"claims\":0}]"), LG_E_BAD_ARG, "property on a property" },
			{ DOC(H("\"nodes\":1,\"edges\":0,\"end\":4"), "[\"x\",1700000000000000,[[\"n\",\"t\",\"a\"],[\"p\",1,\"k\",1],[\"sp\",2,\"m\",2,[[0,0,\"MQ==\"]]]]],[\"end\",{\"txns\":1,\"ops\":3,\"changes\":0,\"flows\":0,\"queued\":0,\"tasks\":0,\"reports\":0,\"claims\":0}]"), LG_E_BAD_ARG, "splice on a property" },
			{ DOC(H("\"nodes\":1,\"edges\":1,\"end\":4"), "[\"x\",1700000000000000,[[\"n\",\"t\",\"a\"],[\"d\",1],[\"e\",1,1,\"e\",\"\"]]],[\"end\",{\"txns\":1,\"ops\":3,\"changes\":0,\"flows\":0,\"queued\":0,\"tasks\":0,\"reports\":0,\"claims\":0}]"), LG_E_DIVERGED, "edge endpoint deleted" },
			/* a report row: seq rises, its txn range lies inside the document (here txns = 1, so up to 2), and every member is there */
			{ DOC(H("\"nodes\":1,\"edges\":0,\"end\":2"), "[\"x\",1700000000000000,[[\"n\",\"t\",\"a\"]]],[\"r\",{\"seq\":2,\"task\":\"00000000-0000-7000-8000-000000000001\",\"adapter\":\"A\",\"from\":\"active\",\"state\":\"done\",\"retries\":0,\"pos_before\":1,\"pos_after\":1,\"stamp\":1700000000000000,\"claimed\":0}],[\"r\",{\"seq\":1,\"task\":\"00000000-0000-7000-8000-000000000001\",\"adapter\":\"A\",\"from\":\"active\",\"state\":\"done\",\"retries\":0,\"pos_before\":1,\"pos_after\":1,\"stamp\":1700000000000000,\"claimed\":0}],[\"end\",{\"txns\":1,\"ops\":1,\"changes\":0,\"flows\":0,\"queued\":0,\"tasks\":0,\"reports\":2,\"claims\":0}]"), LG_E_BAD_ARG, "report seq out of order" },
			{ DOC(H("\"nodes\":1,\"edges\":0,\"end\":2"), "[\"x\",1700000000000000,[[\"n\",\"t\",\"a\"]]],[\"r\",{\"seq\":1,\"task\":\"00000000-0000-7000-8000-000000000001\",\"adapter\":\"A\",\"from\":\"active\",\"state\":\"done\",\"retries\":0,\"pos_before\":1,\"pos_after\":1,\"stamp\":1700000000000000,\"claimed\":0}],[\"r\",{\"seq\":3,\"task\":\"00000000-0000-7000-8000-000000000001\",\"adapter\":\"A\",\"from\":\"active\",\"state\":\"done\",\"retries\":0,\"pos_before\":1,\"pos_after\":1,\"stamp\":1700000000000000,\"claimed\":0}],[\"end\",{\"txns\":1,\"ops\":1,\"changes\":0,\"flows\":0,\"queued\":0,\"tasks\":0,\"reports\":2,\"claims\":0}]"), LG_E_BAD_ARG, "report seq skips one" },
			{ DOC(H("\"nodes\":2,\"edges\":0,\"end\":3"), "[\"x\",1700000000000000,[[\"n\",\"t\",\"a\"]]],[\"x\",1700000000000000,[[\"n\",\"t\",\"b\"]]],[\"r\",{\"seq\":1,\"task\":\"00000000-0000-7000-8000-000000000001\",\"adapter\":\"A\",\"from\":\"active\",\"state\":\"done\",\"retries\":0,\"pos_before\":2,\"pos_after\":3,\"stamp\":1700000000000000,\"claimed\":0}],[\"r\",{\"seq\":2,\"task\":\"00000000-0000-7000-8000-000000000001\",\"adapter\":\"A\",\"from\":\"active\",\"state\":\"done\",\"retries\":0,\"pos_before\":1,\"pos_after\":2,\"stamp\":1700000000000000,\"claimed\":0}],[\"end\",{\"txns\":2,\"ops\":2,\"changes\":0,\"flows\":0,\"queued\":0,\"tasks\":0,\"reports\":2,\"claims\":0}]"), LG_E_BAD_ARG, "report positions fall" },
			{ DOC(H("\"nodes\":2,\"edges\":0,\"end\":3"), "[\"x\",1700000000000000,[[\"n\",\"t\",\"a\"]]],[\"x\",1700000000000000,[[\"n\",\"t\",\"b\"]]],[\"r\",{\"seq\":1,\"task\":\"00000000-0000-7000-8000-000000000001\",\"adapter\":\"A\",\"from\":\"active\",\"state\":\"done\",\"retries\":0,\"pos_before\":1,\"pos_after\":3,\"stamp\":1700000000000000,\"claimed\":0}],[\"r\",{\"seq\":2,\"task\":\"00000000-0000-7000-8000-000000000001\",\"adapter\":\"A\",\"from\":\"active\",\"state\":\"done\",\"retries\":0,\"pos_before\":2,\"pos_after\":2,\"stamp\":1700000000000000,\"claimed\":0}],[\"end\",{\"txns\":2,\"ops\":2,\"changes\":0,\"flows\":0,\"queued\":0,\"tasks\":0,\"reports\":2,\"claims\":0}]"), LG_E_BAD_ARG, "report pos_after falls" },
			{ DOC(H("\"nodes\":1,\"edges\":0,\"end\":2"), "[\"x\",1700000000000000,[[\"n\",\"t\",\"a\"]]],[\"r\",{\"seq\":1,\"seq\":1,\"task\":\"00000000-0000-7000-8000-000000000001\",\"adapter\":\"A\",\"from\":\"active\",\"state\":\"done\",\"retries\":0,\"pos_before\":1,\"pos_after\":1,\"stamp\":1700000000000000,\"claimed\":0}],[\"end\",{\"txns\":1,\"ops\":1,\"changes\":0,\"flows\":0,\"queued\":0,\"tasks\":0,\"reports\":1,\"claims\":0}]"), LG_E_BAD_ARG, "report member repeated" },
			{ DOC(H("\"nodes\":1,\"edges\":0,\"end\":2"), "[\"x\",1700000000000000,[[\"n\",\"t\",\"a\"]]],[\"r\",{\"seq\":1,\"task\":\"00000000-0000-7000-8000-000000000001\",\"adapter\":\"A\",\"from\":\"active\",\"state\":\"done\",\"retries\":0,\"pos_before\":1,\"pos_after\":1,\"stamp\":1700000000000000,\"claimed\":0}],[\"r\",{\"seq\":1,\"task\":\"00000000-0000-7000-8000-000000000001\",\"adapter\":\"A\",\"from\":\"active\",\"state\":\"done\",\"retries\":0,\"pos_before\":1,\"pos_after\":1,\"stamp\":1700000000000000,\"claimed\":0}],[\"end\",{\"txns\":1,\"ops\":1,\"changes\":0,\"flows\":0,\"queued\":0,\"tasks\":0,\"reports\":2,\"claims\":0}]"), LG_E_BAD_ARG, "report seq repeated" },
			{ DOC(H("\"nodes\":1,\"edges\":0,\"end\":2"), "[\"x\",1700000000000000,[[\"n\",\"t\",\"a\"]]],[\"r\",{\"seq\":0,\"task\":\"00000000-0000-7000-8000-000000000001\",\"adapter\":\"A\",\"from\":\"active\",\"state\":\"done\",\"retries\":0,\"pos_before\":1,\"pos_after\":1,\"stamp\":1700000000000000,\"claimed\":0}],[\"end\",{\"txns\":1,\"ops\":1,\"changes\":0,\"flows\":0,\"queued\":0,\"tasks\":0,\"reports\":1,\"claims\":0}]"), LG_E_BAD_ARG, "report seq 0" },
			{ DOC(H("\"nodes\":1,\"edges\":0,\"end\":2"), "[\"x\",1700000000000000,[[\"n\",\"t\",\"a\"]]],[\"r\",{\"seq\":1,\"task\":\"00000000-0000-7000-8000-000000000001\",\"adapter\":\"A\",\"from\":\"active\",\"state\":\"done\",\"retries\":0,\"pos_before\":1,\"pos_after\":3,\"stamp\":1700000000000000,\"claimed\":0}],[\"end\",{\"txns\":1,\"ops\":1,\"changes\":0,\"flows\":0,\"queued\":0,\"tasks\":0,\"reports\":1,\"claims\":0}]"), LG_E_BAD_ARG, "report range past the log" },
			{ DOC(H("\"nodes\":1,\"edges\":0,\"end\":2"), "[\"x\",1700000000000000,[[\"n\",\"t\",\"a\"]]],[\"r\",{\"seq\":1,\"task\":\"00000000-0000-7000-8000-000000000001\",\"adapter\":\"A\",\"from\":\"active\",\"state\":\"done\",\"retries\":0,\"pos_before\":2,\"pos_after\":1,\"stamp\":1700000000000000,\"claimed\":0}],[\"end\",{\"txns\":1,\"ops\":1,\"changes\":0,\"flows\":0,\"queued\":0,\"tasks\":0,\"reports\":1,\"claims\":0}]"), LG_E_BAD_ARG, "report range reversed" },
			{ DOC(H("\"nodes\":1,\"edges\":0,\"end\":2"), "[\"x\",1700000000000000,[[\"n\",\"t\",\"a\"]]],[\"r\",{\"seq\":1,\"task\":\"00000000-0000-7000-8000-000000000001\",\"adapter\":\"A\",\"from\":\"active\",\"state\":\"bogus\",\"retries\":0,\"pos_before\":1,\"pos_after\":1,\"stamp\":1700000000000000,\"claimed\":0}],[\"end\",{\"txns\":1,\"ops\":1,\"changes\":0,\"flows\":0,\"queued\":0,\"tasks\":0,\"reports\":1,\"claims\":0}]"), LG_E_BAD_ARG, "report state unknown" },
			{ DOC(H("\"nodes\":1,\"edges\":0,\"end\":2"), "[\"x\",1700000000000000,[[\"n\",\"t\",\"a\"]]],[\"r\",{\"seq\":1,\"task\":\"nope\",\"adapter\":\"A\",\"from\":\"active\",\"state\":\"done\",\"retries\":0,\"pos_before\":1,\"pos_after\":1,\"stamp\":1700000000000000,\"claimed\":0}],[\"end\",{\"txns\":1,\"ops\":1,\"changes\":0,\"flows\":0,\"queued\":0,\"tasks\":0,\"reports\":1,\"claims\":0}]"), LG_E_BAD_ARG, "report task not a uuid" },
			{ DOC(H("\"nodes\":1,\"edges\":0,\"end\":2"), "[\"x\",1700000000000000,[[\"n\",\"t\",\"a\"]]],[\"r\",{\"seq\":1,\"task\":\"00000000-0000-7000-8000-000000000001\",\"adapter\":\"A\",\"from\":\"active\",\"state\":\"done\",\"retries\":0,\"pos_before\":1,\"pos_after\":1,\"stamp\":1700000000000000}],[\"end\",{\"txns\":1,\"ops\":1,\"changes\":0,\"flows\":0,\"queued\":0,\"tasks\":0,\"reports\":1,\"claims\":0}]"), LG_E_BAD_ARG, "report without claimed" },
			{ DOC(H("\"nodes\":1,\"edges\":0,\"end\":2"), "[\"x\",1700000000000000,[[\"n\",\"t\",\"a\"]]],[\"r\",{\"seq\":1,\"task\":\"00000000-0000-7000-8000-000000000001\",\"adapter\":\"A\",\"from\":\"active\",\"state\":\"done\",\"retries\":0,\"pos_before\":1,\"pos_after\":1,\"stamp\":1700000000000000,\"claimed\":0}],[\"end\",{\"txns\":1,\"ops\":1,\"changes\":0,\"flows\":0,\"queued\":0,\"tasks\":0,\"reports\":2,\"claims\":0}]"), LG_E_BAD_ARG, "trailer report count" },
			/* a claim row: seq rises, and the task, adapter, retries, timeout_ms and claimed are all there; an instance is optional and must be valid */
			{ DOC(H("\"nodes\":1,\"edges\":0,\"end\":2"), "[\"x\",1700000000000000,[[\"n\",\"t\",\"a\"]]],[\"c\",{\"seq\":1,\"task\":\"00000000-0000-7000-8000-000000000001\",\"adapter\":\"A\",\"retries\":0,\"timeout_ms\":60000,\"claimed\":1700000000000000}],[\"c\",{\"seq\":1,\"task\":\"00000000-0000-7000-8000-000000000001\",\"adapter\":\"A\",\"retries\":0,\"timeout_ms\":60000,\"claimed\":1700000000000000}],[\"end\",{\"txns\":1,\"ops\":1,\"changes\":0,\"flows\":0,\"queued\":0,\"tasks\":0,\"reports\":0,\"claims\":2}]"), LG_E_BAD_ARG, "claim seq repeats" },
			{ DOC(H("\"nodes\":1,\"edges\":0,\"end\":2"), "[\"x\",1700000000000000,[[\"n\",\"t\",\"a\"]]],[\"c\",{\"seq\":2,\"task\":\"00000000-0000-7000-8000-000000000001\",\"adapter\":\"A\",\"retries\":0,\"timeout_ms\":60000,\"claimed\":1700000000000000}],[\"c\",{\"seq\":1,\"task\":\"00000000-0000-7000-8000-000000000001\",\"adapter\":\"A\",\"retries\":0,\"timeout_ms\":60000,\"claimed\":1700000000000000}],[\"end\",{\"txns\":1,\"ops\":1,\"changes\":0,\"flows\":0,\"queued\":0,\"tasks\":0,\"reports\":0,\"claims\":2}]"), LG_E_BAD_ARG, "claim seq falls" },
			{ DOC(H("\"nodes\":1,\"edges\":0,\"end\":2"), "[\"x\",1700000000000000,[[\"n\",\"t\",\"a\"]]],[\"c\",{\"seq\":1,\"task\":\"00000000-0000-7000-8000-000000000001\",\"adapter\":\"A\",\"retries\":0,\"timeout_ms\":60000,\"claimed\":1700000000000000}],[\"c\",{\"seq\":3,\"task\":\"00000000-0000-7000-8000-000000000001\",\"adapter\":\"A\",\"retries\":0,\"timeout_ms\":60000,\"claimed\":1700000000000000}],[\"end\",{\"txns\":1,\"ops\":1,\"changes\":0,\"flows\":0,\"queued\":0,\"tasks\":0,\"reports\":0,\"claims\":2}]"), LG_E_BAD_ARG, "claim seq skips one" },
			{ DOC(H("\"nodes\":1,\"edges\":0,\"end\":2"), "[\"x\",1700000000000000,[[\"n\",\"t\",\"a\"]]],[\"c\",{\"adapter\":\"B\",\"seq\":1,\"task\":\"00000000-0000-7000-8000-000000000001\",\"adapter\":\"A\",\"retries\":0,\"timeout_ms\":60000,\"claimed\":1700000000000000}],[\"end\",{\"txns\":1,\"ops\":1,\"changes\":0,\"flows\":0,\"queued\":0,\"tasks\":0,\"reports\":0,\"claims\":1}]"), LG_E_BAD_ARG, "claim member repeated" },
			{ DOC(H("\"nodes\":1,\"edges\":0,\"end\":2"), "[\"x\",1700000000000000,[[\"n\",\"t\",\"a\"]]],[\"c\",{\"seq\":0,\"task\":\"00000000-0000-7000-8000-000000000001\",\"adapter\":\"A\",\"retries\":0,\"timeout_ms\":60000,\"claimed\":1700000000000000}],[\"end\",{\"txns\":1,\"ops\":1,\"changes\":0,\"flows\":0,\"queued\":0,\"tasks\":0,\"reports\":0,\"claims\":1}]"), LG_E_BAD_ARG, "claim seq zero" },
			{ DOC(H("\"nodes\":1,\"edges\":0,\"end\":2"), "[\"x\",1700000000000000,[[\"n\",\"t\",\"a\"]]],[\"c\",{\"seq\":1,\"task\":\"nope\",\"adapter\":\"A\",\"retries\":0,\"timeout_ms\":60000,\"claimed\":1700000000000000}],[\"end\",{\"txns\":1,\"ops\":1,\"changes\":0,\"flows\":0,\"queued\":0,\"tasks\":0,\"reports\":0,\"claims\":1}]"), LG_E_BAD_ARG, "claim task not a uuid" },
			{ DOC(H("\"nodes\":1,\"edges\":0,\"end\":2"), "[\"x\",1700000000000000,[[\"n\",\"t\",\"a\"]]],[\"c\",{\"seq\":1,\"task\":\"00000000-0000-7000-8000-000000000001\",\"adapter\":\"\",\"retries\":0,\"timeout_ms\":60000,\"claimed\":1700000000000000}],[\"end\",{\"txns\":1,\"ops\":1,\"changes\":0,\"flows\":0,\"queued\":0,\"tasks\":0,\"reports\":0,\"claims\":1}]"), LG_E_BAD_ARG, "claim adapter empty" },
			{ DOC(H("\"nodes\":1,\"edges\":0,\"end\":2"), "[\"x\",1700000000000000,[[\"n\",\"t\",\"a\"]]],[\"c\",{\"seq\":1,\"task\":\"00000000-0000-7000-8000-000000000001\",\"adapter\":\"A\",\"retries\":0,\"timeout_ms\":60000,\"claimed\":1700000000000000,\"instance\":\"\"}],[\"end\",{\"txns\":1,\"ops\":1,\"changes\":0,\"flows\":0,\"queued\":0,\"tasks\":0,\"reports\":0,\"claims\":1}]"), LG_E_BAD_ARG, "claim instance empty" },
			{ DOC(H("\"nodes\":1,\"edges\":0,\"end\":2"), "[\"x\",1700000000000000,[[\"n\",\"t\",\"a\"]]],[\"c\",{\"seq\":1,\"task\":\"00000000-0000-7000-8000-000000000001\",\"adapter\":\"A\",\"retries\":0,\"timeout_ms\":60000,\"claimed\":1700000000000000,\"instance\":\"a\\nb\"}],[\"end\",{\"txns\":1,\"ops\":1,\"changes\":0,\"flows\":0,\"queued\":0,\"tasks\":0,\"reports\":0,\"claims\":1}]"), LG_E_BAD_ARG, "claim instance control character" },
			{ DOC(H("\"nodes\":1,\"edges\":0,\"end\":2"), "[\"x\",1700000000000000,[[\"n\",\"t\",\"a\"]]],[\"c\",{\"seq\":1,\"task\":\"00000000-0000-7000-8000-000000000001\",\"adapter\":\"A\",\"retries\":0,\"timeout_ms\":60000,\"claimed\":1700000000000000,\"instance\":7}],[\"end\",{\"txns\":1,\"ops\":1,\"changes\":0,\"flows\":0,\"queued\":0,\"tasks\":0,\"reports\":0,\"claims\":1}]"), LG_E_BAD_ARG, "claim instance not a string" },
			{ DOC(H("\"nodes\":1,\"edges\":0,\"end\":2"), "[\"x\",1700000000000000,[[\"n\",\"t\",\"a\"]]],[\"c\",{\"seq\":1,\"task\":\"00000000-0000-7000-8000-000000000001\",\"adapter\":\"A\",\"retries\":0,\"timeout_ms\":60000,\"claimed\":1700000000000000,\"extra\":1}],[\"end\",{\"txns\":1,\"ops\":1,\"changes\":0,\"flows\":0,\"queued\":0,\"tasks\":0,\"reports\":0,\"claims\":1}]"), LG_E_BAD_ARG, "claim unknown member" },
			{ DOC(H("\"nodes\":1,\"edges\":0,\"end\":2"), "[\"x\",1700000000000000,[[\"n\",\"t\",\"a\"]]],[\"c\",{\"seq\":1,\"task\":\"00000000-0000-7000-8000-000000000001\",\"adapter\":\"A\",\"retries\":0,\"timeout_ms\":60000,\"claimed\":1700000000000000}],[\"end\",{\"txns\":1,\"ops\":1,\"changes\":0,\"flows\":0,\"queued\":0,\"tasks\":0,\"reports\":0,\"claims\":2}]"), LG_E_BAD_ARG, "claim count mismatch" },
			{ DOC(H("\"nodes\":1,\"edges\":0,\"end\":2"), "[\"x\",1700000000000000,[[\"n\",\"t\",\"a\"]]],[\"c\",{\"seq\":1,\"task\":\"00000000-0000-7000-8000-000000000001\",\"adapter\":\"A\",\"retries\":0,\"timeout_ms\":60000}],[\"end\",{\"txns\":1,\"ops\":1,\"changes\":0,\"flows\":0,\"queued\":0,\"tasks\":0,\"reports\":0,\"claims\":1}]"), LG_E_BAD_ARG, "claim member missing" },
			/* a report that names a claim: the claim comes first in the document and describes the same attempt */
			{ DOC(H("\"nodes\":1,\"edges\":0,\"end\":2"), "[\"x\",1700000000000000,[[\"n\",\"t\",\"a\"]]],[\"r\",{\"seq\":1,\"task\":\"00000000-0000-7000-8000-000000000001\",\"adapter\":\"A\",\"from\":\"active\",\"state\":\"done\",\"retries\":0,\"pos_before\":1,\"pos_after\":1,\"stamp\":1700000000000005,\"claimed\":1700000000000000,\"claim\":1}],[\"end\",{\"txns\":1,\"ops\":1,\"changes\":0,\"flows\":0,\"queued\":0,\"tasks\":0,\"reports\":1,\"claims\":0}]"), LG_E_BAD_ARG, "report names a claim not restored" },
			{ DOC(H("\"nodes\":1,\"edges\":0,\"end\":2"), "[\"x\",1700000000000000,[[\"n\",\"t\",\"a\"]]],[\"c\",{\"seq\":1,\"task\":\"00000000-0000-7000-8000-000000000001\",\"adapter\":\"A\",\"retries\":0,\"timeout_ms\":60000,\"claimed\":1700000000000000}],[\"r\",{\"seq\":1,\"task\":\"00000000-0000-7000-8000-000000000001\",\"adapter\":\"A\",\"from\":\"active\",\"state\":\"done\",\"retries\":0,\"pos_before\":1,\"pos_after\":1,\"stamp\":1700000000000005,\"claimed\":1700000000000001,\"claim\":1}],[\"end\",{\"txns\":1,\"ops\":1,\"changes\":0,\"flows\":0,\"queued\":0,\"tasks\":0,\"reports\":1,\"claims\":1}]"), LG_E_BAD_ARG, "report names a claim of another attempt" },
			{ DOC(H("\"nodes\":1,\"edges\":0,\"end\":2"), "[\"x\",1700000000000000,[[\"n\",\"t\",\"a\"]]],[\"c\",{\"seq\":1,\"task\":\"00000000-0000-7000-8000-000000000001\",\"adapter\":\"A\",\"retries\":0,\"timeout_ms\":60000,\"claimed\":1700000000000000}],[\"r\",{\"seq\":1,\"task\":\"00000000-0000-7000-8000-000000000001\",\"adapter\":\"A\",\"from\":\"active\",\"state\":\"done\",\"retries\":0,\"pos_before\":1,\"pos_after\":1,\"stamp\":1700000000000005,\"claimed\":1700000000000000,\"claim\":2}],[\"end\",{\"txns\":1,\"ops\":1,\"changes\":0,\"flows\":0,\"queued\":0,\"tasks\":0,\"reports\":1,\"claims\":1}]"), LG_E_BAD_ARG, "report names a claim past the last" },
			{ DOC(H("\"nodes\":1,\"edges\":0,\"end\":2"), "[\"x\",1700000000000000,[[\"n\",\"t\",\"a\"]]],[\"r\",{\"seq\":1,\"task\":\"00000000-0000-7000-8000-000000000001\",\"adapter\":\"A\",\"from\":\"active\",\"state\":\"done\",\"retries\":0,\"pos_before\":1,\"pos_after\":1,\"stamp\":1700000000000005,\"claimed\":1700000000000000,\"claim\":0}],[\"c\",{\"seq\":1,\"task\":\"00000000-0000-7000-8000-000000000001\",\"adapter\":\"A\",\"retries\":0,\"timeout_ms\":60000,\"claimed\":1700000000000000}],[\"end\",{\"txns\":1,\"ops\":1,\"changes\":0,\"flows\":0,\"queued\":0,\"tasks\":0,\"reports\":1,\"claims\":1}]"), LG_E_BAD_ARG, "claim after a report" },
			{ "{\"format\":\"lg-dump\",\"version\":4}", LG_E_BAD_ARG, "not an array" },
			{ "[{\"format\":\"lg-dump\",\"version\":" LG_DUMP_VERSION_STR ",\"job\":\"x\",\"created\":5,\"modified\":9,\"flags\":0,\"nodes\":0,\"edges\":0,\"end\":1,\"boundary\":0},[\"end\",{\"txns\":0,\"ops\":0,\"changes\":0,\"flows\":0,\"queued\":0,\"tasks\":0,\"reports\":0,\"claims\":0}]]", LG_E_BAD_ARG, "keys missing" },
			{ "[{\"format\":\"lg-dump\",\"version\":" LG_DUMP_VERSION_STR ",\"job\":\"x\",\"created\":5,\"modified\":9,\"flags\":0,\"keys\":[],\"nodes\":0,\"edges\":0,\"end\":1,\"boundary\":0},[\"end\",{\"txns\":0,\"ops\":0,\"changes\":0,\"flows\":0,\"queued\":0,\"tasks\":0,\"reports\":0,\"claims\":0}]]", LG_E_BAD_ARG, "keys not an object" },
			{ "[{\"format\":\"lg-dump\",\"version\":" LG_DUMP_VERSION_STR ",\"job\":\"x\",\"created\":5,\"modified\":9,\"flags\":0,\"keys\":{\"nodes\":[{\"name\":\"a\"}]},\"nodes\":0,\"edges\":0,\"end\":1,\"boundary\":0},[\"end\",{\"txns\":0,\"ops\":0,\"changes\":0,\"flows\":0,\"queued\":0,\"tasks\":0,\"reports\":0,\"claims\":0}]]", LG_E_BAD_ARG, "keys malformed" },
			{ "[{\"format\":\"other\",\"version\":" LG_DUMP_VERSION_STR ",\"job\":\"x\",\"created\":5,\"modified\":9,\"flags\":0,\"keys\":{},\"nodes\":0,\"edges\":0,\"end\":1,\"boundary\":0},[\"end\",{\"txns\":0,\"ops\":0,\"changes\":0,\"flows\":0,\"queued\":0,\"tasks\":0,\"reports\":0,\"claims\":0}]]", LG_E_BAD_ARG, "wrong format" },
			{ "[{\"format\":\"lg-dump\",\"version\":9999,\"job\":\"x\",\"created\":5,\"modified\":9,\"flags\":0,\"keys\":{},\"nodes\":0,\"edges\":0,\"end\":1,\"boundary\":0},[\"end\",{\"txns\":0,\"ops\":0,\"changes\":0,\"flows\":0,\"queued\":0,\"tasks\":0,\"reports\":0,\"claims\":0}]]", LG_E_VERSION, "future version" },
			{ "[{\"format\":\"lg-dump\",\"version\":4294967296,\"job\":\"x\",\"created\":5,\"modified\":9,\"flags\":0,\"keys\":{},\"nodes\":0,\"edges\":0,\"end\":1,\"boundary\":0},[\"end\",{\"txns\":0,\"ops\":0,\"changes\":0,\"flows\":0,\"queued\":0,\"tasks\":0,\"reports\":0,\"claims\":0}]]", LG_E_VERSION, "a version past 32 bits" },
			{ "[{\"format\":\"lg-dump\",\"version\":-1,\"job\":\"x\",\"created\":5,\"modified\":9,\"flags\":0,\"keys\":{},\"nodes\":0,\"edges\":0,\"end\":1,\"boundary\":0},[\"end\",{\"txns\":0,\"ops\":0,\"changes\":0,\"flows\":0,\"queued\":0,\"tasks\":0,\"reports\":0,\"claims\":0}]]", LG_E_VERSION, "a negative version" },
			{ "[{\"format\":\"lg-dump\",\"version\":" LG_DUMP_VERSION_STR ".5,\"job\":\"x\",\"created\":5,\"modified\":9,\"flags\":0,\"keys\":{},\"nodes\":0,\"edges\":0,\"end\":1,\"boundary\":0},[\"end\",{\"txns\":0,\"ops\":0,\"changes\":0,\"flows\":0,\"queued\":0,\"tasks\":0,\"reports\":0,\"claims\":0}]]", LG_E_VERSION, "a fractional version" },
			{ "[{\"format\":\"lg-dump\",\"version\":\"" LG_DUMP_VERSION_STR "\",\"job\":\"x\",\"created\":5,\"modified\":9,\"flags\":0,\"keys\":{},\"nodes\":0,\"edges\":0,\"end\":1,\"boundary\":0},[\"end\",{\"txns\":0,\"ops\":0,\"changes\":0,\"flows\":0,\"queued\":0,\"tasks\":0,\"reports\":0,\"claims\":0}]]", LG_E_BAD_ARG, "version as a string" },
			{ "[{\"format\":\"lg-dump\",\"version\":0,\"job\":\"x\",\"created\":5,\"modified\":9,\"flags\":0,\"keys\":{},\"nodes\":0,\"edges\":0,\"end\":1,\"boundary\":0},[\"end\",{\"txns\":0,\"ops\":0,\"changes\":0,\"flows\":0,\"queued\":0,\"tasks\":0,\"reports\":0,\"claims\":0}]]", LG_E_VERSION, "old version" },
			{ "[{\"format\":\"lg-export\",\"version\":1,\"job\":\"x\",\"created\":5,\"modified\":9,\"flags\":0,\"keys\":{},\"nodes\":0,\"edges\":0,\"end\":1,\"boundary\":0},[\"end\",{\"txns\":0,\"ops\":0,\"changes\":0,\"flows\":0,\"queued\":0,\"tasks\":0,\"reports\":0,\"claims\":0}]]", LG_E_VERSION, "export document at version 1" },
			{ "[{\"format\":\"lg-export\",\"version\":" LG_DUMP_VERSION_STR ",\"job\":\"x\",\"created\":5,\"modified\":9,\"flags\":0,\"keys\":{},\"nodes\":0,\"edges\":0,\"end\":1,\"boundary\":0},[\"end\",{\"txns\":0,\"ops\":0,\"changes\":0,\"flows\":0,\"queued\":0,\"tasks\":0,\"reports\":0,\"claims\":0}]]", LG_E_VERSION, "export document at the dump version" },
			{ "[{\"format\":\"lg-dump\",\"version\":" LG_DUMP_VERSION_STR ",\"job\":\"x\",\"created\":9,\"modified\":5,\"flags\":0,\"keys\":{},\"nodes\":0,\"edges\":0,\"end\":1,\"boundary\":0},[\"end\",{\"txns\":0,\"ops\":0,\"changes\":0,\"flows\":0,\"queued\":0,\"tasks\":0,\"reports\":0,\"claims\":0}]]", LG_E_BAD_ARG, "modified before created" },
		};
		for(size_t i = 0; i < sizeof bad / sizeof *bad; i++){
			buf_t d2 = t_jdoc(bad[i].json);
			lg_err_t st = restore_as(ID_D, d2.p, d2.n, 0);
			if(st != bad[i].want){
				const char *m;
				lg_last_error(lg, &m);
				fprintf(stderr, "%s: got %d want %d (%s)\n", bad[i].why, st, bad[i].want, m);
				exit(1);
			}
			lg_mem_free(d2.p);
		}
		/* the integrity checks name what failed: a boundary that is not a txn of the document, a flow pos that is not one either */
		struct { const char *json; const char *why; const char *msg; } named[] = {
			{ "[{\"format\":\"lg-dump\",\"version\":" LG_DUMP_VERSION_STR ",\"job\":\"x\",\"created\":5,\"modified\":9,\"flags\":0,\"keys\":{},\"nodes\":1,\"edges\":0,\"end\":3,\"boundary\":3},[\"x\",1700000000000000,[[\"n\",\"t\",\"a\"],[\"p\",1,\"k\",1]]],[\"end\",{\"txns\":1,\"ops\":2,\"changes\":0,\"flows\":0,\"queued\":0,\"tasks\":0,\"reports\":0,\"claims\":0}]]", "boundary past the last transaction", "is not a transaction of the document" },
			{ "[{\"format\":\"lg-dump\",\"version\":" LG_DUMP_VERSION_STR ",\"job\":\"x\",\"created\":5,\"modified\":9,\"flags\":0,\"keys\":{},\"nodes\":1,\"edges\":0,\"end\":3,\"boundary\":1},[\"x\",1700000000000000,[[\"n\",\"t\",\"a\"],[\"p\",1,\"k\",1]]],[\"end\",{\"txns\":1,\"ops\":2,\"changes\":0,\"flows\":0,\"queued\":0,\"tasks\":0,\"reports\":0,\"claims\":0}]]", "boundary before the first transaction ends", "is not a transaction of the document" },
			{ DOC(H("\"nodes\":1,\"edges\":0,\"end\":2"), "[\"x\",1700000000000000,[[\"n\",\"t\",\"a\"]]],[\"f\",\"A\",{\"query\":\"n()\",\"pos\":3}],[\"end\",{\"txns\":1,\"ops\":1,\"changes\":0,\"flows\":1,\"queued\":0,\"tasks\":0,\"reports\":0,\"claims\":0}]"), "flow pos past the end", "bad flow element 1" },
			{ DOC(H("\"nodes\":1,\"edges\":0,\"end\":2"), "[\"x\",1700000000000000,[[\"n\",\"t\",\"a\"]]],[\"f\",\"A\",{\"query\":\"n()\",\"pos\":0}],[\"end\",{\"txns\":1,\"ops\":1,\"changes\":0,\"flows\":1,\"queued\":0,\"tasks\":0,\"reports\":0,\"claims\":0}]"), "flow pos 0", "bad flow element 1" },
			{ DOC(H("\"nodes\":1,\"edges\":0,\"end\":2"), "[\"x\",1700000000000000,[[\"n\",\"t\",\"a\"]]],[\"f\",\"A\",{\"query\":\"n()\",\"pos\":1,\"end\":2}],[\"end\",{\"txns\":1,\"ops\":1,\"changes\":0,\"flows\":1,\"queued\":0,\"tasks\":0,\"reports\":0,\"claims\":0}]"), "flow with an end member", "bad flow element 1" },
		};
		for(size_t i = 0; i < sizeof named / sizeof *named; i++){
			buf_t d2 = t_jdoc(named[i].json);
			const char *m = "";
			lg_err_t st = restore_as(ID_D, d2.p, d2.n, 0);
			lg_last_error(lg, &m);
			if(st != LG_E_BAD_ARG || !strstr(m, named[i].msg)){
				fprintf(stderr, "%s: got %d (%s)\n", named[i].why, st, m);
				exit(1);
			}
			lg_mem_free(d2.p);
		}
		/* the boundary and a flow's pos reach the next txn id, which is where a reader who has seen everything stands; the dump says the same back */
		for(int bnd = 2; bnd <= 3; bnd++){
			char doc[1024];
			snprintf(doc, sizeof doc,
			         "[{\"format\":\"lg-dump\",\"version\":" LG_DUMP_VERSION_STR ",\"job\":\"x\",\"created\":5,\"modified\":9,\"flags\":0,\"keys\":{},\"nodes\":2,\"edges\":0,\"end\":3,\"boundary\":%d},"
			         "[\"x\",1700000000000000,[[\"n\",\"t\",\"a\"]]],[\"x\",1700000001000000,[[\"n\",\"t\",\"b\"]]],"
			         "[\"f\",\"A\",{\"query\":\"n()\",\"pos\":3,\"start\":1,\"limit\":1,\"enabled\":true,\"autotask\":true,\"current\":true}],"
			         "[\"end\",{\"txns\":2,\"ops\":2,\"changes\":0,\"flows\":1,\"queued\":0,\"tasks\":0,\"reports\":0,\"claims\":0}]]", bnd);
			buf_t d4 = t_jdoc(doc);
			CHECK(LG_OK == restore_as(ID_D, d4.p, d4.n, 0));
			lg_mem_free(d4.p);
			buf_t xe;
			dump_to(ID_D, &xe, 4096);
			char *je, want[32];
			json_of(xe, &je);
			snprintf(want, sizeof want, "\"boundary\":%d}", bnd);
			CHECK(strstr(je, want) && strstr(je, "\"pos\":3"));
			lg_mem_free(je);
			free(xe.p);
			CHECK(LG_OK == t_run(lg, LG_OP_JOB_DELETE, &(lg_args_t){ .id = ID_D }, NULL, 0, NULL, 64, NULL));
		}
		/* a report row stands alone (its task may be gone) and its range may reach the next txn id; the dump says the same back */
		{
			buf_t d5 = t_jdoc(DOC(H("\"nodes\":1,\"edges\":0,\"end\":2"), "[\"x\",1700000000000000,[[\"n\",\"t\",\"a\"]]],[\"r\",{\"seq\":1,\"task\":\"00000000-0000-7000-8000-000000000001\",\"adapter\":\"A\",\"from\":\"active\",\"state\":\"done\",\"retries\":2,\"pos_before\":1,\"pos_after\":2,\"stamp\":1700000000000000,\"claimed\":1699999999000000,\"details\":\"disk full\"}],[\"end\",{\"txns\":1,\"ops\":1,\"changes\":0,\"flows\":0,\"queued\":0,\"tasks\":0,\"reports\":1,\"claims\":0}]"));
			CHECK(LG_OK == restore_as(ID_D, d5.p, d5.n, 0));
			lg_mem_free(d5.p);
			buf_t xr;
			dump_to(ID_D, &xr, 4096);
			char *jr;
			json_of(xr, &jr);
			CHECK(strstr(jr, "[\"r\",{\"seq\":1,") && strstr(jr, "\"retries\":2") && strstr(jr, "\"claimed\":1699999999000000") && strstr(jr, "\"details\":\"disk full\"") && strstr(jr, "\"reports\":1"));
			lg_mem_free(jr);
			free(xr.p);
			CHECK(LG_OK == t_run(lg, LG_OP_JOB_DELETE, &(lg_args_t){ .id = ID_D }, NULL, 0, NULL, 64, NULL));
		}
		/* a claim row stands alone (its task may be gone); the instance and the adapter names come back, and rows without an instance stay without */
		{
			buf_t d6 = t_jdoc(DOC(H("\"nodes\":1,\"edges\":0,\"end\":2"), "[\"x\",1700000000000000,[[\"n\",\"t\",\"a\"]]],[\"c\",{\"seq\":1,\"task\":\"00000000-0000-7000-8000-000000000001\",\"adapter\":\"A\",\"instance\":\"host-1:4242\",\"retries\":1,\"timeout_ms\":30500,\"claimed\":1700000000000000}],[\"c\",{\"seq\":2,\"task\":\"00000000-0000-7000-8000-000000000002\",\"adapter\":\"B\",\"retries\":0,\"timeout_ms\":0,\"claimed\":1700000001000000}],[\"end\",{\"txns\":1,\"ops\":1,\"changes\":0,\"flows\":0,\"queued\":0,\"tasks\":0,\"reports\":0,\"claims\":2}]"));
			CHECK(LG_OK == restore_as(ID_D, d6.p, d6.n, 0));
			lg_mem_free(d6.p);
			buf_t xc;
			dump_to(ID_D, &xc, 4096);
			char *jc;
			json_of(xc, &jc);
			CHECK(strstr(jc, "[\"c\",{\"seq\":1,\"task\":\"00000000-0000-7000-8000-000000000001\",\"adapter\":\"A\",\"instance\":\"host-1:4242\",\"retries\":1,\"timeout_ms\":30500,\"claimed\":1700000000000000}]"));
			CHECK(strstr(jc, "[\"c\",{\"seq\":2,\"task\":\"00000000-0000-7000-8000-000000000002\",\"adapter\":\"B\",\"retries\":0,\"timeout_ms\":0,\"claimed\":1700000001000000}]"));
			CHECK(strstr(jc, "\"claims\":2"));
			lg_mem_free(jc);
			free(xc.p);
			CHECK(LG_OK == t_run(lg, LG_OP_JOB_DELETE, &(lg_args_t){ .id = ID_D }, NULL, 0, NULL, 64, NULL));
		}
		/* an empty job round-trips too, as do the other job flag settings */
		buf_t d3 = t_jdoc("[{\"format\":\"lg-dump\",\"version\":" LG_DUMP_VERSION_STR ",\"job\":\"x\",\"created\":5,\"modified\":5,\"flags\":1,\"keys\":{},\"nodes\":0,\"edges\":0,\"end\":1,\"boundary\":0},[\"end\",{\"txns\":0,\"ops\":0,\"changes\":0,\"flows\":0,\"queued\":0,\"tasks\":0,\"reports\":0,\"claims\":0}]]");
		CHECK(LG_OK == restore_as(ID_D, d3.p, d3.n, 0));
		buf_t xd;
		dump_to(ID_D, &xd, 100);
		{ char *j; json_of(xd, &j); CHECK(strstr(j, "\"flags\":1") && strstr(j, "\"created\":5")); lg_mem_free(j); }
		free(xd.p);
		lg_mem_free(d3.p);
		CHECK(LG_OK == t_run(lg, LG_OP_JOB_DELETE, &(lg_args_t){ .id = ID_D }, NULL, 0, NULL, 64, NULL));
		CHECK(t_count_files(dir) == files);
	}

	/* a value nested far deeper than the text parser reads (64 levels) is refused by restore, leaving nothing behind: the
	 * document is encoded with a placeholder, which is then replaced by the nested bytes, as only an embedder could supply it */
	{
		const int files = t_count_files(dir);
		buf_t d = t_jdoc(DOC(H("\"nodes\":0,\"edges\":0,\"end\":2"), "[\"x\",1700000000000000,[[\"p\",0,\"g\",\"@@\"]]],[\"end\",{\"txns\":1,\"ops\":1,\"changes\":0,\"flows\":0,\"queued\":0,\"tasks\":0,\"reports\":0,\"claims\":0}]"));
		static const uint8_t mark[] = { JSB_STR, '@', '@' };
		uint8_t *at = memmem(d.p, d.n, mark, sizeof mark);
		CHECK(at);
		const size_t pre = (size_t)(at - d.p), post = d.n - pre - sizeof mark;
		for(size_t levels = 1; levels <= 300; levels += 299){ // 1: the same splice is a fine document; 300: refused
			buf_t deep = { malloc(d.n + levels * 4 + 8), 0 };
			memcpy(deep.p, d.p, pre);
			deep.n = pre;
			for(size_t i = 0; i < levels; i++){
				deep.p[deep.n++] = JSB_OBJ;
				deep.p[deep.n++] = JSB_KEY;
				deep.p[deep.n++] = 'a';
			}
			deep.p[deep.n++] = JSB_NUM;
			deep.p[deep.n++] = '1';
			for(size_t i = 0; i < levels; i++)
				deep.p[deep.n++] = JSB_OBJ_END;
			memcpy(deep.p + deep.n, at + sizeof mark, post);
			deep.n += post;
			if(levels == 1){
				CHECK(LG_OK == restore_as(ID_D, deep.p, deep.n, 0));
				CHECK(LG_OK == t_run(lg, LG_OP_JOB_DELETE, &(lg_args_t){ .id = ID_D }, NULL, 0, NULL, 64, NULL));
			}else{
				CHECK(LG_OK != restore_as(ID_D, deep.p, deep.n, 0));
			}
			CHECK(t_count_files(dir) == files);
			free(deep.p);
		}
		lg_mem_free(d.p);
	}

	free(xa.p);
	CHECK(0 == lg_mem_live(lg));
	lg_free(lg);
	t_rmtree(dir);
	printf("dump ok\n");
	return 0;
}
