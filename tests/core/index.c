/* global job index: answers must equal the scan path's under random sequences, and the index must rebuild itself. */
#include <errno.h>
#include <fcntl.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/file.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>

#include "db.h"
#include "vint.h"
#include "graph_sys.h"
#include "ingest.h"
#include "index.h"
#include "job.h"
#include "req.h"
#include "value.h"
#include "jobhelp.h"
#include "check.h"
#include "tmphelp.h"


static int64_t tick = 1000000000000LL;
static int64_t clk(void *ud){ (void)ud; return tick; }

typedef struct { lg_t *lg; char dir[64]; char out[16384]; } side_t;

static lg_err_t call(side_t *s, lg_op_t op, lg_args_t a, const char *json){
	uint8_t *b = NULL;
	size_t n = 0;
	if(json)
		CHECK(0 == lg_value_encode(NULL, json, strlen(json), &b, &n));
	lg_req_t *r = lg_req(s->lg, op, &a, b, n);
	lg_mem_free(b);
	CHECK(r);
	lg_err_t st = lg_req_status(r);
	static uint8_t bin[16384];
	size_t got = 0;
	ssize_t k;
	while((k = lg_req_read(r, bin + got, sizeof bin - got)) > 0)
		got += (size_t)k;
	s->out[0] = 0;
	if(got){
		char *j;
		size_t jn;
		CHECK(0 == lg_value_decode(NULL, bin, got, &j, &jn));
		CHECK(jn < sizeof s->out - 64);
		memcpy(s->out, j, jn);
		s->out[jn] = 0;
		lg_mem_free(j);
	}
	if(*lg_req_task(r)){
		strcat(s->out, "|");
		strcat(s->out, lg_req_job(r));
		strcat(s->out, "/");
		strcat(s->out, lg_req_task(r));
	}
	lg_req_free(r);
	return st;
}

static side_t A, B;
static unsigned claims, works, scoped_hits;

static void side_init(side_t *s, const char *tmpl, int blocked){
	snprintf(s->dir, sizeof s->dir, "%s", tmpl);
	t_tmpdir(s->dir);
	s->lg = lg_new();
	CHECK(!lg_set_dir(s->lg, s->dir));
	lg_set_clock(s->lg, clk, NULL);
	if(blocked){ /* the index path is a directory, so this side always scans */
		char p[128];
		snprintf(p, sizeof p, "%s/.index.db", s->dir);
		CHECK(0 == mkdir(p, 0700));
	}
}

static uint64_t rs = 88172645463325252ULL;
static unsigned rnd(unsigned n){
	rs ^= rs << 13; rs ^= rs >> 7; rs ^= rs << 17;
	return (unsigned)((rs >> 11) % n);
}

static const char *POOL[] = {
	"00000000-0000-4000-8000-000000000001", "00000000-0000-4000-8000-000000000002", "00000000-0000-4000-8000-000000000003",
	"00000000-0000-4000-8000-000000000004", "00000000-0000-4000-8000-000000000005", "00000000-0000-4000-8000-000000000006",
};
#define NPOOL 6

/* task ids are time-based with random bits, so the two sides never agree on them: compare with each one masked */
static void mask_tids(char *dst, const char *src){
	size_t n = strlen(src);
	for(size_t i = 0; i < n;){
		int is_tid = i + 36 <= n && src[i + 8] == '-' && src[i + 13] == '-' && src[i + 14] == '7' && src[i + 18] == '-' && src[i + 23] == '-';
		if(is_tid){
			*dst++ = 'T';
			i += 36;
		}else{
			*dst++ = src[i++];
		}
	}
	*dst = 0;
}

static int same(const char *a, const char *b){
	static char ma[sizeof A.out], mb[sizeof A.out];
	mask_tids(ma, a);
	mask_tids(mb, b);
	return !strcmp(ma, mb);
}

/* run on both sides; the status and answer must match */
static lg_err_t both(lg_op_t op, lg_args_t a, const char *json, const char *what){
	lg_err_t x = call(&A, op, a, json), y = call(&B, op, a, json);
	if(x != y || !same(A.out, B.out)){
		fprintf(stderr, "MISMATCH after %s: status %d vs %d\n indexed: %s\n scanned: %s\n", what, x, y, A.out, B.out);
		exit(1);
	}
	return x;
}

/* scoped listings: the indexed side preselects from the rows' access maps, the scanning side opens every job */
static void scoped_views(const char *what){
	static const void *const ROLES[] = { "r", "w" }; /* what is asked: nothing, "r", "w" */
	static const size_t RLENS[] = { 1, 1 };
	static const char *const USERS[] = { "alice", "bob", "carol" };
	for(size_t u = 0; u < 3; u++)
		for(size_t nr = 0; nr < 3; nr++){
			lg_creds_t c = { USERS[u], strlen(USERS[u]), ROLES + (nr ? nr - 1 : 0), RLENS, nr ? 1 : 0 };
			lg_args_t a = { .creds = &c };
			a.enabled = (int)((u + nr) % 3);
			both(LG_OP_JOB_LIST, a, NULL, what);
			if(strcmp(A.out, "[]"))
				scoped_hits++;
			a = (lg_args_t){ .creds = &c, .dry_run = 1, .when_mask = LG_WHEN_MODIFIED_BEFORE };
			a.when[3] = tick + 1000000;
			both(LG_OP_JOB_DELETE_BULK, a, NULL, what);
		}
}

static void views(const char *what){
	lg_args_t a = { 0 };
	for(int m = 0; m < 3; m++){
		a.enabled = m;
		both(LG_OP_JOB_LIST, a, NULL, what);
	}
	scoped_views(what);
	a = (lg_args_t){ 0 };
	both(LG_OP_WORK, a, NULL, what);
	if(strcmp(A.out, "{}"))
		works++;
	for(int i = 0; i < 3; i++){
		a = (lg_args_t){ 0 };
		a.dry_run = 1;
		int64_t lo = tick - (int64_t)rnd(40) * 1000000, hi = tick - (int64_t)rnd(40) * 1000000;
		a.when_mask = (unsigned)(1 + rnd(15));
		a.when[0] = lo; a.when[1] = hi + 5000000; a.when[2] = lo; a.when[3] = hi + 5000000;
		if(rnd(2))
			a.limit = 1 + rnd(3);
		both(LG_OP_JOB_DELETE_BULK, a, NULL, what);
	}
}

static const char *BODIES[] = {
	"{\"nodes\":[{\"type\":\"foo\",\"value\":\"%u\"}]}",
	"{\"config\":{\"enabled\":true},\"nodes\":[{\"type\":\"foo\",\"value\":\"%u\"}]}",
	"{\"config\":{\"enabled\":false}}",
	"{\"config\":{\"enabled\":true}}",
	"{\"nodes\":[{\"type\":\"bar\",\"value\":\"%u\"}]}",
	"{\"config\":{\"roles\":{\"alice\":[\"r\",\"w\"],\"bob\":[\"r\"]}}}",
	"{\"config\":{\"roles\":{\"alice\":[\"w\"],\"carol\":[\"w\"]}}}",
};

/* the two sides rotate claims differently within a priority level (the scanning side cannot remember), so every job
 * gets a priority of its own and the claim order is the same on both */
static void fix_pri(const char *id){
	char body[64];
	snprintf(body, sizeof body, "{\"config\":{\"priority\":%d}}", (id[35] - '0') * 20 + 10);
	lg_args_t a = { .id = id };
	both(LG_OP_JOB_POST, a, body, "priority");
}

static void random_run(unsigned steps){
	char body[512], what[96], tid[96] = "", tidb[96] = "";
	const char *tad = NULL; /* the adapter that claimed tid */
	for(unsigned i = 0; i < steps; i++){
		tick += (int64_t)(rnd(4) * 700000);
		lg_args_t a = { .id = POOL[rnd(NPOOL)] };
		unsigned op = rnd(12);
		const char *w = "";
		switch(op){
		case 0: case 1:
			{
				unsigned ad = rnd(4);
				snprintf(body, sizeof body, "{\"adapters\":{%s%s%s},\"nodes\":[{\"type\":\"foo\",\"value\":\"%u\"}]%s}",
				         ad & 1 ? "\"A\":{\"query\":\"n(type='foo')\"}" : "", ad == 3 ? "," : "",
				         ad & 2 ? "\"B\":{\"query\":\"n(type='bar')\"}" : "", rnd(100),
				         rnd(4) ? "" : ",\"config\":{\"enabled\":false}");
			}
			w = "create";
			both(LG_OP_JOB_CREATE, a, body, w);
			break;
		case 2: case 3: case 4:
			snprintf(body, sizeof body, BODIES[rnd(7)], rnd(100));
			w = "post";
			both(LG_OP_JOB_POST, a, body, w);
			break;
		case 5:
			w = "delete";
			both(LG_OP_JOB_DELETE, a, NULL, w);
			break;
		case 6:
			w = "settings";
			both(LG_OP_JOB_SETTINGS_POST, a, rnd(2) ? "{\"enabled\":false}" : "{\"enabled\":true,\"priority\":7}", w);
			break;
		case 7:
			a.new_id = POOL[rnd(NPOOL)];
			w = "clone";
			both(LG_OP_JOB_CLONE, a, "{}", w);
			break;
		case 8: case 9:
			a.adapter = rnd(2) ? "A" : "B";
			a.timeout_us = rnd(2) ? 1000000 : 0;
			w = "claim";
			tick += 2000; /* task ids carry the millisecond; two claims in one would only be ordered by chance */
			if(LG_OK == both(LG_OP_ADAPTER_CLAIM, a, NULL, w) && strchr(A.out, '|')){
				claims++;
				snprintf(tid, sizeof tid, "%s", strchr(A.out, '|') + 1);
				snprintf(tidb, sizeof tidb, "%s", strchr(B.out, '|') + 1);
				tad = a.adapter;
			}
			break;
		case 10: case 11:
			if(tid[0]){
				char job[64];
				snprintf(job, sizeof job, "%.36s", tid);
				a.id = job;
				w = "task";
				const char *st = rnd(3) ? "{\"state\":\"done\"}" : "{\"state\":\"retry\"}";
				a.task = tid + 37;
				a.adapter = tad;
				lg_err_t x = call(&A, LG_OP_TASK_POST, a, st);
				a.task = tidb + 37;
				lg_err_t y = call(&B, LG_OP_TASK_POST, a, st);
				if(x != y || !same(A.out, B.out)){
					fprintf(stderr, "MISMATCH after %s: status %d vs %d\n indexed: %s\n scanned: %s\n", w, x, y, A.out, B.out);
					exit(1);
				}
				tid[0] = 0;
			}
			break;
		}
		if(op < 8){
			fix_pri(op == 7 ? a.new_id : a.id);
		}
		snprintf(what, sizeof what, "step %u (%s)", i, w);
		if(op < 10 || tid[0] == 0)
			views(what);
	}
}

static void rm_rf(const char *dir){
	t_rmtree(dir);
}

static void fresh_indexed_lg(void){
	lg_free(A.lg);
	A.lg = lg_new();
	CHECK(!lg_set_dir(A.lg, A.dir));
	lg_set_clock(A.lg, clk, NULL);
}

/* every row's id, in order; *ids is freed with free() and is NULL when there are none */
static lg_err_t select_all(lg_index_t *ix, lg_index_id_t **ids, size_t *n){
	*ids = NULL;
	*n = 0;
	lg_index_rows_t *it;
	lg_err_t r = lg_index_rows_open(ix, &it);
	if(r)
		return r;
	const char *id;
	const lg_index_row_t *row;
	int more;
	while((more = lg_index_rows_next(it, &id, &row)) > 0){
		*ids = realloc(*ids, (*n + 1) * sizeof **ids);
		CHECK(*ids);
		snprintf((*ids)[(*n)++], sizeof **ids, "%s", id);
	}
	r = more < 0 ? lg_index_rows_error(it) : LG_OK;
	lg_index_rows_close(it);
	return r;
}

static int token_n, other_n;
static void count_hook(void *ud, lg_sync_event ev, const char *id){
	(void)ud;
	CHECK(ev == LG_SYNC_DIRTY);
	if(!strcmp(id, LG_SYNC_INDEX_ID)) token_n++; else other_n++;
}

/* the row's (adapter, query) pairs: a query matches only under its own adapter, "" is the open tasks of a job with no flow;
 * a pair counts once its ready time has come */
static void row_query_test(void){
	static const struct { int64_t ready; uint32_t active; const char *a, *q; } e[] = {
		{ 0, 0, "A", "n()" }, { 500, 3, "A", "e()" }, { INT64_MAX, 70000, "B", "" },
	};
	char ad[64];
	size_t n = 0;
	for(size_t i = 0; i < sizeof e / sizeof *e; i++){
		n += vint_put((uint8_t *)ad + n, (uint64_t)e[i].ready);
		n += vint_put((uint8_t *)ad + n, e[i].active);
		n += (size_t)snprintf(ad + n, sizeof ad - n, "%s", e[i].a) + 1;
		n += (size_t)snprintf(ad + n, sizeof ad - n, "%s", e[i].q) + 1;
	}
	lg_index_row_t row = { .adapters = ad, .alen = n };
	const char *a, *q;
	int64_t ready;
	uint32_t active;
	size_t off = 0, seen = 0;
	while(lg_index_row_next(&row, &off, &a, &q, &ready, &active)){
		CHECK(ready == e[seen].ready && active == e[seen].active && !strcmp(a, e[seen].a) && !strcmp(q, e[seen].q));
		seen++;
	}
	CHECK(seen == 3);
	CHECK(lg_index_row_has_query(&row, "A", "n()", 0) && !lg_index_row_has_query(&row, "A", "e()", 499));
	CHECK(lg_index_row_has_query(&row, "A", "e()", 500));
	CHECK(!lg_index_row_has_query(&row, "B", "n()", INT64_MAX) && !lg_index_row_has_query(&row, "A", "", INT64_MAX));
	CHECK(!lg_index_row_has_query(&row, "C", "n()", INT64_MAX) && lg_index_row_has_query(&row, "B", "", INT64_MAX));
	row.alen = 0;
	CHECK(!lg_index_row_has_query(&row, "A", "n()", INT64_MAX));
}

static lg_err_t body_init(lg_graph_txn_t t, void *ud){
	uint8_t *b;
	size_t n;
	CHECK(0 == lg_value_encode(NULL, ud, strlen(ud), &b, &n));
	lg_err_t r = lg_ingest(t, b, n, 1, NULL);
	lg_mem_free(b);
	return r;
}

/* an adapter's queue: the running jobs with work for it, highest priority first, ID order within a level; a disabled or
 * paused job, or one with no work for the adapter, is not in it; a dropped job leaves it */
/* the queue keys (adapter table, 'q' prefix) of the packed job id in the closed index file at p; with garbage set, the job's
 * row is first overwritten with it */
static size_t queue_keys_of(const char *p, const uint8_t *job, const char *garbage){
	struct db_t d;
	struct txn_t t;
	struct cursor_t c;
	dbi_t dbis[] = { { "jobs", 0, NULL }, { "adapter", 0, NULL }, { "info", 0, NULL } };
	CHECK(0 == db_init(NULL, &d, p, O_RDWR, 0660, 0, 3, dbis, 0, 0, 0));
	CHECK(0 == db_txn_init(&t, &d, NULL, 0));
	if(garbage){
		buffer_t k = { 16, (void *)job }, v = { strlen(garbage), (void *)garbage };
		CHECK(0 == db_put(&t, 0, &k, &v, 0));
	}
	CHECK(0 == txn_cursor_init(&c, &t, 1));
	size_t n = 0;
	buffer_t k = { 1, "q" }, v;
	for(db_cursor_op op = DB_SET_RANGE; 0 == cursor_get(&c, &k, &v, op) && k.size && ((uint8_t *)k.data)[0] == 'q'; op = DB_NEXT)
		n += k.size > 16 && !memcmp((uint8_t *)k.data + k.size - 16, job, 16);
	cursor_close(&c);
	CHECK(0 == txn_commit(&t));
	db_close(&d);
	return n;
}

static void queue_test(void){
	char dir[] = "/tmp/lg-ixq-XXXXXX";
	t_tmpdir(dir);
	lg_t *lg = lg_new();
	CHECK(!lg_set_dir(lg, dir));
	lg_set_clock(lg, clk, NULL);
	static const struct { const char *id, *config, *query; } J[] = {
		{ "00000000-0000-4000-8000-000000000001", "{\"priority\":5}", "n()" },
		{ "00000000-0000-4000-8000-000000000002", "{\"priority\":200}", "n()" },
		{ "00000000-0000-4000-8000-000000000003", "{\"priority\":5}", "n()" },
		{ "00000000-0000-4000-8000-000000000004", "{\"priority\":250,\"enabled\":false}", "n()" },
		{ "00000000-0000-4000-8000-000000000005", "{\"priority\":250,\"paused\":true}", "n()" },
		{ "00000000-0000-4000-8000-000000000006", "{\"priority\":250}", "n(type='none')" },
	};
	for(size_t i = 0; i < sizeof J / sizeof *J; i++){
		char body[512], id[LG_JOB_ID_MAX + 1];
		snprintf(body, sizeof body, "{\"config\":%s,\"adapters\":{\"A\":{\"query\":\"%s\"}},\"nodes\":[{\"type\":\"t\",\"value\":\"v\"}]}",
		         J[i].config, J[i].query);
		CHECK(0 == t_job_create(lg, J[i].id, NULL, body_init, body, id));
	}
	lg_index_t *ix = lg_index_open(lg, NULL);
	CHECK(ix);
	static const size_t want[2][4] = { { 1, 0, 2, SIZE_MAX }, { 1, 2, SIZE_MAX } }; /* before and after job 1 is dropped */
	for(int pass = 0; pass < 2; pass++){
		lg_index_queue_t *q;
		const char *id;
		const lg_index_row_t *row = NULL;
		int pri, more;
		int64_t ready;
		size_t k = 0;
		CHECK(0 == lg_index_queue_open(ix, "A", pass, &q));
		while((more = lg_index_queue_next(q, &id, &pri, &ready, &row)) > 0){
			const size_t w = want[pass][k];
			CHECK(w != SIZE_MAX && !strcmp(id, J[w].id) && ready == 0 && pri == (w == 1 ? 200 : 5));
			CHECK(!pass || (row && row->priority == pri));
			k++;
		}
		CHECK(more == 0 && want[pass][k] == SIZE_MAX && !lg_index_queue_error(q));
		lg_index_queue_close(q);
		CHECK(0 == lg_index_queue_open(ix, "B", 0, &q) && 0 == lg_index_queue_next(q, &id, &pri, &ready, &row));
		lg_index_queue_close(q);
		if(!pass)
			CHECK(0 == lg_index_drop(ix, J[0].id));
	}
	lg_index_close(ix);

	/* a row that cannot be decoded cannot say which queues hold its job: dropping it clears them all the same */
	char p[256];
	snprintf(p, sizeof p, "%s/.index.db", dir);
	uint8_t jk[16];
	CHECK(0 == lg_job_id_pack(J[2].id, jk));
	CHECK(queue_keys_of(p, jk, "x") == 1);
	ix = lg_index_open(lg, NULL);
	CHECK(ix && 0 == lg_index_drop(ix, J[2].id));
	lg_index_close(ix);
	CHECK(queue_keys_of(p, jk, NULL) == 0);
	lg_free(lg);
	rm_rf(dir);
}

static void api_test(void){
	char dir[] = "/tmp/lg-ixapi-XXXXXX";
	t_tmpdir(dir);
	lg_t *lg = lg_new();
	CHECK(!lg_set_dir(lg, dir));
	lg_set_clock(lg, clk, NULL);
	char id[LG_JOB_ID_MAX + 1];
	CHECK(0 == t_job_create(lg, NULL, NULL, NULL, NULL, id));

	lg_index_t *ix = lg_index_open(lg, NULL); /* built by a scan: the job is already in it */
	CHECK(ix);
	lg_index_id_t *ids;
	size_t n;
	CHECK(0 == select_all(ix, &ids, &n));
	CHECK(n == 1 && !strcmp(ids[0], id));
	free(ids);

	/* a job made behind the index's back is found by a forced refresh, not by a fresh one */
	char id2[LG_JOB_ID_MAX + 1];
	CHECK(0 == t_job_create(lg, NULL, NULL, NULL, NULL, id2));
	CHECK(0 == lg_index_refresh(ix, 3600LL * 1000000));
	CHECK(0 == select_all(ix, &ids, &n));
	CHECK(n == 1);
	free(ids);
	CHECK(0 == lg_index_refresh(ix, 0));
	CHECK(0 == select_all(ix, &ids, &n));
	CHECK(n == 2);
	free(ids);

	/* drop and note; a row for a job that is gone is dropped by note */
	lg_set_sync_hook(lg, count_hook, NULL);
	int t0 = token_n;
	CHECK(0 == lg_index_drop(ix, id));
	CHECK(token_n > t0 && other_n == 0); /* an index write asks for the index file to be flushed, via the all-zero token */
	lg_set_sync_hook(lg, NULL, NULL);
	CHECK(0 == select_all(ix, &ids, &n));
	CHECK(n == 1 && !strcmp(ids[0], id2));
	free(ids);
	CHECK(0 == lg_index_note(ix, id));
	CHECK(0 == lg_job_delete(lg, id2));
	CHECK(0 == lg_index_note(ix, id2));
	CHECK(0 == select_all(ix, &ids, &n));
	CHECK(n == 1 && !strcmp(ids[0], id));
	free(ids);
	CHECK(LG_E_BAD_ARG == lg_index_drop(ix, "nope"));
	lg_index_close(ix);

	/* unusable files are replaced */
	char path[128];
	snprintf(path, sizeof path, "%s/.index.db", dir);
	const char *junk[] = { "", "this is not an lmdb file", NULL };
	for(int k = 0; junk[k]; k++){
		FILE *f = fopen(path, "w");
		CHECK(f);
		fputs(junk[k], f);
		fclose(f);
		ix = lg_index_open(lg, NULL);
		CHECK(ix);
		CHECK(0 == select_all(ix, &ids, &n));
		CHECK(n == 1 && !strcmp(ids[0], id));
		free(ids);
		lg_index_close(ix);
	}
	/* a directory in the way: no index, so callers scan */
	CHECK(0 == unlink(path));
	CHECK(0 == mkdir(path, 0700));
	CHECK(NULL == lg_index_open(lg, NULL));
	CHECK(NULL == lg_index_get(lg, NULL));
	lg_free(lg);
	rm_rf(dir);
}

/* an empty $enabled makes the job's settings unreadable while the job still opens */
static lg_err_t corrupt_settings(lg_graph_txn_t txn, void *ud){
	(void)ud;
	lg_prop_t *p = lg_graph_sys_set(txn, LG_GRAPH_SYS_ENABLED, sizeof LG_GRAPH_SYS_ENABLED - 1, NULL, 0);
	lg_mem_free(p);
	return p ? LG_OK : lg_graph_txn_error(txn);
}

/* a job whose settings are unreadable is skipped like one that will not open: the index still builds, refreshes and is served */
static void damaged_job_test(void){
	char dir[] = "/tmp/lg-ixbad-XXXXXX";
	t_tmpdir(dir);
	lg_t *lg = lg_new();
	CHECK(!lg_set_dir(lg, dir));
	lg_set_clock(lg, clk, NULL);
	char good[LG_JOB_ID_MAX + 1], bad[LG_JOB_ID_MAX + 1], later[LG_JOB_ID_MAX + 1];
	CHECK(0 == t_job_create(lg, NULL, NULL, NULL, NULL, good));
	CHECK(0 == t_job_create(lg, NULL, NULL, corrupt_settings, NULL, bad));
	/* a file that is no job database at all, under a job's name */
	char junk[256];
	CHECK(0 == lg_job_path(lg, junk, sizeof junk, "00000000-0000-4000-8000-0000000000ab"));
	int jf = open(junk, O_WRONLY | O_CREAT | O_EXCL, 0600);
	const char junkdata[] = "not a job database, not a job database, not a job database!!";
	CHECK(jf >= 0 && (ssize_t)sizeof junkdata == write(jf, junkdata, sizeof junkdata));
	close(jf);
	lg_index_t *ix = lg_index_open(lg, NULL);
	CHECK(ix && lg_index_ready(ix));
	lg_index_id_t *ids;
	size_t n;
	CHECK(0 == select_all(ix, &ids, &n));
	CHECK(n == 1 && !strcmp(ids[0], good));
	free(ids);
	CHECK(0 == t_job_create(lg, NULL, NULL, NULL, NULL, later));
	CHECK(0 == lg_index_refresh(ix, 0));
	CHECK(0 == select_all(ix, &ids, &n));
	CHECK(n == 2);
	free(ids);
	lg_index_close(ix);
	CHECK(0 == lg_index_boot(lg, NULL));
	CHECK(NULL != lg_index_get(lg, NULL));
	lg_free(lg);
	rm_rf(dir);
}

/* a handle needs a directory, and one that fits */
static void bad_dir_test(void){
	lg_t *lg = lg_new();
	CHECK(NULL == lg_index_open(lg, NULL));
	CHECK(NULL == lg_index_get(lg, NULL));
	static char far[8192];
	memset(far, 'd', sizeof far - 1);
	far[0] = '/';
	CHECK(LG_OK == lg_set_dir(lg, far));
	CHECK(NULL == lg_index_open(lg, NULL));
	CHECK(NULL == lg_index_get(lg, NULL));
	lg_free(lg);
}

/* the boot pass: rows of vanished jobs are dropped even from a complete index, and only one process builds at a time */
static void boot_test(void){
	char dir[] = "/tmp/lg-ixboot-XXXXXX";
	t_tmpdir(dir);
	lg_t *lg = lg_new();
	CHECK(!lg_set_dir(lg, dir));
	lg_set_clock(lg, clk, NULL);
	char id[3][LG_JOB_ID_MAX + 1];
	for(int i = 0; i < 3; i++)
		CHECK(0 == t_job_create(lg, NULL, NULL, NULL, NULL, id[i]));
	lg_index_t *ix = lg_index_open(lg, NULL);
	CHECK(ix && lg_index_ready(ix));
	lg_index_id_t *ids;
	size_t n;
	CHECK(0 == select_all(ix, &ids, &n) && n == 3);
	free(ids);
	lg_index_close(ix);

	/* a job file removed behind the index's back, then the boot pass over a complete index */
	CHECK(0 == lg_job_delete(lg, id[0]));
	CHECK(0 == lg_index_boot(lg, NULL));
	ix = lg_index_open(lg, NULL);
	CHECK(ix && lg_index_ready(ix));
	CHECK(0 == select_all(ix, &ids, &n) && n == 2);
	CHECK(strcmp(ids[0], id[0]) && strcmp(ids[1], id[0]));
	free(ids);
	lg_index_close(ix);

	/* more jobs than one batch */
	for(int i = 0; i < 150; i++){
		char extra[LG_JOB_ID_MAX + 1];
		CHECK(0 == t_job_create(lg, NULL, NULL, NULL, NULL, extra));
	}
	CHECK(0 == lg_index_boot(lg, NULL));
	ix = lg_index_open(lg, NULL);
	CHECK(0 == select_all(ix, &ids, &n) && n == 152);
	free(ids);
	lg_index_close(ix);

	/* a builder holds the lock: nobody else builds, the index is not ready and readers get NULL; writers still get it */
	char path[128];
	snprintf(path, sizeof path, "%s/.index.db", dir);
	CHECK(0 == unlink(path));
	snprintf(path, sizeof path, "%s/.index.lock", dir);
	int fd = open(path, O_RDWR | O_CREAT, 0600);
	CHECK(fd >= 0 && 0 == flock(fd, LOCK_EX | LOCK_NB));
	lg_t *lg2 = lg_new();
	CHECK(!lg_set_dir(lg2, dir));
	lg_set_clock(lg2, clk, NULL);
	ix = lg_index_open(lg2, NULL);
	CHECK(ix && !lg_index_ready(ix));
	lg_index_close(ix);
	CHECK(LG_E_BUSY == lg_index_boot(lg2, NULL));
	CHECK(NULL == lg_index_get(lg2, NULL));
	CHECK(NULL != lg_index_get_for_update(lg2, NULL));
	CHECK(NULL == lg_index_get(lg2, NULL));
	CHECK(0 == flock(fd, LOCK_UN));
	close(fd);

	/* the lock released, the next boot (a process of its own, as at startup) completes it and readers see it */
	pid_t pid = fork();
	CHECK(pid >= 0);
	if(!pid){
		lg_t *lg3 = lg_new();
		CHECK(lg3 && !lg_set_dir(lg3, dir));
		_exit(lg3 && 0 == lg_index_boot(lg3, NULL) ? 0 : 1);
	}
	int status;
	CHECK(pid == waitpid(pid, &status, 0) && WIFEXITED(status) && !WEXITSTATUS(status));
	ix = lg_index_get(lg2, NULL);
	CHECK(ix && lg_index_ready(ix));
	CHECK(0 == select_all(ix, &ids, &n) && n == 152);
	free(ids);
	lg_free(lg2);
	lg_free(lg);
	rm_rf(dir);
}

static void damage(const char *how){
	char p[128], lock[140];
	snprintf(p, sizeof p, "%s/.index.db", A.dir);
	snprintf(lock, sizeof lock, "%s-lock", p);
	if(!strcmp(how, "delete")){
		unlink(p);
	}else if(!strcmp(how, "delete-both")){
		unlink(p);
		unlink(lock);
	}else if(!strcmp(how, "truncate")){
		CHECK(0 == truncate(p, 0));
	}else if(!strcmp(how, "garbage")){
		FILE *f = fopen(p, "w");
		CHECK(f);
		for(int i = 0; i < 20000; i++)
			fputc((int)rnd(256), f);
		fclose(f);
	}else if(!strcmp(how, "other-layout")){
		/* a sound file in a layout from before: one "index" table, job ids as text, no meta row where this one keeps it */
		CHECK(0 == unlink(p));
		struct db_t d;
		struct txn_t t;
		dbi_t dbis[] = { { "index", 0, NULL } };
		CHECK(0 == db_init(NULL, &d, p, O_RDWR | O_CREAT, 0660, 0, 1, dbis, 0, 0, 0));
		CHECK(0 == db_txn_init(&t, &d, NULL, 0));
		buffer_t k = { 5, "!meta" }, v = { 6, "LGIX\6\1" }, jk = { LG_JOB_ID_MAX, (void *)POOL[1] }, jv = { 1, "x" };
		CHECK(0 == db_put(&t, 0, &k, &v, 0) && 0 == db_put(&t, 0, &jk, &jv, 0) && 0 == txn_commit(&t));
		db_close(&d);
	}else if(!strcmp(how, "zero-header")){
		int fd = open(p, O_WRONLY);
		CHECK(fd >= 0);
		char z[8192] = { 0 };
		CHECK(write(fd, z, sizeof z) == (ssize_t)sizeof z);
		close(fd);
	}
}

int main(void){
	row_query_test();
	queue_test();
	api_test();
	boot_test();
	damaged_job_test();
	bad_dir_test();

	side_init(&A, "/tmp/lg-ixA-XXXXXX", 0);
	side_init(&B, "/tmp/lg-ixB-XXXXXX", 1);
	char p[128];
	snprintf(p, sizeof p, "%s/.index.db", A.dir);

	for(int round = 0; round < 3; round++){
		random_run(150);
		struct stat st;
		CHECK(0 == stat(p, &st)); /* the indexed side really did build an index */
		views("round end");
	}

	/* the index file vanishes under a live handle */
	damage("delete");
	views("deleted under a live handle");
	random_run(30);

	/* damaged while nothing has it open: each repair is transparent */
	const char *hows[] = { "delete", "delete-both", "truncate", "garbage", "other-layout", "zero-header" };
	for(unsigned h = 0; h < sizeof hows / sizeof *hows; h++){
		fresh_indexed_lg();
		damage(hows[h]);
		views(hows[h]);
		random_run(20);
	}

	/* jobs made and removed around the request layer: found by the refresh, healed on contact */
	{
		char id[LG_JOB_ID_MAX + 1];
		fresh_indexed_lg();
		views("before out-of-band");
		lg_args_t a = { 0 };
		a.id = POOL[0];
		both(LG_OP_JOB_DELETE, a, NULL, "cleanup");
		for(int i = 0; i < 2; i++){
			side_t *s = i ? &B : &A;
			CHECK(0 == t_job_create(s->lg, "00000000-0000-4000-8000-0000000000ff", NULL, NULL, NULL, id));
		}
		tick += 10000000; /* past the refresh interval */
		views("out-of-band create");
		a.adapter = "A";
		for(int i = 0; i < 2; i++){
			side_t *s = i ? &B : &A;
			CHECK(0 == lg_job_delete(s->lg, "00000000-0000-4000-8000-0000000000ff"));
		}
		both(LG_OP_ADAPTER_CLAIM, a, NULL, "claim after out-of-band delete");
		views("out-of-band delete (stale row)");
		tick += 10000000;
		views("out-of-band delete (refreshed)");
	}

	random_run(100);

	lg_free(A.lg);
	lg_free(B.lg);
	rm_rf(A.dir);
	rm_rf(B.dir);
	CHECK(claims > 20 && works > 50); /* the random runs really exercised tasks */
	CHECK(scoped_hits > 20);
	printf("index: ok (%u claims, %u non-empty work answers, %u scoped lists with jobs)\n", claims, works, scoped_hits);
	return 0;
}
