/* usage: running totals follow every index write (checked against a direct sum), throughput rings roll over by lg_now, LG_OP_USAGE. */
#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <signal.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>

#include "index.h"
#include "req.h"
#include "usage.h"
#include "value.h"
#include "check.h"
#include "tmphelp.h"
#include "jsonhelp.h"


#define MIN INT64_C(60000000)
#define HOUR (60 * MIN)

static int64_t now_us = 1000 * HOUR; /* hour- and minute-aligned */
static int64_t clk(void *ud){ (void)ud; return now_us; }

static lg_t *lg;
static char dir[64];
static char out[65536], tag[128];
static unsigned serial;

static lg_err_t call(lg_op_t op, lg_args_t a, const char *json){
	uint8_t *b = NULL;
	size_t n = 0;
	if(json)
		CHECK(0 == lg_value_encode(NULL, json, strlen(json), &b, &n));
	lg_req_t *r = lg_req(lg, op, &a, b, n);
	lg_mem_free(b);
	CHECK(r);
	lg_err_t st = lg_req_status(r);
	static uint8_t bin[65536];
	size_t got = 0;
	ssize_t k;
	while((k = lg_req_read(r, bin + got, sizeof bin - got)) > 0)
		got += (size_t)k;
	out[0] = 0;
	if(got){
		char *j;
		size_t jn;
		CHECK(0 == lg_value_decode(NULL, bin, got, &j, &jn));
		CHECK(jn < sizeof out);
		memcpy(out, j, jn);
		out[jn] = 0;
		lg_mem_free(j);
	}
	snprintf(tag, sizeof tag, "%s%s%s", *lg_req_task(r) ? lg_req_job(r) : "", *lg_req_task(r) ? "/" : "", lg_req_task(r));
	lg_req_free(r);
	return st;
}

typedef char id_t_[LG_JOB_ID_MAX + 1];

static void make(id_t_ id, const char *adapter){
	char body[256];
	snprintf(body, sizeof body, "{\"config\":{\"enabled\":true},\"adapters\":{\"%s\":{\"query\":\"n(type='foo')\",\"limit\":1}},\"nodes\":[{\"type\":\"foo\",\"value\":\"%u\"}]}",
	         adapter, serial++);
	CHECK(LG_OK == call(LG_OP_JOB_CREATE, (lg_args_t){ 0 }, body));
	t_id_of(out, id);
}

static void grow(const char *id, int nodes){
	char body[8192];
	int n = snprintf(body, sizeof body, "{\"nodes\":[");
	for(int i = 0; i < nodes; i++)
		n += snprintf(body + n, sizeof body - (size_t)n, "%s{\"type\":\"bar\",\"value\":\"%u-%d\"}", i ? "," : "", serial++, i);
	snprintf(body + n, sizeof body - (size_t)n, "]}");
	CHECK(LG_OK == call(LG_OP_JOB_POST, (lg_args_t){ .id = id }, body));
}

static uint64_t num_after(const char *hay, const char *key){
	const char *p = strstr(hay, key);
	CHECK(p);
	return strtoull(p + strlen(key), NULL, 10);
}

// the running totals equal the sum of the rows and the sum of what every job reports about itself
static void check_totals(const char *what, uint64_t want_jobs){
	lg_index_t *ix = lg_index_get(lg, NULL);
	CHECK(ix);
	lg_index_totals_t t, s;
	CHECK(0 == lg_index_totals(ix, &t));
	CHECK(0 == lg_index_totals_scan(ix, &s));
	if(t.jobs != s.jobs || t.enabled != s.enabled || t.bytes != s.bytes)
		fprintf(stderr, "%s: running %llu/%llu/%llu, rows %llu/%llu/%llu\n", what, (unsigned long long)t.jobs, (unsigned long long)t.enabled,
		        (unsigned long long)t.bytes, (unsigned long long)s.jobs, (unsigned long long)s.enabled, (unsigned long long)s.bytes);
	CHECK(t.jobs == s.jobs && t.enabled == s.enabled && t.bytes == s.bytes);
	CHECK(t.jobs == want_jobs);
	CHECK(LG_OK == call(LG_OP_JOB_LIST, (lg_args_t){ 0 }, NULL));
	uint64_t bytes = 0, enabled = 0, jobs = 0;
	static char list[sizeof out];
	memcpy(list, out, sizeof out);
	for(const char *p = list; (p = strchr(p, '"')); ){
		id_t_ id;
		memcpy(id, p + 1, LG_JOB_ID_MAX);
		id[LG_JOB_ID_MAX] = 0;
		p += LG_JOB_ID_MAX + 3;
		CHECK(LG_OK == call(LG_OP_JOB_INFO, (lg_args_t){ .id = id }, NULL));
		bytes += num_after(out, "\"size\":");
		jobs++;
		CHECK(LG_OK == call(LG_OP_JOB_SETTINGS_GET, (lg_args_t){ .id = id }, NULL));
		enabled += !strstr(out, "\"enabled\":false");
	}
	CHECK(jobs == want_jobs);
	CHECK(enabled == t.enabled);
	CHECK(bytes == t.bytes);
}

static void totals_follow_the_rows(void){
	check_totals("empty", 0);
	id_t_ a, b, c;
	make(a, "A");
	make(b, "A");
	make(c, "B");
	check_totals("create", 3);
	grow(a, 200);
	check_totals("post", 3);
	CHECK(LG_OK == call(LG_OP_JOB_SETTINGS_POST, (lg_args_t){ .id = b }, "{\"enabled\":false}"));
	check_totals("disable", 3);
	{
		lg_index_totals_t t;
		CHECK(0 == lg_index_totals(lg_index_get(lg, NULL), &t));
		CHECK(t.enabled == 2);
	}
	CHECK(LG_OK == call(LG_OP_JOB_SETTINGS_POST, (lg_args_t){ .id = a }, "{\"priority\":7}"));
	check_totals("priority", 3);
	CHECK(LG_OK == call(LG_OP_JOB_CLONE, (lg_args_t){ .id = a }, "{}"));
	check_totals("clone", 4);

	/* dump, then restore under a new id */
	{
		lg_args_t ea = { .id = a };
		lg_req_t *r = lg_req(lg, LG_OP_JOB_DUMP, &ea, NULL, 0);
		CHECK(r && LG_OK == lg_req_status(r));
		uint8_t *doc = NULL;
		size_t n = 0, cap = 0;
		ssize_t k;
		for(;;){
			if(n == cap){
				cap = cap ? cap * 2 : 65536;
				CHECK(doc = realloc(doc, cap));
			}
			k = lg_req_read(r, doc + n, cap - n);
			CHECK(k >= 0);
			if(!k)
				break;
			n += (size_t)k;
		}
		lg_req_free(r);
		lg_args_t ia = { .id = "00000000-0000-4000-8000-000000000001" };
		r = lg_req(lg, LG_OP_JOB_RESTORE, &ia, doc, n);
		CHECK(r && LG_OK == lg_req_status(r));
		lg_req_free(r);
		free(doc);
	}
	check_totals("restore", 5);

	CHECK(LG_OK == call(LG_OP_JOB_DELETE, (lg_args_t){ .id = c }, NULL));
	check_totals("delete", 4);
	CHECK(LG_OK == call(LG_OP_JOB_DELETE, (lg_args_t){ .id = b }, NULL)); /* a disabled one */
	check_totals("delete disabled", 3);

	/* bulk delete: everything created before the (fake) future */
	{
		lg_args_t da = { .when_mask = LG_WHEN_CREATED_BEFORE, .when = { [1] = now_us + MIN } };
		CHECK(LG_OK == call(LG_OP_JOB_DELETE_BULK, da, NULL));
		check_totals("bulk delete", 0);
	}

	/* a rebuilt index recomputes the totals from scratch */
	make(a, "A");
	make(b, "A");
	grow(a, 50);
	lg_free(lg);
	lg = lg_new();
	CHECK(!lg_set_dir(lg, dir));
	lg_set_clock(lg, clk, NULL);
	{
		char p[96];
		snprintf(p, sizeof p, "%s/.index.db", dir);
		CHECK(0 == unlink(p));
	}
	check_totals("rebuild", 2);

	/* an external edit is not seen until the row is refreshed; sync makes the totals exact again */
	{
		lg_index_t *ix = lg_index_get(lg, NULL);
		CHECK(ix && 0 == lg_index_sync(ix));
		lg_index_totals_t t, s;
		CHECK(0 == lg_index_totals(ix, &t) && 0 == lg_index_totals_scan(ix, &s));
		CHECK(t.jobs == s.jobs && t.bytes == s.bytes);
	}
	CHECK(LG_OK == call(LG_OP_JOB_DELETE, (lg_args_t){ .id = a }, NULL));
	CHECK(LG_OK == call(LG_OP_JOB_DELETE, (lg_args_t){ .id = b }, NULL));
	check_totals("drained", 0);
}

// claims and finishes one task for the adapter; 0 when none
static int work(const char *adapter){
	CHECK(LG_OK == call(LG_OP_ADAPTER_CLAIM, (lg_args_t){ .adapter = adapter, .timeout_us = 1000000 }, NULL));
	if(!tag[0])
		return 0;
	id_t_ job;
	memcpy(job, tag, LG_JOB_ID_MAX);
	job[LG_JOB_ID_MAX] = 0;
	CHECK(LG_OK == call(LG_OP_TASK_POST, (lg_args_t){ .id = job, .adapter = adapter, .task = tag + LG_JOB_ID_MAX + 1 }, "{\"state\":\"done\"}"));
	return 1;
}

static void refill(const char *id){
	char body[128];
	snprintf(body, sizeof body, "{\"config\":{\"enabled\":true},\"nodes\":[{\"type\":\"foo\",\"value\":\"%u\"}]}", serial++);
	CHECK(LG_OK == call(LG_OP_JOB_POST, (lg_args_t){ .id = id }, body));
}

// `"<name>":{"claims":[...` series of an adapter in the last answer, as text
static const char *series_of(const char *adapter, const char *which){
	static char buf[1024];
	char key[256];
	const char *s = strstr(out, "\"series\"");
	CHECK(s);
	snprintf(key, sizeof key, "\"%s\":{\"claims\":", adapter);
	const char *p = strstr(s, key);
	CHECK(p);
	if(!strcmp(which, "completions")){
		p = strstr(p, "\"completions\":");
		CHECK(p);
		p += strlen("\"completions\":");
	}else{
		p += strlen(key);
	}
	const char *e = strchr(p, ']');
	CHECK(e && (size_t)(e - p) < sizeof buf);
	memcpy(buf, p, (size_t)(e - p) + 1);
	buf[e - p + 1] = 0;
	return buf;
}

static void expect_tail(const char *series, size_t nbuckets, const unsigned *tail, size_t ntail){
	char want[512] = "[";
	for(size_t i = 0; i < nbuckets; i++){
		unsigned v = i + ntail >= nbuckets ? tail[i + ntail - nbuckets] : 0;
		snprintf(want + strlen(want), sizeof want - strlen(want), "%s%u", i ? "," : "", v);
	}
	strcat(want, "]");
	if(strcmp(series, want))
		fprintf(stderr, "series %s, want %s\n", series, want);
	CHECK(!strcmp(series, want));
}

static void throughput(void){
	id_t_ a, b;
	make(a, "A");
	make(b, "B");
	for(int i = 0; i < 2; i++){
		refill(a);
		refill(b);
	}
	/* minute 0: A claims and finishes 2 (the create left one open, so 3 are available), B 1 */
	CHECK(work("A"));
	CHECK(work("A"));
	CHECK(work("B"));
	now_us += MIN + 5 * 1000000; /* next minute */
	CHECK(work("A"));
	CHECK(LG_OK == call(LG_OP_USAGE, (lg_args_t){ 0 }, NULL));
	CHECK(num_after(out, "\"buckets\":") == 60);
	CHECK(strstr(out, "\"window\":\"minute\""));
	CHECK(num_after(out, "\"step_seconds\":") == 60);
	expect_tail(series_of("A", "claims"), 60, (unsigned[]){ 2, 1 }, 2);
	expect_tail(series_of("A", "completions"), 60, (unsigned[]){ 2, 1 }, 2);
	expect_tail(series_of("B", "claims"), 60, (unsigned[]){ 1, 0 }, 2);
	CHECK(strstr(out, "\"adapters\":{\"A\":{\"claims\":3,\"completions\":3},\"B\":{\"claims\":1,\"completions\":1}}"));

	/* adapter filter and since */
	CHECK(LG_OK == call(LG_OP_USAGE, (lg_args_t){ .adapter = "B" }, NULL));
	CHECK(!strstr(out, "\"A\":{"));
	CHECK(strstr(out, "\"B\":{"));
	CHECK(LG_OK == call(LG_OP_USAGE, (lg_args_t){ .since_us = now_us }, NULL));
	CHECK(num_after(out, "\"buckets\":") == 1);
	expect_tail(series_of("A", "claims"), 1, (unsigned[]){ 1 }, 1);
	CHECK(LG_OK == call(LG_OP_USAGE, (lg_args_t){ .since_us = now_us + 10 * HOUR }, NULL));
	CHECK(num_after(out, "\"buckets\":") == 1);

	/* hour window sums the minutes */
	CHECK(LG_OK == call(LG_OP_USAGE, (lg_args_t){ .hourly = 1 }, NULL));
	CHECK(strstr(out, "\"window\":\"hour\"") && num_after(out, "\"step_seconds\":") == 3600 && num_after(out, "\"buckets\":") == 24);
	expect_tail(series_of("A", "claims"), 24, (unsigned[]){ 3 }, 1);

	/* rollover: after 2 hours the minute ring is empty, the hour ring keeps the work; stale slots are reused cleanly */
	now_us += 2 * HOUR;
	refill(a);
	CHECK(LG_OK == call(LG_OP_USAGE, (lg_args_t){ 0 }, NULL));
	expect_tail(series_of("A", "claims"), 60, (unsigned[]){ 0 }, 1);
	CHECK(strstr(out, "\"adapters\":{\"A\":{\"claims\":0,\"completions\":0}"));
	CHECK(work("A"));
	CHECK(LG_OK == call(LG_OP_USAGE, (lg_args_t){ .hourly = 1 }, NULL));
	expect_tail(series_of("A", "claims"), 24, (unsigned[]){ 3, 0, 1 }, 3);
	expect_tail(series_of("A", "completions"), 24, (unsigned[]){ 3, 0, 1 }, 3);

	/* a day later everything has rolled out, and an adapter with nothing left to count is not listed, in either map */
	now_us += 25 * HOUR;
	CHECK(LG_OK == call(LG_OP_USAGE, (lg_args_t){ .hourly = 1 }, NULL));
	CHECK(!strstr(out, "\"A\":{") && !strstr(out, "\"B\":{"));
	CHECK(strstr(out, "\"adapters\":{},\"series\":") && strstr(out, "\"buckets\":24,\"adapters\":{}}"));
	CHECK(LG_OK == call(LG_OP_USAGE, (lg_args_t){ .adapter = "A" }, NULL));
	CHECK(!strstr(out, "\"A\":{"));

	/* error state counts as a completion; a re-post of a finished task is refused by the state guard and counts nothing */
	refill(a);
	CHECK(LG_OK == call(LG_OP_ADAPTER_CLAIM, (lg_args_t){ .adapter = "A", .timeout_us = 1000000 }, NULL));
	CHECK(tag[0]);
	id_t_ job;
	memcpy(job, tag, LG_JOB_ID_MAX);
	job[LG_JOB_ID_MAX] = 0;
	char task[128];
	snprintf(task, sizeof task, "%s", tag + LG_JOB_ID_MAX + 1);
	CHECK(LG_OK == call(LG_OP_TASK_POST, (lg_args_t){ .id = job, .adapter = "A", .task = task }, "{\"state\":\"error\"}"));
	CHECK(LG_E_BAD_ARG == call(LG_OP_TASK_POST, (lg_args_t){ .id = job, .adapter = "A", .task = task }, "{\"state\":\"done\"}"));
	CHECK(LG_OK == call(LG_OP_USAGE, (lg_args_t){ 0 }, NULL));
	expect_tail(series_of("A", "claims"), 60, (unsigned[]){ 1 }, 1);
	expect_tail(series_of("A", "completions"), 60, (unsigned[]){ 1 }, 1);
	/* bulk update counts each task moved to a final state */
	refill(a);
	refill(a);
	for(int i = 0; i < 2; i++){
		CHECK(LG_OK == call(LG_OP_ADAPTER_CLAIM, (lg_args_t){ .adapter = "A", .timeout_us = 60000000 }, NULL));
		CHECK(tag[0]);
	}
	CHECK(LG_OK == call(LG_OP_TASK_UPDATE, (lg_args_t){ .id = a }, "{\"state\":[\"active\"],\"update\":{\"state\":\"done\"}}"));
	CHECK(LG_OK == call(LG_OP_USAGE, (lg_args_t){ 0 }, NULL));
	CHECK(num_after(strstr(out, "\"adapters\":"), "\"completions\":") >= 3);

	/* host and process figures: present wherever usage.c has a backend, never garbage */
	CHECK(LG_OK == call(LG_OP_USAGE, (lg_args_t){ .root_pid = getpid() }, NULL));
	CHECK(num_after(out, "\"jobs\":") == 2);
	CHECK(num_after(out, "\"bytes\":") > 0);
	if(LG_USAGE_HAVE_PROCS){
		CHECK(num_after(out, "\"processes\":") >= 1);
		CHECK(num_after(out, "\"rss_bytes\":") > 0);
		CHECK(strstr(out, "\"mem_total\":") && !strstr(out, "\"mem_total\":null"));
	}
	/* the process tree is rooted where asked: a root that is not a process counts none, a child counts itself and nothing above */
	if(LG_USAGE_HAVE_PROCS){
		pid_t kid = fork();
		CHECK(kid >= 0);
		if(!kid){
			pause();
			_exit(0);
		}
		CHECK(LG_OK == call(LG_OP_USAGE, (lg_args_t){ .root_pid = getpid() }, NULL));
		uint64_t with = num_after(out, "\"processes\":");
		CHECK(LG_OK == call(LG_OP_USAGE, (lg_args_t){ .root_pid = kid }, NULL));
		CHECK(num_after(out, "\"processes\":") == 1);
		kill(kid, SIGKILL);
		waitpid(kid, NULL, 0);
		CHECK(with >= 2);
	}
	CHECK(strstr(out, "\"free_bytes\":") && strstr(out, "\"load\":"));
}

typedef struct { size_t n; uint64_t claims; char first[LG_TP_NAME_MAX + 1], last[LG_TP_NAME_MAX + 1]; size_t buckets; } visit_t;

/* walks the throughput rows of adapter (NULL: all), summing them up in v */
static lg_err_t visit(lg_index_t *ix, const char *adapter, lg_index_tp_win_t *w, visit_t *v){
	lg_index_tp_t *it;
	lg_err_t r = lg_index_tp_open(ix, adapter, 0, 0, w, &it);
	if(r)
		return r;
	const lg_index_tp_ad_t *ad;
	int more;
	while((more = lg_index_tp_next(it, &ad)) > 0){
		if(!v->n++)
			snprintf(v->first, sizeof v->first, "%s", ad->name);
		snprintf(v->last, sizeof v->last, "%s", ad->name);
		v->claims += ad->claims_total;
		v->buckets = w->nbuckets;
	}
	r = more < 0 ? lg_index_tp_error(it) : LG_OK;
	lg_index_tp_close(it);
	return r;
}

// the ring layout directly: no adapter cap, long names, the visitor, pending counts riding on a row write
static void caps(void){
	lg_index_t *ix = lg_index_get(lg, NULL);
	CHECK(ix);
	char name[LG_TP_NAME_MAX + 8];
	const int many = 300; /* far past the old cap of 64 */
	for(int i = 0; i < many; i++){
		snprintf(name, sizeof name, "cap-%03d", i);
		CHECK(0 == lg_index_claimed(ix, name, 100, "00000000-0000-4000-8000-0000000000ff"));
	}
	lg_index_tp_win_t win;
	visit_t v = { 0 };
	CHECK(0 == visit(ix, NULL, &win, &v));
	CHECK(v.n == (size_t)many + 1); /* A from the earlier checks (B has been idle for a day) */
	CHECK(v.claims >= (uint64_t)many);
	CHECK(v.buckets == win.nbuckets && win.nbuckets == 60);
	CHECK(!strcmp(v.first, "A")); /* name order */
	memset(&v, 0, sizeof v);
	CHECK(0 == visit(ix, "cap-002", &win, &v));
	CHECK(v.n == 1 && v.claims == 1);
	memset(&v, 0, sizeof v);
	CHECK(0 == visit(ix, "cap-299", &win, &v));
	CHECK(v.n == 1);
	memset(&v, 0, sizeof v);
	CHECK(0 == visit(ix, "cap-300", &win, &v));
	CHECK(v.n == 0);
	/* the answer is streamed: one this size spans several chunks, and lists each adapter once in each map */
	{
		lg_req_t *r = lg_req(lg, LG_OP_USAGE, &(lg_args_t){ 0 }, NULL, 0);
		CHECK(r && lg_req_status(r) == LG_OK);
		size_t cap = 1 << 16, got = 0;
		uint8_t *bin = malloc(cap);
		ssize_t k;
		CHECK(bin);
		while((k = lg_req_read(r, bin + got, cap - got)) > 0)
			if((got += (size_t)k) == cap)
				CHECK((bin = realloc(bin, cap *= 2)));
		CHECK(k == 0 && got > 65536);
		lg_req_free(r);
		char *j;
		size_t jn;
		CHECK(0 == lg_value_decode(NULL, bin, got, &j, &jn));
		free(bin);
		size_t sums = 0, series = 0;
		const char *ser = strstr(j, "\"series\":");
		CHECK(ser);
		for(const char *p = j; (p = strstr(p, "\"cap-")); p++)
			*(p < ser ? &sums : &series) += 1;
		CHECK(sums == (size_t)many && series == (size_t)many);
		lg_mem_free(j);
	}
	/* a walk can stop early */
	{
		lg_index_tp_t *it;
		const lg_index_tp_ad_t *ad;
		CHECK(0 == lg_index_tp_open(ix, NULL, 0, 0, &win, &it));
		for(int seen = 0; seen < 3; seen++)
			CHECK(1 == lg_index_tp_next(it, &ad));
		lg_index_tp_close(it);
	}
	/* an adapter keeps counting, however many others there are */
	CHECK(0 == lg_index_claimed(ix, "cap-002", 100, "00000000-0000-4000-8000-0000000000ff"));
	memset(&v, 0, sizeof v);
	CHECK(0 == visit(ix, "cap-002", &win, &v));
	CHECK(v.claims == 2);
	/* the longest name is kept whole; a longer one is ignored */
	char longest[LG_TP_NAME_MAX + 1];
	memset(longest, 'z', LG_TP_NAME_MAX);
	longest[LG_TP_NAME_MAX] = 0;
	CHECK(0 == lg_index_claimed(ix, longest, 100, "00000000-0000-4000-8000-0000000000ff"));
	memset(&v, 0, sizeof v);
	CHECK(0 == visit(ix, longest, &win, &v));
	CHECK(v.n == 1 && !strcmp(v.last, longest));
	char toolong[LG_TP_NAME_MAX + 2];
	memset(toolong, 'y', LG_TP_NAME_MAX + 1);
	toolong[LG_TP_NAME_MAX + 1] = 0;
	CHECK(0 == lg_index_claimed(ix, toolong, 100, "00000000-0000-4000-8000-0000000000ff"));
	memset(&v, 0, sizeof v);
	CHECK(0 == visit(ix, toolong, &win, &v));
	CHECK(v.n == 0);
	/* too many queued counts: extra ones are refused, not corrupting */
	int refused = 0;
	for(int i = 0; i < 20; i++){
		snprintf(name, sizeof name, "pend-%d", i);
		refused += lg_index_pend(ix, name, LG_TP_DONE, 1) != 0;
	}
	CHECK(refused > 0);
}

/* Rows whose buckets have all expired are swept, one per counter write: each write deletes the next row in name order (the
 * first after the last) if it is stale. The clock is wound back to show it: a row still there would count again then. A
 * rewound walk sees the same adapters again. */
static void sweep(void){
	lg_index_t *ix = lg_index_get(lg, NULL);
	CHECK(ix);
	const char *job = "00000000-0000-4000-8000-0000000000ff";
	const int64_t then = now_us;
	char name[32];
	for(int i = 0; i < 5; i++){
		snprintf(name, sizeof name, "sw-%d", i);
		CHECK(0 == lg_index_claimed(ix, name, 100, job));
	}
	CHECK(0 == lg_index_claimed(ix, "zz-kept", 100, job));
	now_us += 25 * HOUR;
	for(int i = 0; i < 3; i++) /* "sw" sorts just before "sw-0": its writes sweep sw-0, sw-1, sw-2 */
		CHECK(0 == lg_index_claimed(ix, "sw", 100, job));
	lg_index_tp_win_t win;
	visit_t v = { 0 };
	CHECK(0 == visit(ix, "sw-3", &win, &v));
	CHECK(v.n == 0); /* stale, so not listed, though its row is still there */
	now_us = then;
	for(int i = 0; i < 5; i++){
		snprintf(name, sizeof name, "sw-%d", i);
		memset(&v, 0, sizeof v);
		CHECK(0 == visit(ix, name, &win, &v));
		CHECK(v.n == (i >= 3));
	}
	memset(&v, 0, sizeof v);
	CHECK(0 == visit(ix, "zz-kept", &win, &v));
	CHECK(v.n == 1);
	/* the last row's write sweeps the first */
	now_us += 25 * HOUR;
	CHECK(0 == lg_index_claimed(ix, "~last", 100, job));
	lg_index_tp_t *it;
	const lg_index_tp_ad_t *ad;
	CHECK(0 == lg_index_tp_open(ix, NULL, 0, 0, &win, &it));
	size_t n1 = 0, n2 = 0;
	while(lg_index_tp_next(it, &ad) > 0)
		n1++;
	lg_index_tp_rewind(it);
	while(lg_index_tp_next(it, &ad) > 0)
		n2++;
	lg_index_tp_close(it);
	CHECK(n1 >= 2 && n1 == n2); /* sw and ~last at least */
	now_us = then;
	memset(&v, 0, sizeof v);
	CHECK(0 == visit(ix, "A", &win, &v)); /* A is the first row: swept by the last row's write (~ sorts after every name here) */
	CHECK(v.n == 0);
	now_us += 26 * HOUR;
}

/* counts queued for one adapter add up (and stick at the 32-bit ceiling) before the next row write carries them in */
static void pend_merges(void){
	lg_index_t *ix = lg_index_get(lg, NULL);
	CHECK(ix);
	id_t_ a;
	make(a, "A");
	CHECK(0 == lg_index_pend(ix, "pm", LG_TP_DONE, 1));
	CHECK(0 == lg_index_pend(ix, "pm", LG_TP_DONE, 2));
	CHECK(0 == lg_index_pend(ix, "pm", LG_TP_CLAIM, 4));
	CHECK(0 == lg_index_pend(ix, "pm-big", LG_TP_DONE, UINT32_MAX));
	CHECK(0 == lg_index_pend(ix, "pm-big", LG_TP_DONE, 5));
	CHECK(0 == lg_index_pend(ix, "", LG_TP_DONE, 1));
	CHECK(0 == lg_index_pend(ix, "pm", LG_TP_DONE, 0));
	CHECK(0 == lg_index_note(ix, a));
	lg_index_tp_win_t win;
	lg_index_tp_t *it;
	CHECK(0 == lg_index_tp_open(ix, "pm", 0, 0, &win, &it));
	const lg_index_tp_ad_t *ad;
	CHECK(1 == lg_index_tp_next(it, &ad) && ad->done_total == 3 && ad->claims_total == 4);
	lg_index_tp_close(it);
	CHECK(0 == lg_index_tp_open(ix, "pm-big", 0, 0, &win, &it));
	CHECK(1 == lg_index_tp_next(it, &ad) && ad->done_total == UINT32_MAX);
	lg_index_tp_close(it);
}

static void run(int blocked){
	snprintf(dir, sizeof dir, "/tmp/lg-usage-XXXXXX");
	t_tmpdir(dir);
	if(blocked){ /* the index path is a directory: usage falls back to adding the jobs up, with no counters */
		char p[96];
		snprintf(p, sizeof p, "%s/.index.db", dir);
		CHECK(0 == mkdir(p, 0700));
	}
	now_us = 1000 * HOUR;
	lg = lg_new();
	CHECK(!lg_set_dir(lg, dir));
	lg_set_clock(lg, clk, NULL);
	if(!blocked){
		totals_follow_the_rows();
		throughput();
		caps();
		pend_merges();
		sweep();
	}else{
		id_t_ a, b;
		make(a, "A");
		make(b, "A");
		grow(a, 20);
		CHECK(LG_OK == call(LG_OP_JOB_SETTINGS_POST, (lg_args_t){ .id = b }, "{\"enabled\":false}"));
		CHECK(work("A"));
		CHECK(LG_OK == call(LG_OP_USAGE, (lg_args_t){ 0 }, NULL));
		CHECK(num_after(out, "\"jobs\":") == 2 && num_after(out, "\"enabled\":") == 1 && num_after(out, "\"bytes\":") > 0);
		CHECK(strstr(out, "\"adapters\":{}"));
	}
	lg_free(lg);
	t_rmtree(dir);
}

int main(void){
	run(0);
	run(1);
	puts("ok");
	return 0;
}
