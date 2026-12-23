/* allocator hook: accounting, poisoning, and out-of-memory injection through the request API. */
#include <stdio.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>

#include "req.h"
#include "value.h"
#include "check.h"
#include "shard.h"
#include "tmphelp.h"


typedef struct { size_t allocs, frees, bytes, fail_at, seen, failed; } acct_t;

static void *t_alloc(void *ud, size_t n){
	acct_t *a = ud;
	if(a->fail_at && __atomic_add_fetch(&a->seen, 1, __ATOMIC_RELAXED) == a->fail_at){
		__atomic_add_fetch(&a->failed, 1, __ATOMIC_RELAXED);
		return NULL;
	}
	void *p = NULL;
	CHECK(!posix_memalign(&p, 16, n));
	memset(p, 0xA5, n);
	__atomic_add_fetch(&a->allocs, 1, __ATOMIC_RELAXED);
	__atomic_add_fetch(&a->bytes, n, __ATOMIC_RELAXED);
	return p;
}

static void t_free(void *ud, void *p, size_t n){
	acct_t *a = ud;
	memset(p, 0x5A, n); // a wrong size here would trip ASAN; stale reads see poison
	free(p);
	__atomic_add_fetch(&a->frees, 1, __ATOMIC_RELAXED);
	__atomic_sub_fetch(&a->bytes, n, __ATOMIC_RELAXED);
}

static lg_t *mk(const char *dir, acct_t *a, int with_realloc){
	lg_t *lg = lg_new();
	CHECK(!lg_set_dir(lg, dir));
	CHECK(lg);
	lg_allocator_t al = { t_alloc, NULL, t_free, a };
	CHECK(0 == lg_set_allocator(lg, &al));
	(void)with_realloc;
	return lg;
}

static int call(lg_t *lg, lg_op_t op, const lg_args_t *a, const char *json, char *ans, size_t cap){
	uint8_t *b = NULL;
	size_t n = 0;
	if(json && lg_value_encode(lg, json, strlen(json), &b, &n))
		return -1;
	lg_req_t *r = lg_req(lg, op, a, b, n);
	lg_mem_free(b);
	if(!r)
		return -1;
	int st = (int)lg_req_status(r);
	uint8_t bin[8192];
	size_t got = 0;
	ssize_t k;
	while((k = lg_req_read(r, bin + got, sizeof bin - got)) > 0)
		got += (size_t)k;
	if(ans)
		ans[0] = 0;
	if(got && ans){
		char *j;
		size_t jn;
		if(!lg_value_decode(lg, bin, got, &j, &jn)){
			if(jn < cap){
				memcpy(ans, j, jn);
				ans[jn] = 0;
			}
			lg_mem_free(j);
		}
	}
	lg_req_free(r);
	return st;
}

// dumps the job and restores the document as a second job, then deletes the copy
static int dump_restore(lg_t *lg, const char *id){
	static const char other[] = "5a5a5a5a-5a5a-4a5a-8a5a-5a5a5a5a5a5a";
	lg_args_t a = { .id = id };
	lg_req_t *r = lg_req(lg, LG_OP_JOB_DUMP, &a, NULL, 0);
	if(!r)
		return 0;
	int ok = lg_req_status(r) == LG_OK;
	size_t cap = 1 << 16, n = 0;
	uint8_t *doc = malloc(cap);
	CHECK(doc);
	ssize_t k;
	while(ok && (k = lg_req_read(r, doc + n, 100)) > 0){
		n += (size_t)k;
		if(n + 100 > cap)
			CHECK(doc = realloc(doc, cap *= 2));
	}
	ok = ok && k == 0 && n > 0;
	lg_req_free(r);
	if(ok){
		lg_args_t b = { .id = other };
		r = lg_req(lg, LG_OP_JOB_DELETE, &b, NULL, 0); // a copy left behind by an injected failure in an earlier pass
		if(r)
			lg_req_free(r);
		r = lg_req(lg, LG_OP_JOB_RESTORE, &b, doc, n);
		if(!r){
			ok = 0;
		}else{
			ok = lg_req_status(r) == LG_OK;
			lg_req_free(r);
		}
		if(ok){
			r = lg_req(lg, LG_OP_JOB_DELETE, &b, NULL, 0);
			if(r){
				ok = lg_req_status(r) == LG_OK;
				lg_req_free(r);
			}else{
				ok = 0;
			}
		}
	}
	free(doc);
	return ok;
}

// one pass over most request ops; returns 1 when every op succeeded
static int scenario(lg_t *lg){
	char ans[8192], id[LG_JOB_ID_MAX + 1];
	int ok = 1;
	lg_args_t a = { 0 };
	if(call(lg, LG_OP_JOB_CREATE, &a, "{\"config\":{\"enabled\":true},\"adapters\":{\"FOO\":{\"query\":\"n()\"}},\"nodes\":[{\"type\":\"t\",\"value\":\"a\"}]}", ans, sizeof ans) != LG_OK)
		return 0;
	const char *p = strstr(ans, "\"job\":\"");
	if(!p)
		return 0;
	memcpy(id, p + 7, LG_JOB_ID_MAX);
	id[LG_JOB_ID_MAX] = 0;
	a.id = id;
	ok &= call(lg, LG_OP_JOB_POST, &a, "{\"nodes\":[{\"type\":\"t\",\"value\":\"b\",\"k\":{\"x\":[1,2]}}],\"edges\":[{\"type\":\"e\",\"$src\":{\"type\":\"t\",\"value\":\"a\"},\"$tgt\":{\"type\":\"t\",\"value\":\"b\"}}]}", ans, sizeof ans) == LG_OK;
	ok &= call(lg, LG_OP_JOB_POST, &a, "{\"nodes\":[{\"type\":\"t\",\"value\":\"b\",\"k\":{\"y\":3}}]}", ans, sizeof ans) == LG_OK;
	ok &= call(lg, LG_OP_JOB_POST, &a, "{\"nodes\":[{\"type\":\"t\",\"value\":\"b\",\"$delete\":true}]}", ans, sizeof ans) == LG_OK;
	ok &= call(lg, LG_OP_JOB_INFO, &a, NULL, ans, sizeof ans) == LG_OK;
	ok &= call(lg, LG_OP_JOB_GET, &a, NULL, ans, sizeof ans) == LG_OK;
	const char *idp = strstr(ans, "\"$ID\":");
	const uint64_t node = idp ? strtoull(idp + 6, NULL, 10) : 0;
	ok &= call(lg, LG_OP_JOB_CLONE, &a, NULL, ans, sizeof ans) == LG_OK;
	ok &= call(lg, LG_OP_JOB_DELTA, &a, NULL, ans, sizeof ans) == LG_OK;
	ok &= call(lg, LG_OP_JOB_WRITES, &a, NULL, ans, sizeof ans) == LG_OK;
	{ // a rewind: from the end back to the first txn
		lg_args_t rw = a;
		rw.pos = 1000;
		rw.stop = 1;
		ok &= call(lg, LG_OP_JOB_DELTA, &rw, NULL, ans, sizeof ans) == LG_OK;
	}
	ok &= call(lg, LG_OP_JOB_META_POST, &a, "{\"owner\":\"ann\",\"stage\":{\"n\":1}}", ans, sizeof ans) == LG_OK;
	{ // the graph's own meta, from record 0
		lg_args_t gp = { .id = id };
		ok &= call(lg, LG_OP_PROVENANCE, &gp, NULL, ans, sizeof ans) == LG_OK;
	}
	ok &= call(lg, LG_OP_JOB_QUERY, &a, "{\"query\":\"n(type=\\\"t\\\")\"}", ans, sizeof ans) == LG_OK;
	lg_args_t l = { 0 };
	ok &= call(lg, LG_OP_JOB_LIST, &l, NULL, ans, sizeof ans) == LG_OK;
	lg_args_t c = { .adapter = "FOO", .timeout_us = 1000, .claim_instance = "host-1" };
	{ // a claim and its result: the report row is written with the task's final state
		lg_req_t *r = lg_req(lg, LG_OP_ADAPTER_CLAIM, &c, NULL, 0);
		if(!r)
			return 0;
		int got = lg_req_status(r) == LG_OK && *lg_req_task(r);
		char tid[LG_TASK_ID_LEN + 1];
		snprintf(tid, sizeof tid, "%s", lg_req_task(r));
		lg_req_free(r);
		lg_args_t t = { .id = id, .adapter = "FOO", .task = tid };
		ok &= got && call(lg, LG_OP_TASK_POST, &t, "{\"state\":\"done\",\"nodes\":[{\"type\":\"t\",\"value\":\"a\",\"k\":{\"z\":1}}]}", ans, sizeof ans) == LG_OK;
		lg_args_t pv = { .id = id, .record = node, .paths = (const char *const[]){ "[\"k\",\"z\"]", "k", NULL } };
		ok &= node && call(lg, LG_OP_PROVENANCE, &pv, NULL, ans, sizeof ans) == LG_OK;
		lg_args_t au = { .id = id, .since_us = 1 };
		ok &= call(lg, LG_OP_AUDIT, &au, NULL, ans, sizeof ans) == LG_OK;
		ok &= call(lg, LG_OP_CLAIMS, &au, NULL, ans, sizeof ans) == LG_OK;
		lg_args_t ci = { .id = id, .claim_instance = "host-1" };
		ok &= call(lg, LG_OP_CLAIMS, &ci, NULL, ans, sizeof ans) == LG_OK;
		lg_args_t cs = { .id = id, .actor = "ops", .reason = "why" };
		ok &= call(lg, LG_OP_JOB_SETTINGS_POST, &cs, "{\"priority\":7,\"roles\":{\"u\":[\"r\"]}}", ans, sizeof ans) == LG_OK;
		ok &= call(lg, LG_OP_CHANGES, &au, NULL, ans, sizeof ans) == LG_OK;
	}
	ok &= dump_restore(lg, id);
	lg_args_t u = { 0 };
	ok &= call(lg, LG_OP_USAGE, &u, NULL, ans, sizeof ans) == LG_OK;
	u.hourly = 1;
	u.adapter = "FOO";
	ok &= call(lg, LG_OP_USAGE, &u, NULL, ans, sizeof ans) == LG_OK;
	ok &= call(lg, LG_OP_JOB_DELETE, &a, NULL, ans, sizeof ans) == LG_OK;
	return ok;
}

// a query answer renders chunk by chunk as it is read: read `reads` pieces, then free the request
// (reads < 0: to the end). Returns 1 when the request was served.
static int stream_query(lg_t *lg, const char *id, int reads){
	lg_args_t q = { .id = id, .query = "n(type='t')" };
	lg_req_t *r = lg_req(lg, LG_OP_JOB_QUERY, &q, NULL, 0);
	if(!r)
		return 0;
	int ok = lg_req_status(r) == LG_OK;
	uint8_t bin[4096];
	ssize_t k = 1;
	for(int i = 0; ok && k > 0 && (reads < 0 || i < reads); i++)
		k = lg_req_read(r, bin, sizeof bin);
	ok = ok && k >= 0;
	lg_req_free(r);
	return ok;
}

/* The whole answer of query n(type='t'), every record checked: each decodes, none is an empty chain (one cut short), and the
 * last is the trailer. 0 when the request failed (before its first piece), 1 for an answer that ended clean, 2 for one
 * that ended in an error trailer. *first (optional): the allocations attempted when the first piece was read. */
static int query_records(lg_t *lg, const char *id, const acct_t *a, size_t *first){
	lg_args_t q = { .id = id, .query = "n(type='t')" };
	lg_req_t *r = lg_req(lg, LG_OP_JOB_QUERY, &q, NULL, 0);
	if(!r)
		return 0;
	if(lg_req_status(r) != LG_OK){
		lg_req_free(r);
		return 0;
	}
	size_t n = 0, cap = 1 << 16;
	uint8_t *all = malloc(cap);
	CHECK(all);
	ssize_t k;
	while((k = lg_req_read(r, all + n, cap - n)) > 0){
		if(first && !n)
			*first = __atomic_load_n(&a->seen, __ATOMIC_RELAXED);
		n += (size_t)k;
		if(n == cap)
			CHECK((all = realloc(all, cap *= 2)));
	}
	lg_req_free(r);
	CHECK(k == 0 && n > 0 && all[n - 1] == 0xff);
	int got = 0;
	for(size_t i = 0, s = 0; i < n; i++){
		if(all[i] != 0xff)
			continue;
		char *j;
		size_t jn;
		CHECK(0 == lg_value_decode(NULL, all + s, i + 1 - s, &j, &jn));
		CHECK(strcmp(j, "[]"));
		if(i + 1 == n){
			CHECK(!strncmp(j, "{\"end\":", 7));
			got = strstr(j, "\"error\"") ? 2 : 1;
		}
		lg_mem_free(j);
		s = i + 1;
	}
	free(all);
	return got;
}

static void test_stream_query(void){
	char dir[] = "/tmp/lg-alloc-query-XXXXXX";
	t_tmpdir(dir);
	acct_t acct = { 0 };
	lg_t *lg = mk(dir, &acct, 0);
	char ans[8192], id[LG_JOB_ID_MAX + 1];
	lg_args_t a = { 0 };
	enum { BIG = 2500 };
	size_t cap = 1 << 19, len = 0;
	char *body = malloc(cap);
	CHECK(body);
	len += (size_t)snprintf(body, cap, "{\"nodes\":[");
	for(int i = 0; i < BIG; i++)
		len += (size_t)snprintf(body + len, cap - len, "%s{\"type\":\"t\",\"value\":\"%d\",\"pad\":\"xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx\"}", i ? "," : "", i);
	snprintf(body + len, cap - len, "]}");
	CHECK(call(lg, LG_OP_JOB_CREATE, &a, body, ans, sizeof ans) == LG_OK);
	free(body);
	const char *p = strstr(ans, "\"job\":\"");
	CHECK(p);
	memcpy(id, p + 7, LG_JOB_ID_MAX);
	id[LG_JOB_ID_MAX] = 0;
	CHECK(lg_mem_live(lg) == 0);

	/* several chunks to the end, and abandoned early (at once, and mid-stream) */
	CHECK(stream_query(lg, id, -1));
	CHECK(lg_mem_live(lg) == 0 && acct.allocs == acct.frees && acct.bytes == 0);
	for(int reads = 0; reads <= 40; reads += 20){
		CHECK(stream_query(lg, id, reads));
		CHECK(lg_mem_live(lg) == 0 && acct.allocs == acct.frees && acct.bytes == 0);
	}
	lg_free(lg);

	/* out of memory in either thread: every injection point of a small answer ends clean */
	acct_t base = { 0 };
	lg = mk(dir, &base, 0);
	lg_args_t s = { 0 };
	CHECK(call(lg, LG_OP_JOB_CREATE, &s, "{\"nodes\":[{\"type\":\"t\",\"value\":\"a\"},{\"type\":\"t\",\"value\":\"b\"}]}", ans, sizeof ans) == LG_OK);
	p = strstr(ans, "\"job\":\"");
	CHECK(p);
	char sid[LG_JOB_ID_MAX + 1];
	memcpy(sid, p + 7, LG_JOB_ID_MAX);
	sid[LG_JOB_ID_MAX] = 0;
	size_t before = base.allocs;
	CHECK(stream_query(lg, sid, -1));
	size_t total = base.allocs - before, clean = 0;
	lg_free(lg);
	CHECK(total > 0);
	for(size_t n = 1; n <= total + 8; n++){
		acct_t x = { .fail_at = n };
		lg = mk(dir, &x, 0);
		int ok = stream_query(lg, sid, -1);
		CHECK(x.allocs == x.frees && x.bytes == 0 && lg_mem_live(lg) == 0);
		if(!x.failed){
			CHECK(ok);
			clean++;
		}
		lg_free(lg);
	}
	CHECK(clean > 0);

	/* out of memory after the first piece is out: the answer still ends in whole records and an error trailer */
	acct_t count = { .fail_at = (size_t)-1 };
	lg = mk(dir, &count, 0);
	size_t first = 0;
	CHECK(query_records(lg, id, &count, &first) == 1 && first > 0);
	lg_free(lg);
	size_t trailers = 0;
	for(size_t n = first + 1; n <= first + 64; n++){
		acct_t x = { .fail_at = n };
		lg = mk(dir, &x, 0);
		int got = query_records(lg, id, &x, NULL);
		CHECK(x.allocs == x.frees && x.bytes == 0 && lg_mem_live(lg) == 0);
		CHECK(got == (x.failed ? 2 : 1) || (got == 0 && x.failed));
		trailers += got == 2;
		lg_free(lg);
	}
	CHECK(trailers > 0);
	t_rmtree(dir);
}

int main(int argc, char **argv){
	t_shard_t shard = t_shard(argc, argv);
	char dir[] = "/tmp/lg-alloc-XXXXXX";
	t_tmpdir(dir);

	/* Both the default allocator and realloc keep the public 16-byte alignment. */
	unsigned char *p = lg_mem_alloc(NULL, 1);
	CHECK(p && !((uintptr_t)p % 16));
	p[0] = 0x5a;
	p = lg_mem_realloc(NULL, p, 4096);
	CHECK(p && !((uintptr_t)p % 16) && p[0] == 0x5a);
	p = lg_mem_realloc(NULL, p, 1);
	CHECK(p && !((uintptr_t)p % 16) && p[0] == 0x5a);
	lg_mem_free(p);

	/* accounting and poisoning: every block returns, none is touched after free */
	acct_t acct = { 0 };
	lg_t *lg = mk(dir, &acct, 0);
	CHECK(lg_mem_live(lg) == 0);
	CHECK(scenario(lg));
	CHECK(acct.allocs > 0);
	CHECK(acct.allocs == acct.frees && acct.bytes == 0);
	CHECK(lg_mem_live(lg) == 0);
	void *held = lg_mem_alloc(lg, 10);
	CHECK(held && !((uintptr_t)held % 16) && lg_mem_live(lg) == 1);
	CHECK(LG_E_BUSY == lg_set_allocator(lg, NULL));
	held = lg_mem_realloc(lg, held, 100);
	CHECK(held && !((uintptr_t)held % 16) && lg_mem_live(lg) == 1);
	lg_mem_free(held);
	CHECK(lg_mem_live(lg) == 0 && 0 == lg_set_allocator(lg, NULL));
	void *libc = lg_mem_alloc(lg, 5);
	CHECK(libc && !((uintptr_t)libc % 16) && lg_mem_live(lg) == 0);
	lg_mem_free(libc);
	lg_free(lg);

	/* out of memory: fail the Nth allocation, for every N the scenario reaches */
	size_t total = acct.allocs, clean = 0;
	for(size_t n = 1; n <= total + 8; n++){
		if(!t_mine(shard, n))
			continue;
		acct_t a = { .fail_at = n };
		lg = mk(dir, &a, 0);
		int ok = scenario(lg);
		CHECK(a.allocs == a.frees && a.bytes == 0);
		CHECK(lg_mem_live(lg) == 0);
		if(!a.failed){
			CHECK(ok);
			clean++;
		}
		lg_free(lg);
	}
	CHECK(clean > 0);
	if(t_mine(shard, 0))
		test_stream_query();
	t_rmtree(dir);
	printf("alloc ok: %zu blocks per pass, oom swept over %zu points\n", total, total + 8);
	return 0;
}
