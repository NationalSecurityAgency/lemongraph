/* long-poll handles: a delta or claim wait says "ready" once something changed, and never writes. A second process does
 * the writes, so the waiter really watches the files. */
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/wait.h>
#include <unistd.h>

#include "index.h"
#include "req.h"
#include "store.h"
#include "value.h"
#include "check.h"
#include "tmphelp.h"
#include "jsonhelp.h"

static lg_t *lg;
static char dir[64];
static char out[4096];
static int64_t clock_us = 1700000000000000LL;
static int64_t clock_fn(void *ud){ (void)ud; return clock_us; }

static lg_err_t call(lg_op_t op, lg_args_t a, const char *json){
	buf_t b = json ? t_jdoc(json) : (buf_t){ 0 };
	buf_t o = { 0 };
	lg_err_t st = t_run(lg, op, &a, b.p, b.n, &o, 4096, NULL);
	lg_mem_free(b.p);
	out[0] = 0;
	if(o.n){
		char *j;
		size_t jn;
		CHECK(0 == lg_value_decode(NULL, o.p, o.n, &j, &jn));
		CHECK(jn < sizeof out);
		memcpy(out, j, jn);
		out[jn] = 0;
		lg_mem_free(j);
	}
	free(o.p);
	return st;
}

typedef char id_t_[LG_JOB_ID_MAX + 1];

static const char *JOB = "{\"adapters\":{\"A\":{\"query\":\"n(type='foo')\"}},\"config\":{\"enabled\":true},\"nodes\":[{\"type\":\"foo\",\"value\":\"1\"}]}";

static void make(id_t_ id){
	CHECK(LG_OK == call(LG_OP_JOB_CREATE, (lg_args_t){ 0 }, JOB));
	t_id_of(out, id);
}

static void refill(const char *id){
	static unsigned n;
	char body[128];
	snprintf(body, sizeof body, "{\"nodes\":[{\"type\":\"foo\",\"value\":\"r%d-%u\"}]}", (int)getpid(), n++);
	CHECK(LG_OK == call(LG_OP_JOB_POST, (lg_args_t){ .id = id }, body));
}

/* runs fn in another process with its own context, as a second writer would */
static void in_child(void (*fn)(const char *), const char *arg){
	pid_t pid = fork();
	CHECK(pid >= 0);
	if(!pid){
		lg = lg_new();
		CHECK(!lg_set_dir(lg, dir));
		fn(arg);
		_exit(0);
	}
	int status;
	CHECK(pid == waitpid(pid, &status, 0) && WIFEXITED(status) && !WEXITSTATUS(status));
}

static void child_refill(const char *id){ refill(id); }
static void child_make(const char *unused){ id_t_ id; (void)unused; make(id); }

static int ready_within(lg_wait_t *w, int polls){
	for(int i = 0; i < polls; i++){
		if(lg_wait_poll(w))
			return 1;
		usleep(10000);
	}
	return 0;
}

static lg_txnid_t end_pos(const char *id){
	lg_store_t st = { lg, NULL, NULL, 0 };
	lg_store_txn_t *tx;
	CHECK(LG_OK == lg_store_begin(&st, id, LG_STORE_READ, &tx));
	lg_txnid_t e = lg_graph_txn_next_id(lg_store_graph(tx));
	lg_store_abort(tx, LG_OK);
	return e;
}

static uint64_t index_stamp(void){
	lg_index_t *ix = lg_index_get(lg, NULL);
	uint64_t s = 0;
	CHECK(ix && LG_OK == lg_index_stamp(ix, &s));
	return s;
}

static void test_delta(void){
	id_t_ id;
	CHECK(LG_OK == call(LG_OP_JOB_CREATE, (lg_args_t){ 0 }, "{\"nodes\":[{\"type\":\"foo\",\"value\":\"1\"}]}"));
	t_id_of(out, id);
	const lg_txnid_t end = end_pos(id);
	lg_store_t st = { lg, NULL, NULL, 0 };
	lg_wait_t *w;

	/* data at or past the position, or a position past the end: nothing to wait for */
	CHECK(LG_OK == lg_wait_delta(&st, id, end - 1, &w) && lg_wait_poll(w));
	lg_wait_close(w);
	CHECK(LG_OK == lg_wait_delta(&st, id, end + 5, &w) && lg_wait_poll(w));
	lg_wait_close(w);
	CHECK(LG_OK == lg_wait_delta(&st, id, 0, &w) && lg_wait_poll(w));
	lg_wait_close(w);

	/* at the end: it waits, however often it is asked, until another process commits */
	CHECK(LG_OK == lg_wait_delta(&st, id, end, &w));
	for(int i = 0; i < 20; i++)
		CHECK(!lg_wait_poll(w));
	lg_wait_close(w);
	CHECK(LG_OK == lg_wait_delta(&st, id, end, &w));
	CHECK(!lg_wait_poll(w));
	lg_wait_close(w); /* the child opens the job: the handle must not be open meanwhile */
	in_child(child_refill, id);
	CHECK(end_pos(id) > end);
	CHECK(LG_OK == lg_wait_delta(&st, id, end, &w) && lg_wait_poll(w));
	lg_wait_close(w);

	CHECK(LG_E_NOT_FOUND == lg_wait_delta(&st, "00000000-0000-4000-8000-000000000000", 1, &w));
}

static void test_claim(void){
	id_t_ id;
	make(id);
	lg_store_t st = { lg, NULL, NULL, 0 };
	lg_store_claim_t c = { .adapter = "A", .timeout_us = 1000000 };
	lg_args_t ca = { .adapter = "A", .timeout_us = 1000000 };
	lg_wait_t *w;
	int ready = 0;

	/* work is there: ready at once, and the probe changes nothing */
	CHECK(LG_OK == lg_store_claimable(&st, &c, &ready) && ready);
	CHECK(LG_OK == lg_wait_claim(&st, &c, &w) && lg_wait_poll(w));
	lg_wait_close(w);
	CHECK(LG_OK == call(LG_OP_ADAPTER_CLAIM, ca, NULL));
	CHECK(strstr(out, "foo"));

	/* the task is active and unexpired: not work. Probes and empty claims leave the index alone */
	CHECK(LG_OK == call(LG_OP_ADAPTER_CLAIM, ca, NULL));
	CHECK(!out[0]);
	const uint64_t before = index_stamp();
	CHECK(LG_OK == lg_store_claimable(&st, &c, &ready) && !ready);
	CHECK(LG_OK == lg_wait_claim(&st, &c, &w));
	for(int i = 0; i < 20; i++)
		CHECK(!lg_wait_poll(w));
	CHECK(index_stamp() == before);
	for(int i = 0; i < 5; i++){
		CHECK(LG_OK == call(LG_OP_ADAPTER_CLAIM, ca, NULL));
		CHECK(!out[0]);
	}
	CHECK(index_stamp() == before);

	/* nothing commits, but the task's timeout runs out: the backstop sees it once a second has passed */
	CHECK(!lg_wait_poll(w));
	clock_us += 500000;
	CHECK(!lg_wait_poll(w));
	clock_us += 600000;
	CHECK(lg_wait_poll(w));
	lg_wait_close(w);
	CHECK(LG_OK == lg_store_claimable(&st, &c, &ready) && ready);
	CHECK(LG_OK == call(LG_OP_ADAPTER_CLAIM, ca, NULL) && strstr(out, "foo")); /* re-issued */

	/* another adapter has none */
	lg_store_claim_t other = { .adapter = "B" };
	CHECK(LG_OK == lg_store_claimable(&st, &other, &ready) && !ready);

	/* new records posted by another process, to a job whose only task is active, wake the waiter */
	CHECK(LG_OK == lg_wait_claim(&st, &c, &w));
	CHECK(!lg_wait_poll(w));
	in_child(child_refill, id);
	CHECK(ready_within(w, 200));
	lg_wait_close(w);

	/* a job created by another process wakes a waiter that had nothing: drain, then wait */
	clock_us += 5000000;
	do{
		CHECK(LG_OK == call(LG_OP_ADAPTER_CLAIM, (lg_args_t){ .adapter = "A", .timeout_us = LG_TIMEOUT_NONE }, NULL));
	}while(out[0]);
	CHECK(LG_OK == lg_store_claimable(&st, &c, &ready) && !ready);
	CHECK(LG_OK == lg_wait_claim(&st, &c, &w));
	CHECK(!lg_wait_poll(w));
	in_child(child_make, NULL);
	CHECK(ready_within(w, 200));
	lg_wait_close(w);

	/* a disabled job serves nothing, so it is not work either */
	do{
		CHECK(LG_OK == call(LG_OP_ADAPTER_CLAIM, (lg_args_t){ .adapter = "A", .timeout_us = LG_TIMEOUT_NONE }, NULL));
	}while(out[0]);
	refill(id);
	CHECK(LG_OK == lg_store_claimable(&st, &c, &ready) && ready);
	CHECK(LG_OK == call(LG_OP_JOB_SETTINGS_POST, (lg_args_t){ .id = id }, "{\"enabled\":false}"));
	CHECK(LG_OK == lg_store_claimable(&st, &c, &ready) && !ready);
}

int main(void){
	snprintf(dir, sizeof dir, "/tmp/lg-wait-XXXXXX");
	t_tmpdir(dir);
	lg = lg_new();
	CHECK(!lg_set_dir(lg, dir));
	lg_set_clock(lg, clock_fn, NULL);
	test_delta();
	test_claim();
	lg_free(lg);
	t_rmtree(dir);
	puts("ok");
	return 0;
}
