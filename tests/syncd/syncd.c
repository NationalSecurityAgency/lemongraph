/* syncd: protocol, debounce queue (fake time), the process loop, and lazy writes through the request API. */
#include <fcntl.h>
#include <pthread.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>

#include "job.h"
#include "lg_error.h"
#include "req.h"
#include "store.h"
#include "syncd.h"
#include "value.h"
#include "../core/jobhelp.h"
#include "../core/check.h"
#include "../core/tmphelp.h"


static const char *ID1 = "0192f3a4-5b6c-7d8e-9fa0-b1c2d3e4f506";
static const char *ID2 = "ffffffff-0000-4000-8000-0123456789ab";

static void test_protocol(void){
	unsigned char raw[16];
	char back[37];
	CHECK(!lg_job_id_pack(ID1, raw));
	CHECK(raw[0] == 0x01 && raw[1] == 0x92 && raw[15] == 0x06);
	lg_job_id_unpack(raw, back);
	CHECK(!strcmp(back, ID1));
	CHECK(!lg_job_id_pack("0192F3A4-5B6C-7D8E-9FA0-B1C2D3E4F506", raw));
	lg_job_id_unpack(raw, back);
	CHECK(!strcmp(back, ID1));
	CHECK(lg_job_id_pack(NULL, raw) == LG_E_BAD_ARG);
	CHECK(lg_job_id_pack("", raw) == LG_E_BAD_ARG);
	CHECK(lg_job_id_pack("0192f3a4-5b6c-7d8e-9fa0-b1c2d3e4f50", raw) == LG_E_BAD_ARG);
	CHECK(lg_job_id_pack("0192f3a4-5b6c-7d8e-9fa0-b1c2d3e4f5061", raw) == LG_E_BAD_ARG);
	CHECK(lg_job_id_pack("0192f3a4x5b6c-7d8e-9fa0-b1c2d3e4f506", raw) == LG_E_BAD_ARG);
	CHECK(lg_job_id_pack("0192f3a4-5b6c-7d8e-9fa0-b1c2d3e4f50g", raw) == LG_E_BAD_ARG);

	int fds[2];
	CHECK(!pipe(fds));
	CHECK(!syncd_send(fds[1], SYNCD_QUEUE, ID1));
	CHECK(syncd_send(fds[1], SYNCD_QUEUE, "nope") == LG_E_BAD_ARG);
	CHECK(syncd_send(fds[1], 7, ID1) == LG_E_BAD_ARG);
	unsigned char msg[SYNCD_MSG + 1];
	CHECK(read(fds[0], msg, sizeof msg) == SYNCD_MSG);
	CHECK(!lg_job_id_pack(ID1, raw));
	{
		syncd_scan_t sc = { 0 };
		const unsigned char *p = msg;
		int code = -1;
		unsigned char id[16];
		CHECK(1 == syncd_next(&sc, &p, msg + SYNCD_MSG, &code, id) && p == msg + SYNCD_MSG);
		CHECK(code == SYNCD_QUEUE && !memcmp(id, raw, 16));
		CHECK(0 == syncd_next(&sc, &p, msg + SYNCD_MSG, &code, id));
	}
	close(fds[0]);
	signal(SIGPIPE, SIG_IGN);
	CHECK(syncd_send(fds[1], SYNCD_QUEUE, ID1) == LG_E_IO);
	close(fds[1]);
}

/* encoded frames carry no null but the start, for ids that crowd the 1..17 range of x and for random ones */
static void test_frame(void){
	unsigned seed = 7;
	for(int round = 0; round < 20000; round++){
		unsigned char id[16], f[SYNCD_MSG], back[16];
		for(int i = 0; i < 16; i++){
			if(round == 0)
				id[i] = (unsigned char)(i + 1); /* 1..16 all taken: x must be 17 */
			else if(round % 3 == 0)
				id[i] = (unsigned char)(1 + rand_r(&seed) % 17); /* crowd the candidate range */
			else
				id[i] = (unsigned char)rand_r(&seed);
		}
		if(round == 1)
			memset(id, 0, sizeof id);
		int code = round & 1 ? SYNCD_QUEUE : SYNCD_UNQUEUE;
		syncd_frame(f, code, id);
		CHECK(f[0] == 0);
		for(int i = 1; i < SYNCD_MSG; i++)
			CHECK(f[i]);
		CHECK((f[1] & 0x7f) >= 1 && (f[1] & 0x7f) <= 17);
		syncd_scan_t sc = { 0 };
		const unsigned char *p = f;
		int c2 = -1;
		CHECK(1 == syncd_next(&sc, &p, f + SYNCD_MSG, &c2, back) && p == f + SYNCD_MSG);
		CHECK(c2 == code && !memcmp(back, id, 16));
	}
}

typedef struct { int code; unsigned char id[16]; } msg_t;

/* the whole stream through one scanner in chunks of the given size (0: all at once); messages out, malformed count */
static size_t feed(const unsigned char *s, size_t n, size_t chunk, msg_t *out, size_t cap, int *malformed){
	syncd_scan_t sc = { 0 };
	size_t got = 0;
	*malformed = 0;
	for(size_t off = 0; off < n; ){
		size_t take = chunk && chunk < n - off ? chunk : n - off;
		const unsigned char *p = s + off, *end = p + take;
		int f;
		msg_t m;
		while((f = syncd_next(&sc, &p, end, &m.code, m.id))){
			if(f < 0){
				++*malformed;
			}else{
				CHECK(got < cap);
				out[got++] = m;
			}
		}
		CHECK(p == end);
		off += take;
	}
	return got;
}

/* torn frames, garbage and malformed keys: only whole frames come out, and a null resynchronizes at once */
static void test_scan(void){
	unsigned char a[16], b[16], fa[SYNCD_MSG], fb[SYNCD_MSG];
	memset(a, 0xa5, sizeof a);
	memset(b, 3, sizeof b);
	syncd_frame(fa, SYNCD_QUEUE, a);
	syncd_frame(fb, SYNCD_UNQUEUE, b);
	unsigned char s[512];
	size_t n = 0;
	for(int i = 1; i < 9; i++)
		s[n++] = (unsigned char)i; /* garbage before any frame start */
	memcpy(s + n, fa, 5), n += 5;                  /* a frame torn after 5 bytes ... */
	memcpy(s + n, fa, SYNCD_MSG), n += SYNCD_MSG; /* ... and sent again whole */
	memcpy(s + n, fb, SYNCD_MSG - 1), n += SYNCD_MSG - 1; /* torn one byte short */
	memcpy(s + n, fb, SYNCD_MSG), n += SYNCD_MSG;
	for(int i = 0; i < 40; i++)
		s[n++] = (unsigned char)(i + 1);            /* trailing junk past a frame is skipped ... */
	memcpy(s + n, fa, SYNCD_MSG), n += SYNCD_MSG; /* ... up to the next start */
	unsigned char bad[SYNCD_MSG] = { 0, 0x80 | 18 }; /* x out of range: dropped, reported, and not mistaken for a frame */
	memset(bad + 2, 9, 16);
	memcpy(s + n, bad, SYNCD_MSG), n += SYNCD_MSG;
	unsigned char zero_x[SYNCD_MSG] = { 0, 0x80 };
	memset(zero_x + 2, 9, 16);
	memcpy(s + n, zero_x, SYNCD_MSG), n += SYNCD_MSG;
	memcpy(s + n, fb, SYNCD_MSG), n += SYNCD_MSG;

	struct { int code; const unsigned char *id; } want[] = {
		{ SYNCD_QUEUE, a }, { SYNCD_UNQUEUE, b }, { SYNCD_QUEUE, a }, { SYNCD_UNQUEUE, b },
	};
	/* the same answer however the stream is cut into reads, down to a byte at a time */
	static const size_t chunks[] = { 0, 1, 2, 5, 17, 18, 19, 36, 100 };
	for(size_t k = 0; k < sizeof chunks / sizeof *chunks; k++){
		msg_t out[8];
		int malformed;
		size_t got = feed(s, n, chunks[k], out, 8, &malformed);
		CHECK(got == sizeof want / sizeof *want && malformed == 2);
		for(size_t i = 0; i < got; i++)
			CHECK(out[i].code == want[i].code && !memcmp(out[i].id, want[i].id, 16));
	}

	/* random cuts of a stream of frames: every complete frame is read exactly once, whatever else is lost */
	unsigned seed = 99;
	for(int round = 0; round < 2000; round++){
		unsigned char stream[SYNCD_MSG * 8];
		size_t len = 0, whole = 0;
		unsigned char ids[8][16];
		int codes[8];
		for(int k = 0; k < 8; k++){
			unsigned char id[16], f[SYNCD_MSG];
			for(int i = 0; i < 16; i++)
				id[i] = (unsigned char)rand_r(&seed);
			int code = rand_r(&seed) & 1;
			syncd_frame(f, code, id);
			size_t take = rand_r(&seed) % 3 ? SYNCD_MSG : (size_t)rand_r(&seed) % SYNCD_MSG; /* some are torn */
			memcpy(stream + len, f, take);
			len += take;
			if(take == SYNCD_MSG){
				memcpy(ids[whole], id, 16);
				codes[whole++] = code;
			}
		}
		msg_t out[8];
		int malformed;
		size_t chunk = rand_r(&seed) % 4 ? (size_t)rand_r(&seed) % 40 : 0;
		size_t seen = feed(stream, len, chunk, out, 8, &malformed);
		CHECK(seen == whole && !malformed);
		for(size_t i = 0; i < seen; i++)
			CHECK(out[i].code == codes[i] && !memcmp(out[i].id, ids[i], 16));
	}
}

static void test_queue(void){
	unsigned char a[16], b[16], c[16], out[8][16];
	CHECK(!lg_job_id_pack(ID1, a) && !lg_job_id_pack(ID2, b));
	memset(c, 7, sizeof c);
	syncd_q *q = syncd_q_new(5000, 15000);
	CHECK(q);
	CHECK(syncd_q_add(q, a, 0) == 1);
	CHECK(syncd_q_add(q, a, 1000) == 0); /* refresh */
	CHECK(syncd_q_len(q) == 1);
	CHECK(syncd_q_due(q, 5999, 0, out, NULL, 8) == 0); /* quiet only since 1000 */
	CHECK(syncd_q_add(q, a, 4000) == 0);
	CHECK(syncd_q_add(q, b, 4500) == 1);
	CHECK(syncd_q_due(q, 8999, 0, out, NULL, 8) == 0);
	CHECK(syncd_q_due(q, 9000, 0, out, NULL, 8) == 1 && !memcmp(out[0], a, 16));
	CHECK(syncd_q_len(q) == 1);
	/* a steady writer is flushed at max_ms after it was first queued, however often it refreshes */
	for(int64_t t = 4500; t < 19500; t += 1000)
		CHECK(syncd_q_add(q, b, t) == 0);
	CHECK(syncd_q_due(q, 19499, 0, out, NULL, 8) == 0);
	CHECK(syncd_q_due(q, 19500, 0, out, NULL, 8) == 1 && !memcmp(out[0], b, 16));
	CHECK(syncd_q_len(q) == 0);
	/* a max shorter than the quiet period still bounds how long an unflushed write waits */
	syncd_q *q2 = syncd_q_new(5000, 1000);
	CHECK(q2 && syncd_q_add(q2, a, 0) == 1);
	CHECK(syncd_q_add(q2, a, 500) == 0);
	CHECK(syncd_q_due(q2, 999, 0, out, NULL, 8) == 0);
	CHECK(syncd_q_due(q2, 1000, 0, out, NULL, 8) == 1 && !memcmp(out[0], a, 16));
	syncd_q_free(q2);
	/* unqueue */
	CHECK(syncd_q_add(q, a, 0) == 1);
	CHECK(syncd_q_remove(q, a) == 1 && syncd_q_remove(q, a) == 0);
	CHECK(syncd_q_due(q, 1000000, 0, out, NULL, 8) == 0);
	/* oldest first, and `all` ignores the clock */
	CHECK(syncd_q_add(q, a, 10) == 1 && syncd_q_add(q, b, 20) == 1 && syncd_q_add(q, c, 30) == 1);
	CHECK(syncd_q_due(q, 31, 0, out, NULL, 8) == 0);
	CHECK(syncd_q_due(q, 31, 1, out, NULL, 2) == 2 && !memcmp(out[0], a, 16) && !memcmp(out[1], b, 16));
	CHECK(syncd_q_due(q, 31, 1, out, NULL, 2) == 1 && !memcmp(out[0], c, 16));
	/* growth and removal from the middle */
	for(unsigned i = 0; i < 5000; i++){
		unsigned char k[16] = { 0 };
		memcpy(k, &i, sizeof i);
		CHECK(syncd_q_add(q, k, i) == 1);
	}
	CHECK(syncd_q_len(q) == 5000);
	for(unsigned i = 0; i < 5000; i += 2){
		unsigned char k[16] = { 0 };
		memcpy(k, &i, sizeof i);
		CHECK(syncd_q_remove(q, k) == 1);
	}
	CHECK(syncd_q_len(q) == 2500);
	unsigned seen = 0;
	unsigned char (*big)[16] = malloc(3000 * 16);
	size_t n;
	while((n = syncd_q_due(q, 0, 1, big, NULL, 3000))) seen += (unsigned)n;
	CHECK(seen == 2500);
	free(big);
	syncd_q_free(q);
}

/* a failed flush goes back in the queue carrying its count, which later due() calls report */
static void test_queue_retry(void){
	syncd_q *q = syncd_q_new(1000, 5000);
	unsigned char a[16], out[4][16];
	unsigned tries[4];
	CHECK(!lg_job_id_pack(ID1, a));
	CHECK(syncd_q_add(q, a, 0) == 1);
	CHECK(syncd_q_due(q, 1000, 0, out, tries, 4) == 1 && tries[0] == 0);
	CHECK(syncd_q_retry(q, a, 2, 1000) == 1);
	CHECK(syncd_q_due(q, 1999, 0, out, tries, 4) == 0);
	CHECK(syncd_q_due(q, 2000, 0, out, tries, 4) == 1 && tries[0] == 2 && !memcmp(out[0], a, 16));
	CHECK(syncd_q_retry(q, a, 3, 2000) == 1);
	CHECK(syncd_q_add(q, a, 2500) == 0);        /* a fresh write keeps the count */
	CHECK(syncd_q_retry(q, a, 1, 2600) == 0);   /* and a lower one does not lower it */
	CHECK(syncd_q_due(q, 3600, 0, out, tries, 4) == 1 && tries[0] == 3);
	CHECK(syncd_q_add(q, a, 4000) == 1); /* freed with an entry still queued */
	syncd_q_free(q);
}

/* ---- the process loop, with a recording callback ---- */
typedef struct {
	pthread_mutex_t mu;
	pthread_cond_t cv;
	char ids[64][37];
	int n, malformed;
} rec_t;

static void on_log(void *ud, lg_log_level level, const char *msg){
	rec_t *r = ud;
	if(level == LG_LOG_WARN && strstr(msg, "malformed")){
		pthread_mutex_lock(&r->mu);
		r->malformed++;
		pthread_mutex_unlock(&r->mu);
	}
}

static void on_synced(void *ud, const char *id, lg_err_t err){
	rec_t *r = ud;
	CHECK(err == LG_OK || err == LG_E_NOT_FOUND);
	pthread_mutex_lock(&r->mu);
	CHECK(r->n < 64);
	strcpy(r->ids[r->n++], id);
	pthread_cond_broadcast(&r->cv);
	pthread_mutex_unlock(&r->mu);
}

static int wait_count(rec_t *r, const char *id, int atleast){
	struct timespec dl;
	clock_gettime(CLOCK_REALTIME, &dl);
	dl.tv_sec += 20;
	int found = 0;
	pthread_mutex_lock(&r->mu);
	for(;;){
		int c = 0;
		for(int i = 0; i < r->n; i++)
			c += !strcmp(r->ids[i], id);
		found = c >= atleast;
		if(found || pthread_cond_timedwait(&r->cv, &r->mu, &dl))
			break;
	}
	pthread_mutex_unlock(&r->mu);
	return found;
}

static int wait_for(rec_t *r, const char *id){ return wait_count(r, id, 1); }

static int count_of(rec_t *r, const char *id){
	int c = 0;
	pthread_mutex_lock(&r->mu);
	for(int i = 0; i < r->n; i++)
		c += !strcmp(r->ids[i], id);
	pthread_mutex_unlock(&r->mu);
	return c;
}

typedef struct { syncd_cfg_t cfg; int ret; } run_t;
static void *run_thread(void *p){
	run_t *r = p;
	r->ret = syncd_run(&r->cfg);
	return NULL;
}

static lg_t *lg, *jl;
static char dir[] = "/tmp/lg-syncd-XXXXXX";
static int pipe_w = -1;

static void hook(void *ud, lg_sync_event ev, const char *id){
	(void)ud;
	CHECK(!syncd_send(pipe_w, ev == LG_SYNC_DIRTY ? SYNCD_QUEUE : SYNCD_UNQUEUE, id));
}

static lg_err_t call(lg_op_t op, const lg_args_t *a, const char *json, char *id_out){
	uint8_t *b = NULL;
	size_t n = 0;
	if(json)
		CHECK(0 == lg_value_encode(NULL, json, strlen(json), &b, &n));
	lg_req_t *r = lg_req(lg, op, a, b, n);
	lg_mem_free(b);
	CHECK(r);
	lg_err_t st = lg_req_status(r);
	uint8_t bin[1024];
	size_t got = 0;
	ssize_t k;
	while((k = lg_req_read(r, bin + got, sizeof bin - got)) > 0)
		got += (size_t)k;
	if(id_out && got){
		char *j;
		size_t jn;
		CHECK(0 == lg_value_decode(NULL, bin, got, &j, &jn));
		const char *p = strstr(j, "\"job\":\"");
		CHECK(p);
		memcpy(id_out, p + 7, LG_JOB_ID_MAX);
		id_out[LG_JOB_ID_MAX] = 0;
		lg_mem_free(j);
	}
	lg_req_free(r);
	return st;
}

static void test_process(void){
	rec_t rec = { .mu = PTHREAD_MUTEX_INITIALIZER, .cv = PTHREAD_COND_INITIALIZER };
	int fds[2];
	CHECK(!pipe(fds));
	pipe_w = fds[1];
	lg = lg_new();
	CHECK(!lg_set_dir(lg, dir));
	lg_graph_opts_t go = { 0 };
	go.sync = LG_SYNC_LAZY;
	lg_set_sync_hook(lg, hook, NULL);

	/* a short quiet delay: the lazy write below is flushed by the process without anyone asking */
	run_t run = { .cfg = { .dir = dir, .fd = fds[0], .threads = 2, .quiet_ms = 30, .max_ms = 200, .synced = on_synced, .ud = &rec } };
	pthread_t th;
	CHECK(!pthread_create(&th, NULL, run_thread, &run));

	lg_args_t a = { .opts = &go };
	char id[LG_JOB_ID_MAX + 1], gone[LG_JOB_ID_MAX + 1];
	CHECK(call(LG_OP_JOB_CREATE, &a, "{}", id) == LG_OK);
	CHECK(wait_for(&rec, id));
	a.id = id;
	int before = count_of(&rec, id);
	CHECK(call(LG_OP_JOB_POST, &a, "{\"nodes\":[{\"type\":\"a\",\"value\":\"b\"}]}", NULL) == LG_OK);
	/* the post is flushed again after the debounce */
	CHECK(wait_count(&rec, id, before + 1));
	/* the job index was written along the way, and its file is flushed through the all-zero token */
	CHECK(wait_for(&rec, LG_SYNC_INDEX_ID));

	/* a deleted job is unqueued, not reported as a failure. It is made with one write, so one notice: a job made through
	 * LG_OP_JOB_CREATE is two writes, which a loaded machine can space past quiet_ms and so flush twice before the delete */
	lg_store_t st = { .lg = lg, .opts = &go };
	CHECK(lg_store_create(&st, NULL, NULL, 0, 0, gone) == LG_OK);
	a.id = gone;
	CHECK(call(LG_OP_JOB_DELETE, &a, NULL, NULL) == LG_OK);

	/* x-lg-sync: flushed before the call returns, with no help from the process */
	a.id = id;
	a.sync = 1;
	CHECK(call(LG_OP_JOB_POST, &a, "{\"nodes\":[{\"type\":\"a\",\"value\":\"c\"}]}", NULL) == LG_OK);
	a.sync = 0;
	a.id = "00000000-0000-4000-8000-000000000000";
	a.sync = 1;
	CHECK(call(LG_OP_JOB_POST, &a, "{}", NULL) == LG_E_NOT_FOUND);

	close(fds[1]);
	pipe_w = -1;
	CHECK(!pthread_join(th, NULL) && run.ret == 0);
	CHECK(count_of(&rec, gone) <= 1);
	lg_free(lg);
	close(fds[0]);
}

/* EOF drains everything queued, however long the delays are; an unqueue cancels */
static void test_drain(void){
	rec_t rec = { .mu = PTHREAD_MUTEX_INITIALIZER, .cv = PTHREAD_COND_INITIALIZER };
	int fds[2];
	CHECK(!pipe(fds));
	char keep[LG_JOB_ID_MAX + 1], drop[LG_JOB_ID_MAX + 1];
	CHECK(!t_job_create(jl, NULL, NULL, NULL, NULL, keep));
	CHECK(!t_job_create(jl, NULL, NULL, NULL, NULL, drop));
	CHECK(!syncd_send(fds[1], SYNCD_QUEUE, keep));
	CHECK(!syncd_send(fds[1], SYNCD_QUEUE, drop));
	CHECK(!syncd_send(fds[1], SYNCD_UNQUEUE, drop));
	CHECK(!syncd_send(fds[1], SYNCD_QUEUE, ID2)); /* no such job: tolerated */
	/* a whole frame whose key byte decodes to nothing is dropped with a warning; the stream goes on */
	unsigned char bad[SYNCD_MSG] = { 0, 0x7f };
	memset(bad + 2, 1, sizeof bad - 2);
	CHECK(write(fds[1], bad, sizeof bad) == (ssize_t)sizeof bad);
	CHECK(!syncd_send(fds[1], SYNCD_QUEUE, keep));
	close(fds[1]);
	syncd_cfg_t cfg = { .dir = dir, .fd = fds[0], .threads = 3, .quiet_ms = 3600000, .max_ms = 3600000, .synced = on_synced, .log = on_log, .ud = &rec };
	CHECK(syncd_run(&cfg) == 0);
	CHECK(count_of(&rec, keep) == 1 && count_of(&rec, drop) == 0 && rec.malformed == 1);
	close(fds[0]);
}

/* the all-zero id is the index file's token: debounced and coalesced like a job, never a job id */
static void test_index_token(void){
	rec_t rec = { .mu = PTHREAD_MUTEX_INITIALIZER, .cv = PTHREAD_COND_INITIALIZER };
	char path[512], id[LG_JOB_ID_MAX + 1];
	snprintf(path, sizeof path, "%s/%s", dir, LG_INDEX_FILE);
	int fd = open(path, O_WRONLY | O_CREAT, 0660);
	CHECK(fd >= 0);
	close(fd);
	CHECK(0 == lg_job_sync(jl, LG_SYNC_INDEX_ID));
	CHECK(lg_job_id_normalize(LG_SYNC_INDEX_ID, id) == LG_E_BAD_ARG && !lg_job_id_valid(LG_SYNC_INDEX_ID));
	CHECK(t_job_create(jl, LG_SYNC_INDEX_ID, NULL, NULL, NULL, id) == LG_E_BAD_ARG);
	CHECK(lg_job_sync(jl, "00000000-0000-0000-0000-000000000001") == LG_E_NOT_FOUND);

	int fds[2];
	CHECK(!pipe(fds));
	for(int i = 0; i < 5; i++)
		CHECK(!syncd_send(fds[1], SYNCD_QUEUE, LG_SYNC_INDEX_ID));
	close(fds[1]);
	syncd_cfg_t cfg = { .dir = dir, .fd = fds[0], .threads = 2, .quiet_ms = 3600000, .max_ms = 3600000, .synced = on_synced, .ud = &rec };
	CHECK(syncd_run(&cfg) == 0);
	CHECK(count_of(&rec, LG_SYNC_INDEX_ID) == 1);
	close(fds[0]);

	/* with the debounce running for real, repeats inside the window still flush once */
	CHECK(!pipe(fds));
	rec.n = 0;
	run_t run = { .cfg = { .dir = dir, .fd = fds[0], .threads = 2, .quiet_ms = 150, .max_ms = 5000, .synced = on_synced, .ud = &rec } };
	pthread_t th;
	CHECK(!pthread_create(&th, NULL, run_thread, &run));
	for(int i = 0; i < 3; i++){
		CHECK(!syncd_send(fds[1], SYNCD_QUEUE, LG_SYNC_INDEX_ID));
		usleep(20000);
	}
	CHECK(wait_for(&rec, LG_SYNC_INDEX_ID));
	close(fds[1]);
	CHECK(!pthread_join(th, NULL) && run.ret == 0);
	CHECK(count_of(&rec, LG_SYNC_INDEX_ID) == 1);
	close(fds[0]);
	unlink(path);
}

/* ---- a flush that fails is tried again a bounded number of times ---- */
typedef struct {
	pthread_mutex_t mu;
	int failed, ok;
} fails_t;

static void on_flush(void *ud, const char *id, lg_err_t err){
	(void)id;
	fails_t *f = ud;
	pthread_mutex_lock(&f->mu);
	if(err)
		f->failed++;
	else
		f->ok++;
	pthread_mutex_unlock(&f->mu);
}

static void fails_get(fails_t *f, int *failed, int *ok){
	pthread_mutex_lock(&f->mu);
	*failed = f->failed;
	*ok = f->ok;
	pthread_mutex_unlock(&f->mu);
}

static int fails_wait(fails_t *f, int want_failed, int want_ok){
	for(int i = 0; i < 2000; i++){
		int failed, ok;
		fails_get(f, &failed, &ok);
		if(failed >= want_failed && ok >= want_ok)
			return 1;
		usleep(10000);
	}
	return 0;
}

static void test_flush_retry(void){
	if(!geteuid())
		return; /* root opens a mode-000 file, so the flush cannot be made to fail */
	char id[LG_JOB_ID_MAX + 1], path[512];
	lg_t *l = lg_new();
	CHECK(!lg_set_dir(l, dir));
	CHECK(!t_job_create(l, NULL, NULL, NULL, NULL, id));
	CHECK(!lg_job_path(l, path, sizeof path, id));
	lg_free(l);
	int fds[2];
	CHECK(!pipe(fds));
	fails_t f = { .mu = PTHREAD_MUTEX_INITIALIZER };
	run_t run = { .cfg = { .dir = dir, .fd = fds[0], .threads = 2, .quiet_ms = 30, .max_ms = 200, .synced = on_flush, .ud = &f } };
	pthread_t th;
	CHECK(!pthread_create(&th, NULL, run_thread, &run));

	/* it keeps failing: exactly SYNCD_FLUSH_TRIES tries, then it is left alone */
	CHECK(!chmod(path, 0));
	CHECK(!syncd_send(fds[1], SYNCD_QUEUE, id));
	CHECK(fails_wait(&f, SYNCD_FLUSH_TRIES, 0));
	usleep(400000); /* a quiet period of many debounce intervals (30 ms): no further try may come */
	int failed, ok;
	fails_get(&f, &failed, &ok);
	CHECK(failed == SYNCD_FLUSH_TRIES && ok == 0);

	/* it fails, the cause goes away, and a retry flushes it without another write */
	CHECK(!syncd_send(fds[1], SYNCD_QUEUE, id));
	CHECK(fails_wait(&f, SYNCD_FLUSH_TRIES + 2, 0));
	CHECK(!chmod(path, 0660));
	CHECK(fails_wait(&f, SYNCD_FLUSH_TRIES + 2, 1));
	usleep(300000); /* likewise: no second flush, no more failures */
	int failed2, ok2;
	fails_get(&f, &failed2, &ok2);
	CHECK(ok2 == 1 && failed2 < failed + SYNCD_FLUSH_TRIES);

	close(fds[1]);
	CHECK(!pthread_join(th, NULL) && run.ret == 0);
	close(fds[0]);
}

static void test_corrupt(void){
	lg_t *l = lg_new();
	CHECK(!lg_set_dir(l, dir));
	char id[LG_JOB_ID_MAX + 1], path[512];
	CHECK(!t_job_create(l, NULL, NULL, NULL, NULL, id));
	CHECK(!lg_job_path(l, path, sizeof path, id));
	int fd = open(path, O_WRONLY | O_TRUNC);
	CHECK(fd >= 0);
	unsigned char junk[8192];
	memset(junk, 0xA5, sizeof junk);
	CHECK(write(fd, junk, sizeof junk) == (ssize_t)sizeof junk);
	close(fd);
	lg_graph_t g = NULL;
	int r = lg_job_open(l, id, 0, NULL, NULL, &g);
	CHECK(r != 0 && !g);
	lg_err_t e = lg_last_error(l, NULL);
	CHECK(e == LG_E_CORRUPT || e == LG_E_VERSION);
	/* and through the request API */
	lg_args_t a = { .id = id };
	lg_req_t *req = lg_req(l, LG_OP_JOB_INFO, &a, NULL, 0);
	CHECK(req);
	e = lg_req_status(req);
	CHECK(e == LG_E_CORRUPT || e == LG_E_VERSION);
	lg_req_free(req);
	lg_free(l);
}

int main(void){
	t_tmpdir(dir);
	jl = lg_new();
	CHECK(!lg_set_dir(jl, dir));
	test_protocol();
	test_frame();
	test_scan();
	test_queue();
	test_queue_retry();
	test_process();
	test_drain();
	test_index_token();
	test_flush_retry();
	test_corrupt();
	lg_free(jl);
	t_rmtree(dir);
	puts("syncd ok");
	return 0;
}
