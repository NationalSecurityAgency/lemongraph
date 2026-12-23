/* adapter claim: highest priority first, jobs at a level take turns, changes apply on the next claim. */
#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>

#include "req.h"
#include "value.h"
#include "check.h"
#include "tmphelp.h"
#include "jsonhelp.h"


static lg_t *lg;
static char dir[64];
static char out[4096], tag[128];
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
	static uint8_t bin[4096];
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

static void make(id_t_ id, int pri){
	char body[256];
	snprintf(body, sizeof body, "{\"adapters\":{\"A\":{\"query\":\"n(type='foo')\"}},\"config\":{\"enabled\":true,\"priority\":%d},"
	         "\"nodes\":[{\"type\":\"foo\",\"value\":\"%u\"}]}", pri, serial++);
	CHECK(LG_OK == call(LG_OP_JOB_CREATE, (lg_args_t){ 0 }, body));
	t_id_of(out, id);
}

// new open work for A in the job
static void refill(const char *id){
	char body[128];
	snprintf(body, sizeof body, "{\"config\":{\"enabled\":true},\"nodes\":[{\"type\":\"foo\",\"value\":\"%u\"}]}", serial++);
	CHECK(LG_OK == call(LG_OP_JOB_POST, (lg_args_t){ .id = id }, body));
}

static void config(const char *id, const char *json){
	CHECK(LG_OK == call(LG_OP_JOB_SETTINGS_POST, (lg_args_t){ .id = id }, json));
}

// claims for A, finishes the task, and returns the job claimed (NULL: nothing to claim)
static const char *claim(id_t_ job){
	CHECK(LG_OK == call(LG_OP_ADAPTER_CLAIM, (lg_args_t){ .adapter = "A", .timeout_us = 1000000 }, NULL));
	if(!tag[0])
		return NULL;
	memcpy(job, tag, LG_JOB_ID_MAX);
	job[LG_JOB_ID_MAX] = 0;
	CHECK(LG_OK == call(LG_OP_TASK_POST, (lg_args_t){ .id = job, .adapter = "A", .task = tag + LG_JOB_ID_MAX + 1 }, "{\"state\":\"done\"}"));
	return job;
}

static int cmp_id(const void *a, const void *b){ return strcmp(a, b); }

static void run(int blocked){
	snprintf(dir, sizeof dir, "/tmp/lg-claim-XXXXXX");
	t_tmpdir(dir);
	if(blocked){ /* the index path is a directory: every claim scans */
		char p[96];
		snprintf(p, sizeof p, "%s/.index.db", dir);
		CHECK(0 == mkdir(p, 0700));
	}
	lg = lg_new();
	CHECK(!lg_set_dir(lg, dir));
	id_t_ j[3], hi, lo, got;
	CHECK(!claim(got)); /* an empty directory has nothing to claim */
	for(int i = 0; i < 3; i++)
		make(j[i], 100);
	make(lo, 10);
	/* each job's first task, in priority order */
	for(int i = 0; i < 3; i++)
		CHECK(claim(got) && strcmp(got, lo));
	CHECK(claim(got) && !strcmp(got, lo));
	CHECK(!claim(got));

	/* equal priorities take turns: each claim goes to the job after the one before it (the rotation is remembered by
	 * the index; a scan cannot, so it always starts over at the lowest ID) */
	qsort(j, 3, sizeof j[0], cmp_id);
	for(int i = 0; i < 3; i++)
		refill(j[i]);
	int prev = -1;
	for(int n = 0; n < 9; n++){
		CHECK(claim(got));
		int at = -1;
		for(int i = 0; i < 3; i++)
			if(!strcmp(got, j[i]))
				at = i;
		CHECK(at >= 0);
		CHECK(blocked ? at == 0 : prev < 0 || at == (prev + 1) % 3);
		prev = at;
		if(n == 4 && !blocked){ /* the rotation outlives the context */
			lg_free(lg);
			lg = lg_new();
			CHECK(!lg_set_dir(lg, dir));
		}
		refill(got);
	}
	while(claim(got))
		;

	/* a fresh drain: the lower level is only reached when nothing above has work */
	for(int i = 0; i < 3; i++)
		refill(j[i]);
	refill(lo);
	for(int i = 0; i < 3; i++){
		CHECK(claim(got));
		CHECK(strcmp(got, lo));
	}
	CHECK(claim(got) && !strcmp(got, lo));
	CHECK(!claim(got));

	/* a job with higher priority is claimed first, every time it has work */
	make(hi, 200);
	for(int i = 0; i < 3; i++){
		if(i)
			refill(hi); /* make() left it one task */
		for(int k = 0; k < 3; k++)
			refill(j[k]);
		CHECK(claim(got) && !strcmp(got, hi));
		CHECK(claim(got) && strcmp(got, hi));
		while(claim(got))
			;
	}

	/* priority changes take effect at the next claim, up and down */
	for(int k = 0; k < 3; k++)
		refill(j[k]);
	refill(hi);
	config(j[1], "{\"priority\":255}");
	CHECK(claim(got) && !strcmp(got, j[1]));
	config(hi, "{\"priority\":0}");
	for(int k = 0; k < 2; k++)
		CHECK(claim(got) && strcmp(got, hi));
	CHECK(claim(got) && !strcmp(got, hi));
	CHECK(!claim(got));

	/* disabled jobs are not claimed; enabling puts them back */
	for(int k = 0; k < 3; k++)
		refill(j[k]);
	config(j[0], "{\"enabled\":false}");
	for(int k = 0; k < 2; k++)
		CHECK(claim(got) && strcmp(got, j[0]));
	CHECK(!claim(got));
	config(j[0], "{\"enabled\":true}");
	CHECK(claim(got) && !strcmp(got, j[0]));

	/* a deleted job is skipped cleanly, including the one the rotation remembers */
	refill(j[0]);
	refill(j[1]);
	refill(j[2]);
	CHECK(claim(got));
	char last[LG_JOB_ID_MAX + 1];
	memcpy(last, got, sizeof last);
	CHECK(LG_OK == call(LG_OP_JOB_DELETE, (lg_args_t){ .id = last }, NULL));
	for(int k = 0; k < 2; k++)
		CHECK(claim(got) && strcmp(got, last));
	CHECK(!claim(got));

	lg_free(lg);
	t_rmtree(dir);
}

int main(void){
	run(0);
	run(1);
	puts("ok");
	return 0;
}
