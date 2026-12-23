/* request API: job lifecycle through lg_req. */
#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#include "job.h"
#include "opnhelp.h"
#include "req.h"
#include "value.h"
#include "check.h"
#include "tmphelp.h"
#include "jobhelp.h"
#include "jsonhelp.h"


#ifdef __SANITIZE_ADDRESS__
// the stalled-reader test relies on this to see a stack local used after its frame returned
const char *__asan_default_options(void){ return "detect_stack_use_after_return=1"; }
#endif

static lg_t *lg;
static char out[8192];
static uint64_t g_pos;
static int g_more;
static size_t g_total;
static char g_cursor[1024];

// runs a request with a JSON body; returns the status, answer (as JSON) in out
static lg_err_t call(lg_op_t op, const lg_args_t *a, const char *json){
	uint8_t *b = NULL;
	size_t n = 0;
	if(json)
		CHECK(0 == lg_value_encode(NULL, json, strlen(json), &b, &n));
	lg_req_t *r = lg_req(lg, op, a, b, n);
	lg_mem_free(b);
	CHECK(r);
	lg_err_t st = lg_req_status(r);
	static uint8_t bin[8192];
	size_t got = 0;
	ssize_t k;
	/* pull in tiny pieces to exercise the cursor */
	while((k = lg_req_read(r, bin + got, got + 7 < sizeof bin ? 7 : sizeof bin - got)) > 0)
		got += (size_t)k;
	CHECK(k == 0);
	out[0] = 0;
	if(got){
		char *j = t_json_of(bin, got);
		size_t jn = strlen(j);
		CHECK(jn < sizeof out);
		memcpy(out, j, jn + 1);
		lg_mem_free(j);
	}
	CHECK(lg_req_read(r, bin, sizeof bin) == 0);
	g_pos = lg_req_pos(r);
	g_more = lg_req_more(r);
	g_total = lg_req_total(r);
	snprintf(g_cursor, sizeof g_cursor, "%s", lg_req_cursor(r));
	lg_req_free(r);
	return st;
}

// the "pos" of a delta's header
static uint64_t header_pos(void){
	const char *p = strstr(out, "\"pos\":");
	CHECK(p);
	return strtoull(p + 6, NULL, 10);
}

// out ends with tail
static int ends_with(const char *tail){
	const size_t n = strlen(out), t = strlen(tail);
	return n >= t && !strcmp(out + n - t, tail);
}

// a query answer with no chains: the header record, whose pos lg_req_pos mirrors, then (checkpoints and) the trailer
static int head_only(void){
	return !strncmp(out, "[{\"pos\":", 8) && t_chains(out) == 0 && header_pos() == g_pos && ends_with(",{\"end\":{\"chains\":0}}]");
}

// a query whose answer starts and then ends early: the stream still ends cleanly, past its first 64 KB piece, with an
// error trailer whose LIMIT message names the option
static int error_trailer(const lg_args_t *a, const char *option){
	buf_t b;
	CHECK(LG_OK == t_run(lg, LG_OP_JOB_QUERY, a, NULL, 0, &b, 8192, NULL));
	char *j = t_json_of(b.p, b.n);
	const char *end = strstr(j, ",{\"end\":{\"chains\":");
	const int ok = b.n >= 64 * 1024 && end && strstr(end, ",\"error\":\"LIMIT\",\"message\":\"") && strstr(end, option) && !strstr(end, "\"more\"");
	lg_mem_free(j);
	free(b.p);
	return ok;
}

static size_t count_of(const char *needle){
	size_t n = 0;
	for(const char *c = out; (c = strstr(c, needle)); c++)
		n++;
	return n;
}

static int clock_calls;
static int64_t step_clock(void *ud){ (void)ud; return 1000000 + (int64_t)clock_calls++ * 1000; }

int main(void){
	char dir[] = "/tmp/lg-req-XXXXXX";
	t_tmpdir(dir);
	lg = lg_new();
	CHECK(!lg_set_dir(lg, dir));
	lg_args_t a = { 0 };
	char id[LG_JOB_ID_MAX + 1], copy[LG_JOB_ID_MAX + 1];

	CHECK(LG_OK == call(LG_OP_JOB_LIST, &a, NULL));
	CHECK_STR(out, "[]");
	{ /* a context with no job directory refuses every request */
		lg_t *bare = lg_new();
		lg_req_t *r = lg_req(bare, LG_OP_JOB_LIST, &a, NULL, 0);
		CHECK(r && LG_E_BAD_ARG == lg_req_status(r));
		lg_req_free(r);
		lg_free(bare);
	}

	/* every operation on one job refuses a request with no job id, and nothing is written */
	{
		static const lg_op_t named[] = { LG_OP_JOB_POST, LG_OP_JOB_DATA, LG_OP_JOB_META_POST, LG_OP_JOB_SETTINGS_POST, LG_OP_JOB_IMPORT,
		                                 LG_OP_JOB_CLONE, LG_OP_JOB_DELETE, LG_OP_JOB_DELTA, LG_OP_JOB_INFO, LG_OP_JOB_GET,
		                                 LG_OP_JOB_DUMP, LG_OP_JOB_EXPORT, LG_OP_JOB_QUERY, LG_OP_TASK_LIST, LG_OP_TASK_POST,
		                                 LG_OP_ADAPTERS_GET, LG_OP_JOB_INJECT, LG_OP_AUDIT, LG_OP_CLAIMS, LG_OP_JOB_WRITES, LG_OP_PROVENANCE };
		for(size_t i = 0; i < sizeof named / sizeof *named; i++){
			CHECK(LG_E_BAD_ARG == call(named[i], &a, "{}"));
			CHECK(out[0] == 0);
		}
		CHECK(LG_OK == call(LG_OP_JOB_LIST, &a, NULL));
		CHECK_STR(out, "[]");
	}

	/* create with an empty body, then with a malformed one */
	CHECK(LG_E_BAD_ARG == call(LG_OP_JOB_CREATE, &a, "[1]"));
	CHECK(LG_OK == call(LG_OP_JOB_CREATE, &a, "{\"config\":{\"enabled\":true,\"roles\":{\"alice\":[\"r\"]}},\"nodes\":[{\"type\":\"t\",\"value\":\"a\",\"$depth\":0}]}"));
	t_id_of(out, id);
	a.id = id;
	CHECK(LG_OK == call(LG_OP_JOB_LIST, &a, NULL));
	char want[1100];
	snprintf(want, sizeof want, "[\"%s\"]", id);
	CHECK_STR(out, want);

	/* post */
	CHECK(LG_OK == call(LG_OP_JOB_POST, &a, "{\"nodes\":[{\"type\":\"t\",\"value\":\"x\"}]}"));
	CHECK(!strncmp(out, "{\"pos\":", 7) && !strchr(out, ',') && header_pos() == t_next_txn(lg, id));
	CHECK(LG_OK == call(LG_OP_JOB_POST, &a, "{\"nodes\":[{\"type\":\"t\",\"value\":\"b\"}]}"));
	CHECK(!strncmp(out, "{\"pos\":", 7) && header_pos() == t_next_txn(lg, id));
	CHECK(LG_E_BAD_ARG == call(LG_OP_JOB_POST, &a, "{\"nodes\":5}"));
	CHECK(LG_E_BAD_ARG == call(LG_OP_JOB_POST, &a, "{\"nodes\":[{\"$ID\":999999,\"k\":1}]}"));
	CHECK(LG_E_NOT_FOUND == call(LG_OP_JOB_POST, &(lg_args_t){ .id = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa" }, "{}"));

	/* access */
	const void *r[1] = { "r" };
	size_t rl[1] = { 1 };
	lg_creds_t alice = { "alice", 5, r, rl, 1 }, mallory = { "mallory", 7, r, rl, 1 };
	lg_args_t am = { .id = id, .creds = &mallory }, aa = { .id = id, .creds = &alice };
	CHECK(LG_E_NOT_FOUND == call(LG_OP_JOB_POST, &am, "{}"));
	CHECK(LG_E_NOT_FOUND == call(LG_OP_JOB_CLONE, &am, NULL));
	CHECK(LG_E_NOT_FOUND == call(LG_OP_JOB_DELETE, &am, NULL));
	CHECK(LG_OK == call(LG_OP_JOB_POST, &aa, "{}"));

	/* delta: header then items; denied is not found; no body */
	{
		lg_args_t dm = { .id = id, .creds = &mallory };
		CHECK(LG_E_NOT_FOUND == call(LG_OP_JOB_DELTA, &dm, NULL));
		CHECK(out[0] == 0);
		CHECK(LG_E_NOT_FOUND == call(LG_OP_JOB_DELTA, &(lg_args_t){ .id = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa" }, NULL));
		CHECK(LG_E_BAD_ARG == call(LG_OP_JOB_DELTA, &(lg_args_t){ 0 }, NULL));

		CHECK(LG_OK == call(LG_OP_JOB_DELTA, &aa, NULL));
		snprintf(want, sizeof want, "[{\"job\":\"%s\",\"pos\":", id);
		CHECK(!strncmp(out, want, strlen(want)));
		CHECK(strstr(out, "\"enabled\":true,\"paused\":false,\"priority\":100,\"created\":\"20") && !strstr(out, "\"epoch\""));
		CHECK(strstr(out, "\"nodes\":3,\"edges\":0"));
		CHECK(!strstr(out, "\"more\"") && !strstr(out, "\"reset\""));
		CHECK(strstr(out, "[1,{\"$ID\":3,\"type\":\"t\",\"value\":\"a\",\"$depth\":0") && strstr(out, "\"value\":\"x\""));
		CHECK(!strstr(out, "roles") && !strstr(out, "\"config\"") && out[0] == '[' && out[strlen(out) - 1] == ']');

		/* positions are txn ids: the header's pos is the next txn id, 0 and 1 both start at the first txn, and a page
		 * of any size ends on a txn boundary, so a cursor from the header resumes without a gap or a repeat */
		const uint64_t end = t_next_txn(lg, id);
		CHECK(LG_OK == call(LG_OP_JOB_DELTA, &aa, NULL));
		CHECK(header_pos() == end);
		const size_t items = count_of("\"$ID\"");
		char whole[sizeof out];
		memcpy(whole, out, sizeof out);
		lg_args_t pg = aa;
		pg.pos = 1;
		CHECK(LG_OK == call(LG_OP_JOB_DELTA, &pg, NULL) && !strcmp(out, whole));
		pg.pos = 0;
		pg.limit = 1;
		uint64_t prev = 1;
		size_t pages = 0, seen = 0;
		for(;;){
			CHECK(LG_OK == call(LG_OP_JOB_DELTA, &pg, NULL));
			pg.pos = header_pos();
			CHECK(pg.pos >= prev && pg.pos <= end);
			seen += count_of("\"$ID\"");
			if(!strstr(out, "\"more\":true"))
				break;
			CHECK(pg.pos > prev && pg.pos < end && ++pages < 100);
			prev = pg.pos;
		}
		CHECK(pages >= 2 && pg.pos == end && seen == items);
		/* a position past the end is the end: the header only, the cursor at the next txn id */
		pg.pos = 1000000;
		pg.limit = 0;
		CHECK(LG_OK == call(LG_OP_JOB_DELTA, &pg, NULL));
		CHECK(strchr(out, '}') && out[strlen(out) - 2] == '}' && !strstr(out, "[1,") && header_pos() == end);
	}

	/* writes: a header {pos[,more]} then one record per log entry; denied is not found; a page ends on a txn boundary and the
	 * header's pos resumes it; `to` bounds the range */
	{
		lg_args_t dm = { .id = id, .creds = &mallory };
		CHECK(LG_E_NOT_FOUND == call(LG_OP_JOB_WRITES, &dm, NULL));
		CHECK(out[0] == 0);
		const uint64_t end = t_next_txn(lg, id);
		lg_args_t wr = aa;
		CHECK(LG_OK == call(LG_OP_JOB_WRITES, &wr, NULL));
		snprintf(want, sizeof want, "[{\"pos\":%llu},{\"$txn\":1,\"$op\":\"add\",\"$kind\":\"node\"", (unsigned long long)end);
		CHECK(!strncmp(out, want, strlen(want)) && !strstr(out, "\"more\""));
		const size_t records = count_of("\"$txn\"");
		CHECK(records >= 3);
		char whole[sizeof out];
		memcpy(whole, out, sizeof out);
		wr.pos = 1;
		CHECK(LG_OK == call(LG_OP_JOB_WRITES, &wr, NULL) && !strcmp(out, whole));
		wr.pos = 0;
		wr.limit = 1;
		size_t seen = 0, pages = 0;
		for(;;){
			CHECK(LG_OK == call(LG_OP_JOB_WRITES, &wr, NULL));
			wr.pos = header_pos();
			seen += count_of("\"$txn\"");
			if(!strstr(out, "\"more\":true"))
				break;
			CHECK(++pages < 100);
		}
		CHECK(pages >= 1 && wr.pos == end && seen == records);
		wr = aa;
		wr.to = 2;
		CHECK(LG_OK == call(LG_OP_JOB_WRITES, &wr, NULL));
		CHECK(header_pos() == 2 && !strstr(out, "\"$txn\":2"));
		wr.pos = 1000000;
		wr.to = 0;
		CHECK(LG_OK == call(LG_OP_JOB_WRITES, &wr, NULL));
		snprintf(want, sizeof want, "[{\"pos\":%llu}]", (unsigned long long)end);
		CHECK_STR(out, want);
	}

	/* if_pos: a write that applies only if nothing has committed since the position a read gave */
	{
		char cid[LG_JOB_ID_MAX + 1];
		CHECK(LG_OK == call(LG_OP_JOB_CREATE, &(lg_args_t){ 0 }, "{\"config\":{\"enabled\":true},\"nodes\":[{\"type\":\"t\",\"value\":\"a\"}]}"));
		t_id_of(out, cid);
		lg_args_t w = { .id = cid };
		uint64_t pos = t_next_txn(lg, cid);
		w.if_pos = pos;
		CHECK(LG_OK == call(LG_OP_JOB_POST, &w, "{\"nodes\":[{\"type\":\"t\",\"value\":\"cas\",\"n\":1}]}"));
		CHECK(t_next_txn(lg, cid) == pos + 1);
		/* the same position again is stale, and the body writes nothing, however it is posted */
		CHECK(LG_E_CONFLICT == call(LG_OP_JOB_POST, &w, "{\"nodes\":[{\"type\":\"t\",\"value\":\"cas2\"}]}"));
		CHECK(t_next_txn(lg, cid) == pos + 1);
		const char *m = "";
		lg_last_error(lg, &m);
		snprintf(want, sizeof want, "job moved: position is %llu, expected %llu", (unsigned long long)pos + 1, (unsigned long long)pos);
		CHECK(strstr(m, want));
		CHECK(LG_E_CONFLICT == call(LG_OP_JOB_DATA, &w, "{\"nodes\":[{\"type\":\"t\",\"value\":\"cas2\"}]}"));
		CHECK(LG_E_CONFLICT == call(LG_OP_JOB_META_POST, &w, "{\"k\":1}"));
		CHECK(LG_E_CONFLICT == call(LG_OP_JOB_SETTINGS_POST, &w, "{\"priority\":7}"));
		CHECK(LG_OK == call(LG_OP_JOB_INFO, &w, NULL) && strstr(out, "\"nodes\":2"));
		/* a position past the end is as stale as one behind it; 0 is unconditional */
		w.if_pos = pos + 100;
		CHECK(LG_E_CONFLICT == call(LG_OP_JOB_POST, &w, "{}"));
		w.if_pos = 0;
		CHECK(LG_OK == call(LG_OP_JOB_POST, &w, "{\"nodes\":[{\"type\":\"t\",\"value\":\"cas\",\"n\":2}]}"));
		/* the other three writes are conditional the same way, and each moves the position */
		pos = t_next_txn(lg, cid);
		w.if_pos = pos;
		CHECK(LG_OK == call(LG_OP_JOB_META_POST, &w, "{\"k\":1}"));
		CHECK(t_next_txn(lg, cid) == pos + 1);
		w.if_pos = pos + 1;
		CHECK(LG_OK == call(LG_OP_JOB_SETTINGS_POST, &w, "{\"priority\":7}"));
		w.if_pos = pos + 2;
		CHECK(LG_OK == call(LG_OP_JOB_DATA, &w, "{\"nodes\":[{\"type\":\"t\",\"value\":\"cas\",\"n\":3}]}"));
		/* a write that changes nothing does not move it */
		pos = t_next_txn(lg, cid);
		CHECK(LG_OK == call(LG_OP_JOB_DATA, &(lg_args_t){ .id = cid }, "{\"nodes\":[{\"type\":\"t\",\"value\":\"cas\",\"n\":3}]}"));
		CHECK(t_next_txn(lg, cid) == pos);
		/* flows and tasks are outside it: configuring an adapter, claiming and finishing a task leave a reader's position good */
		CHECK(LG_OK == call(LG_OP_JOB_POST, &(lg_args_t){ .id = cid }, "{\"adapters\":{\"A\":{\"query\":\"n(type='t')\"}},\"nodes\":[{\"type\":\"t\",\"value\":\"cas-claim\"}]}"));
		pos = t_next_txn(lg, cid);
		lg_args_t cl = { .adapter = "A", .timeout_us = 60000000 };
		CHECK(LG_OK == call(LG_OP_ADAPTER_CLAIM, &cl, NULL) && strstr(out, "\"value\""));
		CHECK(t_next_txn(lg, cid) == pos);
		w.if_pos = pos;
		CHECK(LG_OK == call(LG_OP_JOB_DATA, &w, "{\"nodes\":[{\"type\":\"t\",\"value\":\"cas\",\"n\":4}]}"));
		CHECK(LG_OK == call(LG_OP_JOB_DELETE, &w, NULL));
	}

	/* info / get */
	{
		CHECK(LG_OK == call(LG_OP_JOB_INFO, &aa, NULL));
		CHECK(strstr(out, "\"nodes\":3,\"edges\":0,\"boundary\":") && strstr(out, "\"created\":\"20") && strstr(out, "\"modified\":\"20"));
		CHECK(LG_OK == call(LG_OP_JOB_GET, &aa, NULL));
		CHECK(strstr(out, "\"nodes\":[{\"$ID\":") && strstr(out, "\"edges\":[]") && strstr(out, "\"meta\":{\"$updateID\":0}") && !strstr(out, "\"config\"") && !strstr(out, "roles"));
		CHECK(LG_E_NOT_FOUND == call(LG_OP_JOB_GET, &am, NULL));
		CHECK(LG_E_NOT_FOUND == call(LG_OP_JOB_INFO, &am, NULL));
		CHECK(LG_E_BAD_ARG == call(LG_OP_JOB_GET, &a, NULL) || a.id);
		lg_args_t fl = { .creds = &mallory };
		CHECK(LG_OK == call(LG_OP_JOB_LIST, &fl, NULL));
		CHECK_STR(out, "[]");
		fl.creds = &alice;
		CHECK(LG_OK == call(LG_OP_JOB_LIST, &fl, NULL));
		CHECK(strstr(out, id));
		fl.creds = NULL;
		fl.enabled = LG_ENABLED_ONLY;
		CHECK(LG_OK == call(LG_OP_JOB_LIST, &fl, NULL));
		CHECK(strstr(out, id));
		fl.enabled = LG_ENABLED_DISABLED;
		CHECK(LG_OK == call(LG_OP_JOB_LIST, &fl, NULL));
		CHECK_STR(out, "[]");

		/* summary: the same ids with their counts and flags, scoped like the plain list */
		lg_args_t sm = { .summary = 1 };
		CHECK(LG_OK == call(LG_OP_JOB_LIST, &sm, NULL));
		CHECK(strstr(out, id) && strstr(out, "\"nodes\":3,\"edges\":0,\"boundary\":") && strstr(out, "\"size\":") &&
		      strstr(out, "\"enabled\":true,\"paused\":false,\"priority\":100}") && strstr(out, "\"created\":\"20") && out[0] == '[' && out[1] == '{');
		CHECK(g_total == 1 && !g_more && !strncmp(out, "[{\"total\":1},{", 14));
		sm.creds = &mallory;
		CHECK(LG_OK == call(LG_OP_JOB_LIST, &sm, NULL));
		CHECK_STR(out, "[{\"total\":0}]");
		CHECK(g_total == 0);
		sm.creds = &alice;
		CHECK(LG_OK == call(LG_OP_JOB_LIST, &sm, NULL));
		CHECK(strstr(out, id) && g_total == 1);
		sm.creds = NULL;
		sm.enabled = LG_ENABLED_DISABLED;
		CHECK(LG_OK == call(LG_OP_JOB_LIST, &sm, NULL));
		CHECK_STR(out, "[{\"total\":0}]");
		CHECK(g_total == 0 && !g_more);
	}

	/* meta, config and data routes */
	{
		CHECK(LG_OK == call(LG_OP_JOB_META_GET, &aa, NULL));
		CHECK_STR(out, "{\"$updateID\":0}"); /* never written */
		CHECK(LG_OK == call(LG_OP_JOB_META_POST, &aa, "{\"title\":\"t\",\"tags\":[\"a\"]}"));
		CHECK(!strncmp(out, "{\"pos\":", 7) && header_pos() == t_next_txn(lg, aa.id));
		/* an equal-value write commits nothing: the same position comes back */
		uint64_t mpos = header_pos();
		CHECK(LG_OK == call(LG_OP_JOB_META_POST, &aa, "{\"title\":\"t\"}"));
		CHECK(header_pos() == mpos);
		CHECK(LG_OK == call(LG_OP_JOB_META_POST, &aa, "{\"tags\":[\"b\"]}"));
		CHECK(LG_OK == call(LG_OP_JOB_META_GET, &aa, NULL));
		CHECK(!strncmp(out, "{\"$updateID\":", 13) && strstr(out, "\"$last_modified\":\"20") && strstr(out, "\"title\":\"t\",\"tags\":[\"a\",\"b\"]}"));
		CHECK(LG_E_BAD_ARG == call(LG_OP_JOB_META_POST, &aa, "[1]"));
		CHECK(LG_E_NOT_FOUND == call(LG_OP_JOB_META_GET, &am, NULL));
		CHECK(LG_E_NOT_FOUND == call(LG_OP_JOB_META_POST, &am, "{}"));
		CHECK(LG_OK == call(LG_OP_JOB_SETTINGS_GET, &aa, NULL));
		CHECK(!strncmp(out, "{\"$updateID\":", 13) && strstr(out, "\"$last_modified\":\"20") && strstr(out, "\"enabled\":true,\"priority\":100,\"paused\":false,\"audit\":true,\"roles\":{\"alice\":[\"r\"]}}"));
		CHECK(LG_OK == call(LG_OP_JOB_SETTINGS_POST, &aa, "{\"priority\":5,\"knob\":{\"x\":1}}"));
		CHECK(LG_OK == call(LG_OP_JOB_SETTINGS_GET, &aa, NULL));
		CHECK(!strncmp(out, "{\"$updateID\":", 13) && strstr(out, "\"$last_modified\":\"20") && strstr(out, "\"enabled\":true,\"priority\":5,\"paused\":false,\"audit\":true,\"roles\":{\"alice\":[\"r\"]},\"knob\":{\"x\":1}}"));
		/* the user's pause: its own op takes only {"paused": bool}; config shows it beside enabled */
		CHECK(LG_E_BAD_ARG == call(LG_OP_JOB_PAUSED_POST, &aa, "{\"paused\":1}"));
		CHECK(LG_E_BAD_ARG == call(LG_OP_JOB_PAUSED_POST, &aa, "{\"paused\":true,\"enabled\":true}"));
		CHECK(LG_E_BAD_ARG == call(LG_OP_JOB_PAUSED_POST, &aa, "{\"priority\":1}"));
		CHECK(LG_E_BAD_ARG == call(LG_OP_JOB_PAUSED_POST, &aa, "{}"));
		CHECK(LG_E_NOT_FOUND == call(LG_OP_JOB_PAUSED_POST, &am, "{\"paused\":true}"));
		CHECK(LG_OK == call(LG_OP_JOB_PAUSED_POST, &aa, "{\"paused\":true}"));
		CHECK(LG_OK == call(LG_OP_JOB_DELTA, &aa, NULL) && strstr(out, "\"enabled\":true,\"paused\":true,"));
		CHECK(LG_OK == call(LG_OP_JOB_PAUSED_POST, &aa, "{\"paused\":false}"));
		CHECK(LG_E_BAD_ARG == call(LG_OP_JOB_SETTINGS_POST, &aa, "{\"paused\":\"yes\"}"));
		CHECK(LG_E_BAD_ARG == call(LG_OP_JOB_SETTINGS_POST, &aa, "{\"enabled\":1}"));
		CHECK(LG_E_BAD_ARG == call(LG_OP_JOB_SETTINGS_POST, &aa, "{\"priority\":300}"));
		CHECK(LG_E_BAD_ARG == call(LG_OP_JOB_SETTINGS_POST, &aa, "{\"roles\":{\"x\":5}}"));
		CHECK(LG_E_NOT_FOUND == call(LG_OP_JOB_SETTINGS_GET, &am, NULL));
		CHECK(LG_E_NOT_FOUND == call(LG_OP_JOB_SETTINGS_POST, &am, "{}"));
		/* the header reports the stored enabled and priority */
		CHECK(LG_OK == call(LG_OP_JOB_DELTA, &aa, NULL));
		CHECK(strstr(out, "\"enabled\":true,\"paused\":false,\"priority\":5,"));
		/* data: graph members only */
		CHECK(LG_OK == call(LG_OP_JOB_DATA, &aa, "{\"nodes\":[{\"type\":\"t\",\"value\":\"d\"}]}"));
		CHECK(!strncmp(out, "{\"pos\":", 7) && header_pos() == t_next_txn(lg, aa.id));
		CHECK(LG_E_BAD_ARG == call(LG_OP_JOB_DATA, &aa, "{\"config\":{\"roles\":{\"alice\":[\"r\"],\"mallory\":[\"r\"]}}}"));
		CHECK(LG_E_BAD_ARG == call(LG_OP_JOB_DATA, &aa, "{\"meta\":{\"x\":1}}"));
		CHECK(LG_E_BAD_ARG == call(LG_OP_JOB_DATA, &aa, "{\"seed\":true,\"nodes\":[]}"));
		CHECK(LG_E_NOT_FOUND == call(LG_OP_JOB_DATA, &am, "{}"));
		CHECK(LG_OK == call(LG_OP_JOB_SETTINGS_POST, &aa, "{\"priority\":100}"));
	}

	/* clone: generated and chosen IDs */
	CHECK(LG_OK == call(LG_OP_JOB_CLONE, &(lg_args_t){ .id = id, .creds = &alice }, NULL));
	t_id_of(out, copy);
	CHECK(strcmp(copy, id));
	lg_args_t ac = { .id = id, .new_id = "cccccccc-cccc-4ccc-8ccc-cccccccccccc", .creds = &alice };
	CHECK(LG_OK == call(LG_OP_JOB_CLONE, &ac, NULL));
	CHECK_STR(out, "{\"job\":\"cccccccc-cccc-4ccc-8ccc-cccccccccccc\"}");
	CHECK(LG_E_EXISTS == call(LG_OP_JOB_CLONE, &ac, NULL));

	/* delete */
	lg_args_t dc = { .id = copy, .creds = &alice };
	CHECK(LG_OK == call(LG_OP_JOB_DELETE, &dc, NULL));
	CHECK_STR(out, "{}");
	CHECK(LG_E_NOT_FOUND == call(LG_OP_JOB_DELETE, &dc, NULL));
	CHECK(LG_E_NOT_FOUND == call(LG_OP_JOB_POST, &dc, "{}"));

	/* bulk delete (own directory) */
	{
		char bdir[] = "/tmp/lg-reqb-XXXXXX";
		t_tmpdir(bdir);
		CHECK(!lg_set_dir(lg, bdir));
		const void *rr[1] = { "r" };
		size_t rl[1] = { 1 };
		lg_creds_t al = { "alice", 5, rr, rl, 1 }, bo = { "bob", 3, rr, rl, 1 };
		lg_args_t b = { 0 };
		char ids[3][LG_JOB_ID_MAX + 1];
		for(int i = 0; i < 3; i++){
			CHECK(LG_OK == call(LG_OP_JOB_CREATE, &b, i < 2 ? "{\"config\":{\"roles\":{\"alice\":[\"r\"]}}}" : "{\"config\":{\"roles\":{\"bob\":[\"r\"]}}}"));
			t_id_of(out, ids[i]);
		}
		int64_t future = (int64_t)4102444800LL * 1000000, past = (int64_t)946684800LL * 1000000;
		b.when_mask = 0;
		CHECK(LG_E_BAD_ARG == call(LG_OP_JOB_DELETE_BULK, &b, NULL));
		b.when_mask = LG_WHEN_CREATED_AFTER;
		b.when[0] = future;
		CHECK(LG_OK == call(LG_OP_JOB_DELETE_BULK, &b, NULL));
		CHECK_STR(out, "{\"deleted\":[],\"count\":0,\"more\":false}");
		b.when_mask = LG_WHEN_CREATED_BEFORE | LG_WHEN_MODIFIED_AFTER;
		b.when[1] = future;
		b.when[2] = future;
		CHECK(LG_OK == call(LG_OP_JOB_DELETE_BULK, &b, NULL) && strstr(out, "\"count\":0"));
		b.when_mask = LG_WHEN_CREATED_BEFORE | LG_WHEN_CREATED_AFTER;
		b.when[0] = past;
		b.dry_run = 1;
		CHECK(LG_OK == call(LG_OP_JOB_DELETE_BULK, &b, NULL) && strstr(out, "\"count\":3"));
		b.limit = 2;
		CHECK(LG_OK == call(LG_OP_JOB_DELETE_BULK, &b, NULL) && strstr(out, "\"count\":2,\"more\":true"));
		b.limit = 3;
		CHECK(LG_OK == call(LG_OP_JOB_DELETE_BULK, &b, NULL) && strstr(out, "\"count\":3,\"more\":false"));
		b.limit = 0;
		b.creds = &al;
		CHECK(LG_OK == call(LG_OP_JOB_DELETE_BULK, &b, NULL) && strstr(out, "\"count\":2") && !strstr(out, ids[2]));
		b.dry_run = 0;
		CHECK(LG_OK == call(LG_OP_JOB_DELETE_BULK, &b, NULL) && strstr(out, "\"count\":2,\"more\":false"));
		b.creds = &bo;
		CHECK(LG_OK == call(LG_OP_JOB_DELETE_BULK, &b, NULL) && strstr(out, ids[2]));
		b.creds = NULL;
		CHECK(LG_OK == call(LG_OP_JOB_DELETE_BULK, &b, NULL) && strstr(out, "\"count\":0"));
		CHECK(!lg_set_dir(lg, dir));
		t_rmtree(bdir);
	}

	/* bulk query: one query over the jobs the list would show */
	{
		char kdir[] = "/tmp/lg-reqk-XXXXXX";
		t_tmpdir(kdir);
		CHECK(!lg_set_dir(lg, kdir));
		const void *rr[1] = { "r" };
		size_t rl[1] = { 1 };
		lg_creds_t al = { "alice", 5, rr, rl, 1 }, bo = { "bob", 3, rr, rl, 1 };
		lg_args_t k = { .query = "n(type='h')" };
		static const char *const body[4] = { /* 3, 1, 2 and 0 matches */
			"{\"chains\":[[{\"type\":\"h\",\"value\":\"a\"}],[{\"type\":\"h\",\"value\":\"b\"}],[{\"type\":\"h\",\"value\":\"c\"}]],\"meta\":{\"team\":\"a\"},\"config\":{\"roles\":{\"alice\":[\"r\"]}}}",
			"{\"chains\":[[{\"type\":\"h\",\"value\":\"a\"}]],\"meta\":{\"team\":\"a\"},\"config\":{\"roles\":{\"alice\":[\"r\"]}}}",
			"{\"chains\":[[{\"type\":\"h\",\"value\":\"a\"}],[{\"type\":\"h\",\"value\":\"b\"}]],\"meta\":{\"team\":\"b\"},\"config\":{\"roles\":{\"bob\":[\"r\"]}}}",
			"{\"chains\":[[{\"type\":\"z\",\"value\":\"a\"}]],\"meta\":{\"team\":\"b\"},\"config\":{\"roles\":{\"bob\":[\"r\"]}}}",
		};
		char ids[4][LG_JOB_ID_MAX + 1];
		for(int i = 0; i < 4; i++){
			CHECK(LG_OK == call(LG_OP_JOB_CREATE, &(lg_args_t){ 0 }, body[i]));
			t_id_of(out, ids[i]);
		}
		CHECK(LG_OK == call(LG_OP_JOBS_QUERY, &k, NULL));
		CHECK(!strncmp(out, "[{\"jobs\":4}", 11) && !g_more && !*g_cursor);
		CHECK(t_chains(out) == 6 && count_of("\"job\":\"") == 3 && !strstr(out, ids[3]));
		CHECK(LG_OK == call(LG_OP_JOBS_QUERY, &(lg_args_t){ 0 }, "{\"query\":\"n(type='h')\",\"limit\":10}"));
		CHECK(t_chains(out) == 6);
		CHECK(LG_E_BAD_ARG == call(LG_OP_JOBS_QUERY, &(lg_args_t){ 0 }, NULL));
		CHECK(LG_E_BAD_ARG == call(LG_OP_JOBS_QUERY, &(lg_args_t){ .query = "n()", .cursor = "not-a-job" }, NULL));
		CHECK(LG_E_PARSE == call(LG_OP_JOBS_QUERY, &(lg_args_t){ .query = "n(type=" }, NULL));

		/* a meta() gate selects by the job's meta, which each marker then carries unless it is hidden */
		{
			lg_args_t g = { .query = "meta(team='a'):n(type='h')" };
			CHECK(LG_OK == call(LG_OP_JOBS_QUERY, &g, NULL));
			CHECK(count_of("\"job\":\"") == 2 && count_of("\"meta\":{\"$updateID\":1,") == 2 && strstr(out, ids[0]) && strstr(out, ids[1]) && !strstr(out, ids[2]));
			CHECK(count_of("\"team\":\"a\"}") == 2 && !strstr(out, "roles") && !strstr(out, "\"config\""));
			g.query = "@meta(team='a'):n(type='h')";
			CHECK(LG_OK == call(LG_OP_JOBS_QUERY, &g, NULL));
			CHECK(count_of("\"job\":\"") == 2 && !strstr(out, "\"meta\"") && t_chains(out) == 4);
			g.query = "meta(team='b')"; /* a gate alone: one marker per job that holds, no chains, one toward the limit each */
			CHECK(LG_OK == call(LG_OP_JOBS_QUERY, &g, NULL));
			CHECK(count_of("\"job\":\"") == 2 && count_of("\"meta\":{") == 2 && strstr(out, ids[2]) && strstr(out, ids[3]) && t_chains(out) == 0);
			g.limit = 1;
			CHECK(LG_OK == call(LG_OP_JOBS_QUERY, &g, NULL));
			CHECK(count_of("\"job\":\"") == 1 && g_more && !strcmp(g_cursor, ids[2]));
			g.query = "meta(team='nobody'):n()";
			g.limit = 0;
			CHECK(LG_OK == call(LG_OP_JOBS_QUERY, &g, NULL));
			CHECK(!strncmp(out, "[{\"jobs\":4}]", 13) && !g_more);
			g.query = "@meta()";
			CHECK(LG_E_PARSE == call(LG_OP_JOBS_QUERY, &g, NULL));
		}

		/* scoped like the list: only the caller's jobs are searched */
		k.creds = &al;
		CHECK(LG_OK == call(LG_OP_JOBS_QUERY, &k, NULL));
		CHECK(!strncmp(out, "[{\"jobs\":2}", 11) && t_chains(out) == 4 && strstr(out, ids[0]) && strstr(out, ids[1]) && !strstr(out, ids[2]));
		k.creds = &bo;
		CHECK(LG_OK == call(LG_OP_JOBS_QUERY, &k, NULL));
		CHECK(!strncmp(out, "[{\"jobs\":2}", 11) && t_chains(out) == 2 && strstr(out, ids[2]) && !strstr(out, ids[0]));

		/* a first job with more matches than the limit is cut, and its marker says so */
		k.limit = 1;
		CHECK(LG_OK == call(LG_OP_JOBS_QUERY, &k, NULL));
		CHECK(t_chains(out) == 1 && strstr(out, ",\"more\":true}"));
		k.creds = NULL;

		/* pages end before a job that does not fit; the cursor continues after the last job searched */
		k.limit = 3;
		size_t chains = 0, markers = 0;
		int pages = 0;
		char seen[LG_JOB_ID_MAX + 1] = "";
		for(k.cursor = NULL; pages < 6; pages++){
			CHECK(LG_OK == call(LG_OP_JOBS_QUERY, &k, NULL));
			chains += t_chains(out);
			markers += count_of("\"job\":\"");
			CHECK(t_chains(out) <= 3);
			if(!g_more)
				break;
			CHECK(g_cursor[0] && strstr(out, g_cursor) && (!*seen || strcmp(seen, g_cursor) < 0));
			snprintf(seen, sizeof seen, "%.*s", LG_JOB_ID_MAX, g_cursor);
			k.cursor = seen;
		}
		CHECK(!g_more && chains == 6 && markers == 3 && pages >= 1 && pages <= 3);

		/* the selection filters apply: nothing was created in the future */
		k.limit = 0;
		k.cursor = NULL;
		k.when_mask = LG_WHEN_CREATED_AFTER;
		k.when[0] = (int64_t)4102444800LL * 1000000;
		CHECK(LG_OK == call(LG_OP_JOBS_QUERY, &k, NULL));
		CHECK_STR(out, "[{\"jobs\":0}]");
		CHECK(!lg_set_dir(lg, dir));
		t_rmtree(kdir);
	}

	/* adhoc query */
	{
		char qdir[] = "/tmp/lg-reqq-XXXXXX";
		t_tmpdir(qdir);
		CHECK(!lg_set_dir(lg, qdir));
		lg_args_t c = { 0 };
		CHECK(LG_OK == call(LG_OP_JOB_CREATE, &c, "{\"nodes\":[{\"type\":\"h\",\"value\":\"a\",\"w\":1},{\"type\":\"h\",\"value\":\"b\",\"w\":5},"
		                    "{\"type\":\"i\",\"value\":\"c\"}],\"edges\":[{\"type\":\"has\",\"$src\":{\"type\":\"h\",\"value\":\"a\"},\"$tgt\":{\"type\":\"i\",\"value\":\"c\"}}]}"));
		char qid[LG_JOB_ID_MAX + 1];
		t_id_of(out, qid);
		lg_args_t q = { .id = qid, .query = "n(type='h',w>2)" };
		CHECK(LG_OK == call(LG_OP_JOB_QUERY, &q, NULL));
		CHECK(strstr(out, "\"value\":\"b\"") && !strstr(out, "\"value\":\"a\"") && out[0] == '[' && out[1] == '{' && strstr(out, "},[{"));
		/* the body wins over args; "@" elements are left out of the chains */
		CHECK(LG_OK == call(LG_OP_JOB_QUERY, &q, "{\"query\":\"n(type='h')->@e()->n(type='i')\"}"));
		CHECK(strstr(out, "\"value\":\"a\"") && strstr(out, "\"value\":\"c\"") && !strstr(out, "\"$srcID\""));
		CHECK(LG_OK == call(LG_OP_JOB_QUERY, &q, "{\"query\":\"n()\",\"filter\":\"1(type='i')\"}"));
		CHECK(strstr(out, "\"value\":\"c\"") && !strstr(out, "\"value\":\"a\""));
		/* a limit: the trailer says more when it cut the answer */
		q.query = "n()";
		q.limit = 2;
		CHECK(LG_OK == call(LG_OP_JOB_QUERY, &q, NULL) && t_chains(out) == 2 && ends_with(",{\"end\":{\"chains\":2,\"more\":true}}]"));
		q.limit = 3;
		CHECK(LG_OK == call(LG_OP_JOB_QUERY, &q, NULL) && t_chains(out) == 3 && ends_with(",{\"end\":{\"chains\":3}}]"));
		q.limit = 0;
		CHECK(LG_OK == call(LG_OP_JOB_QUERY, &q, "{\"limit\":1}") && t_chains(out) == 1);
		CHECK(LG_OK == call(LG_OP_JOB_QUERY, &q, NULL) && t_chains(out) == 3 && !g_more && !*g_cursor);
		CHECK(LG_OK == call(LG_OP_JOB_QUERY, &(lg_args_t){ .id = qid, .query = "n(type='zzz')" }, NULL) && head_only());
		/* errors: parse offset, bad arguments, limits, access */
		uint64_t off = 0;
		CHECK(LG_E_PARSE == call(LG_OP_JOB_QUERY, &(lg_args_t){ .id = qid, .query = "n(type=" }, NULL));
		CHECK(out[0] == 0 && lg_last_error_offset(lg, &off) && off > 0);
		CHECK(LG_E_BAD_ARG == call(LG_OP_JOB_QUERY, &(lg_args_t){ .id = qid }, NULL));
		CHECK(LG_E_BAD_ARG == call(LG_OP_JOB_QUERY, &q, "{\"query\":5}"));
		CHECK(LG_E_BAD_ARG == call(LG_OP_JOB_QUERY, &q, "{\"limit\":\"x\"}"));
		CHECK(LG_E_BAD_ARG == call(LG_OP_JOB_QUERY, &q, "[]"));
		CHECK(LG_E_BAD_ARG == call(LG_OP_JOB_QUERY, &(lg_args_t){ .query = "n()" }, NULL));
		CHECK(LG_E_LIMIT == call(LG_OP_JOB_QUERY, &q, "{\"query\":\"n()->e()->n()->e()->n()->e()->n()->e()->n()->e()->n()->e()->n()->e()->n()->e()->n()->e()->n()->e()->n()->e()->n()->e()->n()->e()->n()->e()->n()->e()->n()->e()->n()->e()->n()->e()->n()->e()->n()->e()->n()->e()->n()->e()->n()->e()->n()->e()->n()->e()->n()->e()->n()->e()->n()->e()->n()->e()->n()->e()->n()->e()->n()->e()->n()->e()->n()->e()->n()->e()->n()->e()->n()->e()->n()->e()->n()\"}"));
		CHECK(LG_E_NOT_FOUND == call(LG_OP_JOB_QUERY, &(lg_args_t){ .id = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa", .query = "n()" }, NULL));
		/* streaming: each txn's new or changed matches, then a checkpoint; only what is new or changed comes back */
		{
			lg_args_t s = { .id = qid, .query = "n()", .stream = 1 };
			CHECK(LG_OK == call(LG_OP_JOB_QUERY, &s, NULL));
			const uint64_t p1 = g_pos;
			CHECK(p1 == 2 && p1 == t_next_txn(lg, qid)); /* a txn id, not a log id (the create put several records in its one txn) */
			CHECK(!strncmp(out, "[{\"pos\":2},[{", 13) && t_chains(out) == 3 && ends_with("}],{\"pos\":2},{\"end\":{\"chains\":3}}]"));
			/* a limit ends it at a checkpoint: the one txn is read whole, and at the window's end there is no more */
			s.limit = 2;
			CHECK(LG_OK == call(LG_OP_JOB_QUERY, &s, NULL) && t_chains(out) == 3 && ends_with(",{\"pos\":2},{\"end\":{\"chains\":3}}]"));
			/* caught up: nothing new */
			lg_args_t n = { .id = qid, .query = "n()", .stream = 1, .pos = p1 };
			CHECK(LG_OK == call(LG_OP_JOB_QUERY, &n, NULL) && head_only() && g_pos == p1);
			/* a new node, then a property change that makes an old node match */
			CHECK(LG_OK == call(LG_OP_JOB_POST, &(lg_args_t){ .id = qid }, "{\"nodes\":[{\"type\":\"h\",\"value\":\"d\"}]}"));
			CHECK(LG_OK == call(LG_OP_JOB_QUERY, &n, NULL) && strstr(out, "\"value\":\"d\"") && !strstr(out, "\"value\":\"a\"") && g_pos > p1);
			uint64_t p2 = g_pos;
			n.pos = p2;
			n.query = "n(type='h',w>2)";
			CHECK(LG_OK == call(LG_OP_JOB_QUERY, &n, NULL) && head_only());
			p2 = g_pos;
			n.pos = p2;
			CHECK(LG_OK == call(LG_OP_JOB_POST, &(lg_args_t){ .id = qid }, "{\"nodes\":[{\"type\":\"h\",\"value\":\"a\",\"w\":9}]}"));
			CHECK(LG_OK == call(LG_OP_JOB_QUERY, &n, NULL) && strstr(out, "\"value\":\"a\"") && !strstr(out, "\"value\":\"b\""));
			/* the whole stream: a checkpoint after each txn, one that matched nothing too (n() tests nothing a's w=9 changed),
			 * and a limit that ends it at the first checkpoint at or past it */
			s.limit = 0;
			CHECK(LG_OK == call(LG_OP_JOB_QUERY, &s, NULL) && t_chains(out) == 4 && strstr(out, "}],{\"pos\":2},[{")
			      && ends_with("}],{\"pos\":3},{\"pos\":4},{\"end\":{\"chains\":4}}]"));
			s.limit = 3;
			CHECK(LG_OK == call(LG_OP_JOB_QUERY, &s, NULL) && t_chains(out) == 3 && ends_with("}],{\"pos\":2},{\"end\":{\"chains\":3,\"more\":true}}]"));
			s.limit = 4;
			CHECK(LG_OK == call(LG_OP_JOB_QUERY, &s, NULL) && t_chains(out) == 4 && ends_with("}],{\"pos\":3},{\"end\":{\"chains\":4,\"more\":true}}]"));
			/* stop: adhoc as of a position (inclusive), before the later writes */
			lg_args_t at = { .id = qid, .query = "n(type='h')", .stop = p1 - 1 };
			CHECK(LG_OK == call(LG_OP_JOB_QUERY, &at, NULL) && !strstr(out, "\"value\":\"d\"") && strstr(out, "\"value\":\"b\""));
			at.stop = p1; /* inclusive: the txn that added d */
			CHECK(LG_OK == call(LG_OP_JOB_QUERY, &at, NULL) && strstr(out, "\"value\":\"d\""));
			at.stop = 0;
			CHECK(LG_OK == call(LG_OP_JOB_QUERY, &at, NULL) && strstr(out, "\"value\":\"d\""));
			/* a is w=1 until the last txn made it 9: it matches w>2 from that txn on */
			const uint64_t last = t_next_txn(lg, qid) - 1;
			CHECK(last == p1 + 1); /* d, then a */
			at = (lg_args_t){ .id = qid, .query = "n(type='h',w>2)", .stop = last - 1 };
			CHECK(LG_OK == call(LG_OP_JOB_QUERY, &at, NULL) && strstr(out, "\"value\":\"b\"") && !strstr(out, "\"value\":\"a\""));
			at.stop = last;
			CHECK(LG_OK == call(LG_OP_JOB_QUERY, &at, NULL) && strstr(out, "\"value\":\"b\"") && strstr(out, "\"value\":\"a\""));
			/* argument errors are not sticky */
			lg_args_t bad = (lg_args_t){ .id = qid, .query = "n()", .end = 1 };
			CHECK(LG_E_BAD_ARG == call(LG_OP_JOB_QUERY, &bad, NULL)); /* an end without stream */
			bad = (lg_args_t){ .id = qid, .query = "n()", .stream = 1, .stop = 5 };
			CHECK(LG_E_BAD_ARG == call(LG_OP_JOB_QUERY, &bad, NULL));
			bad = (lg_args_t){ .id = qid, .query = "n()", .stream = 1, .pos = 10, .end = 5 };
			CHECK(LG_E_BAD_ARG == call(LG_OP_JOB_QUERY, &bad, NULL));
			/* the end is a txn id: the next one is the whole stream, and one past it reads as far as there is */
			bad.pos = 0;
			bad.end = last + 2;
			CHECK(LG_OK == call(LG_OP_JOB_QUERY, &bad, NULL) && g_pos == last + 1 && strstr(out, "\"value\":\"d\""));
			bad.end = 1u << 30;
			CHECK(LG_OK == call(LG_OP_JOB_QUERY, &bad, NULL) && g_pos == last + 1 && strstr(out, "\"value\":\"d\""));
			bad.end = last + 1;
			CHECK(LG_OK == call(LG_OP_JOB_QUERY, &bad, NULL) && g_pos == last + 1 && strstr(out, "\"value\":\"d\""));
			bad.pos = last + 1;
			CHECK(LG_OK == call(LG_OP_JOB_QUERY, &bad, NULL) && head_only() && g_pos == last + 1);
			bad.pos = 0;
			bad.end = last; /* as of before the last txn: a's w=9 is not seen yet */
			bad.query = "n(w>2)";
			CHECK(LG_OK == call(LG_OP_JOB_QUERY, &bad, NULL) && g_pos == last && strstr(out, "\"value\":\"b\"") && !strstr(out, "\"value\":\"a\""));
		}
		CHECK(!lg_set_dir(lg, dir));
		t_rmtree(qdir);
	}

	/* adapter config and the task state filter */
	{
		char cdir[] = "/tmp/lg-req-cfg-XXXXXX";
		t_tmpdir(cdir);
		CHECK(!lg_set_dir(lg, cdir));
		lg_args_t c = { 0 };
		CHECK(LG_OK == call(LG_OP_JOB_CREATE, &c, "{\"adapters\":{\"A\":{\"query\":\"n()\",\"limit\":1}},\"nodes\":[{\"type\":\"t\",\"value\":\"a\"},{\"type\":\"t\",\"value\":\"b\"}]}"));
		char cid[LG_JOB_ID_MAX + 1];
		t_id_of(out, cid);
		c.id = cid;
		c.adapter = "A";
		CHECK(LG_OK == call(LG_OP_ADAPTER_GET, &c, NULL));
		CHECK(strstr(out, "\"query\":\"n()\",\"flows\":{\"n()\":{") && strstr(out, "\"enabled\":true") && strstr(out, "{\"$updateID\":1,"));
		c.adapter = "Z";
		CHECK(LG_E_NOT_FOUND == call(LG_OP_ADAPTER_GET, &c, NULL) && out[0] == 0);
		c.adapter = NULL;
		CHECK(LG_E_BAD_ARG == call(LG_OP_ADAPTER_GET, &c, NULL));

		/* partial update, then a new adapter tasks the existing graph */
		c.adapter = "A";
		CHECK(LG_OK == call(LG_OP_ADAPTER_POST, &c, "{\"timeout\":9}"));
		CHECK_STR(out, "{\"pos\":3}");
		CHECK(LG_OK == call(LG_OP_ADAPTER_GET, &c, NULL) && strstr(out, "\"timeout\":9") && strstr(out, "{\"$updateID\":2,"));
		/* a stale $updateID or if_pos is a conflict; posting a read back writes nothing */
		CHECK(LG_E_CONFLICT == call(LG_OP_ADAPTER_POST, &c, "{\"$updateID\":1,\"timeout\":8}"));
		CHECK(LG_E_CONFLICT == call(LG_OP_ADAPTER_POST, &(lg_args_t){ .id = cid, .adapter = "A", .if_pos = 2 }, "{\"timeout\":8}"));
		{
			static char back[sizeof out];
			CHECK(LG_OK == call(LG_OP_ADAPTER_GET, &c, NULL));
			memcpy(back, out, sizeof back);
			CHECK(LG_OK == call(LG_OP_ADAPTER_POST, &c, back));
			CHECK_STR(out, "{\"pos\":3}");
		}
		CHECK(LG_OK == call(LG_OP_ADAPTERS_POST, &c, "{\"B\":{\"query\":\"n(type='t')\",\"limit\":1,\"pos\":1}}"));
		CHECK(LG_OK == call(LG_OP_ADAPTERS_GET, &c, NULL) && strstr(out, "\"A\":{") && strstr(out, "\"B\":{"));
		CHECK(LG_OK == call(LG_OP_WORK, &(lg_args_t){ 0 }, NULL));
		CHECK_STR(out, "{\"A\":{\"n()\":{\"ready\":1,\"active\":0}},\"B\":{\"n(type='t')\":{\"ready\":1,\"active\":0}}}");
		CHECK(LG_OK == call(LG_OP_WORK, &(lg_args_t){ .adapter = "B" }, NULL));
		CHECK_STR(out, "{\"n(type='t')\":{\"ready\":1,\"active\":0}}");
		CHECK(LG_OK == call(LG_OP_WORK, &(lg_args_t){ .adapter = "Z" }, NULL));
		CHECK_STR(out, "{}");
		lg_creds_t who = { "alice", 5, NULL, NULL, 0 };
		CHECK(LG_E_BAD_ARG == call(LG_OP_WORK, &(lg_args_t){ .creds = &who }, NULL)); /* adapters see every job: not scoped */

		/* bad configs are argument errors; nothing is stored */
		CHECK(LG_E_BAD_ARG == call(LG_OP_ADAPTERS_POST, &c, "{\"C\":{\"query\":\"n()\"},\"D\":{}}"));
		CHECK(LG_E_BAD_ARG == call(LG_OP_ADAPTERS_POST, &c, "[]"));
		CHECK(LG_E_BAD_ARG == call(LG_OP_ADAPTER_POST, &c, "{\"query\":\"n(\"}"));
		CHECK(LG_E_BAD_ARG == call(LG_OP_ADAPTER_POST, &c, "{\"limit\":\"x\"}"));
		c.adapter = "C";
		CHECK(LG_E_NOT_FOUND == call(LG_OP_ADAPTER_GET, &c, NULL));
		c.adapter = NULL;
		CHECK(LG_E_NOT_FOUND == call(LG_OP_ADAPTERS_POST, &(lg_args_t){ .id = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa" }, "{}"));

		/* state filter: tasks are made when claimed; 4 claims make 4 active tasks, none done */
		CHECK(LG_OK == call(LG_OP_JOB_SETTINGS_POST, &c, "{\"enabled\":true}"));
		for(int i = 0; i < 4; i++)
			CHECK(LG_OK == call(LG_OP_ADAPTER_CLAIM, &(lg_args_t){ .adapter = i & 1 ? "B" : "A", .timeout_us = 60000000 }, NULL));
		c.adapter = NULL;
		c.states = (const char *const[]){ "active", NULL };
		CHECK(LG_OK == call(LG_OP_TASK_LIST, &c, NULL));
		size_t q = 0;
		for(const char *p = out; (p = strstr(p, "\"state\":\"active\"")); p++)
			q++;
		CHECK(q == 4);
		CHECK(!strncmp(out, "[{},{", 5) && !g_more && !*g_cursor);
		c.states = (const char *const[]){ "retry", NULL };
		CHECK(LG_OK == call(LG_OP_TASK_LIST, &c, NULL));
		CHECK_STR(out, "[{}]");
		c.states = (const char *const[]){ "done", "error", NULL };
		CHECK(LG_OK == call(LG_OP_TASK_LIST, &c, NULL));
		CHECK_STR(out, "[{}]");
		/* a page cut by the limit says so in its header element, with the task to continue after */
		c.states = (const char *const[]){ "active", NULL };
		c.limit = 3;
		CHECK(LG_OK == call(LG_OP_TASK_LIST, &c, NULL));
		CHECK(g_more && *g_cursor && !strncmp(out, "[{\"more\":true,\"cursor\":\"", 24) && strstr(out, g_cursor));
		char want[1100];
		snprintf(want, sizeof want, "{\"more\":true,\"cursor\":\"%s\"}", g_cursor);
		CHECK(!strncmp(out + 1, want, strlen(want)));
		char cont[1024];
		snprintf(cont, sizeof cont, "%s", g_cursor);
		c.cursor = cont;
		CHECK(LG_OK == call(LG_OP_TASK_LIST, &c, NULL));
		CHECK(!g_more && !*g_cursor && !strncmp(out, "[{},{", 5) && count_of("\"state\":\"active\"") == 1);
		c.cursor = NULL;
		c.limit = 0;
		c.states = (const char *const[]){ "bogus", NULL };
		CHECK(LG_E_BAD_ARG == call(LG_OP_TASK_LIST, &c, NULL));
		c.states = NULL;
		CHECK(LG_OK == call(LG_OP_TASK_LIST, &c, NULL));

		/* claims write no audit row, only results do; a bad filter or a cursor that is not a number is refused */
		CHECK(LG_OK == call(LG_OP_AUDIT, &c, NULL));
		CHECK_STR(out, "[{}]");
		CHECK(!g_more && !*g_cursor);
		c.states = (const char *const[]){ "done", "error", NULL };
		CHECK(LG_OK == call(LG_OP_AUDIT, &c, NULL));
		c.states = (const char *const[]){ "bogus", NULL };
		CHECK(LG_E_BAD_ARG == call(LG_OP_AUDIT, &c, NULL));
		c.states = NULL;
		for(const char *const *bad = (const char *const[]){ "x", "-1", "1x", NULL }; *bad; bad++){
			c.cursor = *bad;
			CHECK(LG_E_BAD_ARG == call(LG_OP_AUDIT, &c, NULL));
		}
		CHECK(LG_OK == call(LG_OP_AUDIT, &(lg_args_t){ .id = c.id, .cursor = "7", .record = 5, .txn = 1 }, NULL));
		CHECK_STR(out, "[{}]");
		c.cursor = NULL;

		/* the claim log: each of the 4 claims above left a row; an instance that was never given selects nothing, and a bad one is refused */
		CHECK(LG_OK == call(LG_OP_CLAIMS, &c, NULL));
		CHECK(count_of("\"seq\":") == 4 && count_of("\"adapter\":\"A\"") == 2 && count_of("\"adapter\":\"B\"") == 2 && !strstr(out, "\"instance\"") && !g_more);
		c.limit = 3;
		CHECK(LG_OK == call(LG_OP_CLAIMS, &c, NULL));
		CHECK(g_more && !strcmp(g_cursor, "3") && count_of("\"seq\":") == 3);
		c.limit = 0;
		c.cursor = "3";
		CHECK(LG_OK == call(LG_OP_CLAIMS, &c, NULL));
		CHECK(!g_more && count_of("\"seq\":") == 1);
		c.cursor = NULL;
		c.claim_instance = "never-given";
		CHECK(LG_OK == call(LG_OP_CLAIMS, &c, NULL));
		CHECK_STR(out, "[{}]");
		c.claim_instance = NULL;
		for(const char *const *bad = (const char *const[]){ "x", "-1", "1x", NULL }; *bad; bad++){
			c.cursor = *bad;
			CHECK(LG_E_BAD_ARG == call(LG_OP_CLAIMS, &c, NULL));
		}
		c.cursor = NULL;
		CHECK(LG_E_BAD_ARG == call(LG_OP_ADAPTER_CLAIM, &(lg_args_t){ .adapter = "A", .timeout_us = 60000000, .claim_instance = "a\nb" }, NULL));
		CHECK(!lg_set_dir(lg, dir));
		t_rmtree(cdir);
	}

	/* a flow made inside an ingest request streams what that request writes after the flow's config: one create with the
	 * adapter, enabled and nodes, then one claim already holds the nodes, and a later post is a txn the next claim gets */
	{
		char fdir[] = "/tmp/lg-req-flow-XXXXXX";
		t_tmpdir(fdir);
		CHECK(!lg_set_dir(lg, fdir));
		lg_args_t c = { 0 };
		CHECK(LG_OK == call(LG_OP_JOB_CREATE, &c, "{\"adapters\":{\"A\":{\"query\":\"n(type='t')\",\"limit\":10}},\"config\":{\"enabled\":true},"
		                    "\"nodes\":[{\"type\":\"t\",\"value\":\"a\"},{\"type\":\"t\",\"value\":\"b\"}]}"));
		char fid[LG_JOB_ID_MAX + 1];
		t_id_of(out, fid);
		CHECK(t_next_txn(lg, fid) == 2);
		lg_args_t cl = { .adapter = "A", .timeout_us = 60000000 };
		CHECK(LG_OK == call(LG_OP_ADAPTER_CLAIM, &cl, NULL));
		CHECK(strstr(out, "\"length\":2") && strstr(out, "\"value\":\"a\"") && strstr(out, "\"value\":\"b\""));
		CHECK(LG_OK == call(LG_OP_ADAPTER_CLAIM, &cl, NULL) && !strstr(out, "\"value\"")); /* drained: no data, no new task */
		CHECK(LG_OK == call(LG_OP_JOB_POST, &(lg_args_t){ .id = fid }, "{\"nodes\":[{\"type\":\"t\",\"value\":\"c\"}]}"));
		CHECK(LG_OK == call(LG_OP_ADAPTER_CLAIM, &cl, NULL));
		CHECK(strstr(out, "\"length\":1") && strstr(out, "\"value\":\"c\"") && !strstr(out, "\"value\":\"a\""));
		/* an adapter added by a later post starts at that post's txn: it gets what the post wrote, not the history */
		CHECK(LG_OK == call(LG_OP_JOB_POST, &(lg_args_t){ .id = fid },
		                    "{\"adapters\":{\"S\":{\"query\":\"n(type='t')\",\"limit\":10}},\"nodes\":[{\"type\":\"t\",\"value\":\"d\"}]}"));
		cl.adapter = "S";
		CHECK(LG_OK == call(LG_OP_ADAPTER_CLAIM, &cl, NULL));
		CHECK(strstr(out, "\"length\":1") && strstr(out, "\"value\":\"d\"") && !strstr(out, "\"value\":\"c\""));
		CHECK(!lg_set_dir(lg, dir));
		t_rmtree(fdir);
	}

	/* query answers are streamed whole: big ones, abandoned ones, and ones the budget, deadline or max time ends */
	{
		char adir[] = "/tmp/lg-reqa-XXXXXX";
		t_tmpdir(adir);
		CHECK(!lg_set_dir(lg, adir));
		enum { N = 3000, LEAVES = 4000 };
		size_t cap = 1 << 20, len = 0;
		char *body = malloc(cap);
		CHECK(body);
		len += (size_t)snprintf(body, cap, "{\"nodes\":[");
		for(int i = 0; i < N; i++)
			len += (size_t)snprintf(body + len, cap - len, "%s{\"type\":\"big\",\"value\":\"%d\",\"pad\":\"xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx\"}", i ? "," : "", i);
		len += (size_t)snprintf(body + len, cap - len, "]}");
		lg_args_t c = { 0 };
		CHECK(LG_OK == call(LG_OP_JOB_CREATE, &c, body));
		free(body);
		char aid[LG_JOB_ID_MAX + 1];
		t_id_of(out, aid);
		lg_args_t q = { .id = aid, .query = "n(type='big')" };
		/* every chain, pulled in odd sizes across several chunks */
		lg_req_t *r = lg_req(lg, LG_OP_JOB_QUERY, &q, NULL, 0);
		CHECK(r && lg_req_status(r) == LG_OK);
		size_t cap2 = 1 << 20, got = 0;
		uint8_t *bin = malloc(cap2);
		CHECK(bin);
		ssize_t k;
		size_t piece = 1;
		for(;;){
			if(got + 8192 > cap2){
				cap2 *= 2;
				bin = realloc(bin, cap2);
				CHECK(bin);
			}
			k = lg_req_read(r, bin + got, piece);
			if(k <= 0)
				break;
			got += (size_t)k;
			piece = piece * 3 % 8000 + 1;
		}
		CHECK(k == 0 && got > 3 * 64 * 1024);
		CHECK(lg_req_read(r, bin + got, 16) == 0);
		const uint64_t apos = lg_req_pos(r);
		CHECK(apos == t_next_txn(lg, aid));
		lg_req_free(r);
		char *j = t_json_of(bin, got);
		char tail[64];
		snprintf(tail, sizeof tail, ",{\"end\":{\"chains\":%d}}]", N);
		/* the header record opens the array, and lg_req_pos mirrors its pos; the trailer counts the chains */
		CHECK(t_chains(j) == N && !strncmp(j, "[{\"pos\":", 8) && strtoull(j + 8, NULL, 10) == apos);
		CHECK(strlen(j) > strlen(tail) && !strcmp(j + strlen(j) - strlen(tail), tail));
		lg_mem_free(j);
		free(bin);
		/* a limit cuts it, and the trailer says so */
		q.limit = 1000;
		buf_t lim;
		CHECK(LG_OK == t_run(lg, LG_OP_JOB_QUERY, &q, NULL, 0, &lim, 4096, NULL));
		j = t_json_of(lim.p, lim.n);
		CHECK(t_chains(j) == 1000 && strstr(j, ",{\"end\":{\"chains\":1000,\"more\":true}}]"));
		lg_mem_free(j);
		free(lim.p);
		q.limit = 0;
		/* a stalled reader: the producer finishes its run and meets the final flush with a chunk still unread, after the
		 * run's budget is gone */
		{
			lg_args_t sq = { .id = aid, .query = "n(type='big', value~/^[0-9][0-9]?[0-9]?$/)" };
			lg_req_t *sr = lg_req(lg, LG_OP_JOB_QUERY, &sq, NULL, 0);
			CHECK(sr && lg_req_status(sr) == LG_OK);
			usleep(300 * 1000);
			size_t total = 0;
			uint8_t pbuf[4096];
			ssize_t pk;
			while((pk = lg_req_read(sr, pbuf, sizeof pbuf)) > 0)
				total += (size_t)pk;
			CHECK(pk == 0 && total > 64 * 1024 && total < 192 * 1024);
			lg_req_free(sr);
		}
		CHECK(LG_OK == call(LG_OP_JOB_CREATE, &c, "{\"nodes\":[{\"type\":\"h\",\"value\":\"a\"},{\"type\":\"i\",\"value\":\"c\"}],"
		                    "\"edges\":[{\"type\":\"has\",\"$src\":{\"type\":\"h\",\"value\":\"a\"},\"$tgt\":{\"type\":\"i\",\"value\":\"c\"}}]}"));
		char sid[LG_JOB_ID_MAX + 1];
		t_id_of(out, sid);
		/* stop: the job's one txn, inclusive, is all of it */
		lg_args_t sm = { .id = sid, .query = "n(type='h')->e()->n()" };
		CHECK(LG_OK == call(LG_OP_JOB_QUERY, &sm, NULL) && t_chains(out) == 1);
		char want_out[8192];
		memcpy(want_out, out, sizeof want_out);
		sm.stop = 1;
		CHECK(LG_OK == call(LG_OP_JOB_QUERY, &sm, NULL) && !memcmp(out, want_out, sizeof want_out));
		sm.stop = 0;
		sm.query = NULL;
		CHECK(LG_E_BAD_ARG == call(LG_OP_JOB_QUERY, &sm, NULL));
		CHECK(LG_E_PARSE == call(LG_OP_JOB_QUERY, &(lg_args_t){ .id = sid, .query = "n(type=" }, NULL));
		CHECK(LG_E_NOT_FOUND == call(LG_OP_JOB_QUERY, &(lg_args_t){ .id = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa", .query = "n()" }, NULL));
		/* abandoning a stream mid-answer frees the read txn: a writer gets through, over and over */
		for(int i = 0; i < 20; i++){
			r = lg_req(lg, LG_OP_JOB_QUERY, &q, NULL, 0);
			CHECK(r && lg_req_status(r) == LG_OK);
			uint8_t tmp[100];
			CHECK(lg_req_read(r, tmp, sizeof tmp) > 0);
			if(i & 1)
				CHECK(lg_req_read(r, tmp, sizeof tmp) > 0);
			lg_req_free(r);
			lg_args_t w = { .id = aid };
			CHECK(LG_OK == call(LG_OP_JOB_POST, &w, "{\"nodes\":[{\"type\":\"extra\",\"value\":\"x\"}]}"));
		}
		/* the matcher budget: before the first byte it is a clean LIMIT, after it the answer ends with an error trailer. A budget below the default
		 * keeps the runs short; it must still be big enough for the stream to fill its first 64 KB chunk (about 2.4M steps here) */
		lg_set_query_budget(lg, 4000000);
		len = 0;
		body = malloc(cap);
		CHECK(body);
		len += (size_t)snprintf(body, cap, "{\"nodes\":[{\"type\":\"hub\",\"value\":\"h\"}");
		for(int i = 0; i < LEAVES; i++)
			len += (size_t)snprintf(body + len, cap - len, ",{\"type\":\"leaf\",\"value\":\"%d\"%s}", i, i == 0 ? ",\"ok\":1" : "");
		len += (size_t)snprintf(body + len, cap - len, "],\"edges\":[");
		for(int i = 0; i < LEAVES; i++)
			len += (size_t)snprintf(body + len, cap - len, "%s{\"type\":\"e\",\"$src\":{\"type\":\"leaf\",\"value\":\"%d\"},\"$tgt\":{\"type\":\"hub\",\"value\":\"h\"}}", i ? "," : "", i);
		len += (size_t)snprintf(body + len, cap - len, "]}");
		CHECK(len < cap);
		CHECK(LG_OK == call(LG_OP_JOB_CREATE, &c, body));
		free(body);
		char bid[LG_JOB_ID_MAX + 1];
		t_id_of(out, bid);
		lg_args_t b = { .id = bid, .query = "n(type='leaf')-n(type='hub')-n(type='leaf',ok=2)" };
		CHECK(LG_E_LIMIT == call(LG_OP_JOB_QUERY, &b, NULL));
		CHECK(out[0] == 0);
		b.query = "n(type='leaf')-n(type='hub')-n(type='leaf',ok=1)";
		CHECK(error_trailer(&b, "--query-budget"));
		/* the deadline, on a clock that moves 1 ms per reading: it is read every LG_QL_CLOCK_STEPS steps, so a 5 ms
		 * deadline ends the query after a few thousand steps (not the 4 million of the budget), as a clean LIMIT */
		lg_set_clock(lg, step_clock, NULL);
		lg_set_query_deadline(lg, 5);
		b.query = "n(type='leaf')-n(type='hub')-n(type='leaf',ok=2)";
		clock_calls = 0;
		CHECK(LG_E_LIMIT == call(LG_OP_JOB_QUERY, &b, NULL));
		CHECK(out[0] == 0 && clock_calls >= 6 && clock_calls <= 20);
		/* after output has started the answer ends with an error trailer, what was sent already delivered */
		b.query = "n(type='leaf')-n(type='hub')-n(type='leaf',ok=1)";
		lg_set_query_budget(lg, 0); /* the default, which a second's deadline (about 16 million steps here) comes well before */
		lg_set_query_deadline(lg, 1000);
		clock_calls = 0;
		CHECK(error_trailer(&b, "--query-deadline") && clock_calls > 100);
		/* the time an answer stays open: each piece handed out reads the clock, so 5 ms lasts a few pieces of a big answer */
		lg_set_query_deadline(lg, 0);
		lg_set_query_max_time(lg, 5);
		CHECK(error_trailer(&q, "--query-max-time"));
		/* what is left of it, for the server to bound the writing of a piece by: a query answer has it, other requests none */
		{
			lg_set_query_max_time(lg, 50);
			clock_calls = 0;
			lg_req_t *r = lg_req(lg, LG_OP_JOB_QUERY, &q, NULL, 0);
			CHECK(r && lg_req_status(r) == LG_OK);
			int64_t left = lg_req_time_left(r);
			CHECK(left > 0 && left < 50);
			clock_calls = 1000;
			CHECK(lg_req_time_left(r) == 0);
			lg_req_free(r);
			lg_req_t *st = lg_req(lg, LG_OP_JOB_GET, &(lg_args_t){ .id = bid }, NULL, 0);
			CHECK(st && lg_req_time_left(st) == -1);
			lg_req_free(st);
		}
		lg_set_query_max_time(lg, 0);
		/* a clock that stands still never trips it, and a short query is not charged for a clock it never reads */
		lg_set_clock(lg, NULL, NULL);
		lg_set_query_deadline(lg, 0);
		CHECK(LG_OK == call(LG_OP_JOB_QUERY, &(lg_args_t){ .id = bid, .query = "n(type='hub')" }, NULL));
		CHECK(!lg_set_dir(lg, dir));
		t_rmtree(adir);
	}

	lg_free(lg);
	t_rmtree(dir);
	puts("ok");
	return 0;
}
