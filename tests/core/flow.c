/* flows, tasks and LGQL-driven autotasking. */
#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#include "flow_int.h"
#include "tbl.h"
#include "vint.h"
#include "names.h"
#include "ingest.h"
#include "job.h"
#include "jsb.h"
#include "lg.h"
#include "db.h"
#include "value.h"
#include "idhelp.h"
#include "jobhelp.h"

#include "opnhelp.h"
#include "check.h"
#include "tmphelp.h"
#include "jsonhelp.h"

// whether the jsb in b holds the text somewhere
static int has_bytes(const lg_jbuf_t *b, const char *text){
	size_t n = strlen(text);
	for(size_t i = 0; i + n <= b->n; i++)
		if(!memcmp(b->p + i, text, n))
			return 1;
	return 0;
}

static lg_t *lg;
static char dir[] = "/tmp/lg-flow-XXXXXX";

static int64_t clock_us = 1000000;

typedef struct { const char *body; } init_t;
static lg_err_t init_body(lg_graph_txn_t t, void *ud){
	const init_t *i = ud;
	uint8_t *b;
	size_t n;
	CHECK(0 == lg_value_encode(NULL, i->body, strlen(i->body), &b, &n));
	lg_err_t r = lg_ingest(t, b, n, 1, NULL);
	lg_mem_free(b);
	return r;
}

static const char *text(lg_jbuf_t *b){
	static char out[4096];
	lg_jbuf_byte(b, JSB_DOC_END);
	CHECK(!b->err);
	char *j;
	size_t n;
	CHECK(0 == lg_value_decode(NULL, b->p, b->n, &j, &n));
	CHECK(n < sizeof out);
	memcpy(out, j, n);
	out[n] = 0;
	lg_mem_free(j);
	free(b->p);
	*b = (lg_jbuf_t){ 0 };
	return out;
}

static lg_graph_txn_t begin(lg_graph_t *g, const char *id, int ro){
	CHECK(0 == lg_job_open(lg, id, ro ? LG_RDONLY : 0, NULL, NULL, g));
	lg_graph_txn_t t = t_begin(*g, NULL, ro ? DB_RDONLY : 0);
	CHECK(t);
	return t;
}

static size_t count_tasks(lg_graph_txn_t t, const char *state){
	lg_jbuf_t b = { 0 };
	size_t n;
	int more;
	lg_jbuf_byte(&b, JSB_ARR);
	CHECK(0 == lg_task_list(t, NULL, 0, NULL, LG_TASK_DATA_AUTO, &b, &n, &more, NULL));
	lg_jbuf_byte(&b, JSB_ARR_END);
	const char *s = text(&b);
	if(!state)
		return n;
	size_t k = 0;
	char pat[48];
	snprintf(pat, sizeof pat, "\"state\":\"%s\"", state);
	for(const char *p = s; (p = strstr(p, pat)); p++)
		k++;
	return k;
}

/* injects the flow's matches whose first element is node or edge `id`, `times` times over (each pushes them again); the
 * records pushed, *err the first failure */
static size_t inject_id(lg_graph_txn_t t, const char *adapter, const char *query, unsigned long long id, int times, lg_err_t *err){
	char f[48];
	snprintf(f, sizeof f, "1($ID=%llu)", id);
	size_t total = 0;
	*err = LG_OK;
	for(int i = 0; i < times && !*err; i++){
		lg_ql_budget_t bud;
		lg_ql_budget_init(&bud, lg);
		size_t c = 0;
		*err = lg_task_inject_flow(t, &bud, adapter, query, f, &c);
		total += c;
	}
	return total;
}

static int claim(lg_graph_txn_t t, const char *adapter, int64_t timeout_us, char tid[LG_TASK_ID_LEN + 1], const char **recs){
	lg_jbuf_t b = { 0 };
	int found;
	lg_jbuf_byte(&b, JSB_ARR);
	/* as lgd claims: the stream read ahead (lg_task_claim_prep), then the claim built from it, which reads only what came since */
	lg_claim_prep_t *prep;
	CHECK(0 == lg_task_claim_prep(t, adapter, NULL, clock_us, &prep) && prep);
	CHECK(0 == lg_task_claim(t, adapter, NULL, clock_us, timeout_us, prep, tid, &b, &found));
	CHECK(!lg_claim_prep_stale(prep)); /* nothing else claimed in between */
	lg_claim_prep_free(prep);
	lg_jbuf_byte(&b, JSB_ARR_END);
	*recs = text(&b);
	return found;
}

/* the log IDs of the records a claim returned, in order */
static size_t rec_ids(const char *recs, unsigned long long *ids, size_t max){
	size_t n = 0;
	for(const char *p = recs; n < max && (p = strstr(p, "\"$ID\":")); p++)
		CHECK(1 == sscanf(p, "\"$ID\":%llu", &ids[n++]));
	return n;
}

/* claims until the adapter has nothing more; returns the number of tasks that took */
static size_t drain(lg_graph_txn_t t, const char *adapter){
	char tid[LG_TASK_ID_LEN + 1];
	const char *recs;
	size_t n = 0;
	while(claim(t, adapter, 3600000000LL, tid, &recs))
		n++;
	return n;
}

static unsigned queued_of(lg_graph_txn_t t, const char *name);
static const char *report_text(lg_graph_txn_t t);
static lg_err_t post_json(lg_graph_txn_t t, const char *tid, const char *json, char *why, size_t whyn);
// the adapter's keepalive: a result post that keeps the task active and restarts its timeout
static lg_err_t keepalive(lg_graph_txn_t t, const char *tid){ return post_json(t, tid, "{\"state\":[\"active\"]}", NULL, 0); }

/* lg_task_touch with a JSON body (NULL: none); on success *head is the task header as text (text()'s buffer), else NULL */
static lg_err_t touch(lg_graph_txn_t t, const char *tid, const char *json, int64_t now, const char **head, char *why, size_t whyn){
	uint8_t *v = NULL;
	size_t vn = 0;
	if(json)
		CHECK(0 == lg_value_encode(NULL, json, strlen(json), &v, &vn));
	lg_task_ctx_t ctx = { "job-x", -1, NULL };
	lg_jbuf_t b = { 0 };
	lg_err_t r = lg_task_touch(t, tid, &ctx, v, vn, now, &b, why, whyn);
	lg_mem_free(v);
	*head = NULL;
	if(!r)
		*head = text(&b);
	else
		free(b.p);
	return r;
}

static void test_flow(void){
	const char *body = "{\"adapters\":{\"A\":{\"query\":\"n(type='foo')\",\"limit\":1},\"B\":{\"query\":\"n(type='foo')->e(type='bar')->n()\",\"timeout\":5}},"
	                   "\"nodes\":[{\"type\":\"foo\",\"value\":\"1\"},{\"type\":\"foo\",\"value\":\"2\"},{\"type\":\"zip\",\"value\":\"3\"}]}";
	init_t in = { body };
	char id[LG_JOB_ID_MAX + 1];
	CHECK(0 == t_job_create(lg, NULL, NULL, init_body, &in, id));

	lg_graph_t g;
	lg_graph_txn_t t = begin(&g, id, 0);
	lg_jbuf_t b = { 0 };
	CHECK(0 == lg_flow_config_get(t, clock_us, &b));
	CHECK(strstr(text(&b), "\"A\":{\"query\":\"n(type='foo')\",\"flows\":{\"n(type='foo')\":{"));

	/* tasks are built when claimed: none yet. A has graph to read; B's query matched nothing in the job's first
	 * transaction, so the catch-up moved it past it (lg_flows_ffwd) and it has nothing to offer; C has no flow */
	CHECK(count_tasks(t, NULL) == 0);
	CHECK(lg_task_has_open(t, "A") && !lg_task_has_open(t, "B") && !lg_task_has_open(t, "C"));
	{
		char btid[LG_TASK_ID_LEN + 1];
		const char *brecs;
		CHECK(!claim(t, "B", 1000000, btid, &brecs) && !lg_task_has_open(t, "B"));
	}

	/* two foo nodes, one record per task (limit 1): two tasks for A */
	char tid[LG_TASK_ID_LEN + 1], tid2[LG_TASK_ID_LEN + 1];
	const char *recs;
	CHECK(claim(t, "A", 1000000, tid, &recs));
	CHECK(recs[0] == '[' && strstr(recs, "\"type\":\"foo\""));
	unsigned long long first_id = 0;
	CHECK(1 == sscanf(strstr(recs, "\"$ID\":"), "\"$ID\":%llu", &first_id));
	CHECK(count_tasks(t, NULL) == 1 && count_tasks(t, "active") == 1);
	CHECK(lg_task_has_open(t, "A")); /* the second match is buffered */
	CHECK(claim(t, "A", 1000000, tid2, &recs) && strcmp(tid, tid2));
	CHECK(count_tasks(t, "active") == 2);

	/* paging */
	{
		lg_jbuf_t pb = { 0 };
		size_t pn;
		int more;
		lg_jbuf_byte(&pb, JSB_ARR);
		CHECK(0 == lg_task_list(t, NULL, 1, NULL, LG_TASK_DATA_AUTO, &pb, &pn, &more, NULL));
		lg_jbuf_byte(&pb, JSB_ARR_END);
		const char *pt = text(&pb);
		CHECK(pn == 1 && more);
		const char *at = strstr(pt, "\"task\":\"");
		CHECK(at);
		char after[LG_TASK_ID_LEN + 1];
		memcpy(after, at + 8, LG_TASK_ID_LEN);
		after[LG_TASK_ID_LEN] = 0;
		pb = (lg_jbuf_t){ 0 };
		lg_jbuf_byte(&pb, JSB_ARR);
		CHECK(0 == lg_task_list(t, after, 1, NULL, LG_TASK_DATA_AUTO, &pb, &pn, &more, NULL));
		lg_jbuf_byte(&pb, JSB_ARR_END);
		pt = text(&pb);
		CHECK(pn == 1 && !more && !strstr(pt, after));
	}

	/* both are active now: nothing is claimable */
	CHECK(!claim(t, "A", 1000000, tid2, &recs));
	CHECK(!claim(t, "B", 1000000, tid2, &recs));
	/* an expired task can be claimed again; a touch restarts its timeout */
	clock_us += 900000;
	CHECK(0 == keepalive(t, tid));
	{
		/* a touch restarts the timeout too, and can set it; it takes nothing but "timeout" */
		const char *h;
		char why[160];
		CHECK(0 == touch(t, tid, NULL, clock_us, &h, why, sizeof why));
		CHECK(strstr(h, "\"state\":\"active\"") && strstr(h, "\"job\":\"job-x\"") && strstr(h, "\"timeout\":1") && !strstr(h, "\"priority\""));
		CHECK(0 == touch(t, tid, "{\"timeout\":null}", clock_us, &h, why, sizeof why) && strstr(h, "\"timeout\":0"));
		CHECK(0 == touch(t, tid, "{\"timeout\":1}", clock_us, &h, why, sizeof why) && strstr(h, "\"timeout\":1"));
		const char *bad[] = { "{\"state\":\"done\"}", "{\"details\":\"x\"}", "{\"timeout\":\"x\"}", "{\"timeout\":1,\"timeout\":2}", "[1]" };
		for(size_t i = 0; i < sizeof bad / sizeof *bad; i++)
			CHECK(LG_E_BAD_ARG == touch(t, tid, bad[i], clock_us, &h, why, sizeof why) && !h);
		CHECK(LG_E_NOT_FOUND == touch(t, "00000000-0000-7000-8000-000000000063", NULL, clock_us, &h, NULL, 0));
	}
	clock_us += 200000;
	char again[LG_TASK_ID_LEN + 1];
	CHECK(claim(t, "A", 1000000, again, &recs) && !strcmp(again, tid2));
	CHECK(!claim(t, "A", 1000000, tid2, &recs));

	/* a result that adds a bar edge makes the B match appear; the task is done */
	uint8_t *res;
	size_t rn;
	const char *r1 = "{\"chains\":[[{\"type\":\"foo\",\"value\":\"1\"},{\"type\":\"bar\"},{\"type\":\"zip\",\"value\":\"9\"}]],"
	                 "\"meta\":{\"source\":\"adapter\"},\"details\":\"ok\"}";
	CHECK(0 == lg_value_encode(NULL, r1, strlen(r1), &res, &rn));
	CHECK(0 == lg_task_post(t, tid, res, rn, clock_us, NULL, 0));
	lg_mem_free(res);
	lg_jbuf_t meta = { 0 };
	CHECK(0 == lg_job_meta_get(t, 0, &meta));
	CHECK(strstr(text(&meta), "\"source\":\"adapter\""));
	{
		const char *h;
		char why[160];
		CHECK(LG_E_BAD_ARG == touch(t, tid, NULL, clock_us, &h, why, sizeof why));    /* done: no longer active */
		CHECK(!strcmp(why, "current task state 'done' not in allowed: active"));
	}
	CHECK(0 == lg_graph_txn_split(t)); /* the chains are a txn of their own now, which is what a flow sees */
	CHECK(count_tasks(t, "done") == 1 && lg_task_has_open(t, "B"));
	CHECK(claim(t, "B", 0, tid2, &recs) && strstr(recs, "\"type\":\"bar\""));

	/* bad states are rejected; unknown tasks are NOT_FOUND */
	const char *bad = "{\"state\":\"nope\"}";
	CHECK(0 == lg_value_encode(NULL, bad, strlen(bad), &res, &rn));
	CHECK(LG_E_BAD_ARG == lg_task_post(t, tid, res, rn, clock_us, NULL, 0));
	lg_mem_free(res);
	/* a result carries state, details, meta and graph data; config, adapters and other members are refused */
	{
		const char *odd[] = { "{\"bogus\":1}", "{\"config\":{\"enabled\":false}}", "{\"adapters\":{}}",
		                      "{\"keys\":{}}", "{\"state\":\"done\",\"nodes\":[],\"statee\":1}" };
		for(size_t i = 0; i < sizeof odd / sizeof *odd; i++){
			CHECK(0 == lg_value_encode(NULL, odd[i], strlen(odd[i]), &res, &rn));
			CHECK(0 != lg_task_post(t, tid, res, rn, clock_us, NULL, 0));
			lg_mem_free(res);
		}
	}
	CHECK(LG_E_NOT_FOUND == keepalive(t, "00000000-0000-7000-8000-000000000063"));
	CHECK(LG_E_NOT_FOUND == lg_task_delete(t, "nonsense"));

	/* bulk update and delete */
	const char *up = "{\"state\":\"done\",\"update\":{\"state\":\"retry\"}}";
	size_t cnt;
	lg_jbuf_t shown = { 0 };
	/* a selector alone only lists: the matched tasks are shown and nothing changes */
	const char *peek = "{\"state\":\"done\"}";
	CHECK(0 == lg_value_encode(NULL, peek, strlen(peek), &res, &rn));
	CHECK(!lg_task_update_wanted(res, rn));
	CHECK(0 == lg_task_update_tally(t, res, rn, 0, clock_us, &cnt, NULL, &shown, NULL, NULL) && cnt == 1);
	CHECK(shown.n > 0 && has_bytes(&shown, "done"));
	lg_mem_free(res);
	lg_jbuf_free(&shown);
	CHECK(count_tasks(t, "done") == 1 && count_tasks(t, "retry") == 0);
	/* an update shows each task as it was before */
	CHECK(0 == lg_value_encode(NULL, up, strlen(up), &res, &rn));
	CHECK(lg_task_update_wanted(res, rn));
	CHECK(0 == lg_task_update_tally(t, res, rn, 0, clock_us, &cnt, NULL, &shown, NULL, NULL) && cnt == 1);
	CHECK(has_bytes(&shown, "done") && !has_bytes(&shown, "retry"));
	lg_mem_free(res);
	lg_jbuf_free(&shown);
	CHECK(count_tasks(t, "retry") == 1);
	/* deletion is explicit: an update without update.state (or a typo of it) changes nothing */
	{
		size_t before = count_tasks(t, NULL);
		const char *noop[] = { "{\"update\":{}}", "{\"update\":{\"stat\":\"done\"}}", "{\"state\":\"retry\",\"update\":{}}",
		                       "{\"update\":{\"state\":\"delete\"},\"stat\":\"done\"}", "{\"update\":{\"state\":\"retry\",\"bogus\":1}}" };
		for(size_t i = 0; i < sizeof noop / sizeof *noop; i++){
			CHECK(0 == lg_value_encode(NULL, noop[i], strlen(noop[i]), &res, &rn));
			CHECK(LG_E_BAD_ARG == lg_task_update(t, res, rn, clock_us, &cnt));
			lg_mem_free(res);
		}
		CHECK(count_tasks(t, NULL) == before);
	}
	/* a bulk update does not delete; a user's moves tasks only to retry or void, and leaves active ones alone */
	{
		const char *refused[] = { "{\"update\":{\"state\":\"delete\"}}", "{\"update\":{\"state\":\"deleted\"}}" };
		for(size_t i = 0; i < 2; i++){
			CHECK(0 == lg_value_encode(NULL, refused[i], strlen(refused[i]), &res, &rn));
			CHECK(LG_E_BAD_ARG == lg_task_update(t, res, rn, clock_us, &cnt));
			lg_mem_free(res);
		}
		const char *user_bad[] = { "{\"update\":{\"state\":\"done\"}}", "{\"update\":{\"state\":\"retry\",\"touch\":true}}",
		                           "{\"update\":{\"retry\":true}}", "{\"update\":{\"details\":\"x\"}}" };
		for(size_t i = 0; i < sizeof user_bad / sizeof *user_bad; i++){
			CHECK(0 == lg_value_encode(NULL, user_bad[i], strlen(user_bad[i]), &res, &rn));
			CHECK(LG_E_BAD_ARG == lg_task_update_tally(t, res, rn, 1, clock_us, &cnt, NULL, NULL, NULL, NULL));
			lg_mem_free(res);
		}
		const size_t active = count_tasks(t, "active");
		const char *uv = "{\"update\":{\"state\":\"void\"}}";
		CHECK(0 == lg_value_encode(NULL, uv, strlen(uv), &res, &rn));
		CHECK(0 == lg_task_update_tally(t, res, rn, 1, clock_us, &cnt, NULL, NULL, NULL, NULL) && cnt == 3 - active);
		lg_mem_free(res);
		CHECK(count_tasks(t, "active") == active && count_tasks(t, "void") == 3 - active);
	}
	/* the bulk delete pages: at most `limit`, then more and the cursor to continue after */
	{
		lg_task_sel_t sel = { 0 };
		int more;
		char last[LG_TASK_ID_LEN + 1];
		CHECK(0 == lg_task_delete_many(t, &sel, NULL, 2, LG_TASK_DATA_AUTO, NULL, &cnt, &more, last) && cnt == 2 && more && *last);
		CHECK(count_tasks(t, NULL) == 1);
		CHECK(0 == lg_task_delete_many(t, &sel, NULL, 2, LG_TASK_DATA_AUTO, NULL, &cnt, &more, last) && cnt == 1 && !more);
		CHECK(count_tasks(t, NULL) == 0);
	}

	/* injected records */
	lg_err_t ierr;
	CHECK(inject_id(t, "A", NULL, first_id, 2, &ierr) == 2 && !ierr);
	CHECK(count_tasks(t, NULL) == 0 && queued_of(t, "A") == 2); /* buffered, not tasks */
	CHECK(inject_id(t, "A", NULL, 9999, 1, &ierr) == 0 && !ierr);  /* a filter that matches nothing pushes nothing */
	lg_graph_txn_abort(t);
	lg_graph_close(g);
}

static lg_err_t cfg_post(lg_graph_txn_t t, const char *name, const char *json){
	uint8_t *b;
	size_t n;
	CHECK(0 == lg_value_encode(NULL, json, strlen(json), &b, &n));
	lg_err_t r = lg_job_adapters_merge(t, name, b, n);
	lg_mem_free(b);
	return r;
}

#define STATES(...) ((const char *const[]){ __VA_ARGS__, NULL })

static size_t count_state(lg_graph_txn_t t, const char *const *names){
	unsigned mask;
	CHECK(0 == lg_task_state_mask(names, &mask));
	lg_jbuf_t b = { 0 };
	size_t n;
	int more;
	lg_jbuf_byte(&b, JSB_ARR);
	lg_task_sel_t sel = { .state_mask = mask };
	CHECK(0 == lg_task_list(t, NULL, 0, &sel, LG_TASK_DATA_AUTO, &b, &n, &more, NULL));
	lg_jbuf_byte(&b, JSB_ARR_END);
	text(&b);
	return n;
}

/* the current flow's "pos", "qlen" (buffered records), "tasks" (open) or "start" */
static unsigned long long flow_num(lg_graph_txn_t t, const char *name, const char *key){
	lg_flow_iter_t *fi;
	CHECK(0 == lg_flow_open(t, name, clock_us, &fi));
	const lg_flow_info_t *i;
	unsigned long long v = 0;
	int found = 0;
	while((i = lg_flow_next(fi)))
		if(i->current){
			found = 1;
			v = !strcmp(key, "pos") ? i->pos : !strcmp(key, "qlen") ? i->buffered : !strcmp(key, "tasks") ? i->tasks : i->start;
		}
	lg_flow_close(fi);
	CHECK(found);
	return v;
}

static void test_config_post(void){
	const char *body = "{\"adapters\":{\"A\":{\"query\":\"n(type='foo')\",\"limit\":1}},"
	                   "\"nodes\":[{\"type\":\"foo\",\"value\":\"1\"},{\"type\":\"foo\",\"value\":\"2\"}]}";
	init_t in = { body };
	char id[LG_JOB_ID_MAX + 1];
	CHECK(0 == t_job_create(lg, NULL, NULL, init_body, &in, id));
	lg_graph_t g;
	lg_graph_txn_t t = begin(&g, id, 0);
	lg_jbuf_t b = { 0 };

	CHECK(0 == lg_flow_get(t, "A", clock_us, &b));
	{
		const char *got = text(&b);
		CHECK(strstr(got, "\"query\":\"n(type='foo')\",\"flows\":{\"n(type='foo')\":{") && strstr(got, "\"$updateID\":"));
	}
	b = (lg_jbuf_t){ 0 };
	CHECK(LG_E_NOT_FOUND == lg_flow_get(t, "Z", clock_us, &b));
	CHECK(LG_E_NOT_FOUND == lg_flow_get(t, "", clock_us, &b));
	free(b.p);
	b = (lg_jbuf_t){ 0 };
	CHECK(0 == lg_graph_txn_error(t));
	CHECK(count_tasks(t, NULL) == 0);

	/* a partial update inherits the query and keeps the bookmark */
	CHECK(0 == cfg_post(t, "A", "{\"timeout\":7,\"limit\":3}"));
	CHECK(0 == lg_flow_get(t, "A", clock_us, &b));
	const char *got = text(&b);
	CHECK(strstr(got, "{\"n(type='foo')\":{") && strstr(got, "\"timeout\":7") && strstr(got, "\"limit\":3"));
	b = (lg_jbuf_t){ 0 };

	/* a positive timeout below a millisecond rounds up: 0 would mean never expires */
	CHECK(0 == cfg_post(t, "S", "{\"query\":\"n(type='foo')\",\"timeout\":0.0001}"));
	CHECK(0 == lg_flow_get(t, "S", clock_us, &b));
	CHECK(strstr(text(&b), "\"timeout\":0.001"));
	b = (lg_jbuf_t){ 0 };

	/* a new flow through the map form tasks the graph already there only when told to start at the beginning; a changed query keeps A's pos */
	unsigned long long apos = flow_num(t, "A", "pos");
	CHECK(0 == cfg_post(t, NULL, "{\"B\":{\"query\":\"n(type='foo')\",\"limit\":1,\"pos\":1},\"A\":{\"query\":\"n(value='1')\"}}"));
	CHECK(flow_num(t, "A", "pos") == apos);
	CHECK(lg_task_has_open(t, "B"));

	/* bad configs: argument failures, nothing sticky */
	CHECK(LG_E_BAD_ARG == cfg_post(t, "C", "{}"));
	CHECK(LG_E_BAD_ARG == cfg_post(t, "C", "{\"timeout\":1}"));
	CHECK(LG_E_BAD_ARG == cfg_post(t, "A", "{\"query\":\"n(\"}"));
	CHECK(LG_E_BAD_ARG == cfg_post(t, "A", "{\"enabled\":1}"));
	CHECK(LG_E_BAD_ARG == cfg_post(t, "A", "{\"limt\":5}"));
	CHECK(LG_E_BAD_ARG == cfg_post(t, NULL, "{\"A\":{\"timeout\":1,\"bogus\":true}}"));
	/* what a read shows can be posted back, and changes nothing: start and status are read-only (the txn is closed first: its
	 * $updateID, which the read shows, is a precondition against the graph before the write) */
	CHECK(0 == lg_graph_txn_split(t));
	{
		lg_jbuf_t rb = { 0 };
		CHECK(0 == lg_flow_get(t, "A", clock_us, &rb));
		char echo[2048];
		snprintf(echo, sizeof echo, "%s", text(&rb));
		const unsigned long long pos = flow_num(t, "A", "pos");
		CHECK(0 == cfg_post(t, "A", echo));
		free(rb.p);
		rb = (lg_jbuf_t){ 0 };
		CHECK(0 == lg_flow_get(t, "A", clock_us, &rb));
		CHECK(!strcmp(echo, text(&rb)) && flow_num(t, "A", "pos") == pos);
		free(rb.p);
	}
	CHECK(LG_E_BAD_ARG == cfg_post(t, "A", "{\"pos\":1.5}"));
	CHECK(LG_E_BAD_ARG == cfg_post(t, "A", "{\"pos\":\"1\"}"));
	CHECK(LG_E_BAD_ARG == cfg_post(t, "A", "{\"autotask\":1}"));
	CHECK(LG_E_BAD_ARG == cfg_post(t, "A", "[]"));
	CHECK(LG_E_BAD_ARG == cfg_post(t, NULL, "[]"));
	CHECK(LG_E_BAD_ARG == cfg_post(t, NULL, "{\"D\":[]}"));
	CHECK(0 == lg_graph_txn_error(t));

	/* state filter */
	char tid[LG_TASK_ID_LEN + 1];
	const char *recs;
	unsigned long long x1;
	CHECK(claim(t, "B", 5000000, tid, &recs) && 1 == rec_ids(recs, &x1, 1));
	CHECK(claim(t, "B", 5000000, tid, &recs));
	CHECK(claim(t, "A", 5000000, tid, &recs));
	CHECK(!claim(t, "B", 5000000, tid, &recs));
	{
		lg_err_t ierr;
		CHECK(inject_id(t, "B", NULL, x1, 4, &ierr) == 4 && !ierr);
	}
	CHECK(queued_of(t, "B") == 4 && count_state(t, NULL) == 3 && count_state(t, STATES("active")) == 3);
	/* one active task goes to retry: it is open work, listed under its own state */
	CHECK(0 == post_json(t, tid, "{\"state\":\"retry\"}", NULL, 0));
	CHECK(count_state(t, NULL) == 3 && count_state(t, STATES("active")) == 2 && count_state(t, STATES("retry")) == 1);
	CHECK(count_state(t, STATES("active", "retry")) == 3 && count_state(t, STATES("done")) == 0 && count_state(t, STATES("error", "idle", "void")) == 0);
	unsigned mask;
	CHECK(LG_E_BAD_ARG == lg_task_state_mask(STATES("bogus"), &mask));
	CHECK(LG_E_BAD_ARG == lg_task_state_mask(STATES("queued"), &mask));
	CHECK(LG_E_BAD_ARG == lg_task_state_mask(STATES("active", ""), &mask));
	CHECK(LG_E_BAD_ARG == lg_task_state_mask(STATES("active,retry"), &mask));
	CHECK(LG_E_BAD_ARG == lg_task_state_mask(STATES("Active"), &mask));

	/* paging only counts matching tasks */
	{
		unsigned q;
		CHECK(0 == lg_task_state_mask(STATES("active", "retry"), &q));
		lg_task_sel_t qsel = { .state_mask = q };
		lg_jbuf_t pb = { 0 };
		size_t pn;
		int more;
		lg_jbuf_byte(&pb, JSB_ARR);
		CHECK(0 == lg_task_list(t, NULL, 2, &qsel, LG_TASK_DATA_AUTO, &pb, &pn, &more, NULL));
		lg_jbuf_byte(&pb, JSB_ARR_END);
		text(&pb);
		CHECK(pn == 2 && more);
		pb = (lg_jbuf_t){ 0 };
		lg_jbuf_byte(&pb, JSB_ARR);
		CHECK(0 == lg_task_list(t, NULL, 3, &qsel, LG_TASK_DATA_AUTO, &pb, &pn, &more, NULL));
		lg_jbuf_byte(&pb, JSB_ARR_END);
		text(&pb);
		CHECK(pn == 3 && !more);
	}
	lg_graph_txn_abort(t);
	lg_graph_close(g);
}

static void test_bad_config(void){
	const char *bad[] = {
		"{\"adapters\":{\"A\":{}}}",
		"{\"adapters\":{\"A\":{\"query\":\"x(\"}}}",
		"{\"adapters\":{\"A\":{\"query\":\"n()->\"}}}",
		"{\"adapters\":{\"A\":{\"query\":\"n()\",\"limit\":-1}}}",
		"{\"adapters\":{\"A\":{\"query\":\"n()\",\"pos\":1e300}}}",
		"{\"adapters\":{\"A\":{\"query\":\"n()\",\"pos\":-1e300}}}",
		"{\"adapters\":[]}",
	};
	char id[LG_JOB_ID_MAX + 1];
	for(size_t i = 0; i < sizeof bad / sizeof *bad; i++){
		init_t in = { bad[i] };
		CHECK(LG_E_BAD_ARG == t_job_create(lg, NULL, NULL, init_body, &in, id));
	}
}

static void test_patterns(void){
	const char *body = "{\"adapters\":{\"N\":{\"query\":\"n(type='foo', n>=2)\",\"limit\":1},\"F\":{\"query\":\"n()\",\"filter\":\"1(color='red')\",\"limit\":1},"
	                   "\"E\":{\"query\":\"n()->e(w<5)->n()\",\"limit\":1}},"
	                   "\"nodes\":[{\"type\":\"foo\",\"value\":\"a\",\"n\":1,\"color\":\"red\"},{\"type\":\"foo\",\"value\":\"b\",\"n\":2},"
	                   "{\"type\":\"foo\",\"value\":\"c\",\"n\":3,\"color\":\"red\"}],"
	                   "\"chains\":[[{\"type\":\"foo\",\"value\":\"a\"},{\"type\":\"x\",\"w\":1},{\"type\":\"foo\",\"value\":\"b\"}],"
	                   "[{\"type\":\"foo\",\"value\":\"b\"},{\"type\":\"y\",\"w\":9},{\"type\":\"foo\",\"value\":\"c\"}]]}";
	init_t in = { body };
	char id[LG_JOB_ID_MAX + 1];
	CHECK(0 == t_job_create(lg, NULL, NULL, init_body, &in, id));
	lg_graph_t g;
	lg_graph_txn_t t = begin(&g, id, 0);
	size_t n = drain(t, "N"), f = drain(t, "F"), e = drain(t, "E");
	/* N: b and c; F: a and c; E: the w=1 edge only (in either walk direction it is one match) */
	CHECK(n == 2);
	CHECK(f == 2);
	CHECK(e == 1);
	lg_graph_txn_abort(t);
	lg_graph_close(g);
}

static void post(lg_graph_txn_t t, const char *json){
	CHECK(0 == t_ingest(t, json, 0));
}

/* a post that closes its own txn: the open txn's work is not a txn yet, and a flow only reads txns */
static void post_txn(lg_graph_txn_t t, const char *json){
	post(t, json);
	CHECK(0 == lg_graph_txn_split(t));
}

/* "=*" is change-aware (limit 1, so each match is its own task): a new value on a node that already matched makes a new match, an unrelated change does not */
static void test_change(void){
	const char *body = "{\"adapters\":{\"C\":{\"query\":\"n(color=*)\",\"limit\":1}},"
	                   "\"nodes\":[{\"type\":\"foo\",\"value\":\"a\",\"color\":\"red\",\"size\":1},{\"type\":\"foo\",\"value\":\"b\"}]}";
	init_t in = { body };
	char id[LG_JOB_ID_MAX + 1];
	CHECK(0 == t_job_create(lg, NULL, NULL, init_body, &in, id));
	lg_graph_t g;
	lg_graph_txn_t t = begin(&g, id, 0);
	CHECK(drain(t, "C") == 1);
	post_txn(t, "{\"nodes\":[{\"type\":\"foo\",\"value\":\"a\",\"size\":2}]}");
	CHECK(drain(t, "C") == 0);
	post_txn(t, "{\"nodes\":[{\"type\":\"foo\",\"value\":\"a\",\"color\":\"blue\"}]}");
	CHECK(drain(t, "C") == 1);
	post_txn(t, "{\"nodes\":[{\"type\":\"foo\",\"value\":\"b\",\"color\":\"green\"}]}");
	CHECK(drain(t, "C") == 1);
	CHECK(count_tasks(t, NULL) == 3);
	lg_graph_txn_abort(t);
	lg_graph_close(g);
}

/* the timeout: an explicit one wins, else the flow's timeout as configured now, else the 60 s default */
static void test_timeout(void){
	const char *body = "{\"adapters\":{\"T\":{\"query\":\"n()\",\"timeout\":5},\"U\":{\"query\":\"n()\"},"
	                   "\"V\":{\"query\":\"n()\",\"timeout\":0},\"W\":{\"query\":\"n()\"}},"
	                   "\"nodes\":[{\"type\":\"foo\",\"value\":\"1\"}]}";
	init_t in = { body };
	char id[LG_JOB_ID_MAX + 1];
	CHECK(0 == t_job_create(lg, NULL, NULL, init_body, &in, id));
	lg_graph_t g;
	lg_graph_txn_t t = begin(&g, id, 0);
	char tid[LG_TASK_ID_LEN + 1];
	const char *recs;
	int64_t t0 = clock_us;
	CHECK(claim(t, "T", 0, tid, &recs)); /* the flow's 5 s */
	clock_us = t0 + 4900000;
	CHECK(!claim(t, "T", 0, tid, &recs));
	clock_us = t0 + 5100000;
	CHECK(claim(t, "T", 1000000, tid, &recs)); /* reissued; this time an explicit 1 s */
	CHECK(0 == keepalive(t, tid)); /* keepalive extends by what was granted */
	clock_us += 900000;
	CHECK(!claim(t, "T", 0, tid, &recs));
	clock_us += 200000;
	CHECK(claim(t, "T", 0, tid, &recs));
	clock_us = t0;
	CHECK(claim(t, "U", 0, tid, &recs)); /* no timeout anywhere: 60 s */
	clock_us = t0 + 59000000;
	CHECK(!claim(t, "U", 0, tid, &recs));
	clock_us = t0 + 61000000;
	CHECK(claim(t, "U", 0, tid, &recs));
	/* a timeout of 0 (in the flow, or LG_TIMEOUT_NONE on the claim) never expires, and a keepalive keeps it so */
	clock_us = t0;
	CHECK(claim(t, "V", 0, tid, &recs));
	CHECK(0 == keepalive(t, tid));
	clock_us = t0 + 4000000000LL;
	CHECK(!claim(t, "V", 0, tid, &recs));
	clock_us = t0;
	CHECK(claim(t, "W", LG_TIMEOUT_NONE, tid, &recs));
	clock_us = t0 + 4000000000LL;
	CHECK(!claim(t, "W", 0, tid, &recs));
	CHECK(0 == keepalive(t, tid));
	clock_us += 4000000000LL;
	CHECK(!claim(t, "W", 0, tid, &recs));
	lg_graph_txn_abort(t);
	lg_graph_close(g);
	clock_us = t0;
}

static size_t count_str(const char *s, const char *pat){
	size_t k = 0;
	for(const char *p = s; (p = strstr(p, pat)); p++)
		k++;
	return k;
}

static const char *task_list_text(lg_graph_txn_t t){
	lg_jbuf_t b = { 0 };
	size_t n;
	int more;
	lg_jbuf_byte(&b, JSB_ARR);
	CHECK(0 == lg_task_list(t, NULL, 0, NULL, LG_TASK_DATA_AUTO, &b, &n, &more, NULL));
	lg_jbuf_byte(&b, JSB_ARR_END);
	return text(&b);
}

// the records buffered across all of an adapter's flows
static unsigned queued_of(lg_graph_txn_t t, const char *name){
	lg_jbuf_t b = { 0 };
	CHECK(0 == lg_flow_get(t, name, clock_us, &b));
	unsigned q = 0;
	for(const char *p = text(&b); (p = strstr(p, "\"qlen\":")); p++){
		unsigned n;
		CHECK(1 == sscanf(p, "\"qlen\":%u", &n));
		q += n;
	}
	return q;
}

/* a task holds at most the flow's limit; the rest of what the stream matched waits in a buffer that later tasks drain
 * before the stream is advanced again */
static void test_batch(void){
	const char *body = "{\"adapters\":{\"X\":{\"query\":\"n(type='foo')\",\"limit\":3}},"
	                   "\"nodes\":[{\"type\":\"foo\",\"value\":\"1\"}]}";
	init_t in = { body };
	char id[LG_JOB_ID_MAX + 1];
	CHECK(0 == t_job_create(lg, NULL, NULL, init_body, &in, id));
	lg_graph_t g;
	lg_graph_txn_t t = begin(&g, id, 0);
	char tid[LG_TASK_ID_LEN + 1];
	const char *recs;

	CHECK(count_tasks(t, NULL) == 0 && queued_of(t, "X") == 0);
	post_txn(t, "{\"nodes\":[{\"type\":\"foo\",\"value\":\"2\"},{\"type\":\"foo\",\"value\":\"3\"},{\"type\":\"foo\",\"value\":\"4\"},"
	        "{\"type\":\"foo\",\"value\":\"5\"},{\"type\":\"foo\",\"value\":\"6\"},{\"type\":\"foo\",\"value\":\"7\"},{\"type\":\"foo\",\"value\":\"8\"}]}");

	/* the seven nodes are one txn, so one boundary: the first claim keeps `limit` records and buffers the other five */
	CHECK(claim(t, "X", 60000000, tid, &recs));
	CHECK(count_str(recs, "\"value\":\"") == 3 && strstr(recs, "\"value\":\"1\"") && strstr(recs, "\"value\":\"3\""));
	unsigned long long nid = 0;
	CHECK(1 == rec_ids(recs, &nid, 1));
	CHECK(count_tasks(t, NULL) == 1 && queued_of(t, "X") == 5 && lg_task_has_open(t, "X"));

	/* the next task comes from the buffer alone, even though the stream has since grown */
	post_txn(t, "{\"nodes\":[{\"type\":\"foo\",\"value\":\"9\"}]}");
	CHECK(claim(t, "X", 60000000, tid, &recs));
	CHECK(count_str(recs, "\"value\":\"") == 3 && strstr(recs, "\"value\":\"4\"") && strstr(recs, "\"value\":\"6\""));
	CHECK(queued_of(t, "X") == 2);

	/* the buffer runs short, so the stream is advanced to top the task up */
	CHECK(claim(t, "X", 60000000, tid, &recs));
	CHECK(count_str(recs, "\"value\":\"") == 3 && strstr(recs, "\"value\":\"7\"") && strstr(recs, "\"value\":\"9\""));
	CHECK(queued_of(t, "X") == 0);
	CHECK(!claim(t, "X", 60000000, tid, &recs));
	CHECK(count_tasks(t, NULL) == 3 && count_str(task_list_text(t), "\"length\":3") == 3);

	/* a partial task is fine: whatever the stream has, up to the limit */
	post_txn(t, "{\"nodes\":[{\"type\":\"foo\",\"value\":\"10\"}]}");
	CHECK(lg_task_has_open(t, "X") && claim(t, "X", 60000000, tid, &recs) && count_str(recs, "\"value\":\"") == 1);

	/* lowering the limit applies to the next task; the buffer keeps its records, and an unchanged query keeps it too */
	CHECK(0 == cfg_post(t, "X", "{\"limit\":1}"));
	post_txn(t, "{\"nodes\":[{\"type\":\"foo\",\"value\":\"11\"},{\"type\":\"foo\",\"value\":\"12\"}]}");
	CHECK(claim(t, "X", 60000000, tid, &recs) && count_str(recs, "\"value\":\"") == 1 && queued_of(t, "X") == 1);
	CHECK(0 == cfg_post(t, "X", "{\"query\":\"n(type='foo')\",\"timeout\":9}"));
	CHECK(queued_of(t, "X") == 1);

	/* a disabled flow serves nothing, buffer included, and keeps it until it is enabled again */
	unsigned buffered = queued_of(t, "X");
	CHECK(0 == cfg_post(t, "X", "{\"enabled\":false}"));
	CHECK(!claim(t, "X", 60000000, tid, &recs));
	CHECK(queued_of(t, "X") == buffered);
	/* injected records wait in the buffer too; an adapter with no flow has nowhere to put them */
	{
		lg_err_t ierr;
		CHECK(inject_id(t, "X", NULL, nid, 1, &ierr) == 1 && !ierr);
		CHECK(inject_id(t, "Y", NULL, nid, 1, &ierr) == 0 && ierr == LG_E_NOT_FOUND);
		CHECK(queued_of(t, "X") == buffered + 1 && !lg_task_has_open(t, "X") && !claim(t, "X", 60000000, tid, &recs));
	}
	CHECK(0 == cfg_post(t, "X", "{\"enabled\":true}"));
	CHECK(lg_task_has_open(t, "X") && claim(t, "X", 60000000, tid, &recs) && count_str(recs, "\"value\":\"") == 1 && queued_of(t, "X") == buffered);
	/* then the other buffered record; the stream has been read to its end */
	CHECK(claim(t, "X", 60000000, tid, &recs) && count_str(recs, "\"value\":\"") == 1 && queued_of(t, "X") == 0);
	CHECK(!claim(t, "X", 60000000, tid, &recs));

	CHECK(LG_E_BAD_ARG == cfg_post(t, "X", "{\"limit\":-1}"));
	CHECK(LG_E_BAD_ARG == cfg_post(t, "X", "{\"limit\":1.5}"));
	CHECK(LG_E_BAD_ARG == cfg_post(t, "X", "{\"limit\":100001}"));
	CHECK(0 == cfg_post(t, "X", "{\"limit\":0}")); /* 0 means the default */
	lg_jbuf_t b = { 0 };
	CHECK(0 == lg_flow_get(t, "X", clock_us, &b));
	CHECK(strstr(text(&b), "\"limit\":200"));

	/* inject pushes records onto the flow's buffer; a claim packs them into tasks of the flow's limit */
	CHECK(0 == cfg_post(t, "X", "{\"limit\":2}"));
	unsigned q0 = queued_of(t, "X");
	size_t before = count_tasks(t, NULL);
	lg_err_t ierr;
	CHECK(inject_id(t, "X", NULL, nid, 5, &ierr) == 5 && !ierr);
	CHECK(count_tasks(t, NULL) == before && queued_of(t, "X") == q0 + 5);
	CHECK(claim(t, "X", 60000000, tid, &recs) && count_str(recs, "\"value\":\"") == 2 && queued_of(t, "X") == q0 + 3);
	CHECK(count_tasks(t, NULL) == before + 1 && count_str(task_list_text(t), "\"retries\":0") == count_tasks(t, NULL));
	/* a query that names no flow has none to take the records */
	CHECK(inject_id(t, "X", "n(type='nope')", nid, 1, &ierr) == 0 && ierr == LG_E_NOT_FOUND);
	lg_graph_txn_abort(t);
	lg_graph_close(g);
}

/* task ids are UUIDv7s, made by the same generator as job ids: well formed, distinct, and ascending as the clock moves */
/* a claim stops reading at the transaction that fills its task and buffers the rest of that transaction only */
static void test_txn_bounds(void){
	const char *body = "{\"adapters\":{\"Y\":{\"query\":\"n(type='bar')\",\"limit\":2}},"
	                   "\"nodes\":[{\"type\":\"bar\",\"value\":\"1\"}]}";
	init_t in = { body };
	char id[LG_JOB_ID_MAX + 1];
	CHECK(0 == t_job_create(lg, NULL, NULL, init_body, &in, id));
	lg_graph_t g;
	lg_graph_txn_t t = begin(&g, id, 0);
	char tid[LG_TASK_ID_LEN + 1];
	const char *recs;

	/* each post is committed: one transaction apiece */
	const lg_txnid_t t1 = lg_graph_txn_next_id(t); /* the first of the three */
	post_txn(t, "{\"nodes\":[{\"type\":\"bar\",\"value\":\"2\"},{\"type\":\"bar\",\"value\":\"3\"},{\"type\":\"bar\",\"value\":\"4\"}]}");
	CHECK(0 == lg_graph_txn_commit(t));
	CHECK((t = t_begin(g, NULL, 0)));
	post_txn(t, "{\"nodes\":[{\"type\":\"bar\",\"value\":\"5\"}]}");
	CHECK(0 == lg_graph_txn_commit(t));
	CHECK((t = t_begin(g, NULL, 0)));
	post_txn(t, "{\"nodes\":[{\"type\":\"bar\",\"value\":\"6\"},{\"type\":\"bar\",\"value\":\"7\"}]}");
	CHECK(0 == lg_graph_txn_commit(t));
	CHECK((t = t_begin(g, NULL, 0)));

	/* txn 1 gives one record, txn 2 fills the task and its third match is buffered: nothing later is read */
	CHECK(claim(t, "Y", 60000000, tid, &recs));
	CHECK(count_str(recs, "\"value\":\"") == 2 && strstr(recs, "\"value\":\"1\"") && strstr(recs, "\"value\":\"2\""));
	CHECK(queued_of(t, "Y") == 2);
	CHECK(flow_num(t, "Y", "pos") == t1 + 1);

	/* the buffer alone fills the next task, so the stream does not move */
	CHECK(claim(t, "Y", 60000000, tid, &recs));
	CHECK(count_str(recs, "\"value\":\"") == 2 && strstr(recs, "\"value\":\"3\"") && strstr(recs, "\"value\":\"4\""));
	CHECK(queued_of(t, "Y") == 0 && lg_task_has_open(t, "Y"));
	CHECK(flow_num(t, "Y", "pos") == t1 + 1);

	/* the stream resumes where it stopped: txn 3 gives one record, txn 4 the second, and its other match is buffered */
	CHECK(claim(t, "Y", 60000000, tid, &recs));
	CHECK(count_str(recs, "\"value\":\"") == 2 && strstr(recs, "\"value\":\"5\"") && strstr(recs, "\"value\":\"6\""));
	CHECK(queued_of(t, "Y") == 1);
	CHECK(flow_num(t, "Y", "pos") == t1 + 3);

	/* a short task: the buffer, then the stream has nothing more */
	CHECK(claim(t, "Y", 60000000, tid, &recs));
	CHECK(count_str(recs, "\"value\":\"") == 1 && strstr(recs, "\"value\":\"7\""));
	CHECK(queued_of(t, "Y") == 0);
	CHECK(!claim(t, "Y", 60000000, tid, &recs));

	lg_graph_txn_abort(t);
	lg_graph_close(g);
}

static void test_task_ids(void){
	char body[2048];
	size_t o = (size_t)snprintf(body, sizeof body, "{\"adapters\":{\"I\":{\"query\":\"n(type='foo')\",\"limit\":1}},\"nodes\":[");
	for(int i = 0; i < 40; i++)
		o += (size_t)snprintf(body + o, sizeof body - o, "%s{\"type\":\"foo\",\"value\":\"%d\"}", i ? "," : "", i);
	snprintf(body + o, sizeof body - o, "]}");
	init_t in = { body };
	char id[LG_JOB_ID_MAX + 1];
	CHECK(0 == t_job_create(lg, NULL, NULL, init_body, &in, id));
	lg_graph_t g;
	lg_graph_txn_t t = begin(&g, id, 0);
	int64_t t0 = clock_us;
	char prev[LG_TASK_ID_LEN + 1] = "";
	for(int i = 0; i < 40; i++){
		char tid[LG_TASK_ID_LEN + 1];
		const char *recs;
		clock_us += 1000;
		CHECK(claim(t, "I", 3600000000LL, tid, &recs));
		CHECK(strlen(tid) == 36 && tid[8] == '-' && tid[13] == '-' && tid[18] == '-' && tid[23] == '-');
		CHECK(tid[14] == '7' && strchr("89ab", tid[19]));
		for(int k = 0; k < 36; k++)
			CHECK(k == 8 || k == 13 || k == 18 || k == 23 || strchr("0123456789abcdef", tid[k]));
		CHECK(strcmp(prev, tid) < 0);
		/* the first 48 bits are the milliseconds: the time of the claim, or the generator's latest when that is ahead */
		unsigned long long hi = 0, lo = 0;
		CHECK(2 == sscanf(tid, "%8llx-%4llx", &hi, &lo));
		CHECK((long long)((hi << 16) | lo) >= clock_us / 1000);
		memcpy(prev, tid, sizeof prev);
	}
	{
		const char *recs;
		CHECK(!claim(t, "I", 3600000000LL, prev, &recs));
	}
	lg_graph_txn_abort(t);
	lg_graph_close(g);
	clock_us = t0;
}

static size_t bulk(lg_graph_txn_t t, const char *json){
	uint8_t *res;
	size_t rn, cnt = 0;
	CHECK(0 == lg_value_encode(NULL, json, strlen(json), &res, &rn));
	CHECK(0 == lg_task_update(t, res, rn, clock_us, &cnt));
	lg_mem_free(res);
	return cnt;
}

static size_t inject_query(lg_graph_txn_t t, const char *adapter, const char *filter, lg_err_t *err){
	lg_ql_budget_t bud;
	lg_ql_budget_init(&bud, lg);
	size_t cnt = 0;
	*err = lg_task_inject_flow(t, &bud, adapter, NULL, filter, &cnt);
	return cnt;
}

/* A filter change only affects future stream reads. Records already buffered by the old filter, and explicitly injected
 * records, remain claimable even when they do not match the new filter. */
static void test_filter_keeps_buffer(void){
	const char *body = "{\"adapters\":{\"F\":{\"query\":\"n(type='foo')\",\"filter\":\"1(color='red')\",\"limit\":1}},"
	                   "\"nodes\":[{\"type\":\"foo\",\"value\":\"1\",\"color\":\"red\"},"
	                   "{\"type\":\"foo\",\"value\":\"2\",\"color\":\"red\"},"
	                   "{\"type\":\"foo\",\"value\":\"3\",\"color\":\"blue\"}]}";
	init_t in = { body };
	char id[LG_JOB_ID_MAX + 1];
	CHECK(0 == t_job_create(lg, NULL, NULL, init_body, &in, id));
	lg_graph_t g;
	lg_graph_txn_t t = begin(&g, id, 0);
	char tid[LG_TASK_ID_LEN + 1];
	const char *recs;
	CHECK(claim(t, "F", 60000000, tid, &recs) && strstr(recs, "\"value\":\"1\"") && queued_of(t, "F") == 1);
	lg_err_t err;
	CHECK(inject_query(t, "F", "1(value='3')", &err) == 1 && !err && queued_of(t, "F") == 2);
	unsigned long long pos = flow_num(t, "F", "pos");
	CHECK(0 == cfg_post(t, "F", "{\"filter\":\"1(color='blue')\"}"));
	CHECK(flow_num(t, "F", "pos") == pos && queued_of(t, "F") == 2);
	CHECK(claim(t, "F", 60000000, tid, &recs) && strstr(recs, "\"value\":\"2\"") && queued_of(t, "F") == 1);
	CHECK(claim(t, "F", 60000000, tid, &recs) && strstr(recs, "\"value\":\"3\"") && queued_of(t, "F") == 0);
	CHECK(!claim(t, "F", 60000000, tid, &recs)); /* the filter change does not replay old transactions */
	post_txn(t, "{\"nodes\":[{\"type\":\"foo\",\"value\":\"4\",\"color\":\"red\"},"
	            "{\"type\":\"foo\",\"value\":\"5\",\"color\":\"blue\"}]}");
	CHECK(claim(t, "F", 60000000, tid, &recs) && strstr(recs, "\"value\":\"5\"") && !strstr(recs, "\"value\":\"4\""));
	CHECK(!claim(t, "F", 60000000, tid, &recs));
	lg_graph_txn_abort(t);
	lg_graph_close(g);
}

/* pos is a txn id, with the old lg-lite rules: >= 1 is absolute (1 is the start, a position past the end is the end), below 1 counts txns back
 * from now (0 = now); a new flow starts from now and a changed query keeps pos; any change of pos drops the buffer */
static void test_pos(void){
	const char *body = "{\"adapters\":{\"A\":{\"query\":\"n(type='foo')\",\"limit\":1}},"
	                   "\"nodes\":[{\"type\":\"foo\",\"value\":\"1\"},{\"type\":\"foo\",\"value\":\"2\"},{\"type\":\"foo\",\"value\":\"3\"}]}";
	init_t in = { body };
	char id[LG_JOB_ID_MAX + 1];
	CHECK(0 == t_job_create(lg, NULL, NULL, init_body, &in, id));
	lg_graph_t g;
	lg_graph_txn_t t = begin(&g, id, 0);
	char tid[LG_TASK_ID_LEN + 1];
	const char *recs;

	/* the nodes and the flow were made in one request: the flow streams them, and having read them it sits at the end */
	CHECK(drain(t, "A") == 3);
	lg_txnid_t t3 = lg_graph_txn_next_id(t);
	CHECK(flow_num(t, "A", "pos") == t3);
	/* rewinding serves the data again; the buffer a claim left behind is dropped with the move */
	CHECK(0 == cfg_post(t, "A", "{\"pos\":1}"));
	CHECK(flow_num(t, "A", "pos") == 1);
	CHECK(claim(t, "A", 3600000000LL, tid, &recs) && flow_num(t, "A", "qlen") == 2);
	CHECK(0 == cfg_post(t, "A", "{\"pos\":1}")); /* a real move (the claim had read to the end) */
	CHECK(flow_num(t, "A", "qlen") == 0);
	CHECK(0 == cfg_post(t, "A", "{\"pos\":0}"));
	CHECK(flow_num(t, "A", "pos") == t3);
	CHECK(drain(t, "A") == 0);
	/* 0 is now: data written from here on is served */
	post_txn(t, "{\"nodes\":[{\"type\":\"foo\",\"value\":\"4\"}]}");
	lg_txnid_t t4 = t3; /* the txn of node 4 */
	CHECK(lg_graph_txn_next_id(t) == t4 + 1);
	CHECK(drain(t, "A") == 1 && flow_num(t, "A", "pos") == t4 + 1);
	/* a txn of two records (a node and its two props' worth: two nodes) is one position step */
	post_txn(t, "{\"nodes\":[{\"type\":\"foo\",\"value\":\"5\"},{\"type\":\"foo\",\"value\":\"6\"}]}");
	lg_txnid_t t5 = t4 + 1; /* the txn of nodes 5 and 6 */
	CHECK(lg_graph_txn_next_id(t) == t5 + 1);

	/* >= 1 is an absolute txn id: the flow reads from that txn on */
	CHECK(0 == cfg_post(t, "A", "{\"pos\":4}"));
	CHECK(flow_num(t, "A", "pos") == 4);
	CHECK(0 == cfg_post(t, "A", "{\"pos\":1}"));
	char pos_t[32];
	snprintf(pos_t, sizeof pos_t, "{\"pos\":%llu}", (unsigned long long)t4);
	CHECK(0 == cfg_post(t, "A", pos_t));
	CHECK(flow_num(t, "A", "pos") == t4 && drain(t, "A") == 3); /* 4, 5, 6 */
	snprintf(pos_t, sizeof pos_t, "{\"pos\":%llu}", (unsigned long long)t5);
	CHECK(0 == cfg_post(t, "A", pos_t));
	CHECK(drain(t, "A") == 2); /* 5, 6 */

	/* below 1 counts txns back from now, not records: -1 is the last txn (two records), -2 the one before it */
	CHECK(0 == cfg_post(t, "A", "{\"pos\":-1}"));
	CHECK(flow_num(t, "A", "pos") == t5 && drain(t, "A") == 2);
	CHECK(0 == cfg_post(t, "A", "{\"pos\":-2}"));
	CHECK(flow_num(t, "A", "pos") == t4 && drain(t, "A") == 3);

	/* a position past the end is the end, not an error */
	CHECK(0 == cfg_post(t, "A", "{\"pos\":99999999}"));
	CHECK(flow_num(t, "A", "pos") == t5 + 1 && drain(t, "A") == 0);
	CHECK(0 == cfg_post(t, "A", "{\"pos\":-99999999}")); /* far back: the beginning */
	CHECK(flow_num(t, "A", "pos") == 1);
	CHECK(drain(t, "A") == 6);

	/* a new flow without pos starts from now; with pos 1 it starts at the beginning */
	CHECK(0 == cfg_post(t, "N", "{\"query\":\"n(type='foo')\",\"limit\":1}"));
	CHECK(flow_num(t, "N", "pos") == lg_graph_txn_next_id(t));
	CHECK(drain(t, "N") == 0);
	post_txn(t, "{\"nodes\":[{\"type\":\"foo\",\"value\":\"7\"}]}");
	CHECK(drain(t, "N") == 1);
	CHECK(0 == cfg_post(t, "M", "{\"query\":\"n(type='foo')\",\"limit\":1,\"pos\":1}"));
	CHECK(drain(t, "M") == 7);

	/* a changed query keeps pos (and the rest of the config) instead of starting over */
	unsigned long long before = flow_num(t, "N", "pos");
	CHECK(0 == cfg_post(t, "N", "{\"query\":\"n(type='foo', value='7')\"}"));
	CHECK(flow_num(t, "N", "pos") == before && drain(t, "N") == 0);
	CHECK(0 == cfg_post(t, "N", "{\"pos\":1}"));
	CHECK(drain(t, "N") == 1);
	lg_graph_txn_abort(t);
	lg_graph_close(g);
}

/* a flow made inside a request starts at the txn that request is part of, so it streams what the request goes on to write */
static void test_request_flow(void){
	const char *body = "{\"adapters\":{\"R\":{\"query\":\"n(type='foo')\",\"limit\":10}},"
	                   "\"nodes\":[{\"type\":\"foo\",\"value\":\"1\"},{\"type\":\"foo\",\"value\":\"2\"}]}";
	init_t in = { body };
	char id[LG_JOB_ID_MAX + 1];
	CHECK(0 == t_job_create(lg, NULL, NULL, init_body, &in, id));
	lg_graph_t g;
	lg_graph_txn_t t = begin(&g, id, 0);
	char tid[LG_TASK_ID_LEN + 1];
	const char *recs;

	/* the job was made with the flow and its data in one request: the flow sits at that txn, not after it */
	lg_node_t *n = t_node_lookup(t, "foo", 3, "1", 1, 0);
	CHECK(n);
	lg_txnid_t req = lg_graph_log_txnid(t, n->id);
	lg_mem_free(n);
	CHECK(req >= 1 && flow_num(t, "R", "pos") == req);
	CHECK(claim(t, "R", 3600000000LL, tid, &recs));
	CHECK(count_str(recs, "\"value\":\"") == 2 && strstr(recs, "\"value\":\"1\"") && strstr(recs, "\"value\":\"2\""));
	CHECK(flow_num(t, "R", "pos") == lg_graph_txn_next_id(t) && !claim(t, "R", 3600000000LL, tid, &recs));

	/* the same in a request that goes on in this write txn: the flow is at the txn this request will finish as, and what the request
	 * writes after it is not a txn yet, so a claim does not see it until the txn is split or committed */
	CHECK(0 == lg_graph_txn_split(t));
	lg_txnid_t pending = lg_graph_txn_next_id(t);
	post(t, "{\"adapters\":{\"S\":{\"query\":\"n(type='bar')\",\"limit\":10}},\"nodes\":[{\"type\":\"bar\",\"value\":\"x\"}]}");
	CHECK(lg_graph_txn_next_id(t) == pending && flow_num(t, "S", "pos") == pending);
	CHECK(!claim(t, "S", 3600000000LL, tid, &recs));
	CHECK(0 == lg_graph_txn_split(t) && lg_graph_txn_next_id(t) == pending + 1);
	CHECK(claim(t, "S", 3600000000LL, tid, &recs) && count_str(recs, "\"value\":\"") == 1 && strstr(recs, "\"value\":\"x\""));
	lg_graph_txn_abort(t);
	lg_graph_close(g);
}

static const char *flow_at(unsigned long long pos){
	static char js[256];
	snprintf(js, sizeof js, "{\"query\":\"n(type='foo')\",\"limit\":1,\"enabled\":true,\"autotask\":true,\"current\":true,\"pos\":%llu,\"start\":1}", pos);
	return js;
}

static lg_err_t restore(lg_graph_txn_t t, const char *name, const char *json){
	uint8_t *b;
	size_t n;
	CHECK(0 == lg_value_encode(NULL, json, strlen(json), &b, &n));
	lg_err_t r = lg_flow_restore(t, name, strlen(name), b, n);
	lg_mem_free(b);
	return r;
}

/* a restored flow keeps its pos as given, which must be a txn of this graph (1 .. next_id); the flow carries no log bound of its own */
static void test_flow_restore(void){
	const char *body = "{\"nodes\":[{\"type\":\"foo\",\"value\":\"1\"},{\"type\":\"foo\",\"value\":\"2\"}]}";
	init_t in = { body };
	char id[LG_JOB_ID_MAX + 1];
	CHECK(0 == t_job_create(lg, NULL, NULL, init_body, &in, id));
	lg_graph_t g;
	lg_graph_txn_t t = begin(&g, id, 0);
	const lg_txnid_t next = lg_graph_txn_next_id(t);
	char js[256];
	CHECK(LG_E_BAD_ARG == restore(t, "R0", flow_at(0)));
	CHECK(LG_E_BAD_ARG == restore(t, "R0", flow_at(next + 1)));
	CHECK(LG_E_BAD_ARG == restore(t, "R0", flow_at(1ULL << 40)));
	/* the old shape carried an `end` for the log: a flow has no such member now */
	snprintf(js, sizeof js, "{\"query\":\"n(type='foo')\",\"limit\":1,\"enabled\":true,\"current\":true,\"pos\":1,\"end\":%llu}", (unsigned long long)next);
	CHECK(LG_E_BAD_ARG == restore(t, "R0", js));
	CHECK(0 == lg_graph_txn_error(t));

	CHECK(0 == restore(t, "R1", flow_at(1)));
	CHECK(flow_num(t, "R1", "pos") == 1 && drain(t, "R1") == 2);
	CHECK(0 == restore(t, "R2", flow_at(next)));
	CHECK(flow_num(t, "R2", "pos") == next && drain(t, "R2") == 0);
	/* the txn this write txn is making is one the flow may be restored past, though next_id has not moved */
	post(t, "{\"nodes\":[{\"type\":\"foo\",\"value\":\"3\"}]}");
	CHECK(lg_graph_txn_next_id(t) == next);
	CHECK(0 == restore(t, "R3", flow_at(next + 1)));
	CHECK(LG_E_BAD_ARG == restore(t, "R3", flow_at(next + 2)));
	lg_graph_txn_abort(t);
	lg_graph_close(g);
}

/* a record shows its entities as they were at the end of the transaction it matched in (lg-lite's snapped position), whenever
 * it is claimed and however often it is read: a claimed record, a buffered one claimed later, a task read again, and an
 * injected one (the end of the injecting transaction) all keep the values of then, not of the claim */
static void test_record_pos(void){
	const char *body = "{\"adapters\":{\"P\":{\"query\":\"n(type='foo')\",\"limit\":1}},"
	                   "\"nodes\":[{\"type\":\"foo\",\"value\":\"a\",\"color\":\"red\"},{\"type\":\"foo\",\"value\":\"b\",\"color\":\"red\"}]}";
	init_t in = { body };
	char id[LG_JOB_ID_MAX + 1];
	CHECK(0 == t_job_create(lg, NULL, NULL, init_body, &in, id));
	lg_graph_t g;
	lg_graph_txn_t t = begin(&g, id, 0);
	/* both nodes turn blue after they matched: color is not tested, so this txn makes no match */
	post_txn(t, "{\"nodes\":[{\"type\":\"foo\",\"value\":\"a\",\"color\":\"blue\"},{\"type\":\"foo\",\"value\":\"b\",\"color\":\"blue\"}]}");
	char tid[LG_TASK_ID_LEN + 1], first[LG_TASK_ID_LEN + 1];
	const char *recs;
	CHECK(claim(t, "P", 3600000000LL, tid, &recs) && count_str(recs, "\"color\":\"red\"") == 1 && !strstr(recs, "blue"));
	memcpy(first, tid, sizeof tid);
	CHECK(queued_of(t, "P") == 1);
	post_txn(t, "{\"nodes\":[{\"type\":\"foo\",\"value\":\"b\",\"color\":\"green\"}]}");
	/* the buffered match kept its position */
	CHECK(claim(t, "P", 3600000000LL, tid, &recs) && count_str(recs, "\"color\":\"red\"") == 1 && !strstr(recs, "blue") && !strstr(recs, "green"));
	/* a task read again shows what its claim did */
	lg_jbuf_t b = { 0 };
	CHECK(0 == lg_task_get(t, first, NULL, &b));
	const char *s = text(&b);
	CHECK(count_str(s, "\"color\":\"red\"") == 1 && !strstr(s, "blue"));
	free(b.p);
	/* an injected match shows the end of the injecting transaction */
	lg_err_t err;
	CHECK(inject_query(t, "P", NULL, &err) == 2 && !err);
	CHECK(0 == lg_graph_txn_split(t));
	post_txn(t, "{\"nodes\":[{\"type\":\"foo\",\"value\":\"a\",\"color\":\"black\"},{\"type\":\"foo\",\"value\":\"b\",\"color\":\"black\"}]}");
	CHECK(claim(t, "P", 3600000000LL, tid, &recs) && count_str(recs, "\"color\":\"blue\"") == 1 && !strstr(recs, "black"));
	CHECK(claim(t, "P", 3600000000LL, tid, &recs) && count_str(recs, "\"color\":\"green\"") == 1 && !strstr(recs, "black"));
	/* a node deleted after it matched still shows as it was */
	post_txn(t, "{\"nodes\":[{\"type\":\"foo\",\"value\":\"c\",\"color\":\"white\"}]}");
	post_txn(t, "{\"nodes\":[{\"type\":\"foo\",\"value\":\"c\",\"$delete\":true}]}");
	CHECK(claim(t, "P", 3600000000LL, tid, &recs) && count_str(recs, "\"color\":\"white\"") == 1);
	lg_graph_txn_abort(t);
	lg_graph_close(g);
}

/* autotask false: the stream makes no tasks, but injection and the flow query still can; switching it on serves what the stream has */
static void test_autotask(void){
	const char *body = "{\"adapters\":{\"X\":{\"query\":\"n(type='foo')\",\"limit\":1,\"autotask\":false}},"
	                   "\"nodes\":[{\"type\":\"foo\",\"value\":\"1\"},{\"type\":\"foo\",\"value\":\"2\"},{\"type\":\"bar\",\"value\":\"3\"}]}";
	init_t in = { body };
	char id[LG_JOB_ID_MAX + 1];
	CHECK(0 == t_job_create(lg, NULL, NULL, init_body, &in, id));
	lg_graph_t g;
	lg_graph_txn_t t = begin(&g, id, 0);
	lg_jbuf_t b = { 0 };
	CHECK(0 == lg_flow_get(t, "X", clock_us, &b));
	CHECK(strstr(text(&b), "\"autotask\":false"));

	CHECK(!lg_task_has_open(t, "X") && drain(t, "X") == 0);
	lg_err_t err;
	CHECK(inject_query(t, "X", NULL, &err) == 2 && !err);
	CHECK(lg_task_has_open(t, "X") && count_tasks(t, NULL) == 0 && queued_of(t, "X") == 2);
	CHECK(inject_query(t, "X", "1(value='2')", &err) == 1 && !err);
	CHECK(queued_of(t, "X") == 3);
	CHECK(drain(t, "X") == 3 && queued_of(t, "X") == 0);
	/* an adapter without a flow */
	inject_query(t, "nope", NULL, &err);
	CHECK(err == LG_E_NOT_FOUND);
	/* injecting by query does not move the stream: switching autotask on serves the graph that is already there */
	CHECK(0 == cfg_post(t, "X", "{\"autotask\":true}"));
	CHECK(lg_task_has_open(t, "X") && drain(t, "X") == 2);
	/* disabling the flow leaves injection working and the claims stopped */
	CHECK(0 == cfg_post(t, "X", "{\"enabled\":false}"));
	CHECK(inject_query(t, "X", NULL, &err) == 2 && !err);
	CHECK(!lg_task_has_open(t, "X") && drain(t, "X") == 0);
	CHECK(0 == cfg_post(t, "X", "{\"enabled\":true}"));
	CHECK(drain(t, "X") == 2);
	lg_graph_txn_abort(t);
	lg_graph_close(g);
}

/* a burst of tasks made in one millisecond keeps its creation order: task ids come from the context's generator, which counts */
static void test_task_burst(void){
	char body[2048];
	size_t o = (size_t)snprintf(body, sizeof body, "{\"adapters\":{\"B\":{\"query\":\"n(type='foo')\",\"limit\":1,\"autotask\":false}},\"nodes\":[");
	for(int i = 0; i < 30; i++)
		o += (size_t)snprintf(body + o, sizeof body - o, "%s{\"type\":\"foo\",\"value\":\"%d\"}", i ? "," : "", i);
	snprintf(body + o, sizeof body - o, "]}");
	init_t in = { body };
	char id[LG_JOB_ID_MAX + 1];
	CHECK(0 == t_job_create(lg, NULL, NULL, init_body, &in, id));
	lg_graph_t g;
	lg_graph_txn_t t = begin(&g, id, 0);
	lg_err_t err;
	CHECK(inject_query(t, "B", NULL, &err) == 30 && !err);
	unsigned long long prev = 0;
	for(int i = 0; i < 30; i++){
		char tid[LG_TASK_ID_LEN + 1];
		const char *recs;
		unsigned long long rid;
		CHECK(claim(t, "B", 3600000000LL, tid, &recs) && 1 == rec_ids(recs, &rid, 1));
		CHECK(rid > prev);
		prev = rid;
	}
	{
		char tid[LG_TASK_ID_LEN + 1];
		const char *recs;
		CHECK(!claim(t, "B", 3600000000LL, tid, &recs));
	}
	lg_graph_txn_abort(t);
	lg_graph_close(g);
}

/* a claim passes over many active tasks that have not expired, finds the one queued behind them, and hands each out
 * again once its own timeout is past */
static void test_claim_past_active(void){
	enum { N = 200 };
	char body[8192];
	size_t o = (size_t)snprintf(body, sizeof body, "{\"adapters\":{\"K\":{\"query\":\"n(type='foo')\",\"limit\":1,\"autotask\":false}},\"nodes\":[");
	for(int i = 0; i < N + 1; i++)
		o += (size_t)snprintf(body + o, sizeof body - o, "%s{\"type\":\"foo\",\"value\":\"%d\"}", i ? "," : "", i);
	snprintf(body + o, sizeof body - o, "]}");
	init_t in = { body };
	char id[LG_JOB_ID_MAX + 1];
	CHECK(0 == t_job_create(lg, NULL, NULL, init_body, &in, id));
	lg_graph_t g;
	lg_graph_txn_t t = begin(&g, id, 0);
	const int64_t t0 = clock_us;
	lg_err_t err;
	CHECK(inject_query(t, "K", NULL, &err) == N + 1 && !err);
	char tid[LG_TASK_ID_LEN + 1];
	const char *recs;
	for(int i = 0; i < N; i++)
		CHECK(claim(t, "K", 100000000, tid, &recs));
	clock_us = t0 + 50000000;
	CHECK(claim(t, "K", 100000000, tid, &recs)); /* the one queued behind N active tasks */
	CHECK(!claim(t, "K", 100000000, tid, &recs));
	clock_us = t0 + 99000000;
	CHECK(!claim(t, "K", 100000000, tid, &recs));
	clock_us = t0 + 101000000;
	size_t again = 0;
	while(claim(t, "K", 100000000, tid, &recs))
		again++;
	CHECK(again == N);
	clock_us = t0 + 151000000;
	CHECK(claim(t, "K", 100000000, tid, &recs));
	CHECK(!claim(t, "K", 100000000, tid, &recs));
	lg_graph_txn_abort(t);
	lg_graph_close(g);
	clock_us = t0;
}

static int flow_autotask(lg_graph_txn_t t, const char *adapter, const char *query){
	lg_flow_iter_t *fi;
	CHECK(0 == lg_flow_open(t, adapter, clock_us, &fi));
	const lg_flow_info_t *i;
	int at = -1;
	while((i = lg_flow_next(fi)))
		if(!strcmp(i->query, query))
			at = i->autotask;
	lg_flow_close(fi);
	CHECK(at >= 0);
	return at;
}

/* as in old lg-lite, a flow made current takes autotask from the one it replaces: a retired flow (autotask off) brought back makes tasks again */
static void test_retired_autotask(void){
	const char *body = "{\"adapters\":{\"X\":{\"query\":\"n(type='foo')\"}},\"nodes\":[{\"type\":\"foo\",\"value\":\"1\"}]}";
	init_t in = { body };
	char id[LG_JOB_ID_MAX + 1];
	CHECK(0 == t_job_create(lg, NULL, NULL, init_body, &in, id));
	lg_graph_t g;
	lg_graph_txn_t t = begin(&g, id, 0);
	CHECK(flow_autotask(t, "X", "n(type='foo')") == 1);
	CHECK(0 == cfg_post(t, "X", "{\"query\":\"n(type='bar')\"}"));
	CHECK(flow_autotask(t, "X", "n(type='foo')") == 0 && flow_autotask(t, "X", "n(type='bar')") == 1);
	CHECK(0 == cfg_post(t, "X", "{\"query\":\"n(type='foo')\"}"));
	CHECK(flow_autotask(t, "X", "n(type='foo')") == 1 && flow_autotask(t, "X", "n(type='bar')") == 0);
	/* an explicit autotask still wins */
	CHECK(0 == cfg_post(t, "X", "{\"query\":\"n(type='bar')\",\"autotask\":false}"));
	CHECK(flow_autotask(t, "X", "n(type='bar')") == 0 && flow_autotask(t, "X", "n(type='foo')") == 0);
	lg_graph_txn_abort(t);
	lg_graph_close(g);
}

/* a timeout is 0 to 4e6 s wherever it is given */
static void test_timeout_bound(void){
	const char *body = "{\"adapters\":{\"T\":{\"query\":\"n(type='foo')\"}},\"nodes\":[{\"type\":\"foo\",\"value\":\"1\"}]}";
	init_t in = { body };
	char id[LG_JOB_ID_MAX + 1];
	CHECK(0 == t_job_create(lg, NULL, NULL, init_body, &in, id));
	lg_graph_t g;
	lg_graph_txn_t t = begin(&g, id, 0);
	CHECK(LG_E_BAD_ARG == cfg_post(t, "T", "{\"timeout\":4000001}"));
	CHECK(LG_E_BAD_ARG == cfg_post(t, "T", "{\"timeout\":-1}"));
	CHECK(0 == cfg_post(t, "T", "{\"timeout\":4000000}"));
	lg_flow_iter_t *fi;
	CHECK(0 == lg_flow_open(t, "T", clock_us, &fi));
	const lg_flow_info_t *i = lg_flow_next(fi);
	CHECK(i && i->timeout_ms == 4000000000u);
	lg_flow_close(fi);
	const char *recs;
	char tid[LG_TASK_ID_LEN + 1];
	CHECK(claim(t, "T", 0, tid, &recs));
	CHECK(bulk(t, "{\"update\":{\"timeout\":4000000}}") == 1);
	uint8_t *res;
	size_t rn, cnt;
	const char *bad = "{\"update\":{\"timeout\":4000001}}";
	CHECK(0 == lg_value_encode(NULL, bad, strlen(bad), &res, &rn));
	CHECK(LG_E_BAD_ARG == lg_task_update(t, res, rn, clock_us, &cnt));
	lg_mem_free(res);
	lg_graph_txn_abort(t);
	lg_graph_close(g);
}

/* the native lg_flow_set writes every field the jsb config does, and the overlay reports them back */
static void test_flow_set_native(void){
	const char *body = "{\"adapters\":{\"N\":{\"query\":\"n(type='foo')\"}},\"nodes\":[{\"type\":\"foo\",\"value\":\"1\"},{\"type\":\"foo\",\"value\":\"2\"}]}";
	init_t in = { body };
	char id[LG_JOB_ID_MAX + 1];
	CHECK(0 == t_job_create(lg, NULL, NULL, init_body, &in, id));
	lg_graph_t g;
	lg_graph_txn_t t = begin(&g, id, 0);
	lg_flow_cfg_t c = { 0 };
	CHECK(LG_E_BAD_ARG == lg_flow_set(t, "", &c));
	CHECK(LG_E_BAD_ARG == lg_flow_set(t, "N", NULL));
	c.set = LG_FLOW_SET_FILTER | LG_FLOW_SET_LIMIT | LG_FLOW_SET_TIMEOUT | LG_FLOW_SET_ENABLED | LG_FLOW_SET_AUTOTASK | LG_FLOW_SET_POS;
	c.query = "n(type='foo')";
	c.filter = "n(value='1')";
	c.limit = 7;
	c.timeout_ms = 2500;
	c.enabled = 0;
	c.autotask = 0;
	c.pos = 1;
	CHECK(0 == lg_flow_set(t, "N", &c));
	lg_flow_iter_t *fi;
	CHECK(0 == lg_flow_open(t, "N", clock_us, &fi));
	const lg_flow_info_t *i = lg_flow_next(fi);
	CHECK(i && !strcmp(i->filter, "n(value='1')") && i->limit == 7 && i->timeout_ms == 2500 && !i->enabled && !i->autotask);
	lg_flow_close(fi);
	lg_jbuf_t b = { 0 };
	CHECK(0 == lg_flow_overlay(t, &b));
	const char *o = text(&b);
	CHECK(strstr(o, "\"filter\":\"n(value='1')\"") && strstr(o, "\"limit\":7") && strstr(o, "\"enabled\":false"));
	/* the flow's stored filter does not apply to an injection by query (an explicit one does), and a flow read shows it */
	lg_err_t err;
	CHECK(inject_query(t, "N", NULL, &err) == 2 && !err);
	CHECK(inject_query(t, "N", "1(value='2')", &err) == 1 && !err);
	CHECK(0 == lg_flow_get(t, "N", clock_us, &b));
	CHECK(strstr(text(&b), "\"filter\":\"n(value='1')\""));
	/* a NULL filter clears it; enabled and autotask can come back on */
	c.set = LG_FLOW_SET_FILTER | LG_FLOW_SET_ENABLED | LG_FLOW_SET_AUTOTASK;
	c.query = NULL;
	c.filter = NULL;
	c.enabled = c.autotask = 1;
	CHECK(0 == lg_flow_set(t, "N", &c));
	CHECK(0 == lg_flow_open(t, "N", clock_us, &fi));
	i = lg_flow_next(fi);
	CHECK(i && !*i->filter && i->enabled && i->autotask && i->limit == 7);
	lg_flow_close(fi);
	lg_graph_txn_abort(t);
	lg_graph_close(g);
}

/* a refused native config writes nothing, the buffer included; a new query is checked against the filter the same write
 * gives, not the one it would have inherited; an adapter name starting with '$' is refused, not skipped */
static void test_flow_set_refused(void){
	const char *body = "{\"adapters\":{\"N\":{\"query\":\"n(type='foo')->e()->n()\",\"limit\":1}},"
	                   "\"chains\":[[{\"type\":\"foo\",\"value\":\"1\"},{\"type\":\"e\"},{\"type\":\"bar\",\"value\":\"x\"}],"
	                   "[{\"type\":\"foo\",\"value\":\"2\"},{\"type\":\"e\"},{\"type\":\"bar\",\"value\":\"y\"}],"
	                   "[{\"type\":\"foo\",\"value\":\"3\"},{\"type\":\"e\"},{\"type\":\"bar\",\"value\":\"z\"}]]}";
	init_t in = { body };
	char id[LG_JOB_ID_MAX + 1];
	CHECK(0 == t_job_create(lg, NULL, NULL, init_body, &in, id));
	lg_graph_t g;
	lg_graph_txn_t t = begin(&g, id, 0);
	char tid[LG_TASK_ID_LEN + 1];
	const char *recs;
	CHECK(claim(t, "N", 1000000, tid, &recs));
	CHECK(queued_of(t, "N") == 2);
	/* abandoning the old flow (drain 0) with a filter that does not fit the new query: refused, and the buffer stays */
	lg_flow_cfg_t c = { 0 };
	c.set = LG_FLOW_SET_FILTER | LG_FLOW_SET_DRAIN;
	c.query = "n(type='foo')->e()->n(type='bar')";
	c.filter = "9(value='x')";
	c.drain = 0;
	CHECK(LG_E_BAD_ARG == lg_flow_set(t, "N", &c));
	CHECK(0 == lg_graph_txn_error(t));
	CHECK(queued_of(t, "N") == 2 && drain(t, "N") == 2);
	/* a filter that fits only the old query: switching query with a filter that fits the new one is taken in one write */
	c = (lg_flow_cfg_t){ 0 };
	c.set = LG_FLOW_SET_FILTER;
	c.filter = "2(value='x')";
	CHECK(0 == lg_flow_set(t, "N", &c));
	c.query = "n(type='foo')";
	c.filter = "";
	CHECK(0 == lg_flow_set(t, "N", &c));
	c.query = "n(type='bar')";
	c.filter = "1(value='y')";
	CHECK(0 == lg_flow_set(t, "N", &c));
	lg_jbuf_t b = { 0 };
	CHECK(0 == lg_flow_get(t, "N", clock_us, &b));
	const char *got = text(&b);
	CHECK(strstr(got, "\"query\":\"n(type='bar')\"") && strstr(got, "\"filter\":\"1(value='y')\""));
	/* a '$' name is ingest's, so it would be skipped: refused */
	c = (lg_flow_cfg_t){ 0 };
	c.query = "n(type='foo')";
	CHECK(LG_E_BAD_ARG == lg_flow_set(t, "$z", &c));
	lg_flow_iter_t *fi;
	CHECK(LG_E_NOT_FOUND == lg_flow_open(t, "$z", clock_us, &fi));
	lg_graph_txn_abort(t);
	lg_graph_close(g);
}

/* restores task `obj` (JSON) into t: what lg_task_restore says */
static lg_err_t task_restore_json(lg_graph_txn_t t, const char *obj){
	uint8_t *v;
	size_t vn;
	CHECK(0 == lg_value_encode(NULL, obj, strlen(obj), &v, &vn));
	lg_err_t r = lg_task_restore(t, v, vn - 1, lg_graph_txn_next_id(t) + 1000);
	lg_mem_free(v);
	return r;
}

/* obj with the number of member `name` replaced by `val`, in out */
static void with_member(const char *obj, const char *name, const char *val, char *out, size_t on){
	char key[64];
	snprintf(key, sizeof key, "\"%s\":", name);
	const char *at = strstr(obj, key);
	CHECK(at);
	at += strlen(key);
	size_t end = strcspn(at, ",}");
	CHECK((size_t)snprintf(out, on, "%.*s%s%s", (int)(at - obj), obj, val, at + end) < on);
}

/* a restored task's times are never negative (an active one's lease end is keyed unsigned, so it would break every claim of
 * its adapter), and each member comes once */
static void test_task_restore_refusals(void){
	const char *body = "{\"adapters\":{\"S\":{\"query\":\"n(type='foo')\"}},\"nodes\":[{\"type\":\"foo\",\"value\":\"1\"}]}";
	init_t in = { body };
	char id[LG_JOB_ID_MAX + 1];
	CHECK(0 == t_job_create(lg, NULL, NULL, init_body, &in, id));
	lg_graph_t g;
	lg_graph_txn_t t = begin(&g, id, 0);
	char tid[LG_TASK_ID_LEN + 1], last[LG_TASK_ID_LEN + 1];
	const char *recs;
	CHECK(claim(t, "S", 60000000, tid, &recs));
	lg_jbuf_t b = { 0 };
	size_t n;
	int more;
	lg_jbuf_byte(&b, JSB_ARR);
	CHECK(0 == lg_task_dump(t, NULL, 10, &b, &n, last, &more) && n == 1);
	lg_jbuf_byte(&b, JSB_ARR_END);
	char dumped[2048], obj[2048], bad[4096];
	snprintf(dumped, sizeof dumped, "%s", text(&b));
	const char *o = strchr(dumped, '{'), *e = strrchr(dumped, '}');
	CHECK(o && e);
	snprintf(obj, sizeof obj, "%.*s", (int)(e - o + 1), o);
	CHECK(0 == lg_task_delete(t, tid));
	with_member(obj, "updated", "-100000000", bad, sizeof bad);
	CHECK(LG_E_BAD_ARG == task_restore_json(t, bad));
	with_member(obj, "claimed", "-1", bad, sizeof bad);
	CHECK(LG_E_BAD_ARG == task_restore_json(t, bad));
	snprintf(bad, sizeof bad, "{\"retries\":3,%s", obj + 1);
	CHECK(LG_E_BAD_ARG == task_restore_json(t, bad));
	CHECK(0 == lg_graph_txn_error(t));
	CHECK(0 == task_restore_json(t, obj));
	CHECK(claim(t, "S", 60000000, tid, &recs) == 0); /* restored active with its lease running: nothing to claim, no CORRUPT */
	CHECK(count_tasks(t, "active") == 1);
	lg_graph_txn_abort(t);
	lg_graph_close(g);
}

/* a claim with a read ahead (as lgd claims): what was read is replayed; what committed after it is read in the write txn; a read
 * that another claim overtook is stale, and writes nothing; and an open task needs no read at all */
static int claim_prepped(lg_graph_txn_t t, const char *adapter, const lg_claim_sel_t *sel, lg_claim_prep_t *prep,
                         char tid[LG_TASK_ID_LEN + 1], const char **recs){
	lg_jbuf_t b = { 0 };
	int found;
	lg_jbuf_byte(&b, JSB_ARR);
	CHECK(0 == lg_task_claim(t, adapter, sel, clock_us, 60000000, prep, tid, &b, &found));
	lg_jbuf_byte(&b, JSB_ARR_END);
	*recs = text(&b);
	return found;
}

static void test_claim_read_ahead(void){
	const char *body = "{\"adapters\":{\"R\":{\"query\":\"n(type='foo')\",\"limit\":3}},\"nodes\":[{\"type\":\"foo\",\"value\":\"1\"}]}";
	init_t in = { body };
	char id[LG_JOB_ID_MAX + 1];
	CHECK(0 == t_job_create(lg, NULL, NULL, init_body, &in, id));
	lg_graph_t g;
	lg_graph_txn_t t = begin(&g, id, 0);
	char tid[LG_TASK_ID_LEN + 1], tid2[LG_TASK_ID_LEN + 1];
	const char *recs;
	/* read ahead to the end, then a txn commits: the claim takes both, the second read in its write txn */
	lg_claim_prep_t *prep;
	CHECK(0 == lg_task_claim_prep(t, "R", NULL, clock_us, &prep));
	post_txn(t, "{\"nodes\":[{\"type\":\"foo\",\"value\":\"2\"}]}");
	CHECK(claim_prepped(t, "R", NULL, prep, tid, &recs) && !lg_claim_prep_stale(prep));
	CHECK(count_str(recs, "\"value\":\"") == 2 && strstr(recs, "\"value\":\"1\"") && strstr(recs, "\"value\":\"2\""));
	lg_claim_prep_free(prep);
	/* two claims of one record each read the same flow; the first builds from it, so the second's read is stale and it
	 * writes nothing; read again, it takes the next txn */
	post_txn(t, "{\"nodes\":[{\"type\":\"foo\",\"value\":\"3\"}]}");
	post_txn(t, "{\"nodes\":[{\"type\":\"foo\",\"value\":\"4\"}]}");
	lg_claim_sel_t one = { NULL, 0, NULL, 0, 1, NULL };
	lg_claim_prep_t *a, *b;
	CHECK(0 == lg_task_claim_prep(t, "R", &one, clock_us, &a) && 0 == lg_task_claim_prep(t, "R", &one, clock_us, &b));
	CHECK(claim_prepped(t, "R", &one, a, tid, &recs) && strstr(recs, "\"value\":\"3\"") && !lg_claim_prep_stale(a));
	const unsigned long long moved = flow_num(t, "R", "pos");
	CHECK(!claim_prepped(t, "R", &one, b, tid2, &recs) && lg_claim_prep_stale(b));
	CHECK(flow_num(t, "R", "pos") == moved && count_tasks(t, NULL) == 2);
	lg_claim_prep_free(a);
	lg_claim_prep_free(b);
	CHECK(0 == lg_task_claim_prep(t, "R", &one, clock_us, &b));
	CHECK(claim_prepped(t, "R", &one, b, tid2, &recs) && strstr(recs, "\"value\":\"4\"") && !lg_claim_prep_stale(b));
	lg_claim_prep_free(b);
	/* nothing left; an open task needs no reading, and a read made before it went back still serves it */
	CHECK(!claim(t, "R", 60000000, tid2, &recs));
	CHECK(0 == lg_task_claim_prep(t, "R", NULL, clock_us, &prep));
	CHECK(0 == lg_task_finish(t, tid, LG_TASK_RETRY, NULL, clock_us, NULL));
	CHECK(claim_prepped(t, "R", NULL, prep, tid2, &recs) && !strcmp(tid, tid2) && !lg_claim_prep_stale(prep));
	lg_claim_prep_free(prep);
	lg_graph_txn_abort(t);
	lg_graph_close(g);
}

/* an adapter route sees only its own tasks: post, touch and reads by another adapter's name find no such task, write nothing,
 * and its own name (or none, for the manage routes) works */
static void test_task_owner(void){
	const char *body = "{\"adapters\":{\"A\":{\"query\":\"n(type='foo')\"}},\"nodes\":[{\"type\":\"foo\",\"value\":\"1\"}]}";
	init_t in = { body };
	char id[LG_JOB_ID_MAX + 1];
	CHECK(0 == t_job_create(lg, NULL, NULL, init_body, &in, id));
	lg_graph_t g;
	lg_graph_txn_t t = begin(&g, id, 0);
	char tid[LG_TASK_ID_LEN + 1];
	const char *recs;
	CHECK(claim(t, "A", 60000000, tid, &recs));
	uint8_t *v;
	size_t vn;
	const char *done = "{\"state\":\"done\"}";
	CHECK(0 == lg_value_encode(NULL, done, strlen(done), &v, &vn));
	lg_jbuf_t b = { 0 };
	const lg_task_ctx_t other = { "job-x", -1, "B" }, own = { "job-x", -1, "A" };
	CHECK(LG_E_NOT_FOUND == lg_task_post_tally(t, tid, "B", v, vn, clock_us, NULL, NULL, NULL, 0));
	CHECK(LG_E_NOT_FOUND == lg_task_touch(t, tid, &other, NULL, 0, clock_us, &b, NULL, 0));
	CHECK(LG_E_NOT_FOUND == lg_task_json(t, tid, &other, &b, NULL));
	CHECK(LG_E_NOT_FOUND == lg_task_get(t, tid, &other, &b));
	CHECK(count_tasks(t, "active") == 1 && !strcmp(report_text(t), "[]"));
	lg_jbuf_free(&b);
	CHECK(0 == lg_task_touch(t, tid, &own, NULL, 0, clock_us, &b, NULL, 0));
	lg_jbuf_free(&b);
	CHECK(0 == lg_task_get(t, tid, NULL, &b));
	lg_jbuf_free(&b);
	CHECK(0 == lg_task_post_tally(t, tid, "A", v, vn, clock_us, NULL, NULL, NULL, 0));
	CHECK(count_tasks(t, "done") == 1);
	lg_mem_free(v);
	lg_graph_txn_abort(t);
	lg_graph_close(g);
}

/* retries count reissues (a retry post or an expired timeout), not first claims; a bulk update can set or bump them */
static void test_retries(void){
	const char *body = "{\"adapters\":{\"R\":{\"query\":\"n(type='foo')\",\"limit\":1}},\"nodes\":[{\"type\":\"foo\",\"value\":\"1\"}]}";
	init_t in = { body };
	char id[LG_JOB_ID_MAX + 1];
	CHECK(0 == t_job_create(lg, NULL, NULL, init_body, &in, id));
	lg_graph_t g;
	lg_graph_txn_t t = begin(&g, id, 0);
	int64_t t0 = clock_us;
	char tid[LG_TASK_ID_LEN + 1];
	const char *recs;

	CHECK(claim(t, "R", 1000000, tid, &recs));
	CHECK(strstr(task_list_text(t), "\"retries\":0"));
	uint8_t *res;
	size_t rn;
	const char *rt = "{\"state\":\"retry\"}";
	CHECK(0 == lg_value_encode(NULL, rt, strlen(rt), &res, &rn));
	CHECK(0 == lg_task_post(t, tid, res, rn, clock_us, NULL, 0));
	lg_mem_free(res);
	CHECK(strstr(task_list_text(t), "\"retries\":0"));
	char again[LG_TASK_ID_LEN + 1];
	CHECK(claim(t, "R", 1000000, again, &recs) && !strcmp(tid, again));
	CHECK(strstr(task_list_text(t), "\"retries\":1"));
	/* a timeout that runs out counts too */
	clock_us += 2000000;
	CHECK(claim(t, "R", 1000000, again, &recs) && !strcmp(tid, again));
	CHECK(strstr(task_list_text(t), "\"retries\":2"));
	/* a keepalive is not a retry */
	CHECK(0 == keepalive(t, tid));
	CHECK(strstr(task_list_text(t), "\"retries\":2"));

	CHECK(bulk(t, "{\"update\":{\"retry\":true}}") == 1);
	CHECK(strstr(task_list_text(t), "\"retries\":3"));
	CHECK(bulk(t, "{\"update\":{\"retry\":10}}") == 1);
	CHECK(strstr(task_list_text(t), "\"retries\":10"));
	CHECK(bulk(t, "{\"state\":\"active\",\"update\":{\"state\":\"retry\",\"retry\":0}}") == 1);
	CHECK(strstr(task_list_text(t), "\"retries\":0") && count_tasks(t, "retry") == 1);
	/* the counter stops at its top instead of wrapping to zero */
	CHECK(bulk(t, "{\"update\":{\"retry\":4294967295}}") == 1);
	CHECK(bulk(t, "{\"update\":{\"retry\":true}}") == 1);
	CHECK(strstr(task_list_text(t), "\"retries\":4294967295"));
	/* a damaged task fails a bulk update (and counts nothing) instead of being passed over */
	{
		uint8_t junk[17] = { 0 }; /* the id, then the row type: 0, a header */
		CHECK(0 == lg_job_id_pack("00000000-0000-7000-8000-0000000000ff", junk));
		CHECK(tput(t, LG_GRAPH_TBL_TASK, junk, sizeof junk, "x", 1));
		uint8_t *res;
		size_t rn, cnt = 7;
		const char *up = "{\"update\":{\"retry\":true}}";
		CHECK(0 == lg_value_encode(NULL, up, strlen(up), &res, &rn));
		CHECK(LG_E_CORRUPT == lg_task_update(t, res, rn, clock_us, &cnt) && cnt == 0);
		lg_mem_free(res);
	}
	lg_graph_txn_abort(t);
	lg_graph_close(g);
	clock_us = t0;
}

/* the result post: the state guard (string, list, object), details only when present, touch as a timestamp */
static lg_err_t post_json(lg_graph_txn_t t, const char *tid, const char *json, char *why, size_t whyn){
	uint8_t *res;
	size_t rn;
	CHECK(0 == lg_value_encode(NULL, json, strlen(json), &res, &rn));
	lg_err_t r = lg_task_post(t, tid, res, rn, clock_us, why, whyn);
	lg_mem_free(res);
	return r;
}

/* an idle task is parked: never handed out, never expires, still takes a result, and a move to retry or active makes it work again */
static void test_idle(void){
	const char *body = "{\"adapters\":{\"R\":{\"query\":\"n(type='foo')\",\"limit\":1}},\"nodes\":[{\"type\":\"foo\",\"value\":\"1\"}]}";
	init_t in = { body };
	char id[LG_JOB_ID_MAX + 1];
	CHECK(0 == t_job_create(lg, NULL, NULL, init_body, &in, id));
	lg_graph_t g;
	lg_graph_txn_t t = begin(&g, id, 0);
	int64_t t0 = clock_us;
	char tid[LG_TASK_ID_LEN + 1], again[LG_TASK_ID_LEN + 1], why[128];
	const char *recs;

	/* parked by a result: no longer work, and no timeout ever brings it back */
	CHECK(claim(t, "R", 1000000, tid, &recs));
	CHECK(0 == post_json(t, tid, "{\"state\":\"idle\"}", why, sizeof why));
	CHECK(count_tasks(t, "idle") == 1 && !lg_task_has_open(t, "R") && !claim(t, "R", 1000000, again, &recs));
	clock_us += 3600000000LL;
	CHECK(!lg_task_has_open(t, "R") && !claim(t, "R", 1000000, again, &recs));
	CHECK(count_tasks(t, "idle") == 1 && strstr(task_list_text(t), "\"retries\":0"));

	/* it keeps its place against the flow: no second task is made for the same record */
	CHECK(count_tasks(t, NULL) == 1);

	/* a result is still taken from it, and a list guard may name it */
	CHECK(0 == post_json(t, tid, "{\"state\":[\"idle\"],\"details\":\"parked\"}", why, sizeof why));
	CHECK(LG_E_BAD_ARG == post_json(t, tid, "{\"state\":[\"retry\"]}", why, sizeof why));
	CHECK(!strcmp(why, "current task state 'idle' not in allowed: retry"));
	CHECK(strstr(task_list_text(t), "\"details\":\"parked\""));

	/* retry again: claimable, and handed out a second time */
	CHECK(0 == post_json(t, tid, "{\"state\":{\"idle\":\"retry\"}}", why, sizeof why));
	CHECK(lg_task_has_open(t, "R") && claim(t, "R", 1000000, again, &recs) && !strcmp(tid, again));
	CHECK(strstr(task_list_text(t), "\"retries\":1"));

	/* the bulk update parks and wakes by state, with the selection by state mask */
	CHECK(bulk(t, "{\"state\":\"active\",\"update\":{\"state\":\"idle\"}}") == 1);
	CHECK(count_tasks(t, "idle") == 1 && !lg_task_has_open(t, "R") && bulk(t, "{\"state\":\"retry\",\"update\":{\"state\":\"done\"}}") == 0);
	CHECK(bulk(t, "{\"state\":\"idle\",\"update\":{\"state\":\"retry\"}}") == 1);
	CHECK(count_tasks(t, "retry") == 1 && lg_task_has_open(t, "R") && claim(t, "R", 1000000, again, &recs));
	CHECK(strstr(task_list_text(t), "\"retries\":2"));

	/* an idle task finishes like any other */
	CHECK(0 == post_json(t, tid, "{\"state\":\"idle\"}", why, sizeof why));
	CHECK(0 == post_json(t, tid, "{}", why, sizeof why) && count_tasks(t, "done") == 1);
	lg_graph_txn_abort(t);
	lg_graph_close(g);
	clock_us = t0;
}

/* void sets a task aside: never open, never handed out, and only a bulk update (or delete) moves it on; active is a target like any state */
static void test_void_and_active(void){
	const char *body = "{\"adapters\":{\"S\":{\"query\":\"n(type='foo')\",\"limit\":1}},\"nodes\":[{\"type\":\"foo\",\"value\":\"1\"}]}";
	init_t in = { body };
	char id[LG_JOB_ID_MAX + 1];
	CHECK(0 == t_job_create(lg, NULL, NULL, init_body, &in, id));
	lg_graph_t g;
	lg_graph_txn_t t = begin(&g, id, 0);
	int64_t t0 = clock_us;
	char tid[LG_TASK_ID_LEN + 1], again[LG_TASK_ID_LEN + 1], why[128];
	const char *recs;

	/* void by a result: no longer work, and no timeout brings it back */
	CHECK(claim(t, "S", 1000000, tid, &recs));
	CHECK(0 == post_json(t, tid, "{\"state\":\"void\",\"details\":\"set aside\"}", why, sizeof why));
	CHECK(count_tasks(t, "void") == 1 && !lg_task_has_open(t, "S"));
	clock_us += 3600000000LL;
	CHECK(!lg_task_has_open(t, "S") && !claim(t, "S", 1000000, again, &recs) && count_tasks(t, NULL) == 1);
	/* a result is not taken from it: the string form means from active or idle */
	CHECK(LG_E_BAD_ARG == post_json(t, tid, "{\"state\":\"done\"}", why, sizeof why));
	CHECK(!strcmp(why, "current task state 'void' not in allowed: active, idle"));
	/* the bulk update moves it on, selecting by state */
	CHECK(bulk(t, "{\"state\":\"void\",\"update\":{\"state\":\"retry\"}}") == 1);
	CHECK(count_tasks(t, "retry") == 1 && lg_task_has_open(t, "S") && claim(t, "S", 1000000, again, &recs) && !strcmp(tid, again));
	CHECK(strstr(task_list_text(t), "\"retries\":1"));
	/* and a bulk update voids an active one */
	CHECK(bulk(t, "{\"state\":\"active\",\"update\":{\"state\":\"void\"}}") == 1);
	CHECK(count_tasks(t, "void") == 1 && !lg_task_has_open(t, "S") && !claim(t, "S", 1000000, again, &recs));
	/* lg_task_finish voids too, from active or idle */
	CHECK(bulk(t, "{\"state\":\"void\",\"update\":{\"state\":\"active\"}}") == 1);
	CHECK(0 == lg_task_finish(t, tid, LG_TASK_VOID, NULL, clock_us, NULL) && count_tasks(t, "void") == 1);
	CHECK(LG_E_BAD_ARG == lg_task_finish(t, tid, LG_TASK_DONE, NULL, clock_us, NULL));
	CHECK(LG_E_BAD_ARG == lg_task_finish(t, tid, (lg_task_state_t)99, NULL, clock_us, NULL));

	/* the bulk delete takes the task away */
	{
		lg_task_sel_t sel = { 0 };
		size_t cnt;
		int more;
		CHECK(0 == lg_task_delete_many(t, &sel, NULL, 0, LG_TASK_DATA_AUTO, NULL, &cnt, &more, NULL) && cnt == 1 && !more);
		CHECK(count_tasks(t, NULL) == 0);
	}
	lg_graph_txn_abort(t);
	lg_graph_close(g);
	clock_us = t0;

	/* active as a target restarts the task's timeout: the string form from idle, the object form, the bulk update and lg_task_finish */
	CHECK(0 == t_job_create(lg, NULL, NULL, init_body, &in, id));
	t = begin(&g, id, 0);
	CHECK(claim(t, "S", 1000000, tid, &recs));
	CHECK(0 == post_json(t, tid, "{\"state\":\"idle\"}", why, sizeof why) && !lg_task_has_open(t, "S"));
	CHECK(0 == post_json(t, tid, "{\"state\":\"active\"}", why, sizeof why));
	CHECK(count_tasks(t, "active") == 1 && !claim(t, "S", 1000000, again, &recs));
	clock_us += 2000000;
	CHECK(claim(t, "S", 1000000, again, &recs) && !strcmp(tid, again) && strstr(task_list_text(t), "\"retries\":1"));

	CHECK(0 == post_json(t, tid, "{\"state\":{\"active\":\"idle\"}}", why, sizeof why));
	CHECK(0 == post_json(t, tid, "{\"state\":{\"idle\":\"active\"}}", why, sizeof why));
	CHECK(count_tasks(t, "active") == 1 && !claim(t, "S", 1000000, again, &recs));
	clock_us += 2000000;
	CHECK(claim(t, "S", 1000000, again, &recs) && !strcmp(tid, again) && strstr(task_list_text(t), "\"retries\":2"));

	CHECK(bulk(t, "{\"state\":\"active\",\"update\":{\"state\":\"idle\"}}") == 1);
	CHECK(bulk(t, "{\"state\":\"idle\",\"update\":{\"state\":\"active\"}}") == 1);
	CHECK(count_tasks(t, "active") == 1 && !claim(t, "S", 1000000, again, &recs));
	clock_us += 2000000;
	CHECK(claim(t, "S", 1000000, again, &recs) && !strcmp(tid, again));

	CHECK(0 == lg_task_finish(t, tid, LG_TASK_IDLE, NULL, clock_us, NULL));
	CHECK(0 == lg_task_finish(t, tid, LG_TASK_ACTIVE, NULL, clock_us, NULL));
	CHECK(count_tasks(t, "active") == 1 && !claim(t, "S", 1000000, again, &recs));
	clock_us += 2000000;
	CHECK(claim(t, "S", 1000000, again, &recs) && !strcmp(tid, again));
	lg_graph_txn_abort(t);
	lg_graph_close(g);
	clock_us = t0;
}

/* a release (lg_task_finish to retry) is work again: the next claim hands the task out a second time, so retries counts it */
/* the server taking back a claim it could not deliver: the task goes back to retry, and since no result came, no audit row */
static void test_release_is_retry(void){
	const char *body = "{\"adapters\":{\"S\":{\"query\":\"n(type='foo')\",\"limit\":1}},\"nodes\":[{\"type\":\"foo\",\"value\":\"1\"}]}";
	init_t in = { body };
	char id[LG_JOB_ID_MAX + 1];
	CHECK(0 == t_job_create(lg, NULL, NULL, init_body, &in, id));
	lg_graph_t g;
	lg_graph_txn_t t = begin(&g, id, 0);
	char tid[LG_TASK_ID_LEN + 1], again[LG_TASK_ID_LEN + 1];
	const char *recs;
	CHECK(claim(t, "S", 1000000, tid, &recs));
	CHECK(strstr(task_list_text(t), "\"retries\":0"));
	CHECK(0 == lg_task_release(t, tid, clock_us, NULL));
	CHECK(count_tasks(t, "retry") == 1 && strstr(task_list_text(t), "\"retries\":0") && lg_task_has_open(t, "S"));
	CHECK(!strcmp(report_text(t), "[]"));
	CHECK(LG_E_BAD_ARG == lg_task_release(t, tid, clock_us, NULL)); /* only an active task */
	CHECK(claim(t, "S", 1000000, again, &recs) && !strcmp(tid, again));
	CHECK(count_tasks(t, "active") == 1 && strstr(task_list_text(t), "\"retries\":1"));
	/* a result's retry does leave a row */
	CHECK(0 == lg_task_finish(t, tid, LG_TASK_RETRY, NULL, clock_us, NULL));
	CHECK(strstr(report_text(t), "\"state\":\"retry\""));
	lg_graph_txn_abort(t);
	lg_graph_close(g);
}

static void test_post_guard(void){
	const char *body = "{\"adapters\":{\"G\":{\"query\":\"n(type='foo')\",\"limit\":1}},\"nodes\":[{\"type\":\"foo\",\"value\":\"1\"}]}";
	init_t in = { body };
	char id[LG_JOB_ID_MAX + 1];
	CHECK(0 == t_job_create(lg, NULL, NULL, init_body, &in, id));
	lg_graph_t g;
	lg_graph_txn_t t = begin(&g, id, 0);
	int64_t t0 = clock_us;
	char tid[LG_TASK_ID_LEN + 1], again[LG_TASK_ID_LEN + 1], why[160];
	const char *recs;
	CHECK(claim(t, "G", 1000000, tid, &recs));

	/* a list is the allowed current states and changes nothing */
	why[0] = 0;
	CHECK(LG_E_BAD_ARG == post_json(t, tid, "{\"state\":[\"done\",\"retry\"]}", why, sizeof why));
	CHECK(!strcmp(why, "current task state 'active' not in allowed: done, retry"));
	CHECK(0 == post_json(t, tid, "{\"state\":[\"active\"],\"details\":\"keep\"}", why, sizeof why) && count_tasks(t, "active") == 1);
	/* details are left alone when absent, cleared by null, and any other JSON value otherwise, a NUL in a string included */
	CHECK(0 == post_json(t, tid, "{\"state\":[\"active\"]}", why, sizeof why));
	CHECK(strstr(task_list_text(t), "\"details\":\"keep\""));
	CHECK(0 == post_json(t, tid, "{\"state\":[\"active\"],\"details\":7}", why, sizeof why));
	CHECK(strstr(task_list_text(t), "\"details\":7,"));
	CHECK(0 == post_json(t, tid, "{\"state\":[\"active\"],\"details\":{\"error\":\"a\\u0000b\",\"at\":[1,2]}}", why, sizeof why));
	{
		lg_task_info_t info;
		CHECK(0 == lg_task_info(t, tid, &info));
		static const char want[] = "\xf5\xfc" "error" "\xfb" "a\0b" "\xfc" "at" "\xf6\xfa" "1" "\xfa" "2" "\xfe\xfd\xff";
		CHECK(info.details_len == sizeof want - 1 && !memcmp(info.details, want, sizeof want - 1));
		lg_task_info_free(&info);
	}
	CHECK(0 == post_json(t, tid, "{\"state\":[\"active\"],\"details\":\"keep\"}", why, sizeof why));
	/* a refused post writes nothing, graph members included */
	CHECK(LG_E_BAD_ARG == post_json(t, tid, "{\"state\":{\"retry\":\"done\"},\"nodes\":[{\"type\":\"guard\",\"value\":\"x\"}]}", why, sizeof why));
	CHECK(!strcmp(why, "current task state 'active' not in allowed: retry"));
	CHECK(count_tasks(t, "active") == 1 && !strstr(task_list_text(t), "guard"));
	/* an object maps each allowed state to its new one */
	CHECK(0 == post_json(t, tid, "{\"state\":{\"active\":\"retry\"},\"details\":null}", why, sizeof why));
	CHECK(count_tasks(t, "retry") == 1 && strstr(task_list_text(t), "\"details\":null"));
	/* a string means from active or idle to that state: a retry task is refused */
	CHECK(LG_E_BAD_ARG == post_json(t, tid, "{\"state\":\"done\"}", why, sizeof why));
	CHECK(!strcmp(why, "current task state 'retry' not in allowed: active, idle"));
	CHECK(0 == post_json(t, tid, "{\"state\":{\"retry\":\"done\"}}", why, sizeof why) && count_tasks(t, "done") == 1);
	lg_graph_txn_abort(t);
	lg_graph_close(g);

	/* touch: a timestamp is the timeout's base, so one in the past expires the task at once; other values are refused */
	CHECK(0 == t_job_create(lg, NULL, NULL, init_body, &in, id));
	t = begin(&g, id, 0);
	clock_us = t0 + 1000000000;
	CHECK(claim(t, "G", 60000000, tid, &recs));
	CHECK(!claim(t, "G", 60000000, again, &recs));
	CHECK(LG_E_BAD_ARG == post_json(t, tid, "{\"state\":[\"active\"],\"touch\":\"now\"}", why, sizeof why));
	CHECK(LG_E_BAD_ARG == post_json(t, tid, "{\"state\":[\"active\"],\"touch\":-1}", why, sizeof why));
	char lapsed[64];
	snprintf(lapsed, sizeof lapsed, "{\"state\":[\"active\"],\"touch\":%lld,\"timeout\":5}", (long long)(clock_us / 1000000 - 100));
	CHECK(0 == post_json(t, tid, lapsed, why, sizeof why));
	CHECK(strstr(task_list_text(t), "\"timeout\":5.000000"));
	CHECK(claim(t, "G", 60000000, again, &recs) && !strcmp(again, tid));
	/* false leaves the update time alone */
	clock_us += 1000000;
	CHECK(0 == post_json(t, tid, "{\"state\":[\"active\"],\"touch\":false}", why, sizeof why));
	char stamp[64];
	snprintf(stamp, sizeof stamp, "\"timestamp\":%.6f", (double)(clock_us - 1000000) / 1e6);
	CHECK(strstr(task_list_text(t), stamp));
	lg_graph_txn_abort(t);
	lg_graph_close(g);
	clock_us = t0;
}

/* malformed state guards are refused whole, and a bulk timeout of null clears the timeout */
static void test_guard_errors(void){
	const char *body = "{\"adapters\":{\"E\":{\"query\":\"n(type='foo')\",\"limit\":1}},\"nodes\":[{\"type\":\"foo\",\"value\":\"1\"}]}";
	init_t in = { body };
	char id[LG_JOB_ID_MAX + 1];
	CHECK(0 == t_job_create(lg, NULL, NULL, init_body, &in, id));
	lg_graph_t g;
	lg_graph_txn_t t = begin(&g, id, 0);
	char tid[LG_TASK_ID_LEN + 1], why[160];
	const char *recs;
	CHECK(claim(t, "E", 1000000, tid, &recs));
	CHECK(LG_E_BAD_ARG == post_json(t, tid, "{\"state\":[\"bogus\"]}", why, sizeof why));
	CHECK(LG_E_BAD_ARG == post_json(t, tid, "{\"state\":[]}", why, sizeof why));
	CHECK(LG_E_BAD_ARG == post_json(t, tid, "{\"state\":{\"bogus\":\"done\"}}", why, sizeof why));
	CHECK(LG_E_BAD_ARG == post_json(t, tid, "{\"state\":{\"retry\":\"bogus\"}}", why, sizeof why));
	CHECK(LG_E_BAD_ARG == post_json(t, tid, "{\"state\":{\"queued\":\"done\"}}", why, sizeof why)); /* no such state */
	CHECK(LG_E_BAD_ARG == post_json(t, tid, "{\"state\":7}", why, sizeof why));
	CHECK(LG_E_BAD_ARG == post_json(t, tid, "{\"state\":\"queued\"}", why, sizeof why));
	CHECK(LG_E_BAD_ARG == post_json(t, tid, "{\"state\":[\"queued\"]}", why, sizeof why));
	/* idle is a guard key like any other state */
	CHECK(LG_E_BAD_ARG == post_json(t, tid, "{\"state\":{\"idle\":\"done\"}}", why, sizeof why));
	CHECK(!strcmp(why, "current task state 'active' not in allowed: idle"));
	CHECK(count_tasks(t, "active") == 1);
	CHECK(strstr(task_list_text(t), "\"timeout\":1.000000"));
	CHECK(bulk(t, "{\"update\":{\"timeout\":null}}") == 1);
	CHECK(strstr(task_list_text(t), "\"timeout\":0.000000"));
	lg_graph_txn_abort(t);
	lg_graph_close(g);
}

/* list selectors (adapter, task, id, data) and bulk update selectors and fields */
/* the report rows (the audit trail): one per result, with the claim it answers and the txn range it logged */
static const char *report_text(lg_graph_txn_t t){
	lg_jbuf_t b = { 0 };
	size_t n;
	uint64_t last = 0;
	int more;
	lg_jbuf_byte(&b, JSB_ARR);
	CHECK(0 == lg_report_dump(t, 0, 100, &b, &n, &last, &more) && !more);
	lg_jbuf_byte(&b, JSB_ARR_END);
	return text(&b);
}

static void test_reports(void){
	const char *body = "{\"adapters\":{\"P\":{\"query\":\"n(type='foo')\",\"limit\":1}},\"nodes\":[{\"type\":\"foo\",\"value\":\"1\"},{\"type\":\"foo\",\"value\":\"2\"}]}";
	init_t in = { body };
	char id[LG_JOB_ID_MAX + 1];
	CHECK(0 == t_job_create(lg, NULL, NULL, init_body, &in, id));
	lg_graph_t g;
	lg_graph_txn_t t = begin(&g, id, 0);
	int64_t t0 = clock_us;
	char tid[LG_TASK_ID_LEN + 1], tid2[LG_TASK_ID_LEN + 1];
	const char *recs;
	CHECK(0 == strcmp(report_text(t), "[]"));

	/* a result that writes: the range is the txn it logged, and the claim time rides along */
	CHECK(claim(t, "P", 60000000, tid, &recs));
	const int64_t claimed = clock_us;
	clock_us += 5000;
	CHECK(0 == lg_graph_txn_commit(t));
	CHECK((t = t_begin(g, NULL, 0)));
	const lg_txnid_t wrote = lg_graph_txn_next_id(t);
	CHECK(0 == post_json(t, tid, "{\"nodes\":[{\"type\":\"new\",\"value\":\"x\"}]}", NULL, 0));
	CHECK(0 == lg_graph_txn_commit(t));
	CHECK((t = t_begin(g, NULL, 0)));
	char want[256];
	const char *rep = report_text(t);
	snprintf(want, sizeof want, "[\"r\",{\"seq\":1,\"task\":\"%s\",\"adapter\":\"P\",\"from\":\"active\",\"state\":\"done\",\"retries\":0,"
	         "\"pos_before\":%llu,\"pos_after\":%llu,", tid, (unsigned long long)wrote, (unsigned long long)wrote + 1);
	CHECK(strstr(rep, want));
	snprintf(want, sizeof want, "\"claimed\":%lld,\"claim\":1}]", (long long)claimed);
	CHECK(strstr(rep, want));
	char tid1[LG_TASK_ID_LEN + 1];
	memcpy(tid1, tid, sizeof tid1);

	/* a state-only result and a merge that finds nothing new log nothing: an empty range, still a row */
	CHECK(claim(t, "P", 60000000, tid2, &recs));
	CHECK(0 == lg_graph_txn_commit(t));
	CHECK((t = t_begin(g, NULL, 0)));
	const lg_txnid_t same = lg_graph_txn_next_id(t);
	CHECK(0 == post_json(t, tid2, "{\"state\":\"retry\",\"details\":\"later\"}", NULL, 0));
	CHECK(0 == lg_graph_txn_commit(t));
	CHECK((t = t_begin(g, NULL, 0)));
	CHECK(same == lg_graph_txn_next_id(t));
	rep = report_text(t);
	snprintf(want, sizeof want, "{\"seq\":2,\"task\":\"%s\",\"adapter\":\"P\",\"from\":\"active\",\"state\":\"retry\",\"retries\":0,"
	         "\"pos_before\":%llu,\"pos_after\":%llu,", tid2, (unsigned long long)same, (unsigned long long)same);
	CHECK(strstr(rep, want));
	/* the reason a result gave rides on its row; a result with none leaves it out, and it is the row's own, not the task's */
	CHECK(strstr(strstr(rep, "{\"seq\":2,"), "\"details\":\"later\""));

	/* the retry is handed out again (retries 1), then reported once more: a third row for the same task */
	CHECK(claim(t, "P", 60000000, tid, &recs) && !strcmp(tid, tid2));
	/* a reason is kept whole, whatever JSON value it is */
	char big[1024] = "{\"error\":\"";
	for(int i = 0; i < 200; i++)
		strcat(big, "\xc3\xa9");
	strcat(big, "\",\"at\":[1,2]}");
	{
		char res[1100];
		snprintf(res, sizeof res, "{\"state\":\"error\",\"details\":%s}", big);
		CHECK(0 == post_json(t, tid2, res, NULL, 0));
	}
	CHECK(0 == lg_graph_txn_commit(t));
	CHECK((t = t_begin(g, NULL, 0)));
	rep = report_text(t);
	CHECK(strstr(rep, "\"seq\":3,") && strstr(rep, "\"from\":\"active\",\"state\":\"error\",\"retries\":1,"));
	{
		char want3[1100];
		snprintf(want3, sizeof want3, "\"details\":%s}", big);
		CHECK(strstr(strstr(rep, "\"seq\":3,"), want3));
	}

	/* a refused result (wrong state) leaves no row; deleting the task keeps its rows */
	CHECK(0 != post_json(t, tid2, "{\"state\":\"done\"}", NULL, 0));
	CHECK(0 == lg_task_delete(t, tid2));
	rep = report_text(t);
	CHECK(strstr(rep, "\"seq\":3,") && !strstr(rep, "\"seq\":4,"));

	/* the listing: every filter alone, then paging; rows 2 and 3 logged nothing, so no txn selects them */
	{
		static const char *const p_only[] = { "P", NULL }, *const q_only[] = { "Q", NULL }, *const none[] = { NULL };
		const char *const *tasks1 = (const char *const[]){ tid1, NULL }, *const *tasks2 = (const char *const[]){ tid2, NULL };
		struct { lg_report_sel_t sel; uint64_t after; size_t limit; const char *seqs; int more; } cases[] = {
			{ { 0 }, 0, 0, "123", 0 },
			{ { 0 }, 0, 2, "12", 1 },
			{ { 0 }, 2, 2, "3", 0 },
			{ { 0 }, 3, 0, "", 0 },
			{ { .adapters = p_only }, 0, 0, "123", 0 },
			{ { .adapters = q_only }, 0, 0, "", 0 },
			{ { .adapters = none }, 0, 0, "", 0 },
			{ { .tasks = tasks1 }, 0, 0, "1", 0 },
			{ { .tasks = tasks2 }, 0, 1, "2", 1 },
			{ { .tasks = tasks2 }, 2, 1, "3", 0 },
			{ { .state_mask = 1u << LG_TASK_DONE }, 0, 0, "1", 0 },
			{ { .state_mask = 1u << LG_TASK_DONE | 1u << LG_TASK_ERROR }, 0, 0, "13", 0 },
			{ { .since_us = 1 }, 0, 0, "123", 0 },
			{ { .since_us = INT64_MAX }, 0, 0, "", 0 },
			{ { .until_us = 1 }, 0, 0, "", 0 },
			{ { .until_us = INT64_MAX }, 0, 0, "123", 0 },
			{ { .txn = wrote }, 0, 0, "1", 0 },
			{ { .txn = wrote, .adapters = q_only }, 0, 0, "", 0 },
			{ { .txn = wrote + 1 }, 0, 0, "", 0 },
			{ { .txn = wrote - 1 }, 0, 0, "", 0 },
			{ { .txn = wrote, .record = 1u << 30 }, 0, 0, "", 0 },
			{ { .record = 1u << 30 }, 0, 0, "", 0 },
		};
		for(size_t i = 0; i < sizeof cases / sizeof *cases; i++){
			lg_jbuf_t b = { 0 };
			size_t n;
			uint64_t last = 99;
			int more;
			lg_jbuf_byte(&b, JSB_ARR);
			CHECK(0 == lg_report_list(t, cases[i].after, cases[i].limit, &cases[i].sel, &b, &n, &more, &last));
			lg_jbuf_byte(&b, JSB_ARR_END);
			const char *got = text(&b);
			char seqs[8] = "";
			for(const char *q = got; (q = strstr(q, "\"seq\":")); q += 6)
				seqs[strlen(seqs)] = q[6];
			if(strcmp(seqs, cases[i].seqs) || more != cases[i].more || n != strlen(cases[i].seqs)
			   || last != (n ? (uint64_t)(cases[i].seqs[n - 1] - '0') : 0)){
				fprintf(stderr, "report list case %zu: got seqs '%s' more %d n %zu last %llu in %s\n", i, seqs, more, n, (unsigned long long)last, got);
				CHECK(0);
			}
		}
		/* a listed row says what the dump holds: the same fields, the stamp as seconds */
		lg_jbuf_t b = { 0 };
		size_t n;
		uint64_t last;
		int more;
		lg_jbuf_byte(&b, JSB_ARR);
		CHECK(0 == lg_report_list(t, 0, 1, NULL, &b, &n, &more, &last));
		lg_jbuf_byte(&b, JSB_ARR_END);
		snprintf(want, sizeof want, "[{\"seq\":1,\"task\":\"%s\",\"adapter\":\"P\",\"from\":\"active\",\"state\":\"done\",\"retries\":0,\"timestamp\":", tid1);
		CHECK(!strncmp(text(&b), want, strlen(want)));
	}

	/* a dump page resumes after the last sequence it wrote */
	{
		lg_jbuf_t b = { 0 };
		size_t n;
		uint64_t last = 0;
		int more;
		CHECK(0 == lg_report_dump(t, 0, 2, &b, &n, &last, &more) && n == 2 && last == 2 && more);
		free(b.p);
		b = (lg_jbuf_t){ 0 };
		CHECK(0 == lg_report_dump(t, 2, 2, &b, &n, &last, &more) && n == 1 && last == 3 && !more);
		free(b.p);
	}
	lg_graph_txn_abort(t);
	lg_graph_close(g);
	clock_us = t0;
}

/* the row of a result that answers a claim names it, and takes the task, adapter, retries and claim time from it: a dozen
 * bytes or so. When an update changed the retries since the claim, the row still names it and keeps its own retries. */
static size_t report_bytes(lg_graph_txn_t t, uint64_t seq){
	uint8_t k[VINT_MAX];
	size_t dn;
	CHECK(tget(t, LG_GRAPH_TBL_REPORT, k, vint_put(k, seq), &dn));
	return dn;
}

static void test_report_claims(void){
	const char *body = "{\"adapters\":{\"P\":{\"query\":\"n(type='foo')\",\"limit\":1}},\"nodes\":[{\"type\":\"foo\",\"value\":\"1\"}]}";
	init_t in = { body };
	char id[LG_JOB_ID_MAX + 1], tid[LG_TASK_ID_LEN + 1], tid2[LG_TASK_ID_LEN + 1], want[256];
	CHECK(0 == t_job_create(lg, NULL, NULL, init_body, &in, id));
	lg_graph_t g;
	lg_graph_txn_t t = begin(&g, id, 0);
	const char *recs;
	const int64_t t0 = clock_us;

	/* claimed, then a result 7 seconds on: the row names claim 1, and the listing still says all of it */
	CHECK(claim(t, "P", 60000000, tid, &recs));
	const int64_t claimed = clock_us;
	clock_us += 7000000;
	CHECK(0 == post_json(t, tid, "{\"state\":\"retry\",\"details\":\"later\"}", NULL, 0));
	CHECK(report_bytes(t, 1) <= 12);
	const char *rep = report_text(t);
	snprintf(want, sizeof want, "\"task\":\"%s\",\"adapter\":\"P\",\"from\":\"active\",\"state\":\"retry\",\"retries\":0,", tid);
	CHECK(strstr(rep, want));
	snprintf(want, sizeof want, "\"stamp\":%lld,\"claimed\":%lld,\"claim\":1,\"details\":\"later\"}", (long long)clock_us, (long long)claimed);
	CHECK(strstr(rep, want));

	/* handed out again (claim 2), then an update sets its retries: the row names claim 2 and keeps retries 7 itself */
	CHECK(claim(t, "P", 60000000, tid2, &recs) && !strcmp(tid, tid2));
	uint8_t *res;
	size_t rn, cnt;
	const char *up = "{\"update\":{\"retry\":7}}";
	CHECK(0 == lg_value_encode(NULL, up, strlen(up), &res, &rn));
	CHECK(0 == lg_task_update(t, res, rn, clock_us, &cnt) && cnt == 1);
	lg_mem_free(res);
	clock_us -= 1000; /* a clock that stepped back since the claim */
	CHECK(0 == post_json(t, tid, "{\"state\":\"done\"}", NULL, 0));
	CHECK(report_bytes(t, 2) <= 13);
	rep = report_text(t);
	const char *r2 = strstr(rep, "{\"seq\":2,");
	CHECK(r2 && strstr(r2, "\"retries\":7,") && strstr(r2, "\"claim\":2}"));

	/* a third claim and a result before the claim time (the clock stepped back): the offset is signed */
	{
		const char *inj = "{\"update\":{\"state\":\"retry\"}}";
		CHECK(0 == lg_value_encode(NULL, inj, strlen(inj), &res, &rn));
		CHECK(0 == lg_task_update(t, res, rn, clock_us, &cnt) && cnt == 1);
		lg_mem_free(res);
	}
	CHECK(claim(t, "P", 60000000, tid2, &recs) && !strcmp(tid, tid2));
	const int64_t claimed3 = clock_us;
	clock_us -= 2500;
	CHECK(0 == post_json(t, tid, "{\"state\":\"done\"}", NULL, 0));
	rep = report_text(t);
	snprintf(want, sizeof want, "\"retries\":8,\"pos_before\":");
	CHECK(strstr(strstr(rep, "{\"seq\":3,"), want));
	snprintf(want, sizeof want, "\"stamp\":%lld,\"claimed\":%lld,\"claim\":3}", (long long)clock_us, (long long)claimed3);
	CHECK(strstr(strstr(rep, "{\"seq\":3,"), want));
	lg_graph_txn_abort(t);
	lg_graph_close(g);
	clock_us = t0;
}

/* the names tables: an adapter's name gets the next id the first time a flow is configured for it, and keeps it; asking for an adapter the job does not have makes no id */
static uint32_t adapter_of(lg_graph_txn_t t, const char *name){
	uint32_t id = 0;
	lg_err_t r = lg_names_id(t, LG_NAMES_ADAPTER, name, strlen(name), 0, &id);
	CHECK(r == LG_OK || r == LG_E_NOT_FOUND);
	return r == LG_OK ? id : 0;
}

static void test_adapter_ids(void){
	const char *body = "{\"adapters\":{\"P\":{\"query\":\"n(type='foo')\",\"limit\":1},\"Q\":{\"query\":\"n(type='foo')\",\"limit\":1}},"
	                   "\"nodes\":[{\"type\":\"foo\",\"value\":\"1\"},{\"type\":\"foo\",\"value\":\"2\"},{\"type\":\"foo\",\"value\":\"3\"}]}";
	init_t in = { body };
	char id[LG_JOB_ID_MAX + 1], tid[LG_TASK_ID_LEN + 1];
	CHECK(0 == t_job_create(lg, NULL, NULL, init_body, &in, id));
	lg_graph_t g;
	lg_graph_txn_t t = begin(&g, id, 0);
	const char *recs;
	/* the ids came with the flows, in the order the config named them; the rest adds nothing */
	uint32_t p_id = adapter_of(t, "P"), q_id = adapter_of(t, "Q");
	CHECK(p_id && q_id && p_id != q_id && p_id <= 2 && q_id <= 2);
	{
		lg_jbuf_t b = { 0 };
		int found = 1;
		char zid[LG_TASK_ID_LEN + 1];
		lg_jbuf_byte(&b, JSB_ARR);
		CHECK(0 == lg_task_claim(t, "Z", NULL, clock_us, 60000000, NULL, zid, &b, &found) && !found);
		free(b.p);
		CHECK(!lg_task_has_open(t, "Z") && !lg_task_claimable(t, "Z", NULL, clock_us));
	}
	const char *order[] = { "Q", "P", "Q" };
	for(int i = 0; i < 3; i++){
		CHECK(claim(t, order[i], 60000000, tid, &recs));
		CHECK(0 == post_json(t, tid, "{\"state\":\"done\"}", NULL, 0));
		CHECK(0 == lg_graph_txn_commit(t));
		CHECK((t = t_begin(g, NULL, 0)));
	}
	CHECK(adapter_of(t, "Q") == q_id && adapter_of(t, "P") == p_id && !adapter_of(t, "Z"));
	/* the rows hold ids, and every reader gives the names back */
	const char *rep = report_text(t);
	CHECK(count_str(rep, "\"adapter\":\"Q\"") == 2 && count_str(rep, "\"adapter\":\"P\"") == 1);
	{
		const char *only[] = { "P", NULL }, *none[] = { "Z", NULL };
		lg_report_sel_t sel = { .adapters = only };
		lg_jbuf_t b = { 0 };
		size_t n;
		int more;
		uint64_t last;
		CHECK(0 == lg_report_list(t, 0, 0, &sel, &b, &n, &more, &last) && n == 1 && last == 2 && strstr(text(&b), "\"adapter\":\"P\""));
		b = (lg_jbuf_t){ 0 };
		sel.adapters = none;
		CHECK(0 == lg_report_list(t, 0, 0, &sel, &b, &n, &more, &last) && n == 0);
		free(b.p);
	}
	lg_graph_txn_abort(t);
	lg_graph_close(g);
}

static const char *claimlog_text(lg_graph_txn_t t, uint64_t after, size_t limit, const lg_claimlog_sel_t *sel, size_t *count, int *more, uint64_t *last){
	lg_jbuf_t b = { 0 };
	lg_jbuf_byte(&b, JSB_ARR);
	CHECK(0 == lg_claimlog_list(t, after, limit, sel, &b, count, more, last));
	lg_jbuf_byte(&b, JSB_ARR_END);
	return text(&b);
}

static int claim_as(lg_graph_txn_t t, const char *adapter, const char *instance, int64_t timeout_us, char tid[LG_TASK_ID_LEN + 1]){
	lg_jbuf_t b = { 0 };
	int found;
	lg_claim_sel_t sel = { .instance = instance };
	lg_jbuf_byte(&b, JSB_ARR);
	CHECK(0 == lg_task_claim(t, adapter, &sel, clock_us, timeout_us, NULL, tid, &b, &found));
	free(b.p);
	return found;
}

/* every claim leaves a row, with or without an instance; listings filter and page; a bad instance is refused before anything is written */
static void test_claimlog(void){
	const char *body = "{\"adapters\":{\"P\":{\"query\":\"n(type='foo')\",\"limit\":1},\"Q\":{\"query\":\"n(type='foo')\",\"limit\":1}},"
	                   "\"nodes\":[{\"type\":\"foo\",\"value\":\"1\"},{\"type\":\"foo\",\"value\":\"2\"},{\"type\":\"foo\",\"value\":\"3\"},{\"type\":\"foo\",\"value\":\"4\"}]}";
	init_t in = { body };
	char id[LG_JOB_ID_MAX + 1], tid[4][LG_TASK_ID_LEN + 1];
	CHECK(0 == t_job_create(lg, NULL, NULL, init_body, &in, id));
	lg_graph_t g;
	lg_graph_txn_t t = begin(&g, id, 0);
	size_t n;
	int more;
	uint64_t last;
	CHECK(0 == strcmp(claimlog_text(t, 0, 0, NULL, &n, &more, &last), "[]") && n == 0 && !more && !last);

	CHECK(!lg_instance_valid("") && !lg_instance_valid("a\nb") && !lg_instance_valid("a\x7f") && !lg_instance_valid("\xff"));
	CHECK(lg_instance_valid("host-1:4242") && lg_instance_valid("h\xc3\xa9"));
	char longest[LG_INSTANCE_MAX + 2];
	memset(longest, 'z', sizeof longest);
	longest[LG_INSTANCE_MAX + 1] = 0;
	CHECK(!lg_instance_valid(longest));
	longest[LG_INSTANCE_MAX] = 0;
	CHECK(lg_instance_valid(longest));

	/* a bad instance is refused and nothing is claimed or logged */
	{
		lg_jbuf_t b = { 0 };
		int found;
		char x[LG_TASK_ID_LEN + 1];
		lg_claim_sel_t sel = { .instance = "bad\tinstance" };
		CHECK(LG_E_BAD_ARG == lg_task_claim(t, "P", &sel, clock_us, 60000000, NULL, x, &b, &found));
		free(b.p);
		CHECK(0 == strcmp(claimlog_text(t, 0, 0, NULL, &n, &more, &last), "[]"));
	}

	const int64_t at = clock_us;
	CHECK(claim_as(t, "P", "host-1", 60000000, tid[0]));
	clock_us += 1000;
	CHECK(claim_as(t, "Q", NULL, LG_TIMEOUT_NONE, tid[1]));
	clock_us += 1000;
	CHECK(claim_as(t, "P", longest, 30500000, tid[2]));
	clock_us += 1000;
	CHECK(claim_as(t, "P", "host-1", 60000000, tid[3]));
	CHECK(0 == lg_graph_txn_commit(t));
	CHECK((t = t_begin(g, NULL, 0)));

	const char *all = claimlog_text(t, 0, 0, NULL, &n, &more, &last);
	CHECK(n == 4 && !more && last == 4);
	char want[256];
	snprintf(want, sizeof want, "{\"seq\":1,\"task\":\"%s\",\"adapter\":\"P\",\"instance\":\"host-1\",\"retries\":0,\"timestamp\":%.6f,\"timeout\":60.000000}", tid[0], at / 1e6);
	CHECK(strstr(all, want));
	/* no instance: the key is absent; a timeout of 0 never expires */
	snprintf(want, sizeof want, "{\"seq\":2,\"task\":\"%s\",\"adapter\":\"Q\",\"retries\":0,", tid[1]);
	CHECK(strstr(all, want));
	CHECK(strstr(strstr(all, "\"seq\":2,"), "\"timeout\":0.000000") && strstr(all, "\"timeout\":30.500000"));
	CHECK(strstr(all, longest) && count_str(all, "\"instance\"") == 3);

	/* filters: adapter, task, instance, time window; all given ones must hold */
	{
		const char *pq[] = { "Q", NULL }, *tk[] = { tid[2], NULL }, *none[] = { NULL };
		lg_claimlog_sel_t sel = { .adapters = pq };
		CHECK(strstr(claimlog_text(t, 0, 0, &sel, &n, &more, &last), "\"adapter\":\"Q\"") && n == 1 && last == 2);
		sel = (lg_claimlog_sel_t){ .tasks = tk };
		claimlog_text(t, 0, 0, &sel, &n, &more, &last);
		CHECK(n == 1 && last == 3);
		sel = (lg_claimlog_sel_t){ .instance = "host-1" };
		claimlog_text(t, 0, 0, &sel, &n, &more, &last);
		CHECK(n == 2 && last == 4);
		sel = (lg_claimlog_sel_t){ .instance = "never-given" };
		CHECK(0 == strcmp(claimlog_text(t, 0, 0, &sel, &n, &more, &last), "[]") && n == 0);
		sel = (lg_claimlog_sel_t){ .instance = "bad\x01" };
		CHECK(0 == strcmp(claimlog_text(t, 0, 0, &sel, &n, &more, &last), "[]") && n == 0);
		sel = (lg_claimlog_sel_t){ .since_us = at + 1000, .until_us = at + 3000 };
		claimlog_text(t, 0, 0, &sel, &n, &more, &last);
		CHECK(n == 2 && last == 3);
		sel = (lg_claimlog_sel_t){ .adapters = none };
		CHECK(0 == strcmp(claimlog_text(t, 0, 0, &sel, &n, &more, &last), "[]"));
		const char *p[] = { "P", NULL };
		sel = (lg_claimlog_sel_t){ .adapters = p, .instance = "host-1", .since_us = at + 1 };
		claimlog_text(t, 0, 0, &sel, &n, &more, &last);
		CHECK(n == 1 && last == 4);
	}

	/* paging: limit sets `more`, `last` continues */
	claimlog_text(t, 0, 3, NULL, &n, &more, &last);
	CHECK(n == 3 && more && last == 3);
	claimlog_text(t, last, 3, NULL, &n, &more, &last);
	CHECK(n == 1 && !more && last == 4);

	/* dump: the same rows with the instance and the claim time */
	{
		lg_jbuf_t b = { 0 };
		lg_jbuf_byte(&b, JSB_ARR);
		CHECK(0 == lg_claimlog_dump(t, 0, 100, &b, &n, &last, &more) && n == 4 && !more && last == 4);
		lg_jbuf_byte(&b, JSB_ARR_END);
		const char *d = text(&b);
		snprintf(want, sizeof want, "[\"c\",{\"seq\":1,\"task\":\"%s\",\"adapter\":\"P\",\"instance\":\"host-1\",\"retries\":0,\"timeout_ms\":60000,\"claimed\":%lld}]", tid[0], (long long)at);
		CHECK(strstr(d, want));
	}

	/* the audit listing gives each result the instance of the claim it answers; a claim that gave none, none */
	{
		CHECK(0 == post_json(t, tid[0], "{\"state\":\"done\"}", NULL, 0));
		CHECK(0 == post_json(t, tid[1], "{\"state\":\"done\"}", NULL, 0));
		lg_jbuf_t b = { 0 };
		size_t rn;
		uint64_t rlast;
		int rmore;
		lg_jbuf_byte(&b, JSB_ARR);
		CHECK(0 == lg_report_list(t, 0, 0, NULL, &b, &rn, &rmore, &rlast) && rn == 2);
		lg_jbuf_byte(&b, JSB_ARR_END);
		const char *l = text(&b);
		snprintf(want, sizeof want, "{\"seq\":1,\"task\":\"%s\",\"adapter\":\"P\",\"instance\":\"host-1\",\"from\":", tid[0]);
		CHECK(strstr(l, want));
		snprintf(want, sizeof want, "{\"seq\":2,\"task\":\"%s\",\"adapter\":\"Q\",\"from\":", tid[1]);
		CHECK(strstr(l, want));
	}

	CHECK(0 == lg_graph_txn_commit(t));
	lg_graph_close(g);
}

/* an adapter name of LG_ADAPTER_NAME_MAX bytes works end to end: flow, claim, result, and both logs give it back; one byte more is refused */
static void test_long_adapter(void){
	char name[LG_ADAPTER_NAME_MAX + 2], body[1024];
	memset(name, 'a', sizeof name);
	name[LG_ADAPTER_NAME_MAX + 1] = 0;
	name[LG_ADAPTER_NAME_MAX] = 0;
	snprintf(body, sizeof body, "{\"adapters\":{\"%s\":{\"query\":\"n(type='foo')\",\"limit\":1}},\"nodes\":[{\"type\":\"foo\",\"value\":\"1\"}]}", name);
	init_t in = { body };
	char id[LG_JOB_ID_MAX + 1], tid[LG_TASK_ID_LEN + 1];
	CHECK(0 == t_job_create(lg, NULL, NULL, init_body, &in, id));
	lg_graph_t g;
	lg_graph_txn_t t = begin(&g, id, 0);
	const char *recs;
	CHECK(claim(t, name, 60000000, tid, &recs));
	CHECK(0 == post_json(t, tid, "{\"state\":\"done\"}", NULL, 0));
	CHECK(0 == lg_graph_txn_commit(t));
	CHECK((t = t_begin(g, NULL, 0)));
	char want[LG_ADAPTER_NAME_MAX + 32];
	snprintf(want, sizeof want, "\"adapter\":\"%s\"", name);
	CHECK(strstr(report_text(t), want));
	size_t n;
	int more;
	uint64_t last;
	CHECK(strstr(claimlog_text(t, 0, 0, NULL, &n, &more, &last), want) && n == 1);
	/* one byte more is no adapter: a claim for it is refused, and so is a flow of that name */
	name[LG_ADAPTER_NAME_MAX] = 'a';
	lg_jbuf_t b = { 0 };
	int found;
	CHECK(LG_E_BAD_ARG == lg_task_claim(t, name, NULL, clock_us, 60000000, NULL, tid, &b, &found));
	free(b.p);
	lg_graph_txn_abort(t);
	lg_graph_close(g);
}

/* ids past 127 take two bytes in a key: every adapter still finds exactly its own flow and tasks, and a name that is the start of another's does not mix them up */
static void test_many_adapters(void){
	enum { N = 140 };
	static char body[N * 90 + 256];
	size_t at = (size_t)snprintf(body, sizeof body, "{\"adapters\":{");
	for(int i = 0; i < N; i++)
		at += (size_t)snprintf(body + at, sizeof body - at, "%s\"a%03d\":{\"query\":\"n(type='foo')\",\"limit\":1}", i ? "," : "", i);
	snprintf(body + at, sizeof body - at, "},\"nodes\":[{\"type\":\"foo\",\"value\":\"1\"}]}");
	init_t in = { body };
	char id[LG_JOB_ID_MAX + 1], tid[LG_TASK_ID_LEN + 1];
	CHECK(0 == t_job_create(lg, NULL, NULL, init_body, &in, id));
	lg_graph_t g;
	lg_graph_txn_t t = begin(&g, id, 0);
	const char *recs;
	for(int i = 0; i < N; i++){
		char name[16];
		snprintf(name, sizeof name, "a%03d", i);
		CHECK(adapter_of(t, name));
	}
	CHECK(adapter_of(t, "a139") > 127 && adapter_of(t, "a000") < 128);
	const int pick[] = { 0, 126, 127, 128, 139 };
	for(size_t k = 0; k < sizeof pick / sizeof *pick; k++){
		char name[8];
		snprintf(name, sizeof name, "a%03d", pick[k]);
		CHECK(lg_task_claimable(t, name, NULL, clock_us));
		CHECK(claim(t, name, 60000000, tid, &recs));
		CHECK(lg_task_has_open(t, name));
	}
	CHECK(0 == lg_graph_txn_commit(t));
	CHECK((t = t_begin(g, NULL, 0)));
	lg_jbuf_t b = { 0 };
	CHECK(0 == lg_flow_config_get(t, clock_us, &b));
	lg_jbuf_byte(&b, JSB_DOC_END);
	char *cfg;
	size_t cn;
	CHECK(!b.err && 0 == lg_value_decode(NULL, b.p, b.n, &cfg, &cn));
	for(int i = 0; i < N; i++){
		char key[24];
		snprintf(key, sizeof key, "\"a%03d\":{", i);
		CHECK(memmem(cfg, cn, key, strlen(key)));
	}
	lg_mem_free(cfg);
	free(b.p);
	lg_graph_txn_abort(t);
	lg_graph_close(g);
}

/* kinds count separately, an id never changes, and the longest string fits while one byte more is refused */
static void test_names(void){
	char id[LG_JOB_ID_MAX + 1], longest[LG_NAMES_MAX + 2];
	CHECK(0 == t_job_create(lg, NULL, NULL, NULL, NULL, id));
	lg_graph_t g;
	lg_graph_txn_t t = begin(&g, id, 0);
	uint32_t a, b, c;
	CHECK(0 == lg_names_id(t, LG_NAMES_INSTANCE, "host-1", 6, 1, &a) && a == 1);
	CHECK(0 == lg_names_id(t, LG_NAMES_ADAPTER, "host-1", 6, 1, &b) && b == 1); /* the same text under another kind is another string */
	CHECK(0 == lg_names_id(t, LG_NAMES_INSTANCE, "host-2", 6, 1, &c) && c == 2);
	CHECK(0 == lg_names_id(t, LG_NAMES_INSTANCE, "host-1", 6, 1, &a) && a == 1);
	CHECK(LG_E_NOT_FOUND == lg_names_id(t, LG_NAMES_INSTANCE, "host-3", 6, 0, &a));
	CHECK(LG_E_BAD_ARG == lg_names_id(t, LG_NAMES_INSTANCE, "", 0, 1, &a));
	memset(longest, 'z', sizeof longest);
	CHECK(0 == lg_names_id(t, LG_NAMES_INSTANCE, longest, LG_NAMES_MAX, 1, &a) && a == 3);
	CHECK(LG_E_BAD_ARG == lg_names_id(t, LG_NAMES_INSTANCE, longest, LG_NAMES_MAX + 1, 1, &a));
	CHECK(0 == lg_graph_txn_commit(t));
	/* the ids and strings are there for the next txn, and the next id carries on */
	CHECK((t = t_begin(g, NULL, 0)));
	size_t n;
	const char *s = lg_names_str(t, LG_NAMES_INSTANCE, 2, &n);
	CHECK(s && n == 6 && !memcmp(s, "host-2", 6));
	s = lg_names_str(t, LG_NAMES_INSTANCE, 3, &n);
	CHECK(s && n == LG_NAMES_MAX && !memcmp(s, longest, n));
	CHECK(0 == lg_names_id(t, LG_NAMES_INSTANCE, "host-3", 6, 1, &a) && a == 4);
	CHECK(0 == lg_names_id(t, LG_NAMES_ADAPTER, "other", 5, 1, &a) && a == 2);
	CHECK(!lg_names_str(t, LG_NAMES_INSTANCE, 9, &n) && lg_graph_txn_error(t) == LG_E_CORRUPT);
	lg_graph_txn_abort(t);
	lg_graph_close(g);
}

static void test_task_select(void){
	const char *body = "{\"adapters\":{\"P\":{\"query\":\"n(type='foo')\",\"limit\":1},\"Q\":{\"query\":\"n(type='foo')\",\"limit\":1}},"
	                   "\"nodes\":[{\"type\":\"foo\",\"value\":\"1\"},{\"type\":\"foo\",\"value\":\"2\"}]}";
	init_t in = { body };
	char id[LG_JOB_ID_MAX + 1];
	CHECK(0 == t_job_create(lg, NULL, NULL, init_body, &in, id));
	lg_graph_t g;
	lg_graph_txn_t t = begin(&g, id, 0);
	char ptid[LG_TASK_ID_LEN + 1];
	const char *recs;
	unsigned long long first;
	CHECK(claim(t, "P", 3600000000LL, ptid, &recs) && 1 == rec_ids(recs, &first, 1));
	CHECK(drain(t, "P") == 1 && drain(t, "Q") == 2);
	CHECK(count_tasks(t, NULL) == 4);

	lg_jbuf_t b = { 0 };
	size_t n;
	int more;
	const char *pad[] = { "P", NULL }, *tids[] = { ptid, NULL };
	uint64_t ids[] = { first };
	const char *s;

	lg_task_sel_t sel = { .adapters = pad };
	lg_jbuf_byte(&b, JSB_ARR);
	CHECK(0 == lg_task_list(t, NULL, 0, &sel, LG_TASK_DATA_AUTO, &b, &n, &more, NULL));
	lg_jbuf_byte(&b, JSB_ARR_END);
	s = text(&b);
	CHECK(n == 2 && count_str(s, "\"adapter\":\"P\"") == 2 && !strstr(s, "\"chains\""));

	sel = (lg_task_sel_t){ .tasks = tids };
	b = (lg_jbuf_t){ 0 };
	lg_jbuf_byte(&b, JSB_ARR);
	CHECK(0 == lg_task_list(t, NULL, 0, &sel, LG_TASK_DATA_ON, &b, &n, &more, NULL));
	lg_jbuf_byte(&b, JSB_ARR_END);
	s = text(&b);
	CHECK(n == 1 && strstr(s, ptid) && strstr(s, "\"chains\""));

	/* an id selection keeps the tasks holding it (one per adapter) and shows only the matching records */
	sel = (lg_task_sel_t){ .ids = ids, .nids = 1 };
	b = (lg_jbuf_t){ 0 };
	lg_jbuf_byte(&b, JSB_ARR);
	CHECK(0 == lg_task_list(t, NULL, 0, &sel, LG_TASK_DATA_AUTO, &b, &n, &more, NULL));
	lg_jbuf_byte(&b, JSB_ARR_END);
	s = text(&b);
	CHECK(n == 2 && count_str(s, "\"chains\"") == 2);
	b = (lg_jbuf_t){ 0 };
	lg_jbuf_byte(&b, JSB_ARR);
	CHECK(0 == lg_task_list(t, NULL, 0, &sel, LG_TASK_DATA_OFF, &b, &n, &more, NULL));
	lg_jbuf_byte(&b, JSB_ARR_END);
	s = text(&b);
	CHECK(n == 2 && !strstr(s, "\"chains\""));

	/* the single-task read is the claim shape: header, then the records */
	b = (lg_jbuf_t){ 0 };
	lg_task_ctx_t ctx = { "job-x", 7, NULL };
	CHECK(0 == lg_task_get(t, ptid, &ctx, &b));
	CHECK(b.n > 0);
	s = text(&b);
	char want[LG_TASK_ID_LEN + 16];
	snprintf(want, sizeof want, "\"task\":\"%s\"", ptid);
	CHECK(strstr(s, "\"job\":\"job-x\"") && !strstr(s, "\"location\"") && strstr(s, want) && strstr(s, "\"priority\":7"));
	free(b.p);
	{
		char p[LG_TASK_PATH_MAX];
		lg_task_path(p, "a b/c%~", "J", "T");                    /* the name is percent-encoded: it is one path segment */
		CHECK(!strcmp(p, "/lg/adapter/a%20b%2Fc%25~/J/T"));
	}
	b = (lg_jbuf_t){ 0 };
	CHECK(LG_E_NOT_FOUND == lg_task_get(t, "00000000-0000-7000-8000-000000000063", NULL, &b));
	free(b.p);

	/* bulk update: selectors and the fields they set */
	char json[256];
	CHECK(bulk(t, "{\"adapter\":\"Q\",\"update\":{\"state\":\"error\",\"details\":\"nope\"}}") == 2);
	CHECK(count_tasks(t, "error") == 2 && count_str(task_list_text(t), "\"details\":\"nope\"") == 2);
	CHECK(bulk(t, "{\"adapter\":[\"Q\"],\"state\":\"error\",\"update\":{\"details\":null}}") == 2);
	CHECK(!strstr(task_list_text(t), "\"details\":\""));
	snprintf(json, sizeof json, "{\"task\":\"%s\",\"update\":{\"state\":\"retry\",\"timeout\":7,\"touch\":true}}", ptid);
	CHECK(bulk(t, json) == 1 && count_tasks(t, "retry") == 1);
	CHECK(bulk(t, "{\"id\":[99999],\"update\":{\"state\":\"done\"}}") == 0);
	/* a list that is given but empty selects nothing (omitted: everything) */
	CHECK(bulk(t, "{\"id\":[],\"update\":{\"state\":\"void\"}}") == 0);
	CHECK(bulk(t, "{\"adapter\":[],\"update\":{\"state\":\"void\"}}") == 0);
	CHECK(bulk(t, "{\"task\":[],\"update\":{\"state\":\"void\"}}") == 0);
	CHECK(count_tasks(t, NULL) == 4);
	{
		uint64_t none[1];
		const char *noad[] = { NULL };
		sel = (lg_task_sel_t){ .ids = none, .nids = 0 };
		b = (lg_jbuf_t){ 0 };
		lg_jbuf_byte(&b, JSB_ARR);
		CHECK(0 == lg_task_list(t, NULL, 0, &sel, LG_TASK_DATA_AUTO, &b, &n, &more, NULL));
		lg_jbuf_byte(&b, JSB_ARR_END);
		text(&b);
		CHECK(n == 0);
		sel = (lg_task_sel_t){ .adapters = noad };
		b = (lg_jbuf_t){ 0 };
		lg_jbuf_byte(&b, JSB_ARR);
		CHECK(0 == lg_task_list(t, NULL, 0, &sel, LG_TASK_DATA_AUTO, &b, &n, &more, NULL));
		lg_jbuf_byte(&b, JSB_ARR_END);
		text(&b);
		CHECK(n == 0);
	}
	snprintf(json, sizeof json, "{\"id\":%llu,\"adapter\":\"P\",\"update\":{\"state\":\"retry\"}}", first);
	CHECK(bulk(t, json) == 1 && count_tasks(t, "retry") == 1);
	/* an unknown member is refused */
	{
		uint8_t *res;
		size_t rn, cnt;
		const char *bad[] = { "{\"adapter\":\"P\",\"update\":{\"retry\":-1}}", "{\"adapter\":\"P\",\"update\":{\"timeout\":\"x\"}}",
		                      "{\"adapter\":1,\"update\":{\"retry\":true}}", "{\"bogus\":1,\"update\":{\"retry\":true}}",
		                      "{\"adapter\":[1],\"update\":{\"retry\":true}}", "{\"adapter\":[\"a\\u0000b\"],\"update\":{\"retry\":true}}",
		                      "{\"state\":[],\"update\":{\"retry\":true}}", "{\"id\":[1,\"x\"],\"update\":{\"retry\":true}}", "{\"id\":\"x\",\"update\":{\"retry\":true}}", "{\"id\":-1,\"update\":{\"retry\":true}}" };
		for(size_t i = 0; i < sizeof bad / sizeof *bad; i++){
			CHECK(0 == lg_value_encode(NULL, bad[i], strlen(bad[i]), &res, &rn));
			CHECK(LG_E_BAD_ARG == lg_task_update(t, res, rn, clock_us, &cnt));
			lg_mem_free(res);
		}
	}
	/* a selector list is not capped: 65 names that match no task select none */
	{
		char json[1024], *w = json;
		w += snprintf(w, sizeof json - (size_t)(w - json), "{\"adapter\":[");
		for(int i = 0; i < 65; i++)
			w += snprintf(w, sizeof json - (size_t)(w - json), "%s\"a%d\"", i ? "," : "", i);
		strcpy(w, "],\"update\":{\"retry\":true}}");
		uint8_t *res;
		size_t rn, cnt;
		CHECK(0 == lg_value_encode(NULL, json, strlen(json), &res, &rn));
		CHECK(0 == lg_task_update(t, res, rn, clock_us, &cnt) && cnt == 0);
		lg_mem_free(res);
	}
	lg_graph_txn_abort(t);
	lg_graph_close(g);
}

static int claim_sel(lg_graph_txn_t t, const char *adapter, const lg_claim_sel_t *sel, char tid[LG_TASK_ID_LEN + 1], const char **recs){
	lg_jbuf_t b = { 0 };
	int found;
	lg_jbuf_byte(&b, JSB_ARR);
	CHECK(0 == lg_task_claim(t, adapter, sel, clock_us, 3600000000LL, NULL, tid, &b, &found));
	lg_jbuf_byte(&b, JSB_ARR_END);
	*recs = text(&b);
	return found;
}

typedef struct { char s[512]; } pairs_t;

static lg_err_t work_pairs(lg_graph_txn_t t, pairs_t *p){
	lg_work_t *w;
	lg_err_t r = lg_work_open(t, &w);
	const char *adapter, *query;
	int64_t ready;
	uint32_t active;
	while(!r && lg_work_next(w, &adapter, &query, &ready, &active)){
		size_t n = strlen(p->s);
		snprintf(p->s + n, sizeof p->s - n, "%s%s|%s", n ? " " : "", adapter, query);
	}
	lg_work_close(w);
	return r;
}

#define Q_FOO "n(type='foo')"
#define Q_BAR "n(type='bar')"

/* the ready time of the one work pair of adapter R, or -1 when it has none; *n its active tasks */
static int64_t work_ready(lg_graph_txn_t t, uint32_t *n){
	lg_work_t *w;
	CHECK(0 == lg_work_open(t, &w));
	const char *adapter, *query;
	int64_t ready, got = -1;
	uint32_t active;
	*n = 0;
	while(lg_work_next(w, &adapter, &query, &ready, &active))
		if(!strcmp(adapter, "R")){
			CHECK(got == -1);
			got = ready;
			*n = active;
		}
	lg_work_close(w);
	return got;
}

/* a work pair is ready now for a pending flow or a retry task; for leased work, when the soonest lease runs out; it counts its active tasks */
static void test_work_ready(void){
	init_t in = { "{\"adapters\":{\"R\":{\"query\":\"n()\",\"limit\":1}},\"nodes\":[{\"type\":\"t\",\"value\":\"1\"}]}" };
	char id[LG_JOB_ID_MAX + 1];
	CHECK(0 == t_job_create(lg, NULL, NULL, init_body, &in, id));
	lg_graph_t g;
	lg_graph_txn_t t = begin(&g, id, 0);
	char tid[LG_TASK_ID_LEN + 1], tid2[LG_TASK_ID_LEN + 1];
	const char *recs;
	uint32_t n;
	CHECK(work_ready(t, &n) == 0 && n == 0);                        /* the stream has a match */
	CHECK(claim(t, "R", 10000000, tid, &recs));
	CHECK(work_ready(t, &n) == clock_us + 10000000 && n == 1);      /* leased until the timeout */
	post_txn(t, "{\"nodes\":[{\"type\":\"t\",\"value\":\"2\"}]}");
	CHECK(work_ready(t, &n) == 0 && n == 1);                        /* the stream grew */
	CHECK(claim(t, "R", 5000000, tid2, &recs));
	CHECK(work_ready(t, &n) == clock_us + 5000000 && n == 2);       /* the sooner of two leases */
	CHECK(bulk(t, "{\"state\":\"active\",\"update\":{\"state\":\"retry\"}}") == 2);
	CHECK(work_ready(t, &n) == 0 && n == 0);                        /* retry is ready at once, and not active */
	CHECK(claim(t, "R", LG_TIMEOUT_NONE, tid, &recs) && claim(t, "R", LG_TIMEOUT_NONE, tid2, &recs));
	CHECK(work_ready(t, &n) == INT64_MAX && n == 2);                /* leases that never run out */
	CHECK(bulk(t, "{\"update\":{\"state\":\"done\"}}") == 2);
	CHECK(work_ready(t, &n) == -1);
	lg_graph_txn_abort(t);
	lg_graph_close(g);
}

/* one flow's object out of a config read (up to its closing brace), or NULL */
static const char *flow_obj(const char *cfg, const char *query, char *out, size_t cap){
	char pat[256];
	snprintf(pat, sizeof pat, "\"%s\":{", query);
	const char *p = strstr(cfg, pat);
	if(!p)
		return NULL;
	const char *e = strchr(p, '}');
	CHECK(e && (size_t)(e - p) < cap);
	memcpy(out, p, (size_t)(e - p) + 1);
	out[e - p + 1] = 0;
	return out;
}

/* the task's adapters_rev */
static uint64_t task_rev(lg_graph_txn_t t, const char *tid){
	lg_task_info_t i;
	CHECK(0 == lg_task_info(t, tid, &i));
	uint64_t r = i.adapters_rev;
	lg_task_info_free(&i);
	return r;
}

/* the number of tasks of a flow query, through the selector */
static size_t tasks_of_query(lg_graph_txn_t t, const char *query, unsigned mask){
	const char *qs[] = { query, NULL };
	lg_task_sel_t sel = { .state_mask = mask, .queries = qs };
	lg_jbuf_t b = { 0 };
	size_t n;
	int more;
	lg_jbuf_byte(&b, JSB_ARR);
	CHECK(0 == lg_task_list(t, NULL, 0, &sel, LG_TASK_DATA_OFF, &b, &n, &more, NULL));
	free(b.p);
	return n;
}

/* $adapters: the flows' settings as a graph property with its own $updateID, which a task records as adapters_rev; flows
 * adjusts flows in place; a revived query continues from the flow it replaces; drain false abandons the retired flow */
static void test_adapters_prop(void){
	const char *body = "{\"adapters\":{\"P\":{\"query\":\"" Q_FOO "\",\"limit\":1},\"O\":{\"query\":\"" Q_FOO "\"}},"
	                   "\"nodes\":[{\"type\":\"foo\",\"value\":\"1\"},{\"type\":\"foo\",\"value\":\"2\"},{\"type\":\"foo\",\"value\":\"3\"}]}";
	init_t in = { body };
	char id[LG_JOB_ID_MAX + 1];
	CHECK(0 == t_job_create(lg, NULL, NULL, init_body, &in, id));
	lg_graph_t g;
	lg_graph_txn_t t = begin(&g, id, 0);
	char tid[LG_TASK_ID_LEN + 1], t2[LG_TASK_ID_LEN + 1];
	const char *recs;
	const lg_txnid_t made = lg_job_adapters_update_id(t, 0);
	CHECK(made >= 1);
	{ /* the property holds the settings and start, no progress; the client cannot write it */
		lg_prop_t *p = lg_graph_get(t, "$adapters", 9, 0);
		lg_pv_t v = { NULL, 0, NULL };
		CHECK(p && 0 == lg_graph_prop_value(t, p, &v));
		lg_jbuf_t b = { 0 };
		CHECK(v.n > 1 && v.p[v.n - 1] == JSB_DOC_END);
		lg_jbuf_add(&b, v.p, v.n - 1);
		const char *got = text(&b);
		CHECK(strstr(got, "\"P\":{\"query\":\"" Q_FOO "\",\"flows\":{\"" Q_FOO "\":{\"filter\":\"\",\"limit\":1,") && strstr(got, "\"start\":") && !strstr(got, "status"));
		lg_graph_pv_free(&v);
		lg_mem_free(p);
		CHECK(!lg_graph_set(t, "$adapters", 9, "x", 1) && LG_E_RESERVED_KEY == lg_graph_txn_last_error(t) && !lg_graph_txn_error(t));
	}
	/* a task records the $updateID its flow's settings last changed in */
	CHECK(claim(t, "P", 60000000, tid, &recs) && task_rev(t, tid) == made);
	CHECK(0 == lg_graph_txn_split(t));
	/* a change to P's settings moves P's rev, not O's */
	CHECK(0 == cfg_post(t, NULL, "{\"P\":{\"timeout\":9}}"));
	const lg_txnid_t changed = lg_job_adapters_update_id(t, 0);
	CHECK(changed > made);
	CHECK(claim(t, "P", 60000000, t2, &recs) && task_rev(t, t2) == changed);
	CHECK(claim(t, "O", 60000000, t2, &recs) && task_rev(t, t2) == made);
	/* $delete is refused, and a stale $updateID is a conflict */
	CHECK(0 == lg_graph_txn_split(t));
	CHECK(LG_E_BAD_ARG == cfg_post(t, NULL, "{\"$delete\":[\"P\"]}"));
	{
		char js[96];
		snprintf(js, sizeof js, "{\"$updateID\":%llu,\"limit\":2}", (unsigned long long)made);
		CHECK(LG_E_CONFLICT == cfg_post(t, "P", js));
		snprintf(js, sizeof js, "{\"$updateID\":%llu,\"limit\":2}", (unsigned long long)changed);
		CHECK(0 == cfg_post(t, "P", js));
	}
	/* flows adjusts a flow in place and makes none: an unknown query is refused */
	CHECK(0 == cfg_post(t, "P", "{\"query\":\"" Q_BAR "\"}"));
	CHECK(0 == cfg_post(t, "P", "{\"flows\":{\"" Q_FOO "\":{\"limit\":5}}}"));
	CHECK(flow_autotask(t, "P", Q_FOO) == 0 && flow_autotask(t, "P", Q_BAR) == 1);
	CHECK(LG_E_BAD_ARG == cfg_post(t, "P", "{\"flows\":{\"n(type='nope')\":{}}}"));
	CHECK(LG_E_BAD_ARG == cfg_post(t, "P", "{\"flows\":{\"" Q_FOO "\":{\"drain\":false}}}"));
	/* a revived query continues from where the flow it replaces got to, not from its own bookmark */
	post_txn(t, "{\"nodes\":[{\"type\":\"bar\",\"value\":\"4\"}]}");
	{ /* (the retired flow's buffer would go first) */
		const char *qs[] = { Q_BAR };
		lg_claim_sel_t sel = { .queries = qs, .nqueries = 1 };
		CHECK(claim_sel(t, "P", &sel, t2, &recs) && strstr(recs, "\"value\":\"4\""));
	}
	const unsigned long long bar_pos = flow_num(t, "P", "pos");
	CHECK(0 == cfg_post(t, "P", "{\"query\":\"" Q_FOO "\"}"));
	CHECK(flow_num(t, "P", "pos") == bar_pos && flow_num(t, "P", "start") == bar_pos);
	/* the old flow's tasks and buffer drain; with drain false they are dropped: waiting tasks voided, active ones kept */
	CHECK(0 == lg_task_finish(t, tid, LG_TASK_RETRY, NULL, clock_us, NULL));
	CHECK(tasks_of_query(t, Q_FOO, 1u << LG_TASK_RETRY) == 1 && tasks_of_query(t, Q_FOO, 0) >= 2);
	CHECK(0 == cfg_post(t, "P", "{\"query\":\"" Q_BAR "\",\"drain\":false}"));
	CHECK(tasks_of_query(t, Q_FOO, 1u << LG_TASK_RETRY) == 0 && tasks_of_query(t, Q_FOO, 1u << LG_TASK_VOID) == 1);
	CHECK(tasks_of_query(t, Q_FOO, 1u << LG_TASK_ACTIVE) >= 1 && tasks_of_query(t, Q_BAR, 1u << LG_TASK_VOID) == 0);
	/* the selector also takes the bulk update */
	CHECK(bulk(t, "{\"query\":\"" Q_FOO "\",\"state\":\"void\",\"update\":{\"state\":\"retry\"}}") == 1);
	lg_graph_txn_abort(t);
	lg_graph_close(g);
}

/* an adapter has one flow per query: posting a new query retires the old one, which keeps draining; a task is served by its own flow */
static void test_multi(void){
	const char *body = "{\"adapters\":{\"M\":{\"query\":\"" Q_FOO "\",\"limit\":1,\"timeout\":30}},"
	                   "\"nodes\":[{\"type\":\"foo\",\"value\":\"1\"},{\"type\":\"foo\",\"value\":\"2\"}]}";
	init_t in = { body };
	char id[LG_JOB_ID_MAX + 1];
	CHECK(0 == t_job_create(lg, NULL, NULL, init_body, &in, id));
	lg_graph_t g;
	lg_graph_txn_t t = begin(&g, id, 0);
	char tid[LG_TASK_ID_LEN + 1];
	const char *recs;

	/* the first task takes foo 1 and buffers foo 2 (one transaction) */
	CHECK(claim(t, "M", 60000000, tid, &recs) && strstr(recs, "\"value\":\"1\""));
	unsigned long long nid = 0;
	CHECK(1 == rec_ids(recs, &nid, 1));
	CHECK(queued_of(t, "M") == 1);

	/* a new query inherits the old current flow's settings (limit, timeout), starts from its pos, and retires the old flow, buffer and all */
	CHECK(0 == cfg_post(t, "M", "{\"query\":\"" Q_BAR "\"}"));
	{
		lg_jbuf_t b = { 0 };
		CHECK(0 == lg_flow_get(t, "M", clock_us, &b));
		const char *got = text(&b);
		char fb[512], bb[512];
		const char *foo = flow_obj(got, Q_FOO, fb, sizeof fb), *bar = flow_obj(got, Q_BAR, bb, sizeof bb);
		CHECK(foo && bar && strstr(got, fb) < strstr(got, bb));
		CHECK(strstr(got, "\"query\":\"" Q_BAR "\""));
		CHECK(strstr(foo, "\"limit\":1,") && strstr(bar, "\"limit\":1,") && strstr(foo, "\"timeout\":30") && strstr(bar, "\"timeout\":30"));
		CHECK(strstr(foo, "\"autotask\":false") && strstr(foo, "\"qlen\":1") && strstr(bar, "\"autotask\":true") && strstr(bar, "\"qlen\":0"));
	}
	CHECK(queued_of(t, "M") == 1);

	/* a re-post of the retired query keeps its own values (not the current flow's) and makes it current again; then back */
	CHECK(0 == cfg_post(t, "M", "{\"query\":\"" Q_FOO "\",\"autotask\":false,\"limit\":2}"));
	{
		lg_jbuf_t b = { 0 };
		CHECK(0 == lg_flow_get(t, "M", clock_us, &b));
		const char *got = text(&b);
		char fb[512], bb[512];
		const char *foo = flow_obj(got, Q_FOO, fb, sizeof fb), *bar = flow_obj(got, Q_BAR, bb, sizeof bb);
		CHECK(foo && bar);
		CHECK(strstr(got, "\"query\":\"" Q_FOO "\"") && strstr(foo, "\"limit\":2") && strstr(foo, "\"timeout\":30"));
		CHECK(strstr(bar, "\"limit\":1,") && strstr(bar, "\"autotask\":false"));
	}
	/* demotion switched bar's autotask off, and a re-post takes its own values */
	CHECK(0 == cfg_post(t, "M", "{\"query\":\"" Q_BAR "\"}"));
	CHECK(0 == cfg_post(t, "M", "{\"query\":\"" Q_BAR "\",\"autotask\":true}"));
	CHECK(flow_num(t, "M", "qlen") == 0);

	/* the stream has two bar nodes in one transaction: one task and one buffered record; the retired flow still has foo 2 */
	post_txn(t, "{\"nodes\":[{\"type\":\"bar\",\"value\":\"3\"},{\"type\":\"bar\",\"value\":\"4\"}]}");
	{
		pairs_t p = { "" };
		CHECK(0 == work_pairs(t, &p));
		CHECK(!strcmp(p.s, "M|" Q_BAR " M|" Q_FOO) || !strcmp(p.s, "M|" Q_FOO " M|" Q_BAR));
	}

	/* a claim pinned to a query builds from that flow only */
	{
		const char *qs[] = { Q_BAR };
		lg_claim_sel_t sel = { .queries = qs, .nqueries = 1 };
		CHECK(claim_sel(t, "M", &sel, tid, &recs) && strstr(recs, "\"value\":\"3\"") && !strstr(recs, "\"value\":\"2\""));
		const char *qf[] = { Q_FOO };
		sel.queries = qf;
		CHECK(claim_sel(t, "M", &sel, tid, &recs) && strstr(recs, "\"value\":\"2\""));
		CHECK(!claim_sel(t, "M", &sel, tid, &recs));
	}
	CHECK(queued_of(t, "M") == 1);

	/* a limit in the selector replaces the flow's for the task built */
	post_txn(t, "{\"nodes\":[{\"type\":\"bar\",\"value\":\"5\"}]}");
	CHECK(claim(t, "M", 60000000, tid, &recs) && strstr(recs, "\"value\":\"4\""));
	{
		lg_claim_sel_t sel = { .limit = 3 };
		CHECK(!claim_sel(t, "M", &sel, tid, &recs) || strstr(recs, "\"value\":\"5\""));
	}

	/* inject picks its flow by query and pushes onto that flow's buffer: the current one when none is named, NOT_FOUND for an unknown one */
	{
		lg_err_t err;
		CHECK(inject_id(t, "M", Q_FOO, nid, 3, &err) == 3 && !err);
		CHECK(inject_id(t, "M", NULL, nid, 1, &err) == 0 && !err); /* the current flow is bar's: a foo node is no match */
		CHECK(inject_id(t, "M", "n(type='nope')", nid, 1, &err) == 0 && err == LG_E_NOT_FOUND);
		CHECK(inject_query(t, "M", NULL, &err) == 3 && !err);
		lg_ql_budget_t bud;
		lg_ql_budget_init(&bud, lg);
		size_t cnt = 0;
		CHECK(0 == lg_task_inject_flow(t, &bud, "M", Q_FOO, NULL, &cnt) && cnt == 2);
		CHECK(LG_E_NOT_FOUND == lg_task_inject_flow(t, &bud, "M", "n(type='nope')", NULL, &cnt));
		/* the filter selects within the flow's matches, it does not replace its query */
		CHECK(0 == lg_task_inject_flow(t, &bud, "M", Q_FOO, "1(value='1')", &cnt) && cnt == 1);
	}

	/* the ignore list skips open tasks by id */
	{
		char first[LG_TASK_ID_LEN + 1];
		CHECK(claim(t, "M", 60000000, first, &recs));
		const char *ig[] = { first };
		lg_claim_sel_t sel = { .ignore = ig, .nignore = 1 };
		char other[LG_TASK_ID_LEN + 1];
		CHECK(claim_sel(t, "M", &sel, other, &recs) && strcmp(first, other));
	}

	/* a retired flow can be switched off on its own, in place: its buffer and open tasks wait, and the adapter's other flow is not held back */
	CHECK(0 == cfg_post(t, "M", "{\"flows\":{\"" Q_FOO "\":{\"enabled\":false}}}"));
	{
		lg_jbuf_t b = { 0 };
		CHECK(0 == lg_flow_get(t, "M", clock_us, &b));
		char fb[512];
		const char *got = text(&b);
		CHECK(flow_obj(got, Q_FOO, fb, sizeof fb) && strstr(fb, "\"enabled\":false") && strstr(got, "\"query\":\"" Q_BAR "\""));
		CHECK(strstr(fb, "\"tasks\":") && !strstr(fb, "\"tasks\":0") && !strstr(fb, "\"qlen\":0") && strstr(fb, "\"active\":false"));
		pairs_t p = { "" };
		CHECK(0 == work_pairs(t, &p));
		CHECK(!strstr(p.s, Q_FOO) && strstr(p.s, Q_BAR));
	}
	{
		/* everything open for bar gets claimed; foo's buffered and open tasks stay as they are */
		char before[512], after[512];
		lg_jbuf_t b = { 0 };
		CHECK(0 == lg_flow_get(t, "M", clock_us, &b));
		CHECK(flow_obj(text(&b), Q_FOO, before, sizeof before));
		while(claim(t, "M", 3600000000LL, tid, &recs))
			;
		CHECK(0 == lg_flow_get(t, "M", clock_us, &b));
		CHECK(flow_obj(text(&b), Q_FOO, after, sizeof after) && !strcmp(before, after));
		unsigned fq = 0; /* only foo's records are left in the buffers */
		CHECK(1 == sscanf(strstr(after, "\"qlen\":"), "\"qlen\":%u", &fq) && fq > 0 && queued_of(t, "M") == fq);
	}
	lg_graph_txn_abort(t);
	lg_graph_close(g);
}


static void del_node(lg_graph_txn_t t, const char *val){
	lg_node_t *n = t_node_lookup(t, "foo", 3, val, strlen(val), 0);
	CHECK(n && lg_graph_delete(t, (lg_entry_t *)n));
	lg_mem_free(n);
	CHECK(0 == lg_graph_txn_split(t));
}

/* the match of one txn is read as of that txn's own commit, so a record deleted later is still served when its txn is read,
 * and a flow that starts past the delete never sees it; a delete is no match, and a node that comes back is a new match */
static void test_deletes(void){
	const char *body = "{\"adapters\":{\"A\":{\"query\":\"n(type='foo')\",\"limit\":10,\"pos\":1},\"L\":{\"query\":\"n(type='foo')\",\"limit\":1,\"pos\":1},"
	                   "\"E\":{\"query\":\"n()->e()->n()\",\"limit\":10,\"pos\":1},\"R\":{\"query\":\"n(color='red')\",\"limit\":10,\"pos\":1}},"
	                   "\"nodes\":[{\"type\":\"foo\",\"value\":\"1\",\"color\":\"red\"},{\"type\":\"foo\",\"value\":\"2\"}],"
	                   "\"chains\":[[{\"type\":\"foo\",\"value\":\"1\"},{\"type\":\"bar\"},{\"type\":\"foo\",\"value\":\"2\"}]]}";
	init_t in = { body };
	char id[LG_JOB_ID_MAX + 1];
	CHECK(0 == t_job_create(lg, NULL, NULL, init_body, &in, id));
	lg_graph_t g;
	lg_graph_txn_t t = begin(&g, id, 0);
	char tid[LG_TASK_ID_LEN + 1];
	const char *recs;
	unsigned long long ids[8];
	post_txn(t, "{\"nodes\":[{\"type\":\"foo\",\"value\":\"3\"},{\"type\":\"foo\",\"value\":\"4\"}]}");
	lg_txnid_t t_del = lg_graph_txn_next_id(t);
	del_node(t, "2"); /* takes the bar edge with it */
	del_node(t, "4");
	const lg_txnid_t end = lg_graph_txn_next_id(t);
	CHECK(end == t_del + 2);

	/* every record is served as its txn left it, the deleted ones too; reading the delete txns adds nothing */
	CHECK(claim(t, "A", 60000000, tid, &recs));
	CHECK(rec_ids(recs, ids, 8) == 4 && count_str(recs, "\"type\":\"foo\"") == 4);
	CHECK(strstr(recs, "\"value\":\"2\"") && strstr(recs, "\"value\":\"4\""));
	CHECK(flow_num(t, "A", "pos") == end && !claim(t, "A", 60000000, tid, &recs));

	/* the edge and the node that were deleted under it still make the chain */
	CHECK(claim(t, "E", 60000000, tid, &recs));
	CHECK(count_str(recs, "\"type\":\"bar\"") == 1 && count_str(recs, "\"$ID\":") == 3);
	CHECK(!claim(t, "E", 60000000, tid, &recs));

	/* the buffer keeps a match whose record is deleted before the task that holds it is built */
	CHECK(claim(t, "L", 60000000, tid, &recs) && strstr(recs, "\"value\":\"1\"") && queued_of(t, "L") == 1);
	CHECK(claim(t, "L", 60000000, tid, &recs) && strstr(recs, "\"value\":\"2\"") && queued_of(t, "L") == 0);
	CHECK(claim(t, "L", 60000000, tid, &recs) && strstr(recs, "\"value\":\"3\"") && queued_of(t, "L") == 1);
	CHECK(claim(t, "L", 60000000, tid, &recs) && strstr(recs, "\"value\":\"4\"") && queued_of(t, "L") == 0);
	CHECK(!claim(t, "L", 60000000, tid, &recs));
	CHECK(count_tasks(t, NULL) == 6 && 0 == lg_graph_txn_error(t)); /* listing renders the deleted records without complaint */

	/* a flow that starts at or past the delete never sees what is gone: the delete txns themselves bring nothing new */
	char pos_t[32];
	for(lg_txnid_t p = t_del; p <= end; p++){
		snprintf(pos_t, sizeof pos_t, "{\"pos\":%llu}", (unsigned long long)p);
		CHECK(0 == cfg_post(t, "A", pos_t));
		CHECK(drain(t, "A") == 0 && flow_num(t, "A", "pos") == end);
	}

	/* a record created and deleted in one txn was never visible */
	post(t, "{\"nodes\":[{\"type\":\"foo\",\"value\":\"9\"}]}");
	{
		lg_node_t *n = t_node_lookup(t, "foo", 3, "9", 1, 0);
		CHECK(n && lg_graph_delete(t, (lg_entry_t *)n));
		lg_mem_free(n);
	}
	CHECK(0 == lg_graph_txn_split(t));
	CHECK(drain(t, "A") == 0 && flow_num(t, "A", "pos") == end + 1);

	/* the same key again is a new node: a new match, served once, under a new ID */
	post_txn(t, "{\"nodes\":[{\"type\":\"foo\",\"value\":\"2\"}]}");
	CHECK(claim(t, "A", 60000000, tid, &recs));
	CHECK(rec_ids(recs, ids, 8) == 1 && ids[0] > 3 && strstr(recs, "\"value\":\"2\""));
	CHECK(!claim(t, "A", 60000000, tid, &recs));

	/* a property that goes away stops matching; when it comes back the match is new */
	CHECK(0 == cfg_post(t, "R", "{\"pos\":0}"));
	{
		lg_node_t *n = t_node_lookup(t, "foo", 3, "1", 1, 0);
		CHECK(n);
		lg_graph_node_unset(t, n, "color", 5);
		lg_mem_free(n);
	}
	CHECK(0 == lg_graph_txn_split(t));
	CHECK(drain(t, "R") == 0);
	post_txn(t, "{\"nodes\":[{\"type\":\"foo\",\"value\":\"1\",\"color\":\"red\"}]}");
	CHECK(claim(t, "R", 60000000, tid, &recs) && strstr(recs, "\"value\":\"1\"") && count_str(recs, "\"$ID\":") == 1);
	CHECK(!claim(t, "R", 60000000, tid, &recs));

	lg_graph_txn_abort(t);
	lg_graph_close(g);
}

int main(void){
	t_tmpdir(dir);
	lg = lg_new();
	CHECK(!lg_set_dir(lg, dir));
	test_deletes();
	test_pos();
	test_filter_keeps_buffer();
	test_request_flow();
	test_flow_restore();
	test_autotask();
	test_task_burst();
	test_retired_autotask();
	test_timeout_bound();
	test_retries();
	test_idle();
	test_void_and_active();
	test_release_is_retry();
	test_flow_set_native();
	test_flow_set_refused();
	test_task_restore_refusals();
	test_claim_read_ahead();
	test_task_owner();
	test_record_pos();
	test_post_guard();
	test_guard_errors();
	test_reports();
	test_report_claims();
	test_adapter_ids();
	test_names();
	test_claimlog();
	test_long_adapter();
	test_many_adapters();
	test_task_select();
	test_flow();
	test_bad_config();
	test_config_post();
	test_patterns();
	test_change();
	test_timeout();
	test_claim_past_active();
	test_batch();
	test_txn_bounds();
	test_task_ids();
	test_multi();
	test_adapters_prop();
	test_work_ready();
	lg_free(lg);
	t_rmtree(dir);
	puts("ok");
	return 0;
}
