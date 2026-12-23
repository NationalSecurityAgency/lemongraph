/* The native API (store.h): jobs, graph writes, flows, claim and finish, access, listing and bulk delete, with no jsb. */
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "export.h"
#include "db.h"
#include "ingest.h"
#include "jsb.h"
#include "keys.h"
#include "lg_error.h"
#include "store_int.h"
#include "value.h"
#include "check.h"
#include "tmphelp.h"

#define MB (1024 * 1024)

static lg_t *lg;
static char dir[] = "/tmp/lg-store-XXXXXX";
static const lg_graph_opts_t opts = { .pad_size = 1 * MB, .max_size = 32 * MB };

typedef char jid_t[LG_JOB_ID_MAX + 1];

static lg_keyval_t kstr(uint8_t *b, const char *s){
	size_t n = strlen(s);
	b[0] = JSB_STR;
	memcpy(b + 1, s, n);
	b[n + 1] = JSB_DOC_END;
	return (lg_keyval_t){ b, n + 2 };
}

static int is_err(lg_err_t e, const char *text){
	const char *msg = "";
	return lg_last_error(lg, &msg) == e && strstr(msg, text);
}

/* ---- helpers over the handle API ---- */

static lg_err_t end(lg_store_txn_t *tx, lg_err_t r){
	return r ? lg_store_abort(tx, r) : lg_store_commit(tx);
}

/* fn(txn, ud) in a read handle */
static lg_err_t rd(const lg_store_t *st, const char *id, lg_err_t (*fn)(lg_graph_txn_t, void *), void *ud){
	lg_store_txn_t *tx;
	lg_err_t r = lg_store_begin(st, id, LG_STORE_READ, &tx);
	return r ? r : end(tx, fn ? fn(lg_store_graph(tx), ud) : LG_OK);
}

/* fn(txn, ud) in a write handle, redone on LG_E_AGAIN */
static lg_err_t wr(const lg_store_t *st, const char *id, lg_err_t (*fn)(lg_graph_txn_t, void *), void *ud){
	lg_store_txn_t *tx;
	lg_err_t r = lg_store_begin(st, id, LG_STORE_WRITE, &tx);
	while(!r){
		r = end(tx, fn(lg_store_graph(tx), ud));
		if(r != LG_E_AGAIN)
			break;
		r = 0;
	}
	return r;
}

typedef struct { const char *adapter; int enable; unsigned priority; const char *roles; unsigned hosts; unsigned runs; } init_t;

static lg_err_t add_host(lg_graph_txn_t txn, const char *name){
	uint8_t t[16], v[64];
	lg_keyval_t k[2] = { kstr(t, "host"), kstr(v, name) };
	lg_node_t *n = lg_graph_node_resolve(txn, k, 2);
	lg_mem_free(n);
	return n ? 0 : lg_graph_txn_error(txn);
}

/* what a new job is given after lg_store_create */
static lg_err_t init_job(lg_graph_txn_t txn, void *ud){
	init_t *i = ud;
	i->runs++;
	lg_err_t r = 0;
	if(i->adapter){
		lg_flow_cfg_t f = { .set = LG_FLOW_SET_LIMIT, .query = "n(type='host')", .limit = 1 };
		r = lg_flow_set(txn, i->adapter, &f);
	}
	if(!r && i->roles)
		r = lg_graph_roles_set(txn, i->roles, strlen(i->roles));
	if(!r && i->priority){
		lg_job_settings_t s = { .set = LG_JOB_SET_PRIORITY, .priority = i->priority };
		r = lg_job_set(txn, &s);
	}
	if(!r && i->enable){
		lg_job_settings_t s = { .set = LG_JOB_SET_ENABLED, .enabled = 1 };
		r = lg_job_set(txn, &s);
	}
	for(unsigned h = 0; !r && h < i->hosts; h++){
		char name[32];
		snprintf(name, sizeof name, "h%u.example", h);
		r = add_host(txn, name);
	}
	return r;
}

static void make(const lg_store_t *st, init_t *i, jid_t id){
	CHECK(0 == lg_store_create(st, NULL, NULL, 0, 0, id));
	CHECK(0 == wr(st, id, init_job, i));
}

static lg_err_t post_host(lg_graph_txn_t txn, void *ud){
	return add_host(txn, ud);
}

static lg_err_t fail_not_found(lg_graph_txn_t txn, void *ud){
	(void)txn; (void)ud;
	return LG_E_NOT_FOUND;
}

static lg_err_t count_nodes(lg_graph_txn_t txn, void *ud){
	*(size_t *)ud = lg_graph_nodes_count(txn, 0);
	return 0;
}

static size_t nodes_of(const lg_store_t *st, const char *id){
	size_t n = 0;
	CHECK(0 == rd(st, id, count_nodes, &n));
	return n;
}

static lg_err_t enabled_prio(lg_graph_txn_t txn, void *ud){
	int *v = ud;
	lg_job_settings_t js;
	lg_err_t r = lg_job_settings_get(txn, &js);
	v[0] = js.enabled;
	v[1] = (int)js.priority;
	return r;
}

typedef struct { const char *task; lg_task_info_t info; } load_t;

static lg_err_t load_task(lg_graph_txn_t txn, void *ud){
	load_t *l = ud;
	return lg_task_info(txn, l->task, &l->info);
}

typedef struct { const char *name; unsigned runs; lg_err_t fail; } mark_t;

static lg_err_t mark_host(lg_graph_txn_t txn, void *ud){
	mark_t *m = ud;
	m->runs++;
	if(m->fail)
		return m->fail;
	uint8_t t[16], v[64];
	lg_keyval_t k[2] = { kstr(t, "host"), kstr(v, m->name) };
	lg_node_t *n = lg_graph_node_resolve(txn, k, 2);
	lg_prop_t *p = n ? lg_graph_node_set_json(txn, n, "seen", 4, "true", 4) : NULL;
	lg_mem_free(p);
	lg_mem_free(n);
	return lg_graph_txn_error(txn);
}

typedef struct { int seen, props; } look_t;

static lg_err_t look_host(lg_graph_txn_t txn, void *ud){
	look_t *l = ud;
	uint8_t t[16], v[64];
	lg_keyval_t k[2] = { kstr(t, "host"), kstr(v, "h0.example") };
	lg_node_t *n = lg_graph_node_lookup(txn, k, 2, 0);
	if(!n)
		return LG_E_NOT_FOUND;
	lg_prop_t *p = lg_graph_node_get(txn, n, "seen", 4, 0);
	l->seen = p != NULL;
	lg_mem_free(p);
	lg_mem_free(n);
	return 0;
}

/* finish a task in a write handle, then fn (if any) writes the result; refused and unknown tasks stop before fn */
static lg_err_t finish_with(const lg_store_t *st, const char *job, const char *task, lg_task_state_t to, const char *details,
                       lg_err_t (*fn)(lg_graph_txn_t, void *), void *ud){
	lg_store_txn_t *tx;
	lg_err_t r = lg_store_begin(st, job, LG_STORE_WRITE, &tx);
	while(!r){
		r = lg_store_finish(tx, task, to, details);
		if(!r && fn)
			r = fn(lg_store_graph(tx), ud);
		r = end(tx, r);
		if(r != LG_E_AGAIN)
			break;
		r = 0;
	}
	return r;
}

/* every ID of an iterator, not closed */
typedef struct { jid_t v[16]; size_t n; } ids_t;

static void drain(lg_store_iter_t *it, ids_t *out){
	const char *id;
	out->n = 0;
	while((id = lg_store_next_id(it))){
		CHECK(out->n < 16);
		memcpy(out->v[out->n++], id, LG_JOB_ID_MAX + 1);
	}
	CHECK(0 == lg_store_iter_error(it));
	CHECK(NULL == lg_store_next_id(it)); /* stays at the end */
}

static size_t list_ids(const lg_store_t *st, const lg_store_filter_t *f, ids_t *out){
	lg_store_iter_t *it;
	CHECK(0 == lg_store_list(st, f, &it));
	drain(it, out);
	lg_store_iter_close(it);
	return out->n;
}

static int has_id(const lg_store_t *st, const lg_store_filter_t *f, const char *id){
	ids_t v;
	list_ids(st, f, &v);
	for(size_t i = 0; i < v.n; i++)
		if(!strcmp(v.v[i], id))
			return 1;
	return 0;
}

/* the work rows: how many, each checked to be adapter A's host query over one job */
static size_t work_rows(const lg_store_t *st){
	lg_store_iter_t *it;
	CHECK(0 == lg_store_work(st, NULL, &it));
	size_t n = 0;
	const lg_store_work_t *w;
	while((w = lg_store_next_work(it))){
		CHECK(!strcmp(w->adapter, "A") && !strcmp(w->query, "n(type='host')") && w->ready == 1);
		n++;
	}
	CHECK(0 == lg_store_iter_error(it));
	lg_store_iter_close(it);
	return n;
}

/* ---- scenarios ---- */

static void test_create_and_graph(const lg_store_t *st){
	jid_t id, id2, same;
	CHECK(0 == lg_store_create(st, NULL, NULL, 0, 0, id));
	CHECK(strlen(id) == LG_JOB_ID_MAX);
	/* a chosen id is kept (lowercased); the same one again is refused */
	CHECK(0 == lg_store_create(st, "AAAAAAAA-AAAA-4AAA-8AAA-AAAAAAAAAAAA", NULL, 0, 0, same));
	CHECK(!strcmp(same, "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"));
	CHECK(LG_E_EXISTS == lg_store_create(st, same, NULL, 0, 0, id2));
	CHECK(is_err(LG_E_EXISTS, ""));
	CHECK(LG_E_BAD_ARG == lg_store_create(st, "../x", NULL, 0, 0, id2));
	CHECK(0 == lg_store_create(st, "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb", NULL, 0, 0, NULL));
	CHECK(0 == lg_store_delete(st, "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb"));

	/* a failing first write leaves the job staged and empty */
	init_t bad = { .roles = "[1]" };
	CHECK(LG_E_BAD_ARG == wr(st, same, init_job, &bad));
	CHECK(nodes_of(st, same) == 0);
	int v[2] = { 1, 0 };
	CHECK(0 == rd(st, same, enabled_prio, v) && v[0] == 0);

	/* write, read back with the graph API, set a property */
	CHECK(0 == wr(st, id, post_host, "h0.example"));
	CHECK(nodes_of(st, id) == 1);
	look_t l = { 0 };
	CHECK(0 == rd(st, id, look_host, &l) && !l.seen);
	mark_t m = { "h0.example", 0, 0 };
	CHECK(0 == wr(st, id, mark_host, &m));
	CHECK(0 == rd(st, id, look_host, &l) && l.seen);
	/* a failing write aborts the txn */
	mark_t no = { "h1.example", 0, LG_E_IO };
	CHECK(LG_E_IO == wr(st, id, mark_host, &no));
	CHECK(nodes_of(st, id) == 1);
	/* a read's error is returned as is */
	CHECK(LG_E_NOT_FOUND == rd(st, id, fail_not_found, NULL));

	/* a read handle carries the job's times, size and counts */
	lg_store_txn_t *tx;
	CHECK(0 == lg_store_begin(st, id, LG_STORE_READ, &tx));
	const lg_store_info_t *info = lg_store_info(tx);
	CHECK(info->created > 0 && info->modified >= info->created && info->size > 0 && info->nodes == 1 && info->edges == 0);
	CHECK(0 == lg_store_commit(tx));

	CHECK(0 == lg_store_delete(st, id));
	CHECK(0 == lg_store_delete(st, same));
	CHECK(LG_E_NOT_FOUND == lg_store_delete(st, id));
}

static void test_handles(const lg_store_t *st){
	jid_t id;
	init_t i = { .hosts = 1 };
	make(st, &i, id);
	lg_store_txn_t *tx;

	/* a handle on a job that is not there */
	tx = (lg_store_txn_t *)&tx;
	CHECK(LG_E_NOT_FOUND == lg_store_begin(st, "00000000-0000-4000-8000-000000000000", LG_STORE_READ, &tx) && !tx);
	CHECK(is_err(LG_E_NOT_FOUND, "no such job"));
	tx = (lg_store_txn_t *)&tx;
	CHECK(LG_E_NOT_FOUND == lg_store_begin(st, "00000000-0000-4000-8000-000000000000", LG_STORE_WRITE, &tx) && !tx);

	/* abort without commit changes nothing, and returns what it is given */
	CHECK(0 == lg_store_begin(st, id, LG_STORE_WRITE, &tx));
	CHECK(0 == add_host(lg_store_graph(tx), "gone.example"));
	CHECK(0 == lg_store_abort(tx, 0));
	CHECK(nodes_of(st, id) == 1);
	CHECK(0 == lg_store_begin(st, id, LG_STORE_WRITE, &tx));
	CHECK(0 == add_host(lg_store_graph(tx), "gone.example"));
	CHECK(LG_E_IO == lg_store_abort(tx, LG_E_IO));
	CHECK(nodes_of(st, id) == 1);

	/* the job is free again once the handle ended, and a write handle has no info */
	CHECK(0 == lg_store_begin(st, id, LG_STORE_WRITE, &tx));
	const lg_store_info_t *info = lg_store_info(tx);
	CHECK(!info->created && !info->size && !info->nodes);
	CHECK(0 == lg_store_commit(tx));

	/* a full map on a write handle: the handle stays with a fresh, usable txn */
	CHECK(0 == lg_store_begin(st, id, LG_STORE_WRITE, &tx));
	CHECK(0 == add_host(lg_store_graph(tx), "dropped.example"));
	CHECK(LG_E_AGAIN == lg_store_abort(tx, LG_E_AGAIN));
	CHECK(0 == lg_store_tally(tx)->n);
	CHECK(0 == add_host(lg_store_graph(tx), "kept.example"));
	CHECK(0 == lg_store_commit(tx));
	CHECK(nodes_of(st, id) == 2);

	/* ... but only so many times */
	CHECK(0 == lg_store_begin(st, id, LG_STORE_WRITE, &tx));
	int again = 0;
	lg_err_t r;
	while(LG_E_AGAIN == (r = lg_store_abort(tx, LG_E_AGAIN)))
		CHECK(++again < 16);
	CHECK(r == LG_E_FULL && again >= 1);
	CHECK(nodes_of(st, id) == 2);

	/* a read handle has nothing to grow */
	CHECK(0 == lg_store_begin(st, id, LG_STORE_READ, &tx));
	CHECK(LG_E_AGAIN == lg_store_abort(tx, LG_E_AGAIN));

	CHECK(0 == lg_store_delete(st, id));
}

static const char SCHEMA[] =
	"{\"nodes\":[{\"name\":\"name\",\"type\":\"string\"},{\"name\":\"ver\",\"type\":\"number\",\"nullable\":true}],"
	"\"edges\":[{\"name\":\"kind\",\"type\":\"string\"}]}";

static lg_err_t count_keys(lg_graph_txn_t txn, void *ud){
	size_t *v = ud;
	v[0] = lg_graph_key_count(txn, 0);
	v[1] = lg_graph_key_count(txn, 1);
	return 0;
}

static void test_keys(const lg_store_t *st){
	uint8_t *d;
	size_t dn;
	lg_jbuf_t c = { 0 };
	char why[200];
	CHECK(0 == lg_value_encode(NULL, SCHEMA, strlen(SCHEMA), &d, &dn));
	CHECK(0 == lg_keys_parse(d, dn - 1, &c, why, sizeof why));
	lg_mem_free(d);
	jid_t id;
	CHECK(0 == lg_store_create(st, NULL, c.p, c.n, 0, id));
	free(c.p);
	size_t v[2] = { 0 };
	CHECK(0 == rd(st, id, count_keys, v) && v[0] == 2 && v[1] == 1);
	CHECK(0 == lg_store_delete(st, id));
}

static lg_err_t flows_of(lg_graph_txn_t txn, void *ud){
	size_t *n = ud;
	lg_flow_iter_t *it;
	lg_err_t r = lg_flow_open(txn, "A", INT64_MAX, &it);
	for(const lg_flow_info_t *f; !r && (f = lg_flow_next(it)); (*n)++)
		CHECK(!strcmp(f->adapter, "A") && f->limit == 1 && f->current);
	lg_flow_close(it);
	return r;
}

static lg_err_t flow_up(lg_graph_txn_t txn, void *ud){
	(void)ud;
	lg_flow_cfg_t f = { .set = LG_FLOW_SET_LIMIT, .limit = 3 };
	return lg_flow_set(txn, "A", &f);
}

static void test_settings_and_flows(const lg_store_t *st){
	jid_t id;
	init_t i = { .adapter = "A", .priority = 7 };
	make(st, &i, id);
	int v[2] = { 1, 0 };
	CHECK(0 == rd(st, id, enabled_prio, v) && v[0] == 0 && v[1] == 7); /* staged until enabled */
	size_t n = 0;
	CHECK(0 == rd(st, id, flows_of, &n) && n == 1);
	CHECK(0 == wr(st, id, flow_up, NULL)); /* a later config inherits the query */
	CHECK(0 == lg_store_delete(st, id));
}

static void test_claim_and_finish(const lg_store_t *st){
	jid_t id;
	init_t i = { .adapter = "A", .enable = 1, .priority = 9, .hosts = 3 };
	make(st, &i, id);

	CHECK(work_rows(st) == 1);

	/* nothing for another adapter or another query, and no error */
	lg_store_claimed_t got;
	lg_store_claim_t other = { .adapter = "B" };
	CHECK(0 == lg_store_claim(st, &other, &got) && !got.task[0]);
	const char *wrong[] = { "n(type='nope')", NULL };
	lg_store_claim_t q = { .adapter = "A", .queries = wrong };
	CHECK(0 == lg_store_claim(st, &q, &got) && !got.task[0]);
	/* a claim names its adapter */
	CHECK(LG_E_BAD_ARG == lg_store_claim(st, &(lg_store_claim_t){ 0 }, &got));
	/* with the records rendered */
	lg_jbuf_t recs = { 0 };
	/* the job's own query is among several given: the claim finds it */
	const char *both[] = { "n(type='nope')", "n(type='host')", NULL };
	lg_store_claim_t c = { .adapter = "A", .queries = both, .timeout_us = 5000000, .recs = &recs };
	CHECK(0 == lg_store_claim(st, &c, &got));
	CHECK(!strcmp(got.job, id) && strlen(got.task) == LG_TASK_ID_LEN && got.priority == 9 && recs.n > 0);
	free(recs.p);

	/* the task, read natively */
	load_t l = { .task = got.task };
	CHECK(0 == rd(st, id, load_task, &l));
	CHECK(l.info.state == LG_TASK_ACTIVE && !strcmp(l.info.adapter, "A") && l.info.nrecords == 1 && l.info.timeout_ms == 5000);
	const uint64_t *ids;
	size_t nids;
	CHECK(0 == lg_task_record(&l.info, 0, &ids, &nids, NULL) && nids >= 1);
	CHECK(LG_E_BAD_ARG == lg_task_record(&l.info, 1, &ids, &nids, NULL));

	/* finishing: a failing result write rolls the state change back; a refused state and an unknown task stop first */
	mark_t fail = { "h0.example", 0, LG_E_IO };
	CHECK(LG_E_IO == finish_with(st, id, got.task, LG_TASK_DONE, "ok", mark_host, &fail));
	load_t after = { .task = got.task };
	CHECK(0 == rd(st, id, load_task, &after) && after.info.state == LG_TASK_ACTIVE && !after.info.details);
	lg_task_info_free(&after.info);

	mark_t ok = { "h0.example", 0, 0 };
	CHECK(0 == finish_with(st, id, got.task, LG_TASK_DONE, "all good", mark_host, &ok) && ok.runs == 1);
	after = (load_t){ .task = got.task };
	CHECK(0 == rd(st, id, load_task, &after) && after.info.state == LG_TASK_DONE);
	CHECK(after.info.details && after.info.details_len == 10 && !memcmp(after.info.details, "\xfb" "all good" "\xff", 10)); // a jsb string
	lg_task_info_free(&after.info);
	lg_task_info_free(&l.info);

	mark_t again = { "h0.example", 0, 0 };
	CHECK(LG_E_BAD_ARG == finish_with(st, id, got.task, LG_TASK_DONE, NULL, mark_host, &again) && again.runs == 0);
	CHECK(is_err(LG_E_BAD_ARG, "not in a state"));
	CHECK(LG_E_NOT_FOUND == finish_with(st, id, "00000000-0000-4000-8000-000000000000", LG_TASK_DONE, NULL, NULL, NULL));
	CHECK(is_err(LG_E_NOT_FOUND, "no such task"));
	CHECK(LG_E_NOT_FOUND == finish_with(st, "00000000-0000-4000-8000-000000000000", got.task, LG_TASK_DONE, NULL, NULL, NULL));
	CHECK(is_err(LG_E_NOT_FOUND, "no such job"));

	/* the result landed with the state change */
	look_t seen = { 0 };
	CHECK(0 == rd(st, id, look_host, &seen) && seen.seen);

	/* a task can be handed back and claimed again; a claim limited to a job list and without records */
	jid_t jl;
	memcpy(jl, id, sizeof jl);
	const char *only[] = { jl, NULL };
	lg_store_claim_t byjob = { .adapter = "A", .jobs = only };
	lg_store_claimed_t g2;
	CHECK(0 == lg_store_claim(st, &byjob, &g2) && !strcmp(g2.job, id) && g2.task[0]);
	CHECK(0 == finish_with(st, id, g2.task, LG_TASK_RETRY, NULL, NULL, NULL));
	const char *skip[] = { g2.task, NULL };
	lg_store_claim_t ig = { .adapter = "A", .ignore = skip };
	lg_store_claimed_t g3;
	CHECK(0 == lg_store_claim(st, &ig, &g3) && g3.task[0] && strcmp(g3.task, g2.task));
	/* drain */
	int guard = 0;
	while(0 == lg_store_claim(st, &(lg_store_claim_t){ .adapter = "A" }, &g3) && g3.task[0])
		CHECK(++guard < 10);
	CHECK(0 == lg_store_delete(st, id));
}

typedef struct { const char *task; unsigned runs; } fin_t;

static lg_err_t big_write(lg_graph_txn_t txn){
	uint8_t t[16], v[64];
	lg_keyval_t k[2] = { kstr(t, "host"), kstr(v, "h0.example") };
	lg_node_t *n = lg_graph_node_resolve(txn, k, 2);
	char *blob = malloc(2 * MB);
	CHECK(blob);
	memset(blob, 'x', 2 * MB);
	lg_prop_t *p = n ? lg_graph_node_set(txn, n, "blob", 4, blob, 2 * MB) : NULL;
	free(blob);
	lg_mem_free(p);
	lg_mem_free(n);
	return lg_graph_txn_error(txn);
}

static void test_growth_and_tally(const lg_store_t *st){
	jid_t id;
	init_t i = { .adapter = "A", .enable = 1, .hosts = 1 };
	make(st, &i, id);
	lg_store_claimed_t got;
	CHECK(0 == lg_store_claim(st, &(lg_store_claim_t){ .adapter = "A" }, &got) && got.task[0]);
	/* a 2 MB property does not fit the 1 MB pad: the store grows the map and answers AGAIN, and each attempt starts with
	 * an empty tally, so the completion is counted once */
	fin_t f = { got.task, 0 };
	lg_store_txn_t *tx;
	lg_err_t r = lg_store_begin(st, id, LG_STORE_WRITE, &tx);
	while(!r){
		f.runs++;
		CHECK(0 == lg_store_tally(tx)->n);
		r = lg_store_finish(tx, f.task, LG_TASK_DONE, NULL);
		if(!r){
			const lg_tally_t *t = lg_store_tally(tx);
			CHECK(t->n == 1 && !strcmp(t->v[0].adapter, "A") && t->v[0].n == 1);
			r = big_write(lg_store_graph(tx));
		}
		r = end(tx, r);
		if(r != LG_E_AGAIN)
			break;
		r = 0;
	}
	CHECK(r == 0 && f.runs > 1);
	load_t after = { .task = got.task };
	CHECK(0 == rd(st, id, load_task, &after) && after.info.state == LG_TASK_DONE);
	lg_task_info_free(&after.info);
	CHECK(0 == lg_store_delete(st, id));
}

typedef struct { unsigned dirty, forget; } sync_t;

static void sync_hook(void *ud, lg_sync_event ev, const char *id){
	sync_t *s = ud;
	if(strcmp(id, "00000000-0000-0000-0000-000000000000"))
		ev == LG_SYNC_DIRTY ? s->dirty++ : s->forget++;
}

static void test_sync_notices(const lg_store_t *st){
	sync_t s = { 0 };
	lg_set_sync_hook(lg, sync_hook, &s);
	jid_t id;
	init_t i = { 0 };
	make(st, &i, id);
	CHECK(s.dirty >= 1);
	unsigned d = s.dirty;
	CHECK(0 == wr(st, id, post_host, "h0.example"));
	CHECK(s.dirty > d);
	/* an abandoned write is not a change */
	d = s.dirty;
	lg_store_txn_t *tx;
	CHECK(0 == lg_store_begin(st, id, LG_STORE_WRITE, &tx));
	CHECK(0 == add_host(lg_store_graph(tx), "h1.example"));
	CHECK(0 == lg_store_abort(tx, 0));
	CHECK(s.dirty == d);
	CHECK(0 == lg_store_delete(st, id));
	CHECK(s.forget == 1);
	lg_set_sync_hook(lg, NULL, NULL);
}

/* the job vanishes between the commit and the flush that follows it: the claim is in the graph, so it is reported as made */
static void vanish_hook(void *ud, lg_sync_event ev, const char *id){
	if(ev == LG_SYNC_DIRTY && !strcmp(id, ud))
		lg_job_delete(lg, id);
}

static void test_claim_flush_failure(const lg_store_t *base){
	lg_store_t st = *base;
	st.sync = 1;
	jid_t id;
	init_t i = { .adapter = "V", .enable = 1, .hosts = 1 };
	make(&st, &i, id);
	const char *only[] = { id, NULL };
	lg_store_claim_t c = { .adapter = "V", .jobs = only };
	lg_store_claimed_t got;
	lg_set_sync_hook(lg, vanish_hook, id);
	CHECK(0 == lg_store_claim(&st, &c, &got) && !strcmp(got.job, id) && got.task[0]);
	lg_set_sync_hook(lg, NULL, NULL);
	CHECK(LG_E_NOT_FOUND == lg_job_sync(lg, id));
	lg_store_delete(&st, id);
}

static void test_import(const lg_store_t *st){
	jid_t src, dst;
	init_t i = { .hosts = 3 };
	make(st, &i, src);
	CHECK(0 == lg_store_create(st, NULL, NULL, 0, 0, dst));

	const char *qs[] = { "n(type='host')", NULL };
	lg_export_opts_t x = { .queries = qs };
	lg_export_t *e;
	CHECK(0 == lg_export_open(lg, src, st->opts, NULL, &x, &e));
	lg_jbuf_t doc = { 0 };
	int more = 1;
	lg_err_t r = LG_OK;
	lg_jbuf_byte(&doc, 0xf6); // an import takes one array: the records without their terminators
	while(!r && more)
		r = lg_export_next(e, &doc, &more);
	CHECK(r == LG_OK && doc.n > 1);
	lg_export_free(e);
	{
		size_t w = 1;
		for(size_t i = 1; i < doc.n; i++)
			if(doc.p[i] != 0xff)
				doc.p[w++] = doc.p[i];
		doc.n = w;
		lg_jbuf_byte(&doc, 0xfe);
		lg_jbuf_byte(&doc, 0xff);
	}

	uint64_t nodes = 0, edges = 9;
	CHECK(0 == lg_store_import(st, dst, doc.p, doc.n, &nodes, &edges));
	CHECK(nodes == 3 && edges == 0 && nodes_of(st, dst) == 3);
	/* the same key tuple is the same entity */
	CHECK(0 == lg_store_import(st, dst, doc.p, doc.n, NULL, NULL) && nodes_of(st, dst) == 3);
	/* a document that does not check leaves the job as it was */
	CHECK(0 != lg_store_import(st, dst, doc.p, doc.n / 2, &nodes, &edges) && nodes == 0 && nodes_of(st, dst) == 3);

	/* import is a write: the creds' access check applies */
	const void *roles[1] = { "r" };
	size_t rl[1] = { 1 };
	lg_creds_t mallory = { "mallory", 7, roles, rl, 1 };
	lg_store_t sm = *st;
	sm.creds = &mallory;
	i = (init_t){ .roles = "{\"alice\":[\"r\"]}" };
	CHECK(0 == wr(st, dst, init_job, &i));
	CHECK(LG_E_NOT_FOUND == lg_store_import(&sm, dst, doc.p, doc.n, NULL, NULL) && is_err(LG_E_NOT_FOUND, "no such job"));
	free(doc.p);
	CHECK(0 == lg_store_delete(st, src));
	CHECK(0 == lg_store_delete(st, dst));
}

static void test_access(const lg_store_t *base){
	const void *roles[1] = { "r" };
	size_t rl[1] = { 1 };
	lg_creds_t alice = { "alice", 5, roles, rl, 1 }, mallory = { "mallory", 7, roles, rl, 1 };
	lg_store_t sa = *base, sm = *base;
	sa.creds = &alice;
	sm.creds = &mallory;
	jid_t id;
	init_t i = { .adapter = "A", .enable = 1, .hosts = 1, .roles = "{\"alice\":[\"r\"]}" };
	make(base, &i, id);

	CHECK(0 == rd(&sa, id, NULL, NULL));
	CHECK(LG_E_NOT_FOUND == rd(&sm, id, NULL, NULL) && is_err(LG_E_NOT_FOUND, "no such job"));
	CHECK(LG_E_NOT_FOUND == wr(&sm, id, post_host, "x") && is_err(LG_E_NOT_FOUND, "no such job"));
	CHECK(LG_E_NOT_FOUND == lg_store_delete(&sm, id) && is_err(LG_E_NOT_FOUND, "no such job"));
	CHECK(LG_E_NOT_FOUND == lg_store_clone(&sm, id, &(lg_clone_opts_t){ .mode = LG_CLONE_INITIAL }, NULL, NULL));
	CHECK(nodes_of(base, id) == 1);

	ids_t v;
	CHECK(0 == list_ids(&sm, NULL, &v));
	CHECK(has_id(&sa, NULL, id) && has_id(base, NULL, id) && !has_id(&sm, NULL, id));
	lg_store_filter_t en = { .enabled = LG_ENABLED_ONLY };
	CHECK(has_id(&sa, &en, id) && !has_id(&sm, &en, id));

	lg_store_claimed_t got;
	CHECK(work_rows(&sm) == 1 && work_rows(&sa) == 1); /* the backlog and claims are not scoped: adapters see every job */
	CHECK(0 == lg_store_claim(&sm, &(lg_store_claim_t){ .adapter = "A" }, &got) && got.task[0]);
	CHECK(LG_E_NOT_FOUND == finish_with(&sm, id, got.task, LG_TASK_DONE, NULL, NULL, NULL) && is_err(LG_E_NOT_FOUND, "no such job"));
	CHECK(0 == finish_with(&sa, id, got.task, LG_TASK_DONE, NULL, NULL, NULL));
	CHECK(0 == lg_store_delete(&sa, id));
}

/* a delete_where run to its end: the IDs it deleted (or would), and whether matches beyond the limit remain */
static size_t sweep(const lg_store_t *st, const lg_store_filter_t *f, size_t limit, int dry_run, ids_t *out, int *more){
	lg_store_iter_t *it;
	CHECK(0 == lg_store_delete_where(st, f, limit, dry_run, &it));
	drain(it, out);
	*more = lg_store_delete_more(it);
	lg_store_iter_close(it);
	return out->n;
}

static void test_list_and_bulk_delete(const lg_store_t *st){
	jid_t on, off, clone, extra;
	init_t a = { .enable = 1 }, b = { 0 };
	make(st, &a, on);
	make(st, &b, off);
	lg_store_filter_t only = { .enabled = LG_ENABLED_ONLY }, dis = { .enabled = LG_ENABLED_DISABLED };
	CHECK(has_id(st, NULL, on) && has_id(st, NULL, off));
	CHECK(has_id(st, &only, on) && !has_id(st, &only, off));
	CHECK(has_id(st, &dis, off) && !has_id(st, &dis, on));

	int64_t now = lg_now(lg), future = now + 3600 * 1000000LL;
	lg_store_filter_t f = { .when_mask = LG_WHEN_CREATED_AFTER, .when = { future } };
	CHECK(!has_id(st, &f, on));
	f = (lg_store_filter_t){ .when_mask = LG_WHEN_CREATED_BEFORE, .when = { 0, future } };
	CHECK(has_id(st, &f, on) && has_id(st, &f, off));
	f = (lg_store_filter_t){ .when_mask = LG_WHEN_MODIFIED_BEFORE, .when = { 0, 0, 0, 1 } };
	CHECK(!has_id(st, &f, on));

	/* a listing comes in ID order, and closing one early is fine */
	ids_t v;
	CHECK(list_ids(st, NULL, &v) == 2 && strcmp(v.v[0], v.v[1]) < 0);
	lg_store_iter_t *it;
	CHECK(0 == lg_store_list(st, NULL, &it) && lg_store_next_id(it));
	lg_store_iter_close(it);
	lg_store_iter_close(NULL);

	CHECK(0 == lg_store_clone(st, on, &(lg_clone_opts_t){ .mode = LG_CLONE_INITIAL }, NULL, clone));
	CHECK(strcmp(clone, on) && has_id(st, NULL, clone));
	CHECK(0 == lg_store_clone(st, on, &(lg_clone_opts_t){ .mode = LG_CLONE_INITIAL }, "cccccccc-cccc-4ccc-8ccc-cccccccccccc", extra));
	CHECK(!strcmp(extra, "cccccccc-cccc-4ccc-8ccc-cccccccccccc"));
	CHECK(LG_E_EXISTS == lg_store_clone(st, on, &(lg_clone_opts_t){ .mode = LG_CLONE_INITIAL }, extra, NULL));
	CHECK(LG_E_NOT_FOUND == lg_store_clone(st, "00000000-0000-4000-8000-000000000000", &(lg_clone_opts_t){ .mode = LG_CLONE_INITIAL }, NULL, NULL));

	/* bulk delete: a time bound is required; a dry run changes nothing; the limit reports what is left */
	lg_store_filter_t all = { .when_mask = LG_WHEN_CREATED_BEFORE, .when = { 0, future } };
	CHECK(LG_E_BAD_ARG == lg_store_delete_where(st, &only, 0, 0, &it));
	CHECK(LG_E_BAD_ARG == lg_store_delete_where(st, NULL, 0, 0, &it));
	int more = 0;
	CHECK(4 == sweep(st, &all, 0, 1, &v, &more) && !more);
	CHECK(has_id(st, NULL, on) && has_id(st, NULL, off));
	ids_t gone;
	CHECK(3 == sweep(st, &all, 3, 0, &gone, &more) && more);
	CHECK(!has_id(st, NULL, gone.v[0]));
	CHECK(list_ids(st, NULL, &v) == 1);
	CHECK(1 == sweep(st, &all, 3, 0, &v, &more) && !more);
	CHECK(list_ids(st, NULL, &v) == 0);

	/* the iterator deletes as it steps: one step, one job */
	for(int k = 0; k < 3; k++)
		make(st, &b, extra);
	CHECK(0 == lg_store_delete_where(st, &all, 0, 0, &it));
	const char *first = lg_store_next_id(it);
	CHECK(first);
	lg_store_iter_close(it);
	CHECK(list_ids(st, NULL, &v) == 2);
	CHECK(2 == sweep(st, &all, 0, 0, &v, &more));
	CHECK(list_ids(st, NULL, &v) == 0);
}

int main(void){
	t_tmpdir(dir);
	lg = lg_new();
	CHECK(!lg_set_dir(lg, dir));
	CHECK(lg);
	lg_store_t st = { .lg = lg, .opts = &opts };
	test_create_and_graph(&st);
	test_handles(&st);
	test_keys(&st);
	test_settings_and_flows(&st);
	test_claim_and_finish(&st);
	test_growth_and_tally(&st);
	test_sync_notices(&st);
	test_claim_flush_failure(&st);
	test_import(&st);
	test_access(&st);
	test_list_and_bulk_delete(&st);
	lg_free(lg);
	t_rmtree(dir);
	puts("ok");
	return 0;
}
