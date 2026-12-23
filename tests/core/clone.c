/* clone: the initial-input copy (dump truncated at the boundary) and the query copy, through the request API. */
#include <dirent.h>
#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#include "job.h"
#include "jsb.h"
#include "opnhelp.h"
#include "req.h"
#include "value.h"
#include "check.h"
#include "tmphelp.h"
#include "jobhelp.h"
#include "jsonhelp.h"


static lg_t *lg;
static char out[16384];

static lg_err_t call(lg_op_t op, const lg_args_t *a, const char *json){
	return t_call(lg, op, a, json, out, sizeof out);
}


static uint64_t num(const char *key){
	char pat[32];
	snprintf(pat, sizeof pat, "\"%s\":", key);
	const char *p = strstr(out, pat);
	CHECK(p);
	return strtoull(p + strlen(pat), NULL, 10);
}

static uint64_t info(const char *id, const char *key){
	lg_args_t a = { .id = id };
	CHECK(LG_OK == call(LG_OP_JOB_INFO, &a, NULL));
	return num(key);
}

// the next txn id of a job
static void settings(const char *id, const char *json){
	lg_args_t a = { .id = id };
	CHECK(LG_OK == call(LG_OP_JOB_SETTINGS_POST, &a, json));
}

static int has(lg_op_t op, const char *id, const char *needle){
	lg_args_t a = { .id = id };
	CHECK(LG_OK == call(op, &a, NULL));
	return strstr(out, needle) != NULL;
}

/* the last config read: the first flow keeps its filter, and the second, whose own is empty, does not take the first's */
/* the copy has the source's current flow with its settings, reading from the start, and not the retired one */
static int current_flow_only(void){
	return strstr(out, "\"A\":{\"query\":\"n()\",\"flows\":{\"n()\":{\"filter\":\"1(type='foo')\",\"limit\":3,") &&
	       strstr(out, "\"start\":1,") && !strstr(out, "\"e()\"");
}

int main(void){
	char dir[] = "/tmp/lg-clone-XXXXXX";
	t_tmpdir(dir);
	lg = lg_new();
	CHECK(!lg_set_dir(lg, dir));
	const void *r[1] = { "r" };
	size_t rl[1] = { 1 };
	lg_creds_t alice = { "alice", 5, r, rl, 1 }, mallory = { "mallory", 7, r, rl, 1 };
	char src[LG_JOB_ID_MAX + 1], c1[LG_JOB_ID_MAX + 1], c2[LG_JOB_ID_MAX + 1], c3[LG_JOB_ID_MAX + 1];

	/* a staged source: input, roles, meta, an adapter, a setting; never enabled */
	lg_args_t s = { 0 };
	CHECK(LG_OK == call(LG_OP_JOB_CREATE, &s,
	    "{\"config\":{\"enabled\":false,\"roles\":{\"alice\":[\"r\"]},\"priority\":7},\"meta\":{\"title\":\"t0\"},"
	    "\"adapters\":{\"A\":{\"query\":\"e()\",\"filter\":\"1(color='red')\",\"limit\":3}},"
	    "\"nodes\":[{\"type\":\"foo\",\"value\":\"a\",\"$depth\":0}]}"));
	t_id_of(out, src);
	s.id = src;
	CHECK(LG_OK == call(LG_OP_ADAPTER_POST, &(lg_args_t){ .id = src, .adapter = "A" }, "{\"query\":\"n()\",\"filter\":\"1(type='foo')\"}"));
	s.creds = &alice;
	CHECK(info(src, "boundary") == 0);

	/* an initial clone of a never-enabled job duplicates the whole log so far, and has no boundary either */
	CHECK(LG_OK == call(LG_OP_JOB_CLONE, &s, NULL));
	t_id_of(out, c1);
	CHECK(info(c1, "nodes") == 1 && info(c1, "boundary") == 0);
	CHECK(has(LG_OP_JOB_SETTINGS_GET, c1, "\"enabled\":false") && strstr(out, "alice"));
	settings(c1, "{\"enabled\":true}");
	CHECK(info(c1, "boundary") > 0);
	int nfiles;

	/* enable: this txn ends the initial input. Later input, a task and a setting do not move it. */
	settings(src, "{\"enabled\":true}");
	uint64_t boundary = info(src, "boundary");
	CHECK(boundary == 4 && boundary == t_next_txn(lg, src)); /* the txn after the enabling one (txn 3, after the create and the adapter post), a txn id */
	CHECK(LG_OK == call(LG_OP_JOB_POST, &s,
	    "{\"nodes\":[{\"type\":\"foo\",\"value\":\"b\",\"$depth\":0}],\"edges\":[{\"type\":\"foo\","
	    "\"$src\":{\"type\":\"foo\",\"value\":\"a\"},\"$tgt\":{\"type\":\"foo\",\"value\":\"b\"}}]}"));
	{
		lg_args_t c = { .adapter = "A", .timeout_us = 5000000 };
		CHECK(LG_OK == call(LG_OP_ADAPTER_CLAIM, &c, NULL));
		CHECK(strstr(out, "\"task\""));
	}
	CHECK(has(LG_OP_TASK_LIST, src, "\"active\""));
	settings(src, "{\"enabled\":false}");
	settings(src, "{\"enabled\":true,\"priority\":9}");
	CHECK(info(src, "boundary") == boundary);
	uint64_t src_nodes = info(src, "nodes");
	CHECK(src_nodes == 2);

	/* initial clone: exactly the start conditions, carried boundary, staged, no progress state */
	CHECK(LG_OK == call(LG_OP_JOB_CLONE, &s, NULL));
	t_id_of(out, c1);
	CHECK(strcmp(c1, src));
	CHECK(info(c1, "nodes") == 1 && info(c1, "edges") == 0);
	CHECK(info(c1, "boundary") == boundary && t_next_txn(lg, c1) == boundary + 1); /* the source's txns before the boundary, then the txn that stages the copy */
	CHECK(has(LG_OP_JOB_SETTINGS_GET, c1, "\"enabled\":false") && strstr(out, "\"roles\":{\"alice\":[\"r\"]}") && strstr(out, "\"priority\":9"));
	CHECK(has(LG_OP_JOB_META_GET, c1, "\"title\":\"t0\""));
	CHECK(has(LG_OP_ADAPTERS_GET, c1, "\"A\":{") && current_flow_only());
	CHECK(!has(LG_OP_TASK_LIST, c1, "\"active\""));
	CHECK(info(src, "boundary") == boundary && info(src, "nodes") == src_nodes);

	/* enabling the copy does not move its boundary */
	settings(c1, "{\"enabled\":true}");
	CHECK(info(c1, "boundary") == boundary);

	/* roles: omitted on request */
	lg_args_t nr = s;
	nr.no_roles = 1;
	CHECK(LG_OK == call(LG_OP_JOB_CLONE, &nr, NULL));
	t_id_of(out, c2);
	CHECK(!has(LG_OP_JOB_SETTINGS_GET, c2, "alice"));
	CHECK(info(c2, "nodes") == 1);

	/* replacement roles, both modes: they replace the copied ones, the old users lose access */
	{
		static const uint8_t rep[] = { JSB_OBJ, JSB_KEY, 'b', 'o', 'b', JSB_ARR, JSB_STR, 'r', JSB_ARR_END, JSB_OBJ_END };
		lg_creds_t bob = { "bob", 3, r, rl, 1 };
		lg_args_t rr = s;
		rr.roles_jsb = rep;
		rr.roles_len = sizeof rep;
		CHECK(LG_OK == call(LG_OP_JOB_CLONE, &rr, NULL));
		t_id_of(out, c2);
		CHECK(has(LG_OP_JOB_SETTINGS_GET, c2, "\"bob\":[\"r\"]") && !strstr(out, "alice"));
		CHECK(info(c2, "nodes") == 1);
		rr.clone_query = 1;
		rr.query = "n()";
		CHECK(LG_OK == call(LG_OP_JOB_CLONE, &rr, NULL));
		t_id_of(out, c2);
		CHECK(has(LG_OP_JOB_SETTINGS_GET, c2, "\"bob\":[\"r\"]") && !strstr(out, "alice"));
		lg_args_t as_bob = { .id = c2, .creds = &bob }, as_alice = as_bob;
		as_alice.creds = &alice;
		CHECK(LG_OK == call(LG_OP_JOB_INFO, &as_bob, NULL));
		CHECK(LG_E_NOT_FOUND == call(LG_OP_JOB_INFO, &as_alice, NULL));
		/* invalid roles: BAD_ARG, nothing created, in both modes */
		static const uint8_t badr[] = { JSB_OBJ, JSB_KEY, 'b', 'o', 'b', JSB_NUM, '1', JSB_OBJ_END };
		int before = t_count_files(dir);
		rr.roles_jsb = badr;
		rr.roles_len = sizeof badr;
		CHECK(LG_E_BAD_ARG == call(LG_OP_JOB_CLONE, &rr, NULL));
		rr.clone_query = 0;
		CHECK(LG_E_BAD_ARG == call(LG_OP_JOB_CLONE, &rr, NULL));
		CHECK(t_count_files(dir) == before);
	}

	/* the enabled option: the copy starts enabled */
	lg_args_t en = s;
	en.clone_enabled = 1;
	CHECK(LG_OK == call(LG_OP_JOB_CLONE, &en, NULL));
	t_id_of(out, c3);
	CHECK(has(LG_OP_JOB_SETTINGS_GET, c3, "\"enabled\":true"));
	CHECK(info(c3, "boundary") == boundary);

	/* query clone: the selection, staged; its own boundary once enabled, then fixed */
	lg_args_t q = s;
	q.clone_query = 1;
	q.query = "n()";
	CHECK(LG_OK == call(LG_OP_JOB_CLONE, &q, NULL));
	t_id_of(out, c1);
	CHECK(info(c1, "nodes") == 2 && info(c1, "boundary") == 0);
	CHECK(has(LG_OP_JOB_SETTINGS_GET, c1, "\"enabled\":false") && strstr(out, "alice"));
	CHECK(has(LG_OP_JOB_META_GET, c1, "\"title\":\"t0\""));
	CHECK(has(LG_OP_ADAPTERS_GET, c1, "\"A\":{") && current_flow_only());
	CHECK(!has(LG_OP_TASK_LIST, c1, "\"active\""));
	settings(c1, "{\"enabled\":true}");
	uint64_t qb = info(c1, "boundary");
	CHECK(qb > 0);
	settings(c1, "{\"enabled\":false}");
	settings(c1, "{\"enabled\":true}");
	CHECK(info(c1, "boundary") == qb);

	q.clone_enabled = 1;
	q.no_roles = 1;
	CHECK(LG_OK == call(LG_OP_JOB_CLONE, &q, NULL));
	t_id_of(out, c2);
	CHECK(info(c2, "boundary") > 0 && !has(LG_OP_JOB_SETTINGS_GET, c2, "alice"));

	/* stop is an inclusive txn id: txn 1 is the create (a), txn 2 the adapter post, txn 3 the enable, txn 4 the post of b and its edge */
	{
		lg_args_t at = q;
		at.clone_enabled = 0;
		at.stop = 3;
		CHECK(LG_OK == call(LG_OP_JOB_CLONE, &at, NULL));
		t_id_of(out, c2);
		CHECK(info(c2, "nodes") == 1);
		at.stop = 4;
		CHECK(LG_OK == call(LG_OP_JOB_CLONE, &at, NULL));
		t_id_of(out, c2);
		CHECK(info(c2, "nodes") == 2);
		at.stop = 0;
		CHECK(LG_OK == call(LG_OP_JOB_CLONE, &at, NULL));
		t_id_of(out, c2);
		CHECK(info(c2, "nodes") == 2);
	}

	/* an edge-only query keeps no endpoints unless asked: closed world drops the edge, `endpoints` brings both ends */
	{
		lg_args_t qe = s;
		qe.clone_query = 1;
		qe.query = "@n()->e()";
		CHECK(LG_OK == call(LG_OP_JOB_CLONE, &qe, NULL));
		t_id_of(out, c1);
		CHECK(info(c1, "nodes") == 0 && info(c1, "edges") == 0);
		qe.endpoints = 1;
		CHECK(LG_OK == call(LG_OP_JOB_CLONE, &qe, NULL));
		t_id_of(out, c2);
		CHECK(info(c2, "nodes") == 2 && info(c2, "edges") == 1);
		/* two queries are unioned: the nodes from one, the edge from the other */
		const char *both[] = { "n()", "@n()->e()", NULL };
		qe.endpoints = 0;
		qe.queries = both;
		CHECK(LG_OK == call(LG_OP_JOB_CLONE, &qe, NULL));
		t_id_of(out, c3);
		CHECK(info(c3, "nodes") == 2 && info(c3, "edges") == 1);
	}

	/* a query clone may restate the key schema: same field names, other order and nullability; anything else is refused */
	{
		static const char ok[] = "{\"nodes\":[{\"name\":\"value\",\"type\":\"string\"},{\"name\":\"type\",\"type\":\"string\",\"nullable\":true}],"
			"\"edges\":[{\"name\":\"type\",\"type\":\"string\"},{\"name\":\"value\",\"type\":\"string\",\"nullable\":true}]}";
		static const char *const refused[] = {
			"{\"nodes\":[{\"name\":\"type\",\"type\":\"string\"},{\"name\":\"value\",\"type\":\"string\"},{\"name\":\"x\",\"type\":\"string\"}],\"edges\":[{\"name\":\"type\",\"type\":\"string\"},{\"name\":\"value\",\"type\":\"string\"}]}",
			"{\"nodes\":[{\"name\":\"type\",\"type\":\"string\"}],\"edges\":[{\"name\":\"type\",\"type\":\"string\"},{\"name\":\"value\",\"type\":\"string\"}]}",
			"{\"nodes\":[{\"name\":\"type\",\"type\":\"string\"},{\"name\":\"name\",\"type\":\"string\"}],\"edges\":[{\"name\":\"type\",\"type\":\"string\"},{\"name\":\"value\",\"type\":\"string\"}]}",
			"{\"nodes\":[{\"name\":\"type\",\"type\":\"number\"},{\"name\":\"value\",\"type\":\"string\"}],\"edges\":[{\"name\":\"type\",\"type\":\"string\"},{\"name\":\"value\",\"type\":\"string\"}]}",
		};
		uint8_t *kb;
		size_t kn;
		lg_args_t ko = s;
		ko.clone_query = 1;
		ko.query = "n()";
		CHECK(0 == lg_value_encode(NULL, ok, strlen(ok), &kb, &kn));
		ko.keys_jsb = kb;
		ko.keys_len = kn;
		CHECK(LG_OK == call(LG_OP_JOB_CLONE, &ko, NULL));
		t_id_of(out, c1);
		lg_mem_free(kb);
		CHECK(info(c1, "nodes") == 2);
		lg_args_t ex = { .id = c1 };
		CHECK(LG_OK == call(LG_OP_JOB_INFO, &ex, NULL));
		CHECK(strstr(out, "\"name\":\"value\"") && strstr(out, "\"name\":\"value\"") < strstr(out, "\"name\":\"type\""));
		nfiles = t_count_files(dir);
		for(size_t i = 0; i < sizeof refused / sizeof *refused; i++){
			CHECK(0 == lg_value_encode(NULL, refused[i], strlen(refused[i]), &kb, &kn));
			ko.keys_jsb = kb;
			ko.keys_len = kn;
			lg_err_t st = call(LG_OP_JOB_CLONE, &ko, NULL);
			lg_mem_free(kb);
			CHECK(st == LG_E_BAD_ARG);
		}
		CHECK(0 == lg_value_encode(NULL, ok, strlen(ok), &kb, &kn));
		ko.keys_jsb = kb;
		ko.keys_len = kn;
		ko.clone_query = 0;
		ko.query = NULL;
		CHECK(LG_E_BAD_ARG == call(LG_OP_JOB_CLONE, &ko, NULL));
		lg_mem_free(kb);
		CHECK(t_count_files(dir) == nfiles);
	}

	/* failures leave nothing behind: bad query, no query, taken ID, denied and missing sources */
	nfiles = t_count_files(dir);
	lg_args_t bad = s;
	bad.clone_query = 1;
	bad.query = "n(";
	CHECK(LG_E_PARSE == call(LG_OP_JOB_CLONE, &bad, NULL));
	bad.query = NULL;
	CHECK(LG_E_BAD_ARG == call(LG_OP_JOB_CLONE, &bad, NULL));
	{ /* any empty query in a list is refused, not only the first (the export checks the same way) */
		const char *emptyq[] = { "n()", "", NULL }, *badq[] = { "n()", "n(", NULL }, *noq[] = { NULL };
		bad.queries = emptyq;
		CHECK(LG_E_BAD_ARG == call(LG_OP_JOB_CLONE, &bad, NULL));
		bad.queries = badq;
		CHECK(LG_E_PARSE == call(LG_OP_JOB_CLONE, &bad, NULL));
		bad.queries = noq;
		CHECK(LG_E_BAD_ARG == call(LG_OP_JOB_CLONE, &bad, NULL));
		bad.queries = NULL;
	}
	lg_args_t taken = s;
	taken.new_id = c2;
	CHECK(LG_E_EXISTS == call(LG_OP_JOB_CLONE, &taken, NULL));
	taken.clone_query = 1;
	taken.query = "n()";
	CHECK(LG_E_EXISTS == call(LG_OP_JOB_CLONE, &taken, NULL));
	lg_args_t den = s;
	den.creds = &mallory;
	CHECK(LG_E_NOT_FOUND == call(LG_OP_JOB_CLONE, &den, NULL));
	den.clone_query = 1;
	den.query = "n()";
	CHECK(LG_E_NOT_FOUND == call(LG_OP_JOB_CLONE, &den, NULL));
	lg_args_t gone = { .id = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa" };
	CHECK(LG_E_NOT_FOUND == call(LG_OP_JOB_CLONE, &gone, NULL));
	CHECK(t_count_files(dir) == nfiles);
	CHECK(info(src, "boundary") == boundary);

	/* an initial input bigger than one dump chunk (64 KiB) still copies whole: the drain buffer only grows, so the chunk
	 * limit has to count what one step adds, not the buffer's total. It takes a second op after the first has pushed the buffer
	 * past the limit: the one-node form finished its txn before a step started with a full buffer. A hang here is the failure,
	 * hence the alarm. */
	{
		const size_t big = 200000;
		const size_t cap = 2 * big + 256;
		char *json = malloc(cap), *p = json;
		CHECK(json);
		p += snprintf(p, cap - (size_t)(p - json), "{\"nodes\":[");
		for(int i = 0; i < 2; i++){
			p += snprintf(p, cap - (size_t)(p - json), "%s{\"type\":\"foo\",\"value\":\"big%d\",\"blob\":\"", i ? "," : "", i);
			memset(p, 'x', big);
			p += big;
			p += snprintf(p, cap - (size_t)(p - json), "\"}");
		}
		p += snprintf(p, cap - (size_t)(p - json), "]}");
		char bigsrc[LG_JOB_ID_MAX + 1], bigcopy[LG_JOB_ID_MAX + 1];
		lg_args_t bs = { 0 };
		CHECK(LG_OK == call(LG_OP_JOB_CREATE, &bs, json));
		free(json);
		t_id_of(out, bigsrc);
		bs.id = bigsrc;
		alarm(60);
		CHECK(LG_OK == call(LG_OP_JOB_CLONE, &bs, NULL));
		alarm(0);
		t_id_of(out, bigcopy);
		CHECK(strcmp(bigcopy, bigsrc));
		CHECK(info(bigcopy, "nodes") == 2);
	}

	t_rmtree(dir);
	lg_free(lg);
	puts("ok");
	return 0;
}
