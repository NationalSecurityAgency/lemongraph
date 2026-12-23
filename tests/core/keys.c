/* Key schemas: the API form and the compact stored form, validation, creation, clone, dump and restore. */
#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#include "dump.h"
#include "jsb.h"
#include "keys.h"
#include "lg.h"
#include "lg_error.h"
#include "req.h"
#include "value.h"

#include "opnhelp.h"
#include "check.h"
#include "tmphelp.h"
#include "jsonhelp.h"

static lg_t *lg;
static char dir[] = "/tmp/lg-keys-XXXXXX";


/* API-form JSON to compact form; returns lg_keys_parse's result */
static lg_err_t parse_json(const char *json, lg_jbuf_t *out, char *why, size_t whycap){
	buf_t d = t_jdoc(json);
	lg_err_t r = lg_keys_parse(d.p, d.n - 1, out, why, whycap); /* without the document end */
	lg_mem_free(d.p);
	return r;
}

static char *compact_json(const void *c, size_t n){
	lg_jbuf_t v = { 0 };
	CHECK(0 == lg_keys_to_value(c, n, &v));
	lg_jbuf_byte(&v, JSB_DOC_END);
	char *j;
	size_t jn;
	CHECK(0 == lg_value_decode(NULL, v.p, v.n, &j, &jn));
	free(v.p);
	return j;
}

static void fields_are(const void *c, size_t n, int edges, const char *spec){
	/* spec: "name:type:N ..." with N = nullable 0/1 */
	char buf[512];
	size_t off = 0;
	lg_keyit_t it;
	lg_keyfield_t f;
	lg_keys_iter(&it, c, n, edges);
	while(lg_keys_next(&it, &f))
		off += (size_t)snprintf(buf + off, sizeof buf - off, "%s%.*s:%c:%d", off ? " " : "", (int)f.nlen, (const char *)f.name, f.code, f.nullable);
	buf[off] = 0;
	if(strcmp(buf, spec)){
		fprintf(stderr, "fields: got \"%s\" want \"%s\"\n", buf, spec);
		exit(1);
	}
}

static void test_parse(void){
	char why[200];
	lg_jbuf_t c = { 0 };

	/* {} and missing lists are the default */
	CHECK(0 == parse_json("{}", &c, why, sizeof why));
	CHECK(lg_keys_is_default(c.p, c.n) && 0 == lg_keys_valid(c.p, c.n));
	fields_are(c.p, c.n, 0, "type:s:0 value:s:0");
	fields_are(c.p, c.n, 1, "type:s:0 value:s:1");
	c.n = 0;

	/* defaults of nullable differ: nodes false, edges true */
	CHECK(0 == parse_json("{\"nodes\":[{\"name\":\"name\",\"type\":\"string\"},{\"name\":\"rrtype\",\"type\":\"string\"}],"
	                      "\"edges\":[{\"name\":\"n\",\"type\":\"number\"},{\"name\":\"ok\",\"type\":\"boolean\",\"nullable\":false}]}", &c, why, sizeof why));
	CHECK(!lg_keys_is_default(c.p, c.n) && 0 == lg_keys_valid(c.p, c.n));
	fields_are(c.p, c.n, 0, "name:s:0 rrtype:s:0");
	fields_are(c.p, c.n, 1, "n:n:1 ok:b:0");
	CHECK(c.p[0] == JSB_ARR && c.p[1] == JSB_ARR && c.p[2] == JSB_STR && c.p[3] == 's');
	{
		char *j = compact_json(c.p, c.n);
		CHECK(strstr(j, "\"nodes\":[{\"name\":\"name\",\"type\":\"string\",\"nullable\":false}"));
		CHECK(strstr(j, "\"edges\":[{\"name\":\"n\",\"type\":\"number\",\"nullable\":true}"));
		lg_jbuf_t again = { 0 };
		CHECK(0 == parse_json(j, &again, why, sizeof why));
		CHECK(again.n == c.n && !memcmp(again.p, c.p, c.n)); /* the API form round trips to the same bytes */
		free(again.p);
		lg_mem_free(j);
	}
	c.n = 0;

	/* only one list given: the other is the default; the maximum of 8 fields */
	CHECK(0 == parse_json("{\"edges\":[{\"name\":\"a\",\"type\":\"number\"},{\"name\":\"b\",\"type\":\"number\"},{\"name\":\"c\",\"type\":\"number\"},{\"name\":\"d\",\"type\":\"number\"},"
	                      "{\"name\":\"e\",\"type\":\"number\"},{\"name\":\"f\",\"type\":\"number\"},{\"name\":\"g\",\"type\":\"number\"},{\"name\":\"h\",\"type\":\"number\"}]}", &c, why, sizeof why));
	fields_are(c.p, c.n, 0, "type:s:0 value:s:0");
	fields_are(c.p, c.n, 1, "a:n:1 b:n:1 c:n:1 d:n:1 e:n:1 f:n:1 g:n:1 h:n:1");
	free(c.p);

	c = (lg_jbuf_t){ 0 };
	/* lg-generated names start with '$', so no letters-only name can collide: ID, depth, cost, meta are ordinary field names */
	CHECK(0 == parse_json("{\"nodes\":[{\"name\":\"ID\",\"type\":\"string\"},{\"name\":\"depth\",\"type\":\"number\"}],"
	                      "\"edges\":[{\"name\":\"srcID\",\"type\":\"string\"},{\"name\":\"cost\",\"type\":\"number\"}]}", &c, why, sizeof why));
	fields_are(c.p, c.n, 0, "ID:s:0 depth:n:0");
	fields_are(c.p, c.n, 1, "srcID:s:1 cost:n:1");
	free(c.p);
	c.n = 0;

	static const struct { const char *json; const char *why; } bad[] = {
		{ "[]", "must be an object" },
		{ "1", "must be an object" },
		{ "{\"node\":[]}", "unknown member" },
		{ "{\"nodes\":{}}", "nodes: must be an array" },
		{ "{\"nodes\":[]}", "nodes: must list at least one" },
		{ "{\"edges\":[]}", "edges: must list at least one" },
		{ "{\"nodes\":[1]}", "nodes[0]: must be an object" },
		{ "{\"nodes\":[{\"type\":\"string\"}]}", "nodes[0]: needs both name and type" },
		{ "{\"nodes\":[{\"name\":\"a\"}]}", "nodes[0]: needs both name and type" },
		{ "{\"nodes\":[{\"name\":\"a\",\"type\":\"int\"}]}", "nodes[0]: type must be" },
		{ "{\"nodes\":[{\"name\":\"a\",\"type\":1}]}", "nodes[0]: type must be" },
		{ "{\"nodes\":[{\"name\":\"a\",\"type\":\"String\"}]}", "nodes[0]: type must be" },
		{ "{\"nodes\":[{\"name\":\"a\",\"type\":\"string\",\"nullable\":1}]}", "nodes[0]: nullable must be a boolean" },
		{ "{\"nodes\":[{\"name\":\"a\",\"type\":\"string\",\"default\":\"x\"}]}", "nodes[0]: unknown member" },
		{ "{\"nodes\":[{\"name\":7,\"type\":\"string\"}]}", "nodes[0]: name must be a string" },
		{ "{\"nodes\":[{\"name\":\"a\",\"type\":\"string\"},{\"name\":\"a\",\"type\":\"number\"}]}", "nodes[1]: duplicate field name" },
		{ "{\"edges\":[{\"name\":\"a\",\"type\":\"string\"},{\"name\":\"b\",\"type\":\"string\"},{\"name\":\"a\",\"type\":\"string\"}]}", "edges[2]: duplicate field name" },
		{ "{\"nodes\":[{\"name\":\"\",\"type\":\"string\"}]}", "nodes[0]: name must be" },
		{ "{\"nodes\":[{\"name\":\"1a\",\"type\":\"string\"}]}", "nodes[0]: name must be" },
		{ "{\"nodes\":[{\"name\":\"a-b\",\"type\":\"string\"}]}", "nodes[0]: name must be" },
		{ "{\"nodes\":[{\"name\":\"a b\",\"type\":\"string\"}]}", "nodes[0]: name must be" },
		{ "{\"nodes\":[{\"name\":\"$type\",\"type\":\"string\"}]}", "nodes[0]: name must be" },
		{ "{\"nodes\":[{\"name\":\"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\",\"type\":\"string\"}]}", "nodes[0]: name must be" },
		{ "{\"nodes\":[{\"name\":\"a\",\"type\":\"string\"},{\"name\":\"b\",\"type\":\"string\"},{\"name\":\"c\",\"type\":\"string\"},{\"name\":\"d\",\"type\":\"string\"},"
		  "{\"name\":\"e\",\"type\":\"string\"},{\"name\":\"f\",\"type\":\"string\"},{\"name\":\"g\",\"type\":\"string\"},{\"name\":\"h\",\"type\":\"string\"},{\"name\":\"i\",\"type\":\"string\"}]}", "nodes[8]: too many" },
	};
	for(size_t i = 0; i < sizeof bad / sizeof *bad; i++){
		lg_jbuf_t o = { 0 };
		why[0] = 0;
		int r = parse_json(bad[i].json, &o, why, sizeof why);
		if(r != LG_E_BAD_ARG || !strstr(why, bad[i].why)){
			fprintf(stderr, "bad[%zu] %s: r=%d why=\"%s\"\n", i, bad[i].json, r, why);
			exit(1);
		}
		CHECK(o.n == 0);
		free(o.p);
	}
}

static void test_compact(void){
	size_t dn;
	const uint8_t *d = lg_keys_default(&dn);
	CHECK(0 == lg_keys_valid(d, dn) && lg_keys_is_default(d, dn));
	/* every proper prefix is invalid, and so is one more byte */
	for(size_t i = 0; i < dn; i++)
		CHECK(LG_E_CORRUPT == lg_keys_valid(d, i));
	uint8_t x[64];
	memcpy(x, d, dn);
	x[dn] = 0;
	CHECK(LG_E_CORRUPT == lg_keys_valid(x, dn + 1));
	/* every single-byte corruption either stays valid (and then differs from the default) or is refused, never crashes */
	for(size_t i = 0; i < dn; i++)
		for(int b = 0; b < 256; b++){
			memcpy(x, d, dn);
			x[i] = (uint8_t)b;
			lg_err_t r = lg_keys_valid(x, dn);
			CHECK(r == LG_OK || r == LG_E_CORRUPT);
			if(!r && b != d[i])
				CHECK(!lg_keys_is_default(x, dn));
		}
	/* a code outside s n b (either case) is refused */
	{
		static const char *const codes = "xXiIdD ";
		for(const char *c = codes; *c; c++){
			memcpy(x, d, dn);
			x[3] = (uint8_t)*c;
			CHECK(LG_E_CORRUPT == lg_keys_valid(x, dn));
		}
	}
	CHECK(LG_E_CORRUPT == lg_keys_valid("", 0));

	/* equality is by field (code, nullability, name), in order, per list */
	lg_jbuf_t same = { 0 }, nullable = { 0 }, renamed = { 0 }, shorter = { 0 };
	char why[200];
	CHECK(0 == parse_json("{}", &same, why, sizeof why));
	CHECK(lg_keys_equal(same.p, same.n, d, dn));
	CHECK(0 == parse_json("{\"nodes\":[{\"name\":\"type\",\"type\":\"string\"},{\"name\":\"value\",\"type\":\"string\",\"nullable\":true}]}", &nullable, why, sizeof why));
	CHECK(!lg_keys_equal(nullable.p, nullable.n, d, dn));
	CHECK(0 == parse_json("{\"edges\":[{\"name\":\"type\",\"type\":\"string\"},{\"name\":\"val\",\"type\":\"string\"}]}", &renamed, why, sizeof why));
	CHECK(!lg_keys_equal(renamed.p, renamed.n, d, dn));
	CHECK(0 == parse_json("{\"nodes\":[{\"name\":\"type\",\"type\":\"string\"}]}", &shorter, why, sizeof why));
	CHECK(!lg_keys_equal(shorter.p, shorter.n, d, dn) && !lg_keys_equal(d, dn, shorter.p, shorter.n));
	free(same.p);
	free(nullable.p);
	free(renamed.p);
	free(shorter.p);
}

static char out[1 << 16];

static int nwarn;
static void count_warn(void *ud, lg_log_sub sub, lg_log_level lv, const char *m){
	(void)ud; (void)sub; (void)m;
	if(LG_LOG_WARN == lv)
		nwarn++;
}

static lg_err_t run(lg_op_t op, const lg_args_t *a, const char *json){
	return t_call(lg, op, a, json, out, sizeof out);
}

static const char CUSTOM[] = "{\"nodes\":[{\"name\":\"name\",\"type\":\"string\"},{\"name\":\"rrtype\",\"type\":\"string\"}],"
                             "\"edges\":[{\"name\":\"n\",\"type\":\"number\"}]}";

static void test_graph(void){
	char path[256];
	snprintf(path, sizeof path, "%s/g.db", dir);
	lg_jbuf_t c = { 0 };
	char why[200];
	CHECK(0 == parse_json(CUSTOM, &c, why, sizeof why));

	/* the schema is stamped at creation and read back from the file */
	lg_graph_opts_t o = { .keys = c.p, .keys_len = c.n };
	lg_graph_t g = t_open(NULL, path, LG_OPEN_CREATE, &o);
	CHECK(g);
	lg_graph_close(g);
	/* later opens read it from the file; opts keys are ignored once the job exists */
	lg_graph_opts_t other = { 0 };
	g = t_open(NULL, path, 0, &other);
	CHECK(g);
	lg_graph_txn_t t = t_begin(g, NULL, 0);
	const void *k;
	size_t kn, dn;
	CHECK(t && 0 == lg_graph_keys(t, &k, &kn));
	CHECK(kn == c.n && !memcmp(k, c.p, kn));
	lg_graph_txn_abort(t);
	lg_graph_close(g);

	/* a supplied schema that differs from the stored one is ignored with a warning; an equivalent one, or none, is silent */
	lg_set_log(lg, count_warn, NULL, LG_LOG_WARN);
	nwarn = 0;
	g = t_open(lg, path, 0, &o);
	CHECK(g && 0 == nwarn);
	lg_graph_close(g);
	g = t_open(lg, path, 0, &other);
	CHECK(g && 0 == nwarn);
	lg_graph_close(g);
	const uint8_t *dk = lg_keys_default(&dn);
	lg_graph_opts_t dflt = { .keys = dk, .keys_len = dn };
	g = t_open(lg, path, 0, &dflt);
	CHECK(g && 1 == nwarn);
	t = t_begin(g, NULL, 0);
	CHECK(t && 0 == lg_graph_keys(t, &k, &kn) && kn == c.n && !memcmp(k, c.p, kn)); /* the stored schema still wins */
	lg_graph_txn_abort(t);
	lg_graph_close(g);
	lg_set_log(lg, NULL, NULL, LG_LOG_WARN);

	/* the default when none is given */
	snprintf(path, sizeof path, "%s/d.db", dir);
	g = t_open(NULL, path, LG_OPEN_CREATE, NULL);
	CHECK(g);
	t = t_begin(g, NULL, 0);
	CHECK(t && 0 == lg_graph_keys(t, &k, &kn) && lg_keys_is_default(k, kn));
	lg_graph_txn_abort(t);
	lg_graph_close(g);

	/* a malformed schema refuses to create the job and leaves no file */
	snprintf(path, sizeof path, "%s/bad.db", dir);
	lg_graph_opts_t badopts = { .keys = "\xf6\xf6\xfe", .keys_len = 3 };
	CHECK(LG_E_BAD_ARG == t_open_err(NULL, path, LG_OPEN_CREATE, &badopts));
	CHECK(access(path, F_OK) && errno == ENOENT);
	free(c.p);
}

static const char DEFAULT_KEYS[] = "\"keys\":{\"nodes\":[{\"name\":\"type\",\"type\":\"string\",\"nullable\":false},{\"name\":\"value\",\"type\":\"string\",\"nullable\":false}],"
                                   "\"edges\":[{\"name\":\"type\",\"type\":\"string\",\"nullable\":false},{\"name\":\"value\",\"type\":\"string\",\"nullable\":true}]}";

static void test_requests(void){
	lg_args_t a = { 0 };
	char id[LG_JOB_ID_MAX + 1], id2[LG_JOB_ID_MAX + 1], id3[LG_JOB_ID_MAX + 1];

	/* the default: absent keys and an explicit empty object */
	CHECK(LG_OK == run(LG_OP_JOB_CREATE, &a, "{\"config\":{\"enabled\":true},\"nodes\":[{\"type\":\"t\",\"value\":\"a\"}]}"));
	t_id_of(out, id);
	lg_args_t g = { .id = id };
	CHECK(LG_OK == run(LG_OP_JOB_INFO, &g, NULL));
	CHECK(strstr(out, DEFAULT_KEYS));
	CHECK(LG_OK == run(LG_OP_JOB_GET, &g, NULL));
	CHECK(strstr(out, DEFAULT_KEYS));
	CHECK(LG_OK == run(LG_OP_JOB_CREATE, &a, "{\"keys\":{}}"));
	t_id_of(out, id3);
	lg_args_t g3 = { .id = id3 };
	CHECK(LG_OK == run(LG_OP_JOB_INFO, &g3, NULL));
	CHECK(strstr(out, DEFAULT_KEYS));

	/* a schema that does not parse is a 400 naming the problem, and creates nothing */
	CHECK(LG_OK == run(LG_OP_JOB_LIST, &a, NULL));
	char before[sizeof out];
	memcpy(before, out, sizeof out);
	CHECK(LG_E_BAD_ARG == run(LG_OP_JOB_CREATE, &a, "{\"keys\":{\"nodes\":[{\"name\":\"a\"}]}}"));
	CHECK(LG_E_BAD_ARG == run(LG_OP_JOB_CREATE, &a, "{\"keys\":7}"));
	CHECK(LG_OK == run(LG_OP_JOB_LIST, &a, NULL));
	CHECK(!memcmp(before, out, sizeof out));

	/* a valid custom schema creates a job that reports it back */
	{
		char body[600], sid[LG_JOB_ID_MAX + 1];
		snprintf(body, sizeof body, "{\"keys\":%s}", CUSTOM);
		CHECK(LG_OK == run(LG_OP_JOB_CREATE, &a, body));
		t_id_of(out, sid);
		lg_args_t gs = { .id = sid };
		CHECK(LG_OK == run(LG_OP_JOB_INFO, &gs, NULL));
		CHECK(strstr(out, "\"keys\":{") && !strstr(out, DEFAULT_KEYS));
	}

	/* the schema cannot be changed afterwards */
	CHECK(LG_E_BAD_ARG == run(LG_OP_JOB_POST, &g, "{\"keys\":{}}"));
	CHECK(LG_E_BAD_ARG == run(LG_OP_JOB_DATA, &g, "{\"keys\":{}}"));

	/* clone inherits it */
	CHECK(LG_OK == run(LG_OP_JOB_CLONE, &g, "{}"));
	t_id_of(out, id2);
	lg_args_t g2 = { .id = id2 };
	CHECK(LG_OK == run(LG_OP_JOB_INFO, &g2, NULL));
	CHECK(strstr(out, DEFAULT_KEYS));

	/* dump carries it in the header; restore reads it back */
	CHECK(LG_OK == run(LG_OP_JOB_DUMP, &g, NULL));
	CHECK(strstr(out, "\"version\":" LG_DUMP_VERSION_STR ",") && strstr(out, "\"flags\":0,") && strstr(out, DEFAULT_KEYS));
	{
		char *doc = strdup(out);
		lg_args_t r = { .id = "55555555-5555-4555-8555-555555555555" };
		lg_err_t st = run(LG_OP_JOB_RESTORE, &r, doc);
		if(st != LG_OK)
			fprintf(stderr, "restore: %s %s\n", lg_err_name(st), out);
		CHECK(LG_OK == st);
		lg_args_t gr = r;
		CHECK(LG_OK == run(LG_OP_JOB_INFO, &gr, NULL));
		CHECK(strstr(out, DEFAULT_KEYS));
		free(doc);
	}
}

int main(void){
	t_tmpdir(dir);
	lg = lg_new();
	CHECK(!lg_set_dir(lg, dir));
	test_parse();
	test_compact();
	test_graph();
	test_requests();
	printf("keys: ok\n");
	t_rmtree(dir);
	return 0;
}
