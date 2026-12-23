/* import of a selective export: round trips, schemas, validation, merge, atomicity, batching. */
#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "export.h"
#include "import.h"
#include "db.h"
#include "req.h"
#include "value.h"

#include "opnhelp.h"
#include "check.h"
#include "tmphelp.h"
#include "jsonhelp.h"

static lg_t *lg;
static char dir[] = "/tmp/lg-import-XXXXXX";
static int64_t clk = 1700000000LL * 1000000;
static int64_t tick(void *ud){ (void)ud; clk += 1000000; return clk; }

static lg_err_t run(lg_op_t op, const lg_args_t *a, const void *body, size_t blen, buf_t *out){
	return t_run(lg, op, a, body, blen, out, 4096, NULL);
}

static void jappend(buf_t *b, const char *json){
	uint8_t *p;
	size_t n;
	CHECK(0 == lg_value_encode(NULL, json, strlen(json), &p, &n));
	b->p = realloc(b->p, b->n + n);
	memcpy(b->p + b->n, p, n);
	b->n += n;
	lg_mem_free(p);
}

static void post_json(lg_op_t op, const lg_args_t *a, const char *json){
	buf_t b = { 0 };
	jappend(&b, json);
	CHECK(LG_OK == run(op, a, b.p, b.n, NULL));
	free(b.p);
}

/* the export's documents as JSON text, one per slot */
typedef struct { char **doc; int n; } lines_t;

static void split(buf_t b, lines_t *l){
	size_t s = 0;
	l->n = 0;
	l->doc = calloc(b.n + 1, sizeof *l->doc);
	for(size_t i = 0; i < b.n; i++){
		if(b.p[i] != 0xff)
			continue;
		size_t jn;
		CHECK(0 == lg_value_decode(NULL, b.p + s, i + 1 - s, &l->doc[l->n++], &jn));
		s = i + 1;
	}
	CHECK(s == b.n);
}

static void lines_free(lines_t *l){
	for(int i = 0; i < l->n; i++)
		lg_mem_free(l->doc[i]);
	free(l->doc);
	l->n = 0;
}

static int has(const char *h, const char *n){ return !!strstr(h, n); }

/* an answer (jsb) as text; the buffer is replaced */
static void as_text(buf_t *b){
	char *t;
	size_t n;
	CHECK(0 == lg_value_decode(NULL, b->p, b->n, &t, &n));
	free(b->p);
	b->p = (uint8_t *)strdup(t);
	b->n = n;
	lg_mem_free(t);
}

static lg_err_t export_raw(const char *id, const char *query, int keep_depth, buf_t *b){
	lg_args_t x = { .id = id, .query = query, .keep_depth = keep_depth };
	return run(LG_OP_JOB_EXPORT, &x, NULL, 0, b);
}

/* the body exactly as given */
static lg_err_t import_exact(const char *id, const void *p, size_t n, buf_t *out){
	lg_args_t a = { .id = id };
	return run(LG_OP_JOB_IMPORT, &a, p, n, out);
}

/* documents back to back (each ending in 0xff, which no jsb text contains) as the one array an import takes */
static buf_t seal(const void *docs, size_t n){
	const uint8_t *d = docs;
	buf_t s = { malloc(n + 3), 0 };
	s.p[s.n++] = 0xf6;
	for(size_t i = 0; i < n; i++)
		if(d[i] != 0xff)
			s.p[s.n++] = d[i];
	s.p[s.n++] = 0xfe;
	s.p[s.n++] = 0xff;
	return s;
}

static lg_err_t import_raw(const char *id, const void *p, size_t n, buf_t *out){
	buf_t s = seal(p, n);
	lg_err_t st = import_exact(id, s.p, s.n, out);
	free(s.p);
	return st;
}

static void counts_are(const char *text, int nodes, int edges){
	char want[64];
	snprintf(want, sizeof want, "\"nodes\":%d", nodes);
	CHECK(has(text, want));
	snprintf(want, sizeof want, "\"edges\":%d", edges);
	CHECK(has(text, want));
}

/* node and edge totals from the job's info */
static void job_counts(const char *id, long *nodes, long *edges){
	lg_args_t a = { .id = id };
	buf_t b;
	CHECK(LG_OK == run(LG_OP_JOB_INFO, &a, NULL, 0, &b));
	as_text(&b);
	const char *n = strstr((char *)b.p, "\"nodes\":"), *e = strstr((char *)b.p, "\"edges\":");
	CHECK(n && e && 1 == sscanf(n, "\"nodes\":%ld", nodes) && 1 == sscanf(e, "\"edges\":%ld", edges));
	free(b.p);
}

/* the transactions the job's log holds */
static size_t job_txns(const char *id){
	lg_graph_t g;
	CHECK(0 == lg_job_open(lg, id, LG_RDONLY, NULL, NULL, &g));
	lg_graph_txn_t t = t_begin(g, NULL, DB_RDONLY);
	CHECK(t);
	size_t n = lg_graph_txn_next_id(t) - 1;
	lg_graph_txn_abort(t);
	lg_graph_close(g);
	return n;
}

/* the records (as JSON text) as the one array an import takes */
static lg_err_t import_lines(const char *id, const char *const *lines){
	buf_t b = { 0 };
	for(int i = 0; lines[i]; i++)
		jappend(&b, lines[i]);
	lg_err_t st = import_raw(id, b.p, b.n, NULL);
	free(b.p);
	return st;
}

/* the export of everything (as text lines) */
static void everything(const char *id, int keep_depth, lines_t *l){
	buf_t b;
	CHECK(LG_OK == export_raw(id, "n()->e()->n()", keep_depth, &b));
	split(b, l);
	free(b.p);
}

/* the same entities in both jobs: every line but the header (which carries the job id) agrees */
static void same_content(const char *a, const char *b, int keep_depth){
	lines_t x, y;
	everything(a, keep_depth, &x);
	everything(b, keep_depth, &y);
	CHECK(x.n == y.n);
	for(int i = 1; i < x.n; i++)
		CHECK(!strcmp(x.doc[i], y.doc[i]));
	lines_free(&x);
	lines_free(&y);
}

static int count_lines(const char *id){
	lines_t l;
	everything(id, 0, &l);
	int n = l.n;
	lines_free(&l);
	return n;
}

/* the large cases scale with the import chunk: at the real 1 MiB these are 12000 and 6000 members, and a build with a smaller
   LG_IMPORT_CHUNK crosses the same boundaries with a smaller document */
enum { BIG_N = LG_IMPORT_CHUNK / 88, SMALL_N = LG_IMPORT_CHUNK / 175 };

#define ID_A "11111111-1111-4111-8111-111111111111"
#define ID_B "22222222-2222-4222-8222-222222222222"
#define ID_C "33333333-3333-4333-8333-333333333333"
#define ID_D "44444444-4444-4444-8444-444444444444"
#define ID_E "55555555-5555-4555-8555-555555555555"
#define ID_F "66666666-6666-4666-8666-666666666666"
#define ID_G "88888888-8888-4888-8888-888888888888"

#define HDR "{\"format\":\"lg-export\",\"version\":" LG_EXPORT_VERSION_STR ",\"job\":\"x\",\"keys\":{\"nodes\":[{\"name\":\"type\",\"type\":\"string\"},{\"name\":\"value\",\"type\":\"string\"}],\"edges\":[{\"name\":\"type\",\"type\":\"string\",\"nullable\":false},{\"name\":\"value\",\"type\":\"string\"}]},\"query\":\"q\",\"filter\":null,\"stop\":null,\"include\":null,\"exclude\":null,\"keep_depth\":false,"
#define H(n, e) HDR "\"nodes\":" #n ",\"edges\":" #e "}"
#define END(n, e) "{\"t\":\"end\",\"nodes\":" #n ",\"edges\":" #e "}"
#define NODE(i, v, props) "{\"t\":\"n\",\"i\":" #i ",\"key\":{\"type\":\"t\",\"value\":\"" v "\"},\"props\":" props "}"
#define EDGE(i, s, t, props) "{\"t\":\"e\",\"i\":" #i ",\"src\":" #s ",\"tgt\":" #t ",\"key\":{\"type\":\"e\",\"value\":null},\"props\":" props "}"

int main(void){
	/* the documents below splice in LG_EXPORT_VERSION_STR: the macro must be a bare integer literal (no suffix, no parentheses) */
	CHECK(strlen(LG_EXPORT_VERSION_STR) > 0 && strspn(LG_EXPORT_VERSION_STR, "0123456789") == strlen(LG_EXPORT_VERSION_STR) && strtoul(LG_EXPORT_VERSION_STR, NULL, 10) == LG_EXPORT_VERSION);
	t_tmpdir(dir);
	lg = lg_new();
	CHECK(!lg_set_dir(lg, dir));
	lg_set_clock(lg, tick, NULL);
	lg_args_t a = { .id = ID_A }, b = { .id = ID_B };

	post_json(LG_OP_JOB_CREATE, &a,
		"{\"nodes\":[{\"type\":\"host\",\"value\":\"a\",\"color\":\"red\",\"size\":5,\"obj\":{\"x\":[1,2],\"y\":{\"z\":null}},\"tags\":[\"p\",\"q\"]},"
		"{\"type\":\"host\",\"value\":\"b\",\"color\":\"blue\"},{\"type\":\"user\",\"value\":\"c\",\"color\":\"red\"}],"
		"\"edges\":[{\"type\":\"link\",\"value\":\"1\",\"$src\":{\"type\":\"host\",\"value\":\"a\"},\"$tgt\":{\"type\":\"host\",\"value\":\"b\"},\"w\":2,\"note\":\"n\",\"$cost\":2.5},"
		"{\"type\":\"link\",\"value\":\"2\",\"$src\":{\"type\":\"host\",\"value\":\"b\"},\"$tgt\":{\"type\":\"user\",\"value\":\"c\"}},"
		"{\"type\":\"other\",\"value\":\"3\",\"$src\":{\"type\":\"host\",\"value\":\"a\"},\"$tgt\":{\"type\":\"user\",\"value\":\"c\"}}]}");
	post_json(LG_OP_JOB_CREATE, &b, "{}");

	/* round trip into a fresh job of the same schema */
	buf_t ex;
	CHECK(LG_OK == export_raw(ID_A, "n()->e()->n()", 0, &ex));
	buf_t ans;
	CHECK(LG_OK == import_raw(ID_B, ex.p, ex.n, &ans));
	as_text(&ans);
	CHECK(has((char *)ans.p, "\"nodes\":3") && has((char *)ans.p, "\"edges\":3"));
	free(ans.p);
	same_content(ID_A, ID_B, 0);
	/* importing the same document again changes nothing (same keys, same values) */
	CHECK(LG_OK == import_raw(ID_B, ex.p, ex.n, NULL));
	same_content(ID_A, ID_B, 0);

	/* the document read back from the target is the document that went in, so a re-export imports as well */
	{
		lines_t l;
		everything(ID_B, 0, &l);
		CHECK(l.n == 8 && has(l.doc[0], ID_B));
		lines_free(&l);
	}

	/* truncation: no trailer, a cut record, a missing closing bracket: nothing is applied */
	{
		buf_t d = { 0 }, sx = seal(ex.p, ex.n);
		post_json(LG_OP_JOB_CREATE, &(lg_args_t){ .id = ID_C }, "{}");
		size_t cuts[3] = { sx.n - 1, sx.n - 2, sx.n / 2 }; /* without the last byte, without the closing bracket, in the middle */
		for(int i = 0; i < 3; i++){
			CHECK(LG_E_BAD_ARG == import_exact(ID_C, sx.p, cuts[i], &d));
			free(d.p);
			CHECK(count_lines(ID_C) == 2);
		}
		/* a well-formed array that lacks the trailer */
		size_t last = 0, prev = 0;
		for(size_t i = 0; i < ex.n; i++)
			if(ex.p[i] == 0xff){
				prev = last;
				last = i + 1;
			}
		CHECK(LG_E_BAD_ARG == import_raw(ID_C, ex.p, prev, NULL));
		/* not an array (the records back to back), an empty one, and bytes after the array */
		CHECK(LG_E_BAD_ARG == import_exact(ID_C, ex.p, ex.n, NULL));
		const uint8_t empty[] = { 0xf6, 0xfe, 0xff }, extra[] = { 0xf6, 0xfe, 0xff, 0xff };
		CHECK(LG_E_BAD_ARG == import_exact(ID_C, empty, sizeof empty, NULL));
		uint8_t *more = malloc(sx.n + 1);
		memcpy(more, sx.p, sx.n);
		more[sx.n] = 0xff;
		CHECK(LG_E_BAD_ARG == import_exact(ID_C, more, sx.n + 1, NULL));
		CHECK(LG_E_BAD_ARG == import_exact(ID_C, extra, sizeof extra, NULL));
		free(more);
		free(sx.p);
		CHECK(count_lines(ID_C) == 2);
	}

	/* an lg-dump is not an import document; an lg-export is not a restore document */
	{
		buf_t d;
		lg_args_t da = { .id = ID_A };
		CHECK(LG_OK == run(LG_OP_JOB_DUMP, &da, NULL, 0, &d));
		CHECK(LG_E_VERSION == import_exact(ID_C, d.p, d.n, NULL));
		free(d.p);
		lg_args_t ra = { .id = ID_F };
		buf_t sx = seal(ex.p, ex.n);
		CHECK(LG_E_VERSION == run(LG_OP_JOB_RESTORE, &ra, sx.p, sx.n, NULL));
		free(sx.p);
		CHECK(count_lines(ID_C) == 2);
	}
	CHECK(LG_E_BAD_ARG == import_exact(ID_C, NULL, 0, NULL));
	CHECK(LG_E_NOT_FOUND == import_raw(ID_D, ex.p, ex.n, NULL));

	/* custom schema: three node fields (one nullable number, one boolean), one edge field; a null key field round trips */
	{
		const char *keys =
			"\"keys\":{\"nodes\":[{\"name\":\"name\",\"type\":\"string\"},{\"name\":\"ver\",\"type\":\"number\",\"nullable\":true},{\"name\":\"ok\",\"type\":\"boolean\"}],"
			"\"edges\":[{\"name\":\"kind\",\"type\":\"string\"}]}";
		char body[1024];
		snprintf(body, sizeof body, "{%s,\"nodes\":[{\"name\":\"a\",\"ver\":1,\"ok\":true,\"p\":1},{\"name\":\"b\",\"ok\":false,\"q\":[\"x\"]},{\"name\":\"c\",\"ver\":2.5,\"ok\":true}],"
		         "\"edges\":[{\"$src\":{\"name\":\"a\",\"ver\":1,\"ok\":true},\"$tgt\":{\"name\":\"b\",\"ok\":false},\"kind\":\"k\",\"w\":3}]}", keys);
		lg_args_t k1 = { .id = ID_D }, k2 = { .id = ID_E };
		post_json(LG_OP_JOB_CREATE, &k1, body);
		snprintf(body, sizeof body, "{%s}", keys);
		post_json(LG_OP_JOB_CREATE, &k2, body);
		buf_t kx;
		CHECK(LG_OK == export_raw(ID_D, "n()->e()->n()", 0, &kx));
		CHECK(LG_OK == import_raw(ID_E, kx.p, kx.n, NULL));
		same_content(ID_D, ID_E, 0);
		lines_t l;
		everything(ID_E, 0, &l);
		int nulls = 0;
		for(int i = 0; i < l.n; i++)
			nulls += has(l.doc[i], "\"ver\":null");
		CHECK(nulls == 1);
		lines_free(&l);

		/* schema mismatch is SCHEMA (422) in either direction, and for a reordered or relaxed schema */
		CHECK(LG_E_SCHEMA == import_raw(ID_E, ex.p, ex.n, NULL));
		CHECK(LG_E_SCHEMA == import_raw(ID_B, kx.p, kx.n, NULL));
		CHECK(!strcmp(lg_err_name(LG_E_SCHEMA), "SCHEMA"));
		const char *variants[3] = {
			"\"keys\":{\"nodes\":[{\"name\":\"ver\",\"type\":\"number\",\"nullable\":true},{\"name\":\"name\",\"type\":\"string\"},{\"name\":\"ok\",\"type\":\"boolean\"}],\"edges\":[{\"name\":\"kind\",\"type\":\"string\"}]}",
			"\"keys\":{\"nodes\":[{\"name\":\"name\",\"type\":\"string\"},{\"name\":\"ver\",\"type\":\"number\"},{\"name\":\"ok\",\"type\":\"boolean\"}],\"edges\":[{\"name\":\"kind\",\"type\":\"string\"}]}",
			"\"keys\":{\"nodes\":[{\"name\":\"name\",\"type\":\"string\"},{\"name\":\"ver\",\"type\":\"number\",\"nullable\":true},{\"name\":\"ok\",\"type\":\"boolean\"}],\"edges\":[{\"name\":\"kind\",\"type\":\"number\"}]}",
		};
		for(int i = 0; i < 3; i++){
			char h[1200];
			snprintf(h, sizeof h, "{\"format\":\"lg-export\",\"version\":" LG_EXPORT_VERSION_STR ",%s,\"nodes\":0,\"edges\":0}", variants[i]);
			const char *lines[] = { h, "{\"t\":\"end\",\"nodes\":0,\"edges\":0}", NULL };
			CHECK(LG_E_SCHEMA == import_lines(ID_E, lines));
		}
		free(kx.p);
		same_content(ID_D, ID_E, 0);
	}

	/* header and line validation: every case is refused and leaves the job alone */
	{
		struct { const char *name; const char *lines[8]; lg_err_t want; } cases[] = {
			{ "a later version", { "{\"format\":\"lg-export\",\"version\":9999,\"keys\":{},\"nodes\":0,\"edges\":0}", END(0, 0) }, LG_E_VERSION },
			{ "an earlier version (versions start at 1)", { "{\"format\":\"lg-export\",\"version\":0,\"keys\":{},\"nodes\":0,\"edges\":0}", END(0, 0) }, LG_E_VERSION },
			{ "version as a string", { "{\"format\":\"lg-export\",\"version\":\"" LG_EXPORT_VERSION_STR "\",\"keys\":{},\"nodes\":0,\"edges\":0}", END(0, 0) }, LG_E_BAD_ARG },
			{ "repeated version", { "{\"format\":\"lg-export\",\"version\":0,\"version\":" LG_EXPORT_VERSION_STR ",\"keys\":{},\"nodes\":0,\"edges\":0}", END(0, 0) }, LG_E_BAD_ARG },
			{ "other format", { "{\"format\":\"lg-dump\",\"version\":1,\"keys\":{},\"nodes\":0,\"edges\":0}", END(0, 0) }, LG_E_VERSION },
			{ "a version past 32 bits", { "{\"format\":\"lg-export\",\"version\":4294967296,\"keys\":{},\"nodes\":0,\"edges\":0}", END(0, 0) }, LG_E_VERSION },
			{ "a negative version", { "{\"format\":\"lg-export\",\"version\":-1,\"keys\":{},\"nodes\":0,\"edges\":0}", END(0, 0) }, LG_E_VERSION },
			{ "a fractional version", { "{\"format\":\"lg-export\",\"version\":" LG_EXPORT_VERSION_STR ".5,\"keys\":{},\"nodes\":0,\"edges\":0}", END(0, 0) }, LG_E_VERSION },
			{ "a dump, whatever it repeats", { "{\"format\":\"lg-dump\",\"version\":1,\"version\":1,\"keys\":{},\"nodes\":0,\"edges\":0}", END(0, 0) }, LG_E_VERSION },
			{ "header not an object", { "[1,2]", END(0, 0) }, LG_E_BAD_ARG },
			{ "no counts", { "{\"format\":\"lg-export\",\"version\":" LG_EXPORT_VERSION_STR ",\"keys\":{}}", END(0, 0) }, LG_E_BAD_ARG },
			{ "no trailer", { H(1, 0), NODE(0, "a", "{}") }, LG_E_BAD_ARG },
			{ "trailer counts differ", { H(1, 0), NODE(0, "a", "{}"), END(2, 0) }, LG_E_BAD_ARG },
			{ "header counts differ", { H(2, 0), NODE(0, "a", "{}"), END(1, 0) }, LG_E_BAD_ARG },
			{ "extra node", { H(1, 0), NODE(0, "a", "{}"), NODE(1, "b", "{}"), END(1, 0) }, LG_E_BAD_ARG },
			{ "data after trailer", { H(1, 0), NODE(0, "a", "{}"), END(1, 0), NODE(1, "b", "{}") }, LG_E_BAD_ARG },
			{ "node index gap", { H(1, 0), NODE(3, "a", "{}"), END(1, 0) }, LG_E_BAD_ARG },
			{ "edge to a missing node", { H(2, 1), NODE(0, "a", "{}"), NODE(1, "b", "{}"), EDGE(0, 0, 2, "{}"), END(2, 1) }, LG_E_BAD_ARG },
			{ "edge before its nodes finish", { H(2, 1), NODE(0, "a", "{}"), EDGE(0, 0, 0, "{}"), NODE(1, "b", "{}"), END(2, 1) }, LG_E_BAD_ARG },
			{ "src not a number", { H(1, 1), NODE(0, "a", "{}"), "{\"t\":\"e\",\"i\":0,\"src\":\"a\",\"tgt\":0,\"key\":{\"type\":\"e\",\"value\":null},\"props\":{}}", END(1, 1) }, LG_E_BAD_ARG },
			{ "unknown line type", { H(1, 0), "{\"t\":\"x\",\"i\":0}", END(1, 0) }, LG_E_BAD_ARG },
			{ "unknown member", { H(1, 0), "{\"t\":\"n\",\"i\":0,\"key\":{\"type\":\"t\",\"value\":\"a\"},\"props\":{},\"zz\":1}", END(1, 0) }, LG_E_BAD_ARG },
			{ "line not an object", { H(1, 0), "[\"n\"]", END(1, 0) }, LG_E_BAD_ARG },
			{ "duplicate line member", { H(1, 0), "{\"t\":\"n\",\"i\":0,\"i\":0,\"key\":{\"type\":\"t\",\"value\":\"a\"},\"props\":{}}", END(1, 0) }, LG_E_BAD_ARG },
			{ "key type mismatch", { H(1, 0), "{\"t\":\"n\",\"i\":0,\"key\":{\"type\":\"t\",\"value\":5},\"props\":{}}", END(1, 0) }, LG_E_BAD_ARG },
			{ "null in a required key field", { H(1, 0), "{\"t\":\"n\",\"i\":0,\"key\":{\"type\":\"t\",\"value\":null},\"props\":{}}", END(1, 0) }, LG_E_BAD_ARG },
			{ "key field missing", { H(1, 0), "{\"t\":\"n\",\"i\":0,\"key\":{\"type\":\"t\"},\"props\":{}}", END(1, 0) }, LG_E_BAD_ARG },
			{ "key field unknown", { H(1, 0), "{\"t\":\"n\",\"i\":0,\"key\":{\"type\":\"t\",\"value\":\"a\",\"x\":1},\"props\":{}}", END(1, 0) }, LG_E_BAD_ARG },
			{ "key field repeats", { H(1, 0), "{\"t\":\"n\",\"i\":0,\"key\":{\"type\":\"t\",\"type\":\"u\"},\"props\":{}}", END(1, 0) }, LG_E_BAD_ARG },
			{ "props missing", { H(1, 0), "{\"t\":\"n\",\"i\":0,\"key\":{\"type\":\"t\",\"value\":\"a\"}}", END(1, 0) }, LG_E_BAD_ARG },
			{ "props not an object", { H(1, 0), "{\"t\":\"n\",\"i\":0,\"key\":{\"type\":\"t\",\"value\":\"a\"},\"props\":[1]}", END(1, 0) }, LG_E_BAD_ARG },
			{ "duplicate property", { H(1, 0), NODE(0, "a", "{\"k\":1,\"k\":2}"), END(1, 0) }, LG_E_BAD_ARG },
			{ "property named like a key field", { H(1, 0), NODE(0, "a", "{\"value\":\"z\"}"), END(1, 0) }, LG_E_BAD_ARG },
			{ "reserved property", { H(1, 0), NODE(0, "a", "{\"$mine\":1}"), END(1, 0) }, LG_E_RESERVED_KEY },
			{ "$ID in props", { H(1, 0), NODE(0, "a", "{\"$ID\":7}"), END(1, 0) }, LG_E_RESERVED_KEY },
			{ "$last_modified in props", { H(1, 0), NODE(0, "a", "{\"$last_modified\":7}"), END(1, 0) }, LG_E_RESERVED_KEY },
			{ "bad $depth", { H(1, 0), NODE(0, "a", "{\"$depth\":\"x\"}"), END(1, 0) }, LG_E_BAD_ARG },
			{ "negative $depth", { H(1, 0), NODE(0, "a", "{\"$depth\":-1}"), END(1, 0) }, LG_E_BAD_ARG },
			{ "$cost on a node", { H(1, 0), NODE(0, "a", "{\"$cost\":1}"), END(1, 0) }, LG_E_BAD_ARG },
			{ "$depth on an edge", { H(1, 1), NODE(0, "a", "{}"), EDGE(0, 0, 0, "{\"$depth\":1}"), END(1, 1) }, LG_E_BAD_ARG },
			{ "not an lg-export", { "{\"format\":\"other\",\"version\":" LG_EXPORT_VERSION_STR ",\"keys\":{},\"nodes\":0,\"edges\":0}", END(0, 0) }, LG_E_VERSION },
			{ "line without t", { H(1, 0), "{\"i\":0}", END(1, 0) }, LG_E_BAD_ARG },
			{ "node without key", { H(1, 0), "{\"t\":\"n\",\"i\":0,\"props\":{}}", END(1, 0) }, LG_E_BAD_ARG },
			{ "node with src", { H(1, 0), "{\"t\":\"n\",\"i\":0,\"src\":0,\"key\":{\"type\":\"t\",\"value\":\"a\"},\"props\":{}}", END(1, 0) }, LG_E_BAD_ARG },
			{ "more nodes than declared", { H(1, 0), NODE(0, "a", "{}"), NODE(1, "b", "{}"), END(1, 0) }, LG_E_BAD_ARG },
			{ "more edges than declared", { H(1, 0), NODE(0, "a", "{}"), EDGE(0, 0, 0, "{}"), END(1, 0) }, LG_E_BAD_ARG },
			{ "fewer nodes than declared", { H(2, 1), NODE(0, "a", "{}"), EDGE(0, 0, 0, "{}"), END(2, 1) }, LG_E_BAD_ARG },
			{ "nodes member on a node line", { H(1, 0), "{\"t\":\"n\",\"i\":0,\"nodes\":1,\"key\":{\"type\":\"t\",\"value\":\"a\"},\"props\":{}}", END(1, 0) }, LG_E_BAD_ARG },
			{ "edges member on a node line", { H(1, 0), "{\"t\":\"n\",\"i\":0,\"edges\":1,\"key\":{\"type\":\"t\",\"value\":\"a\"},\"props\":{}}", END(1, 0) }, LG_E_BAD_ARG },
			{ "node after an edge", { H(2, 1), NODE(0, "a", "{}"), NODE(1, "b", "{}"), EDGE(0, 0, 1, "{}"), NODE(2, "c", "{}"), END(2, 1) }, LG_E_BAD_ARG },
			{ "trailer without counts", { H(0, 0), "{\"t\":\"end\"}" }, LG_E_BAD_ARG },
			{ "trailer with an index", { H(0, 0), "{\"t\":\"end\",\"nodes\":0,\"edges\":0,\"i\":0}" }, LG_E_BAD_ARG },
			{ "trailer counts disagree", { H(0, 0), END(1, 0) }, LG_E_BAD_ARG },
			{ "trailer missing", { H(0, 0) }, LG_E_BAD_ARG },
			{ "bad late line voids the early ones", { H(2, 0), NODE(0, "fresh", "{\"k\":1}"), "{\"t\":\"n\",\"i\":1,\"key\":{\"type\":\"t\",\"value\":5},\"props\":{}}", END(2, 0) }, LG_E_BAD_ARG },
		};
		for(size_t i = 0; i < sizeof cases / sizeof *cases; i++){
			lg_err_t st = import_lines(ID_C, cases[i].lines);
			if(st != cases[i].want){
				const char *msg = "";
				lg_last_error(lg, &msg);
				fprintf(stderr, "case \"%s\": got %s, want %s (%s)\n", cases[i].name, lg_err_name(st), lg_err_name(cases[i].want), msg);
				exit(1);
			}
			CHECK(count_lines(ID_C) == 2);
		}
		CHECK(LG_E_BAD_ARG == import_raw(ID_C, "", 0, NULL));
		CHECK(LG_E_BAD_ARG == import_raw(ID_C, "  \n", 3, NULL));
		CHECK(LG_E_BAD_ARG == import_raw(ID_C, "{}", 2, NULL));
		CHECK(count_lines(ID_C) == 2);
		{
			const char *lines[] = { "{\"format\":\"lg-export\",\"version\":" LG_EXPORT_VERSION_STR ",\"keys\":{\"nodes\":5,\"edges\":[]},\"nodes\":0,\"edges\":0}", END(0, 0), NULL };
			CHECK(LG_E_BAD_ARG == import_lines(ID_C, lines));
		}
		CHECK(count_lines(ID_C) == 2);
	}

	/* merge into a non-empty job: same key tuple is the same entity, properties merge by the normal rules */
	{
		lg_args_t m = { .id = ID_F };
		post_json(LG_OP_JOB_CREATE, &m, "{\"nodes\":[{\"type\":\"t\",\"value\":\"a\",\"tags\":[\"p\"],\"keep\":1},{\"type\":\"t\",\"value\":\"z\"}]}");
		const char *lines[] = { H(2, 1), NODE(0, "a", "{\"tags\":[\"q\"],\"new\":2}"), NODE(1, "b", "{}"), EDGE(0, 0, 1, "{\"w\":1}"), END(2, 1), NULL };
		CHECK(LG_OK == import_lines(ID_F, lines));
		lines_t l;
		everything(ID_F, 0, &l);
		CHECK(l.n == 1 + 2 + 1 + 1); /* a and b with their edge; z is not on a path */
		int merged = 0, kept = 0;
		for(int i = 0; i < l.n; i++){
			merged += has(l.doc[i], "\"value\":\"a\"") && has(l.doc[i], "\"tags\":[\"p\",\"q\"]");
			kept += has(l.doc[i], "\"keep\":1") && has(l.doc[i], "\"new\":2");
		}
		CHECK(merged == 1 && kept == 1);
		lines_free(&l);
		buf_t zb;
		CHECK(LG_OK == export_raw(ID_F, "n(value='z')", 0, &zb));
		split(zb, &l);
		free(zb.p);
		CHECK(l.n == 3 && has(l.doc[1], "\"value\":\"z\""));
		lines_free(&l);
	}

	/* $depth and $cost are plain client writes: derive relaxes along the edge */
	{
		post_json(LG_OP_JOB_CREATE, &(lg_args_t){ .id = ID_G }, "{}");
		const char *lines[] = { H(2, 1), NODE(0, "a", "{\"$depth\":0}"), NODE(1, "b", "{}"), EDGE(0, 0, 1, "{\"$cost\":2}"), END(2, 1), NULL };
		CHECK(LG_OK == import_lines(ID_G, lines));
	}
	{
		buf_t d;
		CHECK(LG_OK == export_raw(ID_G, "n()->e()->n()", 1, &d));
		lines_t l;
		split(d, &l);
		free(d.p);
		int zero = 0, two = 0;
		for(int i = 0; i < l.n; i++){
			zero += has(l.doc[i], "\"value\":\"a\"") && has(l.doc[i], "\"$depth\":0");
			two += has(l.doc[i], "\"value\":\"b\"") && has(l.doc[i], "\"$depth\":2");
		}
		CHECK(zero == 1 && two == 1);
		lines_free(&l);
	}

	/* a large document goes in as one write that the log shows as several transactions; one cut short is rejected before anything is written */
	{
		enum { N = BIG_N };
		post_json(LG_OP_JOB_CREATE, &(lg_args_t){ .id = "77777777-7777-4777-8777-777777777777" }, "{}");
		const char *tid = "77777777-7777-4777-8777-777777777777";
		buf_t d = { 0 };
		char line[512];
		snprintf(line, sizeof line, HDR "\"nodes\":%d,\"edges\":%d}", N, N - 1);
		jappend(&d, line);
		for(int i = 0; i < N; i++){
			snprintf(line, sizeof line, "{\"t\":\"n\",\"i\":%d,\"key\":{\"type\":\"t\",\"value\":\"n%d\"},\"props\":{\"pad\":\"%0100d\",\"n\":%d}}", i, i, i, i);
			jappend(&d, line);
		}
		for(int i = 0; i < N - 1; i++){
			snprintf(line, sizeof line, "{\"t\":\"e\",\"i\":%d,\"src\":%d,\"tgt\":%d,\"key\":{\"type\":\"e\",\"value\":null},\"props\":{\"pad\":\"%0100d\"}}", i, i, i + 1, i);
			jappend(&d, line);
		}
		size_t body_end = d.n;
		CHECK(body_end > 3u * LG_IMPORT_CHUNK);
		snprintf(line, sizeof line, END(%d, %d), N, N - 1);
		jappend(&d, line);
		/* without the trailer the prescan rejects it before any chunk is written */
		CHECK(LG_E_BAD_ARG == import_raw(tid, d.p, body_end, NULL));
		CHECK(count_lines(tid) == 2);
		buf_t ans;
		CHECK(LG_OK == import_raw(tid, d.p, d.n, &ans));
		as_text(&ans);
		counts_are((char *)ans.p, N, N - 1);
		free(ans.p);
		CHECK(count_lines(tid) == 1 + N + (N - 1) + 1);
		CHECK(job_txns(tid) >= 3);
		free(d.p);
	}

	/* a failure the prescan cannot see leaves the job as it was: the import is one write */
	{
		enum { N = SMALL_N };
		const char *tid = "99999999-9999-4999-8999-999999999999";
		post_json(LG_OP_JOB_CREATE, &(lg_args_t){ .id = tid }, "{\"config\":{\"enabled\":false}}");
		size_t base = job_txns(tid);
		buf_t d = { 0 };
		char line[512];
		snprintf(line, sizeof line, HDR "\"nodes\":%d,\"edges\":0}", N + 1);
		jappend(&d, line);
		for(int i = 0; i < N; i++){
			snprintf(line, sizeof line, "{\"t\":\"n\",\"i\":%d,\"key\":{\"type\":\"t\",\"value\":\"c%d\"},\"props\":{\"pad\":\"%0200d\"}}", i, i, i);
			jappend(&d, line);
		}
		snprintf(line, sizeof line, "{\"t\":\"n\",\"i\":%d,\"key\":{\"type\":\"t\",\"value\":\"bad\"},\"props\":{\"x\":[{\"o\":1}]}}", N);
		jappend(&d, line);
		snprintf(line, sizeof line, END(%d, 0), N + 1);
		jappend(&d, line);
		lg_err_t st = import_raw(tid, d.p, d.n, NULL);
		const char *msg = "";
		lg_last_error(lg, &msg);
		CHECK(st != LG_OK);
		CHECK(!has(msg, "stopped after"));
		CHECK(count_lines(tid) == 2);
		CHECK(job_txns(tid) == base);
		free(d.p);
	}

	/* a job that reaches its size cap partway through the edges is left as it was, and the same document in a job
	   without the cap imports whole */
	{
		enum { N = BIG_N };
		const char *ref = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa", *tid = "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb";
		const lg_graph_opts_t cap = { .pad_size = LG_IMPORT_CHUNK, .max_size = (size_t)8 * LG_IMPORT_CHUNK };
		post_json(LG_OP_JOB_CREATE, &(lg_args_t){ .id = ref }, "{}");
		post_json(LG_OP_JOB_CREATE, &(lg_args_t){ .id = tid, .opts = &cap }, "{}");
		buf_t d = { 0 };
		char line[1024];
		snprintf(line, sizeof line, HDR "\"nodes\":%d,\"edges\":%d}", N, N - 1);
		jappend(&d, line);
		for(int i = 0; i < N; i++){
			snprintf(line, sizeof line, "{\"t\":\"n\",\"i\":%d,\"key\":{\"type\":\"t\",\"value\":\"n%d\"},\"props\":{\"pad\":\"%0100d\"}}", i, i, i);
			jappend(&d, line);
		}
		for(int i = 0; i < N - 1; i++){
			snprintf(line, sizeof line, "{\"t\":\"e\",\"i\":%d,\"src\":%d,\"tgt\":%d,\"key\":{\"type\":\"e\",\"value\":null},\"props\":{\"pad\":\"%0400d\"}}", i, i, i + 1, i);
			jappend(&d, line);
		}
		snprintf(line, sizeof line, END(%d, %d), N, N - 1);
		jappend(&d, line);
		CHECK(LG_OK == import_raw(ref, d.p, d.n, NULL));

		lg_args_t capped = { .id = tid, .opts = &cap };
		buf_t sd = seal(d.p, d.n);
		CHECK(LG_E_FULL == run(LG_OP_JOB_IMPORT, &capped, sd.p, sd.n, NULL));
		free(sd.p);
		long n = -1, e = -1;
		job_counts(tid, &n, &e);
		CHECK(n == 0 && e == 0);

		buf_t ans;
		CHECK(LG_OK == import_raw(tid, d.p, d.n, &ans));
		as_text(&ans);
		counts_are((char *)ans.p, N, N - 1);
		free(ans.p);
		job_counts(tid, &n, &e);
		CHECK(n == N && e == N - 1);
		same_content(tid, ref, 0);
		free(d.p);
	}

	free(ex.p);
	lg_free(lg);
	t_rmtree(dir);
	return 0;
}
