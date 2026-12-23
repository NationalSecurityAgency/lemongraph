/* glue/json: JSON -> jsb with exact depth limits and spooling, and jsb -> JSON streaming. */
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "json.h"
#include "jsb.h"
#include "../core/check.h"


typedef struct { const char *p; size_t n, off, step; int fail_after; } src_t;

static ssize_t rd(void *ud, void *buf, size_t len){
	src_t *s = ud;
	if(s->fail_after && s->off >= (size_t)s->fail_after)
		return -1;
	size_t k = s->n - s->off;
	if(k > len)
		k = len;
	if(s->step && k > s->step)
		k = s->step;
	memcpy(buf, s->p + s->off, k);
	s->off += k;
	return (ssize_t)k;
}

static int parse(const char *json, size_t n, size_t depth, size_t spool, size_t step, json_body_t *b, json_err_t *e){
	src_t s = { json, n, 0, step, 0 };
	return json_body_read(b, rd, &s, depth, spool, e);
}

static int ok(const char *json, size_t depth){
	json_body_t b;
	json_err_t e;
	int r = parse(json, strlen(json), depth, 65536, 0, &b, &e);
	if(!r)
		json_body_free(&b);
	return r;
}

static char *nest(size_t levels, const char *open, const char *close){
	size_t ol = strlen(open);
	char *s = malloc(levels * 2 * ol + 8);
	char *p = s;
	for(size_t i = 0; i < levels; i++){ memcpy(p, open, ol); p += ol; }
	for(size_t i = 0; i < levels; i++){ memcpy(p, close, ol); p += ol; }
	*p = 0;
	return s;
}

typedef struct { char *p; size_t n; } buf_t;
static int sink(void *ud, const void *b, size_t n){
	buf_t *o = ud;
	o->p = realloc(o->p, o->n + n + 1);
	memcpy(o->p + o->n, b, n);
	o->n += n;
	o->p[o->n] = 0;
	return 0;
}

static int sink_fails(void *ud, const void *b, size_t n){
	(void)ud;
	(void)b;
	(void)n;
	return -1;
}

static void roundtrip(const char *json, size_t step){
	json_body_t b;
	json_err_t e;
	CHECK(0 == parse(json, strlen(json), 64, 64, step, &b, &e));
	CHECK(b.len && b.data[b.len - 1] == JSB_DOC_END);
	src_t s = { (const char *)b.data, b.len, 0, step, 0 };
	buf_t o = { 0 };
	CHECK(0 == json_stream(rd, &s, sink, &o));
	while(o.n && (o.p[o.n - 1] == '\n' || o.p[o.n - 1] == 0))
		o.p[--o.n] = 0;
	if(strcmp(o.p, json)){
		fprintf(stderr, "roundtrip: got [%s] want [%s]\n", o.p, json);
		exit(1);
	}
	free(o.p);
	json_body_free(&b);
}

/* documents back to back come out as one array: "[" alone, a record per line, commas on all but the last, "]" alone */
static void array_of(const char *const *docs, size_t nd, size_t step, const char *want){
	buf_t in = { 0 }, o = { 0 };
	for(size_t i = 0; i < nd; i++){
		json_body_t b;
		json_err_t e;
		CHECK(0 == parse(docs[i], strlen(docs[i]), 64, 4096, 0, &b, &e));
		in.p = realloc(in.p, in.n + b.len + 1);
		memcpy(in.p + in.n, b.data, b.len);
		in.n += b.len;
		json_body_free(&b);
	}
	src_t s = { in.p, in.n, 0, step, 0 };
	CHECK(0 == json_stream_array(rd, &s, sink, &o));
	if(strcmp(o.p ? o.p : "", want)){
		fprintf(stderr, "array: got [%s] want [%s]\n", o.p ? o.p : "", want);
		exit(1);
	}
	free(o.p);
	free(in.p);
}

int main(void){
	{
		const char *docs[] = { "{\"a\":1}", "[1,2]", "\"x\\ny\"", "{\"s\":\"p\\nq\"}" };
		for(size_t step = 0; step < 6; step++){
			array_of(docs, 4, step, "[\n{\"a\":1},\n[1,2],\n\"x\\ny\",\n{\"s\":\"p\\nq\"}\n]\n");
			array_of(docs, 1, step, "[\n{\"a\":1}\n]\n");
		}
	}
	json_body_t b;
	json_err_t e;

	/* empty, whitespace-only, trailing data, malformed with offsets */
	CHECK(0 == parse("", 0, 8, 100, 0, &b, &e) && b.len == 0);
	json_body_free(&b);
	CHECK(-1 == parse("  ", 2, 8, 100, 0, &b, &e) && e.code == LG_E_PARSE);
	CHECK(0 == parse(" {} \n", 5, 8, 100, 0, &b, &e) && b.len);
	json_body_free(&b);
	CHECK(-1 == parse("{} x", 4, 8, 100, 0, &b, &e) && e.code == LG_E_PARSE && e.offset >= 2);
	CHECK(-1 == parse("{}{}", 4, 8, 100, 0, &b, &e) && e.code == LG_E_PARSE);
	CHECK(-1 == parse("{\"a\": [}", 8, 8, 100, 0, &b, &e) && e.code == LG_E_PARSE && e.offset >= 7 && e.offset <= 8);
	CHECK(-1 == parse("{\"a\":", 5, 8, 100, 0, &b, &e) && e.code == LG_E_PARSE);
	{
		src_t s = { "{\"a\":[1,2,3]}", 13, 0, 0, 5 };
		CHECK(-1 == json_body_read(&b, rd, &s, 8, 100, &e) && e.read_failed);
	}
	/* a document and what follows it, one byte per read; the reader failing just after it */
	CHECK(0 == parse(" {} \n\t ", 7, 8, 100, 1, &b, &e) && b.len);
	json_body_free(&b);
	CHECK(-1 == parse("{} x", 4, 8, 100, 1, &b, &e) && e.code == LG_E_PARSE && e.offset >= 2);
	{
		src_t s = { "{}   ", 5, 0, 1, 2 };
		CHECK(-1 == json_body_read(&b, rd, &s, 8, 100, &e) && e.read_failed);
	}
	/* json_body_read_head stops at a second document after an object, and only after an object */
	{
		src_t s = { "{\"a\":1} {\"b\":2}", 15, 0, 0, 0 };
		CHECK(0 == json_body_read_head(&b, rd, &s, 8, 100, &e) && b.len && !e.read_failed);
		CHECK(b.trailing);
		json_body_free(&b);
		src_t t = { "[1] {}", 6, 0, 0, 0 };
		CHECK(-1 == json_body_read_head(&b, rd, &t, 8, 100, &e) && e.code == LG_E_PARSE);
		/* the same answer when the document spools to a temp file */
		src_t u = { "{\"a\":1} {\"b\":2}", 15, 0, 0, 0 };
		CHECK(0 == json_body_read_head(&b, rd, &u, 8, 1, &e) && b.map && b.trailing);
		json_body_free(&b);
		src_t v = { "[1] {}", 6, 0, 0, 0 };
		CHECK(-1 == json_body_read_head(&b, rd, &v, 8, 1, &e) && e.code == LG_E_PARSE);
	}
	/* streaming out: a malformed jsb and a sink that fails are errors, not output */
	{
		const uint8_t badjsb[] = { JSB_OBJ_END, JSB_OBJ_END };
		src_t s = { (const char *)badjsb, sizeof badjsb, 0, 0, 0 };
		buf_t o = { 0 };
		CHECK(-1 == json_stream(rd, &s, sink, &o));
		free(o.p);
		CHECK(0 == parse("{}", 2, 8, 100, 0, &b, &e));
		src_t t = { (const char *)b.data, b.len, 0, 0, 0 };
		CHECK(-1 == json_stream_array(rd, &t, sink_fails, NULL));
		json_body_free(&b);
	}
	/* a body too big for memory goes to the spool file; one that cannot be spooled is an I/O error */
	{
		char big[300];
		memset(big, 'a', sizeof big);
		memcpy(big, "{\"k\":\"", 6);
		memcpy(big + sizeof big - 3, "\"}", 3);
		CHECK(0 == parse(big, sizeof big - 1, 8, 64, 0, &b, &e) && b.len > 64);
		json_body_free(&b);
		CHECK(0 == setenv("TMPDIR", "/lg-no-such-tmp-dir", 1));
		CHECK(-1 == parse(big, sizeof big - 1, 8, 64, 0, &b, &e) && e.code == LG_E_IO);
		CHECK(0 == unsetenv("TMPDIR"));
	}

	/* exact depth limits, arrays and objects, whatever jsb's own rounding is */
	size_t limits[] = { 1, 2, 3, 7, 8, 9, 15, 16, 17, 31, 33, 63, 64, 65, 100, 127, 128 };
	for(size_t i = 0; i < sizeof limits / sizeof *limits; i++){
		size_t d = limits[i];
		char *a = nest(d, "[", "]"), *a1 = nest(d + 1, "[", "]");
		CHECK(0 == ok(a, d));
		json_body_t bb;
		json_err_t ee;
		CHECK(-1 == parse(a1, strlen(a1), d, 65536, 0, &bb, &ee) && ee.code == LG_E_LIMIT);
		free(a);
		free(a1);
		/* objects: {"k":{"k":...[]}} */
		char *o = malloc(d * 8 + 16), *p = o;
		for(size_t j = 0; j < d; j++){ memcpy(p, "{\"k\":", 5); p += 5; }
		p += snprintf(p, d * 8 + 16 - (size_t)(p - o), "1");
		for(size_t j = 0; j < d; j++) *p++ = '}';
		*p = 0;
		CHECK(0 == ok(o, d));
		if(d > 1)
			CHECK(-1 == parse(o, strlen(o), d - 1, 65536, 0, &bb, &ee) && ee.code == LG_E_LIMIT);
		free(o);
	}
	/* a deeply nested bomb is a limit error, not a parse error, and stops early */
	{
		char *deep = nest(5000, "[", "]");
		json_body_t bb;
		json_err_t ee;
		CHECK(-1 == parse(deep, strlen(deep), 16, 65536, 4096, &bb, &ee) && ee.code == LG_E_LIMIT);
		free(deep);
		/* the limit wins when it comes first; a syntax error first stays a syntax error */
		CHECK(-1 == parse("[[[[x", 5, 2, 65536, 0, &bb, &ee) && ee.code == LG_E_LIMIT);
		CHECK(-1 == parse("[[x", 3, 5, 65536, 0, &bb, &ee) && ee.code == LG_E_PARSE);
	}
	/* max_depth above the cap is clamped */
	{
		char *a = nest(129, "[", "]");
		json_body_t bb;
		json_err_t ee;
		CHECK(-1 == parse(a, strlen(a), 100000, 65536, 0, &bb, &ee) && ee.code == LG_E_LIMIT);
		free(a);
	}

	/* spooling: a big document through a tiny threshold equals the in-memory result */
	{
		size_t n = 3 << 20;
		char *big = malloc(n + 64);
		char *p = big;
		p += snprintf(p, n + 64 - (size_t)(p - big), "{\"v\":[");
		for(int i = 0; p < big + n; i++)
			p += snprintf(p, n + 64 - (size_t)(p - big), "%s{\"a\":%d,\"s\":\"x\\u00e9y%d\"}", i ? "," : "", i, i);
		p += snprintf(p, n + 64 - (size_t)(p - big), "]}");
		size_t len = (size_t)(p - big);
		json_body_t mem, spool;
		CHECK(0 == parse(big, len, 8, (size_t)1 << 30, 0, &mem, &e));
		CHECK(mem.mem && !mem.map);
		CHECK(0 == parse(big, len, 8, 65536, 1000, &spool, &e));
		CHECK(spool.map && !spool.mem);
		CHECK(mem.len == spool.len && !memcmp(mem.data, spool.data, mem.len));
		/* spool lands exactly on the threshold neighborhood */
		for(size_t t = mem.len - 2; t <= mem.len + 2; t++){
			json_body_t x;
			CHECK(0 == parse(big, len, 8, t, 0, &x, &e));
			CHECK(x.len == mem.len && !memcmp(x.data, mem.data, mem.len));
			json_body_free(&x);
		}
		json_body_free(&mem);
		json_body_free(&spool);
		/* a parse error far into a spooled body leaves nothing behind */
		big[len - 2] = '}';
		CHECK(-1 == parse(big, len, 8, 65536, 0, &spool, &e) && e.code == LG_E_PARSE && e.offset > 1000000);
		free(big);
	}

	/* round trips, byte-at-a-time and bulk */
	const char *docs[] = {
		"{}", "[]", "null", "true", "\"s\"", "12.5e3", "[1,2,[3,[]],{}]",
		"{\"a\":{\"b\":[null,false,true,\"x\"]},\"c\":\"\xc3\xa9\\n\"}", "\"\xf0\x9f\x98\x80\"",
	};
	for(size_t i = 0; i < sizeof docs / sizeof *docs; i++){
		roundtrip(docs[i], 0);
		roundtrip(docs[i], 1);
	}
	puts("ok");
	return 0;
}
