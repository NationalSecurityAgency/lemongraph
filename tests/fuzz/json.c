/* Fuzz target: the glue's JSON reader (request bodies, JSON -> jsb) and writer (answers, jsb -> JSON). The first input
 * byte picks how the rest is read, the remainder is the body:
 *   bits 0-1  the reader's piece size: 1, 3 or 64 bytes, or all at once (documents split at every boundary)
 *   bit 2     json_body_read_head, as a dump body is read (an object may be followed by more data), else json_body_read
 *   bit 3     spool to a temp file past 64 bytes, else hold it in memory
 *   bit 4     nesting limit 4, else 64 (lgd's default)
 * A body the reader takes must come back the same through the writer: its jsb written as JSON and read again is the same
 * jsb, and the writer's array form of it twice must succeed. A body it refuses must be refused with one of its codes. */
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "json.h"

int LLVMFuzzerTestOneInput(const uint8_t *data, size_t n);

typedef struct { const uint8_t *p; size_t n, off, piece; } src_t;

static ssize_t rd(void *ud, void *buf, size_t len){
	src_t *s = ud;
	size_t k = s->n - s->off;
	if(k > len)
		k = len;
	if(s->piece && k > s->piece)
		k = s->piece;
	memcpy(buf, s->p + s->off, k);
	s->off += k;
	return (ssize_t)k;
}

typedef struct { uint8_t *p; size_t n, cap; } out_t;

static int sink(void *ud, const void *buf, size_t len){
	out_t *o = ud;
	if(o->n + len > o->cap){
		size_t cap = o->cap ? o->cap : 256;
		while(cap < o->n + len)
			cap *= 2;
		uint8_t *p = realloc(o->p, cap);
		if(!p)
			return -1;
		o->p = p;
		o->cap = cap;
	}
	memcpy(o->p + o->n, buf, len);
	o->n += len;
	return 0;
}

static void fail(const char *what){
	fprintf(stderr, "fuzz json: %s\n", what);
	abort();
}

// the jsb of a whole document, written as JSON
static out_t write_json(const uint8_t *jsb, size_t n, int array){
	out_t o = { 0 };
	src_t s = { jsb, n, 0, 0 };
	if((array ? json_stream_array : json_stream)(rd, &s, sink, &o))
		fail("the writer refused jsb the reader made");
	return o;
}

int LLVMFuzzerTestOneInput(const uint8_t *data, size_t n){
	if(!n)
		return 0;
	static const size_t PIECES[] = { 1, 3, 64, 0 };
	const unsigned mode = data[0];
	const size_t depth = mode & 16 ? 4 : 64, spool = mode & 8 ? 64 : (size_t)1 << 20;
	src_t s = { data + 1, n - 1, 0, PIECES[mode & 3] };
	json_body_t b;
	json_err_t e;
	int rc = (mode & 4 ? json_body_read_head : json_body_read)(&b, rd, &s, depth, spool, &e);
	if(rc){
		if(e.read_failed || (e.code != LG_E_PARSE && e.code != LG_E_LIMIT && e.code != LG_E_NOMEM && e.code != LG_E_IO))
			fail("a refusal without one of the reader's codes");
		if(e.code == LG_E_PARSE && e.offset > n - 1)
			fail("a parse error past the end of the input");
		return 0;
	}
	if(b.len){
		out_t text = write_json(b.data, b.len, 0);
		json_body_t again;
		src_t t = { text.p, text.n, 0, 0 };
		if(json_body_read(&again, rd, &t, depth, (size_t)1 << 20, &e))
			fail("the reader refused what the writer wrote");
		if(again.len != b.len || memcmp(again.data, b.data, b.len))
			fail("JSON -> jsb -> JSON -> jsb changed the jsb");
		json_body_free(&again);
		free(text.p);
		// the array form, as a query or export answer is written: two copies of the document, one per line
		uint8_t *two = malloc(2 * b.len);
		if(!two)
			fail("out of memory");
		memcpy(two, b.data, b.len);
		memcpy(two + b.len, b.data, b.len);
		out_t arr = write_json(two, 2 * b.len, 1);
		free(arr.p);
		free(two);
	}
	json_body_free(&b);
	return 0;
}
