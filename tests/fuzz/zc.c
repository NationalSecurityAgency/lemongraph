/* Fuzz target: core/zc.c, the deflate lgd uses for compressed request bodies (untrusted gzip and zlib from any client),
 * compressed responses and compressed stored values. The first input byte picks how the rest is fed: bits 0-1 the framing
 * (raw, zlib, gzip, auto), bits 2-4 the bytes given per call (1 << n, so 1 to 128) and bits 5-7 the output room per call
 * (likewise). Checks:
 *   - inflating the rest as it comes ends, without fault, in one of the three outcomes, and never takes more input than it
 *     was given or writes more than its room;
 *   - the rest compressed in that framing (level and sync flushes from the same byte) inflates back to itself. */
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "zc.h"

int LLVMFuzzerTestOneInput(const uint8_t *data, size_t n);

static void fail(const char *what){
	fprintf(stderr, "fuzz zc: %s\n", what);
	abort();
}

typedef struct { unsigned char *p; size_t n, cap; } buf_t;

static int sink(void *ud, const void *p, size_t n){
	buf_t *b = ud;
	if(b->n + n > b->cap){
		size_t cap = (b->n + n) * 2;
		unsigned char *q = realloc(b->p, cap);
		if(!q)
			return -1;
		b->p = q;
		b->cap = cap;
	}
	memcpy(b->p + b->n, p, n);
	b->n += n;
	return 0;
}

/* inflates in, feed bytes and room bytes at a time, into out (when not NULL); the outcome */
static int inflate_it(zc_wrap_t wrap, const unsigned char *in, size_t n, size_t feed, size_t room, buf_t *out){
	zc_inf_t *z = zc_inf_new(wrap);
	unsigned char *o = malloc(room);
	if(!z || !o)
		fail("out of memory");
	size_t off = 0;
	int rc = ZC_OK, idle = 0;
	while(rc == ZC_OK && idle < 2){
		const size_t give = n - off < feed ? n - off : feed;
		const void *p = in + off;
		size_t avail = give, got = room;
		rc = zc_inf_run(z, &p, &avail, o, &got);
		if(avail > give || got > room || (const unsigned char *)p != in + off + (give - avail))
			fail("an inflate call took or wrote more than it had");
		off += give - avail;
		if(out && got && sink(out, o, got))
			fail("out of memory");
		idle = give - avail || got ? 0 : idle + 1;
		if(rc == ZC_OK && off == n && !got)
			break; // all of it given: a stream cut short stays unfinished
	}
	free(o);
	zc_inf_free(z);
	return rc;
}

int LLVMFuzzerTestOneInput(const uint8_t *data, size_t n){
	if(!n || n > 1 << 20)
		return 0;
	const unsigned mode = data[0];
	const zc_wrap_t wrap = (zc_wrap_t)(mode & 3);
	const size_t feed = (size_t)1 << ((mode >> 2) & 7), room = (size_t)1 << ((mode >> 5) & 7);
	const unsigned char *in = data + 1;
	n--;
	const int rc = inflate_it(wrap, in, n, feed, room, NULL);
	if(rc != ZC_OK && rc != ZC_END && rc != ZC_ERR)
		fail("an outcome that is none of the three");
	if(wrap == ZC_AUTO)
		return 0;
	buf_t c = { 0 }, d = { 0 };
	zc_def_t *z = zc_def_new(wrap, (int)(mode >> 4));
	if(!z)
		fail("out of memory");
	for(size_t off = 0; off < n; off += feed * 3)
		if(zc_def_run(z, in + off, n - off < feed * 3 ? n - off : feed * 3, (mode & 8) ? ZC_SYNC : ZC_NONE, sink, &c))
			fail("deflate fails");
	if(zc_def_run(z, NULL, 0, ZC_FINISH, sink, &c))
		fail("deflate does not finish");
	zc_def_free(z);
	if(inflate_it(wrap, c.p, c.n, feed * 7, room * 3, &d) != ZC_END || d.n != n || (n && memcmp(d.p, in, n)))
		fail("a compressed input does not inflate back to itself");
	free(c.p);
	free(d.p);
	return 0;
}
