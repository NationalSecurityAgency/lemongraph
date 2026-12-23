/* zc: deflate and inflate in each framing, round trips through every way of feeding them, gzip's optional header fields,
 * and the streams an inflater must refuse. */
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "check.h"
#include "zc.h"

typedef struct { unsigned char *p; size_t n, cap; int fail_after; } buf_t;

static int sink(void *ud, const void *p, size_t n){
	buf_t *b = ud;
	if(b->fail_after && (int)b->n >= b->fail_after)
		return -1;
	if(b->n + n > b->cap){
		b->cap = (b->n + n) * 2;
		b->p = realloc(b->p, b->cap);
		CHECK(b->p);
	}
	memcpy(b->p + b->n, p, n);
	b->n += n;
	return 0;
}

/* some text that compresses, and some that does not */
static unsigned char *sample(size_t n, int noisy){
	unsigned char *p = malloc(n);
	CHECK(p);
	unsigned x = 12345;
	for(size_t i = 0; i < n; i++){
		x = x * 1103515245 + 12345;
		p[i] = noisy ? (unsigned char)(x >> 16) : (unsigned char)("the quick brown fox "[i % 20] + (i % 997 == 0));
	}
	return p;
}

static buf_t deflate_all(zc_wrap_t wrap, const unsigned char *in, size_t n, size_t piece, int sync_every){
	buf_t out = { 0 };
	zc_def_t *z = zc_def_new(wrap, -1);
	CHECK(z);
	size_t k = 0;
	for(size_t off = 0; off < n; off += piece, k++){
		size_t m = n - off < piece ? n - off : piece;
		CHECK(0 == zc_def_run(z, in + off, m, sync_every && k % sync_every == 0 ? ZC_SYNC : ZC_NONE, sink, &out));
	}
	CHECK(0 == zc_def_run(z, NULL, 0, ZC_FINISH, sink, &out));
	CHECK(-1 == zc_def_run(z, "x", 1, ZC_NONE, sink, &out)); /* nothing after the end */
	zc_def_free(z);
	return out;
}

/* inflates in, feeding `feed` bytes and giving `room` bytes of output at a time; the result, and what was left after
 * the stream in *left */
static int inflate_all(zc_wrap_t wrap, const unsigned char *in, size_t n, size_t feed, size_t room, buf_t *out, size_t *left){
	zc_inf_t *z = zc_inf_new(wrap);
	CHECK(z);
	unsigned char *o = malloc(room);
	CHECK(o);
	size_t off = 0;
	int rc = ZC_OK;
	*out = (buf_t){ 0 };
	*left = 0;
	for(int idle = 0; rc == ZC_OK && idle < 3;){
		size_t give = n - off < feed ? n - off : feed;
		const void *p = in + off;
		size_t avail = give, got = room;
		rc = zc_inf_run(z, &p, &avail, o, &got);
		off += give - avail;
		if(got)
			sink(out, o, got);
		idle = give - avail || got ? 0 : idle + 1;
		if(rc == ZC_END)
			*left = n - off;
	}
	free(o);
	zc_inf_free(z);
	return rc;
}

static void round_trips(void){
	const zc_wrap_t wraps[] = { ZC_RAW, ZC_ZLIB, ZC_GZIP };
	const size_t sizes[] = { 0, 1, 100, 70000 };
	for(int noisy = 0; noisy < 2; noisy++)
		for(size_t s = 0; s < sizeof sizes / sizeof *sizes; s++){
			unsigned char *in = sample(sizes[s], noisy);
			for(size_t w = 0; w < 3; w++){
				const size_t pieces[] = { sizes[s] ? sizes[s] : 1, 1000, 7 };
				for(size_t p = 0; p < 3; p++){
					if(sizes[s] > 10000 && pieces[p] == 7)
						continue;
					buf_t c = deflate_all(wraps[w], in, sizes[s], pieces[p], p == 1 ? 3 : 0);
					if(!noisy && sizes[s] > 1000)
						CHECK(c.n < sizes[s] / 4);
					const size_t feeds[] = { c.n, 1, 100 }, rooms[] = { 1 << 17, 1, 333 };
					for(size_t f = 0; f < 3; f++){
						if(c.n > 10000 && (feeds[f] == 1 || rooms[f] == 1))
							continue;
						for(int auto_ = 0; auto_ < 1 + (wraps[w] != ZC_RAW); auto_++){
							buf_t d;
							size_t left;
							CHECK(ZC_END == inflate_all(auto_ ? ZC_AUTO : wraps[w], c.p, c.n, feeds[f], rooms[f], &d, &left));
							CHECK(!left && d.n == sizes[s] && (!d.n || !memcmp(d.p, in, d.n)));
							free(d.p);
						}
					}
					free(c.p);
				}
			}
			free(in);
		}
}

/* a sync flush makes everything fed so far decodable before the stream ends */
static void sync_flush(void){
	for(zc_wrap_t w = ZC_RAW; w <= ZC_GZIP; w++){
		buf_t c = { 0 };
		zc_def_t *z = zc_def_new(w, 1);
		CHECK(z);
		CHECK(0 == zc_def_run(z, "chunk0\n", 7, ZC_SYNC, sink, &c));
		zc_inf_t *in = zc_inf_new(w);
		const void *p = c.p;
		size_t n = c.n;
		char o[64];
		size_t got = sizeof o;
		CHECK(ZC_OK == zc_inf_run(in, &p, &n, o, &got) && got == 7 && !memcmp(o, "chunk0\n", 7) && !n);
		zc_inf_free(in);
		zc_def_free(z);
		free(c.p);
	}
	/* a sink that fails stops the deflater for good */
	buf_t c = { .fail_after = 5 };
	zc_def_t *z = zc_def_new(ZC_GZIP, -1);
	unsigned char *big = sample(100000, 1);
	CHECK(-1 == zc_def_run(z, big, 100000, ZC_FINISH, sink, &c));
	CHECK(-1 == zc_def_run(z, NULL, 0, ZC_FINISH, sink, &c));
	zc_def_free(z);
	free(big);
	free(c.p);
	CHECK(!zc_def_new(ZC_AUTO, -1));
}

/* gzip written by another implementation (Python's, with a file name), and every optional header field */
static void gzip_headers(void){
	static const unsigned char named[] = { 0x1f, 0x8b, 0x08, 0x08, 0x01, 0x00, 0x00, 0x00, 0x02, 0xff, 0x6e, 0x61, 0x6d,
		0x65, 0x2e, 0x74, 0x78, 0x74, 0x00, 0xcb, 0x48, 0xcd, 0xc9, 0xc9, 0x57, 0x48, 0xaf, 0xca, 0x2c, 0x50, 0x28, 0xcf,
		0x2c, 0xc9, 0x50, 0x48, 0x54, 0xc8, 0x4b, 0xcc, 0x4d, 0xe5, 0x02, 0x00, 0xfe, 0x31, 0x55, 0x19, 0x17, 0x00, 0x00,
		0x00 };
	static const char text[] = "hello gzip with a name\n";
	buf_t d;
	size_t left;
	for(size_t feed = 1; feed <= sizeof named; feed += 5){
		CHECK(ZC_END == inflate_all(ZC_GZIP, named, sizeof named, feed, 64, &d, &left));
		CHECK(!left && d.n == strlen(text) && !memcmp(d.p, text, d.n));
		free(d.p);
	}
	/* our own stream, given FEXTRA (with its length), FNAME, FCOMMENT and FHCRC */
	buf_t c = deflate_all(ZC_GZIP, (const unsigned char *)text, strlen(text), 100, 0);
	static const unsigned char opt[] = { 3, 0, 'x', 'y', 'z', 'n', 0, 'c', 'm', 0, 0xab, 0xcd };
	unsigned char *g = malloc(c.n + sizeof opt + 4);
	CHECK(g);
	memcpy(g, c.p, 10);
	g[3] = 4 | 8 | 16 | 2;
	memcpy(g + 10, opt, sizeof opt);
	memcpy(g + 10 + sizeof opt, c.p + 10, c.n - 10);
	size_t gn = c.n + sizeof opt;
	memcpy(g + gn, "MORE", 4); /* what follows the stream is left alone */
	for(size_t feed = 1; feed < 30; feed += 3){
		CHECK(ZC_END == inflate_all(ZC_AUTO, g, gn + 4, feed, 7, &d, &left));
		CHECK(left == 4 && d.n == strlen(text) && !memcmp(d.p, text, d.n));
		free(d.p);
	}
	/* refused: a reserved flag, another method, a bad crc, a bad length, a bad magic; a truncated stream never ends */
	const struct { size_t at; unsigned char v; } bad[] = { { 3, 0x20 }, { 2, 7 }, { gn - 8, 0 }, { gn - 1, 9 }, { 1, 0x8c } };
	for(size_t i = 0; i < sizeof bad / sizeof *bad; i++){
		unsigned char *b = malloc(gn);
		memcpy(b, g, gn);
		b[bad[i].at] ^= bad[i].v ? bad[i].v : 0xff;
		CHECK(ZC_ERR == inflate_all(ZC_GZIP, b, gn, gn, 64, &d, &left));
		free(d.p);
		free(b);
	}
	CHECK(ZC_OK == inflate_all(ZC_GZIP, g, gn - 3, gn, 64, &d, &left));
	free(d.p);
	free(g);
	free(c.p);
	/* zlib: a bad checksum and a bad header are refused */
	buf_t zc = deflate_all(ZC_ZLIB, (const unsigned char *)text, strlen(text), 100, 0);
	zc.p[zc.n - 1] ^= 1;
	CHECK(ZC_ERR == inflate_all(ZC_ZLIB, zc.p, zc.n, zc.n, 64, &d, &left));
	free(d.p);
	zc.p[zc.n - 1] ^= 1;
	zc.p[1] ^= 1;
	CHECK(ZC_ERR == inflate_all(ZC_AUTO, zc.p, zc.n, zc.n, 64, &d, &left));
	free(d.p);
	free(zc.p);
}

/* the ratio gate: a malformed stream that would expand without bound (an empty code tree, whose symbols cost no bits) is
 * refused once it passes deflate's largest ratio, while the most compressible real stream (zeros, at the best level)
 * still inflates */
static void ratio(void){
	static const unsigned char endless[] = { 0x78, 0x9c, 0xfd, 0x01, 0x00, 0x00, 0x13, 0xe9 };
	buf_t d;
	size_t left;
	CHECK(ZC_ERR == inflate_all(ZC_AUTO, endless, sizeof endless, 8, 4096, &d, &left));
	CHECK(d.n <= 32 * 1024 + 1032 * sizeof endless + 4096);
	free(d.p);
	const size_t big = 8 << 20;
	unsigned char *zeros = calloc(big, 1);
	CHECK(zeros);
	buf_t c = { 0 };
	zc_def_t *z = zc_def_new(ZC_ZLIB, 9);
	CHECK(z && 0 == zc_def_run(z, zeros, big, ZC_FINISH, sink, &c));
	zc_def_free(z);
	CHECK(c.n * 900 < big); /* close to the bound */
	CHECK(ZC_END == inflate_all(ZC_ZLIB, c.p, c.n, 1, 1 << 16, &d, &left));
	CHECK(d.n == big && !memcmp(d.p, zeros, big));
	free(d.p);
	free(c.p);
	free(zeros);
}

int main(void){
	round_trips();
	sync_flush();
	gzip_headers();
	ratio();
	puts("ok");
	return 0;
}
