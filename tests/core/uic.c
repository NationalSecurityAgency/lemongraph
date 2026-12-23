/* Varint codec (core/uic.h and the pack/unpack wrappers). The encoded bytes are LMDB keys, so the format is on-disk
 * and memcmp order must equal numeric order. A reference encoder written independently from uic.h pins the bytes. */
#include <inttypes.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "uic.h"
#include "vint.h"
#include "check.h"

/* the pack/unpack helpers over the codec macros */
static int lg_pack_uints(int count, uint64_t *ints, void *buffer){
	int i, len = 0;
	for(i = 0; i < count; i++)
		encode(ints[i], buffer, len);
	return len;
}

// unpacks 'count' uints
// returns number of input bytes consumed
static int lg_unpack_uints(int count, uint64_t *ints, void *buffer){
	int i, len = 0;
	for(i = 0; i < count; i++)
		decode(ints[i], buffer, len);
	return len;
}

// unpacks up to 'count' uints from buflen bytes
// returns how many uints the buffer holds (if larger than 'count', call again with a bigger array), or -1 if the last one runs past the end
static int lg_unpack_uints2(int count, uint64_t *ints, void *buffer, size_t buflen){
	size_t len;
	int i;
	for(i = 0, len = 0; len < buflen; i++){
		if(len + enclen(buffer, len) > buflen) // value runs past the end of the buffer: do not read it
			return -1;
		if(i < count)
			decode(ints[i], buffer, len);
		else
			len += enclen(buffer, len);
	}
	return i;
}

static int lg_pack_uint(uint64_t i, char *buffer){
	int len = 0;
	encode(i, buffer, len);
	return len;
}

static uint64_t lg_unpack_uint(char *buffer){
	int len = 0;
	uint64_t i;
	decode(i, buffer, len);
	return i;
}

/* n extra bytes (0..8): a first byte of n one bits then a zero, then big-endian payload; n+1 bytes hold 7+7n bits, 8 extra hold 64 */
static int ref_encode(uint64_t x, uint8_t *out){
	int n = 0;
	while(n < 7 && x >> (7 + 7 * n))
		n++;
	if(n == 7 && (x >> 56))
		n = 8;
	if(n == 8){
		out[0] = 0xff;
		for(int i = 0; i < 8; i++)
			out[1 + i] = (uint8_t)(x >> (8 * (7 - i)));
		return 9;
	}
	for(int i = 0; i <= n; i++)
		out[i] = (uint8_t)(x >> (8 * (n - i)));
	out[0] |= (uint8_t)(0xff00 >> n);
	return n + 1;
}

static uint64_t rng_state = 0x9e3779b97f4a7c15ULL;
static uint64_t rng(void){
	rng_state ^= rng_state << 13;
	rng_state ^= rng_state >> 7;
	rng_state ^= rng_state << 17;
	return rng_state;
}

/* a value with a random bit width (1..64), so every encoded length is covered evenly */
static uint64_t rng_width(void){
	int w = 1 + (int)(rng() % 64);
	uint64_t v = rng();
	return w == 64 ? v : v & ((1ULL << w) - 1);
}

/* full agreement check for one value: bytes, lengths, decode */
static void check_one(uint64_t x){
	uint8_t ref[9], got[9 + 8];
	int rl = ref_encode(x, ref);
	memset(got, 0xaa, sizeof got);
	int pl = lg_pack_uint(x, (char *)got);
	CHECK(pl == rl);
	CHECK(pl == _encbytes(x) + 1);
	CHECK(!memcmp(got, ref, (size_t)rl));
	CHECK(got[pl] == 0xaa); // nothing written past the encoding
	CHECK(_enclen(got[0]) == pl);
	uint64_t y = 0;
	int used = _decode(&y, got);
	CHECK(used == pl && y == x);
	CHECK(lg_unpack_uint((char *)got) == x);
}

static int cmp_enc(uint64_t a, uint64_t b){
	uint8_t ea[9], eb[9];
	int la = lg_pack_uint(a, (char *)ea), lb = lg_pack_uint(b, (char *)eb);
	int l = la < lb ? la : lb;
	int c = memcmp(ea, eb, (size_t)l);
	if(c)
		return c < 0 ? -1 : 1;
	/* one encoding must never be a prefix of another, so equal prefixes mean equal values */
	CHECK(la == lb);
	return 0;
}

static void check_order(uint64_t a, uint64_t b){
	int want = a < b ? -1 : a > b ? 1 : 0;
	CHECK(cmp_enc(a, b) == want);
}

static void test_boundaries(void){
	static const uint64_t bound[] = {
		0x80ULL, 0x4000ULL, 0x200000ULL, 0x10000000ULL, 0x800000000ULL, 0x40000000000ULL, 0x2000000000000ULL, 0x100000000000000ULL
	};
	uint8_t buf[9];
	for(int i = 0; i < 8; i++){
		uint64_t v = bound[i];
		CHECK(lg_pack_uint(v - 1, (char *)buf) == i + 1);
		CHECK(lg_pack_uint(v, (char *)buf) == i + 2);
		CHECK(lg_pack_uint(v + 1, (char *)buf) == i + 2);
		check_one(v - 1);
		check_one(v);
		check_one(v + 1);
		check_order(v - 1, v);
		check_order(v, v + 1);
		check_order(v - 1, v + 1);
		check_order(v + 1, v - 1);
	}
	check_one(0);
	check_one(1);
	check_one(UINT64_MAX);
	check_one(UINT64_MAX - 1);
	check_one(UINT64_MAX >> 1);
	check_one(1ULL << 63);
	CHECK(lg_pack_uint(0, (char *)buf) == 1 && buf[0] == 0x00);
	CHECK(lg_pack_uint(UINT64_MAX, (char *)buf) == 9 && buf[0] == 0xff);
	for(int i = 1; i < 9; i++)
		CHECK(buf[i] == 0xff);
	check_order(UINT64_MAX - 1, UINT64_MAX);
	check_order(0, UINT64_MAX);
	/* every power of two and its neighbors */
	for(int b = 0; b < 64; b++){
		uint64_t p = 1ULL << b;
		check_one(p);
		check_one(p - 1);
		check_one(p + 1);
		check_order(p - 1, p);
		check_order(p, p + 1);
	}
}

static void test_exhaustive(void){
	uint8_t prev[9], cur[9];
	int pl = lg_pack_uint(0, (char *)prev);
	check_one(0);
	for(uint64_t x = 1; x <= (1ULL << 20); x++){
		check_one(x);
		int cl = lg_pack_uint(x, (char *)cur);
		int l = pl < cl ? pl : cl;
		CHECK(memcmp(prev, cur, (size_t)l) < 0); // strictly increasing, adjacent values
		memcpy(prev, cur, sizeof cur);
		pl = cl;
	}
}

static void test_random(void){
	for(int i = 0; i < 3000000; i++)
		check_one(rng_width());
	for(int i = 0; i < 2000000; i++)
		check_order(rng_width(), rng_width());
	/* pairs that share a length or differ by one */
	for(int i = 0; i < 1000000; i++){
		uint64_t a = rng_width();
		check_order(a, a + 1);
		check_order(a + 1, a);
		check_order(a, a);
	}
}

static void test_multi(void){
	uint64_t in[16], out[16];
	uint8_t buf[16 * 9 + 8];
	for(int round = 0; round < 20000; round++){
		int n = 1 + (int)(rng() % 16);
		size_t total = 0;
		uint8_t ref[16 * 9];
		for(int i = 0; i < n; i++){
			in[i] = rng_width();
			total += (size_t)ref_encode(in[i], ref + total);
		}
		memset(buf, 0x55, sizeof buf);
		int len = lg_pack_uints(n, in, buf);
		CHECK((size_t)len == total);
		CHECK(!memcmp(buf, ref, total));
		CHECK(buf[total] == 0x55);
		memset(out, 0, sizeof out);
		CHECK(lg_unpack_uints(n, out, buf) == len);
		CHECK(!memcmp(in, out, (size_t)n * sizeof *in));
		/* lg_unpack_uints2: exact fit and room to spare in the output */
		memset(out, 0, sizeof out);
		CHECK(lg_unpack_uints2(n, out, buf, total) == n);
		CHECK(!memcmp(in, out, (size_t)n * sizeof *in));
		CHECK(lg_unpack_uints2(16, out, buf, total) == n);
		/* more values in the buffer than slots: reports how many there are, fills only count */
		if(n > 1){
			int want = 1 + (int)(rng() % (uint64_t)(n - 1));
			memset(out, 0, sizeof out);
			CHECK(lg_unpack_uints2(want, out, buf, total) == n);
			CHECK(!memcmp(in, out, (size_t)want * sizeof *in));
			CHECK(out[want] == 0);
		}
		CHECK(lg_unpack_uints2(0, out, buf, total) == n);
	}
	CHECK(lg_unpack_uints2(4, out, (void *)buf, 0) == 0);
}

/* a buffer that ends inside a value must give -1 and must not be read past its end: the buffer is heap-exact, so
 * the sanitizer lane flags any over-read */
static void test_truncated(void){
	uint64_t out[4];
	for(int b = 0; b < 64; b++){
		uint64_t x = (1ULL << b) | (b ? 1 : 0);
		uint8_t enc[9];
		int l = lg_pack_uint(x, (char *)enc);
		for(int cut = 1; cut < l; cut++){
			uint8_t *p = malloc((size_t)cut);
			CHECK(p);
			memcpy(p, enc, (size_t)cut);
			CHECK(lg_unpack_uints2(4, out, p, (size_t)cut) == -1);   /* inside a decoded slot */
			CHECK(lg_unpack_uints2(0, out, p, (size_t)cut) == -1);   /* inside a skipped value */
			free(p);
			/* a good value followed by a truncated one */
			p = malloc((size_t)(1 + cut));
			CHECK(p);
			p[0] = 5;
			memcpy(p + 1, enc, (size_t)cut);
			CHECK(lg_unpack_uints2(1, out, p, (size_t)(1 + cut)) == -1);
			CHECK(out[0] == 5);
			CHECK(lg_unpack_uints2(4, out, p, (size_t)(1 + cut)) == -1);
			free(p);
		}
		/* the complete value in an exact heap buffer still works */
		uint8_t *p = malloc((size_t)l);
		CHECK(p);
		memcpy(p, enc, (size_t)l);
		CHECK(lg_unpack_uints2(1, out, p, (size_t)l) == 1 && out[0] == x);
		CHECK(lg_unpack_uints2(0, out, p, (size_t)l) == 1);
		free(p);
	}
}

// the checked reader of stored records: every value round-trips, and a short or an overlong encoding is refused
static void test_vint(void){
	static const uint64_t xs[] = { 0, 1, 127, 128, 16383, 16384, UINT32_MAX, (uint64_t)INT64_MAX, UINT64_MAX };
	for(size_t i = 0; i < sizeof xs / sizeof *xs; i++){
		uint8_t b[VINT_MAX + 1];
		size_t n = vint_put(b, xs[i]);
		CHECK(n == vint_len(xs[i]) && n <= VINT_MAX);
		const uint8_t *p = b;
		uint64_t got = 0;
		CHECK(vint_get(&p, b + n, &got) && got == xs[i] && p == b + n);
		p = b;
		CHECK(!vint_get(&p, b + n - 1, &got) && p == b); // truncated: nothing read
		uint32_t g32;
		p = b;
		CHECK(vint_get32(&p, b + n, &g32) == (xs[i] <= UINT32_MAX));
	}
	const uint8_t overlong[] = { 0x80, 0x05 }; // 5 in two bytes
	const uint8_t *p = overlong;
	uint64_t got;
	CHECK(!vint_get(&p, overlong + sizeof overlong, &got) && p == overlong);
	CHECK(!vint_get(&p, overlong, &got)); // empty
}

int main(void){
	test_vint();
	test_boundaries();
	test_exhaustive();
	test_random();
	test_multi();
	test_truncated();
	puts("ok");
	return 0;
}
