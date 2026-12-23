/* Value comparator: numeric equivalence, malformed-input safety, and total-order properties. */
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "jsb.h"
#include "valcmp.h"
#include "check.h"


typedef struct { uint8_t b[96]; size_t n; } val_t;

static val_t from_json(const char *json){
	val_t v;
	v.n = jsb(v.b, sizeof v.b, json, strlen(json), JSB_EOF, (size_t)-1);
	CHECK(v.n != JSB_ERROR);
	return v;
}

static val_t raw(const char *bytes, size_t n){
	val_t v;
	memcpy(v.b, bytes, n);
	v.n = n;
	return v;
}

static int cmp(val_t a, val_t b){ return lg_value_cmp(a.b, a.n, b.b, b.n); }
static int equiv(const char *a, const char *b){
	val_t x = from_json(a), y = from_json(b);
	return lg_value_equiv(x.b, x.n, y.b, y.n);
}

static unsigned long long rng = 88172645463325252ULL;
static unsigned rnd(unsigned n){
	rng ^= rng << 13; rng ^= rng >> 7; rng ^= rng << 17;
	return (unsigned)((rng >> 11) % n);
}

static val_t random_number(void){
	char buf[48];
	int n = 0;
	if(rnd(3) == 0) buf[n++] = '-';
	int ip = rnd(4);
	if(ip == 0) buf[n++] = '0';
	else for(int i = 0, k = 1 + rnd(4); i < k; i++) buf[n++] = (char)('0' + (i || rnd(9) ? rnd(10) : 1 + rnd(9)));
	if(buf[n - 1] == '0' && n > 1 && buf[n - 2] == '-'){ /* fine */ }
	if(rnd(2)){
		buf[n++] = '.';
		for(int i = 0, k = 1 + rnd(3); i < k; i++) buf[n++] = (char)('0' + (rnd(3) ? 0 : rnd(10)));
	}
	if(rnd(3) == 0){
		buf[n++] = rnd(2) ? 'e' : 'E';
		if(rnd(2)) buf[n++] = rnd(2) ? '+' : '-';
		for(int i = 0, k = 1 + rnd(2); i < k; i++) buf[n++] = (char)('0' + rnd(10));
	}
	buf[n] = 0;
	/* leading zeros after the first digit are legal only as in "0"; regenerate if we produced "00.." */
	const char *p = buf + (buf[0] == '-');
	if(p[0] == '0' && p[1] >= '0' && p[1] <= '9') return random_number();
	return from_json(buf);
}

int main(void){
	/* every spelling of one, and friends, from real jsb output */
	const char *ones[] = { "1", "1.0", "1e0", "1E0", "1.00e0", "0.1e1", "10e-1", "1e+0", "0.01E2", "100e-2" };
	for(size_t i = 0; i < sizeof ones / sizeof *ones; i++){
		val_t v = from_json(ones[i]);
		CHECK(lg_value_is_number(v.b, v.n));
		for(size_t j = 0; j < sizeof ones / sizeof *ones; j++)
			CHECK(equiv(ones[i], ones[j]));
		CHECK(!equiv(ones[i], "2"));
		CHECK(!equiv(ones[i], "-1"));
		CHECK(!equiv(ones[i], "1.0000000000000000000001"));
		CHECK(!equiv(ones[i], "\"1\""));
	}
	{
		/* one with 600 trailing zeros: still one, whatever the spelling */
		static char longone[700];
		strcpy(longone, "1.");
		memset(longone + 2, '0', 600);
		longone[602] = 0;
		static val_t a;
		a = from_json("1");
		static uint8_t big[4096];
		size_t bn = jsb(big, sizeof big, longone, strlen(longone), JSB_EOF, (size_t)-1);
		CHECK(bn != JSB_ERROR && lg_value_equiv(a.b, a.n, big, bn));
		CHECK(equiv("1e99999999999999999999", "0.1e100000000000000000000"));
		CHECK(equiv("10e99999999999999999998", "1e99999999999999999999"));
	}
	CHECK(equiv("0", "-0") && equiv("0", "0.0e5") && equiv("-0.0", "0"));
	CHECK(equiv("12345678901234567890123", "1.2345678901234567890123e22"));
	CHECK(!equiv("12345678901234567890123", "12345678901234567890124"));
	CHECK(!equiv("9007199254740993", "9007199254740992")); /* beyond double precision */
	CHECK(equiv("\"a\"", "\"a\"") && !equiv("\"a\"", "\"b\""));
	CHECK(equiv("true", "true") && !equiv("true", "false") && equiv("null", "null"));

	/* ordering */
	CHECK(cmp(from_json("1"), from_json("2")) < 0);
	CHECK(cmp(from_json("1e1"), from_json("9")) > 0);
	CHECK(cmp(from_json("-5"), from_json("-4.5")) < 0);
	CHECK(cmp(from_json("9"), from_json("10")) < 0); /* bytes would say otherwise */
	CHECK(cmp(from_json("1"), from_json("1.0")) != 0 && cmp(from_json("1"), from_json("1.0")) == -cmp(from_json("1.0"), from_json("1")));
	/* equal values order by spelling, shorter prefix first (terminator ignored) */
	CHECK(cmp(from_json("1"), from_json("1.0")) < 0 && cmp(from_json("1"), from_json("1e0")) < 0);
	CHECK(cmp(from_json("1.0"), from_json("10e-1")) < 0 && cmp(from_json("10e-1"), from_json("1e0")) < 0);
	CHECK(cmp(from_json("null"), from_json("false")) < 0);
	CHECK(cmp(from_json("false"), from_json("true")) < 0);
	CHECK(cmp(from_json("true"), from_json("0")) < 0);
	CHECK(cmp(from_json("999"), from_json("\"\"")) < 0); /* numbers before strings */
	CHECK(cmp(from_json("\"a\""), from_json("\"ab\"")) < 0);
	/* strings order by code point, not UTF-16 unit: U+E000 sorts before U+1F600 (a surrogate pair, D83D DE00) */
	CHECK(cmp(from_json("\"\xEE\x80\x80\""), from_json("\"\xF0\x9F\x98\x80\"")) < 0);
	CHECK(cmp(from_json("\"\\ue000\""), from_json("\"\\ud83d\\ude00\"")) < 0);

	/* malformed bytes: never reach jsb_cmp, sort after well-formed numbers, still a consistent order */
	const char *bad[] = {
		"\xfa", "\xfa\xff", "\xfa" "abc\xff", "\xfa" "01\xff", "\xfa" "1.\xff", "\xfa.5\xff", "\xfa" "1e\xff",
		"\xfa+1\xff", "\xfa-\xff", "\xfa" "1\xff" "2\xff", "\xfa" "1", "\xfa" "1.5e+\xff", "", "\xfb", "\xf5\xff",
	};
	size_t badlen[] = { 1, 2, 5, 4, 4, 4, 4, 4, 3, 5, 2, 7, 0, 1, 2 };
	for(size_t i = 0; i < sizeof bad / sizeof *bad; i++){
		val_t v = raw(bad[i], badlen[i]);
		if(v.n && v.b[0] == JSB_NUM)
			CHECK(!lg_value_is_number(v.b, v.n));
		CHECK(cmp(v, v) == 0);
		if(v.n && v.b[0] == JSB_NUM)
			CHECK(cmp(from_json("1e300"), v) < 0 && cmp(v, from_json("1e300")) > 0);
	}

	/* total order over a mixed pool: antisymmetry, transitivity, cmp==0 iff identical bytes */
	enum { POOL = 260 };
	static val_t pool[POOL];
	size_t np = 0;
	const char *fixed[] = { "null", "true", "false", "\"\"", "\"a\"", "\"ab\"", "\"b\"", "[1]", "{}", "0", "-0", "1", "1.0", "1e0" };
	for(size_t i = 0; i < sizeof fixed / sizeof *fixed; i++) pool[np++] = from_json(fixed[i]);
	for(size_t i = 0; i < sizeof bad / sizeof *bad; i++) pool[np++] = raw(bad[i], badlen[i]);
	while(np < POOL) pool[np++] = random_number();
	for(size_t i = 0; i < np; i++){
		for(size_t j = 0; j < np; j++){
			int ij = cmp(pool[i], pool[j]), ji = cmp(pool[j], pool[i]);
			CHECK((ij > 0) - (ij < 0) == -((ji > 0) - (ji < 0)));
			int same = pool[i].n == pool[j].n && !memcmp(pool[i].b, pool[j].b, pool[i].n);
			CHECK((ij == 0) == same);
		}
	}
	for(size_t i = 0; i < np; i++)
		for(size_t j = 0; j < np; j++){
			if(cmp(pool[i], pool[j]) > 0) continue;
			for(size_t k = 0; k < np; k++)
				if(cmp(pool[j], pool[k]) <= 0)
					CHECK(cmp(pool[i], pool[k]) <= 0);
		}

	puts("ok");
	return 0;
}
