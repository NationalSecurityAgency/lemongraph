/* Shared data-op helpers: the jsb writers and the compacting ID set. */
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "jwalk.h"
#include "lgutil.h"
#include "check.h"


static void writers(void){
	lg_jbuf_t b = { 0 };
	lg_w_key(&b, "ab");
	lg_w_keyn(&b, "xyz", 2);
	lg_w_str(&b, "hi", 2);
	lg_w_u64(&b, 0);
	lg_w_u64(&b, UINT64_MAX);
	static const char want[] = { JSB_KEY, 'a', 'b', JSB_KEY, 'x', 'y', JSB_STR, 'h', 'i', JSB_NUM, '0', JSB_NUM,
	                             '1', '8', '4', '4', '6', '7', '4', '4', '0', '7', '3', '7', '0', '9', '5', '5', '1', '6', '1', '5' };
	CHECK(!b.err && b.n == sizeof want && !memcmp(b.p, want, b.n));
	free(b.p);
}

static void stored_docs(void){
	lg_jbuf_t b = { 0 };
	const uint8_t doc[] = { JSB_NUM, '7', JSB_DOC_END };
	CHECK(!stored_doc(&b, doc, sizeof doc) && b.n == 2 && b.p[0] == JSB_NUM && b.p[1] == '7');
	CHECK(stored_doc(&b, doc, 1) == LG_E_CORRUPT);                  // too short
	CHECK(stored_doc(&b, doc, 2) == LG_E_CORRUPT);                  // no document end
	CHECK(stored_doc(&b, NULL, 3) == LG_E_CORRUPT);
	CHECK(b.n == 2);                                          // a refusal appends nothing
	free(b.p);
}

static lg_err_t parse(const char *num, uint64_t max, uint64_t *out){
	uint8_t v[32] = { JSB_NUM };
	size_t n = strlen(num);
	memcpy(v + 1, num, n);
	return u64_parse(v, n + 1, max, out);
}

static void u64s(void){
	uint64_t x = 99;
	CHECK(!parse("0", UINT64_MAX, &x) && x == 0);
	CHECK(!parse("18446744073709551615", UINT64_MAX, &x) && x == UINT64_MAX);
	CHECK(parse("18446744073709551616", UINT64_MAX, &x) == LG_E_BAD_ARG);   // one past the top
	CHECK(parse("18446744073709551617", UINT64_MAX, &x) == LG_E_BAD_ARG);   // 2^64 + 1 must not wrap to 1
	CHECK(parse("99999999999999999999", UINT64_MAX, &x) == LG_E_BAD_ARG);
	CHECK(parse("184467440737095516150", UINT64_MAX, &x) == LG_E_BAD_ARG);  // 21 digits
	CHECK(!parse("9223372036854775807", INT64_MAX, &x) && x == INT64_MAX);
	CHECK(parse("9223372036854775808", INT64_MAX, &x) == LG_E_BAD_ARG);
	CHECK(parse("", UINT64_MAX, &x) == LG_E_BAD_ARG && parse("01", UINT64_MAX, &x) == LG_E_BAD_ARG);
	CHECK(parse("-1", UINT64_MAX, &x) == LG_E_BAD_ARG && parse("1.0", UINT64_MAX, &x) == LG_E_BAD_ARG);
	CHECK(parse("1e3", UINT64_MAX, &x) == LG_E_BAD_ARG && parse("+1", UINT64_MAX, &x) == LG_E_BAD_ARG);
	CHECK(!parse("1", 1, &x) && x == 1 && parse("2", 1, &x) == LG_E_BAD_ARG && parse("5", 0, &x) == LG_E_BAD_ARG);   // a digit past a small max
	CHECK(!parse("0", 0, &x) && x == 0 && parse("10", 9, &x) == LG_E_BAD_ARG && !parse("19", 19, &x) && x == 19 && parse("20", 19, &x) == LG_E_BAD_ARG);
	const uint8_t s[] = { JSB_STR, '5' };
	CHECK(u64_parse(s, sizeof s, 9, &x) == LG_E_BAD_ARG);                    // a string is not a number
}

static void slices(void){
	const uint8_t v[] = { JSB_STR, 'a', 'b' };
	CHECK(str_is(v, sizeof v, "ab") && !str_is(v, sizeof v, "a") && !str_is(v, sizeof v, "abc"));
	const uint8_t num[] = { JSB_NUM, 'a', 'b' };
	CHECK(!str_is(num, sizeof num, "ab"));
	lg_jbuf_t b = { 0 };
	CHECK(slice_doc(&b, v, sizeof v) == LG_OK && b.n == 4 && b.p[3] == JSB_DOC_END && !memcmp(b.p, v, 3));
	CHECK(slice_doc(&b, num, sizeof num) == LG_OK && b.n == 4 && b.p[0] == JSB_NUM);   // reuses the storage
	free(b.p);
}

static void stamps(void){
	char t[LG_STAMP_TEXT];
	CHECK(lg_graph_stamp_text(0, t) == 27 && !memcmp(t, "1970-01-01T00:00:00.000000Z", 27));
	CHECK(lg_graph_stamp_text(INT64_MAX, t) == 0 && lg_graph_stamp_text(INT64_MIN, t) == 0);   // no 4-digit-year text: never a would-be length
	lg_jbuf_t b = { 0 };
	lg_w_stamp(&b, INT64_MAX);
	CHECK(!b.err && b.n == 28 && b.p[0] == JSB_STR && !memcmp(b.p + 1, "1970-01-01T00:00:00.000000Z", 27));
	free(b.p);
}

static void finds(void){
	lg_jbuf_t b = { 0 };
	lg_jbuf_byte(&b, JSB_OBJ);
	lg_w_key(&b, "a");
	lg_w_u64(&b, 7);
	lg_w_key(&b, "nested");
	lg_jbuf_byte(&b, JSB_OBJ);
	lg_w_key(&b, "a");
	lg_w_u64(&b, 9);
	lg_jbuf_byte(&b, JSB_OBJ_END);
	lg_w_key(&b, "s");
	lg_w_str(&b, "x", 1);
	lg_jbuf_byte(&b, JSB_OBJ_END);
	lg_jbuf_byte(&b, JSB_DOC_END);
	const uint8_t *o, *v;
	size_t on, vn;
	CHECK(lg_jw_object(b.p, b.n, &o, &on) && on == b.n - 1);
	CHECK(lg_jw_find(o, "a", 1, &v, &vn) && vn == 2 && v[0] == JSB_NUM && v[1] == '7');   // the top-level member, not the nested one
	CHECK(lg_jw_find(o, "nested", 6, &v, &vn) && v[0] == JSB_OBJ && v[vn - 1] == JSB_OBJ_END);
	CHECK(lg_jw_find(o, "s", 1, &v, &vn) && vn == 2 && v[0] == JSB_STR);
	CHECK(!lg_jw_find(o, "z", 1, &v, &vn) && !lg_jw_find(o, "", 0, &v, &vn));
	// a key holding a jsb marker byte is never found, whatever follows it in the object
	CHECK(!lg_jw_find(o, "a\xfc" "nested", 8, &v, &vn) && !lg_jw_find(o, "\xf5", 1, &v, &vn));
	CHECK(!lg_jw_object(b.p, b.n - 1, &o, &on));                       // no document end
	const uint8_t arr[] = { JSB_ARR, JSB_ARR_END, JSB_DOC_END };
	CHECK(!lg_jw_object(arr, sizeof arr, &o, &on));                    // not an object
	const uint8_t two[] = { JSB_OBJ, JSB_OBJ_END, JSB_NUM, '1', JSB_DOC_END };
	CHECK(!lg_jw_object(two, sizeof two, &o, &on));                    // trailing value
	free(b.p);
}

static void ids(void){
	ids_t v = { 0 };
	// many repeats of few ids: the array collapses as it fills instead of growing with the adds
	for(int round = 0; round < 5000; round++)
		for(uint64_t id = 40; id > 0; id--)
			ids_add(&v, id * 3);
	CHECK(!v.err && v.cap <= 1024);
	ids_compact(&v);
	CHECK(v.n == 40);
	for(size_t i = 0; i < v.n; i++)
		CHECK(v.p[i] == (i + 1) * 3);
	size_t at = 99;
	CHECK(ids_has(&v, 3, &at) && at == 0);
	CHECK(ids_has(&v, 120, &at) && at == 39);
	CHECK(ids_has(&v, 60, NULL));
	CHECK(!ids_has(&v, 4, &at) && at == 39);                  // a miss leaves `at` alone
	CHECK(!ids_has(&v, 0, NULL) && !ids_has(&v, 121, NULL));
	v.err = LG_E_NOMEM;
	ids_add(&v, 1);                                           // sticky error: nothing is added
	CHECK(v.n == 40);
	free(v.p);
	ids_t e = { 0 };
	ids_compact(&e);
	CHECK(e.n == 0 && !ids_has(&e, 1, NULL));
}

int main(void){
	writers();
	stored_docs();
	u64s();
	slices();
	stamps();
	finds();
	ids();
	puts("ok");
	return 0;
}
