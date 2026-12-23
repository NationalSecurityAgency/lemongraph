/* glue/params: query + JSON body parameter resolution. */
#include <stddef.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "json.h"
#include "jwalk.h"
#include "params.h"
#include "../core/check.h"


#define PL(n, t) { n, t, BIND_NONE, 0 }
static const param_spec_t SPEC[] = {
	PL("s", P_STR), PL("n", P_U64), PL("f", P_BOOL), PL("d", P_NUM), PL("t", P_TIME), PL("l", P_LIST), PL("bo", P_BOOL_OBJ), PL("nb", P_NUM_BOOL),
};
#define NSPEC (sizeof SPEC / sizeof *SPEC)

typedef struct { const char *p; size_t n, off; } src_t;
static ssize_t rd(void *ud, void *buf, size_t len){
	src_t *s = ud;
	size_t k = s->n - s->off < len ? s->n - s->off : len;
	memcpy(buf, s->p + s->off, k);
	s->off += k;
	return (ssize_t)k;
}

// resolves; body is JSON text or NULL. Returns the resolver's code, message in err
static int go(const param_kv_t *q, size_t nq, const char *json, params_t *p, char *err){
	json_body_t b = { 0 };
	json_err_t e;
	if(json){
		src_t s = { json, strlen(json), 0 };
		CHECK(!json_body_read(&b, rd, &s, 64, 65536, &e));
	}
	int r = params_resolve(SPEC, NSPEC, q, nq, b.data, b.len, p, err, 160);
	if(json)
		json_body_free(&b);
	return r;
}

static int bad(const param_kv_t *q, size_t nq, const char *json, const char *needle){
	params_t p;
	char err[160] = "";
	if(go(q, nq, json, &p, err) != PARAMS_BAD)
		return 0;
	if(needle && !strstr(err, needle)){
		fprintf(stderr, "message [%s] lacks [%s]\n", err, needle);
		return 0;
	}
	return 1;
}

#define Q(...) (const param_kv_t[]){ __VA_ARGS__ }, sizeof((const param_kv_t[]){ __VA_ARGS__ }) / sizeof(param_kv_t)
#define NOQ NULL, 0

int main(void){
	params_t p;
	char err[160];
	const param_val_t *v;

	// nothing given
	CHECK(go(NOQ, NULL, &p, err) == 0);
	for(size_t i = 0; i < NSPEC; i++)
		CHECK(!p.v[i].set);
	params_free(&p);

	// every type from the query; user and role are skipped
	CHECK(go(Q({ "s", "hi" }, { "n", "42" }, { "f", "true" }, { "d", "1.5" }, { "t", "2020-01-02T03:04:05Z" }, { "user", "u" }, { "role", "r" }), NULL, &p, err) == 0);
	CHECK(!strcmp(params_get(&p, "s")->s, "hi"));
	CHECK(params_get(&p, "n")->u == 42);
	CHECK(params_get(&p, "f")->b == 1);
	CHECK(params_get(&p, "d")->d == 1.5);
	CHECK(params_get(&p, "t")->t == 1577934245LL * 1000000);
	CHECK(!params_get(&p, "l")->set);
	CHECK(params_get(&p, "nope") == NULL);
	params_free(&p);

	// every type from a body
	CHECK(go(NOQ, "{\"s\":\"a b\",\"n\":7,\"f\":false,\"d\":-2,\"t\":\"2020-01-02\",\"l\":[\"x\",\"y\"]}", &p, err) == 0);
	CHECK(!strcmp(params_get(&p, "s")->s, "a b"));
	CHECK(params_get(&p, "n")->u == 7);
	v = params_get(&p, "f");
	CHECK(v->set && v->b == 0);
	CHECK(params_get(&p, "d")->d == -2);
	CHECK(params_get(&p, "t")->t == 1577923200LL * 1000000);
	v = params_get(&p, "l");
	CHECK(v->list[0] && !strcmp(v->list[0], "x") && !strcmp(v->list[1], "y") && !v->list[2]);
	params_free(&p);

	// time as a body number, bool as 1/0 is not accepted from JSON numbers, null is unset
	CHECK(go(NOQ, "{\"t\":1.5,\"s\":null}", &p, err) == 0);
	CHECK(params_get(&p, "t")->t == 1500000);
	CHECK(!params_get(&p, "s")->set);
	params_free(&p);
	CHECK(bad(NOQ, "{\"f\":1}", "f must be"));
	CHECK(bad(NOQ, "{\"n\":\"5\"}", "n must be"));
	CHECK(bad(NOQ, "{\"n\":1.5}", "n must be"));
	CHECK(bad(NOQ, "{\"n\":-1}", "n must be"));
	CHECK(bad(NOQ, "{\"s\":5}", "s must be"));
	CHECK(bad(NOQ, "{\"l\":[1]}", "l must be"));
	CHECK(bad(NOQ, "{\"l\":{}}", "l must be"));

	// list promotion
	CHECK(go(NOQ, "{\"l\":\"only\"}", &p, err) == 0);
	v = params_get(&p, "l");
	CHECK(!strcmp(v->list[0], "only") && !v->list[1]);
	params_free(&p);
	CHECK(go(Q({ "l", "a" }, { "l", "b" }), NULL, &p, err) == 0);
	v = params_get(&p, "l");
	CHECK(!strcmp(v->list[0], "a") && !strcmp(v->list[1], "b") && !v->list[2]);
	params_free(&p);

	// the query wins; a query list replaces the body list wholesale
	CHECK(go(Q({ "n", "1" }, { "l", "q" }), "{\"n\":2,\"s\":\"body\",\"l\":[\"b1\",\"b2\"]}", &p, err) == 0);
	CHECK(params_get(&p, "n")->u == 1);
	CHECK(!strcmp(params_get(&p, "s")->s, "body"));
	v = params_get(&p, "l");
	CHECK(!strcmp(v->list[0], "q") && !v->list[1]);
	params_free(&p);

	// even a malformed body value is overridden by the query (the gateway pins it)
	CHECK(go(Q({ "n", "3" }), "{\"n\":\"junk\"}", &p, err) == 0);
	CHECK(params_get(&p, "n")->u == 3);
	params_free(&p);

	// empty value (and a bare name) suppress: unset, body ignored for that field only
	CHECK(go(Q({ "n", "" }, { "f", "" }, { "l", "" }), "{\"n\":9,\"f\":true,\"s\":\"kept\",\"l\":[\"x\"]}", &p, err) == 0);
	CHECK(!params_get(&p, "n")->set);
	CHECK(!params_get(&p, "f")->set);
	v = params_get(&p, "l");
	CHECK(v->set && v->list && !v->list[0]);
	CHECK(!strcmp(params_get(&p, "s")->s, "kept"));
	params_free(&p);
	CHECK(go(Q({ "t", "" }), "{\"t\":\"garbage\"}", &p, err) == 0);
	CHECK(!params_get(&p, "t")->set);
	params_free(&p);

	// query typing
	CHECK(bad(Q({ "n", "x" }), NULL, "n must be a non-negative integer"));
	CHECK(bad(Q({ "n", "-1" }), NULL, "n must be"));
	CHECK(bad(Q({ "n", "99999999999999999999999" }), NULL, "n must be"));
	CHECK(bad(Q({ "f", "maybe" }), NULL, "f must be"));
	CHECK(bad(Q({ "f", "flase" }), NULL, "f must be"));
	CHECK(bad(Q({ "d", "nan" }), NULL, "d must be"));
	CHECK(bad(Q({ "d", "1x" }), NULL, "d must be"));
	CHECK(bad(Q({ "t", "yesterday" }), NULL, "t must be"));
	CHECK(go(Q({ "f", "TRUE" }, { "n", "0" }), NULL, &p, err) == 0);
	CHECK(params_get(&p, "f")->b == 1 && params_get(&p, "n")->set);
	params_free(&p);

	// unknown names and repeats
	CHECK(bad(Q({ "zz", "1" }), NULL, "unknown parameter 'zz'"));
	CHECK(bad(NOQ, "{\"zz\":1}", "unknown parameter 'zz'"));
	CHECK(bad(Q({ "n", "1" }, { "n", "2" }), NULL, "given more than once"));
	CHECK(bad(Q({ "n", "" }, { "n", "2" }), NULL, "given more than once"));

	// user and role are query-only
	CHECK(bad(NOQ, "{\"user\":\"u\"}", "user"));
	CHECK(bad(NOQ, "{\"role\":[\"r\"]}", "role"));
	CHECK(bad(NOQ, "{\"role\":null}", "role"));

	// body shape
	CHECK(bad(NOQ, "[]", "JSON object"));
	CHECK(bad(NOQ, "5", "JSON object"));
	CHECK(bad(NOQ, "null", "JSON object"));
	CHECK(go(NOQ, "{}", &p, err) == 0);
	params_free(&p);

	// the last of a repeated body key is the one taken, a null included; the query still wins over all of them
	CHECK(go(NOQ, "{\"n\":1,\"n\":2}", &p, err) == 0);
	CHECK(params_get(&p, "n")->u == 2);
	params_free(&p);
	CHECK(go(NOQ, "{\"n\":null,\"n\":7}", &p, err) == 0);
	CHECK(params_get(&p, "n")->u == 7);
	params_free(&p);
	CHECK(go(NOQ, "{\"n\":5,\"n\":null}", &p, err) == 0);
	CHECK(!params_get(&p, "n")->set);
	params_free(&p);
	CHECK(go(Q({ "n", "3" }), "{\"n\":1,\"n\":2}", &p, err) == 0);
	CHECK(params_get(&p, "n")->u == 3);
	params_free(&p);

	// no spec at all
	CHECK(params_resolve(NULL, 0, NOQ, NULL, 0, &p, err, sizeof err) == 0);
	params_free(&p);
	CHECK(params_resolve(NULL, 0, Q({ "user", "u" }), NULL, 0, &p, err, sizeof err) == 0);
	params_free(&p);
	CHECK(params_resolve(NULL, 0, Q({ "x", "1" }), NULL, 0, &p, err, sizeof err) == PARAMS_BAD);

	// P_BOOL_OBJ: a boolean, or user:role pairs that also arrive as {user: [role, ...]}
	{
		static const param_spec_t RS[] = { PL("roles", P_BOOL_OBJ) };
		const uint8_t *k, *val;
		size_t kn, vn;
		CHECK(params_resolve(RS, 1, Q({ "roles", "a:x" }, { "roles", "b:z" }, { "roles", "a:y" }), NULL, 0, &p, err, sizeof err) == 0);
		v = params_get(&p, "roles");
		CHECK(v->set && v->list && v->list[3] == NULL && v->obj);
		CHECK(v->obj[0] == JSB_OBJ && v->obj[v->obj_len - 1] == JSB_OBJ_END);
		lg_jw_t w = { v->obj + 1, v->obj + v->obj_len, NULL };
		CHECK(lg_jw_member(&w, &k, &kn, &val, &vn) > 0 && kn == 1 && k[0] == 'a' && val[0] == JSB_ARR);
		lg_jw_t arr = { val + 1, val + vn, NULL };
		const uint8_t *e;
		size_t en;
		CHECK(lg_jw_value(&arr, &e, &en) && e[0] == JSB_STR && !memcmp(e + 1, "x", 1));
		CHECK(lg_jw_value(&arr, &e, &en) && e[0] == JSB_STR && !memcmp(e + 1, "y", 1));
		CHECK(lg_jw_member(&w, &k, &kn, &val, &vn) > 0 && kn == 1 && k[0] == 'b');
		CHECK(lg_jw_member(&w, &k, &kn, &val, &vn) == 0);
		params_free(&p);
		CHECK(params_resolve(RS, 1, Q({ "roles", "true" }), NULL, 0, &p, err, sizeof err) == 0);
		v = params_get(&p, "roles");
		CHECK(v->set && v->b && !v->list && !v->obj);
		params_free(&p);
		CHECK(params_resolve(RS, 1, Q({ "roles", "a:" }), NULL, 0, &p, err, sizeof err) == PARAMS_BAD);
		CHECK(params_resolve(RS, 1, Q({ "roles", "true" }, { "roles", "a:x" }), NULL, 0, &p, err, sizeof err) == PARAMS_BAD);
	}

	// params_store: given values go to their field, the rest (and fields with no binding) are left alone
	{
		typedef struct { const char *s; const char *const *l; uint64_t u; size_t z; int b; int64_t t; int untouched; } dst_t;
		static const param_spec_t BS[] = {
			{ "s", P_STR, BIND_STR, offsetof(dst_t, s) }, { "l", P_LIST, BIND_LIST, offsetof(dst_t, l) },
			{ "u", P_U64, BIND_U64, offsetof(dst_t, u) }, { "z", P_U64, BIND_SIZE, offsetof(dst_t, z) },
			{ "b", P_BOOL, BIND_INT, offsetof(dst_t, b) }, { "t", P_TIME, BIND_I64, offsetof(dst_t, t) },
			{ "p", P_STR, BIND_NONE, 0 },
		};
		dst_t d = { .u = 7, .untouched = 5 };
		CHECK(params_resolve(BS, 7, Q({ "s", "x" }, { "l", "a" }, { "l", "b" }, { "z", "9" }, { "b", "true" }, { "t", "5" }, { "p", "q" }), NULL, 0, &p, err, sizeof err) == 0);
		params_store(&p, &d);
		CHECK(!strcmp(d.s, "x") && d.l[0] && !strcmp(d.l[1], "b") && !d.l[2]);
		CHECK(d.u == 7 && d.z == 9 && d.b == 1 && d.t == 5000000 && d.untouched == 5);
		params_free(&p);
	}

	// time with fractional seconds, and a time of day that is cut short
	CHECK(go(Q({ "t", "2020-01-02T03:04:05.5Z" }), NULL, &p, err) == 0);
	CHECK(params_get(&p, "t")->t == 1577934245LL * 1000000 + 500000);
	params_free(&p);
	CHECK(go(Q({ "t", "2020-01-02 03:04:05.123456" }), NULL, &p, err) == 0);
	CHECK(params_get(&p, "t")->t == 1577934245LL * 1000000 + 123456);
	params_free(&p);
	CHECK(bad(Q({ "t", "2020-01-02T03:04" }), NULL, "t must be"));

	// a number-or-boolean parameter: numbers are numbers (0 and 1 too), the boolean words and JSON booleans set the flag
	{
		static const struct { const char *q; int flag, b; double d; } ok[] = {
			{ "2.5", 0, 0, 2.5 }, { "0", 0, 0, 0 }, { "1", 0, 0, 1 }, { "true", 1, 1, 0 }, { "T", 1, 1, 0 }, { "yes", 1, 1, 0 },
			{ "false", 1, 0, 0 }, { "N", 1, 0, 0 },
		};
		for(size_t i = 0; i < sizeof ok / sizeof *ok; i++){
			CHECK(go(Q({ "nb", ok[i].q }), NULL, &p, err) == 0);
			v = params_get(&p, "nb");
			CHECK(v->set && v->flag == ok[i].flag && v->b == ok[i].b && v->d == ok[i].d);
			params_free(&p);
		}
		CHECK(go(NOQ, "{\"nb\":true}", &p, err) == 0);
		v = params_get(&p, "nb");
		CHECK(v->set && v->flag && v->b == 1);
		params_free(&p);
		CHECK(go(NOQ, "{\"nb\":false}", &p, err) == 0);
		v = params_get(&p, "nb");
		CHECK(v->set && v->flag && v->b == 0);
		params_free(&p);
		CHECK(go(NOQ, "{\"nb\":7}", &p, err) == 0);
		v = params_get(&p, "nb");
		CHECK(v->set && !v->flag && v->d == 7);
		params_free(&p);
		CHECK(bad(Q({ "nb", "soon" }), NULL, "nb must be"));
		CHECK(bad(Q({ "nb", "nan" }), NULL, "nb must be"));
		CHECK(bad(NOQ, "{\"nb\":\"true\"}", "nb must be"));
	}

	// a bool_pairs parameter in the body: an object, or a plain boolean, nothing else
	CHECK(go(NOQ, "{\"bo\":true}", &p, err) == 0);
	v = params_get(&p, "bo");
	CHECK(v->set && v->b == 1 && !v->obj);
	params_free(&p);
	CHECK(go(NOQ, "{\"bo\":false}", &p, err) == 0);
	v = params_get(&p, "bo");
	CHECK(v->set && v->b == 0);
	params_free(&p);
	CHECK(bad(NOQ, "{\"bo\":5}", "bo must be"));

	// a body that is not exactly one object, whatever its first and last bytes say
	{
		static const uint8_t two[] = { JSB_OBJ, JSB_OBJ_END, JSB_OBJ_END, JSB_DOC_END };
		static const uint8_t cut[] = { JSB_OBJ, JSB_KEY, JSB_DOC_END };
		CHECK(params_resolve(SPEC, NSPEC, NOQ, two, sizeof two, &p, err, sizeof err) == PARAMS_BAD && strstr(err, "JSON object"));
		CHECK(params_resolve(SPEC, NSPEC, NOQ, cut, sizeof cut, &p, err, sizeof err) == PARAMS_BAD && strstr(err, "JSON object"));
	}

	puts("params: ok");
	return 0;
}
