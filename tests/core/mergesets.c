/*
 * Property values: arrays hold scalars only and merge as sets; an object repeating a key keeps the last value.
 * - differential: for random documents the new merge must equal the reference merge (merge_old.c) whenever the
 *   input is in the domain both accept; a container inside an array must be refused with LG_E_BAD_ARG;
 *   an object with repeated keys must merge like its deduplicated form (the last occurrence, at its own position).
 * - stored arrays are sorted and deduplicated at every write entry point, including arrays nested in objects and under
 *   keys first stored by the write. The old merge left those first-stored arrays in received order; the model (ser_norm,
 *   model_merge) deliberately sorts them, and old inputs are sorted because a stored array is trusted to be sorted.
 * - big_arrays/entry_fuzz: arrays of up to 2000 members (the gallop/bisect merge) and unsorted input through every
 *   entry point, against the reference merge on normalized input.
 * - ingest: the refusal at every entry point (node, edge, meta, config), nothing written, the detail names the path.
 * - diff_roundtrip: for random stored objects old and new, removing lg_value_diff's paths from old and merging its body gives
 *   new (member order aside), and equal values give an empty diff.
 * MERGESETS_N sets the number of random pairs (default 100000; the acceptance run is 1000000).
 */
#include "lg_error_int.h"
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#include "flow_int.h"
#include "graph_int.h"
#include "ingest.h"
#include "jsb.h"
#include "jwalk.h"
#include "idhelp.h"
#include "lg.h"
#include "lg_error.h"
#include "merge.h"
#include "value.h"

#include "merge_old.c"

#include "opnhelp.h"
#include "check.h"
#include "tmphelp.h"
#include "jsonhelp.h"

/* ---- random documents ---- */

static uint64_t rs = 88172645463325252ULL;
static uint64_t rnd(void){ rs ^= rs << 13; rs ^= rs >> 7; rs ^= rs << 17; return rs; }
static unsigned pick(unsigned n){ return (unsigned)(rnd() % n); }

enum { K_NULL, K_FALSE, K_TRUE, K_NUM, K_STR, K_ARR, K_OBJ };
#define MAXN 8
typedef struct tnode { int kind; char text[8]; char key[MAXN][8]; int n; struct tnode *kid[MAXN]; } tnode;
static tnode pool[8192];
static size_t used;

static tnode *mk(int kind){
	CHECK(used < sizeof pool / sizeof *pool);
	tnode *t = &pool[used++];
	memset(t, 0, sizeof *t);
	t->kind = kind;
	return t;
}

static const char *const NUMS[] = { "1", "2", "2.0", "10", "-3", "1.5", "0", "100", "7" };
static const char *const STRS[] = { "a", "b", "ab", "zz", "", "x y", "10", "B" };

/* dups: allow repeated keys; cia: allow containers inside arrays; depth bounds nesting */
static tnode *gen(unsigned depth, int dups, int cia, int in_arr){
	unsigned r = pick(depth ? 12 : 7);
	if(in_arr && !cia && r >= 5)
		r %= 5;
	tnode *t;
	switch(r){
	case 0: return mk(K_NULL);
	case 1: return mk(K_FALSE);
	case 2: return mk(K_TRUE);
	case 3: t = mk(K_NUM); snprintf(t->text, sizeof t->text, "%s", NUMS[pick(9)]); return t;
	case 4: t = mk(K_STR); snprintf(t->text, sizeof t->text, "%s", STRS[pick(8)]); return t;
	case 5: case 6: case 7: case 8:
		t = mk(K_ARR);
		t->n = (int)pick(5);
		for(int i = 0; i < t->n; i++)
			t->kid[i] = gen(depth ? depth - 1 : 0, dups, cia, 1);
		return t;
	default:
		t = mk(K_OBJ);
		t->n = (int)pick(5);
		for(int i = 0; i < t->n; i++){
			int dup = 0;
			for(int tries = 0; tries < 6; tries++){
				snprintf(t->key[i], sizeof t->key[i], "%c", 'a' + pick(5));
				dup = 0;
				for(int j = 0; j < i; j++)
					if(!strcmp(t->key[i], t->key[j]))
						dup = 1;
				if(!dup || dups)
					break;
			}
			if(dup && !dups)
				snprintf(t->key[i], sizeof t->key[i], "k%d", i % 10);
			t->kid[i] = gen(depth - 1, dups, cia, 0);
		}
		return t;
	}
}

static int has_cia(const tnode *t){
	for(int i = 0; i < t->n; i++){
		const tnode *k = t->kid[i];
		if(t->kind == K_ARR && (k->kind == K_ARR || k->kind == K_OBJ))
			return 1;
		if(has_cia(k))
			return 1;
	}
	return 0;
}

static int has_dup(const tnode *t){
	for(int i = 0; i < t->n; i++){
		if(t->kind == K_OBJ)
			for(int j = 0; j < i; j++)
				if(!strcmp(t->key[i], t->key[j]))
					return 1;
		if(has_dup(t->kid[i]))
			return 1;
	}
	return 0;
}

static void ser(lg_jbuf_t *b, const tnode *t, int clean){
	switch(t->kind){
	case K_NULL: lg_jbuf_byte(b, JSB_NULL); break;
	case K_FALSE: lg_jbuf_byte(b, JSB_FALSE); break;
	case K_TRUE: lg_jbuf_byte(b, JSB_TRUE); break;
	case K_NUM: lg_jbuf_byte(b, JSB_NUM); lg_jbuf_add(b, t->text, strlen(t->text)); break;
	case K_STR: lg_jbuf_byte(b, JSB_STR); lg_jbuf_add(b, t->text, strlen(t->text)); break;
	case K_ARR:
		lg_jbuf_byte(b, JSB_ARR);
		for(int i = 0; i < t->n; i++)
			ser(b, t->kid[i], clean);
		lg_jbuf_byte(b, JSB_ARR_END);
		break;
	default:
		lg_jbuf_byte(b, JSB_OBJ);
		for(int i = 0; i < t->n; i++){
			if(clean){
				int last = 1;
				for(int j = i + 1; j < t->n; j++)
					if(!strcmp(t->key[i], t->key[j]))
						last = 0;
				if(!last)
					continue;
			}
			lg_jbuf_byte(b, JSB_KEY);
			lg_jbuf_add(b, t->key[i], strlen(t->key[i]));
			ser(b, t->kid[i], clean);
		}
		lg_jbuf_byte(b, JSB_OBJ_END);
	}
}

/* the model of a stored value: like ser(), but every array is sorted by the value order and equal values appear once (the first
 * in the order stays). Written independently of core/merge.c: insertion sort over serialized elements */
static void ser_norm(lg_jbuf_t *b, const tnode *t, int clean){
	if(t->kind == K_ARR){
		lg_jbuf_t el[MAXN];
		size_t en[MAXN];
		int n = t->n;
		for(int i = 0; i < n; i++){
			el[i] = (lg_jbuf_t){ 0 };
			ser(&el[i], t->kid[i], clean);
			en[i] = el[i].n;
			lg_jbuf_byte(&el[i], JSB_ARR_END); /* the terminator the value order expects after a scalar */
		}
		for(int i = 1; i < n; i++)
			for(int j = i; j > 0 && lg_value_cmp(el[j - 1].p, en[j - 1] + 1, el[j].p, en[j] + 1) > 0; j--){
				lg_jbuf_t x = el[j]; el[j] = el[j - 1]; el[j - 1] = x;
				size_t y = en[j]; en[j] = en[j - 1]; en[j - 1] = y;
			}
		lg_jbuf_byte(b, JSB_ARR);
		int last = -1;
		for(int i = 0; i < n; i++){
			if(last >= 0 && lg_value_equiv(el[last].p, en[last] + 1, el[i].p, en[i] + 1))
				continue;
			lg_jbuf_add(b, el[i].p, en[i]);
			last = i;
		}
		lg_jbuf_byte(b, JSB_ARR_END);
		for(int i = 0; i < n; i++)
			free(el[i].p);
		return;
	}
	if(t->kind != K_OBJ){
		ser(b, t, clean);
		return;
	}
	lg_jbuf_byte(b, JSB_OBJ);
	for(int i = 0; i < t->n; i++){
		if(clean){
			int last = 1;
			for(int j = i + 1; j < t->n; j++)
				if(!strcmp(t->key[i], t->key[j]))
					last = 0;
			if(!last)
				continue;
		}
		lg_jbuf_byte(b, JSB_KEY);
		lg_jbuf_add(b, t->key[i], strlen(t->key[i]));
		ser_norm(b, t->kid[i], clean);
	}
	lg_jbuf_byte(b, JSB_OBJ_END);
}

static void differential(size_t n){
	size_t refused = 0, dedup = 0, same = 0;
	for(size_t it = 0; it < n; it++){
		used = 0;
		int with_old = pick(4) != 0;
		tnode *a = with_old ? gen(2, 0, 0, 0) : NULL;
		int bad = pick(8) == 0;
		tnode *b = gen(2, pick(3) == 0, bad, 0);
		lg_jbuf_t ja = { 0 }, jb = { 0 }, jc = { 0 };
		if(a){
			ser_norm(&ja, a, 0);
			lg_jbuf_byte(&ja, JSB_DOC_END);
		}
		ser(&jb, b, 0);
		lg_jbuf_byte(&jb, JSB_DOC_END);
		ser_norm(&jc, b, 1);
		lg_jbuf_byte(&jc, JSB_DOC_END);
		CHECK(!ja.err && !jb.err && !jc.err);
		uint8_t *got = NULL, *want = NULL;
		size_t gn = 0, wn = 0;
		lg_err_t r = lg_value_merge(NULL, ja.p, ja.n, jb.p, jb.n, &got, &gn);
		if(has_cia(b)){
			if(r != LG_E_BAD_ARG){
				fprintf(stderr, "iteration %zu: container in array not refused (%s)\n", it, lg_err_name(r));
				exit(1);
			}
			refused++;
		}else{
			CHECK(r == 0);
			CHECK(0 == old_value_merge(NULL, ja.p, ja.n, jc.p, jc.n, &want, &wn));
			if(gn != wn || memcmp(got, want, gn)){
				fprintf(stderr, "iteration %zu: merge differs from the reference merge (dups=%d)\n", it, has_dup(b));
				exit(1);
			}
			if(has_dup(b))
				dedup++;
			else
				same++;
		}
		lg_mem_free(got);
		lg_mem_free(want);
		free(ja.p);
		free(jb.p);
		free(jc.p);
	}
	printf("differential: %zu pairs: %zu identical, %zu with repeated keys deduplicated, %zu refused\n", n, same, dedup, refused);
	CHECK(refused && dedup && same);
}

/* ---- diff: old - paths + body == new ---- */

// value equality as the store means it: objects as maps, numbers by value, everything else by bytes; slices without terminators
static int veq(const uint8_t *a, size_t an, const uint8_t *b, size_t bn){
	if(a[0] != b[0])
		return 0;
	if(a[0] == JSB_NUM){
		lg_jbuf_t x = { 0 }, y = { 0 };
		lg_jbuf_add(&x, a, an); lg_jbuf_byte(&x, JSB_DOC_END);
		lg_jbuf_add(&y, b, bn); lg_jbuf_byte(&y, JSB_DOC_END);
		int r = lg_value_equiv(x.p, x.n, y.p, y.n);
		free(x.p); free(y.p);
		return r;
	}
	if(a[0] == JSB_ARR){
		lg_jw_t x = { a + 1, a + an, NULL }, y = { b + 1, b + bn, NULL };
		for(;;){
			int ex = *x.p == JSB_ARR_END, ey = *y.p == JSB_ARR_END;
			if(ex || ey)
				return ex && ey;
			const uint8_t *u, *v;
			size_t un, vn;
			CHECK(lg_jw_value(&x, &u, &un) && lg_jw_value(&y, &v, &vn));
			if(!veq(u, un, v, vn))
				return 0;
		}
	}
	if(a[0] == JSB_OBJ){
		lg_jw_t x = { a + 1, a + an, NULL }, y = { b + 1, b + bn, NULL };
		const uint8_t *k, *v, *w;
		size_t kn, vn, wn, na = 0, nb = 0;
		while(lg_jw_member(&y, &k, &kn, &v, &vn) > 0)
			nb++;
		while(lg_jw_member(&x, &k, &kn, &v, &vn) > 0){
			na++;
			char key[16];
			CHECK(kn < sizeof key);
			memcpy(key, k, kn);
			if(!lg_jw_find(b, key, kn, &w, &wn) || !veq(v, vn, w, wn))
				return 0;
		}
		return na == nb;
	}
	return an == bn && !memcmp(a, b, an);
}

static tnode *gen_obj(void){
	tnode *t = gen(3, 0, 0, 0);
	if(t->kind == K_OBJ)
		return t;
	tnode *o = mk(K_OBJ);
	o->n = 1;
	snprintf(o->key[0], sizeof o->key[0], "r");
	o->kid[0] = t;
	return o;
}

static void diff_roundtrip(size_t n){
	size_t changed = 0, removed = 0, equal = 0;
	for(size_t it = 0; it < n; it++){
		used = 0;
		tnode *a = gen_obj(), *b = pick(8) ? gen_obj() : a;
		lg_jbuf_t ja = { 0 }, jb = { 0 }, set = { 0 }, rm = { 0 };
		ser_norm(&ja, a, 1);
		ser_norm(&jb, b, 1);
		CHECK(0 == lg_value_diff(ja.p, ja.n, jb.p, jb.n, &set, &rm));
		lg_jbuf_byte(&set, JSB_DOC_END);
		if(a == b){
			CHECK(set.n == 3 && !rm.n);
			equal++;
		}
		// old, the paths removed, the body merged
		lg_jbuf_byte(&ja, JSB_DOC_END);
		uint8_t *cur = ja.p, *out = NULL; /* ja's block, then lg_mem blocks */
		size_t cn = ja.n, on = 0;
		if(rm.n){
			lg_jw_t w = { rm.p, rm.p + rm.n, NULL };
			const uint8_t *path;
			size_t pn;
			while(w.p < w.end){
				CHECK(lg_jw_value(&w, &path, &pn) && path[0] == JSB_ARR);
				CHECK(0 == lg_value_remove(NULL, cur, cn, path + 1, pn - 2, &out, &on));
				CHECK(out); /* every path names something */
				if(cur != ja.p)
					lg_mem_free(cur);
				cur = out;
				cn = on;
				removed++;
			}
		}
		CHECK(0 == lg_value_merge(NULL, cur, cn, set.p, set.n, &out, &on));
		if(!veq(out, on - 1, jb.p, jb.n)){
			fprintf(stderr, "iteration %zu: old - paths + body != new\n", it);
			exit(1);
		}
		changed += set.n > 3;
		lg_mem_free(out);
		if(cur != ja.p)
			lg_mem_free(cur);
		free(ja.p);
		free(jb.p);
		free(set.p);
		free(rm.p);
	}
	printf("diff_roundtrip: %zu pairs: %zu with a body, %zu paths, %zu equal\n", n, changed, removed, equal);
	CHECK(changed && removed && equal);
}

/* ---- JSON-level cases ---- */

static lg_t *lg;

static const char *mj(const char *old, const char *add){
	static char out[4096];
	uint8_t *o = NULL, *a = NULL, *m;
	size_t on = 0, an, mn, jn;
	if(old)
		CHECK(0 == lg_value_encode(NULL, old, strlen(old), &o, &on));
	CHECK(0 == lg_value_encode(NULL, add, strlen(add), &a, &an));
	lg_err_t r = lg_value_merge_key(lg, "p", o, on, a, an, &m, &mn);
	if(r){
		snprintf(out, sizeof out, "%s", lg_err_name(r));
	}else{
		char *json;
		CHECK(0 == lg_value_decode(NULL, m, mn, &json, &jn));
		CHECK(jn < sizeof out);
		memcpy(out, json, jn);
		out[jn] = 0;
		lg_mem_free(json);
		lg_mem_free(m);
	}
	lg_mem_free(o);
	lg_mem_free(a);
	return out;
}


static void refusal(const char *add, const char *path){
	char want[128], msg[128];
	const char *m;
	snprintf(msg, sizeof msg, "%s", lg_err_name(LG_E_BAD_ARG));
	lg_set_error(lg, LG_OK, "stale");
	CHECK_STR(mj(NULL, add), msg);
	CHECK(LG_E_BAD_ARG == lg_last_error(lg, &m));
	snprintf(want, sizeof want, "arrays may hold only scalars: %s", path);
	CHECK_STR(m, want);
}

static void unit(void){
	/* sets: union, sorted, duplicates once (same as the reference merge) */
	CHECK_STR(mj("[\"a\",\"b\"]", "[\"c\",\"a\"]"), "[\"a\",\"b\",\"c\"]");
	CHECK_STR(mj(NULL, "[\"b\",\"a\",\"b\"]"), "[\"a\",\"b\"]");
	CHECK_STR(mj("[2,10]", "[1,2.0]"), "[1,2,10]");
	CHECK_STR(mj("[true,\"z\"]", "[null,2,1.0,\"a\",false]"), "[null,false,true,1.0,2,\"a\",\"z\"]");
	CHECK_STR(mj("{\"k\":[\"b\"]}", "{\"k\":[\"a\"]}"), "{\"k\":[\"a\",\"b\"]}");
	/* an equal value keeps the spelling stored, so adding one in another spelling changes nothing; incoming ones alone keep the
	 * first in the order */
	CHECK_STR(mj("[0,1]", "[-0,0.1e1]"), "[0,1]");
	CHECK_STR(mj("[1e0,2]", "[1,2.0,3]"), "[1e0,2,3]");
	CHECK_STR(mj(NULL, "[1.0,1]"), "[1]");
	/* common key paths merge; a type change overwrites */
	CHECK_STR(mj("{\"a\":{\"x\":1}}", "{\"a\":{\"y\":2}}"), "{\"a\":{\"x\":1,\"y\":2}}");
	CHECK_STR(mj("{\"a\":[1]}", "{\"a\":{\"y\":2}}"), "{\"a\":{\"y\":2}}");
	CHECK_STR(mj("\"x\"", "[\"b\"]"), "[\"b\"]");
	CHECK_STR(mj("[\"a\"]", "{\"y\":2}"), "{\"y\":2}");
	/* containers in arrays are refused, wherever they are, whatever the old value was */
	refusal("[{\"a\":1}]", "p[0]");
	refusal("[1,\"x\",[2]]", "p[2]");
	refusal("{\"tags\":[\"a\",\"b\",{\"c\":1}]}", "p.tags[2]");
	refusal("{\"a\":{\"b\":{\"c\":[[]]}}}", "p.a.b.c[0]");
	CHECK_STR(mj("[1]", "[{\"a\":1}]"), "BAD_ARG");
	CHECK_STR(mj("{\"a\":[1]}", "{\"a\":[[1]]}"), "BAD_ARG");
	/* empty containers are fine outside arrays */
	CHECK_STR(mj(NULL, "{\"a\":[],\"b\":{}}"), "{\"a\":[],\"b\":{}}");
	/* a repeated key keeps the last value, at the position of the last occurrence */
	CHECK_STR(mj(NULL, "{\"a\":1,\"b\":2,\"a\":3}"), "{\"b\":2,\"a\":3}");
	CHECK_STR(mj(NULL, "{\"a\":[1],\"a\":[2]}"), "{\"a\":[2]}");
	CHECK_STR(mj(NULL, "{\"a\":{\"x\":1},\"a\":{\"y\":2}}"), "{\"a\":{\"y\":2}}");
	CHECK_STR(mj(NULL, "{\"a\":{\"x\":1,\"x\":2,\"x\":3}}"), "{\"a\":{\"x\":3}}");
	CHECK_STR(mj("{\"a\":1,\"c\":9}", "{\"b\":2,\"a\":3,\"b\":4}"), "{\"a\":3,\"c\":9,\"b\":4}");
	CHECK_STR(mj("{\"a\":[\"x\"]}", "{\"a\":[\"y\"],\"a\":[\"z\"]}"), "{\"a\":[\"x\",\"z\"]}");
	/* a refused value in a shadowed duplicate is still refused */
	refusal("{\"a\":[[1]],\"a\":1}", "p.a[0]");
	/* many keys: the sorted path */
	{
		char big[4096], *w = big;
		w += snprintf(w, sizeof big - (size_t)(w - big), "{");
		for(int i = 0; i < 40; i++)
			w += snprintf(w, sizeof big - (size_t)(w - big), "%s\"k%d\":%d", i ? "," : "", i % 20, i);
		w += snprintf(w, sizeof big - (size_t)(w - big), "}");
		char want[4096], *x = want;
		x += snprintf(x, sizeof want - (size_t)(x - want), "{");
		for(int i = 0; i < 20; i++)
			x += snprintf(x, sizeof want - (size_t)(x - want), "%s\"k%d\":%d", i ? "," : "", i, i + 20);
		x += snprintf(x, sizeof want - (size_t)(x - want), "}");
		CHECK_STR(mj(NULL, big), want);
	}
}

/* ---- through ingest ---- */

static const char *render(lg_graph_txn_t t, lg_prop_t *p){
	static char out[1 << 18];
	if(!p)
		return "-";
	size_t jn;
	lg_pv_t pv; /* a large value is stored as a splice, which has no scalar-table string */
	char *json;
	CHECK(0 == lg_graph_prop_value(t, p, &pv) && pv.p && 0 == lg_value_decode(NULL, pv.p, pv.n, &json, &jn) && jn < sizeof out);
	memcpy(out, json, jn);
	out[jn] = 0;
	lg_mem_free(json);
	lg_graph_pv_free(&pv);
	lg_mem_free(p);
	return out;
}

static void refused_in_txn(lg_graph_txn_t t, const char *json, const char *path){
	const char *m;
	size_t nodes = lg_graph_nodes_count(t, 0), edges = lg_graph_edges_count(t, 0);
	uint64_t next = lg_graph_log_next_id(t);
	lg_set_error(lg, LG_OK, "stale");
	CHECK(LG_E_BAD_ARG == t_ingest(t, json, 0));
	CHECK(LG_E_BAD_ARG == lg_last_error(lg, &m));
	if(strcmp(m, path)){
		fprintf(stderr, "%s:%d: detail [%s] want [%s]\n", __FILE__, __LINE__, m, path);
		exit(1);
	}
	CHECK(0 == lg_graph_txn_error(t));
	/* nothing written, not even the nodes and properties that came before the bad one */
	CHECK(nodes == lg_graph_nodes_count(t, 0) && edges == lg_graph_edges_count(t, 0) && next == lg_graph_log_next_id(t));
}

/* in-place compaction: a repeated key keeps its last occurrence; checked through the record form (top level only) and the
 * merge (every level), for repeats at the start, middle and end, many members (heap path) and deep nesting */
static const char *top_dedupe(const char *json){
	static char out[4096];
	uint8_t *a;
	size_t an, jn;
	CHECK(0 == lg_value_encode(NULL, json, strlen(json), &a, &an));
	lg_jbuf_t u = { 0 };
	CHECK(0 == lg_obj_dedupe_top(&u, a + 0, an - 1));
	if(!u.n){
		snprintf(out, sizeof out, "unchanged");
	}else{
		lg_jbuf_byte(&u, JSB_DOC_END);
		char *j;
		CHECK(!u.err && 0 == lg_value_decode(NULL, u.p, u.n, &j, &jn) && jn < sizeof out);
		memcpy(out, j, jn);
		out[jn] = 0;
		lg_mem_free(j);
	}
	free(u.p);
	lg_mem_free(a);
	return out;
}

/* stored values are trusted, so one malformed inside is damage: an object reports it as an array does, rather than lose the
 * members after the damage and write that back. Sanitizer and LG_DEBUG builds assert on damage instead (core/merge.c), so the
 * check runs in the plain build only. */
#if defined(LG_DEBUG) || defined(__SANITIZE_ADDRESS__)
#define MERGE_ASSERTS 1
#elif defined(__has_feature)
#if __has_feature(address_sanitizer)
#define MERGE_ASSERTS 1
#endif
#endif
static void damaged(void){
#ifdef MERGE_ASSERTS
	return;
#endif
	uint8_t *o, *a, *m = NULL;
	size_t on, an, mn;
	CHECK(0 == lg_value_encode(NULL, "{\"a\":1,\"b\":2,\"c\":3}", 19, &o, &on));
	CHECK(0 == lg_value_encode(NULL, "{\"d\":true}", 10, &a, &an));
	uint8_t *b = memchr(o, 'b', on);
	CHECK(b && b[1] == JSB_NUM);
	b[1] = 0xfe; // a byte no value starts with
	CHECK(LG_E_CORRUPT == lg_value_merge(NULL, o, on, a, an, &m, &mn));
	CHECK(!m);
	lg_mem_free(o);
	lg_mem_free(a);
}

static void compaction(void){
	CHECK_STR(top_dedupe("{\"a\":1,\"b\":2}"), "unchanged");
	CHECK_STR(top_dedupe("{}"), "unchanged");
	CHECK_STR(top_dedupe("{\"a\":1,\"a\":2,\"b\":3,\"c\":4}"), "{\"a\":2,\"b\":3,\"c\":4}");
	CHECK_STR(top_dedupe("{\"a\":1,\"b\":3,\"b\":\"xyz\",\"c\":4}"), "{\"a\":1,\"b\":\"xyz\",\"c\":4}");
	CHECK_STR(top_dedupe("{\"a\":1,\"b\":3,\"c\":4,\"a\":[5,6]}"), "{\"b\":3,\"c\":4,\"a\":[5,6]}");
	CHECK_STR(top_dedupe("{\"a\":{\"x\":1,\"x\":2},\"a\":{\"y\":[1]}}"), "{\"a\":{\"y\":[1]}}");
	/* the record form leaves a nested repeat to the merge */
	CHECK_STR(top_dedupe("{\"a\":{\"x\":1,\"x\":2},\"b\":1,\"b\":2}"), "{\"a\":{\"x\":1,\"x\":2},\"b\":2}");
	/* every level through the merge */
	CHECK_STR(mj(NULL, "{\"a\":{\"x\":1,\"y\":2,\"x\":3},\"b\":{\"z\":{\"q\":1,\"q\":2,\"q\":3}},\"a\":{\"k\":0,\"k\":9}}"),
	       "{\"b\":{\"z\":{\"q\":3}},\"a\":{\"k\":9}}");
	CHECK_STR(mj(NULL, "{\"a\":{\"x\":1,\"y\":2,\"x\":3}}"), "{\"a\":{\"y\":2,\"x\":3}}");
	/* more than 16 members: 40 keys, each written three times, interleaved, with values of different sizes */
	char in[8192], want[4096];
	size_t ip = 0, wp = 0;
	in[ip++] = '{';
	want[wp++] = '{';
	for(int round = 0; round < 3; round++)
		for(int i = 0; i < 40; i++){
			ip += (size_t)snprintf(in + ip, sizeof in - ip, "%s\"k%02d\":%s%d%s", ip > 1 ? "," : "", i, round == 2 ? "\"" : "", i * (round + 1) * 1000, round == 2 ? "\"" : "");
			if(round == 2)
				wp += (size_t)snprintf(want + wp, sizeof want - wp, "%s\"k%02d\":\"%d\"", wp > 1 ? "," : "", i, i * 3000);
		}
	in[ip++] = '}';
	in[ip] = 0;
	want[wp++] = '}';
	want[wp] = 0;
	char big[4096];
	snprintf(big, sizeof big, "%s", mj(NULL, in));
	CHECK_STR(big, want);
	CHECK_STR(top_dedupe(in), want);
	/* many repeats of one key among a few others */
	CHECK_STR(top_dedupe("{\"a\":1,\"a\":2,\"a\":3,\"a\":4,\"a\":5,\"z\":0,\"a\":6}"), "{\"z\":0,\"a\":6}");
}

static void entry_points(void){
	char dir[] = "/tmp/lg-mergesets-XXXXXX", path[256];
	t_tmpdir(dir);
	snprintf(path, sizeof path, "%s/g.db", dir);
	lg_graph_t g = t_open(lg, path, LG_OPEN_CREATE, NULL);
	CHECK(g);
	lg_graph_txn_t t = t_begin(g, NULL, 0);
	CHECK(t);

	CHECK(0 == t_ingest(t, "{\"meta\":{\"tags\":[\"b\"]},\"nodes\":[{\"type\":\"n\",\"value\":\"a\",\"c\":[\"x\"]}]}", 1));
	refused_in_txn(t, "{\"nodes\":[{\"type\":\"new\",\"value\":\"x\",\"ok\":1,\"tags\":[\"a\",{\"b\":1}]}]}",
	               "arrays may hold only scalars: tags[1]");
	refused_in_txn(t, "{\"nodes\":[{\"type\":\"n\",\"value\":\"a\",\"nest\":{\"deep\":[[1]]}}]}",
	               "arrays may hold only scalars: nest.deep[0]");
	refused_in_txn(t, "{\"nodes\":[{\"type\":\"n\",\"value\":\"a\",\"z\":1},{\"type\":\"n\",\"value\":\"b\",\"c\":[[1]]}]}",
	               "arrays may hold only scalars: c[0]");
	refused_in_txn(t, "{\"edges\":[{\"type\":\"e\",\"$src\":{\"type\":\"n\",\"value\":\"a\"},\"$tgt\":{\"type\":\"n\",\"value\":\"b\"},\"w\":[{}]}]}",
	               "arrays may hold only scalars: w[0]");
	refused_in_txn(t, "{\"chains\":[[{\"type\":\"n\",\"value\":\"p\"},{\"type\":\"l\",\"w\":[[2]]},{\"type\":\"n\",\"value\":\"q\"}]]}",
	               "arrays may hold only scalars: w[0]");
	refused_in_txn(t, "{\"meta\":{\"title\":\"x\",\"tags\":[{\"a\":1}]}}", "arrays may hold only scalars: meta.tags[0]");
	refused_in_txn(t, "{\"config\":{\"adapter\":{\"list\":[[1]]}}}", "arrays may hold only scalars: config.adapter.list[0]");
	CHECK(LG_E_BAD_ARG == t_ingest(t, "{\"config\":{\"roles\":{\"bob\":[[\"r\"]]}}}", 0)); /* roles keep their own validation */
	CHECK(0 == lg_graph_txn_error(t));
	CHECK_STR(render(t, lg_graph_get(t, "meta", 4, 0)), "{\"tags\":[\"b\"]}");

	/* a repeated key inside a record: the last value wins and nothing merges across the repeats */
	CHECK(0 == t_ingest(t, "{\"nodes\":[{\"type\":\"n\",\"value\":\"a\",\"c\":[\"y\"],\"o\":{\"p\":1},\"c\":[\"z\"],\"o\":{\"q\":2}}]}", 0));
	uint8_t *ty, *va;
	size_t tn, vn;
	CHECK(0 == lg_value_encode(NULL, "\"n\"", 3, &ty, &tn) && 0 == lg_value_encode(NULL, "\"a\"", 3, &va, &vn));
	lg_node_t *n = t_node_resolve(t, ty, tn, va, vn);
	CHECK(n);
	/* c merged with the earlier ["x"] once, o is the last o only */
	CHECK_STR(render(t, lg_graph_node_get(t, n, "c", 1, 0)), "[\"x\",\"z\"]");
	CHECK_STR(render(t, lg_graph_node_get(t, n, "o", 1, 0)), "{\"q\":2}");
	CHECK(0 == t_ingest(t, "{\"meta\":{\"title\":\"a\",\"title\":\"b\",\"k\":{\"x\":1,\"x\":2}}}", 0));
	CHECK_STR(render(t, lg_graph_get(t, "meta", 4, 0)), "{\"tags\":[\"b\"],\"title\":\"b\",\"k\":{\"x\":2}}");

	/* a key repeated at the top of a body, or an adapter named twice: the last wins, nothing merges across the repeats */
	CHECK(0 == t_ingest(t, "{\"meta\":{\"tags\":[\"x\"]},\"meta\":{\"tags\":[\"y\"]}}", 0));
	CHECK_STR(render(t, lg_graph_get(t, "meta", 4, 0)), "{\"tags\":[\"b\",\"y\"],\"title\":\"b\",\"k\":{\"x\":2}}");
	CHECK(0 == t_ingest(t, "{\"config\":{\"roles\":{\"u\":[\"a\"]},\"roles\":{\"u\":[\"b\"]},\"enabled\":false,\"enabled\":true}}", 0));
	CHECK_STR(render(t, lg_graph_get(t, "$roles", 6, 0)), "{\"u\":[\"b\"]}");
	CHECK_STR(render(t, lg_graph_get(t, "$enabled", 8, 0)), "true");
	CHECK(0 == t_ingest(t, "{\"adapters\":{\"A\":{\"query\":\"n()\",\"limit\":5},\"A\":{\"query\":\"n()\"}}}", 0));
	{
		lg_jbuf_t fb = { 0 };
		CHECK(0 == lg_flow_get(t, "A", INT64_MAX, &fb));
		lg_jbuf_byte(&fb, JSB_DOC_END);
		char *fj;
		size_t fjn;
		CHECK(!fb.err && 0 == lg_value_decode(NULL, fb.p, fb.n, &fj, &fjn));
		CHECK(strstr(fj, "\"limit\":200") && !strstr(fj, "\"limit\":5"));
		lg_mem_free(fj);
		free(fb.p);
	}
	lg_mem_free(n); lg_mem_free(ty); lg_mem_free(va);

	lg_graph_txn_abort(t);
	lg_graph_close(g);
	t_rmtree(dir);
}

/* ---- big arrays (the gallop/bisect paths) and every write entry point, against the reference merge on normalized input ---- */

typedef struct { char *p; size_t n, cap; } sb_t;

static void sb_add(sb_t *s, const char *t){
	size_t l = strlen(t);
	if(s->n + l + 1 > s->cap){
		s->cap = (s->n + l + 1) * 2;
		s->p = realloc(s->p, s->cap);
		CHECK(s->p);
	}
	memcpy(s->p + s->n, t, l + 1);
	s->n += l;
}

static void rand_elem(char *o, size_t cap){
	static const char *const nums[] = { "1", "1.0", "1e0", "2", "-3", "0.5", "10", "100.00", "0" };
	unsigned k = pick(12);
	if(k == 0) snprintf(o, cap, "null");
	else if(k == 1) snprintf(o, cap, "true");
	else if(k == 2) snprintf(o, cap, "false");
	else if(k == 3) snprintf(o, cap, "%s", nums[pick(9)]);
	else if(k == 4) snprintf(o, cap, "%u", pick(400));
	else if(k <= 6) snprintf(o, cap, "\"abcdefgh%u\"", pick(60));
	else if(k == 7) snprintf(o, cap, "\"\xc3\xa9t\xc3\xa9%u\"", pick(40));
	else if(k == 8) snprintf(o, cap, "\"%08x-%04x\"", (unsigned)rnd(), pick(65536));
	else if(k == 9) snprintf(o, cap, "\"%s\"", pick(2) ? "abcde" : "abcdef");
	else if(k == 10) snprintf(o, cap, "\"%.*s\"", (int)pick(7), "abcdefg");
	else snprintf(o, cap, "\"%u\"", pick(300));
}

static char *rand_arr(size_t n, char **reuse, size_t nreuse){
	sb_t s = { 0 };
	sb_add(&s, "[");
	for(size_t i = 0; i < n; i++){
		char e[64];
		if(nreuse && pick(3) == 0)
			snprintf(e, sizeof e, "%s", reuse[pick((unsigned)nreuse)]);
		else
			rand_elem(e, sizeof e);
		if(i)
			sb_add(&s, ",");
		sb_add(&s, e);
	}
	sb_add(&s, "]");
	return s.p;
}

static void enc(const char *json, uint8_t **b, size_t *n){
	CHECK(0 == lg_value_encode(NULL, json, strlen(json), b, n));
}

/* the reference merge (sorts everything) as JSON; old may be NULL */
static char *model_merge(const char *oldj, const char *addj){
	uint8_t *o = NULL, *a, *m;
	size_t on = 0, an, mn, jn;
	char *json;
	if(oldj)
		enc(oldj, &o, &on);
	enc(addj, &a, &an);
	CHECK(0 == old_value_merge(NULL, o, on, a, an, &m, &mn));
	CHECK(0 == lg_value_decode(NULL, m, mn, &json, &jn));
	char *r = malloc(jn + 1);
	CHECK(r);
	memcpy(r, json, jn);
	r[jn] = 0;
	lg_mem_free(json);
	lg_mem_free(m);
	lg_mem_free(o);
	lg_mem_free(a);
	return r;
}

static void same_merge(const char *oldj, const char *addj, const char *modelj){
	uint8_t *o, *a, *want, *got;
	size_t on, an, wn, gn;
	enc(oldj, &o, &on);
	enc(addj, &a, &an);
	enc(modelj, &want, &wn);
	CHECK(0 == lg_value_merge(NULL, o, on, a, an, &got, &gn));
	if(gn != wn || memcmp(got, want, gn)){
		fprintf(stderr, "big merge differs from the model\n old %.200s\n add %.200s\n", oldj, addj);
		exit(1);
	}
	lg_mem_free(o); lg_mem_free(a); lg_mem_free(want); lg_mem_free(got);
}

static void big_arrays(void){
	size_t cases = 0;
	for(unsigned it = 0; it < 400; it++){
		size_t on = pick(4) ? pick(2001) : pick(40), bn = pick(3) ? pick(300) : pick(4);
		char *raw = rand_arr(on, NULL, 0);
		char *old = model_merge(NULL, raw); /* sorted, deduplicated */
		/* reuse some of the old members in the batch to hit the equal-element paths */
		char *els[16];
		for(unsigned i = 0; i < 16; i++){
			els[i] = malloc(64);
			rand_elem(els[i], 64);
		}
		char *add = rand_arr(bn, els, 16);
		char *want = model_merge(old, add);
		same_merge(old, add, want);
		/* wrapped in objects: the existing key merges, a new key and a nested new key are normalized on first store */
		sb_t o2 = { 0 }, a2 = { 0 }, w2 = { 0 };
		char *adds = model_merge(NULL, add);
		sb_add(&o2, "{\"k\":"); sb_add(&o2, old); sb_add(&o2, ",\"j\":"); sb_add(&o2, old); sb_add(&o2, "}");
		sb_add(&a2, "{\"k\":"); sb_add(&a2, add); sb_add(&a2, ",\"n\":"); sb_add(&a2, add);
		sb_add(&a2, ",\"o\":{\"p\":"); sb_add(&a2, add); sb_add(&a2, "}}");
		sb_add(&w2, "{\"k\":"); sb_add(&w2, want); sb_add(&w2, ",\"j\":"); sb_add(&w2, old); sb_add(&w2, ",\"n\":"); sb_add(&w2, adds);
		sb_add(&w2, ",\"o\":{\"p\":"); sb_add(&w2, adds); sb_add(&w2, "}}");
		same_merge(o2.p, a2.p, w2.p);
		for(unsigned i = 0; i < 16; i++)
			free(els[i]);
		free(raw); free(old); free(add); free(want); free(adds); free(o2.p); free(a2.p); free(w2.p);
		cases++;
	}
	printf("big arrays: %zu cases ok\n", cases);
}

/* a random object of distinct keys k0..k79, values scalars, sorted sets or small objects (a stored value is canonical, and the
 * model leaves arrays under first-stored keys as received) */
static char *rand_obj(unsigned n){
	sb_t s = { 0 };
	unsigned char used[80] = { 0 };
	char buf[64];
	sb_add(&s, "{");
	for(unsigned i = 0, got = 0; i < n * 3 && got < n; i++){
		unsigned k = pick(80);
		if(used[k])
			continue;
		used[k] = 1;
		snprintf(buf, sizeof buf, "%s\"k%u\":", got++ ? "," : "", k);
		sb_add(&s, buf);
		switch(pick(4)){
		case 0: snprintf(buf, sizeof buf, "%u", pick(5)); sb_add(&s, buf); break;
		case 1: snprintf(buf, sizeof buf, "[%u,%u,%u]", pick(3), 3 + pick(3), 6 + pick(3)); sb_add(&s, buf); break; /* a sorted set */
		case 2: snprintf(buf, sizeof buf, "{\"x\":%u,\"y\":[%u]}", pick(3), pick(3)); sb_add(&s, buf); break;
		default: sb_add(&s, "null");
		}
	}
	sb_add(&s, "}");
	return s.p;
}

/* patches either side of the handful threshold against the reference merge */
static void mid_objects(void){
	for(unsigned it = 0; it < 2000; it++){
		unsigned on = pick(5) ? pick(70) : pick(6), bn = pick(5) ? pick(70) : pick(6);
		char *old = rand_obj(on), *add = rand_obj(bn);
		char *want = model_merge(old, add);
		same_merge(old, add, want);
		free(add); free(old); free(want);
	}
	puts("mid objects: 2000 cases ok");
}

/* an object of N members merged with a patch of N members: half the patch keys are stored ones (merged in place, the
 * stored order kept), half are new (appended in patch order). The alarm is the failure for a merge that rescans per member. */
static void big_objects(void){
	enum { N = 20000 };
	sb_t o = { 0 }, a = { 0 }, w = { 0 };
	char buf[64];
	sb_add(&o, "{");
	sb_add(&a, "{");
	sb_add(&w, "{");
	for(int i = 0; i < N; i++){
		snprintf(buf, sizeof buf, "%s\"k%d\":%d", i ? "," : "", i, i);
		sb_add(&o, buf);
	}
	for(int i = 0; i < N; i++){
		int stored = i % 2 == 0;
		snprintf(buf, sizeof buf, "%s\"%c%d\":[%d]", i ? "," : "", stored ? 'k' : 'n', stored ? (N - 1 - i) : i, i);
		sb_add(&a, buf);
	}
	for(int i = 0; i < N; i++){
		int patched = (N - 1 - i) % 2 == 0; /* stored key k<i> sits at patch position N-1-i */
		snprintf(buf, sizeof buf, "%s\"k%d\":", i ? "," : "", i);
		sb_add(&w, buf);
		if(patched){
			snprintf(buf, sizeof buf, "[%d]", N - 1 - i);
			sb_add(&w, buf);
		}else{
			snprintf(buf, sizeof buf, "%d", i);
			sb_add(&w, buf);
		}
	}
	for(int i = 1; i < N; i += 2){
		snprintf(buf, sizeof buf, ",\"n%d\":[%d]", i, i);
		sb_add(&w, buf);
	}
	sb_add(&o, "}");
	sb_add(&a, "}");
	sb_add(&w, "}");
	alarm(5);
	same_merge(o.p, a.p, w.p);
	alarm(0);
	free(o.p); free(a.p); free(w.p);
	puts("big objects: ok");
}

typedef enum { E_NODE, E_EDGE, E_CHAIN, E_META, E_CONFIG, E_KINDS } ekind;

static void entry_fuzz(void){
	char dir[] = "/tmp/lg-mergesets-XXXXXX", path[256];
	t_tmpdir(dir);
	snprintf(path, sizeof path, "%s/g.db", dir);
	lg_graph_t g = t_open(lg, path, LG_OPEN_CREATE, NULL);
	CHECK(g);
	lg_graph_txn_t t = t_begin(g, NULL, 0);
	CHECK(t);
	uint8_t *ty, *va_a, *va_b, *va_p, *va_q, *ety, *lty;
	size_t tn, an_, bn_, pn_, qn_, etn, ltn;
	enc("\"n\"", &ty, &tn); enc("\"a\"", &va_a, &an_); enc("\"b\"", &va_b, &bn_);
	enc("\"p\"", &va_p, &pn_); enc("\"q\"", &va_q, &qn_); enc("\"e\"", &ety, &etn); enc("\"l\"", &lty, &ltn);
	char *M[E_KINDS] = { 0 }, *X[E_KINDS] = { 0 };
	for(unsigned round = 0; round < 40; round++){
		for(int k = 0; k < E_KINDS; k++){
			char *A = rand_arr(pick(25), NULL, 0);
			sb_t val = { 0 }, body = { 0 };
			sb_add(&val, "{\"s\":"); sb_add(&val, A); sb_add(&val, ",\"o\":{\"p\":"); sb_add(&val, A); sb_add(&val, "}");
			if(round){
				sb_add(&val, ",\"x\":{\"y\":"); sb_add(&val, A); sb_add(&val, "}");
			}
			sb_add(&val, "}");
			char *nm = model_merge(M[k], A), *nx = round ? model_merge(X[k], A) : NULL;
			free(M[k]); free(X[k]);
			M[k] = nm; X[k] = nx;
			switch(k){
			case E_NODE:
				sb_add(&body, "{\"nodes\":[{\"type\":\"n\",\"value\":\"a\",\"v\":"); sb_add(&body, val.p); sb_add(&body, "}]}");
				break;
			case E_EDGE:
				sb_add(&body, "{\"edges\":[{\"type\":\"e\",\"$src\":{\"type\":\"n\",\"value\":\"a\"},\"$tgt\":{\"type\":\"n\",\"value\":\"b\"},\"v\":");
				sb_add(&body, val.p); sb_add(&body, "}]}");
				break;
			case E_CHAIN:
				sb_add(&body, "{\"chains\":[[{\"type\":\"n\",\"value\":\"p\"},{\"type\":\"l\",\"v\":"); sb_add(&body, val.p);
				sb_add(&body, "},{\"type\":\"n\",\"value\":\"q\"}]]}");
				break;
			case E_META:
				sb_add(&body, "{\"meta\":{\"v\":"); sb_add(&body, val.p); sb_add(&body, "}}");
				break;
			default:
				sb_add(&body, "{\"config\":{\"v\":"); sb_add(&body, val.p); sb_add(&body, "}}");
			}
			CHECK(0 == t_ingest(t, body.p, k == E_NODE && round == 0));
			sb_t want = { 0 };
			sb_add(&want, "{\"s\":"); sb_add(&want, M[k]); sb_add(&want, ",\"o\":{\"p\":"); sb_add(&want, M[k]); sb_add(&want, "}");
			if(X[k]){
				sb_add(&want, ",\"x\":{\"y\":"); sb_add(&want, X[k]); sb_add(&want, "}");
			}
			sb_add(&want, "}");
			sb_t full = { 0 };
			if(k >= E_META){
				sb_add(&full, "{\"v\":"); sb_add(&full, want.p); sb_add(&full, "}");
			}else{
				sb_add(&full, want.p);
			}
			const char *got;
			if(k == E_NODE){
				lg_node_t *n = t_node_resolve(t, ty, tn, va_a, an_);
				CHECK(n);
				got = render(t, lg_graph_node_get(t, n, "v", 1, 0));
				lg_mem_free(n);
			}else if(k == E_EDGE || k == E_CHAIN){
				lg_node_t *s = t_node_resolve(t, ty, tn, k == E_EDGE ? va_a : va_p, k == E_EDGE ? an_ : pn_);
				lg_node_t *d = t_node_resolve(t, ty, tn, k == E_EDGE ? va_b : va_q, k == E_EDGE ? bn_ : qn_);
				CHECK(s && d);
				lg_edge_t *e = k == E_EDGE ? t_edge_resolve(t, s, d, ety, etn, NULL, 0)
				                       : t_edge_resolve(t, s, d, lty, ltn, NULL, 0);
				CHECK(e);
				got = render(t, lg_graph_edge_get(t, e, "v", 1, 0));
				lg_mem_free(e); lg_mem_free(s); lg_mem_free(d);
			}else if(k == E_META){
				got = render(t, lg_graph_get(t, "meta", 4, 0));
			}else{
				got = render(t, lg_graph_get(t, "$config", 7, 0));
			}
			if(strcmp(got, full.p)){
				fprintf(stderr, "entry %d round %u: stored value is not the sorted merge\n got  %.300s\n want %.300s\n", k, round, got, full.p);
				exit(1);
			}
			free(A); free(val.p); free(body.p); free(want.p); free(full.p);
		}
	}
	for(int k = 0; k < E_KINDS; k++){
		free(M[k]); free(X[k]);
	}
	lg_mem_free(ty); lg_mem_free(va_a); lg_mem_free(va_b); lg_mem_free(va_p); lg_mem_free(va_q); lg_mem_free(ety); lg_mem_free(lty);
	lg_graph_txn_abort(t);
	lg_graph_close(g);
	t_rmtree(dir);
	puts("entry points: unsorted input stored sorted and deduplicated at node, edge, chain, meta and config");
}

int main(void){
	lg = lg_new();
	CHECK(lg);
	unit();
	damaged();
	compaction();
	entry_points();
	big_arrays();
	big_objects();
	mid_objects();
	entry_fuzz();
	const char *e = getenv("MERGESETS_N");
	differential(e ? (size_t)strtoull(e, NULL, 10) : 100000);
	diff_roundtrip(e ? (size_t)strtoull(e, NULL, 10) : 100000);
	lg_free(lg);
	puts("ok");
	return 0;
}
