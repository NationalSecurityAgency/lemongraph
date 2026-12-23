/* LGQL operator matrix (including the ? ! and @ set markers, and !key absence, on array properties): every test operator against every value kind, on node and edge properties at the root of the
 * property, nested one and two levels down (first, middle and last member of the object, so what follows the value in
 * the stored document varies), and on key fields; each query is run in full and as a stream, and compared with an
 * independent oracle that evaluates the documented semantics (docs/LGQL.md, "Tests") over a table of values. */
#include <fcntl.h>
#include <ctype.h>
#include <stdio.h>
#include <strings.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#include "jsb.h"
#include "idhelp.h"
#include "lg.h"
#include "graph_int.h"
#include "value.h"
#include "lgql_int.h"

#include "check.h"
#include "opnhelp.h"
#include "shard.h"
#include "tmphelp.h"

typedef enum { K_STR, K_NUM, K_BOOL, K_NULL, K_ARR, K_OBJ } kind_t;

/* json is what is stored, q the same value as a query literal; rank orders numbers (equal rank = equal value) */
typedef struct { const char *json, *q; kind_t k; const char *s; int rank, b; } val_t;

static const val_t V[] = {
	{ "\"red\"", "'red'", K_STR, "red", 0, 0 }, { "\"green\"", "'green'", K_STR, "green", 0, 0 },
	{ "\"\"", "''", K_STR, "", 0, 0 }, { "\"10\"", "'10'", K_STR, "10", 0, 0 },
	{ "\"listed\"", "'listed'", K_STR, "listed", 0, 0 }, { "\"Red\"", "'Red'", K_STR, "Red", 0, 0 },
	{ "\"listedx\"", "'listedx'", K_STR, "listedx", 0, 0 }, { "\"zzz\"", "'zzz'", K_STR, "zzz", 0, 0 },
	{ "-3", "-3", K_NUM, NULL, 10, 0 }, { "0", "0", K_NUM, NULL, 20, 0 }, { "-0", "-0", K_NUM, NULL, 20, 0 },
	{ "0e5", "0e5", K_NUM, NULL, 20, 0 }, { "0.5", "0.5", K_NUM, NULL, 30, 0 }, { "5e-1", "5e-1", K_NUM, NULL, 30, 0 },
	{ "1", "1", K_NUM, NULL, 40, 0 }, { "1.0", "1.0", K_NUM, NULL, 40, 0 }, { "1e0", "1e0", K_NUM, NULL, 40, 0 },
	{ "1.00000000000000000000001", "1.00000000000000000000001", K_NUM, NULL, 41, 0 },
	{ "100", "100", K_NUM, NULL, 50, 0 }, { "1e2", "1e2", K_NUM, NULL, 50, 0 },
	{ "12345678901234567890123", "12345678901234567890123", K_NUM, NULL, 60, 0 },
	{ "12345678901234567890124", "12345678901234567890124", K_NUM, NULL, 61, 0 },
	{ "123456789012345678901230e-1", "123456789012345678901230e-1", K_NUM, NULL, 60, 0 },
	{ "true", "true", K_BOOL, NULL, 0, 1 }, { "false", "false", K_BOOL, NULL, 0, 0 },
	{ "null", "null", K_NULL, NULL, 0, 0 },
	{ "[]", NULL, K_ARR, NULL, 0, 0 }, { "[\"red\"]", NULL, K_ARR, NULL, 0, 0 },
	{ "[\"red\",\"green\"]", NULL, K_ARR, NULL, 0, 0 }, { "[1]", NULL, K_ARR, NULL, 0, 0 },
	{ "[null]", NULL, K_ARR, NULL, 0, 0 },
	{ "{}", NULL, K_OBJ, NULL, 0, 0 }, { "{\"x\":1}", NULL, K_OBJ, NULL, 0, 0 },
	/* arrays: sets, an unsorted one with a duplicate, numbers spelled differently, mixed kinds, nested (members: AM below) */
	{ "[\"green\",\"red\"]", NULL, K_ARR, NULL, 0, 0 },
	{ "[\"red\",\"green\",\"red\"]", NULL, K_ARR, NULL, 0, 0 },
	{ "[\"Red\",\"listed\"]", NULL, K_ARR, NULL, 0, 0 },
	{ "[\"red\",\"listed\",\"zzz\"]", NULL, K_ARR, NULL, 0, 0 },
	{ "[\"10\"]", NULL, K_ARR, NULL, 0, 0 },
	{ "[\"\"]", NULL, K_ARR, NULL, 0, 0 },
	{ "[1.0]", NULL, K_ARR, NULL, 0, 0 },
	{ "[1,100]", NULL, K_ARR, NULL, 0, 0 },
	{ "[-3,0.5]", NULL, K_ARR, NULL, 0, 0 },
	{ "[0e5,\"red\",true]", NULL, K_ARR, NULL, 0, 0 },
	{ "[true,false]", NULL, K_ARR, NULL, 0, 0 },
	{ "[null,\"red\"]", NULL, K_ARR, NULL, 0, 0 },
	{ "[1.00000000000000000000001]", NULL, K_ARR, NULL, 0, 0 },
	{ "[12345678901234567890123,\"zzz\"]", NULL, K_ARR, NULL, 0, 0 },
	{ "[[1]]", NULL, K_ARR, NULL, 0, 0 },
	{ "[{\"x\":1}]", NULL, K_ARR, NULL, 0, 0 },
	{ "[\"red\",1,{\"x\":1}]", NULL, K_ARR, NULL, 0, 0 },
	/* more canonical ones (sorted, no duplicates) and two that are not */
	{ "[\"listed\",\"red\",\"zzz\"]", NULL, K_ARR, NULL, 0, 0 },
	{ "[false,true]", NULL, K_ARR, NULL, 0, 0 },
	{ "[null,1,\"red\"]", NULL, K_ARR, NULL, 0, 0 },
	{ "[1,1.0]", NULL, K_ARR, NULL, 0, 0 },
	{ "[\"red\",\"red\"]", NULL, K_ARR, NULL, 0, 0 },
};
#define NV (sizeof V / sizeof *V)
/* members of the arrays above: json texts of values in V, joined by | */
static const struct { const char *json, *mem; } AM[] = {
	{ "[]", "" }, { "[\"red\"]", "\"red\"" },
	{ "[\"red\",\"green\"]", "\"red\"|\"green\"" }, { "[1]", "1" }, { "[null]", "null" },
	{ "[\"green\",\"red\"]", "\"green\"|\"red\"" },
	{ "[\"red\",\"green\",\"red\"]", "\"red\"|\"green\"|\"red\"" },
	{ "[\"Red\",\"listed\"]", "\"Red\"|\"listed\"" },
	{ "[\"red\",\"listed\",\"zzz\"]", "\"red\"|\"listed\"|\"zzz\"" },
	{ "[\"10\"]", "\"10\"" },
	{ "[\"\"]", "\"\"" },
	{ "[1.0]", "1.0" },
	{ "[1,100]", "1|100" },
	{ "[-3,0.5]", "-3|0.5" },
	{ "[0e5,\"red\",true]", "0e5|\"red\"|true" },
	{ "[true,false]", "true|false" },
	{ "[null,\"red\"]", "null|\"red\"" },
	{ "[1.00000000000000000000001]", "1.00000000000000000000001" },
	{ "[12345678901234567890123,\"zzz\"]", "12345678901234567890123|\"zzz\"" },
	{ "[[1]]", "[1]" },
	{ "[{\"x\":1}]", "{\"x\":1}" },
	{ "[\"red\",1,{\"x\":1}]", "\"red\"|1|{\"x\":1}" },
	{ "[\"listed\",\"red\",\"zzz\"]", "\"listed\"|\"red\"|\"zzz\"" },
	{ "[false,true]", "false|true" },
	{ "[null,1,\"red\"]", "null|1|\"red\"" },
	{ "[1,1.0]", "1|1.0" },
	{ "[\"red\",\"red\"]", "\"red\"|\"red\"" },
};

/* query-side literals that are not stored values */
static const val_t L_EXTRA[] = {
	{ NULL, "'nomatch'", K_STR, "nomatch", 0, 0 }, { NULL, "'gree'", K_STR, "gree", 0, 0 },
	{ NULL, "'redd'", K_STR, "redd", 0, 0 }, { NULL, "2", K_NUM, NULL, 45, 0 },
	{ NULL, "1.0000000000000000000001", K_NUM, NULL, 42, 0 },
	{ NULL, "12345678901234567890122", K_NUM, NULL, 59, 0 },
};
#define NLX (sizeof L_EXTRA / sizeof *L_EXTRA)

/* members of each array value in V, resolved from AM at startup */
static const val_t *MEM[NV][5];
static int NMEM[NV];

static size_t find_val(const char *json, size_t n){
	for(size_t k = 0; k < NV; k++)
		if(V[k].json && strlen(V[k].json) == n && !memcmp(V[k].json, json, n))
			return k;
	fprintf(stderr, "no V entry for %.*s\n", (int)n, json);
	CHECK(0);
	return 0;
}

static void resolve_members(void){
	for(size_t a = 0; a < sizeof AM / sizeof *AM; a++){
		size_t i = find_val(AM[a].json, strlen(AM[a].json));
		for(const char *p = AM[a].mem; *p;){
			const char *e = strchr(p, '|');
			size_t n = e ? (size_t)(e - p) : strlen(p);
			CHECK(NMEM[i] < 5);
			MEM[i][NMEM[i]++] = &V[find_val(p, n)];
			p += n + (e ? 1 : 0);
		}
	}
}

static int scalar(const val_t *v){ return v->k != K_ARR && v->k != K_OBJ; }

static int eq1(const val_t *v, const val_t *l){
	if(v->k != l->k)
		return 0;
	switch(v->k){
	case K_STR: return !strcmp(v->s, l->s);
	case K_NUM: return v->rank == l->rank;
	case K_BOOL: return v->b == l->b;
	case K_NULL: return 1;
	default: return 0;
	}
}

typedef enum { O_EXISTS, O_ANY, O_EQ, O_NE, O_LT, O_LE, O_GT, O_GE, O_TYPE, O_NTYPE, O_RE, O_NRE } op_t;

typedef struct {
	op_t op;
	int mark;                   /* 0 none, 1 ?, 2 !, 3 *, 4 @ */
	char txt[256];              /* what follows the key in the query */
	const val_t *lit[4];
	int nlit;
	kind_t tk[5];               /* type names (kinds; K_NULL never listed) */
	int ntk;
	int re[3];
	int nre;
} sub_t;

typedef struct { sub_t s[2]; int n; } tst_t;

static const char *TYPENAME[] = { "string", "number", "boolean", NULL, "array", "object" };

/* hand-written matchers for the patterns used below (search semantics, so unanchored ones look anywhere) */
enum { R_CARET_R, R_E, R_EMPTY, R_DIGITS, R_LS, R_DOT, R_RG, R_REDI, R_XSTAR, R_DEND, R_CARET_Z };
static int re_match(int id, const char *s){
	size_t n = strlen(s);
	switch(id){
	case R_CARET_R: return s[0] == 'r';
	case R_E: return strchr(s, 'e') != NULL;
	case R_EMPTY: return n == 0;
	case R_DIGITS: if(!n) return 0; for(size_t i = 0; i < n; i++) if(!isdigit((unsigned char)s[i])) return 0; return 1;
	case R_LS: for(size_t i = 0; i + 2 < n; i++) if(s[i] == 'l' && s[i + 2] == 's') return 1; return 0;
	case R_DOT: return n > 0;
	case R_RG: return !strcmp(s, "red") || !strcmp(s, "green");
	case R_REDI: for(size_t i = 0; i + 3 <= n; i++) if(!strncasecmp(s + i, "red", 3)) return 1; return 0;
	case R_XSTAR: return 1;
	case R_DEND: return n && s[n - 1] == 'd';
	case R_CARET_Z: return s[0] == 'z';
	}
	return 0;
}

/* v == NULL: the path does not resolve */
static int val_holds(const sub_t *s, const val_t *v){
	if(!v)
		return 0;
	switch(s->op){
	case O_EXISTS:
	case O_ANY:
		return 1;
	case O_EQ:
	case O_NE: {
		int eq = 0;
		if(scalar(v))
			for(int i = 0; i < s->nlit; i++)
				eq |= eq1(v, s->lit[i]);
		return s->op == O_EQ ? eq : !eq;
	}
	case O_LT: case O_LE: case O_GT: case O_GE: {
		const val_t *l = s->lit[0];
		if(v->k != l->k || (v->k != K_NUM && v->k != K_STR))
			return 0;
		int c = v->k == K_NUM ? (v->rank > l->rank) - (v->rank < l->rank) : (strcmp(v->s, l->s) > 0) - (strcmp(v->s, l->s) < 0);
		return s->op == O_LT ? c < 0 : s->op == O_LE ? c <= 0 : s->op == O_GT ? c > 0 : c >= 0;
	}
	case O_TYPE:
	case O_NTYPE: {
		int in = 0;
		for(int i = 0; i < s->ntk; i++)
			in |= v->k == s->tk[i];
		return s->op == O_TYPE ? in : !in;
	}
	case O_RE:
	case O_NRE: {
		int hit = 0;
		if(v->k == K_STR)
			for(int i = 0; i < s->nre; i++)
				hit |= re_match(s->re[i], v->s);
		return s->op == O_RE ? hit : !hit;
	}
	}
	return 0;
}

/* value order of the literals (null < false < true < numbers < strings) */
static int lit_cmp(const void *pa, const void *pb){
	const val_t *a = *(const val_t *const *)pa, *b = *(const val_t *const *)pb;
	int ra = a->k == K_NULL ? 0 : a->k == K_BOOL ? 1 + a->b : a->k == K_NUM ? 3 : 4;
	int rb = b->k == K_NULL ? 0 : b->k == K_BOOL ? 1 + b->b : b->k == K_NUM ? 3 : 4;
	if(ra != rb)
		return (ra > rb) - (ra < rb);
	if(ra == 3)
		return (a->rank > b->rank) - (a->rank < b->rank);
	return ra == 4 ? strcmp(a->s, b->s) : 0;
}

/* @=: the stored members, in stored order, are the literals in value order (for canonical stored arrays that is set
 * equality; the others are not stored by public paths, and the engine compares them positionally, as this does) */
static int set_eq(const sub_t *s, int i){
	const val_t *sorted[4];
	memcpy(sorted, s->lit, sizeof sorted);
	int nl = 0;
	qsort(sorted, (size_t)s->nlit, sizeof *sorted, lit_cmp);
	for(int k = 0; k < s->nlit; k++)
		if(!nl || lit_cmp(&sorted[nl - 1], &sorted[k]))
			sorted[nl++] = sorted[k];
	if(NMEM[i] != nl)
		return 0;
	for(int j = 0; j < nl; j++)
		if(!scalar(MEM[i][j]) || !eq1(MEM[i][j], sorted[j]))
			return 0;
	return 1;
}

static int canonical(int i){
	for(int j = 0; j < NMEM[i]; j++)
		if(!scalar(MEM[i][j]) || (j && lit_cmp(&MEM[i][j - 1], &MEM[i][j]) >= 0))
			return 0;
	return 1;
}

/* @ with < <= > >=: set relations between the stored members and the distinct literals (equal by value, so 1 and 1.0 are
 * one). Brute force for a canonical stored array. The others are not stored by public paths; the engine walks the two
 * sorted sequences once, so for those this mirrors that walk (a member out of order or repeated counts as outside) */
static int set_rel(const sub_t *s, int i){
	const val_t *L[4];
	int nl = 0, subset = 1, superset = 1;
	memcpy(L, s->lit, sizeof L);
	qsort(L, (size_t)s->nlit, sizeof *L, lit_cmp);
	for(int k = 0; k < s->nlit; k++)
		if(!nl || lit_cmp(&L[nl - 1], &L[k]))
			L[nl++] = L[k];
	if(canonical(i)){
		for(int j = 0; j < NMEM[i]; j++){
			int in = 0;
			for(int k = 0; k < nl; k++)
				in |= eq1(MEM[i][j], L[k]);
			subset &= in;
		}
		for(int k = 0; k < nl; k++){
			int in = 0;
			for(int j = 0; j < NMEM[i]; j++)
				in |= eq1(MEM[i][j], L[k]);
			superset &= in;
		}
	}else{
		int at = 0, hit = 0, extra = 0;
		for(int j = 0; j < NMEM[i]; j++){
			int c = 1;
			if(!scalar(MEM[i][j])){
				extra++;
				continue;
			}
			while(at < nl && (c = lit_cmp(&MEM[i][j], &L[at])) > 0)
				at++;
			if(at < nl && !c){
				hit++;
				at++;
			}else
				extra++;
		}
		subset = !extra;
		superset = hit == nl;
	}
	return s->op == O_LE ? subset : s->op == O_LT ? subset && !superset : s->op == O_GE ? superset : superset && !subset;
}

static int any_member(const sub_t *s, int i){
	int any = 0;
	for(int j = 0; j < NMEM[i]; j++)
		any |= val_holds(s, MEM[i][j]);
	return any;
}

/* a set marker: only an array holds. ? wants a member that passes the test, ! wants none, @ wants the whole set equal or
 * related (the stored members come from the table). "!" with no
 * operator is not a marker: the property is absent (v is NULL), the negation of the bare key */
static int sub_holds(const sub_t *s, const val_t *v){
	if(s->mark == 2 && s->op == O_EXISTS)
		return !v;
	if(!s->mark)
		return val_holds(s, v);
	if(!v || v->k != K_ARR)
		return 0;
	int i = (int)(v - V), any = 0;
	if(s->mark == 3 && s->op >= O_LT && s->op <= O_GE)
		return set_rel(s, i);
	if(s->mark == 3){
		int eq = set_eq(s, i);
		return s->op == O_EQ ? eq : !eq;
	}
	if(s->op == O_EXISTS || s->op == O_ANY)
		any = NMEM[i] > 0;
	else
		any = any_member(s, i);
	return s->mark == 1 ? any : !any;
}

static int tst_holds(const tst_t *t, const val_t *v){
	for(int i = 0; i < t->n; i++)
		if(!sub_holds(&t->s[i], v))
			return 0;
	return 1;
}

static int tst_has_any(const tst_t *t){
	for(int i = 0; i < t->n; i++)
		if(t->s[i].op == O_ANY)
			return 1;
	return 0;
}

/* ------------------------------------------------------------------ test generation */

#define MAXT 2048
static tst_t *T;
static int nT;

static tst_t *newt(int mark, op_t op, const char *fmt, ...) __attribute__((format(printf, 3, 4)));
#include <stdarg.h>
static tst_t *newt(int mark, op_t op, const char *fmt, ...){
	static tst_t scratch;
	int skip = mark == 3 && op != O_EQ && op != O_NE && (op < O_LT || op > O_GE);
	CHECK(nT < MAXT);
	tst_t *t = skip ? &scratch : &T[nT++];
	memset(t, 0, sizeof *t);
	t->n = 1;
	t->s[0].op = op;
	t->s[0].mark = mark;
	va_list ap;
	va_start(ap, fmt);
	vsnprintf(t->s[0].txt, sizeof t->s[0].txt, fmt, ap);
	va_end(ap);
	return t;
}

static const val_t *LITS[NV + NLX];
static int nlits;

static void add_re(tst_t *t, int id){
	sub_t *s = &t->s[0];
	CHECK(s->nre < 3);
	s->re[s->nre++] = id;
}

/* every operator against every literal, under one marker (0: none) */
static void gen_ops(int mark){
	newt(mark, O_EXISTS, "%s", "");
	newt(mark, O_ANY, "=*");
	for(int i = 0; i < nlits; i++){
		tst_t *t = newt(mark, O_EQ, "=%s", LITS[i]->q);
		t->s[0].lit[t->s[0].nlit++] = LITS[i];
		t = newt(mark, O_NE, "!=%s", LITS[i]->q);
		t->s[0].lit[t->s[0].nlit++] = LITS[i];
		if(mark == 3 || LITS[i]->k == K_NUM || LITS[i]->k == K_STR){
			static const char *const ops[] = { "<", "<=", ">", ">=" };
			for(int o = 0; o < 4; o++){
				t = newt(mark, O_LT + o, "%s%s", ops[o], LITS[i]->q);
				t->s[0].lit[t->s[0].nlit++] = LITS[i];
			}
		}
	}
	/* lists: IN and NOT IN */
	static const char *const lists[][4] = {
		{ "'red'", "'green'" }, { "1", "'red'", "true" }, { "null" }, { "1.0", "100", "0" }, { "false", "null", "''" },
		{ "'red'", "'green'", "'red'" }, { "1", "1.0" }, { "'red'", "1", "null", "true" }, { NULL },
	};
	for(size_t l = 0; l < sizeof lists / sizeof *lists; l++){
		char body[128] = "";
		const val_t *vs[4];
		int n = 0;
		for(; n < 4 && lists[l][n]; n++){
			strcat(strcat(body, n ? "," : ""), lists[l][n]);
			for(int i = 0; i < nlits; i++)
				if(!strcmp(LITS[i]->q, lists[l][n]))
					vs[n] = LITS[i];
		}
		if(!n && mark && mark != 3)
			continue; /* an empty list is the empty set under @, and a compile error under the other markers */
		for(int ne = 0; ne < 2; ne++){
			tst_t *t = newt(mark, ne ? O_NE : O_EQ, "%s[%s]", ne ? "!=" : "=", body);
			for(int i = 0; i < n; i++)
				t->s[0].lit[t->s[0].nlit++] = vs[i];
		}
		for(int o = 0; mark == 3 && o < 4; o++){
			static const char *const ops[] = { "<", "<=", ">", ">=" };
			tst_t *t = newt(mark, O_LT + o, "%s[%s]", ops[o], body);
			for(int i = 0; i < n; i++)
				t->s[0].lit[t->s[0].nlit++] = vs[i];
		}
	}
	/* type tests */
	static const kind_t tk[] = { K_STR, K_NUM, K_BOOL, K_ARR, K_OBJ };
	for(int i = 0; i < 5; i++)
		for(int neg = 0; neg < 2; neg++){
			tst_t *t = newt(mark, neg ? O_NTYPE : O_TYPE, "%s%s", neg ? "!:" : ":", TYPENAME[tk[i]]);
			t->s[0].tk[t->s[0].ntk++] = tk[i];
		}
	for(int neg = 0; neg < 2; neg++){
		tst_t *t = newt(mark, neg ? O_NTYPE : O_TYPE, "%s[string,number]", neg ? "!:" : ":");
		t->s[0].tk[t->s[0].ntk++] = K_STR;
		t->s[0].tk[t->s[0].ntk++] = K_NUM;
	}
	/* regexes (patterns that mean the same to POSIX ERE on ASCII subjects) */
	static const struct { const char *re, *flags; } res[] = {
		{ "^r", "" }, { "e", "" }, { "^$", "" }, { "^[0-9]+$", "" }, { "l.s", "" }, { ".", "" }, { "^(red|green)$", "" },
		{ "red", "i" }, { "x*", "" }, { "d$", "" },
	};
	for(size_t i = 0; i < sizeof res / sizeof *res; i++)
		for(int neg = 0; neg < 2; neg++){
			tst_t *t = newt(mark, neg ? O_NRE : O_RE, "%s/%s/%s", neg ? "!~" : "~", res[i].re, res[i].flags);
			add_re(t, (int)i);
		}
	for(int neg = 0; neg < 2; neg++){
		tst_t *t = newt(mark, neg ? O_NRE : O_RE, "%s[/^r/,/^z/]", neg ? "!~" : "~");
		add_re(t, R_CARET_R);
		add_re(t, R_CARET_Z);
	}
}

/* two tests on one element: built from the already generated singles with the same marker and text */
static void gen_pairs(void){
	static const struct { int ma; const char *a; int mb; const char *b; } pairs[] = {
		{ 0, ">=1", 0, "<=100" }, { 0, "!='red'", 0, "~/e/" }, { 0, ":number", 0, "!=1" }, { 0, ">'green'", 0, "<'zzz'" },
		{ 0, "=*", 0, "!=null" }, { 0, "!:array", 0, "!:object" },
		/* two markers (or a marker and a plain test) on the same property: "contains both", "contains one, not the other" */
		{ 1, "='red'", 1, "='green'" }, { 1, "='red'", 2, "='green'" }, { 2, "='red'", 2, "='green'" },
		{ 1, "=1", 1, "=100" }, { 1, "", 2, "='red'" }, { 1, ":string", 1, ":number" }, { 1, "!='red'", 2, "!='red'" },
		{ 1, "='red'", 0, ":array" }, { 2, "='red'", 0, "=*" }, { 0, "!=null", 1, "=*" }, { 2, "=*", 0, "" },
		{ 1, "='red'", 1, ":number" }, { 1, "='red'", 3, "!='red'" }, { 3, "=['red','green']", 1, "='red'" },
		{ 3, "!='red'", 2, "='green'" }, { 1, "=1", 0, ":array" }, { 3, "<=['red','green']", 3, ">=['red','green']" },
	};
	for(size_t i = 0; i < sizeof pairs / sizeof *pairs; i++){
		tst_t *a = NULL, *b = NULL;
		int n = nT;
		for(int k = 0; k < n; k++){
			if(T[k].n != 1)
				continue;
			if(T[k].s[0].mark == pairs[i].ma && !strcmp(T[k].s[0].txt, pairs[i].a))
				a = &T[k];
			if(T[k].s[0].mark == pairs[i].mb && !strcmp(T[k].s[0].txt, pairs[i].b))
				b = &T[k];
		}
		CHECK(a && b);
		CHECK(nT < MAXT);
		tst_t *t = &T[nT++];
		memset(t, 0, sizeof *t);
		t->n = 2;
		t->s[0] = a->s[0];
		t->s[1] = b->s[0];
	}
}

static void gen_tests(void){
	for(size_t i = 0; i < NV; i++)
		if(V[i].q)
			LITS[nlits++] = &V[i];
	for(size_t i = 0; i < NLX; i++)
		LITS[nlits++] = &L_EXTRA[i];
	gen_ops(0);
	gen_ops(1);
	gen_ops(2);
	gen_ops(3);
	gen_pairs();
}

/* ------------------------------------------------------------------ entities */

typedef enum { PID_NONE = -1, PID_P = 0, PID_OP = 1, PID_ODP = 2, PID_KEY = 3 } pid_t_;

typedef enum { PL_ROOT, PL_FIRST, PL_MID, PL_LAST, PL_DEEP, PL_KEY, PL_ODD } place_t;

typedef struct {
	char name[48];
	int is_edge;
	place_t place;
	pid_t_ pid;
	const val_t *vt, *nvt;     /* value at creation; value after the update (NULL: not updated) */
	uint64_t id;
} ent_t;

#define MAXE 1024
static ent_t E_[MAXE];
static int nE;

static const val_t KSV[] = {
	{ NULL, NULL, K_STR, "red", 0, 0 }, { NULL, NULL, K_STR, "green", 0, 0 }, { NULL, NULL, K_STR, "", 0, 0 },
	{ NULL, NULL, K_STR, "10", 0, 0 }, { NULL, NULL, K_STR, "listed", 0, 0 }, { NULL, NULL, K_STR, "Red", 0, 0 },
	{ NULL, NULL, K_STR, "listedx", 0, 0 }, { NULL, NULL, K_STR, "zzz", 0, 0 },
};

static void props_for(char *out, size_t cap, place_t pl, const char *json){
	switch(pl){
	case PL_ROOT: snprintf(out, cap, "p=%s;", json); break;
	case PL_FIRST: snprintf(out, cap, "o={\"p\":%s,\"a\":1};", json); break;
	case PL_MID: snprintf(out, cap, "o={\"a\":1,\"p\":%s,\"z\":\"after\"};", json); break;
	case PL_LAST: snprintf(out, cap, "o={\"a\":1,\"p\":%s};", json); break;
	case PL_DEEP: snprintf(out, cap, "o={\"d\":{\"p\":%s,\"q\":2},\"e\":3};", json); break;
	default: out[0] = 0;
	}
}

static pid_t_ pid_of(place_t pl){
	return pl == PL_ROOT ? PID_P : pl == PL_DEEP ? PID_ODP : pl == PL_KEY ? PID_KEY : PID_OP;
}

/* Stores the encoded bytes as given (the txns opt out of the canonical-array check): the oracle deliberately keeps unsorted
 * arrays and nested containers to cross-check the matcher against data the normalizing setters would refuse. */
static void setprops(lg_graph_txn_t t, lg_entry_t *e, int is_edge, const char *props){
	for(const char *p = props; p && *p;){
		const char *eq = strchr(p, '='), *end = strstr(eq, ";");
		/* the value may contain ';'-free JSON only: find the end of this assignment as the last ';' before the next key */
		CHECK(eq && end);
		uint8_t *b;
		size_t bn;
		CHECK(0 == lg_value_encode(NULL, eq + 1, (size_t)(end - eq - 1), &b, &bn));
		lg_prop_t *pr = is_edge ? lg_graph_edge_set(t, (lg_edge_t *)e, (void *)p, (size_t)(eq - p), b, bn)
		                    : lg_graph_node_set(t, (lg_node_t *)e, (void *)p, (size_t)(eq - p), b, bn);
		lg_mem_free(b);
		CHECK(pr);
		lg_mem_free(pr);
		p = end + 1;
	}
}

static lg_node_t *mknode(lg_graph_txn_t t, const char *type, const char *val){
	char tb[64], vb[96];
	lg_node_t *n = t_node_resolve(t, tb, t_str_doc(tb, type), vb, t_str_doc(vb, val));
	CHECK(n);
	return n;
}

static lg_edge_t *mkedge(lg_graph_txn_t t, lg_node_t *a, lg_node_t *b, const char *type, const char *val){
	char tb[96], vb[96];
	lg_edge_t *e = t_edge_resolve(t, a, b, tb, t_str_doc(tb, type), vb, t_str_doc(vb, val));
	CHECK(e);
	return e;
}

static void add_ent(lg_graph_txn_t t, lg_node_t *a, lg_node_t *b, int is_edge, place_t pl, const val_t *vt, const char *props, const char *tag, int idx){
	CHECK(nE < MAXE);
	ent_t *en = &E_[nE++];
	memset(en, 0, sizeof *en);
	en->is_edge = is_edge;
	en->place = pl;
	en->pid = vt ? pid_of(pl) : PID_NONE;
	en->vt = vt;
	snprintf(en->name, sizeof en->name, "%c%s%d", is_edge ? 'e' : 'n', tag, idx);
	lg_entry_t *e;
	if(is_edge)
		e = (lg_entry_t *)mkedge(t, a, b, en->name, "");
	else
		e = (lg_entry_t *)mknode(t, "t", en->name);
	setprops(t, e, is_edge, props);
	en->id = e->id;
	lg_mem_free(e);
}

static void build(lg_graph_txn_t t){
	lg_node_t *a = mknode(t, "hub", "src"), *b = mknode(t, "hub", "tgt");
	/* the edges' endpoints have no property at all: only absence ("!p") matches them */
	for(int i = 0; i < 2; i++){
		CHECK(nE < MAXE);
		ent_t *en = &E_[nE++];
		memset(en, 0, sizeof *en);
		en->place = PL_ODD;
		en->pid = PID_NONE;
		en->id = (i ? b : a)->id;
		snprintf(en->name, sizeof en->name, "nhub%d", i);
	}
	char props[512];
	static const place_t pls[] = { PL_ROOT, PL_FIRST, PL_MID, PL_LAST, PL_DEEP };
	static const char *const tags[] = { "root", "first", "mid", "last", "deep" };
	for(int is_edge = 0; is_edge < 2; is_edge++){
		for(size_t pi = 0; pi < sizeof pls / sizeof *pls; pi++)
			for(size_t vi = 0; vi < NV; vi++){
				props_for(props, sizeof props, pls[pi], V[vi].json);
				add_ent(t, a, b, is_edge, pls[pi], &V[vi], props, tags[pi], (int)vi);
			}
		/* the path does not resolve: no property, a non-object parent, other keys, a prefix and case look-alikes */
		static const char *const odd[] = {
			"", "o=\"str\";", "o=5;", "o=[1];", "o=null;", "o=true;", "o={\"a\":1};", "o={\"pp\":\"red\",\"p2\":1};",
			"o={\"P\":\"red\"};", "o={\"d\":\"red\"};", "o={\"d\":[1,2],\"p\":1};", "o={\"d\":{\"pp\":1}};", "pp=1;", "P=1;",
		};
		for(size_t i = 0; i < sizeof odd / sizeof *odd; i++)
		{
			/* o={"d":[1,2],"p":1} is the one look-alike where o.p does resolve */
			int hit = !strcmp(odd[i], "o={\"d\":[1,2],\"p\":1};");
			add_ent(t, a, b, is_edge, PL_ODD, hit ? &V[14] : NULL, odd[i], "odd", (int)i);
			if(hit)
				E_[nE - 1].pid = PID_OP;
		}
	}
	/* key fields: type 'k' nodes and edges whose value field carries the string */
	for(size_t i = 0; i < sizeof KSV / sizeof *KSV; i++){
		CHECK(nE < MAXE);
		for(int is_edge = 0; is_edge < 2; is_edge++){
			ent_t *en = &E_[nE++];
			memset(en, 0, sizeof *en);
			en->is_edge = is_edge;
			en->place = PL_KEY;
			en->pid = PID_KEY;
			en->vt = &KSV[i];
			snprintf(en->name, sizeof en->name, "%ckey%zu", is_edge ? 'e' : 'n', i);
			lg_entry_t *e = is_edge ? (lg_entry_t *)mkedge(t, a, b, "k", KSV[i].s) : (lg_entry_t *)mknode(t, "k", KSV[i].s);
			en->id = e->id;
			lg_mem_free(e);
		}
	}
	lg_mem_free(a);
	lg_mem_free(b);
}

/* ------------------------------------------------------------------ running */

typedef struct { uint64_t *id; size_t n, cap; } ids_t;

static void addid(ids_t *s, uint64_t id){
	if(s->n == s->cap){
		s->cap = s->cap ? s->cap * 2 : 256;
		s->id = realloc(s->id, s->cap * sizeof *s->id);
		CHECK(s->id);
	}
	s->id[s->n++] = id;
}

static void drain(ids_t *s, lg_ql_iter_t *it){
	uint64_t id;
	int r;
	while((r = lg_ql_next(it, &id)) > 0)
		addid(s, id);
	CHECK(r == 0);
	lg_ql_close(it);
}

static int cmpu(const void *a, const void *b){
	uint64_t x = *(const uint64_t *)a, y = *(const uint64_t *)b;
	return x < y ? -1 : x > y;
}

static const char *name_of(uint64_t id){
	for(int i = 0; i < nE; i++)
		if(E_[i].id == id)
			return E_[i].name;
	return "?";
}

static void show(const char *what, const ids_t *s){
	fprintf(stderr, "  %s:", what);
	for(size_t i = 0; i < s->n; i++)
		fprintf(stderr, " %s", name_of(s->id[i]));
	fputc('\n', stderr);
}

static const val_t *view(const ent_t *e, pid_t_ qpid, int now){
	if(e->pid != qpid)
		return NULL;
	return now && e->nvt ? e->nvt : e->vt;
}

/* phase 0: freshly built. phase 1: after the update, `from` the position before it */
static size_t nq;

static void check_query(lg_graph_txn_t t, const char *query, int is_edge, const tst_t *tt, pid_t_ qpid, int phase, lg_txnid_t from){
	lg_ql_t *q;
	CHECK(0 == lg_ql_compile(NULL, query, NULL, NULL, NULL, &q));
	lg_ql_budget_t bud = { .max = 0 };
	ids_t full = { 0 }, str = { 0 }, want = { 0 };
	lg_ql_iter_t *it;
	CHECK(0 == lg_ql_open(t, q, 0, &bud, &it));
	drain(&full, it);
	lg_txnid_t next;
	CHECK(0 == lg_ql_open_stream(t, q, phase ? from : 0, 0, &bud, &next, &it));
	drain(&str, it);
	CHECK(next == lg_graph_txn_next_id(t)); /* an unbounded stream resolves `to` to the next txn id, not a log id */
	lg_ql_free(q);
	ids_t wstr = { 0 };
	for(int i = 0; i < nE; i++){
		const ent_t *e = &E_[i];
		if(e->is_edge != is_edge)
			continue;
		int now = tst_holds(tt, view(e, qpid, phase));
		if(now){
			addid(&want, e->id);
		}
		if(!phase){
			if(now)
				addid(&wstr, e->id);
		}else if(e->nvt && e->pid == qpid){
			int was = tst_holds(tt, e->vt);
			if(now && (!was || tst_has_any(tt)))
				addid(&wstr, e->id);
		}
	}
	ids_t *got[2] = { &full, &str }, *exp[2] = { &want, &wstr };
	for(int k = 0; k < 2; k++){
		if(got[k]->n)
			qsort(got[k]->id, got[k]->n, sizeof(uint64_t), cmpu);
		if(exp[k]->n)
			qsort(exp[k]->id, exp[k]->n, sizeof(uint64_t), cmpu);
		if(got[k]->n != exp[k]->n || (got[k]->n && memcmp(got[k]->id, exp[k]->id, got[k]->n * sizeof(uint64_t)))){
			fprintf(stderr, "MISMATCH %s phase %d [%s]\n", k ? "stream" : "run", phase, query);
			show("got ", got[k]);
			show("want", exp[k]);
			for(size_t i = 0; i < got[k]->n; i++){
				int in = 0;
				for(size_t j = 0; j < exp[k]->n; j++)
					in |= got[k]->id[i] == exp[k]->id[j];
				if(!in){
					for(int z = 0; z < nE; z++)
						if(E_[z].id == got[k]->id[i] && E_[z].vt)
							fprintf(stderr, "  unexpected %s value %s\n", E_[z].name, (phase && E_[z].nvt ? E_[z].nvt : E_[z].vt)->json ? (phase && E_[z].nvt ? E_[z].nvt : E_[z].vt)->json : (phase && E_[z].nvt ? E_[z].nvt : E_[z].vt)->s);
				}
			}
			for(size_t j = 0; j < exp[k]->n; j++){
				int in = 0;
				for(size_t i = 0; i < got[k]->n; i++)
					in |= got[k]->id[i] == exp[k]->id[j];
				if(!in){
					for(int z = 0; z < nE; z++)
						if(E_[z].id == exp[k]->id[j] && E_[z].vt)
							fprintf(stderr, "  missing %s value %s\n", E_[z].name, (phase && E_[z].nvt ? E_[z].nvt : E_[z].vt)->json ? (phase && E_[z].nvt ? E_[z].nvt : E_[z].vt)->json : (phase && E_[z].nvt ? E_[z].nvt : E_[z].vt)->s);
				}
			}
			exit(1);
		}
	}
	nq++;
	free(full.id); free(str.id); free(want.id); free(wstr.id);
}

static t_shard_t shard; /* -s K -n N: every shard builds the graph and checks its share of the tests */

static void check_all(lg_graph_txn_t t, int phase, lg_txnid_t from){
	static const struct { const char *path; pid_t_ pid; } paths[] = { { "p", PID_P }, { "o.p", PID_OP }, { "o.d.p", PID_ODP } };
	static const char MK[] = { 0, '?', '!', '@' };
	char query[1024];
	for(int is_edge = 0; is_edge < 2; is_edge++){
		for(int ti = 0; ti < nT; ti++){
			if(!t_mine(shard, (size_t)ti))
				continue;
			const tst_t *tt = &T[ti];
			for(size_t pi = 0; pi < sizeof paths / sizeof *paths; pi++){
				int n = snprintf(query, sizeof query, "%c(", is_edge ? 'e' : 'n');
				for(int s = 0; s < tt->n; s++)
					n += snprintf(query + n, sizeof query - (size_t)n, "%s%.1s%s%s", s ? "," : "", &MK[tt->s[s].mark], paths[pi].path, tt->s[s].txt);
				snprintf(query + n, sizeof query - (size_t)n, ")");
				check_query(t, query, is_edge, tt, paths[pi].pid, phase, from);
			}
			/* key field: the value field of the type 'k' nodes and edges, a string field (markers do not apply) */
			if(tt->s[0].mark || (tt->n > 1 && tt->s[1].mark))
				continue;
			int n = snprintf(query, sizeof query, "%c(type='k'", is_edge ? 'e' : 'n');
			for(int s = 0; s < tt->n; s++)
				n += snprintf(query + n, sizeof query - (size_t)n, ",value%s", tt->s[s].txt);
			snprintf(query + n, sizeof query - (size_t)n, ")");
			check_query(t, query, is_edge, tt, PID_KEY, phase, from);
		}
	}
}

/* sends the update. Scalars change to another scalar (every other one, as before) or become an array; arrays change to
 * another array or become a scalar; objects become arrays; some entities without the property get an array (creation) */
static const val_t *other_scalar(const val_t *v){
	for(size_t i = 0; i < NV; i++){
		const val_t *c = &V[(size_t)(v - V + 1 + i) % NV];
		if(!scalar(c) || eq1(c, v))
			continue;
		return c;
	}
	CHECK(0);
	return NULL;
}

/* the next array after position *at in V whose json differs from v's (v need not be an array) */
static const val_t *next_array(const val_t *v, size_t *at){
	for(size_t i = 0; i < NV; i++){
		const val_t *c = &V[(*at + 1 + i) % NV];
		if(c->k != K_ARR || c == v)
			continue;
		*at = (size_t)(c - V);
		return c;
	}
	CHECK(0);
	return NULL;
}

static void update(lg_graph_txn_t t){
	char props[512];
	int sc = 0, ac = 0, oc = 0;
	size_t at = 0;
	for(int i = 0; i < nE; i++){
		ent_t *e = &E_[i];
		if(e->place == PL_KEY || !e->vt)
			continue;
		const val_t *nv = NULL;
		if(scalar(e->vt)){
			switch(sc++ & 3){
			case 0: case 2: nv = other_scalar(e->vt); break;
			case 1: nv = next_array(e->vt, &at); break;
			}
		}else if(e->vt->k == K_ARR){
			switch(ac++ % 3){
			case 0: nv = next_array(e->vt, &at); break;
			case 1: nv = other_scalar(e->vt); break;
			}
		}else if(oc++ & 1)
			nv = next_array(e->vt, &at);
		if(!nv)
			continue;
		e->nvt = nv;
		props_for(props, sizeof props, e->place == PL_ODD ? PL_MID : e->place, nv->json);
		lg_entry_t *en = e->is_edge ? (lg_entry_t *)lg_graph_edge(t, e->id) : (lg_entry_t *)lg_graph_node(t, e->id);
		CHECK(en);
		setprops(t, en, e->is_edge, props);
		lg_mem_free(en);
	}
	/* creation: the first two entities of each kind that had no property get one; an entity whose o has no p gets o.p */
	for(int i = 0; i < nE; i++){
		ent_t *e = &E_[i];
		if(e->place != PL_ODD || e->vt)
			continue;
		int root = !strcmp(e->name + 1, "odd0") || !strcmp(e->name + 1, "odd12"), nested = !strcmp(e->name + 1, "odd6");
		if(!root && !nested)
			continue;
		e->nvt = next_array(e->vt, &at);
		e->pid = root ? PID_P : PID_OP;
		props_for(props, sizeof props, root ? PL_ROOT : PL_MID, e->nvt->json);
		lg_entry_t *en = e->is_edge ? (lg_entry_t *)lg_graph_edge(t, e->id) : (lg_entry_t *)lg_graph_node(t, e->id);
		CHECK(en);
		setprops(t, en, e->is_edge, props);
		lg_mem_free(en);
	}
}

int main(int argc, char **argv){
	shard = t_shard(argc, argv);
	T = calloc(MAXT, sizeof *T);
	CHECK(T);
	resolve_members();
	gen_tests();
	char dir[] = "/tmp/lg-lgqlops-XXXXXX";
	t_tmpdir(dir);
	char path[256];
	snprintf(path, sizeof path, "%s/g", dir);
	lg_graph_t g = t_open(NULL, path, LG_OPEN_CREATE, NULL);
	CHECK(g);
	lg_graph_txn_t t = t_begin(g, NULL, LG_GRAPH_TXN_NONCANONICAL);
	CHECK(t);
	build(t);
	CHECK(0 == lg_graph_txn_commit(t));

	t = t_begin(g, NULL, DB_RDONLY);
	CHECK(t);
	check_all(t, 0, 0);
	lg_txnid_t from = lg_graph_txn_next_id(t); /* the build is one txn of many records, so this is 2 while the log is far past it */
	CHECK(from == 2 && lg_graph_log_next_id(t) > 100);
	lg_graph_txn_abort(t);

	t = t_begin(g, NULL, LG_GRAPH_TXN_NONCANONICAL);
	CHECK(t);
	update(t);
	CHECK(0 == lg_graph_txn_commit(t));
	t = t_begin(g, NULL, DB_RDONLY);
	CHECK(t);
	CHECK(lg_graph_txn_next_id(t) == 3);
	check_all(t, 1, from);

	lg_graph_txn_abort(t);
	lg_graph_close(g);
	t_rmtree(dir);
	printf("lgqlops ok (%d tests, %zu queries, %d entities)\n", nT, nq, nE);
	return 0;
}
