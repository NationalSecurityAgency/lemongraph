#include <stdlib.h>
#include <string.h>
#include <strings.h>

#include "ascii.h"
#include "graph_sys.h"
#include "lg_error_int.h"
#include "lgql_int.h"
#include "static_assert.h"
#include "valcmp.h"

// The parser's private status (an int, not an lg_err_t): 0, LQ_NOMEM, or a failure packing the input byte offset (clamped to
// 65535) and a message id into one negative number. message ids from LQ_MSG_LIMITS up are LIMIT, the rest PARSE;
// lg_ql_compile turns the status into an lg_err_t and a detail on the context.
#define LQ_NOMEM 1
#define LQ_BASE (-1000000)
#define LQ_FAIL(pos, msg) (LQ_BASE - (int)((((pos) > 65535 ? 65535 : (pos)) * 64) + (msg)))
#define LQ_IS_FAIL(r) ((r) <= LQ_BASE)
#define LQ_MSG_LIMITS 32

#define LQ_MAX_SEEDS (1u << 20) // most key lookups one seed may fan out to

enum {
	P_UTF8, P_ELEM, P_LPAREN, P_KEY, P_OP, P_VALUE, P_STR, P_NUM, P_TYPENAME, P_LIST, P_CLOSE, P_LINK, P_ALIAS,
	P_VFIELD, P_REGEX, P_MISSING, P_RESYNTAX, P_REUNSUP, P_MARKER, P_MARKKEY, P_MARKEMPTY, P_ABSKEY, P_STAR, P_GATE, P_GHIDDEN, P_GFLOW, P_ALLHIDDEN,
	P_END_, // the PARSE ids end below the LIMIT ones, and every id fits the 64 a status packs
	L_QUERY = LQ_MSG_LIMITS, L_ELEMS, L_LIST, L_TESTS, L_PATH, L_NUMBER, L_REPAT, L_REPROG, L_REDEPTH, L_REREPEAT, L_END_
};
STATIC_ASSERT(P_END_ <= LQ_MSG_LIMITS, "parse message ids overlap the limit ones");
STATIC_ASSERT(L_END_ <= 64, "message ids do not fit a status");

static const char *const MSG[64] = {
	[P_UTF8] = "invalid UTF-8",
	[P_ELEM] = "expected N, E, n or e",
	[P_LPAREN] = "expected '('",
	[P_KEY] = "expected a key",
	[P_OP] = "expected an operator, ',' or ')'",
	[P_VALUE] = "expected a value",
	[P_STR] = "bad string literal",
	[P_NUM] = "bad number literal",
	[P_TYPENAME] = "expected a type name: boolean string number array object",
	[P_LIST] = "bad list",
	[P_CLOSE] = "expected ',' or ')'",
	[P_LINK] = "expected a link (->, <-, -), ',' or the end of the query",
	[P_ALIAS] = "expected alias( or the end of the query",
	[P_VFIELD] = "unknown virtual field, or not valid for this element",
	[P_REGEX] = "expected a /regular expression/ literal",
	[P_RESYNTAX] = "bad regular expression",
	[P_REUNSUP] = "unsupported regular expression feature",
	[P_MISSING] = "missing required alias",
	[P_MARKER] = "operator not supported with this marker (@ takes = != < <= > >=)",
	[P_MARKKEY] = "a set marker needs a property, not a key field or a $ field",
	[P_MARKEMPTY] = "a set marker needs at least one value (only ? may stand alone, and @key = [] is the empty array)",
	[P_STAR] = "* is not a marker: for members matching each of several, repeat ? (?k='a', ?k='b'), or use @k >= ['a','b']",
	[P_ABSKEY] = "!key (the property is absent) needs a property, not a key field or a $ field",
	[P_GATE] = "expected ':' and a chain after meta(), or the end of the query",
	[P_GHIDDEN] = "@meta() needs a chain: alone it would return nothing",
	[P_ALLHIDDEN] = "every element is hidden (@): each chain would be empty; keep at least one",
	[P_GFLOW] = "meta() gates a job query; a flow's query is a chain only",
	[L_QUERY] = "query too long",
	[L_ELEMS] = "too many elements",
	[L_LIST] = "too many values in a list",
	[L_TESTS] = "too many tests on an element",
	[L_PATH] = "key path too long",
	[L_NUMBER] = "number literal too long",
	[L_REPAT] = "regular expression too long",
	[L_REPROG] = "regular expressions too large",
	[L_REDEPTH] = "regular expression nested too deeply",
	[L_REREPEAT] = "regular expression repeat count too large",
};

// the message, byte offset and error code a failure status stands for
static const char *fail_text(int r, uint64_t *pos, lg_err_t *code){
	unsigned v = (unsigned)(LQ_BASE - r);
	*pos = v / 64;
	*code = v % 64 >= LQ_MSG_LIMITS ? LG_E_LIMIT : LG_E_PARSE;
	const char *m = MSG[v % 64];
	return m ? m : "bad query";
}

/* ---------------------------------------------------------------- utf-8 */

// offset of the first invalid sequence, or n
static size_t utf8_check(const uint8_t *s, size_t n){
	size_t i = 0;
	uint32_t cp;
	while(i < n){
		size_t k = lg_utf8_dec(s, n, i, &cp);
		if(!k)
			return i;
		i += k;
	}
	return n;
}

/* ---------------------------------------------------------------- parser state */

typedef struct { char *name; size_t elem; } alias_t;

typedef struct {
	const char *s;
	size_t n, pos, base;
	lg_ql_limits_t lim;
	lg_ql_t *q;
	alias_t *al;
	size_t nal;
	size_t *parsed; // chain index of each parsed (not inferred) element
	size_t nparsed;
	char **req;     // required filters not yet supplied
	size_t nreq;
	size_t re_used; // regex instructions so far
	size_t nkf[2];  // the job's key fields: nodes [0], edges [1]
	int meta_ok;    // meta() is accepted (a job query, not an adapter's)
	lg_keyfield_t kf[2][LG_KEYS_MAX];
} P;

#define FAIL(p, at, m) return LQ_FAIL((p)->base + (at), (m))

static int is_digit(int c){ return c >= '0' && c <= '9'; }
static int is_word(int c){ return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || is_digit(c) || c == '_' || c >= 0x80; }
static int is_word0(int c){ return is_word(c) && !is_digit(c); }

static int cur(const P *p){ return p->pos < p->n ? (unsigned char)p->s[p->pos] : -1; }
static void ws(P *p){ while(p->pos < p->n && is_ws((unsigned char)p->s[p->pos])) p->pos++; }

static int push(void **arr, size_t *n, size_t esz){
	void *x = realloc(*arr, (*n + 1) * esz);
	if(!x)
		return LQ_NOMEM;
	*arr = x;
	memset((char *)x + *n * esz, 0, esz);
	(*n)++;
	return 0;
}

static void free_vals(lq_val_t *v, size_t n){
	for(size_t i = 0; i < n; i++)
		free(v[i].p);
	free(v);
}

static void free_test(lq_test_t *t){
	for(size_t i = 0; i < t->np; i++)
		free(t->path[i].k);
	free(t->path);
	free_vals(t->vals, t->nv);
	free(t->set);
	for(size_t i = 0; i < t->nre; i++)
		lg_re_free(t->re[i]);
	free(t->re);
}

static void free_elem(lq_elem_t *e){
	for(size_t i = 0; i < e->nt; i++)
		free_test(&e->t[i]);
	free(e->t);
}

void lg_ql_free(lg_ql_t *q){
	if(!q)
		return;
	for(size_t i = 0; i < q->n; i++)
		free_elem(&q->e[i]);
	free_elem(&q->meta);
	free(q->e);
	free(q->keys);
	free(q);
}

size_t lg_ql_len(const lg_ql_t *q){ return q->n; }
size_t lg_ql_nkeep(const lg_ql_t *q){ return q->nkeep; }

size_t lg_ql_project(const lg_ql_t *q, const uint64_t *ids, uint64_t *out){
	size_t k = 0;
	for(size_t i = 0; i < q->n; i++)
		if(q->e[i].keep)
			out[k++] = ids[i];
	return k;
}
int lg_ql_kept(const lg_ql_t *q, size_t i){ return q->e[i].keep; }
int lg_ql_is_edge(const lg_ql_t *q, size_t i){ return q->e[i].is_edge; }
int lg_ql_has_meta(const lg_ql_t *q){ return q->has_meta; }
int lg_ql_meta_kept(const lg_ql_t *q){ return q->has_meta && q->meta_keep; }
int lg_ql_cannot_match(const lg_ql_t *q){ return q->cannot_match; }

/* ---------------------------------------------------------------- lexing */

// bareword at pos (optionally with a leading '$'); returns its length, 0 if none
static size_t bareword(const P *p, int dollar){
	size_t i = p->pos;
	if(dollar && i < p->n && p->s[i] == '$')
		i++;
	if(i >= p->n || !is_word0((unsigned char)p->s[i]))
		return 0;
	while(i < p->n && is_word((unsigned char)p->s[i]))
		i++;
	return i - p->pos;
}

// quoted string at pos -> malloc'd unescaped text (NUL terminated for convenience)
static int lex_string(P *p, char **out, size_t *outn){
	size_t start = p->pos;
	char q = p->s[p->pos++];
	char *b = malloc(p->n - p->pos + 1);
	if(!b)
		return LQ_NOMEM;
	size_t k = 0;
	while(p->pos < p->n && p->s[p->pos] != q){
		char c = p->s[p->pos++];
		if(c == '\\'){
			if(p->pos >= p->n || !strchr("\\'\"", p->s[p->pos]) || !p->s[p->pos]){
				free(b);
				FAIL(p, p->pos - 1, P_STR);
			}
			c = p->s[p->pos++];
		}
		b[k++] = c;
	}
	if(p->pos >= p->n){
		free(b);
		FAIL(p, start, P_STR);
	}
	p->pos++;
	b[k] = 0;
	*out = b;
	*outn = k;
	return 0;
}

static int mkval(uint8_t type, const char *text, size_t n, lq_val_t *out){
	uint8_t *b = malloc(n + 2);
	if(!b)
		return LQ_NOMEM;
	b[0] = type;
	memcpy(b + 1, text, n);
	b[n + 1] = JSB_DOC_END;
	out->p = b;
	out->n = n + 2;
	return 0;
}

static int lex_number(P *p, lq_val_t *out){
	size_t start = p->pos, end = start;
	while(end < p->n && (is_word((unsigned char)p->s[end]) || (strchr(".+-", p->s[end]) && p->s[end])))
		end++;
	if(end - start > p->lim.max_number)
		FAIL(p, start, L_NUMBER);
	const char *s = p->s;
	size_t i = start;
	int neg = 0;
	if(s[i] == '-'){ neg = 1; i++; }
	else if(s[i] == '+') i++;
	size_t i0 = i, d1, d2 = 0;
	while(i < end && is_digit((unsigned char)s[i])) i++;
	d1 = i - i0;
	size_t f0 = i;
	int dot = 0;
	if(i < end && s[i] == '.'){
		dot = 1;
		i++;
		f0 = i;
		while(i < end && is_digit((unsigned char)s[i])) i++;
		d2 = i - f0;
	}
	if(!d1 && !d2)
		FAIL(p, start, P_NUM);
	if(d1 > 1 && s[i0] == '0')
		FAIL(p, start, P_NUM);
	size_t e0 = i;
	if(i < end && (s[i] == 'e' || s[i] == 'E')){
		i++;
		if(i < end && (s[i] == '+' || s[i] == '-')) i++;
		size_t x = i;
		while(i < end && is_digit((unsigned char)s[i])) i++;
		if(i == x)
			FAIL(p, start, P_NUM);
	}
	if(i != end)
		FAIL(p, start, P_NUM);
	char *t = malloc(end - start + 4);
	if(!t)
		return LQ_NOMEM;
	size_t k = 0;
	if(neg) t[k++] = '-';
	if(d1){ memcpy(t + k, s + i0, d1); k += d1; }
	else t[k++] = '0';
	if(dot){
		t[k++] = '.';
		if(d2){ memcpy(t + k, s + f0, d2); k += d2; }
		else t[k++] = '0';
	}
	memcpy(t + k, s + e0, end - e0);
	k += end - e0;
	int r = mkval(JSB_NUM, t, k, out);
	free(t);
	p->pos = end;
	return r;
}

static int kw(P *p, const char *w, size_t n){
	if(p->pos + n > p->n || strncasecmp(p->s + p->pos, w, n))
		return 0;
	if(p->pos + n < p->n && is_word((unsigned char)p->s[p->pos + n]))
		return 0;
	p->pos += n;
	return 1;
}

// one scalar literal; keywords only when allow_kw
static int lex_scalar(P *p, int allow_kw, lq_val_t *out){
	int c = cur(p);
	if(c == '"' || c == '\''){
		char *t;
		size_t n;
		int r = lex_string(p, &t, &n);
		if(r)
			return r;
		r = mkval(JSB_STR, t, n, out);
		free(t);
		return r;
	}
	if(is_digit(c) || c == '.' || c == '-' || c == '+')
		return lex_number(p, out);
	if(allow_kw){
		if(kw(p, "true", 4)) return mkval(JSB_TRUE, "", 0, out);
		if(kw(p, "false", 5)) return mkval(JSB_FALSE, "", 0, out);
		if(kw(p, "null", 4) || kw(p, "none", 4)) return mkval(JSB_NULL, "", 0, out);
	}
	FAIL(p, p->pos, P_VALUE);
}

// one /body/flags literal (as the old parser: body is any non-'/' or backslash-escaped pair), compiled and added to t
static int lex_regex(P *p, lq_test_t *t){
	size_t open = p->pos;
	if(cur(p) != '/')
		FAIL(p, p->pos, P_REGEX);
	size_t i = open + 1;
	while(i < p->n && p->s[i] != '/'){
		if(p->s[i] == '\\' && i + 1 < p->n)
			i++;
		i++;
	}
	if(i >= p->n)
		FAIL(p, open, P_REGEX);
	size_t b0 = open + 1, bn = i - b0;
	unsigned fl = 0;
	for(i++; i < p->n; i++){
		char c = p->s[i];
		if(c == 'i') fl |= LG_RE_I;
		else if(c == 'm') fl |= LG_RE_M;
		else if(c == 's') fl |= LG_RE_S;
		else if(c == 'x') fl |= LG_RE_X;
		else break;
	}
	size_t end = i;
	lg_re_t *re;
	size_t ep = 0;
	int kind = 0, r = LG_OK != lg_re_compile(p->s + b0, bn, fl, NULL, &re, &ep, &kind);
	if(r){
		switch(kind){
		case LG_RE_SYNTAX: FAIL(p, b0 + ep, P_RESYNTAX);
		case LG_RE_UNSUPPORTED: FAIL(p, b0 + ep, P_REUNSUP);
		case LG_RE_TOO_LONG: FAIL(p, open, L_REPAT);
		case LG_RE_TOO_BIG: FAIL(p, open, L_REPROG);
		case LG_RE_TOO_DEEP: FAIL(p, b0 + ep, L_REDEPTH);
		case LG_RE_TOO_MANY: FAIL(p, b0 + ep, L_REREPEAT);
		default: return LQ_NOMEM;
		}
	}
	if(t->nre >= p->lim.max_list || p->re_used + lg_re_size(re) > p->lim.max_regex){
		int tm = t->nre >= p->lim.max_list;
		lg_re_free(re);
		FAIL(p, open, tm ? L_LIST : L_REPROG);
	}
	p->re_used += lg_re_size(re);
	r = push((void **)&t->re, &t->nre, sizeof *t->re);
	if(r){
		lg_re_free(re);
		return r;
	}
	t->re[t->nre - 1] = re;
	p->pos = end;
	return 0;
}

static int lex_typename(P *p, unsigned *mask){
	static const struct { const char *name; unsigned mask; } T[] = {
		{ "boolean", LQ_TYPEBIT(JSB_TRUE) | LQ_TYPEBIT(JSB_FALSE) },
		{ "string", LQ_TYPEBIT(JSB_STR) },
		{ "number", LQ_TYPEBIT(JSB_NUM) },
		{ "array", LQ_TYPEBIT(JSB_ARR) },
		{ "object", LQ_TYPEBIT(JSB_OBJ) },
	};
	for(size_t i = 0; i < sizeof T / sizeof *T; i++){
		if(kw(p, T[i].name, strlen(T[i].name))){
			*mask |= T[i].mask;
			return 0;
		}
	}
	FAIL(p, p->pos, P_TYPENAME);
}

static int add_val(P *p, lq_test_t *t, lq_val_t v){
	for(size_t i = 0; i < t->nv; i++){
		if(lg_value_equiv(t->vals[i].p, t->vals[i].n, v.p, v.n)){
			free(v.p);
			return 0;
		}
	}
	if(t->nv >= p->lim.max_list){
		free(v.p);
		FAIL(p, p->pos, L_LIST);
	}
	int r = push((void **)&t->vals, &t->nv, sizeof *t->vals);
	if(r){
		free(v.p);
		return r;
	}
	t->vals[t->nv - 1] = v;
	return 0;
}

/* ---------------------------------------------------------------- tests */

static const struct { const char *name; int id; int node, edge; } VF[] = {
	{ "ID", VF_ID, 1, 1 },
	{ "srcID", VF_SRCID, 0, 1 }, { "tgtID", VF_TGTID, 0, 1 }, { "last_modified", VF_LAST_MODIFIED, 1, 1 },
	{ "updateID", VF_UPDATEID, 1, 1 },
	{ "edge_count", VF_EDGE_COUNT, 1, 0 }, { "inbound_count", VF_INBOUND_COUNT, 1, 0 },
	{ "outbound_count", VF_OUTBOUND_COUNT, 1, 0 }, { "neighbor_count", VF_NEIGHBOR_COUNT, 1, 0 },
	{ "edgeIDs", VF_EDGEIDS, 1, 0 }, { "inboundIDs", VF_INBOUNDIDS, 1, 0 },
	{ "outboundIDs", VF_OUTBOUNDIDS, 1, 0 }, { "neighborIDs", VF_NEIGHBORIDS, 1, 0 },
	{ "neighbors", VF_NEIGHBORS, 1, 0 },
};

// can a key field of this type code (s n b) hold literal v
static int key_lit_ok(char code, int nullable, const lq_val_t *v){
	switch(v->p[0]){
	case JSB_NULL: return nullable;
	case JSB_STR: return code == 's';
	case JSB_NUM: return code == 'n' && lg_value_is_number(v->p, v->n);
	case JSB_TRUE:
	case JSB_FALSE: return code == 'b';
	}
	return 0;
}

static unsigned key_typebits(char code){
	return code == 's' ? LQ_TYPEBIT(JSB_STR) : code == 'n' ? LQ_TYPEBIT(JSB_NUM) : LQ_TYPEBIT(JSB_TRUE) | LQ_TYPEBIT(JSB_FALSE);
}

// binds a test on a key field, and marks the query unmatchable when the field's type rules the test out
static void bind_key(P *p, lq_test_t *t, const lq_elem_t *e){
	if(e->is_edge < 0 || t->vf)
		return; // not a chain element
	const lg_keyfield_t *f = p->kf[e->is_edge];
	size_t nf = p->nkf[e->is_edge];
	for(size_t i = 0; i < nf; i++){
		if(f[i].nlen == t->path[0].n && !memcmp(f[i].name, t->path[0].k, f[i].nlen)){
			t->kf = (int)i + 1;
			break;
		}
	}
	if(!t->kf)
		return;
	char code = f[t->kf - 1].code;
	int nullable = f[t->kf - 1].nullable;
	int never = 0;
	if(t->np > 1) // a key field is a scalar
		never = 1;
	else if(t->op == LQ_EQ || t->op == LQ_NE){
		// a literal the field cannot hold equals no entity's value: dropped here, so the matcher and the seeks see only
		// values they can look up
		size_t w = 0;
		for(size_t i = 0; i < t->nv; i++){
			if(key_lit_ok(code, nullable, &t->vals[i]))
				t->vals[w++] = t->vals[i];
			else
				free(t->vals[i].p);
		}
		t->nv = w;
		never = t->op == LQ_EQ && !w;
	}else if(t->op >= LQ_LT && t->op <= LQ_GE)
		never = !t->nv || !key_lit_ok(code, 0, &t->vals[0]) || code == 'b';
	else if(t->op == LQ_RE)
		never = code != 's';
	else if(t->op == LQ_TYPE)
		never = !(t->mask & key_typebits(code));
	if(never)
		p->q->cannot_match = 1;
}

static int vf_lookup(const char *k, size_t n, const lq_elem_t *e){
	if(!n || k[0] != '$' || lg_graph_sys_entity_key(k, n)) // the properties lg derives ($depth, $cost) are stored, so they are plain keys
		return 0;
	for(size_t i = 0; i < sizeof VF / sizeof *VF; i++){
		if(strlen(VF[i].name) != n - 1 || memcmp(VF[i].name, k + 1, n - 1))
			continue;
		if(e->is_edge == LQ_META)
			return VF[i].id == VF_UPDATEID || VF[i].id == VF_LAST_MODIFIED ? VF[i].id : -1;
		return (e->is_edge < 0 ? VF[i].edge || VF[i].node : e->is_edge ? VF[i].edge : VF[i].node) ? VF[i].id : -1;
	}
	return -1;
}

static int lex_key(P *p, lq_test_t *t, int first, const lq_elem_t *e){
	size_t at = p->pos;
	char *k;
	size_t n;
	int c = cur(p);
	if(c == '"' || c == '\''){
		int r = lex_string(p, &k, &n);
		if(r)
			return r;
	}else{
		n = bareword(p, first);
		if(!n)
			FAIL(p, p->pos, P_KEY);
		k = malloc(n + 1);
		if(!k)
			return LQ_NOMEM;
		memcpy(k, p->s + p->pos, n);
		k[n] = 0;
		p->pos += n;
	}
	if(t->np >= p->lim.max_path){
		free(k);
		FAIL(p, at, L_PATH);
	}
	if(first){
		int vf = vf_lookup(k, n, e);
		if(vf < 0){
			free(k);
			FAIL(p, at, P_VFIELD);
		}
		t->vf = vf;
	}
	int r = push((void **)&t->path, &t->np, sizeof *t->path);
	if(r){
		free(k);
		return r;
	}
	t->path[t->np - 1] = (lq_key_t){ k, n };
	return 0;
}

static int lex_op(P *p, int *op){
	const char *s = p->s + p->pos;
	size_t rem = p->n - p->pos;
	if(rem >= 2 && s[0] == '!' && s[1] == '='){ *op = LQ_NE; p->pos += 2; return 0; }
	if(rem >= 2 && s[0] == '!' && s[1] == ':'){ *op = LQ_NTYPE; p->pos += 2; return 0; }
	if(rem >= 2 && s[0] == '!' && s[1] == '~'){ *op = LQ_NRE; p->pos += 2; return 0; }
	if(rem >= 1 && s[0] == '~'){ *op = LQ_RE; p->pos++; return 0; }
	if(rem >= 2 && s[0] == '<' && s[1] == '='){ *op = LQ_LE; p->pos += 2; return 0; }
	if(rem >= 2 && s[0] == '>' && s[1] == '='){ *op = LQ_GE; p->pos += 2; return 0; }
	if(rem >= 1 && s[0] == '<'){ *op = LQ_LT; p->pos++; return 0; }
	if(rem >= 1 && s[0] == '>'){ *op = LQ_GT; p->pos++; return 0; }
	if(rem >= 1 && s[0] == '='){ *op = LQ_EQ; p->pos++; return 0; }
	if(rem >= 1 && s[0] == ':'){ *op = LQ_TYPE; p->pos++; return 0; }
	FAIL(p, p->pos, P_OP);
}

enum { LIST_RE, LIST_TYPE, LIST_VALUE };

// "[a, b, ...]" after the opening bracket: each item per `kind`. Regexes may start with "[" and are not counted
static int lex_list(P *p, lq_test_t *t, int kind){
	size_t open = p->pos++, items = 0;
	for(;;){
		ws(p);
		if(cur(p) == ']'){
			p->pos++;
			return 0;
		}
		if(cur(p) == -1)
			FAIL(p, open, P_LIST);
		if(kind != LIST_RE && cur(p) == '[')
			FAIL(p, p->pos, P_LIST);
		int r;
		if(kind == LIST_RE)
			r = lex_regex(p, t);
		else if(kind == LIST_TYPE)
			r = lex_typename(p, &t->mask);
		else{
			lq_val_t v;
			r = lex_scalar(p, 1, &v);
			if(!r)
				r = add_val(p, t, v);
		}
		if(r)
			return r;
		if(kind != LIST_RE && ++items > p->lim.max_list)
			FAIL(p, p->pos, L_LIST);
		ws(p);
		if(cur(p) == ',')
			p->pos++;
		else if(cur(p) != ']')
			FAIL(p, p->pos, P_LIST);
	}
}

static int lex_value(P *p, lq_test_t *t){
	ws(p);
	int op = t->op;
	if((op == LQ_LT || op == LQ_LE || op == LQ_GT || op == LQ_GE) && t->mark != LQ_MK_SET){
		int c = cur(p);
		if(c == '[' || c == -1)
			FAIL(p, p->pos, P_VALUE);
		lq_val_t v;
		int r = lex_scalar(p, 0, &v);
		if(r)
			return r;
		return add_val(p, t, v);
	}
	if(op == LQ_RE || op == LQ_NRE)
		return cur(p) == '[' ? lex_list(p, t, LIST_RE) : lex_regex(p, t);
	int is_type = op == LQ_TYPE || op == LQ_NTYPE;
	if(cur(p) == '*' && op == LQ_EQ){
		p->pos++;
		t->op = LQ_ANY;
		return 0;
	}
	if(cur(p) == '[')
		return lex_list(p, t, is_type ? LIST_TYPE : LIST_VALUE);
	if(is_type)
		return lex_typename(p, &t->mask);
	lq_val_t v;
	int r = lex_scalar(p, 1, &v);
	return r ? r : add_val(p, t, v);
}

static int val_cmp(const void *a, const void *b){
	const lq_val_t *x = a, *y = b;
	return lg_value_ncmp(x->p, x->n, y->p, y->n);
}

// @: the literals in the value order (add_val already dropped equal ones), and the array they make, to compare with a stored array's bytes
static int make_set(lq_test_t *t){
	size_t n = 2;
	if(t->nv)
		qsort(t->vals, t->nv, sizeof *t->vals, val_cmp);
	for(size_t i = 0; i < t->nv; i++)
		n += t->vals[i].n - 1;
	t->set = malloc(n);
	if(!t->set)
		return LQ_NOMEM;
	uint8_t *o = t->set;
	*o++ = JSB_ARR;
	for(size_t i = 0; i < t->nv; i++){
		memcpy(o, t->vals[i].p, t->vals[i].n - 1);
		o += t->vals[i].n - 1;
	}
	*o = JSB_ARR_END;
	t->nset = n;
	return 0;
}

// tests up to the closing paren, appended to *e; pos ends just past the paren
static int parse_guts(P *p, lq_elem_t *e){
	for(;;){
		ws(p);
		if(cur(p) == ')'){
			p->pos++;
			return 0;
		}
		if(cur(p) == -1)
			FAIL(p, p->pos, P_CLOSE);
		if(e->nt >= p->lim.max_tests)
			FAIL(p, p->pos, L_TESTS);
		lq_test_t t = { 0 };
		size_t mat = p->pos;
		int absent = 0;
		int c0 = cur(p);
		if(c0 == '*')
			FAIL(p, p->pos, P_STAR);
		if(c0 == '?' || c0 == '!' || c0 == '@'){
			t.mark = c0 == '?' ? LQ_MK_ANY : c0 == '!' ? LQ_MK_NONE : LQ_MK_SET;
			p->pos++;
		}
		int r = lex_key(p, &t, 1, e);
		while(!r){
			ws(p);
			if(cur(p) != '.')
				break;
			p->pos++;
			ws(p);
			r = lex_key(p, &t, 0, e);
		}
		if(!r){
			ws(p);
			int c = cur(p);
			if(c == ',' || c == ')'){
				t.op = LQ_EXISTS;
				if(t.mark == LQ_MK_NONE){ // "!key" alone: the property is absent, the negation of "key"
					t.op = LQ_ABSENT;
					t.mark = 0;
					absent = 1;
				}else if(t.mark == LQ_MK_SET)
					r = LQ_FAIL(p->base + p->pos, P_MARKEMPTY);
			}else{
				size_t oat = p->pos;
				r = lex_op(p, &t.op);
				if(!r && t.mark == LQ_MK_SET && t.op != LQ_EQ && t.op != LQ_NE && (t.op < LQ_LT || t.op > LQ_GE))
					r = LQ_FAIL(p->base + oat, P_MARKER);
				if(!r){
					ws(p);
					size_t vat = p->pos;
					r = lex_value(p, &t);
					if(!r && t.op == LQ_ANY && t.mark == LQ_MK_SET)
						r = LQ_FAIL(p->base + oat, P_MARKER);
					else if(!r && t.mark && t.mark != LQ_MK_SET && t.op != LQ_ANY && !t.nv && !t.mask && !t.nre)
						r = LQ_FAIL(p->base + vat, P_MARKEMPTY); // under @ an empty list is the empty set
					else if(!r && !t.mark && (((t.op == LQ_EQ || t.op == LQ_TYPE) && !t.nv && !t.mask) || (t.op == LQ_RE && !t.nre)))
						p->q->cannot_match = 1;
				}
			}
		}
		if(!r){
			bind_key(p, &t, e);
			if(t.mark && (t.vf || t.kf))
				r = LQ_FAIL(p->base + mat, P_MARKKEY);
			else if(absent && (t.vf || t.kf))
				r = LQ_FAIL(p->base + mat, P_ABSKEY);
		}
		if(!r && t.mark == LQ_MK_SET)
			r = make_set(&t);
		if(!r){
			if(t.vf == VF_NEIGHBORS && e->is_edge >= 0 && t.np > 1){
				size_t k = 0;
				while(k < p->nkf[0] && !(p->kf[0][k].nlen == t.path[1].n && !memcmp(p->kf[0][k].name, t.path[1].k, t.path[1].n)))
					k++;
				if(k == p->nkf[0])
					p->q->cannot_match = 1;
				else
					t.kf = (int)k + 1;
			}
			r = push((void **)&e->t, &e->nt, sizeof *e->t);
		}
		if(r){
			free_test(&t);
			return r;
		}
		e->t[e->nt - 1] = t;
		ws(p);
		if(cur(p) == ')'){
			p->pos++;
			return 0;
		}
		if(cur(p) != ',')
			FAIL(p, p->pos, P_CLOSE);
		while(cur(p) == ',' || is_ws(cur(p)))
			p->pos++;
	}
}

/* ---------------------------------------------------------------- elements and chain */

static void elem_init(lq_elem_t *e){
	e->ti_id = -1;
	for(size_t i = 0; i < LG_KEYS_MAX; i++)
		e->ti_key[i] = -1;
}

static int peek_is_edge(const P *p){
	size_t i = p->pos;
	while(i < p->n && p->s[i] == '@')
		i++;
	return i < p->n && (p->s[i] == 'e' || p->s[i] == 'E');
}

static char *lower_dup(const char *s, size_t n){
	char *r = malloc(n + 1);
	if(!r)
		return NULL;
	for(size_t i = 0; i < n; i++)
		r[i] = (s[i] >= 'A' && s[i] <= 'Z') ? (char)(s[i] + 32) : s[i];
	r[n] = 0;
	return r;
}

// an alias defined in several elements has one entry per occurrence; the trailer names them all
static void req_drop(P *p, const char *name){
	for(size_t i = 0; i < p->nreq;){
		if(strcmp(p->req[i], name)){
			i++;
			continue;
		}
		free(p->req[i]);
		p->req[i] = p->req[--p->nreq];
	}
}

static int add_alias(P *p, const char *s, size_t n, size_t ei){
	char *name = lower_dup(s, n);
	if(!name)
		return LQ_NOMEM;
	int r = push((void **)&p->al, &p->nal, sizeof *p->al);
	if(r){
		free(name);
		return r;
	}
	p->al[p->nal - 1] = (alias_t){ name, ei };
	if(memcmp(name, s, n)){
		char *rq = strdup(name);
		if(!rq || (r = push((void **)&p->req, &p->nreq, sizeof *p->req))){
			free(rq);
			return r ? r : LQ_NOMEM;
		}
		p->req[p->nreq - 1] = rq;
	}
	return 0;
}

static int parse_element(P *p, size_t ei){
	ws(p);
	int keep = 1;
	while(cur(p) == '@'){
		keep = 0;
		p->pos++;
	}
	int c = cur(p);
	if(c != 'n' && c != 'N' && c != 'e' && c != 'E')
		FAIL(p, p->pos, P_ELEM);
	p->pos++;
	lq_elem_t *e = &p->q->e[ei];
	e->is_edge = (c == 'e' || c == 'E');
	e->uniq = (c == 'n' || c == 'e');
	e->keep = keep;
	elem_init(e);
	if(cur(p) == ':'){
		p->pos++;
		for(;;){
			size_t n = bareword(p, 0);
			if(!n)
				FAIL(p, p->pos, P_ALIAS);
			int r = add_alias(p, p->s + p->pos, n, ei);
			if(r)
				return r;
			p->pos += n;
			if(cur(p) == ',')
				p->pos++;
			else
				break;
		}
	}
	if(cur(p) != '(')
		FAIL(p, p->pos, P_LPAREN);
	p->pos++;
	return parse_guts(p, e);
}

static int push_elem(P *p, size_t at){
	if(p->q->n >= p->lim.max_elems)
		FAIL(p, at, L_ELEMS);
	return push((void **)&p->q->e, &p->q->n, sizeof *p->q->e);
}

static int apply_alias(P *p, size_t at, const char *s, size_t n){
	int numeric = is_digit((unsigned char)s[0]);
	char *name = numeric ? NULL : lower_dup(s, n);
	if(!numeric && !name)
		return LQ_NOMEM;
	int required = numeric || memcmp(name, s, n);
	size_t pos = p->pos, *targets = NULL, nt = 0;
	int r = 0;
	if(numeric){
		size_t k = 0;
		for(size_t i = 0; i < n; i++)
			k = k * 10 + (size_t)(s[i] - '0'), k = k > 1000000 ? 1000000 : k;
		if(k >= 1 && k <= p->nparsed){
			targets = &p->parsed[k - 1];
			nt = 1;
		}
	}else{
		for(size_t i = 0; i < p->nal; i++){
			if(!strcmp(p->al[i].name, name)){
				size_t *x = realloc(targets, (nt + 1) * sizeof *x);
				if(!x){
					r = LQ_NOMEM;
					break;
				}
				targets = x;
				targets[nt++] = p->al[i].elem;
			}
		}
	}
	if(!r && !nt && required)
		r = LQ_FAIL(p->base + at, P_MISSING);
	if(!r && name)
		req_drop(p, name);
	if(!r && !nt){
		// not defined and not required: parse and discard
		lg_ql_t *save = p->q;
		lg_ql_t scratch = { 0 };
		scratch.e = calloc(1, sizeof *scratch.e);
		if(!scratch.e)
			r = LQ_NOMEM;
		else{
			scratch.n = 1;
			scratch.e[0].is_edge = LQ_ANYELEM;
			p->q = &scratch;
			r = parse_guts(p, &scratch.e[0]);
			p->q = save;
			free_elem(&scratch.e[0]);
			free(scratch.e);
		}
	}
	for(size_t i = 0; !r && i < nt; i++){
		p->pos = pos;
		r = parse_guts(p, &p->q->e[targets[i]]);
	}
	if(!numeric)
		free(targets);
	free(name);
	return r;
}

static int parse_trailer(P *p){
	for(;;){
		while(cur(p) == ',' || is_ws(cur(p)))
			p->pos++;
		if(cur(p) == -1)
			return 0;
		size_t at = p->pos, n = 0;
		if(cur(p) >= '1' && cur(p) <= '9'){
			while(is_digit(cur(p)))
				p->pos++, n++;
		}else if((n = bareword(p, 0)))
			p->pos += n;
		else
			FAIL(p, p->pos, P_ALIAS);
		if(cur(p) != '(')
			FAIL(p, p->pos, P_LPAREN);
		p->pos++;
		int r = apply_alias(p, at, p->s + at, n);
		if(r)
			return r;
	}
}

static int parse_elements(P *p);

// a chain, which keeps at least one element: one that keeps none can only say whether something matched, which a gate
// (meta) or limit=1 says, and its every chain would be the same empty one
static int parse_chain(P *p){
	const size_t at = p->pos, first = p->q->n;
	int r = parse_elements(p);
	if(r)
		return r;
	for(size_t i = first; i < p->q->n; i++)
		if(p->q->e[i].keep)
			return 0;
	FAIL(p, at, P_ALLHIDDEN);
}

static int parse_elements(P *p){
	int r = push_elem(p, 0);
	if(r)
		return r;
	if((r = parse_element(p, 0)))
		return r;
	if((r = push((void **)&p->parsed, &p->nparsed, sizeof *p->parsed)))
		return r;
	p->parsed[0] = 0;
	for(;;){
		ws(p);
		int c = cur(p);
		if(c == -1)
			return 0;
		if(c == ',')
			return parse_trailer(p);
		size_t at = p->pos;
		int dir;
		if(c == '<' && p->pos + 2 < p->n && p->s[p->pos + 1] == '-' && p->s[p->pos + 2] == '>'){ dir = LQ_BOTH; p->pos += 3; }
		else if(c == '<' && p->pos + 1 < p->n && p->s[p->pos + 1] == '-'){ dir = LQ_IN; p->pos += 2; }
		else if(c == '-' && p->pos + 1 < p->n && p->s[p->pos + 1] == '>'){ dir = LQ_OUT; p->pos += 2; }
		else if(c == '-'){ dir = LQ_BOTH; p->pos++; }
		else
			FAIL(p, at, P_LINK);
		ws(p);
		size_t last = p->q->n - 1;
		p->q->e[last].dir = dir;
		size_t inferred = 0;
		if(peek_is_edge(p) == p->q->e[last].is_edge){
			if((r = push_elem(p, p->pos)))
				return r;
			lq_elem_t *in = &p->q->e[p->q->n - 1];
			in->is_edge = !p->q->e[last].is_edge;
			in->keep = 0;
			in->uniq = p->q->e[last].uniq;
			in->dir = dir;
			elem_init(in);
			inferred = p->q->n - 1;
		}
		size_t pos = p->pos;
		if((r = push_elem(p, pos)))
			return r;
		size_t ei = p->q->n - 1;
		if((r = parse_element(p, ei)))
			return r;
		if(inferred && p->q->e[ei].uniq)
			p->q->e[inferred].uniq = 1;
		if((r = push((void **)&p->parsed, &p->nparsed, sizeof *p->parsed)))
			return r;
		p->parsed[p->nparsed - 1] = ei;
	}
}

// [@]meta(tests) at the start of a job query: a gate on the job's meta, then ':' and a chain, or nothing
static int parse_query(P *p){
	ws(p);
	size_t i = p->pos;
	while(i < p->n && p->s[i] == '@')
		i++;
	if(p->n - i < 4 || memcmp(p->s + i, "meta", 4))
		return parse_chain(p);
	if(!p->meta_ok)
		FAIL(p, i, P_GFLOW);
	lq_elem_t *g = &p->q->meta;
	p->q->has_meta = 1;
	p->q->meta_keep = i == p->pos;
	g->is_edge = LQ_META;
	elem_init(g);
	p->pos = i + 4;
	if(cur(p) != '(')
		FAIL(p, p->pos, P_LPAREN);
	p->pos++;
	int r = parse_guts(p, g);
	if(r)
		return r;
	ws(p);
	if(cur(p) == -1){
		if(!p->q->meta_keep)
			FAIL(p, p->pos, P_GHIDDEN);
		return 0;
	}
	if(cur(p) != ':')
		FAIL(p, p->pos, P_GATE);
	p->pos++;
	return parse_chain(p);
}

/* ---------------------------------------------------------------- finalize */

static void sort_tests(lq_elem_t *e){
	for(size_t i = 1; i < e->nt; i++){
		lq_test_t x = e->t[i];
		size_t j = i;
		while(j > 0 && e->t[j - 1].op > x.op){
			e->t[j] = e->t[j - 1];
			j--;
		}
		e->t[j] = x;
	}
}

static void finalize(lg_ql_t *q){
	sort_tests(&q->meta);
	if(q->n)
		q->e[q->n - 1].dir = 0;
	for(size_t i = 0; i < q->n; i++){
		lq_elem_t *e = &q->e[i];
		sort_tests(e);
		e->rank = e->is_edge ? 7 : 6;
		e->rank2 = 0;
		for(size_t j = 0; j < e->nt; j++){
			const lq_test_t *t = &e->t[j];
			if(t->vf >= VF_EDGE_COUNT)
				q->uses_nbr = 1;
			if(t->op != LQ_EQ || t->np != 1 || t->mark)
				continue;
			if(t->vf == VF_ID && e->ti_id < 0)
				e->ti_id = (int)j;
			else if(t->kf && e->ti_key[t->kf - 1] < 0 && t->nv)
				e->ti_key[t->kf - 1] = (int)j;
		}
		size_t nf = q->nkf[e->is_edge];
		e->nlead = 0;
		for(size_t seeds = 1; e->nlead < nf && e->ti_key[e->nlead] >= 0; e->nlead++){
			size_t c = e->t[e->ti_key[e->nlead]].nv;
			if(c > LQ_MAX_SEEDS / seeds)
				break;
			seeds *= c;
			e->rank2 = seeds;
		}
		if(e->nlead)
			e->rank = e->nlead == nf ? (e->is_edge ? 3 : 2) : (e->is_edge ? 5 : 4);
		if(e->ti_id >= 0){
			e->rank = e->is_edge ? 0 : 1;
			e->rank2 = e->t[e->ti_id].nv;
		}
	}
	q->nkeep = 0;
	q->best = 0;
	for(size_t i = 0; i < q->n; i++){
		if(q->e[i].keep)
			q->nkeep++;
		const lq_elem_t *b = &q->e[q->best], *e = &q->e[i];
		if(e->rank < b->rank || (e->rank == b->rank && e->rank2 < b->rank2))
			q->best = i;
	}
}

// copies the job's key schema into the query and lists its fields for the parser
static int load_keys(P *p, lg_graph_txn_t txn){
	const void *c = NULL;
	size_t cn = 0;
	if(txn)
		(void)lg_graph_keys(txn, &c, &cn); // reads the schema held in memory, so it cannot fail
	else
		c = lg_keys_default(&cn);
	if(!(p->q->keys = malloc(cn)))
		return LQ_NOMEM;
	memcpy(p->q->keys, c, cn);
	p->q->keys_n = cn;
	for(int edges = 0; edges < 2; edges++){
		lg_keyit_t it;
		lg_keys_iter(&it, p->q->keys, cn, edges);
		size_t n = 0;
		while(n < LG_KEYS_MAX && lg_keys_next(&it, &p->kf[edges][n]))
			n++;
		p->nkf[edges] = p->q->nkf[edges] = n;
	}
	return 0;
}

// 0, or the failure of a query or filter text that is too long (reported at long_at) or not UTF-8 (at its offset from base)
static int check_text(const char *s, size_t limit, size_t long_at, size_t base){
	size_t n = strlen(s), bad;
	if(n > limit)
		return LQ_FAIL(long_at, L_QUERY);
	if((bad = utf8_check((const uint8_t *)s, n)) < n)
		return LQ_FAIL(base + bad, P_UTF8);
	return 0;
}

static lg_err_t compile(lg_t *lg, const char *query, const char *filter, const lg_ql_limits_t *limits, lg_graph_txn_t txn, int meta_ok, lg_ql_t **out){
	P p = { 0 };
	p.meta_ok = meta_ok;
	p.lim = (lg_ql_limits_t){ LG_QL_MAX_QUERY, LG_QL_MAX_ELEMS, LG_QL_MAX_LIST, LG_QL_MAX_TESTS,
	                            LG_QL_MAX_PATH, LG_QL_MAX_NUMBER, LG_QL_MAX_REGEX };
	if(limits){
		if(limits->max_query) p.lim.max_query = limits->max_query;
		if(limits->max_elems && limits->max_elems < p.lim.max_elems) p.lim.max_elems = limits->max_elems; // fixed-size tuple buffers elsewhere
		if(limits->max_list) p.lim.max_list = limits->max_list;
		if(limits->max_tests) p.lim.max_tests = limits->max_tests;
		if(limits->max_path) p.lim.max_path = limits->max_path;
		if(limits->max_number) p.lim.max_number = limits->max_number;
		if(limits->max_regex) p.lim.max_regex = limits->max_regex;
	}
	if(!query)
		query = "";
	p.s = query;
	p.n = strlen(query);
	size_t qlen = p.n;
	int r = check_text(query, p.lim.max_query, p.lim.max_query, 0);
	if(!r && filter)
		r = check_text(filter, p.lim.max_query, qlen + 1, qlen + 1);
	if(!r && !(p.q = calloc(1, sizeof *p.q)))
		r = LQ_NOMEM;
	if(!r)
		r = load_keys(&p, txn);
	if(!r)
		r = parse_query(&p);
	if(!r && filter){
		p.s = filter;
		p.n = strlen(filter);
		p.pos = 0;
		p.base = qlen + 1;
		r = parse_trailer(&p);
	}
	if(!r && p.nreq)
		r = LQ_FAIL(p.base + p.n, P_MISSING);
	if(!r)
		finalize(p.q);
	for(size_t i = 0; i < p.nal; i++)
		free(p.al[i].name);
	free(p.al);
	free(p.parsed);
	for(size_t i = 0; i < p.nreq; i++)
		free(p.req[i]);
	free(p.req);
	if(r){
		lg_ql_free(p.q);
		if(LQ_NOMEM == r)
			return LG_E_NOMEM;
		uint64_t at;
		lg_err_t code;
		const char *msg = fail_text(r, &at, &code);
		lg_set_error_at(lg, code, at, "%s", msg);
		return code;
	}
	*out = p.q;
	return LG_OK;
}

lg_err_t lg_ql_compile(lg_t *lg, const char *query, const char *filter, const lg_ql_limits_t *limits, lg_graph_txn_t txn, lg_ql_t **out){
	return compile(lg, query, filter, limits, txn, 0, out);
}

lg_err_t lg_ql_compile_job(lg_t *lg, const char *query, const char *filter, const lg_ql_limits_t *limits, lg_graph_txn_t txn, lg_ql_t **out){
	return compile(lg, query, filter, limits, txn, 1, out);
}
