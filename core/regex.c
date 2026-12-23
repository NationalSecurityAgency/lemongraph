#include <stdlib.h>
#include <string.h>

#include "ascii.h"
#include "lg_error.h"
#include "regex.h"

enum { I_CHAR, I_CHARI, I_ANY, I_ANYNL, I_CLASS, I_SPLIT, I_JMP, I_ASSERT, I_MATCH };
enum { A_BOL, A_EOL, A_BOT, A_EOT, A_WB, A_NWB };
enum { B_DIGIT = 1, B_NDIGIT = 2, B_WORD = 4, B_NWORD = 8, B_SPACE = 16, B_NSPACE = 32 };

typedef struct { uint8_t op, arg; int32_t x, y; } inst_t;
typedef struct { uint32_t start, n; uint8_t neg, bi; } class_t;

struct lg_re {
	inst_t *prog;
	size_t np;
	class_t *cls;
	uint32_t *rng; // lo, hi pairs
	unsigned flags;
};

#define INF ((size_t)-1)
#define SAT 1000000000u

/* ---------------------------------------------------------------- utf-8 */

// length of the sequence at s[i], or 0 if invalid
size_t lg_utf8_dec(const uint8_t *s, size_t n, size_t i, uint32_t *cp){
	uint8_t c = s[i];
	size_t k;
	uint32_t v, min;
	if(c < 0x80){ *cp = c; return 1; }
	else if(c >= 0xc2 && c <= 0xdf){ k = 1; v = c & 0x1f; min = 0x80; }
	else if(c >= 0xe0 && c <= 0xef){ k = 2; v = c & 0x0f; min = 0x800; }
	else if(c >= 0xf0 && c <= 0xf4){ k = 3; v = c & 0x07; min = 0x10000; }
	else return 0;
	if(i + k >= n)
		return 0;
	for(size_t j = 1; j <= k; j++){
		if((s[i + j] & 0xc0) != 0x80)
			return 0;
		v = (v << 6) | (s[i + j] & 0x3f);
	}
	if(v < min || v > 0x10ffff || (v >= 0xd800 && v <= 0xdfff))
		return 0;
	*cp = v;
	return k + 1;
}

int lg_text_valid(const char *s, size_t n, size_t max){
	if(!n || n > max)
		return 0;
	for(size_t i = 0; i < n;){
		uint32_t cp;
		size_t k = lg_utf8_dec((const uint8_t *)s, n, i, &cp);
		if(!k || cp < 0x20 || cp == 0x7f)
			return 0;
		i += k;
	}
	return 1;
}

/* ---------------------------------------------------------------- compiler */

typedef struct {
	const uint8_t *s;
	size_t n, pos;
	unsigned flags;
	lg_re_limits_t lim;
	inst_t *prog;
	size_t np, pcap;
	class_t *cls;
	size_t ncls, ccap;
	uint32_t *rng;
	size_t nrng, rcap;
	size_t depth, errpos;
} C;

// the parser's private status: 0, an LG_RE_* kind (negative) or RE_NOMEM; lg_re_compile turns it into an lg_err_t
#define RE_NOMEM (-100)
#define ERR(c, code, at) do{ (c)->errpos = (at); return (code); }while(0)

static int is_alnum(int c){ return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9'); }

static void skip_verbose(C *c){
	if(!(c->flags & LG_RE_X))
		return;
	while(c->pos < c->n){
		int ch = c->s[c->pos];
		if(is_ws(ch))
			c->pos++;
		else if(ch == '#'){
			while(c->pos < c->n && c->s[c->pos] != '\n')
				c->pos++;
		}else
			break;
	}
}

static int emit(C *c, uint8_t op, uint8_t arg, int32_t x, int32_t y){
	if(c->np >= c->lim.max_prog)
		ERR(c, LG_RE_TOO_BIG, c->pos);
	if(c->np == c->pcap){
		size_t cap = c->pcap ? c->pcap * 2 : 32;
		inst_t *p = realloc(c->prog, cap * sizeof *p);
		if(!p)
			return RE_NOMEM;
		c->prog = p;
		c->pcap = cap;
	}
	c->prog[c->np++] = (inst_t){ op, arg, x, y };
	return 0;
}

static int insert_at(C *c, size_t at, uint8_t op, int32_t x, int32_t y){
	int r = emit(c, I_MATCH, 0, 0, 0);
	if(r)
		return r;
	memmove(c->prog + at + 1, c->prog + at, (c->np - 1 - at) * sizeof *c->prog);
	c->prog[at] = (inst_t){ op, 0, x, y };
	return 0;
}

static int emit_lit(C *c, uint32_t cp){
	if((c->flags & LG_RE_I) && ((cp >= 'a' && cp <= 'z') || (cp >= 'A' && cp <= 'Z')))
		return emit(c, I_CHARI, 0, (int32_t)(cp | 0x20), 0);
	return emit(c, I_CHAR, 0, (int32_t)cp, 0);
}

static int add_class(C *c, class_t k){
	if(c->ncls == c->ccap){
		size_t cap = c->ccap ? c->ccap * 2 : 8;
		class_t *p = realloc(c->cls, cap * sizeof *p);
		if(!p)
			return RE_NOMEM;
		c->cls = p;
		c->ccap = cap;
	}
	c->cls[c->ncls++] = k;
	return emit(c, I_CLASS, 0, (int32_t)(c->ncls - 1), 0);
}

static int add_range(C *c, uint32_t lo, uint32_t hi){
	if(c->nrng + 2 > c->rcap){
		size_t cap = c->rcap ? c->rcap * 2 : 32;
		uint32_t *p = realloc(c->rng, cap * sizeof *p);
		if(!p)
			return RE_NOMEM;
		c->rng = p;
		c->rcap = cap;
	}
	c->rng[c->nrng++] = lo;
	c->rng[c->nrng++] = hi;
	return 0;
}

enum { E_CP, E_BI, E_ASSERT };
typedef struct { int kind; uint32_t cp; unsigned bi; int assertion; } esc_t;

static int parse_hex(C *c, int digits, uint32_t *cp, size_t at){
	uint32_t v = 0;
	for(int i = 0; i < digits; i++){
		int h = c->pos < c->n ? hexval(c->s[c->pos]) : -1;
		if(h < 0)
			ERR(c, LG_RE_SYNTAX, at);
		v = (v << 4) | (uint32_t)h;
		c->pos++;
	}
	if(v > 0x10ffff || (v >= 0xd800 && v <= 0xdfff))
		ERR(c, LG_RE_SYNTAX, at);
	*cp = v;
	return 0;
}

// pos is just past the backslash
static int parse_escape(C *c, int in_class, esc_t *e){
	size_t at = c->pos - 1;
	if(c->pos >= c->n)
		ERR(c, LG_RE_SYNTAX, at);
	int ch = c->s[c->pos];
	*e = (esc_t){ E_CP, 0, 0, 0 };
	if(ch >= 0x80){
		size_t l = lg_utf8_dec(c->s, c->n, c->pos, &e->cp);
		c->pos += l;
		return 0;
	}
	c->pos++;
	switch(ch){
	case 'd': e->kind = E_BI; e->bi = B_DIGIT; return 0;
	case 'D': e->kind = E_BI; e->bi = B_NDIGIT; return 0;
	case 'w': e->kind = E_BI; e->bi = B_WORD; return 0;
	case 'W': e->kind = E_BI; e->bi = B_NWORD; return 0;
	case 's': e->kind = E_BI; e->bi = B_SPACE; return 0;
	case 'S': e->kind = E_BI; e->bi = B_NSPACE; return 0;
	case 'b':
		if(in_class){ e->cp = 8; return 0; }
		e->kind = E_ASSERT; e->assertion = A_WB;
		return 0;
	case 'B':
		if(in_class)
			ERR(c, LG_RE_SYNTAX, at);
		e->kind = E_ASSERT; e->assertion = A_NWB;
		return 0;
	case 'A':
	case 'Z':
		if(in_class)
			ERR(c, LG_RE_SYNTAX, at);
		e->kind = E_ASSERT; e->assertion = ch == 'A' ? A_BOT : A_EOT;
		return 0;
	case 'n': e->cp = 10; return 0;
	case 't': e->cp = 9; return 0;
	case 'r': e->cp = 13; return 0;
	case 'f': e->cp = 12; return 0;
	case 'v': e->cp = 11; return 0;
	case 'a': e->cp = 7; return 0;
	case '0': {
		uint32_t v = 0;
		for(int i = 0; i < 2 && c->pos < c->n && c->s[c->pos] >= '0' && c->s[c->pos] <= '7'; i++)
			v = v * 8 + (uint32_t)(c->s[c->pos++] - '0');
		e->cp = v;
		return 0;
	}
	case '1': case '2': case '3': case '4': case '5': case '6': case '7': case '8': case '9':
		ERR(c, LG_RE_UNSUPPORTED, at);
	case 'x': return parse_hex(c, 2, &e->cp, at);
	case 'u': return parse_hex(c, 4, &e->cp, at);
	case 'U': return parse_hex(c, 8, &e->cp, at);
	default:
		if(is_alnum(ch))
			ERR(c, LG_RE_SYNTAX, at);
		e->cp = (uint32_t)ch;
		return 0;
	}
}

// one class member: an escape or a code point
static int class_item(C *c, esc_t *e){
	if(c->s[c->pos] == '\\'){
		c->pos++;
		return parse_escape(c, 1, e);
	}
	*e = (esc_t){ E_CP, 0, 0, 0 };
	c->pos += lg_utf8_dec(c->s, c->n, c->pos, &e->cp);
	return 0;
}

static int parse_class(C *c){
	size_t open = c->pos++;
	class_t k = { (uint32_t)c->nrng, 0, 0, 0 };
	if(c->pos < c->n && c->s[c->pos] == '^'){
		k.neg = 1;
		c->pos++;
	}
	int first = 1;
	for(;;){
		if(c->pos >= c->n)
			ERR(c, LG_RE_SYNTAX, open);
		if(c->s[c->pos] == ']' && !first){
			c->pos++;
			break;
		}
		first = 0;
		esc_t lo, hi;
		size_t at = c->pos;
		int r = class_item(c, &lo);
		if(r)
			return r;
		int dash = c->pos + 1 < c->n && c->s[c->pos] == '-' && c->s[c->pos + 1] != ']';
		if(lo.kind == E_BI){
			if(dash)
				ERR(c, LG_RE_SYNTAX, at);
			k.bi |= lo.bi;
			continue;
		}
		if(!dash){
			if((r = add_range(c, lo.cp, lo.cp)))
				return r;
			continue;
		}
		c->pos++;
		if((r = class_item(c, &hi)))
			return r;
		if(hi.kind == E_BI || hi.cp < lo.cp)
			ERR(c, LG_RE_SYNTAX, at);
		if((r = add_range(c, lo.cp, hi.cp)))
			return r;
	}
	k.n = (uint32_t)((c->nrng - k.start) / 2);
	return add_class(c, k);
}

// quantifier at c->pos? 1 with *min, *max, *len, else 0 (a '{' that is not a range is a literal)
static int peek_quant(const C *c, size_t *min, size_t *max, size_t *len){
	if(c->pos >= c->n)
		return 0;
	switch(c->s[c->pos]){
	case '*': *min = 0; *max = INF; *len = 1; return 1;
	case '+': *min = 1; *max = INF; *len = 1; return 1;
	case '?': *min = 0; *max = 1; *len = 1; return 1;
	case '{': break;
	default: return 0;
	}
	size_t i = c->pos + 1, lo = 0, hi = 0, nlo = 0, nhi = 0;
	if(i < c->n && c->s[i] == '}')
		return 0;
	while(i < c->n && c->s[i] >= '0' && c->s[i] <= '9'){
		lo = lo * 10 + (size_t)(c->s[i++] - '0');
		if(lo > SAT) lo = SAT;
		nlo++;
	}
	int comma = i < c->n && c->s[i] == ',';
	if(comma){
		i++;
		while(i < c->n && c->s[i] >= '0' && c->s[i] <= '9'){
			hi = hi * 10 + (size_t)(c->s[i++] - '0');
			if(hi > SAT) hi = SAT;
			nhi++;
		}
	}
	if(i >= c->n || c->s[i] != '}')
		return 0;
	*min = nlo ? lo : 0;
	*max = comma ? (nhi ? hi : INF) : (nlo ? lo : 0);
	*len = i + 1 - c->pos;
	return 1;
}

static int append_tpl(C *c, const inst_t *tpl, size_t L){
	for(size_t i = 0; i < L; i++){
		int r = emit(c, tpl[i].op, tpl[i].arg, tpl[i].x, tpl[i].y);
		if(r)
			return r;
	}
	return 0;
}

// repeats the code emitted since s
static int apply_rep(C *c, size_t s, size_t min, size_t max, size_t qpos){
	size_t L = c->np - s;
	if(max != INF && min > max)
		ERR(c, LG_RE_SYNTAX, qpos);
	if((max != INF && max > c->lim.max_repeat) || (max == INF && min > c->lim.max_repeat) || min > c->lim.max_repeat)
		ERR(c, LG_RE_TOO_MANY, qpos);
	if(max == 0){
		c->np = s;
		return 0;
	}
	if(L == 0 || (min == 1 && max == 1))
		return 0;
	unsigned long long total;
	if(max == INF)
		total = min == 0 ? L + 2 : (unsigned long long)min * L + 1;
	else
		total = (unsigned long long)min * L + (unsigned long long)(max - min) * (L + 1);
	if(s + total > c->lim.max_prog)
		ERR(c, LG_RE_TOO_BIG, qpos);
	inst_t *tpl = malloc(L * sizeof *tpl);
	if(!tpl)
		return RE_NOMEM;
	memcpy(tpl, c->prog + s, L * sizeof *tpl);
	c->np = s;
	int r = 0;
	if(max == INF){
		if(min == 0){
			r = emit(c, I_SPLIT, 0, 1, (int32_t)(L + 2));
			if(!r) r = append_tpl(c, tpl, L);
			if(!r) r = emit(c, I_JMP, 0, -(int32_t)(L + 1), 0);
		}else{
			for(size_t i = 0; !r && i < min; i++)
				r = append_tpl(c, tpl, L);
			if(!r) r = emit(c, I_SPLIT, 0, -(int32_t)L, 1);
		}
	}else{
		for(size_t i = 0; !r && i < min; i++)
			r = append_tpl(c, tpl, L);
		size_t k = max - min;
		size_t *sp = k ? malloc(k * sizeof *sp) : NULL;
		if(k && !sp)
			r = RE_NOMEM;
		for(size_t i = 0; !r && i < k; i++){
			sp[i] = c->np;
			r = emit(c, I_SPLIT, 0, 1, 0);
			if(!r) r = append_tpl(c, tpl, L);
		}
		for(size_t i = 0; !r && i < k; i++)
			c->prog[sp[i]].y = (int32_t)(c->np - sp[i]);
		free(sp);
	}
	free(tpl);
	return r;
}

static int parse_alt(C *c);

static int parse_atom(C *c, int *quantifiable){
	*quantifiable = 1;
	size_t at = c->pos;
	int ch = c->s[c->pos];
	uint32_t cp;
	size_t l, q1, q2, q3;
	switch(ch){
	case '(': {
		c->pos++;
		if(c->pos < c->n && c->s[c->pos] == '?'){
			if(c->pos + 1 < c->n && c->s[c->pos + 1] == ':')
				c->pos += 2;
			else
				ERR(c, LG_RE_UNSUPPORTED, at);
		}
		if(++c->depth > c->lim.max_depth)
			ERR(c, LG_RE_TOO_DEEP, at);
		int r = parse_alt(c);
		if(r)
			return r;
		c->depth--;
		if(c->pos >= c->n || c->s[c->pos] != ')')
			ERR(c, LG_RE_SYNTAX, at);
		c->pos++;
		return 0;
	}
	case '[': return parse_class(c);
	case '.':
		c->pos++;
		return emit(c, (c->flags & LG_RE_S) ? I_ANYNL : I_ANY, 0, 0, 0);
	case '^':
		c->pos++;
		*quantifiable = 0;
		return emit(c, I_ASSERT, A_BOL, 0, 0);
	case '$':
		c->pos++;
		*quantifiable = 0;
		return emit(c, I_ASSERT, A_EOL, 0, 0);
	case '\\': {
		esc_t e;
		c->pos++;
		int r = parse_escape(c, 0, &e);
		if(r)
			return r;
		if(e.kind == E_ASSERT){
			*quantifiable = 0;
			return emit(c, I_ASSERT, (uint8_t)e.assertion, 0, 0);
		}
		if(e.kind == E_BI)
			return add_class(c, (class_t){ 0, 0, 0, (uint8_t)e.bi });
		return emit_lit(c, e.cp);
	}
	case '*': case '+': case '?':
		ERR(c, LG_RE_SYNTAX, at);
	case '{':
		if(peek_quant(c, &q1, &q2, &q3))
			ERR(c, LG_RE_SYNTAX, at);
		c->pos++;
		return emit_lit(c, '{');
	default:
		l = lg_utf8_dec(c->s, c->n, c->pos, &cp);
		c->pos += l;
		return emit_lit(c, cp);
	}
}

static int parse_cat(C *c){
	for(;;){
		skip_verbose(c);
		if(c->pos >= c->n || c->s[c->pos] == '|' || c->s[c->pos] == ')')
			return 0;
		size_t s = c->np;
		int quantifiable;
		int r = parse_atom(c, &quantifiable);
		if(r)
			return r;
		skip_verbose(c);
		size_t min, max, len, qpos = c->pos;
		if(!peek_quant(c, &min, &max, &len))
			continue;
		if(!quantifiable)
			ERR(c, LG_RE_SYNTAX, qpos);
		c->pos += len;
		if(c->pos < c->n && c->s[c->pos] == '?')
			c->pos++;
		else if(c->pos < c->n && c->s[c->pos] == '+')
			ERR(c, LG_RE_SYNTAX, c->pos);
		if((r = apply_rep(c, s, min, max, qpos)))
			return r;
		skip_verbose(c);
		if(peek_quant(c, &min, &max, &len))
			ERR(c, LG_RE_SYNTAX, c->pos);
	}
}

static int parse_alt(C *c){
	size_t bstart = c->np;
	size_t *jmps = NULL, nj = 0;
	int r = parse_cat(c);
	while(!r && c->pos < c->n && c->s[c->pos] == '|'){
		c->pos++;
		size_t *x = realloc(jmps, (nj + 1) * sizeof *jmps);
		if(!x){
			r = RE_NOMEM;
			break;
		}
		jmps = x;
		if((r = insert_at(c, bstart, I_SPLIT, 1, 0)))
			break;
		jmps[nj++] = c->np;
		if((r = emit(c, I_JMP, 0, 0, 0)))
			break;
		c->prog[bstart].y = (int32_t)(c->np - bstart);
		bstart = c->np;
		r = parse_cat(c);
	}
	for(size_t i = 0; !r && i < nj; i++)
		c->prog[jmps[i]].x = (int32_t)(c->np - jmps[i]);
	free(jmps);
	return r;
}

void lg_re_free(lg_re_t *re){
	if(!re)
		return;
	free(re->prog);
	free(re->cls);
	free(re->rng);
	free(re);
}

lg_err_t lg_re_compile(const void *pat, size_t n, unsigned flags, const lg_re_limits_t *lim, lg_re_t **out, size_t *errpos, int *kind){
	C c = { 0 };
	c.lim = (lg_re_limits_t){ LG_RE_MAX_PATTERN, LG_RE_MAX_PROG, LG_RE_MAX_DEPTH, LG_RE_MAX_REPEAT };
	if(lim){
		if(lim->max_pattern) c.lim.max_pattern = lim->max_pattern;
		if(lim->max_prog) c.lim.max_prog = lim->max_prog;
		if(lim->max_depth) c.lim.max_depth = lim->max_depth;
		if(lim->max_repeat) c.lim.max_repeat = lim->max_repeat;
	}
	if(c.lim.max_depth > 1000)
		c.lim.max_depth = 1000;
	if(c.lim.max_prog > 1000000)
		c.lim.max_prog = 1000000;
	c.s = pat;
	c.n = n;
	c.flags = flags;
	int r = 0;
	if(n > c.lim.max_pattern){
		c.errpos = c.lim.max_pattern;
		r = LG_RE_TOO_LONG;
	}
	for(size_t i = 0; !r && i < n;){
		uint32_t cp;
		size_t l = lg_utf8_dec(c.s, n, i, &cp);
		if(!l){
			c.errpos = i;
			r = LG_RE_SYNTAX;
		}
		i += l;
	}
	if(!r)
		r = parse_alt(&c);
	if(!r && c.pos < c.n){
		c.errpos = c.pos; // unmatched ')'
		r = LG_RE_SYNTAX;
	}
	if(!r)
		r = emit(&c, I_MATCH, 0, 0, 0);
	if(r){
		free(c.prog);
		free(c.cls);
		free(c.rng);
		if(errpos)
			*errpos = c.errpos;
		if(kind)
			*kind = RE_NOMEM == r ? 0 : r;
		return RE_NOMEM == r ? LG_E_NOMEM : (LG_RE_SYNTAX == r || LG_RE_UNSUPPORTED == r) ? LG_E_PARSE : LG_E_LIMIT;
	}
	lg_re_t *re = calloc(1, sizeof *re);
	if(!re){
		free(c.prog); free(c.cls); free(c.rng);
		if(kind)
			*kind = 0;
		return LG_E_NOMEM;
	}
	re->prog = c.prog;
	re->np = c.np;
	re->cls = c.cls;
	re->rng = c.rng;
	re->flags = flags;
	*out = re;
	return LG_OK;
}

/* ---------------------------------------------------------------- matcher */

typedef struct { uint32_t *dense, *sparse; size_t n; } set_t;

static int in_set(const set_t *s, uint32_t pc){
	uint32_t i = s->sparse[pc];
	return i < s->n && s->dense[i] == pc;
}

static int is_word_byte(int c){ return is_alnum(c) || c == '_'; }

static int class_has(const lg_re_t *re, const class_t *k, uint32_t c){
	const uint32_t *r = re->rng + k->start;
	for(uint32_t i = 0; i < k->n; i++)
		if(c >= r[2 * i] && c <= r[2 * i + 1])
			return 1;
	if(c < 0x80){
		int dig = c >= '0' && c <= '9', word = is_word_byte((int)c), sp = is_ws((int)c);
		if(((k->bi & B_DIGIT) && dig) || ((k->bi & B_NDIGIT) && !dig) || ((k->bi & B_WORD) && word) ||
		   ((k->bi & B_NWORD) && !word) || ((k->bi & B_SPACE) && sp) || ((k->bi & B_NSPACE) && !sp))
			return 1;
	}else if(k->bi & (B_NDIGIT | B_NWORD | B_NSPACE))
		return 1;
	return 0;
}

static int class_match(const lg_re_t *re, const class_t *k, uint32_t c){
	int m = class_has(re, k, c);
	if(!m && (re->flags & LG_RE_I) && ((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')))
		m = class_has(re, k, c ^ 0x20);
	return k->neg ? !m : m;
}

static int assertion(const lg_re_t *re, int a, const uint8_t *s, size_t n, size_t pos){
	switch(a){
	case A_BOL: return pos == 0 || ((re->flags & LG_RE_M) && s[pos - 1] == '\n');
	case A_EOL:
		if(pos == n)
			return 1;
		if(s[pos] != '\n')
			return 0;
		return (re->flags & LG_RE_M) || pos == n - 1;
	case A_BOT: return pos == 0;
	case A_EOT: return pos == n;
	default: {
		int a1 = pos > 0 && is_word_byte(s[pos - 1]), b1 = pos < n && is_word_byte(s[pos]);
		return (a == A_WB) == (a1 != b1);
	}
	}
}

typedef struct {
	const lg_re_t *re;
	const uint8_t *s;
	size_t n;
	uint32_t *stack;
	uint64_t left; // steps remaining
	int found, over;
} V;

#define STEP(v) do{ if((v)->left == 0){ (v)->over = 1; return; } (v)->left--; }while(0)

static void add_thread(V *v, set_t *l, uint32_t pc0, size_t pos){
	size_t sp = 0;
	const inst_t *prog = v->re->prog;
	if(in_set(l, pc0))
		return;
	l->sparse[pc0] = (uint32_t)l->n;
	l->dense[l->n++] = pc0;
	v->stack[sp++] = pc0;
	while(sp){
		uint32_t pc = v->stack[--sp];
		const inst_t *in = &prog[pc];
		STEP(v);
		uint32_t nx[2];
		int k = 0;
		switch(in->op){
		case I_MATCH:
			v->found = 1;
			return;
		case I_JMP: nx[k++] = (uint32_t)((int64_t)pc + in->x); break;
		case I_SPLIT:
			nx[k++] = (uint32_t)((int64_t)pc + in->x);
			nx[k++] = (uint32_t)((int64_t)pc + in->y);
			break;
		case I_ASSERT:
			if(assertion(v->re, in->arg, v->s, v->n, pos))
				nx[k++] = pc + 1;
			break;
		default: break;
		}
		for(int i = 0; i < k; i++){
			if(in_set(l, nx[i]))
				continue;
			l->sparse[nx[i]] = (uint32_t)l->n;
			l->dense[l->n++] = nx[i];
			v->stack[sp++] = nx[i];
		}
	}
}

lg_err_t lg_re_search(const lg_re_t *re, const void *buf, size_t n, uint64_t *used, uint64_t max, int *found){
	uint32_t small[5 * 64];
	size_t np = re->np;
	uint32_t *mem = np <= 64 ? small : malloc(5 * np * sizeof *mem);
	if(!mem)
		return LG_E_NOMEM;
	// no clearing: in_set rejects a stale sparse entry by checking dense[], so the sets start valid at n = 0
	set_t a = { mem, mem + np, 0 }, b = { mem + 2 * np, mem + 3 * np, 0 };
	set_t *cl = &a, *nl = &b;
	uint64_t base = used ? *used : 0;
	V v = { re, buf, n, mem + 4 * np, 0, 0, 0 };
	v.left = max ? (max > base ? max - base : 0) : UINT64_MAX;
	uint64_t start = v.left;
	const uint8_t *s = buf;
	lg_err_t r = LG_OK;
	*found = 0;
	for(size_t i = 0;;){
		add_thread(&v, cl, 0, i);
		if(v.over || v.found)
			break;
		if(i >= n)
			break;
		uint32_t cp;
		size_t l = lg_utf8_dec(s, n, i, &cp);
		if(!l){
			r = LG_E_BAD_ARG;
			break;
		}
		nl->n = 0;
		for(size_t t = 0; t < cl->n && !v.found && !v.over; t++){
			const inst_t *in = &re->prog[cl->dense[t]];
			int ok;
			switch(in->op){
			case I_CHAR: ok = (uint32_t)in->x == cp; break;
			case I_CHARI: ok = (uint32_t)in->x == ((cp >= 'A' && cp <= 'Z') ? cp | 0x20 : cp); break;
			case I_ANY: ok = cp != '\n'; break;
			case I_ANYNL: ok = 1; break;
			case I_CLASS: ok = class_match(re, &re->cls[in->x], cp); break;
			default: continue;
			}
			if(v.left == 0){
				v.over = 1;
				break;
			}
			v.left--;
			if(ok)
				add_thread(&v, nl, cl->dense[t] + 1, i + l);
		}
		if(v.over || v.found)
			break;
		set_t *tmp = cl; cl = nl; nl = tmp;
		i += l;
	}
	if(used)
		*used = base + (start - v.left);
	if(mem != small)
		free(mem);
	if(r)
		return r;
	if(v.over && !v.found)
		return LG_E_LIMIT;
	*found = v.found;
	return LG_OK;
}

size_t lg_re_size(const lg_re_t *re){
	return re->np;
}
