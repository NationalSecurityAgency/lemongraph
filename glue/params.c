#define _GNU_SOURCE
#include "params.h"

#include <errno.h>
#include <math.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>
#include <time.h>

#include "arr.h"
#include "jwalk.h"
#include "jwrite.h"

// each type's name (for the route listing) and what a value of it must be (for the 400 message)
static const struct { const char *name, *msg; } types[] = {
	[P_STR] = { "string", "a string" },
	[P_U64] = { "integer", "a non-negative integer" },
	[P_BOOL] = { "boolean", "one of 1, true, t, yes, y, 0, false, f, no, n" },
	[P_NUM] = { "number", "a number" },
	[P_NUM_BOOL] = { "number_bool", "a number, or one of true, t, yes, y, false, f, no, n" },
	[P_TIME] = { "time", "epoch seconds or an ISO 8601 UTC time" },
	[P_LIST] = { "list", "a string or a list of strings" },
	[P_OBJ] = { "object", "a JSON object (accepted in the JSON body only)" },
	[P_BOOL_OBJ] = { "bool_pairs", "a boolean or user:role pairs (in the query string), or a boolean or an object (in the body)" },
};

const char *param_type_name(param_type_t t){
	return (size_t)t < sizeof types / sizeof *types ? types[t].name : "?";
}

static void bad_type(char *err, size_t cap, const param_spec_t *s){
	snprintf(err, cap, "%s must be %s", s->name, types[s->type].msg);
}

static int add_own(params_t *p, void *m){
	if(!m)
		return PARAMS_NOMEM;
	void **o = lg_grow(p->own, &p->cown, p->nown + 1, sizeof *o, 8);
	if(!o){
		free(m);
		return PARAMS_NOMEM;
	}
	p->own = o;
	p->own[p->nown++] = m;
	return PARAMS_OK;
}

void params_free(params_t *p){
	for(size_t i = 0; i < p->nown; i++)
		free(p->own[i]);
	free(p->own);
	free(p->v);
	memset(p, 0, sizeof *p);
}

const param_val_t *params_get(const params_t *p, const char *name){
	for(size_t i = 0; i < p->n; i++)
		if(!strcmp(p->spec[i].name, name))
			return &p->v[i];
	return NULL;
}

void params_store(const params_t *p, void *dst){
	for(size_t i = 0; i < p->n; i++){
		const param_spec_t *s = &p->spec[i];
		const param_val_t *v = &p->v[i];
		if(!v->set || s->bind == BIND_NONE)
			continue;
		char *at = (char *)dst + s->off;
		switch(s->bind){
		case BIND_STR:  *(const char **)at = v->s; break;
		case BIND_LIST: *(const char *const **)at = v->list; break;
		case BIND_U64:  *(uint64_t *)at = v->u; break;
		case BIND_SIZE: *(size_t *)at = (size_t)v->u; break;
		case BIND_INT:  *(int *)at = v->b; break;
		case BIND_I64:  *(int64_t *)at = v->t; break;
		case BIND_NONE: break;
		}
	}
}

// epoch seconds (decimal) or ISO 8601 UTC (YYYY-MM-DD[Thh:mm:ss[.f]][Z]) to microseconds; 0 on success
static int parse_when(const char *v, int64_t *us){
	char *end;
	if(*v >= '0' && *v <= '9' && !strchr(v, '-') && !strchr(v, ':')){
		errno = 0;
		double d = strtod(v, &end);
		if(*end || errno || d < 0 || d > 9e12)
			return -1;
		*us = (int64_t)(d * 1e6);
		return 0;
	}
	struct tm tm = { 0 };
	int n = 0;
	if(sscanf(v, "%4d-%2d-%2d%n", &tm.tm_year, &tm.tm_mon, &tm.tm_mday, &n) != 3)
		return -1;
	v += n;
	if(*v == 'T' || *v == ' '){
		int m = 0;
		if(sscanf(v + 1, "%2d:%2d:%2d%n", &tm.tm_hour, &tm.tm_min, &tm.tm_sec, &m) != 3)
			return -1;
		v += 1 + m;
	}
	int64_t frac = 0;
	if(*v == '.'){
		int64_t scale = 100000;
		for(v++; *v >= '0' && *v <= '9'; v++, scale /= 10)
			frac += (*v - '0') * scale;
	}
	if(*v == 'Z')
		v++;
	if(*v || tm.tm_mon < 1 || tm.tm_mon > 12 || tm.tm_mday < 1 || tm.tm_mday > 31 || tm.tm_hour > 23 || tm.tm_min > 59 || tm.tm_sec > 60)
		return -1;
	tm.tm_year -= 1900;
	tm.tm_mon -= 1;
	time_t t = timegm(&tm);
	if(t == (time_t)-1)
		return -1;
	*us = (int64_t)t * 1000000 + frac;
	return 0;
}

// a boolean word, in any case: 1 for true, t, yes, y; 0 for false, f, no, n; -1 for anything else
static int bool_word(const char *txt){
	static const char *const words[] = { "false", "f", "no", "n", "true", "t", "yes", "y" };
	for(size_t i = 0; i < sizeof words / sizeof *words; i++)
		if(!strcasecmp(txt, words[i]))
			return i >= 4;
	return -1;
}

// one scalar from its text (a query value, or a JSON number's text); string types are borrowed
static int scalar_text(const param_spec_t *s, param_val_t *v, const char *txt, char *err, size_t cap){
	char *end;
	int b;
	switch(s->type){
	case P_STR:
	case P_LIST:
		v->s = txt;
		break;
	case P_U64:
		errno = 0;
		if(*txt < '0' || *txt > '9' || (v->u = strtoull(txt, &end, 10), *end || errno)){
			bad_type(err, cap, s);
			return PARAMS_BAD;
		}
		break;
	case P_OBJ:
		bad_type(err, cap, s);
		return PARAMS_BAD;
	case P_BOOL:
	case P_BOOL_OBJ:
		b = !strcmp(txt, "1") ? 1 : !strcmp(txt, "0") ? 0 : bool_word(txt);
		if(b < 0){
			bad_type(err, cap, s);
			return PARAMS_BAD;
		}
		v->b = b;
		break;
	case P_NUM_BOOL:
		if((b = bool_word(txt)) >= 0){
			v->flag = 1;
			v->b = b;
			break;
		}
		/* fall through */
	case P_NUM:
		errno = 0;
		v->d = strtod(txt, &end);
		if(!*txt || *end || errno || !isfinite(v->d)){
			bad_type(err, cap, s);
			return PARAMS_BAD;
		}
		break;
	case P_TIME:
		if(parse_when(txt, &v->t)){
			bad_type(err, cap, s);
			return PARAMS_BAD;
		}
		break;
	}
	v->set = 1;
	return PARAMS_OK;
}

// text of a jsb scalar (type byte first) into a NUL-terminated copy owned by p
static int text_of(params_t *p, const uint8_t *v, size_t vn, const char **out){
	char *c = malloc(vn);
	if(c){
		memcpy(c, v + 1, vn - 1);
		c[vn - 1] = 0;
	}
	int r = add_own(p, c);
	if(!r)
		*out = c;
	return r;
}

static int body_value(params_t *p, size_t i, const uint8_t *v, size_t vn, char *err, size_t cap){
	const param_spec_t *s = &p->spec[i];
	param_val_t *pv = &p->v[i];
	const char *txt;
	int r;
	if(v[0] == JSB_NULL)
		return PARAMS_OK;
	const int is_bool = v[0] == JSB_TRUE || v[0] == JSB_FALSE;
	int text = 0, boolean = 0; // taken as text (by scalar_text) or as a boolean
	switch(s->type){
	case P_STR:
		text = v[0] == JSB_STR;
		break;
	case P_U64:
	case P_NUM:
		text = v[0] == JSB_NUM;
		break;
	case P_TIME:
		text = v[0] == JSB_NUM || v[0] == JSB_STR;
		break;
	case P_NUM_BOOL:
		text = v[0] == JSB_NUM;
		boolean = pv->flag = is_bool;
		break;
	case P_BOOL:
		boolean = is_bool;
		break;
	case P_OBJ:
	case P_BOOL_OBJ:
		if(v[0] == JSB_OBJ){
			uint8_t *o = malloc(vn);
			if(!o)
				return PARAMS_NOMEM;
			memcpy(o, v, vn);
			if((r = add_own(p, o)))
				return r;
			pv->obj = o;
			pv->obj_len = vn;
			pv->set = 1;
			return PARAMS_OK;
		}
		boolean = s->type == P_BOOL_OBJ && is_bool;
		break;
	case P_LIST: {
		const uint8_t *e = v;
		size_t en = vn, cnt = 1;
		lg_jw_t w = { NULL, NULL, NULL };
		if(v[0] == JSB_ARR){
			w = (lg_jw_t){ v + 1, v + vn, NULL };
			cnt = 0;
			const uint8_t *x;
			size_t xn;
			lg_jw_t c = w;
			while(c.p < c.end && *c.p != JSB_ARR_END){
				if(!lg_jw_value(&c, &x, &xn) || x[0] != JSB_STR)
					goto bad;
				cnt++;
			}
		}else if(v[0] != JSB_STR)
			break;
		const char **l = malloc((cnt + 1) * sizeof *l);
		if((r = add_own(p, l)))
			return r;
		size_t k = 0;
		if(v[0] == JSB_ARR){
			while(w.p < w.end && *w.p != JSB_ARR_END){
				lg_jw_value(&w, &e, &en);
				if((r = text_of(p, e, en, &l[k++])))
					return r;
			}
		}else if((r = text_of(p, e, en, &l[k++])))
			return r;
		l[k] = NULL;
		pv->list = l;
		pv->set = 1;
		return PARAMS_OK;
	}
	}
	if(text){
		if((r = text_of(p, v, vn, &txt)))
			return r;
		return scalar_text(s, pv, txt, err, cap);
	}
	if(boolean){
		pv->b = v[0] == JSB_TRUE;
		pv->set = 1;
		return PARAMS_OK;
	}
bad:
	bad_type(err, cap, s);
	return PARAMS_BAD;
}

static int find(const param_spec_t *spec, size_t n, const char *name, size_t len){
	for(size_t i = 0; i < n; i++)
		if(strlen(spec[i].name) == len && !memcmp(spec[i].name, name, len))
			return (int)i;
	return -1;
}

static int is_cred(const char *k, size_t n){
	return (n == 4 && !memcmp(k, "user", 4)) || (n == 4 && !memcmp(k, "role", 4));
}

// appends val to v's list, made with room for all nq query values on first use
static int list_push(params_t *p, param_val_t *v, const char *val, size_t nq){
	if(!v->list){
		const char **l = calloc(nq + 1, sizeof *l);
		int r = add_own(p, l);
		if(r)
			return r;
		v->list = l;
		v->set = 1;
	}
	size_t n = 0;
	while(v->list[n])
		n++;
	((const char **)v->list)[n] = val;
	return PARAMS_OK;
}

// P_BOOL_OBJ in the query: one boolean, or any number of "name:value" pairs (kept in `list`); the two do not mix
static int bool_or_pair(params_t *p, const param_spec_t *s, param_val_t *v, const char *val, size_t nq, char *err, size_t cap){
	const char *colon = strchr(val, ':');
	if(!colon){
		int had = v->set && !v->list, b = v->b;
		int r = scalar_text(s, v, val, err, cap);
		if(r)
			return r;
		if(v->list){
			snprintf(err, cap, "parameter '%s' mixes a boolean with user:role pairs", s->name);
			return PARAMS_BAD;
		}
		if(had && b != v->b){
			snprintf(err, cap, "parameter '%s' given both true and false", s->name);
			return PARAMS_BAD;
		}
		return PARAMS_OK;
	}
	if(v->set && !v->list){
		snprintf(err, cap, "parameter '%s' mixes a boolean with user:role pairs", s->name);
		return PARAMS_BAD;
	}
	if(colon == val || !colon[1] || strchr(colon + 1, ':')){
		snprintf(err, cap, "parameter '%s' pairs must be user:role with exactly one ':' and neither part empty", s->name);
		return PARAMS_BAD;
	}
	return list_push(p, v, val, nq);
}

// user:role pairs -> {user: [role, ...]} as jsb without a document end, in `obj`; a user's pairs accumulate under one key
static int pairs_to_obj(params_t *p, param_val_t *v){
	const char *const *pairs = v->list;
	lg_jbuf_t b = { 0 };
	lg_jbuf_byte(&b, JSB_OBJ);
	for(size_t i = 0; pairs[i]; i++){
		size_t un = (size_t)(strchr(pairs[i], ':') - pairs[i]);
		size_t j = 0;
		while(j < i && !(strchr(pairs[j], ':') - pairs[j] == (ptrdiff_t)un && !memcmp(pairs[j], pairs[i], un)))
			j++;
		if(j < i)
			continue; // the user's first pair emitted all of their roles
		lg_w_keyn(&b, pairs[i], un);
		lg_jbuf_byte(&b, JSB_ARR);
		for(size_t k = i; pairs[k]; k++){
			const char *ck = strchr(pairs[k], ':');
			if((size_t)(ck - pairs[k]) != un || memcmp(pairs[k], pairs[i], un))
				continue;
			lg_w_cstr(&b, ck + 1);
		}
		lg_jbuf_byte(&b, JSB_ARR_END);
	}
	lg_jbuf_byte(&b, JSB_OBJ_END);
	if(b.err){
		lg_jbuf_free(&b);
		return PARAMS_NOMEM;
	}
	int r = add_own(p, b.p);
	if(!r){
		v->obj = b.p;
		v->obj_len = b.n;
	}
	return r;
}

static void unknown_param(const params_t *p, const char *k, size_t kn, char *err, size_t cap){
	int n = snprintf(err, cap, "unknown parameter '%.*s'; this route takes", (int)(kn > 60 ? 60 : kn), k);
	for(size_t i = 0; i < p->n && n > 0 && (size_t)n < cap; i++)
		n += snprintf(err + n, cap - (size_t)n, "%s %s", i ? "," : "", p->spec[i].name);
}

static int resolve_query(params_t *p, const param_kv_t *q, size_t nq, char *err, size_t cap){
	for(size_t j = 0; j < nq; j++){
		const char *k = q[j].key, *val = q[j].val;
		if(is_cred(k, strlen(k)))
			continue; // credentials: read by the caller
		int i = find(p->spec, p->n, k, strlen(k));
		if(i < 0){
			unknown_param(p, k, strlen(k), err, cap);
			return PARAMS_BAD;
		}
		const param_spec_t *s = &p->spec[i];
		param_val_t *v = &p->v[i];
		if(v->pinned && s->type != P_LIST && s->type != P_BOOL_OBJ){
			snprintf(err, cap, "parameter '%s' given more than once", s->name);
			return PARAMS_BAD;
		}
		v->pinned = 1;
		if(!*val)
			continue;
		int r = s->type == P_LIST ? list_push(p, v, val, nq)
		      : s->type == P_BOOL_OBJ ? bool_or_pair(p, s, v, val, nq, err, cap)
		      : scalar_text(s, v, val, err, cap);
		if(r)
			return r;
	}
	for(size_t i = 0; i < p->n; i++){
		if(p->spec[i].type == P_BOOL_OBJ && p->v[i].list){
			int r = pairs_to_obj(p, &p->v[i]);
			if(r)
				return r;
		}
	}
	// an emptied list is still a list: pinned and empty
	for(size_t i = 0; i < p->n; i++){
		if(p->spec[i].type == P_LIST && p->v[i].pinned && !p->v[i].list){
			const char **l = calloc(1, sizeof *l);
			int r = add_own(p, l);
			if(r)
				return r;
			p->v[i].list = l;
			p->v[i].set = 1;
		}
	}
	return PARAMS_OK;
}

static int resolve_body(params_t *p, const uint8_t *body, size_t len, char *err, size_t cap){
	static const char notobj[] = "request body must be a JSON object";
	if(len < 3 || body[0] != JSB_OBJ || body[len - 1] != JSB_DOC_END){
		snprintf(err, cap, "%s", notobj);
		return PARAMS_BAD;
	}
	lg_jw_t top = { body, body + len - 1, NULL };
	const uint8_t *obj, *k, *v;
	size_t on, kn, vn;
	if(!lg_jw_value(&top, &obj, &on) || top.p != top.end){
		snprintf(err, cap, "%s", notobj);
		return PARAMS_BAD;
	}
	lg_jw_t w = { obj + 1, obj + on, NULL };
	int r;
	while((r = lg_jw_member(&w, &k, &kn, &v, &vn)) > 0){
		if(is_cred((const char *)k, kn)){
			snprintf(err, cap, "'%.*s' is a query parameter only, not a body field", (int)(kn > 60 ? 60 : kn), (const char *)k);
			return PARAMS_BAD;
		}
		int i = find(p->spec, p->n, (const char *)k, kn);
		if(i < 0){
			unknown_param(p, (const char *)k, kn, err, cap);
			return PARAMS_BAD;
		}
		if(p->spec[i].type == P_BOOL_OBJ && p->v[i].set && p->v[i].pinned){
			snprintf(err, cap, "parameter '%s' given in both the query string and the body", p->spec[i].name);
			return PARAMS_BAD;
		}
		if(p->v[i].pinned)
			continue; // the query won
		p->v[i] = (param_val_t){ 0 }; // a repeated body key: its last occurrence is the one taken
		int rc = body_value(p, (size_t)i, v, vn, err, cap);
		if(rc)
			return rc;
	}
	if(r < 0){
		snprintf(err, cap, "%s", notobj);
		return PARAMS_BAD;
	}
	return PARAMS_OK;
}

int params_resolve(const param_spec_t *spec, size_t n, const param_kv_t *query, size_t nquery,
                   const uint8_t *body, size_t body_len, params_t *out, char *err, size_t cap){
	memset(out, 0, sizeof *out);
	out->spec = spec;
	out->n = n;
	out->v = calloc(n ? n : 1, sizeof *out->v);
	if(!out->v)
		return PARAMS_NOMEM;
	int r = resolve_query(out, query, nquery, err, cap);
	if(!r && body_len)
		r = resolve_body(out, body, body_len, err, cap);
	if(r)
		params_free(out);
	return r;
}
