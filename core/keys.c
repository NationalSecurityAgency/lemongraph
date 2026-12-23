#include <stdio.h>
#include <string.h>

#include "jwalk.h"
#include "keys.h"

static const uint8_t DEFAULT_KEYS[] =
	JSB_ARR_S
		JSB_ARR_S JSB_STR_S "stype" JSB_STR_S "svalue" JSB_ARR_END_S
		JSB_ARR_S JSB_STR_S "stype" JSB_STR_S "Svalue" JSB_ARR_END_S
	JSB_ARR_END_S;

const uint8_t *lg_keys_default(size_t *n){
	*n = sizeof DEFAULT_KEYS - 1;
	return DEFAULT_KEYS;
}

int lg_keys_is_default(const void *c, size_t n){
	return n == sizeof DEFAULT_KEYS - 1 && !memcmp(c, DEFAULT_KEYS, n);
}


static int name_ok(const uint8_t *s, size_t n){
	if(!n || n > LG_KEYS_NAME_MAX || !((s[0] | 32) >= 'a' && (s[0] | 32) <= 'z'))
		return 0;
	for(size_t i = 1; i < n; i++)
		if(!(((s[i] | 32) >= 'a' && (s[i] | 32) <= 'z') || (s[i] >= '0' && s[i] <= '9') || s[i] == '_'))
			return 0;
	return 1;
}

static int code_of(uint8_t c, lg_keyfield_t *f){
	char l = (char)(c | 32);
	if(l != 's' && l != 'n' && l != 'b')
		return 0;
	f->code = l;
	f->nullable = c != (uint8_t)l;
	return 1;
}

static int field_at(lg_jw_t *w, lg_keyfield_t *f){
	if(w->p >= w->end || *w->p != JSB_STR)
		return 0;
	w->p++;
	size_t n = lg_jw_text(w);
	const uint8_t *s = w->p;
	w->p += n;
	if(n < 2 || !code_of(s[0], f))
		return 0;
	f->name = s + 1;
	f->nlen = n - 1;
	return name_ok(f->name, f->nlen);
}

/* validates one list at w->p; counts fields */
static int list_ok(lg_jw_t *w){
	if(w->p >= w->end || *w->p++ != JSB_ARR)
		return 0;
	lg_keyfield_t seen[LG_KEYS_MAX], f;
	size_t k = 0;
	while(w->p < w->end && *w->p != JSB_ARR_END){
		if(k == LG_KEYS_MAX || !field_at(w, &f))
			return 0;
		for(size_t i = 0; i < k; i++)
			if(seen[i].nlen == f.nlen && !memcmp(seen[i].name, f.name, f.nlen))
				return 0;
		seen[k++] = f;
	}
	if(w->p >= w->end)
		return 0;
	w->p++;
	return k > 0;
}

lg_err_t lg_keys_valid(const void *c, size_t n){
	lg_jw_t w = { c, (const uint8_t *)c + n, NULL };
	if(!n || *w.p++ != JSB_ARR || !list_ok(&w) || !list_ok(&w) || w.p >= w.end || *w.p++ != JSB_ARR_END || w.p != w.end)
		return LG_E_CORRUPT;
	return LG_OK;
}

/* the nodes (edges = 0) or edges list of a valid compact schema, as a jsb value */
static void list_slice(const void *c, size_t n, int edges, const uint8_t **v, size_t *vn){
	lg_jw_t w = { (const uint8_t *)c + 1, (const uint8_t *)c + n, NULL };
	*v = c;
	*vn = 0;
	lg_jw_value(&w, v, vn);
	if(edges)
		lg_jw_value(&w, v, vn);
}

void lg_keys_iter(lg_keyit_t *it, const void *c, size_t n, int edges){
	const uint8_t *v;
	size_t vn;
	list_slice(c, n, edges, &v, &vn);
	it->p = v + 1; /* past the list's opening marker */
	it->end = (const uint8_t *)c + n;
}

int lg_keys_next(lg_keyit_t *it, lg_keyfield_t *f){
	if(it->p >= it->end || *it->p == JSB_ARR_END)
		return 0;
	lg_jw_t w = { it->p, it->end, NULL };
	int ok = field_at(&w, f);
	it->p = w.p;
	return ok;
}

int lg_keys_equal(const void *a, size_t an, const void *b, size_t bn){
	for(int e = 0; e < 2; e++){
		lg_keyit_t ia, ib;
		lg_keyfield_t fa, fb;
		lg_keys_iter(&ia, a, an, e);
		lg_keys_iter(&ib, b, bn, e);
		for(;;){
			int ma = lg_keys_next(&ia, &fa), mb = lg_keys_next(&ib, &fb);
			if(ma != mb)
				return 0;
			if(!ma)
				break;
			if(fa.code != fb.code || !fa.nullable != !fb.nullable || fa.nlen != fb.nlen || memcmp(fa.name, fb.name, fa.nlen))
				return 0;
		}
	}
	return 1;
}

/* the message for element i of list ("nodes"/"edges"), for the list itself when i is NO_ELEM, or for the whole document
 * when list is NULL */
#define NO_ELEM ((size_t)-1)
static void why_put(char *why, size_t cap, const char *list, size_t i, const char *what){
	if(!why || !cap)
		return;
	if(!list)
		snprintf(why, cap, "%s", what);
	else if(i == NO_ELEM)
		snprintf(why, cap, "%s: %s", list, what);
	else
		snprintf(why, cap, "%s[%zu]: %s", list, i, what);
}

static int key_is(const uint8_t *k, size_t kn, const char *s){ return kn == strlen(s) && !memcmp(k, s, kn); }

static void put_default_list(lg_jbuf_t *out, int edges){
	size_t n, vn;
	const uint8_t *d = lg_keys_default(&n), *v;
	list_slice(d, n, edges, &v, &vn);
	lg_jbuf_add(out, v, vn);
}

static lg_err_t parse_list(const uint8_t *v, size_t vn, int edges, lg_jbuf_t *out, char *why, size_t whycap){
	const char *list = edges ? "edges" : "nodes";
	if(v[0] != JSB_ARR){
		why_put(why, whycap, list, NO_ELEM, "must be an array");
		return LG_E_BAD_ARG;
	}
	lg_jw_t w = { v + 1, v + vn, NULL };
	lg_jbuf_byte(out, JSB_ARR);
	lg_keyfield_t seen[LG_KEYS_MAX];
	size_t k = 0;
	while(w.p < w.end && *w.p != JSB_ARR_END){
		const uint8_t *fv;
		size_t fn;
		if(!lg_jw_value(&w, &fv, &fn) || fv[0] != JSB_OBJ){
			why_put(why, whycap, list, k, "must be an object with name, type and optional nullable");
			return LG_E_BAD_ARG;
		}
		if(k == LG_KEYS_MAX){
			why_put(why, whycap, list, k, "too many key fields (at most 8)");
			return LG_E_BAD_ARG;
		}
		lg_jw_t o = { fv + 1, fv + fn, NULL };
		const uint8_t *key, *val, *name = NULL;
		size_t kn, vl, nlen = 0;
		char code = 0;
		int nullable = edges, m;
		while((m = lg_jw_member(&o, &key, &kn, &val, &vl)) > 0){
			if(key_is(key, kn, "name")){
				if(val[0] != JSB_STR){
					why_put(why, whycap, list, k, "name must be a string");
					return LG_E_BAD_ARG;
				}
				name = val + 1;
				nlen = vl - 1;
			}else if(key_is(key, kn, "type")){
				size_t tl = vl - 1;
				if(val[0] != JSB_STR || !((tl == 6 && (!memcmp(val + 1, "string", 6) || !memcmp(val + 1, "number", 6))) ||
				                          (tl == 7 && !memcmp(val + 1, "boolean", 7)))){
					why_put(why, whycap, list, k, "type must be \"string\", \"number\" or \"boolean\"");
					return LG_E_BAD_ARG;
				}
				code = (char)val[1];
			}else if(key_is(key, kn, "nullable")){
				if(val[0] != JSB_TRUE && val[0] != JSB_FALSE){
					why_put(why, whycap, list, k, "nullable must be a boolean");
					return LG_E_BAD_ARG;
				}
				nullable = val[0] == JSB_TRUE;
			}else{
				why_put(why, whycap, list, k, "unknown member (allowed: name, type, nullable)");
				return LG_E_BAD_ARG;
			}
		}
		if(m < 0 || !name || !code){
			why_put(why, whycap, list, k, "needs both name and type");
			return LG_E_BAD_ARG;
		}
		if(!name_ok(name, nlen)){
			why_put(why, whycap, list, k, "name must be 1-64 letters, digits or underscores starting with a letter");
			return LG_E_BAD_ARG;
		}
		for(size_t i = 0; i < k; i++)
			if(seen[i].nlen == nlen && !memcmp(seen[i].name, name, nlen)){
				why_put(why, whycap, list, k, "duplicate field name");
				return LG_E_BAD_ARG;
			}
		seen[k].name = name;
		seen[k].nlen = nlen;
		k++;
		lg_jbuf_byte(out, JSB_STR);
		lg_jbuf_byte(out, (uint8_t)(nullable ? code & ~32 : code));
		lg_jbuf_add(out, name, nlen);
	}
	if(w.p >= w.end){
		why_put(why, whycap, NULL, 0, "malformed list");
		return LG_E_BAD_ARG;
	}
	if(!k){
		why_put(why, whycap, list, NO_ELEM, "must list at least one key field");
		return LG_E_BAD_ARG;
	}
	lg_jbuf_byte(out, JSB_ARR_END);
	return out->err ? LG_E_NOMEM : LG_OK;
}

lg_err_t lg_keys_parse(const uint8_t *v, size_t vn, lg_jbuf_t *out, char *why, size_t whycap){
	if(vn < 2 || v[0] != JSB_OBJ){
		why_put(why, whycap, NULL, 0, "must be an object with optional nodes and edges lists");
		return LG_E_BAD_ARG;
	}
	lg_jw_t w = { v + 1, v + vn, NULL };
	const uint8_t *key, *val, *lists[2] = { NULL, NULL };
	size_t kn, vl, lens[2] = { 0, 0 };
	int m;
	while((m = lg_jw_member(&w, &key, &kn, &val, &vl)) > 0){
		int e = key_is(key, kn, "edges");
		if(!e && !key_is(key, kn, "nodes")){
			why_put(why, whycap, NULL, 0, "unknown member (allowed: nodes, edges)");
			return LG_E_BAD_ARG;
		}
		lists[e] = val;
		lens[e] = vl;
	}
	if(m < 0){
		why_put(why, whycap, NULL, 0, "malformed");
		return LG_E_BAD_ARG;
	}
	size_t base = out->n;
	lg_jbuf_byte(out, JSB_ARR);
	for(int e = 0; e < 2; e++){
		lg_err_t r;
		if(lists[e]){
			if((r = parse_list(lists[e], lens[e], e, out, why, whycap))){
				out->n = base;
				return r;
			}
		}else{
			put_default_list(out, e);
		}
	}
	lg_jbuf_byte(out, JSB_ARR_END);
	if(out->err)
		return LG_E_NOMEM;
	return LG_OK;
}

static void w_text(lg_jbuf_t *b, uint8_t tok, const char *s){
	lg_jbuf_byte(b, tok);
	lg_jbuf_add(b, s, strlen(s));
}

lg_err_t lg_keys_to_value(const void *c, size_t n, lg_jbuf_t *out){
	lg_jbuf_byte(out, JSB_OBJ);
	for(int e = 0; e < 2; e++){
		w_text(out, JSB_KEY, e ? "edges" : "nodes");
		lg_jbuf_byte(out, JSB_ARR);
		lg_keyit_t it;
		lg_keyfield_t f;
		lg_keys_iter(&it, c, n, e);
		while(lg_keys_next(&it, &f)){
			lg_jbuf_byte(out, JSB_OBJ);
			w_text(out, JSB_KEY, "name");
			lg_jbuf_byte(out, JSB_STR);
			lg_jbuf_add(out, f.name, f.nlen);
			w_text(out, JSB_KEY, "type");
			w_text(out, JSB_STR, f.code == 's' ? "string" : f.code == 'n' ? "number" : "boolean");
			w_text(out, JSB_KEY, "nullable");
			lg_jbuf_byte(out, f.nullable ? JSB_TRUE : JSB_FALSE);
			lg_jbuf_byte(out, JSB_OBJ_END);
		}
		lg_jbuf_byte(out, JSB_ARR_END);
	}
	lg_jbuf_byte(out, JSB_OBJ_END);
	return out->err ? LG_E_NOMEM : LG_OK;
}
