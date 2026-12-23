#include <stdlib.h>
#include <string.h>

#include "ascii.h"
#include "graph_int.h"
#include "graph_sys.h"
#include "job.h"
#include "jbuf.h"
#include "jwalk.h"
#include "lg_error_int.h"
#include "merge.h"
#include "regex.h"
#include "value.h"

// ---- access roles -------------------------------------------------------------------------------------------
// The graph-level property "$roles" holds {"<user>": ["<role>", ...], ...} as jsb binary. Inside a container every
// token ends where the next one starts (a scalar's text runs to the next byte >= 0xf5), so a walk needs no lengths.

#define ROLES_KEY LG_GRAPH_SYS_ROLES
#define ROLES_MAX 65536

// the next element of an array walker if it is a string
static int _str_next(lg_jw_t *a, const uint8_t **s, size_t *n){
	if(a->p >= a->end || *a->p != JSB_STR)
		return 0;
	a->p++;
	*n = lg_jw_text(a);
	*s = a->p;
	a->p += *n;
	return 1;
}

// a walker over the elements of the array slice v
static lg_jw_t _arr_walk(const uint8_t *v, size_t vn){
	lg_jw_t a = { v + 1, v + vn, NULL };
	return a;
}

// the array slice v holds strings only; with roles each is a role a request could name (LG_ROLE_MAX) without ':' (it
// separates user from role in the clone query form)
static int _strings_ok(const uint8_t *v, size_t vn, int roles){
	lg_jw_t a = _arr_walk(v, vn);
	const uint8_t *s;
	size_t n;
	while(_str_next(&a, &s, &n))
		if(roles && (memchr(s, ':', n) || !lg_text_valid((const char *)s, n, LG_ROLE_MAX)))
			return 0;
	return a.p < a.end && *a.p == JSB_ARR_END;
}

// positions w on a user's role array; 1 found, 0 absent, -1 malformed
static int _roles_find(lg_jw_t *w, const void *user, size_t ulen){
	if(w->p >= w->end || *w->p++ != JSB_OBJ)
		return -1;
	const uint8_t *k, *v;
	size_t kn, vn;
	int m;
	while((m = lg_jw_member(w, &k, &kn, &v, &vn)) > 0){
		if(kn == ulen && !memcmp(k, user, ulen)){
			w->p = v;
			return *v == JSB_ARR ? 1 : -1;
		}
	}
	return m;
}

// the walker sits on the closing marker of the top-level object, which ends the document
static int _doc_closed(const lg_jw_t *w){
	return w->p + 2 == w->end && w->p[0] == JSB_OBJ_END && w->p[1] == JSB_DOC_END;
}

// {user: [role, ...]} and nothing else, every user and role one a request could name (lg_req holds them to the same rule)
static int _roles_valid(const uint8_t *b, size_t n){
	lg_jw_t w = { b, b + n, NULL };
	if(w.p >= w.end || *w.p++ != JSB_OBJ)
		return 0;
	const uint8_t *k, *v;
	size_t kn, vn;
	int m;
	while((m = lg_jw_member(&w, &k, &kn, &v, &vn)) > 0)
		if(memchr(k, ':', kn) || !lg_text_valid((const char *)k, kn, LG_USER_MAX) || *v != JSB_ARR || !_strings_ok(v, vn, 1))
			return 0;
	return !m && _doc_closed(&w);
}

int lg_graph_roles_valid(const void *jsb, size_t len){
	return _roles_valid(jsb, len);
}

lg_err_t lg_graph_roles_set(lg_graph_txn_t txn, const void *json, size_t len){
	uint8_t *bin = NULL;
	size_t blen;
	if(len > ROLES_MAX)
		return lg_graph_txn_arg(txn, LG_E_TOO_LARGE);
	lg_err_t r = lg_value_encode(lg_graph_lg(lg_graph_txn_graph(txn)), json, len, &bin, &blen);
	if(!r && !_roles_valid(bin, blen))
		r = LG_E_BAD_ARG;
	uint8_t *canon = NULL; // merged into nothing: every array comes out sorted and without duplicates, as stored arrays are
	size_t clen = 0;
	if(!r)
		r = lg_value_merge(lg_graph_lg(lg_graph_txn_graph(txn)), NULL, 0, bin, blen, &canon, &clen);
	lg_mem_free(bin);
	if(r){
		lg_mem_free(canon);
		return lg_graph_txn_arg(txn, r); // argument error: the txn is not poisoned
	}
	lg_prop_t *p = lg_graph_sys_set(txn, ROLES_KEY, sizeof(ROLES_KEY) - 1, canon, clen);
	lg_mem_free(canon);
	if(!p)
		return lg_graph_txn_last_error(txn) ? lg_graph_txn_last_error(txn) : LG_E_INTERNAL;
	lg_mem_free(p);
	return LG_OK;
}

// {user: [role, ...] | null} and nothing else
static int _revoke_valid(const uint8_t *b, size_t n){
	lg_jw_t w = { b, b + n, NULL };
	if(w.p >= w.end || *w.p++ != JSB_OBJ)
		return 0;
	const uint8_t *k, *v;
	size_t kn, vn;
	int m;
	while((m = lg_jw_member(&w, &k, &kn, &v, &vn)) > 0)
		if(*v != JSB_NULL && (*v != JSB_ARR || !_strings_ok(v, vn, 0)))
			return 0;
	return !m && _doc_closed(&w);
}

// Does the (valid) revocation name `user`, and does it take `role` away? A null entry takes every role; role == NULL asks
// only whether the user is named.
static int _revoke_hit(const uint8_t *rv, size_t rn, const uint8_t *user, size_t un, const uint8_t *role, size_t rolen, int *named){
	lg_jw_t w = { rv + 1, rv + rn, NULL };
	const uint8_t *k, *v, *s;
	size_t kn, vn, n;
	int hit = 0;
	while(lg_jw_member(&w, &k, &kn, &v, &vn) > 0){
		if(kn != un || memcmp(k, user, un))
			continue;
		*named = 1;
		if(*v == JSB_NULL){
			hit = 1;
		}else if(role){
			lg_jw_t a = _arr_walk(v, vn);
			while(_str_next(&a, &s, &n))
				if(n == rolen && !memcmp(s, role, n))
					hit = 1;
		}
	}
	return hit;
}

lg_err_t lg_graph_roles_revoke_jsb(lg_graph_txn_t txn, const void *jsb, size_t len){
	const uint8_t *rv = jsb;
	if(len > ROLES_MAX)
		return lg_graph_txn_arg(txn, LG_E_TOO_LARGE);
	if(!_revoke_valid(rv, len))
		return lg_graph_txn_arg(txn, LG_E_BAD_ARG); // argument errors do not poison the txn
	lg_prop_t *p = lg_graph_get(txn, ROLES_KEY, sizeof(ROLES_KEY) - 1, 0);
	if(!p)
		return lg_graph_txn_error(txn); // no roles yet: nothing to take away
	lg_pv_t pv;
	lg_err_t r = lg_graph_prop_value(txn, p, &pv);
	lg_mem_free(p);
	if(r)
		return r;
	if(!pv.p)
		return lg_graph_txn_arg(txn, LG_E_CORRUPT);
	uint8_t *out = malloc(pv.n + 2);
	if(!out){
		lg_graph_pv_free(&pv);
		return lg_graph_txn_arg(txn, LG_E_NOMEM);
	}
	lg_jw_t o = { pv.p, pv.p + pv.n, NULL };
	uint8_t *q = out;
	const uint8_t *user, *v;
	size_t un, vn;
	int m = 0;
	r = LG_E_CORRUPT;
	if(o.p < o.end && *o.p++ == JSB_OBJ){
		*q++ = JSB_OBJ;
		r = 0;
	}
	while(!r && (m = lg_jw_member(&o, &user, &un, &v, &vn)) > 0){
		if(*v != JSB_ARR){
			r = LG_E_CORRUPT;
			break;
		}
		uint8_t *start = q;
		*q++ = JSB_KEY;
		memcpy(q, user, un);
		q += un;
		*q++ = JSB_ARR;
		int named = 0;
		_revoke_hit(rv, len, user, un, NULL, 0, &named);
		size_t kept = 0, rn;
		const uint8_t *role;
		lg_jw_t a = _arr_walk(v, vn);
		while(_str_next(&a, &role, &rn)){
			if(named && _revoke_hit(rv, len, user, un, role, rn, &named))
				continue;
			*q++ = JSB_STR;
			memcpy(q, role, rn);
			q += rn;
			kept++;
		}
		if(a.p >= a.end || *a.p != JSB_ARR_END){
			r = LG_E_CORRUPT;
			break;
		}
		*q++ = JSB_ARR_END;
		if(named && !kept)
			q = start; // a user the revocation left with no role is dropped
	}
	if(!r && m < 0)
		r = LG_E_CORRUPT;
	if(!r){
		*q++ = JSB_OBJ_END;
		*q++ = JSB_DOC_END;
		size_t n = (size_t)(q - out);
		if(!_roles_valid(out, n))
			r = LG_E_CORRUPT;
		else if(n != pv.n){ // only ever shorter, so equal length means nothing was taken away
			lg_prop_t *np = lg_graph_sys_set(txn, ROLES_KEY, sizeof(ROLES_KEY) - 1, out, n);
			if(np)
				lg_mem_free(np);
			else
				r = lg_graph_txn_last_error(txn) ? lg_graph_txn_last_error(txn) : LG_E_INTERNAL;
		}
	}
	free(out);
	lg_graph_pv_free(&pv);
	return r ? lg_graph_txn_arg(txn, r) : LG_OK;
}

lg_err_t lg_graph_roles_revoke(lg_graph_txn_t txn, const void *json, size_t len){
	uint8_t *bin = NULL;
	size_t blen;
	if(len > ROLES_MAX)
		return lg_graph_txn_arg(txn, LG_E_TOO_LARGE);
	lg_err_t r = lg_value_encode(lg_graph_lg(lg_graph_txn_graph(txn)), json, len, &bin, &blen);
	if(r)
		lg_graph_txn_arg(txn, r);
	else
		r = lg_graph_roles_revoke_jsb(txn, bin, blen);
	lg_mem_free(bin);
	return r;
}

lg_err_t lg_graph_access(lg_graph_txn_t txn, const void *user, size_t ulen, const void *const *roles, const size_t *rlens, size_t nroles,
                         unsigned char *held){
	if(held)
		memset(held, 0, nroles);
	if(!user)
		return LG_OK; // unscoped: trusted caller
	lg_prop_t *p = lg_graph_get(txn, ROLES_KEY, sizeof(ROLES_KEY) - 1, 0);
	if(!p)
		return lg_graph_txn_error(txn) ? lg_graph_txn_error(txn) : LG_E_FORBIDDEN;
	lg_pv_t pv;
	lg_err_t pr = lg_graph_prop_value(txn, p, &pv);
	lg_mem_free(p);
	if(pr)
		return pr;
	if(!pv.p)
		return lg_graph_txn_arg(txn, LG_E_CORRUPT);
	const uint8_t *b = pv.p;
	size_t blen = pv.n;
	lg_jw_t w = { b, b + blen, NULL };
	int f = _roles_find(&w, user, ulen);
	if(f < 0){
		lg_graph_pv_free(&pv);
		return lg_graph_txn_arg(txn, LG_E_CORRUPT);
	}
	if(!f){
		lg_graph_pv_free(&pv);
		return LG_E_FORBIDDEN;
	}
	lg_jw_t a = { w.p + 1, w.end, NULL }; // past the array start
	const uint8_t *role;
	size_t n;
	int any = 0, match = 0;
	while(_str_next(&a, &role, &n)){
		any = 1;
		for(size_t i = 0; i < nroles; i++){
			if(rlens[i] == n && !memcmp(roles[i], role, n)){
				match = 1;
				if(!held) // only whether: the first match settles it
					break;
				held[i] = 1;
			}
		}
		if(match && !held)
			break;
	}
	lg_graph_pv_free(&pv);
	return match || (!nroles && any) ? LG_OK : LG_E_FORBIDDEN;
}

// one user's roles in any accepted spelling -> jsb array of strings appended to out.
// Spellings: ["r", ...]; "r1 r2" (whitespace separated); {"r": true, "x": false} (the true ones)
static lg_err_t roles_for_user(lg_jbuf_t *out, const uint8_t *v, size_t vn){
	lg_jbuf_byte(out, JSB_ARR);
	if(v[0] == JSB_ARR){
		lg_jbuf_add(out, v + 1, vn - 1); // validated as strings afterwards
		return LG_OK;
	}
	if(v[0] == JSB_STR){
		const uint8_t *p = v + 1, *end = v + vn;
		while(p < end){
			while(p < end && is_ws(*p))
				p++;
			const uint8_t *s = p;
			while(p < end && !is_ws(*p))
				p++;
			if(p > s){
				lg_jbuf_byte(out, JSB_STR);
				lg_jbuf_add(out, s, (size_t)(p - s));
			}
		}
	}else if(v[0] == JSB_OBJ){
		lg_jw_t w = { v + 1, v + vn, NULL };
		const uint8_t *k, *x;
		size_t kn, xn;
		int r;
		while((r = lg_jw_member(&w, &k, &kn, &x, &xn)) > 0){
			if(x[0] != JSB_TRUE && x[0] != JSB_FALSE)
				return LG_E_BAD_ARG;
			if(x[0] == JSB_TRUE){
				lg_jbuf_byte(out, JSB_STR);
				lg_jbuf_add(out, k, kn);
			}
		}
		if(r < 0)
			return LG_E_BAD_ARG;
	}else{
		return LG_E_BAD_ARG;
	}
	lg_jbuf_byte(out, JSB_ARR_END);
	return LG_OK;
}

// meta.roles {user: spelling} -> the stored form {user: [role, ...]}; out gets the value without a document end
lg_err_t lg_roles_normalize(lg_jbuf_t *out, const uint8_t *v, size_t vn){
	if(v[0] != JSB_OBJ)
		return LG_E_BAD_ARG;
	lg_jbuf_byte(out, JSB_OBJ);
	lg_jw_t w = { v + 1, v + vn, NULL };
	const uint8_t *k, *x;
	size_t kn, xn;
	int r;
	lg_err_t err = LG_OK;
	while(!err && (r = lg_jw_member(&w, &k, &kn, &x, &xn)) > 0){
		lg_jbuf_byte(out, JSB_KEY);
		lg_jbuf_add(out, k, kn);
		err = roles_for_user(out, x, xn);
	}
	if(err || r < 0)
		return LG_E_BAD_ARG;
	lg_jbuf_byte(out, JSB_OBJ_END);
	return out->err ? LG_E_NOMEM : 0;
}

lg_err_t lg_roles_validate(const void *obj, size_t len){
	lg_jbuf_t norm = { 0 };
	lg_err_t r = lg_roles_normalize(&norm, obj, len);
	if(!r){
		lg_jbuf_byte(&norm, JSB_DOC_END);
		r = norm.err ? LG_E_NOMEM : lg_graph_roles_valid(norm.p, norm.n) ? 0 : LG_E_BAD_ARG;
	}
	free(norm.p);
	return r;
}
