#include <stdlib.h>
#include <string.h>

#include "change.h"
#include "flow_priv.h"
#include "graph_sys.h"
#include "job.h"
#include "jwalk.h"
#include "jwrite.h"
#include "lgutil.h"
#include "names.h"
#include "regex.h"
#include "tbl.h"
#include "vint.h"

STATIC_ASSERT(LG_CHANGE_ACTOR_MAX <= LG_NAMES_MAX, "an actor is kept in the names table");

/* the settings in the order of their bits: the name the API gives each, and its graph property */
static const struct { const char *name, *key; } SETTINGS[] = {
	{ "roles", LG_GRAPH_SYS_ROLES },       { "enabled", LG_GRAPH_SYS_ENABLED }, { "priority", LG_GRAPH_SYS_PRIORITY },
	{ "paused", LG_GRAPH_SYS_PAUSED },     { "config", LG_GRAPH_SYS_CONFIG },   { "adapters", LG_GRAPH_SYS_ADAPTERS },
};
#define NSETTINGS (sizeof SETTINGS / sizeof *SETTINGS)
STATIC_ASSERT(LG_GRAPH_SYS_F_ALL == (1u << NSETTINGS) - 1, "a bit per setting");

/* how deep a listing compares a setting's old and new values member by member: 0 shows the values whole; roles and config
 * per user or key; adapters per adapter, per member of it (query, flows), per flow and per flow setting */
static const unsigned DEPTH[NSETTINGS] = { 1, 0, 0, 0, 1, 4 };

unsigned lg_change_key_flag(const char *name, size_t n){
	for(size_t i = 0; i < NSETTINGS; i++)
		if(n == strlen(SETTINGS[i].name) && !memcmp(name, SETTINGS[i].name, n))
			return 1u << i;
	return 0;
}

/* ---------------------------------------------------------------- rows */

typedef struct {
	unsigned flags;
	uint32_t actor;     /* names id; 0: none */
	uint32_t roles[LG_CHANGE_ROLES_MAX]; /* names ids */
	size_t nroles;
	const char *reason; /* in the stored bytes; NULL: none */
	size_t rn;
} row_t;

static size_t txn_key(uint8_t k[VINT_MAX], uint64_t t){ return vint_put(k, t); }

// flags, actor, the role count and roles, then the reason (the rest)
static lg_err_t row_store(lg_graph_txn_t txn, uint64_t t, const row_t *h){
	uint8_t key[VINT_MAX], buf[(3 + LG_CHANGE_ROLES_MAX) * VINT_MAX + LG_CHANGE_REASON_MAX];
	if(h->rn > LG_CHANGE_REASON_MAX || h->nroles > LG_CHANGE_ROLES_MAX)
		return LG_E_BAD_ARG;
	size_t n = vint_put(buf, h->flags);
	n += vint_put(buf + n, h->actor);
	n += vint_put(buf + n, h->nroles);
	for(size_t i = 0; i < h->nroles; i++)
		n += vint_put(buf + n, h->roles[i]);
	if(h->rn)
		memcpy(buf + n, h->reason, h->rn);
	n += h->rn;
	return tput(txn, LG_GRAPH_TBL_CHANGE, key, txn_key(key, t), buf, n) ? LG_OK : sterr(txn, LG_E_INTERNAL);
}

static lg_err_t row_decode(const void *key, size_t kn, const void *data, size_t dn, uint64_t *t, row_t *h){
	const uint8_t *k = key, *p = data, *end = p + dn;
	uint64_t f, nr;
	if(!vint_get(&k, k + kn, t) || k != (const uint8_t *)key + kn || !*t || !vint_get(&p, end, &f) || !f || f > LG_GRAPH_SYS_F_ALL ||
	   !vint_get32(&p, end, &h->actor) || !vint_get(&p, end, &nr) || nr > LG_CHANGE_ROLES_MAX)
		return LG_E_CORRUPT;
	h->flags = (unsigned)f;
	h->nroles = (size_t)nr;
	for(size_t i = 0; i < h->nroles; i++)
		if(!vint_get32(&p, end, &h->roles[i]) || !h->roles[i])
			return LG_E_CORRUPT;
	if((size_t)(end - p) > LG_CHANGE_REASON_MAX)
		return LG_E_CORRUPT;
	h->rn = (size_t)(end - p);
	h->reason = h->rn ? (const char *)p : NULL;
	return LG_OK;
}

lg_err_t lg_change_put(lg_graph_txn_t txn, lg_txnid_t t, unsigned flags, const lg_change_who_t *who){
	row_t h = { .flags = flags };
	lg_err_t r = LG_OK;
	if(who){
		if(who->reason)
			h.reason = who->reason, h.rn = who->rn;
		if(who->actor)
			r = lg_names_id(txn, LG_NAMES_ACTOR, who->actor, who->an, 1, &h.actor);
		if(who->nroles > LG_CHANGE_ROLES_MAX)
			r = LG_E_BAD_ARG;
		for(size_t i = 0; !r && i < who->nroles; i++)
			r = lg_names_id(txn, LG_NAMES_ROLE, who->roles[i], who->rlens[i], 1, &h.roles[h.nroles++]);
	}
	if(!r)
		r = row_store(txn, t, &h);
	return r ? tfail(txn, r) : LG_OK;
}

// the row's roles as a "roles" member (none: nothing); LG_E_CORRUPT on the txn for an id never given out
static lg_err_t w_roles(lg_graph_txn_t txn, const row_t *h, lg_jbuf_t *out){
	if(!h->nroles)
		return LG_OK;
	lg_w_key(out, "roles");
	lg_jbuf_byte(out, JSB_ARR);
	for(size_t i = 0; i < h->nroles; i++){
		size_t n;
		const char *s = lg_names_str(txn, LG_NAMES_ROLE, h->roles[i], &n);
		if(!s)
			return sterr(txn, LG_E_CORRUPT);
		lg_w_str(out, s, n);
	}
	lg_jbuf_byte(out, JSB_ARR_END);
	return LG_OK;
}

// whether the row was made under one of the roles in l (NULL-terminated): 1 or 0, or -1 with LG_E_CORRUPT on the txn for
// an id never given out, as w_roles reports it
static int has_role(lg_graph_txn_t txn, const row_t *h, const char *const *l){
	for(size_t i = 0; i < h->nroles; i++){
		size_t n;
		const char *s = lg_names_str(txn, LG_NAMES_ROLE, h->roles[i], &n);
		if(!s){
			sterr(txn, LG_E_CORRUPT);
			return -1;
		}
		if(in_list(l, s, n))
			return 1;
	}
	return 0;
}

// the actor's string, or NULL with *an 0 when the row names none; NULL with the error on the txn when the id is unknown
static const char *row_actor(lg_graph_txn_t txn, const row_t *h, size_t *an){
	*an = 0;
	return h->actor ? lg_names_str(txn, LG_NAMES_ACTOR, h->actor, an) : NULL;
}

/* ---------------------------------------------------------------- what changed */

// a setting's value as of txn asof (the state before it), without the document end; *v NULL when it was unset
static lg_err_t value_asof(lg_graph_txn_t txn, size_t i, lg_txnid_t asof, lg_pv_t *keep, const uint8_t **v, size_t *n){
	*v = NULL;
	*n = 0;
	lg_prop_t *p = lg_graph_get(txn, SETTINGS[i].key, strlen(SETTINGS[i].key), asof);
	if(!p)
		return lg_graph_txn_error(txn); // a miss leaves no error
	lg_err_t r = lg_graph_prop_value(txn, p, keep);
	lg_mem_free(p);
	if(r)
		return r;
	if(!keep->p || keep->n < 2)
		return LG_E_CORRUPT;
	*v = keep->p;
	*n = keep->n - 1;
	return LG_OK;
}

static int same(const uint8_t *a, size_t an, const uint8_t *b, size_t bn){
	return an == bn && (!an || !memcmp(a, b, an));
}

static void old_new(lg_jbuf_t *out, const uint8_t *a, size_t an, const uint8_t *b, size_t bn){
	lg_jbuf_byte(out, JSB_OBJ);
	if(a){
		lg_w_key(out, "old");
		lg_jbuf_add(out, a, an);
	}
	if(b){
		lg_w_key(out, "new");
		lg_jbuf_add(out, b, bn);
	}
	lg_jbuf_byte(out, JSB_OBJ_END);
}

static const uint8_t EMPTY_OBJ[] = { JSB_OBJ, JSB_OBJ_END };

static int is_obj(const uint8_t *v, size_t n){ return v && n >= 2 && v[0] == JSB_OBJ; }

static void diff(lg_jbuf_t *out, const uint8_t *a, size_t an, const uint8_t *b, size_t bn, unsigned depth);

// a member per key of a or b whose values differ, each diffed one level down (both objects, stored and so well formed)
static void diff_members(lg_jbuf_t *out, const uint8_t *a, size_t an, const uint8_t *b, size_t bn, unsigned depth){
	lg_jbuf_byte(out, JSB_OBJ);
	lg_jw_t w = { a + 1, a + an, NULL };
	const uint8_t *k, *v, *o;
	size_t kn, vn, on;
	while(lg_jw_member(&w, &k, &kn, &v, &vn) > 0){
		if(lg_jw_find(b, (const char *)k, kn, &o, &on)){
			if(same(v, vn, o, on))
				continue;
		}else
			o = NULL, on = 0;
		lg_w_keyn(out, k, kn);
		diff(out, v, vn, o, on, depth - 1);
	}
	w = (lg_jw_t){ b + 1, b + bn, NULL };
	while(lg_jw_member(&w, &k, &kn, &v, &vn) > 0){
		if(lg_jw_find(a, (const char *)k, kn, &o, &on))
			continue;
		lg_w_keyn(out, k, kn);
		diff(out, NULL, 0, v, vn, depth - 1);
	}
	lg_jbuf_byte(out, JSB_OBJ_END);
}

static int obj_or_none(const uint8_t *v, size_t n){ return !v || is_obj(v, n); }

static int full_obj(const uint8_t *v, size_t n){ return is_obj(v, n) && n > sizeof EMPTY_OBJ; }

// Above the depth, objects are compared member by member, a missing one as empty, so a value an object was added or removed
// with is listed member by member too. A pair {old, new} therefore always has a side that is absent, not an object, or {},
// and a member-by-member result never does (each member is itself a non-empty diff), which tells the two apart however
// the members are named.
static void diff(lg_jbuf_t *out, const uint8_t *a, size_t an, const uint8_t *b, size_t bn, unsigned depth){
	if(depth && obj_or_none(a, an) && obj_or_none(b, bn) && (full_obj(a, an) || full_obj(b, bn))){
		if(!a)
			a = EMPTY_OBJ, an = sizeof EMPTY_OBJ;
		if(!b)
			b = EMPTY_OBJ, bn = sizeof EMPTY_OBJ;
		diff_members(out, a, an, b, bn, depth);
	}else
		old_new(out, a, an, b, bn);
}

// the changes member of row t: what each flagged setting held before the txn and after it
static lg_err_t changes(lg_graph_txn_t txn, uint64_t t, unsigned flags, lg_jbuf_t *out){
	lg_jbuf_byte(out, JSB_OBJ);
	lg_err_t r = LG_OK;
	for(size_t i = 0; !r && i < NSETTINGS; i++){
		if(!(flags & (1u << i)))
			continue;
		lg_pv_t ka = { 0 }, kb = { 0 };
		const uint8_t *a, *b;
		size_t an, bn;
		if(!(r = value_asof(txn, i, t, &ka, &a, &an)) && !(r = value_asof(txn, i, t + 1, &kb, &b, &bn))){
			lg_w_key(out, SETTINGS[i].name);
			diff(out, a, an, b, bn, DEPTH[i]);
		}
		lg_graph_pv_free(&ka);
		lg_graph_pv_free(&kb);
	}
	lg_jbuf_byte(out, JSB_OBJ_END);
	return r;
}

/* ---------------------------------------------------------------- listing */

lg_err_t lg_change_list(lg_graph_txn_t txn, uint64_t after, size_t limit, const lg_change_sel_t *sel, lg_jbuf_t *out, size_t *count, int *more, uint64_t *last){
	*count = 0;
	*more = 0;
	*last = 0;
	if(after == UINT64_MAX) // nothing follows the last id there can be
		return LG_OK;
	if(!limit)
		limit = LG_CHANGE_LIST_LIMIT;
	tbl_iter_t it;
	lg_err_t r = tbl_iter_open(txn, &it, LG_GRAPH_TBL_CHANGE, NULL, 0);
	if(r)
		return r;
	if(after){
		uint8_t k[VINT_MAX];
		tbl_iter_seek(&it, k, txn_key(k, after + 1));
	}
	void *key, *data;
	size_t kn, dn;
	while(!r && tbl_iter_next(&it, &key, &kn, &data, &dn)){
		uint64_t t;
		row_t h;
		if((r = row_decode(key, kn, data, dn, &t, &h)))
			break;
		if(sel && sel->keys && !(h.flags & sel->keys))
			continue;
		size_t an;
		const char *actor = row_actor(txn, &h, &an);
		if(h.actor && !actor){
			r = sterr(txn, LG_E_CORRUPT);
			break;
		}
		if(sel && sel->actors && (!actor || !in_list(sel->actors, actor, an)))
			continue;
		const int held = sel && sel->roles ? has_role(txn, &h, sel->roles) : 1;
		if(held < 0){
			r = lg_graph_txn_error(txn);
			break;
		}
		if(!held)
			continue;
		int64_t us = lg_graph_txn_stamp(txn, t);
		if(!us){
			r = sterr(txn, LG_E_CORRUPT);
			break;
		}
		if(sel && ((sel->since_us && us < sel->since_us) || (sel->until_us && us >= sel->until_us)))
			continue;
		if(*count == limit){
			*more = 1;
			break;
		}
		lg_jbuf_byte(out, JSB_OBJ);
		lg_w_key(out, "txn");
		lg_w_u64(out, t);
		lg_w_key(out, "timestamp");
		lg_w_f64(out, (double)us / 1e6);
		if(actor){
			lg_w_key(out, "actor");
			lg_w_str(out, actor, an);
		}
		if((r = w_roles(txn, &h, out)))
			break;
		if(h.reason){
			lg_w_key(out, "reason");
			lg_w_str(out, h.reason, h.rn);
		}
		lg_w_key(out, "changes");
		if((r = changes(txn, t, h.flags, out)))
			break;
		lg_jbuf_byte(out, JSB_OBJ_END);
		(*count)++;
		*last = t;
	}
	tbl_iter_close(&it);
	return r ? r : lg_graph_txn_error(txn) ? lg_graph_txn_error(txn) : out->err ? LG_E_NOMEM : LG_OK;
}

/* ---------------------------------------------------------------- dump and restore */

lg_err_t lg_change_dump(lg_graph_txn_t txn, uint64_t after, uint64_t upto, size_t limit, lg_jbuf_t *out, size_t *count, uint64_t *last, int *more){
	*count = 0;
	*more = 0;
	if(after == UINT64_MAX) // nothing follows the last id there can be
		return LG_OK;
	tbl_iter_t it;
	lg_err_t r = tbl_iter_open(txn, &it, LG_GRAPH_TBL_CHANGE, NULL, 0);
	if(r)
		return r;
	if(after){
		uint8_t k[VINT_MAX];
		tbl_iter_seek(&it, k, txn_key(k, after + 1));
	}
	void *key, *data;
	size_t kn, dn;
	while(!r && tbl_iter_next(&it, &key, &kn, &data, &dn)){
		uint64_t t;
		row_t h;
		if((r = row_decode(key, kn, data, dn, &t, &h)))
			break;
		if(upto && t > upto)
			break;
		if(*count == limit){
			*more = 1;
			break;
		}
		size_t an;
		const char *actor = row_actor(txn, &h, &an);
		if(h.actor && !actor){
			r = sterr(txn, LG_E_CORRUPT);
			break;
		}
		*last = t;
		lg_jbuf_byte(out, JSB_ARR);
		lg_w_str(out, "g", 1);
		lg_jbuf_byte(out, JSB_OBJ);
		lg_w_key(out, "txn");
		lg_w_u64(out, t);
		lg_w_key(out, "flags");
		lg_w_u64(out, h.flags);
		if(actor){
			lg_w_key(out, "actor");
			lg_w_str(out, actor, an);
		}
		if((r = w_roles(txn, &h, out)))
			break;
		if(h.reason){
			lg_w_key(out, "reason");
			lg_w_str(out, h.reason, h.rn);
		}
		lg_jbuf_byte(out, JSB_OBJ_END);
		lg_jbuf_byte(out, JSB_ARR_END);
		(*count)++;
	}
	tbl_iter_close(&it);
	return r ? r : lg_graph_txn_error(txn) ? lg_graph_txn_error(txn) : out->err ? LG_E_NOMEM : LG_OK;
}

// a jsb string member's text (not copied: it lies in the document)
static lg_err_t text_of(const uint8_t *v, size_t vn, const char **s, size_t *n){
	if(!vn || v[0] != JSB_STR)
		return LG_E_BAD_ARG;
	*s = (const char *)v + 1;
	*n = vn - 1;
	return LG_OK;
}

// a dumped row's roles: a non-empty array of distinct role strings (pointers into the document), at most LG_CHANGE_ROLES_MAX
static lg_err_t roles_of(const uint8_t *v, size_t vn, const char **roles, size_t *rlens, size_t *n){
	if(vn < 2 || v[0] != JSB_ARR)
		return LG_E_BAD_ARG;
	lg_jw_t w = { v + 1, v + vn - 1, NULL };
	const uint8_t *e;
	size_t en;
	while(w.p < w.end){
		if(*n == LG_CHANGE_ROLES_MAX || !lg_jw_value(&w, &e, &en) || text_of(e, en, &roles[*n], &rlens[*n]) ||
		   !lg_text_valid(roles[*n], rlens[*n], LG_ROLE_MAX))
			return LG_E_BAD_ARG;
		for(size_t i = 0; i < *n; i++)
			if(rlens[i] == rlens[*n] && !memcmp(roles[i], roles[*n], rlens[i]))
				return LG_E_BAD_ARG;
		(*n)++;
	}
	return *n ? LG_OK : LG_E_BAD_ARG;
}

lg_err_t lg_change_restore(lg_graph_txn_t txn, const uint8_t *obj, size_t on, uint64_t *prev){
	if(on < 2 || obj[0] != JSB_OBJ)
		return LG_E_BAD_ARG;
	uint64_t t = 0, f = 0;
	const char *actor = NULL, *reason = NULL, *roles[LG_CHANGE_ROLES_MAX];
	size_t an = 0, rn = 0, rlens[LG_CHANGE_ROLES_MAX], nroles = 0;
	lg_err_t err = LG_OK;
	int seen = 0, m;
	lg_jw_t w = { obj + 1, obj + on, NULL };
	const uint8_t *k, *v;
	size_t kn, vn;
	while(!err && (m = lg_jw_member(&w, &k, &kn, &v, &vn)) > 0){
		if(KEY_IS(k, kn, "txn") && !(seen & 1)){
			err = num_u64(v, vn, &t, UINT64_MAX);
			seen |= 1;
		}else if(KEY_IS(k, kn, "flags") && !(seen & 2)){
			err = num_u64(v, vn, &f, LG_GRAPH_SYS_F_ALL);
			seen |= 2;
		}else if(KEY_IS(k, kn, "actor") && !actor){
			err = text_of(v, vn, &actor, &an);
			if(!err && !lg_text_valid(actor, an, LG_CHANGE_ACTOR_MAX))
				err = LG_E_BAD_ARG;
		}else if(KEY_IS(k, kn, "roles") && !(seen & 4)){
			err = roles_of(v, vn, roles, rlens, &nroles);
			seen |= 4;
		}else if(KEY_IS(k, kn, "reason") && !reason){
			err = text_of(v, vn, &reason, &rn);
			if(!err && !lg_text_valid(reason, rn, LG_CHANGE_REASON_MAX))
				err = LG_E_BAD_ARG;
		}else
			err = LG_E_BAD_ARG;
	}
	if(!err && (m < 0 || (seen & 3) != 3 || !t || !f || t <= *prev))
		err = LG_E_BAD_ARG;
	if(err)
		return err;
	uint8_t key[VINT_MAX];
	size_t kl = txn_key(key, t), dn;
	const void *data = tget(txn, LG_GRAPH_TBL_CHANGE, key, kl, &dn);
	if(!data)
		return lg_graph_txn_error(txn) ? lg_graph_txn_error(txn) : LG_E_DIVERGED;
	uint64_t got;
	row_t h;
	if((err = row_decode(key, kl, data, dn, &got, &h)))
		return err;
	if(h.flags != f || h.actor || h.nroles || h.reason)
		return LG_E_DIVERGED;
	*prev = t;
	if(!actor && !nroles && !reason)
		return LG_OK;
	const lg_change_who_t who = { actor, reason, an, rn, roles, rlens, nroles };
	return lg_change_put(txn, t, (unsigned)f, &who);
}

lg_err_t lg_change_count(lg_graph_txn_t txn, uint64_t *n){
	*n = 0;
	tbl_iter_t it;
	lg_err_t r = tbl_iter_open(txn, &it, LG_GRAPH_TBL_CHANGE, NULL, 0);
	if(r)
		return r;
	void *key, *data;
	size_t kn, dn;
	while(tbl_iter_next(&it, &key, &kn, &data, &dn))
		(*n)++;
	tbl_iter_close(&it);
	return lg_graph_txn_error(txn);
}
