#include <stdlib.h>
#include <string.h>

#include "arr.h"
#include "graph_int.h"
#include "jsb.h"
#include "jwalk.h"
#include "prov.h"
#include "uic.h"
#include "valcmp.h"

#define MAX_DEPTH 140
#define MAX_PATH  160

/*
 * An atom is stored as one byte string: for each object member down from the target 'K', the name's length (a varint) and its
 * bytes, then one terminal: 'L' and a scalar's jsb bytes, 'M' and a set member's (numbers in canonical spelling, so 1 and 1.0
 * are one member), or 'O' / 'A' for an empty object / set. The encoding is injective, so two atoms are the same exactly when
 * their strings are.
 */
typedef struct {
	const uint8_t *p;
	size_t n;
	lg_txnid_t txn; /* the txn that began the atom's run; 0 until found */
} atom_t;

typedef struct {
	lg_t *lg;
	lg_jbuf_t arena; /* per atom: a uint64_t length, then the bytes */
	uint8_t *sc;     /* scratch for canonical numbers */
	size_t sccap;
	size_t count;    /* atoms added (duplicates included) */
	atom_t *a;       /* sealed: sorted, no duplicates */
	size_t n;
} aset_t;

static void aset_free(aset_t *s){
	lg_jbuf_free(&s->arena);
	free(s->sc);
	lg_mem_free(s->a);
	memset(s, 0, sizeof *s);
}

static lg_err_t add_atom(aset_t *s, const lg_jbuf_t *pre, uint8_t tag, const uint8_t *v, size_t vn){
	if(s->count >= LG_PROV_ATOMS)
		return LG_E_TOO_LARGE;
	const uint64_t len = (uint64_t)pre->n + 1 + vn;
	lg_jbuf_add(&s->arena, &len, sizeof len);
	lg_jbuf_add(&s->arena, pre->p, pre->n);
	lg_jbuf_byte(&s->arena, tag);
	lg_jbuf_add(&s->arena, v, vn);
	s->count++;
	return s->arena.err || pre->err ? LG_E_NOMEM : LG_OK;
}

// a scalar atom: a number is stored in canonical spelling, so equal numbers are one atom. v[n] is the byte after the scalar, a marker.
static lg_err_t add_scalar(aset_t *s, const lg_jbuf_t *pre, uint8_t tag, const uint8_t *v, size_t n){
	if(v[0] == JSB_NUM){
		if(n + 64 > s->sccap){
			uint8_t *g = realloc(s->sc, n + 64);
			if(!g)
				return LG_E_NOMEM;
			s->sc = g;
			s->sccap = n + 64;
		}
		const size_t cn = lg_value_canon_number(v, n + 1, s->sc);
		if(cn > 1)
			return add_atom(s, pre, tag, s->sc, cn - 1);
	}
	return add_atom(s, pre, tag, v, n);
}

static void put_len(lg_jbuf_t *b, uint64_t x){
	uint8_t t[16];
	size_t l = 0;
	encode(x, t, l);
	lg_jbuf_add(b, t, l);
}

// the atoms of one value slice, under the member names in pre
static lg_err_t flat(aset_t *s, lg_jbuf_t *pre, const uint8_t *v, size_t vn, unsigned depth){
	if(!vn || depth > MAX_DEPTH)
		return LG_E_CORRUPT;
	lg_err_t r = LG_OK;
	if(v[0] == JSB_OBJ){
		lg_jw_t w = { v + 1, v + vn, NULL };
		const uint8_t *k, *cv;
		size_t kn, cn;
		int m, any = 0;
		while(!r && (m = lg_jw_member(&w, &k, &kn, &cv, &cn)) > 0){
			const size_t keep = pre->n;
			any = 1;
			lg_jbuf_byte(pre, 'K');
			put_len(pre, kn);
			lg_jbuf_add(pre, k, kn);
			r = flat(s, pre, cv, cn, depth + 1);
			pre->n = keep;
		}
		if(r)
			return r;
		if(m < 0)
			return LG_E_CORRUPT;
		return any ? LG_OK : add_atom(s, pre, 'O', NULL, 0);
	}
	if(v[0] == JSB_ARR){
		lg_jw_t w = { v + 1, v + vn, NULL };
		int any = 0;
		while(!r && w.p < w.end && *w.p != JSB_ARR_END){
			const uint8_t *e;
			size_t en;
			if(!lg_jw_value(&w, &e, &en) || e[0] == JSB_OBJ || e[0] == JSB_ARR)
				return LG_E_CORRUPT;
			any = 1;
			r = add_scalar(s, pre, 'M', e, en);
		}
		if(r)
			return r;
		if(w.p >= w.end)
			return LG_E_CORRUPT;
		return any ? LG_OK : add_atom(s, pre, 'A', NULL, 0);
	}
	return add_scalar(s, pre, 'L', v, vn);
}

static int atom_key_cmp(const void *x, const void *y){
	const atom_t *a = x, *b = y;
	const size_t n = a->n < b->n ? a->n : b->n;
	const int c = memcmp(a->p, b->p, n);
	return c ? c : a->n < b->n ? -1 : a->n > b->n;
}

static int atom_txn_cmp(const void *x, const void *y){
	const atom_t *a = x, *b = y;
	if(a->txn != b->txn)
		return a->txn < b->txn ? -1 : 1;
	return atom_key_cmp(x, y);
}

// the atoms added so far, sorted and without duplicates
static lg_err_t aset_seal(aset_t *s){
	if(s->arena.err)
		return LG_E_NOMEM;
	s->n = 0;
	if(!s->count)
		return LG_OK;
	s->a = lg_mem_alloc(s->lg, s->count * sizeof *s->a);
	if(!s->a)
		return LG_E_NOMEM;
	for(size_t at = 0, i = 0; i < s->count; i++){
		uint64_t len;
		memcpy(&len, s->arena.p + at, sizeof len);
		s->a[i] = (atom_t){ s->arena.p + at + sizeof len, (size_t)len, 0 };
		at += sizeof len + (size_t)len;
	}
	qsort(s->a, s->count, sizeof *s->a, atom_key_cmp);
	size_t u = 0;
	for(size_t i = 0; i < s->count; i++)
		if(!u || atom_key_cmp(&s->a[u - 1], &s->a[i]))
			s->a[u++] = s->a[i];
	s->n = u;
	return LG_OK;
}

typedef struct { const uint8_t *p; size_t n; } span_t;
typedef struct { span_t e[MAX_PATH]; size_t n; } path_t;

static lg_err_t parse_path(const uint8_t *doc, size_t len, path_t *pt){
	pt->n = 0;
	if(len < 3 || doc[len - 1] != JSB_DOC_END || doc[0] != JSB_ARR)
		return LG_E_BAD_ARG;
	lg_jw_t w = { doc + 1, doc + len - 1, NULL };
	while(w.p < w.end && *w.p != JSB_ARR_END){
		const uint8_t *e;
		size_t en;
		if(!lg_jw_value(&w, &e, &en) || pt->n == MAX_PATH || e[0] == JSB_OBJ || e[0] == JSB_ARR)
			return LG_E_BAD_ARG;
		pt->e[pt->n++] = (span_t){ e, en };
	}
	if(w.p + 1 != w.end || !pt->n)
		return LG_E_BAD_ARG;
	for(size_t i = 0; i + 1 < pt->n; i++)
		if(pt->e[i].p[0] != JSB_STR)
			return LG_E_BAD_ARG;
	return pt->e[0].p[0] == JSB_STR ? LG_OK : LG_E_BAD_ARG;
}

// where the path leads in a property's value: 0 nowhere, 1 a value (*v), 2 a set member (*v), -1 a broken value
static int resolve(const uint8_t *doc, size_t dn, const path_t *pt, const uint8_t **v, size_t *vn){
	if(dn && doc[dn - 1] == JSB_DOC_END)
		dn--;
	lg_jw_t w = { doc, doc + dn, NULL };
	const uint8_t *cur;
	size_t cn;
	if(!lg_jw_value(&w, &cur, &cn))
		return -1;
	for(size_t i = 1; i < pt->n; i++){
		const span_t *e = &pt->e[i];
		const int last = i + 1 == pt->n;
		if(cur[0] == JSB_OBJ){
			if(e->p[0] != JSB_STR || !lg_jw_find(cur, (const char *)e->p + 1, e->n - 1, &cur, &cn))
				return 0;
		}else if(last && cur[0] == JSB_ARR){
			lg_jw_t a = { cur + 1, cur + cn, NULL };
			while(a.p < a.end && *a.p != JSB_ARR_END){
				const uint8_t *m;
				size_t mn;
				if(!lg_jw_value(&a, &m, &mn))
					return -1;
				if(m[0] == e->p[0] && (m[0] == JSB_NUM ? lg_value_equiv(m, mn + 1, e->p, e->n + 1) : mn == e->n && !memcmp(m, e->p, mn))){
					*v = m;
					*vn = mn;
					return 2;
				}
			}
			return 0;
		}else{
			return 0;
		}
	}
	*v = cur;
	*vn = cn;
	return 1;
}

// the atoms of the target in the version logged at id (none when that version has no such target)
static lg_err_t version_atoms(lg_graph_txn_t txn, lg_logid_t id, const path_t *pt, aset_t *s){
	lg_prop_t *p = lg_graph_prop(txn, id);
	if(!p)
		return lg_graph_txn_error(txn) ? lg_graph_txn_error(txn) : LG_E_CORRUPT;
	lg_pv_t pv;
	lg_err_t r = lg_graph_prop_value(txn, p, &pv);
	lg_mem_free(p);
	if(r)
		return r;
	if(pv.p){
		const uint8_t *v;
		size_t vn;
		lg_jbuf_t pre = { 0 };
		const int k = resolve(pv.p, pv.n, pt, &v, &vn);
		if(k < 0)
			r = LG_E_CORRUPT;
		else if(k == 2)
			r = add_scalar(s, &pre, 'M', v, vn);
		else if(k == 1)
			r = flat(s, &pre, v, vn, 0);
		lg_jbuf_free(&pre);
		if(!r)
			r = aset_seal(s);
	}
	lg_graph_pv_free(&pv);
	return r;
}

static void key_text(lg_jbuf_t *b, const char *k){
	lg_jbuf_byte(b, JSB_KEY);
	lg_jbuf_add(b, k, strlen(k));
}

static void atom_json(lg_jbuf_t *b, const atom_t *a){
	size_t i = 0;
	lg_jbuf_byte(b, JSB_OBJ);
	key_text(b, "path");
	lg_jbuf_byte(b, JSB_ARR);
	while(i < a->n && a->p[i] == 'K'){
		uint64_t kn;
		i++;
		decode(kn, a->p, i);
		lg_jbuf_byte(b, JSB_STR);
		lg_jbuf_add(b, a->p + i, (size_t)kn);
		i += (size_t)kn;
	}
	lg_jbuf_byte(b, JSB_ARR_END);
	const uint8_t tag = a->p[i++];
	if(tag == 'L' || tag == 'M'){
		key_text(b, tag == 'L' ? "value" : "member");
		lg_jbuf_add(b, a->p + i, a->n - i);
	}else{
		key_text(b, "empty");
		lg_jbuf_byte(b, JSB_STR);
		lg_jbuf_add(b, tag == 'O' ? "object" : "set", tag == 'O' ? 6 : 3);
	}
	lg_jbuf_byte(b, JSB_OBJ_END);
}

typedef struct {
	lg_graph_txn_t txn;
	const path_t *pt;
	aset_t cur;
	size_t open;      /* atoms of cur without a txn yet */
	lg_txnid_t prev;  /* the txn of the newest state read that is older than none: the one before the state about to be read */
	int started, done;
	lg_prov_info_t *info;
} walk_t;

// the next state back in time (txn t; ver the version it holds, 0 for the property being absent)
static lg_err_t step(walk_t *w, lg_txnid_t t, lg_logid_t ver){
	aset_t old = { .lg = w->cur.lg };
	lg_err_t r = LG_OK;
	if(ver)
		r = version_atoms(w->txn, ver, w->pt, &old);
	if(r){
		aset_free(&old);
		return r;
	}
	if(!w->started){
		w->started = 1;
		w->cur = old;
		w->open = w->cur.n;
		w->info->exists = w->cur.n > 0;
		w->info->atoms = w->cur.n;
		if(!w->info->exists && !ver)
			w->info->ended = t; // the property was deleted here
		w->prev = t;
		return LG_OK;
	}
	if(!w->info->exists){ // looking for when the target went away: the txn after the newest state that had it
		if(old.n){
			w->info->ended = w->prev;
			w->done = 1;
		}
		w->prev = t;
		aset_free(&old);
		return LG_OK;
	}
	size_t j = 0;
	for(size_t i = 0; i < w->cur.n; i++){
		atom_t *a = &w->cur.a[i];
		if(a->txn)
			continue;
		while(j < old.n && atom_key_cmp(&old.a[j], a) < 0)
			j++;
		if(j < old.n && !atom_key_cmp(&old.a[j], a))
			continue;
		a->txn = w->prev;
		w->open--;
	}
	w->prev = t;
	aset_free(&old);
	return LG_OK;
}

lg_err_t lg_prov(lg_graph_txn_t txn, lg_logid_t owner, const uint8_t *path, size_t plen, lg_txnid_t asof, size_t sample_max, lg_prov_emit_t emit, void *ud, lg_prov_info_t *info){
	memset(info, 0, sizeof *info);
	if(!sample_max)
		sample_max = LG_PROV_SAMPLE;
	path_t pt;
	lg_err_t r = parse_path(path, plen, &pt);
	if(r)
		return r;
	const lg_logid_t before = lg_graph_asof_log(txn, asof);
	lg_logid_t gone = 0, ends[2] = { 0, 0 };
	if(!owner){ // the graph itself: only its meta is traced
		if(pt.e[0].n != 1 + LG_PROV_META_LEN || memcmp(pt.e[0].p + 1, LG_PROV_META, LG_PROV_META_LEN))
			return LG_E_BAD_ARG;
		info->owner = LG_PROV_GRAPH;
	}else{
		lg_entry_t *o = lg_graph_entry(txn, owner);
		if(!o)
			return lg_graph_txn_error(txn) ? lg_graph_txn_error(txn) : LG_E_NOT_FOUND;
		const int kind = o->rectype;
		if(kind != LG_GRAPH_NODE && kind != LG_GRAPH_EDGE){
			lg_mem_free(o);
			return LG_E_NOT_FOUND;
		}
		if(before && owner >= before){ // made after `asof`: there was no such record then
			lg_mem_free(o);
			return LG_E_NOT_FOUND;
		}
		info->owner = kind;
		// a deleted node or edge takes its properties with it, and so does the deletion of an endpoint of an edge
		gone = o->next;
		if(kind == LG_GRAPH_EDGE){
			ends[0] = ((lg_edge_t *)o)->src;
			ends[1] = ((lg_edge_t *)o)->tgt;
		}
		lg_mem_free(o);
	}
	for(int i = 0; i < 2 && ends[i]; i++){
		lg_entry_t *x = lg_graph_entry(txn, ends[i]);
		if(!x)
			return lg_graph_txn_error(txn) ? lg_graph_txn_error(txn) : LG_E_CORRUPT;
		if(x->next && (!gone || x->next < gone))
			gone = x->next;
		lg_mem_free(x);
	}
	if(gone && (!before || gone < before)){
		info->ended = lg_graph_log_txnid(txn, gone);
		return info->ended ? LG_OK : lg_graph_txn_error(txn) ? lg_graph_txn_error(txn) : LG_E_CORRUPT;
	}

	lg_strid_t key;
	r = lg_graph_string_lookup(txn, &key, pt.e[0].p + 1, pt.e[0].n - 1);
	if(r == LG_E_NOT_FOUND)
		return lg_graph_txn_error(txn);
	if(r)
		return r;
	lg_logid_t *ids;
	size_t m;
	if((r = lg_graph_prop_versions(txn, owner, key, asof, &ids, &m)) || !m)
		return r;

	const size_t lo = m > LG_PROV_VERSIONS ? m - LG_PROV_VERSIONS : 0;
	walk_t w = { .txn = txn, .pt = &pt, .info = info };
	w.cur.lg = lg_graph_lg(lg_graph_txn_graph(txn));
	for(size_t i = m; !r && !w.done && i-- > lo && (!w.started || w.open || !info->exists);){
		lg_prop_t *p = lg_graph_prop(txn, ids[i]);
		if(!p){
			r = lg_graph_txn_error(txn) ? lg_graph_txn_error(txn) : LG_E_CORRUPT;
			break;
		}
		const lg_logid_t next = p->next;
		lg_mem_free(p);
		if(next && (!before || next < before) && !u64_find(ids, m, next, NULL)){ // a deletion ended this version: the property was absent after it
			const lg_txnid_t gt = lg_graph_log_txnid(txn, next);
			if(!gt){
				r = lg_graph_txn_error(txn) ? lg_graph_txn_error(txn) : LG_E_CORRUPT;
				break;
			}
			r = step(&w, gt, 0);
			if(r || w.done || (w.started && info->exists && !w.open))
				break;
		}
		const lg_txnid_t vt = lg_graph_log_txnid(txn, ids[i]);
		if(!vt){
			r = lg_graph_txn_error(txn) ? lg_graph_txn_error(txn) : LG_E_CORRUPT;
			break;
		}
		r = step(&w, vt, ids[i]);
	}
	lg_mem_free(ids);
	if(!r && info->exists){
		if(w.open){
			info->truncated = lo > 0;
			for(size_t i = 0; i < w.cur.n; i++)
				if(!w.cur.a[i].txn)
					w.cur.a[i].txn = w.prev;
		}
		qsort(w.cur.a, w.cur.n, sizeof *w.cur.a, atom_txn_cmp);
		for(size_t i = 0; !r && i < w.cur.n;){
			size_t j = i;
			lg_jbuf_t sample = { 0 };
			while(j < w.cur.n && w.cur.a[j].txn == w.cur.a[i].txn){
				if(j - i < sample_max)
					atom_json(&sample, &w.cur.a[j]);
				j++;
			}
			r = sample.err ? LG_E_NOMEM : emit(ud, w.cur.a[i].txn, j - i, &sample);
			lg_jbuf_free(&sample);
			i = j;
		}
	}
	aset_free(&w.cur);
	return r;
}

lg_err_t lg_prov_props(lg_graph_txn_t txn, lg_logid_t owner, lg_txnid_t asof, lg_jbuf_t *names, int *kind){
	if(!owner){
		*kind = LG_PROV_GRAPH;
		lg_prop_t *m = lg_graph_get(txn, LG_PROV_META, LG_PROV_META_LEN, asof);
		if(!m)
			return lg_graph_txn_error(txn);
		lg_mem_free(m);
		if(names){
			lg_jbuf_byte(names, JSB_STR);
			lg_jbuf_add(names, LG_PROV_META, LG_PROV_META_LEN);
		}
		return names && names->err ? LG_E_NOMEM : LG_OK;
	}
	lg_entry_t *o = lg_graph_entry(txn, owner);
	if(!o)
		return lg_graph_txn_error(txn) ? lg_graph_txn_error(txn) : LG_E_NOT_FOUND;
	*kind = o->rectype;
	const lg_logid_t before = asof ? lg_graph_asof_log(txn, asof) : 0;
	if((*kind != LG_GRAPH_NODE && *kind != LG_GRAPH_EDGE) || (before && owner >= before)){ // or made after `asof`
		lg_mem_free(o);
		return lg_graph_txn_error(txn) ? lg_graph_txn_error(txn) : LG_E_NOT_FOUND;
	}
	lg_err_t r = LG_OK;
	if(names){
		lg_graph_iter_t it = *kind == LG_GRAPH_NODE ? lg_graph_node_props(txn, (lg_node_t *)o, asof) : lg_graph_edge_props(txn, (lg_edge_t *)o, asof);
		if(!it)
			r = lg_graph_txn_error(txn) ? lg_graph_txn_error(txn) : LG_E_NOMEM;
		lg_entry_t *e;
		while(!r && (e = lg_graph_iter_next(it))){
			size_t kn;
			const char *k = lg_graph_string(txn, ((lg_prop_t *)e)->key, &kn);
			if(!k)
				r = lg_graph_txn_error(txn) ? lg_graph_txn_error(txn) : LG_E_CORRUPT;
			else if(!kn || k[0] != '$'){
				lg_jbuf_byte(names, JSB_STR);
				lg_jbuf_add(names, k, kn);
				if(names->err)
					r = LG_E_NOMEM;
			}
			lg_mem_free(e);
		}
		if(it)
			lg_graph_iter_close(it);
		if(!r)
			r = lg_graph_txn_error(txn);
	}
	lg_mem_free(o);
	return r;
}
