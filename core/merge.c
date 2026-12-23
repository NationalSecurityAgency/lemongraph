#include <assert.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "jwalk.h"
#include "jwrite.h"
#include "lg_error_int.h"
#include "merge.h"
#include "valcmp.h"

typedef struct { const uint8_t *p; size_t n; size_t seq; uint64_t key; } elem_t;

// Sanitizer and LG_DEBUG builds verify that every stored array the merge reads is sorted and duplicate-free
#if defined(LG_DEBUG) || defined(__SANITIZE_ADDRESS__)
#define CHECK_INVARIANT 1
#elif defined(__has_feature)
#if __has_feature(address_sanitizer)
#define CHECK_INVARIANT 1
#endif
#endif

// An element's sort key: the type byte, then the first 5 text bytes of a string (zero padded) and min(length, 5). Keys that differ
// decide the order without touching the text, which is where a big sort spends its time; equal keys fall through to the text.
static inline uint64_t elem_key(const uint8_t *p, size_t n){
	uint64_t k = (uint64_t)p[0] << 56;
	if(p[0] == JSB_STR){
		size_t t = n - 1, m = t < 5 ? t : 5;
		for(size_t i = 0; i < m; i++)
			k |= (uint64_t)p[1 + i] << (48 - 8 * i);
		k |= m;
	}
	return k;
}

// lg_value_cmp on array elements without the call in the common cases (the byte after an element is its terminator, which text
// ordering ignores). 0 means identical text.
static inline int vcmp(const elem_t *a, const elem_t *b){
	if(a->key != b->key)
		return a->key < b->key ? -1 : 1;
	uint8_t ta = a->p[0];
	if(ta == JSB_STR){
		size_t an = a->n - 1, bn = b->n - 1, m = an < bn ? an : bn;
		int r = m ? memcmp(a->p + 1, b->p + 1, m) : 0;
		if(r)
			return r < 0 ? -1 : 1;
		return an < bn ? -1 : an > bn;
	}
	if(ta == JSB_NUM)
		return lg_value_cmp(a->p, a->n + 1, b->p, b->n + 1);
	return 0;
}

static inline int ecmp(const elem_t *a, const elem_t *b){
	int r = vcmp(a, b);
	return r ? r : (a->seq > b->seq) - (a->seq < b->seq);
}

// equal text for strings, numerically equal for numbers (the terminators differ and must not count)
static inline int same(const elem_t *a, const elem_t *b){
	if(a->p[0] != b->p[0])
		return 0;
	if(a->p[0] != JSB_NUM)
		return a->n == b->n && !memcmp(a->p, b->p, a->n);
	return lg_value_equiv(a->p, a->n + 1, b->p, b->n + 1);
}

// stable merge sort in the tree so that ecmp inlines; tmp holds n / 2 elements
static void esort(elem_t *a, elem_t *tmp, size_t n){
	if(n <= 12){
		for(size_t i = 1; i < n; i++){
			elem_t x = a[i];
			size_t j = i;
			while(j && ecmp(&a[j - 1], &x) > 0){
				a[j] = a[j - 1];
				j--;
			}
			a[j] = x;
		}
		return;
	}
	size_t h = n / 2;
	esort(a, tmp, h);
	esort(a + h, tmp, n - h);
	if(ecmp(&a[h - 1], &a[h]) <= 0)
		return;
	memcpy(tmp, a, h * sizeof *a);
	size_t i = 0, j = h, k = 0;
	while(i < h && j < n)
		a[k++] = ecmp(&tmp[i], &a[j]) <= 0 ? tmp[i++] : a[j++];
	while(i < h)
		a[k++] = tmp[i++];
}

// next element of a stored scalar array: 1 element, 0 at the closing marker, -1 not a scalar
static inline int old_next(const uint8_t **pp, const uint8_t *close, elem_t *e){
	const uint8_t *p = *pp;
	if(p >= close)
		return 0;
	uint8_t t = *p;
	const uint8_t *q = p + 1;
	if(t == JSB_NUM || t == JSB_STR){
		while(q < close && *q < JSB_OBJ)
			q++;
	}else if(t < JSB_NULL || t > JSB_TRUE){
		return -1;
	}
	*pp = q;
	e->p = p;
	e->n = (size_t)(q - p);
	e->key = elem_key(p, e->n);
	return 1;
}

// Stored values are trusted: arrays hold scalars only, so an array ends at its first closing marker and can be skipped by
// scanning for one, where the general walker visits every element. A big stored array is never walked element by element.
static int tskip(lg_jw_t *w){
	const uint8_t *p = w->p;
	if(p >= w->end)
		return 0;
	switch(*p){
	case JSB_NULL: case JSB_FALSE: case JSB_TRUE:
		w->p = p + 1;
		return 1;
	case JSB_NUM: case JSB_STR:
		w->p = p + 1;
		w->p += lg_jw_text(w);
		return 1;
	case JSB_ARR: {
		const uint8_t *q = memchr(p + 1, JSB_ARR_END, (size_t)(w->end - p - 1));
		if(!q)
			return 0;
		w->p = q + 1;
		return 1;
	}
	case JSB_OBJ:
		w->p = p + 1;
		while(w->p < w->end && *w->p != JSB_OBJ_END){
			if(*w->p++ != JSB_KEY)
				return 0;
			w->p += lg_jw_text(w);
			if(!tskip(w))
				return 0;
		}
		return w->p < w->end && ++w->p;
	}
	return 0;
}

static int tmember(lg_jw_t *w, const uint8_t **k, size_t *kn, const uint8_t **v, size_t *vn){
	if(w->p >= w->end)
		return -1;
	if(*w->p == JSB_OBJ_END)
		return 0;
	if(*w->p++ != JSB_KEY)
		return -1;
	*kn = lg_jw_text(w);
	*k = w->p;
	w->p += *kn;
	const uint8_t *s = w->p;
	if(!tskip(w))
		return -1;
	*v = s;
	*vn = (size_t)(w->p - s);
	return 1;
}

// The incoming array's elements, sorted by the value order and duplicate-free. Returns the count; *out is sbuf or a malloc
// block the caller frees. 0 with o->err set when the slice is malformed or holds a container.
static size_t batch_elems(lg_jbuf_t *o, const uint8_t *b, size_t bn, elem_t *sbuf, size_t scap, elem_t **out){
	elem_t *el = sbuf;
	size_t cap = scap, n = 0, m = 0;
	int sorted = 1;
	lg_jw_t w = { b + 1, b + bn, NULL };
	*out = sbuf;
	while(w.p < w.end && *w.p != JSB_ARR_END){
		const uint8_t *e;
		size_t en;
		if(!lg_jw_value(&w, &e, &en) || e[0] == JSB_ARR || e[0] == JSB_OBJ){
			o->err = 1;
			return 0;
		}
		if(n == cap){
			elem_t *g = el == sbuf ? malloc(cap * 2 * sizeof *g) : realloc(el, cap * 2 * sizeof *g);
			if(!g){
				o->err = 1;
				return 0;
			}
			if(el == sbuf)
				memcpy(g, sbuf, n * sizeof *g);
			el = *out = g;
			cap *= 2;
		}
		el[n] = (elem_t){ e, en, n, elem_key(e, en) };
		if(n && sorted && ecmp(&el[n - 1], &el[n]) > 0)
			sorted = 0;
		n++;
	}
	if(!sorted){
		elem_t tbuf[64], *tmp = n / 2 <= 64 ? tbuf : malloc(n / 2 * sizeof *tmp);
		if(!tmp){
			o->err = 1;
			return 0;
		}
		esort(el, tmp, n);
		if(tmp != tbuf)
			free(tmp);
	}
	for(size_t i = 0; i < n; i++)
		if(!m || !same(&el[m - 1], &el[i]))
			el[m++] = el[i];
	return m;
}

// an element start is a type byte (>= JSB_NULL); text never holds a byte >= JSB_OBJ. From any position inside the array this
// finds the next element start (or close).
static inline const uint8_t *align_elem(const uint8_t *q, const uint8_t *close){
	while(q < close && *q < JSB_OBJ)
		q++;
	return q;
}

// 1 if the element sorts strictly before t and is not equal to it
static inline int before(const elem_t *e, const elem_t *t){
	return vcmp(e, t) < 0 && !same(e, t);
}

// From the element at pos (an element boundary), the first boundary whose element is not strictly before t: the stored elements
// in between are all copied unchanged and none of them equals t. Gallops, then bisects over bytes (stored arrays are sorted,
// and an element start can be found from any byte), so a few incoming values cost a few comparisons, not one per stored value.
static const uint8_t *skip_before(const uint8_t *pos, const uint8_t *close, const elem_t *t){
	const uint8_t *lo = pos, *hi = close, *q;
	elem_t e;
	size_t step = 256;
	for(;;){
		if((size_t)(close - lo) <= step)
			break;
		q = align_elem(lo + step, close);
		const uint8_t *p = q;
		if(q >= close || old_next(&p, close, &e) <= 0)
			break;
		if(before(&e, t)){
			lo = q + e.n;
			step <<= 1;
		}else{
			hi = q;
			break;
		}
	}
	while(hi - lo > 64){
		const uint8_t *mid = lo + (size_t)(hi - lo) / 2;
		q = align_elem(mid, hi);
		const uint8_t *p = q;
		if(q >= hi || old_next(&p, close, &e) <= 0){
			hi = mid;
		}else if(before(&e, t)){
			lo = q + e.n;
		}else{
			hi = q;
		}
	}
	q = lo;
	while(q < hi){
		const uint8_t *p = q;
		if(old_next(&p, close, &e) <= 0 || !before(&e, t))
			break;
		q = p;
	}
	return q;
}

#define MERGE_CORRUPT 2 // lg_jbuf_t.err for a malformed stored array or object (1 is the buffer failing to grow)

// Merges the incoming array slice b into the stored array slice a (NULL for none). The result is sorted by the value order
// with equal values once; of equal values the stored one stays, else the first incoming one in the order, so adding a value that
// is there already in another spelling (1.0 to [1]) changes nothing. Stored arrays are
// sorted and duplicate-free already, so only b is sorted, and the stored array is copied in runs between the places where
// incoming values go.
static void merge_arr(lg_jbuf_t *o, const uint8_t *a, size_t an, const uint8_t *b, size_t bn){
	elem_t sbuf[64], *el;
	size_t m = batch_elems(o, b, bn, sbuf, 64, &el);
	if(o->err){
		if(el != sbuf)
			free(el);
		return;
	}
	lg_jbuf_byte(o, JSB_ARR);
	const uint8_t *pos = a ? a + 1 : NULL, *close = a ? a + an - 1 : NULL;
	elem_t cur = { NULL, 0, 0, 0 }, last = { NULL, 0, 0, 0 };
	int have = a ? old_next(&pos, close, &cur) : 0;
#ifdef CHECK_INVARIANT
	if(a){
		const uint8_t *p2 = a + 1;
		elem_t prev, nx;
		int rc = old_next(&p2, close, &prev);
		while(rc > 0 && (rc = old_next(&p2, close, &nx)) > 0){
			assert(vcmp(&prev, &nx) < 0 && !same(&prev, &nx));
			prev = nx;
		}
		assert(rc == 0);
	}
#endif
	const uint8_t *run = NULL, *run_end = NULL; // pending contiguous bytes of the stored array
	size_t j = 0;
	if(have < 0)
		o->err = MERGE_CORRUPT;
	while(have > 0 && !o->err){
		if(j >= m){
			if(!run)
				run = cur.p;
			run_end = close;
			break;
		}else{
			const uint8_t *lo = skip_before(cur.p, close, &el[j]);
			if(lo > cur.p){
				if(!run)
					run = cur.p;
				run_end = lo;
				last.p = NULL;
				pos = lo;
				have = old_next(&pos, close, &cur);
				if(have < 0)
					o->err = MERGE_CORRUPT;
				continue;
			}
			if(vcmp(&cur, &el[j]) > 0){
				if((last.p && same(&last, &el[j])) || same(&cur, &el[j])){ // an equal value is there already: it stays
					j++;
					continue;
				}
				if(run){
					lg_jbuf_add(o, run, (size_t)(run_end - run));
					run = NULL;
				}
				lg_jbuf_add(o, el[j].p, el[j].n);
				last = el[j++];
				continue;
			}
			if(!run)
				run = cur.p;
			run_end = cur.p + cur.n;
			last = cur;
		}
		have = old_next(&pos, close, &cur);
		if(have < 0)
			o->err = MERGE_CORRUPT;
	}
	if(!o->err && run){
		lg_jbuf_add(o, run, (size_t)(run_end - run));
		run = NULL;
	}
	// incoming values that sort after every stored one
	for(; !o->err && j < m; j++){
		if(last.p && same(&last, &el[j]))
			continue;
		lg_jbuf_add(o, el[j].p, el[j].n);
		last = el[j];
	}
	lg_jbuf_byte(o, JSB_ARR_END);
	if(el != sbuf)
		free(el);
}

typedef struct { const uint8_t *k, *v; size_t kn, vn, i; } mem_t;

static int mem_cmp(const void *x, const void *y){
	const mem_t *a = x, *b = y;
	size_t n = a->kn < b->kn ? a->kn : b->kn;
	int r = memcmp(a->k, b->k, n);
	if(r)
		return r;
	if(a->kn != b->kn)
		return a->kn < b->kn ? -1 : 1;
	return (a->i > b->i) - (a->i < b->i);
}

static int same_key(const mem_t *a, const mem_t *b){ return a->kn == b->kn && !memcmp(a->k, b->k, a->kn); }

// the members of an object slice; NULL (and *count 0) when empty, LG_E_NOMEM reported through *err
static mem_t *members(const uint8_t *v, size_t n, size_t *count, mem_t *buf, size_t bufn, lg_err_t *err){
	lg_jw_t w = { v + 1, v + n, NULL };
	const uint8_t *k, *e;
	size_t kn, en, c = 0;
	while(lg_jw_member(&w, &k, &kn, &e, &en) > 0)
		c++;
	*count = c;
	if(!c)
		return NULL;
	mem_t *m = c <= bufn ? buf : malloc(c * sizeof *m);
	if(!m){
		*err = LG_E_NOMEM;
		return NULL;
	}
	w = (lg_jw_t){ v + 1, v + n, NULL };
	for(size_t i = 0; i < c; i++){
		lg_jw_member(&w, &m[i].k, &m[i].kn, &m[i].v, &m[i].vn);
		m[i].i = i;
	}
	return m;
}

// the patch member with key k in a key-sorted copy (sorted is NULL for a handful of members, which are scanned in m), or NULL
static const mem_t *mem_find(const mem_t *m, const mem_t *sorted, size_t count, const uint8_t *k, size_t kn){
	if(!sorted){
		for(size_t i = 0; i < count; i++)
			if(m[i].kn == kn && !memcmp(m[i].k, k, kn))
				return &m[i];
		return NULL;
	}
	size_t lo = 0, hi = count;
	while(lo < hi){
		size_t mid = lo + (hi - lo) / 2;
		const mem_t *e = &sorted[mid];
		size_t n = e->kn < kn ? e->kn : kn;
		int r = memcmp(e->k, k, n);
		if(!r && e->kn != kn)
			r = e->kn < kn ? -1 : 1;
		if(!r)
			return e;
		if(r < 0)
			lo = mid + 1;
		else
			hi = mid;
	}
	return NULL;
}

static void merge_val(lg_jbuf_t *o, const uint8_t *a, size_t an, const uint8_t *b, size_t bn, unsigned depth){
	if(b[0] == JSB_OBJ && depth < 150){
		const uint8_t *k, *v;
		size_t kn, vn;
		lg_jbuf_byte(o, JSB_OBJ);
		if(a && a[0] == JSB_OBJ){
			// Stored members are walked once, each looked up in the patch; the patch members that were not hit follow in
			// patch order. The patch has one member per key (check_val/compact), the stored object is trusted to have the same.
			lg_err_t err = LG_OK;
			size_t count;
			mem_t small[8], *m = members(b, bn, &count, small, 8, &err);
			mem_t *sorted = NULL;
			uint8_t hitbuf[8], *hit = hitbuf;
			if(!err && count > 8){
				sorted = malloc(count * sizeof *sorted + count);
				if(!sorted){
					err = LG_E_NOMEM;
				}else{
					memcpy(sorted, m, count * sizeof *m);
					qsort(sorted, count, sizeof *sorted, mem_cmp);
					hit = (uint8_t *)(sorted + count);
				}
			}
			if(err){
				if(m != small)
					free(m);
				if(!o->err)
					o->err = 1;
				return;
			}
			memset(hit, 0, count);
			lg_jw_t wa = { a + 1, a + an, NULL };
			int got;
			while((got = tmember(&wa, &k, &kn, &v, &vn)) > 0){
				const mem_t *e = mem_find(m, sorted, count, k, kn);
				lg_jbuf_byte(o, JSB_KEY);
				lg_jbuf_add(o, k, kn);
				if(e){
					hit[e->i] = 1;
					merge_val(o, v, vn, e->v, e->vn, depth + 1);
				}else{
					lg_jbuf_add(o, v, vn);
				}
			}
			for(size_t i = 0; i < count; i++){
				if(hit[i])
					continue;
				lg_jbuf_byte(o, JSB_KEY);
				lg_jbuf_add(o, m[i].k, m[i].kn);
				merge_val(o, NULL, 0, m[i].v, m[i].vn, depth + 1);
			}
			if(got < 0 && !o->err) // a stored object damaged inside: as for an array, not a loss of the members after it
				o->err = MERGE_CORRUPT;
			free(sorted);
			if(m != small)
				free(m);
		}else{
			lg_jw_t wb = { b + 1, b + bn, NULL };
			while(lg_jw_member(&wb, &k, &kn, &v, &vn) > 0){
				lg_jbuf_byte(o, JSB_KEY);
				lg_jbuf_add(o, k, kn);
				merge_val(o, NULL, 0, v, vn, depth + 1);
			}
		}
		lg_jbuf_byte(o, JSB_OBJ_END);
		return;
	}
	if(b[0] == JSB_ARR){
		merge_arr(o, a && a[0] == JSB_ARR ? a : NULL, an, b, bn);
		return;
	}
	lg_jbuf_add(o, b, bn);
}

// ---- validation: arrays hold scalars only; an object repeating a key keeps the last value ----

typedef struct { char buf[256]; size_t n; int hit; } path_t; // hit: a container was found inside an array, buf is its path

static size_t path_push(path_t *p, const char *s, size_t n, int dot){
	size_t save = p->n;
	if(dot && p->n < sizeof p->buf - 1)
		p->buf[p->n++] = '.';
	for(size_t i = 0; i < n && p->n < sizeof p->buf - 1; i++)
		p->buf[p->n++] = s[i];
	return save;
}

// LG_OK; LG_E_BAD_ARG for a malformed value, or for a container inside an array (path->hit set and the path recorded); LG_E_NOMEM.
// *dups is set when some object repeats a key
static lg_err_t check_val(const uint8_t *v, size_t n, unsigned depth, path_t *path, int *dups){
	if(depth > 140) // below every entry point's own nesting limit, so a backstop
		return LG_E_BAD_ARG;
	if(v[0] == JSB_ARR){
		lg_jw_t w = { v + 1, v + n, NULL };
		size_t idx = 0;
		while(w.p < w.end && *w.p != JSB_ARR_END){
			const uint8_t *e;
			size_t en;
			if(!lg_jw_value(&w, &e, &en))
				return LG_E_BAD_ARG;
			if(e[0] == JSB_ARR || e[0] == JSB_OBJ){
				char seg[24];
				path_push(path, seg, (size_t)snprintf(seg, sizeof seg, "[%zu]", idx), 0);
				path->hit = 1;
				return LG_E_BAD_ARG;
			}
			idx++;
		}
		return LG_OK;
	}
	if(v[0] != JSB_OBJ)
		return LG_OK;
	lg_jw_t w = { v + 1, v + n, NULL };
	const uint8_t *k, *e;
	size_t kn, en, count = 0;
	int r;
	while((r = lg_jw_member(&w, &k, &kn, &e, &en)) > 0){
		count++;
		if(e[0] == JSB_ARR || e[0] == JSB_OBJ){
			size_t save = path_push(path, (const char *)k, kn, 1);
			lg_err_t ce = check_val(e, en, depth + 1, path, dups);
			if(ce)
				return ce;
			path->n = save;
		}
	}
	if(r < 0)
		return LG_E_BAD_ARG;
	if(count < 2 || *dups)
		return LG_OK;
	lg_err_t err = LG_OK;
	mem_t small[16], *m = members(v, n, &count, small, 16, &err);
	if(err)
		return err;
	if(count <= 16){
		for(size_t i = 1; i < count && !*dups; i++)
			for(size_t j = 0; j < i; j++)
				if(same_key(&m[i], &m[j])){
					*dups = 1;
					break;
				}
	}else{
		qsort(m, count, sizeof *m, mem_cmp);
		for(size_t i = 1; i < count; i++)
			if(same_key(&m[i], &m[i - 1])){
				*dups = 1;
				break;
			}
	}
	if(m != small)
		free(m);
	return LG_OK;
}

// Compacts a checked value in place so that every object has one member per key, and returns the new length (at most n;
// SIZE_MAX on out of memory). jsb tokens carry no lengths, so removing a member only slides the bytes after it forward. The member
// that stays is the key's LAST occurrence, at its own position; earlier occurrences are dropped. With deep, nested objects are
// compacted too (their members, being checked values, hold no objects inside arrays). Bytes past the returned length are
// garbage. Nothing is allocated for objects of up to 16 members.
static size_t compact(uint8_t *v, size_t n, int deep){
	if(v[0] != JSB_OBJ)
		return n;
	lg_err_t err = LG_OK;
	size_t count;
	mem_t small[16], *m = members(v, n, &count, small, 16, &err);
	if(err)
		return (size_t)-1;
	if(!count)
		return n;
	unsigned char skipbuf[16], *skip = skipbuf;
	if(count > 16 && !(skip = malloc(count))){
		free(m);
		return (size_t)-1;
	}
	memset(skip, 0, count);
	if(count <= 16){
		for(size_t i = 0; i < count; i++)
			for(size_t j = i + 1; j < count; j++)
				if(same_key(&m[i], &m[j])){
					skip[i] = 1;
					break;
				}
	}else{
		mem_t *sorted = malloc(count * sizeof *sorted);
		if(!sorted){
			free(skip);
			free(m);
			return (size_t)-1;
		}
		memcpy(sorted, m, count * sizeof *m);
		qsort(sorted, count, sizeof *sorted, mem_cmp);
		for(size_t i = 0; i + 1 < count; i++)
			if(same_key(&sorted[i], &sorted[i + 1]))
				skip[sorted[i].i] = 1;
		free(sorted);
	}
	uint8_t *w = v + 1;
	size_t rc = 0;
	for(size_t i = 0; i < count; i++){
		if(skip[i])
			continue;
		uint8_t *k = (uint8_t *)m[i].k - 1, *val = (uint8_t *)m[i].v;
		size_t vn = m[i].vn;
		if(deep && (rc = compact(val, vn, 1)) == (size_t)-1)
			break;
		if(deep)
			vn = rc;
		memmove(w, k, m[i].kn + 1);
		w += m[i].kn + 1;
		memmove(w, val, vn);
		w += vn;
		rc = 0;
	}
	if(skip != skipbuf)
		free(skip);
	if(m != small)
		free(m);
	if(rc == (size_t)-1)
		return rc;
	*w++ = JSB_OBJ_END;
	return (size_t)(w - v);
}

static int slice_of(const uint8_t *doc, size_t len, const uint8_t **v, size_t *n){
	if(!doc || len < 2 || doc[len - 1] != JSB_DOC_END)
		return 0;
	lg_jw_t w = { doc, doc + len - 1, NULL };
	return lg_jw_value(&w, v, n) && w.p == w.end;
}

lg_err_t lg_value_merge_key(lg_t *lg, const char *key, const void *old, size_t oldlen, const void *add, size_t addlen, uint8_t **out, size_t *outlen){
	const uint8_t *a = NULL, *b;
	size_t an = 0, bn;
	if(!slice_of(add, addlen, &b, &bn))
		return LG_E_BAD_ARG;
	// the stored value is trusted; only its document framing is checked
	if(old && oldlen >= 2 && ((const uint8_t *)old)[oldlen - 1] == JSB_DOC_END){
		a = old;
		an = oldlen - 1;
#ifdef CHECK_INVARIANT
		const uint8_t *chk;
		size_t chkn;
		assert(slice_of(old, oldlen, &chk, &chkn) && chkn == an);
#endif
	}
	path_t path = { .n = 0 };
	int dups = 0;
	lg_err_t r = check_val(b, bn, 0, &path, &dups);
	if(path.hit){
		const char *rest = path.buf[0] == '.' && !key ? path.buf + 1 : path.buf;
		lg_set_error(lg, LG_E_BAD_ARG, "arrays may hold only scalars: %s%.*s", key ? key : "", (int)(path.buf + path.n - rest), rest);
		return LG_E_BAD_ARG;
	}
	if(r)
		return r;
	lg_jbuf_t nb = { 0 };
	if(dups){
		lg_jbuf_add(&nb, b, bn);
		size_t cn = nb.err ? (size_t)-1 : compact(nb.p, nb.n, 1);
		if(cn == (size_t)-1){
			free(nb.p);
			return LG_E_NOMEM;
		}
		b = nb.p;
		bn = cn;
	}
	// The result is no longer than both inputs together. When that is big it is built in the block handed to the caller, so
	// that a large value is written once instead of being grown by doubling and copied again.
	lg_jbuf_t o = { 0 };
	uint8_t *res = NULL;
	if(an + bn > 4096){
		res = lg_mem_alloc(lg, an + bn + 16);
		if(!res){
			free(nb.p);
			return LG_E_NOMEM;
		}
		o = (lg_jbuf_t){ res, 0, an + bn + 16, 0, 1 };
	}
	merge_val(&o, a, an, b, bn, 0);
	free(nb.p);
	lg_jbuf_byte(&o, JSB_DOC_END);
	if(o.err){
		if(res)
			lg_mem_free(res);
		else
			free(o.p);
		return MERGE_CORRUPT == o.err ? LG_E_CORRUPT : LG_E_NOMEM;
	}
	if(!res){
		// jbuf grows with libc realloc; hand the caller a block from the context's allocator
		res = lg_mem_alloc(lg, o.n);
		if(!res){
			free(o.p);
			return LG_E_NOMEM;
		}
		memcpy(res, o.p, o.n);
		free(o.p);
	}
	*out = res;
	*outlen = o.n;
	return LG_OK;
}

lg_err_t lg_value_merge(lg_t *lg, const void *old, size_t oldlen, const void *add, size_t addlen, uint8_t **out, size_t *outlen){
	return lg_value_merge_key(lg, NULL, old, oldlen, add, addlen, out, outlen);
}

// scalars of one type that are the same: equal text, or numerically equal (each is followed by a terminator, which the number compare reads)
static int scalar_eq(const uint8_t *a, size_t an, const uint8_t *b, size_t bn){
	if(a[0] != b[0])
		return 0;
	switch(a[0]){
	case JSB_NUM: return lg_value_equiv(a, an + 1, b, bn + 1);
	case JSB_STR: return an == bn && !memcmp(a, b, an);
	case JSB_NULL: case JSB_FALSE: case JSB_TRUE: return 1;
	}
	return 0;
}

// the bytes [*from, *to) of v that path names: an object member (its key byte through its value) or an array entry
static int find_path(const uint8_t *v, size_t vn, lg_jw_t pw, const uint8_t **from, const uint8_t **to){
	for(;;){
		const uint8_t *e;
		size_t en;
		if(!lg_jw_value(&pw, &e, &en) || e[0] == JSB_ARR || e[0] == JSB_OBJ)
			return 0;
		const int last = pw.p >= pw.end;
		lg_jw_t w = { v + 1, v + vn, NULL };
		const uint8_t *k, *m;
		size_t kn, mn;
		if(v[0] == JSB_OBJ){
			if(e[0] != JSB_STR)
				return 0;
			int r;
			while((r = lg_jw_member(&w, &k, &kn, &m, &mn)) > 0 && !(kn == en - 1 && !memcmp(k, e + 1, kn)))
				;
			if(r <= 0)
				return 0;
			if(last){
				*from = k - 1;
				*to = m + mn;
				return 1;
			}
			v = m;
			vn = mn;
		}else if(v[0] == JSB_ARR && last){
			while(w.p < w.end && *w.p != JSB_ARR_END && lg_jw_value(&w, &m, &mn))
				if(scalar_eq(m, mn, e, en)){
					*from = m;
					*to = m + mn;
					return 1;
				}
			return 0;
		}else{
			return 0;
		}
	}
}

lg_err_t lg_value_remove(lg_t *lg, const void *doc, size_t len, const uint8_t *path, size_t pathlen, uint8_t **out, size_t *outlen){
	const uint8_t *v, *from, *to;
	size_t vn;
	*out = NULL;
	if(!slice_of(doc, len, &v, &vn) || !pathlen || !find_path(v, vn, (lg_jw_t){ path, path + pathlen, NULL }, &from, &to))
		return LG_OK;
	const uint8_t *d = doc;
	const size_t keep = len - (size_t)(to - from);
	uint8_t *res = lg_mem_alloc(lg, keep);
	if(!res)
		return LG_E_NOMEM;
	memcpy(res, d, (size_t)(from - d));
	memcpy(res + (from - d), to, len - (size_t)(to - d));
	*out = res;
	*outlen = keep;
	return LG_OK;
}

// every array inside the value is strictly increasing in the value order; LG_OK or LG_E_BAD_ARG
static lg_err_t check_sorted(const uint8_t *v, size_t n, unsigned depth){
	if(depth > 140)
		return LG_E_BAD_ARG;
	lg_jw_t w = { v + 1, v + n, NULL };
	if(v[0] == JSB_ARR){
		elem_t prev = { 0 };
		while(w.p < w.end && *w.p != JSB_ARR_END){
			const uint8_t *e;
			size_t en;
			if(!lg_jw_value(&w, &e, &en))
				return LG_E_BAD_ARG;
			elem_t cur = { e, en, 0, elem_key(e, en) };
			if(prev.p && !before(&prev, &cur))
				return LG_E_BAD_ARG;
			prev = cur;
		}
		return LG_OK;
	}
	if(v[0] != JSB_OBJ)
		return LG_OK;
	const uint8_t *k, *e;
	size_t kn, en;
	int r;
	while((r = lg_jw_member(&w, &k, &kn, &e, &en)) > 0)
		if((e[0] == JSB_ARR || e[0] == JSB_OBJ) && check_sorted(e, en, depth + 1))
			return LG_E_BAD_ARG;
	return r < 0 ? LG_E_BAD_ARG : LG_OK;
}

lg_err_t lg_value_check_stored(const void *v, size_t n){
	path_t path = { .n = 0 };
	int dups = 0;
	lg_err_t r = n ? check_val(v, n, 0, &path, &dups) : LG_E_BAD_ARG;
	if(r || dups)
		return r ? r : LG_E_BAD_ARG;
	return check_sorted(v, n, 0);
}

void lg_value_assert_stored(const void *v, size_t n){
#ifdef CHECK_INVARIANT
	const uint8_t *p = v;
	if(n >= 2 && (p[0] == JSB_ARR || p[0] == JSB_OBJ) && p[n - 1] == JSB_DOC_END){
		lg_err_t bad = lg_value_check_stored(p, n - 1);
		assert(!bad && "raw property setter given a non-canonical value: arrays must be sorted, duplicate-free and hold only scalars");
		(void)bad;
	}
#else
	(void)v;
	(void)n;
#endif
}

lg_err_t lg_obj_dedupe_top(lg_jbuf_t *out, const uint8_t *obj, size_t n){
	out->n = 0;
	if(obj[0] != JSB_OBJ)
		return LG_OK;
	lg_err_t err = LG_OK;
	size_t count;
	mem_t small[16], *m = members(obj, n, &count, small, 16, &err);
	if(err)
		return err;
	int dups = 0;
	if(count <= 16){
		for(size_t i = 1; i < count && !dups; i++)
			for(size_t j = 0; j < i && !dups; j++)
				dups = same_key(&m[i], &m[j]);
	}else{
		qsort(m, count, sizeof *m, mem_cmp);
		for(size_t i = 1; i < count && !dups; i++)
			dups = same_key(&m[i], &m[i - 1]);
	}
	if(m != small)
		free(m);
	if(!dups)
		return LG_OK;
	lg_jbuf_add(out, obj, n);
	size_t cn = out->err ? (size_t)-1 : compact(out->p, out->n, 0);
	if(cn == (size_t)-1)
		return LG_E_NOMEM;
	out->n = cn;
	return LG_OK;
}

// ---- diff: what turns one stored value into another, in the write language ----

#define DIFF_DEPTH 160 /* deeper than any stored value nests (lg_jw_skip refuses past 140) */

typedef struct { const uint8_t *k; size_t kn; const uint8_t *v; size_t vn; int seen; } dmem_t;
typedef struct { const uint8_t *k; size_t kn; } seg_t;
typedef struct { lg_jbuf_t *set, *rm; seg_t path[DIFF_DEPTH]; unsigned depth; } diff_t;

static int dmem_cmp(const void *a, const void *b){
	const dmem_t *x = a, *y = b;
	size_t m = x->kn < y->kn ? x->kn : y->kn;
	int r = m ? memcmp(x->k, y->k, m) : 0;
	return r ? r : (x->kn > y->kn) - (x->kn < y->kn);
}

// the members of an object slice (at its JSB_OBJ byte), sorted by key, so the other side's keys are found by bsearch;
// none for anything but an object
static lg_err_t dmembers(const uint8_t *o, size_t on, dmem_t **out, size_t *n){
	*out = NULL;
	*n = 0;
	if(!o || on < 2 || o[0] != JSB_OBJ)
		return LG_OK;
	lg_jw_t w = { o + 1, o + on, NULL };
	size_t cap = 0;
	dmem_t m = { 0 };
	int r;
	while((r = lg_jw_member(&w, &m.k, &m.kn, &m.v, &m.vn)) > 0){
		if(*n == cap){
			cap = cap ? 2 * cap : 16;
			dmem_t *p = realloc(*out, cap * sizeof *p);
			if(!p){
				free(*out);
				*out = NULL;
				*n = 0;
				return LG_E_NOMEM;
			}
			*out = p;
		}
		(*out)[(*n)++] = m;
	}
	if(r < 0){
		free(*out);
		*out = NULL;
		*n = 0;
		return LG_E_CORRUPT;
	}
	if(*n > 1)
		qsort(*out, *n, sizeof **out, dmem_cmp);
	return LG_OK;
}

// one path into rm: the member names down to here, then the last element (a member name, or a set entry as its slice)
static void rm_path(diff_t *d, const uint8_t *last, size_t ln, int is_key){
	lg_jbuf_byte(d->rm, JSB_ARR);
	for(unsigned i = 0; i < d->depth; i++)
		lg_w_str(d->rm, d->path[i].k, d->path[i].kn);
	if(is_key)
		lg_w_str(d->rm, last, ln);
	else
		lg_jbuf_add(d->rm, last, ln);
	lg_jbuf_byte(d->rm, JSB_ARR_END);
}

// the next element of an array: 1 and its slice, 0 at the end, -1 malformed
static int next_elem(lg_jw_t *w, const uint8_t **v, size_t *n){
	if(w->p >= w->end)
		return -1;
	if(*w->p == JSB_ARR_END)
		return 0;
	return lg_jw_value(w, v, n) ? 1 : -1;
}

// the set order on two entries, as the merge sorts them (vcmp): type first, strings by text, numbers by value (1 and 1.0 equal).
// The byte after an entry slice is whatever follows it in its array, so it must not count
static int entry_cmp(const uint8_t *a, size_t an, const uint8_t *b, size_t bn){
	if(a[0] != b[0])
		return a[0] < b[0] ? -1 : 1;
	if(a[0] == JSB_STR){
		size_t m = an < bn ? an : bn;
		int r = m > 1 ? memcmp(a + 1, b + 1, m - 1) : 0;
		return r ? (r < 0 ? -1 : 1) : (an > bn) - (an < bn);
	}
	if(a[0] == JSB_NUM)
		return lg_value_ncmp(a, an + 1, b, bn + 1);
	return 0;
}

// two sets (sorted, duplicate-free): the entries only in nv go to set under key k, those only in o become paths
static lg_err_t diff_set(diff_t *d, const uint8_t *k, size_t kn, const uint8_t *o, size_t on, const uint8_t *nv, size_t nn){
	lg_jw_t a = { o + 1, o + on, NULL }, b = { nv + 1, nv + nn, NULL };
	const uint8_t *x = NULL, *y = NULL;
	size_t xn = 0, yn = 0;
	int hx = next_elem(&a, &x, &xn), hy = next_elem(&b, &y, &yn), added = 0;
	d->path[d->depth++] = (seg_t){ k, kn };
	while(hx > 0 || hy > 0){
		int c = hx <= 0 ? 1 : hy <= 0 ? -1 : entry_cmp(x, xn, y, yn);
		if(c < 0){
			rm_path(d, x, xn, 0);
			hx = next_elem(&a, &x, &xn);
			continue;
		}
		if(c > 0){
			if(!added++){
				lg_w_keyn(d->set, k, kn);
				lg_jbuf_byte(d->set, JSB_ARR);
			}
			lg_jbuf_add(d->set, y, yn);
		}else
			hx = next_elem(&a, &x, &xn);
		hy = next_elem(&b, &y, &yn);
	}
	d->depth--;
	if(hx < 0 || hy < 0)
		return LG_E_CORRUPT;
	if(added)
		lg_jbuf_byte(d->set, JSB_ARR_END);
	return LG_OK;
}

// the members of set (without its braces) and the paths for object o -> nv
static lg_err_t diff_obj(diff_t *d, const uint8_t *o, size_t on, const uint8_t *nv, size_t nn){
	if(d->depth >= DIFF_DEPTH)
		return LG_E_CORRUPT;
	dmem_t *om;
	size_t onn;
	lg_err_t r = dmembers(o, on, &om, &onn);
	if(r)
		return r;
	lg_jw_t w = { nv + 1, nv + nn, NULL };
	dmem_t m = { 0 };
	int got;
	while(!r && (got = lg_jw_member(&w, &m.k, &m.kn, &m.v, &m.vn)) > 0){
		dmem_t *f = onn ? bsearch(&m, om, onn, sizeof *om, dmem_cmp) : NULL;
		if(f)
			f->seen = 1;
		if(f && f->v[0] == JSB_OBJ && m.v[0] == JSB_OBJ){
			size_t mark = d->set->n;
			lg_w_keyn(d->set, m.k, m.kn);
			lg_jbuf_byte(d->set, JSB_OBJ);
			size_t open = d->set->n;
			d->path[d->depth++] = (seg_t){ m.k, m.kn };
			r = diff_obj(d, f->v, f->vn, m.v, m.vn);
			d->depth--;
			if(d->set->n == open)
				d->set->n = mark; // nothing to merge under this key
			else
				lg_jbuf_byte(d->set, JSB_OBJ_END);
		}else if(f && f->v[0] == JSB_ARR && m.v[0] == JSB_ARR)
			r = diff_set(d, m.k, m.kn, f->v, f->vn, m.v, m.vn);
		else if(!f || f->vn != m.vn || memcmp(f->v, m.v, m.vn)){
			// new, a changed scalar, or a change of type: the merge replaces
			lg_w_keyn(d->set, m.k, m.kn);
			lg_jbuf_add(d->set, m.v, m.vn);
		}
	}
	if(!r && got < 0)
		r = LG_E_CORRUPT;
	for(size_t i = 0; !r && i < onn; i++)
		if(!om[i].seen)
			rm_path(d, om[i].k, om[i].kn, 1);
	free(om);
	return r;
}

lg_err_t lg_value_diff(const uint8_t *old, size_t oldlen, const uint8_t *new, size_t newlen, lg_jbuf_t *set, lg_jbuf_t *rm){
	static const uint8_t empty[] = { JSB_OBJ, JSB_OBJ_END };
	diff_t *d = malloc(sizeof *d);
	if(!d)
		return LG_E_NOMEM;
	*d = (diff_t){ .set = set, .rm = rm };
	if(!new || newlen < 2 || new[0] != JSB_OBJ){
		new = empty;
		newlen = sizeof empty;
	}
	lg_jbuf_byte(set, JSB_OBJ);
	lg_err_t r = diff_obj(d, old, oldlen, new, newlen);
	lg_jbuf_byte(set, JSB_OBJ_END);
	free(d);
	return r ? r : (set->err || rm->err) ? LG_E_NOMEM : LG_OK;
}
