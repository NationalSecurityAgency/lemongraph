/*
 * The reference merge for mergesets.c: the simple definition (sort and deduplicate every array, keeping a stored value over an
 * equal incoming one, else the first in the order; merge objects key by key), kept
 * deliberately independent of core/merge.c so that the two can be compared. It is test code; do not change it to match merge.c.
 */
#include <errno.h>
#include <stdlib.h>
#include <string.h>

#include "jwalk.h"
#include "merge.h"
#include "valcmp.h"

typedef struct { const uint8_t *p; size_t n; size_t seq; } elem_t;

static int elem_cmp(const void *x, const void *y){
	const elem_t *a = x, *b = y;
	// the byte after a scalar slice is its terminator (>= 0xf5), which the comparator ignores
	int r = lg_value_cmp(a->p, a->n + 1, b->p, b->n + 1);
	return r ? r : (a->seq > b->seq) - (a->seq < b->seq);
}

// collects the elements of an array slice; 0 if any is a container or a malformed number
static int collect(const uint8_t *v, size_t n, elem_t *out, size_t *count, size_t cap, size_t seq0){
	lg_jw_t w = { v + 1, v + n, NULL };
	while(w.p < w.end && *w.p != JSB_ARR_END){
		const uint8_t *e;
		size_t en;
		if(!lg_jw_value(&w, &e, &en))
			return 0;
		if(e[0] == JSB_ARR || e[0] == JSB_OBJ)
			return 0;
		if(e[0] == JSB_NUM && !lg_value_is_number(e, en + 1))
			return 0;
		if(*count >= cap)
			return 0;
		out[*count] = (elem_t){ e, en, seq0 + *count };
		(*count)++;
	}
	return 1;
}

// equal text for strings, numerically equal for numbers (the terminators differ and must not count)
static int same(const elem_t *a, const elem_t *b){
	if(a->p[0] != JSB_NUM)
		return a->p[0] == b->p[0] && a->n == b->n && !memcmp(a->p, b->p, a->n);
	return lg_value_equiv(a->p, a->n + 1, b->p, b->n + 1);
}

static size_t arr_count(const uint8_t *v, size_t n){
	lg_jw_t w = { v + 1, v + n, NULL };
	size_t c = 0;
	const uint8_t *e;
	size_t en;
	while(w.p < w.end && *w.p != JSB_ARR_END && lg_jw_value(&w, &e, &en))
		c++;
	return c;
}

static void merge_val(lg_jbuf_t *o, const uint8_t *a, size_t an, const uint8_t *b, size_t bn, unsigned depth){
	if(b[0] == JSB_OBJ && a && a[0] == JSB_OBJ && depth < 32){
		const uint8_t *k, *v, *k2, *v2;
		size_t kn, vn, kn2, vn2;
		lg_jbuf_byte(o, JSB_OBJ);
		lg_jw_t wa = { a + 1, a + an, NULL };
		int r;
		while((r = lg_jw_member(&wa, &k, &kn, &v, &vn)) > 0){
			lg_jw_t wb = { b + 1, b + bn, NULL };
			const uint8_t *hit = NULL;
			size_t hitn = 0;
			while(lg_jw_member(&wb, &k2, &kn2, &v2, &vn2) > 0)
				if(kn2 == kn && !memcmp(k, k2, kn)){
					hit = v2;
					hitn = vn2;
					break;
				}
			lg_jbuf_byte(o, JSB_KEY);
			lg_jbuf_add(o, k, kn);
			if(hit)
				merge_val(o, v, vn, hit, hitn, depth + 1);
			else
				lg_jbuf_add(o, v, vn);
		}
		lg_jw_t wb = { b + 1, b + bn, NULL };
		while(lg_jw_member(&wb, &k2, &kn2, &v2, &vn2) > 0){
			lg_jw_t wa2 = { a + 1, a + an, NULL };
			int found = 0;
			while(lg_jw_member(&wa2, &k, &kn, &v, &vn) > 0)
				if(kn == kn2 && !memcmp(k, k2, kn)){
					found = 1;
					break;
				}
			if(!found){
				lg_jbuf_byte(o, JSB_KEY);
				lg_jbuf_add(o, k2, kn2);
				lg_jbuf_add(o, v2, vn2);
			}
		}
		lg_jbuf_byte(o, JSB_OBJ_END);
		return;
	}
	if(b[0] == JSB_ARR){
		int a_arr = a && a[0] == JSB_ARR;
		size_t cap = arr_count(b, bn) + (a_arr ? arr_count(a, an) : 0);
		elem_t *el = cap ? malloc(cap * sizeof *el) : NULL;
		if(cap && !el){
			o->err = 1;
			return;
		}
		size_t n = 0;
		if((!a_arr || collect(a, an, el, &n, cap, 0)) && collect(b, bn, el, &n, cap, cap)){
			if(n > 1) qsort(el, n, sizeof *el, elem_cmp);
			lg_jbuf_byte(o, JSB_ARR);
			for(size_t i = 0, run; i < n; i += run){ // a run of equal values gives one: a stored one (seq < cap), else the first
				size_t pick = i;
				for(run = 1; i + run < n && same(&el[i], &el[i + run]); run++)
					if(el[pick].seq >= cap && el[i + run].seq < cap)
						pick = i + run;
				lg_jbuf_add(o, el[pick].p, el[pick].n);
			}
			lg_jbuf_byte(o, JSB_ARR_END);
			free(el);
			return;
		}
		free(el);
	}
	lg_jbuf_add(o, b, bn);
}

static int slice_of(const uint8_t *doc, size_t len, const uint8_t **v, size_t *n){
	if(!doc || len < 2 || doc[len - 1] != JSB_DOC_END)
		return 0;
	lg_jw_t w = { doc, doc + len - 1, NULL };
	return lg_jw_value(&w, v, n) && w.p == w.end;
}

int old_value_merge(lg_t *lg, const void *old, size_t oldlen, const void *add, size_t addlen, uint8_t **out, size_t *outlen){
	const uint8_t *a = NULL, *b;
	size_t an = 0, bn;
	if(!slice_of(add, addlen, &b, &bn))
		return EINVAL;
	if(!slice_of(old, oldlen, &a, &an))
		a = NULL;
	lg_jbuf_t o = { 0 };
	merge_val(&o, a, an, b, bn, 0);
	lg_jbuf_byte(&o, JSB_DOC_END);
	if(o.err){
		free(o.p);
		return ENOMEM;
	}
	// jbuf grows with libc realloc; hand the caller a block from the context's allocator
	uint8_t *res = lg_mem_alloc(lg, o.n);
	if(!res){
		free(o.p);
		return ENOMEM;
	}
	memcpy(res, o.p, o.n);
	free(o.p);
	*out = res;
	*outlen = o.n;
	return 0;
}
