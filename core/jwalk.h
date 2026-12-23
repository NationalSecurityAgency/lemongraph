#ifndef LG_JWALK_H
#define LG_JWALK_H

#include <stddef.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>

#include "jbuf.h"
#include "jsb.h"

/*
 * Cursor over jsb binary. Inside a container a scalar's text runs to the next byte >= 0xf5, so a value slice is the
 * bytes from its type byte to the end of its text or closing marker; the terminator belongs to whatever follows.
 */
/* optional index of big values (from jsb_analyze), offsets relative to base */
typedef struct { const uint8_t *base; const size_t *meta; } lg_jw_ix_t;

typedef struct {
	const uint8_t *p, *end;
	const lg_jw_ix_t *ix; /* NULL: plain scanning. Set only for documents already proven well formed (jsb_size does no checks) */
} lg_jw_t;

/* a walker over a slice of the same document, inheriting the index while the slice lies inside the indexed document */
static inline lg_jw_t lg_jw_sub(const lg_jw_t *par, const uint8_t *p, const uint8_t *end){
	lg_jw_t w = { p, end, NULL };
	if(par->ix && p >= par->ix->base && end <= par->end)
		w.ix = par->ix;
	return w;
}

static inline size_t lg_jw_text(const lg_jw_t *w){
	size_t n = 0;
	while(w->p + n < w->end && w->p[n] < JSB_OBJ)
		n++;
	return n;
}

// consumes one value; 0 if malformed or nested deeper than 140
static inline int lg_jw_skip(lg_jw_t *w, unsigned depth){
	if(w->p >= w->end || depth > 140)
		return 0;
	if(w->ix && (*w->p == JSB_ARR || *w->p == JSB_OBJ)){
		size_t n = jsb_size(w->ix->base, (size_t)(w->p - w->ix->base), w->ix->meta);
		if(!n || n > (size_t)(w->end - w->p))
			return 0;
		w->p += n;
		return 1;
	}
	switch(*w->p++){
	case JSB_NULL: case JSB_FALSE: case JSB_TRUE:
		return 1;
	case JSB_NUM: case JSB_STR:
		w->p += lg_jw_text(w);
		return 1;
	case JSB_ARR:
		while(w->p < w->end && *w->p != JSB_ARR_END)
			if(!lg_jw_skip(w, depth + 1))
				return 0;
		return w->p < w->end && ++w->p;
	case JSB_OBJ:
		while(w->p < w->end && *w->p != JSB_OBJ_END){
			if(*w->p++ != JSB_KEY)
				return 0;
			w->p += lg_jw_text(w);
			if(!lg_jw_skip(w, depth + 1))
				return 0;
		}
		return w->p < w->end && ++w->p;
	}
	return 0;
}

// one value as a slice; returns 0 on malformed input
static inline int lg_jw_value(lg_jw_t *w, const uint8_t **v, size_t *n){
	const uint8_t *s = w->p;
	if(!lg_jw_skip(w, 0))
		return 0;
	*v = s;
	*n = (size_t)(w->p - s);
	return 1;
}

// at an object member: reads the key text and the value slice; 1 member, 0 at the closing marker, -1 malformed
static inline int lg_jw_member(lg_jw_t *w, const uint8_t **k, size_t *kn, const uint8_t **v, size_t *vn){
	if(w->p >= w->end)
		return -1;
	if(*w->p == JSB_OBJ_END)
		return 0;
	if(*w->p++ != JSB_KEY)
		return -1;
	*kn = lg_jw_text(w);
	*k = w->p;
	w->p += *kn;
	return lg_jw_value(w, v, vn) ? 1 : -1;
}

// doc (len bytes, ending in the document terminator) holds exactly one well-formed object: *obj is its slice; 0 if not
static inline int lg_jw_object(const void *doc, size_t len, const uint8_t **obj, size_t *on){
	const uint8_t *d = doc;
	if(len < 3 || d[len - 1] != JSB_DOC_END || d[0] != JSB_OBJ)
		return 0;
	lg_jw_t top = { d, d + len - 1, NULL };
	return lg_jw_value(&top, obj, on) && top.p == top.end;
}

// the value of the first member named key in an object (obj at its JSB_OBJ byte), as lg_jw_value gives it; 0 if there is
// none. The object must be well formed (validated, or produced by lg): jsb_obj_get does no bounds checks. A key holding a
// byte that is a jsb marker (not UTF-8) is never found: it could match across a member boundary.
static inline int lg_jw_find(const uint8_t *obj, const char *key, size_t kn, const uint8_t **v, size_t *vn){
	for(size_t i = 0; i < kn; i++)
		if((uint8_t)key[i] >= JSB_OBJ)
			return 0;
	size_t at = jsb_obj_get(obj, 0, NULL, key, kn);
	if(!at)
		return 0;
	*v = obj + at;
	*vn = jsb_size(obj, at, NULL);
	return *vn != 0;
}

#endif
