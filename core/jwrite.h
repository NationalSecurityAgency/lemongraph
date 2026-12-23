#ifndef LG_JWRITE_H
#define LG_JWRITE_H

#include <inttypes.h>
#include <stdint.h>
#include <stdio.h>
#include <string.h>

#include "jbuf.h"
#include "jsb.h"
#include "lg.h"

/* Appending jsb values to an lg_jbuf_t, the way the library writes its own answers: strings, object keys, numbers (as
 * their decimal text), null and booleans. The caller supplies the surrounding containers (JSB_OBJ, JSB_END, ...). */

static inline void lg_w_str(lg_jbuf_t *b, const void *s, size_t n){
	lg_jbuf_byte(b, JSB_STR);
	lg_jbuf_add(b, s, n);
}

static inline void lg_w_keyn(lg_jbuf_t *b, const void *k, size_t n){
	lg_jbuf_byte(b, JSB_KEY);
	lg_jbuf_add(b, k, n);
}

static inline void lg_w_key(lg_jbuf_t *b, const char *k){
	lg_w_keyn(b, k, strlen(k));
}

static inline void lg_w_u64(lg_jbuf_t *b, uint64_t v){
	char t[24];
	int n = snprintf(t, sizeof t, "%" PRIu64, v);
	lg_jbuf_byte(b, JSB_NUM);
	lg_jbuf_add(b, t, (size_t)n);
}

static inline void lg_w_num(lg_jbuf_t *b, const char *t){
	lg_jbuf_byte(b, JSB_NUM);
	lg_jbuf_add(b, t, strlen(t));
}

static inline void lg_w_i64(lg_jbuf_t *b, int64_t v){
	char t[24];
	snprintf(t, sizeof t, "%" PRId64, v);
	lg_w_num(b, t);
}

static inline void lg_w_f64(lg_jbuf_t *b, double v){
	char t[40];
	snprintf(t, sizeof t, "%.6f", v);
	lg_w_num(b, t);
}

static inline void lg_w_cstr(lg_jbuf_t *b, const char *s){
	lg_w_str(b, s, strlen(s));
}

static inline void lg_w_null(lg_jbuf_t *b){
	lg_jbuf_byte(b, JSB_NULL);
}

static inline void lg_w_bool(lg_jbuf_t *b, int v){
	lg_jbuf_byte(b, v ? JSB_TRUE : JSB_FALSE);
}

// a stamp string; a time beyond the text's range reads as the epoch
static inline void lg_w_stamp(lg_jbuf_t *b, int64_t us){
	char t[LG_STAMP_TEXT];
	size_t n = lg_graph_stamp_text(us, t);
	if(n)
		lg_w_str(b, t, n);
	else
		lg_w_cstr(b, "1970-01-01T00:00:00.000000Z");
}

#endif
