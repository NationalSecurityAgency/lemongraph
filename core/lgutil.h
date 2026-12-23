#ifndef LG_UTIL_H
#define LG_UTIL_H

/* Helpers shared by the ops that write jsb (request answers, export, delta, dump) and read it back (import, ingest, restore):
 * value slices and the strict parsers over them, the small jsb writers, stored-value copies out of a txn, the identity-key
 * writer and a growing sorted set of IDs (on arr.h). Header-only. */

#include <inttypes.h>
#include <math.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "arr.h"
#include "graph_int.h"
#include "jsb.h"
#include "jwrite.h"
#include "keys.h"
#include "lg.h"

/* a value of a jsb document: the bytes from its type byte to the end of its text or closing marker (see jwalk.h) */
typedef struct { const uint8_t *p; size_t n; } slice_t;

// fixed-width big-endian u64
static inline void be64_put(uint8_t b[8], uint64_t v){
	for(int i = 0; i < 8; i++)
		b[i] = (uint8_t)(v >> (56 - 8 * i));
}

static inline uint64_t be64_get(const uint8_t b[8]){
	uint64_t v = 0;
	for(int i = 0; i < 8; i++)
		v = (v << 8) | b[i];
	return v;
}

// v (a jsb value) is a finite number not below zero, however long its spelling: what $depth and $cost must be (0 also when
// out of memory)
static inline int lg_json_non_negative(const uint8_t *v, size_t n){
	char stack[64];
	if(n < 2 || v[0] != JSB_NUM)
		return 0;
	char *buf = n <= sizeof stack ? stack : malloc(n);
	if(!buf)
		return 0;
	memcpy(buf, v + 1, n - 1);
	buf[n - 1] = 0;
	char *end;
	const double d = strtod(buf, &end);
	const int ok = !*end && isfinite(d) && d >= 0;
	if(buf != stack)
		free(buf);
	return ok;
}

#define KEY_IS(k, n, lit) ((n) == sizeof(lit) - 1 && !memcmp((k), (lit), sizeof(lit) - 1))

// a string value slice equal to lit
static inline int str_is(const uint8_t *v, size_t n, const char *lit){
	size_t l = strlen(lit);
	return n == l + 1 && v[0] == JSB_STR && !memcmp(v + 1, lit, l);
}

// a number value slice as an unsigned decimal integer no greater than max: no sign, fraction, exponent or leading zero
static inline lg_err_t u64_parse(const uint8_t *v, size_t n, uint64_t max, uint64_t *out){
	if(n < 2 || n > 21 || v[0] != JSB_NUM || (n > 2 && v[1] == '0'))
		return LG_E_BAD_ARG;
	uint64_t x = 0;
	for(size_t i = 1; i < n; i++){
		unsigned c = (unsigned)v[i] - '0';
		if(c > 9 || c > max || x > (max - c) / 10)
			return LG_E_BAD_ARG;
		x = x * 10 + c;
	}
	*out = x;
	return LG_OK;
}

// b = the value slice as a standalone document, reusing b's storage
static inline lg_err_t slice_doc(lg_jbuf_t *b, const uint8_t *v, size_t n){
	b->n = 0;
	lg_jbuf_add(b, v, n);
	lg_jbuf_byte(b, JSB_DOC_END);
	return b->err ? LG_E_NOMEM : LG_OK;
}

// a stored value is a jsb document; nested in a container it loses the trailing 0xff
static inline lg_err_t stored_doc(lg_jbuf_t *b, const uint8_t *v, size_t n){
	if(!v || n < 2 || v[n - 1] != JSB_DOC_END)
		return LG_E_CORRUPT;
	lg_jbuf_add(b, v, n - 1);
	return LG_OK;
}

// the stored value of an interned string; strID 0 is a null field
static inline lg_err_t stored(lg_graph_txn_t txn, lg_jbuf_t *b, lg_strid_t id){
	if(!id){
		lg_jbuf_byte(b, JSB_NULL);
		return LG_OK;
	}
	size_t n;
	const uint8_t *v = (const uint8_t *)lg_graph_string(txn, id, &n);
	if(!v)
		return lg_graph_txn_error(txn) ? lg_graph_txn_error(txn) : LG_E_CORRUPT;
	return stored_doc(b, v, n);
}

// the value of a whole-value property record
static inline lg_err_t stored_prop(lg_graph_txn_t txn, lg_jbuf_t *b, lg_prop_t *p){
	lg_pv_t pv;
	lg_err_t r = lg_graph_prop_value(txn, p, &pv);
	if(!r)
		r = stored_doc(b, pv.p, pv.n);
	lg_graph_pv_free(&pv);
	return r;
}

// "$updateID" and "$last_modified": the txn of the entry's last change as of asof (0 = now) and that txn's stamp, text
// ordered by time under strcmp
static inline lg_err_t add_stamp(lg_graph_txn_t txn, lg_jbuf_t *b, lg_entry_t *e, lg_txnid_t asof){
	lg_txnid_t t = lg_graph_entry_update_id(txn, e, asof);
	int64_t us = t ? lg_graph_txn_stamp(txn, t) : 0;
	if(!us)
		return lg_graph_txn_error(txn) ? lg_graph_txn_error(txn) : LG_E_CORRUPT;
	char text[LG_STAMP_TEXT];
	size_t n = lg_graph_stamp_text(us, text);
	if(!n)
		return LG_E_CORRUPT;
	lg_w_keyn(b, "$updateID", 9);
	lg_w_u64(b, t);
	lg_w_keyn(b, "$last_modified", 14);
	lg_w_str(b, text, n);
	return LG_OK;
}

// the identity fields as members "name": value, by schema name (no enclosing object)
static inline lg_err_t add_keys(lg_graph_txn_t txn, lg_jbuf_t *b, int edges, const lg_strid_t *ids){
	const lg_keyfield_t *fl;
	const size_t nk = lg_graph_key_fields(txn, edges, &fl);
	lg_err_t r = LG_OK;
	for(size_t i = 0; !r && i < nk; i++){
		lg_w_keyn(b, fl[i].name, fl[i].nlen);
		r = stored(txn, b, ids[i]);
	}
	return r;
}

typedef struct { uint64_t *p; size_t n, cap; lg_err_t err; } ids_t;

// sorts and drops repeats
static inline void ids_compact(ids_t *v){
	v->n = u64_uniq(v->p, v->n);
}

// repeats collapse as the array fills, so memory follows the number of distinct IDs, not of adds; v->err is sticky
static inline void ids_add(ids_t *v, uint64_t id){
	if(v->err)
		return;
	if(v->n == v->cap){
		ids_compact(v);
		if(v->n >= v->cap / 2){
			uint64_t *p = lg_grow(v->p, &v->cap, v->cap + 1, sizeof *p, 256);
			if(!p){
				v->err = LG_E_NOMEM;
				return;
			}
			v->p = p;
		}
	}
	v->p[v->n++] = id;
}

// in a compacted set: 1 and the index when present
static inline int ids_has(const ids_t *v, uint64_t id, size_t *at){
	return u64_find(v->p, v->n, id, at);
}

#endif
