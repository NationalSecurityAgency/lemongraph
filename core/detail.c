/* The detail table's values: an encoding byte, then the jsb value as is (DET_PLAIN), or its length (a varint) and its raw
 * deflate (DET_DEFLATE). A value is deflated when it is long enough to gain and the result is smaller. The same value
 * always encodes to the same bytes, which is what the table dedupes on. */
#include <stdlib.h>
#include <string.h>

#include "detail.h"
#include "flow_int.h"
#include "graph_int.h"
#include "jbuf.h"
#include "jsb.h"
#include "tbl.h"
#include "vint.h"
#include "zc.h"

enum { DET_PLAIN = 0, DET_DEFLATE = 1 };
#define DET_DEFLATE_MIN 128 /* shorter values are kept as they are */

static int to_jbuf(void *ud, const void *p, size_t n){
	lg_jbuf_add(ud, p, n);
	return ((lg_jbuf_t *)ud)->err ? -1 : 0;
}

lg_err_t lg_detail_store(lg_graph_txn_t txn, const uint8_t *v, size_t n, uint64_t *id){
	*id = 0;
	if(!n || n > LG_TASK_DETAILS_MAX)
		return LG_E_BAD_ARG;
	lg_jbuf_t b = { 0 };
	lg_jbuf_byte(&b, DET_DEFLATE);
	uint8_t vl[VINT_MAX];
	lg_jbuf_add(&b, vl, vint_put(vl, n));
	int plain = n < DET_DEFLATE_MIN;
	if(!plain){
		zc_def_t *z = zc_def_new(ZC_RAW, -1);
		if(!z){
			lg_jbuf_free(&b);
			return LG_E_NOMEM;
		}
		const int rc = zc_def_run(z, v, n, ZC_FINISH, to_jbuf, &b);
		zc_def_free(z);
		if(rc && !b.err){
			lg_jbuf_free(&b);
			return LG_E_INTERNAL;
		}
		plain = b.n >= 1 + n;
	}
	if(plain){
		b.n = 0;
		lg_jbuf_byte(&b, DET_PLAIN);
		lg_jbuf_add(&b, v, n);
	}
	lg_err_t r = b.err ? LG_E_NOMEM : lg_graph_detail_put(txn, b.p, b.n, id);
	lg_jbuf_free(&b);
	return r;
}

lg_err_t lg_detail_load(lg_graph_txn_t txn, uint64_t id, int doc, uint8_t **out, size_t *n){
	*out = NULL;
	*n = 0;
	size_t sn;
	const uint8_t *s = lg_graph_detail_get(txn, id, &sn);
	if(!s)
		return sterr(txn, LG_E_CORRUPT);
	const uint8_t *end = s + sn;
	if(!sn || (s[0] != DET_PLAIN && s[0] != DET_DEFLATE))
		return LG_E_CORRUPT;
	const int plain = *s++ == DET_PLAIN;
	uint64_t vn = (uint64_t)(end - s);
	if(!plain && !vint_get(&s, end, &vn))
		return LG_E_CORRUPT;
	if(!vn || vn > LG_TASK_DETAILS_MAX)
		return LG_E_CORRUPT;
	uint8_t *v = malloc((size_t)vn + 1);
	if(!v)
		return LG_E_NOMEM;
	if(plain){
		memcpy(v, s, (size_t)vn);
	}else{
		zc_inf_t *z = zc_inf_new(ZC_RAW);
		if(!z){
			free(v);
			return LG_E_NOMEM;
		}
		const void *in = s;
		size_t inlen = (size_t)(end - s), got = (size_t)vn;
		const int rc = zc_inf_run(z, &in, &inlen, v, &got);
		zc_inf_free(z);
		if(rc != ZC_END || inlen || got != vn){
			free(v);
			return LG_E_CORRUPT;
		}
	}
	if(doc)
		v[vn] = JSB_DOC_END;
	*out = v;
	*n = (size_t)vn + (doc != 0);
	return LG_OK;
}
