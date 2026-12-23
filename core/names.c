#include <string.h>

#include "db.h"
#include "lg_error_int.h"
#include "names.h"
#include "tbl.h"
#include "uic.h"

/* Two tables serve every kind: names holds kind byte, varint id => the string, and names_idx holds kind byte, the string => the
 * varint id. The key of a string is at most 1 + LG_NAMES_MAX bytes, so no hash and no collision list is needed. */

static size_t id_key(uint8_t *k, unsigned kind, uint32_t id){
	uint64_t x = id;
	size_t at = 0;
	k[at++] = (uint8_t)kind;
	encode(x, k, at);
	return at;
}

// the highest id of the kind in use, 0 for none
static lg_err_t names_top(lg_graph_txn_t txn, unsigned kind, uint64_t *top){
	struct cursor_t c;
	lg_err_t r = lg_err_from_raw(txn_cursor_init(&c, (txn_t)txn, LG_GRAPH_TBL_NAMES));
	if(r)
		return tfail(txn, r);
	uint8_t after = (uint8_t)(kind + 1);
	buffer_t k = { 1, &after }, d;
	// the entry just before the next kind's first one, else the last of the table
	r = lg_err_from_raw(cursor_get(&c, &k, &d, DB_SET_RANGE));
	if(r == LG_OK)
		r = lg_err_from_raw(cursor_get(&c, &k, &d, DB_PREV));
	else if(r == LG_E_NOT_FOUND)
		r = lg_err_from_raw(cursor_get(&c, &k, &d, DB_LAST));
	*top = 0;
	int bad = 0;
	if(r == LG_OK && ((const uint8_t *)k.data)[0] == kind){
		uint64_t x;
		size_t at = 1;
		if(k.size < 2 || enclen(k.data, 1) != k.size - 1){
			bad = 1;
		}else{
			decode(x, k.data, at);
			if(!x || x > UINT32_MAX)
				bad = 1;
			else
				*top = x;
		}
	}
	cursor_close(&c);
	if(bad)
		return tfail(txn, LG_E_CORRUPT);
	return r == LG_OK || r == LG_E_NOT_FOUND ? LG_OK : tfail(txn, r);
}

lg_err_t lg_names_id(lg_graph_txn_t txn, unsigned kind, const char *name, size_t n, int create, uint32_t *id){
	if(!n || n > LG_NAMES_MAX || !kind || kind > 254)
		return LG_E_BAD_ARG;
	uint8_t k[1 + LG_NAMES_MAX];
	k[0] = (uint8_t)kind;
	memcpy(k + 1, name, n);
	size_t dn;
	const uint8_t *v = tget(txn, LG_GRAPH_TBL_NAMES_IDX, k, 1 + n, &dn);
	if(v){
		uint64_t x;
		size_t at = 0;
		if(!dn || enclen(v, 0) != dn)
			return tfail(txn, LG_E_CORRUPT);
		decode(x, v, at);
		if(!x || x > UINT32_MAX)
			return tfail(txn, LG_E_CORRUPT);
		*id = (uint32_t)x;
		return LG_OK;
	}
	lg_err_t r = lg_graph_txn_error(txn);
	if(r)
		return r;
	if(!create)
		return LG_E_NOT_FOUND;
	uint64_t top;
	if((r = names_top(txn, kind, &top)))
		return r;
	if(top >= UINT32_MAX)
		return tfail(txn, LG_E_INTERNAL);
	uint8_t ik[10], iv[9];
	size_t il = id_key(ik, kind, (uint32_t)(top + 1)), vl = il - 1;
	memcpy(iv, ik + 1, vl);
	if(!tput(txn, LG_GRAPH_TBL_NAMES, ik, il, name, n) || !tput(txn, LG_GRAPH_TBL_NAMES_IDX, k, 1 + n, iv, vl))
		return sterr(txn, LG_E_INTERNAL);
	*id = (uint32_t)(top + 1);
	return LG_OK;
}

const char *lg_names_str(lg_graph_txn_t txn, unsigned kind, uint32_t id, size_t *n){
	uint8_t k[10];
	size_t kl = id_key(k, kind, id);
	const char *s = tget(txn, LG_GRAPH_TBL_NAMES, k, kl, n);
	if(!s && !lg_graph_txn_error(txn))
		tfail(txn, LG_E_CORRUPT);
	return s;
}
